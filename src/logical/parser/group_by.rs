//! `GROUP BY`, `SELECT` projection binding, and `HAVING` lowering.

use super::PlanCtx;
use super::error::{ParseError, ParseResult};
use super::expr::{parse_aggregate_ctx, parse_expression_ctx, parse_logic_ctx, parse_value_expression_ctx};
use crate::common::unnamed_column;
use crate::execution;
use crate::logical::types::Named;
use crate::logical::{aggregate_input, having, types};
use crate::syntax::ast::{self, PathExpr, PathSegment};
use hashbrown::{HashMap, HashSet};

pub(super) struct ResolvedGroupKey {
    pub(super) name: String,
    pub(super) expr: types::Expression,
    /// Whether a bare single-segment `SELECT` column matching `name` may bind to this key.
    /// False for table-qualified keys in a multi-table `JOIN` without an explicit `GROUP BY ... AS`
    /// or `SELECT`-alias substitution, so bare `x` does not accidentally match `GROUP BY t.x`.
    pub(super) bare_name_allowed: bool,
}

pub(super) struct SelectPlanState {
    pub(super) named_aggregates: Vec<types::NamedAggregate>,
    pub(super) named_list: Vec<types::Named>,
    pub(super) non_aggregates: Vec<types::Named>,
    pub(super) resolved_group_by: Vec<ResolvedGroupKey>,
    /// Output column names in the exact order written in the user's `SELECT` clause,
    /// used to resolve positional `ORDER BY 1, 2` even when aggregates precede group keys.
    pub(super) select_output_names: Vec<String>,
}

/// Expand positional `GROUP BY 1, 2` integer ordinals into the referenced `SELECT` expressions
/// before `having::rewrite` and group-key resolution run.
pub(super) fn expand_group_by_ordinals(query: &mut ast::SelectStatement) -> ParseResult<()> {
    let Some(group_by) = query.group_by_exprs_opt.as_mut() else {
        return Ok(());
    };
    for r in &group_by.exprs {
        if let ast::Expression::Value(ast::Value::Float(f)) = r.column_expr {
            return Err(ParseError::InvalidGroupBy(format!(
                "GROUP BY position must be an integer, got {f}"
            )));
        }
    }
    let has_ordinal = group_by
        .exprs
        .iter()
        .any(|r| matches!(r.column_expr, ast::Expression::Value(ast::Value::Integral(_))));
    if !has_ordinal {
        return Ok(());
    }
    let ast::SelectClause::SelectExpressions(select_exprs) = &query.select_clause else {
        return Err(ParseError::InvalidGroupBy(
            "GROUP BY position requires an explicit SELECT list".into(),
        ));
    };
    if select_exprs
        .iter()
        .any(|e| matches!(e, ast::SelectExpression::Star) || super::qualified_star_prefix(e).is_some())
    {
        return Err(ParseError::InvalidGroupBy(
            "GROUP BY position cannot be used with SELECT *".into(),
        ));
    }
    let count = select_exprs.len();
    for r in &mut group_by.exprs {
        if let ast::Expression::Value(ast::Value::Integral(pos)) = r.column_expr {
            if pos < 1 || (pos as usize) > count {
                return Err(ParseError::InvalidGroupBy(format!(
                    "GROUP BY position {pos} is out of range (1..={count})"
                )));
            }
            let ast::SelectExpression::Expression(expr, _) = &select_exprs[(pos as usize) - 1] else {
                unreachable!("checked no Star above");
            };
            if having::has_aggregate(expr) {
                return Err(ParseError::InvalidGroupBy(format!(
                    "GROUP BY position {pos} cannot reference an aggregate expression"
                )));
            }
            r.column_expr = (**expr).clone();
        }
    }
    Ok(())
}

fn check_contains_group_as_var(named_list: &[types::Named], group_as_var: &str) -> bool {
    named_list.iter().any(|named| {
        matches!(
            named,
            types::Named::Expression(types::Expression::Variable(path_expr), _)
                if matches!(path_expr.path_segments.as_slice(), [PathSegment::AttrName(name)] if name == group_as_var)
        )
    })
}

fn logical_expr_eq_scoped(a: &types::Expression, b: &types::Expression, bare_table: Option<&str>) -> bool {
    match (a, b) {
        (types::Expression::Variable(pa), types::Expression::Variable(pb)) => {
            crate::logical::expr_match::strip_bare_table(pa, bare_table)
                == crate::logical::expr_match::strip_bare_table(pb, bare_table)
        }
        (types::Expression::Function(na, args_a), types::Expression::Function(nb, args_b)) => {
            na.eq_ignore_ascii_case(nb)
                && args_a.len() == args_b.len()
                && args_a.iter().zip(args_b.iter()).all(|(la, lb)| match (la, lb) {
                    (types::Named::Expression(ea, _), types::Named::Expression(eb, _)) => {
                        logical_expr_eq_scoped(ea, eb, bare_table)
                    }
                    _ => la == lb,
                })
        }
        (types::Expression::Cast(ea, ta), types::Expression::Cast(eb, tb)) => {
            ta == tb && logical_expr_eq_scoped(ea, eb, bare_table)
        }
        (types::Expression::Coalesce(la), types::Expression::Coalesce(lb)) => {
            la.len() == lb.len()
                && la
                    .iter()
                    .zip(lb.iter())
                    .all(|(ea, eb)| logical_expr_eq_scoped(ea, eb, bare_table))
        }
        (types::Expression::NullIf(la1, la2), types::Expression::NullIf(lb1, lb2)) => {
            logical_expr_eq_scoped(la1, lb1, bare_table) && logical_expr_eq_scoped(la2, lb2, bare_table)
        }
        (
            types::Expression::SimpleCase {
                operand: oa,
                branches: ba,
                else_expr: ea,
            },
            types::Expression::SimpleCase {
                operand: ob,
                branches: bb,
                else_expr: eb,
            },
        ) => {
            logical_expr_eq_scoped(oa, ob, bare_table)
                && ba.len() == bb.len()
                && ba.iter().zip(bb.iter()).all(|((wa, ta), (wb, tb))| {
                    logical_expr_eq_scoped(wa, wb, bare_table) && logical_expr_eq_scoped(ta, tb, bare_table)
                })
                && match (ea, eb) {
                    (Some(a), Some(b)) => logical_expr_eq_scoped(a, b, bare_table),
                    (None, None) => true,
                    _ => false,
                }
        }
        _ => a == b,
    }
}

fn matching_group_by_var(
    named: &Named,
    resolved_group_by: &[ResolvedGroupKey],
    bare_table: Option<&str>,
) -> Option<String> {
    let Named::Expression(expr, _) = named else {
        return None;
    };
    if let Some(key) = resolved_group_by
        .iter()
        .find(|key| logical_expr_eq_scoped(&key.expr, expr, bare_table))
    {
        return Some(key.name.clone());
    }
    if let types::Expression::Variable(path_expr) = expr {
        if let [PathSegment::AttrName(s)] = path_expr.path_segments.as_slice() {
            if let Some(key) = resolved_group_by
                .iter()
                .find(|key| key.bare_name_allowed && key.name == *s)
            {
                return Some(key.name.clone());
            }
        }
    }
    None
}

pub(super) fn resolve_group_by_keys(
    plan_ctx: &PlanCtx<'_>,
    select_clause: &ast::SelectClause,
    group_by: &ast::GroupByExpression,
    referenced_input_columns: &HashSet<String>,
    table_aliases: &HashSet<String>,
    bare_table: Option<&str>,
    state: &mut SelectPlanState,
) -> ParseResult<()> {
    // Collect aliased non-aggregate SELECT expressions so `GROUP BY <select_alias>`
    // evaluates the aliased expression rather than looking up a nonexistent raw column,
    // and `SELECT <expr> AS a ... GROUP BY <expr>` keeps the SELECT alias as output name.
    let mut select_alias_to_expr: HashMap<String, types::Expression> = HashMap::new();
    let mut select_expr_to_alias: Vec<(types::Expression, String)> = Vec::new();
    if let ast::SelectClause::SelectExpressions(select_exprs) = select_clause {
        for select_expr in select_exprs {
            let is_agg = match parse_aggregate_ctx(plan_ctx, select_expr) {
                Ok(_) => true,
                Err(ParseError::NotAggregateFunction | ParseError::TypeMismatch) => false,
                Err(error) => return Err(error),
            };
            if !is_agg {
                if let types::Named::Expression(expr, Some(alias)) = *parse_expression_ctx(plan_ctx, select_expr)? {
                    select_alias_to_expr
                        .entry(alias.clone())
                        .or_insert_with(|| expr.clone());
                    select_expr_to_alias.push((expr, alias));
                }
            }
        }
    }
    let fixed_schema = super::binder::fixed_schema_for_ctx(plan_ctx);

    for (position, r) in group_by.exprs.iter().enumerate() {
        let mut expr = *parse_value_expression_ctx(plan_ctx, &r.column_expr)?;
        let mut substituted_alias: Option<String> = None;
        if r.as_clause.is_none() {
            if let types::Expression::Variable(path_expr) = &expr {
                if let [PathSegment::AttrName(name)] = path_expr.path_segments.as_slice() {
                    let is_input_col = referenced_input_columns.contains(name)
                        || fixed_schema.as_ref().is_some_and(|s| s.field_index(name).is_some());
                    if !is_input_col {
                        if let Some(aliased_expr) = select_alias_to_expr.get(name) {
                            substituted_alias = Some(name.clone());
                            expr = aliased_expr.clone();
                        }
                    }
                }
            }
        }

        let is_distinct_qualified = matches!(
            &expr,
            types::Expression::Variable(path_expr)
                if crate::logical::expr_match::is_self_named_qualified(path_expr, bare_table)
                    || (bare_table.is_none()
                        && path_expr.path_segments.len() >= 2
                        && matches!(
                            path_expr.path_segments.first(),
                            Some(PathSegment::AttrName(first)) if table_aliases.contains(first)
                        ))
        );
        let bare_name_allowed = substituted_alias.is_some() || r.as_clause.is_some() || !is_distinct_qualified;

        let key_name = if let Some(alias) = substituted_alias {
            alias
        } else if let Some(alias) = &r.as_clause {
            alias.clone()
        } else if let Some((_, select_alias)) = select_expr_to_alias
            .iter()
            .find(|(se, _)| logical_expr_eq_scoped(se, &expr, bare_table))
        {
            select_alias.clone()
        } else {
            match &expr {
                types::Expression::Variable(path_expr) => match path_expr.path_segments.last().unwrap() {
                    PathSegment::AttrName(s) => s.clone(),
                    PathSegment::ArrayIndex(_, _)
                    | PathSegment::Wildcard
                    | PathSegment::WildcardAttr
                    | PathSegment::Hidden(_) => unnamed_column(position),
                },
                _ => unnamed_column(position),
            }
        };

        let named = types::Named::Expression(expr.clone(), Some(key_name.clone()));
        state.resolved_group_by.push(ResolvedGroupKey {
            name: key_name,
            expr,
            bare_name_allowed,
        });
        state.non_aggregates.push(named.clone());
        state.named_list.push(named);
    }
    Ok(())
}

fn bind_aggregate_projection(
    mut named_aggregate: types::NamedAggregate,
    aggregate_inputs: &mut aggregate_input::InputSlots,
    state: &mut SelectPlanState,
) -> ParseResult<()> {
    if let Some(projection) = aggregate_inputs.bind_projection(&mut named_aggregate.aggregate, &state.named_list) {
        state.named_list.push(projection);
        state.named_aggregates.push(named_aggregate);
        return Ok(());
    }
    match &named_aggregate.aggregate {
        types::Aggregate::GroupAs(_) => unreachable!(),
        types::Aggregate::Count(named) => {
            state.named_aggregates.push(named_aggregate.clone());
            // COUNT(*) depends on row cardinality, not on every input column as SELECT * does.
            if !matches!(named, types::Named::Star) {
                state.named_list.push(named.clone());
            }
        }
        // `bind_projection` has bound every path but a name, so the argument is read by its name.
        types::Aggregate::Avg(named)
        | types::Aggregate::First(named)
        | types::Aggregate::Last(named)
        | types::Aggregate::Max(named)
        | types::Aggregate::Min(named)
        | types::Aggregate::Sum(named)
        | types::Aggregate::ApproxCountDistinct(named)
        | types::Aggregate::CountDistinct(named)
        | types::Aggregate::SumDistinct(named)
        | types::Aggregate::AvgDistinct(named) => {
            if let types::Named::Star = named {
                let label = match &named_aggregate.aggregate {
                    types::Aggregate::Avg(_) => "avg",
                    types::Aggregate::First(_) => "first",
                    types::Aggregate::Last(_) => "last",
                    types::Aggregate::Max(_) => "max",
                    types::Aggregate::Min(_) => "min",
                    types::Aggregate::Sum(_) => "sum",
                    types::Aggregate::ApproxCountDistinct(_) => "approx_count_distinct",
                    _ => "distinct aggregate",
                };
                return Err(ParseError::InvalidArguments(label.to_string()));
            }
            state.named_aggregates.push(named_aggregate.clone());
            state.named_list.push(named.clone());
        }
        types::Aggregate::PercentileDisc(_, expr, _) | types::Aggregate::ApproxPercentile(_, expr, _) => {
            let types::Expression::Variable(column_name) = expr else {
                unreachable!("aggregate_input binds non-variable percentile expressions before projection");
            };
            state.named_aggregates.push(named_aggregate.clone());
            state
                .named_list
                .push(types::Named::Expression(expr.clone(), Some(column_name.unwrap_last())));
        }
    }
    Ok(())
}

pub(super) fn bind_select_clause(
    plan_ctx: &PlanCtx<'_>,
    root: types::Node,
    select_clause: ast::SelectClause,
    group_by_opt: Option<&ast::GroupByExpression>,
    bare_table: Option<&str>,
    aggregate_inputs: &mut aggregate_input::InputSlots,
    state: &mut SelectPlanState,
) -> ParseResult<types::Node> {
    match select_clause {
        ast::SelectClause::SelectExpressions(select_exprs) => {
            if select_exprs.is_empty() {
                return Ok(root);
            }
            for select_expr in &select_exprs {
                let aggregate = match parse_aggregate_ctx(plan_ctx, select_expr) {
                    Ok(aggregate) => Some(aggregate),
                    Err(ParseError::NotAggregateFunction | ParseError::TypeMismatch) => None,
                    Err(error) => return Err(error),
                };
                if let Some(named_aggregate) = aggregate {
                    let out_name = named_aggregate.name_opt.clone().unwrap_or_else(|| {
                        unnamed_column(state.resolved_group_by.len() + state.named_aggregates.len())
                    });
                    bind_aggregate_projection(named_aggregate, aggregate_inputs, state)?;
                    state.select_output_names.push(out_name);
                } else {
                    let named = if let Some(prefix) = super::qualified_star_prefix(select_expr) {
                        if let ast::SelectExpression::Expression(expr, _) = select_expr {
                            if let ast::Expression::Column(full_path) = &**expr {
                                super::binder::check_not_correlated(plan_ctx, full_path)?;
                            }
                        }
                        types::Named::QualifiedStar(prefix)
                    } else {
                        *parse_expression_ctx(plan_ctx, select_expr)?
                    };
                    if let Some(group_by) = group_by_opt {
                        if let Some(group_as_clause) = &group_by.group_as_clause {
                            if check_contains_group_as_var(std::slice::from_ref(&named), group_as_clause) {
                                let output_alias = match &named {
                                    types::Named::Expression(_, alias) => {
                                        alias.clone().unwrap_or_else(|| group_as_clause.clone())
                                    }
                                    _ => group_as_clause.clone(),
                                };
                                state.select_output_names.push(output_alias.clone());
                                state.named_aggregates.push(types::NamedAggregate::new(
                                    types::Aggregate::GroupAs(types::Named::Star),
                                    Some(output_alias),
                                ));
                                continue;
                            }
                        }
                        let Some(key_name) = matching_group_by_var(&named, &state.resolved_group_by, bare_table) else {
                            return Err(ParseError::GroupByFieldsMismatch);
                        };
                        state.select_output_names.push(key_name);
                    } else {
                        state.non_aggregates.push(named.clone());
                        state.named_list.push(named);
                    }
                }
            }
            if state
                .named_aggregates
                .iter()
                .any(|na| matches!(na.aggregate, types::Aggregate::GroupAs(_)))
            {
                let mut rebuilt = Vec::with_capacity(state.named_list.len() + 1);
                rebuilt.push(types::Named::Star);
                for item in state.named_list.drain(..) {
                    if matches!(item, types::Named::Star) {
                        continue;
                    }
                    let is_redundant_bare = matches!(
                        &item,
                        types::Named::Expression(types::Expression::Variable(path), Some(alias))
                            if matches!(path.path_segments.as_slice(), [PathSegment::AttrName(k)] if k == alias)
                    );
                    if !is_redundant_bare {
                        rebuilt.push(item);
                    }
                }
                state.named_list = rebuilt;
            }
            Ok(types::Node::Map(state.named_list.clone(), Box::new(root)))
        }
        ast::SelectClause::ValueConstructor(vc) => {
            if group_by_opt.is_some() {
                return Err(ParseError::InvalidSelectValue(
                    "GROUP BY is not supported with SELECT VALUE".into(),
                ));
            }
            match vc {
                ast::ValueConstructor::Expression(expr) => {
                    let e = parse_value_expression_ctx(plan_ctx, &expr)?;
                    let name = match &*e {
                        types::Expression::Variable(path_expr) => match path_expr.path_segments.last().unwrap() {
                            ast::PathSegment::AttrName(s) => Some(s.clone()),
                            _ => Some("_value".to_string()),
                        },
                        _ => Some("_value".to_string()),
                    };
                    state.named_list.push(types::Named::Expression(*e, name));
                }
                ast::ValueConstructor::TupleConstructor(tc) => {
                    for (key, val_expr) in tc.key_values.iter() {
                        let e = parse_value_expression_ctx(plan_ctx, val_expr)?;
                        state.named_list.push(types::Named::Expression(*e, Some(key.clone())));
                    }
                }
                ast::ValueConstructor::ArrayConstructor(ac) => {
                    let names = super::array_constructor_names(&ac.values);
                    for (val_expr, name) in ac.values.iter().zip(names) {
                        let e = parse_value_expression_ctx(plan_ctx, val_expr)?;
                        state.named_list.push(types::Named::Expression(*e, Some(name)));
                    }
                }
            }
            Ok(types::Node::Map(state.named_list.clone(), Box::new(root)))
        }
    }
}

pub(super) fn apply_group_by_and_having(
    plan_ctx: &PlanCtx<'_>,
    mut root: types::Node,
    group_by_opt: Option<ast::GroupByExpression>,
    having_expr_opt: Option<ast::WhereExpression>,
    having_hidden: &[String],
    state: SelectPlanState,
    file_format: &str,
) -> ParseResult<types::Node> {
    let aggregate = !state.named_aggregates.is_empty() || group_by_opt.is_some();
    if !aggregate {
        if having_expr_opt.is_some() {
            return Err(ParseError::HavingClauseWithoutGroupBy);
        }
        return Ok(root);
    }

    if let Some(group_by) = group_by_opt {
        if state.named_aggregates.is_empty() {
            if let Some(group_as_clause) = &group_by.group_as_clause {
                if !check_contains_group_as_var(&state.named_list, group_as_clause) {
                    return Err(ParseError::GroupByWithoutAggregateFunction);
                }
            }
        }
        let fields: Vec<PathExpr> = state
            .resolved_group_by
            .iter()
            .map(|key| PathExpr::new(vec![PathSegment::AttrName(key.name.clone())]))
            .collect();

        if state.non_aggregates.iter().any(|n| matches!(n, types::Named::Star))
            && (plan_ctx.parsing.data_sources.len() > 1 || execution::datasource::is_dynamic_format(file_format))
        {
            return Err(ParseError::StarGroupByUnsupported);
        }

        if !is_match_group_by_fields(&fields, &state.non_aggregates, file_format) {
            return Err(ParseError::GroupByFieldsMismatch);
        }

        root = types::Node::GroupBy(fields, state.named_aggregates, Box::new(root));
    } else {
        if !state.non_aggregates.is_empty() {
            return Err(ParseError::GroupByFieldsMismatch);
        }
        root = types::Node::GroupBy(Vec::new(), state.named_aggregates, Box::new(root));
    }

    let visible_output = (!having_hidden.is_empty()).then(|| having::visible_output(&root, having_hidden));
    if let Some(having_expr) = having_expr_opt {
        let filter_formula = parse_logic_ctx(plan_ctx, &having_expr.expr)?;
        root = types::Node::Filter(filter_formula, Box::new(root));
    }
    if let Some(visible_output) = visible_output {
        root = types::Node::Map(visible_output, Box::new(root));
    }
    Ok(root)
}

fn is_match_group_by_fields(variables: &[ast::PathExpr], named_list: &[types::Named], file_format: &str) -> bool {
    let a: HashSet<PathExpr> = variables.iter().cloned().collect();
    let mut b: HashSet<PathExpr> = HashSet::new();

    for named in named_list.iter() {
        match named {
            types::Named::Expression(expr, name_opt) => {
                if let Some(name) = name_opt {
                    b.insert(PathExpr::new(vec![PathSegment::AttrName(name.clone())]));
                } else {
                    match expr {
                        types::Expression::Variable(path_expr) => {
                            b.insert(path_expr.clone());
                        }
                        _ => return false,
                    }
                }
            }
            types::Named::Hidden(_, _)
            | types::Named::QualifiedStar(_)
            | types::Named::TagSlotGroup(_)
            | types::Named::CollapseSlots(_) => {
                return false;
            }
            types::Named::Star | types::Named::DropHidden(_) => {
                if file_format == "elb" {
                    for field_name in execution::datasource::ClassicLoadBalancerLogField::field_names().iter() {
                        b.insert(PathExpr::new(vec![PathSegment::AttrName(field_name.clone())]));
                    }
                } else if file_format == "alb" {
                    for field_name in execution::datasource::ApplicationLoadBalancerLogField::field_names().iter() {
                        b.insert(PathExpr::new(vec![PathSegment::AttrName(field_name.clone())]));
                    }
                } else if file_format == "squid" {
                    for field_name in execution::datasource::SquidLogField::field_names().iter() {
                        b.insert(PathExpr::new(vec![PathSegment::AttrName(field_name.clone())]));
                    }
                } else if file_format == "s3" {
                    for field_name in execution::datasource::S3Field::field_names().iter() {
                        b.insert(PathExpr::new(vec![PathSegment::AttrName(field_name.clone())]));
                    }
                } else {
                    return false;
                }
            }
        }
    }

    a == b
}
