//! Post-SELECT clauses (`DISTINCT`, `ORDER BY`, `OFFSET`, `LIMIT`) and output-column tracking.

use super::PlanCtx;
use super::error::{ParseError, ParseResult};
use super::expr::{
    check_not_correlated, fixed_schema_for_ctx, parse_ordering, parse_value_expression_ctx,
    validate_fixed_schema_column,
};
use super::group_by::SelectPlanState;
use crate::common::types as common;
use crate::logical::{order_by, types};
use crate::syntax::ast::{self, PathExpr, PathSegment};
use hashbrown::HashSet;

pub(super) struct PostSelectClauses<'a> {
    pub(super) order_by: Option<ast::OrderByExpression>,
    pub(super) offset: Option<ast::OffsetExpression>,
    pub(super) limit: Option<ast::LimitExpression>,
    pub(super) distinct: bool,
    pub(super) aggregate: bool,
    /// True for `Query::Ordered` (set operations / parenthesized queries) where `ORDER BY`
    /// evaluates strictly on the child query's output rows rather than raw table inputs.
    pub(super) post_only_scope: bool,
    /// For heterogeneous `UNION` queries whose branches have known, differing column names,
    /// holds the union of all branch output column names (validated in `ORDER BY` expressions
    /// such as `COALESCE(a, b)`).
    pub(super) heterogeneous_names: Option<&'a HashSet<String>>,
    /// Hidden aggregate columns kept alive through `HAVING` for `ORDER BY` expressions.
    pub(super) order_agg_hidden: Vec<String>,
    /// Output column names in `SELECT` clause order for aggregate queries, so positional
    /// `ORDER BY 1, 2` follows `SELECT` order even when aggregates precede `GROUP BY` keys.
    pub(super) positional_names: Option<Vec<String>>,
    /// Local `FROM` table aliases of this query block (disambiguates `table_alias.col` vs
    /// `computed_alias.sub` in `ORDER BY`).
    pub(super) table_aliases: &'a HashSet<String>,
    /// Input column names statically referenced in `WHERE`, `SELECT`, or `JOIN ON`, used to
    /// distinguish known input columns from newly introduced `SELECT` aliases on dynamic schemas.
    pub(super) referenced_input_columns: &'a HashSet<String>,
}

/// The number of columns a plan returns when its SELECT list fixes it (no `*`), as
/// `semi_join::static_output_arity` computes it for the physical plan.
pub(super) fn output_arity(node: &types::Node) -> Option<usize> {
    match node {
        types::Node::Map(named_list, _) => (!named_list
            .iter()
            .any(|named| matches!(named, types::Named::Star | types::Named::StarExcept(_))))
        .then_some(named_list.len()),
        types::Node::GroupBy(keys, aggregates, _) => Some(keys.len() + aggregates.len()),
        types::Node::Filter(_, child)
        | types::Node::Limit(_, child)
        | types::Node::Offset(_, child)
        | types::Node::OrderBy(_, _, child)
        | types::Node::Distinct(child) => output_arity(child),
        types::Node::Union(left, _) | types::Node::Intersect(left, _, _) | types::Node::Except(left, _, _) => {
            output_arity(left)
        }
        _ => None,
    }
}

/// Static output column shape of a query node for outer `ORDER BY` resolution.
pub(super) enum NodeOutputColumns {
    /// Uniform known column list across all emitted rows.
    Uniform(Vec<order_by::OutputColumn>),
    /// Heterogeneous `UNION` whose branches have known, differing column names; holds the union
    /// of column names across all branches.
    Heterogeneous(HashSet<String>),
    /// Dynamic schema (e.g. `SELECT *`).
    Dynamic,
}

pub(super) fn output_columns_of_node(node: &types::Node) -> NodeOutputColumns {
    match node {
        types::Node::Map(named_list, _) => {
            if named_list.is_empty()
                || named_list
                    .iter()
                    .any(|n| matches!(n, types::Named::Star | types::Named::StarExcept(_)))
            {
                return NodeOutputColumns::Dynamic;
            }
            NodeOutputColumns::Uniform(
                named_list
                    .iter()
                    .enumerate()
                    .map(|(position, named)| match named {
                        types::Named::Expression(_, name) => {
                            let col_name = name.clone().unwrap_or_else(|| format!("_{position}"));
                            let path = PathExpr::new(vec![PathSegment::AttrName(col_name.clone())]);
                            order_by::OutputColumn {
                                name: col_name,
                                path: Some(path),
                                expr: None,
                            }
                        }
                        types::Named::Star | types::Named::StarExcept(_) => unreachable!(),
                    })
                    .collect(),
            )
        }
        types::Node::GroupBy(fields, aggregates, _) => {
            let mut cols: Vec<order_by::OutputColumn> = fields
                .iter()
                .map(|field| {
                    let name = field.unwrap_last();
                    let path = PathExpr::new(vec![PathSegment::AttrName(name.clone())]);
                    order_by::OutputColumn {
                        name,
                        path: Some(path),
                        expr: None,
                    }
                })
                .collect();
            for (index, aggregate) in aggregates.iter().enumerate() {
                let name = aggregate
                    .name_opt
                    .clone()
                    .unwrap_or_else(|| format!("_{}", fields.len() + index + 1));
                let path = PathExpr::new(vec![PathSegment::AttrName(name.clone())]);
                cols.push(order_by::OutputColumn {
                    name,
                    path: Some(path),
                    expr: None,
                });
            }
            NodeOutputColumns::Uniform(cols)
        }
        types::Node::Filter(_, child)
        | types::Node::Distinct(child)
        | types::Node::Limit(_, child)
        | types::Node::Offset(_, child)
        | types::Node::OrderBy(_, _, child) => output_columns_of_node(child),
        types::Node::Intersect(left, _, _) | types::Node::Except(left, _, _) => output_columns_of_node(left),
        types::Node::Union(left, right) => match (output_columns_of_node(left), output_columns_of_node(right)) {
            (NodeOutputColumns::Uniform(lcols), NodeOutputColumns::Uniform(rcols)) => {
                let same_names =
                    lcols.len() == rcols.len() && lcols.iter().zip(rcols.iter()).all(|(l, r)| l.name == r.name);
                if same_names {
                    NodeOutputColumns::Uniform(lcols)
                } else {
                    let names: HashSet<String> = lcols.into_iter().chain(rcols).map(|c| c.name).collect();
                    NodeOutputColumns::Heterogeneous(names)
                }
            }
            (NodeOutputColumns::Heterogeneous(mut lnames), NodeOutputColumns::Uniform(rcols)) => {
                lnames.extend(rcols.into_iter().map(|c| c.name));
                NodeOutputColumns::Heterogeneous(lnames)
            }
            (NodeOutputColumns::Uniform(lcols), NodeOutputColumns::Heterogeneous(mut rnames)) => {
                rnames.extend(lcols.into_iter().map(|c| c.name));
                NodeOutputColumns::Heterogeneous(rnames)
            }
            (NodeOutputColumns::Heterogeneous(mut lnames), NodeOutputColumns::Heterogeneous(rnames)) => {
                lnames.extend(rnames);
                NodeOutputColumns::Heterogeneous(lnames)
            }
            _ => NodeOutputColumns::Dynamic,
        },
        _ => NodeOutputColumns::Dynamic,
    }
}

pub(super) fn build_output_columns(
    select_columns: bool,
    aggregate: bool,
    state: &SelectPlanState,
    having_hidden: &[String],
    order_agg_hidden: &[String],
) -> Option<Vec<order_by::OutputColumn>> {
    select_columns.then(|| {
        if aggregate {
            let keys = state
                .resolved_group_by
                .iter()
                .map(|(name, expression)| order_by::OutputColumn::new(name.clone(), expression));
            let aggregates =
                state
                    .named_aggregates
                    .iter()
                    .enumerate()
                    .map(|(index, aggregate)| order_by::OutputColumn {
                        name: aggregate
                            .name_opt
                            .clone()
                            .unwrap_or_else(|| format!("_{}", state.resolved_group_by.len() + index + 1)),
                        path: None,
                        expr: None,
                    });
            keys.chain(aggregates)
                .filter(|column| !having_hidden.contains(&column.name) && !order_agg_hidden.contains(&column.name))
                .collect()
        } else {
            state
                .named_list
                .iter()
                .enumerate()
                .map(|(position, named)| match named {
                    types::Named::Expression(expression, name) => {
                        order_by::OutputColumn::new(name.clone().unwrap_or_else(|| format!("_{position}")), expression)
                    }
                    types::Named::Star | types::Named::StarExcept(_) => unreachable!("a SELECT list without `*`"),
                })
                .collect()
        }
    })
}

fn map_order_expr_columns(
    expr: &ast::Expression,
    f: &mut impl FnMut(&PathExpr) -> ParseResult<PathExpr>,
) -> ParseResult<ast::Expression> {
    match expr {
        ast::Expression::Column(path) => Ok(ast::Expression::Column(f(path)?)),
        other => other
            .clone()
            .try_map_children(|child| map_order_expr_columns(&child, f)),
    }
}

fn push_hidden_expr(
    list: &mut Vec<(types::Expression, String)>,
    expr: types::Expression,
    columns: &[order_by::OutputColumn],
    extra_reserved: &[String],
    prefix: &str,
) -> PathExpr {
    let name = match list.iter().find(|(existing, _)| existing == &expr) {
        Some((_, name)) => name.clone(),
        None => {
            let name = order_by::hidden_name_with_prefix(columns, extra_reserved, prefix, list.len());
            list.push((expr, name.clone()));
            name
        }
    };
    PathExpr::new(vec![PathSegment::AttrName(name)])
}

fn is_direct_passthrough(columns: &[order_by::OutputColumn], name: &str) -> bool {
    columns.iter().rev().find(|c| c.name == name).is_some_and(|col| {
        col.path
            .as_ref()
            .is_some_and(|p| matches!(p.path_segments.as_slice(), [PathSegment::AttrName(src)] if src == name))
    })
}

fn has_output_alias(columns: &[order_by::OutputColumn], name: &str) -> bool {
    columns.iter().any(|c| c.name == name)
}

fn scan_order_expr_needs_post(
    expr: &ast::Expression,
    plan_ctx: &PlanCtx<'_>,
    fixed_schema: Option<&crate::execution::log_schema::LogSchema>,
    columns: &[order_by::OutputColumn],
    table_aliases: &HashSet<String>,
    referenced_input_columns: &HashSet<String>,
    needs_post: &mut bool,
) -> ParseResult<()> {
    match expr {
        ast::Expression::Column(path) => {
            check_not_correlated(plan_ctx, path)?;
            if let Some(schema) = fixed_schema {
                if let [PathSegment::AttrName(name)] = path.path_segments.as_slice() {
                    if schema.field_index(name).is_none() {
                        if has_output_alias(columns, name) {
                            *needs_post = true;
                        } else {
                            return Err(ParseError::UnknownColumn(
                                name.clone(),
                                schema.field_names().collect::<Vec<_>>().join(", "),
                            ));
                        }
                    }
                }
            } else {
                match path.path_segments.as_slice() {
                    [PathSegment::AttrName(name)] => {
                        if has_output_alias(columns, name)
                            && !is_direct_passthrough(columns, name)
                            && !referenced_input_columns.contains(name)
                        {
                            *needs_post = true;
                        }
                    }
                    [PathSegment::AttrName(first), ..]
                        if !table_aliases.contains(first)
                            && has_output_alias(columns, first)
                            && !is_direct_passthrough(columns, first)
                            && !referenced_input_columns.contains(first) =>
                    {
                        *needs_post = true;
                    }
                    _ => {}
                }
            }
            Ok(())
        }
        other => {
            let _ = other.clone().try_map_children(|child| {
                scan_order_expr_needs_post(
                    &child,
                    plan_ctx,
                    fixed_schema,
                    columns,
                    table_aliases,
                    referenced_input_columns,
                    needs_post,
                )?;
                Ok::<_, ParseError>(child)
            })?;
            Ok(())
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn rewrite_scan_order_expr_for_post(
    expr: &ast::Expression,
    fixed_schema: Option<&crate::execution::log_schema::LogSchema>,
    columns: &[order_by::OutputColumn],
    table_aliases: &HashSet<String>,
    referenced_input_columns: &HashSet<String>,
    order_agg_hidden: &[String],
    select_hidden: &mut Vec<(types::Expression, String)>,
    post_aliases: &mut std::collections::HashSet<String>,
) -> ParseResult<ast::Expression> {
    let mut project_input = |path: &PathExpr| -> PathExpr {
        let hidden = push_hidden_expr(
            select_hidden,
            types::Expression::Variable(path.clone()),
            columns,
            order_agg_hidden,
            "__order_in_",
        );
        post_aliases.insert(hidden.unwrap_last());
        hidden
    };
    rewrite_scan_order_expr_for_post_inner(
        expr,
        fixed_schema,
        columns,
        table_aliases,
        referenced_input_columns,
        &mut project_input,
    )
}

fn rewrite_scan_order_expr_for_post_inner(
    expr: &ast::Expression,
    fixed_schema: Option<&crate::execution::log_schema::LogSchema>,
    columns: &[order_by::OutputColumn],
    table_aliases: &HashSet<String>,
    referenced_input_columns: &HashSet<String>,
    project_input: &mut impl FnMut(&PathExpr) -> PathExpr,
) -> ParseResult<ast::Expression> {
    match expr {
        ast::Expression::Column(path) => {
            if let Some(schema) = fixed_schema {
                if let [PathSegment::AttrName(name)] = path.path_segments.as_slice() {
                    if schema.field_index(name).is_some() {
                        if is_direct_passthrough(columns, name) {
                            return Ok(ast::Expression::Column(path.clone()));
                        }
                        let hidden = project_input(path);
                        return Ok(ast::Expression::Column(hidden));
                    }
                    // Validated as a SELECT alias in `scan_order_expr_needs_post`.
                    return Ok(ast::Expression::Column(path.clone()));
                }
                let hidden = project_input(path);
                return Ok(ast::Expression::Column(hidden));
            }
            match path.path_segments.as_slice() {
                [PathSegment::AttrName(name)] => {
                    if is_direct_passthrough(columns, name) {
                        Ok(ast::Expression::Column(path.clone()))
                    } else if has_output_alias(columns, name) && !referenced_input_columns.contains(name) {
                        // Input-first, SELECT-alias-second on dynamic schemas: read raw input
                        // when present on the row, otherwise fall back to the computed alias.
                        let hidden = project_input(path);
                        Ok(ast::Expression::CaseWhenExpression(ast::CaseWhenExpression {
                            branches: vec![(
                                ast::Expression::IsNotMissing(Box::new(ast::Expression::Column(hidden.clone()))),
                                ast::Expression::Column(hidden),
                            )],
                            else_expr: Some(Box::new(ast::Expression::Column(path.clone()))),
                        }))
                    } else {
                        let hidden = project_input(path);
                        Ok(ast::Expression::Column(hidden))
                    }
                }
                [PathSegment::AttrName(first), ..]
                    if !table_aliases.contains(first)
                        && has_output_alias(columns, first)
                        && !is_direct_passthrough(columns, first)
                        && !referenced_input_columns.contains(first) =>
                {
                    let root_path = PathExpr::new(vec![PathSegment::AttrName(first.clone())]);
                    let hidden_root = project_input(&root_path);
                    let hidden_full = project_input(path);
                    Ok(ast::Expression::CaseWhenExpression(ast::CaseWhenExpression {
                        branches: vec![(
                            ast::Expression::IsNotMissing(Box::new(ast::Expression::Column(hidden_root))),
                            ast::Expression::Column(hidden_full),
                        )],
                        else_expr: Some(Box::new(ast::Expression::Column(path.clone()))),
                    }))
                }
                _ => {
                    let hidden = project_input(path);
                    Ok(ast::Expression::Column(hidden))
                }
            }
        }
        other => other.clone().try_map_children(|child| {
            rewrite_scan_order_expr_for_post_inner(
                &child,
                fixed_schema,
                columns,
                table_aliases,
                referenced_input_columns,
                project_input,
            )
        }),
    }
}

pub(super) fn apply_order_offset_limit(
    plan_ctx: &PlanCtx<'_>,
    mut root: types::Node,
    output_columns: Option<&[order_by::OutputColumn]>,
    clauses: PostSelectClauses<'_>,
) -> ParseResult<types::Node> {
    if clauses.distinct {
        root = types::Node::Distinct(Box::new(root));
    }

    let order_agg_hidden = clauses.order_agg_hidden;
    let positional_names = clauses.positional_names;
    let table_aliases = clauses.table_aliases;
    let mut need_strip_visible = !order_agg_hidden.is_empty();
    let mut star_excluded: Vec<String> = order_agg_hidden.clone();

    if let Some(order_by_expr) = clauses.order_by {
        let mut column_names = Vec::new();
        let mut orderings = Vec::new();
        // Input expressions projected as hidden columns inside the SELECT `Map`.
        let mut select_hidden: Vec<(types::Expression, String)> = Vec::new();
        // Post-output expressions projected as hidden columns in a `Map` above `GroupBy`/`Distinct`/`Map`.
        let mut post_hidden: Vec<(types::Expression, String)> = Vec::new();
        let cols_slice = output_columns.unwrap_or(&[]);

        // Augmented context for post-output expressions so fixed-schema validation accepts output aliases.
        let mut post_aliases = plan_ctx.parsing.query_aliases.clone();
        for col in cols_slice {
            post_aliases.insert(col.name.clone());
        }
        for name in &order_agg_hidden {
            post_aliases.insert(name.clone());
        }

        let post_scope_only = clauses.aggregate || clauses.distinct || clauses.post_only_scope;
        let is_pure_star = !post_scope_only
            && matches!(&root, types::Node::Map(items, _) if items.len() == 1 && matches!(items[0], types::Named::Star));
        let fixed_schema = fixed_schema_for_ctx(plan_ctx);

        for ordering_term in order_by_expr.ordering_terms {
            let ordering = parse_ordering(ordering_term.ordering)?;
            let sort_path = match ordering_term.expr {
                ast::Expression::Value(ast::Value::Integral(pos)) => {
                    if let Some(ref names) = positional_names {
                        if pos < 1 || (pos as usize) > names.len() {
                            return Err(ParseError::InvalidArguments(format!(
                                "ORDER BY position {pos} is out of range (1..={})",
                                names.len()
                            )));
                        }
                        PathExpr::new(vec![PathSegment::AttrName(names[(pos as usize) - 1].clone())])
                    } else if let Some(columns) = output_columns.filter(|cols| !cols.is_empty()) {
                        if pos < 1 || (pos as usize) > columns.len() {
                            return Err(ParseError::InvalidArguments(format!(
                                "ORDER BY position {pos} is out of range (1..={})",
                                columns.len()
                            )));
                        }
                        let idx = (pos as usize) - 1;
                        let target = &columns[idx];
                        let is_effective = columns.iter().rposition(|c| c.name == target.name) == Some(idx);
                        if is_effective || post_scope_only {
                            PathExpr::new(vec![PathSegment::AttrName(target.name.clone())])
                        } else if let Some(ref expr) = target.expr {
                            push_hidden_expr(&mut select_hidden, expr.clone(), columns, &order_agg_hidden, "__order_")
                        } else {
                            PathExpr::new(vec![PathSegment::AttrName(target.name.clone())])
                        }
                    } else {
                        return Err(ParseError::InvalidArguments(
                            "ORDER BY position cannot be used with SELECT * or heterogeneous set operations".into(),
                        ));
                    }
                }
                ast::Expression::Value(ast::Value::Float(f)) => {
                    return Err(ParseError::InvalidArguments(format!(
                        "ORDER BY position must be an integer, got {f}"
                    )));
                }
                ast::Expression::Column(key) => {
                    let is_hidden_agg = matches!(
                        key.path_segments.as_slice(),
                        [PathSegment::AttrName(name)] if order_agg_hidden.iter().any(|h| h == name)
                    );
                    if is_hidden_agg {
                        key
                    } else {
                        match output_columns {
                            None => {
                                check_not_correlated(plan_ctx, &key)?;
                                if clauses.heterogeneous_names.is_some() {
                                    // Heterogeneous UNION branches have different column names: a bare
                                    // column cannot be resolved uniformly across branches.
                                    return Err(ParseError::OrderByNotInOutput(order_by::display(&key)));
                                }
                                validate_fixed_schema_column(plan_ctx, &key)?;
                                key
                            }
                            Some(columns) => match order_by::resolve_with_aliases(columns, &key, table_aliases) {
                                order_by::OrderKey::Output(path) => path,
                                order_by::OrderKey::Input if clauses.aggregate => {
                                    return Err(ParseError::OrderByNotGrouped(order_by::display(&key)));
                                }
                                order_by::OrderKey::Input if clauses.distinct => {
                                    return Err(ParseError::OrderByNotInDistinct(order_by::display(&key)));
                                }
                                order_by::OrderKey::Input if clauses.post_only_scope => {
                                    check_not_correlated(plan_ctx, &key)?;
                                    return Err(ParseError::OrderByNotInOutput(order_by::display(&key)));
                                }
                                order_by::OrderKey::Input => {
                                    check_not_correlated(plan_ctx, &key)?;
                                    validate_fixed_schema_column(plan_ctx, &key)?;
                                    push_hidden_expr(
                                        &mut select_hidden,
                                        types::Expression::Variable(key),
                                        columns,
                                        &order_agg_hidden,
                                        "__order_",
                                    )
                                }
                            },
                        }
                    }
                }
                expr if post_scope_only => {
                    // For SELECT DISTINCT, allow ordering by an expression that identically
                    // matches a selected output expression (e.g. `SELECT DISTINCT a + 1 AS x ... ORDER BY a + 1`).
                    let matched_selected = if clauses.distinct && !clauses.aggregate {
                        output_columns.and_then(|columns| {
                            parse_value_expression_ctx(plan_ctx, &expr)
                                .ok()
                                .and_then(|lowered| order_by::resolve_expression(columns, &lowered))
                        })
                    } else {
                        None
                    };
                    if let Some(path) = matched_selected {
                        path
                    } else {
                        let rewritten = map_order_expr_columns(&expr, &mut |path| {
                            if let [PathSegment::AttrName(name)] = path.path_segments.as_slice() {
                                if order_agg_hidden.iter().any(|h| h == name) {
                                    return Ok(path.clone());
                                }
                            }
                            match output_columns {
                                Some(columns) => match order_by::resolve_with_aliases(columns, path, table_aliases) {
                                    order_by::OrderKey::Output(resolved) => Ok(resolved),
                                    order_by::OrderKey::Input if clauses.aggregate => {
                                        Err(ParseError::OrderByNotGrouped(order_by::display(path)))
                                    }
                                    order_by::OrderKey::Input if clauses.distinct => {
                                        Err(ParseError::OrderByNotInDistinct(order_by::display(path)))
                                    }
                                    order_by::OrderKey::Input => {
                                        check_not_correlated(plan_ctx, path)?;
                                        Err(ParseError::OrderByNotInOutput(order_by::display(path)))
                                    }
                                },
                                None => {
                                    check_not_correlated(plan_ctx, path)?;
                                    if let Some(branch_names) = clauses.heterogeneous_names {
                                        let root = match path.path_segments.first() {
                                            Some(PathSegment::AttrName(n) | PathSegment::ArrayIndex(n, _)) => {
                                                Some(n.as_str())
                                            }
                                            _ => None,
                                        };
                                        if !root.is_some_and(|n| branch_names.contains(n)) {
                                            return Err(ParseError::OrderByNotInOutput(order_by::display(path)));
                                        }
                                    }
                                    Ok(path.clone())
                                }
                            }
                        })?;
                        let post_parsing = common::ParsingContext {
                            data_sources: plan_ctx.parsing.data_sources.clone(),
                            registry: plan_ctx.parsing.registry.clone(),
                            query_aliases: post_aliases.clone(),
                        };
                        let post_ctx = PlanCtx {
                            parsing: &post_parsing,
                            ctes: plan_ctx.ctes,
                            uses_cte_source: plan_ctx.uses_cte_source,
                            forbidden_outer_aliases: plan_ctx.forbidden_outer_aliases,
                            enclosing_aliases: plan_ctx.enclosing_aliases,
                            defer_correlated_checks: plan_ctx.defer_correlated_checks,
                        };
                        let logical_expr = *parse_value_expression_ctx(&post_ctx, &rewritten)?;
                        let prefix = if output_columns.is_none() {
                            "\u{0}__logq_order_post_"
                        } else {
                            "__order_post_"
                        };
                        let path =
                            push_hidden_expr(&mut post_hidden, logical_expr, cols_slice, &order_agg_hidden, prefix);
                        if output_columns.is_none() {
                            star_excluded.push(path.unwrap_last());
                        }
                        path
                    }
                }
                expr => {
                    // DuckDB/SQL scoping for non-aggregate, non-DISTINCT ORDER BY expressions:
                    // resolve identifiers against FROM input columns first, then fall back to
                    // SELECT aliases, rejecting unknown bare columns on fixed schemas.
                    match output_columns {
                        Some(columns) => {
                            let mut needs_post = false;
                            scan_order_expr_needs_post(
                                &expr,
                                plan_ctx,
                                fixed_schema.as_ref(),
                                columns,
                                table_aliases,
                                clauses.referenced_input_columns,
                                &mut needs_post,
                            )?;
                            if needs_post {
                                let rewritten = rewrite_scan_order_expr_for_post(
                                    &expr,
                                    fixed_schema.as_ref(),
                                    columns,
                                    table_aliases,
                                    clauses.referenced_input_columns,
                                    &order_agg_hidden,
                                    &mut select_hidden,
                                    &mut post_aliases,
                                )?;
                                let post_parsing = common::ParsingContext {
                                    data_sources: plan_ctx.parsing.data_sources.clone(),
                                    registry: plan_ctx.parsing.registry.clone(),
                                    query_aliases: post_aliases.clone(),
                                };
                                let post_ctx = PlanCtx {
                                    parsing: &post_parsing,
                                    ctes: plan_ctx.ctes,
                                    uses_cte_source: plan_ctx.uses_cte_source,
                                    forbidden_outer_aliases: plan_ctx.forbidden_outer_aliases,
                                    enclosing_aliases: plan_ctx.enclosing_aliases,
                                    defer_correlated_checks: plan_ctx.defer_correlated_checks,
                                };
                                let logical_expr = *parse_value_expression_ctx(&post_ctx, &rewritten)?;
                                push_hidden_expr(
                                    &mut post_hidden,
                                    logical_expr,
                                    columns,
                                    &order_agg_hidden,
                                    "__order_post_",
                                )
                            } else {
                                let input_parsing = common::ParsingContext {
                                    data_sources: plan_ctx.parsing.data_sources.clone(),
                                    registry: plan_ctx.parsing.registry.clone(),
                                    query_aliases: std::collections::HashSet::new(),
                                };
                                let input_ctx = PlanCtx {
                                    parsing: &input_parsing,
                                    ctes: plan_ctx.ctes,
                                    uses_cte_source: plan_ctx.uses_cte_source,
                                    forbidden_outer_aliases: plan_ctx.forbidden_outer_aliases,
                                    enclosing_aliases: plan_ctx.enclosing_aliases,
                                    defer_correlated_checks: plan_ctx.defer_correlated_checks,
                                };
                                let logical_expr = *parse_value_expression_ctx(&input_ctx, &expr)?;
                                if let Some(existing) = order_by::resolve_expression(columns, &logical_expr) {
                                    existing
                                } else {
                                    push_hidden_expr(
                                        &mut select_hidden,
                                        logical_expr,
                                        columns,
                                        &order_agg_hidden,
                                        "__order_",
                                    )
                                }
                            }
                        }
                        None => {
                            let input_parsing = common::ParsingContext {
                                data_sources: plan_ctx.parsing.data_sources.clone(),
                                registry: plan_ctx.parsing.registry.clone(),
                                query_aliases: std::collections::HashSet::new(),
                            };
                            let input_ctx = PlanCtx {
                                parsing: &input_parsing,
                                ctes: plan_ctx.ctes,
                                uses_cte_source: plan_ctx.uses_cte_source,
                                forbidden_outer_aliases: plan_ctx.forbidden_outer_aliases,
                                enclosing_aliases: plan_ctx.enclosing_aliases,
                                defer_correlated_checks: plan_ctx.defer_correlated_checks,
                            };
                            let logical_expr = *parse_value_expression_ctx(&input_ctx, &expr)?;
                            // `SELECT * ... ORDER BY <expr>`: NUL-prefixed hidden column name
                            // cannot collide with any user JSON field (e.g. `__order_post_0`).
                            let target = if is_pure_star {
                                &mut select_hidden
                            } else {
                                &mut post_hidden
                            };
                            let path = push_hidden_expr(
                                target,
                                logical_expr,
                                &[],
                                &order_agg_hidden,
                                "\u{0}__logq_order_post_",
                            );
                            star_excluded.push(path.unwrap_last());
                            path
                        }
                    }
                }
            };
            // Flatten multi-segment / indexed sort keys (`obj.b`, `arr[0]`) into a hidden
            // single-segment column so `BatchOrderByOperator`, `MorselTopNStream`, and external
            // sort spill handle them natively.
            let sort_path = if matches!(sort_path.path_segments.as_slice(), [PathSegment::AttrName(_)]) {
                sort_path
            } else {
                let prefix = if output_columns.is_none() {
                    "\u{0}__logq_order_path_"
                } else {
                    "__order_path_"
                };
                let target = if is_pure_star {
                    &mut select_hidden
                } else {
                    &mut post_hidden
                };
                let path = push_hidden_expr(
                    target,
                    types::Expression::Variable(sort_path),
                    cols_slice,
                    &order_agg_hidden,
                    prefix,
                );
                if output_columns.is_none() {
                    star_excluded.push(path.unwrap_last());
                }
                path
            };
            column_names.push(sort_path);
            orderings.push(ordering);
        }

        let select_hidden_names: Vec<String> = select_hidden.iter().map(|(_, n)| n.clone()).collect();
        if !select_hidden.is_empty() {
            let types::Node::Map(named_list, _) = &mut root else {
                unreachable!("a SELECT list without aggregates or DISTINCT is the plan's top Map");
            };
            named_list.extend(
                select_hidden
                    .into_iter()
                    .map(|(expr, name)| types::Named::Expression(expr, Some(name))),
            );
            need_strip_visible = true;
        }
        if !post_hidden.is_empty() {
            let mut map_items = match output_columns {
                Some(columns) => {
                    let mut items = order_by::visible(columns);
                    for name in order_agg_hidden.iter().chain(select_hidden_names.iter()) {
                        let path = PathExpr::new(vec![PathSegment::AttrName(name.clone())]);
                        if column_names.contains(&path) {
                            items.push(types::Named::Expression(
                                types::Expression::Variable(path),
                                Some(name.clone()),
                            ));
                        }
                    }
                    items
                }
                None => vec![types::Named::Star],
            };
            map_items.extend(
                post_hidden
                    .into_iter()
                    .map(|(expr, name)| types::Named::Expression(expr, Some(name))),
            );
            root = types::Node::Map(map_items, Box::new(root));
            need_strip_visible = true;
        }
        root = types::Node::OrderBy(column_names, orderings, Box::new(root));
    }

    if let Some(offset_expr) = clauses.offset {
        if offset_expr.row_count > 0 {
            root = types::Node::Offset(offset_expr.row_count, Box::new(root));
        }
    }

    if let Some(limit_expr) = clauses.limit {
        root = types::Node::Limit(limit_expr.row_count, Box::new(root));
    }

    // Above LIMIT, so `LIMIT` over `ORDER BY` stays one top-N operator.
    if need_strip_visible {
        if let Some(columns) = output_columns {
            root = types::Node::Map(order_by::visible(columns), Box::new(root));
        } else if !star_excluded.is_empty() {
            root = types::Node::Map(vec![types::Named::StarExcept(star_excluded)], Box::new(root));
        }
    }
    Ok(root)
}
