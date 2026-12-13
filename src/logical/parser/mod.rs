//! Builds the logical plan from the AST: resolves tables, separates aggregates from scalar
//! projection, binds HAVING, and places Filter, Map, GroupBy, Distinct, OrderBy, Limit, joins
//! and set operations according to query semantics.

pub(super) mod binder;
mod error;
mod expr;
mod from;
mod group_by;
mod post_select;
mod select_names;

pub use error::{ParseError, ParseResult};
pub(super) use expr::is_aggregate_name;
pub(super) use select_names::path_name;

use self::binder::{QueryScope, align_setop_right_columns, derive_plan_ctx, parsing_with_aliases};
#[cfg(test)]
use self::expr::{parse_aggregate, parse_condition, parse_logic, parse_logic_expression, parse_value_expression};
use self::expr::{parse_logic_ctx, parse_value_expression_ctx};
use self::from::{
    build_from_node, check_env, extract_equi_predicates_from_ast, get_alias_for_ref, primary_file_format,
};
use self::group_by::{
    SelectPlanState, apply_group_by_and_having, bind_select_clause, expand_group_by_ordinals, resolve_group_by_keys,
};
use self::post_select::{
    NodeOutputColumns, PostSelectClauses, apply_order_offset_limit, build_output_columns, output_columns_of_node,
};

use super::types;
use crate::common::types as common;
#[cfg(test)]
use crate::common::types::ParsingContext;
use crate::functions::FunctionRegistry;
use crate::syntax::ast::{self, PathExpr, PathSegment};
use hashbrown::{HashMap, HashSet};
use std::sync::Arc;

struct PlanCtx<'a> {
    parsing: &'a common::ParsingContext,
    ctes: &'a HashMap<String, types::Node>,
    uses_cte_source: bool,
    /// Enclosing queries' `FROM` aliases strictly outside the current `SELECT` block.
    outer_aliases: &'a HashSet<String>,
    /// Enclosing query `FROM` aliases not bound in this subquery's own `FROM` clause.
    forbidden_outer_aliases: &'a HashSet<String>,
    /// All `FROM` aliases visible in this query (enclosing union local), passed to nested subqueries.
    enclosing_aliases: &'a HashSet<String>,
    /// Occurrence counts of each alias in this block's own `FROM` clause, so derived tables
    /// shadowing a sibling table alias still reject correlated references to that sibling.
    local_alias_counts: &'a HashMap<String, usize>,
}

/// Flatten a left-deep `CrossJoin` chain into its ordered leaf nodes `[t0, t1, ..., t_{n-1}]`.
fn flatten_cross_join_chain(node: types::Node) -> Vec<types::Node> {
    fn walk(n: types::Node, out: &mut Vec<types::Node>) {
        match n {
            types::Node::CrossJoin(left, right) => {
                walk(*left, out);
                out.push(*right);
            }
            other => out.push(other),
        }
    }
    let mut out = Vec::new();
    walk(node, &mut out);
    out
}

/// Apply `WHERE` before `SELECT` projection (SQL order: `FROM -> WHERE -> SELECT`), rewriting
/// 2+ table comma-join `CrossJoin` chains with leading error-free equi-predicates in `WHERE`
/// directly into left-deep `HashJoin` nodes while keeping remaining predicates above the join
/// (where `push_filters_below_joins` can further push single-side filters).
fn apply_where_clause(
    plan_ctx: &PlanCtx<'_>,
    mut root: types::Node,
    comma_join_aliases: Option<Vec<String>>,
    where_expr_opt: Option<ast::WhereExpression>,
) -> ParseResult<types::Node> {
    let Some(where_expr) = where_expr_opt else {
        return Ok(root);
    };
    if matches!(&root, types::Node::CrossJoin(_, _)) {
        if let Some(aliases) = comma_join_aliases {
            let tables = flatten_cross_join_chain(root);
            if tables.len() == aliases.len() && tables.len() >= 2 {
                let mut iter = tables.into_iter().zip(aliases);
                let (first_node, first_alias) = iter.next().unwrap();
                let mut left_aliases: HashSet<String> = HashSet::new();
                left_aliases.insert(first_alias);
                let mut current = first_node;
                let mut remaining_where: Option<ast::Expression> = Some(where_expr.expr);
                let mut any_hash = false;

                for (right_node, right_alias) in iter {
                    let equi_keys = if let Some(ref expr) = remaining_where {
                        let (keys, residual) = extract_equi_predicates_from_ast(expr, &left_aliases, &right_alias);
                        if !keys.is_empty() {
                            remaining_where = residual;
                            any_hash = true;
                        }
                        keys
                    } else {
                        Vec::new()
                    };
                    if !equi_keys.is_empty() {
                        current = types::Node::HashJoin {
                            left: Box::new(current),
                            right: Box::new(right_node),
                            equi_keys,
                            residual: None,
                            join_type: types::LogicalJoinType::Inner,
                        };
                    } else {
                        current = types::Node::CrossJoin(Box::new(current), Box::new(right_node));
                    }
                    left_aliases.insert(right_alias);
                }

                if any_hash {
                    if let Some(rem) = remaining_where {
                        let filter_formula = parse_logic_ctx(plan_ctx, &rem)?;
                        return Ok(types::Node::Filter(filter_formula, Box::new(current)));
                    }
                    return Ok(current);
                }
                // Nothing was upgraded; reconstruct Filter over the original CrossJoin chain.
                let filter_formula = parse_logic_ctx(plan_ctx, remaining_where.as_ref().unwrap())?;
                return Ok(types::Node::Filter(filter_formula, Box::new(current)));
            }
            // Length mismatch (should not happen for FromClause::Tables) — rebuild chain.
            let mut iter = tables.into_iter();
            let mut rebuilt = iter.next().unwrap();
            for right in iter {
                rebuilt = types::Node::CrossJoin(Box::new(rebuilt), Box::new(right));
            }
            root = rebuilt;
        }
    }
    let filter_formula = parse_logic_ctx(plan_ctx, &where_expr.expr)?;
    root = types::Node::Filter(filter_formula, Box::new(root));
    Ok(root)
}

/// Upper bound on logical plan nodes produced during CTE expansion to prevent exponential OOM
/// from nested `WITH` DAGs (`c(i) = c(i-1) UNION ALL c(i-1)`).
const MAX_PLAN_NODES: usize = 100_000;

pub(crate) fn parse_query_top(
    q: ast::Query,
    data_sources: common::DataSourceRegistry,
    registry: Arc<FunctionRegistry>,
) -> ParseResult<types::Node> {
    let empty_ctes = HashMap::new();
    let empty_aliases = HashSet::new();
    parse_query_top_with_ctes(q, data_sources, registry, &empty_ctes, &empty_aliases)
}

pub(super) fn parse_query_top_with_ctes(
    q: ast::Query,
    data_sources: common::DataSourceRegistry,
    registry: Arc<FunctionRegistry>,
    outer_ctes: &HashMap<String, types::Node>,
    outer_aliases: &HashSet<String>,
) -> ParseResult<types::Node> {
    match q {
        ast::Query::With { ctes, body } => {
            let mut scoped_ctes = outer_ctes.clone();
            let mut local_names = HashSet::new();
            for cte in ctes {
                if !local_names.insert(cte.name.clone()) {
                    return Err(ParseError::DuplicateCte(cte.name));
                }
                let cte_node = parse_query_top_with_ctes(
                    *cte.query,
                    data_sources.clone(),
                    registry.clone(),
                    &scoped_ctes,
                    outer_aliases,
                )?;
                if cte_node.node_count_capped(MAX_PLAN_NODES + 1) > MAX_PLAN_NODES {
                    return Err(ParseError::PlanSizeLimitExceeded);
                }
                scoped_ctes.insert(cte.name, cte_node);
            }
            let body_node = parse_query_top_with_ctes(*body, data_sources, registry, &scoped_ctes, outer_aliases)?;
            if body_node.node_count_capped(MAX_PLAN_NODES + 1) > MAX_PLAN_NODES {
                return Err(ParseError::PlanSizeLimitExceeded);
            }
            Ok(body_node)
        }
        ast::Query::Select(stmt) => parse_query_with_ctes(*stmt, data_sources, registry, outer_ctes, outer_aliases),
        ast::Query::SetOp { op, all, left, right } => {
            let left_node =
                parse_query_top_with_ctes(*left, data_sources.clone(), registry.clone(), outer_ctes, outer_aliases)?;
            let mut right_node = parse_query_top_with_ctes(*right, data_sources, registry, outer_ctes, outer_aliases)?;
            if let (NodeOutputColumns::Uniform(lcols), NodeOutputColumns::Uniform(rcols)) =
                (output_columns_of_node(&left_node), output_columns_of_node(&right_node))
            {
                if lcols.len() != rcols.len() {
                    return Err(ParseError::InvalidSetOperation(format!(
                        "set operation branches must have the same number of columns (left has {}, right has {})",
                        lcols.len(),
                        rcols.len()
                    )));
                }
                let same_names = lcols.iter().zip(rcols.iter()).all(|(l, r)| l.name == r.name);
                if !same_names {
                    right_node = align_setop_right_columns(right_node, &lcols, &rcols);
                }
            }
            match op {
                ast::SetOperator::Union => {
                    let union_node = types::Node::Union(Box::new(left_node), Box::new(right_node));
                    if all {
                        Ok(union_node)
                    } else {
                        Ok(types::Node::Distinct(Box::new(union_node)))
                    }
                }
                ast::SetOperator::Intersect => {
                    Ok(types::Node::Intersect(Box::new(left_node), Box::new(right_node), all))
                }
                ast::SetOperator::Except => Ok(types::Node::Except(Box::new(left_node), Box::new(right_node), all)),
            }
        }
        ast::Query::Ordered {
            query,
            order_by,
            limit,
            offset,
        } => {
            let mut root = parse_query_top_with_ctes(
                *query,
                data_sources.clone(),
                registry.clone(),
                outer_ctes,
                outer_aliases,
            )?;
            let output_columns = match output_columns_of_node(&root) {
                NodeOutputColumns::Uniform(cols) => Some(cols),
                NodeOutputColumns::Dynamic => None,
            };
            let scope = QueryScope::for_ordered(output_columns.as_deref(), outer_aliases);
            let parsing_context = common::ParsingContext {
                data_sources,
                registry,
                query_aliases: scope.query_aliases,
            };
            let plan_ctx = PlanCtx {
                parsing: &parsing_context,
                ctes: outer_ctes,
                uses_cte_source: scope.uses_cte_source,
                outer_aliases,
                forbidden_outer_aliases: &scope.forbidden_outer_aliases,
                enclosing_aliases: &scope.enclosing_aliases,
                local_alias_counts: &scope.local_alias_counts,
            };
            root = apply_order_offset_limit(
                &plan_ctx,
                root,
                output_columns.as_deref(),
                PostSelectClauses {
                    order_by,
                    offset,
                    limit,
                    distinct: false,
                    aggregate: false,
                    post_only_scope: true,
                    order_agg_hidden: Vec::new(),
                    order_hidden_keys: Vec::new(),
                    positional_names: None,
                    table_aliases: &scope.local_aliases,
                    referenced_input_columns: &scope.referenced_input_columns,
                },
            )?;
            Ok(super::optimizer::optimize_plan(root))
        }
    }
}

/// If `select_expr` is an unaliased qualified star (`SELECT x.*` or `SELECT a.b.*`), return
/// the prefix path before `.*`. Aliased forms (`SELECT nested.* AS values`) keep PartiQL
/// path-wildcard array semantics and return `None`.
pub(super) fn qualified_star_prefix(select_expr: &ast::SelectExpression) -> Option<ast::PathExpr> {
    let ast::SelectExpression::Expression(expr, None) = select_expr else {
        return None;
    };
    let ast::Expression::Column(path) = &**expr else {
        return None;
    };
    if path.path_segments.len() >= 2 && matches!(path.path_segments.last(), Some(ast::PathSegment::WildcardAttr)) {
        Some(ast::PathExpr::new(
            path.path_segments[..path.path_segments.len() - 1].to_vec(),
        ))
    } else {
        None
    }
}

fn expr_references_single_table_alias(expr: &ast::Expression, alias: &str, has_explicit_alias: bool) -> bool {
    if let ast::Expression::Column(path) = expr {
        if let Some(PathSegment::AttrName(first)) = path.path_segments.first() {
            if first == alias && (path.path_segments.len() >= 2 || has_explicit_alias) {
                return true;
            }
        }
    }
    let mut found = false;
    expr.for_each_child(|child| {
        if !found && expr_references_single_table_alias(child, alias, has_explicit_alias) {
            found = true;
        }
    });
    found
}

/// Whether a single-table `SELECT` references its table name or `AS` alias as a qualifier
/// (`u.id`, `u.*`, `s.k`) or as an explicit whole-row alias (`SELECT x FROM it AS x`).
/// Multi-table `FROM` clauses always bind table scopes inside `build_from_node`.
fn single_table_scope_needed(query: &ast::SelectStatement) -> bool {
    let ast::FromClause::Tables(refs) = &query.from_clause else {
        return false;
    };
    if refs.len() != 1 {
        return false;
    }
    let Some(alias) = get_alias_for_ref(&refs[0]) else {
        return false;
    };
    let has_explicit_alias = refs[0].as_clause.is_some();
    let in_select = match &query.select_clause {
        ast::SelectClause::SelectExpressions(exprs) => exprs.iter().any(|se| match se {
            ast::SelectExpression::Star => false,
            ast::SelectExpression::Expression(expr, _) => {
                expr_references_single_table_alias(expr, &alias, has_explicit_alias)
            }
        }),
        ast::SelectClause::ValueConstructor(vc) => match vc {
            ast::ValueConstructor::Expression(expr) => {
                expr_references_single_table_alias(expr, &alias, has_explicit_alias)
            }
            ast::ValueConstructor::TupleConstructor(tc) => tc
                .key_values
                .iter()
                .any(|(_, expr)| expr_references_single_table_alias(expr, &alias, has_explicit_alias)),
            ast::ValueConstructor::ArrayConstructor(ac) => ac
                .values
                .iter()
                .any(|expr| expr_references_single_table_alias(expr, &alias, has_explicit_alias)),
        },
    };
    if in_select {
        return true;
    }
    if query
        .where_expr_opt
        .as_ref()
        .is_some_and(|w| expr_references_single_table_alias(&w.expr, &alias, has_explicit_alias))
    {
        return true;
    }
    if query.group_by_exprs_opt.as_ref().is_some_and(|gb| {
        gb.exprs
            .iter()
            .any(|r| expr_references_single_table_alias(&r.column_expr, &alias, has_explicit_alias))
    }) {
        return true;
    }
    if query
        .having_expr_opt
        .as_ref()
        .is_some_and(|h| expr_references_single_table_alias(&h.expr, &alias, has_explicit_alias))
    {
        return true;
    }
    if query.order_by_expr_opt.as_ref().is_some_and(|o| {
        o.ordering_terms
            .iter()
            .any(|t| expr_references_single_table_alias(&t.expr, &alias, has_explicit_alias))
    }) {
        return true;
    }
    false
}

fn fixed_schema_for_query(
    query: &ast::SelectStatement,
    data_sources: &common::DataSourceRegistry,
    ctes: &HashMap<String, types::Node>,
) -> Option<crate::execution::log_schema::LogSchema> {
    let uses_cte_or_sub =
        query
            .from_clause
            .collect_table_references()
            .iter()
            .any(|table_ref| match &table_ref.source {
                ast::TableSource::Subquery(_) => true,
                ast::TableSource::Path(path_expr) => matches!(
                    path_expr.path_segments.first(),
                    Some(PathSegment::AttrName(name)) if ctes.contains_key(name)
                ),
            });
    binder::fixed_schema_for_sources(data_sources, uses_cte_or_sub)
}

/// The first function the SELECT list calls that does not exist or takes another number of
/// arguments.
fn invalid_call_in_select(query: &ast::SelectStatement, registry: &FunctionRegistry) -> Option<ParseError> {
    fn find(expression: &ast::Expression, registry: &FunctionRegistry) -> Option<ParseError> {
        if let ast::Expression::FuncCall(name, arguments, _) = expression {
            if !is_aggregate_name(name) {
                if let Err(error) = registry.validate(name, arguments.len()) {
                    return Some(ParseError::from(error));
                }
            }
        }
        let mut found = None;
        expression.for_each_child(|child| {
            if found.is_none() {
                found = find(child, registry);
            }
        });
        found
    }
    let ast::SelectClause::SelectExpressions(items) = &query.select_clause else {
        return None;
    };
    items.iter().find_map(|item| match item {
        ast::SelectExpression::Expression(expression, _) => find(expression, registry),
        ast::SelectExpression::Star => None,
    })
}

fn order_expr_may_reference_key(expr: &ast::Expression, key_name: &str, raw_attr: Option<&str>) -> bool {
    if let ast::Expression::Column(path) = expr {
        if path.path_segments.iter().any(|seg| match seg {
            PathSegment::AttrName(n) | PathSegment::ArrayIndex(n, _) => {
                n == key_name || raw_attr.is_some_and(|raw| n == raw)
            }
            _ => false,
        }) {
            return true;
        }
    }
    let mut found = false;
    expr.for_each_child(|child| {
        if !found && order_expr_may_reference_key(child, key_name, raw_attr) {
            found = true;
        }
    });
    found
}

#[cfg(test)]
pub(crate) fn parse_query(
    query: ast::SelectStatement,
    data_sources: common::DataSourceRegistry,
    registry: Arc<FunctionRegistry>,
) -> ParseResult<types::Node> {
    let empty_ctes = HashMap::new();
    let empty_aliases = HashSet::new();
    parse_query_with_ctes(query, data_sources, registry, &empty_ctes, &empty_aliases)
}

fn parse_query_with_ctes(
    mut query: ast::SelectStatement,
    data_sources: common::DataSourceRegistry,
    registry: Arc<FunctionRegistry>,
    ctes: &HashMap<String, types::Node>,
    outer_aliases: &HashSet<String>,
) -> ParseResult<types::Node> {
    expand_group_by_ordinals(&mut query)?;
    select_names::name_select_items(&mut query);
    let include_table_scopes = single_table_scope_needed(&query);
    let fixed_schema = fixed_schema_for_query(&query, &data_sources, ctes);
    let compound_select = match super::having::rewrite_compound_select(&mut query, fixed_schema.as_ref()) {
        // An expression can also miss the GROUP BY keys because it calls no such function.
        Err(ParseError::GroupByFieldsMismatch) => {
            return Err(invalid_call_in_select(&query, &registry).unwrap_or(ParseError::GroupByFieldsMismatch));
        }
        rewritten => rewritten?,
    };
    if query.distinct {
        super::having::rewrite_distinct_order(&mut query, compound_select.as_ref(), fixed_schema.as_ref())?;
    }
    let hidden_order_columns =
        super::having::rewrite_order_group_keys(&mut query, compound_select.as_ref(), fixed_schema.as_ref());
    let having_rewrite = super::having::rewrite(&mut query, compound_select.as_ref(), fixed_schema.as_ref())?;
    let mut aggregate_inputs = super::aggregate_input::InputSlots::new(&query);

    check_env(&data_sources, ctes, &query.from_clause)?;

    let file_format = primary_file_format(&query.from_clause, &data_sources, ctes)?;
    let scope = QueryScope::for_select(&query, ctes, outer_aliases, having_rewrite.referenced);

    let parsing_context = common::ParsingContext {
        data_sources,
        registry,
        query_aliases: scope.query_aliases,
    };
    let plan_ctx = PlanCtx {
        parsing: &parsing_context,
        ctes,
        uses_cte_source: scope.uses_cte_source,
        outer_aliases,
        forbidden_outer_aliases: &scope.forbidden_outer_aliases,
        enclosing_aliases: &scope.enclosing_aliases,
        local_alias_counts: &scope.local_alias_counts,
    };

    let comma_join_aliases = match &query.from_clause {
        ast::FromClause::Tables(table_refs) if table_refs.len() >= 2 => {
            let aliases: Option<Vec<String>> = table_refs.iter().map(get_alias_for_ref).collect();
            aliases.filter(|list| {
                let mut seen = HashSet::with_capacity(list.len());
                list.iter().all(|a| seen.insert(a.as_str()))
            })
        }
        _ => None,
    };
    let mut root = build_from_node(&plan_ctx, query.from_clause, include_table_scopes)?;
    let mut state = SelectPlanState {
        named_aggregates: Vec::new(),
        named_list: Vec::new(),
        non_aggregates: Vec::new(),
        resolved_group_by: Vec::new(),
        select_output_names: Vec::new(),
    };

    if let Some(group_by) = &query.group_by_exprs_opt {
        resolve_group_by_keys(
            &plan_ctx,
            &query.select_clause,
            group_by,
            &scope.referenced_input_columns,
            &mut state,
        )?;
    }

    root = apply_where_clause(&plan_ctx, root, comma_join_aliases, query.where_expr_opt)?;

    // ORDER BY keys resolve against the columns of a SELECT list without `*` or `x.*` (`order_by.rs`),
    // including `SELECT VALUE ...` constructors.
    let select_columns = match &query.select_clause {
        ast::SelectClause::SelectExpressions(expressions) => {
            !expressions.is_empty()
                && !expressions.iter().any(|expression| {
                    matches!(expression, ast::SelectExpression::Star) || qualified_star_prefix(expression).is_some()
                })
        }
        ast::SelectClause::ValueConstructor(_) => true,
    };

    root = bind_select_clause(
        &plan_ctx,
        root,
        query.select_clause,
        query.group_by_exprs_opt.as_ref(),
        &mut aggregate_inputs,
        &mut state,
    )?;

    let aggregate = !state.named_aggregates.is_empty() || query.group_by_exprs_opt.is_some();
    let (output_columns, positional_names, order_agg_hidden, order_hidden_keys) =
        if let Some(ref compound) = compound_select {
            let visible_names: HashSet<&str> = compound.items.iter().map(|item| item.name.as_str()).collect();
            let mut order_agg_hidden = having_rewrite.order_hidden;
            for name in &having_rewrite.order_referenced {
                if !visible_names.contains(name.as_str()) && !order_agg_hidden.contains(name) {
                    order_agg_hidden.push(name.clone());
                }
            }
            order_agg_hidden.extend(hidden_order_columns.iter().map(|hidden| hidden.name.clone()));
            let mut order_hidden_keys = Vec::new();
            if !query.distinct {
                if let Some(ref order_by) = query.order_by_expr_opt {
                    for (key_name, key_expr) in &state.resolved_group_by {
                        if visible_names.contains(key_name.as_str()) {
                            continue;
                        }
                        let raw_attr = match key_expr {
                            types::Expression::Variable(path) => match path.path_segments.last() {
                                Some(PathSegment::AttrName(s)) => Some(s.as_str()),
                                _ => None,
                            },
                            _ => None,
                        };
                        if order_by
                            .ordering_terms
                            .iter()
                            .any(|t| order_expr_may_reference_key(&t.expr, key_name, raw_attr))
                        {
                            if !order_agg_hidden.contains(key_name) {
                                order_agg_hidden.push(key_name.clone());
                            }
                            order_hidden_keys.push(super::order_by::OutputColumn::new(key_name.clone(), key_expr));
                        }
                    }
                }
            }
            let cols: Vec<super::order_by::OutputColumn> = compound
                .items
                .iter()
                .map(|item| {
                    if let Some(ref key_name) = item.passthrough_key {
                        if let Some((_, key_expr)) = state.resolved_group_by.iter().find(|(k, _)| k == key_name) {
                            return super::order_by::OutputColumn::new(item.name.clone(), key_expr);
                        }
                    }
                    super::order_by::OutputColumn {
                        name: item.name.clone(),
                        path: None,
                        expr: None,
                    }
                })
                .collect();
            let pos_names: Vec<String> = compound.items.iter().map(|item| item.name.clone()).collect();
            (Some(cols), Some(pos_names), order_agg_hidden, order_hidden_keys)
        } else {
            let output_columns = build_output_columns(
                select_columns,
                aggregate,
                &state,
                &having_rewrite.hidden,
                &having_rewrite.order_hidden,
            );
            let positional_names = (select_columns && aggregate).then(|| {
                state
                    .select_output_names
                    .iter()
                    .filter(|name| !having_rewrite.hidden.contains(name) && !having_rewrite.order_hidden.contains(name))
                    .cloned()
                    .collect()
            });
            (
                output_columns,
                positional_names,
                having_rewrite.order_hidden,
                Vec::new(),
            )
        };

    let strip_having_hidden: &[String] = if compound_select.is_some() {
        &[]
    } else {
        &having_rewrite.hidden
    };
    root = apply_group_by_and_having(
        &plan_ctx,
        root,
        query.group_by_exprs_opt,
        query.having_expr_opt,
        strip_having_hidden,
        state,
        &file_format,
    )?;
    if let Some(column) = having_rewrite.ungrouped {
        return Err(ParseError::HavingNotGrouped(column));
    }

    if let Some(compound) = compound_select {
        let mut post_aliases = plan_ctx.parsing.query_aliases.clone();
        for name in &compound.inner_names {
            post_aliases.insert(name.clone());
        }
        for name in &order_agg_hidden {
            post_aliases.insert(name.clone());
        }
        let post_parsing = parsing_with_aliases(&plan_ctx, post_aliases);
        let post_ctx = derive_plan_ctx(&plan_ctx, &post_parsing);
        let mut post_map_items = Vec::with_capacity(compound.items.len() + order_agg_hidden.len());
        for item in &compound.items {
            let expr = *parse_value_expression_ctx(&post_ctx, &item.expr)?;
            post_map_items.push(types::Named::Expression(expr, Some(item.name.clone())));
        }
        for name in &order_agg_hidden {
            let expr = match hidden_order_columns.iter().find(|hidden| &hidden.name == name) {
                Some(hidden) => *parse_value_expression_ctx(&post_ctx, &hidden.expr)?,
                None => types::Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(name.clone())])),
            };
            post_map_items.push(types::Named::Expression(expr, Some(name.clone())));
        }
        root = types::Node::Map(post_map_items, Box::new(root));
    }

    root = apply_order_offset_limit(
        &plan_ctx,
        root,
        output_columns.as_deref(),
        PostSelectClauses {
            order_by: query.order_by_expr_opt,
            offset: query.offset_expr_opt,
            limit: query.limit_expr_opt,
            distinct: query.distinct,
            aggregate,
            post_only_scope: false,
            order_agg_hidden,
            order_hidden_keys,
            positional_names,
            table_aliases: &scope.local_aliases,
            referenced_input_columns: &scope.referenced_input_columns,
        },
    )?;

    Ok(super::optimizer::optimize_plan(root))
}

#[cfg(test)]
#[path = "../parser_tests.rs"]
mod test;
