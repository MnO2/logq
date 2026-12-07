//! Builds the logical plan from the AST: resolves tables, separates aggregates from scalar
//! projection, binds HAVING, and places Filter, Map, GroupBy, Distinct, OrderBy, Limit, joins
//! and set operations according to query semantics.

mod error;
mod expr;
mod from;
mod group_by;
mod post_select;

pub use error::{ParseError, ParseResult};
pub(super) use expr::is_aggregate_name;

#[cfg(test)]
use self::expr::{parse_aggregate, parse_condition, parse_logic, parse_logic_expression, parse_value_expression};
use self::expr::{parse_logic_ctx, parse_value_expression_ctx};
use self::from::{
    build_from_node, check_env, collect_query_aliases, extract_equi_predicates_from_ast, get_alias_for_ref,
    primary_file_format, stdin_reads,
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
use crate::syntax::ast::{self, FromClause, PathExpr, PathSegment};
use hashbrown::{HashMap, HashSet};
use std::sync::Arc;

struct PlanCtx<'a> {
    parsing: &'a common::ParsingContext,
    ctes: &'a HashMap<String, types::Node>,
    uses_cte_source: bool,
    /// Enclosing query `FROM` aliases not bound in this subquery's own `FROM` clause.
    forbidden_outer_aliases: &'a HashSet<String>,
    /// All `FROM` aliases visible in this query (enclosing union local), passed to nested subqueries.
    enclosing_aliases: &'a HashSet<String>,
}

/// Apply `WHERE` before `SELECT` projection (SQL order: `FROM -> WHERE -> SELECT`), rewriting
/// a 2-table `CrossJoin` with equi-predicates in `WHERE` directly into a `HashJoin`.
fn apply_where_clause(
    plan_ctx: &PlanCtx<'_>,
    mut root: types::Node,
    from_clause: &FromClause,
    where_expr_opt: Option<ast::WhereExpression>,
) -> ParseResult<types::Node> {
    let Some(where_expr) = where_expr_opt else {
        return Ok(root);
    };
    if let types::Node::CrossJoin(_, _) = &root {
        let table_refs = from_clause.collect_table_references();
        if table_refs.len() == 2 {
            let mut left_alias: HashSet<String> = HashSet::new();
            left_alias.insert(get_alias_for_ref(table_refs[0]));
            let right_alias = get_alias_for_ref(table_refs[1]);

            let (equi_keys, residual) = extract_equi_predicates_from_ast(&where_expr.expr, &left_alias, &right_alias);
            if !equi_keys.is_empty() {
                let residual_formula = residual.map(|r| parse_logic_ctx(plan_ctx, &r)).transpose()?;
                if let types::Node::CrossJoin(cross_left, cross_right) = root {
                    return Ok(types::Node::HashJoin {
                        left: cross_left,
                        right: cross_right,
                        equi_keys,
                        residual: residual_formula,
                        join_type: types::LogicalJoinType::Inner,
                    });
                }
            }
        }
    }
    let filter_formula = parse_logic_ctx(plan_ctx, &where_expr.expr)?;
    root = types::Node::Filter(filter_formula, Box::new(root));
    Ok(root)
}

pub(crate) fn parse_query_top(
    q: ast::Query,
    data_sources: common::DataSourceRegistry,
    registry: Arc<FunctionRegistry>,
) -> ParseResult<types::Node> {
    let empty_ctes = HashMap::new();
    let empty_aliases = HashSet::new();
    let node = parse_query_top_with_ctes(q, data_sources, registry, &empty_ctes, &empty_aliases)?;
    // A second read of stdin would see it already consumed and answer from no rows.
    match stdin_reads(&node) {
        reads if reads > 1 => Err(ParseError::StdinReadMoreThanOnce(reads)),
        _ => Ok(node),
    }
}

/// Align `right_node`'s output column names positionally to `left_cols` (SQL/DuckDB semantics
/// for `UNION`, `INTERSECT`, and `EXCEPT`).
fn align_setop_right_columns(
    right_node: types::Node,
    left_cols: &[super::order_by::OutputColumn],
    right_cols: &[super::order_by::OutputColumn],
) -> types::Node {
    fn try_rename_in_place(node: types::Node, target_names: &[&str]) -> Result<types::Node, types::Node> {
        match node {
            types::Node::Map(mut named_list, child)
                if named_list.len() == target_names.len()
                    && !named_list
                        .iter()
                        .any(|n| matches!(n, types::Named::Star | types::Named::StarExcept(_))) =>
            {
                for (named, &target) in named_list.iter_mut().zip(target_names.iter()) {
                    if let types::Named::Expression(_, name_opt) = named {
                        *name_opt = Some(target.to_string());
                    }
                }
                Ok(types::Node::Map(named_list, child))
            }
            types::Node::Limit(n, inner) => match try_rename_in_place(*inner, target_names) {
                Ok(renamed) => Ok(types::Node::Limit(n, Box::new(renamed))),
                Err(orig) => Err(types::Node::Limit(n, Box::new(orig))),
            },
            types::Node::Offset(n, inner) => match try_rename_in_place(*inner, target_names) {
                Ok(renamed) => Ok(types::Node::Offset(n, Box::new(renamed))),
                Err(orig) => Err(types::Node::Offset(n, Box::new(orig))),
            },
            other => Err(other),
        }
    }

    let target_names: Vec<&str> = left_cols.iter().map(|c| c.name.as_str()).collect();
    match try_rename_in_place(right_node, &target_names) {
        Ok(renamed) => renamed,
        Err(orig) => {
            let rename_items: Vec<types::Named> = right_cols
                .iter()
                .zip(left_cols.iter())
                .map(|(r, l)| {
                    types::Named::Expression(
                        types::Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(r.name.clone())])),
                        Some(l.name.clone()),
                    )
                })
                .collect();
            types::Node::Map(rename_items, Box::new(orig))
        }
    }
}

fn parse_query_top_with_ctes(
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
            let empty_aliases = HashSet::new();
            for cte in ctes {
                if !local_names.insert(cte.name.clone()) {
                    return Err(ParseError::InvalidArguments(format!(
                        "duplicate CTE name '{}'",
                        cte.name
                    )));
                }
                let cte_node = parse_query_top_with_ctes(
                    *cte.query,
                    data_sources.clone(),
                    registry.clone(),
                    &scoped_ctes,
                    &empty_aliases,
                )?;
                scoped_ctes.insert(cte.name, cte_node);
            }
            parse_query_top_with_ctes(*body, data_sources, registry, &scoped_ctes, outer_aliases)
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
                    return Err(ParseError::InvalidArguments(format!(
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
            let mut query_aliases = std::collections::HashSet::new();
            if let Some(cols) = &output_columns {
                for col in cols {
                    query_aliases.insert(col.name.clone());
                }
            }
            let forbidden_outer_aliases: HashSet<String> = outer_aliases
                .iter()
                .filter(|alias| !query_aliases.contains(alias.as_str()))
                .cloned()
                .collect();
            let parsing_context = common::ParsingContext {
                data_sources,
                registry,
                query_aliases,
            };
            let empty_local = HashSet::new();
            let plan_ctx = PlanCtx {
                parsing: &parsing_context,
                ctes: outer_ctes,
                uses_cte_source: true,
                forbidden_outer_aliases: &forbidden_outer_aliases,
                enclosing_aliases: outer_aliases,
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
                    positional_names: None,
                    table_aliases: &empty_local,
                    referenced_input_columns: &empty_local,
                },
            )?;
            Ok(super::optimizer::optimize_plan(root))
        }
    }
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
    let compound_select = super::having::rewrite_compound_select(&mut query)?;
    let having_rewrite = super::having::rewrite(&mut query)?;
    let mut aggregate_inputs = super::aggregate_input::InputSlots::new(&query);

    check_env(&data_sources, ctes, &query.from_clause)?;

    let uses_cte_source = query.from_clause.collect_table_references().iter().any(|table_ref| {
        matches!(
            table_ref.path_expr.path_segments.first(),
            Some(PathSegment::AttrName(name)) if ctes.contains_key(name)
        )
    });
    let file_format = primary_file_format(&query.from_clause, &data_sources, ctes)?;
    let query_aliases = collect_query_aliases(&query, having_rewrite.referenced);

    let local_aliases: HashSet<String> = query
        .from_clause
        .collect_table_references()
        .into_iter()
        .map(get_alias_for_ref)
        .collect();
    let referenced_input_columns = collect_referenced_input_columns(&query, &local_aliases);
    let forbidden_outer_aliases: HashSet<String> = outer_aliases
        .iter()
        .filter(|alias| !local_aliases.contains(*alias))
        .cloned()
        .collect();
    let enclosing_aliases: HashSet<String> = outer_aliases.union(&local_aliases).cloned().collect();

    let parsing_context = common::ParsingContext {
        data_sources,
        registry,
        query_aliases,
    };
    let plan_ctx = PlanCtx {
        parsing: &parsing_context,
        ctes,
        uses_cte_source,
        forbidden_outer_aliases: &forbidden_outer_aliases,
        enclosing_aliases: &enclosing_aliases,
    };

    let mut root = build_from_node(&plan_ctx, &query.from_clause, false)?;
    let mut state = SelectPlanState {
        named_aggregates: Vec::new(),
        named_list: Vec::new(),
        non_aggregates: Vec::new(),
        resolved_group_by: Vec::new(),
        select_output_names: Vec::new(),
    };

    if let Some(group_by) = &query.group_by_exprs_opt {
        resolve_group_by_keys(&plan_ctx, &query.select_clause, group_by, &mut state)?;
    }

    root = apply_where_clause(&plan_ctx, root, &query.from_clause, query.where_expr_opt)?;

    // ORDER BY keys resolve against the columns of a SELECT list without `*` (`order_by.rs`),
    // including `SELECT VALUE ...` constructors.
    let select_columns = match &query.select_clause {
        ast::SelectClause::SelectExpressions(expressions) => {
            !expressions.is_empty()
                && !expressions
                    .iter()
                    .any(|expression| matches!(expression, ast::SelectExpression::Star))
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
    let (output_columns, positional_names, order_agg_hidden) = if let Some(ref compound) = compound_select {
        let visible_names: HashSet<&str> = compound.items.iter().map(|item| item.name.as_str()).collect();
        let mut order_agg_hidden = having_rewrite.order_hidden;
        for name in &having_rewrite.order_referenced {
            if !visible_names.contains(name.as_str()) && !order_agg_hidden.contains(name) {
                order_agg_hidden.push(name.clone());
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
        (Some(cols), Some(pos_names), order_agg_hidden)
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
        (output_columns, positional_names, having_rewrite.order_hidden)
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

    if let Some(compound) = compound_select {
        let mut post_aliases = plan_ctx.parsing.query_aliases.clone();
        for name in &compound.inner_names {
            post_aliases.insert(name.clone());
        }
        for name in &order_agg_hidden {
            post_aliases.insert(name.clone());
        }
        let post_parsing = common::ParsingContext {
            data_sources: plan_ctx.parsing.data_sources.clone(),
            registry: plan_ctx.parsing.registry.clone(),
            query_aliases: post_aliases,
        };
        let post_ctx = PlanCtx {
            parsing: &post_parsing,
            ctes: plan_ctx.ctes,
            uses_cte_source: plan_ctx.uses_cte_source,
            forbidden_outer_aliases: plan_ctx.forbidden_outer_aliases,
            enclosing_aliases: plan_ctx.enclosing_aliases,
        };
        let mut post_map_items = Vec::with_capacity(compound.items.len() + order_agg_hidden.len());
        for item in &compound.items {
            let expr = *parse_value_expression_ctx(&post_ctx, &item.expr)?;
            post_map_items.push(types::Named::Expression(expr, Some(item.name.clone())));
        }
        for name in &order_agg_hidden {
            post_map_items.push(types::Named::Expression(
                types::Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(name.clone())])),
                Some(name.clone()),
            ));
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
            positional_names,
            table_aliases: &local_aliases,
            referenced_input_columns: &referenced_input_columns,
        },
    )?;

    Ok(super::optimizer::optimize_plan(root))
}

fn collect_expr_input_columns(expr: &ast::Expression, local_aliases: &HashSet<String>, out: &mut HashSet<String>) {
    match expr {
        ast::Expression::Column(path) => match path.path_segments.as_slice() {
            [PathSegment::AttrName(name)] => {
                out.insert(name.clone());
            }
            [PathSegment::AttrName(first), PathSegment::AttrName(second), ..] if local_aliases.contains(first) => {
                out.insert(second.clone());
            }
            [PathSegment::AttrName(first), PathSegment::ArrayIndex(second, _), ..] if local_aliases.contains(first) => {
                out.insert(second.clone());
            }
            [PathSegment::AttrName(first), ..] | [PathSegment::ArrayIndex(first, _), ..] => {
                out.insert(first.clone());
            }
            _ => {}
        },
        other => {
            let _ = other.clone().map_children(|child| {
                collect_expr_input_columns(&child, local_aliases, out);
                child
            });
        }
    }
}

fn collect_from_input_columns(
    from_clause: &ast::FromClause,
    local_aliases: &HashSet<String>,
    out: &mut HashSet<String>,
) {
    if let ast::FromClause::Join { left, condition, .. } = from_clause {
        collect_from_input_columns(left, local_aliases, out);
        if let Some(cond) = condition {
            collect_expr_input_columns(cond, local_aliases, out);
        }
    }
}

fn collect_referenced_input_columns(query: &ast::SelectStatement, local_aliases: &HashSet<String>) -> HashSet<String> {
    let mut out = HashSet::new();
    collect_from_input_columns(&query.from_clause, local_aliases, &mut out);
    if let Some(where_expr) = &query.where_expr_opt {
        collect_expr_input_columns(&where_expr.expr, local_aliases, &mut out);
    }
    match &query.select_clause {
        ast::SelectClause::SelectExpressions(items) => {
            for item in items {
                if let ast::SelectExpression::Expression(expr, _) = item {
                    collect_expr_input_columns(expr, local_aliases, &mut out);
                }
            }
        }
        ast::SelectClause::ValueConstructor(vc) => match vc {
            ast::ValueConstructor::Expression(expr) => collect_expr_input_columns(expr, local_aliases, &mut out),
            ast::ValueConstructor::TupleConstructor(tc) => {
                for (_, expr) in &tc.key_values {
                    collect_expr_input_columns(expr, local_aliases, &mut out);
                }
            }
            ast::ValueConstructor::ArrayConstructor(ac) => {
                for expr in &ac.values {
                    collect_expr_input_columns(expr, local_aliases, &mut out);
                }
            }
        },
    }
    out
}

#[cfg(test)]
#[path = "../parser_tests.rs"]
mod test;
