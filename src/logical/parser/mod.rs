//! Builds the logical plan from the AST: resolves tables, separates aggregates from scalar
//! projection, binds HAVING, and places Filter, Map, GroupBy, Distinct, OrderBy, Limit, joins
//! and set operations according to query semantics.

pub(super) mod binder;
mod error;
mod expr;
pub(in crate::logical) mod from;
mod group_by;
mod post_select;
mod select_names;
mod setop;

pub use error::{ParseError, ParseResult};
pub(super) use expr::{is_aggregate_name, is_special_form_func};
pub(super) use select_names::{array_constructor_names, path_name};

use self::binder::{QueryScope, derive_plan_ctx, parsing_with_aliases};
#[cfg(test)]
use self::expr::{parse_aggregate, parse_condition, parse_logic, parse_logic_expression, parse_value_expression};
use self::expr::{parse_logic_ctx, parse_value_expression_ctx};
use self::from::{
    build_from_node, check_env, extract_equi_predicates_from_ast, get_alias_for_ref, primary_file_format,
};
use self::group_by::{
    SelectPlanState, apply_group_by_and_having, bind_select_clause, expand_group_by_ordinals, resolve_group_by_keys,
};
use self::post_select::{PostSelectClauses, apply_order_offset_limit, build_output_columns};
use self::setop::{
    AlignedPlan, DerivedSchema, OutputLayout, SelectSlotPlan, SetOpContext, SlotAllocator, combine_setop,
};

use super::types;
use crate::common::types as common;
#[cfg(test)]
use crate::common::types::ParsingContext;
use crate::functions::FunctionRegistry;
use crate::syntax::ast::{self, PathExpr, PathSegment};
use hashbrown::{HashMap, HashSet};
use std::sync::Arc;

#[derive(Clone)]
pub(in crate::logical::parser) struct CteBinding {
    pub(in crate::logical::parser) node: types::Node,
    pub(in crate::logical::parser) derived_schema: DerivedSchema,
    pub(in crate::logical::parser) depth: usize,
}

struct PlanCtx<'a> {
    parsing: &'a common::ParsingContext,
    ctes: &'a HashMap<String, CteBinding>,
    /// Shared static fixed-format name (`elb`, `alb`, `s3`, `squid`) when every table referenced
    /// by this block's own `FROM` clause is a non-CTE source of that format; `None` otherwise.
    fixed_format: Option<&'a str>,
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
                let last_idx = tables.len() - 2;
                let mut iter = tables.into_iter().zip(aliases);
                let (first_node, first_alias) = iter.next().unwrap();
                let mut left_aliases: HashSet<String> = HashSet::new();
                left_aliases.insert(first_alias);
                let mut current = first_node;
                let mut remaining_where: Option<ast::Expression> = Some(where_expr.expr);
                let mut any_hash = false;

                for (step_idx, (right_node, right_alias)) in iter.enumerate() {
                    let is_last = step_idx == last_idx;
                    let (equi_keys, inline_residual) = if let Some(ref expr) = remaining_where {
                        let (keys, residual, needs_absent_check) =
                            extract_equi_predicates_from_ast(expr, &left_aliases, &right_alias, is_last);
                        if !keys.is_empty() {
                            any_hash = true;
                            if needs_absent_check {
                                remaining_where = None;
                                (keys, residual.map(|r| parse_logic_ctx(plan_ctx, &r)).transpose()?)
                            } else {
                                remaining_where = residual;
                                (keys, None)
                            }
                        } else {
                            (keys, None)
                        }
                    } else {
                        (Vec::new(), None)
                    };
                    if !equi_keys.is_empty() {
                        current = types::Node::HashJoin {
                            left: Box::new(current),
                            right: Box::new(right_node),
                            equi_keys,
                            residual: inline_residual,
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
/// Upper bound on logical plan nesting depth produced during CTE expansion to prevent stack
/// overflow from linear `WITH` chains (`c1 -> c2 -> ... -> cN`).
pub(super) const MAX_PLAN_DEPTH: usize = 512;

pub(crate) fn parse_query_top(
    q: ast::Query,
    data_sources: common::DataSourceRegistry,
    registry: Arc<FunctionRegistry>,
) -> ParseResult<types::Node> {
    let empty_ctes = HashMap::new();
    let empty_aliases = HashSet::new();
    parse_query_top_with_ctes(q, data_sources, registry, &empty_ctes, &empty_aliases)
}

pub(in crate::logical::parser) fn parse_query_top_finalized(
    q: ast::Query,
    data_sources: common::DataSourceRegistry,
    registry: Arc<FunctionRegistry>,
    outer_ctes: &HashMap<String, CteBinding>,
    outer_aliases: &HashSet<String>,
) -> ParseResult<(types::Node, DerivedSchema)> {
    parse_query_top_finalized_with_arity(q, data_sources, registry, outer_ctes, outer_aliases)
        .map(|(node, schema, _)| (node, schema))
}

pub(in crate::logical::parser) fn parse_query_top_finalized_with_arity(
    q: ast::Query,
    data_sources: common::DataSourceRegistry,
    registry: Arc<FunctionRegistry>,
    outer_ctes: &HashMap<String, CteBinding>,
    outer_aliases: &HashSet<String>,
) -> ParseResult<(types::Node, DerivedSchema, Option<usize>)> {
    let mut slot_allocator = SlotAllocator::for_query(&q);
    let plan = parse_query_top_aligned(
        q,
        data_sources,
        registry,
        outer_ctes,
        outer_aliases,
        SetOpContext::NONE,
        &mut slot_allocator,
    )?;
    // Capture pre-finalization positional column count BEFORE `finalize_slots` collapses duplicate
    // set-operation aliases, including any branch of a mixed-width `Flexible` `UNION` whose
    // positional arity is `!= 1`, so scalar and `IN` subqueries reject multi-column outputs.
    let positional_arity = plan
        .layout
        .single_column_violation()
        .or_else(|| plan.layout.positional_arity());
    let (node, derived_schema) = setop::finalize_slots(plan);
    let optimized = super::optimizer::optimize_plan(node);
    let arity = positional_arity.or_else(|| post_select::output_arity(&optimized));
    Ok((optimized, derived_schema, arity))
}

pub(in crate::logical::parser) fn parse_query_top_with_arity(
    q: ast::Query,
    data_sources: common::DataSourceRegistry,
    registry: Arc<FunctionRegistry>,
    outer_ctes: &HashMap<String, CteBinding>,
    outer_aliases: &HashSet<String>,
) -> ParseResult<(types::Node, Option<usize>)> {
    parse_query_top_finalized_with_arity(q, data_sources, registry, outer_ctes, outer_aliases)
        .map(|(node, _, arity)| (node, arity))
}

pub(in crate::logical::parser) fn parse_query_top_with_ctes(
    q: ast::Query,
    data_sources: common::DataSourceRegistry,
    registry: Arc<FunctionRegistry>,
    outer_ctes: &HashMap<String, CteBinding>,
    outer_aliases: &HashSet<String>,
) -> ParseResult<types::Node> {
    parse_query_top_finalized(q, data_sources, registry, outer_ctes, outer_aliases).map(|(node, _)| node)
}

fn parse_query_top_aligned(
    q: ast::Query,
    data_sources: common::DataSourceRegistry,
    registry: Arc<FunctionRegistry>,
    outer_ctes: &HashMap<String, CteBinding>,
    outer_aliases: &HashSet<String>,
    setop_ctx: SetOpContext,
    slot_allocator: &mut SlotAllocator,
) -> ParseResult<AlignedPlan> {
    match q {
        ast::Query::With { ctes, body } => {
            let mut scoped_ctes = outer_ctes.clone();
            let mut local_names = HashSet::new();
            for cte in ctes {
                if !local_names.insert(cte.name.clone()) {
                    return Err(ParseError::DuplicateCte(cte.name));
                }
                let (cte_node, derived_schema) = parse_query_top_finalized(
                    *cte.query,
                    data_sources.clone(),
                    registry.clone(),
                    &scoped_ctes,
                    outer_aliases,
                )?;
                let depth = cte_node.depth_capped(MAX_PLAN_DEPTH + 1);
                if depth > MAX_PLAN_DEPTH || cte_node.node_count_capped(MAX_PLAN_NODES + 1) > MAX_PLAN_NODES {
                    return Err(ParseError::PlanSizeLimitExceeded);
                }
                scoped_ctes.insert(
                    cte.name,
                    CteBinding {
                        node: cte_node,
                        derived_schema,
                        depth,
                    },
                );
            }
            let body_plan = parse_query_top_aligned(
                *body,
                data_sources,
                registry,
                &scoped_ctes,
                outer_aliases,
                setop_ctx,
                slot_allocator,
            )?;
            if body_plan.node.depth_capped(MAX_PLAN_DEPTH + 1) > MAX_PLAN_DEPTH
                || body_plan.node.node_count_capped(MAX_PLAN_NODES + 1) > MAX_PLAN_NODES
            {
                return Err(ParseError::PlanSizeLimitExceeded);
            }
            Ok(body_plan)
        }
        ast::Query::Select(stmt) => parse_query_with_ctes_aligned(
            *stmt,
            data_sources,
            registry,
            outer_ctes,
            outer_aliases,
            setop_ctx,
            slot_allocator,
        ),
        ast::Query::SetOp { op, all, left, right } => {
            let left_plan = parse_query_top_aligned(
                *left,
                data_sources.clone(),
                registry.clone(),
                outer_ctes,
                outer_aliases,
                SetOpContext::PRESERVE,
                slot_allocator,
            )?;
            let right_plan = parse_query_top_aligned(
                *right,
                data_sources,
                registry,
                outer_ctes,
                outer_aliases,
                SetOpContext::PRESERVE,
                slot_allocator,
            )?;
            combine_setop(op, all, left_plan, right_plan)
        }
        ast::Query::Ordered {
            query,
            order_by,
            limit,
            offset,
        } => {
            let mut inner_plan = parse_query_top_aligned(
                *query,
                data_sources.clone(),
                registry.clone(),
                outer_ctes,
                outer_aliases,
                setop_ctx,
                slot_allocator,
            )?;
            let mut root = inner_plan.node;
            let mut pending_collapse_rules = Vec::new();
            if inner_plan.layout.certainty == setop::SchemaCertainty::Dynamic {
                let collapse_rules = inner_plan.layout.collect_collapse_rules();
                if order_by.is_some() && !collapse_rules.is_empty() {
                    if !setop_ctx.preserve_positions {
                        inner_plan.layout.pending_collapses.clear();
                        inner_plan.layout.slot_group = None;
                        if let Some(ref mut slots) = inner_plan.layout.slots {
                            for slot in slots {
                                slot.physical_name = slot.logical_name.clone();
                            }
                        }
                        root = setop::wrap_collapse_slots(root, collapse_rules);
                    } else {
                        pending_collapse_rules = collapse_rules;
                    }
                }
            }
            let slots_to_cols = |slots: &[setop::OutputSlot]| -> Vec<super::order_by::OutputColumn> {
                slots
                    .iter()
                    .map(|slot| super::order_by::OutputColumn {
                        name: slot.logical_name.clone(),
                        path: Some(PathExpr::new(vec![PathSegment::AttrName(slot.logical_name.clone())])),
                        expr: None,
                    })
                    .collect()
            };
            let (output_columns, slot_names) = match inner_plan.layout.certainty {
                setop::SchemaCertainty::Static | setop::SchemaCertainty::Inferred => (
                    inner_plan.layout.slots().map(slots_to_cols),
                    inner_plan.layout.distinct_slot_names(),
                ),
                setop::SchemaCertainty::Dynamic => (None, None),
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
                fixed_format: None,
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
                    pending_collapse_rules: &pending_collapse_rules,
                    order_agg_hidden: Vec::new(),
                    positional_names: None,
                    slot_names: slot_names.as_deref(),
                    table_aliases: &scope.local_aliases,
                    bare_table: scope.bare_table.as_deref(),
                },
            )?;
            Ok(AlignedPlan {
                node: super::optimizer::optimize_plan(root),
                layout: inner_plan.layout,
            })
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

/// How a single-table `SELECT` should bind its table scope:
/// - `TableScopeMode::None` when no qualifier (or explicit `AS` alias) is referenced.
/// - `TableScopeMode::QualifierOnly` when an unaliased table (`FROM it`) is used as a qualifier
///   (`it.id`, `it.*`), keeping bare `it` strictly a column lookup (matching the Lean model and
///   ensuring adding or removing `it.id` never changes how bare `it` resolves elsewhere).
/// - `TableScopeMode::Full` when an explicit `AS` alias (`FROM it AS x`) is referenced, either
///   qualified or bare (`SELECT x FROM it AS x`).
///
/// Multi-table `FROM` clauses always bind full table scopes inside `build_from_node`.
fn single_table_scope_mode(query: &ast::SelectStatement) -> from::TableScopeMode {
    let ast::FromClause::Tables(refs) = &query.from_clause else {
        return from::TableScopeMode::None;
    };
    if refs.len() != 1 {
        return from::TableScopeMode::None;
    }
    let Some(alias) = get_alias_for_ref(&refs[0]) else {
        return from::TableScopeMode::None;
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
    let referenced = in_select
        || query
            .where_expr_opt
            .as_ref()
            .is_some_and(|w| expr_references_single_table_alias(&w.expr, &alias, has_explicit_alias))
        || query.group_by_exprs_opt.as_ref().is_some_and(|gb| {
            gb.exprs
                .iter()
                .any(|r| expr_references_single_table_alias(&r.column_expr, &alias, has_explicit_alias))
        })
        || query
            .having_expr_opt
            .as_ref()
            .is_some_and(|h| expr_references_single_table_alias(&h.expr, &alias, has_explicit_alias))
        || query.order_by_expr_opt.as_ref().is_some_and(|o| {
            o.ordering_terms
                .iter()
                .any(|t| expr_references_single_table_alias(&t.expr, &alias, has_explicit_alias))
        });
    if !referenced {
        from::TableScopeMode::None
    } else if has_explicit_alias {
        from::TableScopeMode::Full
    } else {
        from::TableScopeMode::QualifierOnly
    }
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

#[cfg(test)]
pub(crate) fn parse_query(
    query: ast::SelectStatement,
    data_sources: common::DataSourceRegistry,
    registry: Arc<FunctionRegistry>,
) -> ParseResult<types::Node> {
    let empty_ctes = HashMap::new();
    let empty_aliases = HashSet::new();
    let mut slot_allocator = SlotAllocator::for_select(&query);
    parse_query_with_ctes_aligned(
        query,
        data_sources,
        registry,
        &empty_ctes,
        &empty_aliases,
        SetOpContext::NONE,
        &mut slot_allocator,
    )
    .map(|p| p.node)
}

fn parse_query_with_ctes_aligned(
    mut query: ast::SelectStatement,
    data_sources: common::DataSourceRegistry,
    registry: Arc<FunctionRegistry>,
    ctes: &HashMap<String, CteBinding>,
    outer_aliases: &HashSet<String>,
    setop_ctx: SetOpContext,
    slot_allocator: &mut SlotAllocator,
) -> ParseResult<AlignedPlan> {
    expand_group_by_ordinals(&mut query)?;
    let table_scope = super::expr_match::TableScope::from_query(&query);
    select_names::name_select_items(&mut query, &table_scope);
    let table_scope_mode = single_table_scope_mode(&query);
    let fixed_format = binder::fixed_format_for_from(&query.from_clause, &data_sources, ctes).map(str::to_string);
    let fixed_schema = fixed_format
        .as_deref()
        .map(crate::execution::log_schema::LogSchema::from_format);
    let natural_keys = super::expr_match::resolve_ast_group_keys(
        &query,
        &table_scope,
        fixed_schema.as_ref(),
        super::having::has_aggregate,
    );
    let compound_select =
        match super::having::rewrite_compound_select(&mut query, &natural_keys, &table_scope, &registry) {
            // An expression can also miss the GROUP BY keys because it calls no such function.
            Err(ParseError::GroupByFieldsMismatch) => {
                return Err(invalid_call_in_select(&query, &registry).unwrap_or(ParseError::GroupByFieldsMismatch));
            }
            rewritten => rewritten?,
        };
    let slot_plan = SelectSlotPlan::for_select(
        &query,
        compound_select.as_ref(),
        &natural_keys,
        setop_ctx,
        slot_allocator,
    );
    if query.distinct {
        super::having::rewrite_distinct_order(
            &mut query,
            compound_select.as_ref(),
            &table_scope,
            &registry,
            slot_plan.renamed_physical(),
        )?;
    }
    let hidden_order_columns =
        super::having::rewrite_order_group_keys(&mut query, compound_select.as_ref(), &natural_keys, &table_scope);
    let having_rewrite = super::having::rewrite(
        &mut query,
        compound_select.as_ref(),
        &natural_keys,
        &table_scope,
        &registry,
    )?;
    let mut aggregate_inputs = super::aggregate_input::InputSlots::new(&query);

    check_env(&data_sources, ctes, &query.from_clause)?;

    let file_format = primary_file_format(&query.from_clause, &data_sources, ctes)?;
    let scope = QueryScope::for_select(&query, table_scope, outer_aliases, having_rewrite.referenced);

    let parsing_context = common::ParsingContext {
        data_sources,
        registry,
        query_aliases: scope.query_aliases,
    };
    let plan_ctx = PlanCtx {
        parsing: &parsing_context,
        ctes,
        fixed_format: fixed_format.as_deref(),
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
    let (mut root, derived_source_schema) = build_from_node(&plan_ctx, query.from_clause, table_scope_mode)?;
    let is_pure_star = match &query.select_clause {
        ast::SelectClause::SelectExpressions(items) => match items.as_slice() {
            [ast::SelectExpression::Star] => true,
            [item] => qualified_star_prefix(item).is_some_and(|prefix| {
                matches!(
                    prefix.path_segments.as_slice(),
                    [PathSegment::AttrName(alias)] if scope.bare_table.as_deref() == Some(alias.as_str())
                )
            }),
            _ => false,
        },
        ast::SelectClause::ValueConstructor(_) => false,
    };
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
            &scope.local_aliases,
            scope.bare_table.as_deref(),
            &mut state,
        )?;
    }

    root = apply_where_clause(&plan_ctx, root, comma_join_aliases, query.where_expr_opt)?;

    let select_columns = slot_plan.is_static();

    root = bind_select_clause(
        &plan_ctx,
        root,
        query.select_clause,
        query.group_by_exprs_opt.as_ref(),
        scope.bare_table.as_deref(),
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
        order_agg_hidden.extend(hidden_order_columns.iter().map(|hidden| hidden.name.clone()));
        let cols: Vec<super::order_by::OutputColumn> = compound
            .items
            .iter()
            .map(|item| {
                if let Some(ref key_name) = item.passthrough_key {
                    if let Some(key) = state.resolved_group_by.iter().find(|k| &k.name == key_name) {
                        return super::order_by::OutputColumn::new(item.name.clone(), &key.expr);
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

    let applied_slots = slot_plan.apply_to_map(&mut root);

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
            pending_collapse_rules: &[],
            order_agg_hidden,
            positional_names,
            slot_names: applied_slots,
            table_aliases: &scope.local_aliases,
            bare_table: scope.bare_table.as_deref(),
        },
    )?;

    let layout = if !slot_plan.is_static() && !aggregate && is_pure_star {
        match derived_source_schema {
            DerivedSchema::Uniform(cols) if !cols.is_empty() => {
                OutputLayout::inferred_slots(cols.into_iter().map(setop::OutputSlot::identity).collect())
            }
            DerivedSchema::DynamicWithTargets(cols) if !cols.is_empty() => {
                OutputLayout::dynamic_with_target_slots(cols.into_iter().map(setop::OutputSlot::identity).collect())
            }
            _ => slot_plan.into_layout(),
        }
    } else {
        slot_plan.into_layout()
    };
    if layout.certainty == setop::SchemaCertainty::Static {
        debug_assert_eq!(
            layout
                .slots()
                .map(|slots| slots.iter().map(|s| s.logical_name.as_str()).collect::<Vec<_>>()),
            output_columns
                .as_deref()
                .map(|cols| cols.iter().map(|c| c.name.as_str()).collect::<Vec<_>>()),
            "SelectSlotPlan logical names must stay in sync with output_columns"
        );
    }

    Ok(AlignedPlan {
        node: super::optimizer::optimize_plan(root),
        layout,
    })
}

#[cfg(test)]
#[path = "../parser_tests.rs"]
mod test;
