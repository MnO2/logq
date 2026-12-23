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
mod status_code;

pub use error::{ParseError, ParseResult};
pub(super) use expr::{is_aggregate_name, is_special_form_func};
pub(super) use select_names::{array_constructor_names, path_name};

use self::binder::{NameScope, QueryScope};
#[cfg(test)]
use self::expr::{parse_aggregate, parse_condition, parse_logic, parse_logic_expression, parse_value_expression};
use self::expr::{parse_expression_ctx, parse_logic_ctx, parse_value_expression_ctx};
use self::from::{
    build_from_node, check_env, extract_equi_predicates_from_ast, get_alias_for_ref, primary_file_format,
};
use self::group_by::{expand_group_by_ordinals, lower_grouping, plan_grouping};
use self::post_select::{OrderBy, PostSelectClauses, SortScope, apply_order_offset_limit};
use self::setop::{
    AlignedPlan, DerivedSchema, OutputLayout, SetOpContext, SlotAllocator, combine_setop, keep_positions,
};

use self::status_code::StatusColumns;
use super::binding::{self, GroupedSelect, PrivateNames, Projection, SelectList};
use super::expr_match::TableScope;
use super::pushdowns::Pushdowns;
use super::types;
use crate::common::types as common;
#[cfg(test)]
use crate::common::types::ParsingContext;
use crate::functions::FunctionRegistry;
#[cfg(test)]
use crate::syntax::ast::PathExpr;
use crate::syntax::ast::{self, PathSegment};
use hashbrown::{HashMap, HashSet};
use std::sync::Arc;

#[derive(Clone)]
pub(in crate::logical::parser) struct CteBinding {
    pub(in crate::logical::parser) node: types::Node,
    pub(in crate::logical::parser) derived_schema: DerivedSchema,
    /// The columns that can hold status codes as text.
    pub(in crate::logical::parser) status_codes: HashSet<String>,
    pub(in crate::logical::parser) depth: usize,
}

/// What every block, subquery and set operation of one query is planned with.
#[derive(Clone)]
pub(in crate::logical::parser) struct PlanEnv<'a> {
    data_sources: common::DataSourceRegistry,
    registry: Arc<FunctionRegistry>,
    pushdowns: &'a Pushdowns,
}

#[derive(Clone, Copy)]
struct PlanCtx<'a> {
    parsing: &'a common::ParsingContext,
    pushdowns: &'a Pushdowns,
    /// What the columns of an expression can be (see [`PlanCtx::over`]).
    names: NameScope,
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
    /// The tables of this block that the tables being joined cannot read, though the names are taken:
    /// those before a comma, for a `RIGHT` or `FULL JOIN` after it (see `from::join_tables`).
    unseen_tables: Option<&'a HashSet<String>>,
    /// The status codes among the columns that an expression can read.
    status_codes: &'a StatusColumns,
}

impl<'a> PlanCtx<'a> {
    /// For a subquery of the block that is planned.
    fn env(&self) -> PlanEnv<'a> {
        PlanEnv {
            data_sources: self.parsing.data_sources.clone(),
            registry: self.parsing.registry.clone(),
            pushdowns: self.pushdowns,
        }
    }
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
    pushdowns: &Pushdowns,
) -> ParseResult<types::Node> {
    let env = PlanEnv {
        data_sources,
        registry,
        pushdowns,
    };
    parse_query_top_with_ctes(q, env, &HashMap::new(), &HashSet::new()).map(|plan| plan.node)
}

/// The plan of a whole query: a CTE, a derived table, a subquery, or the query that is run.
pub(in crate::logical::parser) struct QueryPlan {
    pub(in crate::logical::parser) node: types::Node,
    pub(in crate::logical::parser) derived_schema: DerivedSchema,
    /// The columns that can hold status codes as text.
    pub(in crate::logical::parser) status_codes: HashSet<String>,
    /// The number of columns, if the query fixes it.
    pub(in crate::logical::parser) arity: Option<usize>,
}

pub(in crate::logical::parser) fn parse_query_top_with_ctes(
    q: ast::Query,
    env: PlanEnv<'_>,
    outer_ctes: &HashMap<String, CteBinding>,
    outer_aliases: &HashSet<String>,
) -> ParseResult<QueryPlan> {
    let pushdowns = env.pushdowns;
    let mut slot_allocator = SlotAllocator::for_query(&q);
    let plan = parse_query_top_aligned(
        q,
        env,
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
    let status_codes = plan.status_codes.clone();
    let (node, derived_schema) = setop::finalize_slots(plan);
    let node = super::optimizer::optimize_plan(node, pushdowns);
    let arity = positional_arity.or_else(|| post_select::output_arity(&node));
    Ok(QueryPlan {
        node,
        derived_schema,
        status_codes,
        arity,
    })
}

fn parse_query_top_aligned(
    q: ast::Query,
    env: PlanEnv<'_>,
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
                let plan = parse_query_top_with_ctes(*cte.query, env.clone(), &scoped_ctes, outer_aliases)?;
                let depth = plan.node.depth_capped(MAX_PLAN_DEPTH + 1);
                if depth > MAX_PLAN_DEPTH || plan.node.node_count_capped(MAX_PLAN_NODES + 1) > MAX_PLAN_NODES {
                    return Err(ParseError::PlanSizeLimitExceeded);
                }
                scoped_ctes.insert(
                    cte.name,
                    CteBinding {
                        node: plan.node,
                        derived_schema: plan.derived_schema,
                        status_codes: plan.status_codes,
                        depth,
                    },
                );
            }
            let body_plan =
                parse_query_top_aligned(*body, env, &scoped_ctes, outer_aliases, setop_ctx, slot_allocator)?;
            if body_plan.node.depth_capped(MAX_PLAN_DEPTH + 1) > MAX_PLAN_DEPTH
                || body_plan.node.node_count_capped(MAX_PLAN_NODES + 1) > MAX_PLAN_NODES
            {
                return Err(ParseError::PlanSizeLimitExceeded);
            }
            Ok(body_plan)
        }
        ast::Query::Select(stmt) => {
            parse_query_with_ctes_aligned(*stmt, env, outer_ctes, outer_aliases, setop_ctx, slot_allocator)
        }
        ast::Query::SetOp { op, all, left, right } => {
            let left_plan = parse_query_top_aligned(
                *left,
                env.clone(),
                outer_ctes,
                outer_aliases,
                SetOpContext::PRESERVE,
                slot_allocator,
            )?;
            let right_plan = parse_query_top_aligned(
                *right,
                env,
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
            let pushdowns = env.pushdowns;
            let mut inner_plan = parse_query_top_aligned(
                *query,
                env.clone(),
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
            let list = inner_plan.layout.select_list();
            let status_codes = StatusColumns::of_rows(inner_plan.status_codes.iter().cloned());
            let scope = QueryScope::for_ordered(&list, outer_aliases);
            let parsing_context = common::ParsingContext {
                data_sources: env.data_sources,
                registry: env.registry,
                query_aliases: scope.query_aliases,
            };
            let plan_ctx = PlanCtx {
                parsing: &parsing_context,
                pushdowns,
                names: NameScope::Query,
                ctes: outer_ctes,
                fixed_format: None,
                outer_aliases,
                forbidden_outer_aliases: &scope.forbidden_outer_aliases,
                enclosing_aliases: &scope.enclosing_aliases,
                local_alias_counts: &scope.local_alias_counts,
                unseen_tables: None,
                status_codes: &status_codes,
            };
            let mut names = PrivateNames::default();
            for column in list.projection().map_or(&[][..], Projection::columns) {
                names.reserve([column.name.as_str(), column.slot.as_str()]);
            }
            root = apply_order_offset_limit(
                &plan_ctx,
                root,
                &list,
                PostSelectClauses {
                    order_by: order_by.map(|order_by| OrderBy::Unbound(order_by, SortScope::Output)),
                    offset,
                    limit,
                    distinct: false,
                    pending_collapse_rules: &pending_collapse_rules,
                    tables: &scope.tables,
                    status_codes: status_codes.projected(&list).rows,
                },
                &mut names,
            )?;
            Ok(AlignedPlan {
                node: super::optimizer::optimize_plan(root, pushdowns),
                layout: inner_plan.layout,
                status_codes: inner_plan.status_codes,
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
/// Multi-table `FROM` clauses always bind full table scopes inside `from::join_tables`.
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
        if let ast::Expression::FuncCall(name, arguments, _, _) = expression {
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
    let env = PlanEnv {
        data_sources,
        registry,
        pushdowns: &Pushdowns::ALL_ON,
    };
    parse_query_with_ctes_aligned(
        query,
        env,
        &empty_ctes,
        &empty_aliases,
        SetOpContext::NONE,
        &mut slot_allocator,
    )
    .map(|p| p.node)
}

/// Whether the block returns the rows of its one source as they are.
fn returns_whole_rows(query: &ast::SelectStatement, scope: &TableScope) -> bool {
    match &query.select_clause {
        ast::SelectClause::SelectExpressions(items) => match items.as_slice() {
            [ast::SelectExpression::Star] => true,
            [item] => qualified_star_prefix(item).is_some_and(|prefix| {
                binding::single_name(&prefix).is_some_and(|name| scope.bare_table() == Some(name))
            }),
            _ => false,
        },
        ast::SelectClause::ValueConstructor(_) => false,
    }
}

/// The projection of a `SELECT` list without a grouping, on the rows that `WHERE` leaves.
fn lower_select_list(
    plan_ctx: &PlanCtx<'_>,
    select: &ast::SelectClause,
    list: &SelectList,
) -> ParseResult<Vec<types::Named>> {
    if let SelectList::Static(projection) = list {
        let lower = |column: &binding::ProjectedColumn| {
            let expr = *parse_value_expression_ctx(plan_ctx, &column.source)?;
            Ok(types::Named::Expression(expr, Some(column.slot.clone())))
        };
        return projection.columns().iter().map(lower).collect();
    }
    let ast::SelectClause::SelectExpressions(items) = select else {
        unreachable!("SELECT VALUE has no star")
    };
    let lower = |item: &ast::SelectExpression| match (qualified_star_prefix(item), item) {
        (Some(prefix), ast::SelectExpression::Expression(expr, _)) => {
            if let ast::Expression::Column(path) = &**expr {
                binder::check_not_correlated(plan_ctx, path)?;
            }
            Ok(types::Named::QualifiedStar(prefix))
        }
        _ => parse_expression_ctx(plan_ctx, item).map(|named| *named),
    };
    items.iter().map(lower).collect()
}

/// Plan one `SELECT` block. The names of every clause are bound first (`logical/binding/`), then
/// the clauses are lowered in the order in which SQL evaluates them.
fn parse_query_with_ctes_aligned(
    mut query: ast::SelectStatement,
    env: PlanEnv<'_>,
    ctes: &HashMap<String, CteBinding>,
    outer_aliases: &HashSet<String>,
    setop_ctx: SetOpContext,
    slot_allocator: &mut SlotAllocator,
) -> ParseResult<AlignedPlan> {
    let pushdowns = env.pushdowns;
    expand_group_by_ordinals(&mut query)?;
    let table_scope = TableScope::from_query(&query);
    select_names::name_select_items(&mut query, &table_scope);
    let table_scope_mode = single_table_scope_mode(&query);
    let fixed_format = binder::fixed_format_for_from(&query.from_clause, &env.data_sources, ctes).map(str::to_string);
    let fixed_schema = fixed_format
        .as_deref()
        .map(crate::execution::log_schema::LogSchema::from_format);
    let scope = QueryScope::for_select(&query, table_scope, outer_aliases);
    let mut names = PrivateNames::for_select(&query);

    // 1. Bind every name.
    let grouped = if binding::is_grouped(&query) {
        let mut grouped =
            match GroupedSelect::bind_select(&query, &scope.tables, fixed_schema.as_ref(), &env.registry, &mut names) {
                // An expression can also miss the GROUP BY keys because it calls no such function.
                Err(ParseError::GroupByFieldsMismatch) => {
                    return Err(
                        invalid_call_in_select(&query, &env.registry).unwrap_or(ParseError::GroupByFieldsMismatch)
                    );
                }
                bound => bound?,
            };
        let slot_group = keep_positions(grouped.projection_mut(), setop_ctx, slot_allocator);
        Some((grouped.bind_clauses(&query)?, slot_group))
    } else {
        binding::check_no_aggregates_without_grouping(&query)?;
        None
    };

    check_env(&env.data_sources, ctes, &query.from_clause)?;
    // The first table has to have a format, also if no clause depends on it.
    primary_file_format(&query.from_clause, &env.data_sources, ctes)?;

    let parsing_context = common::ParsingContext {
        data_sources: env.data_sources,
        registry: env.registry,
        query_aliases: scope.query_aliases,
    };
    let no_status_codes = StatusColumns::default();
    let from_ctx = PlanCtx {
        parsing: &parsing_context,
        pushdowns,
        names: NameScope::Query,
        ctes,
        fixed_format: fixed_format.as_deref(),
        outer_aliases,
        forbidden_outer_aliases: &scope.forbidden_outer_aliases,
        enclosing_aliases: &scope.enclosing_aliases,
        local_alias_counts: &scope.local_alias_counts,
        unseen_tables: None,
        status_codes: &no_status_codes,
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
    let returns_whole_rows = grouped.is_none() && returns_whole_rows(&query, &scope.tables);

    // 2. Lower the clauses: FROM, WHERE, then the SELECT list with or without a grouping.
    let source = build_from_node(&from_ctx, query.from_clause, table_scope_mode)?;
    let (root, derived_source_schema) = (source.node, source.schema);
    let plan_ctx = PlanCtx {
        status_codes: &source.status_codes,
        ..from_ctx
    };
    let (root, list, slot_group, distinct, order_by, projected) = if let Some((block, slot_group)) = grouped {
        let grouping = lower_grouping(&plan_ctx, &block, &scope.tables, &mut names)?;
        let root = apply_where_clause(&plan_ctx, root, comma_join_aliases, query.where_expr_opt)?;
        let groups = plan_ctx.status_codes.grouped(&block);
        let root = plan_grouping(&plan_ctx.over_bound(&groups), root, grouping, &block)?;
        let projected = groups.projected_groups(&block);
        let carried = block.carried.into_iter().map(|carried| carried.column).collect();
        let order_by = block.order_by.map(|terms| OrderBy::Bound { terms, carried });
        (
            root,
            SelectList::Static(block.projection),
            slot_group,
            block.distinct,
            order_by,
            projected,
        )
    } else {
        let mut list = SelectList::of_scan(&query.select_clause, &scope.tables);
        let slot_group = match &mut list {
            SelectList::Static(projection) => keep_positions(projection, setop_ctx, slot_allocator),
            SelectList::Dynamic(_) | SelectList::Unknown => None,
        };
        let root = apply_where_clause(&plan_ctx, root, comma_join_aliases, query.where_expr_opt)?;
        let items = lower_select_list(&plan_ctx, &query.select_clause, &list)?;
        if query.having_expr_opt.is_some() {
            return Err(ParseError::HavingClauseWithoutGroupBy);
        }
        let rows = if query.distinct {
            SortScope::Distinct
        } else {
            SortScope::Input
        };
        let order_by = query.order_by_expr_opt.map(|order_by| OrderBy::Unbound(order_by, rows));
        let projected = plan_ctx.status_codes.projected(&list);
        (
            types::Node::Map(items, Box::new(root)),
            list,
            slot_group,
            query.distinct,
            order_by,
            projected,
        )
    };

    // 3. DISTINCT, ORDER BY, OFFSET and LIMIT.
    for column in list.projection().map_or(&[][..], Projection::columns) {
        names.reserve([column.name.as_str(), column.slot.as_str()]);
    }
    let root = apply_order_offset_limit(
        &plan_ctx,
        root,
        &list,
        PostSelectClauses {
            order_by,
            offset: query.offset_expr_opt,
            limit: query.limit_expr_opt,
            distinct,
            pending_collapse_rules: &[],
            tables: &scope.tables,
            status_codes: projected.rows,
        },
        &mut names,
    )?;

    let of_source = |columns: Vec<String>| columns.into_iter().map(setop::OutputSlot::identity).collect();
    let layout = match (&list, derived_source_schema) {
        (SelectList::Static(projection), _) => OutputLayout::of_projection(projection, slot_group),
        (_, DerivedSchema::Uniform(columns)) if returns_whole_rows && !columns.is_empty() => {
            OutputLayout::inferred_slots(of_source(columns))
        }
        (_, DerivedSchema::DynamicWithTargets(columns)) if returns_whole_rows && !columns.is_empty() => {
            OutputLayout::dynamic_with_target_slots(of_source(columns))
        }
        _ => OutputLayout::dynamic(),
    };
    Ok(AlignedPlan {
        node: super::optimizer::optimize_plan(root, pushdowns),
        layout,
        status_codes: projected.output,
    })
}

#[cfg(test)]
#[path = "../parser_tests.rs"]
mod test;
