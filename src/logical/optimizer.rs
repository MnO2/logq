//! Safe logical plan optimizations grounded in Lean 4 formal proofs:
//! - Error-free predicate pushdown across `HashJoin` (`Form.eval_and_swap_of_errorFree` in
//!   `lean/Logq/Formula.lean`, `join_push_left_filter_pure` in `lean/Logq/Join.lean`).
//! - Error-free `HAVING` group-key predicate pushdown below `GroupBy` for total aggregates
//!   (`groupAcc_filter_keyPred` in `lean/Logq/GroupMerge.lean`, with counterexamples
//!   `having_pushdown_ungrouped_unsound` and `having_pushdown_sum_error_unsound` in
//!   `lean/Logq/Query.lean`).
//! - `LIMIT [OFFSET]` pushdown into `UNION ALL` branches (`SetOp.unionAll_take_pushdown` and
//!   `SetOp.unionAll_offset_limit_pushdown` in `lean/Logq/SetOp.lean`, with counterexample
//!   `SetOp.union_distinct_take_pushdown_unsound`).
//! - Deduplication of identical pure column projections in `Map` nodes feeding `GroupBy`.
//! - Conjunct utilities (`extract_conjuncts`, `rebuild_conjunction`, `predicate_cost`).

use super::pushdowns::{Pushdowns, Rule};
use crate::common::unnamed_column;
use crate::logical::types::{
    Aggregate, Expression, Formula, LogicInfixOp, LogicPrefixOp, LogicalJoinType, Named, NamedAggregate, Node, Relation,
};
use crate::syntax::ast::{PathExpr, PathSegment};
use std::collections::{HashMap, HashSet};

/// Extract AND conjuncts from a nested InfixOperator(And, ...) tree into a flat list.
pub(crate) fn extract_conjuncts(formula: Formula) -> Vec<Formula> {
    let mut result = Vec::new();
    extract_conjuncts_inner(formula, &mut result);
    result
}

fn extract_conjuncts_inner(formula: Formula, out: &mut Vec<Formula>) {
    match formula {
        Formula::InfixOperator(LogicInfixOp::And, left, right) => {
            extract_conjuncts_inner(*left, out);
            extract_conjuncts_inner(*right, out);
        }
        other => out.push(other),
    }
}

/// Rebuild a balanced conjunction (AND tree) from a flat list of conjuncts, keeping depth
/// `O(log N)` even for `MAX_LOGICAL_CHAIN_LENGTH` (8,192) conjuncts so recursive passes and
/// `Drop` never overflow the stack.
pub(crate) fn rebuild_conjunction(mut conjuncts: Vec<Formula>) -> Formula {
    assert!(!conjuncts.is_empty(), "cannot rebuild empty conjunction");
    let len = conjuncts.len();
    if len == 1 {
        return conjuncts.pop().unwrap();
    }
    let right_vec = conjuncts.split_off(len / 2);
    let left = rebuild_conjunction(conjuncts);
    let right = rebuild_conjunction(right_vec);
    Formula::InfixOperator(LogicInfixOp::And, Box::new(left), Box::new(right))
}

/// Estimated cost of evaluating a predicate. Lower = evaluate first.
#[cfg(test)]
pub(crate) fn predicate_cost(formula: &Formula) -> u32 {
    match formula {
        Formula::IsNull(_) | Formula::IsNotNull(_) | Formula::IsMissing(_) | Formula::IsNotMissing(_) => 1,

        Formula::Constant(_) | Formula::SlotGroupIs(_) => 0,

        Formula::Predicate(_, left, right, _) => {
            if involves_function(left) || involves_function(right) {
                100
            } else {
                10 // numeric or simple comparison
            }
        }

        Formula::Like(_, _, _) | Formula::NotLike(_, _, _) | Formula::ILike(_, _, _) | Formula::NotILike(_, _, _) => 50,

        Formula::In(_, _) | Formula::NotIn(_, _) => 40,
        Formula::InSubquery(_, _, _) | Formula::NotInSubquery(_, _, _) | Formula::Exists(_) => 80,

        Formula::PrefixOperator(_, inner) => predicate_cost(inner),

        Formula::InfixOperator(_, left, right) => predicate_cost(left).max(predicate_cost(right)),

        Formula::ExpressionPredicate(_) => 60,
        Formula::Between { .. } => 60,
    }
}

#[cfg(test)]
fn involves_function(expr: &Expression) -> bool {
    matches!(expr, Expression::Function(_, _, _))
}

/// Reorder AND conjuncts by ascending cost. Non-AND formulas are returned unchanged.
/// Kept test-only; general reordering requires `is_error_free_formula` (see `Formula.lean`).
#[cfg(test)]
pub(crate) fn reorder_and_conjuncts(formula: Formula) -> Formula {
    match &formula {
        Formula::InfixOperator(LogicInfixOp::And, _, _) => {
            let mut conjuncts = extract_conjuncts(formula);
            conjuncts.sort_by_key(predicate_cost);
            rebuild_conjunction(conjuncts)
        }
        _ => formula,
    }
}

/// Whether `expr` is guaranteed never to raise a runtime evaluation error.
fn is_error_free_expr(expr: &Expression) -> bool {
    match expr {
        Expression::Constant(_) | Expression::Variable(_) => true,
        // It compares like `=`. A status code beside a number is read through it.
        Expression::NullIf(value, null) => is_error_free_expr(value) && is_error_free_expr(null),
        _ => false,
    }
}

/// Whether `formula` is guaranteed never to raise a runtime evaluation error on any row.
///
/// Mirrors `Form.ErrorFree` in `lean/Logq/Formula.lean`: equality (`=`, `!=`), `IN`/`NOT IN`,
/// `IS [NOT] NULL/MISSING`, and boolean connectives over variables, constants and `NULLIF` never throw
/// `TypeMismatch` (unlike `<, <=, >, >=`, `LIKE`, `CAST`, or function calls).
pub(crate) fn is_error_free_formula(formula: &Formula) -> bool {
    match formula {
        Formula::Constant(_) | Formula::SlotGroupIs(_) => true,
        Formula::ExpressionPredicate(e)
            if matches!(
                e.as_ref(),
                Expression::Constant(crate::common::types::Value::Null | crate::common::types::Value::Missing)
            ) =>
        {
            true
        }
        Formula::IsNull(e) | Formula::IsNotNull(e) | Formula::IsMissing(e) | Formula::IsNotMissing(e) => {
            is_error_free_expr(e)
        }
        Formula::Predicate(Relation::Equal | Relation::NotEqual, l, r, _) => {
            is_error_free_expr(l) && is_error_free_expr(r)
        }
        Formula::In(e, list) | Formula::NotIn(e, list) => is_error_free_expr(e) && list.iter().all(is_error_free_expr),
        Formula::PrefixOperator(_, inner) => is_error_free_formula(inner),
        Formula::InfixOperator(LogicInfixOp::And | LogicInfixOp::Or, l, r) => {
            is_error_free_formula(l) && is_error_free_formula(r)
        }
        // Ordering relations (<, <=, >, >=), LIKE, ExpressionPredicate can fail with TypeMismatch.
        _ => false,
    }
}

/// Collect distinct leaf table aliases beneath `node`. Returns `None` if any leaf lacks a
/// simple single table alias or if aliases collide.
fn collect_join_aliases(node: &Node, out: &mut HashSet<String>) -> bool {
    match node {
        Node::DataSource(_, bindings) => {
            if bindings.len() != 1 {
                return false;
            }
            let b = &bindings[0];
            if !b.path_expr.path_segments.is_empty() || b.idx_name.is_some() {
                return false;
            }
            out.insert(b.name.clone())
        }
        Node::Alias(alias, _, _, _) => out.insert(alias.clone()),
        Node::Filter(_, source) => collect_join_aliases(source, out),
        Node::HashJoin { left, right, .. } | Node::CrossJoin(left, right) => {
            collect_join_aliases(left, out) && collect_join_aliases(right, out)
        }
        _ => false,
    }
}

/// Collect every `PathExpr` referenced in an error-free formula.
fn collect_formula_paths<'a>(formula: &'a Formula, out: &mut Vec<&'a PathExpr>) {
    fn collect_expr<'a>(expr: &'a Expression, out: &mut Vec<&'a PathExpr>) {
        match expr {
            Expression::Variable(path) => out.push(path),
            Expression::NullIf(value, null) => {
                collect_expr(value, out);
                collect_expr(null, out);
            }
            _ => {}
        }
    }
    match formula {
        Formula::Constant(_) | Formula::SlotGroupIs(_) => {}
        Formula::IsNull(e) | Formula::IsNotNull(e) | Formula::IsMissing(e) | Formula::IsNotMissing(e) => {
            collect_expr(e, out);
        }
        Formula::Predicate(_, l, r, _)
        | Formula::Like(l, r, _)
        | Formula::NotLike(l, r, _)
        | Formula::ILike(l, r, _)
        | Formula::NotILike(l, r, _) => {
            collect_expr(l, out);
            collect_expr(r, out);
        }
        Formula::In(e, list) | Formula::NotIn(e, list) => {
            collect_expr(e, out);
            for item in list {
                collect_expr(item, out);
            }
        }
        Formula::PrefixOperator(_, inner) => collect_formula_paths(inner, out),
        Formula::InfixOperator(_, l, r) => {
            collect_formula_paths(l, out);
            collect_formula_paths(r, out);
        }
        Formula::ExpressionPredicate(e) => collect_expr(e, out),
        Formula::InSubquery(e, _, _) | Formula::NotInSubquery(e, _, _) => collect_expr(e, out),
        Formula::Exists(_) => {}
        Formula::Between { expr, lower, upper, .. } => {
            collect_expr(expr, out);
            collect_expr(lower, out);
            collect_expr(upper, out);
        }
    }
}

enum PushTarget {
    Left,
    Right,
    Stay,
}

/// Classify a single error-free conjunct by which join side its qualified paths reference.
/// Bare/unqualified paths always stay above the join so right-side bare shadowing is preserved.
fn classify_conjunct(
    conjunct: &Formula,
    left_aliases: &HashSet<String>,
    right_aliases: &HashSet<String>,
    allow_right_push: bool,
) -> PushTarget {
    let mut paths = Vec::new();
    collect_formula_paths(conjunct, &mut paths);
    if paths.is_empty() {
        return PushTarget::Stay;
    }
    let mut touches_left = false;
    let mut touches_right = false;
    for path in paths {
        // Require explicit `alias.col...` qualification (never push bare names).
        if path.path_segments.len() < 2 {
            return PushTarget::Stay;
        }
        let PathSegment::AttrName(alias) = &path.path_segments[0] else {
            return PushTarget::Stay;
        };
        if left_aliases.contains(alias) {
            touches_left = true;
        } else if right_aliases.contains(alias) {
            touches_right = true;
        } else {
            return PushTarget::Stay;
        }
    }
    match (touches_left, touches_right) {
        (true, false) => PushTarget::Left,
        (false, true) if allow_right_push => PushTarget::Right,
        _ => PushTarget::Stay,
    }
}

/// Whether `formula` is both error-free and strictly two-valued (never evaluates to `UNKNOWN`),
/// matching `Form.TwoValued` in `lean/Logq/Formula.lean`.
fn is_two_valued_formula(formula: &Formula) -> bool {
    match formula {
        Formula::Constant(_) | Formula::SlotGroupIs(_) => true,
        Formula::IsNull(e) | Formula::IsNotNull(e) | Formula::IsMissing(e) | Formula::IsNotMissing(e) => {
            is_error_free_expr(e)
        }
        Formula::PrefixOperator(LogicPrefixOp::Not, inner) => is_two_valued_formula(inner),
        Formula::InfixOperator(LogicInfixOp::And | LogicInfixOp::Or, l, r) => {
            is_two_valued_formula(l) && is_two_valued_formula(r)
        }
        _ => false,
    }
}

/// Build a two-valued semi-filter for a single-column error-free 3-valued conjunct `c`
/// (e.g. `a.status = 500` -> `a.status = 500 OR a.status IS NULL`, or the same with
/// `NULLIF(a.code, '-')` for `a.status`) that returns `FALSE` iff
/// `c` is strictly `FALSE` (so `c AND fallible_tail` short-circuits to `FALSE` without error),
/// and `TRUE` whenever `c` is `TRUE` or `UNKNOWN` (preserving `UNKNOWN AND error` above the join;
/// verified by `Join.join_push_{left,right}_semifilter_fallible` in `lean/Logq/Join.lean`).
fn semi_filter_for_pure_conjunct(conjunct: &Formula) -> Option<Formula> {
    let is_non_null_const = |e: &Expression| {
        matches!(
            e,
            Expression::Constant(v) if !matches!(v, crate::common::types::Value::Null | crate::common::types::Value::Missing)
        )
    };
    let is_column = |e: &Expression| match e {
        Expression::Variable(_) => true,
        Expression::NullIf(value, null) => matches!(**value, Expression::Variable(_)) && is_non_null_const(null),
        _ => false,
    };
    let column: &Expression = match conjunct {
        Formula::Predicate(Relation::Equal | Relation::NotEqual, l, r, _) => match (l.as_ref(), r.as_ref()) {
            (column, c) | (c, column) if is_column(column) && is_non_null_const(c) => column,
            _ => return None,
        },
        Formula::In(e, list) | Formula::NotIn(e, list) if !list.is_empty() && list.iter().all(is_non_null_const) => {
            Some(e.as_ref()).filter(|e| is_column(e))?
        }
        _ => return None,
    };
    Some(Formula::InfixOperator(
        LogicInfixOp::Or,
        Box::new(conjunct.clone()),
        Box::new(Formula::IsNull(Box::new(column.clone()))),
    ))
}

/// The conjuncts of a `WHERE` above a join: what filters each input, and what stays above.
struct JoinFilters {
    left: Vec<Formula>,
    right: Vec<Formula>,
    above: Vec<Formula>,
}

/// Which conjuncts of a filter above a join of `left` and `right` can filter an input instead. `on`
/// is what the join tests on a pair of rows beside its keys.
///
/// - When every conjunct is error-free: left-only conjuncts filter `left` for `INNER`/`LEFT` joins
///   (`join_push_left_filter_pure`, `join_push_left_filter_left_pure`) and right-only conjuncts
///   filter `right` for `INNER` joins (`join_push_right_filter_pure`).
/// - When a later conjunct is potentially fallible: walk the leading error-free prefix before the
///   first fallible conjunct; move strictly two-valued predicates (`IS [NOT] NULL/MISSING`,
///   `Form.eval_and_split_of_twoValued`) and push sound semi-filters (`x = c OR x IS NULL`,
///   `Join.join_push_{left,right}_semifilter_fallible`) while keeping 3-valued predicates in their
///   written position above the join so `UNKNOWN AND error` is preserved identically.
/// - Nothing moves below a `FULL` join, past an `on` that can fail, or if the tables' names do not
///   tell the inputs apart.
fn split_filter_above_join(
    formula: Formula,
    left: &Node,
    right: &Node,
    on: Option<&Formula>,
    join_type: LogicalJoinType,
) -> JoinFilters {
    let conjuncts = extract_conjuncts(formula);
    let mut filters = JoinFilters {
        left: Vec::new(),
        right: Vec::new(),
        above: Vec::new(),
    };
    let mut left_aliases = HashSet::new();
    let mut right_aliases = HashSet::new();
    let distinct_aliases = collect_join_aliases(left, &mut left_aliases)
        && collect_join_aliases(right, &mut right_aliases)
        && left_aliases.is_disjoint(&right_aliases);
    if !distinct_aliases || !on.is_none_or(is_error_free_formula) || join_type == LogicalJoinType::Full {
        filters.above = conjuncts;
        return filters;
    }

    let allow_right = join_type == LogicalJoinType::Inner;
    let all_pure = conjuncts.iter().all(is_error_free_formula);
    let mut seen_fallible = false;
    for conjunct in conjuncts {
        seen_fallible |= !is_error_free_formula(&conjunct);
        let (side, input) = match classify_conjunct(&conjunct, &left_aliases, &right_aliases, allow_right) {
            PushTarget::Left if !seen_fallible => (&mut filters.left, left),
            PushTarget::Right if !seen_fallible => (&mut filters.right, right),
            _ => {
                filters.above.push(conjunct);
                continue;
            }
        };
        if all_pure || is_two_valued_formula(&conjunct) {
            side.push(conjunct);
        } else {
            // The conjunct stays above, so the next pass over the plan finds it again.
            side.extend(semi_filter_for_pure_conjunct(&conjunct).filter(|semi| !is_filtered_by(input, semi)));
            filters.above.push(conjunct);
        }
    }
    filters
}

/// Whether a filter on an input of the joins in `node` tests `conjunct`.
fn is_filtered_by(node: &Node, conjunct: &Formula) -> bool {
    fn has(formula: &Formula, conjunct: &Formula) -> bool {
        formula == conjunct
            || matches!(formula, Formula::InfixOperator(LogicInfixOp::And, l, r) if has(l, conjunct) || has(r, conjunct))
    }
    match node {
        Node::Filter(formula, source) => has(formula, conjunct) || is_filtered_by(source, conjunct),
        Node::HashJoin { left, right, .. } | Node::CrossJoin(left, right) => {
            is_filtered_by(left, conjunct) || is_filtered_by(right, conjunct)
        }
        _ => false,
    }
}

/// `node` with a filter above it, unless there is nothing to test.
fn filtered(conjuncts: Vec<Formula>, node: Node) -> Node {
    if conjuncts.is_empty() {
        return node;
    }
    Node::Filter(Box::new(rebuild_conjunction(conjuncts)), Box::new(node))
}

/// Push single-side `WHERE` conjuncts below joins ([`split_filter_above_join`]). A `CrossJoin` is an
/// inner join without keys (`Join.joinSpec_no_keys`); comparing all pairs of rows, it needs this most.
pub(crate) fn push_filters_below_joins(node: Node) -> Node {
    let Node::Filter(formula, child) = node else {
        return node.map_children(push_filters_below_joins);
    };
    let filter_input = |conjuncts: Vec<Formula>, input: Node| {
        if conjuncts.is_empty() {
            return Box::new(input);
        }
        Box::new(push_filters_below_joins(filtered(conjuncts, input)))
    };
    match push_filters_below_joins(*child) {
        Node::HashJoin {
            left,
            right,
            equi_keys,
            residual,
            join_type,
        } => {
            let filters = split_filter_above_join(*formula, &left, &right, residual.as_deref(), join_type);
            let join = Node::HashJoin {
                left: filter_input(filters.left, *left),
                right: filter_input(filters.right, *right),
                equi_keys,
                residual,
                join_type,
            };
            filtered(filters.above, join)
        }
        Node::CrossJoin(left, right) => {
            let filters = split_filter_above_join(*formula, &left, &right, None, LogicalJoinType::Inner);
            let join = Node::CrossJoin(filter_input(filters.left, *left), filter_input(filters.right, *right));
            filtered(filters.above, join)
        }
        other => Node::Filter(formula, Box::new(other)),
    }
}

/// Deduplicate identical pure `Named::Expression(Expression::Variable(path), Some(alias))`
/// entries in a `Map` directly feeding `GroupBy` (e.g. `avg(x), min(x), max(x)` projecting
/// `x` three times), keeping the last occurrence so `LinkedHashMap` column order is preserved.
pub(crate) fn dedup_groupby_map_projections(node: Node) -> Node {
    match node {
        Node::GroupBy(keys, aggs, child) => {
            let child = dedup_groupby_map_projections(*child);
            let child = match child {
                Node::Map(named_list, map_source) => {
                    let mut deduped = Vec::with_capacity(named_list.len());
                    let mut dropped_any = false;
                    for (i, item) in named_list.iter().enumerate() {
                        if let Named::Expression(Expression::Variable(path), Some(alias)) = item {
                            // Drop earlier identical pure variable projection if a later entry
                            // binds the exact same `(path, alias)` with no conflicting overwrite.
                            let duplicated_later = named_list[i + 1..].iter().any(|later| {
                                matches!(
                                    later,
                                    Named::Expression(Expression::Variable(p2), Some(a2))
                                        if p2 == path && a2 == alias
                                )
                            });
                            if duplicated_later {
                                dropped_any = true;
                                continue;
                            }
                        }
                        if dropped_any {
                            // Preserve the pre-dedup positional slot name so dropping earlier
                            // duplicates never shifts later anonymous projections onto user columns.
                            if let Named::Expression(expr, None) = item {
                                deduped.push(Named::Expression(expr.clone(), Some(unnamed_column(i))));
                                continue;
                            }
                        }
                        deduped.push(item.clone());
                    }
                    Node::Map(deduped, map_source)
                }
                other => other,
            };
            Node::GroupBy(keys, aggs, Box::new(child))
        }
        other => other.map_children(dedup_groupby_map_projections),
    }
}

/// `COUNT(DISTINCT x)` as two groupings: `GROUP BY keys, x` with no aggregate, then `COUNT(x)`
/// per `keys` (`countDistinct_eq_count_of_dedup` in `lean/Logq/Aggregate.lean`). The first
/// grouping keeps one row per distinct `(keys, x)`, NULL and MISSING `x` included, and takes the
/// parallel aggregation path with its partitioned merge, where a distinct-value set per group
/// was merged on one thread. `COUNT(x)` skips the absent rows, so a group whose `x` are all
/// absent still counts 0, and an ungrouped count over no rows is still one row of 0. Groups keep
/// the order of their first row, since a group's first `(keys, x)` row is its first row.
/// Applies when every aggregate is `COUNT(DISTINCT x)` of the same plain column `x`, `x` is not
/// a key, and every key is a plain column.
pub(crate) fn rewrite_count_distinct(node: Node) -> Node {
    match node {
        Node::GroupBy(keys, aggregates, child) => {
            let child = Box::new(rewrite_count_distinct(*child));
            let Some(column) = count_distinct_column(&keys, &aggregates) else {
                return Node::GroupBy(keys, aggregates, child);
            };
            let mut pair_keys = keys.clone();
            pair_keys.push(column);
            let counts = aggregates
                .into_iter()
                .map(|named| NamedAggregate {
                    aggregate: match named.aggregate {
                        Aggregate::CountDistinct(argument) => Aggregate::Count(argument),
                        other => other,
                    },
                    ..named
                })
                .collect();
            Node::GroupBy(keys, counts, Box::new(Node::GroupBy(pair_keys, Vec::new(), child)))
        }
        other => other.map_children(rewrite_count_distinct),
    }
}

/// The column `x` when every aggregate is `COUNT(DISTINCT x)` of one plain column that is not
/// a key and every key is a plain column (`rewrite_count_distinct`).
fn count_distinct_column(keys: &[PathExpr], aggregates: &[NamedAggregate]) -> Option<PathExpr> {
    let plain = |path: &PathExpr| matches!(path.path_segments.as_slice(), [PathSegment::AttrName(_)]);
    if aggregates.is_empty() || !keys.iter().all(plain) {
        return None;
    }
    let mut column: Option<&PathExpr> = None;
    for named in aggregates {
        let Aggregate::CountDistinct(Named::Expression(Expression::Variable(path), _)) = &named.aggregate else {
            return None;
        };
        if !plain(path) || keys.contains(path) || column.is_some_and(|seen| seen != path) {
            return None;
        }
        column = Some(path);
    }
    column.cloned()
}

/// Whether records emitted by `node` may carry table-alias scopes (`record_scopes` / `ColumnScope`).
/// `Map([Named::Star])` strips table scopes at runtime (`Record::without_scopes()`), so it must
/// not be eliminated when its child can carry live scopes.
fn node_may_carry_scopes(node: &Node) -> bool {
    match node {
        Node::DataSource(_, bindings) => !bindings.is_empty(),
        Node::Alias(..)
        | Node::Unnest { .. }
        | Node::CrossJoin(..)
        | Node::LeftJoin(..)
        | Node::RightJoin(..)
        | Node::FullJoin(..)
        | Node::HashJoin { .. } => true,
        Node::Map(..) | Node::GroupBy(..) => false,
        Node::Filter(_, child)
        | Node::Limit(_, child)
        | Node::Offset(_, child)
        | Node::OrderBy(_, _, child)
        | Node::Distinct(child) => node_may_carry_scopes(child),
        Node::Union(l, r, _) | Node::Intersect(l, r, _, _) | Node::Except(l, r, _, _) => {
            node_may_carry_scopes(l) || node_may_carry_scopes(r)
        }
    }
}

/// Strip redundant inner `Map([Named::Star], child)` nodes that sit beneath an outer
/// projection or filter (common with `WITH c AS (SELECT * FROM t WHERE ...) SELECT col FROM c`),
/// while preserving any `Map([Named::Star])` whose child can carry live table-alias scopes.
/// Top-level `Map([Named::Star], child)` is preserved for star-scan dispatch.
fn eliminate_redundant_star_maps(node: Node, has_outer_projection: bool) -> Node {
    match node {
        Node::Map(named, child) => {
            let is_pure_star = named.len() == 1 && matches!(&named[0], Named::Star);
            let child = eliminate_redundant_star_maps(*child, true);
            if is_pure_star && has_outer_projection && !node_may_carry_scopes(&child) {
                child
            } else {
                Node::Map(named, Box::new(child))
            }
        }
        Node::Alias(alias, true, allow_bare_alias, child) => {
            let child = eliminate_redundant_star_maps(*child, has_outer_projection);
            // Collapse `Alias(s, true, _, DataSource(ds, []))` (e.g. `SELECT s.k FROM (SELECT * FROM it) s`)
            // directly into a scoped `DataSource` so JSON/CSV column pruning and morsel parallelism apply.
            if let Node::DataSource(ds, bindings) = child {
                if bindings.is_empty() {
                    return Node::DataSource(
                        ds,
                        vec![crate::common::types::Binding {
                            path_expr: PathExpr::new(vec![]),
                            name: alias,
                            idx_name: None,
                            preserve_source: true,
                            allow_bare_alias,
                        }],
                    );
                }
                return Node::Alias(alias, true, allow_bare_alias, Box::new(Node::DataSource(ds, bindings)));
            }
            Node::Alias(alias, true, allow_bare_alias, Box::new(child))
        }
        Node::GroupBy(keys, aggs, child) => {
            Node::GroupBy(keys, aggs, Box::new(eliminate_redundant_star_maps(*child, true)))
        }
        Node::Filter(..) | Node::Limit(..) | Node::Offset(..) | Node::OrderBy(..) | Node::Distinct(..) => {
            node.map_children(|c| eliminate_redundant_star_maps(c, has_outer_projection))
        }
        other => other.map_children(|c| eliminate_redundant_star_maps(c, false)),
    }
}

/// Whether an aggregate argument is guaranteed not to fail during row evaluation.
fn is_total_named_arg(named: &Named) -> bool {
    match named {
        Named::Star
        | Named::DropHidden(_)
        | Named::QualifiedStar(_)
        | Named::TagSlotGroup(_)
        | Named::CollapseSlots(_) => true,
        Named::Expression(expr, _) | Named::Hidden(expr, _) => is_error_free_expr(expr),
    }
}

/// Whether an aggregate's accumulator step is total (cannot fail on any input value).
/// Mirrors `AggKind.isTotal` in `lean/Logq/GroupMerge.lean`.
fn is_total_aggregate(agg: &Aggregate) -> bool {
    match agg {
        Aggregate::Count(named)
        | Aggregate::Min(named)
        | Aggregate::Max(named)
        | Aggregate::First(named)
        | Aggregate::Last(named)
        | Aggregate::CountDistinct(named) => is_total_named_arg(named),
        Aggregate::Sum(_)
        | Aggregate::Avg(_)
        | Aggregate::SumDistinct(_)
        | Aggregate::AvgDistinct(_)
        | Aggregate::ApproxCountDistinct(_)
        | Aggregate::PercentileDisc(_, _, _)
        | Aggregate::ApproxPercentile(_, _, _)
        | Aggregate::GroupAs(_) => false,
    }
}

/// Output column name of a `Named` projection item when statically known.
fn named_output_name(named: &Named) -> Option<&str> {
    match named {
        Named::Star
        | Named::Hidden(_, _)
        | Named::DropHidden(_)
        | Named::QualifiedStar(_)
        | Named::TagSlotGroup(_)
        | Named::CollapseSlots(_) => None,
        Named::Expression(_, Some(alias)) => Some(alias.as_str()),
        Named::Expression(Expression::Variable(path), None) => match path.path_segments.last() {
            Some(PathSegment::AttrName(name)) => Some(name.as_str()),
            _ => None,
        },
        Named::Expression(_, None) => None,
    }
}

/// Whether `formula` can distinguish `MISSING` from `NULL`. Because `GROUP BY` coerces
/// `MISSING` group keys to `NULL` before `HAVING` (PartiQL §11.1.1), such predicates are
/// unsound to push below `GroupBy` (`having_pushdown_isMissing_unsound` in `lean/Logq/Query.lean`).
fn formula_distinguishes_missing(formula: &Formula) -> bool {
    match formula {
        Formula::IsMissing(_) | Formula::IsNotMissing(_) => true,
        Formula::PrefixOperator(_, inner) => formula_distinguishes_missing(inner),
        Formula::InfixOperator(_, l, r) => formula_distinguishes_missing(l) || formula_distinguishes_missing(r),
        _ => false,
    }
}

/// Whether a single error-free `HAVING` conjunct references at least one column and ONLY
/// plain single-segment group key output names present in `key_map`, and does not distinguish
/// `MISSING` from `NULL`.
fn is_pushable_having_conjunct(conjunct: &Formula, key_map: &HashMap<String, PathExpr>) -> bool {
    if formula_distinguishes_missing(conjunct) {
        return false;
    }
    let mut paths = Vec::new();
    collect_formula_paths(conjunct, &mut paths);
    if paths.is_empty() {
        return false;
    }
    paths.iter().all(|path| {
        matches!(
            path.path_segments.as_slice(),
            [PathSegment::AttrName(name)] if key_map.contains_key(name)
        )
    })
}

/// Rewrite group-key variable paths in an error-free formula according to `key_map`.
fn rewrite_having_expr(expr: Expression, key_map: &HashMap<String, PathExpr>) -> Expression {
    match expr {
        Expression::Variable(path) => {
            if let [PathSegment::AttrName(name)] = path.path_segments.as_slice() {
                if let Some(mapped) = key_map.get(name) {
                    return Expression::Variable(mapped.clone());
                }
            }
            Expression::Variable(path)
        }
        Expression::NullIf(value, null) => Expression::NullIf(
            Box::new(rewrite_having_expr(*value, key_map)),
            Box::new(rewrite_having_expr(*null, key_map)),
        ),
        other => other,
    }
}

fn rewrite_having_formula(formula: Formula, key_map: &HashMap<String, PathExpr>) -> Formula {
    match formula {
        Formula::Constant(b) => Formula::Constant(b),
        Formula::IsNull(e) => Formula::IsNull(Box::new(rewrite_having_expr(*e, key_map))),
        Formula::IsNotNull(e) => Formula::IsNotNull(Box::new(rewrite_having_expr(*e, key_map))),
        Formula::IsMissing(e) => Formula::IsMissing(Box::new(rewrite_having_expr(*e, key_map))),
        Formula::IsNotMissing(e) => Formula::IsNotMissing(Box::new(rewrite_having_expr(*e, key_map))),
        Formula::Predicate(rel, l, r, position) => Formula::Predicate(
            rel,
            Box::new(rewrite_having_expr(*l, key_map)),
            Box::new(rewrite_having_expr(*r, key_map)),
            position,
        ),
        Formula::In(e, list) => Formula::In(
            Box::new(rewrite_having_expr(*e, key_map)),
            list.into_iter()
                .map(|item| rewrite_having_expr(item, key_map))
                .collect(),
        ),
        Formula::NotIn(e, list) => Formula::NotIn(
            Box::new(rewrite_having_expr(*e, key_map)),
            list.into_iter()
                .map(|item| rewrite_having_expr(item, key_map))
                .collect(),
        ),
        Formula::PrefixOperator(op, inner) => {
            Formula::PrefixOperator(op, Box::new(rewrite_having_formula(*inner, key_map)))
        }
        Formula::InfixOperator(op, l, r) => Formula::InfixOperator(
            op,
            Box::new(rewrite_having_formula(*l, key_map)),
            Box::new(rewrite_having_formula(*r, key_map)),
        ),
        other => other,
    }
}

/// Build the `key_output_name -> source_path` mapping for `GroupBy(keys, aggs, child)`.
/// Returns `None` unless:
/// 1. `keys` is non-empty and every key is a distinct single-segment `AttrName` that does not
///    collide with any aggregate output name (`having_pushdown_ungrouped_unsound`).
/// 2. Every aggregate is total (`AggKind.isTotal`, `having_pushdown_sum_error_unsound`).
/// 3. If `child` is `Map(named_list, _)`, every projection in `named_list` is error-free and each
///    group key maps unambiguously (without later overwrite) to a source `Variable(path)`.
fn build_groupby_key_map(
    keys: &[PathExpr],
    aggs: &[NamedAggregate],
    child: &Node,
) -> Option<(HashMap<String, PathExpr>, bool)> {
    if keys.is_empty() {
        return None;
    }
    if !aggs.iter().all(|na| is_total_aggregate(&na.aggregate)) {
        return None;
    }

    let mut key_names = Vec::with_capacity(keys.len());
    let mut seen_keys = HashSet::with_capacity(keys.len());
    for key in keys {
        let [PathSegment::AttrName(name)] = key.path_segments.as_slice() else {
            return None;
        };
        if !seen_keys.insert(name.clone()) {
            return None;
        }
        key_names.push(name.clone());
    }

    // Aggregate outputs appear after group keys in the emitted record and would shadow a key
    // of the same name in HAVING.
    for (idx, agg) in aggs.iter().enumerate() {
        let agg_name = agg.name_opt.clone().unwrap_or_else(|| unnamed_column(keys.len() + idx));
        if seen_keys.contains(&agg_name) {
            return None;
        }
    }

    match child {
        Node::Map(named_list, _) => {
            let mut out_counts: HashMap<&str, usize> = HashMap::new();
            let mut out_paths: HashMap<&str, &PathExpr> = HashMap::new();
            for item in named_list {
                let Named::Expression(expr, _) = item else {
                    return None;
                };
                if !is_error_free_expr(expr) {
                    return None;
                }
                let out_name = named_output_name(item)?;
                *out_counts.entry(out_name).or_default() += 1;
                if let Expression::Variable(path) = expr {
                    out_paths.insert(out_name, path);
                }
            }
            let mut key_map = HashMap::with_capacity(key_names.len());
            for name in key_names {
                if out_counts.get(name.as_str()) != Some(&1) {
                    return None;
                }
                let src_path = out_paths.get(name.as_str())?;
                key_map.insert(name, (*src_path).clone());
            }
            Some((key_map, true))
        }
        _ => {
            let key_map = key_names
                .into_iter()
                .map(|name| {
                    let path = PathExpr::new(vec![PathSegment::AttrName(name.clone())]);
                    (name, path)
                })
                .collect();
            Some((key_map, false))
        }
    }
}

/// Attach an error-free pushed predicate to `source`, merging as `And(existing, pushed)` when
/// `source` is already a `Filter` (preserving exact left-to-right error precedence via
/// `Form.eval_and_split_of_errorFree`).
fn attach_pure_filter(source: Node, pushed: Formula) -> Node {
    match source {
        Node::Filter(existing, inner) => Node::Filter(
            Box::new(Formula::InfixOperator(LogicInfixOp::And, existing, Box::new(pushed))),
            inner,
        ),
        other => Node::Filter(Box::new(pushed), Box::new(other)),
    }
}

/// Collect `GroupBy` output column names statically guaranteed to hold `Value::Int`
/// (`Aggregate::Count` / `Aggregate::CountDistinct`, `finalize_count_isInt` in `lean/Logq/Query.lean`),
/// respecting later duplicate output-name overwrites.
fn collect_guaranteed_int_agg_cols(keys: &[PathExpr], aggs: &[NamedAggregate]) -> HashSet<String> {
    let mut cols = HashSet::new();
    for (idx, agg) in aggs.iter().enumerate() {
        let out_name = agg.name_opt.clone().unwrap_or_else(|| unnamed_column(keys.len() + idx));
        if matches!(agg.aggregate, Aggregate::Count(_) | Aggregate::CountDistinct(_)) {
            cols.insert(out_name);
        } else {
            cols.remove(&out_name);
        }
    }
    cols
}

fn is_guaranteed_numeric_or_absent(expr: &Expression, int_cols: &HashSet<String>) -> bool {
    match expr {
        Expression::Constant(
            crate::common::types::Value::Int(_)
            | crate::common::types::Value::Float(_)
            | crate::common::types::Value::Null
            | crate::common::types::Value::Missing,
        ) => true,
        Expression::Variable(path) => matches!(
            path.path_segments.as_slice(),
            [PathSegment::AttrName(name)] if int_cols.contains(name)
        ),
        _ => false,
    }
}

/// Whether `formula` cannot raise a runtime error on rows produced by `GroupBy` whose
/// `int_cols` are statically `Int64` (`finalize_count_isInt` + `compareRel_int_numeric_ok`
/// in `lean/Logq/Query.lean` and `lean/Logq/Value.lean`).
fn is_error_free_having_formula(formula: &Formula, int_cols: &HashSet<String>) -> bool {
    if is_error_free_formula(formula) {
        return true;
    }
    match formula {
        Formula::Predicate(_, l, r, _) => {
            is_guaranteed_numeric_or_absent(l, int_cols) && is_guaranteed_numeric_or_absent(r, int_cols)
        }
        Formula::Between { expr, lower, upper, .. } => {
            is_guaranteed_numeric_or_absent(expr, int_cols)
                && is_guaranteed_numeric_or_absent(lower, int_cols)
                && is_guaranteed_numeric_or_absent(upper, int_cols)
        }
        Formula::PrefixOperator(LogicPrefixOp::Not, inner) => is_error_free_having_formula(inner, int_cols),
        Formula::InfixOperator(LogicInfixOp::And | LogicInfixOp::Or, l, r) => {
            is_error_free_having_formula(l, int_cols) && is_error_free_having_formula(r, int_cols)
        }
        _ => false,
    }
}

/// Push error-free `HAVING` group-key conjuncts below `GroupBy` (and below its input `Map`)
/// when grouping has explicit keys and every aggregate is total (`groupAcc_filter_keyPred` in
/// `lean/Logq/GroupMerge.lean`).
///
/// Recognizes `COUNT(*)` / `COUNT(x)` / `COUNT(DISTINCT x)` comparisons against numeric constants
/// as statically error-free (`finalize_count_isInt` + `compareRel_int_numeric_ok`), so common
/// patterns such as `HAVING k = 'prod' AND count(*) > 10` push `k = 'prod'` below `GroupBy`.
pub(crate) fn push_having_below_groupby(node: Node) -> Node {
    match node {
        Node::Filter(formula, child) => {
            let child = push_having_below_groupby(*child);
            match child {
                Node::GroupBy(keys, aggs, gb_child) => {
                    let conjuncts = extract_conjuncts(*formula);
                    let int_cols = collect_guaranteed_int_agg_cols(&keys, &aggs);
                    let all_pure = conjuncts.iter().all(|c| is_error_free_having_formula(c, &int_cols));
                    let Some((key_map, push_below_map)) = all_pure
                        .then(|| build_groupby_key_map(&keys, &aggs, &gb_child))
                        .flatten()
                    else {
                        return Node::Filter(
                            Box::new(rebuild_conjunction(conjuncts)),
                            Box::new(Node::GroupBy(keys, aggs, gb_child)),
                        );
                    };

                    let mut push = Vec::new();
                    let mut stay = Vec::new();
                    for c in conjuncts {
                        if is_pushable_having_conjunct(&c, &key_map) {
                            push.push(rewrite_having_formula(c, &key_map));
                        } else {
                            stay.push(c);
                        }
                    }

                    if push.is_empty() {
                        return Node::Filter(
                            Box::new(rebuild_conjunction(stay)),
                            Box::new(Node::GroupBy(keys, aggs, gb_child)),
                        );
                    }

                    let pushed_formula = rebuild_conjunction(push);
                    let new_gb_child = if push_below_map {
                        match *gb_child {
                            Node::Map(named_list, map_src) => {
                                Node::Map(named_list, Box::new(attach_pure_filter(*map_src, pushed_formula)))
                            }
                            other => attach_pure_filter(other, pushed_formula),
                        }
                    } else {
                        attach_pure_filter(*gb_child, pushed_formula)
                    };

                    let gb = Node::GroupBy(keys, aggs, Box::new(new_gb_child));
                    if stay.is_empty() {
                        gb
                    } else {
                        Node::Filter(Box::new(rebuild_conjunction(stay)), Box::new(gb))
                    }
                }
                other => Node::Filter(formula, Box::new(other)),
            }
        }
        other => other.map_children(push_having_below_groupby),
    }
}

/// Cap a `UNION ALL` branch at `bound` rows, recursing into nested `UNION ALL` chains and
/// tightening any existing `Limit` instead of double-wrapping.
///
/// `SetOp.unionAll_take_pushdown` in `lean/Logq/SetOp.lean` models pure row concatenation
/// (`ExactNames` or a statically uniform right branch); `SetOpAlignment::allows_right_limit_pushdown`
/// disables right-branch truncation on dynamic `DynamicPositional` branches so `UniformProbe`
/// observes the full right stream before deciding positional alignment.
fn bound_union_branch(branch: Node, bound: u64) -> Node {
    match branch {
        Node::Union(l, r, align) => {
            let right = if align.allows_right_limit_pushdown() {
                bound_union_branch(*r, bound)
            } else {
                *r
            };
            Node::Union(Box::new(bound_union_branch(*l, bound)), Box::new(right), align)
        }
        Node::Limit(existing, inner) => Node::Limit(existing.min(bound), inner),
        other => Node::Limit(bound, Box::new(other)),
    }
}

/// Push a positive row bound (`k`, or `m + k` under `OFFSET m`) through strictly 1-to-1
/// wrappers (`Map`, `Alias`) into any underlying `Node::Union` (`UNION ALL`). Never crosses
/// `Distinct` (`UNION`), `Filter`, `GroupBy`, `OrderBy`, joins, `Intersect`, or `Except`, and
/// never truncates a `DynamicPositional` dynamic right branch whose full-stream schema must be
/// observed before positional alignment.
fn push_bound_into_union_all(node: Node, bound: u64) -> Node {
    match node {
        Node::Union(l, r, align) => {
            let right = if align.allows_right_limit_pushdown() {
                bound_union_branch(*r, bound)
            } else {
                *r
            };
            Node::Union(Box::new(bound_union_branch(*l, bound)), Box::new(right), align)
        }
        Node::Map(named, child) => Node::Map(named, Box::new(push_bound_into_union_all(*child, bound))),
        Node::Alias(alias, preserve_bare, allow_bare_alias, child) => Node::Alias(
            alias,
            preserve_bare,
            allow_bare_alias,
            Box::new(push_bound_into_union_all(*child, bound)),
        ),
        other => other,
    }
}

/// Push `LIMIT k` and `LIMIT k OFFSET m` into `UNION ALL` (`Node::Union`) branches
/// (`SetOp.unionAll_take_pushdown` and `SetOp.unionAll_offset_limit_pushdown` in
/// `lean/Logq/SetOp.lean`). Enables bounded Top-N heaps and early scan termination inside
/// `UNION ALL` branches while never pushing past `Distinct` (`UNION`), `Filter`, `OrderBy`,
/// or `GroupBy`.
pub(crate) fn push_limit_into_union_all(node: Node) -> Node {
    match node {
        Node::Limit(k, child) => {
            let child = push_limit_into_union_all(*child);
            if k == 0 {
                return Node::Limit(0, Box::new(child));
            }
            let child = match child {
                Node::Offset(m, inner) => {
                    if let Some(bound) = m.checked_add(k) {
                        Node::Offset(m, Box::new(push_bound_into_union_all(*inner, bound)))
                    } else {
                        Node::Offset(m, inner)
                    }
                }
                other => push_bound_into_union_all(other, k),
            };
            Node::Limit(k, Box::new(child))
        }
        other => other.map_children(push_limit_into_union_all),
    }
}

/// Apply all semantics-preserving logical optimizations to a query plan. The order matters: a
/// condition that leaves `HAVING` can go on below a join.
pub(crate) fn optimize_plan(node: Node, pushdowns: &Pushdowns) -> Node {
    let node = eliminate_redundant_star_maps(node, false);
    let node = pushdowns.apply(Rule::Limit, node);
    let node = pushdowns.apply(Rule::Having, node);
    let node = pushdowns.apply(Rule::Filters, node);
    let node = dedup_groupby_map_projections(node);
    rewrite_count_distinct(node)
}

#[cfg(test)]
#[path = "optimizer_tests.rs"]
mod tests;
