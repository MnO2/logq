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

use crate::logical::types::{
    Aggregate, Expression, Formula, LogicInfixOp, LogicalJoinType, Named, NamedAggregate, Node, Relation,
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

/// Rebuild a conjunction (AND tree) from a flat list of conjuncts.
/// Folds right: [a, b, c] -> And(a, And(b, c)).
pub(crate) fn rebuild_conjunction(mut conjuncts: Vec<Formula>) -> Formula {
    assert!(!conjuncts.is_empty(), "cannot rebuild empty conjunction");
    if conjuncts.len() == 1 {
        return conjuncts.pop().unwrap();
    }
    let mut result = conjuncts.pop().unwrap();
    while let Some(f) = conjuncts.pop() {
        result = Formula::InfixOperator(LogicInfixOp::And, Box::new(f), Box::new(result));
    }
    result
}

/// Estimated cost of evaluating a predicate. Lower = evaluate first.
#[cfg(test)]
pub(crate) fn predicate_cost(formula: &Formula) -> u32 {
    match formula {
        Formula::IsNull(_) | Formula::IsNotNull(_) | Formula::IsMissing(_) | Formula::IsNotMissing(_) => 1,

        Formula::Constant(_) => 0,

        Formula::Predicate(_, left, right) => {
            if involves_function(left) || involves_function(right) {
                100
            } else {
                10 // numeric or simple comparison
            }
        }

        Formula::Like(_, _) | Formula::NotLike(_, _) | Formula::ILike(_, _) | Formula::NotILike(_, _) => 50,

        Formula::In(_, _) | Formula::NotIn(_, _) => 40,
        Formula::InSubquery(_, _) | Formula::NotInSubquery(_, _) | Formula::Exists(_) => 80,

        Formula::PrefixOperator(_, inner) => predicate_cost(inner),

        Formula::InfixOperator(_, left, right) => predicate_cost(left).max(predicate_cost(right)),

        Formula::ExpressionPredicate(_) => 60,
        Formula::Between { .. } => 60,
    }
}

#[cfg(test)]
fn involves_function(expr: &Expression) -> bool {
    matches!(expr, Expression::Function(_, _))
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
    matches!(expr, Expression::Constant(_) | Expression::Variable(_))
}

/// Whether `formula` is guaranteed never to raise a runtime evaluation error on any row.
///
/// Mirrors `Form.ErrorFree` in `lean/Logq/Formula.lean`: equality (`=`, `!=`), `IN`/`NOT IN`,
/// `IS [NOT] NULL/MISSING`, and boolean connectives over variables and constants never throw
/// `TypeMismatch` (unlike `<, <=, >, >=`, `LIKE`, `CAST`, or function calls).
pub(crate) fn is_error_free_formula(formula: &Formula) -> bool {
    match formula {
        Formula::Constant(_) => true,
        Formula::IsNull(e) | Formula::IsNotNull(e) | Formula::IsMissing(e) | Formula::IsNotMissing(e) => {
            is_error_free_expr(e)
        }
        Formula::Predicate(Relation::Equal | Relation::NotEqual, l, r) => {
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
        Node::Alias(alias, _, _) => out.insert(alias.clone()),
        Node::Filter(_, source) => collect_join_aliases(source, out),
        Node::HashJoin { left, right, .. } => collect_join_aliases(left, out) && collect_join_aliases(right, out),
        _ => false,
    }
}

/// Collect every `PathExpr` referenced in an error-free formula.
fn collect_formula_paths<'a>(formula: &'a Formula, out: &mut Vec<&'a PathExpr>) {
    fn collect_expr<'a>(expr: &'a Expression, out: &mut Vec<&'a PathExpr>) {
        if let Expression::Variable(path) = expr {
            out.push(path);
        }
    }
    match formula {
        Formula::Constant(_) => {}
        Formula::IsNull(e) | Formula::IsNotNull(e) | Formula::IsMissing(e) | Formula::IsNotMissing(e) => {
            collect_expr(e, out);
        }
        Formula::Predicate(_, l, r)
        | Formula::Like(l, r)
        | Formula::NotLike(l, r)
        | Formula::ILike(l, r)
        | Formula::NotILike(l, r) => {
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
        Formula::InSubquery(e, _) | Formula::NotInSubquery(e, _) => collect_expr(e, out),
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

/// Push single-side error-free `WHERE` conjuncts below `HashJoin` nodes:
/// - Left-only error-free conjuncts push into `left` for both `INNER` and `LEFT` joins
///   (proved in `lean/Logq/Join.lean`: `join_push_left_filter_pure`).
/// - Right-only error-free conjuncts push into `right` for `INNER` joins only (shrinking the
///   build-side hash table before materialization).
///
/// Only runs when every conjunct in the `Filter` and any join `residual` is error-free so
/// error reporting and evaluation order are preserved identically (`eval_and_swap_of_errorFree`).
pub(crate) fn push_filters_below_joins(node: Node) -> Node {
    match node {
        Node::Filter(formula, child) => {
            let child = push_filters_below_joins(*child);
            match child {
                Node::HashJoin {
                    left,
                    right,
                    equi_keys,
                    residual,
                    join_type,
                } => {
                    let mut left_aliases = HashSet::new();
                    let mut right_aliases = HashSet::new();
                    let distinct_aliases = collect_join_aliases(&left, &mut left_aliases)
                        && collect_join_aliases(&right, &mut right_aliases)
                        && left_aliases.is_disjoint(&right_aliases);

                    let residual_pure = residual.as_deref().is_none_or(is_error_free_formula);
                    let conjuncts = extract_conjuncts(*formula);
                    let all_pure = conjuncts.iter().all(is_error_free_formula);

                    if !distinct_aliases || !residual_pure || !all_pure {
                        let rebuilt = rebuild_conjunction(conjuncts);
                        return Node::Filter(
                            Box::new(rebuilt),
                            Box::new(Node::HashJoin {
                                left,
                                right,
                                equi_keys,
                                residual,
                                join_type,
                            }),
                        );
                    }

                    let allow_right = join_type == LogicalJoinType::Inner;
                    let mut left_push = Vec::new();
                    let mut right_push = Vec::new();
                    let mut stay = Vec::new();
                    for c in conjuncts {
                        match classify_conjunct(&c, &left_aliases, &right_aliases, allow_right) {
                            PushTarget::Left => left_push.push(c),
                            PushTarget::Right => right_push.push(c),
                            PushTarget::Stay => stay.push(c),
                        }
                    }

                    let new_left = if left_push.is_empty() {
                        *left
                    } else {
                        push_filters_below_joins(Node::Filter(Box::new(rebuild_conjunction(left_push)), left))
                    };
                    let new_right = if right_push.is_empty() {
                        *right
                    } else {
                        push_filters_below_joins(Node::Filter(Box::new(rebuild_conjunction(right_push)), right))
                    };
                    let join = Node::HashJoin {
                        left: Box::new(new_left),
                        right: Box::new(new_right),
                        equi_keys,
                        residual,
                        join_type,
                    };
                    if stay.is_empty() {
                        join
                    } else {
                        Node::Filter(Box::new(rebuild_conjunction(stay)), Box::new(join))
                    }
                }
                other => Node::Filter(formula, Box::new(other)),
            }
        }
        Node::Map(named, child) => Node::Map(named, Box::new(push_filters_below_joins(*child))),
        Node::GroupBy(keys, aggs, child) => Node::GroupBy(keys, aggs, Box::new(push_filters_below_joins(*child))),
        Node::Limit(n, child) => Node::Limit(n, Box::new(push_filters_below_joins(*child))),
        Node::Offset(n, child) => Node::Offset(n, Box::new(push_filters_below_joins(*child))),
        Node::OrderBy(cols, ords, child) => Node::OrderBy(cols, ords, Box::new(push_filters_below_joins(*child))),
        Node::Distinct(child) => Node::Distinct(Box::new(push_filters_below_joins(*child))),
        Node::CrossJoin(l, r) => Node::CrossJoin(
            Box::new(push_filters_below_joins(*l)),
            Box::new(push_filters_below_joins(*r)),
        ),
        Node::LeftJoin(l, r, cond) => Node::LeftJoin(
            Box::new(push_filters_below_joins(*l)),
            Box::new(push_filters_below_joins(*r)),
            cond,
        ),
        Node::HashJoin {
            left,
            right,
            equi_keys,
            residual,
            join_type,
        } => Node::HashJoin {
            left: Box::new(push_filters_below_joins(*left)),
            right: Box::new(push_filters_below_joins(*right)),
            equi_keys,
            residual,
            join_type,
        },
        Node::Union(l, r) => Node::Union(
            Box::new(push_filters_below_joins(*l)),
            Box::new(push_filters_below_joins(*r)),
        ),
        Node::Intersect(l, r, all) => Node::Intersect(
            Box::new(push_filters_below_joins(*l)),
            Box::new(push_filters_below_joins(*r)),
            all,
        ),
        Node::Except(l, r, all) => Node::Except(
            Box::new(push_filters_below_joins(*l)),
            Box::new(push_filters_below_joins(*r)),
            all,
        ),
        Node::Alias(alias, preserve_bare, child) => {
            Node::Alias(alias, preserve_bare, Box::new(push_filters_below_joins(*child)))
        }
        leaf @ Node::DataSource(..) => leaf,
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
                            // Preserve the pre-dedup positional `_i` slot name so dropping earlier
                            // duplicates never shifts later anonymous projections onto user columns.
                            if let Named::Expression(expr, None) = item {
                                deduped.push(Named::Expression(expr.clone(), Some(format!("_{i}"))));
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
        Node::Filter(f, child) => Node::Filter(f, Box::new(dedup_groupby_map_projections(*child))),
        Node::Map(named, child) => Node::Map(named, Box::new(dedup_groupby_map_projections(*child))),
        Node::Limit(n, child) => Node::Limit(n, Box::new(dedup_groupby_map_projections(*child))),
        Node::Offset(n, child) => Node::Offset(n, Box::new(dedup_groupby_map_projections(*child))),
        Node::OrderBy(cols, ords, child) => Node::OrderBy(cols, ords, Box::new(dedup_groupby_map_projections(*child))),
        Node::Distinct(child) => Node::Distinct(Box::new(dedup_groupby_map_projections(*child))),
        Node::CrossJoin(l, r) => Node::CrossJoin(
            Box::new(dedup_groupby_map_projections(*l)),
            Box::new(dedup_groupby_map_projections(*r)),
        ),
        Node::LeftJoin(l, r, cond) => Node::LeftJoin(
            Box::new(dedup_groupby_map_projections(*l)),
            Box::new(dedup_groupby_map_projections(*r)),
            cond,
        ),
        Node::HashJoin {
            left,
            right,
            equi_keys,
            residual,
            join_type,
        } => Node::HashJoin {
            left: Box::new(dedup_groupby_map_projections(*left)),
            right: Box::new(dedup_groupby_map_projections(*right)),
            equi_keys,
            residual,
            join_type,
        },
        Node::Union(l, r) => Node::Union(
            Box::new(dedup_groupby_map_projections(*l)),
            Box::new(dedup_groupby_map_projections(*r)),
        ),
        Node::Intersect(l, r, all) => Node::Intersect(
            Box::new(dedup_groupby_map_projections(*l)),
            Box::new(dedup_groupby_map_projections(*r)),
            all,
        ),
        Node::Except(l, r, all) => Node::Except(
            Box::new(dedup_groupby_map_projections(*l)),
            Box::new(dedup_groupby_map_projections(*r)),
            all,
        ),
        Node::Alias(alias, preserve_bare, child) => {
            Node::Alias(alias, preserve_bare, Box::new(dedup_groupby_map_projections(*child)))
        }
        leaf @ Node::DataSource(..) => leaf,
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
    let recurse = |child: Box<Node>| Box::new(rewrite_count_distinct(*child));
    match node {
        Node::GroupBy(keys, aggregates, child) => {
            let child = recurse(child);
            let Some(column) = count_distinct_column(&keys, &aggregates) else {
                return Node::GroupBy(keys, aggregates, child);
            };
            let mut pair_keys = keys.clone();
            pair_keys.push(column);
            let counts = aggregates
                .into_iter()
                .map(|named| match named.aggregate {
                    Aggregate::CountDistinct(argument) => {
                        NamedAggregate::new(Aggregate::Count(argument), named.name_opt)
                    }
                    other => NamedAggregate::new(other, named.name_opt),
                })
                .collect();
            Node::GroupBy(keys, counts, Box::new(Node::GroupBy(pair_keys, Vec::new(), child)))
        }
        Node::Filter(f, child) => Node::Filter(f, recurse(child)),
        Node::Map(named, child) => Node::Map(named, recurse(child)),
        Node::Limit(n, child) => Node::Limit(n, recurse(child)),
        Node::Offset(n, child) => Node::Offset(n, recurse(child)),
        Node::OrderBy(cols, ords, child) => Node::OrderBy(cols, ords, recurse(child)),
        Node::Distinct(child) => Node::Distinct(recurse(child)),
        Node::CrossJoin(l, r) => Node::CrossJoin(recurse(l), recurse(r)),
        Node::LeftJoin(l, r, cond) => Node::LeftJoin(recurse(l), recurse(r), cond),
        Node::HashJoin {
            left,
            right,
            equi_keys,
            residual,
            join_type,
        } => Node::HashJoin {
            left: recurse(left),
            right: recurse(right),
            equi_keys,
            residual,
            join_type,
        },
        Node::Union(l, r) => Node::Union(recurse(l), recurse(r)),
        Node::Intersect(l, r, all) => Node::Intersect(recurse(l), recurse(r), all),
        Node::Except(l, r, all) => Node::Except(recurse(l), recurse(r), all),
        Node::Alias(alias, preserve_bare, child) => Node::Alias(alias, preserve_bare, recurse(child)),
        leaf @ Node::DataSource(..) => leaf,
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

/// Strip redundant inner `Map([Named::Star], child)` nodes that sit beneath an outer
/// projection or filter (common with `WITH c AS (SELECT * FROM t WHERE ...) SELECT col FROM c`).
/// Top-level `Map([Named::Star], child)` is preserved for star-scan dispatch.
fn eliminate_redundant_star_maps(node: Node, has_outer_projection: bool) -> Node {
    match node {
        Node::Map(named, child) => {
            let is_pure_star = named.len() == 1 && matches!(&named[0], Named::Star);
            let child = eliminate_redundant_star_maps(*child, true);
            if is_pure_star && has_outer_projection {
                child
            } else {
                Node::Map(named, Box::new(child))
            }
        }
        Node::Filter(f, child) => {
            Node::Filter(f, Box::new(eliminate_redundant_star_maps(*child, has_outer_projection)))
        }
        Node::GroupBy(keys, aggs, child) => {
            Node::GroupBy(keys, aggs, Box::new(eliminate_redundant_star_maps(*child, true)))
        }
        Node::Limit(n, child) => Node::Limit(n, Box::new(eliminate_redundant_star_maps(*child, has_outer_projection))),
        Node::Offset(n, child) => {
            Node::Offset(n, Box::new(eliminate_redundant_star_maps(*child, has_outer_projection)))
        }
        Node::OrderBy(cols, ords, child) => Node::OrderBy(
            cols,
            ords,
            Box::new(eliminate_redundant_star_maps(*child, has_outer_projection)),
        ),
        Node::Distinct(child) => Node::Distinct(Box::new(eliminate_redundant_star_maps(*child, has_outer_projection))),
        Node::CrossJoin(l, r) => Node::CrossJoin(
            Box::new(eliminate_redundant_star_maps(*l, false)),
            Box::new(eliminate_redundant_star_maps(*r, false)),
        ),
        Node::LeftJoin(l, r, cond) => Node::LeftJoin(
            Box::new(eliminate_redundant_star_maps(*l, false)),
            Box::new(eliminate_redundant_star_maps(*r, false)),
            cond,
        ),
        Node::HashJoin {
            left,
            right,
            equi_keys,
            residual,
            join_type,
        } => Node::HashJoin {
            left: Box::new(eliminate_redundant_star_maps(*left, false)),
            right: Box::new(eliminate_redundant_star_maps(*right, false)),
            equi_keys,
            residual,
            join_type,
        },
        Node::Union(l, r) => Node::Union(
            Box::new(eliminate_redundant_star_maps(*l, false)),
            Box::new(eliminate_redundant_star_maps(*r, false)),
        ),
        Node::Intersect(l, r, all) => Node::Intersect(
            Box::new(eliminate_redundant_star_maps(*l, false)),
            Box::new(eliminate_redundant_star_maps(*r, false)),
            all,
        ),
        Node::Except(l, r, all) => Node::Except(
            Box::new(eliminate_redundant_star_maps(*l, false)),
            Box::new(eliminate_redundant_star_maps(*r, false)),
            all,
        ),
        Node::Alias(alias, preserve_bare, child) => Node::Alias(
            alias,
            preserve_bare,
            Box::new(eliminate_redundant_star_maps(*child, false)),
        ),
        leaf @ Node::DataSource(..) => leaf,
    }
}

/// Whether an aggregate argument is guaranteed not to fail during row evaluation.
fn is_total_named_arg(named: &Named) -> bool {
    match named {
        Named::Star | Named::StarExcept(_) => true,
        Named::Expression(expr, _) => is_error_free_expr(expr),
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
        Named::Star | Named::StarExcept(_) => None,
        Named::Expression(_, Some(alias)) => Some(alias.as_str()),
        Named::Expression(Expression::Variable(path), None) => match path.path_segments.last() {
            Some(PathSegment::AttrName(name)) => Some(name.as_str()),
            _ => None,
        },
        Named::Expression(_, None) => None,
    }
}

/// Whether a single error-free `HAVING` conjunct references at least one column and ONLY
/// plain single-segment group key output names present in `key_map`.
fn is_pushable_having_conjunct(conjunct: &Formula, key_map: &HashMap<String, PathExpr>) -> bool {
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
        Formula::Predicate(rel, l, r) => Formula::Predicate(
            rel,
            Box::new(rewrite_having_expr(*l, key_map)),
            Box::new(rewrite_having_expr(*r, key_map)),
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
        let agg_name = agg
            .name_opt
            .clone()
            .unwrap_or_else(|| format!("_{}", keys.len() + idx + 1));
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

/// Push error-free `HAVING` group-key conjuncts below `GroupBy` (and below its input `Map`)
/// when grouping has explicit keys and every aggregate is total (`groupAcc_filter_keyPred` in
/// `lean/Logq/GroupMerge.lean`).
///
/// Only runs when every conjunct in `HAVING` is error-free so group-level error precedence
/// (including `UNKNOWN AND error`) is preserved identically.
pub(crate) fn push_having_below_groupby(node: Node) -> Node {
    match node {
        Node::Filter(formula, child) => {
            let child = push_having_below_groupby(*child);
            match child {
                Node::GroupBy(keys, aggs, gb_child) => {
                    let conjuncts = extract_conjuncts(*formula);
                    let all_pure = conjuncts.iter().all(is_error_free_formula);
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
        Node::Map(named, child) => Node::Map(named, Box::new(push_having_below_groupby(*child))),
        Node::GroupBy(keys, aggs, child) => Node::GroupBy(keys, aggs, Box::new(push_having_below_groupby(*child))),
        Node::Limit(n, child) => Node::Limit(n, Box::new(push_having_below_groupby(*child))),
        Node::Offset(n, child) => Node::Offset(n, Box::new(push_having_below_groupby(*child))),
        Node::OrderBy(cols, ords, child) => Node::OrderBy(cols, ords, Box::new(push_having_below_groupby(*child))),
        Node::Distinct(child) => Node::Distinct(Box::new(push_having_below_groupby(*child))),
        Node::CrossJoin(l, r) => Node::CrossJoin(
            Box::new(push_having_below_groupby(*l)),
            Box::new(push_having_below_groupby(*r)),
        ),
        Node::LeftJoin(l, r, cond) => Node::LeftJoin(
            Box::new(push_having_below_groupby(*l)),
            Box::new(push_having_below_groupby(*r)),
            cond,
        ),
        Node::HashJoin {
            left,
            right,
            equi_keys,
            residual,
            join_type,
        } => Node::HashJoin {
            left: Box::new(push_having_below_groupby(*left)),
            right: Box::new(push_having_below_groupby(*right)),
            equi_keys,
            residual,
            join_type,
        },
        Node::Union(l, r) => Node::Union(
            Box::new(push_having_below_groupby(*l)),
            Box::new(push_having_below_groupby(*r)),
        ),
        Node::Intersect(l, r, all) => Node::Intersect(
            Box::new(push_having_below_groupby(*l)),
            Box::new(push_having_below_groupby(*r)),
            all,
        ),
        Node::Except(l, r, all) => Node::Except(
            Box::new(push_having_below_groupby(*l)),
            Box::new(push_having_below_groupby(*r)),
            all,
        ),
        Node::Alias(alias, preserve_bare, child) => {
            Node::Alias(alias, preserve_bare, Box::new(push_having_below_groupby(*child)))
        }
        leaf @ Node::DataSource(..) => leaf,
    }
}

/// Cap a `UNION ALL` branch at `bound` rows, recursing into nested `UNION ALL` chains and
/// tightening any existing `Limit` instead of double-wrapping.
fn bound_union_branch(branch: Node, bound: u32) -> Node {
    match branch {
        Node::Union(l, r) => Node::Union(
            Box::new(bound_union_branch(*l, bound)),
            Box::new(bound_union_branch(*r, bound)),
        ),
        Node::Limit(existing, inner) => Node::Limit(existing.min(bound), inner),
        other => Node::Limit(bound, Box::new(other)),
    }
}

/// Push a positive row bound (`k`, or `m + k` under `OFFSET m`) through strictly 1-to-1
/// wrappers (`Map`, `Alias`) into any underlying `Node::Union` (`UNION ALL`). Never crosses
/// `Distinct` (`UNION`), `Filter`, `GroupBy`, `OrderBy`, joins, `Intersect`, or `Except`.
fn push_bound_into_union_all(node: Node, bound: u32) -> Node {
    match node {
        Node::Union(l, r) => Node::Union(
            Box::new(bound_union_branch(*l, bound)),
            Box::new(bound_union_branch(*r, bound)),
        ),
        Node::Map(named, child) => Node::Map(named, Box::new(push_bound_into_union_all(*child, bound))),
        Node::Alias(alias, preserve_bare, child) => {
            Node::Alias(alias, preserve_bare, Box::new(push_bound_into_union_all(*child, bound)))
        }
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
        Node::Offset(m, child) => Node::Offset(m, Box::new(push_limit_into_union_all(*child))),
        Node::Filter(f, child) => Node::Filter(f, Box::new(push_limit_into_union_all(*child))),
        Node::Map(named, child) => Node::Map(named, Box::new(push_limit_into_union_all(*child))),
        Node::GroupBy(keys, aggs, child) => Node::GroupBy(keys, aggs, Box::new(push_limit_into_union_all(*child))),
        Node::OrderBy(cols, ords, child) => Node::OrderBy(cols, ords, Box::new(push_limit_into_union_all(*child))),
        Node::Distinct(child) => Node::Distinct(Box::new(push_limit_into_union_all(*child))),
        Node::CrossJoin(l, r) => Node::CrossJoin(
            Box::new(push_limit_into_union_all(*l)),
            Box::new(push_limit_into_union_all(*r)),
        ),
        Node::LeftJoin(l, r, cond) => Node::LeftJoin(
            Box::new(push_limit_into_union_all(*l)),
            Box::new(push_limit_into_union_all(*r)),
            cond,
        ),
        Node::HashJoin {
            left,
            right,
            equi_keys,
            residual,
            join_type,
        } => Node::HashJoin {
            left: Box::new(push_limit_into_union_all(*left)),
            right: Box::new(push_limit_into_union_all(*right)),
            equi_keys,
            residual,
            join_type,
        },
        Node::Union(l, r) => Node::Union(
            Box::new(push_limit_into_union_all(*l)),
            Box::new(push_limit_into_union_all(*r)),
        ),
        Node::Intersect(l, r, all) => Node::Intersect(
            Box::new(push_limit_into_union_all(*l)),
            Box::new(push_limit_into_union_all(*r)),
            all,
        ),
        Node::Except(l, r, all) => Node::Except(
            Box::new(push_limit_into_union_all(*l)),
            Box::new(push_limit_into_union_all(*r)),
            all,
        ),
        Node::Alias(alias, preserve_bare, child) => {
            Node::Alias(alias, preserve_bare, Box::new(push_limit_into_union_all(*child)))
        }
        leaf @ Node::DataSource(..) => leaf,
    }
}

/// Apply all semantics-preserving logical optimizations to a query plan.
pub(crate) fn optimize_plan(node: Node) -> Node {
    let node = eliminate_redundant_star_maps(node, false);
    let node = push_limit_into_union_all(node);
    let node = push_having_below_groupby(node);
    let node = push_filters_below_joins(node);
    let node = dedup_groupby_map_projections(node);
    rewrite_count_distinct(node)
}

#[cfg(test)]
#[path = "optimizer_tests.rs"]
mod tests;
