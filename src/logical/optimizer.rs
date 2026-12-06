//! Safe logical plan optimizations grounded in Lean 4 formal proofs:
//! - Error-free predicate pushdown across `HashJoin` (`Form.eval_and_swap_of_errorFree` in
//!   `lean/Logq/Formula.lean`, `join_push_left_filter_pure` in `lean/Logq/Join.lean`).
//! - Deduplication of identical pure column projections in `Map` nodes feeding `GroupBy`.
//! - Conjunct utilities (`extract_conjuncts`, `rebuild_conjunction`, `predicate_cost`).

use crate::logical::types::{Expression, Formula, LogicInfixOp, LogicalJoinType, Named, Node, Relation};
use crate::syntax::ast::{PathExpr, PathSegment};
use std::collections::HashSet;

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

        Formula::Like(_, _) | Formula::NotLike(_, _) => 50,

        Formula::In(_, _) | Formula::NotIn(_, _) => 40,
        Formula::InSubquery(_, _) | Formula::NotInSubquery(_, _) | Formula::Exists(_) => 80,

        Formula::PrefixOperator(_, inner) => predicate_cost(inner),

        Formula::InfixOperator(_, left, right) => predicate_cost(left).max(predicate_cost(right)),

        Formula::ExpressionPredicate(_) => 60,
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
        Formula::Predicate(_, l, r) | Formula::Like(l, r) | Formula::NotLike(l, r) => {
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

/// Apply all semantics-preserving logical optimizations to a query plan.
pub(crate) fn optimize_plan(node: Node) -> Node {
    let node = eliminate_redundant_star_maps(node, false);
    let node = push_filters_below_joins(node);
    dedup_groupby_map_projections(node)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::types::{Binding, DataSource, Value};
    use crate::logical::types::{Expression, Formula, LogicInfixOp, Relation};
    use crate::syntax::ast::{CastType, PathExpr, PathSegment};
    use std::path::PathBuf;

    fn var(name: &str) -> Box<Expression> {
        Box::new(Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(
            name.to_string(),
        )])))
    }

    fn scoped_var(alias: &str, col: &str) -> Box<Expression> {
        Box::new(Expression::Variable(PathExpr::new(vec![
            PathSegment::AttrName(alias.to_string()),
            PathSegment::AttrName(col.to_string()),
        ])))
    }

    fn int_const(v: i64) -> Box<Expression> {
        Box::new(Expression::Constant(Value::Int(v)))
    }

    fn str_const(v: &str) -> Box<Expression> {
        Box::new(Expression::Constant(Value::String(v.to_string().into())))
    }

    fn aliased_source(alias: &str) -> Box<Node> {
        Box::new(Node::DataSource(
            DataSource::File(PathBuf::from(format!("{alias}.jsonl")), "jsonl".into(), alias.into()),
            vec![Binding {
                path_expr: PathExpr::new(vec![]),
                name: alias.into(),
                idx_name: None,
                preserve_source: true,
            }],
        ))
    }

    #[test]
    fn test_extract_conjuncts_single() {
        let f = Formula::Predicate(Relation::Equal, var("a"), int_const(1));
        let conjuncts = extract_conjuncts(f);
        assert_eq!(conjuncts.len(), 1);
    }

    #[test]
    fn test_extract_conjuncts_nested_and() {
        let a = Formula::Predicate(Relation::Equal, var("a"), int_const(1));
        let b = Formula::Predicate(Relation::MoreThan, var("b"), int_const(2));
        let c = Formula::IsNull(var("c"));
        let and_bc = Formula::InfixOperator(LogicInfixOp::And, Box::new(b), Box::new(c));
        let and_abc = Formula::InfixOperator(LogicInfixOp::And, Box::new(a), Box::new(and_bc));
        let conjuncts = extract_conjuncts(and_abc);
        assert_eq!(conjuncts.len(), 3);
    }

    #[test]
    fn test_rebuild_conjunction() {
        let a = Formula::IsNull(var("a"));
        let b = Formula::IsNull(var("b"));
        let rebuilt = rebuild_conjunction(vec![a, b]);
        match rebuilt {
            Formula::InfixOperator(LogicInfixOp::And, _, _) => {}
            _ => panic!("expected And"),
        }
    }

    #[test]
    fn test_rebuild_conjunction_single() {
        let a = Formula::IsNull(var("a"));
        let rebuilt = rebuild_conjunction(vec![a]);
        match rebuilt {
            Formula::IsNull(_) => {}
            _ => panic!("expected single IsNull"),
        }
    }

    #[test]
    fn test_reorder_puts_isnull_before_predicate() {
        let expensive = Formula::Like(var("user_agent"), str_const("%bot%"));
        let cheap = Formula::IsNull(var("a"));
        let and_expr = Formula::InfixOperator(LogicInfixOp::And, Box::new(expensive), Box::new(cheap));
        let reordered = reorder_and_conjuncts(and_expr);
        let conjuncts = extract_conjuncts(reordered);
        // IsNull (cost 1) should come before Like (cost 50)
        assert!(matches!(&conjuncts[0], Formula::IsNull(_)));
    }

    #[test]
    fn error_free_classifier_accepts_pure_and_rejects_fallible_predicates() {
        assert!(is_error_free_formula(&Formula::Predicate(
            Relation::Equal,
            scoped_var("a", "status"),
            int_const(500),
        )));
        assert!(is_error_free_formula(&Formula::Predicate(
            Relation::NotEqual,
            scoped_var("b", "tier"),
            str_const("ok"),
        )));
        assert!(is_error_free_formula(&Formula::IsMissing(scoped_var("b", "tier"))));
        assert!(is_error_free_formula(&Formula::In(
            scoped_var("a", "status"),
            vec![*int_const(500), *int_const(503)],
        )));
        // Ordering comparisons, LIKE, and CAST can fail with TypeMismatch.
        assert!(!is_error_free_formula(&Formula::Predicate(
            Relation::MoreThan,
            scoped_var("a", "latency"),
            int_const(100),
        )));
        assert!(!is_error_free_formula(&Formula::Like(
            scoped_var("a", "msg"),
            str_const("%err%"),
        )));
        assert!(!is_error_free_formula(&Formula::Predicate(
            Relation::Equal,
            Box::new(Expression::Cast(scoped_var("a", "s"), CastType::Int)),
            int_const(1),
        )));
    }

    #[test]
    fn push_filters_below_inner_and_left_join_respects_join_type_and_purity() {
        let equi = vec![(
            PathExpr::new(vec![
                PathSegment::AttrName("a".into()),
                PathSegment::AttrName("id".into()),
            ]),
            PathExpr::new(vec![
                PathSegment::AttrName("b".into()),
                PathSegment::AttrName("id".into()),
            ]),
        )];
        let left_pred = Formula::Predicate(Relation::Equal, scoped_var("a", "status"), int_const(500));
        let right_pred = Formula::Predicate(Relation::Equal, scoped_var("b", "tier"), str_const("err"));
        let both = Formula::InfixOperator(
            LogicInfixOp::And,
            Box::new(left_pred.clone()),
            Box::new(right_pred.clone()),
        );

        // INNER JOIN: pushes left_pred to left AND right_pred to right.
        let inner = Node::Filter(
            Box::new(both.clone()),
            Box::new(Node::HashJoin {
                left: aliased_source("a"),
                right: aliased_source("b"),
                equi_keys: equi.clone(),
                residual: None,
                join_type: LogicalJoinType::Inner,
            }),
        );
        let opt_inner = push_filters_below_joins(inner);
        match opt_inner {
            Node::HashJoin { left, right, .. } => {
                assert!(matches!(*left, Node::Filter(..)), "left predicate should push down");
                assert!(
                    matches!(*right, Node::Filter(..)),
                    "right predicate should push down on INNER"
                );
            }
            other => panic!("expected pushed HashJoin, got {other:?}"),
        }

        // LEFT JOIN: pushes left_pred to left, keeps right_pred ABOVE the join.
        let left_join = Node::Filter(
            Box::new(both),
            Box::new(Node::HashJoin {
                left: aliased_source("a"),
                right: aliased_source("b"),
                equi_keys: equi.clone(),
                residual: None,
                join_type: LogicalJoinType::Left,
            }),
        );
        let opt_left = push_filters_below_joins(left_join);
        match opt_left {
            Node::Filter(top_formula, child) => {
                assert_eq!(*top_formula, right_pred, "right predicate must stay above LEFT JOIN");
                match *child {
                    Node::HashJoin { left, right, .. } => {
                        assert!(
                            matches!(*left, Node::Filter(..)),
                            "left predicate should push below LEFT JOIN"
                        );
                        assert!(
                            matches!(*right, Node::DataSource(..)),
                            "right side of LEFT JOIN must stay unfiltered"
                        );
                    }
                    other => panic!("expected HashJoin under Filter, got {other:?}"),
                }
            }
            other => panic!("expected Filter above LEFT JOIN, got {other:?}"),
        }

        // Fallible sibling conjunct blocks pushdown so error order is never altered.
        let fallible = Formula::InfixOperator(
            LogicInfixOp::And,
            Box::new(Formula::Predicate(
                Relation::MoreThan,
                scoped_var("a", "x"),
                int_const(5),
            )),
            Box::new(right_pred),
        );
        let unsafe_inner = Node::Filter(
            Box::new(fallible),
            Box::new(Node::HashJoin {
                left: aliased_source("a"),
                right: aliased_source("b"),
                equi_keys: equi,
                residual: None,
                join_type: LogicalJoinType::Inner,
            }),
        );
        assert!(matches!(push_filters_below_joins(unsafe_inner), Node::Filter(..)));
    }
}
