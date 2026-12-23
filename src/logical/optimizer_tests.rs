use super::*;
use crate::common::position::Position;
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
            allow_bare_alias: true,
        }],
    ))
}

#[test]
fn test_extract_conjuncts_single() {
    let f = Formula::Predicate(Relation::Equal, var("a"), int_const(1), Position::UNKNOWN);
    let conjuncts = extract_conjuncts(f);
    assert_eq!(conjuncts.len(), 1);
}

#[test]
fn test_extract_conjuncts_nested_and() {
    let a = Formula::Predicate(Relation::Equal, var("a"), int_const(1), Position::UNKNOWN);
    let b = Formula::Predicate(Relation::MoreThan, var("b"), int_const(2), Position::UNKNOWN);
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
    let expensive = Formula::Like(var("user_agent"), str_const("%bot%"), Position::UNKNOWN);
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
        Position::UNKNOWN,
    )));
    assert!(is_error_free_formula(&Formula::Predicate(
        Relation::NotEqual,
        scoped_var("b", "tier"),
        str_const("ok"),
        Position::UNKNOWN,
    )));
    assert!(is_error_free_formula(&Formula::IsMissing(scoped_var("b", "tier"))));
    assert!(is_error_free_formula(&Formula::In(
        scoped_var("a", "status"),
        vec![*int_const(500), *int_const(503)],
    )));
    // `NULLIF` compares like `=`, but what it compares can fail.
    let null_if = |value: Box<Expression>| Box::new(Expression::NullIf(value, str_const("-")));
    assert!(is_error_free_formula(&Formula::In(
        null_if(scoped_var("a", "code")),
        vec![*int_const(500), *str_const("500")],
    )));
    let cast = Expression::Cast(scoped_var("a", "s"), CastType::Int, Position::UNKNOWN);
    assert!(!is_error_free_formula(&Formula::IsNull(null_if(Box::new(cast)))));
    // Ordering comparisons, LIKE, and CAST can fail with TypeMismatch.
    assert!(!is_error_free_formula(&Formula::Predicate(
        Relation::MoreThan,
        scoped_var("a", "latency"),
        int_const(100),
        Position::UNKNOWN,
    )));
    assert!(!is_error_free_formula(&Formula::Like(
        scoped_var("a", "msg"),
        str_const("%err%"),
        Position::UNKNOWN,
    )));
    assert!(!is_error_free_formula(&Formula::Predicate(
        Relation::Equal,
        Box::new(Expression::Cast(scoped_var("a", "s"), CastType::Int, Position::UNKNOWN)),
        int_const(1),
        Position::UNKNOWN,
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
    let left_pred = Formula::Predicate(
        Relation::Equal,
        scoped_var("a", "status"),
        int_const(500),
        Position::UNKNOWN,
    );
    let right_pred = Formula::Predicate(
        Relation::Equal,
        scoped_var("b", "tier"),
        str_const("err"),
        Position::UNKNOWN,
    );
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
            Position::UNKNOWN,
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

#[test]
fn push_having_below_groupby_pushes_pure_key_predicates_for_total_aggregates() {
    let key_path = PathExpr::new(vec![PathSegment::AttrName("k".into())]);
    let map_node = Node::Map(
        vec![
            Named::Expression(*var("k"), Some("k".into())),
            Named::Expression(*var("x"), None),
        ],
        aliased_source("it"),
    );
    let gb = Node::GroupBy(
        vec![key_path.clone()],
        vec![
            NamedAggregate::new(Aggregate::Count(Named::Star), Some("c".into())),
            NamedAggregate::new(Aggregate::Min(Named::Expression(*var("x"), None)), Some("mn".into())),
        ],
        Box::new(map_node),
    );
    let key_pred = Formula::Predicate(Relation::Equal, var("k"), str_const("a"), Position::UNKNOWN);
    let agg_pred = Formula::Predicate(Relation::Equal, var("c"), int_const(2), Position::UNKNOWN);
    let having = Formula::InfixOperator(
        LogicInfixOp::And,
        Box::new(key_pred.clone()),
        Box::new(agg_pred.clone()),
    );

    let opt = push_having_below_groupby(Node::Filter(Box::new(having), Box::new(gb)));
    match opt {
        Node::Filter(stay, child) => {
            assert_eq!(*stay, agg_pred, "aggregate predicate must stay in HAVING");
            match *child {
                Node::GroupBy(_, _, gb_child) => match *gb_child {
                    Node::Map(_, map_src) => match *map_src {
                        Node::Filter(pushed, _) => {
                            assert_eq!(*pushed, key_pred, "key predicate must push below Map");
                        }
                        other => panic!("expected pushed Filter below Map, got {other:?}"),
                    },
                    other => panic!("expected Map under GroupBy, got {other:?}"),
                },
                other => panic!("expected GroupBy under remaining HAVING, got {other:?}"),
            }
        }
        other => panic!("expected remaining HAVING Filter over GroupBy, got {other:?}"),
    }
}

#[test]
fn push_having_below_groupby_eliminates_filter_and_merges_existing_where() {
    let key_path = PathExpr::new(vec![PathSegment::AttrName("k".into())]);
    let existing_where = Formula::Predicate(Relation::MoreThan, var("x"), int_const(0), Position::UNKNOWN);
    let map_node = Node::Map(
        vec![Named::Expression(*var("k"), Some("k".into()))],
        Box::new(Node::Filter(Box::new(existing_where.clone()), aliased_source("it"))),
    );
    let gb = Node::GroupBy(
        vec![key_path],
        vec![NamedAggregate::new(Aggregate::Count(Named::Star), Some("c".into()))],
        Box::new(map_node),
    );
    let key_pred = Formula::Predicate(Relation::Equal, var("k"), str_const("a"), Position::UNKNOWN);

    let opt = push_having_below_groupby(Node::Filter(Box::new(key_pred.clone()), Box::new(gb)));
    match opt {
        Node::GroupBy(_, _, gb_child) => match *gb_child {
            Node::Map(_, map_src) => match *map_src {
                Node::Filter(merged, _) => {
                    assert_eq!(
                        *merged,
                        Formula::InfixOperator(LogicInfixOp::And, Box::new(existing_where), Box::new(key_pred),),
                        "existing WHERE must stay on the LHS of AND to preserve error precedence"
                    );
                }
                other => panic!("expected merged Filter, got {other:?}"),
            },
            other => panic!("expected Map, got {other:?}"),
        },
        other => panic!("expected outer HAVING Filter to be eliminated, got {other:?}"),
    }
}

/// A status code beside a number is read through `NULLIF`, and filters its table as the text does.
#[test]
fn a_nullif_of_a_column_is_pushed_down_like_the_column() {
    let code = |alias: &str| Expression::NullIf(scoped_var(alias, "code"), str_const("-"));
    let is_404 = |value: Expression| Formula::In(Box::new(value), vec![*int_const(404), *str_const("404")]);
    let less = || {
        Formula::Predicate(
            Relation::LessThan,
            scoped_var("a", "k"),
            scoped_var("b", "k"),
            Position::UNKNOWN,
        )
    };
    let filter = |formula: Formula, node: Node| Node::Filter(Box::new(formula), Box::new(node));
    let cross = |left: Node, right: Node| Node::CrossJoin(Box::new(left), Box::new(right));
    let table = |alias: &str| *aliased_source(alias);
    let tables = || cross(table("a"), table("b"));

    assert_eq!(
        push_filters_below_joins(filter(is_404(code("b")), tables())),
        cross(table("a"), filter(is_404(code("b")), table("b")))
    );
    // Beside a condition that can fail, a row whose code is NULL still has to reach it.
    let both = || rebuild_conjunction(vec![is_404(code("a")), less()]);
    let or_null = Formula::InfixOperator(
        LogicInfixOp::Or,
        Box::new(is_404(code("a"))),
        Box::new(Formula::IsNull(Box::new(code("a")))),
    );
    assert_eq!(
        push_filters_below_joins(filter(both(), tables())),
        filter(both(), cross(filter(or_null, table("a")), table("b")))
    );
    // It reads both of its arguments.
    let across = is_404(Expression::NullIf(scoped_var("a", "code"), scoped_var("b", "code")));
    assert_eq!(
        push_filters_below_joins(filter(across.clone(), tables())),
        filter(across, tables())
    );

    // `HAVING` over a key reads the column that the key is.
    let key = PathExpr::new(vec![PathSegment::AttrName("k".into())]);
    let groups = |source: Node| {
        let count = NamedAggregate::new(Aggregate::Count(Named::Star), Some("c".into()));
        let columns = vec![Named::Expression(*var("code"), Some("k".into()))];
        Node::GroupBy(
            vec![key.clone()],
            vec![count],
            Box::new(Node::Map(columns, Box::new(source))),
        )
    };
    let of = |name: &str| is_404(Expression::NullIf(var(name), str_const("-")));
    assert_eq!(
        push_having_below_groupby(filter(of("k"), groups(table("it")))),
        groups(filter(of("code"), table("it")))
    );
    // `c` is the count, so this condition is not about a key.
    let across = is_404(Expression::NullIf(var("k"), var("c")));
    assert_eq!(
        push_having_below_groupby(filter(across.clone(), groups(table("it")))),
        filter(across, groups(table("it")))
    );
}

/// A comma join without an equality is an inner join without keys: a condition on one table filters
/// that table, not every pair of rows, under the same rules as for `HashJoin`.
#[test]
fn push_filters_below_cross_join_as_below_an_inner_join_without_keys() {
    let equal = |alias: &str, value: i64| {
        Formula::Predicate(
            Relation::Equal,
            scoped_var(alias, "v"),
            int_const(value),
            Position::UNKNOWN,
        )
    };
    let less = || {
        Formula::Predicate(
            Relation::LessThan,
            scoped_var("a", "k"),
            scoped_var("b", "k"),
            Position::UNKNOWN,
        )
    };
    let or_null = |formula: Formula, alias: &str| {
        let is_null = Formula::IsNull(scoped_var(alias, "v"));
        Formula::InfixOperator(LogicInfixOp::Or, Box::new(formula), Box::new(is_null))
    };
    let filter = |formula: Formula, node: Node| Node::Filter(Box::new(formula), Box::new(node));
    let cross = |left: Node, right: Node| Node::CrossJoin(Box::new(left), Box::new(right));
    let table = |alias: &str| *aliased_source(alias);
    let pushed =
        |conjuncts: Vec<Formula>, node: Node| push_filters_below_joins(filter(rebuild_conjunction(conjuncts), node));

    // Each side is filtered, and nothing is left to test on the pairs.
    assert_eq!(
        pushed(vec![equal("a", 1), equal("b", 2)], cross(table("a"), table("b"))),
        cross(filter(equal("a", 1), table("a")), filter(equal("b", 2), table("b")))
    );
    // `a.k < b.k` can fail on a pair that the equalities do not decide, so they stay above too.
    let all = || vec![equal("a", 1), equal("b", 2), less()];
    assert_eq!(
        pushed(all(), cross(table("a"), table("b"))),
        filter(
            rebuild_conjunction(all()),
            cross(
                filter(or_null(equal("a", 1), "a"), table("a")),
                filter(or_null(equal("b", 2), "b"), table("b"))
            )
        )
    );
    // A subquery is planned before the query around it, and its plan is optimized again.
    let once = pushed(all(), cross(cross(table("c"), table("a")), table("b")));
    assert_eq!(push_filters_below_joins(once.clone()), once);
    // Behind it, an equality must not hide its error. A name without a table can be of either side.
    let bare = Formula::Predicate(Relation::Equal, var("v"), int_const(1), Position::UNKNOWN);
    for conjuncts in [vec![less(), equal("a", 1)], vec![bare], vec![Formula::Constant(true)]] {
        let plan = filter(rebuild_conjunction(conjuncts), cross(table("a"), table("b")));
        assert_eq!(push_filters_below_joins(plan.clone()), plan);
    }
    // Two tables of one name cannot be told apart.
    let plan = filter(equal("a", 1), cross(table("a"), table("a")));
    assert_eq!(push_filters_below_joins(plan.clone()), plan);
    // Down a chain of three tables, and through a hash join above a cross join.
    assert_eq!(
        pushed(
            vec![equal("a", 1), equal("c", 3), equal("b", 2)],
            cross(cross(table("a"), table("b")), table("c"))
        ),
        cross(
            cross(filter(equal("a", 1), table("a")), filter(equal("b", 2), table("b"))),
            filter(equal("c", 3), table("c"))
        )
    );
    let hash = |left: Node| Node::HashJoin {
        left: Box::new(left),
        right: aliased_source("c"),
        equi_keys: vec![],
        residual: None,
        join_type: LogicalJoinType::Inner,
    };
    assert_eq!(
        pushed(vec![equal("b", 2)], hash(cross(table("a"), table("b")))),
        hash(cross(table("a"), filter(equal("b", 2), table("b"))))
    );
}

#[test]
fn push_having_below_groupby_composes_with_join_pushdown() {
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
    let join = Node::HashJoin {
        left: aliased_source("a"),
        right: aliased_source("b"),
        equi_keys: equi,
        residual: None,
        join_type: LogicalJoinType::Inner,
    };
    let map_node = Node::Map(
        vec![Named::Expression(*scoped_var("a", "k"), Some("k".into()))],
        Box::new(join),
    );
    let gb = Node::GroupBy(
        vec![PathExpr::new(vec![PathSegment::AttrName("k".into())])],
        vec![NamedAggregate::new(Aggregate::Count(Named::Star), Some("c".into()))],
        Box::new(map_node),
    );
    let having = Formula::Predicate(Relation::Equal, var("k"), str_const("ok"), Position::UNKNOWN);

    let opt = optimize_plan(Node::Filter(Box::new(having), Box::new(gb)), &Pushdowns::ALL_ON);
    match opt {
        Node::GroupBy(_, _, gb_child) => match *gb_child {
            Node::Map(_, map_src) => match *map_src {
                Node::HashJoin { left, right, .. } => {
                    assert!(
                        matches!(*left, Node::Filter(..)),
                        "rewritten a.k = 'ok' should push all the way into left join branch"
                    );
                    assert!(matches!(*right, Node::DataSource(..)));
                }
                other => panic!("expected HashJoin under Map, got {other:?}"),
            },
            other => panic!("expected Map under GroupBy, got {other:?}"),
        },
        other => panic!("expected GroupBy at top, got {other:?}"),
    }
}

#[test]
fn push_having_below_groupby_refuses_unsound_cases() {
    let key_path = PathExpr::new(vec![PathSegment::AttrName("k".into())]);
    let key_pred = Formula::Predicate(Relation::Equal, var("k"), str_const("a"), Position::UNKNOWN);

    // 1. Ungrouped aggregate (`keys = []`) must NOT push HAVING (`having_pushdown_ungrouped_unsound`).
    let ungrouped = Node::Filter(
        Box::new(Formula::Constant(false)),
        Box::new(Node::GroupBy(
            vec![],
            vec![NamedAggregate::new(Aggregate::Count(Named::Star), Some("c".into()))],
            Box::new(Node::Map(vec![], aliased_source("it"))),
        )),
    );
    assert!(matches!(push_having_below_groupby(ungrouped), Node::Filter(..)));

    // 2. Fallible aggregate `SUM(x)` must NOT push HAVING (`having_pushdown_sum_error_unsound`).
    let sum_gb = Node::Filter(
        Box::new(key_pred.clone()),
        Box::new(Node::GroupBy(
            vec![key_path.clone()],
            vec![NamedAggregate::new(
                Aggregate::Sum(Named::Expression(*var("x"), None)),
                Some("s".into()),
            )],
            Box::new(Node::Map(
                vec![
                    Named::Expression(*var("k"), Some("k".into())),
                    Named::Expression(*var("x"), None),
                ],
                aliased_source("it"),
            )),
        )),
    );
    assert!(matches!(push_having_below_groupby(sum_gb), Node::Filter(..)));

    // 3a. Genuinely fallible sibling (`k = 'a' AND m > 1` where `m = MIN(x)` may be non-numeric)
    //     must NOT push `k = 'a'` below GroupBy.
    let fallible_having = Node::Filter(
        Box::new(Formula::InfixOperator(
            LogicInfixOp::And,
            Box::new(key_pred.clone()),
            Box::new(Formula::Predicate(
                Relation::MoreThan,
                var("m"),
                int_const(1),
                Position::UNKNOWN,
            )),
        )),
        Box::new(Node::GroupBy(
            vec![key_path.clone()],
            vec![NamedAggregate::new(
                Aggregate::Min(Named::Expression(*var("x"), None)),
                Some("m".into()),
            )],
            Box::new(Node::Map(
                vec![
                    Named::Expression(*var("k"), Some("k".into())),
                    Named::Expression(*var("x"), None),
                ],
                aliased_source("it"),
            )),
        )),
    );
    match push_having_below_groupby(fallible_having) {
        Node::Filter(_, child) => match *child {
            Node::GroupBy(_, _, gb_child) => match *gb_child {
                Node::Map(_, map_src) => assert!(matches!(*map_src, Node::DataSource(..))),
                other => panic!("unexpected {other:?}"),
            },
            other => panic!("unexpected {other:?}"),
        },
        other => panic!("unexpected {other:?}"),
    }

    // 3b. Conversely, `k = 'a' AND c > 1` where `c = COUNT(*)` DOES push `k = 'a'` below GroupBy
    //     while leaving `c > 1` above (`finalize_count_isInt` + `compareRel_int_numeric_ok`).
    let count_having = Node::Filter(
        Box::new(Formula::InfixOperator(
            LogicInfixOp::And,
            Box::new(key_pred.clone()),
            Box::new(Formula::Predicate(
                Relation::MoreThan,
                var("c"),
                int_const(1),
                Position::UNKNOWN,
            )),
        )),
        Box::new(Node::GroupBy(
            vec![key_path.clone()],
            vec![NamedAggregate::new(Aggregate::Count(Named::Star), Some("c".into()))],
            Box::new(Node::Map(
                vec![Named::Expression(*var("k"), Some("k".into()))],
                aliased_source("it"),
            )),
        )),
    );
    match push_having_below_groupby(count_having) {
        Node::Filter(rem, child) => {
            assert_eq!(
                *rem,
                Formula::Predicate(Relation::MoreThan, var("c"), int_const(1), Position::UNKNOWN)
            );
            match *child {
                Node::GroupBy(_, _, gb_child) => match *gb_child {
                    Node::Map(_, map_src) => assert!(matches!(*map_src, Node::Filter(..))),
                    other => panic!("unexpected {other:?}"),
                },
                other => panic!("unexpected {other:?}"),
            }
        }
        other => panic!("unexpected {other:?}"),
    }

    // 4. Fallible Map expression (`CAST(x AS INT)`) must NOT push below Map.
    let fallible_map = Node::Filter(
        Box::new(key_pred.clone()),
        Box::new(Node::GroupBy(
            vec![key_path.clone()],
            vec![NamedAggregate::new(
                Aggregate::Count(Named::Expression(*var("x_int"), None)),
                Some("c".into()),
            )],
            Box::new(Node::Map(
                vec![
                    Named::Expression(*var("k"), Some("k".into())),
                    Named::Expression(
                        Expression::Cast(var("x"), CastType::Int, Position::UNKNOWN),
                        Some("x_int".into()),
                    ),
                ],
                aliased_source("it"),
            )),
        )),
    );
    assert!(matches!(push_having_below_groupby(fallible_map), Node::Filter(..)));

    // 5. Aggregate output shadowing group key name (`COUNT(*) AS k`) must NOT push.
    let shadowed = Node::Filter(
        Box::new(key_pred),
        Box::new(Node::GroupBy(
            vec![key_path],
            vec![NamedAggregate::new(Aggregate::Count(Named::Star), Some("k".into()))],
            Box::new(Node::Map(
                vec![Named::Expression(*var("k"), Some("k".into()))],
                aliased_source("it"),
            )),
        )),
    );
    assert!(matches!(push_having_below_groupby(shadowed), Node::Filter(..)));
}

#[test]
fn push_limit_into_union_all_pushes_limit_and_offset_and_refuses_distinct_or_filter() {
    use crate::common::types::SetOpAlignment;
    // 1. Direct `Limit(5, Union(a, b))` pushes `Limit(5)` into both branches.
    let direct = Node::Limit(
        5,
        Box::new(Node::Union(
            aliased_source("a"),
            aliased_source("b"),
            SetOpAlignment::ExactNames,
        )),
    );
    match push_limit_into_union_all(direct) {
        Node::Limit(5, child) => match *child {
            Node::Union(l, r, _) => {
                assert!(matches!(*l, Node::Limit(5, _)));
                assert!(matches!(*r, Node::Limit(5, _)));
            }
            other => panic!("expected Union, got {other:?}"),
        },
        other => panic!("expected Limit(5), got {other:?}"),
    }

    // 2. `Limit(5, Offset(3, Map(_, Union(Limit(2, a), Limit(10, b)))))`
    // pushes `bound = 8` through Map, keeping `min(2, 8) = 2` on left and tightening `10 -> 8` on right.
    let with_offset = Node::Limit(
        5,
        Box::new(Node::Offset(
            3,
            Box::new(Node::Map(
                vec![Named::Expression(*var("x"), Some("x".into()))],
                Box::new(Node::Union(
                    Box::new(Node::Limit(2, aliased_source("a"))),
                    Box::new(Node::Limit(10, aliased_source("b"))),
                    SetOpAlignment::ExactNames,
                )),
            )),
        )),
    );
    match push_limit_into_union_all(with_offset) {
        Node::Limit(5, off) => match *off {
            Node::Offset(3, map) => match *map {
                Node::Map(_, u) => match *u {
                    Node::Union(l, r, _) => {
                        assert!(matches!(*l, Node::Limit(2, _)));
                        assert!(matches!(*r, Node::Limit(8, _)));
                    }
                    other => panic!("expected Union, got {other:?}"),
                },
                other => panic!("expected Map, got {other:?}"),
            },
            other => panic!("expected Offset(3), got {other:?}"),
        },
        other => panic!("expected Limit(5), got {other:?}"),
    }

    // 3. `UNION` (distinct) = `Distinct(Union(a, b))` MUST NOT push LIMIT (`union_distinct_take_pushdown_unsound`).
    let union_distinct = Node::Limit(
        2,
        Box::new(Node::Distinct(Box::new(Node::Union(
            aliased_source("a"),
            aliased_source("b"),
            SetOpAlignment::ExactNames,
        )))),
    );
    match push_limit_into_union_all(union_distinct) {
        Node::Limit(2, d) => match *d {
            Node::Distinct(u) => match *u {
                Node::Union(l, r, _) => {
                    assert!(matches!(*l, Node::DataSource(..)));
                    assert!(matches!(*r, Node::DataSource(..)));
                }
                other => panic!("expected Union, got {other:?}"),
            },
            other => panic!("expected Distinct, got {other:?}"),
        },
        other => panic!("expected Limit(2), got {other:?}"),
    }

    // 4. `Filter` above `Union` MUST NOT push LIMIT past Filter.
    let filtered = Node::Limit(
        3,
        Box::new(Node::Filter(
            Box::new(Formula::Predicate(
                Relation::Equal,
                var("x"),
                int_const(1),
                Position::UNKNOWN,
            )),
            Box::new(Node::Union(
                aliased_source("a"),
                aliased_source("b"),
                SetOpAlignment::ExactNames,
            )),
        )),
    );
    match push_limit_into_union_all(filtered) {
        Node::Limit(3, f) => match *f {
            Node::Filter(_, u) => match *u {
                Node::Union(l, r, _) => {
                    assert!(matches!(*l, Node::DataSource(..)));
                    assert!(matches!(*r, Node::DataSource(..)));
                }
                other => panic!("expected Union, got {other:?}"),
            },
            other => panic!("expected Filter, got {other:?}"),
        },
        other => panic!("expected Limit(3), got {other:?}"),
    }

    // 5. `LIMIT 0` stays untouched without wrapping branches.
    let zero = Node::Limit(
        0,
        Box::new(Node::Union(
            aliased_source("a"),
            aliased_source("b"),
            SetOpAlignment::ExactNames,
        )),
    );
    match push_limit_into_union_all(zero) {
        Node::Limit(0, u) => match *u {
            Node::Union(l, r, _) => {
                assert!(matches!(*l, Node::DataSource(..)));
                assert!(matches!(*r, Node::DataSource(..)));
            }
            other => panic!("expected Union, got {other:?}"),
        },
        other => panic!("expected Limit(0), got {other:?}"),
    }

    // 6. `DynamicPositional` with `right_uniform: false` MUST NOT truncate the right branch
    //    (so `UniformProbe` observes the full right stream), while still bounding left and
    //    allowing pushdown when `right_uniform: true`.
    let dyn_right = Node::Limit(
        2,
        Box::new(Node::Union(
            aliased_source("a"),
            Box::new(Node::Limit(100, aliased_source("b"))),
            SetOpAlignment::DynamicPositional {
                left_uniform: true,
                right_uniform: false,
                static_left_targets: Some(vec!["a".into()]),
                static_left_slot_group: None,
            },
        )),
    );
    match push_limit_into_union_all(dyn_right) {
        Node::Limit(2, u) => match *u {
            Node::Union(l, r, _) => {
                assert!(matches!(*l, Node::Limit(2, _)));
                assert!(matches!(*r, Node::Limit(100, _)));
            }
            other => panic!("expected Union, got {other:?}"),
        },
        other => panic!("expected Limit(2), got {other:?}"),
    }

    let static_right = Node::Limit(
        2,
        Box::new(Node::Union(
            aliased_source("a"),
            aliased_source("b"),
            SetOpAlignment::DynamicPositional {
                left_uniform: false,
                right_uniform: true,
                static_left_targets: None,
                static_left_slot_group: None,
            },
        )),
    );
    match push_limit_into_union_all(static_right) {
        Node::Limit(2, u) => match *u {
            Node::Union(l, r, _) => {
                assert!(matches!(*l, Node::Limit(2, _)));
                assert!(matches!(*r, Node::Limit(2, _)));
            }
            other => panic!("expected Union, got {other:?}"),
        },
        other => panic!("expected Limit(2), got {other:?}"),
    }
}

#[test]
fn test_eliminate_redundant_star_maps_preserves_scope_boundary() {
    // 1. Unaliased DataSource (empty bindings) under Map([Star]) -> stripped under outer Map.
    let unscoped_ds = Box::new(Node::DataSource(
        crate::common::types::DataSource::File(std::path::PathBuf::from("t.jsonl"), "jsonl".into(), "t".into()),
        vec![],
    ));
    let plan = Node::Map(
        vec![Named::Expression(*var("a"), None)],
        Box::new(Node::Map(vec![Named::Star], unscoped_ds)),
    );
    match eliminate_redundant_star_maps(plan, false) {
        Node::Map(_, child) => assert!(
            matches!(*child, Node::DataSource(..)),
            "expected inner Map([Star]) over unscoped DataSource to be stripped, got {child:?}"
        ),
        other => panic!("expected outer Map, got {other:?}"),
    }

    // 2. Aliased DataSource (non-empty bindings, e.g. `WITH c AS (SELECT * FROM t AS x) SELECT x.a FROM c`)
    // MUST preserve inner Map([Star]) so alias `x` does not leak out of the CTE.
    let scoped_plan = Node::Map(
        vec![Named::Expression(*var("x"), None)],
        Box::new(Node::Map(vec![Named::Star], aliased_source("x"))),
    );
    match eliminate_redundant_star_maps(scoped_plan, false) {
        Node::Map(_, child) => assert!(
            matches!(*child, Node::Map(ref items, _) if items.len() == 1 && matches!(items[0], Named::Star)),
            "expected inner Map([Star]) over aliased DataSource to be preserved, got {child:?}"
        ),
        other => panic!("expected outer Map, got {other:?}"),
    }

    // 3. Stacked Map([Star]) over an already scope-stripping Map([Star]) collapses to one Map([Star]).
    let double_star = Node::Map(
        vec![Named::Expression(*var("x"), None)],
        Box::new(Node::Map(
            vec![Named::Star],
            Box::new(Node::Map(vec![Named::Star], aliased_source("x"))),
        )),
    );
    match eliminate_redundant_star_maps(double_star, false) {
        Node::Map(_, child) => match *child {
            Node::Map(items, inner) => {
                assert_eq!(items.len(), 1);
                assert!(matches!(items[0], Named::Star));
                assert!(matches!(*inner, Node::DataSource(..)));
            }
            other => panic!("expected single preserved Map([Star]), got {other:?}"),
        },
        other => panic!("expected outer Map, got {other:?}"),
    }
}

#[test]
fn test_push_having_below_groupby_does_not_push_is_missing() {
    use crate::logical::types::{Aggregate, LogicPrefixOp, NamedAggregate};
    let make_gb = |having: Formula| {
        let ds = Box::new(Node::DataSource(
            crate::common::types::DataSource::File(std::path::PathBuf::from("t.jsonl"), "jsonl".into(), "t".into()),
            vec![],
        ));
        let gb = Node::GroupBy(
            vec![PathExpr::new(vec![PathSegment::AttrName("k".into())])],
            vec![NamedAggregate::new(Aggregate::Count(Named::Star), Some("n".into()))],
            ds,
        );
        Node::Filter(Box::new(having), Box::new(gb))
    };

    // PartiQL §11.1.1: GROUP BY coerces MISSING group keys to NULL before HAVING, so
    // IS MISSING / IS NOT MISSING (or boolean combinations containing them) MUST stay above GroupBy.
    for blocked in [
        Formula::IsMissing(var("k")),
        Formula::IsNotMissing(var("k")),
        Formula::PrefixOperator(LogicPrefixOp::Not, Box::new(Formula::IsMissing(var("k")))),
        Formula::InfixOperator(
            LogicInfixOp::Or,
            Box::new(Formula::IsMissing(var("k"))),
            Box::new(Formula::IsNull(var("k"))),
        ),
    ] {
        let out = push_having_below_groupby(make_gb(blocked));
        match out {
            Node::Filter(_, child) => {
                assert!(
                    matches!(*child, Node::GroupBy(_, _, ref src) if matches!(src.as_ref(), Node::DataSource(..))),
                    "IS [NOT] MISSING predicate must not be pushed below GroupBy: {child:?}"
                );
            }
            other => panic!("expected HAVING Filter to remain above GroupBy, got {other:?}"),
        }
    }

    // IS NULL and IS NOT NULL treat NULL and MISSING identically (PartiQL §8), so pushing is sound.
    for allowed in [Formula::IsNull(var("k")), Formula::IsNotNull(var("k"))] {
        let out = push_having_below_groupby(make_gb(allowed));
        match out {
            Node::GroupBy(_, _, child) => {
                assert!(
                    matches!(*child, Node::Filter(..)),
                    "IS [NOT] NULL group-key predicate should push below GroupBy, got {child:?}"
                );
            }
            other => panic!("expected HAVING Filter to push below GroupBy, got {other:?}"),
        }
    }
}

#[test]
fn rebuild_conjunction_produces_balanced_tree_for_8000_conjuncts() {
    fn depth(f: &Formula) -> usize {
        match f {
            Formula::InfixOperator(_, l, r) => 1 + depth(l).max(depth(r)),
            _ => 1,
        }
    }
    let conjuncts: Vec<Formula> = (0..8_000)
        .map(|i| {
            Formula::Predicate(
                Relation::Equal,
                var("k"),
                Box::new(Expression::Constant(crate::common::types::Value::Int(i))),
                Position::UNKNOWN,
            )
        })
        .collect();
    let rebuilt = rebuild_conjunction(conjuncts);
    assert!(
        depth(&rebuilt) <= 15,
        "expected balanced tree depth <= 15 for 8000 conjuncts, got {}",
        depth(&rebuilt)
    );
    assert_eq!(extract_conjuncts(rebuilt).len(), 8_000);
}
