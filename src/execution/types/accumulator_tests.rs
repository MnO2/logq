use super::*;
use crate::common::position::Position;
use crate::common::types::Value;
use crate::syntax::ast::{PathExpr, PathSegment};
use ordered_float::OrderedFloat;

#[test]
fn test_value_less_than_ints() {
    assert!(value_less_than(&Value::Int(1), &Value::Int(2)));
    assert!(!value_less_than(&Value::Int(2), &Value::Int(1)));
    assert!(!value_less_than(&Value::Int(1), &Value::Int(1)));
}

#[test]
fn test_value_less_than_floats() {
    assert!(value_less_than(
        &Value::Float(OrderedFloat(1.0)),
        &Value::Float(OrderedFloat(2.0))
    ));
}

#[test]
fn test_value_less_than_strings() {
    assert!(value_less_than(
        &Value::String("a".to_string().into()),
        &Value::String("b".to_string().into())
    ));
}

#[test]
fn test_value_cmp_asc_desc() {
    let a = Value::Int(1);
    let b = Value::Int(2);
    assert_eq!(value_cmp(&a, &b, &Ordering::Asc), std::cmp::Ordering::Less);
    assert_eq!(value_cmp(&a, &b, &Ordering::Desc), std::cmp::Ordering::Greater);
}

#[test]
fn test_accumulator_state_new_count() {
    let state = AccumulatorState::new(&AccumulatorKind::Count);
    assert!(matches!(state, AccumulatorState::Count(0)));
}

#[test]
fn test_accumulator_state_new_count_star() {
    let state = AccumulatorState::new(&AccumulatorKind::CountStar);
    assert!(matches!(state, AccumulatorState::CountStar(0)));
}

#[test]
fn count_result_rejects_out_of_range_instead_of_wrapping() {
    for count in [(i64::MAX as u64) + 1, u64::MAX] {
        assert!(AccumulatorState::Count(count).finalize().is_err());
        assert!(AccumulatorState::CountStar(count).finalize().is_err());
    }
    let mut legacy = CountAggregate::new();
    legacy.counts.insert(None, -1);
    assert!(legacy.get_aggregated(&None).is_err());
    assert_eq!(
        AccumulatorState::CountStar(i64::MAX as u64).finalize().unwrap(),
        Value::Int(i64::MAX)
    );
}

#[test]
fn cardinality_estimates_use_the_same_checked_public_range() {
    assert_eq!(cardinality_value(0usize), Ok(Value::Int(0)));
    assert_eq!(cardinality_value(i64::MAX as u64), Ok(Value::Int(i64::MAX)));
    assert_eq!(
        cardinality_value((i64::MAX as u64) + 1),
        Err(AggregateError::CardinalityOverflow)
    );
    assert_eq!(cardinality_value(u64::MAX), Err(AggregateError::CardinalityOverflow));
    assert_eq!(cardinality_value(-1i64), Err(AggregateError::CardinalityOverflow));
    let error: StreamError = cardinality_value((i64::MAX as u64) + 1).unwrap_err().into();
    assert!(error.to_string().contains("Int64 range"));
}

#[test]
fn test_accumulator_state_new_sum() {
    let state = AccumulatorState::new(&AccumulatorKind::Sum);
    assert!(matches!(state, AccumulatorState::Sum(SumState::Empty)));
}

#[test]
fn test_accumulator_state_new_avg() {
    let state = AccumulatorState::new(&AccumulatorKind::Avg);
    match state {
        AccumulatorState::Avg { count, .. } => assert_eq!(count, 0),
        _ => panic!("expected Avg"),
    }
}

#[test]
fn test_accumulator_state_new_min_max() {
    let min = AccumulatorState::new(&AccumulatorKind::Min);
    let max = AccumulatorState::new(&AccumulatorKind::Max);
    assert!(matches!(min, AccumulatorState::Min(ExtremumState::Empty)));
    assert!(matches!(max, AccumulatorState::Max(ExtremumState::Empty)));
}

#[test]
fn test_accumulator_state_new_first_last() {
    let first = AccumulatorState::new(&AccumulatorKind::First);
    let last = AccumulatorState::new(&AccumulatorKind::Last);
    assert!(matches!(first, AccumulatorState::First(None)));
    assert!(matches!(last, AccumulatorState::Last(None)));
}

#[test]
fn test_accumulator_state_new_group_as() {
    let state = AccumulatorState::new(&AccumulatorKind::GroupAs);
    match state {
        AccumulatorState::GroupAs(v) => assert!(v.values.is_empty()),
        _ => panic!("expected GroupAs"),
    }
}

#[test]
fn test_count_accumulate_skips_null() {
    let mut state = AccumulatorState::new(&AccumulatorKind::Count);
    state.accumulate(&Value::Int(1)).unwrap();
    state.accumulate(&Value::Null).unwrap();
    state.accumulate(&Value::Int(2)).unwrap();
    assert!(matches!(state, AccumulatorState::Count(2)));
}

#[test]
fn test_count_accumulate_skips_missing() {
    let mut state = AccumulatorState::new(&AccumulatorKind::Count);
    state.accumulate(&Value::Int(1)).unwrap();
    state.accumulate(&Value::Missing).unwrap();
    assert!(matches!(state, AccumulatorState::Count(1)));
}

#[test]
fn test_count_star_accumulate_row() {
    let mut state = AccumulatorState::new(&AccumulatorKind::CountStar);
    state.accumulate_row().unwrap();
    state.accumulate_row().unwrap();
    state.accumulate_row().unwrap();
    assert!(matches!(state, AccumulatorState::CountStar(3)));
}

#[test]
fn test_sum_accumulates_exact_i128_and_checks_i64_finalization() {
    let mut state = AccumulatorState::new(&AccumulatorKind::Sum);
    let mut legacy = SumAggregate::new();
    for value in [i64::MAX, 1, -i64::MAX] {
        state.accumulate(&Value::Int(value)).unwrap();
        legacy.add_record(&None, &Value::Int(value)).unwrap();
    }
    assert_eq!(state.finalize().unwrap(), Value::Int(1));
    assert_eq!(legacy.get_aggregated(&None).unwrap(), Value::Int(1));

    let mut overflow = AccumulatorState::new(&AccumulatorKind::Sum);
    overflow.accumulate(&Value::Int(i64::MAX)).unwrap();
    overflow.accumulate(&Value::Int(1)).unwrap();
    assert_eq!(overflow.finalize(), Err(AggregateError::NumericOverflow));
}

#[test]
fn test_sum_accumulate() {
    let mut state = AccumulatorState::new(&AccumulatorKind::Sum);
    state.accumulate(&Value::Int(10)).unwrap();
    state.accumulate(&Value::Int(20)).unwrap();
    assert_eq!(state.finalize().unwrap(), Value::Int(30));
}

#[test]
fn test_sum_skips_missing() {
    let mut state = AccumulatorState::new(&AccumulatorKind::Sum);
    state.accumulate(&Value::Missing).unwrap();
    assert!(matches!(state, AccumulatorState::Sum(SumState::Empty)));
}

#[test]
fn test_avg_accumulate() {
    let mut state = AccumulatorState::new(&AccumulatorKind::Avg);
    state.accumulate(&Value::Int(10)).unwrap();
    state.accumulate(&Value::Int(20)).unwrap();
    match &state {
        AccumulatorState::Avg { sum, count } => {
            assert_eq!(sum.to_f64(), 30.0);
            assert_eq!(*count, 2);
        }
        _ => panic!("expected Avg"),
    }
}

#[test]
fn test_min_accumulate() {
    let mut state = AccumulatorState::new(&AccumulatorKind::Min);
    state.accumulate(&Value::Int(5)).unwrap();
    state.accumulate(&Value::Int(2)).unwrap();
    state.accumulate(&Value::Int(8)).unwrap();
    match &state {
        AccumulatorState::Min(ExtremumState::Single(Value::Int(2))) => {}
        _ => panic!("expected Min(Single(Int(2)))"),
    }
}

#[test]
fn test_max_accumulate() {
    let mut state = AccumulatorState::new(&AccumulatorKind::Max);
    state.accumulate(&Value::Int(5)).unwrap();
    state.accumulate(&Value::Int(8)).unwrap();
    state.accumulate(&Value::Int(2)).unwrap();
    match &state {
        AccumulatorState::Max(ExtremumState::Single(Value::Int(8))) => {}
        _ => panic!("expected Max(Single(Int(8)))"),
    }
}

#[test]
fn test_first_last_accumulate() {
    let mut first = AccumulatorState::new(&AccumulatorKind::First);
    let mut last = AccumulatorState::new(&AccumulatorKind::Last);
    for i in [1, 2, 3] {
        first.accumulate(&Value::Int(i)).unwrap();
        last.accumulate(&Value::Int(i)).unwrap();
    }
    assert!(matches!(first, AccumulatorState::First(Some(Value::Int(1)))));
    assert!(matches!(last, AccumulatorState::Last(Some(Value::Int(3)))));
}

#[test]
fn test_approx_count_distinct_skips_null() {
    let mut state = AccumulatorState::new(&AccumulatorKind::ApproxCountDistinct);
    state.accumulate(&Value::Int(1)).unwrap();
    state.accumulate(&Value::Null).unwrap();
    state.accumulate(&Value::Int(2)).unwrap();
    match &state {
        AccumulatorState::ApproxCountDistinct(hll) => {
            assert!(hll.count() >= 1);
        }
        _ => panic!("expected ApproxCountDistinct"),
    }
}

#[test]
fn test_group_as_accumulate() {
    let mut state = AccumulatorState::new(&AccumulatorKind::GroupAs);
    state.accumulate(&Value::Int(1)).unwrap();
    state.accumulate(&Value::Int(2)).unwrap();
    match &state {
        AccumulatorState::GroupAs(v) => assert_eq!(v.values.len(), 2),
        _ => panic!("expected GroupAs"),
    }
}

#[test]
fn test_finalize_count_zero() {
    let mut state = AccumulatorState::new(&AccumulatorKind::Count);
    assert_eq!(state.finalize().unwrap(), Value::Int(0));
}

#[test]
fn test_finalize_count_star_zero() {
    let mut state = AccumulatorState::new(&AccumulatorKind::CountStar);
    assert_eq!(state.finalize().unwrap(), Value::Int(0));
}

#[test]
fn test_finalize_sum_empty_is_null() {
    let mut state = AccumulatorState::new(&AccumulatorKind::Sum);
    assert_eq!(state.finalize().unwrap(), Value::Null);
}

#[test]
fn test_finalize_sum_with_values() {
    let mut state = AccumulatorState::new(&AccumulatorKind::Sum);
    state.accumulate(&Value::Int(10)).unwrap();
    state.accumulate(&Value::Int(20)).unwrap();
    assert_eq!(state.finalize().unwrap(), Value::Float(OrderedFloat(30.0)));
}

#[test]
fn test_finalize_avg_empty_is_null() {
    let mut state = AccumulatorState::new(&AccumulatorKind::Avg);
    assert_eq!(state.finalize().unwrap(), Value::Null);
}

#[test]
fn test_finalize_avg_with_values() {
    let mut state = AccumulatorState::new(&AccumulatorKind::Avg);
    state.accumulate(&Value::Int(10)).unwrap();
    state.accumulate(&Value::Int(20)).unwrap();
    assert_eq!(state.finalize().unwrap(), Value::Float(OrderedFloat(15.0)));
}

#[test]
fn test_finalize_min_max_empty_is_null() {
    let mut min = AccumulatorState::new(&AccumulatorKind::Min);
    let mut max = AccumulatorState::new(&AccumulatorKind::Max);
    assert_eq!(min.finalize().unwrap(), Value::Null);
    assert_eq!(max.finalize().unwrap(), Value::Null);
}

#[test]
fn test_finalize_first_last_empty_is_null() {
    let mut first = AccumulatorState::new(&AccumulatorKind::First);
    let mut last = AccumulatorState::new(&AccumulatorKind::Last);
    assert_eq!(first.finalize().unwrap(), Value::Null);
    assert_eq!(last.finalize().unwrap(), Value::Null);
}

#[test]
fn test_finalize_group_as_empty() {
    let mut state = AccumulatorState::new(&AccumulatorKind::GroupAs);
    assert_eq!(state.finalize().unwrap(), Value::Array(vec![]));
}

#[test]
fn test_finalize_approx_count_distinct_empty() {
    let mut state = AccumulatorState::new(&AccumulatorKind::ApproxCountDistinct);
    assert_eq!(state.finalize().unwrap(), Value::Int(0));
}

#[test]
fn test_finalize_percentile_disc_empty_is_null() {
    let mut state = AccumulatorState::new(&AccumulatorKind::PercentileDisc {
        percentile: OrderedFloat(0.5),
        ordering: Ordering::Asc,
    });
    assert_eq!(state.finalize().unwrap(), Value::Null);
}

#[test]
fn test_finalize_percentile_disc_with_values() {
    let mut state = AccumulatorState::new(&AccumulatorKind::PercentileDisc {
        percentile: OrderedFloat(0.5),
        ordering: Ordering::Asc,
    });
    for i in [3, 1, 4, 1, 5] {
        state.accumulate(&Value::Int(i)).unwrap();
    }
    let result = state.finalize().unwrap();
    // After sorting [1,1,3,4,5], idx = (5 * 0.5) as usize = 2, so values[2] = 3
    assert_eq!(result, Value::Int(3));
}

#[test]
fn test_finalize_min_max_with_values() {
    let mut min = AccumulatorState::new(&AccumulatorKind::Min);
    let mut max = AccumulatorState::new(&AccumulatorKind::Max);
    for i in [5, 2, 8] {
        min.accumulate(&Value::Int(i)).unwrap();
        max.accumulate(&Value::Int(i)).unwrap();
    }
    assert_eq!(min.finalize().unwrap(), Value::Int(2));
    assert_eq!(max.finalize().unwrap(), Value::Int(8));
}

#[test]
fn test_aggregate_def_from_count_star() {
    let na = NamedAggregate::new(
        Aggregate::Count(CountAggregate::new(), Named::Star),
        Some("cnt".to_string()),
    );
    let def = AggregateDef::from_named_aggregate(&na);
    assert!(matches!(def.kind, AccumulatorKind::CountStar));
    assert!(matches!(def.extraction, ExtractionStrategy::None));
    assert_eq!(def.name, Some("cnt".to_string()));
}

#[test]
fn test_aggregate_def_from_sum_expr() {
    let path = PathExpr::new(vec![PathSegment::AttrName("x".to_string())]);
    let na = NamedAggregate::new(
        Aggregate::Sum(
            SumAggregate::new(),
            Named::Expression(Expression::Variable(path), Some("x".to_string())),
        ),
        Some("total".to_string()),
    );
    let def = AggregateDef::from_named_aggregate(&na);
    assert!(matches!(def.kind, AccumulatorKind::Sum));
    assert!(matches!(def.extraction, ExtractionStrategy::Expression(_)));
    assert_eq!(def.name, Some("total".to_string()));
}

#[test]
fn test_aggregate_def_from_percentile_disc() {
    let na = NamedAggregate::new(
        Aggregate::PercentileDisc(
            PercentileDiscAggregate::new(OrderedFloat(0.5), Ordering::Asc),
            "x".to_string(),
        ),
        None,
    );
    let def = AggregateDef::from_named_aggregate(&na);
    assert!(matches!(def.kind, AccumulatorKind::PercentileDisc { .. }));
    assert!(matches!(def.extraction, ExtractionStrategy::ColumnLookup(_)));
}

#[test]
fn test_aggregate_def_from_group_as() {
    let na = NamedAggregate::new(
        Aggregate::GroupAs(
            GroupAsAggregate::new(),
            Named::Expression(Expression::Constant(Value::Null), None),
        ),
        Some("grp".to_string()),
    );
    let def = AggregateDef::from_named_aggregate(&na);
    assert!(matches!(def.kind, AccumulatorKind::GroupAs));
    assert!(matches!(def.extraction, ExtractionStrategy::RecordCapture));
}

#[test]
fn test_sum_skips_null() {
    let mut state = AccumulatorState::new(&AccumulatorKind::Sum);
    state.accumulate(&Value::Int(10)).unwrap();
    state.accumulate(&Value::Null).unwrap();
    state.accumulate(&Value::Int(20)).unwrap();
    assert_eq!(state.finalize().unwrap(), Value::Int(30));
}

#[test]
fn test_avg_skips_null() {
    let mut state = AccumulatorState::new(&AccumulatorKind::Avg);
    state.accumulate(&Value::Int(10)).unwrap();
    state.accumulate(&Value::Null).unwrap();
    state.accumulate(&Value::Int(20)).unwrap();
    // Average of 10 and 20 = 15 (null skipped)
    assert_eq!(state.finalize().unwrap(), Value::Float(OrderedFloat(15.0)));
}

#[test]
fn test_accumulator_merge_count() {
    let mut a = AccumulatorState::Count(5);
    let b = AccumulatorState::Count(3);
    a.merge(&b);
    assert_eq!(a.finalize().unwrap(), Value::Int(8));
}

#[test]
fn test_accumulator_merge_count_star() {
    let mut a = AccumulatorState::CountStar(10);
    let b = AccumulatorState::CountStar(7);
    a.merge(&b);
    assert_eq!(a.finalize().unwrap(), Value::Int(17));
}

#[test]
fn test_accumulator_merge_sum() {
    let mut a = AccumulatorState::Sum(SumState::FloatSingle(OrderedFloat(3.0f64)));
    let b = AccumulatorState::Sum(SumState::FloatSingle(OrderedFloat(7.0f64)));
    a.merge(&b);
    assert_eq!(a.finalize().unwrap(), Value::Float(OrderedFloat(10.0f64)));
}

#[test]
fn test_accumulator_merge_sum_none_left() {
    let mut a = AccumulatorState::Sum(SumState::Empty);
    let b = AccumulatorState::Sum(SumState::FloatSingle(OrderedFloat(5.0f64)));
    a.merge(&b);
    assert_eq!(a.finalize().unwrap(), Value::Float(OrderedFloat(5.0f64)));
}

#[test]
fn test_accumulator_merge_avg() {
    let mut a = AccumulatorState::Avg {
        sum: SumState::FloatSingle(OrderedFloat(10.0f64)),
        count: 2,
    };
    let b = AccumulatorState::Avg {
        sum: SumState::FloatSingle(OrderedFloat(20.0f64)),
        count: 3,
    };
    a.merge(&b);
    assert_eq!(a.finalize().unwrap(), Value::Float(OrderedFloat(6.0f64)));
}

#[test]
fn test_accumulator_merge_min() {
    let mut a = AccumulatorState::Min(ExtremumState::Single(Value::Int(5)));
    let b = AccumulatorState::Min(ExtremumState::Single(Value::Int(3)));
    a.merge(&b);
    assert_eq!(a.finalize().unwrap(), Value::Int(3));
}

#[test]
fn test_accumulator_merge_max() {
    let mut a = AccumulatorState::Max(ExtremumState::Single(Value::Int(5)));
    let b = AccumulatorState::Max(ExtremumState::Single(Value::Int(8)));
    a.merge(&b);
    assert_eq!(a.finalize().unwrap(), Value::Int(8));
}

#[test]
fn test_accumulator_merge_heterogeneous_min_max_and_size() {
    // Guard high-cardinality GROUP BY memory footprint.
    assert!(
        std::mem::size_of::<AccumulatorState>() <= 40,
        "AccumulatorState grew to {} bytes",
        std::mem::size_of::<AccumulatorState>()
    );
    // Exact Lean counterexample `minMerge_not_sequential`: [3] ++ ["s", 1] -> 1.
    let mut a = AccumulatorState::new(&AccumulatorKind::Min);
    a.accumulate(&Value::Int(3)).unwrap();
    let mut b = AccumulatorState::new(&AccumulatorKind::Min);
    b.accumulate(&Value::String("s".into())).unwrap();
    b.accumulate(&Value::Int(1)).unwrap();
    a.merge(&b);
    assert_eq!(a.finalize().unwrap(), Value::Int(1));

    // Reverse family order: ["z", 5] ++ [1, "a"] -> "a".
    let mut c = AccumulatorState::new(&AccumulatorKind::Min);
    c.accumulate(&Value::String("z".into())).unwrap();
    c.accumulate(&Value::Int(5)).unwrap();
    let mut d = AccumulatorState::new(&AccumulatorKind::Min);
    d.accumulate(&Value::Int(1)).unwrap();
    d.accumulate(&Value::String("a".into())).unwrap();
    c.merge(&d);
    assert_eq!(c.finalize().unwrap(), Value::String("a".into()));

    // Tie preservation across Int(1) vs Float(1.0): earlier chunk wins!
    let mut t1 = AccumulatorState::new(&AccumulatorKind::Min);
    t1.accumulate(&Value::Int(1)).unwrap();
    let mut t2 = AccumulatorState::new(&AccumulatorKind::Min);
    t2.accumulate(&Value::String("x".into())).unwrap();
    t2.accumulate(&Value::Float(OrderedFloat(1.0))).unwrap();
    t1.merge(&t2);
    assert_eq!(t1.finalize().unwrap(), Value::Int(1));

    // First with None left and Some right.
    let mut f1 = AccumulatorState::new(&AccumulatorKind::First);
    let f2 = AccumulatorState::First(Some(Value::Null));
    f1.merge(&f2);
    assert_eq!(f1.finalize().unwrap(), Value::Null);
}

#[test]
fn test_accumulator_merge_first() {
    let mut a = AccumulatorState::First(Some(Value::String("early".to_string().into())));
    let b = AccumulatorState::First(Some(Value::String("late".to_string().into())));
    a.merge(&b);
    assert_eq!(a.finalize().unwrap(), Value::String("early".to_string().into()));
}

#[test]
fn test_accumulator_merge_last() {
    let mut a = AccumulatorState::Last(Some(Value::String("early".to_string().into())));
    let b = AccumulatorState::Last(Some(Value::String("late".to_string().into())));
    a.merge(&b);
    assert_eq!(a.finalize().unwrap(), Value::String("late".to_string().into()));
}

#[test]
fn test_group_state_merge() {
    let defs = vec![
        AggregateDef {
            kind: AccumulatorKind::CountStar,
            extraction: ExtractionStrategy::None,
            name: Some("cnt".to_string()),
            position: Position::UNKNOWN,
        },
        AggregateDef {
            kind: AccumulatorKind::Sum,
            extraction: ExtractionStrategy::None,
            name: Some("total".to_string()),
            position: Position::UNKNOWN,
        },
    ];
    let mut gs_a = GroupState::new(&defs);
    gs_a.accumulators[0] = AccumulatorState::CountStar(3);
    gs_a.accumulators[1] = AccumulatorState::Sum(SumState::FloatSingle(OrderedFloat(10.0f64)));

    let mut gs_b = GroupState::new(&defs);
    gs_b.accumulators[0] = AccumulatorState::CountStar(2);
    gs_b.accumulators[1] = AccumulatorState::Sum(SumState::FloatSingle(OrderedFloat(5.0f64)));

    gs_a.merge(&gs_b);
    assert_eq!(gs_a.accumulators[0].finalize().unwrap(), Value::Int(5));
    assert_eq!(
        gs_a.accumulators[1].finalize().unwrap(),
        Value::Float(OrderedFloat(15.0f64))
    );
}

#[test]
fn test_fold_and_true_left() {
    let f = Formula::And(
        Box::new(Formula::Constant(true)),
        Box::new(Formula::Predicate(
            Relation::Equal,
            Box::new(Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(
                "x".to_string(),
            )]))),
            Box::new(Expression::Constant(Value::Int(1))),
            Position::UNKNOWN,
        )),
    );
    let folded = f.fold_constants();
    assert!(matches!(folded, Formula::Predicate(Relation::Equal, _, _, _)));
}

#[test]
fn test_fold_and_false() {
    let f = Formula::And(
        Box::new(Formula::Constant(false)),
        Box::new(Formula::Predicate(
            Relation::Equal,
            Box::new(Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(
                "x".to_string(),
            )]))),
            Box::new(Expression::Constant(Value::Int(1))),
            Position::UNKNOWN,
        )),
    );
    assert_eq!(f.fold_constants(), Formula::Constant(false));
}

#[test]
fn test_fold_or_true() {
    let f = Formula::Or(
        Box::new(Formula::Constant(true)),
        Box::new(Formula::Predicate(
            Relation::Equal,
            Box::new(Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(
                "x".to_string(),
            )]))),
            Box::new(Expression::Constant(Value::Int(1))),
            Position::UNKNOWN,
        )),
    );
    assert_eq!(f.fold_constants(), Formula::Constant(true));
}

#[test]
fn test_fold_preserves_left_errors_before_right_short_circuit_constant() {
    let fallible = Formula::Predicate(
        Relation::Equal,
        Box::new(Expression::Cast(
            Box::new(Expression::Constant(Value::String("bad".into()))),
            crate::syntax::ast::CastType::Int,
            Position::UNKNOWN,
        )),
        Box::new(Expression::Constant(Value::Int(1))),
        Position::UNKNOWN,
    );
    let and_false = Formula::And(Box::new(fallible.clone()), Box::new(Formula::Constant(false))).fold_constants();
    assert!(
        matches!(and_false, Formula::And(..)),
        "left AND FALSE must preserve fallible left evaluation, got {and_false:?}"
    );
    let or_true = Formula::Or(Box::new(fallible), Box::new(Formula::Constant(true))).fold_constants();
    assert!(
        matches!(or_true, Formula::Or(..)),
        "left OR TRUE must preserve fallible left evaluation, got {or_true:?}"
    );
}

#[test]
fn test_fold_not_constant() {
    assert_eq!(
        Formula::Not(Box::new(Formula::Constant(true))).fold_constants(),
        Formula::Constant(false),
    );
    assert_eq!(
        Formula::Not(Box::new(Formula::Constant(false))).fold_constants(),
        Formula::Constant(true),
    );
}

#[test]
fn test_fold_constant_comparison() {
    let f = Formula::Predicate(
        Relation::MoreThan,
        Box::new(Expression::Constant(Value::Int(10))),
        Box::new(Expression::Constant(Value::Int(5))),
        Position::UNKNOWN,
    );
    assert_eq!(f.fold_constants(), Formula::Constant(true));

    let f = Formula::Predicate(
        Relation::Equal,
        Box::new(Expression::Constant(Value::String("a".to_string().into()))),
        Box::new(Expression::Constant(Value::String("b".to_string().into()))),
        Position::UNKNOWN,
    );
    assert_eq!(f.fold_constants(), Formula::Constant(false));
}

/// `select_discrete_percentile` returns the element the stable sort puts at the percentile's
/// rank, for both directions, every rank, and ties between equal numbers of different spellings
/// (`1`, `1.0`), whose input order the stable sort keeps.
#[test]
fn percentile_selection_returns_the_stable_sort_element() {
    let pool = [
        Value::Int(1),
        Value::Float(OrderedFloat(1.0)),
        Value::Int(-3),
        Value::Float(OrderedFloat(-0.0)),
        Value::Int(0),
        Value::Float(OrderedFloat(2.5)),
        Value::String("b".into()),
        Value::String("a".into()),
        Value::Float(OrderedFloat(f64::NAN)),
        Value::Boolean(true),
    ];
    let mut state: u64 = 0x9e37_79b9_7f4a_7c15;
    let mut next = |bound: usize| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state % bound as u64) as usize
    };
    for round in 0..400 {
        let len = 1 + next(40);
        let values: Vec<Value> = (0..len).map(|_| pool[next(pool.len())].clone()).collect();
        for ordering in [
            crate::execution::types::Ordering::Asc,
            crate::execution::types::Ordering::Desc,
        ] {
            let mut sorted = values.clone();
            sorted.sort_by(|a, b| value_cmp(a, b, &ordering));
            for percentile in [0.0, 0.07, 0.25, 0.5, 0.9, 0.95, 1.0] {
                let rank = crate::execution::types::aggregate::discrete_percentile_index(len, percentile);
                let selected = select_discrete_percentile(&values, percentile, &ordering);
                assert_eq!(
                    format!("{selected:?}"),
                    format!("{:?}", sorted[rank]),
                    "round {round}, {ordering:?}, p {percentile}: {values:?}"
                );
            }
        }
    }
}

#[test]
fn distinct_key_set_arena_promotions_merge_and_spill_roundtrip() {
    use crate::execution::spill::{SpillBlockReader, SpillBlockWriter};

    assert!(
        std::mem::size_of::<AccumulatorState>() <= 40,
        "AccumulatorState grew to {} bytes",
        std::mem::size_of::<AccumulatorState>()
    );

    // String arena deduplication: empty string, UTF-8, duplicates, growth.
    let mut a = DistinctKeySet::new();
    let mut b = DistinctKeySet::new();
    for i in 0..2000usize {
        a.insert_str(&format!("k-{}", i % 1000));
        b.insert_str(&format!("k-{}", (i + 500) % 1000));
    }
    a.insert_str("");
    b.insert_str("");
    a.insert_str("β-utf8");
    b.insert_str("β-utf8");
    assert_eq!(a.len(), 1002);
    assert_eq!(b.len(), 1002);
    a.merge_from(b);
    assert_eq!(a.len(), 1002);

    // Spill round-trip preserves exact cardinality across Empty, Int, Str, Generic.
    let mut int_set = DistinctKeySet::new();
    for i in [-5i64, 0, 1, 1, i64::MAX, i64::MIN] {
        int_set.insert_i64(i);
    }
    int_set.insert_f64(-0.0);
    int_set.insert_f64(1.0);
    assert_eq!(int_set.len(), 5);

    let mut mixed_set = int_set.clone();
    mixed_set.insert_str("1");
    mixed_set.insert_f64(1.5);
    mixed_set.insert_f64(f64::NAN);
    mixed_set.insert_f64(-f64::NAN);
    assert_eq!(mixed_set.len(), 8);

    let sets = [DistinctKeySet::new(), int_set, a, mixed_set];
    let mut writer = SpillBlockWriter::create(&crate::execution::memory::MemoryTracker::default(), 4096).unwrap();
    for set in &sets {
        set.encode_spill(writer.buf());
    }
    let seg = writer.finish().unwrap().unwrap();
    let mut reader = SpillBlockReader::open(seg);
    for orig in &sets {
        let decoded = DistinctKeySet::decode_spill(&mut reader).unwrap();
        assert_eq!(decoded.len(), orig.len());
    }
    assert!(reader.is_exhausted());
}

#[test]
fn distinct_num_state_int_only_fast_path_and_float_promotion() {
    use crate::execution::spill::{SpillBlockReader, SpillBlockWriter};

    let mut a = DistinctNumState::new();
    let mut b = DistinctNumState::new();
    for i in [1i64, 2, 3, 2, -10] {
        a.insert_i64(i);
    }
    for i in [3i64, 4, 5, -10] {
        b.insert_i64(i);
    }
    a.merge_from(b);
    assert_eq!(a.finalize_sum().unwrap(), Value::Int(5));
    assert_eq!(a.finalize_avg().unwrap(), Value::Float(OrderedFloat(5.0 / 6.0)));

    // Promoting to mixed with integral float `1.0` does not double-count `1`.
    let mut m = a.clone();
    m.insert_f64(1.0);
    m.insert_f64(2.5);
    assert_eq!(m.finalize_sum().unwrap(), Value::Float(OrderedFloat(7.5)));

    // Spill round-trip for both int-only and mixed states.
    let mut writer = SpillBlockWriter::create(&crate::execution::memory::MemoryTracker::default(), 4096).unwrap();
    a.encode_spill(writer.buf());
    m.encode_spill(writer.buf());
    let seg = writer.finish().unwrap().unwrap();
    let mut reader = SpillBlockReader::open(seg);
    let dec_a = DistinctNumState::decode_spill(&mut reader).unwrap();
    let dec_m = DistinctNumState::decode_spill(&mut reader).unwrap();
    assert_eq!(dec_a.finalize_sum().unwrap(), a.finalize_sum().unwrap());
    assert_eq!(dec_a.finalize_avg().unwrap(), a.finalize_avg().unwrap());
    assert_eq!(dec_m.finalize_sum().unwrap(), m.finalize_sum().unwrap());
    assert_eq!(dec_m.finalize_avg().unwrap(), m.finalize_avg().unwrap());
    assert!(reader.is_exhausted());

    // Overflow check on Int64::MAX + 1.
    let mut ov = DistinctNumState::new();
    ov.insert_i64(i64::MAX);
    ov.insert_i64(1);
    assert_eq!(ov.finalize_sum(), Err(AggregateError::NumericOverflow));
}
