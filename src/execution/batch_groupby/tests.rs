use super::key_store::key_hashes;
use super::*;
use crate::common::types::Value;
use crate::execution::batch::{BatchSchema, BatchStream, ColumnBatch, ColumnType, TypedColumn};
use crate::execution::memory::estimate_batch;
use crate::execution::types::{Aggregate, CountAggregate, Named, NamedAggregate, StreamResult};
use crate::functions::FunctionRegistry;
use crate::simd::bitmap::Bitmap;
use crate::simd::padded_vec::PaddedVecBuilder;
use crate::simd::selection::SelectionVector;
use crate::syntax::ast::{PathExpr, PathSegment};
use linked_hash_map::LinkedHashMap;
use std::sync::Arc;

/// A single-batch test helper stream.
struct OneBatch {
    batch: Option<ColumnBatch>,
    schema: BatchSchema,
}

impl BatchStream for OneBatch {
    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        Ok(self.batch.take())
    }
    fn schema(&self) -> &BatchSchema {
        &self.schema
    }
    fn close(&self) {}
}

/// An empty test helper stream.
struct EmptyStream {
    schema: BatchSchema,
}

impl BatchStream for EmptyStream {
    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        Ok(None)
    }
    fn schema(&self) -> &BatchSchema {
        &self.schema
    }
    fn close(&self) {}
}

/// Build a Utf8 TypedColumn from a slice of string values.
fn build_utf8_column(values: &[&str]) -> TypedColumn {
    let n = values.len();
    let mut data_builder = PaddedVecBuilder::<u8>::new();
    let mut offsets_builder = PaddedVecBuilder::<u32>::with_capacity(n + 1);
    offsets_builder.push(0);
    for s in values {
        data_builder.extend_from_slice(s.as_bytes());
        offsets_builder.push(data_builder.len() as u32);
    }
    TypedColumn::Utf8 {
        data: data_builder.seal(),
        offsets: offsets_builder.seal(),
        null: Bitmap::all_set(n),
        missing: Bitmap::all_set(n),
    }
}

#[test]
fn test_batch_groupby_count_star() {
    // 4 rows: status = ["200", "200", "404", "200"]
    // Group by status, COUNT(*)
    // Expected: 2 groups, "200" -> 3, "404" -> 1
    let status_col = build_utf8_column(&["200", "200", "404", "200"]);
    let batch = ColumnBatch {
        columns: vec![status_col],
        names: vec!["status".to_string()],
        selection: SelectionVector::All,
        len: 4,
    };
    let schema = BatchSchema {
        names: vec!["status".to_string()],
        types: vec![ColumnType::Utf8],
    };
    let child = OneBatch {
        batch: Some(batch),
        schema,
    };

    let group_keys = vec![PathExpr::new(vec![PathSegment::AttrName("status".to_string())])];

    let count_agg = NamedAggregate::new(
        Aggregate::Count(CountAggregate::new(), Named::Star),
        Some("cnt".to_string()),
    );

    let registry = Arc::new(FunctionRegistry::new());
    let variables = LinkedHashMap::new();

    let mut op = BatchGroupByOperator::new(Box::new(child), group_keys, vec![count_agg], variables, registry);

    let result = op.next_batch().unwrap().unwrap();
    assert_eq!(result.len, 2, "should have 2 groups");
    assert_eq!(result.columns.len(), 2, "should have 2 columns (status, cnt)");

    // Collect the results into a map for order-independent checking
    let mut group_counts: std::collections::HashMap<String, i64> = std::collections::HashMap::new();
    for row in 0..result.len {
        let status_val = BatchToRowAdapter::extract_value(&result.columns[0], row);
        let count_val = BatchToRowAdapter::extract_value(&result.columns[1], row);
        let status_str = match status_val {
            Value::String(s) => s,
            other => panic!("expected String, got {:?}", other),
        };
        let count_int = match count_val {
            Value::Int(i) => i,
            other => panic!("expected Int, got {:?}", other),
        };
        group_counts.insert(status_str.to_string(), count_int);
    }

    assert_eq!(group_counts.get("200"), Some(&3));
    assert_eq!(group_counts.get("404"), Some(&1));

    // Second call should return None
    assert!(op.next_batch().unwrap().is_none());
}

#[test]
fn test_batch_groupby_empty_no_keys_returns_count_zero() {
    // Empty input stream, no group keys, COUNT(*)
    // Should return 1 row with COUNT = 0
    let schema = BatchSchema {
        names: vec![],
        types: vec![],
    };
    let child = EmptyStream { schema };

    let count_agg = NamedAggregate::new(
        Aggregate::Count(CountAggregate::new(), Named::Star),
        Some("cnt".to_string()),
    );

    let registry = Arc::new(FunctionRegistry::new());
    let variables = LinkedHashMap::new();

    let mut op = BatchGroupByOperator::new(
        Box::new(child),
        vec![], // no group keys
        vec![count_agg],
        variables,
        registry,
    );

    let result = op.next_batch().unwrap().unwrap();
    assert_eq!(result.len, 1, "should have 1 row for empty-input aggregate");
    assert_eq!(result.columns.len(), 1, "should have 1 column (cnt)");

    let count_val = BatchToRowAdapter::extract_value(&result.columns[0], 0);
    assert_eq!(count_val, Value::Int(0), "COUNT(*) on empty input should be 0");

    // Second call should return None
    assert!(op.next_batch().unwrap().is_none());
}

#[test]
fn test_batch_groupby_ungrouped_fast_count_star() {
    // Ungrouped COUNT(*) over Int64 data -- should use column-direct fast path
    use crate::simd::padded_vec::PaddedVec;
    let col = TypedColumn::Int64 {
        data: PaddedVec::from_vec(vec![10, 20, 30, 40]),
        null: Bitmap::all_set(4),
        missing: Bitmap::all_set(4),
    };
    let batch = ColumnBatch {
        columns: vec![col],
        names: vec!["x".to_string()],
        selection: SelectionVector::All,
        len: 4,
    };
    let schema = BatchSchema {
        names: vec!["x".to_string()],
        types: vec![ColumnType::Int64],
    };

    let count_agg = NamedAggregate::new(
        Aggregate::Count(crate::execution::types::CountAggregate::new(), Named::Star),
        Some("cnt".to_string()),
    );

    let registry = Arc::new(FunctionRegistry::new());
    let mut op = BatchGroupByOperator::new(
        Box::new(OneBatch {
            batch: Some(batch),
            schema,
        }),
        vec![],
        vec![count_agg],
        LinkedHashMap::new(),
        registry,
    );

    let result = op.next_batch().unwrap().unwrap();
    assert_eq!(result.len, 1);
    let count_val = BatchToRowAdapter::extract_value(&result.columns[0], 0);
    assert_eq!(count_val, Value::Int(4));
}

#[test]
fn test_batch_groupby_ungrouped_fast_sum() {
    use crate::execution::types::SumAggregate;
    use crate::simd::padded_vec::PaddedVec;

    let col = TypedColumn::Int64 {
        data: PaddedVec::from_vec(vec![10, 20, 30, 40]),
        null: Bitmap::all_set(4),
        missing: Bitmap::all_set(4),
    };
    let batch = ColumnBatch {
        columns: vec![col],
        names: vec!["x".to_string()],
        selection: SelectionVector::All,
        len: 4,
    };
    let schema = BatchSchema {
        names: vec!["x".to_string()],
        types: vec![ColumnType::Int64],
    };

    let sum_agg = NamedAggregate::new(
        Aggregate::Sum(
            SumAggregate::new(),
            Named::Expression(
                Expression::Variable(PathExpr::new(vec![crate::syntax::ast::PathSegment::AttrName(
                    "x".to_string(),
                )])),
                Some("x".to_string()),
            ),
        ),
        Some("total".to_string()),
    );

    let registry = Arc::new(FunctionRegistry::new());
    let mut op = BatchGroupByOperator::new(
        Box::new(OneBatch {
            batch: Some(batch),
            schema,
        }),
        vec![],
        vec![sum_agg],
        LinkedHashMap::new(),
        registry,
    );

    let result = op.next_batch().unwrap().unwrap();
    assert_eq!(result.len, 1);
    let sum_val = BatchToRowAdapter::extract_value(&result.columns[0], 0);
    assert_eq!(sum_val, Value::Int(100));
}

#[test]
fn test_batch_groupby_ungrouped_fast_with_selection() {
    use crate::simd::padded_vec::PaddedVec;

    // 4 rows, but only 2 active
    let col = TypedColumn::Int64 {
        data: PaddedVec::from_vec(vec![10, 20, 30, 40]),
        null: Bitmap::all_set(4),
        missing: Bitmap::all_set(4),
    };
    let mut sel = Bitmap::all_unset(4);
    sel.set(0);
    sel.set(2);
    let batch = ColumnBatch {
        columns: vec![col],
        names: vec!["x".to_string()],
        selection: SelectionVector::Bitmap(sel),
        len: 4,
    };
    let schema = BatchSchema {
        names: vec!["x".to_string()],
        types: vec![ColumnType::Int64],
    };

    let count_agg = NamedAggregate::new(
        Aggregate::Count(crate::execution::types::CountAggregate::new(), Named::Star),
        Some("cnt".to_string()),
    );

    let registry = Arc::new(FunctionRegistry::new());
    let mut op = BatchGroupByOperator::new(
        Box::new(OneBatch {
            batch: Some(batch),
            schema,
        }),
        vec![],
        vec![count_agg],
        LinkedHashMap::new(),
        registry,
    );

    let result = op.next_batch().unwrap().unwrap();
    assert_eq!(result.len, 1);
    let count_val = BatchToRowAdapter::extract_value(&result.columns[0], 0);
    assert_eq!(count_val, Value::Int(2));
}
struct ManyBatches {
    batches: std::collections::VecDeque<ColumnBatch>,
    schema: BatchSchema,
}
impl BatchStream for ManyBatches {
    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        Ok(self.batches.pop_front())
    }
    fn schema(&self) -> &BatchSchema {
        &self.schema
    }
    fn close(&self) {}
}
fn mixed(values: Vec<Value>) -> TypedColumn {
    let n = values.len();
    TypedColumn::Mixed {
        data: values,
        null: Bitmap::all_set(n),
        missing: Bitmap::all_set(n),
    }
}
fn batches(columns: Vec<TypedColumn>) -> Box<dyn BatchStream> {
    Box::new(ManyBatches {
        batches: columns
            .into_iter()
            .map(|column| ColumnBatch {
                len: match &column {
                    TypedColumn::Mixed { data, .. } => data.len(),
                    TypedColumn::Int64 { data, .. } => data.len(),
                    TypedColumn::Float64 { data, .. } => data.len(),
                    _ => unreachable!(),
                },
                names: vec!["x".into()],
                columns: vec![column],
                selection: SelectionVector::All,
            })
            .collect(),
        schema: BatchSchema {
            names: vec!["x".into()],
            types: vec![ColumnType::Mixed],
        },
    })
}
fn aggregate(kind: &str) -> NamedAggregate {
    use crate::execution::types::*;
    let named = Named::Expression(
        Expression::Variable(PathExpr::new(vec![PathSegment::AttrName("x".into())])),
        None,
    );
    let aggregate = match kind {
        "count" => Aggregate::Count(CountAggregate::new(), named),
        "star" => Aggregate::Count(CountAggregate::new(), Named::Star),
        "sum" => Aggregate::Sum(SumAggregate::new(), named),
        "avg" => Aggregate::Avg(AvgAggregate::new(), named),
        "min" => Aggregate::Min(MinAggregate::new(), named),
        "max" => Aggregate::Max(MaxAggregate::new(), named),
        _ => unreachable!(),
    };
    NamedAggregate::new(aggregate, Some(kind.into()))
}
fn operator(child: Box<dyn BatchStream>, grouped: bool, kinds: &[&str]) -> BatchGroupByOperator {
    BatchGroupByOperator::new(
        child,
        if grouped {
            vec![PathExpr::new(vec![PathSegment::AttrName("x".into())])]
        } else {
            vec![]
        },
        kinds.iter().map(|kind| aggregate(kind)).collect(),
        Variables::new(),
        Arc::new(FunctionRegistry::new()),
    )
}
#[test]
fn test_batch_groupby_typed_mixed_keys_are_identical() {
    use crate::simd::padded_vec::PaddedVec;
    let child = batches(vec![
        TypedColumn::Int64 {
            data: PaddedVec::from_vec(vec![1, 2]),
            null: Bitmap::all_set(2),
            missing: Bitmap::all_set(2),
        },
        mixed(vec![
            Value::Int(1),
            Value::Int(2),
            Value::String("1".into()),
            Value::Boolean(true),
        ]),
    ]);
    let result = operator(child, true, &["star"]).next_batch().unwrap().unwrap();
    assert_eq!(result.len, 4);
    for row in 0..2 {
        assert_eq!(BatchToRowAdapter::extract_value(&result.columns[1], row), Value::Int(2));
    }
}
#[test]
fn test_batch_groupby_mixed_null_missing_match_accumulator_policy() {
    let child = batches(vec![mixed(vec![
        Value::Null,
        Value::Missing,
        Value::Int(2),
        Value::Int(1),
    ])]);
    let result = operator(child, false, &["count", "sum", "avg", "min", "max"])
        .next_batch()
        .unwrap()
        .unwrap();
    let actual: Vec<_> = result
        .columns
        .iter()
        .map(|column| BatchToRowAdapter::extract_value(column, 0))
        .collect();
    assert_eq!(
        actual,
        vec![
            Value::Int(2),
            Value::Int(3),
            Value::Float(OrderedFloat(1.5)),
            Value::Int(1),
            Value::Int(2)
        ]
    );
}
#[test]
fn test_batch_groupby_invalid_numeric_values_are_errors() {
    for grouped in [false, true] {
        for kind in ["sum", "avg"] {
            let child = batches(vec![mixed(vec![Value::String("bad".into())])]);
            assert!(
                operator(child, grouped, &[kind]).next_batch().is_err(),
                "{kind} grouped={grouped}"
            );
        }
    }
}
#[test]
fn test_batch_groupby_inactive_nan_does_not_poison_sum() {
    use crate::simd::padded_vec::PaddedVec;
    let mut selected = Bitmap::all_unset(3);
    selected.set(0);
    let child = OneBatch {
        batch: Some(ColumnBatch {
            columns: vec![TypedColumn::Float64 {
                data: PaddedVec::from_vec(vec![2.0, f64::NAN, f64::INFINITY]),
                null: Bitmap::all_set(3),
                missing: Bitmap::all_set(3),
            }],
            names: vec!["x".into()],
            selection: SelectionVector::Bitmap(selected),
            len: 3,
        }),
        schema: BatchSchema {
            names: vec!["x".into()],
            types: vec![ColumnType::Float64],
        },
    };
    let result = operator(Box::new(child), false, &["sum", "avg"])
        .next_batch()
        .unwrap()
        .unwrap();
    for column in result.columns {
        assert_eq!(
            BatchToRowAdapter::extract_value(&column, 0),
            Value::Float(OrderedFloat(2.0))
        );
    }
}
#[test]
fn test_batch_groupby_partial_sum_keeps_precision_and_encounter_order() {
    let mut first = operator(
        batches(vec![mixed(vec![Value::Int(i64::MAX), Value::Int(1)])]),
        false,
        &["sum", "avg", "count", "star"],
    )
    .consume_partial()
    .unwrap();
    let second = operator(
        batches(vec![mixed(vec![Value::Int(-i64::MAX)])]),
        false,
        &["sum", "avg", "count", "star"],
    )
    .consume_partial()
    .unwrap();
    first.merge(second).unwrap();
    let (result, _) = first.finish().unwrap();
    assert_eq!(BatchToRowAdapter::extract_value(&result.columns[0], 0), Value::Int(1));
    assert_eq!(BatchToRowAdapter::extract_value(&result.columns[2], 0), Value::Int(3));
    assert_eq!(BatchToRowAdapter::extract_value(&result.columns[3], 0), Value::Int(3));
    let mut first = operator(
        batches(vec![mixed(vec![Value::Int(3), Value::Int(1)])]),
        true,
        &["star"],
    )
    .consume_partial()
    .unwrap();
    first
        .merge(
            operator(
                batches(vec![mixed(vec![Value::Int(2), Value::Int(1), Value::Int(4)])]),
                true,
                &["star"],
            )
            .consume_partial()
            .unwrap(),
        )
        .unwrap();
    let (result, _) = first.finish().unwrap();
    let actual: Vec<_> = (0..result.len)
        .map(|row| {
            (
                BatchToRowAdapter::extract_value(&result.columns[0], row),
                BatchToRowAdapter::extract_value(&result.columns[1], row),
            )
        })
        .collect();
    assert_eq!(
        actual,
        vec![
            (Value::Int(3), Value::Int(1)),
            (Value::Int(1), Value::Int(2)),
            (Value::Int(2), Value::Int(1)),
            (Value::Int(4), Value::Int(1))
        ]
    );
}
#[test]
fn test_batch_groupby_memory_charges_groups_results_and_releases_errors() {
    use crate::execution::types::StreamError;
    let memory = MemoryTracker::new(Some(1200));
    let mut op = operator(batches(vec![mixed((0..50).map(Value::Int).collect())]), true, &["star"])
        .with_memory_tracker(memory.clone());
    assert!(matches!(op.next_batch(), Err(StreamError::MemoryBudgetExceeded)));
    assert_eq!(memory.used(), 0);
    drop(op);
    assert_eq!(memory.used(), 0);

    let memory = MemoryTracker::new(Some(1_000_000));
    let mut first = operator(batches(vec![mixed(vec![Value::Int(1)])]), true, &["sum"])
        .with_memory_tracker(memory.clone())
        .consume_partial()
        .unwrap();
    let second = operator(batches(vec![mixed(vec![Value::Int(1), Value::Int(2)])]), true, &["sum"])
        .with_memory_tracker(memory.clone())
        .consume_partial()
        .unwrap();
    assert!(memory.used() > 0);
    first.merge(second).unwrap();
    let (batch, reservation) = first.finish().unwrap();
    assert_eq!(memory.used(), estimate_batch(&batch));
    assert!(memory.used() > 0);
    drop(reservation);
    assert_eq!(memory.used(), 0);
}
#[test]
fn test_batch_groupby_fallback_expression_enforces_memory_limit() {
    use crate::execution::types::{CountAggregate, StreamError};
    let named = NamedAggregate::new(
        Aggregate::Count(
            CountAggregate::new(),
            Named::Expression(Expression::Constant(Value::Int(1)), None),
        ),
        Some("n".into()),
    );
    let memory = MemoryTracker::new(Some(1200));
    let mut op = BatchGroupByOperator::new(
        batches(vec![mixed((0..50).map(Value::Int).collect())]),
        vec![PathExpr::new(vec![PathSegment::AttrName("x".into())])],
        vec![named],
        Variables::new(),
        Arc::new(FunctionRegistry::new()),
    )
    .with_memory_tracker(memory.clone());
    assert!(matches!(op.next_batch(), Err(StreamError::MemoryBudgetExceeded)));
    assert_eq!(memory.used(), 0);
}
#[test]
fn test_batch_groupby_canonical_keys_match_value_equality() {
    let instant = chrono::DateTime::parse_from_rfc3339("2024-01-01T00:00:00.123456789Z").unwrap();
    let later_offset = chrono::DateTime::parse_from_rfc3339("2024-01-01T02:00:00.123456789+02:00").unwrap();
    let values = vec![
        Value::Int(1),
        Value::Float(OrderedFloat(1.0)),
        Value::Boolean(true),
        Value::String("1".into()),
        Value::Null,
        Value::Missing,
        Value::Float(OrderedFloat(0.0)),
        Value::Float(OrderedFloat(-0.0)),
        Value::Float(OrderedFloat(f64::NAN)),
        Value::Float(OrderedFloat(f64::from_bits(0x7ff8_0000_0000_0001))),
        Value::DateTime(instant),
        Value::DateTime(later_offset),
        Value::Array(vec![Value::String("ab".into()), Value::String("c".into())]),
        Value::Array(vec![Value::String("a".into()), Value::String("bc".into())]),
    ];
    for left in &values {
        for right in &values {
            let mut a = Vec::new();
            let mut b = Vec::new();
            encode_value(left, &mut a);
            encode_value(right, &mut b);
            assert_eq!(
                a == b,
                coerce_missing_to_null(left.clone()) == coerce_missing_to_null(right.clone()),
                "{left:?} / {right:?}"
            );
        }
    }
}
#[test]
fn test_batch_groupby_parallel_supports_family_partitioned_extrema_and_first_last() {
    assert!(BatchGroupByOperator::supports_parallel(
        &[],
        &[
            aggregate("count"),
            aggregate("sum"),
            aggregate("avg"),
            aggregate("min"),
            aggregate("max"),
        ]
    ));
}
#[test]
fn test_batch_groupby_dictionary_utf8_and_mixed_keys_share_groups() {
    use crate::simd::padded_vec::PaddedVec;
    let string = "longer-than-inline-string";
    let dict = TypedColumn::DictUtf8 {
        dict_data: PaddedVec::from_vec(string.as_bytes().to_vec()),
        dict_offsets: PaddedVec::from_vec(vec![0, string.len() as u32]),
        codes: PaddedVec::from_vec(vec![0]),
        null: Bitmap::all_set(1),
        missing: Bitmap::all_set(1),
    };
    let columns = vec![
        dict,
        build_utf8_column(&[string]),
        mixed(vec![Value::String(string.into())]),
    ];
    let child = ManyBatches {
        batches: columns
            .into_iter()
            .map(|column| ColumnBatch {
                columns: vec![column],
                names: vec!["x".into()],
                selection: SelectionVector::All,
                len: 1,
            })
            .collect(),
        schema: BatchSchema {
            names: vec!["x".into()],
            types: vec![ColumnType::Mixed],
        },
    };
    let result = operator(Box::new(child), true, &["star"])
        .next_batch()
        .unwrap()
        .unwrap();
    assert_eq!(result.len, 1);
    assert_eq!(BatchToRowAdapter::extract_value(&result.columns[1], 0), Value::Int(3));
}
#[test]
fn test_batch_groupby_nested_expressions_and_scoped_aggregate_values() {
    let mut object = Variables::new();
    object.insert("n".into(), Value::Int(7));
    let nested = PathExpr::new(vec![
        PathSegment::AttrName("x".into()),
        PathSegment::AttrName("n".into()),
    ]);
    let sum = NamedAggregate::new(
        Aggregate::Sum(
            crate::execution::types::SumAggregate::new(),
            Named::Expression(Expression::Variable(nested.clone()), None),
        ),
        Some("s".into()),
    );
    let mut op = BatchGroupByOperator::new(
        batches(vec![mixed(vec![
            Value::Object(Box::new(object.clone())),
            Value::Object(Box::new(object)),
        ])]),
        vec![nested],
        vec![sum],
        Variables::new(),
        Arc::new(FunctionRegistry::new()),
    );
    let result = op.next_batch().unwrap().unwrap();
    assert_eq!(result.len, 1);
    assert_eq!(BatchToRowAdapter::extract_value(&result.columns[0], 0), Value::Int(7));
    assert_eq!(BatchToRowAdapter::extract_value(&result.columns[1], 0), Value::Int(14));

    let mut scope = Variables::new();
    scope.insert("x".into(), Value::Int(5));
    let empty_columns = OneBatch {
        batch: Some(ColumnBatch {
            columns: vec![],
            names: vec![],
            selection: SelectionVector::All,
            len: 3,
        }),
        schema: BatchSchema {
            names: vec![],
            types: vec![],
        },
    };
    let mut op = BatchGroupByOperator::new(
        Box::new(empty_columns),
        vec![],
        vec![aggregate("sum")],
        scope,
        Arc::new(FunctionRegistry::new()),
    );
    let result = op.next_batch().unwrap().unwrap();
    assert_eq!(BatchToRowAdapter::extract_value(&result.columns[0], 0), Value::Int(15));
}
#[test]
fn test_batch_groupby_group_as_growth_is_budgeted_and_released() {
    let memory = MemoryTracker::new(Some(2048));
    let group_as = NamedAggregate::new(
        Aggregate::GroupAs(crate::execution::types::GroupAsAggregate::new(), Named::Star),
        Some("rows".into()),
    );
    let mut op = BatchGroupByOperator::new(
        batches(vec![mixed(
            (0..100).map(|_| Value::String("x".repeat(500).into())).collect(),
        )]),
        vec![],
        vec![group_as],
        Variables::new(),
        Arc::new(FunctionRegistry::new()),
    )
    .with_memory_tracker(memory.clone());
    assert!(matches!(
        op.next_batch(),
        Err(crate::execution::types::StreamError::MemoryBudgetExceeded)
    ));
    assert_eq!(memory.used(), 0);
}
#[test]
fn test_batch_groupby_hashes_each_row_once_and_merges_with_stored_hashes() {
    let ints = |range: std::ops::Range<i64>| batches(vec![mixed(range.map(Value::Int).collect())]);
    let before = key_hashes();
    let mut first = operator(ints(0..1000), true, &["star"]).consume_partial().unwrap();
    let second = operator(ints(500..2000), true, &["star"]).consume_partial().unwrap();
    assert_eq!(key_hashes() - before, 2500, "grouping hashes each row's key once");
    first.merge(second).unwrap();
    let (batch, _) = first.finish().unwrap();
    assert_eq!(batch.len, 2000);
    assert_eq!(key_hashes() - before, 2500, "merging and finishing hash no key again");
}
#[test]
fn test_batch_groupby_accumulator_slots_hold_no_rare_large_state_inline() {
    // Every group has one slot per aggregate, so the largest inline state sets the size of
    // every slot. A t-digest is boxed; the next largest states hold one Value.
    assert!(
        size_of::<AccumulatorState>() <= size_of::<Option<Value>>() + 8,
        "{} bytes",
        size_of::<AccumulatorState>()
    );
}
#[test]
fn test_batch_groupby_decoding_reproduces_exactly_the_exact_keys() {
    let leap = chrono::NaiveDate::from_ymd_opt(2016, 12, 31)
        .unwrap()
        .and_hms_nano_opt(23, 59, 59, 1_500_000_000)
        .unwrap()
        .and_utc()
        .fixed_offset();
    let mut values = key_pool();
    values.extend([
        Value::Int(i64::MIN),
        Value::Int(i64::MAX),
        Value::Float(OrderedFloat(f64::INFINITY)),
        Value::Float(OrderedFloat(f64::NEG_INFINITY)),
        Value::Float(OrderedFloat(f64::from_bits(1))),
        Value::Float(OrderedFloat(-1.5)),
        Value::Float(OrderedFloat(f64::from_bits(0xfff8_0000_0000_0000))),
        Value::Boolean(false),
        Value::String("".into()),
        Value::String("ünïcødé ✓".into()),
        Value::DateTime(chrono::DateTime::parse_from_rfc3339("1969-12-31T23:59:59.999999999Z").unwrap()),
        Value::DateTime(leap),
    ]);
    // One multi-column key holding every exact value (preserving Missing via exact_keys)
    // decodes back to the same values.
    let (exact, inexact): (Vec<_>, Vec<_>) = values.into_iter().partition(|v| value_is_exact(v, false));
    assert!(value_is_exact(&Value::Missing, true));
    assert!(!value_is_exact(&Value::Missing, false));
    let mut bytes = Vec::new();
    for value in &exact {
        encode_value(value, &mut bytes);
    }
    let mut cursor = bytes.as_slice();
    for value in &exact {
        let decoded = decode_value(&mut cursor).unwrap();
        assert!(same_representation(&decoded, value), "{decoded:?} != {value:?}");
    }
    assert!(cursor.is_empty());
    // The canonical key of every other value does not reproduce it.
    for value in &inexact {
        let mut bytes = Vec::new();
        encode_value(value, &mut bytes);
        let decoded = decode_value(&mut bytes.as_slice());
        assert!(
            decoded.is_none_or(|decoded| !same_representation(&decoded, value)),
            "{value:?} could be decoded"
        );
    }
}
#[test]
fn test_batch_groupby_keeps_each_key_once_and_first_values_only_where_needed() {
    let one = Value::Int(1);
    let keys = [
        Value::Int(1),
        Value::String("a".into()),
        Value::Float(OrderedFloat(1.5)),
        Value::Float(OrderedFloat(-0.0)),
        Value::Float(OrderedFloat(0.0)),
        Value::Array(vec![Value::Int(1)]),
        Value::Int(1),
    ];
    let rows: Vec<_> = keys.iter().map(|key| (key.clone(), one.clone())).collect();
    let state = keyed_operator(&rows, true).consume_partial().unwrap();
    assert_eq!(state.len(), 5);
    let kept: Vec<_> = state.exact_keys.iter().map(|(group, _)| *group).collect();
    assert_eq!(kept, vec![3, 4], "only -0.0 and the array need their first values");
    let (batch, _) = state.finish().unwrap();
    assert_rows(
        Some(&batch),
        &[
            vec![
                Value::Int(1),
                Value::Int(2),
                Value::Int(2),
                Value::Int(2),
                Value::Float(OrderedFloat(1.0)),
            ],
            vec![
                Value::String("a".into()),
                Value::Int(1),
                Value::Int(1),
                Value::Int(1),
                Value::Float(OrderedFloat(1.0)),
            ],
            vec![
                Value::Float(OrderedFloat(1.5)),
                Value::Int(1),
                Value::Int(1),
                Value::Int(1),
                Value::Float(OrderedFloat(1.0)),
            ],
            vec![
                Value::Float(OrderedFloat(-0.0)),
                Value::Int(2),
                Value::Int(2),
                Value::Int(2),
                Value::Float(OrderedFloat(1.0)),
            ],
            vec![
                Value::Array(vec![Value::Int(1)]),
                Value::Int(1),
                Value::Int(1),
                Value::Int(1),
                Value::Float(OrderedFloat(1.0)),
            ],
        ],
        "flat state",
    );
}
#[test]
fn test_batch_groupby_typed_column_keys_keep_first_row_values() {
    use crate::simd::padded_vec::PaddedVec;
    let floats = [-0.0, 0.0, f64::from_bits(0x7ff8_0000_0000_0001), f64::NAN, 2.5];
    let float_column = TypedColumn::Float64 {
        data: PaddedVec::from_vec(floats.to_vec()),
        null: Bitmap::all_set(floats.len()),
        missing: Bitmap::all_set(floats.len()),
    };
    let bytes: [&[u8]; 3] = [b"a\xff", b"a\xfe", b"plain"];
    let mut data = Vec::new();
    let mut offsets = vec![0u32];
    for value in bytes {
        data.extend_from_slice(value);
        offsets.push(data.len() as u32);
    }
    let utf8_column = TypedColumn::Utf8 {
        data: PaddedVec::from_vec(data),
        offsets: PaddedVec::from_vec(offsets),
        null: Bitmap::all_set(3),
        missing: Bitmap::all_set(3),
    };
    let micros = [1_700_000_000_123_456i64, -1];
    let time_column = TypedColumn::DateTime {
        data: PaddedVec::from_vec(micros.to_vec()),
        null: Bitmap::all_set(2),
        missing: Bitmap::all_set(2),
    };
    for column in [float_column, utf8_column, time_column] {
        let len = match &column {
            TypedColumn::Float64 { .. } => floats.len(),
            TypedColumn::Utf8 { .. } => bytes.len(),
            _ => micros.len(),
        };
        let expected: Vec<Vec<Value>> = {
            let values: Vec<Value> = (0..len)
                .map(|row| BatchToRowAdapter::extract_value(&column, row))
                .collect();
            let mut firsts: Vec<Value> = Vec::new();
            for value in values {
                if !firsts.contains(&value) {
                    firsts.push(value);
                }
            }
            firsts.into_iter().map(|value| vec![value]).collect()
        };
        let child = OneBatch {
            batch: Some(ColumnBatch {
                columns: vec![column],
                names: vec!["x".into()],
                selection: SelectionVector::All,
                len,
            }),
            schema: BatchSchema {
                names: vec!["x".into()],
                types: vec![ColumnType::Mixed],
            },
        };
        let batch = operator(Box::new(child), true, &[]).next_batch().unwrap();
        assert_rows(batch.as_ref(), &expected, "typed column");
    }
}
#[test]
fn test_batch_groupby_partial_count_stays_u64_until_finish() {
    let mut first = PartialAggregateState::count_star(i64::MAX as i128, "n".into(), MemoryTracker::default()).unwrap();
    first
        .merge(PartialAggregateState::count_star(2, "n".into(), MemoryTracker::default()).unwrap())
        .unwrap();
    assert!(matches!(first.accumulators[0], AccumulatorState::CountStar(value) if value == (i64::MAX as u64) + 2));
    assert!(matches!(
        first.finish(),
        Err(StreamError::Aggregate(
            crate::execution::types::AggregateError::CardinalityOverflow
        ))
    ));
}
#[test]
fn test_batch_groupby_high_cardinality_partial_merge_matches_value_keys() {
    let memory = MemoryTracker::new(Some(32 * 1024 * 1024));
    let mut expected = std::collections::HashMap::<Value, i64>::new();
    let mut merged: Option<PartialAggregateState> = None;
    for worker in 0..4 {
        let values: Vec<_> = (0..4096)
            .map(|row| {
                let index = worker * 4096 + row;
                match index % 17 {
                    0 => Value::Null,
                    1 => Value::Missing,
                    2 => Value::String(format!("long dictionary-equivalent group {}", index % 300).into()),
                    3 => Value::Float(OrderedFloat((index % 2000) as f64)),
                    _ => Value::Int(index % 5000),
                }
            })
            .collect();
        for value in &values {
            *expected.entry(coerce_missing_to_null(value.clone())).or_default() += 1;
        }
        let child = batches(values.chunks(1024).map(|values| mixed(values.to_vec())).collect());
        let partial = operator(child, true, &["star"])
            .with_memory_tracker(memory.clone())
            .consume_partial()
            .unwrap();
        if let Some(merged) = merged.as_mut() {
            merged.merge(partial).unwrap();
        } else {
            merged = Some(partial);
        }
    }
    let (batch, reservation) = merged.unwrap().finish().unwrap();
    assert_eq!(batch.len, expected.len());
    for row in 0..batch.len {
        let key = BatchToRowAdapter::extract_value(&batch.columns[0], row);
        assert_eq!(
            BatchToRowAdapter::extract_value(&batch.columns[1], row),
            Value::Int(expected.remove(&key).unwrap())
        );
    }
    assert!(expected.is_empty());
    assert_eq!(memory.used(), estimate_batch(&batch));
    drop(reservation);
    assert_eq!(memory.used(), 0);
}
#[test]
fn test_batch_groupby_sum_preserves_negative_zero_before_finalization() {
    use crate::simd::padded_vec::PaddedVec;
    for column in [
        mixed(vec![Value::Float(OrderedFloat(-0.0))]),
        TypedColumn::Float64 {
            data: PaddedVec::from_vec(vec![-0.0]),
            null: Bitmap::all_set(1),
            missing: Bitmap::all_set(1),
        },
    ] {
        let mut empty = operator(batches(vec![]), false, &["sum"]).consume_partial().unwrap();
        empty
            .merge(
                operator(batches(vec![column]), false, &["sum"])
                    .consume_partial()
                    .unwrap(),
            )
            .unwrap();
        let (result, _) = empty.finish().unwrap();
        let Value::Float(value) = BatchToRowAdapter::extract_value(&result.columns[0], 0) else {
            panic!("expected float");
        };
        assert_eq!(value.0.to_bits(), (-0.0f64).to_bits());
    }
}
#[test]
fn test_batch_groupby_error_closes_its_child() {
    struct ClosingChild {
        batch: Option<ColumnBatch>,
        schema: BatchSchema,
        closed: Arc<std::sync::atomic::AtomicBool>,
    }
    impl BatchStream for ClosingChild {
        fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
            Ok(self.batch.take())
        }
        fn schema(&self) -> &BatchSchema {
            &self.schema
        }
        fn close(&self) {
            self.closed.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }
    let closed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let child = ClosingChild {
        batch: Some(ColumnBatch {
            columns: vec![mixed(vec![Value::String("invalid sum".into())])],
            names: vec!["x".into()],
            selection: SelectionVector::All,
            len: 1,
        }),
        schema: BatchSchema {
            names: vec!["x".into()],
            types: vec![ColumnType::Mixed],
        },
        closed: closed.clone(),
    };
    let mut op = operator(Box::new(child), false, &["sum"]);
    assert!(op.next_batch().is_err());
    assert!(closed.load(std::sync::atomic::Ordering::SeqCst));
    assert!(op.next_batch().unwrap().is_none());
}

/// A deterministic generator for the model tests below.
struct Lcg(u64);
impl Lcg {
    fn below(&mut self, n: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        ((self.0 >> 33) % n.max(1) as u64) as usize
    }
}

/// Rows of (key, value), in batches of at most five rows with `Mixed` columns `k` and `v`.
fn keyed(rows: &[(Value, Value)]) -> Box<dyn BatchStream> {
    let schema = BatchSchema {
        names: vec!["k".into(), "v".into()],
        types: vec![ColumnType::Mixed; 2],
    };
    Box::new(ManyBatches {
        batches: rows
            .chunks(5)
            .map(|rows| ColumnBatch {
                columns: vec![
                    mixed(rows.iter().map(|(key, _)| key.clone()).collect()),
                    mixed(rows.iter().map(|(_, value)| value.clone()).collect()),
                ],
                names: schema.names.clone(),
                selection: SelectionVector::All,
                len: rows.len(),
            })
            .collect(),
        schema,
    })
}

/// `GROUP BY k` with COUNT(v), COUNT(*), SUM(v) and AVG(v), or with no aggregate at all.
fn keyed_operator(rows: &[(Value, Value)], with_aggregates: bool) -> BatchGroupByOperator {
    use crate::execution::types::*;
    let v = || {
        Named::Expression(
            Expression::Variable(PathExpr::new(vec![PathSegment::AttrName("v".into())])),
            None,
        )
    };
    let aggregates = if with_aggregates {
        vec![
            NamedAggregate::new(Aggregate::Count(CountAggregate::new(), v()), Some("count_v".into())),
            NamedAggregate::new(
                Aggregate::Count(CountAggregate::new(), Named::Star),
                Some("rows".into()),
            ),
            NamedAggregate::new(Aggregate::Sum(SumAggregate::new(), v()), Some("sum_v".into())),
            NamedAggregate::new(Aggregate::Avg(AvgAggregate::new(), v()), Some("avg_v".into())),
        ]
    } else {
        vec![]
    };
    BatchGroupByOperator::new(
        keyed(rows),
        vec![PathExpr::new(vec![PathSegment::AttrName("k".into())])],
        aggregates,
        Variables::new(),
        Arc::new(FunctionRegistry::new()),
    )
}

fn normalize_absent(value: &Value) -> Value {
    match value {
        Value::Missing => Value::Null,
        Value::Array(items) => Value::Array(items.iter().map(normalize_absent).collect()),
        Value::Object(map) => {
            let mut out = linked_hash_map::LinkedHashMap::with_capacity(map.len());
            for (k, v) in map.iter() {
                out.insert(k.clone(), normalize_absent(v));
            }
            Value::Object(Box::new(out))
        }
        other => other.clone(),
    }
}

/// Sequential grouping written independently of the operator: groups in order of first
/// occurrence under PartiQL §11.1.1 grouping equality (coercing top-level `MISSING` keys to
/// `NULL`), each showing its first row's key value, with COUNT(v), COUNT(*), exact SUM(v),
/// and exact AVG(v).
fn first_occurrence_model(rows: &[(Value, Value)], with_aggregates: bool) -> Vec<Vec<Value>> {
    use crate::execution::types::SumState;
    struct Group {
        norm_key: Value,
        key: Value,
        count: i64,
        rows: i64,
        sum: SumState,
        numbers: u64,
    }
    let mut groups: Vec<Group> = Vec::new();
    for (key, value) in rows {
        let coerced = coerce_missing_to_null(key.clone());
        let norm = normalize_absent(&coerced);
        let index = match groups.iter().position(|group| group.norm_key == norm) {
            Some(index) => index,
            None => {
                groups.push(Group {
                    norm_key: norm,
                    key: coerced,
                    count: 0,
                    rows: 0,
                    sum: SumState::Empty,
                    numbers: 0,
                });
                groups.len() - 1
            }
        };
        let group = &mut groups[index];
        group.rows += 1;
        if !matches!(value, Value::Null | Value::Missing) {
            group.count += 1;
        }
        match value {
            Value::Int(v) => {
                group.sum.add_int(*v).unwrap();
                group.numbers += 1;
            }
            Value::Float(v) => {
                group.sum.add_f64(v.0);
                group.numbers += 1;
            }
            _ => {}
        }
    }
    groups
        .into_iter()
        .map(|group| {
            let mut row = vec![group.key];
            if with_aggregates {
                row.push(Value::Int(group.count));
                row.push(Value::Int(group.rows));
                row.push(group.sum.finalize().unwrap());
                row.push(group.sum.finalize_avg(group.numbers).unwrap());
            }
            row
        })
        .collect()
}

/// Equal values that are also represented alike: same variant (`Int` vs `Float`),
/// the same float bits (`-0.0`, NaN payloads), and the same date-time offsets, recursively.
fn same_representation(left: &Value, right: &Value) -> bool {
    match (left, right) {
        (Value::Int(l), Value::Int(r)) => l == r,
        (Value::Float(left), Value::Float(right)) => left.0.to_bits() == right.0.to_bits(),
        (Value::Int(_), Value::Float(_)) | (Value::Float(_), Value::Int(_)) => false,
        (Value::DateTime(left), Value::DateTime(right)) => left == right && left.offset() == right.offset(),
        (Value::Array(left), Value::Array(right)) => {
            left.len() == right.len() && left.iter().zip(right).all(|(l, r)| same_representation(l, r))
        }
        (Value::Object(left), Value::Object(right)) => {
            left.len() == right.len()
                && left
                    .iter()
                    .zip(right.iter())
                    .all(|((lk, lv), (rk, rv))| lk == rk && same_representation(lv, rv))
        }
        _ => left == right,
    }
}

fn assert_rows(batch: Option<&ColumnBatch>, expected: &[Vec<Value>], context: &str) {
    assert_eq!(
        batch.map_or(0, |batch| batch.len),
        expected.len(),
        "{context}: row count"
    );
    for (row, want) in expected.iter().enumerate() {
        let got: Vec<Value> = batch
            .unwrap()
            .columns
            .iter()
            .map(|column| BatchToRowAdapter::extract_value(column, row))
            .collect();
        assert!(
            got.len() == want.len() && got.iter().zip(want).all(|(g, w)| same_representation(g, w)),
            "{context}: row {row}: {got:?} != {want:?}"
        );
    }
}

/// Keys of every encoded kind, including values whose canonical key loses their
/// representation (`-0.0`, a NaN payload, a date-time offset) and composite values.
fn key_pool() -> Vec<Value> {
    use crate::common::types::{Host, HttpRequest};
    let instant = chrono::DateTime::parse_from_rfc3339("2024-01-01T00:00:00.5Z").unwrap();
    let shifted = chrono::DateTime::parse_from_rfc3339("2024-01-01T02:00:00.5+02:00").unwrap();
    let mut object = Variables::new();
    object.insert("a".into(), Value::Float(OrderedFloat(-0.0)));
    vec![
        Value::Int(1),
        Value::Int(-7),
        Value::Float(OrderedFloat(1.0)),
        Value::Float(OrderedFloat(0.0)),
        Value::Float(OrderedFloat(-0.0)),
        Value::Float(OrderedFloat(f64::NAN)),
        Value::Float(OrderedFloat(f64::from_bits(0x7ff8_0000_0000_0001))),
        Value::Boolean(true),
        Value::String("a".into()),
        Value::String("a string too long to be stored inline".into()),
        Value::Null,
        Value::Missing,
        Value::DateTime(instant),
        Value::DateTime(shifted),
        Value::Array(vec![Value::Int(1), Value::Float(OrderedFloat(-0.0))]),
        Value::Object(Box::new(object)),
        Value::Host(Box::new(Host {
            hostname: "example.com".into(),
            port: 443,
        })),
        Value::HttpRequest(Box::new(HttpRequest {
            http_method: "GET".into(),
            url_raw: "https://example.com/".into(),
            http_version: "HTTP/1.1".into(),
        })),
    ]
}

fn random_rows(rng: &mut Lcg) -> Vec<(Value, Value)> {
    let keys = key_pool();
    let values = [
        Value::Int(-3),
        Value::Int(2),
        Value::Int(5),
        Value::Float(OrderedFloat(2.0)),
        Value::Float(OrderedFloat(-0.0)),
        Value::Null,
        Value::Missing,
    ];
    let unique = rng.below(2) == 0;
    let len = rng.below(400);
    (0..len)
        .map(|_| {
            let key = if unique && rng.below(4) != 0 {
                Value::String(format!("req-{:012}", rng.below(len)).into())
            } else {
                keys[rng.below(keys.len())].clone()
            };
            (key, values[rng.below(values.len())].clone())
        })
        .collect()
}

#[test]
fn test_batch_groupby_sequential_and_merged_partials_match_first_occurrence_model() {
    let mut rng = Lcg(0x5eed);
    for case in 0..60 {
        let rows = random_rows(&mut rng);
        for with_aggregates in [true, false] {
            let expected = first_occurrence_model(&rows, with_aggregates);
            let context = format!("case {case}, aggregates {with_aggregates}");
            let sequential = keyed_operator(&rows, with_aggregates).next_batch().unwrap();
            assert_rows(sequential.as_ref(), &expected, &format!("{context}, sequential"));

            // Consecutive chunks, some of them empty, merged in order as the parallel
            // consumer does.
            let mut cuts: Vec<usize> = (0..rng.below(6)).map(|_| rng.below(rows.len() + 1)).collect();
            cuts.extend([0, rows.len()]);
            cuts.sort_unstable();
            let memory = MemoryTracker::new(Some(usize::MAX / 2));
            let mut merged: Option<PartialAggregateState> = None;
            for chunk in cuts.windows(2) {
                let partial = keyed_operator(&rows[chunk[0]..chunk[1]], with_aggregates)
                    .with_memory_tracker(memory.clone())
                    .consume_partial()
                    .unwrap();
                match merged.as_mut() {
                    Some(merged) => merged.merge(partial).unwrap(),
                    None => merged = Some(partial),
                }
            }
            let (batch, reservation) = merged.unwrap().finish().unwrap();
            assert_rows(Some(&batch), &expected, &format!("{context}, merged at {cuts:?}"));
            assert_eq!(memory.used(), estimate_batch(&batch), "{context}");
            drop(reservation);
            assert_eq!(memory.used(), 0, "{context}");
        }
    }
}

/// The rows of finished batches, in order.
fn rows_of(batches: &[(ColumnBatch, MemoryReservation)]) -> Vec<Vec<Value>> {
    batches
        .iter()
        .flat_map(|(batch, _)| {
            (0..batch.len).map(move |row| {
                batch
                    .columns
                    .iter()
                    .map(|column| BatchToRowAdapter::extract_value(column, row))
                    .collect()
            })
        })
        .collect()
}

fn random_cuts(rng: &mut Lcg, len: usize) -> Vec<usize> {
    let mut cuts: Vec<usize> = (0..1 + rng.below(6)).map(|_| rng.below(len + 1)).collect();
    cuts.extend([0, len]);
    cuts.sort_unstable();
    cuts
}

#[test]
fn test_batch_groupby_partitioned_merge_matches_first_occurrence_model() {
    let mut rng = Lcg(0xbad_c0de);
    for case in 0..40 {
        let rows = random_rows(&mut rng);
        let cuts = random_cuts(&mut rng, rows.len());
        for with_aggregates in [true, false] {
            let expected = first_occurrence_model(&rows, with_aggregates);
            // One thread merges serially; more threads merge partitions in parallel.
            for threads in [1, 2, 5] {
                let context = format!("case {case}, aggregates {with_aggregates}, threads {threads}, cuts {cuts:?}");
                let memory = MemoryTracker::new(Some(usize::MAX / 2));
                let states: Vec<_> = cuts
                    .windows(2)
                    .map(|chunk| {
                        keyed_operator(&rows[chunk[0]..chunk[1]], with_aggregates)
                            .with_memory_tracker(memory.clone())
                            .consume_partial()
                            .unwrap()
                    })
                    .collect();
                let batches = PartialAggregateState::finish_merged(states, threads, 0).unwrap();
                let got = rows_of(&batches);
                assert_eq!(got.len(), expected.len(), "{context}");
                for (row, (got, want)) in got.iter().zip(&expected).enumerate() {
                    assert!(
                        got.len() == want.len() && got.iter().zip(want).all(|(g, w)| same_representation(g, w)),
                        "{context}: row {row}: {got:?} != {want:?}"
                    );
                }
                assert!(batches.iter().all(|(batch, _)| batch.len > 0), "{context}");
                let output: usize = batches.iter().map(|(batch, _)| estimate_batch(batch)).sum();
                assert_eq!(memory.used(), output, "{context}");
                drop(batches);
                assert_eq!(memory.used(), 0, "{context}");
            }
        }
    }
}
#[test]
fn test_batch_groupby_partitioned_merge_of_ungrouped_states() {
    let states: Vec<_> = [
        vec![Value::Int(16_777_216), Value::Int(1)],
        vec![],
        vec![Value::Int(-16_777_216)],
    ]
    .into_iter()
    .map(|values| {
        operator(batches(vec![mixed(values)]), false, &["sum", "avg", "count", "star"])
            .consume_partial()
            .unwrap()
    })
    .collect();
    let batches = PartialAggregateState::finish_merged(states, 3, 0).unwrap();
    assert_eq!(
        rows_of(&batches),
        vec![vec![
            Value::Int(1),
            Value::Float(OrderedFloat(1.0 / 3.0)),
            Value::Int(3),
            Value::Int(3)
        ]]
    );
}
#[test]
fn test_batch_groupby_partitioned_merge_errors_like_the_serial_merge_and_releases_memory() {
    // Ten keys in each of three chunks; one key's COUNT(*) overflows only after merging.
    let rows: Vec<(Value, Value)> = (0..30).map(|row| (Value::Int(row % 10), Value::Int(1))).collect();
    let states = |memory: &MemoryTracker| -> Vec<PartialAggregateState> {
        let mut states: Vec<_> = rows
            .chunks(10)
            .map(|chunk| {
                keyed_operator(chunk, true)
                    .with_memory_tracker(memory.clone())
                    .consume_partial()
                    .unwrap()
            })
            .collect();
        states[1].accumulators[3 * 4 + 1] = AccumulatorState::CountStar(i64::MAX as u64);
        states
    };
    let serial = PartialAggregateState::finish_merged(states(&MemoryTracker::default()), 1, 0)
        .err()
        .unwrap();
    for threads in [2, 3] {
        let memory = MemoryTracker::new(Some(usize::MAX / 2));
        let error = PartialAggregateState::finish_merged(states(&memory), threads, 0)
            .err()
            .unwrap();
        assert_eq!(error.to_string(), serial.to_string());
        assert_eq!(memory.used(), 0);
    }
    // The partitions' charges count against the shared budget too.
    let unlimited = MemoryTracker::new(Some(usize::MAX / 2));
    let retained = {
        let states = states(&unlimited);
        unlimited.used() + states.iter().map(|state| state.len()).sum::<usize>() * size_of::<GroupSlot>() / 2
    };
    let memory = MemoryTracker::new(Some(retained));
    let error = PartialAggregateState::finish_merged(states(&memory), 2, 0)
        .err()
        .unwrap();
    assert!(matches!(error, StreamError::MemoryBudgetExceeded), "{error}");
    assert_eq!(memory.used(), 0);
}
#[test]
fn test_batch_groupby_output_keys_are_the_first_rows_values() {
    let instant = chrono::DateTime::parse_from_rfc3339("2024-01-01T00:00:00Z").unwrap();
    let shifted = chrono::DateTime::parse_from_rfc3339("2024-01-01T02:00:00+02:00").unwrap();
    let payload = Value::Float(OrderedFloat(f64::from_bits(0x7ff8_0000_0000_0001)));
    let one = Value::Int(1);
    let rows = |keys: &[Value]| -> Vec<(Value, Value)> { keys.iter().map(|key| (key.clone(), one.clone())).collect() };
    let early = rows(&[
        Value::Float(OrderedFloat(-0.0)),
        Value::DateTime(shifted),
        Value::Float(OrderedFloat(0.0)),
    ]);
    let late = rows(&[
        Value::Float(OrderedFloat(0.0)),
        payload.clone(),
        Value::DateTime(instant),
        Value::Float(OrderedFloat(f64::NAN)),
    ]);
    let expected = vec![
        vec![Value::Float(OrderedFloat(-0.0))],
        vec![Value::DateTime(shifted)],
        vec![payload],
    ];
    let all: Vec<_> = early.iter().chain(&late).cloned().collect();
    assert_rows(
        keyed_operator(&all, false).next_batch().unwrap().as_ref(),
        &expected,
        "sequential",
    );
    let mut merged = keyed_operator(&early, false).consume_partial().unwrap();
    merged
        .merge(keyed_operator(&late, false).consume_partial().unwrap())
        .unwrap();
    assert_rows(Some(&merged.finish().unwrap().0), &expected, "merged");
    // A group that first appears in a later chunk keeps that chunk's first value.
    let mut merged = keyed_operator(&late[..1], false).consume_partial().unwrap();
    merged
        .merge(keyed_operator(&late[1..], false).consume_partial().unwrap())
        .unwrap();
    let expected = vec![
        vec![Value::Float(OrderedFloat(0.0))],
        vec![Value::Float(OrderedFloat(f64::from_bits(0x7ff8_0000_0000_0001)))],
        vec![Value::DateTime(instant)],
    ];
    assert_rows(Some(&merged.finish().unwrap().0), &expected, "merged, new groups");
}

#[test]
fn test_batch_groupby_fused_top_n_multi_key_heterogeneous_and_memory() {
    use crate::execution::batch::PrecomputedBatchStream;
    use crate::execution::batch_orderby::BatchOrderByOperator;
    use crate::execution::types::{
        Aggregate, AvgAggregate, CountAggregate, FirstAggregate, LastAggregate, MaxAggregate, MinAggregate, Named,
        Ordering, SumAggregate,
    };
    let path = |name: &str| PathExpr::new(vec![PathSegment::AttrName(name.into())]);
    let make_agg = |agg: Aggregate, alias: &str| NamedAggregate::new(agg, Some(alias.into()));
    let aggregates = vec![
        make_agg(Aggregate::Count(CountAggregate::new(), Named::Star), "n"),
        make_agg(
            Aggregate::Sum(
                SumAggregate::new(),
                Named::Expression(Expression::Variable(path("v")), None),
            ),
            "s",
        ),
        make_agg(
            Aggregate::Avg(
                AvgAggregate::new(),
                Named::Expression(Expression::Variable(path("v")), None),
            ),
            "a",
        ),
        make_agg(
            Aggregate::Min(
                MinAggregate::new(),
                Named::Expression(Expression::Variable(path("m")), None),
            ),
            "mn",
        ),
        make_agg(
            Aggregate::Max(
                MaxAggregate::new(),
                Named::Expression(Expression::Variable(path("m")), None),
            ),
            "mx",
        ),
        make_agg(
            Aggregate::First(
                FirstAggregate::new(),
                Named::Expression(Expression::Variable(path("m")), None),
            ),
            "fst",
        ),
        make_agg(
            Aggregate::Last(
                LastAggregate::new(),
                Named::Expression(Expression::Variable(path("m")), None),
            ),
            "lst",
        ),
    ];
    let schema = BatchSchema {
        names: vec!["k1".into(), "k2".into(), "v".into(), "m".into()],
        types: vec![ColumnType::Mixed; 4],
    };
    let mut obj = linked_hash_map::LinkedHashMap::new();
    obj.insert("z".into(), Value::Int(1));
    let k1_pool = [
        Value::String("alpha".into()),
        Value::String("héllo".into()),
        Value::Int(7),
        Value::Float(OrderedFloat(-0.0)),
        Value::Boolean(true),
        Value::Null,
        Value::Missing,
        Value::Object(Box::new(obj)),
    ];
    let k2_pool = [
        Value::String("b".into()),
        Value::String("a".into()),
        Value::Int(2),
        Value::Float(OrderedFloat(2.0)),
        Value::Null,
        Value::Missing,
    ];
    let m_pool = [
        Value::Int(10),
        Value::Float(OrderedFloat(10.0)),
        Value::String("s".into()),
        Value::Int(2),
        Value::Null,
        Value::Missing,
    ];
    let mut chunks: Vec<[Vec<Value>; 4]> = Vec::new();
    for chunk_idx in 0..4usize {
        let mut k1 = Vec::new();
        let mut k2 = Vec::new();
        let mut v = Vec::new();
        let mut m = Vec::new();
        for row in 0..80usize {
            let idx = chunk_idx * 80 + row;
            k1.push(k1_pool[(idx * 5 + chunk_idx) % k1_pool.len()].clone());
            k2.push(k2_pool[(idx * 3 + 1) % k2_pool.len()].clone());
            v.push(if idx % 9 == 0 {
                Value::Null
            } else {
                Value::Int((idx % 7) as i64)
            });
            m.push(m_pool[(idx * 7 + chunk_idx) % m_pool.len()].clone());
        }
        chunks.push([k1, k2, v, m]);
    }
    let build_states = |tracker: &MemoryTracker| -> Vec<PartialAggregateState> {
        chunks
            .iter()
            .map(|cols| {
                let batch = ColumnBatch {
                    columns: cols.iter().cloned().map(mixed_column).collect(),
                    names: schema.names.clone(),
                    selection: SelectionVector::All,
                    len: cols[0].len(),
                };
                BatchGroupByOperator::new(
                    Box::new(PrecomputedBatchStream::new(vec![batch], schema.clone())),
                    vec![path("k1"), path("k2")],
                    aggregates.clone(),
                    Variables::new(),
                    Arc::new(FunctionRegistry::new()),
                )
                .with_memory_tracker(tracker.clone())
                .consume_partial()
                .unwrap()
            })
            .collect()
    };
    let out_schema = BatchSchema {
        names: output_names(&[path("k1"), path("k2")], &aggregates),
        types: vec![ColumnType::Mixed; 2 + aggregates.len()],
    };
    let collect_rows = |batches: Vec<(ColumnBatch, MemoryReservation)>, spec: &TopNPruneSpec| -> Vec<Vec<Value>> {
        let raw: Vec<ColumnBatch> = batches.into_iter().map(|(b, _)| b).collect();
        let mut op = BatchOrderByOperator::new_top_n(
            Box::new(PrecomputedBatchStream::new(raw, out_schema.clone())),
            spec.sort_columns.clone(),
            spec.orderings.clone(),
            spec.limit,
        );
        let mut rows = Vec::new();
        while let Some(batch) = op.next_batch().unwrap() {
            for row in 0..batch.len {
                rows.push(
                    batch
                        .columns
                        .iter()
                        .map(|col| BatchToRowAdapter::extract_value(col, row))
                        .collect(),
                );
            }
        }
        rows
    };

    let specs = [
        TopNPruneSpec {
            sort_columns: vec![path("n"), path("k2"), path("k1")],
            orderings: vec![Ordering::Desc, Ordering::Asc, Ordering::Desc],
            limit: 5,
        },
        TopNPruneSpec {
            sort_columns: vec![path("mn"), path("mx"), path("fst"), path("lst")],
            orderings: vec![Ordering::Asc, Ordering::Desc, Ordering::Asc, Ordering::Desc],
            limit: 7,
        },
        TopNPruneSpec {
            sort_columns: vec![path("s"), path("a")],
            orderings: vec![Ordering::Desc, Ordering::Asc],
            limit: 0,
        },
    ];

    for spec in &specs {
        let unlimited = MemoryTracker::default();
        let baseline_batches = PartialAggregateState::finish_merged(build_states(&unlimited), 1, usize::MAX).unwrap();
        let expected = collect_rows(baseline_batches, spec);

        for min_groups in [0usize, usize::MAX] {
            let memory = MemoryTracker::new(Some(64 * 1024 * 1024));
            let (fused_batches, fused) =
                PartialAggregateState::finish_merged_with_top_n(build_states(&memory), 4, min_groups, Some(spec))
                    .unwrap();
            assert!(fused, "simple sort columns should fuse");
            let actual = collect_rows(fused_batches, spec);
            assert_eq!(
                actual, expected,
                "mismatch at min_groups={min_groups} limit={}",
                spec.limit
            );
            assert_eq!(memory.used(), 0, "memory leak at min_groups={min_groups}");
        }
    }

    // Nested sort paths must decline fusion cleanly and return `fused == false`.
    let nested_spec = TopNPruneSpec {
        sort_columns: vec![PathExpr::new(vec![
            PathSegment::AttrName("k1".into()),
            PathSegment::AttrName("z".into()),
        ])],
        orderings: vec![Ordering::Asc],
        limit: 3,
    };
    let memory = MemoryTracker::new(Some(64 * 1024 * 1024));
    let (batches, fused) =
        PartialAggregateState::finish_merged_with_top_n(build_states(&memory), 4, 0, Some(&nested_spec)).unwrap();
    assert!(!fused);
    drop(batches);
    assert_eq!(memory.used(), 0);
}

#[test]
fn accumulator_spill_codec_round_trips_every_exact_variant() {
    use crate::execution::spill::{SpillBlockReader, SpillBlockWriter};
    use crate::execution::types::{AccumulatorKind, Ordering};

    let mut accs = vec![
        AccumulatorState::new(&AccumulatorKind::Count),
        AccumulatorState::new(&AccumulatorKind::CountStar),
        AccumulatorState::new(&AccumulatorKind::Sum),
        AccumulatorState::new(&AccumulatorKind::Avg),
        AccumulatorState::new(&AccumulatorKind::Min),
        AccumulatorState::new(&AccumulatorKind::Max),
        AccumulatorState::new(&AccumulatorKind::First),
        AccumulatorState::new(&AccumulatorKind::Last),
        AccumulatorState::new(&AccumulatorKind::CountDistinct),
        AccumulatorState::new(&AccumulatorKind::SumDistinct),
        AccumulatorState::new(&AccumulatorKind::AvgDistinct),
        AccumulatorState::new(&AccumulatorKind::GroupAs),
        AccumulatorState::new(&AccumulatorKind::PercentileDisc {
            percentile: OrderedFloat(0.5),
            ordering: Ordering::Desc,
        }),
        AccumulatorState::new(&AccumulatorKind::ApproxCountDistinct),
    ];
    accs[0].accumulate(&Value::Int(1)).unwrap();
    accs[0].accumulate(&Value::Null).unwrap();
    accs[1].accumulate_row().unwrap();
    accs[1].accumulate_row().unwrap();
    accs[2].accumulate(&Value::Int(10)).unwrap();
    accs[2].accumulate(&Value::Int(25)).unwrap();
    accs[3].accumulate(&Value::Float(OrderedFloat(2.5))).unwrap();
    accs[3].accumulate(&Value::Int(5)).unwrap();
    // Multi-family MIN/MAX
    accs[4].accumulate(&Value::Int(7)).unwrap();
    accs[4].accumulate(&Value::String("alpha".into())).unwrap();
    accs[4].accumulate(&Value::Int(3)).unwrap();
    accs[5].accumulate(&Value::String("beta".into())).unwrap();
    accs[5].accumulate(&Value::Int(9)).unwrap();
    accs[5].accumulate(&Value::String("omega".into())).unwrap();
    accs[6].accumulate(&Value::String("first".into())).unwrap();
    accs[6].accumulate(&Value::String("second".into())).unwrap();
    accs[7].accumulate(&Value::String("first".into())).unwrap();
    accs[7].accumulate(&Value::String("last".into())).unwrap();
    accs[8].accumulate(&Value::Int(1)).unwrap();
    accs[8].accumulate(&Value::Float(OrderedFloat(1.0))).unwrap();
    accs[8].accumulate(&Value::String("s".into())).unwrap();
    accs[9].accumulate(&Value::Int(4)).unwrap();
    accs[9].accumulate(&Value::Float(OrderedFloat(4.0))).unwrap();
    accs[9].accumulate(&Value::Float(OrderedFloat(1.5))).unwrap();
    accs[10].accumulate(&Value::Int(2)).unwrap();
    accs[10].accumulate(&Value::Int(6)).unwrap();
    accs[11].accumulate(&Value::Int(1)).unwrap();
    accs[11].accumulate(&Value::Null).unwrap();
    accs[12].accumulate(&Value::Int(10)).unwrap();
    accs[12].accumulate(&Value::Int(30)).unwrap();
    accs[12].accumulate(&Value::Int(20)).unwrap();
    accs[13].accumulate(&Value::Int(1)).unwrap();
    accs[13].accumulate(&Value::Float(OrderedFloat(1.0))).unwrap();
    accs[13].accumulate(&Value::String("alpha".into())).unwrap();
    accs[13].accumulate(&Value::Null).unwrap();

    let mut writer = SpillBlockWriter::create(&crate::execution::memory::MemoryTracker::default(), 4096).unwrap();
    for acc in &accs {
        acc.encode_spill(writer.buf());
    }
    let seg = writer.finish().unwrap().unwrap();
    let mut reader = SpillBlockReader::open(seg);
    for orig in &mut accs {
        let mut decoded = AccumulatorState::decode_spill(&mut reader).unwrap();
        assert_eq!(decoded.finalize().unwrap(), orig.finalize().unwrap());
    }
    assert!(reader.is_exhausted());
}

#[test]
fn batch_groupby_spills_under_tight_budget_and_preserves_first_occurrence_order() {
    use crate::execution::batch::PrecomputedBatchStream;
    use crate::execution::types::{Aggregate, CountDistinctAggregate, MinAggregate, SumAggregate};
    use crate::functions::register_all;

    let p = |name: &str| PathExpr::new(vec![PathSegment::AttrName(name.to_string())]);
    let registry = Arc::new(register_all().unwrap());
    let mut key_vals = Vec::new();
    let mut num_vals = Vec::new();
    for i in 0..3500usize {
        let g = i % 2200;
        key_vals.push(Value::String(format!("group-key-{g:05}-padding-abcdefghij").into()));
        num_vals.push(Value::Int((i as i64) % 100));
    }
    let schema = BatchSchema {
        names: vec!["k".into(), "v".into()],
        types: vec![ColumnType::Mixed, ColumnType::Mixed],
    };
    let make_batches = || -> Vec<ColumnBatch> {
        key_vals
            .chunks(256)
            .zip(num_vals.chunks(256))
            .map(|(ks, vs)| ColumnBatch {
                columns: vec![mixed_column(ks.to_vec()), mixed_column(vs.to_vec())],
                names: vec!["k".into(), "v".into()],
                selection: SelectionVector::All,
                len: ks.len(),
            })
            .collect()
    };
    let aggs = vec![
        NamedAggregate::new(Aggregate::Count(CountAggregate::new(), Named::Star), Some("cnt".into())),
        NamedAggregate::new(
            Aggregate::Sum(
                SumAggregate::new(),
                Named::Expression(Expression::Variable(p("v")), None),
            ),
            Some("s".into()),
        ),
        NamedAggregate::new(
            Aggregate::Min(
                MinAggregate::new(),
                Named::Expression(Expression::Variable(p("v")), None),
            ),
            Some("mn".into()),
        ),
        NamedAggregate::new(
            Aggregate::CountDistinct(
                CountDistinctAggregate,
                Named::Expression(Expression::Variable(p("v")), None),
            ),
            Some("cd".into()),
        ),
    ];

    let run = |tracker: MemoryTracker| -> (Vec<Vec<Value>>, bool) {
        let mut op = BatchGroupByOperator::new(
            Box::new(PrecomputedBatchStream::new(make_batches(), schema.clone())),
            vec![p("k")],
            aggs.clone(),
            Variables::new(),
            registry.clone(),
        )
        .with_memory_tracker(tracker);
        let mut rows = Vec::new();
        while let Some(batch) = op.next_batch().unwrap() {
            for r in 0..batch.len {
                if batch.selection.is_active(r, batch.len) {
                    rows.push(
                        batch
                            .columns
                            .iter()
                            .map(|c| BatchToRowAdapter::extract_value(c, r))
                            .collect(),
                    );
                }
            }
        }
        (rows, op.spilled.is_some())
    };

    let (expected, was_spilled_unbudgeted) = run(MemoryTracker::default());
    assert!(!was_spilled_unbudgeted);
    assert_eq!(expected.len(), 2200);

    let tracker = MemoryTracker::new(Some(192 * 1024));
    let (actual, was_spilled) = run(tracker.clone());
    assert!(was_spilled, "expected GROUP BY to spill under 192 KiB budget");
    assert_eq!(actual, expected);
    assert_eq!(tracker.used(), 0);
}

/// `finish_distinct_counts` returns what the plan of `COUNT(DISTINCT v)` returned before it:
/// the `(k, v)` groups merged and finished, then grouped again by `k` (or by nothing) with
/// `COUNT(v)`. Serially and partitioned, with keys of every encoded kind before `v` (whose
/// leading columns are skipped in the encoded key) and as `v`, NULL and MISSING `v`, groups
/// whose `v` is always absent, and keys whose representation the encoding loses.
#[test]
fn test_distinct_counts_equal_counting_the_merged_pairs_again() {
    use crate::execution::batch::PrecomputedBatchStream;
    let path = |name: &str| PathExpr::new(vec![PathSegment::AttrName(name.into())]);
    let count = |name: &str, column: &str| {
        NamedAggregate::new(
            Aggregate::Count(
                CountAggregate::new(),
                Named::Expression(crate::execution::types::Expression::Variable(path(column)), None),
            ),
            Some(name.into()),
        )
    };
    let mut rng = Lcg(0x0d15_71c7);
    for case in 0..40 {
        let rows = random_rows(&mut rng);
        let cuts = random_cuts(&mut rng, rows.len());
        for swapped in [false, true] {
            // (k, v) rows, or (v, k): composite values as the counted column.
            let rows: Vec<(Value, Value)> = if swapped {
                rows.iter().map(|(k, v)| (v.clone(), k.clone())).collect()
            } else {
                rows.clone()
            };
            for outer_keys in [0, 1] {
                // The grouping on `keys ++ [v]`.
                let keys = if outer_keys == 1 { vec![path("k")] } else { vec![] };
                let pair_keys: Vec<PathExpr> = keys.iter().cloned().chain([path("v")]).collect();
                let states = || -> Vec<PartialAggregateState> {
                    cuts.windows(2)
                        .map(|chunk| {
                            BatchGroupByOperator::new(
                                keyed(&rows[chunk[0]..chunk[1]]),
                                pair_keys.clone(),
                                vec![],
                                Variables::new(),
                                Arc::new(FunctionRegistry::new()),
                            )
                            .consume_partial()
                            .unwrap()
                        })
                        .collect()
                };
                let counts = vec![count("n", "v"), count("m", "v")];
                let pairs = PartialAggregateState::finish_merged(states(), 1, usize::MAX).unwrap();
                let schema = BatchSchema {
                    names: output_names(&pair_keys, &[]),
                    types: vec![ColumnType::Mixed; pair_keys.len()],
                };
                let pairs = PrecomputedBatchStream::new(pairs.into_iter().map(|(batch, _)| batch).collect(), schema);
                let mut outer = BatchGroupByOperator::new(
                    Box::new(pairs),
                    keys.clone(),
                    counts.clone(),
                    Variables::new(),
                    Arc::new(FunctionRegistry::new()),
                );
                let mut expected: Vec<Vec<Value>> = Vec::new();
                while let Some(batch) = outer.next_batch().unwrap() {
                    for row in 0..batch.len {
                        expected.push(
                            batch
                                .columns
                                .iter()
                                .map(|column| BatchToRowAdapter::extract_value(column, row))
                                .collect(),
                        );
                    }
                }
                let names = output_names(&keys, &counts);
                for threads in [1, 2, 5] {
                    let context = format!("case {case}, swapped {swapped}, outer keys {outer_keys}, threads {threads}");
                    let memory = MemoryTracker::new(Some(usize::MAX / 2));
                    let batches = PartialAggregateState::finish_distinct_counts(
                        states(),
                        threads,
                        0,
                        outer_keys,
                        &names,
                        &memory,
                    )
                    .unwrap();
                    let got = rows_of(&batches);
                    assert_eq!(got.len(), expected.len(), "{context}: {got:?} != {expected:?}");
                    for (row, (got, want)) in got.iter().zip(&expected).enumerate() {
                        assert!(
                            got.len() == want.len() && got.iter().zip(want).all(|(g, w)| same_representation(g, w)),
                            "{context}: row {row}: {got:?} != {want:?}"
                        );
                    }
                    drop(batches);
                    assert_eq!(memory.used(), 0, "{context}");
                }
            }
        }
    }
}

#[test]
fn test_groupby_outputs_typed_columns_and_promotes_mixed_cleanly() {
    use crate::execution::batch::PrecomputedBatchStream;
    use crate::execution::types::{AvgAggregate, SumAggregate};
    use crate::simd::padded_vec::PaddedVec;

    let path = |name: &str| PathExpr::new(vec![PathSegment::AttrName(name.into())]);
    let registry = Arc::new(FunctionRegistry::new());

    // 1. Homogeneous Int64 key + COUNT(*) + SUM(v) + AVG(v) across finish and finish_segment.
    let make_int_batch = |ks: Vec<i64>, vs: Vec<i64>| ColumnBatch {
        len: ks.len(),
        columns: vec![
            TypedColumn::Int64 {
                null: Bitmap::all_set(ks.len()),
                missing: Bitmap::all_set(ks.len()),
                data: PaddedVec::from_vec(ks),
            },
            TypedColumn::Int64 {
                null: Bitmap::all_set(vs.len()),
                missing: Bitmap::all_set(vs.len()),
                data: PaddedVec::from_vec(vs),
            },
        ],
        names: vec!["k".into(), "v".into()],
        selection: SelectionVector::All,
    };
    let aggs = vec![
        NamedAggregate::new(Aggregate::Count(CountAggregate::new(), Named::Star), Some("cnt".into())),
        NamedAggregate::new(
            Aggregate::Sum(
                SumAggregate::new(),
                Named::Expression(Expression::Variable(path("v")), None),
            ),
            Some("s".into()),
        ),
        NamedAggregate::new(
            Aggregate::Avg(
                AvgAggregate::new(),
                Named::Expression(Expression::Variable(path("v")), None),
            ),
            Some("a".into()),
        ),
    ];
    let schema = BatchSchema {
        names: vec!["k".into(), "v".into()],
        types: vec![ColumnType::Int64, ColumnType::Int64],
    };

    let state = BatchGroupByOperator::new(
        Box::new(PrecomputedBatchStream::new(
            vec![make_int_batch(
                vec![10, 20, 10, i64::MIN, i64::MAX],
                vec![1, 2, 3, 4, 5],
            )],
            schema.clone(),
        )),
        vec![path("k")],
        aggs.clone(),
        Variables::new(),
        registry.clone(),
    )
    .consume_partial()
    .unwrap();
    let (batch, _) = state.finish().unwrap();
    assert!(
        matches!(batch.columns[0], TypedColumn::Int64 { .. }),
        "key should be TypedColumn::Int64"
    );
    assert!(
        matches!(batch.columns[1], TypedColumn::Int64 { .. }),
        "COUNT(*) should be TypedColumn::Int64"
    );
    assert!(
        matches!(batch.columns[2], TypedColumn::Int64 { .. }),
        "SUM(i64) should be TypedColumn::Int64"
    );
    assert!(
        matches!(batch.columns[3], TypedColumn::Float64 { .. }),
        "AVG(i64) should be TypedColumn::Float64"
    );
    assert_eq!(batch.len, 4);

    // Same across parallel finish_segment (min_groups = 0).
    let s1 = BatchGroupByOperator::new(
        Box::new(PrecomputedBatchStream::new(
            vec![make_int_batch(vec![10, 20], vec![1, 2])],
            schema.clone(),
        )),
        vec![path("k")],
        aggs.clone(),
        Variables::new(),
        registry.clone(),
    )
    .consume_partial()
    .unwrap();
    let s2 = BatchGroupByOperator::new(
        Box::new(PrecomputedBatchStream::new(
            vec![make_int_batch(vec![10, 30], vec![3, 4])],
            schema.clone(),
        )),
        vec![path("k")],
        aggs.clone(),
        Variables::new(),
        registry.clone(),
    )
    .consume_partial()
    .unwrap();
    let seg_batches = PartialAggregateState::finish_merged(vec![s1, s2], 2, 0).unwrap();
    assert!(!seg_batches.is_empty());
    for (sb, _) in &seg_batches {
        assert!(matches!(sb.columns[0], TypedColumn::Int64 { .. }));
        assert!(matches!(sb.columns[1], TypedColumn::Int64 { .. }));
        assert!(matches!(sb.columns[2], TypedColumn::Int64 { .. }));
        assert!(matches!(sb.columns[3], TypedColumn::Float64 { .. }));
    }

    // 2. Homogeneous Utf8 key emits TypedColumn::Utf8.
    let utf8_batch = ColumnBatch {
        columns: vec![build_utf8_column(&[
            "req-0001-long-uuid-string-abcdef",
            "req-0002-long-uuid-string-ghijkl",
            "req-0001-long-uuid-string-abcdef",
        ])],
        names: vec!["k".into()],
        selection: SelectionVector::All,
        len: 3,
    };
    let utf8_schema = BatchSchema {
        names: vec!["k".into()],
        types: vec![ColumnType::Utf8],
    };
    let utf8_state = BatchGroupByOperator::new(
        Box::new(OneBatch {
            batch: Some(utf8_batch),
            schema: utf8_schema,
        }),
        vec![path("k")],
        vec![aggs[0].clone()],
        Variables::new(),
        registry.clone(),
    )
    .consume_partial()
    .unwrap();
    let (utf8_out, _) = utf8_state.finish().unwrap();
    assert!(
        matches!(utf8_out.columns[0], TypedColumn::Utf8 { .. }),
        "string key should be TypedColumn::Utf8"
    );
    assert!(matches!(utf8_out.columns[1], TypedColumn::Int64 { .. }));
    assert_eq!(
        BatchToRowAdapter::extract_value(&utf8_out.columns[0], 0),
        Value::String("req-0001-long-uuid-string-abcdef".into())
    );
    assert_eq!(BatchToRowAdapter::extract_value(&utf8_out.columns[1], 0), Value::Int(2));

    // 3. Int64 key with NULL and MISSING stays TypedColumn::Int64 and unifies NULL + MISSING into NULL (PartiQL §11.1.1).
    let mut null = Bitmap::all_set(4);
    null.unset(1);
    let mut missing = Bitmap::all_set(4);
    missing.unset(2);
    let nullable_batch = ColumnBatch {
        columns: vec![TypedColumn::Int64 {
            data: PaddedVec::from_vec(vec![7, 0, 0, 7]),
            null,
            missing,
        }],
        names: vec!["k".into()],
        selection: SelectionVector::All,
        len: 4,
    };
    let null_state = BatchGroupByOperator::new(
        Box::new(OneBatch {
            batch: Some(nullable_batch),
            schema: BatchSchema {
                names: vec!["k".into()],
                types: vec![ColumnType::Int64],
            },
        }),
        vec![path("k")],
        vec![aggs[0].clone()],
        Variables::new(),
        registry.clone(),
    )
    .consume_partial()
    .unwrap();
    let (null_out, _) = null_state.finish().unwrap();
    assert_eq!(null_out.len, 2);
    assert!(matches!(null_out.columns[0], TypedColumn::Int64 { .. }));
    assert_eq!(BatchToRowAdapter::extract_value(&null_out.columns[0], 0), Value::Int(7));
    assert_eq!(BatchToRowAdapter::extract_value(&null_out.columns[0], 1), Value::Null);
    assert_eq!(BatchToRowAdapter::extract_value(&null_out.columns[1], 0), Value::Int(2));
    assert_eq!(BatchToRowAdapter::extract_value(&null_out.columns[1], 1), Value::Int(2));

    // 4. Int64 batch followed by Float64 batch with `1.0` merging into `1` and `2.5`/`-0.0` promoting to Mixed!
    let b1 = ColumnBatch {
        columns: vec![TypedColumn::Int64 {
            data: PaddedVec::from_vec(vec![1, 2]),
            null: Bitmap::all_set(2),
            missing: Bitmap::all_set(2),
        }],
        names: vec!["k".into()],
        selection: SelectionVector::All,
        len: 2,
    };
    let b2 = ColumnBatch {
        columns: vec![TypedColumn::Float64 {
            data: PaddedVec::from_vec(vec![1.0, 2.5, -0.0]),
            null: Bitmap::all_set(3),
            missing: Bitmap::all_set(3),
        }],
        names: vec!["k".into()],
        selection: SelectionVector::All,
        len: 3,
    };
    let mixed_state = BatchGroupByOperator::new(
        Box::new(PrecomputedBatchStream::new(
            vec![b1, b2],
            BatchSchema {
                names: vec!["k".into()],
                types: vec![ColumnType::Mixed],
            },
        )),
        vec![path("k")],
        vec![aggs[0].clone()],
        Variables::new(),
        registry.clone(),
    )
    .consume_partial()
    .unwrap();
    let (mixed_out, _) = mixed_state.finish().unwrap();
    assert!(matches!(mixed_out.columns[0], TypedColumn::Mixed { .. }));
    let got_keys: Vec<Value> = (0..mixed_out.len)
        .map(|r| BatchToRowAdapter::extract_value(&mixed_out.columns[0], r))
        .collect();
    let got_cnts: Vec<Value> = (0..mixed_out.len)
        .map(|r| BatchToRowAdapter::extract_value(&mixed_out.columns[1], r))
        .collect();
    assert_eq!(got_keys.len(), 4);
    assert!(same_representation(&got_keys[0], &Value::Int(1)));
    assert!(same_representation(&got_keys[1], &Value::Int(2)));
    assert!(same_representation(&got_keys[2], &Value::Float(OrderedFloat(2.5))));
    assert!(same_representation(&got_keys[3], &Value::Float(OrderedFloat(-0.0))));
    assert_eq!(
        got_cnts,
        vec![Value::Int(2), Value::Int(1), Value::Int(1), Value::Int(1)]
    );

    // 5. Parallel merge between an Int64-mode worker and a Float64-mode worker must agree on hashes!
    let w_int = BatchGroupByOperator::new(
        Box::new(OneBatch {
            batch: Some(ColumnBatch {
                columns: vec![TypedColumn::Int64 {
                    data: PaddedVec::from_vec(vec![1, 2, 0]),
                    null: Bitmap::all_set(3),
                    missing: Bitmap::all_set(3),
                }],
                names: vec!["k".into()],
                selection: SelectionVector::All,
                len: 3,
            }),
            schema: BatchSchema {
                names: vec!["k".into()],
                types: vec![ColumnType::Mixed],
            },
        }),
        vec![path("k")],
        vec![aggs[0].clone()],
        Variables::new(),
        registry.clone(),
    )
    .consume_partial()
    .unwrap();
    let w_flt = BatchGroupByOperator::new(
        Box::new(OneBatch {
            batch: Some(ColumnBatch {
                columns: vec![TypedColumn::Float64 {
                    data: PaddedVec::from_vec(vec![1.0, -0.0, 3.5]),
                    null: Bitmap::all_set(3),
                    missing: Bitmap::all_set(3),
                }],
                names: vec!["k".into()],
                selection: SelectionVector::All,
                len: 3,
            }),
            schema: BatchSchema {
                names: vec!["k".into()],
                types: vec![ColumnType::Mixed],
            },
        }),
        vec![path("k")],
        vec![aggs[0].clone()],
        Variables::new(),
        registry,
    )
    .consume_partial()
    .unwrap();
    let merged_het = PartialAggregateState::finish_merged(vec![w_int, w_flt], 2, 0).unwrap();
    let het_rows = rows_of(&merged_het);
    assert_eq!(het_rows.len(), 4);
    assert!(same_representation(&het_rows[0][0], &Value::Int(1)));
    assert_eq!(het_rows[0][1], Value::Int(2));
    assert!(same_representation(&het_rows[1][0], &Value::Int(2)));
    assert_eq!(het_rows[1][1], Value::Int(1));
    assert!(same_representation(&het_rows[2][0], &Value::Int(0)));
    assert_eq!(het_rows[2][1], Value::Int(2));
    assert!(same_representation(&het_rows[3][0], &Value::Float(OrderedFloat(3.5))));
    assert_eq!(het_rows[3][1], Value::Int(1));
}

#[test]
fn test_groupby_single_key_int64_utf8_dict_fast_paths_preserve_order_and_spill() {
    use crate::execution::batch::PrecomputedBatchStream;
    use crate::execution::types::SumAggregate;
    use crate::simd::padded_vec::PaddedVec;

    let path = |name: &str| PathExpr::new(vec![PathSegment::AttrName(name.into())]);
    let registry = Arc::new(FunctionRegistry::new());
    let aggs = vec![
        NamedAggregate::new(Aggregate::Count(CountAggregate::new(), Named::Star), Some("cnt".into())),
        NamedAggregate::new(
            Aggregate::Sum(
                SumAggregate::new(),
                Named::Expression(Expression::Variable(path("v")), None),
            ),
            Some("s".into()),
        ),
    ];

    // 1. DictUtf8 with out-of-order dictionary codes must preserve exact first-occurrence row order!
    // Dictionary has ["alpha", "beta", "gamma"], rows reference codes [2, 0, 2, 1, 0] -> order MUST be gamma, alpha, beta!
    let dict_col = TypedColumn::DictUtf8 {
        dict_data: PaddedVec::from_vec(b"alphabetagamma".to_vec()),
        dict_offsets: PaddedVec::from_vec(vec![0, 5, 9, 14]),
        codes: PaddedVec::from_vec(vec![2, 0, 2, 1, 0]),
        null: Bitmap::all_set(5),
        missing: Bitmap::all_set(5),
    };
    let v_col = TypedColumn::Int64 {
        data: PaddedVec::from_vec(vec![10, 20, 30, 40, 50]),
        null: Bitmap::all_set(5),
        missing: Bitmap::all_set(5),
    };
    let dict_batch = ColumnBatch {
        columns: vec![dict_col, v_col],
        names: vec!["k".into(), "v".into()],
        selection: SelectionVector::All,
        len: 5,
    };
    let dict_state = BatchGroupByOperator::new(
        Box::new(OneBatch {
            batch: Some(dict_batch),
            schema: BatchSchema {
                names: vec!["k".into(), "v".into()],
                types: vec![ColumnType::Utf8, ColumnType::Int64],
            },
        }),
        vec![path("k")],
        aggs.clone(),
        Variables::new(),
        registry.clone(),
    )
    .consume_partial()
    .unwrap();
    let (dict_out, _) = dict_state.finish().unwrap();
    assert!(matches!(dict_out.columns[0], TypedColumn::Utf8 { .. }));
    let dict_rows = rows_of(&[(dict_out, MemoryReservation::default())]);
    assert_eq!(
        dict_rows,
        vec![
            vec![Value::String("gamma".into()), Value::Int(2), Value::Int(40)],
            vec![Value::String("alpha".into()), Value::Int(2), Value::Int(70)],
            vec![Value::String("beta".into()), Value::Int(1), Value::Int(40)],
        ]
    );

    // 2. Single-key Int64 spill under 192 KiB matches in-memory exact order & values.
    let make_int_batches = || -> Vec<ColumnBatch> {
        (0..4000usize)
            .collect::<Vec<_>>()
            .chunks(256)
            .map(|chunk| {
                let ks: Vec<i64> = chunk.iter().map(|&i| (i % 2500) as i64 - 1250).collect();
                let vs: Vec<i64> = chunk.iter().map(|&i| (i % 97) as i64).collect();
                ColumnBatch {
                    len: ks.len(),
                    columns: vec![
                        TypedColumn::Int64 {
                            null: Bitmap::all_set(ks.len()),
                            missing: Bitmap::all_set(ks.len()),
                            data: PaddedVec::from_vec(ks),
                        },
                        TypedColumn::Int64 {
                            null: Bitmap::all_set(vs.len()),
                            missing: Bitmap::all_set(vs.len()),
                            data: PaddedVec::from_vec(vs),
                        },
                    ],
                    names: vec!["k".into(), "v".into()],
                    selection: SelectionVector::All,
                }
            })
            .collect()
    };
    let run_int = |tracker: MemoryTracker| -> (Vec<Vec<Value>>, bool) {
        let mut op = BatchGroupByOperator::new(
            Box::new(PrecomputedBatchStream::new(
                make_int_batches(),
                BatchSchema {
                    names: vec!["k".into(), "v".into()],
                    types: vec![ColumnType::Int64, ColumnType::Int64],
                },
            )),
            vec![path("k")],
            aggs.clone(),
            Variables::new(),
            registry.clone(),
        )
        .with_memory_tracker(tracker);
        let mut rows = Vec::new();
        while let Some(batch) = op.next_batch().unwrap() {
            for r in 0..batch.len {
                rows.push(
                    batch
                        .columns
                        .iter()
                        .map(|c| BatchToRowAdapter::extract_value(c, r))
                        .collect(),
                );
            }
        }
        (rows, op.spilled.is_some())
    };
    let (expected, spilled_unbudgeted) = run_int(MemoryTracker::default());
    assert!(!spilled_unbudgeted);
    assert_eq!(expected.len(), 2500);
    let tracker = MemoryTracker::new(Some(192 * 1024));
    let (actual, spilled) = run_int(tracker.clone());
    assert!(spilled, "expected Int64 GROUP BY to spill under 192 KiB budget");
    assert_eq!(actual, expected);
    assert_eq!(tracker.used(), 0);
}

#[test]
fn batch_groupby_respects_column_scope_qualified_only_for_bare_names() {
    use crate::execution::batch::ColumnScope;
    use crate::execution::types::{Aggregate, Named, NamedAggregate, SumAggregate};
    use crate::simd::padded_vec::PaddedVec;

    let attr = |name: &str| PathExpr::new(vec![PathSegment::AttrName(name.into())]);

    let schema = BatchSchema {
        names: vec!["k".into(), "v".into(), "v".into()],
        types: vec![ColumnType::Int64, ColumnType::Int64, ColumnType::Int64],
    };
    let batch = ColumnBatch {
        len: 2,
        columns: vec![
            TypedColumn::Int64 {
                data: PaddedVec::from_vec(vec![1, 1]),
                null: Bitmap::all_set(2),
                missing: Bitmap::all_set(2),
            },
            // Bare column `v` with values 10, 20 (sum = 30)
            TypedColumn::Int64 {
                data: PaddedVec::from_vec(vec![10, 20]),
                null: Bitmap::all_set(2),
                missing: Bitmap::all_set(2),
            },
            // Qualified-only column `r.v` with values 100, 200 (must NOT shadow bare `v`!)
            TypedColumn::Int64 {
                data: PaddedVec::from_vec(vec![100, 200]),
                null: Bitmap::all_set(2),
                missing: Bitmap::all_set(2),
            },
        ],
        names: schema.names.clone(),
        selection: SelectionVector::All,
    };

    struct ScopedBatchStream {
        batch: Option<ColumnBatch>,
        schema: BatchSchema,
        scopes: Vec<ColumnScope>,
    }
    impl BatchStream for ScopedBatchStream {
        fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
            Ok(self.batch.take())
        }
        fn schema(&self) -> &BatchSchema {
            &self.schema
        }
        fn scopes(&self) -> &[ColumnScope] {
            &self.scopes
        }
        fn close(&self) {}
    }

    let child = ScopedBatchStream {
        batch: Some(batch),
        schema,
        scopes: vec![
            ColumnScope::BareOnly,
            ColumnScope::BareOnly,
            ColumnScope::QualifiedOnly { alias: "r".into() },
        ],
    };
    let mut op = BatchGroupByOperator::new(
        Box::new(child),
        vec![attr("k")],
        vec![NamedAggregate::new(
            Aggregate::Sum(
                SumAggregate::new(),
                Named::Expression(Expression::Variable(attr("v")), None),
            ),
            Some("s".into()),
        )],
        Variables::new(),
        Arc::new(FunctionRegistry::new()),
    );
    let out = op.next_batch().unwrap().unwrap();
    assert_eq!(out.len, 1);
    assert_eq!(BatchToRowAdapter::extract_value(&out.columns[0], 0), Value::Int(1));
    assert_eq!(
        BatchToRowAdapter::extract_value(&out.columns[1], 0),
        Value::Int(30),
        "bare SUM(v) must ignore QualifiedOnly(\"r\") column `v`"
    );
}
