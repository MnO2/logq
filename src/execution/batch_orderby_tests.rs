use super::*;
use crate::common::types::Value;
use crate::execution::prefix_sort::compare_values;
use crate::simd::padded_vec::PaddedVec;
use ordered_float::OrderedFloat;
use std::cmp;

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

fn mixed_source(values: Vec<Value>) -> Box<dyn BatchStream> {
    let len = values.len();
    Box::new(OneBatch {
        batch: Some(ColumnBatch {
            columns: vec![TypedColumn::Mixed {
                data: values,
                null: Bitmap::all_set(len),
                missing: Bitmap::all_set(len),
            }],
            names: vec!["x".into()],
            selection: SelectionVector::All,
            len,
        }),
        schema: BatchSchema {
            names: vec!["x".into()],
            types: vec![ColumnType::Mixed],
        },
    })
}

#[test]
fn full_sort_and_top_k_preserve_numeric_order_and_nullish_ties() {
    let two_pow_53: i64 = 1i64 << 53;
    let values = vec![
        Value::Null,
        Value::Int(3),
        Value::Float(OrderedFloat(1.5)),
        Value::Missing,
        Value::Float(OrderedFloat(-0.0)),
        Value::Int(0),
        Value::Int(two_pow_53 + 1),
        Value::Float(OrderedFloat(two_pow_53 as f64)),
        Value::Float(OrderedFloat(9_223_372_036_854_775_808.0)),
        Value::Int(i64::MAX),
    ];
    let expected = vec![
        Value::Float(OrderedFloat(-0.0)),
        Value::Int(0),
        Value::Float(OrderedFloat(1.5)),
        Value::Int(3),
        Value::Float(OrderedFloat(two_pow_53 as f64)),
        Value::Int(two_pow_53 + 1),
        Value::Int(i64::MAX),
        Value::Float(OrderedFloat(9_223_372_036_854_775_808.0)),
        Value::Null,
        Value::Missing,
    ];
    for limit in [None, Some(values.len())] {
        let mut op = BatchOrderByOperator::with_limit(
            mixed_source(values.clone()),
            vec![PathExpr::new(vec![PathSegment::AttrName("x".into())])],
            vec![Ordering::Asc],
            limit,
        );
        let batch = op.next_batch().unwrap().unwrap();
        let output: Vec<_> = (0..batch.len)
            .map(|row| BatchToRowAdapter::extract_value(&batch.columns[0], row))
            .collect();
        assert_eq!(output, expected, "limit {limit:?}");
    }
    assert_eq!(compare_values(&Value::Null, &Value::Missing), cmp::Ordering::Equal);
    assert_eq!(compare_values(&Value::Missing, &Value::Null), cmp::Ordering::Equal);
}

#[test]
fn full_sort_moves_string_payloads_across_output_batches() {
    let values: Vec<Value> = (0..BATCH_SIZE + 3)
        .rev()
        .map(|i| Value::String(format!("{i:06}-{}", "payload".repeat(20)).into()))
        .collect();
    let original_pointers: std::collections::HashMap<String, *const u8> = values
        .iter()
        .map(|v| {
            let Value::String(s) = v else { unreachable!() };
            (s.to_string(), s.as_ptr())
        })
        .collect();
    let mut op = BatchOrderByOperator::new(
        mixed_source(values),
        vec![PathExpr::new(vec![PathSegment::AttrName("x".into())])],
        vec![Ordering::Asc],
    );
    let mut output = Vec::new();
    while let Some(batch) = op.next_batch().unwrap() {
        let TypedColumn::Mixed { data, .. } = batch.columns.into_iter().next().unwrap() else {
            unreachable!()
        };
        for value in data {
            let Value::String(s) = value else { unreachable!() };
            assert_eq!(
                s.as_ptr(),
                original_pointers[&s.to_string()],
                "sort cloned a string payload"
            );
            output.push(s);
        }
    }
    assert_eq!(output.len(), BATCH_SIZE + 3);
    assert!(output.windows(2).all(|pair| pair[0] <= pair[1]));
}

#[test]
fn both_sort_strategies_honor_a_shared_budget_and_release_on_drop() {
    use crate::execution::memory::{MemoryReservation, MemoryTracker};
    for limit in [None, Some(2)] {
        let tracker = MemoryTracker::new(Some(4096));
        let mut other = MemoryReservation::new(tracker.clone());
        other.add(4000).unwrap();
        let values = vec![
            Value::String("a".repeat(256).into()),
            Value::String("b".repeat(256).into()),
        ];
        let mut op = BatchOrderByOperator::with_limit(
            mixed_source(values),
            vec![PathExpr::new(vec![PathSegment::AttrName("x".into())])],
            vec![Ordering::Asc],
            limit,
        )
        .with_memory_tracker(tracker.clone());
        assert!(matches!(
            op.next_batch(),
            Err(crate::execution::types::StreamError::MemoryBudgetExceeded)
        ));
        drop(op);
        assert_eq!(tracker.used(), 4000);
        drop(other);
        assert_eq!(tracker.used(), 0);
    }
}

/// Batches of `(key, ordinal)` rows whose keys repeat, so ties cross batch and run borders.
struct Batches {
    batches: std::collections::VecDeque<ColumnBatch>,
    schema: BatchSchema,
}

impl BatchStream for Batches {
    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        Ok(self.batches.pop_front())
    }
    fn schema(&self) -> &BatchSchema {
        &self.schema
    }
    fn close(&self) {}
}

fn keyed_source(rows: usize, per_batch: usize, payload: usize) -> (Box<dyn BatchStream>, Vec<(Value, i64)>) {
    let key = |row: usize| match row % 7 {
        0 => Value::Null,
        1 => Value::Missing,
        2 => Value::Float(OrderedFloat((row % 3) as f64)),
        3 => Value::String(format!("{}{}", "p".repeat(payload), row % 4).into()),
        _ => Value::Int((row % 5) as i64),
    };
    let all: Vec<(Value, i64)> = (0..rows).map(|row| (key(row), row as i64)).collect();
    let names = vec!["k".to_string(), "id".to_string()];
    let batches = all
        .chunks(per_batch)
        .map(|chunk| ColumnBatch {
            columns: vec![
                TypedColumn::Mixed {
                    data: chunk.iter().map(|(key, _)| key.clone()).collect(),
                    null: Bitmap::all_set(chunk.len()),
                    missing: Bitmap::all_set(chunk.len()),
                },
                TypedColumn::Int64 {
                    data: PaddedVec::from_vec(chunk.iter().map(|(_, id)| *id).collect()),
                    null: Bitmap::all_set(chunk.len()),
                    missing: Bitmap::all_set(chunk.len()),
                },
            ],
            names: names.clone(),
            selection: SelectionVector::All,
            len: chunk.len(),
        })
        .collect();
    let schema = BatchSchema {
        names,
        types: vec![ColumnType::Mixed, ColumnType::Int64],
    };
    (Box::new(Batches { batches, schema }), all)
}

fn drain_ids(op: &mut BatchOrderByOperator) -> StreamResult<Vec<i64>> {
    let mut ids = Vec::new();
    while let Some(batch) = op.next_batch()? {
        assert!(batch.len <= BATCH_SIZE);
        for row in 0..batch.len {
            let Value::Int(id) = BatchToRowAdapter::extract_value(&batch.columns[1], row) else {
                panic!("the ordinal column holds integers")
            };
            ids.push(id);
        }
    }
    Ok(ids)
}

fn order_by_k(source: Box<dyn BatchStream>, ordering: Ordering) -> BatchOrderByOperator {
    BatchOrderByOperator::new(
        source,
        vec![PathExpr::new(vec![PathSegment::AttrName("k".into())])],
        vec![ordering],
    )
}

/// Spilling a run every few rows and merging — with one merge or with the extra passes a
/// small fan-in needs — returns exactly the in-memory stable sort.
#[test]
fn spilled_runs_merge_to_the_in_memory_stable_sort() {
    for ordering in [Ordering::Asc, Ordering::Desc] {
        let (source, rows) = keyed_source(5000, 700, 2);
        let mut expected: Vec<&(Value, i64)> = rows.iter().collect();
        expected.sort_by(|left, right| {
            let order = compare_values(&left.0, &right.0);
            if ordering == Ordering::Desc {
                order.reverse()
            } else {
                order
            }
        });
        let expected: Vec<i64> = expected.into_iter().map(|(_, id)| *id).collect();
        assert_eq!(drain_ids(&mut order_by_k(source, ordering)).unwrap(), expected);

        for (run_rows, fan_in) in [(1, None), (3, Some(2)), (64, Some(3)), (999, None), (10_000, None)] {
            let (source, _) = keyed_source(5000, 700, 2);
            let mut op = order_by_k(source, ordering).with_spill_hook(SpillHook {
                run_rows: Some(run_rows),
                fan_in,
            });
            assert_eq!(
                drain_ids(&mut op).unwrap(),
                expected,
                "runs of {run_rows} rows, fan-in {fan_in:?}"
            );
            assert_eq!(op.merged.is_some(), run_rows < 5000);
        }
    }
}

/// With several threads and enough batches the output is gathered ahead by workers: same
/// rows, same order, also when the consumer stops early.
#[test]
fn parallel_gather_emits_the_serial_output_in_order() {
    use crate::execution::memory::MemoryTracker;
    let rows = PARALLEL_GATHER_MIN_BATCHES * BATCH_SIZE + 37;
    let (source, _) = keyed_source(rows, 900, 30);
    let serial = drain_ids(&mut order_by_k(source, Ordering::Desc)).unwrap();
    assert_eq!(serial.len(), rows);

    let tracker = MemoryTracker::new(Some(1 << 30));
    let (source, _) = keyed_source(rows, 900, 30);
    let mut op = order_by_k(source, Ordering::Desc)
        .with_threads(4)
        .with_memory_tracker(tracker.clone());
    assert_eq!(drain_ids(&mut op).unwrap(), serial);
    assert!(matches!(op.sorted, Some(SortedRows::Parallel { .. })));
    assert!(op.next_batch().unwrap().is_none());
    drop(op);
    assert_eq!(tracker.used(), 0);

    // Stopping after one batch leaves workers mid-flight; dropping the operator ends them.
    let (source, _) = keyed_source(rows, 900, 30);
    let mut op = order_by_k(source, Ordering::Desc).with_threads(4);
    let first = op.next_batch().unwrap().unwrap();
    assert_eq!(first.len, BATCH_SIZE);
    drop(op);
}

/// A budget far below the retained rows spills instead of failing, charges only the merge
/// buffers while emitting, and releases everything when dropped.
#[test]
fn a_budget_below_the_input_spills_and_stays_within_the_tracker() {
    use crate::execution::memory::MemoryTracker;
    let (source, rows) = keyed_source(20_000, 1000, 40);
    let mut expected: Vec<&(Value, i64)> = rows.iter().collect();
    expected.sort_by(|left, right| compare_values(&left.0, &right.0));
    let expected: Vec<i64> = expected.into_iter().map(|(_, id)| *id).collect();

    let limit = 256 * 1024;
    let tracker = MemoryTracker::new(Some(limit));
    let mut op = order_by_k(source, Ordering::Asc).with_memory_tracker(tracker.clone());
    let first = op.next_batch().unwrap().unwrap();
    assert!(op.merged.is_some(), "the rows did not fit and were spilled");
    assert!(tracker.used() > 0 && tracker.used() <= limit);
    let mut ids: Vec<i64> = (0..first.len)
        .map(|row| match BatchToRowAdapter::extract_value(&first.columns[1], row) {
            Value::Int(id) => id,
            other => panic!("unexpected {other:?}"),
        })
        .collect();
    ids.extend(drain_ids(&mut op).unwrap());
    assert_eq!(ids, expected);
    drop(op);
    assert_eq!(tracker.used(), 0);

    // The same rows fit a generous budget and are sorted in memory.
    let (source, _) = keyed_source(20_000, 1000, 40);
    let tracker = MemoryTracker::new(Some(64 * 1024 * 1024));
    let mut op = order_by_k(source, Ordering::Asc).with_memory_tracker(tracker.clone());
    assert_eq!(drain_ids(&mut op).unwrap(), expected);
    assert!(op.merged.is_none());
}

#[test]
fn sorted_output_remains_conservatively_charged_until_operator_drop() {
    use crate::execution::memory::MemoryTracker;
    let tracker = MemoryTracker::new(Some(4096));
    let mut op = BatchOrderByOperator::new(
        mixed_source(vec![Value::Int(3), Value::Int(1)]),
        vec![PathExpr::new(vec![PathSegment::AttrName("x".into())])],
        vec![Ordering::Asc],
    )
    .with_memory_tracker(tracker.clone());
    let batch = op.next_batch().unwrap().unwrap();
    assert!(tracker.used() > 0);
    drop(batch);
    assert!(tracker.used() > 0);
    drop(op);
    assert_eq!(tracker.used(), 0);
}

#[test]
fn test_order_by_int_asc() {
    let col = TypedColumn::Int64 {
        data: PaddedVec::from_vec(vec![30, 10, 20]),
        null: Bitmap::all_set(3),
        missing: Bitmap::all_set(3),
    };
    let batch = ColumnBatch {
        columns: vec![col],
        names: vec!["x".to_string()],
        selection: SelectionVector::All,
        len: 3,
    };
    let schema = BatchSchema {
        names: vec!["x".to_string()],
        types: vec![ColumnType::Int64],
    };

    let sort_col = PathExpr::new(vec![PathSegment::AttrName("x".to_string())]);
    let mut op = BatchOrderByOperator::new(
        Box::new(OneBatch {
            batch: Some(batch),
            schema,
        }),
        vec![sort_col],
        vec![Ordering::Asc],
    );

    let result = op.next_batch().unwrap().unwrap();
    assert_eq!(result.len, 3);
    let v0 = BatchToRowAdapter::extract_value(&result.columns[0], 0);
    let v1 = BatchToRowAdapter::extract_value(&result.columns[0], 1);
    let v2 = BatchToRowAdapter::extract_value(&result.columns[0], 2);
    assert_eq!(v0, Value::Int(10));
    assert_eq!(v1, Value::Int(20));
    assert_eq!(v2, Value::Int(30));

    assert!(op.next_batch().unwrap().is_none());
}

#[test]
fn test_top_n_retains_only_the_requested_rows() {
    let values: Vec<i64> = (1..=100).rev().collect();
    let col = TypedColumn::Int64 {
        data: PaddedVec::from_vec(values),
        null: Bitmap::all_set(100),
        missing: Bitmap::all_set(100),
    };
    let batch = ColumnBatch {
        columns: vec![col],
        names: vec!["x".to_string()],
        selection: SelectionVector::All,
        len: 100,
    };
    let schema = BatchSchema {
        names: vec!["x".to_string()],
        types: vec![ColumnType::Int64],
    };
    let sort_col = PathExpr::new(vec![PathSegment::AttrName("x".to_string())]);
    let mut op = BatchOrderByOperator::new_top_n(
        Box::new(OneBatch {
            batch: Some(batch),
            schema,
        }),
        vec![sort_col],
        vec![Ordering::Asc],
        3,
    );

    let result = op.next_batch().unwrap().unwrap();
    assert_eq!(op.peak_retained_rows(), 3);
    assert_eq!(result.len, 3);
    let values: Vec<_> = (0..3)
        .map(|row| BatchToRowAdapter::extract_value(&result.columns[0], row))
        .collect();
    assert_eq!(values, vec![Value::Int(1), Value::Int(2), Value::Int(3)]);
}

#[test]
fn test_order_by_int_desc() {
    let col = TypedColumn::Int64 {
        data: PaddedVec::from_vec(vec![30, 10, 20]),
        null: Bitmap::all_set(3),
        missing: Bitmap::all_set(3),
    };
    let batch = ColumnBatch {
        columns: vec![col],
        names: vec!["x".to_string()],
        selection: SelectionVector::All,
        len: 3,
    };
    let schema = BatchSchema {
        names: vec!["x".to_string()],
        types: vec![ColumnType::Int64],
    };

    let sort_col = PathExpr::new(vec![PathSegment::AttrName("x".to_string())]);
    let mut op = BatchOrderByOperator::new(
        Box::new(OneBatch {
            batch: Some(batch),
            schema,
        }),
        vec![sort_col],
        vec![Ordering::Desc],
    );

    let result = op.next_batch().unwrap().unwrap();
    let v0 = BatchToRowAdapter::extract_value(&result.columns[0], 0);
    let v1 = BatchToRowAdapter::extract_value(&result.columns[0], 1);
    let v2 = BatchToRowAdapter::extract_value(&result.columns[0], 2);
    assert_eq!(v0, Value::Int(30));
    assert_eq!(v1, Value::Int(20));
    assert_eq!(v2, Value::Int(10));
}

#[test]
fn test_order_by_respects_selection() {
    let col = TypedColumn::Int64 {
        data: PaddedVec::from_vec(vec![30, 10, 20, 40]),
        null: Bitmap::all_set(4),
        missing: Bitmap::all_set(4),
    };
    let mut sel = Bitmap::all_unset(4);
    sel.set(0);
    sel.set(2);
    sel.set(3);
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

    let sort_col = PathExpr::new(vec![PathSegment::AttrName("x".to_string())]);
    let mut op = BatchOrderByOperator::new(
        Box::new(OneBatch {
            batch: Some(batch),
            schema,
        }),
        vec![sort_col],
        vec![Ordering::Asc],
    );

    let result = op.next_batch().unwrap().unwrap();
    assert_eq!(result.len, 3); // only 3 active rows
    let v0 = BatchToRowAdapter::extract_value(&result.columns[0], 0);
    let v1 = BatchToRowAdapter::extract_value(&result.columns[0], 1);
    let v2 = BatchToRowAdapter::extract_value(&result.columns[0], 2);
    assert_eq!(v0, Value::Int(20));
    assert_eq!(v1, Value::Int(30));
    assert_eq!(v2, Value::Int(40));
}

#[test]
fn test_order_by_empty() {
    let schema = BatchSchema {
        names: vec!["x".to_string()],
        types: vec![ColumnType::Int64],
    };
    struct Empty {
        schema: BatchSchema,
    }
    impl BatchStream for Empty {
        fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
            Ok(None)
        }
        fn schema(&self) -> &BatchSchema {
            &self.schema
        }
        fn close(&self) {}
    }

    let sort_col = PathExpr::new(vec![PathSegment::AttrName("x".to_string())]);
    let mut op = BatchOrderByOperator::new(Box::new(Empty { schema }), vec![sort_col], vec![Ordering::Asc]);

    assert!(op.next_batch().unwrap().is_none());
}
