use super::*;
use crate::common::types::Value;
use crate::simd::padded_vec::PaddedVec;

struct MultiBatch {
    batches: Vec<ColumnBatch>,
    idx: usize,
    schema: BatchSchema,
}

impl BatchStream for MultiBatch {
    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        if self.idx < self.batches.len() {
            let i = self.idx;
            self.idx += 1;
            let batch = std::mem::replace(
                &mut self.batches[i],
                ColumnBatch {
                    columns: Vec::new(),
                    names: Vec::new(),
                    selection: SelectionVector::All,
                    len: 0,
                },
            );
            Ok(Some(batch))
        } else {
            Ok(None)
        }
    }
    fn schema(&self) -> &BatchSchema {
        &self.schema
    }
    fn close(&self) {}
}

fn mixed_source(values: Vec<Value>) -> Box<dyn BatchStream> {
    let len = values.len();
    Box::new(MultiBatch {
        batches: vec![ColumnBatch {
            columns: vec![TypedColumn::Mixed {
                data: values,
                null: Bitmap::all_set(len),
                missing: Bitmap::all_set(len),
            }],
            names: vec!["x".into()],
            selection: SelectionVector::All,
            len,
        }],
        idx: 0,
        schema: BatchSchema {
            names: vec!["x".into()],
            types: vec![ColumnType::Mixed],
        },
    })
}

#[test]
fn distinct_preserves_datetime_precision_and_complex_value_types() {
    let first = Value::DateTime(chrono::DateTime::parse_from_rfc3339("2026-01-01T00:00:00.000000001Z").unwrap());
    let second = Value::DateTime(chrono::DateTime::parse_from_rfc3339("2026-01-01T00:00:00.000000002Z").unwrap());
    let array = Value::Array(vec![Value::Int(1)]);
    let string = Value::String(format!("{array:?}").into());
    let mut op = BatchDistinctOperator::new(mixed_source(vec![
        first.clone(),
        second,
        first,
        array.clone(),
        string,
        array,
    ]));
    let batch = op.next_batch().unwrap().unwrap();
    assert_eq!(batch.selection.count_active(batch.len), 4);
}

#[test]
fn distinct_charges_unique_keys_and_releases_its_share_on_failure() {
    use crate::execution::memory::{MemoryReservation, MemoryTracker};
    let tracker = MemoryTracker::new(Some(4096));
    let mut other = MemoryReservation::new(tracker.clone());
    other.add(4000).unwrap();
    let mut op = BatchDistinctOperator::new(mixed_source(vec![Value::String("x".repeat(256).into())]))
        .with_memory_tracker(tracker.clone());
    assert!(matches!(
        op.next_batch(),
        Err(crate::execution::types::StreamError::MemoryBudgetExceeded)
    ));
    drop(op);
    assert_eq!(tracker.used(), 4000);
}

#[test]
fn duplicate_only_batches_do_not_accumulate_more_budget() {
    use crate::execution::memory::MemoryTracker;
    let mut source = mixed_source(vec![Value::Int(1)]);
    let first = source.next_batch().unwrap().unwrap();
    let mut source = mixed_source(vec![Value::Int(1); 200]);
    let repeated = source.next_batch().unwrap().unwrap();
    let mut source = mixed_source(vec![Value::Int(2)]);
    let second = source.next_batch().unwrap().unwrap();
    let tracker = MemoryTracker::new(Some(4096));
    let mut op = BatchDistinctOperator::new(Box::new(MultiBatch {
        batches: vec![first, repeated, second],
        idx: 0,
        schema: source.schema().clone(),
    }))
    .with_memory_tracker(tracker.clone());
    let output = op.next_batch().unwrap().unwrap();
    let used = tracker.used();
    let key_bytes = op.memory.bytes();
    assert!(used > key_bytes && key_bytes > 0);
    drop(output);
    // The 200-row duplicate batch is skipped with zero key-budget growth; only `second` charges
    // one additional key (and replaces the previous output-batch reservation).
    let output = op.next_batch().unwrap().unwrap();
    assert_eq!(op.memory.bytes(), key_bytes * 2);
    assert_eq!(tracker.used(), used + key_bytes);
    drop(output);
    assert!(op.next_batch().unwrap().is_none());
    // EOF eagerly releases both the seen-key table and the last output-batch charge.
    assert_eq!(tracker.used(), 0);
    drop(op);
    assert_eq!(tracker.used(), 0);
}

#[test]
fn test_distinct_removes_duplicates() {
    // [10, 20, 10, 30, 20]
    let col = TypedColumn::Int64 {
        data: PaddedVec::from_vec(vec![10, 20, 10, 30, 20]),
        null: Bitmap::all_set(5),
        missing: Bitmap::all_set(5),
    };
    let batch = ColumnBatch {
        columns: vec![col],
        names: vec!["x".to_string()],
        selection: SelectionVector::All,
        len: 5,
    };
    let schema = BatchSchema {
        names: vec!["x".to_string()],
        types: vec![ColumnType::Int64],
    };

    let mut op = BatchDistinctOperator::new(Box::new(MultiBatch {
        batches: vec![batch],
        idx: 0,
        schema,
    }));

    let result = op.next_batch().unwrap().unwrap();
    // Should have 3 unique rows: 10, 20, 30
    let mut values = Vec::new();
    for row in 0..result.len {
        if result.selection.is_active(row, result.len) {
            values.push(BatchToRowAdapter::extract_value(&result.columns[0], row));
        }
    }
    assert_eq!(values.len(), 3);
    assert_eq!(values[0], Value::Int(10));
    assert_eq!(values[1], Value::Int(20));
    assert_eq!(values[2], Value::Int(30));
}

#[test]
fn test_distinct_across_batches() {
    let col1 = TypedColumn::Int64 {
        data: PaddedVec::from_vec(vec![10, 20]),
        null: Bitmap::all_set(2),
        missing: Bitmap::all_set(2),
    };
    let batch1 = ColumnBatch {
        columns: vec![col1],
        names: vec!["x".to_string()],
        selection: SelectionVector::All,
        len: 2,
    };

    let col2 = TypedColumn::Int64 {
        data: PaddedVec::from_vec(vec![20, 30]),
        null: Bitmap::all_set(2),
        missing: Bitmap::all_set(2),
    };
    let batch2 = ColumnBatch {
        columns: vec![col2],
        names: vec!["x".to_string()],
        selection: SelectionVector::All,
        len: 2,
    };

    let schema = BatchSchema {
        names: vec!["x".to_string()],
        types: vec![ColumnType::Int64],
    };

    let mut op = BatchDistinctOperator::new(Box::new(MultiBatch {
        batches: vec![batch1, batch2],
        idx: 0,
        schema,
    }));

    // First batch: both 10, 20 are new
    let r1 = op.next_batch().unwrap().unwrap();
    let mut v1 = Vec::new();
    for row in 0..r1.len {
        if r1.selection.is_active(row, r1.len) {
            v1.push(BatchToRowAdapter::extract_value(&r1.columns[0], row));
        }
    }
    assert_eq!(v1, vec![Value::Int(10), Value::Int(20)]);

    // Second batch: 20 is duplicate, only 30 is new
    let r2 = op.next_batch().unwrap().unwrap();
    let mut v2 = Vec::new();
    for row in 0..r2.len {
        if r2.selection.is_active(row, r2.len) {
            v2.push(BatchToRowAdapter::extract_value(&r2.columns[0], row));
        }
    }
    assert_eq!(v2, vec![Value::Int(30)]);

    assert!(op.next_batch().unwrap().is_none());
}

#[test]
fn test_distinct_all_duplicates_skips_batch() {
    let col1 = TypedColumn::Int64 {
        data: PaddedVec::from_vec(vec![10, 20]),
        null: Bitmap::all_set(2),
        missing: Bitmap::all_set(2),
    };
    let batch1 = ColumnBatch {
        columns: vec![col1],
        names: vec!["x".to_string()],
        selection: SelectionVector::All,
        len: 2,
    };

    // Second batch has only duplicates
    let col2 = TypedColumn::Int64 {
        data: PaddedVec::from_vec(vec![10, 20]),
        null: Bitmap::all_set(2),
        missing: Bitmap::all_set(2),
    };
    let batch2 = ColumnBatch {
        columns: vec![col2],
        names: vec!["x".to_string()],
        selection: SelectionVector::All,
        len: 2,
    };

    // Third batch has one new value
    let col3 = TypedColumn::Int64 {
        data: PaddedVec::from_vec(vec![10, 30]),
        null: Bitmap::all_set(2),
        missing: Bitmap::all_set(2),
    };
    let batch3 = ColumnBatch {
        columns: vec![col3],
        names: vec!["x".to_string()],
        selection: SelectionVector::All,
        len: 2,
    };

    let schema = BatchSchema {
        names: vec!["x".to_string()],
        types: vec![ColumnType::Int64],
    };

    let mut op = BatchDistinctOperator::new(Box::new(MultiBatch {
        batches: vec![batch1, batch2, batch3],
        idx: 0,
        schema,
    }));

    let r1 = op.next_batch().unwrap().unwrap();
    assert_eq!(r1.len, 2); // both active

    // batch2 is all duplicates — should be skipped, returning batch3
    let r3 = op.next_batch().unwrap().unwrap();
    let mut v3 = Vec::new();
    for row in 0..r3.len {
        if r3.selection.is_active(row, r3.len) {
            v3.push(BatchToRowAdapter::extract_value(&r3.columns[0], row));
        }
    }
    assert_eq!(v3, vec![Value::Int(30)]);

    assert!(op.next_batch().unwrap().is_none());
}

/// Recursively normalize `Value::Missing` to `Value::Null` for canonical PartiQL §11.1.1
/// DISTINCT/set-operation equality while preserving the original first-occurrence row values.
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

/// The reference DISTINCT: first occurrences under PartiQL §11.1.1 grouping/set equality
/// (`NULL` and `MISSING` unify while preserving the first occurrence's value verbatim).
fn reference_distinct(batches: &[ColumnBatch]) -> Vec<Vec<Value>> {
    let mut seen = std::collections::HashSet::new();
    let mut rows = Vec::new();
    for batch in batches {
        for row in (0..batch.len).filter(|&row| batch.selection.is_active(row, batch.len)) {
            let values: Vec<Value> = batch
                .columns
                .iter()
                .map(|column| BatchToRowAdapter::extract_value(column, row))
                .collect();
            let key: Vec<Value> = values.iter().map(normalize_absent).collect();
            if seen.insert(key) {
                rows.push(values);
            }
        }
    }
    rows
}

fn distinct_rows(batches: Vec<ColumnBatch>) -> Vec<Vec<Value>> {
    let schema = BatchSchema {
        names: batches.first().map_or_else(Vec::new, |batch| batch.names.clone()),
        types: batches
            .first()
            .map_or_else(Vec::new, |batch| vec![ColumnType::Mixed; batch.columns.len()]),
    };
    let mut op = BatchDistinctOperator::new(Box::new(MultiBatch {
        batches,
        idx: 0,
        schema,
    }));
    let mut rows = Vec::new();
    while let Some(batch) = op.next_batch().unwrap() {
        for row in (0..batch.len).filter(|&row| batch.selection.is_active(row, batch.len)) {
            rows.push(
                batch
                    .columns
                    .iter()
                    .map(|column| BatchToRowAdapter::extract_value(column, row))
                    .collect(),
            );
        }
    }
    rows
}

fn mixed(values: Vec<Value>) -> TypedColumn {
    let len = values.len();
    let mut null = Bitmap::all_set(len);
    let mut missing = Bitmap::all_set(len);
    for (row, value) in values.iter().enumerate() {
        match value {
            Value::Null => null.unset(row),
            Value::Missing => missing.unset(row),
            _ => {}
        }
    }
    TypedColumn::Mixed {
        data: values,
        null,
        missing,
    }
}

fn batch(len: usize, columns: Vec<TypedColumn>, inactive: &[usize]) -> ColumnBatch {
    let selection = if inactive.is_empty() {
        SelectionVector::All
    } else {
        let mut active = Bitmap::all_set(len);
        for &row in inactive {
            active.unset(row);
        }
        SelectionVector::Bitmap(active)
    };
    ColumnBatch {
        names: (0..columns.len()).map(|index| format!("c{index}")).collect(),
        columns,
        selection,
        len,
    }
}

fn date_time(text: &str) -> Value {
    Value::DateTime(chrono::DateTime::parse_from_rfc3339(text).unwrap())
}

/// The same values in every column representation a scan produces: one row's key must
/// equal another's exactly when their extracted `Value`s are equal.
fn typed_batches() -> Vec<ColumnBatch> {
    use crate::execution::json_batch_scan::typed_column;
    let float = |value: f64| Value::Float(ordered_float::OrderedFloat(value));
    let string = |text: &str| Value::String(text.into());
    let dictionary = {
        let words: [&[u8]; 3] = [b"a", b"b", b"\xffa"];
        let mut offsets = vec![0u32];
        let mut data = Vec::new();
        for word in words {
            data.extend_from_slice(word);
            offsets.push(data.len() as u32);
        }
        let mut null = Bitmap::all_set(8);
        null.unset(6);
        let mut missing = Bitmap::all_set(8);
        missing.unset(7);
        TypedColumn::DictUtf8 {
            dict_data: PaddedVec::from_vec(data),
            dict_offsets: PaddedVec::from_vec(offsets),
            codes: PaddedVec::from_vec(vec![0, 1, 0, 2, 2, 1, 0, 0]),
            null,
            missing,
        }
    };
    let utf8 = {
        let words: [&[u8]; 8] = [b"a", b"", b"\xffa", b"\xef\xbf\xbda", b"b", b"a", b"", b""];
        let mut offsets = vec![0u32];
        let mut data = Vec::new();
        for word in words {
            data.extend_from_slice(word);
            offsets.push(data.len() as u32);
        }
        let mut null = Bitmap::all_set(8);
        null.unset(6);
        let mut missing = Bitmap::all_set(8);
        missing.unset(7);
        TypedColumn::Utf8 {
            data: PaddedVec::from_vec(data),
            offsets: PaddedVec::from_vec(offsets),
            null,
            missing,
        }
    };
    let micros = {
        let mut null = Bitmap::all_set(6);
        null.unset(4);
        let mut missing = Bitmap::all_set(6);
        missing.unset(5);
        TypedColumn::DateTime {
            data: PaddedVec::from_vec(vec![0, 1_000_000, 0, 1, 0, 0]),
            null,
            missing,
        }
    };
    vec![
        batch(
            8,
            vec![
                typed_column(vec![
                    Value::Int(1),
                    Value::Int(2),
                    Value::Int(1),
                    Value::Int(0),
                    Value::Null,
                    Value::Missing,
                    Value::Int(9),
                    Value::Int(1),
                ]),
                utf8,
            ],
            &[6],
        ),
        batch(
            8,
            vec![
                mixed(vec![
                    Value::Int(1),
                    float(1.0),
                    Value::Int(1),
                    Value::Null,
                    Value::Missing,
                    Value::Int(0),
                    float(-0.0),
                    Value::Int(2),
                ]),
                dictionary,
            ],
            &[],
        ),
        batch(
            8,
            vec![
                typed_column(vec![
                    float(1.0),
                    float(-0.0),
                    float(0.0),
                    float(f64::NAN),
                    float(f64::from_bits(0x7ff8_0000_0000_0001)),
                    float(-f64::NAN),
                    Value::Null,
                    float(2.5),
                ]),
                mixed(vec![
                    string("a"),
                    string("a"),
                    string("a"),
                    string("q"),
                    string("q"),
                    string("q"),
                    Value::Null,
                    Value::Missing,
                ]),
            ],
            &[7],
        ),
        batch(
            6,
            vec![
                typed_column(vec![
                    Value::Boolean(true),
                    Value::Boolean(false),
                    Value::Boolean(true),
                    Value::Null,
                    Value::Missing,
                    Value::Boolean(false),
                ]),
                micros,
            ],
            &[],
        ),
        batch(
            6,
            vec![
                mixed(vec![
                    Value::Boolean(true),
                    string("true"),
                    Value::Boolean(true),
                    Value::Boolean(true),
                    Value::Boolean(true),
                    Value::Boolean(true),
                ]),
                mixed(vec![
                    // The epoch again, at another offset: the same instant.
                    date_time("1970-01-01T02:00:00+02:00"),
                    date_time("1970-01-01T00:00:00Z"),
                    date_time("1970-01-01T00:00:00.000000001Z"),
                    date_time("1969-12-31T19:00:00.000001-05:00"),
                    string("1970-01-01T00:00:00Z"),
                    date_time("1970-01-01T00:00:01.000000000Z"),
                ]),
            ],
            &[],
        ),
    ]
}

#[test]
fn distinct_keys_agree_with_value_equality_across_column_representations() {
    let expected = reference_distinct(&typed_batches());
    assert_eq!(distinct_rows(typed_batches()), expected);
    // Under PartiQL §11.1.1 & unified numeric equality, NULL and MISSING unify (keeping first
    // occurrence), Float(1.0) merges with Int(1) when paired with "a", -0.0 equals 0.0, all
    // NaNs collapse to one value, and the epoch at +02:00 equals UTC.
    // Kept apart: a string and the value it spells, and instants that differ by one nanosecond.
    // Invalid UTF-8 equals its lossy decoding.
    assert_eq!(expected.len(), 24);
}

fn value_pool() -> Vec<Value> {
    let float = |value: f64| Value::Float(ordered_float::OrderedFloat(value));
    let string = |text: &str| Value::String(text.into());
    let object = |fields: &[(&str, Value)]| {
        let mut map = linked_hash_map::LinkedHashMap::new();
        for (name, value) in fields {
            map.insert(name.to_string(), value.clone());
        }
        Value::Object(Box::new(map))
    };
    vec![
        Value::Int(0),
        Value::Int(1),
        float(0.0),
        float(-0.0),
        float(1.0),
        float(f64::NAN),
        float(-f64::NAN),
        Value::Boolean(true),
        string(""),
        string("1"),
        string("true"),
        string("[Int(1)]"),
        Value::Null,
        Value::Missing,
        date_time("2026-01-01T00:00:00Z"),
        date_time("2026-01-01T01:00:00+01:00"),
        date_time("2026-01-01T00:00:00.000000001Z"),
        Value::Array(vec![Value::Int(1)]),
        Value::Array(vec![float(1.0)]),
        Value::Array(vec![]),
        object(&[("a", Value::Int(1)), ("b", Value::Null)]),
        object(&[("b", Value::Null), ("a", Value::Int(1))]),
        object(&[("a", Value::Int(1)), ("b", Value::Missing)]),
        Value::HttpRequest(Box::new(crate::common::types::HttpRequest {
            http_method: "GET".into(),
            url_raw: "/a".into(),
            http_version: "HTTP/1.1".into(),
        })),
        Value::Host(Box::new(crate::common::types::Host {
            hostname: "/a".into(),
            port: 80,
        })),
    ]
}

proptest::proptest! {
    #[test]
    fn distinct_agrees_with_value_equality_on_random_batches(
        rows in proptest::collection::vec((0usize..25, 0usize..25, proptest::bool::weighted(0.15)), 0..80),
        batch_rows in 1usize..17,
    ) {
        let pool = value_pool();
        let batches = || -> Vec<ColumnBatch> {
            rows.chunks(batch_rows)
                .map(|chunk| {
                    let inactive: Vec<usize> = chunk
                        .iter()
                        .enumerate()
                        .filter(|(_, row)| row.2)
                        .map(|(index, _)| index)
                        .collect();
                    batch(
                        chunk.len(),
                        vec![
                            mixed(chunk.iter().map(|row| pool[row.0].clone()).collect()),
                            mixed(chunk.iter().map(|row| pool[row.1 % 6].clone()).collect()),
                        ],
                        &inactive,
                    )
                })
                .collect()
        };
        proptest::prop_assert_eq!(distinct_rows(batches()), reference_distinct(&batches()));
    }
}

#[test]
fn test_distinct_empty() {
    let schema = BatchSchema {
        names: vec!["x".to_string()],
        types: vec![ColumnType::Int64],
    };

    let mut op = BatchDistinctOperator::new(Box::new(MultiBatch {
        batches: vec![],
        idx: 0,
        schema,
    }));

    assert!(op.next_batch().unwrap().is_none());
}

#[test]
fn distinct_spills_under_tight_budget_and_keeps_exact_first_occurrence_order() {
    use crate::execution::memory::MemoryTracker;
    // ~4,000 unique strings (~400 KiB+ of keys) with interspersed duplicates, under a 192 KiB budget.
    let mut values = Vec::new();
    for i in 0..4000usize {
        values.push(Value::String(
            format!("row-key-{i:06}-payload-padding-0123456789abcdef").into(),
        ));
        if i % 3 == 0 {
            let dup = i / 2;
            values.push(Value::String(
                format!("row-key-{dup:06}-payload-padding-0123456789abcdef").into(),
            ));
        }
    }
    let make_batches = || -> Vec<ColumnBatch> {
        values
            .chunks(256)
            .map(|chunk| ColumnBatch {
                columns: vec![TypedColumn::Mixed {
                    data: chunk.to_vec(),
                    null: Bitmap::all_set(chunk.len()),
                    missing: Bitmap::all_set(chunk.len()),
                }],
                names: vec!["x".into()],
                selection: SelectionVector::All,
                len: chunk.len(),
            })
            .collect()
    };

    let expected = distinct_rows(make_batches());
    assert_eq!(expected.len(), 4000);

    let tracker = MemoryTracker::new(Some(192 * 1024));
    let schema = BatchSchema {
        names: vec!["x".into()],
        types: vec![ColumnType::Mixed],
    };
    let mut op = BatchDistinctOperator::new(Box::new(MultiBatch {
        batches: make_batches(),
        idx: 0,
        schema,
    }))
    .with_memory_tracker(tracker.clone());

    let mut actual = Vec::new();
    let mut did_spill = false;
    while let Some(b) = op.next_batch().unwrap() {
        did_spill |= op.spilled.is_some();
        for r in 0..b.len {
            if b.selection.is_active(r, b.len) {
                actual.push(vec![BatchToRowAdapter::extract_value(&b.columns[0], r)]);
            }
        }
    }
    assert!(did_spill, "expected DISTINCT to spill under 192 KiB budget");
    assert!(op.spilled.is_none(), "EOF should eagerly release spilled drain state");
    assert_eq!(tracker.used(), 0);
    assert_eq!(actual, expected);
    drop(op);
    assert_eq!(tracker.used(), 0);
}

#[test]
fn batch_distinct_replaces_output_batch_charge_instead_of_accumulating() {
    // 40 batches of 16 small unique rows each. Each batch is ~1 KiB; if emitted batch bytes
    // accumulated without release, 40 * ~1 KiB plus keys would exceed 24 KiB and OOM (below
    // MIN_HASH_SPILL_BUDGET so it cannot spill). Replacing the output reservation keeps peak
    // well below 24 KiB and releases output memory to 0 at EOF.
    let schema = BatchSchema {
        names: vec!["x".into()],
        types: vec![ColumnType::Int64],
    };
    let mut batches = Vec::new();
    for b in 0..40i64 {
        let data: Vec<i64> = (0..16).map(|i| b * 16 + i).collect();
        batches.push(ColumnBatch {
            columns: vec![TypedColumn::Int64 {
                data: PaddedVec::from_vec(data),
                null: Bitmap::all_set(16),
                missing: Bitmap::all_set(16),
            }],
            names: vec!["x".into()],
            selection: SelectionVector::All,
            len: 16,
        });
    }
    let tracker = MemoryTracker::new(Some(60 * 1024));
    let mut op = BatchDistinctOperator::new(Box::new(MultiBatch {
        batches,
        idx: 0,
        schema,
    }))
    .with_memory_tracker(tracker.clone());

    let mut total = 0usize;
    while let Some(b) = op.next_batch().unwrap() {
        for r in 0..b.len {
            if b.selection.is_active(r, b.len) {
                total += 1;
            }
        }
    }
    assert_eq!(total, 640);
    assert!(op.spilled.is_none(), "expected in-memory distinct without spill");
    assert_eq!(op.output_memory.bytes(), 0, "output_memory must be 0 at EOF");
    drop(op);
    assert_eq!(tracker.used(), 0);
}
