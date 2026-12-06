//! Batch DISTINCT: deselects rows whose key was already seen, keeping first occurrences and
//! reserving memory for the seen-key set.
//!
//! A row's key is the key encoding of its columns (`encode_column` in `group_key.rs`): two
//! rows get the same key exactly when their values are equal as `Value`s (`Eq`/`Hash`, as the
//! row pipeline compares them), whatever the column representation. NULL and MISSING stay
//! apart, an integer and the equal float are one value (the first occurrence is kept), -0.0
//! equals 0.0, every NaN is one value, datetimes compare as instants with their nanoseconds,
//! and objects keep their field order. The worker-local DISTINCT of `MorselAggregateStream` groups by the same
//! encoding, so one-thread and parallel runs agree on duplicates.
//!
//! The key is encoded from the borrowed column values into a reused buffer; only a row not seen
//! before allocates, to store its key.

use crate::execution::batch::*;
use crate::execution::group_key::encode_column;
use crate::execution::memory::{MemoryReservation, MemoryTracker, estimate_batch};
use crate::execution::types::StreamResult;
use crate::simd::bitmap::Bitmap;
use crate::simd::selection::SelectionVector;
use hashbrown::HashMap;
use hashbrown::hash_map::EntryRef;

/// Retained bytes of a stored key besides its encoding: its hash-table slot with spare
/// capacity, and its allocation.
const KEY_OVERHEAD: usize = 64;

/// Batch-native DISTINCT operator. Tracks seen row keys and deselects
/// duplicate rows by updating the selection bitmap.
pub(crate) struct BatchDistinctOperator {
    child: Box<dyn BatchStream>,
    schema: BatchSchema,
    /// Distinct column-name vectors seen across incoming batches (usually 1; >1 for
    /// `UNION` branches with differing column aliases, preserving `Record::to_tuples()`
    /// name-sensitive equality with zero per-row overhead when names are uniform).
    seen_schemas: Vec<Vec<String>>,
    seen: HashMap<Vec<u8>, ()>,
    /// The current row's encoded key, reused from row to row.
    key: Vec<u8>,
    memory: MemoryReservation,
}

impl BatchDistinctOperator {
    pub fn new(child: Box<dyn BatchStream>) -> Self {
        let schema = BatchSchema {
            names: child.schema().names.clone(),
            types: child.schema().types.clone(),
        };
        Self {
            child,
            schema,
            seen_schemas: Vec::new(),
            seen: HashMap::new(),
            key: Vec::new(),
            memory: MemoryReservation::default(),
        }
    }

    pub(crate) fn with_memory_tracker(mut self, memory: MemoryTracker) -> Self {
        self.memory = MemoryReservation::new(memory);
        self
    }

    fn schema_id(&mut self, names: &[String]) -> u32 {
        if let Some(idx) = self.seen_schemas.iter().position(|s| s.as_slice() == names) {
            return idx as u32;
        }
        let idx = self.seen_schemas.len() as u32;
        self.seen_schemas.push(names.to_vec());
        idx
    }
}

impl BatchStream for BatchDistinctOperator {
    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        while let Some(batch) = self.child.next_batch()? {
            let sid = self.schema_id(&batch.names);
            let sid_bytes = sid.to_le_bytes();
            // Allocated at the batch's first new row; a batch of duplicates allocates nothing.
            let mut selected: Option<Bitmap> = None;
            for row in 0..batch.len {
                if !batch.selection.is_active(row, batch.len) {
                    continue;
                }
                self.key.clear();
                if sid != 0 {
                    // Only tag secondary schemas so the common single-schema case keeps the
                    // exact original key bytes and memory footprint.
                    self.key.push(0xFF);
                    self.key.extend_from_slice(&sid_bytes);
                }
                for column in &batch.columns {
                    encode_column(column, row, &mut self.key);
                }
                let EntryRef::Vacant(entry) = self.seen.entry_ref(self.key.as_slice()) else {
                    continue;
                };
                if self.memory.is_enabled() {
                    self.memory.add(KEY_OVERHEAD.saturating_add(self.key.len()))?;
                }
                entry.insert(());
                selected.get_or_insert_with(|| Bitmap::all_unset(batch.len)).set(row);
            }
            let Some(selected) = selected else {
                continue; // All rows were duplicates, skip this batch
            };
            let result = ColumnBatch {
                columns: batch.columns,
                names: batch.names,
                selection: SelectionVector::Bitmap(selected),
                len: batch.len,
            };
            if self.memory.is_enabled() {
                // Keep emitted storage conservatively charged along with the
                // keys, since ColumnBatch has no reservation of its own.
                self.memory.add(estimate_batch(&result))?;
            }
            return Ok(Some(result));
        }
        Ok(None)
    }

    fn schema(&self) -> &BatchSchema {
        &self.schema
    }

    fn close(&self) {
        self.child.close();
    }
}

#[cfg(test)]
mod tests {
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
        let tracker = MemoryTracker::new(Some(4096));
        let mut op = BatchDistinctOperator::new(Box::new(MultiBatch {
            batches: vec![first, repeated],
            idx: 0,
            schema: source.schema().clone(),
        }))
        .with_memory_tracker(tracker.clone());
        let output = op.next_batch().unwrap().unwrap();
        let used = tracker.used();
        assert!(used > 0);
        drop(output);
        assert!(op.next_batch().unwrap().is_none());
        assert_eq!(tracker.used(), used);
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

    /// The reference DISTINCT: first occurrences under `Value` equality (`Eq`/`Hash`) of the
    /// rows that `BatchToRowAdapter` extracts, which the row pipeline compares.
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
                if seen.insert(values.clone()) {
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
        // Under unified numeric equality, Float(1.0) merges with Int(1) when paired with "a",
        // -0.0 equals 0.0, all NaNs collapse to one value, and the epoch at +02:00 equals UTC.
        // Kept apart: NULL and MISSING, a string and the value it spells, and instants
        // that differ by one nanosecond. Invalid UTF-8 equals its lossy decoding.
        assert_eq!(expected.len(), 26);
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
                http_method: "GET",
                url_raw: "/a".into(),
                http_version: "HTTP/1.1",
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
}
