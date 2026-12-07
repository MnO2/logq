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

use crate::common::types::Value;
use crate::execution::batch::*;
use crate::execution::group_key::encode_column;
use crate::execution::memory::{MemoryReservation, MemoryTracker, estimate_batch, estimate_value};
use crate::execution::sort_spill::{RunMerge, SpillHook, SpillRow, SpilledRuns};
use crate::execution::spill::{
    MAX_SPILL_RECURSION_DEPTH, MIN_HASH_SPILL_BUDGET, PartitionedSpillWriter, SpillBlockReader, SpillBlockWriter,
    SpillSegment, choose_hash_partitions, encode_value, partition_hash, put_bytes, put_len, spill_io_error,
    spill_output_batch_bytes, spill_row_threshold,
};
use crate::execution::types::{StreamError, StreamResult};
use crate::simd::bitmap::Bitmap;
use crate::simd::selection::SelectionVector;
use hashbrown::HashMap;
use hashbrown::hash_map::EntryRef;

/// Retained bytes of a stored key besides its encoding: its hash-table slot with spare
/// capacity, and its allocation.
const KEY_OVERHEAD: usize = 64;
const SPILL_OUTPUT_BATCH_ROWS: usize = 4096;

struct SpilledDistinctStream {
    merge: Option<RunMerge<(u64, u32, Vec<Value>)>>,
    peeked: Option<(u64, u32, Vec<Value>)>,
    max_batch_bytes: usize,
    /// Deferred non-budget error from `child`, raised only after all valid prefix rows drain
    /// so an outer `LIMIT` satisfied by earlier rows matches pipelined execution.
    pending_error: Option<StreamError>,
    done: bool,
}

/// Batch-native DISTINCT operator. Tracks seen row keys and deselects
/// duplicate rows by updating the selection bitmap. When `--max-memory`
/// (`>= MIN_HASH_SPILL_BUDGET`) fills, transitions cleanly to LZ4-compressed
/// partitioned hash spill (`spillDistinct_eq_dedup` in `lean/Logq/Distinct.lean`),
/// preserving exact first-occurrence row order.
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
    spilled: Option<SpilledDistinctStream>,
    spill_hook_rows: Option<usize>,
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
            spilled: None,
            spill_hook_rows: spill_row_threshold("LOGQ_SPILL_DISTINCT_ROWS"),
        }
    }

    pub(crate) fn with_memory_tracker(mut self, memory: MemoryTracker) -> Self {
        self.memory = MemoryReservation::new(memory);
        self
    }

    fn can_spill(&self) -> bool {
        self.spill_hook_rows.is_some()
            || self
                .memory
                .tracker()
                .limit()
                .is_some_and(|limit| limit >= MIN_HASH_SPILL_BUDGET)
    }

    fn schema_id(&mut self, names: &[String]) -> u32 {
        if let Some(idx) = self.seen_schemas.iter().position(|s| s.as_slice() == names) {
            return idx as u32;
        }
        let idx = self.seen_schemas.len() as u32;
        self.seen_schemas.push(names.to_vec());
        idx
    }

    fn encode_row_key(batch: &ColumnBatch, sid: u32, row: usize, out: &mut Vec<u8>) {
        out.clear();
        if sid != 0 {
            // Only tag secondary schemas so the common single-schema case keeps the
            // exact original key bytes and memory footprint.
            out.push(0xFF);
            out.extend_from_slice(&sid.to_le_bytes());
        }
        for column in &batch.columns {
            encode_column(column, row, out);
        }
    }

    fn spill_batch_from(
        batch: &ColumnBatch,
        sid: u32,
        start_row: usize,
        seq: &mut u64,
        row_writer: &mut PartitionedSpillWriter,
        key_buf: &mut Vec<u8>,
    ) -> StreamResult<()> {
        let num_parts = row_writer.num_parts();
        for row in start_row..batch.len {
            if !batch.selection.is_active(row, batch.len) {
                continue;
            }
            Self::encode_row_key(batch, sid, row, key_buf);
            let p = (partition_hash(key_buf, 0) as usize) % num_parts;
            let buf = row_writer.buf(p);
            buf.extend_from_slice(&seq.to_le_bytes());
            buf.extend_from_slice(&sid.to_le_bytes());
            put_bytes(buf, key_buf);
            put_len(buf, batch.columns.len());
            for column in &batch.columns {
                let value = BatchToRowAdapter::extract_value(column, row);
                encode_value(&value, buf);
            }
            row_writer.maybe_flush(p)?;
            *seq += 1;
        }
        Ok(())
    }

    fn transition_to_spill(&mut self, current_batch: Option<(&ColumnBatch, u32, usize)>) -> StreamResult<()> {
        let tracker = self.memory.tracker();
        let (num_parts, flush_bytes) = choose_hash_partitions(tracker.limit());
        let mut key_writer = PartitionedSpillWriter::create(num_parts, flush_bytes)?;
        let mut row_writer = PartitionedSpillWriter::create(num_parts, flush_bytes)?;

        for (key_bytes, ()) in self.seen.drain() {
            let p = (partition_hash(&key_bytes, 0) as usize) % num_parts;
            put_bytes(key_writer.buf(p), &key_bytes);
            key_writer.maybe_flush(p)?;
        }
        self.seen = HashMap::new();
        self.memory.resize(0)?;

        let mut seq: u64 = 0;
        let mut key_buf = Vec::new();
        let mut pending_error: Option<StreamError> = None;
        if let Some((batch, sid, start_row)) = current_batch {
            Self::spill_batch_from(batch, sid, start_row, &mut seq, &mut row_writer, &mut key_buf)?;
        }
        loop {
            match self.child.next_batch() {
                Ok(Some(batch)) => {
                    let sid = self.schema_id(&batch.names);
                    Self::spill_batch_from(&batch, sid, 0, &mut seq, &mut row_writer, &mut key_buf)?;
                }
                Ok(None) => break,
                Err(StreamError::MemoryBudgetExceeded) => return Err(StreamError::MemoryBudgetExceeded),
                Err(err) => {
                    pending_error = Some(err);
                    break;
                }
            }
        }

        let key_segs = key_writer.finish()?;
        let row_segs = row_writer.finish()?;

        let mut runs = SpilledRuns::create(SpillHook::from_env())?;
        for (key_seg, row_seg) in key_segs.into_iter().zip(row_segs) {
            if let Some(row_seg) = row_seg {
                dedup_spilled_partition(key_seg, row_seg, 0, 0, &mut runs, &tracker)?;
            }
        }

        let max_batch_bytes = spill_output_batch_bytes(tracker.limit());
        let merge = if runs.is_empty() {
            None
        } else {
            Some(runs.into_merge(&tracker, Box::new(|a: &(u64, u32, Vec<Value>), b| a.0.cmp(&b.0)))?)
        };
        self.spilled = Some(SpilledDistinctStream {
            done: merge.is_none() && pending_error.is_none(),
            merge,
            peeked: None,
            max_batch_bytes,
            pending_error,
        });
        Ok(())
    }

    fn next_spilled_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        let Some(state) = self.spilled.as_mut() else {
            return Ok(None);
        };
        if state.done {
            return Ok(None);
        }
        let Some(merge) = state.merge.as_mut() else {
            state.done = true;
            if let Some(err) = state.pending_error.take() {
                return Err(err);
            }
            return Ok(None);
        };
        let first = match state.peeked.take() {
            Some(row) => row,
            None => match merge.next()? {
                Some(row) => row,
                None => {
                    state.done = true;
                    state.merge = None;
                    if let Some(err) = state.pending_error.take() {
                        return Err(err);
                    }
                    return Ok(None);
                }
            },
        };
        let target_sid = first.1;
        let num_cols = first.2.len();
        let mut batch_bytes: usize = first
            .2
            .iter()
            .map(|v| std::mem::size_of::<Value>() + estimate_value(v))
            .sum();
        let mut cols: Vec<Vec<Value>> = (0..num_cols).map(|_| Vec::new()).collect();
        for (col, val) in cols.iter_mut().zip(first.2) {
            col.push(val);
        }
        let mut row_count = 1usize;
        while row_count < SPILL_OUTPUT_BATCH_ROWS && batch_bytes < state.max_batch_bytes {
            match merge.next()? {
                Some(row) if row.1 == target_sid && row.2.len() == num_cols => {
                    for val in &row.2 {
                        batch_bytes = batch_bytes.saturating_add(std::mem::size_of::<Value>() + estimate_value(val));
                    }
                    for (col, val) in cols.iter_mut().zip(row.2) {
                        col.push(val);
                    }
                    row_count += 1;
                }
                Some(other) => {
                    state.peeked = Some(other);
                    break;
                }
                None => {
                    state.merge = None;
                    if state.pending_error.is_none() {
                        state.done = true;
                    }
                    break;
                }
            }
        }
        let names = self
            .seen_schemas
            .get(target_sid as usize)
            .cloned()
            .unwrap_or_else(|| self.schema.names.clone());
        let columns = cols
            .into_iter()
            .map(|data| {
                let mut null = Bitmap::all_set(row_count);
                let mut missing = Bitmap::all_set(row_count);
                for (i, v) in data.iter().enumerate() {
                    match v {
                        Value::Missing => missing.unset(i),
                        Value::Null => null.unset(i),
                        _ => {}
                    }
                }
                TypedColumn::Mixed { data, null, missing }
            })
            .collect();
        Ok(Some(ColumnBatch {
            columns,
            names,
            selection: SelectionVector::All,
            len: row_count,
        }))
    }
}

fn decode_spilled_distinct_row(reader: &mut SpillBlockReader) -> std::io::Result<(u64, u32, Vec<u8>, Vec<Value>)> {
    let seq = u64::from_le_bytes(reader.fixed()?);
    let sid = u32::from_le_bytes(reader.fixed()?);
    let key = reader.bytes()?;
    let col_count = reader.len()?;
    let mut values = Vec::with_capacity(col_count);
    for _ in 0..col_count {
        values.push(reader.value()?);
    }
    Ok((seq, sid, key, values))
}

fn dedup_spilled_partition(
    key_seg: Option<SpillSegment>,
    row_seg: SpillSegment,
    seed: u64,
    depth: usize,
    runs: &mut SpilledRuns,
    tracker: &MemoryTracker,
) -> StreamResult<()> {
    let (_, flush_bytes) = choose_hash_partitions(tracker.limit());
    let attempt: StreamResult<Option<Option<SpillSegment>>> = (|| {
        let mut part_seen: HashMap<Vec<u8>, ()> = HashMap::new();
        let mut part_mem = MemoryReservation::new(tracker.clone());

        if let Some(ref kseg) = key_seg {
            let mut reader = SpillBlockReader::open(kseg.clone());
            while !reader.is_exhausted() {
                let key = reader.bytes().map_err(spill_io_error)?;
                let EntryRef::Vacant(entry) = part_seen.entry_ref(key.as_slice()) else {
                    continue;
                };
                if part_mem.is_enabled() && part_mem.add(KEY_OVERHEAD.saturating_add(key.len())).is_err() {
                    return Ok(None);
                }
                entry.insert(());
            }
        }

        let mut row_reader = SpillBlockReader::open(row_seg.clone());
        let mut run_writer = SpillBlockWriter::create(flush_bytes)?;
        let mut prev_seq: Option<u64> = None;
        while !row_reader.is_exhausted() {
            let (seq, sid, key, values) = decode_spilled_distinct_row(&mut row_reader).map_err(spill_io_error)?;
            debug_assert!(prev_seq.is_none_or(|p| p < seq));
            let EntryRef::Vacant(entry) = part_seen.entry_ref(key.as_slice()) else {
                continue;
            };
            if part_mem.is_enabled() && part_mem.add(KEY_OVERHEAD.saturating_add(key.len())).is_err() {
                return Ok(None);
            }
            entry.insert(());
            prev_seq = Some(seq);
            (seq, sid, values).encode(run_writer.buf());
            run_writer.maybe_flush()?;
        }
        Ok(Some(run_writer.finish()?))
    })();

    match attempt? {
        Some(maybe_run) => {
            if let Some(run_seg) = maybe_run {
                runs.push_segment(run_seg);
            }
            Ok(())
        }
        None => {
            if depth >= MAX_SPILL_RECURSION_DEPTH {
                return Err(StreamError::MemoryBudgetExceeded);
            }
            let next_seed = seed + 1;
            let (sub_parts, sub_flush) = choose_hash_partitions(tracker.limit());
            let mut sub_key_writer = PartitionedSpillWriter::create(sub_parts, sub_flush)?;
            let mut sub_row_writer = PartitionedSpillWriter::create(sub_parts, sub_flush)?;

            if let Some(kseg) = key_seg {
                let mut reader = SpillBlockReader::open(kseg);
                while !reader.is_exhausted() {
                    let key = reader.bytes().map_err(spill_io_error)?;
                    let p = (partition_hash(&key, next_seed) as usize) % sub_parts;
                    put_bytes(sub_key_writer.buf(p), &key);
                    sub_key_writer.maybe_flush(p)?;
                }
            }
            {
                let mut reader = SpillBlockReader::open(row_seg);
                while !reader.is_exhausted() {
                    let (seq, sid, key, values) = decode_spilled_distinct_row(&mut reader).map_err(spill_io_error)?;
                    let p = (partition_hash(&key, next_seed) as usize) % sub_parts;
                    let buf = sub_row_writer.buf(p);
                    buf.extend_from_slice(&seq.to_le_bytes());
                    buf.extend_from_slice(&sid.to_le_bytes());
                    put_bytes(buf, &key);
                    put_len(buf, values.len());
                    for value in &values {
                        encode_value(value, buf);
                    }
                    sub_row_writer.maybe_flush(p)?;
                }
            }

            let sub_key_segs = sub_key_writer.finish()?;
            let sub_row_segs = sub_row_writer.finish()?;
            for (sk, sr) in sub_key_segs.into_iter().zip(sub_row_segs) {
                if let Some(sr) = sr {
                    dedup_spilled_partition(sk, sr, next_seed, depth + 1, runs, tracker)?;
                }
            }
            Ok(())
        }
    }
}

impl BatchStream for BatchDistinctOperator {
    fn plan_children(&self) -> Vec<crate::execution::plan_trace::PlanChild<'_>> {
        vec![crate::execution::plan_trace::PlanChild::Batch(self.child.as_ref())]
    }

    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        if self.spilled.is_some() {
            return self.next_spilled_batch();
        }
        while let Some(batch) = self.child.next_batch()? {
            let sid = self.schema_id(&batch.names);
            // Allocated at the batch's first new row; a batch of duplicates allocates nothing.
            let mut selected: Option<Bitmap> = None;
            for row in 0..batch.len {
                if !batch.selection.is_active(row, batch.len) {
                    continue;
                }
                Self::encode_row_key(&batch, sid, row, &mut self.key);
                let hook_spill = self.spill_hook_rows.is_some_and(|limit| self.seen.len() >= limit);
                let can_spill_now = self.can_spill() && !self.seen.is_empty();
                let EntryRef::Vacant(entry) = self.seen.entry_ref(self.key.as_slice()) else {
                    continue;
                };
                let key_charge = KEY_OVERHEAD.saturating_add(self.key.len());
                let soft_spill = can_spill_now
                    && self
                        .memory
                        .tracker()
                        .limit()
                        .is_some_and(|b| self.memory.bytes().saturating_add(key_charge) >= b / 3);
                let need_spill = if hook_spill || soft_spill {
                    true
                } else if self.memory.is_enabled() {
                    match self.memory.add(key_charge) {
                        Ok(()) => false,
                        Err(StreamError::MemoryBudgetExceeded) if can_spill_now => true,
                        Err(error) => return Err(error),
                    }
                } else {
                    false
                };
                if need_spill {
                    self.transition_to_spill(Some((&batch, sid, row)))?;
                    if let Some(selected) = selected {
                        return Ok(Some(ColumnBatch {
                            columns: batch.columns,
                            names: batch.names,
                            selection: SelectionVector::Bitmap(selected),
                            len: batch.len,
                        }));
                    }
                    return self.next_spilled_batch();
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
                match self.memory.add(estimate_batch(&result)) {
                    Ok(()) => {}
                    Err(StreamError::MemoryBudgetExceeded) if self.can_spill() && !self.seen.is_empty() => {
                        self.transition_to_spill(None)?;
                        return Ok(Some(result));
                    }
                    Err(error) => return Err(error),
                }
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
        while let Some(b) = op.next_batch().unwrap() {
            for r in 0..b.len {
                if b.selection.is_active(r, b.len) {
                    actual.push(vec![BatchToRowAdapter::extract_value(&b.columns[0], r)]);
                }
            }
        }
        assert!(op.spilled.is_some(), "expected DISTINCT to spill under 192 KiB budget");
        assert_eq!(actual, expected);
        drop(op);
        assert_eq!(tracker.used(), 0);
    }
}
