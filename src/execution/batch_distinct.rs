//! Batch DISTINCT: deselects rows whose key was already seen, keeping first occurrences and
//! reserving memory for the seen-key set.
//!
//! A row's key is the key encoding of its columns (`encode_column` in `group_key.rs`): two
//! rows get the same key under PartiQL §11.1.1 grouping/set equality (`Logq.gkey`), whatever
//! the column representation. NULL and MISSING unify to tag `4` (keeping the first occurrence's
//! value verbatim), an integer and the equal float are one value (the first occurrence is kept),
//! -0.0 equals 0.0, every NaN is one value, datetimes compare as instants with their nanoseconds,
//! and objects keep their field order. The worker-local DISTINCT of `MorselAggregateStream` groups by the same
//! encoding (with `preserve_missing_keys: true`), so one-thread and parallel runs agree on duplicates.
//!
//! The key is encoded from the borrowed column values into a reused buffer; only a row not seen
//! before allocates, to store its key.

use crate::common::types::Value;
use crate::execution::batch::*;
use crate::execution::group_key::encode_column;
use crate::execution::memory::{MemoryReservation, MemoryTracker, estimate_batch};
use crate::execution::sort_spill::{SpillHook, SpillRow, SpilledRuns};
use crate::execution::spill::{
    MAX_SPILL_RECURSION_DEPTH, MIN_HASH_SPILL_BUDGET, PartitionedSpillWriter, SpillBlockReader, SpillSegment,
    SpilledSchemaRowDrain, choose_hash_partitions, encode_value, partition_hash, put_bytes, put_len, spill_io_error,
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
    output_memory: MemoryReservation,
    spilled: Option<SpilledSchemaRowDrain>,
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
            output_memory: MemoryReservation::default(),
            spilled: None,
            spill_hook_rows: spill_row_threshold("LOGQ_SPILL_DISTINCT_ROWS"),
        }
    }

    pub(crate) fn with_memory_tracker(mut self, memory: MemoryTracker) -> Self {
        self.memory = MemoryReservation::new(memory.clone());
        self.output_memory = MemoryReservation::new(memory);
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
        self.output_memory.resize(0)?;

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
        self.spilled = Some(SpilledSchemaRowDrain::new(
            merge,
            std::mem::take(&mut self.seen_schemas),
            max_batch_bytes,
            pending_error,
        ));
        Ok(())
    }

    fn next_spilled_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        let Some(state) = self.spilled.as_mut() else {
            return Ok(None);
        };
        state.next_batch(&self.schema.names)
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
    let completed = {
        let mut part_seen: HashMap<Vec<u8>, ()> = HashMap::new();
        let mut part_mem = MemoryReservation::new(tracker.clone());

        let mut fit = true;
        if let Some(ref kseg) = key_seg {
            let mut reader = SpillBlockReader::open(kseg.clone());
            while !reader.is_exhausted() {
                let key = reader.bytes().map_err(spill_io_error)?;
                let EntryRef::Vacant(entry) = part_seen.entry_ref(key.as_slice()) else {
                    continue;
                };
                if part_mem.is_enabled() && part_mem.add(KEY_OVERHEAD.saturating_add(key.len())).is_err() {
                    fit = false;
                    break;
                }
                entry.insert(());
            }
        }

        if fit {
            let mut row_reader = SpillBlockReader::open(row_seg.clone());
            let mut run_writer = runs.begin_run_with_flush(flush_bytes)?;
            let mut prev_seq: Option<u64> = None;
            while !row_reader.is_exhausted() {
                let (seq, sid, key, values) = decode_spilled_distinct_row(&mut row_reader).map_err(spill_io_error)?;
                debug_assert!(prev_seq.is_none_or(|p| p < seq));
                let EntryRef::Vacant(entry) = part_seen.entry_ref(key.as_slice()) else {
                    continue;
                };
                if part_mem.is_enabled() && part_mem.add(KEY_OVERHEAD.saturating_add(key.len())).is_err() {
                    fit = false;
                    break;
                }
                entry.insert(());
                prev_seq = Some(seq);
                (seq, sid, values).encode(run_writer.row());
                run_writer.end_row()?;
            }
            if fit {
                run_writer.finish()?;
            }
            // If `!fit`, dropping `run_writer` without `finish()` truncates the aborted run.
        }
        fit
    };

    if completed {
        return Ok(());
    }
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
            if self.output_memory.is_enabled() {
                // Keep only the currently emitted batch charged along with the
                // keys, replacing the previous batch's charge on each call.
                match self.output_memory.resize(estimate_batch(&result)) {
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
        self.output_memory.resize(0)?;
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
#[path = "batch_distinct_tests.rs"]
mod tests;
