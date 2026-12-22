//! Partitioned hash spill for `GROUP BY` and parallel `DISTINCT`.
//!
//! Preserves global first-occurrence order via sequence numbers (`spillGroupBy_eq_groupAcc`
//! and `partMerge_repartition` in `lean/Logq/GroupMerge.lean`).

use super::column_builder::TypedColumnBuilder;
use super::key_store::{
    GroupKeyStore, GroupSlot, check_group_count, key_hasher, push_key, slot_hash, stored_key, table_hash,
};
use super::merge::merge_accumulator;
use super::state::PartialAggregateState;
use super::{SPILL_OUTPUT_BATCH_ROWS, estimate_accumulator, estimate_group, update_charge};
use crate::common::types::Value;
use crate::execution::batch::{BatchSchema, BatchStream, ColumnBatch, ColumnType};
use crate::execution::memory::{MemoryReservation, MemoryTracker, estimate_value};
use crate::execution::sort_spill::{RunMerge, SpillHook, SpillRow, SpilledRuns};
use crate::execution::spill::{
    MAX_SPILL_RECURSION_DEPTH, MIN_HASH_SPILL_BUDGET, PartitionedSpillWriter, SpillBlockReader, SpillFile,
    SpillSegment, choose_hash_partitions, encode_value as spill_encode_value, partition_hash, put_bytes, put_len,
    spill_io_error, spill_output_batch_bytes,
};
use crate::execution::types::{AccumulatorState, StreamError, StreamResult};
use crate::simd::selection::SelectionVector;
use hashbrown::hash_table::Entry;

// ---------------------------------------------------------------------------
// Partitioned Hash Spill for GROUP BY & parallel DISTINCT
// (`spillGroupBy_eq_groupAcc` and `partMerge_repartition` in `lean/Logq/GroupMerge.lean`)
// ---------------------------------------------------------------------------

pub(crate) struct SpilledGroupPartitions {
    pub(crate) segments: Vec<Option<SpillSegment>>,
    pub(crate) seq_count: u64,
}

pub(crate) enum GroupConsumeResult {
    InMemory(Box<PartialAggregateState>),
    Spilled(SpilledGroupPartitions),
    /// Single-row result finalized from an ungrouped query whose distinct/percentile
    /// accumulators spilled to disk.
    UngroupedBatch(ColumnBatch),
}

pub(crate) struct GroupSpillPartitions {
    writer: PartitionedSpillWriter,
    seed: u64,
    next_seq: u64,
}

impl GroupSpillPartitions {
    pub(crate) fn new(memory: &MemoryTracker, num_parts: usize, flush_bytes: usize, seed: u64) -> StreamResult<Self> {
        Ok(Self {
            writer: PartitionedSpillWriter::create(memory, num_parts, flush_bytes)?,
            seed,
            next_seq: 0,
        })
    }

    pub(crate) fn write_group_with_seq(
        &mut self,
        seq: u64,
        key_bytes: &[u8],
        exact: Option<&[Value]>,
        accumulators: &[AccumulatorState],
    ) -> StreamResult<()> {
        let p = (partition_hash(key_bytes, self.seed) as usize) % self.writer.num_parts();
        if seq >= self.next_seq {
            self.next_seq = seq.saturating_add(1);
        }
        let buf = self.writer.buf(p);
        buf.extend_from_slice(&seq.to_le_bytes());
        put_bytes(buf, key_bytes);
        match exact {
            None => buf.push(0),
            Some(vals) => {
                buf.push(1);
                put_len(buf, vals.len());
                for val in vals {
                    spill_encode_value(val, buf);
                }
            }
        }
        for acc in accumulators {
            acc.encode_spill(buf);
        }
        self.writer.maybe_flush(p)
    }

    pub(crate) fn flush_state(&mut self, state: &mut PartialAggregateState) -> StreamResult<()> {
        let stride = state.stride;
        let mut exact_iter = state.exact_keys.iter().peekable();
        let mut key_scratch = Vec::new();
        for group in 0..state.len() {
            let key_bytes = state.key_store.write_canonical_key(group, &mut key_scratch);
            let exact = exact_iter
                .next_if(|(idx, _)| *idx == group)
                .map(|(_, vals)| vals.as_ref());
            let seq = self.next_seq;
            self.write_group_with_seq(
                seq,
                key_bytes,
                exact,
                &state.accumulators[group * stride..(group + 1) * stride],
            )?;
        }
        state.clear_groups()?;
        Ok(())
    }

    pub(crate) fn finish(self) -> StreamResult<SpilledGroupPartitions> {
        Ok(SpilledGroupPartitions {
            segments: self.writer.finish()?,
            seq_count: self.next_seq,
        })
    }
}

type DecodedSpillGroup = (u64, Vec<u8>, Option<Box<[Value]>>, Vec<AccumulatorState>);

struct GroupMergeSchema<'a> {
    names: &'a [String],
    key_columns: usize,
    stride: usize,
}

fn decode_spilled_group_record(reader: &mut SpillBlockReader, stride: usize) -> std::io::Result<DecodedSpillGroup> {
    let seq = u64::from_le_bytes(reader.fixed()?);
    let key_bytes = reader.bytes()?;
    let exact = match reader.byte()? {
        0 => None,
        1 => {
            let n = reader.len()?;
            let mut vals = Vec::with_capacity(n);
            for _ in 0..n {
                vals.push(reader.value()?);
            }
            Some(vals.into_boxed_slice())
        }
        _ => return Err(crate::execution::spill::corrupt("group exact_keys tag")),
    };
    let mut accs = Vec::with_capacity(stride);
    for _ in 0..stride {
        accs.push(AccumulatorState::decode_spill(reader)?);
    }
    Ok((seq, key_bytes, exact, accs))
}

fn encode_spilled_group_record(
    seq: u64,
    key_bytes: &[u8],
    exact: Option<&[Value]>,
    accs: &[AccumulatorState],
    out: &mut Vec<u8>,
) {
    out.extend_from_slice(&seq.to_le_bytes());
    put_bytes(out, key_bytes);
    match exact {
        None => out.push(0),
        Some(vals) => {
            out.push(1);
            put_len(out, vals.len());
            for val in vals {
                spill_encode_value(val, out);
            }
        }
    }
    for acc in accs {
        acc.encode_spill(out);
    }
}

enum PartitionMergeOutcome {
    Done(Option<SpillSegment>),
    /// One group's spillable unbounded accumulators (`COUNT/SUM/AVG(DISTINCT)`,
    /// `PERCENTILE_DISC`) grew large enough to dominate the partition budget; peel that key
    /// off in a single linear pass and finalize it externally via `UngroupedSpill`.
    IsolateHeavyKey(Vec<u8>),
    NeedRepartition,
}

type PartitionSegments = Vec<(SpillSegment, u64)>;

struct RunSink {
    file: SpillFile,
    raw_buf: Vec<u8>,
    comp_buf: Vec<u8>,
}

impl RunSink {
    fn create(memory: &MemoryTracker) -> StreamResult<Self> {
        Ok(Self {
            file: SpillFile::create(memory)?,
            raw_buf: Vec::new(),
            comp_buf: Vec::new(),
        })
    }
}

/// Attempt to merge one hash partition in memory and emit its finalized `first_seq`-ordered run
/// into `sink` (shared across partitions merged by the same worker).
fn try_merge_partition_in_memory(
    segments: &[(SpillSegment, u64)],
    schema: &GroupMergeSchema<'_>,
    tracker: &MemoryTracker,
    sink: &mut RunSink,
    flush_bytes: usize,
) -> StreamResult<PartitionMergeOutcome> {
    let names = schema.names;
    let key_columns = schema.key_columns;
    let stride = schema.stride;
    let mut part_state = PartialAggregateState {
        hasher: key_hasher().clone(),
        table: hashbrown::HashTable::new(),
        hashes: Vec::new(),
        key_store: GroupKeyStore::Bytes {
            keys: Vec::new(),
            key_ends: Vec::new(),
        },
        accumulators: Vec::new(),
        stride,
        key_columns,
        exact_keys: Vec::new(),
        names: names.to_vec(),
        reservation: MemoryReservation::new(tracker.clone()),
    };
    let mut first_seqs: Vec<u64> = Vec::new();
    if part_state.reservation.is_enabled() && part_state.reservation.add(part_state.base_bytes()).is_err() {
        return Ok(PartitionMergeOutcome::NeedRepartition);
    }
    let heavy_threshold = tracker.limit().map(|b| (b / 4).max(16 * 1024));

    for (seg, seq_base) in segments {
        let mut reader = SpillBlockReader::open(seg.clone());
        while !reader.is_exhausted() {
            let (local_seq, key_bytes, exact, accs) =
                decode_spilled_group_record(&mut reader, stride).map_err(spill_io_error)?;
            let global_seq = seq_base.saturating_add(local_seq);
            let hash = part_state.hash_key(&key_bytes);
            let (part_keys, part_key_ends) = part_state.key_store.ensure_bytes();
            let entry = part_state.table.entry(
                table_hash(hash),
                |slot| slot.matches(hash) && stored_key(part_keys, part_key_ends, slot.index()) == key_bytes.as_slice(),
                slot_hash,
            );
            match entry {
                Entry::Occupied(entry) => {
                    let idx = entry.get().index();
                    let earlier = &mut part_state.accumulators[idx * stride..(idx + 1) * stride];
                    let charge_enabled = part_state.reservation.is_enabled();
                    for (left, right) in earlier.iter_mut().zip(accs) {
                        let before = if charge_enabled { estimate_accumulator(left) } else { 0 };
                        merge_accumulator(left, right)?;
                        if charge_enabled && update_charge(&mut part_state.reservation, left, before).is_err() {
                            let group_accs = &part_state.accumulators[idx * stride..(idx + 1) * stride];
                            let group_bytes: usize = group_accs.iter().map(estimate_accumulator).sum();
                            if super::ungrouped_spill::UngroupedSpill::applicable_accumulators(group_accs)
                                && heavy_threshold.is_some_and(|t| group_bytes >= t)
                            {
                                return Ok(PartitionMergeOutcome::IsolateHeavyKey(key_bytes));
                            }
                            return Ok(PartitionMergeOutcome::NeedRepartition);
                        }
                    }
                }
                Entry::Vacant(entry) => {
                    let index = part_state.hashes.len();
                    check_group_count(index)?;
                    let first = part_state.accumulators.len();
                    part_state.accumulators.extend(accs);
                    if part_state.reservation.is_enabled() {
                        let charge =
                            estimate_group(key_bytes.len(), &part_state.accumulators[first..], exact.as_deref())
                                .saturating_add(size_of::<u64>());
                        if part_state.reservation.add_buffered(charge).is_err() {
                            let is_heavy = super::ungrouped_spill::UngroupedSpill::applicable_accumulators(
                                &part_state.accumulators[first..],
                            ) && heavy_threshold.is_some_and(|t| charge >= t);
                            part_state.accumulators.truncate(first);
                            if is_heavy {
                                return Ok(PartitionMergeOutcome::IsolateHeavyKey(key_bytes));
                            }
                            return Ok(PartitionMergeOutcome::NeedRepartition);
                        }
                    }
                    entry.insert(GroupSlot::new(hash, index));
                    part_state.hashes.push(hash);
                    part_keys.extend_from_slice(&key_bytes);
                    part_key_ends.push(part_keys.len());
                    if let Some(values) = exact {
                        part_state.exact_keys.push((index, values));
                    }
                    first_seqs.push(global_seq);
                }
            }
        }
    }

    if part_state.len() == 0 {
        return Ok(PartitionMergeOutcome::Done(None));
    }

    // Groups in `part_state` were inserted in strictly ascending `global_seq` order; emit
    // one finalized run directly into the shared worker `sink.file`.
    let run_start = sink.file.len();
    sink.raw_buf.clear();
    let flush_limit = flush_bytes.max(4096);
    let mut exact_iter = std::mem::take(&mut part_state.exact_keys).into_iter().peekable();
    let mut start = 0usize;
    let mut prev_seq: Option<u64> = None;
    let mut key_buf: Vec<Vec<Value>> = (0..key_columns).map(|_| Vec::with_capacity(1)).collect();
    let GroupKeyStore::Bytes {
        keys: part_keys,
        key_ends: part_key_ends,
    } = &part_state.key_store
    else {
        unreachable!("spilled partition uses Bytes store");
    };
    for (group, &end) in part_key_ends.iter().enumerate() {
        let seq = first_seqs[group];
        debug_assert!(prev_seq.is_none_or(|p| p < seq));
        prev_seq = Some(seq);
        let exact_values = exact_iter.next_if(|(idx, _)| *idx == group).map(|(_, values)| values);
        for col in &mut key_buf {
            col.clear();
        }
        push_key(&mut key_buf, &part_keys[start..end], exact_values)?;
        start = end;
        let mut row = Vec::with_capacity(key_columns + stride);
        for col in &mut key_buf {
            row.push(col.pop().unwrap_or(Value::Missing));
        }
        let accumulators = &mut part_state.accumulators[group * stride..(group + 1) * stride];
        for acc in accumulators {
            row.push(acc.finalize()?);
        }
        (seq, row).encode(&mut sink.raw_buf);
        if sink.raw_buf.len() >= flush_limit {
            sink.file
                .append_frame(&sink.raw_buf, &mut sink.comp_buf)
                .map_err(spill_io_error)?;
            sink.raw_buf.clear();
        }
    }
    if !sink.raw_buf.is_empty() {
        sink.file
            .append_frame(&sink.raw_buf, &mut sink.comp_buf)
            .map_err(spill_io_error)?;
        sink.raw_buf.clear();
    }
    Ok(PartitionMergeOutcome::Done(sink.file.finish_segment(run_start)))
}

/// Externally finalize a single oversized spilled group (`segments` all share one distinct
/// `key_bytes`) by streaming its unbounded accumulators (`COUNT/SUM/AVG(DISTINCT)`,
/// `PERCENTILE_DISC`) through [`super::ungrouped_spill::UngroupedSpill`] while merging `O(1)`
/// sibling accumulators in ascending `global_seq` order.
fn finalize_single_spilled_group(
    segments: &[(SpillSegment, u64)],
    schema: &GroupMergeSchema<'_>,
    tracker: &MemoryTracker,
    sink: &mut RunSink,
) -> StreamResult<Option<SpillSegment>> {
    use super::ungrouped_spill::UngroupedSpill;
    let key_columns = schema.key_columns;
    let stride = schema.stride;

    let mut first_seq: Option<u64> = None;
    let mut group_key_bytes: Option<Vec<u8>> = None;
    let mut group_exact: Option<Box<[Value]>> = None;
    let mut base_accs: Vec<AccumulatorState> = Vec::new();
    let mut spill_mgr: Option<UngroupedSpill> = None;

    for (seg, seq_base) in segments {
        let mut reader = SpillBlockReader::open(seg.clone());
        while !reader.is_exhausted() {
            let (local_seq, key_bytes, exact, accs) =
                decode_spilled_group_record(&mut reader, stride).map_err(spill_io_error)?;
            let global_seq = seq_base.saturating_add(local_seq);
            if first_seq.is_none() {
                first_seq = Some(global_seq);
                group_key_bytes = Some(key_bytes);
                group_exact = exact;
                base_accs = accs;
                spill_mgr = Some(UngroupedSpill::from_accumulators(&mut base_accs, tracker.clone())?);
            } else {
                let mgr = spill_mgr.as_mut().expect("initialized on first record");
                for (slot, (base_acc, chunk_acc)) in base_accs.iter_mut().zip(accs).enumerate() {
                    if mgr.is_spilled_slot(slot) {
                        mgr.push_accumulator(slot, chunk_acc)?;
                    } else {
                        merge_accumulator(base_acc, chunk_acc)?;
                    }
                }
            }
        }
    }

    let (Some(seq), Some(key_bytes), Some(mgr)) = (first_seq, group_key_bytes, spill_mgr) else {
        return Ok(None);
    };
    let agg_values = mgr.finish_values(&mut base_accs)?;
    let mut key_buf: Vec<Vec<Value>> = (0..key_columns).map(|_| Vec::with_capacity(1)).collect();
    push_key(&mut key_buf, &key_bytes, group_exact)?;
    let mut row = Vec::with_capacity(key_columns + stride);
    for col in &mut key_buf {
        row.push(col.pop().unwrap_or(Value::Missing));
    }
    row.extend(agg_values);

    let run_start = sink.file.len();
    sink.raw_buf.clear();
    (seq, row).encode(&mut sink.raw_buf);
    sink.file
        .append_frame(&sink.raw_buf, &mut sink.comp_buf)
        .map_err(spill_io_error)?;
    sink.raw_buf.clear();
    Ok(sink.file.finish_segment(run_start))
}

fn merge_spilled_group_partition(
    segments: PartitionSegments,
    schema: &GroupMergeSchema<'_>,
    seed: u64,
    depth: usize,
    runs: &mut SpilledRuns,
    tracker: &MemoryTracker,
    sink: &mut RunSink,
) -> StreamResult<()> {
    let stride = schema.stride;
    let (sub_parts, flush_bytes) = choose_hash_partitions(tracker.limit());
    match try_merge_partition_in_memory(&segments, schema, tracker, sink, flush_bytes)? {
        PartitionMergeOutcome::Done(maybe_run) => {
            if let Some(run_seg) = maybe_run {
                runs.push_segment(run_seg);
            }
            Ok(())
        }
        PartitionMergeOutcome::IsolateHeavyKey(heavy_key) => {
            // Peel off `heavy_key` into partition 0 and all remaining keys into partition 1
            // in one linear pass, finalize `heavy_key` externally via `UngroupedSpill`, then
            // continue merging the remaining keys without consuming hash recursion depth.
            let mut split_writer = PartitionedSpillWriter::create(tracker, 2, flush_bytes)?;
            for (seg, seq_base) in segments {
                let mut reader = SpillBlockReader::open(seg);
                while !reader.is_exhausted() {
                    let (local_seq, key_bytes, exact, accs) =
                        decode_spilled_group_record(&mut reader, stride).map_err(spill_io_error)?;
                    let global_seq = seq_base.saturating_add(local_seq);
                    let target = usize::from(key_bytes != heavy_key);
                    encode_spilled_group_record(
                        global_seq,
                        &key_bytes,
                        exact.as_deref(),
                        &accs,
                        split_writer.buf(target),
                    );
                    split_writer.maybe_flush(target)?;
                }
            }
            let mut split_segs = split_writer.finish()?;
            let rest_seg = split_segs.pop().flatten();
            let heavy_seg = split_segs.pop().flatten();
            if let Some(hseg) = heavy_seg {
                if let Some(run_seg) = finalize_single_spilled_group(&[(hseg, 0)], schema, tracker, sink)? {
                    runs.push_segment(run_seg);
                }
            }
            if let Some(rseg) = rest_seg {
                merge_spilled_group_partition(vec![(rseg, 0)], schema, seed, depth, runs, tracker, sink)?;
            }
            Ok(())
        }
        PartitionMergeOutcome::NeedRepartition => {
            let mut try_seed = seed + 1;
            let mut try_depth = depth + 1;
            let sub_segs = loop {
                let mut sub_writer = PartitionedSpillWriter::create(tracker, sub_parts, flush_bytes)?;
                let mut part_seen = vec![false; sub_parts];
                let mut non_empty_parts = 0usize;
                let mut first_key: Option<Vec<u8>> = None;
                let mut has_multiple_keys = false;
                let mut can_spill_single: Option<bool> = None;
                for (seg, seq_base) in &segments {
                    let mut reader = SpillBlockReader::open(seg.clone());
                    while !reader.is_exhausted() {
                        let (local_seq, key_bytes, exact, accs) =
                            decode_spilled_group_record(&mut reader, stride).map_err(spill_io_error)?;
                        if can_spill_single.is_none() {
                            can_spill_single =
                                Some(super::ungrouped_spill::UngroupedSpill::applicable_accumulators(&accs));
                        }
                        if !has_multiple_keys {
                            match &first_key {
                                None => first_key = Some(key_bytes.clone()),
                                Some(first) if first != &key_bytes => has_multiple_keys = true,
                                Some(_) => {}
                            }
                        }
                        let global_seq = seq_base.saturating_add(local_seq);
                        let q = (partition_hash(&key_bytes, try_seed) as usize) % sub_parts;
                        if !part_seen[q] {
                            part_seen[q] = true;
                            non_empty_parts += 1;
                        }
                        encode_spilled_group_record(global_seq, &key_bytes, exact.as_deref(), &accs, sub_writer.buf(q));
                        sub_writer.maybe_flush(q)?;
                    }
                }
                if !has_multiple_keys {
                    drop(sub_writer);
                    if can_spill_single == Some(true) {
                        if let Some(run_seg) = finalize_single_spilled_group(&segments, schema, tracker, sink)? {
                            runs.push_segment(run_seg);
                        }
                        return Ok(());
                    }
                    return Err(StreamError::MemoryBudgetExceeded);
                }
                if try_depth > MAX_SPILL_RECURSION_DEPTH {
                    return Err(StreamError::MemoryBudgetExceeded);
                }
                if non_empty_parts > 1 {
                    break sub_writer.finish()?;
                }
                try_seed += 1;
                try_depth += 1;
            };
            drop(segments);
            for sub_seg in sub_segs.into_iter().flatten() {
                merge_spilled_group_partition(vec![(sub_seg, 0)], schema, try_seed, try_depth, runs, tracker, sink)?;
            }
            Ok(())
        }
    }
}

/// Streaming output over spilled, hash-partition-merged `GROUP BY` / `DISTINCT` rows restored
/// to exact global first-occurrence order (`spillGroupBy_eq_groupAcc`).
pub(crate) struct SpilledGroupOutputStream {
    merge: Option<RunMerge<(u64, Vec<Value>)>>,
    names: Vec<String>,
    schema: BatchSchema,
    max_batch_bytes: usize,
    done: bool,
}

impl SpilledGroupOutputStream {
    pub(crate) fn from_partitions(
        partition_segments: Vec<Vec<(SpillSegment, u64)>>,
        names: Vec<String>,
        key_columns: usize,
        stride: usize,
        tracker: MemoryTracker,
    ) -> StreamResult<Self> {
        Self::from_partitions_with_threads(partition_segments, names, key_columns, stride, tracker, 1)
    }

    pub(crate) fn from_partitions_with_threads(
        partition_segments: Vec<Vec<(SpillSegment, u64)>>,
        names: Vec<String>,
        key_columns: usize,
        stride: usize,
        tracker: MemoryTracker,
        threads: usize,
    ) -> StreamResult<Self> {
        let mut runs = SpilledRuns::create(&tracker, SpillHook::from_env())?;
        let schema = GroupMergeSchema {
            names: &names,
            key_columns,
            stride,
        };
        let non_empty: Vec<Vec<(SpillSegment, u64)>> =
            partition_segments.into_iter().filter(|segs| !segs.is_empty()).collect();

        let workers = if threads <= 1 || non_empty.len() <= 1 {
            1
        } else {
            let total_bytes: u64 = non_empty
                .iter()
                .flat_map(|segs| segs.iter())
                .map(|(s, _)| s.total_bytes())
                .sum();
            match tracker.limit() {
                None => threads.min(non_empty.len()),
                Some(budget) => {
                    let avg_compressed = (total_bytes as usize / non_empty.len()).max(1);
                    let est_part_mem = avg_compressed.saturating_mul(5).max(MIN_HASH_SPILL_BUDGET * 2);
                    (budget / est_part_mem).clamp(1, threads.min(non_empty.len()))
                }
            }
        };

        let mut serial_sink: Option<RunSink> = None;
        if workers <= 1 {
            if !non_empty.is_empty() {
                let sink = serial_sink.insert(RunSink::create(&tracker)?);
                for segs in non_empty {
                    merge_spilled_group_partition(segs, &schema, 0, 0, &mut runs, &tracker, sink)?;
                }
            }
        } else {
            use std::sync::Mutex;
            use std::sync::atomic::{AtomicUsize, Ordering};

            enum ParallelSlot {
                Done(Option<SpillSegment>),
                RetrySerial(PartitionSegments),
            }

            let num_tasks = non_empty.len();
            let tasks: Vec<Mutex<Option<PartitionSegments>>> =
                non_empty.into_iter().map(|s| Mutex::new(Some(s))).collect();
            let slots: Vec<Mutex<Option<ParallelSlot>>> = (0..num_tasks).map(|_| Mutex::new(None)).collect();
            let next_task = AtomicUsize::new(0);
            let error_cutoff = AtomicUsize::new(usize::MAX);
            let first_error: Mutex<Option<(usize, StreamError)>> = Mutex::new(None);
            let (_, flush_bytes) = choose_hash_partitions(tracker.limit());

            std::thread::scope(|scope| {
                for _ in 0..workers {
                    let tasks = &tasks;
                    let slots = &slots;
                    let next_task = &next_task;
                    let error_cutoff = &error_cutoff;
                    let first_error = &first_error;
                    let schema = &schema;
                    let tracker = &tracker;
                    scope.spawn(move || {
                        let mut sink = match RunSink::create(tracker) {
                            Ok(s) => s,
                            Err(e) => {
                                let mut guard = first_error.lock().unwrap();
                                if guard.is_none() {
                                    *guard = Some((usize::MAX, e));
                                }
                                error_cutoff.store(0, Ordering::Release);
                                return;
                            }
                        };
                        loop {
                            let idx = next_task.fetch_add(1, Ordering::Relaxed);
                            if idx >= num_tasks || idx >= error_cutoff.load(Ordering::Acquire) {
                                break;
                            }
                            let Some(segs) = tasks[idx].lock().unwrap().take() else {
                                continue;
                            };
                            match try_merge_partition_in_memory(&segs, schema, tracker, &mut sink, flush_bytes) {
                                Ok(PartitionMergeOutcome::Done(maybe_run)) => {
                                    *slots[idx].lock().unwrap() = Some(ParallelSlot::Done(maybe_run));
                                }
                                Ok(
                                    PartitionMergeOutcome::NeedRepartition | PartitionMergeOutcome::IsolateHeavyKey(_),
                                ) => {
                                    *slots[idx].lock().unwrap() = Some(ParallelSlot::RetrySerial(segs));
                                }
                                Err(e) => {
                                    error_cutoff.fetch_min(idx, Ordering::AcqRel);
                                    let mut guard = first_error.lock().unwrap();
                                    if guard.as_ref().is_none_or(|(prev, _)| idx < *prev) {
                                        *guard = Some((idx, e));
                                    }
                                    return;
                                }
                            }
                        }
                    });
                }
            });

            if let Some((_, err)) = first_error.into_inner().unwrap() {
                return Err(err);
            }

            // Collect merged runs in partition order; retry any skewed partition serially with
            // the full query memory budget now that all parallel workers have released theirs.
            for slot in slots {
                match slot.into_inner().unwrap() {
                    Some(ParallelSlot::Done(Some(seg))) => runs.push_segment(seg),
                    Some(ParallelSlot::Done(None)) | None => {}
                    Some(ParallelSlot::RetrySerial(segs)) => {
                        let sink = match serial_sink.as_mut() {
                            Some(s) => s,
                            None => serial_sink.insert(RunSink::create(&tracker)?),
                        };
                        merge_spilled_group_partition(segs, &schema, 0, 0, &mut runs, &tracker, sink)?;
                    }
                }
            }
        }

        let max_batch_bytes = spill_output_batch_bytes(tracker.limit());
        let merge = if runs.is_empty() {
            None
        } else {
            Some(runs.into_merge(&tracker, Box::new(|a: &(u64, Vec<Value>), b| a.0.cmp(&b.0)))?)
        };
        Ok(Self {
            done: merge.is_none(),
            merge,
            schema: BatchSchema {
                types: vec![ColumnType::Mixed; names.len()],
                names: names.clone(),
            },
            names,
            max_batch_bytes,
        })
    }

    pub(crate) fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        if self.done {
            return Ok(None);
        }
        let Some(merge) = self.merge.as_mut() else {
            self.done = true;
            return Ok(None);
        };
        let num_cols = self.names.len();
        let mut cols: Vec<TypedColumnBuilder> = (0..num_cols).map(|_| TypedColumnBuilder::with_capacity(64)).collect();
        let mut row_count = 0usize;
        let mut batch_bytes = 0usize;
        while row_count < SPILL_OUTPUT_BATCH_ROWS && (row_count == 0 || batch_bytes < self.max_batch_bytes) {
            match merge.next()? {
                Some((_, row)) => {
                    for val in &row {
                        batch_bytes = batch_bytes.saturating_add(size_of::<Value>() + estimate_value(val));
                    }
                    for (col, val) in cols.iter_mut().zip(row) {
                        col.push_value(val);
                    }
                    row_count += 1;
                }
                None => {
                    self.done = true;
                    self.merge = None;
                    break;
                }
            }
        }
        if row_count == 0 {
            return Ok(None);
        }
        Ok(Some(ColumnBatch {
            columns: cols.into_iter().map(TypedColumnBuilder::finish).collect(),
            names: self.names.clone(),
            selection: SelectionVector::All,
            len: row_count,
        }))
    }
}

/// A spilled grouping's rows as a batch stream, for an operator above it (the outer grouping
/// of `COUNT(DISTINCT x)`).
impl BatchStream for SpilledGroupOutputStream {
    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        SpilledGroupOutputStream::next_batch(self)
    }

    fn schema(&self) -> &BatchSchema {
        &self.schema
    }

    fn close(&self) {}
}
