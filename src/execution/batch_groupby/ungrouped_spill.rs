//! External spill for ungrouped queries containing unbounded-memory accumulators
//! (`COUNT(DISTINCT)`, `SUM(DISTINCT)`, `AVG(DISTINCT)`, `PERCENTILE_DISC`) alongside any
//! `O(1)` scalar aggregates (`COUNT(*)`, `SUM`, `AVG`, `MIN`, `MAX`, `FIRST`, `LAST`, ...).
//!
//! When an ungrouped `BatchGroupByOperator` exceeds `--max-memory` (or `LOGQ_SPILL_GROUP_ROWS`),
//! unbounded accumulators spill their state to disk:
//! - `COUNT(DISTINCT)`: hash-partitioned deduplication across partitions, summed at finalize.
//! - `SUM(DISTINCT)` / `AVG(DISTINCT)`: hash-partitioned deduplication preserving exact
//!   first-occurrence `seq` so mixed/float sums agree bit-for-bit with sequential evaluation.
//! - `PERCENTILE_DISC`: bounded sorted runs merged via `k`-way merge to pick the exact rank.
//!
//! All other `O(1)` accumulators continue accumulating in place in memory.

use crate::common::types::Value;
use crate::execution::batch::{BatchToRowAdapter, ColumnBatch, TypedColumn};
use crate::execution::group_key::encode_value as encode_group_key_value;
use crate::execution::memory::{MemoryReservation, MemoryTracker, estimate_value};
use crate::execution::sort_spill::{SpillHook, SpillRow, SpilledRuns};
use crate::execution::spill::{
    MAX_SPILL_RECURSION_DEPTH, PartitionedSpillWriter, SpillBlockReader, SpillSegment, choose_hash_partitions,
    encode_value as spill_encode_value, partition_hash, put_bytes, spill_io_error,
};
use crate::execution::types::{
    AccumulatorKind, AccumulatorState, AggregateDef, AggregateError, Ordering, StreamError, StreamResult, SumState,
    cardinality_value, discrete_percentile_index, validate_percentile, value_cmp,
};
use hashbrown::HashMap;
use hashbrown::hash_map::EntryRef;

const KEY_OVERHEAD: usize = 64;

enum SlotSpill {
    /// `O(1)` accumulator kept in `state.accumulators[slot]`.
    InMemory,
    CountDistinct {
        writer: PartitionedSpillWriter,
        key_buf: Vec<u8>,
    },
    NumDistinct {
        is_avg: bool,
        writer: PartitionedSpillWriter,
        key_buf: Vec<u8>,
        next_seq: u64,
    },
    Percentile {
        percentile: f64,
        ordering: Ordering,
        runs: SpilledRuns,
        buf: Vec<(u64, Value)>,
        reservation: MemoryReservation,
        flush_bytes: usize,
        next_seq: u64,
    },
}

/// Spill manager for all unbounded accumulators of an ungrouped query.
pub(super) struct UngroupedSpill {
    slots: Vec<SlotSpill>,
    memory: MemoryTracker,
}

impl UngroupedSpill {
    /// Whether a single-group or ungrouped query with `defs` has at least one spillable unbounded
    /// accumulator and no non-spillable unbounded accumulator (`GroupAs`).
    pub(super) fn applicable(defs: &[AggregateDef]) -> bool {
        let has_unbounded = defs.iter().any(|d| {
            matches!(
                d.kind,
                AccumulatorKind::CountDistinct
                    | AccumulatorKind::SumDistinct
                    | AccumulatorKind::AvgDistinct
                    | AccumulatorKind::PercentileDisc { .. }
            )
        });
        let has_group_as = defs.iter().any(|d| matches!(d.kind, AccumulatorKind::GroupAs));
        has_unbounded && !has_group_as
    }

    /// Runtime equivalent of [`Self::applicable`] over decoded [`AccumulatorState`] slices,
    /// used when a single spilled group overflows memory during partition merging.
    pub(super) fn applicable_accumulators(accs: &[AccumulatorState]) -> bool {
        let has_unbounded = accs.iter().any(|a| {
            matches!(
                a,
                AccumulatorState::CountDistinct(_)
                    | AccumulatorState::SumDistinct(_)
                    | AccumulatorState::AvgDistinct(_)
                    | AccumulatorState::PercentileDisc(_)
            )
        });
        let has_group_as = accs.iter().any(|a| matches!(a, AccumulatorState::GroupAs(_)));
        has_unbounded && !has_group_as
    }

    /// Transition the live ungrouped `accumulators` into spilled mode, flushing every
    /// already-accumulated distinct/percentile item to disk and clearing their in-memory buffers.
    pub(super) fn from_accumulators(
        accumulators: &mut [AccumulatorState],
        memory: MemoryTracker,
    ) -> StreamResult<Self> {
        let (num_parts, flush_bytes) = choose_hash_partitions(memory.limit());
        let pct_flush = memory
            .limit()
            .map(|b| (b / 4).clamp(16 * 1024, 512 * 1024))
            .unwrap_or(256 * 1024);
        let mut slots = Vec::with_capacity(accumulators.len());
        let hook = SpillHook::from_env();

        for acc in accumulators.iter_mut() {
            let is_avg = matches!(acc, AccumulatorState::AvgDistinct(_));
            match acc {
                AccumulatorState::CountDistinct(set) => {
                    let mut writer = PartitionedSpillWriter::create(num_parts, flush_bytes)?;
                    let mut spill_err: Option<StreamError> = None;
                    set.for_each_canonical_bytes(|key| {
                        if spill_err.is_some() {
                            return;
                        }
                        let p = (partition_hash(key, 0) as usize) % num_parts;
                        put_bytes(writer.buf(p), key);
                        if let Err(err) = writer.maybe_flush(p) {
                            spill_err = Some(err);
                        }
                    });
                    if let Some(err) = spill_err {
                        return Err(err);
                    }
                    set.clear();
                    slots.push(SlotSpill::CountDistinct {
                        writer,
                        key_buf: Vec::new(),
                    });
                }
                AccumulatorState::SumDistinct(state) | AccumulatorState::AvgDistinct(state) => {
                    let mut writer = PartitionedSpillWriter::create(num_parts, flush_bytes)?;
                    let mut key_buf = Vec::new();
                    let mut next_seq = 0u64;
                    let mut spill_err: Option<StreamError> = None;
                    state.for_each_value(|val| {
                        if spill_err.is_some() {
                            return;
                        }
                        key_buf.clear();
                        encode_group_key_value(&val, &mut key_buf);
                        let p = (partition_hash(&key_buf, 0) as usize) % num_parts;
                        let buf = writer.buf(p);
                        buf.extend_from_slice(&next_seq.to_le_bytes());
                        put_bytes(buf, &key_buf);
                        spill_encode_value(&val, buf);
                        next_seq += 1;
                        if let Err(err) = writer.maybe_flush(p) {
                            spill_err = Some(err);
                        }
                    });
                    if let Some(err) = spill_err {
                        return Err(err);
                    }
                    state.clear();
                    slots.push(SlotSpill::NumDistinct {
                        is_avg,
                        writer,
                        key_buf,
                        next_seq,
                    });
                }
                AccumulatorState::PercentileDisc(state) => {
                    let percentile = state.percentile.into_inner();
                    validate_percentile(percentile)?;
                    let ordering = state.ordering;
                    let mut runs = SpilledRuns::create(hook)?;
                    let mut buf: Vec<(u64, Value)> =
                        state.values.drain(..).enumerate().map(|(i, v)| (i as u64, v)).collect();
                    state.values_payload_bytes = 0;
                    let next_seq = buf.len() as u64;
                    flush_percentile_run(&mut buf, ordering, &mut runs)?;
                    slots.push(SlotSpill::Percentile {
                        percentile,
                        ordering,
                        runs,
                        buf,
                        reservation: MemoryReservation::new(memory.clone()),
                        flush_bytes: pct_flush,
                        next_seq,
                    });
                }
                _ => slots.push(SlotSpill::InMemory),
            }
        }
        Ok(Self { slots, memory })
    }

    #[inline]
    pub(super) fn is_spilled_slot(&self, slot: usize) -> bool {
        !matches!(self.slots[slot], SlotSpill::InMemory)
    }

    pub(super) fn push_column(&mut self, slot: usize, column: &TypedColumn, row: usize) -> StreamResult<()> {
        let (null, missing) = column.masks();
        if !missing.is_set(row) || !null.is_set(row) {
            return Ok(());
        }
        let val = BatchToRowAdapter::extract_value(column, row);
        self.push_value(slot, &val)
    }

    pub(super) fn push_value(&mut self, slot: usize, val: &Value) -> StreamResult<()> {
        if matches!(val, Value::Null | Value::Missing) {
            return Ok(());
        }
        match &mut self.slots[slot] {
            SlotSpill::InMemory => unreachable!("caller checks is_spilled_slot"),
            SlotSpill::CountDistinct { writer, key_buf } => {
                key_buf.clear();
                encode_group_key_value(val, key_buf);
                let p = (partition_hash(key_buf, 0) as usize) % writer.num_parts();
                put_bytes(writer.buf(p), key_buf);
                writer.maybe_flush(p)
            }
            SlotSpill::NumDistinct {
                writer,
                key_buf,
                next_seq,
                ..
            } => {
                if !matches!(val, Value::Int(_) | Value::Float(_)) {
                    return Err(StreamError::Aggregate(AggregateError::InvalidType));
                }
                key_buf.clear();
                encode_group_key_value(val, key_buf);
                let p = (partition_hash(key_buf, 0) as usize) % writer.num_parts();
                let buf = writer.buf(p);
                buf.extend_from_slice(&next_seq.to_le_bytes());
                put_bytes(buf, key_buf);
                spill_encode_value(val, buf);
                *next_seq += 1;
                writer.maybe_flush(p)
            }
            SlotSpill::Percentile {
                ordering,
                runs,
                buf,
                reservation,
                flush_bytes,
                next_seq,
                ..
            } => {
                let seq = *next_seq;
                *next_seq += 1;
                let item_bytes = std::mem::size_of::<(u64, Value)>() + estimate_value(val);
                if reservation.is_enabled() {
                    if let Err(StreamError::MemoryBudgetExceeded) = reservation.add(item_bytes) {
                        if !buf.is_empty() {
                            flush_percentile_run(buf, *ordering, runs)?;
                            reservation.resize(0)?;
                            reservation.add(item_bytes)?;
                        } else {
                            return Err(StreamError::MemoryBudgetExceeded);
                        }
                    }
                }
                buf.push((seq, val.clone()));
                let buffered_bytes = if reservation.is_enabled() {
                    reservation.bytes()
                } else {
                    buf.len().saturating_mul(std::mem::size_of::<(u64, Value)>())
                };
                if buffered_bytes >= *flush_bytes {
                    flush_percentile_run(buf, *ordering, runs)?;
                    reservation.resize(0)?;
                }
                Ok(())
            }
        }
    }

    /// Append all items from a spilled partial accumulator chunk into the corresponding spilled
    /// slot (used to finalize a single oversized group externally across multiple spill chunks).
    pub(super) fn push_accumulator(&mut self, slot: usize, acc: AccumulatorState) -> StreamResult<()> {
        match (&mut self.slots[slot], acc) {
            (SlotSpill::CountDistinct { writer, .. }, AccumulatorState::CountDistinct(set)) => {
                let num_parts = writer.num_parts();
                let mut spill_err: Option<StreamError> = None;
                set.for_each_canonical_bytes(|key| {
                    if spill_err.is_some() {
                        return;
                    }
                    let p = (partition_hash(key, 0) as usize) % num_parts;
                    put_bytes(writer.buf(p), key);
                    if let Err(err) = writer.maybe_flush(p) {
                        spill_err = Some(err);
                    }
                });
                if let Some(err) = spill_err {
                    return Err(err);
                }
                Ok(())
            }
            (
                SlotSpill::NumDistinct {
                    writer,
                    key_buf,
                    next_seq,
                    ..
                },
                AccumulatorState::SumDistinct(state) | AccumulatorState::AvgDistinct(state),
            ) => {
                let num_parts = writer.num_parts();
                let mut spill_err: Option<StreamError> = None;
                state.for_each_value(|val| {
                    if spill_err.is_some() {
                        return;
                    }
                    key_buf.clear();
                    encode_group_key_value(&val, key_buf);
                    let p = (partition_hash(key_buf, 0) as usize) % num_parts;
                    let buf = writer.buf(p);
                    buf.extend_from_slice(&next_seq.to_le_bytes());
                    put_bytes(buf, key_buf);
                    spill_encode_value(&val, buf);
                    *next_seq += 1;
                    if let Err(err) = writer.maybe_flush(p) {
                        spill_err = Some(err);
                    }
                });
                if let Some(err) = spill_err {
                    return Err(err);
                }
                Ok(())
            }
            (SlotSpill::Percentile { .. }, AccumulatorState::PercentileDisc(state)) => {
                for val in state.values {
                    self.push_value(slot, &val)?;
                }
                Ok(())
            }
            _ => unreachable!("caller checks is_spilled_slot and matching accumulator kind"),
        }
    }

    /// Finalize every slot into its single output [`Value`].
    pub(super) fn finish_values(mut self, accumulators: &mut [AccumulatorState]) -> StreamResult<Vec<Value>> {
        // Flush all buffered percentile runs and release their reservations up front so later
        // k-way merges or hash-partition finalizations do not compete with residual buffers.
        for slot in &mut self.slots {
            if let SlotSpill::Percentile {
                ordering,
                runs,
                buf,
                reservation,
                ..
            } = slot
            {
                flush_percentile_run(buf, *ordering, runs)?;
                reservation.resize(0)?;
            }
        }

        let mut row_values = Vec::with_capacity(accumulators.len());
        let tracker = self.memory;

        for (slot, acc) in self.slots.into_iter().zip(accumulators.iter_mut()) {
            let val = match slot {
                SlotSpill::InMemory => acc.finalize()?,
                SlotSpill::CountDistinct { writer, .. } => {
                    let segs = writer.finish()?;
                    let mut total = 0u64;
                    for seg in segs.into_iter().flatten() {
                        total = total
                            .checked_add(count_distinct_partition(seg, 0, 0, &tracker)?)
                            .ok_or(AggregateError::CardinalityOverflow)?;
                    }
                    cardinality_value(total)?
                }
                SlotSpill::NumDistinct { is_avg, writer, .. } => {
                    let segs = writer.finish()?;
                    finalize_num_distinct(segs, is_avg, &tracker)?
                }
                SlotSpill::Percentile {
                    percentile,
                    ordering,
                    runs,
                    next_seq,
                    ..
                } => {
                    if next_seq == 0 {
                        Value::Null
                    } else {
                        let rank = discrete_percentile_index(next_seq as usize, percentile);
                        let mut merge = runs.into_merge(
                            &tracker,
                            Box::new(move |a: &(u64, Value), b: &(u64, Value)| {
                                value_cmp(&a.1, &b.1, &ordering).then(a.0.cmp(&b.0))
                            }),
                        )?;
                        let mut result = Value::Null;
                        for i in 0..=rank {
                            let Some((_, v)) = merge.next()? else {
                                break;
                            };
                            if i == rank {
                                result = v;
                            }
                        }
                        result
                    }
                }
            };
            row_values.push(val);
        }
        Ok(row_values)
    }

    /// Finalize every column into the single output row (`ColumnBatch` of length 1).
    pub(super) fn finish(self, accumulators: &mut [AccumulatorState], names: Vec<String>) -> StreamResult<ColumnBatch> {
        let row_values = self.finish_values(accumulators)?;
        let columns = row_values
            .into_iter()
            .map(|v| crate::execution::json_batch_scan::typed_column(vec![v]))
            .collect();
        Ok(ColumnBatch {
            columns,
            names,
            selection: crate::simd::selection::SelectionVector::All,
            len: 1,
        })
    }
}

fn flush_percentile_run(buf: &mut Vec<(u64, Value)>, ordering: Ordering, runs: &mut SpilledRuns) -> StreamResult<()> {
    if buf.is_empty() {
        return Ok(());
    }
    buf.sort_by(|a, b| value_cmp(&a.1, &b.1, &ordering).then(a.0.cmp(&b.0)));
    let mut writer = runs.begin_run()?;
    for item in buf.drain(..) {
        item.encode(writer.row());
        writer.end_row()?;
    }
    writer.finish()
}

fn count_distinct_partition(seg: SpillSegment, seed: u64, depth: usize, tracker: &MemoryTracker) -> StreamResult<u64> {
    let attempt: StreamResult<Option<u64>> = (|| {
        let mut seen: HashMap<Vec<u8>, ()> = HashMap::new();
        let mut mem = MemoryReservation::new(tracker.clone());
        let mut reader = SpillBlockReader::open(seg.clone());
        while !reader.is_exhausted() {
            let key = reader.bytes().map_err(spill_io_error)?;
            let EntryRef::Vacant(entry) = seen.entry_ref(key.as_slice()) else {
                continue;
            };
            if mem.is_enabled() && mem.add(KEY_OVERHEAD.saturating_add(key.len())).is_err() {
                return Ok(None);
            }
            entry.insert(());
        }
        Ok(Some(seen.len() as u64))
    })();

    match attempt? {
        Some(count) => Ok(count),
        None => {
            if depth >= MAX_SPILL_RECURSION_DEPTH {
                return Err(StreamError::MemoryBudgetExceeded);
            }
            let next_seed = seed + 1;
            let (sub_parts, sub_flush) = choose_hash_partitions(tracker.limit());
            let mut sub_writer = PartitionedSpillWriter::create(sub_parts, sub_flush)?;
            {
                let mut reader = SpillBlockReader::open(seg);
                while !reader.is_exhausted() {
                    let key = reader.bytes().map_err(spill_io_error)?;
                    let p = (partition_hash(&key, next_seed) as usize) % sub_parts;
                    put_bytes(sub_writer.buf(p), &key);
                    sub_writer.maybe_flush(p)?;
                }
            }
            let mut total = 0u64;
            for sub in sub_writer.finish()?.into_iter().flatten() {
                total = total
                    .checked_add(count_distinct_partition(sub, next_seed, depth + 1, tracker)?)
                    .ok_or(AggregateError::CardinalityOverflow)?;
            }
            Ok(total)
        }
    }
}

fn decode_num_record(reader: &mut SpillBlockReader) -> std::io::Result<(u64, Vec<u8>, Value)> {
    let seq = u64::from_le_bytes(reader.fixed()?);
    let key = reader.bytes()?;
    let val = reader.value()?;
    Ok((seq, key, val))
}

struct NumDedupAcc<'a> {
    sum: &'a mut SumState,
    count: &'a mut u64,
    tracker: &'a MemoryTracker,
}

fn dedup_num_partition(seg: SpillSegment, seed: u64, depth: usize, acc: &mut NumDedupAcc<'_>) -> StreamResult<()> {
    let attempt: StreamResult<Option<()>> = (|| {
        let mut seen: HashMap<Vec<u8>, Value> = HashMap::new();
        let mut mem = MemoryReservation::new(acc.tracker.clone());
        let mut reader = SpillBlockReader::open(seg.clone());
        while !reader.is_exhausted() {
            let (_seq, key, val) = decode_num_record(&mut reader).map_err(spill_io_error)?;
            let EntryRef::Vacant(entry) = seen.entry_ref(key.as_slice()) else {
                continue;
            };
            let entry_bytes = KEY_OVERHEAD
                .saturating_add(key.len())
                .saturating_add(std::mem::size_of::<Value>());
            if mem.is_enabled() && mem.add(entry_bytes).is_err() {
                return Ok(None);
            }
            entry.insert(val);
        }
        // `SumState` is exact and commutative/associative for both integers and floats,
        // so deduplicated values fold directly per partition without order-preserving runs.
        for (_, val) in seen {
            match val {
                Value::Int(i) => acc.sum.add_int(i)?,
                Value::Float(f) => acc.sum.add_f64(f.into_inner()),
                _ => return Err(StreamError::Aggregate(AggregateError::InvalidType)),
            }
            *acc.count = acc.count.checked_add(1).ok_or(AggregateError::CardinalityOverflow)?;
        }
        Ok(Some(()))
    })();

    match attempt? {
        Some(()) => Ok(()),
        None => {
            if depth >= MAX_SPILL_RECURSION_DEPTH {
                return Err(StreamError::MemoryBudgetExceeded);
            }
            let next_seed = seed + 1;
            let (sub_parts, sub_flush) = choose_hash_partitions(acc.tracker.limit());
            let mut sub_writer = PartitionedSpillWriter::create(sub_parts, sub_flush)?;
            {
                let mut reader = SpillBlockReader::open(seg);
                while !reader.is_exhausted() {
                    let (seq, key, val) = decode_num_record(&mut reader).map_err(spill_io_error)?;
                    let p = (partition_hash(&key, next_seed) as usize) % sub_parts;
                    let buf = sub_writer.buf(p);
                    buf.extend_from_slice(&seq.to_le_bytes());
                    put_bytes(buf, &key);
                    spill_encode_value(&val, buf);
                    sub_writer.maybe_flush(p)?;
                }
            }
            for sub in sub_writer.finish()?.into_iter().flatten() {
                dedup_num_partition(sub, next_seed, depth + 1, acc)?;
            }
            Ok(())
        }
    }
}

fn finalize_num_distinct(
    segs: Vec<Option<SpillSegment>>,
    is_avg: bool,
    tracker: &MemoryTracker,
) -> StreamResult<Value> {
    let mut sum = SumState::Empty;
    let mut count = 0u64;
    let mut acc = NumDedupAcc {
        sum: &mut sum,
        count: &mut count,
        tracker,
    };
    for seg in segs.into_iter().flatten() {
        dedup_num_partition(seg, 0, 0, &mut acc)?;
    }
    if count == 0 {
        return Ok(Value::Null);
    }
    if is_avg {
        Ok(sum.finalize_avg(count)?)
    } else {
        Ok(sum.finalize()?)
    }
}
