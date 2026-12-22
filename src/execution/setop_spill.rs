//! Shared hash-partitioned spill infrastructure for row and batch `INTERSECT [ALL]` and
//! `EXCEPT [ALL]` operators.
//!
//! Both pipelines build their right-side multiplicity index through [`RightKeyIndexBuilder`]
//! (staying in memory while small, transitioning seamlessly to LZ4-compressed hash partitions
//! under `--max-memory` or `LOGQ_SPILL_SETOP_ROWS`), evaluate matching left/right partitions with
//! [`eval_spilled_setop_partition`] (recursively repartitioning skewed buckets with single-key
//! fast-fail), and emit sequence-tagged runs to restore exact left arrival order.

use crate::execution::memory::{MemoryReservation, MemoryTracker};
use crate::execution::sort_spill::SpilledRuns;
use crate::execution::spill::{
    PartitionedSpillWriter, SpillAdmission, SpillBlockReader, SpillSegment, can_spill_hash, choose_hash_partitions,
    hash_index_soft_limit, partition_hash, put_bytes, repartition_paired_segments, spill_io_error, spill_row_threshold,
    try_admit_spillable,
};
use crate::execution::types::StreamResult;
use hashbrown::HashMap;
use hashbrown::hash_map::EntryRef;

/// Retained bytes per unique key stored in the right-side multiset, beyond the encoded bytes.
pub(crate) const SETOP_KEY_OVERHEAD: usize = 64;

/// Shared evaluation mode for `INTERSECT [ALL]` and `EXCEPT [ALL]`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SetFilterMode {
    Intersect { all: bool },
    Except { all: bool },
}

impl SetFilterMode {
    /// Evaluate one left-side `key` against the right-side multiplicity map `counts`, mutating
    /// `counts` in place for `INTERSECT` deduplication or `ALL` multiset consumption and returning
    /// `true` iff this left row survives.
    #[inline]
    pub(crate) fn matches(self, counts: &mut HashMap<Vec<u8>, usize>, key: &[u8]) -> bool {
        match self {
            Self::Intersect { all } => {
                if let Some(count) = counts.get_mut(key) {
                    if *count > 0 {
                        if all {
                            *count -= 1;
                        } else {
                            *count = 0;
                        }
                        return true;
                    }
                }
                false
            }
            Self::Except { all } => {
                if let Some(count) = counts.get_mut(key) {
                    if *count > 0 {
                        if all {
                            *count -= 1;
                        }
                        return false;
                    }
                }
                true
            }
        }
    }
}

/// Completed right-side multiplicity store: either an in-memory map with its [`MemoryReservation`]
/// or LZ4-compressed hash-partitioned [`SpillSegment`]s.
pub(crate) enum RightKeyStore {
    InMemory {
        counts: HashMap<Vec<u8>, usize>,
        reservation: MemoryReservation,
    },
    Spilled {
        segments: Vec<Option<SpillSegment>>,
        memory: MemoryTracker,
    },
}

/// Incrementally builds a right-side multiplicity index in memory and transparently transitions to
/// hash-partitioned spill once the soft memory threshold or `LOGQ_SPILL_SETOP_ROWS` is reached.
pub(crate) struct RightKeyIndexBuilder {
    memory: MemoryTracker,
    spill_hook: Option<usize>,
    can_spill: bool,
    soft_limit: Option<usize>,
    counts: HashMap<Vec<u8>, usize>,
    reservation: MemoryReservation,
    writers: Option<PartitionedSpillWriter>,
}

impl RightKeyIndexBuilder {
    pub(crate) fn new(memory: MemoryTracker) -> Self {
        let spill_hook = spill_row_threshold("LOGQ_SPILL_SETOP_ROWS");
        let can_spill = can_spill_hash(&memory, spill_hook);
        let soft_limit = hash_index_soft_limit(&memory);
        let reservation = MemoryReservation::new(memory.clone());
        Self {
            memory,
            spill_hook,
            can_spill,
            soft_limit,
            counts: HashMap::new(),
            reservation,
            writers: None,
        }
    }

    pub(crate) fn insert_key(&mut self, key: &[u8]) -> StreamResult<()> {
        if let Some(ws) = self.writers.as_mut() {
            let p = (partition_hash(key, 0) as usize) % ws.num_parts();
            let buf = ws.buf(p);
            put_bytes(buf, key);
            buf.extend_from_slice(&1u64.to_le_bytes());
            return ws.maybe_flush(p);
        }

        let entry_bytes = SETOP_KEY_OVERHEAD.saturating_add(key.len());
        let current_items = self.counts.len();
        match self.counts.entry_ref(key) {
            EntryRef::Occupied(mut entry) => {
                *entry.get_mut() += 1;
                Ok(())
            }
            EntryRef::Vacant(entry) => {
                match try_admit_spillable(
                    &mut self.reservation,
                    entry_bytes,
                    current_items,
                    self.spill_hook,
                    self.can_spill,
                    self.soft_limit,
                )? {
                    SpillAdmission::Spill => self.spill_with_key(key),
                    SpillAdmission::Admitted => {
                        entry.insert(1);
                        Ok(())
                    }
                }
            }
        }
    }

    fn spill_with_key(&mut self, key: &[u8]) -> StreamResult<()> {
        let budget_hint = self.memory.available().or_else(|| self.memory.limit());
        let (num_parts, flush_bytes) = choose_hash_partitions(budget_hint);
        let mut ws = PartitionedSpillWriter::create(&self.memory, num_parts, flush_bytes)?;
        for (k, c) in self.counts.drain() {
            let p = (partition_hash(&k, 0) as usize) % num_parts;
            let buf = ws.buf(p);
            put_bytes(buf, &k);
            buf.extend_from_slice(&(c as u64).to_le_bytes());
            ws.maybe_flush(p)?;
        }
        self.counts = HashMap::new();
        self.reservation.resize(0)?;
        let p = (partition_hash(key, 0) as usize) % num_parts;
        let buf = ws.buf(p);
        put_bytes(buf, key);
        buf.extend_from_slice(&1u64.to_le_bytes());
        ws.maybe_flush(p)?;
        self.writers = Some(ws);
        Ok(())
    }

    pub(crate) fn finish(self) -> StreamResult<RightKeyStore> {
        if let Some(ws) = self.writers {
            Ok(RightKeyStore::Spilled {
                segments: ws.finish()?,
                memory: self.memory,
            })
        } else {
            Ok(RightKeyStore::InMemory {
                counts: self.counts,
                reservation: self.reservation,
            })
        }
    }
}

/// Left-side row payload carried through hash-partitioned `INTERSECT`/`EXCEPT` spill and written
/// into sequence-ordered output runs for exact left arrival-order restoration.
pub(crate) trait SetOpLeftPayload: Sized {
    /// Encode `(seq, key, payload)` into a partitioned left-side spill buffer.
    fn encode_partitioned(seq: u64, key: &[u8], payload: &Self, out: &mut Vec<u8>);
    /// Decode `(seq, key, payload)` from a partitioned left-side spill stream.
    fn decode_partitioned(reader: &mut SpillBlockReader) -> std::io::Result<(u64, Vec<u8>, Self)>;
    /// Encode `(seq, payload)` into a sorted output run for k-way merge by `seq`.
    fn encode_run(seq: u64, payload: &Self, out: &mut Vec<u8>);
}

/// Evaluate one spilled `(right_seg, left_seg)` partition pair, writing surviving left rows as
/// `seq`-ordered runs into `runs` and recursively repartitioning if the right partition exceeds
/// `tracker`'s remaining budget.
pub(crate) fn eval_spilled_setop_partition<P: SetOpLeftPayload>(
    right_seg: Option<SpillSegment>,
    left_seg: SpillSegment,
    mode: SetFilterMode,
    seed: u64,
    depth: usize,
    runs: &mut SpilledRuns,
    tracker: &MemoryTracker,
) -> StreamResult<()> {
    let (_, flush_bytes) = choose_hash_partitions(tracker.limit());
    // Fast path when the right partition is empty:
    // - INTERSECT drops all left rows immediately
    // - EXCEPT emits all left rows directly as one sorted run
    if right_seg.is_none() {
        if matches!(mode, SetFilterMode::Except { .. }) {
            let mut reader = SpillBlockReader::open(left_seg);
            let mut run_writer = runs.begin_run_with_flush(flush_bytes)?;
            while !reader.is_exhausted() {
                let (seq, _, payload) = P::decode_partitioned(&mut reader).map_err(spill_io_error)?;
                P::encode_run(seq, &payload, run_writer.row());
                run_writer.end_row()?;
            }
            run_writer.finish()?;
        }
        return Ok(());
    }

    let rseg = right_seg.unwrap();
    let fit = {
        let mut counts: HashMap<Vec<u8>, usize> = HashMap::new();
        let mut part_mem = MemoryReservation::new(tracker.clone());
        let mut r_reader = SpillBlockReader::open(rseg.clone());
        let mut fit = true;
        while !r_reader.is_exhausted() {
            let key = r_reader.bytes().map_err(spill_io_error)?;
            let count = u64::from_le_bytes(r_reader.fixed().map_err(spill_io_error)?) as usize;
            match counts.entry_ref(key.as_slice()) {
                EntryRef::Occupied(mut entry) => {
                    *entry.get_mut() = entry.get().saturating_add(count);
                }
                EntryRef::Vacant(entry) => {
                    if part_mem.is_enabled() && part_mem.add(SETOP_KEY_OVERHEAD.saturating_add(key.len())).is_err() {
                        fit = false;
                        break;
                    }
                    entry.insert(count);
                }
            }
        }
        if fit {
            let mut l_reader = SpillBlockReader::open(left_seg.clone());
            let mut run_writer = runs.begin_run_with_flush(flush_bytes)?;
            let mut prev_seq: Option<u64> = None;
            while !l_reader.is_exhausted() {
                let (seq, key, payload) = P::decode_partitioned(&mut l_reader).map_err(spill_io_error)?;
                debug_assert!(prev_seq.is_none_or(|p| p < seq));
                prev_seq = Some(seq);
                if mode.matches(&mut counts, key.as_slice()) {
                    P::encode_run(seq, &payload, run_writer.row());
                    run_writer.end_row()?;
                }
            }
            run_writer.finish()?;
        }
        fit
    };

    if fit {
        return Ok(());
    }

    let (sub_r_segs, sub_l_segs, next_seed, next_depth) = repartition_paired_segments(
        Some(rseg),
        left_seg,
        seed,
        depth,
        tracker,
        |reader, s, writer, key_tracker| {
            while !reader.is_exhausted() {
                let key = reader.bytes().map_err(spill_io_error)?;
                let count = u64::from_le_bytes(reader.fixed().map_err(spill_io_error)?);
                let q = key_tracker.route(&key, s);
                let buf = writer.buf(q);
                put_bytes(buf, &key);
                buf.extend_from_slice(&count.to_le_bytes());
                writer.maybe_flush(q)?;
            }
            Ok(())
        },
        |reader, s, writer, key_tracker| {
            while !reader.is_exhausted() {
                let (seq, key, payload) = P::decode_partitioned(reader).map_err(spill_io_error)?;
                let q = key_tracker.hash_partition(&key, s);
                P::encode_partitioned(seq, &key, &payload, writer.buf(q));
                writer.maybe_flush(q)?;
            }
            Ok(())
        },
    )?;
    for (sr, sl) in sub_r_segs.into_iter().zip(sub_l_segs) {
        if let Some(sl) = sl {
            eval_spilled_setop_partition::<P>(sr, sl, mode, next_seed, next_depth, runs, tracker)?;
        }
    }
    Ok(())
}
