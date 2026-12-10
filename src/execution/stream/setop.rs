//! Row-oriented set operations (`UNION`, `INTERSECT`, `EXCEPT`) and `DISTINCT`.

use super::{Record, RecordStream};
use crate::execution::group_key::encode_named_record_key;
use crate::execution::memory::{MemoryReservation, MemoryTracker};
use crate::execution::sort_spill::{RunMerge, SpillHook, SpillRow, SpilledRuns};
use crate::execution::spill::{
    MAX_SPILL_RECURSION_DEPTH, MIN_HASH_SPILL_BUDGET, PartitionedSpillWriter, SpillBlockReader, SpillSegment,
    choose_hash_partitions, corrupt, partition_hash, put_bytes, spill_io_error, spill_row_threshold,
};
use crate::execution::types::{StreamError, StreamResult};
use hashbrown::HashMap;
use hashbrown::hash_map::EntryRef;

type RowRightStreamFactory = Box<dyn FnOnce() -> StreamResult<Box<dyn RecordStream>>>;

pub(crate) struct UnionStream {
    left: Box<dyn RecordStream>,
    right_factory: Option<RowRightStreamFactory>,
    right: Option<Box<dyn RecordStream>>,
    left_exhausted: bool,
}

impl UnionStream {
    pub(crate) fn new_lazy(left: Box<dyn RecordStream>, make_right: RowRightStreamFactory) -> Self {
        UnionStream {
            left,
            right_factory: Some(make_right),
            right: None,
            left_exhausted: false,
        }
    }
}

impl RecordStream for UnionStream {
    fn plan_children(&self) -> Vec<crate::execution::plan_trace::PlanChild<'_>> {
        std::iter::once(crate::execution::plan_trace::PlanChild::Row(self.left.as_ref()))
            .chain(self.right.as_deref().map(crate::execution::plan_trace::PlanChild::Row))
            .collect()
    }

    fn next(&mut self) -> StreamResult<Option<Record>> {
        if !self.left_exhausted {
            if let Some(record) = self.left.next()? {
                return Ok(Some(record));
            }
            self.left.close();
            self.left_exhausted = true;
        }
        if self.right.is_none() {
            if let Some(factory) = self.right_factory.take() {
                self.right = Some(factory()?);
            } else {
                return Ok(None);
            }
        }
        self.right.as_mut().expect("right stream initialized").next()
    }

    fn close(&self) {
        self.left.close();
        if let Some(right) = &self.right {
            right.close();
        }
    }
}

pub(crate) type SetOpRightBag = hashbrown::HashMap<Vec<u8>, usize>;

pub(crate) struct TrackedSetOpRightBag {
    pub(crate) bag: SetOpRightBag,
    _reservation: MemoryReservation,
}

pub(crate) fn build_setop_right_set(
    mut right: Box<dyn RecordStream>,
    memory: &crate::execution::memory::MemoryTracker,
) -> StreamResult<TrackedSetOpRightBag> {
    let mut right_set: SetOpRightBag = hashbrown::HashMap::new();
    let mut reservation = MemoryReservation::new(memory.clone());
    let mut key_buf = Vec::new();
    while let Some(record) = right.next()? {
        encode_named_record_key(&record, &mut key_buf);
        if !right_set.contains_key(&key_buf) {
            reservation.add(crate::execution::memory::estimate_record(&record).saturating_add(32))?;
        }
        *right_set.entry_ref(&key_buf).or_insert(0) += 1;
    }
    right.close();
    Ok(TrackedSetOpRightBag {
        bag: right_set,
        _reservation: reservation,
    })
}

pub(crate) struct IntersectStream {
    left: Box<dyn RecordStream>,
    right_set: TrackedSetOpRightBag,
    all: bool,
    key_buf: Vec<u8>,
}

impl IntersectStream {
    pub(crate) fn from_right_set(left: Box<dyn RecordStream>, right_set: TrackedSetOpRightBag, all: bool) -> Self {
        IntersectStream {
            left,
            right_set,
            all,
            key_buf: Vec::new(),
        }
    }
}

impl RecordStream for IntersectStream {
    fn plan_children(&self) -> Vec<crate::execution::plan_trace::PlanChild<'_>> {
        vec![crate::execution::plan_trace::PlanChild::Row(self.left.as_ref())]
    }

    fn next(&mut self) -> StreamResult<Option<Record>> {
        while let Some(record) = self.left.next()? {
            encode_named_record_key(&record, &mut self.key_buf);
            if let Some(count) = self.right_set.bag.get_mut(&self.key_buf) {
                if *count > 0 {
                    if self.all {
                        *count -= 1;
                    } else {
                        self.right_set.bag.remove(&self.key_buf);
                    }
                    return Ok(Some(record));
                }
            }
        }
        Ok(None)
    }

    fn close(&self) {
        self.left.close();
    }
}

pub(crate) struct ExceptStream {
    left: Box<dyn RecordStream>,
    right_set: TrackedSetOpRightBag,
    all: bool,
    key_buf: Vec<u8>,
}

impl ExceptStream {
    pub(crate) fn from_right_set(left: Box<dyn RecordStream>, right_set: TrackedSetOpRightBag, all: bool) -> Self {
        ExceptStream {
            left,
            right_set,
            all,
            key_buf: Vec::new(),
        }
    }
}

impl RecordStream for ExceptStream {
    fn plan_children(&self) -> Vec<crate::execution::plan_trace::PlanChild<'_>> {
        vec![crate::execution::plan_trace::PlanChild::Row(self.left.as_ref())]
    }

    fn next(&mut self) -> StreamResult<Option<Record>> {
        while let Some(record) = self.left.next()? {
            encode_named_record_key(&record, &mut self.key_buf);
            if self.all {
                if let Some(count) = self.right_set.bag.get_mut(&self.key_buf) {
                    if *count > 0 {
                        *count -= 1;
                        continue;
                    }
                }
                return Ok(Some(record));
            } else if !self.right_set.bag.contains_key(&self.key_buf) {
                return Ok(Some(record));
            }
        }
        Ok(None)
    }

    fn close(&self) {
        self.left.close();
    }
}

/// Retained bytes of a stored DISTINCT key besides its encoded payload: hash-table slot +
/// spare capacity + heap allocation header (matches `BatchDistinctOperator`).
const DISTINCT_KEY_OVERHEAD: usize = 64;
const ROW_DISTINCT_TAG_EMITTED: u8 = 0;
const ROW_DISTINCT_TAG_CANDIDATE: u8 = 1;

struct RowDistinctSpillDrain {
    merge: RunMerge<(u64, Record)>,
    pending_error: Option<StreamError>,
}

pub(crate) struct DistinctStream {
    source: Box<dyn RecordStream>,
    seen: HashMap<Vec<u8>, ()>,
    key_buf: Vec<u8>,
    reservation: MemoryReservation,
    spill_hook_rows: Option<usize>,
    spilled: Option<RowDistinctSpillDrain>,
}

impl DistinctStream {
    #[cfg(test)]
    pub(crate) fn new(source: Box<dyn RecordStream>, max_memory: Option<usize>) -> Self {
        Self::new_with_memory_tracker(source, MemoryTracker::new(max_memory))
    }

    pub(crate) fn new_with_memory_tracker(source: Box<dyn RecordStream>, memory: MemoryTracker) -> Self {
        DistinctStream {
            source,
            seen: HashMap::new(),
            key_buf: Vec::new(),
            reservation: MemoryReservation::new(memory),
            spill_hook_rows: spill_row_threshold("LOGQ_SPILL_DISTINCT_ROWS"),
            spilled: None,
        }
    }

    fn can_spill(&self) -> bool {
        self.spill_hook_rows.is_some()
            || self
                .reservation
                .tracker()
                .limit()
                .is_some_and(|limit| limit >= MIN_HASH_SPILL_BUDGET)
    }

    fn transition_to_spill(&mut self, overflow_record: Record) -> StreamResult<()> {
        let tracker = self.reservation.tracker();
        let (num_parts, flush_bytes) = choose_hash_partitions(tracker.limit());
        let mut writer = PartitionedSpillWriter::create(num_parts, flush_bytes)?;

        // Write keys already emitted to downstream first (tag 0) so every later duplicate
        // of a pre-spill row is suppressed during partition deduplication without re-emitting.
        for (key_bytes, ()) in self.seen.drain() {
            let p = (partition_hash(&key_bytes, 0) as usize) % num_parts;
            let buf = writer.buf(p);
            buf.push(ROW_DISTINCT_TAG_EMITTED);
            put_bytes(buf, &key_bytes);
            writer.maybe_flush(p)?;
        }
        self.seen = HashMap::new();
        self.reservation.resize(0)?;

        let mut seq = 0u64;
        let mut key_buf = Vec::new();
        let mut write_candidate = |rec: &Record| -> StreamResult<()> {
            encode_named_record_key(rec, &mut key_buf);
            let p = (partition_hash(&key_buf, 0) as usize) % num_parts;
            let buf = writer.buf(p);
            buf.push(ROW_DISTINCT_TAG_CANDIDATE);
            buf.extend_from_slice(&seq.to_le_bytes());
            put_bytes(buf, &key_buf);
            rec.encode(buf);
            seq += 1;
            writer.maybe_flush(p)
        };

        write_candidate(&overflow_record)?;
        let mut pending_error = None;
        loop {
            match self.source.next() {
                Ok(Some(rec)) => write_candidate(&rec)?,
                Ok(None) => break,
                Err(StreamError::MemoryBudgetExceeded) => return Err(StreamError::MemoryBudgetExceeded),
                Err(err) => {
                    pending_error = Some(err);
                    break;
                }
            }
        }
        self.source.close();

        let mut runs = SpilledRuns::create(SpillHook::from_env())?;
        for seg in writer.finish()?.into_iter().flatten() {
            dedup_row_distinct_partition(seg, 0, 0, &mut runs, &tracker)?;
        }
        let merge = runs.into_merge(&tracker, Box::new(|a: &(u64, Record), b: &(u64, Record)| a.0.cmp(&b.0)))?;
        self.spilled = Some(RowDistinctSpillDrain { merge, pending_error });
        Ok(())
    }
}

fn try_dedup_row_distinct_partition(
    seg: &SpillSegment,
    runs: &mut SpilledRuns,
    tracker: &MemoryTracker,
    flush_bytes: usize,
) -> StreamResult<bool> {
    let mut seen: HashMap<Vec<u8>, ()> = HashMap::new();
    let mut mem = MemoryReservation::new(tracker.clone());
    let mut run_writer = runs.begin_run_with_flush(flush_bytes)?;
    let mut reader = SpillBlockReader::open(seg.clone());
    while !reader.is_exhausted() {
        let tag = reader.byte().map_err(spill_io_error)?;
        match tag {
            ROW_DISTINCT_TAG_EMITTED => {
                let key = reader.bytes().map_err(spill_io_error)?;
                let EntryRef::Vacant(entry) = seen.entry_ref(key.as_slice()) else {
                    continue;
                };
                if mem.is_enabled() && mem.add(DISTINCT_KEY_OVERHEAD.saturating_add(key.len())).is_err() {
                    return Ok(false);
                }
                entry.insert(());
            }
            ROW_DISTINCT_TAG_CANDIDATE => {
                let seq = u64::from_le_bytes(reader.fixed().map_err(spill_io_error)?);
                let key = reader.bytes().map_err(spill_io_error)?;
                let rec = Record::decode(&mut reader).map_err(spill_io_error)?;
                let EntryRef::Vacant(entry) = seen.entry_ref(key.as_slice()) else {
                    continue;
                };
                if mem.is_enabled() && mem.add(DISTINCT_KEY_OVERHEAD.saturating_add(key.len())).is_err() {
                    return Ok(false);
                }
                entry.insert(());
                (seq, rec).encode(run_writer.row());
                run_writer.end_row()?;
            }
            _ => return Err(spill_io_error(corrupt("row DISTINCT spill tag"))),
        }
    }
    run_writer.finish()?;
    Ok(true)
}

fn dedup_row_distinct_partition(
    seg: SpillSegment,
    seed: u64,
    depth: usize,
    runs: &mut SpilledRuns,
    tracker: &MemoryTracker,
) -> StreamResult<()> {
    let (sub_parts, flush_bytes) = choose_hash_partitions(tracker.limit());
    if try_dedup_row_distinct_partition(&seg, runs, tracker, flush_bytes)? {
        return Ok(());
    }
    if depth >= MAX_SPILL_RECURSION_DEPTH {
        return Err(StreamError::MemoryBudgetExceeded);
    }

    let mut try_seed = seed + 1;
    let mut try_depth = depth + 1;
    let sub_segs = loop {
        let mut sub_writer = PartitionedSpillWriter::create(sub_parts, flush_bytes)?;
        let mut part_seen = vec![false; sub_parts];
        let mut non_empty_parts = 0usize;
        let mut first_key: Option<Vec<u8>> = None;
        let mut has_multiple_keys = false;
        let mut reader = SpillBlockReader::open(seg.clone());
        while !reader.is_exhausted() {
            let tag = reader.byte().map_err(spill_io_error)?;
            match tag {
                ROW_DISTINCT_TAG_EMITTED => {
                    let key = reader.bytes().map_err(spill_io_error)?;
                    if !has_multiple_keys {
                        match &first_key {
                            None => first_key = Some(key.clone()),
                            Some(first) if first != &key => has_multiple_keys = true,
                            Some(_) => {}
                        }
                    }
                    let p = (partition_hash(&key, try_seed) as usize) % sub_parts;
                    if !part_seen[p] {
                        part_seen[p] = true;
                        non_empty_parts += 1;
                    }
                    let buf = sub_writer.buf(p);
                    buf.push(ROW_DISTINCT_TAG_EMITTED);
                    put_bytes(buf, &key);
                    sub_writer.maybe_flush(p)?;
                }
                ROW_DISTINCT_TAG_CANDIDATE => {
                    let seq = u64::from_le_bytes(reader.fixed().map_err(spill_io_error)?);
                    let key = reader.bytes().map_err(spill_io_error)?;
                    let rec = Record::decode(&mut reader).map_err(spill_io_error)?;
                    if !has_multiple_keys {
                        match &first_key {
                            None => first_key = Some(key.clone()),
                            Some(first) if first != &key => has_multiple_keys = true,
                            Some(_) => {}
                        }
                    }
                    let p = (partition_hash(&key, try_seed) as usize) % sub_parts;
                    if !part_seen[p] {
                        part_seen[p] = true;
                        non_empty_parts += 1;
                    }
                    let buf = sub_writer.buf(p);
                    buf.push(ROW_DISTINCT_TAG_CANDIDATE);
                    buf.extend_from_slice(&seq.to_le_bytes());
                    put_bytes(buf, &key);
                    rec.encode(buf);
                    sub_writer.maybe_flush(p)?;
                }
                _ => return Err(spill_io_error(corrupt("row DISTINCT spill tag"))),
            }
        }
        if !has_multiple_keys {
            return Err(StreamError::MemoryBudgetExceeded);
        }
        if non_empty_parts > 1 {
            break sub_writer.finish()?;
        }
        if try_depth >= MAX_SPILL_RECURSION_DEPTH {
            return Err(StreamError::MemoryBudgetExceeded);
        }
        try_seed += 1;
        try_depth += 1;
    };

    drop(seg);
    for sub in sub_segs.into_iter().flatten() {
        dedup_row_distinct_partition(sub, try_seed, try_depth, runs, tracker)?;
    }
    Ok(())
}

impl RecordStream for DistinctStream {
    fn plan_children(&self) -> Vec<crate::execution::plan_trace::PlanChild<'_>> {
        vec![crate::execution::plan_trace::PlanChild::Row(self.source.as_ref())]
    }

    fn next(&mut self) -> StreamResult<Option<Record>> {
        if let Some(drain) = self.spilled.as_mut() {
            return match drain.merge.next()? {
                Some((_, rec)) => Ok(Some(rec)),
                None => {
                    if let Some(err) = drain.pending_error.take() {
                        Err(err)
                    } else {
                        Ok(None)
                    }
                }
            };
        }

        while let Some(record) = self.source.next()? {
            encode_named_record_key(&record, &mut self.key_buf);
            if self.seen.contains_key(&self.key_buf) {
                continue;
            }
            let hit_hook = self.spill_hook_rows.is_some_and(|n| self.seen.len() >= n);
            let key_bytes = DISTINCT_KEY_OVERHEAD.saturating_add(self.key_buf.len());
            let spill_now = if hit_hook {
                true
            } else {
                match self.reservation.add(key_bytes) {
                    Ok(()) => false,
                    Err(StreamError::MemoryBudgetExceeded) if self.can_spill() => true,
                    Err(err) => return Err(err),
                }
            };
            if spill_now {
                self.transition_to_spill(record)?;
                return self.next();
            }
            self.seen.insert(self.key_buf.clone(), ());
            return Ok(Some(record));
        }
        Ok(None)
    }

    fn close(&self) {
        self.source.close();
    }
}
