//! Row-oriented set operations (`UNION`, `INTERSECT`, `EXCEPT`) and `DISTINCT`.

use super::{Record, RecordStream};
use crate::common::types::{SetOpAlignment, SlotGroupId};
use crate::execution::group_key::{encode_aligned_record_key, encode_named_record_key};
use crate::execution::memory::{MemoryReservation, MemoryTracker, estimate_record};
use crate::execution::plan_trace::{CapturedPlan, PlanChild};
use crate::execution::setop_schema::{
    RowUniformProbe, UniformSchemaTracker, align_record_positional, record_schema_eq,
};
use crate::execution::setop_spill::{
    RightKeyIndexBuilder, RightKeyStore, SETOP_KEY_OVERHEAD, SetFilterMode, SetOpLeftPayload,
    eval_spilled_setop_partition,
};
use crate::execution::sort_spill::{RunMerge, SpillHook, SpillRow, SpilledRuns};
use crate::execution::spill::{
    MIN_SPILL_HEADROOM, PartitionedSpillWriter, SpillAdmission, SpillBlockReader, SpillBlockWriter, SpillSegment,
    can_spill_hash, choose_hash_partitions, corrupt, hash_index_soft_limit, partition_hash, put_bytes,
    repartition_single_segment, spill_io_error, spill_row_threshold, try_admit_spillable,
};
use crate::execution::types::{StreamError, StreamResult};
use hashbrown::HashMap;
use hashbrown::hash_map::EntryRef;
use std::collections::VecDeque;

struct PrependRecordStream {
    front: VecDeque<Record>,
    front_error: Option<StreamError>,
    rest: Box<dyn RecordStream>,
}

impl RecordStream for PrependRecordStream {
    fn next(&mut self) -> StreamResult<Option<Record>> {
        if let Some(rec) = self.front.pop_front() {
            return Ok(Some(rec));
        }
        if let Some(err) = self.front_error.take() {
            return Err(err);
        }
        self.rest.next()
    }

    fn close(&self) {
        self.rest.close();
    }

    fn plan_children(&self) -> Vec<PlanChild<'_>> {
        vec![PlanChild::Row(self.rest.as_ref())]
    }
}

type RowRightStreamFactory = Box<dyn FnOnce() -> StreamResult<Box<dyn RecordStream>>>;

enum RowUnionState {
    Left {
        left: Box<dyn RecordStream>,
        right_factory: RowRightStreamFactory,
        left_schema: UniformSchemaTracker,
    },
    Right {
        left_plan: CapturedPlan,
        right: Box<dyn RecordStream>,
        resolved_right_targets: Option<(Vec<String>, Option<SlotGroupId>)>,
        right_probe: RowUniformProbe,
    },
    Done {
        left_plan: Option<CapturedPlan>,
        right_plan: Option<CapturedPlan>,
    },
}

impl RowUnionState {
    const fn empty_done() -> Self {
        Self::Done {
            left_plan: None,
            right_plan: None,
        }
    }
}

pub(crate) struct UnionStream {
    state: RowUnionState,
    alignment: SetOpAlignment,
    memory: MemoryTracker,
}

impl UnionStream {
    pub(crate) fn new_lazy(
        left: Box<dyn RecordStream>,
        make_right: RowRightStreamFactory,
        alignment: SetOpAlignment,
        memory: MemoryTracker,
    ) -> Self {
        UnionStream {
            state: RowUnionState::Left {
                left,
                right_factory: make_right,
                left_schema: UniformSchemaTracker::Unseen,
            },
            alignment,
            memory,
        }
    }
}

impl RecordStream for UnionStream {
    fn plan_children(&self) -> Vec<PlanChild<'_>> {
        match &self.state {
            RowUnionState::Left { left, .. } => vec![PlanChild::Row(left.as_ref())],
            RowUnionState::Right { left_plan, right, .. } => {
                vec![PlanChild::Captured(left_plan), PlanChild::Row(right.as_ref())]
            }
            RowUnionState::Done { left_plan, right_plan } => left_plan
                .iter()
                .chain(right_plan.iter())
                .map(PlanChild::Captured)
                .collect(),
        }
    }

    fn next(&mut self) -> StreamResult<Option<Record>> {
        if let RowUnionState::Left { left, left_schema, .. } = &mut self.state {
            if let Some(record) = left.next()? {
                if matches!(
                    self.alignment,
                    SetOpAlignment::DynamicPositional {
                        left_uniform: false,
                        ..
                    }
                ) {
                    left_schema.observe_record(&record);
                }
                return Ok(Some(record));
            }
            let RowUnionState::Left {
                left,
                right_factory,
                left_schema,
            } = std::mem::replace(&mut self.state, RowUnionState::empty_done())
            else {
                unreachable!();
            };
            let left_plan = CapturedPlan::capture(PlanChild::Row(left.as_ref()));
            left.close();
            // Drop the exhausted left subtree before opening `right` so any retained sort buffers,
            // `RunMerge` state, or reservations return to `MemoryTracker` first.
            drop(left);
            let resolved_right_targets = match &self.alignment {
                SetOpAlignment::ExactNames => None,
                SetOpAlignment::DynamicPositional {
                    left_uniform,
                    static_left_targets,
                    static_left_slot_group,
                    ..
                } => left_schema.resolve_union_targets(
                    *left_uniform,
                    static_left_targets.as_deref(),
                    *static_left_slot_group,
                ),
            };
            let right = match right_factory() {
                Ok(right) => right,
                Err(err) => {
                    self.state = RowUnionState::Done {
                        left_plan: Some(left_plan),
                        right_plan: None,
                    };
                    return Err(err);
                }
            };
            self.state = RowUnionState::Right {
                left_plan,
                right,
                resolved_right_targets,
                right_probe: RowUniformProbe::Init,
            };
        }

        let next = match &mut self.state {
            RowUnionState::Done { .. } => return Ok(None),
            RowUnionState::Left { .. } => unreachable!(),
            RowUnionState::Right {
                right,
                resolved_right_targets,
                right_probe,
                ..
            } => match &self.alignment {
                SetOpAlignment::ExactNames => right.next()?,
                SetOpAlignment::DynamicPositional { right_uniform, .. } => match resolved_right_targets.as_ref() {
                    None => right.next()?,
                    Some((targets, target_group)) if *right_uniform => right
                        .next()?
                        .map(|record| align_record_positional(record, targets, *target_group)),
                    Some((targets, target_group)) => right_probe
                        .next(right.as_mut(), (targets.as_slice(), *target_group), &self.memory)?
                        .map(|(record, align)| {
                            if align {
                                align_record_positional(record, targets, *target_group)
                            } else {
                                record
                            }
                        }),
                },
            },
        };
        if let Some(record) = next {
            return Ok(Some(record));
        }
        let RowUnionState::Right { left_plan, right, .. } =
            std::mem::replace(&mut self.state, RowUnionState::empty_done())
        else {
            unreachable!();
        };
        let right_plan = CapturedPlan::capture(PlanChild::Row(right.as_ref()));
        right.close();
        drop(right);
        self.state = RowUnionState::Done {
            left_plan: Some(left_plan),
            right_plan: Some(right_plan),
        };
        Ok(None)
    }

    fn close(&self) {
        match &self.state {
            RowUnionState::Left { left, .. } => left.close(),
            RowUnionState::Right { right, .. } => right.close(),
            RowUnionState::Done { .. } => {}
        }
    }
}

/// Right-side multiplicity index for row-oriented `INTERSECT` and `EXCEPT`: either an in-memory
/// hash map or LZ4-compressed hash-partitioned spill segments sharing [`RightKeyIndexBuilder`]
/// with the batch pipeline.
pub(crate) struct TrackedSetOpRightBag {
    store: RightKeyStore,
    uniform_schema: Option<(Vec<String>, Option<SlotGroupId>)>,
    right_plan: CapturedPlan,
}

pub(crate) fn build_setop_right_set(
    mut right: Box<dyn RecordStream>,
    memory: &crate::execution::memory::MemoryTracker,
) -> StreamResult<TrackedSetOpRightBag> {
    let mut builder = RightKeyIndexBuilder::new(memory.clone());
    let mut key_buf = Vec::new();
    let mut schema = UniformSchemaTracker::Unseen;
    while let Some(record) = match right.next() {
        Ok(next) => next,
        Err(err) => {
            right.close();
            return Err(err);
        }
    } {
        schema.observe_record(&record);
        encode_named_record_key(&record, &mut key_buf);
        if let Err(err) = builder.insert_key(&key_buf) {
            right.close();
            return Err(err);
        }
    }
    let right_plan = CapturedPlan::capture(PlanChild::Row(right.as_ref()));
    right.close();
    let store = builder.finish()?;
    let uniform_schema = schema.uniform_with_group().map(|(names, g)| (names.to_vec(), g));
    Ok(TrackedSetOpRightBag {
        store,
        uniform_schema,
        right_plan,
    })
}

impl SetOpLeftPayload for Record {
    fn encode_partitioned(seq: u64, key: &[u8], payload: &Self, out: &mut Vec<u8>) {
        out.extend_from_slice(&seq.to_le_bytes());
        put_bytes(out, key);
        payload.encode(out);
    }

    fn decode_partitioned(reader: &mut SpillBlockReader) -> std::io::Result<(u64, Vec<u8>, Self)> {
        let seq = u64::from_le_bytes(reader.fixed()?);
        let key = reader.bytes()?;
        let record = Record::decode(reader)?;
        Ok((seq, key, record))
    }

    fn encode_run(seq: u64, payload: &Self, out: &mut Vec<u8>) {
        out.extend_from_slice(&seq.to_le_bytes());
        payload.encode(out);
    }
}

fn encode_probe_key(
    record: &Record,
    allow_positional: bool,
    right_uniform: Option<(&[String], Option<SlotGroupId>)>,
    key_buf: &mut Vec<u8>,
) {
    if allow_positional {
        if let Some((r_names, r_group)) = right_uniform {
            if record.to_variables().len() == r_names.len() && !record_schema_eq(record, r_names, r_group) {
                encode_aligned_record_key(record, r_names, r_group, key_buf);
                return;
            }
        }
    }
    encode_named_record_key(record, key_buf);
}

fn next_left_for_set_filter(
    left: &mut dyn RecordStream,
    alignment: &SetOpAlignment,
    right_uniform: Option<(&[String], Option<SlotGroupId>)>,
    left_probe: &mut RowUniformProbe,
    memory: &MemoryTracker,
) -> StreamResult<Option<(Record, bool)>> {
    match alignment {
        SetOpAlignment::ExactNames => Ok(left.next()?.map(|r| (r, false))),
        SetOpAlignment::DynamicPositional { left_uniform: true, .. } => Ok(left.next()?.map(|r| (r, true))),
        SetOpAlignment::DynamicPositional {
            left_uniform: false, ..
        } => match right_uniform {
            Some(target) => left_probe.next(left, target, memory),
            None => Ok(left.next()?.map(|r| (r, false))),
        },
    }
}

/// Normalize emitted `INTERSECT`/`EXCEPT` left rows to maintain the planner invariant:
/// a statically uniform left branch (`left_uniform: true`) produces a uniform (`Static`/`Inferred`)
/// output layout whose rows carry `slot_group = None` at its output boundary (re-tagged if it later
/// enters another dynamic set operation), whereas a dynamic left branch preserves its rows'
/// `slot_group` for downstream `CollapseSlots` or dynamic comparisons.
#[inline]
fn normalize_set_filter_output(record: Record, alignment: &SetOpAlignment) -> Record {
    if matches!(alignment, SetOpAlignment::DynamicPositional { left_uniform: true, .. }) {
        record.with_slot_group(None)
    } else {
        record
    }
}

type CachedRightPartition = (usize, HashMap<Vec<u8>, usize>, MemoryReservation);

enum RowSetFilterState {
    InMemory {
        left: Box<dyn RecordStream>,
        counts: HashMap<Vec<u8>, usize>,
        _reservation: MemoryReservation,
        key_buf: Vec<u8>,
        left_probe: RowUniformProbe,
    },
    SpilledPending {
        left: Box<dyn RecordStream>,
        segments: Vec<Option<SpillSegment>>,
        spill_memory: MemoryTracker,
    },
    /// Demand-driven probe over spilled right partitions (used under prefix `LIMIT` on `stdin`
    /// so an open pipe exits as soon as `LIMIT` is satisfied, falling back to `run_spilled` only
    /// if the bounded `consumed` map overflows `spill_memory`).
    SpilledStreaming {
        left: Box<dyn RecordStream>,
        segments: Vec<Option<SpillSegment>>,
        spill_memory: MemoryTracker,
        /// Maps a consumed key to `(used_count, cached_right_count)`.
        consumed: HashMap<Vec<u8>, (usize, Option<usize>)>,
        consumed_res: MemoryReservation,
        cached_parts: VecDeque<CachedRightPartition>,
        oversized_parts: Vec<bool>,
        buffered_left: VecDeque<(Record, bool)>,
        buffered_error: Option<StreamError>,
        prefetched_counts: HashMap<Vec<u8>, usize>,
        batch_cap: usize,
        key_buf: Vec<u8>,
        left_probe: RowUniformProbe,
    },
    SpilledDraining {
        merge: RunMerge<(u64, Record)>,
        pending_error: Option<StreamError>,
    },
    Done {
        pending_error: Option<StreamError>,
    },
}

struct RowSetFilter {
    state: RowSetFilterState,
    mode: SetFilterMode,
    alignment: SetOpAlignment,
    right_uniform: Option<(Vec<String>, Option<SlotGroupId>)>,
    left_plan: Option<CapturedPlan>,
    right_plan: CapturedPlan,
    demand_driven: bool,
    memory: MemoryTracker,
}

impl RowSetFilter {
    fn new(
        left: Box<dyn RecordStream>,
        right_set: TrackedSetOpRightBag,
        mode: SetFilterMode,
        alignment: SetOpAlignment,
        memory: MemoryTracker,
    ) -> Self {
        let state = match right_set.store {
            RightKeyStore::InMemory { counts, reservation } => RowSetFilterState::InMemory {
                left,
                counts,
                _reservation: reservation,
                key_buf: Vec::new(),
                left_probe: RowUniformProbe::Init,
            },
            RightKeyStore::Spilled {
                segments,
                memory: spill_memory,
            } => RowSetFilterState::SpilledPending {
                left,
                segments,
                spill_memory,
            },
        };
        Self {
            state,
            mode,
            alignment,
            right_uniform: right_set.uniform_schema,
            left_plan: None,
            right_plan: right_set.right_plan,
            demand_driven: false,
            memory,
        }
    }

    fn with_demand_driven(mut self, demand_driven: bool) -> Self {
        self.demand_driven = demand_driven;
        self
    }

    fn plan_children(&self) -> Vec<PlanChild<'_>> {
        let mut children = Vec::with_capacity(2);
        if let Some(ref left_plan) = self.left_plan {
            children.push(PlanChild::Captured(left_plan));
        } else if let RowSetFilterState::InMemory { left, .. }
        | RowSetFilterState::SpilledPending { left, .. }
        | RowSetFilterState::SpilledStreaming { left, .. } = &self.state
        {
            children.push(PlanChild::Row(left.as_ref()));
        }
        children.push(PlanChild::Captured(&self.right_plan));
        children
    }

    fn close(&self) {
        match &self.state {
            RowSetFilterState::InMemory { left, .. }
            | RowSetFilterState::SpilledPending { left, .. }
            | RowSetFilterState::SpilledStreaming { left, .. } => left.close(),
            RowSetFilterState::SpilledDraining { .. } | RowSetFilterState::Done { .. } => {}
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn run_spilled(
        mut left: Box<dyn RecordStream>,
        segments: Vec<Option<SpillSegment>>,
        tracker: MemoryTracker,
        mode: SetFilterMode,
        alignment: &SetOpAlignment,
        right_uniform: Option<(&[String], Option<SlotGroupId>)>,
        left_plan_slot: &mut Option<CapturedPlan>,
        mut left_probe: RowUniformProbe,
        carry: Option<(Record, bool)>,
    ) -> StreamResult<RowSetFilterState> {
        let num_parts = segments.len();
        let (_, flush_bytes) = choose_hash_partitions(tracker.available().or_else(|| tracker.limit()));
        let mut left_writer = PartitionedSpillWriter::create(&tracker, num_parts, flush_bytes)?;
        let mut key_buf = Vec::new();
        let mut seq: u64 = 0;
        let mut pending_error: Option<StreamError> = None;

        let mut push_left = |record: Record, allow_positional: bool| -> StreamResult<()> {
            encode_probe_key(&record, allow_positional, right_uniform, &mut key_buf);
            let normalized = normalize_set_filter_output(record, alignment);
            let p = (partition_hash(&key_buf, 0) as usize) % num_parts;
            Record::encode_partitioned(seq, &key_buf, &normalized, left_writer.buf(p));
            left_writer.maybe_flush(p)?;
            seq += 1;
            Ok(())
        };

        if let Some((record, allow_positional)) = carry {
            push_left(record, allow_positional)?;
        }

        loop {
            let (record, allow_positional) =
                match next_left_for_set_filter(left.as_mut(), alignment, right_uniform, &mut left_probe, &tracker) {
                    Ok(Some(pair)) => pair,
                    Ok(None) => break,
                    Err(StreamError::MemoryBudgetExceeded) => {
                        *left_plan_slot = Some(CapturedPlan::capture(PlanChild::Row(left.as_ref())));
                        left.close();
                        return Err(StreamError::MemoryBudgetExceeded);
                    }
                    Err(err) => {
                        pending_error = Some(err);
                        break;
                    }
                };
            push_left(record, allow_positional)?;
        }
        *left_plan_slot = Some(CapturedPlan::capture(PlanChild::Row(left.as_ref())));
        left.close();
        drop(left_probe);

        let left_segs = left_writer.finish()?;
        let mut runs = SpilledRuns::create(&tracker, SpillHook::from_env())?;
        for (right_seg, left_seg) in segments.into_iter().zip(left_segs) {
            if let Some(left_seg) = left_seg {
                eval_spilled_setop_partition::<Record>(right_seg, left_seg, mode, 0, 0, &mut runs, &tracker)?;
            }
        }

        if runs.is_empty() {
            Ok(RowSetFilterState::Done { pending_error })
        } else {
            let merge = runs.into_merge(&tracker, Box::new(|a: &(u64, Record), b: &(u64, Record)| a.0.cmp(&b.0)))?;
            Ok(RowSetFilterState::SpilledDraining { merge, pending_error })
        }
    }

    fn lookup_spilled_right_count(
        segments: &[Option<SpillSegment>],
        part: usize,
        key: &[u8],
        cached_parts: &mut VecDeque<CachedRightPartition>,
        oversized_parts: &mut [bool],
        tracker: &MemoryTracker,
    ) -> StreamResult<usize> {
        let Some(ref seg) = segments[part] else {
            return Ok(0);
        };
        if let Some(pos) = cached_parts.iter().position(|(cp, _, _)| *cp == part) {
            let entry = cached_parts.remove(pos).unwrap();
            let result = entry.1.get(key).copied().unwrap_or(0);
            cached_parts.push_back(entry);
            return Ok(result);
        }

        let mut reader = SpillBlockReader::open(seg.clone());
        let mut total = 0usize;
        if !oversized_parts[part] {
            let soft_limit = hash_index_soft_limit(tracker);
            let mut map: HashMap<Vec<u8>, usize> = HashMap::new();
            let mut part_res = MemoryReservation::new(tracker.clone());
            let mut fit = true;
            while !reader.is_exhausted() {
                let k = reader.bytes().map_err(spill_io_error)?;
                let count = u64::from_le_bytes(reader.fixed().map_err(spill_io_error)?) as usize;
                match map.entry_ref(k.as_slice()) {
                    EntryRef::Occupied(mut entry) => {
                        *entry.get_mut() = entry.get().saturating_add(count);
                    }
                    EntryRef::Vacant(entry) => {
                        let bytes = SETOP_KEY_OVERHEAD.saturating_add(k.len());
                        let mut admitted = false;
                        loop {
                            let over_soft = soft_limit.is_some_and(|s| part_res.bytes().saturating_add(bytes) > s);
                            let low_headroom = tracker
                                .available()
                                .is_some_and(|avail| avail < bytes.saturating_add(MIN_SPILL_HEADROOM));
                            if !over_soft && !low_headroom && (!part_res.is_enabled() || part_res.add(bytes).is_ok()) {
                                admitted = true;
                                break;
                            }
                            if cached_parts.pop_front().is_none() {
                                break;
                            }
                        }
                        if !admitted {
                            total = map.get(key).copied().unwrap_or(0);
                            if k.as_slice() == key {
                                total = total.saturating_add(count);
                            }
                            fit = false;
                            break;
                        }
                        entry.insert(count);
                    }
                }
            }
            if fit {
                let result = map.get(key).copied().unwrap_or(0);
                cached_parts.push_back((part, map, part_res));
                return Ok(result);
            }
            oversized_parts[part] = true;
        }

        // Continue scanning the already-open reader directly in O(1) memory without reopening `seg`.
        let mut scan_key = Vec::new();
        while !reader.is_exhausted() {
            reader.read_bytes_into(&mut scan_key).map_err(spill_io_error)?;
            let count = u64::from_le_bytes(reader.fixed().map_err(spill_io_error)?) as usize;
            if scan_key.as_slice() == key {
                total = total.saturating_add(count);
            }
        }
        Ok(total)
    }

    /// Fold already-consumed/emitted streaming keys back into `segments` before falling back to
    /// full partitioned `run_spilled`, preserving exact `DISTINCT` dedup and `ALL` multiplicities
    /// even when a spilled right segment contains unmerged delta entries for the same key.
    fn apply_consumed_to_segments(
        segments: &mut [Option<SpillSegment>],
        consumed: HashMap<Vec<u8>, usize>,
        mode: SetFilterMode,
        tracker: &MemoryTracker,
    ) -> StreamResult<()> {
        let num_parts = segments.len();
        let (_, flush_bytes) = choose_hash_partitions(tracker.available().or_else(|| tracker.limit()));
        let mut by_part: Vec<Vec<(Vec<u8>, usize)>> = (0..num_parts).map(|_| Vec::new()).collect();
        for (k, c) in consumed {
            let p = (partition_hash(&k, 0) as usize) % num_parts;
            by_part[p].push((k, c));
        }
        for (p, entries) in by_part.into_iter().enumerate() {
            if entries.is_empty() {
                continue;
            }
            let mut delta: HashMap<Vec<u8>, usize> = entries.into_iter().collect();
            let mut writer = SpillBlockWriter::create(tracker, flush_bytes)?;
            let mut write_entry = |k: &[u8], count: usize| -> StreamResult<()> {
                let buf = writer.buf();
                put_bytes(buf, k);
                buf.extend_from_slice(&(count as u64).to_le_bytes());
                writer.maybe_flush()
            };
            if let Some(rseg) = segments[p].take() {
                let mut reader = SpillBlockReader::open(rseg);
                while !reader.is_exhausted() {
                    let k = reader.bytes().map_err(spill_io_error)?;
                    let count = u64::from_le_bytes(reader.fixed().map_err(spill_io_error)?) as usize;
                    if let Some(d) = delta.get_mut(&k) {
                        match mode {
                            SetFilterMode::Intersect { all: false } => {}
                            SetFilterMode::Intersect { all: true } | SetFilterMode::Except { all: true } => {
                                let take = (*d).min(count);
                                *d -= take;
                                let rem = count - take;
                                if rem > 0 {
                                    write_entry(&k, rem)?;
                                }
                            }
                            SetFilterMode::Except { all: false } => write_entry(&k, count)?,
                        }
                    } else {
                        write_entry(&k, count)?;
                    }
                }
            }
            if matches!(mode, SetFilterMode::Except { all: false }) {
                for (k, _) in delta {
                    write_entry(&k, 1)?;
                }
            }
            segments[p] = writer.finish()?;
        }
        Ok(())
    }

    fn next(&mut self) -> StreamResult<Option<Record>> {
        if matches!(self.state, RowSetFilterState::SpilledPending { .. }) {
            let prev = std::mem::replace(&mut self.state, RowSetFilterState::Done { pending_error: None });
            let RowSetFilterState::SpilledPending {
                left,
                segments,
                spill_memory,
            } = prev
            else {
                unreachable!();
            };
            if self.demand_driven && !segments.is_empty() {
                let num_parts = segments.len();
                let consumed_res = MemoryReservation::new(spill_memory.clone());
                self.state = RowSetFilterState::SpilledStreaming {
                    left,
                    segments,
                    spill_memory,
                    consumed: HashMap::new(),
                    consumed_res,
                    cached_parts: VecDeque::new(),
                    oversized_parts: vec![false; num_parts],
                    buffered_left: VecDeque::new(),
                    buffered_error: None,
                    prefetched_counts: HashMap::new(),
                    batch_cap: 1,
                    key_buf: Vec::new(),
                    left_probe: RowUniformProbe::Init,
                };
            } else {
                let uniform_ref = self
                    .right_uniform
                    .as_ref()
                    .map(|(names, group)| (names.as_slice(), *group));
                self.state = Self::run_spilled(
                    left,
                    segments,
                    spill_memory,
                    self.mode,
                    &self.alignment,
                    uniform_ref,
                    &mut self.left_plan,
                    RowUniformProbe::Init,
                    None,
                )?;
            }
        }

        if matches!(self.state, RowSetFilterState::SpilledStreaming { .. }) {
            let prev = std::mem::replace(&mut self.state, RowSetFilterState::Done { pending_error: None });
            let RowSetFilterState::SpilledStreaming {
                mut left,
                mut segments,
                spill_memory,
                mut consumed,
                mut consumed_res,
                mut cached_parts,
                mut oversized_parts,
                mut buffered_left,
                mut buffered_error,
                mut prefetched_counts,
                mut batch_cap,
                mut key_buf,
                mut left_probe,
            } = prev
            else {
                unreachable!();
            };
            let num_parts = segments.len();
            let soft_limit = hash_index_soft_limit(&spill_memory);
            let uniform_ref = self
                .right_uniform
                .as_ref()
                .map(|(names, group)| (names.as_slice(), *group));
            let batch_allow_positional = match &self.alignment {
                SetOpAlignment::ExactNames => Some(false),
                SetOpAlignment::DynamicPositional { left_uniform: true, .. } => Some(true),
                SetOpAlignment::DynamicPositional {
                    left_uniform: false, ..
                } => None,
            };
            loop {
                if buffered_left.is_empty() {
                    prefetched_counts.clear();
                    if let Some(err) = buffered_error.take() {
                        self.state = RowSetFilterState::Done { pending_error: None };
                        return Err(err);
                    }
                    let next_pair = next_left_for_set_filter(
                        left.as_mut(),
                        &self.alignment,
                        uniform_ref,
                        &mut left_probe,
                        &self.memory,
                    )?;
                    let Some(first_pair) = next_pair else {
                        self.left_plan = Some(CapturedPlan::capture(PlanChild::Row(left.as_ref())));
                        left.close();
                        self.state = RowSetFilterState::Done { pending_error: None };
                        return Ok(None);
                    };
                    if let Some(allow_pos) = batch_allow_positional {
                        let mut batch_bytes = estimate_record(&first_pair.0);
                        buffered_left.push_back(first_pair);
                        let batch_budget = spill_memory
                            .limit()
                            .map(|limit| limit.saturating_sub(MIN_SPILL_HEADROOM).clamp(8 * 1024, 256 * 1024))
                            .unwrap_or(256 * 1024);
                        while buffered_left.len() < batch_cap && batch_bytes < batch_budget && left.has_buffered_input()
                        {
                            match left.next() {
                                Ok(Some(rec)) => {
                                    batch_bytes = batch_bytes.saturating_add(estimate_record(&rec));
                                    buffered_left.push_back((rec, allow_pos));
                                }
                                Ok(None) => break,
                                Err(err) => {
                                    buffered_error = Some(err);
                                    break;
                                }
                            }
                        }
                        if buffered_left.len() > 1 {
                            let mut by_part: Vec<Vec<Vec<u8>>> = (0..num_parts).map(|_| Vec::new()).collect();
                            for (rec, allow_p) in &buffered_left {
                                encode_probe_key(rec, *allow_p, uniform_ref, &mut key_buf);
                                if consumed
                                    .get(key_buf.as_slice())
                                    .is_some_and(|(_, cached_r)| cached_r.is_some())
                                {
                                    continue;
                                }
                                if prefetched_counts.contains_key(key_buf.as_slice()) {
                                    continue;
                                }
                                let p = (partition_hash(&key_buf, 0) as usize) % num_parts;
                                if let Some((_, map, _)) = cached_parts.iter().find(|(cp, _, _)| *cp == p) {
                                    prefetched_counts
                                        .insert(key_buf.clone(), map.get(key_buf.as_slice()).copied().unwrap_or(0));
                                    continue;
                                }
                                prefetched_counts.insert(key_buf.clone(), 0);
                                by_part[p].push(key_buf.clone());
                            }
                            let mut scan_key = Vec::new();
                            for (p, keys) in by_part.into_iter().enumerate() {
                                if keys.is_empty() {
                                    continue;
                                }
                                let Some(ref seg) = segments[p] else {
                                    continue;
                                };
                                let mut reader = SpillBlockReader::open(seg.clone());
                                while !reader.is_exhausted() {
                                    reader.read_bytes_into(&mut scan_key).map_err(spill_io_error)?;
                                    let count = u64::from_le_bytes(reader.fixed().map_err(spill_io_error)?) as usize;
                                    if let Some(slot) = prefetched_counts.get_mut(scan_key.as_slice()) {
                                        *slot = slot.saturating_add(count);
                                    }
                                }
                            }
                        }
                        batch_cap = (batch_cap.saturating_mul(4)).min(4096);
                    } else {
                        buffered_left.push_back(first_pair);
                    }
                }
                let (record, allow_positional) = buffered_left.pop_front().unwrap();
                encode_probe_key(&record, allow_positional, uniform_ref, &mut key_buf);
                let p = (partition_hash(&key_buf, 0) as usize) % num_parts;
                let mut resolve_right = |key: &[u8]| -> StreamResult<usize> {
                    if let Some(&r) = prefetched_counts.get(key) {
                        return Ok(r);
                    }
                    Self::lookup_spilled_right_count(
                        &segments,
                        p,
                        key,
                        &mut cached_parts,
                        &mut oversized_parts,
                        &spill_memory,
                    )
                };
                let (emit, record_consumed, cached_right_for_all) = match self.mode {
                    SetFilterMode::Intersect { all: false } => {
                        if consumed.contains_key(key_buf.as_slice()) {
                            (false, false, None)
                        } else {
                            let r = resolve_right(&key_buf)?;
                            (r > 0, r > 0, Some(r))
                        }
                    }
                    SetFilterMode::Intersect { all: true } => {
                        let (used, cached_r) = consumed.get(key_buf.as_slice()).copied().unwrap_or((0, None));
                        let r = match cached_r {
                            Some(r) => r,
                            None => resolve_right(&key_buf)?,
                        };
                        (used < r, used < r, Some(r))
                    }
                    SetFilterMode::Except { all: false } => {
                        if consumed.contains_key(key_buf.as_slice()) {
                            (false, false, None)
                        } else {
                            let r = resolve_right(&key_buf)?;
                            (r == 0, r == 0, Some(r))
                        }
                    }
                    SetFilterMode::Except { all: true } => {
                        let (used, cached_r) = consumed.get(key_buf.as_slice()).copied().unwrap_or((0, None));
                        let r = match cached_r {
                            Some(r) => r,
                            None => resolve_right(&key_buf)?,
                        };
                        if used < r {
                            (false, true, Some(r))
                        } else {
                            (true, false, Some(r))
                        }
                    }
                };
                if record_consumed {
                    let mut overflowed = false;
                    let current_items = consumed.len();
                    match consumed.entry_ref(key_buf.as_slice()) {
                        EntryRef::Occupied(mut entry) => {
                            let (used, cached_r) = entry.get_mut();
                            *used = used.saturating_add(1);
                            if cached_r.is_none() {
                                *cached_r = cached_right_for_all;
                            }
                        }
                        EntryRef::Vacant(entry) => {
                            let bytes = SETOP_KEY_OVERHEAD.saturating_add(key_buf.len());
                            let mut admit =
                                try_admit_spillable(&mut consumed_res, bytes, current_items, None, true, soft_limit)?;
                            while matches!(admit, SpillAdmission::Spill) && cached_parts.pop_front().is_some() {
                                admit = try_admit_spillable(
                                    &mut consumed_res,
                                    bytes,
                                    current_items,
                                    None,
                                    true,
                                    soft_limit,
                                )?;
                            }
                            if matches!(admit, SpillAdmission::Spill) {
                                overflowed = true;
                            } else {
                                entry.insert((1, cached_right_for_all));
                            }
                        }
                    }
                    if overflowed {
                        drop(cached_parts);
                        drop(prefetched_counts);
                        let delta: HashMap<Vec<u8>, usize> = consumed
                            .into_iter()
                            .filter_map(|(k, (used, _))| (used > 0).then_some((k, used)))
                            .collect();
                        Self::apply_consumed_to_segments(&mut segments, delta, self.mode, &spill_memory)?;
                        drop(consumed_res);
                        if !buffered_left.is_empty() || buffered_error.is_some() {
                            let front = buffered_left.into_iter().map(|(r, _)| r).collect();
                            left = Box::new(PrependRecordStream {
                                front,
                                front_error: buffered_error,
                                rest: left,
                            });
                        }
                        self.state = Self::run_spilled(
                            left,
                            segments,
                            spill_memory,
                            self.mode,
                            &self.alignment,
                            uniform_ref,
                            &mut self.left_plan,
                            left_probe,
                            Some((record, allow_positional)),
                        )?;
                        break;
                    }
                }
                if emit {
                    self.state = RowSetFilterState::SpilledStreaming {
                        left,
                        segments,
                        spill_memory,
                        consumed,
                        consumed_res,
                        cached_parts,
                        oversized_parts,
                        buffered_left,
                        buffered_error,
                        prefetched_counts,
                        batch_cap,
                        key_buf,
                        left_probe,
                    };
                    return Ok(Some(normalize_set_filter_output(record, &self.alignment)));
                }
            }
        }

        match &mut self.state {
            RowSetFilterState::Done { pending_error } => pending_error.take().map_or(Ok(None), Err),
            RowSetFilterState::SpilledDraining { merge, pending_error } => {
                if let Some((_, record)) = merge.next()? {
                    return Ok(Some(record));
                }
                let err = pending_error.take();
                // Transition to `Done` immediately so `RunMerge` and its reservation are dropped
                // before downstream operators (e.g. `DistinctStream` for `EXCEPT`) allocate memory.
                self.state = RowSetFilterState::Done { pending_error: None };
                err.map_or(Ok(None), Err)
            }
            RowSetFilterState::SpilledPending { .. } => unreachable!(),
            RowSetFilterState::InMemory {
                left,
                counts,
                key_buf,
                left_probe,
                ..
            } => {
                let uniform_ref = self
                    .right_uniform
                    .as_ref()
                    .map(|(names, group)| (names.as_slice(), *group));
                while let Some((record, allow_positional)) =
                    next_left_for_set_filter(left.as_mut(), &self.alignment, uniform_ref, left_probe, &self.memory)?
                {
                    encode_probe_key(&record, allow_positional, uniform_ref, key_buf);
                    if self.mode.matches(counts, key_buf.as_slice()) {
                        return Ok(Some(normalize_set_filter_output(record, &self.alignment)));
                    }
                }
                self.left_plan = Some(CapturedPlan::capture(PlanChild::Row(left.as_ref())));
                left.close();
                // Drop `counts`, `key_buf`, `left_probe`, `left`, and `_reservation` together so
                // heap ownership and `MemoryTracker` stay in sync at EOF.
                self.state = RowSetFilterState::Done { pending_error: None };
                Ok(None)
            }
            RowSetFilterState::SpilledStreaming { .. } => {
                unreachable!("SpilledStreaming handled before final state match")
            }
        }
    }
}

pub(crate) struct IntersectStream {
    inner: RowSetFilter,
}

impl IntersectStream {
    pub(crate) fn from_right_set(
        left: Box<dyn RecordStream>,
        right_set: TrackedSetOpRightBag,
        all: bool,
        alignment: SetOpAlignment,
        memory: MemoryTracker,
    ) -> Self {
        IntersectStream {
            inner: RowSetFilter::new(left, right_set, SetFilterMode::Intersect { all }, alignment, memory),
        }
    }

    pub(crate) fn with_demand_driven(mut self, demand_driven: bool) -> Self {
        self.inner = self.inner.with_demand_driven(demand_driven);
        self
    }
}

impl RecordStream for IntersectStream {
    fn plan_children(&self) -> Vec<PlanChild<'_>> {
        self.inner.plan_children()
    }

    fn next(&mut self) -> StreamResult<Option<Record>> {
        self.inner.next()
    }

    fn close(&self) {
        self.inner.close();
    }
}

pub(crate) struct ExceptStream {
    inner: RowSetFilter,
}

impl ExceptStream {
    pub(crate) fn from_right_set(
        left: Box<dyn RecordStream>,
        right_set: TrackedSetOpRightBag,
        all: bool,
        alignment: SetOpAlignment,
        memory: MemoryTracker,
    ) -> Self {
        ExceptStream {
            inner: RowSetFilter::new(left, right_set, SetFilterMode::Except { all }, alignment, memory),
        }
    }

    pub(crate) fn with_demand_driven(mut self, demand_driven: bool) -> Self {
        self.inner = self.inner.with_demand_driven(demand_driven);
        self
    }
}

impl RecordStream for ExceptStream {
    fn plan_children(&self) -> Vec<PlanChild<'_>> {
        self.inner.plan_children()
    }

    fn next(&mut self) -> StreamResult<Option<Record>> {
        self.inner.next()
    }

    fn close(&self) {
        self.inner.close();
    }
}

/// Retained bytes of a stored DISTINCT key besides its encoded payload: hash-table slot +
/// spare capacity + heap allocation header (matches `BatchDistinctOperator`).
const DISTINCT_KEY_OVERHEAD: usize = 64;
const ROW_DISTINCT_TAG_EMITTED: u8 = 0;
const ROW_DISTINCT_TAG_CANDIDATE: u8 = 1;

struct RowDistinctSpillDrain {
    merge: Option<RunMerge<(u64, Record)>>,
    pending_error: Option<StreamError>,
}

pub(crate) struct DistinctStream {
    source: Box<dyn RecordStream>,
    seen: HashMap<Vec<u8>, ()>,
    key_buf: Vec<u8>,
    reservation: MemoryReservation,
    spill_hook_rows: Option<usize>,
    can_spill: bool,
    soft_limit: Option<usize>,
    spilled: Option<RowDistinctSpillDrain>,
    exhausted: bool,
}

impl DistinctStream {
    #[cfg(test)]
    pub(crate) fn new(source: Box<dyn RecordStream>, max_memory: Option<usize>) -> Self {
        Self::new_with_memory_tracker(source, MemoryTracker::new(max_memory))
    }

    pub(crate) fn new_with_memory_tracker(source: Box<dyn RecordStream>, memory: MemoryTracker) -> Self {
        let spill_hook_rows = spill_row_threshold("LOGQ_SPILL_DISTINCT_ROWS");
        let can_spill = can_spill_hash(&memory, spill_hook_rows);
        let soft_limit = hash_index_soft_limit(&memory);
        DistinctStream {
            source,
            seen: HashMap::new(),
            key_buf: Vec::new(),
            reservation: MemoryReservation::new(memory),
            spill_hook_rows,
            can_spill,
            soft_limit,
            spilled: None,
            exhausted: false,
        }
    }

    fn transition_to_spill(&mut self, overflow_record: Record) -> StreamResult<()> {
        let tracker = self.reservation.tracker();
        let (num_parts, flush_bytes) = choose_hash_partitions(tracker.available().or_else(|| tracker.limit()));
        let mut writer = PartitionedSpillWriter::create(&tracker, num_parts, flush_bytes)?;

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

        let mut runs = SpilledRuns::create(&tracker, SpillHook::from_env())?;
        for seg in writer.finish()?.into_iter().flatten() {
            dedup_row_distinct_partition(seg, 0, 0, &mut runs, &tracker)?;
        }
        let merge = if runs.is_empty() {
            None
        } else {
            Some(runs.into_merge(&tracker, Box::new(|a: &(u64, Record), b: &(u64, Record)| a.0.cmp(&b.0)))?)
        };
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
    let (_sub_parts, flush_bytes) = choose_hash_partitions(tracker.limit());
    if try_dedup_row_distinct_partition(&seg, runs, tracker, flush_bytes)? {
        return Ok(());
    }
    let (sub_segs, try_seed, try_depth) =
        repartition_single_segment(seg, seed, depth, tracker, |reader, s, writer, key_tracker| {
            while !reader.is_exhausted() {
                let tag = reader.byte().map_err(spill_io_error)?;
                match tag {
                    ROW_DISTINCT_TAG_EMITTED => {
                        let key = reader.bytes().map_err(spill_io_error)?;
                        let p = key_tracker.route(&key, s);
                        let buf = writer.buf(p);
                        buf.push(ROW_DISTINCT_TAG_EMITTED);
                        put_bytes(buf, &key);
                        writer.maybe_flush(p)?;
                    }
                    ROW_DISTINCT_TAG_CANDIDATE => {
                        let seq = u64::from_le_bytes(reader.fixed().map_err(spill_io_error)?);
                        let key = reader.bytes().map_err(spill_io_error)?;
                        let rec = Record::decode(reader).map_err(spill_io_error)?;
                        let p = key_tracker.route(&key, s);
                        let buf = writer.buf(p);
                        buf.push(ROW_DISTINCT_TAG_CANDIDATE);
                        buf.extend_from_slice(&seq.to_le_bytes());
                        put_bytes(buf, &key);
                        rec.encode(buf);
                        writer.maybe_flush(p)?;
                    }
                    _ => return Err(spill_io_error(corrupt("row DISTINCT spill tag"))),
                }
            }
            Ok(())
        })?;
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
        if self.exhausted {
            return Ok(None);
        }
        if let Some(drain) = self.spilled.as_mut() {
            if let Some(merge) = drain.merge.as_mut() {
                if let Some((_, rec)) = merge.next()? {
                    return Ok(Some(rec));
                }
                drain.merge = None;
            }
            self.exhausted = true;
            return drain.pending_error.take().map_or(Ok(None), Err);
        }

        while let Some(record) = self.source.next()? {
            encode_named_record_key(&record, &mut self.key_buf);
            if self.seen.contains_key(&self.key_buf) {
                continue;
            }
            let key_bytes = DISTINCT_KEY_OVERHEAD.saturating_add(self.key_buf.len());
            if matches!(
                try_admit_spillable(
                    &mut self.reservation,
                    key_bytes,
                    self.seen.len(),
                    self.spill_hook_rows,
                    self.can_spill,
                    self.soft_limit,
                )?,
                SpillAdmission::Spill
            ) {
                self.transition_to_spill(record)?;
                return self.next();
            }
            self.seen.insert(self.key_buf.clone(), ());
            return Ok(Some(record));
        }
        self.seen = HashMap::new();
        self.key_buf = Vec::new();
        let _ = self.reservation.resize(0);
        self.exhausted = true;
        Ok(None)
    }

    fn close(&self) {
        self.source.close();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::types::Value;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    struct TrackedRecordStream {
        label: &'static str,
        records: Vec<Record>,
        closed: Arc<AtomicBool>,
        dropped: Arc<AtomicBool>,
        _reservation: MemoryReservation,
    }

    impl Drop for TrackedRecordStream {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::SeqCst);
        }
    }

    impl RecordStream for TrackedRecordStream {
        fn describe(&self) -> String {
            self.label.to_string()
        }
        fn next(&mut self) -> StreamResult<Option<Record>> {
            if self.records.is_empty() {
                Ok(None)
            } else {
                Ok(Some(self.records.remove(0)))
            }
        }
        fn close(&self) {
            self.closed.store(true, Ordering::SeqCst);
        }
    }

    fn one_row(v: i64) -> Record {
        Record::new(&["x".to_string()], vec![Value::Int(v)])
    }

    #[test]
    fn union_stream_drops_exhausted_branches_before_opening_right_and_preserves_plan() {
        let tracker = MemoryTracker::new(Some(1024));
        let mut left_res = MemoryReservation::new(tracker.clone());
        left_res.add(512).unwrap();

        let left_closed = Arc::new(AtomicBool::new(false));
        let left_dropped = Arc::new(AtomicBool::new(false));
        let right_closed = Arc::new(AtomicBool::new(false));
        let right_dropped = Arc::new(AtomicBool::new(false));

        let lc = left_closed.clone();
        let ld = left_dropped.clone();
        let rc = right_closed.clone();
        let rd = right_dropped.clone();
        let factory_tracker = tracker.clone();

        let mut union = UnionStream::new_lazy(
            Box::new(TrackedRecordStream {
                label: "LeftRowSort",
                records: vec![one_row(1)],
                closed: left_closed,
                dropped: left_dropped.clone(),
                _reservation: left_res,
            }),
            Box::new(move || {
                assert!(lc.load(Ordering::SeqCst), "left must close before opening right");
                assert!(ld.load(Ordering::SeqCst), "left must drop before opening right");
                assert_eq!(
                    factory_tracker.used(),
                    0,
                    "left reservation must be released before opening right"
                );
                let mut right_res = MemoryReservation::new(factory_tracker);
                right_res.add(768).unwrap();
                Ok(Box::new(TrackedRecordStream {
                    label: "RightRowSort",
                    records: vec![one_row(2)],
                    closed: rc,
                    dropped: rd,
                    _reservation: right_res,
                }))
            }),
            SetOpAlignment::ExactNames,
            tracker.clone(),
        );

        assert!(union.next().unwrap().is_some());
        assert!(!left_dropped.load(Ordering::SeqCst));
        assert_eq!(tracker.used(), 512);

        assert!(union.next().unwrap().is_some());
        assert_eq!(tracker.used(), 768);
        assert!(!right_dropped.load(Ordering::SeqCst));

        assert!(union.next().unwrap().is_none());
        assert!(right_closed.load(Ordering::SeqCst));
        assert!(right_dropped.load(Ordering::SeqCst));
        assert_eq!(tracker.used(), 0);
        assert!(union.next().unwrap().is_none());

        let rendered = crate::execution::plan_trace::render(PlanChild::Row(&union)).join("\n");
        assert!(rendered.contains("LeftRowSort"), "{rendered}");
        assert!(rendered.contains("RightRowSort"), "{rendered}");
    }

    #[test]
    fn union_stream_preserves_left_plan_when_right_factory_fails_or_limit_stops() {
        let right_opened = Arc::new(AtomicBool::new(false));
        let ro = right_opened.clone();
        let left_closed = Arc::new(AtomicBool::new(false));
        let mut union = UnionStream::new_lazy(
            Box::new(TrackedRecordStream {
                label: "LeftOnly",
                records: vec![one_row(1), one_row(2)],
                closed: left_closed.clone(),
                dropped: Arc::new(AtomicBool::new(false)),
                _reservation: MemoryReservation::default(),
            }),
            Box::new(move || {
                ro.store(true, Ordering::SeqCst);
                Err(StreamError::General("right open failed".into()))
            }),
            SetOpAlignment::ExactNames,
            MemoryTracker::new(None),
        );
        assert!(union.next().unwrap().is_some());
        assert!(!right_opened.load(Ordering::SeqCst));
        assert!(union.next().unwrap().is_some());
        assert!(!right_opened.load(Ordering::SeqCst));
        assert!(union.next().is_err());
        assert!(right_opened.load(Ordering::SeqCst));
        assert!(left_closed.load(Ordering::SeqCst));
        assert!(union.next().unwrap().is_none());
        let rendered = crate::execution::plan_trace::render(PlanChild::Row(&union)).join("\n");
        assert!(rendered.contains("LeftOnly"), "{rendered}");
    }
}
