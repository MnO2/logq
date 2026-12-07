//! Batch set operations: `UNION ALL`, `INTERSECT [ALL]`, and `EXCEPT [ALL]`.
//!
//! Verified in `lean/Logq/SetOp.lean`:
//! * `unionAll_chunks`: streaming `left` batches followed by `right` batches equals `UNION ALL`.
//! * `intersect_batch_chunks` / `except_batch_chunks`: streaming `left` in arbitrary batches
//!   against the materialized `right` multiplicity bag equals row-by-row execution.
//!
//! Row equality matches `Record::to_tuples()` (`group_key::encode_column` per column plus
//! column-name identity via a per-batch schema id): NULL and MISSING stay distinct,
//! `Int(1) == Float(1.0)`, `-0.0 == 0.0`, and every NaN equals every NaN.

use crate::common::types::Value;
use crate::execution::batch::{BatchSchema, BatchStream, BatchToRowAdapter, ColumnBatch, TypedColumn};
use crate::execution::group_key::encode_column;
use crate::execution::memory::{MemoryReservation, MemoryTracker, estimate_value};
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

/// Retained bytes per unique key stored in the right-side multiset, beyond the encoded bytes.
const KEY_OVERHEAD: usize = 64;
const SPILL_OUTPUT_BATCH_ROWS: usize = 4096;

type RightStreamFactory = Box<dyn FnOnce() -> StreamResult<Box<dyn BatchStream>>>;

/// Batch-native `UNION ALL` operator: streams all batches from `left`, closes `left` so its
/// worker pool exits, then lazily opens and streams `right`, preserving each batch's own
/// column names and zero-copy column buffers.
pub(crate) struct BatchUnionOperator {
    left: Box<dyn BatchStream>,
    right_factory: Option<RightStreamFactory>,
    right: Option<Box<dyn BatchStream>>,
    left_exhausted: bool,
    schema: BatchSchema,
}

impl BatchUnionOperator {
    pub(crate) fn new_lazy(left: Box<dyn BatchStream>, make_right: RightStreamFactory) -> Self {
        let schema = left.schema().clone();
        Self {
            left,
            right_factory: Some(make_right),
            right: None,
            left_exhausted: false,
            schema,
        }
    }
}

impl BatchStream for BatchUnionOperator {
    fn plan_children(&self) -> Vec<crate::execution::plan_trace::PlanChild<'_>> {
        std::iter::once(crate::execution::plan_trace::PlanChild::Batch(self.left.as_ref()))
            .chain(
                self.right
                    .as_deref()
                    .map(crate::execution::plan_trace::PlanChild::Batch),
            )
            .collect()
    }

    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        if !self.left_exhausted {
            if let Some(batch) = self.left.next_batch()? {
                return Ok(Some(batch));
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
        self.right.as_mut().expect("right stream initialized").next_batch()
    }

    fn schema(&self) -> &BatchSchema {
        &self.schema
    }

    fn close(&self) {
        self.left.close();
        if let Some(right) = &self.right {
            right.close();
        }
    }
}

/// Shared right-side multiplicity index for `INTERSECT` and `EXCEPT`: either in-memory
/// (`RightRowBag`) or LZ4-compressed hash-partitioned spill (`SpilledRightRowBag`, verified
/// by `SetOp.partitionedIntersect_eq_intersect` / `SetOp.partitionedExcept_eq_except`).
pub(crate) enum RightRowIndex {
    InMemory(RightRowBag),
    Spilled(SpilledRightRowBag),
}

pub(crate) struct SpilledRightRowBag {
    schemas: Vec<Vec<String>>,
    segments: Vec<Option<SpillSegment>>,
    memory: MemoryTracker,
}

impl SpilledRightRowBag {
    fn schema_id(&self, names: &[String]) -> Option<u32> {
        self.schemas
            .iter()
            .position(|s| s.as_slice() == names)
            .map(|i| i as u32)
    }
}

/// Shared right-side multiplicity index for `INTERSECT` and `EXCEPT`.
pub(crate) struct RightRowBag {
    /// Distinct column-name vectors seen on the right side (almost always 1 entry).
    schemas: Vec<Vec<String>>,
    /// Encoded `[schema_id: u32 LE, col_0, col_1, ...]` -> remaining multiplicity.
    counts: HashMap<Vec<u8>, usize>,
    memory: MemoryReservation,
}

impl RightRowBag {
    pub(crate) fn build_or_spill(
        mut right: Box<dyn BatchStream>,
        memory: MemoryTracker,
    ) -> StreamResult<RightRowIndex> {
        let spill_hook = spill_row_threshold("LOGQ_SPILL_SETOP_ROWS");
        let can_spill = spill_hook.is_some() || memory.limit().is_some_and(|limit| limit >= MIN_HASH_SPILL_BUDGET);

        let mut schemas: Vec<Vec<String>> = Vec::new();
        let mut counts: HashMap<Vec<u8>, usize> = HashMap::new();
        let mut reservation = MemoryReservation::new(memory.clone());
        let mut writers: Option<PartitionedSpillWriter> = None;
        let mut key = Vec::new();

        while let Some(batch) = right.next_batch()? {
            let sid = match schemas.iter().position(|names| *names == batch.names) {
                Some(idx) => idx as u32,
                None => {
                    let idx = schemas.len() as u32;
                    schemas.push(batch.names.clone());
                    idx
                }
            };
            let sid_bytes = sid.to_le_bytes();
            for row in 0..batch.len {
                if !batch.selection.is_active(row, batch.len) {
                    continue;
                }
                key.clear();
                key.extend_from_slice(&sid_bytes);
                for column in &batch.columns {
                    encode_column(column, row, &mut key);
                }
                if let Some(ws) = writers.as_mut() {
                    let p = (partition_hash(&key, 0) as usize) % ws.num_parts();
                    let buf = ws.buf(p);
                    put_bytes(buf, &key);
                    buf.extend_from_slice(&1u64.to_le_bytes());
                    ws.maybe_flush(p)?;
                    continue;
                }
                let hook_hit = spill_hook.is_some_and(|n| counts.len() >= n);
                let can_spill_now = can_spill && !counts.is_empty();
                let soft_limit = memory.limit().map(|b| b / 3);
                let over_soft = can_spill_now && soft_limit.is_some_and(|s| reservation.bytes() >= s);
                match counts.entry_ref(key.as_slice()) {
                    EntryRef::Occupied(mut entry) => {
                        *entry.get_mut() += 1;
                    }
                    EntryRef::Vacant(entry) => {
                        let need_spill = if hook_hit || over_soft {
                            true
                        } else if reservation.is_enabled() {
                            match reservation.add(KEY_OVERHEAD.saturating_add(key.len())) {
                                Ok(()) => false,
                                Err(StreamError::MemoryBudgetExceeded) if can_spill_now => true,
                                Err(error) => {
                                    right.close();
                                    return Err(error);
                                }
                            }
                        } else {
                            false
                        };
                        if need_spill {
                            let (num_parts, flush_bytes) = choose_hash_partitions(memory.limit());
                            let mut ws = PartitionedSpillWriter::create(num_parts, flush_bytes)?;
                            for (k, c) in counts.drain() {
                                let p = (partition_hash(&k, 0) as usize) % num_parts;
                                let buf = ws.buf(p);
                                put_bytes(buf, &k);
                                buf.extend_from_slice(&(c as u64).to_le_bytes());
                                ws.maybe_flush(p)?;
                            }
                            counts = HashMap::new();
                            reservation.resize(0)?;
                            let p = (partition_hash(&key, 0) as usize) % num_parts;
                            let buf = ws.buf(p);
                            put_bytes(buf, &key);
                            buf.extend_from_slice(&1u64.to_le_bytes());
                            ws.maybe_flush(p)?;
                            writers = Some(ws);
                        } else {
                            entry.insert(1);
                        }
                    }
                }
            }
        }
        right.close();
        if let Some(ws) = writers {
            Ok(RightRowIndex::Spilled(SpilledRightRowBag {
                schemas,
                segments: ws.finish()?,
                memory,
            }))
        } else {
            Ok(RightRowIndex::InMemory(Self {
                schemas,
                counts,
                memory: reservation,
            }))
        }
    }

    fn schema_id(&self, names: &[String]) -> Option<u32> {
        self.schemas
            .iter()
            .position(|s| s.as_slice() == names)
            .map(|i| i as u32)
    }
}

/// Mode for the shared batch set-difference / intersection operator.
#[derive(Clone, Copy)]
enum SetFilterMode {
    Intersect { all: bool },
    Except { all: bool },
}

struct SpilledSetFilterStream {
    merge: Option<RunMerge<(u64, u32, Vec<Value>)>>,
    left_schemas: Vec<Vec<String>>,
    peeked: Option<(u64, u32, Vec<Value>)>,
    max_batch_bytes: usize,
    /// Deferred non-budget error from `left`, surfaced only after all valid prefix rows drain
    /// so an outer `LIMIT` satisfied by earlier rows never loses its prefix semantics.
    pending_error: Option<StreamError>,
    done: bool,
}

enum SetFilterState {
    InMemory {
        left: Box<dyn BatchStream>,
        bag: RightRowBag,
        key: Vec<u8>,
    },
    SpilledPending {
        left: Box<dyn BatchStream>,
        spilled_right: SpilledRightRowBag,
    },
    SpilledDraining(SpilledSetFilterStream),
}

/// Batch-native `INTERSECT [ALL]` and `EXCEPT [ALL]` operator.
///
/// Consumes a pre-built right-side multiplicity index (in-memory [`RightRowBag`] or
/// LZ4-compressed hash-partitioned [`SpilledRightRowBag`]), preserving exact left arrival
/// order in both modes.
pub(crate) struct BatchSetFilterOperator {
    state: SetFilterState,
    mode: SetFilterMode,
    schema: BatchSchema,
    child_plans: Vec<crate::execution::plan_trace::CapturedPlan>,
}

impl BatchSetFilterOperator {
    pub(crate) fn new_intersect(left: Box<dyn BatchStream>, index: RightRowIndex, all: bool) -> Self {
        let left_plan = crate::execution::plan_trace::CapturedPlan::capture(
            crate::execution::plan_trace::PlanChild::Batch(left.as_ref()),
        );
        let schema = left.schema().clone();
        let state = match index {
            RightRowIndex::InMemory(bag) => SetFilterState::InMemory {
                left,
                bag,
                key: Vec::new(),
            },
            RightRowIndex::Spilled(spilled_right) => SetFilterState::SpilledPending { left, spilled_right },
        };
        Self {
            state,
            mode: SetFilterMode::Intersect { all },
            schema,
            child_plans: vec![left_plan],
        }
    }

    pub(crate) fn new_except(left: Box<dyn BatchStream>, index: RightRowIndex, all: bool) -> Self {
        let left_plan = crate::execution::plan_trace::CapturedPlan::capture(
            crate::execution::plan_trace::PlanChild::Batch(left.as_ref()),
        );
        let schema = left.schema().clone();
        let state = match index {
            RightRowIndex::InMemory(bag) => SetFilterState::InMemory {
                left,
                bag,
                key: Vec::new(),
            },
            RightRowIndex::Spilled(spilled_right) => SetFilterState::SpilledPending { left, spilled_right },
        };
        Self {
            state,
            mode: SetFilterMode::Except { all },
            schema,
            child_plans: vec![left_plan],
        }
    }

    pub(crate) fn with_right_plan(mut self, right_plan: crate::execution::plan_trace::CapturedPlan) -> Self {
        self.child_plans.push(right_plan);
        self
    }

    fn run_spilled(
        mut left: Box<dyn BatchStream>,
        spilled_right: SpilledRightRowBag,
        mode: SetFilterMode,
    ) -> StreamResult<SpilledSetFilterStream> {
        let tracker = spilled_right.memory.clone();
        let num_parts = spilled_right.segments.len();
        let (_, flush_bytes) = choose_hash_partitions(tracker.limit());
        let mut left_writer = PartitionedSpillWriter::create(num_parts, flush_bytes)?;
        let mut unmatched_writer = SpillBlockWriter::create(flush_bytes)?;
        let mut left_schemas: Vec<Vec<String>> = Vec::new();
        let mut key_buf = Vec::new();
        let mut seq: u64 = 0;
        let mut pending_error: Option<StreamError> = None;

        loop {
            let batch = match left.next_batch() {
                Ok(Some(batch)) => batch,
                Ok(None) => break,
                Err(StreamError::MemoryBudgetExceeded) => {
                    left.close();
                    return Err(StreamError::MemoryBudgetExceeded);
                }
                Err(err) => {
                    pending_error = Some(err);
                    break;
                }
            };
            let left_sid = match left_schemas.iter().position(|s| *s == batch.names) {
                Some(idx) => idx as u32,
                None => {
                    let idx = left_schemas.len() as u32;
                    left_schemas.push(batch.names.clone());
                    idx
                }
            };
            let right_sid = spilled_right.schema_id(&batch.names);
            for row in 0..batch.len {
                if !batch.selection.is_active(row, batch.len) {
                    continue;
                }
                let cur_seq = seq;
                seq += 1;
                match right_sid {
                    None => match mode {
                        SetFilterMode::Intersect { .. } => continue,
                        SetFilterMode::Except { .. } => {
                            let values: Vec<Value> = batch
                                .columns
                                .iter()
                                .map(|c| BatchToRowAdapter::extract_value(c, row))
                                .collect();
                            (cur_seq, left_sid, values).encode(unmatched_writer.buf());
                            unmatched_writer.maybe_flush()?;
                        }
                    },
                    Some(rsid) => {
                        key_buf.clear();
                        key_buf.extend_from_slice(&rsid.to_le_bytes());
                        for col in &batch.columns {
                            encode_column(col, row, &mut key_buf);
                        }
                        let p = (partition_hash(&key_buf, 0) as usize) % num_parts;
                        let buf = left_writer.buf(p);
                        buf.extend_from_slice(&cur_seq.to_le_bytes());
                        buf.extend_from_slice(&left_sid.to_le_bytes());
                        put_bytes(buf, &key_buf);
                        put_len(buf, batch.columns.len());
                        for col in &batch.columns {
                            let val = BatchToRowAdapter::extract_value(col, row);
                            encode_value(&val, buf);
                        }
                        left_writer.maybe_flush(p)?;
                    }
                }
            }
        }
        left.close();

        let mut runs = SpilledRuns::create(SpillHook::from_env())?;
        if let Some(unmatched_seg) = unmatched_writer.finish()? {
            runs.push_segment(unmatched_seg);
        }
        let left_segs = left_writer.finish()?;
        for (right_seg, left_seg) in spilled_right.segments.into_iter().zip(left_segs) {
            if let Some(left_seg) = left_seg {
                eval_spilled_setop_partition(right_seg, left_seg, mode, 0, 0, &mut runs, &tracker)?;
            }
        }

        let max_batch_bytes = spill_output_batch_bytes(tracker.limit());
        let merge = if runs.is_empty() {
            None
        } else {
            Some(runs.into_merge(&tracker, Box::new(|a: &(u64, u32, Vec<Value>), b| a.0.cmp(&b.0)))?)
        };
        Ok(SpilledSetFilterStream {
            done: merge.is_none() && pending_error.is_none(),
            merge,
            left_schemas,
            peeked: None,
            max_batch_bytes,
            pending_error,
        })
    }
}

fn decode_spilled_setop_left(reader: &mut SpillBlockReader) -> std::io::Result<(u64, u32, Vec<u8>, Vec<Value>)> {
    let seq = u64::from_le_bytes(reader.fixed()?);
    let left_sid = u32::from_le_bytes(reader.fixed()?);
    let key = reader.bytes()?;
    let col_count = reader.len()?;
    let mut values = Vec::with_capacity(col_count);
    for _ in 0..col_count {
        values.push(reader.value()?);
    }
    Ok((seq, left_sid, key, values))
}

fn eval_spilled_setop_partition(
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
            let mut run_writer = SpillBlockWriter::create(flush_bytes)?;
            while !reader.is_exhausted() {
                let (seq, left_sid, _, values) = decode_spilled_setop_left(&mut reader).map_err(spill_io_error)?;
                (seq, left_sid, values).encode(run_writer.buf());
                run_writer.maybe_flush()?;
            }
            if let Some(seg) = run_writer.finish()? {
                runs.push_segment(seg);
            }
        }
        return Ok(());
    }

    let rseg = right_seg.unwrap();
    let attempt: StreamResult<Option<(Option<SpillSegment>, usize)>> = (|| {
        let mut counts: HashMap<Vec<u8>, usize> = HashMap::new();
        let mut part_mem = MemoryReservation::new(tracker.clone());
        let mut r_reader = SpillBlockReader::open(rseg.clone());
        while !r_reader.is_exhausted() {
            let key = r_reader.bytes().map_err(spill_io_error)?;
            let count = u64::from_le_bytes(r_reader.fixed().map_err(spill_io_error)?) as usize;
            match counts.entry_ref(key.as_slice()) {
                EntryRef::Occupied(mut entry) => {
                    *entry.get_mut() = entry.get().saturating_add(count);
                }
                EntryRef::Vacant(entry) => {
                    if part_mem.is_enabled() && part_mem.add(KEY_OVERHEAD.saturating_add(key.len())).is_err() {
                        return Ok(None);
                    }
                    entry.insert(count);
                }
            }
        }

        let mut l_reader = SpillBlockReader::open(left_seg.clone());
        let mut run_writer = SpillBlockWriter::create(flush_bytes)?;
        let mut prev_seq: Option<u64> = None;
        while !l_reader.is_exhausted() {
            let (seq, left_sid, key, values) = decode_spilled_setop_left(&mut l_reader).map_err(spill_io_error)?;
            debug_assert!(prev_seq.is_none_or(|p| p < seq));
            prev_seq = Some(seq);
            let keep = match mode {
                SetFilterMode::Intersect { all } => {
                    if let Some(c) = counts.get_mut(key.as_slice()) {
                        if *c > 0 {
                            if all {
                                *c -= 1;
                            } else {
                                *c = 0;
                            }
                            true
                        } else {
                            false
                        }
                    } else {
                        false
                    }
                }
                SetFilterMode::Except { all } => {
                    if let Some(c) = counts.get_mut(key.as_slice()) {
                        if *c > 0 {
                            if all {
                                *c -= 1;
                            }
                            false
                        } else {
                            true
                        }
                    } else {
                        true
                    }
                }
            };
            if keep {
                (seq, left_sid, values).encode(run_writer.buf());
                run_writer.maybe_flush()?;
            }
        }
        Ok(Some((run_writer.finish()?, counts.len())))
    })();

    match attempt? {
        Some((maybe_run, _)) => {
            if let Some(seg) = maybe_run {
                runs.push_segment(seg);
            }
            Ok(())
        }
        None => {
            if depth >= MAX_SPILL_RECURSION_DEPTH {
                return Err(StreamError::MemoryBudgetExceeded);
            }
            let next_seed = seed + 1;
            let (sub_parts, sub_flush) = choose_hash_partitions(tracker.limit());
            let mut sub_r = PartitionedSpillWriter::create(sub_parts, sub_flush)?;
            let mut sub_l = PartitionedSpillWriter::create(sub_parts, sub_flush)?;
            {
                let mut reader = SpillBlockReader::open(rseg);
                while !reader.is_exhausted() {
                    let key = reader.bytes().map_err(spill_io_error)?;
                    let count = u64::from_le_bytes(reader.fixed().map_err(spill_io_error)?);
                    let q = (partition_hash(&key, next_seed) as usize) % sub_parts;
                    let buf = sub_r.buf(q);
                    put_bytes(buf, &key);
                    buf.extend_from_slice(&count.to_le_bytes());
                    sub_r.maybe_flush(q)?;
                }
            }
            {
                let mut reader = SpillBlockReader::open(left_seg);
                while !reader.is_exhausted() {
                    let (seq, left_sid, key, values) =
                        decode_spilled_setop_left(&mut reader).map_err(spill_io_error)?;
                    let q = (partition_hash(&key, next_seed) as usize) % sub_parts;
                    let buf = sub_l.buf(q);
                    buf.extend_from_slice(&seq.to_le_bytes());
                    buf.extend_from_slice(&left_sid.to_le_bytes());
                    put_bytes(buf, &key);
                    put_len(buf, values.len());
                    for val in &values {
                        encode_value(val, buf);
                    }
                    sub_l.maybe_flush(q)?;
                }
            }
            let sub_r_segs = sub_r.finish()?;
            let sub_l_segs = sub_l.finish()?;
            for (sr, sl) in sub_r_segs.into_iter().zip(sub_l_segs) {
                if let Some(sl) = sl {
                    eval_spilled_setop_partition(sr, sl, mode, next_seed, depth + 1, runs, tracker)?;
                }
            }
            Ok(())
        }
    }
}

impl SpilledSetFilterStream {
    fn next_batch(&mut self, default_names: &[String]) -> StreamResult<Option<ColumnBatch>> {
        if self.done {
            return Ok(None);
        }
        let Some(merge) = self.merge.as_mut() else {
            self.done = true;
            if let Some(err) = self.pending_error.take() {
                return Err(err);
            }
            return Ok(None);
        };
        let first = match self.peeked.take() {
            Some(row) => row,
            None => match merge.next()? {
                Some(row) => row,
                None => {
                    self.done = true;
                    self.merge = None;
                    if let Some(err) = self.pending_error.take() {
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
        while row_count < SPILL_OUTPUT_BATCH_ROWS && batch_bytes < self.max_batch_bytes {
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
                    self.peeked = Some(other);
                    break;
                }
                None => {
                    self.merge = None;
                    if self.pending_error.is_none() {
                        self.done = true;
                    }
                    break;
                }
            }
        }
        let names = self
            .left_schemas
            .get(target_sid as usize)
            .cloned()
            .unwrap_or_else(|| default_names.to_vec());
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

impl BatchStream for BatchSetFilterOperator {
    fn plan_children(&self) -> Vec<crate::execution::plan_trace::PlanChild<'_>> {
        self.child_plans
            .iter()
            .map(crate::execution::plan_trace::PlanChild::Captured)
            .collect()
    }

    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        if matches!(self.state, SetFilterState::SpilledPending { .. }) {
            let dummy = SpilledSetFilterStream {
                merge: None,
                left_schemas: Vec::new(),
                peeked: None,
                max_batch_bytes: 0,
                pending_error: None,
                done: true,
            };
            let prev = std::mem::replace(&mut self.state, SetFilterState::SpilledDraining(dummy));
            let SetFilterState::SpilledPending { left, spilled_right } = prev else {
                unreachable!();
            };
            let stream = Self::run_spilled(left, spilled_right, self.mode)?;
            self.state = SetFilterState::SpilledDraining(stream);
        }
        match &mut self.state {
            SetFilterState::SpilledDraining(stream) => stream.next_batch(&self.schema.names),
            SetFilterState::SpilledPending { .. } => unreachable!(),
            SetFilterState::InMemory { left, bag, key } => {
                while let Some(mut batch) = left.next_batch()? {
                    let Some(sid) = bag.schema_id(&batch.names) else {
                        match self.mode {
                            SetFilterMode::Intersect { .. } => continue,
                            SetFilterMode::Except { .. } => {
                                if batch.selection.any_active(batch.len) {
                                    return Ok(Some(batch));
                                }
                                continue;
                            }
                        }
                    };

                    let sid_bytes = sid.to_le_bytes();
                    let mut selected: Option<Bitmap> = None;

                    for row in 0..batch.len {
                        if !batch.selection.is_active(row, batch.len) {
                            continue;
                        }
                        key.clear();
                        key.extend_from_slice(&sid_bytes);
                        for column in &batch.columns {
                            encode_column(column, row, key);
                        }

                        let keep = match self.mode {
                            SetFilterMode::Intersect { all } => {
                                if let Some(count) = bag.counts.get_mut(key.as_slice()) {
                                    if *count > 0 {
                                        if all {
                                            *count -= 1;
                                        } else {
                                            *count = 0;
                                        }
                                        true
                                    } else {
                                        false
                                    }
                                } else {
                                    false
                                }
                            }
                            SetFilterMode::Except { all } => {
                                if let Some(count) = bag.counts.get_mut(key.as_slice()) {
                                    if *count > 0 {
                                        if all {
                                            *count -= 1;
                                        }
                                        false
                                    } else {
                                        true
                                    }
                                } else {
                                    true
                                }
                            }
                        };

                        if keep {
                            selected.get_or_insert_with(|| Bitmap::all_unset(batch.len)).set(row);
                        }
                    }

                    if let Some(bitmap) = selected {
                        batch.selection = SelectionVector::Bitmap(bitmap);
                        return Ok(Some(batch));
                    }
                }
                // Release right-side memory reservation once left is exhausted.
                let _ = bag.memory.resize(0);
                Ok(None)
            }
        }
    }

    fn schema(&self) -> &BatchSchema {
        &self.schema
    }

    fn close(&self) {
        match &self.state {
            SetFilterState::InMemory { left, .. } | SetFilterState::SpilledPending { left, .. } => left.close(),
            SetFilterState::SpilledDraining(_) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution::batch::{ColumnType, TypedColumn};
    use crate::execution::batch_limit::BatchLimitOperator;
    use crate::simd::padded_vec::PaddedVec;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    struct SingleBatch {
        batch: Option<ColumnBatch>,
        schema: BatchSchema,
        closed: Arc<AtomicBool>,
    }

    impl BatchStream for SingleBatch {
        fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
            Ok(self.batch.take())
        }
        fn schema(&self) -> &BatchSchema {
            &self.schema
        }
        fn close(&self) {
            self.closed.store(true, Ordering::SeqCst);
        }
    }

    #[test]
    fn union_lazy_right_is_not_opened_when_limit_stops_in_left() {
        let schema = BatchSchema {
            names: vec!["x".into()],
            types: vec![ColumnType::Int64],
        };
        let left_closed = Arc::new(AtomicBool::new(false));
        let right_opened = Arc::new(AtomicBool::new(false));
        let right_opened_clone = right_opened.clone();
        let left = Box::new(SingleBatch {
            batch: Some(ColumnBatch {
                columns: vec![TypedColumn::Int64 {
                    data: PaddedVec::from_vec(vec![10, 20, 30]),
                    null: Bitmap::all_set(3),
                    missing: Bitmap::all_set(3),
                }],
                names: vec!["x".into()],
                selection: SelectionVector::All,
                len: 3,
            }),
            schema: schema.clone(),
            closed: left_closed.clone(),
        });
        let union = BatchUnionOperator::new_lazy(
            left,
            Box::new(move || {
                right_opened_clone.store(true, Ordering::SeqCst);
                Ok(Box::new(SingleBatch {
                    batch: None,
                    schema,
                    closed: Arc::new(AtomicBool::new(false)),
                }))
            }),
        );
        let mut limited = BatchLimitOperator::new(Box::new(union), 2);
        let batch = limited.next_batch().unwrap().unwrap();
        assert_eq!(batch.selection.count_active(batch.len), 2);
        assert!(limited.next_batch().unwrap().is_none());
        limited.close();
        assert!(
            !right_opened.load(Ordering::SeqCst),
            "right must not open before left exhausts"
        );
        assert!(
            left_closed.load(Ordering::SeqCst),
            "left should be closed on limit stop"
        );
    }
}
