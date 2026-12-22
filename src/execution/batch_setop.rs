//! Batch set operations: `UNION ALL`, `INTERSECT [ALL]`, and `EXCEPT [ALL]`.
//!
//! Verified in `lean/Logq/SetOp.lean`:
//! * `unionAll_chunks`: streaming `left` batches followed by `right` batches equals `UNION ALL`.
//! * `intersect_batch_chunks` / `except_batch_chunks`: streaming `left` in arbitrary batches
//!   against the materialized `right` multiplicity bag equals row-by-row execution.
//!
//! Row equality matches `group_key::encode_column` per column plus column-name identity via a
//! per-batch schema id (`SetOp.namedRowKey` in `lean/Logq/SetOp.lean`): NULL and MISSING unify
//! under PartiQL §11.1.1, `Int(1) == Float(1.0)`, `-0.0 == 0.0`, and every NaN equals every NaN.

use crate::common::types::{SetOpAlignment, Value};
use crate::execution::batch::{BatchSchema, BatchStream, BatchToRowAdapter, ColumnBatch};
use crate::execution::group_key::encode_column;
use crate::execution::memory::{MemoryReservation, MemoryTracker};
use crate::execution::plan_trace::{CapturedPlan, PlanChild};
use crate::execution::setop_schema::{
    BatchUniformProbe, UniformSchemaTracker, align_batch_positional, match_right_schema_id,
};
use crate::execution::setop_spill::{
    RightKeyIndexBuilder, RightKeyStore, SetFilterMode, SetOpLeftPayload, eval_spilled_setop_partition,
};
use crate::execution::sort_spill::{SpillHook, SpillRow, SpilledRuns};
use crate::execution::spill::{
    PartitionedSpillWriter, SpillBlockReader, SpillBlockWriter, SpillSegment, choose_hash_partitions, encode_value,
    partition_hash, put_bytes, put_len, spill_output_batch_bytes,
};
use crate::execution::types::{StreamError, StreamResult};
use crate::simd::bitmap::Bitmap;
use crate::simd::selection::SelectionVector;
use hashbrown::HashMap;

type RightStreamFactory = Box<dyn FnOnce() -> StreamResult<Box<dyn BatchStream>>>;

fn next_active_batch(stream: &mut dyn BatchStream) -> StreamResult<Option<ColumnBatch>> {
    while let Some(batch) = stream.next_batch()? {
        if batch.selection.any_active(batch.len) {
            return Ok(Some(batch));
        }
    }
    Ok(None)
}

enum BatchUnionState {
    Left {
        left: Box<dyn BatchStream>,
        right_factory: RightStreamFactory,
        left_schema: UniformSchemaTracker,
    },
    Right {
        left_plan: CapturedPlan,
        right: Box<dyn BatchStream>,
        resolved_right_targets: Option<Vec<String>>,
        right_probe: BatchUniformProbe,
    },
    Done {
        left_plan: Option<CapturedPlan>,
        right_plan: Option<CapturedPlan>,
    },
}

impl BatchUnionState {
    const fn empty_done() -> Self {
        Self::Done {
            left_plan: None,
            right_plan: None,
        }
    }
}

/// Batch-native `UNION ALL` operator: streams all batches from `left`, captures its execution
/// plan, closes and drops `left` so its worker pool and retained memory (e.g. sort buffers or
/// `RunMerge`) are released immediately, then lazily opens and streams `right` (dropping `right`
/// on EOF as well), preserving each batch's own column names and zero-copy column buffers (and
/// aligning matching-arity uniform right batches under `SetOpAlignment::DynamicPositional` without
/// rewriting heterogeneous PartiQL streams).
pub(crate) struct BatchUnionOperator {
    state: BatchUnionState,
    alignment: SetOpAlignment,
    memory: MemoryTracker,
    schema: BatchSchema,
}

impl BatchUnionOperator {
    pub(crate) fn new_lazy(
        left: Box<dyn BatchStream>,
        make_right: RightStreamFactory,
        alignment: SetOpAlignment,
        memory: MemoryTracker,
    ) -> Self {
        let schema = left.schema().clone();
        Self {
            state: BatchUnionState::Left {
                left,
                right_factory: make_right,
                left_schema: UniformSchemaTracker::Unseen,
            },
            alignment,
            memory,
            schema,
        }
    }
}

impl BatchStream for BatchUnionOperator {
    fn plan_children(&self) -> Vec<PlanChild<'_>> {
        match &self.state {
            BatchUnionState::Left { left, .. } => vec![PlanChild::Batch(left.as_ref())],
            BatchUnionState::Right { left_plan, right, .. } => {
                vec![PlanChild::Captured(left_plan), PlanChild::Batch(right.as_ref())]
            }
            BatchUnionState::Done { left_plan, right_plan } => left_plan
                .iter()
                .chain(right_plan.iter())
                .map(PlanChild::Captured)
                .collect(),
        }
    }

    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        if let BatchUnionState::Left { left, left_schema, .. } = &mut self.state {
            if let Some(batch) = left.next_batch()? {
                if matches!(
                    self.alignment,
                    SetOpAlignment::DynamicPositional {
                        left_uniform: false,
                        ..
                    }
                ) && batch.selection.any_active(batch.len)
                {
                    left_schema.observe_names(&batch.names);
                }
                return Ok(Some(batch));
            }
            let BatchUnionState::Left {
                left,
                right_factory,
                left_schema,
            } = std::mem::replace(&mut self.state, BatchUnionState::empty_done())
            else {
                unreachable!();
            };
            let left_plan = CapturedPlan::capture(PlanChild::Batch(left.as_ref()));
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
                } => left_schema
                    .resolve_union_targets(*left_uniform, static_left_targets.as_deref(), *static_left_slot_group)
                    .map(|(names, _)| names),
            };
            let right = match right_factory() {
                Ok(right) => right,
                Err(err) => {
                    self.state = BatchUnionState::Done {
                        left_plan: Some(left_plan),
                        right_plan: None,
                    };
                    return Err(err);
                }
            };
            self.state = BatchUnionState::Right {
                left_plan,
                right,
                resolved_right_targets,
                right_probe: BatchUniformProbe::Init,
            };
        }

        let next = match &mut self.state {
            BatchUnionState::Done { .. } => return Ok(None),
            BatchUnionState::Left { .. } => unreachable!(),
            BatchUnionState::Right {
                right,
                resolved_right_targets,
                right_probe,
                ..
            } => match &self.alignment {
                SetOpAlignment::ExactNames => right.next_batch()?,
                SetOpAlignment::DynamicPositional { right_uniform, .. } => match resolved_right_targets.as_deref() {
                    None => right.next_batch()?,
                    Some(targets) if *right_uniform => {
                        right.next_batch()?.map(|batch| align_batch_positional(batch, targets))
                    }
                    Some(targets) => right_probe
                        .next(right.as_mut(), targets, &self.memory)?
                        .map(|(batch, align)| {
                            if align {
                                align_batch_positional(batch, targets)
                            } else {
                                batch
                            }
                        }),
                },
            },
        };
        if let Some(batch) = next {
            return Ok(Some(batch));
        }
        let BatchUnionState::Right { left_plan, right, .. } =
            std::mem::replace(&mut self.state, BatchUnionState::empty_done())
        else {
            unreachable!();
        };
        let right_plan = CapturedPlan::capture(PlanChild::Batch(right.as_ref()));
        right.close();
        drop(right);
        self.state = BatchUnionState::Done {
            left_plan: Some(left_plan),
            right_plan: Some(right_plan),
        };
        Ok(None)
    }

    fn schema(&self) -> &BatchSchema {
        &self.schema
    }

    fn close(&self) {
        match &self.state {
            BatchUnionState::Left { left, .. } => left.close(),
            BatchUnionState::Right { right, .. } => right.close(),
            BatchUnionState::Done { .. } => {}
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
    fn schema_id(&self, names: &[String], allow_positional: bool) -> Option<u32> {
        match_right_schema_id(&self.schemas, names, allow_positional)
    }
}

/// Shared right-side multiplicity index for `INTERSECT` and `EXCEPT`.
pub(crate) struct RightRowBag {
    /// Distinct column-name vectors seen on the right side (almost always 1 entry).
    schemas: Vec<Vec<String>>,
    /// Encoded `[schema_id: u32 LE, col_0, col_1, ...]` -> remaining multiplicity.
    counts: HashMap<Vec<u8>, usize>,
    _memory: MemoryReservation,
}

impl RightRowBag {
    pub(crate) fn build_or_spill(
        mut right: Box<dyn BatchStream>,
        memory: MemoryTracker,
    ) -> StreamResult<(RightRowIndex, CapturedPlan)> {
        let mut schemas: Vec<Vec<String>> = Vec::new();
        let mut builder = RightKeyIndexBuilder::new(memory);
        let mut key = Vec::new();

        while let Some(batch) = match right.next_batch() {
            Ok(next) => next,
            Err(error) => {
                right.close();
                return Err(error);
            }
        } {
            if !batch.selection.any_active(batch.len) {
                continue;
            }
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
                if let Err(error) = builder.insert_key(&key) {
                    right.close();
                    return Err(error);
                }
            }
        }
        // Capture after draining (and before closing) so lazily opened branches (e.g. a nested
        // `BatchUnionOperator`'s right side) appear in `explain --analyze`.
        let right_plan = CapturedPlan::capture(PlanChild::Batch(right.as_ref()));
        right.close();
        let index = match builder.finish()? {
            RightKeyStore::Spilled { segments, memory } => RightRowIndex::Spilled(SpilledRightRowBag {
                schemas,
                segments,
                memory,
            }),
            RightKeyStore::InMemory { counts, reservation } => RightRowIndex::InMemory(Self {
                schemas,
                counts,
                _memory: reservation,
            }),
        };
        Ok((index, right_plan))
    }

    fn schema_id(&self, names: &[String], allow_positional: bool) -> Option<u32> {
        match_right_schema_id(&self.schemas, names, allow_positional)
    }
}

struct BatchLeftPayload {
    left_sid: u32,
    values: Vec<Value>,
}

impl SetOpLeftPayload for BatchLeftPayload {
    fn encode_partitioned(seq: u64, key: &[u8], payload: &Self, out: &mut Vec<u8>) {
        out.extend_from_slice(&seq.to_le_bytes());
        out.extend_from_slice(&payload.left_sid.to_le_bytes());
        put_bytes(out, key);
        put_len(out, payload.values.len());
        for val in &payload.values {
            encode_value(val, out);
        }
    }

    fn decode_partitioned(reader: &mut SpillBlockReader) -> std::io::Result<(u64, Vec<u8>, Self)> {
        let seq = u64::from_le_bytes(reader.fixed()?);
        let left_sid = u32::from_le_bytes(reader.fixed()?);
        let key = reader.bytes()?;
        let col_count = reader.len()?;
        let mut values = Vec::with_capacity(col_count);
        for _ in 0..col_count {
            values.push(reader.value()?);
        }
        Ok((seq, key, Self { left_sid, values }))
    }

    fn encode_run(seq: u64, payload: &Self, out: &mut Vec<u8>) {
        out.extend_from_slice(&seq.to_le_bytes());
        out.extend_from_slice(&payload.left_sid.to_le_bytes());
        put_len(out, payload.values.len());
        for val in &payload.values {
            encode_value(val, out);
        }
    }
}

enum SetFilterState {
    InMemory {
        left: Box<dyn BatchStream>,
        bag: RightRowBag,
        key: Vec<u8>,
        left_probe: BatchUniformProbe,
    },
    SpilledPending {
        left: Box<dyn BatchStream>,
        spilled_right: SpilledRightRowBag,
    },
    SpilledDraining(crate::execution::spill::SpilledSchemaRowDrain),
    Done,
}

fn next_left_batch_for_set_filter(
    left: &mut dyn BatchStream,
    alignment: &SetOpAlignment,
    right_schemas: &[Vec<String>],
    left_probe: &mut BatchUniformProbe,
    memory: &MemoryTracker,
) -> StreamResult<Option<(ColumnBatch, bool)>> {
    match alignment {
        SetOpAlignment::ExactNames => Ok(next_active_batch(left)?.map(|b| (b, false))),
        SetOpAlignment::DynamicPositional { left_uniform: true, .. } => Ok(next_active_batch(left)?.map(|b| (b, true))),
        SetOpAlignment::DynamicPositional {
            left_uniform: false, ..
        } => {
            if right_schemas.len() == 1 {
                left_probe.next(left, &right_schemas[0], memory)
            } else {
                Ok(next_active_batch(left)?.map(|b| (b, false)))
            }
        }
    }
}

/// Batch-native `INTERSECT [ALL]` and `EXCEPT [ALL]` operator.
///
/// Consumes a pre-built right-side multiplicity index (in-memory [`RightRowBag`] or
/// LZ4-compressed hash-partitioned [`SpilledRightRowBag`]), preserving exact left arrival
/// order in both modes.
pub(crate) struct BatchSetFilterOperator {
    state: SetFilterState,
    mode: SetFilterMode,
    alignment: SetOpAlignment,
    memory: MemoryTracker,
    schema: BatchSchema,
    left_plan: Option<CapturedPlan>,
    right_plan: Option<CapturedPlan>,
}

impl BatchSetFilterOperator {
    fn new_with_mode(
        left: Box<dyn BatchStream>,
        index: RightRowIndex,
        mode: SetFilterMode,
        alignment: SetOpAlignment,
        memory: MemoryTracker,
    ) -> Self {
        let schema = left.schema().clone();
        let state = match index {
            RightRowIndex::InMemory(bag) => SetFilterState::InMemory {
                left,
                bag,
                key: Vec::new(),
                left_probe: BatchUniformProbe::Init,
            },
            RightRowIndex::Spilled(spilled_right) => SetFilterState::SpilledPending { left, spilled_right },
        };
        Self {
            state,
            mode,
            alignment,
            memory,
            schema,
            left_plan: None,
            right_plan: None,
        }
    }

    pub(crate) fn new_intersect(
        left: Box<dyn BatchStream>,
        index: RightRowIndex,
        all: bool,
        alignment: SetOpAlignment,
        memory: MemoryTracker,
    ) -> Self {
        Self::new_with_mode(left, index, SetFilterMode::Intersect { all }, alignment, memory)
    }

    pub(crate) fn new_except(
        left: Box<dyn BatchStream>,
        index: RightRowIndex,
        all: bool,
        alignment: SetOpAlignment,
        memory: MemoryTracker,
    ) -> Self {
        Self::new_with_mode(left, index, SetFilterMode::Except { all }, alignment, memory)
    }

    pub(crate) fn with_right_plan(mut self, right_plan: CapturedPlan) -> Self {
        self.right_plan = Some(right_plan);
        self
    }

    fn run_spilled(
        mut left: Box<dyn BatchStream>,
        spilled_right: SpilledRightRowBag,
        mode: SetFilterMode,
        alignment: &SetOpAlignment,
        left_plan_slot: &mut Option<CapturedPlan>,
    ) -> StreamResult<crate::execution::spill::SpilledSchemaRowDrain> {
        let tracker = spilled_right.memory.clone();
        let num_parts = spilled_right.segments.len();
        let (_, flush_bytes) = choose_hash_partitions(tracker.limit());
        let mut left_writer = PartitionedSpillWriter::create(&tracker, num_parts, flush_bytes)?;
        let mut unmatched_writer = SpillBlockWriter::create(&tracker, flush_bytes)?;
        let mut left_schemas: Vec<Vec<String>> = Vec::new();
        let mut left_probe = BatchUniformProbe::Init;
        let mut key_buf = Vec::new();
        let mut seq: u64 = 0;
        let mut pending_error: Option<StreamError> = None;

        loop {
            let (batch, allow_positional) = match next_left_batch_for_set_filter(
                left.as_mut(),
                alignment,
                &spilled_right.schemas,
                &mut left_probe,
                &tracker,
            ) {
                Ok(Some(pair)) => pair,
                Ok(None) => break,
                Err(StreamError::MemoryBudgetExceeded) => {
                    *left_plan_slot = Some(CapturedPlan::capture(PlanChild::Batch(left.as_ref())));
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
            let right_sid = spilled_right.schema_id(&batch.names, allow_positional);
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
                        let payload = BatchLeftPayload {
                            left_sid,
                            values: batch
                                .columns
                                .iter()
                                .map(|col| BatchToRowAdapter::extract_value(col, row))
                                .collect(),
                        };
                        let p = (partition_hash(&key_buf, 0) as usize) % num_parts;
                        BatchLeftPayload::encode_partitioned(cur_seq, &key_buf, &payload, left_writer.buf(p));
                        left_writer.maybe_flush(p)?;
                    }
                }
            }
        }
        *left_plan_slot = Some(CapturedPlan::capture(PlanChild::Batch(left.as_ref())));
        left.close();

        let mut runs = SpilledRuns::create(&tracker, SpillHook::from_env())?;
        if let Some(unmatched_seg) = unmatched_writer.finish()? {
            runs.push_segment(unmatched_seg);
        }
        let left_segs = left_writer.finish()?;
        for (right_seg, left_seg) in spilled_right.segments.into_iter().zip(left_segs) {
            if let Some(left_seg) = left_seg {
                eval_spilled_setop_partition::<BatchLeftPayload>(right_seg, left_seg, mode, 0, 0, &mut runs, &tracker)?;
            }
        }

        let max_batch_bytes = spill_output_batch_bytes(tracker.limit());
        let merge = if runs.is_empty() {
            None
        } else {
            Some(runs.into_merge(&tracker, Box::new(|a: &(u64, u32, Vec<Value>), b| a.0.cmp(&b.0)))?)
        };
        Ok(crate::execution::spill::SpilledSchemaRowDrain::new(
            merge,
            left_schemas,
            max_batch_bytes,
            pending_error,
        ))
    }
}

impl BatchStream for BatchSetFilterOperator {
    fn plan_children(&self) -> Vec<PlanChild<'_>> {
        let mut children = Vec::with_capacity(2);
        if let Some(ref left_plan) = self.left_plan {
            children.push(PlanChild::Captured(left_plan));
        } else if let SetFilterState::InMemory { left, .. } | SetFilterState::SpilledPending { left, .. } = &self.state
        {
            children.push(PlanChild::Batch(left.as_ref()));
        }
        if let Some(ref right_plan) = self.right_plan {
            children.push(PlanChild::Captured(right_plan));
        }
        children
    }

    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        if matches!(self.state, SetFilterState::SpilledPending { .. }) {
            let prev = std::mem::replace(&mut self.state, SetFilterState::Done);
            let SetFilterState::SpilledPending { left, spilled_right } = prev else {
                unreachable!();
            };
            let stream = Self::run_spilled(left, spilled_right, self.mode, &self.alignment, &mut self.left_plan)?;
            self.state = SetFilterState::SpilledDraining(stream);
        }
        match &mut self.state {
            SetFilterState::Done => Ok(None),
            SetFilterState::SpilledDraining(stream) => {
                let next = stream.next_batch(&self.schema.names)?;
                if next.is_none() {
                    self.state = SetFilterState::Done;
                }
                Ok(next)
            }
            SetFilterState::SpilledPending { .. } => unreachable!(),
            SetFilterState::InMemory {
                left,
                bag,
                key,
                left_probe,
            } => {
                while let Some((mut batch, allow_positional)) = next_left_batch_for_set_filter(
                    left.as_mut(),
                    &self.alignment,
                    &bag.schemas,
                    left_probe,
                    &self.memory,
                )? {
                    let Some(sid) = bag.schema_id(&batch.names, allow_positional) else {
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

                        if self.mode.matches(&mut bag.counts, key.as_slice()) {
                            selected.get_or_insert_with(|| Bitmap::all_unset(batch.len)).set(row);
                        }
                    }

                    if let Some(bitmap) = selected {
                        batch.selection = SelectionVector::Bitmap(bitmap);
                        return Ok(Some(batch));
                    }
                }
                self.left_plan = Some(CapturedPlan::capture(PlanChild::Batch(left.as_ref())));
                left.close();
                // Drop `bag` (including `counts` HashMap and its reservation), `key`, `left_probe`,
                // and `left` immediately at EOF so heap ownership and `MemoryTracker` stay in sync.
                self.state = SetFilterState::Done;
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
            SetFilterState::SpilledDraining(_) | SetFilterState::Done => {}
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
        label: &'static str,
        batch: Option<ColumnBatch>,
        schema: BatchSchema,
        closed: Arc<AtomicBool>,
        dropped: Arc<AtomicBool>,
        _reservation: MemoryReservation,
    }

    impl Drop for SingleBatch {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::SeqCst);
        }
    }

    impl BatchStream for SingleBatch {
        fn describe(&self) -> String {
            self.label.to_string()
        }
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

    fn int_batch(values: Vec<i64>) -> ColumnBatch {
        let len = values.len();
        ColumnBatch {
            columns: vec![TypedColumn::Int64 {
                data: PaddedVec::from_vec(values),
                null: Bitmap::all_set(len),
                missing: Bitmap::all_set(len),
            }],
            names: vec!["x".into()],
            selection: SelectionVector::All,
            len,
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
            label: "LeftBranch",
            batch: Some(int_batch(vec![10, 20, 30])),
            schema: schema.clone(),
            closed: left_closed.clone(),
            dropped: Arc::new(AtomicBool::new(false)),
            _reservation: MemoryReservation::default(),
        });
        let union = BatchUnionOperator::new_lazy(
            left,
            Box::new(move || {
                right_opened_clone.store(true, Ordering::SeqCst);
                Ok(Box::new(SingleBatch {
                    label: "RightBranch",
                    batch: None,
                    schema,
                    closed: Arc::new(AtomicBool::new(false)),
                    dropped: Arc::new(AtomicBool::new(false)),
                    _reservation: MemoryReservation::default(),
                }))
            }),
            SetOpAlignment::ExactNames,
            MemoryTracker::new(None),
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

    #[test]
    fn union_drops_exhausted_branches_before_opening_right_and_preserves_plan() {
        let schema = BatchSchema {
            names: vec!["x".into()],
            types: vec![ColumnType::Int64],
        };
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
        let tracker_in_factory = tracker.clone();
        let right_schema = schema.clone();

        let mut union = BatchUnionOperator::new_lazy(
            Box::new(SingleBatch {
                label: "LeftSort",
                batch: Some(int_batch(vec![1])),
                schema,
                closed: left_closed,
                dropped: left_dropped.clone(),
                _reservation: left_res,
            }),
            Box::new(move || {
                assert!(lc.load(Ordering::SeqCst), "left must close before opening right");
                assert!(ld.load(Ordering::SeqCst), "left must drop before opening right");
                assert_eq!(
                    tracker_in_factory.used(),
                    0,
                    "left reservation must be released before opening right"
                );
                let mut right_res = MemoryReservation::new(tracker_in_factory);
                right_res.add(768).unwrap();
                Ok(Box::new(SingleBatch {
                    label: "RightSort",
                    batch: Some(int_batch(vec![2])),
                    schema: right_schema,
                    closed: rc,
                    dropped: rd,
                    _reservation: right_res,
                }))
            }),
            SetOpAlignment::ExactNames,
            tracker.clone(),
        );

        assert_eq!(union.next_batch().unwrap().unwrap().len, 1);
        assert!(!left_dropped.load(Ordering::SeqCst));
        assert_eq!(tracker.used(), 512);

        // Exhausting left drops it before opening right, so 768 fits inside the 1024 budget.
        assert_eq!(union.next_batch().unwrap().unwrap().len, 1);
        assert_eq!(tracker.used(), 768);
        assert!(!right_dropped.load(Ordering::SeqCst));

        // Exhausting right drops it immediately and keeps both captured plans visible.
        assert!(union.next_batch().unwrap().is_none());
        assert!(right_closed.load(Ordering::SeqCst));
        assert!(right_dropped.load(Ordering::SeqCst));
        assert_eq!(tracker.used(), 0);
        assert!(union.next_batch().unwrap().is_none());

        let rendered = crate::execution::plan_trace::render(PlanChild::Batch(&union)).join("\n");
        assert!(rendered.contains("LeftSort"), "{rendered}");
        assert!(rendered.contains("RightSort"), "{rendered}");
    }
}
