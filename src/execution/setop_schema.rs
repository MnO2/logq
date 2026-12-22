//! Shared runtime schema-tracking, order-independent homogeneity probing, and positional
//! alignment helpers for row, batch, and spilled set operations (`UNION`, `INTERSECT`, `EXCEPT`).

use crate::common::last_occurrence_indices;
use crate::common::types::{SlotGroupId, Variables};
use crate::execution::batch::{BatchStream, ColumnBatch};
use crate::execution::memory::{MemoryReservation, MemoryTracker, estimate_batch, estimate_record};
use crate::execution::sort_spill::SpillRow;
use crate::execution::spill::{
    MIN_HASH_SPILL_BUDGET, SpillAdmission, SpillBlockReader, SpillBlockWriter, decode_batch, encode_batch_rows,
    spill_io_error, spill_row_threshold, try_admit_spillable,
};
use crate::execution::stream::{Record, RecordStream};
use crate::execution::types::{StreamError, StreamResult};
use std::collections::VecDeque;

/// Default in-memory buffer cap for [`UniformProbe`] when `--max-memory` is unset (or larger),
/// preventing unbounded RSS growth on large uniform dynamic streams with differing column names
/// while keeping small queries completely in memory.
pub(crate) const DEFAULT_PROBE_SPILL_BYTES: usize = 2 * 1024 * 1024;

/// Tracks whether a stream's emitted rows/batches share one uniform ordered column-name list
/// (and out-of-band [`SlotGroupId`] on row streams), so `SetOpAlignment::DynamicPositional` can
/// align matching-arity schemas positionally without distorting heterogeneous PartiQL records.
#[derive(Default)]
pub(crate) enum UniformSchemaTracker {
    #[default]
    Unseen,
    Uniform(Vec<String>, Option<SlotGroupId>),
    Heterogeneous,
}

impl UniformSchemaTracker {
    fn observe_iter<'a, I>(&mut self, keys: I, len: usize, slot_group: Option<SlotGroupId>) -> bool
    where
        I: Iterator<Item = &'a str>,
    {
        match self {
            Self::Unseen => {
                *self = Self::Uniform(keys.map(str::to_owned).collect(), slot_group);
                true
            }
            Self::Uniform(expected, expected_group) => {
                if *expected_group == slot_group
                    && expected.len() == len
                    && expected.iter().map(String::as_str).eq(keys)
                {
                    true
                } else {
                    *self = Self::Heterogeneous;
                    false
                }
            }
            Self::Heterogeneous => false,
        }
    }

    pub(crate) fn observe_names(&mut self, names: &[String]) -> bool {
        self.observe_iter(names.iter().map(String::as_str), names.len(), None)
    }

    pub(crate) fn observe_record(&mut self, record: &Record) -> bool {
        let vars = record.to_variables();
        self.observe_iter(vars.keys().map(String::as_str), vars.len(), record.slot_group())
    }

    pub(crate) fn uniform_with_group(&self) -> Option<(&[String], Option<SlotGroupId>)> {
        match self {
            Self::Uniform(names, group) => Some((names, *group)),
            Self::Unseen | Self::Heterogeneous => None,
        }
    }

    /// Resolve the `UNION` alignment target names (and optional [`SlotGroupId`]) after the left
    /// branch has completely finished:
    /// - Statically guaranteed uniform left: use `static_left_targets` (even when `left` is empty,
    ///   e.g. `WHERE false`) or the observed uniform left schema.
    /// - Dynamic left: use observed uniform schema if `left` was non-empty and uniform, fall back
    ///   to `static_left_targets` only when `left` was empty (`Unseen`), and return `None` whenever
    ///   `left` emitted heterogeneous schemas.
    pub(crate) fn resolve_union_targets(
        &self,
        left_uniform: bool,
        static_left_targets: Option<&[String]>,
        static_left_slot_group: Option<SlotGroupId>,
    ) -> Option<(Vec<String>, Option<SlotGroupId>)> {
        if left_uniform {
            static_left_targets
                .map(|names| (names.to_vec(), static_left_slot_group))
                .or_else(|| self.uniform_with_group().map(|(names, g)| (names.to_vec(), g)))
        } else {
            match self {
                Self::Uniform(names, group) => Some((names.clone(), *group)),
                Self::Unseen => static_left_targets.map(|names| (names.to_vec(), static_left_slot_group)),
                Self::Heterogeneous => None,
            }
        }
    }
}

pub(crate) fn record_keys_eq(record: &Record, names: &[String]) -> bool {
    let vars = record.to_variables();
    vars.len() == names.len() && vars.keys().eq(names.iter())
}

pub(crate) fn record_schema_eq(record: &Record, names: &[String], slot_group: Option<SlotGroupId>) -> bool {
    record.slot_group() == slot_group && record_keys_eq(record, names)
}

/// Rename a `Record`'s fields positionally to `target_names` (and adopt `target_slot_group`) when
/// field counts match; records of differing arity pass through unchanged to preserve heterogeneous
/// PartiQL semantics.
pub(crate) fn align_record_positional(
    record: Record,
    target_names: &[String],
    target_slot_group: Option<SlotGroupId>,
) -> Record {
    if record.to_variables().len() != target_names.len() {
        return record;
    }
    if record_keys_eq(&record, target_names) {
        return record.with_slot_group(target_slot_group);
    }
    let (vars, _) = record.into_parts();
    let mut out = Variables::with_capacity(target_names.len());
    for (target, (_, value)) in target_names.iter().zip(vars) {
        out.insert(target.clone(), value);
    }
    Record::new_with_variables(out).with_slot_group(target_slot_group)
}

/// Rename a `ColumnBatch`'s columns positionally to `target_names` when column counts match,
/// deduplicating kept columns at their last occurrence if `target_names` contains duplicate
/// logical names.
pub(crate) fn align_batch_positional(mut batch: ColumnBatch, target_names: &[String]) -> ColumnBatch {
    if batch.names.len() != target_names.len() || batch.names.as_slice() == target_names {
        return batch;
    }
    let kept = last_occurrence_indices(target_names, String::as_str);
    if kept.len() == target_names.len() {
        batch.names = target_names.to_vec();
        return batch;
    }
    let mut old_cols: Vec<_> = batch.columns.into_iter().map(Some).collect();
    let mut new_cols = Vec::with_capacity(kept.len());
    let mut new_names = Vec::with_capacity(kept.len());
    for idx in kept {
        new_cols.push(old_cols[idx].take().expect("distinct kept column index"));
        new_names.push(target_names[idx].clone());
    }
    batch.columns = new_cols;
    batch.names = new_names;
    batch
}

/// Shared schema matching for batch in-memory `RightRowBag` and spilled `SpilledRightRowBag`.
/// Exact column-name match always takes precedence; positional fallback runs only when enabled by
/// `SetOpAlignment::DynamicPositional` after confirming the stream is globally uniform and the
/// right branch had a single uniform schema of matching arity.
pub(crate) fn match_right_schema_id(
    right_schemas: &[Vec<String>],
    left_names: &[String],
    allow_positional: bool,
) -> Option<u32> {
    if let Some(id) = right_schemas.iter().position(|s| s.as_slice() == left_names) {
        return Some(id as u32);
    }
    if allow_positional && right_schemas.len() == 1 && right_schemas[0].len() == left_names.len() {
        return Some(0);
    }
    None
}

fn probe_flush_bytes(memory: &MemoryTracker) -> usize {
    memory
        .limit()
        .map_or(64 * 1024, |limit| (limit / 4).clamp(4096, 64 * 1024))
}

fn probe_can_spill(memory: &MemoryTracker, spill_hook: Option<usize>) -> bool {
    spill_hook.is_some() || memory.limit().is_none_or(|limit| limit >= MIN_HASH_SPILL_BUDGET)
}

/// Strategy trait adapting [`UniformProbe`] to both row [`Record`] streams and columnar
/// [`ColumnBatch`] streams while sharing one buffering / spill / early-exit / drain state machine.
pub(crate) trait ProbeChunk: Sized {
    type Stream<'s>: ?Sized;
    type Schema;
    type Target<'a>: Copy;

    fn next_active(stream: &mut Self::Stream<'_>) -> StreamResult<Option<Self>>;
    fn matches_target(&self, target: Self::Target<'_>) -> bool;
    fn arity(&self) -> usize;
    fn target_arity(target: Self::Target<'_>) -> usize;
    fn extract_schema(&self) -> Self::Schema;
    fn matches_schema(&self, schema: &Self::Schema) -> bool;
    fn estimate_bytes(&self) -> usize;
    fn active_rows(&self) -> usize;
    fn encode_spill(&self, out: &mut Vec<u8>);
    fn decode_spill(reader: &mut SpillBlockReader, schema: &Self::Schema) -> StreamResult<Self>;
}

impl ProbeChunk for Record {
    type Stream<'s> = dyn RecordStream + 's;
    type Schema = (Vec<String>, Option<SlotGroupId>);
    type Target<'a> = (&'a [String], Option<SlotGroupId>);

    fn next_active(stream: &mut Self::Stream<'_>) -> StreamResult<Option<Self>> {
        stream.next()
    }

    fn matches_target(&self, target: Self::Target<'_>) -> bool {
        record_schema_eq(self, target.0, target.1)
    }

    fn arity(&self) -> usize {
        self.to_variables().len()
    }

    fn target_arity(target: Self::Target<'_>) -> usize {
        target.0.len()
    }

    fn extract_schema(&self) -> Self::Schema {
        (self.to_variables().keys().cloned().collect(), self.slot_group())
    }

    fn matches_schema(&self, schema: &Self::Schema) -> bool {
        record_schema_eq(self, &schema.0, schema.1)
    }

    fn estimate_bytes(&self) -> usize {
        estimate_record(self).saturating_add(std::mem::size_of::<Record>())
    }

    fn active_rows(&self) -> usize {
        1
    }

    fn encode_spill(&self, out: &mut Vec<u8>) {
        self.encode(out);
    }

    fn decode_spill(reader: &mut SpillBlockReader, _schema: &Self::Schema) -> StreamResult<Self> {
        Record::decode(reader).map_err(spill_io_error)
    }
}

impl ProbeChunk for ColumnBatch {
    type Stream<'s> = dyn BatchStream + 's;
    type Schema = Vec<String>;
    type Target<'a> = &'a [String];

    fn next_active(stream: &mut Self::Stream<'_>) -> StreamResult<Option<Self>> {
        while let Some(batch) = stream.next_batch()? {
            if batch.selection.any_active(batch.len) {
                return Ok(Some(batch));
            }
        }
        Ok(None)
    }

    fn matches_target(&self, target: Self::Target<'_>) -> bool {
        self.names.as_slice() == target
    }

    fn arity(&self) -> usize {
        self.names.len()
    }

    fn target_arity(target: Self::Target<'_>) -> usize {
        target.len()
    }

    fn extract_schema(&self) -> Self::Schema {
        self.names.clone()
    }

    fn matches_schema(&self, schema: &Self::Schema) -> bool {
        self.names == *schema
    }

    fn estimate_bytes(&self) -> usize {
        estimate_batch(self)
    }

    fn active_rows(&self) -> usize {
        self.selection.count_active(self.len)
    }

    fn encode_spill(&self, out: &mut Vec<u8>) {
        encode_batch_rows(self, None, out);
    }

    fn decode_spill(reader: &mut SpillBlockReader, schema: &Self::Schema) -> StreamResult<Self> {
        decode_batch(reader, schema.clone()).map_err(spill_io_error)
    }
}

/// Terminal outcome of [`UniformProbe::probe_from_first`] after buffering a prefix of chunks
/// matching `first_schema`. Only a genuinely disagreeing schema (`Heterogeneous`) disables
/// positional alignment; a late runtime error preserves alignment on the verified uniform prefix
/// and surfaces only if the consumer pulls past that prefix.
enum ProbeOutcome<C> {
    UniformEof,
    UniformError(StreamError),
    Heterogeneous(C),
}

impl<C> ProbeOutcome<C> {
    #[inline]
    fn allow_positional(&self) -> bool {
        matches!(self, Self::UniformEof | Self::UniformError(_))
    }
}

pub(crate) struct UniformDrain<C: ProbeChunk> {
    in_memory: VecDeque<(C, usize)>,
    spilled: Option<SpillBlockReader>,
    first_schema: C::Schema,
    outcome: ProbeOutcome<C>,
    reservation: MemoryReservation,
}

/// Shared order-independent homogeneity verifier for dynamic streams in
/// `SetOpAlignment::DynamicPositional` (used by `UnionStream`, `IntersectStream`, `ExceptStream`,
/// `BatchUnionOperator`, in-memory `BatchSetFilterOperator`, and spilled `run_spilled`).
///
/// Streams with zero buffering whenever the first chunk already matches `target` literally or has
/// a different arity. Only when the first chunk has matching arity with a different schema does it
/// buffer — spilling automatically once either the shared [`MemoryTracker`] budget or
/// [`DEFAULT_PROBE_SPILL_BYTES`] is reached — until a disagreeing schema proves heterogeneity
/// (immediate early exit, `allow_positional = false`) or EOF proves global uniformity
/// (`allow_positional = true`).
#[derive(Default)]
pub(crate) enum UniformProbe<C: ProbeChunk> {
    #[default]
    Init,
    StreamingExact,
    Draining(Box<UniformDrain<C>>),
    Done,
}

pub(crate) type RowUniformProbe = UniformProbe<Record>;
pub(crate) type BatchUniformProbe = UniformProbe<ColumnBatch>;

struct ProbeBuffer<C: ProbeChunk> {
    in_memory: VecDeque<(C, usize)>,
    writer: Option<SpillBlockWriter>,
    reservation: MemoryReservation,
    buffered_rows: usize,
    buffered_bytes: usize,
    spill_hook: Option<usize>,
    can_spill: bool,
    flush_bytes: usize,
    default_spill_bytes: usize,
}

impl<C: ProbeChunk> ProbeBuffer<C> {
    fn new(memory: &MemoryTracker, default_spill_bytes: usize) -> Self {
        let spill_hook = spill_row_threshold("LOGQ_SPILL_SETOP_ROWS");
        Self {
            in_memory: VecDeque::new(),
            writer: None,
            reservation: MemoryReservation::new(memory.clone()),
            buffered_rows: 0,
            buffered_bytes: 0,
            spill_hook,
            can_spill: probe_can_spill(memory, spill_hook),
            flush_bytes: probe_flush_bytes(memory),
            default_spill_bytes,
        }
    }

    fn push(&mut self, chunk: C) -> StreamResult<()> {
        let active = chunk.active_rows();
        if let Some(w) = self.writer.as_mut() {
            chunk.encode_spill(w.buf());
            w.maybe_flush()?;
            self.buffered_rows += active;
            return Ok(());
        }
        let bytes = chunk.estimate_bytes();
        if self.should_spill(bytes)? {
            self.spill_to_disk(chunk)?;
        } else {
            self.buffered_bytes = self.buffered_bytes.saturating_add(bytes);
            self.in_memory.push_back((chunk, bytes));
        }
        self.buffered_rows += active;
        Ok(())
    }

    fn should_spill(&mut self, bytes: usize) -> StreamResult<bool> {
        if self.can_spill && self.buffered_bytes.saturating_add(bytes) > self.default_spill_bytes {
            return Ok(true);
        }
        Ok(matches!(
            try_admit_spillable(
                &mut self.reservation,
                bytes,
                self.buffered_rows,
                self.spill_hook,
                self.can_spill,
                None,
            )?,
            SpillAdmission::Spill
        ))
    }

    fn spill_to_disk(&mut self, next_chunk: C) -> StreamResult<()> {
        let mut w = SpillBlockWriter::create(self.reservation.tracker_ref(), self.flush_bytes)?;
        for (old, _) in self.in_memory.drain(..) {
            old.encode_spill(w.buf());
            w.maybe_flush()?;
        }
        self.reservation.resize(0)?;
        self.buffered_bytes = 0;
        next_chunk.encode_spill(w.buf());
        w.maybe_flush()?;
        self.writer = Some(w);
        Ok(())
    }

    fn into_drain(self, first_schema: C::Schema, outcome: ProbeOutcome<C>) -> StreamResult<UniformDrain<C>> {
        let spilled = match self.writer {
            Some(w) => w.finish()?.map(SpillBlockReader::open),
            None => None,
        };
        Ok(UniformDrain {
            in_memory: self.in_memory,
            spilled,
            first_schema,
            outcome,
            reservation: self.reservation,
        })
    }
}

impl<C: ProbeChunk> UniformProbe<C> {
    pub(crate) fn next(
        &mut self,
        child: &mut C::Stream<'_>,
        target: C::Target<'_>,
        memory: &MemoryTracker,
    ) -> StreamResult<Option<(C, bool)>> {
        self.next_with_cap(child, target, memory, DEFAULT_PROBE_SPILL_BYTES)
    }

    fn next_with_cap(
        &mut self,
        child: &mut C::Stream<'_>,
        target: C::Target<'_>,
        memory: &MemoryTracker,
        default_spill_bytes: usize,
    ) -> StreamResult<Option<(C, bool)>> {
        loop {
            match self {
                Self::Done => return Ok(None),
                Self::StreamingExact => return Ok(C::next_active(child)?.map(|chunk| (chunk, false))),
                Self::Init => {
                    let Some(first) = C::next_active(child)? else {
                        *self = Self::Done;
                        return Ok(None);
                    };
                    if first.matches_target(target) || first.arity() != C::target_arity(target) {
                        // Exact schema match needs no positional rewrite, and any later differing
                        // schema proves heterogeneity; mismatched arity permanently rules out
                        // matching-arity uniformity. Either way, stream directly with exact names.
                        *self = Self::StreamingExact;
                        return Ok(Some((first, false)));
                    }
                    let drain = Self::probe_from_first(first, child, memory, default_spill_bytes)?;
                    *self = Self::Draining(Box::new(drain));
                }
                Self::Draining(_) => {
                    if let Some(item) = self.drain_next()? {
                        return Ok(Some(item));
                    }
                }
            }
        }
    }

    fn probe_from_first(
        first: C,
        child: &mut C::Stream<'_>,
        memory: &MemoryTracker,
        default_spill_bytes: usize,
    ) -> StreamResult<UniformDrain<C>> {
        let first_schema = first.extract_schema();
        let mut buffer = ProbeBuffer::new(memory, default_spill_bytes);
        buffer.push(first)?;

        let outcome = loop {
            match C::next_active(child) {
                Ok(Some(chunk)) if chunk.matches_schema(&first_schema) => buffer.push(chunk)?,
                Ok(Some(diff)) => break ProbeOutcome::Heterogeneous(diff),
                Ok(None) => break ProbeOutcome::UniformEof,
                Err(StreamError::MemoryBudgetExceeded) => return Err(StreamError::MemoryBudgetExceeded),
                Err(err) => break ProbeOutcome::UniformError(err),
            }
        };
        buffer.into_drain(first_schema, outcome)
    }

    /// Emit the next buffered/spilled chunk from `Self::Draining`, transitioning to
    /// `StreamingExact` or `Done` (dropping the drain and its reservation) once exhausted.
    fn drain_next(&mut self) -> StreamResult<Option<(C, bool)>> {
        let Self::Draining(drain) = self else {
            unreachable!("drain_next called outside Draining state");
        };
        let allow_positional = drain.outcome.allow_positional();
        if let Some((chunk, bytes)) = drain.in_memory.pop_front() {
            let _ = drain
                .reservation
                .resize(drain.reservation.bytes().saturating_sub(bytes));
            return Ok(Some((chunk, allow_positional)));
        }
        if let Some(reader) = drain.spilled.as_mut() {
            if !reader.is_exhausted() {
                let chunk = C::decode_spill(reader, &drain.first_schema)?;
                return Ok(Some((chunk, allow_positional)));
            }
            drain.spilled = None;
        }
        let Self::Draining(drain) = std::mem::replace(self, Self::Done) else {
            unreachable!();
        };
        match drain.outcome {
            ProbeOutcome::Heterogeneous(diff) => {
                *self = Self::StreamingExact;
                Ok(Some((diff, false)))
            }
            ProbeOutcome::UniformError(err) => Err(err),
            ProbeOutcome::UniformEof => Ok(None),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::types::Value;
    use crate::execution::batch::{BatchSchema, ColumnType, TypedColumn};
    use crate::simd::bitmap::Bitmap;
    use crate::simd::padded_vec::PaddedVec;
    use crate::simd::selection::SelectionVector;

    struct VecRecordStream(VecDeque<Record>);

    impl RecordStream for VecRecordStream {
        fn next(&mut self) -> StreamResult<Option<Record>> {
            Ok(self.0.pop_front())
        }
        fn close(&self) {}
    }

    struct VecBatchStream {
        batches: VecDeque<ColumnBatch>,
        schema: BatchSchema,
    }

    impl BatchStream for VecBatchStream {
        fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
            Ok(self.batches.pop_front())
        }
        fn schema(&self) -> &BatchSchema {
            &self.schema
        }
        fn close(&self) {}
    }

    fn make_record(pairs: &[(&str, i64)]) -> Record {
        let mut vars = Variables::default();
        for &(k, v) in pairs {
            vars.insert(k.to_string(), Value::Int(v));
        }
        Record::new_with_variables(vars)
    }

    fn make_int_batch(name: &str, values: &[i64]) -> ColumnBatch {
        let len = values.len();
        ColumnBatch {
            columns: vec![TypedColumn::Int64 {
                data: PaddedVec::from_vec(values.to_vec()),
                null: Bitmap::all_set(len),
                missing: Bitmap::all_set(len),
            }],
            names: vec![name.to_string()],
            selection: SelectionVector::All,
            len,
        }
    }

    #[test]
    fn row_uniform_probe_is_order_independent_on_heterogeneous_input() {
        let tracker = MemoryTracker::new(Some(256 * 1024));
        let targets = vec!["a".to_string()];

        for rows in [
            vec![make_record(&[("a", 1)]), make_record(&[("b", 2)])],
            vec![make_record(&[("b", 2)]), make_record(&[("a", 1)])],
        ] {
            let mut stream = VecRecordStream(rows.into());
            let mut probe = RowUniformProbe::Init;
            let mut flags = Vec::new();
            while let Some((_, uniform)) = probe.next(&mut stream, (&targets, None), &tracker).unwrap() {
                flags.push(uniform);
            }
            assert_eq!(flags, vec![false, false]);
            assert_eq!(tracker.used(), 0);
        }
    }

    #[test]
    fn row_uniform_probe_detects_uniform_different_schema_and_spills_cleanly() {
        // Tiny budget above MIN_HASH_SPILL_BUDGET forces spill on many rows.
        let tracker = MemoryTracker::new(Some(MIN_HASH_SPILL_BUDGET));
        let targets = vec!["a".to_string()];
        let rows: Vec<Record> = (0..1500).map(|i| make_record(&[("b", i)])).collect();
        let mut stream = VecRecordStream(rows.into());
        let mut probe = RowUniformProbe::Init;
        let mut seen = 0usize;
        while let Some((rec, uniform)) = probe.next(&mut stream, (&targets, None), &tracker).unwrap() {
            assert!(uniform);
            assert_eq!(rec.to_variables().get("b"), Some(&Value::Int(seen as i64)));
            seen += 1;
        }
        assert_eq!(seen, 1500);
        assert_eq!(tracker.used(), 0);
    }

    #[test]
    fn row_uniform_probe_spills_under_default_cap_without_max_memory() {
        let tracker = MemoryTracker::new(None);
        let targets = vec!["a".to_string()];
        let gid = SlotGroupId::new(7);
        let rows: Vec<Record> = (0..1500)
            .map(|i| make_record(&[("b", i)]).with_slot_group(gid))
            .collect();
        let mut stream = VecRecordStream(rows.into());
        let mut probe = RowUniformProbe::Init;
        let mut seen = 0usize;
        // Small explicit cap exercises the default-cap spill path with no `--max-memory`.
        let first = probe
            .next_with_cap(&mut stream, (&targets, None), &tracker, 8 * 1024)
            .unwrap();
        assert!(matches!(
            &probe,
            UniformProbe::Draining(d) if d.spilled.is_some() && d.in_memory.is_empty()
        ));
        if let Some((rec, uniform)) = first {
            assert!(uniform);
            assert_eq!(rec.slot_group(), gid);
            assert_eq!(rec.to_variables().get("b"), Some(&Value::Int(0)));
            seen += 1;
        }
        while let Some((rec, uniform)) = probe
            .next_with_cap(&mut stream, (&targets, None), &tracker, 8 * 1024)
            .unwrap()
        {
            assert!(uniform);
            assert_eq!(rec.slot_group(), gid);
            assert_eq!(rec.to_variables().get("b"), Some(&Value::Int(seen as i64)));
            seen += 1;
        }
        assert_eq!(seen, 1500);
    }

    #[test]
    fn batch_uniform_probe_handles_heterogeneous_and_uniform_spills() {
        let tracker = MemoryTracker::new(Some(MIN_HASH_SPILL_BUDGET));
        let targets = vec!["a".to_string()];
        let schema = BatchSchema {
            names: vec!["b".into()],
            types: vec![ColumnType::Int64],
        };

        // Heterogeneous: b then a -> both false.
        let mut hetero = VecBatchStream {
            batches: vec![make_int_batch("b", &[1, 2]), make_int_batch("a", &[3])].into(),
            schema: schema.clone(),
        };
        let mut probe = BatchUniformProbe::Init;
        let mut decisions = Vec::new();
        while let Some((batch, uniform)) = probe.next(&mut hetero, &targets, &tracker).unwrap() {
            decisions.push((batch.names, uniform));
        }
        assert_eq!(
            decisions,
            vec![(vec!["b".to_string()], false), (vec!["a".to_string()], false)]
        );
        assert_eq!(tracker.used(), 0);

        // Uniform different name across many batches (spills under MIN_HASH_SPILL_BUDGET).
        let vals: Vec<i64> = (0..2048).collect();
        let mut uniform_stream = VecBatchStream {
            batches: (0..20).map(|_| make_int_batch("b", &vals)).collect(),
            schema,
        };
        let mut probe = BatchUniformProbe::Init;
        let mut total_rows = 0usize;
        while let Some((batch, uniform)) = probe.next(&mut uniform_stream, &targets, &tracker).unwrap() {
            assert!(uniform);
            assert_eq!(batch.names, vec!["b".to_string()]);
            total_rows += batch.len;
        }
        assert_eq!(total_rows, 20 * 2048);
        assert_eq!(tracker.used(), 0);
    }

    #[test]
    fn row_uniform_probe_preserves_alignment_before_late_error_and_stops_on_heterogeneity() {
        struct ScriptedStream(VecDeque<StreamResult<Record>>);
        impl RecordStream for ScriptedStream {
            fn next(&mut self) -> StreamResult<Option<Record>> {
                self.0.pop_front().transpose()
            }
            fn close(&self) {}
        }

        let target = vec!["a".to_string()];
        // Both in-memory (large cap) and forced-spill (cap = 1 byte).
        for cap in [DEFAULT_PROBE_SPILL_BYTES, 1] {
            let tracker = MemoryTracker::new(Some(MIN_HASH_SPILL_BUDGET));
            // 1. Uniform prefix before a late runtime error keeps `allow_positional = true`,
            //    surfaces the error only after the prefix drains, and releases all memory.
            let mut stream = ScriptedStream(
                vec![
                    Ok(make_record(&[("x", 1)])),
                    Ok(make_record(&[("x", 2)])),
                    Err(StreamError::General("late cast error".into())),
                ]
                .into(),
            );
            let mut probe = RowUniformProbe::Init;
            let (r1, u1) = probe
                .next_with_cap(&mut stream, (&target, None), &tracker, cap)
                .unwrap()
                .unwrap();
            let (r2, u2) = probe
                .next_with_cap(&mut stream, (&target, None), &tracker, cap)
                .unwrap()
                .unwrap();
            assert!(
                u1 && u2,
                "uniform prefix before late error must stay aligned (cap={cap})"
            );
            assert_eq!(r1.get_field_value("x"), Some(&Value::Int(1)));
            assert_eq!(r2.get_field_value("x"), Some(&Value::Int(2)));
            let err = probe
                .next_with_cap(&mut stream, (&target, None), &tracker, cap)
                .unwrap_err();
            assert!(err.to_string().contains("late cast error"));
            assert!(
                probe
                    .next_with_cap(&mut stream, (&target, None), &tracker, cap)
                    .unwrap()
                    .is_none()
            );
            assert_eq!(tracker.used(), 0);

            // 2. Disagreeing schema before a late error exits early with `allow_positional = false`
            //    without consuming the later error while the consumer stops after the prefix.
            let mut hetero = ScriptedStream(
                vec![
                    Ok(make_record(&[("x", 1)])),
                    Ok(make_record(&[("y", 2)])),
                    Err(StreamError::General("should not be reached yet".into())),
                ]
                .into(),
            );
            let mut probe = RowUniformProbe::Init;
            let (h1, hu1) = probe
                .next_with_cap(&mut hetero, (&target, None), &tracker, cap)
                .unwrap()
                .unwrap();
            let (h2, hu2) = probe
                .next_with_cap(&mut hetero, (&target, None), &tracker, cap)
                .unwrap()
                .unwrap();
            assert!(!hu1 && !hu2);
            assert_eq!(h1.get_field_value("x"), Some(&Value::Int(1)));
            assert_eq!(h2.get_field_value("y"), Some(&Value::Int(2)));
            assert_eq!(
                hetero.0.len(),
                1,
                "heterogeneous early exit must leave later error unread"
            );
            assert_eq!(tracker.used(), 0);

            // 3. `MemoryBudgetExceeded` propagates immediately without buffering.
            let mut oom =
                ScriptedStream(vec![Ok(make_record(&[("x", 1)])), Err(StreamError::MemoryBudgetExceeded)].into());
            let mut probe = RowUniformProbe::Init;
            assert!(matches!(
                probe.next_with_cap(&mut oom, (&target, None), &tracker, cap),
                Err(StreamError::MemoryBudgetExceeded)
            ));
            assert_eq!(tracker.used(), 0);
        }
    }
}
