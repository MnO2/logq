//! Batch GROUP BY and the mergeable partial aggregation state used by parallel workers.
//!
//! `PartialAggregateState` keeps groups in first-occurrence order; `merge` folds a later
//! chunk's state into an earlier one (`merge_accumulator`: COUNT/SUM/AVG/MIN/MAX/FIRST/LAST).
//! Merging the chunk states in task order equals sequential aggregation for exact addition,
//! family-partitioned extrema, and first/last (`foldAcc_append` in `lean/Logq/Aggregate.lean`).
//!
//! Each group's key hash is computed once, where its first row is grouped, and stored with
//! the group. Table resizes and merges use the stored hash and never read or hash a key
//! again; all states of a process share one seeded hasher, so worker hashes agree.

// Batch aggregation keeps one set of shared accumulator states per group. Keys
// are encoded from columns directly, so dictionary strings and existing groups
// do not require a row map or a cloned Value tuple.
use crate::common::types::{Value, Variables, get_value_by_path_expr_scoped};
use crate::common::unnamed_column;
use crate::execution::batch::{
    BatchSchema, BatchStream, BatchToRowAdapter, ColumnBatch, ColumnScope, ColumnType, TypedColumn, resolve_column_path,
};
use crate::execution::group_key::{
    cell_is_exact, coerce_missing_to_null, compare_encoded_value, decode_value, encode_column, encode_value,
    skip_encoded_value, value_is_exact,
};
use crate::execution::memory::{MemoryReservation, MemoryTracker, estimate_value};
use crate::execution::spill::{MIN_HASH_SPILL_BUDGET, choose_hash_partitions, spill_row_threshold};
use crate::execution::stream::Record;
use crate::execution::types::Ordering;
use crate::execution::types::{
    AccumulatorKind, AccumulatorState, AggregateDef, Expression, ExtractionStrategy, NamedAggregate, StreamError,
    StreamResult,
};
use crate::functions::FunctionRegistry;
use crate::simd::selection::SelectionVector;
use crate::syntax::ast::{PathExpr, PathSegment};
use ordered_float::OrderedFloat;
use std::mem::size_of;
use std::sync::Arc;

mod column_builder;
mod distinct_counts;
mod key_store;
mod merge;
mod spill;
mod state;
mod top_n;
mod ungrouped_spill;

#[cfg(any(feature = "bench-internals", test))]
pub mod probe;
#[cfg(test)]
mod tests;

pub(crate) use column_builder::TypedColumnBuilder;
use key_store::GroupSlot;
#[cfg(test)]
use key_store::mixed_column;
pub(crate) use merge::{PARALLEL_MERGE_MIN_GROUPS, run_parallel};
pub(crate) use spill::{GroupConsumeResult, GroupSpillPartitions, SpilledGroupOutputStream};
pub(crate) use state::PartialAggregateState;
pub(crate) use top_n::TopNPruneSpec;
pub(crate) use ungrouped_spill::UngroupedSpill;

const SPILL_OUTPUT_BATCH_ROWS: usize = 4096;

pub(crate) struct BatchGroupByOperator {
    child: Box<dyn BatchStream>,
    group_keys: Vec<PathExpr>,
    aggregates: Vec<NamedAggregate>,
    variables: Variables,
    registry: Arc<FunctionRegistry>,
    consumed: bool,
    schema: BatchSchema,
    memory: MemoryTracker,
    output_memory: MemoryReservation,
    spilled: Option<SpilledGroupOutputStream>,
    /// When `false` (`GROUP BY`, PartiQL §11.1.1), `MISSING` group keys are coerced to `NULL`.
    /// When `true` (parallel `DISTINCT`), `NULL` and `MISSING` share canonical key tag `4`
    /// while preserving first-occurrence `Value::Missing` via `exact_keys`.
    preserve_missing_keys: bool,
}

impl BatchGroupByOperator {
    pub fn new(
        child: Box<dyn BatchStream>,
        group_keys: Vec<PathExpr>,
        aggregates: Vec<NamedAggregate>,
        variables: Variables,
        registry: Arc<FunctionRegistry>,
    ) -> Self {
        let names = output_names(&group_keys, &aggregates);
        Self {
            child,
            group_keys,
            aggregates,
            variables,
            registry,
            consumed: false,
            schema: BatchSchema {
                types: vec![ColumnType::Mixed; names.len()],
                names,
            },
            memory: MemoryTracker::default(),
            output_memory: MemoryReservation::default(),
            spilled: None,
            preserve_missing_keys: false,
        }
    }

    pub(crate) fn with_memory_tracker(mut self, memory: MemoryTracker) -> Self {
        self.output_memory = MemoryReservation::new(memory.clone());
        self.memory = memory;
        self
    }

    pub(crate) fn with_preserve_missing_keys(mut self, preserve: bool) -> Self {
        self.preserve_missing_keys = preserve;
        self
    }

    pub(crate) fn supports_spill(keys: &[PathExpr], aggregates: &[NamedAggregate]) -> bool {
        !keys.is_empty()
            && aggregates
                .iter()
                .all(|agg| AccumulatorState::supports_spill(&AggregateDef::from_named_aggregate(agg).kind))
    }

    /// Supports parallel worker-local partial aggregation for all eleven verified
    /// mergeable aggregates (`COUNT(*)`, `COUNT`, `SUM`, `AVG`, family-partitioned
    /// `MIN`/`MAX`, `FIRST`, `LAST`, and `COUNT`/`SUM`/`AVG(DISTINCT)`; see `groupAcc_chunks`
    /// in `lean/Logq/GroupMerge.lean`), `PERCENTILE_DISC`, whose states concatenate, and
    /// `APPROX_COUNT_DISTINCT`, whose sketches merge register by register.
    pub(crate) fn supports_parallel(keys: &[PathExpr], aggregates: &[NamedAggregate]) -> bool {
        keys.iter().all(|path| simple_name(path).is_some())
            && aggregates.iter().all(|aggregate| {
                let def = AggregateDef::from_named_aggregate(aggregate);
                matches!(
                    def.kind,
                    AccumulatorKind::Count
                        | AccumulatorKind::CountStar
                        | AccumulatorKind::Sum
                        | AccumulatorKind::Avg
                        | AccumulatorKind::Min
                        | AccumulatorKind::Max
                        | AccumulatorKind::First
                        | AccumulatorKind::Last
                        | AccumulatorKind::CountDistinct
                        | AccumulatorKind::SumDistinct
                        | AccumulatorKind::AvgDistinct
                        // Worker states hold their chunk's values in input order and merge by
                        // concatenation in task order: the sequential list.
                        | AccumulatorKind::PercentileDisc { .. }
                        // HyperLogLog sketches hash with a fixed key and merge register by
                        // register (maximum): the registers of one sketch over every value.
                        | AccumulatorKind::ApproxCountDistinct
                ) && match &def.extraction {
                    ExtractionStrategy::None => true,
                    ExtractionStrategy::Expression(Expression::Variable(path)) => simple_name(path).is_some(),
                    ExtractionStrategy::ColumnLookup(name) => !name.contains(['.', '[']),
                    _ => false,
                }
            })
    }

    pub(crate) fn consume_partial(mut self) -> StreamResult<PartialAggregateState> {
        match self.consume_state_with_spill(None, None, false)?.0 {
            GroupConsumeResult::InMemory(state) => Ok(*state),
            GroupConsumeResult::Spilled(_) | GroupConsumeResult::UngroupedBatch(_) => {
                unreachable!("spill disabled when spill_cfg is None")
            }
        }
    }

    /// Consume input into either an in-memory [`PartialAggregateState`] or LZ4-compressed
    /// hash-partitioned spill segments when the budget (or soft `flush_bytes_limit` / test
    /// hook) is exceeded.
    pub(crate) fn consume_partial_or_spill(
        mut self,
        spill_cfg: Option<(usize, usize)>,
        soft_flush_bytes: Option<usize>,
    ) -> StreamResult<GroupConsumeResult> {
        self.consume_state_with_spill(spill_cfg, soft_flush_bytes, false)
            .map(|(r, _)| r)
    }

    /// Like [`Self::consume_partial_or_spill`], but when the child stream fails after yielding one
    /// or more batches (used by parallel `SELECT DISTINCT`), returns the accumulated valid prefix
    /// alongside the error so rows strictly preceding the failing line are still emitted.
    pub(crate) fn consume_partial_or_spill_preserving_prefix(
        mut self,
        spill_cfg: Option<(usize, usize)>,
        soft_flush_bytes: Option<usize>,
    ) -> Result<GroupConsumeResult, (Option<GroupConsumeResult>, StreamError)> {
        match self.consume_state_with_spill(spill_cfg, soft_flush_bytes, true) {
            Ok((res, None)) => Ok(res),
            Ok((res, Some(err))) => Err((Some(res), err)),
            Err(err) => Err((None, err)),
        }
    }

    fn group_spill_hook_rows(&self) -> Option<usize> {
        if self.aggregates.is_empty() {
            spill_row_threshold("LOGQ_SPILL_GROUP_ROWS").or_else(|| spill_row_threshold("LOGQ_SPILL_DISTINCT_ROWS"))
        } else {
            spill_row_threshold("LOGQ_SPILL_GROUP_ROWS")
        }
    }

    fn consume_state_with_spill(
        &mut self,
        spill_cfg: Option<(usize, usize)>,
        soft_flush_bytes: Option<usize>,
        preserve_prefix_on_error: bool,
    ) -> StreamResult<(GroupConsumeResult, Option<StreamError>)> {
        let defs: Vec<_> = self.aggregates.iter().map(AggregateDef::from_named_aggregate).collect();
        let spill_hook_rows = self.group_spill_hook_rows();
        let spill_budget_ok =
            spill_hook_rows.is_some() || self.memory.limit().is_some_and(|limit| limit >= MIN_HASH_SPILL_BUDGET);
        let can_spill = spill_cfg.is_some()
            && !self.group_keys.is_empty()
            && defs.iter().all(|def| AccumulatorState::supports_spill(&def.kind))
            && spill_budget_ok;
        let can_spill_single_group = can_spill && ungrouped_spill::UngroupedSpill::applicable(&defs);
        let can_spill_ungrouped = spill_cfg.is_some()
            && self.group_keys.is_empty()
            && ungrouped_spill::UngroupedSpill::applicable(&defs)
            && spill_budget_ok;

        let mut state = PartialAggregateState::new(
            self.schema.names.clone(),
            &defs,
            self.group_keys.is_empty(),
            self.memory.clone(),
        )?;
        let mut spill: Option<GroupSpillPartitions> = None;
        let mut ungrouped_spill: Option<ungrouped_spill::UngroupedSpill> = None;
        let mut ungrouped_rows_seen: usize = 0;
        let mut key_bytes = Vec::new();
        let mut dict_groups = Vec::new();
        let mut row_vars = Variables::new();
        let child_scopes = self.child.scopes().to_vec();
        let mut deferred_error: Option<StreamError> = None;
        loop {
            let batch = match self.child.next_batch() {
                Ok(Some(batch)) => batch,
                Ok(None) => break,
                Err(err) if preserve_prefix_on_error => {
                    deferred_error = Some(err);
                    break;
                }
                Err(err) => return Err(err),
            };
            let sources: Vec<_> = defs
                .iter()
                .map(|def| resolve_extraction(&def.extraction, &batch, &child_scopes, &self.variables))
                .collect();
            let keys: Vec<_> = self
                .group_keys
                .iter()
                .map(|path| resolve_key(path, &batch, &child_scopes, &self.variables))
                .collect();
            if keys.is_empty() && !can_spill_ungrouped && sources.iter().all(InputSource::is_direct) {
                accumulate_ungrouped(
                    &mut state.accumulators[..state.stride],
                    &sources,
                    &batch,
                    &mut state.reservation,
                )
                .map_err(|error| first_rejected(error, &defs, &sources, &batch))?;
                continue;
            }
            let needs_row = sources.iter().any(|source| !source.is_direct())
                || keys.iter().any(|source| matches!(source, KeySource::Path(_)));
            if !can_spill
                && !needs_row
                && keys.len() == 1
                && try_consume_single_key_fast_batch(&mut state, &keys[0], &sources, &defs, &batch, &mut dict_groups)?
            {
                continue;
            }
            let selected = batch.selection.to_bitmap(batch.len);
            for row in 0..batch.len {
                if !selected.is_set(row) {
                    continue;
                }
                if needs_row {
                    fill_row(&batch, row, &mut row_vars);
                }
                if keys.is_empty() {
                    ungrouped_rows_seen += 1;
                }
                key_bytes.clear();
                for source in &keys {
                    encode_key(source, &batch, row, &row_vars, &self.variables, &mut key_bytes);
                }
                let group_index = if keys.is_empty() {
                    0
                } else {
                    let hash = state.hash_key(&key_bytes);
                    if can_spill && state.len() > 0 {
                        let hook_hit = spill_hook_rows.is_some_and(|n| state.len() >= n);
                        let soft_hit = soft_flush_bytes.is_some_and(|limit| state.reservation.bytes() >= limit);
                        if (hook_hit || soft_hit) && !state.contains_key(hash, &key_bytes) {
                            let (num_parts, flush_bytes) = spill_cfg.unwrap();
                            let sp = match spill.as_mut() {
                                Some(sp) => sp,
                                None => {
                                    spill.insert(GroupSpillPartitions::new(&self.memory, num_parts, flush_bytes, 0)?)
                                }
                            };
                            sp.flush_state(&mut state)?;
                        }
                    }
                    let coerce_missing = !self.preserve_missing_keys;
                    let make_exact = || {
                        let exact = keys.iter().all(|source| {
                            key_is_exact(source, &batch, row, &row_vars, &self.variables, coerce_missing)
                        });
                        (!exact).then(|| {
                            keys.iter()
                                .map(|source| {
                                    let val = key_value(source, &batch, row, &row_vars, &self.variables);
                                    if coerce_missing {
                                        coerce_missing_to_null(val)
                                    } else {
                                        val
                                    }
                                })
                                .collect()
                        })
                    };
                    match state.find_or_insert(hash, &key_bytes, &defs, make_exact) {
                        Ok(idx) => idx,
                        Err(StreamError::MemoryBudgetExceeded) if can_spill && state.len() > 0 => {
                            let (num_parts, flush_bytes) = spill_cfg.unwrap();
                            let sp = match spill.as_mut() {
                                Some(sp) => sp,
                                None => {
                                    spill.insert(GroupSpillPartitions::new(&self.memory, num_parts, flush_bytes, 0)?)
                                }
                            };
                            sp.flush_state(&mut state)?;
                            state.find_or_insert(hash, &key_bytes, &defs, make_exact)?
                        }
                        Err(error) => return Err(error),
                    }
                };
                let stride = state.stride;
                let group_count = state.len();
                let mut need_post_row_flush = false;
                let mut need_ungrouped_spill = false;
                let accumulators = &mut state.accumulators[group_index * stride..(group_index + 1) * stride];
                for (slot, (accumulator, source)) in accumulators.iter_mut().zip(&sources).enumerate() {
                    let failed = |error: StreamError| defs[slot].failed(error);
                    if let Some(us) = ungrouped_spill.as_mut() {
                        if us.is_spilled_slot(slot) {
                            match source {
                                InputSource::None => {}
                                InputSource::Column(index) => {
                                    us.push_column(slot, &batch.columns[*index], row).map_err(failed)?
                                }
                                InputSource::Value(value) => us.push_value(slot, value).map_err(failed)?,
                                InputSource::Expression(expression) => {
                                    let v = expression.expression_value_impl(
                                        &row_vars,
                                        Some(&self.variables),
                                        &self.registry,
                                    )?;
                                    us.push_value(slot, &v).map_err(failed)?;
                                }
                                InputSource::RecordCapture => {}
                            }
                            continue;
                        }
                    }
                    let previous = if state.reservation.is_enabled() {
                        estimate_accumulator(accumulator)
                    } else {
                        0
                    };
                    match source {
                        InputSource::None => accumulator.accumulate_row()?,
                        InputSource::Column(index) => {
                            accumulate_column(accumulator, &batch.columns[*index], row).map_err(failed)?
                        }
                        InputSource::Value(value) => {
                            accumulator.accumulate(value).map_err(|error| failed(error.into()))?
                        }
                        InputSource::Expression(expression) => {
                            let value =
                                expression.expression_value_impl(&row_vars, Some(&self.variables), &self.registry)?;
                            accumulator.accumulate(&value).map_err(|error| failed(error.into()))?
                        }
                        InputSource::RecordCapture => {
                            let mut captured = Variables::default();
                            for (k, v) in row_vars.iter() {
                                if !matches!(v, Value::Missing) {
                                    captured.insert(k.clone(), v.clone());
                                }
                            }
                            accumulator.accumulate(&Value::Object(Box::new(captured)))?
                        }
                    }
                    match update_charge(&mut state.reservation, accumulator, previous) {
                        Ok(()) => {}
                        Err(StreamError::MemoryBudgetExceeded)
                            if can_spill && (group_count > 1 || can_spill_single_group) =>
                        {
                            need_post_row_flush = true;
                        }
                        Err(StreamError::MemoryBudgetExceeded) if can_spill_ungrouped && ungrouped_spill.is_none() => {
                            need_ungrouped_spill = true;
                        }
                        Err(error) => return Err(error),
                    }
                }
                if can_spill_ungrouped
                    && ungrouped_spill.is_none()
                    && (need_ungrouped_spill
                        || spill_hook_rows.is_some_and(|n| ungrouped_rows_seen >= n)
                        || soft_flush_bytes.is_some_and(|limit| state.reservation.bytes() >= limit))
                {
                    let us = ungrouped_spill::UngroupedSpill::from_accumulators(
                        &mut state.accumulators[..stride],
                        self.memory.clone(),
                    )?;
                    let remaining_bytes: usize = state.accumulators[..stride].iter().map(estimate_accumulator).sum();
                    state.reservation.resize(remaining_bytes)?;
                    ungrouped_spill = Some(us);
                }
                if need_post_row_flush
                    || (can_spill
                        && (state.len() > 1 || (can_spill_single_group && state.len() >= 1))
                        && soft_flush_bytes.is_some_and(|limit| state.reservation.bytes() >= limit))
                {
                    let (num_parts, flush_bytes) = spill_cfg.unwrap();
                    let sp = match spill.as_mut() {
                        Some(sp) => sp,
                        None => spill.insert(GroupSpillPartitions::new(&self.memory, num_parts, flush_bytes, 0)?),
                    };
                    sp.flush_state(&mut state)?;
                }
            }
        }
        if let Some(us) = ungrouped_spill {
            let stride = state.stride;
            let names = state.names.clone();
            let batch = us.finish(&mut state.accumulators[..stride], names)?;
            drop(state);
            Ok((GroupConsumeResult::UngroupedBatch(batch), deferred_error))
        } else if let Some(mut sp) = spill {
            if state.len() > 0 {
                sp.flush_state(&mut state)?;
            }
            drop(state);
            Ok((GroupConsumeResult::Spilled(sp.finish()?), deferred_error))
        } else {
            state.reservation.flush_headroom();
            Ok((GroupConsumeResult::InMemory(Box::new(state)), deferred_error))
        }
    }
}

impl BatchStream for BatchGroupByOperator {
    fn plan_children(&self) -> Vec<crate::execution::plan_trace::PlanChild<'_>> {
        vec![crate::execution::plan_trace::PlanChild::Batch(self.child.as_ref())]
    }

    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        if let Some(spilled) = self.spilled.as_mut() {
            return spilled.next_batch();
        }
        if self.consumed {
            self.output_memory.resize(0)?;
            return Ok(None);
        }
        self.consumed = true;
        let spill_cfg = Some(choose_hash_partitions(self.memory.limit()));
        let soft_flush = self
            .memory
            .limit()
            .filter(|&b| b >= MIN_HASH_SPILL_BUDGET)
            .map(|b| (b / 3).max(16 * 1024));
        let consumed = match self.consume_state_with_spill(spill_cfg, soft_flush, false) {
            Ok((res, _)) => res,
            Err(error) => {
                self.child.close();
                return Err(error);
            }
        };
        match consumed {
            GroupConsumeResult::InMemory(mut state) => {
                if state.len() == 0 {
                    return Ok(None);
                }
                // If finalizing the whole hash table into one ColumnBatch would exceed the
                // budget, spill the finalized partitions so output streams in 4096-row batches.
                let can_spill_output = Self::supports_spill(&self.group_keys, &self.aggregates)
                    && self.memory.limit().is_some_and(|limit| {
                        limit >= MIN_HASH_SPILL_BUDGET && state.reservation.bytes() * 2 + 16 * 1024 > limit
                    });
                if can_spill_output {
                    let (num_parts, flush_bytes) = choose_hash_partitions(self.memory.limit());
                    let mut sp = GroupSpillPartitions::new(&self.memory, num_parts, flush_bytes, 0)?;
                    sp.flush_state(&mut state)?;
                    let names = state.names.clone();
                    let key_columns = state.key_columns;
                    let stride = state.stride;
                    drop(state);
                    let spilled = sp.finish()?;
                    let part_lists = spilled
                        .segments
                        .into_iter()
                        .map(|seg| seg.into_iter().map(|s| (s, 0u64)).collect())
                        .collect();
                    let mut stream = SpilledGroupOutputStream::from_partitions(
                        part_lists,
                        names,
                        key_columns,
                        stride,
                        self.memory.clone(),
                    )?;
                    let first = stream.next_batch()?;
                    self.spilled = Some(stream);
                    return Ok(first);
                }
                let (batch, reservation) = state.finish()?;
                self.output_memory = reservation;
                Ok(Some(batch))
            }
            GroupConsumeResult::UngroupedBatch(batch) => Ok(Some(batch)),
            GroupConsumeResult::Spilled(spilled) => {
                let names = self.schema.names.clone();
                let stride = self.aggregates.len();
                let key_columns = names.len().saturating_sub(stride);
                let part_lists = spilled
                    .segments
                    .into_iter()
                    .map(|seg| seg.into_iter().map(|s| (s, 0u64)).collect())
                    .collect();
                let mut stream = SpilledGroupOutputStream::from_partitions(
                    part_lists,
                    names,
                    key_columns,
                    stride,
                    self.memory.clone(),
                )?;
                let first = stream.next_batch()?;
                self.spilled = Some(stream);
                Ok(first)
            }
        }
    }
    fn schema(&self) -> &BatchSchema {
        &self.schema
    }
    fn close(&self) {
        self.child.close();
    }
}

pub(crate) fn output_names(keys: &[PathExpr], aggregates: &[NamedAggregate]) -> Vec<String> {
    let mut names = Vec::new();
    for key in keys {
        names.push(match key.path_segments.last() {
            Some(PathSegment::AttrName(name)) => name.clone(),
            _ => unnamed_column(names.len()),
        });
    }
    for aggregate in aggregates {
        names.push(
            aggregate
                .name_opt
                .clone()
                .unwrap_or_else(|| unnamed_column(names.len())),
        );
    }
    names
}

fn simple_name(path: &PathExpr) -> Option<&str> {
    match path.path_segments.as_slice() {
        [PathSegment::AttrName(name)] => Some(name),
        _ => None,
    }
}

enum InputSource<'a> {
    None,
    Column(usize),
    Value(&'a Value),
    Expression(&'a Expression),
    RecordCapture,
}
impl InputSource<'_> {
    fn is_direct(&self) -> bool {
        !matches!(self, Self::Expression(_) | Self::RecordCapture)
    }
}
fn resolve_name<'a>(
    name: &str,
    batch: &ColumnBatch,
    scopes: &[ColumnScope],
    variables: &'a Variables,
) -> InputSource<'a> {
    match crate::execution::batch::resolve_bare_column_index(&batch.names, scopes, name) {
        Some(index) => InputSource::Column(index),
        None => InputSource::Value(variables.get(name).unwrap_or(&Value::Missing)),
    }
}
fn resolve_extraction<'a>(
    extraction: &'a ExtractionStrategy,
    batch: &ColumnBatch,
    scopes: &[ColumnScope],
    variables: &'a Variables,
) -> InputSource<'a> {
    match extraction {
        ExtractionStrategy::None => InputSource::None,
        ExtractionStrategy::Expression(Expression::Variable(path)) => {
            if let Some(name) = simple_name(path) {
                resolve_name(name, batch, scopes, variables)
            } else if let Some((index, next)) = resolve_column_path(&batch.names, scopes, path) {
                if next >= path.path_segments.len() {
                    InputSource::Column(index)
                } else {
                    InputSource::Expression(match extraction {
                        ExtractionStrategy::Expression(expr) => expr,
                        _ => unreachable!(),
                    })
                }
            } else {
                InputSource::Expression(match extraction {
                    ExtractionStrategy::Expression(expr) => expr,
                    _ => unreachable!(),
                })
            }
        }
        ExtractionStrategy::Expression(expression) => InputSource::Expression(expression),
        ExtractionStrategy::ColumnLookup(name) => resolve_name(name, batch, scopes, variables),
        ExtractionStrategy::RecordCapture => InputSource::RecordCapture,
    }
}

enum KeySource<'a> {
    Column(usize),
    Value(&'a Value),
    Path(&'a PathExpr),
}
fn resolve_key<'a>(
    path: &'a PathExpr,
    batch: &ColumnBatch,
    scopes: &[ColumnScope],
    variables: &'a Variables,
) -> KeySource<'a> {
    if let Some(name) = simple_name(path) {
        match resolve_name(name, batch, scopes, variables) {
            InputSource::Column(index) => KeySource::Column(index),
            InputSource::Value(value) => KeySource::Value(value),
            _ => unreachable!(),
        }
    } else if let Some((index, next)) = resolve_column_path(&batch.names, scopes, path) {
        if next >= path.path_segments.len() {
            KeySource::Column(index)
        } else {
            KeySource::Path(path)
        }
    } else {
        KeySource::Path(path)
    }
}
fn key_value(
    source: &KeySource<'_>,
    batch: &ColumnBatch,
    row: usize,
    variables: &Variables,
    scope: &Variables,
) -> Value {
    match source {
        KeySource::Column(index) => BatchToRowAdapter::extract_value(&batch.columns[*index], row),
        KeySource::Value(value) => (*value).clone(),
        KeySource::Path(path) => get_value_by_path_expr_scoped(path, 0, variables, Some(scope)),
    }
}
fn encode_key(
    source: &KeySource<'_>,
    batch: &ColumnBatch,
    row: usize,
    variables: &Variables,
    scope: &Variables,
    out: &mut Vec<u8>,
) {
    match source {
        KeySource::Column(index) => encode_column(&batch.columns[*index], row, out),
        KeySource::Value(value) => encode_value(value, out),
        KeySource::Path(_) => encode_value(&key_value(source, batch, row, variables, scope), out),
    }
}
fn fill_row(batch: &ColumnBatch, row: usize, variables: &mut Variables) {
    let has_leaves = batch
        .names
        .iter()
        .any(|n| n.starts_with(crate::execution::field_analysis::LEAF_COLUMN_PREFIX));
    // Only fallback expressions need row materialization. Reuse map nodes for a
    // stable schema while removing old names if a child changes its schema.
    if has_leaves
        || variables.len() != batch.names.len()
        || variables.keys().zip(&batch.names).any(|(left, right)| left != right)
    {
        variables.clear();
    }
    for (name, column) in batch.names.iter().zip(&batch.columns) {
        let value = BatchToRowAdapter::extract_value(column, row);
        if let Some(segments) = crate::execution::field_analysis::parse_leaf_column_name(name) {
            if !matches!(value, Value::Missing) {
                crate::execution::field_analysis::insert_nested_row_var(variables, segments, value);
            }
        } else if let Some(slot) = variables.get_mut(name) {
            *slot = value;
        } else {
            variables.insert(name.clone(), value);
        }
    }
}

/// `error` of `accumulate_ungrouped`, or if it is of a value that an aggregate rejects, the error of
/// the first such row, and in that row of the first such aggregate. The whole batch is added to one
/// aggregate after the other, so the error met can be of a later row. Whether an aggregate takes a
/// value depends on nothing but the value.
#[cold]
fn first_rejected(
    error: StreamError,
    defs: &[AggregateDef],
    sources: &[InputSource<'_>],
    batch: &ColumnBatch,
) -> StreamError {
    use crate::execution::types::AggregateError;
    if !matches!(error, StreamError::Aggregate(AggregateError::InvalidType)) {
        return error;
    }
    let selected = batch.selection.to_bitmap(batch.len);
    let mut states: Vec<_> = defs.iter().map(|def| AccumulatorState::new(&def.kind)).collect();
    for row in (0..batch.len).filter(|row| selected.is_set(*row)) {
        for ((state, source), def) in states.iter_mut().zip(sources).zip(defs) {
            let added = match source {
                InputSource::Column(index) => accumulate_column(state, &batch.columns[*index], row),
                InputSource::Value(value) => state.accumulate(value).map_err(StreamError::from),
                _ => Ok(()),
            };
            if let Err(error @ StreamError::Aggregate(AggregateError::InvalidType)) = added {
                return def.failed(error);
            }
        }
    }
    error
}

fn accumulate_ungrouped(
    accumulators: &mut [AccumulatorState],
    sources: &[InputSource<'_>],
    batch: &ColumnBatch,
    reservation: &mut MemoryReservation,
) -> StreamResult<()> {
    use crate::execution::types::AggregateError;
    let selected = batch.selection.to_bitmap(batch.len);
    for (state, source) in accumulators.iter_mut().zip(sources) {
        if let (AccumulatorState::CountStar(count), InputSource::None) = (&mut *state, source) {
            *count = count
                .checked_add(selected.count_ones() as u64)
                .ok_or(AggregateError::CardinalityOverflow)?;
            continue;
        }
        if let InputSource::Column(index) = source {
            let column = &batch.columns[*index];
            let (null, missing) = column.masks();
            let active = selected.and(&null.and(missing));
            match (&mut *state, column) {
                (AccumulatorState::Count(count), column) if !matches!(column, TypedColumn::Mixed { .. }) => {
                    *count = count
                        .checked_add(active.count_ones() as u64)
                        .ok_or(AggregateError::CardinalityOverflow)?;
                    continue;
                }
                (AccumulatorState::Sum(sum_state), TypedColumn::Int64 { data, .. }) => {
                    let count = active.count_ones();
                    if count > 0 {
                        if sum_state.is_int_compatible() {
                            let batch_sum = crate::simd::kernels::sum_i64_selected(&data[..batch.len], &active);
                            sum_state.add_int_i128(batch_sum)?;
                        } else if count == batch.len {
                            for &v in data.iter().take(batch.len) {
                                sum_state.add_int(v)?;
                            }
                        } else {
                            for row in 0..batch.len {
                                if active.is_set(row) {
                                    sum_state.add_int(data[row])?;
                                }
                            }
                        }
                    }
                    continue;
                }
                (AccumulatorState::Avg { sum, count }, TypedColumn::Int64 { data, .. }) => {
                    let rows = active.count_ones();
                    if rows > 0 {
                        if sum.is_int_compatible() {
                            let mut batch_sum: i128 = 0;
                            if rows == batch.len {
                                for &v in data.iter().take(batch.len) {
                                    batch_sum += i128::from(v);
                                }
                            } else {
                                for row in 0..batch.len {
                                    if active.is_set(row) {
                                        batch_sum += i128::from(data[row]);
                                    }
                                }
                            }
                            sum.add_int_i128(batch_sum)?;
                        } else if rows == batch.len {
                            for &v in data.iter().take(batch.len) {
                                sum.add_int(v)?;
                            }
                        } else {
                            for row in 0..batch.len {
                                if active.is_set(row) {
                                    sum.add_int(data[row])?;
                                }
                            }
                        }
                        *count = count
                            .checked_add(rows as u64)
                            .ok_or(AggregateError::CardinalityOverflow)?;
                    }
                    continue;
                }
                (AccumulatorState::Sum(sum_state), TypedColumn::Float64 { data, .. }) => {
                    let rows = active.count_ones();
                    // Multiplying by a zero mask lets inactive NaN/Inf poison
                    // the sum. Do not perform arithmetic on inactive values.
                    if rows > 0 {
                        let before = if reservation.is_enabled() {
                            size_of::<AccumulatorState>() + sum_state.estimated_payload_bytes()
                        } else {
                            0
                        };
                        if rows == batch.len {
                            for &v in data.iter().take(batch.len) {
                                sum_state.add_f64(v);
                            }
                        } else {
                            for row in 0..batch.len {
                                if active.is_set(row) {
                                    sum_state.add_f64(data[row]);
                                }
                            }
                        }
                        if reservation.is_enabled() {
                            let after = size_of::<AccumulatorState>() + sum_state.estimated_payload_bytes();
                            if after > before {
                                reservation.add_buffered(after - before)?;
                            }
                        }
                    }
                    continue;
                }
                (AccumulatorState::Avg { sum, count }, TypedColumn::Float64 { data, .. }) => {
                    let rows = active.count_ones();
                    if rows > 0 {
                        let before = if reservation.is_enabled() {
                            size_of::<AccumulatorState>() + sum.estimated_payload_bytes()
                        } else {
                            0
                        };
                        if rows == batch.len {
                            for &v in data.iter().take(batch.len) {
                                sum.add_f64(v);
                            }
                        } else {
                            for row in 0..batch.len {
                                if active.is_set(row) {
                                    sum.add_f64(data[row]);
                                }
                            }
                        }
                        *count = count
                            .checked_add(rows as u64)
                            .ok_or(AggregateError::CardinalityOverflow)?;
                        if reservation.is_enabled() {
                            let after = size_of::<AccumulatorState>() + sum.estimated_payload_bytes();
                            if after > before {
                                reservation.add_buffered(after - before)?;
                            }
                        }
                    }
                    continue;
                }
                (AccumulatorState::Min(ext), TypedColumn::Int64 { data, .. }) => {
                    let best = if active.count_ones() == batch.len {
                        data.iter().take(batch.len).copied().min()
                    } else {
                        (0..batch.len)
                            .filter(|row| active.is_set(*row))
                            .map(|row| data[row])
                            .min()
                    };
                    if let Some(v) = best {
                        let before = if reservation.is_enabled() {
                            size_of::<AccumulatorState>() + ext.estimated_payload_bytes()
                        } else {
                            0
                        };
                        ext.accumulate_i64(v, false);
                        if reservation.is_enabled() {
                            let after = size_of::<AccumulatorState>() + ext.estimated_payload_bytes();
                            reservation.resize(reservation.bytes().saturating_sub(before).saturating_add(after))?;
                        }
                    }
                    continue;
                }
                (AccumulatorState::Max(ext), TypedColumn::Int64 { data, .. }) => {
                    let best = if active.count_ones() == batch.len {
                        data.iter().take(batch.len).copied().max()
                    } else {
                        (0..batch.len)
                            .filter(|row| active.is_set(*row))
                            .map(|row| data[row])
                            .max()
                    };
                    if let Some(v) = best {
                        let before = if reservation.is_enabled() {
                            size_of::<AccumulatorState>() + ext.estimated_payload_bytes()
                        } else {
                            0
                        };
                        ext.accumulate_i64(v, true);
                        if reservation.is_enabled() {
                            let after = size_of::<AccumulatorState>() + ext.estimated_payload_bytes();
                            reservation.resize(reservation.bytes().saturating_sub(before).saturating_add(after))?;
                        }
                    }
                    continue;
                }
                (AccumulatorState::Min(ext), TypedColumn::Float64 { data, .. }) => {
                    let mut best: Option<OrderedFloat<f64>> = None;
                    if active.count_ones() == batch.len {
                        for &v in data.iter().take(batch.len) {
                            let f = OrderedFloat(v);
                            if best.is_none_or(|b| f < b) {
                                best = Some(f);
                            }
                        }
                    } else {
                        for row in 0..batch.len {
                            if active.is_set(row) {
                                let f = OrderedFloat(data[row]);
                                if best.is_none_or(|b| f < b) {
                                    best = Some(f);
                                }
                            }
                        }
                    }
                    if let Some(v) = best {
                        let before = if reservation.is_enabled() {
                            size_of::<AccumulatorState>() + ext.estimated_payload_bytes()
                        } else {
                            0
                        };
                        ext.accumulate_f64(v.0, false);
                        if reservation.is_enabled() {
                            let after = size_of::<AccumulatorState>() + ext.estimated_payload_bytes();
                            reservation.resize(reservation.bytes().saturating_sub(before).saturating_add(after))?;
                        }
                    }
                    continue;
                }
                (AccumulatorState::Max(ext), TypedColumn::Float64 { data, .. }) => {
                    let mut best: Option<OrderedFloat<f64>> = None;
                    if active.count_ones() == batch.len {
                        for &v in data.iter().take(batch.len) {
                            let f = OrderedFloat(v);
                            if best.is_none_or(|b| b < f) {
                                best = Some(f);
                            }
                        }
                    } else {
                        for row in 0..batch.len {
                            if active.is_set(row) {
                                let f = OrderedFloat(data[row]);
                                if best.is_none_or(|b| b < f) {
                                    best = Some(f);
                                }
                            }
                        }
                    }
                    if let Some(v) = best {
                        let before = if reservation.is_enabled() {
                            size_of::<AccumulatorState>() + ext.estimated_payload_bytes()
                        } else {
                            0
                        };
                        ext.accumulate_f64(v.0, true);
                        if reservation.is_enabled() {
                            let after = size_of::<AccumulatorState>() + ext.estimated_payload_bytes();
                            reservation.resize(reservation.bytes().saturating_sub(before).saturating_add(after))?;
                        }
                    }
                    continue;
                }
                _ => {}
            }
        }
        for row in 0..batch.len {
            if !selected.is_set(row) {
                continue;
            }
            let before = if reservation.is_enabled() {
                estimate_accumulator(state)
            } else {
                0
            };
            match source {
                InputSource::None => state.accumulate_row()?,
                InputSource::Column(index) => accumulate_column(state, &batch.columns[*index], row)?,
                InputSource::Value(value) => state.accumulate(value)?,
                _ => unreachable!(),
            }
            update_charge(reservation, state, before)?;
        }
    }
    Ok(())
}

#[inline]
fn accumulate_column_present(state: &mut AccumulatorState, column: &TypedColumn, row: usize) -> StreamResult<()> {
    use crate::execution::types::AggregateError;
    if let TypedColumn::Mixed { data, .. } = column {
        state.accumulate(&data[row])?;
        return Ok(());
    }
    if let AccumulatorState::Count(count) = state {
        *count = count.checked_add(1).ok_or(AggregateError::CardinalityOverflow)?;
        return Ok(());
    }
    match (state, column) {
        (AccumulatorState::Sum(sum), TypedColumn::Int64 { data, .. }) => sum.add_int(data[row])?,
        (AccumulatorState::Sum(sum), TypedColumn::Float64 { data, .. }) => sum.add_f64(data[row]),
        (AccumulatorState::Avg { sum, count }, TypedColumn::Int64 { data, .. }) => {
            sum.add_int(data[row])?;
            *count = count.checked_add(1).ok_or(AggregateError::CardinalityOverflow)?;
        }
        (AccumulatorState::Avg { sum, count }, TypedColumn::Float64 { data, .. }) => {
            sum.add_f64(data[row]);
            *count = count.checked_add(1).ok_or(AggregateError::CardinalityOverflow)?;
        }
        (AccumulatorState::Min(ext), TypedColumn::Int64 { data, .. }) => ext.accumulate_i64(data[row], false),
        (AccumulatorState::Max(ext), TypedColumn::Int64 { data, .. }) => ext.accumulate_i64(data[row], true),
        (AccumulatorState::Min(ext), TypedColumn::Float64 { data, .. }) => ext.accumulate_f64(data[row], false),
        (AccumulatorState::Max(ext), TypedColumn::Float64 { data, .. }) => ext.accumulate_f64(data[row], true),
        (AccumulatorState::ApproxPercentile(ap), TypedColumn::Int64 { data, .. }) => ap.push_f64(data[row] as f64),
        (AccumulatorState::ApproxPercentile(ap), TypedColumn::Float64 { data, .. }) => ap.push_f64(data[row]),
        (AccumulatorState::CountDistinct(set), TypedColumn::Int64 { data, .. }) => set.insert_i64(data[row]),
        (AccumulatorState::CountDistinct(set), TypedColumn::Float64 { data, .. }) => set.insert_f64(data[row]),
        (AccumulatorState::CountDistinct(set), TypedColumn::Utf8 { data, offsets, .. }) => {
            let bytes = &data[offsets[row] as usize..offsets[row + 1] as usize];
            match std::str::from_utf8(bytes) {
                Ok(s) => set.insert_str(s),
                Err(_) => set.insert_str(&String::from_utf8_lossy(bytes)),
            }
        }
        (
            AccumulatorState::CountDistinct(set),
            TypedColumn::DictUtf8 {
                dict_data,
                dict_offsets,
                codes,
                ..
            },
        ) => {
            let code = codes[row] as usize;
            let bytes = &dict_data[dict_offsets[code] as usize..dict_offsets[code + 1] as usize];
            match std::str::from_utf8(bytes) {
                Ok(s) => set.insert_str(s),
                Err(_) => set.insert_str(&String::from_utf8_lossy(bytes)),
            }
        }
        (
            AccumulatorState::SumDistinct(distinct) | AccumulatorState::AvgDistinct(distinct),
            TypedColumn::Int64 { data, .. },
        ) => distinct.insert_i64(data[row]),
        (
            AccumulatorState::SumDistinct(distinct) | AccumulatorState::AvgDistinct(distinct),
            TypedColumn::Float64 { data, .. },
        ) => distinct.insert_f64(data[row]),
        (state, TypedColumn::Int64 { data, .. }) => state.accumulate(&Value::Int(data[row]))?,
        (state, TypedColumn::Float64 { data, .. }) => state.accumulate(&Value::Float(OrderedFloat(data[row])))?,
        (state, _) => state.accumulate(&BatchToRowAdapter::extract_value(column, row))?,
    }
    Ok(())
}

/// The aggregates of a batch whose input is a column or a value.
struct DirectInputs<'a> {
    defs: &'a [AggregateDef],
    sources: &'a [InputSource<'a>],
    /// Whether the column of a source has a value in each row.
    all_present: smallvec::SmallVec<[bool; 8]>,
}

#[inline]
fn accumulate_direct_sources(
    state: &mut PartialAggregateState,
    group_index: usize,
    inputs: &DirectInputs<'_>,
    batch: &ColumnBatch,
    row: usize,
    charge_enabled: bool,
) -> StreamResult<()> {
    let stride = state.stride;
    if stride == 0 {
        return Ok(());
    }
    let accumulators = &mut state.accumulators[group_index * stride..(group_index + 1) * stride];
    let DirectInputs {
        defs,
        sources,
        all_present,
    } = inputs;
    let present = all_present.iter().zip(*defs);
    if !charge_enabled {
        for ((accumulator, source), (&all_present, def)) in accumulators.iter_mut().zip(*sources).zip(present) {
            match source {
                InputSource::None => accumulator.accumulate_row()?,
                InputSource::Column(index) => {
                    if all_present {
                        accumulate_column_present(accumulator, &batch.columns[*index], row)
                    } else {
                        accumulate_column(accumulator, &batch.columns[*index], row)
                    }
                    .map_err(|error| def.failed(error))?;
                }
                InputSource::Value(value) => accumulator.accumulate(value).map_err(|error| def.failed(error))?,
                _ => unreachable!("fast batch checked direct sources"),
            }
        }
    } else {
        for ((accumulator, source), (&all_present, def)) in accumulators.iter_mut().zip(*sources).zip(present) {
            let previous = estimate_accumulator(accumulator);
            match source {
                InputSource::None => accumulator.accumulate_row()?,
                InputSource::Column(index) => {
                    if all_present {
                        accumulate_column_present(accumulator, &batch.columns[*index], row)
                    } else {
                        accumulate_column(accumulator, &batch.columns[*index], row)
                    }
                    .map_err(|error| def.failed(error))?;
                }
                InputSource::Value(value) => accumulator.accumulate(value).map_err(|error| def.failed(error))?,
                _ => unreachable!("fast batch checked direct sources"),
            }
            update_charge(&mut state.reservation, accumulator, previous)?;
        }
    }
    Ok(())
}

/// Fast path for single-column all-present `Int64`, `Utf8`, and `DictUtf8` group keys with direct
/// accumulator inputs and no active spill trigger: skips per-row `group_key` framing and uses
/// specialized typed key storage (and lazy per-batch dictionary-code caching for `DictUtf8`).
fn try_consume_single_key_fast_batch(
    state: &mut PartialAggregateState,
    key: &KeySource<'_>,
    sources: &[InputSource<'_>],
    defs: &[AggregateDef],
    batch: &ColumnBatch,
    dict_groups: &mut Vec<u32>,
) -> StreamResult<bool> {
    let KeySource::Column(kcol) = *key else {
        return Ok(false);
    };
    let key_col = &batch.columns[kcol];
    if !key_col.all_present(batch.len) {
        return Ok(false);
    }
    let charge_enabled = state.reservation.is_enabled();
    let single_count_star = !charge_enabled && defs.len() == 1 && matches!(defs[0].kind, AccumulatorKind::CountStar);
    let count_star_and_sum_i64_col: Option<usize> = if !charge_enabled
        && defs.len() == 2
        && matches!(defs[0].kind, AccumulatorKind::CountStar)
        && matches!(defs[1].kind, AccumulatorKind::Sum)
    {
        match sources[1] {
            InputSource::Column(col_idx)
                if matches!(batch.columns[col_idx], TypedColumn::Int64 { .. })
                    && batch.columns[col_idx].all_present(batch.len) =>
            {
                Some(col_idx)
            }
            _ => None,
        }
    } else {
        None
    };
    let inputs = DirectInputs {
        defs,
        sources,
        all_present: sources
            .iter()
            .map(|src| match src {
                InputSource::Column(index) => batch.columns[*index].all_present(batch.len),
                _ => false,
            })
            .collect(),
    };
    let dense = matches!(batch.selection, SelectionVector::All);

    match key_col {
        TypedColumn::Int64 { data, .. } if state.key_store.is_int64_or_empty() => {
            if dense {
                if single_count_star {
                    for &k in data.iter().take(batch.len) {
                        let g = state.find_or_insert_i64(k, defs)?;
                        state.accumulators[g].accumulate_row()?;
                    }
                } else if let Some(sum_col_idx) = count_star_and_sum_i64_col {
                    let TypedColumn::Int64 { data: sum_data, .. } = &batch.columns[sum_col_idx] else {
                        unreachable!()
                    };
                    for (&k, &v) in data.iter().zip(sum_data.iter()).take(batch.len) {
                        let g = state.find_or_insert_i64(k, defs)?;
                        let base = g * 2;
                        state.accumulators[base].accumulate_row()?;
                        if let AccumulatorState::Sum(sum) = &mut state.accumulators[base + 1] {
                            sum.add_int(v)?;
                        }
                    }
                } else {
                    for (row, &k) in data.iter().take(batch.len).enumerate() {
                        let g = state.find_or_insert_i64(k, defs)?;
                        accumulate_direct_sources(state, g, &inputs, batch, row, charge_enabled)?;
                    }
                }
            } else {
                let selected = batch.selection.to_bitmap(batch.len);
                for (row, &k) in data.iter().take(batch.len).enumerate() {
                    if !selected.is_set(row) {
                        continue;
                    }
                    let g = state.find_or_insert_i64(k, defs)?;
                    accumulate_direct_sources(state, g, &inputs, batch, row, charge_enabled)?;
                }
            }
            Ok(true)
        }
        TypedColumn::Utf8 { data, offsets, .. } if state.key_store.is_utf8_or_empty() => {
            if dense {
                for row in 0..batch.len {
                    let raw = &data[offsets[row] as usize..offsets[row + 1] as usize];
                    let g = if raw.is_ascii() || std::str::from_utf8(raw).is_ok() {
                        state.find_or_insert_utf8(raw, defs)?
                    } else {
                        let lossy = String::from_utf8_lossy(raw);
                        state.find_or_insert_utf8(lossy.as_bytes(), defs)?
                    };
                    if single_count_star {
                        state.accumulators[g].accumulate_row()?;
                    } else {
                        accumulate_direct_sources(state, g, &inputs, batch, row, charge_enabled)?;
                    }
                }
            } else {
                let selected = batch.selection.to_bitmap(batch.len);
                for row in 0..batch.len {
                    if !selected.is_set(row) {
                        continue;
                    }
                    let raw = &data[offsets[row] as usize..offsets[row + 1] as usize];
                    let g = if raw.is_ascii() || std::str::from_utf8(raw).is_ok() {
                        state.find_or_insert_utf8(raw, defs)?
                    } else {
                        let lossy = String::from_utf8_lossy(raw);
                        state.find_or_insert_utf8(lossy.as_bytes(), defs)?
                    };
                    accumulate_direct_sources(state, g, &inputs, batch, row, charge_enabled)?;
                }
            }
            Ok(true)
        }
        TypedColumn::DictUtf8 {
            dict_data,
            dict_offsets,
            codes,
            ..
        } if state.key_store.is_utf8_or_empty() => {
            let dict_len = dict_offsets.len().saturating_sub(1);
            dict_groups.clear();
            dict_groups.resize(dict_len, u32::MAX);
            if dense {
                for (row, &code_u16) in codes.iter().take(batch.len).enumerate() {
                    let code = code_u16 as usize;
                    let mut g = dict_groups[code];
                    if g == u32::MAX {
                        let raw = &dict_data[dict_offsets[code] as usize..dict_offsets[code + 1] as usize];
                        let idx = if raw.is_ascii() || std::str::from_utf8(raw).is_ok() {
                            state.find_or_insert_utf8(raw, defs)?
                        } else {
                            let lossy = String::from_utf8_lossy(raw);
                            state.find_or_insert_utf8(lossy.as_bytes(), defs)?
                        };
                        g = idx as u32;
                        dict_groups[code] = g;
                    }
                    if single_count_star {
                        state.accumulators[g as usize].accumulate_row()?;
                    } else {
                        accumulate_direct_sources(state, g as usize, &inputs, batch, row, charge_enabled)?;
                    }
                }
            } else {
                let selected = batch.selection.to_bitmap(batch.len);
                for (row, &code_u16) in codes.iter().take(batch.len).enumerate() {
                    if !selected.is_set(row) {
                        continue;
                    }
                    let code = code_u16 as usize;
                    let mut g = dict_groups[code];
                    if g == u32::MAX {
                        let raw = &dict_data[dict_offsets[code] as usize..dict_offsets[code + 1] as usize];
                        let idx = if raw.is_ascii() || std::str::from_utf8(raw).is_ok() {
                            state.find_or_insert_utf8(raw, defs)?
                        } else {
                            let lossy = String::from_utf8_lossy(raw);
                            state.find_or_insert_utf8(lossy.as_bytes(), defs)?
                        };
                        g = idx as u32;
                        dict_groups[code] = g;
                    }
                    accumulate_direct_sources(state, g as usize, &inputs, batch, row, charge_enabled)?;
                }
            }
            Ok(true)
        }
        _ => Ok(false),
    }
}

fn accumulate_column(state: &mut AccumulatorState, column: &TypedColumn, row: usize) -> StreamResult<()> {
    use crate::execution::types::AggregateError;
    let (null, missing) = column.masks();
    if !missing.is_set(row) {
        return Ok(());
    }
    if !null.is_set(row) {
        state.accumulate(&Value::Null)?;
        return Ok(());
    }
    if let TypedColumn::Mixed { data, .. } = column {
        state.accumulate(&data[row])?;
        return Ok(());
    }
    if let AccumulatorState::Count(count) = state {
        *count = count.checked_add(1).ok_or(AggregateError::CardinalityOverflow)?;
        return Ok(());
    }
    match (state, column) {
        (AccumulatorState::Sum(sum), TypedColumn::Int64 { data, .. }) => sum.add_int(data[row])?,
        (AccumulatorState::Sum(sum), TypedColumn::Float64 { data, .. }) => sum.add_f64(data[row]),
        (AccumulatorState::Avg { sum, count }, TypedColumn::Int64 { data, .. }) => {
            sum.add_int(data[row])?;
            *count = count.checked_add(1).ok_or(AggregateError::CardinalityOverflow)?;
        }
        (AccumulatorState::Avg { sum, count }, TypedColumn::Float64 { data, .. }) => {
            sum.add_f64(data[row]);
            *count = count.checked_add(1).ok_or(AggregateError::CardinalityOverflow)?;
        }
        (AccumulatorState::Min(ext), TypedColumn::Int64 { data, .. }) => ext.accumulate_i64(data[row], false),
        (AccumulatorState::Max(ext), TypedColumn::Int64 { data, .. }) => ext.accumulate_i64(data[row], true),
        (AccumulatorState::Min(ext), TypedColumn::Float64 { data, .. }) => ext.accumulate_f64(data[row], false),
        (AccumulatorState::Max(ext), TypedColumn::Float64 { data, .. }) => ext.accumulate_f64(data[row], true),
        (AccumulatorState::CountDistinct(set), TypedColumn::Int64 { data, .. }) => set.insert_i64(data[row]),
        (AccumulatorState::CountDistinct(set), TypedColumn::Float64 { data, .. }) => set.insert_f64(data[row]),
        (AccumulatorState::CountDistinct(set), TypedColumn::Utf8 { data, offsets, .. }) => {
            let bytes = &data[offsets[row] as usize..offsets[row + 1] as usize];
            set.insert_str(&String::from_utf8_lossy(bytes));
        }
        (
            AccumulatorState::CountDistinct(set),
            TypedColumn::DictUtf8 {
                dict_data,
                dict_offsets,
                codes,
                ..
            },
        ) => {
            let code = codes[row] as usize;
            let bytes = &dict_data[dict_offsets[code] as usize..dict_offsets[code + 1] as usize];
            set.insert_str(&String::from_utf8_lossy(bytes));
        }
        (
            AccumulatorState::SumDistinct(distinct) | AccumulatorState::AvgDistinct(distinct),
            TypedColumn::Int64 { data, .. },
        ) => distinct.insert_i64(data[row]),
        (
            AccumulatorState::SumDistinct(distinct) | AccumulatorState::AvgDistinct(distinct),
            TypedColumn::Float64 { data, .. },
        ) => distinct.insert_f64(data[row]),
        (state, TypedColumn::Int64 { data, .. }) => state.accumulate(&Value::Int(data[row]))?,
        (state, TypedColumn::Float64 { data, .. }) => state.accumulate(&Value::Float(OrderedFloat(data[row])))?,
        (state, _) => state.accumulate(&BatchToRowAdapter::extract_value(column, row))?,
    }
    Ok(())
}
fn update_charge(
    reservation: &mut MemoryReservation,
    accumulator: &AccumulatorState,
    previous: usize,
) -> StreamResult<()> {
    if reservation.is_enabled() {
        let after = estimate_accumulator(accumulator);
        if after > previous {
            reservation.add_buffered(after - previous)?;
        } else if after < previous {
            reservation.resize(reservation.bytes().saturating_sub(previous - after))?;
        }
    }
    Ok(())
}

/// Whether a row's key value is exactly what its encoding decodes to (`decode_value`), so
/// that the group need not keep the value itself.
fn key_is_exact(
    source: &KeySource<'_>,
    batch: &ColumnBatch,
    row: usize,
    variables: &Variables,
    scope: &Variables,
    coerce_missing_to_null: bool,
) -> bool {
    match source {
        KeySource::Column(index) => cell_is_exact(&batch.columns[*index], row, coerce_missing_to_null),
        KeySource::Value(value) => value_is_exact(value, coerce_missing_to_null),
        KeySource::Path(_) => value_is_exact(&key_value(source, batch, row, variables, scope), coerce_missing_to_null),
    }
}

#[inline]
fn compare_encoded_key_at(
    mut key: &[u8],
    exact: Option<&[Value]>,
    key_idx: usize,
    other: &Value,
    ordering: Ordering,
) -> StreamResult<std::cmp::Ordering> {
    if let Some(values) = exact {
        return Ok(crate::execution::prefix_sort::compare_values_ordered(
            &values[key_idx],
            other,
            ordering,
        ));
    }
    for _ in 0..key_idx {
        skip_encoded_value(&mut key).ok_or_else(|| StreamError::General("corrupt encoded GROUP BY key".into()))?;
    }
    compare_encoded_value(&mut key, other, ordering)
        .ok_or_else(|| StreamError::General("corrupt encoded GROUP BY key".into()))
}

#[inline]
fn compare_group_sort_col(
    col_idx: Option<usize>,
    key_columns: usize,
    key: &[u8],
    exact: Option<&[Value]>,
    accumulators: &[AccumulatorState],
    other: &Value,
    ordering: Ordering,
) -> StreamResult<std::cmp::Ordering> {
    let Some(col) = col_idx else {
        return Ok(crate::execution::prefix_sort::compare_values_ordered(
            &Value::Missing,
            other,
            ordering,
        ));
    };
    if col < key_columns {
        compare_encoded_key_at(key, exact, col, other, ordering)
    } else {
        Ok(accumulators[col - key_columns].compare_finalized(other, ordering)?)
    }
}

fn materialize_group_record(
    names: &[String],
    key_columns: usize,
    mut key: &[u8],
    exact: Option<&[Value]>,
    accumulators: &[AccumulatorState],
) -> StreamResult<Record> {
    let mut values = Vec::with_capacity(names.len());
    if let Some(exact_values) = exact {
        values.extend_from_slice(exact_values);
    } else {
        for _ in 0..key_columns {
            values.push(
                decode_value(&mut key).ok_or_else(|| StreamError::General("corrupt encoded GROUP BY key".into()))?,
            );
        }
    }
    for accumulator in accumulators {
        values.push(accumulator.finalize_immutable()?);
    }
    Ok(Record::new(names, values))
}

fn records_to_batch(names: &[String], records: std::collections::VecDeque<Record>) -> Option<ColumnBatch> {
    let total_rows = records.len();
    if total_rows == 0 {
        return None;
    }
    let num_cols = names.len();
    let mut columns: Vec<TypedColumnBuilder> = (0..num_cols)
        .map(|_| TypedColumnBuilder::with_capacity(total_rows))
        .collect();
    for record in records {
        if record.to_variables().len() == num_cols {
            for (index, (_, value)) in record.into_tuples().into_iter().enumerate() {
                columns[index].push_value(value);
            }
        } else {
            let mut values = record.into_variables();
            for (index, name) in names.iter().enumerate() {
                let value = if names[index + 1..].contains(name) {
                    values.get(name).cloned().unwrap_or(Value::Missing)
                } else {
                    values.remove(name).unwrap_or(Value::Missing)
                };
                columns[index].push_value(value);
            }
        }
    }
    Some(ColumnBatch {
        columns: columns.into_iter().map(TypedColumnBuilder::finish).collect(),
        names: names.to_vec(),
        selection: SelectionVector::All,
        len: total_rows,
    })
}

pub(crate) fn estimate_accumulator(accumulator: &AccumulatorState) -> usize {
    let payload = match accumulator {
        AccumulatorState::Sum(sum) | AccumulatorState::Avg { sum, .. } => sum.estimated_payload_bytes(),
        AccumulatorState::Min(ext) | AccumulatorState::Max(ext) => ext.estimated_payload_bytes(),
        AccumulatorState::First(value) | AccumulatorState::Last(value) => value.as_ref().map_or(0, estimate_value),
        AccumulatorState::CountDistinct(set) => set.estimated_payload_bytes(),
        AccumulatorState::SumDistinct(state) | AccumulatorState::AvgDistinct(state) => state.estimated_payload_bytes(),
        AccumulatorState::GroupAs(state) => state.estimated_payload_bytes(),
        AccumulatorState::PercentileDisc(state) => state.estimated_payload_bytes(),
        AccumulatorState::ApproxCountDistinct(hll) => hll.estimated_payload_bytes(),
        AccumulatorState::ApproxPercentile(state) => state.estimated_payload_bytes(),
        _ => 0,
    };
    size_of::<AccumulatorState>() + payload
}
/// The retained bytes of one group: its key encoding, key end and hash, its table entry,
/// its accumulators and any first-row key values. Each flat vector may hold up to twice its
/// contents after doubling, and the table up to three entries per group at its load factors.
fn estimate_group(key_len: usize, accumulators: &[AccumulatorState], exact: Option<&[Value]>) -> usize {
    let flat = key_len + size_of::<usize>() + size_of::<u64>() + size_of_val(accumulators);
    let table = 3 * (size_of::<GroupSlot>() + 1);
    let payloads = accumulators
        .iter()
        .map(|accumulator| estimate_accumulator(accumulator).saturating_sub(size_of::<AccumulatorState>()))
        .sum::<usize>();
    let exact = exact.map_or(0, |values| {
        2 * size_of::<(usize, Box<[Value]>)>() + size_of_val(values) + values.iter().map(estimate_value).sum::<usize>()
    });
    2 * flat + table + payloads + exact
}
