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
use crate::execution::batch::{BatchSchema, BatchStream, BatchToRowAdapter, ColumnBatch, ColumnType, TypedColumn};
use crate::execution::group_key::{
    cell_is_exact, compare_encoded_value, decode_value, encode_column, encode_value, skip_encoded_value, value_is_exact,
};
use crate::execution::memory::{MemoryReservation, MemoryTracker, estimate_value};
use crate::execution::prefix_sort::compare_values;
use crate::execution::spill::{MIN_HASH_SPILL_BUDGET, choose_hash_partitions, spill_row_threshold};
use crate::execution::stream::Record;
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

mod spill;
mod state;

#[cfg(any(feature = "bench-internals", test))]
pub mod probe;
#[cfg(test)]
mod tests;

pub(crate) use spill::{GroupConsumeResult, GroupSpillPartitions, SpilledGroupOutputStream};
use state::{GroupSlot, mixed_column};
pub(crate) use state::{PARALLEL_MERGE_MIN_GROUPS, PartialAggregateState, TopNPruneSpec, run_parallel};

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
        }
    }

    pub(crate) fn with_memory_tracker(mut self, memory: MemoryTracker) -> Self {
        self.output_memory = MemoryReservation::new(memory.clone());
        self.memory = memory;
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
        match self.consume_state_with_spill(None, None)? {
            GroupConsumeResult::InMemory(state) => Ok(*state),
            GroupConsumeResult::Spilled(_) => unreachable!("spill disabled when spill_cfg is None"),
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
        self.consume_state_with_spill(spill_cfg, soft_flush_bytes)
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
    ) -> StreamResult<GroupConsumeResult> {
        let defs: Vec<_> = self.aggregates.iter().map(AggregateDef::from_named_aggregate).collect();
        let spill_hook_rows = self.group_spill_hook_rows();
        let can_spill = spill_cfg.is_some()
            && !self.group_keys.is_empty()
            && defs.iter().all(|def| AccumulatorState::supports_spill(&def.kind))
            && (spill_hook_rows.is_some() || self.memory.limit().is_some_and(|limit| limit >= MIN_HASH_SPILL_BUDGET));

        let mut state = PartialAggregateState::new(
            self.schema.names.clone(),
            &defs,
            self.group_keys.is_empty(),
            self.memory.clone(),
        )?;
        let mut spill: Option<GroupSpillPartitions> = None;
        let mut key_bytes = Vec::new();
        let mut row_vars = Variables::new();
        while let Some(batch) = self.child.next_batch()? {
            let sources: Vec<_> = defs
                .iter()
                .map(|def| resolve_extraction(&def.extraction, &batch, &self.variables))
                .collect();
            let keys: Vec<_> = self
                .group_keys
                .iter()
                .map(|path| resolve_key(path, &batch, &self.variables))
                .collect();
            if keys.is_empty() && sources.iter().all(InputSource::is_direct) {
                accumulate_ungrouped(
                    &mut state.accumulators[..state.stride],
                    &sources,
                    &batch,
                    &mut state.reservation,
                )?;
                continue;
            }
            let needs_row = sources.iter().any(|source| !source.is_direct())
                || keys.iter().any(|source| matches!(source, KeySource::Path(_)));
            let selected = batch.selection.to_bitmap(batch.len);
            for row in 0..batch.len {
                if !selected.is_set(row) {
                    continue;
                }
                if needs_row {
                    fill_row(&batch, row, &mut row_vars);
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
                                None => spill.insert(GroupSpillPartitions::new(num_parts, flush_bytes, 0)?),
                            };
                            sp.flush_state(&mut state)?;
                        }
                    }
                    let make_exact = || {
                        let exact = keys
                            .iter()
                            .all(|source| key_is_exact(source, &batch, row, &row_vars, &self.variables));
                        (!exact).then(|| {
                            keys.iter()
                                .map(|source| key_value(source, &batch, row, &row_vars, &self.variables))
                                .collect()
                        })
                    };
                    match state.find_or_insert(hash, &key_bytes, &defs, make_exact) {
                        Ok(idx) => idx,
                        Err(StreamError::MemoryBudgetExceeded) if can_spill && state.len() > 0 => {
                            let (num_parts, flush_bytes) = spill_cfg.unwrap();
                            let sp = match spill.as_mut() {
                                Some(sp) => sp,
                                None => spill.insert(GroupSpillPartitions::new(num_parts, flush_bytes, 0)?),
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
                let accumulators = &mut state.accumulators[group_index * stride..(group_index + 1) * stride];
                for (accumulator, source) in accumulators.iter_mut().zip(&sources) {
                    let previous = if state.reservation.is_enabled() {
                        estimate_accumulator(accumulator)
                    } else {
                        0
                    };
                    match source {
                        InputSource::None => accumulator.accumulate_row()?,
                        InputSource::Column(index) => accumulate_column(accumulator, &batch.columns[*index], row)?,
                        InputSource::Value(value) => accumulator.accumulate(value)?,
                        InputSource::Expression(expression) => accumulator.accumulate(
                            &expression.expression_value_impl(&row_vars, Some(&self.variables), &self.registry)?,
                        )?,
                        InputSource::RecordCapture => {
                            accumulator.accumulate(&Value::Object(Box::new(row_vars.clone())))?
                        }
                    }
                    match update_charge(&mut state.reservation, accumulator, previous) {
                        Ok(()) => {}
                        Err(StreamError::MemoryBudgetExceeded) if can_spill && group_count > 1 => {
                            need_post_row_flush = true;
                        }
                        Err(error) => return Err(error),
                    }
                }
                if need_post_row_flush
                    || (can_spill
                        && state.len() > 1
                        && soft_flush_bytes.is_some_and(|limit| state.reservation.bytes() >= limit))
                {
                    let (num_parts, flush_bytes) = spill_cfg.unwrap();
                    let sp = match spill.as_mut() {
                        Some(sp) => sp,
                        None => spill.insert(GroupSpillPartitions::new(num_parts, flush_bytes, 0)?),
                    };
                    sp.flush_state(&mut state)?;
                }
            }
        }
        if let Some(mut sp) = spill {
            if state.len() > 0 {
                sp.flush_state(&mut state)?;
            }
            drop(state);
            Ok(GroupConsumeResult::Spilled(sp.finish()?))
        } else {
            Ok(GroupConsumeResult::InMemory(Box::new(state)))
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
        let consumed = match self.consume_state_with_spill(spill_cfg, soft_flush) {
            Ok(res) => res,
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
                    let mut sp = GroupSpillPartitions::new(num_parts, flush_bytes, 0)?;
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
            _ => format!("_{}", names.len() + 1),
        });
    }
    for aggregate in aggregates {
        names.push(
            aggregate
                .name_opt
                .clone()
                .unwrap_or_else(|| format!("_{}", names.len() + 1)),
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
fn resolve_name<'a>(name: &str, batch: &ColumnBatch, variables: &'a Variables) -> InputSource<'a> {
    match batch.names.iter().rposition(|candidate| candidate == name) {
        Some(index) => InputSource::Column(index),
        None => InputSource::Value(variables.get(name).unwrap_or(&Value::Missing)),
    }
}
fn resolve_extraction<'a>(
    extraction: &'a ExtractionStrategy,
    batch: &ColumnBatch,
    variables: &'a Variables,
) -> InputSource<'a> {
    match extraction {
        ExtractionStrategy::None => InputSource::None,
        ExtractionStrategy::Expression(Expression::Variable(path)) if simple_name(path).is_some() => {
            resolve_name(simple_name(path).unwrap(), batch, variables)
        }
        ExtractionStrategy::Expression(expression) => InputSource::Expression(expression),
        ExtractionStrategy::ColumnLookup(name) => resolve_name(name, batch, variables),
        ExtractionStrategy::RecordCapture => InputSource::RecordCapture,
    }
}

enum KeySource<'a> {
    Column(usize),
    Value(&'a Value),
    Path(&'a PathExpr),
}
fn resolve_key<'a>(path: &'a PathExpr, batch: &ColumnBatch, variables: &'a Variables) -> KeySource<'a> {
    if let Some(name) = simple_name(path) {
        match resolve_name(name, batch, variables) {
            InputSource::Column(index) => KeySource::Column(index),
            InputSource::Value(value) => KeySource::Value(value),
            _ => unreachable!(),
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
    // Only fallback expressions need row materialization. Reuse map nodes for a
    // stable schema while removing old names if a child changes its schema.
    if variables.len() != batch.names.len() || variables.keys().zip(&batch.names).any(|(left, right)| left != right) {
        variables.clear();
    }
    for (name, column) in batch.names.iter().zip(&batch.columns) {
        let value = BatchToRowAdapter::extract_value(column, row);
        if let Some(slot) = variables.get_mut(name) {
            *slot = value;
        } else {
            variables.insert(name.clone(), value);
        }
    }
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
                            let batch_sum = crate::simd::kernels::sum_i64_selected(data, &active);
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
                        if rows == batch.len {
                            for &v in data.iter().take(batch.len) {
                                *sum += v as f64;
                            }
                        } else {
                            for row in 0..batch.len {
                                if active.is_set(row) {
                                    *sum += data[row] as f64;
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
                    }
                    continue;
                }
                (AccumulatorState::Avg { sum, count }, TypedColumn::Float64 { data, .. }) => {
                    let rows = active.count_ones();
                    if rows > 0 {
                        if rows == batch.len {
                            for &v in data.iter().take(batch.len) {
                                *sum += v;
                            }
                        } else {
                            for row in 0..batch.len {
                                if active.is_set(row) {
                                    *sum += data[row];
                                }
                            }
                        }
                        *count = count
                            .checked_add(rows as u64)
                            .ok_or(AggregateError::CardinalityOverflow)?;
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
        reservation.resize(
            reservation
                .bytes()
                .saturating_sub(previous)
                .saturating_add(estimate_accumulator(accumulator)),
        )?;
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
) -> bool {
    match source {
        KeySource::Column(index) => cell_is_exact(&batch.columns[*index], row),
        KeySource::Value(value) => value_is_exact(value),
        KeySource::Path(_) => value_is_exact(&key_value(source, batch, row, variables, scope)),
    }
}

#[inline]
fn compare_encoded_key_at(
    mut key: &[u8],
    exact: Option<&[Value]>,
    key_idx: usize,
    other: &Value,
) -> StreamResult<std::cmp::Ordering> {
    if let Some(values) = exact {
        return Ok(compare_values(&values[key_idx], other));
    }
    for _ in 0..key_idx {
        skip_encoded_value(&mut key).ok_or_else(|| StreamError::General("corrupt encoded GROUP BY key".into()))?;
    }
    compare_encoded_value(&mut key, other).ok_or_else(|| StreamError::General("corrupt encoded GROUP BY key".into()))
}

#[inline]
fn compare_group_sort_col(
    col_idx: Option<usize>,
    key_columns: usize,
    key: &[u8],
    exact: Option<&[Value]>,
    accumulators: &[AccumulatorState],
    other: &Value,
) -> StreamResult<std::cmp::Ordering> {
    let Some(col) = col_idx else {
        return Ok(compare_values(&Value::Missing, other));
    };
    if col < key_columns {
        compare_encoded_key_at(key, exact, col, other)
    } else {
        Ok(accumulators[col - key_columns].compare_finalized(other)?)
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
    let mut columns = vec![Vec::with_capacity(total_rows); num_cols];
    for record in records {
        if record.to_variables().len() == num_cols {
            for (index, (_, value)) in record.into_tuples().into_iter().enumerate() {
                columns[index].push(value);
            }
        } else {
            let mut values = record.into_variables();
            for (index, name) in names.iter().enumerate() {
                let value = if names[index + 1..].contains(name) {
                    values.get(name).cloned().unwrap_or(Value::Missing)
                } else {
                    values.remove(name).unwrap_or(Value::Missing)
                };
                columns[index].push(value);
            }
        }
    }
    Some(ColumnBatch {
        columns: columns.into_iter().map(mixed_column).collect(),
        names: names.to_vec(),
        selection: SelectionVector::All,
        len: total_rows,
    })
}

pub(crate) fn estimate_accumulator(accumulator: &AccumulatorState) -> usize {
    let payload = match accumulator {
        AccumulatorState::Min(ext) | AccumulatorState::Max(ext) => ext.estimated_payload_bytes(),
        AccumulatorState::First(value) | AccumulatorState::Last(value) => value.as_ref().map_or(0, estimate_value),
        AccumulatorState::CountDistinct(set) => set.estimated_payload_bytes(),
        AccumulatorState::SumDistinct(state) | AccumulatorState::AvgDistinct(state) => state.estimated_payload_bytes(),
        AccumulatorState::GroupAs(values) => {
            values.capacity() * size_of::<Value>() + values.iter().map(estimate_value).sum::<usize>()
        }
        AccumulatorState::PercentileDisc(state) => {
            size_of::<crate::execution::types::PercentileDiscState>()
                + state.values.capacity() * size_of::<Value>()
                + state.values.iter().map(estimate_value).sum::<usize>()
        }
        AccumulatorState::ApproxCountDistinct(_) => 512,
        AccumulatorState::ApproxPercentile(state) => {
            size_of::<crate::execution::types::ApproxPercentileState>()
                + 100 * 32
                + state.buffer.capacity() * size_of::<Value>()
                + state.buffer.iter().map(estimate_value).sum::<usize>()
        }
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
