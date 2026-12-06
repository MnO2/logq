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
use crate::execution::memory::{MemoryReservation, MemoryTracker, estimate_batch, estimate_value};
use crate::execution::prefix_sort::{BoundedTopN, compare_values};
use crate::execution::stream::Record;
use crate::execution::types::{
    AccumulatorKind, AccumulatorState, AggregateDef, Expression, ExtractionStrategy, NamedAggregate, StreamError,
    StreamResult,
};
use crate::functions::FunctionRegistry;
use crate::simd::bitmap::Bitmap;
use crate::simd::selection::SelectionVector;
use crate::syntax::ast::{PathExpr, PathSegment};
use hashbrown::hash_table::Entry;
use ordered_float::OrderedFloat;
use std::hash::BuildHasher;
use std::mem::size_of;
use std::sync::{Arc, OnceLock};

#[cfg(any(feature = "bench-internals", test))]
#[path = "group_probe.rs"]
pub mod probe;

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
        }
    }

    pub(crate) fn with_memory_tracker(mut self, memory: MemoryTracker) -> Self {
        self.output_memory = MemoryReservation::new(memory.clone());
        self.memory = memory;
        self
    }

    /// Supports parallel worker-local partial aggregation for all eight verified
    /// mergeable aggregates (`COUNT(*)`, `COUNT`, `SUM`, `AVG`, family-partitioned
    /// `MIN`/`MAX`, `FIRST`, and `LAST`; see `groupAcc_chunks` in `lean/Logq/GroupMerge.lean`).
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
                ) && match &def.extraction {
                    ExtractionStrategy::None => true,
                    ExtractionStrategy::Expression(Expression::Variable(path)) => simple_name(path).is_some(),
                    _ => false,
                }
            })
    }

    pub(crate) fn consume_partial(mut self) -> StreamResult<PartialAggregateState> {
        self.consume_state()
    }

    fn consume_state(&mut self) -> StreamResult<PartialAggregateState> {
        let defs: Vec<_> = self.aggregates.iter().map(AggregateDef::from_named_aggregate).collect();
        let mut state = PartialAggregateState::new(
            self.schema.names.clone(),
            &defs,
            self.group_keys.is_empty(),
            self.memory.clone(),
        )?;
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
                    state.find_or_insert(hash, &key_bytes, &defs, || {
                        let exact = keys
                            .iter()
                            .all(|source| key_is_exact(source, &batch, row, &row_vars, &self.variables));
                        (!exact).then(|| {
                            keys.iter()
                                .map(|source| key_value(source, &batch, row, &row_vars, &self.variables))
                                .collect()
                        })
                    })?
                };
                let stride = state.stride;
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
                    update_charge(&mut state.reservation, accumulator, previous)?;
                }
            }
        }
        Ok(state)
    }
}

impl BatchStream for BatchGroupByOperator {
    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        if self.consumed {
            self.output_memory.resize(0)?;
            return Ok(None);
        }
        self.consumed = true;
        let state = match self.consume_state() {
            Ok(state) => state,
            Err(error) => {
                self.child.close();
                return Err(error);
            }
        };
        if state.len() == 0 {
            return Ok(None);
        }
        let (batch, reservation) = state.finish()?;
        self.output_memory = reservation;
        Ok(Some(batch))
    }
    fn schema(&self) -> &BatchSchema {
        &self.schema
    }
    fn close(&self) {
        self.child.close();
    }
}

/// The process's one seeded key hasher. Every state hashes with a copy of it, so that states
/// built by different workers can be merged by their stored hashes.
fn key_hasher() -> &'static hashbrown::DefaultHashBuilder {
    static HASHER: OnceLock<hashbrown::DefaultHashBuilder> = OnceLock::new();
    HASHER.get_or_init(Default::default)
}

#[cfg(test)]
thread_local! {
    static KEY_HASHES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The number of keys this thread has hashed.
#[cfg(test)]
fn key_hashes() -> usize {
    KEY_HASHES.with(|count| count.get())
}

const LOW_HALF: u64 = 0xffff_ffff;

/// A table entry: the high half of the group's key hash, and the group's index in the low
/// half. The table takes both the bucket and the tag of an entry from that high half
/// (`table_hash`), so a resize reads the entries alone, and a probe compares a key only
/// when 32 bits of its hash match.
#[derive(Clone, Copy)]
struct GroupSlot(u64);

impl GroupSlot {
    fn new(hash: u64, index: usize) -> Self {
        Self(hash & !LOW_HALF | index as u64)
    }
    fn index(self) -> usize {
        (self.0 & LOW_HALF) as usize
    }
    fn matches(self, hash: u64) -> bool {
        (self.0 ^ hash) & !LOW_HALF == 0
    }
}

/// hashbrown takes a bucket from the low bits of a hash and a tag from its top seven bits.
/// This puts the high half of a key hash in both places.
fn table_hash(hash: u64) -> u64 {
    hash & !LOW_HALF | hash >> 32
}

fn slot_hash(slot: &GroupSlot) -> u64 {
    table_hash(slot.0)
}

/// Group indices live in the low half of a table entry.
fn check_group_count(groups: usize) -> StreamResult<()> {
    if groups as u64 > LOW_HALF {
        return Err(StreamError::General(format!("GROUP BY exceeds {LOW_HALF} groups")));
    }
    Ok(())
}

/// Worker output owns its memory charge until merging or final output transfers
/// the retained state. Integer-only SUM uses exact i128 state; mixed/float SUM
/// and AVG accumulate in f64.
///
/// Groups are stored flat, in order of first occurrence. Group `g` has the stored hash
/// `hashes[g]`, the canonical key encoding that ends at `key_ends[g]` in `keys` (and starts
/// where group `g - 1`'s ends), and the accumulators `accumulators[g * stride..][..stride]`.
/// A key is kept once, as its encoding, and `finish` decodes the output values from it. Only
/// when the encoding does not reproduce the first row's key values (`key_is_exact`), as for
/// integral floats (`1.0`, `-0.0`, `0.0`), non-canonical NaNs, or a date-time offset, are
/// those values kept as well, in `exact_keys`.
pub(crate) struct PartialAggregateState {
    hasher: hashbrown::DefaultHashBuilder,
    table: hashbrown::HashTable<GroupSlot>,
    hashes: Vec<u64>,
    keys: Vec<u8>,
    key_ends: Vec<usize>,
    accumulators: Vec<AccumulatorState>,
    stride: usize,
    key_columns: usize,
    /// The first row's key values of each group that needs them, by ascending group index.
    exact_keys: Vec<(usize, Box<[Value]>)>,
    names: Vec<String>,
    reservation: MemoryReservation,
}

/// Group `group`'s encoded key in a flat key store.
fn stored_key<'a>(keys: &'a [u8], key_ends: &[usize], group: usize) -> &'a [u8] {
    let start = if group == 0 { 0 } else { key_ends[group - 1] };
    &keys[start..key_ends[group]]
}

impl PartialAggregateState {
    pub(crate) fn count_star(count: i128, output_name: String, memory: MemoryTracker) -> StreamResult<Self> {
        let count = u64::try_from(count).map_err(|_| crate::execution::types::AggregateError::CardinalityOverflow)?;
        let defs = [AggregateDef {
            kind: AccumulatorKind::CountStar,
            extraction: ExtractionStrategy::None,
            name: Some(output_name.clone()),
        }];
        let mut state = Self::new(vec![output_name], &defs, true, memory)?;
        state.accumulators[0] = AccumulatorState::CountStar(count);
        Ok(state)
    }

    fn new(names: Vec<String>, defs: &[AggregateDef], ungrouped: bool, memory: MemoryTracker) -> StreamResult<Self> {
        let mut state = Self {
            hasher: key_hasher().clone(),
            table: hashbrown::HashTable::new(),
            hashes: Vec::new(),
            keys: Vec::new(),
            key_ends: Vec::new(),
            accumulators: Vec::new(),
            stride: defs.len(),
            key_columns: names.len().saturating_sub(defs.len()),
            exact_keys: Vec::new(),
            names,
            reservation: MemoryReservation::new(memory),
        };
        if state.reservation.is_enabled() {
            state.reservation.add(
                size_of::<Self>()
                    + state
                        .names
                        .iter()
                        .map(|s| size_of::<String>() + s.capacity())
                        .sum::<usize>(),
            )?;
        }
        if ungrouped {
            let hash = state.hash_key(&[]);
            state.find_or_insert(hash, &[], defs, || None)?;
        }
        Ok(state)
    }

    /// Hash an encoded key (with the process's key hasher).
    fn hash_key(&self, bytes: &[u8]) -> u64 {
        #[cfg(test)]
        KEY_HASHES.with(|count| count.set(count.get() + 1));
        self.hasher.hash_one(bytes)
    }

    /// The number of groups.
    pub(crate) fn len(&self) -> usize {
        self.hashes.len()
    }

    /// Whether a SUM of this state has added a float. Such a sum is the result of float
    /// additions in the order its rows arrived, so merging it with another state's adds in a
    /// different association than one pass over all the rows; a SUM of integers only is exact
    /// (`i128`) and merges to the same total in any partition (`Acc.foldAcc_sum_intOnly_append`).
    pub(crate) fn has_float_sum(&self) -> bool {
        self.accumulators.iter().any(|accumulator| {
            matches!(
                accumulator,
                AccumulatorState::Sum(crate::execution::types::SumState::Float(_))
            )
        })
    }

    /// Whether worker-local states of these aggregates merge to exactly the result of one pass
    /// in input order, provided no SUM adds a float ([`Self::has_float_sum`]): every mergeable
    /// aggregate but AVG, which always accumulates in `f64`.
    pub(crate) fn merges_exactly_without_float_sums(aggregates: &[NamedAggregate]) -> bool {
        aggregates
            .iter()
            .all(|aggregate| !matches!(AggregateDef::from_named_aggregate(aggregate).kind, AccumulatorKind::Avg))
    }

    /// The index of the group with this encoded key, found with one probe. For a new group,
    /// `exact` gives the first row's key values if the encoding does not reproduce them. A new
    /// group is added only once its memory charge succeeds.
    fn find_or_insert(
        &mut self,
        hash: u64,
        bytes: &[u8],
        defs: &[AggregateDef],
        exact: impl FnOnce() -> Option<Box<[Value]>>,
    ) -> StreamResult<usize> {
        let entry = self.table.entry(
            table_hash(hash),
            |slot| slot.matches(hash) && stored_key(&self.keys, &self.key_ends, slot.index()) == bytes,
            slot_hash,
        );
        match entry {
            Entry::Occupied(entry) => Ok(entry.get().index()),
            Entry::Vacant(entry) => {
                let index = self.hashes.len();
                check_group_count(index)?;
                let exact = exact();
                let first = self.accumulators.len();
                self.accumulators
                    .extend(defs.iter().map(|def| AccumulatorState::new(&def.kind)));
                if self.reservation.is_enabled() {
                    let charge = estimate_group(bytes.len(), &self.accumulators[first..], exact.as_deref());
                    if let Err(error) = self.reservation.add(charge) {
                        self.accumulators.truncate(first);
                        return Err(error);
                    }
                }
                entry.insert(GroupSlot::new(hash, index));
                self.hashes.push(hash);
                self.keys.extend_from_slice(bytes);
                self.key_ends.push(self.keys.len());
                if let Some(values) = exact {
                    self.exact_keys.push((index, values));
                }
                Ok(index)
            }
        }
    }

    pub(crate) fn merge(&mut self, mut later: Self) -> StreamResult<()> {
        // Move ownership; no finalized values or cloned group payloads cross the
        // queue. Release the donor charge before charging transferred storage.
        later.reservation.resize(0)?;
        let stride = self.stride;
        // Room for the case where every later group is new: the table never grows during
        // the merge, and each later group is found or placed with one probe by its stored hash.
        self.table.reserve(later.len(), slot_hash);
        self.hashes.reserve(later.len());
        self.key_ends.reserve(later.len());
        self.keys.reserve(later.keys.len());
        self.accumulators.reserve(later.accumulators.len());
        let mut later_exact = later.exact_keys.into_iter().peekable();
        let mut later_accumulators = later.accumulators.into_iter();
        let mut start = 0;
        for (group, (&hash, &end)) in later.hashes.iter().zip(&later.key_ends).enumerate() {
            let bytes = &later.keys[start..end];
            start = end;
            let exact = later_exact
                .next_if(|(index, _)| *index == group)
                .map(|(_, values)| values);
            let entry = self.table.entry(
                table_hash(hash),
                |slot| slot.matches(hash) && stored_key(&self.keys, &self.key_ends, slot.index()) == bytes,
                slot_hash,
            );
            match entry {
                Entry::Occupied(entry) => {
                    let index = entry.get().index();
                    let earlier = &mut self.accumulators[index * stride..(index + 1) * stride];
                    let charge_enabled = self.reservation.is_enabled();
                    for (left, right) in earlier.iter_mut().zip(later_accumulators.by_ref().take(stride)) {
                        let before = if charge_enabled { estimate_accumulator(left) } else { 0 };
                        merge_accumulator(left, right)?;
                        if charge_enabled {
                            update_charge(&mut self.reservation, left, before)?;
                        }
                    }
                }
                Entry::Vacant(entry) => {
                    let index = self.hashes.len();
                    check_group_count(index)?;
                    let first = self.accumulators.len();
                    self.accumulators.extend(later_accumulators.by_ref().take(stride));
                    if self.reservation.is_enabled() {
                        let charge = estimate_group(bytes.len(), &self.accumulators[first..], exact.as_deref());
                        if let Err(error) = self.reservation.add(charge) {
                            self.accumulators.truncate(first);
                            return Err(error);
                        }
                    }
                    entry.insert(GroupSlot::new(hash, index));
                    self.hashes.push(hash);
                    self.keys.extend_from_slice(bytes);
                    self.key_ends.push(self.keys.len());
                    if let Some(values) = exact {
                        self.exact_keys.push((index, values));
                    }
                }
            }
        }
        Ok(())
    }

    pub(crate) fn finish(mut self) -> StreamResult<(ColumnBatch, MemoryReservation)> {
        let len = self.len();
        let mut columns: Vec<Vec<Value>> = (0..self.names.len()).map(|_| Vec::with_capacity(len)).collect();
        // Finalization can clone retained payload (e.g. GROUP AS); account for
        // output together with still-live state, then release the state charge.
        let retained_bytes = self.reservation.bytes();
        let (key_columns, aggregate_columns) = columns.split_at_mut(self.key_columns);
        let mut exact = std::mem::take(&mut self.exact_keys).into_iter().peekable();
        let mut start = 0;
        for (group, &end) in self.key_ends.iter().enumerate() {
            let exact_values = exact.next_if(|(index, _)| *index == group).map(|(_, values)| values);
            push_key(key_columns, &self.keys[start..end], exact_values)?;
            start = end;
            let accumulators = &mut self.accumulators[group * self.stride..(group + 1) * self.stride];
            for (column, accumulator) in aggregate_columns.iter_mut().zip(accumulators) {
                column.push(accumulator.finalize()?);
            }
        }
        let batch = ColumnBatch {
            columns: columns.into_iter().map(mixed_column).collect(),
            names: self.names,
            selection: SelectionVector::All,
            len,
        };
        if self.reservation.is_enabled() {
            let output_bytes = estimate_batch(&batch);
            self.reservation.resize(retained_bytes.saturating_add(output_bytes))?;
            self.table = hashbrown::HashTable::new();
            self.keys = Vec::new();
            self.accumulators = Vec::new();
            self.reservation.resize(output_bytes)?;
        }
        Ok((batch, self.reservation))
    }

    fn accumulators_of(&self, group: usize) -> &[AccumulatorState] {
        &self.accumulators[group * self.stride..(group + 1) * self.stride]
    }

    /// Merge chunk states in task order and finish them: the groups, order and values of
    /// merging each state into the first one with `merge` and calling `finish`, as non-empty
    /// batches in order, each with its own memory charge. From `min_groups` groups in all
    /// (normally `PARALLEL_MERGE_MIN_GROUPS`) and with more than one thread, the merge is
    /// partitioned and parallel (`finish_partitioned`).
    pub(crate) fn finish_merged(
        states: Vec<Self>,
        threads: usize,
        min_groups: usize,
    ) -> StreamResult<Vec<(ColumnBatch, MemoryReservation)>> {
        Self::finish_merged_with_top_n(states, threads, min_groups, None).map(|(batches, _)| batches)
    }

    /// Merge chunk states in task order and finish them, optionally fusing zero-allocation
    /// borrowed-key Top-N pruning directly into each segment (`topN_partitioned_groupAcc` in
    /// `lean/Logq/GroupMerge.lean`).
    ///
    /// Returns `(batches, fused)` where `fused` is `true` when `top_n` was applied during
    /// finalization (so the caller does not need a second post-finalization `prune_top_n` pass).
    pub(crate) fn finish_merged_with_top_n(
        states: Vec<Self>,
        threads: usize,
        min_groups: usize,
        top_n: Option<&TopNPruneSpec>,
    ) -> StreamResult<(Vec<(ColumnBatch, MemoryReservation)>, bool)> {
        let groups: usize = states.iter().map(Self::len).sum();
        let fused_cols = top_n.and_then(|spec| {
            states
                .iter()
                .find(|s| !s.accumulators.is_empty())
                .or_else(|| states.first())
                .and_then(|s| s.resolve_fused_top_n(spec))
        });
        if threads > 1 && states.len() > 1 && groups >= min_groups {
            let fused = top_n.zip(fused_cols.as_deref());
            let batches = Self::finish_partitioned_with_top_n(states, threads, fused)?;
            return Ok((batches, fused.is_some()));
        }
        let mut states = states.into_iter();
        let Some(mut merged) = states.next() else {
            return Ok((Vec::new(), top_n.is_some()));
        };
        for state in states {
            merged.merge(state)?;
        }
        if let (Some(spec), Some(sort_cols)) = (top_n, fused_cols.as_deref()) {
            if merged.len() > spec.limit {
                return Ok((merged.finish_top_n(spec, sort_cols)?.into_iter().collect(), true));
            }
            let (batch, reservation) = merged.finish()?;
            return Ok((
                if batch.len == 0 {
                    Vec::new()
                } else {
                    vec![(batch, reservation)]
                },
                true,
            ));
        }
        let (batch, reservation) = merged.finish()?;
        Ok((
            if batch.len == 0 {
                Vec::new()
            } else {
                vec![(batch, reservation)]
            },
            false,
        ))
    }

    /// Resolve `spec` to output column indices when every sort key is a simple column name
    /// and every accumulator supports zero-alloc borrowed comparison & immutable finalization.
    fn resolve_fused_top_n(&self, spec: &TopNPruneSpec) -> Option<Vec<Option<usize>>> {
        if !spec
            .sort_columns
            .iter()
            .all(|path| matches!(path.path_segments.as_slice(), [PathSegment::AttrName(_)]))
        {
            return None;
        }
        if !self.accumulators.is_empty()
            && !self.accumulators[..self.stride]
                .iter()
                .all(AccumulatorState::supports_borrowed_compare)
        {
            return None;
        }
        Some(
            spec.sort_columns
                .iter()
                .map(|path| match path.path_segments.first() {
                    Some(PathSegment::AttrName(name)) => self.names.iter().rposition(|column| column == name),
                    _ => None,
                })
                .collect(),
        )
    }

    /// Fused single-state finalization + zero-allocation lazy Top-N pruning.
    fn finish_top_n(
        mut self,
        spec: &TopNPruneSpec,
        sort_cols: &[Option<usize>],
    ) -> StreamResult<Option<(ColumnBatch, MemoryReservation)>> {
        let len = self.len();
        if len == 0 {
            return Ok(None);
        }
        let stride = self.stride;
        let key_columns = self.key_columns;
        let tracker = self.reservation.tracker();
        let mut top_n = BoundedTopN::new(spec.limit, spec.sort_columns.clone(), spec.orderings.clone());
        let mut top_n_charge = MemoryReservation::new(tracker.clone());
        let track_memory = top_n_charge.is_enabled();
        let mut exact = std::mem::take(&mut self.exact_keys).into_iter().peekable();
        let mut start = 0;
        for (group, &end) in self.key_ends.iter().enumerate() {
            let key = &self.keys[start..end];
            start = end;
            let exact_values = exact.next_if(|(index, _)| *index == group).map(|(_, values)| values);
            let accumulators = &self.accumulators[group * stride..(group + 1) * stride];
            for accumulator in accumulators {
                accumulator.validate_finalize()?;
            }
            let exact_ref = exact_values.as_deref();
            let admitted = top_n.try_push_lazy_with(
                |sort_idx, other| {
                    compare_group_sort_col(sort_cols[sort_idx], key_columns, key, exact_ref, accumulators, other)
                },
                || materialize_group_record(&self.names, key_columns, key, exact_ref, accumulators),
            )?;
            if track_memory && admitted {
                top_n_charge.resize(top_n.estimated_bytes())?;
            }
        }
        let Some(batch) = records_to_batch(&self.names, top_n.finish()) else {
            return Ok(None);
        };
        let mut reservation = MemoryReservation::new(tracker);
        if reservation.is_enabled() {
            reservation.add(estimate_batch(&batch))?;
        }
        drop(top_n_charge);
        Ok(Some((batch, reservation)))
    }

    /// The partitioned merge, as `groupAcc_chunks_partitioned` in `lean/Logq/GroupMerge.lean`
    /// models it. Every key belongs to a partition chosen by bits of its stored hash. Each
    /// partition, in parallel, merges its groups of every chunk state in task order: the first
    /// group of a key becomes its owner and stays where it is, and only an owner whose key
    /// recurs gets a merged copy of its accumulators (`merge_partition`). Then each chunk
    /// state, in parallel, emits its owners in its own group order, which in task order is the
    /// order of first occurrence (`finish_segment`), optionally fused with per-segment Top-N
    /// pruning (`topN_partitioned_groupAcc`).
    fn finish_partitioned_with_top_n(
        states: Vec<Self>,
        threads: usize,
        top_n: Option<(&TopNPruneSpec, &[Option<usize>])>,
    ) -> StreamResult<Vec<(ColumnBatch, MemoryReservation)>> {
        let tracker = states[0].reservation.tracker();
        let partitions = threads * 4;
        let mut index_charge = MemoryReservation::new(tracker.clone());
        if index_charge.is_enabled() {
            let groups: usize = states.iter().map(Self::len).sum();
            index_charge.add((groups + states.len() * (partitions + 1)) * size_of::<u32>())?;
        }
        let indexes = run_parallel(threads, (0..states.len()).collect(), |_, task| {
            Ok(PartitionIndex::new(&states[task].hashes, partitions))
        })?;
        let merges = run_parallel(threads, (0..partitions).collect(), |_, partition| {
            merge_partition(&states, &indexes, partition, &tracker)
        })?;
        drop(indexes);
        drop(index_charge);
        let segments = run_parallel(threads, states, |task, state| match top_n {
            Some((spec, sort_cols)) => state.finish_segment_top_n(task, &merges, spec, sort_cols),
            None => state.finish_segment(task, &merges),
        })?;
        Ok(segments.into_iter().flatten().collect())
    }

    /// Fused segment finalization + zero-allocation lazy Top-N pruning (`topN_partitioned_groupAcc`
    /// in `lean/Logq/GroupMerge.lean`). Streams `self.keys` and `self.accumulators` sequentially
    /// in group order, compares against the cached worst heap key with zero heap allocations on
    /// rejected rows, and materializes only the few groups admitted into the bounded heap.
    fn finish_segment_top_n(
        mut self,
        task: usize,
        merges: &[PartitionMerge],
        spec: &TopNPruneSpec,
        sort_cols: &[Option<usize>],
    ) -> StreamResult<Option<(ColumnBatch, MemoryReservation)>> {
        let mut owners: Vec<_> = merges
            .iter()
            .map(|merge| merge.owners_of(task).iter().peekable())
            .collect();
        let len: usize = owners.iter().map(|owners| owners.len()).sum();
        if len == 0 {
            return Ok(None);
        }
        if len <= spec.limit {
            drop(owners);
            return self.finish_segment(task, merges);
        }
        let stride = self.stride;
        let key_columns = self.key_columns;
        let tracker = self.reservation.tracker();
        let mut top_n = BoundedTopN::new(spec.limit, spec.sort_columns.clone(), spec.orderings.clone());
        let mut top_n_charge = MemoryReservation::new(tracker.clone());
        let track_memory = top_n_charge.is_enabled();
        let mut exact = std::mem::take(&mut self.exact_keys).into_iter().peekable();
        let mut start = 0;
        for (group, (&hash, &end)) in self.hashes.iter().zip(&self.key_ends).enumerate() {
            let key = &self.keys[start..end];
            start = end;
            let exact_values = exact.next_if(|(index, _)| *index == group).map(|(_, values)| values);
            let partition = partition_of(hash, merges.len());
            let Some(&owner) = owners[partition].next_if(|owner| owner.group as usize == group) else {
                continue;
            };
            let accumulators: &[AccumulatorState] = if owner.merged == UNMERGED {
                &self.accumulators[group * stride..(group + 1) * stride]
            } else {
                let merged = owner.merged as usize;
                &merges[partition].merged[merged * stride..(merged + 1) * stride]
            };
            for accumulator in accumulators {
                accumulator.validate_finalize()?;
            }
            let exact_ref = exact_values.as_deref();
            let admitted = top_n.try_push_lazy_with(
                |sort_idx, other| {
                    compare_group_sort_col(sort_cols[sort_idx], key_columns, key, exact_ref, accumulators, other)
                },
                || materialize_group_record(&self.names, key_columns, key, exact_ref, accumulators),
            )?;
            if track_memory && admitted {
                top_n_charge.resize(top_n.estimated_bytes())?;
            }
        }
        debug_assert!(owners.iter_mut().all(|owners| owners.next().is_none()));
        let Some(batch) = records_to_batch(&self.names, top_n.finish()) else {
            return Ok(None);
        };
        let mut reservation = MemoryReservation::new(tracker);
        if reservation.is_enabled() {
            reservation.add(estimate_batch(&batch))?;
        }
        drop(top_n_charge);
        Ok(Some((batch, reservation)))
    }

    /// This chunk state's share of the partitioned output: its groups that own their key, in
    /// group order, with the merged accumulators of the owners whose key recurs.
    fn finish_segment(
        mut self,
        task: usize,
        merges: &[PartitionMerge],
    ) -> StreamResult<Option<(ColumnBatch, MemoryReservation)>> {
        // The owners of this task in each partition, in group order.
        let mut owners: Vec<_> = merges
            .iter()
            .map(|merge| merge.owners_of(task).iter().peekable())
            .collect();
        let len: usize = owners.iter().map(|owners| owners.len()).sum();
        if len == 0 {
            return Ok(None);
        }
        let stride = self.stride;
        let mut columns: Vec<Vec<Value>> = (0..self.names.len()).map(|_| Vec::with_capacity(len)).collect();
        let (key_columns, aggregate_columns) = columns.split_at_mut(self.key_columns);
        let mut exact = std::mem::take(&mut self.exact_keys).into_iter().peekable();
        let mut start = 0;
        for (group, (&hash, &end)) in self.hashes.iter().zip(&self.key_ends).enumerate() {
            let key = &self.keys[start..end];
            start = end;
            let exact_values = exact.next_if(|(index, _)| *index == group).map(|(_, values)| values);
            let partition = partition_of(hash, merges.len());
            let Some(&owner) = owners[partition].next_if(|owner| owner.group as usize == group) else {
                // A later occurrence of a key that an earlier task owns.
                continue;
            };
            push_key(key_columns, key, exact_values)?;
            if owner.merged == UNMERGED {
                let accumulators = &mut self.accumulators[group * stride..(group + 1) * stride];
                for (column, accumulator) in aggregate_columns.iter_mut().zip(accumulators) {
                    column.push(accumulator.finalize()?);
                }
            } else {
                let merged = owner.merged as usize;
                let accumulators = &merges[partition].merged[merged * stride..(merged + 1) * stride];
                for (column, accumulator) in aggregate_columns.iter_mut().zip(accumulators) {
                    let value = if accumulator.supports_borrowed_compare() {
                        accumulator.finalize_immutable()?
                    } else {
                        accumulator.clone().finalize()?
                    };
                    column.push(value);
                }
            }
        }
        debug_assert!(owners.iter_mut().all(|owners| owners.next().is_none()));
        let batch = ColumnBatch {
            columns: columns.into_iter().map(mixed_column).collect(),
            names: self.names.clone(),
            selection: SelectionVector::All,
            len,
        };
        // Charge the output while this state's charge is still held; dropping the state
        // releases its charge.
        let mut reservation = MemoryReservation::new(self.reservation.tracker());
        if reservation.is_enabled() {
            reservation.add(estimate_batch(&batch))?;
        }
        Ok(Some((batch, reservation)))
    }
}

/// With an `ORDER BY … LIMIT` consumer directly above, prune each merged GROUP BY output
/// batch to the first `limit` rows of the batch's own stable sort, in parallel
/// ([`PartialAggregateState::finish_merged_with_top_n`], the pipeline's aggregate sink).
pub(crate) struct TopNPruneSpec {
    pub(crate) sort_columns: Vec<PathExpr>,
    pub(crate) orderings: Vec<crate::execution::types::Ordering>,
    pub(crate) limit: usize,
}

/// From this many groups in all chunk states, `finish_merged` merges partitions in parallel.
pub(crate) const PARALLEL_MERGE_MIN_GROUPS: usize = 1 << 16;

/// The partition of a key hash: the low half of the hash scaled to `0..partitions`. Table
/// entries keep only the high half, so each partition's table sees well-mixed hashes.
fn partition_of(hash: u64, partitions: usize) -> usize {
    (((hash & LOW_HALF) * partitions as u64) >> 32) as usize
}

/// One chunk state's group indices, by partition, each partition's in group order.
struct PartitionIndex {
    starts: Vec<u32>,
    groups: Vec<u32>,
}

impl PartitionIndex {
    fn new(hashes: &[u64], partitions: usize) -> Self {
        let mut starts = vec![0u32; partitions + 1];
        for &hash in hashes {
            starts[partition_of(hash, partitions) + 1] += 1;
        }
        for partition in 0..partitions {
            starts[partition + 1] += starts[partition];
        }
        let mut next = starts.clone();
        let mut groups = vec![0u32; hashes.len()];
        for (group, &hash) in hashes.iter().enumerate() {
            let slot = &mut next[partition_of(hash, partitions)];
            groups[*slot as usize] = group as u32;
            *slot += 1;
        }
        Self { starts, groups }
    }

    fn of(&self, partition: usize) -> &[u32] {
        &self.groups[self.starts[partition] as usize..self.starts[partition + 1] as usize]
    }
}

/// The first group of a key in task order: its task and its index in that task's state, and
/// the position of its merged accumulators if its key recurs in a later task.
#[derive(Clone, Copy)]
struct Owner {
    task: u32,
    group: u32,
    merged: u32,
}

const UNMERGED: u32 = u32::MAX;

/// One partition's merge: the owners of its keys, in task and group order, and the merged
/// accumulators of the owners whose key recurs.
struct PartitionMerge {
    owners: Vec<Owner>,
    /// Where each task's owners end in `owners`.
    task_ends: Vec<usize>,
    merged: Vec<AccumulatorState>,
    _reservation: MemoryReservation,
}

impl PartitionMerge {
    fn owners_of(&self, task: usize) -> &[Owner] {
        let start = if task == 0 { 0 } else { self.task_ends[task - 1] };
        &self.owners[start..self.task_ends[task]]
    }
}

/// Merge one partition's groups of every chunk state, task by task, as `merge` would: a key's
/// first group becomes its owner, and later groups of the key are merged into a copy of the
/// owner's accumulators. The states are not changed.
fn merge_partition(
    states: &[PartialAggregateState],
    indexes: &[PartitionIndex],
    partition: usize,
    tracker: &MemoryTracker,
) -> StreamResult<PartitionMerge> {
    let stride = states[0].stride;
    let candidates: usize = indexes.iter().map(|index| index.of(partition).len()).sum();
    let mut reservation = MemoryReservation::new(tracker.clone());
    if reservation.is_enabled() {
        reservation.add(
            candidates * (size_of::<Owner>() + 3 * (size_of::<GroupSlot>() + 1)) + states.len() * size_of::<usize>(),
        )?;
    }
    let mut table = hashbrown::HashTable::with_capacity(candidates);
    let mut owners: Vec<Owner> = Vec::with_capacity(candidates);
    let mut task_ends = Vec::with_capacity(states.len());
    let mut merged: Vec<AccumulatorState> = Vec::new();
    let mut merged_groups = 0;
    for (task, (state, index)) in states.iter().zip(indexes).enumerate() {
        for &group in index.of(partition) {
            let group = group as usize;
            let hash = state.hashes[group];
            let entry = table.entry(
                table_hash(hash),
                |slot: &GroupSlot| {
                    if !slot.matches(hash) {
                        return false;
                    }
                    let owner = owners[slot.index()];
                    let first = &states[owner.task as usize];
                    stored_key(&first.keys, &first.key_ends, owner.group as usize)
                        == stored_key(&state.keys, &state.key_ends, group)
                },
                slot_hash,
            );
            match entry {
                Entry::Occupied(entry) => {
                    let owner = &mut owners[entry.get().index()];
                    if owner.merged == UNMERGED {
                        let first = states[owner.task as usize].accumulators_of(owner.group as usize);
                        if reservation.is_enabled() {
                            reservation.add(estimate_group(0, first, None))?;
                        }
                        owner.merged = merged_groups;
                        merged_groups += 1;
                        merged.extend_from_slice(first);
                    }
                    let copy = owner.merged as usize;
                    let earlier = &mut merged[copy * stride..(copy + 1) * stride];
                    let charge_enabled = reservation.is_enabled();
                    for (left, right) in earlier.iter_mut().zip(state.accumulators_of(group)) {
                        let before = if charge_enabled { estimate_accumulator(left) } else { 0 };
                        merge_accumulator(left, right.clone())?;
                        if charge_enabled {
                            update_charge(&mut reservation, left, before)?;
                        }
                    }
                }
                Entry::Vacant(entry) => {
                    check_group_count(owners.len())?;
                    entry.insert(GroupSlot::new(hash, owners.len()));
                    owners.push(Owner {
                        task: task as u32,
                        group: group as u32,
                        merged: UNMERGED,
                    });
                }
            }
        }
        task_ends.push(owners.len());
    }
    Ok(PartitionMerge {
        owners,
        task_ends,
        merged,
        _reservation: reservation,
    })
}

/// Run `run(index, job)` for every job on up to `threads` scoped threads, taking jobs in
/// order. The results in job order; or, if a job fails, the error of the first job that
/// failed, after the jobs already running have finished.
pub(crate) fn run_parallel<J: Send, T: Send>(
    threads: usize,
    jobs: Vec<J>,
    run: impl Fn(usize, J) -> StreamResult<T> + Sync,
) -> StreamResult<Vec<T>> {
    let count = jobs.len();
    let queue = std::sync::Mutex::new(jobs.into_iter().enumerate());
    let failed = std::sync::atomic::AtomicBool::new(false);
    let finished: Vec<_> = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..threads.clamp(1, count.max(1)))
            .map(|_| {
                scope.spawn(|| {
                    let mut done = Vec::new();
                    while !failed.load(std::sync::atomic::Ordering::Relaxed) {
                        let Some((index, job)) = queue.lock().unwrap().next() else {
                            break;
                        };
                        let result = run(index, job);
                        if result.is_err() {
                            failed.store(true, std::sync::atomic::Ordering::Relaxed);
                        }
                        done.push((index, result));
                    }
                    done
                })
            })
            .collect();
        workers.into_iter().map(|worker| worker.join()).collect()
    });
    let mut results: Vec<Option<StreamResult<T>>> = (0..count).map(|_| None).collect();
    for done in finished {
        let done = done.map_err(|_| StreamError::General("parallel GROUP BY merge panicked".into()))?;
        for (index, result) in done {
            results[index] = Some(result);
        }
    }
    // Jobs are taken in order, so every job before a failed one has a result.
    results
        .into_iter()
        .map(|result| result.unwrap_or_else(|| Err(StreamError::General("parallel GROUP BY merge stopped".into()))))
        .collect()
}

/// Append one group's key values to the key columns: its exact first-row values if the group
/// kept them, else the values decoded from its encoded key.
fn push_key(columns: &mut [Vec<Value>], mut key: &[u8], exact: Option<Box<[Value]>>) -> StreamResult<()> {
    match exact {
        Some(values) => {
            for (column, value) in columns.iter_mut().zip(values) {
                column.push(value);
            }
        }
        None => {
            for column in columns.iter_mut() {
                let value = decode_value(&mut key)
                    .ok_or_else(|| StreamError::General("GROUP BY key could not be decoded".into()))?;
                column.push(value);
            }
        }
    }
    Ok(())
}

/// A `Mixed` column with its NULL and MISSING masks.
fn mixed_column(data: Vec<Value>) -> TypedColumn {
    let len = data.len();
    let mut null = Bitmap::all_set(len);
    let mut missing = Bitmap::all_set(len);
    for (row, value) in data.iter().enumerate() {
        match value {
            Value::Null => null.unset(row),
            Value::Missing => missing.unset(row),
            _ => {}
        }
    }
    TypedColumn::Mixed { data, null, missing }
}

fn merge_accumulator(left: &mut AccumulatorState, right: AccumulatorState) -> StreamResult<()> {
    use crate::execution::types::AggregateError;
    match (left, right) {
        (AccumulatorState::Count(a), AccumulatorState::Count(b))
        | (AccumulatorState::CountStar(a), AccumulatorState::CountStar(b)) => {
            *a = a.checked_add(b).ok_or(AggregateError::CardinalityOverflow)?;
        }
        (AccumulatorState::Sum(a), AccumulatorState::Sum(b)) => {
            a.merge(b)?;
        }
        (
            AccumulatorState::Avg { sum, count },
            AccumulatorState::Avg {
                sum: other_sum,
                count: other_count,
            },
        ) => {
            *sum += other_sum;
            *count = count
                .checked_add(other_count)
                .ok_or(AggregateError::CardinalityOverflow)?;
        }
        (AccumulatorState::Min(a), AccumulatorState::Min(b)) => a.merge_from(b, false),
        (AccumulatorState::Max(a), AccumulatorState::Max(b)) => a.merge_from(b, true),
        (AccumulatorState::First(a), AccumulatorState::First(b)) => {
            if a.is_none() {
                *a = b;
            }
        }
        (AccumulatorState::Last(a), AccumulatorState::Last(b)) => {
            if b.is_some() {
                *a = b;
            }
        }
        _ => unreachable!("parallel planning only permits Count/Sum/Avg/Min/Max/First/Last"),
    }
    Ok(())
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

fn masks(column: &TypedColumn) -> (&Bitmap, &Bitmap) {
    match column {
        TypedColumn::Int64 { null, missing, .. }
        | TypedColumn::Float64 { null, missing, .. }
        | TypedColumn::Boolean { null, missing, .. }
        | TypedColumn::Utf8 { null, missing, .. }
        | TypedColumn::DictUtf8 { null, missing, .. }
        | TypedColumn::DateTime { null, missing, .. }
        | TypedColumn::Mixed { null, missing, .. } => (null, missing),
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
            let (null, missing) = masks(column);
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
    let (null, missing) = masks(column);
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

fn encode_bytes(bytes: &[u8], out: &mut Vec<u8>) {
    out.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
    out.extend_from_slice(bytes);
}
/// Canonical numeric key encoding for Float64: any float mathematically equal to an
/// Int64 (including `-0.0` and `0.0`) encodes identically to that Int64 under tag `0`;
/// all other floats encode under tag `1` with canonical NaN bits.
#[inline]
fn encode_float(value: f64, out: &mut Vec<u8>) {
    if let Some(exact_int) = crate::common::types::f64_to_exact_i64(value) {
        out.push(0);
        out.extend_from_slice(&exact_int.to_le_bytes());
    } else {
        out.push(1);
        out.extend_from_slice(&crate::common::types::canonical_f64_bits(value).to_le_bytes());
    }
}
fn encode_string(bytes: &[u8], out: &mut Vec<u8>) {
    out.push(3);
    if bytes.is_ascii() {
        encode_bytes(bytes, out);
    } else {
        encode_bytes(String::from_utf8_lossy(bytes).as_bytes(), out);
    }
}
/// Append the GROUP BY (and DISTINCT) key encoding of one cell: equal encodings exactly when the
/// extracted `Value`s are equal. Inlined into both per-row loops, as it was into GROUP BY's alone.
#[inline]
pub(crate) fn encode_column(column: &TypedColumn, row: usize, out: &mut Vec<u8>) {
    let (null, missing) = masks(column);
    if !missing.is_set(row) {
        out.push(8);
        return;
    }
    if !null.is_set(row) {
        out.push(4);
        return;
    }
    match column {
        TypedColumn::Int64 { data, .. } => {
            out.push(0);
            out.extend_from_slice(&data[row].to_le_bytes());
        }
        TypedColumn::Float64 { data, .. } => encode_float(data[row], out),
        TypedColumn::Boolean { data, .. } => {
            out.push(2);
            out.push(data.is_set(row) as u8);
        }
        TypedColumn::Utf8 { data, offsets, .. } => {
            encode_string(&data[offsets[row] as usize..offsets[row + 1] as usize], out)
        }
        TypedColumn::DictUtf8 {
            dict_data,
            dict_offsets,
            codes,
            ..
        } => {
            let code = codes[row] as usize;
            encode_string(
                &dict_data[dict_offsets[code] as usize..dict_offsets[code + 1] as usize],
                out,
            );
        }
        TypedColumn::Mixed { data, .. } => encode_value(&data[row], out),
        TypedColumn::DateTime { .. } => encode_value(&BatchToRowAdapter::extract_value(column, row), out),
    }
}
fn encode_value(value: &Value, out: &mut Vec<u8>) {
    match value {
        Value::Int(value) => {
            out.push(0);
            out.extend_from_slice(&value.to_le_bytes());
        }
        Value::Float(value) => encode_float(value.0, out),
        Value::Boolean(value) => {
            out.push(2);
            out.push(*value as u8);
        }
        Value::String(value) => encode_string(value.as_bytes(), out),
        Value::Null => out.push(4),
        Value::DateTime(value) => {
            out.push(5);
            out.extend_from_slice(&value.timestamp().to_le_bytes());
            out.extend_from_slice(&value.timestamp_subsec_nanos().to_le_bytes());
        }
        Value::HttpRequest(value) => {
            out.push(6);
            encode_bytes(value.http_method.as_bytes(), out);
            encode_bytes(value.url_raw.as_bytes(), out);
            encode_bytes(value.http_version.as_bytes(), out);
        }
        Value::Host(value) => {
            out.push(7);
            encode_bytes(value.hostname.as_bytes(), out);
            out.extend_from_slice(&value.port.to_le_bytes());
        }
        Value::Missing => out.push(8),
        // LinkedHashMap equality includes insertion order, as does this key.
        Value::Object(values) => {
            out.push(9);
            out.extend_from_slice(&(values.len() as u64).to_le_bytes());
            for (name, value) in values.iter() {
                encode_bytes(name.as_bytes(), out);
                encode_value(value, out);
            }
        }
        Value::Array(values) => {
            out.push(10);
            out.extend_from_slice(&(values.len() as u64).to_le_bytes());
            for value in values {
                encode_value(value, out);
            }
        }
    }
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
fn cell_is_exact(column: &TypedColumn, row: usize) -> bool {
    let (null, missing) = masks(column);
    if !missing.is_set(row) || !null.is_set(row) {
        return true;
    }
    match column {
        TypedColumn::Float64 { data, .. } => float_is_exact(data[row]),
        TypedColumn::Mixed { data, .. } => value_is_exact(&data[row]),
        // A string column's key holds the same lossy UTF-8 conversion that its values show,
        // and a date-time column holds UTC instants.
        _ => true,
    }
}
fn value_is_exact(value: &Value) -> bool {
    match value {
        Value::Int(_) | Value::Boolean(_) | Value::String(_) | Value::Null | Value::Missing => true,
        Value::Float(value) => float_is_exact(value.0),
        Value::DateTime(value) => {
            value.offset().local_minus_utc() == 0
                && chrono::DateTime::from_timestamp(value.timestamp(), value.timestamp_subsec_nanos()).is_some()
        }
        Value::HttpRequest(_) | Value::Host(_) | Value::Object(_) | Value::Array(_) => false,
    }
}
/// Returns `true` iff `decode_value` reproduces this exact `Value::Float` (same variant
/// and exact bit pattern). Integral floats in the Int64 range encode under tag `0` (so
/// they share a key with Int64) and must record `exact_keys` to preserve the `Float`
/// first-occurrence representative; non-canonical NaNs also record `exact_keys`.
fn float_is_exact(value: f64) -> bool {
    crate::common::types::f64_to_exact_i64(value).is_none()
        && crate::common::types::canonical_f64_bits(value) == value.to_bits()
}

/// Decode the next value of an encoded key, if it is of a kind whose exact values the
/// encoding keeps whole (`value_is_exact`): an integer, float, boolean, string, NULL,
/// MISSING, or a UTC date-time.
fn decode_value(bytes: &mut &[u8]) -> Option<Value> {
    let (&tag, rest) = bytes.split_first()?;
    *bytes = rest;
    Some(match tag {
        0 => Value::Int(i64::from_le_bytes(take(bytes)?)),
        1 => Value::Float(OrderedFloat(f64::from_bits(u64::from_le_bytes(take(bytes)?)))),
        2 => Value::Boolean(take::<1>(bytes)?[0] != 0),
        3 => {
            let len = usize::try_from(u64::from_le_bytes(take(bytes)?)).ok()?;
            let (text, rest) = bytes.split_at_checked(len)?;
            *bytes = rest;
            Value::String(std::str::from_utf8(text).ok()?.into())
        }
        4 => Value::Null,
        5 => {
            let seconds = i64::from_le_bytes(take(bytes)?);
            let nanos = u32::from_le_bytes(take(bytes)?);
            Value::DateTime(chrono::DateTime::from_timestamp(seconds, nanos)?.fixed_offset())
        }
        8 => Value::Missing,
        _ => return None,
    })
}

/// Skip one exact-encoded value inside a `PartialAggregateState` key buffer.
#[inline]
fn skip_encoded_value(bytes: &mut &[u8]) -> Option<()> {
    let (&tag, rest) = bytes.split_first()?;
    *bytes = rest;
    match tag {
        0 | 1 => {
            take::<8>(bytes)?;
            Some(())
        }
        2 => {
            take::<1>(bytes)?;
            Some(())
        }
        3 => {
            let len = usize::try_from(u64::from_le_bytes(take(bytes)?)).ok()?;
            let (_, rest) = bytes.split_at_checked(len)?;
            *bytes = rest;
            Some(())
        }
        4 | 8 => Some(()),
        5 => {
            take::<12>(bytes)?;
            Some(())
        }
        _ => None,
    }
}

/// Compare one exact-encoded value directly against `other` with zero heap allocations.
/// Produces the exact ordering of `compare_values(&decode_value(..), other)`.
#[inline]
fn compare_encoded_value(bytes: &mut &[u8], other: &Value) -> Option<std::cmp::Ordering> {
    let (&tag, rest) = bytes.split_first()?;
    *bytes = rest;
    Some(match tag {
        0 => compare_values(&Value::Int(i64::from_le_bytes(take(bytes)?)), other),
        1 => compare_values(
            &Value::Float(OrderedFloat(f64::from_bits(u64::from_le_bytes(take(bytes)?)))),
            other,
        ),
        2 => compare_values(&Value::Boolean(take::<1>(bytes)?[0] != 0), other),
        3 => {
            let len = usize::try_from(u64::from_le_bytes(take(bytes)?)).ok()?;
            let (text, rest) = bytes.split_at_checked(len)?;
            *bytes = rest;
            let s = std::str::from_utf8(text).ok()?;
            match other {
                Value::String(os) => s.cmp(os.as_str()),
                Value::Null | Value::Missing => std::cmp::Ordering::Less,
                // Empty `CompactString` does not allocate; `compare_values` only inspects its type rank.
                _ => compare_values(&Value::String(compact_str::CompactString::const_new("")), other),
            }
        }
        4 => compare_values(&Value::Null, other),
        5 => {
            let seconds = i64::from_le_bytes(take(bytes)?);
            let nanos = u32::from_le_bytes(take(bytes)?);
            let dt = chrono::DateTime::from_timestamp(seconds, nanos)?.fixed_offset();
            compare_values(&Value::DateTime(dt), other)
        }
        8 => compare_values(&Value::Missing, other),
        _ => return None,
    })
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
fn take<const N: usize>(bytes: &mut &[u8]) -> Option<[u8; N]> {
    let (head, rest) = bytes.split_first_chunk::<N>()?;
    *bytes = rest;
    Some(*head)
}

pub(crate) fn estimate_accumulator(accumulator: &AccumulatorState) -> usize {
    let payload = match accumulator {
        AccumulatorState::Min(ext) | AccumulatorState::Max(ext) => ext.estimated_payload_bytes(),
        AccumulatorState::First(value) | AccumulatorState::Last(value) => value.as_ref().map_or(0, estimate_value),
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::types::Value;
    use crate::execution::batch::{BatchSchema, BatchStream, ColumnBatch, ColumnType, TypedColumn};
    use crate::execution::types::{Aggregate, CountAggregate, Named, NamedAggregate, StreamResult};
    use crate::functions::FunctionRegistry;
    use crate::simd::bitmap::Bitmap;
    use crate::simd::padded_vec::PaddedVecBuilder;
    use crate::simd::selection::SelectionVector;
    use crate::syntax::ast::{PathExpr, PathSegment};
    use linked_hash_map::LinkedHashMap;
    use std::sync::Arc;

    /// A single-batch test helper stream.
    struct OneBatch {
        batch: Option<ColumnBatch>,
        schema: BatchSchema,
    }

    impl BatchStream for OneBatch {
        fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
            Ok(self.batch.take())
        }
        fn schema(&self) -> &BatchSchema {
            &self.schema
        }
        fn close(&self) {}
    }

    /// An empty test helper stream.
    struct EmptyStream {
        schema: BatchSchema,
    }

    impl BatchStream for EmptyStream {
        fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
            Ok(None)
        }
        fn schema(&self) -> &BatchSchema {
            &self.schema
        }
        fn close(&self) {}
    }

    /// Build a Utf8 TypedColumn from a slice of string values.
    fn build_utf8_column(values: &[&str]) -> TypedColumn {
        let n = values.len();
        let mut data_builder = PaddedVecBuilder::<u8>::new();
        let mut offsets_builder = PaddedVecBuilder::<u32>::with_capacity(n + 1);
        offsets_builder.push(0);
        for s in values {
            data_builder.extend_from_slice(s.as_bytes());
            offsets_builder.push(data_builder.len() as u32);
        }
        TypedColumn::Utf8 {
            data: data_builder.seal(),
            offsets: offsets_builder.seal(),
            null: Bitmap::all_set(n),
            missing: Bitmap::all_set(n),
        }
    }

    #[test]
    fn test_batch_groupby_count_star() {
        // 4 rows: status = ["200", "200", "404", "200"]
        // Group by status, COUNT(*)
        // Expected: 2 groups, "200" -> 3, "404" -> 1
        let status_col = build_utf8_column(&["200", "200", "404", "200"]);
        let batch = ColumnBatch {
            columns: vec![status_col],
            names: vec!["status".to_string()],
            selection: SelectionVector::All,
            len: 4,
        };
        let schema = BatchSchema {
            names: vec!["status".to_string()],
            types: vec![ColumnType::Utf8],
        };
        let child = OneBatch {
            batch: Some(batch),
            schema,
        };

        let group_keys = vec![PathExpr::new(vec![PathSegment::AttrName("status".to_string())])];

        let count_agg = NamedAggregate::new(
            Aggregate::Count(CountAggregate::new(), Named::Star),
            Some("cnt".to_string()),
        );

        let registry = Arc::new(FunctionRegistry::new());
        let variables = LinkedHashMap::new();

        let mut op = BatchGroupByOperator::new(Box::new(child), group_keys, vec![count_agg], variables, registry);

        let result = op.next_batch().unwrap().unwrap();
        assert_eq!(result.len, 2, "should have 2 groups");
        assert_eq!(result.columns.len(), 2, "should have 2 columns (status, cnt)");

        // Collect the results into a map for order-independent checking
        let mut group_counts: std::collections::HashMap<String, i64> = std::collections::HashMap::new();
        for row in 0..result.len {
            let status_val = BatchToRowAdapter::extract_value(&result.columns[0], row);
            let count_val = BatchToRowAdapter::extract_value(&result.columns[1], row);
            let status_str = match status_val {
                Value::String(s) => s,
                other => panic!("expected String, got {:?}", other),
            };
            let count_int = match count_val {
                Value::Int(i) => i,
                other => panic!("expected Int, got {:?}", other),
            };
            group_counts.insert(status_str.to_string(), count_int);
        }

        assert_eq!(group_counts.get("200"), Some(&3));
        assert_eq!(group_counts.get("404"), Some(&1));

        // Second call should return None
        assert!(op.next_batch().unwrap().is_none());
    }

    #[test]
    fn test_batch_groupby_empty_no_keys_returns_count_zero() {
        // Empty input stream, no group keys, COUNT(*)
        // Should return 1 row with COUNT = 0
        let schema = BatchSchema {
            names: vec![],
            types: vec![],
        };
        let child = EmptyStream { schema };

        let count_agg = NamedAggregate::new(
            Aggregate::Count(CountAggregate::new(), Named::Star),
            Some("cnt".to_string()),
        );

        let registry = Arc::new(FunctionRegistry::new());
        let variables = LinkedHashMap::new();

        let mut op = BatchGroupByOperator::new(
            Box::new(child),
            vec![], // no group keys
            vec![count_agg],
            variables,
            registry,
        );

        let result = op.next_batch().unwrap().unwrap();
        assert_eq!(result.len, 1, "should have 1 row for empty-input aggregate");
        assert_eq!(result.columns.len(), 1, "should have 1 column (cnt)");

        let count_val = BatchToRowAdapter::extract_value(&result.columns[0], 0);
        assert_eq!(count_val, Value::Int(0), "COUNT(*) on empty input should be 0");

        // Second call should return None
        assert!(op.next_batch().unwrap().is_none());
    }

    #[test]
    fn test_batch_groupby_ungrouped_fast_count_star() {
        // Ungrouped COUNT(*) over Int64 data -- should use column-direct fast path
        use crate::simd::padded_vec::PaddedVec;
        let col = TypedColumn::Int64 {
            data: PaddedVec::from_vec(vec![10, 20, 30, 40]),
            null: Bitmap::all_set(4),
            missing: Bitmap::all_set(4),
        };
        let batch = ColumnBatch {
            columns: vec![col],
            names: vec!["x".to_string()],
            selection: SelectionVector::All,
            len: 4,
        };
        let schema = BatchSchema {
            names: vec!["x".to_string()],
            types: vec![ColumnType::Int64],
        };

        let count_agg = NamedAggregate::new(
            Aggregate::Count(crate::execution::types::CountAggregate::new(), Named::Star),
            Some("cnt".to_string()),
        );

        let registry = Arc::new(FunctionRegistry::new());
        let mut op = BatchGroupByOperator::new(
            Box::new(OneBatch {
                batch: Some(batch),
                schema,
            }),
            vec![],
            vec![count_agg],
            LinkedHashMap::new(),
            registry,
        );

        let result = op.next_batch().unwrap().unwrap();
        assert_eq!(result.len, 1);
        let count_val = BatchToRowAdapter::extract_value(&result.columns[0], 0);
        assert_eq!(count_val, Value::Int(4));
    }

    #[test]
    fn test_batch_groupby_ungrouped_fast_sum() {
        use crate::execution::types::SumAggregate;
        use crate::simd::padded_vec::PaddedVec;

        let col = TypedColumn::Int64 {
            data: PaddedVec::from_vec(vec![10, 20, 30, 40]),
            null: Bitmap::all_set(4),
            missing: Bitmap::all_set(4),
        };
        let batch = ColumnBatch {
            columns: vec![col],
            names: vec!["x".to_string()],
            selection: SelectionVector::All,
            len: 4,
        };
        let schema = BatchSchema {
            names: vec!["x".to_string()],
            types: vec![ColumnType::Int64],
        };

        let sum_agg = NamedAggregate::new(
            Aggregate::Sum(
                SumAggregate::new(),
                Named::Expression(
                    Expression::Variable(PathExpr::new(vec![crate::syntax::ast::PathSegment::AttrName(
                        "x".to_string(),
                    )])),
                    Some("x".to_string()),
                ),
            ),
            Some("total".to_string()),
        );

        let registry = Arc::new(FunctionRegistry::new());
        let mut op = BatchGroupByOperator::new(
            Box::new(OneBatch {
                batch: Some(batch),
                schema,
            }),
            vec![],
            vec![sum_agg],
            LinkedHashMap::new(),
            registry,
        );

        let result = op.next_batch().unwrap().unwrap();
        assert_eq!(result.len, 1);
        let sum_val = BatchToRowAdapter::extract_value(&result.columns[0], 0);
        assert_eq!(sum_val, Value::Int(100));
    }

    #[test]
    fn test_batch_groupby_ungrouped_fast_with_selection() {
        use crate::simd::padded_vec::PaddedVec;

        // 4 rows, but only 2 active
        let col = TypedColumn::Int64 {
            data: PaddedVec::from_vec(vec![10, 20, 30, 40]),
            null: Bitmap::all_set(4),
            missing: Bitmap::all_set(4),
        };
        let mut sel = Bitmap::all_unset(4);
        sel.set(0);
        sel.set(2);
        let batch = ColumnBatch {
            columns: vec![col],
            names: vec!["x".to_string()],
            selection: SelectionVector::Bitmap(sel),
            len: 4,
        };
        let schema = BatchSchema {
            names: vec!["x".to_string()],
            types: vec![ColumnType::Int64],
        };

        let count_agg = NamedAggregate::new(
            Aggregate::Count(crate::execution::types::CountAggregate::new(), Named::Star),
            Some("cnt".to_string()),
        );

        let registry = Arc::new(FunctionRegistry::new());
        let mut op = BatchGroupByOperator::new(
            Box::new(OneBatch {
                batch: Some(batch),
                schema,
            }),
            vec![],
            vec![count_agg],
            LinkedHashMap::new(),
            registry,
        );

        let result = op.next_batch().unwrap().unwrap();
        assert_eq!(result.len, 1);
        let count_val = BatchToRowAdapter::extract_value(&result.columns[0], 0);
        assert_eq!(count_val, Value::Int(2));
    }
    struct ManyBatches {
        batches: std::collections::VecDeque<ColumnBatch>,
        schema: BatchSchema,
    }
    impl BatchStream for ManyBatches {
        fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
            Ok(self.batches.pop_front())
        }
        fn schema(&self) -> &BatchSchema {
            &self.schema
        }
        fn close(&self) {}
    }
    fn mixed(values: Vec<Value>) -> TypedColumn {
        let n = values.len();
        TypedColumn::Mixed {
            data: values,
            null: Bitmap::all_set(n),
            missing: Bitmap::all_set(n),
        }
    }
    fn batches(columns: Vec<TypedColumn>) -> Box<dyn BatchStream> {
        Box::new(ManyBatches {
            batches: columns
                .into_iter()
                .map(|column| ColumnBatch {
                    len: match &column {
                        TypedColumn::Mixed { data, .. } => data.len(),
                        TypedColumn::Int64 { data, .. } => data.len(),
                        TypedColumn::Float64 { data, .. } => data.len(),
                        _ => unreachable!(),
                    },
                    names: vec!["x".into()],
                    columns: vec![column],
                    selection: SelectionVector::All,
                })
                .collect(),
            schema: BatchSchema {
                names: vec!["x".into()],
                types: vec![ColumnType::Mixed],
            },
        })
    }
    fn aggregate(kind: &str) -> NamedAggregate {
        use crate::execution::types::*;
        let named = Named::Expression(
            Expression::Variable(PathExpr::new(vec![PathSegment::AttrName("x".into())])),
            None,
        );
        let aggregate = match kind {
            "count" => Aggregate::Count(CountAggregate::new(), named),
            "star" => Aggregate::Count(CountAggregate::new(), Named::Star),
            "sum" => Aggregate::Sum(SumAggregate::new(), named),
            "avg" => Aggregate::Avg(AvgAggregate::new(), named),
            "min" => Aggregate::Min(MinAggregate::new(), named),
            "max" => Aggregate::Max(MaxAggregate::new(), named),
            _ => unreachable!(),
        };
        NamedAggregate::new(aggregate, Some(kind.into()))
    }
    fn operator(child: Box<dyn BatchStream>, grouped: bool, kinds: &[&str]) -> BatchGroupByOperator {
        BatchGroupByOperator::new(
            child,
            if grouped {
                vec![PathExpr::new(vec![PathSegment::AttrName("x".into())])]
            } else {
                vec![]
            },
            kinds.iter().map(|kind| aggregate(kind)).collect(),
            Variables::new(),
            Arc::new(FunctionRegistry::new()),
        )
    }
    #[test]
    fn test_batch_groupby_typed_mixed_keys_are_identical() {
        use crate::simd::padded_vec::PaddedVec;
        let child = batches(vec![
            TypedColumn::Int64 {
                data: PaddedVec::from_vec(vec![1, 2]),
                null: Bitmap::all_set(2),
                missing: Bitmap::all_set(2),
            },
            mixed(vec![
                Value::Int(1),
                Value::Int(2),
                Value::String("1".into()),
                Value::Boolean(true),
            ]),
        ]);
        let result = operator(child, true, &["star"]).next_batch().unwrap().unwrap();
        assert_eq!(result.len, 4);
        for row in 0..2 {
            assert_eq!(BatchToRowAdapter::extract_value(&result.columns[1], row), Value::Int(2));
        }
    }
    #[test]
    fn test_batch_groupby_mixed_null_missing_match_accumulator_policy() {
        let child = batches(vec![mixed(vec![
            Value::Null,
            Value::Missing,
            Value::Int(2),
            Value::Int(1),
        ])]);
        let result = operator(child, false, &["count", "sum", "avg", "min", "max"])
            .next_batch()
            .unwrap()
            .unwrap();
        let actual: Vec<_> = result
            .columns
            .iter()
            .map(|column| BatchToRowAdapter::extract_value(column, 0))
            .collect();
        assert_eq!(
            actual,
            vec![
                Value::Int(2),
                Value::Int(3),
                Value::Float(OrderedFloat(1.5)),
                Value::Int(1),
                Value::Int(2)
            ]
        );
    }
    #[test]
    fn test_batch_groupby_invalid_numeric_values_are_errors() {
        for grouped in [false, true] {
            for kind in ["sum", "avg"] {
                let child = batches(vec![mixed(vec![Value::String("bad".into())])]);
                assert!(
                    operator(child, grouped, &[kind]).next_batch().is_err(),
                    "{kind} grouped={grouped}"
                );
            }
        }
    }
    #[test]
    fn test_batch_groupby_inactive_nan_does_not_poison_sum() {
        use crate::simd::padded_vec::PaddedVec;
        let mut selected = Bitmap::all_unset(3);
        selected.set(0);
        let child = OneBatch {
            batch: Some(ColumnBatch {
                columns: vec![TypedColumn::Float64 {
                    data: PaddedVec::from_vec(vec![2.0, f64::NAN, f64::INFINITY]),
                    null: Bitmap::all_set(3),
                    missing: Bitmap::all_set(3),
                }],
                names: vec!["x".into()],
                selection: SelectionVector::Bitmap(selected),
                len: 3,
            }),
            schema: BatchSchema {
                names: vec!["x".into()],
                types: vec![ColumnType::Float64],
            },
        };
        let result = operator(Box::new(child), false, &["sum", "avg"])
            .next_batch()
            .unwrap()
            .unwrap();
        for column in result.columns {
            assert_eq!(
                BatchToRowAdapter::extract_value(&column, 0),
                Value::Float(OrderedFloat(2.0))
            );
        }
    }
    #[test]
    fn test_batch_groupby_partial_sum_keeps_precision_and_encounter_order() {
        let mut first = operator(
            batches(vec![mixed(vec![Value::Int(i64::MAX), Value::Int(1)])]),
            false,
            &["sum", "avg", "count", "star"],
        )
        .consume_partial()
        .unwrap();
        let second = operator(
            batches(vec![mixed(vec![Value::Int(-i64::MAX)])]),
            false,
            &["sum", "avg", "count", "star"],
        )
        .consume_partial()
        .unwrap();
        first.merge(second).unwrap();
        let (result, _) = first.finish().unwrap();
        assert_eq!(BatchToRowAdapter::extract_value(&result.columns[0], 0), Value::Int(1));
        assert_eq!(BatchToRowAdapter::extract_value(&result.columns[2], 0), Value::Int(3));
        assert_eq!(BatchToRowAdapter::extract_value(&result.columns[3], 0), Value::Int(3));
        let mut first = operator(
            batches(vec![mixed(vec![Value::Int(3), Value::Int(1)])]),
            true,
            &["star"],
        )
        .consume_partial()
        .unwrap();
        first
            .merge(
                operator(
                    batches(vec![mixed(vec![Value::Int(2), Value::Int(1), Value::Int(4)])]),
                    true,
                    &["star"],
                )
                .consume_partial()
                .unwrap(),
            )
            .unwrap();
        let (result, _) = first.finish().unwrap();
        let actual: Vec<_> = (0..result.len)
            .map(|row| {
                (
                    BatchToRowAdapter::extract_value(&result.columns[0], row),
                    BatchToRowAdapter::extract_value(&result.columns[1], row),
                )
            })
            .collect();
        assert_eq!(
            actual,
            vec![
                (Value::Int(3), Value::Int(1)),
                (Value::Int(1), Value::Int(2)),
                (Value::Int(2), Value::Int(1)),
                (Value::Int(4), Value::Int(1))
            ]
        );
    }
    #[test]
    fn test_batch_groupby_memory_charges_groups_results_and_releases_errors() {
        use crate::execution::types::StreamError;
        let memory = MemoryTracker::new(Some(1200));
        let mut op = operator(batches(vec![mixed((0..50).map(Value::Int).collect())]), true, &["star"])
            .with_memory_tracker(memory.clone());
        assert!(matches!(op.next_batch(), Err(StreamError::MemoryBudgetExceeded)));
        assert_eq!(memory.used(), 0);
        drop(op);
        assert_eq!(memory.used(), 0);

        let memory = MemoryTracker::new(Some(1_000_000));
        let mut first = operator(batches(vec![mixed(vec![Value::Int(1)])]), true, &["sum"])
            .with_memory_tracker(memory.clone())
            .consume_partial()
            .unwrap();
        let second = operator(batches(vec![mixed(vec![Value::Int(1), Value::Int(2)])]), true, &["sum"])
            .with_memory_tracker(memory.clone())
            .consume_partial()
            .unwrap();
        assert!(memory.used() > 0);
        first.merge(second).unwrap();
        let (batch, reservation) = first.finish().unwrap();
        assert_eq!(memory.used(), estimate_batch(&batch));
        assert!(memory.used() > 0);
        drop(reservation);
        assert_eq!(memory.used(), 0);
    }
    #[test]
    fn test_batch_groupby_fallback_expression_enforces_memory_limit() {
        use crate::execution::types::{CountAggregate, StreamError};
        let named = NamedAggregate::new(
            Aggregate::Count(
                CountAggregate::new(),
                Named::Expression(Expression::Constant(Value::Int(1)), None),
            ),
            Some("n".into()),
        );
        let memory = MemoryTracker::new(Some(1200));
        let mut op = BatchGroupByOperator::new(
            batches(vec![mixed((0..50).map(Value::Int).collect())]),
            vec![PathExpr::new(vec![PathSegment::AttrName("x".into())])],
            vec![named],
            Variables::new(),
            Arc::new(FunctionRegistry::new()),
        )
        .with_memory_tracker(memory.clone());
        assert!(matches!(op.next_batch(), Err(StreamError::MemoryBudgetExceeded)));
        assert_eq!(memory.used(), 0);
    }
    #[test]
    fn test_batch_groupby_canonical_keys_match_value_equality() {
        let instant = chrono::DateTime::parse_from_rfc3339("2024-01-01T00:00:00.123456789Z").unwrap();
        let later_offset = chrono::DateTime::parse_from_rfc3339("2024-01-01T02:00:00.123456789+02:00").unwrap();
        let values = vec![
            Value::Int(1),
            Value::Float(OrderedFloat(1.0)),
            Value::Boolean(true),
            Value::String("1".into()),
            Value::Null,
            Value::Missing,
            Value::Float(OrderedFloat(0.0)),
            Value::Float(OrderedFloat(-0.0)),
            Value::Float(OrderedFloat(f64::NAN)),
            Value::Float(OrderedFloat(f64::from_bits(0x7ff8_0000_0000_0001))),
            Value::DateTime(instant),
            Value::DateTime(later_offset),
            Value::Array(vec![Value::String("ab".into()), Value::String("c".into())]),
            Value::Array(vec![Value::String("a".into()), Value::String("bc".into())]),
        ];
        for left in &values {
            for right in &values {
                let mut a = Vec::new();
                let mut b = Vec::new();
                encode_value(left, &mut a);
                encode_value(right, &mut b);
                assert_eq!(a == b, left == right, "{left:?} / {right:?}");
            }
        }
    }
    #[test]
    fn test_batch_groupby_parallel_supports_family_partitioned_extrema_and_first_last() {
        assert!(BatchGroupByOperator::supports_parallel(
            &[],
            &[
                aggregate("count"),
                aggregate("sum"),
                aggregate("avg"),
                aggregate("min"),
                aggregate("max"),
            ]
        ));
    }
    #[test]
    fn test_batch_groupby_dictionary_utf8_and_mixed_keys_share_groups() {
        use crate::simd::padded_vec::PaddedVec;
        let string = "longer-than-inline-string";
        let dict = TypedColumn::DictUtf8 {
            dict_data: PaddedVec::from_vec(string.as_bytes().to_vec()),
            dict_offsets: PaddedVec::from_vec(vec![0, string.len() as u32]),
            codes: PaddedVec::from_vec(vec![0]),
            null: Bitmap::all_set(1),
            missing: Bitmap::all_set(1),
        };
        let columns = vec![
            dict,
            build_utf8_column(&[string]),
            mixed(vec![Value::String(string.into())]),
        ];
        let child = ManyBatches {
            batches: columns
                .into_iter()
                .map(|column| ColumnBatch {
                    columns: vec![column],
                    names: vec!["x".into()],
                    selection: SelectionVector::All,
                    len: 1,
                })
                .collect(),
            schema: BatchSchema {
                names: vec!["x".into()],
                types: vec![ColumnType::Mixed],
            },
        };
        let result = operator(Box::new(child), true, &["star"])
            .next_batch()
            .unwrap()
            .unwrap();
        assert_eq!(result.len, 1);
        assert_eq!(BatchToRowAdapter::extract_value(&result.columns[1], 0), Value::Int(3));
    }
    #[test]
    fn test_batch_groupby_nested_expressions_and_scoped_aggregate_values() {
        let mut object = Variables::new();
        object.insert("n".into(), Value::Int(7));
        let nested = PathExpr::new(vec![
            PathSegment::AttrName("x".into()),
            PathSegment::AttrName("n".into()),
        ]);
        let sum = NamedAggregate::new(
            Aggregate::Sum(
                crate::execution::types::SumAggregate::new(),
                Named::Expression(Expression::Variable(nested.clone()), None),
            ),
            Some("s".into()),
        );
        let mut op = BatchGroupByOperator::new(
            batches(vec![mixed(vec![
                Value::Object(Box::new(object.clone())),
                Value::Object(Box::new(object)),
            ])]),
            vec![nested],
            vec![sum],
            Variables::new(),
            Arc::new(FunctionRegistry::new()),
        );
        let result = op.next_batch().unwrap().unwrap();
        assert_eq!(result.len, 1);
        assert_eq!(BatchToRowAdapter::extract_value(&result.columns[0], 0), Value::Int(7));
        assert_eq!(BatchToRowAdapter::extract_value(&result.columns[1], 0), Value::Int(14));

        let mut scope = Variables::new();
        scope.insert("x".into(), Value::Int(5));
        let empty_columns = OneBatch {
            batch: Some(ColumnBatch {
                columns: vec![],
                names: vec![],
                selection: SelectionVector::All,
                len: 3,
            }),
            schema: BatchSchema {
                names: vec![],
                types: vec![],
            },
        };
        let mut op = BatchGroupByOperator::new(
            Box::new(empty_columns),
            vec![],
            vec![aggregate("sum")],
            scope,
            Arc::new(FunctionRegistry::new()),
        );
        let result = op.next_batch().unwrap().unwrap();
        assert_eq!(BatchToRowAdapter::extract_value(&result.columns[0], 0), Value::Int(15));
    }
    #[test]
    fn test_batch_groupby_group_as_growth_is_budgeted_and_released() {
        let memory = MemoryTracker::new(Some(2048));
        let group_as = NamedAggregate::new(
            Aggregate::GroupAs(crate::execution::types::GroupAsAggregate::new(), Named::Star),
            Some("rows".into()),
        );
        let mut op = BatchGroupByOperator::new(
            batches(vec![mixed(
                (0..100).map(|_| Value::String("x".repeat(500).into())).collect(),
            )]),
            vec![],
            vec![group_as],
            Variables::new(),
            Arc::new(FunctionRegistry::new()),
        )
        .with_memory_tracker(memory.clone());
        assert!(matches!(
            op.next_batch(),
            Err(crate::execution::types::StreamError::MemoryBudgetExceeded)
        ));
        assert_eq!(memory.used(), 0);
    }
    #[test]
    fn test_batch_groupby_hashes_each_row_once_and_merges_with_stored_hashes() {
        let ints = |range: std::ops::Range<i64>| batches(vec![mixed(range.map(Value::Int).collect())]);
        let before = key_hashes();
        let mut first = operator(ints(0..1000), true, &["star"]).consume_partial().unwrap();
        let second = operator(ints(500..2000), true, &["star"]).consume_partial().unwrap();
        assert_eq!(key_hashes() - before, 2500, "grouping hashes each row's key once");
        first.merge(second).unwrap();
        let (batch, _) = first.finish().unwrap();
        assert_eq!(batch.len, 2000);
        assert_eq!(key_hashes() - before, 2500, "merging and finishing hash no key again");
    }
    #[test]
    fn test_batch_groupby_accumulator_slots_hold_no_rare_large_state_inline() {
        // Every group has one slot per aggregate, so the largest inline state sets the size of
        // every slot. A t-digest is boxed; the next largest states hold one Value.
        assert!(
            size_of::<AccumulatorState>() <= size_of::<Option<Value>>() + 8,
            "{} bytes",
            size_of::<AccumulatorState>()
        );
    }
    #[test]
    fn test_batch_groupby_decoding_reproduces_exactly_the_exact_keys() {
        let leap = chrono::NaiveDate::from_ymd_opt(2016, 12, 31)
            .unwrap()
            .and_hms_nano_opt(23, 59, 59, 1_500_000_000)
            .unwrap()
            .and_utc()
            .fixed_offset();
        let mut values = key_pool();
        values.extend([
            Value::Int(i64::MIN),
            Value::Int(i64::MAX),
            Value::Float(OrderedFloat(f64::INFINITY)),
            Value::Float(OrderedFloat(f64::NEG_INFINITY)),
            Value::Float(OrderedFloat(f64::from_bits(1))),
            Value::Float(OrderedFloat(-1.5)),
            Value::Float(OrderedFloat(f64::from_bits(0xfff8_0000_0000_0000))),
            Value::Boolean(false),
            Value::String("".into()),
            Value::String("ünïcødé ✓".into()),
            Value::DateTime(chrono::DateTime::parse_from_rfc3339("1969-12-31T23:59:59.999999999Z").unwrap()),
            Value::DateTime(leap),
        ]);
        // One multi-column key holding every exact value decodes back to the same values.
        let (exact, inexact): (Vec<_>, Vec<_>) = values.into_iter().partition(value_is_exact);
        let mut bytes = Vec::new();
        for value in &exact {
            encode_value(value, &mut bytes);
        }
        let mut cursor = bytes.as_slice();
        for value in &exact {
            let decoded = decode_value(&mut cursor).unwrap();
            assert!(same_representation(&decoded, value), "{decoded:?} != {value:?}");
        }
        assert!(cursor.is_empty());
        // The canonical key of every other value does not reproduce it.
        for value in &inexact {
            let mut bytes = Vec::new();
            encode_value(value, &mut bytes);
            let decoded = decode_value(&mut bytes.as_slice());
            assert!(
                decoded.is_none_or(|decoded| !same_representation(&decoded, value)),
                "{value:?} could be decoded"
            );
        }
    }
    #[test]
    fn test_batch_groupby_keeps_each_key_once_and_first_values_only_where_needed() {
        let one = Value::Int(1);
        let keys = [
            Value::Int(1),
            Value::String("a".into()),
            Value::Float(OrderedFloat(1.5)),
            Value::Float(OrderedFloat(-0.0)),
            Value::Float(OrderedFloat(0.0)),
            Value::Array(vec![Value::Int(1)]),
            Value::Int(1),
        ];
        let rows: Vec<_> = keys.iter().map(|key| (key.clone(), one.clone())).collect();
        let state = keyed_operator(&rows, true).consume_partial().unwrap();
        assert_eq!(state.len(), 5);
        let kept: Vec<_> = state.exact_keys.iter().map(|(group, _)| *group).collect();
        assert_eq!(kept, vec![3, 4], "only -0.0 and the array need their first values");
        let (batch, _) = state.finish().unwrap();
        assert_rows(
            Some(&batch),
            &[
                vec![
                    Value::Int(1),
                    Value::Int(2),
                    Value::Int(2),
                    Value::Int(2),
                    Value::Float(OrderedFloat(1.0)),
                ],
                vec![
                    Value::String("a".into()),
                    Value::Int(1),
                    Value::Int(1),
                    Value::Int(1),
                    Value::Float(OrderedFloat(1.0)),
                ],
                vec![
                    Value::Float(OrderedFloat(1.5)),
                    Value::Int(1),
                    Value::Int(1),
                    Value::Int(1),
                    Value::Float(OrderedFloat(1.0)),
                ],
                vec![
                    Value::Float(OrderedFloat(-0.0)),
                    Value::Int(2),
                    Value::Int(2),
                    Value::Int(2),
                    Value::Float(OrderedFloat(1.0)),
                ],
                vec![
                    Value::Array(vec![Value::Int(1)]),
                    Value::Int(1),
                    Value::Int(1),
                    Value::Int(1),
                    Value::Float(OrderedFloat(1.0)),
                ],
            ],
            "flat state",
        );
    }
    #[test]
    fn test_batch_groupby_typed_column_keys_keep_first_row_values() {
        use crate::simd::padded_vec::PaddedVec;
        let floats = [-0.0, 0.0, f64::from_bits(0x7ff8_0000_0000_0001), f64::NAN, 2.5];
        let float_column = TypedColumn::Float64 {
            data: PaddedVec::from_vec(floats.to_vec()),
            null: Bitmap::all_set(floats.len()),
            missing: Bitmap::all_set(floats.len()),
        };
        let bytes: [&[u8]; 3] = [b"a\xff", b"a\xfe", b"plain"];
        let mut data = Vec::new();
        let mut offsets = vec![0u32];
        for value in bytes {
            data.extend_from_slice(value);
            offsets.push(data.len() as u32);
        }
        let utf8_column = TypedColumn::Utf8 {
            data: PaddedVec::from_vec(data),
            offsets: PaddedVec::from_vec(offsets),
            null: Bitmap::all_set(3),
            missing: Bitmap::all_set(3),
        };
        let micros = [1_700_000_000_123_456i64, -1];
        let time_column = TypedColumn::DateTime {
            data: PaddedVec::from_vec(micros.to_vec()),
            null: Bitmap::all_set(2),
            missing: Bitmap::all_set(2),
        };
        for column in [float_column, utf8_column, time_column] {
            let len = match &column {
                TypedColumn::Float64 { .. } => floats.len(),
                TypedColumn::Utf8 { .. } => bytes.len(),
                _ => micros.len(),
            };
            let expected: Vec<Vec<Value>> = {
                let values: Vec<Value> = (0..len)
                    .map(|row| BatchToRowAdapter::extract_value(&column, row))
                    .collect();
                let mut firsts: Vec<Value> = Vec::new();
                for value in values {
                    if !firsts.contains(&value) {
                        firsts.push(value);
                    }
                }
                firsts.into_iter().map(|value| vec![value]).collect()
            };
            let child = OneBatch {
                batch: Some(ColumnBatch {
                    columns: vec![column],
                    names: vec!["x".into()],
                    selection: SelectionVector::All,
                    len,
                }),
                schema: BatchSchema {
                    names: vec!["x".into()],
                    types: vec![ColumnType::Mixed],
                },
            };
            let batch = operator(Box::new(child), true, &[]).next_batch().unwrap();
            assert_rows(batch.as_ref(), &expected, "typed column");
        }
    }
    #[test]
    fn test_batch_groupby_partial_count_stays_u64_until_finish() {
        let mut first =
            PartialAggregateState::count_star(i64::MAX as i128, "n".into(), MemoryTracker::default()).unwrap();
        first
            .merge(PartialAggregateState::count_star(2, "n".into(), MemoryTracker::default()).unwrap())
            .unwrap();
        assert!(matches!(first.accumulators[0], AccumulatorState::CountStar(value) if value == (i64::MAX as u64) + 2));
        assert!(matches!(
            first.finish(),
            Err(StreamError::Aggregate(
                crate::execution::types::AggregateError::CardinalityOverflow
            ))
        ));
    }
    #[test]
    fn test_batch_groupby_high_cardinality_partial_merge_matches_value_keys() {
        let memory = MemoryTracker::new(Some(32 * 1024 * 1024));
        let mut expected = std::collections::HashMap::<Value, i64>::new();
        let mut merged: Option<PartialAggregateState> = None;
        for worker in 0..4 {
            let values: Vec<_> = (0..4096)
                .map(|row| {
                    let index = worker * 4096 + row;
                    match index % 17 {
                        0 => Value::Null,
                        1 => Value::Missing,
                        2 => Value::String(format!("long dictionary-equivalent group {}", index % 300).into()),
                        3 => Value::Float(OrderedFloat((index % 2000) as f64)),
                        _ => Value::Int(index % 5000),
                    }
                })
                .collect();
            for value in &values {
                *expected.entry(value.clone()).or_default() += 1;
            }
            let child = batches(values.chunks(1024).map(|values| mixed(values.to_vec())).collect());
            let partial = operator(child, true, &["star"])
                .with_memory_tracker(memory.clone())
                .consume_partial()
                .unwrap();
            if let Some(merged) = merged.as_mut() {
                merged.merge(partial).unwrap();
            } else {
                merged = Some(partial);
            }
        }
        let (batch, reservation) = merged.unwrap().finish().unwrap();
        assert_eq!(batch.len, expected.len());
        for row in 0..batch.len {
            let key = BatchToRowAdapter::extract_value(&batch.columns[0], row);
            assert_eq!(
                BatchToRowAdapter::extract_value(&batch.columns[1], row),
                Value::Int(expected.remove(&key).unwrap())
            );
        }
        assert!(expected.is_empty());
        assert_eq!(memory.used(), estimate_batch(&batch));
        drop(reservation);
        assert_eq!(memory.used(), 0);
    }
    #[test]
    fn test_batch_groupby_sum_preserves_negative_zero_before_finalization() {
        use crate::simd::padded_vec::PaddedVec;
        for column in [
            mixed(vec![Value::Float(OrderedFloat(-0.0))]),
            TypedColumn::Float64 {
                data: PaddedVec::from_vec(vec![-0.0]),
                null: Bitmap::all_set(1),
                missing: Bitmap::all_set(1),
            },
        ] {
            let mut empty = operator(batches(vec![]), false, &["sum"]).consume_partial().unwrap();
            empty
                .merge(
                    operator(batches(vec![column]), false, &["sum"])
                        .consume_partial()
                        .unwrap(),
                )
                .unwrap();
            let (result, _) = empty.finish().unwrap();
            let Value::Float(value) = BatchToRowAdapter::extract_value(&result.columns[0], 0) else {
                panic!("expected float");
            };
            assert_eq!(value.0.to_bits(), (-0.0f64).to_bits());
        }
    }
    #[test]
    fn test_batch_groupby_error_closes_its_child() {
        struct ClosingChild {
            batch: Option<ColumnBatch>,
            schema: BatchSchema,
            closed: Arc<std::sync::atomic::AtomicBool>,
        }
        impl BatchStream for ClosingChild {
            fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
                Ok(self.batch.take())
            }
            fn schema(&self) -> &BatchSchema {
                &self.schema
            }
            fn close(&self) {
                self.closed.store(true, std::sync::atomic::Ordering::SeqCst);
            }
        }
        let closed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let child = ClosingChild {
            batch: Some(ColumnBatch {
                columns: vec![mixed(vec![Value::String("invalid sum".into())])],
                names: vec!["x".into()],
                selection: SelectionVector::All,
                len: 1,
            }),
            schema: BatchSchema {
                names: vec!["x".into()],
                types: vec![ColumnType::Mixed],
            },
            closed: closed.clone(),
        };
        let mut op = operator(Box::new(child), false, &["sum"]);
        assert!(op.next_batch().is_err());
        assert!(closed.load(std::sync::atomic::Ordering::SeqCst));
        assert!(op.next_batch().unwrap().is_none());
    }

    /// A deterministic generator for the model tests below.
    struct Lcg(u64);
    impl Lcg {
        fn below(&mut self, n: usize) -> usize {
            self.0 = self
                .0
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            ((self.0 >> 33) % n.max(1) as u64) as usize
        }
    }

    /// Rows of (key, value), in batches of at most five rows with `Mixed` columns `k` and `v`.
    fn keyed(rows: &[(Value, Value)]) -> Box<dyn BatchStream> {
        let schema = BatchSchema {
            names: vec!["k".into(), "v".into()],
            types: vec![ColumnType::Mixed; 2],
        };
        Box::new(ManyBatches {
            batches: rows
                .chunks(5)
                .map(|rows| ColumnBatch {
                    columns: vec![
                        mixed(rows.iter().map(|(key, _)| key.clone()).collect()),
                        mixed(rows.iter().map(|(_, value)| value.clone()).collect()),
                    ],
                    names: schema.names.clone(),
                    selection: SelectionVector::All,
                    len: rows.len(),
                })
                .collect(),
            schema,
        })
    }

    /// `GROUP BY k` with COUNT(v), COUNT(*), SUM(v) and AVG(v), or with no aggregate at all.
    fn keyed_operator(rows: &[(Value, Value)], with_aggregates: bool) -> BatchGroupByOperator {
        use crate::execution::types::*;
        let v = || {
            Named::Expression(
                Expression::Variable(PathExpr::new(vec![PathSegment::AttrName("v".into())])),
                None,
            )
        };
        let aggregates = if with_aggregates {
            vec![
                NamedAggregate::new(Aggregate::Count(CountAggregate::new(), v()), Some("count_v".into())),
                NamedAggregate::new(
                    Aggregate::Count(CountAggregate::new(), Named::Star),
                    Some("rows".into()),
                ),
                NamedAggregate::new(Aggregate::Sum(SumAggregate::new(), v()), Some("sum_v".into())),
                NamedAggregate::new(Aggregate::Avg(AvgAggregate::new(), v()), Some("avg_v".into())),
            ]
        } else {
            vec![]
        };
        BatchGroupByOperator::new(
            keyed(rows),
            vec![PathExpr::new(vec![PathSegment::AttrName("k".into())])],
            aggregates,
            Variables::new(),
            Arc::new(FunctionRegistry::new()),
        )
    }

    /// Sequential grouping written independently of the operator: groups in order of first
    /// occurrence under `Value` equality, each showing its first row's key value, with COUNT(v),
    /// COUNT(*), exact integer / f64 SUM(v), and f64 AVG(v).
    fn first_occurrence_model(rows: &[(Value, Value)], with_aggregates: bool) -> Vec<Vec<Value>> {
        enum ModelSum {
            Empty,
            Int(i128),
            Float(f64),
        }
        struct Group {
            key: Value,
            count: i64,
            rows: i64,
            sum: ModelSum,
            total: f64,
            numbers: i64,
        }
        let mut groups: Vec<Group> = Vec::new();
        for (key, value) in rows {
            let index = match groups.iter().position(|group| &group.key == key) {
                Some(index) => index,
                None => {
                    groups.push(Group {
                        key: key.clone(),
                        count: 0,
                        rows: 0,
                        sum: ModelSum::Empty,
                        total: 0.0,
                        numbers: 0,
                    });
                    groups.len() - 1
                }
            };
            let group = &mut groups[index];
            group.rows += 1;
            if !matches!(value, Value::Null | Value::Missing) {
                group.count += 1;
            }
            match value {
                Value::Int(v) => {
                    group.sum = match group.sum {
                        ModelSum::Empty => ModelSum::Int(*v as i128),
                        ModelSum::Int(s) => ModelSum::Int(s + *v as i128),
                        ModelSum::Float(s) => ModelSum::Float(s + *v as f64),
                    };
                    group.total += *v as f64;
                    group.numbers += 1;
                }
                Value::Float(v) => {
                    group.sum = match group.sum {
                        ModelSum::Empty => ModelSum::Float(v.0),
                        ModelSum::Int(s) => ModelSum::Float(s as f64 + v.0),
                        ModelSum::Float(s) => ModelSum::Float(s + v.0),
                    };
                    group.total += v.0;
                    group.numbers += 1;
                }
                _ => {}
            }
        }
        groups
            .into_iter()
            .map(|group| {
                let mut row = vec![group.key];
                if with_aggregates {
                    row.push(Value::Int(group.count));
                    row.push(Value::Int(group.rows));
                    row.push(match group.sum {
                        ModelSum::Empty => Value::Null,
                        ModelSum::Int(s) => Value::Int(i64::try_from(s).unwrap()),
                        ModelSum::Float(s) => Value::Float(OrderedFloat(s)),
                    });
                    row.push(if group.numbers == 0 {
                        Value::Null
                    } else {
                        Value::Float(OrderedFloat(group.total / group.numbers as f64))
                    });
                }
                row
            })
            .collect()
    }

    /// Equal values that are also represented alike: same variant (`Int` vs `Float`),
    /// the same float bits (`-0.0`, NaN payloads), and the same date-time offsets, recursively.
    fn same_representation(left: &Value, right: &Value) -> bool {
        match (left, right) {
            (Value::Int(l), Value::Int(r)) => l == r,
            (Value::Float(left), Value::Float(right)) => left.0.to_bits() == right.0.to_bits(),
            (Value::Int(_), Value::Float(_)) | (Value::Float(_), Value::Int(_)) => false,
            (Value::DateTime(left), Value::DateTime(right)) => left == right && left.offset() == right.offset(),
            (Value::Array(left), Value::Array(right)) => {
                left.len() == right.len() && left.iter().zip(right).all(|(l, r)| same_representation(l, r))
            }
            (Value::Object(left), Value::Object(right)) => {
                left.len() == right.len()
                    && left
                        .iter()
                        .zip(right.iter())
                        .all(|((lk, lv), (rk, rv))| lk == rk && same_representation(lv, rv))
            }
            _ => left == right,
        }
    }

    fn assert_rows(batch: Option<&ColumnBatch>, expected: &[Vec<Value>], context: &str) {
        assert_eq!(
            batch.map_or(0, |batch| batch.len),
            expected.len(),
            "{context}: row count"
        );
        for (row, want) in expected.iter().enumerate() {
            let got: Vec<Value> = batch
                .unwrap()
                .columns
                .iter()
                .map(|column| BatchToRowAdapter::extract_value(column, row))
                .collect();
            assert!(
                got.len() == want.len() && got.iter().zip(want).all(|(g, w)| same_representation(g, w)),
                "{context}: row {row}: {got:?} != {want:?}"
            );
        }
    }

    /// Keys of every encoded kind, including values whose canonical key loses their
    /// representation (`-0.0`, a NaN payload, a date-time offset) and composite values.
    fn key_pool() -> Vec<Value> {
        use crate::common::types::{Host, HttpRequest};
        let instant = chrono::DateTime::parse_from_rfc3339("2024-01-01T00:00:00.5Z").unwrap();
        let shifted = chrono::DateTime::parse_from_rfc3339("2024-01-01T02:00:00.5+02:00").unwrap();
        let mut object = Variables::new();
        object.insert("a".into(), Value::Float(OrderedFloat(-0.0)));
        vec![
            Value::Int(1),
            Value::Int(-7),
            Value::Float(OrderedFloat(1.0)),
            Value::Float(OrderedFloat(0.0)),
            Value::Float(OrderedFloat(-0.0)),
            Value::Float(OrderedFloat(f64::NAN)),
            Value::Float(OrderedFloat(f64::from_bits(0x7ff8_0000_0000_0001))),
            Value::Boolean(true),
            Value::String("a".into()),
            Value::String("a string too long to be stored inline".into()),
            Value::Null,
            Value::Missing,
            Value::DateTime(instant),
            Value::DateTime(shifted),
            Value::Array(vec![Value::Int(1), Value::Float(OrderedFloat(-0.0))]),
            Value::Object(Box::new(object)),
            Value::Host(Box::new(Host {
                hostname: "example.com".into(),
                port: 443,
            })),
            Value::HttpRequest(Box::new(HttpRequest {
                http_method: "GET",
                url_raw: "https://example.com/".into(),
                http_version: "HTTP/1.1",
            })),
        ]
    }

    fn random_rows(rng: &mut Lcg) -> Vec<(Value, Value)> {
        let keys = key_pool();
        let values = [
            Value::Int(-3),
            Value::Int(2),
            Value::Int(5),
            Value::Float(OrderedFloat(2.0)),
            Value::Float(OrderedFloat(-0.0)),
            Value::Null,
            Value::Missing,
        ];
        let unique = rng.below(2) == 0;
        let len = rng.below(400);
        (0..len)
            .map(|_| {
                let key = if unique && rng.below(4) != 0 {
                    Value::String(format!("req-{:012}", rng.below(len)).into())
                } else {
                    keys[rng.below(keys.len())].clone()
                };
                (key, values[rng.below(values.len())].clone())
            })
            .collect()
    }

    #[test]
    fn test_batch_groupby_sequential_and_merged_partials_match_first_occurrence_model() {
        let mut rng = Lcg(0x5eed);
        for case in 0..60 {
            let rows = random_rows(&mut rng);
            for with_aggregates in [true, false] {
                let expected = first_occurrence_model(&rows, with_aggregates);
                let context = format!("case {case}, aggregates {with_aggregates}");
                let sequential = keyed_operator(&rows, with_aggregates).next_batch().unwrap();
                assert_rows(sequential.as_ref(), &expected, &format!("{context}, sequential"));

                // Consecutive chunks, some of them empty, merged in order as the parallel
                // consumer does.
                let mut cuts: Vec<usize> = (0..rng.below(6)).map(|_| rng.below(rows.len() + 1)).collect();
                cuts.extend([0, rows.len()]);
                cuts.sort_unstable();
                let memory = MemoryTracker::new(Some(usize::MAX / 2));
                let mut merged: Option<PartialAggregateState> = None;
                for chunk in cuts.windows(2) {
                    let partial = keyed_operator(&rows[chunk[0]..chunk[1]], with_aggregates)
                        .with_memory_tracker(memory.clone())
                        .consume_partial()
                        .unwrap();
                    match merged.as_mut() {
                        Some(merged) => merged.merge(partial).unwrap(),
                        None => merged = Some(partial),
                    }
                }
                let (batch, reservation) = merged.unwrap().finish().unwrap();
                assert_rows(Some(&batch), &expected, &format!("{context}, merged at {cuts:?}"));
                assert_eq!(memory.used(), estimate_batch(&batch), "{context}");
                drop(reservation);
                assert_eq!(memory.used(), 0, "{context}");
            }
        }
    }

    /// The rows of finished batches, in order.
    fn rows_of(batches: &[(ColumnBatch, MemoryReservation)]) -> Vec<Vec<Value>> {
        batches
            .iter()
            .flat_map(|(batch, _)| {
                (0..batch.len).map(move |row| {
                    batch
                        .columns
                        .iter()
                        .map(|column| BatchToRowAdapter::extract_value(column, row))
                        .collect()
                })
            })
            .collect()
    }

    fn random_cuts(rng: &mut Lcg, len: usize) -> Vec<usize> {
        let mut cuts: Vec<usize> = (0..1 + rng.below(6)).map(|_| rng.below(len + 1)).collect();
        cuts.extend([0, len]);
        cuts.sort_unstable();
        cuts
    }

    #[test]
    fn test_batch_groupby_partitioned_merge_matches_first_occurrence_model() {
        let mut rng = Lcg(0xbad_c0de);
        for case in 0..40 {
            let rows = random_rows(&mut rng);
            let cuts = random_cuts(&mut rng, rows.len());
            for with_aggregates in [true, false] {
                let expected = first_occurrence_model(&rows, with_aggregates);
                // One thread merges serially; more threads merge partitions in parallel.
                for threads in [1, 2, 5] {
                    let context =
                        format!("case {case}, aggregates {with_aggregates}, threads {threads}, cuts {cuts:?}");
                    let memory = MemoryTracker::new(Some(usize::MAX / 2));
                    let states: Vec<_> = cuts
                        .windows(2)
                        .map(|chunk| {
                            keyed_operator(&rows[chunk[0]..chunk[1]], with_aggregates)
                                .with_memory_tracker(memory.clone())
                                .consume_partial()
                                .unwrap()
                        })
                        .collect();
                    let batches = PartialAggregateState::finish_merged(states, threads, 0).unwrap();
                    let got = rows_of(&batches);
                    assert_eq!(got.len(), expected.len(), "{context}");
                    for (row, (got, want)) in got.iter().zip(&expected).enumerate() {
                        assert!(
                            got.len() == want.len() && got.iter().zip(want).all(|(g, w)| same_representation(g, w)),
                            "{context}: row {row}: {got:?} != {want:?}"
                        );
                    }
                    assert!(batches.iter().all(|(batch, _)| batch.len > 0), "{context}");
                    let output: usize = batches.iter().map(|(batch, _)| estimate_batch(batch)).sum();
                    assert_eq!(memory.used(), output, "{context}");
                    drop(batches);
                    assert_eq!(memory.used(), 0, "{context}");
                }
            }
        }
    }
    #[test]
    fn test_batch_groupby_partitioned_merge_of_ungrouped_states() {
        let states: Vec<_> = [
            vec![Value::Int(16_777_216), Value::Int(1)],
            vec![],
            vec![Value::Int(-16_777_216)],
        ]
        .into_iter()
        .map(|values| {
            operator(batches(vec![mixed(values)]), false, &["sum", "avg", "count", "star"])
                .consume_partial()
                .unwrap()
        })
        .collect();
        let batches = PartialAggregateState::finish_merged(states, 3, 0).unwrap();
        assert_eq!(
            rows_of(&batches),
            vec![vec![
                Value::Int(1),
                Value::Float(OrderedFloat(1.0 / 3.0)),
                Value::Int(3),
                Value::Int(3)
            ]]
        );
    }
    #[test]
    fn test_batch_groupby_partitioned_merge_errors_like_the_serial_merge_and_releases_memory() {
        // Ten keys in each of three chunks; one key's COUNT(*) overflows only after merging.
        let rows: Vec<(Value, Value)> = (0..30).map(|row| (Value::Int(row % 10), Value::Int(1))).collect();
        let states = |memory: &MemoryTracker| -> Vec<PartialAggregateState> {
            let mut states: Vec<_> = rows
                .chunks(10)
                .map(|chunk| {
                    keyed_operator(chunk, true)
                        .with_memory_tracker(memory.clone())
                        .consume_partial()
                        .unwrap()
                })
                .collect();
            states[1].accumulators[3 * 4 + 1] = AccumulatorState::CountStar(i64::MAX as u64);
            states
        };
        let serial = PartialAggregateState::finish_merged(states(&MemoryTracker::default()), 1, 0)
            .err()
            .unwrap();
        for threads in [2, 3] {
            let memory = MemoryTracker::new(Some(usize::MAX / 2));
            let error = PartialAggregateState::finish_merged(states(&memory), threads, 0)
                .err()
                .unwrap();
            assert_eq!(error.to_string(), serial.to_string());
            assert_eq!(memory.used(), 0);
        }
        // The partitions' charges count against the shared budget too.
        let unlimited = MemoryTracker::new(Some(usize::MAX / 2));
        let retained = {
            let states = states(&unlimited);
            unlimited.used() + states.iter().map(|state| state.len()).sum::<usize>() * size_of::<GroupSlot>() / 2
        };
        let memory = MemoryTracker::new(Some(retained));
        let error = PartialAggregateState::finish_merged(states(&memory), 2, 0)
            .err()
            .unwrap();
        assert!(matches!(error, StreamError::MemoryBudgetExceeded), "{error}");
        assert_eq!(memory.used(), 0);
    }
    #[test]
    fn test_batch_groupby_output_keys_are_the_first_rows_values() {
        let instant = chrono::DateTime::parse_from_rfc3339("2024-01-01T00:00:00Z").unwrap();
        let shifted = chrono::DateTime::parse_from_rfc3339("2024-01-01T02:00:00+02:00").unwrap();
        let payload = Value::Float(OrderedFloat(f64::from_bits(0x7ff8_0000_0000_0001)));
        let one = Value::Int(1);
        let rows =
            |keys: &[Value]| -> Vec<(Value, Value)> { keys.iter().map(|key| (key.clone(), one.clone())).collect() };
        let early = rows(&[
            Value::Float(OrderedFloat(-0.0)),
            Value::DateTime(shifted),
            Value::Float(OrderedFloat(0.0)),
        ]);
        let late = rows(&[
            Value::Float(OrderedFloat(0.0)),
            payload.clone(),
            Value::DateTime(instant),
            Value::Float(OrderedFloat(f64::NAN)),
        ]);
        let expected = vec![
            vec![Value::Float(OrderedFloat(-0.0))],
            vec![Value::DateTime(shifted)],
            vec![payload],
        ];
        let all: Vec<_> = early.iter().chain(&late).cloned().collect();
        assert_rows(
            keyed_operator(&all, false).next_batch().unwrap().as_ref(),
            &expected,
            "sequential",
        );
        let mut merged = keyed_operator(&early, false).consume_partial().unwrap();
        merged
            .merge(keyed_operator(&late, false).consume_partial().unwrap())
            .unwrap();
        assert_rows(Some(&merged.finish().unwrap().0), &expected, "merged");
        // A group that first appears in a later chunk keeps that chunk's first value.
        let mut merged = keyed_operator(&late[..1], false).consume_partial().unwrap();
        merged
            .merge(keyed_operator(&late[1..], false).consume_partial().unwrap())
            .unwrap();
        let expected = vec![
            vec![Value::Float(OrderedFloat(0.0))],
            vec![Value::Float(OrderedFloat(f64::from_bits(0x7ff8_0000_0000_0001)))],
            vec![Value::DateTime(instant)],
        ];
        assert_rows(Some(&merged.finish().unwrap().0), &expected, "merged, new groups");
    }

    #[test]
    fn test_batch_groupby_fused_top_n_multi_key_heterogeneous_and_memory() {
        use crate::execution::batch::PrecomputedBatchStream;
        use crate::execution::batch_orderby::BatchOrderByOperator;
        use crate::execution::types::{
            Aggregate, AvgAggregate, CountAggregate, FirstAggregate, LastAggregate, MaxAggregate, MinAggregate, Named,
            Ordering, SumAggregate,
        };
        let path = |name: &str| PathExpr::new(vec![PathSegment::AttrName(name.into())]);
        let make_agg = |agg: Aggregate, alias: &str| NamedAggregate::new(agg, Some(alias.into()));
        let aggregates = vec![
            make_agg(Aggregate::Count(CountAggregate::new(), Named::Star), "n"),
            make_agg(
                Aggregate::Sum(
                    SumAggregate::new(),
                    Named::Expression(Expression::Variable(path("v")), None),
                ),
                "s",
            ),
            make_agg(
                Aggregate::Avg(
                    AvgAggregate::new(),
                    Named::Expression(Expression::Variable(path("v")), None),
                ),
                "a",
            ),
            make_agg(
                Aggregate::Min(
                    MinAggregate::new(),
                    Named::Expression(Expression::Variable(path("m")), None),
                ),
                "mn",
            ),
            make_agg(
                Aggregate::Max(
                    MaxAggregate::new(),
                    Named::Expression(Expression::Variable(path("m")), None),
                ),
                "mx",
            ),
            make_agg(
                Aggregate::First(
                    FirstAggregate::new(),
                    Named::Expression(Expression::Variable(path("m")), None),
                ),
                "fst",
            ),
            make_agg(
                Aggregate::Last(
                    LastAggregate::new(),
                    Named::Expression(Expression::Variable(path("m")), None),
                ),
                "lst",
            ),
        ];
        let schema = BatchSchema {
            names: vec!["k1".into(), "k2".into(), "v".into(), "m".into()],
            types: vec![ColumnType::Mixed; 4],
        };
        let mut obj = linked_hash_map::LinkedHashMap::new();
        obj.insert("z".into(), Value::Int(1));
        let k1_pool = [
            Value::String("alpha".into()),
            Value::String("héllo".into()),
            Value::Int(7),
            Value::Float(OrderedFloat(-0.0)),
            Value::Boolean(true),
            Value::Null,
            Value::Missing,
            Value::Object(Box::new(obj)),
        ];
        let k2_pool = [
            Value::String("b".into()),
            Value::String("a".into()),
            Value::Int(2),
            Value::Float(OrderedFloat(2.0)),
            Value::Null,
            Value::Missing,
        ];
        let m_pool = [
            Value::Int(10),
            Value::Float(OrderedFloat(10.0)),
            Value::String("s".into()),
            Value::Int(2),
            Value::Null,
            Value::Missing,
        ];
        let mut chunks: Vec<[Vec<Value>; 4]> = Vec::new();
        for chunk_idx in 0..4usize {
            let mut k1 = Vec::new();
            let mut k2 = Vec::new();
            let mut v = Vec::new();
            let mut m = Vec::new();
            for row in 0..80usize {
                let idx = chunk_idx * 80 + row;
                k1.push(k1_pool[(idx * 5 + chunk_idx) % k1_pool.len()].clone());
                k2.push(k2_pool[(idx * 3 + 1) % k2_pool.len()].clone());
                v.push(if idx % 9 == 0 {
                    Value::Null
                } else {
                    Value::Int((idx % 7) as i64)
                });
                m.push(m_pool[(idx * 7 + chunk_idx) % m_pool.len()].clone());
            }
            chunks.push([k1, k2, v, m]);
        }
        let build_states = |tracker: &MemoryTracker| -> Vec<PartialAggregateState> {
            chunks
                .iter()
                .map(|cols| {
                    let batch = ColumnBatch {
                        columns: cols.iter().cloned().map(mixed_column).collect(),
                        names: schema.names.clone(),
                        selection: SelectionVector::All,
                        len: cols[0].len(),
                    };
                    BatchGroupByOperator::new(
                        Box::new(PrecomputedBatchStream::new(vec![batch], schema.clone())),
                        vec![path("k1"), path("k2")],
                        aggregates.clone(),
                        Variables::new(),
                        Arc::new(FunctionRegistry::new()),
                    )
                    .with_memory_tracker(tracker.clone())
                    .consume_partial()
                    .unwrap()
                })
                .collect()
        };
        let out_schema = BatchSchema {
            names: output_names(&[path("k1"), path("k2")], &aggregates),
            types: vec![ColumnType::Mixed; 2 + aggregates.len()],
        };
        let collect_rows = |batches: Vec<(ColumnBatch, MemoryReservation)>, spec: &TopNPruneSpec| -> Vec<Vec<Value>> {
            let raw: Vec<ColumnBatch> = batches.into_iter().map(|(b, _)| b).collect();
            let mut op = BatchOrderByOperator::new_top_n(
                Box::new(PrecomputedBatchStream::new(raw, out_schema.clone())),
                spec.sort_columns.clone(),
                spec.orderings.clone(),
                spec.limit,
            );
            let mut rows = Vec::new();
            while let Some(batch) = op.next_batch().unwrap() {
                for row in 0..batch.len {
                    rows.push(
                        batch
                            .columns
                            .iter()
                            .map(|col| BatchToRowAdapter::extract_value(col, row))
                            .collect(),
                    );
                }
            }
            rows
        };

        let specs = [
            TopNPruneSpec {
                sort_columns: vec![path("n"), path("k2"), path("k1")],
                orderings: vec![Ordering::Desc, Ordering::Asc, Ordering::Desc],
                limit: 5,
            },
            TopNPruneSpec {
                sort_columns: vec![path("mn"), path("mx"), path("fst"), path("lst")],
                orderings: vec![Ordering::Asc, Ordering::Desc, Ordering::Asc, Ordering::Desc],
                limit: 7,
            },
            TopNPruneSpec {
                sort_columns: vec![path("s"), path("a")],
                orderings: vec![Ordering::Desc, Ordering::Asc],
                limit: 0,
            },
        ];

        for spec in &specs {
            let unlimited = MemoryTracker::default();
            let baseline_batches =
                PartialAggregateState::finish_merged(build_states(&unlimited), 1, usize::MAX).unwrap();
            let expected = collect_rows(baseline_batches, spec);

            for min_groups in [0usize, usize::MAX] {
                let memory = MemoryTracker::new(Some(64 * 1024 * 1024));
                let (fused_batches, fused) =
                    PartialAggregateState::finish_merged_with_top_n(build_states(&memory), 4, min_groups, Some(spec))
                        .unwrap();
                assert!(fused, "simple sort columns should fuse");
                let actual = collect_rows(fused_batches, spec);
                assert_eq!(
                    actual, expected,
                    "mismatch at min_groups={min_groups} limit={}",
                    spec.limit
                );
                assert_eq!(memory.used(), 0, "memory leak at min_groups={min_groups}");
            }
        }

        // Nested sort paths must decline fusion cleanly and return `fused == false`.
        let nested_spec = TopNPruneSpec {
            sort_columns: vec![PathExpr::new(vec![
                PathSegment::AttrName("k1".into()),
                PathSegment::AttrName("z".into()),
            ])],
            orderings: vec![Ordering::Asc],
            limit: 3,
        };
        let memory = MemoryTracker::new(Some(64 * 1024 * 1024));
        let (batches, fused) =
            PartialAggregateState::finish_merged_with_top_n(build_states(&memory), 4, 0, Some(&nested_spec)).unwrap();
        assert!(!fused);
        drop(batches);
        assert_eq!(memory.used(), 0);
    }
}
