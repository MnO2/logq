//! Worker-local partial aggregation / DISTINCT sink ([`MorselAggregateStream`]) with ordered
//! or parallel partitioned merge, external hash-partitioned spill under `--max-memory`, and
//! optional parallel top-N pruning across fixed-morsel and chunked stream sources.

use crate::common::types::Variables;
use crate::execution::batch::{BatchSchema, BatchStream, ColumnBatch, PrecomputedBatchStream};
use crate::execution::batch_groupby::{
    BatchGroupByOperator, GroupConsumeResult, GroupSpillPartitions, PARALLEL_MERGE_MIN_GROUPS, PartialAggregateState,
    SpilledGroupOutputStream, TopNPruneSpec, output_names, run_parallel,
};
use crate::execution::batch_orderby::BatchOrderByOperator;
use crate::execution::memory::{MemoryReservation, MemoryTracker, estimate_batch};
use crate::execution::pipeline::cardinality_tail::HighCardinalityTail;
use crate::execution::pipeline::chunked::{ChunkReceiver, ChunkedStreamSource, chunk_params, spawn_chunked_feeder};
use crate::execution::pipeline::operators::{
    WorkerOp, build_full_join_post_eof_stream, chain_schema_and_scopes, wrap_chain_for_morsel,
};
use crate::execution::pipeline::source::{MorselSplit, PipelineSource};
use crate::execution::spill::{MIN_HASH_SPILL_BUDGET, SpillSegment, choose_hash_partitions, spill_row_threshold};
use crate::execution::types::{Aggregate, AggregateDef, NamedAggregate, StreamError, StreamResult};
use crate::functions::FunctionRegistry;
use crate::syntax::ast::PathExpr;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;

type WorkerMorselResult = Result<GroupConsumeResult, (Option<GroupConsumeResult>, StreamError)>;

struct AggSlot {
    result: Option<WorkerMorselResult>,
}

struct AggReorderState {
    next_emit: usize,
    next_claim: usize,
    total_morsels: usize,
    window: usize,
    slots: VecDeque<AggSlot>,
    error_cutoff: usize,
    cancelled: bool,
    active_workers: usize,
}

struct AggShared {
    state: Mutex<AggReorderState>,
    consumer_cv: Condvar,
    producer_cv: Condvar,
    cancelled_atomic: Arc<AtomicBool>,
}

struct AggWorkerGuard {
    shared: Arc<AggShared>,
}

impl Drop for AggWorkerGuard {
    fn drop(&mut self) {
        let mut st = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
        st.active_workers = st.active_workers.saturating_sub(1);
        self.shared.consumer_cv.notify_one();
    }
}

enum AggFeeder {
    Fixed {
        source: PipelineSource,
        total_morsels: usize,
        morsel_bytes: usize,
        initial_morsel: Option<usize>,
    },
    Chunked {
        source: ChunkedStreamSource,
        rx: ChunkReceiver,
    },
}

impl AggFeeder {
    fn next_morsel(&mut self, shared: &AggShared) -> Option<(usize, StreamResult<Box<dyn BatchStream>>)> {
        match self {
            AggFeeder::Fixed {
                source,
                total_morsels,
                morsel_bytes,
                initial_morsel,
            } => {
                let morsel = if let Some(m) = initial_morsel.take() {
                    let st = shared.state.lock().unwrap_or_else(|e| e.into_inner());
                    if st.cancelled || m >= st.total_morsels || m >= st.error_cutoff {
                        return None;
                    }
                    m
                } else {
                    let mut st = shared.state.lock().unwrap_or_else(|e| e.into_inner());
                    loop {
                        if st.cancelled || st.next_claim >= st.total_morsels || st.next_claim >= st.error_cutoff {
                            return None;
                        }
                        if st.next_claim < st.next_emit.saturating_add(st.window) {
                            let m = st.next_claim;
                            st.next_claim += 1;
                            let offset = m - st.next_emit;
                            while st.slots.len() <= offset {
                                st.slots.push_back(AggSlot { result: None });
                            }
                            break m;
                        }
                        st = shared.producer_cv.wait(st).unwrap_or_else(|e| e.into_inner());
                    }
                };
                let leaf = source.open_morsel(
                    morsel,
                    *total_morsels,
                    *morsel_bytes,
                    MorselSplit::WorkerRanges,
                    shared.cancelled_atomic.clone(),
                );
                Some((morsel, Ok(leaf)))
            }
            AggFeeder::Chunked { source, rx } => {
                if shared.cancelled_atomic.load(AtomicOrdering::Relaxed) {
                    return None;
                }
                let received = {
                    let guard = rx.lock().unwrap_or_else(|e| e.into_inner());
                    if shared.cancelled_atomic.load(AtomicOrdering::Relaxed) {
                        return None;
                    }
                    guard.recv()
                };
                let Ok((morsel, chunk_res)) = received else {
                    return None;
                };
                {
                    let mut st = shared.state.lock().unwrap_or_else(|e| e.into_inner());
                    loop {
                        if st.cancelled || morsel >= st.error_cutoff {
                            return None;
                        }
                        if morsel < st.next_emit.saturating_add(st.window) {
                            let offset = morsel - st.next_emit;
                            while st.slots.len() <= offset {
                                st.slots.push_back(AggSlot { result: None });
                            }
                            break;
                        }
                        st = shared.producer_cv.wait(st).unwrap_or_else(|e| e.into_inner());
                    }
                }
                let stream = chunk_res.map(|chunk| source.format.open_chunk(chunk, shared.cancelled_atomic.clone()));
                Some((morsel, stream))
            }
        }
    }
}

/// `COUNT(x)` per leading keys over a grouping on `keys ++ [x]` with no aggregate, the plan of
/// `COUNT(DISTINCT x)` (`rewrite_count_distinct`): the outer grouping's keys and aggregates.
/// The aggregate stream then emits the outer grouping's rows, counted where it merges its
/// states (`PartialAggregateState::finish_distinct_counts`), instead of the `(keys, x)` rows.
pub(crate) struct DistinctCountSpec {
    /// The outer keys, the leading keys of the grouping.
    pub(crate) keys: Vec<PathExpr>,
    /// The outer aggregates, every one `COUNT(x)`.
    pub(crate) counts: Vec<NamedAggregate>,
}

/// Worker-local partial aggregation / DISTINCT sink over a [`PipelineSource`] and [`WorkerOp`]
/// chain, merging partial states in exact morsel order via [`PartialAggregateState::finish_merged`].
pub(crate) struct MorselAggregateStream {
    source: Option<PipelineSource>,
    ops: Vec<WorkerOp>,
    keys: Vec<PathExpr>,
    aggregates: Vec<NamedAggregate>,
    variables: Variables,
    registry: Arc<FunctionRegistry>,
    memory: MemoryTracker,
    threads: usize,
    input_schema: BatchSchema,
    schema: BatchSchema,
    top_n_prune: Option<TopNPruneSpec>,
    distinct_counts: Option<DistinctCountSpec>,
    preserve_missing_keys: bool,
    /// When `true` (`SELECT DISTINCT`), emit merged distinct rows strictly preceding a stream
    /// error before returning the error, matching sequential `BatchDistinctOperator`.
    preserve_prefix_on_error: bool,
    consumed: bool,
    output_memory: MemoryReservation,
    pending: VecDeque<(ColumnBatch, MemoryReservation)>,
    pending_error: Option<StreamError>,
    /// The output of a grouping that spilled (counted by an outer grouping for `distinct_counts`).
    spilled: Option<Box<dyn BatchStream>>,
    /// What the stream was built with, for `explain --analyze` (the source is consumed).
    plan: String,
}

/// Grouping keys, aggregate definitions, and scalar evaluation context for [`MorselAggregateStream`].
pub(crate) struct AggregateSpec {
    pub(crate) keys: Vec<PathExpr>,
    pub(crate) aggregates: Vec<NamedAggregate>,
    pub(crate) variables: Variables,
    pub(crate) registry: Arc<FunctionRegistry>,
    pub(crate) preserve_missing_keys: bool,
}

impl MorselAggregateStream {
    pub(crate) fn new(
        source: PipelineSource,
        ops: Vec<WorkerOp>,
        spec: AggregateSpec,
        memory: MemoryTracker,
        threads: usize,
        top_n_prune: Option<TopNPruneSpec>,
    ) -> Self {
        let AggregateSpec {
            keys,
            aggregates,
            variables,
            registry,
            preserve_missing_keys,
        } = spec;
        let (input_schema, _) = chain_schema_and_scopes(&source, &ops);
        let (workers, _, _) = source.plan_morsels(threads, MorselSplit::WorkerRanges);
        let kinds: Vec<String> = aggregates
            .iter()
            .map(|aggregate| format!("{:?}", AggregateDef::from_named_aggregate(aggregate).kind))
            .collect();
        let plan = format!(
            "MorselAggregateStream [source {}, {workers} workers, stages [{}], {} keys, aggregates [{}]{}]",
            source.kind(),
            ops.iter().map(WorkerOp::name).collect::<Vec<_>>().join(", "),
            keys.len(),
            kinds.join(", "),
            top_n_prune
                .as_ref()
                .map_or(String::new(), |spec| format!(", top-N prune {}", spec.limit)),
        );
        let names = output_names(&keys, &aggregates);
        let schema = BatchSchema {
            types: vec![crate::execution::batch::ColumnType::Mixed; names.len()],
            names,
        };
        Self {
            source: Some(source),
            ops,
            keys,
            aggregates,
            variables,
            registry,
            memory,
            threads,
            input_schema,
            schema,
            top_n_prune,
            distinct_counts: None,
            preserve_missing_keys,
            preserve_prefix_on_error: false,
            consumed: false,
            output_memory: MemoryReservation::default(),
            pending: VecDeque::new(),
            pending_error: None,
            spilled: None,
            plan,
        }
    }

    /// Preserve and emit valid distinct rows strictly preceding a stream error (for `SELECT DISTINCT`).
    pub(crate) fn with_preserve_prefix_on_error(mut self, preserve: bool) -> Self {
        self.preserve_prefix_on_error = preserve;
        self
    }

    /// Emit `COUNT(x)` per `spec.keys` instead of this grouping's `(keys, x)` rows, where
    /// `spec.keys` are this grouping's keys but the last, `x`, and no aggregate is computed.
    pub(crate) fn with_distinct_counts(mut self, spec: DistinctCountSpec) -> Self {
        debug_assert!(self.aggregates.is_empty() && spec.keys.len() + 1 == self.keys.len());
        let names = output_names(&spec.keys, &spec.counts);
        self.schema = BatchSchema {
            types: vec![crate::execution::batch::ColumnType::Mixed; names.len()],
            names,
        };
        self.plan.pop();
        self.plan
            .push_str(&format!(", distinct counts by {} keys]", spec.keys.len()));
        self.distinct_counts = Some(spec);
        self
    }

    /// The output stream of a spilled grouping: its rows, or for `distinct_counts` the outer
    /// grouping counting them.
    fn spilled_output(&self, stream: SpilledGroupOutputStream) -> Box<dyn BatchStream> {
        match &self.distinct_counts {
            Some(spec) => Box::new(
                BatchGroupByOperator::new(
                    Box::new(stream),
                    spec.keys.clone(),
                    spec.counts.clone(),
                    self.variables.clone(),
                    self.registry.clone(),
                )
                .with_memory_tracker(self.memory.clone()),
            ),
            None => Box::new(stream),
        }
    }

    /// Finish the merged chunk states: the grouping's rows, or the distinct counts.
    fn finish_states(
        &self,
        states: Vec<PartialAggregateState>,
        workers: usize,
    ) -> StreamResult<Vec<(ColumnBatch, MemoryReservation)>> {
        let Some(spec) = &self.distinct_counts else {
            return PartialAggregateState::finish_merged(states, workers, PARALLEL_MERGE_MIN_GROUPS);
        };
        PartialAggregateState::finish_distinct_counts(
            states,
            workers,
            PARALLEL_MERGE_MIN_GROUPS,
            spec.keys.len(),
            &self.schema.names,
            &self.memory,
        )
    }

    fn prune_top_n(
        &self,
        workers: usize,
        batches: Vec<(ColumnBatch, MemoryReservation)>,
    ) -> StreamResult<Vec<(ColumnBatch, MemoryReservation)>> {
        let Some(spec) = &self.top_n_prune else {
            return Ok(batches);
        };
        if batches.len() <= 1 {
            return Ok(batches);
        }
        let memory = self.memory.clone();
        let schema = self.schema.clone();
        let pruned = run_parallel(workers, batches, |_, (batch, reservation)| {
            if batch.len <= spec.limit {
                return Ok(vec![(batch, reservation)]);
            }
            let mut operator = BatchOrderByOperator::new_top_n(
                Box::new(PrecomputedBatchStream::new(vec![batch], schema.clone())),
                spec.sort_columns.clone(),
                spec.orderings.clone(),
                spec.limit,
            )
            .with_memory_tracker(memory.clone());
            let mut kept = Vec::new();
            while let Some(output) = operator.next_batch()? {
                let mut charge = MemoryReservation::new(memory.clone());
                if charge.is_enabled() {
                    charge.add(estimate_batch(&output))?;
                }
                kept.push((output, charge));
            }
            drop(operator);
            drop(reservation);
            Ok(kept)
        })?;
        Ok(pruned.into_iter().flatten().collect())
    }

    fn empty_partial_state(&self) -> StreamResult<PartialAggregateState> {
        BatchGroupByOperator::new(
            Box::new(PrecomputedBatchStream::new(vec![], self.input_schema.clone())),
            self.keys.clone(),
            self.aggregates.clone(),
            self.variables.clone(),
            self.registry.clone(),
        )
        .with_memory_tracker(self.memory.clone())
        .with_preserve_missing_keys(self.preserve_missing_keys)
        .consume_partial()
    }

    fn open_spilled_stream(&mut self, part_lists: Vec<Vec<(SpillSegment, u64)>>, workers: usize) -> StreamResult<()> {
        // The grouping's own columns, which the outer grouping of `distinct_counts` reads.
        let names = output_names(&self.keys, &self.aggregates);
        let stride = self.aggregates.len();
        let key_columns = names.len().saturating_sub(stride);
        let stream = SpilledGroupOutputStream::from_partitions_with_threads(
            part_lists,
            names,
            key_columns,
            stride,
            self.memory.clone(),
            workers,
        )?;
        self.spilled = Some(self.spilled_output(stream));
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn spawn_workers(
        &self,
        source: &PipelineSource,
        shared: &Arc<AggShared>,
        workers: usize,
        total_morsels: usize,
        morsel_bytes: usize,
        spill_cfg: Option<(usize, usize)>,
        soft_flush_bytes: Option<usize>,
    ) -> StreamResult<SpawnedWorkers> {
        let ops = Arc::new(self.ops.clone());
        let keys = Arc::new(self.keys.clone());
        let aggregates = Arc::new(self.aggregates.clone());
        let variables = Arc::new(self.variables.clone());
        let registry = self.registry.clone();
        let memory = self.memory.clone();

        let mut framer_handle: Option<JoinHandle<()>> = None;
        let chunked_rx: Option<(ChunkedStreamSource, ChunkReceiver)> =
            if let PipelineSource::ChunkedStream(chunked_source) = source {
                let (chunk_bytes, chan_cap) = chunk_params(morsel_bytes, workers, &self.memory);
                let eof_shared = shared.clone();
                let on_eof = Box::new(move |produced: usize| {
                    let mut st = eof_shared.state.lock().unwrap_or_else(|e| e.into_inner());
                    st.total_morsels = produced;
                    drop(st);
                    eof_shared.consumer_cv.notify_all();
                    eof_shared.producer_cv.notify_all();
                });
                let (rx, framer) = spawn_chunked_feeder(
                    chunked_source.clone(),
                    chunk_bytes,
                    crate::execution::pipeline::chunked::max_chunk_bytes(chunk_bytes, &self.memory),
                    chan_cap,
                    self.memory.clone(),
                    shared.cancelled_atomic.clone(),
                    on_eof,
                )?;
                framer_handle = Some(framer);
                Some((chunked_source.clone(), rx))
            } else {
                None
            };

        let mut handles = Vec::with_capacity(workers);
        for worker_idx in 0..workers {
            let worker_shared = shared.clone();
            let mut feeder = match &chunked_rx {
                Some((src, rx)) => AggFeeder::Chunked {
                    source: src.clone(),
                    rx: rx.clone(),
                },
                None => AggFeeder::Fixed {
                    source: source.clone(),
                    total_morsels,
                    morsel_bytes,
                    initial_morsel: Some(worker_idx),
                },
            };
            let ops = ops.clone();
            let keys = keys.clone();
            let aggregates = aggregates.clone();
            let variables = variables.clone();
            let registry = registry.clone();
            let memory = memory.clone();
            let preserve_missing_keys = self.preserve_missing_keys;
            let preserve_prefix_on_error = self.preserve_prefix_on_error;
            let spawn_res = std::thread::Builder::new()
                .name(format!("logq-scan-{worker_idx}"))
                .spawn(move || {
                    let _guard = AggWorkerGuard {
                        shared: worker_shared.clone(),
                    };
                    while let Some((morsel, leaf_res)) = feeder.next_morsel(&worker_shared) {
                        let res: WorkerMorselResult = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            let leaf = leaf_res.map_err(|e| (None, e))?;
                            let stream = wrap_chain_for_morsel(leaf, &ops, morsel);
                            let op = BatchGroupByOperator::new(
                                stream,
                                (*keys).clone(),
                                (*aggregates).clone(),
                                (*variables).clone(),
                                registry.clone(),
                            )
                            .with_memory_tracker(memory.clone())
                            .with_preserve_missing_keys(preserve_missing_keys);
                            if preserve_prefix_on_error {
                                op.consume_partial_or_spill_preserving_prefix(spill_cfg, soft_flush_bytes)
                            } else {
                                op.consume_partial_or_spill(spill_cfg, soft_flush_bytes)
                                    .map_err(|e| (None, e))
                            }
                        }))
                        .unwrap_or_else(|_| {
                            Err((None, StreamError::General("parallel aggregate worker panicked".into())))
                        });

                        let mut st = worker_shared.state.lock().unwrap_or_else(|e| e.into_inner());
                        if !st.cancelled && morsel >= st.next_emit {
                            let offset = morsel - st.next_emit;
                            if offset < st.slots.len() {
                                if res.is_err() && morsel < st.error_cutoff {
                                    st.error_cutoff = morsel;
                                    for later in st.slots.iter_mut().skip(offset + 1) {
                                        later.result = None;
                                    }
                                    worker_shared.producer_cv.notify_all();
                                }
                                st.slots[offset].result = Some(res);
                                if offset == 0 {
                                    worker_shared.consumer_cv.notify_one();
                                }
                            }
                        }
                    }
                });
            match spawn_res {
                Ok(handle) => handles.push(handle),
                Err(error) => {
                    // Drop the local `ChunkReceiver` clone before joining workers and the framer,
                    // so a framer blocked on a full `sync_channel` unblocks once active workers exit.
                    drop(chunked_rx);
                    stop_and_join_workers(shared, handles, framer_handle.take());
                    return Err(StreamError::General(format!(
                        "could not start parallel aggregate worker: {error}"
                    )));
                }
            }
        }
        // Drop local `ChunkReceiver` clone so only active workers retain it.
        drop(chunked_rx);
        Ok(SpawnedWorkers {
            handles,
            framer: framer_handle,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn drain_worker_results(
        &self,
        shared: &Arc<AggShared>,
        workers: usize,
        collect: bool,
        can_spill: bool,
        budget: Option<usize>,
        spill_cfg: Option<(usize, usize)>,
    ) -> Result<(AggDrainOutcome, Option<StreamError>), StreamError> {
        let mut merged: Option<PartialAggregateState> = None;
        let mut states: Vec<PartialAggregateState> = Vec::new();
        let has_distinct = self.aggregates.iter().any(|agg| {
            matches!(
                agg.aggregate,
                Aggregate::CountDistinct(..) | Aggregate::SumDistinct(..) | Aggregate::AvgDistinct(..)
            )
        });
        // Chunk states after `merged`, kept unmerged for the partitioned parallel merge once
        // the keys turn out to be mostly new in every chunk ([`HighCardinalityTail`]).
        let mut tail = HighCardinalityTail::new(budget.is_none() && workers > 1, has_distinct);
        let mut spilled_collector: Option<SpilledCollector> = None;
        let mut pending_error: Option<StreamError> = None;
        let fold_item = |consumed: GroupConsumeResult,
                         states: &mut Vec<PartialAggregateState>,
                         merged: &mut Option<PartialAggregateState>,
                         tail: &mut HighCardinalityTail,
                         spilled_collector: &mut Option<SpilledCollector>|
         -> StreamResult<()> {
            match consumed {
                GroupConsumeResult::Spilled(spilled_parts) => {
                    flush_in_memory_into_collector(spill_cfg, states, merged, tail, None, spilled_collector)?;
                    let (part_lists, seq_base) = spilled_collector.as_mut().unwrap();
                    let base = *seq_base;
                    *seq_base = seq_base.saturating_add(spilled_parts.seq_count);
                    for (p, seg) in spilled_parts.segments.into_iter().enumerate() {
                        if let Some(seg) = seg {
                            part_lists[p].push((seg, base));
                        }
                    }
                }
                GroupConsumeResult::UngroupedBatch(_) => {
                    unreachable!("parallel aggregation does not run ungrouped spill")
                }
                GroupConsumeResult::InMemory(state) => {
                    if spilled_collector.is_some() {
                        flush_in_memory_into_collector(
                            spill_cfg,
                            states,
                            merged,
                            tail,
                            Some(*state),
                            spilled_collector,
                        )?;
                    } else if collect {
                        let in_mem_bytes: usize = states.iter().map(PartialAggregateState::reservation_bytes).sum();
                        let over_half = can_spill
                            && budget.is_some_and(|b| in_mem_bytes.saturating_add(state.reservation_bytes()) > b / 2);
                        if over_half {
                            flush_in_memory_into_collector(
                                spill_cfg,
                                states,
                                merged,
                                tail,
                                Some(*state),
                                spilled_collector,
                            )?;
                        } else {
                            states.push(*state);
                        }
                    } else if let Some(acc) = merged.as_mut() {
                        let over_half = can_spill
                            && budget.is_some_and(|b| {
                                acc.reservation_bytes().saturating_add(state.reservation_bytes()) > b / 2
                            });
                        if over_half {
                            flush_in_memory_into_collector(
                                spill_cfg,
                                states,
                                merged,
                                tail,
                                Some(*state),
                                spilled_collector,
                            )?;
                        } else {
                            tail.take(acc, *state)?;
                        }
                    } else {
                        *merged = Some(*state);
                    }
                }
            }
            Ok(())
        };

        loop {
            let item = {
                let mut st = shared.state.lock().unwrap_or_else(|e| e.into_inner());
                loop {
                    if st.next_emit >= st.total_morsels {
                        break None;
                    }
                    if let Some(front) = st.slots.front_mut() {
                        if let Some(res) = front.result.take() {
                            st.slots.pop_front();
                            st.next_emit += 1;
                            shared.producer_cv.notify_all();
                            break Some(res);
                        }
                    }
                    if st.active_workers == 0 {
                        break Some(Err((
                            None,
                            StreamError::General("parallel aggregate worker exited without completing".into()),
                        )));
                    }
                    st = shared.consumer_cv.wait(st).unwrap_or_else(|e| e.into_inner());
                }
            };

            match item {
                Some(Ok(consumed)) => {
                    fold_item(consumed, &mut states, &mut merged, &mut tail, &mut spilled_collector)?;
                }
                Some(Err((partial, err))) => {
                    if !self.preserve_prefix_on_error {
                        return Err(err);
                    }
                    if let Some(consumed) = partial {
                        fold_item(consumed, &mut states, &mut merged, &mut tail, &mut spilled_collector)?;
                    }
                    pending_error = Some(err);
                    break;
                }
                None => break,
            }
        }

        if let Some((part_lists, seq_base)) = spilled_collector {
            return Ok((AggDrainOutcome::Spilled(part_lists, seq_base), pending_error));
        }
        states.extend(merged.take());
        states.append(&mut tail.states);
        Ok((AggDrainOutcome::InMemory(states), pending_error))
    }

    fn consume_post_eof_group_by(
        &self,
        post_stream: Box<dyn BatchStream>,
        spill_cfg: Option<(usize, usize)>,
        soft_flush_bytes: Option<usize>,
    ) -> StreamResult<GroupConsumeResult> {
        BatchGroupByOperator::new(
            post_stream,
            self.keys.clone(),
            self.aggregates.clone(),
            self.variables.clone(),
            self.registry.clone(),
        )
        .with_memory_tracker(self.memory.clone())
        .with_preserve_missing_keys(self.preserve_missing_keys)
        .consume_partial_or_spill(spill_cfg, soft_flush_bytes)
    }

    fn consume(&mut self) -> StreamResult<Vec<(ColumnBatch, MemoryReservation)>> {
        let source = self.source.take().expect("aggregate source consumed once");
        let leaf_schema = source.schema();
        let leaf_scopes = source.scopes();
        let budget = self.memory.limit();
        let hook_set = spill_row_threshold("LOGQ_SPILL_GROUP_ROWS").is_some()
            || (self.aggregates.is_empty() && spill_row_threshold("LOGQ_SPILL_DISTINCT_ROWS").is_some());
        let can_spill = BatchGroupByOperator::supports_spill(&self.keys, &self.aggregates)
            && (hook_set || budget.is_some_and(|b| b >= MIN_HASH_SPILL_BUDGET));
        let spill_cfg = can_spill.then(|| choose_hash_partitions(budget));

        let (workers, total_morsels, morsel_bytes) = source.plan_morsels(self.threads, MorselSplit::WorkerRanges);
        if workers == 0 || total_morsels == 0 {
            if let Some(post_stream) = build_full_join_post_eof_stream(&self.ops, &leaf_schema, &leaf_scopes) {
                match self.consume_post_eof_group_by(post_stream, spill_cfg, None)? {
                    GroupConsumeResult::InMemory(st) => {
                        return self.finish_states(vec![*st], 1);
                    }
                    GroupConsumeResult::Spilled(sp) => {
                        let part_lists: Vec<Vec<(SpillSegment, u64)>> = sp
                            .segments
                            .into_iter()
                            .map(|seg| seg.into_iter().map(|s| (s, 0u64)).collect())
                            .collect();
                        self.open_spilled_stream(part_lists, 1)?;
                        return Ok(Vec::new());
                    }
                    GroupConsumeResult::UngroupedBatch(_) => {
                        unreachable!("parallel aggregation does not run ungrouped spill")
                    }
                }
            }
            let empty_state = self.empty_partial_state()?;
            return self.finish_states(vec![empty_state], 1);
        }

        let is_chunked = matches!(source, PipelineSource::ChunkedStream(_));
        let collect = !is_chunked && total_morsels <= workers;
        let window = if is_chunked && self.memory.limit().is_none() {
            (workers.saturating_mul(2)).max(2)
        } else {
            workers.max(1)
        };
        let initial_slots = if is_chunked { 0 } else { total_morsels.min(workers) };
        let mut slots = VecDeque::with_capacity(window);
        for _ in 0..initial_slots {
            slots.push_back(AggSlot { result: None });
        }
        let shared = Arc::new(AggShared {
            state: Mutex::new(AggReorderState {
                next_emit: 0,
                next_claim: initial_slots,
                total_morsels,
                window,
                slots,
                error_cutoff: usize::MAX,
                cancelled: false,
                active_workers: workers,
            }),
            consumer_cv: Condvar::new(),
            producer_cv: Condvar::new(),
            cancelled_atomic: Arc::new(AtomicBool::new(false)),
        });

        let soft_flush_bytes = if can_spill {
            budget.map(|b| (b / workers.saturating_mul(2).max(1)).max(16 * 1024))
        } else {
            None
        };

        let spawned = self.spawn_workers(
            &source,
            &shared,
            workers,
            total_morsels,
            morsel_bytes,
            spill_cfg,
            soft_flush_bytes,
        )?;
        let drain_res = self.drain_worker_results(&shared, workers, collect, can_spill, budget, spill_cfg);
        stop_and_join_workers(&shared, spawned.handles, spawned.framer);

        let (mut outcome, deferred_err) = drain_res?;
        self.pending_error = deferred_err;
        if self.pending_error.is_none() {
            if let Some(post_stream) = build_full_join_post_eof_stream(&self.ops, &leaf_schema, &leaf_scopes) {
                let post_res = self.consume_post_eof_group_by(post_stream, spill_cfg, soft_flush_bytes)?;
                outcome = match (outcome, post_res) {
                    (AggDrainOutcome::Spilled(mut part_lists, mut seq_base), GroupConsumeResult::Spilled(sp)) => {
                        let base = seq_base;
                        seq_base = seq_base.saturating_add(sp.seq_count);
                        for (p, seg) in sp.segments.into_iter().enumerate() {
                            if let Some(seg) = seg {
                                part_lists[p].push((seg, base));
                            }
                        }
                        AggDrainOutcome::Spilled(part_lists, seq_base)
                    }
                    (AggDrainOutcome::Spilled(part_lists, seq_base), GroupConsumeResult::InMemory(st)) => {
                        let mut collector = Some((part_lists, seq_base));
                        let mut empty_states = Vec::new();
                        let mut merged = None;
                        let mut tail = HighCardinalityTail::new(false, false);
                        flush_in_memory_into_collector(
                            spill_cfg,
                            &mut empty_states,
                            &mut merged,
                            &mut tail,
                            Some(*st),
                            &mut collector,
                        )?;
                        let (part_lists, seq_base) = collector.unwrap();
                        AggDrainOutcome::Spilled(part_lists, seq_base)
                    }
                    (AggDrainOutcome::InMemory(mut states), GroupConsumeResult::InMemory(st)) => {
                        if st.len() > 0 {
                            states.push(*st);
                        }
                        AggDrainOutcome::InMemory(states)
                    }
                    (AggDrainOutcome::InMemory(mut states), GroupConsumeResult::Spilled(sp)) => {
                        let mut collector = None;
                        let mut merged = None;
                        let mut tail = HighCardinalityTail::new(false, false);
                        flush_in_memory_into_collector(
                            spill_cfg,
                            &mut states,
                            &mut merged,
                            &mut tail,
                            None,
                            &mut collector,
                        )?;
                        let (mut part_lists, mut seq_base) =
                            collector.unwrap_or_else(|| (vec![Vec::new(); sp.segments.len()], 0));
                        let base = seq_base;
                        seq_base = seq_base.saturating_add(sp.seq_count);
                        for (p, seg) in sp.segments.into_iter().enumerate() {
                            if let Some(seg) = seg {
                                part_lists[p].push((seg, base));
                            }
                        }
                        AggDrainOutcome::Spilled(part_lists, seq_base)
                    }
                    (_, GroupConsumeResult::UngroupedBatch(_)) => {
                        unreachable!("parallel aggregation does not run ungrouped spill")
                    }
                };
            }
        }

        let mut states = match outcome {
            AggDrainOutcome::Spilled(part_lists, _) => {
                self.open_spilled_stream(part_lists, workers)?;
                return Ok(Vec::new());
            }
            AggDrainOutcome::InMemory(states) => states,
        };
        if states.is_empty() {
            states.push(self.empty_partial_state()?);
        }

        let total_retained: usize = states.iter().map(PartialAggregateState::reservation_bytes).sum();
        if can_spill && budget.is_some_and(|b| total_retained * 2 + 16 * 1024 > b) {
            let mut merged = None;
            let mut tail = HighCardinalityTail::new(false, false);
            let mut collector = None;
            flush_in_memory_into_collector(spill_cfg, &mut states, &mut merged, &mut tail, None, &mut collector)?;
            let (part_lists, _) = collector.unwrap();
            self.open_spilled_stream(part_lists, workers)?;
            return Ok(Vec::new());
        }

        if self.distinct_counts.is_some() {
            return self.finish_states(states, workers);
        }
        let (batches, top_n_fused) = PartialAggregateState::finish_merged_with_top_n(
            states,
            workers,
            PARALLEL_MERGE_MIN_GROUPS,
            self.top_n_prune.as_ref(),
        )?;
        if top_n_fused {
            Ok(batches)
        } else {
            self.prune_top_n(workers, batches)
        }
    }
}

type SpilledCollector = (Vec<Vec<(SpillSegment, u64)>>, u64);

struct SpawnedWorkers {
    handles: Vec<JoinHandle<()>>,
    framer: Option<JoinHandle<()>>,
}

enum AggDrainOutcome {
    InMemory(Vec<PartialAggregateState>),
    Spilled(Vec<Vec<(SpillSegment, u64)>>, u64),
}

fn stop_and_join_workers(shared: &Arc<AggShared>, handles: Vec<JoinHandle<()>>, framer_handle: Option<JoinHandle<()>>) {
    shared.cancelled_atomic.store(true, AtomicOrdering::Relaxed);
    {
        let mut st = shared.state.lock().unwrap_or_else(|e| e.into_inner());
        st.cancelled = true;
        st.slots.clear();
        shared.producer_cv.notify_all();
    }
    for handle in handles {
        let _ = handle.join();
    }
    if let Some(fh) = framer_handle {
        let _ = fh.join();
    }
}

fn flush_in_memory_into_collector(
    spill_cfg: Option<(usize, usize)>,
    states: &mut Vec<PartialAggregateState>,
    merged: &mut Option<PartialAggregateState>,
    tail: &mut HighCardinalityTail,
    extra: Option<PartialAggregateState>,
    collector: &mut Option<SpilledCollector>,
) -> StreamResult<()> {
    let (num_parts, flush_bytes) = spill_cfg.expect("spill_cfg present when spilling");
    let (part_lists, seq_base) = collector.get_or_insert_with(|| (vec![Vec::new(); num_parts], 0u64));
    let mut sp = GroupSpillPartitions::new(num_parts, flush_bytes, 0)?;
    for mut st in states.drain(..) {
        if st.len() > 0 {
            sp.flush_state(&mut st)?;
        }
    }
    if let Some(mut acc) = merged.take() {
        if acc.len() > 0 {
            sp.flush_state(&mut acc)?;
        }
    }
    for mut st in tail.states.drain(..) {
        if st.len() > 0 {
            sp.flush_state(&mut st)?;
        }
    }
    tail.disable();
    if let Some(mut st) = extra {
        if st.len() > 0 {
            sp.flush_state(&mut st)?;
        }
    }
    let finished = sp.finish()?;
    if finished.seq_count > 0 {
        let base = *seq_base;
        *seq_base = seq_base.saturating_add(finished.seq_count);
        for (p, seg) in finished.segments.into_iter().enumerate() {
            if let Some(seg) = seg {
                part_lists[p].push((seg, base));
            }
        }
    }
    Ok(())
}

impl BatchStream for MorselAggregateStream {
    fn describe(&self) -> String {
        self.plan.clone()
    }

    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        if let Some(spilled) = self.spilled.as_mut() {
            match spilled.next_batch()? {
                Some(batch) => return Ok(Some(batch)),
                None => return self.pending_error.take().map_or(Ok(None), Err),
            }
        }
        if !self.consumed {
            self.consumed = true;
            let batches = self.consume()?;
            if let Some(spilled) = self.spilled.as_mut() {
                match spilled.next_batch()? {
                    Some(batch) => return Ok(Some(batch)),
                    None => return self.pending_error.take().map_or(Ok(None), Err),
                }
            }
            self.pending = batches.into();
        }
        match self.pending.pop_front() {
            Some((batch, reservation)) => {
                self.output_memory = reservation;
                Ok(Some(batch))
            }
            None => {
                self.output_memory.resize(0)?;
                self.pending_error.take().map_or(Ok(None), Err)
            }
        }
    }

    fn schema(&self) -> &BatchSchema {
        &self.schema
    }

    fn close(&self) {}
}
