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
use crate::execution::pipeline::chunked::{ChunkReceiver, ChunkedStreamSource, chunk_params, spawn_chunked_feeder};
use crate::execution::pipeline::operators::{WorkerOp, chain_schema_and_scopes, wrap_chain};
use crate::execution::pipeline::source::{MorselSplit, PipelineSource};
use crate::execution::spill::{MIN_HASH_SPILL_BUDGET, SpillSegment, choose_hash_partitions, spill_row_threshold};
use crate::execution::types::{Aggregate, AggregateDef, NamedAggregate, StreamError, StreamResult};
use crate::functions::FunctionRegistry;
use crate::syntax::ast::PathExpr;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;

struct AggSlot {
    result: Option<StreamResult<GroupConsumeResult>>,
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
    consumed: bool,
    output_memory: MemoryReservation,
    pending: VecDeque<(ColumnBatch, MemoryReservation)>,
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
            consumed: false,
            output_memory: MemoryReservation::default(),
            pending: VecDeque::new(),
            spilled: None,
            plan,
        }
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

    fn consume(&mut self) -> StreamResult<Vec<(ColumnBatch, MemoryReservation)>> {
        let source = self.source.take().expect("aggregate source consumed once");
        let (workers, total_morsels, morsel_bytes) = source.plan_morsels(self.threads, MorselSplit::WorkerRanges);
        if workers == 0 || total_morsels == 0 {
            let empty_state = BatchGroupByOperator::new(
                Box::new(PrecomputedBatchStream::new(vec![], self.input_schema.clone())),
                self.keys.clone(),
                self.aggregates.clone(),
                self.variables.clone(),
                self.registry.clone(),
            )
            .with_memory_tracker(self.memory.clone())
            .consume_partial()?;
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

        let budget = self.memory.limit();
        let hook_set = spill_row_threshold("LOGQ_SPILL_GROUP_ROWS").is_some()
            || (self.aggregates.is_empty() && spill_row_threshold("LOGQ_SPILL_DISTINCT_ROWS").is_some());
        let can_spill = BatchGroupByOperator::supports_spill(&self.keys, &self.aggregates)
            && (hook_set || budget.is_some_and(|b| b >= MIN_HASH_SPILL_BUDGET));
        let spill_cfg = can_spill.then(|| choose_hash_partitions(budget));
        let soft_flush_bytes = if can_spill {
            budget.map(|b| (b / (workers * 2).max(1)).max(16 * 1024))
        } else {
            None
        };

        let ops = Arc::new(self.ops.clone());
        let keys = Arc::new(self.keys.clone());
        let aggregates = Arc::new(self.aggregates.clone());
        let variables = Arc::new(self.variables.clone());
        let registry = self.registry.clone();
        let memory = self.memory.clone();

        let mut framer_handle: Option<JoinHandle<()>> = None;
        let chunked_rx: Option<(ChunkedStreamSource, ChunkReceiver)> =
            if let PipelineSource::ChunkedStream(chunked_source) = &source {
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
            let spawn_res = std::thread::Builder::new()
                .name(format!("logq-scan-{worker_idx}"))
                .spawn(move || {
                    let _guard = AggWorkerGuard {
                        shared: worker_shared.clone(),
                    };
                    while let Some((morsel, leaf_res)) = feeder.next_morsel(&worker_shared) {
                        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            let leaf = leaf_res?;
                            let stream = wrap_chain(leaf, &ops);
                            BatchGroupByOperator::new(
                                stream,
                                (*keys).clone(),
                                (*aggregates).clone(),
                                (*variables).clone(),
                                registry.clone(),
                            )
                            .with_memory_tracker(memory.clone())
                            .consume_partial_or_spill(spill_cfg, soft_flush_bytes)
                        }))
                        .unwrap_or_else(|_| Err(StreamError::General("parallel aggregate worker panicked".into())));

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
                    shared.cancelled_atomic.store(true, AtomicOrdering::Relaxed);
                    {
                        let mut st = shared.state.lock().unwrap_or_else(|e| e.into_inner());
                        st.cancelled = true;
                        st.slots.clear();
                        shared.producer_cv.notify_all();
                    }
                    drop(chunked_rx);
                    for h in handles {
                        let _ = h.join();
                    }
                    if let Some(fh) = framer_handle.take() {
                        let _ = fh.join();
                    }
                    return Err(StreamError::General(format!(
                        "could not start parallel aggregate worker: {error}"
                    )));
                }
            }
        }
        // Drop local `ChunkReceiver` clone so only active workers retain it.
        drop(chunked_rx);

        type SpilledCollector = (Vec<Vec<(SpillSegment, u64)>>, u64);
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
        let mut consumer_error: Option<StreamError> = None;
        let mut float_sum = false;

        let flush_in_memory_into_collector = |states: &mut Vec<PartialAggregateState>,
                                              merged: &mut Option<PartialAggregateState>,
                                              tail: &mut HighCardinalityTail,
                                              extra: Option<PartialAggregateState>,
                                              collector: &mut Option<SpilledCollector>|
         -> StreamResult<()> {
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
            tail.active = false;
            tail.distinct_mode = false;
            tail.enabled = false;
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
                        break Some(Err(StreamError::General(
                            "parallel aggregate worker exited without completing".into(),
                        )));
                    }
                    st = shared.consumer_cv.wait(st).unwrap_or_else(|e| e.into_inner());
                }
            };

            match item {
                Some(Ok(GroupConsumeResult::Spilled(spilled_parts))) => {
                    float_sum |= spilled_parts.has_float_sum;
                    if let Err(err) = flush_in_memory_into_collector(
                        &mut states,
                        &mut merged,
                        &mut tail,
                        None,
                        &mut spilled_collector,
                    ) {
                        consumer_error = Some(err);
                        break;
                    }
                    let (part_lists, seq_base) = spilled_collector.as_mut().unwrap();
                    let base = *seq_base;
                    *seq_base = seq_base.saturating_add(spilled_parts.seq_count);
                    for (p, seg) in spilled_parts.segments.into_iter().enumerate() {
                        if let Some(seg) = seg {
                            part_lists[p].push((seg, base));
                        }
                    }
                }
                Some(Ok(GroupConsumeResult::UngroupedBatch(_))) => {
                    unreachable!("parallel aggregation does not run ungrouped spill")
                }
                Some(Ok(GroupConsumeResult::InMemory(state))) => {
                    float_sum |= state.has_float_sum();
                    if spilled_collector.is_some() {
                        if let Err(err) = flush_in_memory_into_collector(
                            &mut states,
                            &mut merged,
                            &mut tail,
                            Some(*state),
                            &mut spilled_collector,
                        ) {
                            consumer_error = Some(err);
                            break;
                        }
                    } else if collect {
                        let in_mem_bytes: usize = states.iter().map(PartialAggregateState::reservation_bytes).sum();
                        let over_half = can_spill
                            && budget.is_some_and(|b| in_mem_bytes.saturating_add(state.reservation_bytes()) > b / 2);
                        if over_half {
                            if let Err(err) = flush_in_memory_into_collector(
                                &mut states,
                                &mut merged,
                                &mut tail,
                                Some(*state),
                                &mut spilled_collector,
                            ) {
                                consumer_error = Some(err);
                                break;
                            }
                        } else {
                            states.push(*state);
                        }
                    } else if let Some(acc) = merged.as_mut() {
                        let over_half = can_spill
                            && budget.is_some_and(|b| {
                                acc.reservation_bytes().saturating_add(state.reservation_bytes()) > b / 2
                            });
                        if over_half {
                            if let Err(err) = flush_in_memory_into_collector(
                                &mut states,
                                &mut merged,
                                &mut tail,
                                Some(*state),
                                &mut spilled_collector,
                            ) {
                                consumer_error = Some(err);
                                break;
                            }
                        } else if let Err(err) = tail.take(acc, *state) {
                            consumer_error = Some(err);
                            break;
                        }
                    } else {
                        merged = Some(*state);
                    }
                }
                Some(Err(err)) => {
                    consumer_error = Some(err);
                    break;
                }
                None => break,
            }
        }

        // Stop & join all worker threads cleanly before final merge.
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
        if let Some(fh) = framer_handle.take() {
            let _ = fh.join();
        }

        if let Some(err) = consumer_error {
            return Err(err);
        }

        // A join built on its left input aggregated in order on one thread before its rows
        // were emitted by the workers, and its float sums stay the sums of that order: a SUM
        // that added a float in some range is not merged from the ranges' partial sums but
        // taken again from the join's rows in order. The tables are in memory, so this
        // reads no input. Integer sums are exact in any partition and keep the merge.
        if float_sum {
            if let Some(rows) = source.reopen_whole() {
                states.clear();
                merged = None;
                tail.states.clear();
                spilled_collector = None;
                match BatchGroupByOperator::new(
                    wrap_chain(rows, &ops),
                    self.keys.clone(),
                    self.aggregates.clone(),
                    self.variables.clone(),
                    self.registry.clone(),
                )
                .with_memory_tracker(self.memory.clone())
                .consume_partial_or_spill(spill_cfg, None)?
                {
                    GroupConsumeResult::InMemory(state) => states.push(*state),
                    GroupConsumeResult::UngroupedBatch(_) => {
                        unreachable!("parallel aggregation does not run ungrouped spill")
                    }
                    GroupConsumeResult::Spilled(spilled) => {
                        let part_lists = spilled
                            .segments
                            .into_iter()
                            .map(|seg| seg.into_iter().map(|s| (s, 0u64)).collect())
                            .collect();
                        spilled_collector = Some((part_lists, spilled.seq_count));
                    }
                }
            }
        }

        if let Some((part_lists, _)) = spilled_collector {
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
            return Ok(Vec::new());
        }

        states.extend(merged.take());
        states.append(&mut tail.states);
        if states.is_empty() {
            states.push(
                BatchGroupByOperator::new(
                    Box::new(PrecomputedBatchStream::new(vec![], self.input_schema.clone())),
                    self.keys.clone(),
                    self.aggregates.clone(),
                    self.variables.clone(),
                    self.registry.clone(),
                )
                .with_memory_tracker(self.memory.clone())
                .consume_partial()?,
            );
        }

        let total_retained: usize = states.iter().map(PartialAggregateState::reservation_bytes).sum();
        if can_spill && budget.is_some_and(|b| total_retained * 2 + 16 * 1024 > b) {
            flush_in_memory_into_collector(&mut states, &mut merged, &mut tail, None, &mut spilled_collector)?;
            let (part_lists, _) = spilled_collector.unwrap();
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

/// The chunk states of a stream source (`ChunkedStream`) arrive one after another, and the
/// consumer merges each into the states before it, so that grouping keys that recur in many
/// chunks are held once. When the keys are mostly new in a chunk (high cardinality), those
/// serial merges are the whole cost and save no memory; the states that follow are then kept
/// as they are and merged at the end by the partitioned parallel merge
/// (`PartialAggregateState::finish_merged_with_top_n`), in chunk order, which gives the same
/// groups, values and order. A sample of the held groups' hashes ([`RepeatProbe`]) tells which
/// share of each new chunk's groups were held already; as soon as one chunk repeats more than
/// half of its groups, the keys do recur, and the held states are merged serially again, so
/// the tail never holds much more than one chunk of repeated groups.
struct HighCardinalityTail {
    /// Whether the tail may start (no memory budget, several workers).
    enabled: bool,
    /// Whether this query includes any `COUNT/SUM/AVG(DISTINCT)` aggregate (avoids scanning
    /// every group's accumulators on every chunk merge when no distinct aggregate exists).
    has_distinct: bool,
    /// Whether chunk states now go to the tail.
    active: bool,
    /// True when the tail was triggered by high-cardinality `CountDistinct`/`SumDistinct` sets
    /// rather than outer grouping keys, so repeat-rate probing samples distinct key hashes.
    distinct_mode: bool,
    states: Vec<PartialAggregateState>,
    probe: RepeatProbe,
}

/// A chunk state must hold at least this many groups (or distinct elements) for the tail to start.
const TAIL_MIN_STATE_GROUPS: usize = 4096;

impl HighCardinalityTail {
    fn new(enabled: bool, has_distinct: bool) -> Self {
        Self {
            enabled,
            has_distinct,
            active: false,
            distinct_mode: false,
            states: Vec::new(),
            probe: RepeatProbe::default(),
        }
    }

    /// Merge `state`, the next chunk's, into `merged`, or keep it in the tail.
    fn take(&mut self, merged: &mut PartialAggregateState, state: PartialAggregateState) -> StreamResult<()> {
        if self.active {
            let repeated = if self.distinct_mode {
                let mut probe_sampled = 0usize;
                let mut probe_repeated = 0usize;
                state.for_each_distinct_hash(|hash| {
                    self.probe.record_hash(hash, &mut probe_sampled, &mut probe_repeated);
                });
                RepeatProbe::share(probe_sampled, probe_repeated)
            } else {
                self.probe.repeated_share(state.group_hashes())
            };
            self.states.push(state);
            if repeated.is_some_and(|share| share > 0.5) {
                for state in self.states.drain(..) {
                    merged.merge(state)?;
                }
                self.active = false;
                self.distinct_mode = false;
                self.enabled = false;
                self.probe = RepeatProbe::default();
            }
            return Ok(());
        }
        if !self.enabled {
            return merged.merge(state);
        }
        let incoming = state.len();
        let before = merged.len();
        let (incoming_distinct, before_distinct) = if self.has_distinct {
            (state.distinct_elem_count(), merged.distinct_elem_count())
        } else {
            (0, 0)
        };
        merged.merge(state)?;
        // A chunk whose groups or distinct sets were mostly new: keys hardly recur.
        if incoming >= TAIL_MIN_STATE_GROUPS && (merged.len() - before).saturating_mul(2) > incoming {
            self.active = true;
            self.distinct_mode = false;
            self.probe.repeated_share(merged.group_hashes());
        } else if self.has_distinct
            && incoming_distinct >= TAIL_MIN_STATE_GROUPS
            && merged
                .distinct_elem_count()
                .saturating_sub(before_distinct)
                .saturating_mul(2)
                > incoming_distinct
        {
            self.active = true;
            self.distinct_mode = true;
            let mut s = 0;
            let mut r = 0;
            merged.for_each_distinct_hash(|hash| {
                self.probe.record_hash(hash, &mut s, &mut r);
            });
        }
        Ok(())
    }
}

/// The exact set of a 1-in-64 sample of group key hashes (picked by hash bits, so a key is
/// sampled in every chunk or in none): the share of a chunk's sampled groups already in the set
/// estimates the share of its groups seen in earlier chunks.
#[derive(Default)]
struct RepeatProbe {
    seen: hashbrown::HashSet<u64>,
}

impl RepeatProbe {
    const SAMPLE_BITS: u32 = 6;
    /// Fewer sampled groups than this make no estimate.
    const MIN_SAMPLE: usize = 32;

    #[inline]
    fn record_hash(&mut self, hash: u64, sampled: &mut usize, repeated: &mut usize) {
        let mask = (1u64 << Self::SAMPLE_BITS) - 1;
        if (hash >> 40) & mask == 0 {
            *sampled += 1;
            if !self.seen.insert(hash) {
                *repeated += 1;
            }
        }
    }

    #[inline]
    fn share(sampled: usize, repeated: usize) -> Option<f64> {
        (sampled >= Self::MIN_SAMPLE).then(|| repeated as f64 / sampled as f64)
    }

    /// Record `hashes` and return the share of the sampled ones that were recorded before.
    fn repeated_share(&mut self, hashes: &[u64]) -> Option<f64> {
        let (mut sampled, mut repeated) = (0usize, 0usize);
        for &hash in hashes {
            self.record_hash(hash, &mut sampled, &mut repeated);
        }
        Self::share(sampled, repeated)
    }
}

impl BatchStream for MorselAggregateStream {
    fn describe(&self) -> String {
        self.plan.clone()
    }

    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        if let Some(spilled) = self.spilled.as_mut() {
            return spilled.next_batch();
        }
        if !self.consumed {
            self.consumed = true;
            let batches = self.consume()?;
            if let Some(spilled) = self.spilled.as_mut() {
                return spilled.next_batch();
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
                Ok(None)
            }
        }
    }

    fn schema(&self) -> &BatchSchema {
        &self.schema
    }

    fn close(&self) {}
}

#[cfg(test)]
mod probe_tests {
    use super::{HighCardinalityTail, PrecomputedBatchStream, RepeatProbe};
    use crate::common::types::{Value, Variables};
    use crate::execution::batch::{BatchSchema, BatchToRowAdapter, ColumnBatch, ColumnType, TypedColumn};
    use crate::execution::batch_groupby::{BatchGroupByOperator, GroupConsumeResult, PartialAggregateState};
    use crate::execution::types::{
        Aggregate, CountAggregate, CountDistinctAggregate, Expression, Named, NamedAggregate,
    };
    use crate::functions::register_all;
    use crate::simd::bitmap::Bitmap;
    use crate::simd::padded_vec::PaddedVec;
    use crate::simd::selection::SelectionVector;
    use crate::syntax::ast::{PathExpr, PathSegment};
    use std::sync::Arc;

    fn mix(mut x: u64) -> u64 {
        x ^= x >> 33;
        x = x.wrapping_mul(0xff51_afd7_ed55_8ccd);
        x ^= x >> 33;
        x = x.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
        x ^ (x >> 33)
    }

    fn path(name: &str) -> PathExpr {
        PathExpr::new(vec![PathSegment::AttrName(name.to_string())])
    }

    fn run_chunk(
        batch: ColumnBatch,
        schema: BatchSchema,
        keys: Vec<PathExpr>,
        aggs: Vec<NamedAggregate>,
    ) -> PartialAggregateState {
        let registry = Arc::new(register_all().unwrap());
        let stream = Box::new(PrecomputedBatchStream::new(vec![batch], schema));
        match BatchGroupByOperator::new(stream, keys, aggs, Variables::default(), registry)
            .consume_partial_or_spill(None, None)
            .unwrap()
        {
            GroupConsumeResult::InMemory(state) => *state,
            GroupConsumeResult::Spilled(_) | GroupConsumeResult::UngroupedBatch(_) => {
                unreachable!("unlimited memory never spills")
            }
        }
    }

    #[test]
    fn the_probe_tells_new_chunks_from_repeated_ones() {
        let mut probe = RepeatProbe::default();
        let chunk = |range: std::ops::Range<u64>| range.map(mix).collect::<Vec<_>>();
        probe.repeated_share(&chunk(0..20_000));
        let fresh = probe.repeated_share(&chunk(20_000..40_000)).unwrap();
        assert!(fresh < 0.05, "{fresh}");
        let again = probe.repeated_share(&chunk(5_000..25_000)).unwrap();
        assert!(again > 0.9, "{again}");
        // Too few sampled groups to judge.
        assert_eq!(RepeatProbe::default().repeated_share(&chunk(0..100)), None);
    }

    #[test]
    fn high_cardinality_tail_activates_on_new_groups_and_falls_back_on_repeats() {
        let schema = BatchSchema {
            names: vec!["k".to_string()],
            types: vec![ColumnType::Int64],
        };
        let keys = vec![path("k")];
        let aggs = vec![NamedAggregate::new(
            Aggregate::Count(CountAggregate::new(), Named::Star),
            Some("n".to_string()),
        )];
        let make_chunk = |range: std::ops::Range<i64>| -> PartialAggregateState {
            let values: Vec<i64> = range.collect();
            let len = values.len();
            let batch = ColumnBatch {
                columns: vec![TypedColumn::Int64 {
                    data: PaddedVec::from_vec(values),
                    null: Bitmap::all_set(len),
                    missing: Bitmap::all_set(len),
                }],
                names: vec!["k".to_string()],
                selection: SelectionVector::All,
                len,
            };
            run_chunk(batch, schema.clone(), keys.clone(), aggs.clone())
        };

        let mut merged = make_chunk(0..5_000);
        let mut tail = HighCardinalityTail::new(true, false);
        assert!(!tail.active);

        // Mostly brand-new keys -> activates tail mode.
        tail.take(&mut merged, make_chunk(5_000..10_000)).unwrap();
        assert!(tail.active);
        assert!(!tail.distinct_mode);
        assert!(tail.states.is_empty());

        // Another fresh chunk stays deferred in `tail.states`.
        tail.take(&mut merged, make_chunk(10_000..15_000)).unwrap();
        assert!(tail.active);
        assert_eq!(tail.states.len(), 1);

        // Repeating > 50% of keys triggers fallback: drains tail serially into `merged` and disables tail.
        tail.take(&mut merged, make_chunk(0..5_000)).unwrap();
        assert!(!tail.active);
        assert!(!tail.enabled);
        assert!(tail.states.is_empty());
        assert_eq!(merged.len(), 15_000);

        let batches = PartialAggregateState::finish_merged(vec![merged], 1, usize::MAX).unwrap();
        let (batch, _) = &batches[0];
        assert_eq!(batch.len, 15_000);
        assert_eq!(BatchToRowAdapter::extract_value(&batch.columns[1], 0), Value::Int(2));
        assert_eq!(
            BatchToRowAdapter::extract_value(&batch.columns[1], 5_000),
            Value::Int(1)
        );
    }

    #[test]
    fn high_cardinality_tail_activates_in_distinct_mode_and_falls_back_on_repeats() {
        let schema = BatchSchema {
            names: vec!["k".to_string(), "v".to_string()],
            types: vec![ColumnType::Int64, ColumnType::Int64],
        };
        let keys = vec![path("k")];
        let aggs = vec![
            NamedAggregate::new(
                Aggregate::Count(CountAggregate::new(), Named::Star),
                Some("n".to_string()),
            ),
            NamedAggregate::new(
                Aggregate::CountDistinct(
                    CountDistinctAggregate::new(),
                    Named::Expression(Expression::Variable(path("v")), Some("v".to_string())),
                ),
                Some("cd".to_string()),
            ),
        ];
        let make_chunk = |range: std::ops::Range<i64>| -> PartialAggregateState {
            let vals: Vec<i64> = range.collect();
            let keys_col: Vec<i64> = vals.iter().map(|v| v % 2).collect();
            let len = vals.len();
            let batch = ColumnBatch {
                columns: vec![
                    TypedColumn::Int64 {
                        data: PaddedVec::from_vec(keys_col),
                        null: Bitmap::all_set(len),
                        missing: Bitmap::all_set(len),
                    },
                    TypedColumn::Int64 {
                        data: PaddedVec::from_vec(vals),
                        null: Bitmap::all_set(len),
                        missing: Bitmap::all_set(len),
                    },
                ],
                names: vec!["k".to_string(), "v".to_string()],
                selection: SelectionVector::All,
                len,
            };
            run_chunk(batch, schema.clone(), keys.clone(), aggs.clone())
        };

        let mut merged = make_chunk(0..5_000);
        let mut tail = HighCardinalityTail::new(true, true);

        // Low outer group count (2), high distinct-element growth -> activates `distinct_mode`.
        tail.take(&mut merged, make_chunk(5_000..10_000)).unwrap();
        assert!(tail.active);
        assert!(tail.distinct_mode);

        // Fresh distinct chunk stays deferred.
        tail.take(&mut merged, make_chunk(10_000..15_000)).unwrap();
        assert!(tail.active);
        assert_eq!(tail.states.len(), 1);

        // Repeating > 50% distinct elements drains back into `merged` with exact counts.
        tail.take(&mut merged, make_chunk(0..5_000)).unwrap();
        assert!(!tail.active);
        assert!(!tail.enabled);
        assert!(tail.states.is_empty());

        let batches = PartialAggregateState::finish_merged(vec![merged], 1, usize::MAX).unwrap();
        let (batch, _) = &batches[0];
        assert_eq!(batch.len, 2);
        // Each of the 2 groups saw 10_000 total rows and 7_500 distinct values.
        assert_eq!(
            BatchToRowAdapter::extract_value(&batch.columns[1], 0),
            Value::Int(10_000)
        );
        assert_eq!(
            BatchToRowAdapter::extract_value(&batch.columns[2], 0),
            Value::Int(7_500)
        );
        assert_eq!(
            BatchToRowAdapter::extract_value(&batch.columns[1], 1),
            Value::Int(10_000)
        );
        assert_eq!(
            BatchToRowAdapter::extract_value(&batch.columns[2], 1),
            Value::Int(7_500)
        );
    }
}
