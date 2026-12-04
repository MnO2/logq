//! Morsel-driven parallel pipeline sinks:
//! - [`MorselStreamingStream`]: dynamic work-stealing with a bounded ordered reorder buffer,
//!   exact first-failing-row error cutoff, demand-driven LIMIT cancellation, and memory tracking.
//! - [`MorselAggregateStream`]: worker-local `PartialAggregateState` reduction with ordered
//!   or parallel partitioned merge and optional parallel top-N pruning.

use crate::common::types::Variables;
use crate::execution::batch::{BatchSchema, BatchStream, ColumnBatch, ColumnScope, PrecomputedBatchStream};
use crate::execution::batch_groupby::{
    BatchGroupByOperator, PARALLEL_MERGE_MIN_GROUPS, PartialAggregateState, output_names, run_parallel,
};
use crate::execution::batch_orderby::BatchOrderByOperator;
use crate::execution::memory::{MemoryReservation, MemoryTracker, estimate_batch};
use crate::execution::parallel::TopNPruneSpec;
use crate::execution::pipeline::operators::{WorkerOp, chain_schema_and_scopes, wrap_chain};
use crate::execution::pipeline::source::{MorselSplit, PipelineSource};
use crate::execution::types::{NamedAggregate, StreamError, StreamResult};
use crate::functions::FunctionRegistry;
use crate::simd::bitmap::Bitmap;
use crate::simd::selection::SelectionVector;
use crate::syntax::ast::PathExpr;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;

const UNBUDGETED_BATCHES_PER_MORSEL: usize = 4;
const BUDGETED_BATCHES_PER_MORSEL: usize = 2;

#[derive(Default)]
struct MorselSlot {
    batches: VecDeque<(ColumnBatch, MemoryReservation)>,
    error: Option<StreamError>,
    done: bool,
}

struct ReorderState {
    next_emit: usize,
    next_claim: usize,
    total_morsels: usize,
    window: usize,
    max_batches_per_morsel: usize,
    slots: VecDeque<MorselSlot>,
    error_cutoff: usize,
    cancelled: bool,
    active_workers: usize,
}

struct StreamingShared {
    state: Mutex<ReorderState>,
    consumer_cv: Condvar,
    producer_cv: Condvar,
    cancelled_atomic: Arc<AtomicBool>,
}

struct WorkerExitGuard {
    shared: Arc<StreamingShared>,
}

impl Drop for WorkerExitGuard {
    fn drop(&mut self) {
        let mut st = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
        st.active_workers = st.active_workers.saturating_sub(1);
        self.shared.consumer_cv.notify_one();
    }
}

struct PendingStreaming {
    source: PipelineSource,
    ops: Vec<WorkerOp>,
    workers: usize,
    total_morsels: usize,
    morsel_bytes: usize,
    split: MorselSplit,
    memory: MemoryTracker,
}

/// Dynamic work-stealing morsel pipeline emitting batches in exact morsel order.
pub(crate) struct MorselStreamingStream {
    shared: Arc<StreamingShared>,
    workers: RefCell<Vec<JoinHandle<()>>>,
    pending: RefCell<Option<PendingStreaming>>,
    schema: BatchSchema,
    scopes: Vec<ColumnScope>,
    remaining: Option<usize>,
}

impl MorselStreamingStream {
    pub(crate) fn new(
        source: PipelineSource,
        ops: Vec<WorkerOp>,
        threads: usize,
        split: MorselSplit,
        row_limit: Option<usize>,
        memory: MemoryTracker,
    ) -> Self {
        let (schema, scopes) = chain_schema_and_scopes(&source.schema(), &ops);
        let (workers, total_morsels, morsel_bytes) = if row_limit == Some(0) {
            (0, 0, 1)
        } else {
            source.plan_morsels(threads, split)
        };
        let budgeted = memory.limit().is_some();
        let window = if budgeted {
            workers.max(1)
        } else {
            (workers.saturating_mul(2)).max(4)
        };
        let max_batches_per_morsel = if budgeted {
            BUDGETED_BATCHES_PER_MORSEL
        } else {
            UNBUDGETED_BATCHES_PER_MORSEL
        };
        let shared = Arc::new(StreamingShared {
            state: Mutex::new(ReorderState {
                next_emit: 0,
                next_claim: 0,
                total_morsels,
                window,
                max_batches_per_morsel,
                slots: VecDeque::with_capacity(window),
                error_cutoff: usize::MAX,
                cancelled: false,
                active_workers: 0,
            }),
            consumer_cv: Condvar::new(),
            producer_cv: Condvar::new(),
            cancelled_atomic: Arc::new(AtomicBool::new(false)),
        });
        let pending = if workers > 0 && total_morsels > 0 {
            Some(PendingStreaming {
                source,
                ops,
                workers,
                total_morsels,
                morsel_bytes,
                split,
                memory,
            })
        } else {
            None
        };
        Self {
            shared,
            workers: RefCell::new(Vec::new()),
            pending: RefCell::new(pending),
            schema,
            scopes,
            remaining: row_limit,
        }
    }

    fn start_workers(&mut self) -> StreamResult<()> {
        let Some(pending) = self.pending.borrow_mut().take() else {
            return Ok(());
        };
        {
            let mut st = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
            st.active_workers = pending.workers;
        }
        let ops = Arc::new(pending.ops);
        for worker_idx in 0..pending.workers {
            let shared = self.shared.clone();
            let source = pending.source.clone();
            let ops = ops.clone();
            let memory = pending.memory.clone();
            let total_morsels = pending.total_morsels;
            let morsel_bytes = pending.morsel_bytes;
            let split = pending.split;
            let handle = std::thread::Builder::new()
                .name(format!("logq-scan-{worker_idx}"))
                .spawn(move || {
                    let _guard = WorkerExitGuard { shared: shared.clone() };
                    Self::worker_loop(shared, source, ops, total_morsels, morsel_bytes, split, memory);
                })
                .map_err(|error| {
                    // Roll back active_workers for any threads that were not spawned.
                    let mut st = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
                    st.active_workers = st.active_workers.saturating_sub(pending.workers - worker_idx);
                    StreamError::General(format!("could not start parallel pipeline worker: {error}"))
                })?;
            self.workers.borrow_mut().push(handle);
        }
        Ok(())
    }

    fn worker_loop(
        shared: Arc<StreamingShared>,
        source: PipelineSource,
        ops: Arc<Vec<WorkerOp>>,
        total_morsels: usize,
        morsel_bytes: usize,
        split: MorselSplit,
        memory: MemoryTracker,
    ) {
        loop {
            let morsel = {
                let mut st = shared.state.lock().unwrap_or_else(|e| e.into_inner());
                loop {
                    if st.cancelled || st.next_claim >= st.total_morsels || st.next_claim >= st.error_cutoff {
                        return;
                    }
                    if st.next_claim < st.next_emit.saturating_add(st.window) {
                        let m = st.next_claim;
                        st.next_claim += 1;
                        let offset = m - st.next_emit;
                        while st.slots.len() <= offset {
                            st.slots.push_back(MorselSlot::default());
                        }
                        break m;
                    }
                    st = shared.producer_cv.wait(st).unwrap_or_else(|e| e.into_inner());
                }
            };

            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let leaf = source.open_morsel(
                    morsel,
                    total_morsels,
                    morsel_bytes,
                    split,
                    shared.cancelled_atomic.clone(),
                );
                let mut stream = wrap_chain(leaf, &ops);
                while !shared.cancelled_atomic.load(AtomicOrdering::Relaxed) {
                    let Some(batch) = stream.next_batch()? else {
                        break;
                    };
                    if !batch.selection.any_active(batch.len) {
                        continue;
                    }
                    let batch = batch.compact_if_sparse();
                    let mut reservation = MemoryReservation::new(memory.clone());
                    if reservation.is_enabled() {
                        reservation.add(estimate_batch(&batch))?;
                    }
                    if !Self::push_batch(&shared, morsel, batch, reservation) {
                        break;
                    }
                }
                stream.close();
                Ok(())
            }))
            .unwrap_or_else(|_| Err(StreamError::General("parallel pipeline worker panicked".into())));

            Self::finish_morsel(&shared, morsel, result);
        }
    }

    fn push_batch(shared: &StreamingShared, morsel: usize, batch: ColumnBatch, reservation: MemoryReservation) -> bool {
        let mut st = shared.state.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if st.cancelled || morsel >= st.error_cutoff || morsel < st.next_emit {
                return false;
            }
            let offset = morsel - st.next_emit;
            if st.slots[offset].batches.len() < st.max_batches_per_morsel {
                st.slots[offset].batches.push_back((batch, reservation));
                if offset == 0 {
                    shared.consumer_cv.notify_one();
                }
                return true;
            }
            st = shared.producer_cv.wait(st).unwrap_or_else(|e| e.into_inner());
        }
    }

    fn finish_morsel(shared: &StreamingShared, morsel: usize, result: StreamResult<()>) {
        let mut st = shared.state.lock().unwrap_or_else(|e| e.into_inner());
        if st.cancelled || morsel < st.next_emit {
            return;
        }
        let offset = morsel - st.next_emit;
        if offset >= st.slots.len() {
            return;
        }
        if let Err(err) = result {
            if morsel < st.error_cutoff {
                st.error_cutoff = morsel;
                // Release queued batches from morsels strictly after the failing morsel.
                for later in st.slots.iter_mut().skip(offset + 1) {
                    later.batches.clear();
                }
                shared.producer_cv.notify_all();
            }
            st.slots[offset].error = Some(err);
        }
        st.slots[offset].done = true;
        if offset == 0 {
            shared.consumer_cv.notify_one();
        }
    }

    fn stop(&self) {
        self.shared.cancelled_atomic.store(true, AtomicOrdering::Relaxed);
        self.pending.borrow_mut().take();
        {
            let mut st = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
            st.cancelled = true;
            st.slots.clear();
            self.shared.producer_cv.notify_all();
            self.shared.consumer_cv.notify_all();
        }
        for handle in self.workers.borrow_mut().drain(..) {
            let _ = handle.join();
        }
    }
}

enum ConsumerEvent {
    Batch(ColumnBatch, MemoryReservation),
    Error(StreamError),
    Eof,
}

impl BatchStream for MorselStreamingStream {
    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        if self.remaining == Some(0) {
            self.stop();
            return Ok(None);
        }
        if let Err(error) = self.start_workers() {
            self.stop();
            return Err(error);
        }

        let event = {
            let mut st = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
            loop {
                if st.next_emit >= st.total_morsels {
                    break ConsumerEvent::Eof;
                }
                if st.slots.is_empty() {
                    if st.active_workers == 0 {
                        break ConsumerEvent::Error(StreamError::General(
                            "parallel pipeline workers exited before completing all morsels".into(),
                        ));
                    }
                    st = self.shared.consumer_cv.wait(st).unwrap_or_else(|e| e.into_inner());
                    continue;
                }
                if let Some((batch, reservation)) = st.slots[0].batches.pop_front() {
                    self.shared.producer_cv.notify_all();
                    break ConsumerEvent::Batch(batch, reservation);
                }
                if st.slots[0].done {
                    let slot = st.slots.pop_front().unwrap();
                    st.next_emit += 1;
                    self.shared.producer_cv.notify_all();
                    if let Some(err) = slot.error {
                        break ConsumerEvent::Error(err);
                    }
                    continue;
                }
                if st.active_workers == 0 {
                    break ConsumerEvent::Error(StreamError::General(
                        "parallel pipeline worker exited without completing morsel".into(),
                    ));
                }
                st = self.shared.consumer_cv.wait(st).unwrap_or_else(|e| e.into_inner());
            }
        };

        match event {
            ConsumerEvent::Batch(mut batch, reservation) => {
                drop(reservation);
                if let Some(remaining) = self.remaining {
                    let active = batch.selection.count_active(batch.len);
                    if active >= remaining {
                        if active > remaining {
                            let mut selected = Bitmap::all_unset(batch.len);
                            let mut kept = 0;
                            for row in 0..batch.len {
                                if batch.selection.is_active(row, batch.len) {
                                    if kept == remaining {
                                        break;
                                    }
                                    selected.set(row);
                                    kept += 1;
                                }
                            }
                            batch.selection = SelectionVector::Bitmap(selected);
                        }
                        self.remaining = Some(0);
                        self.stop();
                    } else {
                        self.remaining = Some(remaining - active);
                    }
                }
                Ok(Some(batch))
            }
            ConsumerEvent::Error(err) => {
                self.stop();
                Err(err)
            }
            ConsumerEvent::Eof => {
                self.stop();
                Ok(None)
            }
        }
    }

    fn schema(&self) -> &BatchSchema {
        &self.schema
    }

    fn scopes(&self) -> &[ColumnScope] {
        &self.scopes
    }

    fn close(&self) {
        self.stop();
    }
}

impl Drop for MorselStreamingStream {
    fn drop(&mut self) {
        self.stop();
    }
}

// ---------------------------------------------------------------------------
// MorselAggregateStream
// ---------------------------------------------------------------------------

struct AggSlot {
    result: Option<StreamResult<Box<PartialAggregateState>>>,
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
    consumed: bool,
    output_memory: MemoryReservation,
    pending: VecDeque<(ColumnBatch, MemoryReservation)>,
}

impl MorselAggregateStream {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        source: PipelineSource,
        ops: Vec<WorkerOp>,
        keys: Vec<PathExpr>,
        aggregates: Vec<NamedAggregate>,
        variables: Variables,
        registry: Arc<FunctionRegistry>,
        memory: MemoryTracker,
        threads: usize,
        top_n_prune: Option<TopNPruneSpec>,
    ) -> Self {
        let (input_schema, _) = chain_schema_and_scopes(&source.schema(), &ops);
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
            consumed: false,
            output_memory: MemoryReservation::default(),
            pending: VecDeque::new(),
        }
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
            return PartialAggregateState::finish_merged(vec![empty_state], 1, PARALLEL_MERGE_MIN_GROUPS);
        }

        let collect = total_morsels <= workers;
        let window = workers.max(1);
        let initial_slots = total_morsels.min(workers);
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

        let ops = Arc::new(self.ops.clone());
        let keys = Arc::new(self.keys.clone());
        let aggregates = Arc::new(self.aggregates.clone());
        let variables = Arc::new(self.variables.clone());
        let registry = self.registry.clone();
        let memory = self.memory.clone();

        let mut handles = Vec::with_capacity(workers);
        for worker_idx in 0..workers {
            let worker_shared = shared.clone();
            let source = source.clone();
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
                    let mut initial_morsel = Some(worker_idx);
                    loop {
                        let morsel = if let Some(m) = initial_morsel.take() {
                            let st = worker_shared.state.lock().unwrap_or_else(|e| e.into_inner());
                            if st.cancelled || m >= st.total_morsels || m >= st.error_cutoff {
                                return;
                            }
                            m
                        } else {
                            let mut st = worker_shared.state.lock().unwrap_or_else(|e| e.into_inner());
                            loop {
                                if st.cancelled || st.next_claim >= st.total_morsels || st.next_claim >= st.error_cutoff
                                {
                                    return;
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
                                st = worker_shared.producer_cv.wait(st).unwrap_or_else(|e| e.into_inner());
                            }
                        };

                        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            let leaf = source.open_morsel(
                                morsel,
                                total_morsels,
                                morsel_bytes,
                                MorselSplit::WorkerRanges,
                                worker_shared.cancelled_atomic.clone(),
                            );
                            let stream = wrap_chain(leaf, &ops);
                            BatchGroupByOperator::new(
                                stream,
                                (*keys).clone(),
                                (*aggregates).clone(),
                                (*variables).clone(),
                                registry.clone(),
                            )
                            .with_memory_tracker(memory.clone())
                            .consume_partial()
                            .map(Box::new)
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
                    for h in handles {
                        let _ = h.join();
                    }
                    return Err(StreamError::General(format!(
                        "could not start parallel aggregate worker: {error}"
                    )));
                }
            }
        }

        let mut merged: Option<PartialAggregateState> = None;
        let mut states = Vec::new();
        let mut consumer_error: Option<StreamError> = None;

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
                Some(Ok(state)) => {
                    if collect {
                        states.push(*state);
                    } else if let Some(acc) = merged.as_mut() {
                        if let Err(err) = acc.merge(*state) {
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

        if let Some(err) = consumer_error {
            return Err(err);
        }

        states.extend(merged);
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

        let batches = PartialAggregateState::finish_merged(states, workers, PARALLEL_MERGE_MIN_GROUPS)?;
        self.prune_top_n(workers, batches)
    }
}

impl BatchStream for MorselAggregateStream {
    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        if !self.consumed {
            self.consumed = true;
            let batches = self.consume()?;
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
