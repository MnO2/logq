//! Morsel-driven parallel pipeline sinks:
//! - [`MorselStreamingStream`]: dynamic work-stealing with a bounded ordered reorder buffer,
//!   exact first-failing-row error cutoff, demand-driven LIMIT cancellation, and memory tracking.
//! - [`MorselAggregateStream`]: worker-local `PartialAggregateState` reduction with ordered
//!   or parallel partitioned merge and optional parallel top-N pruning.

use crate::common::types::Variables;
use crate::execution::batch::{BatchSchema, BatchStream, ColumnBatch, ColumnScope, PrecomputedBatchStream};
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

struct MorselSlot {
    batches: VecDeque<(ColumnBatch, MemoryReservation)>,
    error: Option<StreamError>,
    done: bool,
    push_waiter: bool,
    space_cv: Arc<Condvar>,
}

impl MorselSlot {
    fn new(space_cv: Arc<Condvar>) -> Self {
        Self {
            batches: VecDeque::new(),
            error: None,
            done: false,
            push_waiter: false,
            space_cv,
        }
    }
}

struct ReorderState {
    next_emit: usize,
    next_claim: usize,
    total_morsels: usize,
    window: usize,
    max_batches_per_morsel: usize,
    slots: VecDeque<MorselSlot>,
    free_cvs: Vec<Arc<Condvar>>,
    error_cutoff: usize,
    cancelled: bool,
    active_workers: usize,
    claim_waiters: usize,
    consumer_waiting: bool,
}

impl ReorderState {
    fn alloc_slot(&mut self) -> MorselSlot {
        let cv = self.free_cvs.pop().unwrap_or_else(|| Arc::new(Condvar::new()));
        MorselSlot::new(cv)
    }
}

struct StreamingShared {
    state: Mutex<ReorderState>,
    consumer_cv: Condvar,
    claim_cv: Condvar,
    cancelled_atomic: Arc<AtomicBool>,
}

struct WorkerExitGuard {
    shared: Arc<StreamingShared>,
}

impl Drop for WorkerExitGuard {
    fn drop(&mut self) {
        let wake_consumer = {
            let mut st = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
            st.active_workers = st.active_workers.saturating_sub(1);
            if st.active_workers == 0 && st.consumer_waiting {
                st.consumer_waiting = false;
                true
            } else {
                false
            }
        };
        if wake_consumer {
            self.shared.consumer_cv.notify_one();
        }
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
    framer: RefCell<Option<JoinHandle<()>>>,
    pending: RefCell<Option<PendingStreaming>>,
    local_batches: RefCell<VecDeque<(ColumnBatch, MemoryReservation)>>,
    schema: BatchSchema,
    scopes: Vec<ColumnScope>,
    remaining: Option<usize>,
    drain_slots: bool,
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
        let (schema, scopes) = chain_schema_and_scopes(&source, &ops);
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
        let free_cvs = (0..window).map(|_| Arc::new(Condvar::new())).collect();
        let shared = Arc::new(StreamingShared {
            state: Mutex::new(ReorderState {
                next_emit: 0,
                next_claim: 0,
                total_morsels,
                window,
                max_batches_per_morsel,
                slots: VecDeque::with_capacity(window),
                free_cvs,
                error_cutoff: usize::MAX,
                cancelled: false,
                active_workers: 0,
                claim_waiters: 0,
                consumer_waiting: false,
            }),
            consumer_cv: Condvar::new(),
            claim_cv: Condvar::new(),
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
            framer: RefCell::new(None),
            pending: RefCell::new(pending),
            local_batches: RefCell::new(VecDeque::new()),
            schema,
            scopes,
            remaining: row_limit,
            drain_slots: !budgeted && row_limit.is_none(),
        }
    }

    fn start_workers(&mut self) -> StreamResult<()> {
        let Some(pending) = self.pending.borrow_mut().take() else {
            return Ok(());
        };
        let ops = Arc::new(pending.ops);
        if let PipelineSource::ChunkedStream(chunked_source) = pending.source {
            let (chunk_bytes, chan_cap) = chunk_params(pending.morsel_bytes, pending.workers, &pending.memory);
            let eof_shared = self.shared.clone();
            let on_eof = Box::new(move |produced: usize| {
                let mut st = eof_shared.state.lock().unwrap_or_else(|e| e.into_inner());
                st.total_morsels = produced;
                st.consumer_waiting = false;
                drop(st);
                eof_shared.consumer_cv.notify_all();
                eof_shared.claim_cv.notify_all();
            });
            let (rx, framer_handle) = spawn_chunked_feeder(
                chunked_source.clone(),
                chunk_bytes,
                chan_cap,
                pending.memory.clone(),
                self.shared.cancelled_atomic.clone(),
                on_eof,
            )?;
            *self.framer.borrow_mut() = Some(framer_handle);
            {
                let mut st = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
                st.active_workers = pending.workers;
            }
            for worker_idx in 0..pending.workers {
                let shared = self.shared.clone();
                let source = chunked_source.clone();
                let worker_rx = rx.clone();
                let ops = ops.clone();
                let memory = pending.memory.clone();
                let handle = std::thread::Builder::new()
                    .name(format!("logq-scan-{worker_idx}"))
                    .spawn(move || {
                        let _guard = WorkerExitGuard { shared: shared.clone() };
                        Self::chunked_worker_loop(shared, source, worker_rx, ops, memory);
                    })
                    .map_err(|error| {
                        let mut st = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
                        st.active_workers = st.active_workers.saturating_sub(pending.workers - worker_idx);
                        StreamError::General(format!("could not start parallel pipeline worker: {error}"))
                    })?;
                self.workers.borrow_mut().push(handle);
            }
            drop(rx);
            return Ok(());
        }

        {
            let mut st = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
            st.active_workers = pending.workers;
        }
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

    fn chunked_worker_loop(
        shared: Arc<StreamingShared>,
        source: ChunkedStreamSource,
        rx: ChunkReceiver,
        ops: Arc<Vec<WorkerOp>>,
        memory: MemoryTracker,
    ) {
        let compact_divisor = if memory.limit().is_some() { 4 } else { 16 };
        loop {
            if shared.cancelled_atomic.load(AtomicOrdering::Relaxed) {
                return;
            }
            let received = {
                let guard = rx.lock().unwrap_or_else(|e| e.into_inner());
                if shared.cancelled_atomic.load(AtomicOrdering::Relaxed) {
                    return;
                }
                guard.recv()
            };
            let Ok((morsel, chunk_res)) = received else {
                return;
            };
            {
                let mut st = shared.state.lock().unwrap_or_else(|e| e.into_inner());
                loop {
                    if st.cancelled || morsel >= st.error_cutoff {
                        return;
                    }
                    if morsel < st.next_emit.saturating_add(st.window) {
                        let offset = morsel - st.next_emit;
                        while st.slots.len() <= offset {
                            let slot = st.alloc_slot();
                            st.slots.push_back(slot);
                        }
                        break;
                    }
                    st.claim_waiters += 1;
                    st = shared.claim_cv.wait(st).unwrap_or_else(|e| e.into_inner());
                    st.claim_waiters -= 1;
                }
            }

            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let chunk = chunk_res?;
                let leaf = source.format.open_chunk(chunk, shared.cancelled_atomic.clone());
                let mut stream = wrap_chain(leaf, &ops);
                while !shared.cancelled_atomic.load(AtomicOrdering::Relaxed) {
                    let Some(batch) = stream.next_batch()? else {
                        break;
                    };
                    if !batch.selection.any_active(batch.len) {
                        continue;
                    }
                    let batch = batch.compact_if_sparse(compact_divisor);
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

    fn worker_loop(
        shared: Arc<StreamingShared>,
        source: PipelineSource,
        ops: Arc<Vec<WorkerOp>>,
        total_morsels: usize,
        morsel_bytes: usize,
        split: MorselSplit,
        memory: MemoryTracker,
    ) {
        let compact_divisor = if memory.limit().is_some() { 4 } else { 16 };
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
                            let slot = st.alloc_slot();
                            st.slots.push_back(slot);
                        }
                        break m;
                    }
                    st.claim_waiters += 1;
                    st = shared.claim_cv.wait(st).unwrap_or_else(|e| e.into_inner());
                    st.claim_waiters -= 1;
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
                    let batch = batch.compact_if_sparse(compact_divisor);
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
                st.slots[offset].push_waiter = false;
                st.slots[offset].batches.push_back((batch, reservation));
                let wake_consumer = offset == 0 && st.consumer_waiting;
                if wake_consumer {
                    st.consumer_waiting = false;
                }
                drop(st);
                if wake_consumer {
                    shared.consumer_cv.notify_one();
                }
                return true;
            }
            st.slots[offset].push_waiter = true;
            let space_cv = st.slots[offset].space_cv.clone();
            st = space_cv.wait(st).unwrap_or_else(|e| e.into_inner());
        }
    }

    fn finish_morsel(shared: &StreamingShared, morsel: usize, result: StreamResult<()>) {
        let mut wake_spaces = Vec::new();
        let mut wake_claim = false;
        let mut wake_consumer = false;
        {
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
                        if later.push_waiter {
                            later.push_waiter = false;
                            wake_spaces.push(later.space_cv.clone());
                        }
                    }
                    if st.claim_waiters > 0 {
                        wake_claim = true;
                    }
                }
                st.slots[offset].error = Some(err);
            }
            st.slots[offset].done = true;
            if offset == 0 && st.consumer_waiting {
                st.consumer_waiting = false;
                wake_consumer = true;
            }
        }
        for cv in wake_spaces {
            cv.notify_all();
        }
        if wake_claim {
            shared.claim_cv.notify_all();
        }
        if wake_consumer {
            shared.consumer_cv.notify_one();
        }
    }

    fn stop(&self) {
        self.shared.cancelled_atomic.store(true, AtomicOrdering::Relaxed);
        self.pending.borrow_mut().take();
        self.local_batches.borrow_mut().clear();
        let wake_spaces = {
            let mut st = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
            st.cancelled = true;
            let cvs: Vec<_> = st
                .slots
                .drain(..)
                .filter_map(|slot| slot.push_waiter.then_some(slot.space_cv))
                .collect();
            cvs
        };
        for cv in wake_spaces {
            cv.notify_all();
        }
        self.shared.claim_cv.notify_all();
        self.shared.consumer_cv.notify_all();
        for handle in self.workers.borrow_mut().drain(..) {
            let _ = handle.join();
        }
        if let Some(handle) = self.framer.borrow_mut().take() {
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
        if let Some((batch, reservation)) = self.local_batches.borrow_mut().pop_front() {
            drop(reservation);
            return Ok(Some(batch));
        }
        if let Err(error) = self.start_workers() {
            self.stop();
            return Err(error);
        }

        let mut wake_space: Option<Arc<Condvar>> = None;
        let mut wake_claims: usize = 0;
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
                    while wake_claims > 0 {
                        self.shared.claim_cv.notify_one();
                        wake_claims -= 1;
                    }
                    st.consumer_waiting = true;
                    st = self.shared.consumer_cv.wait(st).unwrap_or_else(|e| e.into_inner());
                    st.consumer_waiting = false;
                    continue;
                }
                if !st.slots[0].batches.is_empty() {
                    let first = st.slots[0].batches.pop_front().unwrap();
                    if self.drain_slots && !st.slots[0].batches.is_empty() {
                        self.local_batches.borrow_mut().extend(st.slots[0].batches.drain(..));
                    }
                    if st.slots[0].push_waiter {
                        st.slots[0].push_waiter = false;
                        wake_space = Some(st.slots[0].space_cv.clone());
                    }
                    if self.drain_slots
                        && st.slots[0].done
                        && st.slots[0].error.is_none()
                        && st.slots[0].batches.is_empty()
                    {
                        let slot = st.slots.pop_front().unwrap();
                        st.next_emit += 1;
                        st.free_cvs.push(slot.space_cv);
                        if st.claim_waiters > wake_claims {
                            wake_claims += 1;
                        }
                    }
                    break ConsumerEvent::Batch(first.0, first.1);
                }
                if st.slots[0].done {
                    let slot = st.slots.pop_front().unwrap();
                    st.next_emit += 1;
                    st.free_cvs.push(slot.space_cv);
                    if st.claim_waiters > wake_claims {
                        wake_claims += 1;
                    }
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
                while wake_claims > 0 {
                    self.shared.claim_cv.notify_one();
                    wake_claims -= 1;
                }
                st.consumer_waiting = true;
                st = self.shared.consumer_cv.wait(st).unwrap_or_else(|e| e.into_inner());
                st.consumer_waiting = false;
            }
        };
        if let Some(cv) = wake_space {
            cv.notify_one();
        }
        for _ in 0..wake_claims {
            self.shared.claim_cv.notify_one();
        }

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
    spilled: Option<SpilledGroupOutputStream>,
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
        let (input_schema, _) = chain_schema_and_scopes(&source, &ops);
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
            spilled: None,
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

        let mut handles = Vec::with_capacity(workers);
        let mut framer_handle: Option<JoinHandle<()>> = None;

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
                chan_cap,
                self.memory.clone(),
                shared.cancelled_atomic.clone(),
                on_eof,
            )?;
            framer_handle = Some(framer);

            for worker_idx in 0..workers {
                let worker_shared = shared.clone();
                let worker_source = chunked_source.clone();
                let worker_rx = rx.clone();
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
                        loop {
                            if worker_shared.cancelled_atomic.load(AtomicOrdering::Relaxed) {
                                return;
                            }
                            let received = {
                                let guard = worker_rx.lock().unwrap_or_else(|e| e.into_inner());
                                if worker_shared.cancelled_atomic.load(AtomicOrdering::Relaxed) {
                                    return;
                                }
                                guard.recv()
                            };
                            let Ok((morsel, chunk_res)) = received else {
                                return;
                            };
                            {
                                let mut st = worker_shared.state.lock().unwrap_or_else(|e| e.into_inner());
                                loop {
                                    if st.cancelled || morsel >= st.error_cutoff {
                                        return;
                                    }
                                    if morsel < st.next_emit.saturating_add(st.window) {
                                        let offset = morsel - st.next_emit;
                                        while st.slots.len() <= offset {
                                            st.slots.push_back(AggSlot { result: None });
                                        }
                                        break;
                                    }
                                    st = worker_shared.producer_cv.wait(st).unwrap_or_else(|e| e.into_inner());
                                }
                            }

                            let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                let chunk = chunk_res?;
                                let leaf = worker_source
                                    .format
                                    .open_chunk(chunk, worker_shared.cancelled_atomic.clone());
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
                        drop(rx);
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
            drop(rx);
        } else {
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
                                    if st.cancelled
                                        || st.next_claim >= st.total_morsels
                                        || st.next_claim >= st.error_cutoff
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
                        for h in handles {
                            let _ = h.join();
                        }
                        return Err(StreamError::General(format!(
                            "could not start parallel aggregate worker: {error}"
                        )));
                    }
                }
            }
        }

        type SpilledCollector = (Vec<Vec<(SpillSegment, u64)>>, u64);
        let mut merged: Option<PartialAggregateState> = None;
        let mut states: Vec<PartialAggregateState> = Vec::new();
        let mut spilled_collector: Option<SpilledCollector> = None;
        let mut consumer_error: Option<StreamError> = None;
        let mut float_sum = false;

        let flush_in_memory_into_collector = |states: &mut Vec<PartialAggregateState>,
                                              merged: &mut Option<PartialAggregateState>,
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
                    if let Err(err) =
                        flush_in_memory_into_collector(&mut states, &mut merged, None, &mut spilled_collector)
                    {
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
                Some(Ok(GroupConsumeResult::InMemory(state))) => {
                    float_sum |= state.has_float_sum();
                    if spilled_collector.is_some() {
                        if let Err(err) = flush_in_memory_into_collector(
                            &mut states,
                            &mut merged,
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
                                Some(*state),
                                &mut spilled_collector,
                            ) {
                                consumer_error = Some(err);
                                break;
                            }
                        } else if let Err(err) = acc.merge(*state) {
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
            let names = self.schema.names.clone();
            let stride = self.aggregates.len();
            let key_columns = names.len().saturating_sub(stride);
            let stream =
                SpilledGroupOutputStream::from_partitions(part_lists, names, key_columns, stride, self.memory.clone())?;
            self.spilled = Some(stream);
            return Ok(Vec::new());
        }

        states.extend(merged.take());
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
            flush_in_memory_into_collector(&mut states, &mut merged, None, &mut spilled_collector)?;
            let (part_lists, _) = spilled_collector.unwrap();
            let names = self.schema.names.clone();
            let stride = self.aggregates.len();
            let key_columns = names.len().saturating_sub(stride);
            let stream =
                SpilledGroupOutputStream::from_partitions(part_lists, names, key_columns, stride, self.memory.clone())?;
            self.spilled = Some(stream);
            return Ok(Vec::new());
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

impl BatchStream for MorselAggregateStream {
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
