//! Dynamic work-stealing streaming sink ([`MorselStreamingStream`]) with a bounded ordered
//! reorder buffer, exact first-failing-row error cutoff, demand-driven LIMIT cancellation,
//! and shared `--max-memory` tracking across both fixed-morsel and chunked stream sources.

use crate::execution::batch::{BatchSchema, BatchStream, ColumnBatch, ColumnScope};
use crate::execution::memory::{MemoryReservation, MemoryTracker, estimate_batch};
use crate::execution::pipeline::chunked::{ChunkReceiver, ChunkedStreamSource, chunk_params, spawn_chunked_feeder};
use crate::execution::pipeline::operators::{
    WorkerOp, build_full_join_post_eof_stream, chain_schema_and_scopes, has_parallel_full_join, wrap_chain_for_morsel,
};
use crate::execution::pipeline::source::{MorselSplit, PipelineSource};
use crate::execution::spill::MIN_HASH_SPILL_BUDGET;
use crate::execution::types::{StreamError, StreamResult};
use crate::simd::bitmap::Bitmap;
use crate::simd::selection::SelectionVector;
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
    mem_cv: Condvar,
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

#[derive(Clone)]
enum StreamingFeeder {
    Fixed {
        source: PipelineSource,
        total_morsels: usize,
        morsel_bytes: usize,
        split: MorselSplit,
    },
    Chunked {
        source: ChunkedStreamSource,
        rx: ChunkReceiver,
    },
}

impl StreamingFeeder {
    /// Claim the next morsel id and open its leaf `BatchStream`, waiting for reorder-window
    /// headroom so workers stay bounded ahead of the consumer.
    fn next_morsel(&self, shared: &StreamingShared) -> Option<(usize, StreamResult<Box<dyn BatchStream>>)> {
        match self {
            StreamingFeeder::Fixed {
                source,
                total_morsels,
                morsel_bytes,
                split,
            } => {
                let morsel = {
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
                let leaf = source.open_morsel(
                    morsel,
                    *total_morsels,
                    *morsel_bytes,
                    *split,
                    shared.cancelled_atomic.clone(),
                );
                Some((morsel, Ok(leaf)))
            }
            StreamingFeeder::Chunked { source, rx } => {
                // The receiver stays locked until the chunk is inside the window. Chunks arrive in
                // order, so one worker waits here at most, and it is the one that is due next: the
                // consumer wakes a single waiter per morsel it emits, and no other can take that
                // wake-up while the one that is due sleeps on.
                let receiver = rx.lock().unwrap_or_else(|e| e.into_inner());
                if shared.cancelled_atomic.load(AtomicOrdering::Relaxed) {
                    return None;
                }
                let Ok((morsel, chunk_res)) = receiver.recv() else {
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
                drop(receiver);
                let stream = chunk_res.map(|chunk| source.format.open_chunk(chunk, shared.cancelled_atomic.clone()));
                Some((morsel, stream))
            }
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
    /// Post-EOF unmatched-right stream specification for morsel-parallel `FULL OUTER JOIN`.
    post_eof_spec: Option<(Vec<WorkerOp>, BatchSchema, Vec<ColumnScope>)>,
    /// Active post-EOF stream once all probe morsels complete cleanly without error.
    post_eof_stream: Option<Box<dyn BatchStream>>,
    /// What the stream was built with, for `explain --analyze` (the source moves to workers).
    plan: String,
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
        let leaf_schema = source.schema();
        let leaf_scopes = source.scopes();
        let (schema, scopes) = chain_schema_and_scopes(&source, &ops);
        let post_eof_spec =
            (row_limit != Some(0) && has_parallel_full_join(&ops)).then(|| (ops.clone(), leaf_schema, leaf_scopes));
        let (workers, total_morsels, morsel_bytes) = if row_limit == Some(0) {
            (0, 0, 1)
        } else {
            source.plan_morsels(threads, split)
        };
        let plan = format!(
            "MorselStreamingStream [source {}, {workers} workers, {} morsels, stages [{}]{}]",
            source.kind(),
            match split {
                MorselSplit::DynamicStreaming => "dynamic",
                MorselSplit::WorkerRanges => "worker-range",
            },
            ops.iter().map(WorkerOp::name).collect::<Vec<_>>().join(", "),
            row_limit.map_or(String::new(), |limit| format!(", limit {limit}")),
        );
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
            mem_cv: Condvar::new(),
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
            post_eof_spec,
            post_eof_stream: None,
            plan,
        }
    }

    fn apply_row_limit(&mut self, mut batch: ColumnBatch) -> ColumnBatch {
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
        batch
    }

    fn next_post_eof_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        while let Some(stream) = self.post_eof_stream.as_mut() {
            match stream.next_batch()? {
                Some(batch) => {
                    if !batch.selection.any_active(batch.len) {
                        continue;
                    }
                    return Ok(Some(self.apply_row_limit(batch)));
                }
                None => {
                    stream.close();
                    self.post_eof_stream = None;
                    return Ok(None);
                }
            }
        }
        Ok(None)
    }

    fn start_workers(&mut self) -> StreamResult<()> {
        let Some(pending) = self.pending.borrow_mut().take() else {
            return Ok(());
        };
        let ops = Arc::new(pending.ops);
        let feeder = match pending.source {
            PipelineSource::ChunkedStream(chunked_source) => {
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
                    crate::execution::pipeline::chunked::max_chunk_bytes(chunk_bytes, &pending.memory),
                    chan_cap,
                    pending.memory.clone(),
                    self.shared.cancelled_atomic.clone(),
                    on_eof,
                )?;
                *self.framer.borrow_mut() = Some(framer_handle);
                StreamingFeeder::Chunked {
                    source: chunked_source,
                    rx,
                }
            }
            source => StreamingFeeder::Fixed {
                source,
                total_morsels: pending.total_morsels,
                morsel_bytes: pending.morsel_bytes,
                split: pending.split,
            },
        };

        {
            let mut st = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
            st.active_workers = pending.workers;
        }
        for worker_idx in 0..pending.workers {
            let shared = self.shared.clone();
            let worker_feeder = feeder.clone();
            let ops = ops.clone();
            let memory = pending.memory.clone();
            let handle = std::thread::Builder::new()
                .name(format!("logq-scan-{worker_idx}"))
                .spawn(move || {
                    let _guard = WorkerExitGuard { shared: shared.clone() };
                    Self::worker_loop(shared, worker_feeder, ops, memory);
                })
                .map_err(|error| {
                    let mut st = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
                    st.active_workers = st.active_workers.saturating_sub(pending.workers - worker_idx);
                    StreamError::General(format!("could not start parallel pipeline worker: {error}"))
                })?;
            self.workers.borrow_mut().push(handle);
        }
        // Drop the local `ChunkReceiver` clone so only active workers retain it.
        drop(feeder);
        Ok(())
    }

    fn worker_loop(
        shared: Arc<StreamingShared>,
        feeder: StreamingFeeder,
        ops: Arc<Vec<WorkerOp>>,
        memory: MemoryTracker,
    ) {
        let compact_divisor = if memory.limit().is_some() { 4 } else { 16 };
        while let Some((morsel, leaf_res)) = feeder.next_morsel(&shared) {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let leaf = leaf_res?;
                let mut stream = wrap_chain_for_morsel(leaf, &ops, morsel);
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
                        let bytes = estimate_batch(&batch);
                        if !Self::reserve_with_backpressure(&shared, morsel, bytes, &memory, &mut reservation)? {
                            break;
                        }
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

    /// Reserve `bytes` for a batch on `morsel` with deadlock-free memory backpressure.
    ///
    /// Lookahead morsels (`morsel > next_emit`) leave at least three quarters of `--max-memory`
    /// free for the head morsel and downstream stateful operators; if headroom is temporarily
    /// tight, they wait on `mem_cv` until the consumer drains earlier batches or advances
    /// `next_emit`. The head waits only while a batch of its own is queued: the consumer comes
    /// back for that one. With none queued the consumer waits for this very batch, or will once
    /// it is done with the one before, and keeps its state meanwhile. The batch is in flight, not
    /// retained, so where the operators above can spill what they keep it passes uncharged, as
    /// the batch a single thread scans does; below that budget the query fails.
    /// Returns `Ok(false)` if the stream was cancelled or cut off by an earlier error.
    fn reserve_with_backpressure(
        shared: &StreamingShared,
        morsel: usize,
        bytes: usize,
        memory: &MemoryTracker,
        reservation: &mut MemoryReservation,
    ) -> StreamResult<bool> {
        let Some(limit) = memory.limit() else {
            return Ok(true);
        };
        let lookahead_floor = (limit / 4).saturating_mul(3);
        let mut st = shared.state.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if st.cancelled || morsel >= st.error_cutoff || morsel < st.next_emit {
                return Ok(false);
            }
            let ahead_of_head = morsel > st.next_emit;
            let head_queued = !st.slots.is_empty() && !st.slots[0].batches.is_empty();
            if ahead_of_head && memory.available().unwrap_or(0) < bytes.saturating_add(lookahead_floor) {
                st = shared.mem_cv.wait(st).unwrap_or_else(|e| e.into_inner());
                continue;
            }
            match reservation.add(bytes) {
                Ok(()) => return Ok(true),
                Err(StreamError::MemoryBudgetExceeded) if ahead_of_head || head_queued => {
                    st = shared.mem_cv.wait(st).unwrap_or_else(|e| e.into_inner());
                }
                Err(StreamError::MemoryBudgetExceeded) if limit >= MIN_HASH_SPILL_BUDGET => return Ok(true),
                Err(err) => return Err(err),
            }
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
        shared.mem_cv.notify_all();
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
        self.shared.mem_cv.notify_all();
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
    fn describe(&self) -> String {
        self.plan.clone()
    }

    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        if self.remaining == Some(0) {
            self.stop();
            self.post_eof_spec = None;
            self.post_eof_stream = None;
            return Ok(None);
        }
        if self.post_eof_stream.is_some() {
            return self.next_post_eof_batch();
        }
        if let Some((batch, reservation)) = self.local_batches.borrow_mut().pop_front() {
            drop(reservation);
            self.shared.mem_cv.notify_all();
            return Ok(Some(batch));
        }
        if let Err(error) = self.start_workers() {
            self.stop();
            return Err(error);
        }

        let mut wake_space: Option<Arc<Condvar>> = None;
        let mut wake_claims: usize = 0;
        let mut advanced_emit = false;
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
                    if advanced_emit {
                        self.shared.mem_cv.notify_all();
                        advanced_emit = false;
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
                        advanced_emit = true;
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
                    advanced_emit = true;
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
                if advanced_emit {
                    self.shared.mem_cv.notify_all();
                    advanced_emit = false;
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
        if advanced_emit {
            self.shared.mem_cv.notify_all();
        }

        match event {
            ConsumerEvent::Batch(batch, reservation) => {
                drop(reservation);
                self.shared.mem_cv.notify_all();
                Ok(Some(self.apply_row_limit(batch)))
            }
            ConsumerEvent::Error(err) => {
                self.stop();
                self.post_eof_spec = None;
                Err(err)
            }
            ConsumerEvent::Eof => {
                self.stop();
                if let Some((ops, leaf_schema, leaf_scopes)) = self.post_eof_spec.take() {
                    if let Some(post_stream) = build_full_join_post_eof_stream(&ops, &leaf_schema, &leaf_scopes) {
                        self.post_eof_stream = Some(post_stream);
                        return self.next_post_eof_batch();
                    }
                }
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution::field_analysis::JsonProjection;
    use crate::execution::pipeline::source::{FileInput, MorselSplit, PipelineSource};
    use crate::execution::pipeline::test_support::{PATIENCE, within_patience};
    use std::io::Write;

    #[test]
    fn morsel_streaming_tiny_budget_fails_without_deadlock_and_tight_budget_backpressures() {
        within_patience(|| {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("stream.jsonl");
            {
                let mut file = std::io::BufWriter::new(std::fs::File::create(&path).unwrap());
                for i in 0..4_000usize {
                    writeln!(file, "{{\"id\":{i},\"msg\":\"payload-{i:06}-0123456789abcdef\"}}").unwrap();
                }
            }

            let proj = JsonProjection::from_roots(vec!["id".into(), "msg".into()]);
            let input = Arc::new(FileInput::open(&path).expect("temp file opens"));

            // A budget smaller than a single batch must fail cleanly with MemoryBudgetExceeded (no deadlock).
            let tiny_mem = MemoryTracker::new(Some(1024));
            let mut tiny_stream = MorselStreamingStream::new(
                PipelineSource::FileJson {
                    input: input.clone(),
                    projection: proj.clone(),
                    error_tracker: crate::execution::datasource::ErrorTracker::default(),
                },
                Vec::new(),
                4,
                MorselSplit::DynamicStreaming,
                None,
                tiny_mem.clone(),
            );
            let mut saw_budget_err = false;
            while let Some(res) = match tiny_stream.next_batch() {
                Ok(Some(b)) => Some(Ok(b)),
                Ok(None) => None,
                Err(e) => Some(Err(e)),
            } {
                if let Err(StreamError::MemoryBudgetExceeded) = res {
                    saw_budget_err = true;
                    break;
                }
            }
            assert!(saw_budget_err, "tiny budget must fail with MemoryBudgetExceeded");
            drop(tiny_stream);
            assert_eq!(tiny_mem.used(), 0);

            // A tight budget that fits >= 2 batches must backpressure and succeed without failing.
            let tight_mem = MemoryTracker::new(Some(512 * 1024));
            let mut ok_stream = MorselStreamingStream::new(
                PipelineSource::FileJson {
                    input,
                    projection: proj,
                    error_tracker: crate::execution::datasource::ErrorTracker::default(),
                },
                Vec::new(),
                4,
                MorselSplit::DynamicStreaming,
                None,
                tight_mem.clone(),
            );
            let mut rows = 0usize;
            while let Some(batch) = ok_stream.next_batch().unwrap() {
                rows += batch.selection.count_active(batch.len);
            }
            assert_eq!(rows, 4_000);
            drop(ok_stream);
            assert_eq!(tight_mem.used(), 0);
        });
    }

    const ROWS: usize = 12_000;

    /// `ROWS` lines read by four workers under `memory`.
    fn scan(input: &Arc<FileInput>, memory: &MemoryTracker) -> MorselStreamingStream {
        MorselStreamingStream::new(
            PipelineSource::FileJson {
                input: input.clone(),
                projection: JsonProjection::from_roots(vec!["id".into(), "msg".into()]),
                error_tracker: crate::execution::datasource::ErrorTracker::default(),
            },
            Vec::new(),
            4,
            MorselSplit::DynamicStreaming,
            None,
            memory.clone(),
        )
    }

    /// The input of [`scan`] and the bytes of its largest batch.
    fn scan_input(directory: &std::path::Path) -> (Arc<FileInput>, usize) {
        let path = directory.join("rows.jsonl");
        let lines: String = (0..ROWS)
            .map(|id| format!("{{\"id\":{id},\"msg\":\"payload-{id:06}-0123456789abcdef\"}}\n"))
            .collect();
        std::fs::write(&path, lines).unwrap();
        let input = Arc::new(FileInput::open(&path).expect("temp file opens"));
        let mut stream = scan(&input, &MemoryTracker::new(None));
        let mut largest = 0;
        while let Some(batch) = stream.next_batch().unwrap() {
            largest = largest.max(estimate_batch(&batch));
        }
        (input, largest)
    }

    /// The operators above keep most of the budget, or all of it, while they ask for the next
    /// batch. One thread never charges a scanned batch, so where those operators can spill the
    /// batch passes uncharged, and below that budget the query fails.
    #[test]
    fn a_batch_that_does_not_fit_passes_where_the_operators_above_can_spill() {
        within_patience(|| {
            let directory = tempfile::tempdir().unwrap();
            let (input, largest) = scan_input(directory.path());
            for (budget, passes) in [(MIN_HASH_SPILL_BUDGET, true), (MIN_HASH_SPILL_BUDGET - 1, false)] {
                for state_bytes in [budget - largest / 2, budget] {
                    let memory = MemoryTracker::new(Some(budget));
                    let mut state = MemoryReservation::new(memory.clone());
                    state.resize(state_bytes).unwrap();
                    let mut stream = scan(&input, &memory);
                    let mut rows = 0;
                    let outcome = loop {
                        match stream.next_batch() {
                            Ok(Some(batch)) => rows += batch.selection.count_active(batch.len),
                            Ok(None) => break Ok(()),
                            Err(error) => break Err(error),
                        }
                        assert!(memory.used() <= budget);
                    };
                    match outcome {
                        Ok(()) => assert!(passes && rows == ROWS, "{state_bytes} of {budget}: {rows} rows"),
                        Err(error) => assert!(
                            !passes && matches!(error, StreamError::MemoryBudgetExceeded),
                            "{state_bytes} of {budget}: {error:?} after {rows} rows"
                        ),
                    }
                    drop(stream);
                    assert_eq!(memory.used(), state.bytes());
                }
            }
        });
    }

    /// The consumer wakes one waiting worker for each morsel it emits, so that has to be the
    /// worker that is due. Workers that each held a chunk of their own waited for different
    /// morsels: one that was not due could take the wake-up, the due one slept on, and the query
    /// never ended.
    #[test]
    fn only_the_worker_with_the_next_chunk_waits_for_the_window() {
        within_patience(|| {
            use crate::execution::pipeline::chunked::{ChunkCharge, ChunkFormat, ChunkInput, StreamChunk};
            use std::sync::mpsc;
            use std::time::{Duration, Instant};

            let source = ChunkedStreamSource {
                input: ChunkInput::Stdin,
                format: ChunkFormat::Json {
                    projection: JsonProjection::from_roots(vec!["id".into()]),
                    error_tracker: crate::execution::datasource::ErrorTracker::default(),
                },
            };
            // A framer and three workers: three morsels may be ahead of the consumer. Only the
            // window is used; the stream itself is never started.
            let stream = MorselStreamingStream::new(
                PipelineSource::ChunkedStream(source.clone()),
                Vec::new(),
                4,
                MorselSplit::DynamicStreaming,
                None,
                MemoryTracker::new(Some(8 * 1024 * 1024)),
            );
            let shared = stream.shared.clone();
            let window = shared.state.lock().unwrap().window;
            assert_eq!(window, 3);

            const CHUNKS: usize = 9;
            let (chunks, receiver) = mpsc::sync_channel(CHUNKS);
            for id in 0..CHUNKS {
                let chunk = StreamChunk {
                    data: format!("{{\"id\":{id}}}\n").into_bytes(),
                    charge: ChunkCharge::new(&MemoryTracker::default(), &Arc::default()),
                    terminal_read_error: None,
                    csv_headers: None,
                    source_label: "stdin".into(),
                    start_line: id + 1,
                };
                chunks.send((id, Ok(chunk))).unwrap();
            }
            let feeder = StreamingFeeder::Chunked {
                source,
                rx: Arc::new(Mutex::new(receiver)),
            };
            let (claimed, admitted) = mpsc::channel();
            let workers: Vec<_> = (0..CHUNKS)
                .map(|_| {
                    let (shared, feeder, claimed) = (shared.clone(), feeder.clone(), claimed.clone());
                    std::thread::spawn(move || {
                        let (morsel, _) = feeder.next_morsel(&shared).expect("a chunk is queued for every worker");
                        claimed.send(morsel).unwrap();
                    })
                })
                .collect();
            let next = || {
                admitted
                    .recv_timeout(Duration::from_secs(20))
                    .expect("no worker went on")
            };
            let mut first: Vec<usize> = (0..window).map(|_| next()).collect();
            first.sort_unstable();
            assert_eq!(first, [0, 1, 2]);

            // Every other worker is started and has nothing to do but wait.
            let started = Instant::now();
            while started.elapsed() < Duration::from_millis(50) || shared.state.lock().unwrap().claim_waiters == 0 {
                assert!(started.elapsed() < PATIENCE / 4, "no worker waits for the window");
                std::thread::yield_now();
            }
            assert_eq!(shared.state.lock().unwrap().claim_waiters, 1);

            // The consumer emits one morsel at a time, and each wake-up lets the next chunk in.
            for expected in window..CHUNKS {
                let wake = {
                    let mut state = shared.state.lock().unwrap();
                    state.slots.pop_front();
                    state.next_emit += 1;
                    state.claim_waiters > 0
                };
                if wake {
                    shared.claim_cv.notify_one();
                }
                assert_eq!(next(), expected);
            }
            for worker in workers {
                worker.join().unwrap();
            }
        });
    }
}
