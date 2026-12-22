//! Dynamic work-stealing streaming sink ([`MorselStreamingStream`]) with a bounded ordered
//! reorder buffer, exact first-failing-row error cutoff, demand-driven LIMIT cancellation,
//! and shared `--max-memory` tracking across both fixed-morsel and chunked stream sources.

use crate::execution::batch::{BatchSchema, BatchStream, ColumnBatch, ColumnScope};
use crate::execution::memory::{MemoryReservation, MemoryTracker, estimate_batch};
use crate::execution::pipeline::feed::{ClaimedMorsel, MorselFeed, MorselPlan, ScanThreads};
use crate::execution::pipeline::operators::{
    WorkerOp, build_full_join_post_eof_stream, chain_schema_and_scopes, has_parallel_full_join, wrap_chain_for_morsel,
};
use crate::execution::pipeline::progress::{MorselWindow, OrderedExchange, Refused, Turn, Worker, wait};
use crate::execution::pipeline::source::{MorselSplit, PipelineSource};
use crate::execution::probe::{Lane, Wait};
use crate::execution::types::{StreamError, StreamResult};
use crate::simd::bitmap::Bitmap;
use crate::simd::selection::SelectionVector;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::sync::{Arc, Condvar};

const UNBUDGETED_BATCHES_PER_MORSEL: usize = 4;
const BUDGETED_BATCHES_PER_MORSEL: usize = 2;

/// The output of one morsel that the consumer has not taken yet.
#[derive(Default)]
struct MorselSlot {
    batches: VecDeque<(ColumnBatch, MemoryReservation)>,
    error: Option<StreamError>,
    done: bool,
    /// The worker of this morsel, waiting for the queue to have a place. One per slot, so that a
    /// batch that is taken does not wake the workers of other morsels.
    push_waiter: Option<Arc<Condvar>>,
}

type StreamingExchange = OrderedExchange<MorselSlot>;

struct PendingStreaming {
    source: PipelineSource,
    ops: Vec<WorkerOp>,
    plan: MorselPlan,
}

/// What every worker of the scan shares.
struct WorkerContext {
    ops: Vec<WorkerOp>,
    memory: MemoryTracker,
    max_batches_per_morsel: usize,
}

/// Dynamic work-stealing morsel pipeline emitting batches in exact morsel order.
pub(crate) struct MorselStreamingStream {
    exchange: Arc<StreamingExchange>,
    threads: RefCell<ScanThreads>,
    pending: RefCell<Option<PendingStreaming>>,
    memory: MemoryTracker,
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
        let exchange = Arc::new(StreamingExchange::new(
            MorselWindow::new(total_morsels, window),
            memory.probe(),
        ));
        let pending = (workers > 0 && total_morsels > 0).then_some(PendingStreaming {
            source,
            ops,
            plan: MorselPlan {
                workers,
                total: total_morsels,
                bytes: morsel_bytes,
                split,
            },
        });
        Self {
            exchange,
            threads: RefCell::default(),
            pending: RefCell::new(pending),
            memory,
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
        let Some(PendingStreaming { source, ops, plan }) = self.pending.borrow_mut().take() else {
            return Ok(());
        };
        let context = Arc::new(WorkerContext {
            ops,
            memory: self.memory.clone(),
            max_batches_per_morsel: match self.memory.limit() {
                Some(_) => BUDGETED_BATCHES_PER_MORSEL,
                None => UNBUDGETED_BATCHES_PER_MORSEL,
            },
        });
        let mut threads = self.threads.borrow_mut();
        // Only the workers keep the feed.
        let feed = threads.start_feed(source, plan, &self.exchange, &self.memory)?;
        for worker_idx in 0..plan.workers {
            let (exchange, feed, context) = (self.exchange.clone(), feed.clone(), context.clone());
            let guard = exchange.enter();
            let handle = std::thread::Builder::new()
                .name(format!("logq-scan-{worker_idx}"))
                .spawn(move || {
                    Self::worker_loop(&guard.on_its_thread(), &feed, &context);
                })
                .map_err(|error| StreamError::General(format!("could not start parallel pipeline worker: {error}")))?;
            threads.workers.push(handle);
        }
        Ok(())
    }

    fn worker_loop(worker: &Worker<'_, MorselSlot>, feed: &MorselFeed, context: &WorkerContext) {
        let exchange = worker.exchange();
        while let Some((morsel, claimed)) = feed.next(worker) {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                Self::scan_morsel(exchange, morsel, claimed, context)
            }))
            .unwrap_or_else(|_| Err(StreamError::General("parallel pipeline worker panicked".into())));
            Self::finish_morsel(exchange, feed, morsel, result);
        }
    }

    fn scan_morsel(
        exchange: &StreamingExchange,
        morsel: usize,
        claimed: ClaimedMorsel,
        context: &WorkerContext,
    ) -> StreamResult<()> {
        let compact_divisor = if context.memory.limit().is_some() { 4 } else { 16 };
        let _lane = context.memory.probe().enter(Lane::Morsel(morsel));
        let leaf = claimed.open(morsel, exchange.cancelled())?;
        let mut stream = wrap_chain_for_morsel(leaf, &context.ops, morsel);
        while !exchange.is_cancelled() {
            let Some(batch) = stream.next_batch()? else {
                break;
            };
            if !batch.selection.any_active(batch.len) {
                continue;
            }
            let batch = batch.compact_if_sparse(compact_divisor);
            let mut reservation = MemoryReservation::new(context.memory.clone());
            if reservation.is_enabled() {
                let bytes = estimate_batch(&batch);
                if !Self::reserve(exchange, morsel, bytes, &context.memory, &mut reservation)? {
                    break;
                }
            }
            if !Self::push_batch(exchange, morsel, batch, reservation, context) {
                break;
            }
        }
        stream.close();
        Ok(())
    }

    /// Reserve `bytes` for a batch of `morsel`, waiting for room while others can give it back
    /// ([`Turn`]). Returns `Ok(false)` if the batch is no longer wanted.
    fn reserve(
        exchange: &StreamingExchange,
        morsel: usize,
        bytes: usize,
        memory: &MemoryTracker,
        reservation: &mut MemoryReservation,
    ) -> StreamResult<bool> {
        let Some(budget) = memory.limit() else {
            return Ok(true);
        };
        let mut slots = exchange.lock();
        loop {
            let is_due = slots.window.is_due(morsel);
            let Some(slot) = slots.wanted(morsel) else {
                return Ok(false);
            };
            let turn = match is_due {
                false => Turn::ReadAhead,
                true if slot.batches.is_empty() => Turn::Next,
                true => Turn::Queued,
            };
            let headroom = turn.headroom(budget);
            if headroom == 0 || memory.available().unwrap_or(0) >= bytes.saturating_add(headroom) {
                match reservation.add(bytes) {
                    Err(StreamError::MemoryBudgetExceeded) => match turn.when_refused(budget) {
                        Refused::Wait => {}
                        Refused::PassUncharged => {
                            memory.probe().passed_uncharged();
                            return Ok(true);
                        }
                        Refused::Fail => return Err(StreamError::MemoryBudgetExceeded),
                    },
                    reserved => return reserved.map(|()| true),
                }
            }
            slots = exchange.wait_for_room(slots);
        }
    }

    fn push_batch(
        exchange: &StreamingExchange,
        morsel: usize,
        batch: ColumnBatch,
        reservation: MemoryReservation,
        context: &WorkerContext,
    ) -> bool {
        let mut slots = exchange.lock();
        loop {
            let Some(slot) = slots.wanted(morsel) else {
                return false;
            };
            if slot.batches.len() < context.max_batches_per_morsel {
                exchange.update(slots, morsel, |slot| slot.batches.push_back((batch, reservation)));
                return true;
            }
            let place = slot.push_waiter.get_or_insert_default().clone();
            let _waits = context.memory.probe().wait(Wait::Queue);
            slots = wait(&place, slots);
        }
    }

    fn finish_morsel(exchange: &StreamingExchange, feed: &MorselFeed, morsel: usize, result: StreamResult<()>) {
        let mut slots = exchange.lock();
        // Batches of morsels after the failed one, dropped without the lock.
        let mut useless = VecDeque::new();
        if result.is_err() && feed.fail(exchange, &mut slots, morsel) {
            for later in slots.after(morsel) {
                useless.append(&mut later.batches);
                if let Some(place) = later.push_waiter.take() {
                    place.notify_all();
                }
            }
        }
        exchange.finish(slots, morsel, |slot| {
            slot.error = result.err();
            slot.done = true;
        });
    }

    fn stop(&self) {
        self.pending.borrow_mut().take();
        self.local_batches.borrow_mut().clear();
        for slot in self.exchange.cancel() {
            if let Some(place) = slot.push_waiter {
                place.notify_all();
            }
        }
        self.threads.borrow_mut().stop();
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
            self.exchange.wake_for_room();
            return Ok(Some(batch));
        }
        if let Err(error) = self.start_workers() {
            self.stop();
            return Err(error);
        }

        let event = {
            let mut slots = self.exchange.lock();
            loop {
                if slots.window.is_complete() {
                    break ConsumerEvent::Eof;
                }
                let is_abandoned = slots.is_abandoned();
                if let Some(slot) = slots.due() {
                    if let Some((batch, reservation)) = slot.batches.pop_front() {
                        if self.drain_slots {
                            self.local_batches.borrow_mut().extend(slot.batches.drain(..));
                        }
                        if let Some(place) = slot.push_waiter.take() {
                            place.notify_one();
                        }
                        let is_finished = slot.done && slot.error.is_none() && slot.batches.is_empty();
                        if self.drain_slots && is_finished {
                            self.exchange.advance(&mut slots);
                        }
                        break ConsumerEvent::Batch(batch, reservation);
                    }
                    if slot.done {
                        let error = self.exchange.advance(&mut slots).and_then(|slot| slot.error);
                        if let Some(error) = error {
                            break ConsumerEvent::Error(error);
                        }
                        continue;
                    }
                }
                if is_abandoned {
                    break ConsumerEvent::Error(StreamError::General(
                        "parallel pipeline workers exited before completing all morsels".into(),
                    ));
                }
                slots = self.exchange.wait_for_due(slots);
            }
        };

        match event {
            ConsumerEvent::Batch(batch, reservation) => {
                drop(reservation);
                self.exchange.wake_for_room();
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
    use crate::execution::probe::QueryProbe;
    use crate::execution::spill::MIN_HASH_SPILL_BUDGET;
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
            use crate::execution::pipeline::chunked::{ChunkCharge, ChunkFeed, ChunkFormat, StreamChunk};
            use std::sync::mpsc;
            use std::time::{Duration, Instant};

            const CHUNKS: usize = 9;
            let chunks = (0..CHUNKS).map(|id| StreamChunk {
                data: format!("{{\"id\":{id}}}\n").into_bytes(),
                charge: ChunkCharge::new(&MemoryTracker::default(), &Arc::default()),
                terminal_read_error: None,
                csv_headers: None,
                source_label: "stdin".into(),
                start_line: id + 1,
            });
            let format = ChunkFormat::Json {
                projection: JsonProjection::from_roots(vec!["id".into()]),
                error_tracker: crate::execution::datasource::ErrorTracker::default(),
            };
            let feed = MorselFeed::Chunks(ChunkFeed::of_chunks(format, chunks.collect()));
            // Three morsels may be ahead of the consumer.
            let window = 3;
            let exchange = Arc::new(StreamingExchange::new(
                MorselWindow::new(usize::MAX, window),
                &QueryProbe::default(),
            ));
            let (claimed, admitted) = mpsc::channel();
            let workers: Vec<_> = (0..CHUNKS)
                .map(|_| {
                    let (exchange, feed, claimed) = (exchange.clone(), feed.clone(), claimed.clone());
                    std::thread::spawn(move || {
                        let worker = exchange.enter();
                        let next = feed.next(&worker.on_its_thread());
                        let (morsel, _) = next.expect("a chunk is queued for every worker");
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
            while started.elapsed() < Duration::from_millis(50) || exchange.lock().waiting() == 0 {
                assert!(started.elapsed() < PATIENCE / 4, "no worker waits for the window");
                std::thread::yield_now();
            }
            assert_eq!(exchange.lock().waiting(), 1);

            // The consumer takes one morsel at a time, and each wake-up lets the next chunk in.
            for expected in window..CHUNKS {
                exchange.advance(&mut exchange.lock());
                assert_eq!(next(), expected);
            }
            for worker in workers {
                worker.join().unwrap();
            }
        });
    }
}
