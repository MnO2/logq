//! Parallel `ORDER BY … LIMIT k` sink ([`MorselTopNStream`]): one bounded heap per scan worker,
//! kept across every morsel the worker claims, merged once at the end.
//!
//! A worker offers each batch its operator chain produces to its own [`ColumnTopN`], which
//! compares typed sort keys in place and copies out only the rows that beat its worst row.
//! Every row carries its `(morsel, row)` position, so a heap may take any morsels — the
//! record-aligned chunks of a stream source (plain CSV/TSV, `.gz`, `.zst`, stdin) arrive in
//! whatever order the workers win them — and the consumer merges the workers' candidates by
//! `(keys, position)` into the first `k` rows of the sequential stable sort
//! (`topN_worker_heaps` in `lean/Logq/Sort.lean`). A fresh heap per chunk would admit each
//! chunk's first `k` rows before it could reject any.
//!
//! The whole input is read. When morsels fail, the error is the one of the first failing
//! morsel in input order: workers stop claiming morsels after it and abandon later ones, but
//! every earlier morsel is read to its end, so an earlier failure is never hidden.

use crate::execution::batch::{BatchSchema, BatchStream, ColumnBatch};
use crate::execution::batch_orderby::mixed_batches;
use crate::execution::columnar_sort::SortKey;
use crate::execution::columnar_top_n::{ColumnTopN, HeldRow, held_rows_to_columns};
use crate::execution::memory::{MemoryReservation, MemoryTracker, estimate_batch};
use crate::execution::pipeline::chunked::{
    ChunkReceiver, ChunkedStreamSource, chunk_params, max_chunk_bytes, spawn_chunked_feeder,
};
use crate::execution::pipeline::operators::{WorkerOp, chain_schema_and_scopes, wrap_chain};
use crate::execution::pipeline::source::{MorselSplit, PipelineSource};
use crate::execution::types::{Ordering, StreamError, StreamResult};
use crate::syntax::ast::{PathExpr, PathSegment};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

/// Where workers get their morsels.
#[derive(Clone)]
enum TopNFeeder {
    /// Morsels `0..total` of a file source, claimed in increasing order.
    Fixed {
        source: PipelineSource,
        total_morsels: usize,
        morsel_bytes: usize,
        next: Arc<AtomicUsize>,
    },
    /// Chunks of a stream source, received in increasing order from its framer.
    Chunked {
        source: ChunkedStreamSource,
        rx: ChunkReceiver,
    },
}

impl TopNFeeder {
    fn next_morsel(&self, cancelled: &Arc<AtomicBool>) -> Option<(usize, StreamResult<Box<dyn BatchStream>>)> {
        if cancelled.load(AtomicOrdering::Relaxed) {
            return None;
        }
        match self {
            TopNFeeder::Fixed {
                source,
                total_morsels,
                morsel_bytes,
                next,
            } => {
                let morsel = next.fetch_add(1, AtomicOrdering::Relaxed);
                if morsel >= *total_morsels {
                    return None;
                }
                let leaf = source.open_morsel(
                    morsel,
                    *total_morsels,
                    *morsel_bytes,
                    MorselSplit::WorkerRanges,
                    cancelled.clone(),
                );
                Some((morsel, Ok(leaf)))
            }
            TopNFeeder::Chunked { source, rx } => {
                let received = rx.lock().unwrap_or_else(|e| e.into_inner()).recv();
                let (morsel, chunk) = received.ok()?;
                Some((
                    morsel,
                    chunk.map(|chunk| source.format.open_chunk(chunk, cancelled.clone())),
                ))
            }
        }
    }
}

/// The first failing morsel and its error.
struct FirstError {
    /// Morsels from this one on need not be read; `usize::MAX` while nothing failed.
    cutoff: AtomicUsize,
    error: Mutex<Option<(usize, StreamError)>>,
}

impl FirstError {
    fn record(&self, morsel: usize, error: StreamError) {
        let mut first = self.error.lock().unwrap_or_else(|e| e.into_inner());
        if first.as_ref().is_none_or(|(earlier, _)| morsel < *earlier) {
            *first = Some((morsel, error));
            self.cutoff.fetch_min(morsel, AtomicOrdering::Relaxed);
        }
    }

    fn reaches(&self, morsel: usize) -> bool {
        morsel >= self.cutoff.load(AtomicOrdering::Relaxed)
    }
}

/// The settings every worker shares.
struct WorkerPlan {
    ops: Vec<WorkerOp>,
    keys: Vec<SortKey>,
    limit: usize,
    memory: MemoryTracker,
    cancelled: Arc<AtomicBool>,
    first_error: FirstError,
}

/// One worker: claim morsels until there are none (or they come after a failed one), offering
/// every batch to one heap. Returns the heap's candidates, best first, with their reservation.
fn run_worker(plan: &WorkerPlan, feeder: &TopNFeeder) -> (Vec<HeldRow>, MemoryReservation) {
    let mut heap = ColumnTopN::new(plan.limit, plan.keys.clone());
    let mut reservation = MemoryReservation::new(plan.memory.clone());
    while let Some((morsel, leaf)) = feeder.next_morsel(&plan.cancelled) {
        if plan.first_error.reaches(morsel) {
            break;
        }
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut stream = wrap_chain(leaf?, &plan.ops);
            let mut first_row = 0u64;
            while !plan.first_error.reaches(morsel) && !plan.cancelled.load(AtomicOrdering::Relaxed) {
                let Some(mut batch) = stream.next_batch()? else {
                    break;
                };
                let mut input = MemoryReservation::new(plan.memory.clone());
                if input.is_enabled() {
                    input.add(estimate_batch(&batch))?;
                }
                heap.push_batch(morsel as u64, first_row, &mut batch, &mut reservation)?;
                first_row += batch.len as u64;
            }
            stream.close();
            Ok(())
        }))
        .unwrap_or_else(|_| Err(StreamError::General("parallel top-N worker panicked".into())));
        if let Err(error) = result {
            plan.first_error.record(morsel, error);
        }
    }
    (heap.finish(), reservation)
}

/// Parallel `ORDER BY … LIMIT k` over a pipeline source: per-worker heaps across morsels and
/// one merge by `(keys, position)`. Emits the sorted top `k` rows.
pub(crate) struct MorselTopNStream {
    source: Option<PipelineSource>,
    ops: Vec<WorkerOp>,
    keys: Vec<SortKey>,
    limit: usize,
    threads: usize,
    memory: MemoryTracker,
    schema: BatchSchema,
    output: VecDeque<ColumnBatch>,
    output_memory: MemoryReservation,
    consumed: bool,
    /// What the stream was built with, for `explain --analyze` (the source is consumed).
    plan: String,
}

impl MorselTopNStream {
    /// Whether every sort key is a single name, an output column or none. Nested paths are
    /// evaluated on rows (`BatchOrderByOperator`).
    pub(crate) fn supports_keys(sort_columns: &[PathExpr]) -> bool {
        sort_columns
            .iter()
            .all(|path| matches!(path.path_segments.as_slice(), [PathSegment::AttrName(_)]))
    }

    /// `sort_columns` must pass [`Self::supports_keys`].
    pub(crate) fn new(
        source: PipelineSource,
        ops: Vec<WorkerOp>,
        sort_columns: &[PathExpr],
        orderings: &[Ordering],
        limit: usize,
        threads: usize,
        memory: MemoryTracker,
    ) -> Self {
        let (schema, _) = chain_schema_and_scopes(&source, &ops);
        let keys = sort_columns
            .iter()
            .enumerate()
            .map(|(index, path)| SortKey {
                column: match path.path_segments.as_slice() {
                    [PathSegment::AttrName(name)] => schema.names.iter().rposition(|column| column == name),
                    _ => None,
                },
                ordering: orderings.get(index).copied().unwrap_or(Ordering::Asc),
            })
            .collect();
        let (workers, _, _) = source.plan_morsels(threads, MorselSplit::WorkerRanges);
        let plan = format!(
            "MorselTopNStream [source {}, {workers} workers, stages [{}], top-N {limit}]",
            source.kind(),
            ops.iter().map(WorkerOp::name).collect::<Vec<_>>().join(", "),
        );
        Self {
            source: Some(source),
            ops,
            keys,
            limit,
            threads,
            memory,
            schema,
            output: VecDeque::new(),
            output_memory: MemoryReservation::default(),
            consumed: false,
            plan,
        }
    }

    fn consume(&mut self) -> StreamResult<Vec<HeldRow>> {
        let source = self.source.take().expect("top-N source consumed once");
        let (workers, total_morsels, morsel_bytes) = source.plan_morsels(self.threads, MorselSplit::WorkerRanges);
        if workers == 0 || total_morsels == 0 || self.limit == 0 {
            return Ok(Vec::new());
        }
        let plan = Arc::new(WorkerPlan {
            ops: std::mem::take(&mut self.ops),
            keys: self.keys.clone(),
            limit: self.limit,
            memory: self.memory.clone(),
            cancelled: Arc::new(AtomicBool::new(false)),
            first_error: FirstError {
                cutoff: AtomicUsize::new(usize::MAX),
                error: Mutex::new(None),
            },
        });
        let mut framer: Option<JoinHandle<()>> = None;
        let feeder = match source {
            PipelineSource::ChunkedStream(chunked) => {
                let (chunk_bytes, capacity) = chunk_params(morsel_bytes, workers, &self.memory);
                let (rx, handle) = spawn_chunked_feeder(
                    chunked.clone(),
                    chunk_bytes,
                    max_chunk_bytes(chunk_bytes, &self.memory),
                    capacity,
                    self.memory.clone(),
                    plan.cancelled.clone(),
                    Box::new(|_| {}),
                )?;
                framer = Some(handle);
                TopNFeeder::Chunked { source: chunked, rx }
            }
            source => TopNFeeder::Fixed {
                source,
                total_morsels,
                morsel_bytes,
                next: Arc::new(AtomicUsize::new(0)),
            },
        };

        let mut handles = Vec::with_capacity(workers);
        let mut spawn_error = None;
        for worker in 0..workers {
            let (worker_plan, worker_feeder) = (plan.clone(), feeder.clone());
            match std::thread::Builder::new()
                .name(format!("logq-scan-{worker}"))
                .spawn(move || run_worker(&worker_plan, &worker_feeder))
            {
                Ok(handle) => handles.push(handle),
                Err(error) => {
                    spawn_error = Some(StreamError::General(format!(
                        "could not start parallel top-N worker: {error}"
                    )));
                    plan.cancelled.store(true, AtomicOrdering::Relaxed);
                    break;
                }
            }
        }
        // Only the workers hold the chunk receiver now: when they are done, the framer's next
        // send fails and it stops.
        drop(feeder);
        let mut parts = Vec::with_capacity(handles.len());
        let mut reservations = Vec::with_capacity(handles.len());
        let mut panicked = false;
        for handle in handles {
            match handle.join() {
                Ok((rows, reservation)) => {
                    parts.push(rows);
                    reservations.push(reservation);
                }
                Err(_) => panicked = true,
            }
        }
        plan.cancelled.store(true, AtomicOrdering::Relaxed);
        if let Some(handle) = framer {
            let _ = handle.join();
        }
        if let Some(error) = spawn_error {
            return Err(error);
        }
        let first_error = plan.first_error.error.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some((_, error)) = first_error {
            return Err(error);
        }
        if panicked {
            return Err(StreamError::General("parallel top-N worker panicked".into()));
        }
        let rows = ColumnTopN::merge(self.limit, &self.keys, parts);
        drop(reservations);
        Ok(rows)
    }
}

impl BatchStream for MorselTopNStream {
    fn describe(&self) -> String {
        self.plan.clone()
    }

    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        if !self.consumed {
            self.consumed = true;
            let rows = self.consume()?;
            let total_rows = rows.len();
            let batches = mixed_batches(
                held_rows_to_columns(rows, &self.schema.names),
                total_rows,
                &self.schema.names,
            );
            if self.memory.limit().is_some() {
                // The result stays charged until the stream is dropped, as the sequential
                // operator's does.
                self.output_memory = MemoryReservation::new(self.memory.clone());
                self.output_memory.add(batches.iter().map(estimate_batch).sum())?;
            }
            self.output = batches.into();
        }
        Ok(self.output.pop_front())
    }

    fn schema(&self) -> &BatchSchema {
        &self.schema
    }

    fn close(&self) {}
}
