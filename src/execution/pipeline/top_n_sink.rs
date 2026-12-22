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

use crate::execution::batch::{BATCH_SIZE, BatchSchema, BatchStream, ColumnBatch};
use crate::execution::columnar_sort::SortKey;
use crate::execution::columnar_top_n::{ColumnTopN, HeldRow, held_bytes, held_rows_to_batch, next_held_batch};
use crate::execution::memory::{MemoryReservation, MemoryTracker, estimate_batch};
use crate::execution::pipeline::feed::{MorselFeed, MorselPlan, ScanThreads};
use crate::execution::pipeline::operators::{
    WorkerOp, build_full_join_post_eof_stream, chain_schema_and_scopes, wrap_chain_for_morsel,
};
use crate::execution::pipeline::progress::{MorselWindow, OrderedExchange, Refused, Turn, Worker};
use crate::execution::pipeline::source::{MorselSplit, PipelineSource};
use crate::execution::probe::Lane;
use crate::execution::sort_spill::{RunMerge, SpillHook, SpillRow, SpilledRuns};
use crate::execution::spill::MIN_HASH_SPILL_BUDGET;
use crate::execution::types::{Ordering, StreamError, StreamResult};
use crate::syntax::ast::{PathExpr, PathSegment};
use std::sync::Arc;

/// The errors of the morsels that failed. No output is handed on in order, so the window has no
/// bound and the consumer takes nothing before the end.
type TopNExchange = OrderedExchange<Option<StreamError>>;

/// The settings every worker shares.
struct WorkerPlan {
    ops: Vec<WorkerOp>,
    keys: Vec<SortKey>,
    limit: usize,
    workers: usize,
    memory: MemoryTracker,
    exchange: Arc<TopNExchange>,
}

fn spill_worker_heap(
    heap: &mut ColumnTopN,
    worker_runs: &mut Option<SpilledRuns>,
    reservation: &mut MemoryReservation,
) -> StreamResult<()> {
    let rows = heap.drain_sorted();
    if !rows.is_empty() {
        let runs = match worker_runs {
            Some(runs) => runs,
            None => worker_runs.insert(SpilledRuns::create(reservation.tracker_ref(), SpillHook::from_env())?),
        };
        let mut writer = runs.begin_run()?;
        for row in rows {
            row.encode(writer.row());
            writer.end_row()?;
        }
        writer.finish()?;
    }
    reservation.resize(0)
}

/// Reserve transient input-batch bytes cooperatively when multiple workers share a tight
/// `--max-memory` budget, spilling this worker's own heap first and yielding briefly while
/// sibling workers finish their current batches.
fn reserve_worker_batch(
    input: &mut MemoryReservation,
    batch_bytes: usize,
    heap: &mut ColumnTopN,
    worker_runs: &mut Option<SpilledRuns>,
    heap_res: &mut MemoryReservation,
    plan: &WorkerPlan,
) -> StreamResult<()> {
    if !input.is_enabled() {
        return Ok(());
    }
    if input.add(batch_bytes).is_ok() {
        return Ok(());
    }
    let Some(budget) = plan.memory.limit() else {
        return Ok(());
    };
    // The worker reads the batch itself, so no reader gives room back while it waits: the batch
    // is next. Each worker can have one such batch.
    if Turn::Next.when_refused(budget) == Refused::Fail {
        return Err(StreamError::MemoryBudgetExceeded);
    }
    if !heap.is_empty() && heap_res.bytes() > 0 {
        spill_worker_heap(heap, worker_runs, heap_res)?;
        if input.add(batch_bytes).is_ok() {
            return Ok(());
        }
    }
    // A single incoming batch (or concurrent sibling batches) can momentarily exceed a tight
    // `--max-memory` budget; yield briefly without sleeping so sibling workers can release their
    // transient batch, then process row-by-row with bounded heap spilling instead of stalling.
    let target_bytes = batch_bytes.min(budget);
    for _ in 0..4 {
        if plan.exchange.is_cancelled() || input.add(target_bytes).is_ok() {
            return Ok(());
        }
        std::thread::yield_now();
    }
    plan.memory.probe().passed_uncharged();
    Ok(())
}

/// One worker: claim morsels until there are none (or they come after a failed one), offering
/// every batch to one heap and spilling sorted candidate runs to disk if the worker's share of
/// `--max-memory` fills.
fn run_worker(
    plan: &WorkerPlan,
    feed: &MorselFeed,
    worker: &Worker<'_, Option<StreamError>>,
) -> (Vec<HeldRow>, Option<SpilledRuns>, MemoryReservation) {
    let mut heap = ColumnTopN::new(plan.limit, plan.keys.clone());
    let mut reservation = MemoryReservation::new(plan.memory.clone());
    let mut worker_runs: Option<SpilledRuns> = None;
    let can_spill = plan.memory.limit().is_some_and(|b| b >= MIN_HASH_SPILL_BUDGET);
    let soft_cap = can_spill
        .then(|| {
            plan.memory
                .limit()
                .map(|b| (b / (plan.workers.saturating_mul(2).max(2))).max(64 * 1024))
        })
        .flatten();
    let exchange = &plan.exchange;
    let is_wanted = |morsel: usize| exchange.lock().window.wants(morsel);
    while let Some((morsel, claimed)) = feed.next(worker) {
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _lane = plan.memory.probe().enter(Lane::Morsel(morsel));
            let leaf = claimed.open(morsel, exchange.cancelled())?;
            let mut stream = wrap_chain_for_morsel(leaf, &plan.ops, morsel);
            let mut first_row = 0u64;
            while is_wanted(morsel) {
                let Some(mut batch) = stream.next_batch()? else {
                    break;
                };
                let mut input = MemoryReservation::new(plan.memory.clone());
                if input.is_enabled() {
                    let batch_bytes = estimate_batch(&batch);
                    reserve_worker_batch(
                        &mut input,
                        batch_bytes,
                        &mut heap,
                        &mut worker_runs,
                        &mut reservation,
                        plan,
                    )?;
                }
                let mut start_row = 0usize;
                while start_row < batch.len {
                    match heap.push_batch_from_or_spill_at(
                        morsel as u64,
                        first_row,
                        &mut batch,
                        start_row,
                        &mut reservation,
                        can_spill,
                        soft_cap,
                    )? {
                        None => break,
                        Some(next_row) => {
                            spill_worker_heap(&mut heap, &mut worker_runs, &mut reservation)?;
                            start_row = next_row;
                        }
                    }
                }
                first_row += batch.len as u64;
            }
            stream.close();
            Ok(())
        }))
        .unwrap_or_else(|_| Err(StreamError::General("parallel top-N worker panicked".into())));
        if let Err(error) = result {
            let mut slots = exchange.lock();
            feed.fail(exchange, &mut slots, morsel);
            exchange.finish(slots, morsel, |slot| *slot = Some(error));
        }
    }
    (heap.finish(), worker_runs, reservation)
}

enum TopNConsumed {
    /// The sorted rows, with their charge.
    InMemory(Vec<HeldRow>, MemoryReservation),
    Spilled(RunMerge<HeldRow>),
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
    /// The sorted rows still to emit. All of them stay charged until the stream is dropped, as
    /// the sequential operator's do.
    rows: std::vec::IntoIter<HeldRow>,
    rows_memory: MemoryReservation,
    merged: Option<(RunMerge<HeldRow>, usize)>,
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
            rows: Vec::new().into_iter(),
            rows_memory: MemoryReservation::default(),
            merged: None,
            consumed: false,
            plan,
        }
    }

    fn consume_post_eof_top_n(
        &self,
        mut stream: Box<dyn BatchStream>,
    ) -> StreamResult<(Vec<HeldRow>, Option<SpilledRuns>, MemoryReservation)> {
        let mut heap = ColumnTopN::new(self.limit, self.keys.clone());
        let mut reservation = MemoryReservation::new(self.memory.clone());
        let mut runs: Option<SpilledRuns> = None;
        let can_spill = self.memory.limit().is_some_and(|b| b >= MIN_HASH_SPILL_BUDGET);
        let soft_cap = can_spill
            .then(|| self.memory.limit().map(|b| (b / 2).max(64 * 1024)))
            .flatten();
        let mut first_row = 0u64;
        while let Some(mut batch) = stream.next_batch()? {
            let mut start_row = 0usize;
            while start_row < batch.len {
                match heap.push_batch_from_or_spill_at(
                    u64::MAX,
                    first_row,
                    &mut batch,
                    start_row,
                    &mut reservation,
                    can_spill,
                    soft_cap,
                )? {
                    None => break,
                    Some(next_row) => {
                        spill_worker_heap(&mut heap, &mut runs, &mut reservation)?;
                        start_row = next_row;
                    }
                }
            }
            first_row += batch.len as u64;
        }
        stream.close();
        Ok((heap.finish(), runs, reservation))
    }

    fn consume(&mut self) -> StreamResult<TopNConsumed> {
        let source = self.source.take().expect("top-N source consumed once");
        let leaf_schema = source.schema();
        let leaf_scopes = source.scopes();
        let no_rows = || TopNConsumed::InMemory(Vec::new(), MemoryReservation::default());
        if self.limit == 0 {
            return Ok(no_rows());
        }
        let (workers, total_morsels, morsel_bytes) = source.plan_morsels(self.threads, MorselSplit::WorkerRanges);
        if workers == 0 || total_morsels == 0 {
            if let Some(post_stream) = build_full_join_post_eof_stream(&self.ops, &leaf_schema, &leaf_scopes) {
                let (rows, spilled, reservation) = self.consume_post_eof_top_n(post_stream)?;
                if let Some(runs) = spilled {
                    let mut combined = runs;
                    if !rows.is_empty() {
                        let mut writer = combined.begin_run()?;
                        for row in rows {
                            row.encode(writer.row());
                            writer.end_row()?;
                        }
                        writer.finish()?;
                    }
                    drop(reservation);
                    let keys = self.keys.clone();
                    let merge = combined.into_merge(
                        &self.memory,
                        Box::new(move |left: &HeldRow, right: &HeldRow| ColumnTopN::compare_rows(&keys, left, right)),
                    )?;
                    return Ok(TopNConsumed::Spilled(merge));
                }
                return Ok(TopNConsumed::InMemory(rows, reservation));
            }
            return Ok(no_rows());
        }
        let exchange = Arc::new(TopNExchange::new(
            MorselWindow::new(total_morsels, usize::MAX),
            self.memory.probe(),
        ));
        let plan = Arc::new(WorkerPlan {
            ops: std::mem::take(&mut self.ops),
            keys: self.keys.clone(),
            limit: self.limit,
            workers,
            memory: self.memory.clone(),
            exchange: exchange.clone(),
        });
        let morsels = MorselPlan {
            workers,
            total: total_morsels,
            bytes: morsel_bytes,
            split: MorselSplit::WorkerRanges,
        };
        let mut threads = ScanThreads::default();
        let feed = threads.start_feed(source, morsels, &exchange, &self.memory)?;
        let mut handles = Vec::with_capacity(workers);
        let mut failure = None;
        for worker in 0..workers {
            let (worker_plan, worker_feed) = (plan.clone(), feed.clone());
            let guard = exchange.enter();
            match std::thread::Builder::new()
                .name(format!("logq-scan-{worker}"))
                .spawn(move || run_worker(&worker_plan, &worker_feed, &guard.on_its_thread()))
            {
                Ok(handle) => handles.push(handle),
                Err(error) => {
                    failure = Some(StreamError::General(format!(
                        "could not start parallel top-N worker: {error}"
                    )));
                    exchange.cancel();
                    feed.end_input();
                    break;
                }
            }
        }
        // Only the workers have the feed now: when they are done, the framer's next send fails and
        // it stops.
        drop(feed);
        let mut parts = Vec::with_capacity(handles.len());
        let mut worker_spills = Vec::new();
        let mut reservations = Vec::with_capacity(handles.len());
        for handle in handles {
            match handle.join() {
                Ok((rows, spilled, reservation)) => {
                    parts.push(rows);
                    if let Some(runs) = spilled {
                        worker_spills.push(runs);
                    }
                    reservations.push(reservation);
                }
                Err(_) => {
                    failure.get_or_insert_with(|| StreamError::General("parallel top-N worker panicked".into()));
                }
            }
        }
        threads.stop();
        // Every morsel before the first one that failed was read to its end.
        let first_error = exchange.cancel().into_iter().flatten().next();
        if let Some(error) = first_error.or(failure) {
            return Err(error);
        }
        if let Some(post_stream) = build_full_join_post_eof_stream(&plan.ops, &leaf_schema, &leaf_scopes) {
            let (rows, spilled, reservation) = self.consume_post_eof_top_n(post_stream)?;
            parts.push(rows);
            if let Some(runs) = spilled {
                worker_spills.push(runs);
            }
            reservations.push(reservation);
        }
        let total_reserved: usize = reservations.iter().map(MemoryReservation::bytes).sum();
        let can_spill = self.memory.limit().is_some_and(|b| b >= MIN_HASH_SPILL_BUDGET);
        // Large heaps leave memory for the operators above; the merge then reads them back.
        let need_spill_merge =
            !worker_spills.is_empty() || (can_spill && self.memory.limit().is_some_and(|b| total_reserved > b / 4));
        if !need_spill_merge {
            let rows = ColumnTopN::merge(self.limit, &self.keys, parts);
            // The rows kept are among those the workers charged, so this charge only shrinks.
            let mut charge = MemoryReservation::new(self.memory.clone());
            reservations.into_iter().for_each(|held| charge.absorb(held));
            charge.resize(held_bytes(&rows).min(total_reserved))?;
            return Ok(TopNConsumed::InMemory(rows, charge));
        }

        let mut combined = SpilledRuns::create(&self.memory, SpillHook::from_env())?;
        for runs in worker_spills {
            for seg in runs.into_segments() {
                combined.push_segment(seg);
            }
        }
        for part in parts {
            if !part.is_empty() {
                let mut writer = combined.begin_run()?;
                for row in part {
                    row.encode(writer.row());
                    writer.end_row()?;
                }
                writer.finish()?;
            }
        }
        drop(reservations);
        let keys = self.keys.clone();
        let merge = combined.into_merge(
            &self.memory,
            Box::new(move |left: &HeldRow, right: &HeldRow| ColumnTopN::compare_rows(&keys, left, right)),
        )?;
        Ok(TopNConsumed::Spilled(merge))
    }
}

impl BatchStream for MorselTopNStream {
    fn describe(&self) -> String {
        self.plan.clone()
    }

    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        if !self.consumed {
            self.consumed = true;
            match self.consume()? {
                TopNConsumed::InMemory(rows, charge) => {
                    self.rows = rows.into_iter();
                    self.rows_memory = charge;
                }
                TopNConsumed::Spilled(merge) => {
                    self.merged = Some((merge, self.limit));
                }
            }
        }
        if let Some((merge, remaining)) = &mut self.merged {
            if *remaining == 0 {
                self.merged = None;
                return Ok(None);
            }
            let max_rows = BATCH_SIZE.min(*remaining);
            let max_batch_bytes = crate::execution::spill::spill_output_batch_bytes(self.memory.limit());
            let mut rows = Vec::new();
            let mut batch_bytes = 0usize;
            while rows.len() < max_rows && (rows.is_empty() || batch_bytes < max_batch_bytes) {
                let Some(row) = merge.next()? else { break };
                batch_bytes = batch_bytes.saturating_add(
                    std::mem::size_of::<HeldRow>()
                        .saturating_add(crate::execution::memory::estimate_values(&row.values)),
                );
                rows.push(row);
            }
            if rows.is_empty() {
                self.merged = None;
                return Ok(None);
            }
            *remaining -= rows.len();
            return Ok(Some(held_rows_to_batch(rows, &self.schema.names)));
        }
        Ok(next_held_batch(&mut self.rows, &self.schema.names))
    }

    fn schema(&self) -> &BatchSchema {
        &self.schema
    }

    fn close(&self) {}
}
