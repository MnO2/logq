//! Batch ORDER BY. Without LIMIT it retains the input batches as columns, sorts normalized key
//! entries in parallel and gathers sorted batches on demand (`columnar_sort`); when the retained
//! rows outgrow `--max-memory` it spills sorted runs and merges them (`sort_spill`). With LIMIT
//! it keeps a bounded top-N that compares typed keys in place and copies out only admitted rows
//! (`ColumnTopN`).

use crate::common::types::Value;
use crate::execution::batch::*;
use crate::execution::columnar_sort::{RowStore, SortKey};
use crate::execution::columnar_top_n::{ColumnTopN, HeldRow, next_held_batch};
use crate::execution::json_batch_scan::typed_column;
use crate::execution::memory::{
    MemoryReservation, MemoryTracker, STREAMING_WORKER_BUDGET, budgeted_workers, estimate_batch,
};
use crate::execution::ordered_parallel::OrderedParallel;
use crate::execution::prefix_sort::BoundedTopN;
use crate::execution::sort_spill::{RunMerge, SpillHook, SpillRow, SpilledRuns};
use crate::execution::spill::MIN_HASH_SPILL_BUDGET;
use crate::execution::stream::Record;
use crate::execution::types::{Ordering, StreamError, StreamResult};
#[cfg(test)]
use crate::simd::bitmap::Bitmap;
use crate::simd::selection::SelectionVector;
use crate::syntax::ast::{PathExpr, PathSegment};
use std::sync::Arc;

/// A full sort gathers its output batches on worker threads from this many batches on.
const PARALLEL_GATHER_MIN_BATCHES: usize = 64;

/// The retained rows of a full sort and the order to emit them in.
enum SortedRows {
    /// Batches are gathered on the consumer thread as they are asked for.
    Serial {
        store: RowStore,
        order: Vec<u64>,
        next: usize,
    },
    /// Worker threads gather batches a bounded number ahead of the consumer, in order.
    Parallel {
        batches: OrderedParallel<ColumnBatch>,
        _lookahead: MemoryReservation,
    },
}

/// Batch-native ORDER BY operator. Consumes all batches, then emits sorted batches: the whole
/// input in stable sorted order, or its first `limit` rows.
pub(crate) struct BatchOrderByOperator {
    child: Box<dyn BatchStream>,
    sort_columns: Vec<PathExpr>,
    orderings: Vec<Ordering>,
    schema: BatchSchema,
    consumed: bool,
    /// Output of the bounded top-N on column keys, charged to `memory` until the drop.
    top_rows: std::vec::IntoIter<HeldRow>,
    /// Output of the bounded top-N on nested keys.
    result_batches: Vec<ColumnBatch>,
    emit_idx: usize,
    /// Output of the full sort held in memory.
    sorted: Option<SortedRows>,
    /// Output of the full sort that spilled: the merge of its runs.
    merged: Option<RunMerge<Vec<Value>>>,
    /// Rows already emitted from `merged` (bounds spilled `ORDER BY ... LIMIT k`).
    emitted_merged: usize,
    /// `None` reads the test hook from the environment when a full sort starts.
    spill_hook: Option<SpillHook>,
    limit: Option<usize>,
    threads: usize,
    memory: MemoryReservation,
    #[cfg(test)]
    peak_retained_rows: usize,
}

impl BatchOrderByOperator {
    pub fn new(child: Box<dyn BatchStream>, sort_columns: Vec<PathExpr>, orderings: Vec<Ordering>) -> Self {
        Self::with_limit(child, sort_columns, orderings, None)
    }

    pub fn new_top_n(
        child: Box<dyn BatchStream>,
        sort_columns: Vec<PathExpr>,
        orderings: Vec<Ordering>,
        limit: usize,
    ) -> Self {
        Self::with_limit(child, sort_columns, orderings, Some(limit))
    }

    fn with_limit(
        child: Box<dyn BatchStream>,
        sort_columns: Vec<PathExpr>,
        orderings: Vec<Ordering>,
        limit: Option<usize>,
    ) -> Self {
        let schema = BatchSchema {
            names: child.schema().names.clone(),
            types: child.schema().types.clone(),
        };
        Self {
            child,
            sort_columns,
            orderings,
            schema,
            consumed: false,
            top_rows: Vec::new().into_iter(),
            result_batches: Vec::new(),
            emit_idx: 0,
            sorted: None,
            merged: None,
            emitted_merged: 0,
            spill_hook: None,
            limit,
            threads: 1,
            memory: MemoryReservation::default(),
            #[cfg(test)]
            peak_retained_rows: 0,
        }
    }

    pub(crate) fn with_memory_tracker(mut self, memory: MemoryTracker) -> Self {
        self.memory = MemoryReservation::new(memory);
        self
    }

    /// Threads the full sort may use for key encoding and sorting.
    pub(crate) fn with_threads(mut self, threads: usize) -> Self {
        self.threads = threads.max(1);
        self
    }

    #[cfg(test)]
    fn with_spill_hook(mut self, hook: SpillHook) -> Self {
        self.spill_hook = Some(hook);
        self
    }

    /// The sort keys as output columns. The batch planner admits single-name keys only; a name
    /// that is not an output column is MISSING on every row and ties them all.
    fn sort_keys(&self) -> Vec<SortKey> {
        self.sort_columns
            .iter()
            .enumerate()
            .map(|(index, path)| SortKey {
                column: match path.path_segments.as_slice() {
                    [PathSegment::AttrName(name)] => crate::execution::batch::resolve_bare_column_index(
                        &self.schema.names,
                        self.child.scopes(),
                        name,
                    ),
                    _ => None,
                },
                ordering: self.orderings.get(index).copied().unwrap_or(Ordering::Asc),
            })
            .collect()
    }

    /// Adopt column names from the first non-empty batch when the child stream had an empty
    /// static schema (for example `UNION` whose left branch was `LIMIT 0`).
    fn adopt_schema(&mut self, batch: &ColumnBatch) {
        self.schema = BatchSchema {
            names: batch.names.clone(),
            types: vec![ColumnType::Mixed; batch.names.len()],
        };
    }

    fn consume_and_sort(&mut self) -> StreamResult<()> {
        if let Some(limit) = self.limit {
            return self.consume_top_n(limit);
        }
        let hook = self.spill_hook.unwrap_or_else(SpillHook::from_env);
        self.consume_into_runs(None, None, hook)
    }

    /// Collect `initial_batch` (if any) and all remaining child batches into `RowStore`, spilling
    /// sorted runs to `runs` whenever retained state outgrows `--max-memory` (or `hook.run_rows`).
    /// Shared by full `ORDER BY` and spilled `ORDER BY ... LIMIT k`.
    fn consume_into_runs(
        &mut self,
        mut initial_batch: Option<ColumnBatch>,
        mut runs: Option<SpilledRuns>,
        hook: SpillHook,
    ) -> StreamResult<()> {
        let mut keys = self.sort_keys();
        let mut columns = self.schema.names.len();
        let mut store = RowStore::new(keys.clone(), columns);
        let track_memory = self.memory.is_enabled();
        let tracker = self.memory.tracker();
        let limit = tracker.limit().unwrap_or(usize::MAX);
        let sort_threads = budgeted_workers(self.threads, &tracker, STREAMING_WORKER_BUDGET);
        let mut largest_batch = 0;
        loop {
            let batch = match initial_batch.take() {
                Some(batch) => batch,
                None => match self.child.next_batch()? {
                    Some(batch) => batch,
                    None => break,
                },
            };
            if columns == 0 && !batch.names.is_empty() {
                self.adopt_schema(&batch);
                keys = self.sort_keys();
                columns = self.schema.names.len();
                store = RowStore::new(keys.clone(), columns);
            }
            if columns == 0 {
                continue;
            }
            let input_bytes = if track_memory { estimate_batch(&batch) } else { 0 };
            let mut pending = Some(RowStore::compact(batch));
            while let Some(batch) = pending.take() {
                let batch = match hook.run_rows {
                    Some(limit) => {
                        let (head, tail) = RowStore::split(batch, limit.saturating_sub(store.rows()).max(1));
                        pending = tail;
                        head
                    }
                    None => batch,
                };
                largest_batch = largest_batch.max(store.push(batch)).max(input_bytes);
                // The retained columns plus the sort's entry and order words for their rows.
                let over_budget = track_memory
                    && match self.memory.resize(store.retained_bytes()) {
                        Ok(()) => {
                            // The input above shares the budget: parallel workers (and a chunked
                            // framer on compressed/CSV files) charge the chunks and batches they
                            // hold ready, and keep running while we spill. Cap retained sort state
                            // to at most half the budget when parallel workers are active, and
                            // spill early whenever available headroom drops below worker demand.
                            let headroom = (limit / 2).min(largest_batch.saturating_mul(4 * sort_threads));
                            let min_run = headroom / 2;
                            (store.retained_bytes() >= min_run
                                && tracker.available().is_some_and(|available| available < headroom))
                                || (sort_threads > 1 && store.retained_bytes() >= limit / 2)
                        }
                        Err(StreamError::MemoryBudgetExceeded) => true,
                        Err(error) => return Err(error),
                    };
                if over_budget || hook.run_rows.is_some_and(|limit| store.rows() >= limit) {
                    // The rows no longer fit: they leave as one sorted run and collection
                    // starts over. The batch that crossed the budget goes with them.
                    self.spill(&mut store, &mut runs, hook)?;
                    store = RowStore::new(keys.clone(), columns);
                    self.memory.resize(0)?;
                }
            }
        }
        let Some(runs) = runs else {
            if !store.is_empty() {
                let order = store.sorted_order(sort_threads);
                self.sorted = Some(self.sorted_rows(store, order)?);
            }
            return Ok(());
        };

        let mut runs = Some(runs);
        self.spill(&mut store, &mut runs, hook)?;
        drop(store);
        self.memory.resize(0)?;
        let compare = move |left: &Vec<Value>, right: &Vec<Value>| {
            for key in &keys {
                let Some(column) = key.column else { continue };
                let order =
                    crate::execution::prefix_sort::compare_values_ordered(&left[column], &right[column], key.ordering);
                if order.is_ne() {
                    return order;
                }
            }
            std::cmp::Ordering::Equal
        };
        self.merged = Some(
            runs.take()
                .expect("runs were spilled")
                .into_merge(&self.memory.tracker(), Box::new(compare))?,
        );
        Ok(())
    }

    /// How the sorted rows are emitted: gathered ahead on worker threads when there are enough
    /// batches and threads, and the budget has room for the batches waiting to be taken.
    fn sorted_rows(&self, store: RowStore, order: Vec<u64>) -> StreamResult<SortedRows> {
        let batches = order.len().div_ceil(BATCH_SIZE);
        if self.threads < 2 || batches < PARALLEL_GATHER_MIN_BATCHES {
            return Ok(SortedRows::Serial { store, order, next: 0 });
        }
        let window = 2 * self.threads;
        let mut lookahead = MemoryReservation::new(self.memory.tracker());
        let batch_bytes = store.retained_bytes() / batches;
        if lookahead.add(batch_bytes.saturating_mul(window)).is_err() {
            return Ok(SortedRows::Serial { store, order, next: 0 });
        }
        let store = Arc::new(store);
        let order = Arc::new(order);
        let names = self.schema.names.clone();
        let (shared_store, shared_order) = (store.clone(), order.clone());
        let spawned = OrderedParallel::spawn(
            self.memory.tracker_ref().probe(),
            self.threads,
            batches,
            window,
            move |batch| {
                let start = batch * BATCH_SIZE;
                let end = (start + BATCH_SIZE).min(shared_order.len());
                shared_store.gather_shared(&shared_order[start..end], &names)
            },
        );
        match spawned {
            Ok(batches) => Ok(SortedRows::Parallel {
                batches,
                _lookahead: lookahead,
            }),
            // No thread could be started: the workers that were are gone again, and with them
            // the other references to the rows.
            Err(_) => match (Arc::try_unwrap(store), Arc::try_unwrap(order)) {
                (Ok(store), Ok(order)) => Ok(SortedRows::Serial { store, order, next: 0 }),
                _ => Err(StreamError::General("sort output workers could not be started".into())),
            },
        }
    }

    /// Writes the retained rows as one sorted run.
    fn spill(&self, store: &mut RowStore, runs: &mut Option<SpilledRuns>, hook: SpillHook) -> StreamResult<()> {
        if store.is_empty() {
            return Ok(());
        }
        let order = store.sorted_order(self.threads);
        let runs = match runs {
            Some(runs) => runs,
            None => runs.insert(SpilledRuns::create(&self.memory.tracker(), hook)?),
        };
        let mut writer = runs.begin_run()?;
        for &position in &order {
            store.encode_row(position, writer.row());
            writer.end_row()?;
        }
        writer.finish()
    }

    /// The next batch of merged rows; a column of one scalar type is rebuilt typed.
    fn next_merged(&mut self) -> StreamResult<Option<ColumnBatch>> {
        let max_rows = match self.limit {
            Some(limit) => {
                if self.emitted_merged >= limit {
                    return Ok(None);
                }
                BATCH_SIZE.min(limit - self.emitted_merged)
            }
            None => BATCH_SIZE,
        };
        let max_batch_bytes = crate::execution::spill::spill_output_batch_bytes(self.memory.tracker().limit());
        let merge = self.merged.as_mut().expect("a spilled sort is being emitted");
        let mut columns: Vec<Vec<Value>> = self.schema.names.iter().map(|_| Vec::new()).collect();
        let mut len = 0;
        let mut batch_bytes = 0usize;
        while len < max_rows && (len == 0 || batch_bytes < max_batch_bytes) {
            let Some(row) = merge.next()? else { break };
            if row.len() != columns.len() {
                return Err(StreamError::General(
                    "temporary sort file: a row has the wrong number of columns".to_string(),
                ));
            }
            for (column, value) in columns.iter_mut().zip(row) {
                batch_bytes = batch_bytes
                    .saturating_add(std::mem::size_of::<Value>() + crate::execution::memory::estimate_value(&value));
                column.push(value);
            }
            len += 1;
        }
        if len == 0 {
            return Ok(None);
        }
        self.emitted_merged += len;
        Ok(Some(ColumnBatch {
            columns: columns.into_iter().map(typed_column).collect(),
            names: self.schema.names.clone(),
            selection: SelectionVector::All,
            len,
        }))
    }

    fn consume_top_n(&mut self, limit: usize) -> StreamResult<()> {
        let simple_keys = self
            .sort_columns
            .iter()
            .all(|path| matches!(path.path_segments.as_slice(), [PathSegment::AttrName(_)]));
        if simple_keys {
            return self.consume_column_top_n(limit);
        }
        // Nested-path keys are evaluated on rows, as the row pipeline evaluates them.
        let mut top_n = BoundedTopN::new(limit, self.sort_columns.clone(), self.orderings.clone());
        let track_memory = self.memory.is_enabled();
        while let Some(mut batch) = self.child.next_batch()? {
            if self.schema.names.is_empty() && !batch.names.is_empty() {
                self.adopt_schema(&batch);
            }
            if self.schema.names.is_empty() {
                continue;
            }
            let mut input_memory = MemoryReservation::new(self.memory.tracker());
            if track_memory {
                input_memory.add(estimate_batch(&batch))?;
            }
            for row in 0..batch.len {
                if !batch.selection.is_active(row, batch.len) {
                    continue;
                }
                let values = batch.columns.iter_mut().map(|column| column.take_value(row)).collect();
                top_n.try_push(Record::new(&self.schema.names, values))?;
                if track_memory {
                    self.memory.resize(top_n.estimated_bytes())?;
                }
            }
        }
        #[cfg(test)]
        {
            self.peak_retained_rows = top_n.peak_retained();
        }
        let records = top_n.finish();
        let total_rows = records.len();
        let num_cols = self.schema.names.len();
        let mut sorted_values = vec![Vec::with_capacity(total_rows); num_cols];
        for record in records {
            if record.to_variables().len() == num_cols {
                for (index, (_, value)) in record.into_tuples().into_iter().enumerate() {
                    sorted_values[index].push(value);
                }
            } else {
                // Record collapses duplicate aliases to their last value.
                // Reconstruct every declared column by name so duplicate
                // schema slots cannot become short or misaligned columns.
                let mut values = record.into_variables();
                for (index, name) in self.schema.names.iter().enumerate() {
                    let value = if self.schema.names[index + 1..].contains(name) {
                        values.get(name).cloned().unwrap_or(Value::Missing)
                    } else {
                        values.remove(name).unwrap_or(Value::Missing)
                    };
                    sorted_values[index].push(value);
                }
            }
        }
        self.emit_sorted_values(sorted_values, total_rows)?;
        Ok(())
    }

    /// Top-N on single-name keys: typed keys are compared in place and only admitted rows are
    /// copied out of their batches (`ColumnTopN`); a row's position is its input index.
    ///
    /// When `--max-memory` (`>= MIN_HASH_SPILL_BUDGET`) fills while collecting `limit` rows,
    /// spills the sorted heap contents into `SpilledRuns` while retaining `ColumnTopN`'s running
    /// cutoff so subsequent batches keep rejecting worse rows in place instead of sorting the
    /// entire input to disk.
    fn consume_column_top_n(&mut self, limit: usize) -> StreamResult<()> {
        let mut top_n: Option<ColumnTopN> = if self.schema.names.is_empty() {
            None
        } else {
            Some(ColumnTopN::new(limit, self.sort_keys()))
        };
        let track_memory = self.memory.is_enabled();
        let budget = self.memory.tracker().limit();
        let can_spill = budget.is_some_and(|b| b >= MIN_HASH_SPILL_BUDGET);
        let soft_limit = (can_spill && self.threads > 1).then(|| budget.unwrap() / 2);
        let hook = self.spill_hook.unwrap_or_else(SpillHook::from_env);
        let mut runs: Option<SpilledRuns> = None;

        let spill_heap = |heap: &mut ColumnTopN,
                          runs: &mut Option<SpilledRuns>,
                          memory: &mut MemoryReservation|
         -> StreamResult<()> {
            let held = heap.drain_sorted();
            if !held.is_empty() {
                let runs_ref = match runs {
                    Some(r) => r,
                    None => runs.insert(SpilledRuns::create(memory.tracker_ref(), hook)?),
                };
                let mut writer = runs_ref.begin_run()?;
                for row in held {
                    row.values.encode(writer.row());
                    writer.end_row()?;
                }
                writer.finish()?;
            }
            memory.resize(0)
        };

        let mut first_row = 0u64;
        while let Some(mut batch) = self.child.next_batch()? {
            if self.schema.names.is_empty() && !batch.names.is_empty() {
                self.adopt_schema(&batch);
            }
            if self.schema.names.is_empty() {
                continue;
            }
            let top_n_ref = top_n.get_or_insert_with(|| ColumnTopN::new(limit, self.sort_keys()));
            let mut input_memory = MemoryReservation::new(self.memory.tracker());
            if track_memory {
                let batch_bytes = estimate_batch(&batch);
                if input_memory.add(batch_bytes).is_err() {
                    if !can_spill {
                        return Err(StreamError::MemoryBudgetExceeded);
                    }
                    if !top_n_ref.is_empty() {
                        spill_heap(top_n_ref, &mut runs, &mut self.memory)?;
                    }
                    // If a single batch alone exceeds the budget, process it row-by-row with
                    // `ColumnTopN` spilling instead of failing spuriously.
                    let _ = input_memory.add(batch_bytes);
                }
            }
            let mut start_row = 0usize;
            while start_row < batch.len {
                match top_n_ref.push_batch_from_or_spill_at(
                    0,
                    first_row,
                    &mut batch,
                    start_row,
                    &mut self.memory,
                    can_spill,
                    soft_limit,
                )? {
                    None => break,
                    Some(next_row) => {
                        drop(input_memory);
                        spill_heap(top_n_ref, &mut runs, &mut self.memory)?;
                        input_memory = MemoryReservation::new(self.memory.tracker());
                        start_row = next_row;
                    }
                }
            }
            first_row += batch.len as u64;
        }
        let Some(mut top_n) = top_n else {
            return Ok(());
        };
        if let Some(mut runs) = runs {
            let held = top_n.drain_sorted();
            if !held.is_empty() {
                let mut writer = runs.begin_run()?;
                for row in held {
                    row.values.encode(writer.row());
                    writer.end_row()?;
                }
                writer.finish()?;
            }
            self.memory.resize(0)?;
            let keys = self.sort_keys();
            let compare = move |left: &Vec<Value>, right: &Vec<Value>| {
                for key in &keys {
                    let Some(column) = key.column else { continue };
                    let order = crate::execution::prefix_sort::compare_values_ordered(
                        &left[column],
                        &right[column],
                        key.ordering,
                    );
                    if order.is_ne() {
                        return order;
                    }
                }
                std::cmp::Ordering::Equal
            };
            self.merged = Some(runs.into_merge(&self.memory.tracker(), Box::new(compare))?);
            return Ok(());
        }
        #[cfg(test)]
        {
            self.peak_retained_rows = top_n.peak_rows();
        }
        self.top_rows = top_n.finish().into_iter();
        Ok(())
    }

    fn emit_sorted_values(&mut self, sorted_values: Vec<Vec<Value>>, total_rows: usize) -> StreamResult<()> {
        self.result_batches = mixed_batches(sorted_values, total_rows, &self.schema.names);
        if self.memory.is_enabled() {
            let output_bytes = self
                .result_batches
                .iter()
                .map(estimate_batch)
                .sum::<usize>()
                .saturating_add(self.result_batches.capacity() * std::mem::size_of::<ColumnBatch>());
            // ColumnBatch does not carry its own reservation. Keep the complete
            // result charged until this operator drops, including emitted batches.
            self.memory.resize(self.memory.bytes().max(output_bytes))?;
        }
        Ok(())
    }

    #[cfg(test)]
    fn peak_retained_rows(&self) -> usize {
        self.peak_retained_rows
    }
}

/// Sorted output columns cut into batches of `BATCH_SIZE` rows, each column `Mixed`.
fn mixed_batches(sorted_values: Vec<Vec<Value>>, total_rows: usize, names: &[String]) -> Vec<ColumnBatch> {
    let mut values: Vec<_> = sorted_values.into_iter().map(Vec::into_iter).collect();
    let mut batches = Vec::with_capacity(total_rows.div_ceil(BATCH_SIZE));
    let mut offset = 0;
    while offset < total_rows {
        let chunk_len = (total_rows - offset).min(BATCH_SIZE);
        let columns = values
            .iter_mut()
            .take(names.len())
            .map(|column| TypedColumn::mixed_from_values(column.by_ref().take(chunk_len).collect()))
            .collect();
        batches.push(ColumnBatch {
            columns,
            names: names.to_vec(),
            selection: SelectionVector::All,
            len: chunk_len,
        });
        offset += chunk_len;
    }
    batches
}

impl BatchStream for BatchOrderByOperator {
    fn describe(&self) -> String {
        match self.limit {
            Some(limit) => format!("BatchOrderByOperator [top-N {limit}]"),
            None => "BatchOrderByOperator [full sort]".into(),
        }
    }

    fn plan_children(&self) -> Vec<crate::execution::plan_trace::PlanChild<'_>> {
        vec![crate::execution::plan_trace::PlanChild::Batch(self.child.as_ref())]
    }

    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        if !self.consumed {
            self.consumed = true;
            self.consume_and_sort()?;
        }
        if self.merged.is_some() {
            return self.next_merged();
        }
        match &mut self.sorted {
            Some(SortedRows::Serial { store, order, next }) => {
                if *next == order.len() {
                    return Ok(None);
                }
                let end = (*next + BATCH_SIZE).min(order.len());
                let batch = store.gather(&order[*next..end], &self.schema.names);
                *next = end;
                return Ok(Some(batch));
            }
            Some(SortedRows::Parallel { batches, .. }) => {
                return match batches.next() {
                    Some(Ok(batch)) => Ok(Some(batch)),
                    Some(Err(_)) => Err(StreamError::General("a sort output worker panicked".into())),
                    None => Ok(None),
                };
            }
            None => {}
        }
        if let Some(batch) = next_held_batch(&mut self.top_rows, &self.schema.names) {
            return Ok(Some(batch));
        }
        if self.emit_idx < self.result_batches.len() {
            let idx = self.emit_idx;
            self.emit_idx += 1;
            // Take the batch out — we won't need it again
            let batch = std::mem::replace(
                &mut self.result_batches[idx],
                ColumnBatch {
                    columns: Vec::new(),
                    names: Vec::new(),
                    selection: SelectionVector::All,
                    len: 0,
                },
            );
            Ok(Some(batch))
        } else {
            Ok(None)
        }
    }

    fn schema(&self) -> &BatchSchema {
        &self.schema
    }

    fn close(&self) {
        self.child.close();
    }
}

#[cfg(test)]
#[path = "batch_orderby_tests.rs"]
mod tests;
