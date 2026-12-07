//! Batch ORDER BY. Without LIMIT it retains the input batches as columns, sorts normalized key
//! entries in parallel and gathers sorted batches on demand (`columnar_sort`); when the retained
//! rows outgrow `--max-memory` it spills sorted runs and merges them (`sort_spill`). With LIMIT
//! it keeps a bounded top-N that compares typed keys in place and copies out only admitted rows
//! (`ColumnTopN`).

use crate::common::types::Value;
use crate::execution::batch::*;
use crate::execution::columnar_sort::{RowStore, SortKey};
use crate::execution::columnar_top_n::{ColumnTopN, held_rows_to_columns};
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
    /// Output of the bounded top-N.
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
                column: match path.path_segments.last() {
                    Some(PathSegment::AttrName(name)) => self.schema.names.iter().rposition(|column| column == name),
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
        let spawned = OrderedParallel::spawn(self.threads, batches, window, move |batch| {
            let start = batch * BATCH_SIZE;
            let end = (start + BATCH_SIZE).min(shared_order.len());
            shared_store.gather_shared(&shared_order[start..end], &names)
        });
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
            None => runs.insert(SpilledRuns::create(hook)?),
        };
        let mut writer = runs.begin_run();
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
                let values = batch.columns.iter_mut().map(|column| take_value(column, row)).collect();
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
    /// spills the sorted heap contents as run #0 into `SpilledRuns` and continues into external
    /// merge sort, capping `next_merged` to `limit` rows. Every row already evicted by the heap
    /// was strictly worse than at least `limit` earlier rows, so the merged prefix is exact.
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
            let mut spill_from = if track_memory {
                match input_memory.add(estimate_batch(&batch)) {
                    Ok(()) => {
                        top_n_ref.push_batch_or_spill_at(0, first_row, &mut batch, &mut self.memory, can_spill)?
                    }
                    Err(StreamError::MemoryBudgetExceeded) if can_spill => Some(0),
                    Err(err) => return Err(err),
                }
            } else {
                top_n_ref.push_batch_or_spill_at(0, first_row, &mut batch, &mut self.memory, false)?
            };
            if spill_from.is_none() && soft_limit.is_some_and(|s| self.memory.bytes() >= s) {
                spill_from = Some(batch.len);
            }
            if let Some(next_row) = spill_from {
                drop(input_memory);
                let hook = self.spill_hook.unwrap_or_else(SpillHook::from_env);
                let mut runs = SpilledRuns::create(hook)?;
                if let Some(heap) = top_n.take() {
                    let held = heap.finish();
                    if !held.is_empty() {
                        let mut writer = runs.begin_run();
                        for row in held {
                            row.values.encode(writer.row());
                            writer.end_row()?;
                        }
                        writer.finish()?;
                    }
                }
                self.memory.resize(0)?;
                let remaining = if next_row < batch.len {
                    if next_row > 0 {
                        let mut active = Bitmap::all_unset(batch.len);
                        for r in next_row..batch.len {
                            if batch.selection.is_active(r, batch.len) {
                                active.set(r);
                            }
                        }
                        batch.selection = SelectionVector::Bitmap(active);
                    }
                    batch.selection.any_active(batch.len).then_some(batch)
                } else {
                    None
                };
                return self.consume_into_runs(remaining, Some(runs), hook);
            }
            first_row += batch.len as u64;
        }
        let Some(top_n) = top_n else {
            return Ok(());
        };
        #[cfg(test)]
        {
            self.peak_retained_rows = top_n.peak_rows();
        }
        let rows = top_n.finish();
        let total_rows = rows.len();
        self.emit_sorted_values(held_rows_to_columns(rows, &self.schema.names), total_rows)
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
pub(crate) fn mixed_batches(sorted_values: Vec<Vec<Value>>, total_rows: usize, names: &[String]) -> Vec<ColumnBatch> {
    let mut values: Vec<_> = sorted_values.into_iter().map(Vec::into_iter).collect();
    let mut batches = Vec::with_capacity(total_rows.div_ceil(BATCH_SIZE));
    let mut offset = 0;
    while offset < total_rows {
        let chunk_len = (total_rows - offset).min(BATCH_SIZE);
        let columns = values
            .iter_mut()
            .take(names.len())
            .map(|column| TypedColumn::Mixed {
                data: column.by_ref().take(chunk_len).collect(),
                null: Bitmap::all_set(chunk_len),
                missing: Bitmap::all_set(chunk_len),
            })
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

/// Mixed columns already own Values; moving them avoids re-cloning strings,
/// nested objects and arrays during gather. Other typed encodings materialize
/// only the selected row into a Value.
fn take_value(column: &mut TypedColumn, row: usize) -> Value {
    if let TypedColumn::Mixed { data, null, missing } = column {
        if !missing.is_set(row) {
            Value::Missing
        } else if !null.is_set(row) {
            Value::Null
        } else {
            std::mem::replace(&mut data[row], Value::Missing)
        }
    } else {
        BatchToRowAdapter::extract_value(column, row)
    }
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
mod tests {
    use super::*;
    use crate::common::types::Value;
    use crate::execution::prefix_sort::compare_values;
    use crate::simd::padded_vec::PaddedVec;
    use ordered_float::OrderedFloat;
    use std::cmp;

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

    fn mixed_source(values: Vec<Value>) -> Box<dyn BatchStream> {
        let len = values.len();
        Box::new(OneBatch {
            batch: Some(ColumnBatch {
                columns: vec![TypedColumn::Mixed {
                    data: values,
                    null: Bitmap::all_set(len),
                    missing: Bitmap::all_set(len),
                }],
                names: vec!["x".into()],
                selection: SelectionVector::All,
                len,
            }),
            schema: BatchSchema {
                names: vec!["x".into()],
                types: vec![ColumnType::Mixed],
            },
        })
    }

    #[test]
    fn full_sort_and_top_k_preserve_numeric_order_and_nullish_ties() {
        let two_pow_53: i64 = 1i64 << 53;
        let values = vec![
            Value::Null,
            Value::Int(3),
            Value::Float(OrderedFloat(1.5)),
            Value::Missing,
            Value::Float(OrderedFloat(-0.0)),
            Value::Int(0),
            Value::Int(two_pow_53 + 1),
            Value::Float(OrderedFloat(two_pow_53 as f64)),
            Value::Float(OrderedFloat(9_223_372_036_854_775_808.0)),
            Value::Int(i64::MAX),
        ];
        let expected = vec![
            Value::Float(OrderedFloat(-0.0)),
            Value::Int(0),
            Value::Float(OrderedFloat(1.5)),
            Value::Int(3),
            Value::Float(OrderedFloat(two_pow_53 as f64)),
            Value::Int(two_pow_53 + 1),
            Value::Int(i64::MAX),
            Value::Float(OrderedFloat(9_223_372_036_854_775_808.0)),
            Value::Null,
            Value::Missing,
        ];
        for limit in [None, Some(values.len())] {
            let mut op = BatchOrderByOperator::with_limit(
                mixed_source(values.clone()),
                vec![PathExpr::new(vec![PathSegment::AttrName("x".into())])],
                vec![Ordering::Asc],
                limit,
            );
            let batch = op.next_batch().unwrap().unwrap();
            let output: Vec<_> = (0..batch.len)
                .map(|row| BatchToRowAdapter::extract_value(&batch.columns[0], row))
                .collect();
            assert_eq!(output, expected, "limit {limit:?}");
        }
        assert_eq!(compare_values(&Value::Null, &Value::Missing), cmp::Ordering::Equal);
        assert_eq!(compare_values(&Value::Missing, &Value::Null), cmp::Ordering::Equal);
    }

    #[test]
    fn full_sort_moves_string_payloads_across_output_batches() {
        let values: Vec<Value> = (0..BATCH_SIZE + 3)
            .rev()
            .map(|i| Value::String(format!("{i:06}-{}", "payload".repeat(20)).into()))
            .collect();
        let original_pointers: std::collections::HashMap<String, *const u8> = values
            .iter()
            .map(|v| {
                let Value::String(s) = v else { unreachable!() };
                (s.to_string(), s.as_ptr())
            })
            .collect();
        let mut op = BatchOrderByOperator::new(
            mixed_source(values),
            vec![PathExpr::new(vec![PathSegment::AttrName("x".into())])],
            vec![Ordering::Asc],
        );
        let mut output = Vec::new();
        while let Some(batch) = op.next_batch().unwrap() {
            let TypedColumn::Mixed { data, .. } = batch.columns.into_iter().next().unwrap() else {
                unreachable!()
            };
            for value in data {
                let Value::String(s) = value else { unreachable!() };
                assert_eq!(
                    s.as_ptr(),
                    original_pointers[&s.to_string()],
                    "sort cloned a string payload"
                );
                output.push(s);
            }
        }
        assert_eq!(output.len(), BATCH_SIZE + 3);
        assert!(output.windows(2).all(|pair| pair[0] <= pair[1]));
    }

    #[test]
    fn both_sort_strategies_honor_a_shared_budget_and_release_on_drop() {
        use crate::execution::memory::{MemoryReservation, MemoryTracker};
        for limit in [None, Some(2)] {
            let tracker = MemoryTracker::new(Some(4096));
            let mut other = MemoryReservation::new(tracker.clone());
            other.add(4000).unwrap();
            let values = vec![
                Value::String("a".repeat(256).into()),
                Value::String("b".repeat(256).into()),
            ];
            let mut op = BatchOrderByOperator::with_limit(
                mixed_source(values),
                vec![PathExpr::new(vec![PathSegment::AttrName("x".into())])],
                vec![Ordering::Asc],
                limit,
            )
            .with_memory_tracker(tracker.clone());
            assert!(matches!(
                op.next_batch(),
                Err(crate::execution::types::StreamError::MemoryBudgetExceeded)
            ));
            drop(op);
            assert_eq!(tracker.used(), 4000);
            drop(other);
            assert_eq!(tracker.used(), 0);
        }
    }

    /// Batches of `(key, ordinal)` rows whose keys repeat, so ties cross batch and run borders.
    struct Batches {
        batches: std::collections::VecDeque<ColumnBatch>,
        schema: BatchSchema,
    }

    impl BatchStream for Batches {
        fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
            Ok(self.batches.pop_front())
        }
        fn schema(&self) -> &BatchSchema {
            &self.schema
        }
        fn close(&self) {}
    }

    fn keyed_source(rows: usize, per_batch: usize, payload: usize) -> (Box<dyn BatchStream>, Vec<(Value, i64)>) {
        let key = |row: usize| match row % 7 {
            0 => Value::Null,
            1 => Value::Missing,
            2 => Value::Float(OrderedFloat((row % 3) as f64)),
            3 => Value::String(format!("{}{}", "p".repeat(payload), row % 4).into()),
            _ => Value::Int((row % 5) as i64),
        };
        let all: Vec<(Value, i64)> = (0..rows).map(|row| (key(row), row as i64)).collect();
        let names = vec!["k".to_string(), "id".to_string()];
        let batches = all
            .chunks(per_batch)
            .map(|chunk| ColumnBatch {
                columns: vec![
                    TypedColumn::Mixed {
                        data: chunk.iter().map(|(key, _)| key.clone()).collect(),
                        null: Bitmap::all_set(chunk.len()),
                        missing: Bitmap::all_set(chunk.len()),
                    },
                    TypedColumn::Int64 {
                        data: PaddedVec::from_vec(chunk.iter().map(|(_, id)| *id).collect()),
                        null: Bitmap::all_set(chunk.len()),
                        missing: Bitmap::all_set(chunk.len()),
                    },
                ],
                names: names.clone(),
                selection: SelectionVector::All,
                len: chunk.len(),
            })
            .collect();
        let schema = BatchSchema {
            names,
            types: vec![ColumnType::Mixed, ColumnType::Int64],
        };
        (Box::new(Batches { batches, schema }), all)
    }

    fn drain_ids(op: &mut BatchOrderByOperator) -> StreamResult<Vec<i64>> {
        let mut ids = Vec::new();
        while let Some(batch) = op.next_batch()? {
            assert!(batch.len <= BATCH_SIZE);
            for row in 0..batch.len {
                let Value::Int(id) = BatchToRowAdapter::extract_value(&batch.columns[1], row) else {
                    panic!("the ordinal column holds integers")
                };
                ids.push(id);
            }
        }
        Ok(ids)
    }

    fn order_by_k(source: Box<dyn BatchStream>, ordering: Ordering) -> BatchOrderByOperator {
        BatchOrderByOperator::new(
            source,
            vec![PathExpr::new(vec![PathSegment::AttrName("k".into())])],
            vec![ordering],
        )
    }

    /// Spilling a run every few rows and merging — with one merge or with the extra passes a
    /// small fan-in needs — returns exactly the in-memory stable sort.
    #[test]
    fn spilled_runs_merge_to_the_in_memory_stable_sort() {
        for ordering in [Ordering::Asc, Ordering::Desc] {
            let (source, rows) = keyed_source(5000, 700, 2);
            let mut expected: Vec<&(Value, i64)> = rows.iter().collect();
            expected.sort_by(|left, right| {
                let order = compare_values(&left.0, &right.0);
                if ordering == Ordering::Desc {
                    order.reverse()
                } else {
                    order
                }
            });
            let expected: Vec<i64> = expected.into_iter().map(|(_, id)| *id).collect();
            assert_eq!(drain_ids(&mut order_by_k(source, ordering)).unwrap(), expected);

            for (run_rows, fan_in) in [(1, None), (3, Some(2)), (64, Some(3)), (999, None), (10_000, None)] {
                let (source, _) = keyed_source(5000, 700, 2);
                let mut op = order_by_k(source, ordering).with_spill_hook(SpillHook {
                    run_rows: Some(run_rows),
                    fan_in,
                });
                assert_eq!(
                    drain_ids(&mut op).unwrap(),
                    expected,
                    "runs of {run_rows} rows, fan-in {fan_in:?}"
                );
                assert_eq!(op.merged.is_some(), run_rows < 5000);
            }
        }
    }

    /// With several threads and enough batches the output is gathered ahead by workers: same
    /// rows, same order, also when the consumer stops early.
    #[test]
    fn parallel_gather_emits_the_serial_output_in_order() {
        use crate::execution::memory::MemoryTracker;
        let rows = PARALLEL_GATHER_MIN_BATCHES * BATCH_SIZE + 37;
        let (source, _) = keyed_source(rows, 900, 30);
        let serial = drain_ids(&mut order_by_k(source, Ordering::Desc)).unwrap();
        assert_eq!(serial.len(), rows);

        let tracker = MemoryTracker::new(Some(1 << 30));
        let (source, _) = keyed_source(rows, 900, 30);
        let mut op = order_by_k(source, Ordering::Desc)
            .with_threads(4)
            .with_memory_tracker(tracker.clone());
        assert_eq!(drain_ids(&mut op).unwrap(), serial);
        assert!(matches!(op.sorted, Some(SortedRows::Parallel { .. })));
        assert!(op.next_batch().unwrap().is_none());
        drop(op);
        assert_eq!(tracker.used(), 0);

        // Stopping after one batch leaves workers mid-flight; dropping the operator ends them.
        let (source, _) = keyed_source(rows, 900, 30);
        let mut op = order_by_k(source, Ordering::Desc).with_threads(4);
        let first = op.next_batch().unwrap().unwrap();
        assert_eq!(first.len, BATCH_SIZE);
        drop(op);
    }

    /// A budget far below the retained rows spills instead of failing, charges only the merge
    /// buffers while emitting, and releases everything when dropped.
    #[test]
    fn a_budget_below_the_input_spills_and_stays_within_the_tracker() {
        use crate::execution::memory::MemoryTracker;
        let (source, rows) = keyed_source(20_000, 1000, 40);
        let mut expected: Vec<&(Value, i64)> = rows.iter().collect();
        expected.sort_by(|left, right| compare_values(&left.0, &right.0));
        let expected: Vec<i64> = expected.into_iter().map(|(_, id)| *id).collect();

        let limit = 256 * 1024;
        let tracker = MemoryTracker::new(Some(limit));
        let mut op = order_by_k(source, Ordering::Asc).with_memory_tracker(tracker.clone());
        let first = op.next_batch().unwrap().unwrap();
        assert!(op.merged.is_some(), "the rows did not fit and were spilled");
        assert!(tracker.used() > 0 && tracker.used() <= limit);
        let mut ids: Vec<i64> = (0..first.len)
            .map(|row| match BatchToRowAdapter::extract_value(&first.columns[1], row) {
                Value::Int(id) => id,
                other => panic!("unexpected {other:?}"),
            })
            .collect();
        ids.extend(drain_ids(&mut op).unwrap());
        assert_eq!(ids, expected);
        drop(op);
        assert_eq!(tracker.used(), 0);

        // The same rows fit a generous budget and are sorted in memory.
        let (source, _) = keyed_source(20_000, 1000, 40);
        let tracker = MemoryTracker::new(Some(64 * 1024 * 1024));
        let mut op = order_by_k(source, Ordering::Asc).with_memory_tracker(tracker.clone());
        assert_eq!(drain_ids(&mut op).unwrap(), expected);
        assert!(op.merged.is_none());
    }

    #[test]
    fn sorted_output_remains_conservatively_charged_until_operator_drop() {
        use crate::execution::memory::MemoryTracker;
        let tracker = MemoryTracker::new(Some(4096));
        let mut op = BatchOrderByOperator::new(
            mixed_source(vec![Value::Int(3), Value::Int(1)]),
            vec![PathExpr::new(vec![PathSegment::AttrName("x".into())])],
            vec![Ordering::Asc],
        )
        .with_memory_tracker(tracker.clone());
        let batch = op.next_batch().unwrap().unwrap();
        assert!(tracker.used() > 0);
        drop(batch);
        assert!(tracker.used() > 0);
        drop(op);
        assert_eq!(tracker.used(), 0);
    }

    #[test]
    fn test_order_by_int_asc() {
        let col = TypedColumn::Int64 {
            data: PaddedVec::from_vec(vec![30, 10, 20]),
            null: Bitmap::all_set(3),
            missing: Bitmap::all_set(3),
        };
        let batch = ColumnBatch {
            columns: vec![col],
            names: vec!["x".to_string()],
            selection: SelectionVector::All,
            len: 3,
        };
        let schema = BatchSchema {
            names: vec!["x".to_string()],
            types: vec![ColumnType::Int64],
        };

        let sort_col = PathExpr::new(vec![PathSegment::AttrName("x".to_string())]);
        let mut op = BatchOrderByOperator::new(
            Box::new(OneBatch {
                batch: Some(batch),
                schema,
            }),
            vec![sort_col],
            vec![Ordering::Asc],
        );

        let result = op.next_batch().unwrap().unwrap();
        assert_eq!(result.len, 3);
        let v0 = BatchToRowAdapter::extract_value(&result.columns[0], 0);
        let v1 = BatchToRowAdapter::extract_value(&result.columns[0], 1);
        let v2 = BatchToRowAdapter::extract_value(&result.columns[0], 2);
        assert_eq!(v0, Value::Int(10));
        assert_eq!(v1, Value::Int(20));
        assert_eq!(v2, Value::Int(30));

        assert!(op.next_batch().unwrap().is_none());
    }

    #[test]
    fn test_top_n_retains_only_the_requested_rows() {
        let values: Vec<i64> = (1..=100).rev().collect();
        let col = TypedColumn::Int64 {
            data: PaddedVec::from_vec(values),
            null: Bitmap::all_set(100),
            missing: Bitmap::all_set(100),
        };
        let batch = ColumnBatch {
            columns: vec![col],
            names: vec!["x".to_string()],
            selection: SelectionVector::All,
            len: 100,
        };
        let schema = BatchSchema {
            names: vec!["x".to_string()],
            types: vec![ColumnType::Int64],
        };
        let sort_col = PathExpr::new(vec![PathSegment::AttrName("x".to_string())]);
        let mut op = BatchOrderByOperator::new_top_n(
            Box::new(OneBatch {
                batch: Some(batch),
                schema,
            }),
            vec![sort_col],
            vec![Ordering::Asc],
            3,
        );

        let result = op.next_batch().unwrap().unwrap();
        assert_eq!(op.peak_retained_rows(), 3);
        assert_eq!(result.len, 3);
        let values: Vec<_> = (0..3)
            .map(|row| BatchToRowAdapter::extract_value(&result.columns[0], row))
            .collect();
        assert_eq!(values, vec![Value::Int(1), Value::Int(2), Value::Int(3)]);
    }

    #[test]
    fn test_order_by_int_desc() {
        let col = TypedColumn::Int64 {
            data: PaddedVec::from_vec(vec![30, 10, 20]),
            null: Bitmap::all_set(3),
            missing: Bitmap::all_set(3),
        };
        let batch = ColumnBatch {
            columns: vec![col],
            names: vec!["x".to_string()],
            selection: SelectionVector::All,
            len: 3,
        };
        let schema = BatchSchema {
            names: vec!["x".to_string()],
            types: vec![ColumnType::Int64],
        };

        let sort_col = PathExpr::new(vec![PathSegment::AttrName("x".to_string())]);
        let mut op = BatchOrderByOperator::new(
            Box::new(OneBatch {
                batch: Some(batch),
                schema,
            }),
            vec![sort_col],
            vec![Ordering::Desc],
        );

        let result = op.next_batch().unwrap().unwrap();
        let v0 = BatchToRowAdapter::extract_value(&result.columns[0], 0);
        let v1 = BatchToRowAdapter::extract_value(&result.columns[0], 1);
        let v2 = BatchToRowAdapter::extract_value(&result.columns[0], 2);
        assert_eq!(v0, Value::Int(30));
        assert_eq!(v1, Value::Int(20));
        assert_eq!(v2, Value::Int(10));
    }

    #[test]
    fn test_order_by_respects_selection() {
        let col = TypedColumn::Int64 {
            data: PaddedVec::from_vec(vec![30, 10, 20, 40]),
            null: Bitmap::all_set(4),
            missing: Bitmap::all_set(4),
        };
        let mut sel = Bitmap::all_unset(4);
        sel.set(0);
        sel.set(2);
        sel.set(3);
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

        let sort_col = PathExpr::new(vec![PathSegment::AttrName("x".to_string())]);
        let mut op = BatchOrderByOperator::new(
            Box::new(OneBatch {
                batch: Some(batch),
                schema,
            }),
            vec![sort_col],
            vec![Ordering::Asc],
        );

        let result = op.next_batch().unwrap().unwrap();
        assert_eq!(result.len, 3); // only 3 active rows
        let v0 = BatchToRowAdapter::extract_value(&result.columns[0], 0);
        let v1 = BatchToRowAdapter::extract_value(&result.columns[0], 1);
        let v2 = BatchToRowAdapter::extract_value(&result.columns[0], 2);
        assert_eq!(v0, Value::Int(20));
        assert_eq!(v1, Value::Int(30));
        assert_eq!(v2, Value::Int(40));
    }

    #[test]
    fn test_order_by_empty() {
        let schema = BatchSchema {
            names: vec!["x".to_string()],
            types: vec![ColumnType::Int64],
        };
        struct Empty {
            schema: BatchSchema,
        }
        impl BatchStream for Empty {
            fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
                Ok(None)
            }
            fn schema(&self) -> &BatchSchema {
                &self.schema
            }
            fn close(&self) {}
        }

        let sort_col = PathExpr::new(vec![PathSegment::AttrName("x".to_string())]);
        let mut op = BatchOrderByOperator::new(Box::new(Empty { schema }), vec![sort_col], vec![Ordering::Asc]);

        assert!(op.next_batch().unwrap().is_none());
    }
}
