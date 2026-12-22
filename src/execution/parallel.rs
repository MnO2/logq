//! Plain-file parallel inputs, and the parallel `COUNT(*)` of fixed-format logs.
//!
//! A plain (not gzip) regular file of at least [`parallel_threshold`] bytes is a parallel
//! input ([`open_parallel_input`]): workers read it at file offsets through
//! [`FileRangeReader`]s, and the morsel pipeline (`pipeline/`) schedules the parallel plans
//! over it. One plan needs no columns and stays here: an ungrouped `COUNT(*)` over a fixed
//! format, with or without a WHERE, only frames lines. [`ParallelCountStream`] counts one
//! contiguous range per worker and takes the counts in range order, so its first error is the
//! one a sequential scan reports.

use crate::common::types::Variables;
use crate::execution::batch::{BatchSchema, BatchStream, ColumnBatch, ColumnType};
use crate::execution::batch_groupby::{PARALLEL_MERGE_MIN_GROUPS, PartialAggregateState};
use crate::execution::batch_scan::BatchScanOperator;
use crate::execution::datasource::ErrorTracker;
use crate::execution::log_schema::LogSchema;
use crate::execution::memory::{MemoryReservation, MemoryTracker};
use crate::execution::pipeline::source::{FileInput, FileRangeReader};
use crate::execution::types::{Formula, StreamError, StreamResult};
use crate::functions::FunctionRegistry;
use std::collections::VecDeque;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

/// Plain files at least this large are scanned in parallel; smaller ones sequentially.
pub(crate) const PARALLEL_THRESHOLD: u64 = 16 * 1024 * 1024;

/// [`PARALLEL_THRESHOLD`], or the value of `LOGQ_PARALLEL_SCAN_MIN_BYTES`: a test hook that puts
/// small inputs on the parallel scan. Not a tuning interface.
fn parallel_threshold() -> u64 {
    std::env::var("LOGQ_PARALLEL_SCAN_MIN_BYTES")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(PARALLEL_THRESHOLD)
}

/// The file as a parallel scan input: a plain (uncompressed) regular file of at least
/// [`parallel_threshold`] bytes. Anything else is scanned sequentially (or via a chunked
/// stream source).
pub(crate) fn open_parallel_input(path: &Path) -> Option<Arc<FileInput>> {
    if crate::execution::datasource::path_is_compressed(path).unwrap_or(true) {
        return None;
    }
    let input = FileInput::open(path).ok()?;
    ((input.len() as u64) >= parallel_threshold()).then(|| Arc::new(input))
}

pub(crate) fn open_parallel_spooled_input(spool: &crate::common::types::StdinSpool) -> Option<Arc<FileInput>> {
    if spool.is_compressed() || spool.len() < parallel_threshold() {
        return None;
    }
    Some(Arc::new(FileInput::from_spooled_stdin(spool)))
}

/// Ungrouped `COUNT(*)` of a fixed-format file, with an optional pushed WHERE, counted in
/// parallel without building columns.
///
/// On the first pull each worker frames one contiguous range of the file, parsing only the
/// fields of the WHERE, into a mergeable count state. The workers are joined in range order:
/// the first failing range's error is returned and the later workers are cancelled, so an
/// error is never hidden by a later one. Otherwise the merged count is the one output row.
pub(crate) struct ParallelCountStream {
    input: Arc<FileInput>,
    threads: usize,
    schema: LogSchema,
    filter_fields: Vec<usize>,
    predicate: Option<(Formula, Variables, Arc<FunctionRegistry>)>,
    output_name: String,
    memory: MemoryTracker,
    output_schema: BatchSchema,
    consumed: bool,
    /// Output batches not yet returned, each with its memory charge.
    pending: VecDeque<(ColumnBatch, MemoryReservation)>,
    /// The charge of the batch returned last, held until the next pull.
    output_memory: MemoryReservation,
    error_tracker: ErrorTracker,
}

impl ParallelCountStream {
    /// `threads == 0` means one worker per available core.
    pub(crate) fn new(
        input: Arc<FileInput>,
        threads: usize,
        schema: LogSchema,
        filter_fields: Vec<usize>,
        predicate: Option<(Formula, Variables, Arc<FunctionRegistry>)>,
        output_name: String,
        memory: MemoryTracker,
    ) -> Self {
        let threads = crate::execution::types::resolve_threads(threads);
        Self {
            input,
            threads,
            schema,
            filter_fields,
            predicate,
            output_schema: BatchSchema {
                names: vec![output_name.clone()],
                types: vec![ColumnType::Mixed],
            },
            output_name,
            memory,
            consumed: false,
            pending: VecDeque::new(),
            output_memory: MemoryReservation::default(),
            error_tracker: ErrorTracker::default(),
        }
    }

    pub(crate) fn with_error_tracker(mut self, error_tracker: ErrorTracker) -> Self {
        self.error_tracker = error_tracker;
        self
    }

    fn consume(&self) -> StreamResult<Vec<(ColumnBatch, MemoryReservation)>> {
        let Self {
            input,
            schema,
            filter_fields,
            predicate,
            output_name,
            memory,
            ..
        } = self;
        let len = input.len();
        let workers = self.threads.min(len).max(1);
        let point = |index: usize| len / workers * index + index.min(len % workers);
        let cancelled = Arc::new(AtomicBool::new(false));
        let count_range = |worker: usize| -> StreamResult<PartialAggregateState> {
            let reader = FileRangeReader::new(input.clone(), point(worker)..point(worker + 1), cancelled.clone());
            let origin = reader.origin();
            let count = BatchScanOperator::new(
                Box::new(reader),
                schema.clone(),
                vec![],
                filter_fields.clone(),
                predicate.clone(),
            )
            .with_origin(origin)
            .with_error_tracker(self.error_tracker.clone())
            .consume_count()?;
            PartialAggregateState::count_star(count, output_name.clone(), memory.clone())
        };
        let states = std::thread::scope(|scope| {
            let mut first_error = None;
            let mut handles = Vec::with_capacity(workers);
            for worker in 0..workers {
                let count_range = &count_range;
                match std::thread::Builder::new()
                    .name(format!("logq-scan-{worker}"))
                    .spawn_scoped(scope, move || count_range(worker))
                {
                    Ok(handle) => handles.push(handle),
                    Err(error) => {
                        first_error = Some(StreamError::General(format!(
                            "could not start parallel aggregate worker: {error}"
                        )));
                        cancelled.store(true, Ordering::Relaxed);
                        break;
                    }
                }
            }
            // Every started worker is joined here, in range order. Cancellation is set only
            // once an error is chosen, so it never cuts short a range whose count is kept.
            let mut states = Vec::with_capacity(handles.len());
            for handle in handles {
                let result = handle
                    .join()
                    .unwrap_or_else(|_| Err(StreamError::General("parallel scan worker panicked".into())));
                match result {
                    Ok(state) if first_error.is_none() => states.push(state),
                    Ok(_) => {}
                    Err(error) => {
                        first_error.get_or_insert(error);
                        cancelled.store(true, Ordering::Relaxed);
                    }
                }
            }
            match first_error {
                Some(error) => Err(error),
                None => Ok(states),
            }
        })?;
        PartialAggregateState::finish_merged(states, workers, PARALLEL_MERGE_MIN_GROUPS)
    }
}

impl BatchStream for ParallelCountStream {
    fn describe(&self) -> String {
        format!("ParallelCountStream [{} workers]", self.threads)
    }

    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        if !self.consumed {
            self.consumed = true;
            self.pending = self.consume()?.into();
        }
        // Each batch's charge lasts until the next pull, as for a single output batch.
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
        &self.output_schema
    }

    /// The workers run, and are joined, within the first pull.
    fn close(&self) {}
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::position::Position;
    use crate::common::types::Value;
    use crate::execution::batch::{BATCH_SIZE, BatchToRowAdapter};
    use crate::execution::types::{Expression, Relation};
    use crate::syntax::ast::{PathExpr, PathSegment};

    fn count_stream(
        data: &[u8],
        threads: usize,
        format: &str,
        filter_fields: Vec<usize>,
        predicate: Option<(Formula, Variables, Arc<FunctionRegistry>)>,
        memory: &MemoryTracker,
    ) -> ParallelCountStream {
        ParallelCountStream::new(
            Arc::new(FileInput::from_bytes(data).unwrap()),
            threads,
            LogSchema::from_format(format),
            filter_fields,
            predicate,
            "n".into(),
            memory.clone(),
        )
    }

    fn single_count(stream: &mut ParallelCountStream) -> Value {
        let batch = stream.next_batch().unwrap().unwrap();
        assert_eq!(batch.names, ["n"]);
        let value = BatchToRowAdapter::extract_value(&batch.columns[0], 0);
        assert!(stream.next_batch().unwrap().is_none());
        value
    }

    fn squid_lines(rows: usize) -> Vec<u8> {
        (0..rows)
            .map(|i| format!("1 {i:08} host status 0 GET url rfc peer type"))
            .collect::<Vec<_>>()
            .join("\n")
            .into_bytes()
    }

    #[test]
    fn small_gzip_and_missing_files_are_not_parallel_inputs() {
        let dir = tempfile::tempdir().unwrap();
        let small = dir.path().join("small.log");
        std::fs::write(&small, "hello world\n").unwrap();
        assert!(open_parallel_input(&small).is_none());
        assert!(open_parallel_input(&dir.path().join("missing.log")).is_none());

        // Sparse files of the threshold size: plain, then gzip by its magic bytes alone.
        let sized = |name: &str, head: &[u8]| {
            let path = dir.path().join(name);
            std::fs::write(&path, head).unwrap();
            std::fs::OpenOptions::new()
                .write(true)
                .open(&path)
                .unwrap()
                .set_len(PARALLEL_THRESHOLD)
                .unwrap();
            path
        };
        assert!(open_parallel_input(&sized("large.log", b"x")).is_some());
        assert!(open_parallel_input(&sized("large.log.bin", &[0x1f, 0x8b])).is_none());
    }

    #[test]
    fn parallel_framed_count_handles_blank_utf8_and_last_line() {
        let input = "row\n \t\r\n\u{2003}\nother\r\n".repeat(20_000) + "last";
        for threads in [1, 4] {
            let memory = MemoryTracker::new(Some(128 * 1024));
            let mut stream = count_stream(input.as_bytes(), threads, "elb", vec![], None, &memory);
            assert_eq!(single_count(&mut stream), Value::Int(40_001));
            assert_eq!(memory.used(), 0);
        }
    }

    #[test]
    fn parallel_framed_count_of_an_empty_input_is_zero() {
        for threads in [1, 4] {
            let memory = MemoryTracker::default();
            let mut stream = count_stream(b"", threads, "elb", vec![], None, &memory);
            assert_eq!(single_count(&mut stream), Value::Int(0));
        }
    }

    #[test]
    fn parallel_framed_count_propagates_invalid_utf8_and_budget_error() {
        for invalid_utf8 in [true, false] {
            let mut input = b"row\n".repeat(20_000);
            if invalid_utf8 {
                input.push(0xff);
            }
            let memory = MemoryTracker::new(Some(if invalid_utf8 { 128 * 1024 } else { 1 }));
            let mut stream = count_stream(&input, 4, "elb", vec![], None, &memory);
            if invalid_utf8 {
                assert!(matches!(stream.next_batch(), Err(StreamError::Reader(_))));
            } else {
                assert!(matches!(stream.next_batch(), Err(StreamError::MemoryBudgetExceeded)));
            }
            assert!(stream.next_batch().unwrap().is_none());
            assert_eq!(memory.used(), 0);
        }
    }

    #[test]
    fn parallel_framed_count_applies_predicate_in_each_worker() {
        let rows = BATCH_SIZE * 8;
        let first_match = BATCH_SIZE * 3;
        let registry = Arc::new(FunctionRegistry::new());
        let predicate = Formula::Predicate(
            Relation::GreaterEqual,
            Box::new(Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(
                "elapsed".into(),
            )]))),
            Box::new(Expression::Constant(Value::Int(first_match as i64))),
            Position::UNKNOWN,
        );
        for threads in [1, 4] {
            let mut stream = count_stream(
                &squid_lines(rows),
                threads,
                "squid",
                vec![1],
                Some((predicate.clone(), Variables::new(), registry.clone())),
                &MemoryTracker::default(),
            );
            assert_eq!(single_count(&mut stream), Value::Int((rows - first_match) as i64));
        }
    }
}
