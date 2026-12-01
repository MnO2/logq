//! Parallel scans and aggregation.
//!
//! Plain files of at least 16 MiB are memory-mapped and split into newline-aligned tasks;
//! independent JSONL shards are scheduled per file. Workers send batches or partial aggregate
//! states over bounded queues, which the consumer drains in task order, so output order and
//! the first error are those of a sequential scan. Partial COUNT/SUM/AVG states are merged in
//! task order (see `batch_groupby.rs`).

#[cfg(test)]
use crate::common::types::Value;
use crate::common::types::Variables;
use crate::execution::batch::*;
use crate::execution::batch_groupby::{
    BatchGroupByOperator, PARALLEL_MERGE_MIN_GROUPS, PartialAggregateState, output_names, run_parallel,
};
use crate::execution::batch_scan::BatchScanOperator;
use crate::execution::field_analysis::JsonProjection;
use crate::execution::log_schema::LogSchema;
use crate::execution::memory::{MemoryReservation, MemoryTracker, estimate_batch};
#[cfg(test)]
use crate::execution::types::{AvgAggregate, CountAggregate, MaxAggregate, MinAggregate, SumAggregate};
use crate::execution::types::{CreateStreamError, Formula, NamedAggregate, StreamError, StreamResult};
use crate::functions::FunctionRegistry;
use crate::syntax::ast::PathExpr;
use memmap2::MmapOptions;
#[cfg(test)]
use ordered_float::OrderedFloat;
#[cfg(test)]
use rayon::prelude::*;
use std::cell::RefCell;
#[cfg(test)]
use std::cmp;
use std::collections::VecDeque;
use std::fs::File;
use std::io::{self, BufRead, BufReader, Read};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::thread::JoinHandle;

pub(crate) const PARALLEL_THRESHOLD: u64 = 16 * 1024 * 1024; // 16MB
const PARALLEL_QUEUE_CAPACITY: usize = 2;
const PARALLEL_TASK_BYTES: usize = 256 * 1024;
const MMAP_READ_WINDOW: usize = 1024 * 1024;

#[path = "json_gzip.rs"]
pub mod gzip_probe;

#[cfg(feature = "bench-internals")]
pub mod probe {
    use super::*;

    pub struct JsonParallelProbeConfig {
        pub threads: usize,
        pub sum_field: Option<String>,
        pub task_bytes: Option<usize>,
        pub buffered: bool,
        pub instrument_workers: bool,
    }

    #[derive(Debug, serde::Serialize)]
    pub struct WorkerProbeReport {
        pub worker: usize,
        pub tasks: u64,
        pub busy_ns: u64,
        pub send_wait_ns: u64,
        pub input_wait_ns: u64,
    }

    #[derive(Debug, serde::Serialize)]
    pub struct JsonParallelProbeReport {
        pub count: i32,
        pub sum: Option<f32>,
        pub elapsed_ns: u64,
        pub workers_used: usize,
        pub tasks_scheduled: usize,
        pub workers: Vec<WorkerProbeReport>,
    }

    pub fn profile_json_parallel(
        path: &Path,
        config: JsonParallelProbeConfig,
    ) -> Result<JsonParallelProbeReport, Box<dyn std::error::Error>> {
        use crate::common::types::Value;
        use crate::execution::types::{Aggregate, CountAggregate, Expression, Named, SumAggregate};
        use crate::syntax::ast::PathSegment;
        if config.task_bytes == Some(0) {
            return Err("task size must be positive".into());
        }
        if config.buffered && (config.threads != 1 || config.task_bytes.is_some()) {
            return Err("buffered control requires one thread and range policy".into());
        }
        let file = File::open(path)?;
        let empty = file.metadata()?.len() == 0;
        // Diagnostic inputs must remain immutable until this function returns.
        let mmap = if config.buffered || empty {
            None
        } else {
            Some(unsafe { MmapOptions::new().map(&file)? })
        };
        let start = std::time::Instant::now();
        let fields: Vec<_> = config.sum_field.iter().cloned().collect();
        let mut aggregates = vec![NamedAggregate::new(
            Aggregate::Count(CountAggregate::new(), Named::Star),
            Some("count".into()),
        )];
        if let Some(field) = &config.sum_field {
            aggregates.push(NamedAggregate::new(
                Aggregate::Sum(
                    SumAggregate::new(),
                    Named::Expression(
                        Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(field.clone())])),
                        None,
                    ),
                ),
                Some("sum".into()),
            ));
        }
        let mut timings = None;
        let mut workers_used = 0;
        let mut tasks_scheduled = 0;
        let mut grouped: Box<dyn BatchStream> = if let Some(mmap) = mmap {
            let mut scan = if let Some(task_bytes) = config.task_bytes {
                let mmap = Arc::new(mmap);
                let tasks = mmap.len().div_ceil(task_bytes);
                let threads = if config.threads == 0 {
                    std::thread::available_parallelism().map_or(1, usize::from)
                } else {
                    config.threads
                };
                let schema = BatchSchema {
                    names: fields.clone(),
                    types: vec![ColumnType::Mixed; fields.len()],
                };
                ParallelBatchStream::spawn_tasks(threads.min(tasks), tasks, schema, None, move |task, cancelled| {
                    let range = ParallelBatchStream::aligned_range(
                        &mmap,
                        task.saturating_mul(task_bytes),
                        (task + 1).saturating_mul(task_bytes),
                    );
                    Box::new(crate::execution::json_batch_scan::JsonBatchScanOperator::new(
                        Box::new(MmapRangeReader {
                            mmap: mmap.clone(),
                            range,
                            cancelled,
                        }),
                        fields.clone(),
                    ))
                })?
            } else {
                ParallelBatchStream::new_json(mmap, config.threads, fields, None)?
            };
            if config.instrument_workers {
                let count = scan.pending.borrow().as_ref().map_or(0, |pending| pending.count);
                let metrics = Arc::new(
                    (0..count)
                        .map(|_| Arc::new(WorkerTiming::default()))
                        .collect::<Vec<_>>(),
                );
                scan.worker_timings = Some(metrics.clone());
                timings = Some(metrics);
            }
            let aggregate = scan.into_aggregate(
                vec![],
                aggregates,
                Variables::new(),
                Arc::new(FunctionRegistry::new()),
                MemoryTracker::default(),
            );
            if let Some(pending) = aggregate.scan.pending.borrow().as_ref() {
                workers_used = pending.count;
                tasks_scheduled = pending.tasks;
            }
            Box::new(aggregate)
        } else {
            Box::new(BatchGroupByOperator::new(
                Box::new(crate::execution::json_batch_scan::JsonBatchScanOperator::new(
                    Box::new(BufReader::with_capacity(64 * 1024, file)),
                    fields,
                )),
                vec![],
                aggregates,
                Variables::new(),
                Arc::new(FunctionRegistry::new()),
            ))
        };
        let batch = grouped.next_batch()?.ok_or("ungrouped aggregate returned no output")?;
        let count = match BatchToRowAdapter::extract_value(&batch.columns[0], 0) {
            Value::Int(value) => value,
            _ => return Err("COUNT returned a non-integral value".into()),
        };
        let sum = if config.sum_field.is_some() {
            match BatchToRowAdapter::extract_value(&batch.columns[1], 0) {
                Value::Float(value) => Some(value.0),
                Value::Null => None,
                _ => return Err("SUM returned an unexpected value".into()),
            }
        } else {
            None
        };
        drop(batch);
        if grouped.next_batch()?.is_some() {
            return Err("ungrouped aggregate returned multiple outputs".into());
        }
        drop(grouped);
        let elapsed_ns = start.elapsed().as_nanos() as u64;
        let workers = timings
            .into_iter()
            .flat_map(|timings| {
                timings
                    .iter()
                    .enumerate()
                    .map(|(worker, timing)| {
                        let elapsed = timing.elapsed_ns.load(AtomicOrdering::Relaxed);
                        let send_wait_ns = timing.send_wait_ns.load(AtomicOrdering::Relaxed);
                        WorkerProbeReport {
                            worker,
                            tasks: timing.tasks.load(AtomicOrdering::Relaxed),
                            busy_ns: elapsed.saturating_sub(send_wait_ns),
                            send_wait_ns,
                            input_wait_ns: 0,
                        }
                    })
                    .collect::<Vec<_>>()
            })
            .collect();
        Ok(JsonParallelProbeReport {
            count,
            sum,
            elapsed_ns,
            workers_used,
            tasks_scheduled,
            workers,
        })
    }
}

/// A reader over one newline-aligned range of a shared mapping. Cancellation is
/// checked while reading, including when a selective filter emits no batches.
struct MmapRangeReader {
    mmap: Arc<memmap2::Mmap>,
    range: Range<usize>,
    cancelled: Arc<AtomicBool>,
}

impl Read for MmapRangeReader {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        let input = self.fill_buf()?;
        let len = output.len().min(input.len());
        output[..len].copy_from_slice(&input[..len]);
        self.consume(len);
        Ok(len)
    }
}

impl BufRead for MmapRangeReader {
    fn fill_buf(&mut self) -> io::Result<&[u8]> {
        if self.cancelled.load(AtomicOrdering::Relaxed) {
            return Ok(&[]);
        }
        let end = self.range.start.saturating_add(MMAP_READ_WINDOW).min(self.range.end);
        Ok(&self.mmap[self.range.start..end])
    }

    fn consume(&mut self, amount: usize) {
        self.range.start += amount.min(self.range.len());
    }
}

/// File tasks open their input only when an active worker first pulls it. This
/// bounds open files and independent gzip decoders by the worker count.
struct JsonFileScan {
    path: PathBuf,
    schema: BatchSchema,
    projection: JsonProjection,
    cancelled: Arc<AtomicBool>,
    stream: Option<crate::execution::json_batch_scan::JsonBatchScanOperator>,
}

struct CancellableReader {
    reader: Box<dyn Read>,
    cancelled: Arc<AtomicBool>,
}

impl Read for CancellableReader {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        if self.cancelled.load(AtomicOrdering::Relaxed) {
            return Ok(0);
        }
        self.reader.read(output)
    }
}

impl BatchStream for JsonFileScan {
    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        if self.cancelled.load(AtomicOrdering::Relaxed) {
            return Ok(None);
        }
        if self.stream.is_none() {
            let reader = crate::execution::datasource::open_path(&self.path)
                .map_err(|_| StreamError::Get(CreateStreamError::Io))?;
            self.stream = Some(crate::execution::json_batch_scan::JsonBatchScanOperator::new_projected(
                Box::new(BufReader::with_capacity(
                    64 * 1024,
                    CancellableReader {
                        reader,
                        cancelled: self.cancelled.clone(),
                    },
                )),
                self.projection.clone(),
            ));
        }
        self.stream.as_mut().unwrap().next_batch()
    }

    fn schema(&self) -> &BatchSchema {
        &self.schema
    }

    fn close(&self) {
        if let Some(stream) = &self.stream {
            stream.close();
        }
    }
}

enum ScanMessage {
    Batch(ColumnBatch, MemoryReservation),
    Partial(Box<PartialAggregateState>),
    TaskFinished,
    Finished(StreamResult<()>),
}

#[cfg(feature = "bench-internals")]
#[derive(Default)]
struct WorkerTiming {
    tasks: std::sync::atomic::AtomicU64,
    elapsed_ns: std::sync::atomic::AtomicU64,
    send_wait_ns: std::sync::atomic::AtomicU64,
    input_wait_ns: std::sync::atomic::AtomicU64,
}

// The normal build retains the original channel type and send calls exactly.
#[cfg(not(feature = "bench-internals"))]
type WorkerSender = SyncSender<ScanMessage>;

#[cfg(feature = "bench-internals")]
struct WorkerSender {
    sender: SyncSender<ScanMessage>,
    timing: Option<Arc<WorkerTiming>>,
}

#[cfg(feature = "bench-internals")]
impl WorkerSender {
    fn send(&self, message: ScanMessage) -> Result<(), mpsc::SendError<ScanMessage>> {
        let start = self.timing.as_ref().map(|_| std::time::Instant::now());
        let result = self.sender.send(message);
        if let (Some(start), Some(timing)) = (start, &self.timing) {
            timing
                .send_wait_ns
                .fetch_add(start.elapsed().as_nanos() as u64, AtomicOrdering::Relaxed);
        }
        result
    }
}

struct AggregateSpec {
    keys: Vec<PathExpr>,
    aggregates: Vec<NamedAggregate>,
    variables: Variables,
    registry: Arc<FunctionRegistry>,
}

type ScanFactory = dyn Fn(usize, Arc<AtomicBool>) -> Box<dyn BatchStream> + Send + Sync;
type CountFactory = dyn Fn(usize, Arc<AtomicBool>) -> StreamResult<i64> + Send + Sync;

struct PendingWorkers {
    count: usize,
    tasks: usize,
    make_stream: Arc<ScanFactory>,
    make_aggregate_stream: Option<Arc<ScanFactory>>,
    count_rows: Option<(String, Arc<CountFactory>)>,
}

/// Parallel scan with bounded per-worker queues, drained in small task order.
/// At most (queue capacity + one producer batch) per worker is retained, in
/// addition to the batch held by the consumer and scanner scratch buffers.
pub(crate) struct ParallelBatchStream {
    receivers: RefCell<VecDeque<Receiver<ScanMessage>>>,
    workers: RefCell<Vec<JoinHandle<()>>>,
    pending: RefCell<Option<PendingWorkers>>,
    cancelled: Arc<AtomicBool>,
    schema: BatchSchema,
    remaining: Option<usize>,
    memory: MemoryTracker,
    aggregate: Option<Arc<AggregateSpec>>,
    #[cfg(feature = "bench-internals")]
    worker_timings: Option<Arc<Vec<Arc<WorkerTiming>>>>,
}

impl ParallelBatchStream {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        mmap: memmap2::Mmap,
        num_threads: usize,
        schema: LogSchema,
        projected_fields: Vec<usize>,
        filter_field_indices: Vec<usize>,
        pushed_predicate: Option<(Formula, Variables, Arc<FunctionRegistry>)>,
        row_limit: Option<usize>,
    ) -> io::Result<Self> {
        let batch_schema = BatchSchema {
            names: projected_fields
                .iter()
                .map(|&index| schema.field_name(index).to_string())
                .collect(),
            types: projected_fields
                .iter()
                .map(|&index| crate::execution::batch_scan::datatype_to_column_type(&schema.field_type(index)))
                .collect(),
        };
        Self::from_mmap(mmap, num_threads, batch_schema, row_limit, move |reader| {
            Box::new(BatchScanOperator::new(
                Box::new(reader),
                schema.clone(),
                projected_fields.clone(),
                filter_field_indices.clone(),
                pushed_predicate.clone(),
            ))
        })
    }

    #[cfg(any(test, feature = "bench-internals"))]
    pub(crate) fn new_json(
        mmap: memmap2::Mmap,
        num_threads: usize,
        fields: Vec<String>,
        row_limit: Option<usize>,
    ) -> io::Result<Self> {
        Self::new_json_projected(mmap, num_threads, JsonProjection::from_roots(fields), row_limit)
    }

    pub(crate) fn new_json_projected(
        mmap: memmap2::Mmap,
        num_threads: usize,
        projection: JsonProjection,
        row_limit: Option<usize>,
    ) -> io::Result<Self> {
        let batch_schema = BatchSchema {
            names: projection.names().to_vec(),
            types: vec![ColumnType::Mixed; projection.names().len()],
        };
        Self::from_mmap(mmap, num_threads, batch_schema, row_limit, move |reader| {
            Box::new(crate::execution::json_batch_scan::JsonBatchScanOperator::new_projected(
                Box::new(reader),
                projection.clone(),
            ))
        })
    }

    #[cfg(test)]
    pub(crate) fn new_json_files(paths: Vec<PathBuf>, num_threads: usize, fields: Vec<String>) -> io::Result<Self> {
        Self::new_json_files_projected(paths, num_threads, JsonProjection::from_roots(fields))
    }

    /// Run complete JSON pipelines across files, including shards below the
    /// mmap threshold and independent gzip inputs. File order is task order;
    /// the existing bounded queues merge each file's partial state in that order.
    pub(crate) fn new_json_files_projected(
        paths: Vec<PathBuf>,
        num_threads: usize,
        projection: JsonProjection,
    ) -> io::Result<Self> {
        let schema = BatchSchema {
            types: vec![ColumnType::Mixed; projection.names().len()],
            names: projection.names().to_vec(),
        };
        let threads = if num_threads == 0 {
            std::thread::available_parallelism().map_or(1, usize::from)
        } else {
            num_threads
        };
        Self::spawn_tasks(
            threads.min(paths.len()),
            paths.len(),
            schema.clone(),
            None,
            move |task, cancelled| {
                Box::new(JsonFileScan {
                    path: paths[task].clone(),
                    schema: schema.clone(),
                    projection: projection.clone(),
                    cancelled,
                    stream: None,
                })
            },
        )
    }

    /// Framing-only ungrouped COUNT(*) keeps i64 partial counts in workers.
    /// A pushed predicate still parses its required fields in each worker.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new_count(
        mmap: memmap2::Mmap,
        num_threads: usize,
        schema: LogSchema,
        filter_field_indices: Vec<usize>,
        pushed_predicate: Option<(Formula, Variables, Arc<FunctionRegistry>)>,
        output_name: String,
        registry: Arc<FunctionRegistry>,
        memory: MemoryTracker,
    ) -> io::Result<ParallelAggregateStream> {
        let mmap = Arc::new(mmap);
        let threads = if num_threads == 0 {
            std::thread::available_parallelism().map_or(1, usize::from)
        } else {
            num_threads
        };
        let workers = threads.min(mmap.len());
        let mut stream = Self::spawn_tasks(
            workers,
            workers,
            BatchSchema {
                names: vec![],
                types: vec![],
            },
            None,
            |_, _| unreachable!("framed COUNT uses its count factory"),
        )?;
        if let Some(pending) = stream.pending.get_mut() {
            pending.count_rows = Some((
                output_name.clone(),
                Arc::new(move |worker, cancelled| {
                    let point = |index: usize| mmap.len() / workers * index + index.min(mmap.len() % workers);
                    let range = Self::aligned_range(&mmap, point(worker), point(worker + 1));
                    let reader = MmapRangeReader {
                        mmap: mmap.clone(),
                        range,
                        cancelled,
                    };
                    BatchScanOperator::new(
                        Box::new(reader),
                        schema.clone(),
                        vec![],
                        filter_field_indices.clone(),
                        pushed_predicate.clone(),
                    )
                    .consume_count()
                }),
            ));
        }
        use crate::execution::types::{Aggregate, CountAggregate, Named};
        Ok(stream.into_aggregate(
            vec![],
            vec![NamedAggregate::new(
                Aggregate::Count(CountAggregate::new(), Named::Star),
                Some(output_name),
            )],
            Variables::new(),
            registry,
            memory,
        ))
    }

    /// Byte-grid tasks find their own adjacent newline boundaries lazily. No
    /// whole-file line index or queue of all tasks is retained. A line crossing
    /// several grid cells belongs to its first cell; later cells are empty.
    fn aligned_range(data: &[u8], start: usize, end: usize) -> Range<usize> {
        let start = start.min(data.len());
        let end = end.min(data.len());
        if start >= end {
            return end..end;
        }
        // Only a line beginning inside this cell belongs to this task. Search
        // locally first: otherwise each empty cell inside one very long line
        // rescans its entire remaining suffix, making framing quadratic.
        let start = if start == 0 {
            0
        } else if let Some(position) = memchr::memchr(b'\n', &data[start - 1..end - 1]) {
            start + position
        } else {
            return end..end;
        };
        let end = if end == data.len() {
            end
        } else {
            memchr::memchr(b'\n', &data[end - 1..]).map_or(data.len(), |position| end + position)
        };
        start..end
    }

    fn from_mmap<F>(
        mmap: memmap2::Mmap,
        num_threads: usize,
        schema: BatchSchema,
        row_limit: Option<usize>,
        make_scanner: F,
    ) -> io::Result<Self>
    where
        F: Fn(MmapRangeReader) -> Box<dyn BatchStream> + Send + Sync + 'static,
    {
        let mmap = Arc::new(mmap);
        let threads = if num_threads == 0 {
            std::thread::available_parallelism().map_or(1, usize::from)
        } else {
            num_threads
        };
        let workers = threads.min(mmap.len()).max(1);
        let task_bytes = mmap.len().div_ceil(workers).clamp(1, PARALLEL_TASK_BYTES);
        let tasks = mmap.len().div_ceil(task_bytes);
        let workers = workers.min(tasks);
        let make_scanner = Arc::new(make_scanner);
        let scan_mmap = mmap.clone();
        let scan_factory = make_scanner.clone();
        let mut stream = Self::spawn_tasks(workers, tasks, schema, row_limit, move |task, cancelled| {
            let range = Self::aligned_range(&scan_mmap, task * task_bytes, (task + 1) * task_bytes);
            scan_factory(MmapRangeReader {
                mmap: scan_mmap.clone(),
                range,
                cancelled,
            })
        })?;
        if let Some(pending) = stream.pending.get_mut() {
            // An aggregate drains a whole range without sending row batches,
            // so its workers can retain one state each and run concurrently.
            pending.make_aggregate_stream = Some(Arc::new(move |worker, cancelled| {
                let point = |index: usize| mmap.len() / workers * index + index.min(mmap.len() % workers);
                let range = Self::aligned_range(&mmap, point(worker), point(worker + 1));
                make_scanner(MmapRangeReader {
                    mmap: mmap.clone(),
                    range,
                    cancelled,
                })
            }));
        }
        Ok(stream)
    }

    #[cfg(test)]
    fn spawn_workers<F>(
        num_workers: usize,
        schema: BatchSchema,
        row_limit: Option<usize>,
        make_stream: F,
    ) -> io::Result<Self>
    where
        F: Fn(usize, Arc<AtomicBool>) -> Box<dyn BatchStream> + Send + Sync + 'static,
    {
        Self::spawn_tasks(num_workers, num_workers, schema, row_limit, make_stream)
    }

    fn spawn_tasks<F>(
        num_workers: usize,
        num_tasks: usize,
        schema: BatchSchema,
        row_limit: Option<usize>,
        make_stream: F,
    ) -> io::Result<Self>
    where
        F: Fn(usize, Arc<AtomicBool>) -> Box<dyn BatchStream> + Send + Sync + 'static,
    {
        let stream = Self {
            receivers: RefCell::new(VecDeque::new()),
            workers: RefCell::new(Vec::new()),
            pending: RefCell::new(None),
            cancelled: Arc::new(AtomicBool::new(false)),
            schema,
            remaining: row_limit,
            memory: MemoryTracker::default(),
            aggregate: None,
            #[cfg(feature = "bench-internals")]
            worker_timings: None,
        };
        if row_limit == Some(0) {
            return Ok(stream);
        }
        *stream.pending.borrow_mut() = Some(PendingWorkers {
            count: num_workers,
            tasks: num_tasks,
            make_stream: Arc::new(make_stream),
            make_aggregate_stream: None,
            count_rows: None,
        });
        Ok(stream)
    }

    pub(crate) fn with_memory_tracker(mut self, memory: MemoryTracker) -> Self {
        self.memory = memory;
        self
    }

    /// Scan one contiguous range per worker (the aggregate split) instead of many small
    /// tasks, so a worker-local operator — a bounded top-N heap — warms up once per worker
    /// and not once per 256 KiB task: over gradually increasing sort keys, every small task
    /// would otherwise re-admit most of its rows. Inputs whose tasks are their natural parts
    /// (one per shard) are unchanged.
    pub(crate) fn into_worker_ranges(mut self) -> Self {
        assert!(
            self.workers.borrow().is_empty(),
            "the task split must be chosen before scanning"
        );
        if let Some(pending) = self.pending.get_mut() {
            if let Some(factory) = pending.make_aggregate_stream.take() {
                pending.make_stream = factory;
                pending.tasks = pending.count;
            }
        }
        self
    }

    /// Install worker-local filter/projection operators before the first pull.
    pub(crate) fn map_workers<F>(mut self, output_schema: BatchSchema, wrapper: F) -> Self
    where
        F: Fn(Box<dyn BatchStream>) -> Box<dyn BatchStream> + Send + Sync + 'static,
    {
        assert!(
            self.workers.borrow().is_empty(),
            "worker transforms must be installed before scanning"
        );
        if let Some(pending) = self.pending.get_mut().take() {
            let wrapper = Arc::new(wrapper);
            let aggregate_wrapper = wrapper.clone();
            *self.pending.get_mut() = Some(PendingWorkers {
                count: pending.count,
                tasks: pending.tasks,
                count_rows: pending.count_rows,
                make_stream: Arc::new(move |task, cancelled| wrapper((pending.make_stream)(task, cancelled))),
                make_aggregate_stream: pending.make_aggregate_stream.map(|factory| {
                    Arc::new(move |worker, cancelled| aggregate_wrapper(factory(worker, cancelled))) as Arc<ScanFactory>
                }),
            });
        }
        self.schema = output_schema;
        self
    }

    pub(crate) fn into_aggregate(
        mut self,
        keys: Vec<PathExpr>,
        aggregates: Vec<NamedAggregate>,
        variables: Variables,
        registry: Arc<FunctionRegistry>,
        memory: MemoryTracker,
    ) -> ParallelAggregateStream {
        assert!(
            self.workers.borrow().is_empty(),
            "aggregation must be installed before scanning"
        );
        assert!(
            BatchGroupByOperator::supports_parallel(&keys, &aggregates),
            "non-mergeable parallel aggregation"
        );
        let names = output_names(&keys, &aggregates);
        let schema = BatchSchema {
            types: vec![ColumnType::Mixed; names.len()],
            names,
        };
        let mut collect = false;
        let mut threads = 1;
        if let Some(pending) = self.pending.get_mut() {
            if let Some(factory) = pending.make_aggregate_stream.take() {
                pending.make_stream = factory;
                pending.tasks = pending.count;
            }
            collect = pending.tasks <= pending.count;
            threads = pending.count;
        }
        self.memory = memory;
        self.remaining = None;
        self.aggregate = Some(Arc::new(AggregateSpec {
            keys,
            aggregates,
            variables,
            registry,
        }));
        ParallelAggregateStream {
            scan: self,
            schema,
            consumed: false,
            output_memory: MemoryReservation::default(),
            pending: VecDeque::new(),
            collect,
            threads,
            parallel_merge_min_groups: PARALLEL_MERGE_MIN_GROUPS,
            top_n_prune: None,
        }
    }

    fn start_workers(&mut self) -> io::Result<()> {
        let Some(pending) = self.pending.borrow_mut().take() else {
            return Ok(());
        };
        for worker in 0..pending.count {
            let (sender, receiver) = mpsc::sync_channel(PARALLEL_QUEUE_CAPACITY);
            #[cfg(feature = "bench-internals")]
            let sender = WorkerSender {
                sender,
                timing: self.worker_timings.as_ref().map(|timings| timings[worker].clone()),
            };
            let make_stream = pending.make_stream.clone();
            let cancelled = self.cancelled.clone();
            let memory = self.memory.clone();
            let aggregate = self.aggregate.clone();
            let tasks = pending.tasks;
            let count = pending.count;
            let count_rows = pending.count_rows.clone();
            let handle = std::thread::Builder::new()
                .name(format!("logq-scan-{worker}"))
                .spawn(move || {
                    #[cfg(feature = "bench-internals")]
                    let start = sender.timing.as_ref().map(|_| std::time::Instant::now());
                    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        for task in (worker..tasks).step_by(count) {
                            if cancelled.load(AtomicOrdering::Relaxed) {
                                break;
                            }
                            #[cfg(feature = "bench-internals")]
                            if let Some(timing) = &sender.timing {
                                timing.tasks.fetch_add(1, AtomicOrdering::Relaxed);
                            }
                            if let Some((name, factory)) = count_rows.as_ref() {
                                let count = factory(task, cancelled.clone())?;
                                let state = PartialAggregateState::count_star(count, name.clone(), memory.clone())?;
                                if cancelled.load(AtomicOrdering::Relaxed)
                                    || sender.send(ScanMessage::Partial(Box::new(state))).is_err()
                                {
                                    break;
                                }
                            } else {
                                let scanner = make_stream(task, cancelled.clone());
                                Self::run_worker(scanner, &sender, &cancelled, &memory, aggregate.as_deref())?;
                            }
                            if cancelled.load(AtomicOrdering::Relaxed)
                                || sender.send(ScanMessage::TaskFinished).is_err()
                            {
                                break;
                            }
                        }
                        Ok(())
                    }))
                    .unwrap_or_else(|_| Err(StreamError::General("parallel scan worker panicked".into())));
                    if !cancelled.load(AtomicOrdering::Relaxed) {
                        let _ = sender.send(ScanMessage::Finished(result));
                    }
                    #[cfg(feature = "bench-internals")]
                    if let (Some(start), Some(timing)) = (start, &sender.timing) {
                        timing
                            .elapsed_ns
                            .store(start.elapsed().as_nanos() as u64, AtomicOrdering::Relaxed);
                    }
                })?;
            self.receivers.borrow_mut().push_back(receiver);
            self.workers.borrow_mut().push(handle);
        }
        Ok(())
    }

    fn run_worker(
        mut scanner: Box<dyn BatchStream>,
        sender: &WorkerSender,
        cancelled: &AtomicBool,
        memory: &MemoryTracker,
        aggregate: Option<&AggregateSpec>,
    ) -> StreamResult<()> {
        if let Some(spec) = aggregate {
            if cancelled.load(AtomicOrdering::Relaxed) {
                return Ok(());
            }
            let state = BatchGroupByOperator::new(
                scanner,
                spec.keys.clone(),
                spec.aggregates.clone(),
                spec.variables.clone(),
                spec.registry.clone(),
            )
            .with_memory_tracker(memory.clone())
            .consume_partial()?;
            if !cancelled.load(AtomicOrdering::Relaxed) {
                let _ = sender.send(ScanMessage::Partial(Box::new(state)));
            }
            return Ok(());
        }
        while !cancelled.load(AtomicOrdering::Relaxed) {
            let Some(batch) = scanner.next_batch()? else {
                break;
            };
            let mut reservation = MemoryReservation::new(memory.clone());
            if reservation.is_enabled() {
                reservation.add(estimate_batch(&batch))?;
            }
            if cancelled.load(AtomicOrdering::Relaxed) || sender.send(ScanMessage::Batch(batch, reservation)).is_err() {
                break;
            }
        }
        Ok(())
    }

    fn stop(&self) {
        self.cancelled.store(true, AtomicOrdering::Relaxed);
        self.pending.borrow_mut().take();
        // Disconnect every queue before joining: a later chunk may be blocked
        // behind its full queue while the consumer is still in an earlier one.
        self.receivers.borrow_mut().clear();
        for worker in self.workers.borrow_mut().drain(..) {
            let _ = worker.join();
        }
    }
}

impl BatchStream for ParallelBatchStream {
    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        if let Err(error) = self.start_workers() {
            self.stop();
            return Err(StreamError::General(format!(
                "could not start parallel scan worker: {error}"
            )));
        }
        loop {
            let message = self.receivers.borrow().front().map(Receiver::recv);
            match message {
                Some(Ok(ScanMessage::Batch(mut batch, _reservation))) => {
                    if let Some(remaining) = self.remaining {
                        let active = batch.selection.count_active(batch.len);
                        if active >= remaining {
                            if active > remaining {
                                let mut selected = crate::simd::bitmap::Bitmap::all_unset(batch.len);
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
                                batch.selection = crate::simd::selection::SelectionVector::Bitmap(selected);
                            }
                            self.remaining = Some(0);
                            self.stop();
                        } else {
                            self.remaining = Some(remaining - active);
                        }
                    }
                    return Ok(Some(batch));
                }
                Some(Ok(ScanMessage::TaskFinished)) => {
                    let mut receivers = self.receivers.borrow_mut();
                    let receiver = receivers.pop_front().unwrap();
                    receivers.push_back(receiver);
                }
                Some(Ok(ScanMessage::Finished(Ok(())))) => {
                    self.receivers.borrow_mut().pop_front();
                }
                Some(Ok(ScanMessage::Finished(Err(error)))) => {
                    self.stop();
                    return Err(error);
                }
                Some(Ok(ScanMessage::Partial(_))) => {
                    self.stop();
                    return Err(StreamError::General(
                        "partial aggregation requires its merge consumer".into(),
                    ));
                }
                Some(Err(_)) => {
                    self.stop();
                    return Err(StreamError::General(
                        "parallel scan worker disconnected without completing".into(),
                    ));
                }
                None => {
                    self.stop();
                    return Ok(None);
                }
            }
        }
    }

    fn schema(&self) -> &BatchSchema {
        &self.schema
    }
    fn close(&self) {
        self.stop();
    }
}

impl Drop for ParallelBatchStream {
    fn drop(&mut self) {
        self.stop();
    }
}

/// With an `ORDER BY … LIMIT` consumer directly above, prune each merged GROUP BY output
/// batch to the first `limit` rows of the batch's own stable sort, in parallel.
pub(crate) struct TopNPruneSpec {
    pub(crate) sort_columns: Vec<PathExpr>,
    pub(crate) orderings: Vec<crate::execution::types::Ordering>,
    pub(crate) limit: usize,
}

/// Worker-local aggregation sends mergeable states, preserving SUM/AVG f64
/// accumulators until the final result is produced on the consumer thread.
///
/// When every worker sends one state (no more tasks than workers), the consumer keeps all
/// of them and merges them at once (`PartialAggregateState::finish_merged`), in parallel
/// partitions when they hold many groups; the output may then come in several batches, in
/// order. Otherwise it merges each state as it arrives, so that only the merged state and
/// the queued states are retained.
pub(crate) struct ParallelAggregateStream {
    scan: ParallelBatchStream,
    schema: BatchSchema,
    consumed: bool,
    output_memory: MemoryReservation,
    /// Output batches not yet returned, each with its memory charge.
    pending: VecDeque<(ColumnBatch, MemoryReservation)>,
    collect: bool,
    threads: usize,
    parallel_merge_min_groups: usize,
    top_n_prune: Option<TopNPruneSpec>,
}

impl ParallelAggregateStream {
    #[cfg(test)]
    pub(crate) fn with_parallel_merge_min_groups(mut self, groups: usize) -> Self {
        self.parallel_merge_min_groups = groups;
        self
    }

    pub(crate) fn with_top_n_prune(mut self, spec: TopNPruneSpec) -> Self {
        self.top_n_prune = Some(spec);
        self
    }

    /// Replace each merged output batch by the first `limit` rows of the batch's own stable
    /// sort, in parallel. The batches stay in task order and a pruned batch keeps tied rows
    /// in batch order, so the `ORDER BY … LIMIT` consumer's bounded heap over the pruned
    /// batches returns exactly the rows of the sequential plan (`topN_flatten` in
    /// `lean/Logq/Sort.lean`). A batch at most `limit` long passes through unsorted, which
    /// the consumer's heap accepts just the same.
    fn prune_top_n(
        &self,
        batches: Vec<(ColumnBatch, MemoryReservation)>,
    ) -> StreamResult<Vec<(ColumnBatch, MemoryReservation)>> {
        let Some(spec) = &self.top_n_prune else {
            return Ok(batches);
        };
        if batches.len() <= 1 {
            return Ok(batches);
        }
        let memory = self.scan.memory.clone();
        let schema = self.schema.clone();
        let pruned = run_parallel(self.threads, batches, |_, (batch, reservation)| {
            if batch.len <= spec.limit {
                return Ok(vec![(batch, reservation)]);
            }
            let mut operator = crate::execution::batch_orderby::BatchOrderByOperator::new_top_n(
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
            // The input batch's charge and the operator's own are held until here, so the
            // pruned output is never retained uncharged.
            drop(operator);
            drop(reservation);
            Ok(kept)
        })?;
        Ok(pruned.into_iter().flatten().collect())
    }

    fn consume(&mut self) -> StreamResult<Vec<(ColumnBatch, MemoryReservation)>> {
        self.scan
            .start_workers()
            .map_err(|error| StreamError::General(format!("could not start parallel aggregate worker: {error}")))?;
        let mut merged: Option<PartialAggregateState> = None;
        let mut states = Vec::new();
        loop {
            let message = self.scan.receivers.borrow().front().map(Receiver::recv);
            match message {
                Some(Ok(ScanMessage::Partial(state))) => {
                    if self.collect {
                        states.push(*state);
                    } else if let Some(merged) = merged.as_mut() {
                        merged.merge(*state)?;
                    } else {
                        merged = Some(*state);
                    }
                }
                Some(Ok(ScanMessage::TaskFinished)) => {
                    let mut receivers = self.scan.receivers.borrow_mut();
                    let receiver = receivers.pop_front().unwrap();
                    receivers.push_back(receiver);
                }
                Some(Ok(ScanMessage::Finished(Ok(())))) => {
                    self.scan.receivers.borrow_mut().pop_front();
                }
                Some(Ok(ScanMessage::Finished(Err(error)))) => return Err(error),
                Some(Ok(ScanMessage::Batch(_, _))) => {
                    return Err(StreamError::General(
                        "aggregate worker emitted unaggregated rows".into(),
                    ));
                }
                Some(Err(_)) => {
                    return Err(StreamError::General(
                        "parallel aggregate worker disconnected without completing".into(),
                    ));
                }
                None => break,
            }
        }
        self.scan.stop();
        states.extend(merged);
        if states.is_empty() {
            let spec = self.scan.aggregate.as_ref().unwrap();
            states.push(
                BatchGroupByOperator::new(
                    Box::new(PrecomputedBatchStream::new(vec![], self.scan.schema.clone())),
                    spec.keys.clone(),
                    spec.aggregates.clone(),
                    spec.variables.clone(),
                    spec.registry.clone(),
                )
                .with_memory_tracker(self.scan.memory.clone())
                .consume_partial()?,
            );
        }
        let batches = PartialAggregateState::finish_merged(states, self.threads, self.parallel_merge_min_groups)?;
        self.prune_top_n(batches)
    }
}

impl BatchStream for ParallelAggregateStream {
    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        if !self.consumed {
            self.consumed = true;
            match self.consume() {
                Ok(batches) => self.pending = batches.into(),
                Err(error) => {
                    self.scan.stop();
                    return Err(error);
                }
            }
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
        &self.schema
    }
    fn close(&self) {
        self.scan.close();
    }
}

pub(crate) enum ScanStrategy {
    Mmap(memmap2::Mmap),
    Sequential,
}

pub(crate) fn choose_strategy(path: &Path) -> ScanStrategy {
    if crate::execution::datasource::path_is_gzip(path).unwrap_or(true) {
        return ScanStrategy::Sequential;
    }
    let file_size = path.metadata().map(|m| m.len()).unwrap_or(0);

    if file_size < PARALLEL_THRESHOLD || file_size == 0 {
        return ScanStrategy::Sequential;
    }

    #[cfg(target_pointer_width = "64")]
    {
        if let Ok(mmap) = File::open(path).and_then(|f| unsafe { MmapOptions::new().map(&f) }) {
            return ScanStrategy::Mmap(mmap);
        }
    }

    ScanStrategy::Sequential
}

/// Split a byte slice into chunks along newline boundaries.
#[cfg(test)]
pub(crate) fn split_chunks(data: &[u8], num_chunks: usize) -> Vec<&[u8]> {
    if data.is_empty() || num_chunks == 0 {
        return vec![];
    }

    let chunk_size = data.len() / num_chunks;
    let mut chunks = Vec::with_capacity(num_chunks);
    let mut start = 0;

    for i in 0..num_chunks {
        if start >= data.len() {
            break;
        }

        if i == num_chunks - 1 {
            chunks.push(&data[start..]);
            break;
        }

        let raw_end = cmp::min(start + chunk_size, data.len());

        let end = match data[raw_end..].iter().position(|&b| b == b'\n') {
            Some(pos) => raw_end + pos + 1,
            None => data.len(),
        };

        chunks.push(&data[start..end]);
        start = end;
    }

    while chunks.last().is_some_and(|c| c.is_empty()) {
        chunks.pop();
    }

    chunks
}

#[cfg(test)]
fn collect_results<T>(results: Vec<StreamResult<T>>) -> StreamResult<Vec<T>> {
    let mut collected = Vec::with_capacity(results.len());
    for result in results {
        collected.push(result?);
    }
    Ok(collected)
}

#[cfg(test)]
pub(crate) fn parallel_scan_chunks(
    data: &[u8],
    num_threads: usize,
    schema: &LogSchema,
    projected_fields: &[usize],
    filter_field_indices: &[usize],
    pushed_predicate: &Option<(Formula, Variables, Arc<FunctionRegistry>)>,
) -> StreamResult<Vec<Vec<ColumnBatch>>> {
    parallel_scan_chunks_limited(
        data,
        num_threads,
        schema,
        projected_fields,
        filter_field_indices,
        pushed_predicate,
        None,
    )
}

/// Like `parallel_scan_chunks` but with an optional row limit.
/// When set, workers stop early once `row_limit` total active rows have been
/// collected across all chunks. This avoids scanning the full file for LIMIT queries.
#[cfg(test)]
pub(crate) fn parallel_scan_chunks_limited(
    data: &[u8],
    num_threads: usize,
    schema: &LogSchema,
    projected_fields: &[usize],
    filter_field_indices: &[usize],
    pushed_predicate: &Option<(Formula, Variables, Arc<FunctionRegistry>)>,
    row_limit: Option<usize>,
) -> StreamResult<Vec<Vec<ColumnBatch>>> {
    let chunks = split_chunks(data, num_threads);
    if chunks.is_empty() {
        return Ok(vec![]);
    }

    let global_count = std::sync::atomic::AtomicUsize::new(0);
    let limit = row_limit.unwrap_or(usize::MAX);

    let partial_results: Vec<StreamResult<Vec<ColumnBatch>>> = chunks
        .par_iter()
        .map(|chunk| {
            let reader: Box<dyn BufRead> = Box::new(io::Cursor::new(chunk.to_vec()));
            let mut scanner = BatchScanOperator::new(
                reader,
                schema.clone(),
                projected_fields.to_vec(),
                filter_field_indices.to_vec(),
                pushed_predicate.clone(),
            );
            let mut batches = Vec::new();
            while let Some(batch) = scanner.next_batch()? {
                let active = batch.selection.count_active(batch.len);
                batches.push(batch);
                // Check if we've collectively found enough rows
                let prev = global_count.fetch_add(active, std::sync::atomic::Ordering::Relaxed);
                if prev + active >= limit {
                    break;
                }
            }
            Ok(batches)
        })
        .collect();

    collect_results(partial_results)
}

// ---------------------------------------------------------------------------
// Parallel aggregation merge functions
// ---------------------------------------------------------------------------

/// Merge two CountAggregates by summing counts per key.
#[cfg(test)]
pub(crate) fn merge_count(a: &CountAggregate, b: &CountAggregate) -> CountAggregate {
    let mut merged = a.clone();
    for (key, &count) in b.counts.iter() {
        *merged.counts.entry(key.clone()).or_insert(0) += count;
    }
    merged
}

/// Merge two SumAggregates by summing values per key.
#[cfg(test)]
pub(crate) fn merge_sum(a: &SumAggregate, b: &SumAggregate) -> SumAggregate {
    let mut merged = a.clone();
    for (key, &sum) in b.sums.iter() {
        let entry = merged.sums.entry(key.clone()).or_insert(OrderedFloat(0.0f64));
        *entry = OrderedFloat(entry.into_inner() + sum.into_inner());
    }
    merged
}

/// Merge two AvgAggregates by combining (sum, count) pairs per key.
#[cfg(test)]
pub(crate) fn merge_avg(a: &AvgAggregate, b: &AvgAggregate) -> AvgAggregate {
    let mut merged = a.clone();
    for (key, &sum) in b.sums.iter() {
        let entry = merged.sums.entry(key.clone()).or_insert(OrderedFloat(0.0f64));
        *entry = OrderedFloat(entry.into_inner() + sum.into_inner());
    }
    for (key, &count) in b.counts.iter() {
        *merged.counts.entry(key.clone()).or_insert(0) += count;
    }
    merged
}

/// Merge two MinAggregates by taking the minimum value per key.
#[cfg(test)]
pub(crate) fn merge_min(a: &MinAggregate, b: &MinAggregate) -> MinAggregate {
    let mut merged = a.clone();
    for (key, value) in b.mins.iter() {
        match merged.mins.entry(key.clone()) {
            hashbrown::hash_map::Entry::Occupied(mut e) => {
                let should_replace = match (e.get(), value) {
                    (Value::Int(i1), Value::Int(i2)) => i2 < i1,
                    (Value::Float(f1), Value::Float(f2)) => f2 < f1,
                    _ => false,
                };
                if should_replace {
                    e.insert(value.clone());
                }
            }
            hashbrown::hash_map::Entry::Vacant(e) => {
                e.insert(value.clone());
            }
        }
    }
    merged
}

/// Merge two MaxAggregates by taking the maximum value per key.
#[cfg(test)]
pub(crate) fn merge_max(a: &MaxAggregate, b: &MaxAggregate) -> MaxAggregate {
    let mut merged = a.clone();
    for (key, value) in b.maxs.iter() {
        match merged.maxs.entry(key.clone()) {
            hashbrown::hash_map::Entry::Occupied(mut e) => {
                let should_replace = match (e.get(), value) {
                    (Value::Int(i1), Value::Int(i2)) => i2 > i1,
                    (Value::Float(f1), Value::Float(f2)) => f2 > f1,
                    _ => false,
                };
                if should_replace {
                    e.insert(value.clone());
                }
            }
            hashbrown::hash_map::Entry::Vacant(e) => {
                e.insert(value.clone());
            }
        }
    }
    merged
}

// ---------------------------------------------------------------------------
// K-way merge for parallel ORDER BY
// ---------------------------------------------------------------------------

/// An entry in the k-way merge heap. Compared by sort key bytes, then
/// chunk index and row index as tiebreakers for stable ordering.
#[cfg(test)]
struct MergeEntry {
    key: Vec<u8>,
    chunk_idx: usize,
    row_idx: usize,
    record: Variables,
}

#[cfg(test)]
impl Eq for MergeEntry {}

#[cfg(test)]
impl PartialEq for MergeEntry {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key && self.chunk_idx == other.chunk_idx && self.row_idx == other.row_idx
    }
}

#[cfg(test)]
impl Ord for MergeEntry {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.key
            .cmp(&other.key)
            .then_with(|| self.chunk_idx.cmp(&other.chunk_idx))
            .then_with(|| self.row_idx.cmp(&other.row_idx))
    }
}

#[cfg(test)]
impl PartialOrd for MergeEntry {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

/// Perform a k-way merge of pre-sorted chunks. Each chunk is a Vec of
/// `(sort_key_bytes, record)` pairs sorted in ascending key order.
/// Returns records in globally-sorted order, optionally limited to `limit`.
#[cfg(test)]
pub(crate) fn kway_merge(chunks: Vec<Vec<(Vec<u8>, Variables)>>, limit: Option<usize>) -> Vec<Variables> {
    use std::cmp::Reverse;
    use std::collections::BinaryHeap;

    let mut heap: BinaryHeap<Reverse<MergeEntry>> = BinaryHeap::new();

    // Iterators to track current position within each chunk.
    let mut iters: Vec<std::vec::IntoIter<(Vec<u8>, Variables)>> = chunks.into_iter().map(|c| c.into_iter()).collect();

    // Seed the heap with the first element from each chunk.
    for (chunk_idx, iter) in iters.iter_mut().enumerate() {
        if let Some((key, record)) = iter.next() {
            heap.push(Reverse(MergeEntry {
                key,
                chunk_idx,
                row_idx: 0,
                record,
            }));
        }
    }

    let cap = limit.unwrap_or(usize::MAX);
    let mut result: Vec<Variables> = Vec::with_capacity(std::cmp::min(cap, 1024));

    while let Some(Reverse(entry)) = heap.pop() {
        let chunk_idx = entry.chunk_idx;
        result.push(entry.record);

        if result.len() >= cap {
            break;
        }

        // Push the next element from the same chunk.
        if let Some((key, record)) = iters[chunk_idx].next() {
            heap.push(Reverse(MergeEntry {
                key,
                chunk_idx,
                row_idx: entry.row_idx + 1,
                record,
            }));
        }
    }

    result
}

#[cfg(test)]
mod streaming_tests {
    use super::*;
    use crate::execution::types::StreamError;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc;
    use std::time::Duration;

    #[cfg(feature = "bench-internals")]
    #[test]
    fn json_parallel_probe_keeps_backend_and_numeric_results_across_task_policies() {
        use super::probe::*;
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(
            file.path(),
            "{\"n\":1}\n{\"n\":2.5}\n{\"n\":-0.5}\n{\"other\":\"ignored\"}\n{\"n\":null}\n{}",
        )
        .unwrap();
        for (threads, task_bytes, buffered) in [
            (1, None, true),
            (1, None, false),
            (2, None, false),
            (4, None, false),
            (4, Some(11), false),
        ] {
            for instrument_workers in [false, true] {
                let report = profile_json_parallel(
                    file.path(),
                    JsonParallelProbeConfig {
                        threads,
                        sum_field: Some("n".into()),
                        task_bytes,
                        buffered,
                        instrument_workers,
                    },
                )
                .unwrap();
                assert_eq!(report.count, 6);
                assert_eq!(report.sum, Some(3.0));
                assert_eq!(report.workers_used, if buffered { 0 } else { threads });
                assert_eq!(
                    report.workers.len(),
                    if buffered || !instrument_workers { 0 } else { threads }
                );
                assert!(
                    report
                        .workers
                        .iter()
                        .all(|worker| worker.tasks >= 1 && worker.busy_ns > 0)
                );
            }
        }
    }

    fn file_count(scan: ParallelBatchStream, memory: MemoryTracker) -> ParallelAggregateStream {
        use crate::execution::types::{Aggregate, Named};
        scan.into_aggregate(
            vec![],
            vec![NamedAggregate::new(
                Aggregate::Count(CountAggregate::new(), Named::Star),
                Some("n".into()),
            )],
            Variables::new(),
            Arc::new(FunctionRegistry::new()),
            memory,
        )
    }

    #[test]
    fn multifile_tasks_are_lazy_bounded_and_keep_file_row_order() {
        let directory = tempfile::tempdir().unwrap();
        let paths: Vec<_> = (0..9).map(|i| directory.path().join(format!("{i}.jsonl"))).collect();
        let mut scan = ParallelBatchStream::new_json_files(paths.clone(), 4, vec!["i".into()]).unwrap();
        let pending = scan.pending.borrow();
        assert_eq!(pending.as_ref().unwrap().count, 4);
        assert_eq!(pending.as_ref().unwrap().tasks, 9);
        assert!(pending.as_ref().unwrap().make_aggregate_stream.is_none());
        drop(pending);
        assert!(scan.workers.borrow().is_empty());
        // The paths did not exist when the stream was constructed.
        for (index, path) in paths.iter().enumerate() {
            let data = if index == 3 {
                String::new()
            } else {
                format!("{{\"i\":{}}}\r\n{{\"i\":{}}}", index * 2, index * 2 + 1)
            };
            std::fs::write(path, data).unwrap();
        }
        let mut rows = Vec::new();
        while let Some(batch) = scan.next_batch().unwrap() {
            for row in 0..batch.len {
                rows.push(BatchToRowAdapter::extract_value(&batch.columns[0], row));
            }
        }
        assert_eq!(
            rows,
            (0..18)
                .filter(|i| *i != 6 && *i != 7)
                .map(Value::Int)
                .collect::<Vec<_>>()
        );
        assert!(scan.workers.borrow().is_empty());
        let capped = ParallelBatchStream::new_json_files(paths[..2].to_vec(), 12, vec![]).unwrap();
        assert_eq!(capped.pending.borrow().as_ref().unwrap().count, 2);
    }

    #[test]
    fn multifile_empty_count_and_budget_error_release_workers_and_memory() {
        let mut empty = file_count(
            ParallelBatchStream::new_json_files(vec![], 4, vec![]).unwrap(),
            MemoryTracker::default(),
        );
        let batch = empty.next_batch().unwrap().unwrap();
        assert_eq!(BatchToRowAdapter::extract_value(&batch.columns[0], 0), Value::Int(0));
        assert!(empty.next_batch().unwrap().is_none());

        let directory = tempfile::tempdir().unwrap();
        let paths: Vec<_> = (0..12).map(|i| directory.path().join(format!("{i}.jsonl"))).collect();
        for path in &paths {
            std::fs::write(path, "{}\n".repeat(BATCH_SIZE * 2)).unwrap();
        }
        let memory = MemoryTracker::new(Some(1));
        let mut grouped = file_count(
            ParallelBatchStream::new_json_files(paths, 4, vec![]).unwrap(),
            memory.clone(),
        );
        assert!(matches!(grouped.next_batch(), Err(StreamError::MemoryBudgetExceeded)));
        assert!(grouped.scan.workers.borrow().is_empty());
        assert_eq!(memory.used(), 0);
        assert!(grouped.next_batch().unwrap().is_none());
    }

    #[test]
    fn multifile_reports_earlier_file_error_and_validates_ignored_json() {
        let directory = tempfile::tempdir().unwrap();
        let invalid = directory.path().join("invalid.jsonl");
        let missing = directory.path().join("missing.jsonl");
        std::fs::write(&invalid, "{\"ignored\": [0,]}\n").unwrap();
        for (paths, expected) in [
            (vec![invalid.clone(), missing.clone()], StreamError::Reader),
            (
                vec![missing.clone(), invalid.clone()],
                StreamError::Get(CreateStreamError::Io),
            ),
        ] {
            let memory = MemoryTracker::new(Some(1024 * 1024));
            let mut grouped = file_count(
                ParallelBatchStream::new_json_files(paths, 4, vec![]).unwrap(),
                memory.clone(),
            );
            assert_eq!(grouped.next_batch().err().unwrap(), expected);
            assert!(grouped.scan.workers.borrow().is_empty());
            assert_eq!(memory.used(), 0);
        }
    }

    #[test]
    fn multifile_partial_sum_preserves_f64_until_final_output() {
        use crate::execution::types::{Aggregate, Expression, Named};
        use crate::syntax::ast::PathSegment;
        let directory = tempfile::tempdir().unwrap();
        let paths: Vec<_> = (0..2).map(|i| directory.path().join(format!("{i}.jsonl"))).collect();
        std::fs::write(&paths[0], "{\"x\":100000000}\n{\"x\":1}\n").unwrap();
        std::fs::write(&paths[1], "{\"x\":-100000000}\n").unwrap();
        let variable = || {
            Named::Expression(
                Expression::Variable(PathExpr::new(vec![PathSegment::AttrName("x".into())])),
                None,
            )
        };
        let mut grouped = ParallelBatchStream::new_json_files(paths, 2, vec!["x".into()])
            .unwrap()
            .into_aggregate(
                vec![],
                vec![
                    NamedAggregate::new(Aggregate::Sum(SumAggregate::new(), variable()), Some("sum".into())),
                    NamedAggregate::new(Aggregate::Avg(AvgAggregate::new(), variable()), Some("avg".into())),
                ],
                Variables::new(),
                Arc::new(FunctionRegistry::new()),
                MemoryTracker::default(),
            );
        let batch = grouped.next_batch().unwrap().unwrap();
        assert_eq!(
            BatchToRowAdapter::extract_value(&batch.columns[0], 0),
            Value::Float(OrderedFloat(1.0))
        );
        assert_eq!(
            BatchToRowAdapter::extract_value(&batch.columns[1], 0),
            Value::Float(OrderedFloat(1.0 / 3.0))
        );
    }

    #[test]
    fn multifile_gzip_count_checks_decoder_trailer() {
        use std::io::Write;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("corrupt.jsonl.gz");
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        encoder.write_all(b"{\"ignored\": 1}\n").unwrap();
        let mut bytes = encoder.finish().unwrap();
        let footer = bytes.len() - 8;
        bytes[footer] ^= 1;
        std::fs::write(&path, bytes).unwrap();
        let mut grouped = file_count(
            ParallelBatchStream::new_json_files(vec![path], 4, vec![]).unwrap(),
            MemoryTracker::default(),
        );
        assert!(matches!(grouped.next_batch(), Err(StreamError::Reader)));
        assert!(grouped.scan.workers.borrow().is_empty());
    }

    #[test]
    fn multifile_reader_cancellation_stops_before_another_decode_read() {
        let cancelled = Arc::new(AtomicBool::new(false));
        let mut reader = CancellableReader {
            reader: Box::new(io::Cursor::new(b"abcdef")),
            cancelled: cancelled.clone(),
        };
        let mut bytes = [0; 2];
        assert_eq!(reader.read(&mut bytes).unwrap(), 2);
        assert_eq!(&bytes, b"ab");
        cancelled.store(true, AtomicOrdering::Relaxed);
        assert_eq!(reader.read(&mut bytes).unwrap(), 0);
    }

    fn mmap_input(data: &[u8]) -> memmap2::Mmap {
        let mut mmap = memmap2::MmapMut::map_anon(data.len()).unwrap();
        mmap.copy_from_slice(data);
        mmap.make_read_only().unwrap()
    }

    fn scan_input(data: &[u8], workers: usize, limit: Option<usize>) -> ParallelBatchStream {
        ParallelBatchStream::new(
            mmap_input(data),
            workers,
            LogSchema::from_format("squid"),
            vec![1],
            vec![],
            None,
            limit,
        )
        .unwrap()
    }

    fn squid_lines(rows: usize) -> Vec<u8> {
        (0..rows)
            .map(|i| format!("1 {i:08} host status 0 GET url rfc peer type"))
            .collect::<Vec<_>>()
            .join("\n")
            .into_bytes()
    }

    fn collect_elapsed(stream: &mut ParallelBatchStream) -> Vec<i32> {
        let mut values = Vec::new();
        while let Some(batch) = stream.next_batch().unwrap() {
            for row in 0..batch.len {
                if batch.selection.is_active(row, batch.len) {
                    match BatchToRowAdapter::extract_value(&batch.columns[0], row) {
                        Value::String(v) => values.push(v.parse().unwrap()),
                        _ => panic!("expected elapsed string"),
                    }
                }
            }
        }
        values
    }

    #[test]
    fn lazy_task_ranges_cover_each_line_once_even_when_lines_span_many_tasks() {
        let data = b"\nshort\r\na-much-longer-line-with-no-internal-breaks\nlast";
        for task_bytes in 1..=data.len() + 1 {
            let ranges: Vec<_> = (0..data.len().div_ceil(task_bytes))
                .map(|task| ParallelBatchStream::aligned_range(data, task * task_bytes, (task + 1) * task_bytes))
                .collect();
            let actual: Vec<_> = ranges
                .into_iter()
                .flat_map(|range| data[range].iter().copied())
                .collect();
            assert_eq!(actual, data);
        }
    }

    #[test]
    fn lazy_task_ranges_preserve_every_small_newline_layout() {
        for len in 1usize..=10 {
            for layout in 0..1usize << len {
                let data: Vec<_> = (0..len)
                    .map(|index| if layout & (1 << index) == 0 { b'x' } else { b'\n' })
                    .collect();
                for task_bytes in 1..=len + 1 {
                    let actual: Vec<_> = (0..len.div_ceil(task_bytes))
                        .flat_map(|task| {
                            let range =
                                ParallelBatchStream::aligned_range(&data, task * task_bytes, (task + 1) * task_bytes);
                            data[range].iter().copied()
                        })
                        .collect();
                    assert_eq!(actual, data, "layout={layout}, task_bytes={task_bytes}");
                }
            }
        }
    }

    #[test]
    fn streaming_scan_preserves_order_and_unterminated_last_line() {
        let rows = BATCH_SIZE * 64 + 17;
        for workers in [1, 2, 4, 8] {
            let mut stream = scan_input(&squid_lines(rows), workers, None);
            assert_eq!(collect_elapsed(&mut stream), (0..rows as i32).collect::<Vec<_>>());
        }
    }

    #[test]
    fn streaming_limit_keeps_first_rows_and_closes_workers() {
        let mut stream = scan_input(&squid_lines(BATCH_SIZE * 20), 4, Some(7));
        assert_eq!(collect_elapsed(&mut stream), (0..7).collect::<Vec<_>>());
        assert!(stream.workers.borrow().is_empty());
    }

    #[test]
    fn streaming_filtered_limit_keeps_first_matches_across_chunks() {
        use crate::execution::types::{Expression, Relation};
        use crate::syntax::ast::{PathExpr, PathSegment};

        let first_match = BATCH_SIZE * 3;
        let predicate = Formula::Predicate(
            Relation::GreaterEqual,
            Box::new(Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(
                "elapsed".into(),
            )]))),
            Box::new(Expression::Constant(Value::String(format!("{first_match:08}").into()))),
        );
        let mut stream = ParallelBatchStream::new(
            mmap_input(&squid_lines(BATCH_SIZE * 8)),
            4,
            LogSchema::from_format("squid"),
            vec![1],
            vec![1],
            Some((predicate, Variables::new(), Arc::new(FunctionRegistry::new()))),
            Some(7),
        )
        .unwrap();
        assert_eq!(
            collect_elapsed(&mut stream),
            (first_match as i32..first_match as i32 + 7).collect::<Vec<_>>()
        );
    }

    #[test]
    fn mmap_reader_observes_cancellation_before_another_batch_is_emitted() {
        let cancelled = Arc::new(AtomicBool::new(false));
        let mut reader = MmapRangeReader {
            mmap: Arc::new(mmap_input(b"first\nsecond")),
            range: 0..12,
            cancelled: cancelled.clone(),
        };
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        assert_eq!(line, "first\n");
        cancelled.store(true, AtomicOrdering::Relaxed);
        line.clear();
        assert_eq!(reader.read_line(&mut line).unwrap(), 0);
    }

    struct ProbeStream {
        calls: Arc<Vec<AtomicUsize>>,
        alive: Arc<AtomicUsize>,
        progress: mpsc::Sender<usize>,
        worker: usize,
        remaining: usize,
        error: bool,
        schema: BatchSchema,
    }

    impl Drop for ProbeStream {
        fn drop(&mut self) {
            self.alive.fetch_sub(1, Ordering::SeqCst);
        }
    }

    impl BatchStream for ProbeStream {
        fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
            if self.error {
                return Err(StreamError::General("injected scan failure".into()));
            }
            if self.remaining == 0 {
                return Ok(None);
            }
            self.remaining -= 1;
            self.calls[self.worker].fetch_add(1, Ordering::SeqCst);
            let _ = self.progress.send(self.worker);
            Ok(Some(ColumnBatch {
                columns: vec![],
                names: vec![],
                selection: crate::simd::selection::SelectionVector::All,
                len: 1,
            }))
        }
        fn schema(&self) -> &BatchSchema {
            &self.schema
        }
        fn close(&self) {}
    }

    #[test]
    fn streaming_small_tasks_keep_worker_count_and_bound_reordering() {
        let workers = 3;
        let tasks = 18;
        let (started_tx, started_rx) = mpsc::channel();
        let mut stream = ParallelBatchStream::spawn_tasks(
            workers,
            tasks,
            BatchSchema {
                names: vec!["i".into()],
                types: vec![ColumnType::Mixed],
            },
            None,
            move |task, _| {
                started_tx.send((task, std::thread::current().id())).unwrap();
                let batch = ColumnBatch {
                    columns: vec![TypedColumn::Mixed {
                        data: vec![Value::Int(task as i32)],
                        null: crate::simd::bitmap::Bitmap::all_set(1),
                        missing: crate::simd::bitmap::Bitmap::all_set(1),
                    }],
                    names: vec!["i".into()],
                    selection: crate::simd::selection::SelectionVector::All,
                    len: 1,
                };
                Box::new(PrecomputedBatchStream::new(
                    vec![batch],
                    BatchSchema {
                        names: vec!["i".into()],
                        types: vec![ColumnType::Mixed],
                    },
                ))
            },
        )
        .unwrap();
        stream.start_workers().unwrap();
        let initial: Vec<_> = (0..workers * 2)
            .map(|_| started_rx.recv_timeout(Duration::from_secs(5)).unwrap())
            .collect();
        assert_eq!(
            initial
                .iter()
                .map(|(_, id)| *id)
                .collect::<std::collections::HashSet<_>>()
                .len(),
            workers
        );
        assert!(
            started_rx.recv_timeout(Duration::from_millis(50)).is_err(),
            "future tasks must stay bounded while consumer is idle"
        );
        let mut actual = Vec::new();
        while let Some(batch) = stream.next_batch().unwrap() {
            for row in 0..batch.len {
                actual.push(BatchToRowAdapter::extract_value(&batch.columns[0], row));
            }
        }
        assert_eq!(
            actual,
            (0..tasks).map(|task| Value::Int(task as i32)).collect::<Vec<_>>()
        );
        assert!(stream.workers.borrow().is_empty());
    }

    #[test]
    fn production_scan_schedules_more_tasks_than_workers_for_large_inputs() {
        let stream = scan_input(&squid_lines(BATCH_SIZE * 64), 4, None);
        let pending = stream.pending.borrow();
        let pending = pending.as_ref().unwrap();
        assert_eq!(pending.count, 4);
        assert!(pending.tasks > pending.count * 2);
    }

    #[test]
    fn streaming_backpressure_bounds_work_and_drop_joins_exact_workers() {
        for explicit_close in [false, true] {
            let num_workers = 3;
            let memory = MemoryTracker::new(Some(1_000_000));
            let calls = Arc::new((0..num_workers).map(|_| AtomicUsize::new(0)).collect::<Vec<_>>());
            let alive = Arc::new(AtomicUsize::new(0));
            let (progress_tx, progress_rx) = mpsc::channel();
            let (started_tx, started_rx) = mpsc::channel();
            let calls_worker = calls.clone();
            let alive_worker = alive.clone();
            let mut stream = ParallelBatchStream::spawn_workers(
                num_workers,
                BatchSchema {
                    names: vec![],
                    types: vec![],
                },
                None,
                move |worker, _| {
                    alive_worker.fetch_add(1, Ordering::SeqCst);
                    started_tx.send(std::thread::current().id()).unwrap();
                    Box::new(ProbeStream {
                        calls: calls_worker.clone(),
                        alive: alive_worker.clone(),
                        progress: progress_tx.clone(),
                        worker,
                        remaining: 100,
                        error: false,
                        schema: BatchSchema {
                            names: vec![],
                            types: vec![],
                        },
                    })
                },
            )
            .unwrap()
            .with_memory_tracker(memory.clone());
            assert!(started_rx.try_recv().is_err());
            stream.start_workers().unwrap();
            let ids = (0..num_workers)
                .map(|_| started_rx.recv_timeout(Duration::from_secs(5)).unwrap())
                .collect::<std::collections::HashSet<_>>();
            assert_eq!(ids.len(), num_workers);
            // Each queue can hold two batches, with at most one more owned by its blocked producer.
            for _ in 0..num_workers * (PARALLEL_QUEUE_CAPACITY + 1) {
                progress_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            }
            assert!(progress_rx.recv_timeout(Duration::from_millis(50)).is_err());
            for count in calls.iter() {
                assert_eq!(count.load(Ordering::SeqCst), PARALLEL_QUEUE_CAPACITY + 1);
            }
            assert!(
                memory.used() > 0,
                "queued and producer-owned batches must remain charged"
            );
            if explicit_close {
                stream.close();
                assert_eq!(alive.load(Ordering::SeqCst), 0);
            }
            drop(stream);
            assert_eq!(alive.load(Ordering::SeqCst), 0);
            assert_eq!(memory.used(), 0);
        }
    }

    #[test]
    fn streaming_worker_error_cancels_blocked_peers() {
        let calls = Arc::new((0..3).map(|_| AtomicUsize::new(0)).collect::<Vec<_>>());
        let alive = Arc::new(AtomicUsize::new(0));
        let alive_worker = alive.clone();
        let (progress, _) = mpsc::channel();
        let mut stream = ParallelBatchStream::spawn_workers(
            3,
            BatchSchema {
                names: vec![],
                types: vec![],
            },
            None,
            move |worker, _| {
                alive_worker.fetch_add(1, Ordering::SeqCst);
                Box::new(ProbeStream {
                    calls: calls.clone(),
                    alive: alive_worker.clone(),
                    progress: progress.clone(),
                    worker,
                    remaining: 100,
                    error: worker == 0,
                    schema: BatchSchema {
                        names: vec![],
                        types: vec![],
                    },
                })
            },
        )
        .unwrap();
        assert!(
            matches!(stream.next_batch(), Err(StreamError::General(message)) if message == "injected scan failure")
        );
        assert_eq!(alive.load(Ordering::SeqCst), 0);
        assert!(stream.next_batch().unwrap().is_none());
    }

    #[test]
    fn streaming_worker_panic_is_reported_as_an_error() {
        let mut stream = ParallelBatchStream::spawn_workers(
            1,
            BatchSchema {
                names: vec![],
                types: vec![],
            },
            None,
            |_, _| panic!("injected worker panic"),
        )
        .unwrap();
        assert!(matches!(stream.next_batch(), Err(StreamError::General(message)) if message.contains("panicked")));
    }

    #[test]
    fn streaming_zero_limit_starts_no_workers() {
        let mut stream = scan_input(&squid_lines(10), 8, Some(0));
        assert!(stream.workers.borrow().is_empty());
        assert!(stream.next_batch().unwrap().is_none());
    }

    #[test]
    fn parallel_scan_budget_failure_cancels_workers_and_releases_all_charges() {
        let memory = crate::execution::memory::MemoryTracker::new(Some(1));
        let mut stream = scan_input(&squid_lines(BATCH_SIZE * 8), 4, None).with_memory_tracker(memory.clone());
        assert!(matches!(stream.next_batch(), Err(StreamError::MemoryBudgetExceeded)));
        assert_eq!(memory.used(), 0);
        assert!(stream.workers.borrow().is_empty());
        assert!(stream.next_batch().unwrap().is_none());
    }

    #[test]
    fn parallel_json_nested_projection_reaches_mmap_and_mixed_file_workers() {
        use crate::common::types::DataSource;
        use crate::execution::field_analysis::extract_required_json_fields;
        use crate::execution::types::{Expression, Named, Node};
        use crate::syntax::ast::PathSegment;
        use std::io::Write;
        let path = PathExpr::new(vec![
            PathSegment::AttrName("n".into()),
            PathSegment::AttrName("x".into()),
        ]);
        let plan = Node::Map(
            vec![Named::Expression(Expression::Variable(path), None)],
            Box::new(Node::DataSource(DataSource::Stdin("jsonl".into(), "it".into()), vec![])),
        );
        let fields = extract_required_json_fields(&plan).unwrap();
        let row = r#"{"n":{"x":7,"payload":{"large":[1,2,3],"unused":"discarded"}},"unused":4}
"#;
        let data = row.repeat(BATCH_SIZE * 3 + 1);
        let directory = tempfile::tempdir().unwrap();
        let plain = directory.path().join("a.jsonl");
        std::fs::write(&plain, &data).unwrap();
        let compressed = directory.path().join("b.jsonl.gz");
        let mut encoder =
            flate2::write::GzEncoder::new(std::fs::File::create(&compressed).unwrap(), flate2::Compression::fast());
        encoder.write_all(data.as_bytes()).unwrap();
        encoder.finish().unwrap();
        let streams = [
            (
                ParallelBatchStream::new_json_projected(mmap_input(data.as_bytes()), 4, fields.clone(), None).unwrap(),
                BATCH_SIZE * 3 + 1,
            ),
            (
                ParallelBatchStream::new_json_files_projected(vec![plain, compressed], 4, fields).unwrap(),
                (BATCH_SIZE * 3 + 1) * 2,
            ),
        ];
        for (mut stream, expected_rows) in streams {
            let mut rows = 0;
            while let Some(batch) = stream.next_batch().unwrap() {
                assert_eq!(batch.names, ["n"]);
                for row in 0..batch.len {
                    let Value::Object(object) = BatchToRowAdapter::extract_value(&batch.columns[0], row) else {
                        panic!("expected object")
                    };
                    assert_eq!(object.len(), 1, "unused siblings reached a worker batch");
                    assert_eq!(object.get("x"), Some(&Value::Int(7)));
                }
                rows += batch.len;
            }
            assert_eq!(rows, expected_rows);
        }
    }

    #[test]
    fn parallel_json_preserves_order_projection_and_dynamic_values() {
        let rows = BATCH_SIZE * 5 + 7;
        let data = (0..rows)
            .map(|i| format!(r#"{{"i":{i},"payload":{{"nested":[{i}]}},"unused":"ignored"}}"#))
            .collect::<Vec<_>>()
            .join("\n");
        let mut stream = ParallelBatchStream::new_json(
            mmap_input(data.as_bytes()),
            4,
            vec!["i".into(), "payload".into(), "i".into(), "absent".into()],
            None,
        )
        .unwrap();
        assert_eq!(stream.schema().names, vec!["i", "payload", "absent"]);
        let mut seen = 0;
        while let Some(batch) = stream.next_batch().unwrap() {
            for row in 0..batch.len {
                assert_eq!(
                    BatchToRowAdapter::extract_value(&batch.columns[0], row),
                    Value::Int(seen)
                );
                assert!(matches!(
                    BatchToRowAdapter::extract_value(&batch.columns[1], row),
                    Value::Object(_)
                ));
                assert_eq!(BatchToRowAdapter::extract_value(&batch.columns[2], row), Value::Missing);
                seen += 1;
            }
        }
        assert_eq!(seen as usize, rows);
    }

    #[test]
    fn parallel_worker_transform_runs_before_batches_leave_workers() {
        let rows = BATCH_SIZE * 8;
        let mut stream = scan_input(&squid_lines(rows), 4, None).map_workers(
            BatchSchema {
                names: vec!["elapsed".into()],
                types: vec![ColumnType::Utf8],
            },
            |child| Box::new(crate::execution::batch_limit::BatchLimitOperator::new(child, 1)),
        );
        // A local LIMIT belongs to each worker, unlike the stream's global limit.
        let results = collect_elapsed(&mut stream);
        assert_eq!(results.len(), 4);
        assert!(results.windows(2).all(|pair| pair[0] < pair[1]));
    }

    #[test]
    fn parallel_framed_count_handles_blank_utf8_and_last_line() {
        let input = "row\n \t\r\n\u{2003}\nother\r\n".repeat(20_000) + "last";
        for threads in [1, 4] {
            let memory = MemoryTracker::new(Some(128 * 1024));
            let mut stream = ParallelBatchStream::new_count(
                mmap_input(input.as_bytes()),
                threads,
                LogSchema::from_format("elb"),
                vec![],
                None,
                "n".into(),
                Arc::new(FunctionRegistry::new()),
                memory.clone(),
            )
            .unwrap();
            assert!(stream.scan.workers.borrow().is_empty());
            let batch = stream.next_batch().unwrap().unwrap();
            assert_eq!(batch.names, ["n"]);
            assert_eq!(
                BatchToRowAdapter::extract_value(&batch.columns[0], 0),
                Value::Int(40_001)
            );
            assert!(stream.next_batch().unwrap().is_none());
            assert_eq!(memory.used(), 0);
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
            let mut stream = ParallelBatchStream::new_count(
                mmap_input(&input),
                4,
                LogSchema::from_format("elb"),
                vec![],
                None,
                "n".into(),
                Arc::new(FunctionRegistry::new()),
                memory.clone(),
            )
            .unwrap();
            if invalid_utf8 {
                assert!(matches!(stream.next_batch(), Err(StreamError::Reader)));
            } else {
                assert!(matches!(stream.next_batch(), Err(StreamError::MemoryBudgetExceeded)));
            }
            assert!(stream.next_batch().unwrap().is_none());
            assert_eq!(memory.used(), 0);
        }
    }

    #[test]
    fn parallel_framed_count_applies_predicate_in_each_worker() {
        use crate::execution::types::{Expression, Relation};
        use crate::syntax::ast::PathSegment;
        let rows = BATCH_SIZE * 8;
        let first_match = BATCH_SIZE * 3;
        let registry = Arc::new(FunctionRegistry::new());
        let predicate = Formula::Predicate(
            Relation::GreaterEqual,
            Box::new(Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(
                "elapsed".into(),
            )]))),
            Box::new(Expression::Constant(Value::String(format!("{first_match:08}").into()))),
        );
        let mut stream = ParallelBatchStream::new_count(
            mmap_input(&squid_lines(rows)),
            4,
            LogSchema::from_format("squid"),
            vec![1],
            Some((predicate, Variables::new(), registry.clone())),
            "n".into(),
            registry,
            MemoryTracker::default(),
        )
        .unwrap();
        let output = stream.next_batch().unwrap().unwrap();
        assert_eq!(
            BatchToRowAdapter::extract_value(&output.columns[0], 0),
            Value::Int((rows - first_match) as i32)
        );
    }

    #[test]
    fn parallel_partial_groups_merge_counts_and_f64_numeric_states() {
        use crate::execution::types::{Aggregate, Expression, Named, NamedAggregate};
        use crate::syntax::ast::{PathExpr, PathSegment};
        let path = |name: &str| PathExpr::new(vec![PathSegment::AttrName(name.into())]);
        let variable = || Named::Expression(Expression::Variable(path("x")), None);
        let aggregates = vec![
            NamedAggregate::new(Aggregate::Sum(SumAggregate::new(), variable()), Some("sum".into())),
            NamedAggregate::new(Aggregate::Avg(AvgAggregate::new(), variable()), Some("avg".into())),
            NamedAggregate::new(
                Aggregate::Count(CountAggregate::new(), Named::Star),
                Some("count".into()),
            ),
        ];
        let data = (0..15_000)
            .map(|i| {
                let x = match i % 3 {
                    0 => 100_000_000,
                    1 => 1,
                    _ => -100_000_000,
                };
                format!("{{\"g\":{},\"x\":{x}}}\n", i % 2)
            })
            .collect::<String>();
        let memory = MemoryTracker::new(Some(128 * 1024));
        let scan =
            ParallelBatchStream::new_json(mmap_input(data.as_bytes()), 4, vec!["g".into(), "x".into()], None).unwrap();
        let mut grouped = scan.into_aggregate(
            vec![path("g")],
            aggregates,
            Variables::new(),
            Arc::new(FunctionRegistry::new()),
            memory.clone(),
        );
        let batch = grouped.next_batch().unwrap().unwrap();
        assert_eq!(batch.len, 2);
        for row in 0..2 {
            assert_eq!(
                BatchToRowAdapter::extract_value(&batch.columns[1], row),
                Value::Float(OrderedFloat(2500.0))
            );
            assert_eq!(
                BatchToRowAdapter::extract_value(&batch.columns[2], row),
                Value::Float(OrderedFloat(1.0 / 3.0))
            );
            assert_eq!(
                BatchToRowAdapter::extract_value(&batch.columns[3], row),
                Value::Int(7500)
            );
        }
        assert!(grouped.next_batch().unwrap().is_none());
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn parallel_partitioned_merge_keeps_sequential_groups_and_order() {
        use crate::execution::types::{Aggregate, Expression, Named, NamedAggregate};
        use crate::syntax::ast::{PathExpr, PathSegment};
        let path = |name: &str| PathExpr::new(vec![PathSegment::AttrName(name.into())]);
        let aggregates = || {
            vec![
                NamedAggregate::new(Aggregate::Count(CountAggregate::new(), Named::Star), Some("n".into())),
                NamedAggregate::new(
                    Aggregate::Sum(
                        SumAggregate::new(),
                        Named::Expression(Expression::Variable(path("x")), None),
                    ),
                    Some("s".into()),
                ),
            ]
        };
        // Mostly distinct keys, and a few that recur in every task.
        let data: String = (0..20_000)
            .map(|i| {
                let key = if i % 7 == 0 {
                    format!("\"hot-{}\"", i % 5)
                } else {
                    format!("\"k-{}\"", (i * 7919) % 20_000)
                };
                format!("{{\"g\":{key},\"x\":{}}}\n", i % 11)
            })
            .collect();
        let rows = |stream: &mut dyn BatchStream| {
            let mut rows = Vec::new();
            while let Some(batch) = stream.next_batch().unwrap() {
                for row in 0..batch.len {
                    if batch.selection.is_active(row, batch.len) {
                        rows.push(
                            batch
                                .columns
                                .iter()
                                .map(|column| BatchToRowAdapter::extract_value(column, row))
                                .collect::<Vec<_>>(),
                        );
                    }
                }
            }
            rows
        };
        let fields = vec!["g".to_string(), "x".to_string()];
        let sequential = ParallelBatchStream::new_json(mmap_input(data.as_bytes()), 1, fields.clone(), None).unwrap();
        let mut sequential = BatchGroupByOperator::new(
            Box::new(sequential),
            vec![path("g")],
            aggregates(),
            Variables::new(),
            Arc::new(FunctionRegistry::new()),
        );
        let expected = rows(&mut sequential);
        assert!(expected.len() > 10_000);
        let memory = MemoryTracker::new(Some(256 * 1024 * 1024));
        let scan = ParallelBatchStream::new_json(mmap_input(data.as_bytes()), 4, fields, None).unwrap();
        let mut grouped = scan
            .into_aggregate(
                vec![path("g")],
                aggregates(),
                Variables::new(),
                Arc::new(FunctionRegistry::new()),
                memory.clone(),
            )
            .with_parallel_merge_min_groups(0);
        assert_eq!(rows(&mut grouped), expected);
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn top_n_prune_keeps_the_rows_of_the_sequential_sort_and_releases_its_charges() {
        use crate::execution::types::{Aggregate, Expression, Named, NamedAggregate, Ordering};
        use crate::syntax::ast::{PathExpr, PathSegment};
        let path = |name: &str| PathExpr::new(vec![PathSegment::AttrName(name.into())]);
        let aggregates = || {
            vec![NamedAggregate::new(
                Aggregate::Sum(
                    SumAggregate::new(),
                    Named::Expression(Expression::Variable(path("x")), None),
                ),
                Some("s".into()),
            )]
        };
        // Mostly distinct keys with recurring hot keys, and heavy ties on the sort key `s`.
        let data: String = (0..20_000)
            .map(|i| {
                let key = if i % 7 == 0 {
                    format!("\"hot-{}\"", i % 5)
                } else {
                    format!("\"k-{}\"", (i * 7919) % 20_000)
                };
                format!("{{\"g\":{key},\"x\":{}}}\n", i % 5)
            })
            .collect();
        let sort_columns = vec![path("s"), path("g")];
        let orderings = vec![Ordering::Desc, Ordering::Asc];
        let top = |child: Box<dyn BatchStream>, memory: &MemoryTracker| {
            crate::execution::batch_orderby::BatchOrderByOperator::new_top_n(
                child,
                sort_columns.clone(),
                orderings.clone(),
                9,
            )
            .with_memory_tracker(memory.clone())
        };
        let rows = |stream: &mut dyn BatchStream| {
            let mut rows = Vec::new();
            while let Some(batch) = stream.next_batch().unwrap() {
                for row in 0..batch.len {
                    rows.push(
                        batch
                            .columns
                            .iter()
                            .map(|column| BatchToRowAdapter::extract_value(column, row))
                            .collect::<Vec<_>>(),
                    );
                }
            }
            rows
        };
        let fields = vec!["g".to_string(), "x".to_string()];
        let sequential = ParallelBatchStream::new_json(mmap_input(data.as_bytes()), 1, fields.clone(), None).unwrap();
        let sequential = BatchGroupByOperator::new(
            Box::new(sequential),
            vec![path("g")],
            aggregates(),
            Variables::new(),
            Arc::new(FunctionRegistry::new()),
        );
        let no_budget = MemoryTracker::default();
        let expected = rows(&mut top(Box::new(sequential), &no_budget));
        assert_eq!(expected.len(), 9);
        let memory = MemoryTracker::new(Some(256 * 1024 * 1024));
        let scan = ParallelBatchStream::new_json(mmap_input(data.as_bytes()), 4, fields, None).unwrap();
        let pruned = scan
            .into_aggregate(
                vec![path("g")],
                aggregates(),
                Variables::new(),
                Arc::new(FunctionRegistry::new()),
                memory.clone(),
            )
            .with_parallel_merge_min_groups(0)
            .with_top_n_prune(TopNPruneSpec {
                sort_columns: sort_columns.clone(),
                orderings: orderings.clone(),
                limit: 9,
            });
        let mut consumer = top(Box::new(pruned), &memory);
        assert_eq!(rows(&mut consumer), expected);
        drop(consumer);
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn parallel_partial_budget_error_cancels_all_workers() {
        use crate::execution::types::{Aggregate, Named, NamedAggregate};
        let memory = MemoryTracker::new(Some(1));
        let scan = ParallelBatchStream::new_json(mmap_input(b"{\"x\":1}\n{\"x\":2}\n"), 2, vec![], None).unwrap();
        let mut grouped = scan.into_aggregate(
            vec![],
            vec![NamedAggregate::new(
                Aggregate::Count(CountAggregate::new(), Named::Star),
                Some("n".into()),
            )],
            Variables::new(),
            Arc::new(FunctionRegistry::new()),
            memory.clone(),
        );
        assert!(matches!(grouped.next_batch(), Err(StreamError::MemoryBudgetExceeded)));
        assert_eq!(memory.used(), 0);
        assert!(grouped.next_batch().unwrap().is_none());
    }

    #[test]
    fn parallel_json_propagates_malformed_input_but_limit_can_stop_before_it() {
        let mut data = "{\"i\":1}\n".repeat(BATCH_SIZE * 8);
        data.push_str("malformed");
        let mut limited =
            ParallelBatchStream::new_json(mmap_input(data.as_bytes()), 4, vec!["i".into()], Some(3)).unwrap();
        let batch = limited.next_batch().unwrap().unwrap();
        assert_eq!(batch.selection.count_active(batch.len), 3);
        assert!(limited.next_batch().unwrap().is_none());

        let mut all = ParallelBatchStream::new_json(mmap_input(data.as_bytes()), 4, vec!["i".into()], None).unwrap();
        loop {
            match all.next_batch() {
                Ok(Some(_)) => {}
                Err(StreamError::Reader) => break,
                _ => panic!("malformed input must fail"),
            }
        }
        assert!(all.workers.borrow().is_empty());
        assert!(all.next_batch().unwrap().is_none());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::types::Tuple;

    #[test]
    fn test_split_chunks_basic() {
        let data = b"line1\nline2\nline3\nline4\n";
        let chunks = split_chunks(data, 2);
        let total: usize = chunks.iter().map(|c| c.len()).sum();
        assert_eq!(total, data.len());
        for chunk in &chunks {
            assert!(chunk.ends_with(b"\n"), "each chunk should end with newline");
        }
    }

    #[test]
    fn test_split_chunks_empty() {
        let data = b"";
        let chunks = split_chunks(data, 4);
        assert!(chunks.is_empty());
    }

    #[test]
    fn test_split_chunks_zero_chunks() {
        let data = b"line1\nline2\n";
        let chunks = split_chunks(data, 0);
        assert!(chunks.is_empty());
    }

    #[test]
    fn test_split_chunks_more_chunks_than_lines() {
        let data = b"line1\nline2\n";
        let chunks = split_chunks(data, 10);
        assert!(chunks.len() <= 2);
        let total: usize = chunks.iter().map(|c| c.len()).sum();
        assert_eq!(total, data.len());
    }

    #[test]
    fn test_split_chunks_single_chunk() {
        let data = b"line1\nline2\nline3\n";
        let chunks = split_chunks(data, 1);
        assert_eq!(chunks.len(), 1);
        assert_eq!(chunks[0], data.as_slice());
    }

    #[test]
    fn test_split_chunks_no_trailing_newline() {
        let data = b"line1\nline2";
        let chunks = split_chunks(data, 2);
        let total: usize = chunks.iter().map(|c| c.len()).sum();
        assert_eq!(total, data.len());
    }

    #[test]
    fn test_split_chunks_single_line() {
        let data = b"single_line\n";
        let chunks = split_chunks(data, 4);
        assert_eq!(chunks.len(), 1);
    }

    #[test]
    fn test_scan_strategy_small_file() {
        let dir = tempfile::tempdir().unwrap();
        let file_path = dir.path().join("small.log");
        std::fs::write(&file_path, "hello world\n").unwrap();
        let strategy = choose_strategy(&file_path);
        assert!(matches!(strategy, ScanStrategy::Sequential));
    }

    #[test]
    fn test_scan_strategy_nonexistent() {
        let strategy = choose_strategy(std::path::Path::new("/tmp/nonexistent_logq_test_file.log"));
        assert!(matches!(strategy, ScanStrategy::Sequential));
    }

    #[test]
    fn test_parallel_scan_basic() {
        // Build 20 lines of squid-format data (10 whitespace-separated fields each)
        let mut data = String::new();
        for i in 0..20 {
            data.push_str(&format!(
                "ts{} {} host{} status{} {} GET url{} rfc{} peer{} type{}\n",
                i,
                i,
                i,
                i,
                i * 100,
                i,
                i,
                i,
                i
            ));
        }

        let schema = LogSchema::from_format("squid");
        let all_fields: Vec<usize> = (0..schema.field_count()).collect();

        let results = parallel_scan_chunks(data.as_bytes(), 2, &schema, &all_fields, &[], &None).unwrap();

        let total_rows: usize = results
            .iter()
            .flat_map(|batches| batches.iter())
            .map(|batch| batch.len)
            .sum();

        assert_eq!(total_rows, 20);
    }

    // -------------------------------------------------------------------
    // Step 11: Merge function tests
    // -------------------------------------------------------------------

    fn key(s: &str) -> Option<Tuple> {
        Some(vec![Value::String(s.to_string().into())])
    }

    #[test]
    fn test_merge_count() {
        let mut a = CountAggregate::new();
        a.counts.insert(key("x"), 3);
        a.counts.insert(key("y"), 5);

        let mut b = CountAggregate::new();
        b.counts.insert(key("y"), 7);
        b.counts.insert(key("z"), 2);

        let merged = merge_count(&a, &b);
        assert_eq!(merged.counts.get(&key("x")), Some(&3));
        assert_eq!(merged.counts.get(&key("y")), Some(&12));
        assert_eq!(merged.counts.get(&key("z")), Some(&2));
    }

    #[test]
    fn test_merge_sum() {
        let mut a = SumAggregate::new();
        a.sums.insert(key("x"), OrderedFloat(1.0f64));
        a.sums.insert(key("y"), OrderedFloat(2.5f64));

        let mut b = SumAggregate::new();
        b.sums.insert(key("y"), OrderedFloat(3.5f64));
        b.sums.insert(key("z"), OrderedFloat(4.0f64));

        let merged = merge_sum(&a, &b);
        assert_eq!(merged.sums.get(&key("x")), Some(&OrderedFloat(1.0f64)));
        assert_eq!(merged.sums.get(&key("y")), Some(&OrderedFloat(6.0f64)));
        assert_eq!(merged.sums.get(&key("z")), Some(&OrderedFloat(4.0f64)));
    }

    #[test]
    fn test_merge_avg() {
        let mut a = AvgAggregate::new();
        a.sums.insert(key("x"), OrderedFloat(10.0f64));
        a.counts.insert(key("x"), 2);
        a.sums.insert(key("y"), OrderedFloat(6.0f64));
        a.counts.insert(key("y"), 3);

        let mut b = AvgAggregate::new();
        b.sums.insert(key("y"), OrderedFloat(14.0f64));
        b.counts.insert(key("y"), 7);
        b.sums.insert(key("z"), OrderedFloat(9.0f64));
        b.counts.insert(key("z"), 3);

        let merged = merge_avg(&a, &b);
        // x: only in a
        assert_eq!(merged.sums.get(&key("x")), Some(&OrderedFloat(10.0f64)));
        assert_eq!(merged.counts.get(&key("x")), Some(&2));
        // y: merged
        assert_eq!(merged.sums.get(&key("y")), Some(&OrderedFloat(20.0f64)));
        assert_eq!(merged.counts.get(&key("y")), Some(&10));
        // z: only in b
        assert_eq!(merged.sums.get(&key("z")), Some(&OrderedFloat(9.0f64)));
        assert_eq!(merged.counts.get(&key("z")), Some(&3));
    }

    #[test]
    fn test_merge_min() {
        let mut a = MinAggregate::new();
        a.mins.insert(key("x"), Value::Int(10));
        a.mins.insert(key("y"), Value::Int(3));

        let mut b = MinAggregate::new();
        b.mins.insert(key("y"), Value::Int(5));
        b.mins.insert(key("z"), Value::Int(1));

        let merged = merge_min(&a, &b);
        assert_eq!(merged.mins.get(&key("x")), Some(&Value::Int(10)));
        assert_eq!(merged.mins.get(&key("y")), Some(&Value::Int(3)));
        assert_eq!(merged.mins.get(&key("z")), Some(&Value::Int(1)));
    }

    #[test]
    fn test_merge_max() {
        let mut a = MaxAggregate::new();
        a.maxs.insert(key("x"), Value::Int(10));
        a.maxs.insert(key("y"), Value::Int(3));

        let mut b = MaxAggregate::new();
        b.maxs.insert(key("y"), Value::Int(5));
        b.maxs.insert(key("z"), Value::Int(1));

        let merged = merge_max(&a, &b);
        assert_eq!(merged.maxs.get(&key("x")), Some(&Value::Int(10)));
        assert_eq!(merged.maxs.get(&key("y")), Some(&Value::Int(5)));
        assert_eq!(merged.maxs.get(&key("z")), Some(&Value::Int(1)));
    }

    // -------------------------------------------------------------------
    // Step 12: K-way merge tests
    // -------------------------------------------------------------------

    fn make_record(name: &str) -> Variables {
        let mut vars = Variables::new();
        vars.insert("name".to_string(), Value::String(name.to_string().into()));
        vars
    }

    #[test]
    fn test_kway_merge_sorted_chunks() {
        // Two chunks with interleaved sorted keys
        let chunk1 = vec![
            (b"a".to_vec(), make_record("a1")),
            (b"c".to_vec(), make_record("c1")),
            (b"e".to_vec(), make_record("e1")),
        ];
        let chunk2 = vec![
            (b"b".to_vec(), make_record("b2")),
            (b"d".to_vec(), make_record("d2")),
            (b"f".to_vec(), make_record("f2")),
        ];

        let result = kway_merge(vec![chunk1, chunk2], None);
        let names: Vec<&str> = result
            .iter()
            .map(|r| match r.get("name").unwrap() {
                Value::String(s) => s.as_str(),
                _ => panic!("expected string"),
            })
            .collect();
        assert_eq!(names, vec!["a1", "b2", "c1", "d2", "e1", "f2"]);
    }

    #[test]
    fn test_kway_merge_with_limit() {
        let chunk1 = vec![(b"a".to_vec(), make_record("a1")), (b"c".to_vec(), make_record("c1"))];
        let chunk2 = vec![(b"b".to_vec(), make_record("b2")), (b"d".to_vec(), make_record("d2"))];

        let result = kway_merge(vec![chunk1, chunk2], Some(2));
        assert_eq!(result.len(), 2);
        let names: Vec<&str> = result
            .iter()
            .map(|r| match r.get("name").unwrap() {
                Value::String(s) => s.as_str(),
                _ => panic!("expected string"),
            })
            .collect();
        assert_eq!(names, vec!["a1", "b2"]);
    }

    #[test]
    fn test_kway_merge_empty() {
        let result = kway_merge(vec![], None);
        assert!(result.is_empty());

        let result = kway_merge(vec![vec![], vec![]], None);
        assert!(result.is_empty());
    }
}
