//! Parallel morsel sources: newline-aligned mmap ranges and lazy multi-file JSONL shards.

use crate::common::types::Variables;
use crate::execution::batch::{BatchSchema, BatchStream, ColumnBatch, ColumnType};
use crate::execution::batch_scan::BatchScanOperator;
use crate::execution::field_analysis::JsonProjection;
use crate::execution::json_batch_scan::JsonBatchScanOperator;
use crate::execution::log_schema::LogSchema;
use crate::execution::types::{CreateStreamError, Formula, StreamError, StreamResult};
use crate::functions::FunctionRegistry;
use std::io::{self, BufRead, BufReader, Read};
use std::ops::Range;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};

/// Target byte size of a dynamic streaming morsel on memory-mapped inputs.
/// 256 KiB yields ~1–2 batches per morsel on typical JSONL/log records so every
/// morsel completes inside its reorder slot before reaching the head of the queue,
/// preventing head-of-line single-worker stalls while keeping working sets L2/SLC-hot
/// and enabling fast LIMIT cancellation.
pub(crate) const STREAMING_MORSEL_BYTES: usize = 256 * 1024;

const MMAP_READ_WINDOW: usize = 1024 * 1024;

/// Newline-aligned byte range for a grid cell `[start, end)` inside `data`.
///
/// A line belongs to the cell containing its first byte. Cells completely inside a
/// long line return an empty range (`end..end`) without rescanning the file suffix.
pub(crate) fn aligned_range(data: &[u8], start: usize, end: usize) -> Range<usize> {
    let start = start.min(data.len());
    let end = end.min(data.len());
    if start >= end {
        return end..end;
    }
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

/// Cancellable `BufRead` over one newline-aligned slice of a shared memory mapping.
pub(crate) struct MmapRangeReader {
    mmap: Arc<memmap2::Mmap>,
    range: Range<usize>,
    cancelled: Arc<AtomicBool>,
}

impl MmapRangeReader {
    pub(crate) fn new(mmap: Arc<memmap2::Mmap>, range: Range<usize>, cancelled: Arc<AtomicBool>) -> Self {
        Self { mmap, range, cancelled }
    }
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

/// Lazy file-shard scanner: opens the underlying file (or gzip decoder) only when an
/// active worker pulls its first batch, bounding open descriptors by the worker count.
struct JsonFileScan {
    path: PathBuf,
    schema: BatchSchema,
    projection: JsonProjection,
    cancelled: Arc<AtomicBool>,
    stream: Option<JsonBatchScanOperator>,
}

impl BatchStream for JsonFileScan {
    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        if self.cancelled.load(AtomicOrdering::Relaxed) {
            return Ok(None);
        }
        if self.stream.is_none() {
            let reader = crate::execution::datasource::open_path(&self.path)
                .map_err(|_| StreamError::Get(CreateStreamError::Io))?;
            self.stream = Some(JsonBatchScanOperator::new_projected(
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

/// Parallelizable leaf input of a morsel-driven pipeline.
#[derive(Clone)]
pub(crate) enum PipelineSource {
    MmapJson {
        mmap: Arc<memmap2::Mmap>,
        projection: JsonProjection,
    },
    MmapFixed {
        mmap: Arc<memmap2::Mmap>,
        schema: LogSchema,
        projected_fields: Vec<usize>,
        filter_fields: Vec<usize>,
        pushed_predicate: Option<(Formula, Variables, Arc<FunctionRegistry>)>,
    },
    JsonFiles {
        paths: Arc<Vec<PathBuf>>,
        projection: JsonProjection,
    },
    GzipJson {
        path: PathBuf,
        projection: JsonProjection,
    },
}

/// How a source is partitioned into morsels.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MorselSplit {
    /// Fine-grained newline-aligned 1 MiB morsels for streaming pipelines (work-stealing + fast LIMIT).
    DynamicStreaming,
    /// One contiguous range per worker for stateful sinks (Aggregate, Distinct, Top-N) so
    /// hash tables and heaps warm up once per worker.
    WorkerRanges,
}

impl PipelineSource {
    pub(crate) fn schema(&self) -> BatchSchema {
        match self {
            PipelineSource::MmapJson { projection, .. }
            | PipelineSource::JsonFiles { projection, .. }
            | PipelineSource::GzipJson { projection, .. } => BatchSchema {
                names: projection.names().to_vec(),
                types: vec![ColumnType::Mixed; projection.names().len()],
            },
            PipelineSource::MmapFixed {
                schema,
                projected_fields,
                ..
            } => BatchSchema {
                names: projected_fields
                    .iter()
                    .map(|&index| schema.field_name(index).to_string())
                    .collect(),
                types: projected_fields
                    .iter()
                    .map(|&index| crate::execution::batch_scan::datatype_to_column_type(&schema.field_type(index)))
                    .collect(),
            },
        }
    }

    /// Resolve the actual `(worker_count, total_morsels, morsel_bytes)` for a split mode.
    pub(crate) fn plan_morsels(&self, threads: usize, split: MorselSplit) -> (usize, usize, usize) {
        let threads = if threads == 0 {
            std::thread::available_parallelism().map_or(1, usize::from)
        } else {
            threads
        };
        match self {
            PipelineSource::MmapJson { mmap, .. } | PipelineSource::MmapFixed { mmap, .. } => {
                if mmap.is_empty() {
                    return (0, 0, 1);
                }
                let workers = threads.min(mmap.len()).max(1);
                match split {
                    MorselSplit::DynamicStreaming => {
                        let morsel_bytes = mmap.len().div_ceil(workers).clamp(1, STREAMING_MORSEL_BYTES);
                        let total = mmap.len().div_ceil(morsel_bytes);
                        (workers.min(total), total, morsel_bytes)
                    }
                    MorselSplit::WorkerRanges => (workers, workers, 0),
                }
            }
            PipelineSource::JsonFiles { paths, .. } => {
                if paths.is_empty() {
                    return (0, 0, 0);
                }
                (threads.min(paths.len()).max(1), paths.len(), 0)
            }
            PipelineSource::GzipJson { .. } => (threads.max(1), 1, 0),
        }
    }

    /// Open a `BatchStream` for morsel `morsel_id` in `0..total_morsels`.
    pub(crate) fn open_morsel(
        &self,
        morsel_id: usize,
        total_morsels: usize,
        morsel_bytes: usize,
        split: MorselSplit,
        cancelled: Arc<AtomicBool>,
    ) -> Box<dyn BatchStream> {
        match self {
            PipelineSource::MmapJson { mmap, projection } => {
                let range = Self::mmap_range(mmap, morsel_id, total_morsels, morsel_bytes, split);
                let reader = MmapRangeReader::new(mmap.clone(), range, cancelled);
                Box::new(JsonBatchScanOperator::new_projected(
                    Box::new(reader),
                    projection.clone(),
                ))
            }
            PipelineSource::MmapFixed {
                mmap,
                schema,
                projected_fields,
                filter_fields,
                pushed_predicate,
            } => {
                let range = Self::mmap_range(mmap, morsel_id, total_morsels, morsel_bytes, split);
                let reader = MmapRangeReader::new(mmap.clone(), range, cancelled);
                Box::new(BatchScanOperator::new(
                    Box::new(reader),
                    schema.clone(),
                    projected_fields.clone(),
                    filter_fields.clone(),
                    pushed_predicate.clone(),
                ))
            }
            PipelineSource::JsonFiles { paths, projection } => Box::new(JsonFileScan {
                path: paths[morsel_id].clone(),
                schema: self.schema(),
                projection: projection.clone(),
                cancelled,
                stream: None,
            }),
            PipelineSource::GzipJson { .. } => {
                unreachable!("gzip aggregate source is dispatched to GzipAggregateStream")
            }
        }
    }

    fn mmap_range(
        mmap: &[u8],
        morsel_id: usize,
        total_morsels: usize,
        morsel_bytes: usize,
        split: MorselSplit,
    ) -> Range<usize> {
        match split {
            MorselSplit::DynamicStreaming => aligned_range(
                mmap,
                morsel_id.saturating_mul(morsel_bytes),
                (morsel_id + 1).saturating_mul(morsel_bytes),
            ),
            MorselSplit::WorkerRanges => {
                let point = |idx: usize| mmap.len() / total_morsels * idx + idx.min(mmap.len() % total_morsels);
                aligned_range(mmap, point(morsel_id), point(morsel_id + 1))
            }
        }
    }
}
