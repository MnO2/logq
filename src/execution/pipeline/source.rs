//! Parallel morsel sources: newline-aligned ranges of one input file and lazy multi-file
//! shards (JSONL and the regex formats).
//!
//! A plain file is read with positional reads into one window per worker, never mapped: only
//! the windows in use are resident, a file that shrinks under the query ends its ranges early
//! instead of faulting, and peak RSS does not grow with the input.

use crate::common::types::Variables;
use crate::execution::batch::{BatchSchema, BatchStream, ColumnBatch, ColumnScope, ColumnType};
use crate::execution::batch_hash_join::BucketJoinSource;
use crate::execution::batch_scan::BatchScanOperator;
use crate::execution::csv_batch_scan::CsvBatchScanOperator;
use crate::execution::datasource::{ErrorTracker, InputOrigin};
use crate::execution::field_analysis::JsonProjection;
use crate::execution::json_batch_scan::JsonBatchScanOperator;
use crate::execution::log_schema::LogSchema;
use crate::execution::pipeline::chunked::{CHUNKED_AGGREGATE_BYTES, CHUNKED_STREAMING_BYTES, ChunkedStreamSource};
use crate::execution::regex_batch_scan::{RegexBatchScanOperator, RegexScan};
use crate::execution::types::{CreateStreamError, Formula, StreamError, StreamResult};
use crate::functions::FunctionRegistry;
use std::cell::RefCell;
use std::fs::File;
use std::io::{self, BufRead, BufReader, Read};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering as AtomicOrdering};

/// Target byte size of a dynamic streaming morsel on plain file inputs.
/// 256 KiB yields ~1–2 batches per morsel on typical JSONL/log records so every
/// morsel completes inside its reorder slot before reaching the head of the queue,
/// preventing head-of-line single-worker stalls while keeping working sets L2/SLC-hot
/// and enabling fast LIMIT cancellation.
pub(crate) const STREAMING_MORSEL_BYTES: usize = 256 * 1024;

/// Bytes read past a cell's end in the same read, to reach the newline that ends its last line.
const TAIL_BYTES: usize = 4 * 1024;
/// One read window: a streaming morsel, the byte before it and its tail, in a single read.
const WINDOW_BYTES: usize = STREAMING_MORSEL_BYTES + 2 * TAIL_BYTES;

/// Newline-aligned byte range for a grid cell `[start, end)` inside `data`.
///
/// A line belongs to the cell containing its first byte. Cells completely inside a
/// long line return an empty range (`end..end`) without rescanning the file suffix.
/// [`FileRangeReader`] yields exactly these bytes of its file; this is its specification.
#[cfg(test)]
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

/// One regular input file shared by the scan workers, read at explicit offsets.
pub(crate) struct FileInput {
    file: Arc<File>,
    len: u64,
    path: Option<PathBuf>,
}

impl FileInput {
    pub(crate) fn open(path: &Path) -> io::Result<Self> {
        let file = File::open(path)?;
        let len = file.metadata()?.len();
        Ok(Self {
            file: Arc::new(file),
            len,
            path: Some(path.to_path_buf()),
        })
    }

    /// Wrap an anonymous spooled `stdin` file so morsel workers read it at explicit offsets while
    /// attributing any error to `"stdin"`.
    pub(crate) fn from_spooled_stdin(spool: &crate::common::types::StdinSpool) -> Self {
        Self {
            file: Arc::clone(spool.file()),
            len: spool.len(),
            path: Some(PathBuf::from("stdin")),
        }
    }

    /// An anonymous temporary file holding `data`.
    #[cfg(test)]
    pub(crate) fn from_bytes(data: &[u8]) -> io::Result<Self> {
        use std::io::Write;
        let mut file = tempfile::tempfile()?;
        file.write_all(data)?;
        Ok(Self {
            file: Arc::new(file),
            len: data.len() as u64,
            path: None,
        })
    }

    pub(crate) fn path_label(&self) -> Option<String> {
        self.path.as_ref().map(|p| p.display().to_string())
    }

    /// Count `\n` bytes strictly before `byte_offset`. Called only on error paths so parallel
    /// morsels report exact 1-based line numbers with zero happy-path overhead.
    pub(crate) fn count_newlines_before(&self, byte_offset: u64) -> usize {
        let target = byte_offset.min(self.len);
        let mut buf = vec![0u8; 256 * 1024];
        let mut pos = 0u64;
        let mut newlines = 0usize;
        while pos < target {
            let want = ((target - pos) as usize).min(buf.len());
            match self.read_full_at(&mut buf[..want], pos) {
                Ok(0) => break,
                Ok(n) => {
                    newlines += memchr::memchr_iter(b'\n', &buf[..n]).count();
                    pos += n as u64;
                }
                Err(_) => break,
            }
        }
        newlines
    }

    /// The size the file had when it was opened.
    pub(crate) fn len(&self) -> usize {
        self.len as usize
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[cfg(unix)]
    fn read_at(&self, buffer: &mut [u8], offset: u64) -> io::Result<usize> {
        std::os::unix::fs::FileExt::read_at(&*self.file, buffer, offset)
    }

    #[cfg(windows)]
    fn read_at(&self, buffer: &mut [u8], offset: u64) -> io::Result<usize> {
        std::os::windows::fs::FileExt::seek_read(&*self.file, buffer, offset)
    }

    /// Fills `buffer` from `offset`; fewer bytes only at the end of the file.
    fn read_full_at(&self, buffer: &mut [u8], offset: u64) -> io::Result<usize> {
        let mut filled = 0;
        while filled < buffer.len() {
            match self.read_at(&mut buffer[filled..], offset + filled as u64) {
                Ok(0) => break,
                Ok(count) => filled += count,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
        Ok(filled)
    }
}

thread_local! {
    /// Read windows of finished morsels, reused by the worker's next morsel.
    static WINDOWS: RefCell<Vec<Vec<u8>>> = const { RefCell::new(Vec::new()) };
}

/// Cancellable `BufRead` over the lines of one grid cell `[start, end)` of a file: the lines
/// whose first byte lies in the cell, i.e. the bytes of `aligned_range`. The reader finds
/// both boundaries itself while reading — it starts one byte before the cell to see whether a
/// line begins exactly at `start`, and reads past `end` to the newline ending the last line.
pub(crate) struct FileRangeReader {
    input: Arc<FileInput>,
    /// Next file offset to read.
    position: u64,
    cell_end: u64,
    len: u64,
    /// Still inside the line that began before the cell.
    skipping: bool,
    finished: bool,
    /// Exact byte offset of the first line yielded by this range reader (resolved once
    /// `skipping` clears) so error paths can compute exact 1-based line numbers lazily.
    aligned_start: Arc<AtomicU64>,
    buffer: Vec<u8>,
    at: usize,
    filled: usize,
    cancelled: Arc<AtomicBool>,
}

impl FileRangeReader {
    pub(crate) fn new(input: Arc<FileInput>, cell: Range<usize>, cancelled: Arc<AtomicBool>) -> Self {
        let buffer = WINDOWS
            .try_with(|windows| windows.borrow_mut().pop())
            .ok()
            .flatten()
            .unwrap_or_else(|| vec![0; WINDOW_BYTES]);
        Self::with_window(input, cell, cancelled, buffer)
    }

    pub(crate) fn origin(&self) -> Option<InputOrigin> {
        self.input.path_label().map(|source| InputOrigin::FileRange {
            source,
            input: self.input.clone(),
            start_byte: self.aligned_start.clone(),
        })
    }

    fn with_window(input: Arc<FileInput>, cell: Range<usize>, cancelled: Arc<AtomicBool>, buffer: Vec<u8>) -> Self {
        let len = input.len;
        let start = (cell.start as u64).min(len);
        let end = (cell.end as u64).min(len);
        Self {
            input,
            position: start.saturating_sub(1),
            cell_end: end,
            len,
            skipping: start != 0,
            finished: start >= end,
            aligned_start: Arc::new(AtomicU64::new(if start == 0 { 0 } else { start })),
            buffer,
            at: 0,
            filled: 0,
            cancelled,
        }
    }

    fn refill(&mut self) -> io::Result<()> {
        // The rest of the cell and a tail in one read; past the cell, tail-sized reads until
        // the last line ends.
        let ahead = self.cell_end.saturating_sub(self.position) as usize;
        let want = ahead.saturating_add(TAIL_BYTES).min(self.buffer.len());
        let chunk_start = self.position;
        let count = self.input.read_full_at(&mut self.buffer[..want], chunk_start)?;
        self.position += count as u64;
        self.at = 0;
        self.filled = count;
        // A short read is the end of the file, also when it shrank since it was opened.
        let at_end = count < want || self.position >= self.len;

        // Offset `cell_end - 1` as an index into this chunk, if the chunk reaches it.
        let last_byte = (self.cell_end - 1).saturating_sub(chunk_start);
        let last_byte = (last_byte < count as u64).then_some(last_byte as usize);

        if self.skipping {
            // The first line of the cell starts after the first newline at or after
            // `start - 1` — if that newline comes before `end - 1`; otherwise no line starts here.
            let searched = last_byte.unwrap_or(count);
            match memchr::memchr(b'\n', &self.buffer[..searched]) {
                Some(newline) => {
                    self.at = newline + 1;
                    self.aligned_start
                        .store(chunk_start + newline as u64 + 1, AtomicOrdering::Release);
                    self.skipping = false;
                }
                None => {
                    self.at = count;
                    self.finished = last_byte.is_some() || at_end;
                    return Ok(());
                }
            }
        }
        if self.cell_end < self.len {
            // The cell ends inside the file: stop after the first newline at or beyond `end - 1`.
            let from = match last_byte {
                Some(index) => index,
                None if chunk_start >= self.cell_end => 0,
                None => count,
            };
            if let Some(newline) = memchr::memchr(b'\n', &self.buffer[from..count]) {
                self.filled = from + newline + 1;
                self.finished = true;
            }
        }
        if at_end {
            self.finished = true;
        }
        Ok(())
    }
}

impl Drop for FileRangeReader {
    fn drop(&mut self) {
        let buffer = std::mem::take(&mut self.buffer);
        if buffer.len() == WINDOW_BYTES {
            let _ = WINDOWS.try_with(|windows| {
                let mut windows = windows.borrow_mut();
                if windows.len() < 2 {
                    windows.push(buffer);
                }
            });
        }
    }
}

impl Read for FileRangeReader {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        let input = self.fill_buf()?;
        let len = output.len().min(input.len());
        output[..len].copy_from_slice(&input[..len]);
        self.consume(len);
        Ok(len)
    }
}

impl BufRead for FileRangeReader {
    fn fill_buf(&mut self) -> io::Result<&[u8]> {
        if self.cancelled.load(AtomicOrdering::Relaxed) {
            return Ok(&[]);
        }
        while self.at == self.filled && !self.finished {
            self.refill()?;
        }
        Ok(&self.buffer[self.at..self.filled])
    }

    fn consume(&mut self, amount: usize) {
        self.at = (self.at + amount).min(self.filled);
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
    error_tracker: ErrorTracker,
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
                .map_err(|err| StreamError::Get(CreateStreamError::from(err)))?;
            self.stream = Some(
                JsonBatchScanOperator::new_projected(
                    Box::new(BufReader::with_capacity(
                        64 * 1024,
                        CancellableReader {
                            reader,
                            cancelled: self.cancelled.clone(),
                        },
                    )),
                    self.projection.clone(),
                )
                .with_origin(Some(InputOrigin::known(self.path.display().to_string(), 1)))
                .with_error_tracker(self.error_tracker.clone()),
            );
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

/// Lazy file-shard CSV/TSV scanner: opens the underlying file (plain, gzip, or zstd) only
/// when an active worker pulls its first batch, bounding open descriptors by the worker count.
struct CsvFileScan {
    path: PathBuf,
    delimiter: u8,
    schema: BatchSchema,
    projection: JsonProjection,
    error_tracker: ErrorTracker,
    cancelled: Arc<AtomicBool>,
    stream: Option<CsvBatchScanOperator>,
}

impl BatchStream for CsvFileScan {
    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        if self.cancelled.load(AtomicOrdering::Relaxed) {
            return Ok(None);
        }
        if self.stream.is_none() {
            let reader = crate::execution::datasource::open_path(&self.path)
                .map_err(|err| StreamError::Get(CreateStreamError::from(err)))?;
            self.stream = Some(
                CsvBatchScanOperator::new_projected(
                    Box::new(BufReader::with_capacity(
                        64 * 1024,
                        CancellableReader {
                            reader,
                            cancelled: self.cancelled.clone(),
                        },
                    )),
                    self.delimiter,
                    self.projection.clone(),
                )
                .with_origin(Some(InputOrigin::known(self.path.display().to_string(), 1)))
                .with_error_tracker(self.error_tracker.clone()),
            );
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

/// The regex-format counterpart of [`JsonFileScan`]: one shard, plain or gzip, opened by the
/// worker that scans it.
struct RegexFileScan {
    path: PathBuf,
    schema: BatchSchema,
    scan: RegexScan,
    cancelled: Arc<AtomicBool>,
    stream: Option<RegexBatchScanOperator>,
}

impl BatchStream for RegexFileScan {
    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        if self.cancelled.load(AtomicOrdering::Relaxed) {
            return Ok(None);
        }
        if self.stream.is_none() {
            let reader = crate::execution::datasource::open_path(&self.path)
                .map_err(|err| StreamError::Get(CreateStreamError::from(err)))?;
            self.stream = Some(
                self.scan
                    .open(Box::new(BufReader::with_capacity(
                        64 * 1024,
                        CancellableReader {
                            reader,
                            cancelled: self.cancelled.clone(),
                        },
                    )))
                    .with_origin(Some(InputOrigin::known(self.path.display().to_string(), 1))),
            );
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

/// Lazy file-shard scanner for fixed log formats (`elb`, `alb`, `s3`, `squid`), supporting
/// mixed plain, gzip, and zstd shards opened on demand by active workers.
struct FixedFileScan {
    path: PathBuf,
    schema: BatchSchema,
    log_schema: LogSchema,
    projected_fields: Vec<usize>,
    filter_fields: Vec<usize>,
    pushed_predicate: Option<(Formula, Variables, Arc<FunctionRegistry>)>,
    error_tracker: ErrorTracker,
    cancelled: Arc<AtomicBool>,
    stream: Option<BatchScanOperator>,
}

impl BatchStream for FixedFileScan {
    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        if self.cancelled.load(AtomicOrdering::Relaxed) {
            return Ok(None);
        }
        if self.stream.is_none() {
            let reader = crate::execution::datasource::open_path(&self.path)
                .map_err(|err| StreamError::Get(CreateStreamError::from(err)))?;
            self.stream = Some(
                BatchScanOperator::new(
                    Box::new(BufReader::with_capacity(
                        64 * 1024,
                        CancellableReader {
                            reader,
                            cancelled: self.cancelled.clone(),
                        },
                    )),
                    self.log_schema.clone(),
                    self.projected_fields.clone(),
                    self.filter_fields.clone(),
                    self.pushed_predicate.clone(),
                )
                .with_origin(Some(InputOrigin::known(self.path.display().to_string(), 1)))
                .with_error_tracker(self.error_tracker.clone()),
            );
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
    FileJson {
        input: Arc<FileInput>,
        projection: JsonProjection,
        error_tracker: ErrorTracker,
    },
    FileFixed {
        input: Arc<FileInput>,
        schema: LogSchema,
        projected_fields: Vec<usize>,
        filter_fields: Vec<usize>,
        pushed_predicate: Option<(Formula, Variables, Arc<FunctionRegistry>)>,
        error_tracker: ErrorTracker,
    },
    /// Multi-file fixed-format shards (`elb`, `alb`, `s3`, `squid`), one shard per task.
    FixedFiles {
        paths: Arc<Vec<PathBuf>>,
        schema: LogSchema,
        projected_fields: Vec<usize>,
        filter_fields: Vec<usize>,
        pushed_predicate: Option<(Formula, Variables, Arc<FunctionRegistry>)>,
        error_tracker: ErrorTracker,
    },
    JsonFiles {
        paths: Arc<Vec<PathBuf>>,
        projection: JsonProjection,
        error_tracker: ErrorTracker,
    },
    /// Multi-file CSV/TSV shards, one shard per task.
    CsvFiles {
        paths: Arc<Vec<PathBuf>>,
        delimiter: u8,
        projection: JsonProjection,
        error_tracker: ErrorTracker,
    },
    /// One plain file of a regex format (`clf`, `combined`, `--format-file`).
    FileRegex { input: Arc<FileInput>, scan: RegexScan },
    /// The shards of a table of a regex format, one per task.
    RegexFiles { paths: Arc<Vec<PathBuf>>, scan: RegexScan },
    /// Record-aligned chunked stream over one compressed file (`.gz`/`.zst`) or plain CSV/TSV.
    ChunkedStream(ChunkedStreamSource),
    /// A join built on its left input, emitted in ranges of left rows (`join_build.rs`).
    BucketJoin(Arc<BucketJoinSource>),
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
    /// The source's kind, for `explain --analyze`.
    pub(crate) fn kind(&self) -> &'static str {
        match self {
            PipelineSource::FileJson { .. } => "FileJson",
            PipelineSource::FileFixed { .. } => "FileFixed",
            PipelineSource::FixedFiles { .. } => "FixedFiles",
            PipelineSource::JsonFiles { .. } => "JsonFiles",
            PipelineSource::CsvFiles { .. } => "CsvFiles",
            PipelineSource::FileRegex { .. } => "FileRegex",
            PipelineSource::RegexFiles { .. } => "RegexFiles",
            PipelineSource::ChunkedStream(_) => "ChunkedStream",
            PipelineSource::BucketJoin(_) => "BucketJoin",
        }
    }

    pub(crate) fn schema(&self) -> BatchSchema {
        match self {
            PipelineSource::FileJson { projection, .. } | PipelineSource::JsonFiles { projection, .. } => {
                let names = projection.json_column_names();
                BatchSchema {
                    types: vec![ColumnType::Mixed; names.len()],
                    names,
                }
            }
            PipelineSource::CsvFiles { projection, .. } => BatchSchema {
                types: vec![ColumnType::Mixed; projection.column_names().len()],
                names: projection.column_names(),
            },
            PipelineSource::FileFixed {
                schema,
                projected_fields,
                ..
            }
            | PipelineSource::FixedFiles {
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
            PipelineSource::FileRegex { scan, .. } | PipelineSource::RegexFiles { scan, .. } => scan.schema(),
            PipelineSource::ChunkedStream(chunked) => chunked.schema(),
            PipelineSource::BucketJoin(join) => join.schema().clone(),
        }
    }

    /// The table-alias scopes of the source's columns: none for a scan, whose alias the
    /// pipeline attaches itself, and those of the join's output for a join.
    pub(crate) fn scopes(&self) -> Vec<ColumnScope> {
        match self {
            PipelineSource::BucketJoin(join) => join.scopes().to_vec(),
            _ => Vec::new(),
        }
    }

    /// Resolve the actual `(worker_count, total_morsels, morsel_bytes)` for a split mode.
    pub(crate) fn plan_morsels(&self, threads: usize, split: MorselSplit) -> (usize, usize, usize) {
        let threads = crate::execution::types::resolve_threads(threads);
        match self {
            PipelineSource::FileJson { input, .. }
            | PipelineSource::FileFixed { input, .. }
            | PipelineSource::FileRegex { input, .. } => {
                if input.is_empty() {
                    return (0, 0, 1);
                }
                let workers = threads.min(input.len()).max(1);
                match split {
                    MorselSplit::DynamicStreaming => {
                        let morsel_bytes = input.len().div_ceil(workers).clamp(1, STREAMING_MORSEL_BYTES);
                        let total = input.len().div_ceil(morsel_bytes);
                        (workers.min(total), total, morsel_bytes)
                    }
                    MorselSplit::WorkerRanges => (workers, workers, 0),
                }
            }
            PipelineSource::JsonFiles { paths, .. }
            | PipelineSource::CsvFiles { paths, .. }
            | PipelineSource::FixedFiles { paths, .. }
            | PipelineSource::RegexFiles { paths, .. } => {
                if paths.is_empty() {
                    return (0, 0, 0);
                }
                (threads.min(paths.len()).max(1), paths.len(), 0)
            }
            PipelineSource::ChunkedStream(_) => {
                // 1 dedicated framer thread + `(threads - 1).max(1)` worker threads.
                let workers = threads.saturating_sub(1).max(1);
                let chunk_bytes = match split {
                    MorselSplit::DynamicStreaming => CHUNKED_STREAMING_BYTES,
                    MorselSplit::WorkerRanges => CHUNKED_AGGREGATE_BYTES,
                };
                (workers, usize::MAX, chunk_bytes)
            }
            PipelineSource::BucketJoin(join) => {
                let (workers, morsels) = join.plan_morsels(threads, split == MorselSplit::DynamicStreaming);
                (workers, morsels, 0)
            }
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
            PipelineSource::FileJson {
                input,
                projection,
                error_tracker,
            } => {
                let cell = Self::cell(input.len(), morsel_id, total_morsels, morsel_bytes, split);
                let strip_bom = cell.start == 0;
                let reader = FileRangeReader::new(input.clone(), cell, cancelled);
                let origin = reader.origin();
                Box::new(
                    JsonBatchScanOperator::new_projected(Box::new(reader), projection.clone())
                        .with_origin(origin)
                        .with_strip_leading_bom(strip_bom)
                        .with_error_tracker(error_tracker.clone()),
                )
            }
            PipelineSource::FileFixed {
                input,
                schema,
                projected_fields,
                filter_fields,
                pushed_predicate,
                error_tracker,
            } => {
                let cell = Self::cell(input.len(), morsel_id, total_morsels, morsel_bytes, split);
                let reader = FileRangeReader::new(input.clone(), cell, cancelled);
                let origin = reader.origin();
                Box::new(
                    BatchScanOperator::new(
                        Box::new(reader),
                        schema.clone(),
                        projected_fields.clone(),
                        filter_fields.clone(),
                        pushed_predicate.clone(),
                    )
                    .with_origin(origin)
                    .with_error_tracker(error_tracker.clone()),
                )
            }
            PipelineSource::FixedFiles {
                paths,
                schema,
                projected_fields,
                filter_fields,
                pushed_predicate,
                error_tracker,
            } => Box::new(FixedFileScan {
                path: paths[morsel_id].clone(),
                schema: self.schema(),
                log_schema: schema.clone(),
                projected_fields: projected_fields.clone(),
                filter_fields: filter_fields.clone(),
                pushed_predicate: pushed_predicate.clone(),
                error_tracker: error_tracker.clone(),
                cancelled,
                stream: None,
            }),
            PipelineSource::JsonFiles {
                paths,
                projection,
                error_tracker,
            } => Box::new(JsonFileScan {
                path: paths[morsel_id].clone(),
                schema: self.schema(),
                projection: projection.clone(),
                error_tracker: error_tracker.clone(),
                cancelled,
                stream: None,
            }),
            PipelineSource::CsvFiles {
                paths,
                delimiter,
                projection,
                error_tracker,
            } => Box::new(CsvFileScan {
                path: paths[morsel_id].clone(),
                delimiter: *delimiter,
                schema: self.schema(),
                projection: projection.clone(),
                error_tracker: error_tracker.clone(),
                cancelled,
                stream: None,
            }),
            PipelineSource::FileRegex { input, scan } => {
                let cell = Self::cell(input.len(), morsel_id, total_morsels, morsel_bytes, split);
                let reader = FileRangeReader::new(input.clone(), cell, cancelled);
                let origin = reader.origin();
                Box::new(scan.open(Box::new(reader)).with_origin(origin))
            }
            PipelineSource::RegexFiles { paths, scan } => Box::new(RegexFileScan {
                path: paths[morsel_id].clone(),
                schema: scan.schema(),
                scan: scan.clone(),
                cancelled,
                stream: None,
            }),
            PipelineSource::ChunkedStream(_) => {
                unreachable!("chunked stream source is fed via spawn_chunked_feeder")
            }
            PipelineSource::BucketJoin(join) => join.open_morsel(morsel_id, total_morsels),
        }
    }

    /// The grid cell of a morsel; its reader aligns it to line boundaries.
    fn cell(
        len: usize,
        morsel_id: usize,
        total_morsels: usize,
        morsel_bytes: usize,
        split: MorselSplit,
    ) -> Range<usize> {
        match split {
            MorselSplit::DynamicStreaming => {
                morsel_id.saturating_mul(morsel_bytes)..(morsel_id + 1).saturating_mul(morsel_bytes)
            }
            MorselSplit::WorkerRanges => {
                let point = |idx: usize| len / total_morsels * idx + idx.min(len % total_morsels);
                point(morsel_id)..point(morsel_id + 1)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read_cell(input: &Arc<FileInput>, cell: Range<usize>, window: usize, step: usize) -> Vec<u8> {
        let mut reader =
            FileRangeReader::with_window(input.clone(), cell, Arc::new(AtomicBool::new(false)), vec![0; window]);
        let mut out = Vec::new();
        loop {
            let available = reader.fill_buf().unwrap();
            if available.is_empty() {
                break;
            }
            let count = available.len().min(step);
            out.extend_from_slice(&available[..count]);
            reader.consume(count);
        }
        out
    }

    /// For every grid, window size and consumption step, a cell's reader yields exactly the
    /// bytes of `aligned_range`, and the cells of a grid together yield the file once.
    #[test]
    fn range_readers_yield_the_aligned_ranges_of_every_grid() {
        let mut state = 7u64;
        let mut next = move |below: u64| {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (state >> 33) % below
        };
        for round in 0..200 {
            // Lines of very different lengths, with empty lines, CRLF, and sometimes no final newline.
            let mut data = Vec::new();
            for _ in 0..next(12) {
                let len = [0, 1, 2, 5, 17, 40, 150][next(7) as usize];
                data.extend((0..len).map(|_| b'a' + next(26) as u8));
                if next(8) == 0 {
                    data.push(b'\r');
                }
                data.push(b'\n');
            }
            if next(3) == 0 {
                data.extend((0..next(30)).map(|_| b'z'));
            }
            let input = Arc::new(FileInput::from_bytes(&data).unwrap());
            for cell_bytes in [1, 2, 3, 7, 16, 64, 1000] {
                let cells = data.len().div_ceil(cell_bytes).max(1);
                for (window, step) in [(TAIL_BYTES + 1, usize::MAX), (1, 1), (3, 2), (8, 5), (64, usize::MAX)] {
                    let mut whole = Vec::new();
                    for cell in 0..cells {
                        let (start, end) = (cell * cell_bytes, (cell + 1) * cell_bytes);
                        let expected = &data[aligned_range(&data, start, end)];
                        let actual = read_cell(&input, start..end, window, step);
                        assert_eq!(
                            actual,
                            expected,
                            "round {round}: cell {start}..{end} of {} bytes, window {window}, step {step}",
                            data.len()
                        );
                        whole.extend(actual);
                    }
                    assert_eq!(
                        whole, data,
                        "round {round}: cells of {cell_bytes} bytes cover the file once"
                    );
                }
            }
        }
    }

    /// `aligned_range` itself, exhaustively: for every layout of up to ten line bytes and
    /// newlines and every cell size, the cells of the grid partition the data.
    #[test]
    fn aligned_ranges_partition_every_small_newline_layout() {
        for len in 1usize..=10 {
            for layout in 0..1usize << len {
                let data: Vec<_> = (0..len)
                    .map(|index| if layout & (1 << index) == 0 { b'x' } else { b'\n' })
                    .collect();
                for cell_bytes in 1..=len + 1 {
                    let cells: Vec<_> = (0..len.div_ceil(cell_bytes))
                        .flat_map(|cell| {
                            data[aligned_range(&data, cell * cell_bytes, (cell + 1) * cell_bytes)]
                                .iter()
                                .copied()
                        })
                        .collect();
                    assert_eq!(cells, data, "layout={layout:b}, cell_bytes={cell_bytes}");
                }
            }
        }
    }

    #[test]
    fn a_cancelled_reader_and_a_shrunken_file_end_cleanly() {
        let data = b"first\nsecond\nthird\n";
        let input = Arc::new(FileInput::from_bytes(data).unwrap());
        let cancelled = Arc::new(AtomicBool::new(false));
        let mut reader = FileRangeReader::with_window(input, 0..data.len(), cancelled.clone(), vec![0; 4]);
        assert_eq!(reader.fill_buf().unwrap(), b"firs");
        cancelled.store(true, AtomicOrdering::Relaxed);
        assert!(reader.fill_buf().unwrap().is_empty());

        // The file is shorter than it was when its size was taken: reads end, they do not fail.
        let mut input = FileInput::from_bytes(b"first\nsec").unwrap();
        input.len = 100;
        let rest = read_cell(&Arc::new(input), 0..100, 64, usize::MAX);
        assert_eq!(rest, b"first\nsec");
    }
}
