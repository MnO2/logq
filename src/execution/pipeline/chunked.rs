//! Unified parallel chunked stream source for sequential/compressed files (`.gz`, `.zst`)
//! and quote-aware single-file CSV/TSV inputs.
//!
//! One background framer thread decompresses/reads the file once, slices record-aligned
//! byte chunks (newline-delimited for JSONL/fixed/regex, quote-aware RFC 4180 record-aligned
//! for CSV/TSV), and feeds them through a bounded channel to parallel worker threads.
//! Consumers preserve exact chunk order, first-failing-row error precedence, demand-driven
//! cancellation, and `--max-memory` accounting across streaming, aggregation, distinct, and
//! top-N pipelines.

use crate::common::types::Variables;
use crate::execution::batch::{BatchSchema, BatchStream, ColumnType};
use crate::execution::batch_scan::BatchScanOperator;
use crate::execution::csv_batch_scan::{CsvBatchScanOperator, read_csv_header_with_lines};
use crate::execution::datasource::{ErrorTracker, InputOrigin, ReaderError};
use crate::execution::field_analysis::JsonProjection;
use crate::execution::json_batch_scan::JsonBatchScanOperator;
use crate::execution::log_schema::LogSchema;
use crate::execution::memory::{MemoryReservation, MemoryTracker};
use crate::execution::regex_batch_scan::RegexScan;
use crate::execution::types::{CreateStreamError, Formula, StreamError, StreamResult};
use crate::functions::FunctionRegistry;
use std::io::{self, BufRead, BufReader, Read};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread::JoinHandle;

/// Minimum memory budget required to enable parallel chunked streaming; tighter budgets
/// fall back to single-thread streaming so the entire budget remains available to stateful
/// operators and external spill buffers.
pub(crate) const MIN_CHUNKED_STREAM_BUDGET: usize = 2 * 1024 * 1024;

/// Plain (uncompressed) CSV/TSV files at least this large use the quote-aware parallel
/// chunked stream source. Overrideable in tests via `LOGQ_CHUNKED_STREAM_MIN_BYTES`.
pub(crate) const DEFAULT_CSV_PARALLEL_THRESHOLD: u64 = 2 * 1024 * 1024;

/// Target chunk size for streaming pipelines (balances work-stealing, L2 residency, and
/// fast LIMIT cancellation).
pub(crate) const CHUNKED_STREAMING_BYTES: usize = 256 * 1024;

/// Target chunk size for full-scan aggregation / distinct / top-N pipelines (reduces
/// per-chunk merge overhead while keeping bounded queues compact).
pub(crate) const CHUNKED_AGGREGATE_BYTES: usize = 512 * 1024;

pub(crate) fn csv_parallel_threshold() -> u64 {
    std::env::var("LOGQ_CHUNKED_STREAM_MIN_BYTES")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(DEFAULT_CSV_PARALLEL_THRESHOLD)
}

/// Format-specific scanner configuration for a [`ChunkedStreamSource`].
#[derive(Clone)]
pub(crate) enum ChunkFormat {
    Json {
        projection: JsonProjection,
        error_tracker: ErrorTracker,
    },
    Delimited {
        delimiter: u8,
        projection: JsonProjection,
        error_tracker: ErrorTracker,
    },
    Regex {
        scan: RegexScan,
    },
    Fixed {
        schema: LogSchema,
        projected_fields: Vec<usize>,
        filter_fields: Vec<usize>,
        pushed_predicate: Option<(Formula, Variables, Arc<FunctionRegistry>)>,
        error_tracker: ErrorTracker,
    },
}

impl ChunkFormat {
    pub(crate) fn schema(&self) -> BatchSchema {
        match self {
            ChunkFormat::Json { projection, .. } => {
                let names = projection.json_column_names();
                BatchSchema {
                    types: vec![ColumnType::Mixed; names.len()],
                    names,
                }
            }
            ChunkFormat::Delimited { projection, .. } => BatchSchema {
                types: vec![ColumnType::Mixed; projection.column_names().len()],
                names: projection.column_names(),
            },
            ChunkFormat::Regex { scan } => scan.schema(),
            ChunkFormat::Fixed {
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

    fn open_error(&self, err: crate::execution::datasource::ReaderError) -> StreamError {
        StreamError::Get(CreateStreamError::from(err))
    }

    pub(crate) fn open_chunk(&self, chunk: StreamChunk, cancelled: Arc<AtomicBool>) -> Box<dyn BatchStream> {
        let csv_headers = chunk.csv_headers;
        let strip_bom = chunk.start_line == 1;
        let origin = Some(InputOrigin::known(chunk.source_label, chunk.start_line));
        let reader = ChunkReader {
            cursor: io::Cursor::new(chunk.data),
            _reservation: chunk.reservation,
            cancelled,
            terminal_read_error: chunk.terminal_read_error,
        };
        match self {
            ChunkFormat::Json {
                projection,
                error_tracker,
            } => Box::new(
                JsonBatchScanOperator::new_projected(Box::new(reader), projection.clone())
                    .with_origin(origin)
                    .with_strip_leading_bom(strip_bom)
                    .with_error_tracker(error_tracker.clone()),
            ),
            ChunkFormat::Delimited {
                delimiter,
                projection,
                error_tracker,
            } => {
                let headers = csv_headers.expect("delimited chunk carries parsed header row");
                Box::new(
                    CsvBatchScanOperator::new_projected_with_headers(
                        Box::new(reader),
                        *delimiter,
                        headers,
                        projection.clone(),
                    )
                    .with_origin(origin)
                    .with_error_tracker(error_tracker.clone()),
                )
            }
            ChunkFormat::Regex { scan } => Box::new(scan.open(Box::new(reader)).with_origin(origin)),
            ChunkFormat::Fixed {
                schema,
                projected_fields,
                filter_fields,
                pushed_predicate,
                error_tracker,
            } => Box::new(
                BatchScanOperator::new(
                    Box::new(reader),
                    schema.clone(),
                    projected_fields.clone(),
                    filter_fields.clone(),
                    pushed_predicate.clone(),
                )
                .with_origin(origin)
                .with_error_tracker(error_tracker.clone()),
            ),
        }
    }
}

/// Parallelizable stream-framed source over one file (`.gz`, `.zst`, or plain CSV/TSV).
#[derive(Clone)]
pub(crate) struct ChunkedStreamSource {
    pub(crate) input: ChunkInput,
    pub(crate) format: ChunkFormat,
}

/// What a [`ChunkedStreamSource`]'s framer reads, once, from the start.
#[derive(Clone, Debug)]
pub(crate) enum ChunkInput {
    /// A file, decompressed by its magic bytes or extension (`open_path`).
    Path(PathBuf),
    /// Standard input, with transparent gzip and zstd magic-byte auto-decompression. The
    /// planner lets a query read stdin only once (`StdinReadMoreThanOnce`), so nothing else
    /// consumes it.
    Stdin,
}

impl ChunkInput {
    pub(crate) fn label(&self) -> String {
        match self {
            ChunkInput::Path(path) => path.display().to_string(),
            ChunkInput::Stdin => "stdin".to_string(),
        }
    }
}

impl ChunkedStreamSource {
    pub(crate) fn schema(&self) -> BatchSchema {
        self.format.schema()
    }
}

/// One record-aligned byte chunk produced by the background framer thread.
pub(crate) struct StreamChunk {
    pub(crate) data: Vec<u8>,
    pub(crate) reservation: MemoryReservation,
    /// When `Some(msg)`, an underlying I/O or decompression error occurred immediately after
    /// `data`; the scanner processes every valid record in `data` first, then raises
    /// `StreamError::Reader(msg)`.
    pub(crate) terminal_read_error: Option<String>,
    pub(crate) csv_headers: Option<Arc<Vec<String>>>,
    pub(crate) source_label: String,
    pub(crate) start_line: usize,
}

/// Shared worker receiver handle returned by [`spawn_chunked_feeder`].
pub(crate) type ChunkReceiver = Arc<Mutex<mpsc::Receiver<(usize, StreamResult<StreamChunk>)>>>;

struct ChunkReader {
    cursor: io::Cursor<Vec<u8>>,
    _reservation: MemoryReservation,
    cancelled: Arc<AtomicBool>,
    terminal_read_error: Option<String>,
}

impl Read for ChunkReader {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        if self.cancelled.load(AtomicOrdering::Relaxed) {
            return Ok(0);
        }
        let n = self.cursor.read(output)?;
        if n == 0 {
            if let Some(msg) = &self.terminal_read_error {
                return Err(io::Error::other(msg.clone()));
            }
        }
        Ok(n)
    }
}

impl BufRead for ChunkReader {
    fn fill_buf(&mut self) -> io::Result<&[u8]> {
        if self.cancelled.load(AtomicOrdering::Relaxed) {
            return Ok(&[]);
        }
        let buf = self.cursor.fill_buf()?;
        if buf.is_empty() {
            if let Some(msg) = &self.terminal_read_error {
                return Err(io::Error::other(msg.clone()));
            }
        }
        Ok(buf)
    }

    fn consume(&mut self, amount: usize) {
        self.cursor.consume(amount);
    }
}

/// Choose target chunk byte size and channel depth based on mode and `--max-memory`.
/// Largest chunk for aggregation, DISTINCT and top-N without a memory budget
/// ([`ramped_chunk_bytes`]).
pub(crate) const CHUNKED_AGGREGATE_MAX_BYTES: usize = 2 * 1024 * 1024;

/// Chunks of one size grow by doubling every this many chunks.
const CHUNK_RAMP_STEP: usize = 8;

/// The largest chunk the framer may cut for a pipeline whose first chunks are `chunk_bytes`:
/// stateful sinks (aggregation, DISTINCT, top-N) without a memory budget let chunks grow, since
/// every chunk costs them a partial state or a heap of candidates; streaming pipelines and
/// budgeted runs keep the size they start with.
pub(crate) fn max_chunk_bytes(chunk_bytes: usize, memory: &MemoryTracker) -> usize {
    if memory.limit().is_none() && chunk_bytes == CHUNKED_AGGREGATE_BYTES {
        CHUNKED_AGGREGATE_MAX_BYTES
    } else {
        chunk_bytes
    }
}

/// The target size of chunk `index`: `first`, doubling every [`CHUNK_RAMP_STEP`] chunks up to
/// `max`. Small inputs still split into many chunks; large ones into fewer, larger ones. The
/// sizes depend on the chunk index only, never on the thread count, so where the chunks of an
/// input end — and so the order in which float sums add up — is the same at every `--threads`.
pub(crate) fn ramped_chunk_bytes(first: usize, max: usize, index: usize) -> usize {
    let doublings = (index / CHUNK_RAMP_STEP).min(usize::BITS as usize - 1) as u32;
    first.saturating_mul(1usize << doublings.min(20)).min(max.max(first))
}

pub(crate) fn chunk_params(base_bytes: usize, workers: usize, memory: &MemoryTracker) -> (usize, usize) {
    match memory.limit() {
        None => (base_bytes, (workers.saturating_mul(2)).max(2)),
        Some(budget) => {
            // Up to `depth + workers + 1` raw byte chunks can be live simultaneously
            // (channel buffer + active workers + framer scratch). Keep their combined
            // footprint <= ~1/8 of the shared budget so downstream stateful operators
            // (e.g. spilling ORDER BY) never lose their headroom to background framing.
            let depth = (workers / 2).clamp(1, 4);
            let live_chunks = depth.saturating_add(workers.max(1)).saturating_add(1);
            let target = (budget / live_chunks.saturating_mul(8)).clamp(32 * 1024, 128 * 1024);
            (target, depth)
        }
    }
}

type FramedChunk = (Vec<u8>, MemoryReservation, Option<String>);

/// Reserve `next_len` bytes for a chunk being framed, yielding briefly when other pipeline
/// stages (workers or consumers) temporarily hold the shared memory budget. Fails immediately
/// if this single chunk alone exceeds the entire budget or if no headroom frees up.
fn reserve_chunk_bytes(
    reservation: &mut MemoryReservation,
    next_len: usize,
    memory: &MemoryTracker,
    cancelled: &AtomicBool,
) -> StreamResult<bool> {
    if !reservation.is_enabled() {
        return Ok(true);
    }
    let Some(budget) = memory.limit() else {
        return Ok(true);
    };
    if next_len > budget {
        return Err(StreamError::MemoryBudgetExceeded);
    }
    if reservation.resize(next_len).is_ok() {
        return Ok(true);
    }
    let mut stagnant_polls = 0u32;
    let mut last_used = memory.used();
    loop {
        if cancelled.load(AtomicOrdering::Relaxed) {
            return Ok(false);
        }
        if reservation.resize(next_len).is_ok() {
            return Ok(true);
        }
        let used = memory.used();
        if used <= reservation.bytes() {
            return Err(StreamError::MemoryBudgetExceeded);
        }
        if used != last_used {
            stagnant_polls = 0;
            last_used = used;
        } else {
            stagnant_polls += 1;
            // Allow up to ~2s of downstream spill / UDF work before declaring a true stall.
            if stagnant_polls >= 400 {
                return Err(StreamError::MemoryBudgetExceeded);
            }
        }
        memory.wait_for_release(std::time::Duration::from_millis(5));
    }
}

/// Read complete `\n`-terminated lines into a chunk of at least `target_bytes`.
fn read_line_chunk(
    reader: &mut dyn BufRead,
    target_bytes: usize,
    memory: &MemoryTracker,
    cancelled: &AtomicBool,
) -> StreamResult<Option<FramedChunk>> {
    let mut data = Vec::new();
    let mut reservation = MemoryReservation::new(memory.clone());

    loop {
        if cancelled.load(AtomicOrdering::Relaxed) {
            return Ok(None);
        }
        let buf = match reader.fill_buf() {
            Ok(buf) => buf,
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) => return Ok(Some((data, reservation, Some(err.to_string())))),
        };
        if buf.is_empty() {
            return Ok((!data.is_empty()).then_some((data, reservation, None)));
        }

        let (take, finished) = if data.len() >= target_bytes {
            match memchr::memchr(b'\n', buf) {
                Some(pos) => (pos + 1, true),
                None => (buf.len(), false),
            }
        } else if data.len().saturating_add(buf.len()) >= target_bytes {
            let search_from = target_bytes - data.len();
            match memchr::memchr(b'\n', &buf[search_from..]) {
                Some(rel) => (search_from + rel + 1, true),
                None => (buf.len(), false),
            }
        } else {
            (buf.len(), false)
        };

        if data.is_empty() && !finished {
            data.reserve(target_bytes.min(64 * 1024));
        }
        let next_len = data.len().saturating_add(take);
        if !reserve_chunk_bytes(&mut reservation, next_len, memory, cancelled)? {
            return Ok(None);
        }
        data.extend_from_slice(&buf[..take]);
        reader.consume(take);

        if finished {
            return Ok(Some((data, reservation, None)));
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum QuoteState {
    Unquoted { field_start: bool },
    InQuotes,
    AfterClosingQuote,
}

/// Read quote-aware RFC 4180 CSV/TSV records into a chunk of at least `target_bytes`.
/// Never splits inside a quoted multiline field, while keeping malformed bare quotes inside
/// unquoted fields isolated to their own record.
fn read_csv_chunk(
    reader: &mut dyn BufRead,
    delimiter: u8,
    target_bytes: usize,
    memory: &MemoryTracker,
    cancelled: &AtomicBool,
) -> StreamResult<Option<FramedChunk>> {
    let mut data = Vec::new();
    let mut reservation = MemoryReservation::new(memory.clone());
    let mut state = QuoteState::Unquoted { field_start: true };

    loop {
        if cancelled.load(AtomicOrdering::Relaxed) {
            return Ok(None);
        }
        let buf = match reader.fill_buf() {
            Ok(buf) => buf,
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) => return Ok(Some((data, reservation, Some(err.to_string())))),
        };
        if buf.is_empty() {
            return Ok((!data.is_empty()).then_some((data, reservation, None)));
        }

        let mut cursor = 0usize;
        let mut finished = false;
        while cursor < buf.len() {
            match state {
                QuoteState::Unquoted { field_start } => match memchr::memchr2(b'"', b'\n', &buf[cursor..]) {
                    None => {
                        let last = buf[buf.len() - 1];
                        state = QuoteState::Unquoted {
                            field_start: last == delimiter,
                        };
                        cursor = buf.len();
                    }
                    Some(rel) => {
                        let pos = cursor + rel;
                        if buf[pos] == b'\n' {
                            cursor = pos + 1;
                            state = QuoteState::Unquoted { field_start: true };
                            if data.len().saturating_add(cursor) >= target_bytes {
                                finished = true;
                                break;
                            }
                        } else {
                            let is_field_start = if rel == 0 {
                                field_start
                            } else {
                                buf[pos - 1] == delimiter
                            };
                            cursor = pos + 1;
                            state = if is_field_start {
                                QuoteState::InQuotes
                            } else {
                                QuoteState::Unquoted { field_start: false }
                            };
                        }
                    }
                },
                QuoteState::InQuotes => match memchr::memchr(b'"', &buf[cursor..]) {
                    None => {
                        cursor = buf.len();
                    }
                    Some(rel) => {
                        cursor = cursor + rel + 1;
                        state = QuoteState::AfterClosingQuote;
                    }
                },
                QuoteState::AfterClosingQuote => {
                    let b = buf[cursor];
                    cursor += 1;
                    if b == b'"' {
                        state = QuoteState::InQuotes;
                    } else if b == delimiter {
                        state = QuoteState::Unquoted { field_start: true };
                    } else if b == b'\n' {
                        state = QuoteState::Unquoted { field_start: true };
                        if data.len().saturating_add(cursor) >= target_bytes {
                            finished = true;
                            break;
                        }
                    } else {
                        state = QuoteState::Unquoted { field_start: false };
                    }
                }
            }
        }

        if data.is_empty() && !finished {
            data.reserve(target_bytes.min(64 * 1024));
        }
        let next_len = data.len().saturating_add(cursor);
        if !reserve_chunk_bytes(&mut reservation, next_len, memory, cancelled)? {
            return Ok(None);
        }
        data.extend_from_slice(&buf[..cursor]);
        reader.consume(cursor);

        if finished {
            return Ok(Some((data, reservation, None)));
        }
    }
}

struct EofGuard {
    produced: usize,
    on_eof: Option<Box<dyn FnOnce(usize) + Send>>,
}

impl EofGuard {
    fn finish(&mut self) {
        if let Some(f) = self.on_eof.take() {
            f(self.produced);
        }
    }
}

impl Drop for EofGuard {
    fn drop(&mut self) {
        self.finish();
    }
}

/// Spawn the background framer thread for `source`.
///
/// `on_eof` is invoked with the exact number of chunks sent BEFORE the channel sender is
/// dropped, so consumers and workers never observe channel closure prior to `total_morsels`
/// being finalized.
pub(crate) fn spawn_chunked_feeder(
    source: ChunkedStreamSource,
    target_chunk_bytes: usize,
    max_chunk_bytes: usize,
    channel_capacity: usize,
    memory: MemoryTracker,
    cancelled: Arc<AtomicBool>,
    on_eof: Box<dyn FnOnce(usize) + Send>,
) -> StreamResult<(ChunkReceiver, JoinHandle<()>)> {
    let (tx, rx) = mpsc::sync_channel::<(usize, StreamResult<StreamChunk>)>(channel_capacity.max(1));
    let handle = std::thread::Builder::new()
        .name("logq-stream-frame".to_string())
        .spawn(move || {
            let mut guard = EofGuard {
                produced: 0,
                on_eof: Some(on_eof),
            };
            let run_result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let opened = match &source.input {
                    ChunkInput::Path(path) => crate::execution::datasource::open_path(path),
                    ChunkInput::Stdin => crate::execution::datasource::open_stdin(),
                };
                let raw = match opened {
                    Ok(reader) => reader,
                    Err(err) => {
                        if tx.send((0, Err(source.format.open_error(err)))).is_ok() {
                            guard.produced = 1;
                        }
                        return;
                    }
                };
                let source_label = source.input.label();
                let mut reader = BufReader::with_capacity(64 * 1024, raw);
                let mut current_line = 1usize;

                let (csv_delim, csv_headers) = match &source.format {
                    ChunkFormat::Delimited { delimiter, .. } => {
                        match read_csv_header_with_lines(&mut reader, *delimiter) {
                            Ok(Some((headers, header_newlines))) => {
                                current_line += header_newlines;
                                (Some(*delimiter), Some(Arc::new(headers)))
                            }
                            Ok(None) => return, // empty or BOM-only file -> 0 chunks
                            Err(err) => {
                                let line = (!matches!(err, ReaderError::Io(_))).then_some(1);
                                let err = err.with_context(Some(&source_label), line);
                                if tx.send((0, Err(StreamError::from(err)))).is_ok() {
                                    guard.produced = 1;
                                }
                                return;
                            }
                        }
                    }
                    _ => (None, None),
                };

                loop {
                    if cancelled.load(AtomicOrdering::Relaxed) {
                        break;
                    }
                    let target = ramped_chunk_bytes(target_chunk_bytes, max_chunk_bytes, guard.produced);
                    let next = match csv_delim {
                        Some(delim) => read_csv_chunk(&mut reader, delim, target, &memory, &cancelled),
                        None => read_line_chunk(&mut reader, target, &memory, &cancelled),
                    };
                    match next {
                        Ok(Some((data, reservation, terminal_read_error))) => {
                            let id = guard.produced;
                            let start_line = current_line;
                            current_line += memchr::memchr_iter(b'\n', &data).count();
                            let had_error = terminal_read_error.is_some();
                            let terminal_read_error = terminal_read_error.map(|msg| format!("{source_label}: {msg}"));
                            let chunk = StreamChunk {
                                data,
                                reservation,
                                terminal_read_error,
                                csv_headers: csv_headers.clone(),
                                source_label: source_label.clone(),
                                start_line,
                            };
                            if tx.send((id, Ok(chunk))).is_err() {
                                break;
                            }
                            guard.produced += 1;
                            if had_error {
                                break;
                            }
                        }
                        Ok(None) => break,
                        Err(err) => {
                            let id = guard.produced;
                            if tx.send((id, Err(err))).is_ok() {
                                guard.produced += 1;
                            }
                            break;
                        }
                    }
                }
            }));
            if run_result.is_err() {
                let id = guard.produced;
                if tx
                    .send((id, Err(StreamError::General("stream framer panicked".into()))))
                    .is_ok()
                {
                    guard.produced += 1;
                }
            }
            // Finalize `total_morsels` BEFORE dropping `tx`, eliminating any race where
            // workers observe channel closure and exit before EOF count is visible.
            guard.finish();
            drop(tx);
        })
        .map_err(|error| StreamError::General(format!("could not start stream framer: {error}")))?;

    Ok((Arc::new(Mutex::new(rx)), handle))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution::batch::BatchToRowAdapter;
    use crate::execution::csv_batch_scan::{CsvRowReader, read_csv_header};

    struct TrickleReader<'a> {
        data: &'a [u8],
        pos: usize,
        step: usize,
        fail_at: Option<usize>,
    }

    impl Read for TrickleReader<'_> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            if let Some(fail_at) = self.fail_at {
                if self.pos >= fail_at {
                    return Err(io::Error::other("injected read error"));
                }
            }
            if self.pos >= self.data.len() {
                return Ok(0);
            }
            let limit = self.fail_at.map_or(self.data.len(), |f| f.min(self.data.len()));
            let take = buf.len().min(self.step).min(limit - self.pos);
            buf[..take].copy_from_slice(&self.data[self.pos..self.pos + take]);
            self.pos += take;
            Ok(take)
        }
    }

    #[test]
    fn csv_chunk_framer_preserves_records_across_arbitrary_buffers_and_chunk_sizes() {
        let body = "\
1,\"line1\nline2\",\"a\"\"b\nc\",10\r\n\
2,plain,\"\",\"\"\"\"\n\
3,\"multi\r\ncrlf\",42,true\r\n\
4,no_trailing_newline,99,false";
        let full = format!("id,a,b,c\n{body}");

        let mut oracle_reader = CsvRowReader::new(b',', None);
        let mut oracle_buf = BufReader::new(full.as_bytes());
        let mut oracle_rows = Vec::new();
        while let Some(rec) = oracle_reader.read_record(&mut oracle_buf).unwrap() {
            oracle_rows.push(rec);
        }
        assert_eq!(oracle_rows.len(), 4);

        let memory = MemoryTracker::new(None);
        let cancelled = AtomicBool::new(false);
        let proj = JsonProjection::from_roots(vec!["id".into(), "a".into(), "b".into(), "c".into()]);

        for step in [1, 2, 3, 7, 19, 128] {
            for target in [1, 4, 16, 32, 1024] {
                let mut rdr = BufReader::with_capacity(
                    step,
                    TrickleReader {
                        data: full.as_bytes(),
                        pos: 0,
                        step,
                        fail_at: None,
                    },
                );
                let headers = Arc::new(read_csv_header(&mut rdr, b',').unwrap().unwrap());
                let mut decoded = Vec::new();
                while let Some((chunk_bytes, res, terminal)) =
                    read_csv_chunk(&mut rdr, b',', target, &memory, &cancelled).unwrap()
                {
                    assert!(terminal.is_none());
                    let mut scan = CsvBatchScanOperator::new_projected_with_headers(
                        Box::new(ChunkReader {
                            cursor: io::Cursor::new(chunk_bytes),
                            _reservation: res,
                            cancelled: Arc::new(AtomicBool::new(false)),
                            terminal_read_error: None,
                        }),
                        b',',
                        headers.clone(),
                        proj.clone(),
                    );
                    while let Some(batch) = scan.next_batch().unwrap() {
                        for row in 0..batch.len {
                            let vals: Vec<_> = (0..4)
                                .map(|col| BatchToRowAdapter::extract_value(&batch.columns[col], row))
                                .collect();
                            decoded.push(vals);
                        }
                    }
                }
                assert_eq!(decoded.len(), oracle_rows.len(), "step={step}, target={target}");
                for (row_idx, vals) in decoded.iter().enumerate() {
                    for (col_idx, name) in ["id", "a", "b", "c"].iter().enumerate() {
                        assert_eq!(
                            &vals[col_idx],
                            oracle_rows[row_idx].get_field_value(name).unwrap(),
                            "step={step}, target={target}, row={row_idx}, col={name}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn line_and_csv_framers_preserve_valid_prefix_before_io_error() {
        let data = b"{\"a\":1}\n{\"a\":2}\n{\"a\":3}\n";
        let memory = MemoryTracker::new(None);
        let cancelled = AtomicBool::new(false);
        // Inject error mid-line 3: lines 1 and 2 must be decoded before error fires.
        let mut rdr = BufReader::with_capacity(
            4,
            TrickleReader {
                data,
                pos: 0,
                step: 4,
                fail_at: Some(20),
            },
        );
        let (chunk_bytes, res, terminal) = read_line_chunk(&mut rdr, 1024, &memory, &cancelled).unwrap().unwrap();
        assert!(terminal.is_some());
        let mut scan = JsonBatchScanOperator::new_projected(
            Box::new(ChunkReader {
                cursor: io::Cursor::new(chunk_bytes),
                _reservation: res,
                cancelled: Arc::new(AtomicBool::new(false)),
                terminal_read_error: terminal,
            }),
            JsonProjection::from_roots(vec!["a".into()]),
        );
        let batch = scan.next_batch().unwrap().unwrap();
        assert_eq!(batch.len, 2);
        assert!(scan.next_batch().is_err());
    }
}

#[cfg(test)]
mod ramp_tests {
    use super::*;

    #[test]
    fn chunks_double_every_ramp_step_up_to_the_maximum() {
        let first = CHUNKED_AGGREGATE_BYTES;
        let sizes: Vec<usize> = (0..40)
            .map(|index| ramped_chunk_bytes(first, CHUNKED_AGGREGATE_MAX_BYTES, index))
            .collect();
        assert!(sizes[..8].iter().all(|&size| size == first));
        assert!(sizes[8..16].iter().all(|&size| size == 2 * first));
        assert_eq!(sizes[24], CHUNKED_AGGREGATE_MAX_BYTES);
        assert_eq!(sizes[39], CHUNKED_AGGREGATE_MAX_BYTES);
        // Streaming and budgeted pipelines keep one size.
        assert!((0..100).all(|index| ramped_chunk_bytes(1000, 1000, index) == 1000));
        assert_eq!(
            ramped_chunk_bytes(first, CHUNKED_AGGREGATE_MAX_BYTES, usize::MAX),
            CHUNKED_AGGREGATE_MAX_BYTES
        );
        let unbudgeted = MemoryTracker::new(None);
        assert_eq!(max_chunk_bytes(first, &unbudgeted), CHUNKED_AGGREGATE_MAX_BYTES);
        assert_eq!(
            max_chunk_bytes(CHUNKED_STREAMING_BYTES, &unbudgeted),
            CHUNKED_STREAMING_BYTES
        );
        assert_eq!(max_chunk_bytes(first, &MemoryTracker::new(Some(64 << 20))), first);
    }
}
