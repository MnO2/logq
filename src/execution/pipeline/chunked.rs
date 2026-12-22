//! Unified parallel chunked stream source for sequential/compressed files (`.gz`, `.zst`)
//! and quote-aware single-file CSV/TSV inputs.
//!
//! One background framer thread decompresses/reads the file once, slices record-aligned
//! byte chunks (newline-delimited for JSONL/fixed/regex, quote-aware RFC 4180 record-aligned
//! for CSV/TSV), and feeds them through a bounded channel to parallel worker threads.
//! Consumers preserve exact chunk order, first-failing-row error precedence, demand-driven
//! cancellation, and `--max-memory` accounting across streaming, aggregation, distinct, and
//! top-N pipelines.
//!
//! **Stopping.** A pipe can stay open and silent for ever, so a scan that is over (an error, a
//! `LIMIT`) must not wait for the framer's read to return. Around every read the framer leaves what
//! it holds in its [`FramerLink`]: the sending end of the channel and the memory charge of the chunk
//! it is cutting. Whoever stops the scan takes both, which ends the workers that wait for a chunk
//! and gives the memory back, and leaves the thread to a read that nobody waits for.

use crate::common::types::Variables;
use crate::execution::batch::{BatchSchema, BatchStream, ColumnType};
use crate::execution::batch_scan::BatchScanOperator;
use crate::execution::csv_batch_scan::{CsvBatchScanOperator, read_csv_header_with_lines};
use crate::execution::datasource::{ErrorTracker, InputOrigin, ReaderError};
use crate::execution::field_analysis::JsonProjection;
use crate::execution::json_batch_scan::JsonBatchScanOperator;
use crate::execution::log_schema::LogSchema;
use crate::execution::memory::{MemoryReservation, MemoryTracker};
use crate::execution::pipeline::progress::{Refused, Turn};
use crate::execution::probe::{Lane, Wait};
use crate::execution::regex_batch_scan::RegexScan;
use crate::execution::types::{CreateStreamError, Formula, StreamError, StreamResult};
use crate::functions::FunctionRegistry;
use std::io::{self, BufRead, BufReader, Read};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex, MutexGuard, mpsc};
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
            _charge: chunk.charge,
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
    /// Anonymous spooled `stdin` handle shared across multiple scans.
    SpooledStdin(crate::common::types::StdinSpool),
}

impl ChunkInput {
    /// Whether a read can wait for another program: on a pipe or a terminal, not on a file.
    fn waits_for_writer(&self) -> bool {
        match self {
            ChunkInput::Path(path) => std::fs::metadata(path).is_ok_and(|metadata| !metadata.is_file()),
            ChunkInput::Stdin => true,
            ChunkInput::SpooledStdin(_) => false,
        }
    }

    pub(crate) fn label(&self) -> String {
        match self {
            ChunkInput::Path(path) => path.display().to_string(),
            ChunkInput::Stdin | ChunkInput::SpooledStdin(_) => "stdin".to_string(),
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
    pub(crate) charge: ChunkCharge,
    /// When `Some(msg)`, an underlying I/O or decompression error occurred immediately after
    /// `data`; the scanner processes every valid record in `data` first, then raises
    /// `StreamError::Reader(msg)`.
    pub(crate) terminal_read_error: Option<String>,
    pub(crate) csv_headers: Option<Arc<Vec<String>>>,
    pub(crate) source_label: String,
    pub(crate) start_line: usize,
}

type FramedItem = (usize, StreamResult<StreamChunk>);

/// The workers' end of a framer: chunks in input order.
#[derive(Clone)]
pub(crate) struct ChunkFeed {
    format: ChunkFormat,
    receiver: Arc<Mutex<mpsc::Receiver<FramedItem>>>,
    link: Arc<FramerLink>,
}

impl ChunkFeed {
    /// The next chunk with its number, once `admit` lets that number in; `None` if there is none,
    /// or none that is needed.
    ///
    /// The receiver stays locked until then. Chunks arrive in order, so one worker waits in `admit`
    /// at most, and it is the one that is due next: the consumer wakes a single worker per morsel
    /// that it takes, and no other can take that wake-up while the one that is due sleeps on.
    pub(crate) fn next(&self, admit: impl FnOnce(usize) -> bool) -> Option<FramedItem> {
        let receiver = self.receiver.lock().unwrap_or_else(|e| e.into_inner());
        let (id, chunk) = {
            let _waits = self.link.memory.probe().wait(Wait::Chunk);
            receiver.recv().ok()?
        };
        admit(id).then_some((id, chunk))
    }

    pub(crate) fn open(&self, chunk: StreamChunk, cancelled: Arc<AtomicBool>) -> Box<dyn BatchStream> {
        self.format.open_chunk(chunk, cancelled)
    }

    /// Cut no more chunks. The workers have received every chunk before one that failed, so nothing
    /// that is still needed comes after it.
    pub(crate) fn end_input(&self) {
        self.link.stop();
    }

    #[cfg(test)]
    pub(crate) fn of_chunks(format: ChunkFormat, chunks: Vec<StreamChunk>) -> Self {
        let (sender, receiver) = mpsc::sync_channel(chunks.len());
        for (id, chunk) in chunks.into_iter().enumerate() {
            sender.send((id, Ok(chunk))).unwrap();
        }
        ChunkFeed {
            format,
            receiver: Arc::new(Mutex::new(receiver)),
            link: Arc::new(FramerLink::new(sender, MemoryTracker::default())),
        }
    }
}

/// What the framer is doing, as far as somebody who stops it has to know.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FramerPhase {
    /// Cutting or sending a chunk. It looks at the phase again before it reads.
    Framing,
    /// Waiting for its input. What it holds is in the link.
    Reading,
    /// Told to stop, while it was reading or not. It ends as soon as it looks.
    Stopped { in_read: bool },
}

/// Shared by the framer and the scan that it feeds, so that either can end first.
pub(crate) struct FramerLink {
    state: Mutex<FramerState>,
    memory: MemoryTracker,
}

struct FramerState {
    phase: FramerPhase,
    /// Dropped when the framer ends or is stopped: the workers see the end of the channel.
    sender: Option<mpsc::SyncSender<FramedItem>>,
    /// The charge of the chunk that is being cut.
    charge: Option<ChunkCharge>,
}

impl FramerLink {
    fn new(sender: mpsc::SyncSender<FramedItem>, memory: MemoryTracker) -> Self {
        FramerLink {
            state: Mutex::new(FramerState {
                phase: FramerPhase::Framing,
                sender: Some(sender),
                charge: None,
            }),
            memory,
        }
    }

    fn lock(&self) -> MutexGuard<'_, FramerState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn is_stopped(&self) -> bool {
        matches!(self.lock().phase, FramerPhase::Stopped { .. })
    }

    /// Run `read`, which may wait for the input for as long as it likes. `None` if the scan was
    /// stopped before or meanwhile.
    fn read<T>(&self, read: impl FnOnce() -> T) -> Option<T> {
        {
            let mut state = self.lock();
            if state.phase != FramerPhase::Framing {
                return None;
            }
            state.phase = FramerPhase::Reading;
        }
        let result = {
            let _waits = self.memory.probe().wait(Wait::Input);
            read()
        };
        let mut state = self.lock();
        if state.phase != FramerPhase::Reading {
            return None;
        }
        state.phase = FramerPhase::Framing;
        Some(result)
    }

    /// Begin a chunk that is charged as it grows.
    fn begin_chunk(&self, charge: ChunkCharge) {
        self.lock().charge = Some(charge);
    }

    /// Charge the chunk `bytes` in all, waiting for room if it has to; `false` if the scan was
    /// stopped.
    fn grow_chunk(&self, bytes: usize) -> bool {
        // Not in the link while it waits: nobody else needs it, and `stop` ends the wait.
        let Some(mut charge) = self.lock().charge.take() else {
            return false;
        };
        let goes_on = charge.grow(bytes, || self.is_stopped());
        if goes_on {
            self.lock().charge = Some(charge);
        }
        goes_on
    }

    /// The charge of the finished chunk, which now goes with it.
    fn finish_chunk(&self) -> Option<ChunkCharge> {
        self.lock().charge.take()
    }

    /// Send an item, waiting for a place in the channel; `false` if nobody will receive it.
    fn send(&self, id: usize, item: StreamResult<StreamChunk>) -> bool {
        let sender = self.lock().sender.clone();
        let _waits = self.memory.probe().wait(Wait::Send);
        sender.is_some_and(|sender| sender.send((id, item)).is_ok())
    }

    /// The framer is at its end.
    fn close(&self) {
        let sender = self.lock().sender.take();
        drop(sender);
    }

    /// Stop the framer without waiting for it. Returns whether it was waiting for its input, which
    /// may never come. Workers that wait for a chunk see the end of the channel: at once in that
    /// case, and when the framer has looked at the phase otherwise.
    fn stop(&self) -> bool {
        let (in_read, held) = {
            let mut state = self.lock();
            let in_read = match state.phase {
                FramerPhase::Framing => false,
                FramerPhase::Reading => true,
                FramerPhase::Stopped { in_read } => return in_read,
            };
            state.phase = FramerPhase::Stopped { in_read };
            let held = in_read.then(|| (state.sender.take(), state.charge.take()));
            (in_read, held)
        };
        // Without the lock: a charge that is dropped wakes others.
        drop(held);
        self.memory.notify_waiters();
        in_read
    }
}

/// The framer thread, for whoever started the scan.
pub(crate) struct Framer {
    link: Arc<FramerLink>,
    thread: JoinHandle<()>,
    waits_for_writer: bool,
}

impl Framer {
    pub(crate) fn stop(&self) {
        self.link.stop();
    }

    /// End the framer. Call after the workers have ended: they are what a full channel waits for.
    ///
    /// Everything that it holds is back when this returns. The thread is over too, unless it waits
    /// for another program to write: then it ends with the next byte, the end of the pipe or the
    /// process, and touches nothing but its own buffer until then.
    pub(crate) fn end(self) {
        let in_read = self.link.stop();
        if in_read && self.waits_for_writer {
            return;
        }
        let _ = self.thread.join();
    }
}

struct ChunkReader {
    cursor: io::Cursor<Vec<u8>>,
    _charge: ChunkCharge,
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

/// What a chunk is charged to `--max-memory`, from the start of its framing until a worker has
/// scanned it.
pub(crate) struct ChunkCharge {
    reservation: MemoryReservation,
    /// The chunks of this input that are being framed, queued or scanned, this one included.
    live: Arc<AtomicUsize>,
}

impl ChunkCharge {
    pub(crate) fn new(memory: &MemoryTracker, live: &Arc<AtomicUsize>) -> Self {
        live.fetch_add(1, AtomicOrdering::SeqCst);
        Self {
            reservation: MemoryReservation::new(memory.clone()),
            live: live.clone(),
        }
    }

    /// Whether the chunk being framed is the next that a worker gets. While an earlier one is
    /// queued or scanned, what that chunk holds comes back. With none left the workers wait for
    /// this very chunk, and the operators above them keep their state meanwhile.
    fn turn(&self) -> Turn {
        if self.live.load(AtomicOrdering::SeqCst) == 1 {
            Turn::Next
        } else {
            Turn::Queued
        }
    }

    /// Charge `bytes` in all for the chunk being framed, or pass it on with what it has been charged
    /// so far if it is next and does not fit. Returns `false` if `is_stopped` says so.
    fn grow(&mut self, bytes: usize, is_stopped: impl Fn() -> bool) -> bool {
        if self.reservation.resize(bytes).is_ok() {
            return true;
        }
        let memory = self.reservation.tracker();
        let budget = memory.limit().unwrap_or(usize::MAX);
        let mut goes_on = true;
        memory.wait_until(|| {
            if is_stopped() {
                goes_on = false;
                return true;
            }
            self.reservation.resize(bytes).is_ok()
                || match self.turn().when_refused(budget) {
                    Refused::Wait => false,
                    // `MIN_CHUNKED_STREAM_BUDGET` is far above a budget that cannot be spilled under.
                    Refused::PassUncharged | Refused::Fail => {
                        memory.probe().passed_uncharged();
                        true
                    }
                }
        });
        goes_on
    }
}

impl Drop for ChunkCharge {
    fn drop(&mut self) {
        let _ = self.reservation.resize(0);
        self.live.fetch_sub(1, AtomicOrdering::SeqCst);
        // A framer that waits may now go on, also when this chunk had passed uncharged.
        self.reservation.tracker().notify_waiters();
    }
}

/// The bytes of a chunk, and the error that ended the input right after them.
type FramedChunk = (Vec<u8>, Option<String>);

/// The buffered input, read if there is none; empty at its end. `None` if the scan was stopped.
fn fill<'r>(reader: &'r mut dyn BufRead, link: &FramerLink) -> Option<io::Result<&'r [u8]>> {
    loop {
        match link.read(|| reader.fill_buf().map(<[u8]>::is_empty))? {
            Ok(true) => return Some(Ok(&[])),
            // Not read again: there is something in the buffer.
            Ok(false) => return Some(reader.fill_buf()),
            Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
            Err(err) => return Some(Err(err)),
        }
    }
}

/// Read complete `\n`-terminated lines into a chunk of at least `target_bytes`.
fn read_line_chunk(reader: &mut dyn BufRead, target_bytes: usize, link: &FramerLink) -> Option<FramedChunk> {
    let mut data = Vec::new();

    loop {
        let buf = match fill(reader, link)? {
            Ok([]) => return (!data.is_empty()).then_some((data, None)),
            Ok(buf) => buf,
            Err(err) => return Some((data, Some(err.to_string()))),
        };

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
        if !link.grow_chunk(next_len) {
            return None;
        }
        data.extend_from_slice(&buf[..take]);
        reader.consume(take);

        if finished {
            return Some((data, None));
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum QuoteState {
    Unquoted { field_start: bool },
    InQuotes,
    AfterClosingQuote,
    AfterClosingQuoteCr,
    SkipToNewline,
}

/// Read quote-aware RFC 4180 CSV/TSV records into a chunk of at least `target_bytes`.
/// Never splits inside a quoted multiline field, while keeping malformed bare quotes inside
/// unquoted fields isolated to their own record.
fn read_csv_chunk(
    reader: &mut dyn BufRead,
    delimiter: u8,
    target_bytes: usize,
    link: &FramerLink,
) -> Option<FramedChunk> {
    let mut data = Vec::new();
    let mut state = QuoteState::Unquoted { field_start: true };

    loop {
        let buf = match fill(reader, link)? {
            Ok([]) => return (!data.is_empty()).then_some((data, None)),
            Ok(buf) => buf,
            Err(err) => return Some((data, Some(err.to_string()))),
        };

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
                                QuoteState::SkipToNewline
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
                    } else if b == b'\r' {
                        state = QuoteState::AfterClosingQuoteCr;
                    } else if b == b'\n' {
                        state = QuoteState::Unquoted { field_start: true };
                        if data.len().saturating_add(cursor) >= target_bytes {
                            finished = true;
                            break;
                        }
                    } else {
                        state = QuoteState::SkipToNewline;
                    }
                }
                QuoteState::AfterClosingQuoteCr => {
                    let b = buf[cursor];
                    cursor += 1;
                    if b == b'\n' {
                        state = QuoteState::Unquoted { field_start: true };
                        if data.len().saturating_add(cursor) >= target_bytes {
                            finished = true;
                            break;
                        }
                    } else {
                        state = QuoteState::SkipToNewline;
                    }
                }
                QuoteState::SkipToNewline => match memchr::memchr(b'\n', &buf[cursor..]) {
                    None => {
                        cursor = buf.len();
                    }
                    Some(rel) => {
                        cursor = cursor + rel + 1;
                        state = QuoteState::Unquoted { field_start: true };
                        if data.len().saturating_add(cursor) >= target_bytes {
                            finished = true;
                            break;
                        }
                    }
                },
            }
        }

        if data.is_empty() && !finished {
            data.reserve(target_bytes.min(64 * 1024));
        }
        let next_len = data.len().saturating_add(cursor);
        if !link.grow_chunk(next_len) {
            return None;
        }
        data.extend_from_slice(&buf[..cursor]);
        reader.consume(cursor);

        if finished {
            return Some((data, None));
        }
    }
}

/// Reports the end of the input once, whatever way the framer ends: first the number of chunks,
/// then the end of the channel, so that nobody sees a closed channel without knowing the number.
struct EofGuard {
    produced: usize,
    on_eof: Option<Box<dyn FnOnce(usize) + Send>>,
    link: Arc<FramerLink>,
}

impl EofGuard {
    fn send(&mut self, item: StreamResult<StreamChunk>) -> bool {
        let is_sent = self.link.send(self.produced, item);
        self.produced += usize::from(is_sent);
        is_sent
    }
}

impl Drop for EofGuard {
    fn drop(&mut self) {
        if let Some(on_eof) = self.on_eof.take() {
            on_eof(self.produced);
        }
        self.link.close();
    }
}

/// Start the framer thread of `source`. `on_eof` gets the number of chunks that were sent.
pub(crate) fn spawn_chunked_feeder(
    source: ChunkedStreamSource,
    target_chunk_bytes: usize,
    max_chunk_bytes: usize,
    channel_capacity: usize,
    memory: MemoryTracker,
    on_eof: Box<dyn FnOnce(usize) + Send>,
) -> StreamResult<(ChunkFeed, Framer)> {
    let (sender, receiver) = mpsc::sync_channel::<FramedItem>(channel_capacity.max(1));
    let link = Arc::new(FramerLink::new(sender, memory));
    let feed = ChunkFeed {
        format: source.format.clone(),
        receiver: Arc::new(Mutex::new(receiver)),
        link: link.clone(),
    };
    let waits_for_writer = source.input.waits_for_writer();
    let mut guard = EofGuard {
        produced: 0,
        on_eof: Some(on_eof),
        link: link.clone(),
    };
    let running = link.memory.probe().thread();
    let thread = std::thread::Builder::new()
        .name("logq-stream-frame".to_string())
        .spawn(move || {
            let _running = running;
            let framed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                frame_input(&source, target_chunk_bytes, max_chunk_bytes, &mut guard)
            }));
            if framed.is_err() {
                guard.send(Err(StreamError::General("stream framer panicked".into())));
            }
        })
        .map_err(|error| StreamError::General(format!("could not start stream framer: {error}")))?;
    let framer = Framer {
        link,
        thread,
        waits_for_writer,
    };
    Ok((feed, framer))
}

/// Cut the input into chunks and send them; `None` if the scan was stopped before its end.
fn frame_input(source: &ChunkedStreamSource, first_bytes: usize, max_bytes: usize, out: &mut EofGuard) -> Option<()> {
    let link = out.link.clone();
    // Opening a pipe waits for its writer too, and so does looking at its first bytes.
    let opened = link.read(|| match &source.input {
        ChunkInput::Path(path) => crate::execution::datasource::open_path(path),
        ChunkInput::Stdin => crate::execution::datasource::open_stdin(),
        ChunkInput::SpooledStdin(spool) => crate::execution::datasource::open_spooled_stdin(spool),
    })?;
    let raw = match opened {
        Ok(reader) => reader,
        Err(err) => {
            out.send(Err(source.format.open_error(err)));
            return None;
        }
    };
    let source_label = source.input.label();
    let mut reader = BufReader::with_capacity(64 * 1024, raw);
    let mut current_line = 1usize;

    let (csv_delim, csv_headers) = match &source.format {
        ChunkFormat::Delimited { delimiter, .. } => {
            match link.read(|| read_csv_header_with_lines(&mut reader, *delimiter))? {
                Ok(Some((headers, header_newlines))) => {
                    current_line += header_newlines;
                    (Some(*delimiter), Some(Arc::new(headers)))
                }
                Ok(None) => return None, // empty or BOM-only file -> 0 chunks
                Err(err) => {
                    let line = (!matches!(err, ReaderError::Io(_))).then_some(1);
                    let err = err.with_context(Some(&source_label), line);
                    out.send(Err(StreamError::from(err)));
                    return None;
                }
            }
        }
        _ => (None, None),
    };

    let live = Arc::new(AtomicUsize::new(0));
    loop {
        let _lane = link.memory.probe().enter(Lane::Chunk(out.produced));
        let target = ramped_chunk_bytes(first_bytes, max_bytes, out.produced);
        link.begin_chunk(ChunkCharge::new(&link.memory, &live));
        let (data, read_error) = match csv_delim {
            Some(delim) => read_csv_chunk(&mut reader, delim, target, &link)?,
            None => read_line_chunk(&mut reader, target, &link)?,
        };
        let start_line = current_line;
        current_line += memchr::memchr_iter(b'\n', &data).count();
        let had_error = read_error.is_some();
        let chunk = StreamChunk {
            data,
            charge: link.finish_chunk()?,
            terminal_read_error: read_error.map(|msg| format!("{source_label}: {msg}")),
            csv_headers: csv_headers.clone(),
            source_label: source_label.clone(),
            start_line,
        };
        if !out.send(Ok(chunk)) || had_error {
            return None;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution::batch::BatchToRowAdapter;
    use crate::execution::csv_batch_scan::{CsvRowReader, read_csv_header};
    use crate::execution::pipeline::test_support::{PATIENCE, within_patience};
    use std::time::Duration;

    /// The link of a framer that the test plays itself.
    fn test_link(memory: &MemoryTracker) -> FramerLink {
        FramerLink::new(mpsc::sync_channel(1).0, memory.clone())
    }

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

        let link = test_link(&MemoryTracker::new(None));
        let live = Arc::default();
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
                loop {
                    link.begin_chunk(ChunkCharge::new(&link.memory, &live));
                    let Some((chunk_bytes, terminal)) = read_csv_chunk(&mut rdr, b',', target, &link) else {
                        break;
                    };
                    let charge = link.finish_chunk().unwrap();
                    assert!(terminal.is_none());
                    let mut scan = CsvBatchScanOperator::new_projected_with_headers(
                        Box::new(ChunkReader {
                            cursor: io::Cursor::new(chunk_bytes),
                            _charge: charge,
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
        let link = test_link(&MemoryTracker::new(None));
        link.begin_chunk(ChunkCharge::new(&link.memory, &Arc::default()));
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
        let (chunk_bytes, terminal) = read_line_chunk(&mut rdr, 1024, &link).unwrap();
        let charge = link.finish_chunk().unwrap();
        assert!(terminal.is_some());
        let mut scan = JsonBatchScanOperator::new_projected(
            Box::new(ChunkReader {
                cursor: io::Cursor::new(chunk_bytes),
                _charge: charge,
                cancelled: Arc::new(AtomicBool::new(false)),
                terminal_read_error: terminal,
            }),
            JsonProjection::from_roots(vec!["a".into()]),
        );
        let batch = scan.next_batch().unwrap().unwrap();
        assert_eq!(batch.len, 2);
        assert!(scan.next_batch().is_err());
    }

    /// The operators above keep the budget full while the workers wait for input. One thread
    /// reads on without charging its buffer, so the framer must too: one chunk at a time, the
    /// next one only when a worker is done with the one before, and a record larger than the
    /// whole budget as well.
    #[test]
    fn chunks_pass_one_at_a_time_while_the_budget_is_full() {
        within_patience(|| {
            const BUDGET: usize = 256 * 1024;
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("rows.jsonl");
            let mut text = String::new();
            for id in 0..2_000 {
                text.push_str(&format!("{{\"id\":{id},\"pad\":\"{}\"}}\n", "x".repeat(60)));
            }
            text.push_str(&format!("{{\"id\":2000,\"pad\":\"{}\"}}\n", "y".repeat(2 * BUDGET)));
            text.push_str("{\"id\":2001}\n");
            std::fs::write(&path, &text).unwrap();

            let memory = MemoryTracker::new(Some(BUDGET));
            let mut state = MemoryReservation::new(memory.clone());
            state.resize(BUDGET).unwrap();
            let target = 32 * 1024;
            let (feed, framer) = spawn_chunked_feeder(
                ChunkedStreamSource {
                    input: ChunkInput::Path(path),
                    format: ChunkFormat::Json {
                        projection: JsonProjection::from_roots(vec!["id".into()]),
                        error_tracker: ErrorTracker::default(),
                    },
                },
                target,
                target,
                4,
                memory.clone(),
                Box::new(|_| {}),
            )
            .unwrap();
            let receiver = feed.receiver.lock().unwrap();
            let mut read = String::new();
            let mut chunks = 0;
            loop {
                let (id, chunk) = match receiver.recv_timeout(PATIENCE / 4) {
                    Ok(next) => next,
                    Err(mpsc::RecvTimeoutError::Disconnected) => break,
                    Err(mpsc::RecvTimeoutError::Timeout) => panic!("the framer passed {chunks} chunks on and no more"),
                };
                let chunk = chunk.unwrap_or_else(|error| panic!("chunk {id}: {error}"));
                assert_eq!(id, chunks);
                if chunks < 3 {
                    // The worker is still scanning this one.
                    assert!(receiver.recv_timeout(Duration::from_millis(30)).is_err(), "chunk {id}");
                }
                read.push_str(std::str::from_utf8(&chunk.data).unwrap());
                chunks += 1;
            }
            assert!(read == text && chunks > 4, "{} of {} bytes", read.len(), text.len());
            framer.end();
            assert_eq!(memory.used(), state.bytes());
        });
    }
}

/// A pipe that stays open: its reader cannot be woken, and nothing may wait for it.
#[cfg(all(test, unix))]
mod open_pipe_tests {
    use super::*;
    use crate::execution::pipeline::test_support::within_patience;
    use std::io::Write;

    struct OpenPipe {
        writer: std::fs::File,
        feed: ChunkFeed,
        framer: Framer,
        memory: MemoryTracker,
        ended_with: mpsc::Receiver<usize>,
        _directory: tempfile::TempDir,
    }

    /// A framer over a pipe that has `chunks` full chunks and the beginning of another.
    fn open_pipe(chunks: usize) -> OpenPipe {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("pipe");
        assert!(
            std::process::Command::new("mkfifo")
                .arg(&path)
                .status()
                .unwrap()
                .success()
        );
        let memory = MemoryTracker::new(Some(1024 * 1024));
        let (total, ended_with) = mpsc::channel();
        let line = format!("{{\"id\":1,\"pad\":\"{}\"}}\n", "x".repeat(1000));
        let target = 8 * line.len();
        let (feed, framer) = spawn_chunked_feeder(
            ChunkedStreamSource {
                input: ChunkInput::Path(path.clone()),
                format: ChunkFormat::Json {
                    projection: JsonProjection::from_roots(vec!["id".into()]),
                    error_tracker: ErrorTracker::default(),
                },
            },
            target,
            target,
            4,
            memory.clone(),
            Box::new(move |produced| total.send(produced).unwrap()),
        )
        .unwrap();
        // Opening waits for the framer to open the other end.
        let mut writer = std::fs::OpenOptions::new().write(true).open(path).unwrap();
        writer.write_all(line.repeat(chunks * 8 + 2).as_bytes()).unwrap();
        OpenPipe {
            writer,
            feed,
            framer,
            memory,
            ended_with,
            _directory: directory,
        }
    }

    /// Waits until the framer has cut `line`s into its next chunk and reads on.
    fn wait_until_reading(framer: &Framer) {
        loop {
            let state = framer.link.lock();
            if state.phase == FramerPhase::Reading && state.charge.as_ref().is_some_and(|c| c.reservation.bytes() > 0) {
                return;
            }
            drop(state);
            std::thread::yield_now();
        }
    }

    #[test]
    fn stopping_takes_back_what_a_framer_holds_while_it_reads() {
        within_patience(|| {
            let mut pipe = open_pipe(1);
            let (id, chunk) = pipe.feed.next(|_| true).unwrap();
            assert_eq!(id, 0);
            drop(chunk);
            wait_until_reading(&pipe.framer);
            assert!(pipe.memory.used() > 0, "the chunk that is cut is charged");
            // A worker waits for a chunk that will not come.
            let worker = {
                let feed = pipe.feed.clone();
                std::thread::spawn(move || feed.next(|_| true).is_none())
            };
            std::thread::yield_now();
            pipe.framer.stop();
            assert!(worker.join().unwrap(), "the worker sees the end of the channel");
            assert_eq!(pipe.memory.used(), 0);
            // Returns although the pipe is open.
            pipe.framer.end();
            // The thread ends with the next byte, and reports how many chunks there were.
            pipe.writer.write_all(b"\n").unwrap();
            assert_eq!(pipe.ended_with.recv().unwrap(), 1);
            assert_eq!(pipe.memory.used(), 0);
        });
    }

    #[test]
    fn a_scan_that_is_stopped_before_its_pipe_has_a_writer_ends() {
        within_patience(|| {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("pipe");
            assert!(
                std::process::Command::new("mkfifo")
                    .arg(&path)
                    .status()
                    .unwrap()
                    .success()
            );
            let (feed, framer) = spawn_chunked_feeder(
                ChunkedStreamSource {
                    input: ChunkInput::Path(path.clone()),
                    format: ChunkFormat::Json {
                        projection: JsonProjection::from_roots(vec!["id".into()]),
                        error_tracker: ErrorTracker::default(),
                    },
                },
                1024,
                1024,
                1,
                MemoryTracker::default(),
                Box::new(|_| {}),
            )
            .unwrap();
            feed.end_input();
            assert!(feed.next(|_| true).is_none());
            framer.end();
            // Lets the thread go, if it had begun to open the pipe.
            let _ = std::fs::OpenOptions::new().read(true).write(true).open(path);
        });
    }

    /// A regular file gives an answer, so its thread is waited for and leaves nothing behind.
    #[test]
    fn only_pipes_are_left_to_themselves() {
        let directory = tempfile::tempdir().unwrap();
        let file = directory.path().join("rows.jsonl");
        std::fs::write(&file, "{}\n").unwrap();
        assert!(!ChunkInput::Path(file).waits_for_writer());
        assert!(!ChunkInput::Path(directory.path().join("missing")).waits_for_writer());
        assert!(ChunkInput::Stdin.waits_for_writer());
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
