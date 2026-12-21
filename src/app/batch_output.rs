//! Batch-native result output. NDJSON, JSON-array and CSV rows are formatted one batch at a
//! time into a byte buffer and written with one call; once a result turns out to be large the
//! batches are formatted on worker threads and their buffers written in batch order.
//!
//! The bytes are those of the row writers: JSON through the same `JsonBatchRecord`
//! serialization, CSV through the `csv` writer with the cell text of `Record::to_csv_record`.
//! The batches of a `SELECT *` carry each row's line instead of its fields; their records are
//! decoded here, on the formatting threads (`star_scan`).
//! Batches are pulled on the calling thread a bounded number ahead of the one being written.
//! When the stream fails, every batch it returned before the failure is still written, in
//! order, before the error is reported — as when each batch is written before the next is
//! pulled.

use super::{AppError, AppResult, JsonBatchRecord, json_output_columns, render_runtime_error};
use crate::common::types::Value;
use crate::execution::batch::{BatchStream, ColumnBatch, ColumnValueRef, TypedColumn};
use crate::execution::star_scan;
use crate::execution::types::StreamError;
use crate::simd::selection::SelectionVector;
use std::collections::VecDeque;
use std::fmt::Write as _;
use std::io::Write;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread::JoinHandle;

/// Batches formatted on the calling thread before worker threads are started: small results
/// never pay for threads.
const INLINE_BATCHES: usize = 16;
/// Row count threshold at which a single large batch (e.g. a partitioned `GROUP BY` segment)
/// immediately switches to parallel formatting instead of waiting for `INLINE_BATCHES`.
const PARALLEL_FORMAT_MIN_ROWS: usize = 4_096;
/// Most threads formatting fields; beyond this the single writer is the limit.
const MAX_WORKERS: usize = 8;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum BatchFormat {
    /// One JSON object and a newline per row.
    Ndjson,
    /// JSON objects separated by commas; the caller writes the brackets.
    JsonArray,
    Csv,
    /// CSV with a column-name header line written before row 0 (and on empty results with known schema).
    CsvWithHeader,
    /// [`BatchFormat::Ndjson`] for the batches of a `SELECT *`: each row's record is decoded
    /// from its line, the batch's last column, and written as the row writer writes it.
    StarNdjson,
    /// [`BatchFormat::JsonArray`] for the batches of a `SELECT *`.
    StarJsonArray,
}

impl BatchFormat {
    fn is_array(self) -> bool {
        matches!(self, BatchFormat::JsonArray | BatchFormat::StarJsonArray)
    }

    fn has_csv_header(self) -> bool {
        matches!(self, BatchFormat::CsvWithHeader)
    }
}

/// A formatting failure, kept as the error type of the writer it came from.
enum FormatError {
    Json(serde_json::Error),
    Csv(csv::Error),
    /// A `SELECT *` row whose record could not be decoded from its line.
    Stream(StreamError),
    Panicked,
}

impl FormatError {
    fn into_app(self, query: &str) -> AppError {
        match self {
            FormatError::Json(error) => AppError::WriteJson(error),
            FormatError::Csv(error) => AppError::WriteCsv(error),
            FormatError::Stream(error) => render_runtime_error(query, error),
            FormatError::Panicked => AppError::Runtime("an output formatting worker panicked".to_string()),
        }
    }
}

const DEC_DIGITS_LUT: &[u8; 200] = b"0001020304050607080910111213141516171819\
2021222324252627282930313233343536373839\
4041424344454647484950515253545556575859\
6061626364656667686970717273747576777879\
8081828384858687888990919293949596979899";

#[inline]
fn write_csv_i64(value: i64, out: &mut Vec<u8>) {
    let mut buf = [0u8; 20];
    let mut pos = buf.len();
    let mut n = value.unsigned_abs();
    while n >= 100 {
        let d = ((n % 100) * 2) as usize;
        n /= 100;
        pos -= 2;
        buf[pos] = DEC_DIGITS_LUT[d];
        buf[pos + 1] = DEC_DIGITS_LUT[d + 1];
    }
    if n < 10 {
        pos -= 1;
        buf[pos] = b'0' + n as u8;
    } else {
        let d = (n * 2) as usize;
        pos -= 2;
        buf[pos] = DEC_DIGITS_LUT[d];
        buf[pos + 1] = DEC_DIGITS_LUT[d + 1];
    }
    if value < 0 {
        out.push(b'-');
    }
    out.extend_from_slice(&buf[pos..]);
}

#[inline]
fn write_csv_bytes(bytes: &[u8], single_col: bool, out: &mut Vec<u8>) {
    if bytes.is_empty() {
        if single_col {
            out.extend_from_slice(b"\"\"");
        }
        return;
    }
    if memchr::memchr3(b',', b'"', b'\n', bytes).is_none() && memchr::memchr(b'\r', bytes).is_none() {
        out.extend_from_slice(bytes);
        return;
    }
    out.push(b'"');
    let mut rest = bytes;
    while let Some(q) = memchr::memchr(b'"', rest) {
        out.extend_from_slice(&rest[..q]);
        out.extend_from_slice(b"\"\"");
        rest = &rest[q + 1..];
    }
    out.extend_from_slice(rest);
    out.push(b'"');
}

#[inline]
fn write_csv_cell(col: &TypedColumn, row: usize, single_col: bool, scratch: &mut String, out: &mut Vec<u8>) {
    match col {
        TypedColumn::Int64 { data, null, missing } => {
            if !missing.is_set(row) || !null.is_set(row) {
                write_csv_bytes(b"", single_col, out);
            } else {
                write_csv_i64(data[row], out);
            }
        }
        TypedColumn::Boolean { data, null, missing } => {
            if !missing.is_set(row) || !null.is_set(row) {
                write_csv_bytes(b"", single_col, out);
            } else {
                out.extend_from_slice(if data.is_set(row) { b"true" } else { b"false" });
            }
        }
        TypedColumn::Utf8 {
            data,
            offsets,
            null,
            missing,
        } => {
            if !missing.is_set(row) || !null.is_set(row) {
                write_csv_bytes(b"", single_col, out);
            } else {
                let raw = &data[offsets[row] as usize..offsets[row + 1] as usize];
                if raw.is_ascii() || std::str::from_utf8(raw).is_ok() {
                    write_csv_bytes(raw, single_col, out);
                } else {
                    let lossy = String::from_utf8_lossy(raw);
                    write_csv_bytes(lossy.as_bytes(), single_col, out);
                }
            }
        }
        TypedColumn::DictUtf8 {
            dict_data,
            dict_offsets,
            codes,
            null,
            missing,
        } => {
            if !missing.is_set(row) || !null.is_set(row) {
                write_csv_bytes(b"", single_col, out);
            } else {
                let code = codes[row] as usize;
                let raw = &dict_data[dict_offsets[code] as usize..dict_offsets[code + 1] as usize];
                if raw.is_ascii() || std::str::from_utf8(raw).is_ok() {
                    write_csv_bytes(raw, single_col, out);
                } else {
                    let lossy = String::from_utf8_lossy(raw);
                    write_csv_bytes(lossy.as_bytes(), single_col, out);
                }
            }
        }
        TypedColumn::Float64 { data, null, missing } => {
            if !missing.is_set(row) || !null.is_set(row) {
                write_csv_bytes(b"", single_col, out);
            } else {
                scratch.clear();
                super::write_compact_float(data[row], scratch);
                out.extend_from_slice(scratch.as_bytes());
            }
        }
        TypedColumn::DateTime { .. } | TypedColumn::Mixed { .. } => {
            let cell = col.value_ref(row);
            write_csv_bytes(csv_field(&cell, scratch), single_col, out);
        }
    }
}

/// The text of one CSV cell, as `Record::to_csv_record` renders the value.
fn csv_field<'a>(cell: &'a ColumnValueRef<'a>, scratch: &'a mut String) -> &'a [u8] {
    let value = match cell {
        ColumnValueRef::Utf8(text) => return text.as_bytes(),
        ColumnValueRef::Owned(value) => value,
        ColumnValueRef::Borrowed(value) => *value,
    };
    scratch.clear();
    // Writing to a String cannot fail.
    match value {
        Value::String(text) => return text.as_bytes(),
        Value::Boolean(true) => return b"true",
        Value::Boolean(false) => return b"false",
        Value::Null | Value::Missing => return b"",
        Value::Object(_) | Value::Array(_) => {
            if let Ok(json) = serde_json::to_string(&super::JsonValue(value)) {
                scratch.push_str(&json);
            }
        }
        Value::Int(value) => {
            let _ = write!(scratch, "{value}");
        }
        Value::Float(value) => {
            super::write_compact_float(value.into_inner(), scratch);
        }
        Value::DateTime(value) => {
            let _ = write!(scratch, "{value}");
        }
        Value::HttpRequest(value) => {
            let _ = write!(scratch, "{value}");
        }
        Value::Host(value) => {
            let _ = write!(scratch, "{value}");
        }
    }
    scratch.as_bytes()
}

impl BatchFormat {
    /// Appends the active rows of `batch` to `out`.
    fn format(self, batch: &ColumnBatch, out: &mut Vec<u8>) -> Result<(), FormatError> {
        if batch.len == 0 || !batch.selection.any_active(batch.len) {
            return Ok(());
        }
        match self {
            BatchFormat::StarNdjson | BatchFormat::StarJsonArray => {
                let mut decoder = None;
                let mut first = true;
                for row in 0..batch.len {
                    if !batch.selection.is_active(row, batch.len) {
                        continue;
                    }
                    if self.is_array() && !first {
                        out.push(b',');
                    }
                    first = false;
                    let cell = star_scan::line_cell(batch, row).map_err(FormatError::Stream)?;
                    let line = star_scan::line_str(&cell).map_err(FormatError::Stream)?;
                    if let Some(canonical) = star_scan::canonical_json_bytes(line) {
                        out.extend_from_slice(canonical);
                    } else {
                        let decoder = decoder.get_or_insert_with(star_scan::record_decoder);
                        let record = star_scan::decode_line(decoder, line).map_err(FormatError::Stream)?;
                        super::write_json_record(&mut *out, &record).map_err(FormatError::Json)?;
                    }
                    if !self.is_array() {
                        out.push(b'\n');
                    }
                }
            }
            BatchFormat::Ndjson | BatchFormat::JsonArray => {
                // A name used by several columns is written once, as its last column (`Record`).
                let columns = json_output_columns(batch);
                let array = self.is_array();
                let mut first = true;
                for row in 0..batch.len {
                    if !batch.selection.is_active(row, batch.len) {
                        continue;
                    }
                    if array && !first {
                        out.push(b',');
                    }
                    first = false;
                    let record = JsonBatchRecord {
                        batch,
                        row,
                        columns: &columns,
                    };
                    serde_json::to_writer(&mut *out, &record).map_err(FormatError::Json)?;
                    if !array {
                        out.push(b'\n');
                    }
                }
            }
            BatchFormat::Csv | BatchFormat::CsvWithHeader => {
                let columns = json_output_columns(batch);
                let mut scratch = String::new();
                if columns.is_empty() {
                    let mut writer = csv::WriterBuilder::new()
                        .buffer_capacity(64 * 1024)
                        .from_writer(&mut *out);
                    for row in 0..batch.len {
                        if !batch.selection.is_active(row, batch.len) {
                            continue;
                        }
                        writer.write_record(None::<&[u8]>).map_err(FormatError::Csv)?;
                    }
                    writer.flush().map_err(|error| FormatError::Csv(error.into()))?;
                    return Ok(());
                }
                let single_col = columns.len() == 1;
                let dense = matches!(batch.selection, SelectionVector::All);
                out.reserve(batch.len.saturating_mul(columns.len().saturating_mul(16)));
                for row in 0..batch.len {
                    if !dense && !batch.selection.is_active(row, batch.len) {
                        continue;
                    }
                    for (pos, &column) in columns.iter().enumerate() {
                        if pos > 0 {
                            out.push(b',');
                        }
                        write_csv_cell(&batch.columns[column], row, single_col, &mut scratch, out);
                    }
                    out.push(b'\n');
                }
            }
        }
        Ok(())
    }
}

struct PoolState {
    jobs: VecDeque<(usize, ColumnBatch)>,
    /// Results of batches `next_write..`, `None` while a batch is waiting or being formatted.
    results: VecDeque<Option<Result<Vec<u8>, FormatError>>>,
    next_write: usize,
    /// Buffers of written batches, for the next ones.
    spare: Vec<Vec<u8>>,
    shutdown: bool,
}

struct PoolShared {
    state: Mutex<PoolState>,
    job_ready: Condvar,
    result_ready: Condvar,
    format: BatchFormat,
}

impl PoolShared {
    fn lock(&self) -> MutexGuard<'_, PoolState> {
        self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// Worker threads that format submitted batches; results are taken in submission order.
struct FormatPool {
    shared: Arc<PoolShared>,
    workers: Vec<JoinHandle<()>>,
    submitted: usize,
}

impl FormatPool {
    fn spawn(workers: usize, format: BatchFormat) -> std::io::Result<Self> {
        let shared = Arc::new(PoolShared {
            state: Mutex::new(PoolState {
                jobs: VecDeque::new(),
                results: VecDeque::new(),
                next_write: 0,
                spare: Vec::new(),
                shutdown: false,
            }),
            job_ready: Condvar::new(),
            result_ready: Condvar::new(),
            format,
        });
        let mut pool = Self {
            shared,
            workers: Vec::new(),
            submitted: 0,
        };
        for _ in 0..workers {
            let shared = pool.shared.clone();
            // On failure `pool` is dropped, which stops the workers started so far.
            let handle = std::thread::Builder::new()
                .name("logq-output".into())
                .spawn(move || Self::work(&shared))?;
            pool.workers.push(handle);
        }
        Ok(pool)
    }

    fn work(shared: &PoolShared) {
        loop {
            let (index, batch, mut buffer) = {
                let mut state = shared.lock();
                loop {
                    if state.shutdown {
                        return;
                    }
                    if let Some((index, batch)) = state.jobs.pop_front() {
                        break (index, batch, state.spare.pop().unwrap_or_default());
                    }
                    state = shared
                        .job_ready
                        .wait(state)
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                }
            };
            buffer.clear();
            let result = catch_unwind(AssertUnwindSafe(|| shared.format.format(&batch, &mut buffer)))
                .unwrap_or(Err(FormatError::Panicked))
                .map(|()| buffer);
            // The batch is freed here, on the worker.
            drop(batch);
            let mut state = shared.lock();
            let offset = index - state.next_write;
            if let Some(slot) = state.results.get_mut(offset) {
                *slot = Some(result);
            }
            if offset == 0 {
                shared.result_ready.notify_one();
            }
        }
    }

    fn pending(&self) -> usize {
        self.submitted - self.shared.lock().next_write
    }

    fn submit(&mut self, batch: ColumnBatch) {
        let mut state = self.shared.lock();
        state.jobs.push_back((self.submitted, batch));
        state.results.push_back(None);
        self.submitted += 1;
        self.shared.job_ready.notify_one();
    }

    /// The next result in submission order; waits for it if `wait`, else `None` when it is not
    /// ready yet. Must not be called with `wait` when nothing is pending.
    fn take(&self, wait: bool) -> Option<Result<Vec<u8>, FormatError>> {
        let mut state = self.shared.lock();
        loop {
            if matches!(state.results.front(), Some(Some(_))) {
                state.next_write += 1;
                return state.results.pop_front().flatten();
            }
            if !wait {
                return None;
            }
            state = self
                .shared
                .result_ready
                .wait(state)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
    }

    fn recycle(&self, buffer: Vec<u8>) {
        let mut state = self.shared.lock();
        if state.spare.len() < 2 * MAX_WORKERS {
            state.spare.push(buffer);
        }
    }
}

impl Drop for FormatPool {
    fn drop(&mut self) {
        {
            let mut state = self.shared.lock();
            state.shutdown = true;
            state.jobs.clear();
        }
        self.shared.job_ready.notify_all();
        for worker in self.workers.drain(..) {
            let _ = worker.join();
        }
    }
}

fn write_csv_header_line<W: Write>(writer: &mut W, names: &[String]) -> std::io::Result<()> {
    // Match `json_output_columns` / `LinkedHashMap` semantics: keep each name once, at its last position.
    let visible_idx = crate::common::last_occurrence_indices(names, String::as_str);
    if visible_idx.is_empty() {
        return Ok(());
    }
    let mut line = Vec::with_capacity(visible_idx.len() * 16);
    let single_col = visible_idx.len() == 1;
    for (out_idx, col_idx) in visible_idx.into_iter().enumerate() {
        if out_idx > 0 {
            line.push(b',');
        }
        write_csv_bytes(names[col_idx].as_bytes(), single_col, &mut line);
    }
    line.push(b'\n');
    writer.write_all(&line)
}

/// Writes one formatted batch. JSON-array output defers the opening `[` until the first
/// non-empty chunk so a row-0 runtime error leaves stdout completely empty rather than a
/// dangling `[`. CSV header output similarly defers writing column names until the first
/// non-empty chunk (or clean EOF).
fn write_chunk<W: Write>(
    writer: &mut W,
    format: BatchFormat,
    header_names: &[String],
    chunk: &[u8],
    first: &mut bool,
) -> std::io::Result<()> {
    if chunk.is_empty() {
        return Ok(());
    }
    if format.is_array() {
        writer.write_all(if *first { b"[" } else { b"," })?;
    } else if format.has_csv_header() && *first {
        write_csv_header_line(writer, header_names)?;
    }
    *first = false;
    writer.write_all(chunk)
}

/// Formats and writes every batch of `batches`, in order, using up to `threads` threads.
pub(super) fn write_batches<W: Write>(
    writer: &mut W,
    mut batches: Box<dyn BatchStream>,
    format: BatchFormat,
    threads: usize,
    query: &str,
) -> AppResult<()> {
    // Formatting fields is light enough that eight threads keep up with the writer; decoding
    // the records of a `SELECT *` is not, and takes every thread.
    let workers = match format {
        BatchFormat::StarNdjson | BatchFormat::StarJsonArray => threads,
        _ => threads.min(MAX_WORKERS),
    };
    let mut header_names = batches.schema().names.clone();
    let mut first = true;
    let mut buffer = Vec::new();
    let mut inline = 0;
    let mut may_spawn = workers > 1;
    // Small results, and results on one thread: format on this thread, a batch at a time.
    let mut pool = loop {
        match batches.next_batch() {
            Ok(Some(batch)) => {
                if header_names.is_empty() && !batch.names.is_empty() {
                    header_names = batch.names.clone();
                }
                if may_spawn && (inline == INLINE_BATCHES || batch.len >= PARALLEL_FORMAT_MIN_ROWS) {
                    match FormatPool::spawn(workers, format) {
                        Ok(mut pool) => {
                            pool.submit(batch);
                            break pool;
                        }
                        // No thread could be started: carry on as on one thread.
                        Err(_) => may_spawn = false,
                    }
                }
                buffer.clear();
                format
                    .format(&batch, &mut buffer)
                    .map_err(|error| error.into_app(query))?;
                write_chunk(writer, format, &header_names, &buffer, &mut first)?;
                inline += 1;
            }
            Ok(None) => {
                if format.is_array() {
                    writer.write_all(if first { b"[]\n" } else { b"]\n" })?;
                } else if format.has_csv_header() && first {
                    write_csv_header_line(writer, &header_names)?;
                }
                return Ok(());
            }
            Err(error) => return Err(render_runtime_error(query, error)),
        }
    };

    let window = workers.saturating_mul(2);
    let mut stream_done = false;
    let mut stream_error = None;
    loop {
        // Pull while the workers have room, writing whatever is ready in between.
        if !stream_done && pool.pending() < window {
            match batches.next_batch() {
                Ok(Some(batch)) => {
                    if header_names.is_empty() && !batch.names.is_empty() {
                        header_names = batch.names.clone();
                    }
                    pool.submit(batch);
                }
                Ok(None) => stream_done = true,
                Err(error) => {
                    stream_error = Some(error);
                    stream_done = true;
                }
            }
            while let Some(result) = pool.take(false) {
                let chunk = result.map_err(|error| error.into_app(query))?;
                write_chunk(writer, format, &header_names, &chunk, &mut first)?;
                pool.recycle(chunk);
            }
            continue;
        }
        if pool.pending() == 0 {
            break;
        }
        let chunk = pool
            .take(true)
            .expect("a pending batch has a result")
            .map_err(|error| error.into_app(query))?;
        write_chunk(writer, format, &header_names, &chunk, &mut first)?;
        pool.recycle(chunk);
    }
    match stream_error {
        Some(error) => Err(render_runtime_error(query, error)),
        None => {
            if format.is_array() {
                writer.write_all(if first { b"[]\n" } else { b"]\n" })?;
            } else if format.has_csv_header() && first {
                write_csv_header_line(writer, &header_names)?;
            }
            Ok(())
        }
    }
}
