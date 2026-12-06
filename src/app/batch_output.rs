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
use crate::execution::batch::{BatchStream, ColumnBatch, ColumnValueRef};
use crate::execution::star_scan;
use crate::execution::types::StreamError;
use std::collections::VecDeque;
use std::fmt::Write as _;
use std::io::Write;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread::JoinHandle;

/// Batches formatted on the calling thread before worker threads are started: small results
/// never pay for threads.
const INLINE_BATCHES: usize = 16;
/// Most threads formatting fields; beyond this the single writer is the limit.
const MAX_WORKERS: usize = 8;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum BatchFormat {
    /// One JSON object and a newline per row.
    Ndjson,
    /// JSON objects separated by commas; the caller writes the brackets.
    JsonArray,
    Csv,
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

/// The text of one CSV cell, as `Record::to_csv_record` renders the value.
fn csv_field<'a>(cell: &'a ColumnValueRef<'a>, scratch: &'a mut String) -> &'a [u8] {
    let value = match cell {
        ColumnValueRef::Utf8(text) => return text.as_bytes(),
        ColumnValueRef::Owned(value) => value,
        ColumnValueRef::Borrowed(value) => *value,
    };
    scratch.clear();
    // Writing to a String cannot fail.
    let _ = match value {
        Value::String(text) => return text.as_bytes(),
        Value::Boolean(true) => return b"true",
        Value::Boolean(false) => return b"false",
        Value::Null | Value::Missing => return b"<null>",
        Value::Object(_) => return b"{...}",
        Value::Array(_) => return b"[...]",
        Value::Int(value) => write!(scratch, "{value}"),
        Value::Float(value) => write!(scratch, "{value}"),
        Value::DateTime(value) => write!(scratch, "{value}"),
        Value::HttpRequest(value) => write!(scratch, "{value}"),
        Value::Host(value) => write!(scratch, "{value}"),
    };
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
            BatchFormat::Csv => {
                let columns = json_output_columns(batch);
                let mut scratch = String::new();
                let mut writer = csv::WriterBuilder::new()
                    .buffer_capacity(64 * 1024)
                    .from_writer(&mut *out);
                for row in 0..batch.len {
                    if !batch.selection.is_active(row, batch.len) {
                        continue;
                    }
                    for &column in &columns {
                        let cell = batch.columns[column].value_ref(row);
                        writer
                            .write_field(csv_field(&cell, &mut scratch))
                            .map_err(FormatError::Csv)?;
                    }
                    writer.write_record(None::<&[u8]>).map_err(FormatError::Csv)?;
                }
                writer.flush().map_err(|error| FormatError::Csv(error.into()))?;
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

/// Writes one formatted batch. JSON-array chunks are joined with commas.
fn write_chunk<W: Write>(writer: &mut W, format: BatchFormat, chunk: &[u8], first: &mut bool) -> std::io::Result<()> {
    if chunk.is_empty() {
        return Ok(());
    }
    if format.is_array() && !*first {
        writer.write_all(b",")?;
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
    let mut first = true;
    let mut buffer = Vec::new();
    let mut inline = 0;
    let mut may_spawn = workers > 1;
    // Small results, and results on one thread: format on this thread, a batch at a time.
    let mut pool = loop {
        if may_spawn && inline == INLINE_BATCHES {
            match FormatPool::spawn(workers, format) {
                Ok(pool) => break pool,
                // No thread could be started: carry on as on one thread.
                Err(_) => may_spawn = false,
            }
        }
        match batches.next_batch() {
            Ok(Some(batch)) => {
                buffer.clear();
                format
                    .format(&batch, &mut buffer)
                    .map_err(|error| error.into_app(query))?;
                write_chunk(writer, format, &buffer, &mut first)?;
                inline += 1;
            }
            Ok(None) => return Ok(()),
            Err(error) => return Err(render_runtime_error(query, error)),
        }
    };

    let window = 2 * workers;
    let mut stream_done = false;
    let mut stream_error = None;
    loop {
        // Pull while the workers have room, writing whatever is ready in between.
        if !stream_done && pool.pending() < window {
            match batches.next_batch() {
                Ok(Some(batch)) => pool.submit(batch),
                Ok(None) => stream_done = true,
                Err(error) => {
                    stream_error = Some(error);
                    stream_done = true;
                }
            }
            while let Some(result) = pool.take(false) {
                let chunk = result.map_err(|error| error.into_app(query))?;
                write_chunk(writer, format, &chunk, &mut first)?;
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
        write_chunk(writer, format, &chunk, &mut first)?;
        pool.recycle(chunk);
    }
    match stream_error {
        Some(error) => Err(render_runtime_error(query, error)),
        None => Ok(()),
    }
}
