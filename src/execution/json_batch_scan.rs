//! The JSONL batch scan: decodes required fields straight into column builders, validating
//! every consumed line in full.

use crate::common::types::Value;
use crate::execution::batch::{
    BATCH_SIZE, BatchSchema, BatchStream, ColumnBatch, ColumnType, DeferredError, TypedColumn,
};
use crate::execution::datasource::{ErrorTracker, InputOrigin};
use crate::execution::field_analysis::JsonProjection;
use crate::execution::json_column_builder::JsonColumnBuilder;
use crate::execution::json_reader::{
    CompiledTarget, KeyResolver, parse_targeted_columns_framed, parse_targeted_columns_window,
};
use crate::execution::types::{StreamError, StreamResult};
use crate::simd::bitmap::Bitmap;
use crate::simd::padded_vec::PaddedVecBuilder;
use crate::simd::selection::SelectionVector;
use std::io::BufRead;

/// A bounded JSONL scan with query-local root names and no whole-file inference.
/// The schema stays dynamic; homogeneous batches use primitive column storage.
pub(crate) struct JsonBatchScanOperator {
    reader: Box<dyn BufRead>,
    schema: BatchSchema,
    /// Resolves root keys to target indices and remembers the previous row's key order.
    keys: KeyResolver,
    /// Per-root extraction targets (direct columns or flattened static nested object subtrees).
    targets: Vec<CompiledTarget>,
    /// Number of decoded value columns (excluding the optional trailing `LINE_COLUMN`).
    column_count: usize,
    /// Assembles a line that crosses reader windows for the framing fallback.
    spill: Vec<u8>,
    /// A failed line's error, raised after the batch of the complete lines before it.
    failed: DeferredError,
    done: bool,
    dictionary: bool,
    /// Keep every row's line in a last column (`JsonProjection::with_line`).
    keep_lines: bool,
    origin: Option<InputOrigin>,
    lines_read: usize,
    strip_leading_bom: bool,
    error_tracker: ErrorTracker,
}

/// A batch that keeps lines ends early once they reach this many bytes, so that its string
/// offsets stay far from `u32::MAX` and a batch of long lines stays bounded.
const LINE_BATCH_BYTES: usize = 64 * 1024 * 1024;

/// The lines of a batch's rows, as `read_line` frames them (line ending included).
#[derive(Default)]
struct Lines {
    data: Vec<u8>,
    offsets: Vec<u32>,
}

impl Lines {
    fn push(&mut self, line: &[u8]) -> StreamResult<()> {
        if self.offsets.is_empty() {
            self.offsets.push(0);
        }
        self.data.extend_from_slice(line);
        let end = u32::try_from(self.data.len())
            .map_err(|_| StreamError::General("a line is too long for one batch (over 4 GiB)".to_string()))?;
        self.offsets.push(end);
        Ok(())
    }

    fn finish(mut self, len: usize) -> TypedColumn {
        if self.offsets.is_empty() {
            self.offsets.push(0);
        }
        debug_assert_eq!(self.offsets.len(), len + 1);
        TypedColumn::Utf8 {
            data: crate::simd::padded_vec::PaddedVec::from_vec(self.data),
            offsets: crate::simd::padded_vec::PaddedVec::from_vec(self.offsets),
            null: Bitmap::all_set(len),
            missing: Bitmap::all_set(len),
        }
    }
}

impl JsonBatchScanOperator {
    #[cfg(any(test, feature = "bench-internals"))]
    pub(crate) fn new(reader: Box<dyn BufRead>, fields: Vec<String>) -> Self {
        Self::new_projected(reader, JsonProjection::from_roots(fields))
    }

    pub(crate) fn new_projected(reader: Box<dyn BufRead>, projection: JsonProjection) -> Self {
        let plan = projection.json_scan_plan();
        let column_count = plan.column_names.len();
        let targets: Vec<CompiledTarget> = plan.root_targets.iter().map(CompiledTarget::from_target).collect();
        let mut names = plan.column_names;
        if projection.keeps_line() {
            names.push(crate::execution::field_analysis::LINE_COLUMN.to_string());
        }
        Self {
            reader,
            keys: KeyResolver::new(&plan.root_names),
            targets,
            column_count,
            schema: BatchSchema {
                types: vec![ColumnType::Mixed; names.len()],
                names,
            },
            spill: Vec::new(),
            failed: DeferredError::default(),
            done: false,
            dictionary: false,
            keep_lines: projection.keeps_line(),
            origin: None,
            lines_read: 0,
            strip_leading_bom: true,
            error_tracker: ErrorTracker::default(),
        }
    }

    pub(crate) fn with_origin(mut self, origin: Option<InputOrigin>) -> Self {
        self.origin = origin;
        self
    }

    pub(crate) fn with_strip_leading_bom(mut self, strip: bool) -> Self {
        self.strip_leading_bom = strip;
        self
    }

    pub(crate) fn with_error_tracker(mut self, error_tracker: ErrorTracker) -> Self {
        self.error_tracker = error_tracker;
        self
    }

    fn format_error(&self, local_line: Option<usize>, detail: &str) -> StreamError {
        match &self.origin {
            Some(origin) => StreamError::Reader(origin.format_error(local_line, detail)),
            None => StreamError::Reader(detail.to_string()),
        }
    }

    #[cfg(any(test, feature = "bench-internals"))]
    pub(crate) fn with_dictionary_encoding(mut self, enabled: bool) -> Self {
        self.dictionary = enabled;
        self
    }
}

enum ScanLineError {
    Line(&'static str),
    Io(String),
    Other(StreamError),
}

/// Waits out `Interrupted` reads, as `read_until` does. The caller takes the
/// window with its own `fill_buf` call right after, which the readers here
/// then answer from what is already buffered.
fn await_data(reader: &mut dyn BufRead) -> Result<(), ScanLineError> {
    loop {
        match reader.fill_buf() {
            Ok(_) => return Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
            Err(error) => return Err(ScanLineError::Io(error.to_string())),
        }
    }
}

enum ScanLineOutcome {
    Row,
    Blank,
    Eof,
}

#[inline]
fn is_json_blank_line(bytes: &[u8]) -> bool {
    bytes.iter().all(|&b| matches!(b, b' ' | b'\t' | b'\r' | b'\n'))
}

/// Scans the next line into the row it begins: usually straight from the
/// reader's window, and otherwise through framing that replicates
/// `BufRead::read_line` byte for byte — split at the first newline, assemble
/// a line crossing windows in `spill`, validate the complete line's UTF-8,
/// and hand the line verbatim to the line parsers, so every acceptance,
/// value, error and position stays that of read_line framing. Blank lines
/// return `ScanLineOutcome::Blank`, a leading UTF-8 BOM at stream start is
/// stripped when `strip_leading_bom` is true, and `ScanLineOutcome::Eof` is
/// the end of input at a line boundary; if the reader ends mid-attempt (a
/// cancelled scan), any begun row is rolled back so every column stays at
/// its prior length.
#[allow(clippy::too_many_arguments)]
fn scan_line(
    reader: &mut dyn BufRead,
    spill: &mut Vec<u8>,
    keys: &mut KeyResolver,
    targets: &mut [CompiledTarget],
    columns: &mut [JsonColumnBuilder],
    mut lines: Option<&mut Lines>,
    strip_leading_bom: &mut bool,
) -> Result<ScanLineOutcome, ScanLineError> {
    await_data(reader)?;
    let mut window = reader.fill_buf().map_err(|err| ScanLineError::Io(err.to_string()))?;
    if window.is_empty() {
        return Ok(ScanLineOutcome::Eof);
    }
    let mut defer_bom_to_spill = false;
    if *strip_leading_bom {
        if window[0] != 0xEF {
            *strip_leading_bom = false;
        } else if window.len() >= 3 {
            *strip_leading_bom = false;
            if &window[..3] == b"\xef\xbb\xbf" {
                reader.consume(3);
                await_data(reader)?;
                window = reader.fill_buf().map_err(|err| ScanLineError::Io(err.to_string()))?;
                if window.is_empty() {
                    return Ok(ScanLineOutcome::Eof);
                }
            }
        } else {
            // Window has 1-2 bytes starting with 0xEF; let the framed spill path assemble the
            // full first line and strip the BOM cleanly before decoding.
            defer_bom_to_spill = true;
        }
    }
    let rows_before = columns.first().map_or(0, JsonColumnBuilder::len);
    if !defer_bom_to_spill {
        if matches!(window[0], b' ' | b'\t' | b'\r' | b'\n') {
            if let Some(end) = memchr::memchr(b'\n', window) {
                if is_json_blank_line(&window[..=end]) {
                    reader.consume(end + 1);
                    return Ok(ScanLineOutcome::Blank);
                }
            }
        }
        if let Ok(consumed) = parse_targeted_columns_window(window, keys, targets, columns) {
            // The bytes the window scan took are the line `read_line` would frame here.
            let kept = match lines.as_deref_mut() {
                Some(lines) => lines.push(&window[..consumed]).map_err(ScanLineError::Other),
                None => Ok(()),
            };
            reader.consume(consumed);
            return kept.map(|()| ScanLineOutcome::Row);
        }
        // The window scan refused the line: frame it as read_line would and let
        // the line parsers decide.
        if let Some(end) = memchr::memchr(b'\n', window) {
            if is_json_blank_line(&window[..=end]) {
                for column in columns.iter_mut() {
                    column.rollback_to(rows_before);
                }
                reader.consume(end + 1);
                return Ok(ScanLineOutcome::Blank);
            }
            let utf8 = std::str::from_utf8(&window[..=end]);
            let is_utf8 = utf8.is_ok();
            let parsed = utf8
                .ok()
                .map(|line| parse_targeted_columns_framed(line, keys, targets, columns).is_ok());
            let kept = match (parsed, lines.as_deref_mut()) {
                (Some(true), Some(lines)) => lines.push(&window[..=end]).map_err(ScanLineError::Other),
                _ => Ok(()),
            };
            reader.consume(end + 1);
            return match (is_utf8, parsed) {
                (true, Some(true)) => kept.map(|()| ScanLineOutcome::Row),
                (false, _) => Err(ScanLineError::Line("stream did not contain valid UTF-8")),
                _ => Err(ScanLineError::Line("invalid JSON input")),
            };
        }
    }
    spill.clear();
    spill.extend_from_slice(window);
    let taken = window.len();
    reader.consume(taken);
    loop {
        await_data(reader)?;
        let window = reader.fill_buf().map_err(|err| ScanLineError::Io(err.to_string()))?;
        if window.is_empty() {
            break;
        }
        match memchr::memchr(b'\n', window) {
            Some(end) => {
                spill.extend_from_slice(&window[..=end]);
                reader.consume(end + 1);
                break;
            }
            None => {
                let taken = window.len();
                spill.extend_from_slice(window);
                reader.consume(taken);
            }
        }
    }
    if spill.is_empty() {
        // The reader ended at this line boundary between the two looks (a
        // cancelled scan): roll back the row begun by `parse_targeted_columns_window`
        // so finished columns match `batch.len` (and bitmap word counts stay valid).
        for column in columns.iter_mut() {
            column.rollback_to(rows_before);
        }
        return Ok(ScanLineOutcome::Eof);
    }
    if *strip_leading_bom {
        *strip_leading_bom = false;
        if spill.starts_with(b"\xef\xbb\xbf") {
            spill.drain(..3);
            if spill.is_empty() {
                for column in columns.iter_mut() {
                    column.rollback_to(rows_before);
                }
                return Ok(ScanLineOutcome::Eof);
            }
        }
    }
    if is_json_blank_line(spill) {
        for column in columns.iter_mut() {
            column.rollback_to(rows_before);
        }
        return Ok(ScanLineOutcome::Blank);
    }
    let Ok(line) = std::str::from_utf8(spill) else {
        return Err(ScanLineError::Line("stream did not contain valid UTF-8"));
    };
    if defer_bom_to_spill {
        for column in columns.iter_mut() {
            column.begin_row();
        }
    }
    if parse_targeted_columns_framed(line, keys, targets, columns).is_ok() {
        match lines {
            Some(lines) => lines
                .push(spill)
                .map_err(ScanLineError::Other)
                .map(|()| ScanLineOutcome::Row),
            None => Ok(ScanLineOutcome::Row),
        }
    } else {
        Err(ScanLineError::Line("invalid JSON input"))
    }
}

impl BatchStream for JsonBatchScanOperator {
    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        self.failed.raise()?;
        if self.done {
            return Ok(None);
        }
        let mut columns: Vec<_> = (0..self.column_count).map(|_| JsonColumnBuilder::new()).collect();
        let mut lines = self.keep_lines.then(Lines::default);
        let dictionary = self.dictionary;
        // The decoded columns, then the lines of the first `len` rows: a failed line has
        // written nothing to `lines`.
        let finish = |columns: Vec<JsonColumnBuilder>, lines: Option<Lines>, len: usize| -> Vec<TypedColumn> {
            let mut finished: Vec<TypedColumn> = columns.into_iter().map(|column| column.finish(dictionary)).collect();
            finished.extend(lines.map(|lines| lines.finish(len)));
            finished
        };
        let mut len = 0;
        while len < BATCH_SIZE && lines.as_ref().is_none_or(|lines| lines.data.len() < LINE_BATCH_BYTES) {
            match scan_line(
                &mut *self.reader,
                &mut self.spill,
                &mut self.keys,
                &mut self.targets,
                &mut columns,
                lines.as_mut(),
                &mut self.strip_leading_bom,
            ) {
                Ok(ScanLineOutcome::Row) => {
                    self.lines_read += 1;
                    len += 1;
                }
                Ok(ScanLineOutcome::Blank) => {
                    self.lines_read += 1;
                }
                Ok(ScanLineOutcome::Eof) => {
                    for column in &mut columns {
                        column.rollback_to(len);
                    }
                    self.done = true;
                    break;
                }
                Err(ScanLineError::Line(_)) if self.error_tracker.is_skip() => {
                    for column in &mut columns {
                        column.rollback_to(len);
                    }
                    self.lines_read += 1;
                    self.error_tracker.record_skipped();
                }
                Err(error) => {
                    let error = match error {
                        ScanLineError::Line(msg) => self.format_error(Some(self.lines_read), msg),
                        ScanLineError::Io(msg) => self.format_error(None, &msg),
                        ScanLineError::Other(err) => err,
                    };
                    // The model reads and evaluates each row before the next line is parsed
                    // (`scanRows`), so the complete lines before a failed one are a batch of
                    // their own: downstream stages evaluate them, and an expression error
                    // there outranks this line's error. The failed line's writes are dropped.
                    self.done = true;
                    if len == 0 {
                        return Err(error);
                    }
                    for column in &mut columns {
                        column.rollback_to(len);
                    }
                    let batch = ColumnBatch {
                        columns: finish(columns, lines, len),
                        names: self.schema.names.clone(),
                        selection: SelectionVector::All,
                        len,
                    };
                    return self.failed.defer(batch, error);
                }
            }
        }
        if len == 0 {
            return Ok(None);
        }
        debug_assert!(columns.iter().all(|column| column.len() == len));
        let batch = ColumnBatch {
            columns: finish(columns, lines, len),
            names: self.schema.names.clone(),
            selection: SelectionVector::All,
            len,
        };
        Ok(Some(batch))
    }

    fn schema(&self) -> &BatchSchema {
        &self.schema
    }

    fn close(&self) {}
}

pub(crate) fn typed_column(values: Vec<Value>) -> TypedColumn {
    let len = values.len();
    let mut null = Bitmap::all_set(len);
    let mut missing = Bitmap::all_set(len);
    let mut kind = None;
    let mut string_bytes = 0;
    for (row, value) in values.iter().enumerate() {
        let value_kind = match value {
            Value::Null => {
                null.unset(row);
                continue;
            }
            Value::Missing => {
                missing.unset(row);
                continue;
            }
            Value::Int(_) => ColumnType::Int64,
            Value::Float(_) => ColumnType::Float64,
            Value::Boolean(_) => ColumnType::Boolean,
            Value::String(value) => {
                string_bytes += value.len();
                ColumnType::Utf8
            }
            _ => ColumnType::Mixed,
        };
        kind = Some(match kind {
            None => value_kind,
            Some(previous) if previous == value_kind => previous,
            _ => ColumnType::Mixed,
        });
    }
    match kind.unwrap_or(ColumnType::Mixed) {
        ColumnType::Int64 => {
            // Include SIMD tail padding in the allocation made before filling.
            let mut data = PaddedVecBuilder::with_capacity(len + 8);
            for value in values {
                data.push(match value {
                    Value::Int(value) => value,
                    _ => 0,
                });
            }
            TypedColumn::Int64 {
                data: data.seal(),
                null,
                missing,
            }
        }
        ColumnType::Float64 => {
            let mut data = PaddedVecBuilder::with_capacity(len + 8);
            for value in values {
                data.push(match value {
                    Value::Float(value) => value.0,
                    _ => 0.0,
                });
            }
            TypedColumn::Float64 {
                data: data.seal(),
                null,
                missing,
            }
        }
        ColumnType::Boolean => {
            let mut data = Bitmap::all_unset(len);
            for (row, value) in values.into_iter().enumerate() {
                if matches!(value, Value::Boolean(true)) {
                    data.set(row);
                }
            }
            TypedColumn::Boolean { data, null, missing }
        }
        ColumnType::Utf8 => {
            let mut data = PaddedVecBuilder::with_capacity(string_bytes + 32);
            let mut offsets = PaddedVecBuilder::with_capacity(len + 9);
            offsets.push(0);
            for value in values {
                if let Value::String(value) = value {
                    data.extend_from_slice(value.as_bytes());
                }
                offsets.push(u32::try_from(data.len()).expect("column string buffer exceeds 4 GiB"));
            }
            TypedColumn::Utf8 {
                data: data.seal(),
                offsets: offsets.seal(),
                null,
                missing,
            }
        }
        _ => TypedColumn::Mixed {
            data: values,
            null,
            missing,
        },
    }
}

#[cfg(test)]
#[path = "json_batch_scan_tests.rs"]
mod tests;
