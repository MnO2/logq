//! Native RFC 4180 CSV and TSV reader and columnar batch scanner.
//!
//! Both the row pipeline (`datasource::Reader` via [`CsvRowReader`]) and the columnar batch
//! pipeline ([`CsvBatchScanOperator`]) share the exact same RFC 4180 framing, UTF-8 BOM
//! handling, UTF-8 validation, and dynamic cell typing rules so every query produces identical
//! values, types, NULL/MISSING distinctions, and parse errors across `stdin`, single-thread
//! batch, and parallel execution.

use crate::common::types::{Value, Variables};
use crate::execution::batch::{
    BATCH_SIZE, BatchSchema, BatchStream, ColumnBatch, ColumnType, DeferredError, TypedColumn,
};
use crate::execution::datasource::{ErrorTracker, InputOrigin, ReaderError, ReaderResult};
use crate::execution::field_analysis::JsonProjection;
use crate::execution::json_column_builder::JsonColumnBuilder;
use crate::execution::stream::Record;
use crate::execution::types::{StreamError, StreamResult};
use crate::simd::selection::SelectionVector;
use ordered_float::OrderedFloat;
use std::io::BufRead;
use std::sync::Arc;

/// Reusable decoded fields of one CSV/TSV record (zero per-field heap allocations).
#[derive(Debug, Default)]
pub(crate) struct CsvRecord {
    data: Vec<u8>,
    /// `(start, end, was_quoted)` into `data` for each field.
    spans: Vec<(usize, usize, bool)>,
}

impl CsvRecord {
    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.spans.len()
    }

    #[inline]
    pub(crate) fn field_bytes(&self, index: usize) -> (&[u8], bool) {
        let (start, end, quoted) = self.spans[index];
        (&self.data[start..end], quoted)
    }
}

/// Wait out `EINTR` while calling `BufRead::fill_buf`.
#[inline]
fn await_fill_buf(reader: &mut dyn BufRead) -> ReaderResult<&[u8]> {
    loop {
        match reader.fill_buf() {
            Ok(_) => break,
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(ReaderError::Io(err)),
        }
    }
    reader.fill_buf().map_err(ReaderError::Io)
}

/// Stateful RFC 4180 record framer supporting arbitrary `BufRead` chunk boundaries,
/// `""` quote escaping, embedded delimiters/newlines inside quotes, CRLF/LF endings,
/// and optional UTF-8 BOM stripping before the header row.
#[derive(Debug)]
pub(crate) struct CsvRecordReader {
    delimiter: u8,
    bom_checked: bool,
    pending: [u8; 3],
    pending_pos: usize,
    pending_len: usize,
    /// Number of `\n` bytes consumed so far from the stream.
    newlines_seen: usize,
    /// `newlines_seen` at the start of the most recently begun record (0-based line offset).
    record_start_line: usize,
}

impl CsvRecordReader {
    pub(crate) fn new(delimiter: u8, strip_bom: bool) -> Self {
        Self {
            delimiter,
            bom_checked: !strip_bom,
            pending: [0; 3],
            pending_pos: 0,
            pending_len: 0,
            newlines_seen: 0,
            record_start_line: 0,
        }
    }

    #[inline]
    pub(crate) fn newlines_seen(&self) -> usize {
        self.newlines_seen
    }

    #[inline]
    pub(crate) fn record_start_line(&self) -> usize {
        self.record_start_line
    }

    #[inline]
    pub(crate) fn advance_newlines(&mut self, count: usize) {
        self.newlines_seen += count;
    }

    #[inline]
    fn has_pending(&self) -> bool {
        self.pending_pos < self.pending_len
    }

    /// Strip a leading UTF-8 BOM (`0xEF 0xBB 0xBF`) at the start of the stream.
    ///
    /// When byte 0 is not `0xEF`, zero bytes are pre-consumed. When byte 0 is `0xEF`,
    /// either all 3 bytes are a BOM (discarded) or they belong to field 0 of row 0
    /// (completely drained during row 0, or row 0 fails UTF-8 validation).
    fn check_bom(&mut self, reader: &mut dyn BufRead) -> ReaderResult<()> {
        if self.bom_checked {
            return Ok(());
        }
        self.bom_checked = true;
        let first = await_fill_buf(reader)?;
        if first.is_empty() || first[0] != 0xEF {
            return Ok(());
        }
        while self.pending_len < 3 {
            let chunk = await_fill_buf(reader)?;
            if chunk.is_empty() {
                break;
            }
            let take = (3 - self.pending_len).min(chunk.len());
            self.pending[self.pending_len..self.pending_len + take].copy_from_slice(&chunk[..take]);
            self.pending_len += take;
            reader.consume(take);
        }
        if self.pending_len == 3 && self.pending == [0xEF, 0xBB, 0xBF] {
            self.pending_pos = 3;
        }
        Ok(())
    }

    /// Peek the next available byte slice (draining `pending` first, else `reader.fill_buf`).
    #[inline]
    fn peek_chunk<'a>(&'a self, reader: &'a mut dyn BufRead) -> ReaderResult<(&'a [u8], bool)> {
        if self.pending_pos < self.pending_len {
            Ok((&self.pending[self.pending_pos..self.pending_len], true))
        } else {
            Ok((await_fill_buf(reader)?, false))
        }
    }

    #[inline]
    fn consume_chunk(&mut self, reader: &mut dyn BufRead, from_pending: bool, amount: usize) {
        if from_pending {
            self.pending_pos += amount;
        } else {
            reader.consume(amount);
        }
    }

    /// Discard bytes up to and including the next `\n` (or EOF) to resynchronize after a
    /// malformed CSV record when `--on-error skip` is enabled.
    pub(crate) fn discard_to_newline(&mut self, reader: &mut dyn BufRead) -> ReaderResult<()> {
        loop {
            let (nl_opt, chunk_len, from_pending) = {
                let (chunk, from_pending) = self.peek_chunk(reader)?;
                if chunk.is_empty() {
                    return Ok(());
                }
                (memchr::memchr(b'\n', chunk), chunk.len(), from_pending)
            };
            match nl_opt {
                Some(pos) => {
                    self.consume_chunk(reader, from_pending, pos + 1);
                    self.newlines_seen += 1;
                    return Ok(());
                }
                None => {
                    self.consume_chunk(reader, from_pending, chunk_len);
                }
            }
        }
    }

    /// Read one RFC 4180 record into `out`.
    /// Returns `Ok(true)` if a record was decoded, `Ok(false)` at clean EOF before any byte
    /// of a record, or `Err(ReaderError)` on I/O error or malformed CSV quoting.
    pub(crate) fn read_record(&mut self, reader: &mut dyn BufRead, out: &mut CsvRecord) -> ReaderResult<bool> {
        self.check_bom(reader)?;
        {
            let (chunk, _) = self.peek_chunk(reader)?;
            if chunk.is_empty() {
                return Ok(false);
            }
        }
        self.record_start_line = self.newlines_seen;
        out.data.clear();
        out.spans.clear();

        loop {
            let field_start = out.data.len();
            let (first_byte, from_pending) = {
                let (chunk, from_pending) = self.peek_chunk(reader)?;
                if chunk.is_empty() {
                    // EOF immediately after a trailing delimiter produces a final empty unquoted field.
                    out.spans.push((field_start, field_start, false));
                    return Ok(true);
                }
                (chunk[0], from_pending)
            };

            if first_byte == b'"' {
                self.consume_chunk(reader, from_pending, 1);
                // Quoted field: copy bytes until `"` is reached.
                loop {
                    let (pos_opt, chunk_len, from_pending, nl_count) = {
                        let (chunk, from_pending) = self.peek_chunk(reader)?;
                        if chunk.is_empty() {
                            return Err(ReaderError::CsvParse("unterminated quoted field".to_string()));
                        }
                        if let Some(pos) = memchr::memchr(b'"', chunk) {
                            let slice = &chunk[..pos];
                            out.data.extend_from_slice(slice);
                            let nls = memchr::memchr_iter(b'\n', slice).count();
                            (Some(pos), chunk.len(), from_pending, nls)
                        } else {
                            out.data.extend_from_slice(chunk);
                            let nls = memchr::memchr_iter(b'\n', chunk).count();
                            (None, chunk.len(), from_pending, nls)
                        }
                    };
                    self.newlines_seen += nl_count;
                    match pos_opt {
                        None => self.consume_chunk(reader, from_pending, chunk_len),
                        Some(pos) => {
                            self.consume_chunk(reader, from_pending, pos + 1);
                            // Inspect the byte immediately after the quote.
                            let next = {
                                let (chunk, fp) = self.peek_chunk(reader)?;
                                chunk.first().copied().map(|b| (b, fp))
                            };
                            match next {
                                None => {
                                    out.spans.push((field_start, out.data.len(), true));
                                    return Ok(true);
                                }
                                Some((b'"', fp)) => {
                                    // Escaped quote `""` -> single literal `"`.
                                    self.consume_chunk(reader, fp, 1);
                                    out.data.push(b'"');
                                }
                                Some((b, fp)) if b == self.delimiter => {
                                    self.consume_chunk(reader, fp, 1);
                                    out.spans.push((field_start, out.data.len(), true));
                                    break; // continue to next field
                                }
                                Some((b'\n', fp)) => {
                                    self.consume_chunk(reader, fp, 1);
                                    self.newlines_seen += 1;
                                    out.spans.push((field_start, out.data.len(), true));
                                    return Ok(true);
                                }
                                Some((b'\r', fp)) => {
                                    self.consume_chunk(reader, fp, 1);
                                    let after_cr = {
                                        let (chunk, fp2) = self.peek_chunk(reader)?;
                                        chunk.first().copied().map(|b| (b, fp2))
                                    };
                                    match after_cr {
                                        Some((b'\n', fp2)) => {
                                            self.consume_chunk(reader, fp2, 1);
                                            self.newlines_seen += 1;
                                            out.spans.push((field_start, out.data.len(), true));
                                            return Ok(true);
                                        }
                                        _ => {
                                            return Err(ReaderError::CsvParse(
                                                "expected LF after CR following closing quote".to_string(),
                                            ));
                                        }
                                    }
                                }
                                Some(_) => {
                                    return Err(ReaderError::CsvParse(
                                        "unexpected character after closing quote".to_string(),
                                    ));
                                }
                            }
                        }
                    }
                }
            } else {
                // Unquoted field: scan for delimiter, LF, or unexpected bare quote.
                let delim = self.delimiter;
                loop {
                    let (term_opt, chunk_len, from_pending) = {
                        let (chunk, from_pending) = self.peek_chunk(reader)?;
                        if chunk.is_empty() {
                            out.spans.push((field_start, out.data.len(), false));
                            return Ok(true);
                        }
                        if let Some(pos) = memchr::memchr3(delim, b'\n', b'"', chunk) {
                            let term = chunk[pos];
                            out.data.extend_from_slice(&chunk[..pos]);
                            (Some((pos, term)), chunk.len(), from_pending)
                        } else {
                            out.data.extend_from_slice(chunk);
                            (None, chunk.len(), from_pending)
                        }
                    };
                    match term_opt {
                        None => self.consume_chunk(reader, from_pending, chunk_len),
                        Some((pos, term)) => {
                            self.consume_chunk(reader, from_pending, pos + 1);
                            if term == b'"' {
                                return Err(ReaderError::CsvParse("unexpected quote in unquoted field".to_string()));
                            }
                            if term == delim {
                                out.spans.push((field_start, out.data.len(), false));
                                break; // continue to next field
                            }
                            self.newlines_seen += 1;
                            // LF terminates the record; strip a preceding CR if CRLF.
                            if out.data.len() > field_start && out.data.last() == Some(&b'\r') {
                                out.data.pop();
                            }
                            out.spans.push((field_start, out.data.len(), false));
                            return Ok(true);
                        }
                    }
                }
            }
        }
    }
}

/// Read the header row from a CSV/TSV stream along with the number of `\n` bytes consumed by the
/// header row, stripping a leading UTF-8 BOM if present. Returns `Ok(None)` for an empty stream.
pub(crate) fn read_csv_header_with_lines(
    reader: &mut dyn BufRead,
    delimiter: u8,
) -> ReaderResult<Option<(Vec<String>, usize)>> {
    let mut record_reader = CsvRecordReader::new(delimiter, true);
    let mut record = CsvRecord::default();
    if !record_reader.read_record(reader, &mut record)? {
        return Ok(None);
    }
    let mut headers = Vec::with_capacity(record.len());
    for i in 0..record.len() {
        let (bytes, _) = record.field_bytes(i);
        let name =
            std::str::from_utf8(bytes).map_err(|_| ReaderError::CsvParse("invalid UTF-8 in CSV header".to_string()))?;
        headers.push(name.to_string());
    }
    debug_assert!(!record_reader.has_pending());
    Ok(Some((headers, record_reader.newlines_seen())))
}

/// Read the header row from a CSV/TSV stream, stripping a leading UTF-8 BOM if present.
/// Returns `Ok(None)` for an empty (or BOM-only) stream.
#[cfg(test)]
pub(crate) fn read_csv_header(reader: &mut dyn BufRead, delimiter: u8) -> ReaderResult<Option<Vec<String>>> {
    Ok(read_csv_header_with_lines(reader, delimiter)?.map(|(headers, _)| headers))
}

enum CsvScalar<'a> {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(&'a str),
}

/// Classify an unquoted UTF-8 cell according to dynamic CSV/TSV typing rules:
/// - empty -> `Null`
/// - `"true"` / `"false"` -> `Bool`
/// - exact signed 64-bit integer without leading zeros (except `"0"` / `"-0"`) -> `Int`
/// - finite JSON-syntax float (`.` or `e`/`E`, leading digit, no leading zeros) -> `Float`
/// - anything else (including overflowing ints, non-finite floats, leading-zero IDs, `+...`) -> `Str`.
#[inline]
fn classify_unquoted(s: &str) -> CsvScalar<'_> {
    let bytes = s.as_bytes();
    if bytes.is_empty() {
        return CsvScalar::Null;
    }
    match bytes[0] {
        b't' => {
            if bytes == b"true" {
                CsvScalar::Bool(true)
            } else {
                CsvScalar::Str(s)
            }
        }
        b'f' => {
            if bytes == b"false" {
                CsvScalar::Bool(false)
            } else {
                CsvScalar::Str(s)
            }
        }
        b'-' | b'0'..=b'9' => parse_number_or_str(s),
        _ => CsvScalar::Str(s),
    }
}

#[inline]
fn parse_number_or_str(s: &str) -> CsvScalar<'_> {
    let bytes = s.as_bytes();
    let (neg, mut i) = if bytes[0] == b'-' { (true, 1) } else { (false, 0) };
    if i >= bytes.len() || !bytes[i].is_ascii_digit() {
        return CsvScalar::Str(s);
    }

    if bytes[i] == b'0' {
        i += 1;
        if i == bytes.len() {
            return CsvScalar::Int(0);
        }
        if bytes[i] != b'.' && bytes[i] != b'e' && bytes[i] != b'E' {
            // Leading-zero tokens such as `007` or `02139` stay strings.
            return CsvScalar::Str(s);
        }
    } else {
        let mut acc: i64 = 0;
        let mut overflow = false;
        if neg {
            while i < bytes.len() && bytes[i].is_ascii_digit() {
                if !overflow {
                    match acc
                        .checked_mul(10)
                        .and_then(|v| v.checked_sub((bytes[i] - b'0') as i64))
                    {
                        Some(next) => acc = next,
                        None => overflow = true,
                    }
                }
                i += 1;
            }
        } else {
            while i < bytes.len() && bytes[i].is_ascii_digit() {
                if !overflow {
                    match acc
                        .checked_mul(10)
                        .and_then(|v| v.checked_add((bytes[i] - b'0') as i64))
                    {
                        Some(next) => acc = next,
                        None => overflow = true,
                    }
                }
                i += 1;
            }
        }
        if i == bytes.len() {
            return if overflow {
                CsvScalar::Str(s)
            } else {
                CsvScalar::Int(acc)
            };
        }
        if bytes[i] != b'.' && bytes[i] != b'e' && bytes[i] != b'E' {
            return CsvScalar::Str(s);
        }
    }

    // Validate strict finite float syntax before invoking `str::parse::<f64>()`.
    if bytes[i] == b'.' {
        i += 1;
        if i >= bytes.len() || !bytes[i].is_ascii_digit() {
            return CsvScalar::Str(s);
        }
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
    }
    if i < bytes.len() && (bytes[i] == b'e' || bytes[i] == b'E') {
        i += 1;
        if i < bytes.len() && (bytes[i] == b'+' || bytes[i] == b'-') {
            i += 1;
        }
        if i >= bytes.len() || !bytes[i].is_ascii_digit() {
            return CsvScalar::Str(s);
        }
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
    }
    if i != bytes.len() {
        return CsvScalar::Str(s);
    }
    match s.parse::<f64>() {
        Ok(f) if f.is_finite() => CsvScalar::Float(f),
        _ => CsvScalar::Str(s),
    }
}

#[inline]
fn cell_str_to_value(s: &str, quoted: bool) -> Value {
    if quoted {
        return Value::String(s.into());
    }
    match classify_unquoted(s) {
        CsvScalar::Null => Value::Null,
        CsvScalar::Bool(b) => Value::Boolean(b),
        CsvScalar::Int(i) => Value::Int(i),
        CsvScalar::Float(f) => Value::Float(OrderedFloat(f)),
        CsvScalar::Str(s) => Value::String(s.into()),
    }
}

#[inline]
fn push_csv_cell_str(builder: &mut JsonColumnBuilder, s: &str, quoted: bool) {
    if quoted {
        builder.put_str(s);
        return;
    }
    match classify_unquoted(s) {
        CsvScalar::Null => builder.put_null(),
        CsvScalar::Bool(b) => builder.put_bool(b),
        CsvScalar::Int(i) => builder.put_int(i),
        CsvScalar::Float(f) => builder.put_float(f),
        CsvScalar::Str(s) => builder.put_str(s),
    }
}

#[cfg(test)]
pub(crate) fn parse_csv_cell(bytes: &[u8], quoted: bool) -> ReaderResult<Value> {
    let s = std::str::from_utf8(bytes).map_err(|_| ReaderError::CsvParse("invalid UTF-8 in CSV field".to_string()))?;
    Ok(cell_str_to_value(s, quoted))
}

/// Row-oriented CSV/TSV reader backing `datasource::Reader<R>` (used for `stdin`, `SELECT *`,
/// prefix `LIMIT`, and fallback plans).
#[derive(Debug)]
pub(crate) struct CsvRowReader {
    record_reader: CsvRecordReader,
    record: CsvRecord,
    required_fields: Option<Arc<JsonProjection>>,
    headers: Option<Vec<String>>,
    keep_col: Vec<bool>,
    done: bool,
    error_tracker: ErrorTracker,
}

impl CsvRowReader {
    pub(crate) fn new(delimiter: u8, required_fields: Option<Arc<JsonProjection>>) -> Self {
        Self {
            record_reader: CsvRecordReader::new(delimiter, true),
            record: CsvRecord::default(),
            required_fields,
            headers: None,
            keep_col: Vec::new(),
            done: false,
            error_tracker: ErrorTracker::default(),
        }
    }

    pub(crate) fn with_error_tracker(mut self, error_tracker: ErrorTracker) -> Self {
        self.error_tracker = error_tracker;
        self
    }

    /// Returns `true` only when `buf` already holds a complete CSV record (or, when not skipping
    /// errors, a definitively malformed record) so `read_record_with_source` can return without
    /// issuing an underlying `read()` call that might block an open pipe.
    pub(crate) fn has_buffered_input(&self, buf: &[u8]) -> bool {
        if self.done || self.headers.is_none() || !self.record_reader.bom_checked || self.record_reader.has_pending() {
            return false;
        }
        let delim = self.record_reader.delimiter;
        let skip = self.error_tracker.is_skip();
        let mut pos = 0usize;
        while pos < buf.len() {
            let rec_start = pos;
            let mut valid = true;
            loop {
                if pos >= buf.len() {
                    return false;
                }
                if buf[pos] == b'"' {
                    pos += 1;
                    loop {
                        let Some(rel) = memchr::memchr(b'"', &buf[pos..]) else {
                            return false;
                        };
                        pos += rel + 1;
                        let Some(&next) = buf.get(pos) else {
                            return false;
                        };
                        if next == b'"' {
                            pos += 1;
                        } else if next == delim || next == b'\n' {
                            pos += 1;
                            break;
                        } else if next == b'\r' {
                            pos += 1;
                            match buf.get(pos) {
                                None => return false,
                                Some(&b'\n') => {
                                    pos += 1;
                                    break;
                                }
                                Some(_) => {
                                    valid = false;
                                    break;
                                }
                            }
                        } else {
                            valid = false;
                            break;
                        }
                    }
                    if !valid || buf[pos - 1] == b'\n' {
                        break;
                    }
                } else {
                    let Some(rel) = memchr::memchr3(delim, b'\n', b'"', &buf[pos..]) else {
                        return false;
                    };
                    let term = buf[pos + rel];
                    pos += rel + 1;
                    if term == delim {
                        continue;
                    }
                    if term == b'\n' {
                        break;
                    }
                    valid = false;
                    break;
                }
            }
            if !valid {
                if !skip {
                    return true;
                }
                let Some(rel) = memchr::memchr(b'\n', &buf[pos..]) else {
                    return false;
                };
                pos += rel + 1;
                continue;
            }
            if std::str::from_utf8(&buf[rec_start..pos]).is_ok() || !skip {
                return true;
            }
        }
        false
    }

    #[cfg(test)]
    pub(crate) fn read_record(&mut self, rdr: &mut dyn BufRead) -> ReaderResult<Option<Record>> {
        self.read_record_with_source(rdr, None)
    }

    pub(crate) fn read_record_with_source(
        &mut self,
        rdr: &mut dyn BufRead,
        source: Option<&str>,
    ) -> ReaderResult<Option<Record>> {
        let wrap = |err: ReaderError, record_start_line: usize| -> ReaderError {
            let line = (!matches!(err, ReaderError::Io(_))).then_some(record_start_line + 1);
            err.with_context(source, line)
        };
        if self.done {
            return Ok(None);
        }
        if self.headers.is_none() {
            if !self
                .record_reader
                .read_record(rdr, &mut self.record)
                .map_err(|e| wrap(e, self.record_reader.record_start_line()))?
            {
                self.done = true;
                return Ok(None);
            }
            let mut headers = Vec::with_capacity(self.record.len());
            let mut keep_col = Vec::with_capacity(self.record.len());
            for i in 0..self.record.len() {
                let (bytes, _) = self.record.field_bytes(i);
                let name = std::str::from_utf8(bytes).map_err(|_| {
                    wrap(
                        ReaderError::CsvParse("invalid UTF-8 in CSV header".to_string()),
                        self.record_reader.record_start_line(),
                    )
                })?;
                let keep = self
                    .required_fields
                    .as_ref()
                    .is_none_or(|proj| proj.fields().contains_key(name));
                headers.push(name.to_string());
                keep_col.push(keep);
            }
            self.headers = Some(headers);
            self.keep_col = keep_col;
        }

        loop {
            match self.record_reader.read_record(rdr, &mut self.record) {
                Ok(false) => {
                    self.done = true;
                    return Ok(None);
                }
                Ok(true) => {}
                Err(ReaderError::CsvParse(_)) if self.error_tracker.is_skip() => {
                    self.record_reader
                        .discard_to_newline(rdr)
                        .map_err(|e| wrap(e, self.record_reader.record_start_line()))?;
                    self.error_tracker.record_skipped();
                    continue;
                }
                Err(e) => {
                    return Err(wrap(e, self.record_reader.record_start_line()));
                }
            }

            let headers = self.headers.as_ref().unwrap();
            let num_fields = self.record.len();

            // Validate UTF-8 on every field of the row (including unprojected and trailing extra fields)
            // so parse errors never depend on which columns a query projects.
            let mut invalid_utf8 = false;
            for i in 0..num_fields {
                let (bytes, _) = self.record.field_bytes(i);
                if std::str::from_utf8(bytes).is_err() {
                    invalid_utf8 = true;
                    break;
                }
            }
            if invalid_utf8 {
                if self.error_tracker.is_skip() {
                    self.error_tracker.record_skipped();
                    continue;
                }
                return Err(wrap(
                    ReaderError::CsvParse("invalid UTF-8 in CSV field".to_string()),
                    self.record_reader.record_start_line(),
                ));
            }

            let mut vars = Variables::with_capacity(headers.len());
            for (i, header) in headers.iter().enumerate() {
                if !self.keep_col[i] {
                    continue;
                }
                if i < num_fields {
                    let (bytes, quoted) = self.record.field_bytes(i);
                    // Already validated above.
                    let s = std::str::from_utf8(bytes).expect("validated UTF-8");
                    vars.insert(header.clone(), cell_str_to_value(s, quoted));
                } else {
                    vars.insert(header.clone(), Value::Null);
                }
            }
            return Ok(Some(Record::new_with_variables(vars)));
        }
    }
}

/// Columnar batch scanner for CSV and TSV inputs with query-driven column pruning and
/// direct primitive column building (`Int64`, `Float64`, `Boolean`, `Utf8`, upgrading to
/// `Mixed` only on genuinely heterogeneous batches).
pub(crate) struct CsvBatchScanOperator {
    reader: Box<dyn BufRead>,
    delimiter: u8,
    schema: BatchSchema,
    record_reader: CsvRecordReader,
    record: CsvRecord,
    /// Maps CSV column index `0..header_len` -> output column index in `self.schema.names`.
    /// `None` until the header row is lazily parsed (or supplied via `new_projected_with_headers`).
    col_map: Option<Vec<Option<usize>>>,
    has_projected_cols: bool,
    failed: DeferredError,
    done: bool,
    dictionary: bool,
    origin: Option<InputOrigin>,
    error_tracker: ErrorTracker,
}

impl CsvBatchScanOperator {
    fn build_schema_names(projection: &JsonProjection) -> Vec<String> {
        let fields = projection.names();
        let mut seen = hashbrown::HashSet::with_capacity(fields.len());
        let mut names = Vec::with_capacity(fields.len());
        for field in fields {
            if seen.insert(field.as_str()) {
                names.push(field.clone());
            }
        }
        names
    }

    fn build_col_map(headers: &[String], schema_names: &[String]) -> (Vec<Option<usize>>, bool) {
        let mut name_to_col = hashbrown::HashMap::with_capacity(schema_names.len());
        for (idx, name) in schema_names.iter().enumerate() {
            name_to_col.insert(name.as_str(), idx);
        }
        let mut col_map = Vec::with_capacity(headers.len());
        let mut has_projected = false;
        for header in headers {
            let mapped = name_to_col.get(header.as_str()).copied();
            if mapped.is_some() {
                has_projected = true;
            }
            col_map.push(mapped);
        }
        (col_map, has_projected)
    }

    pub(crate) fn new_projected(reader: Box<dyn BufRead>, delimiter: u8, projection: JsonProjection) -> Self {
        let names = Self::build_schema_names(&projection);
        let schema = BatchSchema {
            types: vec![ColumnType::Mixed; names.len()],
            names,
        };
        Self {
            reader,
            delimiter,
            schema,
            record_reader: CsvRecordReader::new(delimiter, true),
            record: CsvRecord::default(),
            col_map: None,
            has_projected_cols: false,
            failed: DeferredError::default(),
            done: false,
            dictionary: false,
            origin: None,
            error_tracker: ErrorTracker::default(),
        }
    }

    /// Construct a scanner for a data chunk whose header row was already parsed once (used by
    /// parallel chunked stream workers).
    pub(crate) fn new_projected_with_headers(
        reader: Box<dyn BufRead>,
        delimiter: u8,
        headers: Arc<Vec<String>>,
        projection: JsonProjection,
    ) -> Self {
        let names = Self::build_schema_names(&projection);
        let (col_map, has_projected_cols) = Self::build_col_map(&headers, &names);
        let schema = BatchSchema {
            types: vec![ColumnType::Mixed; names.len()],
            names,
        };
        Self {
            reader,
            delimiter,
            schema,
            record_reader: CsvRecordReader::new(delimiter, false),
            record: CsvRecord::default(),
            col_map: Some(col_map),
            has_projected_cols,
            failed: DeferredError::default(),
            done: false,
            dictionary: false,
            origin: None,
            error_tracker: ErrorTracker::default(),
        }
    }

    pub(crate) fn with_origin(mut self, origin: Option<InputOrigin>) -> Self {
        self.origin = origin;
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

    fn format_reader_error(&self, err: ReaderError) -> StreamError {
        let line = (!matches!(err, ReaderError::Io(_))).then_some(self.record_reader.record_start_line());
        self.format_error(line, &err.detail())
    }

    fn ensure_headers(&mut self) -> StreamResult<bool> {
        if self.col_map.is_some() {
            return Ok(true);
        }
        match self.record_reader.read_record(&mut *self.reader, &mut self.record) {
            Ok(false) => {
                self.done = true;
                Ok(false)
            }
            Ok(true) => {
                let mut headers = Vec::with_capacity(self.record.len());
                for i in 0..self.record.len() {
                    let (bytes, _) = self.record.field_bytes(i);
                    let name = std::str::from_utf8(bytes).map_err(|_| {
                        self.format_error(Some(self.record_reader.record_start_line()), "invalid CSV/TSV input")
                    })?;
                    headers.push(name.to_string());
                }
                let (col_map, has_projected_cols) = Self::build_col_map(&headers, &self.schema.names);
                self.col_map = Some(col_map);
                self.has_projected_cols = has_projected_cols;
                Ok(true)
            }
            Err(err) => {
                self.done = true;
                Err(self.format_reader_error(err))
            }
        }
    }

    /// Scan one CSV/TSV data row into `columns`.
    /// Fast path: when a full line lies in `BufRead::fill_buf()` with no `"` quotes, validate
    /// UTF-8 once over the line and SIMD-scan delimiters, skipping unprojected columns with
    /// zero copies. Quoted rows and buffer-straddling rows fall back to `CsvRecordReader`.
    fn scan_row(&mut self, columns: &mut [JsonColumnBuilder]) -> StreamResult<Option<()>> {
        loop {
            if !self.record_reader.has_pending() {
                let window = match await_fill_buf(&mut *self.reader) {
                    Ok(w) => w,
                    Err(err) => return Err(self.format_error(None, &err.detail())),
                };
                if window.is_empty() {
                    return Ok(None);
                }
                if let Some(nl) = memchr::memchr(b'\n', window) {
                    let line = &window[..nl];
                    if memchr::memchr(b'"', line).is_none() {
                        let row_line = self.record_reader.newlines_seen();
                        let line_end = if nl > 0 && line[nl - 1] == b'\r' { nl - 1 } else { nl };
                        let Ok(line_str) = std::str::from_utf8(&line[..line_end]) else {
                            self.reader.consume(nl + 1);
                            self.record_reader.advance_newlines(1);
                            if self.error_tracker.is_skip() {
                                self.error_tracker.record_skipped();
                                continue;
                            }
                            return Err(self.format_error(Some(row_line), "invalid CSV/TSV input"));
                        };
                        let col_map = self.col_map.as_ref().expect("headers initialized");
                        for col in columns.iter_mut() {
                            col.begin_row();
                        }
                        if self.has_projected_cols {
                            let bytes = line_str.as_bytes();
                            let mut start = 0usize;
                            let mut field_idx = 0usize;
                            for pos in memchr::memchr_iter(self.delimiter, bytes) {
                                if field_idx < col_map.len() {
                                    if let Some(dest) = col_map[field_idx] {
                                        push_csv_cell_str(&mut columns[dest], &line_str[start..pos], false);
                                    }
                                }
                                start = pos + 1;
                                field_idx += 1;
                            }
                            if field_idx < col_map.len() {
                                if let Some(dest) = col_map[field_idx] {
                                    push_csv_cell_str(&mut columns[dest], &line_str[start..], false);
                                }
                            }
                            let num_fields = field_idx + 1;
                            for &dest in &col_map[num_fields.min(col_map.len())..] {
                                if let Some(dest) = dest {
                                    columns[dest].put_null();
                                }
                            }
                        }
                        self.reader.consume(nl + 1);
                        self.record_reader.advance_newlines(1);
                        return Ok(Some(()));
                    }
                }
            }

            // General RFC 4180 path (quoted fields, multiline records, window-spanning rows, or EOF without LF).
            match self.record_reader.read_record(&mut *self.reader, &mut self.record) {
                Ok(false) => return Ok(None),
                Ok(true) => {}
                Err(ReaderError::CsvParse(_)) if self.error_tracker.is_skip() => {
                    self.record_reader
                        .discard_to_newline(&mut *self.reader)
                        .map_err(|err| self.format_reader_error(err))?;
                    self.error_tracker.record_skipped();
                    continue;
                }
                Err(err) => return Err(self.format_reader_error(err)),
            }

            let num_fields = self.record.len();
            let mut invalid_utf8 = false;
            for i in 0..num_fields {
                let (bytes, _) = self.record.field_bytes(i);
                if std::str::from_utf8(bytes).is_err() {
                    invalid_utf8 = true;
                    break;
                }
            }
            if invalid_utf8 {
                if self.error_tracker.is_skip() {
                    self.error_tracker.record_skipped();
                    continue;
                }
                return Err(self.format_error(Some(self.record_reader.record_start_line()), "invalid CSV/TSV input"));
            }

            let col_map = self.col_map.as_ref().expect("headers initialized");
            for col in columns.iter_mut() {
                col.begin_row();
            }
            if self.has_projected_cols {
                let mapped_fields = num_fields.min(col_map.len());
                for (i, &dest) in col_map.iter().enumerate().take(mapped_fields) {
                    if let Some(dest) = dest {
                        let (bytes, quoted) = self.record.field_bytes(i);
                        let s = std::str::from_utf8(bytes).expect("validated UTF-8");
                        push_csv_cell_str(&mut columns[dest], s, quoted);
                    }
                }
                for &dest in &col_map[mapped_fields..] {
                    if let Some(dest) = dest {
                        columns[dest].put_null();
                    }
                }
            }
            return Ok(Some(()));
        }
    }
}

impl BatchStream for CsvBatchScanOperator {
    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        self.failed.raise()?;
        if self.done {
            return Ok(None);
        }
        if !self.ensure_headers()? {
            return Ok(None);
        }

        let mut columns: Vec<_> = (0..self.schema.names.len()).map(|_| JsonColumnBuilder::new()).collect();
        let dictionary = self.dictionary;
        let finish = |columns: Vec<JsonColumnBuilder>| -> Vec<TypedColumn> {
            columns.into_iter().map(|c| c.finish(dictionary)).collect()
        };

        let mut len = 0;
        while len < BATCH_SIZE {
            match self.scan_row(&mut columns) {
                Ok(Some(())) => len += 1,
                Ok(None) => {
                    self.done = true;
                    break;
                }
                Err(error) => {
                    self.done = true;
                    if len == 0 {
                        return Err(error);
                    }
                    for col in &mut columns {
                        col.rollback_to(len);
                    }
                    let batch = ColumnBatch {
                        columns: finish(columns),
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
        Ok(Some(ColumnBatch {
            columns: finish(columns),
            names: self.schema.names.clone(),
            selection: SelectionVector::All,
            len,
        }))
    }

    fn schema(&self) -> &BatchSchema {
        &self.schema
    }

    fn close(&self) {}
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution::batch::BatchToRowAdapter;
    use std::io::{self, BufReader, Read};

    /// Reader yielding at most `step` bytes per `read` to stress buffer-boundary framing.
    struct TrickleReader<'a> {
        data: &'a [u8],
        pos: usize,
        step: usize,
    }

    impl Read for TrickleReader<'_> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            if self.pos >= self.data.len() {
                return Ok(0);
            }
            let take = buf.len().min(self.step).min(self.data.len() - self.pos);
            buf[..take].copy_from_slice(&self.data[self.pos..self.pos + take]);
            self.pos += take;
            Ok(take)
        }
    }

    #[test]
    fn dynamic_cell_typer_covers_every_scalar_and_edge_case() {
        assert_eq!(parse_csv_cell(b"", false).unwrap(), Value::Null);
        assert_eq!(parse_csv_cell(b"", true).unwrap(), Value::String("".into()));
        assert_eq!(parse_csv_cell(b"true", false).unwrap(), Value::Boolean(true));
        assert_eq!(parse_csv_cell(b"false", false).unwrap(), Value::Boolean(false));
        assert_eq!(parse_csv_cell(b"true", true).unwrap(), Value::String("true".into()));
        assert_eq!(parse_csv_cell(b"0", false).unwrap(), Value::Int(0));
        assert_eq!(parse_csv_cell(b"-0", false).unwrap(), Value::Int(0));
        assert_eq!(parse_csv_cell(b"42", false).unwrap(), Value::Int(42));
        assert_eq!(parse_csv_cell(b"-42", false).unwrap(), Value::Int(-42));
        assert_eq!(
            parse_csv_cell(b"9223372036854775807", false).unwrap(),
            Value::Int(i64::MAX)
        );
        assert_eq!(
            parse_csv_cell(b"-9223372036854775808", false).unwrap(),
            Value::Int(i64::MIN)
        );
        // Overflowing i64, leading-zero IDs, plus-prefixed numbers stay strings.
        assert_eq!(
            parse_csv_cell(b"9223372036854775808", false).unwrap(),
            Value::String("9223372036854775808".into())
        );
        assert_eq!(parse_csv_cell(b"007", false).unwrap(), Value::String("007".into()));
        assert_eq!(parse_csv_cell(b"+42", false).unwrap(), Value::String("+42".into()));
        assert_eq!(parse_csv_cell(b"-", false).unwrap(), Value::String("-".into()));
        assert_eq!(parse_csv_cell(b"123", true).unwrap(), Value::String("123".into()));

        // Floats
        assert_eq!(
            parse_csv_cell(b"12.75", false).unwrap(),
            Value::Float(OrderedFloat(12.75))
        );
        assert_eq!(
            parse_csv_cell(b"-0.5", false).unwrap(),
            Value::Float(OrderedFloat(-0.5))
        );
        assert_eq!(parse_csv_cell(b"1e5", false).unwrap(), Value::Float(OrderedFloat(1e5)));
        assert_eq!(
            parse_csv_cell(b"1.5E-3", false).unwrap(),
            Value::Float(OrderedFloat(1.5e-3))
        );
        // Non-finite or malformed float-like tokens stay strings.
        assert_eq!(parse_csv_cell(b"1e400", false).unwrap(), Value::String("1e400".into()));
        assert_eq!(parse_csv_cell(b"NaN", false).unwrap(), Value::String("NaN".into()));
        assert_eq!(parse_csv_cell(b"inf", false).unwrap(), Value::String("inf".into()));
        assert_eq!(
            parse_csv_cell(b"192.168.1.1", false).unwrap(),
            Value::String("192.168.1.1".into())
        );
        assert_eq!(parse_csv_cell(b"1.", false).unwrap(), Value::String("1.".into()));
        assert_eq!(parse_csv_cell(b".5", false).unwrap(), Value::String(".5".into()));
        assert_eq!(
            parse_csv_cell(b"2026-01-01", false).unwrap(),
            Value::String("2026-01-01".into())
        );
        // Invalid UTF-8 errors.
        assert!(parse_csv_cell(&[0xFF, 0xFE], false).is_err());
    }

    #[test]
    fn rfc4180_framing_matches_across_arbitrary_buffer_sizes() {
        let input = "\u{feff}\"id\",name,score,flag,note\r\n\
                     1,\"Alice, Jr.\",98.5,true,\"line1\nline2\"\r\n\
                     2,\"Bob \"\"The Builder\"\"\",,false,\"\"\r\n\
                     3,Charlie,-10,true\n\
                     4,\"trailing crlf\r\nkept\",0,false,extra_ignored,more\n\
                     5,last_no_newline,1e2,true,";

        for step in [1, 2, 3, 7, 16, 4096] {
            let mut row_reader = CsvRowReader::new(b',', None);
            let mut buf_rdr = BufReader::with_capacity(
                step,
                TrickleReader {
                    data: input.as_bytes(),
                    pos: 0,
                    step,
                },
            );
            let mut row_records = Vec::new();
            while let Some(rec) = row_reader.read_record(&mut buf_rdr).unwrap() {
                row_records.push(rec);
            }
            assert_eq!(row_records.len(), 5, "step={step}");
            assert_eq!(row_records[0].get_field_value("id"), Some(&Value::Int(1)));
            assert_eq!(
                row_records[0].get_field_value("name"),
                Some(&Value::String("Alice, Jr.".into()))
            );
            assert_eq!(
                row_records[0].get_field_value("score"),
                Some(&Value::Float(OrderedFloat(98.5)))
            );
            assert_eq!(row_records[0].get_field_value("flag"), Some(&Value::Boolean(true)));
            assert_eq!(
                row_records[0].get_field_value("note"),
                Some(&Value::String("line1\nline2".into()))
            );

            assert_eq!(
                row_records[1].get_field_value("name"),
                Some(&Value::String("Bob \"The Builder\"".into()))
            );
            assert_eq!(row_records[1].get_field_value("score"), Some(&Value::Null));
            assert_eq!(row_records[1].get_field_value("note"), Some(&Value::String("".into())));

            // Shorter row pads trailing header column with NULL.
            assert_eq!(row_records[2].get_field_value("score"), Some(&Value::Int(-10)));
            assert_eq!(row_records[2].get_field_value("note"), Some(&Value::Null));

            assert_eq!(
                row_records[3].get_field_value("note"),
                Some(&Value::String("extra_ignored".into()))
            );
            assert_eq!(
                row_records[3].get_field_value("name"),
                Some(&Value::String("trailing crlf\r\nkept".into()))
            );

            // Trailing comma at EOF -> final empty unquoted field = NULL.
            assert_eq!(
                row_records[4].get_field_value("score"),
                Some(&Value::Float(OrderedFloat(100.0)))
            );
            assert_eq!(row_records[4].get_field_value("note"), Some(&Value::Null));

            // Batch scan must match row reader cell for cell, including missing column.
            let proj = JsonProjection::from_roots(vec![
                "id".into(),
                "name".into(),
                "score".into(),
                "flag".into(),
                "note".into(),
                "absent".into(),
            ]);
            let mut batch_scan = CsvBatchScanOperator::new_projected(
                Box::new(BufReader::with_capacity(
                    step,
                    TrickleReader {
                        data: input.as_bytes(),
                        pos: 0,
                        step,
                    },
                )),
                b',',
                proj,
            );
            let batch = batch_scan.next_batch().unwrap().unwrap();
            assert_eq!(batch.len, 5, "step={step}");
            assert!(matches!(batch.columns[0], TypedColumn::Int64 { .. }));
            assert!(matches!(batch.columns[1], TypedColumn::Utf8 { .. }));
            // score has float + int -> Mixed
            assert!(matches!(batch.columns[2], TypedColumn::Mixed { .. }));
            assert!(matches!(batch.columns[3], TypedColumn::Boolean { .. }));
            assert!(matches!(batch.columns[4], TypedColumn::Utf8 { .. }));
            for (row_idx, row_record) in row_records.iter().enumerate().take(5) {
                for (col_idx, col_name) in ["id", "name", "score", "flag", "note"].iter().enumerate() {
                    let batch_val = BatchToRowAdapter::extract_value(&batch.columns[col_idx], row_idx);
                    assert_eq!(
                        &batch_val,
                        row_record.get_field_value(col_name).unwrap(),
                        "step={step}, row={row_idx}, col={col_name}"
                    );
                }
                assert_eq!(
                    BatchToRowAdapter::extract_value(&batch.columns[5], row_idx),
                    Value::Missing,
                    "step={step}, row={row_idx}"
                );
            }
            assert!(batch_scan.next_batch().unwrap().is_none());
        }
    }

    #[test]
    fn duplicate_headers_and_short_rows_agree_between_row_and_batch() {
        let input = "a,b,a\n1,x,2\n3,y\n";
        let proj = JsonProjection::from_roots(vec!["a".into(), "missing_col".into()]);

        let mut row_reader = CsvRowReader::new(b',', Some(Arc::new(proj.clone())));
        let mut rdr = BufReader::new(input.as_bytes());
        let r0 = row_reader.read_record(&mut rdr).unwrap().unwrap();
        let r1 = row_reader.read_record(&mut rdr).unwrap().unwrap();
        assert!(row_reader.read_record(&mut rdr).unwrap().is_none());
        assert_eq!(r0.get_field_value("a"), Some(&Value::Int(2)));
        assert_eq!(r1.get_field_value("a"), Some(&Value::Null));

        let mut batch_scan =
            CsvBatchScanOperator::new_projected(Box::new(BufReader::new(input.as_bytes())), b',', proj);
        let batch = batch_scan.next_batch().unwrap().unwrap();
        assert_eq!(batch.len, 2);
        assert_eq!(BatchToRowAdapter::extract_value(&batch.columns[0], 0), Value::Int(2));
        assert_eq!(BatchToRowAdapter::extract_value(&batch.columns[0], 1), Value::Null);
        assert_eq!(BatchToRowAdapter::extract_value(&batch.columns[1], 0), Value::Missing);
        assert_eq!(BatchToRowAdapter::extract_value(&batch.columns[1], 1), Value::Missing);
    }

    #[test]
    fn malformed_quotes_and_deferred_error_order_match_row_reader() {
        let cases = [
            "a,b\n1,\"unterminated\n",
            "a,b\n1,\"bad\"trailing\n",
            "a,b\n1,unquoted\"quote\n",
            "a,b\n1,\"ok\"\rx\n",
        ];
        for bad in cases {
            let mut row_reader = CsvRowReader::new(b',', None);
            let mut rdr = BufReader::new(bad.as_bytes());
            assert!(row_reader.read_record(&mut rdr).is_err(), "row must reject: {bad:?}");

            let mut scan = CsvBatchScanOperator::new_projected(
                Box::new(BufReader::new(bad.as_bytes())),
                b',',
                JsonProjection::from_roots(vec!["a".into()]),
            );
            assert!(scan.next_batch().is_err(), "batch must reject: {bad:?}");
        }

        // Valid row before a malformed row: batch emits the valid row first, then raises error.
        let deferred = "a,b\n10,ok\n20,\"unterminated\n";
        let mut scan = CsvBatchScanOperator::new_projected(
            Box::new(BufReader::new(deferred.as_bytes())),
            b',',
            JsonProjection::from_roots(vec!["a".into()]),
        );
        let first = scan.next_batch().unwrap().unwrap();
        assert_eq!(first.len, 1);
        assert_eq!(BatchToRowAdapter::extract_value(&first.columns[0], 0), Value::Int(10));
        assert!(scan.next_batch().is_err());
    }

    #[test]
    fn tsv_and_empty_inputs_work_cleanly() {
        let tsv = "host\tstatus\tlatency\nweb-1\t200\t0.012\nweb-2\t500\t1.25\n";
        let mut scan = CsvBatchScanOperator::new_projected(
            Box::new(BufReader::new(tsv.as_bytes())),
            b'\t',
            JsonProjection::from_roots(vec!["host".into(), "status".into(), "latency".into()]),
        );
        let batch = scan.next_batch().unwrap().unwrap();
        assert_eq!(batch.len, 2);
        assert!(matches!(batch.columns[0], TypedColumn::Utf8 { .. }));
        assert!(matches!(batch.columns[1], TypedColumn::Int64 { .. }));
        assert!(matches!(batch.columns[2], TypedColumn::Float64 { .. }));
        assert_eq!(
            BatchToRowAdapter::extract_value(&batch.columns[0], 1),
            Value::String("web-2".into())
        );
        assert_eq!(BatchToRowAdapter::extract_value(&batch.columns[1], 1), Value::Int(500));
        assert_eq!(
            BatchToRowAdapter::extract_value(&batch.columns[2], 1),
            Value::Float(OrderedFloat(1.25))
        );

        for empty in ["", "\u{feff}", "a,b,c\n", "\u{feff}a,b,c\r\n"] {
            let mut scan = CsvBatchScanOperator::new_projected(
                Box::new(BufReader::new(empty.as_bytes())),
                b',',
                JsonProjection::from_roots(vec!["a".into()]),
            );
            assert!(scan.next_batch().unwrap().is_none(), "empty input: {empty:?}");
        }
    }
}
