//! Row-oriented record reader, error types, input origin tracking, and multi-file reader.

use super::compression::open_path;
use super::format::{LogFormat, delimited_separator};
use super::schema_fields::DataType;
use super::timestamp::{parse_epoch_timestamp, parse_s3_timestamp, parse_utc_timestamp};
use crate::common;
use crate::common::types::Value;
use crate::execution::batch_tokenizer;
use crate::execution::csv_batch_scan;
use crate::execution::field_analysis::JsonProjection;
use crate::execution::field_parser;
use crate::execution::json_reader;
use crate::execution::pipeline::source::FileInput;
use crate::execution::regex_format::{RegexFormat, RegexFormatError};
use crate::execution::stream::Record;
#[cfg(test)]
use linked_hash_map::LinkedHashMap;
use ordered_float::OrderedFloat;
#[cfg(test)]
use serde_json::Value as JsonValue;
use std::collections::VecDeque;
use std::io::{self, BufRead, Read};
use std::path::{Path, PathBuf};
use std::result;
use std::str::FromStr;
use std::sync::Arc;
use url;

pub type ReaderResult<T> = result::Result<T, ReaderError>;

/// Source identity and starting-line origin for a scanner, consulted only when formatting an
/// input error so happy-path scanning pays zero extra overhead.
#[derive(Clone)]
pub(crate) enum InputOrigin {
    /// Single file, shard, stdin, or framed chunk with a known 1-based starting line.
    Known { source: String, start_line: usize },
    /// Byte range of a regular file whose 1-based starting line is computed lazily on error.
    FileRange {
        source: String,
        input: Arc<FileInput>,
        start_byte: Arc<std::sync::atomic::AtomicU64>,
    },
}

impl InputOrigin {
    pub(crate) fn known(source: impl Into<String>, start_line: usize) -> Self {
        Self::Known {
            source: source.into(),
            start_line,
        }
    }

    pub(crate) fn source_name(&self) -> &str {
        match self {
            InputOrigin::Known { source, .. } | InputOrigin::FileRange { source, .. } => source,
        }
    }

    fn resolve_start_line(&self) -> usize {
        match self {
            InputOrigin::Known { start_line, .. } => *start_line,
            InputOrigin::FileRange { input, start_byte, .. } => {
                let offset = start_byte.load(std::sync::atomic::Ordering::Acquire);
                input.count_newlines_before(offset) + 1
            }
        }
    }

    /// Format a reader error with `<source>:<line>: <detail>` (for per-line parse/UTF-8 errors)
    /// or `<source>: <detail>` (for stream/decompression I/O errors), avoiding double-prefixing.
    pub(crate) fn format_error(&self, local_line_offset: Option<usize>, detail: &str) -> String {
        let source = self.source_name();
        if detail.starts_with(source) && detail[source.len()..].starts_with(':') {
            return detail.to_string();
        }
        match local_line_offset {
            Some(offset) => format!("{source}:{}: {detail}", self.resolve_start_line() + offset),
            None => format!("{source}: {detail}"),
        }
    }
}

#[derive(thiserror::Error, Debug)]
pub enum ReaderError {
    #[error("{0}")]
    Io(#[from] io::Error),
    #[error("{0}: {1}")]
    IoPath(PathBuf, io::Error),
    #[error("{}", Self::format_context(.origin, *.line, .detail))]
    WithContext {
        origin: String,
        line: Option<usize>,
        detail: String,
    },
    #[error("{0}")]
    ParseDateTime(#[from] chrono::format::ParseError),
    #[error("invalid timestamp field")]
    InvalidDateTime,
    #[error("{0}")]
    ParseIntegral(#[from] std::num::ParseIntError),
    #[error("{0}")]
    ParseFloat(#[from] std::num::ParseFloatError),
    #[error("numeric value out of range")]
    NumericOutOfRange,
    #[error("{0}")]
    ParseUrl(#[from] url::ParseError),
    #[error("{0}")]
    ParseHost(#[from] common::types::ParseHostError),
    #[error("{0}")]
    ParseHttpRequest(#[from] common::types::ParseHttpRequestError),
    #[error("{0}")]
    ParseJson(#[from] serde_json::Error),
    /// A JSONL line that holds another JSON value than an object (`json_reader::line_error`).
    #[error("{0}")]
    JsonRecord(&'static str),
    #[error("{0}")]
    CsvParse(String),
    #[error("{0}")]
    RegexFormat(#[from] RegexFormatError),
}

impl ReaderError {
    fn format_context(source: &str, line: Option<usize>, detail: &str) -> String {
        if detail.starts_with(source) && detail[source.len()..].starts_with(':') {
            return detail.to_string();
        }
        match line {
            Some(line) => format!("{source}:{line}: {detail}"),
            None => format!("{source}: {detail}"),
        }
    }

    pub(crate) fn with_context(self, source: Option<&str>, line: Option<usize>) -> Self {
        let Some(source) = source else {
            return self;
        };
        if matches!(self, ReaderError::WithContext { .. } | ReaderError::IoPath(..)) {
            return self;
        }
        let detail = self.detail();
        ReaderError::WithContext {
            origin: source.to_string(),
            line,
            detail,
        }
    }

    /// Canonical user-facing error detail shared across row, batch, and parallel scanners so
    /// every pipeline reports informative context while preserving exact cross-pipeline parity.
    pub(crate) fn detail(&self) -> String {
        match self {
            ReaderError::IoPath(path, err) => format!("{}: {err}", path.display()),
            ReaderError::WithContext { origin, line, detail } => Self::format_context(origin, *line, detail),
            ReaderError::Io(err) => err.to_string(),
            ReaderError::ParseDateTime(_) | ReaderError::InvalidDateTime => "invalid timestamp field".to_string(),
            ReaderError::ParseIntegral(_) => "invalid integer field".to_string(),
            ReaderError::ParseFloat(_) | ReaderError::NumericOutOfRange => "invalid float field".to_string(),
            ReaderError::ParseUrl(err) => err.to_string(),
            ReaderError::ParseHost(_) => "invalid host field".to_string(),
            ReaderError::ParseHttpRequest(_) => "invalid HTTP request field".to_string(),
            ReaderError::ParseJson(_) => json_reader::INVALID_JSON.to_string(),
            ReaderError::JsonRecord(detail) => detail.to_string(),
            ReaderError::CsvParse(_) => "invalid CSV/TSV input".to_string(),
            ReaderError::RegexFormat(err) => err.to_string(),
        }
    }
}

/// Policy for handling malformed input lines/records during scanning.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OnError {
    /// Abort the query immediately on the first malformed input line (default).
    #[default]
    Fail,
    /// Skip malformed input lines/records and report the skipped count on stderr.
    Skip,
}

impl FromStr for OnError {
    type Err = String;

    fn from_str(s: &str) -> result::Result<Self, Self::Err> {
        match s {
            "fail" => Ok(OnError::Fail),
            "skip" => Ok(OnError::Skip),
            _ => Err(format!("invalid --on-error value `{s}`: expected `fail` or `skip`")),
        }
    }
}

/// Shared, lock-free input error policy and skipped-line counter passed to every scanner in a query.
#[derive(Clone, Default, Debug)]
pub struct ErrorTracker {
    mode: OnError,
    skipped: Option<Arc<std::sync::atomic::AtomicU64>>,
}

impl ErrorTracker {
    pub fn new(mode: OnError) -> Self {
        let skipped = match mode {
            OnError::Fail => None,
            OnError::Skip => Some(Arc::new(std::sync::atomic::AtomicU64::new(0))),
        };
        Self { mode, skipped }
    }

    #[inline]
    pub fn mode(&self) -> OnError {
        self.mode
    }

    #[inline]
    pub fn is_skip(&self) -> bool {
        self.mode == OnError::Skip
    }

    #[inline]
    pub fn record_skipped(&self) {
        if let Some(counter) = &self.skipped {
            counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }

    #[inline]
    pub fn record_skipped_n(&self, n: u64) {
        if n > 0 {
            if let Some(counter) = &self.skipped {
                counter.fetch_add(n, std::sync::atomic::Ordering::Relaxed);
            }
        }
    }

    pub fn skipped_count(&self) -> u64 {
        self.skipped
            .as_ref()
            .map_or(0, |counter| counter.load(std::sync::atomic::Ordering::Relaxed))
    }
}

#[derive(Clone, Debug)]
pub struct ReaderBuilder {
    capacity: usize,
    file_format: String,
    required_fields: Option<Arc<JsonProjection>>,
    source_label: Option<String>,
    error_tracker: ErrorTracker,
}

pub trait RecordRead {
    fn read_record(&mut self) -> ReaderResult<Option<Record>>;
    /// Returns `true` only when the reader already holds a complete non-blank input line in its
    /// in-memory buffer, so the next `read_record` call cannot block on the underlying source.
    fn has_buffered_input(&self) -> bool {
        false
    }
}

pub(crate) struct MultiFileReader {
    paths: VecDeque<PathBuf>,
    current: Option<Reader<Box<dyn Read>>>,
    builder: ReaderBuilder,
}

impl RecordRead for MultiFileReader {
    fn has_buffered_input(&self) -> bool {
        self.current.as_ref().is_some_and(RecordRead::has_buffered_input)
    }

    fn read_record(&mut self) -> ReaderResult<Option<Record>> {
        loop {
            if self.current.is_none() {
                let Some(path) = self.paths.pop_front() else {
                    return Ok(None);
                };
                self.current = Some(self.builder.with_path(path)?);
            }
            if let Some(record) = self.current.as_mut().unwrap().read_record()? {
                return Ok(Some(record));
            }
            self.current = None;
        }
    }
}

impl ReaderBuilder {
    pub fn new(file_format: String) -> Self {
        ReaderBuilder {
            capacity: 64 * (1 << 10),
            file_format,
            required_fields: None,
            source_label: None,
            error_tracker: ErrorTracker::default(),
        }
    }

    pub(crate) fn with_error_tracker(mut self, error_tracker: ErrorTracker) -> Self {
        self.error_tracker = error_tracker;
        self
    }

    pub(crate) fn with_source_label(mut self, label: impl Into<String>) -> Self {
        self.source_label = Some(label.into());
        self
    }

    /// Materialize only these root fields for JSONL, validating all input values.
    /// An empty list retains no fields; the default builder retains every field.
    /// Other log formats keep their existing fixed-schema decoding.
    pub fn with_required_fields(mut self, fields: Vec<String>) -> Self {
        self.required_fields = Some(Arc::new(JsonProjection::from_roots(fields)));
        self
    }

    pub(crate) fn with_json_projection(mut self, fields: JsonProjection) -> Self {
        self.required_fields = Some(Arc::new(fields));
        self
    }

    pub(crate) fn with_path<P: AsRef<Path>>(&self, path: P) -> ReaderResult<Reader<Box<dyn Read>>> {
        let path = path.as_ref();
        Reader::new_with_source(
            self,
            open_path(path)?,
            self.file_format.clone(),
            Some(path.display().to_string()),
        )
    }

    pub(crate) fn with_paths(&self, paths: &[PathBuf]) -> MultiFileReader {
        MultiFileReader {
            paths: paths.iter().cloned().collect(),
            current: None,
            builder: self.clone(),
        }
    }

    pub fn with_reader<R: io::Read>(&self, rdr: R) -> ReaderResult<Reader<R>> {
        Reader::new_with_source(self, rdr, self.file_format.clone(), self.source_label.clone())
    }
}

// Keep the old conversion as a test oracle for the direct JSON decoder.
#[cfg(test)]
pub(crate) fn json_to_data_model(parsed: &JsonValue) -> Value {
    match parsed {
        JsonValue::Object(o) => {
            let t: LinkedHashMap<String, Value> =
                o.iter().map(|(k, v)| (k.to_string(), json_to_data_model(v))).collect();
            Value::Object(Box::new(t))
        }
        JsonValue::Array(a) => {
            let a: Vec<Value> = a.iter().map(json_to_data_model).collect();
            Value::Array(a)
        }
        JsonValue::Null => Value::Null,
        JsonValue::String(s) => Value::String(s.clone().into()),
        JsonValue::Bool(b) => Value::Boolean(*b),
        JsonValue::Number(n) => {
            if let Some(i) = n.as_i64() {
                Value::Int(i)
            } else {
                Value::Float(OrderedFloat::from(n.as_f64().unwrap_or_default()))
            }
        }
    }
}

#[derive(Debug)]
pub struct Reader<R> {
    rdr: io::BufReader<R>,
    format: LogFormat,
    buf: String,
    raw_buf: Vec<u8>,
    /// Cached field info to avoid per-record match dispatch
    field_names: Vec<String>,
    datatypes: Vec<DataType>,
    field_count: usize,
    /// When set for a fixed format, only fields with `mask[i] == true` are parsed and
    /// materialized, matching `BatchScanOperator`'s column pruning.
    required_field_mask: Option<Vec<bool>>,
    offsets_scratch: Vec<(usize, usize)>,
    regex_format: Option<RegexFormat>,
    json: json_reader::RecordDecoder,
    csv: Option<csv_batch_scan::CsvRowReader>,
    source_label: Option<String>,
    line_number: usize,
    bom_checked: bool,
    error_tracker: ErrorTracker,
}

impl<R: io::Read> Reader<R> {
    pub fn new(builder: &ReaderBuilder, rdr: R, file_format: String) -> ReaderResult<Reader<R>> {
        Self::new_with_source(builder, rdr, file_format, builder.source_label.clone())
    }

    fn new_with_source(
        builder: &ReaderBuilder,
        rdr: R,
        file_format: String,
        source_label: Option<String>,
    ) -> ReaderResult<Reader<R>> {
        let format = LogFormat::from_str(&file_format);
        let (field_names, datatypes, field_count, required_field_mask) = if !matches!(
            format,
            LogFormat::Jsonl | LogFormat::Csv | LogFormat::Tsv | LogFormat::Regex
        ) {
            let (field_names, datatypes, field_count) = format.field_info();
            let mask = builder.required_fields.as_ref().map(|proj| {
                field_names
                    .iter()
                    .map(|name| proj.fields().contains_key(name))
                    .collect::<Vec<bool>>()
            });
            (field_names.clone(), datatypes.clone(), field_count, mask)
        } else {
            (Vec::new(), Vec::new(), 0, None)
        };
        let regex_format = if let Some(path) = file_format.strip_prefix("regex:") {
            Some(RegexFormat::from_file(Path::new(path))?)
        } else if matches!(format, LogFormat::Regex) {
            Some(RegexFormat::builtin(&file_format)?)
        } else {
            None
        };
        let csv = delimited_separator(&file_format).map(|delim| {
            csv_batch_scan::CsvRowReader::new(delim, builder.required_fields.clone())
                .with_error_tracker(builder.error_tracker.clone())
        });
        Ok(Reader {
            rdr: io::BufReader::with_capacity(builder.capacity, rdr),
            format,
            buf: String::with_capacity(512),
            raw_buf: Vec::new(),
            field_names,
            datatypes,
            field_count,
            required_field_mask,
            offsets_scratch: Vec::with_capacity(field_count),
            regex_format,
            json: json_reader::RecordDecoder::new(builder.required_fields.as_deref()),
            csv,
            source_label,
            line_number: 0,
            bom_checked: false,
            error_tracker: builder.error_tracker.clone(),
        })
    }

    fn wrap_line_err(&self, err: ReaderError) -> ReaderError {
        err.with_context(self.source_label.as_deref(), Some(self.line_number))
    }

    fn wrap_read_err(&self, err: io::Error) -> ReaderError {
        let line = (err.kind() == io::ErrorKind::InvalidData).then_some(self.line_number + 1);
        ReaderError::Io(err).with_context(self.source_label.as_deref(), line)
    }

    /// Read the next UTF-8 line into `self.buf`. When `error_tracker.is_skip()` is active,
    /// invalid UTF-8 lines are skipped and counted while real I/O errors still propagate.
    fn next_utf8_line(&mut self) -> ReaderResult<bool> {
        if !self.error_tracker.is_skip() {
            self.buf.clear();
            let n = self.rdr.read_line(&mut self.buf).map_err(|e| self.wrap_read_err(e))?;
            if n == 0 {
                return Ok(false);
            }
            self.line_number += 1;
            return Ok(true);
        }
        loop {
            self.raw_buf.clear();
            let n = self
                .rdr
                .read_until(b'\n', &mut self.raw_buf)
                .map_err(|e| self.wrap_read_err(e))?;
            if n == 0 {
                return Ok(false);
            }
            self.line_number += 1;
            match std::str::from_utf8(&self.raw_buf) {
                Ok(s) => {
                    self.buf.clear();
                    self.buf.push_str(s);
                    return Ok(true);
                }
                Err(_) => {
                    self.error_tracker.record_skipped();
                }
            }
        }
    }
    fn parse_fixed_field(datatype: &DataType, s: &str) -> Result<Value, ReaderError> {
        match datatype {
            DataType::DateTime => parse_utc_timestamp(s).map(Value::DateTime).map_err(Into::into),
            DataType::AccessLogDateTime => {
                if s == "-" {
                    Ok(Value::Null)
                } else {
                    parse_s3_timestamp(s.as_bytes())
                        .map(Value::DateTime)
                        .ok_or(ReaderError::InvalidDateTime)
                }
            }
            DataType::EpochDateTime => {
                if s == "-" {
                    Ok(Value::Null)
                } else {
                    parse_epoch_timestamp(s.as_bytes())
                        .map(Value::DateTime)
                        .ok_or(ReaderError::InvalidDateTime)
                }
            }
            DataType::String => {
                let stripped = field_parser::strip_quotes(s.as_bytes());
                // `s` is valid UTF-8 and `strip_quotes` removes only 1-byte ASCII quotes/brackets.
                let unquoted = std::str::from_utf8(stripped).expect("ASCII delimiter strip preserves UTF-8");
                Ok(Value::String(unquoted.into()))
            }
            DataType::Integral => s.parse::<i64>().map(Value::Int).map_err(Into::into),
            DataType::NullableIntegral => {
                if s == "-" {
                    Ok(Value::Null)
                } else {
                    s.parse::<i64>().map(Value::Int).map_err(Into::into)
                }
            }
            DataType::Float => s.parse::<f64>().map_err(ReaderError::from).and_then(|f| {
                if f.is_finite() {
                    Ok(Value::Float(OrderedFloat::from(f)))
                } else {
                    Err(ReaderError::NumericOutOfRange)
                }
            }),
            DataType::Host => {
                if s == "-" {
                    Ok(Value::Null)
                } else {
                    common::types::parse_host(s)
                        .map(|host| Value::Host(Box::new(host)))
                        .map_err(Into::into)
                }
            }
            DataType::HttpRequest => common::types::parse_nullable_http_request(s)
                .map(|req| req.map_or(Value::Null, |request| Value::HttpRequest(Box::new(request))))
                .map_err(Into::into),
        }
    }

    fn fixed_line_parses_ok(&self, trimmed: &str) -> bool {
        if self
            .required_field_mask
            .as_ref()
            .is_some_and(|mask| mask.iter().all(|&need| !need))
        {
            return true;
        }
        let mut offsets = Vec::with_capacity(self.field_count);
        batch_tokenizer::tokenize_line_into(trimmed.as_bytes(), &mut offsets);
        for i in 0..self.field_count {
            if self.required_field_mask.as_ref().is_some_and(|mask| !mask[i]) {
                continue;
            }
            let Some(&(start, end)) = offsets.get(i) else {
                continue;
            };
            if Self::parse_fixed_field(&self.datatypes[i], &trimmed[start..end]).is_err() {
                return false;
            }
        }
        true
    }
}

impl<R: io::Read> RecordRead for Reader<R> {
    fn has_buffered_input(&self) -> bool {
        let buf = self.rdr.buffer();
        if let Some(csv) = self.csv.as_ref() {
            return csv.has_buffered_input(buf);
        }
        if !self.error_tracker.is_skip() {
            return buf
                .iter()
                .position(|b| !matches!(b, b' ' | b'\t' | b'\r' | b'\n'))
                .is_some_and(|first| memchr::memchr(b'\n', &buf[first..]).is_some());
        }
        if matches!(self.format, LogFormat::Jsonl) && !self.bom_checked && self.line_number == 0 {
            return false;
        }
        let mut pos = 0usize;
        while let Some(rel) = memchr::memchr(b'\n', &buf[pos..]) {
            let end = pos + rel + 1;
            let line = &buf[pos..end];
            pos = end;
            let Ok(text) = std::str::from_utf8(line) else {
                continue;
            };
            match self.format {
                LogFormat::Regex => {
                    if self.regex_format.as_ref().is_some_and(|f| f.parse_line(text).is_ok()) {
                        return true;
                    }
                }
                LogFormat::Jsonl => {
                    if text.bytes().all(|b| matches!(b, b' ' | b'\t' | b'\r' | b'\n')) {
                        continue;
                    }
                    if json_reader::is_valid_record_line(text) {
                        return true;
                    }
                }
                _ => {
                    let trimmed = text.trim_end();
                    if trimmed.is_empty() {
                        continue;
                    }
                    if self.fixed_line_parses_ok(trimmed) {
                        return true;
                    }
                }
            }
        }
        false
    }

    fn read_record(&mut self) -> ReaderResult<Option<Record>> {
        if let Some(csv) = self.csv.as_mut() {
            return csv.read_record_with_source(&mut self.rdr, self.source_label.as_deref());
        }
        if matches!(self.format, LogFormat::Regex) {
            loop {
                if !self.next_utf8_line()? {
                    return Ok(None);
                }
                match self.regex_format.as_ref().unwrap().parse_line(&self.buf) {
                    Ok(variables) => return Ok(Some(Record::new_with_variables(variables))),
                    Err(_) if self.error_tracker.is_skip() => {
                        self.error_tracker.record_skipped();
                    }
                    Err(e) => return Err(self.wrap_line_err(e.into())),
                }
            }
        }
        if matches!(self.format, LogFormat::Jsonl) {
            loop {
                if !self.next_utf8_line()? {
                    return Ok(None);
                }
                if !self.bom_checked {
                    self.bom_checked = true;
                    if self.line_number == 1 && self.buf.starts_with('\u{FEFF}') {
                        self.buf.drain(..'\u{FEFF}'.len_utf8());
                    }
                }
                if self.buf.bytes().all(|b| matches!(b, b' ' | b'\t' | b'\r' | b'\n')) {
                    continue;
                }
                match self.json.decode(&self.buf) {
                    Ok(variables) => return Ok(Some(Record::new_with_variables(variables))),
                    Err(_) if self.error_tracker.is_skip() => {
                        self.error_tracker.record_skipped();
                    }
                    Err(e) => {
                        let error = match json_reader::line_error(&self.buf) {
                            json_reader::INVALID_JSON => ReaderError::ParseJson(e),
                            detail => ReaderError::JsonRecord(detail),
                        };
                        return Err(self.wrap_line_err(error));
                    }
                }
            }
        }

        // Fixed formats (`elb`, `alb`, `s3`, `squid`): skip blank lines and share the exact
        // batch tokenizer and string quote-stripping rules.
        'next_fixed_line: loop {
            if !self.next_utf8_line()? {
                return Ok(None);
            }
            let trimmed = self.buf.trim_end();
            if trimmed.is_empty() {
                continue;
            }

            if self
                .required_field_mask
                .as_ref()
                .is_some_and(|mask| mask.iter().all(|&need| !need))
            {
                return Ok(Some(Record::new_with_variables(common::types::Variables::new())));
            }

            batch_tokenizer::tokenize_line_into(trimmed.as_bytes(), &mut self.offsets_scratch);
            let field_names = &self.field_names;
            let datatypes = &self.datatypes;
            let field_count = self.field_count;
            let skip = self.error_tracker.is_skip();
            let mut record_vars = common::types::Variables::with_capacity(field_count);

            for i in 0..field_count {
                if self.required_field_mask.as_ref().is_some_and(|mask| !mask[i]) {
                    continue;
                }
                let Some(&(start, end)) = self.offsets_scratch.get(i) else {
                    record_vars.insert(field_names[i].clone(), Value::Null);
                    continue;
                };
                let s = &trimmed[start..end];
                let parsed = Self::parse_fixed_field(&datatypes[i], s);
                match parsed {
                    Ok(v) => {
                        record_vars.insert(field_names[i].clone(), v);
                    }
                    Err(_) if skip => {
                        self.error_tracker.record_skipped();
                        continue 'next_fixed_line;
                    }
                    Err(e) => return Err(self.wrap_line_err(e)),
                }
            }

            return Ok(Some(Record::new_with_variables(record_vars)));
        }
    }
}
