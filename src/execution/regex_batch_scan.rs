//! The batch scan of the regex formats: `clf`, `combined` and `--format-file` definitions.
//!
//! A line is matched once and columns are built only for the captures the query reads.
//! Everything a query can observe is the row reader's (`Reader::read_record` with
//! `RegexFormat::parse_line`), which converts every capture of every line:
//!
//! * a line is what `read_line` frames — up to and including its newline, valid UTF-8 as a
//!   whole — and is trimmed of trailing whitespace before it is matched;
//! * a capture whose group took no part in the match is NULL, and so is `-` in a typed
//!   capture; a string capture keeps `-`;
//! * a line the pattern does not match, a typed capture that does not convert — whether or
//!   not the query reads it — and a line that cannot be read each end the scan with
//!   `Reader Error` at that row, after the rows before it.
//!
//! Only the conversions' results are skipped for captures nobody reads: an unread typed
//! capture is still checked, so a query fails on the same line whichever columns it names.

use crate::common::types::{Value, Variables};
use crate::execution::batch::{
    BATCH_SIZE, BatchSchema, BatchStream, ColumnBatch, ColumnType, DeferredError, TypedColumn,
};
use crate::execution::datasource::{ErrorTracker, InputOrigin};
use crate::execution::field_analysis::JsonProjection;
use crate::execution::regex_format::{
    ACCESS_LOG_TIME_FORMAT, CaptureType, LineMatcher, RegexFormat, RegexFormatError, is_access_log_time,
    parse_access_log_time, parse_regex_datetime,
};
use crate::execution::types::{
    CreateStreamError, CreateStreamResult, Expression, Formula, Relation, StreamError, StreamResult,
};
use crate::simd::bitmap::Bitmap;
use crate::simd::padded_vec::PaddedVec;
use crate::simd::selection::SelectionVector;
use crate::syntax::ast::{PathExpr, PathSegment};
use std::io::BufRead;
use std::sync::Arc;

/// The fields of `format` a scan builds columns for, in the pattern's order — the order of a
/// record's fields, which `SELECT *` above a filter shows. `names` are the root names a query
/// reads, `None` when it reads whole records. A name the pattern does not capture has no
/// column: it is MISSING in every record.
pub(crate) fn projected_fields(format: &RegexFormat, names: Option<&[String]>) -> Vec<usize> {
    match names {
        None => (0..format.field_count()).collect(),
        Some(names) => {
            let mut fields: Vec<usize> = names.iter().filter_map(|name| format.field_index(name)).collect();
            fields.sort_unstable();
            fields.dedup();
            fields
        }
    }
}

/// The schema of a scan of `fields`.
pub(crate) fn scan_schema(format: &RegexFormat, fields: &[usize]) -> BatchSchema {
    BatchSchema {
        names: fields
            .iter()
            .map(|&field| format.field_name(field).to_string())
            .collect(),
        types: fields
            .iter()
            .map(|&field| match format.field_type(field) {
                CaptureType::String => ColumnType::Utf8,
                CaptureType::Integer => ColumnType::Int64,
                CaptureType::Float => ColumnType::Float64,
                // A timestamp keeps its UTC offset, which the typed DateTime column drops.
                CaptureType::DateTime(..) => ColumnType::Mixed,
            })
            .collect(),
    }
}

/// A single pure comparison pushed into [`RegexBatchScanOperator`] so rejected lines avoid
/// copying projected string captures or constructing `DateTime` values while still validating
/// every line's regex match and typed captures identically to the row reader.
#[derive(Clone, Copy)]
enum StrPatternKind {
    Exact,
    Prefix,
    Suffix,
    Contains,
}

#[derive(Clone)]
enum RegexClause {
    IntCmp {
        field: usize,
        op: Relation,
        rhs: i64,
    },
    FloatCmp {
        field: usize,
        op: Relation,
        rhs: f64,
    },
    DateTimeCmp {
        field: usize,
        op: Relation,
        rhs: chrono::DateTime<chrono::FixedOffset>,
    },
    StrCmp {
        field: usize,
        op: Relation,
        rhs: Vec<u8>,
    },
    StrPattern {
        field: usize,
        kind: StrPatternKind,
        needle: Vec<u8>,
        case_insensitive: bool,
        negated: bool,
    },
    IntIn {
        field: usize,
        values: Vec<i64>,
        negated: bool,
    },
    StrIn {
        field: usize,
        values: Vec<Vec<u8>>,
        negated: bool,
    },
    IsNull {
        field: usize,
        negated: bool,
    },
}

/// Prefix of pure leading `AND`-conjuncts pushed into [`RegexBatchScanOperator`].
#[derive(Clone)]
pub(crate) struct RegexPrefilter {
    clauses: Vec<RegexClause>,
    /// True iff every conjunct of the `WHERE` formula was translated into `clauses`, allowing
    /// both `FALSE` and `UNKNOWN` rows to be dropped and the downstream `BatchFilterOperator`
    /// to be omitted. When false, only strictly `FALSE` rows are dropped so `UNKNOWN AND error`
    /// still reaches downstream evaluation.
    covers_all: bool,
}

impl RegexPrefilter {
    /// Extract a pure leading conjunct prefix from `formula` against `format`.
    pub(crate) fn compile(
        format: &RegexFormat,
        formula: &Formula,
        variables: &Variables,
        single_alias: Option<&(String, bool)>,
    ) -> Option<Self> {
        let mut conjuncts = Vec::new();
        flatten_and(formula, &mut conjuncts);
        let mut clauses = Vec::new();
        let mut covers_all = true;
        for conjunct in conjuncts {
            if let Some(clause) = compile_clause(format, conjunct, variables, single_alias) {
                clauses.push(clause);
            } else {
                covers_all = false;
                break;
            }
        }
        if clauses.is_empty() {
            return None;
        }
        Some(Self { clauses, covers_all })
    }

    pub(crate) fn covers_all(&self) -> bool {
        self.covers_all
    }

    /// Returns `true` if the row must be retained (either `TRUE`, or `UNKNOWN` when
    /// `!self.covers_all`), and `false` if the row can be safely skipped without copying strings.
    #[inline]
    fn keep(
        &self,
        format: &RegexFormat,
        matcher: &LineMatcher,
        text: &[u8],
        parsed_ints: &[Option<i64>],
        parsed_floats: &[Option<f64>],
        parsed_datetimes: &[Option<chrono::DateTime<chrono::FixedOffset>>],
    ) -> bool {
        for clause in &self.clauses {
            let outcome: Option<bool> = match clause {
                RegexClause::IntCmp { field, op, rhs } => parsed_ints[*field].map(|lhs| eval_rel_ord(op, lhs.cmp(rhs))),
                RegexClause::FloatCmp { field, op, rhs } => {
                    parsed_floats[*field].and_then(|lhs| lhs.partial_cmp(rhs).map(|o| eval_rel_ord(op, o)))
                }
                RegexClause::DateTimeCmp { field, op, rhs } => {
                    parsed_datetimes[*field].map(|lhs| eval_rel_ord(op, lhs.cmp(rhs)))
                }
                RegexClause::StrCmp { field, op, rhs } => matcher
                    .span(format, *field)
                    .map(|(s, e)| eval_rel_ord(op, text[s..e].cmp(rhs.as_slice()))),
                RegexClause::StrPattern {
                    field,
                    kind,
                    needle,
                    case_insensitive,
                    negated,
                } => matcher.span(format, *field).map(|(s, e)| {
                    let hay = &text[s..e];
                    let matched = match_str_pattern(hay, needle, *kind, *case_insensitive);
                    if *negated { !matched } else { matched }
                }),
                RegexClause::IntIn { field, values, negated } => parsed_ints[*field].map(|lhs| {
                    let found = values.contains(&lhs);
                    if *negated { !found } else { found }
                }),
                RegexClause::StrIn { field, values, negated } => matcher.span(format, *field).map(|(s, e)| {
                    let hay = &text[s..e];
                    let found = values.iter().any(|v| v.as_slice() == hay);
                    if *negated { !found } else { found }
                }),
                RegexClause::IsNull { field, negated } => {
                    let is_null = match format.field_type(*field) {
                        CaptureType::Integer => parsed_ints[*field].is_none(),
                        CaptureType::Float => parsed_floats[*field].is_none(),
                        CaptureType::DateTime(..) => parsed_datetimes[*field].is_none(),
                        CaptureType::String => matcher.span(format, *field).is_none(),
                    };
                    Some(if *negated { !is_null } else { is_null })
                }
            };
            match outcome {
                Some(true) => {}
                Some(false) => return false,
                None => {
                    if self.covers_all {
                        return false;
                    }
                }
            }
        }
        true
    }
}

#[inline]
fn match_str_pattern(hay: &[u8], needle: &[u8], kind: StrPatternKind, case_insensitive: bool) -> bool {
    if !case_insensitive {
        return match kind {
            StrPatternKind::Exact => hay == needle,
            StrPatternKind::Prefix => hay.starts_with(needle),
            StrPatternKind::Suffix => hay.ends_with(needle),
            StrPatternKind::Contains => memchr::memmem::find(hay, needle).is_some(),
        };
    }
    if hay.is_ascii() {
        return match kind {
            StrPatternKind::Exact => hay.eq_ignore_ascii_case(needle),
            StrPatternKind::Prefix => hay.len() >= needle.len() && hay[..needle.len()].eq_ignore_ascii_case(needle),
            StrPatternKind::Suffix => {
                hay.len() >= needle.len() && hay[hay.len() - needle.len()..].eq_ignore_ascii_case(needle)
            }
            StrPatternKind::Contains => {
                needle.is_empty() || hay.windows(needle.len()).any(|w| w.eq_ignore_ascii_case(needle))
            }
        };
    }
    // Non-ASCII slow path: preserve exact Unicode `to_lowercase()` semantics.
    let hay_lower = std::str::from_utf8(hay).map(str::to_lowercase).unwrap_or_default();
    let needle_lower = std::str::from_utf8(needle).unwrap_or("");
    match kind {
        StrPatternKind::Exact => hay_lower == needle_lower,
        StrPatternKind::Prefix => hay_lower.starts_with(needle_lower),
        StrPatternKind::Suffix => hay_lower.ends_with(needle_lower),
        StrPatternKind::Contains => hay_lower.contains(needle_lower),
    }
}

#[inline]
fn eval_rel_ord(op: &Relation, ord: std::cmp::Ordering) -> bool {
    match op {
        Relation::Equal => ord.is_eq(),
        Relation::NotEqual => ord.is_ne(),
        Relation::LessThan => ord.is_lt(),
        Relation::LessEqual => ord.is_le(),
        Relation::MoreThan => ord.is_gt(),
        Relation::GreaterEqual => ord.is_ge(),
    }
}

#[inline]
fn flip_relation(op: &Relation) -> Relation {
    match op {
        Relation::Equal => Relation::Equal,
        Relation::NotEqual => Relation::NotEqual,
        Relation::LessThan => Relation::MoreThan,
        Relation::MoreThan => Relation::LessThan,
        Relation::LessEqual => Relation::GreaterEqual,
        Relation::GreaterEqual => Relation::LessEqual,
    }
}

fn flatten_and<'a>(formula: &'a Formula, out: &mut Vec<&'a Formula>) {
    match formula {
        Formula::And(l, r) => {
            flatten_and(l, out);
            flatten_and(r, out);
        }
        other => out.push(other),
    }
}

fn resolve_regex_field(
    format: &RegexFormat,
    path: &PathExpr,
    variables: &Variables,
    single_alias: Option<&(String, bool)>,
) -> Option<usize> {
    match path.path_segments.as_slice() {
        [PathSegment::AttrName(name)] => {
            if variables.contains_key(name) {
                return None;
            }
            if let Some((_, preserve_bare)) = single_alias {
                if !preserve_bare {
                    return None;
                }
            }
            format.field_index(name)
        }
        [PathSegment::AttrName(prefix), PathSegment::AttrName(name)] => {
            let (alias, _) = single_alias?;
            if prefix != alias {
                return None;
            }
            format.field_index(name)
        }
        _ => None,
    }
}

fn compile_clause(
    format: &RegexFormat,
    formula: &Formula,
    variables: &Variables,
    single_alias: Option<&(String, bool)>,
) -> Option<RegexClause> {
    match formula {
        Formula::Predicate(op, lhs, rhs, _) => {
            let (field, effective_op, constant) = match (lhs.as_ref(), rhs.as_ref()) {
                (Expression::Variable(path), Expression::Constant(val)) => (
                    resolve_regex_field(format, path, variables, single_alias)?,
                    op.clone(),
                    val,
                ),
                (Expression::Constant(val), Expression::Variable(path)) => (
                    resolve_regex_field(format, path, variables, single_alias)?,
                    flip_relation(op),
                    val,
                ),
                _ => return None,
            };
            match (format.field_type(field), constant) {
                (CaptureType::Integer, Value::Int(rhs)) => Some(RegexClause::IntCmp {
                    field,
                    op: effective_op,
                    rhs: *rhs,
                }),
                (CaptureType::Float, Value::Float(rhs)) if !rhs.into_inner().is_nan() => Some(RegexClause::FloatCmp {
                    field,
                    op: effective_op,
                    rhs: rhs.into_inner(),
                }),
                (CaptureType::DateTime(..), Value::DateTime(rhs)) => Some(RegexClause::DateTimeCmp {
                    field,
                    op: effective_op,
                    rhs: *rhs,
                }),
                (CaptureType::String, Value::String(rhs)) => Some(RegexClause::StrCmp {
                    field,
                    op: effective_op,
                    rhs: rhs.as_bytes().to_vec(),
                }),
                _ => None,
            }
        }
        Formula::Like(lhs, rhs, _)
        | Formula::NotLike(lhs, rhs, _)
        | Formula::ILike(lhs, rhs, _)
        | Formula::NotILike(lhs, rhs, _) => {
            let negated = matches!(formula, Formula::NotLike(..) | Formula::NotILike(..));
            let case_insensitive = matches!(formula, Formula::ILike(..) | Formula::NotILike(..));
            let (Expression::Variable(path), Expression::Constant(Value::String(pattern))) =
                (lhs.as_ref(), rhs.as_ref())
            else {
                return None;
            };
            let field = resolve_regex_field(format, path, variables, single_alias)?;
            if !matches!(format.field_type(field), CaptureType::String) {
                return None;
            }
            // Only ASCII needles for ILIKE so fast ASCII folding matches Unicode lowercase.
            if case_insensitive && !pattern.is_ascii() {
                return None;
            }
            let leading = pattern.starts_with('%');
            let trailing = pattern.ends_with('%');
            let (kind, inner) = match (leading, trailing) {
                (true, true) => {
                    let inner = pattern.strip_prefix('%')?.strip_suffix('%')?;
                    if inner.is_empty() {
                        return None;
                    }
                    (StrPatternKind::Contains, inner)
                }
                (false, true) => (StrPatternKind::Prefix, pattern.strip_suffix('%')?),
                (true, false) => (StrPatternKind::Suffix, pattern.strip_prefix('%')?),
                (false, false) => (StrPatternKind::Exact, pattern.as_str()),
            };
            if inner.contains('%') || inner.contains('_') {
                return None;
            }
            let needle = if case_insensitive {
                inner.to_ascii_lowercase().into_bytes()
            } else {
                inner.as_bytes().to_vec()
            };
            Some(RegexClause::StrPattern {
                field,
                kind,
                needle,
                case_insensitive,
                negated,
            })
        }
        Formula::In(lhs, items) | Formula::NotIn(lhs, items) => {
            let negated = matches!(formula, Formula::NotIn(..));
            let Expression::Variable(path) = lhs.as_ref() else {
                return None;
            };
            let field = resolve_regex_field(format, path, variables, single_alias)?;
            if items.is_empty() {
                return None;
            }
            match format.field_type(field) {
                CaptureType::Integer => {
                    let mut values = Vec::with_capacity(items.len());
                    for item in items {
                        let Expression::Constant(Value::Int(n)) = item else {
                            return None;
                        };
                        values.push(*n);
                    }
                    Some(RegexClause::IntIn { field, values, negated })
                }
                CaptureType::String => {
                    let mut values = Vec::with_capacity(items.len());
                    for item in items {
                        let Expression::Constant(Value::String(s)) = item else {
                            return None;
                        };
                        values.push(s.as_bytes().to_vec());
                    }
                    Some(RegexClause::StrIn { field, values, negated })
                }
                _ => None,
            }
        }
        Formula::IsNull(expr) | Formula::IsNotNull(expr) => {
            let negated = matches!(formula, Formula::IsNotNull(..));
            let Expression::Variable(path) = expr.as_ref() else {
                return None;
            };
            let field = resolve_regex_field(format, path, variables, single_alias)?;
            Some(RegexClause::IsNull { field, negated })
        }
        _ => None,
    }
}

/// What a plan needs to scan the files of one table: the compiled format, shared by every
/// worker and shard, the fields the query reads, and an optional pushed-down prefilter.
#[derive(Clone)]
pub(crate) struct RegexScan {
    format: Arc<RegexFormat>,
    fields: Vec<usize>,
    prefilter: Option<Arc<RegexPrefilter>>,
    error_tracker: ErrorTracker,
}

impl RegexScan {
    /// The scan of a table of `file_format` (`datasource::is_regex_format`) for a query that
    /// reads the root names `names`, or whole records when `None`. Fails where the row reader
    /// fails to open such a table: on a definition file it cannot use.
    pub(crate) fn new(file_format: &str, names: Option<&[String]>) -> Result<Self, RegexFormatError> {
        let format = RegexFormat::shared(file_format)?;
        let fields = projected_fields(&format, names);
        Ok(Self {
            format,
            fields,
            prefilter: None,
            error_tracker: ErrorTracker::default(),
        })
    }

    pub(crate) fn with_error_tracker(mut self, error_tracker: ErrorTracker) -> Self {
        self.error_tracker = error_tracker;
        self
    }

    /// Try to push leading pure conjuncts of `formula` into this scan. Returns `(scan, covers_all)`.
    pub(crate) fn with_pushed_filter(
        mut self,
        formula: &Formula,
        variables: &Variables,
        single_alias: Option<&(String, bool)>,
    ) -> (Self, bool) {
        if let Some(prefilter) = RegexPrefilter::compile(&self.format, formula, variables, single_alias) {
            let covers_all = prefilter.covers_all();
            self.prefilter = Some(Arc::new(prefilter));
            (self, covers_all)
        } else {
            (self, false)
        }
    }

    /// The scan of one source of a plan. `projection` is what the query reads of this source,
    /// `None` when it reads whole records — every capture, as `SELECT *` above a filter does.
    /// An aliased source is scanned only with a projection of its own (`None`: no batch scan).
    /// A definition file that cannot be used is the row reader's `Reader Error`.
    pub(crate) fn for_source(
        file_format: &str,
        aliased: bool,
        projection: Option<&JsonProjection>,
    ) -> Option<CreateStreamResult<Self>> {
        if aliased && projection.is_none() {
            return None;
        }
        let names = projection.map(JsonProjection::names);
        Some(Self::new(file_format, names).map_err(|err| CreateStreamError::Reader(err.to_string())))
    }

    pub(crate) fn schema(&self) -> BatchSchema {
        scan_schema(&self.format, &self.fields)
    }

    /// The scan of the lines of `reader`.
    pub(crate) fn open(&self, reader: Box<dyn BufRead>) -> RegexBatchScanOperator {
        RegexBatchScanOperator::new_with_prefilter(
            reader,
            self.format.clone(),
            self.fields.clone(),
            self.prefilter.clone(),
        )
        .with_error_tracker(self.error_tracker.clone())
    }
}

/// How a capture becomes a value: the arms of `RegexFormat::parse_line`.
enum Conversion {
    Text,
    Integer,
    Float,
    /// [`ACCESS_LOG_TIME_FORMAT`], which has a path around `chrono`'s format interpreter.
    AccessLogTime,
    DateTime(String, bool),
}

/// A capture the scan looks at: one the query reads, or a typed one it must still check.
struct FieldPlan {
    field: usize,
    conversion: Conversion,
    column: Option<usize>,
}

enum ColumnData {
    Utf8 { data: Vec<u8>, offsets: Vec<u32> },
    Int64(Vec<i64>),
    Float64(Vec<f64>),
    DateTime(Vec<Value>),
}

struct ColumnBuilder {
    data: ColumnData,
    /// Rows that are NULL.
    nulls: Vec<u32>,
}

impl ColumnBuilder {
    fn new(kind: &CaptureType) -> Self {
        let data = match kind {
            CaptureType::String => ColumnData::Utf8 {
                data: Vec::with_capacity(BATCH_SIZE * 16),
                offsets: {
                    let mut offsets = Vec::with_capacity(BATCH_SIZE + 1);
                    offsets.push(0);
                    offsets
                },
            },
            CaptureType::Integer => ColumnData::Int64(Vec::with_capacity(BATCH_SIZE)),
            CaptureType::Float => ColumnData::Float64(Vec::with_capacity(BATCH_SIZE)),
            CaptureType::DateTime(..) => ColumnData::DateTime(Vec::with_capacity(BATCH_SIZE)),
        };
        Self {
            data,
            nulls: Vec::new(),
        }
    }

    #[inline]
    fn rows(&self) -> usize {
        match &self.data {
            ColumnData::Utf8 { offsets, .. } => offsets.len() - 1,
            ColumnData::Int64(data) => data.len(),
            ColumnData::Float64(data) => data.len(),
            ColumnData::DateTime(data) => data.len(),
        }
    }

    #[inline]
    fn push_null(&mut self) {
        self.nulls
            .push(u32::try_from(self.rows()).expect("column row count exceeds u32::MAX"));
        match &mut self.data {
            ColumnData::Utf8 { data, offsets } => {
                offsets.push(u32::try_from(data.len()).expect("column string buffer exceeds 4 GiB"))
            }
            ColumnData::Int64(data) => data.push(0),
            ColumnData::Float64(data) => data.push(0.0),
            ColumnData::DateTime(data) => data.push(Value::Null),
        }
    }

    #[inline]
    fn push_text(&mut self, value: &[u8]) {
        let ColumnData::Utf8 { data, offsets } = &mut self.data else {
            unreachable!("a string capture has a string column");
        };
        data.extend_from_slice(value);
        offsets.push(u32::try_from(data.len()).expect("column string buffer exceeds 4 GiB"));
    }

    #[inline]
    fn push_int(&mut self, value: i64) {
        let ColumnData::Int64(data) = &mut self.data else {
            unreachable!("an integer capture has an integer column");
        };
        data.push(value);
    }

    #[inline]
    fn push_float(&mut self, value: f64) {
        let ColumnData::Float64(data) = &mut self.data else {
            unreachable!("a float capture has a float column");
        };
        data.push(value);
    }

    #[inline]
    fn push_datetime(&mut self, value: chrono::DateTime<chrono::FixedOffset>) {
        let ColumnData::DateTime(data) = &mut self.data else {
            unreachable!("a datetime capture has a datetime column");
        };
        data.push(Value::DateTime(value));
    }

    /// Drop the rows from `len` on: the writes of a line that failed after them.
    fn truncate(&mut self, len: usize) {
        while self.nulls.last().is_some_and(|&row| row as usize >= len) {
            self.nulls.pop();
        }
        match &mut self.data {
            ColumnData::Utf8 { data, offsets } => {
                offsets.truncate(len + 1);
                data.truncate(offsets[len] as usize);
            }
            ColumnData::Int64(data) => data.truncate(len),
            ColumnData::Float64(data) => data.truncate(len),
            ColumnData::DateTime(data) => data.truncate(len),
        }
    }

    fn finish(self, len: usize, allow_dict: bool) -> (TypedColumn, bool) {
        debug_assert_eq!(self.rows(), len);
        let mut null = Bitmap::all_set(len);
        for row in self.nulls {
            null.unset(row as usize);
        }
        let missing = Bitmap::all_set(len);
        match self.data {
            ColumnData::Utf8 { data, offsets } => {
                let col = TypedColumn::Utf8 {
                    data: PaddedVec::from_vec(data),
                    offsets: PaddedVec::from_vec(offsets),
                    null,
                    missing,
                };
                if allow_dict {
                    let encoded = crate::execution::field_parser::try_dict_encode(col);
                    let keep_dict = matches!(encoded, TypedColumn::DictUtf8 { .. }) || len < 256;
                    (encoded, keep_dict)
                } else {
                    (col, false)
                }
            }
            ColumnData::Int64(data) => (
                TypedColumn::Int64 {
                    data: PaddedVec::from_vec(data),
                    null,
                    missing,
                },
                false,
            ),
            ColumnData::Float64(data) => (
                TypedColumn::Float64 {
                    data: PaddedVec::from_vec(data),
                    null,
                    missing,
                },
                false,
            ),
            ColumnData::DateTime(data) => (TypedColumn::Mixed { data, null, missing }, false),
        }
    }
}

/// A capture as the text the row reader converts. A matched line is UTF-8 and its captures
/// end at characters, so this is always text.
#[inline]
fn capture_text(value: &[u8]) -> Option<&str> {
    std::str::from_utf8(value).ok()
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum LineOutcome {
    Keep,
    Skip,
    Error,
}

/// Matches lines and appends their rows to the batch being built.
struct LineDecoder {
    format: Arc<RegexFormat>,
    matcher: LineMatcher,
    plans: Vec<FieldPlan>,
    /// Typed plans validated on every line before evaluating `prefilter`.
    typed_plans: Vec<FieldPlan>,
    /// Projected string plans copied only for lines passing `prefilter`.
    text_plans: Vec<FieldPlan>,
    prefilter: Option<Arc<RegexPrefilter>>,
    parsed_ints: Vec<Option<i64>>,
    parsed_floats: Vec<Option<f64>>,
    parsed_datetimes: Vec<Option<chrono::DateTime<chrono::FixedOffset>>>,
    /// The projected fields, one per column.
    fields: Vec<usize>,
    dict_enabled: Vec<bool>,
    columns: Vec<ColumnBuilder>,
    len: usize,
}

impl LineDecoder {
    fn new(format: Arc<RegexFormat>, fields: Vec<usize>, prefilter: Option<Arc<RegexPrefilter>>) -> Self {
        let make_plan = |field: usize| {
            let column = fields.iter().position(|&projected| projected == field);
            let conversion = match format.field_type(field) {
                CaptureType::String => Conversion::Text,
                CaptureType::Integer => Conversion::Integer,
                CaptureType::Float => Conversion::Float,
                CaptureType::DateTime(pattern, _) if pattern == ACCESS_LOG_TIME_FORMAT => Conversion::AccessLogTime,
                CaptureType::DateTime(pattern, has_tz) => Conversion::DateTime(pattern.clone(), *has_tz),
            };
            (column.is_some() || !matches!(conversion, Conversion::Text)).then_some(FieldPlan {
                field,
                conversion,
                column,
            })
        };
        let plans: Vec<FieldPlan> = (0..format.field_count()).filter_map(make_plan).collect();
        let mut typed_plans = Vec::new();
        let mut text_plans = Vec::new();
        if prefilter.is_some() {
            for field in 0..format.field_count() {
                if let Some(plan) = make_plan(field) {
                    if matches!(plan.conversion, Conversion::Text) {
                        text_plans.push(plan);
                    } else {
                        typed_plans.push(plan);
                    }
                }
            }
        }
        let field_count = format.field_count();
        let mut decoder = Self {
            matcher: format.matcher(),
            format,
            plans,
            typed_plans,
            text_plans,
            prefilter,
            parsed_ints: vec![None; field_count],
            parsed_floats: vec![None; field_count],
            parsed_datetimes: vec![None; field_count],
            dict_enabled: vec![true; fields.len()],
            fields,
            columns: Vec::new(),
            len: 0,
        };
        decoder.start_batch();
        decoder
    }

    fn start_batch(&mut self) {
        self.columns = self
            .fields
            .iter()
            .map(|&field| ColumnBuilder::new(self.format.field_type(field)))
            .collect();
        self.len = 0;
    }

    /// Append the row of `line`, one line as `read_line` frames it. `false` when the row
    /// reader fails on the line; the batch then holds the rows before it.
    #[inline]
    fn push_line(&mut self, line: &[u8]) -> bool {
        match self.decode(line) {
            LineOutcome::Keep => {
                self.len += 1;
                true
            }
            LineOutcome::Skip => true,
            LineOutcome::Error => {
                for column in &mut self.columns {
                    column.truncate(self.len);
                }
                false
            }
        }
    }

    #[inline]
    fn decode(&mut self, line: &[u8]) -> LineOutcome {
        if self.prefilter.is_some() {
            return self.decode_prefiltered(line);
        }
        let Some(text) = self.matcher.matches(&self.format, line, !self.plans.is_empty()) else {
            return LineOutcome::Error;
        };
        for plan in &self.plans {
            let value = self
                .matcher
                .span(&self.format, plan.field)
                .map(|(start, end)| &text[start..end]);
            let column = plan.column.map(|column| &mut self.columns[column]);
            let Some(value) = value else {
                if let Some(column) = column {
                    column.push_null();
                }
                continue;
            };
            if let Conversion::Text = plan.conversion {
                column.expect("an unread string capture has no plan").push_text(value);
                continue;
            }
            if value == b"-" {
                if let Some(column) = column {
                    column.push_null();
                }
                continue;
            }
            match &plan.conversion {
                Conversion::Text => unreachable!("handled above"),
                Conversion::Integer => {
                    let Some(parsed) = capture_text(value).and_then(|value| value.parse::<i64>().ok()) else {
                        return LineOutcome::Error;
                    };
                    if let Some(column) = column {
                        column.push_int(parsed);
                    }
                }
                Conversion::Float => {
                    let Some(parsed) = capture_text(value)
                        .and_then(|value| value.parse::<f64>().ok())
                        .filter(|parsed| parsed.is_finite())
                    else {
                        return LineOutcome::Error;
                    };
                    if let Some(column) = column {
                        column.push_float(parsed);
                    }
                }
                Conversion::AccessLogTime => match column {
                    Some(column) => {
                        let Some(parsed) = parse_access_log_time(value).or_else(|| {
                            chrono::DateTime::parse_from_str(capture_text(value)?, ACCESS_LOG_TIME_FORMAT).ok()
                        }) else {
                            return LineOutcome::Error;
                        };
                        column.push_datetime(parsed);
                    }
                    None => {
                        let accepted = is_access_log_time(value)
                            || capture_text(value).is_some_and(|value| {
                                chrono::DateTime::parse_from_str(value, ACCESS_LOG_TIME_FORMAT).is_ok()
                            });
                        if !accepted {
                            return LineOutcome::Error;
                        }
                    }
                },
                Conversion::DateTime(pattern, has_tz) => {
                    let Some(parsed) =
                        capture_text(value).and_then(|value| parse_regex_datetime(value, pattern, *has_tz).ok())
                    else {
                        return LineOutcome::Error;
                    };
                    if let Some(column) = column {
                        column.push_datetime(parsed);
                    }
                }
            }
        }
        LineOutcome::Keep
    }

    #[inline]
    fn decode_prefiltered(&mut self, line: &[u8]) -> LineOutcome {
        let Some(text) = self.matcher.matches(&self.format, line, true) else {
            return LineOutcome::Error;
        };
        // Phase 1: validate every typed capture (matching row-reader error semantics on every
        // consumed line) and save parsed integers/floats for prefilter evaluation.
        for plan in &self.typed_plans {
            let value = self
                .matcher
                .span(&self.format, plan.field)
                .map(|(start, end)| &text[start..end]);
            match &plan.conversion {
                Conversion::Text => unreachable!("only typed plans"),
                Conversion::Integer => match value {
                    None | Some(b"-") => self.parsed_ints[plan.field] = None,
                    Some(val) => {
                        let Some(parsed) = capture_text(val).and_then(|s| s.parse::<i64>().ok()) else {
                            return LineOutcome::Error;
                        };
                        self.parsed_ints[plan.field] = Some(parsed);
                    }
                },
                Conversion::Float => match value {
                    None | Some(b"-") => self.parsed_floats[plan.field] = None,
                    Some(val) => {
                        let Some(parsed) = capture_text(val)
                            .and_then(|s| s.parse::<f64>().ok())
                            .filter(|v| v.is_finite())
                        else {
                            return LineOutcome::Error;
                        };
                        self.parsed_floats[plan.field] = Some(parsed);
                    }
                },
                Conversion::AccessLogTime => match value {
                    None | Some(b"-") => self.parsed_datetimes[plan.field] = None,
                    Some(val) => {
                        let Some(parsed) = parse_access_log_time(val).or_else(|| {
                            capture_text(val)
                                .and_then(|s| chrono::DateTime::parse_from_str(s, ACCESS_LOG_TIME_FORMAT).ok())
                        }) else {
                            return LineOutcome::Error;
                        };
                        self.parsed_datetimes[plan.field] = Some(parsed);
                    }
                },
                Conversion::DateTime(pattern, has_tz) => match value {
                    None | Some(b"-") => self.parsed_datetimes[plan.field] = None,
                    Some(val) => {
                        let Some(parsed) =
                            capture_text(val).and_then(|s| parse_regex_datetime(s, pattern, *has_tz).ok())
                        else {
                            return LineOutcome::Error;
                        };
                        self.parsed_datetimes[plan.field] = Some(parsed);
                    }
                },
            }
        }

        // Phase 2: evaluate pushed prefilter before copying any string captures.
        let prefilter = self.prefilter.as_deref().expect("prefilter present");
        if !prefilter.keep(
            &self.format,
            &self.matcher,
            text,
            &self.parsed_ints,
            &self.parsed_floats,
            &self.parsed_datetimes,
        ) {
            return LineOutcome::Skip;
        }

        // Phase 3: emit projected columns for the surviving row.
        for plan in &self.typed_plans {
            let Some(col_idx) = plan.column else {
                continue;
            };
            let column = &mut self.columns[col_idx];
            match &plan.conversion {
                Conversion::Text => unreachable!("only typed plans"),
                Conversion::Integer => match self.parsed_ints[plan.field] {
                    Some(v) => column.push_int(v),
                    None => column.push_null(),
                },
                Conversion::Float => match self.parsed_floats[plan.field] {
                    Some(v) => column.push_float(v),
                    None => column.push_null(),
                },
                Conversion::AccessLogTime | Conversion::DateTime(..) => match self.parsed_datetimes[plan.field] {
                    Some(dt) => column.push_datetime(dt),
                    None => column.push_null(),
                },
            }
        }
        for plan in &self.text_plans {
            let column = &mut self.columns[plan.column.expect("text plans are projected")];
            match self.matcher.span(&self.format, plan.field).map(|(s, e)| &text[s..e]) {
                Some(val) => column.push_text(val),
                None => column.push_null(),
            }
        }
        LineOutcome::Keep
    }

    fn finish_batch(&mut self, names: &[String]) -> ColumnBatch {
        let len = self.len;
        let dict_enabled = &mut self.dict_enabled;
        let columns = std::mem::take(&mut self.columns)
            .into_iter()
            .enumerate()
            .map(|(i, column)| {
                let (typed, keep_dict) = column.finish(len, dict_enabled[i]);
                dict_enabled[i] = keep_dict;
                typed
            })
            .collect();
        self.start_batch();
        ColumnBatch {
            columns,
            names: names.to_vec(),
            selection: SelectionVector::All,
            len,
        }
    }
}

/// Batches of the rows of one input of a regex format.
pub(crate) struct RegexBatchScanOperator {
    reader: Box<dyn BufRead>,
    decoder: LineDecoder,
    schema: BatchSchema,
    /// Assembles a line that crosses reader windows.
    spill: Vec<u8>,
    /// The failing line's error, raised after the batch of the rows before it.
    failed: DeferredError,
    done: bool,
    origin: Option<InputOrigin>,
    lines_read: usize,
    error_tracker: ErrorTracker,
}

impl RegexBatchScanOperator {
    /// A scan of `fields` ([`projected_fields`]) of the lines of `reader`.
    #[cfg(test)]
    pub(crate) fn new(reader: Box<dyn BufRead>, format: Arc<RegexFormat>, fields: Vec<usize>) -> Self {
        Self::new_with_prefilter(reader, format, fields, None)
    }

    pub(crate) fn new_with_prefilter(
        reader: Box<dyn BufRead>,
        format: Arc<RegexFormat>,
        fields: Vec<usize>,
        prefilter: Option<Arc<RegexPrefilter>>,
    ) -> Self {
        let schema = scan_schema(&format, &fields);
        Self {
            reader,
            decoder: LineDecoder::new(format, fields, prefilter),
            schema,
            spill: Vec::new(),
            failed: DeferredError::default(),
            done: false,
            origin: None,
            lines_read: 0,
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

    /// The reader's next window, waiting out `Interrupted` reads as `read_line` does. An
    /// empty window is the end of the input.
    fn window<'a>(reader: &'a mut dyn BufRead, origin: Option<&InputOrigin>) -> StreamResult<&'a [u8]> {
        let wrap = |error: std::io::Error| match origin {
            Some(origin) => StreamError::Reader(origin.format_error(None, &error.to_string())),
            None => StreamError::Reader(error.to_string()),
        };
        loop {
            match reader.fill_buf() {
                Ok(_) => break,
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
                Err(error) => return Err(wrap(error)),
            }
        }
        // The readers here answer this second call from what the first one buffered.
        reader.fill_buf().map_err(wrap)
    }

    fn line_error_detail(format: &RegexFormat, line: &[u8]) -> String {
        match std::str::from_utf8(line) {
            Err(_) => "stream did not contain valid UTF-8".to_string(),
            Ok(text) => match format.parse_line(text) {
                Err(err) => err.to_string(),
                Ok(_) => "input line failed regex format parsing".to_string(),
            },
        }
    }

    fn line_error(&self, line: &[u8], local_line: usize) -> StreamError {
        let detail = Self::line_error_detail(&self.decoder.format, line);
        self.format_error(Some(local_line), &detail)
    }

    /// Append rows until the batch is full or the input ends. Lines are framed as `read_line`
    /// frames them: split after each newline, the last line as far as the input goes. An
    /// error is the failing line's; the batch holds the rows of the lines before it.
    fn fill(&mut self) -> StreamResult<()> {
        let mut lines_scanned = 0usize;
        while self.decoder.len < BATCH_SIZE && !(self.decoder.len > 0 && lines_scanned >= BATCH_SIZE) {
            let window = Self::window(&mut *self.reader, self.origin.as_ref())?;
            if window.is_empty() {
                self.done = true;
                return Ok(());
            }
            // The complete lines of the window, straight from the reader's buffer.
            let mut consumed = 0;
            let mut failed_line: Option<(usize, String)> = None;
            while self.decoder.len < BATCH_SIZE && !(self.decoder.len > 0 && lines_scanned >= BATCH_SIZE) {
                let Some(newline) = memchr::memchr(b'\n', &window[consumed..]) else {
                    break;
                };
                let line = &window[consumed..=consumed + newline];
                consumed += newline + 1;
                lines_scanned += 1;
                let line_offset = self.lines_read;
                self.lines_read += 1;
                if !self.decoder.push_line(line) {
                    if self.error_tracker.is_skip() {
                        self.error_tracker.record_skipped();
                        continue;
                    }
                    let detail = Self::line_error_detail(&self.decoder.format, line);
                    failed_line = Some((line_offset, detail));
                    break;
                }
            }
            if let Some((line_offset, detail)) = failed_line {
                self.reader.consume(consumed);
                return Err(self.format_error(Some(line_offset), &detail));
            }
            if consumed > 0 {
                self.reader.consume(consumed);
                continue;
            }
            // No newline in the window: the line continues in the next ones, or the input
            // ends with it.
            self.spill.clear();
            self.spill.extend_from_slice(window);
            let taken = window.len();
            self.reader.consume(taken);
            loop {
                let window = Self::window(&mut *self.reader, self.origin.as_ref())?;
                if window.is_empty() {
                    self.done = true;
                    break;
                }
                match memchr::memchr(b'\n', window) {
                    Some(newline) => {
                        self.spill.extend_from_slice(&window[..=newline]);
                        self.reader.consume(newline + 1);
                        break;
                    }
                    None => {
                        let taken = window.len();
                        self.spill.extend_from_slice(window);
                        self.reader.consume(taken);
                    }
                }
            }
            lines_scanned += 1;
            let line_offset = self.lines_read;
            self.lines_read += 1;
            if !self.decoder.push_line(&self.spill) {
                if self.error_tracker.is_skip() {
                    self.error_tracker.record_skipped();
                } else {
                    return Err(self.line_error(&self.spill, line_offset));
                }
            }
            if self.done {
                return Ok(());
            }
        }
        Ok(())
    }
}

impl BatchStream for RegexBatchScanOperator {
    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        self.failed.raise()?;
        if self.done {
            return Ok(None);
        }
        // The row reader returns each row before it reads the next line, so the rows before a
        // failing line are a batch of their own: later stages evaluate them, an error they
        // raise there comes first, and a LIMIT they satisfy never sees the line's error.
        let failure = self.fill().err();
        if failure.is_some() {
            self.done = true;
        }
        if self.decoder.len == 0 {
            return failure.map_or(Ok(None), Err);
        }
        let batch = self.decoder.finish_batch(&self.schema.names);
        match failure {
            Some(error) => self.failed.defer(batch, error),
            None => Ok(Some(batch)),
        }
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
    use crate::execution::datasource::{ReaderBuilder, RecordRead};
    use std::io::{BufReader, Cursor, Write};

    /// The rows of an input and whether reading it ended in an error.
    #[derive(Debug, PartialEq)]
    struct Outcome {
        rows: Vec<Vec<(String, Value)>>,
        failed: bool,
    }

    /// The row reader over `input`: every field of every record, until the first error.
    fn row_reader(format: &str, input: &[u8]) -> Outcome {
        let mut reader = ReaderBuilder::new(format.to_string())
            .with_reader(Cursor::new(input.to_vec()))
            .unwrap();
        let mut rows = Vec::new();
        loop {
            match reader.read_record() {
                Ok(Some(record)) => rows.push(record.into_variables().into_iter().collect()),
                Ok(None) => return Outcome { rows, failed: false },
                Err(_) => return Outcome { rows, failed: true },
            }
        }
    }

    /// The batch scan of `fields` over `input`, read through windows of `window` bytes.
    fn batch_scan(format: &Arc<RegexFormat>, fields: &[usize], input: &[u8], window: usize) -> Outcome {
        let reader = BufReader::with_capacity(window, Cursor::new(input.to_vec()));
        let mut scan = RegexBatchScanOperator::new(Box::new(reader), format.clone(), fields.to_vec());
        let names = scan.schema().names.clone();
        let mut rows = Vec::new();
        loop {
            match scan.next_batch() {
                Ok(Some(batch)) => {
                    assert!(batch.len > 0 && batch.len <= BATCH_SIZE);
                    assert_eq!(batch.names, names);
                    assert!(matches!(batch.selection, SelectionVector::All));
                    for row in 0..batch.len {
                        rows.push(
                            names
                                .iter()
                                .zip(&batch.columns)
                                .map(|(name, column)| (name.clone(), BatchToRowAdapter::extract_value(column, row)))
                                .collect(),
                        );
                    }
                }
                Ok(None) => return Outcome { rows, failed: false },
                Err(error) => {
                    assert!(matches!(error, StreamError::Reader(_)), "{error:?}");
                    assert!(matches!(scan.next_batch(), Ok(None)), "a failed scan has ended");
                    return Outcome { rows, failed: true };
                }
            }
        }
    }

    /// The row reader's outcome restricted to `fields`, which is what a scan of them returns.
    fn projected(reference: &Outcome, format: &RegexFormat, fields: &[usize]) -> Outcome {
        Outcome {
            rows: reference
                .rows
                .iter()
                .map(|row| {
                    assert_eq!(row.len(), format.field_count(), "a record holds every capture");
                    fields.iter().map(|&field| row[field].clone()).collect()
                })
                .collect(),
            failed: reference.failed,
        }
    }

    /// SplitMix64.
    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^ (z >> 31)
        }

        fn below(&mut self, n: usize) -> usize {
            (self.next() % n as u64) as usize
        }

        fn pick<'a>(&mut self, items: &[&'a str]) -> &'a str {
            items[self.below(items.len())]
        }
    }

    /// Pieces access-log lines are assembled from: ordinary ones, and ones at the edges of
    /// the patterns' classes and of the conversions.
    const ADDRESSES: [&str; 5] = ["127.0.0.1", "::1", "h\u{e9}st", "a\"b", "[x]"];
    const USERS: [&str; 5] = ["-", "frank", "ren\u{e9}", "-x", "\u{a0}"];
    const TIMES: [&str; 12] = [
        "10/Oct/2000:13:55:36 -0700",
        "29/Feb/2024:00:00:00 +0000",
        "01/Jan/2026:23:59:59 +1345",
        "1/jan/2026:3:5:6 +00:00",
        "31/Dec/1999:23:59:60 -0000",
        "29/Feb/2023:00:00:00 +0000",
        "10/Oct/2000:24:00:00 +0000",
        "10/Oct/2000:13:55:36",
        "-",
        "yesterday",
        "10/Oct/2000:13:55:36 \u{2212}0700",
        "10/Oct/2000:13:55:36 +2400",
    ];
    const REQUESTS: [&str; 6] = [
        "GET / HTTP/1.1",
        "POST /a?b=c HTTP/1.0",
        "GET /caf\u{e9} with spaces HTTP/1.1",
        "GET /nospace",
        "G\tT /tab HTTP/1.1",
        "- - -",
    ];
    const STATUSES: [&str; 8] = ["200", "404", "000", "20", "2000", "\u{662}\u{660}\u{660}", "2x0", "-"];
    const SIZES: [&str; 9] = [
        "0",
        "2326",
        "-",
        "9223372036854775807",
        "9223372036854775808",
        "007",
        "\u{665}",
        "+5",
        "",
    ];
    const QUOTED: [&str; 6] = [
        "-",
        "",
        "https://example.com/?q=a b",
        "na\u{ef}ve \u{2713}",
        "tab\there",
        "back\\slash",
    ];
    const ENDINGS: [&str; 8] = ["\n", "\n", "\n", "\r\n", " \n", "\t \r\n", "\u{a0}\n", "\u{2003}\n"];
    const SEPARATORS: [&str; 6] = [" ", " ", " ", " ", "  ", "\t"];

    /// One of the first `usual` items, or of all of them on an odd line.
    fn piece(rng: &mut Rng, odd: bool, usual: usize, items: &[&'static str]) -> &'static str {
        items[rng.below(if odd { items.len() } else { usual })]
    }

    /// A line of an access log. A `clean` line is one the row reader accepts; otherwise one
    /// line in a dozen has something odd in it and one in sixty is not an access-log line.
    fn access_line(rng: &mut Rng, combined: bool, clean: bool) -> Vec<u8> {
        if !clean && rng.below(60) == 0 {
            return [&b"\n"[..], b"   \n", b"garbage\n", b"\xff\xfe\n", b"\r\n"][rng.below(5)].to_vec();
        }
        let odd = !clean && rng.below(12) == 0;
        let mut line = format!(
            "{}{}-{}{} [{}] \"{}\" {} {}",
            piece(rng, odd, 3, &ADDRESSES),
            piece(rng, odd, 4, &SEPARATORS),
            piece(rng, odd, 4, &SEPARATORS),
            piece(rng, odd, 3, &USERS),
            piece(rng, odd, 5, &TIMES),
            piece(rng, odd, 3, &REQUESTS),
            piece(rng, odd, 3, &STATUSES),
            piece(rng, odd, 4, &SIZES),
        );
        if combined {
            line.push_str(&format!(
                " \"{}\" \"{}\"",
                piece(rng, odd, 6, &QUOTED),
                piece(rng, odd, 6, &QUOTED)
            ));
        }
        if odd && rng.below(4) == 0 {
            line.push_str(" trailing");
        }
        line.push_str(piece(rng, odd, 6, &ENDINGS));
        let mut bytes = line.into_bytes();
        if odd && rng.below(6) == 0 {
            let at = rng.below(bytes.len());
            bytes[at] = [0xff, b'"', b' ', b']', 0xc3][rng.below(5)];
        }
        bytes
    }

    fn subsets(rng: &mut Rng, field_count: usize) -> Vec<Vec<usize>> {
        let mut subsets = vec![Vec::new(), (0..field_count).collect::<Vec<_>>()];
        for _ in 0..3 {
            subsets.push((0..field_count).filter(|_| rng.below(3) == 0).collect());
        }
        subsets
    }

    /// For random inputs — valid lines, lines at the edges of the patterns and conversions,
    /// corrupted lines — every projection of the batch scan is the row reader's records
    /// restricted to it, up to the same first failing line.
    #[test]
    fn scans_of_the_built_in_formats_equal_the_row_reader() {
        let mut rng = Rng(20_261_205);
        for name in ["clf", "combined"] {
            let format = Arc::new(RegexFormat::builtin(name).unwrap());
            let mut failures = 0;
            let mut successes = 0;
            for round in 0..400 {
                let lines = [1, 3, 40, 1500, 2600][round % 5];
                // Some inputs fail only deep inside, past full batches, or not at all.
                let clean = if round % 2 == 0 { rng.below(lines + 1) } else { 0 };
                let mut input = Vec::new();
                for line in 0..lines {
                    input.extend(access_line(&mut rng, name == "combined", line < clean));
                }
                if round % 7 == 0 {
                    // No newline at the end of the input.
                    while input.last().is_some_and(|byte| byte.is_ascii_whitespace()) {
                        input.pop();
                    }
                }
                let reference = row_reader(name, &input);
                failures += usize::from(reference.failed);
                successes += usize::from(!reference.failed);
                for fields in subsets(&mut rng, format.field_count()) {
                    let window = [1, 7, 64, 4096, 64 * 1024][rng.below(5)];
                    assert_eq!(
                        batch_scan(&format, &fields, &input, window),
                        projected(&reference, &format, &fields),
                        "{name} round {round}: fields {fields:?}, window {window}"
                    );
                }
            }
            assert!(
                failures > 100 && successes > 40,
                "{name}: {failures} failed, {successes} read through"
            );
        }
    }

    fn custom_format(definition: &str) -> (tempfile::NamedTempFile, String, Arc<RegexFormat>) {
        let mut file = tempfile::NamedTempFile::new().unwrap();
        file.write_all(definition.as_bytes()).unwrap();
        let name = format!("regex:{}", file.path().display());
        let format = Arc::new(RegexFormat::for_table(&name).unwrap());
        (file, name, format)
    }

    #[test]
    fn scans_of_custom_formats_equal_the_row_reader() {
        let mut rng = Rng(7);
        for definition in [
            // Every type, optional groups, an unnamed group, a capture that can be empty.
            r#"
pattern = '^(?P<host>\S+) (?P<code>\S+) (?P<ms>\S+)(?: user=(?P<user>\S+))?(?: at=(?P<seen>\S+))? (\w+) (?P<tag>.*)$'
[types]
code = "int"
ms = "float"
seen = "datetime:%Y-%m-%dT%H:%M:%S%z"
"#,
            // Strings only, a pattern that matches the empty line, and one that is not anchored.
            "pattern = '^(?P<word>\\S*)(?: (?P<rest>.*))?$'\n",
            "pattern = '(?P<digits>\\d+)'\n[types]\ndigits = \"int\"\n",
            // The access-log time format in a custom definition, and alternatives that leave
            // one of two typed groups out.
            r#"
pattern = '^(?:\[(?P<t>[^\]]*)\]|(?P<n>[-+0-9.einfa]+)) (?P<s>.*)$'
[types]
t = "datetime:%d/%b/%Y:%H:%M:%S %z"
n = "float"
"#,
        ] {
            let (_file, name, format) = custom_format(definition);
            const WORDS: [&str; 22] = [
                "h1",
                "200",
                "-",
                "1.5",
                "+7",
                "-0.0",
                "1e3",
                "inf",
                "nan",
                "1e999",
                "9223372036854775808",
                "user=bob",
                "user=-",
                "at=2026-01-02T03:04:05+0100",
                "at=-",
                "at=never",
                "w",
                "",
                "[10/Oct/2000:13:55:36 -0700]",
                "[1/oct/2000:3:5:6 +00:00]",
                "[-]",
                "caf\u{e9}",
            ];
            for round in 0..300 {
                let mut input = Vec::new();
                for _ in 0..[1, 5, 60, 1200][round % 4] {
                    let words = 1 + rng.below(6);
                    let line: Vec<&str> = if rng.below(3) == 0 {
                        (0..words).map(|_| rng.pick(&WORDS)).collect()
                    } else {
                        // Lines the first format accepts.
                        vec![
                            "h1",
                            rng.pick(&["200", "-", "+7"]),
                            rng.pick(&["1.5", "-", "1e3"]),
                            rng.pick(&["user=bob", "user=-", "w"]),
                            "w",
                            rng.pick(&["tag", "", "-"]),
                        ]
                    };
                    input.extend(line.join(" ").into_bytes());
                    input.extend(rng.pick(&["\n", "\n", "\r\n", " \n"]).as_bytes());
                }
                if round % 5 == 0 {
                    input.pop();
                }
                let reference = row_reader(&name, &input);
                for fields in subsets(&mut rng, format.field_count()) {
                    let window = [1, 16, 4096][rng.below(3)];
                    assert_eq!(
                        batch_scan(&format, &fields, &input, window),
                        projected(&reference, &format, &fields),
                        "{definition} round {round}: fields {fields:?}, window {window}"
                    );
                }
            }
        }
    }

    #[test]
    fn projected_fields_follow_the_pattern_and_skip_unknown_names() {
        let format = RegexFormat::builtin("clf").unwrap();
        let names = |names: &[&str]| names.iter().map(|name| name.to_string()).collect::<Vec<_>>();
        assert_eq!(projected_fields(&format, None), (0..8).collect::<Vec<_>>());
        assert_eq!(
            projected_fields(&format, Some(&names(&["status", "nosuch", "remote_addr", "status"]))),
            [0, 6]
        );
        assert!(projected_fields(&format, Some(&[])).is_empty());
        let schema = scan_schema(&format, &[0, 2, 6]);
        assert_eq!(schema.names, ["remote_addr", "timestamp", "status"]);
        assert_eq!(schema.types, [ColumnType::Utf8, ColumnType::Mixed, ColumnType::Int64]);
    }

    /// A read error ends the scan after the rows of the complete lines before it.
    #[test]
    fn a_read_error_follows_the_rows_before_it() {
        struct FailingReader {
            data: Cursor<Vec<u8>>,
        }
        impl std::io::Read for FailingReader {
            fn read(&mut self, output: &mut [u8]) -> std::io::Result<usize> {
                match std::io::Read::read(&mut self.data, output)? {
                    0 => Err(std::io::Error::other("the disk went away")),
                    count => Ok(count),
                }
            }
        }
        let format = Arc::new(RegexFormat::builtin("clf").unwrap());
        let line = "h - - [10/Oct/2000:13:55:36 -0700] \"GET / HTTP/1.0\" 200 1\n";
        let reader = BufReader::with_capacity(
            16,
            FailingReader {
                data: Cursor::new(format!("{line}{line}h - - [10/Oct").into_bytes()),
            },
        );
        let mut scan = RegexBatchScanOperator::new(Box::new(reader), format, vec![6]);
        let batch = scan.next_batch().unwrap().unwrap();
        assert_eq!(batch.len, 2);
        assert!(matches!(scan.next_batch(), Err(StreamError::Reader(_))));
        assert!(matches!(scan.next_batch(), Ok(None)));
    }

    #[test]
    fn prefilter_skips_rejected_rows_while_preserving_validation_and_3vl_errors() {
        let dir = tempfile::tempdir().unwrap();
        let clean = dir.path().join("access.log");
        let corrupt = dir.path().join("corrupt.log");
        let lines = [
            "10.0.0.1 - - [10/Oct/2000:13:55:36 -0700] \"GET /ok HTTP/1.1\" 200 10 \"-\" \"curl/8\"",
            "10.0.0.2 - - [10/Oct/2000:13:55:37 -0700] \"GET /api/err HTTP/1.1\" 500 20 \"-\" \"Mozilla/5.0 Chrome\"",
            "10.0.0.3 - - [10/Oct/2000:13:55:38 -0700] \"POST /api/miss HTTP/1.1\" 404 10 \"-\" \"Chrome/120\"",
            "10.0.0.4 - - [10/Oct/2000:13:55:39 -0700] \"GET /api/null HTTP/1.1\" 200 - \"-\" \"Chrome/120\"",
            "10.0.0.5 - - [10/Oct/2000:13:55:40 -0700] \"GET /api/boom HTTP/1.1\" 503 40 \"-\" \"Safari\"",
        ];
        std::fs::write(&clean, format!("{}\n", lines.join("\n"))).unwrap();

        let corrupt_lines = [
            lines[1], // passes status >= 500
            // Rejected by status >= 500, BUT has corrupt unread timestamp -> must still error!
            "10.0.0.9 - - [99/Zzz/2000:99:99:99 -0700] \"GET /bad HTTP/1.1\" 200 10 \"-\" \"curl\"",
            lines[4],
        ];
        std::fs::write(&corrupt, format!("{}\n", corrupt_lines.join("\n"))).unwrap();

        let queries = [
            (
                "select path, status, user_agent from it where status >= 500",
                Some(vec![("/api/err", 500i64), ("/api/boom", 503i64)]),
            ),
            (
                "select path, status from it where status >= 400 and path like '%api%'",
                Some(vec![("/api/err", 500i64), ("/api/miss", 404i64), ("/api/boom", 503i64)]),
            ),
            (
                "select path, status from it where 500 <= status and user_agent not like '%Safari%'",
                Some(vec![("/api/err", 500i64)]),
            ),
            // Partial pushdown with erroring trailing conjunct: row 0 (`body_bytes_sent=10`, `path='/ok'`)
            // must short-circuit without casting `path`, while row 3 (`body_bytes_sent=NULL`, `path='/api/null'`)
            // MUST stay alive (`UNKNOWN AND error = error`) and raise `TypeMismatch`!
            (
                "select path, status from it where body_bytes_sent >= 100 and cast(path as int) > 0",
                None,
            ),
        ];

        for (query, expected) in queries {
            let sources = [(
                "it".to_string(),
                crate::common::types::DataSource::File(clean.clone(), "combined".to_string(), "it".to_string()),
            )]
            .into_iter()
            .collect();
            let batch_res = crate::app::run_to_vec(query, sources, 1);
            match (batch_res, expected) {
                (Ok(rows), Some(exp)) => {
                    let got: Vec<(String, i64)> = rows
                        .into_iter()
                        .map(|r| {
                            let p = match &r[0].1 {
                                Value::String(s) => s.to_string(),
                                other => panic!("expected string, got {other:?}"),
                            };
                            let s = match &r[1].1 {
                                Value::Int(i) => *i,
                                other => panic!("expected int, got {other:?}"),
                            };
                            (p, s)
                        })
                        .collect();
                    let exp: Vec<(String, i64)> = exp.into_iter().map(|(p, s)| (p.to_string(), s)).collect();
                    assert_eq!(got, exp, "query=`{query}`");
                }
                (Err(_), None) => {}
                (got, exp) => panic!("mismatch for query=`{query}`: got={got:?}, expected={exp:?}"),
            }
        }

        // Corrupt rejected line must still raise Reader error!
        let corrupt_sources = [(
            "it".to_string(),
            crate::common::types::DataSource::File(corrupt.clone(), "combined".to_string(), "it".to_string()),
        )]
        .into_iter()
        .collect();
        assert!(
            crate::app::run_to_vec("select path from it where status >= 500", corrupt_sources, 1).is_err(),
            "corrupt unread capture on rejected line must still error"
        );
    }
}
