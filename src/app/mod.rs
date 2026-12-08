//! Query orchestration: parse, desugar, plan and execute a query, then write the result as a
//! table, CSV, JSON or NDJSON. Errors become [`AppError`]s; runtime errors are rendered as
//! diagnostics that point into the query text.

use csv::Writer;
use prettytable::{Row, Table};
use std::io::Write;
use std::result;
use std::str::FromStr;
use std::sync::Arc;

use crate::common;
use crate::execution;
use crate::functions;
use crate::logical;
use crate::syntax;

mod batch_output;
#[cfg(any(test, feature = "bench-internals"))]
pub mod lifecycle_probe;

pub type AppResult<T> = result::Result<T, AppError>;

#[derive(thiserror::Error, Debug)]
pub enum AppError {
    #[error("{0}")]
    Syntax(String),
    #[error("{0}")]
    InputNotAllConsumed(String),
    #[error("{0}")]
    Parse(#[from] logical::parser::ParseError),
    #[error("{0}")]
    Planning(String),
    #[error("{0}")]
    Runtime(String),
    #[error("{0}")]
    CreateStream(#[from] execution::types::CreateStreamError),
    #[error("{0}")]
    Stream(#[from] execution::types::StreamError),
    #[error(
        "Invalid Log File Format '{0}': supported formats are elb, alb, squid, s3, jsonl, csv, tsv, clf, combined, regex"
    )]
    InvalidLogFileFormat(String),
    #[error("--format-file is required for regex tables")]
    RegexFormatFileRequired,
    #[error("Invalid Table Spec String '{0}': expected NAME:FORMAT=PATH (e.g. it:jsonl=data.log)")]
    InvalidTableSpecString(String),
    #[error("No files matched pattern: {0}")]
    NoFilesMatched(String),
    #[error("Invalid glob pattern: {0}")]
    InvalidGlobPattern(String),
    #[error("Duplicate table name: {0}")]
    DuplicateTableName(String),
    #[error("{0}")]
    WriteCsv(#[from] csv::Error),
    #[error("{0}")]
    WriteJson(#[from] serde_json::Error),
    #[error("{0}")]
    WriteIo(#[from] std::io::Error),
    #[error("{0}")]
    Registry(#[from] functions::RegistryError),
}

impl AppError {
    /// Returns true when the error is a downstream pipe closing (`EPIPE` / `BrokenPipe`), which
    /// CLI binaries exit silently on instead of printing noise to stderr (e.g. `logq ... | head`).
    pub fn is_broken_pipe(&self) -> bool {
        match self {
            AppError::WriteIo(err) => err.kind() == std::io::ErrorKind::BrokenPipe,
            AppError::WriteCsv(err) => matches!(
                err.kind(),
                csv::ErrorKind::Io(io_err) if io_err.kind() == std::io::ErrorKind::BrokenPipe
            ),
            AppError::WriteJson(err) => err.io_error_kind() == Some(std::io::ErrorKind::BrokenPipe),
            _ => false,
        }
    }
}

impl PartialEq for AppError {
    fn eq(&self, other: &Self) -> bool {
        matches!(
            (self, other),
            (AppError::Syntax(_), AppError::Syntax(_))
                | (AppError::InputNotAllConsumed(_), AppError::InputNotAllConsumed(_))
                | (AppError::Parse(_), AppError::Parse(_))
                | (AppError::Planning(_), AppError::Planning(_))
                | (AppError::Runtime(_), AppError::Runtime(_))
                | (AppError::CreateStream(_), AppError::CreateStream(_))
                | (AppError::Stream(_), AppError::Stream(_))
                | (AppError::InvalidLogFileFormat(_), AppError::InvalidLogFileFormat(_))
                | (AppError::RegexFormatFileRequired, AppError::RegexFormatFileRequired)
                | (AppError::InvalidTableSpecString(_), AppError::InvalidTableSpecString(_))
                | (AppError::WriteCsv(_), AppError::WriteCsv(_))
                | (AppError::WriteJson(_), AppError::WriteJson(_))
                | (AppError::WriteIo(_), AppError::WriteIo(_))
                | (AppError::Registry(_), AppError::Registry(_))
        ) || matches!((self, other),
            (AppError::NoFilesMatched(a), AppError::NoFilesMatched(b)) if a == b
        ) || matches!((self, other),
            (AppError::InvalidGlobPattern(a), AppError::InvalidGlobPattern(b)) if a == b
        ) || matches!((self, other),
            (AppError::DuplicateTableName(a), AppError::DuplicateTableName(b)) if a == b
        )
    }
}

impl Eq for AppError {}

pub enum OutputMode {
    Table,
    Csv,
    Json,
    Ndjson,
}

fn parse_query_input(query_str: &str) -> AppResult<syntax::ast::Query> {
    match syntax::parser::query(query_str) {
        Ok((remaining, query)) if remaining.trim().is_empty() => Ok(syntax::desugar::desugar_query(query)),
        Ok((remaining, _)) => {
            let leading_whitespace = remaining.len() - remaining.trim_start().len();
            let offset = refine_syntax_offset(query_str, query_str.len() - remaining.len() + leading_whitespace);
            let hint = syntax_hint(query_str, offset);
            Err(AppError::InputNotAllConsumed(crate::diagnostic::render(
                query_str,
                offset,
                "unexpected input",
                "query parsing stopped here",
                hint.as_deref(),
            )))
        }
        Err(error) => {
            let (remaining, is_depth_limit) = match &error {
                nom::Err::Failure(error) | nom::Err::Error(error) => {
                    (error.input, error.code == nom::error::ErrorKind::TooLarge)
                }
                nom::Err::Incomplete(_) => ("", false),
            };
            let leading_whitespace = remaining.len() - remaining.trim_start().len();
            let offset = query_str.len() - remaining.len() + leading_whitespace;
            if is_depth_limit {
                let (title, label, hint) = match syntax::parser::take_last_limit_kind() {
                    Some(syntax::parser::ParseLimitKind::ChainLength) => (
                        "expression chain length exceeded",
                        "query contains too many chained operators or clauses",
                        Some("split the expression or use IN (...) instead of a long chain"),
                    ),
                    Some(syntax::parser::ParseLimitKind::NestingDepth) | None => (
                        "query nesting depth exceeded",
                        "expression or query is nested too deeply",
                        Some("simplify or flatten deeply nested expressions or subqueries"),
                    ),
                };
                return Err(AppError::Syntax(crate::diagnostic::render(
                    query_str, offset, title, label, hint,
                )));
            }
            let hint = syntax_hint(query_str, offset);
            Err(AppError::Syntax(crate::diagnostic::render(
                query_str,
                offset,
                "could not parse query",
                "expected valid PartiQL syntax",
                hint.as_deref(),
            )))
        }
    }
}

fn refine_syntax_offset(query: &str, offset: usize) -> usize {
    for invalid_operator in ["===", "!==", "=="] {
        if let Some(position) = query[offset..].find(invalid_operator) {
            return offset + position;
        }
    }
    offset
}

fn syntax_hint(query: &str, offset: usize) -> Option<String> {
    let remaining = &query[offset.min(query.len())..];
    if remaining.starts_with("/*") {
        return Some("close the block comment with `*/`".to_string());
    }
    let token: String = remaining
        .chars()
        .take_while(|ch| ch.is_alphanumeric() || *ch == '_' || "=<>!".contains(*ch))
        .collect();
    let lowered_query = query.to_ascii_lowercase();
    let lowered_token = token.to_ascii_lowercase();

    if lowered_query.starts_with("select from ") {
        return Some("add an expression between `select` and `from`".to_string());
    }
    if lowered_query.starts_with("select ") && !lowered_query.contains(" from ") {
        return Some("add `from <table>` after the select list".to_string());
    }
    match lowered_token.as_str() {
        "where" => return Some("add a boolean expression after `where`".to_string()),
        "order" | "by" => return Some("complete `order by` with a column or expression".to_string()),
        "limit" => return Some("provide a LIMIT value between 0 and 4294967295".to_string()),
        "===" | "==" => return Some("use `=` for equality comparisons".to_string()),
        "!==" => return Some("use `!=` for inequality comparisons".to_string()),
        _ => {}
    }
    if remaining.starts_with('(') || query[..offset.min(query.len())].matches('(').count() > query.matches(')').count()
    {
        return Some("check for an unmatched parenthesis".to_string());
    }

    const KEYWORDS: &[&str] = &[
        "select",
        "from",
        "where",
        "group",
        "having",
        "order",
        "limit",
        "join",
        "union",
        "intersect",
        "except",
    ];
    crate::diagnostic::suggestion(&lowered_token, KEYWORDS.iter().copied())
        .map(|candidate| format!("did you mean `{candidate}`?"))
}

/// Return byte ranges of SQL code in `query`, excluding single/double-quoted string literals,
/// `--` line comments, and `/* ... */` block comments so diagnostic offsets never point inside
/// comments or string literals.
fn sql_code_spans(query: &str) -> Vec<(usize, usize)> {
    let bytes = query.as_bytes();
    let len = bytes.len();
    let mut spans = Vec::new();
    let mut i = 0usize;
    let mut seg_start = 0usize;
    while i < len {
        match bytes[i] {
            b'\'' | b'"' => {
                let quote = bytes[i];
                if seg_start < i {
                    spans.push((seg_start, i));
                }
                i += 1;
                while i < len {
                    if bytes[i] == quote {
                        i += 1;
                        if i < len && bytes[i] == quote {
                            i += 1;
                            continue;
                        }
                        break;
                    }
                    i += 1;
                }
                seg_start = i;
            }
            b'-' if i + 1 < len && bytes[i + 1] == b'-' => {
                if seg_start < i {
                    spans.push((seg_start, i));
                }
                i += 2;
                while i < len && bytes[i] != b'\n' {
                    i += 1;
                }
                seg_start = i;
            }
            b'/' if i + 1 < len && bytes[i + 1] == b'*' => {
                if seg_start < i {
                    spans.push((seg_start, i));
                }
                i += 2;
                while i + 1 < len && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                    i += 1;
                }
                i = (i + 2).min(len);
                seg_start = i;
            }
            _ => i += 1,
        }
    }
    if seg_start < len {
        spans.push((seg_start, len));
    }
    spans
}

fn is_ident_char(ch: char) -> bool {
    ch.is_alphanumeric() || ch == '_'
}

fn is_word_boundary(text: &str, start: usize, end: usize) -> bool {
    let left_ok = !text[..start].chars().next_back().is_some_and(is_ident_char);
    let right_ok = !text[end..].chars().next().is_some_and(is_ident_char);
    left_ok && right_ok
}

fn find_identifier(query: &str, identifier: &str) -> usize {
    if identifier.is_empty() {
        return 0;
    }
    let lowered_ident = identifier.to_ascii_lowercase();
    let spans = sql_code_spans(query);
    let mut fallback: Option<usize> = None;
    for (start, end) in spans {
        let slice = &query[start..end];
        let lowered_slice = slice.to_ascii_lowercase();
        if lowered_slice.len() != slice.len() {
            // Non-ASCII byte-length-changing casefold: fall back to direct substring check.
            if fallback.is_none() {
                if let Some(pos) = lowered_slice.find(&lowered_ident) {
                    if slice.is_char_boundary(pos) {
                        fallback = Some(start + pos);
                    }
                }
            }
            continue;
        }
        for (rel, _) in lowered_slice.match_indices(&lowered_ident) {
            let abs = start + rel;
            let abs_end = abs + lowered_ident.len();
            if is_word_boundary(query, abs, abs_end) {
                return abs;
            }
            if fallback.is_none() {
                fallback = Some(abs);
            }
        }
    }
    fallback.unwrap_or(0)
}

fn render_planning_error(
    query: &str,
    error: &logical::parser::ParseError,
    table_names: &[String],
    registry: &functions::FunctionRegistry,
) -> String {
    use logical::parser::ParseError;

    let (offset, label, hint) = match error {
        ParseError::UnknownFunction(name) => {
            let hint = crate::diagnostic::suggestion(name, registry.function_names())
                .map(|candidate| format!("did you mean `{candidate}`?"));
            (find_identifier(query, name), "unknown function", hint)
        }
        ParseError::UnknownTable(name, _) => {
            let hint = crate::diagnostic::suggestion(name, table_names.iter().map(String::as_str))
                .map(|candidate| format!("did you mean `{candidate}`?"));
            (find_identifier(query, name), "unknown table", hint)
        }
        ParseError::UnknownColumn(name, available) => {
            let hint = crate::diagnostic::suggestion(name, available.split(", "))
                .map(|candidate| format!("did you mean `{candidate}`?"));
            (find_identifier(query, name), "unknown column", hint)
        }
        ParseError::InvalidArguments(details) => {
            let lowered = details.to_ascii_lowercase();
            if lowered.contains("order by") {
                (
                    find_identifier(query, "order"),
                    "invalid ORDER BY clause",
                    Some("check ORDER BY columns, positions, and expressions".to_string()),
                )
            } else if lowered.contains("group by") {
                (
                    find_identifier(query, "group"),
                    "invalid GROUP BY clause",
                    Some("check GROUP BY columns, positions, and expressions".to_string()),
                )
            } else if lowered.contains("where") {
                (
                    find_identifier(query, "where"),
                    "invalid WHERE clause",
                    Some("aggregate functions belong in SELECT or HAVING, not WHERE".to_string()),
                )
            } else if lowered.contains("set operation")
                || lowered.contains("union")
                || lowered.contains("intersect")
                || lowered.contains("except")
            {
                (
                    find_identifier(query, "union")
                        .max(find_identifier(query, "intersect"))
                        .max(find_identifier(query, "except")),
                    "invalid set operation",
                    Some("all branches of a set operation must return the same number of columns".to_string()),
                )
            } else if lowered.contains("select value") {
                (
                    find_identifier(query, "value"),
                    "invalid SELECT VALUE clause",
                    Some("check the SELECT VALUE expression and GROUP BY compatibility".to_string()),
                )
            } else {
                let name = details.split_whitespace().next().unwrap_or("");
                (
                    find_identifier(query, name),
                    "invalid function arguments",
                    Some("check the function's argument count and types".to_string()),
                )
            }
        }
        ParseError::HavingClauseWithoutGroupBy => (
            find_identifier(query, "having"),
            "HAVING requires GROUP BY",
            Some("add a `group by` clause before `having`".to_string()),
        ),
        ParseError::GroupByWithoutAggregateFunction => (
            find_identifier(query, "group"),
            "GROUP BY has no aggregate",
            Some("add an aggregate function such as `count(*)`".to_string()),
        ),
        ParseError::GroupByFieldsMismatch | ParseError::StarGroupByUnsupported => (
            find_identifier(query, "group"),
            "invalid GROUP BY projection",
            Some("select only grouped fields and aggregate expressions".to_string()),
        ),
        ParseError::FromClausePathInvalidTableReference | ParseError::FromClauseMissingAsForPathExpr => (
            find_identifier(query, "from"),
            "invalid FROM clause",
            Some("check the table name and alias".to_string()),
        ),
        ParseError::StdinInJoinRightSide | ParseError::UnsupportedJoinType(_) => (
            find_identifier(query, "join"),
            "invalid JOIN",
            Some("check the join type and input tables".to_string()),
        ),
        ParseError::TypeMismatch | ParseError::NotAggregateFunction => (
            0,
            "query type mismatch",
            Some("check expression and aggregate types".to_string()),
        ),
        ParseError::ScalarSubqueryColumns(_) => (
            subquery_offset(query),
            "scalar subquery with several columns",
            Some("select a single expression in the subquery".to_string()),
        ),
        ParseError::OrderByNotInDistinct(_) => (
            find_identifier(query, "order"),
            "ORDER BY outside the SELECT DISTINCT list",
            Some("select the ORDER BY path too, or drop DISTINCT".to_string()),
        ),
        ParseError::OrderByNotGrouped(_) => (
            find_identifier(query, "order"),
            "ORDER BY outside the grouped output",
            Some("order by a GROUP BY key or an aggregate's output name".to_string()),
        ),
        ParseError::OrderByNotInOutput(_) => (
            find_identifier(query, "order"),
            "ORDER BY outside the query output",
            Some("order by an output column name shared across branches, or alias branches to match".to_string()),
        ),
        ParseError::StdinReadMoreThanOnce(_) => (
            0,
            "stdin read more than once",
            Some("save the input to a file and query the file, or read stdin in one place only".to_string()),
        ),
        ParseError::CorrelatedSubquery(_) => (
            subquery_offset(query),
            "correlated subquery",
            Some(
                "logq supports only non-correlated subqueries; rewrite as a JOIN or CTE, or qualify an inner nested field with the inner table's alias (e.g. FROM r AS r ... r.n.x)"
                    .to_string(),
            ),
        ),
    };

    crate::diagnostic::render(query, offset, &error.to_string(), label, hint.as_deref())
}

fn expression_error(error: &execution::types::StreamError) -> Option<&execution::types::ExpressionError> {
    use execution::types::{CreateStreamError, EvaluateError, StreamError};
    match error {
        StreamError::Evaluate(EvaluateError::Expression(error)) | StreamError::Expression(error) => Some(error),
        StreamError::Get(CreateStreamError::Stream(inner)) => expression_error(inner),
        _ => None,
    }
}

/// The first parenthesized `SELECT` or `WITH` (including `((SELECT ...))`), where a subquery starts.
fn subquery_offset(query: &str) -> usize {
    for (start, end) in sql_code_spans(query) {
        let slice = &query[start..end];
        for (rel, _) in slice.match_indices('(') {
            let abs = start + rel;
            let rest = query[abs + 1..].trim_start_matches(|c: char| c.is_whitespace() || c == '(');
            for kw in ["select", "with"] {
                if rest.len() >= kw.len()
                    && rest[..kw.len()].eq_ignore_ascii_case(kw)
                    && !rest[kw.len()..].chars().next().is_some_and(is_ident_char)
                {
                    return abs;
                }
            }
        }
    }
    0
}

fn expression_offset(query: &str) -> usize {
    let spans = sql_code_spans(query);
    for &(start, end) in &spans {
        let slice = &query[start..end];
        let lowered = slice.to_ascii_lowercase();
        if lowered.len() == slice.len() {
            for (rel, _) in lowered.match_indices("cast") {
                let abs = start + rel;
                let abs_end = abs + 4;
                if is_word_boundary(query, abs, abs_end) && query[abs_end..].trim_start().starts_with('(') {
                    return abs;
                }
            }
        }
    }
    let mut best: Option<usize> = None;
    for &(start, end) in &spans {
        let slice = &query[start..end];
        for operator in ["||", "+", "-", "*", "/", "%"] {
            for (rel, _) in slice.match_indices(operator) {
                let abs = start + rel;
                if operator == "*" {
                    // Skip wildcard `*` in `SELECT *`, `table.*`, and `COUNT(*)`.
                    let before = query[..abs].trim_end();
                    let after = query[abs + 1..].trim_start();
                    let prev_word: String = before
                        .chars()
                        .rev()
                        .take_while(|c| is_ident_char(*c))
                        .collect::<String>()
                        .chars()
                        .rev()
                        .collect();
                    let is_wildcard = before.ends_with('.')
                        || before.ends_with('(')
                        || after.starts_with(')')
                        || prev_word.eq_ignore_ascii_case("select")
                        || prev_word.eq_ignore_ascii_case("distinct");
                    if is_wildcard {
                        continue;
                    }
                }
                best = Some(best.map_or(abs, |cur| cur.min(abs)));
            }
        }
    }
    best.unwrap_or(0)
}

/// The first call of an aggregate that rejects non-numeric input (`AggregateError::InvalidType`).
fn aggregate_offset(query: &str) -> usize {
    let lowered = query.to_ascii_lowercase();
    ["sum", "avg", "approx_percentile"]
        .into_iter()
        .filter_map(|name| {
            lowered.match_indices(name).map(|(offset, _)| offset).find(|&offset| {
                let word_start = !lowered[..offset]
                    .chars()
                    .next_back()
                    .is_some_and(|ch| ch.is_alphanumeric() || ch == '_');
                word_start && lowered[offset + name.len()..].trim_start().starts_with('(')
            })
        })
        .min()
        .unwrap_or(0)
}

fn render_runtime_error(query: &str, error: execution::types::StreamError) -> AppError {
    use execution::types::{AggregateError, CreateStreamError, ExpressionError, StreamError};

    // Input/reader/I/O and resource-limit failures belong to the input data, files, or runtime
    // budget, not to column 1 of the SQL query.
    if matches!(
        error,
        StreamError::Reader(_)
            | StreamError::MemoryBudgetExceeded
            | StreamError::Get(
                CreateStreamError::Io(_) | CreateStreamError::Reader(_) | CreateStreamError::MemoryBudgetExceeded
            )
    ) {
        return AppError::Runtime(format!("error: {error}"));
    }
    if matches!(error, StreamError::Aggregate(AggregateError::InvalidType)) {
        return AppError::Runtime(crate::diagnostic::render(
            query,
            aggregate_offset(query),
            &error.to_string(),
            "aggregate input is not a number",
            Some("SUM, AVG and approx_percentile take numeric arguments"),
        ));
    }
    let (offset, label, hint) = match expression_error(&error) {
        Some(ExpressionError::InvalidArguments) => (
            expression_offset(query),
            "invalid expression arguments",
            Some("check the operand and function argument types"),
        ),
        Some(ExpressionError::TypeMismatch) => (
            expression_offset(query),
            "expression type mismatch",
            Some("check the value and target types"),
        ),
        Some(ExpressionError::NumericOverflow) => (
            expression_offset(query),
            "integer overflow",
            Some("integer results must fit in the signed 64-bit range"),
        ),
        Some(ExpressionError::UnknownFunction) => (
            expression_offset(query),
            "unknown function",
            Some("check the function name"),
        ),
        Some(ExpressionError::KeyNotFound) => (
            expression_offset(query),
            "unknown column",
            Some("check the column name"),
        ),
        Some(ExpressionError::SubqueryMultipleRows | ExpressionError::SubqueryColumns) => (
            subquery_offset(query),
            "scalar subquery",
            Some("a scalar subquery must return at most one row and exactly one column"),
        ),
        _ => (
            0,
            "query execution failed",
            Some("check the input data and expression types"),
        ),
    };
    AppError::Runtime(crate::diagnostic::render(
        query,
        offset,
        &error.to_string(),
        label,
        hint,
    ))
}

fn plan_query(
    query_str: &str,
    query: syntax::ast::Query,
    data_sources: common::types::DataSourceRegistry,
    registry: Arc<functions::FunctionRegistry>,
) -> AppResult<logical::types::Node> {
    let mut table_names: Vec<String> = data_sources.keys().cloned().collect();
    table_names.sort();
    logical::parser::parse_query_top(query, data_sources, registry.clone()).map_err(|error| {
        AppError::Planning(render_planning_error(
            query_str,
            &error,
            &table_names,
            registry.as_ref(),
        ))
    })
}

#[cfg(test)]
pub(crate) fn value_to_json(value: common::types::Value) -> serde_json::Value {
    use common::types::Value;
    match value {
        Value::Boolean(value) => value.into(),
        Value::DateTime(value) => value.to_string().into(),
        Value::Float(value) => serde_json::Number::from_f64(value.into_inner())
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        Value::Host(value) => value.to_string().into(),
        Value::HttpRequest(value) => value.to_string().into(),
        Value::Int(value) => value.into(),
        Value::Null | Value::Missing => serde_json::Value::Null,
        Value::String(value) => value.to_string().into(),
        Value::Object(value) => serde_json::Value::Object(
            value
                .into_iter()
                .map(|(key, value)| (key, value_to_json(value)))
                .collect(),
        ),
        Value::Array(value) => serde_json::Value::Array(value.into_iter().map(value_to_json).collect()),
    }
}

/// Serialize borrowed execution values without rebuilding a JSON object tree.
/// Float conversion deliberately retains the existing public decimal spelling.
pub(crate) struct JsonValue<'a>(pub(crate) &'a common::types::Value);

impl serde::Serialize for JsonValue<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use common::types::Value;
        use serde::ser::{SerializeMap, SerializeSeq};
        match self.0 {
            Value::Boolean(value) => serializer.serialize_bool(*value),
            Value::Int(value) => serializer.serialize_i64(*value),
            Value::Float(value) => {
                let f = value.into_inner();
                if f.is_finite() {
                    serializer.serialize_f64(f)
                } else {
                    serializer.serialize_none()
                }
            }
            Value::Null | Value::Missing => serializer.serialize_none(),
            Value::String(value) => serializer.serialize_str(value),
            Value::DateTime(value) => serializer.collect_str(value),
            Value::Host(value) => serializer.collect_str(value),
            Value::HttpRequest(value) => serializer.collect_str(value),
            Value::Object(values) => {
                let mut map = serializer.serialize_map(Some(values.len()))?;
                for (key, value) in values.iter() {
                    map.serialize_entry(key, &JsonValue(value))?;
                }
                map.end()
            }
            Value::Array(values) => {
                let mut sequence = serializer.serialize_seq(Some(values.len()))?;
                for value in values {
                    sequence.serialize_element(&JsonValue(value))?;
                }
                sequence.end()
            }
        }
    }
}

struct JsonRecord<'a>(&'a execution::stream::Record);

impl serde::Serialize for JsonRecord<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let values = self.0.to_variables();
        let mut map = serializer.serialize_map(Some(values.len()))?;
        for (key, value) in values {
            map.serialize_entry(key, &JsonValue(value))?;
        }
        map.end()
    }
}

pub(crate) fn write_json_record<W: Write>(writer: W, record: &execution::stream::Record) -> serde_json::Result<()> {
    serde_json::to_writer(writer, &JsonRecord(record))
}

struct JsonColumnValue<'a>(execution::batch::ColumnValueRef<'a>);

impl serde::Serialize for JsonColumnValue<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use execution::batch::ColumnValueRef;
        match &self.0 {
            ColumnValueRef::Owned(value) => JsonValue(value).serialize(serializer),
            ColumnValueRef::Borrowed(value) => JsonValue(value).serialize(serializer),
            ColumnValueRef::Utf8(value) => serializer.serialize_str(value),
        }
    }
}

/// LinkedHashMap insertion moves an overwritten alias to the end. Keep only
/// each name's last column, in last-occurrence order, once for the whole batch.
fn json_output_columns(batch: &execution::batch::ColumnBatch) -> Vec<usize> {
    let mut seen = hashbrown::HashSet::with_capacity(batch.columns.len());
    let mut columns: Vec<_> = (0..batch.columns.len())
        .rev()
        .filter(|&index| seen.insert(batch.names[index].as_str()))
        .collect();
    columns.reverse();
    columns
}

struct JsonBatchRecord<'a> {
    batch: &'a execution::batch::ColumnBatch,
    row: usize,
    columns: &'a [usize],
}

impl serde::Serialize for JsonBatchRecord<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let mut map = serializer.serialize_map(Some(self.columns.len()))?;
        for &index in self.columns {
            let value = JsonColumnValue(self.batch.columns[index].value_ref(self.row));
            map.serialize_entry(&self.batch.names[index], &value)?;
        }
        map.end()
    }
}

#[cfg(test)]
fn write_json_batch_record<W: Write>(
    writer: W,
    batch: &execution::batch::ColumnBatch,
    row: usize,
    columns: &[usize],
) -> serde_json::Result<()> {
    serde_json::to_writer(writer, &JsonBatchRecord { batch, row, columns })
}

#[cfg(test)]
fn write_json_stream<W: Write>(
    writer: W,
    stream: execution::types::ExecutionStream,
    array: bool,
    query: &str,
) -> AppResult<()> {
    write_json_stream_threaded(writer, stream, array, query, 1)
}

/// Writes the result as NDJSON or as one JSON array. Batches are formatted natively, on up to
/// `threads` threads once the result is large (`batch_output`).
fn write_json_stream_threaded<W: Write>(
    mut writer: W,
    stream: execution::types::ExecutionStream,
    array: bool,
    query: &str,
    threads: usize,
) -> AppResult<()> {
    match stream {
        execution::types::ExecutionStream::Rows(mut rows) => {
            let mut first = true;
            while let Some(record) = rows.next().map_err(|error| render_runtime_error(query, error))? {
                if array {
                    writer.write_all(if first { b"[" } else { b"," })?;
                }
                write_json_record(&mut writer, &record)?;
                if !array {
                    writer.write_all(b"\n")?;
                }
                first = false;
            }
            if array {
                writer.write_all(if first { b"[]\n" } else { b"]\n" })?;
            }
        }
        execution::types::ExecutionStream::Batches(batches) => {
            let format = if array {
                batch_output::BatchFormat::JsonArray
            } else {
                batch_output::BatchFormat::Ndjson
            };
            batch_output::write_batches(&mut writer, batches, format, threads, query)?;
        }
        execution::types::ExecutionStream::StarLines(batches) => {
            let format = if array {
                batch_output::BatchFormat::StarJsonArray
            } else {
                batch_output::BatchFormat::StarNdjson
            };
            batch_output::write_batches(&mut writer, batches, format, threads, query)?;
        }
    }
    writer.flush()?;
    Ok(())
}

/// Deduplicate column names in last-occurrence order, matching `LinkedHashMap::insert` and
/// [`json_output_columns`].
fn dedup_last_occurrence(cols: Vec<String>) -> Vec<String> {
    let mut seen = hashbrown::HashSet::with_capacity(cols.len());
    let mut kept: Vec<String> = cols.into_iter().rev().filter(|c| seen.insert(c.clone())).collect();
    kept.reverse();
    kept
}

/// Statically known output column names of a physical plan node, when independent of row
/// contents (e.g. explicit `Map`/`GroupBy` projections or `SELECT *` over a fixed schema).
fn static_plan_columns(node: &execution::types::Node) -> Option<Vec<String>> {
    use execution::types::{Named, Node};
    match node {
        Node::DataSource(ds, bindings) => {
            // Non-preserving bindings (UNNEST) or `AT idx` alter the emitted column set.
            if bindings.iter().any(|b| !b.preserve_source || b.idx_name.is_some()) {
                return None;
            }
            let format = match ds {
                common::types::DataSource::File(_, format, _) | common::types::DataSource::Stdin(format, _) => {
                    format.as_str()
                }
                common::types::DataSource::Files(paths, format, _) if !paths.is_empty() => format.as_str(),
                _ => return None,
            };
            if execution::datasource::is_dynamic_format(format) {
                return None;
            }
            let schema = execution::log_schema::LogSchema::from_format(format);
            Some(
                (0..schema.field_count())
                    .map(|idx| schema.field_name(idx).to_string())
                    .collect(),
            )
        }
        Node::Map(named_list, source) => {
            if named_list.iter().any(|n| matches!(n, Named::QualifiedStar(_))) {
                return None;
            }
            let has_star = named_list
                .iter()
                .any(|n| matches!(n, Named::Star | Named::StarExcept(_)));
            if has_star {
                let source_cols = static_plan_columns(source)?;
                let mut cols = Vec::new();
                for (i, n) in named_list.iter().enumerate() {
                    match n {
                        Named::Star => cols.extend(source_cols.iter().cloned()),
                        Named::StarExcept(excluded) => {
                            for name in &source_cols {
                                if !excluded.iter().any(|ex| ex == name) {
                                    cols.push(name.clone());
                                }
                            }
                        }
                        Named::QualifiedStar(_) => unreachable!(),
                        Named::Expression(_, Some(name)) => cols.push(name.clone()),
                        Named::Expression(_, None) => cols.push(format!("_{i}")),
                    }
                }
                return Some(dedup_last_occurrence(cols));
            }
            Some(dedup_last_occurrence(
                named_list
                    .iter()
                    .enumerate()
                    .map(|(i, n)| match n {
                        Named::Expression(_, Some(name)) => name.clone(),
                        Named::Expression(_, None) => format!("_{i}"),
                        Named::Star | Named::StarExcept(_) | Named::QualifiedStar(_) => unreachable!(),
                    })
                    .collect(),
            ))
        }
        Node::GroupBy(fields, aggs, _) => {
            let mut cols: Vec<String> = fields
                .iter()
                .enumerate()
                .map(|(pos, p)| match p.path_segments.last() {
                    Some(syntax::ast::PathSegment::AttrName(name)) => name.clone(),
                    _ => format!("_{}", pos + 1),
                })
                .collect();
            for (i, agg) in aggs.iter().enumerate() {
                cols.push(
                    agg.name_opt
                        .clone()
                        .unwrap_or_else(|| format!("_{}", fields.len() + i + 1)),
                );
            }
            Some(dedup_last_occurrence(cols))
        }
        Node::Filter(child, _)
        | Node::Limit(_, child)
        | Node::Offset(_, child)
        | Node::OrderBy(_, _, child)
        | Node::Distinct(child)
        | Node::Alias(_, true, child)
        | Node::Intersect(child, _, _)
        | Node::Except(child, _, _) => static_plan_columns(child),
        Node::Union(left, right) => {
            let l = static_plan_columns(left)?;
            let r = static_plan_columns(right)?;
            (l == r).then_some(l)
        }
        _ => None,
    }
}

fn write_csv_stream<W: Write>(
    writer: W,
    stream: execution::types::ExecutionStream,
    query: &str,
    threads: usize,
    include_header: bool,
    static_columns: Option<&[String]>,
    max_memory: Option<usize>,
) -> AppResult<()> {
    match stream {
        execution::types::ExecutionStream::Batches(batches) => {
            let mut writer = std::io::BufWriter::new(writer);
            let format = if include_header {
                batch_output::BatchFormat::CsvWithHeader
            } else {
                batch_output::BatchFormat::Csv
            };
            batch_output::write_batches(&mut writer, batches, format, threads, query)?;
            writer.flush()?;
        }
        // Records, also those of a `SELECT *`: with `--header` and dynamic schema (`static_columns`
        // is `None`), collect the full union of columns in first-seen order (spilling buffered rows
        // to disk when needed) so fields introduced after row 0 are never silently dropped.
        rows => {
            let mut rows = rows.into_rows();
            let mut writer = Writer::from_writer(writer);
            if include_header && static_columns.is_none() {
                use execution::memory::estimate_record;
                use execution::sort_spill::SpillRow;
                use execution::spill::{SpillBlockReader, SpillBlockWriter, spill_io_error};
                use execution::stream::Record;

                let mem_cap = max_memory.map(|b| (b / 2).max(64 * 1024)).unwrap_or(16 * 1024 * 1024);
                let mut columns: Vec<String> = Vec::new();
                let mut seen: hashbrown::HashSet<String> = hashbrown::HashSet::new();
                let mut buffered: Vec<Record> = Vec::new();
                let mut buffered_bytes = 0usize;
                let mut spilled: Option<SpillBlockWriter> = None;

                while let Some(record) = rows.next().map_err(|error| render_runtime_error(query, error))? {
                    for key in record.to_variables().keys() {
                        if seen.insert(key.clone()) {
                            columns.push(key.clone());
                        }
                    }
                    let rec_bytes = estimate_record(&record);
                    if let Some(sp) = spilled.as_mut() {
                        record.encode(sp.buf());
                        sp.maybe_flush().map_err(|error| render_runtime_error(query, error))?;
                    } else if buffered_bytes.saturating_add(rec_bytes) > mem_cap && !buffered.is_empty() {
                        let mut sp =
                            SpillBlockWriter::create(64 * 1024).map_err(|error| render_runtime_error(query, error))?;
                        for prev in buffered.drain(..) {
                            prev.encode(sp.buf());
                            sp.maybe_flush().map_err(|error| render_runtime_error(query, error))?;
                        }
                        buffered_bytes = 0;
                        record.encode(sp.buf());
                        sp.maybe_flush().map_err(|error| render_runtime_error(query, error))?;
                        spilled = Some(sp);
                    } else {
                        buffered_bytes = buffered_bytes.saturating_add(rec_bytes);
                        buffered.push(record);
                    }
                }
                if !columns.is_empty() {
                    writer.write_record(&columns)?;
                    if let Some(sp) = spilled {
                        if let Some(seg) = sp.finish().map_err(|error| render_runtime_error(query, error))? {
                            let mut reader = SpillBlockReader::open(seg);
                            while !reader.is_exhausted() {
                                let record = Record::decode(&mut reader)
                                    .map_err(spill_io_error)
                                    .map_err(|error| render_runtime_error(query, error))?;
                                writer.write_record(record.to_csv_record_for_columns(&columns))?;
                            }
                        }
                    } else {
                        for record in buffered {
                            writer.write_record(record.to_csv_record_for_columns(&columns))?;
                        }
                    }
                }
                writer.flush()?;
                return Ok(());
            }

            let mut header_columns: Option<&[String]> = None;
            let mut wrote_header = false;
            while let Some(record) = rows.next().map_err(|error| render_runtime_error(query, error))? {
                if include_header && !wrote_header {
                    if let Some(cols) = static_columns {
                        if !cols.is_empty() {
                            writer.write_record(cols)?;
                            header_columns = Some(cols);
                        }
                    }
                    wrote_header = true;
                }
                if let Some(cols) = header_columns {
                    writer.write_record(record.to_csv_record_for_columns(cols))?;
                } else {
                    writer.write_record(record.to_csv_record())?;
                }
            }
            if include_header && !wrote_header {
                if let Some(cols) = static_columns {
                    if !cols.is_empty() {
                        writer.write_record(cols)?;
                    }
                }
            }
            writer.flush()?;
        }
    }
    Ok(())
}

impl FromStr for OutputMode {
    type Err = String;

    fn from_str(s: &str) -> result::Result<Self, Self::Err> {
        match s {
            "table" => Ok(OutputMode::Table),
            "csv" => Ok(OutputMode::Csv),
            "json" => Ok(OutputMode::Json),
            "ndjson" => Ok(OutputMode::Ndjson),
            _ => Err("unknown output mode".to_string()),
        }
    }
}

pub fn explain(query_str: &str, data_sources: common::types::DataSourceRegistry) -> AppResult<()> {
    explain_with_options(query_str, data_sources, 0, None)
}

pub fn explain_with_options(
    query_str: &str,
    data_sources: common::types::DataSourceRegistry,
    threads: usize,
    max_memory: Option<usize>,
) -> AppResult<()> {
    let q = parse_query_input(query_str)?;

    let registry = Arc::new(functions::register_all()?);
    let node = plan_query(query_str, q, data_sources, registry)?;
    let (physical_plan, variables) = node.physical();

    let pipeline = physical_plan.execution_pipeline_with_variables_and_memory(&variables, max_memory);
    let batch = matches!(pipeline, execution::types::ExecutionPipeline::Batch);
    match pipeline {
        execution::types::ExecutionPipeline::Batch => println!("Execution pipeline: batch"),
        execution::types::ExecutionPipeline::Row(fallback) => {
            println!("Execution pipeline: row");
            println!("Batch fallback: {} ({})", fallback.node, fallback.reason);
        }
    }
    for line in execution::join_build::explain_lines(&physical_plan, batch) {
        println!("{line}");
    }
    println!("Requested threads: {threads} (0 = auto)");
    println!("Resolved thread limit: {}", execution::types::resolve_threads(threads));
    if let Some(limit) = max_memory {
        println!("Memory limit: {limit} bytes (retained execution state)");
    }
    println!("Query Plan:");
    for line in execution::plan_trace::render_physical_plan(&physical_plan, &variables) {
        println!("{line}");
    }
    Ok(())
}

/// `explain --analyze`: run the query, discard its rows, and print the tree of operators that
/// ran, read from the executed streams themselves (`execution::plan_trace`).
pub fn explain_analyze(
    query_str: &str,
    data_sources: common::types::DataSourceRegistry,
    threads: usize,
    max_memory: Option<usize>,
) -> AppResult<()> {
    use execution::plan_trace::{PlanChild, render};
    use execution::types::ExecutionStream;

    let q = parse_query_input(query_str)?;
    let registry = Arc::new(functions::register_all()?);
    let node = plan_query(query_str, q, data_sources, registry.clone())?;
    let (physical_plan, variables) = node.physical();
    let creation_error = |error: execution::types::CreateStreamError| match error {
        execution::types::CreateStreamError::Stream(error) => render_runtime_error(query_str, *error),
        error => AppError::CreateStream(error),
    };
    let started = std::time::Instant::now();
    let stream = physical_plan
        .get_output_with_memory_limit(variables, registry, threads, max_memory)
        .map_err(creation_error)?;
    let runtime_error = |error| render_runtime_error(query_str, error);
    let (rows, lines) = match stream {
        ExecutionStream::Rows(mut records) => {
            let mut rows = 0usize;
            while records.next().map_err(runtime_error)?.is_some() {
                rows += 1;
            }
            (rows, render(PlanChild::Row(records.as_ref())))
        }
        ExecutionStream::Batches(mut batches) | ExecutionStream::StarLines(mut batches) => {
            let mut rows = 0usize;
            while let Some(batch) = batches.next_batch().map_err(runtime_error)? {
                rows += batch.selection.count_active(batch.len);
            }
            (rows, render(PlanChild::Batch(batches.as_ref())))
        }
    };
    let elapsed = started.elapsed();
    println!("Operators (as run):");
    for line in lines {
        println!("{line}");
    }
    println!("Rows: {rows}");
    println!("Elapsed: {:.1} ms", elapsed.as_secs_f64() * 1000.0);
    println!("Requested threads: {threads} (0 = auto)");
    println!("Resolved thread limit: {}", execution::types::resolve_threads(threads));
    if let Some(limit) = max_memory {
        println!("Memory limit: {limit} bytes (retained execution state)");
    }
    Ok(())
}

pub fn run(
    query_str: &str,
    data_sources: common::types::DataSourceRegistry,
    output_mode: OutputMode,
    threads: usize,
) -> AppResult<()> {
    run_with_memory_limit(query_str, data_sources, output_mode, threads, None)
}

pub fn run_with_memory_limit(
    query_str: &str,
    data_sources: common::types::DataSourceRegistry,
    output_mode: OutputMode,
    threads: usize,
    max_memory: Option<usize>,
) -> AppResult<()> {
    run_with_options(query_str, data_sources, output_mode, threads, max_memory, false)
}

pub fn run_with_options(
    query_str: &str,
    data_sources: common::types::DataSourceRegistry,
    output_mode: OutputMode,
    threads: usize,
    max_memory: Option<usize>,
    csv_header: bool,
) -> AppResult<()> {
    let q = parse_query_input(query_str)?;

    let registry = Arc::new(functions::register_all()?);
    let node = plan_query(query_str, q, data_sources, registry.clone())?;
    let (physical_plan, variables) = node.physical();

    // A blocking operator can fail while it consumes its input during construction; render
    // that row error exactly like one raised later by `next()`.
    let creation_error = |error: execution::types::CreateStreamError| match error {
        execution::types::CreateStreamError::Stream(error) => render_runtime_error(query_str, *error),
        error => AppError::CreateStream(error),
    };
    if matches!(output_mode, OutputMode::Json | OutputMode::Ndjson) {
        let stream = physical_plan
            .get_output_with_memory_limit(variables, registry, threads, max_memory)
            .map_err(creation_error)?;
        let stdout = std::io::stdout();
        let writer = std::io::BufWriter::new(stdout.lock());
        return write_json_stream_threaded(
            writer,
            stream,
            matches!(output_mode, OutputMode::Json),
            query_str,
            execution::types::resolve_threads(threads),
        );
    }
    if matches!(output_mode, OutputMode::Csv) {
        let static_cols = csv_header.then(|| static_plan_columns(&physical_plan)).flatten();
        let stream = physical_plan
            .get_output_with_memory_limit(variables, registry, threads, max_memory)
            .map_err(creation_error)?;
        let stdout = std::io::stdout();
        return write_csv_stream(
            stdout.lock(),
            stream,
            query_str,
            execution::types::resolve_threads(threads),
            csv_header,
            static_cols.as_deref(),
            max_memory,
        );
    }
    let mut stream = physical_plan
        .get_with_memory_limit(variables, registry, threads, max_memory)
        .map_err(creation_error)?;

    match output_mode {
        OutputMode::Table => {
            let mut table = Table::new();

            while let Some(record) = stream.next().map_err(|error| render_runtime_error(query_str, error))? {
                table.add_row(Row::new(record.to_row()));
            }
            let stdout = std::io::stdout();
            let mut writer = stdout.lock();
            table.print(&mut writer)?;
            writer.flush()?;
        }
        OutputMode::Csv | OutputMode::Json | OutputMode::Ndjson => {
            unreachable!("CSV and JSON output were handled above")
        }
    }

    Ok(())
}

#[cfg(test)]
pub(crate) fn run_to_vec(
    query_str: &str,
    data_sources: common::types::DataSourceRegistry,
    threads: usize,
) -> AppResult<Vec<Vec<(String, common::types::Value)>>> {
    let q = parse_query_input(query_str)?;

    let registry = Arc::new(functions::register_all()?);
    let node = plan_query(query_str, q, data_sources, registry.clone())?;
    let (physical_plan, variables) = node.physical();

    let mut stream = physical_plan.get(variables, registry, threads)?;
    let mut results = Vec::new();

    while let Some(record) = stream.next().map_err(|error| render_runtime_error(query_str, error))? {
        results.push(record.to_tuples());
    }

    Ok(results)
}

#[cfg(feature = "bench-internals")]
pub fn run_to_records(
    query_str: &str,
    data_sources: common::types::DataSourceRegistry,
    threads: usize,
) -> AppResult<Vec<Vec<(String, common::types::Value)>>> {
    let q = parse_query_input(query_str)?;

    let registry = Arc::new(functions::register_all()?);
    let node = plan_query(query_str, q, data_sources, registry.clone())?;
    let (physical_plan, variables) = node.physical();

    let mut stream = physical_plan.get(variables, registry, threads)?;
    let mut results = Vec::new();

    while let Some(record) = stream.next().map_err(|error| render_runtime_error(query_str, error))? {
        results.push(record.to_tuples());
    }

    Ok(results)
}

#[cfg(feature = "bench-internals")]
pub fn run_to_records_with_registry(
    query_str: &str,
    data_sources: common::types::DataSourceRegistry,
    registry: Arc<functions::FunctionRegistry>,
    threads: usize,
) -> AppResult<Vec<Vec<(String, common::types::Value)>>> {
    let q = parse_query_input(query_str)?;

    let node = plan_query(query_str, q, data_sources, registry.clone())?;
    let (physical_plan, variables) = node.physical();

    let mut stream = physical_plan.get(variables, registry, threads)?;
    let mut results = Vec::new();

    while let Some(record) = stream.next().map_err(|error| render_runtime_error(query_str, error))? {
        results.push(record.into_tuples());
    }

    Ok(results)
}

#[cfg(test)]
mod tests;
