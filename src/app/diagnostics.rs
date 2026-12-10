//! Query syntax parsing helpers and diagnostic rendering for syntax, planning, and runtime errors.

use super::{AppError, AppResult};
use crate::execution;
use crate::functions;
use crate::logical;
use crate::syntax;

pub(super) fn parse_query_input(query_str: &str) -> AppResult<syntax::ast::Query> {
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

    let spans = sql_code_spans(query);
    let has_from_keyword = spans.iter().any(|&(start, end)| {
        let slice = query[start..end].to_ascii_lowercase();
        slice.match_indices("from").any(|(rel, _)| {
            let abs = start + rel;
            is_word_boundary(query, abs, abs + 4)
        })
    });
    if lowered_query.starts_with("select from ") {
        return Some("add an expression between `select` and `from`".to_string());
    }
    if lowered_query.starts_with("select ") && !has_from_keyword {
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

pub(super) fn render_planning_error(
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
            if lowered.contains("having") {
                (
                    find_identifier(query, "having"),
                    "invalid HAVING clause",
                    Some("HAVING aggregates require an explicit GROUP BY or an aggregate in SELECT".to_string()),
                )
            } else if lowered.contains("percentile_disc") || lowered.contains("approx_percentile") {
                let name = details.split_whitespace().next().unwrap_or("");
                (
                    find_identifier(query, name),
                    "invalid percentile aggregate",
                    Some("use `percentile_disc(p) WITHIN GROUP (ORDER BY col)`".to_string()),
                )
            } else if lowered.contains("duplicate cte") {
                (
                    find_identifier(query, "with"),
                    "duplicate CTE name",
                    Some("each CTE in a WITH clause must have a distinct name".to_string()),
                )
            } else if lowered.contains("plan size limit") {
                (
                    find_identifier(query, "with"),
                    "query plan size limit exceeded",
                    Some("reduce repeated CTE expansion depth".to_string()),
                )
            } else if lowered.contains("select value") {
                (
                    find_identifier(query, "value"),
                    "invalid SELECT VALUE clause",
                    Some("check the SELECT VALUE expression and GROUP BY compatibility".to_string()),
                )
            } else if lowered.contains("order by") {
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
        ParseError::UnsupportedJoinType(_) => (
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

/// The first call of an aggregate that rejects non-numeric input (`AggregateError::InvalidType`),
/// searching only SQL code spans (skipping comments and string literals).
fn aggregate_offset(query: &str) -> usize {
    let spans = sql_code_spans(query);
    let mut best: Option<usize> = None;
    for &(start, end) in &spans {
        let lowered_slice = query[start..end].to_ascii_lowercase();
        for name in ["sum", "avg", "approx_percentile"] {
            for (rel, _) in lowered_slice.match_indices(name) {
                let abs = start + rel;
                let abs_end = abs + name.len();
                if is_word_boundary(query, abs, abs_end) && query[abs_end..].trim_start().starts_with('(') {
                    best = Some(best.map_or(abs, |cur| cur.min(abs)));
                }
            }
        }
    }
    best.unwrap_or(0)
}

pub(super) fn render_runtime_error(query: &str, error: execution::types::StreamError) -> AppError {
    use execution::types::{AggregateError, CreateStreamError, ExpressionError, StreamError};

    if let StreamError::Get(CreateStreamError::Stream(inner)) = error {
        return render_runtime_error(query, *inner);
    }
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
