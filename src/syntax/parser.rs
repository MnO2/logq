//! The nom parser from query text to the AST (`ast::Query`).
//!
//! Expressions use precedence climbing: OR < AND < prefix NOT < `=`/`!=` < `<`/`<=`/`>`/`>=`
//! < the postfix predicates IS, LIKE, IN and BETWEEN < `+`/`-`/`||` < `*`/`/`, every level
//! left-associative. String literals are single- or double-quoted, with the quote written
//! twice inside (`'it''s'`) and no backslash escapes; keywords are case-insensitive. The
//! application rejects queries with unconsumed input.

use super::ast;
use crate::common::position::Position;
use ordered_float::OrderedFloat;
use std::str::FromStr;

use nom::{
    AsChar, IResult, InputTakeAtPosition,
    branch::alt,
    bytes::complete::{is_not, tag, tag_no_case},
    character::complete::{char, digit1, satisfy},
    combinator::{cut, map, map_res, not, opt, peek, recognize},
    error::{Error, ErrorKind, context},
    multi::{fold_many0, many0, many1, separated_list0, separated_list1},
    sequence::{delimited, pair, preceded, terminated, tuple},
};

use crate::syntax::ast::{
    ArrayConstructor, FromClause, JoinType, PathExpr, PathSegment, SelectClause, SelectExpression, TupleConstructor,
};
use hashbrown::hash_map::HashMap;
use std::cell::Cell;

/// Maximum recursive nesting depth for expressions, subqueries, and parenthesized query terms.
const MAX_PARSE_DEPTH: usize = 96;
/// Maximum cumulative depth of non-balanced left-associative binary/postfix/set-op/join chains
/// along one AST spine, preventing stack overflow during recursive planning, evaluation, or `Drop`.
const MAX_CHAIN_LENGTH: usize = 768;
/// Maximum terms in a flat `AND` or `OR` chain (folded into a balanced binary tree of depth
/// `ceil(log2(n))`, so large boolean disjunctions/conjunctions stay shallow).
const MAX_LOGICAL_CHAIN_LENGTH: usize = 8_192;

/// Which parser safety guard rejected the last `ErrorKind::TooLarge` failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ParseLimitKind {
    NestingDepth,
    ChainLength,
}

thread_local! {
    static PARSE_DEPTH: Cell<usize> = const { Cell::new(0) };
    static CHAIN_DEPTH: Cell<usize> = const { Cell::new(0) };
    static LAST_LIMIT_KIND: Cell<Option<ParseLimitKind>> = const { Cell::new(None) };
}

/// Consume the parser limit kind recorded by the most recent `TooLarge` failure.
pub(crate) fn take_last_limit_kind() -> Option<ParseLimitKind> {
    LAST_LIMIT_KIND.with(|kind| kind.replace(None))
}

struct DepthGuard {
    weight: usize,
}

impl DepthGuard {
    fn enter(input: &str) -> Result<Self, nom::Err<nom::error::Error<&str>>> {
        Self::enter_weight(input, 1)
    }

    fn enter_weight(input: &str, weight: usize) -> Result<Self, nom::Err<nom::error::Error<&str>>> {
        PARSE_DEPTH.with(|depth| {
            let current = depth.get();
            if current.saturating_add(weight) > MAX_PARSE_DEPTH {
                LAST_LIMIT_KIND.with(|k| k.set(Some(ParseLimitKind::NestingDepth)));
                Err(nom::Err::Failure(Error::new(input, ErrorKind::TooLarge)))
            } else {
                depth.set(current + weight);
                Ok(Self { weight })
            }
        })
    }
}

impl Drop for DepthGuard {
    fn drop(&mut self) {
        PARSE_DEPTH.with(|depth| depth.set(depth.get().saturating_sub(self.weight)));
    }
}

struct ChainGuard {
    added: usize,
}

impl ChainGuard {
    fn new() -> Self {
        Self { added: 0 }
    }

    fn step<'a>(&mut self, input: &'a str) -> Result<(), nom::Err<nom::error::Error<&'a str>>> {
        CHAIN_DEPTH.with(|depth| {
            let current = depth.get();
            if current >= MAX_CHAIN_LENGTH {
                LAST_LIMIT_KIND.with(|k| k.set(Some(ParseLimitKind::ChainLength)));
                Err(nom::Err::Failure(Error::new(input, ErrorKind::TooLarge)))
            } else {
                depth.set(current + 1);
                self.added += 1;
                Ok(())
            }
        })
    }
}

impl Drop for ChainGuard {
    fn drop(&mut self) {
        if self.added > 0 {
            CHAIN_DEPTH.with(|depth| depth.set(depth.get().saturating_sub(self.added)));
        }
    }
}

/// Fold a flat associative `AND` / `OR` chain into a balanced binary tree (depth `ceil(log2(n))`).
/// Short-circuiting 3-valued `AND` and `OR` are strictly associative even with runtime errors,
/// and `mid = len.div_ceil(2)` preserves the exact left-associative AST for 1–3 terms.
fn fold_balanced(op: ast::BinaryOperator, terms: &mut [Option<ast::Expression>]) -> ast::Expression {
    debug_assert!(!terms.is_empty());
    if terms.len() == 1 {
        return terms[0].take().expect("balanced fold leaf present");
    }
    let mid = terms.len().div_ceil(2);
    let (left_slice, right_slice) = terms.split_at_mut(mid);
    let left = fold_balanced(op.clone(), left_slice);
    let right = fold_balanced(op.clone(), right_slice);
    ast::Expression::BinaryOperator(op, Box::new(left), Box::new(right), Position::UNKNOWN)
}

/// Skip zero or more whitespace characters and SQL comments (`-- ...` to end of line,
/// `/* ... */` block comments). An unterminated block comment fails immediately without
/// backtracking.
fn ws0(mut i: &str) -> IResult<&str, (), nom::error::Error<&str>> {
    loop {
        i = i.trim_start();
        if let Some(after) = i.strip_prefix("--") {
            i = match after.find('\n') {
                Some(pos) => &after[pos + 1..],
                None => "",
            };
        } else if let Some(after) = i.strip_prefix("/*") {
            match after.find("*/") {
                Some(pos) => i = &after[pos + 2..],
                None => return Err(nom::Err::Failure(Error::new(i, ErrorKind::Tag))),
            }
        } else {
            return Ok((i, ()));
        }
    }
}

/// Skip at least one whitespace character or SQL comment.
fn ws1(i: &str) -> IResult<&str, (), nom::error::Error<&str>> {
    let (rest, ()) = ws0(i)?;
    if rest.len() == i.len() {
        Err(nom::Err::Error(Error::new(i, ErrorKind::MultiSpace)))
    } else {
        Ok((rest, ()))
    }
}

fn case_when_branch(i: &str) -> IResult<&str, (ast::Expression, ast::Expression), nom::error::Error<&str>> {
    let (remaining_input, (_, condition, _, then_expr)) = tuple((
        tuple((ws0, tag_no_case("when"), keyword_boundary, ws0)),
        expression,
        tuple((ws0, tag_no_case("then"), keyword_boundary, ws0)),
        expression,
    ))(i)?;

    Ok((remaining_input, (condition, then_expr)))
}

fn case_when_expression(i: &str) -> IResult<&str, ast::CaseWhenExpression, nom::error::Error<&str>> {
    let (remaining_input, (_, operand, branches, else_expr, _)) = tuple((
        tuple((tag_no_case("case"), keyword_boundary, ws0)),
        // Simple `CASE expr WHEN val THEN ...` parses an operand when the next token is not `WHEN`.
        opt(preceded(
            not(tuple((tag_no_case("when"), keyword_boundary))),
            expression,
        )),
        many1(case_when_branch),
        opt(delimited(
            tuple((ws0, tag_no_case("else"), keyword_boundary, ws0)),
            expression,
            ws0,
        )),
        preceded(ws0, terminated(tag_no_case("end"), keyword_boundary)),
    ))(i)?;

    Ok((
        remaining_input,
        ast::CaseWhenExpression {
            operand: operand.map(Box::new),
            branches,
            else_expr: else_expr.map(Box::new),
        },
    ))
}

/// The text of a string literal between two `quote`s, as in SQL: the quote written twice
/// (`doubled`) stands for one quote, as in `'it''s'`, and every other character, a backslash
/// included, stands for itself. May be empty.
fn string_literal_interior<'a>(
    quote: &'static str,
    doubled: &'static str,
) -> impl FnMut(&'a str) -> IResult<&'a str, String, nom::error::Error<&'a str>> {
    fold_many0(
        alt((is_not(quote), map(tag(doubled), move |_| quote))),
        String::new,
        |mut text, piece| {
            text.push_str(piece);
            text
        },
    )
}

/// A double-quoted string literal, a logq extension (PartiQL reads `"…"` as a quoted
/// identifier); `""` inside it is one `"`.
fn double_quote_string_literal(i: &str) -> IResult<&str, ast::Value, nom::error::Error<&str>> {
    context(
        "string",
        map(
            preceded(
                char('"'),
                cut(terminated(string_literal_interior("\"", "\"\""), char('"'))),
            ),
            ast::Value::StringLiteral,
        ),
    )(i)
}

/// A single-quoted string literal, PartiQL's syntax; `''` inside it is one `'`.
fn single_quote_string_literal(i: &str) -> IResult<&str, String, nom::error::Error<&str>> {
    context(
        "single_quote_string_literal",
        preceded(
            char('\''),
            cut(terminated(string_literal_interior("'", "''"), char('\''))),
        ),
    )(i)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum KeywordClass {
    /// Reserved everywhere: cannot be an unquoted identifier or table alias.
    Reserved,
    /// Reserved in implicit table-alias position (`FROM t <kw>`), so SQL clause/join
    /// keywords are never silently swallowed as a table alias, while remaining usable
    /// as unquoted column names or explicit `AS` aliases (`SELECT offset`, `AS values`).
    ClauseOnly,
}

/// Single authoritative SQL keyword table shared by `identifier` and `non_keyword_table_alias`.
/// Partitioned by lowercase first byte so lookups scan at most a few entries.
fn classify_keyword(s: &str) -> Option<KeywordClass> {
    let first = s.as_bytes().first()? | 0x20;
    let in_list = |list: &[&str]| list.iter().any(|kw| kw.eq_ignore_ascii_case(s));
    let reserved = match first {
        b'a' => in_list(&["all", "and", "as", "at", "asc"]),
        b'b' => in_list(&["between", "by"]),
        b'c' => in_list(&["case", "cross", "cast"]),
        b'd' => in_list(&["desc", "distinct"]),
        b'e' => in_list(&["else", "end", "except", "exists"]),
        b'f' => in_list(&["false", "fetch", "from", "full"]),
        b'g' => in_list(&["group"]),
        b'h' => in_list(&["having"]),
        b'i' => in_list(&["ilike", "in", "inner", "intersect", "is"]),
        b'j' => in_list(&["join"]),
        b'l' => in_list(&["lateral", "left", "like", "limit"]),
        b'm' => in_list(&["missing"]),
        b'n' => in_list(&["natural", "not", "null"]),
        b'o' => in_list(&["on", "or", "order", "outer"]),
        b'q' => in_list(&["qualify"]),
        b'r' => in_list(&["returning", "right"]),
        b's' => in_list(&["select"]),
        b't' => in_list(&["then", "true"]),
        b'u' => in_list(&["union", "using"]),
        b'v' => in_list(&["value"]),
        b'w' => in_list(&["when", "where", "window", "with", "within"]),
        _ => false,
    };
    if reserved {
        return Some(KeywordClass::Reserved);
    }
    let clause_only = match first {
        b'f' => in_list(&["for"]),
        b'i' => in_list(&["into"]),
        b'o' => in_list(&["offset"]),
        b'v' => in_list(&["values"]),
        _ => false,
    };
    clause_only.then_some(KeywordClass::ClauseOnly)
}

fn scan_raw_ident<'a, E: nom::error::ParseError<&'a str>>(input: &'a str) -> IResult<&'a str, &'a str, E> {
    input.split_at_position1_complete(
        |item| !(item.as_char().is_alphanumeric() || item.as_char() == '_'),
        nom::error::ErrorKind::Alpha,
    )
}

fn is_invalid_ident_shape(s: &str) -> bool {
    s.as_bytes().first().is_some_and(|b| b.is_ascii_digit()) || s.bytes().all(|b| b == b'_')
}

fn identifier<'a, E: nom::error::ParseError<&'a str>>(input: &'a str) -> IResult<&'a str, &'a str, E> {
    let (rest, ident) = scan_raw_ident(input)?;
    if is_invalid_ident_shape(ident) || matches!(classify_keyword(ident), Some(KeywordClass::Reserved)) {
        Err(nom::Err::Failure(nom::error::ParseError::from_error_kind(
            rest,
            nom::error::ErrorKind::Alpha,
        )))
    } else {
        Ok((rest, ident))
    }
}

fn boolean(i: &str) -> IResult<&str, ast::Value, nom::error::Error<&str>> {
    terminated(
        alt((
            map(tag_no_case("true"), |_| ast::Value::Boolean(true)),
            map(tag_no_case("false"), |_| ast::Value::Boolean(false)),
        )),
        keyword_boundary,
    )(i)
}

fn float(i: &str) -> IResult<&str, ast::Value, nom::error::Error<&str>> {
    map_res(
        terminated(nom::number::complete::recognize_float, keyword_boundary),
        |token: &str| {
            // Require decimal point or exponent so out-of-range integer literals never
            // silently fall back to Float64, and reject non-numeric spellings like "inf"/"nan".
            let bytes = token.as_bytes();
            let first_after_sign = match bytes.first() {
                Some(b'+' | b'-') => bytes.get(1),
                other => other,
            };
            let starts_numeric = matches!(first_after_sign, Some(b'0'..=b'9' | b'.'));
            let has_decimal_or_exp = bytes.iter().any(|&b| matches!(b, b'.' | b'e' | b'E'));
            if !starts_numeric || !has_decimal_or_exp {
                return Err("not a float literal");
            }
            let f = token.parse::<f64>().map_err(|_| "invalid float literal")?;
            if !f.is_finite() {
                return Err("non-finite float literal");
            }
            Ok(ast::Value::Float(OrderedFloat::from(f)))
        },
    )(i)
}

fn integral(i: &str) -> IResult<&str, ast::Value, nom::error::Error<&str>> {
    map_res(
        terminated(
            recognize(pair(opt(tag("-")), digit1)),
            pair(not(char('.')), keyword_boundary),
        ),
        |integer: &str| integer.parse::<i64>().map(ast::Value::Integral),
    )(i)
}

fn null_literal(i: &str) -> IResult<&str, ast::Value, nom::error::Error<&str>> {
    let (i, _) = tag_no_case("null")(i)?;
    // Ensure "null" is not followed by alphanumeric/underscore (e.g., "nullif")
    if i.starts_with(|c: char| c.is_alphanumeric() || c == '_') {
        return Err(nom::Err::Error(nom::error::Error::new(i, nom::error::ErrorKind::Tag)));
    }
    Ok((i, ast::Value::Null))
}

fn missing_literal(i: &str) -> IResult<&str, ast::Value, nom::error::Error<&str>> {
    let (i, _) = tag_no_case("missing")(i)?;
    // Ensure "missing" is not followed by alphanumeric/underscore
    if i.starts_with(|c: char| c.is_alphanumeric() || c == '_') {
        return Err(nom::Err::Error(nom::error::Error::new(i, nom::error::ErrorKind::Tag)));
    }
    Ok((i, ast::Value::Missing))
}

/// A literal. PartiQL string literals are single-quoted; logq also accepts double quotes.
fn value(i: &str) -> IResult<&str, ast::Value, nom::error::Error<&str>> {
    alt((
        integral,
        float,
        boolean,
        double_quote_string_literal,
        map(single_quote_string_literal, ast::Value::StringLiteral),
        null_literal,
        missing_literal,
    ))(i)
}

fn starts_with_query_keyword(i: &str) -> bool {
    let i = ws0(i).map_or(i, |(rest, _)| rest);
    for kw in ["select", "with"] {
        if i.is_char_boundary(kw.len())
            && i[..kw.len()].eq_ignore_ascii_case(kw)
            && !i[kw.len()..].starts_with(|c: char| c.is_alphanumeric() || c == '_')
        {
            return true;
        }
    }
    false
}

fn order_by_clause_for_within_group(i: &str) -> IResult<&str, ast::OrderByExpression, nom::error::Error<&str>> {
    map(
        delimited(
            tuple((ws0, tag_no_case("order"), ws1, tag_no_case("by"), ws1)),
            ordering_term,
            ws0,
        ),
        |item| ast::OrderByExpression::new(vec![item]),
    )(i)
}

fn within_group_clause(i: &str) -> IResult<&str, ast::WithinGroupClause, nom::error::Error<&str>> {
    map(
        preceded(
            tuple((ws1, tag_no_case("within"), ws1, tag_no_case("group"), ws0)),
            delimited(tag("("), order_by_clause_for_within_group, tag(")")),
        ),
        ast::WithinGroupClause::new,
    )(i)
}

fn func_call(i: &str) -> IResult<&str, ast::Expression, nom::error::Error<&str>> {
    let position = Position::of(i);
    let (rest, (func_name, _, (distinct_opt, select_expr_list_opt, _), within_group_opt)) = tuple((
        identifier,
        ws0,
        delimited(
            tag("("),
            tuple((
                opt(preceded(
                    ws0,
                    terminated(tag_no_case("distinct"), alt((ws1, map(peek(tag("(")), |_| ())))),
                )),
                opt(func_arg_list),
                ws0,
            )),
            tag(")"),
        ),
        opt(within_group_clause),
    ))(i)?;
    let args = select_expr_list_opt.unwrap_or_default();
    if distinct_opt.is_some() {
        if within_group_opt.is_some() {
            return Err(nom::Err::Failure(Error::new(rest, ErrorKind::Tag)));
        }
        Ok((
            rest,
            ast::Expression::DistinctFuncCall(func_name.to_string(), args, position),
        ))
    } else {
        Ok((
            rest,
            ast::Expression::FuncCall(func_name.to_string(), args, within_group_opt, position),
        ))
    }
}

fn select_column_reference(i: &str) -> IResult<&str, ast::PathExpr, nom::error::Error<&str>> {
    terminated(path_expr, not(char('(')))(i)
}

/// Left-factored `(expr)` / `(query)` parser so nested parenthesized expressions such as
/// `((SELECT 1), 2)` are parsed once instead of retrying `query_inner` and `expression`.
fn parenthesized_expr_or_subquery(i: &str) -> IResult<&str, ast::Expression, nom::error::Error<&str>> {
    let (i, _) = ws0(i)?;
    let position = Position::of(i);
    let (i, _) = tag("(")(i)?;
    let (i, _) = ws0(i)?;
    let (i, inner) = if starts_with_query_keyword(i) {
        let (i, q) = query_inner(i).map_err(|e| match e {
            nom::Err::Error(err) => nom::Err::Failure(err),
            other => other,
        })?;
        (i, ast::Expression::Subquery(Box::new(q), position))
    } else {
        let (i, expr) = expression(i)?;
        if let ast::Expression::Subquery(q, _) = expr {
            let (i, q) = query_tail_with_intersect(i, *q, true)?;
            (i, ast::Expression::Subquery(Box::new(q), position))
        } else {
            (i, expr)
        }
    };
    let (i, _) = ws0(i)?;
    let (i, _) = tag(")")(i)?;
    let (i, _) = ws0(i)?;
    Ok((i, inner))
}

fn factor(i: &str) -> IResult<&str, ast::Expression, nom::error::Error<&str>> {
    delimited(
        ws0,
        alt((
            parenthesized_expr_or_subquery,
            map(value, ast::Expression::Value),
            func_call,
            map(select_column_reference, ast::Expression::Column),
        )),
        ws0,
    )(i)
}

/// Binary operators: precedence and left associativity.
static PRECEDENCE_TABLE: std::sync::LazyLock<HashMap<&'static str, (u32, bool)>> = std::sync::LazyLock::new(|| {
    let mut m = HashMap::new();
    m.insert("*", (7, true));
    m.insert("/", (7, true));
    m.insert("%", (7, true));
    m.insert("+", (6, true));
    m.insert("-", (6, true));
    m.insert("||", (6, true));
    for comparison in ["<", "<=", ">", ">="] {
        m.insert(comparison, (RELATIONAL_PRECEDENCE, true));
    }
    m.insert("=", (EQUALITY_PRECEDENCE, true));
    m.insert("!=", (EQUALITY_PRECEDENCE, true));
    m.insert("<>", (EQUALITY_PRECEDENCE, true));
    m.insert("and", (2, true));
    m.insert("or", (1, true));
    m
});

fn expression(i: &str) -> IResult<&str, ast::Expression, nom::error::Error<&str>> {
    let (i1, expr) = parse_expression_at_precedence(i, 1, &PRECEDENCE_TABLE)?;
    // Atoms historically consumed trailing whitespace, but CAST/CASE and
    // postfix forms such as IN do not. Normalize at the expression boundary
    // so the next SQL clause sees its keyword consistently for every shape.
    let (i1, _) = ws0(i1)?;
    Ok((i1, expr))
}

fn func_arg_expression(i: &str) -> IResult<&str, ast::SelectExpression, nom::error::Error<&str>> {
    preceded(
        ws0,
        alt((
            map(char('*'), |_| ast::SelectExpression::Star),
            map(
                pair(
                    expression,
                    opt(preceded(tuple((ws0, tag_no_case("as"), ws1)), identifier)),
                ),
                |(e, name_opt)| ast::SelectExpression::Expression(Box::new(e), name_opt.map(|s| s.to_string())),
            ),
        )),
    )(i)
}

fn func_arg_list(i: &str) -> IResult<&str, Vec<SelectExpression>, nom::error::Error<&str>> {
    terminated(separated_list0(preceded(ws0, char(',')), func_arg_expression), ws0)(i)
}

fn select_expression(i: &str) -> IResult<&str, ast::SelectExpression, nom::error::Error<&str>> {
    let (i, _) = ws0(i)?;
    if let Ok((rest, _)) = char::<_, nom::error::Error<&str>>('*')(i) {
        return Ok((rest, ast::SelectExpression::Star));
    }
    let (i1, expr) = parse_expression_at_precedence(i, 1, &PRECEDENCE_TABLE)?;
    let consumed = &i[..i.len() - i1.len()];
    let had_ws_before = consumed.ends_with(|c: char| c.is_whitespace())
        || consumed.ends_with("*/")
        || i1.starts_with(|c: char| c.is_whitespace())
        || i1.starts_with("--")
        || i1.starts_with("/*");
    let (i2, _) = ws0(i1)?;
    match preceded(tuple((tag_no_case("as"), ws1)), identifier)(i2) {
        Ok((rest, alias)) => {
            return Ok((
                rest,
                ast::SelectExpression::Expression(Box::new(expr), Some(alias.to_string())),
            ));
        }
        Err(nom::Err::Failure(e)) => return Err(nom::Err::Failure(e)),
        Err(nom::Err::Incomplete(n)) => return Err(nom::Err::Incomplete(n)),
        Err(nom::Err::Error(_)) => {}
    }
    if had_ws_before {
        if let Ok((rest, alias)) = non_keyword_table_alias(i2) {
            return Ok((
                rest,
                ast::SelectExpression::Expression(Box::new(expr), Some(alias.to_string())),
            ));
        }
    }
    Ok((i2, ast::SelectExpression::Expression(Box::new(expr), None)))
}

fn select_expression_list(i: &str) -> IResult<&str, Vec<SelectExpression>, nom::error::Error<&str>> {
    context(
        "select_expression_list",
        terminated(separated_list0(preceded(ws0, char(',')), select_expression), ws0),
    )(i)
}

fn where_expression(i: &str) -> IResult<&str, ast::WhereExpression, nom::error::Error<&str>> {
    map(
        preceded(tuple((ws0, tag_no_case("where"), keyword_boundary, ws0)), expression),
        ast::WhereExpression::new,
    )(i)
}

fn column_reference(i: &str) -> IResult<&str, ast::GroupByReference, nom::error::Error<&str>> {
    map(
        tuple((
            expression,
            opt(preceded(tuple((ws0, tag_no_case("as"), ws1)), identifier)),
        )),
        |(column_expr, as_clause)| ast::GroupByReference::new(column_expr, as_clause.map(|s| s.to_string())),
    )(i)
}

fn column_expression_list(i: &str) -> IResult<&str, Vec<ast::GroupByReference>, nom::error::Error<&str>> {
    context(
        "column_expression_list",
        terminated(
            separated_list1(preceded(ws0, char(',')), preceded(ws0, column_reference)),
            ws0,
        ),
    )(i)
}

fn path_bracket(i: &str) -> IResult<&str, usize, nom::error::Error<&str>> {
    delimited(tag("["), map_res(digit1, |s: &str| s.parse::<usize>()), tag("]"))(i)
}

fn path_bracket_string(i: &str) -> IResult<&str, String, nom::error::Error<&str>> {
    delimited(
        tuple((tag("["), ws0)),
        alt((
            single_quote_string_literal,
            preceded(
                char('"'),
                cut(terminated(string_literal_interior("\"", "\"\""), char('"'))),
            ),
        )),
        tuple((ws0, tag("]"))),
    )(i)
}

/// Parse a bracket suffix: `[*]`, `[<non-negative integer>]`, or `['attr']`/`["attr"]`.
fn path_bracket_or_wildcard(i: &str) -> IResult<&str, PathSegment, nom::error::Error<&str>> {
    alt((
        map(tag("[*]"), |_| PathSegment::Wildcard),
        map(path_bracket, |idx| PathSegment::ArrayIndex(String::new(), idx)),
        map(path_bracket_string, PathSegment::AttrName),
    ))(i)
}

/// A trailing segment after the first identifier:
/// - `.<identifier>` (possibly followed by `[<index>]`, `[*]`, or `['attr']`)
/// - `.*` (wildcard attr)
/// - `[<index>]`, `[*]`, or `['attr']`
enum TrailingSegment {
    DotAttr(String, Option<PathSegment>), // .attr possibly followed by bracket
    DotWildcardAttr,                      // .*
    Bracket(PathSegment),                 // [index], [*], or ['attr']
}

fn trailing_dot_wildcard_attr(i: &str) -> IResult<&str, TrailingSegment, nom::error::Error<&str>> {
    map(tag(".*"), |_| TrailingSegment::DotWildcardAttr)(i)
}

fn trailing_dot_attr(i: &str) -> IResult<&str, TrailingSegment, nom::error::Error<&str>> {
    map(
        pair(preceded(char('.'), identifier), opt(path_bracket_or_wildcard)),
        |(name, bracket)| TrailingSegment::DotAttr(name.to_string(), bracket),
    )(i)
}

fn trailing_bracket(i: &str) -> IResult<&str, TrailingSegment, nom::error::Error<&str>> {
    map(path_bracket_or_wildcard, TrailingSegment::Bracket)(i)
}

fn path_expr(i: &str) -> IResult<&str, PathExpr, nom::error::Error<&str>> {
    let (rest, (first_id, first_bracket, trailing)) = terminated(
        tuple((
            identifier,
            opt(path_bracket_or_wildcard),
            many0(alt((trailing_dot_wildcard_attr, trailing_dot_attr, trailing_bracket))),
        )),
        not(char('(')),
    )(i)?;

    let mut segments = Vec::new();

    // First segment
    match first_bracket {
        Some(PathSegment::ArrayIndex(_, idx)) => {
            segments.push(PathSegment::ArrayIndex(first_id.to_string(), idx));
        }
        Some(PathSegment::Wildcard) => {
            segments.push(PathSegment::AttrName(first_id.to_string()));
            segments.push(PathSegment::Wildcard);
        }
        Some(PathSegment::AttrName(attr)) => {
            segments.push(PathSegment::AttrName(first_id.to_string()));
            segments.push(PathSegment::AttrName(attr));
        }
        Some(PathSegment::WildcardAttr | PathSegment::Hidden(_)) => unreachable!(),
        None => {
            segments.push(PathSegment::AttrName(first_id.to_string()));
        }
    }

    // Trailing segments
    for seg in trailing {
        match seg {
            TrailingSegment::DotWildcardAttr => {
                segments.push(PathSegment::WildcardAttr);
            }
            TrailingSegment::DotAttr(name, bracket) => match bracket {
                Some(PathSegment::ArrayIndex(_, idx)) => {
                    segments.push(PathSegment::ArrayIndex(name, idx));
                }
                Some(PathSegment::Wildcard) => {
                    segments.push(PathSegment::AttrName(name));
                    segments.push(PathSegment::Wildcard);
                }
                Some(PathSegment::AttrName(attr)) => {
                    segments.push(PathSegment::AttrName(name));
                    segments.push(PathSegment::AttrName(attr));
                }
                Some(PathSegment::WildcardAttr | PathSegment::Hidden(_)) => unreachable!(),
                None => {
                    segments.push(PathSegment::AttrName(name));
                }
            },
            TrailingSegment::Bracket(b) => match b {
                PathSegment::ArrayIndex(_, idx) => {
                    // Attach to previous AttrName if possible
                    if let Some(last) = segments.last_mut() {
                        if let PathSegment::AttrName(name) = last {
                            let name = name.clone();
                            *last = PathSegment::ArrayIndex(name, idx);
                        } else {
                            segments.push(PathSegment::ArrayIndex(String::new(), idx));
                        }
                    }
                }
                PathSegment::Wildcard => {
                    segments.push(PathSegment::Wildcard);
                }
                PathSegment::AttrName(attr) => {
                    segments.push(PathSegment::AttrName(attr));
                }
                PathSegment::WildcardAttr | PathSegment::Hidden(_) => unreachable!(),
            },
        }
    }

    Ok((rest, PathExpr::new(segments)))
}

/// Parse an implicit table alias (omitting `AS`, e.g. `FROM it a`) without consuming
/// SQL clause/join keywords or raising a hard `Failure` when followed by a clause keyword.
fn non_keyword_table_alias(input: &str) -> IResult<&str, &str, nom::error::Error<&str>> {
    let (rest, ident) = scan_raw_ident(input)?;
    if is_invalid_ident_shape(ident) || classify_keyword(ident).is_some() {
        Err(nom::Err::Error(nom::error::Error::new(
            input,
            nom::error::ErrorKind::Alpha,
        )))
    } else {
        Ok((rest, ident))
    }
}

fn table_reference_alias(i: &str) -> IResult<&str, Option<&str>, nom::error::Error<&str>> {
    opt(alt((
        preceded(tuple((ws0, tag_no_case("as"), ws1)), identifier),
        preceded(ws1, non_keyword_table_alias),
    )))(i)
}

fn derived_table_reference(i: &str) -> IResult<&str, ast::TableReference, nom::error::Error<&str>> {
    let (i, _) = char('(')(i)?;
    let (i, _) = ws0(i)?;
    let (i, sub) = query_inner(i)?;
    let (i, _) = ws0(i)?;
    let (i, _) = char(')')(i)?;
    let (i, as_clause) = table_reference_alias(i)?;
    Ok((i, ast::TableReference::new_subquery(sub, as_clause.map(str::to_string))))
}

fn table_reference(i: &str) -> IResult<&str, ast::TableReference, nom::error::Error<&str>> {
    alt((
        derived_table_reference,
        map(
            tuple((
                path_expr,
                table_reference_alias,
                opt(preceded(tuple((ws0, tag_no_case("at"), ws1)), identifier)),
            )),
            |(path_expr, as_clause, at_clause)| {
                ast::TableReference::new(
                    path_expr,
                    as_clause.map(|s| s.to_string()),
                    at_clause.map(|s| s.to_string()),
                )
            },
        ),
    ))(i)
}

type ParsedJoin = (JoinType, ast::TableReference, Option<ast::Expression>, Vec<String>);

fn join_on_or_using(i: &str) -> IResult<&str, (Option<ast::Expression>, Vec<String>), nom::error::Error<&str>> {
    alt((
        map(
            preceded(tuple((tag_no_case("on"), keyword_boundary, ws0)), expression),
            |cond| (Some(cond), Vec::new()),
        ),
        map(
            preceded(
                tuple((tag_no_case("using"), keyword_boundary, ws0)),
                delimited(
                    tuple((char('('), ws0)),
                    separated_list1(delimited(ws0, char(','), ws0), map(identifier, str::to_string)),
                    tuple((ws0, char(')'))),
                ),
            ),
            |cols| (None, cols),
        ),
    ))(i)
}

/// Parse `[LEFT|RIGHT|FULL [OUTER] | [INNER]] JOIN <table_ref> (ON <expr> | USING (<col>, ...))`.
fn qualified_join_clause(i: &str) -> IResult<&str, ParsedJoin, nom::error::Error<&str>> {
    let (i, _) = ws0(i)?;
    let (i, join_type) = alt((
        map(
            tuple((
                tag_no_case("left"),
                ws1,
                opt(terminated(tag_no_case("outer"), ws1)),
                tag_no_case("join"),
                keyword_boundary,
            )),
            |_| JoinType::Left,
        ),
        map(
            tuple((
                tag_no_case("right"),
                ws1,
                opt(terminated(tag_no_case("outer"), ws1)),
                tag_no_case("join"),
                keyword_boundary,
            )),
            |_| JoinType::Right,
        ),
        map(
            tuple((
                tag_no_case("full"),
                ws1,
                opt(terminated(tag_no_case("outer"), ws1)),
                tag_no_case("join"),
                keyword_boundary,
            )),
            |_| JoinType::Full,
        ),
        map(
            tuple((
                opt(terminated(tag_no_case("inner"), ws1)),
                tag_no_case("join"),
                keyword_boundary,
            )),
            |_| JoinType::Inner,
        ),
    ))(i)?;
    let (i, _) = ws0(i)?;
    let (i, right_ref) = table_reference(i)?;
    let (i, _) = ws0(i)?;
    let (i, (on_condition, using_columns)) = join_on_or_using(i)?;

    Ok((i, (join_type, right_ref, on_condition, using_columns)))
}

/// Parse what stands between two commas of a `FROM`: a table and the tables joined to it, from left
/// to right. `chain` counts the joins of the whole `FROM`, whose plan is as deep as they are many.
fn joined_tables<'a>(i: &'a str, chain: &mut ChainGuard) -> IResult<&'a str, FromClause, nom::error::Error<&'a str>> {
    let cross_join = |i| {
        tuple((
            ws0,
            tag_no_case("cross"),
            ws1,
            tag_no_case("join"),
            keyword_boundary,
            ws0,
        ))(i)
    };
    let (mut i, first) = table_reference(i)?;
    let mut result = FromClause::Tables(vec![first]);
    loop {
        if let (next_i, Some(_)) = opt(cross_join)(i)? {
            chain.step(i)?;
            let (next_i, right) = table_reference(next_i)?;
            i = next_i;
            result = match result {
                FromClause::Tables(mut tables) => {
                    tables.push(right);
                    FromClause::Tables(tables)
                }
                left => FromClause::Join {
                    left: Box::new(left),
                    right,
                    join_type: JoinType::Cross,
                    condition: None,
                    using_columns: Vec::new(),
                },
            };
        } else if let (next_i, Some(join)) = opt(qualified_join_clause)(i)? {
            chain.step(i)?;
            i = next_i;
            let (join_type, right, condition, using_columns) = join;
            result = FromClause::Join {
                left: Box::new(result),
                right,
                join_type,
                condition,
                using_columns,
            };
        } else {
            return Ok((i, result));
        }
    }
}

fn having_expression(i: &str) -> IResult<&str, ast::WhereExpression, nom::error::Error<&str>> {
    map(
        preceded(tuple((ws0, tag_no_case("having"), keyword_boundary, ws0)), expression),
        ast::WhereExpression::new,
    )(i)
}

fn group_by_expression(i: &str) -> IResult<&str, ast::GroupByExpression, nom::error::Error<&str>> {
    map(
        preceded(
            tuple((ws0, tag_no_case("group"), ws1, tag_no_case("by"), keyword_boundary, ws0)),
            pair(
                column_expression_list,
                opt(preceded(
                    tuple((ws0, tag_no_case("group"), ws1, tag_no_case("as"), ws1)),
                    identifier,
                )),
            ),
        ),
        |(group_by_references, group_as_clause)| {
            ast::GroupByExpression::new(group_by_references, group_as_clause.map(|s| s.to_string()))
        },
    )(i)
}

fn limit_expression(i: &str) -> IResult<&str, ast::LimitExpression, nom::error::Error<&str>> {
    map_res(
        delimited(
            ws0,
            preceded(tuple((tag_no_case("limit"), ws1)), terminated(digit1, keyword_boundary)),
            ws0,
        ),
        |limit: &str| limit.parse::<u64>().map(ast::LimitExpression::new),
    )(i)
}

fn offset_expression(i: &str) -> IResult<&str, ast::OffsetExpression, nom::error::Error<&str>> {
    map_res(
        delimited(
            ws0,
            preceded(
                tuple((tag_no_case("offset"), ws1)),
                terminated(digit1, keyword_boundary),
            ),
            ws0,
        ),
        |offset: &str| offset.parse::<u64>().map(ast::OffsetExpression::new),
    )(i)
}

fn nulls_ordering(i: &str) -> IResult<&str, bool, nom::error::Error<&str>> {
    let (i, _) = ws0(i)?;
    let (i, _) = tag_no_case("nulls")(i)?;
    let (i, _) = ws1(i)?;
    alt((
        map(terminated(tag_no_case("first"), keyword_boundary), |_| true),
        map(terminated(tag_no_case("last"), keyword_boundary), |_| false),
    ))(i)
}

fn ordering_term(i: &str) -> IResult<&str, ast::OrderingTerm, nom::error::Error<&str>> {
    map(
        tuple((
            expression,
            opt(preceded(
                ws0,
                terminated(alt((tag_no_case("asc"), tag_no_case("desc"))), keyword_boundary),
            )),
            opt(nulls_ordering),
        )),
        |(expr, direction, nulls_first)| {
            let desc = direction.is_some_and(|d| d.eq_ignore_ascii_case("desc"));
            let ordering = match (desc, nulls_first) {
                (false, None | Some(false)) => ast::Ordering::Asc,
                (false, Some(true)) => ast::Ordering::AscNullsFirst,
                (true, None | Some(true)) => ast::Ordering::Desc,
                (true, Some(false)) => ast::Ordering::DescNullsLast,
            };
            ast::OrderingTerm { expr, ordering }
        },
    )(i)
}

fn order_by_clause(i: &str) -> IResult<&str, ast::OrderByExpression, nom::error::Error<&str>> {
    map(
        preceded(
            tuple((ws0, tag_no_case("order"), ws1, tag_no_case("by"), keyword_boundary, ws0)),
            terminated(separated_list1(delimited(ws0, char(','), ws0), ordering_term), ws0),
        ),
        ast::OrderByExpression::new,
    )(i)
}

fn from_clause(i: &str) -> IResult<&str, FromClause, nom::error::Error<&str>> {
    let (i, _) = ws0(i)?;
    let (i, _) = tag_no_case("from")(i)?;
    let (i, _) = keyword_boundary(i)?;
    let (i, _) = ws0(i)?;
    // Bounded by `ChainGuard` (`MAX_CHAIN_LENGTH`), so that a pathological chain of joins fails cleanly.
    let mut chain = ChainGuard::new();
    let (mut i, mut from) = joined_tables(i, &mut chain)?;
    while let (next_i, Some(_)) = opt(tuple((ws0, char(','), ws0)))(i)? {
        chain.step(i)?;
        let (next_i, operand) = joined_tables(next_i, &mut chain)?;
        i = next_i;
        from = match (from, operand) {
            // Without a condition, it makes no difference which of the tables are joined first.
            (FromClause::Tables(mut tables), FromClause::Tables(more)) => {
                tables.extend(more);
                FromClause::Tables(tables)
            }
            (FromClause::Comma(mut operands), operand) => {
                operands.push(operand);
                FromClause::Comma(operands)
            }
            (first, second) => FromClause::Comma(vec![first, second]),
        };
    }
    let (i, _) = ws0(i)?;
    Ok((i, from))
}

fn cast_expression(i: &str) -> IResult<&str, ast::Expression, nom::error::Error<&str>> {
    let (i, _) = ws0(i)?;
    let position = Position::of(i);
    let (i, _) = tag_no_case("cast")(i)?;
    let (i, _) = ws0(i)?;
    let (i, _) = tag("(")(i)?;
    let (i, _) = ws0(i)?;
    let (i, expr) = expression(i)?;
    let (i, _) = ws0(i)?;
    let (i, _) = tag_no_case("as")(i)?;
    let (i, _) = ws1(i)?;
    let (i, cast_type) = alt((
        map(tag_no_case("integer"), |_| ast::CastType::Int),
        map(tag_no_case("int"), |_| ast::CastType::Int),
        map(tag_no_case("float"), |_| ast::CastType::Float),
        map(tag_no_case("varchar"), |_| ast::CastType::Varchar),
        map(tag_no_case("string"), |_| ast::CastType::Varchar),
        map(tag_no_case("boolean"), |_| ast::CastType::Boolean),
        map(tag_no_case("bool"), |_| ast::CastType::Boolean),
        map(tag_no_case("timestamp"), |_| ast::CastType::Timestamp),
        // `typeof` names a timestamp `datetime`.
        map(tag_no_case("datetime"), |_| ast::CastType::Timestamp),
    ))(i)?;
    let (i, _) = ws0(i)?;
    let (i, _) = tag(")")(i)?;
    Ok((i, ast::Expression::Cast(Box::new(expr), cast_type, position)))
}

fn exists_expression(i: &str) -> IResult<&str, ast::Expression, nom::error::Error<&str>> {
    let (i, _) = ws0(i)?;
    let (i, _) = tag_no_case("exists")(i)?;
    let (i, _) = ws0(i)?;
    let (i, _) = tag("(")(i)?;
    let (i, _) = ws0(i)?;
    let (i, q) = query_inner(i)?;
    let (i, _) = ws0(i)?;
    let (i, _) = tag(")")(i)?;
    Ok((i, ast::Expression::Exists(Box::new(q))))
}

fn parse_expression_atom(i: &str) -> IResult<&str, ast::Expression, nom::error::Error<&str>> {
    alt((
        preceded(ws0, map(case_when_expression, ast::Expression::CaseWhenExpression)),
        cast_expression,
        exists_expression,
        factor,
    ))(i)
}

/// The precedence of `=` and `!=`, which bind looser than `<`, `<=`, `>`, `>=` (as in
/// partiql-lang-rust and SQLite), so `flag = status >= 500` is `flag = (status >= 500)` and
/// `x > 0 = y > 0` is `(x > 0) = (y > 0)`.
const EQUALITY_PRECEDENCE: u32 = 3;

/// The precedence of `<`, `<=`, `>` and `>=`.
const RELATIONAL_PRECEDENCE: u32 = 4;

/// The precedence of the postfix predicates IS, LIKE, IN and BETWEEN: below arithmetic, so
/// `a + b IS NULL` is `(a + b) IS NULL`, and above the comparisons, so `flag = x IN (1, 2)` is
/// `flag = (x IN (1, 2))` as it always was. Left-associative. A LIKE pattern and the bounds of
/// BETWEEN are parsed one level higher, as arithmetic expressions.
const PREDICATE_PRECEDENCE: u32 = 5;

/// The precedence at which a prefix `NOT` takes its operand: a whole comparison, above AND and
/// OR, so that `NOT a = b` is `NOT (a = b)` and `NOT a AND b` is `(NOT a) AND b`, as in SQL.
const NOT_PRECEDENCE: u32 = EQUALITY_PRECEDENCE;

/// The precedence of prefix unary `-` and `+`: tighter than `*`, `/` and `%` (precedence 7),
/// so `-a * b` is `(-a) * b` and `a * -b` is `a * (-b)`.
const UNARY_PRECEDENCE: u32 = 8;

/// The keyword `NOT` as a prefix operator (not the `NOT` of `NOT LIKE`, `NOT IN`, `NOT BETWEEN`
/// or `IS NOT`, which follow an operand and are parsed as postfix forms).
fn prefix_not(i: &str) -> IResult<&str, (), nom::error::Error<&str>> {
    map(preceded(ws0, terminated(tag_no_case("not"), keyword_boundary)), |_| ())(i)
}

/// Prefix unary `-` or `+`, deferring `-<digits>` / `-.<digits>` to `parse_expression_atom` so
/// signed numeric literals (including `-9223372036854775808` = `i64::MIN`) parse directly as values.
fn prefix_sign(i: &str) -> IResult<&str, ast::UnaryOperator, nom::error::Error<&str>> {
    let (rest, ()) = ws0(i)?;
    let bytes = rest.as_bytes();
    match bytes.first().copied() {
        Some(b'-') => {
            if matches!(bytes.get(1), Some(b'0'..=b'9' | b'.')) {
                return Err(nom::Err::Error(Error::new(i, ErrorKind::Tag)));
            }
            Ok((&rest[1..], ast::UnaryOperator::Negate))
        }
        Some(b'+') => Ok((&rest[1..], ast::UnaryOperator::Plus)),
        _ => Err(nom::Err::Error(Error::new(i, ErrorKind::Tag))),
    }
}

fn parse_expression_op(i: &str) -> IResult<&str, &str, nom::error::Error<&str>> {
    let symbolic: IResult<&str, &str, Error<&str>> = alt((
        tag("||"),
        tag("+"),
        tag("-"),
        tag("*"),
        tag("/"),
        tag("%"),
        tag("="),
        tag("!="),
        tag("<>"),
        tag(">="),
        tag("<="),
        tag(">"),
        tag("<"),
    ))(i);
    if let Ok(result) = symbolic {
        return Ok(result);
    }

    for keyword in ["and", "or"] {
        if let Ok((remaining, operator)) = tag_no_case::<&str, &str, Error<&str>>(keyword)(i) {
            if !remaining.starts_with(|ch: char| ch.is_alphanumeric() || ch == '_') {
                return Ok((remaining, operator));
            }
        }
    }

    Err(nom::Err::Error(Error::new(i, ErrorKind::Tag)))
}

fn parse_postfix_is(input: &str, expr: ast::Expression) -> IResult<&str, ast::Expression, nom::error::Error<&str>> {
    let i = ws0(input)?.0;
    if let Ok((i, _)) = tag_no_case::<&str, &str, nom::error::Error<&str>>("is")(i) {
        if let Ok((i, _)) = ws1(i) {
            if let Ok((i, _)) = tag_no_case::<&str, &str, nom::error::Error<&str>>("not")(i) {
                if let Ok((i, _)) = ws1(i) {
                    if let Ok((i, _)) = terminated(tag_no_case("null"), keyword_boundary)(i) {
                        return Ok((i, ast::Expression::IsNotNull(Box::new(expr))));
                    }
                    if let Ok((i, _)) = terminated(tag_no_case("missing"), keyword_boundary)(i) {
                        return Ok((i, ast::Expression::IsNotMissing(Box::new(expr))));
                    }
                }
            }
            if let Ok((i, _)) = terminated(tag_no_case("null"), keyword_boundary)(i) {
                return Ok((i, ast::Expression::IsNull(Box::new(expr))));
            }
            if let Ok((i, _)) = terminated(tag_no_case("missing"), keyword_boundary)(i) {
                return Ok((i, ast::Expression::IsMissing(Box::new(expr))));
            }
        }
    }
    Ok((input, expr))
}

/// The pattern of LIKE and the bounds of BETWEEN: an arithmetic expression, which stops before
/// a comparison, a predicate and the AND that separates the bounds.
fn parse_predicate_operand<'a>(
    i: &'a str,
    precedence_table: &HashMap<&str, (u32, bool)>,
) -> IResult<&'a str, ast::Expression, nom::error::Error<&'a str>> {
    parse_expression_at_precedence(i, PREDICATE_PRECEDENCE + 1, precedence_table)
}

fn parse_postfix_like<'a>(
    input: &'a str,
    expr: ast::Expression,
    precedence_table: &HashMap<&str, (u32, bool)>,
) -> IResult<&'a str, ast::Expression, nom::error::Error<&'a str>> {
    let i = ws0(input)?.0;
    let position = Position::of(i);
    // Check for NOT LIKE / NOT ILIKE first (before LIKE / ILIKE)
    if let Ok((i, _)) = tag_no_case::<&str, &str, nom::error::Error<&str>>("not")(i) {
        if let Ok((i, _)) = ws1(i) {
            if let Ok((i, _)) = tag_no_case::<&str, &str, nom::error::Error<&str>>("ilike")(i) {
                let (i, _) = keyword_boundary(i)?;
                let (i, _) = ws0(i)?;
                let (i, pattern) = parse_predicate_operand(i, precedence_table)?;
                return Ok((
                    i,
                    ast::Expression::NotILike(Box::new(expr), Box::new(pattern), position),
                ));
            }
            if let Ok((i, _)) = tag_no_case::<&str, &str, nom::error::Error<&str>>("like")(i) {
                let (i, _) = keyword_boundary(i)?;
                let (i, _) = ws0(i)?;
                let (i, pattern) = parse_predicate_operand(i, precedence_table)?;
                return Ok((i, ast::Expression::NotLike(Box::new(expr), Box::new(pattern), position)));
            }
        }
    }
    if let Ok((i, _)) = tag_no_case::<&str, &str, nom::error::Error<&str>>("ilike")(i) {
        let (i, _) = keyword_boundary(i)?;
        let (i, _) = ws0(i)?;
        let (i, pattern) = parse_predicate_operand(i, precedence_table)?;
        return Ok((i, ast::Expression::ILike(Box::new(expr), Box::new(pattern), position)));
    }
    if let Ok((i, _)) = tag_no_case::<&str, &str, nom::error::Error<&str>>("like")(i) {
        let (i, _) = keyword_boundary(i)?;
        let (i, _) = ws0(i)?;
        let (i, pattern) = parse_predicate_operand(i, precedence_table)?;
        return Ok((i, ast::Expression::Like(Box::new(expr), Box::new(pattern), position)));
    }
    Ok((input, expr))
}

fn parse_postfix_in<'a>(
    input: &'a str,
    expr: ast::Expression,
) -> IResult<&'a str, ast::Expression, nom::error::Error<&'a str>> {
    let i = ws0(input)?.0;
    let position = Position::of(i);
    // Check NOT IN first
    let (i, negated) = if let Ok((i2, _)) = tag_no_case::<&str, &str, nom::error::Error<&str>>("not")(i) {
        if let Ok((i3, _)) = ws1(i2) {
            if let Ok((i4, _)) = tag_no_case::<&str, &str, nom::error::Error<&str>>("in")(i3) {
                // Ensure "in" is not a prefix of another keyword (e.g., "intersect")
                if i4.starts_with(|c: char| c.is_alphanumeric() || c == '_') {
                    return Ok((input, expr));
                }
                (i4, true)
            } else {
                return Ok((input, expr));
            }
        } else {
            return Ok((input, expr));
        }
    } else if let Ok((i2, _)) = tag_no_case::<&str, &str, nom::error::Error<&str>>("in")(i) {
        // Ensure "in" is not a prefix of another keyword (e.g., "intersect")
        if i2.starts_with(|c: char| c.is_alphanumeric() || c == '_') {
            return Ok((input, expr));
        }
        (i2, false)
    } else {
        return Ok((input, expr));
    };

    let (i, _) = ws0(i)?;
    let (i, _) = tag("(")(i)?;
    let (i, _) = ws0(i)?;
    // Left-factored subquery (`IN (SELECT ...)` / `IN (WITH ...)`) vs expression list so
    // `IN ((SELECT ...), 1)` parses the inner expression only once.
    if starts_with_query_keyword(i) {
        let (i_sub, q) = query_inner(i).map_err(|e| match e {
            nom::Err::Error(err) => nom::Err::Failure(err),
            other => other,
        })?;
        let (i_end, _) = preceded(ws0, tag(")"))(i_sub).map_err(|e| match e {
            nom::Err::Error(err) => nom::Err::Failure(err),
            other => other,
        })?;
        return if negated {
            Ok((
                i_end,
                ast::Expression::NotInSubquery(Box::new(expr), Box::new(q), position),
            ))
        } else {
            Ok((
                i_end,
                ast::Expression::InSubquery(Box::new(expr), Box::new(q), position),
            ))
        };
    }
    let (i, first) = expression(i)?;
    let (i, first) = if let ast::Expression::Subquery(q, first_position) = first {
        let (i_tail, q) = query_tail_with_intersect(i, *q, true)?;
        let (i_ws, _) = ws0(i_tail)?;
        if let Ok((i_end, _)) = tag::<&str, &str, nom::error::Error<&str>>(")")(i_ws) {
            return if negated {
                Ok((
                    i_end,
                    ast::Expression::NotInSubquery(Box::new(expr), Box::new(q), position),
                ))
            } else {
                Ok((
                    i_end,
                    ast::Expression::InSubquery(Box::new(expr), Box::new(q), position),
                ))
            };
        }
        if i_tail.len() != i.len() {
            return Err(nom::Err::Error(Error::new(i_ws, ErrorKind::Tag)));
        }
        (i_ws, ast::Expression::Subquery(Box::new(q), first_position))
    } else {
        (i, first)
    };
    let (i, rest) = many0(|i: &'a str| {
        let (i, _) = ws0(i)?;
        let (i, _) = tag(",")(i)?;
        let (i, _) = ws0(i)?;
        expression(i)
    })(i)?;
    let (i, _) = ws0(i)?;
    let (i, _) = tag(")")(i)?;

    let mut list = vec![first];
    list.extend(rest);

    if negated {
        Ok((i, ast::Expression::NotIn(Box::new(expr), list)))
    } else {
        Ok((i, ast::Expression::In(Box::new(expr), list)))
    }
}

fn parse_postfix_between<'a>(
    input: &'a str,
    expr: ast::Expression,
    precedence_table: &HashMap<&str, (u32, bool)>,
) -> IResult<&'a str, ast::Expression, nom::error::Error<&'a str>> {
    let i = ws0(input)?.0;
    let position = Position::of(i);
    // Check for NOT BETWEEN first
    if let Ok((i, _)) = tag_no_case::<&str, &str, nom::error::Error<&str>>("not")(i) {
        if let Ok((i, _)) = ws1(i) {
            if let Ok((i, _)) = tag_no_case::<&str, &str, nom::error::Error<&str>>("between")(i) {
                let (i, _) = keyword_boundary(i)?;
                let (i, _) = ws0(i)?;
                let (i, lo) = parse_predicate_operand(i, precedence_table)?;
                let (i, _) = ws0(i)?;
                let (i, _) = terminated(tag_no_case("and"), keyword_boundary)(i)?;
                let (i, _) = ws0(i)?;
                let (i, hi) = parse_predicate_operand(i, precedence_table)?;
                return Ok((
                    i,
                    ast::Expression::NotBetween(Box::new(expr), Box::new(lo), Box::new(hi), position),
                ));
            }
        }
    }
    if let Ok((i, _)) = tag_no_case::<&str, &str, nom::error::Error<&str>>("between")(i) {
        let (i, _) = keyword_boundary(i)?;
        let (i, _) = ws0(i)?;
        let (i, lo) = parse_predicate_operand(i, precedence_table)?;
        let (i, _) = ws0(i)?;
        let (i, _) = terminated(tag_no_case("and"), keyword_boundary)(i)?;
        let (i, _) = ws0(i)?;
        let (i, hi) = parse_predicate_operand(i, precedence_table)?;
        return Ok((
            i,
            ast::Expression::Between(Box::new(expr), Box::new(lo), Box::new(hi), position),
        ));
    }
    Ok((input, expr))
}

/// The postfix predicates IS [NOT] NULL/MISSING, [NOT] LIKE, [NOT] IN and [NOT] BETWEEN
/// applied to `expr`; the input is returned unchanged if none follows.
fn parse_postfix_predicates<'a>(
    input: &'a str,
    expr: ast::Expression,
    precedence_table: &HashMap<&str, (u32, bool)>,
) -> IResult<&'a str, ast::Expression, nom::error::Error<&'a str>> {
    let (i, expr) = parse_postfix_is(input, expr)?;
    let (i, expr) = parse_postfix_like(i, expr, precedence_table)?;
    let (i, expr) = parse_postfix_in(i, expr)?;
    parse_postfix_between(i, expr, precedence_table)
}

fn parse_expression_at_precedence<'a>(
    i0: &'a str,
    current_precedence: u32,
    precedence_table: &HashMap<&str, (u32, bool)>,
) -> IResult<&'a str, ast::Expression, nom::error::Error<&'a str>> {
    let _depth = DepthGuard::enter(i0)?;
    let (mut i1, mut expr) = if let Ok((rest, ())) = prefix_not(i0) {
        let (rest, operand) =
            parse_expression_at_precedence(rest, NOT_PRECEDENCE.max(current_precedence), precedence_table)?;
        (
            rest,
            ast::Expression::UnaryOperator(ast::UnaryOperator::Not, Box::new(operand), Position::UNKNOWN),
        )
    } else if let Ok((rest, op)) = prefix_sign(i0) {
        let (rest, operand) =
            parse_expression_at_precedence(rest, UNARY_PRECEDENCE.max(current_precedence), precedence_table)?;
        (
            rest,
            ast::Expression::UnaryOperator(op, Box::new(operand), Position::of(ws0(i0)?.0)),
        )
    } else {
        parse_expression_atom(i0)?
    };
    let mut chain = ChainGuard::new();
    let mut logical_run: Option<(ast::BinaryOperator, Vec<Option<ast::Expression>>)> = None;
    loop {
        let operator = ws0(i1).and_then(|(at, ())| parse_expression_op(at).map(|parsed| (Position::of(at), parsed)));
        if let Ok((position, (i2, op))) = operator {
            let (op_precedence, op_left_associative) = match precedence_table.get(op) {
                Some(&v) => v,
                None => {
                    // Handle case-insensitive keywords (AND, OR, etc.)
                    let lowered = op.to_ascii_lowercase();
                    *precedence_table.get(lowered.as_str()).unwrap()
                }
            };

            if op_precedence < current_precedence {
                break;
            }

            let op_enum = ast::BinaryOperator::from_str(op).unwrap();
            let is_logical = matches!(op_enum, ast::BinaryOperator::And | ast::BinaryOperator::Or);
            if !is_logical {
                chain.step(i1)?;
            }
            let (i3, b) = if op_left_associative {
                parse_expression_at_precedence(i2, op_precedence + 1, precedence_table)?
            } else {
                parse_expression_at_precedence(i2, op_precedence, precedence_table)?
            };

            if is_logical {
                match &mut logical_run {
                    Some((run_op, terms)) if *run_op == op_enum => {
                        if terms.len() >= MAX_LOGICAL_CHAIN_LENGTH {
                            LAST_LIMIT_KIND.with(|k| k.set(Some(ParseLimitKind::ChainLength)));
                            return Err(nom::Err::Failure(Error::new(i1, ErrorKind::TooLarge)));
                        }
                        terms.push(Some(b));
                    }
                    _ => {
                        if let Some((prev_op, mut prev_terms)) = logical_run.take() {
                            expr = fold_balanced(prev_op, &mut prev_terms);
                        }
                        let lhs = std::mem::replace(&mut expr, ast::Expression::Value(ast::Value::Boolean(false)));
                        logical_run = Some((op_enum, vec![Some(lhs), Some(b)]));
                    }
                }
            } else {
                if let Some((prev_op, mut prev_terms)) = logical_run.take() {
                    expr = fold_balanced(prev_op, &mut prev_terms);
                }
                expr = ast::Expression::BinaryOperator(op_enum, Box::new(expr), Box::new(b), position);
            }

            i1 = i3;
        } else if current_precedence <= PREDICATE_PRECEDENCE {
            if let Some((prev_op, mut prev_terms)) = logical_run.take() {
                expr = fold_balanced(prev_op, &mut prev_terms);
            }
            // A postfix predicate applies to the whole operand parsed so far, which binds at
            // least as tightly: `a + b IS NULL` is `(a + b) IS NULL`, while the right operand of
            // a comparison takes it first, so `a = b IS NULL` is `a = (b IS NULL)`.
            let (i2, predicate) = parse_postfix_predicates(i1, expr, precedence_table)?;
            expr = predicate;
            if i2.len() == i1.len() {
                break;
            }
            chain.step(i1)?;
            i1 = i2;
        } else {
            break;
        }
    }
    if let Some((run_op, mut terms)) = logical_run {
        expr = fold_balanced(run_op, &mut terms);
    }

    Ok((i1, expr))
}

fn tuple_constructor_expression_term(i: &str) -> IResult<&str, (String, ast::Expression), nom::error::Error<&str>> {
    context(
        "tuple_constructor_expression_term",
        map(
            delimited(
                ws0,
                tuple((single_quote_string_literal, ws0, tag(":"), ws0, expression)),
                ws0,
            ),
            |(first, _, _, _, second)| (first, second),
        ),
    )(i)
}

fn tuple_constructor_expression_list(
    i: &str,
) -> IResult<&str, Vec<(String, ast::Expression)>, nom::error::Error<&str>> {
    context(
        "tuple_constructor_expression_list",
        terminated(
            separated_list0(preceded(ws0, char(',')), tuple_constructor_expression_term),
            ws0,
        ),
    )(i)
}

fn tuple_constructor(i: &str) -> IResult<&str, ast::TupleConstructor, nom::error::Error<&str>> {
    map(
        delimited(
            ws0,
            delimited(tag("{"), tuple_constructor_expression_list, tag("}")),
            ws0,
        ),
        |v| TupleConstructor { key_values: v },
    )(i)
}

fn array_constructor_expression_list(i: &str) -> IResult<&str, Vec<ast::Expression>, nom::error::Error<&str>> {
    context(
        "array_constructor_expression_list",
        terminated(separated_list0(preceded(ws0, char(',')), expression), ws0),
    )(i)
}

fn array_constructor(i: &str) -> IResult<&str, ast::ArrayConstructor, nom::error::Error<&str>> {
    map(
        delimited(
            ws0,
            delimited(tag("["), array_constructor_expression_list, tag("]")),
            ws0,
        ),
        |v| ArrayConstructor { values: v },
    )(i)
}

fn value_constructor(i: &str) -> IResult<&str, ast::SelectClause, nom::error::Error<&str>> {
    delimited(
        ws0,
        preceded(
            tuple((tag_no_case("value"), keyword_boundary, ws0)),
            alt((
                map(tuple_constructor, |v| {
                    ast::SelectClause::ValueConstructor(ast::ValueConstructor::TupleConstructor(v))
                }),
                map(array_constructor, |v| {
                    ast::SelectClause::ValueConstructor(ast::ValueConstructor::ArrayConstructor(v))
                }),
                map(expression, |v| {
                    ast::SelectClause::ValueConstructor(ast::ValueConstructor::Expression(v))
                }),
            )),
        ),
        ws0,
    )(i)
}

fn select_clause_expression_list(i: &str) -> IResult<&str, ast::SelectClause, nom::error::Error<&str>> {
    map(select_expression_list, SelectClause::SelectExpressions)(i)
}

fn select_core(i: &str) -> IResult<&str, ast::SelectStatement, nom::error::Error<&str>> {
    // Full SELECT recursion goes through query_inner -> set_op -> select_core -> from_clause ->
    // derived_table_reference (each carrying larger debug frames than bare expression parens).
    // Charge 3 depth units so nested SELECTs hit TooLarge well before any thread stack limit.
    let _depth = DepthGuard::enter_weight(i, 3)?;
    let (i, _) = ws0(i)?;
    let (i, _) = tag_no_case("select")(i)?;
    let (i, _) = keyword_boundary(i)?;
    let (i, _) = ws0(i)?;
    let (i, distinct) = opt(|i| {
        let (i, _) = tag_no_case("distinct")(i)?;
        let (i, _) = alt((ws1, map(peek(tag("(")), |_| ())))(i)?;
        Ok((i, true))
    })(i)?;
    let distinct = distinct.unwrap_or(false);

    let (i, select_clause) = alt((value_constructor, select_clause_expression_list))(i)?;
    let (i, from_cl) = from_clause(i)?;
    let (i, where_expr) = opt(where_expression)(i)?;
    let (i, group_by_expr) = opt(group_by_expression)(i)?;
    let (i, having_expr) = opt(having_expression)(i)?;

    Ok((
        i,
        ast::SelectStatement::new(
            distinct,
            select_clause,
            from_cl,
            where_expr,
            group_by_expr,
            having_expr,
            None,
            None,
        ),
    ))
}

type TrailingClauses = (
    Option<ast::OrderByExpression>,
    Option<ast::LimitExpression>,
    Option<ast::OffsetExpression>,
);

fn order_limit_offset(i: &str) -> IResult<&str, TrailingClauses, nom::error::Error<&str>> {
    let (i, order_by_expr) = opt(order_by_clause)(i)?;
    let (i, (limit_expr, offset_expr)) = match opt(limit_expression)(i)? {
        (i, Some(lim)) => {
            let (i, off) = opt(offset_expression)(i)?;
            (i, (Some(lim), off))
        }
        (i, None) => {
            let (i, off) = opt(offset_expression)(i)?;
            let (i, lim) = if off.is_some() {
                opt(limit_expression)(i)?
            } else {
                (i, None)
            };
            (i, (lim, off))
        }
    };
    Ok((i, (order_by_expr, limit_expr, offset_expr)))
}

#[cfg(test)]
pub(crate) fn select_query(i: &str) -> IResult<&str, ast::SelectStatement, nom::error::Error<&str>> {
    let _depth = DepthGuard::enter(i)?;
    let (i, mut stmt) = select_core(i)?;
    let (i, (order_by_expr, limit_expr, offset_expr)) = order_limit_offset(i)?;
    stmt.order_by_expr_opt = order_by_expr;
    stmt.limit_expr_opt = limit_expr;
    stmt.offset_expr_opt = offset_expr;
    Ok((i, stmt))
}

fn keyword_boundary(i: &str) -> IResult<&str, (), nom::error::Error<&str>> {
    not(satisfy(|c| c.is_alphanumeric() || c == '_'))(i)
}

fn intersect_operator(i: &str) -> IResult<&str, (ast::SetOperator, bool), nom::error::Error<&str>> {
    alt((
        map(
            tuple((tag_no_case("intersect"), ws1, tag_no_case("all"), keyword_boundary)),
            |_| (ast::SetOperator::Intersect, true),
        ),
        map(tuple((tag_no_case("intersect"), keyword_boundary)), |_| {
            (ast::SetOperator::Intersect, false)
        }),
    ))(i)
}

fn union_except_operator(i: &str) -> IResult<&str, (ast::SetOperator, bool), nom::error::Error<&str>> {
    alt((
        map(
            tuple((tag_no_case("union"), ws1, tag_no_case("all"), keyword_boundary)),
            |_| (ast::SetOperator::Union, true),
        ),
        map(tuple((tag_no_case("union"), keyword_boundary)), |_| {
            (ast::SetOperator::Union, false)
        }),
        map(
            tuple((tag_no_case("except"), ws1, tag_no_case("all"), keyword_boundary)),
            |_| (ast::SetOperator::Except, true),
        ),
        map(tuple((tag_no_case("except"), keyword_boundary)), |_| {
            (ast::SetOperator::Except, false)
        }),
    ))(i)
}

fn set_op_term(i: &str) -> IResult<&str, (ast::Query, bool), nom::error::Error<&str>> {
    let (i, _) = ws0(i)?;
    if let Ok((i_inner, _)) = char::<&str, nom::error::Error<&str>>('(')(i) {
        let (i_inner, _) = ws0(i_inner)?;
        let (i_inner, q) = query_inner(i_inner)?;
        let (i_inner, _) = ws0(i_inner)?;
        let (i_after, _) = char(')')(i_inner)?;
        Ok((i_after, (q, true)))
    } else {
        let (i_after, stmt) = select_core(i)?;
        Ok((i_after, (ast::Query::Select(Box::new(stmt)), false)))
    }
}

fn set_op_intersect_tail(
    mut remaining: &str,
    mut result: ast::Query,
    mut wrapped: bool,
) -> IResult<&str, (ast::Query, bool), nom::error::Error<&str>> {
    let mut chain = ChainGuard::new();
    loop {
        let (i2, _) = ws0(remaining)?;
        match intersect_operator(i2) {
            Ok((i3, (op, all))) => {
                chain.step(i2)?;
                let (i4, (right, _)) = set_op_term(i3)?;
                result = ast::Query::SetOp {
                    op,
                    all,
                    left: Box::new(result),
                    right: Box::new(right),
                };
                wrapped = true;
                remaining = i4;
            }
            Err(nom::Err::Failure(e)) => return Err(nom::Err::Failure(e)),
            Err(_) => break,
        }
    }
    Ok((remaining, (result, wrapped)))
}

fn set_op_intersect(i: &str) -> IResult<&str, (ast::Query, bool), nom::error::Error<&str>> {
    let (remaining, (result, wrapped)) = set_op_term(i)?;
    set_op_intersect_tail(remaining, result, wrapped)
}

fn cte_definition(i: &str) -> IResult<&str, ast::Cte, nom::error::Error<&str>> {
    let (i, _) = ws0(i)?;
    let (i, name) = identifier(i)?;
    let (i, _) = ws1(i)?;
    let (i, _) = tag_no_case("as")(i)?;
    let (i, _) = ws0(i)?;
    let (i, _) = tag("(")(i)?;
    let (i, _) = ws0(i)?;
    let (i, q) = query_inner(i)?;
    let (i, _) = ws0(i)?;
    let (i, _) = tag(")")(i)?;
    Ok((
        i,
        ast::Cte {
            name: name.to_string(),
            query: Box::new(q),
        },
    ))
}

fn with_clause(i: &str) -> IResult<&str, Vec<ast::Cte>, nom::error::Error<&str>> {
    let (i, _) = ws0(i)?;
    let (i, _) = tag_no_case("with")(i)?;
    let (i, _) = ws1(i)?;
    let (mut remaining, first) = cte_definition(i)?;
    let mut ctes = vec![first];
    let mut chain = ChainGuard::new();
    loop {
        let (i2, _) = ws0(remaining)?;
        let Ok((i3, _)) = char::<&str, nom::error::Error<&str>>(',')(i2) else {
            remaining = i2;
            break;
        };
        chain.step(i2)?;
        let (i4, _) = ws0(i3)?;
        let (i5, cte) = cte_definition(i4)?;
        ctes.push(cte);
        remaining = i5;
    }
    Ok((remaining, ctes))
}

fn query_tail_with_intersect(
    i: &str,
    result: ast::Query,
    wrapped: bool,
) -> IResult<&str, ast::Query, nom::error::Error<&str>> {
    let (mut remaining, (mut result, mut wrapped)) = set_op_intersect_tail(i, result, wrapped)?;

    // SQL precedence: INTERSECT binds tighter than UNION and EXCEPT (each level left-associative).
    let mut chain = ChainGuard::new();
    loop {
        let (i2, _) = ws0(remaining)?;
        match union_except_operator(i2) {
            Ok((i3, (op, all))) => {
                chain.step(i2)?;
                let (i4, (right, _)) = set_op_intersect(i3)?;
                result = ast::Query::SetOp {
                    op,
                    all,
                    left: Box::new(result),
                    right: Box::new(right),
                };
                wrapped = true;
                remaining = i4;
            }
            Err(nom::Err::Failure(e)) => return Err(nom::Err::Failure(e)),
            Err(_) => break,
        }
    }

    // Trailing ORDER BY / LIMIT / OFFSET apply to the entire query (not only the rightmost branch).
    let (remaining, (order_by, limit, offset)) = order_limit_offset(remaining)?;
    if order_by.is_some() || limit.is_some() || offset.is_some() {
        if !wrapped {
            if let ast::Query::Select(ref mut stmt) = result {
                stmt.order_by_expr_opt = order_by;
                stmt.limit_expr_opt = limit;
                stmt.offset_expr_opt = offset;
            }
        } else {
            result = ast::Query::Ordered {
                query: Box::new(result),
                order_by,
                limit,
                offset,
            };
        }
    }

    Ok((remaining, result))
}

fn query_inner(i: &str) -> IResult<&str, ast::Query, nom::error::Error<&str>> {
    let _depth = DepthGuard::enter(i)?;
    let (i, ctes_opt) = opt(with_clause)(i)?;
    let (i, (result, wrapped)) = set_op_term(i)?;
    let (remaining, mut result) = query_tail_with_intersect(i, result, wrapped)?;

    if let Some(ctes) = ctes_opt {
        result = ast::Query::With {
            ctes,
            body: Box::new(result),
        };
    }

    Ok((remaining, result))
}

pub(crate) fn query(i: &str) -> IResult<&str, ast::Query, nom::error::Error<&str>> {
    LAST_LIMIT_KIND.with(|k| k.set(None));
    let (i, _) = ws0(i)?;
    let (i, q) = query_inner(i)?;
    let (i, _) = ws0(i)?;
    let (i, _) = opt(char(';'))(i)?;
    let (i, _) = ws0(i)?;
    Ok((i, q))
}

#[cfg(test)]
#[path = "parser_tests.rs"]
mod test;
