//! The nom parser from query text to the AST (`ast::Query`).
//!
//! Expressions use precedence climbing: OR < AND < prefix NOT < `=`/`!=` < `<`/`<=`/`>`/`>=`
//! < the postfix predicates IS, LIKE, IN and BETWEEN < `+`/`-`/`||` < `*`/`/`, every level
//! left-associative. String literals are single- or double-quoted, with the quote written
//! twice inside (`'it''s'`) and no backslash escapes; keywords are case-insensitive. The
//! application rejects queries with unconsumed input.

use super::ast;
use ordered_float::OrderedFloat;
use std::str::FromStr;

use nom::{
    AsChar, IResult, InputTakeAtPosition,
    branch::alt,
    bytes::complete::{is_not, tag, tag_no_case},
    character::complete::{char, digit1, multispace0, multispace1, satisfy, space0, space1},
    combinator::{cut, map, map_res, not, opt, recognize},
    error::{Error, ErrorKind, context},
    multi::{fold_many0, many0, many1, separated_list0},
    sequence::{delimited, pair, preceded, terminated, tuple},
};

use crate::syntax::ast::{
    ArrayConstructor, FromClause, JoinType, PathExpr, PathSegment, SelectClause, SelectExpression, TupleConstructor,
};
use hashbrown::hash_map::HashMap;

fn case_when_branch(i: &str) -> IResult<&str, (ast::Expression, ast::Expression), nom::error::Error<&str>> {
    let (remaining_input, (_, condition, _, then_expr)) = tuple((
        tuple((multispace0, tag_no_case("when"), space1)),
        expression,
        tuple((multispace0, tag_no_case("then"), space1)),
        expression,
    ))(i)?;

    Ok((remaining_input, (condition, then_expr)))
}

fn case_when_expression(i: &str) -> IResult<&str, ast::CaseWhenExpression, nom::error::Error<&str>> {
    let (remaining_input, (_, branches, else_expr, _)) = tuple((
        tag_no_case("case"),
        many1(case_when_branch),
        opt(delimited(
            tuple((multispace0, tag_no_case("else"), space1)),
            expression,
            multispace0,
        )),
        preceded(multispace0, tag_no_case("end")),
    ))(i)?;

    Ok((
        remaining_input,
        ast::CaseWhenExpression {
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

/// Check if a string is a SQL keyword using first-char dispatch.
/// Partitions ~40 keywords by their first letter so average comparison
/// count drops from 40 to ~2-3 per lookup.
fn is_keyword(s: &str) -> bool {
    let first = s.as_bytes()[0] | 0x20; // ASCII lowercase
    match first {
        b'a' => ["all", "and", "as", "at", "asc"]
            .iter()
            .any(|kw| kw.eq_ignore_ascii_case(s)),
        b'b' => ["between", "by"].iter().any(|kw| kw.eq_ignore_ascii_case(s)),
        b'c' => ["case", "cross", "cast"].iter().any(|kw| kw.eq_ignore_ascii_case(s)),
        b'd' => ["desc", "distinct"].iter().any(|kw| kw.eq_ignore_ascii_case(s)),
        b'e' => ["else", "end", "except", "exists"]
            .iter()
            .any(|kw| kw.eq_ignore_ascii_case(s)),
        b'f' => ["false", "from"].iter().any(|kw| kw.eq_ignore_ascii_case(s)),
        b'g' => ["group"].iter().any(|kw| kw.eq_ignore_ascii_case(s)),
        b'h' => ["having"].iter().any(|kw| kw.eq_ignore_ascii_case(s)),
        b'i' => ["in", "inner", "intersect", "is"]
            .iter()
            .any(|kw| kw.eq_ignore_ascii_case(s)),
        b'j' => ["join"].iter().any(|kw| kw.eq_ignore_ascii_case(s)),
        b'l' => ["lateral", "left", "like", "limit"]
            .iter()
            .any(|kw| kw.eq_ignore_ascii_case(s)),
        b'm' => ["missing"].iter().any(|kw| kw.eq_ignore_ascii_case(s)),
        b'n' => ["not", "null"].iter().any(|kw| kw.eq_ignore_ascii_case(s)),
        b'o' => ["on", "or", "order", "outer"]
            .iter()
            .any(|kw| kw.eq_ignore_ascii_case(s)),
        b'r' => ["right"].iter().any(|kw| kw.eq_ignore_ascii_case(s)),
        b's' => ["select"].iter().any(|kw| kw.eq_ignore_ascii_case(s)),
        b't' => ["then", "true"].iter().any(|kw| kw.eq_ignore_ascii_case(s)),
        b'u' => ["union"].iter().any(|kw| kw.eq_ignore_ascii_case(s)),
        b'v' => ["value"].iter().any(|kw| kw.eq_ignore_ascii_case(s)),
        b'w' => ["when", "where", "within"].iter().any(|kw| kw.eq_ignore_ascii_case(s)),
        _ => false,
    }
}

fn identifier<'a, E: nom::error::ParseError<&'a str>>(input: &'a str) -> IResult<&'a str, &'a str, E>
where
{
    fn is_alphanumeric_or_underscore(chr: char) -> bool {
        chr.is_alphanumeric() || chr == '_'
    }

    fn start_with_number(s: &str) -> bool {
        s.as_bytes().first().is_some_and(|b| b.is_ascii_digit())
    }

    fn all_underscore(s: &str) -> bool {
        s.bytes().all(|b| b == b'_')
    }

    let result = input.split_at_position1_complete(
        |item| !is_alphanumeric_or_underscore(item.as_char()),
        nom::error::ErrorKind::Alpha,
    );

    match result {
        Ok((i, o)) => {
            if start_with_number(o) || all_underscore(o) || is_keyword(o) {
                Err(nom::Err::Failure(nom::error::ParseError::from_error_kind(
                    i,
                    nom::error::ErrorKind::Alpha, //FIXME: customize error
                )))
            } else {
                Ok((i, o))
            }
        }
        Err(e) => Err(e),
    }
}

fn boolean(i: &str) -> IResult<&str, ast::Value, nom::error::Error<&str>> {
    terminated(
        alt((
            map(tag_no_case("true"), |_| ast::Value::Boolean(true)),
            map(tag_no_case("false"), |_| ast::Value::Boolean(false)),
        )),
        literal_boundary,
    )(i)
}

fn literal_boundary(i: &str) -> IResult<&str, (), nom::error::Error<&str>> {
    not(satisfy(|c| c.is_alphanumeric() || c == '_'))(i)
}

fn float(i: &str) -> IResult<&str, ast::Value, nom::error::Error<&str>> {
    map_res(
        terminated(nom::number::complete::recognize_float, literal_boundary),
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
            pair(not(char('.')), literal_boundary),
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

fn parens(i: &str) -> IResult<&str, ast::Expression, nom::error::Error<&str>> {
    delimited(space0, delimited(tag("("), expression, tag(")")), space0)(i)
}

fn order_by_clause_for_within_group(i: &str) -> IResult<&str, ast::OrderByExpression, nom::error::Error<&str>> {
    map(
        preceded(
            tuple((tag_no_case("order"), space1, tag_no_case("by"), space1)),
            ordering_term,
        ),
        |item| ast::OrderByExpression::new(vec![item]),
    )(i)
}

fn within_group_clause(i: &str) -> IResult<&str, ast::WithinGroupClause, nom::error::Error<&str>> {
    map(
        preceded(
            tuple((space1, tag_no_case("within"), space1, tag_no_case("group"), space1)),
            delimited(tag("("), order_by_clause_for_within_group, tag(")")),
        ),
        ast::WithinGroupClause::new,
    )(i)
}

fn func_call(i: &str) -> IResult<&str, ast::Expression, nom::error::Error<&str>> {
    map(
        tuple((
            identifier,
            delimited(
                tag("("),
                tuple((
                    opt(preceded(
                        space0,
                        terminated(tag_no_case("distinct"), alt((space1, nom::combinator::peek(tag("("))))),
                    )),
                    opt(select_expression_list),
                )),
                tag(")"),
            ),
            opt(within_group_clause),
        )),
        |(func_name, (distinct_opt, select_expr_list_opt), within_group_opt)| {
            let args = select_expr_list_opt.unwrap_or_default();
            if distinct_opt.is_some() {
                ast::Expression::DistinctFuncCall(func_name.to_string(), args)
            } else {
                ast::Expression::FuncCall(func_name.to_string(), args, within_group_opt)
            }
        },
    )(i)
}

fn select_column_reference(i: &str) -> IResult<&str, ast::PathExpr, nom::error::Error<&str>> {
    terminated(path_expr, not(char('(')))(i)
}

fn subquery(i: &str) -> IResult<&str, ast::Expression, nom::error::Error<&str>> {
    map(
        delimited(
            tuple((space0, tag("("), space0)),
            select_query,
            tuple((space0, tag(")"), space0)),
        ),
        |stmt| ast::Expression::Subquery(Box::new(stmt)),
    )(i)
}

fn factor(i: &str) -> IResult<&str, ast::Expression, nom::error::Error<&str>> {
    delimited(
        space0,
        alt((
            subquery, // Try subquery first (parenthesized SELECT)
            parens,
            map(value, ast::Expression::Value),
            func_call,
            map(select_column_reference, ast::Expression::Column),
        )),
        space0,
    )(i)
}

lazy_static! {
    /// Binary operators: precedence and left associativity.
    static ref PRECEDENCE_TABLE: HashMap<&'static str, (u32, bool)> = {
        let mut m = HashMap::new();
        m.insert("*", (7, true));
        m.insert("/", (7, true));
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
    };
}

fn expression(i: &str) -> IResult<&str, ast::Expression, nom::error::Error<&str>> {
    let (i1, expr) = parse_expression_at_precedence(i, 1, &PRECEDENCE_TABLE)?;
    // Atoms historically consumed trailing whitespace, but CAST/CASE and
    // postfix forms such as IN do not. Normalize at the expression boundary
    // so the next SQL clause sees its keyword consistently for every shape.
    let (i1, _) = multispace0(i1)?;
    Ok((i1, expr))
}

fn select_expression(i: &str) -> IResult<&str, ast::SelectExpression, nom::error::Error<&str>> {
    preceded(
        space0,
        alt((
            map(char('*'), |_| ast::SelectExpression::Star),
            map(
                pair(
                    expression,
                    opt(preceded(tuple((space0, tag_no_case("as"), space1)), identifier)),
                ),
                |(e, name_opt)| ast::SelectExpression::Expression(Box::new(e), name_opt.map(|s| s.to_string())),
            ),
        )),
    )(i)
}

fn select_expression_list(i: &str) -> IResult<&str, Vec<SelectExpression>, nom::error::Error<&str>> {
    context(
        "select_expression_list",
        terminated(separated_list0(preceded(space0, char(',')), select_expression), space0),
    )(i)
}

fn where_expression(i: &str) -> IResult<&str, ast::WhereExpression, nom::error::Error<&str>> {
    map(preceded(tag_no_case("where"), expression), ast::WhereExpression::new)(i)
}

fn column_name_in_group_by(i: &str) -> IResult<&str, PathExpr, nom::error::Error<&str>> {
    terminated(path_expr, not(char('(')))(i)
}

fn column_reference(i: &str) -> IResult<&str, ast::GroupByReference, nom::error::Error<&str>> {
    map(
        tuple((
            expression,
            opt(preceded(tuple((space0, tag_no_case("as"), space1)), identifier)),
        )),
        |(column_expr, as_clause)| ast::GroupByReference::new(column_expr, as_clause.map(|s| s.to_string())),
    )(i)
}

fn column_expression_list(i: &str) -> IResult<&str, Vec<ast::GroupByReference>, nom::error::Error<&str>> {
    context(
        "column_expression_list",
        map(
            terminated(
                separated_list0(preceded(space0, char(',')), preceded(space0, column_reference)),
                space0,
            ),
            |v| v.into_iter().collect(),
        ),
    )(i)
}

fn path_bracket(i: &str) -> IResult<&str, ast::Value, nom::error::Error<&str>> {
    delimited(tag("["), integral, tag("]"))(i)
}

/// Parse a bracket suffix: either `[*]` (wildcard) or `[<integer>]` (array index)
fn path_bracket_or_wildcard(i: &str) -> IResult<&str, PathSegment, nom::error::Error<&str>> {
    alt((
        map(tag("[*]"), |_| PathSegment::Wildcard),
        map(path_bracket, |v| match v {
            ast::Value::Integral(idx) => PathSegment::ArrayIndex(String::new(), idx as usize),
            _ => unreachable!(),
        }),
    ))(i)
}

/// A trailing segment after the first identifier:
/// - `.<identifier>` (possibly followed by `[<index>]` or `[*]`)
/// - `.*` (wildcard attr)
/// - `[<index>]` (array index on previous segment — handled separately)
/// - `[*]` (array wildcard on previous segment — handled separately)
enum TrailingSegment {
    DotAttr(String, Option<PathSegment>), // .attr possibly followed by bracket
    DotWildcardAttr,                      // .*
    Bracket(PathSegment),                 // [index] or [*]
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
        Some(_) => unreachable!(),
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
                Some(_) => unreachable!(),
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
                _ => unreachable!(),
            },
        }
    }

    Ok((rest, PathExpr::new(segments)))
}

fn table_reference(i: &str) -> IResult<&str, ast::TableReference, nom::error::Error<&str>> {
    map(
        tuple((
            path_expr,
            opt(preceded(tuple((space0, tag_no_case("as"), space1)), identifier)),
            opt(preceded(tuple((space0, tag_no_case("at"), space1)), identifier)),
        )),
        |(path_expr, as_clasue, at_clause)| {
            ast::TableReference::new(
                path_expr,
                as_clasue.map(|s| s.to_string()),
                at_clause.map(|s| s.to_string()),
            )
        },
    )(i)
}

fn table_reference_separator(i: &str) -> IResult<&str, (), nom::error::Error<&str>> {
    alt((
        map(preceded(space0, char(',')), |_| ()),
        map(
            tuple((multispace1, tag_no_case("cross"), multispace1, tag_no_case("join"))),
            |_| (),
        ),
    ))(i)
}

/// Parse a comma-separated or CROSS JOIN separated list of table references into FromClause::Tables.
fn table_reference_list(i: &str) -> IResult<&str, FromClause, nom::error::Error<&str>> {
    context(
        "table_reference_list",
        map(
            terminated(
                separated_list0(table_reference_separator, preceded(space0, table_reference)),
                space0,
            ),
            FromClause::Tables,
        ),
    )(i)
}

/// Parse LEFT [OUTER] JOIN ... ON ... returning (JoinType, TableReference, Expression)
fn left_join_clause(
    i: &str,
) -> IResult<&str, (JoinType, ast::TableReference, ast::Expression), nom::error::Error<&str>> {
    let (i, _) = multispace0(i)?;
    let (i, _) = tag_no_case("left")(i)?;
    let (i, _) = multispace1(i)?;
    // Optional "OUTER" keyword
    let (i, _) = opt(terminated(tag_no_case("outer"), multispace1))(i)?;
    let (i, _) = tag_no_case("join")(i)?;
    let (i, _) = multispace1(i)?;
    let (i, right_ref) = table_reference(i)?;
    let (i, _) = multispace1(i)?;
    let (i, _) = tag_no_case("on")(i)?;
    let (i, _) = multispace1(i)?;
    let (i, on_condition) = expression(i)?;

    Ok((i, (JoinType::Left, right_ref, on_condition)))
}

/// Parse [INNER] JOIN ... ON ... returning (JoinType::Inner, TableReference, Expression)
/// Bare `JOIN` (without INNER keyword) also maps to Inner.
fn inner_join_clause(
    i: &str,
) -> IResult<&str, (JoinType, ast::TableReference, ast::Expression), nom::error::Error<&str>> {
    let (i, _) = multispace0(i)?;
    // Optional "INNER" keyword
    let (i, _) = opt(terminated(tag_no_case("inner"), multispace1))(i)?;
    let (i, _) = tag_no_case("join")(i)?;
    let (i, _) = multispace1(i)?;
    let (i, right_ref) = table_reference(i)?;
    let (i, _) = multispace1(i)?;
    let (i, _) = tag_no_case("on")(i)?;
    let (i, _) = multispace1(i)?;
    let (i, on_condition) = expression(i)?;

    Ok((i, (JoinType::Inner, right_ref, on_condition)))
}

/// Parse RIGHT [OUTER] JOIN ... ON ... returning (JoinType::Right, TableReference, Expression)
fn right_join_clause(
    i: &str,
) -> IResult<&str, (JoinType, ast::TableReference, ast::Expression), nom::error::Error<&str>> {
    let (i, _) = multispace0(i)?;
    let (i, _) = tag_no_case("right")(i)?;
    let (i, _) = multispace1(i)?;
    // Optional "OUTER" keyword
    let (i, _) = opt(terminated(tag_no_case("outer"), multispace1))(i)?;
    let (i, _) = tag_no_case("join")(i)?;
    let (i, _) = multispace1(i)?;
    let (i, right_ref) = table_reference(i)?;
    let (i, _) = multispace1(i)?;
    let (i, _) = tag_no_case("on")(i)?;
    let (i, _) = multispace1(i)?;
    let (i, on_condition) = expression(i)?;

    Ok((i, (JoinType::Right, right_ref, on_condition)))
}

fn having_expression(i: &str) -> IResult<&str, ast::WhereExpression, nom::error::Error<&str>> {
    map(preceded(tag_no_case("having"), expression), ast::WhereExpression::new)(i)
}

fn group_by_expression(i: &str) -> IResult<&str, ast::GroupByExpression, nom::error::Error<&str>> {
    map(
        preceded(
            tuple((tag_no_case("group"), space1, tag_no_case("by"), space1)),
            pair(
                column_expression_list,
                opt(preceded(
                    tuple((space0, tag_no_case("group"), space1, tag_no_case("as"), space1)),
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
            multispace0,
            preceded(tuple((tag_no_case("limit"), multispace1)), digit1),
            multispace0,
        ),
        |limit: &str| limit.parse::<u32>().map(ast::LimitExpression::new),
    )(i)
}

fn offset_expression(i: &str) -> IResult<&str, ast::OffsetExpression, nom::error::Error<&str>> {
    map_res(
        delimited(
            multispace0,
            preceded(tuple((tag_no_case("offset"), multispace1)), digit1),
            multispace0,
        ),
        |offset: &str| offset.parse::<u32>().map(ast::OffsetExpression::new),
    )(i)
}

fn ordering_term(i: &str) -> IResult<&str, ast::OrderingTerm, nom::error::Error<&str>> {
    map(
        pair(
            column_name_in_group_by,
            opt(preceded(
                multispace1,
                terminated(alt((tag_no_case("asc"), tag_no_case("desc"))), literal_boundary),
            )),
        ),
        |(column_name, ordering)| ast::OrderingTerm::new(column_name, ordering.unwrap_or("asc")),
    )(i)
}

fn order_by_clause(i: &str) -> IResult<&str, ast::OrderByExpression, nom::error::Error<&str>> {
    map(
        preceded(
            tuple((tag_no_case("order"), space1, tag_no_case("by"), space1)),
            terminated(
                separated_list0(delimited(multispace0, char(','), multispace0), ordering_term),
                space0,
            ),
        ),
        ast::OrderByExpression::new,
    )(i)
}

fn from_clause(i: &str) -> IResult<&str, FromClause, nom::error::Error<&str>> {
    let (i, _) = tag_no_case("from")(i)?;
    let (i, _) = space1(i)?;
    let (i, base) = table_reference_list(i)?;

    // Try to parse zero or more JOIN clauses (LEFT, RIGHT, INNER, or bare JOIN) chained after the base
    let (i, joins) = many0(alt((left_join_clause, right_join_clause, inner_join_clause)))(i)?;

    let result = joins
        .into_iter()
        .fold(base, |acc, (join_type, right_ref, on_expr)| FromClause::Join {
            left: Box::new(acc),
            right: right_ref,
            join_type,
            condition: Some(on_expr),
        });

    let (i, _) = space0(i)?;
    Ok((i, result))
}

fn cast_expression(i: &str) -> IResult<&str, ast::Expression, nom::error::Error<&str>> {
    let (i, _) = space0(i)?;
    let (i, _) = tag_no_case("cast")(i)?;
    let (i, _) = multispace0(i)?;
    let (i, _) = tag("(")(i)?;
    let (i, _) = multispace0(i)?;
    let (i, expr) = expression(i)?;
    let (i, _) = multispace0(i)?;
    let (i, _) = tag_no_case("as")(i)?;
    let (i, _) = multispace1(i)?;
    let (i, cast_type) = alt((
        map(tag_no_case("integer"), |_| ast::CastType::Int),
        map(tag_no_case("int"), |_| ast::CastType::Int),
        map(tag_no_case("float"), |_| ast::CastType::Float),
        map(tag_no_case("varchar"), |_| ast::CastType::Varchar),
        map(tag_no_case("string"), |_| ast::CastType::Varchar),
        map(tag_no_case("boolean"), |_| ast::CastType::Boolean),
        map(tag_no_case("bool"), |_| ast::CastType::Boolean),
    ))(i)?;
    let (i, _) = multispace0(i)?;
    let (i, _) = tag(")")(i)?;
    Ok((i, ast::Expression::Cast(Box::new(expr), cast_type)))
}

fn exists_expression(i: &str) -> IResult<&str, ast::Expression, nom::error::Error<&str>> {
    let (i, _) = multispace0(i)?;
    let (i, _) = tag_no_case("exists")(i)?;
    let (i, _) = multispace0(i)?;
    let (i, _) = tag("(")(i)?;
    let (i, _) = multispace0(i)?;
    let (i, q) = query(i)?;
    let (i, _) = multispace0(i)?;
    let (i, _) = tag(")")(i)?;
    Ok((i, ast::Expression::Exists(Box::new(q))))
}

fn parse_expression_atom(i: &str) -> IResult<&str, ast::Expression, nom::error::Error<&str>> {
    alt((
        preceded(
            multispace0,
            map(case_when_expression, ast::Expression::CaseWhenExpression),
        ),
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

/// The keyword `NOT` as a prefix operator (not the `NOT` of `NOT LIKE`, `NOT IN`, `NOT BETWEEN`
/// or `IS NOT`, which follow an operand and are parsed as postfix forms).
fn prefix_not(i: &str) -> IResult<&str, (), nom::error::Error<&str>> {
    map(
        preceded(multispace0, terminated(tag_no_case("not"), literal_boundary)),
        |_| (),
    )(i)
}

fn parse_expression_op(i: &str) -> IResult<&str, &str, nom::error::Error<&str>> {
    let symbolic: IResult<&str, &str, Error<&str>> = alt((
        tag("||"),
        tag("+"),
        tag("-"),
        tag("*"),
        tag("/"),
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
    let i = multispace0::<&str, nom::error::Error<&str>>(input)?.0;
    if let Ok((i, _)) = tag_no_case::<&str, &str, nom::error::Error<&str>>("is")(i) {
        if let Ok((i, _)) = multispace1::<&str, nom::error::Error<&str>>(i) {
            if let Ok((i, _)) = tag_no_case::<&str, &str, nom::error::Error<&str>>("not")(i) {
                if let Ok((i, _)) = multispace1::<&str, nom::error::Error<&str>>(i) {
                    if let Ok((i, _)) = tag_no_case::<&str, &str, nom::error::Error<&str>>("null")(i) {
                        return Ok((i, ast::Expression::IsNotNull(Box::new(expr))));
                    }
                    if let Ok((i, _)) = tag_no_case::<&str, &str, nom::error::Error<&str>>("missing")(i) {
                        return Ok((i, ast::Expression::IsNotMissing(Box::new(expr))));
                    }
                }
            }
            if let Ok((i, _)) = tag_no_case::<&str, &str, nom::error::Error<&str>>("null")(i) {
                return Ok((i, ast::Expression::IsNull(Box::new(expr))));
            }
            if let Ok((i, _)) = tag_no_case::<&str, &str, nom::error::Error<&str>>("missing")(i) {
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
    let i = multispace0::<&str, nom::error::Error<&str>>(input)?.0;
    // Check for NOT LIKE first (before LIKE)
    if let Ok((i, _)) = tag_no_case::<&str, &str, nom::error::Error<&str>>("not")(i) {
        if let Ok((i, _)) = multispace1::<&str, nom::error::Error<&str>>(i) {
            if let Ok((i, _)) = tag_no_case::<&str, &str, nom::error::Error<&str>>("like")(i) {
                let (i, _) = multispace1(i)?;
                let (i, pattern) = parse_predicate_operand(i, precedence_table)?;
                return Ok((i, ast::Expression::NotLike(Box::new(expr), Box::new(pattern))));
            }
        }
    }
    if let Ok((i, _)) = tag_no_case::<&str, &str, nom::error::Error<&str>>("like")(i) {
        let (i, _) = multispace1::<&str, nom::error::Error<&str>>(i)?;
        let (i, pattern) = parse_predicate_operand(i, precedence_table)?;
        return Ok((i, ast::Expression::Like(Box::new(expr), Box::new(pattern))));
    }
    Ok((input, expr))
}

fn parse_postfix_in<'a>(
    input: &'a str,
    expr: ast::Expression,
) -> IResult<&'a str, ast::Expression, nom::error::Error<&'a str>> {
    let i = multispace0::<&str, nom::error::Error<&str>>(input)?.0;
    // Check NOT IN first
    let (i, negated) = if let Ok((i2, _)) = tag_no_case::<&str, &str, nom::error::Error<&str>>("not")(i) {
        if let Ok((i3, _)) = multispace1::<&str, nom::error::Error<&str>>(i2) {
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

    let (i, _) = multispace0(i)?;
    let (i, _) = tag("(")(i)?;
    let (i, _) = multispace0(i)?;
    // Try subquery (`IN (SELECT ...)` / `IN (WITH ...)`) before expression list.
    if let Ok((i_sub, q)) = query(i) {
        if let Ok((i_end, _)) = preceded(multispace0, tag::<&str, &str, nom::error::Error<&str>>(")"))(i_sub) {
            return if negated {
                Ok((i_end, ast::Expression::NotInSubquery(Box::new(expr), Box::new(q))))
            } else {
                Ok((i_end, ast::Expression::InSubquery(Box::new(expr), Box::new(q))))
            };
        }
    }
    // Parse comma-separated list of expressions
    let (i, first) = expression(i)?;
    let (i, rest) = many0(|i: &'a str| {
        let (i, _) = multispace0(i)?;
        let (i, _) = tag(",")(i)?;
        let (i, _) = multispace0(i)?;
        expression(i)
    })(i)?;
    let (i, _) = multispace0(i)?;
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
    let i = multispace0::<&str, nom::error::Error<&str>>(input)?.0;
    // Check for NOT BETWEEN first
    if let Ok((i, _)) = tag_no_case::<&str, &str, nom::error::Error<&str>>("not")(i) {
        if let Ok((i, _)) = multispace1::<&str, nom::error::Error<&str>>(i) {
            if let Ok((i, _)) = tag_no_case::<&str, &str, nom::error::Error<&str>>("between")(i) {
                let (i, _) = multispace1(i)?;
                let (i, lo) = parse_predicate_operand(i, precedence_table)?;
                let (i, _) = multispace0(i)?;
                let (i, _) = tag_no_case("and")(i)?;
                let (i, _) = multispace0(i)?;
                let (i, hi) = parse_predicate_operand(i, precedence_table)?;
                return Ok((
                    i,
                    ast::Expression::NotBetween(Box::new(expr), Box::new(lo), Box::new(hi)),
                ));
            }
        }
    }
    if let Ok((i, _)) = tag_no_case::<&str, &str, nom::error::Error<&str>>("between")(i) {
        let (i, _) = multispace1::<&str, nom::error::Error<&str>>(i)?;
        let (i, lo) = parse_predicate_operand(i, precedence_table)?;
        let (i, _) = multispace0(i)?;
        let (i, _) = tag_no_case("and")(i)?;
        let (i, _) = multispace0(i)?;
        let (i, hi) = parse_predicate_operand(i, precedence_table)?;
        return Ok((i, ast::Expression::Between(Box::new(expr), Box::new(lo), Box::new(hi))));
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
    let (mut i1, mut expr) = if let Ok((rest, ())) = prefix_not(i0) {
        let (rest, operand) =
            parse_expression_at_precedence(rest, NOT_PRECEDENCE.max(current_precedence), precedence_table)?;
        (
            rest,
            ast::Expression::UnaryOperator(ast::UnaryOperator::Not, Box::new(operand)),
        )
    } else {
        parse_expression_atom(i0)?
    };
    loop {
        if let Ok((i2, op)) = preceded(multispace0, parse_expression_op)(i1) {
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

            let (i3, b) = if op_left_associative {
                parse_expression_at_precedence(i2, op_precedence + 1, precedence_table)?
            } else {
                parse_expression_at_precedence(i2, op_precedence, precedence_table)?
            };

            let op = ast::BinaryOperator::from_str(op).unwrap();
            expr = ast::Expression::BinaryOperator(op, Box::new(expr), Box::new(b));

            i1 = i3;
        } else if current_precedence <= PREDICATE_PRECEDENCE {
            // A postfix predicate applies to the whole operand parsed so far, which binds at
            // least as tightly: `a + b IS NULL` is `(a + b) IS NULL`, while the right operand of
            // a comparison takes it first, so `a = b IS NULL` is `a = (b IS NULL)`.
            let (i2, predicate) = parse_postfix_predicates(i1, expr, precedence_table)?;
            expr = predicate;
            if i2.len() == i1.len() {
                break;
            }
            i1 = i2;
        } else {
            break;
        }
    }

    Ok((i1, expr))
}

fn tuple_constructor_expression_term(i: &str) -> IResult<&str, (String, ast::Expression), nom::error::Error<&str>> {
    context(
        "tuple_constructor_expression_term",
        map(
            delimited(
                space0,
                tuple((single_quote_string_literal, tag(":"), expression)),
                space0,
            ),
            |(first, _, second)| (first, second),
        ),
    )(i)
}

fn tuple_constructor_expression_list(
    i: &str,
) -> IResult<&str, Vec<(String, ast::Expression)>, nom::error::Error<&str>> {
    context(
        "tuple_constructor_expression_list",
        terminated(
            separated_list0(preceded(space0, char(',')), tuple_constructor_expression_term),
            space0,
        ),
    )(i)
}

fn tuple_constructor(i: &str) -> IResult<&str, ast::TupleConstructor, nom::error::Error<&str>> {
    map(
        delimited(
            space0,
            delimited(tag("{"), tuple_constructor_expression_list, tag("}")),
            space0,
        ),
        |v| TupleConstructor { key_values: v },
    )(i)
}

fn array_constructor_expression_list(i: &str) -> IResult<&str, Vec<ast::Expression>, nom::error::Error<&str>> {
    context(
        "array_constructor_expression_list",
        terminated(separated_list0(preceded(space0, char(',')), expression), space0),
    )(i)
}

fn array_constructor(i: &str) -> IResult<&str, ast::ArrayConstructor, nom::error::Error<&str>> {
    map(
        delimited(
            space0,
            delimited(tag("["), array_constructor_expression_list, tag("]")),
            space0,
        ),
        |v| ArrayConstructor { values: v },
    )(i)
}

fn value_constructor(i: &str) -> IResult<&str, ast::SelectClause, nom::error::Error<&str>> {
    delimited(
        space0,
        preceded(
            pair(tag_no_case("value"), space1),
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
        space0,
    )(i)
}

fn select_clause_expression_list(i: &str) -> IResult<&str, ast::SelectClause, nom::error::Error<&str>> {
    map(select_expression_list, SelectClause::SelectExpressions)(i)
}

pub(crate) fn select_query(i: &str) -> IResult<&str, ast::SelectStatement, nom::error::Error<&str>> {
    let (i, _) = tag_no_case("select")(i)?;
    let (i, _) = multispace1(i)?;
    let (i, distinct) = opt(|i| {
        let (i, _) = tag_no_case("distinct")(i)?;
        let (i, _) = multispace1(i)?;
        Ok((i, true))
    })(i)?;
    let distinct = distinct.unwrap_or(false);

    let (i, (select_clause, from_cl, where_expr, group_by_expr, having_expr, order_by_expr)) = tuple((
        alt((value_constructor, select_clause_expression_list)),
        from_clause,
        opt(where_expression),
        opt(group_by_expression),
        opt(having_expression),
        opt(order_by_clause),
    ))(i)?;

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

    Ok((
        i,
        ast::SelectStatement::new(
            distinct,
            select_clause,
            from_cl,
            where_expr,
            group_by_expr,
            having_expr,
            order_by_expr,
            limit_expr,
        )
        .with_offset(offset_expr),
    ))
}

fn set_operator(i: &str) -> IResult<&str, (ast::SetOperator, bool), nom::error::Error<&str>> {
    alt((
        map(tuple((tag_no_case("union"), multispace1, tag_no_case("all"))), |_| {
            (ast::SetOperator::Union, true)
        }),
        map(tag_no_case("union"), |_| (ast::SetOperator::Union, false)),
        map(
            tuple((tag_no_case("intersect"), multispace1, tag_no_case("all"))),
            |_| (ast::SetOperator::Intersect, true),
        ),
        map(tag_no_case("intersect"), |_| (ast::SetOperator::Intersect, false)),
        map(tuple((tag_no_case("except"), multispace1, tag_no_case("all"))), |_| {
            (ast::SetOperator::Except, true)
        }),
        map(tag_no_case("except"), |_| (ast::SetOperator::Except, false)),
    ))(i)
}

fn cte_definition(i: &str) -> IResult<&str, ast::Cte, nom::error::Error<&str>> {
    let (i, _) = multispace0(i)?;
    let (i, name) = identifier(i)?;
    let (i, _) = multispace1(i)?;
    let (i, _) = tag_no_case("as")(i)?;
    let (i, _) = multispace0(i)?;
    let (i, _) = tag("(")(i)?;
    let (i, _) = multispace0(i)?;
    let (i, q) = query(i)?;
    let (i, _) = multispace0(i)?;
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
    let (i, _) = multispace0(i)?;
    let (i, _) = tag_no_case("with")(i)?;
    let (i, _) = multispace1(i)?;
    let (i, ctes) = nom::multi::separated_list1(delimited(multispace0, char(','), multispace0), cte_definition)(i)?;
    let (i, _) = multispace1(i)?;
    Ok((i, ctes))
}

pub(crate) fn query(i: &str) -> IResult<&str, ast::Query, nom::error::Error<&str>> {
    let (i, ctes_opt) = opt(with_clause)(i)?;
    let (i, first) = select_query(i)?;
    let mut result = ast::Query::Select(Box::new(first));

    // Parse trailing UNION/INTERSECT/EXCEPT
    let mut remaining = i;
    loop {
        let (i2, _) = multispace0(remaining)?;
        if let Ok((i3, op)) = set_operator(i2) {
            let (i4, _) = multispace1(i3)?;
            let (i5, right_select) = select_query(i4)?;
            let (op_type, all) = op;
            result = ast::Query::SetOp {
                op: op_type,
                all,
                left: Box::new(result),
                right: Box::new(ast::Query::Select(Box::new(right_select))),
            };
            remaining = i5;
        } else {
            break;
        }
    }

    if let Some(ctes) = ctes_opt {
        result = ast::Query::With {
            ctes,
            body: Box::new(result),
        };
    }

    Ok((remaining, result))
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn test_identifier() {
        assert_eq!(
            identifier::<nom::error::Error<&str>>("true"),
            Err(nom::Err::Failure(nom::error::Error::new(
                "",
                nom::error::ErrorKind::Alpha
            )))
        );
        assert_eq!(
            identifier::<nom::error::Error<&str>>("false"),
            Err(nom::Err::Failure(nom::error::Error::new(
                "",
                nom::error::ErrorKind::Alpha
            )))
        );
        assert_eq!(
            identifier::<nom::error::Error<&str>>("select"),
            Err(nom::Err::Failure(nom::error::Error::new(
                "",
                nom::error::ErrorKind::Alpha
            )))
        );
        assert_eq!(
            identifier::<nom::error::Error<&str>>("order"),
            Err(nom::Err::Failure(nom::error::Error::new(
                "",
                nom::error::ErrorKind::Alpha
            )))
        );
        assert_eq!(
            identifier::<nom::error::Error<&str>>("____"),
            Err(nom::Err::Failure(nom::error::Error::new(
                "",
                nom::error::ErrorKind::Alpha
            )))
        );
        assert_eq!(
            identifier::<nom::error::Error<&str>>("123abc"),
            Err(nom::Err::Failure(nom::error::Error::new(
                "",
                nom::error::ErrorKind::Alpha
            )))
        );
        assert_eq!(identifier::<nom::error::Error<&str>>("abc_fef"), Ok(("", "abc_fef")));
    }

    #[test]
    fn test_boolean() {
        assert_eq!(boolean("true"), Ok(("", ast::Value::Boolean(true))));
        assert_eq!(boolean("false"), Ok(("", ast::Value::Boolean(false))));
    }

    #[test]
    fn test_string_literal() {
        assert_eq!(
            double_quote_string_literal("\"abc\""),
            Ok(("", ast::Value::StringLiteral("abc".to_string())))
        );
        assert_eq!(
            double_quote_string_literal("\"def\""),
            Ok(("", ast::Value::StringLiteral("def".to_string())))
        );
        assert_eq!(
            double_quote_string_literal("\"10.0.2.143:80\""),
            Ok(("", ast::Value::StringLiteral("10.0.2.143:80".to_string())))
        );
        assert_eq!(
            double_quote_string_literal("\"10.0\n5,3|\""),
            Ok(("", ast::Value::StringLiteral("10.0\n5,3|".to_string())))
        );
    }

    #[test]
    fn test_integral() {
        assert_eq!(integral("123"), Ok(("", ast::Value::Integral(123))));
        assert_eq!(integral("-123"), Ok(("", ast::Value::Integral(-123))));
        assert_eq!(
            integral("-9223372036854775808"),
            Ok(("", ast::Value::Integral(i64::MIN)))
        );
        assert_eq!(
            integral("9223372036854775807"),
            Ok(("", ast::Value::Integral(i64::MAX)))
        );
        assert!(integral("9223372036854775808").is_err());
        assert!(integral("-9223372036854775809").is_err());
        assert!(value("9223372036854775808").is_err());
        assert!(value("-9223372036854775809").is_err());
    }

    #[test]
    fn test_float() {
        assert_eq!(float("123.0"), Ok(("", ast::Value::Float(OrderedFloat::from(123.0)))));
        assert_eq!(
            float("-123.123"),
            Ok(("", ast::Value::Float(OrderedFloat::from(-123.123))))
        );
        assert_eq!(float("0.9"), Ok(("", ast::Value::Float(OrderedFloat::from(0.9)))));
        assert_eq!(float("1e308"), Ok(("", ast::Value::Float(OrderedFloat::from(1e308)))));
        assert!(float("1e309").is_err());
        assert!(float("-1e309").is_err());
        assert!(float("inf").is_err());
        assert!(float("nan").is_err());
        assert!(float("42").is_err());
    }

    #[test]
    fn test_case_when_expression() {
        let ans = ast::CaseWhenExpression {
            branches: vec![(
                ast::Expression::Value(ast::Value::Boolean(true)),
                ast::Expression::Value(ast::Value::Integral(1)),
            )],
            else_expr: Some(Box::new(ast::Expression::Value(ast::Value::Integral(2)))),
        };

        assert_eq!(case_when_expression("case when true then 1 else 2 end"), Ok(("", ans)));
    }

    #[test]
    fn test_multi_branch_case_when() {
        let result = case_when_expression("case when true then 1 when false then 2 else 3 end");
        assert!(result.is_ok());
        let (_, cwe) = result.unwrap();
        assert_eq!(cwe.branches.len(), 2);
    }

    #[test]
    fn test_case_when_no_else() {
        let result = case_when_expression("case when true then 1 when false then 2 end");
        assert!(result.is_ok());
        let (_, cwe) = result.unwrap();
        assert_eq!(cwe.branches.len(), 2);
        assert!(cwe.else_expr.is_none());
    }

    #[test]
    fn test_condition_expression() {
        let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
        let path_expr_b = PathExpr::new(vec![PathSegment::AttrName("b".to_string())]);

        let ans = ast::Expression::BinaryOperator(
            ast::BinaryOperator::Equal,
            Box::new(ast::Expression::BinaryOperator(
                ast::BinaryOperator::Plus,
                Box::new(ast::Expression::Column(path_expr_a.clone())),
                Box::new(ast::Expression::Column(path_expr_b.clone())),
            )),
            Box::new(ast::Expression::Value(ast::Value::Integral(3))),
        );

        assert_eq!(expression("a+b = 3"), Ok(("", ans)));

        let ans = ast::Expression::BinaryOperator(
            ast::BinaryOperator::MoreThan,
            Box::new(ast::Expression::BinaryOperator(
                ast::BinaryOperator::Plus,
                Box::new(ast::Expression::Value(ast::Value::Integral(1))),
                Box::new(ast::Expression::Value(ast::Value::Integral(3))),
            )),
            Box::new(ast::Expression::Value(ast::Value::Integral(3))),
        );

        assert_eq!(expression("1 + 3 > 3"), Ok(("", ans)));

        let ans = ast::Expression::BinaryOperator(
            ast::BinaryOperator::NotEqual,
            Box::new(ast::Expression::BinaryOperator(
                ast::BinaryOperator::Minus,
                Box::new(ast::Expression::Value(ast::Value::Integral(1))),
                Box::new(ast::Expression::Value(ast::Value::Integral(4))),
            )),
            Box::new(ast::Expression::Value(ast::Value::Integral(3))),
        );

        assert_eq!(expression("1-4 !=3"), Ok(("", ans)));
    }

    #[test]
    fn test_value_expression() {
        let ans = ast::Expression::BinaryOperator(
            ast::BinaryOperator::Plus,
            Box::new(ast::Expression::BinaryOperator(
                ast::BinaryOperator::Plus,
                Box::new(ast::Expression::Value(ast::Value::Integral(1))),
                Box::new(ast::Expression::Value(ast::Value::Integral(2))),
            )),
            Box::new(ast::Expression::Value(ast::Value::Integral(3))),
        );
        assert_eq!(expression("1 + 2 + 3"), Ok(("", ans)));

        let ans = ast::Expression::BinaryOperator(
            ast::BinaryOperator::Minus,
            Box::new(ast::Expression::BinaryOperator(
                ast::BinaryOperator::Plus,
                Box::new(ast::Expression::BinaryOperator(
                    ast::BinaryOperator::Times,
                    Box::new(ast::Expression::Value(ast::Value::Integral(3))),
                    Box::new(ast::Expression::Value(ast::Value::Integral(1))),
                )),
                Box::new(ast::Expression::BinaryOperator(
                    ast::BinaryOperator::Divide,
                    Box::new(ast::Expression::Value(ast::Value::Integral(3))),
                    Box::new(ast::Expression::Value(ast::Value::Integral(1))),
                )),
            )),
            Box::new(ast::Expression::Value(ast::Value::Integral(5))),
        );

        assert_eq!(expression("3*1 + 3/1 - (5)"), Ok(("", ans)));
    }

    #[test]
    fn test_expression_term() {
        let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
        let path_expr_b = PathExpr::new(vec![PathSegment::AttrName("b".to_string())]);

        let ans = ast::Expression::BinaryOperator(
            ast::BinaryOperator::And,
            Box::new(ast::Expression::Value(ast::Value::Boolean(true))),
            Box::new(ast::Expression::UnaryOperator(
                ast::UnaryOperator::Not,
                Box::new(ast::Expression::Value(ast::Value::Boolean(true))),
            )),
        );
        assert_eq!(expression("true and not true"), Ok(("", ans)));

        let ans = ast::Expression::BinaryOperator(
            ast::BinaryOperator::And,
            Box::new(ast::Expression::BinaryOperator(
                ast::BinaryOperator::Equal,
                Box::new(ast::Expression::Column(path_expr_a.clone())),
                Box::new(ast::Expression::Value(ast::Value::Integral(1))),
            )),
            Box::new(ast::Expression::BinaryOperator(
                ast::BinaryOperator::Equal,
                Box::new(ast::Expression::Column(path_expr_b.clone())),
                Box::new(ast::Expression::Value(ast::Value::Integral(2))),
            )),
        );
        assert_eq!(expression("a = 1 and b = 2"), Ok(("", ans)));
    }

    #[test]
    fn test_select_expression_list() {
        let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
        let path_expr_b = PathExpr::new(vec![PathSegment::AttrName("b".to_string())]);
        let path_expr_c = PathExpr::new(vec![PathSegment::AttrName("c".to_string())]);

        let ans = vec![
            ast::SelectExpression::Star,
            ast::SelectExpression::Star,
            ast::SelectExpression::Star,
        ];
        assert_eq!(select_expression_list("*, *, *"), Ok(("", ans)));

        let ans = vec![
            ast::SelectExpression::Expression(Box::new(ast::Expression::Value(ast::Value::Integral(1))), None),
            ast::SelectExpression::Expression(Box::new(ast::Expression::Value(ast::Value::Integral(2))), None),
            ast::SelectExpression::Expression(Box::new(ast::Expression::Value(ast::Value::Integral(3))), None),
        ];
        assert_eq!(select_expression_list("1, 2, 3"), Ok(("", ans)));

        let ans = vec![
            ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_a.clone())), None),
            ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_b.clone())), None),
            ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_c.clone())), None),
        ];
        assert_eq!(select_expression_list("a, b, c"), Ok(("", ans)));
    }

    #[test]
    fn test_select_value_statement() {
        let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);

        let select_expr = ast::Expression::Column(path_expr_a.clone());
        let where_expr = ast::WhereExpression::new(ast::Expression::BinaryOperator(
            ast::BinaryOperator::Equal,
            Box::new(ast::Expression::Column(path_expr_a.clone())),
            Box::new(ast::Expression::Value(ast::Value::Integral(1))),
        ));
        let path_expr = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
        let table_reference = ast::TableReference::new(path_expr, None, None);
        let ans = ast::SelectStatement::new(
            false,
            SelectClause::ValueConstructor(ast::ValueConstructor::Expression(select_expr)),
            FromClause::Tables(vec![table_reference]),
            Some(where_expr),
            None,
            None,
            None,
            None,
        );

        assert_eq!(select_query("select value a from it where a = 1"), Ok(("", ans)));
    }

    #[test]
    fn test_select_statement() {
        let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
        let path_expr_b = PathExpr::new(vec![PathSegment::AttrName("b".to_string())]);
        let path_expr_c = PathExpr::new(vec![PathSegment::AttrName("c".to_string())]);

        let select_exprs = vec![
            ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_a.clone())), None),
            ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_b.clone())), None),
            ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_c.clone())), None),
        ];

        let where_expr = ast::WhereExpression::new(ast::Expression::BinaryOperator(
            ast::BinaryOperator::Equal,
            Box::new(ast::Expression::Column(path_expr_a.clone())),
            Box::new(ast::Expression::Value(ast::Value::Integral(1))),
        ));
        let path_expr = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
        let table_reference = ast::TableReference::new(path_expr, None, None);
        let ans = ast::SelectStatement::new(
            false,
            SelectClause::SelectExpressions(select_exprs),
            FromClause::Tables(vec![table_reference]),
            Some(where_expr),
            None,
            None,
            None,
            None,
        );

        assert_eq!(select_query("select a, b, c from it where a = 1"), Ok(("", ans)));
        let select_exprs = vec![
            ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_a.clone())), None),
            ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_b.clone())), None),
            ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_c.clone())), None),
        ];

        let where_expr = ast::WhereExpression::new(ast::Expression::BinaryOperator(
            ast::BinaryOperator::Equal,
            Box::new(ast::Expression::Column(path_expr_a.clone())),
            Box::new(ast::Expression::Value(ast::Value::Integral(1))),
        ));

        let group_by_ref_a = ast::GroupByReference::new(ast::Expression::Column(path_expr_a.clone()), None);
        let group_by_ref_b = ast::GroupByReference::new(ast::Expression::Column(path_expr_b.clone()), None);
        let group_by_expr = ast::GroupByExpression::new(vec![group_by_ref_a, group_by_ref_b], None);
        let having_expr = ast::WhereExpression::new(ast::Expression::BinaryOperator(
            ast::BinaryOperator::MoreThan,
            Box::new(ast::Expression::Column(path_expr_c.clone())),
            Box::new(ast::Expression::Value(ast::Value::Integral(1))),
        ));

        let path_expr = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
        let table_reference = ast::TableReference::new(path_expr, None, None);
        let ans = ast::SelectStatement::new(
            false,
            SelectClause::SelectExpressions(select_exprs),
            FromClause::Tables(vec![table_reference]),
            Some(where_expr),
            Some(group_by_expr),
            Some(having_expr),
            None,
            None,
        );

        assert_eq!(
            select_query("select a, b, c from it where a = 1 group by a, b having c > 1"),
            Ok(("", ans))
        );
    }

    #[test]
    fn test_func_call() {
        let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
        let path_expr_c = PathExpr::new(vec![PathSegment::AttrName("c".to_string())]);

        let ans = ast::Expression::FuncCall(
            "foo".to_string(),
            vec![
                ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_a.clone())), None),
                ast::SelectExpression::Expression(Box::new(ast::Expression::Value(ast::Value::Integral(1))), None),
                ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_c.clone())), None),
            ],
            None,
        );

        assert_eq!(func_call("foo(a, 1, c)"), Ok(("", ans)));

        let ans = ast::Expression::FuncCall(
            "foo".to_string(),
            vec![
                ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_a.clone())), None),
                ast::SelectExpression::Expression(
                    Box::new(ast::Expression::FuncCall(
                        "bar".to_string(),
                        vec![ast::SelectExpression::Expression(
                            Box::new(ast::Expression::Value(ast::Value::Integral(1))),
                            None,
                        )],
                        None,
                    )),
                    None,
                ),
                ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_c.clone())), None),
            ],
            None,
        );

        assert_eq!(func_call("foo(a, bar(1), c)"), Ok(("", ans)));

        let ans = ast::Expression::FuncCall(
            "percentile_disc".to_string(),
            vec![ast::SelectExpression::Expression(
                Box::new(ast::Expression::Value(ast::Value::Float(OrderedFloat::from(1.0)))),
                None,
            )],
            None,
        );

        assert_eq!(func_call("percentile_disc(1.0)"), Ok(("", ans)));
    }

    #[test]
    fn test_select_statement_with_func_call() {
        let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
        let path_expr_b = PathExpr::new(vec![PathSegment::AttrName("b".to_string())]);
        let path_expr_c = PathExpr::new(vec![PathSegment::AttrName("c".to_string())]);

        let select_exprs = vec![
            ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_a.clone())), None),
            ast::SelectExpression::Expression(
                Box::new(ast::Expression::FuncCall(
                    "avg".to_string(),
                    vec![ast::SelectExpression::Expression(
                        Box::new(ast::Expression::Column(path_expr_b.clone())),
                        None,
                    )],
                    None,
                )),
                None,
            ),
            ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_c.clone())), None),
        ];

        let where_expr = ast::WhereExpression::new(ast::Expression::BinaryOperator(
            ast::BinaryOperator::Equal,
            Box::new(ast::Expression::Column(path_expr_a.clone())),
            Box::new(ast::Expression::Value(ast::Value::Integral(1))),
        ));
        let path_expr = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
        let table_reference = ast::TableReference::new(path_expr, None, None);
        let ans = ast::SelectStatement::new(
            false,
            SelectClause::SelectExpressions(select_exprs),
            FromClause::Tables(vec![table_reference]),
            Some(where_expr),
            None,
            None,
            None,
            None,
        );

        assert_eq!(
            select_query("select a, avg(b)   , c from it where a = 1"),
            Ok(("", ans))
        );
    }

    #[test]
    fn test_select_statement_with_limit() {
        let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
        let path_expr_b = PathExpr::new(vec![PathSegment::AttrName("b".to_string())]);
        let path_expr_c = PathExpr::new(vec![PathSegment::AttrName("c".to_string())]);

        let select_exprs = vec![
            ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_a.clone())), None),
            ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_b.clone())), None),
            ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_c.clone())), None),
        ];

        let limit_expr = ast::LimitExpression::new(1);
        let path_expr = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
        let table_reference = ast::TableReference::new(path_expr, None, None);
        let ans = ast::SelectStatement::new(
            false,
            SelectClause::SelectExpressions(select_exprs),
            FromClause::Tables(vec![table_reference]),
            None,
            None,
            None,
            None,
            Some(limit_expr),
        );

        assert_eq!(select_query("select a, b, c from it limit 1"), Ok(("", ans)));
    }

    #[test]
    fn test_limit_overflow_is_a_parse_error() {
        assert!(limit_expression("limit 4294967295").is_ok());
        assert!(limit_expression("limit 4294967296").is_err());
        assert!(limit_expression("limit 166666666666666666666666666666666666666").is_err());
    }

    #[test]
    fn test_ordering_term() {
        let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
        let expected = ast::OrderingTerm::new(path_expr_a.clone(), "asc");

        assert_eq!(ordering_term("a asc"), Ok(("", expected)));
    }

    #[test]
    fn test_order_by_clause() {
        let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
        let expected = ast::OrderByExpression::new(vec![ast::OrderingTerm::new(path_expr_a.clone(), "asc")]);

        assert_eq!(order_by_clause("order by a asc"), Ok(("", expected)));
    }

    #[test]
    fn test_group_by_expression() {
        let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);

        let func_call_expr = ast::Expression::FuncCall(
            "time_bucket".to_string(),
            vec![
                ast::SelectExpression::Expression(
                    Box::new(ast::Expression::Value(ast::Value::StringLiteral(
                        "5 seconds".to_string(),
                    ))),
                    None,
                ),
                ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_a.clone())), None),
            ],
            None,
        );

        let group_by_ref_a = ast::GroupByReference::new(func_call_expr, Some("t".to_string()));
        let expected = ast::GroupByExpression::new(vec![group_by_ref_a], None);

        assert_eq!(
            group_by_expression("group by time_bucket(\"5 seconds\", a) as t "),
            Ok(("", expected))
        );
    }

    #[test]
    fn test_select_statement_with_order() {
        let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
        let path_expr_b = PathExpr::new(vec![PathSegment::AttrName("b".to_string())]);
        let path_expr_c = PathExpr::new(vec![PathSegment::AttrName("c".to_string())]);

        let select_exprs = vec![
            ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_a.clone())), None),
            ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_b.clone())), None),
            ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_c.clone())), None),
        ];

        let order_by_clause = ast::OrderByExpression::new(vec![ast::OrderingTerm::new(path_expr_a.clone(), "asc")]);
        let path_expr = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
        let table_reference = ast::TableReference::new(path_expr, None, None);
        let ans = ast::SelectStatement::new(
            false,
            SelectClause::SelectExpressions(select_exprs),
            FromClause::Tables(vec![table_reference]),
            None,
            None,
            None,
            Some(order_by_clause),
            None,
        );

        assert_eq!(select_query("select a, b, c from it order by a asc"), Ok(("", ans)));
    }

    #[test]
    fn test_select_statement_with_within_group() {
        let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
        let path_expr_b = PathExpr::new(vec![PathSegment::AttrName("b".to_string())]);
        let path_expr_c = PathExpr::new(vec![PathSegment::AttrName("c".to_string())]);

        let select_exprs = vec![
            ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_a.clone())), None),
            ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_c.clone())), None),
            ast::SelectExpression::Expression(
                Box::new(ast::Expression::FuncCall(
                    "percentile_disc".to_string(),
                    vec![ast::SelectExpression::Expression(
                        Box::new(ast::Expression::Value(ast::Value::Float(OrderedFloat::from(0.9)))),
                        None,
                    )],
                    Some(ast::WithinGroupClause::new(ast::OrderByExpression::new(vec![
                        ast::OrderingTerm::new(path_expr_b.clone(), "asc"),
                    ]))),
                )),
                None,
            ),
        ];

        let group_by_ref_a = ast::GroupByReference::new(ast::Expression::Column(path_expr_a.clone()), None);
        let group_by_ref_c = ast::GroupByReference::new(ast::Expression::Column(path_expr_c.clone()), None);
        let group_by_expr = ast::GroupByExpression::new(vec![group_by_ref_a, group_by_ref_c], None);

        let path_expr = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
        let table_reference = ast::TableReference::new(path_expr, None, None);
        let ans = ast::SelectStatement::new(
            false,
            SelectClause::SelectExpressions(select_exprs),
            FromClause::Tables(vec![table_reference]),
            None,
            Some(group_by_expr),
            None,
            None,
            None,
        );

        assert_eq!(
            select_query("select a, c, percentile_disc(0.9) within group (order by b asc) from it group by a, c "),
            Ok(("", ans))
        );
    }

    #[test]
    fn test_select_statement_with_as() {
        let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
        let path_expr_b = PathExpr::new(vec![PathSegment::AttrName("b".to_string())]);

        let select_exprs = vec![
            ast::SelectExpression::Expression(
                Box::new(ast::Expression::Column(path_expr_a.clone())),
                Some("aa".to_string()),
            ),
            ast::SelectExpression::Expression(
                Box::new(ast::Expression::FuncCall(
                    "foo".to_string(),
                    vec![ast::SelectExpression::Expression(
                        Box::new(ast::Expression::Column(path_expr_b.clone())),
                        None,
                    )],
                    None,
                )),
                Some("bb".to_string()),
            ),
            ast::SelectExpression::Expression(
                Box::new(ast::Expression::BinaryOperator(
                    ast::BinaryOperator::Plus,
                    Box::new(ast::Expression::Value(ast::Value::Integral(1))),
                    Box::new(ast::Expression::Value(ast::Value::Integral(1))),
                )),
                Some("cc".to_string()),
            ),
        ];

        let path_expr = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
        let table_reference = ast::TableReference::new(path_expr, None, None);
        let ans = ast::SelectStatement::new(
            false,
            SelectClause::SelectExpressions(select_exprs),
            FromClause::Tables(vec![table_reference]),
            None,
            None,
            None,
            None,
            None,
        );
        assert_eq!(
            select_query("select a as aa, foo( b ) as bb, 1+1 as cc from it"),
            Ok(("", ans))
        );
    }

    #[test]
    fn test_select_stmt_error() {
        assert_eq!(
            select_query("select select from it"),
            Err(nom::Err::Failure(nom::error::Error::new(
                " from it",
                nom::error::ErrorKind::Alpha
            )))
        );

        assert_eq!(
            select_query("select * from it where limit 1"),
            Err(nom::Err::Failure(nom::error::Error::new(
                " 1",
                nom::error::ErrorKind::Alpha
            )))
        );
    }

    #[test]
    fn test_select_distinct_parsing() {
        let result = select_query("select distinct a from it");
        assert!(result.is_ok());
        let (_, stmt) = result.unwrap();
        assert!(stmt.distinct);
    }

    #[test]
    fn test_select_without_distinct() {
        let result = select_query("select a from it");
        assert!(result.is_ok());
        let (_, stmt) = result.unwrap();
        assert!(!stmt.distinct);
    }

    #[test]
    fn test_parse_expression_atom() {
        let (_, ans) = parse_expression_atom("1").unwrap();
        let expected = ast::Expression::Value(ast::Value::Integral(1));

        assert_eq!(expected, ans);
    }

    #[test]
    fn test_parse_expression_op() {
        let (_, ans) = parse_expression_op("+").unwrap();
        let expected = "+";
        assert_eq!(expected, ans);

        let (_, ans) = parse_expression_op("*").unwrap();
        let expected = "*";
        assert_eq!(expected, ans);
    }

    #[test]
    fn test_parse_expression_at_precedence() {
        let (_, ans) = parse_expression_at_precedence(" 1 +1*2- 3", 1, &PRECEDENCE_TABLE).unwrap();
        let expected = ast::Expression::BinaryOperator(
            ast::BinaryOperator::Minus,
            Box::new(ast::Expression::BinaryOperator(
                ast::BinaryOperator::Plus,
                Box::new(ast::Expression::Value(ast::Value::Integral(1))),
                Box::new(ast::Expression::BinaryOperator(
                    ast::BinaryOperator::Times,
                    Box::new(ast::Expression::Value(ast::Value::Integral(1))),
                    Box::new(ast::Expression::Value(ast::Value::Integral(2))),
                )),
            )),
            Box::new(ast::Expression::Value(ast::Value::Integral(3))),
        );

        assert_eq!(expected, ans);
    }

    /// Arithmetic binds tighter than IS, LIKE, IN and BETWEEN, which bind tighter than `<`,
    /// `<=`, `>`, `>=`, which bind tighter than `=` and `!=`; every level is left-associative.
    /// A prefix NOT takes a whole comparison and binds tighter than AND.
    #[test]
    fn operator_precedence_levels() {
        use ast::BinaryOperator as Op;
        use ast::Expression as E;
        let col = |name: &str| E::Column(PathExpr::new(vec![PathSegment::AttrName(name.to_string())]));
        let int = |i: i64| E::Value(ast::Value::Integral(i));
        let string = |s: &str| E::Value(ast::Value::StringLiteral(s.to_string()));
        let bin = |op: Op, l: E, r: E| E::BinaryOperator(op, Box::new(l), Box::new(r));
        let negate = |e: E| E::UnaryOperator(ast::UnaryOperator::Not, Box::new(e));
        let parse = |text: &str| {
            let (rest, e) = expression(text).unwrap();
            assert_eq!(rest, "", "`{text}`: unconsumed input");
            e
        };

        // Arithmetic binds tighter than the predicates.
        assert_eq!(
            parse("a + b is null"),
            E::IsNull(Box::new(bin(Op::Plus, col("a"), col("b"))))
        );
        assert_eq!(
            parse("a * 2 not in (4, 5)"),
            E::NotIn(Box::new(bin(Op::Times, col("a"), int(2))), vec![int(4), int(5)])
        );
        assert_eq!(
            parse("s || 'z' like 'x%'"),
            E::Like(Box::new(bin(Op::Concat, col("s"), string("z"))), Box::new(string("x%")))
        );
        // The pattern and the bounds are arithmetic expressions; the AND of BETWEEN is not the
        // connective.
        assert_eq!(
            parse("s not like 'x' || '%'"),
            E::NotLike(Box::new(col("s")), Box::new(bin(Op::Concat, string("x"), string("%"))))
        );
        assert_eq!(
            parse("a between b - 1 and b + 1 and c"),
            bin(
                Op::And,
                E::Between(
                    Box::new(col("a")),
                    Box::new(bin(Op::Minus, col("b"), int(1))),
                    Box::new(bin(Op::Plus, col("b"), int(1)))
                ),
                col("c")
            )
        );
        // `=` and `!=` bind looser than `<`, `<=`, `>`, `>=`.
        assert_eq!(
            parse("a = b < c"),
            bin(Op::Equal, col("a"), bin(Op::LessThan, col("b"), col("c")))
        );
        assert_eq!(
            parse("a < b = c"),
            bin(Op::Equal, bin(Op::LessThan, col("a"), col("b")), col("c"))
        );
        assert_eq!(
            parse("a >= b != c <= d"),
            bin(
                Op::NotEqual,
                bin(Op::GreaterEqual, col("a"), col("b")),
                bin(Op::LessEqual, col("c"), col("d"))
            )
        );
        assert_eq!(
            parse("a < b < c"),
            bin(Op::LessThan, bin(Op::LessThan, col("a"), col("b")), col("c"))
        );
        // The predicates bind tighter than every comparison.
        assert_eq!(
            parse("flag = x in (1, 2)"),
            bin(Op::Equal, col("flag"), E::In(Box::new(col("x")), vec![int(1), int(2)]))
        );
        assert_eq!(
            parse("a = b is not null"),
            bin(Op::Equal, col("a"), E::IsNotNull(Box::new(col("b"))))
        );
        assert_eq!(
            parse("a < b like c"),
            bin(Op::LessThan, col("a"), E::Like(Box::new(col("b")), Box::new(col("c"))))
        );
        assert_eq!(
            parse("a like b = c"),
            bin(Op::Equal, E::Like(Box::new(col("a")), Box::new(col("b"))), col("c"))
        );
        assert_eq!(
            parse("a is null is missing"),
            E::IsMissing(Box::new(E::IsNull(Box::new(col("a")))))
        );
        // A prefix NOT takes a whole predicate and binds tighter than AND.
        assert_eq!(
            parse("not a + 1 between 2 and 3"),
            negate(E::Between(
                Box::new(bin(Op::Plus, col("a"), int(1))),
                Box::new(int(2)),
                Box::new(int(3))
            ))
        );
        assert_eq!(
            parse("not a < b = c and d"),
            bin(
                Op::And,
                negate(bin(Op::Equal, bin(Op::LessThan, col("a"), col("b")), col("c"))),
                col("d")
            )
        );
    }

    #[test]
    fn test_path_expr() {
        let (_, ans) = path_expr("a.b.c[0].d").unwrap();
        let path_segments = vec![
            ast::PathSegment::AttrName("a".to_string()),
            ast::PathSegment::AttrName("b".to_string()),
            ast::PathSegment::ArrayIndex("c".to_string(), 0),
            ast::PathSegment::AttrName("d".to_string()),
        ];
        let expected = ast::PathExpr::new(path_segments);
        assert_eq!(expected, ans);
    }

    #[test]
    fn test_wildcard_array_path() {
        let result = path_expr("a[*]");
        assert!(result.is_ok());
        let (_, pe) = result.unwrap();
        assert_eq!(pe.path_segments.len(), 2);
        assert_eq!(pe.path_segments[0], ast::PathSegment::AttrName("a".to_string()));
        assert_eq!(pe.path_segments[1], ast::PathSegment::Wildcard);
    }

    #[test]
    fn test_wildcard_attr_path() {
        let result = path_expr("a.*");
        assert!(result.is_ok());
        let (_, pe) = result.unwrap();
        assert_eq!(pe.path_segments.len(), 2);
        assert_eq!(pe.path_segments[0], ast::PathSegment::AttrName("a".to_string()));
        assert_eq!(pe.path_segments[1], ast::PathSegment::WildcardAttr);
    }

    #[test]
    fn test_wildcard_array_path_nested() {
        let result = path_expr("a.b[*].c");
        assert!(result.is_ok());
        let (_, pe) = result.unwrap();
        assert_eq!(pe.path_segments.len(), 4);
        assert_eq!(pe.path_segments[0], ast::PathSegment::AttrName("a".to_string()));
        assert_eq!(pe.path_segments[1], ast::PathSegment::AttrName("b".to_string()));
        assert_eq!(pe.path_segments[2], ast::PathSegment::Wildcard);
        assert_eq!(pe.path_segments[3], ast::PathSegment::AttrName("c".to_string()));
    }

    #[test]
    fn test_wildcard_attr_path_nested() {
        let result = path_expr("a.b.*");
        assert!(result.is_ok());
        let (_, pe) = result.unwrap();
        assert_eq!(pe.path_segments.len(), 3);
        assert_eq!(pe.path_segments[0], ast::PathSegment::AttrName("a".to_string()));
        assert_eq!(pe.path_segments[1], ast::PathSegment::AttrName("b".to_string()));
        assert_eq!(pe.path_segments[2], ast::PathSegment::WildcardAttr);
    }

    #[test]
    fn test_single_quote_literal_string() {
        let (_, ans) = single_quote_string_literal("'a'").unwrap();
        let expected = "a".to_string();
        assert_eq!(expected, ans);
    }

    /// SQL string literals: the quote character is written twice inside a literal, and a
    /// backslash is an ordinary character.
    #[test]
    fn doubled_quotes_in_string_literals() {
        let single = single_quote_string_literal;
        assert_eq!(single("'it''s' rest"), Ok((" rest", "it's".to_string())));
        assert_eq!(single("''''"), Ok(("", "'".to_string())));
        assert_eq!(single("'' and x"), Ok((" and x", String::new())));
        assert_eq!(single("'a\\d+'"), Ok(("", "a\\d+".to_string())));
        assert_eq!(single("'say \"hi\"'"), Ok(("", "say \"hi\"".to_string())));
        assert!(single("'it''s").is_err(), "unterminated");

        let double = double_quote_string_literal;
        let string = |s: &str| ast::Value::StringLiteral(s.to_string());
        assert_eq!(double("\"say \"\"hi\"\"\""), Ok(("", string("say \"hi\""))));
        assert_eq!(double("\"\"\"\""), Ok(("", string("\""))));
        assert_eq!(double("\"\""), Ok(("", string(""))));
        assert_eq!(double("\"it's\""), Ok(("", string("it's"))));
        // A backslash does not escape the quote after it.
        assert_eq!(double("\"a\\\"b\""), Ok(("b\"", string("a\\"))));
    }

    #[test]
    fn test_tuple_constructor() {
        let (_, ans) = tuple_constructor("{'a':a, 'b':b}").unwrap();
        let key_values = vec![
            (
                "a".to_string(),
                ast::Expression::Column(ast::PathExpr::new(vec![ast::PathSegment::AttrName("a".to_string())])),
            ),
            (
                "b".to_string(),
                ast::Expression::Column(ast::PathExpr::new(vec![ast::PathSegment::AttrName("b".to_string())])),
            ),
        ];

        let expected = ast::TupleConstructor { key_values };
        assert_eq!(expected, ans);
    }

    #[test]
    fn test_array_constructor() {
        let (_, ans) = array_constructor("[a, b]").unwrap();
        let values = vec![
            ast::Expression::Column(ast::PathExpr::new(vec![ast::PathSegment::AttrName("a".to_string())])),
            ast::Expression::Column(ast::PathExpr::new(vec![ast::PathSegment::AttrName("b".to_string())])),
        ];

        let expected = ast::ArrayConstructor { values };
        assert_eq!(expected, ans);
    }

    #[test]
    fn test_value_constructor() {
        let (_, ans) = value_constructor(" value [a, b]").unwrap();
        let values = vec![
            ast::Expression::Column(ast::PathExpr::new(vec![ast::PathSegment::AttrName("a".to_string())])),
            ast::Expression::Column(ast::PathExpr::new(vec![ast::PathSegment::AttrName("b".to_string())])),
        ];

        let expected =
            ast::SelectClause::ValueConstructor(ast::ValueConstructor::ArrayConstructor(ast::ArrayConstructor {
                values,
            }));
        assert_eq!(expected, ans);

        let (_, ans) = value_constructor(" value a").unwrap();
        let expr = ast::Expression::Column(ast::PathExpr::new(vec![ast::PathSegment::AttrName("a".to_string())]));
        let expected = ast::SelectClause::ValueConstructor(ast::ValueConstructor::Expression(expr));
        assert_eq!(expected, ans);
    }

    #[test]
    fn test_mixed_case_query() {
        let result = select_query("SELECT a FROM it WHERE a = 1");
        assert!(result.is_ok());
    }

    #[test]
    fn test_string_literal_case_preserved() {
        let result = select_query("select a from it where a = \"Alice\"");
        match result {
            Ok((_, stmt)) => {
                if let Some(where_expr) = stmt.where_expr_opt {
                    match where_expr.expr {
                        ast::Expression::BinaryOperator(_, _, right) => match *right {
                            ast::Expression::Value(ast::Value::StringLiteral(s)) => {
                                assert_eq!(s, "Alice");
                            }
                            _ => panic!("Expected string literal"),
                        },
                        _ => panic!("Expected binary operator"),
                    }
                }
            }
            Err(e) => panic!("Parse failed: {:?}", e),
        }
    }

    #[test]
    fn test_keyword_as_identifier_rejected_case_insensitive() {
        assert!(identifier::<nom::error::Error<&str>>("SELECT").is_err());
        assert!(identifier::<nom::error::Error<&str>>("From").is_err());
        assert!(identifier::<nom::error::Error<&str>>("WHERE").is_err());
        assert!(identifier::<nom::error::Error<&str>>("having").is_err());
    }

    #[test]
    fn test_uppercase_logical_operators() {
        let result = select_query("SELECT a FROM it WHERE a = 1 AND b = 2");
        assert!(
            result.is_ok(),
            "Uppercase AND should parse successfully, got: {:?}",
            result
        );
        let result = select_query("SELECT a FROM it WHERE a = 1 OR b = 2");
        assert!(
            result.is_ok(),
            "Uppercase OR should parse successfully, got: {:?}",
            result
        );
    }

    #[test]
    fn test_null_literal() {
        let result = expression("null");
        assert!(result.is_ok(), "null literal should parse, got: {:?}", result);
        let (_, expr) = result.unwrap();
        assert_eq!(expr, ast::Expression::Value(ast::Value::Null));
    }

    #[test]
    fn test_null_literal_uppercase() {
        let result = expression("NULL");
        assert!(result.is_ok(), "NULL literal should parse, got: {:?}", result);
        let (_, expr) = result.unwrap();
        assert_eq!(expr, ast::Expression::Value(ast::Value::Null));
    }

    #[test]
    fn test_missing_literal() {
        let result = expression("missing");
        assert!(result.is_ok(), "missing literal should parse, got: {:?}", result);
        let (_, expr) = result.unwrap();
        assert_eq!(expr, ast::Expression::Value(ast::Value::Missing));
    }

    #[test]
    fn test_is_null_parsing() {
        let result = select_query("select a from it where a is null");
        assert!(result.is_ok(), "IS NULL should parse, got: {:?}", result);

        let result = select_query("select a from it where a IS NULL");
        assert!(result.is_ok(), "IS NULL uppercase should parse, got: {:?}", result);
    }

    #[test]
    fn postfix_and_cast_expressions_leave_following_clauses_parseable() {
        for sql in [
            "select x from it where x in (1,2) order by x asc",
            "select x from it where x not in (1,2) limit 1",
            "select x from it where x is not null order by x desc limit 2",
            "select x from it where cast(x as boolean) order by x asc",
            "select count(*) as n from it where x in (1,2) group by x having n > 0 order by x asc",
            "select x from it where x in (1,2)\norder by x asc",
        ] {
            let (remaining, _) = query(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
            assert!(remaining.trim().is_empty(), "{sql}: unconsumed {remaining:?}");
        }
    }

    #[test]
    fn test_is_not_null_parsing() {
        let result = select_query("select a from it where a is not null");
        assert!(result.is_ok(), "IS NOT NULL should parse, got: {:?}", result);
    }

    #[test]
    fn test_is_missing_parsing() {
        let result = select_query("select a from it where a is missing");
        assert!(result.is_ok(), "IS MISSING should parse, got: {:?}", result);
    }

    #[test]
    fn test_is_not_missing_parsing() {
        let result = select_query("select a from it where a is not missing");
        assert!(result.is_ok(), "IS NOT MISSING should parse, got: {:?}", result);
    }

    #[test]
    fn test_is_null_expression_structure() {
        let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
        let expected = ast::Expression::IsNull(Box::new(ast::Expression::Column(path_expr_a)));
        let result = expression("a is null");
        assert!(result.is_ok(), "a is null should parse, got: {:?}", result);
        let (_, expr) = result.unwrap();
        assert_eq!(expr, expected);
    }

    #[test]
    fn test_is_not_null_expression_structure() {
        let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
        let expected = ast::Expression::IsNotNull(Box::new(ast::Expression::Column(path_expr_a)));
        let result = expression("a is not null");
        assert!(result.is_ok(), "a is not null should parse, got: {:?}", result);
        let (_, expr) = result.unwrap();
        assert_eq!(expr, expected);
    }

    #[test]
    fn test_is_missing_expression_structure() {
        let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
        let expected = ast::Expression::IsMissing(Box::new(ast::Expression::Column(path_expr_a)));
        let result = expression("a is missing");
        assert!(result.is_ok(), "a is missing should parse, got: {:?}", result);
        let (_, expr) = result.unwrap();
        assert_eq!(expr, expected);
    }

    #[test]
    fn test_is_not_missing_expression_structure() {
        let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
        let expected = ast::Expression::IsNotMissing(Box::new(ast::Expression::Column(path_expr_a)));
        let result = expression("a is not missing");
        assert!(result.is_ok(), "a is not missing should parse, got: {:?}", result);
        let (_, expr) = result.unwrap();
        assert_eq!(expr, expected);
    }

    #[test]
    fn test_string_concat_parsing() {
        let result = expression("a || b");
        assert!(result.is_ok(), "|| should parse, got: {:?}", result);
        let (_, expr) = result.unwrap();
        let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
        let path_expr_b = PathExpr::new(vec![PathSegment::AttrName("b".to_string())]);
        let expected = ast::Expression::BinaryOperator(
            ast::BinaryOperator::Concat,
            Box::new(ast::Expression::Column(path_expr_a)),
            Box::new(ast::Expression::Column(path_expr_b)),
        );
        assert_eq!(expr, expected);
    }

    #[test]
    fn test_string_concat_chained() {
        let result = expression("a || b || c");
        assert!(result.is_ok(), "chained || should parse, got: {:?}", result);
        let (_, expr) = result.unwrap();
        // Left-associative: (a || b) || c
        let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
        let path_expr_b = PathExpr::new(vec![PathSegment::AttrName("b".to_string())]);
        let path_expr_c = PathExpr::new(vec![PathSegment::AttrName("c".to_string())]);
        let expected = ast::Expression::BinaryOperator(
            ast::BinaryOperator::Concat,
            Box::new(ast::Expression::BinaryOperator(
                ast::BinaryOperator::Concat,
                Box::new(ast::Expression::Column(path_expr_a)),
                Box::new(ast::Expression::Column(path_expr_b)),
            )),
            Box::new(ast::Expression::Column(path_expr_c)),
        );
        assert_eq!(expr, expected);
    }

    #[test]
    fn test_like_parsing() {
        let result = select_query("select a from it where a like \"%foo%\"");
        assert!(result.is_ok(), "LIKE should parse, got: {:?}", result);
    }

    #[test]
    fn test_not_like_parsing() {
        let result = select_query("select a from it where a not like \"%foo%\"");
        assert!(result.is_ok(), "NOT LIKE should parse, got: {:?}", result);
    }

    #[test]
    fn test_like_expression_structure() {
        let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
        let expected = ast::Expression::Like(
            Box::new(ast::Expression::Column(path_expr_a)),
            Box::new(ast::Expression::Value(ast::Value::StringLiteral("%foo%".to_string()))),
        );
        let result = expression("a like \"%foo%\"");
        assert!(result.is_ok(), "a like should parse, got: {:?}", result);
        let (_, expr) = result.unwrap();
        assert_eq!(expr, expected);
    }

    #[test]
    fn test_not_like_expression_structure() {
        let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
        let expected = ast::Expression::NotLike(
            Box::new(ast::Expression::Column(path_expr_a)),
            Box::new(ast::Expression::Value(ast::Value::StringLiteral("%foo%".to_string()))),
        );
        let result = expression("a not like \"%foo%\"");
        assert!(result.is_ok(), "a not like should parse, got: {:?}", result);
        let (_, expr) = result.unwrap();
        assert_eq!(expr, expected);
    }

    #[test]
    fn test_like_case_insensitive_keyword() {
        let result = select_query("select a from it where a LIKE \"%foo%\"");
        assert!(result.is_ok(), "LIKE uppercase should parse, got: {:?}", result);
        let result = select_query("select a from it where a NOT LIKE \"%foo%\"");
        assert!(result.is_ok(), "NOT LIKE uppercase should parse, got: {:?}", result);
    }

    #[test]
    fn test_like_with_and() {
        // LIKE should work with AND/OR
        let result = select_query("select a from it where a like \"%foo%\" and b = 1");
        assert!(result.is_ok(), "LIKE with AND should parse, got: {:?}", result);
    }

    #[test]
    fn test_comparison_operators_prefer_longest_token() {
        for query in ["select a from it where a >= 1", "select a from it where a <= 1"] {
            let (remaining, _) = select_query(query).unwrap();
            assert_eq!(remaining, "", "query was only partially parsed: {query}");
        }
    }

    #[test]
    fn test_logical_operator_does_not_consume_order_keyword_prefix() {
        let query = "select a from it where a > 0 order by a asc";
        let (remaining, _) = select_query(query).unwrap();
        assert_eq!(remaining, "");
    }

    #[test]
    fn test_between_parsing() {
        let result = select_query("select a from it where a between 1 and 10");
        assert!(result.is_ok(), "BETWEEN should parse, got: {:?}", result);
    }

    #[test]
    fn test_not_between_parsing() {
        let result = select_query("select a from it where a not between 1 and 10");
        assert!(result.is_ok(), "NOT BETWEEN should parse, got: {:?}", result);
    }

    #[test]
    fn test_between_case_insensitive() {
        let result = select_query("SELECT a FROM it WHERE a BETWEEN 1 AND 10");
        assert!(result.is_ok(), "BETWEEN uppercase should parse, got: {:?}", result);
    }

    #[test]
    fn test_between_expression_structure() {
        let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
        let expected = ast::Expression::Between(
            Box::new(ast::Expression::Column(path_expr_a)),
            Box::new(ast::Expression::Value(ast::Value::Integral(1))),
            Box::new(ast::Expression::Value(ast::Value::Integral(10))),
        );
        let result = expression("a between 1 and 10");
        assert!(result.is_ok(), "a between 1 and 10 should parse, got: {:?}", result);
        let (_, expr) = result.unwrap();
        assert_eq!(expr, expected);
    }

    #[test]
    fn test_not_between_expression_structure() {
        let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
        let expected = ast::Expression::NotBetween(
            Box::new(ast::Expression::Column(path_expr_a)),
            Box::new(ast::Expression::Value(ast::Value::Integral(1))),
            Box::new(ast::Expression::Value(ast::Value::Integral(10))),
        );
        let result = expression("a not between 1 and 10");
        assert!(result.is_ok(), "a not between 1 and 10 should parse, got: {:?}", result);
        let (_, expr) = result.unwrap();
        assert_eq!(expr, expected);
    }

    #[test]
    fn test_between_with_logical_and() {
        // The AND inside BETWEEN should not be consumed as a logical AND
        let result = select_query("select a from it where a between 1 and 10 and b = 1");
        assert!(
            result.is_ok(),
            "BETWEEN with trailing AND should parse, got: {:?}",
            result
        );
    }

    #[test]
    fn test_in_parsing() {
        let result = select_query("select a from it where a in (1, 2, 3)");
        assert!(result.is_ok(), "IN should parse, got: {:?}", result);
    }

    #[test]
    fn test_not_in_parsing() {
        let result = select_query("select a from it where a not in (1, 2, 3)");
        assert!(result.is_ok(), "NOT IN should parse, got: {:?}", result);
    }

    #[test]
    fn test_in_expression_structure() {
        let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
        let expected = ast::Expression::In(
            Box::new(ast::Expression::Column(path_expr_a)),
            vec![
                ast::Expression::Value(ast::Value::Integral(1)),
                ast::Expression::Value(ast::Value::Integral(2)),
                ast::Expression::Value(ast::Value::Integral(3)),
            ],
        );
        let result = expression("a in (1, 2, 3)");
        assert!(result.is_ok(), "a in (1, 2, 3) should parse, got: {:?}", result);
        let (_, expr) = result.unwrap();
        assert_eq!(expr, expected);
    }

    #[test]
    fn test_not_in_expression_structure() {
        let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
        let expected = ast::Expression::NotIn(
            Box::new(ast::Expression::Column(path_expr_a)),
            vec![
                ast::Expression::Value(ast::Value::Integral(1)),
                ast::Expression::Value(ast::Value::Integral(2)),
                ast::Expression::Value(ast::Value::Integral(3)),
            ],
        );
        let result = expression("a not in (1, 2, 3)");
        assert!(result.is_ok(), "a not in (1, 2, 3) should parse, got: {:?}", result);
        let (_, expr) = result.unwrap();
        assert_eq!(expr, expected);
    }

    #[test]
    fn test_in_case_insensitive() {
        let result = select_query("select a from it where a IN (1, 2)");
        assert!(result.is_ok(), "IN uppercase should parse, got: {:?}", result);
        let result = select_query("select a from it where a NOT IN (1, 2)");
        assert!(result.is_ok(), "NOT IN uppercase should parse, got: {:?}", result);
    }

    #[test]
    fn test_in_with_and() {
        let result = select_query("select a from it where a in (1, 2, 3) and b = 1");
        assert!(result.is_ok(), "IN with AND should parse, got: {:?}", result);
    }

    #[test]
    fn test_coalesce_parsing() {
        // coalesce parses as a FuncCall through the existing func_call parser
        let result = expression("coalesce(a, b)");
        assert!(result.is_ok(), "coalesce(a, b) should parse, got: {:?}", result);
        let (_, expr) = result.unwrap();
        match expr {
            ast::Expression::FuncCall(name, args, _) => {
                assert_eq!(name, "coalesce");
                assert_eq!(args.len(), 2);
            }
            other => panic!("Expected FuncCall, got {:?}", other),
        }
    }

    #[test]
    fn test_coalesce_three_args_parsing() {
        let result = expression("coalesce(a, b, c)");
        assert!(result.is_ok(), "coalesce(a, b, c) should parse, got: {:?}", result);
        let (_, expr) = result.unwrap();
        match expr {
            ast::Expression::FuncCall(name, args, _) => {
                assert_eq!(name, "coalesce");
                assert_eq!(args.len(), 3);
            }
            other => panic!("Expected FuncCall, got {:?}", other),
        }
    }

    #[test]
    fn test_nullif_parsing() {
        let result = expression("nullif(a, b)");
        assert!(result.is_ok(), "nullif(a, b) should parse, got: {:?}", result);
        let (_, expr) = result.unwrap();
        match expr {
            ast::Expression::FuncCall(name, args, _) => {
                assert_eq!(name, "nullif");
                assert_eq!(args.len(), 2);
            }
            other => panic!("Expected FuncCall, got {:?}", other),
        }
    }

    #[test]
    fn test_coalesce_in_select() {
        let result = select_query("select coalesce(a, b) from it");
        assert!(result.is_ok(), "COALESCE in SELECT should parse, got: {:?}", result);
    }

    #[test]
    fn test_nullif_in_select() {
        let result = select_query("select nullif(a, b) from it");
        assert!(result.is_ok(), "NULLIF in SELECT should parse, got: {:?}", result);
    }

    #[test]
    fn test_coalesce_in_where() {
        let result = select_query("select a from it where coalesce(a, 0) > 1");
        assert!(result.is_ok(), "COALESCE in WHERE should parse, got: {:?}", result);
    }

    #[test]
    fn test_nullif_in_where() {
        let result = select_query("select a from it where nullif(a, 0) > 1");
        assert!(result.is_ok(), "NULLIF in WHERE should parse, got: {:?}", result);
    }

    #[test]
    fn test_cast_parsing() {
        let result = expression("cast(a as int)");
        assert!(result.is_ok(), "cast(a as int) should parse, got: {:?}", result);
        let (_, expr) = result.unwrap();
        let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
        let expected = ast::Expression::Cast(Box::new(ast::Expression::Column(path_expr_a)), ast::CastType::Int);
        assert_eq!(expr, expected);
    }

    #[test]
    fn test_cast_parsing_uppercase() {
        let result = expression("CAST(a AS VARCHAR)");
        assert!(result.is_ok(), "CAST(a AS VARCHAR) should parse, got: {:?}", result);
        let (_, expr) = result.unwrap();
        let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
        let expected = ast::Expression::Cast(Box::new(ast::Expression::Column(path_expr_a)), ast::CastType::Varchar);
        assert_eq!(expr, expected);
    }

    #[test]
    fn test_cast_float_type() {
        let result = expression("cast(a as float)");
        assert!(result.is_ok(), "cast(a as float) should parse, got: {:?}", result);
        let (_, expr) = result.unwrap();
        match expr {
            ast::Expression::Cast(_, ast::CastType::Float) => {}
            other => panic!("Expected Cast with Float, got {:?}", other),
        }
    }

    #[test]
    fn test_cast_boolean_type() {
        let result = expression("cast(a as boolean)");
        assert!(result.is_ok(), "cast(a as boolean) should parse, got: {:?}", result);
        let (_, expr) = result.unwrap();
        match expr {
            ast::Expression::Cast(_, ast::CastType::Boolean) => {}
            other => panic!("Expected Cast with Boolean, got {:?}", other),
        }
    }

    #[test]
    fn test_cast_bool_alias() {
        let result = expression("cast(a as bool)");
        assert!(result.is_ok(), "cast(a as bool) should parse, got: {:?}", result);
        let (_, expr) = result.unwrap();
        match expr {
            ast::Expression::Cast(_, ast::CastType::Boolean) => {}
            other => panic!("Expected Cast with Boolean, got {:?}", other),
        }
    }

    #[test]
    fn test_cast_integer_alias() {
        let result = expression("cast(a as integer)");
        assert!(result.is_ok(), "cast(a as integer) should parse, got: {:?}", result);
        let (_, expr) = result.unwrap();
        match expr {
            ast::Expression::Cast(_, ast::CastType::Int) => {}
            other => panic!("Expected Cast with Int, got {:?}", other),
        }
    }

    #[test]
    fn test_cast_string_alias() {
        let result = expression("cast(a as string)");
        assert!(result.is_ok(), "cast(a as string) should parse, got: {:?}", result);
        let (_, expr) = result.unwrap();
        match expr {
            ast::Expression::Cast(_, ast::CastType::Varchar) => {}
            other => panic!("Expected Cast with Varchar, got {:?}", other),
        }
    }

    #[test]
    fn test_cast_in_select() {
        let result = select_query("select cast(a as int) from it");
        assert!(result.is_ok(), "CAST in SELECT should parse, got: {:?}", result);
    }

    #[test]
    fn test_cast_in_where() {
        let result = select_query("select a from it where cast(a as int) > 1");
        assert!(result.is_ok(), "CAST in WHERE should parse, got: {:?}", result);
    }

    #[test]
    fn test_cast_with_expression() {
        let result = expression("cast(a + b as varchar)");
        assert!(result.is_ok(), "cast(a + b as varchar) should parse, got: {:?}", result);
    }

    #[test]
    fn test_cross_join_parsing() {
        let result = select_query("select a.x, b.y from it as a cross join it as b");
        assert!(result.is_ok(), "CROSS JOIN should parse, got: {:?}", result);
        let (_, stmt) = result.unwrap();
        match &stmt.from_clause {
            FromClause::Tables(refs) => {
                assert_eq!(refs.len(), 2);
                assert_eq!(refs[0].as_clause, Some("a".to_string()));
                assert_eq!(refs[1].as_clause, Some("b".to_string()));
            }
            other => panic!("Expected FromClause::Tables, got: {:?}", other),
        }
    }

    #[test]
    fn test_cross_join_case_insensitive() {
        let result = select_query("select a.x from it as a CROSS JOIN it as b");
        assert!(result.is_ok(), "CROSS JOIN (uppercase) should parse, got: {:?}", result);
        let (_, stmt) = result.unwrap();
        match &stmt.from_clause {
            FromClause::Tables(refs) => assert_eq!(refs.len(), 2),
            other => panic!("Expected FromClause::Tables, got: {:?}", other),
        }
    }

    #[test]
    fn test_cross_join_and_comma_both_work() {
        // Comma-separated FROM items (implicit cross join)
        let result1 = select_query("select a.x from it as a, it as b");
        assert!(result1.is_ok(), "Comma-separated FROM should parse, got: {:?}", result1);
        let (_, stmt1) = result1.unwrap();
        match &stmt1.from_clause {
            FromClause::Tables(refs) => assert_eq!(refs.len(), 2),
            other => panic!("Expected FromClause::Tables, got: {:?}", other),
        }

        // Explicit CROSS JOIN
        let result2 = select_query("select a.x from it as a cross join it as b");
        assert!(result2.is_ok(), "CROSS JOIN should parse, got: {:?}", result2);
        let (_, stmt2) = result2.unwrap();
        match &stmt2.from_clause {
            FromClause::Tables(refs) => assert_eq!(refs.len(), 2),
            other => panic!("Expected FromClause::Tables, got: {:?}", other),
        }
    }

    #[test]
    fn test_cross_join_with_where() {
        let result = select_query("select a.x, b.y from it as a cross join it as b where a.x = b.y");
        assert!(result.is_ok(), "CROSS JOIN with WHERE should parse, got: {:?}", result);
    }

    #[test]
    fn test_cross_join_three_way() {
        let result = select_query("select * from it as a cross join it as b cross join it as c");
        assert!(result.is_ok(), "Three-way CROSS JOIN should parse, got: {:?}", result);
        let (_, stmt) = result.unwrap();
        match &stmt.from_clause {
            FromClause::Tables(refs) => assert_eq!(refs.len(), 3),
            other => panic!("Expected FromClause::Tables, got: {:?}", other),
        }
    }

    #[test]
    fn test_left_join_parsing() {
        let result = select_query("select a.x, b.x from it as a left join it as b on a.x = b.x");
        assert!(result.is_ok(), "LEFT JOIN should parse, got: {:?}", result);
        let (_, stmt) = result.unwrap();
        match &stmt.from_clause {
            FromClause::Join {
                join_type, condition, ..
            } => {
                assert_eq!(*join_type, JoinType::Left);
                assert!(condition.is_some());
            }
            other => panic!("Expected FromClause::Join, got: {:?}", other),
        }
    }

    #[test]
    fn test_left_outer_join_parsing() {
        let result = select_query("select a.x, b.x from it as a left outer join it as b on a.x = b.x");
        assert!(result.is_ok(), "LEFT OUTER JOIN should parse, got: {:?}", result);
        let (_, stmt) = result.unwrap();
        match &stmt.from_clause {
            FromClause::Join {
                join_type, condition, ..
            } => {
                assert_eq!(*join_type, JoinType::Left);
                assert!(condition.is_some());
            }
            other => panic!("Expected FromClause::Join, got: {:?}", other),
        }
    }

    #[test]
    fn test_subquery_in_where() {
        let result = select_query("select a from it where a = (select max(a) from it)");
        assert!(result.is_ok(), "Subquery in WHERE should parse, got: {:?}", result);
    }

    #[test]
    fn test_subquery_in_select() {
        let result = select_query("select a, (select count(*) from it) as total from it");
        assert!(result.is_ok(), "Subquery in SELECT should parse, got: {:?}", result);
    }

    #[test]
    fn test_union_parsing() {
        let result = query("select a from it union select b from it");
        assert!(result.is_ok(), "UNION should parse, got: {:?}", result);
    }

    #[test]
    fn test_union_all_parsing() {
        let result = query("select a from it union all select b from it");
        assert!(result.is_ok(), "UNION ALL should parse, got: {:?}", result);
    }

    #[test]
    fn test_intersect_parsing() {
        let result = query("select a from it intersect select b from it");
        assert!(result.is_ok(), "INTERSECT should parse, got: {:?}", result);
    }

    #[test]
    fn test_except_parsing() {
        let result = query("select a from it except select b from it");
        assert!(result.is_ok(), "EXCEPT should parse, got: {:?}", result);
    }

    #[test]
    fn test_parse_inner_join() {
        let input = "SELECT a.x, b.y FROM a INNER JOIN b ON a.id = b.id";
        let result = query(input);
        assert!(result.is_ok(), "INNER JOIN should parse, got: {:?}", result);
    }

    #[test]
    fn test_parse_bare_join() {
        let input = "SELECT a.x, b.y FROM a JOIN b ON a.id = b.id";
        let result = query(input);
        assert!(result.is_ok(), "Bare JOIN should parse, got: {:?}", result);
    }

    #[test]
    fn test_parse_right_join() {
        let input = "SELECT a.x, b.y FROM a RIGHT JOIN b ON a.id = b.id";
        let result = query(input);
        assert!(result.is_ok(), "RIGHT JOIN should parse, got: {:?}", result);
    }

    #[test]
    fn test_parse_right_outer_join() {
        let input = "SELECT a.x, b.y FROM a RIGHT OUTER JOIN b ON a.id = b.id";
        let result = query(input);
        assert!(result.is_ok(), "RIGHT OUTER JOIN should parse, got: {:?}", result);
    }

    #[test]
    fn test_parse_not_equal_diamond_operator() {
        let parsed = select_query("select a from it where a <> 1 and b <> 'x'").unwrap();
        assert_eq!(parsed.0, "");
        let expected = select_query("select a from it where a != 1 and b != 'x'").unwrap();
        assert_eq!(parsed.1, expected.1);
    }

    #[test]
    fn test_parse_order_by_optional_asc_default() {
        let parsed = select_query("select a, b from it order by a, b desc, c").unwrap();
        assert_eq!(parsed.0, "");
        let expected = select_query("select a, b from it order by a asc, b desc, c asc").unwrap();
        assert_eq!(parsed.1, expected.1);

        let wg_default = select_query("select percentile_disc(0.5) within group (order by a) from it").unwrap();
        let wg_asc = select_query("select percentile_disc(0.5) within group (order by a asc) from it").unwrap();
        assert_eq!(wg_default.1, wg_asc.1);
    }

    #[test]
    fn test_parse_limit_and_offset_variants() {
        let lim_off = select_query("select a from it limit 10 offset 5").unwrap();
        assert_eq!(lim_off.0, "");
        let off_lim = select_query("select a from it offset 5 limit 10").unwrap();
        assert_eq!(off_lim.0, "");
        assert_eq!(lim_off.1, off_lim.1);
        assert_eq!(lim_off.1.limit_expr_opt, Some(ast::LimitExpression::new(10)));
        assert_eq!(lim_off.1.offset_expr_opt, Some(ast::OffsetExpression::new(5)));

        let standalone = select_query("select a from it offset 7").unwrap();
        assert_eq!(standalone.0, "");
        assert_eq!(standalone.1.limit_expr_opt, None);
        assert_eq!(standalone.1.offset_expr_opt, Some(ast::OffsetExpression::new(7)));

        // Column literally named `offset` remains parseable alongside an OFFSET clause.
        let col_named_offset = select_query("select offset from it order by offset limit 3 offset 1").unwrap();
        assert_eq!(col_named_offset.0, "");
        assert_eq!(col_named_offset.1.limit_expr_opt, Some(ast::LimitExpression::new(3)));
        assert_eq!(col_named_offset.1.offset_expr_opt, Some(ast::OffsetExpression::new(1)));
    }

    #[test]
    fn test_parse_with_ctes_single_chained_and_setop() {
        let single = query("WITH active AS (SELECT k, x FROM it WHERE x > 0) SELECT k FROM active").unwrap();
        assert_eq!(single.0, "");
        match single.1 {
            ast::Query::With { ctes, .. } => {
                assert_eq!(ctes.len(), 1);
                assert_eq!(ctes[0].name, "active");
            }
            other => panic!("expected Query::With, got {:?}", other),
        }

        let chained = query(
            "WITH a AS (SELECT k, x FROM it), b AS (SELECT k FROM a UNION ALL SELECT k FROM other) SELECT k FROM b",
        )
        .unwrap();
        assert_eq!(chained.0, "");
        match chained.1 {
            ast::Query::With { ctes, .. } => {
                assert_eq!(ctes.len(), 2);
                assert_eq!(ctes[0].name, "a");
                assert_eq!(ctes[1].name, "b");
            }
            other => panic!("expected Query::With, got {:?}", other),
        }
    }

    #[test]
    fn test_parse_in_subquery_and_exists() {
        let in_sub = query("SELECT k FROM a WHERE k IN (SELECT k FROM b WHERE x > 1)").unwrap();
        assert_eq!(in_sub.0, "");
        if let ast::Query::Select(stmt) = in_sub.1 {
            assert!(matches!(
                stmt.where_expr_opt.unwrap().expr,
                ast::Expression::InSubquery(_, _)
            ));
        } else {
            panic!("expected Select");
        }

        let not_in_sub = query("SELECT k FROM a WHERE k NOT IN (SELECT k FROM b UNION SELECT k FROM c)").unwrap();
        assert_eq!(not_in_sub.0, "");
        if let ast::Query::Select(stmt) = not_in_sub.1 {
            assert!(matches!(
                stmt.where_expr_opt.unwrap().expr,
                ast::Expression::NotInSubquery(_, _)
            ));
        } else {
            panic!("expected Select");
        }

        let exists = query("SELECT k FROM a WHERE EXISTS (SELECT 1 FROM b) AND NOT EXISTS (SELECT k FROM c)").unwrap();
        assert_eq!(exists.0, "");
        if let ast::Query::Select(stmt) = exists.1 {
            match stmt.where_expr_opt.unwrap().expr {
                ast::Expression::BinaryOperator(ast::BinaryOperator::And, l, r) => {
                    assert!(matches!(*l, ast::Expression::Exists(_)));
                    assert!(matches!(
                        *r,
                        ast::Expression::UnaryOperator(ast::UnaryOperator::Not, inner)
                            if matches!(*inner, ast::Expression::Exists(_))
                    ));
                }
                other => panic!("expected Exists AND NOT Exists, got {:?}", other),
            }
        } else {
            panic!("expected Select");
        }
    }
}
