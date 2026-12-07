//! Builds the logical plan from the AST: resolves tables, separates aggregates from scalar
//! projection, binds HAVING, and places Filter, Map, GroupBy, Distinct, OrderBy, Limit, joins
//! and set operations according to query semantics.

use super::types;
use crate::common::types as common;
#[cfg(test)]
use crate::common::types::ParsingContext;
use crate::execution;
use crate::functions::FunctionRegistry;
use crate::functions::registry::RegistryError;
use crate::logical::types::Named;
use crate::syntax::ast;
use crate::syntax::ast::{FromClause, JoinType, PathExpr, PathSegment, TableReference};
use hashbrown::{HashMap, HashSet};
use std::sync::Arc;

#[derive(thiserror::Error, Debug, Clone, PartialEq, Eq)]
pub enum ParseError {
    #[error("Type Mismatch")]
    TypeMismatch,
    #[error("Not Aggregate Function")]
    NotAggregateFunction,
    #[error("Group By statement but no aggregate function provided")]
    GroupByWithoutAggregateFunction,
    #[error("Group By statement mismatch with the non-aggregate fields")]
    GroupByFieldsMismatch,
    #[error("Invalid Arguments: {0}")]
    InvalidArguments(String),
    #[error("Unknown function '{0}'")]
    UnknownFunction(String),
    #[error("Having clause but no Group By clause provided")]
    HavingClauseWithoutGroupBy,
    #[error("Invalid table reference in From Clause")]
    FromClausePathInvalidTableReference,
    #[error("Using 'as' to define an alias is required in From Clause for nested path expr")]
    FromClauseMissingAsForPathExpr,
    #[error("Unknown table '{0}'. Available tables: {1}")]
    UnknownTable(String, String),
    #[error("unknown column `{0}`. Available columns: {1}")]
    UnknownColumn(String, String),
    #[error("Stdin cannot be used as the right side of a join (it can only be read once)")]
    StdinInJoinRightSide,
    #[error("SELECT * with GROUP BY is not supported for jsonl or multi-table queries (no fixed schema to expand)")]
    StarGroupByUnsupported,
    #[error("{0}")]
    UnsupportedJoinType(String),
    #[error("scalar subquery must return exactly one column, but its SELECT list has {0}")]
    ScalarSubqueryColumns(usize),
    #[error(
        "Stdin can only be read once, but this query reads it {0} times (a subquery, a set operation or a repeated CTE reads it again)"
    )]
    StdinReadMoreThanOnce(usize),
    #[error("ORDER BY `{0}` must name a column of the SELECT DISTINCT list")]
    OrderByNotInDistinct(String),
    #[error("ORDER BY `{0}` must name an output column or a GROUP BY key of the aggregate query")]
    OrderByNotGrouped(String),
    #[error("correlated subquery reference `{0}` is not supported")]
    CorrelatedSubquery(String),
}

impl From<RegistryError> for ParseError {
    fn from(e: RegistryError) -> Self {
        match e {
            RegistryError::UnknownFunction(name) => ParseError::UnknownFunction(name),
            RegistryError::ArityMismatch { name, expected, actual } => {
                ParseError::InvalidArguments(format!("{} expects {} argument(s), got {}", name, expected, actual))
            }
            RegistryError::DuplicateFunction(name) => {
                ParseError::InvalidArguments(format!("Duplicate function: {}", name))
            }
        }
    }
}

pub type ParseResult<T> = Result<T, ParseError>;

struct PlanCtx<'a> {
    parsing: &'a common::ParsingContext,
    ctes: &'a HashMap<String, types::Node>,
    uses_cte_source: bool,
    /// Enclosing query `FROM` aliases not bound in this subquery's own `FROM` clause.
    forbidden_outer_aliases: &'a HashSet<String>,
    /// All `FROM` aliases visible in this query (enclosing union local), passed to nested subqueries.
    enclosing_aliases: &'a HashSet<String>,
}

#[cfg(test)]
fn parse_logic(ctx: &common::ParsingContext, expr: &ast::Expression) -> ParseResult<Box<types::Formula>> {
    let empty_ctes = HashMap::new();
    let empty_aliases = HashSet::new();
    let pctx = PlanCtx {
        parsing: ctx,
        ctes: &empty_ctes,
        uses_cte_source: false,
        forbidden_outer_aliases: &empty_aliases,
        enclosing_aliases: &empty_aliases,
    };
    parse_logic_ctx(&pctx, expr)
}

#[cfg(test)]
fn parse_logic_expression(ctx: &common::ParsingContext, expr: &ast::Expression) -> ParseResult<Box<types::Expression>> {
    let empty_ctes = HashMap::new();
    let empty_aliases = HashSet::new();
    let pctx = PlanCtx {
        parsing: ctx,
        ctes: &empty_ctes,
        uses_cte_source: false,
        forbidden_outer_aliases: &empty_aliases,
        enclosing_aliases: &empty_aliases,
    };
    parse_logic_expression_ctx(&pctx, expr)
}

#[cfg(test)]
fn parse_value_expression(
    ctx: &common::ParsingContext,
    value_expr: &ast::Expression,
) -> ParseResult<Box<types::Expression>> {
    let empty_ctes = HashMap::new();
    let empty_aliases = HashSet::new();
    let pctx = PlanCtx {
        parsing: ctx,
        ctes: &empty_ctes,
        uses_cte_source: false,
        forbidden_outer_aliases: &empty_aliases,
        enclosing_aliases: &empty_aliases,
    };
    parse_value_expression_ctx(&pctx, value_expr)
}

#[cfg(test)]
fn parse_condition(ctx: &common::ParsingContext, condition: &ast::Expression) -> ParseResult<Box<types::Formula>> {
    let empty_ctes = HashMap::new();
    let empty_aliases = HashSet::new();
    let pctx = PlanCtx {
        parsing: ctx,
        ctes: &empty_ctes,
        uses_cte_source: false,
        forbidden_outer_aliases: &empty_aliases,
        enclosing_aliases: &empty_aliases,
    };
    parse_condition_ctx(&pctx, condition)
}

#[cfg(test)]
fn parse_aggregate(ctx: &ParsingContext, select_expr: &ast::SelectExpression) -> ParseResult<types::NamedAggregate> {
    let empty_ctes = HashMap::new();
    let empty_aliases = HashSet::new();
    let pctx = PlanCtx {
        parsing: ctx,
        ctes: &empty_ctes,
        uses_cte_source: false,
        forbidden_outer_aliases: &empty_aliases,
        enclosing_aliases: &empty_aliases,
    };
    parse_aggregate_ctx(&pctx, select_expr)
}

fn parse_prefix_operator(
    ctx: &PlanCtx<'_>,
    op: types::LogicPrefixOp,
    child: &ast::Expression,
) -> ParseResult<Box<types::Formula>> {
    let child_parsed = parse_logic_ctx(ctx, child)?;

    let prefix_op = types::Formula::PrefixOperator(op, child_parsed);
    Ok(Box::new(prefix_op))
}

fn parse_infix_operator(
    ctx: &PlanCtx<'_>,
    op: types::LogicInfixOp,
    left: &ast::Expression,
    right: &ast::Expression,
) -> ParseResult<Box<types::Formula>> {
    let left_parsed = parse_logic_ctx(ctx, left)?;
    let right_parsed = parse_logic_ctx(ctx, right)?;

    let infix_op = types::Formula::InfixOperator(op, left_parsed, right_parsed);
    Ok(Box::new(infix_op))
}

fn parse_logic_ctx(ctx: &PlanCtx<'_>, expr: &ast::Expression) -> ParseResult<Box<types::Formula>> {
    match expr {
        ast::Expression::BinaryOperator(op, l, r) => {
            if op == &ast::BinaryOperator::And {
                let formula = parse_infix_operator(ctx, types::LogicInfixOp::And, l, r)?;
                Ok(formula)
            } else if op == &ast::BinaryOperator::Or {
                let formula = parse_infix_operator(ctx, types::LogicInfixOp::Or, l, r)?;
                Ok(formula)
            } else {
                parse_condition_ctx(ctx, expr)
            }
        }
        ast::Expression::UnaryOperator(op, c) => match op {
            ast::UnaryOperator::Not => parse_prefix_operator(ctx, types::LogicPrefixOp::Not, c),
            ast::UnaryOperator::Negate | ast::UnaryOperator::Plus => Err(ParseError::TypeMismatch),
        },
        ast::Expression::Value(value_expr) => match value_expr {
            ast::Value::Boolean(b) => Ok(Box::new(types::Formula::Constant(*b))),
            _ => Err(ParseError::TypeMismatch),
        },
        ast::Expression::IsNull(inner) => {
            let inner_expr = parse_value_expression_ctx(ctx, inner)?;
            Ok(Box::new(types::Formula::IsNull(inner_expr)))
        }
        ast::Expression::IsNotNull(inner) => {
            let inner_expr = parse_value_expression_ctx(ctx, inner)?;
            Ok(Box::new(types::Formula::IsNotNull(inner_expr)))
        }
        ast::Expression::IsMissing(inner) => {
            let inner_expr = parse_value_expression_ctx(ctx, inner)?;
            Ok(Box::new(types::Formula::IsMissing(inner_expr)))
        }
        ast::Expression::IsNotMissing(inner) => {
            let inner_expr = parse_value_expression_ctx(ctx, inner)?;
            Ok(Box::new(types::Formula::IsNotMissing(inner_expr)))
        }
        ast::Expression::Like(inner_expr, pattern) => {
            let left = parse_value_expression_ctx(ctx, inner_expr)?;
            let right = parse_value_expression_ctx(ctx, pattern)?;
            Ok(Box::new(types::Formula::Like(left, right)))
        }
        ast::Expression::NotLike(inner_expr, pattern) => {
            let left = parse_value_expression_ctx(ctx, inner_expr)?;
            let right = parse_value_expression_ctx(ctx, pattern)?;
            Ok(Box::new(types::Formula::NotLike(left, right)))
        }
        ast::Expression::ILike(inner_expr, pattern) => {
            let left = parse_value_expression_ctx(ctx, inner_expr)?;
            let right = parse_value_expression_ctx(ctx, pattern)?;
            Ok(Box::new(types::Formula::ILike(left, right)))
        }
        ast::Expression::NotILike(inner_expr, pattern) => {
            let left = parse_value_expression_ctx(ctx, inner_expr)?;
            let right = parse_value_expression_ctx(ctx, pattern)?;
            Ok(Box::new(types::Formula::NotILike(left, right)))
        }
        ast::Expression::In(inner_expr, list) => {
            let expr = parse_value_expression_ctx(ctx, inner_expr)?;
            let list_exprs: Vec<types::Expression> = list
                .iter()
                .map(|e| parse_value_expression_ctx(ctx, e).map(|boxed| *boxed))
                .collect::<ParseResult<Vec<_>>>()?;
            Ok(Box::new(types::Formula::In(expr, list_exprs)))
        }
        ast::Expression::NotIn(inner_expr, list) => {
            let expr = parse_value_expression_ctx(ctx, inner_expr)?;
            let list_exprs: Vec<types::Expression> = list
                .iter()
                .map(|e| parse_value_expression_ctx(ctx, e).map(|boxed| *boxed))
                .collect::<ParseResult<Vec<_>>>()?;
            Ok(Box::new(types::Formula::NotIn(expr, list_exprs)))
        }
        ast::Expression::InSubquery(inner_expr, subquery) => {
            let expr = parse_value_expression_ctx(ctx, inner_expr)?;
            let sub_node = parse_query_top_with_ctes(
                *subquery.clone(),
                ctx.parsing.data_sources.clone(),
                ctx.parsing.registry.clone(),
                ctx.ctes,
                ctx.enclosing_aliases,
            )?;
            Ok(Box::new(types::Formula::InSubquery(expr, Box::new(sub_node))))
        }
        ast::Expression::NotInSubquery(inner_expr, subquery) => {
            let expr = parse_value_expression_ctx(ctx, inner_expr)?;
            let sub_node = parse_query_top_with_ctes(
                *subquery.clone(),
                ctx.parsing.data_sources.clone(),
                ctx.parsing.registry.clone(),
                ctx.ctes,
                ctx.enclosing_aliases,
            )?;
            Ok(Box::new(types::Formula::NotInSubquery(expr, Box::new(sub_node))))
        }
        ast::Expression::Exists(subquery) => {
            let sub_node = parse_query_top_with_ctes(
                *subquery.clone(),
                ctx.parsing.data_sources.clone(),
                ctx.parsing.registry.clone(),
                ctx.ctes,
                ctx.enclosing_aliases,
            )?;
            Ok(Box::new(types::Formula::Exists(Box::new(sub_node))))
        }
        ast::Expression::Between(inner, lo, hi) => {
            let expr = parse_value_expression_ctx(ctx, inner)?;
            let lower = parse_value_expression_ctx(ctx, lo)?;
            let upper = parse_value_expression_ctx(ctx, hi)?;
            Ok(Box::new(types::Formula::Between {
                expr,
                lower,
                upper,
                negated: false,
            }))
        }
        ast::Expression::NotBetween(inner, lo, hi) => {
            let expr = parse_value_expression_ctx(ctx, inner)?;
            let lower = parse_value_expression_ctx(ctx, lo)?;
            let upper = parse_value_expression_ctx(ctx, hi)?;
            Ok(Box::new(types::Formula::Between {
                expr,
                lower,
                upper,
                negated: true,
            }))
        }
        ast::Expression::Cast(inner, cast_type) => {
            let expr = parse_value_expression_ctx(ctx, &ast::Expression::Cast(inner.clone(), cast_type.clone()))?;
            Ok(Box::new(types::Formula::ExpressionPredicate(expr)))
        }
        ast::Expression::Subquery(_) => {
            let expr = parse_value_expression_ctx(ctx, expr)?;
            Ok(Box::new(types::Formula::ExpressionPredicate(expr)))
        }
        ast::Expression::FuncCall(_, _, _)
        | ast::Expression::DistinctFuncCall(_, _)
        | ast::Expression::CaseWhenExpression(_)
        | ast::Expression::Column(_) => {
            // Expression used in boolean context — treat as a condition
            // by wrapping in an ExpressionPredicate
            let expr = parse_value_expression_ctx(ctx, expr)?;
            Ok(Box::new(types::Formula::ExpressionPredicate(expr)))
        }
    }
}

fn parse_logic_expression_ctx(ctx: &PlanCtx<'_>, expr: &ast::Expression) -> ParseResult<Box<types::Expression>> {
    let formula = parse_logic_ctx(ctx, expr)?;
    Ok(Box::new(types::Expression::Logic(formula)))
}

fn parse_value(value: &ast::Value) -> ParseResult<Box<types::Expression>> {
    match value {
        ast::Value::Boolean(b) => Ok(Box::new(types::Expression::Constant(common::Value::Boolean(*b)))),
        ast::Value::Float(f) => Ok(Box::new(types::Expression::Constant(common::Value::Float(*f)))),
        ast::Value::Integral(i) => Ok(Box::new(types::Expression::Constant(common::Value::Int(*i)))),
        ast::Value::StringLiteral(s) => Ok(Box::new(types::Expression::Constant(common::Value::String(
            s.clone().into(),
        )))),
        ast::Value::Null => Ok(Box::new(types::Expression::Constant(common::Value::Null))),
        ast::Value::Missing => Ok(Box::new(types::Expression::Constant(common::Value::Missing))),
    }
}

fn parse_case_when_expression(ctx: &PlanCtx<'_>, value_expr: &ast::Expression) -> ParseResult<Box<types::Expression>> {
    match value_expr {
        ast::Expression::CaseWhenExpression(case_when_expr) => {
            let mut branches = Vec::new();
            for (condition, then_expr) in &case_when_expr.branches {
                let formula = parse_logic_ctx(ctx, condition)?;
                let expr = parse_value_expression_ctx(ctx, then_expr)?;
                branches.push((formula, expr));
            }
            let else_expr = if let Some(e) = &case_when_expr.else_expr {
                Some(parse_value_expression_ctx(ctx, e)?)
            } else {
                None
            };

            Ok(Box::new(types::Expression::Branch(branches, else_expr)))
        }
        _ => {
            unreachable!();
        }
    }
}

fn parse_binary_operator(ctx: &PlanCtx<'_>, value_expr: &ast::Expression) -> ParseResult<Box<types::Expression>> {
    match value_expr {
        ast::Expression::BinaryOperator(op, left_expr, right_expr) => {
            if op == &ast::BinaryOperator::And || op == &ast::BinaryOperator::Or {
                parse_logic_expression_ctx(ctx, value_expr)
            } else if op == &ast::BinaryOperator::Equal
                || op == &ast::BinaryOperator::NotEqual
                || op == &ast::BinaryOperator::MoreThan
                || op == &ast::BinaryOperator::LessThan
                || op == &ast::BinaryOperator::GreaterEqual
                || op == &ast::BinaryOperator::LessEqual
            {
                let formula = parse_condition_ctx(ctx, value_expr)?;
                Ok(Box::new(types::Expression::Logic(formula)))
            } else {
                let func_name = (*op).to_string();
                let left = parse_value_expression_ctx(ctx, left_expr)?;
                let right = parse_value_expression_ctx(ctx, right_expr)?;
                let args = vec![
                    types::Named::Expression(*left, None),
                    types::Named::Expression(*right, None),
                ];
                Ok(Box::new(types::Expression::Function(func_name, args)))
            }
        }
        _ => {
            unreachable!();
        }
    }
}

fn parse_unary_operator(ctx: &PlanCtx<'_>, value_expr: &ast::Expression) -> ParseResult<Box<types::Expression>> {
    match value_expr {
        ast::Expression::UnaryOperator(ast::UnaryOperator::Not, expr) => {
            let formula = parse_prefix_operator(ctx, types::LogicPrefixOp::Not, expr)?;
            Ok(Box::new(types::Expression::Logic(formula)))
        }
        ast::Expression::UnaryOperator(ast::UnaryOperator::Negate, expr) => {
            let inner = *parse_value_expression_ctx(ctx, expr)?;
            Ok(Box::new(types::Expression::Function(
                "Negate".to_string(),
                vec![types::Named::Expression(inner, None)],
            )))
        }
        ast::Expression::UnaryOperator(ast::UnaryOperator::Plus, expr) => {
            let inner = *parse_value_expression_ctx(ctx, expr)?;
            Ok(Box::new(types::Expression::Function(
                "UnaryPlus".to_string(),
                vec![types::Named::Expression(inner, None)],
            )))
        }
        _ => {
            unreachable!();
        }
    }
}

fn parse_value_expression_ctx(ctx: &PlanCtx<'_>, value_expr: &ast::Expression) -> ParseResult<Box<types::Expression>> {
    match value_expr {
        ast::Expression::Value(v) => {
            let expr = parse_value(v)?;
            Ok(expr)
        }
        ast::Expression::Column(path_expr) => {
            check_not_correlated(ctx, path_expr)?;
            validate_fixed_schema_column(ctx, path_expr)?;
            Ok(Box::new(types::Expression::Variable(path_expr.clone())))
        }
        ast::Expression::BinaryOperator(_, _, _) => parse_binary_operator(ctx, value_expr),
        ast::Expression::UnaryOperator(_, _) => parse_unary_operator(ctx, value_expr),
        ast::Expression::FuncCall(func_name, select_exprs, within_group_opt) => {
            if within_group_opt.is_some() {
                return Err(ParseError::InvalidArguments(format!(
                    "{func_name} does not accept WITHIN GROUP"
                )));
            }
            if is_aggregate_name(func_name) {
                return Err(ParseError::InvalidArguments(format!(
                    "aggregate function {func_name} is not allowed in this context"
                )));
            }
            if func_name.eq_ignore_ascii_case("coalesce")
                && !select_exprs.iter().any(|se| matches!(se, ast::SelectExpression::Star))
            {
                let mut args = Vec::with_capacity(select_exprs.len());
                for select_expr in select_exprs {
                    if let ast::SelectExpression::Expression(inner, _) = select_expr {
                        args.push(*parse_value_expression_ctx(ctx, inner)?);
                    }
                }
                return Ok(Box::new(types::Expression::Coalesce(args)));
            }
            if func_name.eq_ignore_ascii_case("nullif")
                && select_exprs.len() == 2
                && !select_exprs.iter().any(|se| matches!(se, ast::SelectExpression::Star))
            {
                let ast::SelectExpression::Expression(a, _) = &select_exprs[0] else {
                    unreachable!()
                };
                let ast::SelectExpression::Expression(b, _) = &select_exprs[1] else {
                    unreachable!()
                };
                let left = parse_value_expression_ctx(ctx, a)?;
                let right = parse_value_expression_ctx(ctx, b)?;
                return Ok(Box::new(types::Expression::NullIf(left, right)));
            }
            ctx.parsing
                .registry
                .validate(func_name, select_exprs.len())
                .map_err(ParseError::from)?;

            let mut args = Vec::new();
            for select_expr in select_exprs.iter() {
                let arg = parse_expression_ctx(ctx, select_expr)?;
                args.push(*arg);
            }
            Ok(Box::new(types::Expression::Function(func_name.clone(), args)))
        }
        ast::Expression::DistinctFuncCall(func_name, _) => Err(ParseError::InvalidArguments(format!(
            "{func_name}(DISTINCT ...) is only supported as a top-level aggregate"
        ))),
        ast::Expression::CaseWhenExpression(_) => parse_case_when_expression(ctx, value_expr),
        ast::Expression::IsNull(inner) => {
            let inner_expr = parse_value_expression_ctx(ctx, inner)?;
            let formula = Box::new(types::Formula::IsNull(inner_expr));
            Ok(Box::new(types::Expression::Logic(formula)))
        }
        ast::Expression::IsNotNull(inner) => {
            let inner_expr = parse_value_expression_ctx(ctx, inner)?;
            let formula = Box::new(types::Formula::IsNotNull(inner_expr));
            Ok(Box::new(types::Expression::Logic(formula)))
        }
        ast::Expression::IsMissing(inner) => {
            let inner_expr = parse_value_expression_ctx(ctx, inner)?;
            let formula = Box::new(types::Formula::IsMissing(inner_expr));
            Ok(Box::new(types::Expression::Logic(formula)))
        }
        ast::Expression::IsNotMissing(inner) => {
            let inner_expr = parse_value_expression_ctx(ctx, inner)?;
            let formula = Box::new(types::Formula::IsNotMissing(inner_expr));
            Ok(Box::new(types::Expression::Logic(formula)))
        }
        ast::Expression::Like(inner_expr, pattern) => {
            let left = parse_value_expression_ctx(ctx, inner_expr)?;
            let right = parse_value_expression_ctx(ctx, pattern)?;
            let formula = Box::new(types::Formula::Like(left, right));
            Ok(Box::new(types::Expression::Logic(formula)))
        }
        ast::Expression::NotLike(inner_expr, pattern) => {
            let left = parse_value_expression_ctx(ctx, inner_expr)?;
            let right = parse_value_expression_ctx(ctx, pattern)?;
            let formula = Box::new(types::Formula::NotLike(left, right));
            Ok(Box::new(types::Expression::Logic(formula)))
        }
        ast::Expression::ILike(inner_expr, pattern) => {
            let left = parse_value_expression_ctx(ctx, inner_expr)?;
            let right = parse_value_expression_ctx(ctx, pattern)?;
            let formula = Box::new(types::Formula::ILike(left, right));
            Ok(Box::new(types::Expression::Logic(formula)))
        }
        ast::Expression::NotILike(inner_expr, pattern) => {
            let left = parse_value_expression_ctx(ctx, inner_expr)?;
            let right = parse_value_expression_ctx(ctx, pattern)?;
            let formula = Box::new(types::Formula::NotILike(left, right));
            Ok(Box::new(types::Expression::Logic(formula)))
        }
        ast::Expression::In(inner_expr, list) => {
            let expr = parse_value_expression_ctx(ctx, inner_expr)?;
            let list_exprs: Vec<types::Expression> = list
                .iter()
                .map(|e| parse_value_expression_ctx(ctx, e).map(|boxed| *boxed))
                .collect::<ParseResult<Vec<_>>>()?;
            let formula = Box::new(types::Formula::In(expr, list_exprs));
            Ok(Box::new(types::Expression::Logic(formula)))
        }
        ast::Expression::NotIn(inner_expr, list) => {
            let expr = parse_value_expression_ctx(ctx, inner_expr)?;
            let list_exprs: Vec<types::Expression> = list
                .iter()
                .map(|e| parse_value_expression_ctx(ctx, e).map(|boxed| *boxed))
                .collect::<ParseResult<Vec<_>>>()?;
            let formula = Box::new(types::Formula::NotIn(expr, list_exprs));
            Ok(Box::new(types::Expression::Logic(formula)))
        }
        ast::Expression::InSubquery(inner_expr, subquery) => {
            let expr = parse_value_expression_ctx(ctx, inner_expr)?;
            let sub_node = parse_query_top_with_ctes(
                *subquery.clone(),
                ctx.parsing.data_sources.clone(),
                ctx.parsing.registry.clone(),
                ctx.ctes,
                ctx.enclosing_aliases,
            )?;
            let formula = Box::new(types::Formula::InSubquery(expr, Box::new(sub_node)));
            Ok(Box::new(types::Expression::Logic(formula)))
        }
        ast::Expression::NotInSubquery(inner_expr, subquery) => {
            let expr = parse_value_expression_ctx(ctx, inner_expr)?;
            let sub_node = parse_query_top_with_ctes(
                *subquery.clone(),
                ctx.parsing.data_sources.clone(),
                ctx.parsing.registry.clone(),
                ctx.ctes,
                ctx.enclosing_aliases,
            )?;
            let formula = Box::new(types::Formula::NotInSubquery(expr, Box::new(sub_node)));
            Ok(Box::new(types::Expression::Logic(formula)))
        }
        ast::Expression::Exists(subquery) => {
            let sub_node = parse_query_top_with_ctes(
                *subquery.clone(),
                ctx.parsing.data_sources.clone(),
                ctx.parsing.registry.clone(),
                ctx.ctes,
                ctx.enclosing_aliases,
            )?;
            let formula = Box::new(types::Formula::Exists(Box::new(sub_node)));
            Ok(Box::new(types::Expression::Logic(formula)))
        }
        ast::Expression::Between(inner, lo, hi) => {
            let expr = parse_value_expression_ctx(ctx, inner)?;
            let lower = parse_value_expression_ctx(ctx, lo)?;
            let upper = parse_value_expression_ctx(ctx, hi)?;
            let formula = Box::new(types::Formula::Between {
                expr,
                lower,
                upper,
                negated: false,
            });
            Ok(Box::new(types::Expression::Logic(formula)))
        }
        ast::Expression::NotBetween(inner, lo, hi) => {
            let expr = parse_value_expression_ctx(ctx, inner)?;
            let lower = parse_value_expression_ctx(ctx, lo)?;
            let upper = parse_value_expression_ctx(ctx, hi)?;
            let formula = Box::new(types::Formula::Between {
                expr,
                lower,
                upper,
                negated: true,
            });
            Ok(Box::new(types::Expression::Logic(formula)))
        }
        ast::Expression::Cast(inner, cast_type) => {
            let expr = parse_value_expression_ctx(ctx, inner)?;
            Ok(Box::new(types::Expression::Cast(expr, cast_type.clone())))
        }
        ast::Expression::Subquery(stmt) => {
            let inner_node = parse_query_with_ctes(
                *stmt.clone(),
                ctx.parsing.data_sources.clone(),
                ctx.parsing.registry.clone(),
                ctx.ctes,
                ctx.enclosing_aliases,
            )?;
            if let Some(columns) = output_arity(&inner_node).filter(|&columns| columns != 1) {
                return Err(ParseError::ScalarSubqueryColumns(columns));
            }
            Ok(Box::new(types::Expression::Subquery(Box::new(inner_node))))
        }
    }
}

/// Reject qualified column paths (`outer_alias.field`) inside a subquery that reference an
/// enclosing query's `FROM` alias rather than a table bound in the subquery itself.
fn check_not_correlated(ctx: &PlanCtx<'_>, path_expr: &PathExpr) -> ParseResult<()> {
    if path_expr.path_segments.len() >= 2 {
        if let Some(PathSegment::AttrName(alias)) = path_expr.path_segments.first() {
            if ctx.forbidden_outer_aliases.contains(alias) {
                return Err(ParseError::CorrelatedSubquery(super::order_by::display(path_expr)));
            }
        }
    }
    Ok(())
}

fn validate_fixed_schema_column(ctx: &PlanCtx<'_>, path_expr: &PathExpr) -> ParseResult<()> {
    if ctx.uses_cte_source {
        return Ok(());
    }
    let [PathSegment::AttrName(column)] = path_expr.path_segments.as_slice() else {
        // Qualified and nested paths can involve FROM aliases, so validate only
        // unambiguous bare columns here.
        return Ok(());
    };
    if ctx.parsing.query_aliases.contains(column) {
        return Ok(());
    }
    let Some(data_source) = (ctx.parsing.data_sources.len() == 1)
        .then(|| ctx.parsing.data_sources.values().next())
        .flatten()
    else {
        return Ok(());
    };
    let format = match data_source {
        common::DataSource::File(_, format, _)
        | common::DataSource::Files(_, format, _)
        | common::DataSource::Stdin(format, _) => format,
    };
    if execution::datasource::is_dynamic_format(format) {
        // JSONL and user regex formats do not expose a static planner schema.
        return Ok(());
    }

    let schema = execution::log_schema::LogSchema::from_format(format);
    if schema.field_index(column).is_none() {
        return Err(ParseError::UnknownColumn(
            column.clone(),
            schema.field_names().collect::<Vec<_>>().join(", "),
        ));
    }
    Ok(())
}

fn parse_relation(op: &ast::BinaryOperator) -> ParseResult<types::Relation> {
    match op {
        ast::BinaryOperator::Equal => Ok(types::Relation::Equal),
        ast::BinaryOperator::NotEqual => Ok(types::Relation::NotEqual),
        ast::BinaryOperator::GreaterEqual => Ok(types::Relation::GreaterEqual),
        ast::BinaryOperator::LessEqual => Ok(types::Relation::LessEqual),
        ast::BinaryOperator::LessThan => Ok(types::Relation::LessThan),
        ast::BinaryOperator::MoreThan => Ok(types::Relation::MoreThan),
        _ => Err(ParseError::TypeMismatch),
    }
}

fn parse_condition_ctx(ctx: &PlanCtx<'_>, condition: &ast::Expression) -> ParseResult<Box<types::Formula>> {
    match condition {
        ast::Expression::BinaryOperator(op, left_expr, right_expr) => {
            let left = parse_value_expression_ctx(ctx, left_expr)?;
            let right = parse_value_expression_ctx(ctx, right_expr)?;
            let rel_op = parse_relation(op)?;
            Ok(Box::new(types::Formula::Predicate(rel_op, left, right)))
        }
        _ => {
            // Non-comparison expression in condition context (e.g., a function call
            // or column reference used as a boolean predicate)
            let expr = parse_value_expression_ctx(ctx, condition)?;
            Ok(Box::new(types::Formula::ExpressionPredicate(expr)))
        }
    }
}

fn parse_expression_ctx(ctx: &PlanCtx<'_>, select_expr: &ast::SelectExpression) -> ParseResult<Box<types::Named>> {
    match select_expr {
        ast::SelectExpression::Star => Ok(Box::new(types::Named::Star)),
        ast::SelectExpression::Expression(expr, name_opt) => {
            let e = parse_value_expression_ctx(ctx, expr)?;
            match &*e {
                types::Expression::Variable(path_expr) => {
                    let name = match path_expr.path_segments.last().unwrap() {
                        PathSegment::ArrayIndex(_s, _) => None,
                        PathSegment::AttrName(s) => Some(s.clone()),
                        PathSegment::Wildcard | PathSegment::WildcardAttr => None,
                    };

                    Ok(Box::new(types::Named::Expression(
                        *e.clone(),
                        name_opt.clone().or(name),
                    )))
                }
                _ => Ok(Box::new(types::Named::Expression(*e, name_opt.clone()))),
            }
        }
    }
}

fn from_str(value: &str, named: types::Named) -> ParseResult<types::Aggregate> {
    match value.to_ascii_lowercase().as_str() {
        "avg" => Ok(types::Aggregate::Avg(named)),
        "count" => Ok(types::Aggregate::Count(named)),
        "first" => Ok(types::Aggregate::First(named)),
        "last" => Ok(types::Aggregate::Last(named)),
        "max" => Ok(types::Aggregate::Max(named)),
        "min" => Ok(types::Aggregate::Min(named)),
        "sum" => Ok(types::Aggregate::Sum(named)),
        "approx_count_distinct" => Ok(types::Aggregate::ApproxCountDistinct(named)),
        _ => Err(ParseError::NotAggregateFunction),
    }
}

/// Returns true if the given function name is an aggregate function.
pub(super) fn is_aggregate_name(name: &str) -> bool {
    match name.to_ascii_lowercase().as_str() {
        // from_str() names:
        "avg" | "count" | "first" | "last" | "max" | "min" | "sum"
        | "approx_count_distinct"
        // within_group path names:
        | "percentile_disc" | "approx_percentile" => true,
        _ => false,
    }
}

fn parse_ordering(ordering: ast::Ordering) -> ParseResult<types::Ordering> {
    match ordering {
        ast::Ordering::Desc => Ok(types::Ordering::Desc),
        ast::Ordering::Asc => Ok(types::Ordering::Asc),
        ast::Ordering::AscNullsFirst => Ok(types::Ordering::AscNullsFirst),
        ast::Ordering::DescNullsLast => Ok(types::Ordering::DescNullsLast),
    }
}

fn parse_aggregate_ctx(ctx: &PlanCtx<'_>, select_expr: &ast::SelectExpression) -> ParseResult<types::NamedAggregate> {
    match select_expr {
        ast::SelectExpression::Expression(expr, name_opt) => match &**expr {
            ast::Expression::FuncCall(func_name, args, within_group_opt) => {
                if !is_aggregate_name(func_name) {
                    return Err(ParseError::NotAggregateFunction);
                }
                if args.len() != 1 {
                    return Err(ParseError::InvalidArguments(format!(
                        "{func_name} expects 1 argument(s), got {}",
                        args.len()
                    )));
                }
                let named = *parse_expression_ctx(ctx, &args[0])?;

                let aggregate = if let Some(within_group_clause) = within_group_opt {
                    let percentile = match named {
                        types::Named::Expression(types::Expression::Constant(common::Value::Float(f)), _) => f,
                        types::Named::Expression(types::Expression::Constant(common::Value::Int(n)), _) => {
                            ordered_float::OrderedFloat(n as f64)
                        }
                        _ => {
                            return Err(ParseError::InvalidArguments(format!(
                                "{func_name} requires a constant percentile between 0 and 1"
                            )));
                        }
                    };
                    if !percentile.is_finite() || !(0.0..=1.0).contains(&percentile.0) {
                        return Err(ParseError::InvalidArguments(format!(
                            "{func_name} requires a constant percentile between 0 and 1"
                        )));
                    }
                    let ordering = parse_ordering(within_group_clause.ordering_term.ordering)?;
                    let ast::Expression::Column(column) = within_group_clause.ordering_term.expr.clone() else {
                        return Err(ParseError::InvalidArguments(format!(
                            "{func_name} WITHIN GROUP (ORDER BY ...) requires a column path"
                        )));
                    };
                    check_not_correlated(ctx, &column)?;
                    validate_fixed_schema_column(ctx, &column)?;
                    match func_name.to_ascii_lowercase().as_str() {
                        "percentile_disc" => types::Aggregate::PercentileDisc(percentile, column, ordering),
                        "approx_percentile" => types::Aggregate::ApproxPercentile(percentile, column, ordering),
                        _ => {
                            return Err(ParseError::InvalidArguments(format!(
                                "{func_name} does not accept WITHIN GROUP"
                            )));
                        }
                    }
                } else {
                    if func_name.eq_ignore_ascii_case("percentile_disc")
                        || func_name.eq_ignore_ascii_case("approx_percentile")
                    {
                        return Err(ParseError::InvalidArguments(format!(
                            "{func_name} requires WITHIN GROUP (ORDER BY column ASC|DESC)"
                        )));
                    }
                    from_str(func_name, named)?
                };
                let named_aggregate = types::NamedAggregate::new(aggregate, name_opt.clone());
                Ok(named_aggregate)
            }
            ast::Expression::DistinctFuncCall(func_name, args) => {
                if args.len() != 1 {
                    return Err(ParseError::InvalidArguments(format!(
                        "{func_name}(DISTINCT ...) expects 1 argument, got {}",
                        args.len()
                    )));
                }
                let named = *parse_expression_ctx(ctx, &args[0])?;
                if matches!(named, types::Named::Star) {
                    return Err(ParseError::InvalidArguments(format!(
                        "{func_name}(DISTINCT *) is not supported"
                    )));
                }
                let aggregate = match func_name.to_ascii_lowercase().as_str() {
                    "count" => types::Aggregate::CountDistinct(named),
                    "sum" => types::Aggregate::SumDistinct(named),
                    "avg" => types::Aggregate::AvgDistinct(named),
                    "min" => types::Aggregate::Min(named),
                    "max" => types::Aggregate::Max(named),
                    _ => {
                        return Err(ParseError::InvalidArguments(format!(
                            "{func_name} does not support DISTINCT"
                        )));
                    }
                };
                Ok(types::NamedAggregate::new(aggregate, name_opt.clone()))
            }
            _ => Err(ParseError::TypeMismatch),
        },
        _ => Err(ParseError::TypeMismatch),
    }
}

fn check_contains_group_as_var(named_list: &[types::Named], group_as_var: &str) -> bool {
    named_list.iter().any(|named| {
        matches!(
            named,
            types::Named::Expression(types::Expression::Variable(path_expr), _)
                if matches!(path_expr.path_segments.as_slice(), [PathSegment::AttrName(name)] if name == group_as_var)
        )
    })
}

fn check_env_ref(
    data_sources: &common::DataSourceRegistry,
    ctes: &HashMap<String, types::Node>,
    table_reference: &TableReference,
) -> ParseResult<()> {
    let path_expr = &table_reference.path_expr;
    if path_expr.path_segments.is_empty() {
        return Err(ParseError::FromClausePathInvalidTableReference);
    }

    match &path_expr.path_segments[0] {
        PathSegment::AttrName(s) => {
            if ctes.contains_key(s) {
                if path_expr.path_segments.len() > 1 {
                    return Err(ParseError::FromClausePathInvalidTableReference);
                }
                return Ok(());
            }
            if !data_sources.contains_key(s) {
                let mut available: Vec<_> = data_sources.keys().chain(ctes.keys()).cloned().collect();
                available.sort();
                available.dedup();
                return Err(ParseError::UnknownTable(s.clone(), available.join(", ")));
            }
        }
        _ => return Err(ParseError::FromClausePathInvalidTableReference),
    }

    if path_expr.path_segments.len() > 1 && table_reference.as_clause.is_none() {
        return Err(ParseError::FromClauseMissingAsForPathExpr);
    }
    Ok(())
}

fn check_env(
    data_sources: &common::DataSourceRegistry,
    ctes: &HashMap<String, types::Node>,
    from_clause: &FromClause,
) -> ParseResult<()> {
    let refs = from_clause.collect_table_references();
    for table_reference in refs {
        check_env_ref(data_sources, ctes, table_reference)?;
    }
    Ok(())
}

fn to_bindings_for_ref(
    data_sources: &common::DataSourceRegistry,
    table_reference: &TableReference,
    include_base_name: bool,
) -> Vec<common::Binding> {
    let path_expr = match &table_reference.path_expr.path_segments[0] {
        PathSegment::AttrName(s) => {
            if data_sources.contains_key(s) {
                PathExpr::new(
                    table_reference
                        .path_expr
                        .path_segments
                        .iter()
                        .skip(1)
                        .cloned()
                        .collect(),
                )
            } else {
                table_reference.path_expr.clone()
            }
        }
        _ => table_reference.path_expr.clone(),
    };

    let name = table_reference
        .as_clause
        .clone()
        .or_else(|| include_base_name.then(|| get_alias_for_ref(table_reference)));
    if let Some(name) = name {
        vec![common::Binding {
            path_expr,
            name,
            idx_name: table_reference.at_clause.clone(),
            preserve_source: table_reference.as_clause.is_none(),
        }]
    } else {
        vec![]
    }
}

fn matching_group_by_var(named: &Named, resolved_group_by: &[(String, types::Expression)]) -> Option<String> {
    let Named::Expression(expr, _) = named else {
        return None;
    };
    if let Some((name, _)) = resolved_group_by.iter().find(|(_, gb_expr)| gb_expr == expr) {
        return Some(name.clone());
    }
    if let types::Expression::Variable(path_expr) = expr {
        if let Some(PathSegment::AttrName(s)) = path_expr.path_segments.last() {
            if path_expr.path_segments.len() == 1 {
                if let Some((name, _)) = resolved_group_by.iter().find(|(name, _)| name == s) {
                    return Some(name.clone());
                }
            }
            if let Some((name, _)) = resolved_group_by.iter().find(|(name, gb_expr)| {
                name == s && matches!(gb_expr, types::Expression::Variable(gb_path) if gb_path == path_expr)
            }) {
                return Some(name.clone());
            }
        }
    }
    None
}

fn lookup_data_source(
    data_sources: &common::DataSourceRegistry,
    table_ref: &TableReference,
) -> ParseResult<common::DataSource> {
    match &table_ref.path_expr.path_segments[0] {
        PathSegment::AttrName(name) => data_sources.get(name).cloned().ok_or_else(|| {
            let mut available: Vec<_> = data_sources.keys().cloned().collect();
            available.sort();
            ParseError::UnknownTable(name.clone(), available.join(", "))
        }),
        _ => Err(ParseError::FromClausePathInvalidTableReference),
    }
}

fn extract_base_name(table_ref: &TableReference) -> ParseResult<String> {
    match &table_ref.path_expr.path_segments[0] {
        PathSegment::AttrName(s) => Ok(s.clone()),
        _ => Err(ParseError::FromClausePathInvalidTableReference),
    }
}

/// Collect table aliases (or base names) from a FromClause subtree.
fn collect_aliases_from_clause(from_clause: &ast::FromClause) -> HashSet<String> {
    let refs = from_clause.collect_table_references();
    refs.into_iter().map(get_alias_for_ref).collect()
}

fn get_alias_for_ref(table_ref: &ast::TableReference) -> String {
    table_ref
        .as_clause
        .clone()
        .unwrap_or_else(|| match &table_ref.path_expr.path_segments[0] {
            ast::PathSegment::AttrName(s) => s.clone(),
            _ => String::new(),
        })
}

/// Extract equi-join predicates from an AST expression.
/// Returns (equi_key_pairs, residual_expression).
///
/// An equi-predicate is `left_alias.field = right_alias.field` where
/// the first path segment matches a known left or right alias.
///
/// When aliases are absent (bare field names), returns empty equi_keys
/// and the original expression as residual (falls back to nested-loop).
fn extract_equi_predicates_from_ast(
    expr: &ast::Expression,
    left_aliases: &HashSet<String>,
    right_alias: &str,
) -> (Vec<(ast::PathExpr, ast::PathExpr)>, Option<ast::Expression>) {
    // 1. Flatten top-level AND conjuncts
    let conjuncts = flatten_and_conjuncts(expr);

    let mut equi_keys = Vec::new();
    let mut residual_conjuncts = Vec::new();

    for conjunct in conjuncts {
        if let Some((left_path, right_path)) = try_extract_equi_pair(conjunct, left_aliases, right_alias) {
            equi_keys.push((left_path, right_path));
        } else {
            residual_conjuncts.push(conjunct.clone());
        }
    }

    let residual = rebuild_and_tree(residual_conjuncts);
    (equi_keys, residual)
}

fn flatten_and_conjuncts(expr: &ast::Expression) -> Vec<&ast::Expression> {
    match expr {
        ast::Expression::BinaryOperator(ast::BinaryOperator::And, left, right) => {
            let mut result = flatten_and_conjuncts(left);
            result.extend(flatten_and_conjuncts(right));
            result
        }
        other => vec![other],
    }
}

fn try_extract_equi_pair(
    expr: &ast::Expression,
    left_aliases: &HashSet<String>,
    right_alias: &str,
) -> Option<(ast::PathExpr, ast::PathExpr)> {
    if let ast::Expression::BinaryOperator(ast::BinaryOperator::Equal, left, right) = expr {
        if let (ast::Expression::Column(left_path), ast::Expression::Column(right_path)) =
            (left.as_ref(), right.as_ref())
        {
            // Check first segment of each path against aliases
            if left_path.path_segments.len() >= 2 && right_path.path_segments.len() >= 2 {
                let left_first = match &left_path.path_segments[0] {
                    ast::PathSegment::AttrName(s) => s.as_str(),
                    _ => return None,
                };
                let right_first = match &right_path.path_segments[0] {
                    ast::PathSegment::AttrName(s) => s.as_str(),
                    _ => return None,
                };

                // Case 1: left.field = right.field
                if left_aliases.contains(left_first) && right_first == right_alias {
                    return Some((left_path.clone(), right_path.clone()));
                }
                // Case 2: right.field = left.field (swapped)
                if left_aliases.contains(right_first) && left_first == right_alias {
                    return Some((right_path.clone(), left_path.clone()));
                }
            }
        }
    }
    None
}

fn rebuild_and_tree(conjuncts: Vec<ast::Expression>) -> Option<ast::Expression> {
    if conjuncts.is_empty() {
        None
    } else {
        let mut iter = conjuncts.into_iter();
        let first = iter.next().unwrap();
        Some(iter.fold(first, |acc, next| {
            ast::Expression::BinaryOperator(ast::BinaryOperator::And, Box::new(acc), Box::new(next))
        }))
    }
}

/// The number of columns a plan returns when its SELECT list fixes it (no `*`), as
/// `semi_join::static_output_arity` computes it for the physical plan.
fn output_arity(node: &types::Node) -> Option<usize> {
    match node {
        types::Node::Map(named_list, _) => (!named_list
            .iter()
            .any(|named| matches!(named, types::Named::Star | types::Named::StarExcept(_))))
        .then_some(named_list.len()),
        types::Node::GroupBy(keys, aggregates, _) => Some(keys.len() + aggregates.len()),
        types::Node::Filter(_, child)
        | types::Node::Limit(_, child)
        | types::Node::Offset(_, child)
        | types::Node::OrderBy(_, _, child)
        | types::Node::Distinct(child) => output_arity(child),
        types::Node::Union(left, _) | types::Node::Intersect(left, _, _) | types::Node::Except(left, _, _) => {
            output_arity(left)
        }
        _ => None,
    }
}

/// How many times the plan reads standard input: every stdin scan, including those of
/// subqueries, set-operation branches and each use of a CTE.
fn stdin_reads(node: &types::Node) -> usize {
    fn named(named: &types::Named) -> usize {
        match named {
            types::Named::Expression(e, _) => expression(e),
            types::Named::Star | types::Named::StarExcept(_) => 0,
        }
    }
    fn expression(e: &types::Expression) -> usize {
        match e {
            types::Expression::Constant(_) | types::Expression::Variable(_) => 0,
            types::Expression::Logic(f) => formula(f),
            types::Expression::Function(_, args) => args.iter().map(named).sum(),
            types::Expression::Branch(branches, otherwise) => {
                branches.iter().map(|(f, e)| formula(f) + expression(e)).sum::<usize>()
                    + otherwise.as_deref().map_or(0, expression)
            }
            types::Expression::Cast(inner, _) => expression(inner),
            types::Expression::Subquery(node) => stdin_reads(node),
            types::Expression::Coalesce(exprs) => exprs.iter().map(expression).sum(),
            types::Expression::NullIf(l, r) => expression(l) + expression(r),
        }
    }
    fn formula(f: &types::Formula) -> usize {
        match f {
            types::Formula::InfixOperator(_, l, r) => formula(l) + formula(r),
            types::Formula::PrefixOperator(_, inner) => formula(inner),
            types::Formula::Constant(_) => 0,
            types::Formula::Predicate(_, l, r)
            | types::Formula::Like(l, r)
            | types::Formula::NotLike(l, r)
            | types::Formula::ILike(l, r)
            | types::Formula::NotILike(l, r) => expression(l) + expression(r),
            types::Formula::IsNull(e)
            | types::Formula::IsNotNull(e)
            | types::Formula::IsMissing(e)
            | types::Formula::IsNotMissing(e)
            | types::Formula::ExpressionPredicate(e) => expression(e),
            types::Formula::In(e, list) | types::Formula::NotIn(e, list) => {
                expression(e) + list.iter().map(expression).sum::<usize>()
            }
            types::Formula::InSubquery(e, node) | types::Formula::NotInSubquery(e, node) => {
                expression(e) + stdin_reads(node)
            }
            types::Formula::Exists(node) => stdin_reads(node),
            types::Formula::Between { expr, lower, upper, .. } => {
                expression(expr) + expression(lower) + expression(upper)
            }
        }
    }
    fn aggregate(a: &types::NamedAggregate) -> usize {
        match &a.aggregate {
            types::Aggregate::Avg(n)
            | types::Aggregate::Count(n)
            | types::Aggregate::First(n)
            | types::Aggregate::Last(n)
            | types::Aggregate::Max(n)
            | types::Aggregate::Min(n)
            | types::Aggregate::Sum(n)
            | types::Aggregate::CountDistinct(n)
            | types::Aggregate::SumDistinct(n)
            | types::Aggregate::AvgDistinct(n)
            | types::Aggregate::ApproxCountDistinct(n)
            | types::Aggregate::GroupAs(n) => named(n),
            types::Aggregate::PercentileDisc(..) | types::Aggregate::ApproxPercentile(..) => 0,
        }
    }
    match node {
        types::Node::DataSource(ds, _) => usize::from(matches!(ds, common::DataSource::Stdin(..))),
        types::Node::Filter(f, child) => formula(f) + stdin_reads(child),
        types::Node::Map(list, child) => list.iter().map(named).sum::<usize>() + stdin_reads(child),
        types::Node::GroupBy(_, aggregates, child) => {
            aggregates.iter().map(aggregate).sum::<usize>() + stdin_reads(child)
        }
        types::Node::Limit(_, child)
        | types::Node::Offset(_, child)
        | types::Node::OrderBy(_, _, child)
        | types::Node::Distinct(child)
        | types::Node::Alias(_, _, child) => stdin_reads(child),
        types::Node::CrossJoin(l, r)
        | types::Node::Union(l, r)
        | types::Node::Intersect(l, r, _)
        | types::Node::Except(l, r, _) => stdin_reads(l) + stdin_reads(r),
        types::Node::LeftJoin(l, r, on) => stdin_reads(l) + stdin_reads(r) + formula(on),
        types::Node::HashJoin {
            left, right, residual, ..
        } => stdin_reads(left) + stdin_reads(right) + residual.as_deref().map_or(0, formula),
    }
}

fn node_reads_stdin(node: &types::Node) -> bool {
    match node {
        types::Node::DataSource(ds, _) => matches!(ds, common::DataSource::Stdin(..)),
        types::Node::Filter(_, child)
        | types::Node::Map(_, child)
        | types::Node::GroupBy(_, _, child)
        | types::Node::Limit(_, child)
        | types::Node::Offset(_, child)
        | types::Node::OrderBy(_, _, child)
        | types::Node::Distinct(child)
        | types::Node::Alias(_, _, child) => node_reads_stdin(child),
        types::Node::CrossJoin(l, r)
        | types::Node::LeftJoin(l, r, _)
        | types::Node::HashJoin { left: l, right: r, .. }
        | types::Node::Union(l, r)
        | types::Node::Intersect(l, r, _)
        | types::Node::Except(l, r, _) => node_reads_stdin(l) || node_reads_stdin(r),
    }
}

fn build_table_ref_node(
    ctx: &PlanCtx<'_>,
    table_ref: &TableReference,
    include_table_scopes: bool,
) -> ParseResult<types::Node> {
    if let PathSegment::AttrName(name) = &table_ref.path_expr.path_segments[0] {
        if let Some(cte_node) = ctx.ctes.get(name) {
            if table_ref.path_expr.path_segments.len() > 1 {
                return Err(ParseError::FromClausePathInvalidTableReference);
            }
            if include_table_scopes || table_ref.as_clause.is_some() {
                let alias = get_alias_for_ref(table_ref);
                let preserve_bare = table_ref.as_clause.is_none();
                return Ok(types::Node::Alias(alias, preserve_bare, Box::new(cte_node.clone())));
            }
            return Ok(cte_node.clone());
        }
    }
    let ds = lookup_data_source(&ctx.parsing.data_sources, table_ref)?;
    let bindings = to_bindings_for_ref(&ctx.parsing.data_sources, table_ref, include_table_scopes);
    Ok(types::Node::DataSource(ds, bindings))
}

fn build_from_node(
    ctx: &PlanCtx<'_>,
    from_clause: &FromClause,
    include_table_scopes: bool,
) -> ParseResult<types::Node> {
    match from_clause {
        FromClause::Tables(table_references) => {
            if table_references.len() == 1 {
                let ref0 = &table_references[0];
                build_table_ref_node(ctx, ref0, include_table_scopes)
            } else {
                let ref0 = &table_references[0];
                let mut node = build_table_ref_node(ctx, ref0, true)?;
                for table_ref in table_references.iter().skip(1) {
                    let right = build_table_ref_node(ctx, table_ref, true)?;
                    if node_reads_stdin(&right) {
                        return Err(ParseError::StdinInJoinRightSide);
                    }
                    node = types::Node::CrossJoin(Box::new(node), Box::new(right));
                }
                Ok(node)
            }
        }
        FromClause::Join {
            left,
            right,
            join_type,
            condition,
        } => {
            let left_node = build_from_node(ctx, left, true)?;
            let right_node = build_table_ref_node(ctx, right, true)?;
            if node_reads_stdin(&right_node) {
                return Err(ParseError::StdinInJoinRightSide);
            }
            match join_type {
                JoinType::Cross => Ok(types::Node::CrossJoin(Box::new(left_node), Box::new(right_node))),
                JoinType::Left | JoinType::Inner | JoinType::Right => {
                    let on_expr = condition.as_ref().expect("JOIN requires ON condition");

                    // Collect aliases for left and right sides
                    let left_aliases = collect_aliases_from_clause(left);
                    let right_alias = get_alias_for_ref(right);

                    let (equi_keys, residual) = extract_equi_predicates_from_ast(on_expr, &left_aliases, &right_alias);

                    let logical_join_type = match join_type {
                        JoinType::Inner => types::LogicalJoinType::Inner,
                        JoinType::Left => types::LogicalJoinType::Left,
                        JoinType::Right => types::LogicalJoinType::Right,
                        JoinType::Cross => unreachable!(),
                    };

                    if equi_keys.is_empty() {
                        // No equi-predicates found; fall back to nested-loop
                        let formula = parse_logic_ctx(ctx, on_expr)?;
                        match logical_join_type {
                            types::LogicalJoinType::Left => Ok(types::Node::LeftJoin(
                                Box::new(left_node),
                                Box::new(right_node),
                                formula,
                            )),
                            types::LogicalJoinType::Inner => {
                                // INNER JOIN without equi-predicates: use CrossJoin + Filter
                                let cross = types::Node::CrossJoin(Box::new(left_node), Box::new(right_node));
                                Ok(types::Node::Filter(formula, Box::new(cross)))
                            }
                            types::LogicalJoinType::Right => Err(ParseError::UnsupportedJoinType(
                                "RIGHT JOIN requires an equality condition (e.g., ON a.id = b.id)".to_string(),
                            )),
                        }
                    } else {
                        let residual_formula = residual.map(|r| parse_logic_ctx(ctx, &r)).transpose()?;

                        // RIGHT JOIN: swap left/right so the preserved original-right table is the
                        // probe side (`left`) and the nullable original-left table is the build
                        // side (`right`), while preserving `LogicalJoinType::Right` so bare-column
                        // shadowing and `SELECT *` column order follow `a RIGHT JOIN b`.
                        if logical_join_type == types::LogicalJoinType::Right {
                            let swapped_keys: Vec<(PathExpr, PathExpr)> =
                                equi_keys.into_iter().map(|(l, r)| (r, l)).collect();
                            return Ok(types::Node::HashJoin {
                                left: Box::new(right_node),
                                right: Box::new(left_node),
                                equi_keys: swapped_keys,
                                residual: residual_formula,
                                join_type: types::LogicalJoinType::Right,
                            });
                        }

                        Ok(types::Node::HashJoin {
                            left: Box::new(left_node),
                            right: Box::new(right_node),
                            equi_keys,
                            residual: residual_formula,
                            join_type: logical_join_type,
                        })
                    }
                }
            }
        }
    }
}

pub(crate) fn parse_query_top(
    q: ast::Query,
    data_sources: common::DataSourceRegistry,
    registry: Arc<FunctionRegistry>,
) -> ParseResult<types::Node> {
    let empty_ctes = HashMap::new();
    let empty_aliases = HashSet::new();
    let node = parse_query_top_with_ctes(q, data_sources, registry, &empty_ctes, &empty_aliases)?;
    // A second read of stdin would see it already consumed and answer from no rows.
    match stdin_reads(&node) {
        reads if reads > 1 => Err(ParseError::StdinReadMoreThanOnce(reads)),
        _ => Ok(node),
    }
}

fn parse_query_top_with_ctes(
    q: ast::Query,
    data_sources: common::DataSourceRegistry,
    registry: Arc<FunctionRegistry>,
    outer_ctes: &HashMap<String, types::Node>,
    outer_aliases: &HashSet<String>,
) -> ParseResult<types::Node> {
    match q {
        ast::Query::With { ctes, body } => {
            let mut scoped_ctes = outer_ctes.clone();
            let mut local_names = HashSet::new();
            let empty_aliases = HashSet::new();
            for cte in ctes {
                if !local_names.insert(cte.name.clone()) {
                    return Err(ParseError::InvalidArguments(format!(
                        "duplicate CTE name '{}'",
                        cte.name
                    )));
                }
                let cte_node = parse_query_top_with_ctes(
                    *cte.query,
                    data_sources.clone(),
                    registry.clone(),
                    &scoped_ctes,
                    &empty_aliases,
                )?;
                scoped_ctes.insert(cte.name, cte_node);
            }
            parse_query_top_with_ctes(*body, data_sources, registry, &scoped_ctes, outer_aliases)
        }
        ast::Query::Select(stmt) => parse_query_with_ctes(*stmt, data_sources, registry, outer_ctes, outer_aliases),
        ast::Query::SetOp { op, all, left, right } => {
            let left_node =
                parse_query_top_with_ctes(*left, data_sources.clone(), registry.clone(), outer_ctes, outer_aliases)?;
            let right_node = parse_query_top_with_ctes(*right, data_sources, registry, outer_ctes, outer_aliases)?;
            match op {
                ast::SetOperator::Union => {
                    let union_node = types::Node::Union(Box::new(left_node), Box::new(right_node));
                    if all {
                        Ok(union_node)
                    } else {
                        Ok(types::Node::Distinct(Box::new(union_node)))
                    }
                }
                ast::SetOperator::Intersect => {
                    Ok(types::Node::Intersect(Box::new(left_node), Box::new(right_node), all))
                }
                ast::SetOperator::Except => Ok(types::Node::Except(Box::new(left_node), Box::new(right_node), all)),
            }
        }
        ast::Query::Ordered {
            query,
            order_by,
            limit,
            offset,
        } => {
            let mut root = parse_query_top_with_ctes(
                *query,
                data_sources.clone(),
                registry.clone(),
                outer_ctes,
                outer_aliases,
            )?;
            let output_columns = output_columns_of_node(&root);
            let mut query_aliases = std::collections::HashSet::new();
            if let Some(cols) = &output_columns {
                for col in cols {
                    query_aliases.insert(col.name.clone());
                }
            }
            let forbidden_outer_aliases: HashSet<String> = outer_aliases
                .iter()
                .filter(|alias| !query_aliases.contains(alias.as_str()))
                .cloned()
                .collect();
            let parsing_context = common::ParsingContext {
                data_sources,
                registry,
                query_aliases,
            };
            let empty_local = HashSet::new();
            let plan_ctx = PlanCtx {
                parsing: &parsing_context,
                ctes: outer_ctes,
                uses_cte_source: true,
                forbidden_outer_aliases: &forbidden_outer_aliases,
                enclosing_aliases: outer_aliases,
            };
            root = apply_order_offset_limit(
                &plan_ctx,
                root,
                output_columns.as_deref(),
                PostSelectClauses {
                    order_by,
                    offset,
                    limit,
                    distinct: false,
                    aggregate: false,
                    post_only_scope: true,
                    order_agg_hidden: Vec::new(),
                    positional_names: None,
                    table_aliases: &empty_local,
                },
            )?;
            Ok(super::optimizer::optimize_plan(root))
        }
    }
}

#[cfg(test)]
pub(crate) fn parse_query(
    query: ast::SelectStatement,
    data_sources: common::DataSourceRegistry,
    registry: Arc<FunctionRegistry>,
) -> ParseResult<types::Node> {
    let empty_ctes = HashMap::new();
    let empty_aliases = HashSet::new();
    parse_query_with_ctes(query, data_sources, registry, &empty_ctes, &empty_aliases)
}

struct SelectPlanState {
    named_aggregates: Vec<types::NamedAggregate>,
    named_list: Vec<types::Named>,
    non_aggregates: Vec<types::Named>,
    resolved_group_by: Vec<(String, types::Expression)>,
    /// Output column names in the exact order written in the user's `SELECT` clause,
    /// used to resolve positional `ORDER BY 1, 2` even when aggregates precede group keys.
    select_output_names: Vec<String>,
}

/// Expand positional `GROUP BY 1, 2` integer ordinals into the referenced `SELECT` expressions
/// before `having::rewrite` and group-key resolution run.
fn expand_group_by_ordinals(query: &mut ast::SelectStatement) -> ParseResult<()> {
    let Some(group_by) = query.group_by_exprs_opt.as_mut() else {
        return Ok(());
    };
    let has_ordinal = group_by
        .exprs
        .iter()
        .any(|r| matches!(r.column_expr, ast::Expression::Value(ast::Value::Integral(_))));
    if !has_ordinal {
        return Ok(());
    }
    let ast::SelectClause::SelectExpressions(select_exprs) = &query.select_clause else {
        return Err(ParseError::InvalidArguments(
            "GROUP BY position requires an explicit SELECT list".into(),
        ));
    };
    if select_exprs.iter().any(|e| matches!(e, ast::SelectExpression::Star)) {
        return Err(ParseError::InvalidArguments(
            "GROUP BY position cannot be used with SELECT *".into(),
        ));
    }
    let count = select_exprs.len();
    for r in &mut group_by.exprs {
        if let ast::Expression::Value(ast::Value::Integral(pos)) = r.column_expr {
            if pos < 1 || (pos as usize) > count {
                return Err(ParseError::InvalidArguments(format!(
                    "GROUP BY position {pos} is out of range (1..={count})"
                )));
            }
            let ast::SelectExpression::Expression(expr, alias_opt) = &select_exprs[(pos as usize) - 1] else {
                unreachable!("checked no Star above");
            };
            if super::having::has_aggregate(expr) {
                return Err(ParseError::InvalidArguments(format!(
                    "GROUP BY position {pos} cannot reference an aggregate expression"
                )));
            }
            r.column_expr = (**expr).clone();
            if r.as_clause.is_none() && alias_opt.is_some() {
                r.as_clause = alias_opt.clone();
            }
        }
    }
    Ok(())
}

fn primary_file_format(
    from_clause: &FromClause,
    data_sources: &common::DataSourceRegistry,
    ctes: &HashMap<String, types::Node>,
) -> ParseResult<String> {
    fn leftmost_name(fc: &FromClause) -> ParseResult<String> {
        match fc {
            FromClause::Tables(refs) => {
                let first = refs.first().ok_or(ParseError::FromClausePathInvalidTableReference)?;
                extract_base_name(first)
            }
            FromClause::Join { left, .. } => leftmost_name(left),
        }
    }
    let primary_table_name = leftmost_name(from_clause)?;
    if ctes.contains_key(&primary_table_name) {
        Ok("jsonl".to_string())
    } else {
        let primary_ds = data_sources.get(&primary_table_name).unwrap();
        Ok(match primary_ds {
            common::DataSource::File(_, fmt, _)
            | common::DataSource::Files(_, fmt, _)
            | common::DataSource::Stdin(fmt, _) => fmt.clone(),
        })
    }
}

fn collect_query_aliases(
    query: &ast::SelectStatement,
    having_referenced: impl IntoIterator<Item = String>,
) -> std::collections::HashSet<String> {
    let mut query_aliases: std::collections::HashSet<_> = having_referenced.into_iter().collect();
    if let ast::SelectClause::SelectExpressions(expressions) = &query.select_clause {
        for expression in expressions {
            if let ast::SelectExpression::Expression(_, Some(alias)) = expression {
                query_aliases.insert(alias.clone());
            }
        }
    }
    if let Some(group_by) = &query.group_by_exprs_opt {
        for reference in &group_by.exprs {
            if let Some(alias) = &reference.as_clause {
                query_aliases.insert(alias.clone());
            }
        }
        if let Some(alias) = &group_by.group_as_clause {
            query_aliases.insert(alias.clone());
        }
    }
    query_aliases
}

fn resolve_group_by_keys(
    plan_ctx: &PlanCtx<'_>,
    select_clause: &ast::SelectClause,
    group_by: &ast::GroupByExpression,
    state: &mut SelectPlanState,
) -> ParseResult<()> {
    // Collect aliased non-aggregate SELECT expressions so `GROUP BY <select_alias>`
    // evaluates the aliased expression rather than looking up a nonexistent raw column,
    // and `SELECT <expr> AS a ... GROUP BY <expr>` keeps the SELECT alias as output name.
    let mut select_alias_to_expr: HashMap<String, types::Expression> = HashMap::new();
    let mut select_expr_to_alias: Vec<(types::Expression, String)> = Vec::new();
    if let ast::SelectClause::SelectExpressions(select_exprs) = select_clause {
        for select_expr in select_exprs {
            let is_agg = match parse_aggregate_ctx(plan_ctx, select_expr) {
                Ok(_) => true,
                Err(ParseError::NotAggregateFunction | ParseError::TypeMismatch) => false,
                Err(error) => return Err(error),
            };
            if !is_agg {
                if let types::Named::Expression(expr, Some(alias)) = *parse_expression_ctx(plan_ctx, select_expr)? {
                    select_alias_to_expr
                        .entry(alias.clone())
                        .or_insert_with(|| expr.clone());
                    select_expr_to_alias.push((expr, alias));
                }
            }
        }
    }

    for (position, r) in group_by.exprs.iter().enumerate() {
        let mut expr = *parse_value_expression_ctx(plan_ctx, &r.column_expr)?;
        let mut substituted_alias: Option<String> = None;
        if r.as_clause.is_none() {
            if let types::Expression::Variable(path_expr) = &expr {
                if let [PathSegment::AttrName(name)] = path_expr.path_segments.as_slice() {
                    if let Some(aliased_expr) = select_alias_to_expr.get(name) {
                        substituted_alias = Some(name.clone());
                        expr = aliased_expr.clone();
                    }
                }
            }
        }

        let key_name = if let Some(alias) = substituted_alias {
            alias
        } else if let Some(alias) = &r.as_clause {
            alias.clone()
        } else if let Some((_, select_alias)) = select_expr_to_alias.iter().find(|(se, _)| se == &expr) {
            select_alias.clone()
        } else {
            match &expr {
                types::Expression::Variable(path_expr) => match path_expr.path_segments.last().unwrap() {
                    PathSegment::AttrName(s) => s.clone(),
                    PathSegment::ArrayIndex(_, _) | PathSegment::Wildcard | PathSegment::WildcardAttr => {
                        format!("_{}", position + 1)
                    }
                },
                _ => format!("_{}", position + 1),
            }
        };

        let named = types::Named::Expression(expr.clone(), Some(key_name.clone()));
        state.resolved_group_by.push((key_name, expr));
        state.non_aggregates.push(named.clone());
        state.named_list.push(named);
    }
    Ok(())
}

/// Apply `WHERE` before `SELECT` projection (SQL order: `FROM -> WHERE -> SELECT`), rewriting
/// a 2-table `CrossJoin` with equi-predicates in `WHERE` directly into a `HashJoin`.
fn apply_where_clause(
    plan_ctx: &PlanCtx<'_>,
    mut root: types::Node,
    from_clause: &FromClause,
    where_expr_opt: Option<ast::WhereExpression>,
) -> ParseResult<types::Node> {
    let Some(where_expr) = where_expr_opt else {
        return Ok(root);
    };
    if let types::Node::CrossJoin(_, _) = &root {
        let table_refs = from_clause.collect_table_references();
        if table_refs.len() == 2 {
            let mut left_alias: HashSet<String> = HashSet::new();
            left_alias.insert(get_alias_for_ref(table_refs[0]));
            let right_alias = get_alias_for_ref(table_refs[1]);

            let (equi_keys, residual) = extract_equi_predicates_from_ast(&where_expr.expr, &left_alias, &right_alias);
            if !equi_keys.is_empty() {
                let residual_formula = residual.map(|r| parse_logic_ctx(plan_ctx, &r)).transpose()?;
                if let types::Node::CrossJoin(cross_left, cross_right) = root {
                    return Ok(types::Node::HashJoin {
                        left: cross_left,
                        right: cross_right,
                        equi_keys,
                        residual: residual_formula,
                        join_type: types::LogicalJoinType::Inner,
                    });
                }
            }
        }
    }
    let filter_formula = parse_logic_ctx(plan_ctx, &where_expr.expr)?;
    root = types::Node::Filter(filter_formula, Box::new(root));
    Ok(root)
}

fn bind_aggregate_projection(
    mut named_aggregate: types::NamedAggregate,
    offset: usize,
    aggregate_inputs: &mut super::aggregate_input::InputSlots,
    state: &mut SelectPlanState,
) -> ParseResult<()> {
    if let Some(projection) = aggregate_inputs.bind_projection(&mut named_aggregate.aggregate, &state.named_list) {
        state.named_list.push(projection);
        state.named_aggregates.push(named_aggregate);
        return Ok(());
    }
    match &named_aggregate.aggregate {
        types::Aggregate::GroupAs(_) => unreachable!(),
        types::Aggregate::Count(named) => {
            state.named_aggregates.push(named_aggregate.clone());
            // COUNT(*) depends on row cardinality, not on every input column as SELECT * does.
            if !matches!(named, types::Named::Star) {
                state.named_list.push(named.clone());
            }
        }
        types::Aggregate::Avg(named)
        | types::Aggregate::First(named)
        | types::Aggregate::Last(named)
        | types::Aggregate::Max(named)
        | types::Aggregate::Min(named)
        | types::Aggregate::ApproxCountDistinct(named)
        | types::Aggregate::CountDistinct(named)
        | types::Aggregate::SumDistinct(named)
        | types::Aggregate::AvgDistinct(named) => {
            if let types::Named::Star = named {
                let label = match &named_aggregate.aggregate {
                    types::Aggregate::Avg(_) => "avg",
                    types::Aggregate::First(_) => "first",
                    types::Aggregate::Last(_) => "last",
                    types::Aggregate::Max(_) => "max",
                    types::Aggregate::Min(_) => "min",
                    types::Aggregate::ApproxCountDistinct(_) => "approx_count_distinct",
                    _ => "distinct aggregate",
                };
                return Err(ParseError::InvalidArguments(label.to_string()));
            }
            state.named_aggregates.push(named_aggregate.clone());
            state.named_list.push(named.clone());
        }
        types::Aggregate::Sum(named) => {
            let nnn = named.clone();
            match &named {
                types::Named::Star | types::Named::StarExcept(_) => {
                    return Err(ParseError::InvalidArguments("sum".to_string()));
                }
                types::Named::Expression(expr, opt_name) => match expr {
                    types::Expression::Variable(path_expr) => {
                        let l = path_expr.path_segments.last().unwrap();
                        let p = match l {
                            PathSegment::AttrName(_) => PathExpr::new(vec![l.clone()]),
                            PathSegment::ArrayIndex(_, _) | PathSegment::Wildcard | PathSegment::WildcardAttr => {
                                PathExpr::new(vec![PathSegment::AttrName(format!("_{offset}"))])
                            }
                        };
                        let n = types::Named::Expression(types::Expression::Variable(p), opt_name.clone());
                        named_aggregate.aggregate = types::Aggregate::Sum(n);
                        state.named_aggregates.push(named_aggregate);
                        state.named_list.push(nnn);
                    }
                    _ => {
                        state.named_aggregates.push(named_aggregate.clone());
                        state.named_list.push(named.clone());
                    }
                },
            }
        }
        types::Aggregate::PercentileDisc(_, column_name, _) | types::Aggregate::ApproxPercentile(_, column_name, _) => {
            state.named_aggregates.push(named_aggregate.clone());
            state.named_list.push(types::Named::Expression(
                types::Expression::Variable(column_name.clone()),
                Some(column_name.unwrap_last()),
            ));
        }
    }
    Ok(())
}

fn bind_select_clause(
    plan_ctx: &PlanCtx<'_>,
    root: types::Node,
    select_clause: ast::SelectClause,
    group_by_opt: Option<&ast::GroupByExpression>,
    aggregate_inputs: &mut super::aggregate_input::InputSlots,
    state: &mut SelectPlanState,
) -> ParseResult<types::Node> {
    match select_clause {
        ast::SelectClause::SelectExpressions(select_exprs) => {
            if select_exprs.is_empty() {
                return Ok(root);
            }
            for (offset, select_expr) in select_exprs.iter().enumerate() {
                let aggregate = match parse_aggregate_ctx(plan_ctx, select_expr) {
                    Ok(aggregate) => Some(aggregate),
                    Err(ParseError::NotAggregateFunction | ParseError::TypeMismatch) => None,
                    Err(error) => return Err(error),
                };
                if let Some(named_aggregate) = aggregate {
                    let out_name = named_aggregate.name_opt.clone().unwrap_or_else(|| {
                        format!("_{}", state.resolved_group_by.len() + state.named_aggregates.len() + 1)
                    });
                    bind_aggregate_projection(named_aggregate, offset, aggregate_inputs, state)?;
                    state.select_output_names.push(out_name);
                } else {
                    let named = *parse_expression_ctx(plan_ctx, select_expr)?;
                    if let Some(group_by) = group_by_opt {
                        if let Some(group_as_clause) = &group_by.group_as_clause {
                            if check_contains_group_as_var(std::slice::from_ref(&named), group_as_clause) {
                                let output_alias = match &named {
                                    types::Named::Expression(_, alias) => {
                                        alias.clone().unwrap_or_else(|| group_as_clause.clone())
                                    }
                                    _ => group_as_clause.clone(),
                                };
                                state.select_output_names.push(output_alias.clone());
                                state.named_list.push(named.clone());
                                state.named_aggregates.push(types::NamedAggregate::new(
                                    types::Aggregate::GroupAs(named),
                                    Some(output_alias),
                                ));
                                continue;
                            }
                        }
                        let Some(key_name) = matching_group_by_var(&named, &state.resolved_group_by) else {
                            return Err(ParseError::GroupByFieldsMismatch);
                        };
                        state.select_output_names.push(key_name);
                    } else {
                        state.non_aggregates.push(named.clone());
                        state.named_list.push(named);
                    }
                }
            }
            Ok(types::Node::Map(state.named_list.clone(), Box::new(root)))
        }
        ast::SelectClause::ValueConstructor(vc) => {
            match vc {
                ast::ValueConstructor::Expression(expr) => {
                    let e = parse_value_expression_ctx(plan_ctx, &expr)?;
                    let name = match &*e {
                        types::Expression::Variable(path_expr) => match path_expr.path_segments.last().unwrap() {
                            ast::PathSegment::AttrName(s) => Some(s.clone()),
                            _ => Some("_value".to_string()),
                        },
                        _ => Some("_value".to_string()),
                    };
                    state.named_list.push(types::Named::Expression(*e, name));
                }
                ast::ValueConstructor::TupleConstructor(tc) => {
                    for (key, val_expr) in tc.key_values.iter() {
                        let e = parse_value_expression_ctx(plan_ctx, val_expr)?;
                        state.named_list.push(types::Named::Expression(*e, Some(key.clone())));
                    }
                }
                ast::ValueConstructor::ArrayConstructor(ac) => {
                    for (idx, val_expr) in ac.values.iter().enumerate() {
                        let e = parse_value_expression_ctx(plan_ctx, val_expr)?;
                        let name = match &*e {
                            types::Expression::Variable(path_expr) => match path_expr.path_segments.last().unwrap() {
                                ast::PathSegment::AttrName(s) => Some(s.clone()),
                                _ => Some(format!("_{idx}")),
                            },
                            _ => Some(format!("_{idx}")),
                        };
                        state.named_list.push(types::Named::Expression(*e, name));
                    }
                }
            }
            Ok(types::Node::Map(state.named_list.clone(), Box::new(root)))
        }
    }
}

fn output_columns_of_node(node: &types::Node) -> Option<Vec<super::order_by::OutputColumn>> {
    match node {
        types::Node::Map(named_list, _) => {
            if named_list.is_empty()
                || named_list
                    .iter()
                    .any(|n| matches!(n, types::Named::Star | types::Named::StarExcept(_)))
            {
                return None;
            }
            Some(
                named_list
                    .iter()
                    .enumerate()
                    .map(|(position, named)| match named {
                        types::Named::Expression(_, name) => {
                            let col_name = name.clone().unwrap_or_else(|| format!("_{position}"));
                            let path = PathExpr::new(vec![PathSegment::AttrName(col_name.clone())]);
                            super::order_by::OutputColumn {
                                name: col_name,
                                path: Some(path),
                                expr: None,
                            }
                        }
                        types::Named::Star | types::Named::StarExcept(_) => unreachable!(),
                    })
                    .collect(),
            )
        }
        types::Node::GroupBy(fields, aggregates, _) => {
            let mut cols: Vec<super::order_by::OutputColumn> = fields
                .iter()
                .map(|field| {
                    let name = field.unwrap_last();
                    let path = PathExpr::new(vec![PathSegment::AttrName(name.clone())]);
                    super::order_by::OutputColumn {
                        name,
                        path: Some(path),
                        expr: None,
                    }
                })
                .collect();
            for (index, aggregate) in aggregates.iter().enumerate() {
                let name = aggregate
                    .name_opt
                    .clone()
                    .unwrap_or_else(|| format!("_{}", fields.len() + index + 1));
                let path = PathExpr::new(vec![PathSegment::AttrName(name.clone())]);
                cols.push(super::order_by::OutputColumn {
                    name,
                    path: Some(path),
                    expr: None,
                });
            }
            Some(cols)
        }
        types::Node::Filter(_, child)
        | types::Node::Distinct(child)
        | types::Node::Limit(_, child)
        | types::Node::Offset(_, child)
        | types::Node::OrderBy(_, _, child) => output_columns_of_node(child),
        types::Node::Union(left, right)
        | types::Node::Intersect(left, right, _)
        | types::Node::Except(left, right, _) => {
            let lcols = output_columns_of_node(left)?;
            let rcols = output_columns_of_node(right)?;
            let same_names =
                lcols.len() == rcols.len() && lcols.iter().zip(rcols.iter()).all(|(l, r)| l.name == r.name);
            same_names.then_some(lcols)
        }
        _ => None,
    }
}

fn build_output_columns(
    select_columns: bool,
    aggregate: bool,
    state: &SelectPlanState,
    having_hidden: &[String],
    order_agg_hidden: &[String],
) -> Option<Vec<super::order_by::OutputColumn>> {
    select_columns.then(|| {
        if aggregate {
            let keys = state
                .resolved_group_by
                .iter()
                .map(|(name, expression)| super::order_by::OutputColumn::new(name.clone(), expression));
            let aggregates =
                state
                    .named_aggregates
                    .iter()
                    .enumerate()
                    .map(|(index, aggregate)| super::order_by::OutputColumn {
                        name: aggregate
                            .name_opt
                            .clone()
                            .unwrap_or_else(|| format!("_{}", state.resolved_group_by.len() + index + 1)),
                        path: None,
                        expr: None,
                    });
            keys.chain(aggregates)
                .filter(|column| !having_hidden.contains(&column.name) && !order_agg_hidden.contains(&column.name))
                .collect()
        } else {
            state
                .named_list
                .iter()
                .enumerate()
                .map(|(position, named)| match named {
                    types::Named::Expression(expression, name) => super::order_by::OutputColumn::new(
                        name.clone().unwrap_or_else(|| format!("_{position}")),
                        expression,
                    ),
                    types::Named::Star | types::Named::StarExcept(_) => unreachable!("a SELECT list without `*`"),
                })
                .collect()
        }
    })
}

fn apply_group_by_and_having(
    plan_ctx: &PlanCtx<'_>,
    mut root: types::Node,
    group_by_opt: Option<ast::GroupByExpression>,
    having_expr_opt: Option<ast::WhereExpression>,
    having_hidden: &[String],
    state: SelectPlanState,
    file_format: &str,
) -> ParseResult<types::Node> {
    let aggregate = !state.named_aggregates.is_empty() || group_by_opt.is_some();
    if !aggregate {
        if having_expr_opt.is_some() {
            return Err(ParseError::HavingClauseWithoutGroupBy);
        }
        return Ok(root);
    }

    if let Some(group_by) = group_by_opt {
        if state.named_aggregates.is_empty() {
            if let Some(group_as_clause) = &group_by.group_as_clause {
                if !check_contains_group_as_var(&state.named_list, group_as_clause) {
                    return Err(ParseError::GroupByWithoutAggregateFunction);
                }
            }
        }
        let fields: Vec<PathExpr> = state
            .resolved_group_by
            .iter()
            .map(|(name, _)| PathExpr::new(vec![PathSegment::AttrName(name.clone())]))
            .collect();

        // SELECT * with GROUP BY is not supported for jsonl or multi-table queries
        if state.non_aggregates.iter().any(|n| matches!(n, types::Named::Star))
            && (plan_ctx.parsing.data_sources.len() > 1 || execution::datasource::is_dynamic_format(file_format))
        {
            return Err(ParseError::StarGroupByUnsupported);
        }

        if !is_match_group_by_fields(&fields, &state.non_aggregates, file_format) {
            return Err(ParseError::GroupByFieldsMismatch);
        }

        root = types::Node::GroupBy(fields, state.named_aggregates, Box::new(root));
    } else {
        root = types::Node::GroupBy(Vec::new(), state.named_aggregates, Box::new(root));
    }

    let visible_output = (!having_hidden.is_empty()).then(|| super::having::visible_output(&root, having_hidden));
    if let Some(having_expr) = having_expr_opt {
        let filter_formula = parse_logic_ctx(plan_ctx, &having_expr.expr)?;
        root = types::Node::Filter(filter_formula, Box::new(root));
    }
    if let Some(visible_output) = visible_output {
        root = types::Node::Map(visible_output, Box::new(root));
    }
    Ok(root)
}

struct PostSelectClauses<'a> {
    order_by: Option<ast::OrderByExpression>,
    offset: Option<ast::OffsetExpression>,
    limit: Option<ast::LimitExpression>,
    distinct: bool,
    aggregate: bool,
    /// True for `Query::Ordered` (set operations / parenthesized queries) where `ORDER BY`
    /// evaluates strictly on the child query's output rows rather than raw table inputs.
    post_only_scope: bool,
    /// Hidden aggregate columns kept alive through `HAVING` for `ORDER BY` expressions.
    order_agg_hidden: Vec<String>,
    /// Output column names in `SELECT` clause order for aggregate queries, so positional
    /// `ORDER BY 1, 2` follows `SELECT` order even when aggregates precede `GROUP BY` keys.
    positional_names: Option<Vec<String>>,
    /// Local `FROM` table aliases of this query block (disambiguates `table_alias.col` vs
    /// `computed_alias.sub` in `ORDER BY`).
    table_aliases: &'a HashSet<String>,
}

fn map_order_expr_columns(
    expr: &ast::Expression,
    f: &mut impl FnMut(&PathExpr) -> ParseResult<PathExpr>,
) -> ParseResult<ast::Expression> {
    use ast::{CaseWhenExpression, Expression as E, SelectExpression};
    Ok(match expr {
        E::Column(path) => E::Column(f(path)?),
        E::Value(_) | E::Subquery(_) | E::Exists(_) => expr.clone(),
        E::BinaryOperator(op, l, r) => E::BinaryOperator(
            op.clone(),
            Box::new(map_order_expr_columns(l, f)?),
            Box::new(map_order_expr_columns(r, f)?),
        ),
        E::UnaryOperator(op, inner) => E::UnaryOperator(op.clone(), Box::new(map_order_expr_columns(inner, f)?)),
        E::FuncCall(name, args, within) => {
            let mapped_args = args
                .iter()
                .map(|arg| match arg {
                    SelectExpression::Star => Ok(SelectExpression::Star),
                    SelectExpression::Expression(inner, alias) => Ok(SelectExpression::Expression(
                        Box::new(map_order_expr_columns(inner, f)?),
                        alias.clone(),
                    )),
                })
                .collect::<ParseResult<Vec<_>>>()?;
            E::FuncCall(name.clone(), mapped_args, within.clone())
        }
        E::DistinctFuncCall(name, args) => {
            let mapped_args = args
                .iter()
                .map(|arg| match arg {
                    SelectExpression::Star => Ok(SelectExpression::Star),
                    SelectExpression::Expression(inner, alias) => Ok(SelectExpression::Expression(
                        Box::new(map_order_expr_columns(inner, f)?),
                        alias.clone(),
                    )),
                })
                .collect::<ParseResult<Vec<_>>>()?;
            E::DistinctFuncCall(name.clone(), mapped_args)
        }
        E::CaseWhenExpression(cwe) => {
            let branches = cwe
                .branches
                .iter()
                .map(|(cond, then_e)| Ok((map_order_expr_columns(cond, f)?, map_order_expr_columns(then_e, f)?)))
                .collect::<ParseResult<Vec<_>>>()?;
            let else_expr = cwe
                .else_expr
                .as_ref()
                .map(|e| map_order_expr_columns(e, f).map(Box::new))
                .transpose()?;
            E::CaseWhenExpression(CaseWhenExpression { branches, else_expr })
        }
        E::IsNull(inner) => E::IsNull(Box::new(map_order_expr_columns(inner, f)?)),
        E::IsNotNull(inner) => E::IsNotNull(Box::new(map_order_expr_columns(inner, f)?)),
        E::IsMissing(inner) => E::IsMissing(Box::new(map_order_expr_columns(inner, f)?)),
        E::IsNotMissing(inner) => E::IsNotMissing(Box::new(map_order_expr_columns(inner, f)?)),
        E::Like(l, r) => E::Like(
            Box::new(map_order_expr_columns(l, f)?),
            Box::new(map_order_expr_columns(r, f)?),
        ),
        E::NotLike(l, r) => E::NotLike(
            Box::new(map_order_expr_columns(l, f)?),
            Box::new(map_order_expr_columns(r, f)?),
        ),
        E::ILike(l, r) => E::ILike(
            Box::new(map_order_expr_columns(l, f)?),
            Box::new(map_order_expr_columns(r, f)?),
        ),
        E::NotILike(l, r) => E::NotILike(
            Box::new(map_order_expr_columns(l, f)?),
            Box::new(map_order_expr_columns(r, f)?),
        ),
        E::In(inner, values) => E::In(
            Box::new(map_order_expr_columns(inner, f)?),
            values
                .iter()
                .map(|v| map_order_expr_columns(v, f))
                .collect::<ParseResult<Vec<_>>>()?,
        ),
        E::NotIn(inner, values) => E::NotIn(
            Box::new(map_order_expr_columns(inner, f)?),
            values
                .iter()
                .map(|v| map_order_expr_columns(v, f))
                .collect::<ParseResult<Vec<_>>>()?,
        ),
        E::InSubquery(inner, sub) => E::InSubquery(Box::new(map_order_expr_columns(inner, f)?), sub.clone()),
        E::NotInSubquery(inner, sub) => E::NotInSubquery(Box::new(map_order_expr_columns(inner, f)?), sub.clone()),
        E::Between(v, lo, hi) => E::Between(
            Box::new(map_order_expr_columns(v, f)?),
            Box::new(map_order_expr_columns(lo, f)?),
            Box::new(map_order_expr_columns(hi, f)?),
        ),
        E::NotBetween(v, lo, hi) => E::NotBetween(
            Box::new(map_order_expr_columns(v, f)?),
            Box::new(map_order_expr_columns(lo, f)?),
            Box::new(map_order_expr_columns(hi, f)?),
        ),
        E::Cast(inner, ty) => E::Cast(Box::new(map_order_expr_columns(inner, f)?), ty.clone()),
    })
}

fn expr_references_computed_alias(
    expr: &ast::Expression,
    columns: &[super::order_by::OutputColumn],
    table_aliases: &HashSet<String>,
) -> bool {
    let mut found = false;
    let _ = map_order_expr_columns(expr, &mut |path| {
        if let Some(PathSegment::AttrName(name) | PathSegment::ArrayIndex(name, _)) = path.path_segments.first() {
            if let Some(col) = super::order_by::find_column(columns, name) {
                let single_attr = matches!(path.path_segments.as_slice(), [PathSegment::AttrName(_)]);
                if col.path.is_none() && (single_attr || !table_aliases.contains(name)) {
                    found = true;
                }
            }
        }
        Ok(path.clone())
    });
    found
}

fn push_hidden_expr(
    list: &mut Vec<(types::Expression, String)>,
    expr: types::Expression,
    columns: &[super::order_by::OutputColumn],
    extra_reserved: &[String],
    prefix: &str,
) -> PathExpr {
    let name = match list.iter().find(|(existing, _)| existing == &expr) {
        Some((_, name)) => name.clone(),
        None => {
            let name = super::order_by::hidden_name_with_prefix(columns, extra_reserved, prefix, list.len());
            list.push((expr, name.clone()));
            name
        }
    };
    PathExpr::new(vec![PathSegment::AttrName(name)])
}

fn apply_order_offset_limit(
    plan_ctx: &PlanCtx<'_>,
    mut root: types::Node,
    output_columns: Option<&[super::order_by::OutputColumn]>,
    clauses: PostSelectClauses<'_>,
) -> ParseResult<types::Node> {
    if clauses.distinct {
        root = types::Node::Distinct(Box::new(root));
    }

    let order_agg_hidden = clauses.order_agg_hidden;
    let positional_names = clauses.positional_names;
    let table_aliases = clauses.table_aliases;
    let mut need_strip_visible = !order_agg_hidden.is_empty();
    let mut star_excluded: Vec<String> = order_agg_hidden.clone();

    if let Some(order_by_expr) = clauses.order_by {
        let mut column_names = Vec::new();
        let mut orderings = Vec::new();
        // Input expressions projected as hidden columns inside the SELECT `Map`.
        let mut select_hidden: Vec<(types::Expression, String)> = Vec::new();
        // Post-output expressions projected as hidden columns in a `Map` above `GroupBy`/`Distinct`/`Map`.
        let mut post_hidden: Vec<(types::Expression, String)> = Vec::new();
        let cols_slice = output_columns.unwrap_or(&[]);

        // Augmented context for post-output expressions so fixed-schema validation accepts output aliases.
        let mut post_aliases = plan_ctx.parsing.query_aliases.clone();
        for col in cols_slice {
            post_aliases.insert(col.name.clone());
        }
        for name in &order_agg_hidden {
            post_aliases.insert(name.clone());
        }

        let post_scope_only = clauses.aggregate || clauses.distinct || clauses.post_only_scope;

        for ordering_term in order_by_expr.ordering_terms {
            let ordering = parse_ordering(ordering_term.ordering)?;
            let sort_path = match ordering_term.expr {
                ast::Expression::Value(ast::Value::Integral(pos)) => {
                    if let Some(ref names) = positional_names {
                        if pos < 1 || (pos as usize) > names.len() {
                            return Err(ParseError::InvalidArguments(format!(
                                "ORDER BY position {pos} is out of range (1..={})",
                                names.len()
                            )));
                        }
                        PathExpr::new(vec![PathSegment::AttrName(names[(pos as usize) - 1].clone())])
                    } else if let Some(columns) = output_columns {
                        if pos < 1 || (pos as usize) > columns.len() {
                            return Err(ParseError::InvalidArguments(format!(
                                "ORDER BY position {pos} is out of range (1..={})",
                                columns.len()
                            )));
                        }
                        let idx = (pos as usize) - 1;
                        let target = &columns[idx];
                        let is_effective = columns.iter().rposition(|c| c.name == target.name) == Some(idx);
                        if is_effective || post_scope_only {
                            PathExpr::new(vec![PathSegment::AttrName(target.name.clone())])
                        } else if let Some(ref expr) = target.expr {
                            push_hidden_expr(&mut select_hidden, expr.clone(), columns, &order_agg_hidden, "__order_")
                        } else {
                            PathExpr::new(vec![PathSegment::AttrName(target.name.clone())])
                        }
                    } else {
                        return Err(ParseError::InvalidArguments(
                            "ORDER BY position cannot be used with SELECT * or heterogeneous set operations".into(),
                        ));
                    }
                }
                ast::Expression::Column(key) => {
                    let is_hidden_agg = matches!(
                        key.path_segments.as_slice(),
                        [PathSegment::AttrName(name)] if order_agg_hidden.iter().any(|h| h == name)
                    );
                    if is_hidden_agg {
                        key
                    } else {
                        match output_columns {
                            None => {
                                check_not_correlated(plan_ctx, &key)?;
                                validate_fixed_schema_column(plan_ctx, &key)?;
                                key
                            }
                            Some(columns) => {
                                match super::order_by::resolve_with_aliases(columns, &key, table_aliases) {
                                    super::order_by::OrderKey::Output(path) => path,
                                    super::order_by::OrderKey::Input if clauses.aggregate => {
                                        return Err(ParseError::OrderByNotGrouped(super::order_by::display(&key)));
                                    }
                                    super::order_by::OrderKey::Input if clauses.distinct => {
                                        return Err(ParseError::OrderByNotInDistinct(super::order_by::display(&key)));
                                    }
                                    super::order_by::OrderKey::Input if clauses.post_only_scope => {
                                        check_not_correlated(plan_ctx, &key)?;
                                        key
                                    }
                                    super::order_by::OrderKey::Input => {
                                        check_not_correlated(plan_ctx, &key)?;
                                        validate_fixed_schema_column(plan_ctx, &key)?;
                                        push_hidden_expr(
                                            &mut select_hidden,
                                            types::Expression::Variable(key),
                                            columns,
                                            &order_agg_hidden,
                                            "__order_",
                                        )
                                    }
                                }
                            }
                        }
                    }
                }
                expr if post_scope_only => {
                    // For SELECT DISTINCT, allow ordering by an expression that identically
                    // matches a selected output expression (e.g. `SELECT DISTINCT a + 1 AS x ... ORDER BY a + 1`).
                    let matched_selected = if clauses.distinct && !clauses.aggregate {
                        output_columns.and_then(|columns| {
                            parse_value_expression_ctx(plan_ctx, &expr)
                                .ok()
                                .and_then(|lowered| super::order_by::resolve_expression(columns, &lowered))
                        })
                    } else {
                        None
                    };
                    if let Some(path) = matched_selected {
                        path
                    } else {
                        let rewritten = map_order_expr_columns(&expr, &mut |path| {
                            if let [PathSegment::AttrName(name)] = path.path_segments.as_slice() {
                                if order_agg_hidden.iter().any(|h| h == name) {
                                    return Ok(path.clone());
                                }
                            }
                            match output_columns {
                                Some(columns) => {
                                    match super::order_by::resolve_with_aliases(columns, path, table_aliases) {
                                        super::order_by::OrderKey::Output(resolved) => Ok(resolved),
                                        super::order_by::OrderKey::Input if clauses.aggregate => {
                                            Err(ParseError::OrderByNotGrouped(super::order_by::display(path)))
                                        }
                                        super::order_by::OrderKey::Input if clauses.distinct => {
                                            Err(ParseError::OrderByNotInDistinct(super::order_by::display(path)))
                                        }
                                        super::order_by::OrderKey::Input => {
                                            check_not_correlated(plan_ctx, path)?;
                                            Ok(path.clone())
                                        }
                                    }
                                }
                                None => {
                                    check_not_correlated(plan_ctx, path)?;
                                    Ok(path.clone())
                                }
                            }
                        })?;
                        let post_parsing = common::ParsingContext {
                            data_sources: plan_ctx.parsing.data_sources.clone(),
                            registry: plan_ctx.parsing.registry.clone(),
                            query_aliases: post_aliases.clone(),
                        };
                        let post_ctx = PlanCtx {
                            parsing: &post_parsing,
                            ctes: plan_ctx.ctes,
                            uses_cte_source: plan_ctx.uses_cte_source,
                            forbidden_outer_aliases: plan_ctx.forbidden_outer_aliases,
                            enclosing_aliases: plan_ctx.enclosing_aliases,
                        };
                        let logical_expr = *parse_value_expression_ctx(&post_ctx, &rewritten)?;
                        let path = push_hidden_expr(
                            &mut post_hidden,
                            logical_expr,
                            cols_slice,
                            &order_agg_hidden,
                            "__order_post_",
                        );
                        if output_columns.is_none() {
                            star_excluded.push(path.unwrap_last());
                        }
                        path
                    }
                }
                expr => match output_columns {
                    Some(columns) if !expr_references_computed_alias(&expr, columns, table_aliases) => {
                        let rewritten = map_order_expr_columns(&expr, &mut |path| {
                            if let [PathSegment::AttrName(name)] = path.path_segments.as_slice() {
                                if let Some(col) = super::order_by::find_column(columns, name) {
                                    if let Some(src_path) = &col.path {
                                        return Ok(src_path.clone());
                                    }
                                }
                            }
                            Ok(path.clone())
                        })?;
                        let logical_expr = *parse_value_expression_ctx(plan_ctx, &rewritten)?;
                        if let Some(existing) = super::order_by::resolve_expression(columns, &logical_expr) {
                            existing
                        } else {
                            push_hidden_expr(&mut select_hidden, logical_expr, columns, &order_agg_hidden, "__order_")
                        }
                    }
                    Some(columns) => {
                        // References a computed SELECT alias (e.g. `SELECT a + 1 AS s ... ORDER BY s * 2`):
                        // evaluate above SELECT so aliases aren't re-evaluated; carry any extra
                        // unselected input columns through SELECT as hidden pass-throughs.
                        let rewritten =
                            map_order_expr_columns(&expr, &mut |path| match super::order_by::resolve_with_aliases(
                                columns,
                                path,
                                table_aliases,
                            ) {
                                super::order_by::OrderKey::Output(resolved) => Ok(resolved),
                                super::order_by::OrderKey::Input => {
                                    check_not_correlated(plan_ctx, path)?;
                                    validate_fixed_schema_column(plan_ctx, path)?;
                                    let hidden_in = push_hidden_expr(
                                        &mut select_hidden,
                                        types::Expression::Variable(path.clone()),
                                        columns,
                                        &order_agg_hidden,
                                        "__order_in_",
                                    );
                                    post_aliases.insert(hidden_in.unwrap_last());
                                    Ok(hidden_in)
                                }
                            })?;
                        let post_parsing = common::ParsingContext {
                            data_sources: plan_ctx.parsing.data_sources.clone(),
                            registry: plan_ctx.parsing.registry.clone(),
                            query_aliases: post_aliases.clone(),
                        };
                        let post_ctx = PlanCtx {
                            parsing: &post_parsing,
                            ctes: plan_ctx.ctes,
                            uses_cte_source: plan_ctx.uses_cte_source,
                            forbidden_outer_aliases: plan_ctx.forbidden_outer_aliases,
                            enclosing_aliases: plan_ctx.enclosing_aliases,
                        };
                        let logical_expr = *parse_value_expression_ctx(&post_ctx, &rewritten)?;
                        push_hidden_expr(
                            &mut post_hidden,
                            logical_expr,
                            columns,
                            &order_agg_hidden,
                            "__order_post_",
                        )
                    }
                    None => {
                        // `SELECT * ... ORDER BY <expr>`
                        let logical_expr = *parse_value_expression_ctx(plan_ctx, &expr)?;
                        let path =
                            push_hidden_expr(&mut post_hidden, logical_expr, &[], &order_agg_hidden, "__order_post_");
                        star_excluded.push(path.unwrap_last());
                        path
                    }
                },
            };
            // Flatten multi-segment / indexed sort keys (`obj.b`, `arr[0]`) into a hidden
            // single-segment column so `BatchOrderByOperator`, `MorselTopNStream`, and external
            // sort spill handle them natively.
            let sort_path = if matches!(sort_path.path_segments.as_slice(), [PathSegment::AttrName(_)]) {
                sort_path
            } else {
                let path = push_hidden_expr(
                    &mut post_hidden,
                    types::Expression::Variable(sort_path),
                    cols_slice,
                    &order_agg_hidden,
                    "__order_path_",
                );
                if output_columns.is_none() {
                    star_excluded.push(path.unwrap_last());
                }
                path
            };
            column_names.push(sort_path);
            orderings.push(ordering);
        }

        if !select_hidden.is_empty() {
            let types::Node::Map(named_list, _) = &mut root else {
                unreachable!("a SELECT list without aggregates or DISTINCT is the plan's top Map");
            };
            named_list.extend(
                select_hidden
                    .into_iter()
                    .map(|(expr, name)| types::Named::Expression(expr, Some(name))),
            );
            need_strip_visible = true;
        }
        if !post_hidden.is_empty() {
            let mut map_items = match output_columns {
                Some(columns) => {
                    let mut items = super::order_by::visible(columns);
                    for name in &order_agg_hidden {
                        let path = PathExpr::new(vec![PathSegment::AttrName(name.clone())]);
                        if column_names.contains(&path) {
                            items.push(types::Named::Expression(
                                types::Expression::Variable(path),
                                Some(name.clone()),
                            ));
                        }
                    }
                    items
                }
                None => vec![types::Named::Star],
            };
            map_items.extend(
                post_hidden
                    .into_iter()
                    .map(|(expr, name)| types::Named::Expression(expr, Some(name))),
            );
            root = types::Node::Map(map_items, Box::new(root));
            need_strip_visible = true;
        }
        root = types::Node::OrderBy(column_names, orderings, Box::new(root));
    }

    if let Some(offset_expr) = clauses.offset {
        if offset_expr.row_count > 0 {
            root = types::Node::Offset(offset_expr.row_count, Box::new(root));
        }
    }

    if let Some(limit_expr) = clauses.limit {
        root = types::Node::Limit(limit_expr.row_count, Box::new(root));
    }

    // Above LIMIT, so `LIMIT` over `ORDER BY` stays one top-N operator.
    if need_strip_visible {
        if let Some(columns) = output_columns {
            root = types::Node::Map(super::order_by::visible(columns), Box::new(root));
        } else if !star_excluded.is_empty() {
            root = types::Node::Map(vec![types::Named::StarExcept(star_excluded)], Box::new(root));
        }
    }
    Ok(root)
}

fn parse_query_with_ctes(
    mut query: ast::SelectStatement,
    data_sources: common::DataSourceRegistry,
    registry: Arc<FunctionRegistry>,
    ctes: &HashMap<String, types::Node>,
    outer_aliases: &HashSet<String>,
) -> ParseResult<types::Node> {
    expand_group_by_ordinals(&mut query)?;
    let compound_select = super::having::rewrite_compound_select(&mut query)?;
    let having_rewrite = super::having::rewrite(&mut query)?;
    let mut aggregate_inputs = super::aggregate_input::InputSlots::new(&query);

    check_env(&data_sources, ctes, &query.from_clause)?;

    let uses_cte_source = query.from_clause.collect_table_references().iter().any(|table_ref| {
        matches!(
            table_ref.path_expr.path_segments.first(),
            Some(PathSegment::AttrName(name)) if ctes.contains_key(name)
        )
    });
    let file_format = primary_file_format(&query.from_clause, &data_sources, ctes)?;
    let query_aliases = collect_query_aliases(&query, having_rewrite.referenced);

    let local_aliases: HashSet<String> = query
        .from_clause
        .collect_table_references()
        .into_iter()
        .map(get_alias_for_ref)
        .collect();
    let forbidden_outer_aliases: HashSet<String> = outer_aliases
        .iter()
        .filter(|alias| !local_aliases.contains(*alias))
        .cloned()
        .collect();
    let enclosing_aliases: HashSet<String> = outer_aliases.union(&local_aliases).cloned().collect();

    let parsing_context = common::ParsingContext {
        data_sources,
        registry,
        query_aliases,
    };
    let plan_ctx = PlanCtx {
        parsing: &parsing_context,
        ctes,
        uses_cte_source,
        forbidden_outer_aliases: &forbidden_outer_aliases,
        enclosing_aliases: &enclosing_aliases,
    };

    let mut root = build_from_node(&plan_ctx, &query.from_clause, false)?;
    let mut state = SelectPlanState {
        named_aggregates: Vec::new(),
        named_list: Vec::new(),
        non_aggregates: Vec::new(),
        resolved_group_by: Vec::new(),
        select_output_names: Vec::new(),
    };

    if let Some(group_by) = &query.group_by_exprs_opt {
        resolve_group_by_keys(&plan_ctx, &query.select_clause, group_by, &mut state)?;
    }

    root = apply_where_clause(&plan_ctx, root, &query.from_clause, query.where_expr_opt)?;

    // ORDER BY keys resolve against the columns of a SELECT list without `*` (`order_by.rs`),
    // including `SELECT VALUE ...` constructors.
    let select_columns = match &query.select_clause {
        ast::SelectClause::SelectExpressions(expressions) => {
            !expressions.is_empty()
                && !expressions
                    .iter()
                    .any(|expression| matches!(expression, ast::SelectExpression::Star))
        }
        ast::SelectClause::ValueConstructor(_) => true,
    };

    root = bind_select_clause(
        &plan_ctx,
        root,
        query.select_clause,
        query.group_by_exprs_opt.as_ref(),
        &mut aggregate_inputs,
        &mut state,
    )?;

    let aggregate = !state.named_aggregates.is_empty() || query.group_by_exprs_opt.is_some();
    let (output_columns, positional_names, order_agg_hidden) = if let Some(ref compound) = compound_select {
        let visible_names: HashSet<&str> = compound.items.iter().map(|item| item.name.as_str()).collect();
        let mut order_agg_hidden = having_rewrite.order_hidden;
        for name in &having_rewrite.order_referenced {
            if !visible_names.contains(name.as_str()) && !order_agg_hidden.contains(name) {
                order_agg_hidden.push(name.clone());
            }
        }
        let cols: Vec<super::order_by::OutputColumn> = compound
            .items
            .iter()
            .map(|item| {
                if let Some(ref key_name) = item.passthrough_key {
                    if let Some((_, key_expr)) = state.resolved_group_by.iter().find(|(k, _)| k == key_name) {
                        return super::order_by::OutputColumn::new(item.name.clone(), key_expr);
                    }
                }
                super::order_by::OutputColumn {
                    name: item.name.clone(),
                    path: None,
                    expr: None,
                }
            })
            .collect();
        let pos_names: Vec<String> = compound.items.iter().map(|item| item.name.clone()).collect();
        (Some(cols), Some(pos_names), order_agg_hidden)
    } else {
        let output_columns = build_output_columns(
            select_columns,
            aggregate,
            &state,
            &having_rewrite.hidden,
            &having_rewrite.order_hidden,
        );
        let positional_names = (select_columns && aggregate).then(|| {
            state
                .select_output_names
                .iter()
                .filter(|name| !having_rewrite.hidden.contains(name) && !having_rewrite.order_hidden.contains(name))
                .cloned()
                .collect()
        });
        (output_columns, positional_names, having_rewrite.order_hidden)
    };

    let strip_having_hidden: &[String] = if compound_select.is_some() {
        &[]
    } else {
        &having_rewrite.hidden
    };
    root = apply_group_by_and_having(
        &plan_ctx,
        root,
        query.group_by_exprs_opt,
        query.having_expr_opt,
        strip_having_hidden,
        state,
        &file_format,
    )?;

    if let Some(compound) = compound_select {
        let mut post_aliases = plan_ctx.parsing.query_aliases.clone();
        for name in &compound.inner_names {
            post_aliases.insert(name.clone());
        }
        for name in &order_agg_hidden {
            post_aliases.insert(name.clone());
        }
        let post_parsing = common::ParsingContext {
            data_sources: plan_ctx.parsing.data_sources.clone(),
            registry: plan_ctx.parsing.registry.clone(),
            query_aliases: post_aliases,
        };
        let post_ctx = PlanCtx {
            parsing: &post_parsing,
            ctes: plan_ctx.ctes,
            uses_cte_source: plan_ctx.uses_cte_source,
            forbidden_outer_aliases: plan_ctx.forbidden_outer_aliases,
            enclosing_aliases: plan_ctx.enclosing_aliases,
        };
        let mut post_map_items = Vec::with_capacity(compound.items.len() + order_agg_hidden.len());
        for item in &compound.items {
            let expr = *parse_value_expression_ctx(&post_ctx, &item.expr)?;
            post_map_items.push(types::Named::Expression(expr, Some(item.name.clone())));
        }
        for name in &order_agg_hidden {
            post_map_items.push(types::Named::Expression(
                types::Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(name.clone())])),
                Some(name.clone()),
            ));
        }
        root = types::Node::Map(post_map_items, Box::new(root));
    }

    root = apply_order_offset_limit(
        &plan_ctx,
        root,
        output_columns.as_deref(),
        PostSelectClauses {
            order_by: query.order_by_expr_opt,
            offset: query.offset_expr_opt,
            limit: query.limit_expr_opt,
            distinct: query.distinct,
            aggregate,
            post_only_scope: false,
            order_agg_hidden,
            positional_names,
            table_aliases: &local_aliases,
        },
    )?;

    Ok(super::optimizer::optimize_plan(root))
}

fn is_match_group_by_fields(variables: &[ast::PathExpr], named_list: &[types::Named], file_format: &str) -> bool {
    let a: HashSet<PathExpr> = variables.iter().cloned().collect();
    let mut b: HashSet<PathExpr> = HashSet::new();

    for named in named_list.iter() {
        match named {
            types::Named::Expression(expr, name_opt) => {
                if let Some(name) = name_opt {
                    b.insert(PathExpr::new(vec![PathSegment::AttrName(name.clone())]));
                } else {
                    match expr {
                        types::Expression::Variable(path_expr) => {
                            b.insert(path_expr.clone());
                        }
                        _ => {
                            return false;
                        }
                    }
                }
            }
            types::Named::Star | types::Named::StarExcept(_) => {
                if file_format == "elb" {
                    for field_name in execution::datasource::ClassicLoadBalancerLogField::field_names().iter() {
                        b.insert(PathExpr::new(vec![PathSegment::AttrName(field_name.clone())]));
                    }
                } else if file_format == "alb" {
                    for field_name in execution::datasource::ApplicationLoadBalancerLogField::field_names().iter() {
                        b.insert(PathExpr::new(vec![PathSegment::AttrName(field_name.clone())]));
                    }
                } else if file_format == "squid" {
                    for field_name in execution::datasource::SquidLogField::field_names().iter() {
                        b.insert(PathExpr::new(vec![PathSegment::AttrName(field_name.clone())]));
                    }
                } else if file_format == "s3" {
                    for field_name in execution::datasource::S3Field::field_names().iter() {
                        b.insert(PathExpr::new(vec![PathSegment::AttrName(field_name.clone())]));
                    }
                } else {
                    // jsonl has no fixed schema -- cannot expand Star
                    return false;
                }
            }
        }
    }

    a == b
}

#[cfg(test)]
#[path = "parser_tests.rs"]
mod test;
