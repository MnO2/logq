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
}

#[cfg(test)]
fn parse_logic(ctx: &common::ParsingContext, expr: &ast::Expression) -> ParseResult<Box<types::Formula>> {
    let empty_ctes = HashMap::new();
    let pctx = PlanCtx {
        parsing: ctx,
        ctes: &empty_ctes,
        uses_cte_source: false,
    };
    parse_logic_ctx(&pctx, expr)
}

#[cfg(test)]
fn parse_logic_expression(ctx: &common::ParsingContext, expr: &ast::Expression) -> ParseResult<Box<types::Expression>> {
    let empty_ctes = HashMap::new();
    let pctx = PlanCtx {
        parsing: ctx,
        ctes: &empty_ctes,
        uses_cte_source: false,
    };
    parse_logic_expression_ctx(&pctx, expr)
}

#[cfg(test)]
fn parse_value_expression(
    ctx: &common::ParsingContext,
    value_expr: &ast::Expression,
) -> ParseResult<Box<types::Expression>> {
    let empty_ctes = HashMap::new();
    let pctx = PlanCtx {
        parsing: ctx,
        ctes: &empty_ctes,
        uses_cte_source: false,
    };
    parse_value_expression_ctx(&pctx, value_expr)
}

#[cfg(test)]
fn parse_condition(ctx: &common::ParsingContext, condition: &ast::Expression) -> ParseResult<Box<types::Formula>> {
    let empty_ctes = HashMap::new();
    let pctx = PlanCtx {
        parsing: ctx,
        ctes: &empty_ctes,
        uses_cte_source: false,
    };
    parse_condition_ctx(&pctx, condition)
}

#[cfg(test)]
fn parse_aggregate(ctx: &ParsingContext, select_expr: &ast::SelectExpression) -> ParseResult<types::NamedAggregate> {
    let empty_ctes = HashMap::new();
    let pctx = PlanCtx {
        parsing: ctx,
        ctes: &empty_ctes,
        uses_cte_source: false,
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
        ast::Expression::UnaryOperator(op, c) => {
            if op == &ast::UnaryOperator::Not {
                let formula = parse_prefix_operator(ctx, types::LogicPrefixOp::Not, c)?;
                Ok(formula)
            } else {
                unreachable!()
            }
        }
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
            )?;
            Ok(Box::new(types::Formula::NotInSubquery(expr, Box::new(sub_node))))
        }
        ast::Expression::Exists(subquery) => {
            let sub_node = parse_query_top_with_ctes(
                *subquery.clone(),
                ctx.parsing.data_sources.clone(),
                ctx.parsing.registry.clone(),
                ctx.ctes,
            )?;
            Ok(Box::new(types::Formula::Exists(Box::new(sub_node))))
        }
        ast::Expression::Between(_, _, _) | ast::Expression::NotBetween(_, _, _) => {
            unreachable!("BETWEEN/NOT BETWEEN should be desugared before reaching the logical planner")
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
        ast::Expression::UnaryOperator(op, expr) if op == &ast::UnaryOperator::Not => {
            let formula = parse_prefix_operator(ctx, types::LogicPrefixOp::Not, expr)?;
            Ok(Box::new(types::Expression::Logic(formula)))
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
            validate_fixed_schema_column(ctx, path_expr)?;
            Ok(Box::new(types::Expression::Variable(path_expr.clone())))
        }
        ast::Expression::BinaryOperator(_, _, _) => parse_binary_operator(ctx, value_expr),
        ast::Expression::UnaryOperator(_, _) => parse_unary_operator(ctx, value_expr),
        ast::Expression::FuncCall(func_name, select_exprs, _) => {
            // Validate scalar functions at planning time.
            // Aggregate functions are handled by parse_aggregate_ctx() and should not
            // be validated as scalar functions.
            if !is_aggregate_name(func_name) {
                ctx.parsing
                    .registry
                    .validate(func_name, select_exprs.len())
                    .map_err(ParseError::from)?;
            }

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
            )?;
            let formula = Box::new(types::Formula::Exists(Box::new(sub_node)));
            Ok(Box::new(types::Expression::Logic(formula)))
        }
        ast::Expression::Between(_, _, _) | ast::Expression::NotBetween(_, _, _) => {
            unreachable!("BETWEEN/NOT BETWEEN should be desugared before reaching the logical planner")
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
            )?;
            Ok(Box::new(types::Expression::Subquery(Box::new(inner_node))))
        }
    }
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
        | "percentile_disc" | "approx_percentile"
        // group_as:
        | "group_as" => true,
        _ => false,
    }
}

fn parse_ordering(ordering: ast::Ordering) -> ParseResult<types::Ordering> {
    match ordering {
        ast::Ordering::Desc => Ok(types::Ordering::Desc),
        ast::Ordering::Asc => Ok(types::Ordering::Asc),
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
                    let ordering = parse_ordering(within_group_clause.ordering_term.ordering.clone())?;
                    let column = within_group_clause.ordering_term.column_name.clone();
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

fn check_contains_group_as_var(named_list: &[types::Named], group_as_var: &String) -> bool {
    for named in named_list.iter() {
        match named {
            types::Named::Expression(expr, var_name_opt) => {
                if let Some(var_name) = var_name_opt {
                    if var_name.eq(group_as_var) {
                        return true;
                    }
                } else if let types::Expression::Variable(var_name) = expr {
                    let path_expr = &PathExpr::new(vec![PathSegment::AttrName(group_as_var.clone())]);
                    if path_expr.eq(var_name) {
                        return true;
                    }
                }
            }
            types::Named::Star => {}
        }
    }

    false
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

fn check_group_by_vars(named: &Named, resolved_group_by: &[(String, types::Expression)]) -> bool {
    let Named::Expression(expr, _) = named else {
        return false;
    };
    if resolved_group_by.iter().any(|(_, gb_expr)| gb_expr == expr) {
        return true;
    }
    if let types::Expression::Variable(path_expr) = expr {
        if let Some(PathSegment::AttrName(s)) = path_expr.path_segments.last() {
            if path_expr.path_segments.len() == 1 && resolved_group_by.iter().any(|(name, _)| name == s) {
                return true;
            }
            if resolved_group_by.iter().any(|(name, gb_expr)| {
                name == s && matches!(gb_expr, types::Expression::Variable(gb_path) if gb_path == path_expr)
            }) {
                return true;
            }
        }
    }
    false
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

                        // RIGHT JOIN: swap left/right and run as LEFT JOIN
                        if logical_join_type == types::LogicalJoinType::Right {
                            let swapped_keys: Vec<(PathExpr, PathExpr)> =
                                equi_keys.into_iter().map(|(l, r)| (r, l)).collect();
                            return Ok(types::Node::HashJoin {
                                left: Box::new(right_node),
                                right: Box::new(left_node),
                                equi_keys: swapped_keys,
                                residual: residual_formula,
                                join_type: types::LogicalJoinType::Left,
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
    parse_query_top_with_ctes(q, data_sources, registry, &empty_ctes)
}

fn parse_query_top_with_ctes(
    q: ast::Query,
    data_sources: common::DataSourceRegistry,
    registry: Arc<FunctionRegistry>,
    outer_ctes: &HashMap<String, types::Node>,
) -> ParseResult<types::Node> {
    match q {
        ast::Query::With { ctes, body } => {
            let mut scoped_ctes = outer_ctes.clone();
            let mut local_names = HashSet::new();
            for cte in ctes {
                if !local_names.insert(cte.name.clone()) {
                    return Err(ParseError::InvalidArguments(format!(
                        "duplicate CTE name '{}'",
                        cte.name
                    )));
                }
                let cte_node =
                    parse_query_top_with_ctes(*cte.query, data_sources.clone(), registry.clone(), &scoped_ctes)?;
                scoped_ctes.insert(cte.name, cte_node);
            }
            parse_query_top_with_ctes(*body, data_sources, registry, &scoped_ctes)
        }
        ast::Query::Select(stmt) => parse_query_with_ctes(*stmt, data_sources, registry, outer_ctes),
        ast::Query::SetOp { op, all, left, right } => {
            let left_node = parse_query_top_with_ctes(*left, data_sources.clone(), registry.clone(), outer_ctes)?;
            let right_node = parse_query_top_with_ctes(*right, data_sources, registry, outer_ctes)?;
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
    }
}

#[cfg(test)]
pub(crate) fn parse_query(
    query: ast::SelectStatement,
    data_sources: common::DataSourceRegistry,
    registry: Arc<FunctionRegistry>,
) -> ParseResult<types::Node> {
    let empty_ctes = HashMap::new();
    parse_query_with_ctes(query, data_sources, registry, &empty_ctes)
}

fn parse_query_with_ctes(
    mut query: ast::SelectStatement,
    data_sources: common::DataSourceRegistry,
    registry: Arc<FunctionRegistry>,
    ctes: &HashMap<String, types::Node>,
) -> ParseResult<types::Node> {
    let having_rewrite = super::having::rewrite(&mut query)?;
    let mut aggregate_inputs = super::aggregate_input::InputSlots::new(&query);
    let from_clause = &query.from_clause;

    check_env(&data_sources, ctes, from_clause)?;

    let uses_cte_source = from_clause.collect_table_references().iter().any(|table_ref| {
        matches!(
            table_ref.path_expr.path_segments.first(),
            Some(PathSegment::AttrName(name)) if ctes.contains_key(name)
        )
    });

    // Extract file_format from the primary (leftmost) table
    let primary_table_name = {
        fn leftmost_name(fc: &FromClause) -> ParseResult<String> {
            match fc {
                FromClause::Tables(refs) => extract_base_name(&refs[0]),
                FromClause::Join { left, .. } => leftmost_name(left),
            }
        }
        leftmost_name(from_clause)?
    };
    let file_format = if ctes.contains_key(&primary_table_name) {
        "jsonl".to_string()
    } else {
        let primary_ds = data_sources.get(&primary_table_name).unwrap();
        match primary_ds {
            common::DataSource::File(_, fmt, _) => fmt.clone(),
            common::DataSource::Files(_, fmt, _) => fmt.clone(),
            common::DataSource::Stdin(fmt, _) => fmt.clone(),
        }
    };

    let mut query_aliases: std::collections::HashSet<_> = having_rewrite.referenced.into_iter().collect();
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

    let parsing_context = common::ParsingContext {
        data_sources: data_sources.clone(),
        registry: registry.clone(),
        query_aliases,
    };
    let plan_ctx = PlanCtx {
        parsing: &parsing_context,
        ctes,
        uses_cte_source,
    };

    let mut root = build_from_node(&plan_ctx, from_clause, false)?;
    let mut named_aggregates = Vec::new();
    let mut named_list: Vec<types::Named> = Vec::new();
    let mut non_aggregates: Vec<types::Named> = Vec::new();
    let mut resolved_group_by: Vec<(String, types::Expression)> = Vec::new();

    if let Some(group_by) = &query.group_by_exprs_opt {
        // Collect aliased non-aggregate SELECT expressions so `GROUP BY <select_alias>`
        // evaluates the aliased expression rather than looking up a nonexistent raw column,
        // and `SELECT <expr> AS a ... GROUP BY <expr>` keeps the SELECT alias as output name.
        let mut select_alias_to_expr: HashMap<String, types::Expression> = HashMap::new();
        let mut select_expr_to_alias: Vec<(types::Expression, String)> = Vec::new();
        if let ast::SelectClause::SelectExpressions(select_exprs) = &query.select_clause {
            for select_expr in select_exprs {
                let is_agg = match parse_aggregate_ctx(&plan_ctx, select_expr) {
                    Ok(_) => true,
                    Err(ParseError::NotAggregateFunction | ParseError::TypeMismatch) => false,
                    Err(error) => return Err(error),
                };
                if !is_agg {
                    if let types::Named::Expression(expr, Some(alias)) = *parse_expression_ctx(&plan_ctx, select_expr)?
                    {
                        select_alias_to_expr
                            .entry(alias.clone())
                            .or_insert_with(|| expr.clone());
                        select_expr_to_alias.push((expr, alias));
                    }
                }
            }
        }

        for (position, r) in group_by.exprs.iter().enumerate() {
            let mut expr = *parse_value_expression_ctx(&plan_ctx, &r.column_expr)?;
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
            resolved_group_by.push((key_name, expr));
            non_aggregates.push(named.clone());
            named_list.push(named);
        }
    }

    // Apply WHERE filter before SELECT projection (SQL evaluation order:
    // FROM → WHERE → SELECT). The filter needs access to all raw columns,
    // not just the projected ones.
    //
    // Optimization: if the root is a CrossJoin and the WHERE contains
    // equi-predicates, rewrite to a HashJoin instead of a Filter over CrossJoin.
    let mut where_consumed = false;
    if let Some(ref where_expr) = query.where_expr_opt {
        if let types::Node::CrossJoin(_, _) = &root {
            let table_refs = from_clause.collect_table_references();
            if table_refs.len() == 2 {
                let mut left_alias: HashSet<String> = HashSet::new();
                left_alias.insert(get_alias_for_ref(table_refs[0]));
                let right_alias = get_alias_for_ref(table_refs[1]);

                let (equi_keys, residual) =
                    extract_equi_predicates_from_ast(&where_expr.expr, &left_alias, &right_alias);

                if !equi_keys.is_empty() {
                    let residual_formula = residual.map(|r| parse_logic_ctx(&plan_ctx, &r)).transpose()?;

                    // Destructure CrossJoin to get owned left/right
                    if let types::Node::CrossJoin(cross_left, cross_right) = root {
                        root = types::Node::HashJoin {
                            left: cross_left,
                            right: cross_right,
                            equi_keys,
                            residual: residual_formula,
                            join_type: types::LogicalJoinType::Inner,
                        };
                        where_consumed = true;
                    }
                }
            }
        }
    }

    if !where_consumed {
        if let Some(where_expr) = query.where_expr_opt {
            let filter_formula = parse_logic_ctx(&plan_ctx, &where_expr.expr)?;
            root = types::Node::Filter(filter_formula, Box::new(root));
        }
    }

    match query.select_clause {
        ast::SelectClause::SelectExpressions(select_exprs) => {
            if !select_exprs.is_empty() {
                for (offset, select_expr) in select_exprs.iter().enumerate() {
                    let aggregate = match parse_aggregate_ctx(&plan_ctx, select_expr) {
                        Ok(aggregate) => Some(aggregate),
                        Err(ParseError::NotAggregateFunction | ParseError::TypeMismatch) => None,
                        Err(error) => return Err(error),
                    };
                    if let Some(mut named_aggregate) = aggregate {
                        if let Some(projection) =
                            aggregate_inputs.bind_projection(&mut named_aggregate.aggregate, &named_list)
                        {
                            named_list.push(projection);
                            named_aggregates.push(named_aggregate);
                            continue;
                        }
                        match &named_aggregate.aggregate {
                            types::Aggregate::GroupAs(_) => {
                                unreachable!();
                            }
                            types::Aggregate::Avg(named) => {
                                if let types::Named::Star = named {
                                    return Err(ParseError::InvalidArguments("avg".to_string()));
                                }

                                named_aggregates.push(named_aggregate.clone());
                                named_list.push(named.clone());
                            }
                            types::Aggregate::Count(named) => {
                                named_aggregates.push(named_aggregate.clone());
                                // COUNT(*) depends on row cardinality, not on
                                // every input column as SELECT * does.
                                if !matches!(named, types::Named::Star) {
                                    named_list.push(named.clone());
                                }
                            }
                            types::Aggregate::First(named) => {
                                if let types::Named::Star = named {
                                    return Err(ParseError::InvalidArguments("first".to_string()));
                                }
                                named_aggregates.push(named_aggregate.clone());
                                named_list.push(named.clone());
                            }
                            types::Aggregate::Last(named) => {
                                if let types::Named::Star = named {
                                    return Err(ParseError::InvalidArguments("last".to_string()));
                                }
                                named_aggregates.push(named_aggregate.clone());
                                named_list.push(named.clone());
                            }
                            types::Aggregate::Sum(named) => {
                                let nnn = named.clone();
                                match &named {
                                    types::Named::Star => {
                                        return Err(ParseError::InvalidArguments("sum".to_string()));
                                    }
                                    types::Named::Expression(expr, opt_name) => match expr {
                                        types::Expression::Variable(path_expr) => {
                                            let l = path_expr.path_segments.last().unwrap();
                                            match l {
                                                PathSegment::AttrName(_s) => {
                                                    let p = PathExpr::new(vec![l.clone()]);
                                                    let n = types::Named::Expression(
                                                        types::Expression::Variable(p),
                                                        opt_name.clone(),
                                                    );
                                                    named_aggregate.aggregate = types::Aggregate::Sum(n);
                                                    named_aggregates.push(named_aggregate);
                                                    named_list.push(nnn);
                                                }
                                                PathSegment::ArrayIndex(_, _)
                                                | PathSegment::Wildcard
                                                | PathSegment::WildcardAttr => {
                                                    let s = format! {"_{}", offset};
                                                    let p = PathExpr::new(vec![PathSegment::AttrName(s)]);
                                                    let n = types::Named::Expression(
                                                        types::Expression::Variable(p),
                                                        opt_name.clone(),
                                                    );
                                                    named_aggregate.aggregate = types::Aggregate::Sum(n);
                                                    named_aggregates.push(named_aggregate);
                                                    named_list.push(nnn);
                                                }
                                            }
                                        }
                                        _ => {
                                            named_aggregates.push(named_aggregate.clone());
                                            named_list.push(named.clone());
                                        }
                                    },
                                }
                            }
                            types::Aggregate::Max(named) => {
                                if let types::Named::Star = named {
                                    return Err(ParseError::InvalidArguments("max".to_string()));
                                }
                                named_aggregates.push(named_aggregate.clone());
                                named_list.push(named.clone());
                            }
                            types::Aggregate::Min(named) => {
                                if let types::Named::Star = named {
                                    return Err(ParseError::InvalidArguments("min".to_string()));
                                }
                                named_aggregates.push(named_aggregate.clone());
                                named_list.push(named.clone());
                            }
                            types::Aggregate::ApproxCountDistinct(named) => {
                                if let types::Named::Star = named {
                                    return Err(ParseError::InvalidArguments("approx_count_distinct".to_string()));
                                }
                                named_aggregates.push(named_aggregate.clone());
                                named_list.push(named.clone());
                            }
                            types::Aggregate::CountDistinct(named)
                            | types::Aggregate::SumDistinct(named)
                            | types::Aggregate::AvgDistinct(named) => {
                                if let types::Named::Star = named {
                                    return Err(ParseError::InvalidArguments("distinct aggregate".to_string()));
                                }
                                named_aggregates.push(named_aggregate.clone());
                                named_list.push(named.clone());
                            }
                            types::Aggregate::PercentileDisc(_, column_name, _) => {
                                named_aggregates.push(named_aggregate.clone());
                                named_list.push(types::Named::Expression(
                                    types::Expression::Variable(column_name.clone()),
                                    Some(column_name.unwrap_last()),
                                ))
                            }
                            types::Aggregate::ApproxPercentile(_, column_name, _) => {
                                named_aggregates.push(named_aggregate.clone());
                                named_list.push(types::Named::Expression(
                                    types::Expression::Variable(column_name.clone()),
                                    Some(column_name.unwrap_last()),
                                ))
                            }
                        }
                    } else {
                        let named = *parse_expression_ctx(&plan_ctx, select_expr)?;

                        if let Some(group_by) = &query.group_by_exprs_opt {
                            if let Some(group_as_clause) = &group_by.group_as_clause {
                                if check_contains_group_as_var(std::slice::from_ref(&named), group_as_clause) {
                                    named_list.push(named.clone());
                                    named_aggregates.push(types::NamedAggregate::new(
                                        types::Aggregate::GroupAs(named),
                                        Some(group_as_clause.clone()),
                                    ));
                                    continue;
                                }
                            }
                            if !check_group_by_vars(&named, &resolved_group_by) {
                                return Err(ParseError::GroupByFieldsMismatch);
                            }
                        } else {
                            non_aggregates.push(named.clone());
                            named_list.push(named.clone());
                        }
                    }
                }

                root = types::Node::Map(named_list.clone(), Box::new(root));
            }
        }
        ast::SelectClause::ValueConstructor(vc) => match vc {
            ast::ValueConstructor::Expression(expr) => {
                let e = parse_value_expression_ctx(&plan_ctx, &expr)?;
                let name = match &*e {
                    types::Expression::Variable(path_expr) => match path_expr.path_segments.last().unwrap() {
                        ast::PathSegment::AttrName(s) => Some(s.clone()),
                        _ => Some("_value".to_string()),
                    },
                    _ => Some("_value".to_string()),
                };
                named_list.push(types::Named::Expression(*e, name));
                root = types::Node::Map(named_list.clone(), Box::new(root));
            }
            ast::ValueConstructor::TupleConstructor(tc) => {
                for (key, val_expr) in tc.key_values.iter() {
                    let e = parse_value_expression_ctx(&plan_ctx, val_expr)?;
                    named_list.push(types::Named::Expression(*e, Some(key.clone())));
                }
                root = types::Node::Map(named_list.clone(), Box::new(root));
            }
            ast::ValueConstructor::ArrayConstructor(ac) => {
                for (idx, val_expr) in ac.values.iter().enumerate() {
                    let e = parse_value_expression_ctx(&plan_ctx, val_expr)?;
                    let name = match &*e {
                        types::Expression::Variable(path_expr) => match path_expr.path_segments.last().unwrap() {
                            ast::PathSegment::AttrName(s) => Some(s.clone()),
                            _ => Some(format!("_{}", idx)),
                        },
                        _ => Some(format!("_{}", idx)),
                    };
                    named_list.push(types::Named::Expression(*e, name));
                }
                root = types::Node::Map(named_list.clone(), Box::new(root));
            }
        },
    }

    if !named_aggregates.is_empty() || query.group_by_exprs_opt.is_some() {
        if let Some(group_by) = query.group_by_exprs_opt {
            if named_aggregates.is_empty() {
                if let Some(group_as_clause) = &group_by.group_as_clause {
                    if !check_contains_group_as_var(&named_list, group_as_clause) {
                        return Err(ParseError::GroupByWithoutAggregateFunction);
                    }
                }
            }
            let fields: Vec<PathExpr> = resolved_group_by
                .iter()
                .map(|(name, _)| PathExpr::new(vec![PathSegment::AttrName(name.clone())]))
                .collect();

            // SELECT * with GROUP BY is not supported for jsonl or multi-table queries
            if non_aggregates.iter().any(|n| matches!(n, types::Named::Star))
                && (data_sources.len() > 1 || execution::datasource::is_dynamic_format(&file_format))
            {
                return Err(ParseError::StarGroupByUnsupported);
            }

            if !is_match_group_by_fields(&fields, &non_aggregates, &file_format) {
                return Err(ParseError::GroupByFieldsMismatch);
            }

            root = types::Node::GroupBy(fields, named_aggregates, Box::new(root));
        } else {
            let fields = Vec::new();
            root = types::Node::GroupBy(fields, named_aggregates, Box::new(root));
        }

        let visible_output =
            (!having_rewrite.hidden.is_empty()).then(|| super::having::visible_output(&root, &having_rewrite.hidden));
        if let Some(having_expr) = query.having_expr_opt {
            let filter_formula = parse_logic_ctx(&plan_ctx, &having_expr.expr)?;
            root = types::Node::Filter(filter_formula, Box::new(root));
        }
        if let Some(visible_output) = visible_output {
            root = types::Node::Map(visible_output, Box::new(root));
        }
    } else if query.having_expr_opt.is_some() {
        return Err(ParseError::HavingClauseWithoutGroupBy);
    }

    if query.distinct {
        root = types::Node::Distinct(Box::new(root));
    }

    if let Some(order_by_expr) = query.order_by_expr_opt {
        let mut column_names = Vec::new();
        let mut orderings = Vec::new();
        for ordering_term in order_by_expr.ordering_terms {
            column_names.push(ordering_term.column_name.clone());
            let ordering = parse_ordering(ordering_term.ordering)?;
            orderings.push(ordering);
        }

        root = types::Node::OrderBy(column_names, orderings, Box::new(root));
    }

    if let Some(offset_expr) = query.offset_expr_opt {
        if offset_expr.row_count > 0 {
            root = types::Node::Offset(offset_expr.row_count, Box::new(root));
        }
    }

    if let Some(limit_expr) = query.limit_expr_opt {
        root = types::Node::Limit(limit_expr.row_count, Box::new(root));
    }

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
            types::Named::Star => {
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
mod test {
    use super::*;
    use crate::syntax::ast::{FromClause, PathSegment, SelectClause};
    use std::sync::Arc;

    #[test]
    fn test_parse_logic_expression() {
        let before = ast::Expression::BinaryOperator(
            ast::BinaryOperator::And,
            Box::new(ast::Expression::Value(ast::Value::Boolean(true))),
            Box::new(ast::Expression::Value(ast::Value::Boolean(false))),
        );

        let parsing_context = ParsingContext {
            data_sources: vec![(
                "a".to_string(),
                common::DataSource::Stdin("jsonl".to_string(), "a".to_string()),
            )]
            .into_iter()
            .collect(),
            registry: Arc::new(crate::functions::register_all().unwrap()),
            query_aliases: Default::default(),
        };
        let expected = Box::new(types::Expression::Logic(Box::new(types::Formula::InfixOperator(
            types::LogicInfixOp::And,
            Box::new(types::Formula::Constant(true)),
            Box::new(types::Formula::Constant(false)),
        ))));

        let ans = parse_logic_expression(&parsing_context, &before).unwrap();
        assert_eq!(expected, ans);

        let before = ast::Expression::UnaryOperator(
            ast::UnaryOperator::Not,
            Box::new(ast::Expression::Value(ast::Value::Boolean(false))),
        );

        let expected = Box::new(types::Expression::Logic(Box::new(types::Formula::PrefixOperator(
            types::LogicPrefixOp::Not,
            Box::new(types::Formula::Constant(false)),
        ))));

        let parsing_context = ParsingContext {
            data_sources: vec![(
                "a".to_string(),
                common::DataSource::Stdin("jsonl".to_string(), "a".to_string()),
            )]
            .into_iter()
            .collect(),
            registry: Arc::new(crate::functions::register_all().unwrap()),
            query_aliases: Default::default(),
        };
        let ans = parse_logic_expression(&parsing_context, &before).unwrap();
        assert_eq!(expected, ans);
    }

    #[test]
    fn test_parse_value_expression() {
        let before = ast::Expression::BinaryOperator(
            ast::BinaryOperator::Plus,
            Box::new(ast::Expression::BinaryOperator(
                ast::BinaryOperator::Plus,
                Box::new(ast::Expression::Value(ast::Value::Integral(1))),
                Box::new(ast::Expression::Value(ast::Value::Integral(2))),
            )),
            Box::new(ast::Expression::Value(ast::Value::Integral(3))),
        );

        let expected = Box::new(types::Expression::Function(
            "Plus".to_string(),
            vec![
                types::Named::Expression(
                    types::Expression::Function(
                        "Plus".to_string(),
                        vec![
                            types::Named::Expression(types::Expression::Constant(common::Value::Int(1)), None),
                            types::Named::Expression(types::Expression::Constant(common::Value::Int(2)), None),
                        ],
                    ),
                    None,
                ),
                types::Named::Expression(types::Expression::Constant(common::Value::Int(3)), None),
            ],
        ));

        let parsing_context = ParsingContext {
            data_sources: vec![(
                "a".to_string(),
                common::DataSource::Stdin("jsonl".to_string(), "a".to_string()),
            )]
            .into_iter()
            .collect(),
            registry: Arc::new(crate::functions::register_all().unwrap()),
            query_aliases: Default::default(),
        };
        let ans = parse_value_expression(&parsing_context, &before).unwrap();
        assert_eq!(expected, ans);
    }

    #[test]
    fn test_parse_aggregate() {
        let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);

        let before = ast::SelectExpression::Expression(
            Box::new(ast::Expression::FuncCall(
                "avg".to_string(),
                vec![ast::SelectExpression::Expression(
                    Box::new(ast::Expression::Column(path_expr_a.clone())),
                    None,
                )],
                None,
            )),
            None,
        );

        let named = types::Named::Expression(types::Expression::Variable(path_expr_a.clone()), Some("a".to_string()));
        let expected = types::NamedAggregate::new(types::Aggregate::Avg(named), None);

        let parsing_context = ParsingContext {
            data_sources: vec![(
                "a".to_string(),
                common::DataSource::Stdin("jsonl".to_string(), "a".to_string()),
            )]
            .into_iter()
            .collect(),
            registry: Arc::new(crate::functions::register_all().unwrap()),
            query_aliases: Default::default(),
        };
        let ans = parse_aggregate(&parsing_context, &before).unwrap();
        assert_eq!(expected, ans);
    }

    #[test]
    fn test_parse_condition() {
        let path_expr = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
        let before = ast::Expression::BinaryOperator(
            ast::BinaryOperator::Equal,
            Box::new(ast::Expression::Column(path_expr.clone())),
            Box::new(ast::Expression::Value(ast::Value::Integral(1))),
        );

        let expected = Box::new(types::Formula::Predicate(
            types::Relation::Equal,
            Box::new(types::Expression::Variable(path_expr.clone())),
            Box::new(types::Expression::Constant(common::Value::Int(1))),
        ));

        let parsing_context = ParsingContext {
            data_sources: vec![(
                "a".to_string(),
                common::DataSource::Stdin("jsonl".to_string(), "a".to_string()),
            )]
            .into_iter()
            .collect(),
            registry: Arc::new(crate::functions::register_all().unwrap()),
            query_aliases: Default::default(),
        };
        let ans = parse_condition(&parsing_context, &before).unwrap();
        assert_eq!(expected, ans);
    }

    #[test]
    fn test_parse_query_with_simple_select_where_with_bindings() {
        let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
        let path_expr_b = PathExpr::new(vec![PathSegment::AttrName("b".to_string())]);

        let select_exprs = vec![
            ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_a.clone())), None),
            ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_b.clone())), None),
        ];

        let where_expr = ast::WhereExpression::new(ast::Expression::BinaryOperator(
            ast::BinaryOperator::Equal,
            Box::new(ast::Expression::Column(path_expr_a.clone())),
            Box::new(ast::Expression::Value(ast::Value::Integral(1))),
        ));

        let path_expr = PathExpr::new(vec![
            PathSegment::AttrName("it".to_string()),
            PathSegment::AttrName("a".to_string()),
        ]);

        let table_reference = ast::TableReference::new(path_expr, Some("e".to_string()), None);
        let before = ast::SelectStatement::new(
            false,
            SelectClause::SelectExpressions(select_exprs),
            FromClause::Tables(vec![table_reference]),
            Some(where_expr),
            None,
            None,
            None,
            None,
        );

        let filtered_formula = Box::new(types::Formula::Predicate(
            types::Relation::Equal,
            Box::new(types::Expression::Variable(path_expr_a.clone())),
            Box::new(types::Expression::Constant(common::Value::Int(1))),
        ));

        let path_expr = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);

        let bindings = vec![common::Binding {
            path_expr,
            name: "e".to_string(),
            idx_name: None,
            preserve_source: false,
        }];

        let expected = types::Node::Map(
            vec![
                types::Named::Expression(types::Expression::Variable(path_expr_a.clone()), Some("a".to_string())),
                types::Named::Expression(types::Expression::Variable(path_expr_b.clone()), Some("b".to_string())),
            ],
            Box::new(types::Node::Filter(
                filtered_formula,
                Box::new(types::Node::DataSource(
                    common::DataSource::Stdin("jsonl".to_string(), "it".to_string()),
                    bindings,
                )),
            )),
        );

        let registry = Arc::new(crate::functions::register_all().unwrap());
        let data_sources: common::DataSourceRegistry = vec![(
            "it".to_string(),
            common::DataSource::Stdin("jsonl".to_string(), "it".to_string()),
        )]
        .into_iter()
        .collect();
        let ans = parse_query(before, data_sources, registry).unwrap();
        assert_eq!(expected, ans);
    }

    #[test]
    fn test_parse_query_with_simple_select_where_no_from_clause_bindings() {
        let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
        let path_expr_b = PathExpr::new(vec![PathSegment::AttrName("b".to_string())]);

        let select_exprs = vec![
            ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_a.clone())), None),
            ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_b.clone())), None),
        ];

        let where_expr = ast::WhereExpression::new(ast::Expression::BinaryOperator(
            ast::BinaryOperator::Equal,
            Box::new(ast::Expression::Column(path_expr_a.clone())),
            Box::new(ast::Expression::Value(ast::Value::Integral(1))),
        ));

        let path_expr = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
        let table_reference = ast::TableReference::new(path_expr, None, None);
        let before = ast::SelectStatement::new(
            false,
            SelectClause::SelectExpressions(select_exprs),
            FromClause::Tables(vec![table_reference]),
            Some(where_expr),
            None,
            None,
            None,
            None,
        );
        let filtered_formula = Box::new(types::Formula::Predicate(
            types::Relation::Equal,
            Box::new(types::Expression::Variable(path_expr_a.clone())),
            Box::new(types::Expression::Constant(common::Value::Int(1))),
        ));

        let expected = types::Node::Map(
            vec![
                types::Named::Expression(types::Expression::Variable(path_expr_a.clone()), Some("a".to_string())),
                types::Named::Expression(types::Expression::Variable(path_expr_b.clone()), Some("b".to_string())),
            ],
            Box::new(types::Node::Filter(
                filtered_formula,
                Box::new(types::Node::DataSource(
                    common::DataSource::Stdin("jsonl".to_string(), "it".to_string()),
                    vec![],
                )),
            )),
        );

        let registry = Arc::new(crate::functions::register_all().unwrap());
        let data_sources: common::DataSourceRegistry = vec![(
            "it".to_string(),
            common::DataSource::Stdin("jsonl".to_string(), "it".to_string()),
        )]
        .into_iter()
        .collect();
        let ans = parse_query(before, data_sources, registry).unwrap();
        assert_eq!(expected, ans);
    }

    #[test]
    fn test_parse_query_with_group_by() {
        let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
        let path_expr_b = PathExpr::new(vec![PathSegment::AttrName("b".to_string())]);
        let select_exprs = vec![
            ast::SelectExpression::Expression(
                Box::new(ast::Expression::FuncCall(
                    "avg".to_string(),
                    vec![ast::SelectExpression::Expression(
                        Box::new(ast::Expression::Column(path_expr_a.clone())),
                        None,
                    )],
                    None,
                )),
                None,
            ),
            ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_b.clone())), None),
        ];

        let where_expr = ast::WhereExpression::new(ast::Expression::BinaryOperator(
            ast::BinaryOperator::Equal,
            Box::new(ast::Expression::Column(path_expr_a.clone())),
            Box::new(ast::Expression::Value(ast::Value::Integral(1))),
        ));
        let group_by_ref = ast::GroupByReference::new(ast::Expression::Column(path_expr_b.clone()), None);
        let group_by_expr = ast::GroupByExpression::new(vec![group_by_ref], None);
        let path_expr = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
        let table_reference = ast::TableReference::new(path_expr, None, None);
        let before = ast::SelectStatement::new(
            false,
            SelectClause::SelectExpressions(select_exprs),
            FromClause::Tables(vec![table_reference]),
            Some(where_expr),
            Some(group_by_expr),
            None,
            None,
            None,
        );
        let filtered_formula = Box::new(types::Formula::Predicate(
            types::Relation::Equal,
            Box::new(types::Expression::Variable(path_expr_a.clone())),
            Box::new(types::Expression::Constant(common::Value::Int(1))),
        ));

        let path_expr = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
        let _binding = common::Binding {
            path_expr,
            name: "e".to_string(),
            idx_name: None,
            preserve_source: false,
        };

        let filter = types::Node::Map(
            vec![
                types::Named::Expression(types::Expression::Variable(path_expr_b.clone()), Some("b".to_string())),
                types::Named::Expression(types::Expression::Variable(path_expr_a.clone()), Some("a".to_string())),
            ],
            Box::new(types::Node::Filter(
                filtered_formula,
                Box::new(types::Node::DataSource(
                    common::DataSource::Stdin("jsonl".to_string(), "it".to_string()),
                    vec![],
                )),
            )),
        );

        let named_aggregates = vec![types::NamedAggregate::new(
            types::Aggregate::Avg(types::Named::Expression(
                types::Expression::Variable(path_expr_a),
                Some("a".to_string()),
            )),
            None,
        )];

        let fields = vec![path_expr_b.clone()];
        let expected = types::Node::GroupBy(fields, named_aggregates, Box::new(filter));

        let registry = Arc::new(crate::functions::register_all().unwrap());
        let data_sources: common::DataSourceRegistry = vec![(
            "it".to_string(),
            common::DataSource::Stdin("jsonl".to_string(), "it".to_string()),
        )]
        .into_iter()
        .collect();
        let ans = parse_query(before, data_sources, registry).unwrap();
        assert_eq!(expected, ans);
    }

    #[test]
    fn test_parse_query_group_by_without_aggregate() {
        let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
        let path_expr_b = PathExpr::new(vec![PathSegment::AttrName("b".to_string())]);

        let select_exprs = vec![
            ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_a.clone())), None),
            ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_b.clone())), None),
        ];

        let where_expr = ast::WhereExpression::new(ast::Expression::BinaryOperator(
            ast::BinaryOperator::Equal,
            Box::new(ast::Expression::Column(path_expr_a.clone())),
            Box::new(ast::Expression::Value(ast::Value::Integral(1))),
        ));

        let group_by_ref = ast::GroupByReference::new(ast::Expression::Column(path_expr_b.clone()), None);
        let group_by_expr = ast::GroupByExpression::new(vec![group_by_ref], None);
        let path_expr = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
        let table_reference = ast::TableReference::new(path_expr, None, None);
        let before = ast::SelectStatement::new(
            false,
            SelectClause::SelectExpressions(select_exprs),
            FromClause::Tables(vec![table_reference]),
            Some(where_expr),
            Some(group_by_expr),
            None,
            None,
            None,
        );
        let data_sources: common::DataSourceRegistry = vec![(
            "it".to_string(),
            common::DataSource::Stdin("jsonl".to_string(), "it".to_string()),
        )]
        .into_iter()
        .collect();
        let registry = Arc::new(crate::functions::register_all().unwrap());
        let ans = parse_query(before, data_sources, registry);
        let expected = Err(ParseError::GroupByFieldsMismatch);
        assert_eq!(expected, ans);
    }

    #[test]
    fn test_parse_query_group_by_mismatch_fields() {
        let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
        let path_expr_b = PathExpr::new(vec![PathSegment::AttrName("b".to_string())]);
        let path_expr_c = PathExpr::new(vec![PathSegment::AttrName("c".to_string())]);

        let select_exprs = vec![
            ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_a.clone())), None),
            ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_b.clone())), None),
            ast::SelectExpression::Expression(
                Box::new(ast::Expression::FuncCall(
                    "count".to_string(),
                    vec![ast::SelectExpression::Expression(
                        Box::new(ast::Expression::Column(path_expr_c.clone())),
                        None,
                    )],
                    None,
                )),
                None,
            ),
        ];

        let group_by_ref = ast::GroupByReference::new(ast::Expression::Column(path_expr_b.clone()), None);
        let group_by_expr = ast::GroupByExpression::new(vec![group_by_ref], None);
        let path_expr = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
        let table_reference = ast::TableReference::new(path_expr, None, None);
        let before = ast::SelectStatement::new(
            false,
            SelectClause::SelectExpressions(select_exprs),
            FromClause::Tables(vec![table_reference]),
            None,
            Some(group_by_expr),
            None,
            None,
            None,
        );
        let data_sources: common::DataSourceRegistry = vec![(
            "it".to_string(),
            common::DataSource::Stdin("jsonl".to_string(), "it".to_string()),
        )]
        .into_iter()
        .collect();
        let registry = Arc::new(crate::functions::register_all().unwrap());
        let ans = parse_query(before, data_sources, registry);
        let expected = Err(ParseError::GroupByFieldsMismatch);
        assert_eq!(expected, ans);
    }

    #[test]
    fn test_parse_logic_func_call_in_boolean_context() {
        // WHERE upper(a) — a FuncCall used directly as the WHERE predicate
        let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
        let func_call = ast::Expression::FuncCall(
            "upper".to_string(),
            vec![ast::SelectExpression::Expression(
                Box::new(ast::Expression::Column(path_expr_a.clone())),
                None,
            )],
            None,
        );

        let parsing_context = ParsingContext {
            data_sources: vec![(
                "it".to_string(),
                common::DataSource::Stdin("jsonl".to_string(), "it".to_string()),
            )]
            .into_iter()
            .collect(),
            registry: Arc::new(crate::functions::register_all().unwrap()),
            query_aliases: Default::default(),
        };
        let result = parse_logic(&parsing_context, &func_call);
        assert!(result.is_ok());

        let formula = result.unwrap();
        match *formula {
            types::Formula::ExpressionPredicate(ref expr) => match &**expr {
                types::Expression::Function(name, _) => {
                    assert_eq!(name, "upper");
                }
                _ => panic!("Expected Function expression"),
            },
            _ => panic!("Expected ExpressionPredicate formula"),
        }
    }

    #[test]
    fn test_parse_logic_column_in_boolean_context() {
        // WHERE active — a column reference used directly as boolean
        let path_expr = PathExpr::new(vec![PathSegment::AttrName("active".to_string())]);
        let column_expr = ast::Expression::Column(path_expr.clone());

        let parsing_context = ParsingContext {
            data_sources: vec![(
                "it".to_string(),
                common::DataSource::Stdin("jsonl".to_string(), "it".to_string()),
            )]
            .into_iter()
            .collect(),
            registry: Arc::new(crate::functions::register_all().unwrap()),
            query_aliases: Default::default(),
        };
        let result = parse_logic(&parsing_context, &column_expr);
        assert!(result.is_ok());

        let formula = result.unwrap();
        match *formula {
            types::Formula::ExpressionPredicate(ref expr) => match &**expr {
                types::Expression::Variable(p) => {
                    assert_eq!(p, &path_expr);
                }
                _ => panic!("Expected Variable expression"),
            },
            _ => panic!("Expected ExpressionPredicate formula"),
        }
    }

    #[test]
    fn test_parse_logic_case_when_in_boolean_context() {
        // WHERE CASE WHEN a = 1 THEN true ELSE false END
        let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
        let case_when = ast::Expression::CaseWhenExpression(ast::CaseWhenExpression {
            branches: vec![(
                ast::Expression::BinaryOperator(
                    ast::BinaryOperator::Equal,
                    Box::new(ast::Expression::Column(path_expr_a.clone())),
                    Box::new(ast::Expression::Value(ast::Value::Integral(1))),
                ),
                ast::Expression::Value(ast::Value::Boolean(true)),
            )],
            else_expr: Some(Box::new(ast::Expression::Value(ast::Value::Boolean(false)))),
        });

        let parsing_context = ParsingContext {
            data_sources: vec![(
                "it".to_string(),
                common::DataSource::Stdin("jsonl".to_string(), "it".to_string()),
            )]
            .into_iter()
            .collect(),
            registry: Arc::new(crate::functions::register_all().unwrap()),
            query_aliases: Default::default(),
        };
        let result = parse_logic(&parsing_context, &case_when);
        assert!(result.is_ok());

        let formula = result.unwrap();
        match *formula {
            types::Formula::ExpressionPredicate(ref expr) => {
                match &**expr {
                    types::Expression::Branch(_, _) => {
                        // Successfully parsed as Branch expression
                    }
                    _ => panic!("Expected Branch expression"),
                }
            }
            _ => panic!("Expected ExpressionPredicate formula"),
        }
    }

    #[test]
    fn test_parse_condition_non_binary_expression() {
        // parse_condition with a non-BinaryOperator expression should produce ExpressionPredicate
        let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
        let column_expr = ast::Expression::Column(path_expr_a.clone());

        let parsing_context = ParsingContext {
            data_sources: vec![(
                "it".to_string(),
                common::DataSource::Stdin("jsonl".to_string(), "it".to_string()),
            )]
            .into_iter()
            .collect(),
            registry: Arc::new(crate::functions::register_all().unwrap()),
            query_aliases: Default::default(),
        };
        let result = parse_condition(&parsing_context, &column_expr);
        assert!(result.is_ok());

        let formula = result.unwrap();
        match *formula {
            types::Formula::ExpressionPredicate(ref expr) => match &**expr {
                types::Expression::Variable(p) => {
                    assert_eq!(p, &path_expr_a);
                }
                _ => panic!("Expected Variable expression"),
            },
            _ => panic!("Expected ExpressionPredicate formula"),
        }
    }

    #[test]
    fn test_parse_query_select_value_expression() {
        // SELECT VALUE a FROM it WHERE a = 1
        let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);

        let where_expr = ast::WhereExpression::new(ast::Expression::BinaryOperator(
            ast::BinaryOperator::Equal,
            Box::new(ast::Expression::Column(path_expr_a.clone())),
            Box::new(ast::Expression::Value(ast::Value::Integral(1))),
        ));

        let path_expr = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
        let table_reference = ast::TableReference::new(path_expr, None, None);
        let before = ast::SelectStatement::new(
            false,
            SelectClause::ValueConstructor(ast::ValueConstructor::Expression(ast::Expression::Column(
                path_expr_a.clone(),
            ))),
            FromClause::Tables(vec![table_reference]),
            Some(where_expr),
            None,
            None,
            None,
            None,
        );

        let filtered_formula = Box::new(types::Formula::Predicate(
            types::Relation::Equal,
            Box::new(types::Expression::Variable(path_expr_a.clone())),
            Box::new(types::Expression::Constant(common::Value::Int(1))),
        ));

        // SELECT VALUE a should produce Map(Filter(DataSource))
        let expected = types::Node::Map(
            vec![types::Named::Expression(
                types::Expression::Variable(path_expr_a.clone()),
                Some("a".to_string()),
            )],
            Box::new(types::Node::Filter(
                filtered_formula,
                Box::new(types::Node::DataSource(
                    common::DataSource::Stdin("jsonl".to_string(), "it".to_string()),
                    vec![],
                )),
            )),
        );

        let registry = Arc::new(crate::functions::register_all().unwrap());
        let data_sources: common::DataSourceRegistry = vec![(
            "it".to_string(),
            common::DataSource::Stdin("jsonl".to_string(), "it".to_string()),
        )]
        .into_iter()
        .collect();
        let ans = parse_query(before, data_sources, registry).unwrap();
        assert_eq!(expected, ans);
    }

    #[test]
    fn test_parse_query_select_value_literal() {
        // SELECT VALUE 42 FROM it
        let path_expr = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
        let table_reference = ast::TableReference::new(path_expr, None, None);
        let before = ast::SelectStatement::new(
            false,
            SelectClause::ValueConstructor(ast::ValueConstructor::Expression(ast::Expression::Value(
                ast::Value::Integral(42),
            ))),
            FromClause::Tables(vec![table_reference]),
            None,
            None,
            None,
            None,
            None,
        );
        // Literal expression should get _value as the name
        let expected = types::Node::Map(
            vec![types::Named::Expression(
                types::Expression::Constant(common::Value::Int(42)),
                Some("_value".to_string()),
            )],
            Box::new(types::Node::DataSource(
                common::DataSource::Stdin("jsonl".to_string(), "it".to_string()),
                vec![],
            )),
        );

        let registry = Arc::new(crate::functions::register_all().unwrap());
        let data_sources: common::DataSourceRegistry = vec![(
            "it".to_string(),
            common::DataSource::Stdin("jsonl".to_string(), "it".to_string()),
        )]
        .into_iter()
        .collect();
        let ans = parse_query(before, data_sources, registry).unwrap();
        assert_eq!(expected, ans);
    }

    #[test]
    fn test_parse_query_cross_join_produces_cross_join_node() {
        let path_expr_ax = PathExpr::new(vec![
            PathSegment::AttrName("a".to_string()),
            PathSegment::AttrName("x".to_string()),
        ]);

        let select_exprs = vec![ast::SelectExpression::Expression(
            Box::new(ast::Expression::Column(path_expr_ax.clone())),
            None,
        )];

        let path_expr_it = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
        let table_ref_a = ast::TableReference::new(path_expr_it.clone(), Some("a".to_string()), None);
        let table_ref_b = ast::TableReference::new(path_expr_it.clone(), Some("b".to_string()), None);

        let stmt = ast::SelectStatement::new(
            false,
            SelectClause::SelectExpressions(select_exprs),
            FromClause::Tables(vec![table_ref_a, table_ref_b]),
            None,
            None,
            None,
            None,
            None,
        );
        let data_source = common::DataSource::File(
            std::path::PathBuf::from("/tmp/test.jsonl"),
            "jsonl".to_string(),
            "it".to_string(),
        );
        let data_sources: common::DataSourceRegistry =
            vec![("it".to_string(), data_source.clone())].into_iter().collect();
        let registry = Arc::new(crate::functions::register_all().unwrap());

        let result = parse_query(stmt, data_sources, registry);
        assert!(result.is_ok(), "Cross join query should parse: {:?}", result);

        let node = result.unwrap();
        // The root should be Map -> CrossJoin(DataSource, DataSource)
        match node {
            types::Node::Map(_, source) => match *source {
                types::Node::CrossJoin(left, right) => {
                    match *left {
                        types::Node::DataSource(ds, bindings) => {
                            assert_eq!(ds, data_source);
                            assert_eq!(bindings.len(), 1);
                            assert_eq!(bindings[0].name, "a");
                        }
                        other => panic!("Expected DataSource for left, got: {:?}", other),
                    }
                    match *right {
                        types::Node::DataSource(ds, bindings) => {
                            assert_eq!(ds, data_source);
                            assert_eq!(bindings.len(), 1);
                            assert_eq!(bindings[0].name, "b");
                        }
                        other => panic!("Expected DataSource for right, got: {:?}", other),
                    }
                }
                other => panic!("Expected CrossJoin node, got: {:?}", other),
            },
            other => panic!("Expected Map node at root, got: {:?}", other),
        }
    }

    #[test]
    fn test_parse_query_single_from_no_cross_join() {
        // A single table reference should NOT produce a CrossJoin node
        let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);

        let select_exprs = vec![ast::SelectExpression::Expression(
            Box::new(ast::Expression::Column(path_expr_a.clone())),
            None,
        )];

        let path_expr_it = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
        let table_ref = ast::TableReference::new(path_expr_it, None, None);

        let stmt = ast::SelectStatement::new(
            false,
            SelectClause::SelectExpressions(select_exprs),
            FromClause::Tables(vec![table_ref]),
            None,
            None,
            None,
            None,
            None,
        );
        let data_sources: common::DataSourceRegistry = vec![(
            "it".to_string(),
            common::DataSource::Stdin("jsonl".to_string(), "it".to_string()),
        )]
        .into_iter()
        .collect();
        let registry = Arc::new(crate::functions::register_all().unwrap());

        let result = parse_query(stmt, data_sources, registry);
        assert!(result.is_ok());

        let node = result.unwrap();
        match node {
            types::Node::Map(_, source) => match *source {
                types::Node::DataSource(_, _) => {
                    // Good - single table reference goes straight to DataSource
                }
                other => panic!("Expected DataSource node for single FROM, got: {:?}", other),
            },
            other => panic!("Expected Map node at root, got: {:?}", other),
        }
    }

    #[test]
    fn test_parse_query_left_join_with_equi_predicate_produces_hash_join() {
        let path_expr_ax = PathExpr::new(vec![
            PathSegment::AttrName("a".to_string()),
            PathSegment::AttrName("x".to_string()),
        ]);
        let path_expr_bx = PathExpr::new(vec![
            PathSegment::AttrName("b".to_string()),
            PathSegment::AttrName("x".to_string()),
        ]);

        let select_exprs = vec![
            ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_ax.clone())), None),
            ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_bx.clone())), None),
        ];

        let path_expr_it = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
        let table_ref_a = ast::TableReference::new(path_expr_it.clone(), Some("a".to_string()), None);
        let table_ref_b = ast::TableReference::new(path_expr_it.clone(), Some("b".to_string()), None);

        let on_condition = ast::Expression::BinaryOperator(
            ast::BinaryOperator::Equal,
            Box::new(ast::Expression::Column(path_expr_ax.clone())),
            Box::new(ast::Expression::Column(path_expr_bx.clone())),
        );

        let from_clause = FromClause::Join {
            left: Box::new(FromClause::Tables(vec![table_ref_a])),
            right: table_ref_b,
            join_type: ast::JoinType::Left,
            condition: Some(on_condition),
        };

        let stmt = ast::SelectStatement::new(
            false,
            SelectClause::SelectExpressions(select_exprs),
            from_clause,
            None,
            None,
            None,
            None,
            None,
        );
        let data_source = common::DataSource::File(
            std::path::PathBuf::from("/tmp/test.jsonl"),
            "jsonl".to_string(),
            "it".to_string(),
        );
        let data_sources: common::DataSourceRegistry =
            vec![("it".to_string(), data_source.clone())].into_iter().collect();
        let registry = Arc::new(crate::functions::register_all().unwrap());

        let result = parse_query(stmt, data_sources, registry);
        assert!(result.is_ok(), "Left join query should parse: {:?}", result);

        let node = result.unwrap();
        // The root should be Map -> HashJoin(DataSource, DataSource, equi_keys, Left)
        match node {
            types::Node::Map(_, source) => match *source {
                types::Node::HashJoin {
                    left,
                    right,
                    equi_keys,
                    residual,
                    join_type,
                } => {
                    assert_eq!(join_type, types::LogicalJoinType::Left);
                    assert_eq!(equi_keys.len(), 1);
                    assert_eq!(equi_keys[0].0, path_expr_ax);
                    assert_eq!(equi_keys[0].1, path_expr_bx);
                    assert!(residual.is_none());
                    match *left {
                        types::Node::DataSource(ds, bindings) => {
                            assert_eq!(ds, data_source);
                            assert_eq!(bindings.len(), 1);
                            assert_eq!(bindings[0].name, "a");
                        }
                        other => panic!("Expected DataSource for left, got: {:?}", other),
                    }
                    match *right {
                        types::Node::DataSource(ds, bindings) => {
                            assert_eq!(ds, data_source);
                            assert_eq!(bindings.len(), 1);
                            assert_eq!(bindings[0].name, "b");
                        }
                        other => panic!("Expected DataSource for right, got: {:?}", other),
                    }
                }
                other => panic!("Expected HashJoin node, got: {:?}", other),
            },
            other => panic!("Expected Map node at root, got: {:?}", other),
        }
    }

    #[test]
    fn test_parse_query_left_join_non_equi_falls_back_to_left_join() {
        // A LEFT JOIN with a non-equi condition (e.g., a.x > b.x) should fall back to LeftJoin
        let path_expr_ax = PathExpr::new(vec![
            PathSegment::AttrName("a".to_string()),
            PathSegment::AttrName("x".to_string()),
        ]);
        let path_expr_bx = PathExpr::new(vec![
            PathSegment::AttrName("b".to_string()),
            PathSegment::AttrName("x".to_string()),
        ]);

        let select_exprs = vec![ast::SelectExpression::Expression(
            Box::new(ast::Expression::Column(path_expr_ax.clone())),
            None,
        )];

        let path_expr_it = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
        let table_ref_a = ast::TableReference::new(path_expr_it.clone(), Some("a".to_string()), None);
        let table_ref_b = ast::TableReference::new(path_expr_it.clone(), Some("b".to_string()), None);

        let on_condition = ast::Expression::BinaryOperator(
            ast::BinaryOperator::MoreThan,
            Box::new(ast::Expression::Column(path_expr_ax.clone())),
            Box::new(ast::Expression::Column(path_expr_bx.clone())),
        );

        let from_clause = FromClause::Join {
            left: Box::new(FromClause::Tables(vec![table_ref_a])),
            right: table_ref_b,
            join_type: ast::JoinType::Left,
            condition: Some(on_condition),
        };

        let stmt = ast::SelectStatement::new(
            false,
            SelectClause::SelectExpressions(select_exprs),
            from_clause,
            None,
            None,
            None,
            None,
            None,
        );
        let data_source = common::DataSource::File(
            std::path::PathBuf::from("/tmp/test.jsonl"),
            "jsonl".to_string(),
            "it".to_string(),
        );
        let data_sources: common::DataSourceRegistry =
            vec![("it".to_string(), data_source.clone())].into_iter().collect();
        let registry = Arc::new(crate::functions::register_all().unwrap());

        let result = parse_query(stmt, data_sources, registry);
        assert!(result.is_ok());

        let node = result.unwrap();
        match node {
            types::Node::Map(_, source) => match *source {
                types::Node::LeftJoin(_, _, _) => {
                    // Good - non-equi predicate falls back to LeftJoin
                }
                other => panic!("Expected LeftJoin node for non-equi predicate, got: {:?}", other),
            },
            other => panic!("Expected Map node at root, got: {:?}", other),
        }
    }

    #[test]
    fn test_equi_predicate_extraction_simple() {
        let expr = ast::Expression::BinaryOperator(
            ast::BinaryOperator::Equal,
            Box::new(ast::Expression::Column(ast::PathExpr::new(vec![
                ast::PathSegment::AttrName("a".to_string()),
                ast::PathSegment::AttrName("id".to_string()),
            ]))),
            Box::new(ast::Expression::Column(ast::PathExpr::new(vec![
                ast::PathSegment::AttrName("b".to_string()),
                ast::PathSegment::AttrName("id".to_string()),
            ]))),
        );
        let left_aliases: HashSet<String> = vec!["a".to_string()].into_iter().collect();
        let (equi_keys, residual) = extract_equi_predicates_from_ast(&expr, &left_aliases, "b");
        assert_eq!(equi_keys.len(), 1);
        assert!(residual.is_none());
    }

    #[test]
    fn test_equi_predicate_extraction_with_residual() {
        let equi = ast::Expression::BinaryOperator(
            ast::BinaryOperator::Equal,
            Box::new(ast::Expression::Column(ast::PathExpr::new(vec![
                ast::PathSegment::AttrName("a".to_string()),
                ast::PathSegment::AttrName("id".to_string()),
            ]))),
            Box::new(ast::Expression::Column(ast::PathExpr::new(vec![
                ast::PathSegment::AttrName("b".to_string()),
                ast::PathSegment::AttrName("id".to_string()),
            ]))),
        );
        let non_equi = ast::Expression::BinaryOperator(
            ast::BinaryOperator::MoreThan,
            Box::new(ast::Expression::Column(ast::PathExpr::new(vec![
                ast::PathSegment::AttrName("a".to_string()),
                ast::PathSegment::AttrName("x".to_string()),
            ]))),
            Box::new(ast::Expression::Value(ast::Value::Integral(10))),
        );
        let expr = ast::Expression::BinaryOperator(ast::BinaryOperator::And, Box::new(equi), Box::new(non_equi));
        let left_aliases: HashSet<String> = vec!["a".to_string()].into_iter().collect();
        let (equi_keys, residual) = extract_equi_predicates_from_ast(&expr, &left_aliases, "b");
        assert_eq!(equi_keys.len(), 1);
        assert!(residual.is_some());
    }

    #[test]
    fn test_equi_predicate_no_alias_fallback() {
        // Bare field names without aliases -> empty equi-keys
        let expr = ast::Expression::BinaryOperator(
            ast::BinaryOperator::Equal,
            Box::new(ast::Expression::Column(ast::PathExpr::new(vec![
                ast::PathSegment::AttrName("x".to_string()),
            ]))),
            Box::new(ast::Expression::Column(ast::PathExpr::new(vec![
                ast::PathSegment::AttrName("y".to_string()),
            ]))),
        );
        let left_aliases: HashSet<String> = vec!["a".to_string()].into_iter().collect();
        let (equi_keys, _) = extract_equi_predicates_from_ast(&expr, &left_aliases, "b");
        assert_eq!(equi_keys.len(), 0);
    }

    #[test]
    fn test_equi_predicate_swapped_sides() {
        // b.id = a.id (right side written first) -> still extracted correctly
        let expr = ast::Expression::BinaryOperator(
            ast::BinaryOperator::Equal,
            Box::new(ast::Expression::Column(ast::PathExpr::new(vec![
                ast::PathSegment::AttrName("b".to_string()),
                ast::PathSegment::AttrName("id".to_string()),
            ]))),
            Box::new(ast::Expression::Column(ast::PathExpr::new(vec![
                ast::PathSegment::AttrName("a".to_string()),
                ast::PathSegment::AttrName("id".to_string()),
            ]))),
        );
        let left_aliases: HashSet<String> = vec!["a".to_string()].into_iter().collect();
        let (equi_keys, residual) = extract_equi_predicates_from_ast(&expr, &left_aliases, "b");
        assert_eq!(equi_keys.len(), 1);
        assert!(residual.is_none());
        // Verify that the left path is the one with alias "a"
        assert_eq!(
            equi_keys[0].0.path_segments[0],
            ast::PathSegment::AttrName("a".to_string())
        );
    }
}
