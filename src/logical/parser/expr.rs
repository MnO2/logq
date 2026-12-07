//! Expression, predicate, and aggregate lowering from AST to logical IR.

use super::error::{ParseError, ParseResult};
use super::post_select::output_arity;
use super::{PlanCtx, parse_query_top_with_ctes, parse_query_with_ctes};
use crate::common::types as common;
#[cfg(test)]
use crate::common::types::ParsingContext;
use crate::execution;
use crate::logical::{order_by, types};
use crate::syntax::ast::{self, PathExpr, PathSegment};
#[cfg(test)]
use hashbrown::{HashMap, HashSet};

#[cfg(test)]
fn empty_plan_ctx<'a>(
    ctx: &'a common::ParsingContext,
    ctes: &'a HashMap<String, types::Node>,
    aliases: &'a HashSet<String>,
) -> PlanCtx<'a> {
    PlanCtx {
        parsing: ctx,
        ctes,
        uses_cte_source: false,
        forbidden_outer_aliases: aliases,
        enclosing_aliases: aliases,
        defer_correlated_checks: None,
    }
}

#[cfg(test)]
pub(super) fn parse_logic(ctx: &common::ParsingContext, expr: &ast::Expression) -> ParseResult<Box<types::Formula>> {
    let empty_ctes = HashMap::new();
    let empty_aliases = HashSet::new();
    let pctx = empty_plan_ctx(ctx, &empty_ctes, &empty_aliases);
    parse_logic_ctx(&pctx, expr)
}

#[cfg(test)]
pub(super) fn parse_logic_expression(
    ctx: &common::ParsingContext,
    expr: &ast::Expression,
) -> ParseResult<Box<types::Expression>> {
    let empty_ctes = HashMap::new();
    let empty_aliases = HashSet::new();
    let pctx = empty_plan_ctx(ctx, &empty_ctes, &empty_aliases);
    parse_logic_expression_ctx(&pctx, expr)
}

#[cfg(test)]
pub(super) fn parse_value_expression(
    ctx: &common::ParsingContext,
    value_expr: &ast::Expression,
) -> ParseResult<Box<types::Expression>> {
    let empty_ctes = HashMap::new();
    let empty_aliases = HashSet::new();
    let pctx = empty_plan_ctx(ctx, &empty_ctes, &empty_aliases);
    parse_value_expression_ctx(&pctx, value_expr)
}

#[cfg(test)]
pub(super) fn parse_condition(
    ctx: &common::ParsingContext,
    condition: &ast::Expression,
) -> ParseResult<Box<types::Formula>> {
    let empty_ctes = HashMap::new();
    let empty_aliases = HashSet::new();
    let pctx = empty_plan_ctx(ctx, &empty_ctes, &empty_aliases);
    parse_condition_ctx(&pctx, condition)
}

#[cfg(test)]
pub(super) fn parse_aggregate(
    ctx: &ParsingContext,
    select_expr: &ast::SelectExpression,
) -> ParseResult<types::NamedAggregate> {
    let empty_ctes = HashMap::new();
    let empty_aliases = HashSet::new();
    let pctx = empty_plan_ctx(ctx, &empty_ctes, &empty_aliases);
    parse_aggregate_ctx(&pctx, select_expr)
}

fn parse_prefix_operator(
    ctx: &PlanCtx<'_>,
    op: types::LogicPrefixOp,
    child: &ast::Expression,
) -> ParseResult<Box<types::Formula>> {
    let child_parsed = parse_logic_ctx(ctx, child)?;
    Ok(Box::new(types::Formula::PrefixOperator(op, child_parsed)))
}

fn parse_infix_operator(
    ctx: &PlanCtx<'_>,
    op: types::LogicInfixOp,
    left: &ast::Expression,
    right: &ast::Expression,
) -> ParseResult<Box<types::Formula>> {
    let left_parsed = parse_logic_ctx(ctx, left)?;
    let right_parsed = parse_logic_ctx(ctx, right)?;
    Ok(Box::new(types::Formula::InfixOperator(op, left_parsed, right_parsed)))
}

/// Shared lowering for predicate AST forms (`IS [NOT] NULL/MISSING`, `[NOT] [I]LIKE`,
/// `[NOT] IN`, `[NOT] IN (SELECT ...)`, `EXISTS`, `[NOT] BETWEEN`) used in both boolean
/// (`parse_logic_ctx`) and scalar-value (`parse_value_expression_ctx`) contexts.
fn try_parse_predicate_formula(ctx: &PlanCtx<'_>, expr: &ast::Expression) -> ParseResult<Option<Box<types::Formula>>> {
    let formula = match expr {
        ast::Expression::IsNull(inner) => types::Formula::IsNull(parse_value_expression_ctx(ctx, inner)?),
        ast::Expression::IsNotNull(inner) => types::Formula::IsNotNull(parse_value_expression_ctx(ctx, inner)?),
        ast::Expression::IsMissing(inner) => types::Formula::IsMissing(parse_value_expression_ctx(ctx, inner)?),
        ast::Expression::IsNotMissing(inner) => types::Formula::IsNotMissing(parse_value_expression_ctx(ctx, inner)?),
        ast::Expression::Like(inner_expr, pattern) => types::Formula::Like(
            parse_value_expression_ctx(ctx, inner_expr)?,
            parse_value_expression_ctx(ctx, pattern)?,
        ),
        ast::Expression::NotLike(inner_expr, pattern) => types::Formula::NotLike(
            parse_value_expression_ctx(ctx, inner_expr)?,
            parse_value_expression_ctx(ctx, pattern)?,
        ),
        ast::Expression::ILike(inner_expr, pattern) => types::Formula::ILike(
            parse_value_expression_ctx(ctx, inner_expr)?,
            parse_value_expression_ctx(ctx, pattern)?,
        ),
        ast::Expression::NotILike(inner_expr, pattern) => types::Formula::NotILike(
            parse_value_expression_ctx(ctx, inner_expr)?,
            parse_value_expression_ctx(ctx, pattern)?,
        ),
        ast::Expression::In(inner_expr, list) => {
            let expr = parse_value_expression_ctx(ctx, inner_expr)?;
            let list_exprs: Vec<types::Expression> = list
                .iter()
                .map(|e| parse_value_expression_ctx(ctx, e).map(|boxed| *boxed))
                .collect::<ParseResult<Vec<_>>>()?;
            types::Formula::In(expr, list_exprs)
        }
        ast::Expression::NotIn(inner_expr, list) => {
            let expr = parse_value_expression_ctx(ctx, inner_expr)?;
            let list_exprs: Vec<types::Expression> = list
                .iter()
                .map(|e| parse_value_expression_ctx(ctx, e).map(|boxed| *boxed))
                .collect::<ParseResult<Vec<_>>>()?;
            types::Formula::NotIn(expr, list_exprs)
        }
        ast::Expression::InSubquery(inner_expr, subquery) => {
            let expr = parse_value_expression_ctx(ctx, inner_expr)?;
            let mut suspected = Vec::new();
            let sub_node = parse_query_top_with_ctes(
                *subquery.clone(),
                ctx.parsing.data_sources.clone(),
                ctx.parsing.registry.clone(),
                ctx.ctes,
                ctx.enclosing_aliases,
                Some(&mut suspected),
            )?;
            types::Formula::InSubquery(expr, Box::new(sub_node), suspected)
        }
        ast::Expression::NotInSubquery(inner_expr, subquery) => {
            let expr = parse_value_expression_ctx(ctx, inner_expr)?;
            let mut suspected = Vec::new();
            let sub_node = parse_query_top_with_ctes(
                *subquery.clone(),
                ctx.parsing.data_sources.clone(),
                ctx.parsing.registry.clone(),
                ctx.ctes,
                ctx.enclosing_aliases,
                Some(&mut suspected),
            )?;
            types::Formula::NotInSubquery(expr, Box::new(sub_node), suspected)
        }
        ast::Expression::Exists(subquery) => {
            let mut suspected = Vec::new();
            let sub_node = parse_query_top_with_ctes(
                *subquery.clone(),
                ctx.parsing.data_sources.clone(),
                ctx.parsing.registry.clone(),
                ctx.ctes,
                ctx.enclosing_aliases,
                Some(&mut suspected),
            )?;
            types::Formula::Exists(Box::new(sub_node), suspected)
        }
        ast::Expression::Between(inner, lo, hi) => types::Formula::Between {
            expr: parse_value_expression_ctx(ctx, inner)?,
            lower: parse_value_expression_ctx(ctx, lo)?,
            upper: parse_value_expression_ctx(ctx, hi)?,
            negated: false,
        },
        ast::Expression::NotBetween(inner, lo, hi) => types::Formula::Between {
            expr: parse_value_expression_ctx(ctx, inner)?,
            lower: parse_value_expression_ctx(ctx, lo)?,
            upper: parse_value_expression_ctx(ctx, hi)?,
            negated: true,
        },
        _ => return Ok(None),
    };
    Ok(Some(Box::new(formula)))
}

pub(super) fn parse_logic_ctx(ctx: &PlanCtx<'_>, expr: &ast::Expression) -> ParseResult<Box<types::Formula>> {
    if let Some(formula) = try_parse_predicate_formula(ctx, expr)? {
        return Ok(formula);
    }
    match expr {
        ast::Expression::BinaryOperator(op, l, r) => {
            if op == &ast::BinaryOperator::And {
                parse_infix_operator(ctx, types::LogicInfixOp::And, l, r)
            } else if op == &ast::BinaryOperator::Or {
                parse_infix_operator(ctx, types::LogicInfixOp::Or, l, r)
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
        ast::Expression::Cast(..)
        | ast::Expression::Subquery(_)
        | ast::Expression::FuncCall(_, _, _)
        | ast::Expression::DistinctFuncCall(_, _)
        | ast::Expression::CaseWhenExpression(_)
        | ast::Expression::Column(_) => {
            // Expression used in boolean context — treat as a condition
            // by wrapping in an ExpressionPredicate.
            let expr = parse_value_expression_ctx(ctx, expr)?;
            Ok(Box::new(types::Formula::ExpressionPredicate(expr)))
        }
        ast::Expression::IsNull(_)
        | ast::Expression::IsNotNull(_)
        | ast::Expression::IsMissing(_)
        | ast::Expression::IsNotMissing(_)
        | ast::Expression::Like(_, _)
        | ast::Expression::NotLike(_, _)
        | ast::Expression::ILike(_, _)
        | ast::Expression::NotILike(_, _)
        | ast::Expression::In(_, _)
        | ast::Expression::NotIn(_, _)
        | ast::Expression::InSubquery(_, _)
        | ast::Expression::NotInSubquery(_, _)
        | ast::Expression::Exists(_)
        | ast::Expression::Between(_, _, _)
        | ast::Expression::NotBetween(_, _, _) => unreachable!("handled by try_parse_predicate_formula"),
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

fn parse_case_when_expression(
    ctx: &PlanCtx<'_>,
    case_when_expr: &ast::CaseWhenExpression,
) -> ParseResult<Box<types::Expression>> {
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

fn parse_binary_operator(
    ctx: &PlanCtx<'_>,
    value_expr: &ast::Expression,
    op: &ast::BinaryOperator,
    left_expr: &ast::Expression,
    right_expr: &ast::Expression,
) -> ParseResult<Box<types::Expression>> {
    if op == &ast::BinaryOperator::And || op == &ast::BinaryOperator::Or {
        parse_logic_expression_ctx(ctx, value_expr)
    } else if matches!(
        op,
        ast::BinaryOperator::Equal
            | ast::BinaryOperator::NotEqual
            | ast::BinaryOperator::MoreThan
            | ast::BinaryOperator::LessThan
            | ast::BinaryOperator::GreaterEqual
            | ast::BinaryOperator::LessEqual
    ) {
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

fn parse_unary_operator(
    ctx: &PlanCtx<'_>,
    op: &ast::UnaryOperator,
    expr: &ast::Expression,
) -> ParseResult<Box<types::Expression>> {
    match op {
        ast::UnaryOperator::Not => {
            let formula = parse_prefix_operator(ctx, types::LogicPrefixOp::Not, expr)?;
            Ok(Box::new(types::Expression::Logic(formula)))
        }
        ast::UnaryOperator::Negate => {
            let inner = *parse_value_expression_ctx(ctx, expr)?;
            Ok(Box::new(types::Expression::Function(
                "Negate".to_string(),
                vec![types::Named::Expression(inner, None)],
            )))
        }
        ast::UnaryOperator::Plus => {
            let inner = *parse_value_expression_ctx(ctx, expr)?;
            Ok(Box::new(types::Expression::Function(
                "UnaryPlus".to_string(),
                vec![types::Named::Expression(inner, None)],
            )))
        }
    }
}

pub(super) fn parse_value_expression_ctx(
    ctx: &PlanCtx<'_>,
    value_expr: &ast::Expression,
) -> ParseResult<Box<types::Expression>> {
    if let Some(formula) = try_parse_predicate_formula(ctx, value_expr)? {
        return Ok(Box::new(types::Expression::Logic(formula)));
    }
    match value_expr {
        ast::Expression::Value(v) => parse_value(v),
        ast::Expression::Column(path_expr) => {
            check_not_correlated(ctx, path_expr)?;
            validate_fixed_schema_column(ctx, path_expr)?;
            Ok(Box::new(types::Expression::Variable(path_expr.clone())))
        }
        ast::Expression::BinaryOperator(op, left_expr, right_expr) => {
            parse_binary_operator(ctx, value_expr, op, left_expr, right_expr)
        }
        ast::Expression::UnaryOperator(op, expr) => parse_unary_operator(ctx, op, expr),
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
        ast::Expression::CaseWhenExpression(cwe) => parse_case_when_expression(ctx, cwe),
        ast::Expression::Cast(inner, cast_type) => {
            let expr = parse_value_expression_ctx(ctx, inner)?;
            Ok(Box::new(types::Expression::Cast(expr, cast_type.clone())))
        }
        ast::Expression::Subquery(stmt) => {
            let mut suspected = Vec::new();
            let inner_node = parse_query_with_ctes(
                *stmt.clone(),
                ctx.parsing.data_sources.clone(),
                ctx.parsing.registry.clone(),
                ctx.ctes,
                ctx.enclosing_aliases,
                Some(&mut suspected),
            )?;
            if let Some(columns) = output_arity(&inner_node).filter(|&columns| columns != 1) {
                return Err(ParseError::ScalarSubqueryColumns(columns));
            }
            Ok(Box::new(types::Expression::Subquery(Box::new(inner_node), suspected)))
        }
        ast::Expression::IsNull(_)
        | ast::Expression::IsNotNull(_)
        | ast::Expression::IsMissing(_)
        | ast::Expression::IsNotMissing(_)
        | ast::Expression::Like(_, _)
        | ast::Expression::NotLike(_, _)
        | ast::Expression::ILike(_, _)
        | ast::Expression::NotILike(_, _)
        | ast::Expression::In(_, _)
        | ast::Expression::NotIn(_, _)
        | ast::Expression::InSubquery(_, _)
        | ast::Expression::NotInSubquery(_, _)
        | ast::Expression::Exists(_)
        | ast::Expression::Between(_, _, _)
        | ast::Expression::NotBetween(_, _, _) => unreachable!("handled by try_parse_predicate_formula"),
    }
}

/// Reject qualified column paths (`outer_alias.field`) inside a subquery that reference an
/// enclosing query's `FROM` alias rather than a table bound in the subquery itself.
/// When the subquery reads schema-less JSONL (`defer_correlated_checks.is_some()`), defer
/// the check to subquery evaluation so a genuine nested JSON object field with the same name
/// as the outer alias (e.g. `SELECT n.id FROM it AS n WHERE n.id IN (SELECT n.x FROM r)`)
/// succeeds while a missing correlated reference still fails with `CorrelatedSubquery`.
pub(super) fn check_not_correlated(ctx: &PlanCtx<'_>, path_expr: &PathExpr) -> ParseResult<()> {
    if path_expr.path_segments.len() >= 2 {
        if let Some(PathSegment::AttrName(alias)) = path_expr.path_segments.first() {
            if ctx.forbidden_outer_aliases.contains(alias) {
                let display = order_by::display(path_expr);
                if let Some(deferred) = ctx.defer_correlated_checks {
                    let mut list = deferred.borrow_mut();
                    if !list.iter().any(|(existing, _)| existing == alias) {
                        list.push((alias.clone(), display));
                    }
                    return Ok(());
                }
                return Err(ParseError::CorrelatedSubquery(display));
            }
        }
    }
    Ok(())
}

pub(super) fn fixed_schema_for_ctx(ctx: &PlanCtx<'_>) -> Option<execution::log_schema::LogSchema> {
    if ctx.uses_cte_source {
        return None;
    }
    let data_source = (ctx.parsing.data_sources.len() == 1)
        .then(|| ctx.parsing.data_sources.values().next())
        .flatten()?;
    let format = match data_source {
        common::DataSource::File(_, format, _)
        | common::DataSource::Files(_, format, _)
        | common::DataSource::Stdin(format, _) => format,
    };
    if execution::datasource::is_dynamic_format(format) {
        // JSONL, CSV/TSV, and user regex formats do not expose a static planner schema.
        return None;
    }
    Some(execution::log_schema::LogSchema::from_format(format))
}

pub(super) fn validate_fixed_schema_column(ctx: &PlanCtx<'_>, path_expr: &PathExpr) -> ParseResult<()> {
    let [PathSegment::AttrName(column)] = path_expr.path_segments.as_slice() else {
        // Qualified and nested paths can involve FROM aliases, so validate only
        // unambiguous bare columns here.
        return Ok(());
    };
    if ctx.parsing.query_aliases.contains(column) {
        return Ok(());
    }
    let Some(schema) = fixed_schema_for_ctx(ctx) else {
        return Ok(());
    };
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
            // or column reference used as a boolean predicate).
            let expr = parse_value_expression_ctx(ctx, condition)?;
            Ok(Box::new(types::Formula::ExpressionPredicate(expr)))
        }
    }
}

pub(super) fn parse_expression_ctx(
    ctx: &PlanCtx<'_>,
    select_expr: &ast::SelectExpression,
) -> ParseResult<Box<types::Named>> {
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
pub(in crate::logical) fn is_aggregate_name(name: &str) -> bool {
    match name.to_ascii_lowercase().as_str() {
        // from_str() names:
        "avg" | "count" | "first" | "last" | "max" | "min" | "sum"
        | "approx_count_distinct"
        // within_group path names:
        | "percentile_disc" | "approx_percentile" => true,
        _ => false,
    }
}

pub(super) fn parse_ordering(ordering: ast::Ordering) -> ParseResult<types::Ordering> {
    match ordering {
        ast::Ordering::Desc => Ok(types::Ordering::Desc),
        ast::Ordering::Asc => Ok(types::Ordering::Asc),
        ast::Ordering::AscNullsFirst => Ok(types::Ordering::AscNullsFirst),
        ast::Ordering::DescNullsLast => Ok(types::Ordering::DescNullsLast),
    }
}

pub(super) fn parse_aggregate_ctx(
    ctx: &PlanCtx<'_>,
    select_expr: &ast::SelectExpression,
) -> ParseResult<types::NamedAggregate> {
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
                Ok(types::NamedAggregate::new(aggregate, name_opt.clone()))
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
