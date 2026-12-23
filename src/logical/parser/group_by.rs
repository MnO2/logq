//! `GROUP BY` ordinals, and the plan of a block that groups rows.

use super::PlanCtx;
use super::binder::{NameScope, validate_input_column};
use super::error::{ParseError, ParseResult};
use super::expr::{parse_aggregate_ctx, parse_logic_ctx, parse_value_expression_ctx};
use crate::logical::aggregate_input::GroupInput;
use crate::logical::binding::{GroupedBlock, PrivateNames, column, display, has_aggregate};
use crate::logical::expr_match::TableScope;
use crate::logical::types;
use crate::syntax::ast::{self, PathExpr};

/// Expand positional `GROUP BY 1, 2` integer ordinals into the referenced `SELECT` expressions
/// before the block is bound.
pub(super) fn expand_group_by_ordinals(query: &mut ast::SelectStatement) -> ParseResult<()> {
    let Some(group_by) = query.group_by_exprs_opt.as_mut() else {
        return Ok(());
    };
    for r in &group_by.exprs {
        if let ast::Expression::Value(ast::Value::Float(f)) = r.column_expr {
            return Err(ParseError::InvalidGroupBy(format!(
                "GROUP BY position must be an integer, got {f}"
            )));
        }
    }
    let has_ordinal = group_by
        .exprs
        .iter()
        .any(|r| matches!(r.column_expr, ast::Expression::Value(ast::Value::Integral(_))));
    if !has_ordinal {
        return Ok(());
    }
    let ast::SelectClause::SelectExpressions(select_exprs) = &query.select_clause else {
        return Err(ParseError::InvalidGroupBy(
            "GROUP BY position requires an explicit SELECT list".into(),
        ));
    };
    if select_exprs
        .iter()
        .any(|e| matches!(e, ast::SelectExpression::Star) || super::qualified_star_prefix(e).is_some())
    {
        return Err(ParseError::InvalidGroupBy(
            "GROUP BY position cannot be used with SELECT *".into(),
        ));
    }
    let count = select_exprs.len();
    for r in &mut group_by.exprs {
        if let ast::Expression::Value(ast::Value::Integral(pos)) = r.column_expr {
            if pos < 1 || (pos as usize) > count {
                return Err(ParseError::InvalidGroupBy(format!(
                    "GROUP BY position {pos} is out of range (1..={count})"
                )));
            }
            let ast::SelectExpression::Expression(expr, _) = &select_exprs[(pos as usize) - 1] else {
                unreachable!("checked no Star above");
            };
            if has_aggregate(expr) {
                return Err(ParseError::InvalidGroupBy(format!(
                    "GROUP BY position {pos} cannot reference an aggregate expression"
                )));
            }
            r.column_expr = (**expr).clone();
            r.is_item = true;
        }
    }
    Ok(())
}

/// The keys and aggregates of a grouping, lowered, with the projection that computes their inputs.
pub(super) struct LoweredGrouping {
    input: Vec<types::Named>,
    keys: Vec<PathExpr>,
    aggregates: Vec<types::NamedAggregate>,
}

pub(super) fn lower_grouping(
    plan_ctx: &PlanCtx<'_>,
    block: &GroupedBlock,
    scope: &TableScope,
    names: &mut PrivateNames,
) -> ParseResult<LoweredGrouping> {
    let is_group_as = |call: &ast::Expression| block.group_as.as_deref().is_some_and(|name| *call == column(name));
    let keeps_rows = block.computed.iter().any(|computed| is_group_as(&computed.call));
    let mut input = GroupInput::new(keeps_rows, scope, names);
    let mut keys = Vec::with_capacity(block.keys.len());
    for key in &block.keys {
        let expr = *parse_value_expression_ctx(plan_ctx, &key.expr)?;
        keys.push(input.add_key(expr, &key.column));
    }
    let mut aggregates = Vec::with_capacity(block.computed.len());
    for computed in &block.computed {
        let column = Some(computed.column.clone());
        let mut aggregate = if is_group_as(&computed.call) {
            types::NamedAggregate::new(types::Aggregate::GroupAs(types::Named::Star), column)
        } else {
            let call = ast::SelectExpression::Expression(Box::new(computed.call.clone()), column);
            parse_aggregate_ctx(plan_ctx, &call)?
        };
        input.add_aggregate(&mut aggregate.aggregate)?;
        aggregates.push(aggregate);
    }
    Ok(LoweredGrouping {
        input: input.into_projection(),
        keys,
        aggregates,
    })
}

/// The plan of a grouped block up to its projected rows, over `source`, the rows that `WHERE`
/// leaves: `GroupBy`, `HAVING`, and the projection to the `SELECT` list. `bound_ctx` is for the rows
/// of the grouping.
pub(super) fn plan_grouping(
    bound_ctx: &PlanCtx<'_>,
    source: types::Node,
    grouping: LoweredGrouping,
    block: &GroupedBlock,
) -> ParseResult<types::Node> {
    if let Some(group_as) = &block.group_as {
        let is_key = block.keys.iter().any(|key| key.expr == column(group_as));
        if grouping.aggregates.is_empty() && !is_key {
            return Err(ParseError::GroupByWithoutAggregateFunction);
        }
    }
    let input = types::Node::Map(grouping.input, Box::new(source));
    let mut root = types::Node::GroupBy(grouping.keys, grouping.aggregates, Box::new(input));
    if let Some(having) = &block.having {
        root = types::Node::Filter(parse_logic_ctx(bound_ctx, &having.0)?, Box::new(root));
    }
    if let Some(path) = &block.unknown_in_having {
        validate_input_column(&bound_ctx.over(NameScope::Query), path)?;
        return Err(ParseError::HavingNotGrouped(display(path)));
    }
    if block.is_grouping_itself() {
        return Ok(root);
    }
    let mut projected = Vec::with_capacity(block.items.len() + block.carried.len());
    for (column, item) in block.projection.columns().iter().zip(&block.items) {
        let expr = *parse_value_expression_ctx(bound_ctx, &item.0)?;
        projected.push(types::Named::Expression(expr, Some(column.slot.clone())));
    }
    for carried in &block.carried {
        let expr = *parse_value_expression_ctx(bound_ctx, &carried.expr.0)?;
        projected.push(types::Named::Expression(expr, Some(carried.column.clone())));
    }
    Ok(types::Node::Map(projected, Box::new(root)))
}
