//! The logical plan (`Node`, `Expression`, `Formula`) and its conversion into the physical
//! plan of `execution::types`. Literals become constants, so JSON fields cannot shadow them.

use crate::common::types as common;
use crate::common::types::{DataSource, VariableName};
use crate::execution::types as execution;
use crate::syntax::ast;
use crate::syntax::ast::PathExpr;
use ordered_float::OrderedFloat;
use std::result;

pub(crate) type PhysicalResult<T> = result::Result<T, PhysicalPlanError>;

#[derive(thiserror::Error, PartialEq, Eq, Debug)]
pub enum PhysicalPlanError {
    #[error("Type Mismatch")]
    #[allow(dead_code)]
    TypeMisMatch,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum LogicalJoinType {
    Inner,
    Left,
    Right,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Node {
    DataSource(DataSource, Vec<common::Binding>),
    Filter(Box<Formula>, Box<Node>),
    Map(Vec<Named>, Box<Node>),
    GroupBy(Vec<ast::PathExpr>, Vec<NamedAggregate>, Box<Node>),
    Limit(u32, Box<Node>),
    Offset(u32, Box<Node>),
    OrderBy(Vec<PathExpr>, Vec<Ordering>, Box<Node>),
    Distinct(Box<Node>),
    CrossJoin(Box<Node>, Box<Node>),
    LeftJoin(Box<Node>, Box<Node>, Box<Formula>), // left, right, ON condition
    HashJoin {
        left: Box<Node>,
        right: Box<Node>,
        equi_keys: Vec<(ast::PathExpr, ast::PathExpr)>,
        residual: Option<Box<Formula>>,
        join_type: LogicalJoinType,
    },
    Union(Box<Node>, Box<Node>),           // Concatenate two result sets
    Intersect(Box<Node>, Box<Node>, bool), // Rows in both (bool = ALL)
    Except(Box<Node>, Box<Node>, bool),    // Rows in left not in right (bool = ALL)
    /// Wraps a non-DataSource subtree (e.g. a CTE) with a table alias scope `(alias, preserve_bare)`.
    Alias(String, bool, Box<Node>),
}

impl Node {
    pub(crate) fn physical(
        &self,
        physical_plan_creator: &mut PhysicalPlanCreator,
    ) -> PhysicalResult<(Box<execution::Node>, common::Variables)> {
        match self {
            Node::DataSource(data_source, bindings) => {
                let node = execution::Node::DataSource(data_source.clone(), bindings.clone());
                let variables = common::empty_variables();

                Ok((Box::new(node), variables))
            }
            Node::Filter(formula, source) => {
                let (physical_formula, formula_variables) = formula.physical(physical_plan_creator)?;
                let (child, child_variables) = source.physical(physical_plan_creator)?;

                let return_variables = common::merge(&formula_variables, &child_variables);
                let filter = execution::Node::Filter(child, physical_formula);
                Ok((Box::new(filter), return_variables))
            }
            Node::Map(expressions, source) => {
                let mut physical_expressions: Vec<execution::Named> = Vec::new();
                let mut total_expression_variables = common::empty_variables();

                for expression in expressions.iter() {
                    let (physical_expression, expression_variables) = expression.physical(physical_plan_creator)?;
                    physical_expressions.push(*physical_expression);
                    total_expression_variables = common::merge(&total_expression_variables, &expression_variables);
                }

                let (child, child_variables) = source.physical(physical_plan_creator)?;
                let return_variables = common::merge(&total_expression_variables, &child_variables);

                let node = execution::Node::Map(physical_expressions, child);

                Ok((Box::new(node), return_variables))
            }
            Node::GroupBy(fields, named_aggergates, source) => {
                let mut variables = common::empty_variables();

                let mut physical_aggregates = Vec::new();
                for named_aggregate in named_aggergates.iter() {
                    let (physical_aggregate, aggregate_variables) = named_aggregate.physical(physical_plan_creator)?;
                    variables = common::merge(&variables, &aggregate_variables);
                    physical_aggregates.push(physical_aggregate);
                }
                let (child, child_variables) = source.physical(physical_plan_creator)?;
                let return_variables = common::merge(&variables, &child_variables);

                let node = execution::Node::GroupBy(fields.clone(), physical_aggregates, child);

                Ok((Box::new(node), return_variables))
            }
            Node::Limit(row_count, source) => {
                let variables = common::empty_variables();
                let (child, child_variables) = source.physical(physical_plan_creator)?;
                let return_variables = common::merge(&variables, &child_variables);
                let node = execution::Node::Limit(*row_count, child);
                Ok((Box::new(node), return_variables))
            }
            Node::Offset(row_count, source) => {
                let variables = common::empty_variables();
                let (child, child_variables) = source.physical(physical_plan_creator)?;
                let return_variables = common::merge(&variables, &child_variables);
                let node = execution::Node::Offset(*row_count, child);
                Ok((Box::new(node), return_variables))
            }
            Node::OrderBy(column_names, orderings, source) => {
                let variables = common::empty_variables();
                let (child, child_variables) = source.physical(physical_plan_creator)?;
                let return_variables = common::merge(&variables, &child_variables);

                let mut physical_orderings = Vec::new();
                for ordering in orderings.iter() {
                    let physical_ordering = ordering.physical()?;
                    physical_orderings.push(physical_ordering);
                }

                let node = execution::Node::OrderBy(column_names.clone(), physical_orderings, child);
                Ok((Box::new(node), return_variables))
            }
            Node::Distinct(source) => {
                let (child, child_variables) = source.physical(physical_plan_creator)?;
                let node = execution::Node::Distinct(child);
                Ok((Box::new(node), child_variables))
            }
            Node::CrossJoin(left, right) => {
                let (left_child, left_variables) = left.physical(physical_plan_creator)?;
                let (right_child, right_variables) = right.physical(physical_plan_creator)?;
                let return_variables = common::merge(&left_variables, &right_variables);
                let node = execution::Node::CrossJoin(left_child, right_child);
                Ok((Box::new(node), return_variables))
            }
            Node::LeftJoin(left, right, condition) => {
                let (left_child, left_variables) = left.physical(physical_plan_creator)?;
                let (right_child, right_variables) = right.physical(physical_plan_creator)?;
                let (physical_condition, condition_variables) = condition.physical(physical_plan_creator)?;
                let return_variables =
                    common::merge(&left_variables, &common::merge(&right_variables, &condition_variables));
                let node = execution::Node::LeftJoin(left_child, right_child, physical_condition);
                Ok((Box::new(node), return_variables))
            }
            Node::HashJoin {
                left,
                right,
                equi_keys,
                residual,
                join_type,
            } => {
                let (left_child, left_variables) = left.physical(physical_plan_creator)?;
                let (right_child, right_variables) = right.physical(physical_plan_creator)?;
                let mut return_variables = common::merge(&left_variables, &right_variables);
                let physical_residual = match residual {
                    Some(r) => {
                        let (pr, rv) = r.physical(physical_plan_creator)?;
                        return_variables = common::merge(&return_variables, &rv);
                        Some(pr)
                    }
                    None => None,
                };
                let exec_join_type = match join_type {
                    LogicalJoinType::Inner => execution::LogicalJoinType::Inner,
                    LogicalJoinType::Left => execution::LogicalJoinType::Left,
                    LogicalJoinType::Right => execution::LogicalJoinType::Right,
                };
                let node = execution::Node::HashJoin {
                    left: left_child,
                    right: right_child,
                    equi_keys: equi_keys.clone(),
                    residual: physical_residual,
                    join_type: exec_join_type,
                };
                Ok((Box::new(node), return_variables))
            }
            Node::Union(left, right) => {
                let (left_child, left_variables) = left.physical(physical_plan_creator)?;
                let (right_child, right_variables) = right.physical(physical_plan_creator)?;
                let return_variables = common::merge(&left_variables, &right_variables);
                let node = execution::Node::Union(left_child, right_child);
                Ok((Box::new(node), return_variables))
            }
            Node::Intersect(left, right, all) => {
                let (left_child, left_variables) = left.physical(physical_plan_creator)?;
                let (right_child, right_variables) = right.physical(physical_plan_creator)?;
                let return_variables = common::merge(&left_variables, &right_variables);
                let node = execution::Node::Intersect(left_child, right_child, *all);
                Ok((Box::new(node), return_variables))
            }
            Node::Except(left, right, all) => {
                let (left_child, left_variables) = left.physical(physical_plan_creator)?;
                let (right_child, right_variables) = right.physical(physical_plan_creator)?;
                let return_variables = common::merge(&left_variables, &right_variables);
                let node = execution::Node::Except(left_child, right_child, *all);
                Ok((Box::new(node), return_variables))
            }
            Node::Alias(alias, preserve_bare, source) => {
                let (child, child_variables) = source.physical(physical_plan_creator)?;
                let node = execution::Node::Alias(alias.clone(), *preserve_bare, child);
                Ok((Box::new(node), child_variables))
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Named {
    Expression(Expression, Option<VariableName>),
    Star,
}

impl Named {
    pub(crate) fn physical(
        &self,
        physical_plan_creator: &mut PhysicalPlanCreator,
    ) -> PhysicalResult<(Box<execution::Named>, common::Variables)> {
        match self {
            Named::Expression(expr, name) => {
                let (physical_expr, expr_variables) = expr.physical(physical_plan_creator)?;
                Ok((
                    Box::new(execution::Named::Expression(*physical_expr, name.clone())),
                    expr_variables,
                ))
            }
            Named::Star => Ok((Box::new(execution::Named::Star), common::empty_variables())),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Expression {
    Constant(common::Value),
    Variable(ast::PathExpr),
    Logic(Box<Formula>),
    Function(String, Vec<Named>),
    Branch(Vec<(Box<Formula>, Box<Expression>)>, Option<Box<Expression>>),
    Cast(Box<Expression>, ast::CastType),
    Subquery(Box<Node>), // Non-correlated subquery, materialized to a single value
}

impl Expression {
    pub(crate) fn physical(
        &self,
        physical_plan_creator: &mut PhysicalPlanCreator,
    ) -> PhysicalResult<(Box<execution::Expression>, common::Variables)> {
        match self {
            Expression::Constant(value) => {
                // Literal values have no row name. Hoisting them as variables
                // lets JSON fields shadow literals and makes field pruning
                // mistake real source columns for constant bindings.
                Ok((
                    Box::new(execution::Expression::Constant(value.clone())),
                    common::Variables::default(),
                ))
            }
            Expression::Variable(name) => {
                let node = Box::new(execution::Expression::Variable(name.clone()));
                let variables = common::empty_variables();

                Ok((node, variables))
            }
            Expression::Logic(formula) => {
                let (expr, variables) = formula.physical(physical_plan_creator)?;
                Ok((Box::new(execution::Expression::Logic(expr)), variables))
            }
            Expression::Function(name, arguments) => {
                let mut physical_args = Vec::new();
                let mut variables = common::empty_variables();

                for arg in arguments.iter() {
                    let (physical_arg, physical_variables) = arg.physical(physical_plan_creator)?;
                    physical_args.push(*physical_arg);
                    variables = common::merge(&variables, &physical_variables);
                }

                Ok((
                    Box::new(execution::Expression::Function(
                        name.to_ascii_lowercase(),
                        physical_args,
                    )),
                    variables,
                ))
            }
            Expression::Branch(branches, else_expr) => {
                let mut variables = common::empty_variables();
                let mut physical_branches = Vec::new();

                for (condition, then_expr) in branches {
                    let (condition_expr, condition_variables) = condition.physical(physical_plan_creator)?;
                    variables = common::merge(&variables, &condition_variables);

                    let (then_expr, then_variables) = then_expr.physical(physical_plan_creator)?;
                    variables = common::merge(&variables, &then_variables);

                    physical_branches.push((condition_expr, then_expr));
                }

                if let Some(e) = else_expr {
                    let (else_expr, else_variables) = e.physical(physical_plan_creator)?;
                    variables = common::merge(&variables, &else_variables);
                    Ok((
                        Box::new(execution::Expression::Branch(physical_branches, Some(else_expr))),
                        variables,
                    ))
                } else {
                    Ok((
                        Box::new(execution::Expression::Branch(physical_branches, None)),
                        variables,
                    ))
                }
            }
            Expression::Cast(inner, cast_type) => {
                let (physical_inner, variables) = inner.physical(physical_plan_creator)?;
                Ok((
                    Box::new(execution::Expression::Cast(physical_inner, cast_type.clone())),
                    variables,
                ))
            }
            Expression::Subquery(node) => {
                let (physical_node, node_variables) = node.physical(physical_plan_creator)?;
                Ok((Box::new(execution::Expression::Subquery(physical_node)), node_variables))
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Formula {
    InfixOperator(LogicInfixOp, Box<Formula>, Box<Formula>),
    PrefixOperator(LogicPrefixOp, Box<Formula>),
    Constant(bool),
    Predicate(Relation, Box<Expression>, Box<Expression>),
    IsNull(Box<Expression>),
    IsNotNull(Box<Expression>),
    IsMissing(Box<Expression>),
    IsNotMissing(Box<Expression>),
    ExpressionPredicate(Box<Expression>),
    Like(Box<Expression>, Box<Expression>),
    NotLike(Box<Expression>, Box<Expression>),
    In(Box<Expression>, Vec<Expression>),
    NotIn(Box<Expression>, Vec<Expression>),
    InSubquery(Box<Expression>, Box<Node>),
    NotInSubquery(Box<Expression>, Box<Node>),
    Exists(Box<Node>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum LogicInfixOp {
    And,
    Or,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum LogicPrefixOp {
    Not,
}

impl Formula {
    pub(crate) fn physical(
        &self,
        physical_plan_creator: &mut PhysicalPlanCreator,
    ) -> PhysicalResult<(Box<execution::Formula>, common::Variables)> {
        match self {
            Formula::InfixOperator(op, left_formula, right_formula) => {
                let (left, left_variables) = left_formula.physical(physical_plan_creator)?;
                let (right, right_variables) = right_formula.physical(physical_plan_creator)?;
                let return_variables = common::merge(&left_variables, &right_variables);

                match op {
                    LogicInfixOp::And => Ok((Box::new(execution::Formula::And(left, right)), return_variables)),
                    LogicInfixOp::Or => Ok((Box::new(execution::Formula::Or(left, right)), return_variables)),
                }
            }
            Formula::PrefixOperator(op, child_formula) => match op {
                LogicPrefixOp::Not => {
                    let (child, child_variables) = child_formula.physical(physical_plan_creator)?;
                    Ok((Box::new(execution::Formula::Not(child)), child_variables))
                }
            },
            Formula::Constant(b) => {
                let node = Box::new(execution::Formula::Constant(*b));
                let variables = common::Variables::default();

                Ok((node, variables))
            }
            Formula::Predicate(relation, left_expr, right_expr) => {
                let (left, left_variables) = left_expr.physical(physical_plan_creator)?;
                let (right, right_variables) = right_expr.physical(physical_plan_creator)?;
                let physical_relation = relation.physical()?;

                let return_variables = common::merge(&left_variables, &right_variables);
                Ok((
                    Box::new(execution::Formula::Predicate(physical_relation, left, right)),
                    return_variables,
                ))
            }
            Formula::IsNull(expr) => {
                let (physical_expr, variables) = expr.physical(physical_plan_creator)?;
                Ok((Box::new(execution::Formula::IsNull(physical_expr)), variables))
            }
            Formula::IsNotNull(expr) => {
                let (physical_expr, variables) = expr.physical(physical_plan_creator)?;
                Ok((Box::new(execution::Formula::IsNotNull(physical_expr)), variables))
            }
            Formula::IsMissing(expr) => {
                let (physical_expr, variables) = expr.physical(physical_plan_creator)?;
                Ok((Box::new(execution::Formula::IsMissing(physical_expr)), variables))
            }
            Formula::IsNotMissing(expr) => {
                let (physical_expr, variables) = expr.physical(physical_plan_creator)?;
                Ok((Box::new(execution::Formula::IsNotMissing(physical_expr)), variables))
            }
            Formula::ExpressionPredicate(expr) => {
                let (physical_expr, variables) = expr.physical(physical_plan_creator)?;
                Ok((
                    Box::new(execution::Formula::ExpressionPredicate(physical_expr)),
                    variables,
                ))
            }
            Formula::Like(expr, pattern) => {
                let (physical_expr, expr_variables) = expr.physical(physical_plan_creator)?;
                let (physical_pattern, pattern_variables) = pattern.physical(physical_plan_creator)?;
                let return_variables = common::merge(&expr_variables, &pattern_variables);
                Ok((
                    Box::new(execution::Formula::Like(physical_expr, physical_pattern)),
                    return_variables,
                ))
            }
            Formula::NotLike(expr, pattern) => {
                let (physical_expr, expr_variables) = expr.physical(physical_plan_creator)?;
                let (physical_pattern, pattern_variables) = pattern.physical(physical_plan_creator)?;
                let return_variables = common::merge(&expr_variables, &pattern_variables);
                Ok((
                    Box::new(execution::Formula::NotLike(physical_expr, physical_pattern)),
                    return_variables,
                ))
            }
            Formula::In(expr, list) => {
                let (physical_expr, mut variables) = expr.physical(physical_plan_creator)?;
                let mut physical_list = Vec::new();
                for item in list {
                    let (physical_item, item_variables) = item.physical(physical_plan_creator)?;
                    variables = common::merge(&variables, &item_variables);
                    physical_list.push(*physical_item);
                }
                Ok((
                    Box::new(execution::Formula::In(physical_expr, physical_list)),
                    variables,
                ))
            }
            Formula::NotIn(expr, list) => {
                let (physical_expr, mut variables) = expr.physical(physical_plan_creator)?;
                let mut physical_list = Vec::new();
                for item in list {
                    let (physical_item, item_variables) = item.physical(physical_plan_creator)?;
                    variables = common::merge(&variables, &item_variables);
                    physical_list.push(*physical_item);
                }
                Ok((
                    Box::new(execution::Formula::NotIn(physical_expr, physical_list)),
                    variables,
                ))
            }
            Formula::InSubquery(expr, subquery) => {
                let (physical_expr, expr_variables) = expr.physical(physical_plan_creator)?;
                let (physical_sub, sub_variables) = subquery.physical(physical_plan_creator)?;
                let variables = common::merge(&expr_variables, &sub_variables);
                Ok((
                    Box::new(execution::Formula::InSubquery(physical_expr, physical_sub)),
                    variables,
                ))
            }
            Formula::NotInSubquery(expr, subquery) => {
                let (physical_expr, expr_variables) = expr.physical(physical_plan_creator)?;
                let (physical_sub, sub_variables) = subquery.physical(physical_plan_creator)?;
                let variables = common::merge(&expr_variables, &sub_variables);
                Ok((
                    Box::new(execution::Formula::NotInSubquery(physical_expr, physical_sub)),
                    variables,
                ))
            }
            Formula::Exists(subquery) => {
                let (physical_sub, sub_variables) = subquery.physical(physical_plan_creator)?;
                Ok((Box::new(execution::Formula::Exists(physical_sub)), sub_variables))
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PhysicalPlanCreator;

impl PhysicalPlanCreator {
    pub(crate) fn new() -> Self {
        PhysicalPlanCreator
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NamedAggregate {
    pub(crate) aggregate: Aggregate,
    pub(crate) name_opt: Option<String>,
}

impl NamedAggregate {
    pub(crate) fn new(aggregate: Aggregate, name_opt: Option<String>) -> Self {
        NamedAggregate { aggregate, name_opt }
    }

    pub(crate) fn physical(
        &self,
        physical_plan_creator: &mut PhysicalPlanCreator,
    ) -> PhysicalResult<(execution::NamedAggregate, common::Variables)> {
        let (physical_aggregate, expr_variables) = self.aggregate.physical(physical_plan_creator)?;
        Ok((
            execution::NamedAggregate::new(physical_aggregate, self.name_opt.clone()),
            expr_variables,
        ))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Aggregate {
    Avg(Named),
    Count(Named),
    First(Named),
    Last(Named),
    Max(Named),
    Min(Named),
    Sum(Named),
    CountDistinct(Named),
    SumDistinct(Named),
    AvgDistinct(Named),
    ApproxCountDistinct(Named),
    PercentileDisc(OrderedFloat<f64>, ast::PathExpr, Ordering),
    ApproxPercentile(OrderedFloat<f64>, ast::PathExpr, Ordering),
    GroupAs(Named),
}

impl Aggregate {
    pub(crate) fn physical(
        &self,
        physical_plan_creator: &mut PhysicalPlanCreator,
    ) -> PhysicalResult<(execution::Aggregate, common::Variables)> {
        match self {
            Aggregate::GroupAs(named) => {
                let mut variables = common::empty_variables();

                let physical_named = match named {
                    Named::Expression(expr, name) => {
                        let (physical_expr, expr_variables) = expr.physical(physical_plan_creator)?;
                        variables = common::merge(&variables, &expr_variables);
                        execution::Named::Expression(*physical_expr, name.clone())
                    }
                    Named::Star => {
                        unreachable!();
                    }
                };

                let group_as_aggregate = execution::GroupAsAggregate::new();
                let aggregate = execution::Aggregate::GroupAs(group_as_aggregate, physical_named);
                Ok((aggregate, variables))
            }
            Aggregate::Avg(named) => {
                let mut variables = common::empty_variables();

                let physical_named = match named {
                    Named::Expression(expr, name) => {
                        let (physical_expr, expr_variables) = expr.physical(physical_plan_creator)?;
                        variables = common::merge(&variables, &expr_variables);
                        execution::Named::Expression(*physical_expr, name.clone())
                    }
                    Named::Star => execution::Named::Star,
                };

                let avg_aggregate = execution::AvgAggregate::new();
                let aggregate = execution::Aggregate::Avg(avg_aggregate, physical_named);
                Ok((aggregate, variables))
            }
            Aggregate::Count(named) => {
                let mut variables = common::empty_variables();

                let physical_named = match named {
                    Named::Expression(expr, name) => {
                        let (physical_expr, expr_variables) = expr.physical(physical_plan_creator)?;
                        variables = common::merge(&variables, &expr_variables);
                        execution::Named::Expression(*physical_expr, name.clone())
                    }
                    Named::Star => execution::Named::Star,
                };

                let count_aggregate = execution::CountAggregate::new();
                let aggregate = execution::Aggregate::Count(count_aggregate, physical_named);
                Ok((aggregate, variables))
            }
            Aggregate::Sum(named) => {
                let mut variables = common::empty_variables();

                let physical_named = match named {
                    Named::Expression(expr, name) => {
                        let (physical_expr, expr_variables) = expr.physical(physical_plan_creator)?;
                        variables = common::merge(&variables, &expr_variables);
                        execution::Named::Expression(*physical_expr, name.clone())
                    }
                    Named::Star => execution::Named::Star,
                };

                let sum_aggregate = execution::SumAggregate::new();
                let aggregate = execution::Aggregate::Sum(sum_aggregate, physical_named);
                Ok((aggregate, variables))
            }
            Aggregate::First(named) => {
                let mut variables = common::empty_variables();

                let physical_named = match named {
                    Named::Expression(expr, name) => {
                        let (physical_expr, expr_variables) = expr.physical(physical_plan_creator)?;
                        variables = common::merge(&variables, &expr_variables);
                        execution::Named::Expression(*physical_expr, name.clone())
                    }
                    Named::Star => execution::Named::Star,
                };

                let first_aggregate = execution::FirstAggregate::new();
                let aggregate = execution::Aggregate::First(first_aggregate, physical_named);
                Ok((aggregate, variables))
            }
            Aggregate::Last(named) => {
                let mut variables = common::empty_variables();

                let physical_named = match named {
                    Named::Expression(expr, name) => {
                        let (physical_expr, expr_variables) = expr.physical(physical_plan_creator)?;
                        variables = common::merge(&variables, &expr_variables);
                        execution::Named::Expression(*physical_expr, name.clone())
                    }
                    Named::Star => execution::Named::Star,
                };

                let last_aggregate = execution::LastAggregate::new();
                let aggregate = execution::Aggregate::Last(last_aggregate, physical_named);
                Ok((aggregate, variables))
            }
            Aggregate::Min(named) => {
                let mut variables = common::empty_variables();

                let physical_named = match named {
                    Named::Expression(expr, name) => {
                        let (physical_expr, expr_variables) = expr.physical(physical_plan_creator)?;
                        variables = common::merge(&variables, &expr_variables);
                        execution::Named::Expression(*physical_expr, name.clone())
                    }
                    Named::Star => execution::Named::Star,
                };

                let min_aggregate = execution::MinAggregate::new();
                let aggregate = execution::Aggregate::Min(min_aggregate, physical_named);
                Ok((aggregate, variables))
            }
            Aggregate::Max(named) => {
                let mut variables = common::empty_variables();

                let physical_named = match named {
                    Named::Expression(expr, name) => {
                        let (physical_expr, expr_variables) = expr.physical(physical_plan_creator)?;
                        variables = common::merge(&variables, &expr_variables);
                        execution::Named::Expression(*physical_expr, name.clone())
                    }
                    Named::Star => execution::Named::Star,
                };

                let max_aggregate = execution::MaxAggregate::new();
                let aggregate = execution::Aggregate::Max(max_aggregate, physical_named);
                Ok((aggregate, variables))
            }
            Aggregate::ApproxCountDistinct(named) => {
                let mut variables = common::empty_variables();

                let physical_named = match named {
                    Named::Expression(expr, name) => {
                        let (physical_expr, expr_variables) = expr.physical(physical_plan_creator)?;
                        variables = common::merge(&variables, &expr_variables);
                        execution::Named::Expression(*physical_expr, name.clone())
                    }
                    Named::Star => execution::Named::Star,
                };

                let approx_count_distinct_aggregate = execution::ApproxCountDistinctAggregate::new();
                let aggregate =
                    execution::Aggregate::ApproxCountDistinct(approx_count_distinct_aggregate, physical_named);
                Ok((aggregate, variables))
            }
            Aggregate::CountDistinct(named) => {
                let mut variables = common::empty_variables();
                let physical_named = match named {
                    Named::Expression(expr, name) => {
                        let (physical_expr, expr_variables) = expr.physical(physical_plan_creator)?;
                        variables = common::merge(&variables, &expr_variables);
                        execution::Named::Expression(*physical_expr, name.clone())
                    }
                    Named::Star => execution::Named::Star,
                };
                Ok((
                    execution::Aggregate::CountDistinct(execution::CountDistinctAggregate::new(), physical_named),
                    variables,
                ))
            }
            Aggregate::SumDistinct(named) => {
                let mut variables = common::empty_variables();
                let physical_named = match named {
                    Named::Expression(expr, name) => {
                        let (physical_expr, expr_variables) = expr.physical(physical_plan_creator)?;
                        variables = common::merge(&variables, &expr_variables);
                        execution::Named::Expression(*physical_expr, name.clone())
                    }
                    Named::Star => execution::Named::Star,
                };
                Ok((
                    execution::Aggregate::SumDistinct(execution::SumDistinctAggregate::new(), physical_named),
                    variables,
                ))
            }
            Aggregate::AvgDistinct(named) => {
                let mut variables = common::empty_variables();
                let physical_named = match named {
                    Named::Expression(expr, name) => {
                        let (physical_expr, expr_variables) = expr.physical(physical_plan_creator)?;
                        variables = common::merge(&variables, &expr_variables);
                        execution::Named::Expression(*physical_expr, name.clone())
                    }
                    Named::Star => execution::Named::Star,
                };
                Ok((
                    execution::Aggregate::AvgDistinct(execution::AvgDistinctAggregate::new(), physical_named),
                    variables,
                ))
            }
            Aggregate::PercentileDisc(percentile, column_name, ordering) => {
                let variables = common::empty_variables();
                let physical_ordering = ordering.physical()?;

                let percentile_disc_aggregate = execution::PercentileDiscAggregate::new(*percentile, physical_ordering);
                let aggregate =
                    execution::Aggregate::PercentileDisc(percentile_disc_aggregate, column_name.unwrap_last());
                Ok((aggregate, variables))
            }
            Aggregate::ApproxPercentile(percentile, column_name, ordering) => {
                let variables = common::empty_variables();
                let physical_ordering = ordering.physical()?;

                let approx_percentile_aggregate =
                    execution::ApproxPercentileAggregate::new(*percentile, physical_ordering);
                let aggregate =
                    execution::Aggregate::ApproxPercentile(approx_percentile_aggregate, column_name.unwrap_last());
                Ok((aggregate, variables))
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Relation {
    Equal,
    NotEqual,
    MoreThan,
    LessThan,
    GreaterEqual,
    LessEqual,
}

impl Relation {
    pub(crate) fn physical(&self) -> PhysicalResult<execution::Relation> {
        match self {
            Relation::Equal => Ok(execution::Relation::Equal),
            Relation::NotEqual => Ok(execution::Relation::NotEqual),
            Relation::MoreThan => Ok(execution::Relation::MoreThan),
            Relation::LessThan => Ok(execution::Relation::LessThan),
            Relation::GreaterEqual => Ok(execution::Relation::GreaterEqual),
            Relation::LessEqual => Ok(execution::Relation::LessEqual),
        }
    }
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub(crate) enum Ordering {
    Asc,
    Desc,
}

impl Ordering {
    pub(crate) fn physical(&self) -> PhysicalResult<execution::Ordering> {
        match self {
            Ordering::Asc => Ok(execution::Ordering::Asc),
            Ordering::Desc => Ok(execution::Ordering::Desc),
        }
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::syntax::ast::{PathExpr, PathSegment};

    #[test]
    fn test_relation_gen_physical() {
        let rel = Relation::Equal;
        let ans = rel.physical().unwrap();
        let expected = execution::Relation::Equal;

        assert_eq!(expected, ans);
    }

    #[test]
    fn test_formula_gen_physical() {
        let formula = Formula::InfixOperator(
            LogicInfixOp::And,
            Box::new(Formula::Constant(true)),
            Box::new(Formula::Constant(false)),
        );
        let mut physical_plan_creator = PhysicalPlanCreator::new();
        let (physical_formula, variables) = formula.physical(&mut physical_plan_creator).unwrap();
        let expected_formula = execution::Formula::And(
            Box::new(execution::Formula::Constant(true)),
            Box::new(execution::Formula::Constant(false)),
        );

        let expected_variables = common::Variables::default();

        assert_eq!(expected_formula, *physical_formula);
        assert_eq!(expected_variables, variables);
    }

    #[test]
    fn test_expression_gen_physical() {
        let expr = Expression::Constant(common::Value::Int(1));
        let mut physical_plan_creator = PhysicalPlanCreator::new();
        let (physical_expr, variables) = expr.physical(&mut physical_plan_creator).unwrap();
        let expected_formula = execution::Expression::Constant(common::Value::Int(1));

        let expected_variables = common::Variables::default();
        assert_eq!(expected_formula, *physical_expr);
        assert_eq!(expected_variables, variables);
    }

    #[test]
    fn test_filter_with_map_gen_physical() {
        let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
        let path_expr_b = PathExpr::new(vec![PathSegment::AttrName("b".to_string())]);

        let filtered_formula = Formula::Predicate(
            Relation::Equal,
            Box::new(Expression::Variable(path_expr_a.clone())),
            Box::new(Expression::Constant(common::Value::Int(1))),
        );

        let path_expr = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
        let _binding = common::Binding {
            path_expr,
            name: "e".to_string(),
            idx_name: None,
            preserve_source: false,
        };

        let filter = Node::Filter(
            Box::new(filtered_formula),
            Box::new(Node::Map(
                vec![
                    Named::Expression(Expression::Variable(path_expr_a.clone()), Some("a".to_string())),
                    Named::Expression(Expression::Variable(path_expr_b.clone()), Some("b".to_string())),
                ],
                Box::new(Node::DataSource(
                    DataSource::Stdin("jsonl".to_string(), "it".to_string()),
                    vec![],
                )),
            )),
        );

        let mut physical_plan_creator = PhysicalPlanCreator::new();
        let (physical_formula, variables) = filter.physical(&mut physical_plan_creator).unwrap();

        let expected_filtered_formula = execution::Formula::Predicate(
            execution::Relation::Equal,
            Box::new(execution::Expression::Variable(path_expr_a.clone())),
            Box::new(execution::Expression::Constant(common::Value::Int(1))),
        );

        let path_expr = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
        let _binding = common::Binding {
            path_expr,
            name: "e".to_string(),
            idx_name: None,
            preserve_source: false,
        };
        let expected_source = execution::Node::Map(
            vec![
                execution::Named::Expression(
                    execution::Expression::Variable(path_expr_a.clone()),
                    Some("a".to_string()),
                ),
                execution::Named::Expression(
                    execution::Expression::Variable(path_expr_b.clone()),
                    Some("b".to_string()),
                ),
            ],
            Box::new(execution::Node::DataSource(
                DataSource::Stdin("jsonl".to_string(), "it".to_string()),
                vec![],
            )),
        );

        let expected_filter = execution::Node::Filter(Box::new(expected_source), Box::new(expected_filtered_formula));

        let expected_variables = common::Variables::default();

        assert_eq!(expected_filter, *physical_formula);
        assert_eq!(expected_variables, variables);
    }

    #[test]
    fn test_group_by_gen_physical() {
        let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
        let path_expr_b = PathExpr::new(vec![PathSegment::AttrName("b".to_string())]);

        let filtered_formula = Formula::Predicate(
            Relation::Equal,
            Box::new(Expression::Variable(path_expr_a.clone())),
            Box::new(Expression::Constant(common::Value::Int(1))),
        );

        let path_expr = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
        let _binding = common::Binding {
            path_expr,
            name: "e".to_string(),
            idx_name: None,
            preserve_source: false,
        };
        let filter = Node::Filter(
            Box::new(filtered_formula),
            Box::new(Node::Map(
                vec![
                    Named::Expression(Expression::Variable(path_expr_a.clone()), Some("a".to_string())),
                    Named::Expression(Expression::Variable(path_expr_b.clone()), Some("b".to_string())),
                ],
                Box::new(Node::DataSource(
                    DataSource::Stdin("jsonl".to_string(), "it".to_string()),
                    vec![],
                )),
            )),
        );

        let named_aggregates = vec![
            NamedAggregate::new(
                Aggregate::Avg(Named::Expression(
                    Expression::Variable(path_expr_a.clone()),
                    Some("a".to_string()),
                )),
                None,
            ),
            NamedAggregate::new(
                Aggregate::Count(Named::Expression(
                    Expression::Variable(path_expr_b.clone()),
                    Some("b".to_string()),
                )),
                None,
            ),
        ];

        let fields = vec![path_expr_b.clone()];
        let group_by = Node::GroupBy(fields, named_aggregates, Box::new(filter));

        let mut physical_plan_creator = PhysicalPlanCreator::new();
        let (physical_formula, variables) = group_by.physical(&mut physical_plan_creator).unwrap();

        let expected_filtered_formula = execution::Formula::Predicate(
            execution::Relation::Equal,
            Box::new(execution::Expression::Variable(path_expr_a.clone())),
            Box::new(execution::Expression::Constant(common::Value::Int(1))),
        );

        let path_expr = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
        let _binding = common::Binding {
            path_expr,
            name: "e".to_string(),
            idx_name: None,
            preserve_source: false,
        };

        let expected_source = execution::Node::Map(
            vec![
                execution::Named::Expression(
                    execution::Expression::Variable(path_expr_a.clone()),
                    Some("a".to_string()),
                ),
                execution::Named::Expression(
                    execution::Expression::Variable(path_expr_b.clone()),
                    Some("b".to_string()),
                ),
            ],
            Box::new(execution::Node::DataSource(
                DataSource::Stdin("jsonl".to_string(), "it".to_string()),
                vec![],
            )),
        );

        let expected_filter = execution::Node::Filter(Box::new(expected_source), Box::new(expected_filtered_formula));
        let expected_group_by = execution::Node::GroupBy(
            vec![path_expr_b.clone()],
            vec![
                execution::NamedAggregate::new(
                    execution::Aggregate::Avg(
                        execution::AvgAggregate::new(),
                        execution::Named::Expression(
                            execution::Expression::Variable(path_expr_a.clone()),
                            Some("a".to_string()),
                        ),
                    ),
                    None,
                ),
                execution::NamedAggregate::new(
                    execution::Aggregate::Count(
                        execution::CountAggregate::new(),
                        execution::Named::Expression(
                            execution::Expression::Variable(path_expr_b.clone()),
                            Some("b".to_string()),
                        ),
                    ),
                    None,
                ),
            ],
            Box::new(expected_filter),
        );

        let expected_variables = common::Variables::default();

        assert_eq!(expected_group_by, *physical_formula);
        assert_eq!(expected_variables, variables);
    }

    #[test]
    fn test_hash_join_physical() {
        let path_a = PathExpr::new(vec![PathSegment::AttrName("a_id".to_string())]);
        let path_b = PathExpr::new(vec![PathSegment::AttrName("b_id".to_string())]);

        let left = Node::DataSource(common::DataSource::Stdin("jsonl".to_string(), "a".to_string()), vec![]);
        let right = Node::DataSource(common::DataSource::Stdin("jsonl".to_string(), "b".to_string()), vec![]);

        let hash_join = Node::HashJoin {
            left: Box::new(left),
            right: Box::new(right),
            equi_keys: vec![(path_a.clone(), path_b.clone())],
            residual: None,
            join_type: LogicalJoinType::Inner,
        };

        let mut creator = PhysicalPlanCreator::new();
        let result = hash_join.physical(&mut creator);
        assert!(result.is_ok());
    }
}
