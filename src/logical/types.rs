//! The logical plan (`Node`, `Expression`, `Formula`) and its conversion into the physical
//! plan of `execution::types`. Literals become constants, so JSON fields cannot shadow them.

use crate::common::types as common;
use crate::common::types::{DataSource, VariableName};
use crate::execution::types as execution;
use crate::syntax::ast;
use crate::syntax::ast::PathExpr;
use ordered_float::OrderedFloat;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LogicalJoinType {
    Inner,
    Left,
    Right,
    Full,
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
    RightJoin(Box<Node>, Box<Node>, Box<Formula>), // left, right, ON condition (non-equi)
    FullJoin(Box<Node>, Box<Node>, Box<Formula>), // left, right, ON condition (non-equi)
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
    /// Apply `f` to every direct child [`Node`] of `self`, rebuilding `self` with the transformed
    /// children. Useful for bottom-up and top-down logical optimizer passes.
    pub(crate) fn map_children(self, mut f: impl FnMut(Node) -> Node) -> Node {
        match self {
            Node::DataSource(..) => self,
            Node::Filter(formula, source) => Node::Filter(formula, Box::new(f(*source))),
            Node::Map(named, source) => Node::Map(named, Box::new(f(*source))),
            Node::GroupBy(fields, aggs, source) => Node::GroupBy(fields, aggs, Box::new(f(*source))),
            Node::Limit(n, source) => Node::Limit(n, Box::new(f(*source))),
            Node::Offset(n, source) => Node::Offset(n, Box::new(f(*source))),
            Node::OrderBy(keys, dirs, source) => Node::OrderBy(keys, dirs, Box::new(f(*source))),
            Node::Distinct(source) => Node::Distinct(Box::new(f(*source))),
            Node::CrossJoin(left, right) => Node::CrossJoin(Box::new(f(*left)), Box::new(f(*right))),
            Node::LeftJoin(left, right, cond) => Node::LeftJoin(Box::new(f(*left)), Box::new(f(*right)), cond),
            Node::RightJoin(left, right, cond) => Node::RightJoin(Box::new(f(*left)), Box::new(f(*right)), cond),
            Node::FullJoin(left, right, cond) => Node::FullJoin(Box::new(f(*left)), Box::new(f(*right)), cond),
            Node::HashJoin {
                left,
                right,
                equi_keys,
                residual,
                join_type,
            } => Node::HashJoin {
                left: Box::new(f(*left)),
                right: Box::new(f(*right)),
                equi_keys,
                residual,
                join_type,
            },
            Node::Union(left, right) => Node::Union(Box::new(f(*left)), Box::new(f(*right))),
            Node::Intersect(left, right, all) => Node::Intersect(Box::new(f(*left)), Box::new(f(*right)), all),
            Node::Except(left, right, all) => Node::Except(Box::new(f(*left)), Box::new(f(*right)), all),
            Node::Alias(alias, preserve_bare, source) => Node::Alias(alias, preserve_bare, Box::new(f(*source))),
        }
    }

    /// Count logical plan nodes up to `cap`, stopping early so exponential CTE expansions
    /// can be rejected before cloning huge trees.
    pub(crate) fn node_count_capped(&self, cap: usize) -> usize {
        fn visit(node: &Node, acc: &mut usize, cap: usize) {
            if *acc >= cap {
                return;
            }
            *acc += 1;
            match node {
                Node::DataSource(..) => {}
                Node::Filter(_, child)
                | Node::Map(_, child)
                | Node::GroupBy(_, _, child)
                | Node::Limit(_, child)
                | Node::Offset(_, child)
                | Node::OrderBy(_, _, child)
                | Node::Distinct(child)
                | Node::Alias(_, _, child) => visit(child, acc, cap),
                Node::CrossJoin(l, r)
                | Node::LeftJoin(l, r, _)
                | Node::RightJoin(l, r, _)
                | Node::FullJoin(l, r, _)
                | Node::Union(l, r)
                | Node::Intersect(l, r, _)
                | Node::Except(l, r, _) => {
                    visit(l, acc, cap);
                    visit(r, acc, cap);
                }
                Node::HashJoin { left, right, .. } => {
                    visit(left, acc, cap);
                    visit(right, acc, cap);
                }
            }
        }
        let mut count = 0;
        visit(self, &mut count, cap);
        count
    }

    pub(crate) fn physical(&self) -> (Box<execution::Node>, common::Variables) {
        match self {
            Node::DataSource(data_source, bindings) => {
                let node = execution::Node::DataSource(data_source.clone(), bindings.clone());
                let variables = common::empty_variables();

                (Box::new(node), variables)
            }
            Node::Filter(formula, source) => {
                let (physical_formula, formula_variables) = formula.physical();
                let (child, child_variables) = source.physical();

                let return_variables = common::merge(&formula_variables, &child_variables);
                let filter = execution::Node::Filter(child, physical_formula);
                (Box::new(filter), return_variables)
            }
            Node::Map(expressions, source) => {
                let mut physical_expressions: Vec<execution::Named> = Vec::new();
                let mut total_expression_variables = common::empty_variables();

                for expression in expressions.iter() {
                    let (physical_expression, expression_variables) = expression.physical();
                    physical_expressions.push(*physical_expression);
                    total_expression_variables = common::merge(&total_expression_variables, &expression_variables);
                }

                let (child, child_variables) = source.physical();
                let return_variables = common::merge(&total_expression_variables, &child_variables);

                let node = execution::Node::Map(physical_expressions, child);

                (Box::new(node), return_variables)
            }
            Node::GroupBy(fields, named_aggregates, source) => {
                let mut variables = common::empty_variables();

                let mut physical_aggregates = Vec::new();
                for named_aggregate in named_aggregates.iter() {
                    let (physical_aggregate, aggregate_variables) = named_aggregate.physical();
                    variables = common::merge(&variables, &aggregate_variables);
                    physical_aggregates.push(physical_aggregate);
                }
                let (child, child_variables) = source.physical();
                let return_variables = common::merge(&variables, &child_variables);

                let node = execution::Node::GroupBy(fields.clone(), physical_aggregates, child);

                (Box::new(node), return_variables)
            }
            Node::Limit(row_count, source) => {
                let (child, child_variables) = source.physical();
                let node = execution::Node::Limit(*row_count, child);
                (Box::new(node), child_variables)
            }
            Node::Offset(row_count, source) => {
                let (child, child_variables) = source.physical();
                let node = execution::Node::Offset(*row_count, child);
                (Box::new(node), child_variables)
            }
            Node::OrderBy(column_names, orderings, source) => {
                let (child, child_variables) = source.physical();
                let physical_orderings: Vec<_> = orderings.iter().map(Ordering::physical).collect();
                let node = execution::Node::OrderBy(column_names.clone(), physical_orderings, child);
                (Box::new(node), child_variables)
            }
            Node::Distinct(source) => {
                let (child, child_variables) = source.physical();
                let node = execution::Node::Distinct(child);
                (Box::new(node), child_variables)
            }
            Node::CrossJoin(left, right) => {
                let (left_child, left_variables) = left.physical();
                let (right_child, right_variables) = right.physical();
                let return_variables = common::merge(&left_variables, &right_variables);
                let node = execution::Node::CrossJoin(left_child, right_child);
                (Box::new(node), return_variables)
            }
            Node::LeftJoin(left, right, condition) => {
                let (left_child, left_variables) = left.physical();
                let (right_child, right_variables) = right.physical();
                let (physical_condition, condition_variables) = condition.physical();
                let return_variables =
                    common::merge(&left_variables, &common::merge(&right_variables, &condition_variables));
                let node = execution::Node::LeftJoin(left_child, right_child, physical_condition);
                (Box::new(node), return_variables)
            }
            Node::RightJoin(left, right, condition) => {
                let (left_child, left_variables) = left.physical();
                let (right_child, right_variables) = right.physical();
                let (physical_condition, condition_variables) = condition.physical();
                let return_variables =
                    common::merge(&left_variables, &common::merge(&right_variables, &condition_variables));
                let node = execution::Node::RightJoin(left_child, right_child, physical_condition);
                (Box::new(node), return_variables)
            }
            Node::FullJoin(left, right, condition) => {
                let (left_child, left_variables) = left.physical();
                let (right_child, right_variables) = right.physical();
                let (physical_condition, condition_variables) = condition.physical();
                let return_variables =
                    common::merge(&left_variables, &common::merge(&right_variables, &condition_variables));
                let node = execution::Node::FullJoin(left_child, right_child, physical_condition);
                (Box::new(node), return_variables)
            }
            Node::HashJoin {
                left,
                right,
                equi_keys,
                residual,
                join_type,
            } => {
                let (left_child, left_variables) = left.physical();
                let (right_child, right_variables) = right.physical();
                let mut return_variables = common::merge(&left_variables, &right_variables);
                let physical_residual = match residual {
                    Some(r) => {
                        let (pr, rv) = r.physical();
                        return_variables = common::merge(&return_variables, &rv);
                        Some(pr)
                    }
                    None => None,
                };
                let exec_join_type = match join_type {
                    LogicalJoinType::Inner => execution::LogicalJoinType::Inner,
                    LogicalJoinType::Left => execution::LogicalJoinType::Left,
                    LogicalJoinType::Right => execution::LogicalJoinType::Right,
                    LogicalJoinType::Full => execution::LogicalJoinType::Full,
                };
                let node = execution::Node::HashJoin {
                    left: left_child,
                    right: right_child,
                    equi_keys: equi_keys.clone(),
                    residual: physical_residual,
                    join_type: exec_join_type,
                };
                (Box::new(node), return_variables)
            }
            Node::Union(left, right) => {
                let (left_child, left_variables) = left.physical();
                let (right_child, right_variables) = right.physical();
                let return_variables = common::merge(&left_variables, &right_variables);
                let node = execution::Node::Union(left_child, right_child);
                (Box::new(node), return_variables)
            }
            Node::Intersect(left, right, all) => {
                let (left_child, left_variables) = left.physical();
                let (right_child, right_variables) = right.physical();
                let return_variables = common::merge(&left_variables, &right_variables);
                let node = execution::Node::Intersect(left_child, right_child, *all);
                (Box::new(node), return_variables)
            }
            Node::Except(left, right, all) => {
                let (left_child, left_variables) = left.physical();
                let (right_child, right_variables) = right.physical();
                let return_variables = common::merge(&left_variables, &right_variables);
                let node = execution::Node::Except(left_child, right_child, *all);
                (Box::new(node), return_variables)
            }
            Node::Alias(alias, preserve_bare, source) => {
                let (child, child_variables) = source.physical();
                let node = execution::Node::Alias(alias.clone(), *preserve_bare, child);
                (Box::new(node), child_variables)
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Named {
    Expression(Expression, Option<VariableName>),
    Star,
    StarExcept(Vec<VariableName>),
    /// Qualified wildcard projection (`SELECT x.*` / `SELECT nested.*`, PartiQL §6.3.2):
    /// expands the object/table-scope value reached by `PathExpr` into output attributes.
    QualifiedStar(ast::PathExpr),
}

impl Named {
    /// Whether this projection item expands dynamically (`*`, `* EXCEPT (...)`, or `x.*`).
    #[inline]
    pub(crate) fn is_wildcard(&self) -> bool {
        matches!(self, Named::Star | Named::StarExcept(_) | Named::QualifiedStar(_))
    }

    pub(crate) fn physical(&self) -> (Box<execution::Named>, common::Variables) {
        match self {
            Named::Expression(expr, name) => {
                let (physical_expr, expr_variables) = expr.physical();
                (
                    Box::new(execution::Named::Expression(*physical_expr, name.clone())),
                    expr_variables,
                )
            }
            Named::Star => (Box::new(execution::Named::Star), common::empty_variables()),
            Named::StarExcept(excluded) => (
                Box::new(execution::Named::StarExcept(excluded.clone())),
                common::empty_variables(),
            ),
            Named::QualifiedStar(path) => (
                Box::new(execution::Named::QualifiedStar(path.clone())),
                common::empty_variables(),
            ),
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
    /// Non-correlated scalar subquery materialized to a single value.
    Subquery(Box<Node>),
    Coalesce(Vec<Expression>),
    NullIf(Box<Expression>, Box<Expression>),
}

impl Expression {
    pub(crate) fn physical(&self) -> (Box<execution::Expression>, common::Variables) {
        match self {
            Expression::Constant(value) => {
                // Literal values have no row name. Hoisting them as variables
                // lets JSON fields shadow literals and makes field pruning
                // mistake real source columns for constant bindings.
                (
                    Box::new(execution::Expression::Constant(value.clone())),
                    common::Variables::default(),
                )
            }
            Expression::Variable(name) => (
                Box::new(execution::Expression::Variable(name.clone())),
                common::empty_variables(),
            ),
            Expression::Logic(formula) => {
                let (expr, variables) = formula.physical();
                (Box::new(execution::Expression::Logic(expr)), variables)
            }
            Expression::Function(name, arguments) => {
                let mut physical_args = Vec::new();
                let mut variables = common::empty_variables();

                for arg in arguments.iter() {
                    let (physical_arg, physical_variables) = arg.physical();
                    physical_args.push(*physical_arg);
                    variables = common::merge(&variables, &physical_variables);
                }

                (
                    Box::new(execution::Expression::Function(
                        name.to_ascii_lowercase(),
                        physical_args,
                    )),
                    variables,
                )
            }
            Expression::Branch(branches, else_expr) => {
                let mut variables = common::empty_variables();
                let mut physical_branches = Vec::new();

                for (condition, then_expr) in branches {
                    let (condition_expr, condition_variables) = condition.physical();
                    variables = common::merge(&variables, &condition_variables);

                    let (then_expr, then_variables) = then_expr.physical();
                    variables = common::merge(&variables, &then_variables);

                    physical_branches.push((condition_expr, then_expr));
                }

                if let Some(e) = else_expr {
                    let (else_expr, else_variables) = e.physical();
                    variables = common::merge(&variables, &else_variables);
                    (
                        Box::new(execution::Expression::Branch(physical_branches, Some(else_expr))),
                        variables,
                    )
                } else {
                    (
                        Box::new(execution::Expression::Branch(physical_branches, None)),
                        variables,
                    )
                }
            }
            Expression::Cast(inner, cast_type) => {
                let (physical_inner, variables) = inner.physical();
                (
                    Box::new(execution::Expression::Cast(physical_inner, cast_type.clone())),
                    variables,
                )
            }
            Expression::Subquery(node) => {
                let (physical_node, node_variables) = node.physical();
                (Box::new(execution::Expression::Subquery(physical_node)), node_variables)
            }
            Expression::Coalesce(exprs) => {
                let mut physical_exprs = Vec::with_capacity(exprs.len());
                let mut variables = common::empty_variables();
                for expr in exprs {
                    let (physical_expr, expr_vars) = expr.physical();
                    physical_exprs.push(*physical_expr);
                    variables = common::merge(&variables, &expr_vars);
                }
                (Box::new(execution::Expression::Coalesce(physical_exprs)), variables)
            }
            Expression::NullIf(left, right) => {
                let (physical_left, left_vars) = left.physical();
                let (physical_right, right_vars) = right.physical();
                let variables = common::merge(&left_vars, &right_vars);
                (
                    Box::new(execution::Expression::NullIf(physical_left, physical_right)),
                    variables,
                )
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
    ILike(Box<Expression>, Box<Expression>),
    NotILike(Box<Expression>, Box<Expression>),
    In(Box<Expression>, Vec<Expression>),
    NotIn(Box<Expression>, Vec<Expression>),
    InSubquery(Box<Expression>, Box<Node>),
    NotInSubquery(Box<Expression>, Box<Node>),
    Exists(Box<Node>),
    Between {
        expr: Box<Expression>,
        lower: Box<Expression>,
        upper: Box<Expression>,
        negated: bool,
    },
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
    pub(crate) fn physical(&self) -> (Box<execution::Formula>, common::Variables) {
        match self {
            Formula::InfixOperator(op, left_formula, right_formula) => {
                let (left, left_variables) = left_formula.physical();
                let (right, right_variables) = right_formula.physical();
                let return_variables = common::merge(&left_variables, &right_variables);

                match op {
                    LogicInfixOp::And => (Box::new(execution::Formula::And(left, right)), return_variables),
                    LogicInfixOp::Or => (Box::new(execution::Formula::Or(left, right)), return_variables),
                }
            }
            Formula::PrefixOperator(op, child_formula) => match op {
                LogicPrefixOp::Not => {
                    let (child, child_variables) = child_formula.physical();
                    (Box::new(execution::Formula::Not(child)), child_variables)
                }
            },
            Formula::Constant(b) => (Box::new(execution::Formula::Constant(*b)), common::Variables::default()),
            Formula::Predicate(relation, left_expr, right_expr) => {
                let (left, left_variables) = left_expr.physical();
                let (right, right_variables) = right_expr.physical();
                let physical_relation = relation.physical();
                let return_variables = common::merge(&left_variables, &right_variables);
                (
                    Box::new(execution::Formula::Predicate(physical_relation, left, right)),
                    return_variables,
                )
            }
            Formula::IsNull(expr) => {
                let (physical_expr, variables) = expr.physical();
                (Box::new(execution::Formula::IsNull(physical_expr)), variables)
            }
            Formula::IsNotNull(expr) => {
                let (physical_expr, variables) = expr.physical();
                (Box::new(execution::Formula::IsNotNull(physical_expr)), variables)
            }
            Formula::IsMissing(expr) => {
                let (physical_expr, variables) = expr.physical();
                (Box::new(execution::Formula::IsMissing(physical_expr)), variables)
            }
            Formula::IsNotMissing(expr) => {
                let (physical_expr, variables) = expr.physical();
                (Box::new(execution::Formula::IsNotMissing(physical_expr)), variables)
            }
            Formula::ExpressionPredicate(expr) => {
                let (physical_expr, variables) = expr.physical();
                (
                    Box::new(execution::Formula::ExpressionPredicate(physical_expr)),
                    variables,
                )
            }
            Formula::Like(expr, pattern) => {
                let (physical_expr, expr_variables) = expr.physical();
                let (physical_pattern, pattern_variables) = pattern.physical();
                let return_variables = common::merge(&expr_variables, &pattern_variables);
                (
                    Box::new(execution::Formula::Like(physical_expr, physical_pattern)),
                    return_variables,
                )
            }
            Formula::NotLike(expr, pattern) => {
                let (physical_expr, expr_variables) = expr.physical();
                let (physical_pattern, pattern_variables) = pattern.physical();
                let return_variables = common::merge(&expr_variables, &pattern_variables);
                (
                    Box::new(execution::Formula::NotLike(physical_expr, physical_pattern)),
                    return_variables,
                )
            }
            Formula::ILike(expr, pattern) => {
                let (physical_expr, expr_variables) = expr.physical();
                let (physical_pattern, pattern_variables) = pattern.physical();
                let return_variables = common::merge(&expr_variables, &pattern_variables);
                (
                    Box::new(execution::Formula::ILike(physical_expr, physical_pattern)),
                    return_variables,
                )
            }
            Formula::NotILike(expr, pattern) => {
                let (physical_expr, expr_variables) = expr.physical();
                let (physical_pattern, pattern_variables) = pattern.physical();
                let return_variables = common::merge(&expr_variables, &pattern_variables);
                (
                    Box::new(execution::Formula::NotILike(physical_expr, physical_pattern)),
                    return_variables,
                )
            }
            Formula::In(expr, list) => {
                let (physical_expr, mut variables) = expr.physical();
                let mut physical_list = Vec::new();
                for item in list {
                    let (physical_item, item_variables) = item.physical();
                    variables = common::merge(&variables, &item_variables);
                    physical_list.push(*physical_item);
                }
                (
                    Box::new(execution::Formula::In(physical_expr, physical_list)),
                    variables,
                )
            }
            Formula::NotIn(expr, list) => {
                let (physical_expr, mut variables) = expr.physical();
                let mut physical_list = Vec::new();
                for item in list {
                    let (physical_item, item_variables) = item.physical();
                    variables = common::merge(&variables, &item_variables);
                    physical_list.push(*physical_item);
                }
                (
                    Box::new(execution::Formula::NotIn(physical_expr, physical_list)),
                    variables,
                )
            }
            Formula::InSubquery(expr, subquery) => {
                let (physical_expr, expr_variables) = expr.physical();
                let (physical_sub, sub_variables) = subquery.physical();
                let variables = common::merge(&expr_variables, &sub_variables);
                (
                    Box::new(execution::Formula::InSubquery(physical_expr, physical_sub)),
                    variables,
                )
            }
            Formula::NotInSubquery(expr, subquery) => {
                let (physical_expr, expr_variables) = expr.physical();
                let (physical_sub, sub_variables) = subquery.physical();
                let variables = common::merge(&expr_variables, &sub_variables);
                (
                    Box::new(execution::Formula::NotInSubquery(physical_expr, physical_sub)),
                    variables,
                )
            }
            Formula::Exists(subquery) => {
                let (physical_sub, sub_variables) = subquery.physical();
                (Box::new(execution::Formula::Exists(physical_sub)), sub_variables)
            }
            Formula::Between {
                expr,
                lower,
                upper,
                negated,
            } => {
                let (physical_expr, expr_vars) = expr.physical();
                let (physical_lower, lower_vars) = lower.physical();
                let (physical_upper, upper_vars) = upper.physical();
                let variables = common::merge(&common::merge(&expr_vars, &lower_vars), &upper_vars);
                (
                    Box::new(execution::Formula::Between {
                        expr: physical_expr,
                        lower: physical_lower,
                        upper: physical_upper,
                        negated: *negated,
                    }),
                    variables,
                )
            }
        }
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

    pub(crate) fn physical(&self) -> (execution::NamedAggregate, common::Variables) {
        let (physical_aggregate, expr_variables) = self.aggregate.physical();
        (
            execution::NamedAggregate::new(physical_aggregate, self.name_opt.clone()),
            expr_variables,
        )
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
    pub(crate) fn physical(&self) -> (execution::Aggregate, common::Variables) {
        match self {
            Aggregate::GroupAs(named) => {
                let (physical_named, variables) = named.physical();
                (
                    execution::Aggregate::GroupAs(execution::GroupAsAggregate::new(), *physical_named),
                    variables,
                )
            }
            Aggregate::Avg(named) => {
                let (physical_named, variables) = named.physical();
                (
                    execution::Aggregate::Avg(execution::AvgAggregate::new(), *physical_named),
                    variables,
                )
            }
            Aggregate::Count(named) => {
                let (physical_named, variables) = named.physical();
                (
                    execution::Aggregate::Count(execution::CountAggregate::new(), *physical_named),
                    variables,
                )
            }
            Aggregate::Sum(named) => {
                let (physical_named, variables) = named.physical();
                (
                    execution::Aggregate::Sum(execution::SumAggregate::new(), *physical_named),
                    variables,
                )
            }
            Aggregate::First(named) => {
                let (physical_named, variables) = named.physical();
                (
                    execution::Aggregate::First(execution::FirstAggregate::new(), *physical_named),
                    variables,
                )
            }
            Aggregate::Last(named) => {
                let (physical_named, variables) = named.physical();
                (
                    execution::Aggregate::Last(execution::LastAggregate::new(), *physical_named),
                    variables,
                )
            }
            Aggregate::Min(named) => {
                let (physical_named, variables) = named.physical();
                (
                    execution::Aggregate::Min(execution::MinAggregate::new(), *physical_named),
                    variables,
                )
            }
            Aggregate::Max(named) => {
                let (physical_named, variables) = named.physical();
                (
                    execution::Aggregate::Max(execution::MaxAggregate::new(), *physical_named),
                    variables,
                )
            }
            Aggregate::ApproxCountDistinct(named) => {
                let (physical_named, variables) = named.physical();
                (
                    execution::Aggregate::ApproxCountDistinct(
                        execution::ApproxCountDistinctAggregate::new(),
                        *physical_named,
                    ),
                    variables,
                )
            }
            Aggregate::CountDistinct(named) => {
                let (physical_named, variables) = named.physical();
                (
                    execution::Aggregate::CountDistinct(execution::CountDistinctAggregate::new(), *physical_named),
                    variables,
                )
            }
            Aggregate::SumDistinct(named) => {
                let (physical_named, variables) = named.physical();
                (
                    execution::Aggregate::SumDistinct(execution::SumDistinctAggregate::new(), *physical_named),
                    variables,
                )
            }
            Aggregate::AvgDistinct(named) => {
                let (physical_named, variables) = named.physical();
                (
                    execution::Aggregate::AvgDistinct(execution::AvgDistinctAggregate::new(), *physical_named),
                    variables,
                )
            }
            Aggregate::PercentileDisc(percentile, column_name, ordering) => {
                let physical_ordering = ordering.physical();
                let percentile_disc_aggregate = execution::PercentileDiscAggregate::new(*percentile, physical_ordering);
                (
                    execution::Aggregate::PercentileDisc(percentile_disc_aggregate, column_name.unwrap_last()),
                    common::empty_variables(),
                )
            }
            Aggregate::ApproxPercentile(percentile, column_name, ordering) => {
                let physical_ordering = ordering.physical();
                let approx_percentile_aggregate =
                    execution::ApproxPercentileAggregate::new(*percentile, physical_ordering);
                (
                    execution::Aggregate::ApproxPercentile(approx_percentile_aggregate, column_name.unwrap_last()),
                    common::empty_variables(),
                )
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
    pub(crate) fn physical(&self) -> execution::Relation {
        match self {
            Relation::Equal => execution::Relation::Equal,
            Relation::NotEqual => execution::Relation::NotEqual,
            Relation::MoreThan => execution::Relation::MoreThan,
            Relation::LessThan => execution::Relation::LessThan,
            Relation::GreaterEqual => execution::Relation::GreaterEqual,
            Relation::LessEqual => execution::Relation::LessEqual,
        }
    }
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub(crate) enum Ordering {
    Asc,
    Desc,
    AscNullsFirst,
    DescNullsLast,
}

impl Ordering {
    pub(crate) fn physical(&self) -> execution::Ordering {
        match self {
            Ordering::Asc => execution::Ordering::Asc,
            Ordering::Desc => execution::Ordering::Desc,
            Ordering::AscNullsFirst => execution::Ordering::AscNullsFirst,
            Ordering::DescNullsLast => execution::Ordering::DescNullsLast,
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
        let ans = rel.physical();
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
        let (physical_formula, variables) = formula.physical();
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
        let (physical_expr, variables) = expr.physical();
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

        let (physical_formula, variables) = filter.physical();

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

        let (physical_formula, variables) = group_by.physical();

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

        let (physical, _) = hash_join.physical();
        assert!(matches!(*physical, execution::Node::HashJoin { .. }));
    }
}
