//! The logical plan (`Node`, `Expression`, `Formula`) and its conversion into the physical
//! plan of `execution::types`. Literals become constants, so JSON fields cannot shadow them.

use crate::common::position::Position;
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
    Limit(u64, Box<Node>),
    Offset(u64, Box<Node>),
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
    Union(Box<Node>, Box<Node>, common::SetOpAlignment), // Concatenate two result sets
    Intersect(Box<Node>, Box<Node>, bool, common::SetOpAlignment), // Rows in both (bool = ALL)
    Except(Box<Node>, Box<Node>, bool, common::SetOpAlignment), // Rows in left not in right (bool = ALL)
    /// Wraps a non-DataSource subtree (e.g. a CTE) with a table alias scope
    /// `(alias, preserve_bare, allow_bare_alias)`.
    Alias(String, bool, bool, Box<Node>),
    /// Lateral unnest (`FROM t AS x, x.arr AS a [AT idx]` or `LEFT/INNER JOIN x.arr AS a ON ...`):
    /// evaluates `path` against each incoming row and emits one row per element (or a NULL-padded
    /// row when `left_outer` is true and no elements match).
    Unnest {
        path: ast::PathExpr,
        alias: String,
        idx_name: Option<String>,
        left_outer: bool,
        condition: Option<Box<Formula>>,
        source: Box<Node>,
    },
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
            Node::Union(left, right, align) => Node::Union(Box::new(f(*left)), Box::new(f(*right)), align),
            Node::Intersect(left, right, all, align) => {
                Node::Intersect(Box::new(f(*left)), Box::new(f(*right)), all, align)
            }
            Node::Except(left, right, all, align) => Node::Except(Box::new(f(*left)), Box::new(f(*right)), all, align),
            Node::Alias(alias, preserve_bare, allow_bare_alias, source) => {
                Node::Alias(alias, preserve_bare, allow_bare_alias, Box::new(f(*source)))
            }
            Node::Unnest {
                path,
                alias,
                idx_name,
                left_outer,
                condition,
                source,
            } => Node::Unnest {
                path,
                alias,
                idx_name,
                left_outer,
                condition,
                source: Box::new(f(*source)),
            },
        }
    }

    /// Count logical plan nodes up to `cap`, stopping early and traversing iteratively so
    /// exponential or deeply chained CTE expansions cannot OOM or overflow the stack.
    pub(crate) fn node_count_capped(&self, cap: usize) -> usize {
        let mut count = 0usize;
        let mut stack = vec![self];
        while let Some(node) = stack.pop() {
            if count >= cap {
                break;
            }
            count += 1;
            match node {
                Node::DataSource(..) => {}
                Node::Filter(_, child)
                | Node::Map(_, child)
                | Node::GroupBy(_, _, child)
                | Node::Limit(_, child)
                | Node::Offset(_, child)
                | Node::OrderBy(_, _, child)
                | Node::Distinct(child)
                | Node::Alias(_, _, _, child)
                | Node::Unnest { source: child, .. } => stack.push(child),
                Node::CrossJoin(l, r)
                | Node::LeftJoin(l, r, _)
                | Node::RightJoin(l, r, _)
                | Node::FullJoin(l, r, _)
                | Node::Union(l, r, _)
                | Node::Intersect(l, r, _, _)
                | Node::Except(l, r, _, _) => {
                    stack.push(r);
                    stack.push(l);
                }
                Node::HashJoin { left, right, .. } => {
                    stack.push(right);
                    stack.push(left);
                }
            }
        }
        count
    }

    /// Measure maximum plan depth up to `cap` iteratively so deeply chained CTEs can be rejected
    /// before recursive optimization, cloning, physical lowering, or drop.
    pub(crate) fn depth_capped(&self, cap: usize) -> usize {
        let mut max_depth = 0usize;
        let mut stack = vec![(self, 1usize)];
        while let Some((node, depth)) = stack.pop() {
            if depth > max_depth {
                max_depth = depth;
                if max_depth >= cap {
                    return cap;
                }
            }
            let next = depth + 1;
            match node {
                Node::DataSource(..) => {}
                Node::Filter(_, child)
                | Node::Map(_, child)
                | Node::GroupBy(_, _, child)
                | Node::Limit(_, child)
                | Node::Offset(_, child)
                | Node::OrderBy(_, _, child)
                | Node::Distinct(child)
                | Node::Alias(_, _, _, child)
                | Node::Unnest { source: child, .. } => stack.push((child, next)),
                Node::CrossJoin(l, r)
                | Node::LeftJoin(l, r, _)
                | Node::RightJoin(l, r, _)
                | Node::FullJoin(l, r, _)
                | Node::Union(l, r, _)
                | Node::Intersect(l, r, _, _)
                | Node::Except(l, r, _, _) => {
                    stack.push((r, next));
                    stack.push((l, next));
                }
                Node::HashJoin { left, right, .. } => {
                    stack.push((right, next));
                    stack.push((left, next));
                }
            }
        }
        max_depth
    }

    pub(crate) fn physical(&self) -> Box<execution::Node> {
        match self {
            Node::DataSource(data_source, bindings) => {
                Box::new(execution::Node::DataSource(data_source.clone(), bindings.clone()))
            }
            Node::Filter(formula, source) => Box::new(execution::Node::Filter(source.physical(), formula.physical())),
            Node::Map(expressions, source) => {
                let physical_expressions = expressions.iter().map(|e| *e.physical()).collect();
                Box::new(execution::Node::Map(physical_expressions, source.physical()))
            }
            Node::GroupBy(fields, named_aggregates, source) => {
                let physical_aggregates = named_aggregates.iter().map(NamedAggregate::physical).collect();
                Box::new(execution::Node::GroupBy(
                    fields.clone(),
                    physical_aggregates,
                    source.physical(),
                ))
            }
            Node::Limit(row_count, source) => Box::new(execution::Node::Limit(*row_count, source.physical())),
            Node::Offset(row_count, source) => Box::new(execution::Node::Offset(*row_count, source.physical())),
            Node::OrderBy(column_names, orderings, source) => {
                let physical_orderings: Vec<_> = orderings.iter().map(Ordering::physical).collect();
                Box::new(execution::Node::OrderBy(
                    column_names.clone(),
                    physical_orderings,
                    source.physical(),
                ))
            }
            Node::Distinct(source) => Box::new(execution::Node::Distinct(source.physical())),
            Node::CrossJoin(left, right) => Box::new(execution::Node::CrossJoin(left.physical(), right.physical())),
            Node::LeftJoin(left, right, condition) => Box::new(execution::Node::LeftJoin(
                left.physical(),
                right.physical(),
                condition.physical(),
            )),
            Node::RightJoin(left, right, condition) => Box::new(execution::Node::RightJoin(
                left.physical(),
                right.physical(),
                condition.physical(),
            )),
            Node::FullJoin(left, right, condition) => Box::new(execution::Node::FullJoin(
                left.physical(),
                right.physical(),
                condition.physical(),
            )),
            Node::HashJoin {
                left,
                right,
                equi_keys,
                residual,
                join_type,
            } => {
                let exec_join_type = match join_type {
                    LogicalJoinType::Inner => execution::LogicalJoinType::Inner,
                    LogicalJoinType::Left => execution::LogicalJoinType::Left,
                    LogicalJoinType::Right => execution::LogicalJoinType::Right,
                    LogicalJoinType::Full => execution::LogicalJoinType::Full,
                };
                Box::new(execution::Node::HashJoin {
                    left: left.physical(),
                    right: right.physical(),
                    equi_keys: equi_keys.clone(),
                    residual: residual.as_deref().map(Formula::physical),
                    join_type: exec_join_type,
                })
            }
            Node::Union(left, right, align) => {
                Box::new(execution::Node::Union(left.physical(), right.physical(), align.clone()))
            }
            Node::Intersect(left, right, all, align) => Box::new(execution::Node::Intersect(
                left.physical(),
                right.physical(),
                *all,
                align.clone(),
            )),
            Node::Except(left, right, all, align) => Box::new(execution::Node::Except(
                left.physical(),
                right.physical(),
                *all,
                align.clone(),
            )),
            Node::Alias(alias, preserve_bare, allow_bare_alias, source) => Box::new(execution::Node::Alias(
                alias.clone(),
                *preserve_bare,
                *allow_bare_alias,
                source.physical(),
            )),
            Node::Unnest {
                path,
                alias,
                idx_name,
                left_outer,
                condition,
                source,
            } => Box::new(execution::Node::Unnest {
                path: path.clone(),
                alias: alias.clone(),
                idx_name: idx_name.clone(),
                left_outer: *left_outer,
                condition: condition.as_deref().map(Formula::physical),
                source: source.physical(),
            }),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Named {
    Expression(Expression, Option<VariableName>),
    Star,
    /// Evaluates `Expression` and stores it into `Record::hidden` (out-of-band from user columns)
    /// under `VariableName`, queried strictly via [`ast::PathSegment::Hidden`] so arbitrary user
    /// JSON keys (including `\u0000`) can never be overwritten or deleted.
    Hidden(Expression, VariableName),
    /// Removes planner-synthesized hidden keys from `Record::hidden` while leaving user columns
    /// and `Record::slot_group` completely untouched.
    DropHidden(Vec<VariableName>),
    /// Qualified wildcard projection (`SELECT x.*` / `SELECT nested.*`, PartiQL §6.3.2):
    /// expands the object/table-scope value reached by `PathExpr` into output attributes.
    QualifiedStar(ast::PathExpr),
    /// Stamps planner-synthesized internal slot group provenance onto every record emitted by a
    /// duplicate-alias set-operation branch before it enters a dynamic set operation.
    TagSlotGroup(common::SlotGroupId),
    /// Collapses planner-synthesized internal set-operation slots back to their logical column
    /// names (last occurrence wins) ONLY on records stamped with a matching [`common::SlotGroupId`]
    /// — leaving user records and aligned rows completely untouched.
    CollapseSlots(Vec<common::SlotCollapseRule>),
}

impl Named {
    /// Whether this projection item is a wildcard expansion or internal metadata directive rather
    /// than a plain [`Named::Expression`] (i.e. `*`, `x.*`, `Hidden`, `DropHidden`, `TagSlotGroup`,
    /// or `CollapseSlots`).
    #[inline]
    pub(crate) fn is_non_expression(&self) -> bool {
        !matches!(self, Named::Expression(..))
    }

    pub(crate) fn physical(&self) -> Box<execution::Named> {
        match self {
            Named::Expression(expr, name) => Box::new(execution::Named::Expression(*expr.physical(), name.clone())),
            Named::Star => Box::new(execution::Named::Star),
            Named::Hidden(expr, name) => Box::new(execution::Named::Hidden(*expr.physical(), name.clone())),
            Named::DropHidden(names) => Box::new(execution::Named::DropHidden(names.clone())),
            Named::QualifiedStar(path) => Box::new(execution::Named::QualifiedStar(path.clone())),
            Named::TagSlotGroup(group_id) => Box::new(execution::Named::TagSlotGroup(*group_id)),
            Named::CollapseSlots(rules) => Box::new(execution::Named::CollapseSlots(rules.clone())),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Expression {
    Constant(common::Value),
    Variable(ast::PathExpr),
    Logic(Box<Formula>),
    Function(String, Vec<Named>, Position),
    Branch(Vec<(Box<Formula>, Box<Expression>)>, Option<Box<Expression>>),
    Cast(Box<Expression>, ast::CastType, Position),
    /// Non-correlated scalar subquery materialized to a single value.
    Subquery(Box<Node>, Position),
    Coalesce(Vec<Expression>),
    NullIf(Box<Expression>, Box<Expression>),
    SimpleCase {
        operand: Box<Expression>,
        branches: Vec<(Expression, Expression)>,
        else_expr: Option<Box<Expression>>,
    },
}

impl Expression {
    pub(crate) fn physical(&self) -> Box<execution::Expression> {
        match self {
            Expression::Constant(value) => Box::new(execution::Expression::Constant(value.clone())),
            Expression::Variable(name) => Box::new(execution::Expression::Variable(name.clone())),
            Expression::Logic(formula) => Box::new(execution::Expression::Logic(formula.physical())),
            Expression::Function(name, arguments, position) => {
                let physical_args = arguments.iter().map(|a| *a.physical()).collect();
                Box::new(execution::Expression::Function(
                    name.to_ascii_lowercase(),
                    physical_args,
                    *position,
                ))
            }
            Expression::Branch(branches, else_expr) => {
                let physical_branches = branches
                    .iter()
                    .map(|(cond, then_expr)| (cond.physical(), then_expr.physical()))
                    .collect();
                Box::new(execution::Expression::Branch(
                    physical_branches,
                    else_expr.as_deref().map(Expression::physical),
                ))
            }
            Expression::Cast(inner, cast_type, position) => Box::new(execution::Expression::Cast(
                inner.physical(),
                cast_type.clone(),
                *position,
            )),
            Expression::Subquery(node, position) => {
                Box::new(execution::Expression::Subquery(node.physical(), *position))
            }
            Expression::Coalesce(exprs) => {
                let physical_exprs = exprs.iter().map(|e| *e.physical()).collect();
                Box::new(execution::Expression::Coalesce(physical_exprs))
            }
            Expression::NullIf(left, right) => {
                Box::new(execution::Expression::NullIf(left.physical(), right.physical()))
            }
            Expression::SimpleCase {
                operand,
                branches,
                else_expr,
            } => Box::new(execution::Expression::SimpleCase {
                operand: operand.physical(),
                branches: branches.iter().map(|(w, t)| (*w.physical(), *t.physical())).collect(),
                else_expr: else_expr.as_deref().map(Expression::physical),
            }),
        }
    }

    /// Rebuild `self` by applying `f` to every direct child [`Expression`] (including expressions
    /// inside nested [`Formula`]s and [`Named`] arguments), without descending into scalar/IN/
    /// EXISTS subqueries (which own independent scopes).
    pub(crate) fn map_children(self, f: &mut impl FnMut(Expression) -> Expression) -> Expression {
        match self {
            Expression::Constant(_) | Expression::Variable(_) | Expression::Subquery(_, _) => self,
            Expression::Logic(formula) => Expression::Logic(Box::new(formula.map_exprs(f))),
            Expression::Function(name, args, position) => Expression::Function(
                name,
                args.into_iter()
                    .map(|arg| match arg {
                        Named::Expression(e, alias) => Named::Expression(f(e), alias),
                        Named::Hidden(e, hidden_name) => Named::Hidden(f(e), hidden_name),
                        other => other,
                    })
                    .collect(),
                position,
            ),
            Expression::Branch(branches, otherwise) => Expression::Branch(
                branches
                    .into_iter()
                    .map(|(cond, val)| (Box::new(cond.map_exprs(f)), Box::new(f(*val))))
                    .collect(),
                otherwise.map(|e| Box::new(f(*e))),
            ),
            Expression::Cast(inner, ty, position) => Expression::Cast(Box::new(f(*inner)), ty, position),
            Expression::Coalesce(exprs) => Expression::Coalesce(exprs.into_iter().map(&mut *f).collect()),
            Expression::NullIf(l, r) => Expression::NullIf(Box::new(f(*l)), Box::new(f(*r))),
            Expression::SimpleCase {
                operand,
                branches,
                else_expr,
            } => Expression::SimpleCase {
                operand: Box::new(f(*operand)),
                branches: branches.into_iter().map(|(w, t)| (f(w), f(t))).collect(),
                else_expr: else_expr.map(|e| Box::new(f(*e))),
            },
        }
    }

    /// Whether repeated evaluation of `self` on the same row is guaranteed to yield the same value.
    /// Scalar calls check `registry.is_deterministic`; scalar subqueries return `false` conservatively.
    pub(crate) fn is_deterministic(&self, registry: &crate::functions::FunctionRegistry) -> bool {
        match self {
            Expression::Constant(_) | Expression::Variable(_) => true,
            Expression::Subquery(_, _) => false,
            Expression::Logic(formula) => formula.is_deterministic(registry),
            Expression::Function(name, args, _) => {
                registry.is_deterministic(name)
                    && args.iter().all(|arg| match arg {
                        Named::Expression(e, _) | Named::Hidden(e, _) => e.is_deterministic(registry),
                        Named::Star
                        | Named::DropHidden(_)
                        | Named::QualifiedStar(_)
                        | Named::TagSlotGroup(_)
                        | Named::CollapseSlots(_) => true,
                    })
            }
            Expression::Branch(branches, otherwise) => {
                branches
                    .iter()
                    .all(|(cond, val)| cond.is_deterministic(registry) && val.is_deterministic(registry))
                    && otherwise.as_deref().is_none_or(|e| e.is_deterministic(registry))
            }
            Expression::Cast(inner, _, _) => inner.is_deterministic(registry),
            Expression::Coalesce(exprs) => exprs.iter().all(|e| e.is_deterministic(registry)),
            Expression::NullIf(l, r) => l.is_deterministic(registry) && r.is_deterministic(registry),
            Expression::SimpleCase {
                operand,
                branches,
                else_expr,
            } => {
                operand.is_deterministic(registry)
                    && branches
                        .iter()
                        .all(|(w, t)| w.is_deterministic(registry) && t.is_deterministic(registry))
                    && else_expr.as_deref().is_none_or(|e| e.is_deterministic(registry))
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Formula {
    InfixOperator(LogicInfixOp, Box<Formula>, Box<Formula>),
    PrefixOperator(LogicPrefixOp, Box<Formula>),
    Constant(bool),
    Predicate(Relation, Box<Expression>, Box<Expression>, Position),
    IsNull(Box<Expression>),
    IsNotNull(Box<Expression>),
    IsMissing(Box<Expression>),
    IsNotMissing(Box<Expression>),
    ExpressionPredicate(Box<Expression>),
    Like(Box<Expression>, Box<Expression>, Position),
    NotLike(Box<Expression>, Box<Expression>, Position),
    ILike(Box<Expression>, Box<Expression>, Position),
    NotILike(Box<Expression>, Box<Expression>, Position),
    In(Box<Expression>, Vec<Expression>),
    NotIn(Box<Expression>, Vec<Expression>),
    InSubquery(Box<Expression>, Box<Node>, Position),
    NotInSubquery(Box<Expression>, Box<Node>, Position),
    Exists(Box<Node>),
    Between {
        expr: Box<Expression>,
        lower: Box<Expression>,
        upper: Box<Expression>,
        negated: bool,
        position: Position,
    },
    /// True iff the current record's out-of-band `slot_group` equals this [`common::SlotGroupId`].
    SlotGroupIs(common::SlotGroupId),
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
    pub(crate) fn physical(&self) -> Box<execution::Formula> {
        match self {
            Formula::InfixOperator(LogicInfixOp::And, l, r) => {
                Box::new(execution::Formula::And(l.physical(), r.physical()))
            }
            Formula::InfixOperator(LogicInfixOp::Or, l, r) => {
                Box::new(execution::Formula::Or(l.physical(), r.physical()))
            }
            Formula::PrefixOperator(LogicPrefixOp::Not, child) => Box::new(execution::Formula::Not(child.physical())),
            Formula::Constant(b) => Box::new(execution::Formula::Constant(*b)),
            Formula::Predicate(relation, left_expr, right_expr, position) => Box::new(execution::Formula::Predicate(
                relation.physical(),
                left_expr.physical(),
                right_expr.physical(),
                *position,
            )),
            Formula::IsNull(expr) => Box::new(execution::Formula::IsNull(expr.physical())),
            Formula::IsNotNull(expr) => Box::new(execution::Formula::IsNotNull(expr.physical())),
            Formula::IsMissing(expr) => Box::new(execution::Formula::IsMissing(expr.physical())),
            Formula::IsNotMissing(expr) => Box::new(execution::Formula::IsNotMissing(expr.physical())),
            Formula::ExpressionPredicate(expr) => Box::new(execution::Formula::ExpressionPredicate(expr.physical())),
            Formula::Like(expr, pattern, position) => {
                Box::new(execution::Formula::Like(expr.physical(), pattern.physical(), *position))
            }
            Formula::NotLike(expr, pattern, position) => Box::new(execution::Formula::NotLike(
                expr.physical(),
                pattern.physical(),
                *position,
            )),
            Formula::ILike(expr, pattern, position) => Box::new(execution::Formula::ILike(
                expr.physical(),
                pattern.physical(),
                *position,
            )),
            Formula::NotILike(expr, pattern, position) => Box::new(execution::Formula::NotILike(
                expr.physical(),
                pattern.physical(),
                *position,
            )),
            Formula::In(expr, list) => Box::new(execution::Formula::In(
                expr.physical(),
                list.iter().map(|item| *item.physical()).collect(),
            )),
            Formula::NotIn(expr, list) => Box::new(execution::Formula::NotIn(
                expr.physical(),
                list.iter().map(|item| *item.physical()).collect(),
            )),
            Formula::InSubquery(expr, subquery, position) => Box::new(execution::Formula::InSubquery(
                expr.physical(),
                subquery.physical(),
                *position,
            )),
            Formula::NotInSubquery(expr, subquery, position) => Box::new(execution::Formula::NotInSubquery(
                expr.physical(),
                subquery.physical(),
                *position,
            )),
            Formula::Exists(subquery) => Box::new(execution::Formula::Exists(subquery.physical())),
            Formula::Between {
                expr,
                lower,
                upper,
                negated,
                position,
            } => Box::new(execution::Formula::Between {
                expr: expr.physical(),
                lower: lower.physical(),
                upper: upper.physical(),
                negated: *negated,
                position: *position,
            }),
            Formula::SlotGroupIs(gid) => Box::new(execution::Formula::SlotGroupIs(*gid)),
        }
    }

    /// Rebuild `self` by applying `f` to every [`Expression`] reachable inside this formula
    /// (without descending into subqueries).
    /// Whether repeated evaluation of `self` on the same row is guaranteed to yield the same result.
    pub(crate) fn is_deterministic(&self, registry: &crate::functions::FunctionRegistry) -> bool {
        match self {
            Formula::Constant(_) | Formula::SlotGroupIs(_) => true,
            Formula::InSubquery(_, _, _) | Formula::NotInSubquery(_, _, _) | Formula::Exists(_) => false,
            Formula::InfixOperator(_, l, r) => l.is_deterministic(registry) && r.is_deterministic(registry),
            Formula::PrefixOperator(_, inner) => inner.is_deterministic(registry),
            Formula::Predicate(_, l, r, _)
            | Formula::Like(l, r, _)
            | Formula::NotLike(l, r, _)
            | Formula::ILike(l, r, _)
            | Formula::NotILike(l, r, _) => l.is_deterministic(registry) && r.is_deterministic(registry),
            Formula::IsNull(e)
            | Formula::IsNotNull(e)
            | Formula::IsMissing(e)
            | Formula::IsNotMissing(e)
            | Formula::ExpressionPredicate(e) => e.is_deterministic(registry),
            Formula::In(e, list) | Formula::NotIn(e, list) => {
                e.is_deterministic(registry) && list.iter().all(|item| item.is_deterministic(registry))
            }
            Formula::Between { expr, lower, upper, .. } => {
                expr.is_deterministic(registry) && lower.is_deterministic(registry) && upper.is_deterministic(registry)
            }
        }
    }

    pub(crate) fn map_exprs(self, f: &mut impl FnMut(Expression) -> Expression) -> Formula {
        match self {
            Formula::InfixOperator(op, l, r) => {
                Formula::InfixOperator(op, Box::new(l.map_exprs(f)), Box::new(r.map_exprs(f)))
            }
            Formula::PrefixOperator(op, inner) => Formula::PrefixOperator(op, Box::new(inner.map_exprs(f))),
            Formula::Predicate(rel, l, r, position) => {
                Formula::Predicate(rel, Box::new(f(*l)), Box::new(f(*r)), position)
            }
            Formula::IsNull(e) => Formula::IsNull(Box::new(f(*e))),
            Formula::IsNotNull(e) => Formula::IsNotNull(Box::new(f(*e))),
            Formula::IsMissing(e) => Formula::IsMissing(Box::new(f(*e))),
            Formula::IsNotMissing(e) => Formula::IsNotMissing(Box::new(f(*e))),
            Formula::ExpressionPredicate(e) => Formula::ExpressionPredicate(Box::new(f(*e))),
            Formula::Like(e, p, position) => Formula::Like(Box::new(f(*e)), Box::new(f(*p)), position),
            Formula::NotLike(e, p, position) => Formula::NotLike(Box::new(f(*e)), Box::new(f(*p)), position),
            Formula::ILike(e, p, position) => Formula::ILike(Box::new(f(*e)), Box::new(f(*p)), position),
            Formula::NotILike(e, p, position) => Formula::NotILike(Box::new(f(*e)), Box::new(f(*p)), position),
            Formula::In(e, list) => Formula::In(Box::new(f(*e)), list.into_iter().map(&mut *f).collect()),
            Formula::NotIn(e, list) => Formula::NotIn(Box::new(f(*e)), list.into_iter().map(&mut *f).collect()),
            Formula::InSubquery(e, sub, position) => Formula::InSubquery(Box::new(f(*e)), sub, position),
            Formula::NotInSubquery(e, sub, position) => Formula::NotInSubquery(Box::new(f(*e)), sub, position),
            Formula::Between {
                expr,
                lower,
                upper,
                negated,
                position,
            } => Formula::Between {
                expr: Box::new(f(*expr)),
                lower: Box::new(f(*lower)),
                upper: Box::new(f(*upper)),
                negated,
                position,
            },
            other @ (Formula::Constant(_) | Formula::Exists(_) | Formula::SlotGroupIs(_)) => other,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NamedAggregate {
    pub(crate) aggregate: Aggregate,
    pub(crate) name_opt: Option<String>,
    pub(crate) position: Position,
}

impl NamedAggregate {
    pub(crate) fn new(aggregate: Aggregate, name_opt: Option<String>) -> Self {
        NamedAggregate {
            aggregate,
            name_opt,
            position: Position::UNKNOWN,
        }
    }

    /// This aggregate as the query writes it at `position`.
    pub(crate) fn at(self, position: Position) -> Self {
        NamedAggregate { position, ..self }
    }

    pub(crate) fn physical(&self) -> execution::NamedAggregate {
        execution::NamedAggregate::new(self.aggregate.physical(), self.name_opt.clone()).at(self.position)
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
    PercentileDisc(OrderedFloat<f64>, Expression, Ordering),
    ApproxPercentile(OrderedFloat<f64>, Expression, Ordering),
    GroupAs(Named),
}

impl Aggregate {
    pub(crate) fn physical(&self) -> execution::Aggregate {
        match self {
            Aggregate::GroupAs(named) => {
                execution::Aggregate::GroupAs(execution::GroupAsAggregate::new(), *named.physical())
            }
            Aggregate::Avg(named) => execution::Aggregate::Avg(execution::AvgAggregate::new(), *named.physical()),
            Aggregate::Count(named) => execution::Aggregate::Count(execution::CountAggregate::new(), *named.physical()),
            Aggregate::Sum(named) => execution::Aggregate::Sum(execution::SumAggregate::new(), *named.physical()),
            Aggregate::First(named) => execution::Aggregate::First(execution::FirstAggregate::new(), *named.physical()),
            Aggregate::Last(named) => execution::Aggregate::Last(execution::LastAggregate::new(), *named.physical()),
            Aggregate::Min(named) => execution::Aggregate::Min(execution::MinAggregate::new(), *named.physical()),
            Aggregate::Max(named) => execution::Aggregate::Max(execution::MaxAggregate::new(), *named.physical()),
            Aggregate::ApproxCountDistinct(named) => execution::Aggregate::ApproxCountDistinct(
                execution::ApproxCountDistinctAggregate::new(),
                *named.physical(),
            ),
            Aggregate::CountDistinct(named) => {
                execution::Aggregate::CountDistinct(execution::CountDistinctAggregate::new(), *named.physical())
            }
            Aggregate::SumDistinct(named) => {
                execution::Aggregate::SumDistinct(execution::SumDistinctAggregate::new(), *named.physical())
            }
            Aggregate::AvgDistinct(named) => {
                execution::Aggregate::AvgDistinct(execution::AvgDistinctAggregate::new(), *named.physical())
            }
            Aggregate::PercentileDisc(percentile, expr, ordering) => {
                let Expression::Variable(column_name) = expr else {
                    unreachable!("aggregate_input binds non-variable percentile expressions before physical lowering");
                };
                execution::Aggregate::PercentileDisc(
                    execution::PercentileDiscAggregate::new(*percentile, ordering.physical()),
                    column_name.unwrap_last(),
                )
            }
            Aggregate::ApproxPercentile(percentile, expr, ordering) => {
                let Expression::Variable(column_name) = expr else {
                    unreachable!("aggregate_input binds non-variable percentile expressions before physical lowering");
                };
                execution::Aggregate::ApproxPercentile(
                    execution::ApproxPercentileAggregate::new(*percentile, ordering.physical()),
                    column_name.unwrap_last(),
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
        let physical_formula = formula.physical();
        let expected_formula = execution::Formula::And(
            Box::new(execution::Formula::Constant(true)),
            Box::new(execution::Formula::Constant(false)),
        );

        assert_eq!(expected_formula, *physical_formula);
    }

    #[test]
    fn test_expression_gen_physical() {
        let expr = Expression::Constant(common::Value::Int(1));
        let physical_expr = expr.physical();
        let expected_formula = execution::Expression::Constant(common::Value::Int(1));

        assert_eq!(expected_formula, *physical_expr);
    }

    #[test]
    fn test_filter_with_map_gen_physical() {
        let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
        let path_expr_b = PathExpr::new(vec![PathSegment::AttrName("b".to_string())]);

        let filtered_formula = Formula::Predicate(
            Relation::Equal,
            Box::new(Expression::Variable(path_expr_a.clone())),
            Box::new(Expression::Constant(common::Value::Int(1))),
            Position::UNKNOWN,
        );

        let path_expr = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
        let _binding = common::Binding {
            path_expr,
            name: "e".to_string(),
            idx_name: None,
            preserve_source: false,
            allow_bare_alias: true,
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

        let physical_formula = filter.physical();

        let expected_filtered_formula = execution::Formula::Predicate(
            execution::Relation::Equal,
            Box::new(execution::Expression::Variable(path_expr_a.clone())),
            Box::new(execution::Expression::Constant(common::Value::Int(1))),
            Position::UNKNOWN,
        );

        let path_expr = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
        let _binding = common::Binding {
            path_expr,
            name: "e".to_string(),
            idx_name: None,
            preserve_source: false,
            allow_bare_alias: true,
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

        assert_eq!(expected_filter, *physical_formula);
    }

    #[test]
    fn test_group_by_gen_physical() {
        let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
        let path_expr_b = PathExpr::new(vec![PathSegment::AttrName("b".to_string())]);

        let filtered_formula = Formula::Predicate(
            Relation::Equal,
            Box::new(Expression::Variable(path_expr_a.clone())),
            Box::new(Expression::Constant(common::Value::Int(1))),
            Position::UNKNOWN,
        );

        let path_expr = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
        let _binding = common::Binding {
            path_expr,
            name: "e".to_string(),
            idx_name: None,
            preserve_source: false,
            allow_bare_alias: true,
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

        let physical_formula = group_by.physical();

        let expected_filtered_formula = execution::Formula::Predicate(
            execution::Relation::Equal,
            Box::new(execution::Expression::Variable(path_expr_a.clone())),
            Box::new(execution::Expression::Constant(common::Value::Int(1))),
            Position::UNKNOWN,
        );

        let path_expr = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
        let _binding = common::Binding {
            path_expr,
            name: "e".to_string(),
            idx_name: None,
            preserve_source: false,
            allow_bare_alias: true,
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

        assert_eq!(expected_group_by, *physical_formula);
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

        let physical = hash_join.physical();
        assert!(matches!(*physical, execution::Node::HashJoin { .. }));
    }
}
