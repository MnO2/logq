//! Bound scalar kernels for batch projections. Field positions and argument
//! storage are resolved once; no row map is built for each expression or row.
//! Functions and casts retain the scalar evaluator's semantics. Branches are
//! evaluated lazily per active row, including their three-valued conditions.

use crate::common::position::Position;
use crate::common::types::{Value, Variables, get_value_by_path_expr_scoped};
use crate::execution::batch::{
    BatchSchema, BatchToRowAdapter, ColumnBatch, ColumnScope, ResolvedColumn, TypedColumn, eval_resolved_column,
    resolve_column_path_detail,
};
use crate::execution::types::{
    EvaluateResult, Expression, ExpressionError, ExpressionResult, Formula, Named, Relation, cast_value,
    eval_like_match,
};
use crate::functions::FunctionRegistry;
use crate::functions::registry::ResolvedFunction;
use crate::simd::padded_vec::PaddedVecBuilder;
use crate::syntax::ast::{CastType, PathExpr, PathSegment};
use std::sync::Arc;

pub(crate) enum BoundExpression {
    Constant(Value),
    Column {
        resolved: ResolvedColumn,
        path: PathExpr,
    },
    Function {
        function: Option<ResolvedFunction>,
        arguments: Vec<Self>,
        values: Vec<Value>,
        position: Position,
    },
    Cast(Box<Self>, CastType, Position),
    /// A formula as a value, with the formula it was bound from for the column evaluator.
    Logic(Box<BoundFormula>, Box<Formula>),
    Branch(Vec<BoundBranch>, Option<Box<Self>>),
    Coalesce(Vec<Self>),
    NullIf(Box<Self>, Box<Self>),
    SimpleCase {
        operand: Box<Self>,
        branches: Vec<(Self, Self)>,
        else_expr: Option<Box<Self>>,
    },
}

/// One `WHEN condition THEN value` of a `CASE`, with the formula the condition was bound
/// from for the column evaluator.
pub(crate) struct BoundBranch {
    pub(crate) condition: BoundFormula,
    pub(crate) formula: Formula,
    pub(crate) value: BoundExpression,
}

impl BoundExpression {
    pub(crate) fn supports(expression: &Expression) -> bool {
        match expression {
            Expression::Constant(_) => true,
            Expression::Variable(path) => matches!(
                path.path_segments.first(),
                Some(PathSegment::AttrName(_) | PathSegment::ArrayIndex(_, _))
            ),
            Expression::Function(_, arguments, _) => arguments
                .iter()
                .all(|argument| matches!(argument, Named::Expression(expression, _) if Self::supports(expression))),
            Expression::Cast(inner, _, _) => Self::supports(inner),
            Expression::Logic(formula) => BoundFormula::supports(formula),
            Expression::Branch(branches, otherwise) => {
                branches
                    .iter()
                    .all(|(condition, value)| BoundFormula::supports(condition) && Self::supports(value))
                    && otherwise.as_ref().is_none_or(|value| Self::supports(value))
            }
            // `Node::materialize_subqueries` replaces every scalar subquery with its value
            // before streams are built, so the projection that runs holds a constant.
            Expression::Subquery(_, _) => true,
            Expression::Coalesce(exprs) => exprs.iter().all(Self::supports),
            Expression::NullIf(left, right) => Self::supports(left) && Self::supports(right),
            Expression::SimpleCase {
                operand,
                branches,
                else_expr,
            } => {
                Self::supports(operand)
                    && branches.iter().all(|(w, t)| Self::supports(w) && Self::supports(t))
                    && else_expr.as_ref().is_none_or(|e| Self::supports(e))
            }
        }
    }

    #[cfg(any(test, feature = "bench-internals"))]
    pub(crate) fn bind(
        expression: &Expression,
        schema: &BatchSchema,
        scope: &Variables,
        registry: &FunctionRegistry,
    ) -> Self {
        Self::bind_scoped(expression, schema, &[], scope, registry)
    }

    pub(crate) fn bind_scoped(
        expression: &Expression,
        schema: &BatchSchema,
        scopes: &[ColumnScope],
        scope: &Variables,
        registry: &FunctionRegistry,
    ) -> Self {
        match expression {
            Expression::Constant(value) => Self::Constant(value.clone()),
            Expression::Variable(path) => match resolve_column_path_detail(&schema.names, scopes, path) {
                Some(resolved) => Self::Column {
                    resolved,
                    path: path.clone(),
                },
                None => Self::Constant(get_value_by_path_expr_scoped(path, 0, scope, None)),
            },
            Expression::Function(name, arguments, position) => Self::Function {
                // Missing functions remain lazy: unknown-function errors occur
                // only when this occurrence executes, after its arguments.
                function: registry.resolve(name),
                arguments: arguments
                    .iter()
                    .map(|argument| match argument {
                        Named::Expression(expression, _) => {
                            Self::bind_scoped(expression, schema, scopes, scope, registry)
                        }
                        Named::Star
                        | Named::Hidden(_, _)
                        | Named::DropHidden(_)
                        | Named::QualifiedStar(_)
                        | Named::TagSlotGroup(_)
                        | Named::CollapseSlots(_) => {
                            unreachable!("planner checks function arguments")
                        }
                    })
                    .collect(),
                values: Vec::with_capacity(arguments.len()),
                position: *position,
            },
            Expression::Cast(inner, kind, position) => Self::Cast(
                Box::new(Self::bind_scoped(inner, schema, scopes, scope, registry)),
                kind.clone(),
                *position,
            ),
            Expression::Logic(formula) => Self::Logic(
                Box::new(BoundFormula::bind_scoped(formula, schema, scopes, scope, registry)),
                formula.clone(),
            ),
            Expression::Branch(branches, otherwise) => Self::Branch(
                branches
                    .iter()
                    .map(|(condition, value)| BoundBranch {
                        condition: BoundFormula::bind_scoped(condition, schema, scopes, scope, registry),
                        formula: (**condition).clone(),
                        value: Self::bind_scoped(value, schema, scopes, scope, registry),
                    })
                    .collect(),
                otherwise
                    .as_ref()
                    .map(|value| Box::new(Self::bind_scoped(value, schema, scopes, scope, registry))),
            ),
            Expression::Subquery(_, _) => {
                unreachable!("Node::materialize_subqueries replaces scalar subqueries before binding")
            }
            Expression::Coalesce(exprs) => Self::Coalesce(
                exprs
                    .iter()
                    .map(|e| Self::bind_scoped(e, schema, scopes, scope, registry))
                    .collect(),
            ),
            Expression::NullIf(left, right) => Self::NullIf(
                Box::new(Self::bind_scoped(left, schema, scopes, scope, registry)),
                Box::new(Self::bind_scoped(right, schema, scopes, scope, registry)),
            ),
            Expression::SimpleCase {
                operand,
                branches,
                else_expr,
            } => Self::SimpleCase {
                operand: Box::new(Self::bind_scoped(operand, schema, scopes, scope, registry)),
                branches: branches
                    .iter()
                    .map(|(w, t)| {
                        (
                            Self::bind_scoped(w, schema, scopes, scope, registry),
                            Self::bind_scoped(t, schema, scopes, scope, registry),
                        )
                    })
                    .collect(),
                else_expr: else_expr
                    .as_ref()
                    .map(|e| Box::new(Self::bind_scoped(e, schema, scopes, scope, registry))),
            },
        }
    }

    pub(crate) fn evaluate(&mut self, batch: &ColumnBatch, row: usize) -> ExpressionResult<Value> {
        match self {
            Self::Constant(value) => Ok(value.clone()),
            Self::Column { resolved, path } => {
                if resolved.is_direct(path) {
                    return Ok(BatchToRowAdapter::extract_value(&batch.columns[resolved.index], row));
                }
                // A nested lookup only owns its selected result. Borrow Mixed
                // roots so unrelated object fields/array elements are not cloned.
                let owned;
                let value = match &batch.columns[resolved.index] {
                    TypedColumn::Mixed { data, null, missing } => {
                        if !missing.is_set(row) {
                            &Value::Missing
                        } else if !null.is_set(row) {
                            &Value::Null
                        } else {
                            &data[row]
                        }
                    }
                    column => {
                        owned = BatchToRowAdapter::extract_value(column, row);
                        &owned
                    }
                };
                Ok(eval_resolved_column(path, *resolved, value))
            }
            Self::Function {
                function,
                arguments,
                values,
                position,
            } => {
                values.clear();
                for argument in arguments {
                    values.push(argument.evaluate(batch, row)?);
                }
                let result = function
                    .as_ref()
                    .ok_or(ExpressionError::UnknownFunction)
                    .and_then(|function| function.evaluate(values))
                    .map_err(|error| error.at(*position));
                // Keep allocation capacity, but not the last row's owned
                // string/object arguments when a later branch skips this call.
                values.clear();
                result
            }
            Self::Cast(inner, kind, position) => {
                cast_value(inner.evaluate(batch, row)?, kind).map_err(|error| error.at(*position))
            }
            // A condition's error passes through unchanged, as in `Expression::expression_value_impl`.
            Self::Logic(formula, _) => Ok(formula.evaluate(batch, row)?.map_or(Value::Null, Value::Boolean)),
            Self::Branch(branches, otherwise) => {
                for branch in branches {
                    if branch.condition.evaluate(batch, row)? == Some(true) {
                        return branch.value.evaluate(batch, row);
                    }
                }
                otherwise
                    .as_mut()
                    .map_or(Ok(Value::Null), |value| value.evaluate(batch, row))
            }
            Self::Coalesce(exprs) => {
                if exprs.is_empty() {
                    return Ok(Value::Null);
                }
                let mut last = Value::Null;
                for expr in exprs {
                    let value = expr.evaluate(batch, row)?;
                    if !matches!(value, Value::Null | Value::Missing) {
                        return Ok(value);
                    }
                    last = value;
                }
                Ok(last)
            }
            Self::NullIf(left, right) => {
                let lv = left.evaluate(batch, row)?;
                let rv = right.evaluate(batch, row)?;
                if Relation::Equal.compare_ref(&lv, &rv)? == Some(true) {
                    Ok(Value::Null)
                } else {
                    Ok(lv)
                }
            }
            Self::SimpleCase {
                operand,
                branches,
                else_expr,
            } => {
                let op_val = operand.evaluate(batch, row)?;
                for (when_expr, then_expr) in branches {
                    let when_val = when_expr.evaluate(batch, row)?;
                    if Relation::Equal.compare_ref(&op_val, &when_val)? == Some(true) {
                        return then_expr.evaluate(batch, row);
                    }
                }
                else_expr.as_mut().map_or(Ok(Value::Null), |e| e.evaluate(batch, row))
            }
        }
    }

    /// A plain column read is total and can be replaced by ownership transfer
    /// after all computed expressions have finished reading the input batch.
    pub(crate) fn direct_column(&self) -> Option<usize> {
        match self {
            Self::Column { resolved, path } if resolved.is_direct(path) => Some(resolved.index),
            _ => None,
        }
    }

    /// A total Float64 chain: trusted Plus with float constants/root columns,
    /// and trusted Times with float constants. Every intermediate rounds to f64.
    /// User functions, right-hand expression trees, casts, Mixed values, and
    /// integer operations remain in row/SELECT-list evaluation order.
    pub(crate) fn float_arithmetic_column(&self, batch: &ColumnBatch) -> Option<TypedColumn> {
        enum Step<'a> {
            PlusConstant(f64),
            PlusColumn(&'a TypedColumn),
            TimesConstant(f64),
        }
        let mut steps = Vec::new();
        let mut expression = self;
        let index = loop {
            match expression {
                Self::Function {
                    function: Some(function),
                    arguments,
                    ..
                } if function.is_builtin_plus() || function.is_builtin_times() => {
                    let [left, right] = arguments.as_slice() else {
                        return None;
                    };
                    let step = match right {
                        Self::Constant(Value::Float(value)) if function.is_builtin_plus() => {
                            Step::PlusConstant(value.into_inner())
                        }
                        Self::Constant(Value::Float(value)) => Step::TimesConstant(value.into_inner()),
                        right if function.is_builtin_plus() => {
                            let column = &batch.columns[right.direct_column()?];
                            if !matches!(column, TypedColumn::Float64 { .. }) {
                                return None;
                            }
                            Step::PlusColumn(column)
                        }
                        _ => return None,
                    };
                    steps.push(step);
                    expression = left;
                }
                other => break other.direct_column()?,
            }
        };
        if steps.is_empty() {
            return None;
        }
        let TypedColumn::Float64 {
            data,
            null: input_null,
            missing: input_missing,
        } = &batch.columns[index]
        else {
            return None;
        };
        let mut null = input_null.clone();
        let mut missing = input_missing.clone();
        for step in &steps {
            if let Step::PlusColumn(TypedColumn::Float64 {
                null: right_null,
                missing: right_missing,
                ..
            }) = step
            {
                null = null.and(right_null);
                missing = missing.and(right_missing);
            }
        }
        let mut output = PaddedVecBuilder::with_capacity(batch.len + 8);
        for row in 0..batch.len {
            if !batch.selection.is_active(row, batch.len) || !missing.is_set(row) {
                missing.unset(row);
                output.push(0.0);
            } else if !null.is_set(row) {
                output.push(0.0);
            } else {
                let mut value = data[row];
                // Walk from the root outwards and round at every f64 step.
                // Collapsing/reassociating constants changes values near 2^53.
                for step in steps.iter().rev() {
                    match step {
                        Step::PlusConstant(constant) => value += constant,
                        Step::TimesConstant(constant) => value *= constant,
                        Step::PlusColumn(TypedColumn::Float64 { data, .. }) => value += data[row],
                        Step::PlusColumn(_) => unreachable!("runtime Float64 column checked before evaluation"),
                    }
                }
                output.push(value);
            }
        }
        Some(TypedColumn::Float64 {
            data: output.seal(),
            null,
            missing,
        })
    }
}

pub(crate) enum BoundFormula {
    Constant(bool),
    And(Box<Self>, Box<Self>),
    Or(Box<Self>, Box<Self>),
    Not(Box<Self>),
    Predicate(Relation, BoundExpression, BoundExpression, Position),
    IsNull(BoundExpression, bool),
    IsMissing(BoundExpression, bool),
    Expression(BoundExpression),
    Like {
        value: BoundExpression,
        pattern: BoundExpression,
        negated: bool,
        case_insensitive: bool,
        position: Position,
    },
    In(BoundExpression, Vec<BoundExpression>, bool),
    InSet {
        expr: BoundExpression,
        set: Arc<crate::execution::semi_join::SemiJoinSet>,
        negated: bool,
    },
    Between {
        expr: BoundExpression,
        lower: BoundExpression,
        upper: BoundExpression,
        negated: bool,
        position: Position,
    },
}

impl BoundFormula {
    pub(crate) fn supports(formula: &Formula) -> bool {
        match formula {
            Formula::Constant(_) | Formula::Exists(_) => true,
            Formula::And(left, right) | Formula::Or(left, right) => Self::supports(left) && Self::supports(right),
            Formula::Not(inner) => Self::supports(inner),
            Formula::Predicate(_, left, right, _)
            | Formula::Like(left, right, _)
            | Formula::NotLike(left, right, _)
            | Formula::ILike(left, right, _)
            | Formula::NotILike(left, right, _) => BoundExpression::supports(left) && BoundExpression::supports(right),
            Formula::IsNull(inner)
            | Formula::IsNotNull(inner)
            | Formula::IsMissing(inner)
            | Formula::IsNotMissing(inner)
            | Formula::ExpressionPredicate(inner) => BoundExpression::supports(inner),
            Formula::In(value, items) | Formula::NotIn(value, items) => {
                BoundExpression::supports(value) && items.iter().all(BoundExpression::supports)
            }
            Formula::InSet { expr, .. } | Formula::InSubquery(expr, _, _) | Formula::NotInSubquery(expr, _, _) => {
                BoundExpression::supports(expr)
            }
            Formula::Between { expr, lower, upper, .. } => {
                BoundExpression::supports(expr) && BoundExpression::supports(lower) && BoundExpression::supports(upper)
            }
            Formula::SlotGroupIs(_) => false,
        }
    }

    pub(crate) fn bind_scoped(
        formula: &Formula,
        schema: &BatchSchema,
        scopes: &[ColumnScope],
        scope: &Variables,
        registry: &FunctionRegistry,
    ) -> Self {
        let bind = |expression: &Expression| BoundExpression::bind_scoped(expression, schema, scopes, scope, registry);
        match formula {
            Formula::Constant(value) => Self::Constant(*value),
            Formula::And(left, right) => Self::And(
                Box::new(Self::bind_scoped(left, schema, scopes, scope, registry)),
                Box::new(Self::bind_scoped(right, schema, scopes, scope, registry)),
            ),
            Formula::Or(left, right) => Self::Or(
                Box::new(Self::bind_scoped(left, schema, scopes, scope, registry)),
                Box::new(Self::bind_scoped(right, schema, scopes, scope, registry)),
            ),
            Formula::Not(inner) => Self::Not(Box::new(Self::bind_scoped(inner, schema, scopes, scope, registry))),
            Formula::Predicate(relation, left, right, position) => {
                Self::Predicate(relation.clone(), bind(left), bind(right), *position)
            }
            Formula::IsNull(value) => Self::IsNull(bind(value), false),
            Formula::IsNotNull(value) => Self::IsNull(bind(value), true),
            Formula::IsMissing(value) => Self::IsMissing(bind(value), false),
            Formula::IsNotMissing(value) => Self::IsMissing(bind(value), true),
            Formula::ExpressionPredicate(value) => Self::Expression(bind(value)),
            Formula::Like(value, pattern, position) => Self::Like {
                value: bind(value),
                pattern: bind(pattern),
                negated: false,
                case_insensitive: false,
                position: *position,
            },
            Formula::NotLike(value, pattern, position) => Self::Like {
                value: bind(value),
                pattern: bind(pattern),
                negated: true,
                case_insensitive: false,
                position: *position,
            },
            Formula::ILike(value, pattern, position) => Self::Like {
                value: bind(value),
                pattern: bind(pattern),
                negated: false,
                case_insensitive: true,
                position: *position,
            },
            Formula::NotILike(value, pattern, position) => Self::Like {
                value: bind(value),
                pattern: bind(pattern),
                negated: true,
                case_insensitive: true,
                position: *position,
            },
            Formula::In(value, items) => Self::In(bind(value), items.iter().map(bind).collect(), false),
            Formula::NotIn(value, items) => Self::In(bind(value), items.iter().map(bind).collect(), true),
            Formula::InSet { expr, set, negated } => Self::InSet {
                expr: bind(expr),
                set: Arc::clone(set),
                negated: *negated,
            },
            Formula::Between {
                expr,
                lower,
                upper,
                negated,
                position,
            } => Self::Between {
                expr: bind(expr),
                lower: bind(lower),
                upper: bind(upper),
                negated: *negated,
                position: *position,
            },
            Formula::InSubquery(..) | Formula::NotInSubquery(..) | Formula::Exists(..) => {
                unreachable!("subquery formulas are materialized before batch binding")
            }
            Formula::SlotGroupIs(_) => {
                unreachable!("SlotGroupIs requires row-pipeline slot-group provenance")
            }
        }
    }

    pub(crate) fn evaluate(&mut self, batch: &ColumnBatch, row: usize) -> EvaluateResult<Option<bool>> {
        match self {
            Self::Constant(value) => Ok(Some(*value)),
            Self::And(left, right) => {
                let left = left.evaluate(batch, row)?;
                if left == Some(false) {
                    return Ok(Some(false));
                }
                let right = right.evaluate(batch, row)?;
                Ok(match (left, right) {
                    (_, Some(false)) => Some(false),
                    (Some(true), Some(true)) => Some(true),
                    _ => None,
                })
            }
            Self::Or(left, right) => {
                let left = left.evaluate(batch, row)?;
                if left == Some(true) {
                    return Ok(Some(true));
                }
                let right = right.evaluate(batch, row)?;
                Ok(match (left, right) {
                    (_, Some(true)) => Some(true),
                    (Some(false), Some(false)) => Some(false),
                    _ => None,
                })
            }
            Self::Not(inner) => Ok(inner.evaluate(batch, row)?.map(|value| !value)),
            Self::Predicate(relation, left, right, position) => {
                let result = relation.compare_ref(&left.evaluate(batch, row)?, &right.evaluate(batch, row)?);
                Ok(result.map_err(|error| error.at(*position))?)
            }
            Self::IsNull(value, negated) => Ok(Some(
                matches!(value.evaluate(batch, row)?, Value::Null | Value::Missing) != *negated,
            )),
            Self::IsMissing(value, negated) => Ok(Some((value.evaluate(batch, row)? == Value::Missing) != *negated)),
            Self::Expression(value) => Ok(match value.evaluate(batch, row)? {
                Value::Boolean(value) => Some(value),
                Value::Null | Value::Missing => None,
                _ => Some(true),
            }),
            Self::Like {
                value,
                pattern,
                negated,
                case_insensitive,
                position,
            } => {
                let value = value.evaluate(batch, row)?;
                let pattern = pattern.evaluate(batch, row)?;
                match (&value, &pattern) {
                    (Value::Null | Value::Missing, _) | (_, Value::Null | Value::Missing) => Ok(None),
                    (Value::String(value), Value::String(pattern)) => {
                        let matches = eval_like_match(value, pattern, *case_insensitive);
                        Ok(Some(matches.map_err(|error| error.at(*position))? != *negated))
                    }
                    _ => Err(ExpressionError::TypeMismatch.at(*position).into()),
                }
            }
            Self::In(value, items, negated) => {
                let value = value.evaluate(batch, row)?;
                if matches!(value, Value::Null | Value::Missing) {
                    return Ok(None);
                }
                let mut unknown = false;
                for item in items {
                    let item = item.evaluate(batch, row)?;
                    if matches!(item, Value::Null | Value::Missing) {
                        unknown = true;
                    } else if value == item {
                        return Ok(Some(!*negated));
                    }
                }
                Ok(if unknown { None } else { Some(*negated) })
            }
            Self::InSet { expr, set, negated } => {
                let value = expr.evaluate(batch, row)?;
                Ok(set.probe_value(&value, *negated))
            }
            Self::Between {
                expr,
                lower,
                upper,
                negated,
                position,
            } => {
                let failed = |error: ExpressionError| error.at(*position);
                let value = expr.evaluate(batch, row)?;
                let lo = lower.evaluate(batch, row)?;
                if !*negated {
                    let ge = Relation::GreaterEqual.compare_ref(&value, &lo).map_err(failed)?;
                    if ge == Some(false) {
                        return Ok(Some(false));
                    }
                    let hi = upper.evaluate(batch, row)?;
                    let le = Relation::LessEqual.compare_ref(&value, &hi).map_err(failed)?;
                    Ok(match (ge, le) {
                        (_, Some(false)) => Some(false),
                        (Some(true), Some(true)) => Some(true),
                        _ => None,
                    })
                } else {
                    let lt = Relation::LessThan.compare_ref(&value, &lo).map_err(failed)?;
                    if lt == Some(true) {
                        return Ok(Some(true));
                    }
                    let hi = upper.evaluate(batch, row)?;
                    let gt = Relation::MoreThan.compare_ref(&value, &hi).map_err(failed)?;
                    Ok(match (lt, gt) {
                        (_, Some(true)) => Some(true),
                        (Some(false), Some(false)) => Some(false),
                        _ => None,
                    })
                }
            }
        }
    }
}

/// Resolve explicitly supplied legacy literal bindings when comparing aggregate
/// projections. SQL planning emits Constant nodes directly, so source field paths
/// do not share generated names with literals.
pub(crate) fn resolve_literal_names(expression: &Expression, scope: &Variables) -> Expression {
    fn rewrite_expression(expression: &mut Expression, scope: &Variables) {
        match expression {
            Expression::Variable(path) => {
                if let [PathSegment::AttrName(name)] = path.path_segments.as_slice() {
                    if name.starts_with("const_") {
                        if let Some(value) = scope.get(name) {
                            *expression = Expression::Constant(value.clone());
                        }
                    }
                }
            }
            Expression::Function(_, arguments, _) => {
                for argument in arguments {
                    if let Named::Expression(expression, _) = argument {
                        rewrite_expression(expression, scope);
                    }
                }
            }
            Expression::Logic(formula) => rewrite_formula(formula, scope),
            Expression::Cast(inner, _, _) => rewrite_expression(inner, scope),
            Expression::Branch(branches, otherwise) => {
                for (condition, value) in branches {
                    rewrite_formula(condition, scope);
                    rewrite_expression(value, scope);
                }
                if let Some(value) = otherwise {
                    rewrite_expression(value, scope);
                }
            }
            Expression::Constant(_) | Expression::Subquery(_, _) => {}
            Expression::Coalesce(exprs) => {
                for expr in exprs {
                    rewrite_expression(expr, scope);
                }
            }
            Expression::NullIf(left, right) => {
                rewrite_expression(left, scope);
                rewrite_expression(right, scope);
            }
            Expression::SimpleCase {
                operand,
                branches,
                else_expr,
            } => {
                rewrite_expression(operand, scope);
                for (w, t) in branches {
                    rewrite_expression(w, scope);
                    rewrite_expression(t, scope);
                }
                if let Some(e) = else_expr {
                    rewrite_expression(e, scope);
                }
            }
        }
    }
    fn rewrite_formula(formula: &mut Formula, scope: &Variables) {
        match formula {
            Formula::And(left, right) | Formula::Or(left, right) => {
                rewrite_formula(left, scope);
                rewrite_formula(right, scope);
            }
            Formula::Not(inner) => rewrite_formula(inner, scope),
            Formula::Predicate(_, left, right, _)
            | Formula::Like(left, right, _)
            | Formula::NotLike(left, right, _)
            | Formula::ILike(left, right, _)
            | Formula::NotILike(left, right, _) => {
                rewrite_expression(left, scope);
                rewrite_expression(right, scope);
            }
            Formula::IsNull(inner)
            | Formula::IsNotNull(inner)
            | Formula::IsMissing(inner)
            | Formula::IsNotMissing(inner)
            | Formula::ExpressionPredicate(inner) => rewrite_expression(inner, scope),
            Formula::In(value, items) | Formula::NotIn(value, items) => {
                rewrite_expression(value, scope);
                for item in items {
                    rewrite_expression(item, scope);
                }
            }
            Formula::InSet { expr, .. } | Formula::InSubquery(expr, _, _) | Formula::NotInSubquery(expr, _, _) => {
                rewrite_expression(expr, scope);
            }
            Formula::Between { expr, lower, upper, .. } => {
                rewrite_expression(expr, scope);
                rewrite_expression(lower, scope);
                rewrite_expression(upper, scope);
            }
            Formula::Constant(_) | Formula::Exists(_) | Formula::SlotGroupIs(_) => {}
        }
    }
    let mut resolved = expression.clone();
    rewrite_expression(&mut resolved, scope);
    resolved
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution::batch::{ColumnType, TypedColumn};
    use crate::simd::bitmap::Bitmap;
    use crate::simd::selection::SelectionVector;
    use std::sync::Arc;

    fn variable(name: &str) -> Expression {
        Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(name.into())]))
    }

    fn invalid_cast() -> Expression {
        Expression::Cast(
            Box::new(Expression::Constant(Value::String("bad".into()))),
            CastType::Int,
            Position::UNKNOWN,
        )
    }

    fn arithmetic(name: &str, left: Expression, right: Expression) -> Expression {
        Expression::Function(
            name.into(),
            vec![Named::Expression(left, None), Named::Expression(right, None)],
            Position::UNKNOWN,
        )
    }

    fn float_literal(value: f64) -> Expression {
        Expression::Constant(Value::Float(value.into()))
    }

    #[test]
    fn typed_float_arithmetic_matches_scalar_bits_and_both_columns_validity() {
        use crate::simd::padded_vec::PaddedVec;
        let schema = BatchSchema {
            names: vec!["x".into(), "y".into()],
            types: vec![ColumnType::Float64; 2],
        };
        let values = [
            9_007_199_254_740_992.0,
            -0.0,
            f64::NAN,
            f64::MAX,
            f64::from_bits(1),
            2.0,
            4.0,
            8.0,
        ];
        let len = values.len();
        let column = |right: bool| {
            let mut null = Bitmap::all_set(len);
            let mut missing = Bitmap::all_set(len);
            null.unset(if right { 6 } else { 5 });
            missing.unset(if right { 5 } else { 6 });
            TypedColumn::Float64 {
                data: PaddedVec::from_vec(if right { vec![0.5; len] } else { values.to_vec() }),
                null,
                missing,
            }
        };
        let registry = crate::functions::register_all().unwrap();
        let mut selected = Bitmap::all_set(len);
        selected.unset(7);
        for selection in [
            SelectionVector::All,
            SelectionVector::Bitmap(selected),
            SelectionVector::Bitmap(Bitmap::all_unset(len)),
        ] {
            let batch = ColumnBatch {
                columns: vec![column(false), column(true)],
                names: schema.names.clone(),
                selection,
                len,
            };
            let plus = arithmetic("plus", variable("x"), variable("y"));
            for expression in [
                plus.clone(),
                arithmetic("times", variable("x"), float_literal(0.1)),
                arithmetic(
                    "plus",
                    arithmetic("times", plus, float_literal(0.1)),
                    float_literal(-0.25),
                ),
            ] {
                let mut bound = BoundExpression::bind(&expression, &schema, &Variables::new(), &registry);
                let output = bound
                    .float_arithmetic_column(&batch)
                    .expect("trusted Float32 arithmetic uses a typed kernel");
                for row in 0..len {
                    let expected = if batch.selection.is_active(row, len) {
                        bound.evaluate(&batch, row).unwrap()
                    } else {
                        Value::Missing
                    };
                    let actual = BatchToRowAdapter::extract_value(&output, row);
                    match (expected, actual) {
                        (Value::Float(left), Value::Float(right)) if left.is_nan() => assert!(right.is_nan()),
                        (Value::Float(left), Value::Float(right)) => {
                            assert_eq!(left.to_bits(), right.to_bits(), "row {row}, {expression:?}")
                        }
                        (left, right) => assert_eq!(left, right, "row {row}, {expression:?}"),
                    }
                }
            }
        }
    }

    #[test]
    fn typed_float_arithmetic_rejects_custom_functions_and_non_float_inputs() {
        use crate::functions::{Arity, FunctionDef, NullHandling};
        use crate::simd::padded_vec::PaddedVec;
        let schema = BatchSchema {
            names: vec!["x".into(), "y".into()],
            types: vec![ColumnType::Float64; 2],
        };
        let column = || TypedColumn::Float64 {
            data: PaddedVec::from_vec(vec![1.25]),
            null: Bitmap::all_set(1),
            missing: Bitmap::all_set(1),
        };
        let mut batch = ColumnBatch {
            columns: vec![column(), column()],
            names: schema.names.clone(),
            selection: SelectionVector::All,
            len: 1,
        };
        for name in ["plus", "times"] {
            let mut registry = FunctionRegistry::new();
            registry
                .register(FunctionDef {
                    name: name.into(),
                    arity: Arity::Exact(2),
                    null_handling: NullHandling::Custom,
                    func: Box::new(|_| Err(ExpressionError::TypeMismatch)),
                })
                .unwrap();
            let expression = arithmetic(name, variable("x"), float_literal(0.5));
            let mut bound = BoundExpression::bind(&expression, &schema, &Variables::new(), &registry);
            assert!(bound.float_arithmetic_column(&batch).is_none());
            let error = bound.evaluate(&batch, 0).unwrap_err();
            assert_eq!(error.cause(), &ExpressionError::TypeMismatch);
        }
        let registry = crate::functions::register_all().unwrap();
        for expression in [
            arithmetic("times", variable("x"), Expression::Constant(Value::Int(2))),
            arithmetic("plus", variable("x"), invalid_cast()),
            arithmetic(
                "plus",
                variable("x"),
                arithmetic("times", variable("y"), float_literal(0.5)),
            ),
        ] {
            let bound = BoundExpression::bind(&expression, &schema, &Variables::new(), &registry);
            assert!(bound.float_arithmetic_column(&batch).is_none());
        }
        for column in [
            TypedColumn::Int64 {
                data: PaddedVec::from_vec(vec![1]),
                null: Bitmap::all_set(1),
                missing: Bitmap::all_set(1),
            },
            TypedColumn::Mixed {
                data: vec![Value::Float(1.25.into())],
                null: Bitmap::all_set(1),
                missing: Bitmap::all_set(1),
            },
        ] {
            batch.columns[1] = column;
            let expression = arithmetic("plus", variable("x"), variable("y"));
            let bound = BoundExpression::bind(&expression, &schema, &Variables::new(), &registry);
            assert!(bound.float_arithmetic_column(&batch).is_none());
        }
    }

    #[test]
    fn bound_calls_keep_custom_names_and_evaluate_arguments_before_null_propagation() {
        use crate::functions::{Arity, FunctionDef, NullHandling};
        let schema = BatchSchema {
            names: vec![],
            types: vec![],
        };
        let batch = ColumnBatch {
            columns: vec![],
            names: vec![],
            selection: SelectionVector::All,
            len: 1,
        };
        let mut registry = FunctionRegistry::new();
        registry
            .register(FunctionDef {
                name: "add".into(),
                arity: Arity::Exact(2),
                null_handling: NullHandling::Custom,
                func: Box::new(|_| Ok(Value::Int(77))),
            })
            .unwrap();
        registry
            .register(FunctionDef {
                name: "propagate".into(),
                arity: Arity::Exact(2),
                null_handling: NullHandling::Propagate,
                func: Box::new(|_| Ok(Value::Int(88))),
            })
            .unwrap();
        let expressions = [
            (
                Expression::Function(
                    "AdD".into(),
                    vec![
                        Named::Expression(Expression::Constant(Value::Null), None),
                        Named::Expression(Expression::Constant(Value::Missing), None),
                    ],
                    Position::UNKNOWN,
                ),
                Ok(Value::Int(77)),
            ),
            (
                Expression::Function(
                    "propagate".into(),
                    vec![
                        Named::Expression(Expression::Constant(Value::Missing), None),
                        Named::Expression(invalid_cast(), None),
                    ],
                    Position::UNKNOWN,
                ),
                Err(ExpressionError::TypeMismatch),
            ),
            (
                Expression::Function(
                    "unknown".into(),
                    vec![Named::Expression(invalid_cast(), None)],
                    Position::UNKNOWN,
                ),
                Err(ExpressionError::TypeMismatch),
            ),
            (
                Expression::Branch(
                    vec![(
                        Box::new(Formula::Constant(false)),
                        Box::new(Expression::Function("unknown".into(), vec![], Position::UNKNOWN)),
                    )],
                    Some(Box::new(Expression::Constant(Value::Int(3)))),
                ),
                Ok(Value::Int(3)),
            ),
        ];
        for (expression, expected) in expressions {
            let mut bound = BoundExpression::bind(&expression, &schema, &Variables::new(), &registry);
            assert_eq!(bound.evaluate(&batch, 0), expected, "{expression:?}");
        }
    }

    #[test]
    fn nested_bound_paths_match_scalar_with_masks_wildcards_and_scope() {
        let root = Value::Object(Box::new(
            [
                ("leaf".into(), Value::Int(7)),
                (
                    "unused".into(),
                    Value::String("large unused payload ".repeat(512).into()),
                ),
                (
                    "array".into(),
                    Value::Array(vec![Value::Int(3), Value::Null, Value::Missing]),
                ),
            ]
            .into_iter()
            .collect(),
        ));
        let inputs = vec![
            root.clone(),
            Value::Array(vec![root.clone()]),
            Value::Null,
            Value::Missing,
            Value::Int(4),
            root.clone(),
            root,
        ];
        let len = inputs.len();
        let mut null = Bitmap::all_set(len);
        null.unset(5);
        let mut missing = Bitmap::all_set(len);
        missing.unset(6);
        let schema = BatchSchema {
            names: vec!["root".into()],
            types: vec![ColumnType::Mixed],
        };
        let batch = ColumnBatch {
            columns: vec![TypedColumn::Mixed {
                data: inputs,
                null,
                missing,
            }],
            names: schema.names.clone(),
            selection: SelectionVector::All,
            len,
        };
        let scope = [("root".into(), Value::Int(99))].into_iter().collect();
        let registry = Arc::new(crate::functions::register_all().unwrap());
        for path in [
            vec![PathSegment::AttrName("root".into())],
            vec![
                PathSegment::AttrName("root".into()),
                PathSegment::AttrName("leaf".into()),
            ],
            vec![
                PathSegment::AttrName("root".into()),
                PathSegment::ArrayIndex("array".into(), 1),
            ],
            vec![
                PathSegment::AttrName("root".into()),
                PathSegment::AttrName("array".into()),
                PathSegment::Wildcard,
            ],
            vec![PathSegment::AttrName("root".into()), PathSegment::WildcardAttr],
            vec![
                PathSegment::ArrayIndex("root".into(), 0),
                PathSegment::AttrName("leaf".into()),
            ],
            vec![PathSegment::ArrayIndex("root".into(), 8)],
        ] {
            let expression = Expression::Variable(PathExpr::new(path));
            let mut bound = BoundExpression::bind(&expression, &schema, &scope, &registry);
            for row in 0..len {
                let variables = [("root".into(), BatchToRowAdapter::extract_value(&batch.columns[0], row))]
                    .into_iter()
                    .collect();
                assert_eq!(
                    bound.evaluate(&batch, row),
                    expression.expression_value_impl(&variables, Some(&scope), &registry),
                    "{expression:?}, row={row}"
                );
            }
        }
    }

    fn assert_scalar_parity(expression: Expression) {
        let registry = Arc::new(crate::functions::register_all().unwrap());
        let inputs = [Value::Int(7), Value::Null, Value::Missing, Value::String("a".into())];
        let schema = BatchSchema {
            names: vec!["x".into()],
            types: vec![ColumnType::Mixed],
        };
        let batch = ColumnBatch {
            columns: vec![TypedColumn::Mixed {
                data: inputs.to_vec(),
                null: Bitmap::all_set(inputs.len()),
                missing: Bitmap::all_set(inputs.len()),
            }],
            names: schema.names.clone(),
            selection: SelectionVector::All,
            len: inputs.len(),
        };
        let mut scope = Variables::new();
        scope.insert("fallback".into(), Value::Int(9));
        // Existing input columns win over scope, including an explicit MISSING.
        scope.insert("x".into(), Value::Int(100));
        let mut bound = BoundExpression::bind(&expression, &schema, &scope, &registry);
        for (row, input) in inputs.into_iter().enumerate() {
            let mut variables = Variables::new();
            variables.insert("x".into(), input);
            let scalar = expression.expression_value_impl(&variables, Some(&scope), &registry);
            let actual = bound.evaluate(&batch, row);
            assert_eq!(actual, scalar, "row={row}, expression={expression:?}");
        }
    }

    #[test]
    fn bound_formula_truth_and_error_conversion_match_scalar_expression() {
        let error = Formula::Predicate(
            Relation::MoreThan,
            Box::new(variable("x")),
            Box::new(invalid_cast()),
            Position::UNKNOWN,
        );
        let true_condition = Formula::Constant(true);
        let false_condition = Formula::Constant(false);
        for formula in [
            error.clone(),
            Formula::And(Box::new(false_condition), Box::new(error.clone())),
            Formula::Or(Box::new(true_condition), Box::new(error.clone())),
            Formula::Not(Box::new(Formula::ExpressionPredicate(Box::new(variable("x"))))),
            Formula::Like(
                Box::new(variable("x")),
                Box::new(Expression::Constant(Value::String("%a%".into()))),
                Position::UNKNOWN,
            ),
            Formula::NotLike(
                Box::new(variable("x")),
                Box::new(Expression::Constant(Value::String("%a%".into()))),
                Position::UNKNOWN,
            ),
            Formula::In(Box::new(variable("x")), vec![variable("x"), invalid_cast()]),
            Formula::NotIn(Box::new(variable("x")), vec![variable("x"), invalid_cast()]),
        ] {
            assert_scalar_parity(Expression::Logic(Box::new(formula)));
        }
        assert_scalar_parity(Expression::Branch(
            vec![(Box::new(error.clone()), Box::new(variable("x")))],
            Some(Box::new(variable("fallback"))),
        ));
        // Parity alone holds when both evaluators replace the error; pin the condition's own one.
        let registry = Arc::new(crate::functions::register_all().unwrap());
        for expression in [
            Expression::Logic(Box::new(error.clone())),
            Expression::Branch(vec![(Box::new(error), Box::new(variable("x")))], None),
        ] {
            assert_eq!(
                expression.expression_value(&Variables::new(), &registry),
                Err(ExpressionError::TypeMismatch),
                "{expression:?}"
            );
        }
    }

    #[test]
    fn bound_case_skips_unselected_values_and_preserves_scope() {
        assert_scalar_parity(Expression::Branch(
            vec![
                (Box::new(Formula::Constant(false)), Box::new(invalid_cast())),
                (
                    Box::new(Formula::IsNotMissing(Box::new(variable("x")))),
                    Box::new(variable("x")),
                ),
            ],
            Some(Box::new(variable("fallback"))),
        ));
        assert_scalar_parity(Expression::Branch(
            vec![(Box::new(Formula::Constant(false)), Box::new(invalid_cast()))],
            None,
        ));
    }

    #[test]
    fn separate_aggregate_expression_occurrences_keep_their_own_values() {
        use crate::common::types::DataSource;
        use crate::execution::types::{Aggregate, NamedAggregate, Node, SumAggregate};
        use crate::functions::{Arity, FunctionDef, NullHandling};
        use std::sync::atomic::{AtomicI32, Ordering};
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("input.jsonl");
        std::fs::write(&path, "{}\n").unwrap();
        for threads in [1, 4] {
            let counter = Arc::new(AtomicI32::new(0));
            let calls = counter.clone();
            let mut registry = FunctionRegistry::new();
            registry
                .register(FunctionDef {
                    name: "next_value".into(),
                    arity: Arity::Exact(0),
                    null_handling: NullHandling::Custom,
                    func: Box::new(move |_| Ok(Value::Int(i64::from(calls.fetch_add(1, Ordering::SeqCst) + 1)))),
                })
                .unwrap();
            let expression = Expression::Function("next_value".into(), vec![], Position::UNKNOWN);
            let named = Named::Expression(expression, None);
            let node = Node::GroupBy(
                vec![],
                vec![
                    NamedAggregate::new(Aggregate::Sum(SumAggregate::new(), named.clone()), Some("a".into())),
                    NamedAggregate::new(Aggregate::Sum(SumAggregate::new(), named.clone()), Some("b".into())),
                ],
                Box::new(Node::Map(
                    vec![named.clone(), named],
                    Box::new(Node::DataSource(
                        DataSource::File(path.clone(), "jsonl".into(), "it".into()),
                        vec![],
                    )),
                )),
            );
            let mut stream = node.get(Variables::new(), Arc::new(registry), threads).unwrap();
            let record = stream.next().unwrap().unwrap();
            assert_eq!(
                record.get(&PathExpr::new(vec![PathSegment::AttrName("a".into())])),
                Value::Float(ordered_float::OrderedFloat(1.0))
            );
            assert_eq!(
                record.get(&PathExpr::new(vec![PathSegment::AttrName("b".into())])),
                Value::Float(ordered_float::OrderedFloat(2.0))
            );
            assert_eq!(counter.load(Ordering::SeqCst), 2);
        }
    }
}
