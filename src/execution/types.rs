//! Physical plan nodes, expression and predicate evaluation, and aggregate state.
//!
//! * `Expression::expression_value_impl` and `Formula::evaluate_impl` are the reference
//!   scalar semantics: errors propagate, AND skips its right operand only when the left one is
//!   FALSE, OR only when it is TRUE (`Form.eval` in `lean/Logq/Formula.lean`).
//! * `Relation::compare_ref` compares values; Int and Float compare exactly (`ordered_cmp`).
//! * `AccumulatorState` holds COUNT/SUM/AVG/MIN/MAX/… state; SUM and AVG accumulate in f64.
//! * `Node::get_with_memory_limit` chooses the batch or row pipeline for each subtree and
//!   builds the executable stream.

use super::datasource::{ReaderBuilder, ReaderError};
use super::stream::{
    CrossJoinStream, DistinctStream, ExceptStream, FilterStream, GroupByStream, HashJoinStream, InMemoryStream,
    IntersectStream, LeftJoinStream, LimitStream, LogFileStream, MapStream, RecordStream, UnionStream,
};
use crate::common;
use crate::common::types::{DataSource, Tuple, Value, VariableName, Variables};
use crate::execution::batch::{BatchSchema, BatchStream, BatchToRowAdapter, ColumnType};
use crate::execution::batch_filter::BatchFilterOperator;
use crate::execution::batch_limit::BatchLimitOperator;
use crate::execution::batch_project::{BatchExpressionOperator, BatchProjectOperator};
use crate::execution::batch_scan::BatchScanOperator;
use crate::execution::field_analysis::JsonProjection;
use crate::execution::log_schema::LogSchema;
use crate::execution::parallel;
use crate::execution::stream::ProjectionStream;
use crate::functions::FunctionRegistry;
use crate::syntax::ast::{CastType, PathExpr, PathSegment};
use hashbrown::HashMap;
use ordered_float::OrderedFloat;
use pdatastructs::hyperloglog::HyperLogLog;
use std::io;
use std::result;
use std::sync::Arc;

type PushedPredicate = Option<(Formula, Variables, Arc<FunctionRegistry>)>;
use tdigest::TDigest;

pub type EvaluateResult<T> = result::Result<T, EvaluateError>;

#[derive(thiserror::Error, PartialEq, Eq, Debug)]
pub enum EvaluateError {
    #[error("{0}")]
    Expression(#[from] ExpressionError),
}

pub(crate) type CreateStreamResult<T> = result::Result<T, CreateStreamError>;

#[derive(thiserror::Error, PartialEq, Eq, Debug)]
pub enum CreateStreamError {
    #[error("Io Error")]
    Io,
    #[error("Reader Error")]
    Reader,
    /// A row error raised while a blocking operator (sort, top-N, grouping) consumed its input
    /// during stream construction; it keeps the original error for the diagnostic.
    #[error("{0}")]
    Stream(Box<StreamError>),
    #[error("query exceeded memory budget (--max-memory)")]
    MemoryBudgetExceeded,
}

impl From<io::Error> for CreateStreamError {
    fn from(_: io::Error) -> CreateStreamError {
        CreateStreamError::Io
    }
}

impl From<ReaderError> for CreateStreamError {
    fn from(_: ReaderError) -> CreateStreamError {
        CreateStreamError::Reader
    }
}

impl From<StreamError> for CreateStreamError {
    fn from(error: StreamError) -> CreateStreamError {
        match error {
            StreamError::MemoryBudgetExceeded => CreateStreamError::MemoryBudgetExceeded,
            error => CreateStreamError::Stream(Box::new(error)),
        }
    }
}

pub type StreamResult<T> = result::Result<T, StreamError>;

#[derive(thiserror::Error, PartialEq, Eq, Debug)]
pub enum StreamError {
    #[error("{0}")]
    Get(#[from] CreateStreamError),
    #[error("{0}")]
    Evaluate(#[from] EvaluateError),
    #[error("{0}")]
    Expression(#[from] ExpressionError),
    #[error("Reader Error")]
    Reader,
    /// An aggregate's own error, with its kind and message (`Acc.step` in
    /// `lean/Logq/Aggregate.lean` for `InvalidType`).
    #[error("{0}")]
    Aggregate(#[from] AggregateError),
    #[error("query exceeded memory budget (--max-memory)")]
    MemoryBudgetExceeded,
    #[error("{0}")]
    General(String),
}

impl From<ReaderError> for StreamError {
    fn from(_: ReaderError) -> StreamError {
        StreamError::Reader
    }
}

pub type ExpressionResult<T> = result::Result<T, ExpressionError>;

#[derive(thiserror::Error, PartialEq, Eq, Debug)]
pub enum ExpressionError {
    #[error("Key Not Found")]
    KeyNotFound,
    #[error("Invalid Arguments")]
    InvalidArguments,
    #[error("Numeric result exceeds the 64-bit integer range")]
    NumericOverflow,
    #[error("Unknown Function")]
    UnknownFunction,
    #[error("Invalid Star")]
    InvalidStar,
    #[error("Missing Else")]
    MissingElse,
    #[error("Type Mismatch")]
    TypeMismatch,
    #[error("{0}")]
    ParseTimeInterval(#[from] common::types::ParseTimeIntervalError),
    #[error("TimeInterval Not Supported Yet")]
    TimeIntervalNotSupported,
    #[error("Zero TimeInterval")]
    TimeIntervalZero,
    #[error("DatePartUnit Not Supported Yet")]
    DatePartUnitNotSupported,
    #[error("{0}")]
    ParseDatePart(#[from] common::types::ParseDatePartError),
}

/// A predicate evaluated as a value (`Expression::Logic`, a CASE condition) keeps its error, as
/// `evalExpr` and `evalBranches` do in `lean/Logq/Query.lean`.
impl From<EvaluateError> for ExpressionError {
    fn from(error: EvaluateError) -> ExpressionError {
        match error {
            EvaluateError::Expression(error) => error,
        }
    }
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum Ordering {
    Asc,
    Desc,
}

#[derive(Debug, Clone, PartialEq, Eq)]
// Public only so feature-gated external benchmarks can construct plans.
#[allow(private_interfaces)]
pub enum Expression {
    Constant(Value),
    Logic(Box<Formula>),
    Variable(PathExpr),
    Function(String, Vec<Named>),
    Branch(Vec<(Box<Formula>, Box<Expression>)>, Option<Box<Expression>>),
    Cast(Box<Expression>, CastType),
    Subquery(Box<Node>),
}

impl Expression {
    #[cfg(test)]
    pub(crate) fn expression_value(
        &self,
        variables: &Variables,
        registry: &Arc<FunctionRegistry>,
    ) -> ExpressionResult<Value> {
        self.expression_value_impl(variables, None, registry)
    }

    pub(crate) fn expression_value_impl(
        &self,
        variables: &Variables,
        scope: Option<&Variables>,
        registry: &Arc<FunctionRegistry>,
    ) -> ExpressionResult<Value> {
        match self {
            Expression::Constant(value) => Ok(value.clone()),
            Expression::Logic(formula) => {
                let out = formula.evaluate_impl(variables, scope, registry)?;
                match out {
                    Some(b) => Ok(Value::Boolean(b)),
                    None => Ok(Value::Null),
                }
            }
            Expression::Variable(path_expr) => {
                // Fast path: single-segment AttrName is the overwhelmingly common case
                if path_expr.path_segments.len() == 1 {
                    if let PathSegment::AttrName(ref name) = path_expr.path_segments[0] {
                        return Ok(common::types::scoped_get(variables, scope, name)
                            .cloned()
                            .unwrap_or(Value::Missing));
                    }
                }
                Ok(common::types::get_value_by_path_expr_scoped(
                    path_expr, 0, variables, scope,
                ))
            }
            Expression::Function(name, arguments) => {
                let mut values: Vec<Value> = Vec::with_capacity(arguments.len());
                for arg in arguments.iter() {
                    match arg {
                        Named::Expression(expr, _) => {
                            let value = expr.expression_value_impl(variables, scope, registry)?;
                            values.push(value);
                        }
                        Named::Star => {
                            return Err(ExpressionError::InvalidStar);
                        }
                    }
                }

                let return_value: Value = registry.call(name, &values)?;
                Ok(return_value)
            }
            Expression::Branch(branches, else_expr) => {
                for (formula, then_expr) in branches {
                    let result = formula.evaluate_impl(variables, scope, registry)?;
                    if result == Some(true) {
                        return then_expr.expression_value_impl(variables, scope, registry);
                    }
                }
                match else_expr {
                    Some(expr) => expr.expression_value_impl(variables, scope, registry),
                    None => Ok(Value::Null),
                }
            }
            Expression::Cast(inner, cast_type) => {
                let val = inner.expression_value_impl(variables, scope, registry)?;
                cast_value(val, cast_type)
            }
            Expression::Subquery(node) => {
                let mut stream = node
                    .get(variables.clone(), registry.clone(), 0)
                    .map_err(|_| ExpressionError::InvalidArguments)?;
                if let Some(record) = stream.next().map_err(|_| ExpressionError::InvalidArguments)? {
                    let tuples = record.to_tuples();
                    if let Some((_, val)) = tuples.into_iter().next() {
                        Ok(val)
                    } else {
                        Ok(Value::Null)
                    }
                } else {
                    Ok(Value::Null)
                }
            }
        }
    }
}

/// Shared scalar cast semantics for row evaluation and bound batch kernels.
pub(crate) fn cast_value(val: Value, cast_type: &CastType) -> ExpressionResult<Value> {
    match (&val, cast_type) {
        (Value::Null, _) => Ok(Value::Null),
        (Value::Missing, _) => Ok(Value::Missing),
        (Value::Int(_), CastType::Int) => Ok(val),
        (Value::Float(f), CastType::Int) => common::types::f64_trunc_to_checked_i64(f.into_inner())
            .map(Value::Int)
            .ok_or(ExpressionError::NumericOverflow),
        (Value::String(s), CastType::Int) => s
            .parse::<i64>()
            .map(Value::Int)
            .map_err(|_| ExpressionError::TypeMismatch),
        (Value::Boolean(b), CastType::Int) => Ok(Value::Int(if *b { 1 } else { 0 })),
        (Value::Float(_), CastType::Float) => Ok(val),
        (Value::Int(i), CastType::Float) => Ok(Value::Float(OrderedFloat::from(*i as f64))),
        (Value::String(s), CastType::Float) => {
            let f = s.parse::<f64>().map_err(|_| ExpressionError::TypeMismatch)?;
            if !f.is_finite() {
                return Err(ExpressionError::TypeMismatch);
            }
            Ok(Value::Float(OrderedFloat::from(f)))
        }
        (Value::String(_), CastType::Varchar) => Ok(val),
        (Value::Int(i), CastType::Varchar) => Ok(Value::String(i.to_string().into())),
        (Value::Float(f), CastType::Varchar) => Ok(Value::String(f.to_string().into())),
        (Value::Boolean(b), CastType::Varchar) => Ok(Value::String(b.to_string().into())),
        (Value::Boolean(_), CastType::Boolean) => Ok(val),
        (Value::String(s), CastType::Boolean) => match s.to_lowercase().as_str() {
            "true" => Ok(Value::Boolean(true)),
            "false" => Ok(Value::Boolean(false)),
            _ => Err(ExpressionError::TypeMismatch),
        },
        _ => Err(ExpressionError::TypeMismatch),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Relation {
    Equal,
    NotEqual,
    MoreThan,
    LessThan,
    GreaterEqual,
    LessEqual,
}

/// The order of two non-absent values under `<`, `<=`, `>`, `>=`: numbers compare
/// mathematically without rounding Int64 through Float64 (`cmp_i64_f64`), strings by
/// bytes, timestamps by instant; any other pair is a type mismatch. `OrderedFloat` puts
/// NaN above every number. The Lean model proves this order transitive and equal to the
/// ORDER BY order on numbers (`compareRel_eq_sortCmp` in `lean/Logq/Value.lean`); rounding
/// the integer to f64 first is not transitive (`compareOld_not_transitive`).
fn ordered_cmp(left: &Value, right: &Value) -> ExpressionResult<std::cmp::Ordering> {
    match (left, right) {
        (Value::Int(l), Value::Int(r)) => Ok(l.cmp(r)),
        (Value::Float(l), Value::Float(r)) => Ok(l.cmp(r)),
        (Value::Int(l), Value::Float(r)) => Ok(common::types::cmp_i64_f64(*l, r.into_inner())),
        (Value::Float(l), Value::Int(r)) => Ok(common::types::cmp_i64_f64(*r, l.into_inner()).reverse()),
        (Value::String(l), Value::String(r)) => Ok(l.cmp(r)),
        (Value::DateTime(l), Value::DateTime(r)) => Ok(l.cmp(r)),
        _ => Err(ExpressionError::TypeMismatch),
    }
}

impl Relation {
    /// Compare two Values by reference. Avoids cloning when values are
    /// already available as references (e.g., from LinkedHashMap::get).
    ///
    /// NULL or MISSING on either side is UNKNOWN; `=` and `!=` use unified
    /// numeric `Value` equality; the ordered relations use [`ordered_cmp`].
    pub(crate) fn compare_ref(&self, left: &Value, right: &Value) -> ExpressionResult<Option<bool>> {
        if matches!(left, Value::Null | Value::Missing) || matches!(right, Value::Null | Value::Missing) {
            return Ok(None);
        }
        Ok(Some(match self {
            Relation::Equal => left == right,
            Relation::NotEqual => left != right,
            Relation::GreaterEqual => ordered_cmp(left, right)?.is_ge(),
            Relation::LessEqual => ordered_cmp(left, right)?.is_le(),
            Relation::MoreThan => ordered_cmp(left, right)?.is_gt(),
            Relation::LessThan => ordered_cmp(left, right)?.is_lt(),
        }))
    }

    #[cfg(test)]
    pub(crate) fn apply(
        &self,
        variables: &Variables,
        left: &Expression,
        right: &Expression,
        registry: &Arc<FunctionRegistry>,
    ) -> ExpressionResult<Option<bool>> {
        let left_result = left.expression_value(variables, registry)?;
        let right_result = right.expression_value(variables, registry)?;
        self.compare_ref(&left_result, &right_result)
    }

    fn apply_in_scope(
        &self,
        variables: &Variables,
        scope: Option<&Variables>,
        left: &Expression,
        right: &Expression,
        registry: &Arc<FunctionRegistry>,
    ) -> ExpressionResult<Option<bool>> {
        let left_result = left.expression_value_impl(variables, scope, registry)?;
        let right_result = right.expression_value_impl(variables, scope, registry)?;
        self.compare_ref(&left_result, &right_result)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Named {
    Expression(Expression, Option<VariableName>),
    Star,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Formula {
    Constant(bool),
    And(Box<Formula>, Box<Formula>),
    Or(Box<Formula>, Box<Formula>),
    Not(Box<Formula>),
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
}

/// Translate a LIKE pattern into an anchored regex: `%` matches any sequence of characters and
/// `_` exactly one, including line breaks (`(?s)`); every other character matches itself.
/// `lean/Logq/Like.lean` models this text character by character and proves that the regex
/// matches exactly the SQL LIKE semantics (`regex_dotAll_iff`, `readRegex_likePatternToRegex`).
pub(crate) fn like_pattern_to_regex(pattern: &str) -> String {
    let mut regex = String::from("(?s)^");
    for ch in pattern.chars() {
        match ch {
            '%' => regex.push_str(".*"),
            '_' => regex.push('.'),
            // Escape regex special characters
            '.' | '^' | '$' | '*' | '+' | '?' | '(' | ')' | '[' | ']' | '{' | '}' | '|' | '\\' => {
                regex.push('\\');
                regex.push(ch);
            }
            _ => regex.push(ch),
        }
    }
    regex.push('$');
    regex
}

use std::cell::RefCell;
use std::num::NonZeroUsize;

thread_local! {
    static LIKE_REGEX_CACHE: RefCell<lru::LruCache<String, regex::Regex>> = RefCell::new(
        lru::LruCache::new(NonZeroUsize::new(64).unwrap())
    );
}

pub(crate) fn with_like_regex<T>(pattern: &str, evaluate: impl FnOnce(&regex::Regex) -> T) -> Result<T, EvaluateError> {
    LIKE_REGEX_CACHE.with(|cache| {
        let mut cache = cache.borrow_mut();
        if !cache.contains(pattern) {
            let regex_pattern = like_pattern_to_regex(pattern);
            let re = regex::Regex::new(&regex_pattern)
                .map_err(|_| EvaluateError::Expression(ExpressionError::TypeMismatch))?;
            cache.put(pattern.to_string(), re);
        }
        // Regex::clone starts a fresh search cache. Borrow the worker-local
        // cached regex for the search so scratch allocations survive each row.
        Ok(evaluate(cache.get(pattern).expect("cached regex")))
    })
}

impl Formula {
    pub(crate) fn evaluate(
        &self,
        variables: &Variables,
        registry: &Arc<FunctionRegistry>,
    ) -> EvaluateResult<Option<bool>> {
        self.evaluate_impl(variables, None, registry)
    }

    /// Evaluate formula with a fallback scope, avoiding merge() allocations.
    pub(crate) fn evaluate_in_scope(
        &self,
        variables: &Variables,
        scope: &Variables,
        registry: &Arc<FunctionRegistry>,
    ) -> EvaluateResult<Option<bool>> {
        self.evaluate_impl(variables, Some(scope), registry)
    }

    pub(crate) fn evaluate_impl(
        &self,
        variables: &Variables,
        scope: Option<&Variables>,
        registry: &Arc<FunctionRegistry>,
    ) -> EvaluateResult<Option<bool>> {
        match self {
            Formula::And(left_formula, right_formula) => {
                let left = left_formula.evaluate_impl(variables, scope, registry)?;
                // Three-valued AND: false dominates — short-circuit
                if left == Some(false) {
                    return Ok(Some(false));
                }
                let right = right_formula.evaluate_impl(variables, scope, registry)?;
                match (left, right) {
                    (_, Some(false)) => Ok(Some(false)),
                    (Some(true), Some(true)) => Ok(Some(true)),
                    _ => Ok(None),
                }
            }
            Formula::Or(left_formula, right_formula) => {
                let left = left_formula.evaluate_impl(variables, scope, registry)?;
                // Three-valued OR: true dominates — short-circuit
                if left == Some(true) {
                    return Ok(Some(true));
                }
                let right = right_formula.evaluate_impl(variables, scope, registry)?;
                match (left, right) {
                    (_, Some(true)) => Ok(Some(true)),
                    (Some(false), Some(false)) => Ok(Some(false)),
                    _ => Ok(None),
                }
            }
            Formula::Not(child_formula) => {
                let child = child_formula.evaluate_impl(variables, scope, registry)?;
                Ok(child.map(|b| !b))
            }
            Formula::Predicate(relation, left_formula, right_formula) => {
                // Fast path: Variable op Constant — avoid expression_value overhead
                // by looking up the variable directly and comparing by reference.
                match (left_formula.as_ref(), right_formula.as_ref()) {
                    (Expression::Variable(pe), Expression::Constant(constant)) if pe.path_segments.len() == 1 => {
                        if let PathSegment::AttrName(ref name) = pe.path_segments[0] {
                            match common::types::scoped_get(variables, scope, name) {
                                Some(val) => return Ok(relation.compare_ref(val, constant)?),
                                None => return Ok(None), // Missing
                            }
                        }
                    }
                    (Expression::Constant(constant), Expression::Variable(pe)) if pe.path_segments.len() == 1 => {
                        if let PathSegment::AttrName(ref name) = pe.path_segments[0] {
                            match common::types::scoped_get(variables, scope, name) {
                                Some(val) => return Ok(relation.compare_ref(constant, val)?),
                                None => return Ok(None),
                            }
                        }
                    }
                    _ => {}
                }
                let result = relation.apply_in_scope(variables, scope, left_formula, right_formula, registry)?;
                Ok(result)
            }
            Formula::Constant(value) => Ok(Some(*value)),
            Formula::IsNull(expr) => {
                let val = expr.expression_value_impl(variables, scope, registry)?;
                Ok(Some(val == Value::Null))
            }
            Formula::IsNotNull(expr) => {
                let val = expr.expression_value_impl(variables, scope, registry)?;
                Ok(Some(val != Value::Null))
            }
            Formula::IsMissing(expr) => {
                let val = expr.expression_value_impl(variables, scope, registry)?;
                Ok(Some(val == Value::Missing))
            }
            Formula::IsNotMissing(expr) => {
                let val = expr.expression_value_impl(variables, scope, registry)?;
                Ok(Some(val != Value::Missing))
            }
            Formula::ExpressionPredicate(expr) => {
                let val = expr.expression_value_impl(variables, scope, registry)?;
                match val {
                    Value::Boolean(b) => Ok(Some(b)),
                    Value::Null | Value::Missing => Ok(None),
                    _ => Ok(Some(true)), // non-null, non-missing values are truthy
                }
            }
            Formula::Like(expr, pattern_expr) => {
                let val = expr.expression_value_impl(variables, scope, registry)?;
                let pattern = pattern_expr.expression_value_impl(variables, scope, registry)?;
                match (&val, &pattern) {
                    (Value::Null, _) | (_, Value::Null) => Ok(None),
                    (Value::Missing, _) | (_, Value::Missing) => Ok(None),
                    (Value::String(s), Value::String(p)) => Ok(Some(with_like_regex(p, |re| re.is_match(s))?)),
                    _ => Err(EvaluateError::Expression(ExpressionError::TypeMismatch)),
                }
            }
            Formula::NotLike(expr, pattern_expr) => {
                let val = expr.expression_value_impl(variables, scope, registry)?;
                let pattern = pattern_expr.expression_value_impl(variables, scope, registry)?;
                match (&val, &pattern) {
                    (Value::Null, _) | (_, Value::Null) => Ok(None),
                    (Value::Missing, _) | (_, Value::Missing) => Ok(None),
                    (Value::String(s), Value::String(p)) => Ok(Some(!with_like_regex(p, |re| re.is_match(s))?)),
                    _ => Err(EvaluateError::Expression(ExpressionError::TypeMismatch)),
                }
            }
            Formula::In(expr, list) => {
                let val = expr.expression_value_impl(variables, scope, registry)?;
                match &val {
                    Value::Null | Value::Missing => Ok(None),
                    _ => {
                        let mut has_null = false;
                        for item_expr in list {
                            let item = item_expr.expression_value_impl(variables, scope, registry)?;
                            if item == Value::Null || item == Value::Missing {
                                has_null = true;
                                continue;
                            }
                            if val == item {
                                return Ok(Some(true));
                            }
                        }
                        if has_null { Ok(None) } else { Ok(Some(false)) }
                    }
                }
            }
            Formula::NotIn(expr, list) => {
                let val = expr.expression_value_impl(variables, scope, registry)?;
                match &val {
                    Value::Null | Value::Missing => Ok(None),
                    _ => {
                        let mut has_null = false;
                        for item_expr in list {
                            let item = item_expr.expression_value_impl(variables, scope, registry)?;
                            if item == Value::Null || item == Value::Missing {
                                has_null = true;
                                continue;
                            }
                            if val == item {
                                return Ok(Some(false));
                            }
                        }
                        if has_null { Ok(None) } else { Ok(Some(true)) }
                    }
                }
            }
        }
    }

    /// Flatten an AND tree into a list of conjuncts for adaptive reordering.
    pub(crate) fn flatten_and(self) -> Vec<Formula> {
        let mut conjuncts = Vec::new();
        Self::flatten_and_recursive(self, &mut conjuncts);
        conjuncts
    }

    fn flatten_and_recursive(formula: Formula, out: &mut Vec<Formula>) {
        match formula {
            Formula::And(left, right) => {
                Self::flatten_and_recursive(*left, out);
                Self::flatten_and_recursive(*right, out);
            }
            other => out.push(other),
        }
    }

    /// Fold constant sub-expressions and simplify boolean logic.
    /// Rewrites AND/OR with constant arms, NOT of constants, and
    /// comparisons of two constants into `Formula::Constant`.
    pub(crate) fn fold_constants(self) -> Formula {
        match self {
            Formula::And(left, right) => {
                let left = left.fold_constants();
                let right = right.fold_constants();
                match (&left, &right) {
                    (Formula::Constant(true), _) => right,
                    (_, Formula::Constant(true)) => left,
                    (Formula::Constant(false), _) | (_, Formula::Constant(false)) => Formula::Constant(false),
                    _ => Formula::And(Box::new(left), Box::new(right)),
                }
            }
            Formula::Or(left, right) => {
                let left = left.fold_constants();
                let right = right.fold_constants();
                match (&left, &right) {
                    (Formula::Constant(true), _) | (_, Formula::Constant(true)) => Formula::Constant(true),
                    (Formula::Constant(false), _) => right,
                    (_, Formula::Constant(false)) => left,
                    _ => Formula::Or(Box::new(left), Box::new(right)),
                }
            }
            Formula::Not(inner) => {
                let inner = inner.fold_constants();
                match inner {
                    Formula::Constant(b) => Formula::Constant(!b),
                    other => Formula::Not(Box::new(other)),
                }
            }
            Formula::Predicate(ref rel, ref left, ref right) => {
                if let (Expression::Constant(lv), Expression::Constant(rv)) = (left.as_ref(), right.as_ref()) {
                    if let Some(result) = Self::evaluate_constant_comparison(rel, lv, rv) {
                        return Formula::Constant(result);
                    }
                }
                self
            }
            other => other,
        }
    }

    /// Evaluate a comparison of two constant values at compile time.
    fn evaluate_constant_comparison(rel: &Relation, left: &Value, right: &Value) -> Option<bool> {
        match (left, right) {
            (Value::Int(a), Value::Int(b)) => Some(match rel {
                Relation::Equal => a == b,
                Relation::NotEqual => a != b,
                Relation::MoreThan => a > b,
                Relation::LessThan => a < b,
                Relation::GreaterEqual => a >= b,
                Relation::LessEqual => a <= b,
            }),
            (Value::Float(a), Value::Float(b)) => Some(match rel {
                Relation::Equal => a == b,
                Relation::NotEqual => a != b,
                Relation::MoreThan => a > b,
                Relation::LessThan => a < b,
                Relation::GreaterEqual => a >= b,
                Relation::LessEqual => a <= b,
            }),
            (Value::String(a), Value::String(b)) => Some(match rel {
                Relation::Equal => a == b,
                Relation::NotEqual => a != b,
                Relation::MoreThan => a > b,
                Relation::LessThan => a < b,
                Relation::GreaterEqual => a >= b,
                Relation::LessEqual => a <= b,
            }),
            (Value::Boolean(a), Value::Boolean(b)) => match rel {
                Relation::Equal => Some(a == b),
                Relation::NotEqual => Some(a != b),
                _ => None,
            },
            _ => None,
        }
    }
}

/// Parameters extracted when a streaming GroupBy pattern is detected.
struct TimeBucketGroupByParams<'a> {
    timestamp_column: String,
    bucket_interval: String,
    bucket_alias: String,
    map_source: &'a Node,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogicalJoinType {
    Inner,
    Left,
    Right,
}

#[derive(Debug, Clone, PartialEq, Eq)]
// Public only so feature-gated external benchmarks can construct plans.
#[allow(private_interfaces)]
pub enum Node {
    DataSource(DataSource, Vec<common::types::Binding>),
    Filter(Box<Node>, Box<Formula>),
    Map(Vec<Named>, Box<Node>),
    GroupBy(Vec<PathExpr>, Vec<NamedAggregate>, Box<Node>),
    Limit(u32, Box<Node>),
    OrderBy(Vec<PathExpr>, Vec<Ordering>, Box<Node>),
    Distinct(Box<Node>),
    CrossJoin(Box<Node>, Box<Node>),
    LeftJoin(Box<Node>, Box<Node>, Box<Formula>),
    HashJoin {
        left: Box<Node>,
        right: Box<Node>,
        equi_keys: Vec<(PathExpr, PathExpr)>,
        residual: Option<Box<Formula>>,
        join_type: LogicalJoinType,
    },
    Union(Box<Node>, Box<Node>),
    Intersect(Box<Node>, Box<Node>, bool),
    Except(Box<Node>, Box<Node>, bool),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchFallback {
    pub node: &'static str,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExecutionPipeline {
    Batch,
    Row(BatchFallback),
}

/// Preserve the selected execution representation until the output boundary.
pub(crate) enum ExecutionStream {
    Rows(Box<dyn RecordStream>),
    Batches(Box<dyn BatchStream>),
    /// The rows of a `SELECT *` as batches whose last column is each row's line; the record
    /// is decoded from it where the row is written (`star_scan`).
    StarLines(Box<dyn BatchStream>),
}

impl ExecutionStream {
    pub(crate) fn into_rows(self) -> Box<dyn RecordStream> {
        match self {
            Self::Rows(rows) => rows,
            Self::Batches(batches) => Box::new(BatchToRowAdapter::new(batches)),
            Self::StarLines(batches) => Box::new(crate::execution::star_scan::StarRecordStream::new(batches)),
        }
    }
}

/// A `SELECT *` the batch pipeline can run with late materialization (`star_scan`).
struct StarPlan<'a> {
    /// The scan below the projection: the data source, or a filter over it.
    source: &'a Node,
    filter: Option<&'a Formula>,
    order: Option<(&'a [PathExpr], &'a [Ordering])>,
    limit: Option<usize>,
}

/// Normalize auto once at the query boundary; worker queues remain bounded.
pub(crate) fn resolve_threads(requested: usize) -> usize {
    if requested == 0 {
        std::thread::available_parallelism().map_or(1, |n| n.get())
    } else {
        requested
    }
}

fn projected_reader(format: &str, fields: Option<&JsonProjection>) -> ReaderBuilder {
    let builder = ReaderBuilder::new(format.to_string());
    if format == "jsonl" {
        if let Some(fields) = fields {
            return builder.with_json_projection(fields.clone());
        }
    }
    builder
}

#[derive(Clone, Copy)]
pub(crate) struct BatchOptions<'a> {
    pub(crate) threads: usize,
    pub(crate) json_fields: Option<&'a JsonProjection>,
    pub(crate) scoped_projections: Option<&'a crate::execution::field_analysis::ScopedProjections>,
    pub(crate) memory: &'a crate::execution::memory::MemoryTracker,
    /// The reader of the fixed-format sources at and below the node whose children are being
    /// built ([`Node::fixed_scan_below`]).
    pub(crate) fixed_scan: crate::execution::batch_scan::FixedScanMode,
    /// Whether the hash joins at and below the node may build on their left input.
    pub(crate) join_build: crate::execution::join_build::JoinBuild,
}

impl BatchOptions<'_> {
    /// The options for building the children of `node`, given those of its parent.
    pub(crate) fn below(self, node: &Node, variables: &Variables) -> Self {
        Self {
            fixed_scan: node.fixed_scan_below(self.fixed_scan, self.json_fields.is_some(), variables),
            ..self
        }
    }
}

/// `ORDER BY … LIMIT k` runs per-task bounded heaps only up to this `k`. Each in-flight task
/// retains up to `k` rows (plus the queued candidate batches), so a huge LIMIT would multiply
/// retained rows by the worker count where the single consumer heap retains `k` in all; above
/// the cap the consumer-side heap alone runs, as before.
pub(crate) const PARALLEL_TOP_N_MAX_LIMIT: usize = 16_384;

impl Node {
    pub fn execution_pipeline(&self) -> ExecutionPipeline {
        self.execution_pipeline_with_variables(&Variables::new())
    }

    /// `SELECT * FROM <JSONL files> [WHERE p] [ORDER BY k, … [LIMIT n]]`, where the sort keys
    /// are fields of the records. A LIMIT without ORDER BY is excluded (it must stay
    /// demand-driven on the row reader), and so is LIMIT 0, which reads nothing.
    fn star_plan(&self) -> Option<StarPlan<'_>> {
        let (order, limit, map) = match self {
            Node::Limit(count, inner) => match inner.as_ref() {
                Node::OrderBy(keys, orderings, map) if *count > 0 => (
                    Some((keys.as_slice(), orderings.as_slice())),
                    Some(*count as usize),
                    map.as_ref(),
                ),
                _ => return None,
            },
            Node::OrderBy(keys, orderings, map) => (Some((keys.as_slice(), orderings.as_slice())), None, map.as_ref()),
            map @ Node::Map(..) => (None, None, map),
            _ => return None,
        };
        let Node::Map(named, source) = map else {
            return None;
        };
        if !matches!(named.as_slice(), [Named::Star]) {
            return None;
        }
        let (filter, scan) = match source.as_ref() {
            Node::Filter(scan, formula) => (Some(formula.as_ref()), scan.as_ref()),
            scan => (None, scan),
        };
        let Node::DataSource(DataSource::File(_, format, _) | DataSource::Files(_, format, _), bindings) = scan else {
            return None;
        };
        if format != "jsonl" || !bindings.is_empty() {
            return None;
        }
        if let Some((keys, _)) = order {
            let single_name = |path: &PathExpr| matches!(path.path_segments.as_slice(), [PathSegment::AttrName(_)]);
            if !keys.iter().all(single_name) {
                return None;
            }
        }
        Some(StarPlan {
            source: source.as_ref(),
            filter,
            order,
            limit,
        })
    }

    /// The scan of a star plan as an ordinary batch plan — the sort keys and the line column
    /// projected from the filtered source — with the JSON projection it reads. `None` when the
    /// batch pipeline does not support the filter.
    fn star_scan(plan: &StarPlan<'_>, variables: &Variables) -> Option<(Node, JsonProjection)> {
        use crate::execution::field_analysis::{LINE_COLUMN, star_scan_projection};
        let keys = plan.order.map_or(&[][..], |(keys, _)| keys);
        let projection = star_scan_projection(plan.filter, keys, variables)?;
        let mut columns: Vec<&PathExpr> = Vec::new();
        for key in keys {
            // A name that is a query variable is not a field, and a repeated key is one column.
            let is_field =
                matches!(key.path_segments.as_slice(), [PathSegment::AttrName(name)] if !variables.contains_key(name));
            if is_field && !columns.contains(&key) {
                columns.push(key);
            }
        }
        let line = PathExpr::new(vec![PathSegment::AttrName(LINE_COLUMN.to_string())]);
        columns.push(&line);
        let named = columns
            .into_iter()
            .map(|path| Named::Expression(Expression::Variable(path.clone()), None))
            .collect();
        let scan = Node::Map(named, Box::new(plan.source.clone()));
        scan.batch_support(true, None, variables).ok()?;
        Some((scan, projection))
    }

    /// Runs a star plan: scan, filter and sort in batches, records decoded at the output.
    fn try_star_stream(
        &self,
        variables: &Variables,
        registry: &Arc<FunctionRegistry>,
        threads: usize,
        memory: &crate::execution::memory::MemoryTracker,
    ) -> Option<CreateStreamResult<ExecutionStream>> {
        let plan = self.star_plan()?;
        let (scan, projection) = Self::star_scan(&plan, variables)?;
        let stream = match scan.try_get_batch(variables, registry, &[], threads, Some(&projection), None, memory)? {
            Ok(stream) => stream,
            Err(error) => return Some(Err(error)),
        };
        let stream: Box<dyn BatchStream> = match (plan.order, plan.limit) {
            (Some((keys, orderings)), Some(limit)) => Box::new(
                crate::execution::batch_orderby::BatchOrderByOperator::new_top_n(
                    stream,
                    keys.to_vec(),
                    orderings.to_vec(),
                    limit,
                )
                .with_memory_tracker(memory.clone())
                .with_threads(threads),
            ),
            (Some((keys, orderings)), None) => Box::new(
                crate::execution::batch_orderby::BatchOrderByOperator::new(stream, keys.to_vec(), orderings.to_vec())
                    .with_memory_tracker(memory.clone())
                    .with_threads(threads),
            ),
            (None, _) => stream,
        };
        Some(Ok(ExecutionStream::StarLines(stream)))
    }

    pub fn execution_pipeline_with_variables(&self, variables: &Variables) -> ExecutionPipeline {
        if self
            .star_plan()
            .is_some_and(|plan| Self::star_scan(&plan, variables).is_some())
        {
            return ExecutionPipeline::Batch;
        }
        if matches!(self, Node::DataSource(..)) {
            return ExecutionPipeline::Row(BatchFallback {
                node: "DataSource",
                reason: "bare scans use the row reader".to_string(),
            });
        }

        let scoped = crate::execution::field_analysis::extract_scoped_projections(self);
        match self.batch_support(
            crate::execution::field_analysis::extract_required_root_names(self).is_some(),
            scoped.as_ref(),
            variables,
        ) {
            Ok(()) => ExecutionPipeline::Batch,
            Err(fallback) => ExecutionPipeline::Row(fallback),
        }
    }

    fn batch_support(
        &self,
        projected_json: bool,
        scoped: Option<&crate::execution::field_analysis::ScopedProjections>,
        variables: &Variables,
    ) -> Result<(), BatchFallback> {
        self.batch_support_with(projected_json, scoped, variables, true)
    }

    /// `batch_support`, or with `fixed_projections` off the rule it had while computed
    /// projections over fixed-format sources, and every plan over a regex-format source, still
    /// ran on the row pipeline; that rule decides which reader a fixed-format source keeps
    /// ([`Node::fixed_scan_below`]).
    fn batch_support_with(
        &self,
        projected_json: bool,
        scoped: Option<&crate::execution::field_analysis::ScopedProjections>,
        variables: &Variables,
        fixed_projections: bool,
    ) -> Result<(), BatchFallback> {
        match self {
            Node::DataSource(data_source, bindings) => {
                let has_json_proj = match bindings.as_slice() {
                    [] => projected_json,
                    [b] if b.path_expr.path_segments.is_empty() && b.idx_name.is_none() => {
                        let Some(sp) = scoped else {
                            return Err(BatchFallback {
                                node: "DataSource",
                                reason: "table bindings require row projection".to_string(),
                            });
                        };
                        sp.by_alias.contains_key(&b.name)
                    }
                    _ => {
                        return Err(BatchFallback {
                            node: "DataSource",
                            reason: "table bindings require row projection".to_string(),
                        });
                    }
                };
                let format = match data_source {
                    DataSource::File(_, format, _) | DataSource::Files(_, format, _) => format,
                    DataSource::Stdin(_, _) => {
                        return Err(BatchFallback {
                            node: "DataSource",
                            reason: "stdin uses the row reader".to_string(),
                        });
                    }
                };
                if crate::execution::datasource::is_regex_format(format) {
                    // A regex format's scan reads the captures the query names, or all of them
                    // when it reads whole records; an aliased table needs its own projection.
                    // Under the earlier rule these sources were read by the row reader.
                    if !fixed_projections {
                        return Err(BatchFallback {
                            node: "DataSource",
                            reason: format!("dynamic format `{format}`"),
                        });
                    }
                    if !bindings.is_empty() && !has_json_proj {
                        return Err(BatchFallback {
                            node: "DataSource",
                            reason: "table bindings require row projection".to_string(),
                        });
                    }
                } else if crate::execution::datasource::is_dynamic_format(format) && !has_json_proj {
                    return Err(BatchFallback {
                        node: "DataSource",
                        reason: format!("dynamic format `{format}`"),
                    });
                }
                if matches!(data_source, DataSource::Files(paths, _, _) if paths.is_empty()) {
                    return Err(BatchFallback {
                        node: "DataSource",
                        reason: "empty file list".to_string(),
                    });
                }
                Ok(())
            }
            Node::Filter(source, _) | Node::Distinct(source) => {
                source.batch_support_with(projected_json, scoped, variables, fixed_projections)
            }
            Node::Limit(_, source) => {
                if source.prefix_requires_row_scan() {
                    return Err(BatchFallback {
                        node: "Limit",
                        reason: "prefix LIMIT keeps expression evaluation and JSON parsing demand-driven".into(),
                    });
                }
                source.batch_support_with(projected_json, scoped, variables, fixed_projections)
            }
            Node::OrderBy(keys, _, source) => {
                if keys.iter().any(|path| {
                    path.path_segments.len() != 1 || !matches!(path.path_segments[0], PathSegment::AttrName(_))
                }) {
                    return Err(BatchFallback {
                        node: "OrderBy",
                        reason: "nested sort keys require row path evaluation".into(),
                    });
                }
                source.batch_support_with(projected_json, scoped, variables, fixed_projections)
            }
            Node::Map(named_list, source) => {
                let is_simple = crate::execution::pipeline::planner::is_simple_projection(named_list, scoped);
                if !is_simple && !BatchExpressionOperator::supports(named_list) {
                    return Err(BatchFallback {
                        node: "Map",
                        reason: "unsupported projection expression (subquery or wildcard scope)".to_string(),
                    });
                }
                if !fixed_projections && !is_simple && !source.reads_only_jsonl() {
                    return Err(BatchFallback {
                        node: "Map",
                        reason: "computed projections over fixed formats ran on rows".into(),
                    });
                }
                if named_list.iter().any(|named| matches!(named, Named::Star))
                    && matches!(source.as_ref(), Node::DataSource(..))
                {
                    return Err(BatchFallback {
                        node: "Map",
                        reason: "bare SELECT * avoids a column-to-row round trip".to_string(),
                    });
                }
                source.batch_support_with(projected_json, scoped, variables, fixed_projections)
            }
            Node::GroupBy(keys, _, source) => {
                if let Some(params) = Self::detect_time_bucket_groupby(keys, source, variables) {
                    params
                        .map_source
                        .batch_support_with(projected_json, scoped, variables, fixed_projections)
                } else {
                    source.batch_support_with(projected_json, scoped, variables, fixed_projections)
                }
            }
            Node::CrossJoin(..) => Err(BatchFallback {
                node: "CrossJoin",
                reason: "join execution is row-based".to_string(),
            }),
            Node::LeftJoin(..) => Err(BatchFallback {
                node: "LeftJoin",
                reason: "join execution is row-based".to_string(),
            }),
            Node::HashJoin {
                left,
                right,
                equi_keys,
                residual,
                ..
            } => {
                if equi_keys.is_empty() || scoped.is_none() {
                    return Err(BatchFallback {
                        node: "HashJoin",
                        reason: "join requires explicit per-table projections".to_string(),
                    });
                }
                if residual
                    .as_ref()
                    .is_some_and(|r| !crate::execution::batch_expression::BoundFormula::supports(r))
                {
                    return Err(BatchFallback {
                        node: "HashJoin",
                        reason: "unsupported join residual predicate".to_string(),
                    });
                }
                left.batch_support_with(projected_json, scoped, variables, fixed_projections)?;
                right.batch_support_with(projected_json, scoped, variables, fixed_projections)
            }
            Node::Union(left, right) | Node::Intersect(left, right, _) | Node::Except(left, right, _) => {
                // Each branch of a set operation is an independent query with its own
                // required JSON / scoped projections.
                let left_proj = left.required_json_projection(variables);
                let left_scoped = crate::execution::field_analysis::extract_scoped_projections(left);
                left.batch_support_with(left_proj.is_some(), left_scoped.as_ref(), variables, fixed_projections)?;
                let right_proj = right.required_json_projection(variables);
                let right_scoped = crate::execution::field_analysis::extract_scoped_projections(right);
                right.batch_support_with(
                    right_proj.is_some(),
                    right_scoped.as_ref(),
                    variables,
                    fixed_projections,
                )
            }
        }
    }

    /// Walk down the plan tree to find the datasource format and path.
    fn find_datasource_format(&self) -> Option<(String, std::path::PathBuf)> {
        match self {
            Node::DataSource(DataSource::File(path, format, _), _) => Some((format.clone(), path.clone())),
            Node::DataSource(DataSource::Files(paths, format, _), _) => {
                paths.first().map(|path| (format.clone(), path.clone()))
            }
            Node::Filter(source, _)
            | Node::Map(_, source)
            | Node::Limit(_, source)
            | Node::Distinct(source)
            | Node::OrderBy(_, _, source) => source.find_datasource_format(),
            Node::GroupBy(_, _, source) => source.find_datasource_format(),
            _ => None,
        }
    }

    /// Whether every source below this node is JSONL, whose batch scan has the row reader's
    /// values and errors.
    fn reads_only_jsonl(&self) -> bool {
        match self {
            Node::HashJoin { left, right, .. }
            | Node::Union(left, right)
            | Node::Intersect(left, right, _)
            | Node::Except(left, right, _) => left.reads_only_jsonl() && right.reads_only_jsonl(),
            Node::Filter(source, _)
            | Node::Map(_, source)
            | Node::Limit(_, source)
            | Node::Distinct(source)
            | Node::OrderBy(_, _, source)
            | Node::GroupBy(_, _, source) => source.reads_only_jsonl(),
            _ => self
                .find_datasource_format()
                .is_some_and(|(format, _)| format == "jsonl"),
        }
    }

    /// The reader of the fixed-format sources (ELB, ALB, S3, Squid) at and below this node,
    /// given the one of its parent (`RowCompatible` above the root).
    ///
    /// The lenient batch scan and the row reader disagree: the scan strips the quotes of a
    /// string, skips blank lines, ends tokens differently and fails on a token that does not
    /// parse only in the fields the query reads; the row reader keeps the quotes, fails on
    /// such a token in any field, and returns a record of NULLs for a blank line. Which of
    /// the two a source had was decided by where batch execution began: a plan with a computed
    /// projection over a fixed-format source ran on rows from the root down to the first
    /// subtree that could run in batches without one (lenient from there on), and a source
    /// reached on rows was read by the row reader. Now that such projections run in batches,
    /// every source keeps the reader it had: this is that descent.
    pub(crate) fn fixed_scan_below(
        &self,
        parent: crate::execution::batch_scan::FixedScanMode,
        projected_json: bool,
        variables: &Variables,
    ) -> crate::execution::batch_scan::FixedScanMode {
        use crate::execution::batch_scan::FixedScanMode;
        if parent == FixedScanMode::Lenient || matches!(self, Node::DataSource(..)) {
            return parent;
        }
        let scoped = crate::execution::field_analysis::extract_scoped_projections(self);
        match self.batch_support_with(projected_json, scoped.as_ref(), variables, false) {
            Ok(()) => FixedScanMode::Lenient,
            Err(_) => FixedScanMode::RowCompatible,
        }
    }

    fn prefix_requires_row_scan(&self) -> bool {
        match self {
            Node::DataSource(DataSource::File(_, format, _) | DataSource::Files(_, format, _), _) => format == "jsonl",
            Node::Map(_, source) | Node::Filter(source, _) | Node::Distinct(source) | Node::Limit(_, source) => {
                source.prefix_requires_row_scan()
            }
            Node::HashJoin { left, .. } => left.prefix_requires_row_scan(),
            // These operators must consume all input before LIMIT can emit.
            Node::OrderBy(..) | Node::GroupBy(..) => false,
            // UNION ALL streams left then right lazily; preserve demand-driven prefix LIMIT.
            Node::Union(left, right) => left.prefix_requires_row_scan() || right.prefix_requires_row_scan(),
            _ => false,
        }
    }

    /// A JSON prefix LIMIT must not parse or evaluate rows after the requested
    /// result, including plain column projections. Row Map/Filter/Distinct stages
    /// preserve that demand all the way to the reader, not merely an outer mask
    /// applied after a JSON batch has already been parsed.
    fn get_expression_prefix_rows(
        &self,
        variables: Variables,
        registry: Arc<FunctionRegistry>,
        threads: usize,
        memory: crate::execution::memory::MemoryTracker,
        required_roots: Option<&JsonProjection>,
    ) -> CreateStreamResult<Box<dyn RecordStream>> {
        match self {
            Node::Map(named, source) => {
                let child = source.get_expression_prefix_rows(
                    variables.clone(),
                    registry.clone(),
                    threads,
                    memory,
                    required_roots,
                )?;
                Ok(Box::new(MapStream::new(named.clone(), variables, child, registry)))
            }
            Node::Filter(source, formula) => {
                let child = source.get_expression_prefix_rows(
                    variables.clone(),
                    registry.clone(),
                    threads,
                    memory,
                    required_roots,
                )?;
                Ok(Box::new(FilterStream::new(
                    *formula.clone(),
                    variables,
                    child,
                    registry,
                )))
            }
            Node::Distinct(source) => {
                let child =
                    source.get_expression_prefix_rows(variables, registry, threads, memory.clone(), required_roots)?;
                Ok(Box::new(DistinctStream::new_with_memory_tracker(child, memory)))
            }
            Node::Limit(count, source) => {
                let child = source.get_expression_prefix_rows(variables, registry, threads, memory, required_roots)?;
                Ok(Box::new(LimitStream::new(*count, child)))
            }
            _ => self.get_with_context(variables, registry, threads, memory, required_roots),
        }
    }

    /// Compute the set of field indices needed by this plan tree.
    /// Returns an empty vec for JSONL or when the format is unknown.
    pub(crate) fn compute_required_fields_for_batch(&self) -> Vec<usize> {
        if let Some((format, _)) = self.find_datasource_format() {
            if !crate::execution::datasource::is_dynamic_format(&format) {
                let schema = LogSchema::from_format(&format);
                return crate::execution::field_analysis::extract_required_fields(self, &schema);
            }
        }
        vec![]
    }

    /// Detect if a single aggregate can be pushed into the scan operator.
    fn detect_scan_aggregation(agg: &NamedAggregate) -> Option<crate::execution::batch_scan::ScanAggregation> {
        use crate::execution::batch_scan::ScanAggregation;
        match &agg.aggregate {
            Aggregate::Count(_, Named::Star) => Some(ScanAggregation::CountStar),
            // Column aggregates need validity checks. Leave them to the typed
            // aggregate operator rather than substituting a row count.
            _ => None,
        }
    }

    /// Aggregates read their already-computed projection, rather than evaluating
    /// the input expression a second time against a row that no longer contains
    /// its source fields. SQL literals are direct constants; resolving external
    /// scope bindings also supports plans constructed through the library API.
    pub(crate) fn materialized_aggregate_inputs(
        aggregates: &[NamedAggregate],
        source: &Node,
        variables: &Variables,
    ) -> Vec<NamedAggregate> {
        use crate::execution::batch_expression::resolve_literal_names;
        let mut resolved = aggregates.to_vec();
        let Node::Map(projections, _) = source else {
            return resolved;
        };
        let outputs: Vec<_> = projections
            .iter()
            .enumerate()
            .map(|(index, projection)| match projection {
                Named::Expression(_, alias) => Some(alias.clone().unwrap_or_else(|| format!("_{index}"))),
                Named::Star => None,
            })
            .collect();
        // Equal-looking occurrences can call volatile functions. Each aggregate
        // consumes its own projected occurrence, not another occurrence's value.
        let mut assigned = vec![false; projections.len()];
        for aggregate in &mut resolved {
            let named = match &mut aggregate.aggregate {
                Aggregate::Avg(_, named)
                | Aggregate::Count(_, named)
                | Aggregate::Sum(_, named)
                | Aggregate::Min(_, named)
                | Aggregate::Max(_, named)
                | Aggregate::First(_, named)
                | Aggregate::Last(_, named)
                | Aggregate::ApproxCountDistinct(_, named) => named,
                _ => continue,
            };
            let Named::Expression(expression, _) = named else {
                continue;
            };
            if matches!(expression, Expression::Variable(_)) {
                continue;
            }
            let target = resolve_literal_names(expression, variables);
            for (index, projection) in projections.iter().enumerate() {
                if assigned[index] {
                    continue;
                }
                let Named::Expression(projected, _) = projection else {
                    continue;
                };
                let output = outputs[index].as_ref().unwrap();
                // An overwritten alias no longer denotes this expression. A
                // later star can also overwrite it; keep such shapes unchanged.
                if outputs[index + 1..]
                    .iter()
                    .any(|later| later.as_ref().is_none_or(|later| later == output))
                {
                    continue;
                }
                if resolve_literal_names(projected, variables) == target {
                    assigned[index] = true;
                    *expression = Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(output.clone())]));
                    break;
                }
            }
        }
        resolved
    }

    /// Try to build a scan operator with aggregation pushed down.
    /// Returns None if the source doesn't resolve to a simple DataSource or Filter(DataSource).
    fn try_build_scan_with_aggregation(
        source: &Node,
        _scan_agg_hint: &crate::execution::batch_scan::ScanAggregation,
        output_name: &str,
        variables: &Variables,
        registry: &Arc<FunctionRegistry>,
        threads: usize,
        memory: &crate::execution::memory::MemoryTracker,
    ) -> Option<CreateStreamResult<Box<dyn BatchStream>>> {
        use crate::execution::batch_scan::ScanAggregation;

        // Walk through Map nodes to get to the actual data source
        let (inner_source, formula_opt) = match source {
            Node::Map(_, child) => match child.as_ref() {
                Node::Filter(ds, formula) => (ds.as_ref(), Some(formula.as_ref())),
                Node::DataSource(..) => (child.as_ref(), None),
                _ => return None,
            },
            Node::Filter(ds, formula) => (ds.as_ref(), Some(formula.as_ref())),
            Node::DataSource(..) => (source, None),
            _ => return None,
        };

        let (path, _file_format, schema) = match inner_source {
            Node::DataSource(DataSource::File(path, file_format, _), bindings) => {
                if !bindings.is_empty() || crate::execution::datasource::is_dynamic_format(file_format) {
                    return None;
                }
                (path, file_format, LogSchema::from_format(file_format))
            }
            _ => return None,
        };

        let scan_agg = ScanAggregation::CountStar;

        // Determine filter fields if there's a predicate
        let (filter_fields, pushed_pred): (Vec<usize>, PushedPredicate) = if let Some(formula) = formula_opt {
            let ff = crate::execution::field_analysis::extract_fields_from_formula(formula, &schema);
            (ff, Some((formula.clone(), variables.clone(), registry.clone())))
        } else {
            (vec![], None)
        };

        // For COUNT(*), we don't need any projected fields — use a minimal schema
        let agg_name = output_name.to_string();
        let batch_schema = BatchSchema {
            names: vec![agg_name.clone()],
            types: vec![ColumnType::Int64],
        };

        if threads > 1 {
            if let Some(input) = parallel::open_parallel_input(path) {
                return Some(
                    parallel::ParallelBatchStream::new_count(
                        input,
                        threads,
                        schema,
                        filter_fields,
                        pushed_pred,
                        agg_name,
                        registry.clone(),
                        memory.clone(),
                    )
                    .map(|stream| Box::new(stream) as Box<dyn BatchStream>)
                    .map_err(|_| CreateStreamError::Io),
                );
            }
        }
        match crate::execution::datasource::open_path(path) {
            Ok(file) => {
                let reader: Box<dyn std::io::BufRead> = Box::new(std::io::BufReader::new(file));
                // Use filter_fields as both projected and filter fields
                // (we only need them for predicate evaluation)
                let projected = if filter_fields.is_empty() {
                    vec![0] // need at least one field for schema
                } else {
                    filter_fields.clone()
                };
                let scan = BatchScanOperator::new(reader, schema, projected, filter_fields, pushed_pred)
                    .with_scan_aggregation(scan_agg, batch_schema);
                Some(Ok(Box::new(scan) as Box<dyn BatchStream>))
            }
            Err(_) => Some(Err(CreateStreamError::Io)),
        }
    }

    /// Build worker-local associative states directly above each scan, then
    /// merge the states in input order without moving input batches to the parent.
    fn try_build_parallel_aggregation(
        keys: &[PathExpr],
        aggregates: &[NamedAggregate],
        source: &Node,
        variables: &Variables,
        registry: &Arc<FunctionRegistry>,
        required_fields: &[usize],
        options: BatchOptions<'_>,
    ) -> Option<CreateStreamResult<Box<dyn BatchStream>>> {
        crate::execution::pipeline::planner::try_build_parallel_aggregation(
            keys,
            aggregates,
            source,
            variables,
            registry,
            required_fields,
            options,
            None,
        )
    }

    /// `ORDER BY … LIMIT k`: keep a bounded heap of `k` candidates per parallel task instead
    /// of sending every row to the consumer.
    #[allow(clippy::too_many_arguments)]
    fn try_build_parallel_top_n(
        sort_columns: &[PathExpr],
        orderings: &[Ordering],
        row_limit: Option<usize>,
        source: &Node,
        variables: &Variables,
        registry: &Arc<FunctionRegistry>,
        required_fields: &[usize],
        options: BatchOptions<'_>,
    ) -> Option<CreateStreamResult<Box<dyn BatchStream>>> {
        crate::execution::pipeline::planner::try_build_parallel_top_n(
            sort_columns,
            orderings,
            row_limit,
            source,
            variables,
            registry,
            required_fields,
            options,
        )
    }

    /// `SELECT DISTINCT` as grouping by every projected column, with no aggregates.
    fn try_build_parallel_distinct(
        source: &Node,
        variables: &Variables,
        registry: &Arc<FunctionRegistry>,
        required_fields: &[usize],
        options: BatchOptions<'_>,
    ) -> Option<CreateStreamResult<Box<dyn BatchStream>>> {
        crate::execution::pipeline::planner::try_build_parallel_distinct(
            source,
            variables,
            registry,
            required_fields,
            options,
        )
    }

    /// Detect a constant time-bucket projection that can use typed batches.
    ///
    /// Requirements:
    /// 1. Exactly one GROUP BY key
    /// 2. Child is a Map node containing a time_bucket() function call
    ///    that aliases to the group key name
    /// 3. Underlying data source has typed timestamps (ELB or ALB).
    fn detect_time_bucket_groupby<'a>(
        keys: &[PathExpr],
        source: &'a Node,
        variables: &Variables,
    ) -> Option<TimeBucketGroupByParams<'a>> {
        // Must have exactly one GROUP BY key
        if keys.len() != 1 {
            return None;
        }
        let key_name = match keys[0].path_segments.first()? {
            PathSegment::AttrName(name) => name.clone(),
            _ => return None,
        };

        // Child must be a Map node
        let (named_list, map_source) = match source {
            Node::Map(named_list, map_source) => (named_list, map_source.as_ref()),
            _ => return None,
        };

        // Find the time_bucket() call in the Map's named list that aliases to key_name
        for named in named_list {
            if let Named::Expression(Expression::Function(func_name, args), Some(alias)) = named {
                if func_name == "time_bucket" && alias == &key_name && args.len() == 2 {
                    // Extract interval string from first argument
                    let interval = match &args[0] {
                        Named::Expression(Expression::Constant(Value::String(s)), _) => s.to_string(),
                        Named::Expression(Expression::Variable(path), _) if path.path_segments.len() == 1 => {
                            let PathSegment::AttrName(name) = &path.path_segments[0] else {
                                return None;
                            };
                            let Some(Value::String(value)) = variables.get(name) else {
                                return None;
                            };
                            value.to_string()
                        }
                        _ => return None,
                    };
                    // Extract timestamp column name from second argument
                    let ts_col = match &args[1] {
                        Named::Expression(Expression::Variable(path), _) if path.path_segments.len() == 1 => {
                            match path.path_segments.last()? {
                                PathSegment::AttrName(name) => name.clone(),
                                _ => return None,
                            }
                        }
                        _ => return None,
                    };
                    // Bypassing Map is safe only for identity projections besides
                    // this bucket. Other aliases/expressions retain ordinary execution.
                    if named_list.iter().any(|other| {
                        if other == named { return false; }
                        !matches!(other, Named::Expression(Expression::Variable(path), alias)
                            if path.path_segments.len() == 1 && matches!(&path.path_segments[0], PathSegment::AttrName(name) if alias.as_ref().is_none_or(|alias| alias == name)))
                    }) { return None; }
                    // Fixed formats provide typed timestamps; grouping itself
                    // makes no assumption about the actual input order.
                    if !Self::supports_time_bucket_source(map_source) {
                        return None;
                    }
                    return Some(TimeBucketGroupByParams {
                        timestamp_column: ts_col,
                        bucket_interval: interval,
                        bucket_alias: key_name,
                        map_source,
                    });
                }
            }
        }
        None
    }

    /// Whether grouping `source` by `keys` is the time-bucket grouping of a fixed-format
    /// timestamp, which `BatchStreamingGroupByOperator` computes over the source's lenient scan.
    pub(crate) fn is_time_bucket_groupby(keys: &[PathExpr], source: &Node, variables: &Variables) -> bool {
        Self::detect_time_bucket_groupby(keys, source, variables).is_some()
    }

    /// Check if the source exposes a known timestamp type for bucket projection.
    fn supports_time_bucket_source(node: &Node) -> bool {
        match node {
            Node::DataSource(DataSource::File(_, format, _), _) => {
                crate::execution::datasource::is_time_ordered(format).is_some()
            }
            Node::DataSource(DataSource::Files(_, _, _), _) => false,
            Node::Filter(child, _) => Self::supports_time_bucket_source(child),
            _ => false,
        }
    }

    /// Try to build a batch pipeline for this node subtree.
    /// Returns None if this node pattern isn't supported for batch execution.
    #[allow(clippy::too_many_arguments)]
    fn try_get_batch(
        &self,
        variables: &Variables,
        registry: &Arc<FunctionRegistry>,
        required_fields: &[usize],
        threads: usize,
        json_fields: Option<&JsonProjection>,
        scoped_projections: Option<&crate::execution::field_analysis::ScopedProjections>,
        memory: &crate::execution::memory::MemoryTracker,
    ) -> Option<CreateStreamResult<Box<dyn BatchStream>>> {
        self.try_get_batch_limited(
            variables,
            registry,
            required_fields,
            None,
            BatchOptions {
                threads,
                json_fields,
                scoped_projections,
                memory,
                // Above the root nothing ran in batches.
                fixed_scan: crate::execution::batch_scan::FixedScanMode::RowCompatible,
                join_build: crate::execution::join_build::JoinBuild::Choose,
            },
        )
    }

    /// Like `try_get_batch` but with an optional row limit hint.
    /// When a LIMIT is known, it's propagated to parallel scan operators
    /// so they can stop scanning early once enough rows have been found.
    ///
    /// `options` are those of this node's parent (see [`BatchOptions::below`]).
    pub(crate) fn try_get_batch_limited(
        &self,
        variables: &Variables,
        registry: &Arc<FunctionRegistry>,
        required_fields: &[usize],
        row_limit: Option<usize>,
        options: BatchOptions<'_>,
    ) -> Option<CreateStreamResult<Box<dyn BatchStream>>> {
        let BatchOptions {
            threads,
            json_fields,
            scoped_projections,
            memory,
            join_build,
            ..
        } = options;
        // Builders that take this node itself get the parent's options; its children get its own.
        let parent_options = options;
        let options = options.below(self, variables);
        let fixed_scan = options.fixed_scan;
        match self {
            Node::DataSource(data_source, bindings) => {
                let single_alias: Option<(String, bool)> = match bindings.as_slice() {
                    [] => None,
                    [b] if b.path_expr.path_segments.is_empty() && b.idx_name.is_none() => {
                        Some((b.name.clone(), b.preserve_source))
                    }
                    _ => return None, // complex bindings need row-based ProjectionStream
                };
                if let Some(stream) = crate::execution::pipeline::planner::try_build_parallel_streaming(
                    self,
                    variables,
                    registry,
                    required_fields,
                    row_limit,
                    parent_options,
                ) {
                    return Some(stream);
                }
                let effective_json = match &single_alias {
                    Some((alias, _)) => scoped_projections.and_then(|sp| sp.by_alias.get(alias)),
                    None => json_fields,
                };
                let regex_scan = |file_format: &str| {
                    crate::execution::regex_batch_scan::RegexScan::for_source(
                        file_format,
                        single_alias.is_some(),
                        effective_json,
                    )
                };
                let wrap_scope = |stream: Box<dyn BatchStream>| -> Box<dyn BatchStream> {
                    match &single_alias {
                        Some((alias, preserve_bare)) => Box::new(crate::execution::batch::ScopedBatchStream::new(
                            stream,
                            alias.clone(),
                            *preserve_bare,
                        )),
                        None => stream,
                    }
                };
                match data_source {
                    DataSource::File(path, file_format, _) => {
                        if file_format == "jsonl" {
                            let fields = effective_json?.clone();
                            return Some(
                                crate::execution::datasource::open_path(path)
                                    .map(|reader| {
                                        let scan =
                                            crate::execution::json_batch_scan::JsonBatchScanOperator::new_projected(
                                                Box::new(std::io::BufReader::with_capacity(64 * 1024, reader)),
                                                fields,
                                            );
                                        wrap_scope(Box::new(scan))
                                    })
                                    .map_err(|_| CreateStreamError::Io),
                            );
                        }
                        if crate::execution::datasource::is_regex_format(file_format) {
                            let scan = match regex_scan(file_format)? {
                                Ok(scan) => scan,
                                Err(error) => return Some(Err(error)),
                            };
                            // The row reader fails a file it cannot open with `Reader Error`.
                            return Some(
                                crate::execution::datasource::open_path(path)
                                    .map(|reader| {
                                        let reader = std::io::BufReader::with_capacity(64 * 1024, reader);
                                        wrap_scope(Box::new(scan.open(Box::new(reader))))
                                    })
                                    .map_err(|_| CreateStreamError::Reader),
                            );
                        }
                        if crate::execution::datasource::is_dynamic_format(file_format) {
                            return None;
                        }
                        let schema = LogSchema::from_format(file_format);
                        let fields = match &single_alias {
                            Some((alias, _)) => scoped_projections?.fixed_fields_for(alias, &schema),
                            None => {
                                if required_fields.is_empty() {
                                    (0..schema.field_count()).collect()
                                } else {
                                    required_fields.to_vec()
                                }
                            }
                        };
                        match crate::execution::datasource::open_path(path) {
                            Ok(file) => {
                                let reader: Box<dyn std::io::BufRead> = Box::new(std::io::BufReader::new(file));
                                let scan =
                                    BatchScanOperator::new(reader, schema, fields, vec![], None).with_mode(fixed_scan);
                                Some(Ok(wrap_scope(Box::new(scan))))
                            }
                            Err(_) => Some(Err(CreateStreamError::Io)),
                        }
                    }
                    DataSource::Files(paths, file_format, _)
                        if crate::execution::datasource::is_regex_format(file_format) =>
                    {
                        if paths.is_empty() {
                            return None;
                        }
                        // The definition is compiled once for all shards. Each is opened when
                        // the one before it ends, and a large plain shard is scanned in
                        // parallel morsels.
                        let scan = match regex_scan(file_format)? {
                            Ok(scan) => scan,
                            Err(error) => return Some(Err(error)),
                        };
                        let mut paths = paths.clone().into_iter();
                        let memory = memory.clone();
                        let stream = crate::execution::batch::LazyConcatBatchStream::new(scan.schema(), move || {
                            let Some(path) = paths.next() else {
                                return Ok(None);
                            };
                            let parallel_input = if threads > 1 {
                                parallel::open_parallel_input(&path)
                            } else {
                                None
                            };
                            let shard: Box<dyn BatchStream> = match parallel_input {
                                Some(input) => Box::new(crate::execution::pipeline::sinks::MorselStreamingStream::new(
                                    crate::execution::pipeline::source::PipelineSource::FileRegex {
                                        input,
                                        scan: scan.clone(),
                                    },
                                    Vec::new(),
                                    threads,
                                    crate::execution::pipeline::source::MorselSplit::DynamicStreaming,
                                    row_limit,
                                    memory.clone(),
                                )),
                                None => {
                                    let reader = crate::execution::datasource::open_path(&path)
                                        .map_err(|_| StreamError::Get(CreateStreamError::Reader))?;
                                    Box::new(scan.open(Box::new(std::io::BufReader::with_capacity(64 * 1024, reader))))
                                }
                            };
                            Ok(Some(shard))
                        });
                        Some(Ok(wrap_scope(Box::new(stream))))
                    }
                    DataSource::Files(paths, file_format, table_name) => {
                        if paths.is_empty()
                            || (crate::execution::datasource::is_dynamic_format(file_format)
                                && !(file_format == "jsonl" && effective_json.is_some()))
                        {
                            return None;
                        }
                        // Derive the schema without opening any file. The
                        // factory retains one owned query context, not one per path.
                        let batch_schema = if file_format == "jsonl" {
                            let names = effective_json?.names().to_vec();
                            BatchSchema {
                                types: vec![ColumnType::Mixed; names.len()],
                                names,
                            }
                        } else {
                            let schema = LogSchema::from_format(file_format);
                            let fields: Vec<_> = match &single_alias {
                                Some((alias, _)) => scoped_projections?.fixed_fields_for(alias, &schema),
                                None => {
                                    if required_fields.is_empty() {
                                        (0..schema.field_count()).collect()
                                    } else {
                                        required_fields.to_vec()
                                    }
                                }
                            };
                            BatchSchema {
                                names: fields.iter().map(|&i| schema.field_name(i).to_string()).collect(),
                                types: fields
                                    .iter()
                                    .map(|&i| {
                                        crate::execution::batch_scan::datatype_to_column_type(&schema.field_type(i))
                                    })
                                    .collect(),
                            }
                        };
                        let mut paths = paths.clone().into_iter();
                        let file_format = file_format.clone();
                        let table_name = table_name.clone();
                        let variables = variables.clone();
                        let registry = registry.clone();
                        let required_fields = if let Some((alias, _)) = &single_alias {
                            if file_format != "jsonl" && !crate::execution::datasource::is_dynamic_format(&file_format)
                            {
                                let schema = LogSchema::from_format(&file_format);
                                scoped_projections?.fixed_fields_for(alias, &schema)
                            } else {
                                Vec::new()
                            }
                        } else {
                            required_fields.to_vec()
                        };
                        let shard_json = effective_json.cloned();
                        let memory = memory.clone();
                        let stream = crate::execution::batch::LazyConcatBatchStream::new(batch_schema, move || {
                            let Some(path) = paths.next() else {
                                return Ok(None);
                            };
                            let node = Node::DataSource(
                                DataSource::File(path, file_format.clone(), table_name.clone()),
                                vec![],
                            );
                            node.try_get_batch_limited(
                                &variables,
                                &registry,
                                &required_fields,
                                row_limit,
                                BatchOptions {
                                    threads,
                                    json_fields: shard_json.as_ref(),
                                    scoped_projections: None,
                                    memory: &memory,
                                    fixed_scan,
                                    join_build,
                                },
                            )
                            .unwrap_or_else(|| {
                                Err(CreateStreamError::Stream(Box::new(StreamError::General(
                                    "a JSON shard cannot be read by the batch scanner".into(),
                                ))))
                            })
                            .map(Some)
                            .map_err(StreamError::from)
                        });
                        Some(Ok(wrap_scope(Box::new(stream))))
                    }
                    _ => None,
                }
            }
            Node::Filter(source, formula) => {
                if let Some(stream) = crate::execution::pipeline::planner::try_build_parallel_streaming(
                    self,
                    variables,
                    registry,
                    required_fields,
                    row_limit,
                    parent_options,
                ) {
                    return Some(stream);
                }
                // Try sequential predicate pushdown into fixed-format DataSource
                if let Node::DataSource(ds, bindings) = &**source {
                    if bindings.is_empty() {
                        if let DataSource::File(path, file_format, _) = ds {
                            if !crate::execution::datasource::is_dynamic_format(file_format) {
                                let schema = LogSchema::from_format(file_format);
                                let filter_fields =
                                    crate::execution::field_analysis::extract_fields_from_formula(formula, &schema);
                                // Union filter fields with required_fields from parent
                                let mut all_fields = required_fields.to_vec();
                                for &fi in &filter_fields {
                                    if !all_fields.contains(&fi) {
                                        all_fields.push(fi);
                                    }
                                }
                                all_fields.sort();
                                all_fields.dedup();
                                if all_fields.is_empty() {
                                    all_fields = (0..schema.field_count()).collect();
                                }

                                match crate::execution::datasource::open_path(path) {
                                    Ok(file) => {
                                        let reader: Box<dyn std::io::BufRead> = Box::new(std::io::BufReader::new(file));
                                        let scan = BatchScanOperator::new(
                                            reader,
                                            schema,
                                            all_fields,
                                            filter_fields,
                                            Some((*formula.clone(), variables.clone(), registry.clone())),
                                        )
                                        .with_mode(fixed_scan);
                                        return Some(Ok(Box::new(scan) as Box<dyn BatchStream>));
                                    }
                                    Err(_) => return Some(Err(CreateStreamError::Io)),
                                }
                            }
                        }
                    }
                }
                // Fallback: wrap with BatchFilterOperator for non-DataSource children
                match source.try_get_batch_limited(variables, registry, required_fields, None, options) {
                    Some(Ok(batch_stream)) => {
                        let filter = BatchFilterOperator::new(
                            batch_stream,
                            *formula.clone(),
                            variables.clone(),
                            registry.clone(),
                        );
                        Some(Ok(Box::new(filter) as Box<dyn BatchStream>))
                    }
                    Some(Err(e)) => Some(Err(e)),
                    None => None,
                }
            }
            Node::Limit(count, source) => {
                let child_limit = Some(*count as usize);
                // Merge: use the tighter of the two limits
                let effective_limit = match (row_limit, child_limit) {
                    (Some(a), Some(b)) => Some(a.min(b)),
                    (a, b) => a.or(b),
                };
                match source.try_get_batch_limited(variables, registry, required_fields, effective_limit, options) {
                    Some(Ok(batch_stream)) => {
                        let limit = BatchLimitOperator::new(batch_stream, *count);
                        Some(Ok(Box::new(limit) as Box<dyn BatchStream>))
                    }
                    Some(Err(e)) => Some(Err(e)),
                    None => None,
                }
            }
            Node::Map(named_list, source) => {
                let is_simple =
                    crate::execution::pipeline::planner::is_simple_projection(named_list, scoped_projections);
                if !is_simple && !BatchExpressionOperator::supports(named_list) {
                    return None;
                }

                // SELECT * over a bare DataSource gains nothing from batch —
                // columnar parse + BatchToRowAdapter is pure overhead.
                if named_list.iter().any(|n| matches!(n, Named::Star)) && matches!(**source, Node::DataSource(..)) {
                    return None;
                }
                if let Some(stream) = crate::execution::pipeline::planner::try_build_parallel_streaming(
                    self,
                    variables,
                    registry,
                    required_fields,
                    row_limit,
                    parent_options,
                ) {
                    return Some(stream);
                }
                match source.try_get_batch_limited(variables, registry, required_fields, row_limit, options) {
                    Some(Ok(batch_stream)) => {
                        if !is_simple {
                            // A row Map below LIMIT is evaluated only for the
                            // requested active rows. Scan limits are hints and
                            // sequential scans can return a larger batch.
                            let batch_stream: Box<dyn BatchStream> = match row_limit {
                                Some(limit) => Box::new(BatchLimitOperator::new(batch_stream, limit as u32)),
                                None => batch_stream,
                            };
                            return Some(Ok(Box::new(
                                BatchExpressionOperator::new(
                                    batch_stream,
                                    named_list,
                                    variables.clone(),
                                    registry.clone(),
                                )
                                .with_memory_tracker(memory.clone()),
                            )));
                        }
                        let mut projection = Vec::new();
                        for (position, named) in named_list.iter().enumerate() {
                            match named {
                                Named::Star => {
                                    projection.extend(
                                        batch_stream.schema().names.iter().map(|n| {
                                            (PathExpr::new(vec![PathSegment::AttrName(n.clone())]), n.clone())
                                        }),
                                    )
                                }
                                Named::Expression(Expression::Variable(path), alias) => {
                                    let default_name = match path.path_segments.last() {
                                        Some(PathSegment::AttrName(n)) => n.clone(),
                                        _ => unreachable!("simple projection {position}"),
                                    };
                                    projection.push((path.clone(), alias.clone().unwrap_or(default_name)));
                                }
                                _ => unreachable!("simple projection {position}"),
                            }
                        }
                        let project = BatchProjectOperator::with_path_projection(batch_stream, projection)
                            .with_scope(variables.clone());
                        Some(Ok(Box::new(project) as Box<dyn BatchStream>))
                    }
                    Some(Err(e)) => Some(Err(e)),
                    None => None,
                }
            }
            Node::GroupBy(keys, aggregates, source) => {
                let materialized = Self::materialized_aggregate_inputs(aggregates, source, variables);
                let aggregates = &materialized;
                // Scan-time aggregation pushdown: for ungrouped single-aggregate
                // queries (e.g. SELECT COUNT(*) FROM t WHERE ...), push the
                // aggregation into the scan operator to avoid constructing columns.
                // The counting scan evaluates no projection and checks no field: it stays with
                // plans whose projection is a plain column list, the ones it had.
                let computed = matches!(&**source, Node::Map(named_list, _)
                    if !crate::execution::pipeline::planner::is_simple_projection(named_list, scoped_projections));
                if keys.is_empty() && aggregates.len() == 1 && !computed {
                    if let Some(scan_agg) = Self::detect_scan_aggregation(&aggregates[0]) {
                        if let Some(scan_result) = Self::try_build_scan_with_aggregation(
                            source,
                            &scan_agg,
                            aggregates[0].name_opt.as_deref().unwrap_or("_1"),
                            variables,
                            registry,
                            threads,
                            memory,
                        ) {
                            return Some(scan_result);
                        }
                    }
                }

                if let Some(result) = Self::try_build_parallel_aggregation(
                    keys,
                    aggregates,
                    source,
                    variables,
                    registry,
                    required_fields,
                    options,
                ) {
                    return Some(result);
                }

                // Compute constant time buckets in batches, then aggregate without assuming input order.
                if let Some(params) = Self::detect_time_bucket_groupby(keys, source, variables) {
                    // Bypass the Map node: get batch stream from the Map's child
                    let required = self.compute_required_fields_for_batch();
                    match params
                        .map_source
                        .try_get_batch_limited(variables, registry, &required, None, options)
                    {
                        Some(Ok(batch_stream)) => {
                            let op = crate::execution::batch_streaming_groupby::BatchStreamingGroupByOperator::new(
                                batch_stream,
                                params.timestamp_column,
                                params.bucket_interval,
                                params.bucket_alias,
                                aggregates.clone(),
                                variables.clone(),
                                registry.clone(),
                            )
                            .with_memory_tracker(memory.clone());
                            return Some(Ok(Box::new(op) as Box<dyn BatchStream>));
                        }
                        Some(Err(e)) => return Some(Err(e)),
                        None => {} // Fall through to hash-based path
                    }
                }
                // Hash-based fallback
                match source.try_get_batch_limited(variables, registry, required_fields, None, options) {
                    Some(Ok(batch_stream)) => {
                        let groupby = crate::execution::batch_groupby::BatchGroupByOperator::new(
                            batch_stream,
                            keys.clone(),
                            aggregates.clone(),
                            variables.clone(),
                            registry.clone(),
                        )
                        .with_memory_tracker(memory.clone());
                        Some(Ok(Box::new(groupby) as Box<dyn BatchStream>))
                    }
                    Some(Err(e)) => Some(Err(e)),
                    None => None,
                }
            }
            Node::OrderBy(sort_columns, orderings, source) => {
                if let Some(result) = Self::try_build_parallel_top_n(
                    sort_columns,
                    orderings,
                    row_limit,
                    source,
                    variables,
                    registry,
                    required_fields,
                    options,
                ) {
                    return Some(result);
                }
                match source.try_get_batch_limited(variables, registry, required_fields, None, options) {
                    Some(Ok(batch_stream)) => {
                        let op = if let Some(limit) = row_limit {
                            crate::execution::batch_orderby::BatchOrderByOperator::new_top_n(
                                batch_stream,
                                sort_columns.clone(),
                                orderings.clone(),
                                limit,
                            )
                        } else {
                            crate::execution::batch_orderby::BatchOrderByOperator::new(
                                batch_stream,
                                sort_columns.clone(),
                                orderings.clone(),
                            )
                        }
                        .with_memory_tracker(memory.clone())
                        .with_threads(options.threads);
                        Some(Ok(Box::new(op) as Box<dyn BatchStream>))
                    }
                    Some(Err(e)) => Some(Err(e)),
                    None => None,
                }
            }
            Node::Distinct(source) => {
                // DISTINCT reads its whole input unless a LIMIT above it stops early, so the
                // scan workers can group the rows and the consumer merges their states. Under a
                // LIMIT the streaming operator stays, so later input and its errors stay unread.
                // A budgeted query keeps it too: each worker would retain its own copy of a key
                // that occurs in several chunks, so acceptance would depend on the thread count.
                if row_limit.is_none() && memory.limit().is_none() {
                    if let Some(result) =
                        Self::try_build_parallel_distinct(source, variables, registry, required_fields, options)
                    {
                        return Some(result);
                    }
                }
                match source.try_get_batch_limited(variables, registry, required_fields, None, options) {
                    Some(Ok(batch_stream)) => {
                        let op = crate::execution::batch_distinct::BatchDistinctOperator::new(batch_stream)
                            .with_memory_tracker(memory.clone());
                        Some(Ok(Box::new(op) as Box<dyn BatchStream>))
                    }
                    Some(Err(e)) => Some(Err(e)),
                    None => None,
                }
            }
            Node::HashJoin {
                left,
                right,
                equi_keys,
                residual,
                join_type,
            } => {
                if equi_keys.is_empty() || scoped_projections.is_none() {
                    return None;
                }
                if residual
                    .as_ref()
                    .is_some_and(|r| !crate::execution::batch_expression::BoundFormula::supports(r))
                {
                    return None;
                }
                // The smaller input is built on (`join_build.rs`). With several threads the join
                // is then the source of a morsel pipeline (`extract_pipeline`, reached through
                // the builder below); on one thread it is emitted here. A left-side build that
                // does not complete, because an input fails or the tables do not fit, is
                // discarded, and this join and those below it run as they are written, which
                // reads the inputs again and reproduces the rows and the error of the
                // right-side build.
                if threads <= 1
                    && join_build == crate::execution::join_build::JoinBuild::Choose
                    && crate::execution::join_build::planned_build_side(left, right, *join_type)
                        == crate::execution::join_build::BuildSide::Left
                {
                    return match crate::execution::join_build::bucket_join_source(
                        left,
                        right,
                        equi_keys,
                        residual.as_deref(),
                        variables,
                        registry,
                        options,
                    ) {
                        Ok(join) => Some(Ok(join.open())),
                        Err(Some(error)) => Some(Err(error)),
                        Err(None) => self.try_get_batch_limited(
                            variables,
                            registry,
                            required_fields,
                            row_limit,
                            BatchOptions {
                                join_build: crate::execution::join_build::JoinBuild::RightOnly,
                                ..parent_options
                            },
                        ),
                    };
                }
                if let Some(stream) = crate::execution::pipeline::planner::try_build_parallel_streaming(
                    self,
                    variables,
                    registry,
                    required_fields,
                    row_limit,
                    parent_options,
                ) {
                    return Some(stream);
                }
                // Build right hash table first (closing right before opening left to avoid
                // overlapping thread pools).
                let right_fields = right.compute_required_fields_for_batch();
                let right_stream = match right.try_get_batch_limited(variables, registry, &right_fields, None, options)
                {
                    Some(Ok(stream)) => stream,
                    Some(Err(e)) => return Some(Err(e)),
                    None => return None,
                };
                let left_keys: Vec<PathExpr> = equi_keys.iter().map(|(l, _)| l.clone()).collect();
                let right_keys: Vec<PathExpr> = equi_keys.iter().map(|(_, r)| r.clone()).collect();
                let table = match crate::execution::batch_hash_join::HashJoinTable::build(
                    right_stream,
                    &right_keys,
                    memory.clone(),
                ) {
                    Ok(t) => t,
                    Err(e) => return Some(Err(CreateStreamError::Stream(Box::new(e)))),
                };
                let left_fields = left.compute_required_fields_for_batch();
                let left_stream = match left.try_get_batch_limited(variables, registry, &left_fields, None, options) {
                    Some(Ok(stream)) => stream,
                    Some(Err(e)) => return Some(Err(e)),
                    None => return None,
                };
                let op = crate::execution::batch_hash_join::BatchHashJoinOperator::new(
                    left_stream,
                    table,
                    left_keys,
                    residual.as_deref().cloned(),
                    *join_type,
                    scoped_projections,
                    variables.clone(),
                    registry.clone(),
                );
                Some(Ok(Box::new(op) as Box<dyn BatchStream>))
            }
            Node::Union(left, right) => {
                let left_json = left.required_json_projection(variables);
                let left_scoped = crate::execution::field_analysis::extract_scoped_projections(left);
                let right_json = right.required_json_projection(variables);
                let right_scoped = crate::execution::field_analysis::extract_scoped_projections(right);
                if left
                    .batch_support(left_json.is_some(), left_scoped.as_ref(), variables)
                    .is_err()
                    || right
                        .batch_support(right_json.is_some(), right_scoped.as_ref(), variables)
                        .is_err()
                {
                    return None;
                }
                let left_fields = left.compute_required_fields_for_batch();
                let left_stream = match left.try_get_batch_limited(
                    variables,
                    registry,
                    &left_fields,
                    row_limit,
                    BatchOptions {
                        threads,
                        json_fields: left_json.as_ref(),
                        scoped_projections: left_scoped.as_ref(),
                        memory,
                        fixed_scan,
                        join_build,
                    },
                ) {
                    Some(Ok(stream)) => stream,
                    Some(Err(e)) => return Some(Err(e)),
                    None => return None,
                };
                let right_node = (**right).clone();
                let right_vars = variables.clone();
                let right_registry = registry.clone();
                let right_memory = memory.clone();
                let right_fields = right.compute_required_fields_for_batch();
                let make_right = Box::new(move || -> StreamResult<Box<dyn BatchStream>> {
                    right_node
                        .try_get_batch_limited(
                            &right_vars,
                            &right_registry,
                            &right_fields,
                            row_limit,
                            BatchOptions {
                                threads,
                                json_fields: right_json.as_ref(),
                                scoped_projections: right_scoped.as_ref(),
                                memory: &right_memory,
                                fixed_scan,
                                join_build,
                            },
                        )
                        .unwrap_or_else(|| {
                            Err(CreateStreamError::Stream(Box::new(StreamError::General(
                                "right branch of UNION cannot be executed in batch mode".into(),
                            ))))
                        })
                        .map_err(StreamError::from)
                });
                let op = crate::execution::batch_setop::BatchUnionOperator::new_lazy(left_stream, make_right);
                Some(Ok(Box::new(op) as Box<dyn BatchStream>))
            }
            Node::Intersect(left, right, all) => {
                let left_json = left.required_json_projection(variables);
                let left_scoped = crate::execution::field_analysis::extract_scoped_projections(left);
                let right_json = right.required_json_projection(variables);
                let right_scoped = crate::execution::field_analysis::extract_scoped_projections(right);
                if left
                    .batch_support(left_json.is_some(), left_scoped.as_ref(), variables)
                    .is_err()
                    || right
                        .batch_support(right_json.is_some(), right_scoped.as_ref(), variables)
                        .is_err()
                {
                    return None;
                }
                let right_fields = right.compute_required_fields_for_batch();
                let right_stream = match right.try_get_batch_limited(
                    variables,
                    registry,
                    &right_fields,
                    None,
                    BatchOptions {
                        threads,
                        json_fields: right_json.as_ref(),
                        scoped_projections: right_scoped.as_ref(),
                        memory,
                        fixed_scan,
                        join_build,
                    },
                ) {
                    Some(Ok(stream)) => stream,
                    Some(Err(e)) => return Some(Err(e)),
                    None => return None,
                };
                let bag = match crate::execution::batch_setop::RightRowBag::build(right_stream, memory.clone()) {
                    Ok(bag) => bag,
                    Err(e) => return Some(Err(CreateStreamError::Stream(Box::new(e)))),
                };
                let left_fields = left.compute_required_fields_for_batch();
                let left_stream = match left.try_get_batch_limited(
                    variables,
                    registry,
                    &left_fields,
                    None,
                    BatchOptions {
                        threads,
                        json_fields: left_json.as_ref(),
                        scoped_projections: left_scoped.as_ref(),
                        memory,
                        fixed_scan,
                        join_build,
                    },
                ) {
                    Some(Ok(stream)) => stream,
                    Some(Err(e)) => return Some(Err(e)),
                    None => return None,
                };
                let op = crate::execution::batch_setop::BatchSetFilterOperator::new_intersect(left_stream, bag, *all);
                Some(Ok(Box::new(op) as Box<dyn BatchStream>))
            }
            Node::Except(left, right, all) => {
                let left_json = left.required_json_projection(variables);
                let left_scoped = crate::execution::field_analysis::extract_scoped_projections(left);
                let right_json = right.required_json_projection(variables);
                let right_scoped = crate::execution::field_analysis::extract_scoped_projections(right);
                if left
                    .batch_support(left_json.is_some(), left_scoped.as_ref(), variables)
                    .is_err()
                    || right
                        .batch_support(right_json.is_some(), right_scoped.as_ref(), variables)
                        .is_err()
                {
                    return None;
                }
                let right_fields = right.compute_required_fields_for_batch();
                let right_stream = match right.try_get_batch_limited(
                    variables,
                    registry,
                    &right_fields,
                    None,
                    BatchOptions {
                        threads,
                        json_fields: right_json.as_ref(),
                        scoped_projections: right_scoped.as_ref(),
                        memory,
                        fixed_scan,
                        join_build,
                    },
                ) {
                    Some(Ok(stream)) => stream,
                    Some(Err(e)) => return Some(Err(e)),
                    None => return None,
                };
                let bag = match crate::execution::batch_setop::RightRowBag::build(right_stream, memory.clone()) {
                    Ok(bag) => bag,
                    Err(e) => return Some(Err(CreateStreamError::Stream(Box::new(e)))),
                };
                let left_fields = left.compute_required_fields_for_batch();
                let left_stream = match left.try_get_batch_limited(
                    variables,
                    registry,
                    &left_fields,
                    None,
                    BatchOptions {
                        threads,
                        json_fields: left_json.as_ref(),
                        scoped_projections: left_scoped.as_ref(),
                        memory,
                        fixed_scan,
                        join_build,
                    },
                ) {
                    Some(Ok(stream)) => stream,
                    Some(Err(e)) => return Some(Err(e)),
                    None => return None,
                };
                let op = crate::execution::batch_setop::BatchSetFilterOperator::new_except(left_stream, bag, *all);
                Some(Ok(Box::new(op) as Box<dyn BatchStream>))
            }
            _ => None,
        }
    }

    pub fn get(
        &self,
        variables: Variables,
        registry: Arc<FunctionRegistry>,
        threads: usize,
    ) -> CreateStreamResult<Box<dyn RecordStream>> {
        self.get_with_memory_limit(variables, registry, threads, None)
    }

    pub fn get_with_memory_limit(
        &self,
        variables: Variables,
        registry: Arc<FunctionRegistry>,
        threads: usize,
        max_memory: Option<usize>,
    ) -> CreateStreamResult<Box<dyn RecordStream>> {
        self.get_with_memory_tracker(
            variables,
            registry,
            threads,
            crate::execution::memory::MemoryTracker::new(max_memory),
        )
    }

    pub(crate) fn required_json_projection(&self, variables: &Variables) -> Option<JsonProjection> {
        crate::execution::field_analysis::extract_required_json_fields(self).map(|mut fields| {
            fields.retain_roots(|name| !variables.contains_key(name));
            fields
        })
    }

    pub(crate) fn get_output_with_memory_limit(
        &self,
        variables: Variables,
        registry: Arc<FunctionRegistry>,
        threads: usize,
        max_memory: Option<usize>,
    ) -> CreateStreamResult<ExecutionStream> {
        let required_roots = self.required_json_projection(&variables);
        self.get_execution_stream_with_context(
            variables,
            registry,
            resolve_threads(threads),
            crate::execution::memory::MemoryTracker::new(max_memory),
            required_roots.as_ref(),
        )
    }

    pub(crate) fn get_with_memory_tracker(
        &self,
        variables: Variables,
        registry: Arc<FunctionRegistry>,
        threads: usize,
        memory: crate::execution::memory::MemoryTracker,
    ) -> CreateStreamResult<Box<dyn RecordStream>> {
        let required_roots = self.required_json_projection(&variables);
        self.get_with_context(
            variables,
            registry,
            resolve_threads(threads),
            memory,
            required_roots.as_ref(),
        )
    }

    fn get_with_context(
        &self,
        variables: Variables,
        registry: Arc<FunctionRegistry>,
        threads: usize,
        memory: crate::execution::memory::MemoryTracker,
        required_roots: Option<&JsonProjection>,
    ) -> CreateStreamResult<Box<dyn RecordStream>> {
        self.get_execution_stream_with_context(variables, registry, threads, memory, required_roots)
            .map(ExecutionStream::into_rows)
    }

    fn get_execution_stream_with_context(
        &self,
        variables: Variables,
        registry: Arc<FunctionRegistry>,
        threads: usize,
        memory: crate::execution::memory::MemoryTracker,
        required_roots: Option<&JsonProjection>,
    ) -> CreateStreamResult<ExecutionStream> {
        if let Node::Limit(count, source) = self {
            if source.prefix_requires_row_scan() {
                let child = source.get_expression_prefix_rows(variables, registry, threads, memory, required_roots)?;
                return Ok(ExecutionStream::Rows(Box::new(LimitStream::new(*count, child))));
            }
        }
        // `SELECT *` over JSONL files: filter and sort on the columns those read, and decode
        // the full records only for the rows that are returned.
        if let Some(stream) = self.try_star_stream(&variables, &registry, threads, &memory) {
            return stream;
        }
        // Try batch pipeline first for supported node patterns.
        // Skip for bare DataSource — the columnar round-trip (parse to columns →
        // BatchToRowAdapter back to rows) is slower than direct row-based parsing
        // when there's no downstream operator (Filter, GroupBy) that benefits.
        let scoped = crate::execution::field_analysis::extract_scoped_projections(self);
        if !matches!(self, Node::DataSource(..))
            && self
                .batch_support(required_roots.is_some(), scoped.as_ref(), &variables)
                .is_ok()
        {
            let required = self.compute_required_fields_for_batch();
            if let Some(batch_result) = self.try_get_batch(
                &variables,
                &registry,
                &required,
                threads,
                required_roots,
                scoped.as_ref(),
                &memory,
            ) {
                let batch_stream = batch_result?;
                return Ok(ExecutionStream::Batches(batch_stream));
            }
        }

        self.get_rows_with_context(variables, registry, threads, memory, required_roots)
            .map(ExecutionStream::Rows)
    }

    fn get_rows_with_context(
        &self,
        variables: Variables,
        registry: Arc<FunctionRegistry>,
        threads: usize,
        memory: crate::execution::memory::MemoryTracker,
        required_roots: Option<&JsonProjection>,
    ) -> CreateStreamResult<Box<dyn RecordStream>> {
        match self {
            Node::Filter(source, formula) => {
                let record_stream =
                    source.get_with_context(variables.clone(), registry.clone(), threads, memory, required_roots)?;
                let stream = FilterStream::new(*formula.clone(), variables, record_stream, registry);
                Ok(Box::new(stream))
            }
            Node::Map(named_list, source) => {
                let record_stream =
                    source.get_with_context(variables.clone(), registry.clone(), threads, memory, required_roots)?;

                let stream = MapStream::new(named_list.clone(), variables, record_stream, registry);

                Ok(Box::new(stream))
            }
            Node::DataSource(data_source, bindings) => match data_source {
                DataSource::File(path, file_format, _table_name) => {
                    let reader = projected_reader(file_format, required_roots).with_path(path)?;
                    let file_stream = LogFileStream::new(Box::new(reader));

                    if !bindings.is_empty() {
                        let stream = ProjectionStream::new(Box::new(file_stream), bindings.clone());

                        Ok(Box::new(stream))
                    } else {
                        Ok(Box::new(file_stream))
                    }
                }
                DataSource::Files(paths, file_format, _table_name) => {
                    let reader = projected_reader(file_format, required_roots).with_paths(paths);
                    let file_stream = LogFileStream::new(Box::new(reader));

                    if !bindings.is_empty() {
                        let stream = ProjectionStream::new(Box::new(file_stream), bindings.clone());
                        Ok(Box::new(stream))
                    } else {
                        Ok(Box::new(file_stream))
                    }
                }
                DataSource::Stdin(file_format, _table_name) => {
                    let reader = projected_reader(file_format, required_roots).with_reader(io::stdin())?;
                    let stream = LogFileStream::new(Box::new(reader));
                    if bindings.is_empty() {
                        Ok(Box::new(stream))
                    } else {
                        Ok(Box::new(ProjectionStream::new(Box::new(stream), bindings.clone())))
                    }
                }
            },
            Node::GroupBy(fields, named_aggregates, source) => {
                let record_stream = source.get_with_context(
                    variables.clone(),
                    registry.clone(),
                    threads,
                    memory.clone(),
                    required_roots,
                )?;
                let stream = GroupByStream::new_with_memory_tracker(
                    fields.clone(),
                    variables.clone(),
                    Self::materialized_aggregate_inputs(named_aggregates, source, &variables),
                    record_stream,
                    registry,
                    memory,
                );
                Ok(Box::new(stream))
            }
            Node::Limit(row_count, source) => {
                if let Node::OrderBy(column_names, orderings, order_source) = source.as_ref() {
                    let mut record_stream =
                        order_source.get_with_context(variables, registry, threads, memory.clone(), required_roots)?;
                    if *row_count == 0 {
                        // No row is needed, so none is read or evaluated, as on every other
                        // LIMIT 0 path (row LimitStream, batch limit operator).
                        return Ok(Box::new(InMemoryStream::new(std::collections::VecDeque::new())));
                    }
                    let mut top_n = super::prefix_sort::BoundedTopN::new_with_memory_tracker(
                        *row_count as usize,
                        column_names.clone(),
                        orderings.clone(),
                        memory,
                    );
                    while let Some(record) = record_stream.next()? {
                        top_n.try_push(record)?;
                    }
                    return Ok(Box::new(InMemoryStream::new(top_n.finish())));
                }
                let record_stream =
                    source.get_with_context(variables.clone(), registry, threads, memory, required_roots)?;
                let stream = LimitStream::new(*row_count, record_stream);
                Ok(Box::new(stream))
            }
            Node::OrderBy(column_names, orderings, source) => {
                let record_stream =
                    source.get_with_context(variables.clone(), registry, threads, memory.clone(), required_roots)?;
                Ok(super::sort_spill::sort_records(
                    record_stream,
                    column_names,
                    orderings,
                    &memory,
                )?)
            }
            Node::Distinct(source) => {
                let record_stream =
                    source.get_with_context(variables, registry, threads, memory.clone(), required_roots)?;
                Ok(Box::new(DistinctStream::new_with_memory_tracker(record_stream, memory)))
            }
            Node::CrossJoin(left, right) => {
                let left_stream = left.get_with_context(
                    variables.clone(),
                    registry.clone(),
                    threads,
                    memory.clone(),
                    required_roots,
                )?;
                let right_node = *right.clone();
                let right_variables = variables;
                Ok(Box::new(CrossJoinStream::new_with_memory_tracker(
                    left_stream,
                    right_node,
                    right_variables,
                    registry,
                    threads,
                    memory,
                )))
            }
            Node::LeftJoin(left, right, condition) => {
                let left_stream = left.get_with_context(
                    variables.clone(),
                    registry.clone(),
                    threads,
                    memory.clone(),
                    required_roots,
                )?;
                let right_node = *right.clone();
                let right_variables = variables;
                Ok(Box::new(LeftJoinStream::new_with_memory_tracker(
                    left_stream,
                    right_node,
                    right_variables,
                    *condition.clone(),
                    registry,
                    threads,
                    memory,
                )))
            }
            Node::HashJoin {
                left,
                right,
                equi_keys,
                residual,
                join_type,
            } => {
                let left_stream = left.get_with_context(
                    variables.clone(),
                    registry.clone(),
                    threads,
                    memory.clone(),
                    required_roots,
                )?;
                let right_stream = right.get_with_context(
                    variables.clone(),
                    registry.clone(),
                    threads,
                    memory.clone(),
                    required_roots,
                )?;
                // Keep qualified keys so residual predicates can evaluate against
                // the same table scopes. HashJoinStream falls back to bare fields
                // for unaliased source records.
                let left_key_fields: Vec<PathExpr> = equi_keys.iter().map(|(left, _)| left.clone()).collect();
                let right_key_fields: Vec<PathExpr> = equi_keys.iter().map(|(_, right)| right.clone()).collect();
                // Preserve the historical 512 MiB hash-build ceiling when no
                // query-wide limit was requested. Explicit limits share the
                // same tracker as every other materializing operator.
                let hash_memory = if memory.limit().is_some() {
                    memory
                } else {
                    crate::execution::memory::MemoryTracker::new(Some(512 * 1024 * 1024))
                };
                Ok(Box::new(HashJoinStream::new_with_memory_tracker(
                    left_stream,
                    right_stream,
                    left_key_fields,
                    right_key_fields,
                    residual.as_ref().map(|r| *r.clone()),
                    *join_type,
                    hash_memory,
                    registry,
                )))
            }
            Node::Union(left, right) => {
                let left_roots = left.required_json_projection(&variables);
                let left_stream = left.get_with_context(
                    variables.clone(),
                    registry.clone(),
                    threads,
                    memory.clone(),
                    left_roots.as_ref(),
                )?;
                let right_roots = right.required_json_projection(&variables);
                let right_stream =
                    right.get_with_context(variables, registry, threads, memory, right_roots.as_ref())?;
                Ok(Box::new(UnionStream::new(left_stream, right_stream)))
            }
            Node::Intersect(left, right, all) => {
                let left_roots = left.required_json_projection(&variables);
                let left_stream = left.get_with_context(
                    variables.clone(),
                    registry.clone(),
                    threads,
                    memory.clone(),
                    left_roots.as_ref(),
                )?;
                let right_roots = right.required_json_projection(&variables);
                let right_stream =
                    right.get_with_context(variables, registry, threads, memory.clone(), right_roots.as_ref())?;
                Ok(Box::new(IntersectStream::new_with_memory_tracker(
                    left_stream,
                    right_stream,
                    *all,
                    memory,
                )?))
            }
            Node::Except(left, right, all) => {
                let left_roots = left.required_json_projection(&variables);
                let left_stream = left.get_with_context(
                    variables.clone(),
                    registry.clone(),
                    threads,
                    memory.clone(),
                    left_roots.as_ref(),
                )?;
                let right_roots = right.required_json_projection(&variables);
                let right_stream =
                    right.get_with_context(variables, registry, threads, memory.clone(), right_roots.as_ref())?;
                Ok(Box::new(ExceptStream::new_with_memory_tracker(
                    left_stream,
                    right_stream,
                    *all,
                    memory,
                )?))
            }
        }
    }
}

pub(crate) type AggregateResult<T> = result::Result<T, AggregateError>;

#[derive(thiserror::Error, PartialEq, Eq, Debug)]
pub enum AggregateError {
    #[error("Key Not Found")]
    KeyNotFound,
    #[error("Invalid Type")]
    InvalidType,
    #[error("aggregate cardinality exceeds the supported Int64 range (0..=9223372036854775807)")]
    CardinalityOverflow,
    #[error("Numeric result exceeds the 64-bit integer range")]
    NumericOverflow,
    #[error("percentile must be between 0 and 1")]
    InvalidPercentile,
}

fn validate_percentile(percentile: f64) -> AggregateResult<()> {
    if !(0.0..=1.0).contains(&percentile) {
        return Err(AggregateError::InvalidPercentile);
    }
    Ok(())
}

fn discrete_percentile_index(len: usize, percentile: f64) -> usize {
    // Nearest rank is one-based; p=0 selects the first input as well.
    let rank = ((len as f64) * percentile).ceil() as usize;
    rank.saturating_sub(1).min(len - 1)
}

pub(crate) fn cardinality_value(count: impl TryInto<i64>) -> AggregateResult<Value> {
    let count = count.try_into().map_err(|_| AggregateError::CardinalityOverflow)?;
    if count < 0 {
        return Err(AggregateError::CardinalityOverflow);
    }
    Ok(Value::Int(count))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NamedAggregate {
    pub(crate) aggregate: Aggregate,
    pub(crate) name_opt: Option<String>,
}

impl NamedAggregate {
    pub(crate) fn new(aggregate: Aggregate, name_opt: Option<String>) -> Self {
        NamedAggregate { aggregate, name_opt }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
// Public only so feature-gated external benchmarks can construct aggregates.
#[allow(private_interfaces)]
pub enum Aggregate {
    Avg(AvgAggregate, Named),
    Count(CountAggregate, Named),
    First(FirstAggregate, Named),
    Last(LastAggregate, Named),
    Max(MaxAggregate, Named),
    Min(MinAggregate, Named),
    Sum(SumAggregate, Named),
    ApproxCountDistinct(ApproxCountDistinctAggregate, Named),
    PercentileDisc(PercentileDiscAggregate, String),
    ApproxPercentile(ApproxPercentileAggregate, String),
    GroupAs(GroupAsAggregate, Named),
}

impl Aggregate {
    #[cfg(test)]
    #[cfg(test)]
    pub(crate) fn add_record(&mut self, key: &Option<Tuple>, value: &Value) -> AggregateResult<()> {
        match self {
            Aggregate::GroupAs(agg, _) => agg.add_record(key, value),
            Aggregate::Avg(agg, _) => agg.add_record(key, value),
            Aggregate::Count(agg, _) => agg.add_record(key, value),
            Aggregate::First(agg, _) => agg.add_record(key, value),
            Aggregate::Last(agg, _) => agg.add_record(key, value),
            Aggregate::Sum(agg, _) => agg.add_record(key, value),
            Aggregate::Max(agg, _) => agg.add_record(key, value),
            Aggregate::Min(agg, _) => agg.add_record(key, value),
            Aggregate::ApproxCountDistinct(agg, _) => agg.add_record(key, value),
            Aggregate::PercentileDisc(agg, _) => agg.add_record(key, value),
            Aggregate::ApproxPercentile(agg, _) => agg.add_record(key, value),
        }
    }

    #[cfg(test)]
    pub(crate) fn get_aggregated(&mut self, key: &Option<Tuple>) -> AggregateResult<Value> {
        match self {
            Aggregate::GroupAs(agg, _) => agg.get_aggregated(key),
            Aggregate::Avg(agg, _) => agg.get_aggregated(key),
            Aggregate::Count(agg, _) => agg.get_aggregated(key),
            Aggregate::First(agg, _) => agg.get_aggregated(key),
            Aggregate::Last(agg, _) => agg.get_aggregated(key),
            Aggregate::Sum(agg, _) => agg.get_aggregated(key),
            Aggregate::Max(agg, _) => agg.get_aggregated(key),
            Aggregate::Min(agg, _) => agg.get_aggregated(key),
            Aggregate::ApproxCountDistinct(agg, _) => agg.get_aggregated(key),
            Aggregate::PercentileDisc(agg, _) => agg.get_aggregated(key),
            Aggregate::ApproxPercentile(agg, _) => agg.get_aggregated(key),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PercentileDiscAggregate {
    pub(crate) partitions: HashMap<Option<Tuple>, Vec<Value>>,
    pub(crate) percentile: OrderedFloat<f64>,
    pub(crate) ordering: Ordering,
}

impl PercentileDiscAggregate {
    pub(crate) fn new(percentile: OrderedFloat<f64>, ordering: Ordering) -> Self {
        PercentileDiscAggregate {
            partitions: HashMap::new(),
            percentile,
            ordering,
        }
    }

    #[cfg(test)]
    pub(crate) fn add_record(&mut self, key: &Option<Tuple>, value: &Value) -> AggregateResult<()> {
        let v = self.partitions.entry(key.clone()).or_default();
        v.push(value.clone());

        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn get_aggregated(&self, key: &Option<Tuple>) -> AggregateResult<Value> {
        //FIXME: expensive operation
        let mut v = self.partitions.get(key).unwrap().clone();
        v.sort_by(|a, b| match (a, b) {
            (Value::Int(i1), Value::Int(i2)) => match self.ordering {
                Ordering::Asc => i1.cmp(i2),
                Ordering::Desc => i2.cmp(i1),
            },
            (Value::Boolean(b1), Value::Boolean(b2)) => match self.ordering {
                Ordering::Asc => b1.cmp(b2),
                Ordering::Desc => b2.cmp(b1),
            },
            (Value::Float(f1), Value::Float(f2)) => match self.ordering {
                Ordering::Asc => f1.cmp(f2),
                Ordering::Desc => f2.cmp(f1),
            },
            (Value::DateTime(dt1), Value::DateTime(dt2)) => match self.ordering {
                Ordering::Asc => dt1.cmp(dt2),
                Ordering::Desc => dt2.cmp(dt1),
            },
            (Value::String(s1), Value::String(s2)) => match self.ordering {
                Ordering::Asc => s1.cmp(s2),
                Ordering::Desc => s2.cmp(s1),
            },
            (Value::Null, Value::Null) => std::cmp::Ordering::Equal,
            (Value::Host(h1), Value::Host(h2)) => {
                let s1 = h1.to_string();
                let s2 = h2.to_string();

                match self.ordering {
                    Ordering::Asc => s1.cmp(&s2),
                    Ordering::Desc => s2.cmp(&s1),
                }
            }
            (Value::HttpRequest(h1), Value::HttpRequest(h2)) => {
                let s1 = h1.to_string();
                let s2 = h2.to_string();

                match self.ordering {
                    Ordering::Asc => s1.cmp(&s2),
                    Ordering::Desc => s2.cmp(&s1),
                }
            }
            _ => {
                unreachable!();
            }
        });

        let f64_percentile: f64 = self.percentile.into();
        let idx: usize = ((v.len() as f64) * f64_percentile) as usize;
        let ans = v[idx].clone();
        Ok(ans)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ApproxPercentileAggregate {
    pub(crate) partitions: HashMap<Option<Tuple>, TDigest>,
    pub(crate) buffer: HashMap<Option<Tuple>, Vec<Value>>,
    pub(crate) percentile: OrderedFloat<f64>,
    pub(crate) ordering: Ordering,
}

impl ApproxPercentileAggregate {
    pub(crate) fn new(percentile: OrderedFloat<f64>, ordering: Ordering) -> Self {
        ApproxPercentileAggregate {
            partitions: HashMap::new(),
            buffer: HashMap::new(),
            percentile,
            ordering,
        }
    }

    #[cfg(test)]
    pub(crate) fn add_record(&mut self, key: &Option<Tuple>, value: &Value) -> AggregateResult<()> {
        let buf = self.buffer.entry(key.clone()).or_default();
        buf.push(value.clone());

        if buf.len() < 10000 {
            Ok(())
        } else {
            let v = self
                .partitions
                .entry(key.clone())
                .or_insert(TDigest::new_with_size(100));

            let mut fvec = Vec::new();
            for val in buf.iter() {
                match val {
                    Value::Float(f) => {
                        fvec.push(f.into_inner());
                    }
                    Value::Int(i) => {
                        fvec.push(*i as f64);
                    }
                    _ => {
                        return Err(AggregateError::InvalidType);
                    }
                }
            }

            let new_digest = v.merge_unsorted(fvec);
            self.partitions.insert(key.clone(), new_digest);
            buf.clear();

            Ok(())
        }
    }

    #[cfg(test)]
    pub(crate) fn get_aggregated(&mut self, key: &Option<Tuple>) -> AggregateResult<Value> {
        let buf = self.buffer.entry(key.clone()).or_default();
        let t = if !buf.is_empty() {
            let v = self
                .partitions
                .entry(key.clone())
                .or_insert(TDigest::new_with_size(100));

            let mut fvec = Vec::new();
            for val in buf.iter() {
                match val {
                    Value::Float(f) => {
                        fvec.push(f.into_inner());
                    }
                    Value::Int(i) => {
                        fvec.push(*i as f64);
                    }
                    _ => {
                        return Err(AggregateError::InvalidType);
                    }
                }
            }

            v.merge_unsorted(fvec)
        } else {
            self.partitions.get(key).unwrap().clone()
        };

        let f64_percentile: f64 = self.percentile.into();
        let f64_ans = t.estimate_quantile(f64_percentile);
        let ans = Value::Float(OrderedFloat::from(f64_ans));
        Ok(ans)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AvgAggregate {
    pub(crate) sums: HashMap<Option<Tuple>, OrderedFloat<f64>>,
    pub(crate) counts: HashMap<Option<Tuple>, i64>,
}

impl AvgAggregate {
    pub(crate) fn new() -> Self {
        AvgAggregate {
            sums: HashMap::new(),
            counts: HashMap::new(),
        }
    }

    #[cfg(test)]
    pub(crate) fn add_record(&mut self, key: &Option<Tuple>, value: &Value) -> AggregateResult<()> {
        let new_value: f64 = match *value {
            Value::Int(i) => i as f64,
            Value::Float(f) => f.into_inner(),
            _ => {
                return Err(AggregateError::InvalidType);
            }
        };

        *self.sums.entry(key.clone()).or_insert(OrderedFloat(0.0)) += new_value;
        *self.counts.entry(key.clone()).or_insert(0) += 1;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn get_aggregated(&self, key: &Option<Tuple>) -> AggregateResult<Value> {
        if let (Some(&sum), Some(&count)) = (self.sums.get(key), self.counts.get(key)) {
            Ok(Value::Float(OrderedFloat::from(sum.into_inner() / count as f64)))
        } else {
            Err(AggregateError::KeyNotFound)
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SumAggregate {
    pub(crate) sums: HashMap<Option<Tuple>, SumState>,
}

impl SumAggregate {
    pub(crate) fn new() -> Self {
        SumAggregate { sums: HashMap::new() }
    }

    #[cfg(test)]
    pub(crate) fn add_record(&mut self, key: &Option<Tuple>, value: &Value) -> AggregateResult<()> {
        let entry = self.sums.entry(key.clone()).or_insert(SumState::Empty);
        match *value {
            Value::Int(i) => entry.add_int(i)?,
            Value::Float(f) => entry.add_f64(f.into_inner()),
            _ => return Err(AggregateError::InvalidType),
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn get_aggregated(&self, key: &Option<Tuple>) -> AggregateResult<Value> {
        if let Some(state) = self.sums.get(key) {
            state.finalize()
        } else {
            Err(AggregateError::KeyNotFound)
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CountAggregate {
    pub(crate) counts: HashMap<Option<Tuple>, i64>,
}

impl CountAggregate {
    pub(crate) fn new() -> Self {
        CountAggregate { counts: HashMap::new() }
    }

    #[cfg(test)]
    pub(crate) fn add_record(&mut self, key: &Option<Tuple>, value: &Value) -> AggregateResult<()> {
        if let &Value::Null = value {
            //Null value doesn't contribute to the total count
            return Ok(());
        };

        if let Some(count) = self.counts.get_mut(key) {
            *count += 1;
        } else {
            self.counts.insert(key.clone(), 1);
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn get_aggregated(&self, key: &Option<Tuple>) -> AggregateResult<Value> {
        if let Some(&counts) = self.counts.get(key) {
            cardinality_value(counts)
        } else {
            Err(AggregateError::KeyNotFound)
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct GroupAsAggregate {
    pub(crate) tuples: HashMap<Option<Tuple>, Vec<Value>>,
}

impl GroupAsAggregate {
    pub(crate) fn new() -> Self {
        GroupAsAggregate { tuples: HashMap::new() }
    }

    #[cfg(test)]
    pub(crate) fn add_record(&mut self, key: &Option<Tuple>, value: &Value) -> AggregateResult<()> {
        if let Some(tuples) = self.tuples.get_mut(key) {
            tuples.push(value.clone());
        } else {
            self.tuples.insert(key.clone(), vec![value.clone()]);
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn get_aggregated(&self, key: &Option<Tuple>) -> AggregateResult<Value> {
        if let Some(tuples) = self.tuples.get(key) {
            Ok(Value::Array(tuples.clone()))
        } else {
            Err(AggregateError::KeyNotFound)
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MaxAggregate {
    pub(crate) maxs: HashMap<Option<Tuple>, Value>,
}

impl MaxAggregate {
    pub(crate) fn new() -> Self {
        MaxAggregate { maxs: HashMap::new() }
    }

    #[cfg(test)]
    pub(crate) fn add_record(&mut self, key: &Option<Tuple>, value: &Value) -> AggregateResult<()> {
        match self.maxs.entry(key.clone()) {
            hashbrown::hash_map::Entry::Occupied(mut e) => {
                let less_than = match (e.get(), value) {
                    (&Value::Int(i1), &Value::Int(i2)) => i1 < i2,
                    (&Value::Float(f1), &Value::Float(f2)) => f1 < f2,
                    _ => {
                        return Err(AggregateError::InvalidType);
                    }
                };
                if less_than {
                    e.insert(value.clone());
                }
                Ok(())
            }
            hashbrown::hash_map::Entry::Vacant(e) => {
                e.insert(value.clone());
                Ok(())
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn get_aggregated(&self, key: &Option<Tuple>) -> AggregateResult<Value> {
        if let Some(first) = self.maxs.get(key) {
            Ok(first.clone())
        } else {
            Err(AggregateError::KeyNotFound)
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MinAggregate {
    pub(crate) mins: HashMap<Option<Tuple>, Value>,
}

impl MinAggregate {
    pub(crate) fn new() -> Self {
        MinAggregate { mins: HashMap::new() }
    }

    #[cfg(test)]
    pub(crate) fn add_record(&mut self, key: &Option<Tuple>, value: &Value) -> AggregateResult<()> {
        match self.mins.entry(key.clone()) {
            hashbrown::hash_map::Entry::Occupied(mut e) => {
                let greater_than = match (e.get(), value) {
                    (&Value::Int(i1), &Value::Int(i2)) => i1 > i2,
                    (&Value::Float(f1), &Value::Float(f2)) => f1 > f2,
                    _ => {
                        return Err(AggregateError::InvalidType);
                    }
                };
                if greater_than {
                    e.insert(value.clone());
                }
                Ok(())
            }
            hashbrown::hash_map::Entry::Vacant(e) => {
                e.insert(value.clone());
                Ok(())
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn get_aggregated(&self, key: &Option<Tuple>) -> AggregateResult<Value> {
        if let Some(first) = self.mins.get(key) {
            Ok(first.clone())
        } else {
            Err(AggregateError::KeyNotFound)
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FirstAggregate {
    pub(crate) firsts: HashMap<Option<Tuple>, Value>,
}

impl FirstAggregate {
    pub(crate) fn new() -> Self {
        FirstAggregate { firsts: HashMap::new() }
    }

    #[cfg(test)]
    pub(crate) fn add_record(&mut self, key: &Option<Tuple>, value: &Value) -> AggregateResult<()> {
        if !self.firsts.contains_key(key) {
            self.firsts.insert(key.clone(), value.clone());
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn get_aggregated(&self, key: &Option<Tuple>) -> AggregateResult<Value> {
        if let Some(first) = self.firsts.get(key) {
            Ok(first.clone())
        } else {
            Err(AggregateError::KeyNotFound)
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LastAggregate {
    pub(crate) lasts: HashMap<Option<Tuple>, Value>,
}

impl LastAggregate {
    pub(crate) fn new() -> Self {
        LastAggregate { lasts: HashMap::new() }
    }

    #[cfg(test)]
    pub(crate) fn add_record(&mut self, key: &Option<Tuple>, value: &Value) -> AggregateResult<()> {
        self.lasts.insert(key.clone(), value.clone());
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn get_aggregated(&self, key: &Option<Tuple>) -> AggregateResult<Value> {
        if let Some(last) = self.lasts.get(key) {
            Ok(last.clone())
        } else {
            Err(AggregateError::KeyNotFound)
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct ApproxCountDistinctAggregate {
    pub(crate) counts: HashMap<Option<Tuple>, HyperLogLog<Value>>,
}

impl PartialEq for ApproxCountDistinctAggregate {
    fn eq(&self, other: &Self) -> bool {
        if self.counts.len() != other.counts.len() {
            return false;
        }
        self.counts.keys().all(|k| other.counts.contains_key(k))
            && self
                .counts
                .iter()
                .all(|(k, v)| other.counts.get(k).is_some_and(|ov| v.count() == ov.count()))
    }
}

impl Eq for ApproxCountDistinctAggregate {}

impl ApproxCountDistinctAggregate {
    pub(crate) fn new() -> Self {
        ApproxCountDistinctAggregate { counts: HashMap::new() }
    }

    #[cfg(test)]
    pub(crate) fn add_record(&mut self, key: &Option<Tuple>, value: &Value) -> AggregateResult<()> {
        if let &Value::Null = value {
            //Null value doesn't contribute to the total count
            return Ok(());
        };

        if let Some(hll) = self.counts.get_mut(key) {
            hll.add(value);
        } else {
            let mut hll = HyperLogLog::new(8);
            hll.add(value);
            self.counts.insert(key.clone(), hll);
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn get_aggregated(&self, key: &Option<Tuple>) -> AggregateResult<Value> {
        if let Some(hll) = self.counts.get(key) {
            cardinality_value(hll.count())
        } else {
            Err(AggregateError::KeyNotFound)
        }
    }
}

/// How a given aggregate extracts its input value from each row.
#[derive(Debug, Clone)]
pub(crate) enum ExtractionStrategy {
    /// Evaluate an expression against the row's variables (most aggregates).
    Expression(Expression),
    /// Look up a column by name in the row's variables (PercentileDisc, ApproxPercentile).
    ColumnLookup(String),
    /// Capture the entire record as a Value::Object (GroupAs).
    RecordCapture,
    /// No value needed; just count rows (count(*)).
    None,
}

/// What kind of accumulator to create (no data, just the type tag).
#[derive(Debug, Clone)]
pub(crate) enum AccumulatorKind {
    Count,
    CountStar,
    Sum,
    Avg,
    Min,
    Max,
    First,
    Last,
    GroupAs,
    ApproxCountDistinct,
    PercentileDisc {
        percentile: OrderedFloat<f64>,
        ordering: Ordering,
    },
    ApproxPercentile {
        percentile: OrderedFloat<f64>,
        ordering: Ordering,
    },
}

/// Per-group accumulator state (one per aggregate in the SELECT).
///
/// Comparable value families of `value_less_than` (matching `ValueFamily` in
/// `lean/Logq/Value.lean`, extended with `DateTime` and non-comparable `Other`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ValueFamily {
    Number = 0,
    String = 1,
    Boolean = 2,
    DateTime = 3,
    Other = 4,
}

impl ValueFamily {
    #[inline]
    pub(crate) fn of(v: &Value) -> Self {
        match v {
            Value::Int(_) | Value::Float(_) => Self::Number,
            Value::String(_) => Self::String,
            Value::Boolean(_) => Self::Boolean,
            Value::DateTime(_) => Self::DateTime,
            _ => Self::Other,
        }
    }

    #[inline]
    fn idx(self) -> usize {
        self as usize
    }
}

#[derive(Debug, Clone)]
pub(crate) struct FamilyExtremum {
    first: ValueFamily,
    slots: [Option<Value>; 5],
}

/// Family-partitioned partial state for parallel `MIN` / `MAX`
/// (verified in `lean/Logq/Aggregate.lean`: `ExtremumState.merge_step`,
/// `ExtremumState.finalize_fold_eq_seq`).
///
/// Homogeneous inputs remain inline in `Single(Value)` with zero heap allocation
/// and keep `size_of::<AccumulatorState>() <= 40`. Only a group that observes values
/// from multiple type families promotes to `Multi(Box<FamilyExtremum>)`.
#[derive(Debug, Clone)]
pub(crate) enum ExtremumState {
    Empty,
    Single(Value),
    Multi(Box<FamilyExtremum>),
}

impl ExtremumState {
    #[inline]
    fn is_strictly_better(candidate: &Value, current: &Value, is_max: bool) -> bool {
        if is_max {
            value_less_than(current, candidate)
        } else {
            value_less_than(candidate, current)
        }
    }

    #[inline]
    fn update_slot(slot: &mut Option<Value>, val: &Value, is_max: bool) {
        match slot {
            None => *slot = Some(val.clone()),
            Some(cur) => {
                if Self::is_strictly_better(val, cur, is_max) {
                    *cur = val.clone();
                }
            }
        }
    }

    #[inline]
    fn merge_slot_owned(earlier: &mut Option<Value>, later: Value, is_max: bool) {
        match earlier {
            None => *earlier = Some(later),
            Some(cur) => {
                if Self::is_strictly_better(&later, cur, is_max) {
                    *cur = later;
                }
            }
        }
    }

    /// Accumulate one non-absent (`val != Null && val != Missing`) value.
    pub(crate) fn accumulate(&mut self, val: &Value, is_max: bool) {
        match self {
            Self::Empty => *self = Self::Single(val.clone()),
            Self::Single(cur) => {
                let cur_fam = ValueFamily::of(cur);
                let val_fam = ValueFamily::of(val);
                if cur_fam == val_fam {
                    if Self::is_strictly_better(val, cur, is_max) {
                        *cur = val.clone();
                    }
                } else {
                    let prev = std::mem::replace(cur, Value::Missing);
                    let mut slots: [Option<Value>; 5] = std::array::from_fn(|_| None);
                    slots[cur_fam.idx()] = Some(prev);
                    slots[val_fam.idx()] = Some(val.clone());
                    *self = Self::Multi(Box::new(FamilyExtremum { first: cur_fam, slots }));
                }
            }
            Self::Multi(multi) => {
                let idx = ValueFamily::of(val).idx();
                Self::update_slot(&mut multi.slots[idx], val, is_max);
            }
        }
    }

    /// Typed fast path for `Int64` columns.
    #[inline]
    pub(crate) fn accumulate_i64(&mut self, v: i64, is_max: bool) {
        match self {
            Self::Empty => *self = Self::Single(Value::Int(v)),
            Self::Single(Value::Int(cur)) => {
                if (is_max && *cur < v) || (!is_max && v < *cur) {
                    *cur = v;
                }
            }
            _ => self.accumulate(&Value::Int(v), is_max),
        }
    }

    /// Typed fast path for `Float64` columns.
    #[inline]
    pub(crate) fn accumulate_f64(&mut self, v: f64, is_max: bool) {
        let f = OrderedFloat(v);
        match self {
            Self::Empty => *self = Self::Single(Value::Float(f)),
            Self::Single(Value::Float(cur)) => {
                if (is_max && *cur < f) || (!is_max && f < *cur) {
                    *cur = f;
                }
            }
            _ => self.accumulate(&Value::Float(f), is_max),
        }
    }

    /// Merge a later chunk's state (`other`) into this earlier chunk's state (`self`).
    pub(crate) fn merge_from(&mut self, other: Self, is_max: bool) {
        match other {
            Self::Empty => {}
            Self::Single(b) => match self {
                Self::Empty => *self = Self::Single(b),
                Self::Single(a) => {
                    let fa = ValueFamily::of(a);
                    let fb = ValueFamily::of(&b);
                    if fa == fb {
                        if Self::is_strictly_better(&b, a, is_max) {
                            *a = b;
                        }
                    } else {
                        let prev = std::mem::replace(a, Value::Missing);
                        let mut slots: [Option<Value>; 5] = std::array::from_fn(|_| None);
                        slots[fa.idx()] = Some(prev);
                        slots[fb.idx()] = Some(b);
                        *self = Self::Multi(Box::new(FamilyExtremum { first: fa, slots }));
                    }
                }
                Self::Multi(ma) => {
                    let idx = ValueFamily::of(&b).idx();
                    Self::merge_slot_owned(&mut ma.slots[idx], b, is_max);
                }
            },
            Self::Multi(mut mb) => match std::mem::replace(self, Self::Empty) {
                Self::Empty => *self = Self::Multi(mb),
                Self::Single(a) => {
                    let fa = ValueFamily::of(&a);
                    let slot = &mut mb.slots[fa.idx()];
                    match slot {
                        None => *slot = Some(a),
                        Some(b) => {
                            if !Self::is_strictly_better(b, &a, is_max) {
                                *b = a;
                            }
                        }
                    }
                    mb.first = fa;
                    *self = Self::Multi(mb);
                }
                Self::Multi(mut ma) => {
                    for (slot_a, slot_b) in ma.slots.iter_mut().zip(mb.slots) {
                        if let Some(b) = slot_b {
                            Self::merge_slot_owned(slot_a, b, is_max);
                        }
                    }
                    *self = Self::Multi(ma);
                }
            },
        }
    }

    #[inline]
    pub(crate) fn finalize_ref(&self) -> Option<&Value> {
        match self {
            Self::Empty => None,
            Self::Single(v) => Some(v),
            Self::Multi(multi) => multi.slots[multi.first.idx()].as_ref(),
        }
    }

    pub(crate) fn finalize(&self) -> Value {
        self.finalize_ref().cloned().unwrap_or(Value::Null)
    }

    pub(crate) fn estimated_payload_bytes(&self) -> usize {
        use crate::execution::memory::estimate_value;
        match self {
            Self::Empty => 0,
            Self::Single(v) => estimate_value(v),
            Self::Multi(multi) => {
                std::mem::size_of::<FamilyExtremum>() + multi.slots.iter().flatten().map(estimate_value).sum::<usize>()
            }
        }
    }
}

/// Exact integer / IEEE 754 binary64 sum accumulator state, matching
/// `SumState` in `lean/Logq/Aggregate.lean`.
///
/// The `i128` integer total is stored as two 64-bit limbs so `SumState` keeps
/// 8-byte alignment and does not inflate `AccumulatorState`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SumState {
    Empty,
    IntOnly(u64, u64),
    Float(OrderedFloat<f64>),
}

impl SumState {
    #[inline]
    pub(crate) fn from_i128(v: i128) -> Self {
        let bits = v as u128;
        Self::IntOnly(bits as u64, (bits >> 64) as u64)
    }

    #[inline]
    pub(crate) fn int_total(lo: u64, hi: u64) -> i128 {
        ((u128::from(hi) << 64) | u128::from(lo)) as i128
    }

    #[inline]
    pub(crate) fn is_int_compatible(&self) -> bool {
        matches!(self, Self::Empty | Self::IntOnly(..))
    }

    #[inline]
    pub(crate) fn add_int(&mut self, v: i64) -> AggregateResult<()> {
        self.add_int_i128(i128::from(v))
    }

    #[inline]
    pub(crate) fn add_int_i128(&mut self, v: i128) -> AggregateResult<()> {
        match *self {
            Self::Empty => *self = Self::from_i128(v),
            Self::IntOnly(lo, hi) => {
                let total = Self::int_total(lo, hi)
                    .checked_add(v)
                    .ok_or(AggregateError::NumericOverflow)?;
                *self = Self::from_i128(total);
            }
            Self::Float(total) => {
                *self = Self::Float(OrderedFloat(total.into_inner() + (v as f64)));
            }
        }
        Ok(())
    }

    #[inline]
    pub(crate) fn add_f64(&mut self, v: f64) {
        match *self {
            Self::Empty => *self = Self::Float(OrderedFloat(v)),
            Self::IntOnly(lo, hi) => {
                let total = Self::int_total(lo, hi) as f64;
                *self = Self::Float(OrderedFloat(total + v));
            }
            Self::Float(total) => {
                *self = Self::Float(OrderedFloat(total.into_inner() + v));
            }
        }
    }

    #[inline]
    pub(crate) fn merge(&mut self, other: Self) -> AggregateResult<()> {
        match (*self, other) {
            (_, Self::Empty) => {}
            (Self::Empty, other) => *self = other,
            (Self::IntOnly(a_lo, a_hi), Self::IntOnly(b_lo, b_hi)) => {
                let total = Self::int_total(a_lo, a_hi)
                    .checked_add(Self::int_total(b_lo, b_hi))
                    .ok_or(AggregateError::NumericOverflow)?;
                *self = Self::from_i128(total);
            }
            (Self::IntOnly(a_lo, a_hi), Self::Float(b)) => {
                let a = Self::int_total(a_lo, a_hi) as f64;
                *self = Self::Float(OrderedFloat(a + b.into_inner()));
            }
            (Self::Float(a), Self::IntOnly(b_lo, b_hi)) => {
                let b = Self::int_total(b_lo, b_hi) as f64;
                *self = Self::Float(OrderedFloat(a.into_inner() + b));
            }
            (Self::Float(a), Self::Float(b)) => {
                *self = Self::Float(OrderedFloat(a.into_inner() + b.into_inner()));
            }
        }
        Ok(())
    }

    #[inline]
    pub(crate) fn finalize(&self) -> AggregateResult<Value> {
        match *self {
            Self::Empty => Ok(Value::Null),
            Self::IntOnly(lo, hi) => i64::try_from(Self::int_total(lo, hi))
                .map(Value::Int)
                .map_err(|_| AggregateError::NumericOverflow),
            Self::Float(total) => Ok(Value::Float(total)),
        }
    }

    #[inline]
    pub(crate) fn validate_finalize(&self) -> AggregateResult<()> {
        match *self {
            Self::IntOnly(lo, hi) => i64::try_from(Self::int_total(lo, hi))
                .map(|_| ())
                .map_err(|_| AggregateError::NumericOverflow),
            Self::Empty | Self::Float(_) => Ok(()),
        }
    }
}

/// Derives `Debug` and `Clone` only.
/// Does NOT derive `PartialEq` or `Eq` because:
///   - `HyperLogLog` (pdatastructs) does not implement `PartialEq`
///   - `TDigest` does not soundly implement `Eq` (NaN in f64 centroids)
#[derive(Debug, Clone)]
pub(crate) enum AccumulatorState {
    Count(u64),
    CountStar(u64),
    Sum(SumState),
    Avg {
        sum: OrderedFloat<f64>,
        count: u64,
    },
    Min(ExtremumState),
    Max(ExtremumState),
    First(Option<Value>),
    Last(Option<Value>),
    GroupAs(Vec<Value>),
    ApproxCountDistinct(HyperLogLog<Value>),
    /// Boxed to keep `AccumulatorState` compact (40 bytes) when `percentile` is `f64`.
    PercentileDisc(Box<PercentileDiscState>),
    /// Boxed: kept inline, the t-digest would more than double the size of every
    /// accumulator, and GROUP BY keeps one accumulator per group and aggregate.
    ApproxPercentile(Box<ApproxPercentileState>),
}

#[derive(Debug, Clone)]
pub(crate) struct PercentileDiscState {
    pub(crate) values: Vec<Value>,
    pub(crate) percentile: OrderedFloat<f64>,
    pub(crate) ordering: Ordering,
}

#[derive(Debug, Clone)]
pub(crate) struct ApproxPercentileState {
    pub(crate) digest: TDigest,
    pub(crate) buffer: Vec<Value>,
    pub(crate) percentile: OrderedFloat<f64>,
    pub(crate) ordering: Ordering,
}

impl AccumulatorState {
    /// Create a fresh accumulator from its kind tag.
    pub(crate) fn new(kind: &AccumulatorKind) -> Self {
        match kind {
            AccumulatorKind::Count => AccumulatorState::Count(0),
            AccumulatorKind::CountStar => AccumulatorState::CountStar(0),
            AccumulatorKind::Sum => AccumulatorState::Sum(SumState::Empty),
            AccumulatorKind::Avg => AccumulatorState::Avg {
                sum: OrderedFloat(0.0),
                count: 0,
            },
            AccumulatorKind::Min => AccumulatorState::Min(ExtremumState::Empty),
            AccumulatorKind::Max => AccumulatorState::Max(ExtremumState::Empty),
            AccumulatorKind::First => AccumulatorState::First(None),
            AccumulatorKind::Last => AccumulatorState::Last(None),
            AccumulatorKind::GroupAs => AccumulatorState::GroupAs(Vec::new()),
            AccumulatorKind::ApproxCountDistinct => AccumulatorState::ApproxCountDistinct(HyperLogLog::new(8)),
            AccumulatorKind::PercentileDisc { percentile, ordering } => {
                AccumulatorState::PercentileDisc(Box::new(PercentileDiscState {
                    values: Vec::new(),
                    percentile: *percentile,
                    ordering: *ordering,
                }))
            }
            AccumulatorKind::ApproxPercentile { percentile, ordering } => {
                AccumulatorState::ApproxPercentile(Box::new(ApproxPercentileState {
                    digest: TDigest::new_with_size(100),
                    buffer: Vec::new(),
                    percentile: *percentile,
                    ordering: *ordering,
                }))
            }
        }
    }

    /// Per-row update with a value.
    ///
    /// Null/Missing policy:
    /// - Value::Missing: always skipped (no-op) for all variants
    /// - Value::Null: skipped except for First/Last/GroupAs, which retain it
    pub(crate) fn accumulate(&mut self, val: &Value) -> AggregateResult<()> {
        // Universal Missing skip
        if matches!(val, Value::Missing) {
            return Ok(());
        }
        if matches!(val, Value::Null)
            && matches!(
                self,
                Self::Min(_) | Self::Max(_) | Self::PercentileDisc(_) | Self::ApproxPercentile(_)
            )
        {
            return Ok(());
        }
        match self {
            AccumulatorState::Count(count) => {
                if !matches!(val, Value::Null) {
                    *count = count.checked_add(1).ok_or(AggregateError::CardinalityOverflow)?;
                }
            }
            AccumulatorState::Sum(state) => {
                if matches!(val, Value::Null) {
                    return Ok(());
                }
                match val {
                    Value::Int(i) => state.add_int(*i)?,
                    Value::Float(f) => state.add_f64(f.into_inner()),
                    _ => return Err(AggregateError::InvalidType),
                }
            }
            AccumulatorState::Avg { sum, count } => {
                if matches!(val, Value::Null) {
                    return Ok(());
                }
                let fval: f64 = match val {
                    Value::Int(i) => *i as f64,
                    Value::Float(f) => f.into_inner(),
                    _ => return Err(AggregateError::InvalidType),
                };
                *sum += fval;
                *count = count.checked_add(1).ok_or(AggregateError::CardinalityOverflow)?;
            }
            AccumulatorState::Min(ext) => {
                ext.accumulate(val, false);
            }
            AccumulatorState::Max(ext) => {
                ext.accumulate(val, true);
            }
            AccumulatorState::First(slot) => {
                if slot.is_none() {
                    *slot = Some(val.clone());
                }
            }
            AccumulatorState::Last(slot) => {
                *slot = Some(val.clone());
            }
            AccumulatorState::GroupAs(vals) => {
                vals.push(val.clone());
            }
            AccumulatorState::ApproxCountDistinct(hll) => {
                if !matches!(val, Value::Null) {
                    hll.add(val);
                }
            }
            AccumulatorState::PercentileDisc(state) => {
                state.values.push(val.clone());
            }
            AccumulatorState::ApproxPercentile(state) => {
                let ApproxPercentileState { digest, buffer, .. } = state.as_mut();
                if !matches!(val, Value::Int(_) | Value::Float(_)) {
                    return Err(AggregateError::InvalidType);
                }
                buffer.push(val.clone());
                if buffer.len() >= 10000 {
                    let mut fvec = Vec::new();
                    for v in buffer.iter() {
                        match v {
                            Value::Float(f) => fvec.push(f.into_inner()),
                            Value::Int(i) => fvec.push(*i as f64),
                            _ => return Err(AggregateError::InvalidType),
                        }
                    }
                    *digest = digest.merge_unsorted(fvec);
                    buffer.clear();
                }
            }
            AccumulatorState::CountStar(_) => {
                unreachable!("CountStar should use accumulate_row()");
            }
        }
        Ok(())
    }

    /// Per-row update with no value (for count(*) only).
    pub(crate) fn accumulate_row(&mut self) -> AggregateResult<()> {
        match self {
            AccumulatorState::CountStar(count) => {
                *count = count.checked_add(1).ok_or(AggregateError::CardinalityOverflow)?;
                Ok(())
            }
            _ => unreachable!("accumulate_row called on non-CountStar"),
        }
    }

    /// Produce the output value for emission.
    ///
    /// Takes `&mut self` because `ApproxPercentile` must flush its internal
    /// buffer into the TDigest before computing the quantile.
    pub(crate) fn finalize(&mut self) -> AggregateResult<Value> {
        match self {
            AccumulatorState::Count(c) | AccumulatorState::CountStar(c) => cardinality_value(*c),
            AccumulatorState::Sum(state) => state.finalize(),
            AccumulatorState::Avg { sum, count } => {
                if *count == 0 {
                    return Ok(Value::Null);
                }
                let Value::Int(checked_count) = cardinality_value(*count)? else {
                    unreachable!("checked cardinality is Int64");
                };
                Ok(Value::Float(OrderedFloat(sum.into_inner() / checked_count as f64)))
            }
            AccumulatorState::Min(ext) | AccumulatorState::Max(ext) => Ok(ext.finalize()),
            AccumulatorState::First(v) | AccumulatorState::Last(v) => Ok(v.clone().unwrap_or(Value::Null)),
            AccumulatorState::GroupAs(vals) => Ok(Value::Array(vals.clone())),
            AccumulatorState::ApproxCountDistinct(hll) => cardinality_value(hll.count()),
            AccumulatorState::PercentileDisc(state) => {
                let PercentileDiscState {
                    values,
                    percentile,
                    ordering,
                } = state.as_mut();
                validate_percentile(percentile.into_inner())?;
                if values.is_empty() {
                    return Ok(Value::Null);
                }
                values.sort_by(|a, b| value_cmp(a, b, ordering));
                let idx = discrete_percentile_index(values.len(), percentile.into_inner());
                Ok(values[idx].clone())
            }
            AccumulatorState::ApproxPercentile(state) => {
                let ApproxPercentileState {
                    digest,
                    buffer,
                    percentile,
                    ordering,
                } = state.as_mut();
                validate_percentile(percentile.into_inner())?;
                if buffer.is_empty() && digest.count() <= f64::EPSILON {
                    return Ok(Value::Null);
                }
                // Flush remaining buffer
                if !buffer.is_empty() {
                    let mut fvec = Vec::new();
                    for v in buffer.iter() {
                        match v {
                            Value::Float(f) => fvec.push(f.into_inner()),
                            Value::Int(i) => fvec.push(*i as f64),
                            _ => return Err(AggregateError::InvalidType),
                        }
                    }
                    *digest = digest.merge_unsorted(fvec);
                    buffer.clear();
                }
                let mut f64_pct = percentile.into_inner();
                if *ordering == Ordering::Desc {
                    f64_pct = 1.0 - f64_pct;
                }
                let result = digest.estimate_quantile(f64_pct);
                Ok(Value::Float(OrderedFloat(result)))
            }
        }
    }

    /// Whether this accumulator's finalized value can be validated, compared, and materialized
    /// from `&self` with zero intermediate heap allocations.
    #[inline]
    pub(crate) fn supports_borrowed_compare(&self) -> bool {
        matches!(
            self,
            AccumulatorState::Count(_)
                | AccumulatorState::CountStar(_)
                | AccumulatorState::Sum(_)
                | AccumulatorState::Avg { .. }
                | AccumulatorState::Min(_)
                | AccumulatorState::Max(_)
                | AccumulatorState::First(_)
                | AccumulatorState::Last(_)
        )
    }

    /// Validate that finalizing this accumulator cannot fail (e.g. `i64` cardinality overflow
    /// on `COUNT`/`AVG` or `i64` range overflow on integer-only `SUM`), so fused Top-N pruning
    /// preserves the exact error behavior of full output.
    #[inline]
    pub(crate) fn validate_finalize(&self) -> AggregateResult<()> {
        match self {
            AccumulatorState::Count(c) | AccumulatorState::CountStar(c) => cardinality_value(*c).map(|_| ()),
            AccumulatorState::Sum(state) => state.validate_finalize(),
            AccumulatorState::Avg { count, .. } => cardinality_value(*count).map(|_| ()),
            AccumulatorState::Min(_)
            | AccumulatorState::Max(_)
            | AccumulatorState::First(_)
            | AccumulatorState::Last(_) => Ok(()),
            _ => Err(AggregateError::InvalidType),
        }
    }

    /// Compare this accumulator's finalized value against `other` with zero heap allocations.
    /// Caller must verify `self.supports_borrowed_compare()`.
    #[inline]
    pub(crate) fn compare_finalized(&self, other: &Value) -> AggregateResult<std::cmp::Ordering> {
        use crate::execution::prefix_sort::compare_values;
        match self {
            AccumulatorState::Count(c) | AccumulatorState::CountStar(c) => {
                let val = cardinality_value(*c)?;
                Ok(compare_values(&val, other))
            }
            AccumulatorState::Sum(state) => {
                let val = state.finalize()?;
                Ok(compare_values(&val, other))
            }
            AccumulatorState::Avg { sum, count } => {
                let val = if *count == 0 {
                    Value::Null
                } else {
                    let Value::Int(checked_count) = cardinality_value(*count)? else {
                        unreachable!("checked cardinality is Int64");
                    };
                    Value::Float(OrderedFloat(sum.into_inner() / checked_count as f64))
                };
                Ok(compare_values(&val, other))
            }
            AccumulatorState::Min(ext) | AccumulatorState::Max(ext) => {
                Ok(compare_values(ext.finalize_ref().unwrap_or(&Value::Null), other))
            }
            AccumulatorState::First(v) | AccumulatorState::Last(v) => {
                Ok(compare_values(v.as_ref().unwrap_or(&Value::Null), other))
            }
            _ => unreachable!("compare_finalized requires supports_borrowed_compare()"),
        }
    }

    /// Finalize an immutable mergeable accumulator without cloning its internal container.
    /// Caller must verify `self.supports_borrowed_compare()`.
    #[inline]
    pub(crate) fn finalize_immutable(&self) -> AggregateResult<Value> {
        match self {
            AccumulatorState::Count(c) | AccumulatorState::CountStar(c) => cardinality_value(*c),
            AccumulatorState::Sum(state) => state.finalize(),
            AccumulatorState::Avg { sum, count } => {
                if *count == 0 {
                    Ok(Value::Null)
                } else {
                    let Value::Int(checked_count) = cardinality_value(*count)? else {
                        unreachable!("checked cardinality is Int64");
                    };
                    Ok(Value::Float(OrderedFloat(sum.into_inner() / checked_count as f64)))
                }
            }
            AccumulatorState::Min(ext) | AccumulatorState::Max(ext) => Ok(ext.finalize()),
            AccumulatorState::First(v) | AccumulatorState::Last(v) => Ok(v.clone().unwrap_or(Value::Null)),
            _ => unreachable!("finalize_immutable requires supports_borrowed_compare()"),
        }
    }

    /// Merge another accumulator's state into this one.
    /// Used to combine partial aggregations from adjacent parallel chunks.
    /// `self` is from the earlier chunk, `other` is from the later chunk.
    #[cfg(test)]
    pub(crate) fn merge(&mut self, other: &AccumulatorState) {
        match (self, other) {
            (AccumulatorState::Count(a), AccumulatorState::Count(b)) => *a = a.saturating_add(*b),
            (AccumulatorState::CountStar(a), AccumulatorState::CountStar(b)) => *a = a.saturating_add(*b),
            (AccumulatorState::Sum(a), AccumulatorState::Sum(b)) => {
                let _ = a.merge(*b);
            }
            (
                AccumulatorState::Avg {
                    sum: a_sum,
                    count: a_count,
                },
                AccumulatorState::Avg {
                    sum: b_sum,
                    count: b_count,
                },
            ) => {
                *a_sum = OrderedFloat(a_sum.0 + b_sum.0);
                *a_count = a_count.saturating_add(*b_count);
            }
            (AccumulatorState::Min(a), AccumulatorState::Min(b)) => {
                a.merge_from(b.clone(), false);
            }
            (AccumulatorState::Max(a), AccumulatorState::Max(b)) => {
                a.merge_from(b.clone(), true);
            }
            (AccumulatorState::First(a), AccumulatorState::First(b)) => {
                if a.is_none() {
                    *a = b.clone();
                }
            }
            (AccumulatorState::Last(a), AccumulatorState::Last(b)) => {
                if b.is_some() {
                    *a = b.clone();
                }
            }
            (AccumulatorState::GroupAs(a_vals), AccumulatorState::GroupAs(b_vals)) => {
                a_vals.extend(b_vals.iter().cloned());
            }
            (AccumulatorState::ApproxCountDistinct(a), AccumulatorState::ApproxCountDistinct(b)) => {
                a.merge(b);
            }
            (AccumulatorState::PercentileDisc(a), AccumulatorState::PercentileDisc(b)) => {
                a.values.extend(b.values.iter().cloned());
            }
            (AccumulatorState::ApproxPercentile(a), AccumulatorState::ApproxPercentile(b)) => {
                let ApproxPercentileState {
                    digest: a_digest,
                    buffer: a_buf,
                    ..
                } = a.as_mut();
                let ApproxPercentileState {
                    digest: b_digest,
                    buffer: b_buf,
                    ..
                } = b.as_ref();
                // Flush a's buffer
                if !a_buf.is_empty() {
                    let mut a_values: Vec<f64> = a_buf
                        .drain(..)
                        .filter_map(|v| match v {
                            Value::Float(f) => Some(f.0),
                            Value::Int(i) => Some(i as f64),
                            _ => None,
                        })
                        .collect();
                    if !a_values.is_empty() {
                        a_values.sort_by(|x, y| x.partial_cmp(y).unwrap_or(std::cmp::Ordering::Equal));
                        *a_digest = TDigest::merge_digests(vec![
                            a_digest.clone(),
                            TDigest::new_with_size(100).merge_sorted(a_values),
                        ]);
                    }
                }
                // Flush b's buffer and merge
                let b_flushed = if !b_buf.is_empty() {
                    let mut b_values: Vec<f64> = b_buf
                        .iter()
                        .filter_map(|v| match v {
                            Value::Float(f) => Some(f.0),
                            Value::Int(i) => Some(*i as f64),
                            _ => None,
                        })
                        .collect();
                    if !b_values.is_empty() {
                        b_values.sort_by(|x, y| x.partial_cmp(y).unwrap_or(std::cmp::Ordering::Equal));
                        TDigest::merge_digests(vec![
                            b_digest.clone(),
                            TDigest::new_with_size(100).merge_sorted(b_values),
                        ])
                    } else {
                        b_digest.clone()
                    }
                } else {
                    b_digest.clone()
                };
                *a_digest = TDigest::merge_digests(vec![a_digest.clone(), b_flushed]);
            }
            _ => {
                panic!("mismatched accumulator types in merge");
            }
        }
    }
}

/// All aggregate state for a single group.
#[derive(Debug, Clone)]
pub(crate) struct GroupState {
    pub(crate) accumulators: Vec<AccumulatorState>,
}

impl GroupState {
    pub(crate) fn new(defs: &[AggregateDef]) -> Self {
        GroupState {
            accumulators: defs.iter().map(|d| AccumulatorState::new(&d.kind)).collect(),
        }
    }

    /// Merge another GroupState into this one, element-wise.
    /// `self` is from the earlier chunk, `other` is from the later chunk.
    #[cfg(test)]
    pub(crate) fn merge(&mut self, other: &GroupState) {
        assert_eq!(self.accumulators.len(), other.accumulators.len());
        for (a, b) in self.accumulators.iter_mut().zip(other.accumulators.iter()) {
            a.merge(b);
        }
    }
}

/// Definition of one aggregate (built once in GroupByStream::new).
#[derive(Debug, Clone)]
pub(crate) struct AggregateDef {
    pub(crate) kind: AccumulatorKind,
    pub(crate) extraction: ExtractionStrategy,
    pub(crate) name: Option<String>,
}

impl AggregateDef {
    pub(crate) fn from_named_aggregate(na: &NamedAggregate) -> Self {
        let (kind, extraction) = match &na.aggregate {
            Aggregate::Count(_, Named::Star) => (AccumulatorKind::CountStar, ExtractionStrategy::None),
            Aggregate::Count(_, Named::Expression(expr, _)) => {
                (AccumulatorKind::Count, ExtractionStrategy::Expression(expr.clone()))
            }
            Aggregate::Sum(_, Named::Expression(expr, _)) => {
                (AccumulatorKind::Sum, ExtractionStrategy::Expression(expr.clone()))
            }
            Aggregate::Avg(_, Named::Expression(expr, _)) => {
                (AccumulatorKind::Avg, ExtractionStrategy::Expression(expr.clone()))
            }
            Aggregate::Min(_, Named::Expression(expr, _)) => {
                (AccumulatorKind::Min, ExtractionStrategy::Expression(expr.clone()))
            }
            Aggregate::Max(_, Named::Expression(expr, _)) => {
                (AccumulatorKind::Max, ExtractionStrategy::Expression(expr.clone()))
            }
            Aggregate::First(_, Named::Expression(expr, _)) => {
                (AccumulatorKind::First, ExtractionStrategy::Expression(expr.clone()))
            }
            Aggregate::Last(_, Named::Expression(expr, _)) => {
                (AccumulatorKind::Last, ExtractionStrategy::Expression(expr.clone()))
            }
            Aggregate::ApproxCountDistinct(_, Named::Expression(expr, _)) => (
                AccumulatorKind::ApproxCountDistinct,
                ExtractionStrategy::Expression(expr.clone()),
            ),
            Aggregate::GroupAs(_, _) => (AccumulatorKind::GroupAs, ExtractionStrategy::RecordCapture),
            Aggregate::PercentileDisc(agg, col_name) => (
                AccumulatorKind::PercentileDisc {
                    percentile: agg.percentile,
                    ordering: agg.ordering,
                },
                ExtractionStrategy::ColumnLookup(col_name.clone()),
            ),
            Aggregate::ApproxPercentile(agg, col_name) => (
                AccumulatorKind::ApproxPercentile {
                    percentile: agg.percentile,
                    ordering: agg.ordering,
                },
                ExtractionStrategy::ColumnLookup(col_name.clone()),
            ),
            _ => unreachable!("Star variant not valid for non-Count aggregates"),
        };
        AggregateDef {
            kind,
            extraction,
            name: na.name_opt.clone(),
        }
    }
}

/// Returns true if `a < b` for comparable Value types.
/// Used by Min/Max accumulators.
pub(crate) fn value_less_than(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Int(i1), Value::Int(i2)) => i1 < i2,
        (Value::Float(f1), Value::Float(f2)) => f1 < f2,
        (Value::Int(i), Value::Float(f)) => common::types::cmp_i64_f64(*i, f.into_inner()).is_lt(),
        (Value::Float(f), Value::Int(i)) => common::types::cmp_i64_f64(*i, f.into_inner()).is_gt(),
        (Value::String(s1), Value::String(s2)) => s1 < s2,
        (Value::DateTime(d1), Value::DateTime(d2)) => d1 < d2,
        (Value::Boolean(b1), Value::Boolean(b2)) => !b1 & b2,
        _ => false,
    }
}

/// Compare two Values with a given ordering direction.
/// Used by PercentileDisc finalize for sorting.
pub(crate) fn value_cmp(a: &Value, b: &Value, ordering: &Ordering) -> std::cmp::Ordering {
    let base = crate::execution::prefix_sort::compare_values(a, b);
    match ordering {
        Ordering::Asc => base,
        Ordering::Desc => base.reverse(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn single_gzip_full_aggregation_uses_worker_filter_projection_and_generic_states() {
        use std::io::Write;
        const REPEATS: i64 = 4096;
        let file = tempfile::NamedTempFile::with_suffix(".jsonl.gz").unwrap();
        let data = b"{\"g\":\"a\",\"x\":1,\"keep\":true}\n{\"g\":\"b\",\"x\":10,\"keep\":true}\n{\"g\":\"a\",\"x\":2,\"keep\":false}\n{\"g\":\"a\",\"x\":null,\"keep\":true}\n{\"g\":\"a\",\"keep\":true}\n{\"g\":\"b\",\"x\":3,\"keep\":true}\n{\"g\":\"a\",\"x\":\"invalid arithmetic\",\"keep\":false}\n";
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        let data = data.repeat(REPEATS as usize);
        assert!(data.len() > 512 * 1024, "exercise several producer chunks");
        encoder.write_all(&data).unwrap();
        std::fs::write(file.path(), encoder.finish().unwrap()).unwrap();
        let path = |name: &str| PathExpr::new(vec![PathSegment::AttrName(name.into())]);
        let named = |name: &str| Named::Expression(Expression::Variable(path(name)), None);
        let input = Node::Map(
            vec![
                Named::Expression(Expression::Variable(path("g")), Some("g".into())),
                Named::Expression(
                    Expression::Function(
                        "plus".into(),
                        vec![named("x"), Named::Expression(Expression::Constant(Value::Int(1)), None)],
                    ),
                    Some("v".into()),
                ),
            ],
            Box::new(Node::Filter(
                Box::new(Node::DataSource(
                    DataSource::File(file.path().to_owned(), "jsonl".into(), "it".into()),
                    vec![],
                )),
                Box::new(Formula::ExpressionPredicate(Box::new(Expression::Variable(path(
                    "keep",
                ))))),
            )),
        );
        let keys = vec![path("g")];
        let aggregates = vec![
            NamedAggregate::new(Aggregate::Sum(SumAggregate::new(), named("v")), Some("sum".into())),
            NamedAggregate::new(Aggregate::Avg(AvgAggregate::new(), named("v")), Some("avg".into())),
            NamedAggregate::new(
                Aggregate::Count(CountAggregate::new(), named("v")),
                Some("count_value".into()),
            ),
            NamedAggregate::new(
                Aggregate::Count(CountAggregate::new(), Named::Star),
                Some("count_all".into()),
            ),
        ];
        let registry = test_registry();
        let fields = JsonProjection::from_roots(vec!["g".into(), "x".into(), "keep".into()]);
        let memory = crate::execution::memory::MemoryTracker::default();
        assert!(
            Node::try_build_parallel_aggregation(
                &keys,
                &aggregates,
                &input,
                &Variables::new(),
                &registry,
                &[],
                BatchOptions {
                    threads: 4,
                    json_fields: Some(&fields),
                    scoped_projections: None,
                    memory: &memory,
                    fixed_scan: Default::default(),
                    join_build: Default::default(),
                }
            )
            .is_some(),
            "single gzip full aggregation should use the complete worker pipeline"
        );
        let budget = crate::execution::memory::MemoryTracker::new(Some(1024 * 1024));
        for (threads, memory) in [(1, &memory), (4, &budget)] {
            assert!(
                Node::try_build_parallel_aggregation(
                    &keys,
                    &aggregates,
                    &input,
                    &Variables::new(),
                    &registry,
                    &[],
                    BatchOptions {
                        threads,
                        json_fields: Some(&fields),
                        scoped_projections: None,
                        memory,
                        fixed_scan: Default::default(),
                        join_build: Default::default(),
                    }
                )
                .is_none(),
                "one-thread and budgeted gzip queries keep their existing path"
            );
        }
        let query = Node::GroupBy(keys, aggregates, Box::new(input));
        for (threads, limit) in [(1, None), (4, None), (4, Some(1024 * 1024))] {
            let mut stream = query
                .get_with_memory_limit(Variables::new(), registry.clone(), threads, limit)
                .unwrap();
            for (group, sum, avg, count_value, count_all) in [("a", 2i64, 2.0, 1i64, 3i64), ("b", 15, 7.5, 2, 2)] {
                let row = stream.next().unwrap().unwrap().into_variables();
                assert_eq!(row.get("g"), Some(&Value::String(group.into())));
                assert_eq!(row.get("sum"), Some(&Value::Int(sum * REPEATS)));
                assert_eq!(row.get("avg"), Some(&Value::Float(OrderedFloat(avg))));
                assert_eq!(row.get("count_value"), Some(&Value::Int(count_value * REPEATS)));
                assert_eq!(row.get("count_all"), Some(&Value::Int(count_all * REPEATS)));
            }
            assert!(stream.next().unwrap().is_none());
        }
    }

    #[cfg(unix)]
    #[test]
    fn multifile_parallel_aggregation_leaves_named_pipes_lazy() {
        let directory = tempfile::tempdir().unwrap();
        let invalid = directory.path().join("0.jsonl");
        let pipe = directory.path().join("1.jsonl");
        std::fs::write(&invalid, "{\"x\":[1,]}\n").unwrap();
        assert!(
            std::process::Command::new("mkfifo")
                .arg(&pipe)
                .status()
                .unwrap()
                .success()
        );
        let input = Node::Map(
            vec![],
            Box::new(Node::DataSource(
                DataSource::Files(vec![invalid, pipe], "jsonl".into(), "it".into()),
                vec![],
            )),
        );
        let aggregates = vec![NamedAggregate::new(
            Aggregate::Count(CountAggregate::new(), Named::Star),
            Some("n".into()),
        )];
        let registry = test_registry();
        assert!(
            Node::try_build_parallel_aggregation(
                &[],
                &aggregates,
                &input,
                &Variables::new(),
                &registry,
                &[],
                BatchOptions {
                    threads: 4,
                    json_fields: Some(&JsonProjection::default()),
                    scoped_projections: None,
                    memory: &crate::execution::memory::MemoryTracker::default(),
                    fixed_scan: Default::default(),
                    join_build: Default::default(),
                },
            )
            .is_none(),
            "non-regular inputs must keep the existing lazy serial path"
        );
        let query = Node::GroupBy(vec![], aggregates, Box::new(input));
        let mut stream = query.get(Variables::new(), registry, 4).unwrap();
        assert!(matches!(stream.next(), Err(StreamError::Reader)));
    }

    #[test]
    fn multifile_json_aggregation_runs_filter_and_projection_in_shared_workers() {
        use crate::functions::{Arity, FunctionDef, NullHandling};
        use std::collections::BTreeSet;
        use std::io::Write;
        use std::sync::Mutex;

        let directory = tempfile::tempdir().unwrap();
        let mut paths = Vec::new();
        for file in 0..8 {
            let data = format!(
                "{{\"g\":0,\"x\":{},\"keep\":true}}\n{{\"g\":1,\"x\":{},\"keep\":false}}\n{{\"g\":1,\"x\":{},\"keep\":true}}\n",
                file * 10 + 1,
                file * 10 + 2,
                file * 10 + 3,
            );
            let path = directory
                .path()
                .join(format!("{file}.jsonl{}", if file % 2 == 0 { ".gz" } else { "" }));
            if file % 2 == 0 {
                let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
                encoder.write_all(data.as_bytes()).unwrap();
                std::fs::write(&path, encoder.finish().unwrap()).unwrap();
            } else {
                std::fs::write(&path, data).unwrap();
            }
            paths.push(path);
        }
        let calls = Arc::new(Mutex::new((BTreeSet::new(), Vec::new())));
        let recorded = calls.clone();
        let mut registry = FunctionRegistry::new();
        registry
            .register(FunctionDef {
                name: "record_worker".into(),
                arity: Arity::Exact(1),
                null_handling: NullHandling::Custom,
                func: Box::new(move |args| {
                    let mut calls = recorded.lock().unwrap();
                    calls
                        .0
                        .insert(std::thread::current().name().unwrap_or("unnamed").to_string());
                    calls.1.push(args[0].clone());
                    Ok(args[0].clone())
                }),
            })
            .unwrap();
        let path = |name: &str| PathExpr::new(vec![PathSegment::AttrName(name.into())]);
        let input = Node::Map(
            vec![
                Named::Expression(Expression::Variable(path("g")), Some("g".into())),
                Named::Expression(
                    Expression::Function(
                        "record_worker".into(),
                        vec![Named::Expression(Expression::Variable(path("x")), None)],
                    ),
                    Some("v".into()),
                ),
            ],
            Box::new(Node::Filter(
                Box::new(Node::DataSource(
                    DataSource::Files(paths, "jsonl".into(), "it".into()),
                    vec![],
                )),
                Box::new(Formula::ExpressionPredicate(Box::new(Expression::Variable(path(
                    "keep",
                ))))),
            )),
        );
        let value = || Named::Expression(Expression::Variable(path("v")), None);
        let query = Node::GroupBy(
            vec![path("g")],
            vec![
                NamedAggregate::new(Aggregate::Sum(SumAggregate::new(), value()), Some("sum".into())),
                NamedAggregate::new(Aggregate::Avg(AvgAggregate::new(), value()), Some("avg".into())),
                NamedAggregate::new(Aggregate::Count(CountAggregate::new(), Named::Star), Some("n".into())),
            ],
            Box::new(input),
        );
        let mut stream = query.get(Variables::new(), Arc::new(registry), 4).unwrap();
        for (group, sum, avg) in [(0, 288, 36.0), (1, 304, 38.0)] {
            let row = stream.next().unwrap().unwrap().into_variables();
            assert_eq!(row.get("g"), Some(&Value::Int(group)));
            assert_eq!(row.get("sum"), Some(&Value::Int(sum)));
            assert_eq!(row.get("avg"), Some(&Value::Float(OrderedFloat(avg))));
            assert_eq!(row.get("n"), Some(&Value::Int(8)));
        }
        assert!(stream.next().unwrap().is_none());
        let calls = calls.lock().unwrap();
        assert_eq!(calls.1.len(), 16, "filtered rows must never reach the projection");
        assert_eq!(calls.0, (0..4).map(|worker| format!("logq-scan-{worker}")).collect());
    }

    /// Shards for the DISTINCT routing tests, in path (= input) order. Keys first appear in
    /// later shards and repeat across shards; the values mix NULL, MISSING, numeric types,
    /// strings and nested values. `keep` filters rows, and `bad` makes the last shard
    /// unreadable.
    fn distinct_shards(directory: &std::path::Path, bad: bool) -> Vec<std::path::PathBuf> {
        use std::io::Write;
        let shards = [
            r#"{"g":"a","x":1,"keep":true} {"g":"a","x":1,"keep":true} {"g":"b","x":1.0,"keep":true} {"g":"z","x":9,"keep":false}"#,
            r#"{"g":"a","x":1,"keep":true} {"g":"a","x":"1","keep":true} {"g":null,"x":1,"keep":true} {"x":1,"keep":true}"#,
            "",
            r#"{"g":"c","x":[1],"keep":true} {"g":"c","x":{"k":1},"keep":true} {"g":"b","x":1.0,"keep":true} {"g":"b","x":1,"keep":true}"#,
            r#"{"g":"z","x":9,"keep":false} {"g":"z","x":9,"keep":true}"#,
            r#"{"g":"a","x":-0.0,"keep":true} {"g":"a","x":0.0,"keep":true} {"g":"a","x":0,"keep":true}"#,
            r#"{"g":null,"x":null,"keep":true} {"g":null,"keep":true} {"keep":true} {"keep":true}"#,
            r#"{"g":"a","x":1,"keep":true} {"x":1,"keep":true} {"g":"z","x":9,"keep":true}"#,
        ];
        let mut paths = Vec::new();
        for (index, shard) in shards.iter().enumerate() {
            let mut data: String = shard
                .split(' ')
                .filter(|row| !row.is_empty())
                .map(|row| format!("{row}\n"))
                .collect();
            if bad && index == shards.len() - 1 {
                data.push_str("{\"g\": }\n");
            }
            let path = directory.join(format!("{index}.jsonl{}", if index % 2 == 0 { ".gz" } else { "" }));
            if index % 2 == 0 {
                let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
                encoder.write_all(data.as_bytes()).unwrap();
                std::fs::write(&path, encoder.finish().unwrap()).unwrap();
            } else {
                std::fs::write(&path, data).unwrap();
            }
            paths.push(path);
        }
        paths
    }

    /// The first occurrences of (g, x) among the rows of `distinct_shards` that pass `keep`.
    /// Under unified numeric equality, `("b", 1)` matches earlier `("b", 1.0)` and `("a", 0)` /
    /// `("a", 0.0)` match earlier `("a", -0.0)`, preserving first-occurrence representatives.
    fn distinct_shard_answer() -> Vec<(Value, Value)> {
        let object = |name: &str, value: Value| {
            let mut map = linked_hash_map::LinkedHashMap::new();
            map.insert(name.to_string(), value);
            Value::Object(Box::new(map))
        };
        let string = |text: &str| Value::String(text.into());
        let float = |value: f64| Value::Float(OrderedFloat(value));
        vec![
            (string("a"), Value::Int(1)),
            (string("b"), float(1.0)),
            (string("a"), string("1")),
            (Value::Null, Value::Int(1)),
            (Value::Missing, Value::Int(1)),
            (string("c"), Value::Array(vec![Value::Int(1)])),
            (string("c"), object("k", Value::Int(1))),
            (string("z"), Value::Int(9)),
            (string("a"), float(-0.0)),
            (Value::Null, Value::Null),
            (Value::Null, Value::Missing),
            (Value::Missing, Value::Missing),
        ]
    }

    /// `SELECT DISTINCT g, x, record_worker(keep) AS w FROM shards WHERE keep`: the recorded
    /// projection is constant on the rows that pass, and it records the threads that evaluate it.
    fn recorded_distinct_input(
        paths: Vec<std::path::PathBuf>,
    ) -> (Node, Arc<FunctionRegistry>, Arc<std::sync::Mutex<Vec<String>>>) {
        use crate::functions::{Arity, FunctionDef, NullHandling};
        let threads = Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorded = threads.clone();
        let mut registry = crate::functions::register_all().unwrap();
        registry
            .register(FunctionDef {
                name: "record_worker".into(),
                arity: Arity::Exact(1),
                null_handling: NullHandling::Custom,
                func: Box::new(move |args| {
                    let name = std::thread::current().name().unwrap_or("unnamed").to_string();
                    recorded.lock().unwrap().push(name);
                    Ok(args[0].clone())
                }),
            })
            .unwrap();
        let path = |name: &str| PathExpr::new(vec![PathSegment::AttrName(name.into())]);
        let input = Node::Map(
            // The planner names a projected path after its last segment.
            vec![
                Named::Expression(Expression::Variable(path("g")), Some("g".into())),
                Named::Expression(Expression::Variable(path("x")), Some("x".into())),
                Named::Expression(
                    Expression::Function(
                        "record_worker".into(),
                        vec![Named::Expression(Expression::Variable(path("keep")), None)],
                    ),
                    Some("w".into()),
                ),
            ],
            Box::new(Node::Filter(
                Box::new(Node::DataSource(
                    DataSource::Files(paths, "jsonl".into(), "it".into()),
                    vec![],
                )),
                Box::new(Formula::ExpressionPredicate(Box::new(Expression::Variable(path(
                    "keep",
                ))))),
            )),
        );
        (input, Arc::new(registry), threads)
    }

    fn distinct_rows(stream: &mut dyn RecordStream) -> Vec<(Value, Value)> {
        let mut rows = Vec::new();
        while let Some(record) = stream.next().unwrap() {
            let row = record.into_variables();
            assert_eq!(row.get("w"), Some(&Value::Boolean(true)));
            let get = |name: &str| row.get(name).cloned().unwrap_or(Value::Missing);
            rows.push((get("g"), get("x")));
        }
        rows
    }

    #[test]
    fn parallel_distinct_groups_in_shared_workers_and_keeps_first_occurrences() {
        let directory = tempfile::tempdir().unwrap();
        let (input, registry, threads) = recorded_distinct_input(distinct_shards(directory.path(), false));
        let query = Node::Distinct(Box::new(input));
        for workers in [1, 2, 4, 8] {
            threads.lock().unwrap().clear();
            let mut stream = query.get(Variables::new(), registry.clone(), workers).unwrap();
            assert_eq!(
                distinct_rows(stream.as_mut()),
                distinct_shard_answer(),
                "{workers} threads"
            );
            let threads = threads.lock().unwrap();
            assert_eq!(threads.len(), 22, "every row that passes WHERE is projected once");
            assert_eq!(
                threads.iter().all(|name| name.starts_with("logq-scan-")),
                workers > 1,
                "{workers} threads: DISTINCT projects and groups in the scan workers: {threads:?}"
            );
        }
        // The consumer receives the merged groups as one batch, not filtered input batches.
        let ExecutionStream::Batches(mut batches) = query
            .get_output_with_memory_limit(Variables::new(), registry, 4, None)
            .unwrap()
        else {
            panic!("DISTINCT over projected JSON runs in batches");
        };
        let batch = batches.next_batch().unwrap().unwrap();
        assert!(matches!(batch.selection, crate::simd::selection::SelectionVector::All));
        assert_eq!(batch.len, distinct_shard_answer().len());
        assert_eq!(batch.names, ["g", "x", "w"]);
        assert!(batches.next_batch().unwrap().is_none());
    }

    #[test]
    fn distinct_below_a_limit_or_under_a_memory_budget_keeps_the_streaming_operator() {
        let directory = tempfile::tempdir().unwrap();
        let (input, registry, threads) = recorded_distinct_input(distinct_shards(directory.path(), true));
        let distinct = Node::Distinct(Box::new(input));
        let fields = JsonProjection::from_roots(vec!["g".into(), "x".into(), "keep".into()]);
        let unlimited = crate::execution::memory::MemoryTracker::default();
        let budget = crate::execution::memory::MemoryTracker::new(Some(64 * 1024 * 1024));
        // A LIMIT above DISTINCT pulls only the rows it needs, so the malformed last shard is
        // never read; the merged aggregate would read it first.
        for (limit, memory) in [(Some(3), &unlimited), (None, &budget)] {
            threads.lock().unwrap().clear();
            let stream = distinct
                .try_get_batch_limited(
                    &Variables::new(),
                    &registry,
                    &[],
                    limit,
                    BatchOptions {
                        threads: 4,
                        json_fields: Some(&fields),
                        scoped_projections: None,
                        memory,
                        fixed_scan: Default::default(),
                        join_build: Default::default(),
                    },
                )
                .unwrap()
                .unwrap();
            let stream: Box<dyn BatchStream> = match limit {
                Some(limit) => Box::new(BatchLimitOperator::new(stream, limit as u32)),
                None => stream,
            };
            let mut rows = BatchToRowAdapter::new(stream);
            let expected = distinct_shard_answer();
            match limit {
                Some(limit) => assert_eq!(distinct_rows(&mut rows), expected[..limit]),
                None => {
                    let mut actual = Vec::new();
                    let error = loop {
                        match rows.next() {
                            Ok(Some(record)) => {
                                let row = record.into_variables();
                                actual.push((
                                    row.get("g").cloned().unwrap_or(Value::Missing),
                                    row.get("x").cloned().unwrap_or(Value::Missing),
                                ));
                            }
                            Ok(None) => panic!("the malformed shard must fail the query"),
                            Err(error) => break error,
                        }
                    };
                    assert!(matches!(error, StreamError::Reader), "{error:?}");
                    assert_eq!(actual, expected, "streamed rows precede the error");
                }
            }
            let threads = threads.lock().unwrap();
            assert!(
                !threads.iter().any(|name| name.starts_with("logq-scan-")),
                "limit {limit:?}, budget {:?}: the streaming operator projects on the consumer: {threads:?}",
                memory.limit()
            );
        }
        // The query-level LIMIT stays demand-driven at every thread count.
        let query = Node::Limit(3, Box::new(distinct));
        for workers in [1, 4] {
            let mut stream = query.get(Variables::new(), registry.clone(), workers).unwrap();
            assert_eq!(distinct_rows(stream.as_mut()), distinct_shard_answer()[..3]);
        }
    }

    #[test]
    fn parallel_distinct_needs_every_column_of_a_supported_projection() {
        let directory = tempfile::tempdir().unwrap();
        let (input, registry, _) = recorded_distinct_input(distinct_shards(directory.path(), false));
        let Node::Map(named, source) = input else {
            unreachable!("projection over the shards")
        };
        let fields = JsonProjection::from_roots(vec!["g".into(), "x".into(), "keep".into()]);
        let memory = crate::execution::memory::MemoryTracker::default();
        let options = |threads| BatchOptions {
            threads,
            json_fields: Some(&fields),
            scoped_projections: None,
            memory: &memory,
            fixed_scan: Default::default(),
            join_build: Default::default(),
        };
        let eligible = Node::Map(named.clone(), source.clone());
        assert!(Node::try_build_parallel_distinct(&eligible, &Variables::new(), &registry, &[], options(4)).is_some());
        assert!(Node::try_build_parallel_distinct(&eligible, &Variables::new(), &registry, &[], options(1)).is_none());
        // `*` and subqueries are not worker-local projections; an empty projection has no key.
        for named in [
            vec![Named::Star],
            vec![
                named[0].clone(),
                Named::Expression(
                    Expression::Subquery(Box::new(Node::DataSource(
                        DataSource::Stdin("jsonl".into(), "it".into()),
                        vec![],
                    ))),
                    Some("q".into()),
                ),
            ],
            vec![],
        ] {
            let input = Node::Map(named, source.clone());
            assert!(Node::try_build_parallel_distinct(&input, &Variables::new(), &registry, &[], options(4)).is_none());
        }
    }

    #[test]
    fn parallel_top_n_routes_only_bounded_limits_on_parallel_threads() {
        let directory = tempfile::tempdir().unwrap();
        let (input, registry, _threads) = recorded_distinct_input(distinct_shards(directory.path(), false));
        let fields = JsonProjection::from_roots(vec!["g".into(), "x".into(), "keep".into()]);
        let memory = crate::execution::memory::MemoryTracker::default();
        let options = |threads| BatchOptions {
            threads,
            json_fields: Some(&fields),
            scoped_projections: None,
            memory: &memory,
            fixed_scan: Default::default(),
            join_build: Default::default(),
        };
        let path = |name: &str| PathExpr::new(vec![PathSegment::AttrName(name.into())]);
        let keys = vec![path("g"), path("x")];
        let orderings = vec![Ordering::Asc, Ordering::Desc];
        let top_n = |row_limit, options| {
            Node::try_build_parallel_top_n(
                &keys,
                &orderings,
                row_limit,
                &input,
                &Variables::new(),
                &registry,
                &[],
                options,
            )
        };
        assert!(top_n(Some(6), options(4)).is_some());
        assert!(top_n(Some(PARALLEL_TOP_N_MAX_LIMIT), options(4)).is_some());
        assert!(top_n(Some(6), options(1)).is_none(), "one thread keeps the plain plan");
        assert!(
            top_n(None, options(4)).is_none(),
            "ORDER BY without LIMIT reads everything"
        );
        assert!(top_n(Some(0), options(4)).is_none(), "LIMIT 0 returns before scanning");
        assert!(
            top_n(Some(PARALLEL_TOP_N_MAX_LIMIT + 1), options(4)).is_none(),
            "a huge LIMIT keeps the single consumer heap"
        );
        // A GROUP BY source routes too: the merged output batches are pruned instead.
        let group = Node::GroupBy(
            vec![path("g")],
            vec![NamedAggregate::new(
                Aggregate::Count(CountAggregate::new(), Named::Star),
                Some("n".into()),
            )],
            Box::new(input.clone()),
        );
        let group_keys = vec![path("n")];
        let group_orderings = vec![Ordering::Desc];
        let group_top_n = |row_limit, options| {
            Node::try_build_parallel_top_n(
                &group_keys,
                &group_orderings,
                row_limit,
                &group,
                &Variables::new(),
                &registry,
                &[],
                options,
            )
        };
        assert!(group_top_n(Some(3), options(4)).is_some());
        assert!(group_top_n(Some(3), options(1)).is_none());
        assert!(group_top_n(None, options(4)).is_none());
    }

    #[test]
    fn parallel_top_n_runs_task_heaps_in_the_scan_workers_and_keeps_the_sequential_order() {
        let directory = tempfile::tempdir().unwrap();
        let (input, registry, threads) = recorded_distinct_input(distinct_shards(directory.path(), false));
        let path = |name: &str| PathExpr::new(vec![PathSegment::AttrName(name.into())]);
        let query = Node::Limit(
            6,
            Box::new(Node::OrderBy(
                vec![path("g"), path("x")],
                vec![Ordering::Asc, Ordering::Desc],
                Box::new(input),
            )),
        );
        let mut sequential = query.get(Variables::new(), registry.clone(), 1).unwrap();
        let expected = distinct_rows(sequential.as_mut());
        assert_eq!(expected.len(), 6);
        threads.lock().unwrap().clear();
        for workers in [2, 4, 8] {
            let mut stream = query.get(Variables::new(), registry.clone(), workers).unwrap();
            assert_eq!(distinct_rows(stream.as_mut()), expected, "{workers} workers");
        }
        let threads = threads.lock().unwrap();
        assert!(
            threads.iter().any(|name| name.starts_with("logq-scan-")),
            "the projection under the per-task heaps runs in the scan workers: {threads:?}"
        );
    }

    fn test_registry() -> Arc<FunctionRegistry> {
        Arc::new(crate::functions::register_all().unwrap())
    }

    fn numeric_value() -> impl Strategy<Value = Value> {
        prop_oneof![
            (-1_000_000i64..=1_000_000).prop_map(Value::Int),
            (-1_000_000.0f64..=1_000_000.0f64).prop_map(|value| Value::Float(OrderedFloat(value))),
        ]
    }

    fn truth_value() -> impl Strategy<Value = Option<bool>> {
        prop_oneof![Just(None), any::<bool>().prop_map(Some)]
    }

    fn truth_formula(value: Option<bool>) -> Formula {
        match value {
            Some(value) => Formula::Constant(value),
            None => Formula::ExpressionPredicate(Box::new(Expression::Constant(Value::Null))),
        }
    }

    proptest! {
        #[test]
        fn prop_numeric_comparison_is_antisymmetric(left in numeric_value(), right in numeric_value()) {
            let left_lt_right = Relation::LessThan.compare_ref(&left, &right).unwrap();
            let right_gt_left = Relation::MoreThan.compare_ref(&right, &left).unwrap();
            prop_assert_eq!(left_lt_right, right_gt_left);
        }

        #[test]
        fn prop_numeric_comparison_is_transitive(
            first in numeric_value(),
            second in numeric_value(),
            third in numeric_value(),
        ) {
            let first_lt_second = Relation::LessThan.compare_ref(&first, &second).unwrap() == Some(true);
            let second_lt_third = Relation::LessThan.compare_ref(&second, &third).unwrap() == Some(true);
            if first_lt_second && second_lt_third {
                prop_assert_eq!(Relation::LessThan.compare_ref(&first, &third).unwrap(), Some(true));
            }
        }

        #[test]
        fn prop_three_valued_not_preserves_unknown(value in truth_value()) {
            let registry = test_registry();
            let formula = Formula::Not(Box::new(truth_formula(value)));
            prop_assert_eq!(formula.evaluate(&Variables::default(), &registry).unwrap(), value.map(|v| !v));
        }

        #[test]
        fn prop_three_valued_de_morgan(left in truth_value(), right in truth_value()) {
            let registry = test_registry();
            let variables = Variables::default();
            let not_and = Formula::Not(Box::new(Formula::And(
                Box::new(truth_formula(left)),
                Box::new(truth_formula(right)),
            )));
            let or_not = Formula::Or(
                Box::new(Formula::Not(Box::new(truth_formula(left)))),
                Box::new(Formula::Not(Box::new(truth_formula(right)))),
            );
            prop_assert_eq!(
                not_and.evaluate(&variables, &registry).unwrap(),
                or_not.evaluate(&variables, &registry).unwrap(),
            );
        }

        #[test]
        fn prop_arithmetic_propagates_nullish_values(
            operator in prop::sample::select(vec!["Plus", "Minus", "Times", "Divide"]),
            nullish in prop_oneof![Just(Value::Null), Just(Value::Missing)],
            numeric in numeric_value(),
        ) {
            let registry = test_registry();
            prop_assert_eq!(
                registry.call(operator, &[nullish.clone(), numeric.clone()]),
                Ok(nullish.clone()),
            );
            prop_assert_eq!(registry.call(operator, &[numeric, nullish.clone()]), Ok(nullish));
        }
    }

    #[test]
    fn test_avg_aggregate_with_one_element() {
        let mut iter = Aggregate::Avg(AvgAggregate::new(), Named::Star);
        let tuple = Some(vec![Value::String("key".to_string().into())]);
        let value = Value::Float(OrderedFloat::from(5.0));

        let _ = iter.add_record(&tuple, &value);
        let aggregate = iter.get_aggregated(&tuple);
        assert_eq!(Ok(value), aggregate);
    }

    #[test]
    fn test_avg_aggregate_with_many_elements() {
        let mut iter = Aggregate::Avg(AvgAggregate::new(), Named::Star);
        let tuple = Some(vec![Value::String("key".to_string().into())]);

        for i in 1..=10 {
            let value = Value::Float(OrderedFloat::from(i as f64));
            let _ = iter.add_record(&tuple, &value);
        }

        let aggregate = iter.get_aggregated(&tuple);
        assert_eq!(Ok(Value::Float(OrderedFloat::from(5.5))), aggregate);
    }

    #[test]
    fn test_count_aggregate() {
        let mut iter = Aggregate::Count(CountAggregate::new(), Named::Star);
        let tuple = Some(vec![Value::String("key".to_string().into())]);
        for i in 0..13 {
            let value = Value::Int(i);
            let _ = iter.add_record(&tuple, &value);
        }

        let aggregate = iter.get_aggregated(&tuple);
        assert_eq!(Ok(Value::Int(13)), aggregate);
    }

    #[test]
    fn test_first_aggregate() {
        let mut iter = Aggregate::First(FirstAggregate::new(), Named::Star);
        let tuple = Some(vec![Value::String("key".to_string().into())]);
        for i in 0..13 {
            let value = Value::Int(i);
            let _ = iter.add_record(&tuple, &value);
        }

        let aggregate = iter.get_aggregated(&tuple);
        assert_eq!(Ok(Value::Int(0)), aggregate);
    }

    #[test]
    fn test_last_aggregate() {
        let mut iter = Aggregate::Last(LastAggregate::new(), Named::Star);
        let tuple = Some(vec![Value::String("key".to_string().into())]);
        for i in 0..13 {
            let value = Value::Int(i);
            let _ = iter.add_record(&tuple, &value);
        }

        let aggregate = iter.get_aggregated(&tuple);
        assert_eq!(Ok(Value::Int(12)), aggregate);
    }

    #[test]
    fn test_sum_aggregate_with_many_elements() {
        let mut iter = Aggregate::Sum(SumAggregate::new(), Named::Star);
        let tuple = Some(vec![Value::String("key".to_string().into())]);

        for i in 1..=10 {
            let value = Value::Float(OrderedFloat::from(i as f64));
            let _ = iter.add_record(&tuple, &value);
        }

        let aggregate = iter.get_aggregated(&tuple);
        assert_eq!(Ok(Value::Float(OrderedFloat::from(55.0))), aggregate);
    }

    #[test]
    fn test_max_aggregate() {
        let mut iter = Aggregate::Max(MaxAggregate::new(), Named::Star);
        let tuple = Some(vec![Value::String("key".to_string().into())]);
        for i in 0..13 {
            let value = Value::Int(i);
            let _ = iter.add_record(&tuple, &value);
        }

        let aggregate = iter.get_aggregated(&tuple);
        assert_eq!(Ok(Value::Int(12)), aggregate);
    }

    #[test]
    fn test_min_aggregate() {
        let mut iter = Aggregate::Min(MinAggregate::new(), Named::Star);
        let tuple = Some(vec![Value::String("key".to_string().into())]);
        for i in 0..13 {
            let value = Value::Int(i);
            let _ = iter.add_record(&tuple, &value);
        }

        let aggregate = iter.get_aggregated(&tuple);
        assert_eq!(Ok(Value::Int(0)), aggregate);
    }

    #[test]
    fn test_evaluate_host_functions() {
        let registry = test_registry();
        let v = Value::Host(Box::new(common::types::parse_host("192.168.131.39:2817").unwrap()));
        let name = registry.call("host_name", std::slice::from_ref(&v)).unwrap();
        assert_eq!(name, Value::String("192.168.131.39".to_string().into()));
        let port = registry.call("host_port", &[v]).unwrap();
        assert_eq!(port, Value::Int(2817));
    }

    #[test]
    fn test_evaluate_url_functions() {
        let registry = test_registry();
        let v = Value::HttpRequest(Box::new(
            common::types::parse_http_request(
                "GET http://example.com:8000/users/123?mode=json&after=&iteration=1 HTTP/1.1",
            )
            .unwrap(),
        ));
        let name = registry.call("url_host", std::slice::from_ref(&v)).unwrap();
        assert_eq!(name, Value::String("example.com".to_string().into()));
        let port = registry.call("url_port", std::slice::from_ref(&v)).unwrap();
        assert_eq!(port, Value::Int(8000));
        let path = registry.call("url_path", std::slice::from_ref(&v)).unwrap();
        assert_eq!(path, Value::String("/users/123".to_string().into()));
        let fragment = registry.call("url_fragment", std::slice::from_ref(&v)).unwrap();
        assert_eq!(fragment, Value::Null);
        let query = registry.call("url_query", std::slice::from_ref(&v)).unwrap();
        assert_eq!(query, Value::String("mode=json&after=&iteration=1".to_string().into()));
        let path_segments = registry.call("url_path_segments", &[v.clone(), Value::Int(1)]).unwrap();
        assert_eq!(path_segments, Value::String("123".to_string().into()));
        let mapped_path = registry
            .call(
                "url_path_bucket",
                &[v.clone(), Value::Int(1), Value::String("_".to_string().into())],
            )
            .unwrap();
        assert_eq!(mapped_path, Value::String("/users/_".to_string().into()));
    }

    #[test]
    fn test_evaluate() {
        let registry = test_registry();
        let v = registry.call("Plus", &[Value::Int(1), Value::Int(2)]).unwrap();
        assert_eq!(v, Value::Int(3));

        let v = registry.call("Minus", &[Value::Int(2), Value::Int(2)]).unwrap();
        assert_eq!(v, Value::Int(0));

        let v = registry.call("Times", &[Value::Int(2), Value::Int(2)]).unwrap();
        assert_eq!(v, Value::Int(4));

        let v = registry.call("Divide", &[Value::Int(2), Value::Int(2)]).unwrap();
        assert_eq!(v, Value::Int(1));

        let dt = Value::DateTime(chrono::DateTime::parse_from_rfc3339("2015-11-07T18:45:37.691548Z").unwrap());
        let expected_dt = Value::DateTime(chrono::DateTime::parse_from_rfc3339("2015-11-07T18:45:35.000000Z").unwrap());
        let bucket_dt = registry
            .call(
                "time_bucket",
                &[Value::String("5 seconds".to_string().into()), dt.clone()],
            )
            .unwrap();
        assert_eq!(expected_dt, bucket_dt);

        let expected_dt = Value::DateTime(chrono::DateTime::parse_from_rfc3339("2015-11-07T18:45:00.000000Z").unwrap());
        let bucket_dt = registry
            .call(
                "time_bucket",
                &[Value::String("5 minutes".to_string().into()), dt.clone()],
            )
            .unwrap();
        assert_eq!(expected_dt, bucket_dt);

        let expected_dt = Value::DateTime(chrono::DateTime::parse_from_rfc3339("2015-11-07T18:00:00.000000Z").unwrap());
        let bucket_dt = registry
            .call("time_bucket", &[Value::String("1 hour".to_string().into()), dt.clone()])
            .unwrap();
        assert_eq!(expected_dt, bucket_dt);

        let hour = registry
            .call("date_part", &[Value::String("second".to_string().into()), dt.clone()])
            .unwrap();
        assert_eq!(Value::Float(OrderedFloat::from(37.0)), hour);
    }

    #[test]
    fn test_arithmetic_null_propagation() {
        let registry = test_registry();
        assert_eq!(registry.call("Plus", &[Value::Null, Value::Int(1)]), Ok(Value::Null));
        assert_eq!(registry.call("Plus", &[Value::Int(1), Value::Null]), Ok(Value::Null));
        assert_eq!(
            registry.call("Plus", &[Value::Missing, Value::Int(1)]),
            Ok(Value::Missing)
        );
        assert_eq!(registry.call("Minus", &[Value::Null, Value::Int(1)]), Ok(Value::Null));
        assert_eq!(registry.call("Times", &[Value::Null, Value::Int(1)]), Ok(Value::Null));
        assert_eq!(registry.call("Divide", &[Value::Null, Value::Int(1)]), Ok(Value::Null));
    }

    #[test]
    fn test_float_arithmetic() {
        let registry = test_registry();
        assert_eq!(
            registry.call(
                "Plus",
                &[
                    Value::Float(OrderedFloat::from(1.5f64)),
                    Value::Float(OrderedFloat::from(2.5f64))
                ]
            ),
            Ok(Value::Float(OrderedFloat::from(4.0f64)))
        );
        // Mixed Int/Float promotion
        assert_eq!(
            registry.call("Plus", &[Value::Int(1), Value::Float(OrderedFloat::from(2.5f64))]),
            Ok(Value::Float(OrderedFloat::from(3.5f64)))
        );
        assert_eq!(
            registry.call("Plus", &[Value::Float(OrderedFloat::from(2.5f64)), Value::Int(1)]),
            Ok(Value::Float(OrderedFloat::from(3.5f64)))
        );
    }

    #[test]
    fn test_comparison_int_float_coercion() {
        let vars = Variables::default();
        let registry = test_registry();
        let rel = Relation::MoreThan;
        let left = Expression::Constant(Value::Float(OrderedFloat::from(2.5f64)));
        let right = Expression::Constant(Value::Int(1));
        assert_eq!(rel.apply(&vars, &left, &right, &registry), Ok(Some(true)));

        let rel = Relation::LessThan;
        let left = Expression::Constant(Value::Int(1));
        let right = Expression::Constant(Value::Float(OrderedFloat::from(2.5f64)));
        assert_eq!(rel.apply(&vars, &left, &right, &registry), Ok(Some(true)));
    }

    #[test]
    fn test_comparison_null_returns_none() {
        let vars = Variables::default();
        let registry = test_registry();
        let rel = Relation::Equal;
        let left = Expression::Constant(Value::Null);
        let right = Expression::Constant(Value::Int(1));
        assert_eq!(rel.apply(&vars, &left, &right, &registry), Ok(None));

        let left = Expression::Constant(Value::Null);
        let right = Expression::Constant(Value::Null);
        assert_eq!(rel.apply(&vars, &left, &right, &registry), Ok(None));
    }

    #[test]
    fn test_three_valued_and() {
        let vars = Variables::default();
        let registry = test_registry();
        // TRUE AND TRUE = TRUE
        let f = Formula::And(Box::new(Formula::Constant(true)), Box::new(Formula::Constant(true)));
        assert_eq!(f.evaluate(&vars, &registry), Ok(Some(true)));
        // FALSE AND TRUE = FALSE
        let f = Formula::And(Box::new(Formula::Constant(false)), Box::new(Formula::Constant(true)));
        assert_eq!(f.evaluate(&vars, &registry), Ok(Some(false)));
        // TRUE AND FALSE = FALSE
        let f = Formula::And(Box::new(Formula::Constant(true)), Box::new(Formula::Constant(false)));
        assert_eq!(f.evaluate(&vars, &registry), Ok(Some(false)));
        // FALSE AND FALSE = FALSE
        let f = Formula::And(Box::new(Formula::Constant(false)), Box::new(Formula::Constant(false)));
        assert_eq!(f.evaluate(&vars, &registry), Ok(Some(false)));
    }

    #[test]
    fn test_three_valued_or() {
        let vars = Variables::default();
        let registry = test_registry();
        // TRUE OR FALSE = TRUE
        let f = Formula::Or(Box::new(Formula::Constant(true)), Box::new(Formula::Constant(false)));
        assert_eq!(f.evaluate(&vars, &registry), Ok(Some(true)));
        // FALSE OR FALSE = FALSE
        let f = Formula::Or(Box::new(Formula::Constant(false)), Box::new(Formula::Constant(false)));
        assert_eq!(f.evaluate(&vars, &registry), Ok(Some(false)));
        // FALSE OR TRUE = TRUE
        let f = Formula::Or(Box::new(Formula::Constant(false)), Box::new(Formula::Constant(true)));
        assert_eq!(f.evaluate(&vars, &registry), Ok(Some(true)));
        // TRUE OR TRUE = TRUE
        let f = Formula::Or(Box::new(Formula::Constant(true)), Box::new(Formula::Constant(true)));
        assert_eq!(f.evaluate(&vars, &registry), Ok(Some(true)));
    }

    #[test]
    fn test_three_valued_not() {
        let vars = Variables::default();
        let registry = test_registry();
        let f = Formula::Not(Box::new(Formula::Constant(true)));
        assert_eq!(f.evaluate(&vars, &registry), Ok(Some(false)));
        let f = Formula::Not(Box::new(Formula::Constant(false)));
        assert_eq!(f.evaluate(&vars, &registry), Ok(Some(true)));
    }

    #[test]
    fn test_three_valued_and_with_null() {
        let vars = Variables::default();
        let registry = test_registry();
        // NULL comparison produces None; TRUE AND None = None
        let null_pred = Formula::Predicate(
            Relation::Equal,
            Box::new(Expression::Constant(Value::Null)),
            Box::new(Expression::Constant(Value::Int(1))),
        );
        let f = Formula::And(Box::new(Formula::Constant(true)), Box::new(null_pred.clone()));
        assert_eq!(f.evaluate(&vars, &registry), Ok(None));
        // FALSE AND None = FALSE (false dominates)
        let f = Formula::And(Box::new(Formula::Constant(false)), Box::new(null_pred));
        assert_eq!(f.evaluate(&vars, &registry), Ok(Some(false)));
    }

    #[test]
    fn test_three_valued_or_with_null() {
        let vars = Variables::default();
        let registry = test_registry();
        let null_pred = Formula::Predicate(
            Relation::Equal,
            Box::new(Expression::Constant(Value::Null)),
            Box::new(Expression::Constant(Value::Int(1))),
        );
        // TRUE OR None = TRUE (true dominates)
        let f = Formula::Or(Box::new(Formula::Constant(true)), Box::new(null_pred.clone()));
        assert_eq!(f.evaluate(&vars, &registry), Ok(Some(true)));
        // FALSE OR None = None
        let f = Formula::Or(Box::new(Formula::Constant(false)), Box::new(null_pred));
        assert_eq!(f.evaluate(&vars, &registry), Ok(None));
    }

    #[test]
    fn test_three_valued_not_with_null() {
        let vars = Variables::default();
        let registry = test_registry();
        let null_pred = Formula::Predicate(
            Relation::Equal,
            Box::new(Expression::Constant(Value::Null)),
            Box::new(Expression::Constant(Value::Int(1))),
        );
        // NOT None = None
        let f = Formula::Not(Box::new(null_pred));
        assert_eq!(f.evaluate(&vars, &registry), Ok(None));
    }

    #[test]
    fn test_is_null() {
        let vars = Variables::default();
        let registry = test_registry();
        // IS NULL on Null => true
        let f = Formula::IsNull(Box::new(Expression::Constant(Value::Null)));
        assert_eq!(f.evaluate(&vars, &registry), Ok(Some(true)));
        // IS NULL on non-null => false
        let f = Formula::IsNull(Box::new(Expression::Constant(Value::Int(1))));
        assert_eq!(f.evaluate(&vars, &registry), Ok(Some(false)));
        // IS NULL on Missing => false
        let f = Formula::IsNull(Box::new(Expression::Constant(Value::Missing)));
        assert_eq!(f.evaluate(&vars, &registry), Ok(Some(false)));
    }

    #[test]
    fn test_is_not_null() {
        let vars = Variables::default();
        let registry = test_registry();
        // IS NOT NULL on Null => false
        let f = Formula::IsNotNull(Box::new(Expression::Constant(Value::Null)));
        assert_eq!(f.evaluate(&vars, &registry), Ok(Some(false)));
        // IS NOT NULL on non-null => true
        let f = Formula::IsNotNull(Box::new(Expression::Constant(Value::Int(1))));
        assert_eq!(f.evaluate(&vars, &registry), Ok(Some(true)));
        // IS NOT NULL on Missing => true
        let f = Formula::IsNotNull(Box::new(Expression::Constant(Value::Missing)));
        assert_eq!(f.evaluate(&vars, &registry), Ok(Some(true)));
    }

    #[test]
    fn test_is_missing() {
        let vars = Variables::default();
        let registry = test_registry();
        // IS MISSING on Missing => true
        let f = Formula::IsMissing(Box::new(Expression::Constant(Value::Missing)));
        assert_eq!(f.evaluate(&vars, &registry), Ok(Some(true)));
        // IS MISSING on non-missing => false
        let f = Formula::IsMissing(Box::new(Expression::Constant(Value::Int(1))));
        assert_eq!(f.evaluate(&vars, &registry), Ok(Some(false)));
        // IS MISSING on Null => false
        let f = Formula::IsMissing(Box::new(Expression::Constant(Value::Null)));
        assert_eq!(f.evaluate(&vars, &registry), Ok(Some(false)));
    }

    #[test]
    fn test_is_not_missing() {
        let vars = Variables::default();
        let registry = test_registry();
        // IS NOT MISSING on Missing => false
        let f = Formula::IsNotMissing(Box::new(Expression::Constant(Value::Missing)));
        assert_eq!(f.evaluate(&vars, &registry), Ok(Some(false)));
        // IS NOT MISSING on non-missing => true
        let f = Formula::IsNotMissing(Box::new(Expression::Constant(Value::Int(1))));
        assert_eq!(f.evaluate(&vars, &registry), Ok(Some(true)));
        // IS NOT MISSING on Null => true
        let f = Formula::IsNotMissing(Box::new(Expression::Constant(Value::Null)));
        assert_eq!(f.evaluate(&vars, &registry), Ok(Some(true)));
    }

    #[test]
    fn test_string_concat_evaluation() {
        let registry = test_registry();
        assert_eq!(
            registry.call(
                "Concat",
                &[
                    Value::String("foo".to_string().into()),
                    Value::String("bar".to_string().into())
                ]
            ),
            Ok(Value::String("foobar".to_string().into()))
        );
    }

    #[test]
    fn test_string_concat_null_propagation() {
        let registry = test_registry();
        assert_eq!(
            registry.call("Concat", &[Value::Null, Value::String("bar".to_string().into())]),
            Ok(Value::Null)
        );
        assert_eq!(
            registry.call("Concat", &[Value::String("foo".to_string().into()), Value::Null]),
            Ok(Value::Null)
        );
    }

    #[test]
    fn test_string_concat_missing_propagation() {
        let registry = test_registry();
        assert_eq!(
            registry.call("Concat", &[Value::Missing, Value::String("bar".to_string().into())]),
            Ok(Value::Missing)
        );
        assert_eq!(
            registry.call("Concat", &[Value::String("foo".to_string().into()), Value::Missing]),
            Ok(Value::Missing)
        );
    }

    #[test]
    fn test_like_pattern_to_regex() {
        assert_eq!(like_pattern_to_regex("%"), "(?s)^.*$");
        assert_eq!(like_pattern_to_regex("_"), "(?s)^.$");
        assert_eq!(like_pattern_to_regex("%foo%"), "(?s)^.*foo.*$");
        assert_eq!(like_pattern_to_regex("foo_bar"), "(?s)^foo.bar$");
        assert_eq!(like_pattern_to_regex("hello"), "(?s)^hello$");
        // Regex special chars should be escaped
        assert_eq!(like_pattern_to_regex("a.b"), "(?s)^a\\.b$");
        assert_eq!(like_pattern_to_regex("a+b"), "(?s)^a\\+b$");
    }

    #[test]
    fn test_like_evaluation() {
        let vars = Variables::default();
        let registry = test_registry();
        // Basic match: 'foobar' LIKE '%foo%' => true
        let f = Formula::Like(
            Box::new(Expression::Constant(Value::String("foobar".to_string().into()))),
            Box::new(Expression::Constant(Value::String("%foo%".to_string().into()))),
        );
        assert_eq!(f.evaluate(&vars, &registry), Ok(Some(true)));

        // No match: 'hello' LIKE '%foo%' => false
        let f = Formula::Like(
            Box::new(Expression::Constant(Value::String("hello".to_string().into()))),
            Box::new(Expression::Constant(Value::String("%foo%".to_string().into()))),
        );
        assert_eq!(f.evaluate(&vars, &registry), Ok(Some(false)));

        // Underscore wildcard: 'abc' LIKE 'a_c' => true
        let f = Formula::Like(
            Box::new(Expression::Constant(Value::String("abc".to_string().into()))),
            Box::new(Expression::Constant(Value::String("a_c".to_string().into()))),
        );
        assert_eq!(f.evaluate(&vars, &registry), Ok(Some(true)));

        // Underscore wildcard: 'ac' LIKE 'a_c' => false (underscore matches exactly one char)
        let f = Formula::Like(
            Box::new(Expression::Constant(Value::String("ac".to_string().into()))),
            Box::new(Expression::Constant(Value::String("a_c".to_string().into()))),
        );
        assert_eq!(f.evaluate(&vars, &registry), Ok(Some(false)));

        // Exact match: 'hello' LIKE 'hello' => true
        let f = Formula::Like(
            Box::new(Expression::Constant(Value::String("hello".to_string().into()))),
            Box::new(Expression::Constant(Value::String("hello".to_string().into()))),
        );
        assert_eq!(f.evaluate(&vars, &registry), Ok(Some(true)));
    }

    #[test]
    fn test_not_like_evaluation() {
        let vars = Variables::default();
        let registry = test_registry();
        // 'hello' NOT LIKE '%foo%' => true
        let f = Formula::NotLike(
            Box::new(Expression::Constant(Value::String("hello".to_string().into()))),
            Box::new(Expression::Constant(Value::String("%foo%".to_string().into()))),
        );
        assert_eq!(f.evaluate(&vars, &registry), Ok(Some(true)));

        // 'foobar' NOT LIKE '%foo%' => false
        let f = Formula::NotLike(
            Box::new(Expression::Constant(Value::String("foobar".to_string().into()))),
            Box::new(Expression::Constant(Value::String("%foo%".to_string().into()))),
        );
        assert_eq!(f.evaluate(&vars, &registry), Ok(Some(false)));
    }

    #[test]
    fn test_like_null_propagation() {
        let vars = Variables::default();
        let registry = test_registry();
        // NULL LIKE '%foo%' => None
        let f = Formula::Like(
            Box::new(Expression::Constant(Value::Null)),
            Box::new(Expression::Constant(Value::String("%foo%".to_string().into()))),
        );
        assert_eq!(f.evaluate(&vars, &registry), Ok(None));

        // 'hello' LIKE NULL => None
        let f = Formula::Like(
            Box::new(Expression::Constant(Value::String("hello".to_string().into()))),
            Box::new(Expression::Constant(Value::Null)),
        );
        assert_eq!(f.evaluate(&vars, &registry), Ok(None));

        // MISSING LIKE '%foo%' => None
        let f = Formula::Like(
            Box::new(Expression::Constant(Value::Missing)),
            Box::new(Expression::Constant(Value::String("%foo%".to_string().into()))),
        );
        assert_eq!(f.evaluate(&vars, &registry), Ok(None));
    }

    #[test]
    fn test_in_evaluation() {
        let vars = Variables::default();
        let registry = test_registry();
        // 2 IN (1, 2, 3) => true
        let f = Formula::In(
            Box::new(Expression::Constant(Value::Int(2))),
            vec![
                Expression::Constant(Value::Int(1)),
                Expression::Constant(Value::Int(2)),
                Expression::Constant(Value::Int(3)),
            ],
        );
        assert_eq!(f.evaluate(&vars, &registry), Ok(Some(true)));

        // 4 IN (1, 2, 3) => false
        let f = Formula::In(
            Box::new(Expression::Constant(Value::Int(4))),
            vec![
                Expression::Constant(Value::Int(1)),
                Expression::Constant(Value::Int(2)),
                Expression::Constant(Value::Int(3)),
            ],
        );
        assert_eq!(f.evaluate(&vars, &registry), Ok(Some(false)));

        // String IN check: "b" IN ("a", "b", "c") => true
        let f = Formula::In(
            Box::new(Expression::Constant(Value::String("b".to_string().into()))),
            vec![
                Expression::Constant(Value::String("a".to_string().into())),
                Expression::Constant(Value::String("b".to_string().into())),
                Expression::Constant(Value::String("c".to_string().into())),
            ],
        );
        assert_eq!(f.evaluate(&vars, &registry), Ok(Some(true)));
    }

    #[test]
    fn test_not_in_evaluation() {
        let vars = Variables::default();
        let registry = test_registry();
        // 4 NOT IN (1, 2, 3) => true
        let f = Formula::NotIn(
            Box::new(Expression::Constant(Value::Int(4))),
            vec![
                Expression::Constant(Value::Int(1)),
                Expression::Constant(Value::Int(2)),
                Expression::Constant(Value::Int(3)),
            ],
        );
        assert_eq!(f.evaluate(&vars, &registry), Ok(Some(true)));

        // 2 NOT IN (1, 2, 3) => false
        let f = Formula::NotIn(
            Box::new(Expression::Constant(Value::Int(2))),
            vec![
                Expression::Constant(Value::Int(1)),
                Expression::Constant(Value::Int(2)),
                Expression::Constant(Value::Int(3)),
            ],
        );
        assert_eq!(f.evaluate(&vars, &registry), Ok(Some(false)));
    }

    #[test]
    fn test_in_null_propagation() {
        let vars = Variables::default();
        let registry = test_registry();
        // NULL IN (1, 2, 3) => None (unknown)
        let f = Formula::In(
            Box::new(Expression::Constant(Value::Null)),
            vec![
                Expression::Constant(Value::Int(1)),
                Expression::Constant(Value::Int(2)),
                Expression::Constant(Value::Int(3)),
            ],
        );
        assert_eq!(f.evaluate(&vars, &registry), Ok(None));

        // 2 IN (1, NULL, 3) where x=2 => None (unknown, because NULL could be 2)
        let f = Formula::In(
            Box::new(Expression::Constant(Value::Int(2))),
            vec![
                Expression::Constant(Value::Int(1)),
                Expression::Constant(Value::Null),
                Expression::Constant(Value::Int(3)),
            ],
        );
        assert_eq!(f.evaluate(&vars, &registry), Ok(None));

        // 1 IN (1, NULL, 3) => true (found match before considering NULL)
        let f = Formula::In(
            Box::new(Expression::Constant(Value::Int(1))),
            vec![
                Expression::Constant(Value::Int(1)),
                Expression::Constant(Value::Null),
                Expression::Constant(Value::Int(3)),
            ],
        );
        assert_eq!(f.evaluate(&vars, &registry), Ok(Some(true)));

        // MISSING IN (1, 2, 3) => None (unknown)
        let f = Formula::In(
            Box::new(Expression::Constant(Value::Missing)),
            vec![
                Expression::Constant(Value::Int(1)),
                Expression::Constant(Value::Int(2)),
                Expression::Constant(Value::Int(3)),
            ],
        );
        assert_eq!(f.evaluate(&vars, &registry), Ok(None));
    }

    #[test]
    fn test_not_in_null_propagation() {
        let vars = Variables::default();
        let registry = test_registry();
        // NULL NOT IN (1, 2, 3) => None
        let f = Formula::NotIn(
            Box::new(Expression::Constant(Value::Null)),
            vec![
                Expression::Constant(Value::Int(1)),
                Expression::Constant(Value::Int(2)),
                Expression::Constant(Value::Int(3)),
            ],
        );
        assert_eq!(f.evaluate(&vars, &registry), Ok(None));

        // 2 NOT IN (1, NULL, 3) => None (because IN returns None)
        let f = Formula::NotIn(
            Box::new(Expression::Constant(Value::Int(2))),
            vec![
                Expression::Constant(Value::Int(1)),
                Expression::Constant(Value::Null),
                Expression::Constant(Value::Int(3)),
            ],
        );
        assert_eq!(f.evaluate(&vars, &registry), Ok(None));
    }

    #[test]
    fn test_upper() {
        let registry = test_registry();
        assert_eq!(
            registry.call("upper", &[Value::String("hello".to_string().into())]),
            Ok(Value::String("HELLO".to_string().into()))
        );
        // Case-insensitive function name
        assert_eq!(
            registry.call("UPPER", &[Value::String("hello".to_string().into())]),
            Ok(Value::String("HELLO".to_string().into()))
        );
    }

    #[test]
    fn test_lower() {
        let registry = test_registry();
        assert_eq!(
            registry.call("lower", &[Value::String("HELLO".to_string().into())]),
            Ok(Value::String("hello".to_string().into()))
        );
        // Case-insensitive function name
        assert_eq!(
            registry.call("LOWER", &[Value::String("HELLO".to_string().into())]),
            Ok(Value::String("hello".to_string().into()))
        );
    }

    #[test]
    fn test_char_length() {
        let registry = test_registry();
        assert_eq!(
            registry.call("char_length", &[Value::String("hello".to_string().into())]),
            Ok(Value::Int(5))
        );
        assert_eq!(
            registry.call("character_length", &[Value::String("hello".to_string().into())]),
            Ok(Value::Int(5))
        );
        assert_eq!(
            registry.call("CHAR_LENGTH", &[Value::String("hello".to_string().into())]),
            Ok(Value::Int(5))
        );
    }

    #[test]
    fn test_substring() {
        let registry = test_registry();
        assert_eq!(
            registry.call("substring", &[Value::String("hello".to_string().into()), Value::Int(2)]),
            Ok(Value::String("ello".to_string().into()))
        );
        assert_eq!(
            registry.call(
                "substring",
                &[Value::String("hello".to_string().into()), Value::Int(2), Value::Int(3)]
            ),
            Ok(Value::String("ell".to_string().into()))
        );
        // Case-insensitive
        assert_eq!(
            registry.call("SUBSTRING", &[Value::String("hello".to_string().into()), Value::Int(1)]),
            Ok(Value::String("hello".to_string().into()))
        );
    }

    #[test]
    fn test_trim() {
        let registry = test_registry();
        assert_eq!(
            registry.call("trim", &[Value::String("  hello  ".to_string().into())]),
            Ok(Value::String("hello".to_string().into()))
        );
        assert_eq!(
            registry.call("TRIM", &[Value::String("  hello  ".to_string().into())]),
            Ok(Value::String("hello".to_string().into()))
        );
    }

    #[test]
    fn test_string_functions_null_propagation() {
        let registry = test_registry();
        assert_eq!(registry.call("upper", &[Value::Null]), Ok(Value::Null));
        assert_eq!(registry.call("lower", &[Value::Missing]), Ok(Value::Missing));
        assert_eq!(registry.call("char_length", &[Value::Null]), Ok(Value::Null));
        assert_eq!(
            registry.call("substring", &[Value::Null, Value::Int(1)]),
            Ok(Value::Null)
        );
        assert_eq!(
            registry.call("substring", &[Value::Missing, Value::Int(1)]),
            Ok(Value::Missing)
        );
        assert_eq!(registry.call("trim", &[Value::Null]), Ok(Value::Null));
        assert_eq!(registry.call("trim", &[Value::Missing]), Ok(Value::Missing));
    }

    #[test]
    fn test_date_part_all_units() {
        let registry = test_registry();
        let dt = Value::DateTime(chrono::DateTime::parse_from_rfc3339("2015-11-07T18:45:37.691548Z").unwrap());
        assert_eq!(
            registry.call("date_part", &[Value::String("second".to_string().into()), dt.clone()]),
            Ok(Value::Float(OrderedFloat::from(37.0)))
        );
        assert_eq!(
            registry.call("date_part", &[Value::String("minute".to_string().into()), dt.clone()]),
            Ok(Value::Float(OrderedFloat::from(45.0)))
        );
        assert_eq!(
            registry.call("date_part", &[Value::String("hour".to_string().into()), dt.clone()]),
            Ok(Value::Float(OrderedFloat::from(18.0)))
        );
        assert_eq!(
            registry.call("date_part", &[Value::String("day".to_string().into()), dt.clone()]),
            Ok(Value::Float(OrderedFloat::from(7.0)))
        );
        assert_eq!(
            registry.call("date_part", &[Value::String("month".to_string().into()), dt.clone()]),
            Ok(Value::Float(OrderedFloat::from(11.0)))
        );
        assert_eq!(
            registry.call("date_part", &[Value::String("year".to_string().into()), dt.clone()]),
            Ok(Value::Float(OrderedFloat::from(2015.0)))
        );
    }

    #[test]
    fn test_cast_int_to_string() {
        let vars = Variables::default();
        let registry = test_registry();
        let expr = Expression::Cast(Box::new(Expression::Constant(Value::Int(42))), CastType::Varchar);
        assert_eq!(
            expr.expression_value(&vars, &registry),
            Ok(Value::String("42".to_string().into()))
        );
    }

    #[test]
    fn test_cast_string_to_int() {
        let vars = Variables::default();
        let registry = test_registry();
        let expr = Expression::Cast(
            Box::new(Expression::Constant(Value::String("123".to_string().into()))),
            CastType::Int,
        );
        assert_eq!(expr.expression_value(&vars, &registry), Ok(Value::Int(123)));
    }

    #[test]
    fn test_cast_string_to_int_invalid() {
        let vars = Variables::default();
        let registry = test_registry();
        let expr = Expression::Cast(
            Box::new(Expression::Constant(Value::String("abc".to_string().into()))),
            CastType::Int,
        );
        assert_eq!(
            expr.expression_value(&vars, &registry),
            Err(ExpressionError::TypeMismatch)
        );
    }

    #[test]
    fn test_cast_float_to_int() {
        let vars = Variables::default();
        let registry = test_registry();
        let expr = Expression::Cast(
            Box::new(Expression::Constant(Value::Float(OrderedFloat::from(3.7f64)))),
            CastType::Int,
        );
        assert_eq!(expr.expression_value(&vars, &registry), Ok(Value::Int(3)));
    }

    #[test]
    fn test_cast_int_to_float() {
        let vars = Variables::default();
        let registry = test_registry();
        let expr = Expression::Cast(Box::new(Expression::Constant(Value::Int(5))), CastType::Float);
        assert_eq!(
            expr.expression_value(&vars, &registry),
            Ok(Value::Float(OrderedFloat::from(5.0f64)))
        );
    }

    #[test]
    fn test_cast_string_to_float() {
        let vars = Variables::default();
        let registry = test_registry();
        let expr = Expression::Cast(
            Box::new(Expression::Constant(Value::String("3.14".to_string().into()))),
            CastType::Float,
        );
        assert_eq!(
            expr.expression_value(&vars, &registry),
            Ok(Value::Float(OrderedFloat::from("3.14".parse::<f64>().unwrap())))
        );
    }

    #[test]
    fn test_cast_bool_to_int() {
        let vars = Variables::default();
        let registry = test_registry();
        let expr_true = Expression::Cast(Box::new(Expression::Constant(Value::Boolean(true))), CastType::Int);
        assert_eq!(expr_true.expression_value(&vars, &registry), Ok(Value::Int(1)));

        let expr_false = Expression::Cast(Box::new(Expression::Constant(Value::Boolean(false))), CastType::Int);
        assert_eq!(expr_false.expression_value(&vars, &registry), Ok(Value::Int(0)));
    }

    #[test]
    fn test_cast_bool_to_string() {
        let vars = Variables::default();
        let registry = test_registry();
        let expr = Expression::Cast(Box::new(Expression::Constant(Value::Boolean(true))), CastType::Varchar);
        assert_eq!(
            expr.expression_value(&vars, &registry),
            Ok(Value::String("true".to_string().into()))
        );
    }

    #[test]
    fn test_cast_string_to_bool() {
        let vars = Variables::default();
        let registry = test_registry();
        let expr_true = Expression::Cast(
            Box::new(Expression::Constant(Value::String("true".to_string().into()))),
            CastType::Boolean,
        );
        assert_eq!(expr_true.expression_value(&vars, &registry), Ok(Value::Boolean(true)));

        let expr_false = Expression::Cast(
            Box::new(Expression::Constant(Value::String("FALSE".to_string().into()))),
            CastType::Boolean,
        );
        assert_eq!(expr_false.expression_value(&vars, &registry), Ok(Value::Boolean(false)));
    }

    #[test]
    fn test_cast_string_to_bool_invalid() {
        let vars = Variables::default();
        let registry = test_registry();
        let expr = Expression::Cast(
            Box::new(Expression::Constant(Value::String("yes".to_string().into()))),
            CastType::Boolean,
        );
        assert_eq!(
            expr.expression_value(&vars, &registry),
            Err(ExpressionError::TypeMismatch)
        );
    }

    #[test]
    fn test_cast_null_propagation() {
        let vars = Variables::default();
        let registry = test_registry();
        let expr = Expression::Cast(Box::new(Expression::Constant(Value::Null)), CastType::Int);
        assert_eq!(expr.expression_value(&vars, &registry), Ok(Value::Null));
    }

    #[test]
    fn test_cast_missing_propagation() {
        let vars = Variables::default();
        let registry = test_registry();
        let expr = Expression::Cast(Box::new(Expression::Constant(Value::Missing)), CastType::Varchar);
        assert_eq!(expr.expression_value(&vars, &registry), Ok(Value::Missing));
    }

    #[test]
    fn test_cast_identity() {
        let vars = Variables::default();
        let registry = test_registry();
        // Casting Int to Int should be identity
        let expr = Expression::Cast(Box::new(Expression::Constant(Value::Int(42))), CastType::Int);
        assert_eq!(expr.expression_value(&vars, &registry), Ok(Value::Int(42)));

        // Casting String to Varchar should be identity
        let expr = Expression::Cast(
            Box::new(Expression::Constant(Value::String("hello".to_string().into()))),
            CastType::Varchar,
        );
        assert_eq!(
            expr.expression_value(&vars, &registry),
            Ok(Value::String("hello".to_string().into()))
        );
    }

    #[test]
    fn test_cast_float_to_string() {
        let vars = Variables::default();
        let registry = test_registry();
        let expr = Expression::Cast(
            Box::new(Expression::Constant(Value::Float(OrderedFloat::from(2.5f64)))),
            CastType::Varchar,
        );
        assert_eq!(
            expr.expression_value(&vars, &registry),
            Ok(Value::String("2.5".to_string().into()))
        );
    }

    #[test]
    fn test_predicate_pushdown_produces_correct_results() {
        use crate::syntax::ast::{PathExpr, PathSegment};

        let path = std::path::PathBuf::from("data/AWSELB.log");
        if !path.exists() {
            return;
        }
        // Build: SELECT elb_status_code FROM elb WHERE elb_status_code = '200'
        let data_source = Node::DataSource(DataSource::File(path, "elb".to_string(), "it".to_string()), vec![]);
        let formula = Box::new(Formula::Predicate(
            Relation::Equal,
            Box::new(Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(
                "elb_status_code".to_string(),
            )]))),
            Box::new(Expression::Constant(Value::String("200".to_string().into()))),
        ));
        let filter = Node::Filter(Box::new(data_source), formula);
        let select = Node::Map(
            vec![Named::Expression(
                Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(
                    "elb_status_code".to_string(),
                )])),
                Some("elb_status_code".to_string()),
            )],
            Box::new(filter),
        );

        let vars = Variables::default();
        let registry = test_registry();
        let mut stream = select.get(vars, registry, 0).expect("should create stream");
        let mut count = 0;
        while let Some(record) = stream.next().unwrap() {
            let tuples = record.to_tuples();
            for (key, value) in &tuples {
                if key == "elb_status_code" {
                    assert_eq!(
                        value,
                        &Value::String("200".to_string().into()),
                        "all filtered rows should have status 200"
                    );
                }
            }
            count += 1;
        }
        assert!(count > 0, "should have at least one matching record");
    }

    #[test]
    fn test_batch_groupby_through_node_get() {
        let path = std::path::PathBuf::from("data/AWSELB.log");
        if !path.exists() {
            return;
        }

        let registry = test_registry();

        // SELECT elb_status_code, count(*) FROM elb GROUP BY elb_status_code
        let ds = Node::DataSource(DataSource::File(path, "elb".to_string(), "elb".to_string()), vec![]);
        let groupby = Node::GroupBy(
            vec![PathExpr::new(vec![PathSegment::AttrName(
                "elb_status_code".to_string(),
            )])],
            vec![NamedAggregate::new(
                Aggregate::Count(CountAggregate::new(), Named::Star),
                Some("cnt".to_string()),
            )],
            Box::new(ds),
        );
        let map = Node::Map(
            vec![
                Named::Expression(
                    Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(
                        "elb_status_code".to_string(),
                    )])),
                    None,
                ),
                Named::Expression(
                    Expression::Variable(PathExpr::new(vec![PathSegment::AttrName("cnt".to_string())])),
                    None,
                ),
            ],
            Box::new(groupby),
        );

        let mut stream = map.get(Variables::new(), registry, 0).unwrap();
        let mut total_rows = 0;
        while let Some(record) = stream.next().unwrap() {
            let vars = record.to_variables();
            assert!(vars.contains_key("elb_status_code"));
            assert!(vars.contains_key("cnt"));
            total_rows += 1;
        }
        assert!(total_rows > 0);
    }

    #[test]
    fn test_detect_time_bucket_groupby_pattern() {
        let ts_path = PathExpr::new(vec![PathSegment::AttrName("timestamp".to_string())]);
        let time_bucket_expr = Expression::Function(
            "time_bucket".to_string(),
            vec![
                Named::Expression(
                    Expression::Constant(Value::String("5 minutes".to_string().into())),
                    None,
                ),
                Named::Expression(Expression::Variable(ts_path), None),
            ],
        );
        let map_named = vec![Named::Expression(time_bucket_expr, Some("bucket".to_string()))];
        let ds = Node::DataSource(
            DataSource::File(std::path::PathBuf::from("test.log"), "elb".to_string(), String::new()),
            vec![],
        );
        let map_node = Node::Map(map_named, Box::new(ds));
        let group_key = PathExpr::new(vec![PathSegment::AttrName("bucket".to_string())]);

        let result = Node::detect_time_bucket_groupby(&[group_key], &map_node, &Variables::new());
        assert!(result.is_some());
        let params = result.unwrap();
        assert_eq!(params.timestamp_column, "timestamp");
        assert_eq!(params.bucket_interval, "5 minutes");
        assert_eq!(params.bucket_alias, "bucket");
    }

    #[test]
    fn test_detect_time_bucket_groupby_rejects_multiple_keys() {
        let key1 = PathExpr::new(vec![PathSegment::AttrName("bucket".to_string())]);
        let key2 = PathExpr::new(vec![PathSegment::AttrName("status".to_string())]);
        let ds = Node::DataSource(
            DataSource::File(std::path::PathBuf::from("test.log"), "elb".to_string(), String::new()),
            vec![],
        );
        let map_node = Node::Map(vec![], Box::new(ds));
        let result = Node::detect_time_bucket_groupby(&[key1, key2], &map_node, &Variables::new());
        assert!(result.is_none());
    }

    #[test]
    fn test_detect_time_bucket_groupby_rejects_jsonl() {
        let ts_path = PathExpr::new(vec![PathSegment::AttrName("timestamp".to_string())]);
        let time_bucket_expr = Expression::Function(
            "time_bucket".to_string(),
            vec![
                Named::Expression(
                    Expression::Constant(Value::String("5 minutes".to_string().into())),
                    None,
                ),
                Named::Expression(Expression::Variable(ts_path), None),
            ],
        );
        let map_named = vec![Named::Expression(time_bucket_expr, Some("bucket".to_string()))];
        let ds = Node::DataSource(
            DataSource::File(
                std::path::PathBuf::from("test.json"),
                "jsonl".to_string(),
                String::new(),
            ),
            vec![],
        );
        let map_node = Node::Map(map_named, Box::new(ds));
        let group_key = PathExpr::new(vec![PathSegment::AttrName("bucket".to_string())]);

        let result = Node::detect_time_bucket_groupby(&[group_key], &map_node, &Variables::new());
        assert!(result.is_none());
    }
}

#[cfg(test)]
mod accumulator_tests {
    use super::*;
    use crate::common::types::Value;
    use ordered_float::OrderedFloat;

    #[test]
    fn test_value_less_than_ints() {
        assert!(value_less_than(&Value::Int(1), &Value::Int(2)));
        assert!(!value_less_than(&Value::Int(2), &Value::Int(1)));
        assert!(!value_less_than(&Value::Int(1), &Value::Int(1)));
    }

    #[test]
    fn test_value_less_than_floats() {
        assert!(value_less_than(
            &Value::Float(OrderedFloat(1.0)),
            &Value::Float(OrderedFloat(2.0))
        ));
    }

    #[test]
    fn test_value_less_than_strings() {
        assert!(value_less_than(
            &Value::String("a".to_string().into()),
            &Value::String("b".to_string().into())
        ));
    }

    #[test]
    fn test_value_cmp_asc_desc() {
        let a = Value::Int(1);
        let b = Value::Int(2);
        assert_eq!(value_cmp(&a, &b, &Ordering::Asc), std::cmp::Ordering::Less);
        assert_eq!(value_cmp(&a, &b, &Ordering::Desc), std::cmp::Ordering::Greater);
    }

    #[test]
    fn test_accumulator_state_new_count() {
        let state = AccumulatorState::new(&AccumulatorKind::Count);
        assert!(matches!(state, AccumulatorState::Count(0)));
    }

    #[test]
    fn test_accumulator_state_new_count_star() {
        let state = AccumulatorState::new(&AccumulatorKind::CountStar);
        assert!(matches!(state, AccumulatorState::CountStar(0)));
    }

    #[test]
    fn count_result_rejects_out_of_range_instead_of_wrapping() {
        for count in [(i64::MAX as u64) + 1, u64::MAX] {
            assert!(AccumulatorState::Count(count).finalize().is_err());
            assert!(AccumulatorState::CountStar(count).finalize().is_err());
        }
        let mut legacy = CountAggregate::new();
        legacy.counts.insert(None, -1);
        assert!(legacy.get_aggregated(&None).is_err());
        assert_eq!(
            AccumulatorState::CountStar(i64::MAX as u64).finalize().unwrap(),
            Value::Int(i64::MAX)
        );
    }

    #[test]
    fn cardinality_estimates_use_the_same_checked_public_range() {
        assert_eq!(cardinality_value(0usize), Ok(Value::Int(0)));
        assert_eq!(cardinality_value(i64::MAX as u64), Ok(Value::Int(i64::MAX)));
        assert_eq!(
            cardinality_value((i64::MAX as u64) + 1),
            Err(AggregateError::CardinalityOverflow)
        );
        assert_eq!(cardinality_value(u64::MAX), Err(AggregateError::CardinalityOverflow));
        assert_eq!(cardinality_value(-1i64), Err(AggregateError::CardinalityOverflow));
        let error: StreamError = cardinality_value((i64::MAX as u64) + 1).unwrap_err().into();
        assert!(error.to_string().contains("Int64 range"));
    }

    #[test]
    fn test_accumulator_state_new_sum() {
        let state = AccumulatorState::new(&AccumulatorKind::Sum);
        assert!(matches!(state, AccumulatorState::Sum(SumState::Empty)));
    }

    #[test]
    fn test_accumulator_state_new_avg() {
        let state = AccumulatorState::new(&AccumulatorKind::Avg);
        match state {
            AccumulatorState::Avg { count, .. } => assert_eq!(count, 0),
            _ => panic!("expected Avg"),
        }
    }

    #[test]
    fn test_accumulator_state_new_min_max() {
        let min = AccumulatorState::new(&AccumulatorKind::Min);
        let max = AccumulatorState::new(&AccumulatorKind::Max);
        assert!(matches!(min, AccumulatorState::Min(ExtremumState::Empty)));
        assert!(matches!(max, AccumulatorState::Max(ExtremumState::Empty)));
    }

    #[test]
    fn test_accumulator_state_new_first_last() {
        let first = AccumulatorState::new(&AccumulatorKind::First);
        let last = AccumulatorState::new(&AccumulatorKind::Last);
        assert!(matches!(first, AccumulatorState::First(None)));
        assert!(matches!(last, AccumulatorState::Last(None)));
    }

    #[test]
    fn test_accumulator_state_new_group_as() {
        let state = AccumulatorState::new(&AccumulatorKind::GroupAs);
        match state {
            AccumulatorState::GroupAs(v) => assert!(v.is_empty()),
            _ => panic!("expected GroupAs"),
        }
    }

    #[test]
    fn test_count_accumulate_skips_null() {
        let mut state = AccumulatorState::new(&AccumulatorKind::Count);
        state.accumulate(&Value::Int(1)).unwrap();
        state.accumulate(&Value::Null).unwrap();
        state.accumulate(&Value::Int(2)).unwrap();
        assert!(matches!(state, AccumulatorState::Count(2)));
    }

    #[test]
    fn test_count_accumulate_skips_missing() {
        let mut state = AccumulatorState::new(&AccumulatorKind::Count);
        state.accumulate(&Value::Int(1)).unwrap();
        state.accumulate(&Value::Missing).unwrap();
        assert!(matches!(state, AccumulatorState::Count(1)));
    }

    #[test]
    fn test_count_star_accumulate_row() {
        let mut state = AccumulatorState::new(&AccumulatorKind::CountStar);
        state.accumulate_row().unwrap();
        state.accumulate_row().unwrap();
        state.accumulate_row().unwrap();
        assert!(matches!(state, AccumulatorState::CountStar(3)));
    }

    #[test]
    fn test_sum_accumulates_exact_i128_and_checks_i64_finalization() {
        let mut state = AccumulatorState::new(&AccumulatorKind::Sum);
        let mut legacy = SumAggregate::new();
        for value in [i64::MAX, 1, -i64::MAX] {
            state.accumulate(&Value::Int(value)).unwrap();
            legacy.add_record(&None, &Value::Int(value)).unwrap();
        }
        assert_eq!(state.finalize().unwrap(), Value::Int(1));
        assert_eq!(legacy.get_aggregated(&None).unwrap(), Value::Int(1));

        let mut overflow = AccumulatorState::new(&AccumulatorKind::Sum);
        overflow.accumulate(&Value::Int(i64::MAX)).unwrap();
        overflow.accumulate(&Value::Int(1)).unwrap();
        assert_eq!(overflow.finalize(), Err(AggregateError::NumericOverflow));
    }

    #[test]
    fn test_sum_accumulate() {
        let mut state = AccumulatorState::new(&AccumulatorKind::Sum);
        state.accumulate(&Value::Int(10)).unwrap();
        state.accumulate(&Value::Int(20)).unwrap();
        assert_eq!(state.finalize().unwrap(), Value::Int(30));
    }

    #[test]
    fn test_sum_skips_missing() {
        let mut state = AccumulatorState::new(&AccumulatorKind::Sum);
        state.accumulate(&Value::Missing).unwrap();
        assert!(matches!(state, AccumulatorState::Sum(SumState::Empty)));
    }

    #[test]
    fn test_avg_accumulate() {
        let mut state = AccumulatorState::new(&AccumulatorKind::Avg);
        state.accumulate(&Value::Int(10)).unwrap();
        state.accumulate(&Value::Int(20)).unwrap();
        match &state {
            AccumulatorState::Avg { sum, count } => {
                assert_eq!(sum.into_inner(), 30.0);
                assert_eq!(*count, 2);
            }
            _ => panic!("expected Avg"),
        }
    }

    #[test]
    fn test_min_accumulate() {
        let mut state = AccumulatorState::new(&AccumulatorKind::Min);
        state.accumulate(&Value::Int(5)).unwrap();
        state.accumulate(&Value::Int(2)).unwrap();
        state.accumulate(&Value::Int(8)).unwrap();
        match &state {
            AccumulatorState::Min(ExtremumState::Single(Value::Int(2))) => {}
            _ => panic!("expected Min(Single(Int(2)))"),
        }
    }

    #[test]
    fn test_max_accumulate() {
        let mut state = AccumulatorState::new(&AccumulatorKind::Max);
        state.accumulate(&Value::Int(5)).unwrap();
        state.accumulate(&Value::Int(8)).unwrap();
        state.accumulate(&Value::Int(2)).unwrap();
        match &state {
            AccumulatorState::Max(ExtremumState::Single(Value::Int(8))) => {}
            _ => panic!("expected Max(Single(Int(8)))"),
        }
    }

    #[test]
    fn test_first_last_accumulate() {
        let mut first = AccumulatorState::new(&AccumulatorKind::First);
        let mut last = AccumulatorState::new(&AccumulatorKind::Last);
        for i in [1, 2, 3] {
            first.accumulate(&Value::Int(i)).unwrap();
            last.accumulate(&Value::Int(i)).unwrap();
        }
        assert!(matches!(first, AccumulatorState::First(Some(Value::Int(1)))));
        assert!(matches!(last, AccumulatorState::Last(Some(Value::Int(3)))));
    }

    #[test]
    fn test_approx_count_distinct_skips_null() {
        let mut state = AccumulatorState::new(&AccumulatorKind::ApproxCountDistinct);
        state.accumulate(&Value::Int(1)).unwrap();
        state.accumulate(&Value::Null).unwrap();
        state.accumulate(&Value::Int(2)).unwrap();
        match &state {
            AccumulatorState::ApproxCountDistinct(hll) => {
                assert!(hll.count() >= 1);
            }
            _ => panic!("expected ApproxCountDistinct"),
        }
    }

    #[test]
    fn test_group_as_accumulate() {
        let mut state = AccumulatorState::new(&AccumulatorKind::GroupAs);
        state.accumulate(&Value::Int(1)).unwrap();
        state.accumulate(&Value::Int(2)).unwrap();
        match &state {
            AccumulatorState::GroupAs(v) => assert_eq!(v.len(), 2),
            _ => panic!("expected GroupAs"),
        }
    }

    #[test]
    fn test_finalize_count_zero() {
        let mut state = AccumulatorState::new(&AccumulatorKind::Count);
        assert_eq!(state.finalize().unwrap(), Value::Int(0));
    }

    #[test]
    fn test_finalize_count_star_zero() {
        let mut state = AccumulatorState::new(&AccumulatorKind::CountStar);
        assert_eq!(state.finalize().unwrap(), Value::Int(0));
    }

    #[test]
    fn test_finalize_sum_empty_is_null() {
        let mut state = AccumulatorState::new(&AccumulatorKind::Sum);
        assert_eq!(state.finalize().unwrap(), Value::Null);
    }

    #[test]
    fn test_finalize_sum_with_values() {
        let mut state = AccumulatorState::new(&AccumulatorKind::Sum);
        state.accumulate(&Value::Int(10)).unwrap();
        state.accumulate(&Value::Int(20)).unwrap();
        assert_eq!(state.finalize().unwrap(), Value::Float(OrderedFloat(30.0)));
    }

    #[test]
    fn test_finalize_avg_empty_is_null() {
        let mut state = AccumulatorState::new(&AccumulatorKind::Avg);
        assert_eq!(state.finalize().unwrap(), Value::Null);
    }

    #[test]
    fn test_finalize_avg_with_values() {
        let mut state = AccumulatorState::new(&AccumulatorKind::Avg);
        state.accumulate(&Value::Int(10)).unwrap();
        state.accumulate(&Value::Int(20)).unwrap();
        assert_eq!(state.finalize().unwrap(), Value::Float(OrderedFloat(15.0)));
    }

    #[test]
    fn test_finalize_min_max_empty_is_null() {
        let mut min = AccumulatorState::new(&AccumulatorKind::Min);
        let mut max = AccumulatorState::new(&AccumulatorKind::Max);
        assert_eq!(min.finalize().unwrap(), Value::Null);
        assert_eq!(max.finalize().unwrap(), Value::Null);
    }

    #[test]
    fn test_finalize_first_last_empty_is_null() {
        let mut first = AccumulatorState::new(&AccumulatorKind::First);
        let mut last = AccumulatorState::new(&AccumulatorKind::Last);
        assert_eq!(first.finalize().unwrap(), Value::Null);
        assert_eq!(last.finalize().unwrap(), Value::Null);
    }

    #[test]
    fn test_finalize_group_as_empty() {
        let mut state = AccumulatorState::new(&AccumulatorKind::GroupAs);
        assert_eq!(state.finalize().unwrap(), Value::Array(vec![]));
    }

    #[test]
    fn test_finalize_approx_count_distinct_empty() {
        let mut state = AccumulatorState::new(&AccumulatorKind::ApproxCountDistinct);
        assert_eq!(state.finalize().unwrap(), Value::Int(0));
    }

    #[test]
    fn test_finalize_percentile_disc_empty_is_null() {
        let mut state = AccumulatorState::new(&AccumulatorKind::PercentileDisc {
            percentile: OrderedFloat(0.5),
            ordering: Ordering::Asc,
        });
        assert_eq!(state.finalize().unwrap(), Value::Null);
    }

    #[test]
    fn test_finalize_percentile_disc_with_values() {
        let mut state = AccumulatorState::new(&AccumulatorKind::PercentileDisc {
            percentile: OrderedFloat(0.5),
            ordering: Ordering::Asc,
        });
        for i in [3, 1, 4, 1, 5] {
            state.accumulate(&Value::Int(i)).unwrap();
        }
        let result = state.finalize().unwrap();
        // After sorting [1,1,3,4,5], idx = (5 * 0.5) as usize = 2, so values[2] = 3
        assert_eq!(result, Value::Int(3));
    }

    #[test]
    fn test_finalize_min_max_with_values() {
        let mut min = AccumulatorState::new(&AccumulatorKind::Min);
        let mut max = AccumulatorState::new(&AccumulatorKind::Max);
        for i in [5, 2, 8] {
            min.accumulate(&Value::Int(i)).unwrap();
            max.accumulate(&Value::Int(i)).unwrap();
        }
        assert_eq!(min.finalize().unwrap(), Value::Int(2));
        assert_eq!(max.finalize().unwrap(), Value::Int(8));
    }

    #[test]
    fn test_aggregate_def_from_count_star() {
        let na = NamedAggregate::new(
            Aggregate::Count(CountAggregate::new(), Named::Star),
            Some("cnt".to_string()),
        );
        let def = AggregateDef::from_named_aggregate(&na);
        assert!(matches!(def.kind, AccumulatorKind::CountStar));
        assert!(matches!(def.extraction, ExtractionStrategy::None));
        assert_eq!(def.name, Some("cnt".to_string()));
    }

    #[test]
    fn test_aggregate_def_from_sum_expr() {
        let path = PathExpr::new(vec![PathSegment::AttrName("x".to_string())]);
        let na = NamedAggregate::new(
            Aggregate::Sum(
                SumAggregate::new(),
                Named::Expression(Expression::Variable(path), Some("x".to_string())),
            ),
            Some("total".to_string()),
        );
        let def = AggregateDef::from_named_aggregate(&na);
        assert!(matches!(def.kind, AccumulatorKind::Sum));
        assert!(matches!(def.extraction, ExtractionStrategy::Expression(_)));
        assert_eq!(def.name, Some("total".to_string()));
    }

    #[test]
    fn test_aggregate_def_from_percentile_disc() {
        let na = NamedAggregate::new(
            Aggregate::PercentileDisc(
                PercentileDiscAggregate::new(OrderedFloat(0.5), Ordering::Asc),
                "x".to_string(),
            ),
            None,
        );
        let def = AggregateDef::from_named_aggregate(&na);
        assert!(matches!(def.kind, AccumulatorKind::PercentileDisc { .. }));
        assert!(matches!(def.extraction, ExtractionStrategy::ColumnLookup(_)));
    }

    #[test]
    fn test_aggregate_def_from_group_as() {
        let na = NamedAggregate::new(
            Aggregate::GroupAs(
                GroupAsAggregate::new(),
                Named::Expression(Expression::Constant(Value::Null), None),
            ),
            Some("grp".to_string()),
        );
        let def = AggregateDef::from_named_aggregate(&na);
        assert!(matches!(def.kind, AccumulatorKind::GroupAs));
        assert!(matches!(def.extraction, ExtractionStrategy::RecordCapture));
    }

    #[test]
    fn test_sum_skips_null() {
        let mut state = AccumulatorState::new(&AccumulatorKind::Sum);
        state.accumulate(&Value::Int(10)).unwrap();
        state.accumulate(&Value::Null).unwrap();
        state.accumulate(&Value::Int(20)).unwrap();
        assert_eq!(state.finalize().unwrap(), Value::Int(30));
    }

    #[test]
    fn test_avg_skips_null() {
        let mut state = AccumulatorState::new(&AccumulatorKind::Avg);
        state.accumulate(&Value::Int(10)).unwrap();
        state.accumulate(&Value::Null).unwrap();
        state.accumulate(&Value::Int(20)).unwrap();
        // Average of 10 and 20 = 15 (null skipped)
        assert_eq!(state.finalize().unwrap(), Value::Float(OrderedFloat(15.0)));
    }

    #[test]
    fn test_accumulator_merge_count() {
        let mut a = AccumulatorState::Count(5);
        let b = AccumulatorState::Count(3);
        a.merge(&b);
        assert_eq!(a.finalize().unwrap(), Value::Int(8));
    }

    #[test]
    fn test_accumulator_merge_count_star() {
        let mut a = AccumulatorState::CountStar(10);
        let b = AccumulatorState::CountStar(7);
        a.merge(&b);
        assert_eq!(a.finalize().unwrap(), Value::Int(17));
    }

    #[test]
    fn test_accumulator_merge_sum() {
        let mut a = AccumulatorState::Sum(SumState::Float(OrderedFloat(3.0f64)));
        let b = AccumulatorState::Sum(SumState::Float(OrderedFloat(7.0f64)));
        a.merge(&b);
        assert_eq!(a.finalize().unwrap(), Value::Float(OrderedFloat(10.0f64)));
    }

    #[test]
    fn test_accumulator_merge_sum_none_left() {
        let mut a = AccumulatorState::Sum(SumState::Empty);
        let b = AccumulatorState::Sum(SumState::Float(OrderedFloat(5.0f64)));
        a.merge(&b);
        assert_eq!(a.finalize().unwrap(), Value::Float(OrderedFloat(5.0f64)));
    }

    #[test]
    fn test_accumulator_merge_avg() {
        let mut a = AccumulatorState::Avg {
            sum: OrderedFloat(10.0f64),
            count: 2,
        };
        let b = AccumulatorState::Avg {
            sum: OrderedFloat(20.0f64),
            count: 3,
        };
        a.merge(&b);
        assert_eq!(a.finalize().unwrap(), Value::Float(OrderedFloat(6.0f64)));
    }

    #[test]
    fn test_accumulator_merge_min() {
        let mut a = AccumulatorState::Min(ExtremumState::Single(Value::Int(5)));
        let b = AccumulatorState::Min(ExtremumState::Single(Value::Int(3)));
        a.merge(&b);
        assert_eq!(a.finalize().unwrap(), Value::Int(3));
    }

    #[test]
    fn test_accumulator_merge_max() {
        let mut a = AccumulatorState::Max(ExtremumState::Single(Value::Int(5)));
        let b = AccumulatorState::Max(ExtremumState::Single(Value::Int(8)));
        a.merge(&b);
        assert_eq!(a.finalize().unwrap(), Value::Int(8));
    }

    #[test]
    fn test_accumulator_merge_heterogeneous_min_max_and_size() {
        // Guard high-cardinality GROUP BY memory footprint.
        assert!(
            std::mem::size_of::<AccumulatorState>() <= 40,
            "AccumulatorState grew to {} bytes",
            std::mem::size_of::<AccumulatorState>()
        );
        // Exact Lean counterexample `minMerge_not_sequential`: [3] ++ ["s", 1] -> 1.
        let mut a = AccumulatorState::new(&AccumulatorKind::Min);
        a.accumulate(&Value::Int(3)).unwrap();
        let mut b = AccumulatorState::new(&AccumulatorKind::Min);
        b.accumulate(&Value::String("s".into())).unwrap();
        b.accumulate(&Value::Int(1)).unwrap();
        a.merge(&b);
        assert_eq!(a.finalize().unwrap(), Value::Int(1));

        // Reverse family order: ["z", 5] ++ [1, "a"] -> "a".
        let mut c = AccumulatorState::new(&AccumulatorKind::Min);
        c.accumulate(&Value::String("z".into())).unwrap();
        c.accumulate(&Value::Int(5)).unwrap();
        let mut d = AccumulatorState::new(&AccumulatorKind::Min);
        d.accumulate(&Value::Int(1)).unwrap();
        d.accumulate(&Value::String("a".into())).unwrap();
        c.merge(&d);
        assert_eq!(c.finalize().unwrap(), Value::String("a".into()));

        // Tie preservation across Int(1) vs Float(1.0): earlier chunk wins!
        let mut t1 = AccumulatorState::new(&AccumulatorKind::Min);
        t1.accumulate(&Value::Int(1)).unwrap();
        let mut t2 = AccumulatorState::new(&AccumulatorKind::Min);
        t2.accumulate(&Value::String("x".into())).unwrap();
        t2.accumulate(&Value::Float(OrderedFloat(1.0))).unwrap();
        t1.merge(&t2);
        assert_eq!(t1.finalize().unwrap(), Value::Int(1));

        // First with None left and Some right.
        let mut f1 = AccumulatorState::new(&AccumulatorKind::First);
        let f2 = AccumulatorState::First(Some(Value::Null));
        f1.merge(&f2);
        assert_eq!(f1.finalize().unwrap(), Value::Null);
    }

    #[test]
    fn test_accumulator_merge_first() {
        let mut a = AccumulatorState::First(Some(Value::String("early".to_string().into())));
        let b = AccumulatorState::First(Some(Value::String("late".to_string().into())));
        a.merge(&b);
        assert_eq!(a.finalize().unwrap(), Value::String("early".to_string().into()));
    }

    #[test]
    fn test_accumulator_merge_last() {
        let mut a = AccumulatorState::Last(Some(Value::String("early".to_string().into())));
        let b = AccumulatorState::Last(Some(Value::String("late".to_string().into())));
        a.merge(&b);
        assert_eq!(a.finalize().unwrap(), Value::String("late".to_string().into()));
    }

    #[test]
    fn test_group_state_merge() {
        let defs = vec![
            AggregateDef {
                kind: AccumulatorKind::CountStar,
                extraction: ExtractionStrategy::None,
                name: Some("cnt".to_string()),
            },
            AggregateDef {
                kind: AccumulatorKind::Sum,
                extraction: ExtractionStrategy::None,
                name: Some("total".to_string()),
            },
        ];
        let mut gs_a = GroupState::new(&defs);
        gs_a.accumulators[0] = AccumulatorState::CountStar(3);
        gs_a.accumulators[1] = AccumulatorState::Sum(SumState::Float(OrderedFloat(10.0f64)));

        let mut gs_b = GroupState::new(&defs);
        gs_b.accumulators[0] = AccumulatorState::CountStar(2);
        gs_b.accumulators[1] = AccumulatorState::Sum(SumState::Float(OrderedFloat(5.0f64)));

        gs_a.merge(&gs_b);
        assert_eq!(gs_a.accumulators[0].finalize().unwrap(), Value::Int(5));
        assert_eq!(
            gs_a.accumulators[1].finalize().unwrap(),
            Value::Float(OrderedFloat(15.0f64))
        );
    }

    #[test]
    fn test_fold_and_true_left() {
        let f = Formula::And(
            Box::new(Formula::Constant(true)),
            Box::new(Formula::Predicate(
                Relation::Equal,
                Box::new(Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(
                    "x".to_string(),
                )]))),
                Box::new(Expression::Constant(Value::Int(1))),
            )),
        );
        let folded = f.fold_constants();
        assert!(matches!(folded, Formula::Predicate(Relation::Equal, _, _)));
    }

    #[test]
    fn test_fold_and_false() {
        let f = Formula::And(
            Box::new(Formula::Constant(false)),
            Box::new(Formula::Predicate(
                Relation::Equal,
                Box::new(Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(
                    "x".to_string(),
                )]))),
                Box::new(Expression::Constant(Value::Int(1))),
            )),
        );
        assert_eq!(f.fold_constants(), Formula::Constant(false));
    }

    #[test]
    fn test_fold_or_true() {
        let f = Formula::Or(
            Box::new(Formula::Constant(true)),
            Box::new(Formula::Predicate(
                Relation::Equal,
                Box::new(Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(
                    "x".to_string(),
                )]))),
                Box::new(Expression::Constant(Value::Int(1))),
            )),
        );
        assert_eq!(f.fold_constants(), Formula::Constant(true));
    }

    #[test]
    fn test_fold_not_constant() {
        assert_eq!(
            Formula::Not(Box::new(Formula::Constant(true))).fold_constants(),
            Formula::Constant(false),
        );
        assert_eq!(
            Formula::Not(Box::new(Formula::Constant(false))).fold_constants(),
            Formula::Constant(true),
        );
    }

    #[test]
    fn test_fold_constant_comparison() {
        let f = Formula::Predicate(
            Relation::MoreThan,
            Box::new(Expression::Constant(Value::Int(10))),
            Box::new(Expression::Constant(Value::Int(5))),
        );
        assert_eq!(f.fold_constants(), Formula::Constant(true));

        let f = Formula::Predicate(
            Relation::Equal,
            Box::new(Expression::Constant(Value::String("a".to_string().into()))),
            Box::new(Expression::Constant(Value::String("b".to_string().into()))),
        );
        assert_eq!(f.fold_constants(), Formula::Constant(false));
    }
}
