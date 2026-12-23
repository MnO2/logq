//! Row expressions and predicates: `Expression`, `Relation`, `Formula`, `CAST` and `LIKE`.
//!
//! `Expression::expression_value_impl` and `Formula::evaluate_impl` are the reference scalar
//! semantics: errors propagate, AND skips its right operand only when the left one is FALSE,
//! OR only when it is TRUE (`Form.eval` in `lean/Logq/Formula.lean`). `Relation::compare_ref`
//! compares values; Int and Float compare exactly (`ordered_cmp`).

use super::*;
use crate::common;
use crate::common::position::Position;
use crate::common::types::{Value, VariableName, Variables};
use crate::execution::stream::Record;
use crate::functions::{FunctionRegistry, Volatility};
use crate::syntax::ast::{CastType, PathExpr, PathSegment};
use ordered_float::OrderedFloat;
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum Ordering {
    /// Ascending, NULL/MISSING last (SQL default for `ASC`).
    Asc,
    /// Descending, NULL/MISSING first (SQL default for `DESC`).
    Desc,
    /// Ascending, NULL/MISSING first (`ASC NULLS FIRST`).
    AscNullsFirst,
    /// Descending, NULL/MISSING last (`DESC NULLS LAST`).
    DescNullsLast,
}

impl Ordering {
    #[inline]
    pub const fn is_descending(self) -> bool {
        matches!(self, Self::Desc | Self::DescNullsLast)
    }

    #[inline]
    pub const fn nulls_first(self) -> bool {
        matches!(self, Self::Desc | Self::AscNullsFirst)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
// Public only so feature-gated external benchmarks can construct plans.
#[allow(private_interfaces)]
pub enum Expression {
    Constant(Value),
    Logic(Box<Formula>),
    Variable(PathExpr),
    Function(String, Vec<Named>, Position),
    Branch(Vec<(Box<Formula>, Box<Expression>)>, Option<Box<Expression>>),
    Cast(Box<Expression>, CastType, Position),
    Subquery(Box<Node>, Position),
    Coalesce(Vec<Expression>),
    NullIf(Box<Expression>, Box<Expression>),
    SimpleCase {
        operand: Box<Expression>,
        branches: Vec<(Expression, Expression)>,
        else_expr: Option<Box<Expression>>,
    },
}

/// Evaluation environment for row expressions and predicates, keeping row attributes separate
/// from table-alias scope wrappers (`FROM t AS x`, `FROM a JOIN b`), out-of-band hidden sort keys,
/// and planner slot-group provenance.
#[derive(Clone, Copy)]
pub(crate) struct EvalEnv<'a> {
    pub(crate) variables: &'a Variables,
    pub(crate) record_scopes: Option<&'a Variables>,
    pub(crate) allow_bare_scopes: bool,
    pub(crate) outer_scope: Option<&'a Variables>,
    pub(crate) hidden: Option<&'a Variables>,
    pub(crate) slot_group: Option<common::types::SlotGroupId>,
    /// The row that `variables` and `record_scopes` would be merged over ([`EvalEnv::of_pair`]).
    below: Option<&'a Record>,
}

impl<'a> EvalEnv<'a> {
    #[inline]
    pub(crate) fn new(
        variables: &'a Variables,
        record_scopes: Option<&'a Variables>,
        outer_scope: Option<&'a Variables>,
    ) -> Self {
        Self {
            variables,
            record_scopes,
            allow_bare_scopes: true,
            outer_scope,
            hidden: None,
            slot_group: None,
            below: None,
        }
    }

    /// What `below.merge(above)` holds, without merging the two rows: a name means what `above` has
    /// under it, and what `below` has if `above` has nothing. A join tests its pairs in it, because
    /// most of them do not match and a merged row is a copy of both.
    #[inline]
    pub(crate) fn of_pair(below: &'a Record, above: &'a Record, outer_scope: Option<&'a Variables>) -> Self {
        Self {
            below: Some(below),
            ..Self::new(above.to_variables(), above.scopes(), outer_scope)
        }
    }

    #[inline]
    pub(crate) fn with_bare_scopes(mut self, allow: bool) -> Self {
        self.allow_bare_scopes = allow;
        self
    }

    #[inline]
    fn bare_scopes(&self) -> Option<&'a Variables> {
        self.allow_bare_scopes.then_some(self.record_scopes).flatten()
    }

    /// The value of a column that is called by its name alone.
    #[inline]
    fn named(&self, name: &str) -> Option<&'a Value> {
        let Some(below) = self.below else {
            return common::types::scoped_get_env(self.variables, self.bare_scopes(), self.outer_scope, name);
        };
        let scoped = |scopes: Option<&'a Variables>| scopes.filter(|_| self.allow_bare_scopes)?.get(name);
        self.variables
            .get(name)
            .or_else(|| below.to_variables().get(name))
            .or_else(|| scoped(self.record_scopes))
            .or_else(|| scoped(below.scopes()))
            .or_else(|| self.outer_scope?.get(name))
    }

    /// The value at `path`.
    fn at(&self, path: &PathExpr) -> Value {
        if let [PathSegment::AttrName(name)] = path.path_segments.as_slice() {
            return self.named(name).cloned().unwrap_or(Value::Missing);
        }
        let read = |variables: &Variables, scopes: Option<&Variables>| {
            let bare_scopes = scopes.filter(|_| self.allow_bare_scopes);
            common::types::get_value_by_path_expr_full(
                path,
                0,
                variables,
                scopes,
                bare_scopes,
                self.outer_scope,
                self.hidden,
            )
        };
        let Some(below) = self.below else {
            return read(self.variables, self.record_scopes);
        };
        // `t.x` with a table `t` is the usual path of a join: the table comes before any field.
        if let [PathSegment::AttrName(table), _, ..] = path.path_segments.as_slice() {
            let table = |scopes: Option<&'a Variables>| scopes?.get(table);
            if let Some(row) = table(self.record_scopes).or_else(|| table(below.scopes())) {
                return common::types::apply_path_to_value(path, 1, row);
            }
        }
        // Only the name that the path starts with is looked up, so the maps of the row that has it
        // stand for the merged ones.
        let (Some(PathSegment::AttrName(name)) | Some(PathSegment::ArrayIndex(name, _))) = path.path_segments.first()
        else {
            // `.*` reads all of them.
            let mut merged = below.to_variables().clone();
            merged.extend(self.variables.iter().map(|(name, value)| (name.clone(), value.clone())));
            return read(&merged, None);
        };
        let has = |map: Option<&Variables>| map.is_some_and(|map| map.contains_key(name));
        let scopes = if has(self.record_scopes) {
            self.record_scopes
        } else {
            below.scopes()
        };
        let variables = if has(Some(self.variables)) {
            self.variables
        } else {
            below.to_variables()
        };
        read(variables, scopes)
    }

    #[inline]
    pub(crate) fn with_hidden(mut self, hidden: Option<&'a Variables>) -> Self {
        self.hidden = hidden;
        self
    }

    #[inline]
    pub(crate) fn with_slot_group(mut self, slot_group: Option<common::types::SlotGroupId>) -> Self {
        self.slot_group = slot_group;
        self
    }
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
        self.expression_value_in_env(EvalEnv::new(variables, None, scope), registry)
    }

    pub(crate) fn expression_value_in_env(
        &self,
        env: EvalEnv<'_>,
        registry: &Arc<FunctionRegistry>,
    ) -> ExpressionResult<Value> {
        match self {
            Expression::Constant(value) => Ok(value.clone()),
            Expression::Logic(formula) => {
                let out = formula.evaluate_in_env(env, registry)?;
                match out {
                    Some(b) => Ok(Value::Boolean(b)),
                    None => Ok(Value::Null),
                }
            }
            Expression::Variable(path_expr) => {
                // Fast path: single-segment AttrName or Hidden is the overwhelmingly common case
                if let [PathSegment::Hidden(name)] = path_expr.path_segments.as_slice() {
                    return Ok(env.hidden.and_then(|h| h.get(name)).cloned().unwrap_or(Value::Missing));
                }
                Ok(env.at(path_expr))
            }
            Expression::Function(name, arguments, position) => {
                let mut values: Vec<Value> = Vec::with_capacity(arguments.len());
                for arg in arguments.iter() {
                    match arg {
                        Named::Expression(expr, _) => {
                            let value = expr.expression_value_in_env(env, registry)?;
                            values.push(value);
                        }
                        Named::Star
                        | Named::Hidden(_, _)
                        | Named::DropHidden(_)
                        | Named::QualifiedStar(_)
                        | Named::TagSlotGroup(_)
                        | Named::CollapseSlots(_) => {
                            return Err(ExpressionError::InvalidStar);
                        }
                    }
                }

                registry.evaluate(name, &values).map_err(|error| error.at(*position))
            }
            Expression::Branch(branches, else_expr) => {
                for (formula, then_expr) in branches {
                    let result = formula.evaluate_in_env(env, registry)?;
                    if result == Some(true) {
                        return then_expr.expression_value_in_env(env, registry);
                    }
                }
                match else_expr {
                    Some(expr) => expr.expression_value_in_env(env, registry),
                    None => Ok(Value::Null),
                }
            }
            Expression::Cast(inner, cast_type, position) => {
                let val = inner.expression_value_in_env(env, registry)?;
                cast_value(val, cast_type).map_err(|error| error.at(*position))
            }
            // `Node::materialize_subqueries` replaces every scalar subquery with its value before
            // a stream is built, so none reaches row evaluation. Evaluating it here with this
            // row's variables would let the row's fields shadow the subquery's own columns.
            Expression::Subquery(_, _) => Err(ExpressionError::InvalidArguments),
            Expression::Coalesce(exprs) => {
                if exprs.is_empty() {
                    return Ok(Value::Null);
                }
                let mut last = Value::Null;
                for expr in exprs {
                    let val = expr.expression_value_in_env(env, registry)?;
                    if !matches!(val, Value::Null | Value::Missing) {
                        return Ok(val);
                    }
                    last = val;
                }
                Ok(last)
            }
            Expression::NullIf(left, right) => {
                let lv = left.expression_value_in_env(env, registry)?;
                let rv = right.expression_value_in_env(env, registry)?;
                if Relation::Equal.compare_ref(&lv, &rv)? == Some(true) {
                    Ok(Value::Null)
                } else {
                    Ok(lv)
                }
            }
            Expression::SimpleCase {
                operand,
                branches,
                else_expr,
            } => {
                let op_val = operand.expression_value_in_env(env, registry)?;
                for (when_expr, then_expr) in branches {
                    let when_val = when_expr.expression_value_in_env(env, registry)?;
                    if Relation::Equal.compare_ref(&op_val, &when_val)? == Some(true) {
                        return then_expr.expression_value_in_env(env, registry);
                    }
                }
                match else_expr {
                    Some(e) => e.expression_value_in_env(env, registry),
                    None => Ok(Value::Null),
                }
            }
        }
    }
}

/// Shared scalar cast semantics for row evaluation and bound batch kernels. `TIMESTAMP` reads
/// the timestamp text of the date and time functions (`datetime::parse_timestamp_str`); it gives
/// date-times, which the Lean model's `castValue` (the other four targets) does not have.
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
        (Value::DateTime(dt), CastType::Varchar) => Ok(Value::String(dt.to_string().into())),
        (Value::Host(h), CastType::Varchar) => Ok(Value::String(h.to_string().into())),
        (Value::HttpRequest(r), CastType::Varchar) => Ok(Value::String(r.to_string().into())),
        (Value::Boolean(_), CastType::Boolean) => Ok(val),
        (Value::String(s), CastType::Boolean) => match s.to_lowercase().as_str() {
            "true" => Ok(Value::Boolean(true)),
            "false" => Ok(Value::Boolean(false)),
            _ => Err(ExpressionError::TypeMismatch),
        },
        (Value::DateTime(_), CastType::Timestamp) => Ok(val),
        (Value::String(s), CastType::Timestamp) => crate::functions::datetime::parse_timestamp_str(s)
            .map(Value::DateTime)
            .map_err(|_| ExpressionError::TypeMismatch),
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

    fn apply_in_env(
        &self,
        env: EvalEnv<'_>,
        left: &Expression,
        right: &Expression,
        registry: &Arc<FunctionRegistry>,
    ) -> ExpressionResult<Option<bool>> {
        let left_result = left.expression_value_in_env(env, registry)?;
        let right_result = right.expression_value_in_env(env, registry)?;
        self.compare_ref(&left_result, &right_result)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Named {
    Expression(Expression, Option<VariableName>),
    Star,
    Hidden(Expression, VariableName),
    DropHidden(Vec<VariableName>),
    QualifiedStar(PathExpr),
    TagSlotGroup(crate::common::types::SlotGroupId),
    CollapseSlots(Vec<crate::common::types::SlotCollapseRule>),
}

impl Named {
    /// Whether this projection item is a wildcard expansion or internal metadata directive rather
    /// than a plain [`Named::Expression`] (i.e. `*`, `x.*`, `Hidden`, `DropHidden`, `TagSlotGroup`,
    /// or `CollapseSlots`).
    #[inline]
    pub(crate) fn is_non_expression(&self) -> bool {
        !matches!(self, Named::Expression(..))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(private_interfaces)]
pub enum Formula {
    Constant(bool),
    And(Box<Formula>, Box<Formula>),
    Or(Box<Formula>, Box<Formula>),
    Not(Box<Formula>),
    Predicate(Relation, Box<Expression>, Box<Expression>, Position),
    IsNull(Box<Expression>),
    IsNotNull(Box<Expression>),
    IsMissing(Box<Expression>),
    IsNotMissing(Box<Expression>),
    SlotGroupIs(crate::common::types::SlotGroupId),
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
    InSet {
        expr: Box<Expression>,
        set: Arc<crate::execution::semi_join::SemiJoinSet>,
        negated: bool,
    },
    Between {
        expr: Box<Expression>,
        lower: Box<Expression>,
        upper: Box<Expression>,
        negated: bool,
        position: Position,
    },
}

/// Translate a LIKE pattern into an anchored regex: `%` matches any sequence of characters and
/// `_` exactly one, including line breaks (`(?s)`); every other character matches itself.
/// `lean/Logq/Like.lean` models this text character by character and proves that the regex
/// matches exactly the SQL LIKE semantics (`regex_dotAll_iff`, `readRegex_likePatternToRegex`).
pub(crate) fn like_pattern_to_regex(pattern: &str) -> String {
    like_pattern_to_regex_with_flags("(?s)^", pattern)
}

/// Unicode single-codepoint `Simple_Lowercase_Mapping` matching DuckDB's `utf8proc_tolower`
/// (used by `ILIKE`): preserves `ς` vs `σ`, `ſ` vs `s`, `µ` vs `μ`, and maps `İ` (`U+0130`)
/// to `'i'` (`U+0069`) so `_` wildcard counts stay 1-to-1.
pub(crate) fn simple_lowercase_cow(s: &str) -> std::borrow::Cow<'_, str> {
    if s.is_ascii() {
        if !s.bytes().any(|b| b.is_ascii_uppercase()) {
            return std::borrow::Cow::Borrowed(s);
        }
        return std::borrow::Cow::Owned(s.to_ascii_lowercase());
    }
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        out.push(ch.to_lowercase().next().unwrap_or(ch));
    }
    std::borrow::Cow::Owned(out)
}

fn like_pattern_to_regex_with_flags(prefix: &str, pattern: &str) -> String {
    let mut regex = String::from(prefix);
    let mut prev_percent = false;
    for ch in pattern.chars() {
        match ch {
            '%' => {
                if !prev_percent {
                    regex.push_str(".*");
                    prev_percent = true;
                }
            }
            '_' => {
                regex.push('.');
                prev_percent = false;
            }
            // Escape regex special characters
            '.' | '^' | '$' | '*' | '+' | '?' | '(' | ')' | '[' | ']' | '{' | '}' | '|' | '\\' => {
                regex.push('\\');
                regex.push(ch);
                prev_percent = false;
            }
            _ => {
                regex.push(ch);
                prev_percent = false;
            }
        }
    }
    regex.push('$');
    regex
}

thread_local! {
    static LIKE_REGEX_CACHE: crate::functions::regexp::RegexLruCache = crate::functions::regexp::RegexLruCache::new(64);
}

pub(crate) fn with_like_regex<T>(pattern: &str, evaluate: impl FnOnce(&regex::Regex) -> T) -> Result<T, EvaluateError> {
    LIKE_REGEX_CACHE.with(|cache| {
        cache.with_compiled(
            pattern,
            |pat| {
                regex::Regex::new(&like_pattern_to_regex(pat))
                    .map_err(|_| EvaluateError::Expression(ExpressionError::TypeMismatch))
            },
            |re| Ok(evaluate(re)),
        )
    })
}

/// Whether a `HashJoin` must retain rows with `NULL`/`MISSING` equi-keys and evaluate `residual`
/// on candidate pairs whose equi-key conjunction is `UNKNOWN` (not `FALSE`) to preserve three-valued
/// `UNKNOWN AND err` error semantics.
///
/// Returns `false` whenever `residual` is absent, is statically error-free, or guards both sides
/// of every extracted equi-key with `IS NOT NULL` before the first potentially fallible conjunct.
pub(crate) fn hash_join_needs_absent_key_check(equi_keys: &[(PathExpr, PathExpr)], residual: Option<&Formula>) -> bool {
    let Some(residual) = residual else {
        return false;
    };
    if equi_keys.is_empty() {
        return false;
    }
    fn flatten<'a>(f: &'a Formula, out: &mut Vec<&'a Formula>) {
        match f {
            Formula::And(l, r) => {
                flatten(l, out);
                flatten(r, out);
            }
            other => out.push(other),
        }
    }
    let mut conjuncts = Vec::new();
    flatten(residual, &mut conjuncts);
    let Some(first_fallible) = conjuncts.iter().position(|c| !c.is_error_free()) else {
        return false;
    };
    let mut non_null: Vec<&PathExpr> = Vec::new();
    for c in &conjuncts[..first_fallible] {
        if matches!(c, Formula::Constant(false)) {
            return false;
        }
        if let Formula::IsNotNull(inner) = c {
            if let Expression::Variable(path) = inner.as_ref() {
                non_null.push(path);
            }
        }
    }
    !equi_keys
        .iter()
        .all(|(l, r)| non_null.contains(&l) && non_null.contains(&r))
}

/// Evaluate `s LIKE p` (`case_insensitive = false`) or `s ILIKE p` (`case_insensitive = true`).
pub(crate) fn eval_like_match(s: &str, p: &str, case_insensitive: bool) -> Result<bool, EvaluateError> {
    if !case_insensitive {
        if let Some(shape) = crate::execution::batch_predicate::LikeShape::of(p) {
            return Ok(shape.matches(s.as_bytes()));
        }
        return with_like_regex(p, |re| re.is_match(s));
    }
    if let Some(shape) = crate::execution::batch_predicate::LikeShape::of(p) {
        if let Some(matched) = shape.matches_ascii_ci(s.as_bytes()) {
            return Ok(matched);
        }
    }
    let lower_p = simple_lowercase_cow(p);
    let lower_s = simple_lowercase_cow(s);
    if let Some(shape) = crate::execution::batch_predicate::LikeShape::of(&lower_p) {
        return Ok(shape.matches(lower_s.as_bytes()));
    }
    with_like_regex(&lower_p, |re| re.is_match(&lower_s))
}

impl Formula {
    /// Whether this physical predicate is guaranteed never to raise a runtime evaluation error
    /// (mirroring `logical::optimizer::is_error_free_formula` and `Form.ErrorFree` in Lean).
    pub(crate) fn is_error_free(&self) -> bool {
        fn is_simple(expr: &Expression) -> bool {
            match expr {
                Expression::Constant(_) | Expression::Variable(_) => true,
                Expression::NullIf(value, null) => is_simple(value) && is_simple(null),
                _ => false,
            }
        }
        match self {
            Formula::Constant(_) | Formula::SlotGroupIs(_) => true,
            Formula::ExpressionPredicate(e)
                if matches!(e.as_ref(), Expression::Constant(Value::Null | Value::Missing)) =>
            {
                true
            }
            Formula::IsNull(e) | Formula::IsNotNull(e) | Formula::IsMissing(e) | Formula::IsNotMissing(e) => {
                is_simple(e)
            }
            Formula::Predicate(Relation::Equal | Relation::NotEqual, l, r, _) => is_simple(l) && is_simple(r),
            Formula::In(e, list) | Formula::NotIn(e, list) => is_simple(e) && list.iter().all(is_simple),
            Formula::InSet { expr, .. } => is_simple(expr),
            Formula::Not(inner) => inner.is_error_free(),
            Formula::And(l, r) | Formula::Or(l, r) => l.is_error_free() && r.is_error_free(),
            _ => false,
        }
    }
}

/// Collect every deduplicated [`PathExpr`] referenced by `formula` (recursing into expressions and
/// nested formulas) so row join operators can track per-path [`ValueSummary`] domains.
pub(crate) fn collect_formula_var_paths(formula: &Formula, out: &mut Vec<PathExpr>) {
    fn collect_expr(expr: &Expression, out: &mut Vec<PathExpr>) {
        match expr {
            Expression::Constant(_) | Expression::Subquery(_, _) => {}
            Expression::Variable(path) => {
                if !out.contains(path) {
                    out.push(path.clone());
                }
            }
            Expression::Logic(f) => collect_formula_var_paths(f, out),
            Expression::Function(_, args, _) => {
                for arg in args {
                    if let Named::Expression(e, _) = arg {
                        collect_expr(e, out);
                    }
                }
            }
            Expression::Branch(branches, else_expr) => {
                for (cond, then_expr) in branches {
                    collect_formula_var_paths(cond, out);
                    collect_expr(then_expr, out);
                }
                if let Some(e) = else_expr {
                    collect_expr(e, out);
                }
            }
            Expression::Cast(inner, _, _) => collect_expr(inner, out),
            Expression::Coalesce(exprs) => {
                for e in exprs {
                    collect_expr(e, out);
                }
            }
            Expression::NullIf(l, r) => {
                collect_expr(l, out);
                collect_expr(r, out);
            }
            Expression::SimpleCase {
                operand,
                branches,
                else_expr,
            } => {
                collect_expr(operand, out);
                for (w, t) in branches {
                    collect_expr(w, out);
                    collect_expr(t, out);
                }
                if let Some(e) = else_expr {
                    collect_expr(e, out);
                }
            }
        }
    }

    match formula {
        Formula::Constant(_) | Formula::SlotGroupIs(_) => {}
        Formula::And(l, r) | Formula::Or(l, r) => {
            collect_formula_var_paths(l, out);
            collect_formula_var_paths(r, out);
        }
        Formula::Not(inner) => collect_formula_var_paths(inner, out),
        Formula::Predicate(_, l, r, _)
        | Formula::Like(l, r, _)
        | Formula::NotLike(l, r, _)
        | Formula::ILike(l, r, _)
        | Formula::NotILike(l, r, _) => {
            collect_expr(l, out);
            collect_expr(r, out);
        }
        Formula::IsNull(e)
        | Formula::IsNotNull(e)
        | Formula::IsMissing(e)
        | Formula::IsNotMissing(e)
        | Formula::ExpressionPredicate(e)
        | Formula::InSet { expr: e, .. }
        | Formula::InSubquery(e, _, _)
        | Formula::NotInSubquery(e, _, _) => collect_expr(e, out),
        Formula::Between { expr, lower, upper, .. } => {
            collect_expr(expr, out);
            collect_expr(lower, out);
            collect_expr(upper, out);
        }
        Formula::In(e, list) | Formula::NotIn(e, list) => {
            collect_expr(e, out);
            for item in list {
                collect_expr(item, out);
            }
        }
        Formula::Exists { .. } => {}
    }
}

/// Sound check that `formula` cannot raise a runtime evaluation error on any row whose variable
/// values fall within the non-absent domains returned by `resolve_var`.
///
/// Covers ordered comparisons, `BETWEEN`, `LIKE`/`ILIKE`, `IN`, `CASE`, `COALESCE`, `NULLIF`,
/// safe `CAST`s, checked `i64`/float arithmetic via exact interval bounds, and pure built-in string
/// functions registered with trusted [`crate::functions::registry::BuiltinKernel`] tags.
pub(crate) fn formula_error_free_with_summaries(
    formula: &Formula,
    registry: &FunctionRegistry,
    resolve_var: &impl Fn(&PathExpr) -> Option<crate::execution::batch::value_type_mask::ValueSummary>,
) -> bool {
    use crate::execution::batch::value_type_mask::{self as vm, ValueSummary};
    use crate::functions::registry::BuiltinKernel;

    fn expr_summary(
        expr: &Expression,
        registry: &FunctionRegistry,
        resolve_var: &impl Fn(&PathExpr) -> Option<ValueSummary>,
    ) -> Option<ValueSummary> {
        match expr {
            Expression::Constant(v) => Some(ValueSummary::of_value(v)),
            Expression::Variable(path) => resolve_var(path),
            Expression::Logic(f) => {
                formula_error_free_with_summaries(f, registry, resolve_var).then_some(ValueSummary::of_mask(vm::BOOL))
            }
            Expression::Coalesce(exprs) => {
                let mut out = ValueSummary::EMPTY;
                for e in exprs {
                    out = out.union(expr_summary(e, registry, resolve_var)?);
                }
                Some(out)
            }
            Expression::NullIf(l, r) => {
                let ls = expr_summary(l, registry, resolve_var)?;
                let _ = expr_summary(r, registry, resolve_var)?;
                Some(ls)
            }
            Expression::Branch(branches, else_expr) => {
                let mut out = ValueSummary::EMPTY;
                for (cond, then_expr) in branches {
                    if !formula_error_free_with_summaries(cond, registry, resolve_var) {
                        return None;
                    }
                    out = out.union(expr_summary(then_expr, registry, resolve_var)?);
                }
                if let Some(e) = else_expr {
                    out = out.union(expr_summary(e, registry, resolve_var)?);
                }
                Some(out)
            }
            Expression::SimpleCase {
                operand,
                branches,
                else_expr,
            } => {
                let _ = expr_summary(operand, registry, resolve_var)?;
                let mut out = ValueSummary::EMPTY;
                for (when_expr, then_expr) in branches {
                    let _ = expr_summary(when_expr, registry, resolve_var)?;
                    out = out.union(expr_summary(then_expr, registry, resolve_var)?);
                }
                if let Some(e) = else_expr {
                    out = out.union(expr_summary(e, registry, resolve_var)?);
                }
                Some(out)
            }
            Expression::Cast(inner, cast_type, _) => {
                if let Expression::Constant(v) = inner.as_ref() {
                    return cast_value(v.clone(), cast_type)
                        .ok()
                        .map(|out| ValueSummary::of_value(&out));
                }
                let s = expr_summary(inner, registry, resolve_var)?;
                if s.mask == 0 {
                    return Some(ValueSummary::EMPTY);
                }
                match cast_type {
                    CastType::Varchar if s.mask & !vm::VARCHAR_CASTABLE == 0 => Some(ValueSummary::of_mask(vm::STR)),
                    CastType::Float if s.mask & !vm::NUM == 0 => Some(ValueSummary::of_mask(vm::FLOAT)),
                    CastType::Int if s.mask & !(vm::INT | vm::BOOL) == 0 => {
                        let mut out = if s.has_int() {
                            ValueSummary::int_range(s.int_min, s.int_max)
                        } else {
                            ValueSummary::EMPTY
                        };
                        if s.mask & vm::BOOL != 0 {
                            out = out.union(ValueSummary::int_range(0, 1));
                        }
                        Some(out)
                    }
                    CastType::Boolean if s.mask == vm::BOOL => Some(s),
                    CastType::Timestamp if s.mask == vm::DATETIME => Some(s),
                    _ => None,
                }
            }
            Expression::Function(name, args, _) => {
                let kernel = registry.builtin_kernel(name)?;
                let eval_arg = |arg: &Named| match arg {
                    Named::Expression(e, _) => expr_summary(e, registry, resolve_var),
                    _ => None,
                };
                match kernel {
                    BuiltinKernel::Plus
                    | BuiltinKernel::Minus
                    | BuiltinKernel::Times
                    | BuiltinKernel::Divide
                    | BuiltinKernel::Modulo => {
                        let [a, b] = args.as_slice() else { return None };
                        let ls = eval_arg(a)?;
                        let rs = eval_arg(b)?;
                        if (ls.mask & !vm::NUM != 0) || (rs.mask & !vm::NUM != 0) {
                            return None;
                        }
                        if ls.mask == 0 || rs.mask == 0 {
                            return Some(ValueSummary::EMPTY);
                        }
                        let mut out = ValueSummary::EMPTY;
                        if ls.has_float() || rs.has_float() {
                            out.mask |= vm::FLOAT;
                        }
                        if ls.has_int() && rs.has_int() {
                            let (lo, hi) = match kernel {
                                BuiltinKernel::Plus => {
                                    (ls.int_min.checked_add(rs.int_min)?, ls.int_max.checked_add(rs.int_max)?)
                                }
                                BuiltinKernel::Minus => {
                                    (ls.int_min.checked_sub(rs.int_max)?, ls.int_max.checked_sub(rs.int_min)?)
                                }
                                BuiltinKernel::Times => {
                                    let corners = [
                                        i128::from(ls.int_min) * i128::from(rs.int_min),
                                        i128::from(ls.int_min) * i128::from(rs.int_max),
                                        i128::from(ls.int_max) * i128::from(rs.int_min),
                                        i128::from(ls.int_max) * i128::from(rs.int_max),
                                    ];
                                    let lo = i64::try_from(*corners.iter().min().unwrap()).ok()?;
                                    let hi = i64::try_from(*corners.iter().max().unwrap()).ok()?;
                                    (lo, hi)
                                }
                                BuiltinKernel::Divide => {
                                    if ls.int_min == i64::MIN && rs.int_min <= -1 && rs.int_max >= -1 {
                                        return None;
                                    }
                                    if ls.int_min == i64::MIN {
                                        (i64::MIN, i64::MAX)
                                    } else {
                                        let max_abs = ls.int_min.abs().max(ls.int_max.abs());
                                        (-max_abs, max_abs)
                                    }
                                }
                                BuiltinKernel::Modulo => (ls.int_min.min(0), ls.int_max.max(0)),
                                _ => unreachable!(),
                            };
                            out = out.union(ValueSummary::int_range(lo, hi));
                        }
                        Some(out)
                    }
                    BuiltinKernel::Negate => {
                        let [a] = args.as_slice() else { return None };
                        let s = eval_arg(a)?;
                        if s.mask & !vm::NUM != 0 {
                            return None;
                        }
                        if s.mask == 0 {
                            return Some(ValueSummary::EMPTY);
                        }
                        let mut out = if s.has_float() {
                            ValueSummary::of_mask(vm::FLOAT)
                        } else {
                            ValueSummary::EMPTY
                        };
                        if s.has_int() {
                            if s.int_min == i64::MIN {
                                return None;
                            }
                            out = out.union(ValueSummary::int_range(-s.int_max, -s.int_min));
                        }
                        Some(out)
                    }
                    BuiltinKernel::UnaryPlus => {
                        let [a] = args.as_slice() else { return None };
                        let s = eval_arg(a)?;
                        (s.mask & !vm::NUM == 0).then_some(s)
                    }
                    BuiltinKernel::Abs => {
                        let [a] = args.as_slice() else { return None };
                        let s = eval_arg(a)?;
                        if s.mask & !vm::NUM != 0 {
                            return None;
                        }
                        if s.mask == 0 {
                            return Some(ValueSummary::EMPTY);
                        }
                        let mut out = if s.has_float() {
                            ValueSummary::of_mask(vm::FLOAT)
                        } else {
                            ValueSummary::EMPTY
                        };
                        if s.has_int() {
                            if s.int_min == i64::MIN {
                                return None;
                            }
                            let max_abs = s.int_min.abs().max(s.int_max.abs());
                            let min_abs = if s.int_min <= 0 && s.int_max >= 0 {
                                0
                            } else {
                                s.int_min.abs().min(s.int_max.abs())
                            };
                            out = out.union(ValueSummary::int_range(min_abs, max_abs));
                        }
                        Some(out)
                    }
                    BuiltinKernel::Floor | BuiltinKernel::Ceil => {
                        let [a] = args.as_slice() else { return None };
                        let s = eval_arg(a)?;
                        if s.mask == 0 || s.mask == vm::INT {
                            Some(s)
                        } else {
                            None
                        }
                    }
                    BuiltinKernel::Round => match args.as_slice() {
                        [a] => {
                            let s = eval_arg(a)?;
                            if s.mask == 0 || s.mask == vm::INT {
                                Some(s)
                            } else {
                                None
                            }
                        }
                        [a, Named::Expression(Expression::Constant(Value::Int(d)), _)] => {
                            let s = eval_arg(a)?;
                            if s.mask & !vm::NUM != 0 {
                                return None;
                            }
                            if s.mask == 0 {
                                return Some(ValueSummary::EMPTY);
                            }
                            let dec = i32::try_from(*d).ok()?;
                            let mut out = if s.has_float() {
                                ValueSummary::of_mask(vm::FLOAT)
                            } else {
                                ValueSummary::EMPTY
                            };
                            if s.has_int() {
                                let lo = crate::functions::arithmetic::round_i64_decimals(s.int_min, dec).ok()?;
                                let hi = crate::functions::arithmetic::round_i64_decimals(s.int_max, dec).ok()?;
                                out = out.union(ValueSummary::int_range(lo, hi));
                            }
                            Some(out)
                        }
                        _ => None,
                    },
                    BuiltinKernel::Lower
                    | BuiltinKernel::Upper
                    | BuiltinKernel::Trim
                    | BuiltinKernel::LTrim
                    | BuiltinKernel::RTrim => {
                        let [a] = args.as_slice() else { return None };
                        let s = eval_arg(a)?;
                        if s.mask & !vm::STR != 0 {
                            return None;
                        }
                        Some(if s.mask == 0 {
                            ValueSummary::EMPTY
                        } else {
                            ValueSummary::of_mask(vm::STR)
                        })
                    }
                    BuiltinKernel::Concat => {
                        let [a, b] = args.as_slice() else { return None };
                        let ls = eval_arg(a)?;
                        let rs = eval_arg(b)?;
                        if (ls.mask & !vm::STR != 0) || (rs.mask & !vm::STR != 0) {
                            return None;
                        }
                        Some(if ls.mask == 0 || rs.mask == 0 {
                            ValueSummary::EMPTY
                        } else {
                            ValueSummary::of_mask(vm::STR)
                        })
                    }
                    BuiltinKernel::Replace => {
                        let [a, b, c] = args.as_slice() else { return None };
                        let s0 = eval_arg(a)?;
                        let s1 = eval_arg(b)?;
                        let s2 = eval_arg(c)?;
                        if (s0.mask & !vm::STR != 0) || (s1.mask & !vm::STR != 0) || (s2.mask & !vm::STR != 0) {
                            return None;
                        }
                        Some(if s0.mask == 0 || s1.mask == 0 || s2.mask == 0 {
                            ValueSummary::EMPTY
                        } else {
                            ValueSummary::of_mask(vm::STR)
                        })
                    }
                    BuiltinKernel::StartsWith | BuiltinKernel::EndsWith => {
                        let [a, b] = args.as_slice() else { return None };
                        let ls = eval_arg(a)?;
                        let rs = eval_arg(b)?;
                        if (ls.mask & !vm::STR != 0) || (rs.mask & !vm::STR != 0) {
                            return None;
                        }
                        Some(if ls.mask == 0 || rs.mask == 0 {
                            ValueSummary::EMPTY
                        } else {
                            ValueSummary::of_mask(vm::BOOL)
                        })
                    }
                    BuiltinKernel::Position => {
                        let [a, b] = args.as_slice() else { return None };
                        let ls = eval_arg(a)?;
                        let rs = eval_arg(b)?;
                        if (ls.mask & !vm::STR != 0) || (rs.mask & !vm::STR != 0) {
                            return None;
                        }
                        Some(if ls.mask == 0 || rs.mask == 0 {
                            ValueSummary::EMPTY
                        } else {
                            ValueSummary::int_range(0, i64::MAX)
                        })
                    }
                    BuiltinKernel::CharLength => {
                        let [a] = args.as_slice() else { return None };
                        let s = eval_arg(a)?;
                        if s.mask & !vm::STR != 0 {
                            return None;
                        }
                        Some(if s.mask == 0 {
                            ValueSummary::EMPTY
                        } else {
                            ValueSummary::int_range(0, i64::MAX)
                        })
                    }
                    BuiltinKernel::Substring => match args.as_slice() {
                        [a, b] => {
                            let s0 = eval_arg(a)?;
                            let s1 = eval_arg(b)?;
                            if (s0.mask & !vm::STR != 0) || (s1.mask & !vm::INT != 0) {
                                return None;
                            }
                            Some(if s0.mask == 0 || s1.mask == 0 {
                                ValueSummary::EMPTY
                            } else {
                                ValueSummary::of_mask(vm::STR)
                            })
                        }
                        [a, b, c] => {
                            let s0 = eval_arg(a)?;
                            let s1 = eval_arg(b)?;
                            let s2 = eval_arg(c)?;
                            if (s0.mask & !vm::STR != 0) || (s1.mask & !vm::INT != 0) || (s2.mask & !vm::INT != 0) {
                                return None;
                            }
                            Some(if s0.mask == 0 || s1.mask == 0 || s2.mask == 0 {
                                ValueSummary::EMPTY
                            } else {
                                ValueSummary::of_mask(vm::STR)
                            })
                        }
                        _ => None,
                    },
                    _ => None,
                }
            }
            Expression::Subquery(_, _) => None,
        }
    }

    let like_safe = |expr: &Expression, pattern: &Expression, ci: bool| -> bool {
        let Some(es) = expr_summary(expr, registry, resolve_var) else {
            return false;
        };
        if es.mask & !vm::STR != 0 {
            return false;
        }
        match pattern {
            Expression::Constant(Value::Null | Value::Missing) => true,
            Expression::Constant(Value::String(pat)) => eval_like_match("", pat, ci).is_ok(),
            _ => false,
        }
    };

    match formula {
        Formula::Constant(_) | Formula::SlotGroupIs(_) => true,
        Formula::ExpressionPredicate(e) => expr_summary(e, registry, resolve_var).is_some(),
        Formula::IsNull(e) | Formula::IsNotNull(e) | Formula::IsMissing(e) | Formula::IsNotMissing(e) => {
            expr_summary(e, registry, resolve_var).is_some()
        }
        Formula::Predicate(Relation::Equal | Relation::NotEqual, l, r, _) => {
            expr_summary(l, registry, resolve_var).is_some() && expr_summary(r, registry, resolve_var).is_some()
        }
        Formula::Predicate(
            Relation::LessThan | Relation::LessEqual | Relation::MoreThan | Relation::GreaterEqual,
            l,
            r,
            _,
        ) => matches!(
            (
                expr_summary(l, registry, resolve_var),
                expr_summary(r, registry, resolve_var),
            ),
            (Some(ls), Some(rs)) if vm::is_order_compatible(ls.mask, rs.mask)
        ),
        Formula::Between { expr, lower, upper, .. } => matches!(
            (
                expr_summary(expr, registry, resolve_var),
                expr_summary(lower, registry, resolve_var),
                expr_summary(upper, registry, resolve_var),
            ),
            (Some(es), Some(ls), Some(us))
                if vm::is_order_compatible(es.mask, ls.mask) && vm::is_order_compatible(es.mask, us.mask)
        ),
        Formula::Like(e, p, _) | Formula::NotLike(e, p, _) => like_safe(e, p, false),
        Formula::ILike(e, p, _) | Formula::NotILike(e, p, _) => like_safe(e, p, true),
        Formula::In(e, list) | Formula::NotIn(e, list) => {
            expr_summary(e, registry, resolve_var).is_some()
                && list
                    .iter()
                    .all(|item| expr_summary(item, registry, resolve_var).is_some())
        }
        Formula::InSet { expr, .. } => expr_summary(expr, registry, resolve_var).is_some(),
        Formula::Not(inner) => formula_error_free_with_summaries(inner, registry, resolve_var),
        Formula::And(l, r) => {
            matches!(l.as_ref(), Formula::Constant(false))
                || (formula_error_free_with_summaries(l, registry, resolve_var)
                    && formula_error_free_with_summaries(r, registry, resolve_var))
        }
        Formula::Or(l, r) => {
            matches!(l.as_ref(), Formula::Constant(true))
                || (formula_error_free_with_summaries(l, registry, resolve_var)
                    && formula_error_free_with_summaries(r, registry, resolve_var))
        }
        Formula::InSubquery(..) | Formula::NotInSubquery(..) | Formula::Exists(..) => false,
    }
}

impl Formula {
    #[cfg(test)]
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
        self.evaluate_in_env(EvalEnv::new(variables, None, scope), registry)
    }

    pub(crate) fn evaluate_in_env(
        &self,
        env: EvalEnv<'_>,
        registry: &Arc<FunctionRegistry>,
    ) -> EvaluateResult<Option<bool>> {
        match self {
            Formula::And(left_formula, right_formula) => {
                let left = left_formula.evaluate_in_env(env, registry)?;
                // Three-valued AND: false dominates — short-circuit
                if left == Some(false) {
                    return Ok(Some(false));
                }
                let right = right_formula.evaluate_in_env(env, registry)?;
                match (left, right) {
                    (_, Some(false)) => Ok(Some(false)),
                    (Some(true), Some(true)) => Ok(Some(true)),
                    _ => Ok(None),
                }
            }
            Formula::Or(left_formula, right_formula) => {
                let left = left_formula.evaluate_in_env(env, registry)?;
                // Three-valued OR: true dominates — short-circuit
                if left == Some(true) {
                    return Ok(Some(true));
                }
                let right = right_formula.evaluate_in_env(env, registry)?;
                match (left, right) {
                    (_, Some(true)) => Ok(Some(true)),
                    (Some(false), Some(false)) => Ok(Some(false)),
                    _ => Ok(None),
                }
            }
            Formula::Not(child_formula) => {
                let child = child_formula.evaluate_in_env(env, registry)?;
                Ok(child.map(|b| !b))
            }
            Formula::Predicate(relation, left_formula, right_formula, position) => {
                let failed = |error: ExpressionError| error.at(*position);
                // Fast path: Variable op Constant — avoid expression_value overhead
                // by looking up the variable directly and comparing by reference.
                match (left_formula.as_ref(), right_formula.as_ref()) {
                    (Expression::Variable(pe), Expression::Constant(constant)) if pe.path_segments.len() == 1 => {
                        if let PathSegment::AttrName(ref name) = pe.path_segments[0] {
                            match env.named(name) {
                                Some(val) => return Ok(relation.compare_ref(val, constant).map_err(failed)?),
                                None => return Ok(None), // Missing
                            }
                        }
                    }
                    (Expression::Constant(constant), Expression::Variable(pe)) if pe.path_segments.len() == 1 => {
                        if let PathSegment::AttrName(ref name) = pe.path_segments[0] {
                            match env.named(name) {
                                Some(val) => return Ok(relation.compare_ref(constant, val).map_err(failed)?),
                                None => return Ok(None),
                            }
                        }
                    }
                    _ => {}
                }
                let result = relation.apply_in_env(env, left_formula, right_formula, registry);
                Ok(result.map_err(failed)?)
            }
            Formula::Constant(value) => Ok(Some(*value)),
            Formula::IsNull(expr) => {
                let val = expr.expression_value_in_env(env, registry)?;
                Ok(Some(matches!(val, Value::Null | Value::Missing)))
            }
            Formula::IsNotNull(expr) => {
                let val = expr.expression_value_in_env(env, registry)?;
                Ok(Some(!matches!(val, Value::Null | Value::Missing)))
            }
            Formula::IsMissing(expr) => {
                let val = expr.expression_value_in_env(env, registry)?;
                Ok(Some(val == Value::Missing))
            }
            Formula::IsNotMissing(expr) => {
                let val = expr.expression_value_in_env(env, registry)?;
                Ok(Some(val != Value::Missing))
            }
            Formula::SlotGroupIs(gid) => Ok(Some(env.slot_group == Some(*gid))),
            Formula::ExpressionPredicate(expr) => {
                let val = expr.expression_value_in_env(env, registry)?;
                match val {
                    Value::Boolean(b) => Ok(Some(b)),
                    Value::Null | Value::Missing => Ok(None),
                    _ => Ok(Some(true)), // non-null, non-missing values are truthy
                }
            }
            Formula::Like(expr, pattern_expr, position)
            | Formula::NotLike(expr, pattern_expr, position)
            | Formula::ILike(expr, pattern_expr, position)
            | Formula::NotILike(expr, pattern_expr, position) => {
                let negated = matches!(self, Formula::NotLike(..) | Formula::NotILike(..));
                let case_insensitive = matches!(self, Formula::ILike(..) | Formula::NotILike(..));
                let val = expr.expression_value_in_env(env, registry)?;
                let pattern = pattern_expr.expression_value_in_env(env, registry)?;
                match (&val, &pattern) {
                    (Value::Null, _) | (_, Value::Null) => Ok(None),
                    (Value::Missing, _) | (_, Value::Missing) => Ok(None),
                    (Value::String(s), Value::String(p)) => {
                        let matches = eval_like_match(s, p, case_insensitive).map_err(|error| error.at(*position))?;
                        Ok(Some(matches != negated))
                    }
                    _ => Err(ExpressionError::TypeMismatch.at(*position).into()),
                }
            }
            Formula::In(expr, list) => {
                let val = expr.expression_value_in_env(env, registry)?;
                match &val {
                    Value::Null | Value::Missing => Ok(None),
                    _ => {
                        let mut has_null = false;
                        for item_expr in list {
                            let item = item_expr.expression_value_in_env(env, registry)?;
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
                let val = expr.expression_value_in_env(env, registry)?;
                match &val {
                    Value::Null | Value::Missing => Ok(None),
                    _ => {
                        let mut has_null = false;
                        for item_expr in list {
                            let item = item_expr.expression_value_in_env(env, registry)?;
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
            Formula::InSet { expr, set, negated } => {
                let val = expr.expression_value_in_env(env, registry)?;
                Ok(set.probe_value(&val, *negated))
            }
            Formula::Between {
                expr,
                lower,
                upper,
                negated,
                position,
            } => {
                let failed = |error: ExpressionError| error.at(*position);
                let val = expr.expression_value_in_env(env, registry)?;
                let lo = lower.expression_value_in_env(env, registry)?;
                if !*negated {
                    let ge = Relation::GreaterEqual.compare_ref(&val, &lo).map_err(failed)?;
                    if ge == Some(false) {
                        return Ok(Some(false));
                    }
                    let hi = upper.expression_value_in_env(env, registry)?;
                    let le = Relation::LessEqual.compare_ref(&val, &hi).map_err(failed)?;
                    Ok(match (ge, le) {
                        (_, Some(false)) => Some(false),
                        (Some(true), Some(true)) => Some(true),
                        _ => None,
                    })
                } else {
                    let lt = Relation::LessThan.compare_ref(&val, &lo).map_err(failed)?;
                    if lt == Some(true) {
                        return Ok(Some(true));
                    }
                    let hi = upper.expression_value_in_env(env, registry)?;
                    let gt = Relation::MoreThan.compare_ref(&val, &hi).map_err(failed)?;
                    Ok(match (lt, gt) {
                        (_, Some(true)) => Some(true),
                        (Some(false), Some(false)) => Some(false),
                        _ => None,
                    })
                }
            }
            Formula::InSubquery(expr, subquery, position) | Formula::NotInSubquery(expr, subquery, position) => {
                let negated = matches!(self, Formula::NotInSubquery(..));
                let empty_vars = Variables::new();
                let mem = crate::execution::memory::MemoryTracker::default();
                let err_tracker = crate::execution::datasource::ErrorTracker::default();
                let set = crate::execution::semi_join::SemiJoinSet::build(
                    subquery,
                    *position,
                    &empty_vars,
                    registry,
                    1,
                    &mem,
                    &err_tracker,
                )
                .map_err(|err| match err {
                    CreateStreamError::Stream(inner) => match *inner {
                        StreamError::Expression(expr_err) => EvaluateError::Expression(expr_err),
                        _ => EvaluateError::Expression(ExpressionError::InvalidArguments),
                    },
                    _ => EvaluateError::Expression(ExpressionError::InvalidArguments),
                })?;
                let val = expr.expression_value_in_env(env, registry)?;
                Ok(set.probe_value(&val, negated))
            }
            Formula::Exists(subquery) => {
                let empty_vars = Variables::new();
                let mem = crate::execution::memory::MemoryTracker::default();
                let err_tracker = crate::execution::datasource::ErrorTracker::default();
                let exists = crate::execution::semi_join::SemiJoinSet::eval_exists(
                    subquery,
                    &empty_vars,
                    registry,
                    1,
                    &mem,
                    &err_tracker,
                )
                .map_err(|err| match err {
                    CreateStreamError::Stream(inner) => match *inner {
                        StreamError::Expression(expr_err) => EvaluateError::Expression(expr_err),
                        _ => EvaluateError::Expression(ExpressionError::InvalidArguments),
                    },
                    _ => EvaluateError::Expression(ExpressionError::InvalidArguments),
                })?;
                Ok(Some(exists))
            }
        }
    }

    /// Whether this reads constants and columns that are called `table.column` only, without a
    /// volatile function or a subquery. Adds the tables to `tables`.
    pub(crate) fn reads_columns_of(&self, registry: &FunctionRegistry, tables: &mut Vec<String>) -> bool {
        fn reads(expr: &Expression, registry: &FunctionRegistry, tables: &mut Vec<String>) -> bool {
            match expr {
                Expression::Constant(_) => true,
                Expression::Variable(path) => match path.path_segments.as_slice() {
                    [PathSegment::AttrName(table), _, ..] => {
                        if !tables.contains(table) {
                            tables.push(table.clone());
                        }
                        true
                    }
                    _ => false,
                },
                Expression::Cast(inner, _, _) => reads(inner, registry, tables),
                Expression::Function(name, args, _) => {
                    registry.volatility(name) == Some(Volatility::Immutable)
                        && args
                            .iter()
                            .all(|arg| matches!(arg, Named::Expression(expr, _) if reads(expr, registry, tables)))
                }
                _ => false,
            }
        }
        match self {
            Formula::Constant(_) => true,
            Formula::And(l, r) | Formula::Or(l, r) => {
                l.reads_columns_of(registry, tables) && r.reads_columns_of(registry, tables)
            }
            Formula::Not(inner) => inner.reads_columns_of(registry, tables),
            Formula::Predicate(_, l, r, _)
            | Formula::Like(l, r, _)
            | Formula::NotLike(l, r, _)
            | Formula::ILike(l, r, _)
            | Formula::NotILike(l, r, _) => reads(l, registry, tables) && reads(r, registry, tables),
            Formula::IsNull(expr)
            | Formula::IsNotNull(expr)
            | Formula::IsMissing(expr)
            | Formula::IsNotMissing(expr)
            | Formula::ExpressionPredicate(expr)
            | Formula::InSet { expr, .. } => reads(expr, registry, tables),
            Formula::In(expr, list) | Formula::NotIn(expr, list) => {
                reads(expr, registry, tables) && list.iter().all(|item| reads(item, registry, tables))
            }
            Formula::Between { expr, lower, upper, .. } => [expr, lower, upper]
                .into_iter()
                .all(|expr| reads(expr, registry, tables)),
            Formula::SlotGroupIs(_) | Formula::InSubquery(..) | Formula::NotInSubquery(..) | Formula::Exists(_) => {
                false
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
                // Left-to-right 3VL evaluation: `FALSE AND right` short-circuits, and
                // `left AND TRUE` evaluates `left` first; `left AND FALSE` must still
                // evaluate `left` so runtime errors in `left` are never dropped.
                match (&left, &right) {
                    (Formula::Constant(true), _) => right,
                    (_, Formula::Constant(true)) => left,
                    (Formula::Constant(false), _) => Formula::Constant(false),
                    _ => Formula::And(Box::new(left), Box::new(right)),
                }
            }
            Formula::Or(left, right) => {
                let left = left.fold_constants();
                let right = right.fold_constants();
                // Left-to-right 3VL evaluation: `TRUE OR right` short-circuits, and
                // `left OR FALSE` evaluates `left` first; `left OR TRUE` must still
                // evaluate `left` so runtime errors in `left` are never dropped.
                match (&left, &right) {
                    (Formula::Constant(true), _) => Formula::Constant(true),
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
            Formula::Predicate(ref rel, ref left, ref right, _) => {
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

    pub(crate) fn has_subquery_formula(&self) -> bool {
        match self {
            Formula::Constant(_) | Formula::SlotGroupIs(_) => false,
            Formula::And(l, r) | Formula::Or(l, r) => l.has_subquery_formula() || r.has_subquery_formula(),
            Formula::Not(inner) => inner.has_subquery_formula(),
            Formula::Predicate(_, l, r, _)
            | Formula::Like(l, r, _)
            | Formula::NotLike(l, r, _)
            | Formula::ILike(l, r, _)
            | Formula::NotILike(l, r, _) => l.has_subquery_formula() || r.has_subquery_formula(),
            Formula::IsNull(e)
            | Formula::IsNotNull(e)
            | Formula::IsMissing(e)
            | Formula::IsNotMissing(e)
            | Formula::ExpressionPredicate(e) => e.has_subquery_formula(),
            Formula::In(e, list) | Formula::NotIn(e, list) => {
                e.has_subquery_formula() || list.iter().any(Expression::has_subquery_formula)
            }
            Formula::InSet { expr, .. } => expr.has_subquery_formula(),
            Formula::Between { expr, lower, upper, .. } => {
                expr.has_subquery_formula() || lower.has_subquery_formula() || upper.has_subquery_formula()
            }
            Formula::InSubquery(_, _, _) | Formula::NotInSubquery(_, _, _) | Formula::Exists(_) => true,
        }
    }

    pub(crate) fn materialize_subqueries(
        &self,
        variables: &Variables,
        registry: &Arc<FunctionRegistry>,
        threads: usize,
        memory: &crate::execution::memory::MemoryTracker,
        error_tracker: &crate::execution::datasource::ErrorTracker,
    ) -> CreateStreamResult<Formula> {
        match self {
            Formula::Constant(b) => Ok(Formula::Constant(*b)),
            Formula::SlotGroupIs(gid) => Ok(Formula::SlotGroupIs(*gid)),
            Formula::And(l, r) => Ok(Formula::And(
                Box::new(l.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
                Box::new(r.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
            )),
            Formula::Or(l, r) => Ok(Formula::Or(
                Box::new(l.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
                Box::new(r.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
            )),
            Formula::Not(inner) => Ok(Formula::Not(Box::new(inner.materialize_subqueries(
                variables,
                registry,
                threads,
                memory,
                error_tracker,
            )?))),
            Formula::Predicate(rel, l, r, position) => Ok(Formula::Predicate(
                rel.clone(),
                Box::new(l.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
                Box::new(r.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
                *position,
            )),
            Formula::IsNull(e) => Ok(Formula::IsNull(Box::new(e.materialize_subqueries(
                variables,
                registry,
                threads,
                memory,
                error_tracker,
            )?))),
            Formula::IsNotNull(e) => Ok(Formula::IsNotNull(Box::new(e.materialize_subqueries(
                variables,
                registry,
                threads,
                memory,
                error_tracker,
            )?))),
            Formula::IsMissing(e) => Ok(Formula::IsMissing(Box::new(e.materialize_subqueries(
                variables,
                registry,
                threads,
                memory,
                error_tracker,
            )?))),
            Formula::IsNotMissing(e) => Ok(Formula::IsNotMissing(Box::new(e.materialize_subqueries(
                variables,
                registry,
                threads,
                memory,
                error_tracker,
            )?))),
            Formula::ExpressionPredicate(e) => Ok(Formula::ExpressionPredicate(Box::new(e.materialize_subqueries(
                variables,
                registry,
                threads,
                memory,
                error_tracker,
            )?))),
            Formula::Like(l, r, position) => Ok(Formula::Like(
                Box::new(l.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
                Box::new(r.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
                *position,
            )),
            Formula::NotLike(l, r, position) => Ok(Formula::NotLike(
                Box::new(l.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
                Box::new(r.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
                *position,
            )),
            Formula::ILike(l, r, position) => Ok(Formula::ILike(
                Box::new(l.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
                Box::new(r.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
                *position,
            )),
            Formula::NotILike(l, r, position) => Ok(Formula::NotILike(
                Box::new(l.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
                Box::new(r.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
                *position,
            )),
            Formula::In(e, list) => Ok(Formula::In(
                Box::new(e.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
                list.iter()
                    .map(|item| item.materialize_subqueries(variables, registry, threads, memory, error_tracker))
                    .collect::<CreateStreamResult<Vec<_>>>()?,
            )),
            Formula::NotIn(e, list) => Ok(Formula::NotIn(
                Box::new(e.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
                list.iter()
                    .map(|item| item.materialize_subqueries(variables, registry, threads, memory, error_tracker))
                    .collect::<CreateStreamResult<Vec<_>>>()?,
            )),
            Formula::InSet { expr, set, negated } => Ok(Formula::InSet {
                expr: Box::new(expr.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
                set: Arc::clone(set),
                negated: *negated,
            }),
            Formula::Between {
                expr,
                lower,
                upper,
                negated,
                position,
            } => Ok(Formula::Between {
                expr: Box::new(expr.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
                lower: Box::new(lower.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
                upper: Box::new(upper.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
                negated: *negated,
                position: *position,
            }),
            Formula::InSubquery(expr, subquery, position) => {
                let expr = expr.materialize_subqueries(variables, registry, threads, memory, error_tracker)?;
                let set = crate::execution::semi_join::SemiJoinSet::build(
                    subquery,
                    *position,
                    variables,
                    registry,
                    threads,
                    memory,
                    error_tracker,
                )?;
                Ok(Formula::InSet {
                    expr: Box::new(expr),
                    set,
                    negated: false,
                })
            }
            Formula::NotInSubquery(expr, subquery, position) => {
                let expr = expr.materialize_subqueries(variables, registry, threads, memory, error_tracker)?;
                let set = crate::execution::semi_join::SemiJoinSet::build(
                    subquery,
                    *position,
                    variables,
                    registry,
                    threads,
                    memory,
                    error_tracker,
                )?;
                Ok(Formula::InSet {
                    expr: Box::new(expr),
                    set,
                    negated: true,
                })
            }
            Formula::Exists(subquery) => {
                let exists = crate::execution::semi_join::SemiJoinSet::eval_exists(
                    subquery,
                    variables,
                    registry,
                    threads,
                    memory,
                    error_tracker,
                )?;
                Ok(Formula::Constant(exists))
            }
        }
    }
}

impl Expression {
    pub(crate) fn has_subquery_formula(&self) -> bool {
        match self {
            Expression::Subquery(_, _) => true,
            Expression::Constant(_) | Expression::Variable(_) => false,
            Expression::Logic(f) => f.has_subquery_formula(),
            Expression::Function(_, args, _) => args.iter().any(Named::has_subquery_formula),
            Expression::Branch(branches, else_expr) => {
                branches
                    .iter()
                    .any(|(f, e)| f.has_subquery_formula() || e.has_subquery_formula())
                    || else_expr.as_ref().is_some_and(|e| e.has_subquery_formula())
            }
            Expression::Cast(inner, _, _) => inner.has_subquery_formula(),
            Expression::Coalesce(exprs) => exprs.iter().any(Expression::has_subquery_formula),
            Expression::NullIf(l, r) => l.has_subquery_formula() || r.has_subquery_formula(),
            Expression::SimpleCase {
                operand,
                branches,
                else_expr,
            } => {
                operand.has_subquery_formula()
                    || branches
                        .iter()
                        .any(|(w, t)| w.has_subquery_formula() || t.has_subquery_formula())
                    || else_expr.as_ref().is_some_and(|e| e.has_subquery_formula())
            }
        }
    }

    pub(crate) fn materialize_subqueries(
        &self,
        variables: &Variables,
        registry: &Arc<FunctionRegistry>,
        threads: usize,
        memory: &crate::execution::memory::MemoryTracker,
        error_tracker: &crate::execution::datasource::ErrorTracker,
    ) -> CreateStreamResult<Expression> {
        match self {
            Expression::Constant(v) => Ok(Expression::Constant(v.clone())),
            Expression::Variable(p) => Ok(Expression::Variable(p.clone())),
            Expression::Subquery(node, position) => Ok(Expression::Constant(
                crate::execution::semi_join::SemiJoinSet::eval_scalar(
                    node,
                    *position,
                    variables,
                    registry,
                    threads,
                    memory,
                    error_tracker,
                )?,
            )),
            Expression::Logic(f) => Ok(Expression::Logic(Box::new(f.materialize_subqueries(
                variables,
                registry,
                threads,
                memory,
                error_tracker,
            )?))),
            Expression::Function(name, args, position) => Ok(Expression::Function(
                name.clone(),
                args.iter()
                    .map(|a| a.materialize_subqueries(variables, registry, threads, memory, error_tracker))
                    .collect::<CreateStreamResult<Vec<_>>>()?,
                *position,
            )),
            Expression::Branch(branches, else_expr) => {
                let mat_branches = branches
                    .iter()
                    .map(|(f, e)| {
                        Ok((
                            Box::new(f.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
                            Box::new(e.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
                        ))
                    })
                    .collect::<CreateStreamResult<Vec<_>>>()?;
                let mat_else = else_expr
                    .as_ref()
                    .map(|e| {
                        e.materialize_subqueries(variables, registry, threads, memory, error_tracker)
                            .map(Box::new)
                    })
                    .transpose()?;
                Ok(Expression::Branch(mat_branches, mat_else))
            }
            Expression::Cast(inner, ty, position) => Ok(Expression::Cast(
                Box::new(inner.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
                ty.clone(),
                *position,
            )),
            Expression::Coalesce(exprs) => Ok(Expression::Coalesce(
                exprs
                    .iter()
                    .map(|e| e.materialize_subqueries(variables, registry, threads, memory, error_tracker))
                    .collect::<CreateStreamResult<Vec<_>>>()?,
            )),
            Expression::NullIf(l, r) => Ok(Expression::NullIf(
                Box::new(l.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
                Box::new(r.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
            )),
            Expression::SimpleCase {
                operand,
                branches,
                else_expr,
            } => {
                let mat_operand =
                    Box::new(operand.materialize_subqueries(variables, registry, threads, memory, error_tracker)?);
                let mat_branches = branches
                    .iter()
                    .map(|(w, t)| {
                        Ok((
                            w.materialize_subqueries(variables, registry, threads, memory, error_tracker)?,
                            t.materialize_subqueries(variables, registry, threads, memory, error_tracker)?,
                        ))
                    })
                    .collect::<CreateStreamResult<Vec<_>>>()?;
                let mat_else = else_expr
                    .as_ref()
                    .map(|e| {
                        e.materialize_subqueries(variables, registry, threads, memory, error_tracker)
                            .map(Box::new)
                    })
                    .transpose()?;
                Ok(Expression::SimpleCase {
                    operand: mat_operand,
                    branches: mat_branches,
                    else_expr: mat_else,
                })
            }
        }
    }
}

impl Named {
    pub(crate) fn has_subquery_formula(&self) -> bool {
        match self {
            Named::Expression(e, _) | Named::Hidden(e, _) => e.has_subquery_formula(),
            Named::Star
            | Named::DropHidden(_)
            | Named::QualifiedStar(_)
            | Named::TagSlotGroup(_)
            | Named::CollapseSlots(_) => false,
        }
    }

    pub(crate) fn materialize_subqueries(
        &self,
        variables: &Variables,
        registry: &Arc<FunctionRegistry>,
        threads: usize,
        memory: &crate::execution::memory::MemoryTracker,
        error_tracker: &crate::execution::datasource::ErrorTracker,
    ) -> CreateStreamResult<Named> {
        match self {
            Named::Expression(e, name) => Ok(Named::Expression(
                e.materialize_subqueries(variables, registry, threads, memory, error_tracker)?,
                name.clone(),
            )),
            Named::Star => Ok(Named::Star),
            Named::Hidden(e, name) => Ok(Named::Hidden(
                e.materialize_subqueries(variables, registry, threads, memory, error_tracker)?,
                name.clone(),
            )),
            Named::DropHidden(names) => Ok(Named::DropHidden(names.clone())),
            Named::QualifiedStar(path) => Ok(Named::QualifiedStar(path.clone())),
            Named::TagSlotGroup(group_id) => Ok(Named::TagSlotGroup(*group_id)),
            Named::CollapseSlots(rules) => Ok(Named::CollapseSlots(rules.clone())),
        }
    }
}

impl NamedAggregate {
    fn has_subquery_formula(&self) -> bool {
        match &self.aggregate {
            Aggregate::Avg(_, n)
            | Aggregate::Count(_, n)
            | Aggregate::First(_, n)
            | Aggregate::Last(_, n)
            | Aggregate::Max(_, n)
            | Aggregate::Min(_, n)
            | Aggregate::Sum(_, n)
            | Aggregate::CountDistinct(_, n)
            | Aggregate::SumDistinct(_, n)
            | Aggregate::AvgDistinct(_, n)
            | Aggregate::ApproxCountDistinct(_, n)
            | Aggregate::GroupAs(_, n) => n.has_subquery_formula(),
            Aggregate::PercentileDisc(_, _) | Aggregate::ApproxPercentile(_, _) => false,
        }
    }

    fn materialize_subqueries(
        &self,
        variables: &Variables,
        registry: &Arc<FunctionRegistry>,
        threads: usize,
        memory: &crate::execution::memory::MemoryTracker,
        error_tracker: &crate::execution::datasource::ErrorTracker,
    ) -> CreateStreamResult<NamedAggregate> {
        let aggregate = match &self.aggregate {
            Aggregate::Avg(a, n) => Aggregate::Avg(
                a.clone(),
                n.materialize_subqueries(variables, registry, threads, memory, error_tracker)?,
            ),
            Aggregate::Count(a, n) => Aggregate::Count(
                a.clone(),
                n.materialize_subqueries(variables, registry, threads, memory, error_tracker)?,
            ),
            Aggregate::First(a, n) => Aggregate::First(
                a.clone(),
                n.materialize_subqueries(variables, registry, threads, memory, error_tracker)?,
            ),
            Aggregate::Last(a, n) => Aggregate::Last(
                a.clone(),
                n.materialize_subqueries(variables, registry, threads, memory, error_tracker)?,
            ),
            Aggregate::Max(a, n) => Aggregate::Max(
                a.clone(),
                n.materialize_subqueries(variables, registry, threads, memory, error_tracker)?,
            ),
            Aggregate::Min(a, n) => Aggregate::Min(
                a.clone(),
                n.materialize_subqueries(variables, registry, threads, memory, error_tracker)?,
            ),
            Aggregate::Sum(a, n) => Aggregate::Sum(
                a.clone(),
                n.materialize_subqueries(variables, registry, threads, memory, error_tracker)?,
            ),
            Aggregate::CountDistinct(a, n) => Aggregate::CountDistinct(
                a.clone(),
                n.materialize_subqueries(variables, registry, threads, memory, error_tracker)?,
            ),
            Aggregate::SumDistinct(a, n) => Aggregate::SumDistinct(
                a.clone(),
                n.materialize_subqueries(variables, registry, threads, memory, error_tracker)?,
            ),
            Aggregate::AvgDistinct(a, n) => Aggregate::AvgDistinct(
                a.clone(),
                n.materialize_subqueries(variables, registry, threads, memory, error_tracker)?,
            ),
            Aggregate::ApproxCountDistinct(a, n) => Aggregate::ApproxCountDistinct(
                a.clone(),
                n.materialize_subqueries(variables, registry, threads, memory, error_tracker)?,
            ),
            Aggregate::GroupAs(a, n) => Aggregate::GroupAs(
                a.clone(),
                n.materialize_subqueries(variables, registry, threads, memory, error_tracker)?,
            ),
            Aggregate::PercentileDisc(a, col) => Aggregate::PercentileDisc(a.clone(), col.clone()),
            Aggregate::ApproxPercentile(a, col) => Aggregate::ApproxPercentile(a.clone(), col.clone()),
        };
        Ok(NamedAggregate {
            aggregate,
            name_opt: self.name_opt.clone(),
            position: self.position,
        })
    }
}

impl Node {
    pub(crate) fn has_subquery_formula(&self) -> bool {
        match self {
            Node::DataSource(..) => false,
            Node::Limit(0, _) => false,
            Node::Limit(_, s)
            | Node::Offset(_, s)
            | Node::OrderBy(_, _, s)
            | Node::Distinct(s)
            | Node::Alias(_, _, _, s) => s.has_subquery_formula(),
            Node::Filter(s, f) => f.has_subquery_formula() || s.has_subquery_formula(),
            Node::Map(named_list, s) => named_list.iter().any(Named::has_subquery_formula) || s.has_subquery_formula(),
            Node::GroupBy(_, aggs, s) => {
                aggs.iter().any(NamedAggregate::has_subquery_formula) || s.has_subquery_formula()
            }
            Node::CrossJoin(l, r) | Node::Union(l, r, _) | Node::Intersect(l, r, _, _) | Node::Except(l, r, _, _) => {
                l.has_subquery_formula() || r.has_subquery_formula()
            }
            Node::LeftJoin(l, r, cond) | Node::RightJoin(l, r, cond) | Node::FullJoin(l, r, cond) => {
                cond.has_subquery_formula() || l.has_subquery_formula() || r.has_subquery_formula()
            }
            Node::HashJoin {
                left, right, residual, ..
            } => {
                residual.as_ref().is_some_and(|f| f.has_subquery_formula())
                    || left.has_subquery_formula()
                    || right.has_subquery_formula()
            }
            Node::Unnest { condition, source, .. } => {
                condition.as_ref().is_some_and(|f| f.has_subquery_formula()) || source.has_subquery_formula()
            }
        }
    }

    pub(crate) fn materialize_subqueries(
        &self,
        variables: &Variables,
        registry: &Arc<FunctionRegistry>,
        threads: usize,
        memory: &crate::execution::memory::MemoryTracker,
        error_tracker: &crate::execution::datasource::ErrorTracker,
    ) -> CreateStreamResult<Node> {
        match self {
            Node::DataSource(..) => Ok(self.clone()),
            Node::Limit(0, _) => Ok(self.clone()),
            Node::Limit(n, s) => Ok(Node::Limit(
                *n,
                Box::new(s.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
            )),
            Node::Offset(n, s) => Ok(Node::Offset(
                *n,
                Box::new(s.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
            )),
            Node::OrderBy(cols, ords, s) => Ok(Node::OrderBy(
                cols.clone(),
                ords.clone(),
                Box::new(s.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
            )),
            Node::Distinct(s) => Ok(Node::Distinct(Box::new(s.materialize_subqueries(
                variables,
                registry,
                threads,
                memory,
                error_tracker,
            )?))),
            Node::Alias(alias, preserve_bare, allow_bare_alias, s) => Ok(Node::Alias(
                alias.clone(),
                *preserve_bare,
                *allow_bare_alias,
                Box::new(s.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
            )),
            Node::Unnest {
                path,
                alias,
                idx_name,
                left_outer,
                condition,
                source,
            } => Ok(Node::Unnest {
                path: path.clone(),
                alias: alias.clone(),
                idx_name: idx_name.clone(),
                left_outer: *left_outer,
                condition: condition
                    .as_ref()
                    .map(|c| {
                        c.materialize_subqueries(variables, registry, threads, memory, error_tracker)
                            .map(Box::new)
                    })
                    .transpose()?,
                source: Box::new(source.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
            }),
            Node::Filter(s, f) => Ok(Node::Filter(
                Box::new(s.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
                Box::new(f.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
            )),
            Node::Map(named_list, s) => Ok(Node::Map(
                named_list
                    .iter()
                    .map(|n| n.materialize_subqueries(variables, registry, threads, memory, error_tracker))
                    .collect::<CreateStreamResult<Vec<_>>>()?,
                Box::new(s.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
            )),
            Node::GroupBy(keys, aggs, s) => Ok(Node::GroupBy(
                keys.clone(),
                aggs.iter()
                    .map(|a| a.materialize_subqueries(variables, registry, threads, memory, error_tracker))
                    .collect::<CreateStreamResult<Vec<_>>>()?,
                Box::new(s.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
            )),
            Node::CrossJoin(l, r) => Ok(Node::CrossJoin(
                Box::new(l.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
                Box::new(r.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
            )),
            Node::LeftJoin(l, r, cond) => Ok(Node::LeftJoin(
                Box::new(l.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
                Box::new(r.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
                Box::new(cond.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
            )),
            Node::RightJoin(l, r, cond) => Ok(Node::RightJoin(
                Box::new(l.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
                Box::new(r.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
                Box::new(cond.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
            )),
            Node::FullJoin(l, r, cond) => Ok(Node::FullJoin(
                Box::new(l.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
                Box::new(r.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
                Box::new(cond.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
            )),
            Node::HashJoin {
                left,
                right,
                equi_keys,
                residual,
                join_type,
            } => Ok(Node::HashJoin {
                left: Box::new(left.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
                right: Box::new(right.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
                equi_keys: equi_keys.clone(),
                residual: residual
                    .as_ref()
                    .map(|f| {
                        f.materialize_subqueries(variables, registry, threads, memory, error_tracker)
                            .map(Box::new)
                    })
                    .transpose()?,
                join_type: *join_type,
            }),
            Node::Union(l, r, align) => Ok(Node::Union(
                Box::new(l.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
                Box::new(r.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
                align.clone(),
            )),
            Node::Intersect(l, r, all, align) => Ok(Node::Intersect(
                Box::new(l.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
                Box::new(r.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
                *all,
                align.clone(),
            )),
            Node::Except(l, r, all, align) => Ok(Node::Except(
                Box::new(l.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
                Box::new(r.materialize_subqueries(variables, registry, threads, memory, error_tracker)?),
                *all,
                align.clone(),
            )),
        }
    }
}
