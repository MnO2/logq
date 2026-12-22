//! Typed column kernels for computed projections.
//!
//! A projection is specified row by row (`BatchExpressionOperator`): for each active row in
//! order, the SELECT-list expressions are evaluated left to right, each depth first, and the
//! first evaluation that fails ends the batch — the rows before that row are passed on, then
//! its error is raised. A kernel evaluates one bound expression over a whole batch instead,
//! reading and writing typed columns, and has to be indistinguishable from that.
//!
//! **Values.** A kernel exists only where the operand columns' types determine the result
//! column. [`BoundExpression::evaluate_column`] returns `None` for everything else — a nested
//! path, a function without a [`BuiltinKernel`] tag, a `Mixed` operand, a type error — and
//! the caller evaluates that expression row by row as before. Kernels are pure, so giving up
//! after part of an expression was evaluated has no effect.
//!
//! **Errors.** A [`Frontier`] carries the first failing row found so far. Subexpressions are
//! evaluated in the row evaluator's order, each over the rows before the frontier, and a
//! kernel that finds a failing row moves the frontier there. Whatever is evaluated afterwards
//! only looks at earlier rows, so the frontier ends on the first row that fails, holding the
//! error of the first subexpression that fails on that row: the pair the row evaluator stops
//! at. A function's kernel reports only which row fails: the error is the one the function
//! itself raises on that row's arguments, which names the call.
//! `lean/Logq/Kernel.lean` proves this (`frontier_eq_rowMajor`), and that the conditions
//! (`truthColumn_spec`), `CASE` on selection masks (`caseColumn_spec`) and the checked `Int64`
//! kernel (`arithColumn_spec`) keep it. The other kernels are tested against the bound row
//! evaluator on every value kind (the tests of this module).

use crate::common::position::Position;
use crate::common::types::{Value, Variables};
use crate::execution::batch::{BatchToRowAdapter, ColumnBatch, ColumnScope, TypedColumn};
use crate::execution::batch_expression::{BoundExpression, BoundFormula};
use crate::execution::types::{ExpressionError, Formula};
use crate::functions::FunctionRegistry;
use crate::functions::registry::BuiltinKernel;
use crate::simd::bitmap::Bitmap;
use std::borrow::Cow;
use std::sync::Arc;

mod arithmetic;
mod case;
mod cast;
mod datetime;
mod string;

use arithmetic::{arithmetic, math_unary, round_2arg};
use case::merge_branches;
use cast::cast;
#[cfg(test)]
use cast::push_i64;
use datetime::{
    date_add_column, date_component_column, date_diff_column, date_part_column, date_trunc_column, time_bucket_column,
};
use string::{
    char_length_column, concat_strings, lowercase_into, map_strings, position_column, regexp_like_column, replace_into,
    starts_or_ends_with_column, substring_into, trim_into, uppercase_into,
};
/// What a kernel reads: the input batch of the projection and the context its formulas are
/// evaluated in.
pub(crate) struct KernelInput<'a> {
    pub(crate) batch: &'a ColumnBatch,
    pub(crate) scopes: &'a [ColumnScope],
    pub(crate) variables: &'a Variables,
    pub(crate) registry: &'a Arc<FunctionRegistry>,
}

/// The first failure found so far while evaluating a batch: rows from `limit` on are dead,
/// because row `limit` fails (with `error`) or because the caller already knows of a failure
/// there.
pub(crate) struct Frontier {
    limit: usize,
    error: Option<ExpressionError>,
}

impl Frontier {
    /// No failure yet among the rows before `limit`.
    pub(crate) fn new(limit: usize) -> Self {
        Self { limit, error: None }
    }

    /// Rows from here on need no value and must raise no error.
    pub(crate) fn limit(&self) -> usize {
        self.limit
    }

    /// Row `row`, before the frontier, fails with `error`.
    pub(super) fn fail(&mut self, row: usize, error: ExpressionError) {
        debug_assert!(row < self.limit);
        self.limit = row;
        self.error = Some(error);
    }

    /// The operation at `position` ran on the rows before `evaluated`. If it moved the frontier, the
    /// error is its own.
    fn place(&mut self, evaluated: usize, position: Position) {
        if self.limit < evaluated {
            self.error = self.error.take().map(|error| error.at(position));
        }
    }

    /// The failing row and its error, if evaluation found one before the initial limit.
    pub(crate) fn into_failure(self) -> Option<(usize, ExpressionError)> {
        self.error.map(|error| (self.limit, error))
    }
}

/// The value of a subexpression on every row of a batch.
pub(crate) enum Operand<'a> {
    /// The same value on every row: a literal, or a function of literals.
    Scalar(Value),
    /// One cell per row. Cells of rows that are inactive or past the frontier are unspecified.
    Column(Cow<'a, TypedColumn>),
}

impl Operand<'_> {
    /// This operand's value on `row`, which must be active and before the frontier.
    fn value(&self, row: usize) -> Value {
        match self {
            Operand::Scalar(value) => value.clone(),
            Operand::Column(column) => BatchToRowAdapter::extract_value(column, row),
        }
    }

    /// The output column of a projection: this operand on the active rows, MISSING elsewhere
    /// (what the row evaluator leaves in the rows it does not evaluate).
    pub(crate) fn into_output(self, len: usize, active: &Bitmap) -> TypedColumn {
        match self {
            Operand::Scalar(value) => crate::execution::json_batch_scan::typed_column(
                (0..len)
                    .map(|row| {
                        if active.is_set(row) {
                            value.clone()
                        } else {
                            Value::Missing
                        }
                    })
                    .collect(),
            ),
            Operand::Column(column) => {
                let mut column = column.into_owned();
                let (TypedColumn::Int64 { missing, .. }
                | TypedColumn::Float64 { missing, .. }
                | TypedColumn::Boolean { missing, .. }
                | TypedColumn::Utf8 { missing, .. }
                | TypedColumn::DictUtf8 { missing, .. }
                | TypedColumn::DateTime { missing, .. }
                | TypedColumn::Mixed { missing, .. }) = &mut column;
                missing.and_inplace(active);
                column
            }
        }
    }
}

/// The first row before `limit` that is set in `rows`.
pub(super) fn first_set_below(rows: &Bitmap, limit: usize) -> Option<usize> {
    for (index, &word) in rows.words.iter().enumerate() {
        if word != 0 {
            let row = index * 64 + word.trailing_zeros() as usize;
            return (row < limit).then_some(row);
        }
        if (index + 1) * 64 >= limit {
            break;
        }
    }
    None
}

/// `rows` without the rows from `limit` on.
pub(super) fn rows_before(rows: &Bitmap, limit: usize) -> Bitmap {
    let mut rows = rows.clone();
    let word = limit / 64;
    if word < rows.words.len() {
        rows.words[word] &= (1u64 << (limit % 64)) - 1;
        rows.words[word + 1..].fill(0);
    }
    rows
}

/// The rows set in `rows`, in ascending order.
pub(super) fn set_rows(rows: &Bitmap) -> impl Iterator<Item = usize> + '_ {
    rows.words.iter().enumerate().flat_map(|(index, &word)| {
        let mut word = word;
        std::iter::from_fn(move || {
            (word != 0).then(|| {
                let bit = word.trailing_zeros() as usize;
                word &= word - 1;
                index * 64 + bit
            })
        })
    })
}

/// The TRUE rows and the UNKNOWN rows of a formula among the `active` rows before the
/// frontier; the other such rows are FALSE.
///
/// The bitmap evaluator of WHERE (`batch_predicate`, `evalB_spec` in `lean/Logq/Formula.lean`)
/// gives the row evaluator's truth of every row whenever no row fails. When a row fails it does
/// not say which is first, so the formula is evaluated again row by row up to the first row
/// that fails, which moves the frontier there with that row's error (`truthColumn_spec` in
/// `lean/Logq/Kernel.lean`).
fn truth(
    bound: &mut BoundFormula,
    formula: &Formula,
    input: &KernelInput<'_>,
    active: &Bitmap,
    frontier: &mut Frontier,
) -> (Bitmap, Bitmap) {
    let rows = rows_before(active, frontier.limit());
    if let Ok(truth) = crate::execution::batch_predicate::evaluate_batch_truth(
        formula,
        input.batch,
        input.scopes,
        input.variables,
        input.registry,
        &rows,
    ) {
        return truth;
    }
    let mut yes = Bitmap::all_unset(input.batch.len);
    let mut unknown = Bitmap::all_unset(input.batch.len);
    for row in set_rows(&rows) {
        match bound.evaluate(input.batch, row) {
            Ok(Some(true)) => yes.set(row),
            Ok(Some(false)) => {}
            Ok(None) => unknown.set(row),
            Err(error) => {
                frontier.fail(row, error.into());
                break;
            }
        }
    }
    (yes, unknown)
}

impl BoundExpression {
    /// Whether every node of this expression is of a kind that has a kernel, so that
    /// [`Self::evaluate_column`] can decline only because of a batch's column types. An
    /// expression that contains a function without a kernel or a nested path is not worth
    /// starting on: the kernels of its other operands would run and be thrown away.
    pub(crate) fn has_kernel_shape(&self) -> bool {
        match self {
            Self::Constant(_) | Self::Logic(..) => true,
            Self::Column { resolved, path } => resolved.is_direct(path),
            Self::Function {
                function, arguments, ..
            } => {
                function.as_ref().is_some_and(|function| function.kernel().is_some())
                    && arguments.iter().all(Self::has_kernel_shape)
            }
            Self::Cast(inner, _, _) => inner.has_kernel_shape(),
            Self::Branch(branches, otherwise) => {
                branches.iter().all(|branch| branch.value.has_kernel_shape())
                    && otherwise.as_ref().is_none_or(|value| value.has_kernel_shape())
            }
            Self::Coalesce(exprs) => exprs.iter().all(Self::has_kernel_shape),
            Self::NullIf(left, right) => left.has_kernel_shape() && right.has_kernel_shape(),
            Self::SimpleCase { .. } => false,
        }
    }

    /// This expression over the `active` rows of the batch that lie before the frontier, or
    /// `None` when it has no kernel for these columns.
    ///
    /// `active` must be a subset of the batch's selection. A row of `active` that fails moves
    /// the frontier (see the module documentation); rows outside `active` raise nothing.
    pub(crate) fn evaluate_column<'a>(
        &mut self,
        input: &KernelInput<'a>,
        active: &Bitmap,
        frontier: &mut Frontier,
    ) -> Option<Operand<'a>> {
        let len = input.batch.len;
        match self {
            Self::Constant(value) => Some(Operand::Scalar(value.clone())),
            Self::Column { resolved, path } if resolved.is_direct(path) => {
                Some(Operand::Column(Cow::Borrowed(&input.batch.columns[resolved.index])))
            }
            Self::Function {
                function: Some(function),
                arguments,
                position,
                ..
            } => {
                let kernel = function.kernel()?;
                let mut operands = Vec::with_capacity(arguments.len());
                for argument in arguments.iter_mut() {
                    operands.push(argument.evaluate_column(input, active, frontier)?);
                }
                if operands.iter().all(|operand| matches!(operand, Operand::Scalar(_))) {
                    // The same call on every row: its error is the first evaluated row's.
                    let values: Vec<Value> = operands
                        .into_iter()
                        .map(|operand| match operand {
                            Operand::Scalar(value) => value,
                            Operand::Column(_) => unreachable!("all operands are scalars"),
                        })
                        .collect();
                    return Some(Operand::Scalar(match function.evaluate(&values) {
                        Ok(value) => value,
                        Err(error) => {
                            if let Some(row) = first_set_below(active, frontier.limit()) {
                                frontier.fail(row, error.at(*position));
                            }
                            Value::Null
                        }
                    }));
                }
                let evaluated = frontier.limit();
                let column = match kernel {
                    BuiltinKernel::Lower | BuiltinKernel::Upper => {
                        let [Operand::Column(column)] = operands.as_slice() else {
                            return None;
                        };
                        let transform = if kernel == BuiltinKernel::Lower {
                            lowercase_into
                        } else {
                            uppercase_into
                        };
                        map_strings(column, len, active, transform)?
                    }
                    BuiltinKernel::SplitPart => {
                        let [
                            Operand::Column(column),
                            Operand::Scalar(Value::String(delimiter)),
                            Operand::Scalar(Value::Int(index)),
                        ] = operands.as_slice()
                        else {
                            return None;
                        };
                        match usize::try_from(index.saturating_sub(1)) {
                            // `split_part(s, d, n)` is empty for `n <= 0`.
                            Err(_) => map_strings(column, len, active, |_, _| {})?,
                            Ok(part) => {
                                let mut chars = delimiter.chars();
                                // A one-character pattern is searched with memchr; the
                                // parts are those of the equal string pattern.
                                let single = match (chars.next(), chars.next()) {
                                    (Some(character), None) => Some(character),
                                    _ => None,
                                };
                                map_strings(column, len, active, |bytes, out| {
                                    let text = String::from_utf8_lossy(bytes);
                                    let found = match single {
                                        Some(character) => text.split(character).nth(part),
                                        None => text.split(delimiter.as_str()).nth(part),
                                    };
                                    out.extend_from_slice(found.unwrap_or("").as_bytes());
                                })?
                            }
                        }
                    }
                    BuiltinKernel::Plus
                    | BuiltinKernel::Minus
                    | BuiltinKernel::Times
                    | BuiltinKernel::Divide
                    | BuiltinKernel::Modulo => {
                        let [left, right] = operands.as_slice() else {
                            return None;
                        };
                        arithmetic(kernel, left, right, len, active, frontier)?
                    }
                    BuiltinKernel::Negate | BuiltinKernel::UnaryPlus => {
                        let [operand] = operands.as_slice() else {
                            return None;
                        };
                        arithmetic::unary_arithmetic(kernel, operand, len, active, frontier)?
                    }
                    BuiltinKernel::Trim | BuiltinKernel::LTrim | BuiltinKernel::RTrim => {
                        let [Operand::Column(column)] = operands.as_slice() else {
                            return None;
                        };
                        map_strings(column, len, active, |bytes, out| trim_into(kernel, bytes, out))?
                    }
                    BuiltinKernel::Substring => {
                        let (column, start, length) = match operands.as_slice() {
                            [Operand::Column(column), Operand::Scalar(Value::Int(start))] => (column, *start, None),
                            [
                                Operand::Column(column),
                                Operand::Scalar(Value::Int(start)),
                                Operand::Scalar(Value::Int(length)),
                            ] => (column, *start, Some(*length)),
                            _ => return None,
                        };
                        map_strings(column, len, active, |bytes, out| {
                            substring_into(bytes, start, length, out)
                        })?
                    }
                    BuiltinKernel::CharLength => {
                        let [Operand::Column(column)] = operands.as_slice() else {
                            return None;
                        };
                        char_length_column(column, len, active)?
                    }
                    BuiltinKernel::StartsWith | BuiltinKernel::EndsWith => {
                        let [Operand::Column(column), Operand::Scalar(Value::String(needle))] = operands.as_slice()
                        else {
                            return None;
                        };
                        starts_or_ends_with_column(
                            column,
                            needle.as_str(),
                            kernel == BuiltinKernel::StartsWith,
                            len,
                            active,
                        )?
                    }
                    BuiltinKernel::Position => {
                        let [Operand::Column(column), Operand::Scalar(Value::String(needle))] = operands.as_slice()
                        else {
                            return None;
                        };
                        position_column(column, needle.as_str(), len, active)?
                    }
                    BuiltinKernel::Replace => {
                        let [
                            Operand::Column(column),
                            Operand::Scalar(Value::String(search)),
                            Operand::Scalar(Value::String(replacement)),
                        ] = operands.as_slice()
                        else {
                            return None;
                        };
                        let finder = (!search.is_empty()).then(|| memchr::memmem::Finder::new(search.as_bytes()));
                        map_strings(column, len, active, |bytes, out| {
                            replace_into(bytes, search.as_str(), finder.as_ref(), replacement.as_str(), out)
                        })?
                    }
                    BuiltinKernel::RegexpLike => {
                        let [Operand::Column(column), Operand::Scalar(Value::String(pattern))] = operands.as_slice()
                        else {
                            return None;
                        };
                        regexp_like_column(column, pattern.as_str(), len, active, frontier)?
                    }
                    BuiltinKernel::Abs | BuiltinKernel::Floor | BuiltinKernel::Ceil => {
                        let [operand] = operands.as_slice() else {
                            return None;
                        };
                        math_unary(kernel, operand, len, active, frontier)?
                    }
                    BuiltinKernel::Round => match operands.as_slice() {
                        [operand] => math_unary(kernel, operand, len, active, frontier)?,
                        [operand, decimals] => round_2arg(operand, decimals, len, active, frontier)?,
                        _ => return None,
                    },
                    BuiltinKernel::Concat => {
                        let [left, right] = operands.as_slice() else {
                            return None;
                        };
                        concat_strings(left, right, len, active)?
                    }
                    BuiltinKernel::DatePart => {
                        let [Operand::Scalar(Value::String(unit)), Operand::Column(column)] = operands.as_slice()
                        else {
                            return None;
                        };
                        date_part_column(unit.as_str(), column, len, active, frontier)?
                    }
                    BuiltinKernel::TimeBucket => {
                        let [Operand::Scalar(Value::String(interval)), Operand::Column(column)] = operands.as_slice()
                        else {
                            return None;
                        };
                        time_bucket_column(interval.as_str(), column, len, active, frontier)?
                    }
                    BuiltinKernel::DateTrunc => {
                        let [Operand::Scalar(Value::String(unit)), Operand::Column(column)] = operands.as_slice()
                        else {
                            return None;
                        };
                        date_trunc_column(unit.as_str(), column, len, active, frontier)?
                    }
                    BuiltinKernel::DateAdd => {
                        let [
                            Operand::Scalar(Value::String(unit)),
                            Operand::Scalar(Value::Int(amount)),
                            Operand::Column(column),
                        ] = operands.as_slice()
                        else {
                            return None;
                        };
                        date_add_column(unit.as_str(), *amount, column, len, active, frontier)?
                    }
                    BuiltinKernel::DateDiff => {
                        let [Operand::Scalar(Value::String(unit)), start_op, end_op] = operands.as_slice() else {
                            return None;
                        };
                        date_diff_column(unit.as_str(), start_op, end_op, len, active, frontier)?
                    }
                    BuiltinKernel::Year
                    | BuiltinKernel::Month
                    | BuiltinKernel::Day
                    | BuiltinKernel::Hour
                    | BuiltinKernel::Minute
                    | BuiltinKernel::Second => {
                        let [Operand::Column(column)] = operands.as_slice() else {
                            return None;
                        };
                        date_component_column(kernel, column, len, active, frontier)?
                    }
                };
                if frontier.limit() < evaluated {
                    let row = frontier.limit();
                    let values: Vec<Value> = operands.iter().map(|operand| operand.value(row)).collect();
                    let error = function.evaluate(&values).err();
                    debug_assert!(error.is_some(), "{kernel:?} fails on {values:?}, its function does not");
                    frontier.error = error.or(frontier.error.take());
                    frontier.place(evaluated, *position);
                }
                Some(Operand::Column(Cow::Owned(column)))
            }
            Self::Cast(inner, kind, position) => {
                let operand = inner.evaluate_column(input, active, frontier)?;
                let evaluated = frontier.limit();
                let column = cast(operand, kind, len, active, frontier);
                frontier.place(evaluated, *position);
                column
            }
            // `CASE`: each condition is evaluated on the rows no earlier branch took, and each
            // value on the rows its condition is TRUE for, so a condition or a value fails
            // only for rows the row evaluator evaluates it on (`caseColumn_spec`).
            Self::Branch(branches, otherwise) => {
                let mut remaining = rows_before(active, frontier.limit());
                let mut pieces = Vec::new();
                for branch in branches.iter_mut() {
                    if !remaining.any() {
                        break;
                    }
                    let (yes, _) = truth(&mut branch.condition, &branch.formula, input, &remaining, frontier);
                    // A condition that fails leaves its row and the rows after it dead.
                    let taken = rows_before(&yes, frontier.limit());
                    remaining = rows_before(&remaining.and(&taken.not(len)), frontier.limit());
                    if taken.any() {
                        let value = branch.value.evaluate_column(input, &taken, frontier)?;
                        pieces.push((taken, value));
                    }
                }
                let rest = rows_before(&remaining, frontier.limit());
                if rest.any() {
                    let value = match otherwise {
                        Some(value) => value.evaluate_column(input, &rest, frontier)?,
                        None => Operand::Scalar(Value::Null),
                    };
                    pieces.push((rest, value));
                }
                merge_branches(pieces, len)
            }
            Self::Coalesce(exprs) => {
                if exprs.is_empty() {
                    return Some(Operand::Scalar(Value::Null));
                }
                let mut remaining = rows_before(active, frontier.limit());
                let mut pieces = Vec::new();
                let last_idx = exprs.len() - 1;
                for (idx, expr) in exprs.iter_mut().enumerate() {
                    if !remaining.any() {
                        break;
                    }
                    let operand = expr.evaluate_column(input, &remaining, frontier)?;
                    let alive = rows_before(&remaining, frontier.limit());
                    if !alive.any() {
                        break;
                    }
                    if idx == last_idx {
                        pieces.push((alive, operand));
                        break;
                    }
                    let present = match &operand {
                        Operand::Scalar(Value::Null | Value::Missing) => Bitmap::all_unset(len),
                        Operand::Scalar(_) => alive.clone(),
                        Operand::Column(column) => {
                            if matches!(column.as_ref(), TypedColumn::Mixed { .. }) {
                                return None;
                            }
                            let (null, missing) = validity(column);
                            let mut p = null.and(missing);
                            p.and_inplace(&alive);
                            p
                        }
                    };
                    remaining = alive.and(&present.not(len));
                    if present.any() {
                        pieces.push((present, operand));
                    }
                }
                merge_branches(pieces, len)
            }
            Self::NullIf(left, right) => {
                let left_op = left.evaluate_column(input, active, frontier)?;
                let right_op = right.evaluate_column(input, active, frontier)?;
                eval_nullif(left_op, right_op, len, active, frontier)
            }
            // A formula as a value: TRUE and FALSE are booleans, UNKNOWN is NULL.
            Self::Logic(bound, formula) => {
                let (yes, unknown) = truth(bound, formula, input, active, frontier);
                Some(Operand::Column(Cow::Owned(TypedColumn::Boolean {
                    data: yes,
                    null: unknown.not(len),
                    missing: Bitmap::all_set(len),
                })))
            }
            _ => None,
        }
    }
}

/// The NULL and MISSING bitmaps of a column.
pub(super) fn validity(column: &TypedColumn) -> (&Bitmap, &Bitmap) {
    let (TypedColumn::Int64 { null, missing, .. }
    | TypedColumn::Float64 { null, missing, .. }
    | TypedColumn::Boolean { null, missing, .. }
    | TypedColumn::Utf8 { null, missing, .. }
    | TypedColumn::DictUtf8 { null, missing, .. }
    | TypedColumn::DateTime { null, missing, .. }
    | TypedColumn::Mixed { null, missing, .. }) = column;
    (null, missing)
}

/// The rows of `column` that hold a value, are active and lie before the frontier: the rows
/// on which a kernel may raise an error.
pub(super) fn evaluated_rows(column: &TypedColumn, active: &Bitmap, frontier: &Frontier) -> Bitmap {
    let (null, missing) = validity(column);
    let mut rows = null.and(missing);
    rows.and_inplace(active);
    rows_before(&rows, frontier.limit())
}

/// `NULLIF(left, right)`: returns `NULL` where both operands are non-absent and equal under
/// `Value::eq` (matching `Relation::Equal`), and `left` verbatim otherwise (preserving `MISSING`).
fn eval_nullif<'a>(
    left_op: Operand<'a>,
    right_op: Operand<'a>,
    len: usize,
    active: &Bitmap,
    frontier: &Frontier,
) -> Option<Operand<'a>> {
    use crate::common::types::f64_to_exact_i64;
    use ordered_float::OrderedFloat;

    match (left_op, right_op) {
        (Operand::Scalar(lv), Operand::Scalar(rv)) => {
            if !matches!(lv, Value::Null | Value::Missing) && !matches!(rv, Value::Null | Value::Missing) && lv == rv {
                Some(Operand::Scalar(Value::Null))
            } else {
                Some(Operand::Scalar(lv))
            }
        }
        (Operand::Scalar(lv @ (Value::Null | Value::Missing)), Operand::Column(_)) => Some(Operand::Scalar(lv)),
        (Operand::Scalar(_), Operand::Column(_)) => None,
        (Operand::Column(lcol), Operand::Scalar(Value::Null | Value::Missing)) => Some(Operand::Column(lcol)),
        (Operand::Column(lcol), right_op) => {
            if matches!(lcol.as_ref(), TypedColumn::Mixed { .. }) {
                return None;
            }
            if let Operand::Column(ref rcol) = right_op {
                if matches!(rcol.as_ref(), TypedColumn::Mixed { .. }) {
                    return None;
                }
            }
            let mut rows = evaluated_rows(&lcol, active, frontier);
            if let Operand::Column(ref rcol) = right_op {
                let (rn, rm) = validity(rcol);
                rows.and_inplace(rn);
                rows.and_inplace(rm);
            }
            let mut eq_mask = Bitmap::all_unset(len);
            let mut any_eq = false;

            match (lcol.as_ref(), &right_op) {
                (TypedColumn::Int64 { data, .. }, Operand::Scalar(Value::Int(rv))) => {
                    for row in set_rows(&rows) {
                        if data[row] == *rv {
                            eq_mask.set(row);
                            any_eq = true;
                        }
                    }
                }
                (TypedColumn::Int64 { data, .. }, Operand::Scalar(Value::Float(rv))) => {
                    if let Some(exact) = f64_to_exact_i64(rv.into_inner()) {
                        for row in set_rows(&rows) {
                            if data[row] == exact {
                                eq_mask.set(row);
                                any_eq = true;
                            }
                        }
                    }
                }
                (TypedColumn::Int64 { data: ld, .. }, Operand::Column(rcol)) => match rcol.as_ref() {
                    TypedColumn::Int64 { data: rd, .. } => {
                        for row in set_rows(&rows) {
                            if ld[row] == rd[row] {
                                eq_mask.set(row);
                                any_eq = true;
                            }
                        }
                    }
                    TypedColumn::Float64 { data: rd, .. } => {
                        for row in set_rows(&rows) {
                            if f64_to_exact_i64(rd[row]) == Some(ld[row]) {
                                eq_mask.set(row);
                                any_eq = true;
                            }
                        }
                    }
                    _ => {}
                },
                (TypedColumn::Float64 { data, .. }, Operand::Scalar(Value::Float(rv))) => {
                    for row in set_rows(&rows) {
                        if OrderedFloat(data[row]) == *rv {
                            eq_mask.set(row);
                            any_eq = true;
                        }
                    }
                }
                (TypedColumn::Float64 { data, .. }, Operand::Scalar(Value::Int(rv))) => {
                    for row in set_rows(&rows) {
                        if f64_to_exact_i64(data[row]) == Some(*rv) {
                            eq_mask.set(row);
                            any_eq = true;
                        }
                    }
                }
                (TypedColumn::Float64 { data: ld, .. }, Operand::Column(rcol)) => match rcol.as_ref() {
                    TypedColumn::Float64 { data: rd, .. } => {
                        for row in set_rows(&rows) {
                            if OrderedFloat(ld[row]) == OrderedFloat(rd[row]) {
                                eq_mask.set(row);
                                any_eq = true;
                            }
                        }
                    }
                    TypedColumn::Int64 { data: rd, .. } => {
                        for row in set_rows(&rows) {
                            if f64_to_exact_i64(ld[row]) == Some(rd[row]) {
                                eq_mask.set(row);
                                any_eq = true;
                            }
                        }
                    }
                    _ => {}
                },
                (TypedColumn::Boolean { data, .. }, Operand::Scalar(Value::Boolean(rv))) => {
                    for row in set_rows(&rows) {
                        if data.is_set(row) == *rv {
                            eq_mask.set(row);
                            any_eq = true;
                        }
                    }
                }
                (TypedColumn::Boolean { data: ld, .. }, Operand::Column(rcol)) => {
                    if let TypedColumn::Boolean { data: rd, .. } = rcol.as_ref() {
                        for row in set_rows(&rows) {
                            if ld.is_set(row) == rd.is_set(row) {
                                eq_mask.set(row);
                                any_eq = true;
                            }
                        }
                    }
                }
                (
                    TypedColumn::DictUtf8 {
                        dict_data,
                        dict_offsets,
                        codes,
                        ..
                    },
                    Operand::Scalar(Value::String(rv)),
                ) => {
                    let target = rv.as_bytes();
                    let dict_len = dict_offsets.len().saturating_sub(1);
                    let mut matching_code: Option<u16> = None;
                    for i in 0..dict_len {
                        let entry = &dict_data[dict_offsets[i] as usize..dict_offsets[i + 1] as usize];
                        if entry == target {
                            matching_code = Some(i as u16);
                            break;
                        }
                    }
                    if let Some(code) = matching_code {
                        for row in set_rows(&rows) {
                            if codes[row] == code {
                                eq_mask.set(row);
                                any_eq = true;
                            }
                        }
                    }
                }
                (TypedColumn::Utf8 { data, offsets, .. }, Operand::Scalar(Value::String(rv))) => {
                    let target = rv.as_bytes();
                    for row in set_rows(&rows) {
                        if &data[offsets[row] as usize..offsets[row + 1] as usize] == target {
                            eq_mask.set(row);
                            any_eq = true;
                        }
                    }
                }
                (TypedColumn::Utf8 { .. } | TypedColumn::DictUtf8 { .. }, Operand::Column(rcol))
                    if matches!(rcol.as_ref(), TypedColumn::Utf8 { .. } | TypedColumn::DictUtf8 { .. }) =>
                {
                    fn str_at(col: &TypedColumn, row: usize) -> &[u8] {
                        match col {
                            TypedColumn::Utf8 { data, offsets, .. } => {
                                &data[offsets[row] as usize..offsets[row + 1] as usize]
                            }
                            TypedColumn::DictUtf8 {
                                dict_data,
                                dict_offsets,
                                codes,
                                ..
                            } => {
                                let c = codes[row] as usize;
                                &dict_data[dict_offsets[c] as usize..dict_offsets[c + 1] as usize]
                            }
                            _ => unreachable!(),
                        }
                    }
                    for row in set_rows(&rows) {
                        if str_at(lcol.as_ref(), row) == str_at(rcol.as_ref(), row) {
                            eq_mask.set(row);
                            any_eq = true;
                        }
                    }
                }
                (TypedColumn::DateTime { data, .. }, Operand::Scalar(Value::DateTime(rv))) => {
                    let nanos = rv.timestamp_subsec_nanos();
                    if nanos % 1_000 == 0 {
                        if let Some(target_us) = rv
                            .timestamp()
                            .checked_mul(1_000_000)
                            .and_then(|m| m.checked_add(i64::from(nanos / 1_000)))
                        {
                            for row in set_rows(&rows) {
                                if data[row] == target_us {
                                    eq_mask.set(row);
                                    any_eq = true;
                                }
                            }
                        }
                    }
                }
                (TypedColumn::DateTime { data: ld, .. }, Operand::Column(rcol)) => {
                    if let TypedColumn::DateTime { data: rd, .. } = rcol.as_ref() {
                        for row in set_rows(&rows) {
                            if ld[row] == rd[row] {
                                eq_mask.set(row);
                                any_eq = true;
                            }
                        }
                    }
                }
                _ => {}
            }

            if !any_eq {
                return Some(Operand::Column(lcol));
            }
            let keep_non_null = eq_mask.not(len);
            let mut owned = lcol.into_owned();
            match &mut owned {
                TypedColumn::Int64 { null, .. }
                | TypedColumn::Float64 { null, .. }
                | TypedColumn::Boolean { null, .. }
                | TypedColumn::Utf8 { null, .. }
                | TypedColumn::DictUtf8 { null, .. }
                | TypedColumn::DateTime { null, .. }
                | TypedColumn::Mixed { null, .. } => null.and_inplace(&keep_non_null),
            }
            Some(Operand::Column(Cow::Owned(owned)))
        }
    }
}

#[cfg(test)]
#[path = "../batch_kernels_tests.rs"]
pub(crate) mod tests;
