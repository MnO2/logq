//! Batch predicate evaluation over bitmaps.
//!
//! A predicate yields two bitmaps, TRUE rows and UNKNOWN rows. AND evaluates its right operand
//! only on rows where the left one is TRUE or UNKNOWN, OR only where it is not TRUE, so errors
//! are raised for exactly the rows the row evaluator would evaluate. Column-versus-constant
//! comparisons use typed kernels when they cannot differ from `Relation::compare_ref` (no NaN);
//! everything else falls back to bound row evaluation. Proved equal to the row evaluator in
//! `lean/Logq/Formula.lean` (`evalB_spec`), including that it fails exactly when some active
//! row fails. Which row's error it raises is not proved; callers that report errors use
//! `evaluate_batch_predicate_in_row_order`, which raises the first failing row's.

use crate::common::types::{Value, Variables};
use crate::execution::batch::{
    BatchSchema, BatchToRowAdapter, ColumnBatch, ColumnScope, TypedColumn, resolve_column_path,
};
use crate::execution::batch_expression::BoundFormula;
use crate::execution::types::{Expression, Formula, Relation, StreamError, StreamResult};
use crate::functions::FunctionRegistry;
use crate::simd::bitmap::Bitmap;
use crate::simd::kernels;
use crate::syntax::ast::{PathExpr, PathSegment};
use std::sync::Arc;

type BytePredicate<'a> = dyn Fn(&[u8]) -> bool + 'a;

/// `predicate` on the bytes of every row of a string column, in one pass. Comparing a row's
/// bytes with a constant costs less than hashing them, which a cache of results per distinct
/// value (`filter_cache`) did twice per row; low-cardinality columns arrive as `DictUtf8` and
/// are evaluated per dictionary entry instead.
fn evaluate_utf8_rows(data: &[u8], offsets: &[u32], predicate: &BytePredicate<'_>, len: usize) -> Bitmap {
    let mut result = Bitmap::all_unset(len);
    for row in 0..len {
        if predicate(&data[offsets[row] as usize..offsets[row + 1] as usize]) {
            result.set(row);
        }
    }
    result
}

/// The membership test of a string `IN` list: a scan of up to eight items, a set beyond.
fn utf8_membership<'a>(needles: &'a [&'a [u8]]) -> Box<BytePredicate<'a>> {
    if needles.len() <= 8 {
        Box::new(move |field: &[u8]| needles.contains(&field))
    } else {
        let set: hashbrown::HashSet<&[u8]> = needles.iter().copied().collect();
        Box::new(move |field: &[u8]| set.contains(field))
    }
}

/// A `LIKE` pattern that needs no regex: without `_`, and with its literal text in one piece
/// between `%`s, it is an equality (`like_lits_iff` in `lean/Logq/Like.lean`), a prefix test
/// (`like_prefix_iff`), a suffix test (`like_suffix_iff`), a substring test (`like_infix_iff`),
/// or true for every string (`like_any`); runs of `%` act as one (`like_collapse_any_iff`).
/// The theorems are over characters; on valid UTF-8 — every `Utf8` cell, and the pattern — a
/// byte-level prefix, suffix or substring match of a valid UTF-8 needle is a match on character
/// boundaries, so the byte tests decide the same.
enum LikeShape<'p> {
    Exact(&'p [u8]),
    Prefix(&'p [u8]),
    Suffix(&'p [u8]),
    Contains(memchr::memmem::Finder<'p>),
    Any,
}

impl<'p> LikeShape<'p> {
    fn of(pattern: &'p str) -> Option<Self> {
        if pattern.contains('_') {
            return None;
        }
        let mut pieces = pattern.split('%').filter(|piece| !piece.is_empty());
        let literal = pieces.next();
        if pieces.next().is_some() {
            return None;
        }
        let leading = pattern.starts_with('%');
        let trailing = pattern.ends_with('%');
        Some(match literal {
            None if pattern.is_empty() => LikeShape::Exact(b""),
            None => LikeShape::Any,
            Some(text) => match (leading, trailing) {
                (false, false) => LikeShape::Exact(text.as_bytes()),
                (false, true) => LikeShape::Prefix(text.as_bytes()),
                (true, false) => LikeShape::Suffix(text.as_bytes()),
                (true, true) => LikeShape::Contains(memchr::memmem::Finder::new(text.as_bytes())),
            },
        })
    }

    fn matches(&self, text: &[u8]) -> bool {
        match self {
            LikeShape::Exact(literal) => text == *literal,
            LikeShape::Prefix(literal) => text.starts_with(literal),
            LikeShape::Suffix(literal) => text.ends_with(literal),
            LikeShape::Contains(finder) => finder.find(text).is_some(),
            LikeShape::Any => true,
        }
    }
}

/// TRUE and UNKNOWN must remain distinct until the complete WHERE formula is
/// evaluated. In particular, NOT UNKNOWN is UNKNOWN, and an UNKNOWN left side
/// of AND still evaluates its right side (including any evaluation error).
struct PredicateTruth {
    yes: Bitmap,
    unknown: Bitmap,
}

impl PredicateTruth {
    fn known(yes: Bitmap, len: usize) -> Self {
        Self {
            yes,
            unknown: Bitmap::all_unset(len),
        }
    }
}

#[cfg(test)]
pub(crate) fn evaluate_batch_predicate(
    formula: &Formula,
    batch: &ColumnBatch,
    variables: &Variables,
    registry: &Arc<FunctionRegistry>,
) -> StreamResult<Bitmap> {
    evaluate_batch_predicate_scoped(formula, batch, &[], variables, registry)
}

pub(crate) fn evaluate_batch_predicate_scoped(
    formula: &Formula,
    batch: &ColumnBatch,
    scopes: &[ColumnScope],
    variables: &Variables,
    registry: &Arc<FunctionRegistry>,
) -> StreamResult<Bitmap> {
    let active = batch.selection.to_bitmap(batch.len);
    Ok(evaluate_truth(formula, batch, scopes, variables, registry, &active)?.yes)
}

/// The TRUE rows and the UNKNOWN rows of `formula` among the `active` rows of `batch`; every
/// other active row is FALSE. Fails when the row evaluator fails on some active row (not
/// necessarily with the first failing row's error).
pub(crate) fn evaluate_batch_truth(
    formula: &Formula,
    batch: &ColumnBatch,
    scopes: &[ColumnScope],
    variables: &Variables,
    registry: &Arc<FunctionRegistry>,
    active: &Bitmap,
) -> StreamResult<(Bitmap, Bitmap)> {
    let truth = evaluate_truth(formula, batch, scopes, variables, registry, active)?;
    Ok((truth.yes, truth.unknown))
}

/// A predicate that fails on an active row of a batch, as the row filter sees it.
pub(crate) struct PredicateFailure {
    /// The rows before the first failing row for which the predicate is TRUE.
    pub(crate) passed: Bitmap,
    /// Index of the first active row whose evaluation failed.
    pub(crate) failed_row: usize,
    /// The error of the first failing row.
    pub(crate) error: StreamError,
}

/// `evaluate_batch_predicate`, failing as the row filter does: with the error of the first
/// failing row in row order, after the rows before it.
///
/// The bitmap evaluator evaluates one operand over the whole batch before the next, so the
/// error it raises can belong to a later row (`evalB_spec` proves only that it fails exactly
/// when some active row fails). On that error path the formula is evaluated again row by row,
/// up to the first row that fails.
pub(crate) fn evaluate_batch_predicate_in_row_order(
    formula: &Formula,
    batch: &ColumnBatch,
    variables: &Variables,
    registry: &Arc<FunctionRegistry>,
) -> Result<Bitmap, PredicateFailure> {
    evaluate_batch_predicate_in_row_order_scoped(formula, batch, &[], variables, registry)
}

pub(crate) fn evaluate_batch_predicate_in_row_order_scoped(
    formula: &Formula,
    batch: &ColumnBatch,
    scopes: &[ColumnScope],
    variables: &Variables,
    registry: &Arc<FunctionRegistry>,
) -> Result<Bitmap, PredicateFailure> {
    evaluate_batch_predicate_scoped(formula, batch, scopes, variables, registry).map_err(|error| {
        let active = batch.selection.to_bitmap(batch.len);
        let mut passed = Bitmap::all_unset(batch.len);
        let mut last_ok_row: Option<usize> = None;
        let rows = row_truths(formula, batch, scopes, variables, registry, &active, |row, truth| {
            last_ok_row = Some(row);
            if truth == Some(true) {
                passed.set(row);
            }
        });
        match rows {
            Err(error) => {
                let start = last_ok_row.map_or(0, |r| r + 1);
                let failed_row = (start..batch.len).find(|&r| active.is_set(r)).unwrap_or(start);
                PredicateFailure {
                    passed,
                    failed_row,
                    error,
                }
            }
            // The evaluators agree on which rows fail, so this is not reached; keep the error.
            Ok(()) => PredicateFailure {
                passed: Bitmap::all_unset(batch.len),
                failed_row: 0,
                error,
            },
        }
    })
}

fn evaluate_truth(
    formula: &Formula,
    batch: &ColumnBatch,
    scopes: &[ColumnScope],
    variables: &Variables,
    registry: &Arc<FunctionRegistry>,
    active: &Bitmap,
) -> StreamResult<PredicateTruth> {
    if !active.any() {
        return Ok(PredicateTruth::known(Bitmap::all_unset(batch.len), batch.len));
    }
    match formula {
        Formula::Constant(value) => Ok(PredicateTruth::known(
            if *value {
                active.clone()
            } else {
                Bitmap::all_unset(batch.len)
            },
            batch.len,
        )),
        Formula::And(left, right) => {
            let left = evaluate_truth(left, batch, scopes, variables, registry, active)?;
            let right_active = left.yes.or(&left.unknown);
            let right = evaluate_truth(right, batch, scopes, variables, registry, &right_active)?;
            let unknown = left
                .unknown
                .and(&right.yes.or(&right.unknown))
                .or(&left.yes.and(&right.unknown));
            Ok(PredicateTruth {
                yes: left.yes.and(&right.yes),
                unknown,
            })
        }
        Formula::Or(left, right) => {
            let left = evaluate_truth(left, batch, scopes, variables, registry, active)?;
            let right_active = active.and(&left.yes.not(batch.len));
            let right = evaluate_truth(right, batch, scopes, variables, registry, &right_active)?;
            let unknown = left.unknown.and(&right.yes.not(batch.len)).or(&right.unknown);
            Ok(PredicateTruth {
                yes: left.yes.or(&right.yes),
                unknown,
            })
        }
        Formula::Not(inner) => {
            let inner = evaluate_truth(inner, batch, scopes, variables, registry, active)?;
            Ok(PredicateTruth {
                yes: active.and(&inner.yes.or(&inner.unknown).not(batch.len)),
                unknown: inner.unknown,
            })
        }
        Formula::Predicate(relation, left, right) => {
            if let Expression::Variable(path) = left.as_ref() {
                if let (Some(index), Some(value)) = (
                    resolve_direct_column(&batch.names, scopes, path),
                    invariant_value(right, batch, scopes, variables),
                ) {
                    return evaluate_column_truth(&batch.columns[index], relation, value, batch.len, active);
                }
            }
            if let Expression::Variable(path) = right.as_ref() {
                if let (Some(index), Some(value)) = (
                    resolve_direct_column(&batch.names, scopes, path),
                    invariant_value(left, batch, scopes, variables),
                ) {
                    return evaluate_column_truth(
                        &batch.columns[index],
                        &flip_relation(relation),
                        value,
                        batch.len,
                        active,
                    );
                }
            }
            if let Some(truth) =
                kernel_comparison_truth(relation, left, right, batch, scopes, variables, registry, active)?
            {
                return Ok(truth);
            }
            evaluate_scalar_truth(formula, batch, scopes, variables, registry, active)
        }
        Formula::IsNull(expr) | Formula::IsNotNull(expr) | Formula::IsMissing(expr) | Formula::IsNotMissing(expr) => {
            if let Some(index) = expr_to_column_index(expr, &batch.names, scopes) {
                if let Some(truth) = evaluate_column_absence_truth(formula, &batch.columns[index], batch.len, active) {
                    return Ok(truth);
                }
            } else if let Some(crate::execution::batch_kernels::Operand::Column(column)) =
                evaluate_kernel_operand(expr, batch, scopes, variables, registry, active)
            {
                if let Some(truth) = evaluate_column_absence_truth(formula, &column, batch.len, active) {
                    return Ok(truth);
                }
            }
            evaluate_scalar_truth(formula, batch, scopes, variables, registry, active)
        }
        Formula::Like(expr, pattern) | Formula::NotLike(expr, pattern) => {
            let is_not_like = matches!(formula, Formula::NotLike(..));
            if let Some(col_idx) = expr_to_column_index(expr, &batch.names, scopes) {
                if let Some(result) = evaluate_column_like_truth(
                    &batch.columns[col_idx],
                    pattern,
                    is_not_like,
                    batch,
                    scopes,
                    variables,
                    registry,
                    active,
                )? {
                    return Ok(result);
                }
            } else if let Some(crate::execution::batch_kernels::Operand::Column(column)) =
                evaluate_kernel_operand(expr, batch, scopes, variables, registry, active)
            {
                if let Some(result) = evaluate_column_like_truth(
                    &column,
                    pattern,
                    is_not_like,
                    batch,
                    scopes,
                    variables,
                    registry,
                    active,
                )? {
                    return Ok(result);
                }
            }
            evaluate_scalar_truth(formula, batch, scopes, variables, registry, active)
        }
        Formula::In(expr, list) | Formula::NotIn(expr, list) => {
            // A column (or kernel-computed column) membership test against batch-invariant items is
            // the OR of the per-item Equal columns: TRUE on any equal item, UNKNOWN when the row
            // value or an item is NULL/MISSING and no item matched. Item expressions, which the
            // row evaluator evaluates per row and only up to the first match, keep the row fallback,
            // so their errors surface for exactly the same rows.
            if !list.is_empty() {
                if let Some(items) = list
                    .iter()
                    .map(|item| invariant_value(item, batch, scopes, variables))
                    .collect::<Option<Vec<_>>>()
                {
                    let column_truth = if let Expression::Variable(path) = expr.as_ref() {
                        resolve_direct_column(&batch.names, scopes, path)
                            .map(|index| evaluate_column_in_truth(&batch.columns[index], &items, batch.len, active))
                            .transpose()?
                    } else if let Some(crate::execution::batch_kernels::Operand::Column(column)) =
                        evaluate_kernel_operand(expr, batch, scopes, variables, registry, active)
                    {
                        Some(evaluate_column_in_truth(&column, &items, batch.len, active)?)
                    } else {
                        None
                    };
                    if let Some(truth) = column_truth {
                        return Ok(if matches!(formula, Formula::In(..)) {
                            truth
                        } else {
                            PredicateTruth {
                                yes: active.and(&truth.yes.or(&truth.unknown).not(batch.len)),
                                unknown: truth.unknown,
                            }
                        });
                    }
                }
            }
            evaluate_scalar_truth(formula, batch, scopes, variables, registry, active)
        }
        Formula::InSet { expr, set, negated } => {
            if let Expression::Variable(path) = expr.as_ref() {
                if let Some(index) = resolve_direct_column(&batch.names, scopes, path) {
                    return Ok(evaluate_column_in_set_truth(
                        &batch.columns[index],
                        set,
                        *negated,
                        batch.len,
                        active,
                    ));
                }
            } else if let Some(crate::execution::batch_kernels::Operand::Column(column)) =
                evaluate_kernel_operand(expr, batch, scopes, variables, registry, active)
            {
                return Ok(evaluate_column_in_set_truth(&column, set, *negated, batch.len, active));
            }
            evaluate_scalar_truth(formula, batch, scopes, variables, registry, active)
        }
        _ => evaluate_scalar_truth(formula, batch, scopes, variables, registry, active),
    }
}

fn evaluate_column_in_set_truth(
    column: &TypedColumn,
    set: &crate::execution::semi_join::SemiJoinSet,
    negated: bool,
    len: usize,
    active: &Bitmap,
) -> PredicateTruth {
    if set.is_empty() {
        return PredicateTruth::known(
            if negated {
                active.clone()
            } else {
                Bitmap::all_unset(len)
            },
            len,
        );
    }

    let mut matched = Bitmap::all_unset(len);
    let absent: Bitmap;

    match column {
        TypedColumn::Int64 { data, null, missing } => {
            let present = missing.and(null).and(active);
            absent = active.and(&present.not(len));
            for (word_idx, &word) in present.words.iter().enumerate() {
                let mut w = word;
                let base = word_idx * 64;
                while w != 0 {
                    let row = base + w.trailing_zeros() as usize;
                    if set.contains_i64(data[row]) {
                        matched.set(row);
                    }
                    w &= w - 1;
                }
            }
        }
        TypedColumn::Float64 { data, null, missing } => {
            let present = missing.and(null).and(active);
            absent = active.and(&present.not(len));
            for (word_idx, &word) in present.words.iter().enumerate() {
                let mut w = word;
                let base = word_idx * 64;
                while w != 0 {
                    let row = base + w.trailing_zeros() as usize;
                    if set.contains_f64(data[row]) {
                        matched.set(row);
                    }
                    w &= w - 1;
                }
            }
        }
        TypedColumn::Utf8 {
            data,
            offsets,
            null,
            missing,
        } => {
            let present = missing.and(null).and(active);
            absent = active.and(&present.not(len));
            for (word_idx, &word) in present.words.iter().enumerate() {
                let mut w = word;
                let base = word_idx * 64;
                while w != 0 {
                    let row = base + w.trailing_zeros() as usize;
                    let start = offsets[row] as usize;
                    let end = offsets[row + 1] as usize;
                    let bytes = &data[start..end];
                    let hit = match std::str::from_utf8(bytes) {
                        Ok(s) => set.contains_str(s),
                        Err(_) => set.contains_str(String::from_utf8_lossy(bytes).as_ref()),
                    };
                    if hit {
                        matched.set(row);
                    }
                    w &= w - 1;
                }
            }
        }
        TypedColumn::DictUtf8 {
            dict_data,
            dict_offsets,
            codes,
            null,
            missing,
        } => {
            let present = missing.and(null).and(active);
            absent = active.and(&present.not(len));
            let dict_len = dict_offsets.len().saturating_sub(1);
            let mut dict_hits = vec![false; dict_len];
            for (code, hit) in dict_hits.iter_mut().enumerate() {
                let start = dict_offsets[code] as usize;
                let end = dict_offsets[code + 1] as usize;
                let bytes = &dict_data[start..end];
                *hit = match std::str::from_utf8(bytes) {
                    Ok(s) => set.contains_str(s),
                    Err(_) => set.contains_str(String::from_utf8_lossy(bytes).as_ref()),
                };
            }
            for (word_idx, &word) in present.words.iter().enumerate() {
                let mut w = word;
                let base = word_idx * 64;
                while w != 0 {
                    let row = base + w.trailing_zeros() as usize;
                    if dict_hits[codes[row] as usize] {
                        matched.set(row);
                    }
                    w &= w - 1;
                }
            }
        }
        TypedColumn::Boolean { data, null, missing } => {
            let present = missing.and(null).and(active);
            absent = active.and(&present.not(len));
            let has_true = set.contains_value(&Value::Boolean(true));
            let has_false = set.contains_value(&Value::Boolean(false));
            matched = match (has_true, has_false) {
                (true, true) => present,
                (true, false) => present.and(data),
                (false, true) => present.and(&data.not(len)),
                (false, false) => Bitmap::all_unset(len),
            };
        }
        TypedColumn::DateTime { .. } | TypedColumn::Mixed { .. } => {
            let mut abs = Bitmap::all_unset(len);
            for (word_idx, &word) in active.words.iter().enumerate() {
                let mut w = word;
                let base = word_idx * 64;
                while w != 0 {
                    let row = base + w.trailing_zeros() as usize;
                    let val = BatchToRowAdapter::extract_value(column, row);
                    if matches!(val, Value::Null | Value::Missing) {
                        abs.set(row);
                    } else if set.contains_value(&val) {
                        matched.set(row);
                    }
                    w &= w - 1;
                }
            }
            absent = abs;
        }
    }

    let unknown = if set.has_absent() {
        active.and(&matched.not(len))
    } else {
        absent.clone()
    };
    let yes = if !negated {
        matched
    } else if set.has_absent() {
        Bitmap::all_unset(len)
    } else {
        active.and(&matched.or(&absent).not(len))
    };
    PredicateTruth { yes, unknown }
}

// Borrow direct literals and external scope values once per batch, while
// preserving row-column shadowing of scope names supplied by library callers.
fn invariant_value<'a>(
    expression: &'a Expression,
    batch: &ColumnBatch,
    scopes: &[ColumnScope],
    variables: &'a Variables,
) -> Option<&'a Value> {
    match expression {
        Expression::Constant(value) => Some(value),
        Expression::Variable(path) => {
            let name = single_attr_name(path)?;
            if resolve_column_path(&batch.names, scopes, path).is_some() || scopes.iter().any(|s| s.matches_alias(name))
            {
                None
            } else {
                Some(variables.get(name).unwrap_or(&Value::Missing))
            }
        }
        _ => None,
    }
}

/// Evaluates a non-trivial expression on the typed column kernels of computed projections over
/// `active` (`Kernel.frontier_eq_rowMajor`). Returns `None` if no kernel applies or if any active
/// row fails (so the caller falls back to the row evaluator and preserves exact error order).
fn evaluate_kernel_operand<'a>(
    expression: &Expression,
    batch: &'a ColumnBatch,
    scopes: &'a [ColumnScope],
    variables: &'a Variables,
    registry: &'a Arc<FunctionRegistry>,
    active: &Bitmap,
) -> Option<crate::execution::batch_kernels::Operand<'a>> {
    if matches!(expression, Expression::Variable(_) | Expression::Constant(_))
        || !crate::execution::batch_expression::BoundExpression::supports(expression)
    {
        return None;
    }
    let schema = BatchSchema {
        names: batch.names.clone(),
        types: vec![crate::execution::batch::ColumnType::Mixed; batch.names.len()],
    };
    let mut bound = crate::execution::batch_expression::BoundExpression::bind_scoped(
        expression, &schema, scopes, variables, registry,
    );
    if !bound.has_kernel_shape() {
        return None;
    }
    let input = crate::execution::batch_kernels::KernelInput {
        batch,
        scopes,
        variables,
        registry,
    };
    let mut frontier = crate::execution::batch_kernels::Frontier::new(batch.len);
    let operand = bound.evaluate_column(&input, active, &mut frontier)?;
    if frontier.into_failure().is_some() {
        return None;
    }
    Some(operand)
}

fn evaluate_column_absence_truth(
    formula: &Formula,
    column: &TypedColumn,
    len: usize,
    active: &Bitmap,
) -> Option<PredicateTruth> {
    // Mixed columns can contain actual NULL/MISSING values even when
    // older fixed-format producers mark their validity bits present.
    if matches!(column, TypedColumn::Mixed { .. }) {
        return None;
    }
    let (null, missing) = column.masks();
    let yes = match formula {
        Formula::IsNull(_) => missing.and(&null.not(len)),
        Formula::IsNotNull(_) => missing.and(&null.not(len)).not(len),
        Formula::IsMissing(_) => missing.not(len),
        Formula::IsNotMissing(_) => missing.clone(),
        _ => unreachable!(),
    };
    Some(PredicateTruth::known(yes.and(active), len))
}

/// A comparison of a computed expression (`lower(method) = 'get'`, `bytes * 2 > 1000000`) with
/// a batch-invariant value: the expression is evaluated by the typed column kernels of
/// computed projections over the active rows (`Kernel.frontier_eq_rowMajor`), and the column
/// is compared like a scanned one. `None` when the expression has no kernel for these columns
/// or fails on some active row; the bound row evaluator then decides, failing as the row
/// evaluator does.
#[allow(clippy::too_many_arguments)]
fn kernel_comparison_truth(
    relation: &Relation,
    left: &Expression,
    right: &Expression,
    batch: &ColumnBatch,
    scopes: &[ColumnScope],
    variables: &Variables,
    registry: &Arc<FunctionRegistry>,
    active: &Bitmap,
) -> StreamResult<Option<PredicateTruth>> {
    let (expression, constant, relation) = if let Some(value) = invariant_value(right, batch, scopes, variables) {
        (left, value, relation.clone())
    } else if let Some(value) = invariant_value(left, batch, scopes, variables) {
        (right, value, flip_relation(relation))
    } else {
        return Ok(None);
    };
    let Some(operand) = evaluate_kernel_operand(expression, batch, scopes, variables, registry, active) else {
        return Ok(None);
    };
    match operand {
        crate::execution::batch_kernels::Operand::Column(column) => {
            evaluate_column_truth(&column, &relation, constant, batch.len, active).map(Some)
        }
        // The same value on every row (a function of literals): its comparison is the truth
        // of every active row.
        crate::execution::batch_kernels::Operand::Scalar(value) => {
            // A failing comparison fails only if some row is active: the row path decides.
            let Ok(truth) = relation.compare_ref(&value, constant) else {
                return Ok(None);
            };
            Ok(Some(match truth {
                Some(true) => PredicateTruth::known(active.clone(), batch.len),
                Some(false) => PredicateTruth::known(Bitmap::all_unset(batch.len), batch.len),
                None => PredicateTruth {
                    yes: Bitmap::all_unset(batch.len),
                    unknown: active.clone(),
                },
            }))
        }
    }
}

fn evaluate_column_truth(
    column: &TypedColumn,
    relation: &Relation,
    constant: &Value,
    len: usize,
    active: &Bitmap,
) -> StreamResult<PredicateTruth> {
    if matches!(constant, Value::Null | Value::Missing) {
        return Ok(PredicateTruth {
            yes: Bitmap::all_unset(len),
            unknown: active.clone(),
        });
    }
    let use_kernel = match (column, constant) {
        (TypedColumn::Utf8 { .. } | TypedColumn::DictUtf8 { .. }, Value::String(_)) => true,
        (TypedColumn::Int64 { .. }, Value::Int(_)) => true,
        (TypedColumn::Float64 { data, .. }, Value::Float(value)) => {
            !value.is_nan() && !data.iter().any(|value| value.is_nan())
        }
        _ => false,
    };
    if use_kernel {
        let yes = evaluate_column_vs_constant(column, relation, constant, len)?.and(active);
        let unknown = column.validity_bitmap(len).not(len).and(active);
        return Ok(PredicateTruth { yes, unknown });
    }
    let mut result = PredicateTruth::known(Bitmap::all_unset(len), len);
    for row in 0..len {
        if !active.is_set(row) {
            continue;
        }
        let owned;
        let value = match column {
            TypedColumn::Mixed { data, null, missing } if null.is_set(row) && missing.is_set(row) => &data[row],
            _ => {
                owned = BatchToRowAdapter::extract_value(column, row);
                &owned
            }
        };
        match relation
            .compare_ref(value, constant)
            .map_err(crate::execution::types::EvaluateError::Expression)?
        {
            Some(true) => result.yes.set(row),
            None => result.unknown.set(row),
            Some(false) => {}
        }
    }
    Ok(result)
}

/// The membership truth of `column IN items` for batch-invariant items, before any
/// NOT: TRUE where some item equals the row value, UNKNOWN where nothing matched and
/// the row value or an item is NULL/MISSING, FALSE elsewhere. Equality is `Value`
/// equality, exactly as in the per-item `Relation::Equal` columns this combines.
/// String columns test all the string items in one pass; an item of any other type
/// never equals a string, so it only keeps NULL/MISSING rows UNKNOWN, which the
/// validity mask of a non-empty list covers already.
fn evaluate_column_in_truth(
    column: &TypedColumn,
    items: &[&Value],
    len: usize,
    active: &Bitmap,
) -> StreamResult<PredicateTruth> {
    let string_needles = || -> Vec<&[u8]> {
        items
            .iter()
            .filter_map(|item| match item {
                Value::String(needle) => Some(needle.as_bytes()),
                _ => None,
            })
            .collect()
    };
    let has_absent_item = items.iter().any(|item| matches!(item, Value::Null | Value::Missing));
    let (matched, valid) = match column {
        TypedColumn::Utf8 {
            data,
            offsets,
            null,
            missing,
        } => {
            let needles = string_needles();
            let matched = if needles.is_empty() {
                Bitmap::all_unset(len)
            } else {
                evaluate_utf8_rows(data, offsets, &*utf8_membership(&needles), len)
            };
            (matched, null.and(missing))
        }
        TypedColumn::DictUtf8 {
            dict_data,
            dict_offsets,
            codes,
            null,
            missing,
        } => {
            let needles = string_needles();
            let dict_size = dict_offsets.len() - 1;
            let mut match_table = vec![0u8; dict_size];
            for (code, matches) in match_table.iter_mut().enumerate() {
                let entry = &dict_data[dict_offsets[code] as usize..dict_offsets[code + 1] as usize];
                *matches = needles.contains(&entry) as u8;
            }
            let mut result_bytes = vec![0u8; len];
            kernels::dict_broadcast(codes, &match_table, &mut result_bytes);
            (Bitmap::pack_from_bytes(&result_bytes), null.and(missing))
        }
        TypedColumn::Int64 { data, null, missing } => {
            let mut targets: Vec<i64> = Vec::with_capacity(items.len());
            for item in items {
                match item {
                    Value::Int(v) => targets.push(*v),
                    Value::Float(f) => {
                        if let Some(exact) = crate::common::types::f64_to_exact_i64(f.into_inner()) {
                            targets.push(exact);
                        }
                    }
                    _ => {}
                }
            }
            let valid = null.and(missing);
            let matched = if targets.is_empty() {
                Bitmap::all_unset(len)
            } else if targets.len() <= 8 {
                let mut bm = Bitmap::all_unset(len);
                let check = valid.and(active);
                for (word_idx, &word) in check.words.iter().enumerate() {
                    let mut w = word;
                    let base = word_idx * 64;
                    while w != 0 {
                        let row = base + w.trailing_zeros() as usize;
                        if targets.contains(&data[row]) {
                            bm.set(row);
                        }
                        w &= w - 1;
                    }
                }
                bm
            } else {
                let set: hashbrown::HashSet<i64> = targets.into_iter().collect();
                let mut bm = Bitmap::all_unset(len);
                let check = valid.and(active);
                for (word_idx, &word) in check.words.iter().enumerate() {
                    let mut w = word;
                    let base = word_idx * 64;
                    while w != 0 {
                        let row = base + w.trailing_zeros() as usize;
                        if set.contains(&data[row]) {
                            bm.set(row);
                        }
                        w &= w - 1;
                    }
                }
                bm
            };
            (matched, valid)
        }
        column => {
            let mut yes = Bitmap::all_unset(len);
            let mut unknown = Bitmap::all_unset(len);
            for item in items {
                let truth = evaluate_column_truth(column, &Relation::Equal, item, len, active)?;
                yes = yes.or(&truth.yes);
                unknown = unknown.or(&truth.unknown);
            }
            return Ok(PredicateTruth {
                unknown: unknown.and(&yes.not(len)),
                yes,
            });
        }
    };
    let yes = matched.and(&valid).and(active);
    let unknown = if has_absent_item {
        active.clone()
    } else {
        valid.not(len).and(active)
    };
    Ok(PredicateTruth {
        unknown: unknown.and(&yes.not(len)),
        yes,
    })
}

fn evaluate_column_vs_constant(
    col: &TypedColumn,
    relation: &Relation,
    constant: &Value,
    len: usize,
) -> StreamResult<Bitmap> {
    match (col, constant) {
        // String equality: compare each row's bytes.
        (
            TypedColumn::Utf8 {
                data,
                offsets,
                null,
                missing,
            },
            Value::String(needle),
        ) if matches!(relation, Relation::Equal) => {
            let needle_bytes = needle.as_bytes();
            let bm = evaluate_utf8_rows(data, offsets, &|field: &[u8]| field == needle_bytes, len);
            if col.all_present(len) {
                Ok(bm)
            } else {
                let valid = null.and(missing);
                Ok(bm.and(&valid))
            }
        }
        // String not-equal
        (
            TypedColumn::Utf8 {
                data,
                offsets,
                null,
                missing,
            },
            Value::String(needle),
        ) if matches!(relation, Relation::NotEqual) => {
            let needle_bytes = needle.as_bytes();
            let bm = evaluate_utf8_rows(data, offsets, &|field: &[u8]| field != needle_bytes, len);
            if col.all_present(len) {
                Ok(bm)
            } else {
                let valid = null.and(missing);
                Ok(bm.and(&valid))
            }
        }
        // String ordering comparisons: compare each row's bytes.
        (
            TypedColumn::Utf8 {
                data,
                offsets,
                null,
                missing,
            },
            Value::String(needle),
        ) if matches!(
            relation,
            Relation::MoreThan | Relation::LessThan | Relation::GreaterEqual | Relation::LessEqual
        ) =>
        {
            let needle_bytes = needle.as_bytes();
            let cmp_fn: Box<BytePredicate<'_>> = match relation {
                Relation::MoreThan => Box::new(|field: &[u8]| field > needle_bytes),
                Relation::LessThan => Box::new(|field: &[u8]| field < needle_bytes),
                Relation::GreaterEqual => Box::new(|field: &[u8]| field >= needle_bytes),
                Relation::LessEqual => Box::new(|field: &[u8]| field <= needle_bytes),
                _ => unreachable!(),
            };
            let bm = evaluate_utf8_rows(data, offsets, &*cmp_fn, len);
            if col.all_present(len) {
                Ok(bm)
            } else {
                let valid = null.and(missing);
                Ok(bm.and(&valid))
            }
        }
        // DictUtf8: compare needle against dictionary entries, then broadcast via codes
        (
            TypedColumn::DictUtf8 {
                dict_data,
                dict_offsets,
                codes,
                null,
                missing,
            },
            Value::String(needle),
        ) => {
            let needle_bytes = needle.as_bytes();
            let dict_size = dict_offsets.len() - 1;
            let mut match_table = vec![0u8; dict_size];
            for c in 0..dict_size {
                let start = dict_offsets[c] as usize;
                let end = dict_offsets[c + 1] as usize;
                let entry = &dict_data[start..end];
                match_table[c] = match relation {
                    Relation::Equal => (entry == needle_bytes) as u8,
                    Relation::NotEqual => (entry != needle_bytes) as u8,
                    Relation::MoreThan => (entry > needle_bytes) as u8,
                    Relation::LessThan => (entry < needle_bytes) as u8,
                    Relation::GreaterEqual => (entry >= needle_bytes) as u8,
                    Relation::LessEqual => (entry <= needle_bytes) as u8,
                };
            }
            let mut result_bytes = vec![0u8; len];
            kernels::dict_broadcast(codes, &match_table, &mut result_bytes);
            let bm = Bitmap::pack_from_bytes(&result_bytes);
            if col.all_present(len) {
                Ok(bm)
            } else {
                let valid = null.and(missing);
                Ok(bm.and(&valid))
            }
        }
        // Int64 comparisons -- use SIMD kernels
        (TypedColumn::Int64 { data, null, missing }, Value::Int(threshold)) => {
            let threshold = *threshold;
            let mut result_bytes = vec![0u8; len];
            match relation {
                Relation::Equal => kernels::filter_eq_i64(data, threshold, &mut result_bytes),
                Relation::MoreThan => kernels::filter_gt_i64(data, threshold, &mut result_bytes),
                Relation::LessThan => kernels::filter_lt_i64(data, threshold, &mut result_bytes),
                Relation::GreaterEqual => kernels::filter_ge_i64(data, threshold, &mut result_bytes),
                Relation::LessEqual => kernels::filter_le_i64(data, threshold, &mut result_bytes),
                Relation::NotEqual => kernels::filter_ne_i64(data, threshold, &mut result_bytes),
            }
            let bm = Bitmap::pack_from_bytes(&result_bytes);
            if col.all_present(len) {
                Ok(bm)
            } else {
                let valid = null.and(missing);
                Ok(bm.and(&valid))
            }
        }
        // Float64 comparisons -- use SIMD kernels
        (TypedColumn::Float64 { data, null, missing }, Value::Float(threshold)) => {
            let t = threshold.into_inner();
            let mut result_bytes = vec![0u8; len];
            match relation {
                Relation::Equal => kernels::filter_eq_f64(data, t, &mut result_bytes),
                Relation::GreaterEqual => kernels::filter_ge_f64(data, t, &mut result_bytes),
                Relation::MoreThan => kernels::filter_gt_f64(data, t, &mut result_bytes),
                Relation::LessThan => kernels::filter_lt_f64(data, t, &mut result_bytes),
                Relation::LessEqual => kernels::filter_le_f64(data, t, &mut result_bytes),
                Relation::NotEqual => kernels::filter_ne_f64(data, t, &mut result_bytes),
            }
            let bm = Bitmap::pack_from_bytes(&result_bytes);
            if col.all_present(len) {
                Ok(bm)
            } else {
                let valid = null.and(missing);
                Ok(bm.and(&valid))
            }
        }
        _ => unreachable!("column kernels require matching primitive types"),
    }
}

/// Match only active strings in `col`, caching compiled patterns across batches and
/// evaluating each referenced dictionary entry at most once within a batch.
#[allow(clippy::too_many_arguments)]
fn evaluate_column_like_truth(
    col: &TypedColumn,
    pattern_expr: &Expression,
    is_not_like: bool,
    batch: &ColumnBatch,
    scopes: &[ColumnScope],
    variables: &Variables,
    registry: &Arc<FunctionRegistry>,
    active: &Bitmap,
) -> StreamResult<Option<PredicateTruth>> {
    if !matches!(col, TypedColumn::Utf8 { .. } | TypedColumn::DictUtf8 { .. }) {
        return Ok(None);
    }
    let pattern = match pattern_expr {
        Expression::Constant(value) => value.clone(),
        Expression::Variable(path) if matches!(path.path_segments.first(), Some(PathSegment::AttrName(name)) if resolve_column_path(&batch.names, scopes, path).is_none() && !scopes.iter().any(|s| s.matches_alias(name))) => {
            pattern_expr.expression_value_impl(variables, None, registry)?
        }
        _ => return Ok(None),
    };
    if matches!(pattern, Value::Null | Value::Missing) {
        return Ok(Some(PredicateTruth {
            yes: Bitmap::all_unset(batch.len),
            unknown: active.clone(),
        }));
    }
    let Value::String(pattern) = pattern else {
        return Ok(None);
    };
    let valid = col.validity_bitmap(batch.len).and(active);
    let unknown = active.and(&valid.not(batch.len));
    if !valid.any() {
        return Ok(Some(PredicateTruth {
            yes: Bitmap::all_unset(batch.len),
            unknown,
        }));
    }
    if let Some(shape) = LikeShape::of(&pattern) {
        let mut yes = Bitmap::all_unset(batch.len);
        match col {
            TypedColumn::DictUtf8 {
                dict_data,
                dict_offsets,
                codes,
                ..
            } => {
                let matches: Vec<bool> = dict_offsets
                    .windows(2)
                    .map(|entry| shape.matches(&dict_data[entry[0] as usize..entry[1] as usize]) != is_not_like)
                    .collect();
                for row in 0..batch.len {
                    if valid.is_set(row) && matches[codes[row] as usize] {
                        yes.set(row);
                    }
                }
            }
            TypedColumn::Utf8 { data, offsets, .. } => {
                for row in 0..batch.len {
                    if valid.is_set(row)
                        && shape.matches(&data[offsets[row] as usize..offsets[row + 1] as usize]) != is_not_like
                    {
                        yes.set(row);
                    }
                }
            }
            _ => unreachable!(),
        }
        return Ok(Some(PredicateTruth { yes, unknown }));
    }
    let yes = crate::execution::types::with_like_regex(&pattern, |re| {
        let mut yes = Bitmap::all_unset(batch.len);
        match col {
            TypedColumn::DictUtf8 {
                dict_data,
                dict_offsets,
                codes,
                ..
            } => {
                let mut matches = vec![None; dict_offsets.len() - 1];
                for row in 0..batch.len {
                    if !valid.is_set(row) {
                        continue;
                    }
                    let code = codes[row] as usize;
                    let matched = *matches[code].get_or_insert_with(|| {
                        let bytes = &dict_data[dict_offsets[code] as usize..dict_offsets[code + 1] as usize];
                        re.is_match(&String::from_utf8_lossy(bytes)) != is_not_like
                    });
                    if matched {
                        yes.set(row);
                    }
                }
            }
            TypedColumn::Utf8 { data, offsets, .. } => {
                let mut matches = hashbrown::HashMap::with_capacity(32);
                for row in 0..batch.len {
                    if !valid.is_set(row) {
                        continue;
                    }
                    let bytes = &data[offsets[row] as usize..offsets[row + 1] as usize];
                    let matched = *matches
                        .entry(bytes)
                        .or_insert_with(|| re.is_match(&String::from_utf8_lossy(bytes)) != is_not_like);
                    if matched {
                        yes.set(row);
                    }
                }
            }
            _ => unreachable!(),
        }
        yes
    })?;
    Ok(Some(PredicateTruth { yes, unknown }))
}

fn evaluate_scalar_truth(
    formula: &Formula,
    batch: &ColumnBatch,
    scopes: &[ColumnScope],
    variables: &Variables,
    registry: &Arc<FunctionRegistry>,
    active: &Bitmap,
) -> StreamResult<PredicateTruth> {
    let mut result = PredicateTruth::known(Bitmap::all_unset(batch.len), batch.len);
    row_truths(
        formula,
        batch,
        scopes,
        variables,
        registry,
        active,
        |row, truth| match truth {
            Some(true) => result.yes.set(row),
            None => result.unknown.set(row),
            Some(false) => {}
        },
    )?;
    Ok(result)
}

/// Evaluate `formula` with the row evaluator on the active rows in row order, passing each
/// row's truth to `record`, up to the first row that fails, whose error is returned.
fn row_truths(
    formula: &Formula,
    batch: &ColumnBatch,
    scopes: &[ColumnScope],
    variables: &Variables,
    registry: &Arc<FunctionRegistry>,
    active: &Bitmap,
    mut record: impl FnMut(usize, Option<bool>),
) -> StreamResult<()> {
    if BoundFormula::supports(formula) {
        // Bind once for this batch, reading only actual expression dependencies.
        // The enclosing evaluator retains its column kernels and AND/OR masks.
        let schema = BatchSchema {
            names: batch.names.clone(),
            types: Vec::new(),
        };
        let mut bound = BoundFormula::bind_scoped(formula, &schema, scopes, variables, registry);
        for row in 0..batch.len {
            if !active.is_set(row) {
                continue;
            }
            record(row, bound.evaluate(batch, row)?);
        }
        return Ok(());
    }
    // Unsupported expressions (notably subqueries) keep their row context.
    // Reuse row-map nodes and keys; scope is borrowed rather than cloned per row.
    let mut row_vars = Variables::with_capacity(batch.columns.len());
    let has_leaves = batch
        .names
        .iter()
        .any(|n| n.starts_with(crate::execution::field_analysis::LEAF_COLUMN_PREFIX));
    for row in 0..batch.len {
        if !active.is_set(row) {
            continue;
        }
        if has_leaves {
            row_vars.clear();
        }
        for (index, column) in batch.columns.iter().enumerate() {
            let value = BatchToRowAdapter::extract_value(column, row);
            if let Some(segments) = crate::execution::field_analysis::parse_leaf_column_name(&batch.names[index]) {
                if !matches!(value, Value::Missing) {
                    crate::execution::field_analysis::insert_nested_row_var(&mut row_vars, segments, value);
                }
            } else if let Some(existing) = row_vars.get_mut(batch.names[index].as_str()) {
                *existing = value;
            } else {
                row_vars.insert(batch.names[index].clone(), value);
            }
        }
        record(row, formula.evaluate_in_scope(&row_vars, variables, registry)?);
    }
    Ok(())
}

fn single_attr_name(path: &PathExpr) -> Option<&str> {
    if path.path_segments.len() == 1 {
        if let PathSegment::AttrName(name) = &path.path_segments[0] {
            return Some(name);
        }
    }
    None
}

fn resolve_direct_column(names: &[String], scopes: &[ColumnScope], path: &PathExpr) -> Option<usize> {
    resolve_column_path(names, scopes, path)
        .filter(|&(_, next)| next >= path.path_segments.len())
        .map(|(index, _)| index)
}

fn expr_to_column_index(expr: &Expression, names: &[String], scopes: &[ColumnScope]) -> Option<usize> {
    if let Expression::Variable(path) = expr {
        resolve_direct_column(names, scopes, path)
    } else {
        None
    }
}

fn flip_relation(r: &Relation) -> Relation {
    match r {
        Relation::Equal => Relation::Equal,
        Relation::NotEqual => Relation::NotEqual,
        Relation::MoreThan => Relation::LessThan,
        Relation::LessThan => Relation::MoreThan,
        Relation::GreaterEqual => Relation::LessEqual,
        Relation::LessEqual => Relation::GreaterEqual,
    }
}

#[cfg(test)]
mod like_shape_tests {
    use super::LikeShape;

    /// Every pattern the byte tests take decides like the LIKE regex, on strings with
    /// multibyte characters, line breaks and the pattern's own characters.
    #[test]
    fn like_shapes_decide_like_the_regex() {
        let pieces = ["", "a", "é", "ab", "\n", ".", "*", "%", "_", "%%", "b\\"];
        let texts = [
            "", "a", "b", "ab", "ba", "aab", "é", "aé", "éa", "a\nb", "\na", "a.b", "a*", "%", "b\\", "xé%y",
        ];
        let mut checked = 0;
        for first in pieces {
            for second in pieces {
                for third in pieces {
                    let pattern = format!("{first}{second}{third}");
                    let Some(shape) = LikeShape::of(&pattern) else { continue };
                    checked += 1;
                    for text in texts {
                        let expected =
                            crate::execution::types::with_like_regex(&pattern, |re| re.is_match(text)).unwrap();
                        assert_eq!(shape.matches(text.as_bytes()), expected, "{pattern:?} on {text:?}");
                    }
                }
            }
        }
        assert!(checked > 100, "{checked}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::simd::padded_vec::PaddedVecBuilder;

    #[test]
    fn complex_predicate_preserves_scope_shadowing_masks_and_errors() {
        use crate::syntax::ast::CastType;
        let values = vec![
            Value::String("12".into()),
            Value::Null,
            Value::Missing,
            Value::String("bad".into()),
        ];
        let mut batch = mixed_batch(values);
        batch.names.insert(0, "value".into());
        batch.columns.insert(
            0,
            crate::execution::json_batch_scan::typed_column(vec![Value::Int(99); 4]),
        );
        batch.names.push("unrelated".into());
        batch.columns.push(crate::execution::json_batch_scan::typed_column(vec![
            Value::String(
                "unrelated payload ".repeat(512).into()
            );
            4
        ]));
        let scope = [("value".into(), Value::Int(77)), ("minimum".into(), Value::Int(10))]
            .into_iter()
            .collect();
        let registry = Arc::new(crate::functions::register_all().unwrap());
        let cast = Expression::Cast(Box::new(variable("value")), CastType::Int);
        let invalid = Formula::ExpressionPredicate(Box::new(Expression::Function("unknown".into(), vec![])));
        for formula in [
            Formula::Predicate(
                Relation::MoreThan,
                Box::new(cast.clone()),
                Box::new(variable("minimum")),
            ),
            Formula::IsMissing(Box::new(cast.clone())),
            Formula::IsNull(Box::new(cast.clone())),
            Formula::In(
                Box::new(cast.clone()),
                vec![
                    Expression::Constant(Value::Int(12)),
                    Expression::Function("unknown".into(), vec![]),
                ],
            ),
            Formula::And(Box::new(Formula::Constant(false)), Box::new(invalid.clone())),
            Formula::Or(Box::new(Formula::Constant(true)), Box::new(invalid)),
        ] {
            for row in 0..batch.len {
                let mut active = Bitmap::all_unset(batch.len);
                active.set(row);
                batch.selection = crate::simd::selection::SelectionVector::Bitmap(active);
                let variables = batch
                    .names
                    .iter()
                    .zip(&batch.columns)
                    .map(|(name, column)| (name.clone(), BatchToRowAdapter::extract_value(column, row)))
                    .collect();
                let expected = formula.evaluate_in_scope(&variables, &scope, &registry);
                let actual = evaluate_batch_predicate(&formula, &batch, &scope, &registry);
                match (actual, expected) {
                    (Ok(actual), Ok(expected)) => assert_eq!(actual.is_set(row), expected == Some(true)),
                    (Err(actual), Err(expected)) => assert_eq!(
                        format!("{actual:?}"),
                        format!("{:?}", crate::execution::types::StreamError::from(expected))
                    ),
                    _ => panic!("predicate success/error mismatch: {formula:?}, row {row}"),
                }
            }
        }
    }

    fn variable(name: &str) -> Expression {
        Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(name.into())]))
    }

    /// The bitmap evaluator raises the error of the first operand that fails anywhere in the
    /// batch; the row filter raises that of the first row that fails.
    #[test]
    fn in_row_order_reports_the_first_failing_row_and_the_rows_before_it() {
        use crate::execution::types::Named;
        use crate::simd::selection::SelectionVector;
        let column = crate::execution::json_batch_scan::typed_column;
        // Row 0 passes, row 1 does not, row 2 fails `s like 'a%'`, row 3 overflows `x + 1`.
        let mut batch = ColumnBatch {
            columns: vec![
                column(vec![Value::Int(1), Value::Int(1), Value::Int(1), Value::Int(i64::MAX)]),
                column(vec![
                    Value::String("ab".into()),
                    Value::String("cd".into()),
                    Value::Int(5),
                    Value::String("ab".into()),
                ]),
            ],
            names: vec!["x".into(), "s".into()],
            selection: SelectionVector::All,
            len: 4,
        };
        let plus_one = Expression::Function(
            "plus".into(),
            vec![
                Named::Expression(variable("x"), None),
                Named::Expression(Expression::Constant(Value::Int(1)), None),
            ],
        );
        let formula = Formula::And(
            Box::new(Formula::Predicate(
                Relation::MoreThan,
                Box::new(plus_one),
                Box::new(Expression::Constant(Value::Int(0))),
            )),
            Box::new(Formula::Like(
                Box::new(variable("s")),
                Box::new(Expression::Constant(Value::String("a%".into()))),
            )),
        );
        let registry = Arc::new(crate::functions::register_all().unwrap());
        let scope = Variables::new();
        let overflow = "Numeric result exceeds the 64-bit integer range";
        let rows = |bitmap: &Bitmap| (0..4).filter(|&row| bitmap.is_set(row)).collect::<Vec<_>>();

        let batch_error = evaluate_batch_predicate(&formula, &batch, &scope, &registry)
            .err()
            .unwrap();
        assert_eq!(
            batch_error.to_string(),
            overflow,
            "the left operand fails first, on row 3"
        );
        let failure = evaluate_batch_predicate_in_row_order(&formula, &batch, &scope, &registry)
            .err()
            .unwrap();
        assert_eq!(failure.error.to_string(), "Type Mismatch", "row 2 fails first");
        assert_eq!(rows(&failure.passed), [0]);

        // Inactive rows are not evaluated: without row 2, row 3 is the first failing row.
        let mut active = Bitmap::all_set(4);
        active.unset(2);
        batch.selection = SelectionVector::Bitmap(active);
        let failure = evaluate_batch_predicate_in_row_order(&formula, &batch, &scope, &registry)
            .err()
            .unwrap();
        assert_eq!(failure.error.to_string(), overflow);
        assert_eq!(rows(&failure.passed), [0]);

        // Without a failing row both entry points give the same rows.
        let mut active = Bitmap::all_unset(4);
        active.set(0);
        active.set(1);
        batch.selection = SelectionVector::Bitmap(active);
        let expected = evaluate_batch_predicate(&formula, &batch, &scope, &registry).unwrap();
        let actual = evaluate_batch_predicate_in_row_order(&formula, &batch, &scope, &registry)
            .ok()
            .unwrap();
        assert_eq!(rows(&actual), rows(&expected));
        assert_eq!(rows(&actual), [0]);
    }

    fn mixed_batch(values: Vec<Value>) -> ColumnBatch {
        let len = values.len();
        ColumnBatch {
            columns: vec![TypedColumn::Mixed {
                data: values,
                null: Bitmap::all_set(len),
                missing: Bitmap::all_set(len),
            }],
            names: vec!["value".into()],
            selection: crate::simd::selection::SelectionVector::All,
            len,
        }
    }

    #[test]
    fn test_batch_predicate_nullable_logic_matches_scalar() {
        let batch = mixed_batch(vec![Value::Int(1), Value::Int(0), Value::Null, Value::Missing]);
        let eq = Formula::Predicate(
            Relation::Equal,
            Box::new(variable("value")),
            Box::new(Expression::Constant(Value::Int(1))),
        );
        let registry = Arc::new(crate::functions::register_all().unwrap());
        let formulas = [
            Formula::Not(Box::new(eq.clone())),
            Formula::Not(Box::new(Formula::And(
                Box::new(eq.clone()),
                Box::new(Formula::Constant(true)),
            ))),
            Formula::Not(Box::new(Formula::Or(
                Box::new(eq.clone()),
                Box::new(Formula::Constant(false)),
            ))),
            Formula::Or(
                Box::new(eq.clone()),
                Box::new(Formula::IsMissing(Box::new(variable("value")))),
            ),
            Formula::IsNull(Box::new(variable("value"))),
            Formula::IsMissing(Box::new(variable("value"))),
            Formula::Predicate(
                Relation::NotEqual,
                Box::new(variable("value")),
                Box::new(Expression::Constant(Value::Null)),
            ),
        ];
        for formula in formulas {
            let actual = evaluate_batch_predicate(&formula, &batch, &Variables::new(), &registry).unwrap();
            for row in 0..batch.len {
                let vars = [("value".into(), BatchToRowAdapter::extract_value(&batch.columns[0], row))]
                    .into_iter()
                    .collect();
                let expected = formula.evaluate(&vars, &registry).unwrap() == Some(true);
                assert_eq!(actual.is_set(row), expected, "{formula:?} row {row}");
            }
        }
    }

    #[test]
    fn test_batch_predicate_preserves_errors_and_short_circuiting() {
        let batch = mixed_batch(vec![Value::Null]);
        let registry = Arc::new(crate::functions::register_all().unwrap());
        let error = Formula::Like(
            Box::new(Expression::Constant(Value::Int(1))),
            Box::new(Expression::Constant(Value::String("%".into()))),
        );
        assert!(evaluate_batch_predicate(&error, &batch, &Variables::new(), &registry).is_err());
        let unknown = Formula::Predicate(
            Relation::Equal,
            Box::new(variable("value")),
            Box::new(Expression::Constant(Value::Int(1))),
        );
        assert!(
            evaluate_batch_predicate(
                &Formula::And(Box::new(unknown), Box::new(error.clone())),
                &batch,
                &Variables::new(),
                &registry
            )
            .is_err()
        );
        for formula in [
            Formula::And(Box::new(Formula::Constant(false)), Box::new(error.clone())),
            Formula::Or(Box::new(Formula::Constant(true)), Box::new(error)),
        ] {
            assert!(evaluate_batch_predicate(&formula, &batch, &Variables::new(), &registry).is_ok());
        }
        let ordering = Formula::Predicate(
            Relation::MoreThan,
            Box::new(variable("value")),
            Box::new(Expression::Constant(Value::Int(0))),
        );
        let batch = mixed_batch(vec![Value::String("wrong type".into())]);
        assert!(evaluate_batch_predicate(&ordering, &batch, &Variables::new(), &registry).is_err());
    }

    #[test]
    fn test_batch_predicate_masked_dictionary_like_with_scope_pattern() {
        let mut batch = make_dict_string_batch(&["Chrome", "Safari", "Chrome", "Chrome"]);
        if let TypedColumn::DictUtf8 { null, missing, .. } = &mut batch.columns[0] {
            null.unset(2);
            missing.unset(3);
        }
        let registry = Arc::new(crate::functions::register_all().unwrap());
        let variables = [("pattern".into(), Value::String("%Chrome%".into()))]
            .into_iter()
            .collect();
        let formula = Formula::And(
            Box::new(Formula::IsNotMissing(Box::new(variable("status")))),
            Box::new(Formula::Not(Box::new(Formula::Like(
                Box::new(variable("status")),
                Box::new(variable("pattern")),
            )))),
        );
        let actual = evaluate_batch_predicate(&formula, &batch, &variables, &registry).unwrap();
        assert_eq!(actual.count_ones(), 1);
        assert!(actual.is_set(1));
    }

    #[test]
    fn test_batch_predicate_selection_does_not_evaluate_inactive_errors() {
        let mut batch = mixed_batch(vec![Value::String("ok".into()), Value::Int(1)]);
        let mut selected = Bitmap::all_unset(2);
        selected.set(0);
        batch.selection = crate::simd::selection::SelectionVector::Bitmap(selected);
        let formula = Formula::Like(
            Box::new(variable("value")),
            Box::new(Expression::Constant(Value::String("%".into()))),
        );
        let registry = Arc::new(crate::functions::register_all().unwrap());
        let actual = evaluate_batch_predicate(&formula, &batch, &Variables::new(), &registry).unwrap();
        assert_eq!(actual.count_ones(), 1);
    }

    #[test]
    fn test_batch_predicate_complete_three_valued_truth_tables() {
        let states = [Value::Boolean(true), Value::Boolean(false), Value::Null, Value::Missing];
        let mut left = Vec::new();
        let mut right = Vec::new();
        for a in &states {
            for b in &states {
                left.push(a.clone());
                right.push(b.clone());
            }
        }
        let len = left.len();
        let batch = ColumnBatch {
            columns: [left, right]
                .into_iter()
                .map(|data| TypedColumn::Mixed {
                    data,
                    null: Bitmap::all_set(len),
                    missing: Bitmap::all_set(len),
                })
                .collect(),
            names: vec!["left".into(), "right".into()],
            selection: crate::simd::selection::SelectionVector::All,
            len,
        };
        let left = Formula::ExpressionPredicate(Box::new(variable("left")));
        let right = Formula::ExpressionPredicate(Box::new(variable("right")));
        let registry = Arc::new(crate::functions::register_all().unwrap());
        for formula in [
            Formula::And(Box::new(left.clone()), Box::new(right.clone())),
            Formula::Or(Box::new(left), Box::new(right)),
        ] {
            for formula in [formula.clone(), Formula::Not(Box::new(formula))] {
                let result = evaluate_batch_predicate(&formula, &batch, &Variables::new(), &registry).unwrap();
                for row in 0..len {
                    let vars = batch
                        .names
                        .iter()
                        .zip(&batch.columns)
                        .map(|(name, col)| (name.clone(), BatchToRowAdapter::extract_value(col, row)))
                        .collect();
                    assert_eq!(
                        result.is_set(row),
                        formula.evaluate(&vars, &registry).unwrap() == Some(true),
                        "{formula:?} row {row}"
                    );
                }
            }
        }
    }

    fn make_string_batch(values: &[&str]) -> ColumnBatch {
        let len = values.len();
        let mut data_builder = PaddedVecBuilder::<u8>::new();
        let mut offsets_builder = PaddedVecBuilder::<u32>::with_capacity(len + 1);
        offsets_builder.push(0);
        for s in values {
            data_builder.extend_from_slice(s.as_bytes());
            offsets_builder.push(data_builder.len() as u32);
        }
        let col = TypedColumn::Utf8 {
            data: data_builder.seal(),
            offsets: offsets_builder.seal(),
            null: Bitmap::all_set(len),
            missing: Bitmap::all_set(len),
        };
        ColumnBatch {
            columns: vec![col],
            names: vec!["status".to_string()],
            selection: crate::simd::selection::SelectionVector::All,
            len,
        }
    }

    fn make_int_batch(values: &[i64]) -> ColumnBatch {
        use crate::simd::padded_vec::PaddedVec;
        let len = values.len();
        let col = TypedColumn::Int64 {
            data: PaddedVec::from_vec(values.to_vec()),
            null: Bitmap::all_set(len),
            missing: Bitmap::all_set(len),
        };
        ColumnBatch {
            columns: vec![col],
            names: vec!["code".to_string()],
            selection: crate::simd::selection::SelectionVector::All,
            len,
        }
    }

    #[test]
    fn test_evaluate_string_equality() {
        let batch = make_string_batch(&["200", "404", "200", "500"]);
        let formula = Formula::Predicate(
            Relation::Equal,
            Box::new(Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(
                "status".to_string(),
            )]))),
            Box::new(Expression::Constant(Value::String("200".to_string().into()))),
        );
        let registry = Arc::new(crate::functions::register_all().unwrap());
        let result = evaluate_batch_predicate(&formula, &batch, &Variables::new(), &registry).unwrap();
        assert_eq!(result.count_ones(), 2);
        assert!(result.is_set(0));
        assert!(!result.is_set(1));
        assert!(result.is_set(2));
        assert!(!result.is_set(3));
    }

    #[test]
    fn test_evaluate_int_greater_than() {
        let batch = make_int_batch(&[100, 200, 300, 400]);
        let formula = Formula::Predicate(
            Relation::MoreThan,
            Box::new(Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(
                "code".to_string(),
            )]))),
            Box::new(Expression::Constant(Value::Int(200))),
        );
        let registry = Arc::new(crate::functions::register_all().unwrap());
        let result = evaluate_batch_predicate(&formula, &batch, &Variables::new(), &registry).unwrap();
        assert_eq!(result.count_ones(), 2); // 300, 400
        assert!(!result.is_set(0));
        assert!(!result.is_set(1));
        assert!(result.is_set(2));
        assert!(result.is_set(3));
    }

    #[test]
    fn test_evaluate_and() {
        let batch = make_int_batch(&[100, 200, 300, 400]);
        let f1 = Formula::Predicate(
            Relation::GreaterEqual,
            Box::new(Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(
                "code".to_string(),
            )]))),
            Box::new(Expression::Constant(Value::Int(200))),
        );
        let f2 = Formula::Predicate(
            Relation::LessEqual,
            Box::new(Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(
                "code".to_string(),
            )]))),
            Box::new(Expression::Constant(Value::Int(300))),
        );
        let formula = Formula::And(Box::new(f1), Box::new(f2));
        let registry = Arc::new(crate::functions::register_all().unwrap());
        let result = evaluate_batch_predicate(&formula, &batch, &Variables::new(), &registry).unwrap();
        assert_eq!(result.count_ones(), 2); // 200, 300
    }

    #[test]
    fn test_evaluate_not() {
        let batch = make_int_batch(&[100, 200, 300]);
        let inner = Formula::Predicate(
            Relation::Equal,
            Box::new(Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(
                "code".to_string(),
            )]))),
            Box::new(Expression::Constant(Value::Int(200))),
        );
        let formula = Formula::Not(Box::new(inner));
        let registry = Arc::new(crate::functions::register_all().unwrap());
        let result = evaluate_batch_predicate(&formula, &batch, &Variables::new(), &registry).unwrap();
        assert_eq!(result.count_ones(), 2); // 100, 300
    }

    #[test]
    fn test_evaluate_constant_true() {
        let batch = make_int_batch(&[1, 2, 3]);
        let registry = Arc::new(crate::functions::register_all().unwrap());
        let result = evaluate_batch_predicate(&Formula::Constant(true), &batch, &Variables::new(), &registry).unwrap();
        assert_eq!(result.count_ones(), 3);
    }

    #[test]
    fn test_evaluate_constant_false() {
        let batch = make_int_batch(&[1, 2, 3]);
        let registry = Arc::new(crate::functions::register_all().unwrap());
        let result = evaluate_batch_predicate(&Formula::Constant(false), &batch, &Variables::new(), &registry).unwrap();
        assert_eq!(result.count_ones(), 0);
    }

    #[test]
    fn test_and_short_circuit_skips_right() {
        // Left side: code == 999 (no rows match)
        // Right side: anything (should never be evaluated)
        let batch = make_int_batch(&[100, 200, 300, 400]);
        let left = Formula::Predicate(
            Relation::Equal,
            Box::new(Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(
                "code".to_string(),
            )]))),
            Box::new(Expression::Constant(Value::Int(999))),
        );
        let right = Formula::Predicate(
            Relation::MoreThan,
            Box::new(Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(
                "code".to_string(),
            )]))),
            Box::new(Expression::Constant(Value::Int(0))),
        );
        let formula = Formula::And(Box::new(left), Box::new(right));
        let registry = Arc::new(crate::functions::register_all().unwrap());
        let result = evaluate_batch_predicate(&formula, &batch, &Variables::new(), &registry).unwrap();
        assert_eq!(result.count_ones(), 0);
    }

    fn make_dict_string_batch(values: &[&str]) -> ColumnBatch {
        use crate::simd::padded_vec::PaddedVec;
        let len = values.len();
        // Build dictionary from unique values
        let mut dict_map: hashbrown::HashMap<&str, u16> = hashbrown::HashMap::new();
        let mut dict_entries: Vec<&str> = Vec::new();
        let mut codes: Vec<u16> = Vec::with_capacity(len);
        for &v in values {
            let next = dict_map.len() as u16;
            let code = *dict_map.entry(v).or_insert_with(|| {
                dict_entries.push(v);
                next
            });
            codes.push(code);
        }
        let mut dict_data_builder = PaddedVecBuilder::<u8>::new();
        let mut dict_offsets_builder = PaddedVecBuilder::<u32>::with_capacity(dict_entries.len() + 1);
        dict_offsets_builder.push(0);
        for e in &dict_entries {
            dict_data_builder.extend_from_slice(e.as_bytes());
            dict_offsets_builder.push(dict_data_builder.len() as u32);
        }
        let col = TypedColumn::DictUtf8 {
            dict_data: dict_data_builder.seal(),
            dict_offsets: dict_offsets_builder.seal(),
            codes: PaddedVec::from_vec(codes),
            null: Bitmap::all_set(len),
            missing: Bitmap::all_set(len),
        };
        ColumnBatch {
            columns: vec![col],
            names: vec!["status".to_string()],
            selection: crate::simd::selection::SelectionVector::All,
            len,
        }
    }

    #[test]
    fn test_dict_utf8_equality() {
        let batch = make_dict_string_batch(&["200", "404", "200", "500", "200"]);
        let formula = Formula::Predicate(
            Relation::Equal,
            Box::new(Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(
                "status".to_string(),
            )]))),
            Box::new(Expression::Constant(Value::String("200".to_string().into()))),
        );
        let registry = Arc::new(crate::functions::register_all().unwrap());
        let result = evaluate_batch_predicate(&formula, &batch, &Variables::new(), &registry).unwrap();
        assert_eq!(result.count_ones(), 3);
        assert!(result.is_set(0));
        assert!(!result.is_set(1));
        assert!(result.is_set(2));
        assert!(!result.is_set(3));
        assert!(result.is_set(4));
    }

    #[test]
    fn test_dict_utf8_not_equal() {
        let batch = make_dict_string_batch(&["200", "404", "200", "500"]);
        let formula = Formula::Predicate(
            Relation::NotEqual,
            Box::new(Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(
                "status".to_string(),
            )]))),
            Box::new(Expression::Constant(Value::String("200".to_string().into()))),
        );
        let registry = Arc::new(crate::functions::register_all().unwrap());
        let result = evaluate_batch_predicate(&formula, &batch, &Variables::new(), &registry).unwrap();
        assert_eq!(result.count_ones(), 2);
        assert!(result.is_set(1)); // "404"
        assert!(result.is_set(3)); // "500"
    }

    #[test]
    fn test_dict_utf8_ordering() {
        let batch = make_dict_string_batch(&["apple", "banana", "cherry", "apple", "date"]);
        let formula = Formula::Predicate(
            Relation::MoreThan,
            Box::new(Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(
                "status".to_string(),
            )]))),
            Box::new(Expression::Constant(Value::String("banana".to_string().into()))),
        );
        let registry = Arc::new(crate::functions::register_all().unwrap());
        let result = evaluate_batch_predicate(&formula, &batch, &Variables::new(), &registry).unwrap();
        assert_eq!(result.count_ones(), 2);
        assert!(result.is_set(2)); // "cherry"
        assert!(result.is_set(4)); // "date"
    }

    #[test]
    fn test_dict_utf8_no_match() {
        let batch = make_dict_string_batch(&["200", "404", "200"]);
        let formula = Formula::Predicate(
            Relation::Equal,
            Box::new(Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(
                "status".to_string(),
            )]))),
            Box::new(Expression::Constant(Value::String("999".to_string().into()))),
        );
        let registry = Arc::new(crate::functions::register_all().unwrap());
        let result = evaluate_batch_predicate(&formula, &batch, &Variables::new(), &registry).unwrap();
        assert_eq!(result.count_ones(), 0);
    }
    #[test]
    fn test_batch_predicate_boolean_column_compares_scoped_literal() {
        let mut bits = Bitmap::all_unset(2);
        bits.set(0);
        let batch = ColumnBatch {
            columns: vec![TypedColumn::Boolean {
                data: bits,
                null: Bitmap::all_set(2),
                missing: Bitmap::all_set(2),
            }],
            names: vec!["keep".into()],
            selection: crate::simd::selection::SelectionVector::All,
            len: 2,
        };
        let mut scope = Variables::new();
        scope.insert("const_000000000".into(), Value::Boolean(true));
        let formula = Formula::Predicate(
            Relation::Equal,
            Box::new(variable("keep")),
            Box::new(variable("const_000000000")),
        );
        let actual = evaluate_batch_predicate(&formula, &batch, &scope, &Arc::new(FunctionRegistry::new())).unwrap();
        assert!(actual.is_set(0));
        assert!(!actual.is_set(1));
    }
    #[test]
    fn test_batch_predicate_scoped_numeric_literal_preserves_masks_and_shadowing() {
        use crate::simd::padded_vec::PaddedVec;
        let mut null = Bitmap::all_set(3);
        null.unset(2);
        let batch = ColumnBatch {
            columns: vec![TypedColumn::Int64 {
                data: PaddedVec::from_vec(vec![1, 3, 0]),
                null,
                missing: Bitmap::all_set(3),
            }],
            names: vec!["x".into()],
            selection: crate::simd::selection::SelectionVector::All,
            len: 3,
        };
        let mut scope = Variables::new();
        scope.insert("bound".into(), Value::Int(2));
        scope.insert("x".into(), Value::Int(99));
        let formula = Formula::Not(Box::new(Formula::Predicate(
            Relation::MoreThan,
            Box::new(variable("x")),
            Box::new(variable("bound")),
        )));
        let actual = evaluate_batch_predicate(&formula, &batch, &scope, &Arc::new(FunctionRegistry::new())).unwrap();
        assert!(actual.is_set(0));
        assert!(!actual.is_set(1));
        assert!(!actual.is_set(2));
    }

    #[test]
    fn batch_in_and_not_in_match_row_semantics_across_column_types() {
        let registry = Arc::new(crate::functions::register_all().unwrap());
        let string = |s: &str| Value::String(s.into());
        let constant = Expression::Constant;
        // Every typed layout the scanner produces, each with NULL and MISSING rows.
        let column_values: Vec<Vec<Value>> = vec![
            vec![
                string("us-east-1"),
                string("eu-west-1"),
                string("us-west-2"),
                Value::Null,
                Value::Missing,
                string(""),
            ],
            vec![
                Value::Int(1),
                Value::Int(0),
                Value::Int(-7),
                Value::Null,
                Value::Missing,
                Value::Int(9_007_199_254_740_993),
            ],
            // Float column without NaN: typed kernels compare these rows.
            vec![
                Value::Float(1.0.into()),
                Value::Float((-0.0).into()),
                Value::Float(3.5.into()),
                Value::Null,
                Value::Missing,
                Value::Float(9_007_199_254_740_992.0.into()),
            ],
            // Float column with NaN rows: NaN = NaN under Value equality, unlike IEEE kernels.
            vec![
                Value::Float(1.0.into()),
                Value::Float(f64::NAN.into()),
                Value::Float((-0.0).into()),
                Value::Null,
                Value::Missing,
                Value::Float(2.5.into()),
            ],
            vec![
                Value::Int(1),
                string("us-east-1"),
                Value::Boolean(true),
                Value::Null,
                Value::Missing,
                Value::Float(1.0.into()),
            ],
        ];
        let item_lists: Vec<Vec<Expression>> = vec![
            vec![constant(string("us-east-1")), constant(string("eu-west-1"))],
            vec![constant(string("us-east-1")), constant(Value::Null)],
            vec![constant(Value::Null)],
            vec![constant(Value::Missing), constant(string("absent"))],
            vec![constant(Value::Int(1)), constant(Value::Int(2))],
            // Unified numeric equality: Int64(1) == Float64(1.0), 2^53+1 != 2^53.0.
            vec![
                constant(Value::Float(1.0.into())),
                constant(Value::Int(0)),
                constant(Value::Float(9_007_199_254_740_992.0.into())),
            ],
            vec![constant(Value::Float(f64::NAN.into()))],
            vec![constant(Value::Float(0.0.into()))],
            vec![
                constant(Value::Boolean(true)),
                constant(string("us-east-1")),
                constant(Value::Int(1)),
            ],
            vec![],
            // A non-constant item keeps the bound row fallback on this list.
            vec![
                constant(string("12")),
                Expression::Cast(Box::new(constant(string("12"))), crate::syntax::ast::CastType::Int),
            ],
        ];
        let mut batches: Vec<ColumnBatch> = column_values
            .iter()
            .map(|values| {
                let len = values.len();
                ColumnBatch {
                    columns: vec![crate::execution::json_batch_scan::typed_column(values.clone())],
                    names: vec!["value".into()],
                    selection: crate::simd::selection::SelectionVector::All,
                    len,
                }
            })
            .collect();
        let mut dict_batch = make_dict_string_batch(&["us-east-1", "eu-west-1", "us-west-2", "us-east-1"]);
        dict_batch.names[0] = "value".into();
        if let TypedColumn::DictUtf8 { null, missing, .. } = &mut dict_batch.columns[0] {
            null.unset(2);
            missing.unset(3);
        }
        batches.push(dict_batch);
        for batch in &batches {
            for items in &item_lists {
                let membership = Formula::In(Box::new(variable("value")), items.clone());
                let exclusion = Formula::NotIn(Box::new(variable("value")), items.clone());
                for formula in [
                    membership.clone(),
                    exclusion.clone(),
                    // NOT turns UNKNOWN-versus-FALSE confusions into visible rows.
                    Formula::Not(Box::new(membership)),
                    Formula::Not(Box::new(exclusion)),
                ] {
                    let actual = evaluate_batch_predicate(&formula, batch, &Variables::new(), &registry).unwrap();
                    for row in 0..batch.len {
                        let vars = [("value".into(), BatchToRowAdapter::extract_value(&batch.columns[0], row))]
                            .into_iter()
                            .collect();
                        let expected = formula.evaluate(&vars, &registry).unwrap() == Some(true);
                        assert_eq!(actual.is_set(row), expected, "{formula:?} row {row}");
                    }
                }
            }
        }
    }

    #[test]
    fn batch_in_respects_selection_and_scope_shadowing() {
        let registry = Arc::new(crate::functions::register_all().unwrap());
        let string = |s: &str| Value::String(s.into());
        let values = vec![
            string("us-east-1"),
            string("eu-west-1"),
            string("us-west-2"),
            Value::Null,
            string("us-east-1"),
        ];
        let len = values.len();
        let mut active = Bitmap::all_unset(len);
        active.set(1);
        active.set(2);
        active.set(3);
        let batch = ColumnBatch {
            columns: vec![crate::execution::json_batch_scan::typed_column(values)],
            names: vec!["value".into()],
            selection: crate::simd::selection::SelectionVector::Bitmap(active.clone()),
            len,
        };
        // The scope also binds "value"; the batch column must shadow it.
        let scope: Variables = [
            ("value".into(), string("us-east-1")),
            ("external".into(), string("eu-west-1")),
        ]
        .into_iter()
        .collect();
        let column_subject = Formula::In(
            Box::new(variable("value")),
            vec![Expression::Constant(string("us-east-1"))],
        );
        let scope_subject = Formula::NotIn(
            Box::new(variable("external")),
            vec![Expression::Constant(string("us-west-2"))],
        );
        for formula in [column_subject, scope_subject] {
            let actual = evaluate_batch_predicate(&formula, &batch, &scope, &registry).unwrap();
            for row in 0..len {
                let vars = [("value".into(), BatchToRowAdapter::extract_value(&batch.columns[0], row))]
                    .into_iter()
                    .collect();
                let expected =
                    active.is_set(row) && formula.evaluate_in_scope(&vars, &scope, &registry).unwrap() == Some(true);
                assert_eq!(actual.is_set(row), expected, "{formula:?} row {row}");
            }
        }
    }

    #[test]
    fn computed_like_in_inset_and_is_null_kernels_match_row_evaluator() {
        use crate::execution::semi_join::SemiJoinSet;
        use crate::execution::types::Named;
        use crate::simd::padded_vec::PaddedVec;
        use crate::syntax::ast::CastType;

        let registry = Arc::new(crate::functions::register_all().unwrap());
        let s = |v: &str| Value::String(v.into());
        let str_vals = vec![
            s("GET"),
            s("/API/V1/Resource/10"),
            s("POST"),
            Value::Null,
            Value::Missing,
            s("/api/v2/other"),
            s("get"),
        ];
        let int_vals = vec![
            Value::Int(100),
            Value::Int(200),
            Value::Null,
            Value::Missing,
            Value::Int(250),
            Value::Int(100),
            Value::Int(0),
        ];
        let len = str_vals.len();
        let utf8_col = crate::execution::json_batch_scan::typed_column(str_vals.clone());
        let dict_col = {
            let mut dict_data = Vec::new();
            let mut dict_offsets = vec![0u32];
            let entries = ["GET", "/API/V1/Resource/10", "POST", "/api/v2/other", "get"];
            for e in entries {
                dict_data.extend_from_slice(e.as_bytes());
                dict_offsets.push(dict_data.len() as u32);
            }
            let mut null = Bitmap::all_set(len);
            null.unset(3);
            let mut missing = Bitmap::all_set(len);
            missing.unset(4);
            TypedColumn::DictUtf8 {
                dict_data: PaddedVec::from_vec(dict_data),
                dict_offsets: PaddedVec::from_vec(dict_offsets),
                codes: PaddedVec::from_vec(vec![0, 1, 2, 0, 0, 3, 4]),
                null,
                missing,
            }
        };
        let int_col = crate::execution::json_batch_scan::typed_column(int_vals);

        let lower_s = Expression::Function("lower".into(), vec![Named::Expression(variable("s"), None)]);
        let doubled_x = Expression::Function(
            "Times".into(),
            vec![
                Named::Expression(variable("x"), None),
                Named::Expression(Expression::Constant(Value::Int(2)), None),
            ],
        );

        let set_no_null = Arc::new(SemiJoinSet::from_values(vec![s("get"), s("post")]));
        let set_with_null = Arc::new(SemiJoinSet::from_values(vec![s("get"), Value::Null]));

        let formulas = vec![
            // Computed LIKE & NOT LIKE (both prefix fast shape and `_` regex shape)
            Formula::Like(
                Box::new(lower_s.clone()),
                Box::new(Expression::Constant(s("/api/v1/%"))),
            ),
            Formula::NotLike(
                Box::new(lower_s.clone()),
                Box::new(Expression::Constant(s("/api/v1/%"))),
            ),
            Formula::Not(Box::new(Formula::Like(
                Box::new(lower_s.clone()),
                Box::new(Expression::Constant(s("g_t"))),
            ))),
            // Computed IN & NOT IN (strings + NULL in list + Int64 arithmetic + float-equal item)
            Formula::In(
                Box::new(lower_s.clone()),
                vec![Expression::Constant(s("get")), Expression::Constant(s("post"))],
            ),
            Formula::NotIn(
                Box::new(lower_s.clone()),
                vec![Expression::Constant(s("get")), Expression::Constant(Value::Null)],
            ),
            Formula::Not(Box::new(Formula::In(
                Box::new(doubled_x.clone()),
                vec![
                    Expression::Constant(Value::Int(200)),
                    Expression::Constant(Value::Float(ordered_float::OrderedFloat(400.0))),
                ],
            ))),
            Formula::In(
                Box::new(doubled_x.clone()),
                vec![Expression::Constant(Value::Int(200)), Expression::Constant(Value::Null)],
            ),
            // Computed InSet (IN / NOT IN subquery)
            Formula::InSet {
                expr: Box::new(lower_s.clone()),
                set: set_no_null.clone(),
                negated: false,
            },
            Formula::InSet {
                expr: Box::new(lower_s.clone()),
                set: set_no_null,
                negated: true,
            },
            Formula::InSet {
                expr: Box::new(lower_s.clone()),
                set: set_with_null.clone(),
                negated: false,
            },
            Formula::InSet {
                expr: Box::new(lower_s.clone()),
                set: set_with_null,
                negated: true,
            },
            // Computed IS [NOT] NULL / MISSING
            Formula::IsNull(Box::new(lower_s.clone())),
            Formula::IsNotNull(Box::new(lower_s.clone())),
            Formula::IsMissing(Box::new(lower_s.clone())),
            Formula::IsNotMissing(Box::new(lower_s)),
            Formula::IsNull(Box::new(doubled_x.clone())),
            Formula::IsMissing(Box::new(doubled_x)),
        ];

        for (label, s_col) in [("utf8", utf8_col), ("dict", dict_col)] {
            let batch = ColumnBatch {
                columns: vec![s_col, int_col.clone()],
                names: vec!["s".into(), "x".into()],
                selection: crate::simd::selection::SelectionVector::All,
                len,
            };
            for formula in &formulas {
                let actual = evaluate_batch_predicate(formula, &batch, &Variables::new(), &registry).unwrap();
                for row in 0..len {
                    let vars: Variables = [
                        ("s".into(), BatchToRowAdapter::extract_value(&batch.columns[0], row)),
                        ("x".into(), BatchToRowAdapter::extract_value(&batch.columns[1], row)),
                    ]
                    .into_iter()
                    .collect();
                    let expected = formula.evaluate(&vars, &registry).unwrap() == Some(true);
                    assert_eq!(actual.is_set(row), expected, "{label} {formula:?} row {row}");
                }
            }
        }

        // Error-order frontier check: failing CAST inside IN falls back cleanly and reports the first active error.
        let bad_col = crate::execution::json_batch_scan::typed_column(vec![s("10"), s("bad"), s("20")]);
        let bad_batch = ColumnBatch {
            columns: vec![bad_col],
            names: vec!["s".into()],
            selection: crate::simd::selection::SelectionVector::All,
            len: 3,
        };
        let cast_in = Formula::In(
            Box::new(Expression::Cast(Box::new(variable("s")), CastType::Int)),
            vec![Expression::Constant(Value::Int(10))],
        );
        let failure = evaluate_batch_predicate_in_row_order(&cast_in, &bad_batch, &Variables::new(), &registry)
            .expect_err("row 1 CAST('bad' AS INT) must fail");
        assert_eq!(failure.failed_row, 1);
        assert!(failure.passed.is_set(0));
        assert!(!failure.passed.is_set(1));
    }
}
