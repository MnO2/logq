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
//! at. `lean/Logq/Kernel.lean` proves this (`frontier_eq_rowMajor`), and that the conditions
//! (`truthColumn_spec`), `CASE` on selection masks (`caseColumn_spec`) and the checked `Int64`
//! kernel (`arithColumn_spec`) keep it. The other kernels are tested against the bound row
//! evaluator on every value kind (the tests of this module).

use crate::common::types::{Value, Variables};
use crate::execution::batch::{ColumnBatch, ColumnScope, TypedColumn};
use crate::execution::batch_expression::{BoundExpression, BoundFormula};
use crate::execution::types::{ExpressionError, Formula, cast_value};
use crate::functions::FunctionRegistry;
use crate::functions::registry::BuiltinKernel;
use crate::simd::bitmap::Bitmap;
use crate::simd::padded_vec::PaddedVec;
use crate::syntax::ast::CastType;
use compact_str::CompactString;
use std::borrow::Cow;
use std::io::Write;
use std::sync::Arc;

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
    fn fail(&mut self, row: usize, error: ExpressionError) {
        debug_assert!(row < self.limit);
        self.limit = row;
        self.error = Some(error);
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
fn first_set_below(rows: &Bitmap, limit: usize) -> Option<usize> {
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
fn rows_before(rows: &Bitmap, limit: usize) -> Bitmap {
    let mut rows = rows.clone();
    let word = limit / 64;
    if word < rows.words.len() {
        rows.words[word] &= (1u64 << (limit % 64)) - 1;
        rows.words[word + 1..].fill(0);
    }
    rows
}

/// The rows set in `rows`, in ascending order.
fn set_rows(rows: &Bitmap) -> impl Iterator<Item = usize> + '_ {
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
            Self::Column { path, next_segment, .. } => *next_segment >= path.path_segments.len(),
            Self::Function {
                function, arguments, ..
            } => {
                function.as_ref().is_some_and(|function| function.kernel().is_some())
                    && arguments.iter().all(Self::has_kernel_shape)
            }
            Self::Cast(inner, _) => inner.has_kernel_shape(),
            Self::Branch(branches, otherwise) => {
                branches.iter().all(|branch| branch.value.has_kernel_shape())
                    && otherwise.as_ref().is_none_or(|value| value.has_kernel_shape())
            }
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
            Self::Column {
                index,
                path,
                next_segment,
            } if *next_segment >= path.path_segments.len() => {
                Some(Operand::Column(Cow::Borrowed(&input.batch.columns[*index])))
            }
            Self::Function {
                function: Some(function),
                arguments,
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
                    return Some(Operand::Scalar(match function.call(&values) {
                        Ok(value) => value,
                        Err(error) => {
                            if let Some(row) = first_set_below(active, frontier.limit()) {
                                frontier.fail(row, error);
                            }
                            Value::Null
                        }
                    }));
                }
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
                    BuiltinKernel::Plus | BuiltinKernel::Minus | BuiltinKernel::Times | BuiltinKernel::Divide => {
                        let [left, right] = operands.as_slice() else {
                            return None;
                        };
                        arithmetic(kernel, left, right, len, active, frontier)?
                    }
                };
                Some(Operand::Column(Cow::Owned(column)))
            }
            Self::Cast(inner, kind) => {
                let operand = inner.evaluate_column(input, active, frontier)?;
                cast(operand, kind, len, active, frontier)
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

/// The type of the cells of a `CASE` branch's value.
#[derive(Clone, Copy, PartialEq, Eq)]
enum CellKind {
    Int,
    Float,
    Boolean,
    String,
}

/// The column of a `CASE`: on the rows of each piece, that piece's operand. The pieces' row
/// sets are disjoint. The result is typed when every branch that holds values holds values
/// of one type; NULL and MISSING constants fit any type. Branches of different types, or of
/// values without a typed column, are `None`: the row evaluator builds that dynamic column.
fn merge_branches<'a>(mut pieces: Vec<(Bitmap, Operand<'a>)>, len: usize) -> Option<Operand<'a>> {
    match pieces.len() {
        // No row is evaluated: any column will do.
        0 => return Some(Operand::Scalar(Value::Null)),
        // Every evaluated row took the same branch.
        1 => return pieces.pop().map(|(_, operand)| operand),
        _ => {}
    }
    let mut kind = None;
    for (_, operand) in &pieces {
        let piece = match operand {
            Operand::Scalar(Value::Null | Value::Missing) => continue,
            Operand::Scalar(Value::Int(_)) => CellKind::Int,
            Operand::Scalar(Value::Float(_)) => CellKind::Float,
            Operand::Scalar(Value::Boolean(_)) => CellKind::Boolean,
            Operand::Scalar(Value::String(_)) => CellKind::String,
            Operand::Scalar(_) => return None,
            Operand::Column(column) => match column.as_ref() {
                TypedColumn::Int64 { .. } => CellKind::Int,
                TypedColumn::Float64 { .. } => CellKind::Float,
                TypedColumn::Boolean { .. } => CellKind::Boolean,
                TypedColumn::Utf8 { .. } | TypedColumn::DictUtf8 { .. } => CellKind::String,
                TypedColumn::DateTime { .. } | TypedColumn::Mixed { .. } => return None,
            },
        };
        if kind.is_some_and(|kind| kind != piece) {
            return None;
        }
        kind = Some(piece);
    }
    let kind = kind?;

    // A row is NULL or MISSING as its piece's cell is; rows of no piece are not evaluated.
    let mut null = Bitmap::all_unset(len);
    let mut missing = Bitmap::all_unset(len);
    let or_masked = |into: &mut Bitmap, bits: Option<&Bitmap>, rows: &Bitmap| {
        for (index, word) in into.words.iter_mut().enumerate() {
            *word |= bits.map_or(u64::MAX, |bits| bits.words[index]) & rows.words[index];
        }
    };
    for (rows, operand) in &pieces {
        match operand {
            Operand::Scalar(Value::Missing) => {}
            Operand::Scalar(Value::Null) => or_masked(&mut missing, None, rows),
            Operand::Scalar(_) => {
                or_masked(&mut null, None, rows);
                or_masked(&mut missing, None, rows);
            }
            Operand::Column(column) => {
                let (piece_null, piece_missing) = validity(column);
                or_masked(&mut null, Some(piece_null), rows);
                or_masked(&mut missing, Some(piece_missing), rows);
            }
        }
    }

    let column = match kind {
        CellKind::Int => {
            let mut data = vec![0i64; len];
            for (rows, operand) in &pieces {
                match operand {
                    Operand::Scalar(Value::Int(value)) => set_rows(rows).for_each(|row| data[row] = *value),
                    Operand::Column(column) => {
                        if let TypedColumn::Int64 { data: piece, .. } = column.as_ref() {
                            set_rows(rows).for_each(|row| data[row] = piece[row]);
                        }
                    }
                    _ => {}
                }
            }
            TypedColumn::Int64 {
                data: PaddedVec::from_vec(data),
                null,
                missing,
            }
        }
        CellKind::Float => {
            let mut data = vec![0f64; len];
            for (rows, operand) in &pieces {
                match operand {
                    Operand::Scalar(Value::Float(value)) => {
                        set_rows(rows).for_each(|row| data[row] = value.into_inner())
                    }
                    Operand::Column(column) => {
                        if let TypedColumn::Float64 { data: piece, .. } = column.as_ref() {
                            set_rows(rows).for_each(|row| data[row] = piece[row]);
                        }
                    }
                    _ => {}
                }
            }
            TypedColumn::Float64 {
                data: PaddedVec::from_vec(data),
                null,
                missing,
            }
        }
        CellKind::Boolean => {
            let mut data = Bitmap::all_unset(len);
            for (rows, operand) in &pieces {
                match operand {
                    Operand::Scalar(Value::Boolean(true)) => or_masked(&mut data, None, rows),
                    Operand::Column(column) => {
                        if let TypedColumn::Boolean { data: piece, .. } = column.as_ref() {
                            or_masked(&mut data, Some(piece), rows);
                        }
                    }
                    _ => {}
                }
            }
            TypedColumn::Boolean { data, null, missing }
        }
        CellKind::String if pieces.iter().all(|(_, operand)| matches!(operand, Operand::Scalar(_))) => {
            // Constants only: a dictionary of the branches' strings, a code per row.
            let mut dict_data = Vec::new();
            let mut dict_offsets = vec![0u32];
            let mut codes = vec![0u16; len];
            for (rows, operand) in &pieces {
                if let Operand::Scalar(Value::String(text)) = operand {
                    let code = u16::try_from(dict_offsets.len() - 1).ok()?;
                    dict_data.extend_from_slice(text.as_bytes());
                    dict_offsets.push(u32::try_from(dict_data.len()).ok()?);
                    set_rows(rows).for_each(|row| codes[row] = code);
                }
            }
            TypedColumn::DictUtf8 {
                dict_data: PaddedVec::from_vec(dict_data),
                dict_offsets: PaddedVec::from_vec(dict_offsets),
                codes: PaddedVec::from_vec(codes),
                null,
                missing,
            }
        }
        CellKind::String => {
            // Strings of several columns: copied in row order into one arena.
            const NO_PIECE: u8 = u8::MAX;
            if pieces.len() >= usize::from(NO_PIECE) {
                return None;
            }
            let mut piece_of = vec![NO_PIECE; len];
            for (index, (rows, _)) in pieces.iter().enumerate() {
                set_rows(rows).for_each(|row| piece_of[row] = index as u8);
            }
            let mut data = Vec::new();
            let mut offsets = Vec::with_capacity(len + 1);
            offsets.push(0u32);
            for (row, &piece) in piece_of.iter().enumerate() {
                if piece != NO_PIECE && null.is_set(row) && missing.is_set(row) {
                    match &pieces[usize::from(piece)].1 {
                        Operand::Scalar(Value::String(text)) => data.extend_from_slice(text.as_bytes()),
                        Operand::Scalar(_) => {}
                        Operand::Column(column) => match column.as_ref() {
                            TypedColumn::Utf8 {
                                data: piece, offsets, ..
                            } => data.extend_from_slice(&piece[offsets[row] as usize..offsets[row + 1] as usize]),
                            TypedColumn::DictUtf8 {
                                dict_data,
                                dict_offsets,
                                codes,
                                ..
                            } => {
                                let code = codes[row] as usize;
                                data.extend_from_slice(
                                    &dict_data[dict_offsets[code] as usize..dict_offsets[code + 1] as usize],
                                );
                            }
                            _ => {}
                        },
                    }
                }
                offsets.push(u32::try_from(data.len()).ok()?);
            }
            TypedColumn::Utf8 {
                data: PaddedVec::from_vec(data),
                offsets: PaddedVec::from_vec(offsets),
                null,
                missing,
            }
        }
    };
    Some(Operand::Column(Cow::Owned(column)))
}

/// One operand of a binary kernel: a column's values, or the same value for every row.
#[derive(Clone, Copy)]
enum Side<'a, T> {
    Column(&'a [T]),
    Scalar(T),
}

impl<T: Copy> Side<'_, T> {
    #[inline]
    fn at(&self, row: usize) -> T {
        match self {
            Side::Column(values) => values[row],
            Side::Scalar(value) => *value,
        }
    }
}

/// A numeric operand, by the type that selects the arithmetic.
enum Numeric<'a> {
    Int(Side<'a, i64>),
    Float(Side<'a, f64>),
}

/// The numeric view of an operand with its NULL and MISSING bitmaps (none for a constant).
/// `None` for anything else, including a NULL or MISSING constant.
fn numeric<'a>(operand: &'a Operand<'_>) -> Option<(Numeric<'a>, Option<(&'a Bitmap, &'a Bitmap)>)> {
    match operand {
        Operand::Scalar(Value::Int(value)) => Some((Numeric::Int(Side::Scalar(*value)), None)),
        Operand::Scalar(Value::Float(value)) => Some((Numeric::Float(Side::Scalar(value.into_inner())), None)),
        Operand::Scalar(_) => None,
        Operand::Column(column) => match column.as_ref() {
            TypedColumn::Int64 { data, null, missing } => {
                Some((Numeric::Int(Side::Column(data)), Some((null, missing))))
            }
            TypedColumn::Float64 { data, null, missing } => {
                Some((Numeric::Float(Side::Column(data)), Some((null, missing))))
            }
            _ => None,
        },
    }
}

/// `f(left[row], right[row])` for every row, in one pass without per-row dispatch.
#[inline(always)]
fn zip_with<A: Copy, B: Copy, T>(
    left: Side<'_, A>,
    right: Side<'_, B>,
    len: usize,
    mut f: impl FnMut(A, B) -> T,
) -> Vec<T> {
    // Room for the padding `PaddedVec::from_vec` appends.
    let mut out = Vec::with_capacity(len + 32);
    match (left, right) {
        (Side::Column(left), Side::Column(right)) => {
            out.extend(left[..len].iter().zip(&right[..len]).map(|(&x, &y)| f(x, y)))
        }
        (Side::Column(left), Side::Scalar(y)) => out.extend(left[..len].iter().map(|&x| f(x, y))),
        (Side::Scalar(x), Side::Column(right)) => out.extend(right[..len].iter().map(|&y| f(x, y))),
        (Side::Scalar(x), Side::Scalar(y)) => out.extend((0..len).map(|_| f(x, y))),
    }
    out
}

/// The checked `i64` operation of `Plus`, `Minus`, `Times` and `Divide` (`intOp` in
/// `lean/Logq/Value.lean`); the divisor is not zero.
#[inline]
fn checked_int(kernel: BuiltinKernel, x: i64, y: i64) -> Option<i64> {
    match kernel {
        BuiltinKernel::Plus => x.checked_add(y),
        BuiltinKernel::Minus => x.checked_sub(y),
        BuiltinKernel::Times => x.checked_mul(y),
        _ => x.checked_div(y),
    }
}

/// `Plus`, `Minus`, `Times` and `Divide` over `Int64` and `Float64` operands, at least one of
/// them a column (`arith` in `lean/Logq/Value.lean`, `arithColumn_spec` in `Kernel.lean`).
///
/// A row is MISSING when either operand is, else NULL when either is, which is the AND of the
/// operands' bitmaps. Two integers give a checked integer: the loop computes wrapping results
/// and only records that some row overflowed, and a second pass over the evaluated rows then
/// finds the first one that really does — an overflow in a NULL, MISSING or inactive row's
/// stale data is not an error. An integer divided by zero is NULL. An integer and a float give
/// a float, the integer rounded to binary64 first; float arithmetic never fails.
fn arithmetic(
    kernel: BuiltinKernel,
    left: &Operand<'_>,
    right: &Operand<'_>,
    len: usize,
    active: &Bitmap,
    frontier: &mut Frontier,
) -> Option<TypedColumn> {
    let (left, left_validity) = numeric(left)?;
    let (right, right_validity) = numeric(right)?;
    let (mut null, missing) = match (left_validity, right_validity) {
        (Some((left_null, left_missing)), Some((right_null, right_missing))) => {
            (left_null.and(right_null), left_missing.and(right_missing))
        }
        (Some((null, missing)), None) | (None, Some((null, missing))) => (null.clone(), missing.clone()),
        // A function of constants is called once by the caller.
        (None, None) => return None,
    };
    macro_rules! floats {
        (|$x:ident, $y:ident| $left:expr, $right:expr, $l:expr, $r:expr) => {
            match kernel {
                BuiltinKernel::Plus => zip_with($l, $r, len, |$x, $y| $left + $right),
                BuiltinKernel::Minus => zip_with($l, $r, len, |$x, $y| $left - $right),
                BuiltinKernel::Times => zip_with($l, $r, len, |$x, $y| $left * $right),
                _ => zip_with($l, $r, len, |$x, $y| $left / $right),
            }
        };
    }
    let data = match (left, right) {
        (Numeric::Int(left), Numeric::Int(right)) => {
            let mut overflow = false;
            let data = match kernel {
                BuiltinKernel::Plus => zip_with(left, right, len, |x, y| {
                    let (value, overflowed) = x.overflowing_add(y);
                    overflow |= overflowed;
                    value
                }),
                BuiltinKernel::Minus => zip_with(left, right, len, |x, y| {
                    let (value, overflowed) = x.overflowing_sub(y);
                    overflow |= overflowed;
                    value
                }),
                BuiltinKernel::Times => zip_with(left, right, len, |x, y| {
                    let (value, overflowed) = x.overflowing_mul(y);
                    overflow |= overflowed;
                    value
                }),
                _ => {
                    let mut by_zero = false;
                    let data = zip_with(left, right, len, |x, y| {
                        if y == 0 {
                            by_zero = true;
                            0
                        } else {
                            let (value, overflowed) = x.overflowing_div(y);
                            overflow |= overflowed;
                            value
                        }
                    });
                    if by_zero {
                        // Integer division by zero is NULL (where neither operand is MISSING).
                        for row in 0..len {
                            if right.at(row) == 0 {
                                null.unset(row);
                            }
                        }
                    }
                    data
                }
            };
            if overflow {
                let mut rows = null.and(&missing);
                rows.and_inplace(active);
                let rows = rows_before(&rows, frontier.limit());
                if let Some(row) =
                    set_rows(&rows).find(|&row| checked_int(kernel, left.at(row), right.at(row)).is_none())
                {
                    frontier.fail(row, ExpressionError::NumericOverflow);
                }
            }
            return Some(TypedColumn::Int64 {
                data: PaddedVec::from_vec(data),
                null,
                missing,
            });
        }
        (Numeric::Int(left), Numeric::Float(right)) => floats!(|x, y| x as f64, y, left, right),
        (Numeric::Float(left), Numeric::Int(right)) => floats!(|x, y| x, y as f64, left, right),
        (Numeric::Float(left), Numeric::Float(right)) => floats!(|x, y| x, y, left, right),
    };
    Some(TypedColumn::Float64 {
        data: PaddedVec::from_vec(data),
        null,
        missing,
    })
}

/// The NULL and MISSING bitmaps of a column.
fn validity(column: &TypedColumn) -> (&Bitmap, &Bitmap) {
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
fn evaluated_rows(column: &TypedColumn, active: &Bitmap, frontier: &Frontier) -> Bitmap {
    let (null, missing) = validity(column);
    let mut rows = null.and(missing);
    rows.and_inplace(active);
    rows_before(&rows, frontier.limit())
}

/// `CAST(operand AS kind)` (`cast_value`) for a typed operand: NULL and MISSING pass through,
/// and a value that does not convert is its row's error. Sources without a typed kernel —
/// `Mixed` and timestamp columns, and pairs of types `cast_value` always rejects — are `None`.
fn cast<'a>(
    operand: Operand<'a>,
    kind: &CastType,
    len: usize,
    active: &Bitmap,
    frontier: &mut Frontier,
) -> Option<Operand<'a>> {
    let column = match operand {
        Operand::Scalar(value) => {
            return Some(Operand::Scalar(match cast_value(value, kind) {
                Ok(value) => value,
                Err(error) => {
                    if let Some(row) = first_set_below(active, frontier.limit()) {
                        frontier.fail(row, error);
                    }
                    Value::Null
                }
            }));
        }
        Operand::Column(column) => column,
    };
    let (null, missing) = validity(&column);
    let output = match (column.as_ref(), kind) {
        (TypedColumn::Int64 { .. }, CastType::Int)
        | (TypedColumn::Float64 { .. }, CastType::Float)
        | (TypedColumn::Boolean { .. }, CastType::Boolean)
        | (TypedColumn::Utf8 { .. } | TypedColumn::DictUtf8 { .. }, CastType::Varchar) => {
            return Some(Operand::Column(column));
        }
        (TypedColumn::Int64 { data, .. }, CastType::Float) => TypedColumn::Float64 {
            data: PaddedVec::from_vec(data.iter().map(|&value| value as f64).collect()),
            null: null.clone(),
            missing: missing.clone(),
        },
        (TypedColumn::Int64 { data, .. }, CastType::Varchar) => {
            format_strings(&column, len, active, |row, out| push_i64(data[row], out))?
        }
        (TypedColumn::Float64 { data, .. }, CastType::Int) => {
            let mut out = vec![0i64; len];
            for row in set_rows(&evaluated_rows(&column, active, frontier)) {
                match crate::common::types::f64_trunc_to_checked_i64(data[row]) {
                    Some(value) => out[row] = value,
                    None => {
                        frontier.fail(row, ExpressionError::NumericOverflow);
                        break;
                    }
                }
            }
            TypedColumn::Int64 {
                data: PaddedVec::from_vec(out),
                null: null.clone(),
                missing: missing.clone(),
            }
        }
        (TypedColumn::Float64 { data, .. }, CastType::Varchar) => format_strings(&column, len, active, |row, out| {
            // `OrderedFloat`'s `to_string`, as `cast_value` formats it.
            let _ = write!(out, "{}", ordered_float::OrderedFloat(data[row]));
        })?,
        (TypedColumn::Boolean { data, .. }, CastType::Int) => TypedColumn::Int64 {
            data: PaddedVec::from_vec((0..len).map(|row| i64::from(data.is_set(row))).collect()),
            null: null.clone(),
            missing: missing.clone(),
        },
        (TypedColumn::Boolean { data, .. }, CastType::Varchar) => format_strings(&column, len, active, |row, out| {
            out.extend_from_slice(if data.is_set(row) { b"true" } else { b"false" });
        })?,
        (TypedColumn::Utf8 { .. } | TypedColumn::DictUtf8 { .. }, CastType::Int) => {
            let mut out = vec![0i64; len];
            parse_strings(
                &column,
                active,
                frontier,
                |text| text.parse::<i64>().ok(),
                |row, value| out[row] = value,
            );
            TypedColumn::Int64 {
                data: PaddedVec::from_vec(out),
                null: null.clone(),
                missing: missing.clone(),
            }
        }
        (TypedColumn::Utf8 { .. } | TypedColumn::DictUtf8 { .. }, CastType::Float) => {
            let mut out = vec![0f64; len];
            parse_strings(
                &column,
                active,
                frontier,
                |text| text.parse::<f64>().ok().filter(|value| value.is_finite()),
                |row, value| out[row] = value,
            );
            TypedColumn::Float64 {
                data: PaddedVec::from_vec(out),
                null: null.clone(),
                missing: missing.clone(),
            }
        }
        (TypedColumn::Utf8 { .. } | TypedColumn::DictUtf8 { .. }, CastType::Boolean) => {
            let mut out = Bitmap::all_unset(len);
            parse_strings(
                &column,
                active,
                frontier,
                |text| match CompactString::from_str_to_lowercase(text).as_str() {
                    "true" => Some(true),
                    "false" => Some(false),
                    _ => None,
                },
                |row, value| {
                    if value {
                        out.set(row)
                    }
                },
            );
            TypedColumn::Boolean {
                data: out,
                null: null.clone(),
                missing: missing.clone(),
            }
        }
        _ => return None,
    };
    Some(Operand::Column(Cow::Owned(output)))
}

/// `value.to_string()` appended to `out`.
fn push_i64(value: i64, out: &mut Vec<u8>) {
    let mut digits = [0u8; 20];
    let mut at = digits.len();
    let mut rest = value.unsigned_abs();
    loop {
        at -= 1;
        digits[at] = b'0' + (rest % 10) as u8;
        rest /= 10;
        if rest == 0 {
            break;
        }
    }
    if value < 0 {
        out.push(b'-');
    }
    out.extend_from_slice(&digits[at..]);
}

/// A string column with the text `format` writes for each present active row of `column`.
fn format_strings(
    column: &TypedColumn,
    len: usize,
    active: &Bitmap,
    mut format: impl FnMut(usize, &mut Vec<u8>),
) -> Option<TypedColumn> {
    let (null, missing) = validity(column);
    let mut present = null.and(missing);
    present.and_inplace(active);
    let dense = present.count_ones() == len;
    let mut data = Vec::with_capacity(len * 8 + 8);
    let mut offsets = Vec::with_capacity(len + 1);
    offsets.push(0u32);
    for row in 0..len {
        if dense || present.is_set(row) {
            format(row, &mut data);
        }
        offsets.push(u32::try_from(data.len()).ok()?);
    }
    Some(TypedColumn::Utf8 {
        data: PaddedVec::from_vec(data),
        offsets: PaddedVec::from_vec(offsets),
        null: null.clone(),
        missing: missing.clone(),
    })
}

/// Parses the strings of the rows a cast evaluates, in row order, passing each value to
/// `store`; the first string `parse` rejects is its row's `TypeMismatch`. A dictionary entry
/// is parsed once. Bytes that are not UTF-8 never parse: the row evaluator reads them with
/// U+FFFD, which no number or boolean contains.
fn parse_strings<T: Copy>(
    column: &TypedColumn,
    active: &Bitmap,
    frontier: &mut Frontier,
    parse: impl Fn(&str) -> Option<T>,
    mut store: impl FnMut(usize, T),
) {
    let parse = |bytes: &[u8]| std::str::from_utf8(bytes).ok().and_then(&parse);
    let rows = evaluated_rows(column, active, frontier);
    match column {
        TypedColumn::Utf8 { data, offsets, .. } => {
            for row in set_rows(&rows) {
                match parse(&data[offsets[row] as usize..offsets[row + 1] as usize]) {
                    Some(value) => store(row, value),
                    None => {
                        frontier.fail(row, ExpressionError::TypeMismatch);
                        return;
                    }
                }
            }
        }
        TypedColumn::DictUtf8 {
            dict_data,
            dict_offsets,
            codes,
            ..
        } => {
            let mut parsed: Vec<Option<Option<T>>> = vec![None; dict_offsets.len().saturating_sub(1)];
            for row in set_rows(&rows) {
                let code = codes[row] as usize;
                let entry = *parsed[code].get_or_insert_with(|| {
                    parse(&dict_data[dict_offsets[code] as usize..dict_offsets[code + 1] as usize])
                });
                match entry {
                    Some(value) => store(row, value),
                    None => {
                        frontier.fail(row, ExpressionError::TypeMismatch);
                        return;
                    }
                }
            }
        }
        _ => unreachable!("string columns only"),
    }
}

/// `lower(s)`: `CompactString::to_lowercase`, which is ASCII lowercasing on ASCII text. Bytes
/// that are not UTF-8 read as the row evaluator reads them, with U+FFFD for each bad sequence.
fn lowercase_into(bytes: &[u8], out: &mut Vec<u8>) {
    if bytes.is_ascii() {
        let start = out.len();
        out.extend_from_slice(bytes);
        out[start..].make_ascii_lowercase();
    } else {
        out.extend_from_slice(CompactString::from_str_to_lowercase(&String::from_utf8_lossy(bytes)).as_bytes());
    }
}

/// `upper(s)`: `CompactString::to_uppercase`; see [`lowercase_into`].
fn uppercase_into(bytes: &[u8], out: &mut Vec<u8>) {
    if bytes.is_ascii() {
        let start = out.len();
        out.extend_from_slice(bytes);
        out[start..].make_ascii_uppercase();
    } else {
        out.extend_from_slice(CompactString::from_str_to_uppercase(&String::from_utf8_lossy(bytes)).as_bytes());
    }
}

/// A string function of one string column and constants, as a column: applied once per
/// dictionary entry of a `DictUtf8` column, whose rows keep their codes, and once per present
/// active row of a `Utf8` column. NULL and MISSING rows stay NULL and MISSING, which is the
/// function's `NullHandling::Propagate`. `None` for a column that does not hold strings.
fn map_strings(
    column: &TypedColumn,
    len: usize,
    active: &Bitmap,
    mut transform: impl FnMut(&[u8], &mut Vec<u8>),
) -> Option<TypedColumn> {
    match column {
        TypedColumn::DictUtf8 {
            dict_data,
            dict_offsets,
            codes,
            null,
            missing,
        } => {
            let entries = dict_offsets.len().saturating_sub(1);
            let mut data = Vec::with_capacity(dict_data.len() + 8);
            let mut offsets = Vec::with_capacity(entries + 1);
            offsets.push(0u32);
            for entry in 0..entries {
                let bytes = &dict_data[dict_offsets[entry] as usize..dict_offsets[entry + 1] as usize];
                transform(bytes, &mut data);
                offsets.push(u32::try_from(data.len()).ok()?);
            }
            Some(TypedColumn::DictUtf8 {
                dict_data: PaddedVec::from_vec(data),
                dict_offsets: PaddedVec::from_vec(offsets),
                codes: codes.clone(),
                null: null.clone(),
                missing: missing.clone(),
            })
        }
        TypedColumn::Utf8 {
            data,
            offsets,
            null,
            missing,
        } => {
            let mut present = null.and(missing);
            present.and_inplace(active);
            let dense = present.count_ones() == len;
            let mut out = Vec::with_capacity(data.len() + 8);
            let mut out_offsets = Vec::with_capacity(len + 1);
            out_offsets.push(0u32);
            for row in 0..len {
                if dense || present.is_set(row) {
                    transform(&data[offsets[row] as usize..offsets[row + 1] as usize], &mut out);
                }
                out_offsets.push(u32::try_from(out.len()).ok()?);
            }
            Some(TypedColumn::Utf8 {
                data: PaddedVec::from_vec(out),
                offsets: PaddedVec::from_vec(out_offsets),
                null: null.clone(),
                missing: missing.clone(),
            })
        }
        _ => None,
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::common::types::Variables;
    use crate::execution::batch::{BatchSchema, BatchToRowAdapter, ColumnType};
    use crate::execution::types::{Expression, Named, Relation};
    use crate::simd::selection::SelectionVector;
    use crate::syntax::ast::{PathExpr, PathSegment};

    /// A test cell: MISSING, NULL, or a value.
    #[derive(Clone)]
    pub(crate) enum Cell<T> {
        Missing,
        Null,
        Is(T),
    }
    pub(crate) use Cell::{Is, Missing, Null};

    fn bitmaps<T>(cells: &[Cell<T>]) -> (Bitmap, Bitmap) {
        let mut null = Bitmap::all_set(cells.len());
        let mut missing = Bitmap::all_set(cells.len());
        for (row, cell) in cells.iter().enumerate() {
            match cell {
                Missing => missing.unset(row),
                Null => null.unset(row),
                Is(_) => {}
            }
        }
        (null, missing)
    }

    pub(crate) fn utf8(cells: &[Cell<&[u8]>]) -> TypedColumn {
        let (null, missing) = bitmaps(cells);
        let mut data = Vec::new();
        let mut offsets = vec![0u32];
        for cell in cells {
            if let Is(bytes) = cell {
                data.extend_from_slice(bytes);
            }
            offsets.push(data.len() as u32);
        }
        TypedColumn::Utf8 {
            data: PaddedVec::from_vec(data),
            offsets: PaddedVec::from_vec(offsets),
            null,
            missing,
        }
    }

    /// The same cells dictionary-encoded, with an entry no row refers to.
    pub(crate) fn dict(cells: &[Cell<&[u8]>]) -> TypedColumn {
        let (null, missing) = bitmaps(cells);
        let mut entries: Vec<&[u8]> = vec![b"UNUSED entry"];
        let mut codes = Vec::new();
        for cell in cells {
            codes.push(match cell {
                Is(bytes) => match entries.iter().position(|entry| entry == bytes) {
                    Some(code) => code as u16,
                    None => {
                        entries.push(bytes);
                        (entries.len() - 1) as u16
                    }
                },
                _ => 0,
            });
        }
        let mut dict_data = Vec::new();
        let mut dict_offsets = vec![0u32];
        for entry in entries {
            dict_data.extend_from_slice(entry);
            dict_offsets.push(dict_data.len() as u32);
        }
        TypedColumn::DictUtf8 {
            dict_data: PaddedVec::from_vec(dict_data),
            dict_offsets: PaddedVec::from_vec(dict_offsets),
            codes: PaddedVec::from_vec(codes),
            null,
            missing,
        }
    }

    pub(crate) fn kernel_input<'a>(batch: &'a ColumnBatch, registry: &'a Arc<FunctionRegistry>) -> KernelInput<'a> {
        static NO_VARIABLES: std::sync::LazyLock<Variables> = std::sync::LazyLock::new(Variables::new);
        KernelInput {
            batch,
            scopes: &[],
            variables: &NO_VARIABLES,
            registry,
        }
    }

    pub(crate) fn field(name: &str) -> Expression {
        Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(name.into())]))
    }

    pub(crate) fn call(name: &str, arguments: Vec<Expression>) -> Expression {
        Expression::Function(
            name.into(),
            arguments
                .into_iter()
                .map(|argument| Named::Expression(argument, None))
                .collect(),
        )
    }

    pub(crate) fn text(value: &str) -> Expression {
        Expression::Constant(Value::String(value.into()))
    }

    pub(crate) fn int(value: i64) -> Expression {
        Expression::Constant(Value::Int(value))
    }

    fn same(left: &Value, right: &Value) -> bool {
        match (left, right) {
            // Unified numeric equality would accept `Int(1)` for `Float(1.0)`.
            (Value::Float(left), Value::Float(right)) => left.to_bits() == right.to_bits(),
            (Value::Int(left), Value::Int(right)) => left == right,
            (Value::Int(_) | Value::Float(_), _) | (_, Value::Int(_) | Value::Float(_)) => false,
            _ => left == right,
        }
    }

    /// Evaluates `expression` over `columns` with the kernel and with the bound row evaluator,
    /// under several selections, and compares them: the same first failing row and error, and
    /// before it the same value in every active row, with MISSING in the inactive ones.
    /// Returns whether a kernel evaluated the expression.
    pub(crate) fn kernel_matches_rows(expression: &Expression, columns: &[(&str, TypedColumn)]) -> bool {
        let len = columns.first().map_or(1, |(_, column)| match column {
            TypedColumn::Int64 { data, .. } | TypedColumn::DateTime { data, .. } => data.len(),
            TypedColumn::Float64 { data, .. } => data.len(),
            TypedColumn::Utf8 { offsets, .. } => offsets.len() - 1,
            TypedColumn::DictUtf8 { codes, .. } => codes.len(),
            TypedColumn::Mixed { data, .. } => data.len(),
            TypedColumn::Boolean { .. } => panic!("a bitmap does not know its length: use kernel_matches"),
        });
        kernel_matches(expression, columns, len)
    }

    /// [`kernel_matches_rows`] for columns of `len` rows.
    pub(crate) fn kernel_matches(expression: &Expression, columns: &[(&str, TypedColumn)], len: usize) -> bool {
        let registry = std::sync::Arc::new(crate::functions::register_all().unwrap());
        let schema = BatchSchema {
            names: columns.iter().map(|(name, _)| (*name).to_string()).collect(),
            types: vec![ColumnType::Mixed; columns.len()],
        };
        let mut every_third = Bitmap::all_set(len);
        let mut first_half = Bitmap::all_unset(len);
        for row in 0..len {
            if row % 3 == 1 {
                every_third.unset(row);
            }
            if row < len / 2 {
                first_half.set(row);
            }
        }
        let mut used_kernel = None;
        for selection in [
            SelectionVector::All,
            SelectionVector::Bitmap(every_third),
            SelectionVector::Bitmap(first_half),
            SelectionVector::Bitmap(Bitmap::all_unset(len)),
        ] {
            let batch = ColumnBatch {
                columns: columns.iter().map(|(_, column)| column.clone()).collect(),
                names: schema.names.clone(),
                selection,
                len,
            };
            let active = batch.selection.to_bitmap(len);
            let mut bound = BoundExpression::bind(expression, &schema, &Variables::new(), &registry);
            let mut expected = Vec::new();
            let mut expected_failure = None;
            for row in (0..len).filter(|&row| active.is_set(row)) {
                match bound.evaluate(&batch, row) {
                    Ok(value) => expected.push((row, value)),
                    Err(error) => {
                        expected_failure = Some((row, error));
                        break;
                    }
                }
            }
            let mut frontier = Frontier::new(len);
            let operand = bound.evaluate_column(&kernel_input(&batch, &registry), &active, &mut frontier);
            // Reported for the full selection; a `CASE` may decline only when some row reaches
            // a branch without a kernel.
            used_kernel.get_or_insert(operand.is_some());
            let Some(operand) = operand else { continue };
            assert_eq!(
                frontier.into_failure(),
                expected_failure,
                "first failing row of {expression:?}"
            );
            let output = operand.into_output(len, &active);
            for (row, value) in &expected {
                let actual = BatchToRowAdapter::extract_value(&output, *row);
                assert!(
                    same(&actual, value),
                    "row {row} of {expression:?}: kernel {actual:?}, rows {value:?}"
                );
            }
            for row in (0..len).filter(|&row| !active.is_set(row)) {
                assert_eq!(BatchToRowAdapter::extract_value(&output, row), Value::Missing);
            }
        }
        used_kernel.unwrap()
    }

    const STRINGS: &[Cell<&[u8]>] = &[
        Is(b"Hello World"),
        Is(b""),
        Null,
        Is(b"/api/v1/resource/711"),
        Missing,
        Is("Stra\u{df}e \u{3a3}\u{391}\u{3a3} \u{130}i \u{212a}".as_bytes()),
        Is(b"a,b,,c"),
        Is(b"bad \xff\xfe utf-8/\xc3/x"),
        Is(b"Hello World"),
        Is("\u{1c5}\u{149}\u{fb01}".as_bytes()),
        Is(b"no delimiter"),
        Is(b"//"),
        Is("d\u{e9}limit\u{e9}".as_bytes()),
    ];

    #[test]
    fn case_kernels_match_rows_on_plain_and_dictionary_strings() {
        for name in ["lower", "upper"] {
            for column in [utf8(STRINGS), dict(STRINGS)] {
                assert!(kernel_matches_rows(
                    &call(name, vec![field("s")]),
                    &[("s", column.clone())]
                ));
                // Nested: one kernel's column is the next one's operand.
                assert!(kernel_matches_rows(
                    &call("lower", vec![call(name, vec![call("upper", vec![field("s")])])]),
                    &[("s", column)]
                ));
            }
        }
    }

    #[test]
    fn case_kernel_keeps_a_dictionary_and_applies_once_per_entry() {
        let registry = std::sync::Arc::new(crate::functions::register_all().unwrap());
        let column = dict(STRINGS);
        let TypedColumn::DictUtf8 {
            codes: input_codes,
            dict_offsets: input_offsets,
            ..
        } = &column
        else {
            unreachable!()
        };
        let batch = ColumnBatch {
            columns: vec![column.clone()],
            names: vec!["s".into()],
            selection: SelectionVector::All,
            len: STRINGS.len(),
        };
        let schema = BatchSchema {
            names: batch.names.clone(),
            types: vec![ColumnType::Utf8],
        };
        let mut bound = BoundExpression::bind(&call("upper", vec![field("s")]), &schema, &Variables::new(), &registry);
        let active = Bitmap::all_set(batch.len);
        let mut frontier = Frontier::new(batch.len);
        let Some(Operand::Column(output)) =
            bound.evaluate_column(&kernel_input(&batch, &registry), &active, &mut frontier)
        else {
            panic!("upper has a kernel for a dictionary column")
        };
        let TypedColumn::DictUtf8 {
            codes,
            dict_data,
            dict_offsets,
            ..
        } = output.as_ref()
        else {
            panic!("a dictionary column stays a dictionary column")
        };
        assert_eq!(&codes[..], &input_codes[..]);
        assert_eq!(dict_offsets.len(), input_offsets.len());
        assert_eq!(&dict_data[..12], b"UNUSED ENTRY");
    }

    #[test]
    fn split_part_kernel_matches_rows_for_every_delimiter_and_index() {
        for column in [utf8(STRINGS), dict(STRINGS)] {
            for delimiter in [
                "/",
                ",",
                " ",
                "//",
                "",
                "l",
                "\u{e9}",
                "\u{fffd}",
                "World",
                "\u{3a3}\u{391}",
            ] {
                for index in [i64::MIN, -1, 0, 1, 2, 3, 5, 40, i64::MAX] {
                    assert!(
                        kernel_matches_rows(
                            &call("split_part", vec![field("s"), text(delimiter), int(index)]),
                            &[("s", column.clone())]
                        ),
                        "{delimiter:?} {index}"
                    );
                }
            }
        }
    }

    #[test]
    fn string_kernels_leave_other_shapes_to_the_row_evaluator() {
        let ints = TypedColumn::Int64 {
            data: PaddedVec::from_vec(vec![1, 2, 3]),
            null: Bitmap::all_set(3),
            missing: Bitmap::all_set(3),
        };
        let mixed = TypedColumn::Mixed {
            data: vec![Value::String("a".into()), Value::Int(1), Value::Null],
            null: Bitmap::all_set(3),
            missing: Bitmap::all_set(3),
        };
        let strings = utf8(&[Is(b"a/b"), Is(b"c"), Null]);
        for (expression, column) in [
            // A type error is the row evaluator's to raise.
            (call("lower", vec![field("s")]), ints.clone()),
            (call("upper", vec![field("s")]), mixed.clone()),
            (call("split_part", vec![field("s"), text("/"), int(1)]), ints),
            // Delimiter or index that is not a constant of the right type.
            (
                call("split_part", vec![field("s"), field("s"), int(1)]),
                strings.clone(),
            ),
            (
                call("split_part", vec![field("s"), text("/"), text("1")]),
                strings.clone(),
            ),
            (
                call(
                    "split_part",
                    vec![field("s"), Expression::Constant(Value::Null), int(1)],
                ),
                strings.clone(),
            ),
            // Not a kernel function.
            (call("trim", vec![field("s")]), strings.clone()),
            // A nested path.
            (
                call(
                    "lower",
                    vec![Expression::Variable(PathExpr::new(vec![
                        PathSegment::AttrName("s".into()),
                        PathSegment::AttrName("inner".into()),
                    ]))],
                ),
                mixed,
            ),
        ] {
            assert!(!kernel_matches_rows(&expression, &[("s", column)]), "{expression:?}");
        }
        // Functions of constants are called once; their error is the first active row's.
        for expression in [
            call("lower", vec![text("MiXed")]),
            call("split_part", vec![text("a/b"), text("/"), int(2)]),
            call("upper", vec![Expression::Constant(Value::Null)]),
            call("lower", vec![int(3)]),
            call("upper", vec![call("lower", vec![int(3)])]),
        ] {
            assert!(
                kernel_matches_rows(&expression, &[("s", strings.clone())]),
                "{expression:?}"
            );
        }
    }

    #[test]
    fn a_function_registered_under_a_kernel_name_is_called_row_by_row() {
        use crate::functions::{Arity, FunctionDef, NullHandling};
        let mut registry = FunctionRegistry::new();
        for name in ["lower", "upper", "split_part", "plus", "minus", "times", "divide"] {
            registry
                .register(FunctionDef {
                    name: name.into(),
                    arity: Arity::Variadic(0),
                    null_handling: NullHandling::Custom,
                    func: Box::new(|_| Ok(Value::Int(7))),
                })
                .unwrap();
        }
        let batch = ColumnBatch {
            columns: vec![utf8(&[Is(b"a")])],
            names: vec!["s".into()],
            selection: SelectionVector::All,
            len: 1,
        };
        let schema = BatchSchema {
            names: batch.names.clone(),
            types: vec![ColumnType::Utf8],
        };
        let registry = Arc::new(registry);
        let empty = Arc::new(FunctionRegistry::new());
        for name in ["lower", "upper", "split_part", "plus", "minus", "times", "divide"] {
            let mut bound = BoundExpression::bind(&call(name, vec![field("s")]), &schema, &Variables::new(), &empty);
            let mut frontier = Frontier::new(1);
            assert!(
                bound
                    .evaluate_column(&kernel_input(&batch, &empty), &Bitmap::all_set(1), &mut frontier)
                    .is_none(),
                "an unknown function has no kernel"
            );
            let mut bound = BoundExpression::bind(&call(name, vec![field("s")]), &schema, &Variables::new(), &registry);
            assert!(
                bound
                    .evaluate_column(&kernel_input(&batch, &registry), &Bitmap::all_set(1), &mut frontier)
                    .is_none(),
                "{name} registered by a caller has no kernel"
            );
            assert_eq!(bound.evaluate(&batch, 0), Ok(Value::Int(7)));
        }
    }

    pub(crate) fn ints(cells: &[Cell<i64>]) -> TypedColumn {
        let (null, missing) = bitmaps(cells);
        TypedColumn::Int64 {
            data: PaddedVec::from_vec(
                cells
                    .iter()
                    .map(|cell| if let Is(value) = cell { *value } else { 0 })
                    .collect(),
            ),
            null,
            missing,
        }
    }

    fn logic(formula: Formula) -> Expression {
        Expression::Logic(Box::new(formula))
    }

    fn compare(relation: Relation, left: Expression, right: Expression) -> Formula {
        Formula::Predicate(relation, Box::new(left), Box::new(right))
    }

    fn like(value: Expression, pattern: &str) -> Formula {
        Formula::Like(Box::new(value), Box::new(text(pattern)))
    }

    #[test]
    fn formula_values_match_rows_for_like_comparisons_and_three_valued_logic() {
        let numbers = ints(&[
            Is(200),
            Is(500),
            Null,
            Is(503),
            Missing,
            Is(-1),
            Is(i64::MAX),
            Is(i64::MIN),
            Is(499),
            Is(500),
            Is(0),
            Is(7),
            Is(404),
        ]);
        for strings in [utf8(STRINGS), dict(STRINGS)] {
            let columns = [("s", strings), ("n", numbers.clone())];
            let server_error = || compare(Relation::GreaterEqual, field("n"), int(500));
            // Fails on every row where both sides are present: an integer against a string.
            let mismatch = || compare(Relation::LessThan, field("n"), text("a"));
            for formula in [
                like(field("s"), "%o%"),
                like(field("s"), "H_llo%"),
                like(field("s"), "%/%/%"),
                like(field("s"), ""),
                Formula::NotLike(Box::new(field("s")), Box::new(text("%World"))),
                Formula::Like(Box::new(field("s")), Box::new(Expression::Constant(Value::Null))),
                Formula::Like(Box::new(field("n")), Box::new(text("%"))),
                Formula::Like(Box::new(call("upper", vec![field("s")])), Box::new(text("%WORLD"))),
                server_error(),
                compare(Relation::Equal, field("s"), text("Hello World")),
                compare(Relation::NotEqual, field("n"), int(500)),
                compare(Relation::MoreThan, int(0), field("n")),
                compare(
                    Relation::Equal,
                    field("n"),
                    Expression::Constant(Value::Float(500.0.into())),
                ),
                mismatch(),
                Formula::And(Box::new(server_error()), Box::new(like(field("s"), "%e%"))),
                Formula::Or(Box::new(server_error()), Box::new(like(field("s"), "%e%"))),
                Formula::Not(Box::new(Formula::Or(
                    Box::new(server_error()),
                    Box::new(like(field("s"), "%e%")),
                ))),
                // The right side is evaluated, and fails, only where the left side lets it.
                Formula::And(Box::new(server_error()), Box::new(mismatch())),
                Formula::Or(Box::new(server_error()), Box::new(mismatch())),
                Formula::And(Box::new(Formula::Constant(false)), Box::new(mismatch())),
                Formula::Or(Box::new(Formula::Constant(true)), Box::new(mismatch())),
                Formula::IsNull(Box::new(field("s"))),
                Formula::IsNotNull(Box::new(field("n"))),
                Formula::IsMissing(Box::new(field("s"))),
                Formula::IsNotMissing(Box::new(field("n"))),
                Formula::In(
                    Box::new(field("n")),
                    vec![int(500), int(7), Expression::Constant(Value::Null)],
                ),
                Formula::NotIn(Box::new(field("n")), vec![int(500), int(7)]),
                Formula::ExpressionPredicate(Box::new(field("n"))),
                Formula::Constant(true),
            ] {
                let expression = logic(formula);
                assert!(kernel_matches_rows(&expression, &columns), "{expression:?}");
                // As an operand: a boolean column is not a string.
                let nested = call("lower", vec![expression]);
                assert!(!kernel_matches_rows(&nested, &columns), "{nested:?}");
            }
        }
    }

    pub(crate) fn floats(cells: &[Cell<f64>]) -> TypedColumn {
        let (null, missing) = bitmaps(cells);
        TypedColumn::Float64 {
            data: PaddedVec::from_vec(
                cells
                    .iter()
                    .map(|cell| if let Is(value) = cell { *value } else { 0.0 })
                    .collect(),
            ),
            null,
            missing,
        }
    }

    pub(crate) fn booleans(cells: &[Cell<bool>]) -> TypedColumn {
        let (null, missing) = bitmaps(cells);
        let mut data = Bitmap::all_unset(cells.len());
        for (row, cell) in cells.iter().enumerate() {
            if matches!(cell, Is(true)) {
                data.set(row);
            }
        }
        TypedColumn::Boolean { data, null, missing }
    }

    fn cast_to(expression: Expression, kind: CastType) -> Expression {
        Expression::Cast(Box::new(expression), kind)
    }

    const KINDS: [CastType; 4] = [CastType::Int, CastType::Float, CastType::Varchar, CastType::Boolean];

    #[test]
    fn push_i64_writes_the_decimal_text_of_to_string() {
        for value in [
            0,
            1,
            -1,
            9,
            10,
            -10,
            12345,
            i64::MAX,
            i64::MIN,
            i64::MIN + 1,
            1_000_000_007,
        ] {
            let mut out = b"x".to_vec();
            push_i64(value, &mut out);
            assert_eq!(String::from_utf8(out).unwrap(), format!("x{value}"));
        }
    }

    #[test]
    fn cast_kernels_match_rows_for_every_source_and_target_type() {
        let numbers = ints(&[Is(0), Is(-1), Null, Is(i64::MAX), Missing, Is(i64::MIN), Is(42), Is(1)]);
        // Finite values, then values whose cast to an integer overflows.
        let finite = floats(&[
            Is(0.0),
            Is(-0.0),
            Null,
            Is(1.5),
            Missing,
            Is(-2.999),
            Is(9_007_199_254_740_993.0),
            Is(-9_223_372_036_854_775_808.0),
            Is(1e-7),
            Is(0.1 + 0.2),
            Is(1e21),
            Is(f64::MIN_POSITIVE),
        ]);
        let truths = booleans(&[Is(true), Is(false), Null, Is(true), Missing, Is(false)]);
        let mut columns = vec![(numbers, 8), (finite, 12), (truths, 6)];
        for bad in [
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            9_223_372_036_854_775_808.0,
            -9.3e18,
            1e300,
        ] {
            // The failing value sits behind good rows, a NULL and a MISSING.
            columns.push((floats(&[Is(1.0), Null, Missing, Is(2.5), Is(bad), Is(3.0), Is(bad)]), 7));
        }
        for (column, len) in columns {
            for kind in KINDS {
                let expression = cast_to(field("x"), kind.clone());
                let used = kernel_matches(&expression, &[("x", column.clone())], len);
                // Pairs `cast_value` always rejects are left to the row evaluator.
                let rejected = matches!(
                    (&column, &kind),
                    (
                        TypedColumn::Int64 { .. } | TypedColumn::Float64 { .. },
                        CastType::Boolean
                    ) | (TypedColumn::Boolean { .. }, CastType::Float)
                );
                assert_eq!(used, !rejected, "{expression:?}");
            }
        }
    }

    #[test]
    fn cast_kernels_parse_plain_and_dictionary_strings_like_rows() {
        let good: &[&[Cell<&[u8]>]] = &[
            &[
                Is(b"12"),
                Is(b"-7"),
                Null,
                Is(b"+5"),
                Missing,
                Is(b"0"),
                Is(b"12"),
                Is(b"9223372036854775807"),
            ],
            &[
                Is(b"1.5"),
                Is(b"1e3"),
                Null,
                Is(b"-0"),
                Missing,
                Is(b".5"),
                Is(b"5."),
                Is(b"1E-2"),
                Is(b"12"),
            ],
            &[
                Is(b"true"),
                Is(b"FALSE"),
                Null,
                Is(b"True"),
                Missing,
                Is(b"fAlSe"),
                Is(b"true"),
            ],
        ];
        let bad: &[&[u8]] = &[
            b"",
            b" 5",
            b"5 ",
            b"abc",
            b"1.5",
            b"0x10",
            b"9223372036854775808",
            b"-9223372036854775809",
            b"inf",
            b"-inf",
            b"NaN",
            b"infinity",
            b"1e999",
            b"yes",
            b"1",
            b"tru\xc3\xa9",
            b"\xff",
            "\u{212a}".as_bytes(),
            b"+",
            b"-",
        ];
        let mut sources: Vec<Vec<Cell<&[u8]>>> = good.iter().map(|cells| cells.to_vec()).collect();
        for value in bad {
            // Each doubtful string behind good ones and absent cells, and repeated.
            sources.push(vec![
                Is(b"12"),
                Null,
                Missing,
                Is(b"true"),
                Is(*value),
                Is(b"1.5"),
                Is(*value),
            ]);
            sources.push(vec![Is(*value)]);
        }
        for cells in &sources {
            for column in [utf8(cells), dict(cells)] {
                for kind in KINDS {
                    let expression = cast_to(field("x"), kind);
                    assert!(
                        kernel_matches_rows(&expression, &[("x", column.clone())]),
                        "{expression:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn cast_kernels_compose_and_leave_dynamic_sources_to_rows() {
        let strings = utf8(&[Is(b"12"), Is(b"-7"), Null, Is(b"x"), Missing, Is(b"8")]);
        let numbers = ints(&[Is(3), Is(-4), Null, Is(i64::MAX), Missing, Is(0)]);
        let columns = [("s", strings), ("n", numbers)];
        for expression in [
            cast_to(cast_to(field("n"), CastType::Varchar), CastType::Int),
            cast_to(
                cast_to(cast_to(field("n"), CastType::Float), CastType::Varchar),
                CastType::Float,
            ),
            call("upper", vec![cast_to(field("n"), CastType::Varchar)]),
            cast_to(call("lower", vec![field("s")]), CastType::Int),
            cast_to(
                logic(compare(Relation::GreaterEqual, field("n"), int(0))),
                CastType::Int,
            ),
            cast_to(
                logic(compare(Relation::GreaterEqual, field("n"), int(0))),
                CastType::Varchar,
            ),
            cast_to(
                call(
                    "split_part",
                    vec![cast_to(field("n"), CastType::Varchar), text("-"), int(2)],
                ),
                CastType::Int,
            ),
            // Constants: cast once, and a failure is the first active row's.
            cast_to(text("17"), CastType::Int),
            cast_to(text("bad"), CastType::Int),
            cast_to(Expression::Constant(Value::Null), CastType::Float),
            cast_to(Expression::Constant(Value::Float(f64::NAN.into())), CastType::Int),
            call("lower", vec![cast_to(text("bad"), CastType::Boolean)]),
        ] {
            assert!(kernel_matches_rows(&expression, &columns), "{expression:?}");
        }
        let mixed = TypedColumn::Mixed {
            data: vec![Value::Int(1), Value::String("2".into()), Value::Boolean(true)],
            null: Bitmap::all_set(3),
            missing: Bitmap::all_set(3),
        };
        for kind in KINDS {
            assert!(!kernel_matches_rows(
                &cast_to(field("x"), kind),
                &[("x", mixed.clone())]
            ));
        }
    }

    const OPERATORS: [&str; 4] = ["plus", "minus", "times", "divide"];

    fn float(value: f64) -> Expression {
        Expression::Constant(Value::Float(value.into()))
    }

    /// Deterministic cells: mostly small values, some extreme ones, some NULL and MISSING.
    fn random_ints(seed: u64, rows: usize, extremes: bool) -> Vec<Cell<i64>> {
        let mut state = seed;
        let mut next = move || {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            state >> 33
        };
        (0..rows)
            .map(|_| match next() % 23 {
                0 => Null,
                1 => Missing,
                2 => Is(0),
                3 => Is(-1),
                4 if extremes => Is(i64::MAX),
                5 if extremes => Is(i64::MIN),
                6 if extremes => Is(i64::MAX / 3 + 7),
                7 => Is(1),
                _ => Is((next() % 2_000_001) as i64 - 1_000_000),
            })
            .collect()
    }

    #[test]
    fn integer_arithmetic_kernels_match_rows_with_overflow_and_division_by_zero() {
        let special = [
            Is(1),
            Is(i64::MAX),
            Null,
            Is(i64::MIN),
            Missing,
            Is(-1),
            Is(0),
            Is(i64::MAX),
            Is(i64::MIN),
            Is(2),
            Is(-7),
            Is(i64::MIN),
        ];
        let other = [
            Is(1),
            Is(1),
            Is(5),
            Is(-1),
            Is(0),
            Null,
            Is(0),
            Missing,
            Is(1),
            Is(i64::MAX),
            Is(3),
            Is(0),
        ];
        for operator in OPERATORS {
            // Column with column, column with constant, constant with column.
            assert!(kernel_matches_rows(
                &call(operator, vec![field("a"), field("b")]),
                &[("a", ints(&special)), ("b", ints(&other))]
            ));
            assert!(kernel_matches_rows(
                &call(operator, vec![field("b"), field("a")]),
                &[("a", ints(&special)), ("b", ints(&other))]
            ));
            for constant in [0, 1, -1, 2, 1024, i64::MAX, i64::MIN] {
                for cells in [&special[..], &other[..], &[Is(5), Is(-9), Null, Missing, Is(0)]] {
                    let columns = [("a", ints(cells))];
                    assert!(
                        kernel_matches_rows(&call(operator, vec![field("a"), int(constant)]), &columns),
                        "a {operator} {constant}"
                    );
                    assert!(
                        kernel_matches_rows(&call(operator, vec![int(constant), field("a")]), &columns),
                        "{constant} {operator} a"
                    );
                }
            }
            // Longer than one bitmap word: the overflowing rows lie anywhere, or nowhere.
            for seed in 0..40 {
                let columns = [
                    ("a", ints(&random_ints(seed, 150, seed % 2 == 0))),
                    ("b", ints(&random_ints(seed + 1000, 150, seed % 3 == 0))),
                ];
                assert!(kernel_matches_rows(
                    &call(operator, vec![field("a"), field("b")]),
                    &columns
                ));
                // `bytes * 8 / 1024`-shaped chains, and errors in either operand of a parent.
                for expression in [
                    call("divide", vec![call(operator, vec![field("a"), int(8)]), int(1024)]),
                    call(
                        operator,
                        vec![
                            call("times", vec![field("a"), field("b")]),
                            call("plus", vec![field("b"), int(i64::MAX - 5)]),
                        ],
                    ),
                    call(
                        operator,
                        vec![
                            call("minus", vec![field("a"), field("b")]),
                            call("divide", vec![field("a"), field("b")]),
                        ],
                    ),
                ] {
                    assert!(kernel_matches_rows(&expression, &columns), "{expression:?}");
                }
            }
        }
    }

    #[test]
    fn float_and_mixed_arithmetic_kernels_match_rows_bit_for_bit() {
        let reals = floats(&[
            Is(0.1),
            Is(-0.0),
            Null,
            Is(f64::NAN),
            Missing,
            Is(f64::INFINITY),
            Is(9_007_199_254_740_993.0),
            Is(f64::MIN_POSITIVE),
            Is(-2.5),
            Is(f64::MAX),
            Is(0.0),
            Is(1e-320),
        ]);
        let wholes = ints(&[
            Is(3),
            Is(0),
            Is(7),
            Null,
            Is(1),
            Missing,
            Is(9_007_199_254_740_993),
            Is(i64::MAX),
            Is(i64::MIN),
            Is(-1),
            Is(0),
            Is(1024),
        ]);
        let columns = [("f", reals.clone()), ("i", wholes), ("g", reals)];
        for operator in OPERATORS {
            for expression in [
                call(operator, vec![field("f"), field("g")]),
                call(operator, vec![field("f"), field("i")]),
                call(operator, vec![field("i"), field("f")]),
                call(operator, vec![field("f"), float(0.1)]),
                call(operator, vec![float(1e308), field("f")]),
                call(operator, vec![field("f"), float(0.0)]),
                call(operator, vec![field("i"), float(-0.0)]),
                call(operator, vec![float(f64::NAN), field("i")]),
                call(operator, vec![field("f"), int(3)]),
                call(operator, vec![int(i64::MAX), field("f")]),
                // An integer result as the operand of a float operation, and the reverse.
                call(operator, vec![call("times", vec![field("i"), int(2)]), field("f")]),
                call("plus", vec![call(operator, vec![field("i"), field("f")]), int(1)]),
                call(
                    operator,
                    vec![
                        cast_to(field("i"), CastType::Float),
                        cast_to(field("f"), CastType::Varchar),
                    ],
                ),
            ] {
                let used = kernel_matches_rows(&expression, &columns);
                // The last one adds a number to a string: the row evaluator's error.
                let strings = format!("{expression:?}").contains("Varchar");
                assert_eq!(used, !strings, "{expression:?}");
            }
        }
    }

    #[test]
    fn arithmetic_kernels_leave_other_operands_to_the_row_evaluator() {
        let numbers = ints(&[Is(1), Null, Is(3)]);
        let strings = utf8(&[Is(b"1"), Is(b"x"), Null]);
        let truths = booleans(&[Is(true), Is(false), Null]);
        let mixed = TypedColumn::Mixed {
            data: vec![Value::Int(1), Value::Float(2.5.into()), Value::String("x".into())],
            null: Bitmap::all_set(3),
            missing: Bitmap::all_set(3),
        };
        let columns = [("n", numbers), ("s", strings), ("b", truths), ("m", mixed)];
        for operator in OPERATORS {
            for expression in [
                call(operator, vec![field("n"), field("s")]),
                call(operator, vec![field("s"), int(1)]),
                call(operator, vec![field("b"), field("n")]),
                call(operator, vec![field("m"), int(2)]),
                call(operator, vec![field("n"), text("1")]),
                // NULL and MISSING constants absorb the other operand row by row.
                call(operator, vec![field("n"), Expression::Constant(Value::Null)]),
                call(operator, vec![Expression::Constant(Value::Missing), field("n")]),
            ] {
                assert!(!kernel_matches(&expression, &columns, 3), "{expression:?}");
            }
            // Constants only: one call, and its error is the first active row's.
            for expression in [
                call(operator, vec![int(i64::MAX), int(2)]),
                call(operator, vec![int(7), int(0)]),
                call(operator, vec![int(i64::MIN), int(-1)]),
                call(operator, vec![float(1.5), int(2)]),
                call(operator, vec![int(1), text("x")]),
                call(operator, vec![Expression::Constant(Value::Null), int(1)]),
            ] {
                assert!(kernel_matches(&expression, &columns, 3), "{expression:?}");
            }
        }
    }

    fn case(branches: Vec<(Formula, Expression)>, otherwise: Option<Expression>) -> Expression {
        Expression::Branch(
            branches
                .into_iter()
                .map(|(condition, value)| (Box::new(condition), Box::new(value)))
                .collect(),
            otherwise.map(Box::new),
        )
    }

    /// 150 rows: integers with NULL and MISSING, strings that parse as integers or do not,
    /// floats, and a low-cardinality string column.
    fn case_columns(seed: u64) -> Vec<(&'static str, TypedColumn)> {
        let numbers = random_ints(seed, 150, false);
        let texts: Vec<Vec<u8>> = (0..150u64)
            .map(|row| match (row * 7 + seed) % 5 {
                0 => format!("1{row}").into_bytes(),
                1 => format!("x{row}").into_bytes(),
                2 => b"1x".to_vec(),
                3 => format!("-{row}").into_bytes(),
                _ => b"".to_vec(),
            })
            .collect();
        let text_cells: Vec<Cell<&[u8]>> = texts
            .iter()
            .enumerate()
            .map(|(row, text)| match (row as u64 + seed) % 13 {
                0 => Null,
                1 => Missing,
                _ => Is(text.as_slice()),
            })
            .collect();
        let labels: Vec<Cell<&[u8]>> = (0..150u64)
            .map(|row| match (row + seed) % 6 {
                0 => Is(&b"GET"[..]),
                1 => Is(&b"post"[..]),
                2 => Null,
                3 => Is(&b"Put"[..]),
                4 => Is(&b""[..]),
                _ => Missing,
            })
            .collect();
        let reals: Vec<Cell<f64>> = numbers
            .iter()
            .map(|cell| match cell {
                Is(value) => Is(*value as f64 / 8.0),
                Null => Missing,
                Missing => Null,
            })
            .collect();
        vec![
            ("n", ints(&numbers)),
            ("s", utf8(&text_cells)),
            ("m", dict(&labels)),
            ("f", floats(&reals)),
            ("p", ints(&random_ints(seed + 77, 150, true))),
        ]
    }

    #[test]
    fn case_kernel_matches_rows_and_evaluates_each_branch_only_where_it_is_taken() {
        let positive = || compare(Relation::MoreThan, field("n"), int(0));
        let large = || compare(Relation::GreaterEqual, field("n"), int(500_000));
        // Fails wherever `n` holds a value: an integer against a string.
        let mismatch = || compare(Relation::LessThan, field("n"), text("a"));
        let parse = || cast_to(field("s"), CastType::Int);
        let expressions = vec![
            // Constants: the `status >= 500 → 'err' / 'ok'` shape, with and without ELSE.
            case(vec![(large(), text("err"))], Some(text("ok"))),
            case(vec![(large(), text("err"))], None),
            case(
                vec![(large(), text("big")), (positive(), text("pos"))],
                Some(Expression::Constant(Value::Null)),
            ),
            case(vec![(large(), int(1)), (positive(), int(2))], Some(int(3))),
            case(
                vec![
                    (large(), float(1.5)),
                    (positive(), Expression::Constant(Value::Missing)),
                ],
                None,
            ),
            case(
                vec![(positive(), Expression::Constant(Value::Boolean(true)))],
                Some(logic(large())),
            ),
            // Columns and computed values per branch.
            case(
                vec![(positive(), field("n"))],
                Some(call("minus", vec![int(0), field("n")])),
            ),
            case(
                vec![(positive(), field("f"))],
                Some(call("times", vec![field("f"), float(-1.0)])),
            ),
            case(
                vec![(large(), field("m")), (positive(), call("upper", vec![field("s")]))],
                Some(text("-")),
            ),
            case(
                vec![(like(field("m"), "%T"), call("lower", vec![field("m")]))],
                Some(field("m")),
            ),
            // A value that fails only where its branch is taken: the unparsable strings of the
            // other rows are never cast.
            case(vec![(like(field("s"), "1%"), parse())], Some(int(0))),
            case(vec![(like(field("s"), "x%"), int(-1))], Some(parse())),
            case(
                vec![(like(field("s"), "x%"), int(-1)), (like(field("s"), "%x"), int(-2))],
                Some(parse()),
            ),
            // Overflow in one branch, guarded or not by the condition.
            case(
                vec![(
                    compare(Relation::LessThan, field("p"), int(1 << 40)),
                    call("times", vec![field("p"), int(1024)]),
                )],
                Some(field("p")),
            ),
            case(
                vec![(
                    compare(Relation::MoreThan, field("p"), int(1 << 40)),
                    call("times", vec![field("p"), int(1024)]),
                )],
                Some(field("p")),
            ),
            // Conditions that fail, first or behind a guard.
            case(vec![(mismatch(), int(1))], Some(int(2))),
            case(vec![(positive(), int(1)), (mismatch(), int(2))], Some(int(3))),
            case(
                vec![(like(field("s"), "1%"), parse()), (mismatch(), int(2))],
                Some(call("times", vec![field("p"), int(1 << 30)])),
            ),
            // Conditions over computed values, nested CASE, and CASE as an operand.
            case(
                vec![(
                    compare(Relation::MoreThan, call("times", vec![field("n"), int(2)]), int(10)),
                    int(1),
                )],
                Some(int(0)),
            ),
            case(
                vec![(positive(), case(vec![(large(), text("big"))], Some(text("small"))))],
                Some(text("negative")),
            ),
            call("plus", vec![case(vec![(positive(), field("n"))], Some(int(0))), int(1)]),
            call("upper", vec![case(vec![(positive(), field("m"))], Some(text("none")))]),
            cast_to(case(vec![(positive(), field("n"))], None), CastType::Varchar),
            // Constant conditions: a branch no row takes is not evaluated at all.
            case(
                vec![(Formula::Constant(false), cast_to(text("bad"), CastType::Int))],
                Some(int(3)),
            ),
            case(
                vec![(Formula::Constant(true), cast_to(text("bad"), CastType::Int))],
                Some(int(3)),
            ),
            case(
                vec![(Formula::Constant(true), int(1))],
                Some(cast_to(text("bad"), CastType::Int)),
            ),
        ];
        for seed in 0..12 {
            let columns = case_columns(seed);
            for expression in &expressions {
                assert!(kernel_matches_rows(expression, &columns), "seed {seed}: {expression:?}");
            }
        }
    }

    #[test]
    fn case_kernel_leaves_branches_of_different_types_to_the_row_evaluator() {
        let columns = case_columns(3);
        let positive = || compare(Relation::MoreThan, field("n"), int(0));
        for expression in [
            // Int and Float, Int and String, a column and a constant of another type.
            case(vec![(positive(), int(1))], Some(float(2.0))),
            case(vec![(positive(), field("n"))], Some(field("f"))),
            case(vec![(positive(), field("n"))], Some(text("none"))),
            case(vec![(positive(), field("m"))], Some(int(0))),
            // A value without a kernel in a branch some row takes.
            case(vec![(positive(), call("trim", vec![field("m")]))], Some(text("-"))),
            // Only absent constants: nothing fixes a type.
            case(
                vec![(positive(), Expression::Constant(Value::Null))],
                Some(Expression::Constant(Value::Missing)),
            ),
        ] {
            assert!(!kernel_matches_rows(&expression, &columns), "{expression:?}");
        }
    }

    #[test]
    fn case_of_constants_is_a_dictionary_column() {
        let registry = Arc::new(crate::functions::register_all().unwrap());
        let columns = case_columns(1);
        let batch = ColumnBatch {
            names: columns.iter().map(|(name, _)| (*name).to_string()).collect(),
            columns: columns.into_iter().map(|(_, column)| column).collect(),
            selection: SelectionVector::All,
            len: 150,
        };
        let schema = BatchSchema {
            names: batch.names.clone(),
            types: vec![ColumnType::Mixed; batch.names.len()],
        };
        let expression = case(
            vec![(compare(Relation::MoreThan, field("n"), int(0)), text("pos"))],
            Some(text("other")),
        );
        let mut bound = BoundExpression::bind(&expression, &schema, &Variables::new(), &registry);
        let mut frontier = Frontier::new(150);
        let Some(Operand::Column(output)) =
            bound.evaluate_column(&kernel_input(&batch, &registry), &Bitmap::all_set(150), &mut frontier)
        else {
            panic!("a CASE of constants has a kernel")
        };
        let TypedColumn::DictUtf8 { dict_data, .. } = output.as_ref() else {
            panic!("constant branches make a dictionary")
        };
        assert_eq!(&dict_data[..], b"posother");
    }

    #[test]
    fn kernel_shape_is_decided_without_a_batch() {
        let registry = Arc::new(crate::functions::register_all().unwrap());
        let schema = BatchSchema {
            names: vec!["a".into(), "s".into()],
            types: vec![ColumnType::Mixed; 2],
        };
        let positive = || compare(Relation::MoreThan, field("a"), int(0));
        let nested = Expression::Variable(PathExpr::new(vec![
            PathSegment::AttrName("s".into()),
            PathSegment::AttrName("inner".into()),
        ]));
        for (expression, expected) in [
            (
                call("plus", vec![call("times", vec![field("a"), int(2)]), int(1)]),
                true,
            ),
            (cast_to(call("upper", vec![field("s")]), CastType::Int), true),
            (case(vec![(positive(), field("a"))], Some(int(0))), true),
            // A condition may hold anything: it goes through the bitmap evaluator.
            (
                case(vec![(like(call("trim", vec![field("s")]), "a%"), int(1))], None),
                true,
            ),
            (logic(like(call("trim", vec![field("s")]), "a%")), true),
            (
                call(
                    "plus",
                    vec![call("times", vec![field("a"), int(2)]), call("abs", vec![field("a")])],
                ),
                false,
            ),
            (call("lower", vec![call("trim", vec![field("s")])]), false),
            (call("lower", vec![nested]), false),
            (
                case(vec![(positive(), call("trim", vec![field("s")]))], Some(text("-"))),
                false,
            ),
            (cast_to(call("nosuchfunction", vec![field("a")]), CastType::Int), false),
        ] {
            let bound = BoundExpression::bind(&expression, &schema, &Variables::new(), &registry);
            assert_eq!(bound.has_kernel_shape(), expected, "{expression:?}");
        }
    }
}
