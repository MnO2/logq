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
                    BuiltinKernel::Trim | BuiltinKernel::LTrim | BuiltinKernel::RTrim => {
                        let [Operand::Column(column)] = operands.as_slice() else {
                            return None;
                        };
                        map_strings(column, len, active, |bytes, out| trim_into(kernel, bytes, out))?
                    }
                    BuiltinKernel::Substring => {
                        let (column, start, take) = match operands.as_slice() {
                            [Operand::Column(column), Operand::Scalar(Value::Int(start))] => (column, *start, None),
                            [
                                Operand::Column(column),
                                Operand::Scalar(Value::Int(start)),
                                Operand::Scalar(Value::Int(count)),
                            ] => (column, *start, Some((*count).max(0) as usize)),
                            _ => return None,
                        };
                        let start = start.saturating_sub(1).max(0) as usize;
                        map_strings(column, len, active, |bytes, out| {
                            substring_into(bytes, start, take, out)
                        })?
                    }
                    BuiltinKernel::CharLength => {
                        let [Operand::Column(column)] = operands.as_slice() else {
                            return None;
                        };
                        char_length_column(column, len, active)?
                    }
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
/// `Mixed` columns, and pairs of types `cast_value` always rejects — are `None`.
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
        | (TypedColumn::Utf8 { .. } | TypedColumn::DictUtf8 { .. }, CastType::Varchar)
        | (TypedColumn::DateTime { .. }, CastType::Timestamp) => {
            return Some(Operand::Column(column));
        }
        (TypedColumn::Utf8 { .. } | TypedColumn::DictUtf8 { .. }, CastType::Timestamp) => {
            let mut timestamps = vec![None; len];
            parse_strings(
                &column,
                active,
                frontier,
                |text| crate::functions::datetime::parse_timestamp_str(text).ok(),
                |row, timestamp| timestamps[row] = Some(timestamp),
            );
            timestamp_column(timestamps, null, missing)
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

/// The column of `CAST(text AS TIMESTAMP)` from the timestamps read on the evaluated rows: a
/// typed `DateTime` column when every one is UTC in whole microseconds, which that column holds
/// exactly (UTC microseconds), and otherwise a `Mixed` column of the `Value::DateTime`s with
/// their offsets and nanoseconds.
fn timestamp_column(
    timestamps: Vec<Option<chrono::DateTime<chrono::FixedOffset>>>,
    null: &Bitmap,
    missing: &Bitmap,
) -> TypedColumn {
    let typed = timestamps
        .iter()
        .flatten()
        .all(|timestamp| timestamp.offset().local_minus_utc() == 0 && timestamp.timestamp_subsec_nanos() % 1000 == 0);
    if typed {
        TypedColumn::DateTime {
            data: PaddedVec::from_vec(
                timestamps
                    .iter()
                    .map(|timestamp| timestamp.map_or(0, |timestamp| timestamp.timestamp_micros()))
                    .collect(),
            ),
            null: null.clone(),
            missing: missing.clone(),
        }
    } else {
        TypedColumn::Mixed {
            data: timestamps
                .into_iter()
                .map(|timestamp| timestamp.map_or(Value::Null, Value::DateTime))
                .collect(),
            null: null.clone(),
            missing: missing.clone(),
        }
    }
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

/// `trim`/`ltrim`/`rtrim`: matches `str::trim`/`trim_start`/`trim_end` over UTF-8 (with lossy
/// decoding for invalid bytes, matching `Value::String`).
fn trim_into(kernel: BuiltinKernel, bytes: &[u8], out: &mut Vec<u8>) {
    fn apply(kernel: BuiltinKernel, s: &str) -> &str {
        match kernel {
            BuiltinKernel::LTrim => s.trim_start(),
            BuiltinKernel::RTrim => s.trim_end(),
            _ => s.trim(),
        }
    }
    match std::str::from_utf8(bytes) {
        Ok(s) => out.extend_from_slice(apply(kernel, s).as_bytes()),
        Err(_) => {
            let owned = String::from_utf8_lossy(bytes);
            out.extend_from_slice(apply(kernel, &owned).as_bytes());
        }
    }
}

/// `substring(s, start[, len])` with 0-based `start` and optional `take` character count.
fn substring_into(bytes: &[u8], start: usize, take: Option<usize>, out: &mut Vec<u8>) {
    if bytes.is_ascii() {
        let s = start.min(bytes.len());
        let e = match take {
            Some(n) => s.saturating_add(n).min(bytes.len()),
            None => bytes.len(),
        };
        out.extend_from_slice(&bytes[s..e]);
        return;
    }
    let slice_utf8 = |text: &str, out: &mut Vec<u8>| {
        let mut iter = text.char_indices();
        let Some((start_byte, _)) = iter.nth(start) else {
            return;
        };
        match take {
            Some(0) => {}
            Some(n) => match iter.nth(n - 1) {
                Some((end_byte, _)) => out.extend_from_slice(&text.as_bytes()[start_byte..end_byte]),
                None => out.extend_from_slice(&text.as_bytes()[start_byte..]),
            },
            None => out.extend_from_slice(&text.as_bytes()[start_byte..]),
        }
    };
    match std::str::from_utf8(bytes) {
        Ok(text) => slice_utf8(text, out),
        Err(_) => {
            let owned = String::from_utf8_lossy(bytes);
            slice_utf8(&owned, out);
        }
    }
}

#[inline]
fn utf8_char_len(bytes: &[u8]) -> i64 {
    if bytes.is_ascii() {
        bytes.len() as i64
    } else {
        match std::str::from_utf8(bytes) {
            Ok(text) => text.chars().count() as i64,
            Err(_) => String::from_utf8_lossy(bytes).chars().count() as i64,
        }
    }
}

/// `char_length(s)` / `character_length(s)` over `Utf8` or `DictUtf8` columns.
fn char_length_column(column: &TypedColumn, len: usize, active: &Bitmap) -> Option<TypedColumn> {
    match column {
        TypedColumn::DictUtf8 {
            dict_data,
            dict_offsets,
            codes,
            null,
            missing,
        } => {
            let entries = dict_offsets.len().saturating_sub(1);
            let mut lens = Vec::with_capacity(entries);
            for entry in 0..entries {
                let bytes = &dict_data[dict_offsets[entry] as usize..dict_offsets[entry + 1] as usize];
                lens.push(utf8_char_len(bytes));
            }
            let mut present = null.and(missing);
            present.and_inplace(active);
            let dense = present.count_ones() == len;
            let mut out = vec![0i64; len];
            for (row, dst) in out.iter_mut().enumerate() {
                if dense || present.is_set(row) {
                    *dst = lens[codes[row] as usize];
                }
            }
            Some(TypedColumn::Int64 {
                data: PaddedVec::from_vec(out),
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
            let mut out = vec![0i64; len];
            for (row, dst) in out.iter_mut().enumerate() {
                if dense || present.is_set(row) {
                    *dst = utf8_char_len(&data[offsets[row] as usize..offsets[row + 1] as usize]);
                }
            }
            Some(TypedColumn::Int64 {
                data: PaddedVec::from_vec(out),
                null: null.clone(),
                missing: missing.clone(),
            })
        }
        _ => None,
    }
}

#[inline]
fn string_cell_bytes(column: &TypedColumn, row: usize) -> &[u8] {
    match column {
        TypedColumn::Utf8 { data, offsets, .. } => &data[offsets[row] as usize..offsets[row + 1] as usize],
        TypedColumn::DictUtf8 {
            dict_data,
            dict_offsets,
            codes,
            ..
        } => {
            let code = codes[row] as usize;
            &dict_data[dict_offsets[code] as usize..dict_offsets[code + 1] as usize]
        }
        _ => unreachable!("validated string column"),
    }
}

/// Binary string concatenation (`a || b`) over string columns and/or string constants.
fn concat_strings(left: &Operand<'_>, right: &Operand<'_>, len: usize, active: &Bitmap) -> Option<TypedColumn> {
    match (left, right) {
        (Operand::Column(col), Operand::Scalar(Value::String(suffix))) => {
            let suffix = suffix.as_bytes();
            map_strings(col, len, active, |bytes, out| {
                out.extend_from_slice(bytes);
                out.extend_from_slice(suffix);
            })
        }
        (Operand::Scalar(Value::String(prefix)), Operand::Column(col)) => {
            let prefix = prefix.as_bytes();
            map_strings(col, len, active, |bytes, out| {
                out.extend_from_slice(prefix);
                out.extend_from_slice(bytes);
            })
        }
        (Operand::Column(left_col), Operand::Column(right_col)) => {
            let is_str = |c: &TypedColumn| matches!(c, TypedColumn::Utf8 { .. } | TypedColumn::DictUtf8 { .. });
            if !is_str(left_col) || !is_str(right_col) {
                return None;
            }
            let (l_null, l_missing) = validity(left_col);
            let (r_null, r_missing) = validity(right_col);
            let null = l_null.and(r_null);
            let missing = l_missing.and(r_missing);
            let mut present = null.and(&missing);
            present.and_inplace(active);
            let dense = present.count_ones() == len;
            let mut out = Vec::with_capacity(present.count_ones().saturating_mul(16) + 8);
            let mut offsets = Vec::with_capacity(len + 1);
            offsets.push(0u32);
            for row in 0..len {
                if dense || present.is_set(row) {
                    out.extend_from_slice(string_cell_bytes(left_col, row));
                    out.extend_from_slice(string_cell_bytes(right_col, row));
                }
                offsets.push(u32::try_from(out.len()).ok()?);
            }
            Some(TypedColumn::Utf8 {
                data: PaddedVec::from_vec(out),
                offsets: PaddedVec::from_vec(offsets),
                null,
                missing,
            })
        }
        _ => None,
    }
}

/// `date_part(unit, dt)` over `TypedColumn::DateTime`, `TypedColumn::Utf8`, or `TypedColumn::DictUtf8`.
fn date_part_column(
    unit_str: &str,
    column: &TypedColumn,
    len: usize,
    active: &Bitmap,
    frontier: &mut Frontier,
) -> Option<TypedColumn> {
    use crate::common::types::{DatePartUnit, parse_date_part_unit};
    use crate::functions::datetime::{ParsedRfc3339, parse_rfc3339_bytes};
    use chrono::Datelike;

    let (null, missing) = match column {
        TypedColumn::DateTime { null, missing, .. }
        | TypedColumn::Utf8 { null, missing, .. }
        | TypedColumn::DictUtf8 { null, missing, .. } => (null, missing),
        _ => return None,
    };
    let rows = evaluated_rows(column, active, frontier);
    let unit = match parse_date_part_unit(unit_str) {
        Ok(unit) => unit,
        Err(error) => {
            if let Some(row) = first_set_below(&rows, frontier.limit()) {
                // For string columns, match row-evaluator precedence: timestamp parsing runs
                // before `parse_date_part_unit` (`extract_timestamp(&args[1])?` runs first).
                let row_error = match column {
                    TypedColumn::Utf8 { data, offsets, .. } => {
                        let bytes = &data[offsets[row] as usize..offsets[row + 1] as usize];
                        match parse_rfc3339_bytes(bytes) {
                            Ok(_) => error.into(),
                            Err(ts_err) => ts_err,
                        }
                    }
                    TypedColumn::DictUtf8 {
                        dict_data,
                        dict_offsets,
                        codes,
                        ..
                    } => {
                        let c = codes[row] as usize;
                        let bytes = &dict_data[dict_offsets[c] as usize..dict_offsets[c + 1] as usize];
                        match parse_rfc3339_bytes(bytes) {
                            Ok(_) => error.into(),
                            Err(ts_err) => ts_err,
                        }
                    }
                    _ => error.into(),
                };
                frontier.fail(row, row_error);
            }
            return Some(TypedColumn::Float64 {
                data: PaddedVec::from_vec(vec![0.0; len]),
                null: null.clone(),
                missing: missing.clone(),
            });
        }
    };
    let extract_part = |p: ParsedRfc3339| -> f64 {
        match unit {
            DatePartUnit::Second => p.second as f64,
            DatePartUnit::Minute => p.minute as f64,
            DatePartUnit::Hour => p.hour as f64,
            DatePartUnit::Day => p.day as f64,
            DatePartUnit::Month => p.month as f64,
            DatePartUnit::Year => p.year as f64,
        }
    };
    let mut out = vec![0.0f64; len];
    match column {
        TypedColumn::DateTime { data, .. } => {
            for row in set_rows(&rows) {
                let secs = data[row].div_euclid(1_000_000);
                out[row] = match unit {
                    DatePartUnit::Second => secs.rem_euclid(60) as f64,
                    DatePartUnit::Minute => (secs.rem_euclid(3600) / 60) as f64,
                    DatePartUnit::Hour => (secs.rem_euclid(86400) / 3600) as f64,
                    DatePartUnit::Day => chrono::DateTime::from_timestamp(secs, 0)
                        .expect("valid timestamp")
                        .day() as f64,
                    DatePartUnit::Month => chrono::DateTime::from_timestamp(secs, 0)
                        .expect("valid timestamp")
                        .month() as f64,
                    DatePartUnit::Year => chrono::DateTime::from_timestamp(secs, 0)
                        .expect("valid timestamp")
                        .year() as f64,
                };
            }
        }
        TypedColumn::Utf8 { data, offsets, .. } => {
            for row in set_rows(&rows) {
                let bytes = &data[offsets[row] as usize..offsets[row + 1] as usize];
                match parse_rfc3339_bytes(bytes) {
                    Ok(p) => out[row] = extract_part(p),
                    Err(error) => {
                        frontier.fail(row, error);
                        break;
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
            let dict_len = dict_offsets.len().saturating_sub(1);
            let mut cache: Vec<Option<f64>> = vec![None; dict_len];
            for row in set_rows(&rows) {
                let c = codes[row] as usize;
                let value = if let Some(v) = cache[c] {
                    v
                } else {
                    let bytes = &dict_data[dict_offsets[c] as usize..dict_offsets[c + 1] as usize];
                    match parse_rfc3339_bytes(bytes) {
                        Ok(p) => {
                            let v = extract_part(p);
                            cache[c] = Some(v);
                            v
                        }
                        Err(error) => {
                            frontier.fail(row, error);
                            break;
                        }
                    }
                };
                out[row] = value;
            }
        }
        _ => unreachable!(),
    }
    Some(TypedColumn::Float64 {
        data: PaddedVec::from_vec(out),
        null: null.clone(),
        missing: missing.clone(),
    })
}

/// `time_bucket(interval, dt)` over `TypedColumn::DateTime`, `TypedColumn::Utf8`, or `TypedColumn::DictUtf8`.
fn time_bucket_column(
    interval: &str,
    column: &TypedColumn,
    len: usize,
    active: &Bitmap,
    frontier: &mut Frontier,
) -> Option<TypedColumn> {
    use crate::functions::datetime::{CompiledTimeBucket, ParsedRfc3339, parse_rfc3339_bytes};

    let (null, missing) = match column {
        TypedColumn::DateTime { null, missing, .. }
        | TypedColumn::Utf8 { null, missing, .. }
        | TypedColumn::DictUtf8 { null, missing, .. } => (null, missing),
        _ => return None,
    };
    let rows = evaluated_rows(column, active, frontier);
    let compiled = match CompiledTimeBucket::parse(interval) {
        Ok(compiled) => compiled,
        Err(error) => {
            if let Some(row) = first_set_below(&rows, frontier.limit()) {
                // Match row-evaluator precedence: timestamp string parsing runs before interval parsing.
                let row_error = match column {
                    TypedColumn::Utf8 { data, offsets, .. } => {
                        let bytes = &data[offsets[row] as usize..offsets[row + 1] as usize];
                        match parse_rfc3339_bytes(bytes) {
                            Ok(_) => error,
                            Err(ts_err) => ts_err,
                        }
                    }
                    TypedColumn::DictUtf8 {
                        dict_data,
                        dict_offsets,
                        codes,
                        ..
                    } => {
                        let c = codes[row] as usize;
                        let bytes = &dict_data[dict_offsets[c] as usize..dict_offsets[c + 1] as usize];
                        match parse_rfc3339_bytes(bytes) {
                            Ok(_) => error,
                            Err(ts_err) => ts_err,
                        }
                    }
                    _ => error,
                };
                frontier.fail(row, row_error);
            }
            return Some(TypedColumn::DateTime {
                data: PaddedVec::from_vec(vec![0i64; len]),
                null: null.clone(),
                missing: missing.clone(),
            });
        }
    };
    let step_secs = match compiled {
        CompiledTimeBucket::Seconds(n) => Some(i64::from(n)),
        CompiledTimeBucket::Minutes(n) => Some(i64::from(n) * 60),
        CompiledTimeBucket::Hours(n) => Some(i64::from(n) * 3600),
        CompiledTimeBucket::Days(_) => None,
    };

    if let TypedColumn::DateTime { data, .. } = column {
        let mut out = vec![0i64; len];
        for row in set_rows(&rows) {
            let micros = data[row];
            let secs = micros.div_euclid(1_000_000);
            if let Some(step) = step_secs {
                if let Some(bucket_micros) = secs
                    .div_euclid(step)
                    .checked_mul(step)
                    .and_then(|s| s.checked_mul(1_000_000))
                {
                    out[row] = bucket_micros;
                    continue;
                }
            }
            let nanos = (micros.rem_euclid(1_000_000) * 1000) as u32;
            let dt = chrono::DateTime::from_timestamp(secs, nanos)
                .expect("valid timestamp")
                .fixed_offset();
            match compiled.apply(&dt) {
                Ok(bucketed) => out[row] = bucketed.timestamp_micros(),
                Err(error) => {
                    frontier.fail(row, error);
                    break;
                }
            }
        }
        return Some(TypedColumn::DateTime {
            data: PaddedVec::from_vec(out),
            null: null.clone(),
            missing: missing.clone(),
        });
    }

    // String timestamp path (`Utf8` / `DictUtf8`): emit compact UTC `TypedColumn::DateTime` when
    // every evaluated row is UTC (`offset_secs == 0`), lazily promoting to `TypedColumn::Mixed`
    // only if a non-UTC offset appears (so `FixedOffset` is preserved identically to rows).
    #[derive(Clone)]
    enum BucketCell {
        UtcMicros(i64),
        Fixed(chrono::DateTime<chrono::FixedOffset>),
    }
    let bucket_parsed = |p: ParsedRfc3339| -> Result<BucketCell, ExpressionError> {
        if p.offset_secs == 0 {
            if let Some(step) = step_secs {
                let secs = p.utc_secs();
                if let Some(bucket_micros) = secs
                    .div_euclid(step)
                    .checked_mul(step)
                    .and_then(|s| s.checked_mul(1_000_000))
                {
                    return Ok(BucketCell::UtcMicros(bucket_micros));
                }
            }
            let dt = p.to_datetime()?;
            let bucketed = compiled.apply(&dt)?;
            return Ok(BucketCell::UtcMicros(bucketed.timestamp_micros()));
        }
        let dt = p.to_datetime()?;
        compiled.apply(&dt).map(BucketCell::Fixed)
    };

    let promote_to_mixed = |out_micros: &[i64], upto_row: usize| -> Vec<Value> {
        let mut mixed = vec![Value::Missing; len];
        for r in 0..len {
            if !missing.is_set(r) {
                mixed[r] = Value::Missing;
            } else if !null.is_set(r) {
                mixed[r] = Value::Null;
            } else if r < upto_row && rows.is_set(r) {
                let m = out_micros[r];
                let secs = m.div_euclid(1_000_000);
                let nanos = (m.rem_euclid(1_000_000) * 1000) as u32;
                let dt = chrono::DateTime::from_timestamp(secs, nanos)
                    .expect("valid timestamp")
                    .fixed_offset();
                mixed[r] = Value::DateTime(dt);
            }
        }
        mixed
    };

    let mut out_micros = vec![0i64; len];
    let mut out_mixed: Option<Vec<Value>> = None;

    match column {
        TypedColumn::Utf8 { data, offsets, .. } => {
            for row in set_rows(&rows) {
                let bytes = &data[offsets[row] as usize..offsets[row + 1] as usize];
                let cell = match parse_rfc3339_bytes(bytes).and_then(&bucket_parsed) {
                    Ok(cell) => cell,
                    Err(error) => {
                        frontier.fail(row, error);
                        break;
                    }
                };
                match cell {
                    BucketCell::UtcMicros(m) => {
                        if let Some(mixed) = out_mixed.as_mut() {
                            let secs = m.div_euclid(1_000_000);
                            let nanos = (m.rem_euclid(1_000_000) * 1000) as u32;
                            let dt = chrono::DateTime::from_timestamp(secs, nanos)
                                .expect("valid timestamp")
                                .fixed_offset();
                            mixed[row] = Value::DateTime(dt);
                        } else {
                            out_micros[row] = m;
                        }
                    }
                    BucketCell::Fixed(dt) => {
                        let mixed = out_mixed.get_or_insert_with(|| promote_to_mixed(&out_micros, row));
                        mixed[row] = Value::DateTime(dt);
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
            let dict_len = dict_offsets.len().saturating_sub(1);
            let mut cache: Vec<Option<BucketCell>> = vec![None; dict_len];
            for row in set_rows(&rows) {
                let c = codes[row] as usize;
                let cell = if let Some(cached) = cache[c].clone() {
                    cached
                } else {
                    let bytes = &dict_data[dict_offsets[c] as usize..dict_offsets[c + 1] as usize];
                    match parse_rfc3339_bytes(bytes).and_then(&bucket_parsed) {
                        Ok(parsed) => {
                            cache[c] = Some(parsed.clone());
                            parsed
                        }
                        Err(error) => {
                            frontier.fail(row, error);
                            break;
                        }
                    }
                };
                match cell {
                    BucketCell::UtcMicros(m) => {
                        if let Some(mixed) = out_mixed.as_mut() {
                            let secs = m.div_euclid(1_000_000);
                            let nanos = (m.rem_euclid(1_000_000) * 1000) as u32;
                            let dt = chrono::DateTime::from_timestamp(secs, nanos)
                                .expect("valid timestamp")
                                .fixed_offset();
                            mixed[row] = Value::DateTime(dt);
                        } else {
                            out_micros[row] = m;
                        }
                    }
                    BucketCell::Fixed(dt) => {
                        let mixed = out_mixed.get_or_insert_with(|| promote_to_mixed(&out_micros, row));
                        mixed[row] = Value::DateTime(dt);
                    }
                }
            }
        }
        _ => unreachable!(),
    }

    match out_mixed {
        Some(data) => Some(TypedColumn::Mixed {
            data,
            null: null.clone(),
            missing: missing.clone(),
        }),
        None => Some(TypedColumn::DateTime {
            data: PaddedVec::from_vec(out_micros),
            null: null.clone(),
            missing: missing.clone(),
        }),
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
            let active_count = present.count_ones();
            let dense = active_count == len;
            let init_cap = if dense {
                data.len() + 8
            } else {
                active_count.saturating_mul(16).min(data.len()) + 8
            };
            let mut out = Vec::with_capacity(init_cap);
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
#[path = "batch_kernels_tests.rs"]
pub(crate) mod tests;
