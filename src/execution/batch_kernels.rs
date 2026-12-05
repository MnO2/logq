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
//! at. `lean/Logq/Kernel.lean` proves this (`frontier_eq_rowMajor`).

use crate::common::types::{Value, Variables};
use crate::execution::batch::{ColumnBatch, ColumnScope, TypedColumn};
use crate::execution::batch_expression::{BoundExpression, BoundFormula};
use crate::execution::types::{ExpressionError, Formula};
use crate::functions::FunctionRegistry;
use crate::functions::registry::BuiltinKernel;
use crate::simd::bitmap::Bitmap;
use crate::simd::padded_vec::PaddedVec;
use compact_str::CompactString;
use std::borrow::Cow;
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
/// that fails, which moves the frontier there with that row's error.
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
                        return None;
                    }
                };
                Some(Operand::Column(Cow::Owned(column)))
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
        let registry = std::sync::Arc::new(crate::functions::register_all().unwrap());
        let len = columns.first().map_or(1, |(_, column)| match column {
            TypedColumn::Int64 { data, .. } | TypedColumn::DateTime { data, .. } => data.len(),
            TypedColumn::Float64 { data, .. } => data.len(),
            TypedColumn::Utf8 { offsets, .. } => offsets.len() - 1,
            TypedColumn::DictUtf8 { codes, .. } => codes.len(),
            TypedColumn::Mixed { data, .. } => data.len(),
            TypedColumn::Boolean { null, .. } => null.words.len() * 64,
        });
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
            assert!(
                used_kernel.is_none_or(|used| used == operand.is_some()),
                "kernel support must not depend on the selection: {expression:?}"
            );
            used_kernel = Some(operand.is_some());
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
}
