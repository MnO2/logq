use super::*;
use crate::common::position::Position;
use crate::common::types::Variables;
use crate::execution::batch::{BatchSchema, BatchToRowAdapter, ColumnType};
use crate::execution::types::{Expression, Named, Relation};
use crate::simd::padded_vec::PaddedVec;
use crate::simd::selection::SelectionVector;
use crate::syntax::ast::{CastType, PathExpr, PathSegment};

/// A test cell: MISSING, NULL, or a value.
#[derive(Clone, Debug)]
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
        Position::UNKNOWN,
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
        // `DateTime` equality is the instant's: the offset and nanoseconds must agree as well.
        (Value::DateTime(left), Value::DateTime(right)) => {
            left == right
                && left.offset() == right.offset()
                && left.timestamp_subsec_nanos() == right.timestamp_subsec_nanos()
        }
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
    let Some(Operand::Column(output)) = bound.evaluate_column(&kernel_input(&batch, &registry), &active, &mut frontier)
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
        (call("reverse", vec![field("s")]), strings.clone()),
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
    Formula::Predicate(relation, Box::new(left), Box::new(right), Position::UNKNOWN)
}

fn like(value: Expression, pattern: &str) -> Formula {
    Formula::Like(Box::new(value), Box::new(text(pattern)), Position::UNKNOWN)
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
            Formula::NotLike(Box::new(field("s")), Box::new(text("%World")), Position::UNKNOWN),
            Formula::Like(
                Box::new(field("s")),
                Box::new(Expression::Constant(Value::Null)),
                Position::UNKNOWN,
            ),
            Formula::Like(Box::new(field("n")), Box::new(text("%")), Position::UNKNOWN),
            Formula::Like(
                Box::new(call("upper", vec![field("s")])),
                Box::new(text("%WORLD")),
                Position::UNKNOWN,
            ),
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
    Expression::Cast(Box::new(expression), kind, Position::UNKNOWN)
}

const KINDS: [CastType; 5] = [
    CastType::Int,
    CastType::Float,
    CastType::Varchar,
    CastType::Boolean,
    CastType::Timestamp,
];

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
                    | (
                        TypedColumn::Int64 { .. } | TypedColumn::Float64 { .. } | TypedColumn::Boolean { .. },
                        CastType::Timestamp
                    )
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
        case(vec![(positive(), call("reverse", vec![field("m")]))], Some(text("-"))),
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
        (call("trim", vec![field("s")]), true),
        (call("ltrim", vec![field("s")]), true),
        (call("rtrim", vec![field("s")]), true),
        (call("substring", vec![field("s"), int(2), int(3)]), true),
        (call("char_length", vec![field("s")]), true),
        (call("Concat", vec![field("s"), text("!")]), true),
        (call("date_part", vec![text("hour"), field("a")]), true),
        (call("time_bucket", vec![text("5m"), field("a")]), true),
        (cast_to(field("s"), CastType::Timestamp), true),
        (
            call(
                "time_bucket",
                vec![text("5m"), cast_to(field("s"), CastType::Timestamp)],
            ),
            true,
        ),
        (
            call(
                "plus",
                vec![call("times", vec![field("a"), int(2)]), call("abs", vec![field("a")])],
            ),
            true,
        ),
        (
            call(
                "plus",
                vec![call("times", vec![field("a"), int(2)]), call("sqrt", vec![field("a")])],
            ),
            false,
        ),
        (call("lower", vec![call("reverse", vec![field("s")])]), false),
        (call("lower", vec![nested]), false),
        (
            case(vec![(positive(), call("reverse", vec![field("s")]))], Some(text("-"))),
            false,
        ),
        (cast_to(call("nosuchfunction", vec![field("a")]), CastType::Int), false),
    ] {
        let bound = BoundExpression::bind(&expression, &schema, &Variables::new(), &registry);
        assert_eq!(bound.has_kernel_shape(), expected, "{expression:?}");
    }
}

#[test]
fn expanded_string_and_datetime_kernels_match_row_evaluator_and_preserve_dict() {
    use chrono::TimeZone;

    let strings_raw = vec![
        Some("  hello world  "),
        Some("  日本語🚀  "),
        None,
        Some("\tfoo\n"),
        Some(""),
        Some("abcdef"),
    ];
    let mut null = Bitmap::all_set(6);
    let mut missing = Bitmap::all_set(6);
    null.unset(2);
    missing.unset(4);

    let utf8_col = {
        let mut data = Vec::new();
        let mut offsets = vec![0u32];
        for s in &strings_raw {
            if let Some(s) = s {
                data.extend_from_slice(s.as_bytes());
            }
            offsets.push(data.len() as u32);
        }
        TypedColumn::Utf8 {
            data: PaddedVec::from_vec(data),
            offsets: PaddedVec::from_vec(offsets),
            null: null.clone(),
            missing: missing.clone(),
        }
    };
    let dict_col = {
        let entries = ["  hello world  ", "  日本語🚀  ", "\tfoo\n", "abcdef"];
        let mut dict_data = Vec::new();
        let mut dict_offsets = vec![0u32];
        for e in entries {
            dict_data.extend_from_slice(e.as_bytes());
            dict_offsets.push(dict_data.len() as u32);
        }
        TypedColumn::DictUtf8 {
            dict_data: PaddedVec::from_vec(dict_data),
            dict_offsets: PaddedVec::from_vec(dict_offsets),
            codes: PaddedVec::from_vec(vec![0, 1, 0, 2, 0, 3]),
            null: null.clone(),
            missing: missing.clone(),
        }
    };
    let dt_micros = vec![
        chrono::Utc
            .with_ymd_and_hms(2026, 12, 5, 14, 37, 52)
            .unwrap()
            .timestamp_micros()
            + 123_456,
        -1i64, // 1969-12-31 23:59:59.999999 UTC (pre-epoch negative)
        0i64,  // NULL slot
        chrono::Utc
            .with_ymd_and_hms(2024, 2, 29, 0, 0, 0)
            .unwrap()
            .timestamp_micros(),
        0i64, // MISSING slot
        chrono::Utc
            .with_ymd_and_hms(2026, 1, 1, 23, 59, 59)
            .unwrap()
            .timestamp_micros(),
    ];
    let dt_col = TypedColumn::DateTime {
        data: PaddedVec::from_vec(dt_micros),
        null: null.clone(),
        missing: missing.clone(),
    };

    let expressions = [
        call("trim", vec![field("s")]),
        call("trim", vec![field("d")]),
        call("ltrim", vec![field("s")]),
        call("ltrim", vec![field("d")]),
        call("rtrim", vec![field("s")]),
        call("rtrim", vec![field("d")]),
        call("substring", vec![field("s"), int(3)]),
        call("substring", vec![field("s"), int(3), int(4)]),
        call("substring", vec![field("d"), int(3), int(4)]),
        call("substring", vec![field("s"), int(0), int(2)]),
        call("substring", vec![field("s"), int(-3)]),
        call("substring", vec![field("s"), int(-3), int(2)]),
        call("substring", vec![field("d"), int(-2), int(1)]),
        call("substring", vec![field("s"), int(-100), int(97)]),
        call("substring", vec![field("d"), int(i64::MIN), int(i64::MAX)]),
        call("substring", vec![field("s"), int(2), int(-5)]),
        call("substring", vec![field("s"), int(50), int(5)]),
        call("char_length", vec![field("s")]),
        call("char_length", vec![field("d")]),
        call("character_length", vec![field("d")]),
        call("Concat", vec![field("s"), text("!")]),
        call("Concat", vec![text("pre:"), field("d")]),
        call("Concat", vec![field("s"), field("d")]),
        call("date_part", vec![text("second"), field("ts")]),
        call("date_part", vec![text("minute"), field("ts")]),
        call("date_part", vec![text("hour"), field("ts")]),
        call("date_part", vec![text("day"), field("ts")]),
        call("date_part", vec![text("month"), field("ts")]),
        call("date_part", vec![text("year"), field("ts")]),
        call("date_part", vec![text("bogus"), field("ts")]),
        call("time_bucket", vec![text("5 seconds"), field("ts")]),
        call("time_bucket", vec![text("5m"), field("ts")]),
        call("time_bucket", vec![text("6 hours"), field("ts")]),
        call("time_bucket", vec![text("2 days"), field("ts")]),
        call("time_bucket", vec![text("0 seconds"), field("ts")]),
    ];

    let columns = [("s", utf8_col), ("d", dict_col), ("ts", dt_col)];
    for expression in &expressions {
        assert!(
            kernel_matches_rows(expression, &columns),
            "expected typed kernel to run for {expression:?}"
        );
    }

    // Verify dictionary encoding is preserved for dict-pushed string kernels.
    let batch = ColumnBatch {
        columns: columns.iter().map(|(_, c)| c.clone()).collect(),
        names: columns.iter().map(|(n, _)| (*n).to_string()).collect(),
        selection: SelectionVector::All,
        len: 6,
    };
    let registry = Arc::new(crate::functions::register_all().unwrap());
    let schema = BatchSchema {
        names: batch.names.clone(),
        types: vec![ColumnType::Mixed; 3],
    };
    let active = Bitmap::all_set(6);
    let input = KernelInput {
        batch: &batch,
        scopes: &[],
        variables: &Variables::new(),
        registry: &registry,
    };
    for dict_expr in [
        call("trim", vec![field("d")]),
        call("substring", vec![field("d"), int(2), int(3)]),
        call("Concat", vec![text("p:"), field("d")]),
    ] {
        let mut bound = BoundExpression::bind(&dict_expr, &schema, &Variables::new(), &registry);
        let mut frontier = Frontier::new(6);
        let operand = bound.evaluate_column(&input, &active, &mut frontier).unwrap();
        assert!(
            matches!(operand.into_output(6, &active), TypedColumn::DictUtf8 { .. }),
            "expected DictUtf8 output for {dict_expr:?}"
        );
    }
}

#[test]
fn iso_string_date_part_and_time_bucket_kernels_match_rows() {
    let make_dict = |entries: &[&str], cells: &[Cell<u16>]| -> TypedColumn {
        let mut dict_data = Vec::new();
        let mut dict_offsets = vec![0u32];
        for e in entries {
            dict_data.extend_from_slice(e.as_bytes());
            dict_offsets.push(dict_data.len() as u32);
        }
        let (null, missing) = bitmaps(cells);
        let codes: Vec<u16> = cells
            .iter()
            .map(|c| match c {
                Is(code) => *code,
                Null | Missing => 0,
            })
            .collect();
        TypedColumn::DictUtf8 {
            dict_data: PaddedVec::from_vec(dict_data),
            dict_offsets: PaddedVec::from_vec(dict_offsets),
            codes: PaddedVec::from_vec(codes),
            null,
            missing,
        }
    };
    let utc_utf8 = utf8(&[
        Is(b"2026-07-11T00:03:45.123Z"),
        Null,
        Missing,
        Is(b"2024-02-29T23:58:01Z"),
        Is(b"2026-07-11 12:34:56.789012Z"),
        Is(b"1969-12-31T23:59:59Z"),
    ]);
    let utc_dict = make_dict(
        &["2026-07-11T00:03:45.123Z", "2024-02-29T23:58:01Z"],
        &[Is(0), Null, Missing, Is(1), Is(0), Is(1)],
    );
    let offset_utf8 = utf8(&[
        Is(b"2026-07-11T00:03:45+02:00"),
        Null,
        Missing,
        Is(b"2026-07-11T23:58:01-05:30"),
        Is(b"2026-07-11T12:00:00Z"),
        Is(b"2026-07-11T05:15:30+00:00"),
    ]);
    let with_bad_utf8 = utf8(&[
        Is(b"2026-07-11T00:03:45Z"),
        Null,
        Is(b"not-a-timestamp"),
        Missing,
        Is(b"2026-07-11T01:02:03Z"),
        Is(b"2023-02-29T00:00:00Z"),
    ]);
    let with_bad_dict = make_dict(
        &["2026-07-11T00:03:45Z", "bad-ts"],
        &[Is(0), Null, Is(1), Missing, Is(0), Is(1)],
    );

    let columns = [
        ("u", utc_utf8),
        ("d", utc_dict),
        ("o", offset_utf8),
        ("bad_u", with_bad_utf8),
        ("bad_d", with_bad_dict),
    ];

    for col in ["u", "d", "o", "bad_u", "bad_d"] {
        for unit in ["second", "minute", "hour", "day", "month", "year", "bogus"] {
            let expr = call("date_part", vec![text(unit), field(col)]);
            assert!(
                kernel_matches_rows(&expr, &columns),
                "date_part({unit}, {col}) kernel disagreed with rows"
            );
        }
        for interval in ["5 seconds", "5m", "6 hours", "2 days", "0 seconds"] {
            let expr = call("time_bucket", vec![text(interval), field(col)]);
            assert!(
                kernel_matches_rows(&expr, &columns),
                "time_bucket({interval}, {col}) kernel disagreed with rows"
            );
        }
    }

    // Verify all-UTC Utf8 / DictUtf8 time_bucket returns compact TypedColumn::DateTime (no Mixed fallback).
    let batch = ColumnBatch {
        columns: columns.iter().map(|(_, c)| c.clone()).collect(),
        names: columns.iter().map(|(n, _)| (*n).to_string()).collect(),
        selection: SelectionVector::All,
        len: 6,
    };
    let registry = Arc::new(crate::functions::register_all().unwrap());
    let schema = BatchSchema {
        names: batch.names.clone(),
        types: vec![ColumnType::Mixed; columns.len()],
    };
    let active = Bitmap::all_set(6);
    let input = KernelInput {
        batch: &batch,
        scopes: &[],
        variables: &Variables::new(),
        registry: &registry,
    };
    for col in ["u", "d"] {
        let expr = call("time_bucket", vec![text("5m"), field(col)]);
        let mut bound = BoundExpression::bind(&expr, &schema, &Variables::new(), &registry);
        let mut frontier = Frontier::new(6);
        let operand = bound.evaluate_column(&input, &active, &mut frontier).unwrap();
        assert!(
            matches!(operand.into_output(6, &active), TypedColumn::DateTime { .. }),
            "expected TypedColumn::DateTime for UTC time_bucket({col})"
        );
    }
}

/// Timestamp text: UTC and other offsets, every precision, the forms of the grammar, and cells
/// that are not timestamps, around NULL and MISSING.
const TIMESTAMP_TEXT: &[Cell<&[u8]>] = &[
    Is(b"2026-07-11T00:07:00.137Z"),
    Is(b"2026-07-11T00:04:59.999Z"),
    Null,
    Is(b"2026-07-11 23:59:59.123456"),
    Missing,
    Is(b"2026-07-11T00:07:00.137Z"),
    Is(b"1969-12-31T23:59:59.999999Z"),
    Is(b"2024-02-29"),
    Is(b"2026-07-11 00:05:00+0000"),
    Is(b"2026-07-11 00:05:00 +00:00"),
    Is(b"2026-12-06 10:20:30"),
    Is(b"2026-12-06"),
    Is(b"2026-07-11t00:07:00z"),
];

const OFFSET_TEXT: &[Cell<&[u8]>] = &[
    Is(b"2026-04-07T10:13:47.987654321+05:45"),
    Is(b"2026-04-07T10:13:47Z"),
    Missing,
    Is(b"2015-11-01 18:45:37.691548 -03:30"),
    Null,
    Is(b"1969-12-31T23:59:59.999999999-03:30"),
    Is(b"2026-04-07T23:59:59.5+0100"),
    Is(b"2026-04-07T10:13:47.1234567891-08"),
    Is(b"2026-04-07T00:00:00.000000001-12"),
];

const NOT_TIMESTAMPS: &[&[u8]] = &[
    b"",
    b"garbage",
    b"2026-02-30T00:00:00Z",
    b"2026-07-11T23:59:60Z",
    b"2026-07-11T23:59:60",
    b"2026-04-07T23:59:59,5+0100",
    b" 2026-07-11T00:00:00Z",
    b"2026-07-11T00:00:00 UTC",
    b"2026-07-11T00:00Z",
    b"\xff2026-07-11",
    b"2026-07-11T00:00:00\xc3",
];

fn timestamp_expressions(name: &str) -> Vec<Expression> {
    let mut expressions = vec![cast_to(field(name), CastType::Timestamp)];
    for unit in ["second", "minute", "hour", "day", "month", "year", "bogus"] {
        expressions.push(call("date_part", vec![text(unit), field(name)]));
        expressions.push(call(
            "date_part",
            vec![text(unit), cast_to(field(name), CastType::Timestamp)],
        ));
    }
    for interval in [
        "15s",
        "5m",
        "5 minutes",
        "2h",
        "1d",
        "2 days",
        "7 days",
        "0s",
        "7s",
        "bogus",
    ] {
        expressions.push(call("time_bucket", vec![text(interval), field(name)]));
        expressions.push(call(
            "time_bucket",
            vec![text(interval), cast_to(field(name), CastType::Timestamp)],
        ));
    }
    expressions
}

#[test]
fn timestamp_text_kernels_match_rows_on_plain_and_dictionary_strings() {
    let mut sources: Vec<Vec<Cell<&[u8]>>> = vec![TIMESTAMP_TEXT.to_vec(), OFFSET_TEXT.to_vec()];
    for bad in NOT_TIMESTAMPS {
        // A cell that is not a timestamp behind good ones and absent ones, and repeated.
        sources.push(vec![
            Is(b"2026-07-11T00:07:00.137Z"),
            Null,
            Missing,
            Is(b"2026-04-07T10:13:47+05:45"),
            Is(*bad),
            Is(b"2026-07-11T00:07:00.137Z"),
            Is(*bad),
        ]);
        sources.push(vec![Is(*bad)]);
    }
    for cells in &sources {
        for column in [utf8(cells), dict(cells)] {
            for expression in timestamp_expressions("ts") {
                // Every expression over a typed operand runs as a kernel, except a function of
                // a cast that left offsets or nanoseconds in a dynamic column.
                let used = kernel_matches_rows(&expression, &[("ts", column.clone())]);
                let over_cast = matches!(&expression, Expression::Function(_, arguments, _)
                    if matches!(arguments.last(), Some(Named::Expression(Expression::Cast(..), _))));
                assert!(used || over_cast, "{expression:?} over {cells:?}");
            }
        }
    }
}

/// The column a kernel gives for `expression` over the cells of `ts`, with every row active.
fn kernel_column(expression: &Expression, cells: &[Cell<&[u8]>]) -> TypedColumn {
    let len = cells.len();
    let registry = Arc::new(crate::functions::register_all().unwrap());
    let batch = ColumnBatch {
        columns: vec![utf8(cells)],
        names: vec!["ts".into()],
        selection: SelectionVector::All,
        len,
    };
    let schema = BatchSchema {
        names: batch.names.clone(),
        types: vec![ColumnType::Utf8],
    };
    let mut bound = BoundExpression::bind(expression, &schema, &Variables::new(), &registry);
    let mut frontier = Frontier::new(len);
    let active = Bitmap::all_set(len);
    let operand = bound
        .evaluate_column(&kernel_input(&batch, &registry), &active, &mut frontier)
        .unwrap_or_else(|| panic!("{expression:?} has a kernel"));
    assert!(frontier.into_failure().is_none(), "{expression:?}");
    operand.into_output(len, &active)
}

#[test]
fn utc_timestamps_in_whole_microseconds_make_a_typed_column_and_others_keep_their_values() {
    let utc: &[Cell<&[u8]>] = &[
        Is(b"2026-07-11T00:07:00.137Z"),
        Null,
        Is(b"2026-07-11 00:07:00.123456"),
        Missing,
    ];
    let offset: &[Cell<&[u8]>] = &[Is(b"2026-07-11T00:07:00.137Z"), Is(b"2026-07-11T02:07:00+02:00")];
    let nanos: &[Cell<&[u8]>] = &[Is(b"2026-07-11T00:07:00.123456789Z"), Null];
    let cast = cast_to(field("ts"), CastType::Timestamp);
    let bucket = call("time_bucket", vec![text("5m"), field("ts")]);
    let hour = call("date_part", vec![text("hour"), field("ts")]);
    assert!(matches!(kernel_column(&cast, utc), TypedColumn::DateTime { .. }));
    assert!(matches!(kernel_column(&bucket, utc), TypedColumn::DateTime { .. }));
    // A bucket has no fraction, so nanosecond timestamps still bucket into a typed column.
    assert!(matches!(kernel_column(&bucket, nanos), TypedColumn::DateTime { .. }));
    assert!(matches!(kernel_column(&cast, nanos), TypedColumn::Mixed { .. }));
    assert!(matches!(kernel_column(&cast, offset), TypedColumn::Mixed { .. }));
    assert!(matches!(kernel_column(&bucket, offset), TypedColumn::Mixed { .. }));
    assert!(matches!(kernel_column(&hour, offset), TypedColumn::Float64 { .. }));
    let Value::DateTime(local) = BatchToRowAdapter::extract_value(&kernel_column(&bucket, offset), 1) else {
        panic!("a bucket");
    };
    assert_eq!(local.to_rfc3339(), "2026-07-11T02:05:00+02:00");
    // Over a typed timestamp column, a cast to a timestamp is the column itself.
    assert!(kernel_matches_rows(
        &call(
            "time_bucket",
            vec![
                text("5m"),
                cast_to(cast_to(field("ts"), CastType::Timestamp), CastType::Timestamp)
            ]
        ),
        &[("ts", utf8(utc))]
    ));
}

#[test]
fn coalesce_kernel_matches_rows_and_preserves_error_frontier() {
    let expressions = vec![
        Expression::Coalesce(vec![]),
        Expression::Coalesce(vec![field("n")]),
        Expression::Coalesce(vec![field("n"), int(0)]),
        Expression::Coalesce(vec![field("n"), field("p"), int(-1)]),
        Expression::Coalesce(vec![
            Expression::Constant(Value::Null),
            field("m"),
            call("upper", vec![field("s")]),
            text("fallback"),
        ]),
        Expression::Coalesce(vec![
            Expression::Constant(Value::Null),
            Expression::Constant(Value::Missing),
        ]),
        // Error in first arg vs error in fallback arg: fallback must only run on NULL/MISSING rows
        // strictly before the frontier of an earlier arg's failure.
        Expression::Coalesce(vec![field("n"), cast_to(field("s"), CastType::Int)]),
        Expression::Coalesce(vec![
            cast_to(field("s"), CastType::Int),
            call("times", vec![field("p"), int(1 << 40)]),
        ]),
        Expression::Coalesce(vec![
            call("times", vec![field("p"), int(1 << 40)]),
            cast_to(field("s"), CastType::Int),
        ]),
        Expression::Coalesce(vec![int(42), cast_to(text("bad"), CastType::Int)]),
    ];
    for seed in 0..8 {
        let columns = case_columns(seed);
        for expression in &expressions {
            assert!(kernel_matches_rows(expression, &columns), "seed {seed}: {expression:?}");
        }
    }

    // Mismatched branch types cleanly decline to row evaluator.
    let columns = case_columns(1);
    assert!(!kernel_matches_rows(
        &Expression::Coalesce(vec![field("n"), text("fallback")]),
        &columns
    ));
}
