use super::*;
use crate::common::position::Position;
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
    let cast = Expression::Cast(Box::new(variable("value")), CastType::Int, Position::UNKNOWN);
    let invalid = Formula::ExpressionPredicate(Box::new(Expression::Function(
        "unknown".into(),
        vec![],
        Position::UNKNOWN,
    )));
    for formula in [
        Formula::Predicate(
            Relation::MoreThan,
            Box::new(cast.clone()),
            Box::new(variable("minimum")),
            Position::UNKNOWN,
        ),
        Formula::IsMissing(Box::new(cast.clone())),
        Formula::IsNull(Box::new(cast.clone())),
        Formula::In(
            Box::new(cast.clone()),
            vec![
                Expression::Constant(Value::Int(12)),
                Expression::Function("unknown".into(), vec![], Position::UNKNOWN),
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
        Position::UNKNOWN,
    );
    let formula = Formula::And(
        Box::new(Formula::Predicate(
            Relation::MoreThan,
            Box::new(plus_one),
            Box::new(Expression::Constant(Value::Int(0))),
            Position::UNKNOWN,
        )),
        Box::new(Formula::Like(
            Box::new(variable("s")),
            Box::new(Expression::Constant(Value::String("a%".into()))),
            Position::UNKNOWN,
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
        Position::UNKNOWN,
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
            Position::UNKNOWN,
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
        Position::UNKNOWN,
    );
    assert!(evaluate_batch_predicate(&error, &batch, &Variables::new(), &registry).is_err());
    let unknown = Formula::Predicate(
        Relation::Equal,
        Box::new(variable("value")),
        Box::new(Expression::Constant(Value::Int(1))),
        Position::UNKNOWN,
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
        Position::UNKNOWN,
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
            Position::UNKNOWN,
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
        Position::UNKNOWN,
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
        Position::UNKNOWN,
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
        Position::UNKNOWN,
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
        Position::UNKNOWN,
    );
    let f2 = Formula::Predicate(
        Relation::LessEqual,
        Box::new(Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(
            "code".to_string(),
        )]))),
        Box::new(Expression::Constant(Value::Int(300))),
        Position::UNKNOWN,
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
        Position::UNKNOWN,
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
        Position::UNKNOWN,
    );
    let right = Formula::Predicate(
        Relation::MoreThan,
        Box::new(Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(
            "code".to_string(),
        )]))),
        Box::new(Expression::Constant(Value::Int(0))),
        Position::UNKNOWN,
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
        Position::UNKNOWN,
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
        Position::UNKNOWN,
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
        Position::UNKNOWN,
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
        Position::UNKNOWN,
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
        Position::UNKNOWN,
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
        Position::UNKNOWN,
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
            Expression::Cast(
                Box::new(constant(string("12"))),
                crate::syntax::ast::CastType::Int,
                Position::UNKNOWN,
            ),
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

    let lower_s = Expression::Function(
        "lower".into(),
        vec![Named::Expression(variable("s"), None)],
        Position::UNKNOWN,
    );
    let doubled_x = Expression::Function(
        "Times".into(),
        vec![
            Named::Expression(variable("x"), None),
            Named::Expression(Expression::Constant(Value::Int(2)), None),
        ],
        Position::UNKNOWN,
    );

    let set_no_null = Arc::new(SemiJoinSet::from_values(vec![s("get"), s("post")]));
    let set_with_null = Arc::new(SemiJoinSet::from_values(vec![s("get"), Value::Null]));

    let formulas = vec![
        // Computed LIKE & NOT LIKE (both prefix fast shape and `_` regex shape)
        Formula::Like(
            Box::new(lower_s.clone()),
            Box::new(Expression::Constant(s("/api/v1/%"))),
            Position::UNKNOWN,
        ),
        Formula::NotLike(
            Box::new(lower_s.clone()),
            Box::new(Expression::Constant(s("/api/v1/%"))),
            Position::UNKNOWN,
        ),
        Formula::Not(Box::new(Formula::Like(
            Box::new(lower_s.clone()),
            Box::new(Expression::Constant(s("g_t"))),
            Position::UNKNOWN,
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
        Box::new(Expression::Cast(
            Box::new(variable("s")),
            CastType::Int,
            Position::UNKNOWN,
        )),
        vec![Expression::Constant(Value::Int(10))],
    );
    let failure = evaluate_batch_predicate_in_row_order(&cast_in, &bad_batch, &Variables::new(), &registry)
        .expect_err("row 1 CAST('bad' AS INT) must fail");
    assert_eq!(failure.failed_row, 1);
    assert!(failure.passed.is_set(0));
    assert!(!failure.passed.is_set(1));
}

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
                    let expected = crate::execution::types::with_like_regex(&pattern, |re| re.is_match(text)).unwrap();
                    assert_eq!(shape.matches(text.as_bytes()), expected, "{pattern:?} on {text:?}");
                }
            }
        }
    }
    assert!(checked > 100, "{checked}");
}
