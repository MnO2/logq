use super::*;
use crate::common::position::Position;
use crate::simd::bitmap::Bitmap;
use crate::simd::padded_vec::PaddedVec;
use crate::simd::selection::SelectionVector;
use crate::syntax::ast::{CastType, PathExpr, PathSegment};

struct ExpressionBatch {
    batch: Option<ColumnBatch>,
    schema: BatchSchema,
}

impl BatchStream for ExpressionBatch {
    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        Ok(self.batch.take())
    }
    fn schema(&self) -> &BatchSchema {
        &self.schema
    }
    fn close(&self) {}
}

fn expression_operator(
    batch: ColumnBatch,
    expressions: Vec<Named>,
    registry: Arc<FunctionRegistry>,
) -> BatchExpressionOperator {
    let schema = BatchSchema {
        names: batch.names.clone(),
        types: vec![ColumnType::Mixed; batch.names.len()],
    };
    BatchExpressionOperator::new(
        Box::new(ExpressionBatch {
            batch: Some(batch),
            schema,
        }),
        &expressions,
        Variables::new(),
        registry,
    )
}

fn field(name: &str) -> Expression {
    Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(name.into())]))
}

#[test]
fn failing_row_passes_the_rows_before_it_and_raises_its_error_next() {
    let registry = Arc::new(crate::functions::register_all().unwrap());
    // `x + 1`: rows 0 and 2 succeed, row 1 fails, and row 3 (inactive) would fail.
    let batch = || {
        let mut active = Bitmap::all_set(4);
        active.unset(3);
        ColumnBatch {
            columns: vec![crate::execution::json_batch_scan::typed_column(vec![
                Value::Int(1),
                Value::String("a".into()),
                Value::Int(2),
                Value::String("b".into()),
            ])],
            names: vec!["x".into()],
            selection: SelectionVector::Bitmap(active),
            len: 4,
        }
    };
    let plus_one = Named::Expression(
        Expression::Function(
            "plus".into(),
            vec![
                Named::Expression(field("x"), None),
                Named::Expression(Expression::Constant(Value::Int(1)), None),
            ],
            Position::UNKNOWN,
        ),
        Some("y".into()),
    );
    let mut operator = expression_operator(batch(), vec![plus_one.clone()], registry.clone());
    let output = operator.next_batch().unwrap().unwrap();
    let rows: Vec<_> = (0..4).filter(|&row| output.selection.is_active(row, 4)).collect();
    assert_eq!(rows, [0]);
    assert_eq!(BatchToRowAdapter::extract_value(&output.columns[0], 0), Value::Int(2));
    // The child has no more batches: the error must not need another pull.
    assert_eq!(
        operator.next_batch().err().unwrap().to_string(),
        "Invalid Arguments: 'a' + 1"
    );

    // An earlier SELECT-list column of the same row fails first.
    let cast = Named::Expression(
        Expression::Cast(Box::new(field("x")), CastType::Int, Position::UNKNOWN),
        Some("c".into()),
    );
    let mut operator = expression_operator(batch(), vec![cast, plus_one], registry);
    let output = operator.next_batch().unwrap().unwrap();
    assert!(output.selection.is_active(0, 4) && !output.selection.is_active(1, 4));
    assert_eq!(operator.next_batch().err().unwrap().to_string(), "Type Mismatch");
}

/// A kernel finds its failing row before the row loop runs. The loop must still evaluate,
/// in order, what the row evaluator reaches before that failure — and nothing after it.
#[test]
fn kernel_failures_keep_row_then_select_list_order_with_row_evaluated_expressions() {
    use crate::functions::{Arity, FunctionDef, NullHandling};
    use std::sync::Mutex;
    let calls = Arc::new(Mutex::new(Vec::new()));
    let recorded = calls.clone();
    let mut registry = crate::functions::register_all().unwrap();
    registry
        .register(FunctionDef {
            name: "record".into(),
            arity: Arity::Exact(2),
            null_handling: NullHandling::Custom,
            func: Box::new(move |args| {
                recorded.lock().unwrap().push((args[0].clone(), args[1].clone()));
                if args[1] == Value::String("fail".into()) {
                    Err(ExpressionError::TypeMismatch)
                } else {
                    Ok(args[1].clone())
                }
            }),
        })
        .unwrap();
    let registry = Arc::new(registry);
    let function = |name: &str, arguments: Vec<Expression>| {
        Expression::Function(
            name.into(),
            arguments
                .into_iter()
                .map(|argument| Named::Expression(argument, None))
                .collect(),
            Position::UNKNOWN,
        )
    };
    let record = |tag: i64| function("record", vec![Expression::Constant(Value::Int(tag)), field("x")]);
    // `lower(3)` is a kernel call of constants: it fails on the first active row.
    let lower_of_int = function("lower", vec![Expression::Constant(Value::Int(3))]);
    let upper = function("upper", vec![field("s")]);
    let batch = |x: [&str; 4]| {
        let mut active = Bitmap::all_set(4);
        active.unset(0);
        ColumnBatch {
            columns: vec![
                crate::execution::json_batch_scan::typed_column(
                    x.iter().map(|value| Value::String((*value).into())).collect(),
                ),
                crate::execution::json_batch_scan::typed_column(
                    ["a", "b", "c", "d"]
                        .iter()
                        .map(|value| Value::String((*value).into()))
                        .collect(),
                ),
            ],
            names: vec!["x".into(), "s".into()],
            selection: SelectionVector::Bitmap(active),
            len: 4,
        }
    };
    let named = |expression: Expression, alias: &str| Named::Expression(expression, Some(alias.into()));

    // Kernel failure on row 1 at position 2: positions 0 and 1 of row 1 are still reached.
    let mut operator = expression_operator(
        batch(["skip", "one", "two", "three"]),
        vec![
            named(record(0), "a"),
            named(upper.clone(), "u"),
            named(lower_of_int.clone(), "bad"),
            named(record(3), "b"),
        ],
        registry.clone(),
    );
    assert_eq!(
        operator.next_batch().err().unwrap().to_string(),
        "Invalid Arguments: lower(3)"
    );
    assert_eq!(
        std::mem::take(&mut *calls.lock().unwrap()),
        vec![(Value::Int(0), Value::String("one".into()))]
    );

    // A row-evaluated expression that fails earlier on the same row wins.
    let mut operator = expression_operator(
        batch(["skip", "fail", "two", "three"]),
        vec![named(record(0), "a"), named(lower_of_int.clone(), "bad")],
        registry.clone(),
    );
    assert_eq!(operator.next_batch().err().unwrap().to_string(), "Type Mismatch");
    assert_eq!(calls.lock().unwrap().drain(..).count(), 1);

    // Without a kernel failure, a row failure cuts the kernel's column as well.
    let mut operator = expression_operator(
        batch(["skip", "one", "fail", "three"]),
        vec![named(upper.clone(), "u"), named(record(1), "r"), named(upper, "u2")],
        registry,
    );
    let output = operator.next_batch().unwrap().unwrap();
    let rows: Vec<_> = (0..4).filter(|&row| output.selection.is_active(row, 4)).collect();
    assert_eq!(rows, [1]);
    assert!(matches!(&output.columns[0], TypedColumn::Utf8 { .. }));
    for column in [0, 2] {
        assert_eq!(
            BatchToRowAdapter::extract_value(&output.columns[column], 1),
            Value::String("B".into())
        );
        assert_eq!(
            BatchToRowAdapter::extract_value(&output.columns[column], 0),
            Value::Missing
        );
    }
    assert_eq!(
        BatchToRowAdapter::extract_value(&output.columns[1], 1),
        Value::String("one".into())
    );
    assert_eq!(operator.next_batch().err().unwrap().to_string(), "Type Mismatch");
    assert_eq!(calls.lock().unwrap().len(), 2);
}

fn float_chain(mut expression: Expression, constants: &[f64]) -> Expression {
    for &value in constants {
        expression = Expression::Function(
            "plus".into(),
            vec![
                Named::Expression(expression, None),
                Named::Expression(Expression::Constant(Value::Float(value.into())), None),
            ],
            Position::UNKNOWN,
        );
    }
    expression
}

fn float_batch() -> ColumnBatch {
    let data = vec![
        9_007_199_254_740_992.0,
        -9_007_199_254_740_992.0,
        f64::NAN,
        f64::INFINITY,
        -0.0,
        4.0,
        9.0,
        12.0,
    ];
    let len = data.len();
    let mut null = Bitmap::all_set(len);
    null.unset(5);
    let mut missing = Bitmap::all_set(len);
    missing.unset(6);
    let mut active = Bitmap::all_set(len);
    active.unset(7);
    ColumnBatch {
        columns: vec![TypedColumn::Float64 {
            data: PaddedVec::from_vec(data),
            null,
            missing,
        }],
        names: vec!["v".into()],
        selection: SelectionVector::Bitmap(active),
        len,
    }
}

#[test]
fn float_plus_projection_builds_typed_nullish_output_and_preserves_budget_fallback() {
    let make_batch = || ColumnBatch {
        columns: vec![TypedColumn::Float64 {
            data: PaddedVec::from_vec(vec![1.0, 2.0]),
            null: Bitmap::all_unset(2),
            missing: {
                let mut bits = Bitmap::all_set(2);
                bits.unset(1);
                bits
            },
        }],
        names: vec!["v".into()],
        selection: SelectionVector::All,
        len: 2,
    };
    let named = vec![Named::Expression(float_chain(field("v"), &[0.5]), Some("n".into()))];
    let registry = Arc::new(crate::functions::register_all().unwrap());
    let output = expression_operator(make_batch(), named.clone(), registry.clone())
        .next_batch()
        .unwrap()
        .unwrap();
    assert!(
        matches!(&output.columns[0], TypedColumn::Float64 { .. }),
        "direct Float64 output avoids Value staging even for nullish inputs"
    );
    assert_eq!(BatchToRowAdapter::extract_value(&output.columns[0], 0), Value::Null);
    assert_eq!(BatchToRowAdapter::extract_value(&output.columns[0], 1), Value::Missing);
    let tracker = MemoryTracker::new(Some(4096));
    let mut budgeted =
        expression_operator(make_batch(), named.clone(), registry.clone()).with_memory_tracker(tracker.clone());
    let output = budgeted.next_batch().unwrap().unwrap();
    assert!(
        matches!(&output.columns[0], TypedColumn::Float64 { .. }),
        "budgeted queries now also run typed column kernels"
    );
    assert_eq!(BatchToRowAdapter::extract_value(&output.columns[0], 0), Value::Null);
    assert_eq!(BatchToRowAdapter::extract_value(&output.columns[0], 1), Value::Missing);
    assert_eq!(tracker.used(), estimate_batch(&output));
    assert!(
        expression_operator(make_batch(), named, registry)
            .with_memory_tracker(MemoryTracker::new(Some(1)))
            .next_batch()
            .is_err()
    );
}

#[test]
fn float_plus_projection_matches_scalar_bits_masks_and_duplicate_aliases() {
    let registry = Arc::new(crate::functions::register_all().unwrap());
    let chain = float_chain(field("v"), &[0.5; 16]);
    let batch = float_batch();
    let schema = BatchSchema {
        names: batch.names.clone(),
        types: vec![ColumnType::Float64],
    };
    let mut scalar = BoundExpression::bind(&chain, &schema, &Variables::new(), &registry);
    let expected: Vec<_> = (0..batch.len)
        .map(|row| {
            if batch.selection.is_active(row, batch.len) {
                scalar.evaluate(&batch, row).unwrap()
            } else {
                Value::Missing
            }
        })
        .collect();
    let mut operator = expression_operator(
        batch,
        vec![
            Named::Expression(field("v"), Some("v".into())),
            Named::Expression(float_chain(field("v"), &[1.25, -0.0]), Some("other".into())),
            Named::Expression(chain, Some("v".into())),
        ],
        registry,
    );
    let output = operator.next_batch().unwrap().unwrap();
    assert_eq!(output.names, ["other", "v"]);
    assert_eq!(output.selection.count_active(output.len), 7);
    for (row, expected) in expected.into_iter().enumerate() {
        let actual = BatchToRowAdapter::extract_value(&output.columns[1], row);
        match (expected, actual) {
            (Value::Float(a), Value::Float(b)) if a.is_nan() => assert!(b.is_nan()),
            (Value::Float(a), Value::Float(b)) => assert_eq!(a.to_bits(), b.to_bits(), "row {row}"),
            (a, b) => assert_eq!(a, b, "row {row}"),
        }
    }
    assert_eq!(
        BatchToRowAdapter::extract_value(&output.columns[1], 0),
        Value::Float(9_007_199_254_740_992.0.into()),
        "each f64 step must round; cannot collapse into +8"
    );
}

#[test]
fn float_plus_projection_never_substitutes_custom_function_names() {
    use crate::functions::{Arity, FunctionDef, NullHandling};
    use std::sync::atomic::{AtomicUsize, Ordering};
    let calls = Arc::new(AtomicUsize::new(0));
    let recorded = calls.clone();
    let mut registry = FunctionRegistry::new();
    registry
        .register(FunctionDef {
            name: "PlUs".into(),
            arity: Arity::Exact(2),
            null_handling: NullHandling::Custom,
            func: Box::new(move |_| {
                recorded.fetch_add(1, Ordering::Relaxed);
                Ok(Value::Float(99.0.into()))
            }),
        })
        .unwrap();
    let mut operator = expression_operator(
        float_batch(),
        vec![Named::Expression(float_chain(field("v"), &[0.5; 16]), Some("n".into()))],
        Arc::new(registry),
    );
    let output = operator.next_batch().unwrap().unwrap();
    assert_eq!(
        calls.load(Ordering::Relaxed),
        7 * 16,
        "all custom occurrences, including nullish arguments, execute"
    );
    for row in 0..7 {
        assert_eq!(
            BatchToRowAdapter::extract_value(&output.columns[0], row),
            Value::Float(99.0.into())
        );
    }
    assert_eq!(BatchToRowAdapter::extract_value(&output.columns[0], 7), Value::Missing);
}

#[test]
fn float_plus_projection_preserves_overwritten_errors_and_volatile_order() {
    use crate::functions::{Arity, FunctionDef, NullHandling};
    use std::sync::Mutex;
    let calls = Arc::new(Mutex::new(Vec::new()));
    let recorded = calls.clone();
    let mut registry = crate::functions::register_all().unwrap();
    registry
        .register(FunctionDef {
            name: "record".into(),
            arity: Arity::Exact(1),
            null_handling: NullHandling::Custom,
            func: Box::new(move |args| {
                recorded.lock().unwrap().push(args[0].clone());
                Ok(args[0].clone())
            }),
        })
        .unwrap();
    let record = Expression::Function(
        "record".into(),
        vec![Named::Expression(field("v"), None)],
        Position::UNKNOWN,
    );
    let mut operator = expression_operator(
        float_batch(),
        vec![
            Named::Expression(record.clone(), Some("alias".into())),
            Named::Expression(float_chain(field("v"), &[0.5]), Some("alias".into())),
            Named::Expression(record, Some("other".into())),
        ],
        Arc::new(registry),
    );
    operator.next_batch().unwrap().unwrap();
    let observed = calls.lock().unwrap();
    assert_eq!(observed.len(), 14);
    for pair in observed.chunks_exact(2) {
        assert_eq!(pair[0], pair[1]);
    }
    let mut operator = expression_operator(
        float_batch(),
        vec![
            Named::Expression(
                Expression::Cast(
                    Box::new(Expression::Constant(Value::String("bad".into()))),
                    CastType::Int,
                    Position::UNKNOWN,
                ),
                Some("n".into()),
            ),
            Named::Expression(float_chain(field("v"), &[0.5]), Some("n".into())),
        ],
        Arc::new(crate::functions::register_all().unwrap()),
    );
    assert!(operator.next_batch().is_err());
}

#[test]
fn mixed_projection_moves_passthrough_after_computed_readers() {
    let payload = "large payload ".repeat(1024);
    let column = crate::execution::json_batch_scan::typed_column(vec![
        Value::String(payload.clone().into()),
        Value::Null,
        Value::Missing,
    ]);
    let pointer = match &column {
        TypedColumn::Utf8 { data, .. } => data.as_ptr(),
        _ => panic!("utf8"),
    };
    let mut selected = Bitmap::all_unset(3);
    selected.set(0);
    selected.set(2);
    let batch = ColumnBatch {
        columns: vec![column],
        names: vec!["payload".into()],
        selection: SelectionVector::Bitmap(selected),
        len: 3,
    };
    let mut operator = expression_operator(
        batch,
        vec![
            Named::Expression(field("payload"), Some("original".into())),
            Named::Expression(
                Expression::Cast(Box::new(field("payload")), CastType::Varchar, Position::UNKNOWN),
                Some("computed".into()),
            ),
            Named::Expression(field("payload"), Some("again".into())),
        ],
        Arc::new(crate::functions::register_all().unwrap()),
    );
    let output = operator.next_batch().unwrap().unwrap();
    assert_eq!(output.selection.count_active(output.len), 2);
    for column in &output.columns {
        assert_eq!(
            BatchToRowAdapter::extract_value(column, 0),
            Value::String(payload.clone().into())
        );
        assert_eq!(BatchToRowAdapter::extract_value(column, 2), Value::Missing);
    }
    assert!(
        output
            .columns
            .iter()
            .any(|column| matches!(column, TypedColumn::Utf8 { data, .. } if data.as_ptr() == pointer)),
        "one passthrough must retain the original string arena"
    );
}

#[test]
fn mixed_projection_preserves_overwritten_effects_and_row_order() {
    use crate::functions::{Arity, FunctionDef, NullHandling};
    use std::sync::Mutex;
    let calls = Arc::new(Mutex::new(Vec::new()));
    let recorded = calls.clone();
    let mut registry = FunctionRegistry::new();
    registry
        .register(FunctionDef {
            name: "record".into(),
            arity: Arity::Exact(1),
            null_handling: NullHandling::Custom,
            func: Box::new(move |values| {
                recorded.lock().unwrap().push(values[0].clone());
                Ok(values[0].clone())
            }),
        })
        .unwrap();
    let expression = Expression::Function(
        "record".into(),
        vec![Named::Expression(field("x"), None)],
        Position::UNKNOWN,
    );
    let batch = ColumnBatch {
        columns: vec![crate::execution::json_batch_scan::typed_column(vec![
            Value::Int(1),
            Value::Int(2),
        ])],
        names: vec!["x".into()],
        selection: SelectionVector::All,
        len: 2,
    };
    let mut operator = expression_operator(
        batch,
        vec![
            Named::Expression(expression.clone(), Some("alias".into())),
            Named::Expression(field("x"), Some("alias".into())),
            Named::Expression(expression, Some("other".into())),
        ],
        Arc::new(registry),
    );
    let output = operator.next_batch().unwrap().unwrap();
    assert_eq!(output.names, ["alias", "other"]);
    assert_eq!(
        *calls.lock().unwrap(),
        vec![Value::Int(1), Value::Int(1), Value::Int(2), Value::Int(2)]
    );
    assert_eq!(BatchToRowAdapter::extract_value(&output.columns[0], 1), Value::Int(2));
}

#[test]
fn mixed_projection_does_not_skip_overwritten_errors() {
    let batch = ColumnBatch {
        columns: vec![crate::execution::json_batch_scan::typed_column(vec![Value::String(
            "bad".into(),
        )])],
        names: vec!["x".into()],
        selection: SelectionVector::All,
        len: 1,
    };
    let mut operator = expression_operator(
        batch,
        vec![
            Named::Expression(
                Expression::Cast(Box::new(field("x")), CastType::Int, Position::UNKNOWN),
                Some("alias".into()),
            ),
            Named::Expression(field("x"), Some("alias".into())),
        ],
        Arc::new(crate::functions::register_all().unwrap()),
    );
    assert!(operator.next_batch().is_err());
}

#[test]
fn mixed_projection_budget_drops_inactive_payload() {
    let batch = ColumnBatch {
        columns: vec![crate::execution::json_batch_scan::typed_column(vec![
            Value::String("ok".into()),
            Value::String("unused".repeat(128 * 1024).into()),
        ])],
        names: vec!["payload".into()],
        selection: SelectionVector::Bitmap({
            let mut selected = Bitmap::all_unset(2);
            selected.set(0);
            selected
        }),
        len: 2,
    };
    let mut operator = expression_operator(
        batch,
        vec![
            Named::Expression(field("payload"), Some("payload".into())),
            Named::Expression(Expression::Constant(Value::Int(1)), Some("computed".into())),
        ],
        Arc::new(crate::functions::register_all().unwrap()),
    )
    .with_memory_tracker(MemoryTracker::new(Some(4096)));
    let output = operator.next_batch().unwrap().unwrap();
    assert_eq!(
        BatchToRowAdapter::extract_value(&output.columns[0], 0),
        Value::String("ok".into())
    );
    assert_eq!(BatchToRowAdapter::extract_value(&output.columns[0], 1), Value::Missing);
}

/// A projected batch is in flight, not retained. Where the operators above can spill what they
/// keep, one that does not fit beside their state passes uncharged; below that budget it fails.
#[test]
fn a_projected_batch_without_room_fails_only_where_nothing_can_spill() {
    use crate::execution::memory::MemoryReservation;
    use crate::execution::spill::MIN_HASH_SPILL_BUDGET;
    for (limit, passes) in [(MIN_HASH_SPILL_BUDGET, true), (MIN_HASH_SPILL_BUDGET - 1, false)] {
        let tracker = MemoryTracker::new(Some(limit));
        let mut retained = MemoryReservation::new(tracker.clone());
        retained.add(limit - 64).unwrap();
        let mut operator = expression_operator(
            float_batch(),
            vec![Named::Expression(float_chain(field("v"), &[0.5]), Some("n".into()))],
            Arc::new(crate::functions::register_all().unwrap()),
        )
        .with_memory_tracker(tracker.clone());
        let output = operator.next_batch();
        assert_eq!(output.is_ok(), passes, "budget {limit}");
        assert_eq!(tracker.used(), limit - 64, "only the retained state is charged");
    }
}

#[test]
fn test_project_selects_columns() {
    let col_a = TypedColumn::Int64 {
        data: PaddedVec::from_vec(vec![1, 2, 3]),
        null: Bitmap::all_set(3),
        missing: Bitmap::all_set(3),
    };
    let col_b = TypedColumn::Int64 {
        data: PaddedVec::from_vec(vec![10, 20, 30]),
        null: Bitmap::all_set(3),
        missing: Bitmap::all_set(3),
    };
    let batch = ColumnBatch {
        columns: vec![col_a, col_b],
        names: vec!["a".to_string(), "b".to_string()],
        selection: SelectionVector::All,
        len: 3,
    };

    struct OneBatch {
        batch: Option<ColumnBatch>,
        schema: BatchSchema,
    }
    impl BatchStream for OneBatch {
        fn next_batch(&mut self) -> crate::execution::types::StreamResult<Option<ColumnBatch>> {
            Ok(self.batch.take())
        }
        fn schema(&self) -> &BatchSchema {
            &self.schema
        }
        fn close(&self) {}
    }

    let schema = BatchSchema {
        names: vec!["a".to_string(), "b".to_string()],
        types: vec![ColumnType::Int64, ColumnType::Int64],
    };
    let mut proj = BatchProjectOperator::new(
        Box::new(OneBatch {
            batch: Some(batch),
            schema,
        }),
        vec!["b".to_string()],
    );
    let result = proj.next_batch().unwrap().unwrap();
    assert_eq!(result.columns.len(), 1);
    assert_eq!(result.names, vec!["b".to_string()]);
    match &result.columns[0] {
        TypedColumn::Int64 { data, .. } => {
            assert_eq!(data[0], 10);
            assert_eq!(data[1], 20);
            assert_eq!(data[2], 30);
        }
        _ => panic!("expected Int64"),
    }
}

#[test]
fn test_project_preserves_selection() {
    let col = TypedColumn::Int64 {
        data: PaddedVec::from_vec(vec![1, 2, 3]),
        null: Bitmap::all_set(3),
        missing: Bitmap::all_set(3),
    };
    let mut sel = Bitmap::all_unset(3);
    sel.set(0);
    sel.set(2);
    let batch = ColumnBatch {
        columns: vec![col],
        names: vec!["x".to_string()],
        selection: SelectionVector::Bitmap(sel),
        len: 3,
    };

    struct OneBatch {
        batch: Option<ColumnBatch>,
        schema: BatchSchema,
    }
    impl BatchStream for OneBatch {
        fn next_batch(&mut self) -> crate::execution::types::StreamResult<Option<ColumnBatch>> {
            Ok(self.batch.take())
        }
        fn schema(&self) -> &BatchSchema {
            &self.schema
        }
        fn close(&self) {}
    }

    let schema = BatchSchema {
        names: vec!["x".to_string()],
        types: vec![ColumnType::Int64],
    };
    let mut proj = BatchProjectOperator::new(
        Box::new(OneBatch {
            batch: Some(batch),
            schema,
        }),
        vec!["x".to_string()],
    );
    let result = proj.next_batch().unwrap().unwrap();
    assert_eq!(result.selection.count_active(result.len), 2);
}

#[test]
fn repeated_source_projection_preserves_typed_columns() {
    let mut null = Bitmap::all_set(3);
    null.unset(1);
    let mut missing = Bitmap::all_set(3);
    missing.unset(2);
    let batch = ColumnBatch {
        columns: vec![TypedColumn::Float64 {
            data: PaddedVec::from_vec(vec![1.5, 0.0, 0.0]),
            null,
            missing,
        }],
        names: vec!["lat".into()],
        selection: SelectionVector::All,
        len: 3,
    };
    let schema = BatchSchema {
        names: vec!["lat".into()],
        types: vec![ColumnType::Float64],
    };
    let mut proj = BatchProjectOperator::with_projection(
        Box::new(ExpressionBatch {
            batch: Some(batch),
            schema,
        }),
        vec![("lat".into(), "lat_a".into()), ("lat".into(), "lat_b".into())],
    );
    let out = proj.next_batch().unwrap().unwrap();
    assert_eq!(out.names, vec!["lat_a", "lat_b"]);
    assert!(matches!(&out.columns[0], TypedColumn::Float64 { .. }));
    assert!(matches!(&out.columns[1], TypedColumn::Float64 { .. }));
    for col in &out.columns {
        assert_eq!(BatchToRowAdapter::extract_value(col, 0), Value::Float(1.5.into()));
        assert_eq!(BatchToRowAdapter::extract_value(col, 1), Value::Null);
        assert_eq!(BatchToRowAdapter::extract_value(col, 2), Value::Missing);
    }
}

#[test]
fn cached_plan_refreshes_on_schema_change_and_identity_fast_path() {
    let make_col = |vals: Vec<i64>| TypedColumn::Int64 {
        null: Bitmap::all_set(vals.len()),
        missing: Bitmap::all_set(vals.len()),
        data: PaddedVec::from_vec(vals),
    };
    let b1 = ColumnBatch {
        columns: vec![make_col(vec![1]), make_col(vec![2])],
        names: vec!["a".into(), "b".into()],
        selection: SelectionVector::All,
        len: 1,
    };
    let b2 = ColumnBatch {
        columns: vec![make_col(vec![20]), make_col(vec![10])],
        names: vec!["b".into(), "a".into()],
        selection: SelectionVector::All,
        len: 1,
    };
    let schema = BatchSchema {
        names: vec!["a".into(), "b".into()],
        types: vec![ColumnType::Int64, ColumnType::Int64],
    };
    let mut proj = BatchProjectOperator::new(
        Box::new(PrecomputedBatchStream::new(vec![b1, b2], schema)),
        vec!["a".into(), "b".into()],
    );
    let out1 = proj.next_batch().unwrap().unwrap();
    assert!(proj.cached_identity);
    assert_eq!(out1.names, vec!["a", "b"]);
    assert_eq!(BatchToRowAdapter::extract_value(&out1.columns[0], 0), Value::Int(1));
    assert_eq!(BatchToRowAdapter::extract_value(&out1.columns[1], 0), Value::Int(2));

    let out2 = proj.next_batch().unwrap().unwrap();
    assert!(!proj.cached_identity);
    assert_eq!(out2.names, vec!["a", "b"]);
    assert_eq!(BatchToRowAdapter::extract_value(&out2.columns[0], 0), Value::Int(10));
    assert_eq!(BatchToRowAdapter::extract_value(&out2.columns[1], 0), Value::Int(20));
}
