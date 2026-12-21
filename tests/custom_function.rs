use logq::common::types::Value;
use logq::functions::{Arity, FunctionDef, NullHandling, register_all};

#[test]
fn test_custom_function_registration() {
    let mut registry = register_all().unwrap();
    registry
        .register(FunctionDef {
            name: "double".to_string(),
            arity: Arity::Exact(1),
            null_handling: NullHandling::Propagate,
            func: Box::new(|args| match &args[0] {
                Value::Int(i) => Ok(Value::Int(i * 2)),
                _ => panic!("unexpected type"),
            }),
        })
        .unwrap();

    assert_eq!(registry.call("double", &[Value::Int(21)]), Ok(Value::Int(42)));
    assert_eq!(registry.call("double", &[Value::Null]), Ok(Value::Null));
}

/// What a condition of a nested loop join on one table says about a row is the same beside every
/// row of the other table, so it is found out once. A volatile function is still called for each
/// pair, and nothing is evaluated that `AND` would skip.
#[cfg(feature = "bench-internals")]
#[test]
fn a_join_tests_a_condition_on_one_table_once_for_each_row() {
    use logq::common::types::{DataSource, DataSourceRegistry};
    use logq::functions::Volatility;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

    const ROWS: usize = 20;
    let calls = Arc::new(AtomicUsize::new(0));
    let mut registry = register_all().unwrap();
    for (name, volatility) in [("seen", Volatility::Immutable), ("anew", Volatility::Volatile)] {
        let calls = calls.clone();
        let count_calls = FunctionDef {
            name: name.to_string(),
            arity: Arity::Exact(1),
            null_handling: NullHandling::Propagate,
            func: Box::new(move |args| {
                calls.fetch_add(1, Relaxed);
                Ok(args[0].clone())
            }),
        };
        registry.register_with_volatility(count_calls, volatility).unwrap();
    }
    let registry = Arc::new(registry);
    let dir = tempfile::tempdir().unwrap();
    let mut tables = DataSourceRegistry::new();
    for (name, rows) in [("a", ROWS), ("b", ROWS), ("none", 0)] {
        let path = dir.path().join(format!("{name}.jsonl"));
        std::fs::write(&path, (0..rows).map(|k| format!("{{\"k\":{k}}}\n")).collect::<String>()).unwrap();
        tables.insert(name.into(), DataSource::File(path, "jsonl".into(), name.into()));
    }
    for (from, rows, expected_calls) in [
        // 2 rows of `a` and 3 of `b` pass.
        ("a, b where seen(a.k) > 17 and seen(b.k) < 3", 6, 2 * ROWS),
        ("a, b where seen(b.k) < 3 and seen(a.k) > 17", 6, 2 * ROWS),
        ("a, b where seen(a.k) + 1 > 18 and not seen(b.k) >= 3", 6, 2 * ROWS),
        ("a join b on seen(a.k) > 17 and seen(b.k) < 3", 6, 2 * ROWS),
        ("a left join b on seen(a.k) > 17 and seen(b.k) < 3", 6 + 18, 2 * ROWS),
        ("a right join b on seen(a.k) > 17 and seen(b.k) < 3", 6 + 17, 2 * ROWS),
        (
            "a full join b on seen(a.k) > 17 and seen(b.k) < 3",
            6 + 18 + 17,
            2 * ROWS,
        ),
        // The second condition reads both tables. It is evaluated beside the 2 rows that pass.
        ("a, b where seen(a.k) > 17 and seen(b.k) > a.k", 1, ROWS + 2 * ROWS),
        // No row of `a` passes, so no condition on `b` is evaluated.
        ("a, b where seen(a.k) > 99 and seen(b.k) < 3", 0, ROWS),
        // A bare name can be a field of either row.
        ("a, b where seen(k) > 17", 2 * ROWS, ROWS * ROWS),
        ("a, b where anew(a.k) > 17 and seen(b.k) < 3", 6, ROWS * ROWS + ROWS),
        // There is no pair to test.
        ("a, none where seen(a.k) > 17", 0, 0),
        ("a left join none on seen(a.k) > 17", ROWS, 0),
    ] {
        calls.store(0, Relaxed);
        let sql = format!("select 1 as one from {from}");
        let found = logq::app::run_to_records_with_registry(&sql, tables.clone(), registry.clone(), 1).unwrap();
        assert_eq!((found.len(), calls.load(Relaxed)), (rows, expected_calls), "{sql}");
    }
}
