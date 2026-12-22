use super::*;
use crate::common;
use crate::common::position::Position;
use crate::common::types::{DataSource, Value, Variables};
use crate::execution::batch::{BatchStream, BatchToRowAdapter};
use crate::execution::batch_limit::BatchLimitOperator;
use crate::execution::field_analysis::JsonProjection;
use crate::execution::stream::RecordStream;
use crate::functions::FunctionRegistry;
use crate::syntax::ast::{CastType, PathExpr, PathSegment};
use ordered_float::OrderedFloat;
use proptest::prelude::*;
use std::sync::Arc;

#[test]
fn single_gzip_full_aggregation_uses_worker_filter_projection_and_generic_states() {
    use std::io::Write;
    const REPEATS: i64 = 4096;
    let file = tempfile::NamedTempFile::with_suffix(".jsonl.gz").unwrap();
    let data = b"{\"g\":\"a\",\"x\":1,\"keep\":true}\n{\"g\":\"b\",\"x\":10,\"keep\":true}\n{\"g\":\"a\",\"x\":2,\"keep\":false}\n{\"g\":\"a\",\"x\":null,\"keep\":true}\n{\"g\":\"a\",\"keep\":true}\n{\"g\":\"b\",\"x\":3,\"keep\":true}\n{\"g\":\"a\",\"x\":\"invalid arithmetic\",\"keep\":false}\n";
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    let data = data.repeat(REPEATS as usize);
    assert!(data.len() > 512 * 1024, "exercise several producer chunks");
    encoder.write_all(&data).unwrap();
    std::fs::write(file.path(), encoder.finish().unwrap()).unwrap();
    let path = |name: &str| PathExpr::new(vec![PathSegment::AttrName(name.into())]);
    let named = |name: &str| Named::Expression(Expression::Variable(path(name)), None);
    let input = Node::Map(
        vec![
            Named::Expression(Expression::Variable(path("g")), Some("g".into())),
            Named::Expression(
                Expression::Function(
                    "plus".into(),
                    vec![named("x"), Named::Expression(Expression::Constant(Value::Int(1)), None)],
                    Position::UNKNOWN,
                ),
                Some("v".into()),
            ),
        ],
        Box::new(Node::Filter(
            Box::new(Node::DataSource(
                DataSource::File(file.path().to_owned(), "jsonl".into(), "it".into()),
                vec![],
            )),
            Box::new(Formula::ExpressionPredicate(Box::new(Expression::Variable(path(
                "keep",
            ))))),
        )),
    );
    let keys = vec![path("g")];
    let aggregates = vec![
        NamedAggregate::new(Aggregate::Sum(SumAggregate::new(), named("v")), Some("sum".into())),
        NamedAggregate::new(Aggregate::Avg(AvgAggregate::new(), named("v")), Some("avg".into())),
        NamedAggregate::new(
            Aggregate::Count(CountAggregate::new(), named("v")),
            Some("count_value".into()),
        ),
        NamedAggregate::new(
            Aggregate::Count(CountAggregate::new(), Named::Star),
            Some("count_all".into()),
        ),
    ];
    let registry = test_registry();
    let fields = JsonProjection::from_roots(vec!["g".into(), "x".into(), "keep".into()]);
    let memory = crate::execution::memory::MemoryTracker::default();
    let error_tracker = crate::execution::datasource::ErrorTracker::default();
    let empty_vars = Variables::new();
    let plan_ctx = |options| BatchPlanCtx {
        variables: &empty_vars,
        registry: &registry,
        required_fields: None,
        options,
    };
    assert!(
        Node::try_build_parallel_aggregation(
            &keys,
            &aggregates,
            &input,
            plan_ctx(BatchOptions {
                threads: 4,
                json_fields: Some(&fields),
                scoped_projections: None,
                memory: &memory,
                join_build: Default::default(),
                error_tracker: &error_tracker,
            }),
        )
        .is_some(),
        "single gzip full aggregation should use the complete worker pipeline"
    );
    let budget = crate::execution::memory::MemoryTracker::new(Some(1024 * 1024));
    for (threads, memory) in [(1, &memory), (4, &budget)] {
        assert!(
            Node::try_build_parallel_aggregation(
                &keys,
                &aggregates,
                &input,
                plan_ctx(BatchOptions {
                    threads,
                    json_fields: Some(&fields),
                    scoped_projections: None,
                    memory,
                    join_build: Default::default(),
                    error_tracker: &error_tracker,
                }),
            )
            .is_none(),
            "one-thread and budgeted gzip queries keep their existing path"
        );
    }
    let query = Node::GroupBy(keys, aggregates, Box::new(input));
    for (threads, limit) in [(1, None), (4, None), (4, Some(1024 * 1024))] {
        let mut stream = query
            .get_with_memory_limit(Variables::new(), registry.clone(), threads, limit)
            .unwrap();
        for (group, sum, avg, count_value, count_all) in [("a", 2i64, 2.0, 1i64, 3i64), ("b", 15, 7.5, 2, 2)] {
            let row = stream.next().unwrap().unwrap().into_variables();
            assert_eq!(row.get("g"), Some(&Value::String(group.into())));
            assert_eq!(row.get("sum"), Some(&Value::Int(sum * REPEATS)));
            assert_eq!(row.get("avg"), Some(&Value::Float(OrderedFloat(avg))));
            assert_eq!(row.get("count_value"), Some(&Value::Int(count_value * REPEATS)));
            assert_eq!(row.get("count_all"), Some(&Value::Int(count_all * REPEATS)));
        }
        assert!(stream.next().unwrap().is_none());
    }
}

#[cfg(unix)]
#[test]
fn multifile_parallel_aggregation_leaves_named_pipes_lazy() {
    let directory = tempfile::tempdir().unwrap();
    let invalid = directory.path().join("0.jsonl");
    let pipe = directory.path().join("1.jsonl");
    std::fs::write(&invalid, "{\"x\":[1,]}\n").unwrap();
    assert!(
        std::process::Command::new("mkfifo")
            .arg(&pipe)
            .status()
            .unwrap()
            .success()
    );
    let input = Node::Map(
        vec![],
        Box::new(Node::DataSource(
            DataSource::Files(vec![invalid, pipe], "jsonl".into(), "it".into()),
            vec![],
        )),
    );
    let aggregates = vec![NamedAggregate::new(
        Aggregate::Count(CountAggregate::new(), Named::Star),
        Some("n".into()),
    )];
    let registry = test_registry();
    let empty_vars = Variables::new();
    let empty_json = JsonProjection::default();
    let default_mem = crate::execution::memory::MemoryTracker::default();
    let error_tracker = crate::execution::datasource::ErrorTracker::default();
    assert!(
        Node::try_build_parallel_aggregation(
            &[],
            &aggregates,
            &input,
            BatchPlanCtx {
                variables: &empty_vars,
                registry: &registry,
                required_fields: None,
                options: BatchOptions {
                    threads: 4,
                    json_fields: Some(&empty_json),
                    scoped_projections: None,
                    memory: &default_mem,
                    join_build: Default::default(),
                    error_tracker: &error_tracker,
                },
            },
        )
        .is_none(),
        "non-regular inputs must keep the existing lazy serial path"
    );
    let query = Node::GroupBy(vec![], aggregates, Box::new(input));
    let mut stream = query.get(Variables::new(), registry, 4).unwrap();
    assert!(matches!(stream.next(), Err(StreamError::Reader(_))));
}

#[test]
fn multifile_json_aggregation_runs_filter_and_projection_in_shared_workers() {
    use crate::functions::{Arity, FunctionDef, NullHandling};
    use std::collections::BTreeSet;
    use std::io::Write;
    use std::sync::Mutex;

    let directory = tempfile::tempdir().unwrap();
    let mut paths = Vec::new();
    for file in 0..8 {
        let data = format!(
            "{{\"g\":0,\"x\":{},\"keep\":true}}\n{{\"g\":1,\"x\":{},\"keep\":false}}\n{{\"g\":1,\"x\":{},\"keep\":true}}\n",
            file * 10 + 1,
            file * 10 + 2,
            file * 10 + 3,
        );
        let path = directory
            .path()
            .join(format!("{file}.jsonl{}", if file % 2 == 0 { ".gz" } else { "" }));
        if file % 2 == 0 {
            let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
            encoder.write_all(data.as_bytes()).unwrap();
            std::fs::write(&path, encoder.finish().unwrap()).unwrap();
        } else {
            std::fs::write(&path, data).unwrap();
        }
        paths.push(path);
    }
    let calls = Arc::new(Mutex::new((BTreeSet::new(), Vec::new())));
    let recorded = calls.clone();
    let mut registry = FunctionRegistry::new();
    registry
        .register(FunctionDef {
            name: "record_worker".into(),
            arity: Arity::Exact(1),
            null_handling: NullHandling::Custom,
            func: Box::new(move |args| {
                let mut calls = recorded.lock().unwrap();
                calls
                    .0
                    .insert(std::thread::current().name().unwrap_or("unnamed").to_string());
                calls.1.push(args[0].clone());
                Ok(args[0].clone())
            }),
        })
        .unwrap();
    let path = |name: &str| PathExpr::new(vec![PathSegment::AttrName(name.into())]);
    let input = Node::Map(
        vec![
            Named::Expression(Expression::Variable(path("g")), Some("g".into())),
            Named::Expression(
                Expression::Function(
                    "record_worker".into(),
                    vec![Named::Expression(Expression::Variable(path("x")), None)],
                    Position::UNKNOWN,
                ),
                Some("v".into()),
            ),
        ],
        Box::new(Node::Filter(
            Box::new(Node::DataSource(
                DataSource::Files(paths, "jsonl".into(), "it".into()),
                vec![],
            )),
            Box::new(Formula::ExpressionPredicate(Box::new(Expression::Variable(path(
                "keep",
            ))))),
        )),
    );
    let value = || Named::Expression(Expression::Variable(path("v")), None);
    let query = Node::GroupBy(
        vec![path("g")],
        vec![
            NamedAggregate::new(Aggregate::Sum(SumAggregate::new(), value()), Some("sum".into())),
            NamedAggregate::new(Aggregate::Avg(AvgAggregate::new(), value()), Some("avg".into())),
            NamedAggregate::new(Aggregate::Count(CountAggregate::new(), Named::Star), Some("n".into())),
        ],
        Box::new(input),
    );
    let mut stream = query.get(Variables::new(), Arc::new(registry), 4).unwrap();
    for (group, sum, avg) in [(0, 288, 36.0), (1, 304, 38.0)] {
        let row = stream.next().unwrap().unwrap().into_variables();
        assert_eq!(row.get("g"), Some(&Value::Int(group)));
        assert_eq!(row.get("sum"), Some(&Value::Int(sum)));
        assert_eq!(row.get("avg"), Some(&Value::Float(OrderedFloat(avg))));
        assert_eq!(row.get("n"), Some(&Value::Int(8)));
    }
    assert!(stream.next().unwrap().is_none());
    let calls = calls.lock().unwrap();
    assert_eq!(calls.1.len(), 16, "filtered rows must never reach the projection");
    assert_eq!(calls.0, (0..4).map(|worker| format!("logq-scan-{worker}")).collect());
}

/// Shards for the DISTINCT routing tests, in path (= input) order. Keys first appear in
/// later shards and repeat across shards; the values mix NULL, MISSING, numeric types,
/// strings and nested values. `keep` filters rows, and `bad` makes the last shard
/// unreadable.
fn distinct_shards(directory: &std::path::Path, bad: bool) -> Vec<std::path::PathBuf> {
    use std::io::Write;
    let shards = [
        r#"{"g":"a","x":1,"keep":true} {"g":"a","x":1,"keep":true} {"g":"b","x":1.0,"keep":true} {"g":"z","x":9,"keep":false}"#,
        r#"{"g":"a","x":1,"keep":true} {"g":"a","x":"1","keep":true} {"g":null,"x":1,"keep":true} {"x":1,"keep":true}"#,
        "",
        r#"{"g":"c","x":[1],"keep":true} {"g":"c","x":{"k":1},"keep":true} {"g":"b","x":1.0,"keep":true} {"g":"b","x":1,"keep":true}"#,
        r#"{"g":"z","x":9,"keep":false} {"g":"z","x":9,"keep":true}"#,
        r#"{"g":"a","x":-0.0,"keep":true} {"g":"a","x":0.0,"keep":true} {"g":"a","x":0,"keep":true}"#,
        r#"{"g":null,"x":null,"keep":true} {"g":null,"keep":true} {"keep":true} {"keep":true}"#,
        r#"{"g":"a","x":1,"keep":true} {"x":1,"keep":true} {"g":"z","x":9,"keep":true}"#,
    ];
    let mut paths = Vec::new();
    for (index, shard) in shards.iter().enumerate() {
        let mut data: String = shard
            .split(' ')
            .filter(|row| !row.is_empty())
            .map(|row| format!("{row}\n"))
            .collect();
        if bad && index == shards.len() - 1 {
            data.push_str("{\"g\": }\n");
        }
        let path = directory.join(format!("{index}.jsonl{}", if index % 2 == 0 { ".gz" } else { "" }));
        if index % 2 == 0 {
            let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
            encoder.write_all(data.as_bytes()).unwrap();
            std::fs::write(&path, encoder.finish().unwrap()).unwrap();
        } else {
            std::fs::write(&path, data).unwrap();
        }
        paths.push(path);
    }
    paths
}

/// The first occurrences of (g, x) among the rows of `distinct_shards` that pass `keep`.
/// Under unified numeric equality and PartiQL §11.1.1, `("b", 1)` matches earlier `("b", 1.0)`,
/// `("a", 0)` / `("a", 0.0)` match earlier `("a", -0.0)`, and `NULL` / `MISSING` unify while
/// preserving first-occurrence representatives.
fn distinct_shard_answer() -> Vec<(Value, Value)> {
    let object = |name: &str, value: Value| {
        let mut map = linked_hash_map::LinkedHashMap::new();
        map.insert(name.to_string(), value);
        Value::Object(Box::new(map))
    };
    let string = |text: &str| Value::String(text.into());
    let float = |value: f64| Value::Float(OrderedFloat(value));
    vec![
        (string("a"), Value::Int(1)),
        (string("b"), float(1.0)),
        (string("a"), string("1")),
        (Value::Null, Value::Int(1)),
        (string("c"), Value::Array(vec![Value::Int(1)])),
        (string("c"), object("k", Value::Int(1))),
        (string("z"), Value::Int(9)),
        (string("a"), float(-0.0)),
        (Value::Null, Value::Null),
    ]
}

/// `SELECT DISTINCT g, x, record_worker(keep) AS w FROM shards WHERE keep`: the recorded
/// projection is constant on the rows that pass, and it records the threads that evaluate it.
fn recorded_distinct_input(
    paths: Vec<std::path::PathBuf>,
) -> (Node, Arc<FunctionRegistry>, Arc<std::sync::Mutex<Vec<String>>>) {
    use crate::functions::{Arity, FunctionDef, NullHandling};
    let threads = Arc::new(std::sync::Mutex::new(Vec::new()));
    let recorded = threads.clone();
    let mut registry = crate::functions::register_all().unwrap();
    registry
        .register(FunctionDef {
            name: "record_worker".into(),
            arity: Arity::Exact(1),
            null_handling: NullHandling::Custom,
            func: Box::new(move |args| {
                let name = std::thread::current().name().unwrap_or("unnamed").to_string();
                recorded.lock().unwrap().push(name);
                Ok(args[0].clone())
            }),
        })
        .unwrap();
    let path = |name: &str| PathExpr::new(vec![PathSegment::AttrName(name.into())]);
    let input = Node::Map(
        // The planner names a projected path after its last segment.
        vec![
            Named::Expression(Expression::Variable(path("g")), Some("g".into())),
            Named::Expression(Expression::Variable(path("x")), Some("x".into())),
            Named::Expression(
                Expression::Function(
                    "record_worker".into(),
                    vec![Named::Expression(Expression::Variable(path("keep")), None)],
                    Position::UNKNOWN,
                ),
                Some("w".into()),
            ),
        ],
        Box::new(Node::Filter(
            Box::new(Node::DataSource(
                DataSource::Files(paths, "jsonl".into(), "it".into()),
                vec![],
            )),
            Box::new(Formula::ExpressionPredicate(Box::new(Expression::Variable(path(
                "keep",
            ))))),
        )),
    );
    (input, Arc::new(registry), threads)
}

fn distinct_rows(stream: &mut dyn RecordStream) -> Vec<(Value, Value)> {
    let mut rows = Vec::new();
    while let Some(record) = stream.next().unwrap() {
        let row = record.into_variables();
        assert_eq!(row.get("w"), Some(&Value::Boolean(true)));
        let get = |name: &str| row.get(name).cloned().unwrap_or(Value::Missing);
        rows.push((get("g"), get("x")));
    }
    rows
}

#[test]
fn parallel_distinct_groups_in_shared_workers_and_keeps_first_occurrences() {
    let directory = tempfile::tempdir().unwrap();
    let (input, registry, threads) = recorded_distinct_input(distinct_shards(directory.path(), false));
    let query = Node::Distinct(Box::new(input));
    for workers in [1, 2, 4, 8] {
        threads.lock().unwrap().clear();
        let mut stream = query.get(Variables::new(), registry.clone(), workers).unwrap();
        assert_eq!(
            distinct_rows(stream.as_mut()),
            distinct_shard_answer(),
            "{workers} threads"
        );
        let threads = threads.lock().unwrap();
        assert_eq!(threads.len(), 22, "every row that passes WHERE is projected once");
        assert_eq!(
            threads.iter().all(|name| name.starts_with("logq-scan-")),
            workers > 1,
            "{workers} threads: DISTINCT projects and groups in the scan workers: {threads:?}"
        );
    }
    // The consumer receives the merged groups as one batch, not filtered input batches.
    let ExecutionStream::Batches(mut batches) = query
        .get_output_with_memory_limit(Variables::new(), registry, 4, None)
        .unwrap()
    else {
        panic!("DISTINCT over projected JSON runs in batches");
    };
    let batch = batches.next_batch().unwrap().unwrap();
    assert!(matches!(batch.selection, crate::simd::selection::SelectionVector::All));
    assert_eq!(batch.len, distinct_shard_answer().len());
    assert_eq!(batch.names, ["g", "x", "w"]);
    assert!(batches.next_batch().unwrap().is_none());
}

#[test]
fn distinct_below_a_limit_or_under_a_memory_budget_keeps_the_streaming_operator() {
    let directory = tempfile::tempdir().unwrap();
    let (input, registry, threads) = recorded_distinct_input(distinct_shards(directory.path(), true));
    let distinct = Node::Distinct(Box::new(input));
    let fields = JsonProjection::from_roots(vec!["g".into(), "x".into(), "keep".into()]);
    let unlimited = crate::execution::memory::MemoryTracker::default();
    let budget = crate::execution::memory::MemoryTracker::new(Some(64 * 1024 * 1024));
    let error_tracker = crate::execution::datasource::ErrorTracker::default();
    // A LIMIT above DISTINCT pulls only the rows it needs, so the malformed last shard is
    // never read; the merged aggregate would read it first.
    for (limit, memory) in [(Some(3), &unlimited), (None, &budget)] {
        threads.lock().unwrap().clear();
        let stream = distinct
            .try_get_batch_limited(
                &Variables::new(),
                &registry,
                None,
                limit,
                BatchOptions {
                    threads: 4,
                    json_fields: Some(&fields),
                    scoped_projections: None,
                    memory,
                    join_build: Default::default(),
                    error_tracker: &error_tracker,
                },
            )
            .unwrap()
            .unwrap();
        let stream: Box<dyn BatchStream> = match limit {
            Some(limit) => Box::new(BatchLimitOperator::new(stream, limit)),
            None => stream,
        };
        let mut rows = BatchToRowAdapter::new(stream);
        let expected = distinct_shard_answer();
        match limit {
            Some(limit) => assert_eq!(distinct_rows(&mut rows), expected[..limit]),
            None => {
                let mut actual = Vec::new();
                let error = loop {
                    match rows.next() {
                        Ok(Some(record)) => {
                            let row = record.into_variables();
                            actual.push((
                                row.get("g").cloned().unwrap_or(Value::Missing),
                                row.get("x").cloned().unwrap_or(Value::Missing),
                            ));
                        }
                        Ok(None) => panic!("the malformed shard must fail the query"),
                        Err(error) => break error,
                    }
                };
                assert!(matches!(error, StreamError::Reader(_)), "{error:?}");
                assert_eq!(actual, expected, "streamed rows precede the error");
            }
        }
        let threads = threads.lock().unwrap();
        assert!(
            !threads.iter().any(|name| name.starts_with("logq-scan-")),
            "limit {limit:?}, budget {:?}: the streaming operator projects on the consumer: {threads:?}",
            memory.limit()
        );
    }
    // The query-level LIMIT stays demand-driven at every thread count.
    let query = Node::Limit(3, Box::new(distinct));
    for workers in [1, 4] {
        let mut stream = query.get(Variables::new(), registry.clone(), workers).unwrap();
        assert_eq!(distinct_rows(stream.as_mut()), distinct_shard_answer()[..3]);
    }
}

#[test]
fn parallel_distinct_needs_every_column_of_a_supported_projection() {
    let directory = tempfile::tempdir().unwrap();
    let (input, registry, _) = recorded_distinct_input(distinct_shards(directory.path(), false));
    let Node::Map(named, source) = input else {
        unreachable!("projection over the shards")
    };
    let fields = JsonProjection::from_roots(vec!["g".into(), "x".into(), "keep".into()]);
    let memory = crate::execution::memory::MemoryTracker::default();
    let error_tracker = crate::execution::datasource::ErrorTracker::default();
    let options = |threads| BatchOptions {
        threads,
        json_fields: Some(&fields),
        scoped_projections: None,
        memory: &memory,
        join_build: Default::default(),
        error_tracker: &error_tracker,
    };
    let empty_vars = Variables::new();
    let plan_ctx = |threads| BatchPlanCtx {
        variables: &empty_vars,
        registry: &registry,
        required_fields: None,
        options: options(threads),
    };
    let eligible = Node::Map(named.clone(), source.clone());
    assert!(Node::try_build_parallel_distinct(&eligible, plan_ctx(4)).is_some());
    assert!(Node::try_build_parallel_distinct(&eligible, plan_ctx(1)).is_none());
    // `*` and subqueries are not worker-local projections; an empty projection has no key.
    for named in [
        vec![Named::Star],
        vec![
            named[0].clone(),
            Named::Expression(
                Expression::Subquery(
                    Box::new(Node::DataSource(DataSource::Stdin("jsonl".into(), "it".into()), vec![])),
                    Position::UNKNOWN,
                ),
                Some("q".into()),
            ),
        ],
        vec![],
    ] {
        let input = Node::Map(named, source.clone());
        assert!(Node::try_build_parallel_distinct(&input, plan_ctx(4)).is_none());
    }
}

#[test]
fn parallel_top_n_routes_only_bounded_limits_on_parallel_threads() {
    let directory = tempfile::tempdir().unwrap();
    let (input, registry, _threads) = recorded_distinct_input(distinct_shards(directory.path(), false));
    let fields = JsonProjection::from_roots(vec!["g".into(), "x".into(), "keep".into()]);
    let memory = crate::execution::memory::MemoryTracker::default();
    let error_tracker = crate::execution::datasource::ErrorTracker::default();
    let options = |threads| BatchOptions {
        threads,
        json_fields: Some(&fields),
        scoped_projections: None,
        memory: &memory,
        join_build: Default::default(),
        error_tracker: &error_tracker,
    };
    let path = |name: &str| PathExpr::new(vec![PathSegment::AttrName(name.into())]);
    let keys = vec![path("g"), path("x")];
    let orderings = vec![Ordering::Asc, Ordering::Desc];
    let empty_vars = Variables::new();
    let top_n = |row_limit, options| {
        Node::try_build_parallel_top_n(
            &keys,
            &orderings,
            row_limit,
            &input,
            BatchPlanCtx {
                variables: &empty_vars,
                registry: &registry,
                required_fields: None,
                options,
            },
        )
    };
    assert!(top_n(Some(6), options(4)).is_some());
    assert!(top_n(Some(PARALLEL_TOP_N_MAX_LIMIT), options(4)).is_some());
    assert!(top_n(Some(6), options(1)).is_none(), "one thread keeps the plain plan");
    assert!(
        top_n(None, options(4)).is_none(),
        "ORDER BY without LIMIT reads everything"
    );
    assert!(top_n(Some(0), options(4)).is_none(), "LIMIT 0 returns before scanning");
    assert!(
        top_n(Some(PARALLEL_TOP_N_MAX_LIMIT + 1), options(4)).is_none(),
        "a huge LIMIT keeps the single consumer heap"
    );
    // A GROUP BY source routes too: the merged output batches are pruned instead.
    let group = Node::GroupBy(
        vec![path("g")],
        vec![NamedAggregate::new(
            Aggregate::Count(CountAggregate::new(), Named::Star),
            Some("n".into()),
        )],
        Box::new(input.clone()),
    );
    let group_keys = vec![path("n")];
    let group_orderings = vec![Ordering::Desc];
    let group_top_n = |row_limit, options| {
        Node::try_build_parallel_top_n(
            &group_keys,
            &group_orderings,
            row_limit,
            &group,
            BatchPlanCtx {
                variables: &empty_vars,
                registry: &registry,
                required_fields: None,
                options,
            },
        )
    };
    assert!(group_top_n(Some(3), options(4)).is_some());
    assert!(group_top_n(Some(3), options(1)).is_none());
    assert!(group_top_n(None, options(4)).is_none());
}

#[test]
fn parallel_top_n_runs_task_heaps_in_the_scan_workers_and_keeps_the_sequential_order() {
    let directory = tempfile::tempdir().unwrap();
    let (input, registry, threads) = recorded_distinct_input(distinct_shards(directory.path(), false));
    let path = |name: &str| PathExpr::new(vec![PathSegment::AttrName(name.into())]);
    let query = Node::Limit(
        6,
        Box::new(Node::OrderBy(
            vec![path("g"), path("x")],
            vec![Ordering::Asc, Ordering::Desc],
            Box::new(input),
        )),
    );
    let mut sequential = query.get(Variables::new(), registry.clone(), 1).unwrap();
    let expected = distinct_rows(sequential.as_mut());
    assert_eq!(expected.len(), 6);
    threads.lock().unwrap().clear();
    for workers in [2, 4, 8] {
        let mut stream = query.get(Variables::new(), registry.clone(), workers).unwrap();
        assert_eq!(distinct_rows(stream.as_mut()), expected, "{workers} workers");
    }
    let threads = threads.lock().unwrap();
    assert!(
        threads.iter().any(|name| name.starts_with("logq-scan-")),
        "the projection under the per-task heaps runs in the scan workers: {threads:?}"
    );
}

fn test_registry() -> Arc<FunctionRegistry> {
    Arc::new(crate::functions::register_all().unwrap())
}

fn numeric_value() -> impl Strategy<Value = Value> {
    prop_oneof![
        (-1_000_000i64..=1_000_000).prop_map(Value::Int),
        (-1_000_000.0f64..=1_000_000.0f64).prop_map(|value| Value::Float(OrderedFloat(value))),
    ]
}

fn truth_value() -> impl Strategy<Value = Option<bool>> {
    prop_oneof![Just(None), any::<bool>().prop_map(Some)]
}

fn truth_formula(value: Option<bool>) -> Formula {
    match value {
        Some(value) => Formula::Constant(value),
        None => Formula::ExpressionPredicate(Box::new(Expression::Constant(Value::Null))),
    }
}

proptest! {
    #[test]
    fn prop_numeric_comparison_is_antisymmetric(left in numeric_value(), right in numeric_value()) {
        let left_lt_right = Relation::LessThan.compare_ref(&left, &right).unwrap();
        let right_gt_left = Relation::MoreThan.compare_ref(&right, &left).unwrap();
        prop_assert_eq!(left_lt_right, right_gt_left);
    }

    #[test]
    fn prop_numeric_comparison_is_transitive(
        first in numeric_value(),
        second in numeric_value(),
        third in numeric_value(),
    ) {
        let first_lt_second = Relation::LessThan.compare_ref(&first, &second).unwrap() == Some(true);
        let second_lt_third = Relation::LessThan.compare_ref(&second, &third).unwrap() == Some(true);
        if first_lt_second && second_lt_third {
            prop_assert_eq!(Relation::LessThan.compare_ref(&first, &third).unwrap(), Some(true));
        }
    }

    #[test]
    fn prop_three_valued_not_preserves_unknown(value in truth_value()) {
        let registry = test_registry();
        let formula = Formula::Not(Box::new(truth_formula(value)));
        prop_assert_eq!(formula.evaluate(&Variables::default(), &registry).unwrap(), value.map(|v| !v));
    }

    #[test]
    fn prop_three_valued_de_morgan(left in truth_value(), right in truth_value()) {
        let registry = test_registry();
        let variables = Variables::default();
        let not_and = Formula::Not(Box::new(Formula::And(
            Box::new(truth_formula(left)),
            Box::new(truth_formula(right)),
        )));
        let or_not = Formula::Or(
            Box::new(Formula::Not(Box::new(truth_formula(left)))),
            Box::new(Formula::Not(Box::new(truth_formula(right)))),
        );
        prop_assert_eq!(
            not_and.evaluate(&variables, &registry).unwrap(),
            or_not.evaluate(&variables, &registry).unwrap(),
        );
    }

    #[test]
    fn prop_arithmetic_propagates_nullish_values(
        operator in prop::sample::select(vec!["Plus", "Minus", "Times", "Divide", "Modulo"]),
        nullish in prop_oneof![Just(Value::Null), Just(Value::Missing)],
        numeric in numeric_value(),
    ) {
        let registry = test_registry();
        prop_assert_eq!(
            registry.call(operator, &[nullish.clone(), numeric.clone()]),
            Ok(nullish.clone()),
        );
        prop_assert_eq!(registry.call(operator, &[numeric, nullish.clone()]), Ok(nullish));
    }
}

#[test]
fn test_avg_aggregate_with_one_element() {
    let mut iter = Aggregate::Avg(AvgAggregate::new(), Named::Star);
    let tuple = Some(vec![Value::String("key".to_string().into())]);
    let value = Value::Float(OrderedFloat::from(5.0));

    let _ = iter.add_record(&tuple, &value);
    let aggregate = iter.get_aggregated(&tuple);
    assert_eq!(Ok(value), aggregate);
}

#[test]
fn test_avg_aggregate_with_many_elements() {
    let mut iter = Aggregate::Avg(AvgAggregate::new(), Named::Star);
    let tuple = Some(vec![Value::String("key".to_string().into())]);

    for i in 1..=10 {
        let value = Value::Float(OrderedFloat::from(i as f64));
        let _ = iter.add_record(&tuple, &value);
    }

    let aggregate = iter.get_aggregated(&tuple);
    assert_eq!(Ok(Value::Float(OrderedFloat::from(5.5))), aggregate);
}

#[test]
fn test_count_aggregate() {
    let mut iter = Aggregate::Count(CountAggregate::new(), Named::Star);
    let tuple = Some(vec![Value::String("key".to_string().into())]);
    for i in 0..13 {
        let value = Value::Int(i);
        let _ = iter.add_record(&tuple, &value);
    }

    let aggregate = iter.get_aggregated(&tuple);
    assert_eq!(Ok(Value::Int(13)), aggregate);
}

#[test]
fn test_first_aggregate() {
    let mut iter = Aggregate::First(FirstAggregate::new(), Named::Star);
    let tuple = Some(vec![Value::String("key".to_string().into())]);
    for i in 0..13 {
        let value = Value::Int(i);
        let _ = iter.add_record(&tuple, &value);
    }

    let aggregate = iter.get_aggregated(&tuple);
    assert_eq!(Ok(Value::Int(0)), aggregate);
}

#[test]
fn test_last_aggregate() {
    let mut iter = Aggregate::Last(LastAggregate::new(), Named::Star);
    let tuple = Some(vec![Value::String("key".to_string().into())]);
    for i in 0..13 {
        let value = Value::Int(i);
        let _ = iter.add_record(&tuple, &value);
    }

    let aggregate = iter.get_aggregated(&tuple);
    assert_eq!(Ok(Value::Int(12)), aggregate);
}

#[test]
fn test_sum_aggregate_with_many_elements() {
    let mut iter = Aggregate::Sum(SumAggregate::new(), Named::Star);
    let tuple = Some(vec![Value::String("key".to_string().into())]);

    for i in 1..=10 {
        let value = Value::Float(OrderedFloat::from(i as f64));
        let _ = iter.add_record(&tuple, &value);
    }

    let aggregate = iter.get_aggregated(&tuple);
    assert_eq!(Ok(Value::Float(OrderedFloat::from(55.0))), aggregate);
}

#[test]
fn test_max_aggregate() {
    let mut iter = Aggregate::Max(MaxAggregate::new(), Named::Star);
    let tuple = Some(vec![Value::String("key".to_string().into())]);
    for i in 0..13 {
        let value = Value::Int(i);
        let _ = iter.add_record(&tuple, &value);
    }

    let aggregate = iter.get_aggregated(&tuple);
    assert_eq!(Ok(Value::Int(12)), aggregate);
}

#[test]
fn test_min_aggregate() {
    let mut iter = Aggregate::Min(MinAggregate::new(), Named::Star);
    let tuple = Some(vec![Value::String("key".to_string().into())]);
    for i in 0..13 {
        let value = Value::Int(i);
        let _ = iter.add_record(&tuple, &value);
    }

    let aggregate = iter.get_aggregated(&tuple);
    assert_eq!(Ok(Value::Int(0)), aggregate);
}

#[test]
fn test_evaluate_host_functions() {
    let registry = test_registry();
    let v = Value::Host(Box::new(common::types::parse_host("192.168.131.39:2817").unwrap()));
    let name = registry.call("host_name", std::slice::from_ref(&v)).unwrap();
    assert_eq!(name, Value::String("192.168.131.39".to_string().into()));
    let port = registry.call("host_port", &[v]).unwrap();
    assert_eq!(port, Value::Int(2817));
}

#[test]
fn test_evaluate_url_functions() {
    let registry = test_registry();
    let v = Value::HttpRequest(Box::new(
        common::types::parse_http_request(
            "GET http://example.com:8000/users/123?mode=json&after=&iteration=1 HTTP/1.1",
        )
        .unwrap(),
    ));
    let name = registry.call("url_host", std::slice::from_ref(&v)).unwrap();
    assert_eq!(name, Value::String("example.com".to_string().into()));
    let port = registry.call("url_port", std::slice::from_ref(&v)).unwrap();
    assert_eq!(port, Value::Int(8000));
    let path = registry.call("url_path", std::slice::from_ref(&v)).unwrap();
    assert_eq!(path, Value::String("/users/123".to_string().into()));
    let fragment = registry.call("url_fragment", std::slice::from_ref(&v)).unwrap();
    assert_eq!(fragment, Value::Null);
    let query = registry.call("url_query", std::slice::from_ref(&v)).unwrap();
    assert_eq!(query, Value::String("mode=json&after=&iteration=1".to_string().into()));
    let path_segments = registry.call("url_path_segments", &[v.clone(), Value::Int(1)]).unwrap();
    assert_eq!(path_segments, Value::String("123".to_string().into()));
    let mapped_path = registry
        .call(
            "url_path_bucket",
            &[v.clone(), Value::Int(1), Value::String("_".to_string().into())],
        )
        .unwrap();
    assert_eq!(mapped_path, Value::String("/users/_".to_string().into()));
}

#[test]
fn test_evaluate() {
    let registry = test_registry();
    let v = registry.call("Plus", &[Value::Int(1), Value::Int(2)]).unwrap();
    assert_eq!(v, Value::Int(3));

    let v = registry.call("Minus", &[Value::Int(2), Value::Int(2)]).unwrap();
    assert_eq!(v, Value::Int(0));

    let v = registry.call("Times", &[Value::Int(2), Value::Int(2)]).unwrap();
    assert_eq!(v, Value::Int(4));

    let v = registry.call("Divide", &[Value::Int(2), Value::Int(2)]).unwrap();
    assert_eq!(v, Value::Int(1));

    let dt = Value::DateTime(chrono::DateTime::parse_from_rfc3339("2015-11-07T18:45:37.691548Z").unwrap());
    let expected_dt = Value::DateTime(chrono::DateTime::parse_from_rfc3339("2015-11-07T18:45:35.000000Z").unwrap());
    let bucket_dt = registry
        .call(
            "time_bucket",
            &[Value::String("5 seconds".to_string().into()), dt.clone()],
        )
        .unwrap();
    assert_eq!(expected_dt, bucket_dt);

    let expected_dt = Value::DateTime(chrono::DateTime::parse_from_rfc3339("2015-11-07T18:45:00.000000Z").unwrap());
    let bucket_dt = registry
        .call(
            "time_bucket",
            &[Value::String("5 minutes".to_string().into()), dt.clone()],
        )
        .unwrap();
    assert_eq!(expected_dt, bucket_dt);

    let expected_dt = Value::DateTime(chrono::DateTime::parse_from_rfc3339("2015-11-07T18:00:00.000000Z").unwrap());
    let bucket_dt = registry
        .call("time_bucket", &[Value::String("1 hour".to_string().into()), dt.clone()])
        .unwrap();
    assert_eq!(expected_dt, bucket_dt);

    let hour = registry
        .call("date_part", &[Value::String("second".to_string().into()), dt.clone()])
        .unwrap();
    assert_eq!(Value::Float(OrderedFloat::from(37.0)), hour);
}

#[test]
fn test_arithmetic_null_propagation() {
    let registry = test_registry();
    assert_eq!(registry.call("Plus", &[Value::Null, Value::Int(1)]), Ok(Value::Null));
    assert_eq!(registry.call("Plus", &[Value::Int(1), Value::Null]), Ok(Value::Null));
    assert_eq!(
        registry.call("Plus", &[Value::Missing, Value::Int(1)]),
        Ok(Value::Missing)
    );
    assert_eq!(registry.call("Minus", &[Value::Null, Value::Int(1)]), Ok(Value::Null));
    assert_eq!(registry.call("Times", &[Value::Null, Value::Int(1)]), Ok(Value::Null));
    assert_eq!(registry.call("Divide", &[Value::Null, Value::Int(1)]), Ok(Value::Null));
}

#[test]
fn test_float_arithmetic() {
    let registry = test_registry();
    assert_eq!(
        registry.call(
            "Plus",
            &[
                Value::Float(OrderedFloat::from(1.5f64)),
                Value::Float(OrderedFloat::from(2.5f64))
            ]
        ),
        Ok(Value::Float(OrderedFloat::from(4.0f64)))
    );
    // Mixed Int/Float promotion
    assert_eq!(
        registry.call("Plus", &[Value::Int(1), Value::Float(OrderedFloat::from(2.5f64))]),
        Ok(Value::Float(OrderedFloat::from(3.5f64)))
    );
    assert_eq!(
        registry.call("Plus", &[Value::Float(OrderedFloat::from(2.5f64)), Value::Int(1)]),
        Ok(Value::Float(OrderedFloat::from(3.5f64)))
    );
}

#[test]
fn test_comparison_int_float_coercion() {
    let vars = Variables::default();
    let registry = test_registry();
    let rel = Relation::MoreThan;
    let left = Expression::Constant(Value::Float(OrderedFloat::from(2.5f64)));
    let right = Expression::Constant(Value::Int(1));
    assert_eq!(rel.apply(&vars, &left, &right, &registry), Ok(Some(true)));

    let rel = Relation::LessThan;
    let left = Expression::Constant(Value::Int(1));
    let right = Expression::Constant(Value::Float(OrderedFloat::from(2.5f64)));
    assert_eq!(rel.apply(&vars, &left, &right, &registry), Ok(Some(true)));
}

#[test]
fn test_comparison_null_returns_none() {
    let vars = Variables::default();
    let registry = test_registry();
    let rel = Relation::Equal;
    let left = Expression::Constant(Value::Null);
    let right = Expression::Constant(Value::Int(1));
    assert_eq!(rel.apply(&vars, &left, &right, &registry), Ok(None));

    let left = Expression::Constant(Value::Null);
    let right = Expression::Constant(Value::Null);
    assert_eq!(rel.apply(&vars, &left, &right, &registry), Ok(None));
}

#[test]
fn test_three_valued_and() {
    let vars = Variables::default();
    let registry = test_registry();
    // TRUE AND TRUE = TRUE
    let f = Formula::And(Box::new(Formula::Constant(true)), Box::new(Formula::Constant(true)));
    assert_eq!(f.evaluate(&vars, &registry), Ok(Some(true)));
    // FALSE AND TRUE = FALSE
    let f = Formula::And(Box::new(Formula::Constant(false)), Box::new(Formula::Constant(true)));
    assert_eq!(f.evaluate(&vars, &registry), Ok(Some(false)));
    // TRUE AND FALSE = FALSE
    let f = Formula::And(Box::new(Formula::Constant(true)), Box::new(Formula::Constant(false)));
    assert_eq!(f.evaluate(&vars, &registry), Ok(Some(false)));
    // FALSE AND FALSE = FALSE
    let f = Formula::And(Box::new(Formula::Constant(false)), Box::new(Formula::Constant(false)));
    assert_eq!(f.evaluate(&vars, &registry), Ok(Some(false)));
}

#[test]
fn test_three_valued_or() {
    let vars = Variables::default();
    let registry = test_registry();
    // TRUE OR FALSE = TRUE
    let f = Formula::Or(Box::new(Formula::Constant(true)), Box::new(Formula::Constant(false)));
    assert_eq!(f.evaluate(&vars, &registry), Ok(Some(true)));
    // FALSE OR FALSE = FALSE
    let f = Formula::Or(Box::new(Formula::Constant(false)), Box::new(Formula::Constant(false)));
    assert_eq!(f.evaluate(&vars, &registry), Ok(Some(false)));
    // FALSE OR TRUE = TRUE
    let f = Formula::Or(Box::new(Formula::Constant(false)), Box::new(Formula::Constant(true)));
    assert_eq!(f.evaluate(&vars, &registry), Ok(Some(true)));
    // TRUE OR TRUE = TRUE
    let f = Formula::Or(Box::new(Formula::Constant(true)), Box::new(Formula::Constant(true)));
    assert_eq!(f.evaluate(&vars, &registry), Ok(Some(true)));
}

#[test]
fn test_three_valued_not() {
    let vars = Variables::default();
    let registry = test_registry();
    let f = Formula::Not(Box::new(Formula::Constant(true)));
    assert_eq!(f.evaluate(&vars, &registry), Ok(Some(false)));
    let f = Formula::Not(Box::new(Formula::Constant(false)));
    assert_eq!(f.evaluate(&vars, &registry), Ok(Some(true)));
}

#[test]
fn test_three_valued_and_with_null() {
    let vars = Variables::default();
    let registry = test_registry();
    // NULL comparison produces None; TRUE AND None = None
    let null_pred = Formula::Predicate(
        Relation::Equal,
        Box::new(Expression::Constant(Value::Null)),
        Box::new(Expression::Constant(Value::Int(1))),
        Position::UNKNOWN,
    );
    let f = Formula::And(Box::new(Formula::Constant(true)), Box::new(null_pred.clone()));
    assert_eq!(f.evaluate(&vars, &registry), Ok(None));
    // FALSE AND None = FALSE (false dominates)
    let f = Formula::And(Box::new(Formula::Constant(false)), Box::new(null_pred));
    assert_eq!(f.evaluate(&vars, &registry), Ok(Some(false)));
}

#[test]
fn test_three_valued_or_with_null() {
    let vars = Variables::default();
    let registry = test_registry();
    let null_pred = Formula::Predicate(
        Relation::Equal,
        Box::new(Expression::Constant(Value::Null)),
        Box::new(Expression::Constant(Value::Int(1))),
        Position::UNKNOWN,
    );
    // TRUE OR None = TRUE (true dominates)
    let f = Formula::Or(Box::new(Formula::Constant(true)), Box::new(null_pred.clone()));
    assert_eq!(f.evaluate(&vars, &registry), Ok(Some(true)));
    // FALSE OR None = None
    let f = Formula::Or(Box::new(Formula::Constant(false)), Box::new(null_pred));
    assert_eq!(f.evaluate(&vars, &registry), Ok(None));
}

#[test]
fn test_three_valued_not_with_null() {
    let vars = Variables::default();
    let registry = test_registry();
    let null_pred = Formula::Predicate(
        Relation::Equal,
        Box::new(Expression::Constant(Value::Null)),
        Box::new(Expression::Constant(Value::Int(1))),
        Position::UNKNOWN,
    );
    // NOT None = None
    let f = Formula::Not(Box::new(null_pred));
    assert_eq!(f.evaluate(&vars, &registry), Ok(None));
}

#[test]
fn test_is_null() {
    let vars = Variables::default();
    let registry = test_registry();
    // IS NULL on Null => true
    let f = Formula::IsNull(Box::new(Expression::Constant(Value::Null)));
    assert_eq!(f.evaluate(&vars, &registry), Ok(Some(true)));
    // IS NULL on non-null => false
    let f = Formula::IsNull(Box::new(Expression::Constant(Value::Int(1))));
    assert_eq!(f.evaluate(&vars, &registry), Ok(Some(false)));
    // IS NULL on Missing => true (PartiQL §8: NULL and MISSING behave identically for IS NULL)
    let f = Formula::IsNull(Box::new(Expression::Constant(Value::Missing)));
    assert_eq!(f.evaluate(&vars, &registry), Ok(Some(true)));
}

#[test]
fn test_is_not_null() {
    let vars = Variables::default();
    let registry = test_registry();
    // IS NOT NULL on Null => false
    let f = Formula::IsNotNull(Box::new(Expression::Constant(Value::Null)));
    assert_eq!(f.evaluate(&vars, &registry), Ok(Some(false)));
    // IS NOT NULL on non-null => true
    let f = Formula::IsNotNull(Box::new(Expression::Constant(Value::Int(1))));
    assert_eq!(f.evaluate(&vars, &registry), Ok(Some(true)));
    // IS NOT NULL on Missing => false (PartiQL §8)
    let f = Formula::IsNotNull(Box::new(Expression::Constant(Value::Missing)));
    assert_eq!(f.evaluate(&vars, &registry), Ok(Some(false)));
}

#[test]
fn test_is_missing() {
    let vars = Variables::default();
    let registry = test_registry();
    // IS MISSING on Missing => true
    let f = Formula::IsMissing(Box::new(Expression::Constant(Value::Missing)));
    assert_eq!(f.evaluate(&vars, &registry), Ok(Some(true)));
    // IS MISSING on non-missing => false
    let f = Formula::IsMissing(Box::new(Expression::Constant(Value::Int(1))));
    assert_eq!(f.evaluate(&vars, &registry), Ok(Some(false)));
    // IS MISSING on Null => false
    let f = Formula::IsMissing(Box::new(Expression::Constant(Value::Null)));
    assert_eq!(f.evaluate(&vars, &registry), Ok(Some(false)));
}

#[test]
fn test_is_not_missing() {
    let vars = Variables::default();
    let registry = test_registry();
    // IS NOT MISSING on Missing => false
    let f = Formula::IsNotMissing(Box::new(Expression::Constant(Value::Missing)));
    assert_eq!(f.evaluate(&vars, &registry), Ok(Some(false)));
    // IS NOT MISSING on non-missing => true
    let f = Formula::IsNotMissing(Box::new(Expression::Constant(Value::Int(1))));
    assert_eq!(f.evaluate(&vars, &registry), Ok(Some(true)));
    // IS NOT MISSING on Null => true
    let f = Formula::IsNotMissing(Box::new(Expression::Constant(Value::Null)));
    assert_eq!(f.evaluate(&vars, &registry), Ok(Some(true)));
}

#[test]
fn test_string_concat_evaluation() {
    let registry = test_registry();
    assert_eq!(
        registry.call(
            "Concat",
            &[
                Value::String("foo".to_string().into()),
                Value::String("bar".to_string().into())
            ]
        ),
        Ok(Value::String("foobar".to_string().into()))
    );
}

#[test]
fn test_string_concat_null_propagation() {
    let registry = test_registry();
    assert_eq!(
        registry.call("Concat", &[Value::Null, Value::String("bar".to_string().into())]),
        Ok(Value::Null)
    );
    assert_eq!(
        registry.call("Concat", &[Value::String("foo".to_string().into()), Value::Null]),
        Ok(Value::Null)
    );
}

#[test]
fn test_string_concat_missing_propagation() {
    let registry = test_registry();
    assert_eq!(
        registry.call("Concat", &[Value::Missing, Value::String("bar".to_string().into())]),
        Ok(Value::Missing)
    );
    assert_eq!(
        registry.call("Concat", &[Value::String("foo".to_string().into()), Value::Missing]),
        Ok(Value::Missing)
    );
}

#[test]
fn test_like_pattern_to_regex() {
    assert_eq!(like_pattern_to_regex("%"), "(?s)^.*$");
    assert_eq!(like_pattern_to_regex("_"), "(?s)^.$");
    assert_eq!(like_pattern_to_regex("%foo%"), "(?s)^.*foo.*$");
    assert_eq!(like_pattern_to_regex("foo_bar"), "(?s)^foo.bar$");
    assert_eq!(like_pattern_to_regex("hello"), "(?s)^hello$");
    // Regex special chars should be escaped
    assert_eq!(like_pattern_to_regex("a.b"), "(?s)^a\\.b$");
    assert_eq!(like_pattern_to_regex("a+b"), "(?s)^a\\+b$");
}

#[test]
fn test_like_evaluation() {
    let vars = Variables::default();
    let registry = test_registry();
    // Basic match: 'foobar' LIKE '%foo%' => true
    let f = Formula::Like(
        Box::new(Expression::Constant(Value::String("foobar".to_string().into()))),
        Box::new(Expression::Constant(Value::String("%foo%".to_string().into()))),
        Position::UNKNOWN,
    );
    assert_eq!(f.evaluate(&vars, &registry), Ok(Some(true)));

    // No match: 'hello' LIKE '%foo%' => false
    let f = Formula::Like(
        Box::new(Expression::Constant(Value::String("hello".to_string().into()))),
        Box::new(Expression::Constant(Value::String("%foo%".to_string().into()))),
        Position::UNKNOWN,
    );
    assert_eq!(f.evaluate(&vars, &registry), Ok(Some(false)));

    // Underscore wildcard: 'abc' LIKE 'a_c' => true
    let f = Formula::Like(
        Box::new(Expression::Constant(Value::String("abc".to_string().into()))),
        Box::new(Expression::Constant(Value::String("a_c".to_string().into()))),
        Position::UNKNOWN,
    );
    assert_eq!(f.evaluate(&vars, &registry), Ok(Some(true)));

    // Underscore wildcard: 'ac' LIKE 'a_c' => false (underscore matches exactly one char)
    let f = Formula::Like(
        Box::new(Expression::Constant(Value::String("ac".to_string().into()))),
        Box::new(Expression::Constant(Value::String("a_c".to_string().into()))),
        Position::UNKNOWN,
    );
    assert_eq!(f.evaluate(&vars, &registry), Ok(Some(false)));

    // Exact match: 'hello' LIKE 'hello' => true
    let f = Formula::Like(
        Box::new(Expression::Constant(Value::String("hello".to_string().into()))),
        Box::new(Expression::Constant(Value::String("hello".to_string().into()))),
        Position::UNKNOWN,
    );
    assert_eq!(f.evaluate(&vars, &registry), Ok(Some(true)));
}

#[test]
fn test_not_like_evaluation() {
    let vars = Variables::default();
    let registry = test_registry();
    // 'hello' NOT LIKE '%foo%' => true
    let f = Formula::NotLike(
        Box::new(Expression::Constant(Value::String("hello".to_string().into()))),
        Box::new(Expression::Constant(Value::String("%foo%".to_string().into()))),
        Position::UNKNOWN,
    );
    assert_eq!(f.evaluate(&vars, &registry), Ok(Some(true)));

    // 'foobar' NOT LIKE '%foo%' => false
    let f = Formula::NotLike(
        Box::new(Expression::Constant(Value::String("foobar".to_string().into()))),
        Box::new(Expression::Constant(Value::String("%foo%".to_string().into()))),
        Position::UNKNOWN,
    );
    assert_eq!(f.evaluate(&vars, &registry), Ok(Some(false)));
}

#[test]
fn test_like_null_propagation() {
    let vars = Variables::default();
    let registry = test_registry();
    // NULL LIKE '%foo%' => None
    let f = Formula::Like(
        Box::new(Expression::Constant(Value::Null)),
        Box::new(Expression::Constant(Value::String("%foo%".to_string().into()))),
        Position::UNKNOWN,
    );
    assert_eq!(f.evaluate(&vars, &registry), Ok(None));

    // 'hello' LIKE NULL => None
    let f = Formula::Like(
        Box::new(Expression::Constant(Value::String("hello".to_string().into()))),
        Box::new(Expression::Constant(Value::Null)),
        Position::UNKNOWN,
    );
    assert_eq!(f.evaluate(&vars, &registry), Ok(None));

    // MISSING LIKE '%foo%' => None
    let f = Formula::Like(
        Box::new(Expression::Constant(Value::Missing)),
        Box::new(Expression::Constant(Value::String("%foo%".to_string().into()))),
        Position::UNKNOWN,
    );
    assert_eq!(f.evaluate(&vars, &registry), Ok(None));
}

#[test]
fn test_in_evaluation() {
    let vars = Variables::default();
    let registry = test_registry();
    // 2 IN (1, 2, 3) => true
    let f = Formula::In(
        Box::new(Expression::Constant(Value::Int(2))),
        vec![
            Expression::Constant(Value::Int(1)),
            Expression::Constant(Value::Int(2)),
            Expression::Constant(Value::Int(3)),
        ],
    );
    assert_eq!(f.evaluate(&vars, &registry), Ok(Some(true)));

    // 4 IN (1, 2, 3) => false
    let f = Formula::In(
        Box::new(Expression::Constant(Value::Int(4))),
        vec![
            Expression::Constant(Value::Int(1)),
            Expression::Constant(Value::Int(2)),
            Expression::Constant(Value::Int(3)),
        ],
    );
    assert_eq!(f.evaluate(&vars, &registry), Ok(Some(false)));

    // String IN check: "b" IN ("a", "b", "c") => true
    let f = Formula::In(
        Box::new(Expression::Constant(Value::String("b".to_string().into()))),
        vec![
            Expression::Constant(Value::String("a".to_string().into())),
            Expression::Constant(Value::String("b".to_string().into())),
            Expression::Constant(Value::String("c".to_string().into())),
        ],
    );
    assert_eq!(f.evaluate(&vars, &registry), Ok(Some(true)));
}

#[test]
fn test_not_in_evaluation() {
    let vars = Variables::default();
    let registry = test_registry();
    // 4 NOT IN (1, 2, 3) => true
    let f = Formula::NotIn(
        Box::new(Expression::Constant(Value::Int(4))),
        vec![
            Expression::Constant(Value::Int(1)),
            Expression::Constant(Value::Int(2)),
            Expression::Constant(Value::Int(3)),
        ],
    );
    assert_eq!(f.evaluate(&vars, &registry), Ok(Some(true)));

    // 2 NOT IN (1, 2, 3) => false
    let f = Formula::NotIn(
        Box::new(Expression::Constant(Value::Int(2))),
        vec![
            Expression::Constant(Value::Int(1)),
            Expression::Constant(Value::Int(2)),
            Expression::Constant(Value::Int(3)),
        ],
    );
    assert_eq!(f.evaluate(&vars, &registry), Ok(Some(false)));
}

#[test]
fn test_in_null_propagation() {
    let vars = Variables::default();
    let registry = test_registry();
    // NULL IN (1, 2, 3) => None (unknown)
    let f = Formula::In(
        Box::new(Expression::Constant(Value::Null)),
        vec![
            Expression::Constant(Value::Int(1)),
            Expression::Constant(Value::Int(2)),
            Expression::Constant(Value::Int(3)),
        ],
    );
    assert_eq!(f.evaluate(&vars, &registry), Ok(None));

    // 2 IN (1, NULL, 3) where x=2 => None (unknown, because NULL could be 2)
    let f = Formula::In(
        Box::new(Expression::Constant(Value::Int(2))),
        vec![
            Expression::Constant(Value::Int(1)),
            Expression::Constant(Value::Null),
            Expression::Constant(Value::Int(3)),
        ],
    );
    assert_eq!(f.evaluate(&vars, &registry), Ok(None));

    // 1 IN (1, NULL, 3) => true (found match before considering NULL)
    let f = Formula::In(
        Box::new(Expression::Constant(Value::Int(1))),
        vec![
            Expression::Constant(Value::Int(1)),
            Expression::Constant(Value::Null),
            Expression::Constant(Value::Int(3)),
        ],
    );
    assert_eq!(f.evaluate(&vars, &registry), Ok(Some(true)));

    // MISSING IN (1, 2, 3) => None (unknown)
    let f = Formula::In(
        Box::new(Expression::Constant(Value::Missing)),
        vec![
            Expression::Constant(Value::Int(1)),
            Expression::Constant(Value::Int(2)),
            Expression::Constant(Value::Int(3)),
        ],
    );
    assert_eq!(f.evaluate(&vars, &registry), Ok(None));
}

#[test]
fn test_not_in_null_propagation() {
    let vars = Variables::default();
    let registry = test_registry();
    // NULL NOT IN (1, 2, 3) => None
    let f = Formula::NotIn(
        Box::new(Expression::Constant(Value::Null)),
        vec![
            Expression::Constant(Value::Int(1)),
            Expression::Constant(Value::Int(2)),
            Expression::Constant(Value::Int(3)),
        ],
    );
    assert_eq!(f.evaluate(&vars, &registry), Ok(None));

    // 2 NOT IN (1, NULL, 3) => None (because IN returns None)
    let f = Formula::NotIn(
        Box::new(Expression::Constant(Value::Int(2))),
        vec![
            Expression::Constant(Value::Int(1)),
            Expression::Constant(Value::Null),
            Expression::Constant(Value::Int(3)),
        ],
    );
    assert_eq!(f.evaluate(&vars, &registry), Ok(None));
}

#[test]
fn test_upper() {
    let registry = test_registry();
    assert_eq!(
        registry.call("upper", &[Value::String("hello".to_string().into())]),
        Ok(Value::String("HELLO".to_string().into()))
    );
    // Case-insensitive function name
    assert_eq!(
        registry.call("UPPER", &[Value::String("hello".to_string().into())]),
        Ok(Value::String("HELLO".to_string().into()))
    );
}

#[test]
fn test_lower() {
    let registry = test_registry();
    assert_eq!(
        registry.call("lower", &[Value::String("HELLO".to_string().into())]),
        Ok(Value::String("hello".to_string().into()))
    );
    // Case-insensitive function name
    assert_eq!(
        registry.call("LOWER", &[Value::String("HELLO".to_string().into())]),
        Ok(Value::String("hello".to_string().into()))
    );
}

#[test]
fn test_char_length() {
    let registry = test_registry();
    assert_eq!(
        registry.call("char_length", &[Value::String("hello".to_string().into())]),
        Ok(Value::Int(5))
    );
    assert_eq!(
        registry.call("character_length", &[Value::String("hello".to_string().into())]),
        Ok(Value::Int(5))
    );
    assert_eq!(
        registry.call("CHAR_LENGTH", &[Value::String("hello".to_string().into())]),
        Ok(Value::Int(5))
    );
}

#[test]
fn test_substring() {
    let registry = test_registry();
    assert_eq!(
        registry.call("substring", &[Value::String("hello".to_string().into()), Value::Int(2)]),
        Ok(Value::String("ello".to_string().into()))
    );
    assert_eq!(
        registry.call(
            "substring",
            &[Value::String("hello".to_string().into()), Value::Int(2), Value::Int(3)]
        ),
        Ok(Value::String("ell".to_string().into()))
    );
    // Case-insensitive
    assert_eq!(
        registry.call("SUBSTRING", &[Value::String("hello".to_string().into()), Value::Int(1)]),
        Ok(Value::String("hello".to_string().into()))
    );
}

#[test]
fn test_trim() {
    let registry = test_registry();
    assert_eq!(
        registry.call("trim", &[Value::String("  hello  ".to_string().into())]),
        Ok(Value::String("hello".to_string().into()))
    );
    assert_eq!(
        registry.call("TRIM", &[Value::String("  hello  ".to_string().into())]),
        Ok(Value::String("hello".to_string().into()))
    );
}

#[test]
fn test_string_functions_null_propagation() {
    let registry = test_registry();
    assert_eq!(registry.call("upper", &[Value::Null]), Ok(Value::Null));
    assert_eq!(registry.call("lower", &[Value::Missing]), Ok(Value::Missing));
    assert_eq!(registry.call("char_length", &[Value::Null]), Ok(Value::Null));
    assert_eq!(
        registry.call("substring", &[Value::Null, Value::Int(1)]),
        Ok(Value::Null)
    );
    assert_eq!(
        registry.call("substring", &[Value::Missing, Value::Int(1)]),
        Ok(Value::Missing)
    );
    assert_eq!(registry.call("trim", &[Value::Null]), Ok(Value::Null));
    assert_eq!(registry.call("trim", &[Value::Missing]), Ok(Value::Missing));
}

#[test]
fn test_date_part_all_units() {
    let registry = test_registry();
    let dt = Value::DateTime(chrono::DateTime::parse_from_rfc3339("2015-11-07T18:45:37.691548Z").unwrap());
    assert_eq!(
        registry.call("date_part", &[Value::String("second".to_string().into()), dt.clone()]),
        Ok(Value::Float(OrderedFloat::from(37.0)))
    );
    assert_eq!(
        registry.call("date_part", &[Value::String("minute".to_string().into()), dt.clone()]),
        Ok(Value::Float(OrderedFloat::from(45.0)))
    );
    assert_eq!(
        registry.call("date_part", &[Value::String("hour".to_string().into()), dt.clone()]),
        Ok(Value::Float(OrderedFloat::from(18.0)))
    );
    assert_eq!(
        registry.call("date_part", &[Value::String("day".to_string().into()), dt.clone()]),
        Ok(Value::Float(OrderedFloat::from(7.0)))
    );
    assert_eq!(
        registry.call("date_part", &[Value::String("month".to_string().into()), dt.clone()]),
        Ok(Value::Float(OrderedFloat::from(11.0)))
    );
    assert_eq!(
        registry.call("date_part", &[Value::String("year".to_string().into()), dt.clone()]),
        Ok(Value::Float(OrderedFloat::from(2015.0)))
    );
}

#[test]
fn test_cast_int_to_string() {
    let vars = Variables::default();
    let registry = test_registry();
    let expr = Expression::Cast(
        Box::new(Expression::Constant(Value::Int(42))),
        CastType::Varchar,
        Position::UNKNOWN,
    );
    assert_eq!(
        expr.expression_value(&vars, &registry),
        Ok(Value::String("42".to_string().into()))
    );
}

#[test]
fn test_cast_string_to_int() {
    let vars = Variables::default();
    let registry = test_registry();
    let expr = Expression::Cast(
        Box::new(Expression::Constant(Value::String("123".to_string().into()))),
        CastType::Int,
        Position::UNKNOWN,
    );
    assert_eq!(expr.expression_value(&vars, &registry), Ok(Value::Int(123)));
}

#[test]
fn test_cast_string_to_int_invalid() {
    let vars = Variables::default();
    let registry = test_registry();
    let expr = Expression::Cast(
        Box::new(Expression::Constant(Value::String("abc".to_string().into()))),
        CastType::Int,
        Position::UNKNOWN,
    );
    assert_eq!(
        expr.expression_value(&vars, &registry),
        Err(ExpressionError::TypeMismatch)
    );
}

#[test]
fn test_cast_float_to_int() {
    let vars = Variables::default();
    let registry = test_registry();
    let expr = Expression::Cast(
        Box::new(Expression::Constant(Value::Float(OrderedFloat::from(3.7f64)))),
        CastType::Int,
        Position::UNKNOWN,
    );
    assert_eq!(expr.expression_value(&vars, &registry), Ok(Value::Int(3)));
}

#[test]
fn test_cast_int_to_float() {
    let vars = Variables::default();
    let registry = test_registry();
    let expr = Expression::Cast(
        Box::new(Expression::Constant(Value::Int(5))),
        CastType::Float,
        Position::UNKNOWN,
    );
    assert_eq!(
        expr.expression_value(&vars, &registry),
        Ok(Value::Float(OrderedFloat::from(5.0f64)))
    );
}

#[test]
fn test_cast_string_to_float() {
    let vars = Variables::default();
    let registry = test_registry();
    let expr = Expression::Cast(
        Box::new(Expression::Constant(Value::String("3.14".to_string().into()))),
        CastType::Float,
        Position::UNKNOWN,
    );
    assert_eq!(
        expr.expression_value(&vars, &registry),
        Ok(Value::Float(OrderedFloat::from("3.14".parse::<f64>().unwrap())))
    );
}

#[test]
fn test_cast_bool_to_int() {
    let vars = Variables::default();
    let registry = test_registry();
    let expr_true = Expression::Cast(
        Box::new(Expression::Constant(Value::Boolean(true))),
        CastType::Int,
        Position::UNKNOWN,
    );
    assert_eq!(expr_true.expression_value(&vars, &registry), Ok(Value::Int(1)));

    let expr_false = Expression::Cast(
        Box::new(Expression::Constant(Value::Boolean(false))),
        CastType::Int,
        Position::UNKNOWN,
    );
    assert_eq!(expr_false.expression_value(&vars, &registry), Ok(Value::Int(0)));
}

#[test]
fn test_cast_bool_to_string() {
    let vars = Variables::default();
    let registry = test_registry();
    let expr = Expression::Cast(
        Box::new(Expression::Constant(Value::Boolean(true))),
        CastType::Varchar,
        Position::UNKNOWN,
    );
    assert_eq!(
        expr.expression_value(&vars, &registry),
        Ok(Value::String("true".to_string().into()))
    );
}

#[test]
fn test_cast_string_to_bool() {
    let vars = Variables::default();
    let registry = test_registry();
    let expr_true = Expression::Cast(
        Box::new(Expression::Constant(Value::String("true".to_string().into()))),
        CastType::Boolean,
        Position::UNKNOWN,
    );
    assert_eq!(expr_true.expression_value(&vars, &registry), Ok(Value::Boolean(true)));

    let expr_false = Expression::Cast(
        Box::new(Expression::Constant(Value::String("FALSE".to_string().into()))),
        CastType::Boolean,
        Position::UNKNOWN,
    );
    assert_eq!(expr_false.expression_value(&vars, &registry), Ok(Value::Boolean(false)));
}

#[test]
fn test_cast_string_to_bool_invalid() {
    let vars = Variables::default();
    let registry = test_registry();
    let expr = Expression::Cast(
        Box::new(Expression::Constant(Value::String("yes".to_string().into()))),
        CastType::Boolean,
        Position::UNKNOWN,
    );
    assert_eq!(
        expr.expression_value(&vars, &registry),
        Err(ExpressionError::TypeMismatch)
    );
}

#[test]
fn test_cast_null_propagation() {
    let vars = Variables::default();
    let registry = test_registry();
    let expr = Expression::Cast(
        Box::new(Expression::Constant(Value::Null)),
        CastType::Int,
        Position::UNKNOWN,
    );
    assert_eq!(expr.expression_value(&vars, &registry), Ok(Value::Null));
}

#[test]
fn test_cast_missing_propagation() {
    let vars = Variables::default();
    let registry = test_registry();
    let expr = Expression::Cast(
        Box::new(Expression::Constant(Value::Missing)),
        CastType::Varchar,
        Position::UNKNOWN,
    );
    assert_eq!(expr.expression_value(&vars, &registry), Ok(Value::Missing));
}

#[test]
fn test_cast_identity() {
    let vars = Variables::default();
    let registry = test_registry();
    // Casting Int to Int should be identity
    let expr = Expression::Cast(
        Box::new(Expression::Constant(Value::Int(42))),
        CastType::Int,
        Position::UNKNOWN,
    );
    assert_eq!(expr.expression_value(&vars, &registry), Ok(Value::Int(42)));

    // Casting String to Varchar should be identity
    let expr = Expression::Cast(
        Box::new(Expression::Constant(Value::String("hello".to_string().into()))),
        CastType::Varchar,
        Position::UNKNOWN,
    );
    assert_eq!(
        expr.expression_value(&vars, &registry),
        Ok(Value::String("hello".to_string().into()))
    );
}

fn cast_constant(value: Value, kind: CastType) -> ExpressionResult<Value> {
    Expression::Cast(Box::new(Expression::Constant(value)), kind, Position::UNKNOWN)
        .expression_value(&Variables::default(), &test_registry())
}

#[test]
fn cast_to_timestamp_reads_iso_8601_text_with_its_offset_and_nanoseconds() {
    for (text, expected) in [
        ("2026-07-11T00:00:00.137Z", "2026-07-11T00:00:00.137+00:00"),
        (
            "2026-04-07T10:13:47.987654321+05:45",
            "2026-04-07T10:13:47.987654321+05:45",
        ),
        ("2026-04-07 10:13:47-07", "2026-04-07T10:13:47-07:00"),
        ("2026-12-06T10:20:30+0800", "2026-12-06T10:20:30+08:00"),
        ("2026-07-11T00:00:00", "2026-07-11T00:00:00+00:00"),
        ("2026-07-11", "2026-07-11T00:00:00+00:00"),
    ] {
        let expected = chrono::DateTime::parse_from_rfc3339(expected).unwrap();
        let Ok(Value::DateTime(actual)) = cast_constant(Value::String(text.into()), CastType::Timestamp) else {
            panic!("{text:?} should cast to a timestamp");
        };
        assert_eq!(actual, expected, "{text:?}");
        assert_eq!(actual.offset(), expected.offset(), "{text:?}");
        assert_eq!(
            actual.timestamp_subsec_nanos(),
            expected.timestamp_subsec_nanos(),
            "{text:?}"
        );
    }
    let timestamp = Value::DateTime(chrono::DateTime::parse_from_rfc3339("2026-04-07T10:13:47.5+05:45").unwrap());
    assert_eq!(
        cast_constant(timestamp.clone(), CastType::Timestamp),
        Ok(timestamp),
        "a timestamp is its own cast"
    );
    assert_eq!(cast_constant(Value::Null, CastType::Timestamp), Ok(Value::Null));
    assert_eq!(cast_constant(Value::Missing, CastType::Timestamp), Ok(Value::Missing));
}

#[test]
fn cast_to_timestamp_rejects_other_text_and_types_like_every_cast() {
    for value in [
        Value::String("".into()),
        Value::String("garbage".into()),
        Value::String("2026-02-30T00:00:00Z".into()),
        Value::String("2026-07-11T23:59:60Z".into()),
        Value::String("2026-07-11T10:20:30,5Z".into()),
        Value::String(" 2026-07-11T00:00:00Z".into()),
        Value::String("2026-07-11T00:00:00 UTC".into()),
        Value::Int(1_783_728_000),
        Value::Float(OrderedFloat(1.5)),
        Value::Boolean(true),
        Value::Array(vec![Value::String("2026-07-11".into())]),
    ] {
        assert_eq!(
            cast_constant(value.clone(), CastType::Timestamp),
            Err(ExpressionError::TypeMismatch),
            "{value:?}"
        );
    }
}

#[test]
fn test_cast_float_to_string() {
    let vars = Variables::default();
    let registry = test_registry();
    let expr = Expression::Cast(
        Box::new(Expression::Constant(Value::Float(OrderedFloat::from(2.5f64)))),
        CastType::Varchar,
        Position::UNKNOWN,
    );
    assert_eq!(
        expr.expression_value(&vars, &registry),
        Ok(Value::String("2.5".to_string().into()))
    );
}

#[test]
fn test_predicate_pushdown_produces_correct_results() {
    use crate::syntax::ast::{PathExpr, PathSegment};

    let path = std::path::PathBuf::from("data/AWSELB.log");
    if !path.exists() {
        return;
    }
    // Build: SELECT elb_status_code FROM elb WHERE elb_status_code = '200'
    let data_source = Node::DataSource(DataSource::File(path, "elb".to_string(), "it".to_string()), vec![]);
    let formula = Box::new(Formula::Predicate(
        Relation::Equal,
        Box::new(Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(
            "elb_status_code".to_string(),
        )]))),
        Box::new(Expression::Constant(Value::String("200".to_string().into()))),
        Position::UNKNOWN,
    ));
    let filter = Node::Filter(Box::new(data_source), formula);
    let select = Node::Map(
        vec![Named::Expression(
            Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(
                "elb_status_code".to_string(),
            )])),
            Some("elb_status_code".to_string()),
        )],
        Box::new(filter),
    );

    let vars = Variables::default();
    let registry = test_registry();
    let mut stream = select.get(vars, registry, 0).expect("should create stream");
    let mut count = 0;
    while let Some(record) = stream.next().unwrap() {
        let tuples = record.to_tuples();
        for (key, value) in &tuples {
            if key == "elb_status_code" {
                assert_eq!(
                    value,
                    &Value::String("200".to_string().into()),
                    "all filtered rows should have status 200"
                );
            }
        }
        count += 1;
    }
    assert!(count > 0, "should have at least one matching record");
}

#[test]
fn test_batch_groupby_through_node_get() {
    let path = std::path::PathBuf::from("data/AWSELB.log");
    if !path.exists() {
        return;
    }

    let registry = test_registry();

    // SELECT elb_status_code, count(*) FROM elb GROUP BY elb_status_code
    let ds = Node::DataSource(DataSource::File(path, "elb".to_string(), "elb".to_string()), vec![]);
    let groupby = Node::GroupBy(
        vec![PathExpr::new(vec![PathSegment::AttrName(
            "elb_status_code".to_string(),
        )])],
        vec![NamedAggregate::new(
            Aggregate::Count(CountAggregate::new(), Named::Star),
            Some("cnt".to_string()),
        )],
        Box::new(ds),
    );
    let map = Node::Map(
        vec![
            Named::Expression(
                Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(
                    "elb_status_code".to_string(),
                )])),
                None,
            ),
            Named::Expression(
                Expression::Variable(PathExpr::new(vec![PathSegment::AttrName("cnt".to_string())])),
                None,
            ),
        ],
        Box::new(groupby),
    );

    let mut stream = map.get(Variables::new(), registry, 0).unwrap();
    let mut total_rows = 0;
    while let Some(record) = stream.next().unwrap() {
        let vars = record.to_variables();
        assert!(vars.contains_key("elb_status_code"));
        assert!(vars.contains_key("cnt"));
        total_rows += 1;
    }
    assert!(total_rows > 0);
}

#[test]
fn test_detect_time_bucket_groupby_pattern() {
    let ts_path = PathExpr::new(vec![PathSegment::AttrName("timestamp".to_string())]);
    let time_bucket_expr = Expression::Function(
        "time_bucket".to_string(),
        vec![
            Named::Expression(
                Expression::Constant(Value::String("5 minutes".to_string().into())),
                None,
            ),
            Named::Expression(Expression::Variable(ts_path), None),
        ],
        Position::UNKNOWN,
    );
    let map_named = vec![Named::Expression(time_bucket_expr, Some("bucket".to_string()))];
    let ds = Node::DataSource(
        DataSource::File(std::path::PathBuf::from("test.log"), "elb".to_string(), String::new()),
        vec![],
    );
    let map_node = Node::Map(map_named, Box::new(ds));
    let group_key = PathExpr::new(vec![PathSegment::AttrName("bucket".to_string())]);

    let result = Node::detect_time_bucket_groupby(&[group_key], &map_node, &Variables::new());
    assert!(result.is_some());
    let params = result.unwrap();
    assert_eq!(params.timestamp_column, "timestamp");
    assert_eq!(params.bucket_interval, "5 minutes");
    assert_eq!(params.bucket_alias, "bucket");
}

#[test]
fn test_detect_time_bucket_groupby_rejects_multiple_keys() {
    let key1 = PathExpr::new(vec![PathSegment::AttrName("bucket".to_string())]);
    let key2 = PathExpr::new(vec![PathSegment::AttrName("status".to_string())]);
    let ds = Node::DataSource(
        DataSource::File(std::path::PathBuf::from("test.log"), "elb".to_string(), String::new()),
        vec![],
    );
    let map_node = Node::Map(vec![], Box::new(ds));
    let result = Node::detect_time_bucket_groupby(&[key1, key2], &map_node, &Variables::new());
    assert!(result.is_none());
}

#[test]
fn test_detect_time_bucket_groupby_rejects_jsonl() {
    let ts_path = PathExpr::new(vec![PathSegment::AttrName("timestamp".to_string())]);
    let time_bucket_expr = Expression::Function(
        "time_bucket".to_string(),
        vec![
            Named::Expression(
                Expression::Constant(Value::String("5 minutes".to_string().into())),
                None,
            ),
            Named::Expression(Expression::Variable(ts_path), None),
        ],
        Position::UNKNOWN,
    );
    let map_named = vec![Named::Expression(time_bucket_expr, Some("bucket".to_string()))];
    let ds = Node::DataSource(
        DataSource::File(
            std::path::PathBuf::from("test.json"),
            "jsonl".to_string(),
            String::new(),
        ),
        vec![],
    );
    let map_node = Node::Map(map_named, Box::new(ds));
    let group_key = PathExpr::new(vec![PathSegment::AttrName("bucket".to_string())]);

    let result = Node::detect_time_bucket_groupby(&[group_key], &map_node, &Variables::new());
    assert!(result.is_none());
}
