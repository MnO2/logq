use super::*;
use crate::common::types::{Value, Variables};
use crate::execution::stream::{Record, RecordStream};
use crate::execution::types::{self, Expression, Named};
use crate::syntax::ast;
use std::collections::VecDeque;
use std::sync::Arc;

#[test]
fn test_limit_stream() {
    let mut variables: Variables = Variables::default();
    variables.insert("const".to_string(), Value::String("example.com".to_string().into()));

    let mut records = VecDeque::new();
    records.push_back(Record::new(
        &["host".to_string(), "port".to_string()],
        vec![Value::String("example01.com".to_string().into()), Value::Int(8000)],
    ));
    records.push_back(Record::new(
        &["host".to_string(), "port".to_string()],
        vec![Value::String("example.com".to_string().into()), Value::Int(8001)],
    ));
    records.push_back(Record::new(
        &["host".to_string(), "port".to_string()],
        vec![Value::String("example01.com".to_string().into()), Value::Int(8002)],
    ));
    let stream = Box::new(InMemoryStream::new(records));

    let mut limit_stream = LimitStream::new(1, stream);

    let mut result = Vec::new();
    while let Some(n) = limit_stream.next().unwrap() {
        result.push(n);
    }

    let expected = vec![Record::new(
        &["host".to_string(), "port".to_string()],
        vec![Value::String("example01.com".to_string().into()), Value::Int(8000)],
    )];

    assert_eq!(expected, result);
}

#[test]
fn test_filter_stream() {
    let path_expr_host = ast::PathExpr::new(vec![ast::PathSegment::AttrName("host".to_string())]);
    let path_expr_const = ast::PathExpr::new(vec![ast::PathSegment::AttrName("const".to_string())]);

    let left = Box::new(types::Expression::Variable(path_expr_host));
    let right = Box::new(types::Expression::Variable(path_expr_const));
    let rel = types::Relation::Equal;
    let predicate = types::Formula::Predicate(rel, left, right);

    let mut variables: Variables = Variables::default();
    variables.insert("const".to_string(), Value::String("example.com".to_string().into()));

    let mut records = VecDeque::new();
    records.push_back(Record::new(
        &["host".to_string(), "port".to_string()],
        vec![Value::String("example01.com".to_string().into()), Value::Int(8000)],
    ));
    records.push_back(Record::new(
        &["host".to_string(), "port".to_string()],
        vec![Value::String("example.com".to_string().into()), Value::Int(8001)],
    ));
    records.push_back(Record::new(
        &["host".to_string(), "port".to_string()],
        vec![Value::String("example01.com".to_string().into()), Value::Int(8002)],
    ));
    let stream = Box::new(InMemoryStream::new(records));

    let registry = Arc::new(crate::functions::register_all().unwrap());
    let mut filtered_stream = FilterStream::new(predicate, variables, stream, registry);

    let mut result = Vec::new();
    while let Some(n) = filtered_stream.next().unwrap() {
        result.push(n);
    }

    let expected = vec![Record::new(
        &["host".to_string(), "port".to_string()],
        vec![Value::String("example.com".to_string().into()), Value::Int(8001)],
    )];

    assert_eq!(expected, result);
}

#[test]
fn test_map_stream_with_star() {
    let named_list = vec![Named::Star];

    let mut variables: Variables = Variables::default();
    variables.insert("const".to_string(), Value::String("example.com".to_string().into()));

    let mut records = VecDeque::new();
    records.push_back(Record::new(
        &["host".to_string(), "port".to_string()],
        vec![Value::String("example01.com".to_string().into()), Value::Int(8000)],
    ));
    records.push_back(Record::new(
        &["host".to_string(), "port".to_string()],
        vec![Value::String("example.com".to_string().into()), Value::Int(8001)],
    ));
    records.push_back(Record::new(
        &["host".to_string(), "port".to_string()],
        vec![Value::String("example01.com".to_string().into()), Value::Int(8002)],
    ));
    let stream = Box::new(InMemoryStream::new(records));

    let registry = Arc::new(crate::functions::register_all().unwrap());
    let mut filtered_stream = MapStream::new(named_list, variables, stream, registry);

    let mut result = Vec::new();
    while let Some(n) = filtered_stream.next().unwrap() {
        result.push(n);
    }

    let expected = vec![
        Record::new(
            &["host".to_string(), "port".to_string()],
            vec![Value::String("example01.com".to_string().into()), Value::Int(8000)],
        ),
        Record::new(
            &["host".to_string(), "port".to_string()],
            vec![Value::String("example.com".to_string().into()), Value::Int(8001)],
        ),
        Record::new(
            &["host".to_string(), "port".to_string()],
            vec![Value::String("example01.com".to_string().into()), Value::Int(8002)],
        ),
    ];

    assert_eq!(expected, result);
}

#[test]
fn test_map_stream_with_names() {
    let path_expr_port = ast::PathExpr::new(vec![ast::PathSegment::AttrName("port".to_string())]);
    let named_list = vec![Named::Expression(
        Expression::Variable(path_expr_port),
        Some("port".to_string()),
    )];

    let mut variables: Variables = Variables::default();
    variables.insert("const".to_string(), Value::String("example.com".to_string().into()));

    let mut records = VecDeque::new();
    records.push_back(Record::new(
        &["host".to_string(), "port".to_string()],
        vec![Value::String("example01.com".to_string().into()), Value::Int(8000)],
    ));
    records.push_back(Record::new(
        &["host".to_string(), "port".to_string()],
        vec![Value::String("example.com".to_string().into()), Value::Int(8001)],
    ));
    records.push_back(Record::new(
        &["host".to_string(), "port".to_string()],
        vec![Value::String("example01.com".to_string().into()), Value::Int(8002)],
    ));
    let stream = Box::new(InMemoryStream::new(records));

    let registry = Arc::new(crate::functions::register_all().unwrap());
    let mut filtered_stream = MapStream::new(named_list, variables, stream, registry);

    let mut result = Vec::new();
    while let Some(n) = filtered_stream.next().unwrap() {
        result.push(n);
    }

    let expected = vec![
        Record::new(&["port".to_string()], vec![Value::Int(8000)]),
        Record::new(&["port".to_string()], vec![Value::Int(8001)]),
        Record::new(&["port".to_string()], vec![Value::Int(8002)]),
    ];

    assert_eq!(expected, result);
}

#[test]
fn test_distinct_stream() {
    let mut records = VecDeque::new();
    records.push_back(Record::new(
        &["host".to_string(), "port".to_string()],
        vec![Value::String("example.com".to_string().into()), Value::Int(8000)],
    ));
    records.push_back(Record::new(
        &["host".to_string(), "port".to_string()],
        vec![Value::String("example.com".to_string().into()), Value::Int(8000)],
    ));
    records.push_back(Record::new(
        &["host".to_string(), "port".to_string()],
        vec![Value::String("other.com".to_string().into()), Value::Int(8001)],
    ));
    records.push_back(Record::new(
        &["host".to_string(), "port".to_string()],
        vec![Value::String("example.com".to_string().into()), Value::Int(8000)],
    ));
    let stream = Box::new(InMemoryStream::new(records));

    let mut distinct_stream = DistinctStream::new(stream, None);

    let mut result = Vec::new();
    while let Some(n) = distinct_stream.next().unwrap() {
        result.push(n);
    }

    let expected = vec![
        Record::new(
            &["host".to_string(), "port".to_string()],
            vec![Value::String("example.com".to_string().into()), Value::Int(8000)],
        ),
        Record::new(
            &["host".to_string(), "port".to_string()],
            vec![Value::String("other.com".to_string().into()), Value::Int(8001)],
        ),
    ];

    assert_eq!(expected, result);
}

#[test]
fn test_distinct_stream_all_unique() {
    let mut records = VecDeque::new();
    records.push_back(Record::new(&["a".to_string()], vec![Value::Int(1)]));
    records.push_back(Record::new(&["a".to_string()], vec![Value::Int(2)]));
    records.push_back(Record::new(&["a".to_string()], vec![Value::Int(3)]));
    let stream = Box::new(InMemoryStream::new(records));

    let mut distinct_stream = DistinctStream::new(stream, None);

    let mut result = Vec::new();
    while let Some(n) = distinct_stream.next().unwrap() {
        result.push(n);
    }

    assert_eq!(3, result.len());
}

#[test]
fn test_distinct_stream_empty() {
    let records = VecDeque::new();
    let stream = Box::new(InMemoryStream::new(records));

    let mut distinct_stream = DistinctStream::new(stream, None);

    let result = distinct_stream.next().unwrap();
    assert_eq!(None, result);
}

#[test]
fn test_record_merge() {
    let left = Record::new(&["a".to_string(), "b".to_string()], vec![Value::Int(1), Value::Int(2)]);
    let right = Record::new(&["c".to_string(), "d".to_string()], vec![Value::Int(3), Value::Int(4)]);

    let merged = left.merge(&right);
    let expected = Record::new(
        &["a".to_string(), "b".to_string(), "c".to_string(), "d".to_string()],
        vec![Value::Int(1), Value::Int(2), Value::Int(3), Value::Int(4)],
    );

    assert_eq!(expected, merged);
}

#[test]
fn test_record_merge_overlapping_keys() {
    // When keys overlap, the right record's values should take precedence
    let left = Record::new(&["a".to_string(), "b".to_string()], vec![Value::Int(1), Value::Int(2)]);
    let right = Record::new(&["b".to_string(), "c".to_string()], vec![Value::Int(99), Value::Int(3)]);

    let merged = left.merge(&right);
    // b should be overwritten with 99
    let path_b = ast::PathExpr::new(vec![ast::PathSegment::AttrName("b".to_string())]);
    assert_eq!(Value::Int(99), merged.get(&path_b));
}

#[test]
fn test_groupby_count_skips_null() {
    // count(a) should not count null values
    let path_expr_a = ast::PathExpr::new(vec![ast::PathSegment::AttrName("a".to_string())]);
    let mut records = VecDeque::new();
    records.push_back(Record::new(&["a".to_string()], vec![Value::Int(1)]));
    records.push_back(Record::new(&["a".to_string()], vec![Value::Null]));
    records.push_back(Record::new(&["a".to_string()], vec![Value::Int(3)]));
    let stream = Box::new(InMemoryStream::new(records));
    let registry = Arc::new(crate::functions::register_all().unwrap());

    let aggregates = vec![types::NamedAggregate::new(
        types::Aggregate::Count(
            types::CountAggregate::new(),
            types::Named::Expression(types::Expression::Variable(path_expr_a), Some("a".to_string())),
        ),
        Some("cnt".to_string()),
    )];

    let mut stream = GroupByStream::new(vec![], Variables::default(), aggregates, stream, registry, None);

    let record = stream.next().unwrap().unwrap();
    assert_eq!(record.to_variables()["cnt"], Value::Int(2));
    assert!(stream.next().unwrap().is_none());
}

#[test]
fn test_groupby_count_star_counts_all() {
    let mut records = VecDeque::new();
    records.push_back(Record::new(&["a".to_string()], vec![Value::Int(1)]));
    records.push_back(Record::new(&["a".to_string()], vec![Value::Null]));
    records.push_back(Record::new(&["a".to_string()], vec![Value::Int(3)]));
    let stream = Box::new(InMemoryStream::new(records));
    let registry = Arc::new(crate::functions::register_all().unwrap());

    let aggregates = vec![types::NamedAggregate::new(
        types::Aggregate::Count(types::CountAggregate::new(), types::Named::Star),
        Some("cnt".to_string()),
    )];

    let mut stream = GroupByStream::new(vec![], Variables::default(), aggregates, stream, registry, None);

    let record = stream.next().unwrap().unwrap();
    assert_eq!(record.to_variables()["cnt"], Value::Int(3));
    assert!(stream.next().unwrap().is_none());
}

#[test]
fn test_record_get_field_value() {
    let mut vars = Variables::default();
    vars.insert("status".to_string(), Value::Int(200));
    vars.insert("host".to_string(), Value::String("example.com".to_string().into()));
    let record = Record::new_with_variables(vars);

    assert_eq!(record.get_field_value("status"), Some(&Value::Int(200)));
    assert_eq!(
        record.get_field_value("host"),
        Some(&Value::String("example.com".to_string().into()))
    );
    assert_eq!(record.get_field_value("missing"), None);
}

#[test]
fn test_groupby_empty_global_aggregate() {
    // SELECT count(*), sum(a) FROM empty_table should return one row: (0, NULL)
    let path_expr_a = ast::PathExpr::new(vec![ast::PathSegment::AttrName("a".to_string())]);
    let records = VecDeque::new();
    let stream = Box::new(InMemoryStream::new(records));
    let registry = Arc::new(crate::functions::register_all().unwrap());

    let aggregates = vec![
        types::NamedAggregate::new(
            types::Aggregate::Count(types::CountAggregate::new(), types::Named::Star),
            Some("cnt".to_string()),
        ),
        types::NamedAggregate::new(
            types::Aggregate::Sum(
                types::SumAggregate::new(),
                types::Named::Expression(types::Expression::Variable(path_expr_a), Some("a".to_string())),
            ),
            Some("total".to_string()),
        ),
    ];

    let mut stream = GroupByStream::new(vec![], Variables::default(), aggregates, stream, registry, None);

    let record = stream.next().unwrap().unwrap();
    assert_eq!(record.to_variables()["cnt"], Value::Int(0));
    assert_eq!(record.to_variables()["total"], Value::Null);
    assert!(stream.next().unwrap().is_none());
}

#[test]
fn test_join_key_single_int_hash_eq() {
    let k1 = JoinKey::SingleInt(42);
    let k2 = JoinKey::SingleInt(42);
    let k3 = JoinKey::SingleInt(99);
    assert_eq!(k1, k2);
    assert_ne!(k1, k3);

    // Verify equal keys produce equal hashes
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    let mut h1 = DefaultHasher::new();
    let mut h2 = DefaultHasher::new();
    k1.hash(&mut h1);
    k2.hash(&mut h2);
    assert_eq!(h1.finish(), h2.finish());
}

#[test]
fn test_join_key_single_string_hash_eq() {
    let k1 = JoinKey::SingleString("hello".to_string());
    let k2 = JoinKey::SingleString("hello".to_string());
    let k3 = JoinKey::SingleString("world".to_string());
    assert_eq!(k1, k2);
    assert_ne!(k1, k3);
}

#[test]
fn test_join_key_no_cross_variant_collision() {
    let k_int = JoinKey::SingleInt(42);
    let k_comp = JoinKey::Composite(vec![Value::Int(42)]);
    assert_ne!(k_int, k_comp);
}

#[test]
fn test_extract_key_single_int() {
    let mut vars = Variables::default();
    vars.insert("id".to_string(), Value::Int(42));
    let record = Record::new_with_variables(vars);
    let key = extract_key(&record, &[path("id")]);
    assert_eq!(key, JoinKey::SingleInt(42));
}

#[test]
fn test_extract_key_single_string() {
    let mut vars = Variables::default();
    vars.insert("name".to_string(), Value::String("alice".to_string().into()));
    let record = Record::new_with_variables(vars);
    let key = extract_key(&record, &[path("name")]);
    assert_eq!(key, JoinKey::SingleString("alice".to_string()));
}

#[test]
fn test_extract_key_null_returns_composite() {
    let mut vars = Variables::default();
    vars.insert("id".to_string(), Value::Null);
    let record = Record::new_with_variables(vars);
    let key = extract_key(&record, &[path("id")]);
    assert!(matches!(key, JoinKey::Composite(_)));
}

#[test]
fn test_extract_key_multi_column() {
    let mut vars = Variables::default();
    vars.insert("a".to_string(), Value::Int(1));
    vars.insert("b".to_string(), Value::String("x".to_string().into()));
    let record = Record::new_with_variables(vars);
    let key = extract_key(&record, &[path("a"), path("b")]);
    assert_eq!(
        key,
        JoinKey::Composite(vec![Value::Int(1), Value::String("x".to_string().into())])
    );
}

#[test]
fn test_extract_key_missing_field() {
    let vars = Variables::default();
    let record = Record::new_with_variables(vars);
    let key = extract_key(&record, &[path("nonexistent")]);
    assert_eq!(key, JoinKey::Composite(vec![Value::Missing]));
}

fn path(name: &str) -> ast::PathExpr {
    ast::PathExpr::new(vec![ast::PathSegment::AttrName(name.to_string())])
}

fn record_from_pairs(pairs: Vec<(&str, Value)>) -> Record {
    let mut vars = Variables::default();
    for (k, v) in pairs {
        vars.insert(k.to_string(), v);
    }
    Record::new_with_variables(vars)
}

fn in_memory_stream(records: Vec<Record>) -> Box<InMemoryStream> {
    Box::new(InMemoryStream::new(records.into_iter().collect()))
}

#[test]
fn test_hash_join_inner_basic() {
    let left_records = vec![
        record_from_pairs(vec![("id", Value::Int(1)), ("x", Value::String("a".into()))]),
        record_from_pairs(vec![("id", Value::Int(2)), ("x", Value::String("b".into()))]),
    ];
    let right_records = vec![
        record_from_pairs(vec![("id", Value::Int(1)), ("y", Value::String("c".into()))]),
        record_from_pairs(vec![("id", Value::Int(3)), ("y", Value::String("d".into()))]),
    ];
    let registry = Arc::new(crate::functions::registry::FunctionRegistry::new());
    let mut join = HashJoinStream::new(
        in_memory_stream(left_records),
        in_memory_stream(right_records),
        RowHashJoinSpec {
            left_key_fields: vec![path("id")],
            right_key_fields: vec![path("id")],
            residual: None,
            join_type: types::LogicalJoinType::Inner,
        },
        512 * 1024 * 1024,
        registry,
    );
    let mut results = Vec::new();
    while let Some(r) = join.next().unwrap() {
        results.push(r);
    }
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].get_field_value("x"), Some(&Value::String("a".into())));
    assert_eq!(results[0].get_field_value("y"), Some(&Value::String("c".into())));
}

#[test]
fn test_hash_join_left_with_null_padding() {
    let left_records = vec![
        record_from_pairs(vec![("id", Value::Int(1)), ("x", Value::String("a".into()))]),
        record_from_pairs(vec![("id", Value::Int(2)), ("x", Value::String("b".into()))]),
    ];
    let right_records = vec![record_from_pairs(vec![
        ("id", Value::Int(1)),
        ("y", Value::String("c".into())),
    ])];
    let registry = Arc::new(crate::functions::registry::FunctionRegistry::new());
    let mut join = HashJoinStream::new(
        in_memory_stream(left_records),
        in_memory_stream(right_records),
        RowHashJoinSpec {
            left_key_fields: vec![path("id")],
            right_key_fields: vec![path("id")],
            residual: None,
            join_type: types::LogicalJoinType::Left,
        },
        512 * 1024 * 1024,
        registry,
    );
    let mut results = Vec::new();
    while let Some(r) = join.next().unwrap() {
        results.push(r);
    }
    assert_eq!(results.len(), 2);
    // First row matched
    assert_eq!(results[0].get_field_value("y"), Some(&Value::String("c".into())));
    // Second row: NULL-padded right side
    assert_eq!(results[1].get_field_value("y"), Some(&Value::Null));
}

#[test]
fn test_hash_join_null_keys_no_match() {
    let left = vec![record_from_pairs(vec![("id", Value::Null)])];
    let right = vec![record_from_pairs(vec![("id", Value::Null), ("y", Value::Int(1))])];
    let registry = Arc::new(crate::functions::registry::FunctionRegistry::new());
    let mut join = HashJoinStream::new(
        in_memory_stream(left),
        in_memory_stream(right),
        RowHashJoinSpec {
            left_key_fields: vec![path("id")],
            right_key_fields: vec![path("id")],
            residual: None,
            join_type: types::LogicalJoinType::Inner,
        },
        512 * 1024 * 1024,
        registry,
    );
    let result = join.next().unwrap();
    assert!(result.is_none());
}

#[test]
fn test_hash_join_many_to_many() {
    let left = vec![
        record_from_pairs(vec![("id", Value::Int(1)), ("x", Value::String("a".into()))]),
        record_from_pairs(vec![("id", Value::Int(1)), ("x", Value::String("b".into()))]),
    ];
    let right = vec![
        record_from_pairs(vec![("id", Value::Int(1)), ("y", Value::String("c".into()))]),
        record_from_pairs(vec![("id", Value::Int(1)), ("y", Value::String("d".into()))]),
    ];
    let registry = Arc::new(crate::functions::registry::FunctionRegistry::new());
    let mut join = HashJoinStream::new(
        in_memory_stream(left),
        in_memory_stream(right),
        RowHashJoinSpec {
            left_key_fields: vec![path("id")],
            right_key_fields: vec![path("id")],
            residual: None,
            join_type: types::LogicalJoinType::Inner,
        },
        512 * 1024 * 1024,
        registry,
    );
    let mut results = Vec::new();
    while let Some(r) = join.next().unwrap() {
        results.push(r);
    }
    // 2 left x 2 right = 4 matches
    assert_eq!(results.len(), 4);
}

#[test]
fn test_hash_join_empty_right() {
    let left = vec![record_from_pairs(vec![
        ("id", Value::Int(1)),
        ("x", Value::String("a".into())),
    ])];
    let right: Vec<Record> = vec![];
    let registry = Arc::new(crate::functions::registry::FunctionRegistry::new());
    // INNER JOIN with empty right → 0 results
    let mut join = HashJoinStream::new(
        in_memory_stream(left.clone()),
        in_memory_stream(right.clone()),
        RowHashJoinSpec {
            left_key_fields: vec![path("id")],
            right_key_fields: vec![path("id")],
            residual: None,
            join_type: types::LogicalJoinType::Inner,
        },
        512 * 1024 * 1024,
        registry.clone(),
    );
    assert!(join.next().unwrap().is_none());

    // LEFT JOIN with empty right → left row with no right field names (no padding possible)
    let mut join = HashJoinStream::new(
        in_memory_stream(left),
        in_memory_stream(right),
        RowHashJoinSpec {
            left_key_fields: vec![path("id")],
            right_key_fields: vec![path("id")],
            residual: None,
            join_type: types::LogicalJoinType::Left,
        },
        512 * 1024 * 1024,
        registry,
    );
    let result = join.next().unwrap();
    assert!(result.is_some());
    let r = result.unwrap();
    assert_eq!(r.get_field_value("x"), Some(&Value::String("a".into())));
}

#[test]
fn test_hash_join_string_keys() {
    let left = vec![
        record_from_pairs(vec![("name", Value::String("alice".into())), ("v", Value::Int(1))]),
        record_from_pairs(vec![("name", Value::String("bob".into())), ("v", Value::Int(2))]),
    ];
    let right = vec![record_from_pairs(vec![
        ("name", Value::String("alice".into())),
        ("w", Value::Int(10)),
    ])];
    let registry = Arc::new(crate::functions::registry::FunctionRegistry::new());
    let mut join = HashJoinStream::new(
        in_memory_stream(left),
        in_memory_stream(right),
        RowHashJoinSpec {
            left_key_fields: vec![path("name")],
            right_key_fields: vec![path("name")],
            residual: None,
            join_type: types::LogicalJoinType::Inner,
        },
        512 * 1024 * 1024,
        registry,
    );
    let mut results = Vec::new();
    while let Some(r) = join.next().unwrap() {
        results.push(r);
    }
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].get_field_value("v"), Some(&Value::Int(1)));
    assert_eq!(results[0].get_field_value("w"), Some(&Value::Int(10)));
}

struct FallibleRecordStream {
    items: std::collections::VecDeque<StreamResult<Record>>,
}

impl RecordStream for FallibleRecordStream {
    fn next(&mut self) -> StreamResult<Option<Record>> {
        match self.items.pop_front() {
            Some(item) => item.map(Some),
            None => Ok(None),
        }
    }
    fn close(&self) {}
}

#[test]
fn test_row_grace_hash_join_skew_upstream_errors_and_post_error_exhaustion() {
    use crate::execution::types::{Expression, Formula, Relation, StreamError};

    let registry = Arc::new(crate::functions::register_all().unwrap());
    let pad = "p".repeat(1200);

    // 1. Single-key skew: every right row has k=1 and exceeds 128 KiB budget -> fails cleanly with
    //    MemoryBudgetExceeded without hanging or thrashing repartitioning.
    let skew_left = vec![record_from_pairs(vec![("k", Value::Int(1)), ("lid", Value::Int(0))])];
    let skew_right: Vec<Record> = (0..180)
        .map(|i| {
            record_from_pairs(vec![
                ("k", Value::Int(1)),
                ("rid", Value::Int(i)),
                ("pad", Value::String(pad.clone().into())),
            ])
        })
        .collect();
    let mut skew_join = HashJoinStream::new(
        in_memory_stream(skew_left),
        in_memory_stream(skew_right),
        RowHashJoinSpec {
            left_key_fields: vec![path("k")],
            right_key_fields: vec![path("k")],
            residual: None,
            join_type: types::LogicalJoinType::Inner,
        },
        128 * 1024,
        registry.clone(),
    );
    assert!(matches!(skew_join.next(), Err(StreamError::MemoryBudgetExceeded)));

    // 2. Upstream left MemoryBudgetExceeded fails immediately (not deferred behind earlier rows).
    let right_multi: Vec<Record> = (0..180)
        .map(|i| {
            record_from_pairs(vec![
                ("k", Value::Int(i)),
                ("y", Value::Int(5)),
                ("pad", Value::String(pad.clone().into())),
            ])
        })
        .collect();
    let mut mem_err_left = std::collections::VecDeque::new();
    mem_err_left.push_back(Ok(record_from_pairs(vec![("k", Value::Int(0)), ("x", Value::Int(10))])));
    mem_err_left.push_back(Err(StreamError::MemoryBudgetExceeded));
    let mut mem_join = HashJoinStream::new(
        Box::new(FallibleRecordStream { items: mem_err_left }),
        in_memory_stream(right_multi.clone()),
        RowHashJoinSpec {
            left_key_fields: vec![path("k")],
            right_key_fields: vec![path("k")],
            residual: None,
            join_type: types::LogicalJoinType::Inner,
        },
        128 * 1024,
        registry.clone(),
    );
    assert!(matches!(mem_join.next(), Err(StreamError::MemoryBudgetExceeded)));

    // 3. Cross-partition residual error precedence + clean exhaustion after error:
    //    left seq 0 (k=1) succeeds; seq 1 (k=2) fails residual (`x > y` with string x);
    //    seq 2 (k=3) would succeed; upstream fails at seq 3 with General error.
    //    Expected: emit seq 0, then return residual error (seq 1 < seq 3), then Ok(None) forever.
    let residual = Formula::Predicate(
        Relation::MoreThan,
        Box::new(Expression::Variable(path("x"))),
        Box::new(Expression::Variable(path("y"))),
    );
    let mut err_left = std::collections::VecDeque::new();
    err_left.push_back(Ok(record_from_pairs(vec![("k", Value::Int(1)), ("x", Value::Int(10))])));
    err_left.push_back(Ok(record_from_pairs(vec![
        ("k", Value::Int(2)),
        ("x", Value::String("bad".into())),
    ])));
    err_left.push_back(Ok(record_from_pairs(vec![("k", Value::Int(3)), ("x", Value::Int(20))])));
    err_left.push_back(Err(StreamError::General("late upstream error".to_string())));

    let mut join = HashJoinStream::new(
        Box::new(FallibleRecordStream { items: err_left }),
        in_memory_stream(right_multi),
        RowHashJoinSpec {
            left_key_fields: vec![path("k")],
            right_key_fields: vec![path("k")],
            residual: Some(residual),
            join_type: types::LogicalJoinType::Left,
        },
        128 * 1024,
        registry,
    );
    let first = join.next().unwrap().expect("seq 0 should emit before seq 1 error");
    assert_eq!(first.get_field_value("k"), Some(&Value::Int(1)));
    let err = join
        .next()
        .expect_err("seq 1 residual error should precede seq 3 upstream error");
    assert!(
        matches!(err, StreamError::Evaluate(_)),
        "expected residual Evaluate error, got {err:?}"
    );
    assert!(
        join.next().unwrap().is_none(),
        "subsequent next() after draining error must return Ok(None) cleanly"
    );
}
