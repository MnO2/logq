use super::*;
use crate::common::position::Position;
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
    let predicate = types::Formula::Predicate(rel, left, right, Position::UNKNOWN);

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
        Position::UNKNOWN,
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

#[test]
fn memory_tracker_releases_to_zero_on_drop_and_error_across_row_operators() {
    use crate::execution::memory::MemoryTracker;
    use crate::execution::prefix_sort::BoundedTopN;
    use crate::execution::stream::{
        CrossJoinStream, DistinctStream, ExceptStream, GroupByStream, IntersectStream, LeftJoinStream,
        build_setop_right_set,
    };
    use crate::execution::types::{Aggregate, CountAggregate, Formula, Named, NamedAggregate, Ordering, StreamError};
    use std::io::Write;

    let registry = Arc::new(crate::functions::register_all().unwrap());
    let dir = tempfile::tempdir().unwrap();
    let jsonl = dir.path().join("r.jsonl");
    {
        let mut f = std::fs::File::create(&jsonl).unwrap();
        for i in 0..20 {
            writeln!(f, r#"{{"k":{i},"v":"payload-{i:04}"}}"#).unwrap();
        }
    }
    let right_node = types::Node::DataSource(
        common::types::DataSource::File(jsonl.clone(), "jsonl".to_string(), "r".to_string()),
        vec![],
    );

    // 1. CrossJoinStream releases on drop and on OOM error.
    let tracker = MemoryTracker::new(Some(64 * 1024));
    {
        let mut cj = CrossJoinStream::new_with_memory_tracker(
            in_memory_stream(vec![record_from_pairs(vec![("a", Value::Int(1))])]),
            right_node.clone(),
            common::types::Variables::default(),
            registry.clone(),
            1,
            tracker.clone(),
        );
        assert!(cj.next().unwrap().is_some());
        assert!(tracker.used() > 0);
    }
    assert_eq!(tracker.used(), 0, "CrossJoinStream leaked memory on drop");

    let tiny = MemoryTracker::new(Some(256));
    {
        let mut cj = CrossJoinStream::new_with_memory_tracker(
            in_memory_stream(vec![record_from_pairs(vec![("a", Value::Int(1))])]),
            right_node.clone(),
            common::types::Variables::default(),
            registry.clone(),
            1,
            tiny.clone(),
        );
        assert!(matches!(cj.next(), Err(StreamError::MemoryBudgetExceeded)));
    }
    assert_eq!(tiny.used(), 0, "CrossJoinStream leaked memory on OOM");

    // 2. LeftJoinStream & FullJoinStream release on drop.
    let tracker = MemoryTracker::new(Some(64 * 1024));
    {
        let mut lj = LeftJoinStream::new_full_with_memory_tracker(
            in_memory_stream(vec![record_from_pairs(vec![("a", Value::Int(1))])]),
            right_node.clone(),
            common::types::Variables::default(),
            Formula::Constant(true),
            registry.clone(),
            1,
            tracker.clone(),
        );
        assert!(lj.next().unwrap().is_some());
        assert!(tracker.used() > 0);
    }
    assert_eq!(tracker.used(), 0, "LeftJoinStream/Full leaked memory on drop");

    // 3. GroupByStream releases on EOF and early drop.
    let tracker = MemoryTracker::new(Some(64 * 1024));
    {
        let rows: Vec<Record> = (0..10)
            .map(|i| record_from_pairs(vec![("k", Value::Int(i)), ("v", Value::Int(i))]))
            .collect();
        let mut gb = GroupByStream::new_with_memory_tracker(
            vec![path("k")],
            common::types::Variables::default(),
            vec![NamedAggregate::new(
                Aggregate::Count(CountAggregate::new(), Named::Star),
                Some("c".into()),
            )],
            in_memory_stream(rows),
            registry.clone(),
            tracker.clone(),
        );
        assert!(gb.next().unwrap().is_some());
        assert!(tracker.used() > 0);
        // Drain to EOF
        while gb.next().unwrap().is_some() {}
        assert_eq!(tracker.used(), 0, "GroupByStream should release memory at EOF");
    }
    assert_eq!(tracker.used(), 0);

    // 4. IntersectStream & ExceptStream release right-bag reservation on drop.
    let tracker = MemoryTracker::new(Some(64 * 1024));
    {
        let right_rows: Vec<Record> = (0..10).map(|i| record_from_pairs(vec![("k", Value::Int(i))])).collect();
        let right_bag = build_setop_right_set(in_memory_stream(right_rows), &tracker).unwrap();
        assert!(tracker.used() > 0);
        let mut inter = IntersectStream::from_right_set(
            in_memory_stream(vec![record_from_pairs(vec![("k", Value::Int(1))])]),
            right_bag,
            false,
            crate::common::types::SetOpAlignment::ExactNames,
            tracker.clone(),
        );
        assert!(inter.next().unwrap().is_some());
    }
    assert_eq!(tracker.used(), 0, "IntersectStream leaked memory on drop");

    let tracker = MemoryTracker::new(Some(64 * 1024));
    {
        let right_rows: Vec<Record> = (0..10).map(|i| record_from_pairs(vec![("k", Value::Int(i))])).collect();
        let right_bag = build_setop_right_set(in_memory_stream(right_rows), &tracker).unwrap();
        let mut exc = ExceptStream::from_right_set(
            in_memory_stream(vec![record_from_pairs(vec![("k", Value::Int(99))])]),
            right_bag,
            false,
            crate::common::types::SetOpAlignment::ExactNames,
            tracker.clone(),
        );
        assert!(exc.next().unwrap().is_some());
    }
    assert_eq!(tracker.used(), 0, "ExceptStream leaked memory on drop");

    // 5. BoundedTopN releases on drop and finish.
    let tracker = MemoryTracker::new(Some(64 * 1024));
    {
        let mut top_n = BoundedTopN::new_with_memory_tracker(3, vec![path("k")], vec![Ordering::Asc], tracker.clone());
        for i in 0..10 {
            top_n.try_push(record_from_pairs(vec![("k", Value::Int(i))])).unwrap();
        }
        assert!(tracker.used() > 0);
        let out = top_n.finish();
        assert_eq!(out.len(), 3);
    }
    assert_eq!(tracker.used(), 0, "BoundedTopN leaked memory on finish/drop");

    // 6. DistinctStream::transition_to_spill propagates MemoryBudgetExceeded immediately
    //    instead of deferring it after spilled rows.
    let pad = "p".repeat(1200);
    let mut items = std::collections::VecDeque::new();
    for i in 0..200 {
        items.push_back(Ok(record_from_pairs(vec![
            ("k", Value::Int(i)),
            ("p", Value::String(pad.clone().into())),
        ])));
    }
    items.push_back(Err(StreamError::MemoryBudgetExceeded));
    let spill_tracker = MemoryTracker::new(Some(128 * 1024));
    let mut distinct =
        DistinctStream::new_with_memory_tracker(Box::new(FallibleRecordStream { items }), spill_tracker.clone());
    let mut saw_oom = false;
    loop {
        match distinct.next() {
            Ok(Some(_)) => {}
            Ok(None) => break,
            Err(StreamError::MemoryBudgetExceeded) => {
                saw_oom = true;
                break;
            }
            Err(other) => panic!("unexpected error: {other:?}"),
        }
    }
    assert!(saw_oom, "expected immediate MemoryBudgetExceeded from DistinctStream");
    drop(distinct);
    assert_eq!(spill_tracker.used(), 0);
}

#[test]
fn hash_join_residual_reads_outer_variables_in_memory_and_spilled() {
    use crate::execution::types::{Formula, Relation};
    let registry = Arc::new(crate::functions::register_all().unwrap());
    let mut vars = common::types::Variables::default();
    vars.insert("threshold".into(), Value::Int(5));

    let residual = Formula::Predicate(
        Relation::MoreThan,
        Box::new(Expression::Variable(path("x"))),
        Box::new(Expression::Variable(path("threshold"))),
        Position::UNKNOWN,
    );

    let pad = "z".repeat(1200);
    for (budget, expect_match_count) in [(512 * 1024 * 1024, 2usize), (128 * 1024, 2usize)] {
        let left = vec![
            record_from_pairs(vec![("k", Value::Int(1)), ("x", Value::Int(3))]),
            record_from_pairs(vec![("k", Value::Int(2)), ("x", Value::Int(10))]),
            record_from_pairs(vec![("k", Value::Int(3)), ("x", Value::Int(20))]),
        ];
        let mut right: Vec<Record> = (1..=160)
            .map(|i| record_from_pairs(vec![("k", Value::Int(i)), ("pad", Value::String(pad.clone().into()))]))
            .collect();
        right.reverse();
        let mut join = HashJoinStream::new(
            in_memory_stream(left),
            in_memory_stream(right),
            RowHashJoinSpec {
                left_key_fields: vec![path("k")],
                right_key_fields: vec![path("k")],
                residual: Some(residual.clone()),
                join_type: types::LogicalJoinType::Inner,
            },
            budget,
            registry.clone(),
        )
        .with_variables(vars.clone());
        let mut matched_ks = Vec::new();
        while let Some(r) = join.next().unwrap() {
            matched_ks.push(r.get_field_value("k").cloned().unwrap());
        }
        assert_eq!(matched_ks.len(), expect_match_count, "budget={budget}");
        assert_eq!(matched_ks, vec![Value::Int(2), Value::Int(3)]);
    }
}

#[test]
fn jsonl_row_column_shadows_outer_variable_and_missing_falls_back() {
    use std::io::Write;
    let dir = tempfile::tempdir().unwrap();
    let jsonl = dir.path().join("shadow.jsonl");
    {
        let mut f = std::fs::File::create(&jsonl).unwrap();
        writeln!(f, r#"{{"a":1,"x":10}}"#).unwrap();
        writeln!(f, r#"{{"a":2}}"#).unwrap();
    }
    let registry = Arc::new(crate::functions::register_all().unwrap());
    let plan = types::Node::Map(
        vec![
            types::Named::Expression(Expression::Variable(path("a")), Some("a".into())),
            types::Named::Expression(Expression::Variable(path("x")), Some("x".into())),
        ],
        Box::new(types::Node::DataSource(
            common::types::DataSource::File(jsonl, "jsonl".into(), "t".into()),
            vec![],
        )),
    );
    let mut vars = common::types::Variables::default();
    vars.insert("x".into(), Value::Int(42));

    let mut out_stream = plan
        .get_output_with_memory_limit(vars.clone(), registry.clone(), 1, None)
        .unwrap()
        .into_rows();
    let mut out_rows = Vec::new();
    while let Some(rec) = out_stream.next().unwrap() {
        out_rows.push((
            rec.get_field_value("a").cloned().unwrap(),
            rec.get_field_value("x").cloned().unwrap(),
        ));
    }
    let mut row_stream = plan.get(vars, registry, 1).unwrap();
    let mut expected_rows = Vec::new();
    while let Some(rec) = row_stream.next().unwrap() {
        expected_rows.push((
            rec.get_field_value("a").cloned().unwrap(),
            rec.get_field_value("x").cloned().unwrap(),
        ));
    }
    assert_eq!(
        expected_rows,
        vec![(Value::Int(1), Value::Int(10)), (Value::Int(2), Value::Int(42)),]
    );
    assert_eq!(out_rows, expected_rows);
}

#[test]
fn row_set_filter_spill_preserves_order_multiplicity_slot_group_and_releases_memory() {
    use crate::common::types::{SetOpAlignment, SlotGroupId};
    use crate::execution::memory::MemoryTracker;
    use crate::execution::stream::{ExceptStream, IntersectStream, build_setop_right_set};

    let tracker = MemoryTracker::new(Some(256 * 1024));
    let gid = SlotGroupId::new(1).unwrap();
    let alignment = SetOpAlignment::DynamicPositional {
        left_uniform: true,
        right_uniform: false,
        static_left_targets: Some(vec!["p".into(), "q".into()]),
        static_left_slot_group: Some(gid),
    };

    // 3,500 distinct right records (~300 KiB of keys > 256 KiB budget) force real memory spill
    // without relying on LOGQ_SPILL_SETOP_ROWS.
    let make_right = || -> Vec<Record> {
        let mut rows = Vec::with_capacity(3_600);
        for i in 0..3_500i64 {
            rows.push(record_from_pairs(vec![
                ("x", Value::Int(i)),
                ("y", Value::String(format!("payload-{i:05}-0123456789abcdef").into())),
            ]));
        }
        // Duplicate key 7 so INTERSECT ALL emits 2 copies while EXCEPT ALL consumes 2 copies.
        rows.push(record_from_pairs(vec![
            ("x", Value::Int(7)),
            ("y", Value::String("payload-00007-0123456789abcdef".into())),
        ]));
        rows
    };

    let make_left = || -> Vec<Record> {
        let keys = [7i64, 9999, 7, 3, 7, 3, 42, 9998];
        keys.into_iter()
            .map(|i| {
                record_from_pairs(vec![
                    ("p", Value::Int(i)),
                    ("q", Value::String(format!("payload-{i:05}-0123456789abcdef").into())),
                ])
                .with_slot_group(Some(gid))
            })
            .collect()
    };

    // INTERSECT (distinct): [7, 3, 42] in exact left order with slot_group normalized to None.
    {
        let right_bag = build_setop_right_set(in_memory_stream(make_right()), &tracker).unwrap();
        let mut stream = IntersectStream::from_right_set(
            in_memory_stream(make_left()),
            right_bag,
            false,
            alignment.clone(),
            tracker.clone(),
        );
        let mut out = Vec::new();
        while let Some(rec) = stream.next().unwrap() {
            assert_eq!(rec.slot_group(), None, "uniform left must clear slot_group on spill");
            out.push(rec.get_field_value("p").cloned().unwrap());
        }
        assert_eq!(out, vec![Value::Int(7), Value::Int(3), Value::Int(42)]);
        assert_eq!(tracker.used(), 0, "spilled IntersectStream must release memory at EOF");
    }
    assert_eq!(tracker.used(), 0);

    // INTERSECT ALL: [7, 7, 3, 42] (two copies of 7, one copy of 3, one copy of 42).
    {
        let right_bag = build_setop_right_set(in_memory_stream(make_right()), &tracker).unwrap();
        let mut stream = IntersectStream::from_right_set(
            in_memory_stream(make_left()),
            right_bag,
            true,
            alignment.clone(),
            tracker.clone(),
        );
        let mut out = Vec::new();
        while let Some(rec) = stream.next().unwrap() {
            assert_eq!(rec.slot_group(), None);
            out.push(rec.get_field_value("p").cloned().unwrap());
        }
        assert_eq!(out, vec![Value::Int(7), Value::Int(7), Value::Int(3), Value::Int(42)]);
        assert_eq!(tracker.used(), 0);
    }

    // EXCEPT ALL: [9999, 7, 3, 9998] (third 7 and second 3 survive alongside unmatched 9999, 9998).
    {
        let right_bag = build_setop_right_set(in_memory_stream(make_right()), &tracker).unwrap();
        let mut stream = ExceptStream::from_right_set(
            in_memory_stream(make_left()),
            right_bag,
            true,
            alignment,
            tracker.clone(),
        );
        let mut out = Vec::new();
        while let Some(rec) = stream.next().unwrap() {
            assert_eq!(rec.slot_group(), None);
            out.push(rec.get_field_value("p").cloned().unwrap());
        }
        assert_eq!(
            out,
            vec![Value::Int(9999), Value::Int(7), Value::Int(3), Value::Int(9998)]
        );
        assert_eq!(tracker.used(), 0, "spilled ExceptStream must release memory at EOF");
    }
    assert_eq!(tracker.used(), 0);
}

/// A join tests a pair of rows without merging them. What it reads has to be what the merged row
/// has: for each way to write a path, for names that both rows, one or none have as a field or as a
/// table, whether a bare name can mean a table or not, and beside names from outside.
#[test]
fn a_pair_of_rows_reads_like_the_merged_row() {
    use crate::execution::types::{EvalEnv, Formula, Relation};
    use ast::PathSegment::{ArrayIndex, AttrName, Hidden, Wildcard, WildcardAttr};

    let registry = Arc::new(crate::functions::register_all().unwrap());
    let mut seed = 42u64;
    let mut random = |bound: u64| {
        // SplitMix64
        seed = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = seed;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        (z ^ (z >> 31)) % bound
    };
    const NAMES: [&str; 4] = ["a", "b", "x", "y"];
    fn value(next: &mut impl FnMut(u64) -> u64, depth: u32) -> Value {
        match next(if depth == 0 { 4 } else { 7 }) {
            0 => Value::Null,
            1 => Value::Missing,
            2 => Value::Int(next(5) as i64),
            3 => Value::String("s".into()),
            4 => Value::Array((0..next(3)).map(|_| value(next, depth - 1)).collect()),
            _ => Value::Object(Box::new(fields(next, depth - 1))),
        }
    }
    fn fields(next: &mut impl FnMut(u64) -> u64, depth: u32) -> Variables {
        let mut fields = Variables::default();
        for _ in 0..next(4) {
            fields.insert(NAMES[next(4) as usize].to_string(), value(next, depth));
        }
        fields
    }

    let name = |index: u64| NAMES[index as usize].to_string();
    let mut paths = Vec::new();
    for first in 0..4 {
        paths.push(vec![AttrName(name(first))]);
        paths.push(vec![ArrayIndex(name(first), 0)]);
        paths.push(vec![Hidden(name(first))]);
        paths.push(vec![AttrName(name(first)), WildcardAttr]);
        paths.push(vec![AttrName(name(first)), Wildcard, AttrName(name(0))]);
        for second in 0..4 {
            paths.push(vec![AttrName(name(first)), AttrName(name(second))]);
            paths.push(vec![AttrName(name(first)), ArrayIndex(name(second), 1)]);
            paths.push(vec![ArrayIndex(name(first), 1), AttrName(name(second))]);
        }
    }
    paths.push(vec![WildcardAttr, AttrName(name(0))]);
    paths.push(vec![Wildcard, AttrName(name(0))]);
    let paths: Vec<ast::PathExpr> = paths.into_iter().map(ast::PathExpr::new).collect();

    let mut present = 0;
    for _ in 0..2000 {
        let record = |next: &mut dyn FnMut(u64) -> u64| {
            let mut next = |bound| next(bound);
            let variables = fields(&mut next, 2);
            let scopes = (next(4) > 0).then(|| Box::new(fields(&mut next, 2)));
            let bare = next(2) == 0;
            Record::new_with_variables_and_scopes(variables, scopes).with_bare_scopes(bare)
        };
        let (left, right) = (record(&mut random), record(&mut random));
        let outside = fields(&mut random, 1);
        let outer = (random(2) == 0).then_some(&outside);
        let merged = left.merge(&right);
        // A join's ON lets a bare name mean a table, WHERE only if the rows do.
        for (pair, whole) in [
            (left.pair_env(&right, outer), merged.allows_bare_scopes()),
            (EvalEnv::of_pair(&left, &right, outer), true),
        ] {
            let whole = EvalEnv::new(merged.to_variables(), merged.scopes(), outer).with_bare_scopes(whole);
            for path in &paths {
                let variable = Expression::Variable(path.clone());
                let expected = variable.expression_value_in_env(whole, &registry).unwrap();
                let found = variable.expression_value_in_env(pair, &registry).unwrap();
                present += usize::from(expected != Value::Missing);
                assert_eq!(
                    found, expected,
                    "{path:?}\nleft={left:?}\nright={right:?}\nouter={outer:?}"
                );
                // A comparison with a constant looks the column up by itself.
                let two = || Box::new(Expression::Constant(Value::Int(2)));
                for formula in [
                    Formula::Predicate(Relation::Equal, Box::new(variable.clone()), two(), Position::UNKNOWN),
                    Formula::Predicate(Relation::Equal, two(), Box::new(variable), Position::UNKNOWN),
                ] {
                    let expected = formula.evaluate_in_env(whole, &registry).unwrap();
                    assert_eq!(formula.evaluate_in_env(pair, &registry).unwrap(), expected, "{path:?}");
                }
            }
        }
    }
    assert!(present > 20_000, "most lookups found nothing: {present}");
}
