use super::*;
use crate::common::position::Position;
use crate::common::types::{Value, Variables};
use crate::execution::types::{AggregateError, Expression, Formula, Relation};
use crate::syntax::ast::{PathExpr, PathSegment};
use std::io::Cursor;
use std::sync::Arc;

struct FailingAfterData(Cursor<Vec<u8>>);

impl std::io::Read for FailingAfterData {
    fn read(&mut self, output: &mut [u8]) -> std::io::Result<usize> {
        let input = self.fill_buf()?;
        let len = input.len().min(output.len());
        output[..len].copy_from_slice(&input[..len]);
        self.consume(len);
        Ok(len)
    }
}

impl BufRead for FailingAfterData {
    fn fill_buf(&mut self) -> std::io::Result<&[u8]> {
        let input = self.0.fill_buf()?;
        if input.is_empty() {
            Err(std::io::Error::other("injected read failure"))
        } else {
            Ok(input)
        }
    }
    fn consume(&mut self, amount: usize) {
        self.0.consume(amount);
    }
}

fn count_scan(reader: Box<dyn BufRead>) -> BatchScanOperator {
    BatchScanOperator::new(reader, LogSchema::from_format("squid"), vec![], vec![], None).with_scan_aggregation(
        ScanAggregation::CountStar,
        BatchSchema {
            names: vec!["n".into()],
            types: vec![ColumnType::Int64],
        },
    )
}

#[test]
fn count_scan_output_rejects_cardinality_overflow_without_reading_billions_of_rows() {
    let scan = count_scan(Box::new(Cursor::new(Vec::<u8>::new())));
    for count in [0i128, i128::from(i64::MAX)] {
        let batch = scan.count_batch(count).unwrap().unwrap();
        assert_eq!(
            BatchToRowAdapter::extract_value(&batch.columns[0], 0),
            Value::Int(count as i64)
        );
    }
    for count in [i128::from(i64::MAX) + 1, i128::from(u64::MAX), -1] {
        assert!(
            matches!(
                scan.count_batch(count),
                Err(StreamError::Aggregate(AggregateError::CardinalityOverflow))
            ),
            "invalid count {count} must not be narrowed to Int64"
        );
    }
}

#[test]
fn consume_count_keeps_i128_state_without_output_column() {
    let mut scan = count_scan(Box::new(Cursor::new(b"one\ntwo\nlast".to_vec())));
    assert_eq!(scan.consume_count().unwrap(), 3i128);
    assert!(scan.next_batch().unwrap().is_none());
    assert!(scan.arena.spans.is_empty());
    assert!(scan.field_offsets.is_empty());
}

/// An I/O failure is raised, never swallowed, after the complete lines read before it,
/// as the row reader returns them first.
#[test]
fn scan_propagates_io_failure_after_the_rows_before_it() {
    let reader = Box::new(FailingAfterData(Cursor::new(b"1515734740.000 1 first\n".to_vec())));
    let mut scan = BatchScanOperator::new(reader, LogSchema::from_format("squid"), vec![2], vec![], None);
    let batch = scan.next_batch().unwrap().unwrap();
    assert_eq!(batch.len, 1);
    assert_eq!(
        BatchToRowAdapter::extract_value(&batch.columns[0], 0),
        Value::String("first".into())
    );
    assert!(matches!(
        scan.next_batch(),
        Err(crate::execution::types::StreamError::Reader(_))
    ));
    assert!(scan.next_batch().unwrap().is_none());
    // With nothing read before it, the failure is the first pull's answer.
    let reader = Box::new(FailingAfterData(Cursor::new(Vec::new())));
    let mut scan = BatchScanOperator::new(reader, LogSchema::from_format("squid"), vec![2], vec![], None);
    assert!(matches!(
        scan.next_batch(),
        Err(crate::execution::types::StreamError::Reader(_))
    ));
    // The COUNT(*) path fails the same way instead of counting the rows before it.
    let mut scan = BatchScanOperator::new(
        Box::new(FailingAfterData(Cursor::new(b"1515734740.000 1 first\n".to_vec()))),
        LogSchema::from_format("squid"),
        vec![],
        vec![0],
        Some((
            Formula::Constant(true),
            Variables::new(),
            Arc::new(crate::functions::FunctionRegistry::new()),
        )),
    );
    assert!(matches!(
        scan.consume_count(),
        Err(crate::execution::types::StreamError::Reader(_))
    ));
}

#[test]
fn count_scan_propagates_io_failure_instead_of_partial_count() {
    let mut scan = count_scan(Box::new(FailingAfterData(Cursor::new(b"first row\n".to_vec()))));
    assert!(matches!(
        scan.next_batch(),
        Err(crate::execution::types::StreamError::Reader(_))
    ));
    assert!(scan.next_batch().unwrap().is_none());
}

#[test]
fn count_framing_preserves_blank_lines_utf8_crlf_and_unterminated_rows() {
    let data = "\n \t\r\n\u{2003}\nfirst row\r\n第二 行\nunterminated";
    for buffer_size in [1, 2, 3, 7, 64] {
        let reader = std::io::BufReader::with_capacity(buffer_size, Cursor::new(data.as_bytes().to_vec()));
        let mut scan = count_scan(Box::new(reader));
        let batch = scan.next_batch().unwrap().unwrap();
        assert_eq!(BatchToRowAdapter::extract_value(&batch.columns[0], 0), Value::Int(3));
        assert!(scan.next_batch().unwrap().is_none());
    }
}

#[test]
fn count_framing_rejects_invalid_utf8_like_the_row_reader() {
    for data in [b"valid\n\xff\n".as_slice(), b"valid\n\xff".as_slice()] {
        let mut scan = count_scan(Box::new(Cursor::new(data.to_vec())));
        assert!(matches!(
            scan.next_batch(),
            Err(crate::execution::types::StreamError::Reader(_))
        ));
    }
}

#[test]
fn scan_offsets_remain_correct_across_batches_with_different_widths() {
    let mut data = "1515734740.000 1 [bracket field] first 0 tail\n".repeat(BATCH_SIZE);
    data.push_str("1515734740.000 1 last\n1515734740.000 1 [another bracket field] \"next 0 trailing");
    let mut scan = BatchScanOperator::new(
        Box::new(Cursor::new(data.into_bytes())),
        LogSchema::from_format("squid"),
        vec![2, 3, 5],
        vec![],
        None,
    );
    let first = scan.next_batch().unwrap().unwrap();
    assert_eq!(
        BatchToRowAdapter::extract_value(&first.columns[0], BATCH_SIZE - 1),
        Value::String("bracket field".into())
    );
    let second = scan.next_batch().unwrap().unwrap();
    assert_eq!(second.len, 2);
    assert_eq!(BatchToRowAdapter::extract_value(&second.columns[1], 0), Value::Null);
    assert_eq!(
        BatchToRowAdapter::extract_value(&second.columns[0], 1),
        Value::String("another bracket field".into())
    );
    assert_eq!(
        BatchToRowAdapter::extract_value(&second.columns[1], 1),
        Value::String("\"next".into())
    );
    assert_eq!(
        BatchToRowAdapter::extract_value(&second.columns[2], 1),
        Value::String("trailing".into())
    );
}

#[test]
fn test_batch_scan_simple() {
    let data = b"1515734740.000 1 host1 status1 100\n1515734741.000 2 host2 status2 200\n";
    let reader: Box<dyn BufRead> = Box::new(Cursor::new(data.to_vec()));
    let schema = LogSchema::from_format("squid");
    let all_fields: Vec<usize> = (0..schema.field_count()).collect();
    let mut scan = BatchScanOperator::new(reader, schema, all_fields, vec![], None);

    let batch = scan.next_batch().unwrap();
    assert!(batch.is_some());
    let batch = batch.unwrap();
    assert_eq!(batch.len, 2);
}

#[test]
fn test_batch_scan_empty() {
    let data = b"";
    let reader: Box<dyn BufRead> = Box::new(Cursor::new(data.to_vec()));
    let schema = LogSchema::from_format("squid");
    let all_fields: Vec<usize> = (0..schema.field_count()).collect();
    let mut scan = BatchScanOperator::new(reader, schema, all_fields, vec![], None);

    assert!(scan.next_batch().unwrap().is_none());
}

#[test]
fn test_batch_scan_respects_batch_size() {
    // Create more than BATCH_SIZE lines
    let mut data = String::new();
    for i in 0..BATCH_SIZE + 10 {
        data.push_str(&format!("{}.000 {}\n", 1515734740 + i, i));
    }
    let reader: Box<dyn BufRead> = Box::new(Cursor::new(data.into_bytes()));
    let schema = LogSchema::from_format("squid");
    let fields: Vec<usize> = vec![0]; // just first field
    let mut scan = BatchScanOperator::new(reader, schema, fields, vec![], None);

    let batch1 = scan.next_batch().unwrap().unwrap();
    assert_eq!(batch1.len, BATCH_SIZE);

    let batch2 = scan.next_batch().unwrap().unwrap();
    assert_eq!(batch2.len, 10);

    assert!(scan.next_batch().unwrap().is_none());
}

#[test]
fn test_batch_scan_with_real_elb_data() {
    let path = std::path::PathBuf::from("data/AWSELB.log");
    if !path.exists() {
        return;
    }

    let file = std::fs::File::open(&path).unwrap();
    let reader: Box<dyn BufRead> = Box::new(std::io::BufReader::new(file));
    let schema = LogSchema::from_format("elb");
    let all_fields: Vec<usize> = (0..schema.field_count()).collect();
    let mut scan = BatchScanOperator::new(reader, schema, all_fields, vec![], None);

    let mut total_rows = 0;
    while let Some(batch) = scan.next_batch().unwrap() {
        total_rows += batch.len;
        assert!(batch.len <= BATCH_SIZE);
    }
    assert!(total_rows > 0);
}

#[test]
fn test_two_phase_scan_no_predicate_unchanged() {
    // With no pushed predicate, behavior should be identical to before
    let data = b"1515734740.000 1 host1\n1515734741.000 2 host2\n";
    let reader: Box<dyn BufRead> = Box::new(Cursor::new(data.to_vec()));
    let schema = LogSchema::from_format("squid");
    let projected: Vec<usize> = vec![0, 1];
    let mut scan = BatchScanOperator::new(reader, schema, projected, vec![], None);

    let batch = scan.next_batch().unwrap().unwrap();
    assert_eq!(batch.len, 2);
    assert_eq!(batch.columns.len(), 2);
    assert_eq!(batch.names, vec!["timestamp", "elapsed"]);
    assert!(matches!(batch.selection, SelectionVector::All));
}

#[test]
fn test_two_phase_scan_with_pushed_predicate() {
    // Squid format: field 5 = "method" (String type)
    // Lines: 3 rows, method is field index 5
    // We'll filter on method == "GET"
    let data = b"1515734740.000 1 host1 status1 100 GET url1 rfc1 peer1 type1\n\
                  1515734741.000 2 host2 status2 200 POST url2 rfc2 peer2 type2\n\
                  1515734742.000 3 host3 status3 300 GET url3 rfc3 peer3 type3\n";
    let reader: Box<dyn BufRead> = Box::new(Cursor::new(data.to_vec()));
    let schema = LogSchema::from_format("squid");
    // Project fields 0 (timestamp), 5 (method), 6 (url)
    let projected = vec![0, 5, 6];
    // Filter on field 5 (method)
    let filter_fields = vec![5];

    let registry = Arc::new(crate::functions::register_all().unwrap());
    let formula = Formula::Predicate(
        Relation::Equal,
        Box::new(Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(
            "method".to_string(),
        )]))),
        Box::new(Expression::Constant(Value::String("GET".to_string().into()))),
        Position::UNKNOWN,
    );

    let mut scan = BatchScanOperator::new(
        reader,
        schema,
        projected,
        filter_fields,
        Some((formula, Variables::new(), registry)),
    );

    let batch = scan.next_batch().unwrap().unwrap();
    assert_eq!(batch.len, 3); // all 3 rows present in batch
    assert_eq!(batch.columns.len(), 3); // 3 projected columns
    assert_eq!(batch.names, vec!["timestamp", "method", "url"]);

    // Selection bitmap should mark rows 0 and 2 as active (GET rows)
    match &batch.selection {
        SelectionVector::Bitmap(bm) => {
            assert_eq!(bm.count_ones(), 2);
            assert!(bm.is_set(0)); // GET
            assert!(!bm.is_set(1)); // POST - filtered out
            assert!(bm.is_set(2)); // GET
        }
        _ => panic!("expected Bitmap selection"),
    }
}

#[test]
fn pushed_predicate_error_comes_after_the_matching_rows_before_it() {
    use crate::syntax::ast::CastType;
    // `method = 'GET' and cast(rfc931 as int) > 0`: row 0 passes, row 1 is a POST, row 2
    // fails the cast, and row 3 would pass but comes after the failing row.
    let data = b"1515734740.000 1 host1 status1 100 GET url1 1 peer1 type1\n\
                  1515734741.000 2 host2 status2 200 POST url2 x peer2 type2\n\
                  1515734742.000 3 host3 status3 300 GET url3 x peer3 type3\n\
                  1515734743.000 4 host4 status4 400 GET url4 4 peer4 type4\n";
    let field = |name: &str| Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(name.into())]));
    let formula = Formula::And(
        Box::new(Formula::Predicate(
            Relation::Equal,
            Box::new(field("method")),
            Box::new(Expression::Constant(Value::String("GET".into()))),
            Position::UNKNOWN,
        )),
        Box::new(Formula::Predicate(
            Relation::MoreThan,
            Box::new(Expression::Cast(
                Box::new(field("rfc931")),
                CastType::Int,
                Position::UNKNOWN,
            )),
            Box::new(Expression::Constant(Value::Int(0))),
            Position::UNKNOWN,
        )),
    );
    let registry = Arc::new(crate::functions::register_all().unwrap());
    let scan = || {
        BatchScanOperator::new(
            Box::new(Cursor::new(data.to_vec())),
            LogSchema::from_format("squid"),
            vec![2, 5],
            vec![5, 7],
            Some((formula.clone(), Variables::new(), registry.clone())),
        )
    };
    let mut rows = scan();
    let batch = rows.next_batch().unwrap().unwrap();
    let active: Vec<_> = (0..batch.len)
        .filter(|&row| batch.selection.is_active(row, batch.len))
        .collect();
    assert_eq!(active, [0]);
    assert_eq!(
        BatchToRowAdapter::extract_value(&batch.columns[0], 0),
        Value::String("host1".into())
    );
    assert_eq!(rows.next_batch().err().unwrap().to_string(), "Type Mismatch");
    assert!(
        rows.next_batch().unwrap().is_none(),
        "the scan stops at the failing row"
    );

    let mut count = scan();
    assert_eq!(count.consume_count().err().unwrap().to_string(), "Type Mismatch");
}

#[test]
fn test_two_phase_scan_all_filtered_skips_batch() {
    // All rows have method "POST", filter for "GET" => all filtered out
    let data = b"1515734740.000 1 host1 status1 100 POST url1 rfc1 peer1 type1\n\
                  1515734741.000 2 host2 status2 200 POST url2 rfc2 peer2 type2\n";
    let reader: Box<dyn BufRead> = Box::new(Cursor::new(data.to_vec()));
    let schema = LogSchema::from_format("squid");
    let projected = vec![0, 5];
    let filter_fields = vec![5];

    let registry = Arc::new(crate::functions::register_all().unwrap());
    let formula = Formula::Predicate(
        Relation::Equal,
        Box::new(Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(
            "method".to_string(),
        )]))),
        Box::new(Expression::Constant(Value::String("GET".to_string().into()))),
        Position::UNKNOWN,
    );

    let mut scan = BatchScanOperator::new(
        reader,
        schema,
        projected,
        filter_fields,
        Some((formula, Variables::new(), registry)),
    );

    // All rows filtered => should return None (no more data)
    assert!(scan.next_batch().unwrap().is_none());
}

#[test]
fn test_batch_line_arena() {
    let mut arena = BatchLineArena::new();

    // Push lines and verify
    arena.push_line(b"hello world");
    arena.push_line(b"foo bar baz");
    assert_eq!(arena.len(), 2);
    assert_eq!(arena.get_line(0), b"hello world");
    assert_eq!(arena.get_line(1), b"foo bar baz");

    // to_slices: borrowed slices into arena buffer
    let slices = arena.to_slices();
    assert_eq!(slices.len(), 2);
    assert_eq!(slices[0], b"hello world");
    assert_eq!(slices[1], b"foo bar baz");

    // Clear and reuse
    arena.clear();
    assert_eq!(arena.len(), 0);

    arena.push_line(b"reused line");
    assert_eq!(arena.len(), 1);
    assert_eq!(arena.get_line(0), b"reused line");
}

#[test]
fn test_scan_aggregation_count_star_no_predicate() {
    // 3 lines, no predicate => COUNT(*) = 3
    let data = b"1515734740.000 1 host1 status1 100 GET url1 rfc1 peer1 type1\n\
                  1515734741.000 2 host2 status2 200 POST url2 rfc2 peer2 type2\n\
                  1515734742.000 3 host3 status3 300 GET url3 rfc3 peer3 type3\n";
    let reader: Box<dyn BufRead> = Box::new(Cursor::new(data.to_vec()));
    let schema = LogSchema::from_format("squid");
    let projected = vec![0];
    let output_schema = BatchSchema {
        names: vec!["_count".to_string()],
        types: vec![crate::execution::batch::ColumnType::Int64],
    };
    let mut scan = BatchScanOperator::new(reader, schema, projected, vec![], None)
        .with_scan_aggregation(ScanAggregation::CountStar, output_schema);

    let batch = scan.next_batch().unwrap().unwrap();
    assert_eq!(batch.len, 1);
    assert_eq!(batch.columns.len(), 1);
    // Extract the count value
    match &batch.columns[0] {
        TypedColumn::Int64 { data, .. } => assert_eq!(data[0], 3),
        _ => panic!("expected Int64 column"),
    }
    // Second call should return None
    assert!(scan.next_batch().unwrap().is_none());
}

#[test]
fn test_scan_aggregation_count_star_with_predicate() {
    // 3 lines, filter method == "GET" => COUNT(*) = 2
    let data = b"1515734740.000 1 host1 status1 100 GET url1 rfc1 peer1 type1\n\
                  1515734741.000 2 host2 status2 200 POST url2 rfc2 peer2 type2\n\
                  1515734742.000 3 host3 status3 300 GET url3 rfc3 peer3 type3\n";
    let reader: Box<dyn BufRead> = Box::new(Cursor::new(data.to_vec()));
    let schema = LogSchema::from_format("squid");
    let projected = vec![5]; // method field
    let filter_fields = vec![5];

    let registry = Arc::new(crate::functions::register_all().unwrap());
    let formula = Formula::Predicate(
        Relation::Equal,
        Box::new(Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(
            "method".to_string(),
        )]))),
        Box::new(Expression::Constant(Value::String("GET".to_string().into()))),
        Position::UNKNOWN,
    );

    let output_schema = BatchSchema {
        names: vec!["_count".to_string()],
        types: vec![crate::execution::batch::ColumnType::Int64],
    };
    let mut scan = BatchScanOperator::new(
        reader,
        schema,
        projected,
        filter_fields,
        Some((formula, Variables::new(), registry)),
    )
    .with_scan_aggregation(ScanAggregation::CountStar, output_schema);

    let batch = scan.next_batch().unwrap().unwrap();
    assert_eq!(batch.len, 1);
    match &batch.columns[0] {
        TypedColumn::Int64 { data, .. } => assert_eq!(data[0], 2),
        _ => panic!("expected Int64 column"),
    }
}

#[test]
fn test_scan_aggregation_count_star_all_filtered() {
    // All rows have POST, filter for GET => COUNT(*) = 0
    let data = b"1515734740.000 1 host1 status1 100 POST url1 rfc1 peer1 type1\n\
                  1515734741.000 2 host2 status2 200 POST url2 rfc2 peer2 type2\n";
    let reader: Box<dyn BufRead> = Box::new(Cursor::new(data.to_vec()));
    let schema = LogSchema::from_format("squid");
    let projected = vec![5];
    let filter_fields = vec![5];

    let registry = Arc::new(crate::functions::register_all().unwrap());
    let formula = Formula::Predicate(
        Relation::Equal,
        Box::new(Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(
            "method".to_string(),
        )]))),
        Box::new(Expression::Constant(Value::String("GET".to_string().into()))),
        Position::UNKNOWN,
    );

    let output_schema = BatchSchema {
        names: vec!["_count".to_string()],
        types: vec![crate::execution::batch::ColumnType::Int64],
    };
    let mut scan = BatchScanOperator::new(
        reader,
        schema,
        projected,
        filter_fields,
        Some((formula, Variables::new(), registry)),
    )
    .with_scan_aggregation(ScanAggregation::CountStar, output_schema);

    let batch = scan.next_batch().unwrap().unwrap();
    assert_eq!(batch.len, 1);
    match &batch.columns[0] {
        TypedColumn::Int64 { data, .. } => assert_eq!(data[0], 0),
        _ => panic!("expected Int64 column"),
    }
}

#[test]
fn test_scan_aggregation_empty_input() {
    let data = b"";
    let reader: Box<dyn BufRead> = Box::new(Cursor::new(data.to_vec()));
    let schema = LogSchema::from_format("squid");
    let projected = vec![0];
    let output_schema = BatchSchema {
        names: vec!["_count".to_string()],
        types: vec![crate::execution::batch::ColumnType::Int64],
    };
    let mut scan = BatchScanOperator::new(reader, schema, projected, vec![], None)
        .with_scan_aggregation(ScanAggregation::CountStar, output_schema);

    // Empty input should still return a result batch with count=0
    let batch = scan.next_batch().unwrap().unwrap();
    assert_eq!(batch.len, 1);
    match &batch.columns[0] {
        TypedColumn::Int64 { data, .. } => assert_eq!(data[0], 0),
        _ => panic!("expected Int64 column"),
    }
}
