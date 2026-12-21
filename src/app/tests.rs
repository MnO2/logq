#[test]
fn native_json_batch_output_matches_record_adapter_for_every_column_kind() {
    use crate::execution::batch::{BatchToRowAdapter, ColumnBatch, TypedColumn};
    use crate::execution::stream::Record;
    use crate::simd::bitmap::Bitmap;
    use crate::simd::padded_vec::PaddedVec;
    use crate::simd::selection::SelectionVector;
    use ordered_float::OrderedFloat;

    let valid = || Bitmap::all_set(4);
    let mut null = valid();
    null.unset(1);
    let mut missing = valid();
    missing.unset(2);
    let masks = || (null.clone(), missing.clone());
    let (null, missing) = masks();
    let integer = TypedColumn::Int64 {
        data: PaddedVec::from_vec(vec![i64::MIN, 0, 0, i64::MAX]),
        null,
        missing,
    };
    let (null, missing) = masks();
    let boolean = TypedColumn::Boolean {
        data: valid(),
        null,
        missing,
    };
    let (null, missing) = masks();
    let text = TypedColumn::Utf8 {
        data: PaddedVec::from_vec(b"a\"\n\xe9\x9b\xaa\xff".to_vec()),
        offsets: PaddedVec::from_vec(vec![0, 3, 3, 3, 7]),
        null,
        missing,
    };
    let (null, missing) = masks();
    let dictionary = TypedColumn::DictUtf8 {
        dict_data: PaddedVec::from_vec(b"same\n".to_vec()),
        dict_offsets: PaddedVec::from_vec(vec![0, 5]),
        codes: PaddedVec::from_vec(vec![0, 0, 0, 0]),
        null,
        missing,
    };
    let (null, missing) = masks();
    let timestamp = TypedColumn::DateTime {
        data: PaddedVec::from_vec(vec![-1, 0, 0, 1_000_001]),
        null,
        missing,
    };
    let mut object = common::types::Variables::new();
    object.insert("escaped \" 雪".into(), Value::String("line\nback\\slash".into()));
    let mixed = TypedColumn::Mixed {
        data: vec![
            Value::Object(Box::new(object)),
            Value::Null,
            Value::Missing,
            Value::Array(vec![Value::Int(7), Value::Missing, Value::Float(OrderedFloat(-0.0))]),
        ],
        null: valid(),
        missing: valid(),
    };
    let mut batch = ColumnBatch {
        columns: vec![integer, boolean, text, dictionary, timestamp, mixed],
        names: vec![
            "a".into(),
            "flag".into(),
            "text".into(),
            "a".into(),
            "time".into(),
            "nested".into(),
        ],
        selection: SelectionVector::All,
        len: 4,
    };
    for number in [
        0.0,
        -0.0,
        1.2,
        f64::MAX,
        f64::MIN_POSITIVE,
        1e-12,
        f64::NAN,
        f64::INFINITY,
    ] {
        batch.columns.push(TypedColumn::Float64 {
            data: PaddedVec::from_vec(vec![number; 4]),
            null: valid(),
            missing: valid(),
        });
        batch.names.push("float".into());
        let indices = super::json_output_columns(&batch);
        for row in 0..batch.len {
            let values = batch
                .columns
                .iter()
                .map(|column| BatchToRowAdapter::extract_value(column, row))
                .collect();
            let record = Record::new(&batch.names, values);
            let mut expected = Vec::new();
            super::write_json_record(&mut expected, &record).unwrap();
            let mut actual = Vec::new();
            super::write_json_batch_record(&mut actual, &batch, row, &indices).unwrap();
            assert_eq!(actual, expected, "row {row}, number {number}");
        }
        batch.columns.pop();
        batch.names.pop();
    }
}

/// Batches for the output tests, optionally followed by a stream error.
struct ScriptedBatches {
    batches: std::collections::VecDeque<crate::execution::batch::ColumnBatch>,
    error: Option<execution::types::StreamError>,
    schema: crate::execution::batch::BatchSchema,
}

impl crate::execution::batch::BatchStream for ScriptedBatches {
    fn next_batch(&mut self) -> execution::types::StreamResult<Option<crate::execution::batch::ColumnBatch>> {
        match self.batches.pop_front() {
            Some(batch) => Ok(Some(batch)),
            None => self.error.take().map_or(Ok(None), Err),
        }
    }
    fn schema(&self) -> &crate::execution::batch::BatchSchema {
        &self.schema
    }
    fn close(&self) {}
}

/// `count` batches of an integer, a string that needs quoting in both formats and a
/// float; every third batch carries a selection, every seventh is empty.
fn scripted(count: usize, error: bool) -> execution::types::ExecutionStream {
    use crate::execution::batch::{BatchSchema, ColumnBatch, ColumnType, TypedColumn};
    use crate::simd::bitmap::Bitmap;
    use crate::simd::padded_vec::PaddedVec;
    use crate::simd::selection::SelectionVector;
    let names = vec!["i".to_string(), "s".to_string(), "f".to_string()];
    let batches = (0..count)
        .map(|batch| {
            let len = if batch % 7 == 6 { 0 } else { 1 + batch % 5 };
            let mut text = Vec::new();
            let mut offsets = vec![0u32];
            for row in 0..len {
                text.extend_from_slice(format!("b{batch},\"r{row}\"\n雪").as_bytes());
                offsets.push(text.len() as u32);
            }
            let mut null = Bitmap::all_set(len);
            if len > 1 {
                null.unset(1);
            }
            let selection = if batch % 3 == 2 && len > 0 {
                let mut active = Bitmap::all_set(len);
                active.unset(0);
                SelectionVector::Bitmap(active)
            } else {
                SelectionVector::All
            };
            ColumnBatch {
                columns: vec![
                    TypedColumn::Int64 {
                        data: PaddedVec::from_vec((0..len).map(|row| (batch * 10 + row) as i64).collect()),
                        null: null.clone(),
                        missing: Bitmap::all_set(len),
                    },
                    TypedColumn::Utf8 {
                        data: PaddedVec::from_vec(text),
                        offsets: PaddedVec::from_vec(offsets),
                        null: Bitmap::all_set(len),
                        missing: Bitmap::all_set(len),
                    },
                    TypedColumn::Float64 {
                        data: PaddedVec::from_vec((0..len).map(|row| batch as f64 + row as f64 / 4.0).collect()),
                        null: Bitmap::all_set(len),
                        missing: null,
                    },
                ],
                names: names.clone(),
                selection,
                len,
            }
        })
        .collect();
    execution::types::ExecutionStream::Batches(Box::new(ScriptedBatches {
        batches,
        error: error.then(|| execution::types::StreamError::General("scripted failure".into())),
        schema: BatchSchema {
            names,
            types: vec![ColumnType::Int64, ColumnType::Utf8, ColumnType::Float64],
        },
    }))
}

/// Writes a result in one of the three batch formats; `None` is CSV.
fn write_output(
    stream: execution::types::ExecutionStream,
    array: Option<bool>,
    threads: usize,
) -> (Vec<u8>, AppResult<()>) {
    let mut bytes = Vec::new();
    let result = match array {
        Some(array) => super::write_json_stream_threaded(&mut bytes, stream, array, "select 1", threads),
        None => {
            let static_cols = match &stream {
                execution::types::ExecutionStream::Batches(batches) => Some(batches.schema().names.clone()),
                _ => None,
            };
            super::write_csv_stream(
                &mut bytes,
                stream,
                "select 1",
                threads,
                false,
                static_cols.as_deref(),
                None,
            )
        }
    };
    (bytes, result)
}

/// Formatting batches on worker threads writes the bytes of the one-thread writer, which
/// are those of the row writer — for results below and far above the inline threshold.
#[test]
fn parallel_batch_output_writes_the_sequential_bytes_in_order() {
    use crate::execution::batch::BatchToRowAdapter;
    use crate::execution::types::ExecutionStream;
    for count in [0, 1, 15, 16, 17, 40, 400] {
        for array in [Some(true), Some(false), None] {
            let ExecutionStream::Batches(batches) = scripted(count, false) else {
                unreachable!()
            };
            let rows = ExecutionStream::Rows(Box::new(BatchToRowAdapter::new(batches)));
            let (expected, result) = write_output(rows, array, 1);
            result.unwrap();
            for threads in [1, 2, 8] {
                let (actual, result) = write_output(scripted(count, false), array, threads);
                result.unwrap();
                assert_eq!(
                    String::from_utf8_lossy(&actual),
                    String::from_utf8_lossy(&expected),
                    "{count} batches, array {array:?}, {threads} threads"
                );
            }
        }
    }
}

/// When the stream fails, the batches it returned first are all written, in order, and
/// then the error is reported; a writer that fails ends the output with its error.
#[test]
fn parallel_batch_output_keeps_rows_before_a_stream_error_and_reports_write_errors() {
    for count in [3, 16, 100] {
        for array in [Some(true), Some(false), None] {
            let (complete, result) = write_output(scripted(count, false), array, 1);
            result.unwrap();
            // A JSON array is closed only after a complete stream.
            let complete = match array {
                Some(true) => &complete[..complete.len() - 2],
                _ => &complete[..],
            };
            for threads in [1, 4] {
                let (actual, result) = write_output(scripted(count, true), array, threads);
                let error = result.unwrap_err().to_string();
                assert!(error.contains("scripted failure"), "{error}");
                assert_eq!(actual, complete, "{count} batches, array {array:?}, {threads} threads");
            }
        }
    }

    struct Limited {
        left: usize,
    }
    impl std::io::Write for Limited {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            if self.left < bytes.len() {
                return Err(std::io::Error::new(std::io::ErrorKind::BrokenPipe, "closed"));
            }
            self.left -= bytes.len();
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    for threads in [1, 4] {
        for left in [0, 500, 20_000] {
            let result =
                super::write_json_stream_threaded(Limited { left }, scripted(2000, false), false, "select 1", threads);
            assert!(result.unwrap_err().to_string().contains("closed"));
        }
    }
}

/// CSV cells of every column encoding and value kind, with duplicate column names: the
/// batch writer and the row writer produce the same bytes.
#[test]
fn batch_csv_output_matches_the_row_writer_for_every_column_kind() {
    use crate::common::types::{Host, HttpRequest};
    use crate::execution::batch::{BatchSchema, BatchToRowAdapter, ColumnBatch, ColumnType, TypedColumn};
    use crate::execution::types::ExecutionStream;
    use crate::simd::bitmap::Bitmap;
    use crate::simd::padded_vec::PaddedVec;
    use crate::simd::selection::SelectionVector;
    use ordered_float::OrderedFloat;

    let stream = || {
        let valid = || Bitmap::all_set(4);
        let mut null = valid();
        null.unset(1);
        let mut missing = valid();
        missing.unset(2);
        let mut object = common::types::Variables::new();
        object.insert("k".into(), Value::Int(1));
        let columns = vec![
            TypedColumn::Int64 {
                data: PaddedVec::from_vec(vec![i64::MIN, 0, 0, i64::MAX]),
                null: null.clone(),
                missing: missing.clone(),
            },
            TypedColumn::Boolean {
                data: {
                    let mut data = valid();
                    data.unset(3);
                    data
                },
                null: null.clone(),
                missing: missing.clone(),
            },
            TypedColumn::Utf8 {
                data: PaddedVec::from_vec(b"a,\"b\"\n\xe9\x9b\xaa\xff".to_vec()),
                offsets: PaddedVec::from_vec(vec![0, 6, 6, 6, 10]),
                null: null.clone(),
                missing: missing.clone(),
            },
            TypedColumn::DictUtf8 {
                dict_data: PaddedVec::from_vec(b"same\r\n".to_vec()),
                dict_offsets: PaddedVec::from_vec(vec![0, 6]),
                codes: PaddedVec::from_vec(vec![0, 0, 0, 0]),
                null: null.clone(),
                missing: missing.clone(),
            },
            TypedColumn::DateTime {
                data: PaddedVec::from_vec(vec![-1, 0, 0, 1_000_001]),
                null: null.clone(),
                missing: missing.clone(),
            },
            TypedColumn::Float64 {
                data: PaddedVec::from_vec(vec![-0.0, 1.0, f64::NAN, 1e300]),
                null: valid(),
                missing: valid(),
            },
            TypedColumn::Float64 {
                data: PaddedVec::from_vec(vec![f64::INFINITY, 1.25, f64::MIN_POSITIVE, 1e-12]),
                null: valid(),
                missing: valid(),
            },
            TypedColumn::Mixed {
                data: vec![
                    Value::Object(Box::new(object)),
                    Value::Null,
                    Value::Missing,
                    Value::Array(vec![Value::Int(7)]),
                ],
                null: valid(),
                missing: valid(),
            },
            TypedColumn::Mixed {
                data: vec![
                    Value::Host(Box::new(Host {
                        hostname: "h,ost".into(),
                        port: 80,
                    })),
                    Value::HttpRequest(Box::new(HttpRequest {
                        http_method: "GET".into(),
                        url_raw: "http://example.com/\"q\"".into(),
                        http_version: "HTTP/1.1".into(),
                    })),
                    Value::String("".into()),
                    Value::Float(OrderedFloat(2.5)),
                ],
                null: valid(),
                missing: valid(),
            },
        ];
        let names: Vec<String> = ["a", "flag", "text", "a", "time", "f", "g", "nested", "text"]
            .iter()
            .map(|name| name.to_string())
            .collect();
        let mut active = valid();
        active.unset(2);
        let types = vec![ColumnType::Mixed; names.len()];
        Box::new(ScriptedBatches {
            batches: [SelectionVector::All, SelectionVector::Bitmap(active)]
                .into_iter()
                .map(|selection| ColumnBatch {
                    columns: columns.clone(),
                    names: names.clone(),
                    selection,
                    len: 4,
                })
                .collect(),
            error: None,
            schema: BatchSchema { names, types },
        })
    };
    let (expected, result) = write_output(
        ExecutionStream::Rows(Box::new(BatchToRowAdapter::new(stream()))),
        None,
        1,
    );
    result.unwrap();
    let (actual, result) = write_output(ExecutionStream::Batches(stream()), None, 1);
    result.unwrap();
    assert_eq!(String::from_utf8_lossy(&actual), String::from_utf8_lossy(&expected));
    // The first `a` and the first `text` are overwritten by the later columns of that name.
    let text = String::from_utf8_lossy(&expected);
    assert!(
        text.starts_with("true,\"same\r\n\",1969-12-31 23:59:59.999999 +00:00,-0,inf,\"{\"\"k\"\":1}\",\"h,ost:80\"\n"),
        "{text:?}"
    );
    // NULLs emit empty fields (no `<null>`), extreme floats stay compact (`1e300`, `1e-12`),
    // and nested arrays serialize as valid JSON (`[7]`).
    assert!(!text.contains("<null>"), "{text:?}");
    assert!(!text.contains("{...}"), "{text:?}");
    assert!(!text.contains("[...]"), "{text:?}");
    assert!(text.contains(",1e300,1e-12,[7],2.5\n"), "{text:?}");
}

#[test]
fn batch_csv_direct_matches_csv_writer_on_edge_cases_and_large_batches() {
    use crate::execution::batch::{BatchSchema, BatchToRowAdapter, ColumnBatch, ColumnType, TypedColumn};
    use crate::execution::types::ExecutionStream;
    use crate::simd::bitmap::Bitmap;
    use crate::simd::padded_vec::{PaddedVec, PaddedVecBuilder};
    use crate::simd::selection::SelectionVector;

    // 1. Single-column edge cases: empty string `""` (csv::Writer quotes it as `""`), comma, quote, CR, LF, NULL, MISSING.
    let make_utf8 = |vals: &[&[u8]]| -> TypedColumn {
        let mut data = PaddedVecBuilder::<u8>::new();
        let mut offsets = PaddedVecBuilder::<u32>::with_capacity(vals.len() + 1);
        offsets.push(0);
        for v in vals {
            data.extend_from_slice(v);
            offsets.push(data.len() as u32);
        }
        TypedColumn::Utf8 {
            data: data.seal(),
            offsets: offsets.seal(),
            null: Bitmap::all_set(vals.len()),
            missing: Bitmap::all_set(vals.len()),
        }
    };
    let single_col_vals: &[&[u8]] = &[b"", b"plain", b"a,b", b"a\"b", b"a\nb", b"a\rb", b"\"\"", b"\xff"];
    let single_stream = || {
        let batch = ColumnBatch {
            columns: vec![make_utf8(single_col_vals)],
            names: vec!["s".into()],
            selection: SelectionVector::All,
            len: single_col_vals.len(),
        };
        Box::new(ScriptedBatches {
            batches: vec![batch].into(),
            error: None,
            schema: BatchSchema {
                names: vec!["s".into()],
                types: vec![ColumnType::Utf8],
            },
        })
    };
    let (expected_single, res) = write_output(
        ExecutionStream::Rows(Box::new(BatchToRowAdapter::new(single_stream()))),
        None,
        1,
    );
    res.unwrap();
    let (actual_single, res) = write_output(ExecutionStream::Batches(single_stream()), None, 4);
    res.unwrap();
    assert_eq!(actual_single, expected_single);
    assert!(
        expected_single.starts_with(b"\"\"\nplain\n"),
        "single-column empty field must be quoted like csv::Writer: {:?}",
        String::from_utf8_lossy(&expected_single)
    );

    // 2. Two-column empty strings (NOT quoted by csv::Writer) + large 10,000-row batch triggering parallel FormatPool.
    let large_stream = || {
        let n = 10_000usize;
        let mut s_data = PaddedVecBuilder::<u8>::with_capacity(n * 12);
        let mut s_offsets = PaddedVecBuilder::<u32>::with_capacity(n + 1);
        s_offsets.push(0);
        let mut ints = Vec::with_capacity(n);
        let mut null = Bitmap::all_set(n);
        for i in 0..n {
            if i == 0 {
                // empty string in multi-column row
            } else if i % 97 == 0 {
                s_data.extend_from_slice(b"quote\"and,comma");
            } else if i % 101 == 0 {
                null.unset(i);
            } else {
                s_data.extend_from_slice(format!("req-{i:06}").as_bytes());
            }
            s_offsets.push(s_data.len() as u32);
            ints.push(if i % 3 == 0 { -(i as i64) } else { i as i64 });
        }
        let batch = ColumnBatch {
            columns: vec![
                TypedColumn::Utf8 {
                    data: s_data.seal(),
                    offsets: s_offsets.seal(),
                    null,
                    missing: Bitmap::all_set(n),
                },
                TypedColumn::Int64 {
                    data: PaddedVec::from_vec(ints),
                    null: Bitmap::all_set(n),
                    missing: Bitmap::all_set(n),
                },
            ],
            names: vec!["k".into(), "cnt".into()],
            selection: SelectionVector::All,
            len: n,
        };
        Box::new(ScriptedBatches {
            batches: vec![batch].into(),
            error: None,
            schema: BatchSchema {
                names: vec!["k".into(), "cnt".into()],
                types: vec![ColumnType::Utf8, ColumnType::Int64],
            },
        })
    };
    let (expected_large, res) = write_output(
        ExecutionStream::Rows(Box::new(BatchToRowAdapter::new(large_stream()))),
        None,
        1,
    );
    res.unwrap();
    let (actual_large_1t, res) = write_output(ExecutionStream::Batches(large_stream()), None, 1);
    res.unwrap();
    let (actual_large_4t, res) = write_output(ExecutionStream::Batches(large_stream()), None, 4);
    res.unwrap();
    assert_eq!(actual_large_1t, expected_large);
    assert_eq!(actual_large_4t, expected_large);
}

#[test]
fn native_json_stream_preserves_selection_empty_batches_and_io_failures() {
    use crate::execution::batch::{BatchSchema, ColumnBatch, PrecomputedBatchStream, TypedColumn};
    use crate::execution::types::ExecutionStream;
    use crate::simd::bitmap::Bitmap;
    use crate::simd::padded_vec::PaddedVec;
    use crate::simd::selection::SelectionVector;

    let stream = || {
        let mut active = Bitmap::all_unset(3);
        active.set(0);
        active.set(2);
        ExecutionStream::Batches(Box::new(PrecomputedBatchStream::new(
            vec![
                ColumnBatch {
                    columns: vec![],
                    names: vec![],
                    selection: SelectionVector::All,
                    len: 0,
                },
                ColumnBatch {
                    columns: vec![TypedColumn::Int64 {
                        data: PaddedVec::from_vec(vec![1, 2, 3]),
                        null: Bitmap::all_set(3),
                        missing: Bitmap::all_set(3),
                    }],
                    names: vec!["x".into()],
                    selection: SelectionVector::Bitmap(active),
                    len: 3,
                },
                ColumnBatch {
                    columns: vec![],
                    names: vec![],
                    selection: SelectionVector::All,
                    len: 1,
                },
            ],
            BatchSchema {
                names: vec![],
                types: vec![],
            },
        )))
    };
    for (array, expected) in [
        (true, &b"[{\"x\":1},{\"x\":3},{}]\n"[..]),
        (false, &b"{\"x\":1}\n{\"x\":3}\n{}\n"[..]),
    ] {
        let mut bytes = Vec::new();
        super::write_json_stream(&mut bytes, stream(), array, "select x from it").unwrap();
        assert_eq!(bytes, expected);
    }
    struct FailedWriter {
        fail_write: bool,
    }
    impl std::io::Write for FailedWriter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            if self.fail_write {
                Err(std::io::Error::new(std::io::ErrorKind::BrokenPipe, "closed"))
            } else {
                Ok(bytes.len())
            }
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Err(std::io::Error::new(std::io::ErrorKind::BrokenPipe, "flush failed"))
        }
    }
    for array in [true, false] {
        for fail_write in [true, false] {
            assert!(
                super::write_json_stream(FailedWriter { fail_write }, stream(), array, "select x from it").is_err()
            );
        }
    }
}

#[test]
fn native_json_query_output_matches_existing_execution_and_limit_errors() {
    use crate::execution::types::ExecutionStream;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rows.jsonl");
    for (input, query, batch_expected) in [
        (
            "{\"x\":1.25,\"s\":\"雪\\n\",\"o\":{\"n\":1}}\n{\"x\":null,\"s\":null}\n{}\n",
            "select x as a, s, o, x + 0.5 as a from it",
            true,
        ),
        (
            "{\"x\":1}\n{\"x\":2}\n{\"x\":1}\n",
            "select x, count(*) as n from it group by x order by x asc",
            true,
        ),
        (
            "{\"x\":1}\n{\"x\":2}\n{\"x\":1}\n",
            "select distinct x from it order by x desc",
            true,
        ),
        ("{\"x\":1}\n{bad}\n", "select x + 1 as x from it limit 1", false),
        ("{\"x\":1}\n{bad}\n", "select x + 1 as x from it limit 0", false),
        ("{\"x\":1}\n{bad}\n", "select x from it", true),
        ("{\"x\":1}\n", "select * from it", false),
    ] {
        std::fs::write(&path, input).unwrap();
        let sources = vec![(
            "it".into(),
            common::types::DataSource::File(path.clone(), "jsonl".into(), "it".into()),
        )]
        .into_iter()
        .collect();
        let registry = Arc::new(functions::register_all().unwrap());
        let query_ast = super::parse_query_input(query).unwrap();
        let node = super::plan_query(query, query_ast, sources, registry.clone()).unwrap();
        let plan = node.physical();
        let variables = common::types::empty_variables();
        for memory in [None, Some(1024 * 1024), Some(1)] {
            for array in [true, false] {
                let native = plan.get_output_with_memory_limit(variables.clone(), registry.clone(), 1, memory);
                let row = plan.get_with_memory_limit(variables.clone(), registry.clone(), 1, memory);
                match (native, row) {
                    (Ok(native), Ok(row)) => {
                        assert_eq!(
                            matches!(&native, ExecutionStream::Batches(_)),
                            batch_expected,
                            "{query}"
                        );
                        let mut actual = Vec::new();
                        let actual_result = super::write_json_stream(&mut actual, native, array, query);
                        let mut expected = Vec::new();
                        let expected_result =
                            super::write_json_stream(&mut expected, ExecutionStream::Rows(row), array, query);
                        assert_eq!(actual_result, expected_result, "{query}, memory {memory:?}");
                        assert_eq!(actual, expected, "{query}, memory {memory:?}, array {array}");
                    }
                    (Err(actual), Err(expected)) => assert_eq!(actual.to_string(), expected.to_string()),
                    _ => panic!("native and row stream construction differed for {query}"),
                }
            }
        }
    }
}

#[test]
fn json_record_writer_matches_legacy_bytes_for_nested_and_float_values() {
    use crate::common::types::{Value, Variables};
    use crate::execution::stream::Record;
    use ordered_float::OrderedFloat;
    for number in [
        0.0_f64,
        -0.0,
        1.2,
        f64::MAX,
        f64::MIN_POSITIVE,
        1e-12,
        f64::NAN,
        f64::INFINITY,
    ] {
        let mut object = Variables::new();
        object.insert("escaped \" ☃".into(), Value::String("line\nback\\slash".into()));
        object.insert(
            "array".into(),
            Value::Array(vec![Value::Missing, Value::Null, Value::Boolean(false), Value::Int(-7)]),
        );
        let record = Record::new(
            &["nested".into(), "float".into()],
            vec![Value::Object(Box::new(object)), Value::Float(OrderedFloat(number))],
        );
        let legacy = serde_json::Value::Object(
            record
                .to_tuples()
                .into_iter()
                .map(|(name, value)| (name, super::value_to_json(value)))
                .collect(),
        );
        let mut bytes = Vec::new();
        super::write_json_record(&mut bytes, &record).unwrap();
        assert_eq!(bytes, serde_json::to_vec(&legacy).unwrap());
    }
}

#[test]
fn json_record_writer_preserves_order_overwrites_and_io_errors() {
    use crate::common::types::Value;
    use crate::execution::stream::Record;
    let record = Record::new(
        &["a".into(), "b".into(), "a".into()],
        vec![Value::Int(1), Value::String("two".into()), Value::Int(3)],
    );
    let mut bytes = Vec::new();
    super::write_json_record(&mut bytes, &record).unwrap();
    assert_eq!(bytes, br#"{"b":"two","a":3}"#);
    struct FailedWriter;
    impl std::io::Write for FailedWriter {
        fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
            Err(std::io::Error::new(std::io::ErrorKind::BrokenPipe, "closed"))
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    assert_eq!(
        super::write_json_record(FailedWriter, &record)
            .unwrap_err()
            .io_error_kind(),
        Some(std::io::ErrorKind::BrokenPipe)
    );
}
use super::*;
use crate::common::types::Value;
use flate2::Compression;
use flate2::write::GzEncoder;
use std::fs::File;
use std::io::Write;
use tempfile::tempdir;

fn run_to_bytes(
    query_str: &str,
    data_sources: common::types::DataSourceRegistry,
    output_mode: OutputMode,
    threads: usize,
) -> AppResult<Vec<u8>> {
    let q = parse_query_input(query_str)?;
    let registry = Arc::new(functions::register_all()?);
    let node = plan_query(query_str, q, data_sources, registry.clone())?;
    let physical_plan = node.physical();
    let variables = common::types::empty_variables();
    let stream = physical_plan.get_output_with_memory_limit(variables, registry, threads, None)?;
    let mut bytes = Vec::new();
    match output_mode {
        OutputMode::Json => write_json_stream_threaded(&mut bytes, stream, true, query_str, threads)?,
        OutputMode::Ndjson => write_json_stream_threaded(&mut bytes, stream, false, query_str, threads)?,
        OutputMode::Csv => {
            let static_cols = static_plan_columns(&physical_plan);
            write_csv_stream(
                &mut bytes,
                stream,
                query_str,
                threads,
                false,
                static_cols.as_deref(),
                None,
            )?
        }
        OutputMode::Table => {
            let static_cols = static_plan_columns(&physical_plan);
            table_output::write_table_stream(&mut bytes, stream, query_str, static_cols.as_deref(), None)?;
        }
    }
    Ok(bytes)
}

fn run_format_query_to_vec(
    format: &str,
    lines: &[&str],
    query: &str,
) -> AppResult<Vec<Vec<(String, common::types::Value)>>> {
    let dir = tempdir().unwrap();
    let file_path = dir.path().join("test.log");
    let mut file = File::create(file_path.clone()).unwrap();
    for line in lines {
        writeln!(file, "{}", line).unwrap();
    }
    file.sync_all().unwrap();
    drop(file);

    let data_source = common::types::DataSource::File(file_path, format.to_string(), "it".to_string());
    let data_sources: common::types::DataSourceRegistry = vec![("it".to_string(), data_source)].into_iter().collect();
    let result = run_to_vec(query, data_sources, 1);
    dir.close().unwrap();
    result
}

#[test]
fn test_run_explain_mode() {
    let query_str = "select * from it";
    let dir = tempdir().unwrap();
    let file_path = dir.path().join("log_for_test.log");
    let file_format = "squid".to_string();
    let table_name = "it".to_string();
    let mut file = File::create(file_path.clone()).unwrap();
    writeln!(file, r#"1515734740.494      1 [MASKEDIPADDRESS] TCP_DENIED/407 3922 CONNECT d.dropbox.com:443 - HIER_NONE/- text/html"#).unwrap();
    file.sync_all().unwrap();
    drop(file);

    let data_source = common::types::DataSource::File(file_path, file_format.clone(), table_name.clone());
    let data_sources: common::types::DataSourceRegistry = vec![("it".to_string(), data_source)].into_iter().collect();
    explain(query_str, data_sources.clone()).unwrap();
    let rows = run_to_vec(query_str, data_sources, 1).unwrap();

    assert_eq!(
        rows,
        vec![vec![
            (
                "timestamp".to_string(),
                Value::DateTime(chrono::DateTime::parse_from_rfc3339("2018-01-12T05:25:40.494+00:00").unwrap())
            ),
            ("elapsed".to_string(), Value::Int(1)),
            ("remote_host".to_string(), Value::String("MASKEDIPADDRESS".into())),
            ("code_and_status".to_string(), Value::String("TCP_DENIED/407".into())),
            ("bytes".to_string(), Value::Int(3922)),
            ("method".to_string(), Value::String("CONNECT".into())),
            ("url".to_string(), Value::String("d.dropbox.com:443".into())),
            ("rfc931".to_string(), Value::String("-".into())),
            (
                "peer_status_and_peer_host".to_string(),
                Value::String("HIER_NONE/-".into())
            ),
            ("type".to_string(), Value::String("text/html".into())),
        ]]
    );

    dir.close().unwrap();
}

#[test]
fn test_run_real_flat_log() {
    let dir = tempdir().unwrap();
    let file_path = dir.path().join("log_for_test.log");
    let file_format = "elb".to_string();
    let table_name = "it".to_string();
    let mut file = File::create(file_path.clone()).unwrap();
    writeln!(file, r#"2019-06-07T18:45:33.559871Z elb1 78.168.134.92:4586 10.0.0.215:80 0.000036 0.001035 0.000025 200 200 0 42355 "GET https://example.com:443/ HTTP/1.1" "Mozilla/5.0 (Windows NT 5.1) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/46.0.2490.80 Safari/537.36" ECDHE-RSA-AES128-GCM-SHA256 TLSv1.2"#).unwrap();
    file.sync_all().unwrap();
    drop(file);

    let data_source = common::types::DataSource::File(file_path, file_format.clone(), table_name.clone());
    let data_sources: common::types::DataSourceRegistry = vec![("it".to_string(), data_source)].into_iter().collect();
    let bucket_ts = Value::DateTime(chrono::DateTime::parse_from_rfc3339("2019-06-07T18:45:30Z").unwrap());

    let rows = run_to_vec(
        r#"select t, sum(sent_bytes) as s from it group by time_bucket("5 seconds", timestamp) as t order by t asc limit 1"#,
        data_sources.clone(),
        1,
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![vec![
            ("t".to_string(), bucket_ts.clone()),
            ("s".to_string(), Value::Int(42355))
        ]]
    );

    let rows = run_to_vec(
        r#"select time_bucket("5 seconds", timestamp) as t, url_path_bucket(request, 1, "_") as s from it limit 1"#,
        data_sources.clone(),
        1,
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![vec![
            ("t".to_string(), bucket_ts.clone()),
            ("s".to_string(), Value::String("/".into()))
        ]]
    );

    let rows = run_to_vec(
        r#"select time_bucket("5 seconds", timestamp) as t, percentile_disc(0.9) within group (order by backend_processing_time asc) as bps from it group by t"#,
        data_sources.clone(),
        1,
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![vec![
            ("t".to_string(), bucket_ts.clone()),
            ("bps".to_string(), Value::Float(ordered_float::OrderedFloat(0.001035))),
        ]]
    );

    let rows = run_to_vec(
        r#"select time_bucket("5 seconds", timestamp) as t, approx_percentile(0.9) within group (order by backend_processing_time asc) as bps from it group by t"#,
        data_sources.clone(),
        1,
    )
    .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0], ("t".to_string(), bucket_ts));
    assert_eq!(rows[0][1].0, "bps");
    match rows[0][1].1 {
        Value::Float(v) => assert!((v.into_inner() - 0.001035).abs() < 1e-6, "got {v}"),
        ref other => panic!("expected Float for approx_percentile, got {other:?}"),
    }

    dir.close().unwrap();
}

#[test]
fn test_grouped_time_bucket_shorthand_in_batch_and_row_pipelines() {
    let elb_lines = [
        r#"2019-06-07T18:45:33.559871Z elb1 78.168.134.92:4586 10.0.0.215:80 0.000036 0.001035 0.000025 200 200 0 42355 "GET https://example.com:443/ HTTP/1.1" "agent" ECDHE-RSA-AES128-GCM-SHA256 TLSv1.2"#,
        r#"2019-06-07T19:05:33.559871Z elb1 78.168.134.92:4586 10.0.0.215:80 0.000036 0.001035 0.000025 200 200 0 123 "GET https://example.com:443/ HTTP/1.1" "agent" ECDHE-RSA-AES128-GCM-SHA256 TLSv1.2"#,
    ];
    let query = r#"select t, count(*) as n from it group by time_bucket("1d", timestamp) as t order by t asc"#;
    let batch = run_format_query_to_vec("elb", &elb_lines, query).unwrap();
    assert_eq!(
        batch,
        vec![vec![
            (
                "t".to_string(),
                Value::DateTime(chrono::DateTime::parse_from_rfc3339("2019-06-07T00:00:00Z").unwrap()),
            ),
            ("n".to_string(), Value::Int(2)),
        ]]
    );

    let common_lines = [
        r#"127.0.0.1 - frank [10/Oct/2000:13:55:36 -0700] "GET /one HTTP/1.0" 200 10"#,
        r#"127.0.0.1 - frank [10/Oct/2000:23:59:59 -0700] "GET /two HTTP/1.0" 200 20"#,
    ];
    let row = run_format_query_to_vec("clf", &common_lines, query).unwrap();
    assert_eq!(
        row,
        vec![vec![
            (
                "t".to_string(),
                Value::DateTime(chrono::DateTime::parse_from_rfc3339("2000-10-10T00:00:00-07:00").unwrap(),),
            ),
            ("n".to_string(), Value::Int(2)),
        ]]
    );
}

#[test]
fn test_order_by_limit_considers_late_rows_in_batch_pipeline() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("top-n.log");
    let mut file = File::create(path.clone()).unwrap();
    for sent_bytes in (1..=100).rev() {
        writeln!(
            file,
            r#"2019-06-07T18:45:31Z elb1 1.1.1.1:1 2.2.2.2:2 0 0 0 200 200 0 {sent_bytes} "GET https://example.com/ HTTP/1.1" "agent" c t"#
        )
        .unwrap();
    }
    drop(file);
    let data_source = common::types::DataSource::File(path, "elb".to_string(), "it".to_string());
    let data_sources = [("it".to_string(), data_source)].into_iter().collect();
    let rows = run_to_vec(
        "select sent_bytes from it order by sent_bytes asc limit 2",
        data_sources,
        4,
    )
    .unwrap();

    assert_eq!(
        rows,
        vec![
            vec![("sent_bytes".to_string(), Value::Int(1))],
            vec![("sent_bytes".to_string(), Value::Int(2))],
        ]
    );

    let json_lines: Vec<String> = (1..=100).rev().map(|value| format!(r#"{{"x":{value}}}"#)).collect();
    let json_line_refs: Vec<&str> = json_lines.iter().map(String::as_str).collect();
    let row_results =
        run_format_query_to_vec("jsonl", &json_line_refs, "select x from it order by x asc limit 2").unwrap();
    assert_eq!(
        row_results,
        vec![
            vec![("x".to_string(), Value::Int(1))],
            vec![("x".to_string(), Value::Int(2))],
        ]
    );
}

#[test]
fn test_run_real_jsonl_log() {
    let dir = tempdir().unwrap();
    let file_path = dir.path().join("log_for_test.log");
    let file_format = "jsonl".to_string();
    let table_name = "it".to_string();
    let mut file = File::create(file_path.clone()).unwrap();
    writeln!(
        file,
        r#"{{"a": 1, "b": "123", "d": [1, 2, 3], "e": {{"f": {{"g": 2}}}}}}"#
    )
    .unwrap();
    file.sync_all().unwrap();
    drop(file);

    let data_source = common::types::DataSource::File(file_path, file_format.clone(), table_name.clone());
    let data_sources: common::types::DataSourceRegistry = vec![("it".to_string(), data_source)].into_iter().collect();
    let rows = run_to_vec(r#"select b, e.f.g as x from it limit 1"#, data_sources.clone(), 1).unwrap();
    assert_eq!(
        rows,
        vec![vec![
            ("b".to_string(), Value::String("123".into())),
            ("x".to_string(), Value::Int(2)),
        ]]
    );

    let rows = run_to_vec(
        r#"select b, count(e.f.g) as x from it group by b"#,
        data_sources.clone(),
        1,
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![vec![
            ("b".to_string(), Value::String("123".into())),
            ("x".to_string(), Value::Int(1)),
        ]]
    );

    let rows = run_to_vec(
        r#"select x, count(*) as x from it group by d[0] as x"#,
        data_sources.clone(),
        1,
    )
    .unwrap();
    assert_eq!(rows, vec![vec![("x".to_string(), Value::Int(1))]]);

    dir.close().unwrap();
}

#[test]
fn test_run_cross_join_jsonl() {
    let dir = tempdir().unwrap();
    let file_path = dir.path().join("cross_join_test.log");
    let file_format = "jsonl".to_string();
    let table_name = "it".to_string();
    let mut file = File::create(file_path.clone()).unwrap();
    writeln!(file, r#"{{"x": 1}}"#).unwrap();
    writeln!(file, r#"{{"x": 2}}"#).unwrap();
    file.sync_all().unwrap();
    drop(file);

    let data_source = common::types::DataSource::File(file_path, file_format.clone(), table_name.clone());
    let data_sources: common::types::DataSourceRegistry = vec![("it".to_string(), data_source)].into_iter().collect();

    // Self cross join: FROM it AS a CROSS JOIN it AS b
    let rows = run_to_vec(
        r#"select a.x as ax, b.x as bx from it as a cross join it as b"#,
        data_sources.clone(),
        1,
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![
            vec![("ax".to_string(), Value::Int(1)), ("bx".to_string(), Value::Int(1))],
            vec![("ax".to_string(), Value::Int(1)), ("bx".to_string(), Value::Int(2))],
            vec![("ax".to_string(), Value::Int(2)), ("bx".to_string(), Value::Int(1))],
            vec![("ax".to_string(), Value::Int(2)), ("bx".to_string(), Value::Int(2))],
        ]
    );
    // Unaliased colliding output names (`a.x, b.x`) keep the rightmost value in Record.
    let rows = run_to_vec(
        r#"select a.x, b.x from it as a cross join it as b"#,
        data_sources.clone(),
        1,
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![
            vec![("x".to_string(), Value::Int(1))],
            vec![("x".to_string(), Value::Int(2))],
            vec![("x".to_string(), Value::Int(1))],
            vec![("x".to_string(), Value::Int(2))],
        ]
    );

    dir.close().unwrap();
}

#[test]
fn test_run_cross_join_comma_syntax() {
    let dir = tempdir().unwrap();
    let file_path = dir.path().join("cross_join_comma_test.log");
    let file_format = "jsonl".to_string();
    let table_name = "it".to_string();
    let mut file = File::create(file_path.clone()).unwrap();
    writeln!(file, r#"{{"x": 1}}"#).unwrap();
    writeln!(file, r#"{{"x": 2}}"#).unwrap();
    file.sync_all().unwrap();
    drop(file);

    let data_source = common::types::DataSource::File(file_path, file_format.clone(), table_name.clone());
    let data_sources: common::types::DataSourceRegistry = vec![("it".to_string(), data_source)].into_iter().collect();

    // Comma-separated FROM items (implicit cross join)
    let rows = run_to_vec(
        r#"select a.x as ax, b.x as bx from it as a, it as b"#,
        data_sources.clone(),
        1,
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![
            vec![("ax".to_string(), Value::Int(1)), ("bx".to_string(), Value::Int(1))],
            vec![("ax".to_string(), Value::Int(1)), ("bx".to_string(), Value::Int(2))],
            vec![("ax".to_string(), Value::Int(2)), ("bx".to_string(), Value::Int(1))],
            vec![("ax".to_string(), Value::Int(2)), ("bx".to_string(), Value::Int(2))],
        ]
    );

    dir.close().unwrap();
}

#[test]
fn test_run_cross_join_with_where() {
    let dir = tempdir().unwrap();
    let file_path = dir.path().join("cross_join_where_test.log");
    let file_format = "jsonl".to_string();
    let table_name = "it".to_string();
    let mut file = File::create(file_path.clone()).unwrap();
    writeln!(file, r#"{{"x": 1}}"#).unwrap();
    writeln!(file, r#"{{"x": 2}}"#).unwrap();
    writeln!(file, r#"{{"x": 3}}"#).unwrap();
    file.sync_all().unwrap();
    drop(file);

    let data_source = common::types::DataSource::File(file_path, file_format.clone(), table_name.clone());
    let data_sources: common::types::DataSourceRegistry = vec![("it".to_string(), data_source)].into_iter().collect();

    // Cross join with filter
    let rows = run_to_vec(
        r#"select a.x as ax, b.x as bx from it as a cross join it as b where a.x < b.x"#,
        data_sources.clone(),
        1,
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![
            vec![("ax".to_string(), Value::Int(1)), ("bx".to_string(), Value::Int(2))],
            vec![("ax".to_string(), Value::Int(1)), ("bx".to_string(), Value::Int(3))],
            vec![("ax".to_string(), Value::Int(2)), ("bx".to_string(), Value::Int(3))],
        ]
    );

    dir.close().unwrap();
}

#[test]
fn test_run_left_join_jsonl() {
    let dir = tempdir().unwrap();
    let file_path = dir.path().join("left_join_test.log");
    let file_format = "jsonl".to_string();
    let table_name = "it".to_string();
    let mut file = File::create(file_path.clone()).unwrap();
    writeln!(file, r#"{{"x": 1, "y": "a"}}"#).unwrap();
    writeln!(file, r#"{{"x": 2, "y": "b"}}"#).unwrap();
    writeln!(file, r#"{{"x": 3, "y": "c"}}"#).unwrap();
    file.sync_all().unwrap();
    drop(file);

    let data_source = common::types::DataSource::File(file_path, file_format.clone(), table_name.clone());
    let data_sources: common::types::DataSourceRegistry = vec![("it".to_string(), data_source)].into_iter().collect();

    // LEFT JOIN with matching condition - all rows match themselves
    let rows = run_to_vec(
        r#"select a.x as ax, b.x as bx from it as a left join it as b on a.x = b.x"#,
        data_sources.clone(),
        1,
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![
            vec![("ax".to_string(), Value::Int(1)), ("bx".to_string(), Value::Int(1))],
            vec![("ax".to_string(), Value::Int(2)), ("bx".to_string(), Value::Int(2))],
            vec![("ax".to_string(), Value::Int(3)), ("bx".to_string(), Value::Int(3))],
        ]
    );

    dir.close().unwrap();
}

#[test]
fn test_run_left_join_no_match() {
    let dir = tempdir().unwrap();
    let file_path = dir.path().join("left_join_no_match.log");
    let file_format = "jsonl".to_string();
    let table_name = "it".to_string();
    let mut file = File::create(file_path.clone()).unwrap();
    writeln!(file, r#"{{"x": 1}}"#).unwrap();
    writeln!(file, r#"{{"x": 2}}"#).unwrap();
    file.sync_all().unwrap();
    drop(file);

    let data_source = common::types::DataSource::File(file_path, file_format.clone(), table_name.clone());
    let data_sources: common::types::DataSourceRegistry = vec![("it".to_string(), data_source)].into_iter().collect();

    // LEFT JOIN where nothing matches - all right sides should be MISSING (PartiQL qualified unmatched)
    let rows = run_to_vec(
        r#"select a.x as ax, b.x as bx from it as a left join it as b on a.x != a.x"#,
        data_sources.clone(),
        1,
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![
            vec![("ax".to_string(), Value::Int(1)), ("bx".to_string(), Value::Missing)],
            vec![("ax".to_string(), Value::Int(2)), ("bx".to_string(), Value::Missing)],
        ]
    );

    dir.close().unwrap();
}

#[test]
fn test_run_left_outer_join_jsonl() {
    let dir = tempdir().unwrap();
    let file_path = dir.path().join("left_outer_join_test.log");
    let file_format = "jsonl".to_string();
    let table_name = "it".to_string();
    let mut file = File::create(file_path.clone()).unwrap();
    writeln!(file, r#"{{"x": 1}}"#).unwrap();
    writeln!(file, r#"{{"x": 2}}"#).unwrap();
    file.sync_all().unwrap();
    drop(file);

    let data_source = common::types::DataSource::File(file_path, file_format.clone(), table_name.clone());
    let data_sources: common::types::DataSourceRegistry = vec![("it".to_string(), data_source)].into_iter().collect();

    // LEFT OUTER JOIN - should work identically to LEFT JOIN
    let rows = run_to_vec(
        r#"select a.x as ax, b.x as bx from it as a left outer join it as b on a.x = b.x"#,
        data_sources.clone(),
        1,
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![
            vec![("ax".to_string(), Value::Int(1)), ("bx".to_string(), Value::Int(1))],
            vec![("ax".to_string(), Value::Int(2)), ("bx".to_string(), Value::Int(2))],
        ]
    );

    dir.close().unwrap();
}

#[test]
fn test_run_subquery_in_where() {
    let dir = tempdir().unwrap();
    let file_path = dir.path().join("subquery_test.log");
    let file_format = "jsonl".to_string();
    let table_name = "it".to_string();
    let mut file = File::create(file_path.clone()).unwrap();
    writeln!(file, r#"{{"x": 1}}"#).unwrap();
    writeln!(file, r#"{{"x": 2}}"#).unwrap();
    writeln!(file, r#"{{"x": 3}}"#).unwrap();
    file.sync_all().unwrap();
    drop(file);

    let data_source = common::types::DataSource::File(file_path, file_format.clone(), table_name.clone());
    let data_sources: common::types::DataSourceRegistry = vec![("it".to_string(), data_source)].into_iter().collect();

    // Subquery: select rows where x equals the max x. The subquery's `x` is its own table's
    // column, not the outer row's, so only the row holding the maximum passes.
    for threads in [1, 4] {
        let rows = run_to_vec(
            r#"select x from it where x = (select max(x) from it)"#,
            data_sources.clone(),
            threads,
        );
        assert_eq!(
            rows,
            Ok(vec![vec![("x".to_string(), common::types::Value::Int(3))]]),
            "threads {threads}"
        );
    }

    dir.close().unwrap();
}

#[test]
fn test_run_subquery_in_select() {
    let dir = tempdir().unwrap();
    let file_path = dir.path().join("subquery_select_test.log");
    let file_format = "jsonl".to_string();
    let table_name = "it".to_string();
    let mut file = File::create(file_path.clone()).unwrap();
    writeln!(file, r#"{{"x": 1}}"#).unwrap();
    writeln!(file, r#"{{"x": 2}}"#).unwrap();
    file.sync_all().unwrap();
    drop(file);

    let data_source = common::types::DataSource::File(file_path, file_format.clone(), table_name.clone());
    let data_sources: common::types::DataSourceRegistry = vec![("it".to_string(), data_source)].into_iter().collect();

    // Scalar subquery in SELECT: evaluated once, the same total on every row.
    let total = |x: i64| {
        vec![
            ("x".to_string(), common::types::Value::Int(x)),
            ("total".to_string(), common::types::Value::Int(2)),
        ]
    };
    for query in [
        r#"select x, (select count(*) from it) as total from it"#,
        r#"select x, (select max(x) from it) as total from it"#,
    ] {
        let rows = run_to_vec(query, data_sources.clone(), 1);
        assert_eq!(rows, Ok(vec![total(1), total(2)]), "{query}");
    }

    dir.close().unwrap();
}

#[test]
fn test_run_union() {
    let dir = tempdir().unwrap();
    let file_path = dir.path().join("union_test.log");
    let file_format = "jsonl".to_string();
    let table_name = "it".to_string();
    let mut file = File::create(file_path.clone()).unwrap();
    writeln!(file, r#"{{"x": 1}}"#).unwrap();
    writeln!(file, r#"{{"x": 2}}"#).unwrap();
    writeln!(file, r#"{{"x": 3}}"#).unwrap();
    file.sync_all().unwrap();
    drop(file);

    let data_source = common::types::DataSource::File(file_path, file_format.clone(), table_name.clone());
    let data_sources: common::types::DataSourceRegistry = vec![("it".to_string(), data_source)].into_iter().collect();

    // UNION (deduplicates)
    let rows = run_to_vec(
        r#"select x from it where x < 3 union select x from it where x > 1"#,
        data_sources.clone(),
        1,
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![
            vec![("x".to_string(), Value::Int(1))],
            vec![("x".to_string(), Value::Int(2))],
            vec![("x".to_string(), Value::Int(3))],
        ]
    );

    // UNION ALL (keeps duplicates)
    let rows = run_to_vec(
        r#"select x from it where x < 3 union all select x from it where x > 1"#,
        data_sources.clone(),
        1,
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![
            vec![("x".to_string(), Value::Int(1))],
            vec![("x".to_string(), Value::Int(2))],
            vec![("x".to_string(), Value::Int(2))],
            vec![("x".to_string(), Value::Int(3))],
        ]
    );

    dir.close().unwrap();
}

#[test]
fn test_run_intersect() {
    let dir = tempdir().unwrap();
    let file_path = dir.path().join("intersect_test.log");
    let file_format = "jsonl".to_string();
    let table_name = "it".to_string();
    let mut file = File::create(file_path.clone()).unwrap();
    writeln!(file, r#"{{"x": 1}}"#).unwrap();
    writeln!(file, r#"{{"x": 2}}"#).unwrap();
    writeln!(file, r#"{{"x": 3}}"#).unwrap();
    file.sync_all().unwrap();
    drop(file);

    let data_source = common::types::DataSource::File(file_path, file_format.clone(), table_name.clone());
    let data_sources: common::types::DataSourceRegistry = vec![("it".to_string(), data_source)].into_iter().collect();

    let rows = run_to_vec(
        r#"select x from it where x < 3 intersect select x from it where x > 1"#,
        data_sources.clone(),
        1,
    )
    .unwrap();
    assert_eq!(rows, vec![vec![("x".to_string(), Value::Int(2))]]);

    dir.close().unwrap();
}

#[test]
fn test_run_except() {
    let dir = tempdir().unwrap();
    let file_path = dir.path().join("except_test.log");
    let file_format = "jsonl".to_string();
    let table_name = "it".to_string();
    let mut file = File::create(file_path.clone()).unwrap();
    writeln!(file, r#"{{"x": 1}}"#).unwrap();
    writeln!(file, r#"{{"x": 2}}"#).unwrap();
    writeln!(file, r#"{{"x": 3}}"#).unwrap();
    file.sync_all().unwrap();
    drop(file);

    let data_source = common::types::DataSource::File(file_path, file_format.clone(), table_name.clone());
    let data_sources: common::types::DataSourceRegistry = vec![("it".to_string(), data_source)].into_iter().collect();

    let rows = run_to_vec(
        r#"select x from it except select x from it where x > 2"#,
        data_sources.clone(),
        1,
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![
            vec![("x".to_string(), Value::Int(1))],
            vec![("x".to_string(), Value::Int(2))],
        ]
    );

    dir.close().unwrap();
}

// ==================== Comprehensive Integration Tests ====================

#[test]
fn test_integration_mixed_case_keywords() {
    // Verify case-insensitive keywords work throughout
    let dir = tempdir().unwrap();
    let file_path = dir.path().join("integration_case.log");
    let file_format = "jsonl".to_string();
    let table_name = "it".to_string();
    let mut file = File::create(file_path.clone()).unwrap();
    writeln!(file, r#"{{"a": 1, "b": 2}}"#).unwrap();
    writeln!(file, r#"{{"a": 3, "b": 4}}"#).unwrap();
    file.sync_all().unwrap();
    drop(file);

    let data_source = common::types::DataSource::File(file_path, file_format, table_name);
    let data_sources: common::types::DataSourceRegistry = vec![("it".to_string(), data_source)].into_iter().collect();

    // Mixed case: SELECT, FROM, WHERE, AND, LIMIT
    let rows = run_to_vec(
        r#"SELECT a, b FROM it WHERE a > 0 AND b > 0 LIMIT 1"#,
        data_sources.clone(),
        1,
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![vec![("a".to_string(), Value::Int(1)), ("b".to_string(), Value::Int(2))]]
    );

    // Mixed case: ORDER BY, ASC (lowercase order by to avoid OR prefix match)
    let rows = run_to_vec(r#"SELECT a FROM it order by a ASC LIMIT 1"#, data_sources.clone(), 1).unwrap();
    assert_eq!(rows, vec![vec![("a".to_string(), Value::Int(1))]]);

    // Mixed case variant with OR
    let rows = run_to_vec(r#"Select a From it Where a = 1 Or b = 4"#, data_sources.clone(), 1).unwrap();
    assert_eq!(
        rows,
        vec![
            vec![("a".to_string(), Value::Int(1))],
            vec![("a".to_string(), Value::Int(3))],
        ]
    );

    dir.close().unwrap();
}

#[test]
fn test_integration_null_missing_propagation() {
    let dir = tempdir().unwrap();
    let file_path = dir.path().join("integration_null.log");
    let file_format = "jsonl".to_string();
    let table_name = "it".to_string();
    let mut file = File::create(file_path.clone()).unwrap();
    writeln!(file, r#"{{"a": 1, "b": null}}"#).unwrap();
    writeln!(file, r#"{{"a": null, "b": 2}}"#).unwrap();
    writeln!(file, r#"{{"a": 3}}"#).unwrap(); // b is MISSING
    file.sync_all().unwrap();
    drop(file);

    let data_source = common::types::DataSource::File(file_path, file_format, table_name);
    let data_sources: common::types::DataSourceRegistry = vec![("it".to_string(), data_source)].into_iter().collect();

    // IS NULL matches both NULL and MISSING (PartiQL §8)
    let rows = run_to_vec(r#"select a from it where b is null"#, data_sources.clone(), 1).unwrap();
    assert_eq!(
        rows,
        vec![
            vec![("a".to_string(), Value::Int(1))],
            vec![("a".to_string(), Value::Int(3))],
        ]
    );

    // IS NOT MISSING
    let rows = run_to_vec(r#"select a, b from it where b is not missing"#, data_sources.clone(), 1).unwrap();
    assert_eq!(
        rows,
        vec![
            vec![("a".to_string(), Value::Int(1)), ("b".to_string(), Value::Null)],
            vec![("a".to_string(), Value::Null), ("b".to_string(), Value::Int(2))],
        ]
    );

    // COALESCE with NULL/MISSING
    let rows = run_to_vec(r#"select coalesce(b, 0) as b_or_zero from it"#, data_sources.clone(), 1).unwrap();
    assert_eq!(
        rows,
        vec![
            vec![("b_or_zero".to_string(), Value::Int(0))],
            vec![("b_or_zero".to_string(), Value::Int(2))],
            vec![("b_or_zero".to_string(), Value::Int(0))],
        ]
    );

    dir.close().unwrap();
}

#[test]
fn test_integration_case_when() {
    let dir = tempdir().unwrap();
    let file_path = dir.path().join("integration_case_when.log");
    let file_format = "jsonl".to_string();
    let table_name = "it".to_string();
    let mut file = File::create(file_path.clone()).unwrap();
    writeln!(file, r#"{{"x": 1}}"#).unwrap();
    writeln!(file, r#"{{"x": 5}}"#).unwrap();
    writeln!(file, r#"{{"x": 10}}"#).unwrap();
    file.sync_all().unwrap();
    drop(file);

    let data_source = common::types::DataSource::File(file_path, file_format, table_name);
    let data_sources: common::types::DataSourceRegistry = vec![("it".to_string(), data_source)].into_iter().collect();

    // Multi-branch CASE WHEN with ELSE
    let rows = run_to_vec(
        r#"select case when x < 3 then "low" when x < 8 then "mid" else "high" end as category from it"#,
        data_sources.clone(),
        1,
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![
            vec![("category".to_string(), Value::String("low".into()))],
            vec![("category".to_string(), Value::String("mid".into()))],
            vec![("category".to_string(), Value::String("high".into()))],
        ]
    );

    dir.close().unwrap();
}

#[test]
fn test_integration_like_between_in() {
    let dir = tempdir().unwrap();
    let file_path = dir.path().join("integration_operators.log");
    let file_format = "jsonl".to_string();
    let table_name = "it".to_string();
    let mut file = File::create(file_path.clone()).unwrap();
    writeln!(file, r#"{{"name": "alice", "age": 25}}"#).unwrap();
    writeln!(file, r#"{{"name": "bob", "age": 30}}"#).unwrap();
    writeln!(file, r#"{{"name": "carol", "age": 35}}"#).unwrap();
    file.sync_all().unwrap();
    drop(file);

    let data_source = common::types::DataSource::File(file_path, file_format, table_name);
    let data_sources: common::types::DataSourceRegistry = vec![("it".to_string(), data_source)].into_iter().collect();

    // LIKE
    let rows = run_to_vec(r#"select name from it where name like "%ob%""#, data_sources.clone(), 1).unwrap();
    assert_eq!(rows, vec![vec![("name".to_string(), Value::String("bob".into()))]]);

    // BETWEEN
    let rows = run_to_vec(
        r#"select name, age from it where age between 28 and 32"#,
        data_sources.clone(),
        1,
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![vec![
            ("name".to_string(), Value::String("bob".into())),
            ("age".to_string(), Value::Int(30)),
        ]]
    );

    // IN
    let rows = run_to_vec(r#"select name from it where age in (25, 35)"#, data_sources.clone(), 1).unwrap();
    assert_eq!(
        rows,
        vec![
            vec![("name".to_string(), Value::String("alice".into()))],
            vec![("name".to_string(), Value::String("carol".into()))],
        ]
    );

    // NOT LIKE + NOT BETWEEN + NOT IN
    let rows = run_to_vec(
        r#"select name from it where name not like "%a%" and age not between 30 and 40 and age not in (30)"#,
        data_sources.clone(),
        1,
    )
    .unwrap();
    assert!(rows.is_empty(), "expected no matching rows, got {rows:?}");

    dir.close().unwrap();
}

#[test]
fn test_integration_cast_and_concat() {
    let dir = tempdir().unwrap();
    let file_path = dir.path().join("integration_cast.log");
    let file_format = "jsonl".to_string();
    let table_name = "it".to_string();
    let mut file = File::create(file_path.clone()).unwrap();
    writeln!(file, r#"{{"x": "42", "y": "hello"}}"#).unwrap();
    writeln!(file, r#"{{"x": "99", "y": "world"}}"#).unwrap();
    file.sync_all().unwrap();
    drop(file);

    let data_source = common::types::DataSource::File(file_path, file_format, table_name);
    let data_sources: common::types::DataSourceRegistry = vec![("it".to_string(), data_source)].into_iter().collect();

    // CAST to int
    let rows = run_to_vec(r#"select cast(x as int) as xi from it"#, data_sources.clone(), 1).unwrap();
    assert_eq!(
        rows,
        vec![
            vec![("xi".to_string(), Value::Int(42))],
            vec![("xi".to_string(), Value::Int(99))],
        ]
    );

    // String concatenation
    let rows = run_to_vec(r#"select y || " " || x as combined from it"#, data_sources.clone(), 1).unwrap();
    assert_eq!(
        rows,
        vec![
            vec![("combined".to_string(), Value::String("hello 42".into()))],
            vec![("combined".to_string(), Value::String("world 99".into()))],
        ]
    );

    dir.close().unwrap();
}

#[test]
fn test_integration_string_functions() {
    let dir = tempdir().unwrap();
    let file_path = dir.path().join("integration_strings.log");
    let file_format = "jsonl".to_string();
    let table_name = "it".to_string();
    let mut file = File::create(file_path.clone()).unwrap();
    writeln!(file, r#"{{"name": "Hello World"}}"#).unwrap();
    file.sync_all().unwrap();
    drop(file);

    let data_source = common::types::DataSource::File(file_path, file_format, table_name);
    let data_sources: common::types::DataSourceRegistry = vec![("it".to_string(), data_source)].into_iter().collect();

    // UPPER, LOWER, CHAR_LENGTH
    let rows = run_to_vec(
        r#"select upper(name) as u, lower(name) as l, char_length(name) as len from it"#,
        data_sources.clone(),
        1,
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![vec![
            ("u".to_string(), Value::String("HELLO WORLD".into())),
            ("l".to_string(), Value::String("hello world".into())),
            ("len".to_string(), Value::Int(11)),
        ]]
    );

    dir.close().unwrap();
}

#[test]
fn test_integration_distinct_and_order_by() {
    let dir = tempdir().unwrap();
    let file_path = dir.path().join("integration_distinct.log");
    let file_format = "jsonl".to_string();
    let table_name = "it".to_string();
    let mut file = File::create(file_path.clone()).unwrap();
    writeln!(file, r#"{{"x": 3}}"#).unwrap();
    writeln!(file, r#"{{"x": 1}}"#).unwrap();
    writeln!(file, r#"{{"x": 2}}"#).unwrap();
    writeln!(file, r#"{{"x": 1}}"#).unwrap();
    writeln!(file, r#"{{"x": 3}}"#).unwrap();
    file.sync_all().unwrap();
    drop(file);

    let data_source = common::types::DataSource::File(file_path, file_format, table_name);
    let data_sources: common::types::DataSourceRegistry = vec![("it".to_string(), data_source)].into_iter().collect();

    // SELECT DISTINCT with ORDER BY
    let rows = run_to_vec(r#"select distinct x from it order by x asc"#, data_sources.clone(), 1).unwrap();
    assert_eq!(
        rows,
        vec![
            vec![("x".to_string(), Value::Int(1))],
            vec![("x".to_string(), Value::Int(2))],
            vec![("x".to_string(), Value::Int(3))],
        ]
    );

    dir.close().unwrap();
}

#[test]
fn test_integration_join_with_aggregation() {
    let dir = tempdir().unwrap();
    let file_path = dir.path().join("integration_join_agg.log");
    let file_format = "jsonl".to_string();
    let table_name = "it".to_string();
    let mut file = File::create(file_path.clone()).unwrap();
    writeln!(file, r#"{{"id": 1, "val": 10}}"#).unwrap();
    writeln!(file, r#"{{"id": 1, "val": 20}}"#).unwrap();
    writeln!(file, r#"{{"id": 2, "val": 30}}"#).unwrap();
    file.sync_all().unwrap();
    drop(file);

    let data_source = common::types::DataSource::File(file_path, file_format, table_name);
    let data_sources: common::types::DataSourceRegistry = vec![("it".to_string(), data_source)].into_iter().collect();

    // CROSS JOIN
    let rows = run_to_vec(
        r#"select a.id, b.val from it as a cross join it as b limit 3"#,
        data_sources.clone(),
        1,
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![
            vec![("id".to_string(), Value::Int(1)), ("val".to_string(), Value::Int(10))],
            vec![("id".to_string(), Value::Int(1)), ("val".to_string(), Value::Int(20))],
            vec![("id".to_string(), Value::Int(1)), ("val".to_string(), Value::Int(30))],
        ]
    );

    // LEFT JOIN with ON condition
    let rows = run_to_vec(
        r#"select a.id, b.val from it as a left join it as b on a.id = b.id limit 5"#,
        data_sources.clone(),
        1,
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![
            vec![("id".to_string(), Value::Int(1)), ("val".to_string(), Value::Int(10))],
            vec![("id".to_string(), Value::Int(1)), ("val".to_string(), Value::Int(20))],
            vec![("id".to_string(), Value::Int(1)), ("val".to_string(), Value::Int(10))],
            vec![("id".to_string(), Value::Int(1)), ("val".to_string(), Value::Int(20))],
            vec![("id".to_string(), Value::Int(2)), ("val".to_string(), Value::Int(30))],
        ]
    );

    dir.close().unwrap();
}

#[test]
fn test_integration_subquery_and_union() {
    let dir = tempdir().unwrap();
    let file_path = dir.path().join("integration_subquery_union.log");
    let file_format = "jsonl".to_string();
    let table_name = "it".to_string();
    let mut file = File::create(file_path.clone()).unwrap();
    writeln!(file, r#"{{"x": 1}}"#).unwrap();
    writeln!(file, r#"{{"x": 2}}"#).unwrap();
    writeln!(file, r#"{{"x": 3}}"#).unwrap();
    file.sync_all().unwrap();
    drop(file);

    let data_source = common::types::DataSource::File(file_path, file_format, table_name);
    let data_sources: common::types::DataSourceRegistry = vec![("it".to_string(), data_source)].into_iter().collect();

    // Subquery in WHERE: only the row holding the maximum passes.
    let rows = run_to_vec(
        r#"select x from it where x = (select max(x) from it)"#,
        data_sources.clone(),
        1,
    );
    assert_eq!(rows, Ok(vec![vec![("x".to_string(), common::types::Value::Int(3))]]));

    // UNION
    let rows = run_to_vec(
        r#"select x from it where x = 1 union select x from it where x = 3"#,
        data_sources.clone(),
        1,
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![
            vec![("x".to_string(), Value::Int(1))],
            vec![("x".to_string(), Value::Int(3))],
        ]
    );

    // INTERSECT
    let rows = run_to_vec(
        r#"select x from it where x > 1 intersect select x from it where x < 3"#,
        data_sources.clone(),
        1,
    )
    .unwrap();
    assert_eq!(rows, vec![vec![("x".to_string(), Value::Int(2))]]);

    // EXCEPT
    let rows = run_to_vec(
        r#"select x from it except select x from it where x = 2"#,
        data_sources.clone(),
        1,
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![
            vec![("x".to_string(), Value::Int(1))],
            vec![("x".to_string(), Value::Int(3))],
        ]
    );

    dir.close().unwrap();
}

#[test]
fn test_integration_nullif() {
    let dir = tempdir().unwrap();
    let file_path = dir.path().join("integration_nullif.log");
    let file_format = "jsonl".to_string();
    let table_name = "it".to_string();
    let mut file = File::create(file_path.clone()).unwrap();
    writeln!(file, r#"{{"a": 1, "b": 1}}"#).unwrap();
    writeln!(file, r#"{{"a": 2, "b": 3}}"#).unwrap();
    file.sync_all().unwrap();
    drop(file);

    let data_source = common::types::DataSource::File(file_path, file_format, table_name);
    let data_sources: common::types::DataSourceRegistry = vec![("it".to_string(), data_source)].into_iter().collect();

    // NULLIF returns NULL when equal, value when not
    let rows = run_to_vec(r#"select nullif(a, b) as result from it"#, data_sources.clone(), 1).unwrap();
    assert_eq!(
        rows,
        vec![
            vec![("result".to_string(), Value::Null)],
            vec![("result".to_string(), Value::Int(2))],
        ]
    );

    dir.close().unwrap();
}

#[test]
fn test_integration_json_output_mode() {
    let dir = tempdir().unwrap();
    let file_path = dir.path().join("integration_json.log");
    let file_format = "jsonl".to_string();
    let table_name = "it".to_string();
    let mut file = File::create(file_path.clone()).unwrap();
    writeln!(file, r#"{{"x": 1, "y": "hello"}}"#).unwrap();
    writeln!(file, r#"{{"x": 2, "y": "world"}}"#).unwrap();
    file.sync_all().unwrap();
    drop(file);

    let data_source = common::types::DataSource::File(file_path, file_format, table_name);
    let data_sources: common::types::DataSourceRegistry = vec![("it".to_string(), data_source)].into_iter().collect();

    // JSON output mode
    let json_bytes = run_to_bytes(r#"select x, y from it"#, data_sources.clone(), OutputMode::Json, 1).unwrap();
    assert_eq!(
        String::from_utf8(json_bytes).unwrap(),
        "[{\"x\":1,\"y\":\"hello\"},{\"x\":2,\"y\":\"world\"}]\n"
    );

    // NDJSON output mode
    let ndjson_bytes = run_to_bytes(r#"select x, y from it"#, data_sources.clone(), OutputMode::Ndjson, 1).unwrap();
    assert_eq!(
        String::from_utf8(ndjson_bytes).unwrap(),
        "{\"x\":1,\"y\":\"hello\"}\n{\"x\":2,\"y\":\"world\"}\n"
    );

    // CSV output mode
    let csv_bytes = run_to_bytes(r#"select x, y from it"#, data_sources.clone(), OutputMode::Csv, 1).unwrap();
    assert_eq!(String::from_utf8(csv_bytes).unwrap(), "1,hello\n2,world\n");

    // Table output mode (headers + aligned columns, no TTY dependency)
    let table_bytes = run_to_bytes(r#"select x, y from it"#, data_sources.clone(), OutputMode::Table, 1).unwrap();
    assert_eq!(
        String::from_utf8(table_bytes).unwrap(),
        "+---+-------+\n| x | y     |\n+---+-------+\n| 1 | hello |\n| 2 | world |\n+---+-------+\n"
    );

    dir.close().unwrap();
}

#[test]
fn test_integration_nested_path_and_array() {
    let dir = tempdir().unwrap();
    let file_path = dir.path().join("integration_nested.log");
    let file_format = "jsonl".to_string();
    let table_name = "it".to_string();
    let mut file = File::create(file_path.clone()).unwrap();
    writeln!(file, r#"{{"a": {{"b": {{"c": 42}}}}, "d": [10, 20, 30]}}"#).unwrap();
    file.sync_all().unwrap();
    drop(file);

    let data_source = common::types::DataSource::File(file_path, file_format, table_name);
    let data_sources: common::types::DataSourceRegistry = vec![("it".to_string(), data_source)].into_iter().collect();

    // Nested path access
    let rows = run_to_vec(r#"select a.b.c as deep from it"#, data_sources.clone(), 1).unwrap();
    assert_eq!(rows, vec![vec![("deep".to_string(), Value::Int(42))]]);

    // Array index
    let rows = run_to_vec(
        r#"select d[0] as first, d[2] as third from it"#,
        data_sources.clone(),
        1,
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![vec![
            ("first".to_string(), Value::Int(10)),
            ("third".to_string(), Value::Int(30)),
        ]]
    );

    dir.close().unwrap();
}

#[test]
fn test_elb_select_and_where_filter() {
    let lines = &[
        r#"2019-06-07T18:45:33.559871Z elb1 78.168.134.92:4586 10.0.0.215:80 0.000036 0.001035 0.000025 200 200 0 42355 "GET https://example.com:443/path HTTP/1.1" "Mozilla/5.0" ECDHE-RSA-AES128-GCM-SHA256 TLSv1.2 arn:aws:elasticloadbalancing:us-east-1:123456789012:targetgroup/tg1/1234 "Root=1-001""#,
        r#"2019-06-07T18:45:34.559871Z elb1 78.168.134.93:4587 10.0.0.216:80 0.000040 0.002000 0.000030 500 500 0 1024 "GET https://example.com:443/error HTTP/1.1" "Mozilla/5.0" ECDHE-RSA-AES128-GCM-SHA256 TLSv1.2 arn:aws:elasticloadbalancing:us-east-1:123456789012:targetgroup/tg1/1234 "Root=1-002""#,
        r#"2019-06-07T18:45:35.559871Z elb1 78.168.134.94:4588 10.0.0.217:80 0.000050 0.003000 0.000035 200 200 0 8192 "GET https://example.com:443/ok HTTP/1.1" "Mozilla/5.0" ECDHE-RSA-AES128-GCM-SHA256 TLSv1.2 arn:aws:elasticloadbalancing:us-east-1:123456789012:targetgroup/tg1/1234 "Root=1-003""#,
    ];
    let results = run_format_query_to_vec(
        "elb",
        lines,
        r#"SELECT elb_status_code, sent_bytes FROM it WHERE elb_status_code = "200""#,
    )
    .unwrap();
    assert_eq!(results.len(), 2);
    for row in &results {
        let status = &row.iter().find(|(k, _)| k == "elb_status_code").unwrap().1;
        assert_eq!(status, &common::types::Value::String("200".to_string().into()));
    }
}

#[test]
fn test_elb_numeric_aggregation() {
    let lines = &[
        r#"2019-06-07T18:45:33.559871Z elb1 78.168.134.92:4586 10.0.0.215:80 0.000036 0.001035 0.000025 200 200 0 42355 "GET https://example.com:443/a HTTP/1.1" "Mozilla/5.0" ECDHE-RSA-AES128-GCM-SHA256 TLSv1.2 arn:aws:elasticloadbalancing:us-east-1:123456789012:targetgroup/tg1/1234 "Root=1-001""#,
        r#"2019-06-07T18:45:34.559871Z elb1 78.168.134.93:4587 10.0.0.216:80 0.000040 0.002000 0.000030 200 200 0 1024 "GET https://example.com:443/b HTTP/1.1" "Mozilla/5.0" ECDHE-RSA-AES128-GCM-SHA256 TLSv1.2 arn:aws:elasticloadbalancing:us-east-1:123456789012:targetgroup/tg1/1234 "Root=1-002""#,
        r#"2019-06-07T18:45:35.559871Z elb1 78.168.134.94:4588 10.0.0.217:80 0.000050 0.003000 0.000035 500 500 0 8192 "GET https://example.com:443/c HTTP/1.1" "Mozilla/5.0" ECDHE-RSA-AES128-GCM-SHA256 TLSv1.2 arn:aws:elasticloadbalancing:us-east-1:123456789012:targetgroup/tg1/1234 "Root=1-003""#,
        r#"2019-06-07T18:45:36.559871Z elb1 78.168.134.95:4589 10.0.0.218:80 0.000060 0.004000 0.000040 500 500 0 2048 "GET https://example.com:443/d HTTP/1.1" "Mozilla/5.0" ECDHE-RSA-AES128-GCM-SHA256 TLSv1.2 arn:aws:elasticloadbalancing:us-east-1:123456789012:targetgroup/tg1/1234 "Root=1-004""#,
        r#"2019-06-07T18:45:37.559871Z elb1 78.168.134.96:4590 10.0.0.219:80 0.000070 0.005000 0.000045 200 200 0 512 "GET https://example.com:443/e HTTP/1.1" "Mozilla/5.0" ECDHE-RSA-AES128-GCM-SHA256 TLSv1.2 arn:aws:elasticloadbalancing:us-east-1:123456789012:targetgroup/tg1/1234 "Root=1-005""#,
    ];
    let rows = run_format_query_to_vec(
        "elb",
        lines,
        r#"SELECT elb_status_code, sum(backend_processing_time) as total_bpt, sum(sent_bytes) as total_bytes FROM it GROUP BY elb_status_code"#,
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![
            vec![
                ("elb_status_code".to_string(), Value::String("200".into())),
                (
                    "total_bpt".to_string(),
                    Value::Float(ordered_float::OrderedFloat(0.001035_f64 + 0.002 + 0.005)),
                ),
                ("total_bytes".to_string(), Value::Int(43891)),
            ],
            vec![
                ("elb_status_code".to_string(), Value::String("500".into())),
                (
                    "total_bpt".to_string(),
                    Value::Float(ordered_float::OrderedFloat(0.003_f64 + 0.004)),
                ),
                ("total_bytes".to_string(), Value::Int(10240)),
            ],
        ]
    );
}

#[test]
fn test_elb_order_by_timestamp() {
    // Out-of-order timestamps
    let lines = &[
        r#"2019-06-07T18:45:35.559871Z elb1 78.168.134.94:4588 10.0.0.217:80 0.000050 0.003000 0.000035 200 200 0 8192 "GET https://example.com:443/c HTTP/1.1" "Mozilla/5.0" ECDHE-RSA-AES128-GCM-SHA256 TLSv1.2 arn:aws:elasticloadbalancing:us-east-1:123456789012:targetgroup/tg1/1234 "Root=1-003""#,
        r#"2019-06-07T18:45:33.559871Z elb1 78.168.134.92:4586 10.0.0.215:80 0.000036 0.001035 0.000025 200 200 0 42355 "GET https://example.com:443/a HTTP/1.1" "Mozilla/5.0" ECDHE-RSA-AES128-GCM-SHA256 TLSv1.2 arn:aws:elasticloadbalancing:us-east-1:123456789012:targetgroup/tg1/1234 "Root=1-001""#,
        r#"2019-06-07T18:45:34.559871Z elb1 78.168.134.93:4587 10.0.0.216:80 0.000040 0.002000 0.000030 200 200 0 1024 "GET https://example.com:443/b HTTP/1.1" "Mozilla/5.0" ECDHE-RSA-AES128-GCM-SHA256 TLSv1.2 arn:aws:elasticloadbalancing:us-east-1:123456789012:targetgroup/tg1/1234 "Root=1-002""#,
    ];
    let rows = run_format_query_to_vec("elb", lines, r#"SELECT timestamp FROM it ORDER BY timestamp ASC"#).unwrap();
    assert_eq!(
        rows,
        vec![
            vec![(
                "timestamp".to_string(),
                Value::DateTime(chrono::DateTime::parse_from_rfc3339("2019-06-07T18:45:33.559871Z").unwrap()),
            )],
            vec![(
                "timestamp".to_string(),
                Value::DateTime(chrono::DateTime::parse_from_rfc3339("2019-06-07T18:45:34.559871Z").unwrap()),
            )],
            vec![(
                "timestamp".to_string(),
                Value::DateTime(chrono::DateTime::parse_from_rfc3339("2019-06-07T18:45:35.559871Z").unwrap()),
            )],
        ]
    );
}

#[test]
fn test_elb_limit_with_order() {
    let lines = &[
        r#"2019-06-07T18:45:33.559871Z elb1 78.168.134.92:4586 10.0.0.215:80 0.000036 0.001035 0.000025 200 200 0 100 "GET https://example.com:443/a HTTP/1.1" "Mozilla/5.0" ECDHE-RSA-AES128-GCM-SHA256 TLSv1.2 arn:aws:elasticloadbalancing:us-east-1:123456789012:targetgroup/tg1/1234 "Root=1-001""#,
        r#"2019-06-07T18:45:34.559871Z elb1 78.168.134.93:4587 10.0.0.216:80 0.000040 0.002000 0.000030 200 200 0 500 "GET https://example.com:443/b HTTP/1.1" "Mozilla/5.0" ECDHE-RSA-AES128-GCM-SHA256 TLSv1.2 arn:aws:elasticloadbalancing:us-east-1:123456789012:targetgroup/tg1/1234 "Root=1-002""#,
        r#"2019-06-07T18:45:35.559871Z elb1 78.168.134.94:4588 10.0.0.217:80 0.000050 0.003000 0.000035 200 200 0 300 "GET https://example.com:443/c HTTP/1.1" "Mozilla/5.0" ECDHE-RSA-AES128-GCM-SHA256 TLSv1.2 arn:aws:elasticloadbalancing:us-east-1:123456789012:targetgroup/tg1/1234 "Root=1-003""#,
        r#"2019-06-07T18:45:36.559871Z elb1 78.168.134.95:4589 10.0.0.218:80 0.000060 0.004000 0.000040 200 200 0 900 "GET https://example.com:443/d HTTP/1.1" "Mozilla/5.0" ECDHE-RSA-AES128-GCM-SHA256 TLSv1.2 arn:aws:elasticloadbalancing:us-east-1:123456789012:targetgroup/tg1/1234 "Root=1-004""#,
        r#"2019-06-07T18:45:37.559871Z elb1 78.168.134.96:4590 10.0.0.219:80 0.000070 0.005000 0.000045 200 200 0 200 "GET https://example.com:443/e HTTP/1.1" "Mozilla/5.0" ECDHE-RSA-AES128-GCM-SHA256 TLSv1.2 arn:aws:elasticloadbalancing:us-east-1:123456789012:targetgroup/tg1/1234 "Root=1-005""#,
    ];
    let rows = run_format_query_to_vec(
        "elb",
        lines,
        r#"SELECT sent_bytes FROM it ORDER BY sent_bytes DESC LIMIT 2"#,
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![
            vec![("sent_bytes".to_string(), Value::Int(900))],
            vec![("sent_bytes".to_string(), Value::Int(500))],
        ]
    );
}

#[test]
fn test_alb_filter_by_type() {
    let lines = &[
        r#"http 2018-07-02T22:23:00.186641Z app/my-loadbalancer/50dc6c495c0c9188 192.168.131.39:2817 10.0.0.1:80 0.000 0.001 0.000 200 200 34 366 "GET http://www.example.com:80/ HTTP/1.1" "curl/7.46.0" - - arn:aws:elasticloadbalancing:us-east-2:123456789012:targetgroup/my-targets/73e2d6bc24d8a067 "Root=1-001" "-" "-" 0 2018-07-02T22:22:48.364000Z "forward" "-" "-""#,
        r#"https 2018-07-02T22:23:01.186641Z app/my-loadbalancer/50dc6c495c0c9188 192.168.131.40:2818 10.0.0.2:80 0.001 0.002 0.001 200 200 50 512 "GET https://www.example.com:443/ HTTP/1.1" "curl/7.46.0" ECDHE-RSA-AES128-GCM-SHA256 TLSv1.2 arn:aws:elasticloadbalancing:us-east-2:123456789012:targetgroup/my-targets/73e2d6bc24d8a067 "Root=1-002" "www.example.com" "arn:aws:acm:cert/123" 1 2018-07-02T22:22:49.364000Z "forward" "-" "-""#,
        r#"h2 2018-07-02T22:23:02.186641Z app/my-loadbalancer/50dc6c495c0c9188 192.168.131.41:2819 10.0.0.3:80 0.002 0.003 0.002 301 301 0 128 "GET https://www.example.com:443/redirect HTTP/1.1" "curl/7.46.0" ECDHE-RSA-AES128-GCM-SHA256 TLSv1.2 arn:aws:elasticloadbalancing:us-east-2:123456789012:targetgroup/my-targets/73e2d6bc24d8a067 "Root=1-003" "www.example.com" "arn:aws:acm:cert/456" 2 2018-07-02T22:22:50.364000Z "forward" "-" "-""#,
    ];
    let results = run_format_query_to_vec(
        "alb",
        lines,
        r#"SELECT type, elb_status_code FROM it WHERE type = "https""#,
    )
    .unwrap();
    assert_eq!(results.len(), 1);
    let type_val = &results[0].iter().find(|(k, _)| k == "type").unwrap().1;
    assert_eq!(type_val, &common::types::Value::String("https".to_string().into()));
}

#[test]
fn test_alb_aggregate_processing_times() {
    let lines = &[
        r#"http 2018-07-02T22:23:00.186641Z app/lb/1 192.168.1.1:1000 10.0.0.1:80 0.001 0.010 0.001 200 200 100 1000 "GET http://www.example.com:80/a HTTP/1.1" "curl/7.46.0" - - arn:aws:elasticloadbalancing:us-east-2:123456789012:targetgroup/tg/1 "Root=1-001" "-" "-" 0 2018-07-02T22:22:48.364000Z "forward" "-" "-""#,
        r#"http 2018-07-02T22:23:01.186641Z app/lb/1 192.168.1.2:1001 10.0.0.2:80 0.002 0.020 0.002 200 200 200 2000 "GET http://www.example.com:80/b HTTP/1.1" "curl/7.46.0" - - arn:aws:elasticloadbalancing:us-east-2:123456789012:targetgroup/tg/1 "Root=1-002" "-" "-" 0 2018-07-02T22:22:49.364000Z "forward" "-" "-""#,
        r#"http 2018-07-02T22:23:02.186641Z app/lb/1 192.168.1.3:1002 10.0.0.3:80 0.003 0.030 0.003 500 500 300 3000 "GET http://www.example.com:80/c HTTP/1.1" "curl/7.46.0" - - arn:aws:elasticloadbalancing:us-east-2:123456789012:targetgroup/tg/1 "Root=1-003" "-" "-" 0 2018-07-02T22:22:50.364000Z "forward" "-" "-""#,
        r#"http 2018-07-02T22:23:03.186641Z app/lb/1 192.168.1.4:1003 10.0.0.4:80 0.004 0.040 0.004 500 500 400 4000 "GET http://www.example.com:80/d HTTP/1.1" "curl/7.46.0" - - arn:aws:elasticloadbalancing:us-east-2:123456789012:targetgroup/tg/1 "Root=1-004" "-" "-" 0 2018-07-02T22:22:51.364000Z "forward" "-" "-""#,
        r#"http 2018-07-02T22:23:04.186641Z app/lb/1 192.168.1.5:1004 10.0.0.5:80 0.005 0.050 0.005 200 200 500 5000 "GET http://www.example.com:80/e HTTP/1.1" "curl/7.46.0" - - arn:aws:elasticloadbalancing:us-east-2:123456789012:targetgroup/tg/1 "Root=1-005" "-" "-" 0 2018-07-02T22:22:52.364000Z "forward" "-" "-""#,
    ];
    let rows = run_format_query_to_vec(
        "alb",
        lines,
        r#"SELECT elb_status_code, sum(request_processing_time) as total_rpt FROM it GROUP BY elb_status_code"#,
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![
            vec![
                ("elb_status_code".to_string(), Value::String("200".into())),
                (
                    "total_rpt".to_string(),
                    Value::Float(ordered_float::OrderedFloat(0.001_f64 + 0.002 + 0.005)),
                ),
            ],
            vec![
                ("elb_status_code".to_string(), Value::String("500".into())),
                (
                    "total_rpt".to_string(),
                    Value::Float(ordered_float::OrderedFloat(0.003_f64 + 0.004)),
                ),
            ],
        ]
    );
}

#[test]
fn test_alb_order_by_received_bytes() {
    let lines = &[
        r#"http 2018-07-02T22:23:00.186641Z app/lb/1 192.168.1.1:1000 10.0.0.1:80 0.001 0.010 0.001 200 200 100 1000 "GET http://www.example.com:80/a HTTP/1.1" "curl/7.46.0" - - arn:aws:elasticloadbalancing:us-east-2:123456789012:targetgroup/tg/1 "Root=1-001" "-" "-" 0 2018-07-02T22:22:48.364000Z "forward" "-" "-""#,
        r#"http 2018-07-02T22:23:01.186641Z app/lb/1 192.168.1.2:1001 10.0.0.2:80 0.002 0.020 0.002 200 200 500 2000 "GET http://www.example.com:80/b HTTP/1.1" "curl/7.46.0" - - arn:aws:elasticloadbalancing:us-east-2:123456789012:targetgroup/tg/1 "Root=1-002" "-" "-" 0 2018-07-02T22:22:49.364000Z "forward" "-" "-""#,
        r#"http 2018-07-02T22:23:02.186641Z app/lb/1 192.168.1.3:1002 10.0.0.3:80 0.003 0.030 0.003 200 200 300 3000 "GET http://www.example.com:80/c HTTP/1.1" "curl/7.46.0" - - arn:aws:elasticloadbalancing:us-east-2:123456789012:targetgroup/tg/1 "Root=1-003" "-" "-" 0 2018-07-02T22:22:50.364000Z "forward" "-" "-""#,
        r#"http 2018-07-02T22:23:03.186641Z app/lb/1 192.168.1.4:1003 10.0.0.4:80 0.004 0.040 0.004 200 200 50 4000 "GET http://www.example.com:80/d HTTP/1.1" "curl/7.46.0" - - arn:aws:elasticloadbalancing:us-east-2:123456789012:targetgroup/tg/1 "Root=1-004" "-" "-" 0 2018-07-02T22:22:51.364000Z "forward" "-" "-""#,
        r#"http 2018-07-02T22:23:04.186641Z app/lb/1 192.168.1.5:1004 10.0.0.5:80 0.005 0.050 0.005 200 200 800 5000 "GET http://www.example.com:80/e HTTP/1.1" "curl/7.46.0" - - arn:aws:elasticloadbalancing:us-east-2:123456789012:targetgroup/tg/1 "Root=1-005" "-" "-" 0 2018-07-02T22:22:52.364000Z "forward" "-" "-""#,
    ];
    let rows = run_format_query_to_vec(
        "alb",
        lines,
        r#"SELECT received_bytes FROM it ORDER BY received_bytes DESC LIMIT 3"#,
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![
            vec![("received_bytes".to_string(), Value::Int(800))],
            vec![("received_bytes".to_string(), Value::Int(500))],
            vec![("received_bytes".to_string(), Value::Int(300))],
        ]
    );
}

#[test]
fn test_s3_filter_by_operation() {
    let lines = &[
        r#"owner1 mybucket [06/Feb/2019:00:00:38 +0000] 192.0.2.3 owner1 REQ001 REST.GET.OBJECT images/photo.jpg "GET /mybucket/images/photo.jpg HTTP/1.1" 200 - 1024 1024 50 10 "-" "aws-sdk/1.0" - abc1= SigV4 ECDHE-RSA-AES128-GCM-SHA256 AuthHeader mybucket.s3.amazonaws.com TLSv1.2"#,
        r#"owner1 mybucket [06/Feb/2019:00:01:00 +0000] 192.0.2.4 owner1 REQ002 REST.PUT.OBJECT docs/report.pdf "PUT /mybucket/docs/report.pdf HTTP/1.1" 200 - 2048 2048 60 20 "-" "aws-sdk/1.0" - abc2= SigV4 ECDHE-RSA-AES128-GCM-SHA256 AuthHeader mybucket.s3.amazonaws.com TLSv1.2"#,
        r#"owner1 mybucket [06/Feb/2019:00:02:00 +0000] 192.0.2.5 owner1 REQ003 REST.GET.OBJECT data/export.csv "GET /mybucket/data/export.csv HTTP/1.1" 200 - 4096 4096 70 30 "-" "aws-sdk/1.0" - abc3= SigV4 ECDHE-RSA-AES128-GCM-SHA256 AuthHeader mybucket.s3.amazonaws.com TLSv1.2"#,
        r#"owner1 mybucket [06/Feb/2019:00:03:00 +0000] 192.0.2.6 owner1 REQ004 REST.DELETE.OBJECT old/file.tmp "DELETE /mybucket/old/file.tmp HTTP/1.1" 204 - - - 40 15 "-" "aws-sdk/1.0" - abc4= SigV4 ECDHE-RSA-AES128-GCM-SHA256 AuthHeader mybucket.s3.amazonaws.com TLSv1.2"#,
        r#"owner1 mybucket [06/Feb/2019:00:04:00 +0000] 192.0.2.7 owner1 REQ005 REST.GET.OBJECT images/logo.png "GET /mybucket/images/logo.png HTTP/1.1" 200 - 512 512 30 5 "-" "aws-sdk/1.0" - abc5= SigV4 ECDHE-RSA-AES128-GCM-SHA256 AuthHeader mybucket.s3.amazonaws.com TLSv1.2"#,
    ];
    let results = run_format_query_to_vec(
        "s3",
        lines,
        r#"SELECT operation, http_status FROM it WHERE operation = "REST.GET.OBJECT""#,
    )
    .unwrap();
    assert_eq!(results.len(), 3);
    for row in &results {
        let op = &row.iter().find(|(k, _)| k == "operation").unwrap().1;
        assert_eq!(op, &common::types::Value::String("REST.GET.OBJECT".to_string().into()));
    }
}

#[test]
fn test_s3_dash_placeholders() {
    let lines = &[
        r#"owner1 mybucket [06/Feb/2019:00:00:38 +0000] 192.0.2.3 owner1 REQ001 REST.GET.OBJECT key1 "GET /mybucket/key1 HTTP/1.1" 200 - 1024 1024 50 10 "-" "aws-sdk/1.0" - abc1= SigV4 ECDHE-RSA-AES128-GCM-SHA256 AuthHeader mybucket.s3.amazonaws.com TLSv1.2"#,
        r#"owner1 mybucket [06/Feb/2019:00:01:00 +0000] 192.0.2.4 owner1 REQ002 REST.GET.OBJECT key2 "GET /mybucket/key2 HTTP/1.1" 403 AccessDenied 0 0 10 5 "-" "aws-sdk/1.0" - abc2= SigV4 ECDHE-RSA-AES128-GCM-SHA256 AuthHeader mybucket.s3.amazonaws.com TLSv1.2"#,
        r#"owner1 mybucket [06/Feb/2019:00:02:00 +0000] 192.0.2.5 owner1 REQ003 REST.GET.OBJECT key3 "GET /mybucket/key3 HTTP/1.1" 200 - 2048 2048 60 20 "-" "aws-sdk/1.0" - abc3= SigV4 ECDHE-RSA-AES128-GCM-SHA256 AuthHeader mybucket.s3.amazonaws.com TLSv1.2"#,
    ];
    let rows = run_format_query_to_vec(
        "s3",
        lines,
        r#"SELECT error_code, refererr FROM it WHERE error_code = "-""#,
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![
            vec![
                ("error_code".to_string(), Value::String("-".into())),
                ("refererr".to_string(), Value::String("-".into())),
            ],
            vec![
                ("error_code".to_string(), Value::String("-".into())),
                ("refererr".to_string(), Value::String("-".into())),
            ],
        ]
    );
}

#[test]
fn test_s3_group_by_http_status() {
    let lines = &[
        r#"owner1 bkt [01/Jan/2020:00:00:00 +0000] 10.0.0.1 owner1 R1 REST.GET.OBJECT k1 "GET /bkt/k1 HTTP/1.1" 200 - 100 100 10 5 "-" "sdk/1" - a= SigV4 AES AuthHeader bkt.s3.amazonaws.com TLSv1.2"#,
        r#"owner1 bkt [01/Jan/2020:00:01:00 +0000] 10.0.0.2 owner1 R2 REST.GET.OBJECT k2 "GET /bkt/k2 HTTP/1.1" 200 - 200 200 20 10 "-" "sdk/1" - b= SigV4 AES AuthHeader bkt.s3.amazonaws.com TLSv1.2"#,
        r#"owner1 bkt [01/Jan/2020:00:02:00 +0000] 10.0.0.3 owner1 R3 REST.GET.OBJECT k3 "GET /bkt/k3 HTTP/1.1" 403 AccessDenied 0 0 5 2 "-" "sdk/1" - c= SigV4 AES AuthHeader bkt.s3.amazonaws.com TLSv1.2"#,
        r#"owner1 bkt [01/Jan/2020:00:03:00 +0000] 10.0.0.4 owner1 R4 REST.GET.OBJECT k4 "GET /bkt/k4 HTTP/1.1" 200 - 300 300 30 15 "-" "sdk/1" - d= SigV4 AES AuthHeader bkt.s3.amazonaws.com TLSv1.2"#,
        r#"owner1 bkt [01/Jan/2020:00:04:00 +0000] 10.0.0.5 owner1 R5 REST.GET.OBJECT k5 "GET /bkt/k5 HTTP/1.1" 404 NoSuchKey 0 0 8 3 "-" "sdk/1" - e= SigV4 AES AuthHeader bkt.s3.amazonaws.com TLSv1.2"#,
        r#"owner1 bkt [01/Jan/2020:00:05:00 +0000] 10.0.0.6 owner1 R6 REST.GET.OBJECT k6 "GET /bkt/k6 HTTP/1.1" 403 AccessDenied 0 0 6 2 "-" "sdk/1" - f= SigV4 AES AuthHeader bkt.s3.amazonaws.com TLSv1.2"#,
        r#"owner1 bkt [01/Jan/2020:00:06:00 +0000] 10.0.0.7 owner1 R7 REST.GET.OBJECT k7 "GET /bkt/k7 HTTP/1.1" 200 - 400 400 40 20 "-" "sdk/1" - g= SigV4 AES AuthHeader bkt.s3.amazonaws.com TLSv1.2"#,
        r#"owner1 bkt [01/Jan/2020:00:07:00 +0000] 10.0.0.8 owner1 R8 REST.GET.OBJECT k8 "GET /bkt/k8 HTTP/1.1" 404 NoSuchKey 0 0 9 4 "-" "sdk/1" - h= SigV4 AES AuthHeader bkt.s3.amazonaws.com TLSv1.2"#,
    ];
    let rows = run_format_query_to_vec(
        "s3",
        lines,
        r#"SELECT http_status, count(*) as cnt FROM it GROUP BY http_status ORDER BY http_status ASC"#,
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![
            vec![
                ("http_status".to_string(), Value::Int(200)),
                ("cnt".to_string(), Value::Int(4)),
            ],
            vec![
                ("http_status".to_string(), Value::Int(403)),
                ("cnt".to_string(), Value::Int(2)),
            ],
            vec![
                ("http_status".to_string(), Value::Int(404)),
                ("cnt".to_string(), Value::Int(2)),
            ],
        ]
    );
}

#[test]
fn test_s3_typed_schema_time_bucket_and_numeric_aggregates() {
    let lines = &[
        r#"owner1 mybucket [06/Feb/2019:00:00:38 +0000] 192.0.2.3 owner1 REQ001 REST.GET.OBJECT key1 "GET /mybucket/key1 HTTP/1.1" 200 - 1024 1024 50 10 "-" "aws-sdk/1.0" - abc1= SigV4 ECDHE-RSA-AES128-GCM-SHA256 AuthHeader mybucket.s3.amazonaws.com TLSv1.2"#,
        r#"owner1 mybucket [06/Feb/2019:00:02:15 +0000] 192.0.2.4 owner1 REQ002 REST.PUT.OBJECT key2 "PUT /mybucket/key2 HTTP/1.1" 200 - - 4096 70 20 "-" "aws-sdk/1.0" - abc2= SigV4 ECDHE-RSA-AES128-GCM-SHA256 AuthHeader mybucket.s3.amazonaws.com TLSv1.2"#,
        r#"owner1 mybucket [06/Feb/2019:00:05:10 +0000] 192.0.2.5 owner1 REQ003 REST.GET.OBJECT key3 "GET /mybucket/key3 HTTP/1.1" 404 NoSuchKey 256 - 30 - "-" "aws-sdk/1.0" - abc3= SigV4 ECDHE-RSA-AES128-GCM-SHA256 AuthHeader mybucket.s3.amazonaws.com TLSv1.2"#,
        r#"owner1 mybucket [06/Feb/2019:00:06:00 +0000] 192.0.2.6 owner1 REQ004 REST.GET.OBJECT key4 "GET /mybucket/key4 HTTP/1.1" 200 - 512 512 40 15 "-" "aws-sdk/1.0" - abc4= SigV4 ECDHE-RSA-AES128-GCM-SHA256 AuthHeader mybucket.s3.amazonaws.com TLSv1.2"#,
    ];
    let rows = run_format_query_to_vec(
        "s3",
        lines,
        r#"SELECT time_bucket('5 minutes', time) tb, sum(bytes_sent) total_bytes, sum(object_size) total_obj, count(*) cnt FROM it WHERE http_status = 200 GROUP BY tb ORDER BY tb ASC"#,
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![
            vec![
                (
                    "tb".to_string(),
                    Value::DateTime(chrono::DateTime::parse_from_rfc3339("2019-02-06T00:00:00+00:00").unwrap())
                ),
                ("total_bytes".to_string(), Value::Int(1024)),
                ("total_obj".to_string(), Value::Int(5120)),
                ("cnt".to_string(), Value::Int(2)),
            ],
            vec![
                (
                    "tb".to_string(),
                    Value::DateTime(chrono::DateTime::parse_from_rfc3339("2019-02-06T00:05:00+00:00").unwrap())
                ),
                ("total_bytes".to_string(), Value::Int(512)),
                ("total_obj".to_string(), Value::Int(512)),
                ("cnt".to_string(), Value::Int(1)),
            ],
        ]
    );

    // Dash placeholders in numeric S3 columns become NULL rather than failing.
    let null_rows = run_format_query_to_vec(
        "s3",
        lines,
        r#"SELECT request_id, bytes_sent, object_size, turn_around_time FROM it WHERE bytes_sent IS NULL OR turn_around_time IS NULL ORDER BY request_id ASC"#,
    )
    .unwrap();
    assert_eq!(
        null_rows,
        vec![
            vec![
                ("request_id".to_string(), Value::String("REQ002".into())),
                ("bytes_sent".to_string(), Value::Null),
                ("object_size".to_string(), Value::Int(4096)),
                ("turn_around_time".to_string(), Value::Int(20)),
            ],
            vec![
                ("request_id".to_string(), Value::String("REQ003".into())),
                ("bytes_sent".to_string(), Value::Int(256)),
                ("object_size".to_string(), Value::Null),
                ("turn_around_time".to_string(), Value::Null),
            ],
        ]
    );
}

#[test]
fn test_squid_typed_schema_time_bucket_and_numeric_aggregates() {
    let lines = &[
        r#"1515734740.494      1 [192.168.1.1] TCP_DENIED/407 3922 CONNECT d.dropbox.com:443 - HIER_NONE/- text/html"#,
        r#"1515734750.250     19 [192.168.1.2] TCP_MISS/200 1000 GET http://www.google.com/ - HIER_DIRECT/216.58.214.196 text/html"#,
        r#"1515734801.274  60719 [192.168.1.3] TCP_TUNNEL/200 3790 CONNECT d.dropbox.com:443 erik HIER_DIRECT/162.125.34.6 -"#,
        r#"1515734810.000      - [192.168.1.4] TCP_MISS/200 - GET http://example.com/ - HIER_DIRECT/93.184.216.34 text/html"#,
    ];
    let rows = run_format_query_to_vec(
        "squid",
        lines,
        r#"SELECT time_bucket('1 minute', timestamp) bucket, sum(bytes) total_bytes, sum(elapsed) total_ms, count(*) cnt FROM it GROUP BY bucket ORDER BY bucket ASC"#,
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![
            vec![
                (
                    "bucket".to_string(),
                    Value::DateTime(chrono::DateTime::parse_from_rfc3339("2018-01-12T05:25:00+00:00").unwrap())
                ),
                ("total_bytes".to_string(), Value::Int(4922)),
                ("total_ms".to_string(), Value::Int(20)),
                ("cnt".to_string(), Value::Int(2)),
            ],
            vec![
                (
                    "bucket".to_string(),
                    Value::DateTime(chrono::DateTime::parse_from_rfc3339("2018-01-12T05:26:00+00:00").unwrap())
                ),
                ("total_bytes".to_string(), Value::Int(3790)),
                ("total_ms".to_string(), Value::Int(60719)),
                ("cnt".to_string(), Value::Int(2)),
            ],
        ]
    );
}

#[test]
fn test_s3_string_functions() {
    let lines = &[
        r#"owner1 MyBucket [06/Feb/2019:00:00:38 +0000] 192.0.2.3 owner1 REQ001 REST.GET.OBJECT key1 "GET /MyBucket/key1 HTTP/1.1" 200 - 1024 1024 50 10 "-" "aws-sdk/1.0" - abc1= SigV4 ECDHE-RSA-AES128-GCM-SHA256 AuthHeader MyBucket.s3.amazonaws.com TLSv1.2"#,
        r#"owner1 AnotherBucket [06/Feb/2019:00:01:00 +0000] 192.0.2.4 owner1 REQ002 REST.PUT.OBJECT key2 "PUT /AnotherBucket/key2 HTTP/1.1" 200 - 2048 2048 60 20 "-" "aws-sdk/1.0" - abc2= SigV4 ECDHE-RSA-AES128-GCM-SHA256 AuthHeader AnotherBucket.s3.amazonaws.com TLSv1.2"#,
        r#"owner1 ThirdBucket [06/Feb/2019:00:02:00 +0000] 192.0.2.5 owner1 REQ003 REST.GET.VERSIONING key3 "GET /ThirdBucket/key3 HTTP/1.1" 200 - 512 512 30 5 "-" "aws-sdk/1.0" - abc3= SigV4 ECDHE-RSA-AES128-GCM-SHA256 AuthHeader ThirdBucket.s3.amazonaws.com TLSv1.2"#,
    ];
    let rows = run_format_query_to_vec(
        "s3",
        lines,
        r#"SELECT upper(operation) as op_upper, lower(bucket) as bucket_lower FROM it"#,
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![
            vec![
                ("op_upper".to_string(), Value::String("REST.GET.OBJECT".into())),
                ("bucket_lower".to_string(), Value::String("mybucket".into())),
            ],
            vec![
                ("op_upper".to_string(), Value::String("REST.PUT.OBJECT".into())),
                ("bucket_lower".to_string(), Value::String("anotherbucket".into())),
            ],
            vec![
                ("op_upper".to_string(), Value::String("REST.GET.VERSIONING".into())),
                ("bucket_lower".to_string(), Value::String("thirdbucket".into())),
            ],
        ]
    );
}

#[test]
fn test_squid_filter_by_method() {
    let lines = &[
        r#"1515734740.494      1 [192.168.1.1] TCP_DENIED/407 3922 CONNECT d.dropbox.com:443 - HIER_NONE/- text/html"#,
        r#"1515734741.100      5 [192.168.1.2] TCP_MISS/200 15234 GET http://www.google.com/ - HIER_DIRECT/216.58.214.196 text/html"#,
        r#"1515734742.200     10 [192.168.1.3] TCP_MISS/200 8432 POST http://api.example.com/data - HIER_DIRECT/93.184.216.34 application/json"#,
        r#"1515734743.300      2 [192.168.1.4] TCP_HIT/200 12045 GET http://www.github.com/ - HIER_DIRECT/140.82.121.3 text/html"#,
        r#"1515734744.400      3 [192.168.1.5] TCP_DENIED/403 2100 CONNECT slack.com:443 - HIER_NONE/- text/html"#,
    ];
    let results =
        run_format_query_to_vec("squid", lines, r#"SELECT method, url FROM it WHERE method = "GET""#).unwrap();
    assert_eq!(results.len(), 2);
    for row in &results {
        let method = &row.iter().find(|(k, _)| k == "method").unwrap().1;
        assert_eq!(method, &common::types::Value::String("GET".to_string().into()));
    }
}

#[test]
fn test_squid_like_on_url() {
    let lines = &[
        r#"1515734740.494      1 [192.168.1.1] TCP_DENIED/407 3922 CONNECT d.dropbox.com:443 - HIER_NONE/- text/html"#,
        r#"1515734741.100      5 [192.168.1.2] TCP_MISS/200 15234 GET http://www.google.com/ - HIER_DIRECT/216.58.214.196 text/html"#,
        r#"1515734742.200     10 [192.168.1.3] TCP_MISS/200 8432 GET http://www.github.com/ - HIER_DIRECT/140.82.121.3 text/html"#,
        r#"1515734743.300      2 [192.168.1.4] TCP_DENIED/407 4100 CONNECT dl.dropbox.com:443 - HIER_NONE/- text/html"#,
        r#"1515734744.400      3 [192.168.1.5] TCP_MISS/200 9200 GET http://slack.com/ - HIER_DIRECT/34.230.68.40 text/html"#,
    ];
    let rows = run_format_query_to_vec("squid", lines, r#"SELECT url FROM it WHERE url LIKE "%dropbox%""#).unwrap();
    assert_eq!(
        rows,
        vec![
            vec![("url".to_string(), Value::String("d.dropbox.com:443".into()))],
            vec![("url".to_string(), Value::String("dl.dropbox.com:443".into()))],
        ]
    );
}

#[test]
fn test_unknown_function_error_at_planning() {
    let result = run_format_query_to_vec("jsonl", &[r#"{"a": 1}"#], "SELECT nonexistent_func(a) FROM it");
    assert!(result.is_err());
    let err_msg = format!("{}", result.unwrap_err());
    assert!(
        err_msg.contains("Unknown function") || err_msg.contains("nonexistent_func"),
        "Expected unknown function error, got: {}",
        err_msg
    );
}

// ==================== Multi-table Integration Tests ====================

#[test]
fn test_multi_table_cross_join() {
    let dir = tempdir().unwrap();

    // Create file for table "a"
    let file_path_a = dir.path().join("a.jsonl");
    let mut file_a = File::create(file_path_a.clone()).unwrap();
    writeln!(file_a, r#"{{"x": 1}}"#).unwrap();
    writeln!(file_a, r#"{{"x": 2}}"#).unwrap();
    file_a.sync_all().unwrap();
    drop(file_a);

    // Create file for table "b"
    let file_path_b = dir.path().join("b.jsonl");
    let mut file_b = File::create(file_path_b.clone()).unwrap();
    writeln!(file_b, r#"{{"y": 10}}"#).unwrap();
    writeln!(file_b, r#"{{"y": 20}}"#).unwrap();
    file_b.sync_all().unwrap();
    drop(file_b);

    let mut data_sources = common::types::DataSourceRegistry::new();
    data_sources.insert(
        "a".to_string(),
        common::types::DataSource::File(file_path_a, "jsonl".to_string(), "a".to_string()),
    );
    data_sources.insert(
        "b".to_string(),
        common::types::DataSource::File(file_path_b, "jsonl".to_string(), "b".to_string()),
    );

    let rows = run_to_vec(r#"SELECT a.x, b.y FROM a CROSS JOIN b"#, data_sources, 1).unwrap();
    assert_eq!(
        rows,
        vec![
            vec![("x".to_string(), Value::Int(1)), ("y".to_string(), Value::Int(10))],
            vec![("x".to_string(), Value::Int(1)), ("y".to_string(), Value::Int(20))],
            vec![("x".to_string(), Value::Int(2)), ("y".to_string(), Value::Int(10))],
            vec![("x".to_string(), Value::Int(2)), ("y".to_string(), Value::Int(20))],
        ]
    );

    dir.close().unwrap();
}

#[test]
fn test_multi_table_left_join() {
    let dir = tempdir().unwrap();

    // Create file for table "a"
    let file_path_a = dir.path().join("a.jsonl");
    let mut file_a = File::create(file_path_a.clone()).unwrap();
    writeln!(file_a, r#"{{"id": 1, "x": "hello"}}"#).unwrap();
    writeln!(file_a, r#"{{"id": 2, "x": "world"}}"#).unwrap();
    writeln!(file_a, r#"{{"id": 3, "x": "foo"}}"#).unwrap();
    file_a.sync_all().unwrap();
    drop(file_a);

    // Create file for table "b"
    let file_path_b = dir.path().join("b.jsonl");
    let mut file_b = File::create(file_path_b.clone()).unwrap();
    writeln!(file_b, r#"{{"id": 1, "y": "alpha"}}"#).unwrap();
    writeln!(file_b, r#"{{"id": 3, "y": "beta"}}"#).unwrap();
    file_b.sync_all().unwrap();
    drop(file_b);

    let mut data_sources = common::types::DataSourceRegistry::new();
    data_sources.insert(
        "a".to_string(),
        common::types::DataSource::File(file_path_a, "jsonl".to_string(), "a".to_string()),
    );
    data_sources.insert(
        "b".to_string(),
        common::types::DataSource::File(file_path_b, "jsonl".to_string(), "b".to_string()),
    );

    let rows = run_to_vec(r#"SELECT a.x, b.y FROM a LEFT JOIN b ON a.id = b.id"#, data_sources, 1).unwrap();
    assert_eq!(
        rows,
        vec![
            vec![
                ("x".to_string(), Value::String("hello".into())),
                ("y".to_string(), Value::String("alpha".into())),
            ],
            vec![
                ("x".to_string(), Value::String("world".into())),
                ("y".to_string(), Value::Missing),
            ],
            vec![
                ("x".to_string(), Value::String("foo".into())),
                ("y".to_string(), Value::String("beta".into())),
            ],
        ]
    );

    dir.close().unwrap();
}

#[test]
fn test_multi_table_comma_join() {
    let dir = tempdir().unwrap();

    // Create file for table "a"
    let file_path_a = dir.path().join("a.jsonl");
    let mut file_a = File::create(file_path_a.clone()).unwrap();
    writeln!(file_a, r#"{{"x": 1}}"#).unwrap();
    writeln!(file_a, r#"{{"x": 2}}"#).unwrap();
    file_a.sync_all().unwrap();
    drop(file_a);

    // Create file for table "b"
    let file_path_b = dir.path().join("b.jsonl");
    let mut file_b = File::create(file_path_b.clone()).unwrap();
    writeln!(file_b, r#"{{"y": 10}}"#).unwrap();
    writeln!(file_b, r#"{{"y": 20}}"#).unwrap();
    file_b.sync_all().unwrap();
    drop(file_b);

    let mut data_sources = common::types::DataSourceRegistry::new();
    data_sources.insert(
        "a".to_string(),
        common::types::DataSource::File(file_path_a, "jsonl".to_string(), "a".to_string()),
    );
    data_sources.insert(
        "b".to_string(),
        common::types::DataSource::File(file_path_b, "jsonl".to_string(), "b".to_string()),
    );

    let rows = run_to_vec(r#"SELECT a.x, b.y FROM a, b"#, data_sources, 1).unwrap();
    assert_eq!(
        rows,
        vec![
            vec![("x".to_string(), Value::Int(1)), ("y".to_string(), Value::Int(10))],
            vec![("x".to_string(), Value::Int(1)), ("y".to_string(), Value::Int(20))],
            vec![("x".to_string(), Value::Int(2)), ("y".to_string(), Value::Int(10))],
            vec![("x".to_string(), Value::Int(2)), ("y".to_string(), Value::Int(20))],
        ]
    );

    dir.close().unwrap();
}

#[test]
fn test_multi_table_unknown_table_error() {
    let dir = tempdir().unwrap();

    let file_path_a = dir.path().join("a.jsonl");
    let mut file_a = File::create(file_path_a.clone()).unwrap();
    writeln!(file_a, r#"{{"x": 1}}"#).unwrap();
    file_a.sync_all().unwrap();
    drop(file_a);

    let mut data_sources = common::types::DataSourceRegistry::new();
    data_sources.insert(
        "a".to_string(),
        common::types::DataSource::File(file_path_a, "jsonl".to_string(), "a".to_string()),
    );

    let result = run(r#"SELECT * FROM unknown_table"#, data_sources, OutputMode::Csv, 1);
    assert!(result.is_err(), "Expected error for unknown table, got Ok");

    dir.close().unwrap();
}

#[test]
fn test_multi_table_backward_compat() {
    let dir = tempdir().unwrap();

    let file_path = dir.path().join("compat.jsonl");
    let mut file = File::create(file_path.clone()).unwrap();
    writeln!(file, r#"{{"x": 1}}"#).unwrap();
    writeln!(file, r#"{{"x": 2}}"#).unwrap();
    file.sync_all().unwrap();
    drop(file);

    let data_source = common::types::DataSource::File(file_path, "jsonl".to_string(), "it".to_string());
    let data_sources: common::types::DataSourceRegistry = vec![("it".to_string(), data_source)].into_iter().collect();

    let rows = run_to_vec(r#"SELECT * FROM it LIMIT 1"#, data_sources, 1).unwrap();
    assert_eq!(rows, vec![vec![("x".to_string(), Value::Int(1))]]);

    dir.close().unwrap();
}

#[test]
fn test_multi_table_stdin_join_and_multi_read_plan_counting() {
    let dir = tempdir().unwrap();

    let file_path_a = dir.path().join("a.jsonl");
    let mut file_a = File::create(file_path_a.clone()).unwrap();
    writeln!(file_a, r#"{{"x": 1}}"#).unwrap();
    file_a.sync_all().unwrap();
    drop(file_a);

    let mut data_sources = common::types::DataSourceRegistry::new();
    data_sources.insert(
        "a".to_string(),
        common::types::DataSource::File(file_path_a, "jsonl".to_string(), "a".to_string()),
    );
    data_sources.insert(
        "b".to_string(),
        common::types::DataSource::Stdin("jsonl".to_string(), "b".to_string()),
    );

    let registry = Arc::new(functions::register_all().unwrap());

    // Single stdin read on the right side of a join plans cleanly (no temp spool required).
    let q1 = super::parse_query_input("SELECT a.x, b.y FROM a CROSS JOIN b").unwrap();
    let plan1 = super::plan_query(
        "SELECT a.x, b.y FROM a CROSS JOIN b",
        q1,
        data_sources.clone(),
        registry.clone(),
    )
    .unwrap()
    .physical();
    assert_eq!(plan1.stdin_reads(), 1);

    // Multi-read stdin (set operations, repeated CTEs, self-joins, subqueries) plans cleanly and
    // reports > 1 stdin reads so execution spools stdin to a temporary file once.
    let q2 = super::parse_query_input("WITH c AS (SELECT y FROM b) SELECT y FROM c UNION ALL SELECT y FROM c").unwrap();
    let plan2 = super::plan_query(
        "WITH c AS (SELECT y FROM b) SELECT y FROM c UNION ALL SELECT y FROM c",
        q2,
        data_sources,
        registry,
    )
    .unwrap()
    .physical();
    assert_eq!(plan2.stdin_reads(), 2);

    dir.close().unwrap();
}

#[test]
fn test_multi_table_with_where_filter() {
    let dir = tempdir().unwrap();

    // Create file for table "a"
    let file_path_a = dir.path().join("a.jsonl");
    let mut file_a = File::create(file_path_a.clone()).unwrap();
    writeln!(file_a, r#"{{"x": 1}}"#).unwrap();
    writeln!(file_a, r#"{{"x": 2}}"#).unwrap();
    writeln!(file_a, r#"{{"x": 3}}"#).unwrap();
    file_a.sync_all().unwrap();
    drop(file_a);

    // Create file for table "b"
    let file_path_b = dir.path().join("b.jsonl");
    let mut file_b = File::create(file_path_b.clone()).unwrap();
    writeln!(file_b, r#"{{"y": 2}}"#).unwrap();
    writeln!(file_b, r#"{{"y": 3}}"#).unwrap();
    writeln!(file_b, r#"{{"y": 4}}"#).unwrap();
    file_b.sync_all().unwrap();
    drop(file_b);

    let mut data_sources = common::types::DataSourceRegistry::new();
    data_sources.insert(
        "a".to_string(),
        common::types::DataSource::File(file_path_a, "jsonl".to_string(), "a".to_string()),
    );
    data_sources.insert(
        "b".to_string(),
        common::types::DataSource::File(file_path_b, "jsonl".to_string(), "b".to_string()),
    );

    let rows = run_to_vec(r#"SELECT a.x, b.y FROM a, b WHERE a.x = b.y"#, data_sources, 1).unwrap();
    assert_eq!(
        rows,
        vec![
            vec![("x".to_string(), Value::Int(2)), ("y".to_string(), Value::Int(2))],
            vec![("x".to_string(), Value::Int(3)), ("y".to_string(), Value::Int(3))],
        ]
    );

    dir.close().unwrap();
}

#[test]
fn test_multi_table_case_sensitive_name_error() {
    let dir = tempdir().unwrap();

    let file_path = dir.path().join("mytable.jsonl");
    let mut file = File::create(file_path.clone()).unwrap();
    writeln!(file, r#"{{"x": 1}}"#).unwrap();
    file.sync_all().unwrap();
    drop(file);

    let mut data_sources = common::types::DataSourceRegistry::new();
    data_sources.insert(
        "MyTable".to_string(),
        common::types::DataSource::File(file_path, "jsonl".to_string(), "MyTable".to_string()),
    );

    // Query uses lowercase "mytable" but registry has "MyTable" — should fail
    let result = run(r#"SELECT * FROM mytable"#, data_sources, OutputMode::Csv, 1);
    assert!(result.is_err(), "Expected error for case-sensitive table name mismatch");

    dir.close().unwrap();
}

#[test]
fn test_squid_count_by_status() {
    let lines = &[
        r#"1515734740.000      1 [10.0.0.1] TCP_DENIED/407 3922 CONNECT a.com:443 - HIER_NONE/- text/html"#,
        r#"1515734741.000      2 [10.0.0.2] TCP_MISS/200 15234 GET http://b.com/ - HIER_DIRECT/1.2.3.4 text/html"#,
        r#"1515734742.000      3 [10.0.0.3] TCP_HIT/200 8432 GET http://c.com/ - HIER_DIRECT/1.2.3.5 text/html"#,
        r#"1515734743.000      4 [10.0.0.4] TCP_DENIED/403 2100 CONNECT d.com:443 - HIER_NONE/- text/html"#,
        r#"1515734744.000      5 [10.0.0.5] TCP_MISS/200 9200 GET http://e.com/ - HIER_DIRECT/1.2.3.6 text/html"#,
        r#"1515734745.000      6 [10.0.0.6] TCP_DENIED/407 4100 CONNECT f.com:443 - HIER_NONE/- text/html"#,
        r#"1515734746.000      7 [10.0.0.7] TCP_HIT/200 12000 GET http://g.com/ - HIER_DIRECT/1.2.3.7 text/html"#,
        r#"1515734747.000      8 [10.0.0.8] TCP_DENIED/403 1800 CONNECT h.com:443 - HIER_NONE/- text/html"#,
    ];
    let rows = run_format_query_to_vec(
        "squid",
        lines,
        r#"SELECT code_and_status, count(*) as cnt FROM it GROUP BY code_and_status"#,
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![
            vec![
                ("code_and_status".to_string(), Value::String("TCP_DENIED/407".into())),
                ("cnt".to_string(), Value::Int(2)),
            ],
            vec![
                ("code_and_status".to_string(), Value::String("TCP_MISS/200".into())),
                ("cnt".to_string(), Value::Int(2)),
            ],
            vec![
                ("code_and_status".to_string(), Value::String("TCP_HIT/200".into())),
                ("cnt".to_string(), Value::Int(2)),
            ],
            vec![
                ("code_and_status".to_string(), Value::String("TCP_DENIED/403".into())),
                ("cnt".to_string(), Value::Int(2)),
            ],
        ]
    );
}

#[test]
fn test_scan_aggregation_count_star_pushdown() {
    // Test that SELECT COUNT(*) FROM it WHERE method = 'GET'
    // uses scan-time aggregation and returns the correct count
    let lines = &[
        r#"1515734740.000      1 [10.0.0.1] TCP_DENIED/407 3922 GET http://a.com/ - HIER_NONE/- text/html"#,
        r#"1515734741.000      2 [10.0.0.2] TCP_MISS/200 15234 POST http://b.com/ - HIER_DIRECT/1.2.3.4 text/html"#,
        r#"1515734742.000      3 [10.0.0.3] TCP_HIT/200 8432 GET http://c.com/ - HIER_DIRECT/1.2.3.5 text/html"#,
        r#"1515734743.000      4 [10.0.0.4] TCP_DENIED/403 2100 CONNECT http://d.com/ - HIER_NONE/- text/html"#,
        r#"1515734744.000      5 [10.0.0.5] TCP_MISS/200 9200 GET http://e.com/ - HIER_DIRECT/1.2.3.6 text/html"#,
    ];
    let result =
        run_format_query_to_vec("squid", lines, r#"SELECT count(*) as cnt FROM it WHERE method = "GET""#).unwrap();
    assert_eq!(result.len(), 1);
    assert_eq!(result[0][0].1, common::types::Value::Int(3));
}

#[test]
fn test_scan_aggregation_count_star_no_filter() {
    // Test SELECT COUNT(*) FROM it (no WHERE clause)
    let lines = &[
        r#"1515734740.000      1 [10.0.0.1] TCP_DENIED/407 3922 GET http://a.com/ - HIER_NONE/- text/html"#,
        r#"1515734741.000      2 [10.0.0.2] TCP_MISS/200 15234 POST http://b.com/ - HIER_DIRECT/1.2.3.4 text/html"#,
        r#"1515734742.000      3 [10.0.0.3] TCP_HIT/200 8432 GET http://c.com/ - HIER_DIRECT/1.2.3.5 text/html"#,
    ];
    let result = run_format_query_to_vec("squid", lines, r#"SELECT count(*) as cnt FROM it"#).unwrap();
    assert_eq!(result.len(), 1);
    assert_eq!(result[0][0].1, common::types::Value::Int(3));
}

// Helper to create two JSONL tables and run a query, returning structured results
fn run_two_table_query(
    table_a_rows: &[&str],
    table_b_rows: &[&str],
    query: &str,
) -> AppResult<Vec<Vec<(String, common::types::Value)>>> {
    let dir = tempdir().unwrap();

    let file_path_a = dir.path().join("a.jsonl");
    let mut file_a = File::create(file_path_a.clone()).unwrap();
    for row in table_a_rows {
        writeln!(file_a, "{}", row).unwrap();
    }
    file_a.sync_all().unwrap();
    drop(file_a);

    let file_path_b = dir.path().join("b.jsonl");
    let mut file_b = File::create(file_path_b.clone()).unwrap();
    for row in table_b_rows {
        writeln!(file_b, "{}", row).unwrap();
    }
    file_b.sync_all().unwrap();
    drop(file_b);

    let mut data_sources = common::types::DataSourceRegistry::new();
    data_sources.insert(
        "a".to_string(),
        common::types::DataSource::File(file_path_a, "jsonl".to_string(), "a".to_string()),
    );
    data_sources.insert(
        "b".to_string(),
        common::types::DataSource::File(file_path_b, "jsonl".to_string(), "b".to_string()),
    );

    let result = run_to_vec(query, data_sources, 1);
    dir.close().unwrap();
    result
}

#[test]
fn test_e2e_inner_join_with_hash() {
    let result = run_two_table_query(
        &[
            r#"{"id": 1, "x": "hello"}"#,
            r#"{"id": 2, "x": "world"}"#,
            r#"{"id": 3, "x": "foo"}"#,
        ],
        &[r#"{"id": 1, "y": "alpha"}"#, r#"{"id": 3, "y": "beta"}"#],
        r#"SELECT x, y FROM a INNER JOIN b ON a.id = b.id"#,
    )
    .unwrap();

    assert_eq!(result.len(), 2, "results: {:?}", result);
    let xs: Vec<&common::types::Value> = result.iter().map(|r| &r[0].1).collect();
    assert!(
        xs.contains(&&common::types::Value::String("hello".into())),
        "xs: {:?}",
        xs
    );
    assert!(
        xs.contains(&&common::types::Value::String("foo".into())),
        "xs: {:?}",
        xs
    );
}

#[test]
fn test_e2e_bare_join_with_aliases_and_residual_predicate() {
    let result = run_two_table_query(
        &[
            r#"{"id": 1, "score": 5, "x": "low"}"#,
            r#"{"id": 1, "score": 10, "x": "high"}"#,
            r#"{"id": 2, "score": 1, "x": "other"}"#,
        ],
        &[
            r#"{"id": 1, "threshold": 7, "y": "matched"}"#,
            r#"{"id": 3, "threshold": 20, "y": "unmatched"}"#,
        ],
        r#"SELECT left_side.x, right_side.y FROM a AS left_side JOIN b AS right_side ON left_side.id = right_side.id AND left_side.score < right_side.threshold"#,
    )
    .unwrap();

    assert_eq!(result.len(), 1, "results: {result:?}");
    assert_eq!(result[0][0].1, common::types::Value::String("low".into()));
    assert_eq!(result[0][1].1, common::types::Value::String("matched".into()));
}

#[test]
fn test_e2e_inner_join_with_explicit_aliases() {
    let result = run_two_table_query(
        &[r#"{"id": 1, "x": "left"}"#],
        &[r#"{"id": 1, "y": "right"}"#],
        r#"SELECT lhs.x, rhs.y FROM a AS lhs INNER JOIN b AS rhs ON lhs.id = rhs.id"#,
    )
    .unwrap();

    assert_eq!(result.len(), 1, "results: {result:?}");
    assert_eq!(result[0][0].1, common::types::Value::String("left".into()));
    assert_eq!(result[0][1].1, common::types::Value::String("right".into()));
}

#[test]
fn test_e2e_inner_join_with_only_a_residual_predicate() {
    let result = run_two_table_query(
        &[r#"{"score": 5, "x": "low"}"#, r#"{"score": 10, "x": "high"}"#],
        &[r#"{"threshold": 7, "y": "limit"}"#],
        r#"SELECT a.x, b.y FROM a INNER JOIN b ON a.score < b.threshold"#,
    )
    .unwrap();

    assert_eq!(result.len(), 1, "results: {result:?}");
    assert_eq!(result[0][0].1, common::types::Value::String("low".into()));
}

#[test]
fn test_e2e_left_join_with_hash() {
    let result = run_two_table_query(
        &[
            r#"{"id": 1, "x": "hello"}"#,
            r#"{"id": 2, "x": "world"}"#,
            r#"{"id": 3, "x": "foo"}"#,
        ],
        &[r#"{"id": 1, "y": "alpha"}"#, r#"{"id": 3, "y": "beta"}"#],
        r#"SELECT x, y FROM a LEFT JOIN b ON a.id = b.id"#,
    )
    .unwrap();

    assert_eq!(result.len(), 3);
    // id=2 row should have NULL for y
    let world_row = result
        .iter()
        .find(|r| r[0].1 == common::types::Value::String("world".into()))
        .unwrap();
    assert_eq!(world_row[1].1, common::types::Value::Null);
}

#[test]
fn test_e2e_cross_join_with_where_becomes_hash() {
    // FROM a, b WHERE a.id = b.id → internally becomes hash join
    let result = run_two_table_query(
        &[r#"{"id": 1, "x": "hello"}"#, r#"{"id": 2, "x": "world"}"#],
        &[r#"{"id": 1, "y": "alpha"}"#, r#"{"id": 3, "y": "gamma"}"#],
        r#"SELECT x, y FROM a, b WHERE a.id = b.id"#,
    )
    .unwrap();

    assert_eq!(result.len(), 1);
    assert_eq!(result[0][0].1, common::types::Value::String("hello".into()));
    assert_eq!(result[0][1].1, common::types::Value::String("alpha".into()));
}

#[test]
fn test_e2e_inner_join_with_aggregation() {
    let result = run_two_table_query(
        &[
            r#"{"id": 1, "x": "hello"}"#,
            r#"{"id": 2, "x": "world"}"#,
            r#"{"id": 1, "x": "hi"}"#,
        ],
        &[r#"{"id": 1, "y": "alpha"}"#, r#"{"id": 3, "y": "beta"}"#],
        r#"SELECT y, count(*) as cnt FROM a INNER JOIN b ON a.id = b.id GROUP BY y"#,
    )
    .unwrap();

    assert_eq!(result.len(), 1);
    assert_eq!(result[0][0].1, common::types::Value::String("alpha".into()));
    assert_eq!(result[0][1].1, common::types::Value::Int(2));
}

#[test]
fn test_e2e_join_null_keys_dont_match() {
    let result = run_two_table_query(
        &[r#"{"id": 1, "x": "a"}"#, r#"{"x": "b"}"#],
        &[r#"{"id": 1, "y": "c"}"#, r#"{"y": "d"}"#],
        r#"SELECT x, y FROM a INNER JOIN b ON a.id = b.id"#,
    )
    .unwrap();

    // Only id=1 matches; missing id rows should not match each other
    assert_eq!(result.len(), 1);
    assert_eq!(result[0][0].1, common::types::Value::String("a".into()));
}

#[test]
fn test_e2e_right_join() {
    // RIGHT JOIN: unmatched right-side rows get NULL-padded left columns
    let result = run_two_table_query(
        &[r#"{"id": 1, "x": "hello"}"#],
        &[r#"{"id": 1, "y": "alpha"}"#, r#"{"id": 2, "y": "beta"}"#],
        r#"SELECT x, y FROM a RIGHT JOIN b ON a.id = b.id"#,
    )
    .unwrap();

    assert_eq!(result.len(), 2, "results: {:?}", result);
    // Projection order follows SELECT x, y even though RIGHT JOIN swaps
    // the internal probe and build sides.
    assert_eq!(result[0][0].1, common::types::Value::String("hello".into()));
    assert_eq!(result[0][1].1, common::types::Value::String("alpha".into()));
    // id=2 unmatched: x=NULL (left side NULL-padded)
    assert_eq!(result[1][0].1, common::types::Value::Null);
    assert_eq!(result[1][1].1, common::types::Value::String("beta".into()));
}

#[test]
fn test_e2e_right_join_with_residual_predicate() {
    let result = run_two_table_query(
        &[
            r#"{"id": 1, "score": 5, "x": "low"}"#,
            r#"{"id": 1, "score": 10, "x": "high"}"#,
        ],
        &[
            r#"{"id": 1, "threshold": 7, "y": "matched"}"#,
            r#"{"id": 2, "threshold": 7, "y": "unmatched"}"#,
        ],
        r#"SELECT x, y FROM a RIGHT OUTER JOIN b ON a.id = b.id AND a.score < b.threshold"#,
    )
    .unwrap();

    assert_eq!(result.len(), 2, "results: {result:?}");
    assert_eq!(result[0][0].1, common::types::Value::String("low".into()));
    assert_eq!(result[0][1].1, common::types::Value::String("matched".into()));
    assert_eq!(result[1][0].1, common::types::Value::Null);
    assert_eq!(result[1][1].1, common::types::Value::String("unmatched".into()));
}

fn write_gzip_lines(path: &std::path::Path, lines: &[&str]) {
    let file = File::create(path).unwrap();
    let mut encoder = GzEncoder::new(file, Compression::default());
    for line in lines {
        writeln!(encoder, "{line}").unwrap();
    }
    encoder.finish().unwrap();
}

#[test]
fn test_gzip_magic_bytes_with_non_gz_extension() {
    let dir = tempdir().unwrap();
    let file_path = dir.path().join("renamed.log");
    write_gzip_lines(&file_path, &[r#"{"x": 1}"#, r#"{"x": 2}"#]);
    let sources = vec![(
        "it".to_string(),
        common::types::DataSource::File(file_path, "jsonl".to_string(), "it".to_string()),
    )]
    .into_iter()
    .collect();

    let rows = run_to_vec("select count(*) as n from it", sources, 1).unwrap();
    assert_eq!(rows[0][0].1, common::types::Value::Int(2));
}

#[test]
fn test_mixed_plain_and_gzip_files() {
    let dir = tempdir().unwrap();
    let plain = dir.path().join("a.jsonl");
    let gzip = dir.path().join("b.jsonl.gz");
    std::fs::write(&plain, "{\"x\": 1}\n").unwrap();
    write_gzip_lines(&gzip, &[r#"{"x": 2}"#, r#"{"x": 3}"#]);
    let sources = vec![(
        "it".to_string(),
        common::types::DataSource::Files(vec![plain, gzip], "jsonl".to_string(), "it".to_string()),
    )]
    .into_iter()
    .collect();

    let rows = run_to_vec("select count(*) as n from it", sources, 2).unwrap();
    assert_eq!(rows[0][0].1, common::types::Value::Int(3));
}

#[test]
fn star_zero_dom_clean_and_dirty_lines_match_row_oracle_byte_for_byte() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("mixed.jsonl");
    let lines = [
        r#"{"id":1,"status":200,"latency":0.008035,"msg":"ok","nested":{"a":[1,2.5,null,true,false]}}"#,
        r#"{"id":2, "status": 500, "latency": 1.00, "msg": "spaced"}"#,
        r#"{"id":3,"status":500,"latency":1e2,"dup":1,"dup":2}"#,
        r#"{"id":4,"status":500,"latency":-0,"esc":"a\/b\u0041"}"#,
        r#"{"id":5,"status":503,"latency":-0.0,"msg":"clean \"quoted\" 日本語"}"#,
    ];
    let mut content = String::new();
    for line in lines {
        content.push_str(line);
        content.push('\n');
    }
    std::fs::write(&path, &content).unwrap();

    let queries = [
        "select * from it",
        "select * from it where status >= 500",
        "select * from it where status >= 200 order by id desc",
        "select * from it order by id desc limit 3 offset 1",
    ];
    let registry = Arc::new(functions::register_all().unwrap());
    for query in queries {
        for array in [false, true] {
            let sources: common::types::DataSourceRegistry = [(
                "it".to_string(),
                common::types::DataSource::File(path.clone(), "jsonl".to_string(), "it".to_string()),
            )]
            .into_iter()
            .collect();
            let q = parse_query_input(query).unwrap();
            let node = plan_query(query, q, sources, registry.clone()).unwrap();
            let physical_plan = node.physical();
            let variables = common::types::empty_variables();

            let star_stream = physical_plan
                .get_output_with_memory_limit(variables.clone(), registry.clone(), 2, None)
                .unwrap();
            assert!(
                matches!(star_stream, execution::types::ExecutionStream::StarLines(_)),
                "expected StarLines for `{query}`"
            );
            let mut batch_out = Vec::new();
            write_json_stream_threaded(&mut batch_out, star_stream, array, query, 2).unwrap();

            let row_stream = physical_plan
                .get_with_memory_limit(variables, registry.clone(), 1, None)
                .unwrap();
            let mut row_out = Vec::new();
            write_json_stream_threaded(
                &mut row_out,
                execution::types::ExecutionStream::Rows(row_stream),
                array,
                query,
                1,
            )
            .unwrap();

            assert_eq!(
                String::from_utf8(batch_out).unwrap(),
                String::from_utf8(row_out).unwrap(),
                "mismatch for query=`{query}` array={array}"
            );
        }
    }
}

#[test]
fn test_p0_deeply_nested_coalesce_nullif_between_executes_linearly() {
    // 25 levels of nested COALESCE would expand to 3^25 AST nodes under duplicating desugaring.
    let mut expr = "a".to_string();
    for _ in 0..25 {
        expr = format!("COALESCE({expr}, 7)");
    }
    let query = format!("SELECT {expr} AS v FROM it");
    let rows = run_format_query_to_vec("jsonl", &[r#"{"a": null}"#, r#"{"a": 42}"#], &query).unwrap();
    assert_eq!(
        rows,
        vec![
            vec![("v".to_string(), Value::Int(7))],
            vec![("v".to_string(), Value::Int(42))],
        ]
    );

    // 25 levels of nested NULLIF.
    let mut nexpr = "a".to_string();
    for _ in 0..25 {
        nexpr = format!("NULLIF({nexpr}, 99)");
    }
    let nquery = format!("SELECT {nexpr} AS v FROM it");
    let rows = run_format_query_to_vec("jsonl", &[r#"{"a": 99}"#, r#"{"a": 5}"#], &nquery).unwrap();
    assert_eq!(
        rows,
        vec![
            vec![("v".to_string(), Value::Null)],
            vec![("v".to_string(), Value::Int(5))],
        ]
    );
}

#[test]
fn test_p0_grace_hash_join_boolean_column_spill() {
    let dir = tempdir().unwrap();
    let left_path = dir.path().join("bool_l.jsonl");
    let right_path = dir.path().join("bool_r.jsonl");
    // 40_000 rows on each side forces Grace hash spill of dense 1-col Boolean batches
    // under 2 MiB budget, while keeping total join matches small (80_000) for fast execution.
    let mut left_content = String::new();
    let mut right_content = String::new();
    for _ in 0..40_000 {
        left_content.push_str("{\"b\":true}\n");
        right_content.push_str("{\"b\":false}\n");
    }
    left_content.push_str("{\"b\":false}\n");
    right_content.push_str("{\"b\":true}\n");
    std::fs::write(&left_path, &left_content).unwrap();
    std::fs::write(&right_path, &right_content).unwrap();

    let mut data_sources = common::types::DataSourceRegistry::new();
    data_sources.insert(
        "l".to_string(),
        common::types::DataSource::File(left_path, "jsonl".to_string(), "l".to_string()),
    );
    data_sources.insert(
        "r".to_string(),
        common::types::DataSource::File(right_path, "jsonl".to_string(), "r".to_string()),
    );

    let query = "SELECT count(*) AS c FROM l JOIN r ON l.b = r.b";
    let registry = Arc::new(functions::register_all().unwrap());
    let parsed = parse_query_input(query).unwrap();
    let logical = plan_query(query, parsed, data_sources, registry.clone()).unwrap();
    let physical = logical.physical();
    let vars = common::types::empty_variables();
    let stream = physical
        .get_output_with_memory_limit(vars, registry, 1, Some(2 * 1024 * 1024))
        .unwrap();
    let mut out = Vec::new();
    write_json_stream_threaded(&mut out, stream, true, query, 1).unwrap();
    let json = String::from_utf8(out).unwrap();
    // 40_000 * 1 (true) + 1 * 40_000 (false) = 80_000
    assert_eq!(json.trim(), r#"[{"c":80000}]"#);
}

#[test]
fn test_p0_unnest_empty_array_does_not_truncate_remaining_rows() {
    let rows = run_format_query_to_vec(
        "jsonl",
        &[
            r#"{"id": 1, "arr": []}"#,
            r#"{"id": 2, "arr": [10, 20]}"#,
            r#"{"id": 3, "arr": []}"#,
            r#"{"id": 4, "arr": [30]}"#,
        ],
        "SELECT x FROM it.arr AS x",
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![
            vec![("x".to_string(), Value::Int(10))],
            vec![("x".to_string(), Value::Int(20))],
            vec![("x".to_string(), Value::Int(30))],
        ]
    );

    // Leading empty array followed by a non-array binding in the same ProjectionStream must
    // yield 0 rows for that record and continue to subsequent records, and close() must close child.
    use execution::stream::{ProjectionStream, Record, RecordStream};
    use std::sync::atomic::{AtomicBool, Ordering};
    struct MockStream {
        rows: std::vec::IntoIter<Record>,
        closed: Arc<AtomicBool>,
    }
    impl RecordStream for MockStream {
        fn next(&mut self) -> execution::types::StreamResult<Option<Record>> {
            Ok(self.rows.next())
        }
        fn close(&self) {
            self.closed.store(true, Ordering::SeqCst);
        }
    }
    let closed = Arc::new(AtomicBool::new(false));
    let r1 = Record::new(
        &["arr".to_string(), "other".to_string()],
        vec![Value::Array(vec![]), Value::Int(99)],
    );
    let r2 = Record::new(
        &["arr".to_string(), "other".to_string()],
        vec![Value::Array(vec![Value::Int(1), Value::Int(2)]), Value::Int(42)],
    );
    let bindings = vec![
        common::types::Binding {
            path_expr: syntax::ast::PathExpr::new(vec![syntax::ast::PathSegment::AttrName("arr".into())]),
            name: "x".into(),
            idx_name: None,
            preserve_source: false,
            allow_bare_alias: true,
        },
        common::types::Binding {
            path_expr: syntax::ast::PathExpr::new(vec![syntax::ast::PathSegment::AttrName("other".into())]),
            name: "y".into(),
            idx_name: None,
            preserve_source: false,
            allow_bare_alias: true,
        },
    ];
    let mut proj = ProjectionStream::new(
        Box::new(MockStream {
            rows: vec![r1, r2].into_iter(),
            closed: closed.clone(),
        }),
        bindings,
    );
    let mut out = Vec::new();
    while let Some(rec) = proj.next().unwrap() {
        out.push((
            rec.to_variables().get("x").cloned().unwrap(),
            rec.to_variables().get("y").cloned().unwrap(),
        ));
    }
    assert_eq!(
        out,
        vec![(Value::Int(1), Value::Int(42)), (Value::Int(2), Value::Int(42))]
    );
    proj.close();
    assert!(closed.load(Ordering::SeqCst));
}

#[test]
fn test_p0_cte_internal_alias_does_not_leak_to_outer_query() {
    let rows = run_format_query_to_vec(
        "jsonl",
        &[r#"{"a": 1, "x": {"a": 999}}"#],
        "WITH c AS (SELECT * FROM it AS x) SELECT x.a FROM c",
    )
    .unwrap();
    assert_eq!(rows, vec![vec![("a".to_string(), Value::Int(999))]]);

    let rows_with_where = run_format_query_to_vec(
        "jsonl",
        &[r#"{"a": 1, "x": {"a": 999}}"#],
        "WITH c AS (SELECT * FROM it AS x) SELECT x.a FROM c WHERE x.a = 999",
    )
    .unwrap();
    assert_eq!(rows_with_where, vec![vec![("a".to_string(), Value::Int(999))]]);
}

#[test]
fn test_p0_csv_header_select_star_over_fixed_format_cte() {
    let elb_line = r#"2019-06-07T18:45:33.559871Z my-elb 192.168.1.1:12345 10.0.0.1:80 0.001 0.002 0.003 200 200 100 250 "GET http://example.com:80/ HTTP/1.1" "curl/7.64" ECDHE-RSA-AES128-GCM-SHA256 TLSv1.2"#;
    let dir = tempdir().unwrap();
    let path = dir.path().join("elb.log");
    std::fs::write(&path, format!("{elb_line}\n{elb_line}\n")).unwrap();

    // Test both non-empty (row path via CROSS JOIN / single row) and LIMIT 0 with --header.
    for (query, expected) in [
        (
            "WITH sub AS (SELECT elb_status_code AS code FROM it) SELECT * FROM sub LIMIT 1",
            "code\n200\n",
        ),
        (
            "WITH sub AS (SELECT elb_status_code AS code FROM it) SELECT * FROM sub LIMIT 0",
            "code\n",
        ),
        (
            "WITH sub AS (SELECT sent_bytes AS code FROM it) SELECT * FROM sub ORDER BY code + 1 LIMIT 1",
            "code\n250\n",
        ),
    ] {
        let sources: common::types::DataSourceRegistry = [(
            "it".to_string(),
            common::types::DataSource::File(path.clone(), "elb".to_string(), "it".to_string()),
        )]
        .into_iter()
        .collect();

        // Check `static_plan_columns`, full output stream, AND row-stream CSV writer (matching stdin + LIMIT).
        let registry = Arc::new(functions::register_all().unwrap());
        let parsed = parse_query_input(query).unwrap();
        let logical = plan_query(query, parsed, sources, registry.clone()).unwrap();
        let physical = logical.physical();
        let vars = common::types::empty_variables();
        let cols = static_plan_columns(&physical);
        assert_eq!(
            cols,
            Some(vec!["code".to_string()]),
            "static_plan_columns query: {query}"
        );

        let output_stream = physical
            .get_output_with_memory_limit(vars.clone(), registry.clone(), 1, None)
            .unwrap();
        let mut out = Vec::new();
        write_csv_stream(&mut out, output_stream, query, 1, true, cols.as_deref(), None).unwrap();
        assert_eq!(String::from_utf8(out).unwrap(), expected, "full path query: {query}");

        let row_stream = physical.get_with_memory_limit(vars, registry, 1, None).unwrap();
        let mut row_out = Vec::new();
        write_csv_stream(
            &mut row_out,
            execution::types::ExecutionStream::Rows(row_stream),
            query,
            1,
            true,
            cols.as_deref(),
            None,
        )
        .unwrap();
        assert_eq!(String::from_utf8(row_out).unwrap(), expected, "row path query: {query}");
    }
}

#[test]
fn test_row_grace_hash_join_emits_earlier_matches_of_failing_left_row() {
    // Regression for `stream/join.rs` draining cutoff (`seq > *err_seq`, matching batch Grace join):
    // when left row `seq = 0` matches right row 0 (residual passes) and fails residual on right
    // row 1 (`Type Mismatch`), the earlier valid match `(seq = 0, match_idx = 0)` must be emitted
    // before the residual error is surfaced.
    let dir = tempdir().unwrap();
    let left_path = dir.path().join("a.jsonl");
    let right_path = dir.path().join("b.jsonl");
    std::fs::write(&left_path, "{\"k\":1,\"x\":10}\n").unwrap();
    let mut right_content = String::new();
    right_content.push_str("{\"k\":1,\"y\":5,\"pad\":\"ok\"}\n");
    right_content.push_str("{\"k\":1,\"y\":\"bad\",\"pad\":\"err\"}\n");
    let pad = "p".repeat(512);
    for i in 0..700 {
        right_content.push_str(&format!("{{\"k\":{},\"y\":1,\"pad\":\"{pad}\"}}\n", i + 10));
    }
    std::fs::write(&right_path, &right_content).unwrap();

    let mut sources = common::types::DataSourceRegistry::new();
    sources.insert(
        "a".to_string(),
        common::types::DataSource::File(left_path, "jsonl".to_string(), "a".to_string()),
    );
    sources.insert(
        "b".to_string(),
        common::types::DataSource::File(right_path, "jsonl".to_string(), "b".to_string()),
    );

    // `SELECT *` over a join forces the row `HashJoinStream` pipeline; 256 KiB budget forces Grace spill.
    // Even without `IS NOT NULL` guards, `HashJoin` stays eligible and preserves three-valued
    // `UNKNOWN AND err` semantics whenever `NULL`/`MISSING` keys occur.
    let query = "SELECT * FROM a JOIN b ON a.k = b.k AND a.x > b.y";
    let registry = Arc::new(functions::register_all().unwrap());
    let parsed = parse_query_input(query).unwrap();
    let logical = plan_query(query, parsed, sources.clone(), registry.clone()).unwrap();
    let physical = logical.physical();
    let vars = common::types::empty_variables();
    assert!(matches!(
        physical.execution_pipeline_with_variables_and_memory(&vars, Some(256 * 1024)),
        execution::types::ExecutionPipeline::Row(_)
    ));
    let mut stream = physical
        .get_with_memory_limit(vars, registry.clone(), 1, Some(256 * 1024))
        .unwrap();
    let first = stream
        .next()
        .expect("earlier match of failing left row must not be dropped")
        .expect("expected first matching row");
    assert_eq!(first.to_variables().get("x"), Some(&Value::Int(10)));
    assert_eq!(first.to_variables().get("y"), Some(&Value::Int(5)));
    let second = stream.next();
    assert!(
        second.is_err(),
        "expected residual Type Mismatch after emitting earlier match, got {second:?}"
    );

    // With `LIMIT 1`, the query succeeds without surfacing the later match's error.
    let limit_query = "SELECT * FROM a JOIN b ON a.k = b.k AND a.x > b.y LIMIT 1";
    let parsed = parse_query_input(limit_query).unwrap();
    let logical = plan_query(limit_query, parsed, sources, registry.clone()).unwrap();
    let physical = logical.physical();
    let vars = common::types::empty_variables();
    let stream = physical
        .get_output_with_memory_limit(vars, registry, 1, Some(256 * 1024))
        .unwrap();
    let mut out = Vec::new();
    write_json_stream_threaded(&mut out, stream, true, limit_query, 1).unwrap();
    assert_eq!(
        String::from_utf8(out).unwrap().trim(),
        r#"[{"x":10,"k":1,"y":5,"pad":"ok"}]"#
    );
}

#[test]
fn test_func_call_allows_whitespace_before_parens() {
    let rows = run_format_query_to_vec(
        "jsonl",
        &[r#"{"a": 1.26}"#, r#"{"a": 1.26}"#, r#"{"a": 2.74}"#],
        "SELECT count (*) AS n, count (distinct a) AS d, round (avg (a), 2) AS m FROM it",
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![vec![
            ("n".to_string(), Value::Int(3)),
            ("d".to_string(), Value::Int(2)),
            ("m".to_string(), Value::Float(ordered_float::OrderedFloat(1.75))),
        ]]
    );
}

#[test]
fn table_output_aligns_heterogeneous_jsonl_with_headers_and_nested_json() {
    let dir = tempdir().unwrap();
    let file_path = dir.path().join("hetero.jsonl");
    std::fs::write(
        &file_path,
        concat!(
            "{\"a\":1,\"k\":\"x\",\"v\":10}\n",
            "{\"a\":2,\"v\":20}\n",
            "{\"a\":3,\"k\":null,\"nested\":{\"p\":1},\"arr\":[1,2]}\n",
        ),
    )
    .unwrap();
    let data_sources: common::types::DataSourceRegistry = vec![(
        "it".to_string(),
        common::types::DataSource::File(file_path, "jsonl".to_string(), "it".to_string()),
    )]
    .into_iter()
    .collect();

    // SELECT * over heterogeneous JSONL must compute the column union and align missing keys
    // instead of shifting later columns left.
    let bytes = run_to_bytes("select * from it", data_sources.clone(), OutputMode::Table, 1).unwrap();
    let rendered = String::from_utf8(bytes).unwrap();
    let expected = concat!(
        "+---+--------+--------+---------+-------+\n",
        "| a | k      | v      | nested  | arr   |\n",
        "+---+--------+--------+---------+-------+\n",
        "| 1 | x      | 10     | <null>  | <null>|\n",
    );
    // Check header & exact alignment of every row (single trailing space inside every cell).
    let expected_exact = concat!(
        "+---+--------+--------+---------+--------+\n",
        "| a | k      | v      | nested  | arr    |\n",
        "+---+--------+--------+---------+--------+\n",
        "| 1 | x      | 10     | <null>  | <null> |\n",
        "| 2 | <null> | 20     | <null>  | <null> |\n",
        "| 3 | <null> | <null> | {\"p\":1} | [1,2]  |\n",
        "+---+--------+--------+---------+--------+\n",
    );
    let _ = expected;
    assert_eq!(rendered, expected_exact);

    // Parallel threads must produce identical table bytes.
    let bytes_4t = run_to_bytes("select * from it", data_sources, OutputMode::Table, 4).unwrap();
    assert_eq!(String::from_utf8(bytes_4t).unwrap(), expected_exact);
}

#[test]
fn table_output_formats_extreme_floats_multiline_cells_and_empty_results() {
    let dir = tempdir().unwrap();
    let file_path = dir.path().join("edge.jsonl");
    std::fs::write(
        &file_path,
        "{\"f\":1e300,\"s\":\"line1\\nline2\"}\n{\"f\":1e-300,\"s\":\"ok\"}\n{\"f\":-0.0,\"s\":\"\"}\n",
    )
    .unwrap();
    let data_sources: common::types::DataSourceRegistry = vec![(
        "it".to_string(),
        common::types::DataSource::File(file_path, "jsonl".to_string(), "it".to_string()),
    )]
    .into_iter()
    .collect();

    let rendered =
        String::from_utf8(run_to_bytes("select f, s from it", data_sources.clone(), OutputMode::Table, 1).unwrap())
            .unwrap();
    assert_eq!(
        rendered,
        concat!(
            "+--------+-------+\n",
            "| f      | s     |\n",
            "+--------+-------+\n",
            "| 1e300  | line1 |\n",
            "|        | line2 |\n",
            "| 1e-300 | ok    |\n",
            "| -0     |       |\n",
            "+--------+-------+\n",
        )
    );

    // Empty result with statically known projection prints header-only box.
    let empty_static = String::from_utf8(
        run_to_bytes(
            "select f, s from it where f > 1e308",
            data_sources.clone(),
            OutputMode::Table,
            1,
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(empty_static, "+---+---+\n| f | s |\n+---+---+\n");

    // Empty result with dynamic SELECT * prints nothing.
    let empty_dynamic = String::from_utf8(
        run_to_bytes("select * from it where f > 1e308", data_sources, OutputMode::Table, 1).unwrap(),
    )
    .unwrap();
    assert_eq!(empty_dynamic, "");
}

/// The records of a `SELECT *` and the columns of a batch reach the table by two routes, and
/// both show a control character as its escape: the text that is measured is the text that is
/// written, so the borders stay in line whatever a string holds.
#[test]
fn table_output_shows_control_characters_as_escapes_on_every_path() {
    let dir = tempdir().unwrap();
    let file_path = dir.path().join("control.jsonl");
    std::fs::write(
        &file_path,
        concat!(
            "{\"s\":\"a\\tb\",\"n\":1,\"o\":{\"k\":\"x\\ty\"}}\n",
            "{\"s\":\"xy\",\"n\":2,\"o\":null}\n",
            "{\"s\":\"c\\rd \\u001b[31mred\",\"n\":3,\"o\":[\"\\u007f\"]}\n",
        ),
    )
    .unwrap();
    let data_sources: common::types::DataSourceRegistry = vec![(
        "it".to_string(),
        common::types::DataSource::File(file_path, "jsonl".to_string(), "it".to_string()),
    )]
    .into_iter()
    .collect();
    let expected = concat!(
        "+--------------------+---+--------------+\n",
        "| s                  | n | o            |\n",
        "+--------------------+---+--------------+\n",
        "| a\\tb               | 1 | {\"k\":\"x\\ty\"} |\n",
        "| xy                 | 2 | <null>       |\n",
        "| c\\rd \\u001b[31mred | 3 | [\"\\u007f\"]   |\n",
        "+--------------------+---+--------------+\n",
    );
    for query in [
        "select * from it",
        "select s, n, o from it",
        "select s, n, o from it order by n",
    ] {
        for threads in [1, 4] {
            let rendered = run_to_bytes(query, data_sources.clone(), OutputMode::Table, threads).unwrap();
            assert_eq!(
                String::from_utf8(rendered).unwrap(),
                expected,
                "{query} on {threads} threads"
            );
        }
    }
}

#[test]
fn table_output_batch_row_and_spill_match_byte_for_byte() {
    let dir = tempdir().unwrap();
    let file_path = dir.path().join("many.jsonl");
    let mut content = String::new();
    // The collector holds at least 64 KiB of cells before it spills, which these rows pass.
    for i in 0..4_000 {
        if i % 3 == 0 {
            content.push_str(&format!("{{\"id\":{i},\"msg\":\"row-{i:04}-padding-text\"}}\n"));
        } else {
            content.push_str(&format!(
                "{{\"id\":{i},\"extra\":\"extra-{i:04}-val\",\"msg\":\"row-{i:04}-padding-text\"}}\n"
            ));
        }
    }
    std::fs::write(&file_path, &content).unwrap();
    let data_sources: common::types::DataSourceRegistry = vec![(
        "it".to_string(),
        common::types::DataSource::File(file_path, "jsonl".to_string(), "it".to_string()),
    )]
    .into_iter()
    .collect();

    // Projected batch query: verify batch vs row output parity and tight-budget spill parity.
    for query in ["select id, msg, extra from it", "select * from it"] {
        let parsed = parse_query_input(query).unwrap();
        let registry = Arc::new(functions::register_all().unwrap());
        let node = plan_query(query, parsed, data_sources.clone(), registry.clone()).unwrap();
        let physical = node.physical();
        let static_cols = static_plan_columns(&physical);

        let batch_stream = physical
            .get_output_with_memory_limit(common::types::empty_variables(), registry.clone(), 2, None)
            .unwrap();
        let mut batch_out = Vec::new();
        table_output::write_table_stream(&mut batch_out, batch_stream, query, static_cols.as_deref(), None).unwrap();

        let row_stream = execution::types::ExecutionStream::Rows(
            physical
                .get_with_memory_limit(common::types::empty_variables(), registry.clone(), 1, None)
                .unwrap(),
        );
        let mut row_out = Vec::new();
        table_output::write_table_stream(&mut row_out, row_stream, query, static_cols.as_deref(), None).unwrap();

        let spilled_stream = physical
            .get_output_with_memory_limit(common::types::empty_variables(), registry.clone(), 2, Some(128 * 1024))
            .unwrap();
        let mut spilled_out = Vec::new();
        table_output::write_table_stream(
            &mut spilled_out,
            spilled_stream,
            query,
            static_cols.as_deref(),
            Some(128 * 1024),
        )
        .unwrap();

        assert_eq!(batch_out, row_out, "batch vs row table mismatch for `{query}`");
        assert_eq!(
            spilled_out, batch_out,
            "spilled vs unbudgeted table mismatch for `{query}`"
        );
    }

    // Mid-stream runtime error must leave output empty rather than printing a half-rendered table.
    let err_path = dir.path().join("err.jsonl");
    std::fs::write(&err_path, "{\"x\":1}\n{\"x\":\"oops\"}\n").unwrap();
    let err_sources: common::types::DataSourceRegistry = vec![(
        "it".to_string(),
        common::types::DataSource::File(err_path, "jsonl".to_string(), "it".to_string()),
    )]
    .into_iter()
    .collect();
    let err_query = "select x + 1 as q from it";
    let parsed = parse_query_input(err_query).unwrap();
    let registry = Arc::new(functions::register_all().unwrap());
    let node = plan_query(err_query, parsed, err_sources, registry.clone()).unwrap();
    let physical = node.physical();
    let stream = physical
        .get_output_with_memory_limit(common::types::empty_variables(), registry, 1, None)
        .unwrap();
    let mut err_buf = Vec::new();
    let err = table_output::write_table_stream(&mut err_buf, stream, err_query, None, None).unwrap_err();
    assert!(
        matches!(err, AppError::Runtime(_)),
        "expected Runtime error, got {err:?}"
    );
    assert!(
        err_buf.is_empty(),
        "table output must not emit partial rows before a runtime error"
    );
}

#[test]
fn omit_as_aliases_and_function_aliases_work_end_to_end() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("aliases.jsonl");
    std::fs::write(
        &path,
        concat!(
            "{\"s\":\"héllo\",\"arr\":[1,2,3],\"ts\":1515734740.494}\n",
            "{\"s\":\"world\",\"arr\":[],\"ts\":0.0}\n",
            "{\"s\":null,\"arr\":null,\"ts\":null}\n",
        ),
    )
    .unwrap();
    let mut ds = common::types::DataSourceRegistry::new();
    ds.insert(
        "it".into(),
        common::types::DataSource::File(path, "jsonl".into(), "it".into()),
    );

    let rows = run_to_vec(
        "SELECT length(s) len, substr(s, 2, 3) sub3, substr(s, 2) sub_rest, array_length(arr) alen, from_unixtime(ts) dt FROM it",
        ds.clone(),
        1,
    )
    .unwrap();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0][0], ("len".into(), Value::Int(5)));
    assert_eq!(rows[0][1], ("sub3".into(), Value::String("éll".into())));
    assert_eq!(rows[0][2], ("sub_rest".into(), Value::String("éllo".into())));
    assert_eq!(rows[0][3], ("alen".into(), Value::Int(3)));
    assert_eq!(
        rows[0][4],
        (
            "dt".into(),
            Value::DateTime(chrono::DateTime::parse_from_rfc3339("2018-01-12T05:25:40.494Z").unwrap())
        )
    );
    assert_eq!(rows[1][0], ("len".into(), Value::Int(5)));
    assert_eq!(rows[1][3], ("alen".into(), Value::Int(0)));
    assert_eq!(rows[2][0], ("len".into(), Value::Null));
    assert_eq!(rows[2][3], ("alen".into(), Value::Null));
    assert_eq!(rows[2][4], ("dt".into(), Value::Null));

    // Omitted AS in GROUP BY / aggregate query (`SELECT count(*) c`).
    let agg = run_to_vec(
        "SELECT count(*) c, length(s) l FROM it GROUP BY length(s) ORDER BY c DESC",
        ds,
        1,
    )
    .unwrap();
    assert_eq!(agg[0][0], ("c".into(), Value::Int(2)));
    assert_eq!(agg[0][1], ("l".into(), Value::Int(5)));
}
