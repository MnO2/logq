//! The JSONL batch scan: decodes required fields straight into column builders, validating
//! every consumed line in full.

use crate::common::types::Value;
use crate::execution::batch::{
    BATCH_SIZE, BatchSchema, BatchStream, ColumnBatch, ColumnType, DeferredError, TypedColumn,
};
use crate::execution::field_analysis::JsonProjection;
use crate::execution::json_column_builder::JsonColumnBuilder;
use crate::execution::json_reader::{
    CompiledTarget, KeyResolver, parse_targeted_columns_framed, parse_targeted_columns_window,
};
use crate::execution::types::{StreamError, StreamResult};
use crate::simd::bitmap::Bitmap;
use crate::simd::padded_vec::PaddedVecBuilder;
use crate::simd::selection::SelectionVector;
use std::io::BufRead;

/// A bounded JSONL scan with query-local root names and no whole-file inference.
/// The schema stays dynamic; homogeneous batches use primitive column storage.
pub(crate) struct JsonBatchScanOperator {
    reader: Box<dyn BufRead>,
    schema: BatchSchema,
    /// Resolves root keys to target indices and remembers the previous row's key order.
    keys: KeyResolver,
    /// Per-root extraction targets (direct columns or flattened static nested object subtrees).
    targets: Vec<CompiledTarget>,
    /// Number of decoded value columns (excluding the optional trailing `LINE_COLUMN`).
    column_count: usize,
    /// Assembles a line that crosses reader windows for the framing fallback.
    spill: Vec<u8>,
    /// A failed line's error, raised after the batch of the complete lines before it.
    failed: DeferredError,
    done: bool,
    dictionary: bool,
    /// Keep every row's line in a last column (`JsonProjection::with_line`).
    keep_lines: bool,
}

/// A batch that keeps lines ends early once they reach this many bytes, so that its string
/// offsets stay far from `u32::MAX` and a batch of long lines stays bounded.
const LINE_BATCH_BYTES: usize = 64 * 1024 * 1024;

/// The lines of a batch's rows, as `read_line` frames them (line ending included).
#[derive(Default)]
struct Lines {
    data: Vec<u8>,
    offsets: Vec<u32>,
}

impl Lines {
    fn push(&mut self, line: &[u8]) -> StreamResult<()> {
        if self.offsets.is_empty() {
            self.offsets.push(0);
        }
        self.data.extend_from_slice(line);
        let end = u32::try_from(self.data.len())
            .map_err(|_| StreamError::General("a line is too long for one batch (over 4 GiB)".to_string()))?;
        self.offsets.push(end);
        Ok(())
    }

    fn finish(mut self, len: usize) -> TypedColumn {
        if self.offsets.is_empty() {
            self.offsets.push(0);
        }
        debug_assert_eq!(self.offsets.len(), len + 1);
        TypedColumn::Utf8 {
            data: crate::simd::padded_vec::PaddedVec::from_vec(self.data),
            offsets: crate::simd::padded_vec::PaddedVec::from_vec(self.offsets),
            null: Bitmap::all_set(len),
            missing: Bitmap::all_set(len),
        }
    }
}

impl JsonBatchScanOperator {
    #[cfg(any(test, feature = "bench-internals"))]
    pub(crate) fn new(reader: Box<dyn BufRead>, fields: Vec<String>) -> Self {
        Self::new_projected(reader, JsonProjection::from_roots(fields))
    }

    pub(crate) fn new_projected(reader: Box<dyn BufRead>, projection: JsonProjection) -> Self {
        let plan = projection.json_scan_plan();
        let column_count = plan.column_names.len();
        let targets: Vec<CompiledTarget> = plan.root_targets.iter().map(CompiledTarget::from_target).collect();
        let mut names = plan.column_names;
        if projection.keeps_line() {
            names.push(crate::execution::field_analysis::LINE_COLUMN.to_string());
        }
        Self {
            reader,
            keys: KeyResolver::new(&plan.root_names),
            targets,
            column_count,
            schema: BatchSchema {
                types: vec![ColumnType::Mixed; names.len()],
                names,
            },
            spill: Vec::new(),
            failed: DeferredError::default(),
            done: false,
            dictionary: false,
            keep_lines: projection.keeps_line(),
        }
    }

    #[cfg(any(test, feature = "bench-internals"))]
    pub(crate) fn with_dictionary_encoding(mut self, enabled: bool) -> Self {
        self.dictionary = enabled;
        self
    }
}

/// Waits out `Interrupted` reads, as `read_until` does. The caller takes the
/// window with its own `fill_buf` call right after, which the readers here
/// then answer from what is already buffered.
fn await_data(reader: &mut dyn BufRead) -> StreamResult<()> {
    loop {
        match reader.fill_buf() {
            Ok(_) => return Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
            Err(error) => return Err(StreamError::Reader(error.to_string())),
        }
    }
}

/// Scans the next line into the row it begins: usually straight from the
/// reader's window, and otherwise through framing that replicates
/// `BufRead::read_line` byte for byte — split at the first newline, assemble
/// a line crossing windows in `spill`, validate the complete line's UTF-8,
/// and hand the line verbatim to the line parsers, so every acceptance,
/// value, error and position stays that of read_line framing. `Ok(None)` is
/// the end of input at a line boundary; a reader that ends mid-attempt (a
/// cancelled scan) may leave its begun row behind, which the batch's `len`
/// never exposes.
fn scan_line(
    reader: &mut dyn BufRead,
    spill: &mut Vec<u8>,
    keys: &mut KeyResolver,
    targets: &mut [CompiledTarget],
    columns: &mut [JsonColumnBuilder],
    mut lines: Option<&mut Lines>,
) -> StreamResult<Option<()>> {
    await_data(reader)?;
    let window = reader.fill_buf().map_err(|err| StreamError::Reader(err.to_string()))?;
    if window.is_empty() {
        return Ok(None);
    }
    if let Ok(consumed) = parse_targeted_columns_window(window, keys, targets, columns) {
        // The bytes the window scan took are the line `read_line` would frame here.
        let kept = match lines.as_deref_mut() {
            Some(lines) => lines.push(&window[..consumed]),
            None => Ok(()),
        };
        reader.consume(consumed);
        return kept.map(Some);
    }
    // The window scan refused the line: frame it as read_line would and let
    // the line parsers decide.
    await_data(reader)?;
    let window = reader.fill_buf().map_err(|err| StreamError::Reader(err.to_string()))?;
    if let Some(end) = memchr::memchr(b'\n', window) {
        let utf8 = std::str::from_utf8(&window[..=end]);
        let is_utf8 = utf8.is_ok();
        let parsed = utf8
            .ok()
            .map(|line| parse_targeted_columns_framed(line, keys, targets, columns).is_ok());
        let kept = match (parsed, lines.as_deref_mut()) {
            (Some(true), Some(lines)) => lines.push(&window[..=end]),
            _ => Ok(()),
        };
        reader.consume(end + 1);
        return match (is_utf8, parsed) {
            (true, Some(true)) => kept.map(Some),
            (false, _) => Err(StreamError::Reader("stream did not contain valid UTF-8".to_string())),
            _ => Err(StreamError::Reader("invalid JSON input".to_string())),
        };
    }
    spill.clear();
    spill.extend_from_slice(window);
    let taken = window.len();
    reader.consume(taken);
    loop {
        await_data(reader)?;
        let window = reader.fill_buf().map_err(|err| StreamError::Reader(err.to_string()))?;
        if window.is_empty() {
            break;
        }
        match memchr::memchr(b'\n', window) {
            Some(end) => {
                spill.extend_from_slice(&window[..=end]);
                reader.consume(end + 1);
                break;
            }
            None => {
                let taken = window.len();
                spill.extend_from_slice(window);
                reader.consume(taken);
            }
        }
    }
    if spill.is_empty() {
        // The reader ended at this line boundary between the two looks (a
        // cancelled scan): end of input, as read_line would report it.
        return Ok(None);
    }
    let Ok(line) = std::str::from_utf8(spill) else {
        return Err(StreamError::Reader("stream did not contain valid UTF-8".to_string()));
    };
    if parse_targeted_columns_framed(line, keys, targets, columns).is_ok() {
        match lines {
            Some(lines) => lines.push(spill).map(Some),
            None => Ok(Some(())),
        }
    } else {
        Err(StreamError::Reader("invalid JSON input".to_string()))
    }
}

impl BatchStream for JsonBatchScanOperator {
    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        self.failed.raise()?;
        if self.done {
            return Ok(None);
        }
        let mut columns: Vec<_> = (0..self.column_count).map(|_| JsonColumnBuilder::new()).collect();
        let mut lines = self.keep_lines.then(Lines::default);
        let dictionary = self.dictionary;
        // The decoded columns, then the lines of the first `len` rows: a failed line has
        // written nothing to `lines`.
        let finish = |columns: Vec<JsonColumnBuilder>, lines: Option<Lines>, len: usize| -> Vec<TypedColumn> {
            let mut finished: Vec<TypedColumn> = columns.into_iter().map(|column| column.finish(dictionary)).collect();
            finished.extend(lines.map(|lines| lines.finish(len)));
            finished
        };
        let mut len = 0;
        while len < BATCH_SIZE && lines.as_ref().is_none_or(|lines| lines.data.len() < LINE_BATCH_BYTES) {
            match scan_line(
                &mut *self.reader,
                &mut self.spill,
                &mut self.keys,
                &mut self.targets,
                &mut columns,
                lines.as_mut(),
            ) {
                Ok(Some(())) => len += 1,
                Ok(None) => {
                    self.done = true;
                    break;
                }
                Err(error) => {
                    // The model reads and evaluates each row before the next line is parsed
                    // (`scanRows`), so the complete lines before a failed one are a batch of
                    // their own: downstream stages evaluate them, and an expression error
                    // there outranks this line's error. The failed line's writes are dropped.
                    self.done = true;
                    if len == 0 {
                        return Err(error);
                    }
                    for column in &mut columns {
                        column.rollback_to(len);
                    }
                    let batch = ColumnBatch {
                        columns: finish(columns, lines, len),
                        names: self.schema.names.clone(),
                        selection: SelectionVector::All,
                        len,
                    };
                    return self.failed.defer(batch, error);
                }
            }
        }
        if len == 0 {
            return Ok(None);
        }
        Ok(Some(ColumnBatch {
            columns: finish(columns, lines, len),
            names: self.schema.names.clone(),
            selection: SelectionVector::All,
            len,
        }))
    }

    fn schema(&self) -> &BatchSchema {
        &self.schema
    }

    fn close(&self) {}
}

pub(crate) fn typed_column(values: Vec<Value>) -> TypedColumn {
    let len = values.len();
    let mut null = Bitmap::all_set(len);
    let mut missing = Bitmap::all_set(len);
    let mut kind = None;
    let mut string_bytes = 0;
    for (row, value) in values.iter().enumerate() {
        let value_kind = match value {
            Value::Null => {
                null.unset(row);
                continue;
            }
            Value::Missing => {
                missing.unset(row);
                continue;
            }
            Value::Int(_) => ColumnType::Int64,
            Value::Float(_) => ColumnType::Float64,
            Value::Boolean(_) => ColumnType::Boolean,
            Value::String(value) => {
                string_bytes += value.len();
                ColumnType::Utf8
            }
            _ => ColumnType::Mixed,
        };
        kind = Some(match kind {
            None => value_kind,
            Some(previous) if previous == value_kind => previous,
            _ => ColumnType::Mixed,
        });
    }
    match kind.unwrap_or(ColumnType::Mixed) {
        ColumnType::Int64 => {
            // Include SIMD tail padding in the allocation made before filling.
            let mut data = PaddedVecBuilder::with_capacity(len + 8);
            for value in values {
                data.push(match value {
                    Value::Int(value) => value,
                    _ => 0,
                });
            }
            TypedColumn::Int64 {
                data: data.seal(),
                null,
                missing,
            }
        }
        ColumnType::Float64 => {
            let mut data = PaddedVecBuilder::with_capacity(len + 8);
            for value in values {
                data.push(match value {
                    Value::Float(value) => value.0,
                    _ => 0.0,
                });
            }
            TypedColumn::Float64 {
                data: data.seal(),
                null,
                missing,
            }
        }
        ColumnType::Boolean => {
            let mut data = Bitmap::all_unset(len);
            for (row, value) in values.into_iter().enumerate() {
                if matches!(value, Value::Boolean(true)) {
                    data.set(row);
                }
            }
            TypedColumn::Boolean { data, null, missing }
        }
        ColumnType::Utf8 => {
            let mut data = PaddedVecBuilder::with_capacity(string_bytes + 32);
            let mut offsets = PaddedVecBuilder::with_capacity(len + 9);
            offsets.push(0);
            for value in values {
                if let Value::String(value) = value {
                    data.extend_from_slice(value.as_bytes());
                }
                offsets.push(data.len() as u32);
            }
            TypedColumn::Utf8 {
                data: data.seal(),
                offsets: offsets.seal(),
                null,
                missing,
            }
        }
        _ => TypedColumn::Mixed {
            data: values,
            null,
            missing,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::types::Value;
    use crate::execution::batch::{BATCH_SIZE, BatchToRowAdapter};
    use crate::execution::datasource::{ReaderBuilder, RecordRead};
    use crate::execution::field_analysis::{JsonFieldProjection, leaf_column_name};
    use ordered_float::OrderedFloat;
    use std::io::{BufReader, Cursor, Write};

    fn scanner(input: impl Into<Vec<u8>>, fields: &[&str]) -> JsonBatchScanOperator {
        JsonBatchScanOperator::new(
            Box::new(Cursor::new(input.into())),
            fields.iter().map(|field| (*field).to_string()).collect(),
        )
    }

    #[test]
    fn indexed_nested_projections_follow_columns_not_input_key_order() {
        use crate::common::types::DataSource;
        use crate::execution::field_analysis::extract_required_json_fields;
        use crate::execution::types::{Expression, Named, Node};
        use crate::syntax::ast::{PathExpr, PathSegment};
        let expressions = [&["z", "keep"][..], &["a", "deep", "keep"], &["whole"]]
            .iter()
            .map(|segments| {
                Named::Expression(
                    Expression::Variable(PathExpr::new(
                        segments
                            .iter()
                            .map(|name| PathSegment::AttrName((*name).into()))
                            .collect(),
                    )),
                    None,
                )
            })
            .collect();
        let plan = Node::Map(
            expressions,
            Box::new(Node::DataSource(DataSource::Stdin("jsonl".into(), "it".into()), vec![])),
        );
        let projection = extract_required_json_fields(&plan).unwrap();
        let input = r#"{"z":{"keep":1,"drop":2},"whole":{"left":3,"right":4},"a":{"deep":{"keep":5}},"\u0061":{"deep":{"keep":6,"drop":7},"drop":8}}"#;
        let mut scan = JsonBatchScanOperator::new_projected(Box::new(Cursor::new(input)), projection);
        let batch = scan.next_batch().unwrap().unwrap();
        assert_eq!(
            batch.names,
            [
                leaf_column_name(&["a", "deep", "keep"]),
                "whole".to_string(),
                leaf_column_name(&["z", "keep"]),
            ]
        );
        assert!(matches!(batch.columns[0], TypedColumn::Int64 { .. }));
        assert!(matches!(batch.columns[2], TypedColumn::Int64 { .. }));
        assert_eq!(BatchToRowAdapter::extract_value(&batch.columns[0], 0), Value::Int(6));
        assert_eq!(BatchToRowAdapter::extract_value(&batch.columns[2], 0), Value::Int(1));
        let expected_whole = crate::execution::json_reader::parse_record(r#"{"left":3,"right":4}"#, None).unwrap();
        assert_eq!(
            BatchToRowAdapter::extract_value(&batch.columns[1], 0),
            Value::Object(Box::new(expected_whole))
        );
    }

    #[test]
    fn flattened_nested_leaves_reset_on_duplicate_outer_key_and_validate_non_objects() {
        use crate::common::types::DataSource;
        use crate::execution::field_analysis::extract_required_json_fields;
        use crate::execution::types::{Expression, Named, Node};
        use crate::syntax::ast::{PathExpr, PathSegment};
        let path = |segs: &[&str]| {
            Named::Expression(
                Expression::Variable(PathExpr::new(
                    segs.iter().map(|s| PathSegment::AttrName((*s).into())).collect(),
                )),
                None,
            )
        };
        let plan = Node::Map(
            vec![path(&["req", "status"]), path(&["req", "id"])],
            Box::new(Node::DataSource(DataSource::Stdin("jsonl".into(), "it".into()), vec![])),
        );
        let projection = extract_required_json_fields(&plan).unwrap();
        // Fast path and serde_json fallback (escaped key `\u0072eq`) must agree on:
        // - normal row -> typed Int64 + Utf8
        // - duplicate outer key dropping a leaf -> MISSING
        // - duplicate outer key replacing with non-object -> MISSING
        // - non-object first occurrence -> MISSING
        // - null leaf -> NULL (distinct from MISSING)
        let input = concat!(
            "{\"req\":{\"id\":\"r1\",\"status\":200}}\n",
            "{\"req\":{\"id\":\"r2\",\"status\":500},\"req\":{\"other\":9}}\n",
            "{\"req\":{\"id\":\"r3\",\"status\":404},\"\\u0072eq\":{\"other\":9}}\n",
            "{\"req\":{\"id\":\"r4\",\"status\":201},\"req\":null}\n",
            "{\"req\":123}\n",
            "{\"req\":{\"id\":null,\"status\":null}}\n",
        );
        let mut scan = JsonBatchScanOperator::new_projected(Box::new(Cursor::new(input)), projection);
        let batch = scan.next_batch().unwrap().unwrap();
        assert_eq!(batch.len, 6);
        assert_eq!(
            batch.names,
            [leaf_column_name(&["req", "id"]), leaf_column_name(&["req", "status"])]
        );
        assert!(matches!(batch.columns[0], TypedColumn::Utf8 { .. }));
        assert!(matches!(batch.columns[1], TypedColumn::Int64 { .. }));
        let got_id: Vec<Value> = (0..6)
            .map(|r| BatchToRowAdapter::extract_value(&batch.columns[0], r))
            .collect();
        let got_status: Vec<Value> = (0..6)
            .map(|r| BatchToRowAdapter::extract_value(&batch.columns[1], r))
            .collect();
        assert_eq!(
            got_id,
            vec![
                Value::String("r1".into()),
                Value::Missing,
                Value::Missing,
                Value::Missing,
                Value::Missing,
                Value::Null,
            ]
        );
        assert_eq!(
            got_status,
            vec![
                Value::Int(200),
                Value::Missing,
                Value::Missing,
                Value::Missing,
                Value::Missing,
                Value::Null,
            ]
        );
    }

    #[test]
    fn test_json_batch_primitive_columns_preserve_null_and_missing() {
        let mut scan = scanner(
            b"{\"n\":7,\"s\":\"hello\",\"b\":true,\"f\":1.5}\n{\"n\":null,\"s\":null,\"b\":null,\"f\":null}\n{}"
                .to_vec(),
            &["n", "s", "b", "f"],
        );
        assert_eq!(scan.schema().types, vec![ColumnType::Mixed; 4]);
        let batch = scan.next_batch().unwrap().unwrap();
        assert_eq!(batch.len, 3);
        assert!(matches!(batch.columns[0], TypedColumn::Int64 { .. }));
        assert!(matches!(batch.columns[1], TypedColumn::Utf8 { .. }));
        assert!(matches!(batch.columns[2], TypedColumn::Boolean { .. }));
        assert!(matches!(batch.columns[3], TypedColumn::Float64 { .. }));
        let expected = [
            Value::Int(7),
            Value::String("hello".into()),
            Value::Boolean(true),
            Value::Float(OrderedFloat(1.5)),
        ];
        for (column, expected) in batch.columns.iter().zip(expected) {
            assert_eq!(BatchToRowAdapter::extract_value(column, 0), expected);
            assert_eq!(BatchToRowAdapter::extract_value(column, 1), Value::Null);
            assert_eq!(BatchToRowAdapter::extract_value(column, 2), Value::Missing);
        }
        assert!(scan.next_batch().unwrap().is_none());
    }

    #[test]
    fn test_json_batch_mixed_types_are_not_coerced() {
        let mut scan = scanner(
            "{\"x\":1}\n{\"x\":1.0}\n{\"x\":true}\n{\"x\":\"1\"}\n{\"x\":null}\n{}",
            &["x"],
        );
        let batch = scan.next_batch().unwrap().unwrap();
        assert!(matches!(batch.columns[0], TypedColumn::Mixed { .. }));
        for (row, expected) in [
            Value::Int(1),
            Value::Float(OrderedFloat(1.0)),
            Value::Boolean(true),
            Value::String("1".into()),
            Value::Null,
            Value::Missing,
        ]
        .into_iter()
        .enumerate()
        {
            let actual = BatchToRowAdapter::extract_value(&batch.columns[0], row);
            assert_eq!(std::mem::discriminant(&actual), std::mem::discriminant(&expected));
            assert_eq!(actual, expected);
        }
    }

    #[test]
    fn test_json_batch_type_can_change_between_batches() {
        let mut input = "{\"x\":1}\n".repeat(BATCH_SIZE);
        input.push_str("{\"x\":\"later\"}");
        let mut scan = scanner(input, &["x"]);
        let first = scan.next_batch().unwrap().unwrap();
        assert_eq!(first.len, BATCH_SIZE);
        assert!(matches!(first.columns[0], TypedColumn::Int64 { .. }));
        let second = scan.next_batch().unwrap().unwrap();
        assert_eq!(second.len, 1);
        assert!(matches!(second.columns[0], TypedColumn::Utf8 { .. }));
        assert!(scan.next_batch().unwrap().is_none());
    }

    #[test]
    fn test_json_batch_count_has_rows_without_columns() {
        let mut scan = scanner("{\"ignored\":[1,true,null]}\n".repeat(BATCH_SIZE + 1), &[]);
        let first = scan.next_batch().unwrap().unwrap();
        assert!(first.columns.is_empty());
        assert_eq!(first.len, BATCH_SIZE);
        let last = scan.next_batch().unwrap().unwrap();
        assert_eq!(last.len, 1);
        assert!(scan.next_batch().unwrap().is_none());
    }

    #[test]
    fn test_json_batch_validation_matches_projected_reader() {
        for input in [
            r#"{"x":1,"ignored":1e9999}"#,
            r#"{"x":1,"ignored":9223372036854775808}"#,
            r#"{"x":1,"ignored":-9223372036854775809}"#,
            r#"{"x":1,"ignored":18446744073709551615}"#,
            r#"{"x":1,"ignored":"\uD800"}"#,
            r#"{"x":1,"ignored":{"\uD800":0}}"#,
            r#"{"x":1,"ignored":[1,]}"#,
            r#"{"x":1} trailing"#,
            "[]",
            " \n",
        ] {
            for fields in [&["x"][..], &[][..]] {
                let mut scan = scanner(input, fields);
                assert!(matches!(scan.next_batch(), Err(StreamError::Reader(_))), "{input}");
            }
        }
        let mut scan = scanner(vec![b'{', b'"', b'x', b'"', b':', b'"', 0xff, b'"', b'}'], &["x"]);
        assert!(matches!(scan.next_batch(), Err(StreamError::Reader(_))));
    }

    #[test]
    fn test_json_batch_matches_reader_for_escaped_keys_duplicates_and_nested_values() {
        let input = r#"{"omit":0,"\u0078":{"a":1,"b":2,"a":3},"x":[null,{"a":1,"b":2,"a":4}],"f":9223372036854775807}"#;
        let fields = vec!["x".to_string(), "f".to_string(), "absent".to_string()];
        let mut reader = ReaderBuilder::new("jsonl".into())
            .with_required_fields(fields.clone())
            .with_reader(input.as_bytes())
            .unwrap();
        let expected = reader.read_record().unwrap().unwrap().into_variables();
        let mut scan = scanner(input, &["x", "f", "absent"]);
        let batch = scan.next_batch().unwrap().unwrap();
        for (name, column) in batch.names.iter().zip(&batch.columns) {
            assert_eq!(
                BatchToRowAdapter::extract_value(column, 0),
                expected.get(name).cloned().unwrap_or(Value::Missing)
            );
        }
    }

    #[test]
    fn test_json_batch_reads_gzip_bufread_and_empty_input() {
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        encoder.write_all(b"{\"x\":1}\r\n{\"x\":2}").unwrap();
        let decoder = flate2::read::GzDecoder::new(Cursor::new(encoder.finish().unwrap()));
        let mut scan = JsonBatchScanOperator::new(Box::new(BufReader::new(decoder)), vec!["x".into()]);
        let batch = scan.next_batch().unwrap().unwrap();
        assert_eq!(batch.len, 2);
        assert_eq!(BatchToRowAdapter::extract_value(&batch.columns[0], 1), Value::Int(2));
        assert!(scanner(Vec::new(), &[]).next_batch().unwrap().is_none());
    }

    #[test]
    fn test_json_batch_dictionary_preserves_escaped_strings_null_and_missing() {
        let rows = [
            r#"{"s":"Chrome\\Agent"}"#,
            r#"{"s":"\u0043hrome\\Agent"}"#,
            r#"{"s":""}"#,
            r#"{"s":null}"#,
            "{}",
        ];
        let input = (0..BATCH_SIZE)
            .map(|row| format!("{}\n", rows[row % rows.len()]))
            .collect::<String>();
        let mut scan = scanner(input, &["s"]).with_dictionary_encoding(true);
        let batch = scan.next_batch().unwrap().unwrap();
        assert!(matches!(batch.columns[0], TypedColumn::DictUtf8 { .. }));
        for row in 0..batch.len {
            let expected = match row % rows.len() {
                0 | 1 => Value::String("Chrome\\Agent".into()),
                2 => Value::String("".into()),
                3 => Value::Null,
                _ => Value::Missing,
            };
            assert_eq!(BatchToRowAdapter::extract_value(&batch.columns[0], row), expected);
        }
    }

    #[test]
    fn test_json_batch_dictionary_adapts_to_cardinality_between_batches() {
        let mut input = "{\"s\":\"a moderately long repeated user agent string\"}\n".repeat(BATCH_SIZE);
        for row in 0..BATCH_SIZE {
            input.push_str(&format!("{{\"s\":\"unique request identifier {row:08}\"}}\n"));
        }
        let mut scan = scanner(input, &["s"]).with_dictionary_encoding(true);
        assert!(matches!(
            scan.next_batch().unwrap().unwrap().columns[0],
            TypedColumn::DictUtf8 { .. }
        ));
        let batch = scan.next_batch().unwrap().unwrap();
        assert!(matches!(batch.columns[0], TypedColumn::Utf8 { .. }));
        assert_eq!(
            BatchToRowAdapter::extract_value(&batch.columns[0], BATCH_SIZE - 1),
            Value::String(format!("unique request identifier {:08}", BATCH_SIZE - 1).into())
        );
    }

    #[test]
    fn test_json_batch_dictionary_can_be_disabled_for_control_measurements() {
        let input = "{\"s\":\"a repeated long string for dictionary encoding\"}\n".repeat(BATCH_SIZE);
        let mut scan = scanner(input, &["s"]).with_dictionary_encoding(false);
        assert!(matches!(
            scan.next_batch().unwrap().unwrap().columns[0],
            TypedColumn::Utf8 { .. }
        ));
    }

    /// A `BufRead` that reveals the input at most `window` bytes at a time, to
    /// force every window-boundary and spill path in the operator's framing.
    struct WindowedReader {
        data: Vec<u8>,
        pos: usize,
        window: usize,
    }

    impl WindowedReader {
        fn new(data: impl Into<Vec<u8>>, window: usize) -> Self {
            Self {
                data: data.into(),
                pos: 0,
                window,
            }
        }
    }

    impl std::io::Read for WindowedReader {
        fn read(&mut self, output: &mut [u8]) -> std::io::Result<usize> {
            let input = self.fill_buf()?;
            let len = input.len().min(output.len());
            output[..len].copy_from_slice(&input[..len]);
            self.consume(len);
            Ok(len)
        }
    }

    impl BufRead for WindowedReader {
        fn fill_buf(&mut self) -> std::io::Result<&[u8]> {
            let end = self.pos.saturating_add(self.window).min(self.data.len());
            Ok(&self.data[self.pos..end])
        }
        fn consume(&mut self, amount: usize) {
            self.pos = (self.pos + amount).min(self.data.len());
        }
    }

    /// Returns `Err(Interrupted)` before every productive `fill_buf`, which
    /// `read_line` retries and the operator must retry too.
    struct InterruptingReader {
        inner: WindowedReader,
        ready: bool,
    }

    impl std::io::Read for InterruptingReader {
        fn read(&mut self, output: &mut [u8]) -> std::io::Result<usize> {
            let input = self.fill_buf()?;
            let len = input.len().min(output.len());
            output[..len].copy_from_slice(&input[..len]);
            self.consume(len);
            Ok(len)
        }
    }

    impl BufRead for InterruptingReader {
        fn fill_buf(&mut self) -> std::io::Result<&[u8]> {
            if !self.ready {
                self.ready = true;
                return Err(std::io::Error::new(std::io::ErrorKind::Interrupted, "interrupted"));
            }
            self.inner.fill_buf()
        }
        fn consume(&mut self, amount: usize) {
            self.ready = false;
            self.inner.consume(amount);
        }
    }

    /// Serves a data prefix, then fails every read with a persistent error.
    struct FailingReader {
        data: Vec<u8>,
        pos: usize,
        window: usize,
    }

    impl std::io::Read for FailingReader {
        fn read(&mut self, output: &mut [u8]) -> std::io::Result<usize> {
            let input = self.fill_buf()?;
            let len = input.len().min(output.len());
            output[..len].copy_from_slice(&input[..len]);
            self.consume(len);
            Ok(len)
        }
    }

    impl BufRead for FailingReader {
        fn fill_buf(&mut self) -> std::io::Result<&[u8]> {
            if self.pos >= self.data.len() {
                return Err(std::io::Error::other("stream failed"));
            }
            let end = (self.pos + self.window).min(self.data.len());
            Ok(&self.data[self.pos..end])
        }
        fn consume(&mut self, amount: usize) {
            self.pos = (self.pos + amount).min(self.data.len());
        }
    }

    /// Every row of the stream, extracted column by column, or the point where
    /// the scan fails. The complete rows before a failed line or read are
    /// kept, as the operator returns them in a batch before the error.
    type ScanOutcome = Result<Vec<Vec<Value>>, Vec<Vec<Value>>>;

    fn collect_scan(mut scan: JsonBatchScanOperator, field_count: usize) -> ScanOutcome {
        let mut rows = Vec::new();
        loop {
            match scan.next_batch() {
                Ok(Some(batch)) => {
                    for row in 0..batch.len {
                        rows.push(
                            (0..field_count)
                                .map(|column| BatchToRowAdapter::extract_value(&batch.columns[column], row))
                                .collect(),
                        );
                    }
                }
                Ok(None) => return Ok(rows),
                Err(_) => return Err(rows),
            }
        }
    }

    /// The framing oracle, pinned to `BufRead::read_line` forever: whatever the
    /// operator's framing becomes, it must split, validate and parse lines
    /// exactly as this loop does today.
    fn reference_scan(input: &[u8], fields: &[&str]) -> ScanOutcome {
        use crate::execution::json_reader::parse_projected_columns;
        let names: Vec<String> = fields.iter().map(|field| (*field).to_string()).collect();
        let projection = JsonProjection::from_roots(names.clone());
        let field_projections: Vec<JsonFieldProjection> = names
            .iter()
            .map(|name| projection.fields()[name.as_str()].clone())
            .collect();
        let mut keys = KeyResolver::new(&names);
        let mut reader = Cursor::new(input);
        let mut line = String::new();
        let mut rows = Vec::new();
        loop {
            let mut columns: Vec<_> = (0..names.len()).map(|_| JsonColumnBuilder::new()).collect();
            let mut len = 0;
            let mut done = false;
            let mut failed = false;
            while len < BATCH_SIZE {
                line.clear();
                match reader.read_line(&mut line) {
                    Ok(0) => {
                        done = true;
                        break;
                    }
                    Ok(_) => {}
                    Err(_) => {
                        failed = true;
                        break;
                    }
                }
                if parse_projected_columns(&line, &mut keys, &mut columns, Some(&field_projections)).is_err() {
                    failed = true;
                    break;
                }
                len += 1;
            }
            // A failed line's begun row stays behind in the builders at index
            // `len`; only the complete rows before it are extracted.
            let columns: Vec<_> = columns.into_iter().map(|column| column.finish(false)).collect();
            for row in 0..len {
                rows.push(
                    (0..names.len())
                        .map(|column| BatchToRowAdapter::extract_value(&columns[column], row))
                        .collect(),
                );
            }
            if failed {
                return Err(rows);
            }
            if done {
                return Ok(rows);
            }
        }
    }

    fn assert_value_bits_eq(actual: &Value, expected: &Value, context: &str) {
        assert_eq!(
            std::mem::discriminant(actual),
            std::mem::discriminant(expected),
            "value variant {actual:?} vs {expected:?}: {context}"
        );
        match (actual, expected) {
            (Value::Float(actual), Value::Float(expected)) => {
                assert_eq!(actual.0.to_bits(), expected.0.to_bits(), "float bits: {context}");
            }
            (Value::Array(actual), Value::Array(expected)) => {
                assert_eq!(actual.len(), expected.len(), "array length: {context}");
                for (actual, expected) in actual.iter().zip(expected.iter()) {
                    assert_value_bits_eq(actual, expected, context);
                }
            }
            (Value::Object(actual), Value::Object(expected)) => {
                assert_eq!(actual.len(), expected.len(), "object length: {context}");
                for ((actual_key, actual_value), (expected_key, expected_value)) in actual.iter().zip(expected.iter()) {
                    assert_eq!(actual_key, expected_key, "object key: {context}");
                    assert_value_bits_eq(actual_value, expected_value, context);
                }
            }
            _ => assert_eq!(actual, expected, "{context}"),
        }
    }

    fn assert_outcome_eq(actual: &ScanOutcome, expected: &ScanOutcome, context: &str) {
        assert_eq!(actual.is_ok(), expected.is_ok(), "scan outcome: {context}");
        let (actual_rows, expected_rows) = match (actual, expected) {
            (Ok(actual), Ok(expected)) | (Err(actual), Err(expected)) => (actual, expected),
            _ => unreachable!(),
        };
        assert_eq!(actual_rows.len(), expected_rows.len(), "row count: {context}");
        for (row, (actual, expected)) in actual_rows.iter().zip(expected_rows.iter()).enumerate() {
            assert_eq!(actual.len(), expected.len(), "field count, row {row}: {context}");
            for (actual, expected) in actual.iter().zip(expected.iter()) {
                assert_value_bits_eq(actual, expected, &format!("row {row}: {context}"));
            }
        }
    }

    /// Window shapes that exercise zero-copy whole-window framing, lines
    /// crossing window boundaries, multi-byte characters split across windows,
    /// and one-byte trickles.
    const WINDOW_SIZES: [usize; 8] = [1, 2, 3, 5, 8, 16, 64, usize::MAX];

    fn assert_framing_matches_read_line(input: &[u8], fields: &[&str], context: &str) {
        let expected = reference_scan(input, fields);
        for window in WINDOW_SIZES {
            let scan = JsonBatchScanOperator::new(
                Box::new(WindowedReader::new(input.to_vec(), window)),
                fields.iter().map(|field| (*field).to_string()).collect(),
            );
            let actual = collect_scan(scan, fields.len());
            assert_outcome_eq(&actual, &expected, &format!("{context}, window {window}"));
        }
        let scan = JsonBatchScanOperator::new(
            Box::new(InterruptingReader {
                inner: WindowedReader::new(input.to_vec(), 7),
                ready: false,
            }),
            fields.iter().map(|field| (*field).to_string()).collect(),
        );
        let actual = collect_scan(scan, fields.len());
        assert_outcome_eq(&actual, &expected, &format!("{context}, interrupting reader"));
    }

    /// Line framing must behave exactly like `BufRead::read_line` at every
    /// window shape: splits at the first `\n`, keeps `\r`, validates each
    /// line's UTF-8, hands parsers the line verbatim, and treats end of input
    /// without a newline as the final line.
    #[test]
    fn framing_edge_cases_match_read_line_splitting() {
        let long_string = "x".repeat(300);
        let long_line = format!("{{\"a\":1,\"s\":\"{}\"}}\n{{\"a\":2}}\n", "y".repeat(5000));
        let cases: Vec<(&str, Vec<u8>)> = vec![
            ("plain lines", b"{\"a\":1}\n{\"a\":2}\n".to_vec()),
            ("crlf lines", b"{\"a\":1}\r\n{\"a\":2}\r\n".to_vec()),
            ("no final newline", b"{\"a\":1}\n{\"a\":2}".to_vec()),
            ("final carriage return only", b"{\"a\":1}\r".to_vec()),
            ("empty input", Vec::new()),
            ("single newline", b"\n".to_vec()),
            ("blank line between rows", b"{\"a\":1}\n\n{\"a\":2}\n".to_vec()),
            ("whitespace-only line", b"{\"a\":1}\n \t\r\n{\"a\":2}\n".to_vec()),
            ("trailing blank line", b"{\"a\":1}\n\n".to_vec()),
            ("leading whitespace in line", b"  {\"a\":1}\n\t{\"a\":2}\n".to_vec()),
            ("trailing whitespace in line", b"{\"a\":1} \t\r\n{\"a\":2}  \n".to_vec()),
            ("newline splits a value", b"{\"a\":\n1}\n".to_vec()),
            ("newline inside a string", b"{\"s\":\"a\nb\"}\n".to_vec()),
            ("escaped newline in string", b"{\"s\":\"a\\nb\",\"a\":3}\n".to_vec()),
            ("two values on one line", b"{\"a\":1}{\"a\":2}\n".to_vec()),
            ("trailing junk on line", b"{\"a\":1} x\n{\"a\":2}\n".to_vec()),
            ("bom before first line", b"\xef\xbb\xbf{\"a\":1}\n".to_vec()),
            ("invalid utf8 in wanted string", b"{\"s\":\"\xff\"}\n".to_vec()),
            (
                "invalid utf8 in ignored string",
                b"{\"a\":1,\"ignored\":\"\xff\"}\n".to_vec(),
            ),
            ("invalid utf8 outside strings", b"{\"a\":1}\xff\n{\"a\":2}\n".to_vec()),
            (
                "invalid utf8 after valid rows",
                b"{\"a\":1}\n{\"a\":2}\n\xc3{\"a\":3}\n".to_vec(),
            ),
            (
                "truncated multi-byte before newline",
                b"{\"s\":\"\xc3\"}\n{\"a\":2}\n".to_vec(),
            ),
            (
                "multi-byte key and value",
                "{\"é\":1,\"s\":\"héllo wörld\"}\n".as_bytes().to_vec(),
            ),
            (
                "multi-byte split across windows",
                "{\"s\":\"ααββγγδδεε\",\"a\":7}\n{\"s\":\"中文日本語\"}\n"
                    .as_bytes()
                    .to_vec(),
            ),
            (
                "long string value",
                format!("{{\"s\":\"{long_string}\",\"a\":1}}\n").into_bytes(),
            ),
            ("line longer than large windows", long_line.into_bytes()),
            ("control byte in string", b"{\"s\":\"a\x01b\"}\n".to_vec()),
            (
                "float and int values",
                b"{\"a\":3.2087,\"s\":\"q\"}\n{\"a\":-0.0}\n{\"a\":2147483648}\n".to_vec(),
            ),
            (
                "nested wanted and ignored values",
                b"{\"a\":{\"deep\":[1,2.5,null]},\"ignored\":{\"x\":[true,false]},\"s\":\"v\"}\n".to_vec(),
            ),
            (
                "duplicate keys",
                b"{\"a\":\"drop\",\"a\":42,\"s\":\"kept\",\"s\":\"last\"}\n".to_vec(),
            ),
            (
                "escapes in wanted string",
                b"{\"s\":\"\\u0041\\\\ \\\"q\\\" \\uD83D\\uDE00\"}\n".to_vec(),
            ),
            ("empty object lines", b"{}\n{}\n".to_vec()),
            ("deep nesting bails to serde", {
                let mut line = b"{\"a\":".to_vec();
                line.extend(std::iter::repeat_n(b'[', 120));
                line.push(b'0');
                line.extend(std::iter::repeat_n(b']', 120));
                line.extend(b"}\n");
                line.extend(b"{\"a\":5}\n");
                line
            }),
        ];
        for (name, input) in &cases {
            assert_framing_matches_read_line(input, &["a", "s"], name);
            assert_framing_matches_read_line(input, &[], &format!("{name}, zero columns"));
        }
    }

    /// A full batch of valid rows followed by an invalid line: the full batch
    /// is returned, the next call errors, exactly as with `read_line` framing.
    #[test]
    fn framing_error_after_full_batch_keeps_completed_batches() {
        let mut input = "{\"a\":1}\n".repeat(BATCH_SIZE).into_bytes();
        input.extend(b"{\"a\":\n");
        input.extend(b"{\"a\":2}\n");
        assert_framing_matches_read_line(&input, &["a"], "error after full batch");
    }

    /// Lines crossing the 64 KiB `BufReader` capacity used by the sequential
    /// scan paths, with multi-byte characters placed on the boundary.
    #[test]
    fn framing_handles_lines_longer_than_reader_buffers() {
        let payload = "é".repeat(40 * 1024);
        let input = format!("{{\"s\":\"{payload}\",\"a\":1}}\n{{\"a\":2}}\n").into_bytes();
        for window in [1024, 4096, 64 * 1024] {
            let expected = reference_scan(&input, &["a", "s"]);
            let scan = JsonBatchScanOperator::new(
                Box::new(WindowedReader::new(input.clone(), window)),
                vec!["a".into(), "s".into()],
            );
            let actual = collect_scan(scan, 2);
            assert_outcome_eq(&actual, &expected, &format!("long line, window {window}"));
        }
    }

    /// With `with_line`, the last column holds every accepted row's line exactly as
    /// `read_line` frames it — for lines taken straight from the window, lines the window
    /// scan refuses, and lines assembled across windows — and nothing for a failed line.
    #[test]
    fn kept_lines_are_the_lines_read_line_frames_on_every_framing_path() {
        use crate::execution::field_analysis::LINE_COLUMN;
        use std::io::BufRead as _;
        let long = "é".repeat(3000);
        let input = format!(
            "{{\"a\":1,\"s\":\"x\"}}\n  {{ \"a\" : 2 }}  \r\n{{\"s\":\"{long}\",\"a\":3}}\n\
             {{\"a\":4,\"u\":\"\\u00e9\",\"n\":1.50}}\n{{\"a\":5,\"a\":6}}\n{{\"a\":7}}"
        )
        .into_bytes();
        let mut expected = Vec::new();
        let mut reader = Cursor::new(input.clone());
        loop {
            let mut line = String::new();
            if reader.read_line(&mut line).unwrap() == 0 {
                break;
            }
            expected.push(line);
        }
        assert_eq!(expected.len(), 6);
        for window in [1, 7, 64, 1024, 1 << 20] {
            let mut scan = JsonBatchScanOperator::new_projected(
                Box::new(WindowedReader::new(input.clone(), window)),
                JsonProjection::from_roots(vec!["a".into()]).with_line(),
            );
            assert_eq!(scan.schema().names, ["a", LINE_COLUMN]);
            let batch = scan.next_batch().unwrap().unwrap();
            assert_eq!(batch.names, ["a", LINE_COLUMN]);
            assert_eq!(batch.len, expected.len());
            let lines: Vec<String> = (0..batch.len)
                .map(|row| match BatchToRowAdapter::extract_value(&batch.columns[1], row) {
                    Value::String(line) => line.to_string(),
                    other => panic!("line column holds {other:?}"),
                })
                .collect();
            assert_eq!(lines, expected, "window {window}");
            let values: Vec<Value> = (0..batch.len)
                .map(|row| BatchToRowAdapter::extract_value(&batch.columns[0], row))
                .collect();
            assert_eq!(values, [1, 2, 3, 4, 6, 7].map(Value::Int).to_vec(), "window {window}");
            assert!(scan.next_batch().unwrap().is_none());
        }

        // A failed line keeps nothing: the complete lines before it are a batch of their own.
        let input = b"{\"a\":1}\n{\"a\":2}\n{\"a\":\n{\"a\":4}\n".to_vec();
        for window in [3, 1 << 20] {
            let mut scan = JsonBatchScanOperator::new_projected(
                Box::new(WindowedReader::new(input.clone(), window)),
                JsonProjection::default().with_line(),
            );
            let batch = scan.next_batch().unwrap().unwrap();
            assert_eq!((batch.len, batch.columns.len()), (2, 1));
            assert_eq!(
                BatchToRowAdapter::extract_value(&batch.columns[0], 1),
                Value::String("{\"a\":2}\n".into())
            );
            assert!(scan.next_batch().is_err());
        }

        // Without `with_line` nothing changes.
        let mut scan = scanner(b"{\"a\":1}\n".to_vec(), &["a"]);
        assert_eq!(scan.next_batch().unwrap().unwrap().columns.len(), 1);
    }

    /// An I/O error surfaces as a scan error wherever it strikes: before any
    /// line, between lines, or in the middle of an unterminated line. The
    /// complete lines before it are returned first, as `read_line` yields them.
    #[test]
    fn framing_propagates_read_errors_mid_stream() {
        for (name, data, complete) in [
            ("fails immediately", &b""[..], 0),
            ("fails between lines", &b"{\"a\":1}\n{\"a\":2}\n"[..], 2),
            ("fails mid-line", &b"{\"a\":1}\n{\"a\":2"[..], 1),
        ] {
            let scan = JsonBatchScanOperator::new(
                Box::new(FailingReader {
                    data: data.to_vec(),
                    pos: 0,
                    window: 5,
                }),
                vec!["a".into()],
            );
            let outcome = collect_scan(scan, 1);
            assert!(outcome.is_err(), "{name}: the scan must fail");
            let rows = outcome.unwrap_err();
            assert_eq!(rows.len(), complete, "{name}: the complete rows come first");
            for (row, values) in rows.iter().enumerate() {
                assert_eq!(values[0], Value::Int(row as i64 + 1), "{name}");
            }
        }
    }

    mod framing_property {
        use super::*;
        use proptest::prelude::*;

        /// Pieces chosen to stress framing rather than JSON shape: newline
        /// placement, carriage returns, UTF-8 boundaries, invalid bytes, long
        /// runs, truncations and junk.
        fn piece() -> impl Strategy<Value = Vec<u8>> {
            prop_oneof![
                6 => Just(b"{\"a\":1}\n".to_vec()),
                4 => Just(b"{\"a\":1,\"s\":\"text\"}\n".to_vec()),
                2 => Just("{\"s\":\"héllo\",\"a\":2}\n".as_bytes().to_vec()),
                2 => Just(b"{\"ignored\":[1,{\"x\":null}],\"a\":9}\n".to_vec()),
                2 => Just(b"{\"a\":3.5}\r\n".to_vec()),
                1 => Just(b"{}\n".to_vec()),
                1 => Just(b"\n".to_vec()),
                1 => Just(b" \t\r\n".to_vec()),
                1 => Just(b"{\"a\":\n".to_vec()),
                1 => Just(b"{\"a\":1} junk\n".to_vec()),
                1 => Just(b"\xff\n".to_vec()),
                1 => Just(b"{\"s\":\"\xc3\"}\n".to_vec()),
                1 => Just("{\"s\":\"中文\"}\n".as_bytes().to_vec()),
                1 => Just(format!("{{\"s\":\"{}\"}}\n", "z".repeat(200)).into_bytes()),
                1 => Just(b"{\"a\":".to_vec()),
                1 => Just(b"  {\"a\":4}  \n".to_vec()),
            ]
        }

        proptest::proptest! {
            #![proptest_config(ProptestConfig {
                cases: 96,
                ..ProptestConfig::default()
            })]
            /// Concatenated framing pieces, scanned at every window shape,
            /// must match `read_line` framing row for row and bit for bit.
            #[test]
            fn random_streams_frame_like_read_line(
                pieces in proptest::collection::vec(piece(), 0..10),
                window in 1_usize..70,
                drop_last_byte in proptest::bool::weighted(0.3),
            ) {
                let mut input: Vec<u8> = pieces.concat();
                if drop_last_byte {
                    input.pop();
                }
                let expected = reference_scan(&input, &["a", "s"]);
                let scan = JsonBatchScanOperator::new(
                    Box::new(WindowedReader::new(input.clone(), window)),
                    vec!["a".into(), "s".into()],
                );
                let actual = collect_scan(scan, 2);
                assert_outcome_eq(&actual, &expected, &format!("window {window}"));
                let expected = reference_scan(&input, &[]);
                let scan = JsonBatchScanOperator::new(
                    Box::new(WindowedReader::new(input, window)),
                    Vec::new(),
                );
                let actual = collect_scan(scan, 0);
                assert_outcome_eq(&actual, &expected, &format!("zero columns, window {window}"));
            }
        }
    }

    #[test]
    fn test_json_batch_duplicate_scalar_types_and_presence_match_row_reader() {
        let rows = [
            r#"{"x":"old long string that must not survive","x":7}"#,
            r#"{"x":null,"x":true,"x":false}"#,
            r#"{"x":"long obsolete payload","x":"a"}"#,
            r#"{"x":1,"x":null}"#,
            "{}",
            r#"{"x":false,"x":1.5}"#,
            r#"{"x":{"a":[1,2]},"x":"last"}"#,
            r#"{"x":"obsolete","x":{"a":1,"a":2}}"#,
            r#"{"x":9223372036854775807}"#,
            r#"{"x":-9223372036854775808}"#,
        ];
        // Rotate the first retained type to cover every typed-to-Mixed upgrade.
        for start in 0..rows.len() {
            let input = (0..rows.len())
                .map(|offset| format!("{}\n", rows[(start + offset) % rows.len()]))
                .collect::<String>();
            let mut reader = ReaderBuilder::new("jsonl".into())
                .with_reader(input.as_bytes())
                .unwrap();
            let mut scan = scanner(input.as_bytes().to_vec(), &["x"]);
            let batch = scan.next_batch().unwrap().unwrap();
            for row in 0..rows.len() {
                let expected = reader
                    .read_record()
                    .unwrap()
                    .unwrap()
                    .into_variables()
                    .get("x")
                    .cloned()
                    .unwrap_or(Value::Missing);
                assert_eq!(
                    BatchToRowAdapter::extract_value(&batch.columns[0], row),
                    expected,
                    "start {start}, row {row}"
                );
            }
        }
    }
}
