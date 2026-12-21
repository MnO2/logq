//! Result output formatting: `OutputMode`, JSON/NDJSON serialization, CSV writing with dynamic
//! `--header` union support, and static plan column derivation.

use super::AppResult;
use super::batch_output;
use super::diagnostics::render_runtime_error;
use super::row_buffer::{Cells, RowBuffer};
use crate::common::{self, dedup_last_occurrence};
use crate::execution;
use crate::syntax;
use csv::Writer;
use std::io::Write;
use std::result;
use std::str::FromStr;

/// Format a `Float64` compactly for human-readable tables and RFC 4180 CSV:
/// normal magnitudes use plain decimal notation (preserving `-0`, `0`, `3.5`, `0.000036`),
/// while very large (`>= 1e16`) or very small (`< 1e-6`) finite magnitudes use shortest
/// scientific notation (`1e300`, `1e-300`) instead of hundreds of digits.
#[inline]
pub(crate) fn write_compact_float(value: f64, out: &mut String) {
    use std::fmt::Write as _;
    if !value.is_finite() || value == 0.0 {
        let _ = write!(out, "{value}");
        return;
    }
    let abs = value.abs();
    if (1e-6..1e16).contains(&abs) {
        let _ = write!(out, "{value}");
    } else {
        let _ = write!(out, "{value:e}");
    }
}

pub enum OutputMode {
    Table,
    Csv,
    Json,
    Ndjson,
}

impl FromStr for OutputMode {
    type Err = String;

    fn from_str(s: &str) -> result::Result<Self, Self::Err> {
        match s {
            "table" => Ok(OutputMode::Table),
            "csv" => Ok(OutputMode::Csv),
            "json" => Ok(OutputMode::Json),
            "ndjson" => Ok(OutputMode::Ndjson),
            _ => Err("unknown output mode".to_string()),
        }
    }
}

#[cfg(test)]
pub(crate) fn value_to_json(value: common::types::Value) -> serde_json::Value {
    use common::types::Value;
    match value {
        Value::Boolean(value) => value.into(),
        Value::DateTime(value) => value.to_string().into(),
        Value::Float(value) => serde_json::Number::from_f64(value.into_inner())
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        Value::Host(value) => value.to_string().into(),
        Value::HttpRequest(value) => value.to_string().into(),
        Value::Int(value) => value.into(),
        Value::Null | Value::Missing => serde_json::Value::Null,
        Value::String(value) => value.to_string().into(),
        Value::Object(value) => serde_json::Value::Object(
            value
                .into_iter()
                .map(|(key, value)| (key, value_to_json(value)))
                .collect(),
        ),
        Value::Array(value) => serde_json::Value::Array(value.into_iter().map(value_to_json).collect()),
    }
}

/// Serialize borrowed execution values without rebuilding a JSON object tree.
/// Float conversion deliberately retains the existing public decimal spelling.
pub(crate) struct JsonValue<'a>(pub(crate) &'a common::types::Value);

impl serde::Serialize for JsonValue<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use common::types::Value;
        use serde::ser::{SerializeMap, SerializeSeq};
        match self.0 {
            Value::Boolean(value) => serializer.serialize_bool(*value),
            Value::Int(value) => serializer.serialize_i64(*value),
            Value::Float(value) => {
                let f = value.into_inner();
                if f.is_finite() {
                    serializer.serialize_f64(f)
                } else {
                    serializer.serialize_none()
                }
            }
            Value::Null | Value::Missing => serializer.serialize_none(),
            Value::String(value) => serializer.serialize_str(value),
            Value::DateTime(value) => serializer.collect_str(value),
            Value::Host(value) => serializer.collect_str(value),
            Value::HttpRequest(value) => serializer.collect_str(value),
            Value::Object(values) => {
                let mut map = serializer.serialize_map(Some(values.len()))?;
                for (key, value) in values.iter() {
                    map.serialize_entry(key, &JsonValue(value))?;
                }
                map.end()
            }
            Value::Array(values) => {
                let mut sequence = serializer.serialize_seq(Some(values.len()))?;
                for value in values {
                    sequence.serialize_element(&JsonValue(value))?;
                }
                sequence.end()
            }
        }
    }
}

struct JsonRecord<'a>(&'a execution::stream::Record);

impl serde::Serialize for JsonRecord<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let values = self.0.to_variables();
        let mut map = serializer.serialize_map(Some(values.len()))?;
        for (key, value) in values {
            map.serialize_entry(key, &JsonValue(value))?;
        }
        map.end()
    }
}

pub(crate) fn write_json_record<W: Write>(writer: W, record: &execution::stream::Record) -> serde_json::Result<()> {
    serde_json::to_writer(writer, &JsonRecord(record))
}

struct JsonColumnValue<'a>(execution::batch::ColumnValueRef<'a>);

impl serde::Serialize for JsonColumnValue<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use execution::batch::ColumnValueRef;
        match &self.0 {
            ColumnValueRef::Owned(value) => JsonValue(value).serialize(serializer),
            ColumnValueRef::Borrowed(value) => JsonValue(value).serialize(serializer),
            ColumnValueRef::Utf8(value) => serializer.serialize_str(value),
        }
    }
}

/// LinkedHashMap insertion moves an overwritten alias to the end. Keep only
/// each name's last column, in last-occurrence order, once for the whole batch.
pub(super) fn json_output_columns(batch: &execution::batch::ColumnBatch) -> Vec<usize> {
    crate::common::last_occurrence_indices(&batch.names[..batch.columns.len()], String::as_str)
}

pub(super) struct JsonBatchRecord<'a> {
    pub(super) batch: &'a execution::batch::ColumnBatch,
    pub(super) row: usize,
    pub(super) columns: &'a [usize],
}

impl serde::Serialize for JsonBatchRecord<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let mut map = serializer.serialize_map(Some(self.columns.len()))?;
        for &index in self.columns {
            let value = JsonColumnValue(self.batch.columns[index].value_ref(self.row));
            map.serialize_entry(&self.batch.names[index], &value)?;
        }
        map.end()
    }
}

#[cfg(test)]
pub(super) fn write_json_batch_record<W: Write>(
    writer: W,
    batch: &execution::batch::ColumnBatch,
    row: usize,
    columns: &[usize],
) -> serde_json::Result<()> {
    serde_json::to_writer(writer, &JsonBatchRecord { batch, row, columns })
}

#[cfg(test)]
pub(super) fn write_json_stream<W: Write>(
    writer: W,
    stream: execution::types::ExecutionStream,
    array: bool,
    query: &str,
) -> AppResult<()> {
    write_json_stream_threaded(writer, stream, array, query, 1)
}

/// Writes the result as NDJSON or as one JSON array. Batches are formatted natively, on up to
/// `threads` threads once the result is large (`batch_output`).
pub(super) fn write_json_stream_threaded<W: Write>(
    mut writer: W,
    stream: execution::types::ExecutionStream,
    array: bool,
    query: &str,
    threads: usize,
) -> AppResult<()> {
    match stream {
        execution::types::ExecutionStream::Rows(mut rows) => {
            let mut first = true;
            while let Some(record) = rows.next().map_err(|error| render_runtime_error(query, error))? {
                if array {
                    writer.write_all(if first { b"[" } else { b"," })?;
                }
                write_json_record(&mut writer, &record)?;
                if !array {
                    writer.write_all(b"\n")?;
                }
                first = false;
            }
            if array {
                writer.write_all(if first { b"[]\n" } else { b"]\n" })?;
            }
        }
        execution::types::ExecutionStream::Batches(batches) => {
            let format = if array {
                batch_output::BatchFormat::JsonArray
            } else {
                batch_output::BatchFormat::Ndjson
            };
            batch_output::write_batches(&mut writer, batches, format, threads, query)?;
        }
        execution::types::ExecutionStream::StarLines(batches) => {
            let format = if array {
                batch_output::BatchFormat::StarJsonArray
            } else {
                batch_output::BatchFormat::StarNdjson
            };
            batch_output::write_batches(&mut writer, batches, format, threads, query)?;
        }
    }
    writer.flush()?;
    Ok(())
}

/// Statically known output column names of a physical plan node, when independent of row
/// contents (e.g. explicit `Map`/`GroupBy` projections or `SELECT *` over a fixed schema).
pub(super) fn static_plan_columns(node: &execution::types::Node) -> Option<Vec<String>> {
    use execution::types::{Named, Node};
    match node {
        Node::DataSource(ds, bindings) => {
            // Non-preserving bindings (UNNEST) or `AT idx` alter the emitted column set.
            if bindings.iter().any(|b| !b.preserve_source || b.idx_name.is_some()) {
                return None;
            }
            let format = match ds {
                common::types::DataSource::File(_, format, _)
                | common::types::DataSource::Stdin(format, _)
                | common::types::DataSource::SpooledStdin(_, format, _) => format.as_str(),
                common::types::DataSource::Files(paths, format, _) if !paths.is_empty() => format.as_str(),
                _ => return None,
            };
            if execution::datasource::is_dynamic_format(format) {
                return None;
            }
            let schema = execution::log_schema::LogSchema::from_format(format);
            Some(
                (0..schema.field_count())
                    .map(|idx| schema.field_name(idx).to_string())
                    .collect(),
            )
        }
        Node::Map(named_list, source) => {
            if named_list.iter().any(|n| {
                matches!(
                    n,
                    Named::QualifiedStar(_) | Named::TagSlotGroup(_) | Named::CollapseSlots(_)
                )
            }) {
                return None;
            }
            let has_star = named_list
                .iter()
                .any(|n| matches!(n, Named::Star | Named::DropHidden(_)));
            if has_star {
                let source_cols = static_plan_columns(source)?;
                let mut cols = Vec::new();
                for (i, n) in named_list.iter().enumerate() {
                    match n {
                        Named::Star | Named::DropHidden(_) => cols.extend(source_cols.iter().cloned()),
                        Named::Hidden(_, _) => {}
                        Named::QualifiedStar(_) | Named::TagSlotGroup(_) | Named::CollapseSlots(_) => unreachable!(),
                        Named::Expression(_, Some(name)) => cols.push(name.clone()),
                        Named::Expression(_, None) => cols.push(common::unnamed_column(i)),
                    }
                }
                return Some(dedup_last_occurrence(cols));
            }
            Some(dedup_last_occurrence(
                named_list
                    .iter()
                    .enumerate()
                    .filter_map(|(i, n)| match n {
                        Named::Expression(_, Some(name)) => Some(name.clone()),
                        Named::Expression(_, None) => Some(common::unnamed_column(i)),
                        Named::Hidden(_, _) => None,
                        Named::Star
                        | Named::DropHidden(_)
                        | Named::QualifiedStar(_)
                        | Named::TagSlotGroup(_)
                        | Named::CollapseSlots(_) => {
                            unreachable!()
                        }
                    })
                    .collect(),
            ))
        }
        Node::GroupBy(fields, aggs, _) => {
            let mut cols: Vec<String> = fields
                .iter()
                .enumerate()
                .map(|(pos, p)| match p.path_segments.last() {
                    Some(syntax::ast::PathSegment::AttrName(name)) => name.clone(),
                    _ => common::unnamed_column(pos),
                })
                .collect();
            for (i, agg) in aggs.iter().enumerate() {
                cols.push(
                    agg.name_opt
                        .clone()
                        .unwrap_or_else(|| common::unnamed_column(fields.len() + i)),
                );
            }
            Some(dedup_last_occurrence(cols))
        }
        Node::Filter(child, _)
        | Node::Limit(_, child)
        | Node::Offset(_, child)
        | Node::OrderBy(_, _, child)
        | Node::Distinct(child)
        | Node::Alias(_, true, _, child)
        | Node::Intersect(child, _, _, _)
        | Node::Except(child, _, _, _) => static_plan_columns(child),
        Node::Union(left, right, alignment) => match alignment {
            common::types::SetOpAlignment::ExactNames => {
                let l = static_plan_columns(left)?;
                let r = static_plan_columns(right)?;
                (l == r).then_some(l)
            }
            common::types::SetOpAlignment::DynamicPositional {
                static_left_targets, ..
            } => {
                let l = static_plan_columns(left)?;
                let r = static_plan_columns(right)?;
                (l == r && static_left_targets.as_ref().is_none_or(|t| t == &l)).then_some(l)
            }
        },
        _ => None,
    }
}

/// The columns of a result whose records bring their own fields: every name, in the order the
/// names first appear.
#[derive(Default)]
struct RecordColumns {
    names: Vec<String>,
    index: hashbrown::HashMap<String, usize>,
}

impl RecordColumns {
    /// The CSV fields of `record`, each at the place of its column, up to its last one: a
    /// column that the record lacks before that is an empty field. A name that no record had
    /// yet becomes the next column.
    fn csv_cells(&mut self, record: &execution::stream::Record) -> Cells {
        let fields = record.to_variables();
        let mut cells = Cells::with_capacity(fields.len());
        for (position, (name, value)) in fields.iter().enumerate() {
            // Most records have the fields of the one before them, in the same order.
            let column = if self.names.get(position) == Some(name) {
                position
            } else if let Some(&column) = self.index.get(name) {
                column
            } else {
                self.names.push(name.clone());
                self.index.insert(name.clone(), self.names.len() - 1);
                self.names.len() - 1
            };
            if cells.len() <= column {
                cells.resize(column + 1, String::new());
            }
            cells[column] = execution::stream::Record::value_to_csv_field(value);
        }
        cells
    }
}

pub(super) fn write_csv_stream<W: Write>(
    writer: W,
    stream: execution::types::ExecutionStream,
    query: &str,
    threads: usize,
    include_header: bool,
    static_columns: Option<&[String]>,
    max_memory: Option<usize>,
) -> AppResult<()> {
    match stream {
        execution::types::ExecutionStream::Batches(batches) if static_columns.is_some() => {
            let mut writer = std::io::BufWriter::new(writer);
            let format = if include_header {
                batch_output::BatchFormat::CsvWithHeader
            } else {
                batch_output::BatchFormat::Csv
            };
            batch_output::write_batches(&mut writer, batches, format, threads, query)?;
            writer.flush()?;
        }
        // Records, also those of a `SELECT *`. When the plan does not name the columns
        // (`static_columns` is `None`) every record brings its own fields, in its own order: the
        // columns are the names of all of them, in the order they first appear, and each row has
        // one field per column. So the rows are kept until the last one is read (in a temporary
        // file once they are large), with `--header` and without it: the header is one more line
        // and changes nothing else.
        rows => {
            let mut rows = rows.into_rows();
            let mut writer = Writer::from_writer(writer);
            if static_columns.is_none() {
                let render = |error| render_runtime_error(query, error);
                let mut columns = RecordColumns::default();
                let mut kept: RowBuffer<Cells> = RowBuffer::new(max_memory);
                while let Some(record) = rows.next().map_err(render)? {
                    let cells = columns.csv_cells(&record);
                    kept.push(cells).map_err(render)?;
                }
                if include_header && !columns.names.is_empty() {
                    writer.write_record(&columns.names)?;
                }
                for cells in kept.into_rows().map_err(render)? {
                    let cells = cells.map_err(render)?;
                    // The columns that were named after this row was read are empty in it. A row
                    // without columns is one empty field, as in `batch_output`.
                    let unnamed = columns.names.len().saturating_sub(cells.len());
                    writer.write_record(cells.iter().map(String::as_str).chain(std::iter::repeat_n("", unnamed)))?;
                }
                writer.flush()?;
                return Ok(());
            }

            // The plan names the columns, and its records have them all, in that order.
            let header = static_columns.filter(|columns| include_header && !columns.is_empty());
            let mut wrote_header = false;
            while let Some(record) = rows.next().map_err(|error| render_runtime_error(query, error))? {
                match header {
                    Some(columns) => {
                        if !wrote_header {
                            writer.write_record(columns)?;
                            wrote_header = true;
                        }
                        writer.write_record(record.to_csv_record_for_columns(columns))?;
                    }
                    None => writer.write_record(record.to_csv_record())?,
                }
            }
            if let (Some(columns), false) = (header, wrote_header) {
                writer.write_record(columns)?;
            }
            writer.flush()?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::types::Value;
    use crate::execution::stream::Record;

    #[test]
    fn sparse_csv_cells_allocate_for_record_width_not_full_schema() {
        let mut columns = RecordColumns::default();
        let wide_names: Vec<String> = (0..1024).map(|i| format!("c{i}")).collect();
        let wide_vals: Vec<Value> = (0..1024).map(|i| Value::Int(i as i64)).collect();
        let wide = Record::new(&wide_names, wide_vals);
        let wide_cells = columns.csv_cells(&wide);
        assert_eq!(wide_cells.len(), 1024);

        // Subsequent 1-field records at column 0 must not over-allocate to 1,024 slots.
        let narrow = Record::new(&["c0".to_string()], vec![Value::Int(42)]);
        let narrow_cells = columns.csv_cells(&narrow);
        assert_eq!(narrow_cells, vec!["42"]);
        assert!(
            narrow_cells.capacity() <= 8,
            "narrow sparse CSV row over-allocated capacity={}",
            narrow_cells.capacity()
        );

        // A sparse record touching the last column grows on demand and still triggers spill under a tight budget.
        let mut kept: RowBuffer<Cells> = RowBuffer::new(Some(128 * 1024));
        kept.push(wide_cells).unwrap();
        for i in 0..32 {
            let tail = Record::new(&["c1023".to_string()], vec![Value::Int(i)]);
            kept.push(columns.csv_cells(&tail)).unwrap();
        }
        assert!(
            kept.has_spilled(),
            "sparse rows resized to wide column index must spill under max_memory"
        );
        let decoded: Vec<Cells> = kept
            .into_rows()
            .unwrap()
            .collect::<execution::types::StreamResult<_>>()
            .unwrap();
        assert_eq!(decoded.len(), 33);
        assert_eq!(decoded[0].len(), 1024);
        assert_eq!(decoded[32].len(), 1024);
        assert_eq!(decoded[32][1023], "31");
        assert!(decoded[32][..1023].iter().all(String::is_empty));
    }
}
