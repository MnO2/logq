//! Dependency-free ASCII table renderer for `--output table` and `logq schema`.
//!
//! Aligns every row to the full column union (fixing column shifting on heterogeneous JSONL),
//! renders a header row, runs natively over `ExecutionStream::Batches` / `StarLines` / `Rows`,
//! and spills buffered formatted rows to LZ4-compressed temporary storage when results exceed
//! the memory cap so `--max-memory` stays bounded.

use super::diagnostics::render_runtime_error;
use super::output::{JsonValue, dedup_last_occurrence, json_output_columns, write_compact_float};
use super::{AppError, AppResult};
use crate::common::types::Value;
use crate::execution::batch::{ColumnBatch, ColumnValueRef, TypedColumn};
use crate::execution::spill::{SpillBlockReader, SpillBlockWriter, put_bytes, put_len, spill_io_error};
use crate::execution::star_scan;
use crate::execution::stream::Record;
use crate::execution::types::ExecutionStream;
use crate::simd::selection::SelectionVector;
use hashbrown::HashMap;
use std::io::{self, BufWriter, Write};

const NULL_CELL: &str = "<null>";

/// Visual width of a single cell string (maximum character count across its lines).
#[inline]
fn cell_visual_width(s: &str) -> usize {
    if !s.contains('\n') {
        return s.strip_suffix('\r').unwrap_or(s).chars().count();
    }
    s.split('\n')
        .map(|line| line.strip_suffix('\r').unwrap_or(line).chars().count())
        .max()
        .unwrap_or(0)
}

fn write_border<W: Write>(writer: &mut W, widths: &[usize]) -> io::Result<()> {
    writer.write_all(b"+")?;
    for &w in widths {
        for _ in 0..(w + 2) {
            writer.write_all(b"-")?;
        }
        writer.write_all(b"+")?;
    }
    writer.write_all(b"\n")
}

fn write_visual_row<W: Write, S: AsRef<str>>(writer: &mut W, cells: &[S], widths: &[usize]) -> io::Result<()> {
    let multiline = cells.iter().any(|c| c.as_ref().contains('\n'));
    if !multiline {
        writer.write_all(b"|")?;
        for (idx, &w) in widths.iter().enumerate() {
            let text = cells.get(idx).map(AsRef::as_ref).unwrap_or(NULL_CELL);
            let text = text.strip_suffix('\r').unwrap_or(text);
            let char_len = text.chars().count();
            writer.write_all(b" ")?;
            writer.write_all(text.as_bytes())?;
            for _ in 0..w.saturating_sub(char_len) {
                writer.write_all(b" ")?;
            }
            writer.write_all(b" |")?;
        }
        return writer.write_all(b"\n");
    }

    let split: Vec<Vec<&str>> = (0..widths.len())
        .map(|idx| {
            let text = cells.get(idx).map(AsRef::as_ref).unwrap_or(NULL_CELL);
            text.split('\n').map(|l| l.strip_suffix('\r').unwrap_or(l)).collect()
        })
        .collect();
    let max_lines = split.iter().map(Vec::len).max().unwrap_or(1);
    for line_idx in 0..max_lines {
        writer.write_all(b"|")?;
        for (col_idx, &w) in widths.iter().enumerate() {
            let text = split[col_idx].get(line_idx).copied().unwrap_or("");
            let char_len = text.chars().count();
            writer.write_all(b" ")?;
            writer.write_all(text.as_bytes())?;
            for _ in 0..w.saturating_sub(char_len) {
                writer.write_all(b" ")?;
            }
            writer.write_all(b" |")?;
        }
        writer.write_all(b"\n")?;
    }
    Ok(())
}

/// Write a pre-materialized ASCII table (used by `logq schema` and small static tables).
pub fn write_ascii_table<W: Write>(writer: &mut W, headers: &[&str], rows: &[Vec<String>]) -> io::Result<()> {
    if headers.is_empty() {
        return Ok(());
    }
    let mut widths: Vec<usize> = headers.iter().map(|h| cell_visual_width(h)).collect();
    for row in rows {
        for (idx, cell) in row.iter().enumerate() {
            if let Some(w) = widths.get_mut(idx) {
                *w = (*w).max(cell_visual_width(cell));
            }
        }
    }
    let mut buffered = BufWriter::new(writer);
    write_border(&mut buffered, &widths)?;
    write_visual_row(&mut buffered, headers, &widths)?;
    write_border(&mut buffered, &widths)?;
    if !rows.is_empty() {
        for row in rows {
            write_visual_row(&mut buffered, row, &widths)?;
        }
        write_border(&mut buffered, &widths)?;
    }
    buffered.flush()
}

fn format_value_cell(val: &Value) -> String {
    match val {
        Value::String(s) => s.to_string(),
        Value::Int(i) => i.to_string(),
        Value::Float(f) => {
            let mut out = String::new();
            write_compact_float(f.0, &mut out);
            out
        }
        Value::Boolean(b) => {
            if *b {
                "true".to_string()
            } else {
                "false".to_string()
            }
        }
        Value::Null | Value::Missing => NULL_CELL.to_string(),
        Value::DateTime(dt) => dt.to_string(),
        Value::HttpRequest(req) => req.to_string(),
        Value::Host(host) => host.to_string(),
        Value::Object(_) | Value::Array(_) => {
            serde_json::to_string(&JsonValue(val)).unwrap_or_else(|_| NULL_CELL.to_string())
        }
    }
}

fn format_column_cell(col: &TypedColumn, row: usize) -> String {
    match col {
        TypedColumn::Int64 { data, null, missing } => {
            if !missing.is_set(row) || !null.is_set(row) {
                NULL_CELL.to_string()
            } else {
                data[row].to_string()
            }
        }
        TypedColumn::Float64 { data, null, missing } => {
            if !missing.is_set(row) || !null.is_set(row) {
                NULL_CELL.to_string()
            } else {
                let mut out = String::new();
                write_compact_float(data[row], &mut out);
                out
            }
        }
        TypedColumn::Boolean { data, null, missing } => {
            if !missing.is_set(row) || !null.is_set(row) {
                NULL_CELL.to_string()
            } else if data.is_set(row) {
                "true".to_string()
            } else {
                "false".to_string()
            }
        }
        TypedColumn::Utf8 {
            data,
            offsets,
            null,
            missing,
        } => {
            if !missing.is_set(row) || !null.is_set(row) {
                NULL_CELL.to_string()
            } else {
                let raw = &data[offsets[row] as usize..offsets[row + 1] as usize];
                String::from_utf8_lossy(raw).into_owned()
            }
        }
        TypedColumn::DictUtf8 {
            dict_data,
            dict_offsets,
            codes,
            null,
            missing,
        } => {
            if !missing.is_set(row) || !null.is_set(row) {
                NULL_CELL.to_string()
            } else {
                let code = codes[row] as usize;
                let raw = &dict_data[dict_offsets[code] as usize..dict_offsets[code + 1] as usize];
                String::from_utf8_lossy(raw).into_owned()
            }
        }
        TypedColumn::DateTime { .. } | TypedColumn::Mixed { .. } => match col.value_ref(row) {
            ColumnValueRef::Utf8(s) => s.into_owned(),
            ColumnValueRef::Borrowed(val) => format_value_cell(val),
            ColumnValueRef::Owned(val) => format_value_cell(&val),
        },
    }
}

fn encode_table_row(row: &[String], out: &mut Vec<u8>) {
    put_len(out, row.len());
    for cell in row {
        put_bytes(out, cell.as_bytes());
    }
}

fn decode_table_row(reader: &mut SpillBlockReader) -> io::Result<Vec<String>> {
    let count = reader.len()?;
    let mut row = Vec::with_capacity(count);
    for _ in 0..count {
        row.push(reader.string()?);
    }
    Ok(row)
}

struct TableCollector {
    columns: Vec<String>,
    col_index: HashMap<String, usize>,
    widths: Vec<usize>,
    buffered: Vec<Vec<String>>,
    buffered_bytes: usize,
    mem_cap: usize,
    spilled: Option<SpillBlockWriter>,
    row_count: usize,
}

impl TableCollector {
    fn new(static_columns: Option<&[String]>, max_memory: Option<usize>) -> Self {
        let mem_cap = max_memory.map(|b| (b / 2).max(64 * 1024)).unwrap_or(16 * 1024 * 1024);
        let mut collector = Self {
            columns: Vec::new(),
            col_index: HashMap::new(),
            widths: Vec::new(),
            buffered: Vec::new(),
            buffered_bytes: 0,
            mem_cap,
            spilled: None,
            row_count: 0,
        };
        if let Some(cols) = static_columns {
            for col in cols {
                collector.ensure_column(col);
            }
        }
        collector
    }

    fn ensure_column(&mut self, name: &str) -> usize {
        if let Some(&idx) = self.col_index.get(name) {
            return idx;
        }
        let idx = self.columns.len();
        let mut width = cell_visual_width(name);
        // Any previously recorded rows lacked this newly discovered column and will display `<null>`.
        if self.row_count > 0 {
            width = width.max(NULL_CELL.len());
        }
        self.columns.push(name.to_string());
        self.col_index.insert(name.to_string(), idx);
        self.widths.push(width);
        idx
    }

    fn push_cells(&mut self, row: Vec<String>, query: &str) -> AppResult<()> {
        debug_assert_eq!(row.len(), self.columns.len());
        let mut row_bytes = std::mem::size_of::<Vec<String>>() + row.len() * std::mem::size_of::<String>();
        for (idx, cell) in row.iter().enumerate() {
            self.widths[idx] = self.widths[idx].max(cell_visual_width(cell));
            row_bytes = row_bytes.saturating_add(cell.len());
        }
        self.row_count += 1;
        if let Some(sp) = self.spilled.as_mut() {
            encode_table_row(&row, sp.buf());
            sp.maybe_flush().map_err(|e| render_runtime_error(query, e))?;
        } else if self.buffered_bytes.saturating_add(row_bytes) > self.mem_cap && !self.buffered.is_empty() {
            let mut sp = SpillBlockWriter::create(64 * 1024).map_err(|e| render_runtime_error(query, e))?;
            for prev in self.buffered.drain(..) {
                encode_table_row(&prev, sp.buf());
                sp.maybe_flush().map_err(|e| render_runtime_error(query, e))?;
            }
            self.buffered_bytes = 0;
            encode_table_row(&row, sp.buf());
            sp.maybe_flush().map_err(|e| render_runtime_error(query, e))?;
            self.spilled = Some(sp);
        } else {
            self.buffered_bytes = self.buffered_bytes.saturating_add(row_bytes);
            self.buffered.push(row);
        }
        Ok(())
    }

    fn push_record(&mut self, record: &Record, query: &str) -> AppResult<()> {
        let vars = record.to_variables();
        for key in vars.keys() {
            self.ensure_column(key);
        }
        let mut row = Vec::with_capacity(self.columns.len());
        for col_name in &self.columns {
            match vars.get(col_name) {
                Some(val) => row.push(format_value_cell(val)),
                None => row.push(NULL_CELL.to_string()),
            }
        }
        self.push_cells(row, query)
    }

    fn push_batch(&mut self, batch: &ColumnBatch, query: &str) -> AppResult<()> {
        if batch.len == 0 || !batch.selection.any_active(batch.len) {
            return Ok(());
        }
        let visible = json_output_columns(batch);
        let fast_aligned = visible.len() == self.columns.len()
            && visible
                .iter()
                .enumerate()
                .all(|(pos, &col_idx)| batch.names[col_idx] == self.columns[pos]);
        let dense = matches!(batch.selection, SelectionVector::All);

        if fast_aligned {
            for row_idx in 0..batch.len {
                if !dense && !batch.selection.is_active(row_idx, batch.len) {
                    continue;
                }
                let mut cells = Vec::with_capacity(visible.len());
                for &col_idx in &visible {
                    cells.push(format_column_cell(&batch.columns[col_idx], row_idx));
                }
                self.push_cells(cells, query)?;
            }
            return Ok(());
        }

        // Dynamic / heterogeneous column layout: register columns and map each batch column.
        let mut col_map: Vec<(usize, usize)> = Vec::with_capacity(visible.len());
        for &col_idx in &visible {
            let dest = self.ensure_column(&batch.names[col_idx]);
            col_map.push((col_idx, dest));
        }
        let total_cols = self.columns.len();
        for row_idx in 0..batch.len {
            if !dense && !batch.selection.is_active(row_idx, batch.len) {
                continue;
            }
            let mut cells = vec![NULL_CELL.to_string(); total_cols];
            for &(src_col, dest_col) in &col_map {
                cells[dest_col] = format_column_cell(&batch.columns[src_col], row_idx);
            }
            self.push_cells(cells, query)?;
        }
        Ok(())
    }

    fn render<W: Write>(self, writer: W, query: &str) -> AppResult<()> {
        if self.columns.is_empty() {
            return Ok(());
        }
        let mut out = BufWriter::new(writer);
        write_border(&mut out, &self.widths)?;
        write_visual_row(&mut out, &self.columns, &self.widths)?;
        write_border(&mut out, &self.widths)?;

        if self.row_count > 0 {
            if let Some(sp) = self.spilled {
                if let Some(seg) = sp.finish().map_err(|e| render_runtime_error(query, e))? {
                    let mut reader = SpillBlockReader::open(seg);
                    while !reader.is_exhausted() {
                        let row = decode_table_row(&mut reader)
                            .map_err(spill_io_error)
                            .map_err(|e| render_runtime_error(query, e))?;
                        write_visual_row(&mut out, &row, &self.widths)?;
                    }
                }
            } else {
                for row in &self.buffered {
                    write_visual_row(&mut out, row, &self.widths)?;
                }
            }
            write_border(&mut out, &self.widths)?;
        }

        out.flush().map_err(AppError::WriteIo)?;
        Ok(())
    }
}

/// Format an [`ExecutionStream`] as a headered, column-aligned ASCII table.
pub(super) fn write_table_stream<W: Write>(
    writer: W,
    stream: ExecutionStream,
    query: &str,
    static_columns: Option<&[String]>,
    max_memory: Option<usize>,
) -> AppResult<()> {
    let mut collector = TableCollector::new(static_columns, max_memory);

    match stream {
        ExecutionStream::Batches(mut batches) => {
            if collector.columns.is_empty() {
                let schema_names = dedup_last_occurrence(batches.schema().names.clone());
                for name in schema_names {
                    collector.ensure_column(&name);
                }
            }
            while let Some(batch) = batches.next_batch().map_err(|e| render_runtime_error(query, e))? {
                collector.push_batch(&batch, query)?;
            }
        }
        ExecutionStream::StarLines(mut batches) => {
            let mut decoder = star_scan::record_decoder();
            while let Some(batch) = batches.next_batch().map_err(|e| render_runtime_error(query, e))? {
                let dense = matches!(batch.selection, SelectionVector::All);
                for row_idx in 0..batch.len {
                    if !dense && !batch.selection.is_active(row_idx, batch.len) {
                        continue;
                    }
                    let record = star_scan::decode_row(&mut decoder, &batch, row_idx)
                        .map_err(|e| render_runtime_error(query, e))?;
                    collector.push_record(&record, query)?;
                }
            }
        }
        ExecutionStream::Rows(mut rows) => {
            while let Some(record) = rows.next().map_err(|e| render_runtime_error(query, e))? {
                collector.push_record(&record, query)?;
            }
        }
    }

    collector.render(writer, query)
}
