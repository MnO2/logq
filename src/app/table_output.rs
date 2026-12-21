//! ASCII table renderer for `--output table` and `logq schema`.
//!
//! Aligns every row to the full column union (fixing column shifting on heterogeneous JSONL),
//! pads cells by the terminal columns their text takes (two for a CJK character or an emoji),
//! shows control characters as their escapes (`display_text`),
//! renders a header row, runs natively over `ExecutionStream::Batches` / `StarLines` / `Rows`,
//! and keeps the formatted rows in a [`RowBuffer`], which moves them to LZ4-compressed
//! temporary storage when results exceed the memory cap so `--max-memory` stays bounded.

use super::diagnostics::render_runtime_error;
use super::output::{JsonValue, json_output_columns, write_compact_float};
use super::row_buffer::{Cells, RowBuffer};
use super::{AppError, AppResult};
use crate::common::types::Value;
use crate::execution::batch::{ColumnBatch, ColumnValueRef, TypedColumn};
use crate::execution::star_scan;
use crate::execution::stream::Record;
use crate::execution::types::ExecutionStream;
use crate::simd::selection::SelectionVector;
use hashbrown::HashMap;
use std::borrow::Cow;
use std::fmt::Write as _;
use std::io::{self, BufWriter, Write};
use unicode_width::UnicodeWidthStr;

const NULL_CELL: &str = "<null>";

/// The text of a cell as the table shows it, which is the text that is measured and the text
/// that is written.
///
/// A terminal acts on a control character instead of showing it: a tab jumps to a column that
/// depends on where the cell starts, a carriage return goes back to the start of the line, an
/// escape sequence recolours or moves what follows. So each one is written as JSON writes it
/// inside a string (`\t`, `\r`, `\u001b`), which is also how it looks inside an object or an
/// array of another cell. A line feed stays, as the end of a line of the cell, and takes the
/// carriage return before it along; so does the end of the cell.
fn display_text(cell: &str) -> Cow<'_, str> {
    // `0xc2` starts U+0080 to U+009F, the control characters that are not ASCII.
    let may_have_control = |byte: u8| (byte < 0x20 && byte != b'\n') || byte == 0x7f || byte == 0xc2;
    if !cell.bytes().any(may_have_control) || !cell.chars().any(|c| c.is_control() && c != '\n') {
        return Cow::Borrowed(cell);
    }
    let mut shown = String::with_capacity(cell.len() + 8);
    let mut chars = cell.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\n' => shown.push('\n'),
            '\r' if matches!(chars.peek(), None | Some('\n')) => {}
            '\r' => shown.push_str("\\r"),
            '\t' => shown.push_str("\\t"),
            '\u{8}' => shown.push_str("\\b"),
            '\u{c}' => shown.push_str("\\f"),
            c if c.is_control() => {
                // Writing to a String cannot fail.
                let _ = write!(shown, "\\u{:04x}", u32::from(c));
            }
            c => shown.push(c),
        }
    }
    Cow::Owned(shown)
}

/// The lines of a cell's [`display_text`].
fn cell_lines(cell: &str) -> impl Iterator<Item = &str> {
    cell.split('\n')
}

/// How many terminal columns a line of text takes.
#[inline]
fn line_width(line: &str) -> usize {
    if line.is_ascii() {
        line.len()
    } else {
        UnicodeWidthStr::width(line)
    }
}

/// The width of a cell: that of its widest line.
#[inline]
fn cell_visual_width(cell: &str) -> usize {
    cell_lines(cell).map(line_width).max().unwrap_or(0)
}

/// Write one line of a cell, padded to the column's width.
fn write_padded<W: Write>(writer: &mut W, line: &str, width: usize) -> io::Result<()> {
    writer.write_all(b" ")?;
    writer.write_all(line.as_bytes())?;
    for _ in line_width(line)..width {
        writer.write_all(b" ")?;
    }
    writer.write_all(b" |")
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
        for (idx, &width) in widths.iter().enumerate() {
            write_padded(writer, cells.get(idx).map(AsRef::as_ref).unwrap_or(NULL_CELL), width)?;
        }
        return writer.write_all(b"\n");
    }

    let split: Vec<Vec<&str>> = (0..widths.len())
        .map(|idx| cell_lines(cells.get(idx).map(AsRef::as_ref).unwrap_or(NULL_CELL)).collect())
        .collect();
    let max_lines = split.iter().map(Vec::len).max().unwrap_or(1);
    for line_idx in 0..max_lines {
        writer.write_all(b"|")?;
        for (col_idx, &width) in widths.iter().enumerate() {
            write_padded(writer, split[col_idx].get(line_idx).copied().unwrap_or(""), width)?;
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
    let headers: Vec<Cow<'_, str>> = headers.iter().map(|header| display_text(header)).collect();
    let rows: Vec<Vec<Cow<'_, str>>> = rows
        .iter()
        .map(|row| row.iter().map(|cell| display_text(cell)).collect())
        .collect();
    let mut widths: Vec<usize> = headers.iter().map(|h| cell_visual_width(h)).collect();
    for row in &rows {
        for (idx, cell) in row.iter().enumerate() {
            if let Some(w) = widths.get_mut(idx) {
                *w = (*w).max(cell_visual_width(cell));
            }
        }
    }
    let mut buffered = BufWriter::new(writer);
    write_border(&mut buffered, &widths)?;
    write_visual_row(&mut buffered, &headers, &widths)?;
    write_border(&mut buffered, &widths)?;
    if !rows.is_empty() {
        for row in &rows {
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

struct TableCollector {
    columns: Vec<String>,
    col_index: HashMap<String, usize>,
    widths: Vec<usize>,
    /// The rows, each as the [`display_text`] of its cells.
    rows: RowBuffer<Cells>,
}

impl TableCollector {
    fn new(static_columns: Option<&[String]>, max_memory: Option<usize>) -> Self {
        let mut collector = Self {
            columns: Vec::new(),
            col_index: HashMap::new(),
            widths: Vec::new(),
            rows: RowBuffer::new(max_memory),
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
        let mut width = cell_visual_width(&display_text(name));
        // Any previously recorded rows lacked this newly discovered column and will display `<null>`.
        if !self.rows.is_empty() {
            width = width.max(NULL_CELL.len());
        }
        self.columns.push(name.to_string());
        self.col_index.insert(name.to_string(), idx);
        self.widths.push(width);
        idx
    }

    /// Keeps a row of cells, each as its [`display_text`].
    fn push_cells(&mut self, mut row: Vec<String>, query: &str) -> AppResult<()> {
        debug_assert_eq!(row.len(), self.columns.len());
        for (idx, cell) in row.iter_mut().enumerate() {
            if let Cow::Owned(shown) = display_text(cell) {
                *cell = shown;
            }
            self.widths[idx] = self.widths[idx].max(cell_visual_width(cell));
        }
        self.rows.push(row).map_err(|e| render_runtime_error(query, e))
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
            if self.rows.is_empty() {
                return Ok(());
            }
            let mut out = BufWriter::new(writer);
            let widths = [7usize];
            let header = [Cow::Borrowed("(empty)")];
            let cell = [Cow::Borrowed("{}")];
            write_border(&mut out, &widths)?;
            write_visual_row(&mut out, &header, &widths)?;
            write_border(&mut out, &widths)?;
            for row in self.rows.into_rows().map_err(|e| render_runtime_error(query, e))? {
                let _ = row.map_err(|e| render_runtime_error(query, e))?;
                write_visual_row(&mut out, &cell, &widths)?;
            }
            write_border(&mut out, &widths)?;
            out.flush().map_err(AppError::WriteIo)?;
            return Ok(());
        }
        let mut out = BufWriter::new(writer);
        let headers: Vec<Cow<'_, str>> = self.columns.iter().map(|name| display_text(name)).collect();
        write_border(&mut out, &self.widths)?;
        write_visual_row(&mut out, &headers, &self.widths)?;
        write_border(&mut out, &self.widths)?;

        if !self.rows.is_empty() {
            for row in self.rows.into_rows().map_err(|e| render_runtime_error(query, e))? {
                let row = row.map_err(|e| render_runtime_error(query, e))?;
                write_visual_row(&mut out, &row, &self.widths)?;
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

#[cfg(test)]
mod tests {
    use super::*;

    fn table(headers: &[&str], rows: &[&[&str]]) -> String {
        let rows: Vec<Vec<String>> = rows
            .iter()
            .map(|row| row.iter().map(|cell| cell.to_string()).collect())
            .collect();
        let mut out = Vec::new();
        write_ascii_table(&mut out, headers, &rows).unwrap();
        String::from_utf8(out).unwrap()
    }

    /// A terminal gives a CJK character or an emoji two columns and a combining mark none, so
    /// padding by the number of characters pushes the borders out of line.
    #[test]
    fn cells_are_padded_by_the_columns_they_take_on_screen() {
        assert_eq!(
            table(
                &["名稱", "n"],
                &[
                    &["中文字", "1"],
                    &["日本語テキスト", "22"],
                    &["한국어", "3"],
                    &["ｆｕｌｌ", "4"],
                    &["🦀 crab", "5"],
                    &["e\u{301}te\u{301}", "6"],
                    &["plain", "7"],
                ],
            ),
            "\
+----------------+----+
| 名稱           | n  |
+----------------+----+
| 中文字         | 1  |
| 日本語テキスト | 22 |
| 한국어         | 3  |
| ｆｕｌｌ       | 4  |
| 🦀 crab        | 5  |
| e\u{301}te\u{301}            | 6  |
| plain          | 7  |
+----------------+----+
"
        );
    }

    /// A terminal acts on a control character instead of showing it: a tab jumps to a column that
    /// depends on where the cell starts, a carriage return goes back to the start of the line, an
    /// escape sequence recolours what follows. Each was counted as one column, or as none, and
    /// the borders after it were out of line.
    #[test]
    fn control_characters_are_shown_as_their_escapes() {
        assert_eq!(
            table(
                &["te\txt", "n"],
                &[
                    &["a\tb", "1"],
                    &["xy", "2"],
                    &["c\rd", "3"],
                    &["\u{1b}[31mred\u{1b}[0m", "4"],
                    &["bell\u{7} del\u{7f} csi\u{9b}[1m", "5"],
                    &["l1\r\nl2\tx\r", "6"],
                    &["nbsp\u{a0}\u{e9}", "7"],
                    &["\u{8}\u{c}\0\u{b}", "8"],
                ],
            ),
            "\
+-----------------------------------+---+
| te\\txt                            | n |
+-----------------------------------+---+
| a\\tb                              | 1 |
| xy                                | 2 |
| c\\rd                              | 3 |
| \\u001b[31mred\\u001b[0m            | 4 |
| bell\\u0007 del\\u007f csi\\u009b[1m | 5 |
| l1                                | 6 |
| l2\\tx                             |   |
| nbsp\u{a0}é                            | 7 |
| \\b\\f\\u0000\\u000b                  | 8 |
+-----------------------------------+---+
"
        );
    }

    #[test]
    fn text_without_control_characters_is_shown_as_it_is() {
        for text in [
            "",
            "plain",
            "line\nfeed",
            "tab-less \u{a0}\u{e9}\u{4e2d}\u{1f980}",
            "back\\slash \\t",
        ] {
            assert!(
                matches!(display_text(text), Cow::Borrowed(shown) if shown == text),
                "{text:?}"
            );
        }
        assert_eq!(display_text("a\r\nb\r"), "a\nb");
        assert_eq!(display_text("\r"), "");
        assert_eq!(display_text("\r\rx"), "\\r\\rx");
    }

    #[test]
    fn every_line_of_a_multiline_cell_is_padded_by_its_width() {
        assert_eq!(
            table(&["text", "n"], &[&["臺灣\r\nabc", "1"], &["x", "2"]]),
            "\
+------+---+
| text | n |
+------+---+
| 臺灣 | 1 |
| abc  |   |
| x    | 2 |
+------+---+
"
        );
    }
}
