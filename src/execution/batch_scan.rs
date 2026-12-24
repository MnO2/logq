//! Typed batch scans of the fixed log formats (ELB, ALB, S3, Squid, CLF, combined),
//! parsing only the required fields, with an optional scan-time aggregation mode for
//! COUNT/SUM-style queries.

use crate::common::types::Variables;
use crate::execution::batch::*;
use crate::execution::batch_predicate::evaluate_batch_predicate_in_row_order;
use crate::execution::batch_tokenizer::tokenize_line_into;
use crate::execution::datasource::{DataType, ErrorTracker, InputOrigin};
use crate::execution::field_parser::{parse_field_column, parse_field_column_marking_bad, parse_field_column_selected};
use crate::execution::log_schema::LogSchema;
use crate::execution::types::{Formula, StreamError, StreamResult};
use crate::functions::FunctionRegistry;
use crate::simd::bitmap::Bitmap;
use crate::simd::padded_vec::PaddedVecBuilder;
use crate::simd::selection::SelectionVector;
use std::io::BufRead;
use std::sync::Arc;

/// Scan-time aggregation mode. When set, the scan operator accumulates
/// aggregates directly during scanning without constructing full column batches,
/// then emits a single-row result batch at the end.
#[derive(Debug, Clone)]
pub(crate) enum ScanAggregation {
    /// COUNT(*) — count all rows passing the filter.
    CountStar,
}

/// Arena-style storage for batch lines. Stores all line bytes in a single
/// contiguous buffer with a spans index, avoiding per-line heap allocation.
pub(crate) struct BatchLineArena {
    data: Vec<u8>,
    spans: Vec<(usize, usize)>,
}

impl BatchLineArena {
    fn new() -> Self {
        Self {
            data: Vec::with_capacity(BATCH_SIZE * 256),
            spans: Vec::with_capacity(BATCH_SIZE),
        }
    }

    fn clear(&mut self) {
        self.data.clear();
        self.spans.clear();
    }

    fn push_line(&mut self, line: &[u8]) {
        let start = self.data.len();
        self.data.extend_from_slice(line);
        self.spans.push((start, self.data.len()));
    }

    #[cfg(test)]
    fn get_line(&self, idx: usize) -> &[u8] {
        let (start, end) = self.spans[idx];
        &self.data[start..end]
    }

    fn len(&self) -> usize {
        self.spans.len()
    }

    /// Return borrowed slices into the arena buffer, avoiding per-line heap allocation.
    fn to_slices(&self) -> Vec<&[u8]> {
        self.spans.iter().map(|&(start, end)| &self.data[start..end]).collect()
    }
}

/// Batch scan operator that reads lines from a BufRead source,
/// tokenizes them, and parses into columnar ColumnBatches.
pub(crate) struct BatchScanOperator {
    reader: Box<dyn BufRead>,
    schema: LogSchema,
    projected_fields: Vec<usize>,
    filter_field_indices: Vec<usize>,
    /// Fields parsed in Phase 1 of a two-phase scan: `filter_field_indices` plus every
    /// non-String field in `projected_fields`. Parsing fallible typed fields before the
    /// pushed `WHERE` ensures identical error behavior across batch pushdown, unpushed
    /// batch scans, and the row reader (all of which parse referenced typed fields on
    /// every row before evaluating `WHERE`).
    phase1_fields: Vec<usize>,
    pushed_predicate: Option<(Formula, Variables, Arc<FunctionRegistry>)>,
    batch_schema: BatchSchema,
    done: bool,
    buf: String,
    raw_buf: Vec<u8>,
    offsets_scratch: Vec<(usize, usize)>,
    field_offsets: Vec<(usize, usize)>,
    field_spans: Vec<(usize, usize)>,
    arena: BatchLineArena,
    /// Optional scan-time aggregation. When set, the operator accumulates
    /// the aggregate during scanning and emits a single-row result.
    scan_aggregation: Option<ScanAggregation>,
    /// The first failing row's error — a pushed-down predicate's, or the Reader Error of a
    /// line that does not read or parse — raised after the rows before that row.
    failed: DeferredError,
    /// The line after the arena's lines failed to read (an I/O error or invalid UTF-8). The
    /// row reader returns the rows before it first, so its Reader Error follows theirs.
    read_failed: Option<String>,
    origin: Option<InputOrigin>,
    /// Physical lines read from `reader` so far (0-based), including blank lines.
    lines_read: usize,
    /// Physical 0-based line offset within `reader` for each nonblank line stored in `arena`.
    line_numbers: Vec<usize>,
    error_tracker: ErrorTracker,
}

fn bad_field_detail(datatype: &DataType) -> &'static str {
    match datatype {
        DataType::DateTime | DataType::AccessLogDateTime | DataType::EpochDateTime => "invalid timestamp field",
        DataType::Integral | DataType::NullableIntegral => "invalid integer field",
        DataType::Float => "invalid float field",
        DataType::Host => "invalid host field",
        DataType::HttpRequest => "invalid HTTP request field",
        DataType::String => "invalid string field",
    }
}

impl BatchScanOperator {
    pub fn new(
        reader: Box<dyn BufRead>,
        schema: LogSchema,
        projected_fields: Vec<usize>,
        filter_field_indices: Vec<usize>,
        pushed_predicate: Option<(Formula, Variables, Arc<FunctionRegistry>)>,
    ) -> Self {
        let batch_schema = BatchSchema {
            names: projected_fields
                .iter()
                .map(|&i| schema.field_name(i).to_string())
                .collect(),
            types: projected_fields
                .iter()
                .map(|&i| datatype_to_column_type(&schema.field_type(i)))
                .collect(),
        };
        // The row filter and the batch WHERE operator fold constants before evaluation
        // (`eval_fold_of_ok`, `fold_hides_error`), so a pushed-down WHERE folds the same
        // way: queries read from files and from stdin take one folding path.
        let pushed_predicate =
            pushed_predicate.map(|(formula, variables, registry)| (formula.fold_constants(), variables, registry));
        let mut phase1_fields = filter_field_indices.clone();
        for &field_idx in &projected_fields {
            if schema.field_type(field_idx) != DataType::String && !phase1_fields.contains(&field_idx) {
                phase1_fields.push(field_idx);
            }
        }
        phase1_fields.sort_unstable();
        phase1_fields.dedup();
        Self {
            reader,
            schema,
            projected_fields,
            filter_field_indices,
            phase1_fields,
            pushed_predicate,
            batch_schema,
            done: false,
            buf: String::with_capacity(512),
            raw_buf: Vec::new(),
            offsets_scratch: Vec::with_capacity(30),
            field_offsets: Vec::with_capacity(BATCH_SIZE * 30),
            field_spans: Vec::with_capacity(BATCH_SIZE),
            arena: BatchLineArena::new(),
            scan_aggregation: None,
            failed: DeferredError::default(),
            read_failed: None,
            origin: None,
            lines_read: 0,
            line_numbers: Vec::with_capacity(BATCH_SIZE),
            error_tracker: ErrorTracker::default(),
        }
    }

    pub(crate) fn with_origin(mut self, origin: Option<InputOrigin>) -> Self {
        self.origin = origin;
        self
    }

    pub(crate) fn with_error_tracker(mut self, error_tracker: ErrorTracker) -> Self {
        self.error_tracker = error_tracker;
        self
    }

    fn format_detail(&self, local_line: Option<usize>, detail: &str) -> String {
        match &self.origin {
            Some(origin) => origin.format_error(local_line, detail),
            None => detail.to_string(),
        }
    }

    fn format_error(&self, local_line: Option<usize>, detail: &str) -> StreamError {
        StreamError::Reader(self.format_detail(local_line, detail))
    }

    pub fn with_scan_aggregation(mut self, agg: ScanAggregation, output_schema: BatchSchema) -> Self {
        self.scan_aggregation = Some(agg);
        self.batch_schema = output_schema;
        self
    }

    /// Read the next batch of lines into the arena. A line that fails to read ends the input
    /// after the complete lines before it and sets `read_failed`.
    fn read_lines(&mut self) {
        self.arena.clear();
        self.line_numbers.clear();
        let skip = self.error_tracker.is_skip();
        while self.arena.len() < BATCH_SIZE {
            if skip {
                self.raw_buf.clear();
                match self.reader.read_until(b'\n', &mut self.raw_buf) {
                    Ok(0) => {
                        self.done = true;
                        break;
                    }
                    Ok(_) => {
                        let line_offset = self.lines_read;
                        self.lines_read += 1;
                        match std::str::from_utf8(&self.raw_buf) {
                            Ok(s) => {
                                let trimmed = s.trim_end().as_bytes();
                                if !trimmed.is_empty() {
                                    self.arena.push_line(trimmed);
                                    self.line_numbers.push(line_offset);
                                }
                            }
                            Err(_) => {
                                self.error_tracker.record_skipped();
                            }
                        }
                    }
                    Err(err) => {
                        self.done = true;
                        self.read_failed = Some(self.format_detail(None, &err.to_string()));
                        break;
                    }
                }
            } else {
                self.buf.clear();
                match self.reader.read_line(&mut self.buf) {
                    Ok(0) => {
                        self.done = true;
                        break;
                    }
                    Ok(_) => {
                        let line_offset = self.lines_read;
                        self.lines_read += 1;
                        let trimmed = self.buf.trim_end().as_bytes();
                        if !trimmed.is_empty() {
                            self.arena.push_line(trimmed);
                            self.line_numbers.push(line_offset);
                        }
                    }
                    Err(err) => {
                        self.done = true;
                        let line = (err.kind() == std::io::ErrorKind::InvalidData).then_some(self.lines_read);
                        self.read_failed = Some(self.format_detail(line, &err.to_string()));
                        break;
                    }
                }
            }
        }
    }

    /// Reuse one offsets arena for the whole batch, rather than allocating an
    /// owned Vec for every line. Field parsers borrow each row's range.
    fn tokenize_lines(&mut self) {
        self.field_offsets.clear();
        self.field_spans.clear();
        for &(start, end) in &self.arena.spans {
            let line = &self.arena.data[start..end];
            tokenize_line_into(line, self.schema.fields(), &mut self.offsets_scratch);
            let first = self.field_offsets.len();
            self.field_offsets.extend_from_slice(&self.offsets_scratch);
            self.field_spans.push((first, self.field_offsets.len()));
        }
    }

    /// Count framed nonblank UTF-8 lines without tokenization or a line arena.
    /// Complete lines are inspected in the reader's buffer; only lines split
    /// across buffers need temporary storage.
    fn count_unfiltered_rows(&mut self) -> StreamResult<i128> {
        let error_tracker = &self.error_tracker;
        let nonblank = |origin: Option<&InputOrigin>, line_offset: usize, line: &[u8]| -> StreamResult<bool> {
            match std::str::from_utf8(line) {
                Ok(text) => Ok(!text.trim_end().is_empty()),
                Err(_) if error_tracker.is_skip() => {
                    error_tracker.record_skipped();
                    Ok(false)
                }
                Err(_) => {
                    let detail = "stream did not contain valid UTF-8";
                    Err(match origin {
                        Some(origin) => StreamError::Reader(origin.format_error(Some(line_offset), detail)),
                        None => StreamError::Reader(detail.to_string()),
                    })
                }
            }
        };

        let mut count: i128 = 0;
        let mut partial = Vec::new();
        let mut line_offset = self.lines_read;
        loop {
            let input = match self.reader.fill_buf() {
                Ok(input) => input,
                Err(err) => return Err(self.format_error(None, &err.to_string())),
            };
            if input.is_empty() {
                break;
            }
            let consumed = input.len();
            let mut start = 0;
            for end in memchr::memchr_iter(b'\n', input) {
                let line = &input[start..end];
                let present = if partial.is_empty() {
                    nonblank(self.origin.as_ref(), line_offset, line)?
                } else {
                    partial.extend_from_slice(line);
                    let present = nonblank(self.origin.as_ref(), line_offset, &partial)?;
                    partial.clear();
                    present
                };
                count += i128::from(present);
                line_offset += 1;
                start = end + 1;
            }
            partial.extend_from_slice(&input[start..]);
            self.reader.consume(consumed);
        }
        if !partial.is_empty() {
            count += i128::from(nonblank(self.origin.as_ref(), line_offset, &partial)?);
            line_offset += 1;
        }
        self.lines_read = line_offset;
        Ok(count)
    }

    /// Consume COUNT(*) into mergeable i128 state without narrowing it into
    /// the public Int64 output representation at each parallel worker.
    pub(crate) fn consume_count(&mut self) -> StreamResult<i128> {
        if self.done {
            return Ok(0);
        }
        self.scan_aggregation = None;
        let count = if self.pushed_predicate.is_none() {
            self.done = true;
            self.count_unfiltered_rows()?
        } else {
            let mut count: i128 = 0;
            while !self.done {
                self.read_lines();
                if self.arena.len() == 0 {
                    break;
                }
                self.tokenize_lines();
                let lines = self.arena.to_slices();
                let len = lines.len();
                let line_fields: Vec<&[(usize, usize)]> = self
                    .field_spans
                    .iter()
                    .map(|&(start, end)| &self.field_offsets[start..end])
                    .collect();
                // The WHERE sees only the rows before the first unparseable one; an error
                // it raises there is on an earlier row, so it wins over the Reader Error.
                if self.error_tracker.is_skip() {
                    let (filter_columns, bad_rows) = Self::parse_typed_columns_marking_bad(
                        &self.schema,
                        &self.filter_field_indices,
                        &lines,
                        &line_fields,
                    );
                    let bad_count = bad_rows.count_ones();
                    if bad_count == len {
                        self.error_tracker.record_skipped_n(bad_count as u64);
                        continue;
                    }
                    let selection = if bad_count == 0 {
                        SelectionVector::All
                    } else {
                        SelectionVector::Bitmap(bad_rows.not(len))
                    };
                    let filter_batch = ColumnBatch {
                        columns: filter_columns,
                        names: self
                            .filter_field_indices
                            .iter()
                            .map(|&field_idx| self.schema.field_name(field_idx).to_string())
                            .collect(),
                        selection,
                        len,
                    };
                    let (formula, variables, registry) = self.pushed_predicate.as_ref().unwrap();
                    count += evaluate_batch_predicate_in_row_order(formula, &filter_batch, variables, registry)
                        .map_err(|failure| failure.error)?
                        .count_ones() as i128;
                    if bad_count > 0 {
                        self.error_tracker.record_skipped_n(bad_count as u64);
                    }
                } else {
                    let (mut filter_columns, parse_failed) =
                        Self::parse_typed_columns(&self.schema, &self.filter_field_indices, &lines, &line_fields);
                    let len = match parse_failed {
                        Some((bad, _)) => {
                            self.done = true;
                            (filter_columns, _) = Self::parse_typed_columns(
                                &self.schema,
                                &self.filter_field_indices,
                                &lines[..bad],
                                &line_fields[..bad],
                            );
                            bad
                        }
                        None => len,
                    };
                    let filter_batch = ColumnBatch {
                        columns: filter_columns,
                        names: self
                            .filter_field_indices
                            .iter()
                            .map(|&field_idx| self.schema.field_name(field_idx).to_string())
                            .collect(),
                        selection: SelectionVector::All,
                        len,
                    };
                    let (formula, variables, registry) = self.pushed_predicate.as_ref().unwrap();
                    count += evaluate_batch_predicate_in_row_order(formula, &filter_batch, variables, registry)
                        .map_err(|failure| failure.error)?
                        .count_ones() as i128;
                    if let Some((bad, reason)) = parse_failed {
                        return Err(self.format_error(Some(self.line_numbers[bad]), reason));
                    }
                }
            }
            // Every row before the line that failed to read was evaluated without error.
            if let Some(reason) = self.read_failed.take() {
                return Err(StreamError::Reader(reason));
            }
            count
        };
        self.done = true;
        Ok(count)
    }

    /// Consume all input in aggregation mode, returning a single-row result batch.
    fn next_batch_aggregated(&mut self) -> StreamResult<Option<ColumnBatch>> {
        if self.done {
            return Ok(None);
        }
        let count = self.consume_count()?;
        self.count_batch(count)
    }

    /// Parse `indices` into typed columns over the given rows. `first_bad_row` is the
    /// first row whose value some column fails on, with the row reader's acceptance.
    /// The caller re-parses the rows before it so that every column holds exactly the
    /// batch's rows, which the predicate kernels require.
    fn parse_typed_columns(
        schema: &LogSchema,
        indices: &[usize],
        lines: &[&[u8]],
        line_fields: &[&[(usize, usize)]],
    ) -> (Vec<TypedColumn>, Option<(usize, &'static str)>) {
        let mut columns = Vec::with_capacity(indices.len());
        let mut first_bad: Option<(usize, &'static str)> = None;
        for &field_idx in indices {
            let datatype = schema.field_type(field_idx);
            let parsed = parse_field_column(lines, line_fields, field_idx, &datatype);
            if let Some(bad) = parsed.first_bad_row {
                let reason = bad_field_detail(&datatype);
                if first_bad.is_none_or(|(first, _)| bad < first) {
                    first_bad = Some((bad, reason));
                }
            }
            columns.push(parsed.column);
        }
        (columns, first_bad)
    }

    fn parse_typed_columns_marking_bad(
        schema: &LogSchema,
        indices: &[usize],
        lines: &[&[u8]],
        line_fields: &[&[(usize, usize)]],
    ) -> (Vec<TypedColumn>, Bitmap) {
        let mut columns = Vec::with_capacity(indices.len());
        let mut bad_rows = Bitmap::all_unset(lines.len());
        for &field_idx in indices {
            let datatype = schema.field_type(field_idx);
            let col = parse_field_column_marking_bad(lines, line_fields, field_idx, &datatype, &mut bad_rows);
            columns.push(col);
        }
        (columns, bad_rows)
    }

    fn count_batch(&self, count: i128) -> StreamResult<Option<ColumnBatch>> {
        let crate::common::types::Value::Int(count) = crate::execution::types::cardinality_value(count)? else {
            unreachable!("checked cardinalities are Int64 values");
        };
        let mut builder = PaddedVecBuilder::<i64>::with_capacity(1);
        builder.push(count);
        let column = TypedColumn::Int64 {
            data: builder.seal(),
            null: Bitmap::all_set(1),
            missing: Bitmap::all_set(1),
        };
        Ok(Some(ColumnBatch {
            columns: vec![column],
            names: self.batch_schema.names.clone(),
            selection: SelectionVector::All,
            len: 1,
        }))
    }
}

impl BatchStream for BatchScanOperator {
    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        self.failed.raise()?;
        // Scan-time aggregation: consume all input, return single-row result
        if self.scan_aggregation.is_some() {
            return self.next_batch_aggregated();
        }

        loop {
            if self.done {
                return Ok(None);
            }

            self.read_lines();
            if self.arena.len() == 0 {
                return if let Some(reason) = self.read_failed.take() {
                    Err(StreamError::Reader(reason))
                } else {
                    Ok(None)
                };
            }
            // When the line after this batch's lines failed to read, its Reader Error follows
            // their rows, unless one of them fails first.
            let read_failed = self.read_failed.take();

            if self.pushed_predicate.is_some() {
                // === Two-phase scan ===
                let len = self.arena.len();
                let need_tokens = !self.phase1_fields.is_empty() || !self.projected_fields.is_empty();
                if need_tokens {
                    self.tokenize_lines();
                }
                let lines = self.arena.to_slices();
                let line_fields: Vec<&[(usize, usize)]> = if need_tokens {
                    self.field_spans
                        .iter()
                        .map(|&(start, end)| &self.field_offsets[start..end])
                        .collect()
                } else {
                    Vec::new()
                };

                // Phase 1: Parse filter fields and all fallible (non-String) projected
                // fields before evaluating the predicate. An unparseable value ends the
                // scan at its row (or skips the row under `--on-error skip`), matching
                // both unpushed batch scans and the row reader; the rows before it are
                // evaluated so an earlier WHERE error still wins.
                let (phase1_columns, parse_failed, phase1_selection, len, bad_count) = if self.error_tracker.is_skip() {
                    let (cols, bad_rows) =
                        Self::parse_typed_columns_marking_bad(&self.schema, &self.phase1_fields, &lines, &line_fields);
                    let bad_count = bad_rows.count_ones();
                    if bad_count == len {
                        self.error_tracker.record_skipped_n(bad_count as u64);
                        if let Some(reason) = read_failed {
                            return Err(StreamError::Reader(reason));
                        }
                        continue;
                    }
                    let sel = if bad_count == 0 {
                        SelectionVector::All
                    } else {
                        SelectionVector::Bitmap(bad_rows.not(len))
                    };
                    (cols, None, sel, len, bad_count)
                } else {
                    let (mut cols, parse_failed) =
                        Self::parse_typed_columns(&self.schema, &self.phase1_fields, &lines, &line_fields);
                    let len = match parse_failed {
                        Some((bad, _)) => {
                            self.done = true;
                            (cols, _) = Self::parse_typed_columns(
                                &self.schema,
                                &self.phase1_fields,
                                &lines[..bad],
                                &line_fields[..bad],
                            );
                            bad
                        }
                        None => len,
                    };
                    (cols, parse_failed, SelectionVector::All, len, 0)
                };

                let filter_batch = ColumnBatch {
                    columns: phase1_columns,
                    names: self
                        .phase1_fields
                        .iter()
                        .map(|&field_idx| self.schema.field_name(field_idx).to_string())
                        .collect(),
                    selection: phase1_selection,
                    len,
                };

                // A failing row ends the scan: the rows before it that pass come first. A
                // WHERE error is on a row before the unparseable or unreadable line, so it
                // wins; when no row passes, that line's error is raised now, not skipped.
                let line_error = parse_failed
                    .map(|(bad, reason)| self.format_detail(Some(self.line_numbers[bad]), reason))
                    .or(read_failed);
                let (ref formula, ref variables, ref registry) = *self.pushed_predicate.as_ref().unwrap();
                let (bitmap, failed) =
                    match evaluate_batch_predicate_in_row_order(formula, &filter_batch, variables, registry) {
                        Ok(bitmap) => {
                            if bad_count > 0 {
                                self.error_tracker.record_skipped_n(bad_count as u64);
                            }
                            (bitmap, line_error.map(StreamError::Reader))
                        }
                        Err(failure) => {
                            self.done = true;
                            (failure.passed, Some(failure.error))
                        }
                    };

                // If all rows filtered out, skip to next batch
                if bitmap.count_ones() == 0 {
                    if let Some(error) = failed {
                        return Err(error);
                    }
                    continue;
                }

                // Phase 2: Parse remaining (infallible String) projected fields with selection
                let mut selection = SelectionVector::Bitmap(bitmap);

                // Decompose the Phase 1 batch to reclaim its columns
                let ColumnBatch {
                    columns: phase1_cols,
                    names: _phase1_names_vec,
                    ..
                } = filter_batch;
                let mut phase1_col_map: Vec<Option<TypedColumn>> = phase1_cols.into_iter().map(Some).collect();

                let mut columns = Vec::with_capacity(self.projected_fields.len());
                let mut names = Vec::with_capacity(self.projected_fields.len());
                let mut phase2_failed: Option<(usize, &'static str)> = None;
                for &field_idx in &self.projected_fields {
                    // Check if this field was already parsed in Phase 1
                    let reuse_pos = self.phase1_fields.iter().position(|&fi| fi == field_idx);
                    if let Some(pos) = reuse_pos {
                        // Reuse the column from Phase 1; its rows before `len` parsed.
                        columns.push(phase1_col_map[pos].take().unwrap());
                    } else {
                        // Parse with selection (skip inactive rows)
                        let datatype = self.schema.field_type(field_idx);
                        let parsed = parse_field_column_selected(
                            &lines[..len],
                            &line_fields[..len],
                            field_idx,
                            &datatype,
                            &selection,
                        );
                        if let Some(bad) = parsed.first_bad_row {
                            let reason = bad_field_detail(&datatype);
                            if phase2_failed.is_none_or(|(first, _)| bad < first) {
                                phase2_failed = Some((bad, reason));
                            }
                        }
                        columns.push(parsed.column);
                    }
                    names.push(self.schema.field_name(field_idx).to_string());
                }

                // An unparseable projected value of a matching row is on a row before the
                // failing one above (matching rows precede it), so its error comes first:
                // the matching rows before it, then its line's Reader Error.
                let failed = match phase2_failed {
                    Some((bad, reason)) => {
                        self.done = true;
                        let mut active = selection.to_bitmap(len);
                        for row in bad..len {
                            active.unset(row);
                        }
                        selection = SelectionVector::Bitmap(active);
                        Some(self.format_error(Some(self.line_numbers[bad]), reason))
                    }
                    None => failed,
                };

                let batch = ColumnBatch {
                    columns,
                    names,
                    selection,
                    len,
                };
                return match failed {
                    Some(error) => self.failed.defer(batch, error),
                    None => Ok(Some(batch)),
                };
            } else {
                // === Single-phase scan (no predicate) ===
                let len = self.arena.len();
                if self.projected_fields.is_empty() {
                    let batch = ColumnBatch {
                        columns: Vec::new(),
                        names: Vec::new(),
                        selection: SelectionVector::All,
                        len,
                    };
                    return match read_failed {
                        Some(reason) => self.failed.defer(batch, StreamError::Reader(reason)),
                        None => Ok(Some(batch)),
                    };
                }
                self.tokenize_lines();
                let lines = self.arena.to_slices();
                let line_fields: Vec<&[(usize, usize)]> = self
                    .field_spans
                    .iter()
                    .map(|&(start, end)| &self.field_offsets[start..end])
                    .collect();
                // The rows before the first unparseable value (or all parseable rows under
                // `--on-error skip`), matching the row reader.
                if self.error_tracker.is_skip() {
                    let (columns, bad_rows) = Self::parse_typed_columns_marking_bad(
                        &self.schema,
                        &self.projected_fields,
                        &lines,
                        &line_fields,
                    );
                    let bad_count = bad_rows.count_ones();
                    if bad_count > 0 {
                        self.error_tracker.record_skipped_n(bad_count as u64);
                    }
                    if bad_count == len {
                        if let Some(reason) = read_failed {
                            return Err(StreamError::Reader(reason));
                        }
                        continue;
                    }
                    let selection = if bad_count == 0 {
                        SelectionVector::All
                    } else {
                        SelectionVector::Bitmap(bad_rows.not(len))
                    };
                    let batch = ColumnBatch {
                        columns,
                        names: self
                            .projected_fields
                            .iter()
                            .map(|&field_idx| self.schema.field_name(field_idx).to_string())
                            .collect(),
                        selection,
                        len,
                    };
                    return match read_failed {
                        Some(reason) => self.failed.defer(batch, StreamError::Reader(reason)),
                        None => Ok(Some(batch)),
                    };
                }
                let (mut columns, parse_failed) =
                    Self::parse_typed_columns(&self.schema, &self.projected_fields, &lines, &line_fields);
                let len = match parse_failed {
                    Some((bad, _)) => {
                        self.done = true;
                        (columns, _) = Self::parse_typed_columns(
                            &self.schema,
                            &self.projected_fields,
                            &lines[..bad],
                            &line_fields[..bad],
                        );
                        bad
                    }
                    None => len,
                };

                let batch = ColumnBatch {
                    columns,
                    names: self
                        .projected_fields
                        .iter()
                        .map(|&field_idx| self.schema.field_name(field_idx).to_string())
                        .collect(),
                    selection: SelectionVector::All,
                    len,
                };
                return if let Some(reason) = parse_failed
                    .map(|(bad, r)| self.format_detail(Some(self.line_numbers[bad]), r))
                    .or(read_failed)
                {
                    self.failed.defer(batch, StreamError::Reader(reason))
                } else {
                    Ok(Some(batch))
                };
            }
        }
    }

    fn schema(&self) -> &BatchSchema {
        &self.batch_schema
    }

    fn close(&self) {}
}

pub(crate) fn datatype_to_column_type(dt: &DataType) -> ColumnType {
    match dt {
        DataType::String => ColumnType::Utf8,
        DataType::Integral | DataType::NullableIntegral => ColumnType::Int64,
        DataType::Float => ColumnType::Float64,
        DataType::DateTime | DataType::AccessLogDateTime | DataType::EpochDateTime => ColumnType::Mixed,
        DataType::Host => ColumnType::Mixed,
        DataType::HttpRequest => ColumnType::Mixed,
    }
}

#[cfg(test)]
#[path = "batch_scan_tests.rs"]
mod tests;
