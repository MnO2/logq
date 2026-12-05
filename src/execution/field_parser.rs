//! Parses tokenized fields of the fixed log formats directly into typed columns (Int64,
//! Float64, UTF-8, DateTime), with optional dictionary encoding of repetitive strings.

use crate::common::types::Value;
use crate::execution::batch::TypedColumn;
use crate::execution::datasource::DataType;
use crate::simd::bitmap::Bitmap;
use crate::simd::padded_vec::{PaddedVec, PaddedVecBuilder};
use crate::simd::selection::SelectionVector;
use hashbrown::HashMap;

/// Fast i64 parsing from ASCII bytes without UTF-8 validation or allocator.
/// Accepts the full signed 64-bit range including `i64::MIN`.
#[inline]
fn parse_i64_fast(bytes: &[u8]) -> Option<i64> {
    if bytes.is_empty() {
        return None;
    }
    let (neg, start) = match bytes[0] {
        b'-' => (true, 1),
        b'+' => (false, 1),
        _ => (false, 0),
    };
    if start >= bytes.len() {
        return None;
    }
    let mut n: i64 = 0;
    if neg {
        for &b in &bytes[start..] {
            if !b.is_ascii_digit() {
                return None;
            }
            n = n.checked_mul(10)?.checked_sub((b - b'0') as i64)?;
        }
    } else {
        for &b in &bytes[start..] {
            if !b.is_ascii_digit() {
                return None;
            }
            n = n.checked_mul(10)?.checked_add((b - b'0') as i64)?;
        }
    }
    Some(n)
}

/// Parse a UTF-8 field as a finite `f64`.
#[inline]
fn parse_f64_fast(bytes: &[u8]) -> Option<f64> {
    let value: f64 = std::str::from_utf8(bytes).ok()?.parse().ok()?;
    value.is_finite().then_some(value)
}

/// Parse a single field column from all rows in the batch.
pub(crate) fn parse_field_column<L: AsRef<[u8]>, F: AsRef<[(usize, usize)]>>(
    lines: &[L],
    fields: &[F],
    field_idx: usize,
    datatype: &DataType,
) -> TypedColumn {
    let len = lines.len();
    match datatype {
        DataType::String => {
            let mut data_builder = PaddedVecBuilder::<u8>::new();
            let mut offsets_builder = PaddedVecBuilder::<u32>::with_capacity(len + 1);
            offsets_builder.push(0);
            let mut null_bm = Bitmap::all_set(len);
            let missing_bm = Bitmap::all_set(len);
            for row in 0..len {
                if field_idx < fields[row].as_ref().len() {
                    let (start, end) = fields[row].as_ref()[field_idx];
                    let raw = &lines[row].as_ref()[start..end];
                    let bytes = strip_quotes(raw);
                    data_builder.extend_from_slice(bytes);
                } else {
                    null_bm.unset(row);
                }
                offsets_builder.push(data_builder.len() as u32);
            }
            try_dict_encode(TypedColumn::Utf8 {
                data: data_builder.seal(),
                offsets: offsets_builder.seal(),
                null: null_bm,
                missing: missing_bm,
            })
        }
        DataType::Integral => {
            let mut data = Vec::with_capacity(len);
            let mut null_bm = Bitmap::all_set(len);
            let missing_bm = Bitmap::all_set(len);
            for row in 0..len {
                if field_idx < fields[row].as_ref().len() {
                    let (start, end) = fields[row].as_ref()[field_idx];
                    let bytes = &lines[row].as_ref()[start..end];
                    match parse_i64_fast(bytes) {
                        Some(v) => data.push(v),
                        None => {
                            data.push(0);
                            null_bm.unset(row);
                        }
                    }
                } else {
                    data.push(0);
                    null_bm.unset(row);
                }
            }
            TypedColumn::Int64 {
                data: PaddedVec::from_vec(data),
                null: null_bm,
                missing: missing_bm,
            }
        }
        DataType::Float => {
            let mut data = Vec::with_capacity(len);
            let mut null_bm = Bitmap::all_set(len);
            let missing_bm = Bitmap::all_set(len);
            for row in 0..len {
                if field_idx < fields[row].as_ref().len() {
                    let (start, end) = fields[row].as_ref()[field_idx];
                    let bytes = &lines[row].as_ref()[start..end];
                    match parse_f64_fast(bytes) {
                        Some(v) => data.push(v),
                        None => {
                            data.push(0.0);
                            null_bm.unset(row);
                        }
                    }
                } else {
                    data.push(0.0);
                    null_bm.unset(row);
                }
            }
            TypedColumn::Float64 {
                data: PaddedVec::from_vec(data),
                null: null_bm,
                missing: missing_bm,
            }
        }
        DataType::DateTime => {
            // Store as Mixed -- DateTime parsing is complex and varied
            let mut data = Vec::with_capacity(len);
            let null_bm = Bitmap::all_set(len);
            let missing_bm = Bitmap::all_set(len);
            for row in 0..len {
                if field_idx < fields[row].as_ref().len() {
                    let (start, end) = fields[row].as_ref()[field_idx];
                    let raw = &lines[row].as_ref()[start..end];
                    let s = std::str::from_utf8(strip_quotes(raw)).unwrap_or("");
                    match crate::execution::datasource::parse_utc_timestamp(s) {
                        Ok(dt) => data.push(Value::DateTime(dt)),
                        Err(_) => data.push(Value::Null),
                    }
                } else {
                    data.push(Value::Null);
                }
            }
            TypedColumn::Mixed {
                data,
                null: null_bm,
                missing: missing_bm,
            }
        }
        DataType::Host => {
            let mut data = Vec::with_capacity(len);
            let null_bm = Bitmap::all_set(len);
            let missing_bm = Bitmap::all_set(len);
            for row in 0..len {
                if field_idx < fields[row].as_ref().len() {
                    let (start, end) = fields[row].as_ref()[field_idx];
                    let s = std::str::from_utf8(&lines[row].as_ref()[start..end]).unwrap_or("-");
                    if s == "-" {
                        data.push(Value::Null);
                    } else {
                        match crate::common::types::parse_host(s) {
                            Ok(host) => data.push(Value::Host(Box::new(host))),
                            Err(_) => data.push(Value::Null),
                        }
                    }
                } else {
                    data.push(Value::Null);
                }
            }
            TypedColumn::Mixed {
                data,
                null: null_bm,
                missing: missing_bm,
            }
        }
        DataType::HttpRequest => {
            let mut data = Vec::with_capacity(len);
            let null_bm = Bitmap::all_set(len);
            let missing_bm = Bitmap::all_set(len);
            for row in 0..len {
                if field_idx < fields[row].as_ref().len() {
                    let (start, end) = fields[row].as_ref()[field_idx];
                    let raw = &lines[row].as_ref()[start..end];
                    let s = std::str::from_utf8(strip_quotes(raw)).unwrap_or("");
                    match crate::common::types::parse_http_request(s) {
                        Ok(req) => data.push(Value::HttpRequest(Box::new(req))),
                        Err(_) => data.push(Value::Null),
                    }
                } else {
                    data.push(Value::Null);
                }
            }
            TypedColumn::Mixed {
                data,
                null: null_bm,
                missing: missing_bm,
            }
        }
    }
}

/// Parse a field column only for active rows in the selection vector.
/// Inactive rows get zero-length entries (strings) or zero values (numbers).
pub(crate) fn parse_field_column_selected<L: AsRef<[u8]>, F: AsRef<[(usize, usize)]>>(
    lines: &[L],
    fields: &[F],
    field_idx: usize,
    datatype: &DataType,
    selection: &SelectionVector,
) -> TypedColumn {
    let len = lines.len();
    match datatype {
        DataType::String => {
            let mut data_builder = PaddedVecBuilder::<u8>::new();
            let mut offsets_builder = PaddedVecBuilder::<u32>::with_capacity(len + 1);
            offsets_builder.push(0);
            let mut null_bm = Bitmap::all_set(len);
            let missing_bm = Bitmap::all_set(len);
            for row in 0..len {
                if selection.is_active(row, len) && field_idx < fields[row].as_ref().len() {
                    let (start, end) = fields[row].as_ref()[field_idx];
                    let bytes = strip_quotes(&lines[row].as_ref()[start..end]);
                    data_builder.extend_from_slice(bytes);
                } else {
                    null_bm.unset(row);
                }
                offsets_builder.push(data_builder.len() as u32);
            }
            try_dict_encode(TypedColumn::Utf8 {
                data: data_builder.seal(),
                offsets: offsets_builder.seal(),
                null: null_bm,
                missing: missing_bm,
            })
        }
        DataType::Integral => {
            let mut data = Vec::with_capacity(len);
            let mut null_bm = Bitmap::all_set(len);
            let missing_bm = Bitmap::all_set(len);
            for row in 0..len {
                if !selection.is_active(row, len) {
                    data.push(0);
                    null_bm.unset(row);
                    continue;
                }
                if field_idx < fields[row].as_ref().len() {
                    let (start, end) = fields[row].as_ref()[field_idx];
                    let bytes = &lines[row].as_ref()[start..end];
                    match parse_i64_fast(bytes) {
                        Some(v) => data.push(v),
                        None => {
                            data.push(0);
                            null_bm.unset(row);
                        }
                    }
                } else {
                    data.push(0);
                    null_bm.unset(row);
                }
            }
            TypedColumn::Int64 {
                data: PaddedVec::from_vec(data),
                null: null_bm,
                missing: missing_bm,
            }
        }
        DataType::Float => {
            let mut data = Vec::with_capacity(len);
            let mut null_bm = Bitmap::all_set(len);
            let missing_bm = Bitmap::all_set(len);
            for row in 0..len {
                if !selection.is_active(row, len) {
                    data.push(0.0);
                    null_bm.unset(row);
                    continue;
                }
                if field_idx < fields[row].as_ref().len() {
                    let (start, end) = fields[row].as_ref()[field_idx];
                    let bytes = &lines[row].as_ref()[start..end];
                    match parse_f64_fast(bytes) {
                        Some(v) => data.push(v),
                        None => {
                            data.push(0.0);
                            null_bm.unset(row);
                        }
                    }
                } else {
                    data.push(0.0);
                    null_bm.unset(row);
                }
            }
            TypedColumn::Float64 {
                data: PaddedVec::from_vec(data),
                null: null_bm,
                missing: missing_bm,
            }
        }
        DataType::DateTime => {
            let mut data = Vec::with_capacity(len);
            let null_bm = Bitmap::all_set(len);
            let missing_bm = Bitmap::all_set(len);
            for row in 0..len {
                if !selection.is_active(row, len) {
                    data.push(Value::Null);
                    continue;
                }
                if field_idx < fields[row].as_ref().len() {
                    let (start, end) = fields[row].as_ref()[field_idx];
                    let raw = &lines[row].as_ref()[start..end];
                    let s = std::str::from_utf8(strip_quotes(raw)).unwrap_or("");
                    match crate::execution::datasource::parse_utc_timestamp(s) {
                        Ok(dt) => data.push(Value::DateTime(dt)),
                        Err(_) => data.push(Value::Null),
                    }
                } else {
                    data.push(Value::Null);
                }
            }
            TypedColumn::Mixed {
                data,
                null: null_bm,
                missing: missing_bm,
            }
        }
        DataType::Host => {
            let mut data = Vec::with_capacity(len);
            let null_bm = Bitmap::all_set(len);
            let missing_bm = Bitmap::all_set(len);
            for row in 0..len {
                if !selection.is_active(row, len) {
                    data.push(Value::Null);
                    continue;
                }
                if field_idx < fields[row].as_ref().len() {
                    let (start, end) = fields[row].as_ref()[field_idx];
                    let s = std::str::from_utf8(&lines[row].as_ref()[start..end]).unwrap_or("-");
                    if s == "-" {
                        data.push(Value::Null);
                    } else {
                        match crate::common::types::parse_host(s) {
                            Ok(host) => data.push(Value::Host(Box::new(host))),
                            Err(_) => data.push(Value::Null),
                        }
                    }
                } else {
                    data.push(Value::Null);
                }
            }
            TypedColumn::Mixed {
                data,
                null: null_bm,
                missing: missing_bm,
            }
        }
        DataType::HttpRequest => {
            let mut data = Vec::with_capacity(len);
            let null_bm = Bitmap::all_set(len);
            let missing_bm = Bitmap::all_set(len);
            for row in 0..len {
                if !selection.is_active(row, len) {
                    data.push(Value::Null);
                    continue;
                }
                if field_idx < fields[row].as_ref().len() {
                    let (start, end) = fields[row].as_ref()[field_idx];
                    let raw = &lines[row].as_ref()[start..end];
                    let s = std::str::from_utf8(strip_quotes(raw)).unwrap_or("");
                    match crate::common::types::parse_http_request(s) {
                        Ok(req) => data.push(Value::HttpRequest(Box::new(req))),
                        Err(_) => data.push(Value::Null),
                    }
                } else {
                    data.push(Value::Null);
                }
            }
            TypedColumn::Mixed {
                data,
                null: null_bm,
                missing: missing_bm,
            }
        }
    }
}

/// The token of `field_idx` on `row` as the row reader sees it: text, since the scan read the
/// line as UTF-8 and tokens end at ASCII bytes. `None` when the line has fewer tokens.
#[inline]
fn row_token<'a, L: AsRef<[u8]>, F: AsRef<[(usize, usize)]>>(
    lines: &'a [L],
    fields: &[F],
    row: usize,
    field_idx: usize,
) -> Option<&'a str> {
    let &(start, end) = fields[row].as_ref().get(field_idx)?;
    // A line that is not UTF-8 never reaches the parsers; an empty token cannot be mistaken
    // for a valid number, timestamp, host or request.
    Some(std::str::from_utf8(&lines[row].as_ref()[start..end]).unwrap_or(""))
}

/// Whether the row reader (`Reader::read_record`) accepts `token` for a field of `datatype`.
#[inline]
fn row_reader_accepts(token: &str, datatype: &DataType) -> bool {
    match datatype {
        DataType::String => true,
        DataType::Integral => token.parse::<i64>().is_ok(),
        DataType::Float => token.parse::<f64>().is_ok_and(f64::is_finite),
        DataType::DateTime => crate::execution::datasource::parse_utc_timestamp(token).is_ok(),
        DataType::Host => token == "-" || crate::common::types::is_host(token),
        DataType::HttpRequest => crate::common::types::is_http_request(token.trim_matches('"')),
    }
}

/// Check a field the query does not read, as the row reader does before it returns a record:
/// `*limit` is lowered to the first row before it whose token the row reader rejects.
pub(crate) fn validate_field_row_compatible<L: AsRef<[u8]>, F: AsRef<[(usize, usize)]>>(
    lines: &[L],
    fields: &[F],
    field_idx: usize,
    datatype: &DataType,
    limit: &mut usize,
) {
    if matches!(datatype, DataType::String) {
        return;
    }
    for row in 0..*limit {
        if row_token(lines, fields, row, field_idx).is_some_and(|token| !row_reader_accepts(token, datatype)) {
            *limit = row;
            return;
        }
    }
}

/// Parse a field column with the values of the row reader (`Reader::read_record`): strings
/// keep their quotes and brackets, a line with fewer tokens has NULL, and a token the row
/// reader rejects is that row's error instead of NULL. Rows from `*limit` on are not parsed
/// and hold NULL; `*limit` is lowered to the first rejected row before it.
pub(crate) fn parse_field_column_row_compatible<L: AsRef<[u8]>, F: AsRef<[(usize, usize)]>>(
    lines: &[L],
    fields: &[F],
    field_idx: usize,
    datatype: &DataType,
    limit: &mut usize,
) -> TypedColumn {
    let len = lines.len();
    let mut null = Bitmap::all_set(len);
    let missing = Bitmap::all_set(len);
    match datatype {
        DataType::String => {
            let mut data = PaddedVecBuilder::<u8>::new();
            let mut offsets = PaddedVecBuilder::<u32>::with_capacity(len + 1);
            offsets.push(0);
            for row in 0..len {
                match (row < *limit).then(|| fields[row].as_ref().get(field_idx)).flatten() {
                    Some(&(start, end)) => data.extend_from_slice(&lines[row].as_ref()[start..end]),
                    None => null.unset(row),
                }
                offsets.push(data.len() as u32);
            }
            try_dict_encode(TypedColumn::Utf8 {
                data: data.seal(),
                offsets: offsets.seal(),
                null,
                missing,
            })
        }
        DataType::Integral => {
            let mut data = vec![0i64; len];
            for (row, slot) in data.iter_mut().enumerate().take(*limit) {
                match row_token(lines, fields, row, field_idx).map(str::parse::<i64>) {
                    Some(Ok(value)) => *slot = value,
                    Some(Err(_)) => {
                        *limit = row;
                        break;
                    }
                    None => null.unset(row),
                }
            }
            for row in *limit..len {
                null.unset(row);
            }
            TypedColumn::Int64 {
                data: PaddedVec::from_vec(data),
                null,
                missing,
            }
        }
        DataType::Float => {
            let mut data = vec![0f64; len];
            for (row, slot) in data.iter_mut().enumerate().take(*limit) {
                match row_token(lines, fields, row, field_idx).map(str::parse::<f64>) {
                    Some(Ok(value)) if value.is_finite() => *slot = value,
                    Some(_) => {
                        *limit = row;
                        break;
                    }
                    None => null.unset(row),
                }
            }
            for row in *limit..len {
                null.unset(row);
            }
            TypedColumn::Float64 {
                data: PaddedVec::from_vec(data),
                null,
                missing,
            }
        }
        DataType::DateTime | DataType::Host | DataType::HttpRequest => {
            let mut data = vec![Value::Null; len];
            for (row, slot) in data.iter_mut().enumerate().take(*limit) {
                let Some(token) = row_token(lines, fields, row, field_idx) else {
                    null.unset(row);
                    continue;
                };
                // `None` is a token the row reader rejects; an absent host (`-`) is NULL.
                let parsed = match datatype {
                    DataType::DateTime => crate::execution::datasource::parse_utc_timestamp(token)
                        .ok()
                        .map(Value::DateTime),
                    DataType::Host if token == "-" => Some(Value::Null),
                    DataType::Host => crate::common::types::parse_host(token)
                        .ok()
                        .map(|host| Value::Host(Box::new(host))),
                    _ => crate::common::types::parse_http_request(token.trim_matches('"'))
                        .ok()
                        .map(|request| Value::HttpRequest(Box::new(request))),
                };
                match parsed {
                    Some(Value::Null) => null.unset(row),
                    Some(value) => *slot = value,
                    None => {
                        *limit = row;
                        break;
                    }
                }
            }
            for row in *limit..len {
                null.unset(row);
            }
            TypedColumn::Mixed { data, null, missing }
        }
    }
}

/// Attempt to dictionary-encode a Utf8 column.
/// If the number of unique values is less than half the row count (and <= 4096),
/// returns a DictUtf8 column; otherwise returns the original Utf8 unchanged.
pub(crate) fn try_dict_encode(col: TypedColumn) -> TypedColumn {
    let (data, offsets, null, missing) = match col {
        TypedColumn::Utf8 {
            data,
            offsets,
            null,
            missing,
        } => (data, offsets, null, missing),
        other => return other,
    };
    let len = offsets.len() - 1;
    if len == 0 {
        return TypedColumn::Utf8 {
            data,
            offsets,
            null,
            missing,
        };
    }

    // Sample spread-out rows before allocating per-row codes. Unique request
    // identifiers should stay Utf8 without hashing half a full batch first.
    // A false negative only forgoes compression; the full pass below still
    // checks cardinality when a sample happens to contain repeated values.
    if len >= 128 {
        let mut sample = hashbrown::HashSet::with_capacity(32);
        for index in 0..32 {
            let row = index * (len - 1) / 31;
            sample.insert(&data[offsets[row] as usize..offsets[row + 1] as usize]);
        }
        let high_cardinality = sample.len() > 16;
        drop(sample);
        if high_cardinality {
            return TypedColumn::Utf8 {
                data,
                offsets,
                null,
                missing,
            };
        }
    }

    // Phase 1: determine unique strings and assign codes.
    // Use borrowed slices in a block so the borrow is dropped before we move `data`.
    let result = {
        let mut dict: HashMap<&[u8], u16> = HashMap::with_capacity(32);
        let mut dict_spans: Vec<(usize, usize)> = Vec::new();
        let mut codes: Vec<u16> = Vec::with_capacity(len);
        let mut too_high = false;

        for i in 0..len {
            let start = offsets[i] as usize;
            let end = offsets[i + 1] as usize;
            let field = &data[start..end];
            let next_code = dict.len() as u16;
            let code = *dict.entry(field).or_insert_with(|| {
                dict_spans.push((start, end));
                next_code
            });
            codes.push(code);

            if dict.len() > 4096 || dict.len() * 2 > len {
                too_high = true;
                break;
            }
        }

        if too_high { None } else { Some((dict_spans, codes)) }
    }; // dict (with borrows into data) is dropped here

    match result {
        None => TypedColumn::Utf8 {
            data,
            offsets,
            null,
            missing,
        },
        Some((dict_spans, codes)) => {
            let mut dict_data_builder = PaddedVecBuilder::<u8>::new();
            let mut dict_offsets_builder = PaddedVecBuilder::<u32>::with_capacity(dict_spans.len() + 1);
            dict_offsets_builder.push(0);
            for &(start, end) in &dict_spans {
                dict_data_builder.extend_from_slice(&data[start..end]);
                dict_offsets_builder.push(dict_data_builder.len() as u32);
            }
            TypedColumn::DictUtf8 {
                dict_data: dict_data_builder.seal(),
                dict_offsets: dict_offsets_builder.seal(),
                codes: PaddedVec::from_vec(codes),
                null,
                missing,
            }
        }
    }
}

/// Strip surrounding quotes or brackets from a byte slice.
fn strip_quotes(raw: &[u8]) -> &[u8] {
    if raw.len() >= 2 {
        match (raw[0], raw[raw.len() - 1]) {
            (b'"', b'"') | (b'\'', b'\'') | (b'[', b']') => &raw[1..raw.len() - 1],
            _ => raw,
        }
    } else {
        raw
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_fields_accepts_borrowed_flat_offset_ranges() {
        let lines: [&[u8]; 2] = [b"10 first", b"20 second"];
        let flat = [(0, 2), (3, 8), (0, 2), (3, 9)];
        let fields = [&flat[..2], &flat[2..]];
        let all = parse_field_column(&lines, &fields, 0, &DataType::Integral);
        assert_eq!(
            crate::execution::batch::BatchToRowAdapter::extract_value(&all, 1),
            Value::Int(20)
        );
        let mut selected = Bitmap::all_unset(2);
        selected.set(1);
        let active = parse_field_column_selected(
            &lines,
            &fields,
            1,
            &DataType::String,
            &SelectionVector::Bitmap(selected),
        );
        assert_eq!(
            crate::execution::batch::BatchToRowAdapter::extract_value(&active, 1),
            Value::String("second".into())
        );
    }

    #[test]
    fn test_parse_float_rejects_invalid_utf8_and_nonfinite() {
        assert_eq!(parse_f64_fast(b"1.25"), Some(1.25));
        assert_eq!(parse_f64_fast(b"not-a-number"), None);
        assert_eq!(parse_f64_fast(b"NaN"), None);
        assert_eq!(parse_f64_fast(b"inf"), None);
        assert_eq!(parse_f64_fast(b"1e309"), None);
        assert_eq!(parse_f64_fast(&[0xff]), None);
        assert_eq!(parse_i64_fast(b"-9223372036854775808"), Some(i64::MIN));
        assert_eq!(parse_i64_fast(b"9223372036854775807"), Some(i64::MAX));
        assert_eq!(parse_i64_fast(b"9223372036854775808"), None);
        assert_eq!(parse_i64_fast(b"-9223372036854775809"), None);
    }

    #[test]
    fn test_parse_string_field() {
        let lines: Vec<Vec<u8>> = vec![b"hello world foo".to_vec(), b"bar baz qux".to_vec()];
        let fields = vec![vec![(0, 5), (6, 11), (12, 15)], vec![(0, 3), (4, 7), (8, 11)]];
        let col = parse_field_column(&lines, &fields, 0, &DataType::String);
        match col {
            TypedColumn::Utf8 { offsets, .. } => {
                assert_eq!(offsets[0], 0);
                assert_eq!(offsets[1], 5); // "hello"
                assert_eq!(offsets[2], 8); // "hello" + "bar"
            }
            _ => panic!("expected Utf8"),
        }
    }

    #[test]
    fn test_parse_int_field() {
        let lines: Vec<Vec<u8>> = vec![b"100 hello".to_vec(), b"200 world".to_vec()];
        let fields = vec![vec![(0, 3), (4, 9)], vec![(0, 3), (4, 9)]];
        let col = parse_field_column(&lines, &fields, 0, &DataType::Integral);
        match col {
            TypedColumn::Int64 { data, .. } => {
                assert_eq!(data[0], 100);
                assert_eq!(data[1], 200);
            }
            _ => panic!("expected Int64"),
        }
    }

    #[test]
    fn test_parse_selected_skips_inactive() {
        let lines: Vec<Vec<u8>> = vec![b"aaa".to_vec(), b"bbb".to_vec(), b"ccc".to_vec()];
        let fields = vec![vec![(0, 3)], vec![(0, 3)], vec![(0, 3)]];
        let mut sel_bm = Bitmap::all_unset(3);
        sel_bm.set(0);
        sel_bm.set(2);
        let sel = SelectionVector::Bitmap(sel_bm);
        let col = parse_field_column_selected(&lines, &fields, 0, &DataType::String, &sel);
        match col {
            TypedColumn::Utf8 { data, offsets, .. } => {
                assert_eq!(offsets.len(), 4); // 3 rows + 1
                let s0 = &data[offsets[0] as usize..offsets[1] as usize];
                assert_eq!(s0, b"aaa");
                assert_eq!(offsets[1], offsets[2]); // row 1 inactive
                let s2 = &data[offsets[2] as usize..offsets[3] as usize];
                assert_eq!(s2, b"ccc");
            }
            _ => panic!("expected Utf8"),
        }
    }

    #[test]
    fn test_parse_int_selected_skips_inactive() {
        let lines: Vec<Vec<u8>> = vec![b"100".to_vec(), b"200".to_vec(), b"300".to_vec()];
        let fields = vec![vec![(0, 3)], vec![(0, 3)], vec![(0, 3)]];
        let mut sel_bm = Bitmap::all_unset(3);
        sel_bm.set(0);
        sel_bm.set(2);
        let sel = SelectionVector::Bitmap(sel_bm);
        let col = parse_field_column_selected(&lines, &fields, 0, &DataType::Integral, &sel);
        match col {
            TypedColumn::Int64 { data, null, .. } => {
                assert_eq!(data[0], 100);
                assert_eq!(data[1], 0); // inactive row gets default 0
                assert_eq!(data[2], 300);
                assert!(null.is_set(0)); // active, parsed ok
                assert!(!null.is_set(1)); // inactive, null unset
                assert!(null.is_set(2)); // active, parsed ok
            }
            _ => panic!("expected Int64"),
        }
    }

    #[test]
    fn test_parse_float_selected_skips_inactive() {
        let lines: Vec<Vec<u8>> = vec![b"1.5".to_vec(), b"2.5".to_vec(), b"3.5".to_vec()];
        let fields = vec![vec![(0, 3)], vec![(0, 3)], vec![(0, 3)]];
        let mut sel_bm = Bitmap::all_unset(3);
        sel_bm.set(0);
        let sel = SelectionVector::Bitmap(sel_bm);
        let col = parse_field_column_selected(&lines, &fields, 0, &DataType::Float, &sel);
        match col {
            TypedColumn::Float64 { data, null, .. } => {
                assert_eq!(data[0], 1.5);
                assert_eq!(data[1], 0.0); // inactive row gets default 0.0
                assert_eq!(data[2], 0.0); // inactive row gets default 0.0
                assert!(null.is_set(0)); // active, parsed ok
                assert!(!null.is_set(1)); // inactive, null unset
                assert!(!null.is_set(2)); // inactive, null unset
            }
            _ => panic!("expected Float64"),
        }
    }

    #[test]
    fn test_strip_quotes() {
        assert_eq!(strip_quotes(b"\"hello\""), b"hello");
        assert_eq!(strip_quotes(b"'hello'"), b"hello");
        assert_eq!(strip_quotes(b"[hello]"), b"hello");
        assert_eq!(strip_quotes(b"hello"), b"hello");
        assert_eq!(strip_quotes(b"x"), b"x");
        assert_eq!(strip_quotes(b""), b"");
    }

    #[test]
    fn test_parse_string_field_with_slices() {
        let lines: Vec<&[u8]> = vec![b"hello world foo" as &[u8], b"bar baz qux" as &[u8]];
        let fields = vec![vec![(0, 5), (6, 11), (12, 15)], vec![(0, 3), (4, 7), (8, 11)]];
        let col = parse_field_column(&lines, &fields, 0, &DataType::String);
        match col {
            TypedColumn::Utf8 { offsets, .. } => {
                assert_eq!(offsets[0], 0);
                assert_eq!(offsets[1], 5); // "hello"
                assert_eq!(offsets[2], 8); // "hello" + "bar"
            }
            _ => panic!("expected Utf8"),
        }
    }

    #[test]
    fn test_dict_encode_low_cardinality() {
        // 8 rows with only 2 unique values → should dict-encode
        let lines: Vec<Vec<u8>> = vec![
            b"200".to_vec(),
            b"404".to_vec(),
            b"200".to_vec(),
            b"200".to_vec(),
            b"404".to_vec(),
            b"200".to_vec(),
            b"404".to_vec(),
            b"200".to_vec(),
        ];
        let fields: Vec<Vec<(usize, usize)>> = lines.iter().map(|l| vec![(0, l.len())]).collect();
        let col = parse_field_column(&lines, &fields, 0, &DataType::String);
        match &col {
            TypedColumn::DictUtf8 {
                dict_data,
                dict_offsets,
                codes,
                ..
            } => {
                // 2 unique dictionary entries
                assert_eq!(dict_offsets.len() - 1, 2);
                // Verify codes map correctly
                let code_200 = codes[0]; // first row is "200"
                let code_404 = codes[1]; // second row is "404"
                assert_ne!(code_200, code_404);
                assert_eq!(codes[2], code_200); // "200"
                assert_eq!(codes[4], code_404); // "404"
                // Verify dictionary entries
                for c in 0..2 {
                    let s = dict_offsets[c] as usize;
                    let e = dict_offsets[c + 1] as usize;
                    let entry = &dict_data[s..e];
                    assert!(entry == b"200" || entry == b"404");
                }
            }
            _ => panic!("expected DictUtf8 for low-cardinality data, got Utf8"),
        }

        // Verify extract_value round-trips correctly
        use crate::execution::batch::BatchToRowAdapter;
        for (i, expected) in ["200", "404", "200", "200", "404", "200", "404", "200"]
            .iter()
            .enumerate()
        {
            match BatchToRowAdapter::extract_value(&col, i) {
                Value::String(s) => assert_eq!(s, *expected, "row {i}"),
                _other => panic!("{}", "row {i}: expected String, got {other:?}"),
            }
        }
    }

    #[test]
    fn test_dict_encode_high_cardinality_stays_utf8() {
        // All unique values → cardinality = 100% → should NOT dict-encode
        let lines: Vec<Vec<u8>> = (0..10).map(|i| format!("val_{i}").into_bytes()).collect();
        let fields: Vec<Vec<(usize, usize)>> = lines.iter().map(|l| vec![(0, l.len())]).collect();
        let col = parse_field_column(&lines, &fields, 0, &DataType::String);
        assert!(
            matches!(col, TypedColumn::Utf8 { .. }),
            "high cardinality should stay Utf8"
        );
    }
}
