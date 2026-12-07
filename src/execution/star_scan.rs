//! `SELECT *` over JSONL files with late materialization.
//!
//! The row pipeline decodes every line into a record — a map of all its fields — before the
//! WHERE has looked at it. Here the scan decodes only the columns the WHERE and the ORDER BY
//! read and keeps each row's line beside them (`JsonProjection::with_line`), the filter, the
//! sort and the top-N run as ordinary batch operators on those columns, and the full record is
//! decoded from its line only for the rows that reach the output: with the row reader's own
//! decoder, from the line `read_line` would have framed, so the record is the row reader's.
//!
//! For NDJSON and JSON-array output (`app/batch_output.rs`), [`canonical_json_bytes`] checks in
//! one zero-allocation pass whether a validated line is already byte-for-byte identical to what
//! `serde_json` writes for its decoded `Record` (compact spacing, distinct object keys, canonical
//! escapes, and canonical `Int64`/`Float64` spellings). Clean lines are copied straight to the
//! output buffer without constructing a `LinkedHashMap` DOM or re-serializing; any non-canonical
//! line falls back to [`decode_line`] and `write_json_record`.
//!
//! The batch scan validates every consumed line in full, so the errors and their order are
//! those of the row pipeline as well. A LIMIT without ORDER BY is not planned this way: it must
//! not read past the rows it returns, which the row reader guarantees.

use crate::common::types::Value;
use crate::execution::batch::{BatchStream, ColumnBatch, ColumnValueRef};
use crate::execution::json_reader::RecordDecoder;
use crate::execution::json_tokenizer::find_special;
use crate::execution::stream::{Record, RecordStream};
use crate::execution::types::{StreamError, StreamResult};
use std::io;

/// Maximum nesting depth checked by [`canonical_json_bytes`] before falling back to DOM decode.
const MAX_CANONICAL_DEPTH: usize = 32;
/// Maximum keys per object checked on the stack for duplicate-key detection.
const MAX_CANONICAL_KEYS: usize = 64;

/// Exact binary64 powers of ten (`1e0..=1e22`) for fast decimal parsing.
const POW10: [f64; 23] = [
    1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19, 1e20,
    1e21, 1e22,
];
const MAX_EXACT_F64_SIG: u64 = 1u64 << 53;

/// Returns the raw line cell from the last column of a star batch.
pub(crate) fn line_cell<'a>(batch: &'a ColumnBatch, row: usize) -> StreamResult<ColumnValueRef<'a>> {
    batch
        .columns
        .last()
        .ok_or_else(|| StreamError::General("a SELECT * row lost its line".to_string()))
        .map(|col| col.value_ref(row))
}

/// Extracts the `&str` slice from a star-batch line cell.
pub(crate) fn line_str<'a>(cell: &'a ColumnValueRef<'a>) -> StreamResult<&'a str> {
    match cell {
        ColumnValueRef::Utf8(line) => Ok(line.as_ref()),
        ColumnValueRef::Borrowed(Value::String(line)) => Ok(line.as_str()),
        ColumnValueRef::Owned(Value::String(line)) => Ok(line.as_str()),
        _ => Err(StreamError::General("a SELECT * row lost its line".to_string())),
    }
}

/// Decodes a single validated line into a `Record`.
pub(crate) fn decode_line(decoder: &mut RecordDecoder, line: &str) -> StreamResult<Record> {
    // The scan accepted this line, so the decoder does; anything else is a reader error.
    decoder
        .decode(line)
        .map(Record::new_with_variables)
        .map_err(|_| StreamError::Reader("invalid JSON input".to_string()))
}

/// Decodes the record of one row of a star batch from its line, the batch's last column.
pub(crate) fn decode_row(decoder: &mut RecordDecoder, batch: &ColumnBatch, row: usize) -> StreamResult<Record> {
    let cell = line_cell(batch, row)?;
    let line = line_str(&cell)?;
    decode_line(decoder, line)
}

/// A decoder that keeps every field, as the row reader's does without a projection.
pub(crate) fn record_decoder() -> RecordDecoder {
    RecordDecoder::new(None)
}

/// Returns `Some(slice)` when `line` (with outer JSON whitespace trimmed) is guaranteed
/// byte-for-byte identical to `write_json_record(RecordDecoder::new(None).decode(line))`:
/// - valid JSON object with no whitespace inside `{...}`
/// - every object (root and nested) has strictly distinct keys (checked on stack up to 64 keys)
/// - every string uses only canonical `serde_json` escapes (`\"`, `\\`, `\b`, `\f`, `\n`, `\r`, `\t`)
/// - every integer is in `i64::MIN..=i64::MAX` and is not `-0` (which decodes to `-0.0`)
/// - every float token matches `serde_json::to_writer` on its parsed `f64` byte-for-byte.
///
/// Returns `None` for any non-canonical (or invalid) line so the caller falls back to full decode.
pub(crate) fn canonical_json_bytes(line: &str) -> Option<&[u8]> {
    let bytes = trim_json_ws(line.as_bytes());
    if bytes.len() < 2 || bytes[0] != b'{' || bytes[bytes.len() - 1] != b'}' || bytes.len() > u32::MAX as usize {
        return None;
    }
    let mut checker = CanonicalChecker { bytes, pos: 0 };
    if checker.check_object(0) && checker.pos == bytes.len() {
        Some(bytes)
    } else {
        None
    }
}

#[inline]
fn trim_json_ws(mut bytes: &[u8]) -> &[u8] {
    while let Some(&b) = bytes.first() {
        if matches!(b, b' ' | b'\t' | b'\r' | b'\n') {
            bytes = &bytes[1..];
        } else {
            break;
        }
    }
    while let Some(&b) = bytes.last() {
        if matches!(b, b' ' | b'\t' | b'\r' | b'\n') {
            bytes = &bytes[..bytes.len() - 1];
        } else {
            break;
        }
    }
    bytes
}

#[inline]
fn fnv1a_32(bytes: &[u8]) -> u32 {
    let mut hash = 0x811c_9dc5u32;
    for &b in bytes {
        hash ^= u32::from(b);
        hash = hash.wrapping_mul(0x0100_0193);
    }
    hash
}

/// Fixed-capacity stack buffer implementing `io::Write` for zero-allocation `f64` canonicality checks.
struct StackBuf<const N: usize> {
    buf: [u8; N],
    len: usize,
}

impl<const N: usize> StackBuf<N> {
    #[inline]
    fn new() -> Self {
        Self { buf: [0; N], len: 0 }
    }

    #[inline]
    fn as_slice(&self) -> &[u8] {
        &self.buf[..self.len]
    }
}

impl<const N: usize> io::Write for StackBuf<N> {
    #[inline]
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let end = self.len.saturating_add(data.len());
        if end > N {
            return Err(io::Error::new(io::ErrorKind::WriteZero, "stack buffer overflow"));
        }
        self.buf[self.len..end].copy_from_slice(data);
        self.len = end;
        Ok(data.len())
    }

    #[inline]
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct CanonicalChecker<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> CanonicalChecker<'a> {
    #[inline]
    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    #[inline]
    fn next_byte(&mut self) -> Option<u8> {
        let b = *self.bytes.get(self.pos)?;
        self.pos += 1;
        Some(b)
    }

    #[inline]
    fn expect_bytes(&mut self, expected: &[u8]) -> bool {
        if self.bytes.get(self.pos..self.pos + expected.len()) == Some(expected) {
            self.pos += expected.len();
            true
        } else {
            false
        }
    }

    fn check_string(&mut self) -> Option<(u32, u32)> {
        if self.peek() != Some(b'"') {
            return None;
        }
        self.pos += 1;
        let start = self.pos;
        loop {
            let (special, _) = find_special(self.bytes, self.pos);
            let special = special?;
            match self.bytes[special] {
                b'"' => {
                    self.pos = special + 1;
                    return Some((start as u32, (special - start) as u32));
                }
                b'\\' => {
                    let esc = *self.bytes.get(special + 1)?;
                    if matches!(esc, b'"' | b'\\' | b'b' | b'f' | b'n' | b'r' | b't') {
                        self.pos = special + 2;
                    } else {
                        // `\/`, `\uXXXX`, or invalid escape: serde_json may re-encode differently.
                        return None;
                    }
                }
                _ => return None,
            }
        }
    }

    fn check_object(&mut self, depth: usize) -> bool {
        if depth >= MAX_CANONICAL_DEPTH || self.next_byte() != Some(b'{') {
            return false;
        }
        if self.peek() == Some(b'}') {
            self.pos += 1;
            return true;
        }
        // `(start, len, hash)` for canonical raw key slices. Because canonical string
        // encoding is injective, two canonical keys decode equal iff their raw bytes match.
        let mut seen = [(0u32, 0u32, 0u32); MAX_CANONICAL_KEYS];
        let mut seen_len = 0usize;
        loop {
            let Some((key_start, key_len)) = self.check_string() else {
                return false;
            };
            if seen_len >= MAX_CANONICAL_KEYS {
                return false;
            }
            let key_bytes = &self.bytes[key_start as usize..(key_start + key_len) as usize];
            let key_hash = fnv1a_32(key_bytes);
            for &(s, l, h) in &seen[..seen_len] {
                if h == key_hash && l == key_len && &self.bytes[s as usize..(s + l) as usize] == key_bytes {
                    return false;
                }
            }
            seen[seen_len] = (key_start, key_len, key_hash);
            seen_len += 1;

            if self.next_byte() != Some(b':') {
                return false;
            }
            if !self.check_value(depth + 1) {
                return false;
            }
            match self.next_byte() {
                Some(b',') => {}
                Some(b'}') => return true,
                _ => return false,
            }
        }
    }

    fn check_array(&mut self, depth: usize) -> bool {
        if depth >= MAX_CANONICAL_DEPTH || self.next_byte() != Some(b'[') {
            return false;
        }
        if self.peek() == Some(b']') {
            self.pos += 1;
            return true;
        }
        loop {
            if !self.check_value(depth + 1) {
                return false;
            }
            match self.next_byte() {
                Some(b',') => {}
                Some(b']') => return true,
                _ => return false,
            }
        }
    }

    fn check_value(&mut self, depth: usize) -> bool {
        match self.peek() {
            Some(b'"') => self.check_string().is_some(),
            Some(b'{') => self.check_object(depth),
            Some(b'[') => self.check_array(depth),
            Some(b't') => self.expect_bytes(b"true"),
            Some(b'f') => self.expect_bytes(b"false"),
            Some(b'n') => self.expect_bytes(b"null"),
            Some(b'-' | b'0'..=b'9') => self.check_number(),
            _ => false,
        }
    }

    fn check_number(&mut self) -> bool {
        let start = self.pos;
        let positive = if self.peek() == Some(b'-') {
            self.pos += 1;
            false
        } else {
            true
        };
        let mut significand = match self.next_byte() {
            Some(b'0') => {
                if matches!(self.peek(), Some(b'0'..=b'9')) {
                    return false;
                }
                0u64
            }
            Some(b @ b'1'..=b'9') => u64::from(b - b'0'),
            _ => return false,
        };
        let mut overflowed_u64 = false;
        if significand != 0 {
            while let Some(b @ b'0'..=b'9') = self.peek() {
                let digit = u64::from(b - b'0');
                if !overflowed_u64 {
                    if significand > u64::MAX / 10 || (significand == u64::MAX / 10 && digit > u64::MAX % 10) {
                        overflowed_u64 = true;
                    } else {
                        significand = significand * 10 + digit;
                    }
                }
                self.pos += 1;
            }
        }
        let is_float = matches!(self.peek(), Some(b'.' | b'e' | b'E'));
        if !is_float {
            if overflowed_u64 {
                return false;
            }
            return if positive {
                i64::try_from(significand).is_ok()
            } else {
                // `-0` decodes as `Value::Float(-0.0)` and serializes as `-0.0`, not `-0`.
                significand != 0 && significand <= (1u64 << 63)
            };
        }

        // Float token: consume fraction and/or exponent, parse exact f64, and verify
        // `serde_json::to_writer` emits the exact raw bytes.
        let mut overflowed_f64 = overflowed_u64 || significand > MAX_EXACT_F64_SIG;
        let mut exponent: i32 = 0;
        if self.peek() == Some(b'.') {
            self.pos += 1;
            let mut has_digit = false;
            while let Some(b @ b'0'..=b'9') = self.peek() {
                has_digit = true;
                self.pos += 1;
                if !overflowed_f64 {
                    let digit = u64::from(b - b'0');
                    match significand
                        .checked_mul(10)
                        .and_then(|v| v.checked_add(digit))
                        .filter(|&v| v <= MAX_EXACT_F64_SIG)
                    {
                        Some(next) => {
                            significand = next;
                            exponent -= 1;
                            if exponent < -1000 {
                                overflowed_f64 = true;
                            }
                        }
                        None => overflowed_f64 = true,
                    }
                }
            }
            if !has_digit {
                return false;
            }
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            self.pos += 1;
            let positive_exp = match self.peek() {
                Some(b'+') => {
                    self.pos += 1;
                    true
                }
                Some(b'-') => {
                    self.pos += 1;
                    false
                }
                _ => true,
            };
            let Some(first @ b'0'..=b'9') = self.next_byte() else {
                return false;
            };
            let mut exp = i32::from(first - b'0');
            while let Some(b @ b'0'..=b'9') = self.peek() {
                self.pos += 1;
                if !overflowed_f64 {
                    exp = exp * 10 + i32::from(b - b'0');
                    if exp > 1000 {
                        overflowed_f64 = true;
                    }
                }
            }
            exponent = if positive_exp {
                exponent.saturating_add(exp)
            } else {
                exponent.saturating_sub(exp)
            };
        }

        let raw = &self.bytes[start..self.pos];
        let value = if !overflowed_f64 && significand <= MAX_EXACT_F64_SIG && (-22..=22).contains(&exponent) {
            let f = significand as f64;
            let scaled = if exponent >= 0 {
                f * POW10[exponent as usize]
            } else {
                f / POW10[(-exponent) as usize]
            };
            if positive { scaled } else { -scaled }
        } else {
            let Ok(text) = std::str::from_utf8(raw) else {
                return false;
            };
            let Ok(v) = text.parse::<f64>() else {
                return false;
            };
            v
        };
        if !value.is_finite() {
            return false;
        }
        let mut stack = StackBuf::<32>::new();
        serde_json::to_writer(&mut stack, &value).is_ok() && stack.as_slice() == raw
    }
}

/// The records of a stream of star batches, in order.
pub(crate) struct StarRecordStream {
    source: Box<dyn BatchStream>,
    batch: Option<ColumnBatch>,
    row: usize,
    decoder: RecordDecoder,
}

impl StarRecordStream {
    pub(crate) fn new(source: Box<dyn BatchStream>) -> Self {
        Self {
            source,
            batch: None,
            row: 0,
            decoder: record_decoder(),
        }
    }
}

impl RecordStream for StarRecordStream {
    fn next(&mut self) -> StreamResult<Option<Record>> {
        loop {
            if self.batch.is_none() {
                match self.source.next_batch()? {
                    Some(batch) => {
                        self.batch = Some(batch);
                        self.row = 0;
                    }
                    None => return Ok(None),
                }
            }
            let batch = self.batch.as_ref().expect("a batch was just taken");
            while self.row < batch.len {
                let row = self.row;
                self.row += 1;
                if batch.selection.is_active(row, batch.len) {
                    return decode_row(&mut self.decoder, batch, row).map(Some);
                }
            }
            self.batch = None;
        }
    }

    fn close(&self) {
        self.source.close();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::write_json_record;
    use proptest::strategy::Strategy;

    fn oracle_serialize(line: &str) -> Vec<u8> {
        let mut dec = record_decoder();
        let rec = decode_line(&mut dec, line).expect("oracle decode");
        let mut out = Vec::new();
        write_json_record(&mut out, &rec).expect("oracle write");
        out
    }

    #[test]
    fn canonical_json_bytes_accepts_clean_lines_and_matches_oracle_byte_for_byte() {
        let clean_cases = [
            "{}",
            "{}\n",
            "  {}\r\n",
            r#"{"a":1,"b":"hello","c":true,"d":false,"e":null}"#,
            r#"{"ts":"2026-12-05T00:00:00Z","svc":"auth","status":500,"latency":0.008035}"#,
            r#"{"min":-9223372036854775808,"max":9223372036854775807,"zero":0,"fzero":0.0,"nfzero":-0.0}"#,
            r#"{"esc":"a\"b\\c\bd\fe\nf\rg\th","utf8":"日本語🚀é"}"#,
            r#"{"nested":{"x":[1,2.5,{"y":"ok","z":[]}]},"empty":{}}"#,
            r#"{"big":1e+25,"small":1e-10,"neg":-123.456}"#,
        ];
        for line in clean_cases {
            let expected = oracle_serialize(line);
            let expected_str = std::str::from_utf8(&expected).unwrap();
            let actual = canonical_json_bytes(line)
                .unwrap_or_else(|| panic!("expected canonical fast path for `{line}` (oracle wrote `{expected_str}`)"));
            assert_eq!(actual, expected.as_slice(), "mismatch for `{line}`");
        }
    }

    #[test]
    fn canonical_json_bytes_rejects_non_canonical_lines_for_safe_fallback() {
        let non_canonical = [
            // Whitespace inside object/array
            r#"{"a": 1}"#,
            r#"{ "a":1}"#,
            r#"{"a":1, "b":2}"#,
            r#"{"a":[1, 2]}"#,
            // Duplicate keys (root and nested)
            r#"{"a":1,"a":2}"#,
            r#"{"a":1,"b":2,"a":3}"#,
            r#"{"x":{"k":1,"k":2}}"#,
            // Escapes serde_json re-encodes
            r#"{"url":"https:\/\/example.com"}"#,
            r#"{"ch":"\u0041"}"#,
            r#"{"emoji":"\uD83D\uDE80"}"#,
            // Negative zero integer (decodes to -0.0)
            r#"{"x":-0}"#,
            // Non-canonical float spellings
            r#"{"x":1.00}"#,
            r#"{"x":0.10}"#,
            r#"{"x":1e2}"#,
            r#"{"x":1e25}"#,
            r#"{"x":1E2}"#,
            r#"{"x":1e+2}"#,
            r#"{"x":0.000001}"#,
            r#"{"x":1.2345678901234567890123}"#,
        ];
        for line in non_canonical {
            assert!(
                canonical_json_bytes(line).is_none(),
                "must fall back for non-canonical line `{line}`"
            );
            // Sanity: oracle still decodes cleanly
            let _ = oracle_serialize(line);
        }
    }

    #[test]
    fn canonical_json_bytes_rejects_invalid_json_and_overflows() {
        let invalid = [
            "",
            "[]",
            "123",
            r#"{"a":1} trailing"#,
            r#"{"a":01}"#,
            r#"{"a":9223372036854775808}"#,
            r#"{"a":-9223372036854775809}"#,
            r#"{"a":1e309}"#,
            "{\"a\":\"bad\x01ctrl\"}",
            r#"{"a":1,}"#,
        ];
        for line in invalid {
            assert!(
                canonical_json_bytes(line).is_none(),
                "must never accept invalid line `{line}`"
            );
        }
    }

    proptest::proptest! {
        #[test]
        fn canonical_json_bytes_always_matches_oracle_on_generated_objects(
            entries in proptest::collection::vec(
                (
                    proptest::sample::select(vec!["a", "b", "c", "k\"1", "s\\2", "雪", ""]),
                    proptest::prop_oneof![
                        proptest::prelude::any::<i64>().prop_map(|n| n.to_string()),
                        proptest::num::f64::NORMAL.prop_map(|f| serde_json::to_string(&f).unwrap()),
                        proptest::num::f64::SUBNORMAL.prop_map(|f| serde_json::to_string(&f).unwrap()),
                        proptest::sample::select(vec![
                            "0.0".to_string(),
                            "-0.0".to_string(),
                            "-0".to_string(),
                            "1.00".to_string(),
                            "1e2".to_string(),
                            "1e+25".to_string(),
                            "1e-10".to_string(),
                            "9223372036854775807".to_string(),
                            "-9223372036854775808".to_string(),
                            "9223372036854775808".to_string(),
                            "true".to_string(),
                            "false".to_string(),
                            "null".to_string(),
                            r#""plain""#.to_string(),
                            r#""a\"b\\c\nd\te""#.to_string(),
                            r#""https:\/\/example.com""#.to_string(),
                            r#""\u0041""#.to_string(),
                            r#"{"nested":[1,2.5,null]}"#.to_string(),
                            r#"[]"#.to_string(),
                            r#"{}"#.to_string(),
                        ]),
                        "[ -~\\n\\r\\t\\\\\"雪]{0,16}".prop_map(|s| serde_json::to_string(&s).unwrap()),
                    ],
                ),
                0..10
            ),
            pad_ws in proptest::prelude::any::<bool>(),
            inner_space in proptest::prelude::any::<bool>(),
        ) {
            let sep = if inner_space { ", " } else { "," };
            let colon = if inner_space { ": " } else { ":" };
            let mut body = String::from("{");
            for (idx, (k, v)) in entries.iter().enumerate() {
                if idx > 0 {
                    body.push_str(sep);
                }
                body.push_str(&serde_json::to_string(k).unwrap());
                body.push_str(colon);
                body.push_str(v);
            }
            body.push('}');
            let line = if pad_ws {
                format!("  {body}\r\n")
            } else {
                body
            };

            if let Some(fast) = canonical_json_bytes(&line) {
                let expected = oracle_serialize(&line);
                proptest::prop_assert_eq!(fast, expected.as_slice());
            }
        }
    }
}
