//! A validating JSONL fast path with serde_json's exact semantics.
//!
//! [`parse_columns_fast`] and [`decode_fast`] scan one line directly, without
//! the serde visitor machinery. For every construct they accept they produce
//! exactly what the serde_json visitors in [`json_reader`](super::json_reader)
//! produce: the same number conversions bit for bit (the non-`float_roundtrip`
//! serde_json 1.0.150 algorithm is replicated below), the same duplicate-key
//! effects and field presence, the same unescaping, and full validation of
//! every value, including ignored ones. For everything else — anything
//! malformed, anything serde_json rejects (lone surrogates, control
//! characters, numbers out of range), and rare shapes this path does not
//! decode (nesting beyond [`MAX_FAST_DEPTH`]) — they return [`Bail`] without
//! deciding: the caller re-runs the whole line through the serde_json path,
//! which produces the authoritative result or error, message and position
//! included. The fast path never produces an error of its own.
//!
//! A bailed line may leave a prefix of its column writes behind. That is
//! sound: the serde_json re-run repeats exactly those writes (same key
//! resolution, same values, same order) before continuing, and a line that
//! fails altogether discards its batch.

use crate::common::types::{Value, Variables};
use crate::execution::field_analysis::JsonFieldProjection;
use crate::execution::json_column_builder::JsonColumnBuilder;
use crate::execution::json_reader::{KeyResolver, insert_preserving_order, parse_value_slice};
use ordered_float::OrderedFloat;
use std::borrow::Cow;
use std::sync::LazyLock;

/// The fast path refuses to decide this line; the serde_json path must run it.
pub(crate) struct Bail;

type Fast<T> = Result<T, Bail>;

/// Containers the fast path will enter before bailing. serde_json's recursion
/// limit is 128 from the root; staying well inside it keeps every fast-path
/// acceptance inside serde_json's accepted region, and the sub-parses of
/// deeper wanted values (fresh deserializers with the full budget) can never
/// accept what the whole-line parse would reject.
const MAX_FAST_DEPTH: usize = 100;

/// `1e0..=1e308`, exactly serde_json's `POW10` table: `str::parse` rounds
/// decimal literals the same way the compiler rounds serde_json's constants.
static POW10: LazyLock<[f64; 309]> = LazyLock::new(|| {
    let mut table = [0.0; 309];
    for (exponent, entry) in table.iter_mut().enumerate() {
        *entry = format!("1e{exponent}").parse().expect("powers of ten parse");
    }
    table
});

/// A number as serde_json's parser hands it to a visitor.
enum Number {
    PosInt(u64),
    NegInt(i64),
    Float(f64),
}

impl Number {
    /// The conversion `ValueSeed` applies: `visit_u64`/`visit_i64` funnel into
    /// Int32 and overflow to `as f64 as f32`; `visit_f64` casts to f32.
    fn into_value(self) -> Value {
        match self {
            Number::PosInt(value) => match i32::try_from(value) {
                Ok(value) => Value::Int(value),
                Err(_) => Value::Float(OrderedFloat(value as f64 as f32)),
            },
            Number::NegInt(value) => match i32::try_from(value) {
                Ok(value) => Value::Int(value),
                Err(_) => Value::Float(OrderedFloat(value as f64 as f32)),
            },
            Number::Float(value) => Value::Float(OrderedFloat(value as f32)),
        }
    }

    /// The same conversion through `ColumnValueSeed` into column storage.
    fn put(self, column: &mut JsonColumnBuilder) {
        match self {
            Number::PosInt(value) => match i32::try_from(value) {
                Ok(value) => column.put_int(value),
                Err(_) => column.put_float(value as f64 as f32),
            },
            Number::NegInt(value) => match i32::try_from(value) {
                Ok(value) => column.put_int(value),
                Err(_) => column.put_float(value as f64 as f32),
            },
            Number::Float(value) => column.put_float(value as f32),
        }
    }
}

/// Where [`Scanner::parse_string`] left the decoded text.
#[derive(Clone, Copy)]
enum Text {
    /// No escapes: the content is the input span.
    Span(usize, usize),
    /// Escapes were decoded into the scratch buffer.
    Scratch,
}

fn resolve_text<'a>(input: &'a str, scratch: &'a str, text: Text) -> &'a str {
    match text {
        Text::Span(start, end) => &input[start..end],
        Text::Scratch => scratch,
    }
}

const ONES: u64 = u64::from_le_bytes([1; 8]);
const HIGH: u64 = ONES * 0x80;
const QUOTES: u64 = ONES * (b'"' as u64);
const BACKSLASHES: u64 = ONES * (b'\\' as u64);
const SPACES: u64 = ONES * 0x20;

/// The first position at or after `pos` holding `"`, `\` or a control byte.
/// Word-at-a-time; a borrow can only flag a byte after a genuinely special
/// one, so the lowest flagged byte is always genuine.
fn find_special(bytes: &[u8], mut pos: usize) -> Option<usize> {
    while let Some(chunk) = bytes.get(pos..pos + 8) {
        let word = u64::from_le_bytes(chunk.try_into().expect("eight bytes"));
        let quote = word ^ QUOTES;
        let backslash = word ^ BACKSLASHES;
        let special = ((quote.wrapping_sub(ONES) & !quote)
            | (backslash.wrapping_sub(ONES) & !backslash)
            | (word.wrapping_sub(SPACES) & !word))
            & HIGH;
        if special != 0 {
            return Some(pos + (special.trailing_zeros() / 8) as usize);
        }
        pos += 8;
    }
    bytes[pos.min(bytes.len())..]
        .iter()
        .position(|&byte| byte == b'"' || byte == b'\\' || byte < 0x20)
        .map(|offset| pos + offset)
}

struct Scanner<'a> {
    input: &'a str,
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Scanner<'a> {
    fn new(input: &'a str) -> Self {
        Self {
            input,
            bytes: input.as_bytes(),
            pos: 0,
        }
    }

    #[inline]
    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    #[inline]
    fn next_byte(&mut self) -> Fast<u8> {
        let byte = *self.bytes.get(self.pos).ok_or(Bail)?;
        self.pos += 1;
        Ok(byte)
    }

    #[inline]
    fn skip_ws(&mut self) {
        while matches!(self.peek(), Some(b' ' | b'\t' | b'\n' | b'\r')) {
            self.pos += 1;
        }
    }

    #[inline]
    fn expect(&mut self, byte: u8) -> Fast<()> {
        if self.peek() == Some(byte) {
            self.pos += 1;
            Ok(())
        } else {
            Err(Bail)
        }
    }

    /// `true`, `false` or `null`, starting at its first byte.
    #[inline]
    fn expect_ident(&mut self, ident: &'static [u8]) -> Fast<()> {
        if self.bytes.get(self.pos..self.pos + ident.len()) == Some(ident) {
            self.pos += ident.len();
            Ok(())
        } else {
            Err(Bail)
        }
    }

    /// A string literal, with the cursor on its opening quote. Validates and
    /// decodes exactly as serde_json does: control bytes, invalid escapes and
    /// unpaired surrogates all bail. Escaped content lands in `scratch`.
    fn parse_string(&mut self, scratch: &mut String) -> Fast<Text> {
        self.pos += 1;
        let start = self.pos;
        let special = find_special(self.bytes, self.pos).ok_or(Bail)?;
        self.pos = special;
        match self.bytes[special] {
            b'"' => {
                self.pos += 1;
                return Ok(Text::Span(start, special));
            }
            b'\\' => {}
            _ => return Err(Bail),
        }
        scratch.clear();
        scratch.push_str(&self.input[start..special]);
        loop {
            self.parse_escape_into(scratch)?;
            let chunk = self.pos;
            let special = find_special(self.bytes, self.pos).ok_or(Bail)?;
            self.pos = special;
            scratch.push_str(&self.input[chunk..special]);
            match self.bytes[special] {
                b'"' => {
                    self.pos += 1;
                    return Ok(Text::Scratch);
                }
                b'\\' => {}
                _ => return Err(Bail),
            }
        }
    }

    /// One escape sequence, with the cursor on the backslash. The decoded
    /// character set and the strict surrogate pairing mirror serde_json's
    /// `parse_escape` with `validate` set.
    #[cold]
    fn parse_escape_into(&mut self, scratch: &mut String) -> Fast<()> {
        self.pos += 1;
        match self.next_byte()? {
            b'"' => scratch.push('"'),
            b'\\' => scratch.push('\\'),
            b'/' => scratch.push('/'),
            b'b' => scratch.push('\u{8}'),
            b'f' => scratch.push('\u{c}'),
            b'n' => scratch.push('\n'),
            b'r' => scratch.push('\r'),
            b't' => scratch.push('\t'),
            b'u' => {
                let lead = self.hex4()?;
                if (0xDC00..=0xDFFF).contains(&lead) {
                    return Err(Bail);
                }
                if (0xD800..=0xDBFF).contains(&lead) {
                    if self.next_byte()? != b'\\' || self.next_byte()? != b'u' {
                        return Err(Bail);
                    }
                    let trail = self.hex4()?;
                    if !(0xDC00..=0xDFFF).contains(&trail) {
                        return Err(Bail);
                    }
                    let code = 0x1_0000 + (((u32::from(lead) - 0xD800) << 10) | (u32::from(trail) - 0xDC00));
                    scratch.push(char::from_u32(code).expect("paired surrogates form a scalar value"));
                } else {
                    scratch.push(char::from_u32(u32::from(lead)).expect("a non-surrogate BMP code point is a char"));
                }
            }
            _ => return Err(Bail),
        }
        Ok(())
    }

    fn hex4(&mut self) -> Fast<u16> {
        let mut value = 0u16;
        for _ in 0..4 {
            let digit = match self.next_byte()? {
                byte @ b'0'..=b'9' => byte - b'0',
                byte @ b'a'..=b'f' => byte - b'a' + 10,
                byte @ b'A'..=b'F' => byte - b'A' + 10,
                _ => return Err(Bail),
            };
            value = (value << 4) | u16::from(digit);
        }
        Ok(value)
    }

    /// serde_json's `parse_integer`/`parse_number`, with the cursor on `-` or
    /// the first digit. Bails exactly where serde_json errors.
    fn parse_number(&mut self) -> Fast<Number> {
        let positive = if self.peek() == Some(b'-') {
            self.pos += 1;
            false
        } else {
            true
        };
        let mut significand = match self.next_byte()? {
            b'0' => {
                if matches!(self.peek(), Some(b'0'..=b'9')) {
                    return Err(Bail);
                }
                0u64
            }
            byte @ b'1'..=b'9' => u64::from(byte - b'0'),
            _ => return Err(Bail),
        };
        if significand != 0 {
            while let Some(byte @ b'0'..=b'9') = self.peek() {
                let digit = u64::from(byte - b'0');
                if significand >= u64::MAX / 10 && (significand > u64::MAX / 10 || digit > u64::MAX % 10) {
                    return self.parse_long_integer(positive, significand).map(Number::Float);
                }
                self.pos += 1;
                significand = significand * 10 + digit;
            }
        }
        match self.peek() {
            Some(b'.') => self.parse_decimal(positive, significand, 0).map(Number::Float),
            Some(b'e' | b'E') => self.parse_exponent(positive, significand, 0).map(Number::Float),
            _ => {
                if positive {
                    Ok(Number::PosInt(significand))
                } else {
                    let neg = (significand as i64).wrapping_neg();
                    // Underflow and -0 become floats, as in serde_json.
                    if neg >= 0 {
                        Ok(Number::Float(-(significand as f64)))
                    } else {
                        Ok(Number::NegInt(neg))
                    }
                }
            }
        }
    }

    /// Integral digits past u64: count them into the exponent, digits ignored,
    /// as serde_json's non-roundtrip `parse_long_integer` does.
    #[cold]
    fn parse_long_integer(&mut self, positive: bool, significand: u64) -> Fast<f64> {
        let mut exponent = 0i64;
        loop {
            match self.peek() {
                Some(b'0'..=b'9') => {
                    self.pos += 1;
                    exponent += 1;
                }
                Some(b'.') => return self.parse_decimal(positive, significand, exponent),
                Some(b'e' | b'E') => return self.parse_exponent(positive, significand, exponent),
                _ => return Self::f64_from_parts(positive, significand, exponent),
            }
        }
    }

    /// serde_json's `parse_decimal`, cursor on the `.`: fraction digits extend
    /// the significand until it would overflow, further digits are dropped and
    /// only counted; at least one digit must follow the point.
    fn parse_decimal(&mut self, positive: bool, mut significand: u64, exponent_before: i64) -> Fast<f64> {
        self.pos += 1;
        let mut exponent_after = 0i64;
        while let Some(byte @ b'0'..=b'9') = self.peek() {
            let digit = u64::from(byte - b'0');
            if significand >= u64::MAX / 10 && (significand > u64::MAX / 10 || digit > u64::MAX % 10) {
                // parse_decimal_overflow: ignore all further digits.
                while let Some(b'0'..=b'9') = self.peek() {
                    self.pos += 1;
                }
                let exponent = exponent_before + exponent_after;
                return match self.peek() {
                    Some(b'e' | b'E') => self.parse_exponent(positive, significand, exponent),
                    _ => Self::f64_from_parts(positive, significand, exponent),
                };
            }
            self.pos += 1;
            significand = significand * 10 + digit;
            exponent_after -= 1;
        }
        if exponent_after == 0 {
            return Err(Bail);
        }
        let exponent = exponent_before + exponent_after;
        match self.peek() {
            Some(b'e' | b'E') => self.parse_exponent(positive, significand, exponent),
            _ => Self::f64_from_parts(positive, significand, exponent),
        }
    }

    /// serde_json's `parse_exponent`, cursor on the `e`: explicit exponents
    /// accumulate in i32 and overflow to an error for a non-zero significand
    /// with a positive exponent, otherwise to ±0.0; the final exponent
    /// saturates when the starting exponent is added.
    fn parse_exponent(&mut self, positive: bool, significand: u64, starting_exp: i64) -> Fast<f64> {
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
        let mut exp = match self.next_byte()? {
            byte @ b'0'..=b'9' => i32::from(byte - b'0'),
            _ => return Err(Bail),
        };
        while let Some(byte @ b'0'..=b'9') = self.peek() {
            self.pos += 1;
            let digit = i32::from(byte - b'0');
            if exp >= i32::MAX / 10 && (exp > i32::MAX / 10 || digit > i32::MAX % 10) {
                // parse_exponent_overflow: error instead of infinity.
                if significand != 0 && positive_exp {
                    return Err(Bail);
                }
                while let Some(b'0'..=b'9') = self.peek() {
                    self.pos += 1;
                }
                return Ok(if positive { 0.0 } else { -0.0 });
            }
            exp = exp * 10 + digit;
        }
        let starting_exp = i32::try_from(starting_exp).map_err(|_| Bail)?;
        let final_exp = if positive_exp {
            starting_exp.saturating_add(exp)
        } else {
            starting_exp.saturating_sub(exp)
        };
        Self::f64_from_parts(positive, significand, i64::from(final_exp))
    }

    /// serde_json's non-roundtrip `f64_from_parts`: one multiply or divide by
    /// a power of ten from the table, shrinking oversized negative exponents
    /// through 1e308; out of range bails where serde_json errors.
    fn f64_from_parts(positive: bool, significand: u64, exponent: i64) -> Fast<f64> {
        let mut exponent = i32::try_from(exponent).map_err(|_| Bail)?;
        let pow10: &[f64; 309] = &POW10;
        let mut f = significand as f64;
        loop {
            match pow10.get(exponent.wrapping_abs() as usize) {
                Some(&pow) => {
                    if exponent >= 0 {
                        f *= pow;
                        if f.is_infinite() {
                            return Err(Bail);
                        }
                    } else {
                        f /= pow;
                    }
                    break;
                }
                None => {
                    if f == 0.0 {
                        break;
                    }
                    if exponent >= 0 {
                        return Err(Bail);
                    }
                    f /= 1e308;
                    exponent += 308;
                }
            }
        }
        Ok(if positive { f } else { -f })
    }

    /// Validates and consumes one value without materializing it, applying the
    /// same checks full decoding would: string escapes and control characters,
    /// number range, object keys, and the container grammar. `depth` counts
    /// the containers already open.
    fn skip_value(&mut self, scratch: &mut String, depth: usize) -> Fast<()> {
        match self.peek().ok_or(Bail)? {
            b'"' => self.parse_string(scratch).map(|_| ()),
            b'-' | b'0'..=b'9' => self.parse_number().map(|_| ()),
            b't' => self.expect_ident(b"true"),
            b'f' => self.expect_ident(b"false"),
            b'n' => self.expect_ident(b"null"),
            b'[' => {
                if depth >= MAX_FAST_DEPTH {
                    return Err(Bail);
                }
                self.pos += 1;
                self.skip_ws();
                if self.peek() == Some(b']') {
                    self.pos += 1;
                    return Ok(());
                }
                loop {
                    self.skip_value(scratch, depth + 1)?;
                    self.skip_ws();
                    match self.next_byte()? {
                        b',' => self.skip_ws(),
                        b']' => return Ok(()),
                        _ => return Err(Bail),
                    }
                }
            }
            b'{' => {
                if depth >= MAX_FAST_DEPTH {
                    return Err(Bail);
                }
                self.pos += 1;
                self.skip_ws();
                if self.peek() == Some(b'}') {
                    self.pos += 1;
                    return Ok(());
                }
                loop {
                    if self.peek() != Some(b'"') {
                        return Err(Bail);
                    }
                    self.parse_string(scratch)?;
                    self.skip_ws();
                    self.expect(b':')?;
                    self.skip_ws();
                    self.skip_value(scratch, depth + 1)?;
                    self.skip_ws();
                    match self.next_byte()? {
                        b',' => self.skip_ws(),
                        b'}' => return Ok(()),
                        _ => return Err(Bail),
                    }
                }
            }
            _ => Err(Bail),
        }
    }

    /// A wanted root value, written straight into its column as the serde_json
    /// path's `ColumnValueSeed` would write it. Nested values are validated by
    /// the skipper, then decoded by the existing serde_json seeds over exactly
    /// their extent, so dynamic values stay identical.
    fn parse_value_into_column(
        &mut self,
        column: &mut JsonColumnBuilder,
        projection: Option<&JsonFieldProjection>,
        scratch: &mut String,
    ) -> Fast<()> {
        match self.peek().ok_or(Bail)? {
            b'"' => {
                let text = self.parse_string(scratch)?;
                column.put_str(resolve_text(self.input, scratch, text));
            }
            b'-' | b'0'..=b'9' => self.parse_number()?.put(column),
            b't' => {
                self.expect_ident(b"true")?;
                column.put_bool(true);
            }
            b'f' => {
                self.expect_ident(b"false")?;
                column.put_bool(false);
            }
            b'n' => {
                self.expect_ident(b"null")?;
                column.put_null();
            }
            b'{' | b'[' => {
                let start = self.pos;
                self.skip_value(scratch, 1)?;
                let value = parse_value_slice(&self.input[start..self.pos], projection).map_err(|_| Bail)?;
                column.put_value(value);
            }
            _ => return Err(Bail),
        }
        Ok(())
    }

    /// A wanted root value as the row path's `ValueSeed` would materialize it.
    fn parse_value(&mut self, projection: Option<&JsonFieldProjection>, scratch: &mut String) -> Fast<Value> {
        Ok(match self.peek().ok_or(Bail)? {
            b'"' => {
                let text = self.parse_string(scratch)?;
                Value::String(resolve_text(self.input, scratch, text).into())
            }
            b'-' | b'0'..=b'9' => self.parse_number()?.into_value(),
            b't' => {
                self.expect_ident(b"true")?;
                Value::Boolean(true)
            }
            b'f' => {
                self.expect_ident(b"false")?;
                Value::Boolean(false)
            }
            b'n' => {
                self.expect_ident(b"null")?;
                Value::Null
            }
            b'{' | b'[' => {
                let start = self.pos;
                self.skip_value(scratch, 1)?;
                parse_value_slice(&self.input[start..self.pos], projection).map_err(|_| Bail)?
            }
            _ => return Err(Bail),
        })
    }

    /// After the root object: only whitespace may remain, or the serde_json
    /// path must report the trailing characters.
    fn finish(&mut self) -> Fast<()> {
        self.skip_ws();
        if self.pos == self.bytes.len() {
            Ok(())
        } else {
            Err(Bail)
        }
    }
}

/// The fast path of [`parse_projected_columns`]
/// (`super::json_reader::parse_projected_columns`): `begin_row` has run, and a
/// `Bail` hands the whole line to the serde_json path.
pub(crate) fn parse_columns_fast(
    line: &str,
    keys: &mut KeyResolver,
    columns: &mut [JsonColumnBuilder],
    projection: Option<&[JsonFieldProjection]>,
) -> Fast<()> {
    let mut scanner = Scanner::new(line);
    let mut scratch = String::new();
    scanner.skip_ws();
    scanner.expect(b'{')?;
    scanner.skip_ws();
    if scanner.peek() == Some(b'}') {
        scanner.pos += 1;
        return scanner.finish();
    }
    let mut position = 0;
    loop {
        if scanner.peek() != Some(b'"') {
            return Err(Bail);
        }
        let key = scanner.parse_string(&mut scratch)?;
        let index = keys.resolve(position, resolve_text(scanner.input, &scratch, key));
        position += 1;
        scanner.skip_ws();
        scanner.expect(b':')?;
        scanner.skip_ws();
        match index {
            Some(index) => {
                let field = projection.and_then(|fields| fields.get(index));
                scanner.parse_value_into_column(&mut columns[index], field, &mut scratch)?;
            }
            None => scanner.skip_value(&mut scratch, 1)?,
        }
        scanner.skip_ws();
        match scanner.next_byte()? {
            b',' => scanner.skip_ws(),
            b'}' => break,
            _ => return Err(Bail),
        }
    }
    scanner.finish()
}

/// The fast path of [`RecordDecoder::decode`]
/// (`super::json_reader::RecordDecoder`): resolved root fields only, with the
/// same retained keys, duplicate-key replacement and value materialization.
pub(crate) fn decode_fast(line: &str, keys: &mut KeyResolver, fields: &[JsonFieldProjection]) -> Fast<Variables> {
    let mut scanner = Scanner::new(line);
    let mut scratch = String::new();
    let mut variables = Variables::new();
    scanner.skip_ws();
    scanner.expect(b'{')?;
    scanner.skip_ws();
    if scanner.peek() == Some(b'}') {
        scanner.pos += 1;
        scanner.finish()?;
        return Ok(variables);
    }
    let mut position = 0;
    loop {
        if scanner.peek() != Some(b'"') {
            return Err(Bail);
        }
        let key = scanner.parse_string(&mut scratch)?;
        let field = keys.resolve(position, resolve_text(scanner.input, &scratch, key));
        position += 1;
        // A retained key is owned (or borrowed from the line) before the value
        // parse reuses the scratch buffer, as the serde_json path does.
        let key: Option<Cow<'_, str>> = field.map(|_| match key {
            Text::Span(start, end) => Cow::Borrowed(&line[start..end]),
            Text::Scratch => Cow::Owned(scratch.clone()),
        });
        scanner.skip_ws();
        scanner.expect(b':')?;
        scanner.skip_ws();
        match field {
            Some(field) => {
                let value = scanner.parse_value(Some(&fields[field]), &mut scratch)?;
                insert_preserving_order(&mut variables, key.expect("retained key"), value);
            }
            None => scanner.skip_value(&mut scratch, 1)?,
        }
        scanner.skip_ws();
        match scanner.next_byte()? {
            b',' => scanner.skip_ws(),
            b'}' => break,
            _ => return Err(Bail),
        }
    }
    scanner.finish()?;
    Ok(variables)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution::batch::BatchToRowAdapter;

    /// The guard that the fast path actually engages: every correctness test
    /// would still pass if everything bailed to serde_json, but typical log
    /// lines must be handled here.
    #[test]
    fn fast_path_decodes_typical_log_lines_without_bailing() {
        let lines = [
            r#"{"timestamp":"2026-07-11T00:00:00.000Z","request_id":"req-000000000000","method":"DELETE","path":"/api/v1/resource/711","status_code":502,"latency":3.2087,"bytes":570537,"user_agent":"Mozilla/5.0 Firefox/126.0","region":"us-east-1"}"#,
            "{\"status_code\":200,\"latency\":0.5,\"path\":\"/\"}\n",
            r#"{"path":"with \"quotes\" and \u00e9scapes","status_code":-1,"latency":1e-3}"#,
            r#"{"status_code":null,"nested":{"deep":[1,2,{"k":"v"}]},"latency":3}"#,
            r#"{"path":{"deep":[1,"two"]},"latency":[0.5,null]}"#,
            "{}",
            " {\"status_code\":0} \r\n",
        ];
        let mut keys = KeyResolver::new(&["status_code", "latency", "path"]);
        for line in lines {
            let mut columns: Vec<_> = (0..3).map(|_| JsonColumnBuilder::new()).collect();
            for column in &mut columns {
                column.begin_row();
            }
            assert!(
                parse_columns_fast(line, &mut keys, &mut columns, None).is_ok(),
                "column fast path must handle: {line:?}"
            );
        }
        let mut keys = KeyResolver::new::<&str>(&[]);
        for line in lines {
            assert!(
                parse_columns_fast(line, &mut keys, &mut [], None).is_ok(),
                "zero-column fast path must handle: {line:?}"
            );
        }
    }

    #[test]
    fn fast_path_bails_rather_than_deciding_hard_cases() {
        let deep = format!("{{\"a\":{}0{}}}", "[".repeat(120), "]".repeat(120));
        let lines = [
            "null",
            "[]",
            "",
            "{\"a\":1,}",
            "{\"a\":01}",
            "{\"a\":1e309}",
            "{\"a\":\"\\uD800\"}",
            "{\"a\":\"\u{1}\"}",
            "{\"a\":1}x",
            "{\"a\":1}{}",
            "{\"a\":tru}",
            "{\"a\"=1}",
            "{\"a\":1",
            deep.as_str(),
        ];
        for line in lines {
            let mut keys = KeyResolver::new(&["a"]);
            let mut columns = [JsonColumnBuilder::new()];
            columns[0].begin_row();
            assert!(
                parse_columns_fast(line, &mut keys, &mut columns, None).is_err(),
                "column fast path must bail on: {line:?}"
            );
            let mut keys = KeyResolver::new(&["a"]);
            assert!(
                decode_fast(line, &mut keys, &[JsonFieldProjection::All]).is_err(),
                "row fast path must bail on: {line:?}"
            );
        }
    }

    #[test]
    fn pow10_matches_serde_json_literals() {
        assert_eq!(POW10.len(), 309);
        assert_eq!(POW10[0], 1e0);
        assert_eq!(POW10[22], 1e22);
        assert_eq!(POW10[100].to_bits(), 1e100_f64.to_bits());
        assert_eq!(POW10[308].to_bits(), 1e308_f64.to_bits());
    }

    /// Spot checks of the replicated conversion; the json_reader test module
    /// pins the full battery against serde_json itself.
    #[test]
    fn fast_number_conversions_match_the_documented_mapping() {
        let mut keys = KeyResolver::new(&["a"]);
        for (text, expected) in [
            ("0", Value::Int(0)),
            ("-0", Value::Float(OrderedFloat(-0.0))),
            ("2147483647", Value::Int(i32::MAX)),
            ("2147483648", Value::Float(OrderedFloat(2147483648.0))),
            ("-2147483648", Value::Int(i32::MIN)),
            (
                "18446744073709551615",
                Value::Float(OrderedFloat(u64::MAX as f64 as f32)),
            ),
            ("3.2087", Value::Float(OrderedFloat(3.2087))),
            ("1e-400", Value::Float(OrderedFloat(0.0))),
        ] {
            let line = format!("{{\"a\":{text}}}");
            let mut columns = [JsonColumnBuilder::new()];
            columns[0].begin_row();
            assert!(
                parse_columns_fast(&line, &mut keys, &mut columns, None).is_ok(),
                "{text}"
            );
            let [column] = columns;
            let actual = BatchToRowAdapter::extract_value(&column.finish(false), 0);
            match (&actual, &expected) {
                (Value::Float(actual), Value::Float(expected)) => {
                    assert_eq!(actual.0.to_bits(), expected.0.to_bits(), "{text}");
                }
                _ => assert_eq!(actual, expected, "{text}"),
            }
        }
    }
}
