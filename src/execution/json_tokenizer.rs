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

const ONES: u64 = u64::from_le_bytes([1; 8]);
const HIGH: u64 = ONES * 0x80;
const QUOTES: u64 = ONES * (b'"' as u64);
const BACKSLASHES: u64 = ONES * (b'\\' as u64);
const SPACES: u64 = ONES * 0x20;

/// The first position at or after `pos` holding `"`, `\` or a control byte,
/// and whether a byte with its high bit set was scanned on the way — true is
/// conservative (the stop byte's word counts in full), false is exact: the
/// span up to the stop is then pure ASCII, so it is valid UTF-8 without
/// looking again. Word-at-a-time; a borrow can only flag a byte after a
/// genuinely special one, so the lowest flagged byte is always genuine.
fn find_special(bytes: &[u8], mut pos: usize) -> (Option<usize>, bool) {
    let mut seen = 0u64;
    while let Some(chunk) = bytes.get(pos..pos + 8) {
        let word = u64::from_le_bytes(chunk.try_into().expect("eight bytes"));
        let quote = word ^ QUOTES;
        let backslash = word ^ BACKSLASHES;
        let special = ((quote.wrapping_sub(ONES) & !quote)
            | (backslash.wrapping_sub(ONES) & !backslash)
            | (word.wrapping_sub(SPACES) & !word))
            & HIGH;
        seen |= word;
        if special != 0 {
            return (Some(pos + (special.trailing_zeros() / 8) as usize), seen & HIGH != 0);
        }
        pos += 8;
    }
    let mut high = seen & HIGH != 0;
    for (offset, &byte) in bytes[pos.min(bytes.len())..].iter().enumerate() {
        if byte == b'"' || byte == b'\\' || byte < 0x20 {
            return (Some(pos + offset), high);
        }
        high |= byte >= 0x80;
    }
    (None, high)
}

/// `WINDOW` selects the input contract. `false`: one complete line, already
/// valid UTF-8 (framing produced it from a `&str`). `true`: a raw reader
/// window that starts at a line boundary and holds the line and whatever
/// follows it, not yet split or validated — the scanner then never treats a
/// newline as whitespace (crossing one would merge lines that `read_line`
/// parses separately), must end the line at its newline, and validates the
/// UTF-8 that line framing would otherwise have validated.
struct Scanner<'a, const WINDOW: bool> {
    bytes: &'a [u8],
    pos: usize,
    /// Whether the last [`Text::Span`] from [`Scanner::parse_string`] is pure
    /// ASCII, straight from the string scan. Only fresh for the span that
    /// call returned: [`Scanner::validate_text`] must run before the next
    /// `parse_string`.
    span_ascii: bool,
}

impl<'a, const WINDOW: bool> Scanner<'a, WINDOW> {
    fn new(bytes: &'a [u8]) -> Self {
        Self {
            bytes,
            pos: 0,
            span_ascii: false,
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
        while let Some(byte) = self.peek() {
            match byte {
                b' ' | b'\t' | b'\r' => {}
                b'\n' if !WINDOW => {}
                _ => break,
            }
            self.pos += 1;
        }
    }

    /// The UTF-8 text of `bytes[start..end]`. For a complete line this always
    /// succeeds; for a window it is the validation `read_line` performed on
    /// the whole line, applied to exactly the spans string scanning finds.
    #[inline]
    fn str_span(&self, start: usize, end: usize) -> Fast<&'a str> {
        std::str::from_utf8(&self.bytes[start..end]).map_err(|_| Bail)
    }

    /// Validates a string the caller will not resolve into UTF-8 text (an
    /// ignored value, an ignored object key, or a root key compared as
    /// bytes), so that an accepted window line is valid UTF-8 in full,
    /// exactly as `read_line` required. Must run right after the
    /// `parse_string` that produced `text`: a span its scan saw as pure
    /// ASCII needs no second look.
    #[inline]
    fn validate_text(&self, text: Text) -> Fast<()> {
        if WINDOW && !self.span_ascii {
            if let Text::Span(start, end) = text {
                self.str_span(start, end)?;
            }
        }
        Ok(())
    }

    /// A span's text while `span_ascii` is fresh for it: pure-ASCII spans
    /// convert without being read again, everything else takes the checked
    /// conversion. Only for the span the last `parse_string` returned.
    #[inline]
    fn trusted_span(&self, start: usize, end: usize) -> Fast<&'a str> {
        if self.span_ascii {
            let span = &self.bytes[start..end];
            debug_assert!(span.is_ascii());
            // SAFETY: `span_ascii` was set by the `parse_string` call that
            // produced exactly this span, from the string scan seeing every
            // scanned byte's high bit clear; an all-ASCII span is valid
            // UTF-8. `find_special`'s flag is tested exhaustively against a
            // byte-at-a-time model, and every test build re-checks the span
            // through the debug assertion above.
            Ok(unsafe { std::str::from_utf8_unchecked(span) })
        } else {
            self.str_span(start, end)
        }
    }

    /// The decoded text: the input span, or the scratch escapes landed in.
    /// Like [`Scanner::trusted_span`], only valid right after the
    /// `parse_string` that produced `text`.
    #[inline]
    fn resolve_text<'b>(&self, scratch: &'b str, text: Text) -> Fast<&'b str>
    where
        'a: 'b,
    {
        match text {
            Text::Span(start, end) => self.trusted_span(start, end),
            Text::Scratch => Ok(scratch),
        }
    }

    /// The decoded text as bytes, for the byte-compared root keys; the
    /// adjacent [`Scanner::validate_text`] call checks its UTF-8.
    #[inline]
    fn text_bytes<'b>(&self, scratch: &'b str, text: Text) -> &'b [u8]
    where
        'a: 'b,
    {
        match text {
            Text::Span(start, end) => &self.bytes[start..end],
            Text::Scratch => scratch.as_bytes(),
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
        let (special, high) = find_special(self.bytes, self.pos);
        let special = special.ok_or(Bail)?;
        self.pos = special;
        match self.bytes[special] {
            b'"' => {
                self.pos += 1;
                self.span_ascii = !high;
                return Ok(Text::Span(start, special));
            }
            b'\\' => {}
            _ => return Err(Bail),
        }
        scratch.clear();
        scratch.push_str(self.str_span(start, special)?);
        loop {
            self.parse_escape_into(scratch)?;
            let chunk = self.pos;
            let (special, _) = find_special(self.bytes, self.pos);
            let special = special.ok_or(Bail)?;
            self.pos = special;
            scratch.push_str(self.str_span(chunk, special)?);
            match self.bytes[special] {
                b'"' => {
                    self.pos += 1;
                    // Scratch text was validated chunk by chunk above.
                    self.span_ascii = false;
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
            b'"' => {
                let text = self.parse_string(scratch)?;
                self.validate_text(text)
            }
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
                    let key = self.parse_string(scratch)?;
                    self.validate_text(key)?;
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
                column.put_str(self.resolve_text(scratch, text)?);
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
                let value = parse_value_slice(self.str_span(start, self.pos)?, projection).map_err(|_| Bail)?;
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
                Value::String(self.resolve_text(scratch, text)?.into())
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
                parse_value_slice(self.str_span(start, self.pos)?, projection).map_err(|_| Bail)?
            }
            _ => return Err(Bail),
        })
    }

    /// After the root object. A complete line may hold only whitespace
    /// further, or the serde_json path must report the trailing characters;
    /// a window line must reach its newline, which is consumed. Returns the
    /// scan's end position.
    fn finish(&mut self) -> Fast<usize> {
        self.skip_ws();
        if WINDOW {
            self.expect(b'\n')?;
        } else if self.pos != self.bytes.len() {
            return Err(Bail);
        }
        Ok(self.pos)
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
    parse_columns_scan::<false>(line.as_bytes(), keys, columns, projection).map(|_| ())
}

/// The window fast path: scans the first line of `window` — raw bytes from
/// the reader, starting at a line boundary, not yet split or validated — and
/// returns the bytes the line took, its newline included. It accepts exactly
/// what [`parse_columns_fast`] accepts for the line `read_line` would frame
/// there, with the same column writes, validating the line's UTF-8 where
/// framing would have. On [`Bail`] it decides nothing and the caller frames
/// the line classically and re-parses it, repeating any column writes left
/// behind, so acceptance, values, errors and positions stay those of the
/// line-at-a-time path.
pub(crate) fn parse_columns_fast_window(
    window: &[u8],
    keys: &mut KeyResolver,
    columns: &mut [JsonColumnBuilder],
    projection: Option<&[JsonFieldProjection]>,
) -> Fast<usize> {
    parse_columns_scan::<true>(window, keys, columns, projection)
}

fn parse_columns_scan<const WINDOW: bool>(
    bytes: &[u8],
    keys: &mut KeyResolver,
    columns: &mut [JsonColumnBuilder],
    projection: Option<&[JsonFieldProjection]>,
) -> Fast<usize> {
    let mut scanner = Scanner::<WINDOW>::new(bytes);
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
        scanner.validate_text(key)?;
        let index = keys.resolve(position, scanner.text_bytes(&scratch, key));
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
    let mut scanner = Scanner::<false>::new(line.as_bytes());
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
        scanner.validate_text(key)?;
        let field = keys.resolve(position, scanner.text_bytes(&scratch, key));
        position += 1;
        // A retained key is owned (or borrowed from the line) before the value
        // parse reuses the scratch buffer, as the serde_json path does.
        let key: Option<Cow<'_, str>> = match (field, key) {
            (None, _) => None,
            (Some(_), Text::Span(start, end)) => Some(Cow::Borrowed(scanner.trusted_span(start, end)?)),
            (Some(_), Text::Scratch) => Some(Cow::Owned(scratch.clone())),
        };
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

    /// The scan the ASCII shortcut trusts, pinned byte for byte against a
    /// byte-at-a-time model: the first special byte's position, and a flag
    /// that is false only when every byte the scan read — including the rest
    /// of the stop byte's word — has its high bit clear. `trusted_span`'s
    /// soundness rests on exactly this guarantee.
    #[test]
    fn find_special_position_and_ascii_flag_match_a_byte_model() {
        use rand::{Rng, SeedableRng};
        let mut rng = rand::rngs::StdRng::seed_from_u64(0x66696e64);
        let interesting: &[u8] = &[
            0x00, 0x01, 0x1f, b' ', b'"', b'\\', b'/', b'0', b'a', 0x7f, 0x80, 0xc3, 0xe9, 0xff,
        ];
        for _ in 0..20_000 {
            let len = rng.gen_range(0..64);
            let bytes: Vec<u8> = (0..len)
                .map(|_| {
                    if rng.gen_bool(0.7) {
                        interesting[rng.gen_range(0..interesting.len())]
                    } else {
                        rng.r#gen()
                    }
                })
                .collect();
            for pos in 0..=len {
                let (special, high) = find_special(&bytes, pos);
                let expected = bytes[pos..]
                    .iter()
                    .position(|&byte| byte == b'"' || byte == b'\\' || byte < 0x20)
                    .map(|offset| pos + offset);
                assert_eq!(special, expected, "position in {bytes:?} from {pos}");
                let span_end = special.unwrap_or(bytes.len());
                if !high {
                    assert!(
                        bytes[pos..span_end].iter().all(|&byte| byte < 0x80),
                        "flag claimed ASCII for {bytes:?} in {pos}..{span_end}"
                    );
                }
                if bytes[pos..span_end].iter().any(|&byte| byte >= 0x80) {
                    assert!(high, "flag missed a high byte in {bytes:?} at {pos}..{span_end}");
                }
            }
        }
    }

    /// Window scans return one accepted line's extent, newline included, and
    /// leave every later line in the window untouched.
    #[test]
    fn window_fast_path_consumes_one_line_with_its_newline() {
        for (window, line_len, expected) in [
            (&b"{\"a\":1}\n{\"a\":2}\n"[..], 8, Value::Int(1)),
            (&b"{\"a\":1}\r\n{\"a\":2}\n"[..], 9, Value::Int(1)),
            (&b"  {\"a\":1} \t\r\n{\"a\":2}\n"[..], 13, Value::Int(1)),
            (&b"{}\n{\"a\":2}\n"[..], 3, Value::Missing),
            (&b"{\"a\":1}\nnot json at all"[..], 8, Value::Int(1)),
            (&b"{\"a\":1}\n\xff\xff\xff"[..], 8, Value::Int(1)),
            ("{\"a\":1,\"k\":\"é\"}\n{\"a\":2}\n".as_bytes(), 17, Value::Int(1)),
        ] {
            let mut keys = KeyResolver::new(&["a"]);
            let mut columns = [JsonColumnBuilder::new()];
            columns[0].begin_row();
            let consumed = parse_columns_fast_window(window, &mut keys, &mut columns, None)
                .unwrap_or_else(|_| panic!("window must accept the first line of {window:?}"));
            assert_eq!(consumed, line_len, "consumed bytes of {window:?}");
            let [column] = columns;
            assert_eq!(
                BatchToRowAdapter::extract_value(&column.finish(false), 0),
                expected,
                "row of {window:?}"
            );
        }
    }

    /// A window scan never crosses a newline: a line read_line would split is
    /// never merged with the next, and a line without its newline in the
    /// window is never decided.
    #[test]
    fn window_fast_path_never_crosses_a_newline() {
        for window in [
            &b"{\"a\":\n1}\n"[..],      // newline splits the value
            &b"{\"a\":1\n}\n"[..],      // newline inside the object
            &b"\n{\"a\":1}\n"[..],      // empty first line
            &b" \t\n{\"a\":1}\n"[..],   // whitespace-only first line
            &b"{\"a\":\"x\ny\"}\n"[..], // raw newline inside a string
            &b"{\"a\":1}"[..],          // no newline in the window
            &b"{\"a\":1} "[..],         // trailing whitespace, still no newline
            &b"{\"a\":1}\r"[..],        // carriage return alone does not end a line
            &b"{\"a\":1} x\n"[..],      // trailing junk goes to serde with the framed line
            &b""[..],
        ] {
            let mut keys = KeyResolver::new(&["a"]);
            let mut columns = [JsonColumnBuilder::new()];
            columns[0].begin_row();
            assert!(
                parse_columns_fast_window(window, &mut keys, &mut columns, None).is_err(),
                "window must bail on {window:?}"
            );
        }
    }

    /// Window scans validate the line's UTF-8 exactly where `read_line` did:
    /// everywhere. Invalid bytes bail wherever they sit, including inside
    /// ignored values and ignored object keys; valid multi-byte text is
    /// accepted everywhere.
    #[test]
    fn window_fast_path_validates_utf8_everywhere() {
        let invalid: Vec<Vec<u8>> = vec![
            b"{\"s\":\"\xff\"}\n".to_vec(),                           // wanted string
            b"{\"a\":1,\"ignored\":\"\xff\"}\n".to_vec(),             // ignored string
            b"{\"a\":1,\"ignored\":{\"\xff\":1}}\n".to_vec(),         // ignored object key
            b"{\"a\":1,\"ignored\":[\"\xff\"]}\n".to_vec(),           // ignored string in array
            b"{\"\xff\":1}\n".to_vec(),                               // root key
            b"{\"s\":\"\xc3\"}\n".to_vec(),                           // truncated two-byte sequence
            b"{\"s\":\"\xc0\xaf\"}\n".to_vec(),                       // overlong encoding
            b"{\"s\":\"\xed\xa0\x80\"}\n".to_vec(),                   // encoded surrogate
            b"{\"s\":\"\xf5\x80\x80\x80\"}\n".to_vec(),               // beyond U+10FFFF
            b"{\"s\":\"a\x80b\"}\n".to_vec(),                         // stray continuation byte
            b"{\"a\":{\"deep\":[\"\xff\"]},\"s\":\"ok\"}\n".to_vec(), // wanted nested value
            b"\xff{\"a\":1}\n".to_vec(),                              // before the value
            b"{\"a\":1}\xff\n".to_vec(),                              // after the value
        ];
        for window in &invalid {
            let mut keys = KeyResolver::new(&["a", "s"]);
            let mut columns = [JsonColumnBuilder::new(), JsonColumnBuilder::new()];
            for column in &mut columns {
                column.begin_row();
            }
            assert!(
                parse_columns_fast_window(window, &mut keys, &mut columns, None).is_err(),
                "window must bail on invalid UTF-8 in {window:?}"
            );
        }
        let valid = "{\"é\":1,\"s\":\"héllo\",\"ignored\":{\"中\":[\"文\"]},\"a\":\"日本語\"}\n".as_bytes();
        let mut keys = KeyResolver::new(&["a", "s"]);
        let mut columns = [JsonColumnBuilder::new(), JsonColumnBuilder::new()];
        for column in &mut columns {
            column.begin_row();
        }
        let consumed = parse_columns_fast_window(valid, &mut keys, &mut columns, None)
            .unwrap_or_else(|_| panic!("window must accept valid multi-byte text"));
        assert_eq!(consumed, valid.len());
        let [a, s] = columns;
        assert_eq!(
            BatchToRowAdapter::extract_value(&a.finish(false), 0),
            Value::String("日本語".into())
        );
        assert_eq!(
            BatchToRowAdapter::extract_value(&s.finish(false), 0),
            Value::String("héllo".into())
        );
    }

    /// For any line as `read_line` frames it (its only newline at the end),
    /// the window scan over the line plus arbitrary following bytes agrees
    /// with the line scan: same acceptance, same consumed extent, and the
    /// same column writes.
    #[test]
    fn window_and_line_fast_paths_agree_on_framed_lines() {
        let lines = [
            "{\"a\":1,\"s\":\"text\"}",
            "{\"a\":3.2087,\"s\":\"q\"}",
            "  {\"a\":1} \t\r",
            "{}",
            "{\"s\":\"with \\\"escapes\\\" and \\u00e9\"}",
            "{\"a\":{\"deep\":[1,2]},\"ignored\":[true,null]}",
            "{\"a\":-0.0}",
            "{\"a\":18446744073709551615}",
            "{\"dup\":1,\"dup\":2,\"a\":7}",
            "{\"a\":1,}",
            "{\"a\":01}",
            "{\"a\":1} x",
            "{\"a\":tru",
            "[]",
            "",
            " \t",
            "{\"a\":\"\u{1}\"}",
            "{\"s\":\"中文 and ascii\"}",
        ];
        for line in lines {
            for suffix in [&b""[..], &b"{\"next\":2}\n"[..], &b"garbage \xff\xef\xbf\xbd"[..]] {
                let mut window_bytes = line.as_bytes().to_vec();
                window_bytes.push(b'\n');
                window_bytes.extend_from_slice(suffix);

                let mut line_keys = KeyResolver::new(&["a", "s"]);
                let mut line_columns = [JsonColumnBuilder::new(), JsonColumnBuilder::new()];
                for column in &mut line_columns {
                    column.begin_row();
                }
                let line_outcome = parse_columns_fast(line, &mut line_keys, &mut line_columns, None);

                let mut window_keys = KeyResolver::new(&["a", "s"]);
                let mut window_columns = [JsonColumnBuilder::new(), JsonColumnBuilder::new()];
                for column in &mut window_columns {
                    column.begin_row();
                }
                let window_outcome =
                    parse_columns_fast_window(&window_bytes, &mut window_keys, &mut window_columns, None);

                match (line_outcome, window_outcome) {
                    (Ok(()), Ok(consumed)) => {
                        assert_eq!(consumed, line.len() + 1, "consumed extent of {line:?}");
                        for (line_column, window_column) in line_columns.into_iter().zip(window_columns) {
                            let expected = BatchToRowAdapter::extract_value(&line_column.finish(false), 0);
                            let actual = BatchToRowAdapter::extract_value(&window_column.finish(false), 0);
                            match (&actual, &expected) {
                                (Value::Float(actual), Value::Float(expected)) => {
                                    assert_eq!(actual.0.to_bits(), expected.0.to_bits(), "{line:?}");
                                }
                                _ => assert_eq!(actual, expected, "{line:?}"),
                            }
                        }
                    }
                    (Err(Bail), Err(Bail)) => {}
                    (line_outcome, window_outcome) => panic!(
                        "paths disagree on {line:?} with suffix {suffix:?}: line {:?}, window {:?}",
                        line_outcome.is_ok(),
                        window_outcome.is_ok()
                    ),
                }
            }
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
