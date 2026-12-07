//! A validating JSONL fast path with strict Int64 / Float64 numeric semantics.
//!
//! [`parse_columns_fast`] and [`decode_fast`] scan one line directly, without
//! the serde visitor machinery. Integer tokens in `i64::MIN..=i64::MAX` decode
//! as `Value::Int(i64)`, `-0` decodes as `Value::Float(-0.0)`, decimal/exponent
//! tokens decode with single-rounding binary64 conversion, and any out-of-range
//! integer or non-finite decimal returns [`FastError::NumberOutOfRange`] (even
//! inside ignored/pruned fields). For syntax errors, invalid escapes/surrogates,
//! and nesting beyond [`MAX_FAST_DEPTH`], they return [`FastError::Bail`] so the
//! serde_json path produces the authoritative error, message and position included.
//!
//! A bailed line may leave a prefix of its column writes behind. That is
//! sound: the serde_json re-run repeats exactly those writes (same key
//! resolution, same values, same order) before continuing, and a line that
//! fails altogether discards its batch.

use crate::common::types::{Value, Variables};
use crate::execution::field_analysis::JsonFieldProjection;
use crate::execution::json_column_builder::JsonColumnBuilder;
use crate::execution::json_reader::{CompiledTarget, KeyResolver, insert_preserving_order, mark_seen_index};
use ordered_float::OrderedFloat;
use std::borrow::Cow;

/// The window fast path refuses to decide this line; the framed path must run it.
pub(crate) struct Bail;

/// Outcome when the fast scanner does not complete a line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FastError {
    /// Syntax error, invalid escape/UTF-8, recursion limit, or incomplete window.
    Bail,
    /// Valid JSON number grammar whose value is outside signed Int64 or finite Float64.
    NumberOutOfRange,
}

type Fast<T> = Result<T, FastError>;

/// serde_json's recursion limit from the root (root object is depth 1; up to
/// 126 nested containers are accepted, 127 nested containers hit the limit).
const MAX_FAST_DEPTH: usize = 127;

/// Exact binary64 powers of ten (`1e0..=1e22`, all representable without rounding).
const POW10: [f64; 23] = [
    1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19, 1e20,
    1e21, 1e22,
];

/// Largest integer significand representable exactly in IEEE 754 binary64.
const MAX_EXACT_F64_SIG: u64 = 1u64 << 53;

/// A validated JSON number under logq's Int64 / Float64 numeric contract.
enum Number {
    Int(i64),
    Float(f64),
}

impl Number {
    fn into_value(self) -> Value {
        match self {
            Number::Int(value) => Value::Int(value),
            Number::Float(value) => Value::Float(OrderedFloat(value)),
        }
    }

    fn put(self, column: &mut JsonColumnBuilder) {
        match self {
            Number::Int(value) => column.put_int(value),
            Number::Float(value) => column.put_float(value),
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
/// conservative (the stop byte's vector/word counts in full), false is exact:
/// the span up to the stop is then pure ASCII, so it is valid UTF-8 without
/// looking again. Uses 16-byte SIMD (NEON on aarch64, SSE2 on x86_64) with
/// 8-byte SWAR for tails and other targets.
#[inline]
pub(crate) fn find_special(bytes: &[u8], pos: usize) -> (Option<usize>, bool) {
    #[cfg(all(target_arch = "aarch64", target_endian = "little", not(miri)))]
    {
        find_special_neon(bytes, pos)
    }
    #[cfg(all(target_arch = "x86_64", not(miri)))]
    {
        find_special_sse2(bytes, pos)
    }
    #[cfg(any(
        miri,
        not(any(all(target_arch = "aarch64", target_endian = "little"), target_arch = "x86_64"))
    ))]
    {
        find_special_swar(bytes, pos)
    }
}

#[cfg(all(target_arch = "aarch64", target_endian = "little", not(miri)))]
#[inline]
fn find_special_neon(bytes: &[u8], mut pos: usize) -> (Option<usize>, bool) {
    use std::arch::aarch64::*;
    // SAFETY: NEON is baseline on aarch64. Every `vld1q_u8` reads `pos..pos + 16`,
    // strictly guarded by `len.saturating_sub(pos) >= 16`.
    unsafe {
        let len = bytes.len();
        let ptr = bytes.as_ptr();
        let v_quote = vdupq_n_u8(b'"');
        let v_bs = vdupq_n_u8(b'\\');
        let v_space = vdupq_n_u8(0x20);
        let mut v_seen = vdupq_n_u8(0);

        while len.saturating_sub(pos) >= 16 {
            let v = vld1q_u8(ptr.add(pos));
            v_seen = vorrq_u8(v_seen, v);
            let eq_quote = vceqq_u8(v, v_quote);
            let eq_bs = vceqq_u8(v, v_bs);
            let lt_space = vcltq_u8(v, v_space);
            let special = vorrq_u8(vorrq_u8(eq_quote, eq_bs), lt_space);
            // Narrow 16 lanes of 0x00/0xFF into 16 4-bit nibbles inside a single u64.
            let nibbles = vshrn_n_u16(vreinterpretq_u16_u8(special), 4);
            let mask = vget_lane_u64(vreinterpret_u64_u8(nibbles), 0);
            if mask != 0 {
                let offset = (mask.trailing_zeros() / 4) as usize;
                let high = vmaxvq_u8(v_seen) >= 0x80;
                return (Some(pos + offset), high);
            }
            pos += 16;
        }
        let high = vmaxvq_u8(v_seen) >= 0x80;
        let (tail_special, tail_high) = find_special_swar(bytes, pos);
        (tail_special, high | tail_high)
    }
}

#[cfg(all(target_arch = "x86_64", not(miri)))]
#[inline]
fn find_special_sse2(bytes: &[u8], mut pos: usize) -> (Option<usize>, bool) {
    use std::arch::x86_64::*;
    // SAFETY: SSE2 is baseline on x86_64. Every `_mm_loadu_si128` reads `pos..pos + 16`,
    // strictly guarded by `len.saturating_sub(pos) >= 16`.
    unsafe {
        let len = bytes.len();
        let ptr = bytes.as_ptr();
        let v_quote = _mm_set1_epi8(b'"' as i8);
        let v_bs = _mm_set1_epi8(b'\\' as i8);
        let v_ctrl_max = _mm_set1_epi8(0x1f);
        let v_zero = _mm_setzero_si128();
        let mut v_seen = _mm_setzero_si128();

        while len.saturating_sub(pos) >= 16 {
            let v = _mm_loadu_si128(ptr.add(pos).cast());
            v_seen = _mm_or_si128(v_seen, v);
            let eq_quote = _mm_cmpeq_epi8(v, v_quote);
            let eq_bs = _mm_cmpeq_epi8(v, v_bs);
            let lt_space = _mm_cmpeq_epi8(_mm_subs_epu8(v, v_ctrl_max), v_zero);
            let special = _mm_or_si128(_mm_or_si128(eq_quote, eq_bs), lt_space);
            let mask = _mm_movemask_epi8(special) as u32;
            if mask != 0 {
                let offset = mask.trailing_zeros() as usize;
                let high = _mm_movemask_epi8(v_seen) != 0;
                return (Some(pos + offset), high);
            }
            pos += 16;
        }
        let high = _mm_movemask_epi8(v_seen) != 0;
        let (tail_special, tail_high) = find_special_swar(bytes, pos);
        (tail_special, high | tail_high)
    }
}

/// Word-at-a-time fallback and tail scanner; a borrow can only flag a byte after
/// a genuinely special one, so the lowest flagged byte is always genuine.
#[inline]
fn find_special_swar(bytes: &[u8], mut pos: usize) -> (Option<usize>, bool) {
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
        let byte = *self.bytes.get(self.pos).ok_or(FastError::Bail)?;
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
        std::str::from_utf8(&self.bytes[start..end]).map_err(|_| FastError::Bail)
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
            Err(FastError::Bail)
        }
    }

    /// `true`, `false` or `null`, starting at its first byte.
    #[inline]
    fn expect_ident(&mut self, ident: &'static [u8]) -> Fast<()> {
        if self.bytes.get(self.pos..self.pos + ident.len()) == Some(ident) {
            self.pos += ident.len();
            Ok(())
        } else {
            Err(FastError::Bail)
        }
    }

    /// A string literal, with the cursor on its opening quote. Validates and
    /// decodes exactly as serde_json does: control bytes, invalid escapes and
    /// unpaired surrogates all bail. Escaped content lands in `scratch`.
    fn parse_string(&mut self, scratch: &mut String) -> Fast<Text> {
        self.pos += 1;
        let start = self.pos;
        let (special, high) = find_special(self.bytes, self.pos);
        let special = special.ok_or(FastError::Bail)?;
        self.pos = special;
        match self.bytes[special] {
            b'"' => {
                self.pos += 1;
                self.span_ascii = !high;
                return Ok(Text::Span(start, special));
            }
            b'\\' => {}
            _ => return Err(FastError::Bail),
        }
        scratch.clear();
        scratch.push_str(self.str_span(start, special)?);
        loop {
            self.parse_escape_into(scratch)?;
            let chunk = self.pos;
            let (special, _) = find_special(self.bytes, self.pos);
            let special = special.ok_or(FastError::Bail)?;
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
                _ => return Err(FastError::Bail),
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
                    return Err(FastError::Bail);
                }
                if (0xD800..=0xDBFF).contains(&lead) {
                    if self.next_byte()? != b'\\' || self.next_byte()? != b'u' {
                        return Err(FastError::Bail);
                    }
                    let trail = self.hex4()?;
                    if !(0xDC00..=0xDFFF).contains(&trail) {
                        return Err(FastError::Bail);
                    }
                    let code = 0x1_0000 + (((u32::from(lead) - 0xD800) << 10) | (u32::from(trail) - 0xDC00));
                    scratch.push(char::from_u32(code).expect("paired surrogates form a scalar value"));
                } else {
                    scratch.push(char::from_u32(u32::from(lead)).expect("a non-surrogate BMP code point is a char"));
                }
            }
            _ => return Err(FastError::Bail),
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
                _ => return Err(FastError::Bail),
            };
            value = (value << 4) | u16::from(digit);
        }
        Ok(value)
    }

    /// Strict RFC 8259 JSON number parser under logq's Int64 / Float64 contract:
    /// - Integer tokens in `i64::MIN..=i64::MAX` become `Number::Int(i64)`.
    /// - `-0` becomes `Number::Float(-0.0)`.
    /// - Integer tokens outside `i64::MIN..=i64::MAX` (including `u64 > i64::MAX`)
    ///   return `FastError::NumberOutOfRange`.
    /// - Decimal/exponent tokens round once to finite IEEE 754 binary64
    ///   (Clinger fast path when exact; `str::parse::<f64>()` otherwise) and
    ///   reject non-finite results with `FastError::NumberOutOfRange`.
    fn parse_number(&mut self) -> Fast<Number> {
        let start = self.pos;
        let positive = if self.peek() == Some(b'-') {
            self.pos += 1;
            false
        } else {
            true
        };
        let mut significand = match self.next_byte()? {
            b'0' => {
                if matches!(self.peek(), Some(b'0'..=b'9')) {
                    return Err(FastError::Bail);
                }
                0u64
            }
            byte @ b'1'..=b'9' => u64::from(byte - b'0'),
            _ => return Err(FastError::Bail),
        };
        let mut overflowed_u64 = false;
        if significand != 0 {
            while let Some(byte @ b'0'..=b'9') = self.peek() {
                let digit = u64::from(byte - b'0');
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
        match self.peek() {
            Some(b'.') => self
                .parse_decimal(start, positive, significand, overflowed_u64)
                .map(Number::Float),
            Some(b'e' | b'E') => self
                .parse_exponent(start, positive, significand, 0, overflowed_u64)
                .map(Number::Float),
            _ => {
                if overflowed_u64 {
                    return Err(FastError::NumberOutOfRange);
                }
                if positive {
                    i64::try_from(significand)
                        .map(Number::Int)
                        .map_err(|_| FastError::NumberOutOfRange)
                } else if significand == 0 {
                    Ok(Number::Float(-0.0))
                } else {
                    const MIN_ABS: u64 = 1u64 << 63;
                    if significand <= MIN_ABS {
                        Ok(Number::Int(significand.wrapping_neg() as i64))
                    } else {
                        Err(FastError::NumberOutOfRange)
                    }
                }
            }
        }
    }

    fn parse_decimal(&mut self, start: usize, positive: bool, mut significand: u64, mut overflowed: bool) -> Fast<f64> {
        self.pos += 1;
        if significand > MAX_EXACT_F64_SIG {
            overflowed = true;
        }
        let mut has_digit = false;
        let mut exponent_after: i32 = 0;
        while let Some(byte @ b'0'..=b'9') = self.peek() {
            has_digit = true;
            self.pos += 1;
            if !overflowed {
                let digit = u64::from(byte - b'0');
                match significand
                    .checked_mul(10)
                    .and_then(|value| value.checked_add(digit))
                    .filter(|&value| value <= MAX_EXACT_F64_SIG)
                {
                    Some(next) => {
                        significand = next;
                        exponent_after -= 1;
                        if exponent_after < -1000 {
                            overflowed = true;
                        }
                    }
                    None => overflowed = true,
                }
            }
        }
        if !has_digit {
            return Err(FastError::Bail);
        }
        match self.peek() {
            Some(b'e' | b'E') => self.parse_exponent(start, positive, significand, exponent_after, overflowed),
            _ => self.finish_float(start, positive, significand, exponent_after, overflowed),
        }
    }

    fn parse_exponent(
        &mut self,
        start: usize,
        positive: bool,
        significand: u64,
        starting_exp: i32,
        mut overflowed: bool,
    ) -> Fast<f64> {
        if significand > MAX_EXACT_F64_SIG {
            overflowed = true;
        }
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
            _ => return Err(FastError::Bail),
        };
        while let Some(byte @ b'0'..=b'9') = self.peek() {
            self.pos += 1;
            if !overflowed {
                let digit = i32::from(byte - b'0');
                exp = exp * 10 + digit;
                if exp > 1000 {
                    overflowed = true;
                }
            }
        }
        let final_exp = if positive_exp {
            starting_exp.saturating_add(exp)
        } else {
            starting_exp.saturating_sub(exp)
        };
        self.finish_float(start, positive, significand, final_exp, overflowed)
    }

    /// Exact single-rounding decimal-to-binary64 conversion: Clinger's exact
    /// fast path when both significand (`<= 2^53`) and `10^|exp|` (`|exp| <= 22`)
    /// are exact in `f64`, falling back to `str::parse::<f64>()` otherwise.
    #[inline]
    fn finish_float(
        &self,
        start: usize,
        positive: bool,
        significand: u64,
        exponent: i32,
        overflowed: bool,
    ) -> Fast<f64> {
        if !overflowed && significand <= MAX_EXACT_F64_SIG && (-22..=22).contains(&exponent) {
            let f = significand as f64;
            let scaled = if exponent >= 0 {
                f * POW10[exponent as usize]
            } else {
                f / POW10[(-exponent) as usize]
            };
            return Ok(if positive { scaled } else { -scaled });
        }
        self.parse_float_slow(start)
    }

    #[cold]
    fn parse_float_slow(&self, start: usize) -> Fast<f64> {
        let text = std::str::from_utf8(&self.bytes[start..self.pos]).map_err(|_| FastError::Bail)?;
        let value: f64 = text.parse().map_err(|_| FastError::Bail)?;
        if !value.is_finite() {
            return Err(FastError::NumberOutOfRange);
        }
        Ok(value)
    }

    /// Validates and skips an ignored JSON number without computing its value
    /// whenever its digit count and exponent are trivially within finite
    /// `i64`/`f64` range. Boundary/overflow candidates fall back to
    /// [`Self::parse_number`] so grammar (`Bail`) and range (`NumberOutOfRange`)
    /// errors match identically.
    #[inline]
    fn skip_number(&mut self) -> Fast<()> {
        let start = self.pos;
        if self.peek() == Some(b'-') {
            self.pos += 1;
        }
        let int_digits = match self.next_byte()? {
            b'0' => {
                if matches!(self.peek(), Some(b'0'..=b'9')) {
                    return Err(FastError::Bail);
                }
                1usize
            }
            b'1'..=b'9' => {
                let d_start = self.pos;
                while matches!(self.peek(), Some(b'0'..=b'9')) {
                    self.pos += 1;
                }
                1 + (self.pos - d_start)
            }
            _ => return Err(FastError::Bail),
        };
        let mut is_float = false;
        if self.peek() == Some(b'.') {
            is_float = true;
            self.pos += 1;
            let frac_start = self.pos;
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
            if self.pos == frac_start {
                return Err(FastError::Bail);
            }
        }
        let mut has_exp = false;
        if matches!(self.peek(), Some(b'e' | b'E')) {
            is_float = true;
            has_exp = true;
            self.pos += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.pos += 1;
            }
            let exp_start = self.pos;
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
            if self.pos == exp_start {
                return Err(FastError::Bail);
            }
        }
        if !is_float {
            if int_digits <= 18 {
                return Ok(());
            }
            self.pos = start;
            return self.parse_number().map(|_| ());
        }
        if !has_exp && int_digits <= 300 {
            return Ok(());
        }
        self.pos = start;
        self.parse_number().map(|_| ())
    }

    /// Validates and consumes one value without materializing it, applying the
    /// same checks full decoding would: string escapes and control characters,
    /// number range, object keys, and the container grammar. `depth` counts
    /// the containers already open.
    fn skip_value(&mut self, scratch: &mut String, depth: usize) -> Fast<()> {
        match self.peek().ok_or(FastError::Bail)? {
            b'"' => {
                let text = self.parse_string(scratch)?;
                self.validate_text(text)
            }
            b'-' | b'0'..=b'9' => self.skip_number(),
            b't' => self.expect_ident(b"true"),
            b'f' => self.expect_ident(b"false"),
            b'n' => self.expect_ident(b"null"),
            b'[' => {
                if depth >= MAX_FAST_DEPTH {
                    return Err(FastError::Bail);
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
                        _ => return Err(FastError::Bail),
                    }
                }
            }
            b'{' => {
                if depth >= MAX_FAST_DEPTH {
                    return Err(FastError::Bail);
                }
                self.pos += 1;
                self.skip_ws();
                if self.peek() == Some(b'}') {
                    self.pos += 1;
                    return Ok(());
                }
                loop {
                    if self.peek() != Some(b'"') {
                        return Err(FastError::Bail);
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
                        _ => return Err(FastError::Bail),
                    }
                }
            }
            _ => Err(FastError::Bail),
        }
    }

    /// A wanted value at nesting `depth`, written straight into its column. Nested values are
    /// decoded directly with the same Int64 / Float64 validation and projection.
    fn parse_value_into_column(
        &mut self,
        column: &mut JsonColumnBuilder,
        projection: Option<&JsonFieldProjection>,
        scratch: &mut String,
        depth: usize,
    ) -> Fast<()> {
        match self.peek().ok_or(FastError::Bail)? {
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
                let value = self.parse_value(projection, scratch, depth)?;
                column.put_value(value);
            }
            _ => return Err(FastError::Bail),
        }
        Ok(())
    }

    /// Scans a JSON object whose selected descendants are flattened into leaf columns.
    /// Non-object values are validated in full with `skip_value` while leaving leaf columns
    /// `MISSING`; duplicate object keys reset their subtree's leaf columns so last key wins.
    fn parse_nested_into_columns(
        &mut self,
        keys: &mut KeyResolver,
        children: &mut [CompiledTarget],
        columns: &mut [JsonColumnBuilder],
        scratch: &mut String,
        depth: usize,
    ) -> Fast<()> {
        if self.peek() != Some(b'{') {
            return self.skip_value(scratch, depth);
        }
        if depth >= MAX_FAST_DEPTH {
            return Err(FastError::Bail);
        }
        self.pos += 1;
        self.skip_ws();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            return Ok(());
        }
        let mut seen_bits = 0u64;
        let mut seen_extra: Option<Vec<bool>> = None;
        let total = children.len();
        let mut position = 0;
        loop {
            let index = if let Some((next_pos, field)) = keys.match_predicted_quoted(position, self.bytes, self.pos) {
                self.pos = next_pos;
                field
            } else {
                if self.peek() != Some(b'"') {
                    return Err(FastError::Bail);
                }
                let key = self.parse_string(scratch)?;
                self.validate_text(key)?;
                keys.resolve(position, self.text_bytes(scratch, key))
            };
            position += 1;
            if self.peek() == Some(b':') {
                self.pos += 1;
            } else {
                self.skip_ws();
                self.expect(b':')?;
            }
            if matches!(self.peek(), Some(b' ' | b'\t' | b'\r' | b'\n')) {
                self.skip_ws();
            }
            match index {
                Some(idx) => {
                    let already_seen = mark_seen_index(idx, &mut seen_bits, &mut seen_extra, total);
                    match &mut children[idx] {
                        CompiledTarget::Direct { col_idx, projection } => {
                            self.parse_value_into_column(&mut columns[*col_idx], Some(projection), scratch, depth + 1)?;
                        }
                        CompiledTarget::Nested {
                            leaf_start,
                            leaf_end,
                            keys: child_keys,
                            children: grand_children,
                        } => {
                            if already_seen {
                                for col in &mut columns[*leaf_start..*leaf_end] {
                                    col.put_missing();
                                }
                            }
                            self.parse_nested_into_columns(child_keys, grand_children, columns, scratch, depth + 1)?;
                        }
                    }
                }
                None => self.skip_value(scratch, depth + 1)?,
            }
            match self.peek() {
                Some(b',') => {
                    self.pos += 1;
                    if matches!(self.peek(), Some(b' ' | b'\t' | b'\r' | b'\n')) {
                        self.skip_ws();
                    }
                }
                Some(b'}') => {
                    self.pos += 1;
                    return Ok(());
                }
                _ => {
                    self.skip_ws();
                    match self.next_byte()? {
                        b',' => self.skip_ws(),
                        b'}' => return Ok(()),
                        _ => return Err(FastError::Bail),
                    }
                }
            }
        }
    }

    /// Materializes a JSON value (scalar or nested container) with optional
    /// object-field projection. `depth` counts open containers above this value.
    fn parse_value(
        &mut self,
        projection: Option<&JsonFieldProjection>,
        scratch: &mut String,
        depth: usize,
    ) -> Fast<Value> {
        Ok(match self.peek().ok_or(FastError::Bail)? {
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
            b'[' => {
                if depth >= MAX_FAST_DEPTH {
                    return Err(FastError::Bail);
                }
                self.pos += 1;
                self.skip_ws();
                let mut values = Vec::new();
                if self.peek() == Some(b']') {
                    self.pos += 1;
                    return Ok(Value::Array(values));
                }
                loop {
                    values.push(self.parse_value(None, scratch, depth + 1)?);
                    self.skip_ws();
                    match self.next_byte()? {
                        b',' => self.skip_ws(),
                        b']' => return Ok(Value::Array(values)),
                        _ => return Err(FastError::Bail),
                    }
                }
            }
            b'{' => {
                if depth >= MAX_FAST_DEPTH {
                    return Err(FastError::Bail);
                }
                self.pos += 1;
                self.skip_ws();
                let mut variables = Variables::new();
                if self.peek() == Some(b'}') {
                    self.pos += 1;
                    return Ok(Value::Object(Box::new(variables)));
                }
                let children = projection.and_then(JsonFieldProjection::children);
                loop {
                    if self.peek() != Some(b'"') {
                        return Err(FastError::Bail);
                    }
                    let key = self.parse_string(scratch)?;
                    let retained: Option<(Cow<'a, str>, Option<&JsonFieldProjection>)> = match children {
                        None => {
                            let text: Cow<'a, str> = match key {
                                Text::Span(start, end) => Cow::Borrowed(self.trusted_span(start, end)?),
                                Text::Scratch => Cow::Owned(scratch.clone()),
                            };
                            Some((text, None))
                        }
                        Some(fields) => match key {
                            Text::Span(start, end) => {
                                let key_str = self.trusted_span(start, end)?;
                                fields.get(key_str).map(|child| (Cow::Borrowed(key_str), Some(child)))
                            }
                            Text::Scratch => fields
                                .get(scratch.as_str())
                                .map(|child| (Cow::Owned(scratch.clone()), Some(child))),
                        },
                    };
                    self.skip_ws();
                    self.expect(b':')?;
                    self.skip_ws();
                    match retained {
                        Some((key_text, child_projection)) => {
                            let value = self.parse_value(child_projection, scratch, depth + 1)?;
                            insert_preserving_order(&mut variables, key_text, value);
                        }
                        None => self.skip_value(scratch, depth + 1)?,
                    }
                    self.skip_ws();
                    match self.next_byte()? {
                        b',' => self.skip_ws(),
                        b'}' => return Ok(Value::Object(Box::new(variables))),
                        _ => return Err(FastError::Bail),
                    }
                }
            }
            _ => return Err(FastError::Bail),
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
            return Err(FastError::Bail);
        }
        Ok(self.pos)
    }
}

/// Framed fast path for compiled targets (flat roots and flattened nested leaves).
pub(crate) fn parse_targets_fast(
    line: &str,
    keys: &mut KeyResolver,
    targets: &mut [CompiledTarget],
    columns: &mut [JsonColumnBuilder],
) -> Fast<()> {
    parse_targets_scan::<false>(line.as_bytes(), keys, targets, columns).map(|_| ())
}

/// Window fast path for compiled targets (flat roots and flattened nested leaves).
pub(crate) fn parse_targets_fast_window(
    window: &[u8],
    keys: &mut KeyResolver,
    targets: &mut [CompiledTarget],
    columns: &mut [JsonColumnBuilder],
) -> Result<usize, Bail> {
    parse_targets_scan::<true>(window, keys, targets, columns).map_err(|_| Bail)
}

fn parse_targets_scan<const WINDOW: bool>(
    bytes: &[u8],
    keys: &mut KeyResolver,
    targets: &mut [CompiledTarget],
    columns: &mut [JsonColumnBuilder],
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
    let mut seen_bits = 0u64;
    let mut seen_extra: Option<Vec<bool>> = None;
    let total = targets.len();
    let mut position = 0;
    loop {
        let index = if let Some((next_pos, field)) = keys.match_predicted_quoted(position, scanner.bytes, scanner.pos) {
            scanner.pos = next_pos;
            field
        } else {
            if scanner.peek() != Some(b'"') {
                return Err(FastError::Bail);
            }
            let key = scanner.parse_string(&mut scratch)?;
            scanner.validate_text(key)?;
            keys.resolve(position, scanner.text_bytes(&scratch, key))
        };
        position += 1;
        if scanner.peek() == Some(b':') {
            scanner.pos += 1;
        } else {
            scanner.skip_ws();
            scanner.expect(b':')?;
        }
        if matches!(scanner.peek(), Some(b' ' | b'\t' | b'\r' | b'\n')) {
            scanner.skip_ws();
        }
        match index {
            Some(index) => {
                let already_seen = mark_seen_index(index, &mut seen_bits, &mut seen_extra, total);
                match &mut targets[index] {
                    CompiledTarget::Direct { col_idx, projection } => {
                        scanner.parse_value_into_column(&mut columns[*col_idx], Some(projection), &mut scratch, 1)?;
                    }
                    CompiledTarget::Nested {
                        leaf_start,
                        leaf_end,
                        keys: child_keys,
                        children,
                    } => {
                        if already_seen {
                            for col in &mut columns[*leaf_start..*leaf_end] {
                                col.put_missing();
                            }
                        }
                        scanner.parse_nested_into_columns(child_keys, children, columns, &mut scratch, 1)?;
                    }
                }
            }
            None => scanner.skip_value(&mut scratch, 1)?,
        }
        match scanner.peek() {
            Some(b',') => {
                scanner.pos += 1;
                if matches!(scanner.peek(), Some(b' ' | b'\t' | b'\r' | b'\n')) {
                    scanner.skip_ws();
                }
            }
            Some(b'}') => {
                scanner.pos += 1;
                break;
            }
            _ => {
                scanner.skip_ws();
                match scanner.next_byte()? {
                    b',' => scanner.skip_ws(),
                    b'}' => break,
                    _ => return Err(FastError::Bail),
                }
            }
        }
    }
    scanner.finish()
}

/// The fast path of [`parse_projected_columns`]
/// (`super::json_reader::parse_projected_columns`): `begin_row` has run, and an
/// `Err` hands the whole line to the serde_json path (preserving
/// [`FastError::NumberOutOfRange`] when an integer exceeds signed Int64 or a
/// decimal overflows finite Float64).
#[cfg(test)]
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
#[cfg(test)]
pub(crate) fn parse_columns_fast_window(
    window: &[u8],
    keys: &mut KeyResolver,
    columns: &mut [JsonColumnBuilder],
    projection: Option<&[JsonFieldProjection]>,
) -> Result<usize, Bail> {
    parse_columns_scan::<true>(window, keys, columns, projection).map_err(|_| Bail)
}

#[cfg(test)]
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
        let index = if let Some((next_pos, field)) = keys.match_predicted_quoted(position, scanner.bytes, scanner.pos) {
            scanner.pos = next_pos;
            field
        } else {
            if scanner.peek() != Some(b'"') {
                return Err(FastError::Bail);
            }
            let key = scanner.parse_string(&mut scratch)?;
            scanner.validate_text(key)?;
            keys.resolve(position, scanner.text_bytes(&scratch, key))
        };
        position += 1;
        if scanner.peek() == Some(b':') {
            scanner.pos += 1;
        } else {
            scanner.skip_ws();
            scanner.expect(b':')?;
        }
        if matches!(scanner.peek(), Some(b' ' | b'\t' | b'\r' | b'\n')) {
            scanner.skip_ws();
        }
        match index {
            Some(index) => {
                let field = projection.and_then(|fields| fields.get(index));
                scanner.parse_value_into_column(&mut columns[index], field, &mut scratch, 1)?;
            }
            None => scanner.skip_value(&mut scratch, 1)?,
        }
        match scanner.peek() {
            Some(b',') => {
                scanner.pos += 1;
                if matches!(scanner.peek(), Some(b' ' | b'\t' | b'\r' | b'\n')) {
                    scanner.skip_ws();
                }
            }
            Some(b'}') => {
                scanner.pos += 1;
                break;
            }
            _ => {
                scanner.skip_ws();
                match scanner.next_byte()? {
                    b',' => scanner.skip_ws(),
                    b'}' => break,
                    _ => return Err(FastError::Bail),
                }
            }
        }
    }
    scanner.finish()
}

/// The fast path of [`RecordDecoder::decode`]
/// (`super::json_reader::RecordDecoder`): handles both projected roots and
/// full-object decoding with the same retained keys, duplicate-key replacement
/// and strict Int64 / Float64 value materialization.
pub(crate) fn decode_fast(line: &str, roots: Option<(&mut KeyResolver, &[JsonFieldProjection])>) -> Fast<Variables> {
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
    let mut roots = roots;
    loop {
        if scanner.peek() != Some(b'"') {
            return Err(FastError::Bail);
        }
        let key = scanner.parse_string(&mut scratch)?;
        scanner.validate_text(key)?;
        let retained: Option<(Cow<'_, str>, Option<&JsonFieldProjection>)> = match &mut roots {
            None => {
                let text = match key {
                    Text::Span(start, end) => Cow::Borrowed(scanner.trusted_span(start, end)?),
                    Text::Scratch => Cow::Owned(scratch.clone()),
                };
                Some((text, None))
            }
            Some((keys, fields)) => {
                let field = keys.resolve(position, scanner.text_bytes(&scratch, key));
                match (field, key) {
                    (None, _) => None,
                    (Some(idx), Text::Span(start, end)) => {
                        Some((Cow::Borrowed(scanner.trusted_span(start, end)?), Some(&fields[idx])))
                    }
                    (Some(idx), Text::Scratch) => Some((Cow::Owned(scratch.clone()), Some(&fields[idx]))),
                }
            }
        };
        position += 1;
        scanner.skip_ws();
        scanner.expect(b':')?;
        scanner.skip_ws();
        match retained {
            Some((key_text, field_projection)) => {
                let value = scanner.parse_value(field_projection, &mut scratch, 1)?;
                insert_preserving_order(&mut variables, key_text, value);
            }
            None => scanner.skip_value(&mut scratch, 1)?,
        }
        scanner.skip_ws();
        match scanner.next_byte()? {
            b',' => scanner.skip_ws(),
            b'}' => break,
            _ => return Err(FastError::Bail),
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
        let deep = format!("{{\"a\":{}0{}}}", "[".repeat(128), "]".repeat(128));
        let lines = [
            "null",
            "[]",
            "",
            "{\"a\":1,}",
            "{\"a\":01}",
            "{\"a\":1e309}",
            "{\"a\":9223372036854775808}",
            "{\"a\":-9223372036854775809}",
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
                decode_fast(line, Some((&mut keys, &[JsonFieldProjection::All]))).is_err(),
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
                            assert_eq!(
                                std::mem::discriminant(&actual),
                                std::mem::discriminant(&expected),
                                "{line:?}"
                            );
                            match (&actual, &expected) {
                                (Value::Float(actual), Value::Float(expected)) => {
                                    assert_eq!(actual.0.to_bits(), expected.0.to_bits(), "{line:?}");
                                }
                                _ => assert_eq!(actual, expected, "{line:?}"),
                            }
                        }
                    }
                    (Err(_), Err(Bail)) => {}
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
    fn pow10_matches_exact_f64_literals() {
        assert_eq!(POW10.len(), 23);
        assert_eq!(POW10[0], 1e0);
        assert_eq!(POW10[22].to_bits(), 1e22_f64.to_bits());
    }

    /// Spot checks of the Int64 / Float64 JSON number contract.
    #[test]
    fn fast_number_conversions_match_the_documented_mapping() {
        let mut keys = KeyResolver::new(&["a"]);
        for (text, expected) in [
            ("0", Value::Int(0)),
            ("-0", Value::Float(OrderedFloat(-0.0))),
            ("2147483647", Value::Int(i64::from(i32::MAX))),
            ("2147483648", Value::Int(2_147_483_648)),
            ("-2147483648", Value::Int(i64::from(i32::MIN))),
            ("9223372036854775807", Value::Int(i64::MAX)),
            ("-9223372036854775808", Value::Int(i64::MIN)),
            ("9007199254740993", Value::Int(9_007_199_254_740_993)),
            ("3.2087", Value::Float(OrderedFloat(3.2087))),
            ("1.0", Value::Float(OrderedFloat(1.0))),
            ("1e-400", Value::Float(OrderedFloat(0.0))),
            ("-1e-400", Value::Float(OrderedFloat(-0.0))),
            ("5e-324", Value::Float(OrderedFloat(5e-324))),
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
            assert_eq!(
                std::mem::discriminant(&actual),
                std::mem::discriminant(&expected),
                "variant mismatch for {text}: actual={actual:?} expected={expected:?}"
            );
            match (&actual, &expected) {
                (Value::Float(actual), Value::Float(expected)) => {
                    assert_eq!(actual.0.to_bits(), expected.0.to_bits(), "{text}");
                }
                _ => assert_eq!(actual, expected, "{text}"),
            }
        }
        for rejected in [
            "9223372036854775808",
            "-9223372036854775809",
            "18446744073709551615",
            "18446744073709551616",
            "1e309",
            "-1e309",
        ] {
            let line = format!("{{\"a\":{rejected}}}");
            let mut columns = [JsonColumnBuilder::new()];
            columns[0].begin_row();
            assert_eq!(
                parse_columns_fast(&line, &mut keys, &mut columns, None),
                Err(FastError::NumberOutOfRange),
                "must reject out-of-range {rejected}"
            );
        }
    }

    #[test]
    fn skip_number_matches_parse_number_on_every_boundary_case() {
        let huge_ok = format!("{}.0", "1".repeat(308));
        let huge_overflow = format!("{}.0", "1".repeat(310));
        let cases = [
            "0",
            "-0",
            "1",
            "-1",
            "999999999999999999",
            "-999999999999999999",
            "9223372036854775807",
            "-9223372036854775808",
            "9223372036854775808",
            "-9223372036854775809",
            "18446744073709551615",
            "0.0",
            "-0.0",
            "0.008035",
            "1e20",
            "1e-400",
            "1e308",
            "1e309",
            "-1e309",
            "01",
            "-01",
            "1.",
            "1e",
            "1e+",
            "1e-",
            "-",
            ".5",
            huge_ok.as_str(),
            huge_overflow.as_str(),
        ];
        for text in cases {
            let input = format!("{text},");
            let mut s_parse = Scanner::<false>::new(input.as_bytes());
            let mut s_skip = Scanner::<false>::new(input.as_bytes());
            let r_parse = s_parse.parse_number().map(|_| ());
            let r_skip = s_skip.skip_number();
            assert_eq!(r_skip, r_parse, "result mismatch for `{text}`");
            if r_parse.is_ok() {
                assert_eq!(s_skip.pos, s_parse.pos, "position mismatch for `{text}`");
            }
        }
    }

    #[test]
    fn find_special_simd_matches_swar_across_vector_boundaries() {
        for len in 0..=80usize {
            for special_pos in 0..=len {
                for special_byte in [b'"', b'\\', 0x00, 0x1f] {
                    let mut buf = vec![b'a'; len];
                    if special_pos < len {
                        buf[special_pos] = special_byte;
                    }
                    let (p_simd, h_simd) = find_special(&buf, 0);
                    let (p_swar, _) = find_special_swar(&buf, 0);
                    assert_eq!(
                        p_simd, p_swar,
                        "len={len} special_pos={special_pos} byte={special_byte:#x}"
                    );
                    assert!(!h_simd, "pure ASCII buffer reported high bit");
                }
            }
        }
    }

    #[test]
    fn find_special_swar_matches_byte_model() {
        fn byte_model(bytes: &[u8], pos: usize) -> (Option<usize>, bool) {
            let mut high = false;
            for (offset, &b) in bytes[pos.min(bytes.len())..].iter().enumerate() {
                if b == b'"' || b == b'\\' || b < 0x20 {
                    return (Some(pos + offset), high);
                }
                high |= b >= 0x80;
            }
            (None, high)
        }

        // Every byte value at every position in a 16-byte buffer (covers word + tail + borrows).
        // Under Miri, test the critical boundary bytes to keep interpreted runtime fast.
        #[cfg(not(miri))]
        let bytes_to_test: Vec<u8> = (0u8..=255u8).collect();
        #[cfg(miri)]
        let bytes_to_test: Vec<u8> = vec![
            0x00, 0x01, 0x1f, 0x20, 0x21, b'"', 0x23, 0x5b, b'\\', 0x5d, 0x7f, 0x80, 0xa2, 0xdc, 0xfe, 0xff,
        ];
        for byte in bytes_to_test {
            for idx in 0..16usize {
                let mut buf = [b'x'; 16];
                buf[idx] = byte;
                for start in [0usize, 1, 7, 8, 9, 15, 16] {
                    let (p_ref, h_ref) = byte_model(&buf, start);
                    let (p_swar, h_swar) = find_special_swar(&buf, start);
                    let (p_simd, h_simd) = find_special(&buf, start);
                    assert_eq!(
                        p_swar, p_ref,
                        "swar pos mismatch byte={byte:#x} idx={idx} start={start}"
                    );
                    assert_eq!(
                        p_simd, p_ref,
                        "simd pos mismatch byte={byte:#x} idx={idx} start={start}"
                    );
                    // High-bit flag is conservative: if true in ref, must be true in SWAR & SIMD.
                    if h_ref {
                        assert!(h_swar, "swar missed high bit byte={byte:#x} idx={idx} start={start}");
                        assert!(h_simd, "simd missed high bit byte={byte:#x} idx={idx} start={start}");
                    }
                }
            }
        }
    }
}

#[cfg(kani)]
mod kani_proofs {
    use super::*;

    #[kani::proof]
    #[kani::unwind(18)]
    fn verify_find_special_swar_matches_byte_model() {
        let len: usize = kani::any();
        let pos: usize = kani::any();
        kani::assume(len <= 16);
        kani::assume(pos <= len);
        let raw: [u8; 16] = kani::any();
        let bytes = &raw[..len];

        let (actual_pos, actual_high) = find_special_swar(bytes, pos);
        let mut expected_pos = None;
        let mut expected_high = false;
        let mut i = pos;
        while i < len {
            let b = bytes[i];
            if b == b'"' || b == b'\\' || b < 0x20 {
                expected_pos = Some(i);
                break;
            }
            if b >= 0x80 {
                expected_high = true;
            }
            i += 1;
        }
        assert_eq!(actual_pos, expected_pos);
        if expected_high {
            assert!(actual_high);
        }
    }
}
