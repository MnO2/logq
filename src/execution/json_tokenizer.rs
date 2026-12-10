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
pub(crate) const MAX_EXACT_F64_SIG: u64 = 1u64 << 53;

/// Clinger's exact single-rounding decimal-to-binary64 fast path: returns `Some(f64)` when
/// both `significand <= 2^53` and `|exponent| <= 22` are exact in IEEE 754 binary64.
#[inline]
pub(crate) fn clinger_exact_f64(significand: u64, exponent: i32, positive: bool) -> Option<f64> {
    if significand <= MAX_EXACT_F64_SIG && (-22..=22).contains(&exponent) {
        let f = significand as f64;
        let scaled = if exponent >= 0 {
            f * POW10[exponent as usize]
        } else {
            f / POW10[(-exponent) as usize]
        };
        Some(if positive { scaled } else { -scaled })
    } else {
        None
    }
}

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
    /// No escapes: the content is the input span `start..end`, and `ascii` records whether
    /// `find_special` proved every byte in `start..end` has its high bit clear (valid UTF-8
    /// without re-scanning).
    Span { start: usize, end: usize, ascii: bool },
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
}

impl<'a, const WINDOW: bool> Scanner<'a, WINDOW> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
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
    /// exactly as `read_line` required. A span its scan proved pure ASCII
    /// needs no second look.
    #[inline]
    fn validate_text(&self, text: Text) -> Fast<()> {
        if WINDOW {
            if let Text::Span {
                start,
                end,
                ascii: false,
            } = text
            {
                self.str_span(start, end)?;
            }
        }
        Ok(())
    }

    /// A span's text: pure-ASCII spans convert without being read again,
    /// everything else takes the checked conversion.
    #[inline]
    fn trusted_span(&self, start: usize, end: usize, ascii: bool) -> Fast<&'a str> {
        if ascii {
            let span = &self.bytes[start..end];
            debug_assert!(span.is_ascii());
            // SAFETY: `ascii` is bundled directly into the `Text::Span` produced
            // by `parse_string` from the string scan seeing every scanned byte's
            // high bit clear; an all-ASCII span is valid UTF-8. `find_special`'s
            // flag is tested exhaustively against a byte-at-a-time model, and
            // every test build re-checks the span through the debug assertion above.
            Ok(unsafe { std::str::from_utf8_unchecked(span) })
        } else {
            self.str_span(start, end)
        }
    }

    /// The decoded text: the input span, or the scratch escapes landed in.
    #[inline]
    fn resolve_text<'b>(&self, scratch: &'b str, text: Text) -> Fast<&'b str>
    where
        'a: 'b,
    {
        match text {
            Text::Span { start, end, ascii } => self.trusted_span(start, end, ascii),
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
            Text::Span { start, end, .. } => &self.bytes[start..end],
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
                return Ok(Text::Span {
                    start,
                    end: special,
                    ascii: !high,
                });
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
        if !overflowed {
            if let Some(value) = clinger_exact_f64(significand, exponent, positive) {
                return Ok(value);
            }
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
                                Text::Span { start, end, ascii } => {
                                    Cow::Borrowed(self.trusted_span(start, end, ascii)?)
                                }
                                Text::Scratch => Cow::Owned(scratch.clone()),
                            };
                            Some((text, None))
                        }
                        Some(fields) => match key {
                            Text::Span { start, end, ascii } => {
                                let key_str = self.trusted_span(start, end, ascii)?;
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
                    Text::Span { start, end, ascii } => Cow::Borrowed(scanner.trusted_span(start, end, ascii)?),
                    Text::Scratch => Cow::Owned(scratch.clone()),
                };
                Some((text, None))
            }
            Some((keys, fields)) => {
                let field = keys.resolve(position, scanner.text_bytes(&scratch, key));
                match (field, key) {
                    (None, _) => None,
                    (Some(idx), Text::Span { start, end, ascii }) => Some((
                        Cow::Borrowed(scanner.trusted_span(start, end, ascii)?),
                        Some(&fields[idx]),
                    )),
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
#[path = "json_tokenizer_tests.rs"]
mod tests;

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
