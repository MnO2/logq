//! Date and time functions: `date_part`, `time_bucket` (compiled once per query) and related helpers.

use crate::common;
use crate::common::types::Value;
use crate::execution::types::ExpressionError;
use crate::functions::registry::{Arity, BuiltinKernel, FunctionDef, FunctionRegistry, NullHandling, RegistryError};
use chrono::Datelike;
use chrono::NaiveDate;
use chrono::TimeDelta;
use chrono::TimeZone;
use chrono::Timelike;
use ordered_float::OrderedFloat;

/// Parsed local calendar fields and UTC offset of timestamp text ([`parse_timestamp_spellings`]).
#[derive(Clone, Copy, Debug)]
pub(crate) struct ParsedRfc3339 {
    pub(crate) year: i32,
    pub(crate) month: u32,
    pub(crate) day: u32,
    pub(crate) hour: u32,
    pub(crate) minute: u32,
    pub(crate) second: u32,
    pub(crate) nanos: u32,
    pub(crate) offset_secs: i32,
}

#[inline]
fn parse_2_digits(bytes: &[u8], i: usize) -> Option<u32> {
    let d0 = bytes[i].wrapping_sub(b'0');
    let d1 = bytes[i + 1].wrapping_sub(b'0');
    if d0 < 10 && d1 < 10 {
        Some(u32::from(d0) * 10 + u32::from(d1))
    } else {
        None
    }
}

#[inline]
fn is_leap_year(year: i32) -> bool {
    (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0)
}

#[inline]
fn days_in_month(year: i32, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(year) {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

/// Howard Hinnant's exact O(1) Gregorian civil date to days since 1970-01-01.
#[inline]
pub(crate) fn days_from_civil(year: i32, month: u32, day: u32) -> i64 {
    let y = i64::from(year) - i64::from(month <= 2);
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let m = i64::from(month);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + i64::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

impl ParsedRfc3339 {
    /// Converts this parsed timestamp to a `chrono::DateTime<FixedOffset>`.
    pub(crate) fn to_datetime(self) -> Result<chrono::DateTime<chrono::FixedOffset>, ExpressionError> {
        let offset = chrono::FixedOffset::east_opt(self.offset_secs).ok_or(ExpressionError::InvalidArguments)?;
        let date = NaiveDate::from_ymd_opt(self.year, self.month, self.day).ok_or(ExpressionError::InvalidArguments)?;
        let naive = date
            .and_hms_nano_opt(self.hour, self.minute, self.second, self.nanos)
            .ok_or(ExpressionError::InvalidArguments)?;
        offset
            .from_local_datetime(&naive)
            .single()
            .ok_or(ExpressionError::InvalidArguments)
    }

    /// Exact UTC whole seconds since Unix epoch when `self.offset_secs == 0`.
    #[inline]
    pub(crate) fn utc_secs(self) -> i64 {
        days_from_civil(self.year, self.month, self.day) * 86_400
            + i64::from(self.hour) * 3600
            + i64::from(self.minute) * 60
            + i64::from(self.second)
    }
}

/// The UTC offset that ends timestamp text, in seconds: none (UTC), `Z`/`z`, `±HH:MM`, `±HHMM`
/// or `±HH`, with hours `00`-`23` and minutes `00`-`59`.
#[inline]
fn parse_offset_suffix(suffix: &[u8]) -> Option<i32> {
    let (sign, digits) = match suffix {
        [] | [b'Z' | b'z'] => return Some(0),
        [sign @ (b'+' | b'-'), digits @ ..] => (*sign, digits),
        _ => return None,
    };
    let (hours, minutes) = match digits.len() {
        2 => (parse_2_digits(digits, 0)?, 0),
        4 => (parse_2_digits(digits, 0)?, parse_2_digits(digits, 2)?),
        5 if digits[2] == b':' => (parse_2_digits(digits, 0)?, parse_2_digits(digits, 3)?),
        _ => return None,
    };
    if hours > 23 || minutes > 59 {
        return None;
    }
    let magnitude = (hours * 3600 + minutes * 60) as i32;
    Some(if sign == b'+' { magnitude } else { -magnitude })
}

/// Timestamp text ([`parse_timestamp_spellings`]), read first by a fast ASCII path for the
/// usual RFC 3339 spellings (`Z` or `±HH:MM`, up to nine fraction digits), which keeps this
/// function small enough to inline into the column kernels; every other spelling goes on to
/// [`parse_timestamp_spellings`].
#[inline]
pub(crate) fn parse_rfc3339_bytes(bytes: &[u8]) -> Result<ParsedRfc3339, ExpressionError> {
    if bytes.len() >= 20
        && bytes[4] == b'-'
        && bytes[7] == b'-'
        && matches!(bytes[10], b'T' | b't' | b' ')
        && bytes[13] == b':'
        && bytes[16] == b':'
    {
        if let (Some(y_hi), Some(y_lo), Some(month), Some(day), Some(hour), Some(minute), Some(second)) = (
            parse_2_digits(bytes, 0),
            parse_2_digits(bytes, 2),
            parse_2_digits(bytes, 5),
            parse_2_digits(bytes, 8),
            parse_2_digits(bytes, 11),
            parse_2_digits(bytes, 14),
            parse_2_digits(bytes, 17),
        ) {
            let year = (y_hi * 100 + y_lo) as i32;
            if (1..=12).contains(&month)
                && day >= 1
                && day <= days_in_month(year, month)
                && hour <= 23
                && minute <= 59
                && second <= 59
            {
                let mut pos = 19usize;
                let mut nanos = 0u32;
                let mut frac_ok = true;
                if bytes.get(pos) == Some(&b'.') {
                    pos += 1;
                    let start = pos;
                    let mut scale = 100_000_000u32;
                    while let Some(&b) = bytes.get(pos) {
                        let d = b.wrapping_sub(b'0');
                        if d >= 10 {
                            break;
                        }
                        if scale > 0 {
                            nanos += u32::from(d) * scale;
                            scale /= 10;
                        } else {
                            // >9 fractional digits: the other spellings' path drops the rest.
                            frac_ok = false;
                            break;
                        }
                        pos += 1;
                    }
                    if pos == start {
                        frac_ok = false;
                    }
                }
                if frac_ok {
                    match bytes.get(pos) {
                        Some(b'Z' | b'z') if pos + 1 == bytes.len() => {
                            return Ok(ParsedRfc3339 {
                                year,
                                month,
                                day,
                                hour,
                                minute,
                                second,
                                nanos,
                                offset_secs: 0,
                            });
                        }
                        Some(&sign @ (b'+' | b'-')) if pos + 6 == bytes.len() && bytes[pos + 3] == b':' => {
                            if let (Some(oh), Some(om)) =
                                (parse_2_digits(bytes, pos + 1), parse_2_digits(bytes, pos + 4))
                            {
                                if oh <= 23 && om <= 59 {
                                    let mag = (oh * 3600 + om * 60) as i32;
                                    let offset_secs = if sign == b'+' { mag } else { -mag };
                                    return Ok(ParsedRfc3339 {
                                        year,
                                        month,
                                        day,
                                        hour,
                                        minute,
                                        second,
                                        nanos,
                                        offset_secs,
                                    });
                                }
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
    }
    parse_timestamp_spellings(bytes)
}

/// ISO 8601 / RFC 3339 timestamp text, the spellings DuckDB's `CAST(… AS TIMESTAMP)` reads: `YYYY-MM-DD`, optionally followed by `T`, `t` or a space and
/// `hh:mm:ss` with an optional `.` fraction, then an optional offset ([`parse_offset_suffix`]),
/// possibly after one space, so the text logq prints for a timestamp reads back.
/// No offset is UTC and a date alone its midnight, UTC; the first nine fraction digits are
/// kept and further ones dropped, as `chrono` drops them. A leap second (`:60`) and a comma
/// before the fraction are rejected, as DuckDB rejects them. Text this does not read goes to
/// `chrono`'s RFC 3339 reader ([`parse_rfc3339_slow`]), which adds the Unicode minus sign in
/// an `−HH:MM` offset. Out of line and cold, so that [`parse_rfc3339_bytes`] stays small and
/// its callers lay out the usual spellings as the hot path.
#[cold]
fn parse_timestamp_spellings(bytes: &[u8]) -> Result<ParsedRfc3339, ExpressionError> {
    if bytes.len() >= 19
        && bytes[4] == b'-'
        && bytes[7] == b'-'
        && matches!(bytes[10], b'T' | b't' | b' ')
        && bytes[13] == b':'
        && bytes[16] == b':'
    {
        if let (Some(y_hi), Some(y_lo), Some(month), Some(day), Some(hour), Some(minute), Some(second)) = (
            parse_2_digits(bytes, 0),
            parse_2_digits(bytes, 2),
            parse_2_digits(bytes, 5),
            parse_2_digits(bytes, 8),
            parse_2_digits(bytes, 11),
            parse_2_digits(bytes, 14),
            parse_2_digits(bytes, 17),
        ) {
            let year = (y_hi * 100 + y_lo) as i32;
            if (1..=12).contains(&month)
                && day >= 1
                && day <= days_in_month(year, month)
                && hour <= 23
                && minute <= 59
                && second <= 59
            {
                let mut pos = 19usize;
                let mut nanos = 0u32;
                let mut frac_ok = true;
                if bytes.get(pos) == Some(&b'.') {
                    pos += 1;
                    let start = pos;
                    let mut scale = 100_000_000u32;
                    while let Some(&b) = bytes.get(pos) {
                        let d = b.wrapping_sub(b'0');
                        if d >= 10 {
                            break;
                        }
                        // Digits past the ninth are dropped, as chrono drops them.
                        nanos += u32::from(d) * scale;
                        scale /= 10;
                        pos += 1;
                    }
                    if pos == start {
                        frac_ok = false;
                    }
                }
                if frac_ok {
                    // `Z`, the usual ending, first; then the other offsets, of which one space may
                    // precede a written one, as in the text logq prints for a timestamp
                    // (`2026-07-11 00:05:00 +00:00`).
                    let offset = if pos + 1 == bytes.len() && matches!(bytes[pos], b'Z' | b'z') {
                        Some(0)
                    } else {
                        match &bytes[pos..] {
                            [b' ', offset @ ..] if !offset.is_empty() => parse_offset_suffix(offset),
                            suffix => parse_offset_suffix(suffix),
                        }
                    };
                    if let Some(offset_secs) = offset {
                        return Ok(ParsedRfc3339 {
                            year,
                            month,
                            day,
                            hour,
                            minute,
                            second,
                            nanos,
                            offset_secs,
                        });
                    }
                }
            }
        }
    }
    // A date alone: its midnight, UTC.
    if bytes.len() == 10 && bytes[4] == b'-' && bytes[7] == b'-' {
        if let (Some(y_hi), Some(y_lo), Some(month), Some(day)) = (
            parse_2_digits(bytes, 0),
            parse_2_digits(bytes, 2),
            parse_2_digits(bytes, 5),
            parse_2_digits(bytes, 8),
        ) {
            let year = (y_hi * 100 + y_lo) as i32;
            if (1..=12).contains(&month) && day >= 1 && day <= days_in_month(year, month) {
                return Ok(ParsedRfc3339 {
                    year,
                    month,
                    day,
                    hour: 0,
                    minute: 0,
                    second: 0,
                    nanos: 0,
                    offset_secs: 0,
                });
            }
        }
    }
    parse_rfc3339_slow(bytes)
}

#[cold]
fn parse_rfc3339_slow(bytes: &[u8]) -> Result<ParsedRfc3339, ExpressionError> {
    let text = std::str::from_utf8(bytes).map_err(|_| ExpressionError::InvalidArguments)?;
    let dt = chrono::DateTime::parse_from_rfc3339(text).map_err(|_| ExpressionError::InvalidArguments)?;
    // chrono reads a leap second (`23:59:60`) as 59 seconds and a nanosecond count of a
    // second or more; DuckDB rejects it, and so does logq.
    if dt.nanosecond() >= 1_000_000_000 {
        return Err(ExpressionError::InvalidArguments);
    }
    Ok(ParsedRfc3339 {
        year: dt.year(),
        month: dt.month(),
        day: dt.day(),
        hour: dt.hour(),
        minute: dt.minute(),
        second: dt.second(),
        nanos: dt.nanosecond(),
        offset_secs: dt.offset().local_minus_utc(),
    })
}

/// Parses ISO 8601 / RFC 3339 timestamp text ([`parse_timestamp_spellings`]) into a `DateTime<FixedOffset>`.
#[inline]
pub(crate) fn parse_timestamp_str(s: &str) -> Result<chrono::DateTime<chrono::FixedOffset>, ExpressionError> {
    parse_rfc3339_bytes(s.as_bytes())?.to_datetime()
}

/// Extracts a `DateTime<FixedOffset>` from either `Value::DateTime` or an RFC 3339 `Value::String`.
#[inline]
fn extract_timestamp(value: &Value) -> Result<chrono::DateTime<chrono::FixedOffset>, ExpressionError> {
    match value {
        Value::DateTime(dt) => Ok(*dt),
        Value::String(s) => parse_timestamp_str(s),
        _ => Err(ExpressionError::InvalidArguments),
    }
}

/// A validated interval for repeated bucket evaluation. Buckets are aligned to
/// the timestamp's local clock, including offsets that are not whole hours.
#[derive(Debug)]
pub(crate) enum CompiledTimeBucket {
    Seconds(u32),
    Minutes(u32),
    Hours(u32),
    Days(u32),
}

impl CompiledTimeBucket {
    pub(crate) fn parse(interval: &str) -> Result<Self, ExpressionError> {
        use common::types::TimeIntervalUnit;
        let interval = common::types::parse_time_interval(interval)?;
        let n = interval.n;
        if n == 0 {
            return Err(ExpressionError::TimeIntervalZero);
        }
        match interval.unit {
            TimeIntervalUnit::Second if n <= 60 && 60 % n == 0 => Ok(Self::Seconds(n)),
            TimeIntervalUnit::Minute if n <= 60 && 60 % n == 0 => Ok(Self::Minutes(n)),
            TimeIntervalUnit::Hour if n <= 24 && 24 % n == 0 => Ok(Self::Hours(n)),
            TimeIntervalUnit::Day => Ok(Self::Days(n)),
            _ => Err(ExpressionError::TimeIntervalNotSupported),
        }
    }

    pub(crate) fn apply(
        &self,
        timestamp: &chrono::DateTime<chrono::FixedOffset>,
    ) -> Result<chrono::DateTime<chrono::FixedOffset>, ExpressionError> {
        let bucket = match self {
            Self::Seconds(n) => timestamp
                .with_nanosecond(0)
                .and_then(|dt| dt.with_second(dt.second() / n * n)),
            Self::Minutes(n) => timestamp
                .with_nanosecond(0)
                .and_then(|dt| dt.with_second(0))
                .and_then(|dt| dt.with_minute(dt.minute() / n * n)),
            Self::Hours(n) => timestamp
                .with_nanosecond(0)
                .and_then(|dt| dt.with_second(0))
                .and_then(|dt| dt.with_minute(0))
                .and_then(|dt| dt.with_hour(dt.hour() / n * n)),
            Self::Days(n) => {
                // `Datelike` reads the local date even when it is past chrono's last date or
                // before its first, where `date_naive` panics; a bucket outside them is `None`.
                let day = i64::from(timestamp.num_days_from_ce());
                let n = i64::from(*n);
                let bucket_day = day.div_euclid(n) * n;
                i32::try_from(bucket_day)
                    .ok()
                    .and_then(NaiveDate::from_num_days_from_ce_opt)
                    .and_then(|date| date.and_hms_opt(0, 0, 0))
                    .and_then(|midnight| timestamp.offset().from_local_datetime(&midnight).single())
            }
        };
        bucket.ok_or(ExpressionError::TimeIntervalNotSupported)
    }
}

pub fn register(registry: &mut FunctionRegistry) -> Result<(), RegistryError> {
    // date_part: extract a date component from a DateTime or RFC 3339 timestamp string
    registry.register_builtin(
        BuiltinKernel::DatePart,
        FunctionDef {
            name: "date_part".to_string(),
            arity: Arity::Exact(2),
            null_handling: NullHandling::Propagate,
            func: Box::new(|args| match &args[0] {
                Value::String(date_part_unit_str) => {
                    let dt = extract_timestamp(&args[1])?;
                    let date_part_unit = common::types::parse_date_part_unit(date_part_unit_str)?;

                    match date_part_unit {
                        common::types::DatePartUnit::Second => Ok(Value::Float(OrderedFloat::from(dt.second() as f64))),
                        common::types::DatePartUnit::Minute => Ok(Value::Float(OrderedFloat::from(dt.minute() as f64))),
                        common::types::DatePartUnit::Hour => Ok(Value::Float(OrderedFloat::from(dt.hour() as f64))),
                        common::types::DatePartUnit::Day => Ok(Value::Float(OrderedFloat::from(dt.day() as f64))),
                        common::types::DatePartUnit::Month => Ok(Value::Float(OrderedFloat::from(dt.month() as f64))),
                        common::types::DatePartUnit::Year => Ok(Value::Float(OrderedFloat::from(dt.year() as f64))),
                    }
                }
                _ => Err(ExpressionError::InvalidArguments),
            }),
        },
    )?;

    // time_bucket: scalar and batch execution share exactly the same bucketing rules.
    registry.register_builtin(
        BuiltinKernel::TimeBucket,
        FunctionDef {
            name: "time_bucket".to_string(),
            arity: Arity::Exact(2),
            null_handling: NullHandling::Propagate,
            func: Box::new(|args| match &args[0] {
                Value::String(interval) => {
                    let timestamp = extract_timestamp(&args[1])?;
                    CompiledTimeBucket::parse(interval)?
                        .apply(&timestamp)
                        .map(Value::DateTime)
                }
                _ => Err(ExpressionError::InvalidArguments),
            }),
        },
    )?;

    // year: extract year component from DateTime or RFC 3339 string
    registry.register(FunctionDef {
        name: "year".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| Ok(Value::Int(i64::from(extract_timestamp(&args[0])?.year())))),
    })?;

    // month: extract month (1-12)
    registry.register(FunctionDef {
        name: "month".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| Ok(Value::Int(i64::from(extract_timestamp(&args[0])?.month())))),
    })?;

    // day: extract day of month (1-31)
    registry.register(FunctionDef {
        name: "day".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| Ok(Value::Int(i64::from(extract_timestamp(&args[0])?.day())))),
    })?;

    // hour: extract hour (0-23)
    registry.register(FunctionDef {
        name: "hour".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| Ok(Value::Int(i64::from(extract_timestamp(&args[0])?.hour())))),
    })?;

    // minute: extract minute (0-59)
    registry.register(FunctionDef {
        name: "minute".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| Ok(Value::Int(i64::from(extract_timestamp(&args[0])?.minute())))),
    })?;

    // second: extract second (0-59)
    registry.register(FunctionDef {
        name: "second".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| Ok(Value::Int(i64::from(extract_timestamp(&args[0])?.second())))),
    })?;

    // millisecond: extract millisecond component
    registry.register(FunctionDef {
        name: "millisecond".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| {
            Ok(Value::Int(i64::from(
                extract_timestamp(&args[0])?.timestamp_subsec_millis(),
            )))
        }),
    })?;

    // quarter: extract quarter (1-4)
    registry.register(FunctionDef {
        name: "quarter".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| {
            Ok(Value::Int(i64::from(
                (extract_timestamp(&args[0])?.month() - 1) / 3 + 1,
            )))
        }),
    })?;

    // week: extract ISO week number
    registry.register(FunctionDef {
        name: "week".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| Ok(Value::Int(i64::from(extract_timestamp(&args[0])?.iso_week().week())))),
    })?;

    // day_of_week: day of week (1=Monday, 7=Sunday)
    registry.register(FunctionDef {
        name: "day_of_week".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| {
            Ok(Value::Int(
                i64::from(extract_timestamp(&args[0])?.weekday().num_days_from_monday()) + 1,
            ))
        }),
    })?;

    // day_of_year: day of year (1-366)
    registry.register(FunctionDef {
        name: "day_of_year".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| Ok(Value::Int(i64::from(extract_timestamp(&args[0])?.ordinal())))),
    })?;

    // date_add: date_add(unit, amount, timestamp) -> DateTime
    registry.register(FunctionDef {
        name: "date_add".to_string(),
        arity: Arity::Exact(3),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match (&args[0], &args[1]) {
            (Value::String(unit), Value::Int(amount)) => {
                let dt = extract_timestamp(&args[2])?;
                let duration = match unit.as_str() {
                    "second" => TimeDelta::try_seconds(*amount),
                    "minute" => TimeDelta::try_minutes(*amount),
                    "hour" => TimeDelta::try_hours(*amount),
                    "day" => TimeDelta::try_days(*amount),
                    _ => return Err(ExpressionError::InvalidArguments),
                };
                // An amount outside `TimeDelta` (±i64::MAX milliseconds) or a result outside
                // chrono's years -262143 to 262142 overflows, as checked Int64 arithmetic does.
                duration
                    .and_then(|duration| dt.checked_add_signed(duration))
                    .map(Value::DateTime)
                    .ok_or(ExpressionError::NumericOverflow)
            }
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // date_diff: date_diff(unit, start, end) -> Int
    registry.register(FunctionDef {
        name: "date_diff".to_string(),
        arity: Arity::Exact(3),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match &args[0] {
            Value::String(unit) => {
                let start = extract_timestamp(&args[1])?;
                let end = extract_timestamp(&args[2])?;
                let diff = end - start;
                let result = match unit.as_str() {
                    "second" => diff.num_seconds(),
                    "minute" => diff.num_minutes(),
                    "hour" => diff.num_hours(),
                    "day" => diff.num_days(),
                    _ => return Err(ExpressionError::InvalidArguments),
                };
                Ok(Value::Int(result))
            }
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // date_trunc: date_trunc(unit, timestamp) -> DateTime
    registry.register(FunctionDef {
        name: "date_trunc".to_string(),
        arity: Arity::Exact(2),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match &args[0] {
            Value::String(unit) => {
                let dt = extract_timestamp(&args[1])?;
                let truncated = match unit.as_str() {
                    "second" => dt.with_nanosecond(0),
                    "minute" => dt.with_nanosecond(0).and_then(|d| d.with_second(0)),
                    "hour" => dt
                        .with_nanosecond(0)
                        .and_then(|d| d.with_second(0))
                        .and_then(|d| d.with_minute(0)),
                    "day" => dt
                        .with_nanosecond(0)
                        .and_then(|d| d.with_second(0))
                        .and_then(|d| d.with_minute(0))
                        .and_then(|d| d.with_hour(0)),
                    _ => return Err(ExpressionError::InvalidArguments),
                };
                // Truncating only moves the instant back, so `None` means the local boundary
                // precedes chrono's first instant: an overflow, as for `date_add`.
                truncated.map(Value::DateTime).ok_or(ExpressionError::NumericOverflow)
            }
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // from_unixtime: from_unixtime(epoch) -> DateTime
    registry.register(FunctionDef {
        name: "from_unixtime".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match &args[0] {
            Value::Int(epoch) => {
                let fixed = chrono::DateTime::from_timestamp(*epoch, 0)
                    .ok_or(ExpressionError::InvalidArguments)?
                    .fixed_offset();
                Ok(Value::DateTime(fixed))
            }
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // to_unixtime: to_unixtime(timestamp) -> Int
    registry.register(FunctionDef {
        name: "to_unixtime".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| Ok(Value::Int(extract_timestamp(&args[0])?.timestamp()))),
    })?;

    // now: returns current DateTime
    registry.register(FunctionDef {
        name: "now".to_string(),
        arity: Arity::Exact(0),
        null_handling: NullHandling::Propagate,
        func: Box::new(|_args| Ok(Value::DateTime(chrono::Utc::now().fixed_offset()))),
    })?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::types::Value;
    use ordered_float::OrderedFloat;

    fn make_registry() -> FunctionRegistry {
        let mut r = FunctionRegistry::new();
        register(&mut r).unwrap();
        r
    }

    fn make_datetime(s: &str) -> Value {
        Value::DateTime(chrono::DateTime::parse_from_rfc3339(s).unwrap())
    }

    #[test]
    fn test_date_part_year() {
        let r = make_registry();
        let dt = make_datetime("2015-11-07T18:45:37.000000Z");
        assert_eq!(
            r.call("date_part", &[Value::String("year".to_string().into()), dt]),
            Ok(Value::Float(OrderedFloat(2015.0)))
        );
    }

    #[test]
    fn test_date_part_month() {
        let r = make_registry();
        let dt = make_datetime("2015-11-07T18:45:37.000000Z");
        assert_eq!(
            r.call("date_part", &[Value::String("month".to_string().into()), dt]),
            Ok(Value::Float(OrderedFloat(11.0)))
        );
    }

    #[test]
    fn test_date_part_day() {
        let r = make_registry();
        let dt = make_datetime("2015-11-07T18:45:37.000000Z");
        assert_eq!(
            r.call("date_part", &[Value::String("day".to_string().into()), dt]),
            Ok(Value::Float(OrderedFloat(7.0)))
        );
    }

    #[test]
    fn test_date_part_hour() {
        let r = make_registry();
        let dt = make_datetime("2015-11-07T18:45:37.000000Z");
        assert_eq!(
            r.call("date_part", &[Value::String("hour".to_string().into()), dt]),
            Ok(Value::Float(OrderedFloat(18.0)))
        );
    }

    #[test]
    fn test_date_part_minute() {
        let r = make_registry();
        let dt = make_datetime("2015-11-07T18:45:37.000000Z");
        assert_eq!(
            r.call("date_part", &[Value::String("minute".to_string().into()), dt]),
            Ok(Value::Float(OrderedFloat(45.0)))
        );
    }

    #[test]
    fn test_date_part_second() {
        let r = make_registry();
        let dt = make_datetime("2015-11-07T18:45:37.000000Z");
        assert_eq!(
            r.call("date_part", &[Value::String("second".to_string().into()), dt]),
            Ok(Value::Float(OrderedFloat(37.0)))
        );
    }

    #[test]
    fn test_date_part_null_propagation() {
        let r = make_registry();
        assert_eq!(
            r.call("date_part", &[Value::String("year".to_string().into()), Value::Null]),
            Ok(Value::Null)
        );
        assert_eq!(
            r.call("date_part", &[Value::String("year".to_string().into()), Value::Missing]),
            Ok(Value::Missing)
        );
    }

    #[test]
    fn test_time_bucket_5_minutes() {
        let r = make_registry();
        let dt = make_datetime("2015-11-07T18:45:37.691548Z");
        let expected = make_datetime("2015-11-07T18:45:00.000000Z");
        assert_eq!(
            r.call("time_bucket", &[Value::String("5 minutes".to_string().into()), dt]),
            Ok(expected)
        );
    }

    #[test]
    fn compiled_time_bucket_preserves_wall_clock_offset_and_fractional_rules() {
        let cases = [
            (
                "15s",
                "2026-04-07T10:13:47.987654321+05:45",
                "2026-04-07T10:13:45+05:45",
            ),
            ("5m", "2026-04-07T10:13:47.987654321+05:45", "2026-04-07T10:10:00+05:45"),
            ("2h", "2026-04-07T10:13:47.987654321+05:45", "2026-04-07T10:00:00+05:45"),
            ("1d", "2026-04-07T10:13:47.987654321+05:45", "2026-04-07T00:00:00+05:45"),
            (
                "2 days",
                "2015-11-01T18:45:37.691548-03:30",
                "2015-10-31T00:00:00-03:30",
            ),
            (
                "30s",
                "1969-12-31T23:59:59.999999999-03:30",
                "1969-12-31T23:59:30-03:30",
            ),
        ];
        let registry = make_registry();
        for (interval, input, expected) in cases {
            let dt = chrono::DateTime::parse_from_rfc3339(input).unwrap();
            let expected = chrono::DateTime::parse_from_rfc3339(expected).unwrap();
            let result = CompiledTimeBucket::parse(interval).unwrap().apply(&dt).unwrap();
            assert_eq!(result, expected);
            assert_eq!(result.offset(), expected.offset());
            assert_eq!(result.nanosecond(), 0);
            assert_eq!(
                registry.call("time_bucket", &[Value::String(interval.into()), Value::DateTime(dt)]),
                Ok(Value::DateTime(result))
            );
        }
    }

    #[test]
    fn compiled_time_bucket_matches_scalar_interval_errors() {
        let registry = make_registry();
        let timestamp = make_datetime("2026-04-07T10:13:47Z");
        for interval in ["0s", "7s", "13h", "1 month", "invalid"] {
            let error = CompiledTimeBucket::parse(interval).unwrap_err();
            assert_eq!(
                registry.call("time_bucket", &[Value::String(interval.into()), timestamp.clone()]),
                Err(error)
            );
        }
    }

    #[test]
    fn test_time_bucket_15_seconds() {
        let r = make_registry();
        let dt = make_datetime("2015-11-07T18:45:37.691548Z");
        let expected = make_datetime("2015-11-07T18:45:30.000000Z");
        assert_eq!(
            r.call("time_bucket", &[Value::String("15 seconds".to_string().into()), dt]),
            Ok(expected)
        );
    }

    #[test]
    fn test_time_bucket_2_hours() {
        let r = make_registry();
        let dt = make_datetime("2015-11-07T18:45:37.691548Z");
        let expected = make_datetime("2015-11-07T18:00:00.000000Z");
        assert_eq!(
            r.call("time_bucket", &[Value::String("2 hours".to_string().into()), dt]),
            Ok(expected)
        );
    }

    #[test]
    fn test_time_bucket_1_day_shorthand() {
        let r = make_registry();
        let dt = make_datetime("2015-11-07T18:45:37.691548Z");
        let expected = make_datetime("2015-11-07T00:00:00.000000Z");
        assert_eq!(
            r.call("time_bucket", &[Value::String("1d".to_string().into()), dt]),
            Ok(expected)
        );
    }

    #[test]
    fn test_time_bucket_2_days_crosses_a_month_boundary() {
        let r = make_registry();
        let dt = make_datetime("2015-11-01T18:45:37.691548Z");
        let expected = make_datetime("2015-10-31T00:00:00.000000Z");
        assert_eq!(
            r.call("time_bucket", &[Value::String("2 days".to_string().into()), dt]),
            Ok(expected)
        );
    }

    #[test]
    fn test_time_bucket_zero_interval() {
        let r = make_registry();
        let dt = make_datetime("2015-11-07T18:45:37.691548Z");
        assert_eq!(
            r.call("time_bucket", &[Value::String("0 second".to_string().into()), dt]),
            Err(ExpressionError::TimeIntervalZero)
        );
    }

    #[test]
    fn test_time_bucket_unsupported_interval() {
        let r = make_registry();
        let dt = make_datetime("2015-11-07T18:45:37.691548Z");
        assert_eq!(
            r.call("time_bucket", &[Value::String("7 seconds".to_string().into()), dt]),
            Err(ExpressionError::TimeIntervalNotSupported)
        );
    }

    #[test]
    fn test_time_bucket_null_propagation() {
        let r = make_registry();
        assert_eq!(
            r.call(
                "time_bucket",
                &[Value::String("5 minutes".to_string().into()), Value::Null]
            ),
            Ok(Value::Null)
        );
        assert_eq!(
            r.call(
                "time_bucket",
                &[Value::String("5 minutes".to_string().into()), Value::Missing]
            ),
            Ok(Value::Missing)
        );
    }

    #[test]
    fn test_year() {
        let r = make_registry();
        let dt = make_datetime("2023-06-15T10:30:45Z");
        assert_eq!(r.call("year", &[dt]), Ok(Value::Int(2023)));
    }

    #[test]
    fn test_month() {
        let r = make_registry();
        let dt = make_datetime("2023-06-15T10:30:45Z");
        assert_eq!(r.call("month", &[dt]), Ok(Value::Int(6)));
    }

    #[test]
    fn test_day() {
        let r = make_registry();
        let dt = make_datetime("2023-06-15T10:30:45Z");
        assert_eq!(r.call("day", &[dt]), Ok(Value::Int(15)));
    }

    #[test]
    fn test_hour() {
        let r = make_registry();
        let dt = make_datetime("2023-06-15T10:30:45Z");
        assert_eq!(r.call("hour", &[dt]), Ok(Value::Int(10)));
    }

    #[test]
    fn test_minute() {
        let r = make_registry();
        let dt = make_datetime("2023-06-15T10:30:45Z");
        assert_eq!(r.call("minute", &[dt]), Ok(Value::Int(30)));
    }

    #[test]
    fn test_second() {
        let r = make_registry();
        let dt = make_datetime("2023-06-15T10:30:45Z");
        assert_eq!(r.call("second", &[dt]), Ok(Value::Int(45)));
    }

    #[test]
    fn test_millisecond() {
        let r = make_registry();
        let dt = make_datetime("2023-06-15T10:30:45.123Z");
        assert_eq!(r.call("millisecond", &[dt]), Ok(Value::Int(123)));
    }

    #[test]
    fn test_quarter() {
        let r = make_registry();
        let dt = make_datetime("2023-06-15T10:30:45Z");
        assert_eq!(r.call("quarter", &[dt]), Ok(Value::Int(2)));
    }

    #[test]
    fn test_week() {
        let r = make_registry();
        let dt = make_datetime("2023-06-15T10:30:45Z");
        let result = r.call("week", &[dt]);
        assert!(result.is_ok());
        if let Ok(Value::Int(w)) = result {
            assert!((1..=53).contains(&w));
        }
    }

    #[test]
    fn test_day_of_week() {
        let r = make_registry();
        let dt = make_datetime("2023-06-15T10:30:45Z"); // Thursday
        assert_eq!(r.call("day_of_week", &[dt]), Ok(Value::Int(4))); // Thu = 4
    }

    #[test]
    fn test_day_of_year() {
        let r = make_registry();
        let dt = make_datetime("2023-06-15T10:30:45Z");
        let result = r.call("day_of_year", &[dt]);
        assert!(result.is_ok());
        if let Ok(Value::Int(d)) = result {
            assert!((1..=366).contains(&d));
        }
    }

    #[test]
    fn test_date_trunc_hour() {
        let r = make_registry();
        let dt = make_datetime("2023-06-15T10:30:45Z");
        let expected = make_datetime("2023-06-15T10:00:00Z");
        assert_eq!(r.call("date_trunc", &[Value::String("hour".into()), dt]), Ok(expected));
    }

    #[test]
    fn test_date_trunc_minute() {
        let r = make_registry();
        let dt = make_datetime("2023-06-15T10:30:45Z");
        let expected = make_datetime("2023-06-15T10:30:00Z");
        assert_eq!(
            r.call("date_trunc", &[Value::String("minute".into()), dt]),
            Ok(expected)
        );
    }

    #[test]
    fn test_date_trunc_day() {
        let r = make_registry();
        let dt = make_datetime("2023-06-15T10:30:45Z");
        let expected = make_datetime("2023-06-15T00:00:00Z");
        assert_eq!(r.call("date_trunc", &[Value::String("day".into()), dt]), Ok(expected));
    }

    #[test]
    fn test_date_trunc_second() {
        let r = make_registry();
        let dt = make_datetime("2023-06-15T10:30:45.123Z");
        let expected = make_datetime("2023-06-15T10:30:45Z");
        assert_eq!(
            r.call("date_trunc", &[Value::String("second".into()), dt]),
            Ok(expected)
        );
    }

    #[test]
    fn test_date_add_day() {
        let r = make_registry();
        let dt = make_datetime("2023-06-15T10:30:45Z");
        let expected = make_datetime("2023-06-17T10:30:45Z");
        assert_eq!(
            r.call("date_add", &[Value::String("day".into()), Value::Int(2), dt]),
            Ok(expected)
        );
    }

    #[test]
    fn test_date_add_hour() {
        let r = make_registry();
        let dt = make_datetime("2023-06-15T10:30:45Z");
        let expected = make_datetime("2023-06-15T13:30:45Z");
        assert_eq!(
            r.call("date_add", &[Value::String("hour".into()), Value::Int(3), dt]),
            Ok(expected)
        );
    }

    #[test]
    fn test_date_add_minute() {
        let r = make_registry();
        let dt = make_datetime("2023-06-15T10:30:45Z");
        let expected = make_datetime("2023-06-15T10:45:45Z");
        assert_eq!(
            r.call("date_add", &[Value::String("minute".into()), Value::Int(15), dt]),
            Ok(expected)
        );
    }

    #[test]
    fn test_date_add_second() {
        let r = make_registry();
        let dt = make_datetime("2023-06-15T10:30:45Z");
        let expected = make_datetime("2023-06-15T10:31:15Z");
        assert_eq!(
            r.call("date_add", &[Value::String("second".into()), Value::Int(30), dt]),
            Ok(expected)
        );
    }

    #[test]
    fn test_date_diff_day() {
        let r = make_registry();
        let start = make_datetime("2023-06-15T10:30:45Z");
        let end = make_datetime("2023-06-20T10:30:45Z");
        assert_eq!(
            r.call("date_diff", &[Value::String("day".into()), start, end]),
            Ok(Value::Int(5))
        );
    }

    #[test]
    fn test_date_diff_hour() {
        let r = make_registry();
        let start = make_datetime("2023-06-15T10:30:45Z");
        let end = make_datetime("2023-06-15T13:30:45Z");
        assert_eq!(
            r.call("date_diff", &[Value::String("hour".into()), start, end]),
            Ok(Value::Int(3))
        );
    }

    #[test]
    fn test_date_diff_minute() {
        let r = make_registry();
        let start = make_datetime("2023-06-15T10:30:45Z");
        let end = make_datetime("2023-06-15T10:45:45Z");
        assert_eq!(
            r.call("date_diff", &[Value::String("minute".into()), start, end]),
            Ok(Value::Int(15))
        );
    }

    #[test]
    fn test_date_diff_second() {
        let r = make_registry();
        let start = make_datetime("2023-06-15T10:30:45Z");
        let end = make_datetime("2023-06-15T10:31:15Z");
        assert_eq!(
            r.call("date_diff", &[Value::String("second".into()), start, end]),
            Ok(Value::Int(30))
        );
    }

    #[test]
    fn test_to_unixtime() {
        let r = make_registry();
        let dt = make_datetime("2023-06-15T10:30:45Z");
        let result = r.call("to_unixtime", &[dt]);
        assert!(result.is_ok());
        if let Ok(Value::Int(ts)) = result {
            assert!(ts > 0);
        }
    }

    #[test]
    fn test_from_unixtime() {
        let r = make_registry();
        // First get the unix timestamp for a known datetime
        let dt = make_datetime("2023-06-15T10:30:45Z");
        let ts = if let Ok(Value::Int(ts)) = r.call("to_unixtime", std::slice::from_ref(&dt)) {
            ts
        } else {
            panic!("to_unixtime failed");
        };
        // Convert back
        let result = r.call("from_unixtime", &[Value::Int(ts)]);
        assert!(result.is_ok());
        if let Ok(Value::DateTime(result_dt)) = result {
            // Should match the original (minus sub-second precision)
            assert_eq!(result_dt.year(), 2023);
            assert_eq!(result_dt.month(), 6);
            assert_eq!(result_dt.day(), 15);
            assert_eq!(result_dt.hour(), 10);
            assert_eq!(result_dt.minute(), 30);
            assert_eq!(result_dt.second(), 45);
        } else {
            panic!("Expected DateTime");
        }
    }

    #[test]
    fn test_now() {
        let r = make_registry();
        let result = r.call("now", &[]);
        assert!(result.is_ok());
        // Just verify it returns a DateTime
        if let Ok(Value::DateTime(_)) = result {
            // ok
        } else {
            panic!("Expected DateTime");
        }
    }

    #[test]
    fn iso_string_timestamps_work_across_all_datetime_functions_and_reject_invalid() {
        let r = make_registry();
        let utc_str = Value::String("2024-02-29T18:45:37.125000Z".into());
        let utc_dt = make_datetime("2024-02-29T18:45:37.125000Z");
        let offset_str = Value::String("2024-02-29T18:45:37+02:00".into());
        let offset_dt = make_datetime("2024-02-29T18:45:37+02:00");
        let end_str = Value::String("2024-03-01T18:45:37Z".into());
        let end_dt = make_datetime("2024-03-01T18:45:37Z");

        for (ts_str, ts_dt) in [(&utc_str, &utc_dt), (&offset_str, &offset_dt)] {
            for unit in ["year", "month", "day", "hour", "minute", "second"] {
                assert_eq!(
                    r.call("date_part", &[Value::String(unit.into()), ts_str.clone()]),
                    r.call("date_part", &[Value::String(unit.into()), ts_dt.clone()]),
                    "date_part({unit}, {ts_str:?})"
                );
            }
            for interval in ["5 seconds", "5m", "2 hours", "1d"] {
                assert_eq!(
                    r.call("time_bucket", &[Value::String(interval.into()), ts_str.clone()]),
                    r.call("time_bucket", &[Value::String(interval.into()), ts_dt.clone()]),
                    "time_bucket({interval}, {ts_str:?})"
                );
            }
            for unary in [
                "year",
                "month",
                "day",
                "hour",
                "minute",
                "second",
                "millisecond",
                "quarter",
                "week",
                "day_of_week",
                "day_of_year",
                "to_unixtime",
            ] {
                assert_eq!(
                    r.call(unary, std::slice::from_ref(ts_str)),
                    r.call(unary, std::slice::from_ref(ts_dt)),
                    "{unary}({ts_str:?})"
                );
            }
            for unit in ["second", "minute", "hour", "day"] {
                assert_eq!(
                    r.call("date_trunc", &[Value::String(unit.into()), ts_str.clone()]),
                    r.call("date_trunc", &[Value::String(unit.into()), ts_dt.clone()]),
                    "date_trunc({unit}, {ts_str:?})"
                );
                assert_eq!(
                    r.call("date_add", &[Value::String(unit.into()), Value::Int(3), ts_str.clone()]),
                    r.call("date_add", &[Value::String(unit.into()), Value::Int(3), ts_dt.clone()]),
                    "date_add({unit}, {ts_str:?})"
                );
            }
        }
        assert_eq!(
            r.call("date_diff", &[Value::String("hour".into()), utc_str.clone(), end_str]),
            r.call("date_diff", &[Value::String("hour".into()), utc_dt, end_dt]),
        );

        // Space-separated RFC 3339 also accepted by chrono::parse_from_rfc3339.
        assert_eq!(
            r.call(
                "date_part",
                &[
                    Value::String("hour".into()),
                    Value::String("2026-07-11 09:15:00Z".into())
                ]
            ),
            Ok(Value::Float(OrderedFloat(9.0)))
        );

        // Invalid strings return InvalidArguments cleanly.
        for bad in ["not-a-timestamp", "2023-02-29T00:00:00Z", "2026-13-01T00:00:00Z", ""] {
            assert_eq!(
                r.call("time_bucket", &[Value::String("5m".into()), Value::String(bad.into())]),
                Err(ExpressionError::InvalidArguments),
                "bad={bad:?}"
            );
            assert_eq!(
                r.call("date_part", &[Value::String("hour".into()), Value::String(bad.into())]),
                Err(ExpressionError::InvalidArguments),
                "bad={bad:?}"
            );
        }
    }

    /// chrono's first instant (`-262143-01-01T00:00:00Z`) seen at a UTC offset of `offset_secs`.
    fn first_instant(offset_secs: i32) -> chrono::DateTime<chrono::FixedOffset> {
        chrono::DateTime::<chrono::Utc>::MIN_UTC.with_timezone(&chrono::FixedOffset::east_opt(offset_secs).unwrap())
    }

    /// chrono's last instant (`+262142-12-31T23:59:59.999999999Z`) seen at a UTC offset of
    /// `offset_secs`.
    fn last_instant(offset_secs: i32) -> chrono::DateTime<chrono::FixedOffset> {
        chrono::DateTime::<chrono::Utc>::MAX_UTC.with_timezone(&chrono::FixedOffset::east_opt(offset_secs).unwrap())
    }

    /// A UTC instant of a year that RFC 3339's four digits cannot spell.
    fn utc(
        year: i32,
        month: u32,
        day: u32,
        hour: u32,
        minute: u32,
        second: u32,
    ) -> chrono::DateTime<chrono::FixedOffset> {
        NaiveDate::from_ymd_opt(year, month, day)
            .and_then(|date| date.and_hms_opt(hour, minute, second))
            .unwrap()
            .and_utc()
            .fixed_offset()
    }

    /// An amount outside chrono's `TimeDelta` (±`i64::MAX` milliseconds), or a result outside
    /// its timestamp range (years -262143 to 262142), is an overflow, as an `Int64` result
    /// outside its range is. Both used to panic in chrono and abort the process.
    #[test]
    fn date_add_out_of_range_is_numeric_overflow() {
        let r = make_registry();
        let text = "2019-06-07T18:45:31.000001Z";
        for timestamp in [make_datetime(text), Value::String(text.into())] {
            for (unit, amount) in [
                // Outside `TimeDelta`.
                ("second", i64::MAX),
                ("second", i64::MIN),
                ("second", i64::MAX / 1_000 + 1),
                ("minute", i64::MAX),
                ("minute", i64::MIN),
                ("hour", i64::MAX / 3_600),
                ("hour", i64::MIN),
                ("day", 9_000_000_000_000),
                ("day", i64::MAX),
                ("day", i64::MIN),
                // Inside `TimeDelta`, past the last or before the first instant.
                ("second", i64::MAX / 1_000),
                ("second", -(i64::MAX / 1_000)),
                ("day", 100_000_000),
                ("day", -100_000_000),
            ] {
                assert_eq!(
                    r.call(
                        "date_add",
                        &[Value::String(unit.into()), Value::Int(amount), timestamp.clone()]
                    ),
                    Err(ExpressionError::NumericOverflow),
                    "date_add({unit}, {amount}, {timestamp:?})"
                );
            }
        }
    }

    /// `date_add` reaches the first and the last whole second of the range exactly, keeping
    /// the timestamp's offset; one second further overflows.
    #[test]
    fn date_add_reaches_the_ends_of_the_timestamp_range() {
        let r = make_registry();
        let start = chrono::DateTime::parse_from_rfc3339("2019-06-07T18:45:31+01:00").unwrap();
        let first = first_instant(3_600);
        let last = last_instant(3_600).with_nanosecond(0).unwrap();
        for (end, step) in [(first, -1), (last, 1)] {
            let amount = end.timestamp() - start.timestamp();
            let reached = r.call(
                "date_add",
                &[
                    Value::String("second".into()),
                    Value::Int(amount),
                    Value::DateTime(start),
                ],
            );
            assert_eq!(reached, Ok(Value::DateTime(end)));
            let Ok(Value::DateTime(reached)) = reached else {
                unreachable!()
            };
            assert_eq!(reached.offset(), start.offset());
            assert_eq!(
                r.call(
                    "date_add",
                    &[
                        Value::String("second".into()),
                        Value::Int(amount + step),
                        Value::DateTime(start),
                    ]
                ),
                Err(ExpressionError::NumericOverflow)
            );
        }
    }

    /// Truncating the local clock moves the instant back by at most a day, which leaves the
    /// range when the instant is within one UTC offset of the first instant: an overflow, as
    /// `date_add` before the first instant is. `date_trunc` used to unwrap it and panic.
    #[test]
    fn date_trunc_before_the_first_instant_is_numeric_overflow() {
        let r = make_registry();
        for (offset_secs, in_range) in [
            // The local clock reads 01:00 on chrono's first date.
            (3_600, &["second", "minute", "hour"][..]),
            // 00:30: the hour boundary is half an hour before the first instant.
            (1_800, &["second", "minute"][..]),
            // 23:00 on the day before chrono's first date.
            (-3_600, &["second", "minute", "hour"][..]),
        ] {
            let timestamp = first_instant(offset_secs);
            for unit in ["second", "minute", "hour", "day"] {
                let expected = if in_range.contains(&unit) {
                    Ok(Value::DateTime(timestamp))
                } else {
                    Err(ExpressionError::NumericOverflow)
                };
                assert_eq!(
                    r.call("date_trunc", &[Value::String(unit.into()), Value::DateTime(timestamp)]),
                    expected,
                    "date_trunc({unit}, {timestamp:?})"
                );
            }
        }
        // At the last instant truncation stays in range, past chrono's last date included.
        let last = last_instant(3_600);
        for (unit, expected) in [
            ("second", utc(262_142, 12, 31, 23, 59, 59)),
            ("minute", utc(262_142, 12, 31, 23, 59, 0)),
            ("hour", utc(262_142, 12, 31, 23, 0, 0)),
            ("day", utc(262_142, 12, 31, 23, 0, 0)),
        ] {
            assert_eq!(
                r.call("date_trunc", &[Value::String(unit.into()), Value::DateTime(last)]),
                Ok(Value::DateTime(expected)),
                "date_trunc({unit}, {last:?})"
            );
        }
    }

    /// A day bucket reads the local date without panicking when the local clock is past
    /// chrono's last date or before its first; a bucket outside the range is the error the
    /// shorter intervals already return there.
    #[test]
    fn time_bucket_days_outside_the_local_date_range_are_errors() {
        let r = make_registry();
        for timestamp in [last_instant(3_600), first_instant(-3_600)] {
            assert_eq!(
                r.call("time_bucket", &[Value::String("1d".into()), Value::DateTime(timestamp)]),
                Err(ExpressionError::TimeIntervalNotSupported),
                "{timestamp:?}"
            );
        }
        // The last whole day of the range buckets as before.
        let last_day = last_instant(0);
        let midnight = utc(262_142, 12, 31, 0, 0, 0);
        assert_eq!(
            r.call("time_bucket", &[Value::String("1d".into()), Value::DateTime(last_day)]),
            Ok(Value::DateTime(midnight))
        );
    }

    /// The first and last instants are less than `TimeDelta::MAX` apart, so `date_diff`
    /// cannot overflow in any unit (chrono's `signed_duration_since` is always in range).
    #[test]
    fn date_diff_spans_the_whole_timestamp_range() {
        let r = make_registry();
        let (first, last) = (first_instant(3_600), last_instant(-3_600));
        let seconds = last.timestamp() - first.timestamp();
        for (unit, per) in [("second", 1), ("minute", 60), ("hour", 3_600), ("day", 86_400)] {
            assert_eq!(
                r.call(
                    "date_diff",
                    &[
                        Value::String(unit.into()),
                        Value::DateTime(first),
                        Value::DateTime(last),
                    ]
                ),
                Ok(Value::Int(seconds / per)),
                "{unit}"
            );
            assert_eq!(
                r.call(
                    "date_diff",
                    &[
                        Value::String(unit.into()),
                        Value::DateTime(last),
                        Value::DateTime(first),
                    ]
                ),
                Ok(Value::Int(-seconds / per)),
                "{unit}"
            );
        }
    }

    /// No date or time function panics: each one over the ends of the range at several
    /// offsets, leap seconds, extreme amounts and epochs, every unit and several intervals
    /// returns a value or an error.
    #[test]
    fn date_functions_return_values_or_errors_on_extreme_arguments() {
        let r = make_registry();
        let mut timestamps = vec![
            // Leap seconds (chrono represents :60 as 59 s and 1e9+ ns). Timestamp text rejects
            // them, but CLF timestamps still read them, so they are built as timestamps.
            make_datetime("2016-12-31T23:59:60.5+01:00"),
            make_datetime("2016-12-31T23:59:60Z"),
            Value::String("0000-01-01T00:00:00+23:59".into()),
            Value::String("9999-12-31T23:59:59.999999999-23:59".into()),
            make_datetime("2019-06-07T18:45:31.000001Z"),
        ];
        for offset_secs in [-86_399, -3_600, -1_800, 0, 1_800, 3_600, 86_399] {
            for timestamp in [first_instant(offset_secs), last_instant(offset_secs)] {
                timestamps.push(Value::DateTime(timestamp));
            }
        }
        let limit = i64::MAX / 1_000;
        let span = last_instant(0).timestamp() - first_instant(0).timestamp();
        let amounts = [
            i64::MIN,
            -limit - 1,
            -limit,
            -span,
            -1,
            0,
            1,
            span,
            limit,
            limit + 1,
            i64::MAX,
        ];
        let units = ["second", "minute", "hour", "day", "week"];
        let intervals = ["1s", "15s", "1m", "5m", "1h", "2h", "1d", "2d", "7d", "4294967295d"];
        let unary = [
            "year",
            "month",
            "day",
            "hour",
            "minute",
            "second",
            "millisecond",
            "quarter",
            "week",
            "day_of_week",
            "day_of_year",
            "to_unixtime",
        ];

        let mut panicked = Vec::new();
        let mut call = |name: &str, args: Vec<Value>| {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| r.call(name, &args)));
            if result.is_err() {
                panicked.push(format!("{name}{args:?}"));
            }
        };
        for timestamp in &timestamps {
            for name in unary {
                call(name, vec![timestamp.clone()]);
            }
            for unit in ["year", "month", "day", "hour", "minute", "second"] {
                call("date_part", vec![Value::String(unit.into()), timestamp.clone()]);
            }
            for interval in intervals {
                call("time_bucket", vec![Value::String(interval.into()), timestamp.clone()]);
            }
            for unit in units {
                call("date_trunc", vec![Value::String(unit.into()), timestamp.clone()]);
                for amount in amounts {
                    call(
                        "date_add",
                        vec![Value::String(unit.into()), Value::Int(amount), timestamp.clone()],
                    );
                }
                for other in &timestamps {
                    call(
                        "date_diff",
                        vec![Value::String(unit.into()), timestamp.clone(), other.clone()],
                    );
                }
            }
        }
        for epoch in amounts
            .into_iter()
            .chain([first_instant(0).timestamp(), last_instant(0).timestamp()])
        {
            call("from_unixtime", vec![Value::Int(epoch)]);
        }
        assert!(
            panicked.is_empty(),
            "{} calls panicked:\n{}",
            panicked.len(),
            panicked.join("\n")
        );
    }
}
