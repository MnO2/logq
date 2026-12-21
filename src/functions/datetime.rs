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

/// Extract a `DatePartUnit` from a validated `chrono::DateTime<FixedOffset>` (shared by
/// scalar `date_part` and batch `DateTime` column kernels).
#[inline]
pub(crate) fn extract_date_part(unit: common::types::DatePartUnit, dt: &chrono::DateTime<chrono::FixedOffset>) -> f64 {
    use common::types::DatePartUnit;
    match unit {
        DatePartUnit::Millisecond => dt.timestamp_subsec_millis() as f64,
        DatePartUnit::Second => dt.second() as f64,
        DatePartUnit::Minute => dt.minute() as f64,
        DatePartUnit::Hour => dt.hour() as f64,
        DatePartUnit::Day => dt.day() as f64,
        DatePartUnit::Week => dt.iso_week().week() as f64,
        DatePartUnit::Month => dt.month() as f64,
        DatePartUnit::Quarter => ((dt.month() - 1) / 3 + 1) as f64,
        DatePartUnit::Year => dt.year() as f64,
        DatePartUnit::Dow => dt.weekday().num_days_from_sunday() as f64,
        DatePartUnit::IsoDow => (dt.weekday().num_days_from_monday() + 1) as f64,
        DatePartUnit::Doy => dt.ordinal() as f64,
        DatePartUnit::Epoch => dt.timestamp() as f64 + f64::from(dt.timestamp_subsec_nanos()) / 1_000_000_000.0,
    }
}

/// Extract a `DatePartUnit` directly from parsed RFC 3339 calendar fields without constructing
/// a `DateTime<FixedOffset>` (used by batch `Utf8` / `DictUtf8` kernels).
#[inline]
pub(crate) fn extract_parsed_date_part(unit: common::types::DatePartUnit, p: ParsedRfc3339) -> f64 {
    use common::types::DatePartUnit;
    match unit {
        DatePartUnit::Millisecond => (p.nanos / 1_000_000) as f64,
        DatePartUnit::Second => p.second as f64,
        DatePartUnit::Minute => p.minute as f64,
        DatePartUnit::Hour => p.hour as f64,
        DatePartUnit::Day => p.day as f64,
        DatePartUnit::Week => NaiveDate::from_ymd_opt(p.year, p.month, p.day)
            .expect("validated date")
            .iso_week()
            .week() as f64,
        DatePartUnit::Month => p.month as f64,
        DatePartUnit::Quarter => ((p.month - 1) / 3 + 1) as f64,
        DatePartUnit::Year => p.year as f64,
        DatePartUnit::Dow => NaiveDate::from_ymd_opt(p.year, p.month, p.day)
            .expect("validated date")
            .weekday()
            .num_days_from_sunday() as f64,
        DatePartUnit::IsoDow => {
            (NaiveDate::from_ymd_opt(p.year, p.month, p.day)
                .expect("validated date")
                .weekday()
                .num_days_from_monday()
                + 1) as f64
        }
        DatePartUnit::Doy => NaiveDate::from_ymd_opt(p.year, p.month, p.day)
            .expect("validated date")
            .ordinal() as f64,
        DatePartUnit::Epoch => (p.utc_secs() - i64::from(p.offset_secs)) as f64 + f64::from(p.nanos) / 1_000_000_000.0,
    }
}

/// Apply `date_add(unit, amount, dt)` preserving `dt`'s offset and checked overflow rules.
pub(crate) fn apply_date_add(
    parsed_unit: common::types::DatePartUnit,
    amount: i64,
    dt: chrono::DateTime<chrono::FixedOffset>,
) -> Result<chrono::DateTime<chrono::FixedOffset>, ExpressionError> {
    use common::types::DatePartUnit;
    let add_months = |months: i64| -> Option<chrono::DateTime<chrono::FixedOffset>> {
        let cur_months = i64::from(dt.year()) * 12 + i64::from(dt.month() - 1);
        let total_months = cur_months.checked_add(months)?;
        let new_year = i32::try_from(total_months.div_euclid(12)).ok()?;
        let new_month = (total_months.rem_euclid(12) + 1) as u32;
        let new_day = dt.day().min(days_in_month(new_year, new_month));
        let day_delta =
            days_from_civil(new_year, new_month, new_day) - days_from_civil(dt.year(), dt.month(), dt.day());
        TimeDelta::try_days(day_delta).and_then(|delta| dt.checked_add_signed(delta))
    };
    let shifted = match parsed_unit {
        DatePartUnit::Second => TimeDelta::try_seconds(amount).and_then(|d| dt.checked_add_signed(d)),
        DatePartUnit::Minute => TimeDelta::try_minutes(amount).and_then(|d| dt.checked_add_signed(d)),
        DatePartUnit::Hour => TimeDelta::try_hours(amount).and_then(|d| dt.checked_add_signed(d)),
        DatePartUnit::Day => TimeDelta::try_days(amount).and_then(|d| dt.checked_add_signed(d)),
        DatePartUnit::Week => amount
            .checked_mul(7)
            .and_then(TimeDelta::try_days)
            .and_then(|d| dt.checked_add_signed(d)),
        DatePartUnit::Month => add_months(amount),
        DatePartUnit::Quarter => amount.checked_mul(3).and_then(add_months),
        DatePartUnit::Year => amount.checked_mul(12).and_then(add_months),
        _ => return Err(ExpressionError::InvalidArguments),
    };
    shifted.ok_or(ExpressionError::NumericOverflow)
}

/// Apply `date_diff(unit, start, end)` returning elapsed whole units truncated toward zero.
pub(crate) fn apply_date_diff(
    parsed_unit: common::types::DatePartUnit,
    start: chrono::DateTime<chrono::FixedOffset>,
    end: chrono::DateTime<chrono::FixedOffset>,
) -> Result<i64, ExpressionError> {
    use common::types::DatePartUnit;
    let diff = end - start;
    match parsed_unit {
        DatePartUnit::Second => Ok(diff.num_seconds()),
        DatePartUnit::Minute => Ok(diff.num_minutes()),
        DatePartUnit::Hour => Ok(diff.num_hours()),
        DatePartUnit::Day => Ok(diff.num_days()),
        DatePartUnit::Week => Ok(diff.num_weeks()),
        _ => Err(ExpressionError::InvalidArguments),
    }
}

/// Apply `date_trunc(unit, dt)` preserving `dt`'s offset and checked overflow rules.
pub(crate) fn apply_date_trunc(
    parsed_unit: common::types::DatePartUnit,
    dt: chrono::DateTime<chrono::FixedOffset>,
) -> Result<chrono::DateTime<chrono::FixedOffset>, ExpressionError> {
    use common::types::DatePartUnit;
    let truncate_day = || {
        dt.with_nanosecond(0)
            .and_then(|d| d.with_second(0))
            .and_then(|d| d.with_minute(0))
            .and_then(|d| d.with_hour(0))
    };
    let truncate_days_back =
        |days_back: i64| truncate_day().and_then(|d| d.checked_sub_signed(TimeDelta::days(days_back)));
    let truncated = match parsed_unit {
        DatePartUnit::Second => dt.with_nanosecond(0),
        DatePartUnit::Minute => dt.with_nanosecond(0).and_then(|d| d.with_second(0)),
        DatePartUnit::Hour => dt
            .with_nanosecond(0)
            .and_then(|d| d.with_second(0))
            .and_then(|d| d.with_minute(0)),
        DatePartUnit::Day => truncate_day(),
        // ISO week starts on Monday 00:00:00 in the timestamp's local offset.
        DatePartUnit::Week => truncate_days_back(i64::from(dt.weekday().num_days_from_monday())),
        DatePartUnit::Month => truncate_days_back(i64::from(dt.day() - 1)),
        DatePartUnit::Quarter => {
            let q_start_month = ((dt.month() - 1) / 3) * 3 + 1;
            let days_back =
                days_from_civil(dt.year(), dt.month(), dt.day()) - days_from_civil(dt.year(), q_start_month, 1);
            truncate_days_back(days_back)
        }
        DatePartUnit::Year => {
            let days_back = days_from_civil(dt.year(), dt.month(), dt.day()) - days_from_civil(dt.year(), 1, 1);
            truncate_days_back(days_back)
        }
        _ => return Err(ExpressionError::InvalidArguments),
    };
    truncated.ok_or(ExpressionError::NumericOverflow)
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
                    let part = extract_date_part(date_part_unit, &dt);
                    Ok(Value::Float(OrderedFloat::from(part)))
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
    registry.register_builtin(
        BuiltinKernel::Year,
        FunctionDef {
            name: "year".to_string(),
            arity: Arity::Exact(1),
            null_handling: NullHandling::Propagate,
            func: Box::new(|args| Ok(Value::Int(i64::from(extract_timestamp(&args[0])?.year())))),
        },
    )?;

    // month: extract month (1-12)
    registry.register_builtin(
        BuiltinKernel::Month,
        FunctionDef {
            name: "month".to_string(),
            arity: Arity::Exact(1),
            null_handling: NullHandling::Propagate,
            func: Box::new(|args| Ok(Value::Int(i64::from(extract_timestamp(&args[0])?.month())))),
        },
    )?;

    // day: extract day of month (1-31)
    registry.register_builtin(
        BuiltinKernel::Day,
        FunctionDef {
            name: "day".to_string(),
            arity: Arity::Exact(1),
            null_handling: NullHandling::Propagate,
            func: Box::new(|args| Ok(Value::Int(i64::from(extract_timestamp(&args[0])?.day())))),
        },
    )?;

    // hour: extract hour (0-23)
    registry.register_builtin(
        BuiltinKernel::Hour,
        FunctionDef {
            name: "hour".to_string(),
            arity: Arity::Exact(1),
            null_handling: NullHandling::Propagate,
            func: Box::new(|args| Ok(Value::Int(i64::from(extract_timestamp(&args[0])?.hour())))),
        },
    )?;

    // minute: extract minute (0-59)
    registry.register_builtin(
        BuiltinKernel::Minute,
        FunctionDef {
            name: "minute".to_string(),
            arity: Arity::Exact(1),
            null_handling: NullHandling::Propagate,
            func: Box::new(|args| Ok(Value::Int(i64::from(extract_timestamp(&args[0])?.minute())))),
        },
    )?;

    // second: extract second (0-59)
    registry.register_builtin(
        BuiltinKernel::Second,
        FunctionDef {
            name: "second".to_string(),
            arity: Arity::Exact(1),
            null_handling: NullHandling::Propagate,
            func: Box::new(|args| Ok(Value::Int(i64::from(extract_timestamp(&args[0])?.second())))),
        },
    )?;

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
    registry.register_builtin(
        BuiltinKernel::DateAdd,
        FunctionDef {
            name: "date_add".to_string(),
            arity: Arity::Exact(3),
            null_handling: NullHandling::Propagate,
            func: Box::new(|args| match (&args[0], &args[1]) {
                (Value::String(unit), Value::Int(amount)) => {
                    let dt = extract_timestamp(&args[2])?;
                    let parsed_unit =
                        common::types::parse_date_part_unit(unit).map_err(|_| ExpressionError::InvalidArguments)?;
                    apply_date_add(parsed_unit, *amount, dt).map(Value::DateTime)
                }
                _ => Err(ExpressionError::InvalidArguments),
            }),
        },
    )?;

    // date_diff: date_diff(unit, start, end) -> Int (elapsed whole units, truncated toward zero)
    registry.register_builtin(
        BuiltinKernel::DateDiff,
        FunctionDef {
            name: "date_diff".to_string(),
            arity: Arity::Exact(3),
            null_handling: NullHandling::Propagate,
            func: Box::new(|args| match &args[0] {
                Value::String(unit) => {
                    let start = extract_timestamp(&args[1])?;
                    let end = extract_timestamp(&args[2])?;
                    let parsed_unit =
                        common::types::parse_date_part_unit(unit).map_err(|_| ExpressionError::InvalidArguments)?;
                    apply_date_diff(parsed_unit, start, end).map(Value::Int)
                }
                _ => Err(ExpressionError::InvalidArguments),
            }),
        },
    )?;

    // date_trunc: date_trunc(unit, timestamp) -> DateTime
    registry.register_builtin(
        BuiltinKernel::DateTrunc,
        FunctionDef {
            name: "date_trunc".to_string(),
            arity: Arity::Exact(2),
            null_handling: NullHandling::Propagate,
            func: Box::new(|args| match &args[0] {
                Value::String(unit) => {
                    let dt = extract_timestamp(&args[1])?;
                    let parsed_unit =
                        common::types::parse_date_part_unit(unit).map_err(|_| ExpressionError::InvalidArguments)?;
                    apply_date_trunc(parsed_unit, dt).map(Value::DateTime)
                }
                _ => Err(ExpressionError::InvalidArguments),
            }),
        },
    )?;

    // from_unixtime: from_unixtime(epoch) -> DateTime (accepts Int or Float seconds)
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
            Value::Float(epoch) => {
                let fixed = float_epoch_to_datetime(epoch.into_inner()).ok_or(ExpressionError::InvalidArguments)?;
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

    // now: returns current DateTime (pinned at query execution start)
    registry.register_builtin_now(FunctionDef {
        name: "now".to_string(),
        arity: Arity::Exact(0),
        null_handling: NullHandling::Propagate,
        func: Box::new(|_args| Ok(Value::DateTime(chrono::Utc::now().fixed_offset()))),
    })?;

    Ok(())
}

/// Convert a finite Unix epoch in seconds (possibly fractional or negative) to UTC `DateTime`,
/// rounding fractional seconds to microseconds to avoid IEEE-754 binary64 decimal artifacts.
pub(crate) fn float_epoch_to_datetime(epoch: f64) -> Option<chrono::DateTime<chrono::FixedOffset>> {
    if !epoch.is_finite() || !(-9.0e12..=9.0e12).contains(&epoch) {
        return None;
    }
    let secs_f = epoch.floor();
    let mut secs = secs_f as i64;
    let mut micros = ((epoch - secs_f) * 1_000_000.0).round() as u32;
    if micros >= 1_000_000 {
        secs = secs.checked_add(1)?;
        micros -= 1_000_000;
    }
    chrono::DateTime::from_timestamp(secs, micros * 1_000).map(|dt| dt.fixed_offset())
}

#[cfg(test)]
#[path = "datetime_tests.rs"]
mod tests;
