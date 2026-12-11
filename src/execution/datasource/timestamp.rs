//! Fixed-format timestamp parsers (UTC RFC 3339, S3 bracketed access-log time, and Unix epoch).

use crate::execution::regex_format;
use std::result;

/// Parse RFC 3339 while rejecting leap seconds (`:60`, which `chrono` represents as
/// 59 seconds with `nanosecond() >= 1_000_000_000`), matching `functions::datetime`.
fn parse_rfc3339_no_leap(s: &str) -> result::Result<chrono::DateTime<chrono::FixedOffset>, chrono::ParseError> {
    use chrono::Timelike;
    let dt = chrono::DateTime::parse_from_rfc3339(s)?;
    if dt.nanosecond() >= 1_000_000_000 {
        return chrono::DateTime::parse_from_rfc3339("2000-01-01T00:00:99Z");
    }
    Ok(dt)
}

/// Fast UTC ISO 8601 timestamp parser for the common AWS log format.
/// Handles timestamps like "2019-06-07T18:45:33.559871Z".
/// Falls back to `parse_rfc3339_no_leap` for other formats.
pub(crate) fn parse_utc_timestamp(
    s: &str,
) -> result::Result<chrono::DateTime<chrono::FixedOffset>, chrono::ParseError> {
    let b = s.as_bytes();
    // Fast path: YYYY-MM-DDTHH:MM:SS[.fraction]Z format
    if b.len() >= 20
        && b[b.len() - 1] == b'Z'
        && b[4] == b'-'
        && b[7] == b'-'
        && b[10] == b'T'
        && b[13] == b':'
        && b[16] == b':'
    {
        let year = parse_4digit(b, 0);
        let month = parse_2digit(b, 5);
        let day = parse_2digit(b, 8);
        let hour = parse_2digit(b, 11);
        let min = parse_2digit(b, 14);
        let sec = parse_2digit(b, 17);

        if let (Some(y), Some(mo), Some(d), Some(h), Some(mi), Some(s_val)) = (year, month, day, hour, min, sec) {
            let nanos = if b.len() == 20 {
                0
            } else if b.len() >= 22 && b[19] == b'.' {
                // Parse fractional seconds, validating that every character between '.' and 'Z' is a digit.
                let frac_bytes = &b[20..b.len() - 1];
                let mut nanos: u32 = 0;
                let mut multiplier = 100_000_000u32;
                for &ch in frac_bytes {
                    if !ch.is_ascii_digit() {
                        return parse_rfc3339_no_leap(s);
                    }
                    if multiplier > 0 {
                        nanos += (ch - b'0') as u32 * multiplier;
                        multiplier /= 10;
                    }
                }
                nanos
            } else {
                return parse_rfc3339_no_leap(s);
            };

            use chrono::{FixedOffset, NaiveDate, NaiveDateTime, NaiveTime, TimeZone};
            if let Some(date) = NaiveDate::from_ymd_opt(y, mo, d) {
                if let Some(time) = NaiveTime::from_hms_nano_opt(h, mi, s_val, nanos) {
                    let naive_dt = NaiveDateTime::new(date, time);
                    let utc_offset = FixedOffset::east_opt(0).unwrap();
                    return Ok(utc_offset.from_utc_datetime(&naive_dt));
                }
            }
        }
    }
    parse_rfc3339_no_leap(s)
}

#[inline(always)]
fn parse_2digit(b: &[u8], pos: usize) -> Option<u32> {
    let d1 = b[pos].wrapping_sub(b'0');
    let d2 = b[pos + 1].wrapping_sub(b'0');
    if d1 <= 9 && d2 <= 9 {
        Some(d1 as u32 * 10 + d2 as u32)
    } else {
        None
    }
}

#[inline(always)]
fn parse_4digit(b: &[u8], pos: usize) -> Option<i32> {
    let d1 = b[pos].wrapping_sub(b'0');
    let d2 = b[pos + 1].wrapping_sub(b'0');
    let d3 = b[pos + 2].wrapping_sub(b'0');
    let d4 = b[pos + 3].wrapping_sub(b'0');
    if d1 <= 9 && d2 <= 9 && d3 <= 9 && d4 <= 9 {
        Some(d1 as i32 * 1000 + d2 as i32 * 100 + d3 as i32 * 10 + d4 as i32)
    } else {
        None
    }
}

/// Parse an AWS S3 bracketed access-log timestamp (`[dd/Mon/yyyy:HH:MM:SS ±hhmm]`).
/// Uses the zero-allocation fast path in `regex_format::parse_access_log_time` and falls
/// back to `chrono` (rejecting leap seconds) for edge-case representations.
pub(crate) fn parse_s3_timestamp(raw: &[u8]) -> Option<chrono::DateTime<chrono::FixedOffset>> {
    let inner = raw.strip_prefix(b"[")?.strip_suffix(b"]")?;
    if let Some(dt) = regex_format::parse_access_log_time(inner) {
        return Some(dt);
    }
    use chrono::Timelike;
    let s = std::str::from_utf8(inner).ok()?;
    let dt = chrono::DateTime::parse_from_str(s, regex_format::ACCESS_LOG_TIME_FORMAT).ok()?;
    if dt.nanosecond() >= 1_000_000_000 {
        return None;
    }
    Some(dt)
}

/// Parse a Unix epoch timestamp with optional fractional seconds (e.g. Squid's `1515734740.494`)
/// directly from ASCII digits into UTC `DateTime<FixedOffset>` with nanosecond precision.
pub(crate) fn parse_epoch_timestamp(raw: &[u8]) -> Option<chrono::DateTime<chrono::FixedOffset>> {
    if raw.is_empty() {
        return None;
    }
    let (neg, rest) = match raw[0] {
        b'-' => (true, &raw[1..]),
        b'+' => (false, &raw[1..]),
        _ => (false, raw),
    };
    if rest.is_empty() {
        return None;
    }
    let (int_bytes, frac_bytes) = match rest.iter().position(|&b| b == b'.') {
        Some(dot) => (&rest[..dot], Some(&rest[dot + 1..])),
        None => (rest, None),
    };
    if int_bytes.is_empty() {
        return None;
    }
    let mut abs_secs: u64 = 0;
    for &b in int_bytes {
        if !b.is_ascii_digit() {
            return None;
        }
        abs_secs = abs_secs.checked_mul(10)?.checked_add((b - b'0') as u64)?;
    }
    let mut nanos: u32 = 0;
    if let Some(frac) = frac_bytes {
        if frac.is_empty() {
            return None;
        }
        let mut multiplier = 100_000_000u32;
        for &b in frac {
            if !b.is_ascii_digit() {
                return None;
            }
            if multiplier > 0 {
                nanos += (b - b'0') as u32 * multiplier;
                multiplier /= 10;
            }
        }
    }
    let abs_secs_i64 = i64::try_from(abs_secs).ok()?;
    let (secs, nanos) = if neg {
        if nanos == 0 {
            (abs_secs_i64.checked_neg()?, 0)
        } else {
            (abs_secs_i64.checked_neg()?.checked_sub(1)?, 1_000_000_000 - nanos)
        }
    } else {
        (abs_secs_i64, nanos)
    };
    let utc = chrono::DateTime::<chrono::Utc>::from_timestamp(secs, nanos)?;
    Some(utc.fixed_offset())
}
