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
fn utc(year: i32, month: u32, day: u32, hour: u32, minute: u32, second: u32) -> chrono::DateTime<chrono::FixedOffset> {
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
    let units = ["second", "minute", "hour", "day", "week", "month", "quarter", "year"];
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
        for unit in [
            "year",
            "quarter",
            "month",
            "week",
            "day",
            "hour",
            "minute",
            "second",
            "millisecond",
            "dow",
            "isodow",
            "doy",
            "epoch",
        ] {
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

#[test]
fn test_date_trunc_week_month_quarter_year() {
    let r = make_registry();
    // 2024-05-15 is a Wednesday in Q2 (leap year) with a non-UTC offset.
    let dt = make_datetime("2024-05-15T14:35:22.789+05:30");
    assert_eq!(
        r.call("date_trunc", &[Value::String("week".into()), dt.clone()]),
        Ok(make_datetime("2024-05-13T00:00:00+05:30")),
        "week truncates to Monday 00:00:00 in local offset"
    );
    assert_eq!(
        r.call("date_trunc", &[Value::String("month".into()), dt.clone()]),
        Ok(make_datetime("2024-05-01T00:00:00+05:30"))
    );
    assert_eq!(
        r.call("date_trunc", &[Value::String("quarter".into()), dt.clone()]),
        Ok(make_datetime("2024-04-01T00:00:00+05:30"))
    );
    assert_eq!(
        r.call("date_trunc", &[Value::String("year".into()), dt]),
        Ok(make_datetime("2024-01-01T00:00:00+05:30"))
    );

    // Sunday belongs to the ISO week starting 6 days earlier (Monday).
    let sunday = make_datetime("2024-01-07T23:59:59Z");
    assert_eq!(
        r.call("date_trunc", &[Value::String("week".into()), sunday]),
        Ok(make_datetime("2024-01-01T00:00:00Z"))
    );
    // Monday is unchanged in date (time zeroed).
    let monday = make_datetime("2024-01-01T12:00:00Z");
    assert_eq!(
        r.call("date_trunc", &[Value::String("week".into()), monday]),
        Ok(make_datetime("2024-01-01T00:00:00Z"))
    );
    // Quarter boundaries across Q1..Q4 including leap year Feb 29 / Mar 31.
    for (input, expected) in [
        ("2024-03-31T23:59:59Z", "2024-01-01T00:00:00Z"),
        ("2024-06-30T10:00:00Z", "2024-04-01T00:00:00Z"),
        ("2024-09-15T10:00:00Z", "2024-07-01T00:00:00Z"),
        ("2024-12-31T23:59:59Z", "2024-10-01T00:00:00Z"),
    ] {
        assert_eq!(
            r.call("date_trunc", &[Value::String("quarter".into()), make_datetime(input)]),
            Ok(make_datetime(expected)),
            "quarter({input})"
        );
    }
    // Truncating before chrono's first instant returns NumericOverflow cleanly.
    let early = first_instant(3_600);
    for unit in ["week", "month", "quarter", "year"] {
        assert_eq!(
            r.call("date_trunc", &[Value::String(unit.into()), Value::DateTime(early)]),
            Err(ExpressionError::NumericOverflow),
            "date_trunc({unit}, early)"
        );
    }
}

#[test]
fn test_date_part_extended_units() {
    let r = make_registry();
    // 2024-05-15 is Wednesday: dow=3 (Sun=0), isodow=3 (Mon=1), doy=136 (leap year), week=20, quarter=2.
    let dt = make_datetime("2024-05-15T14:35:22.250+02:00");
    let expected_epoch = chrono::DateTime::parse_from_rfc3339("2024-05-15T14:35:22.250+02:00")
        .unwrap()
        .timestamp() as f64
        + 0.25;
    for (unit, expected) in [
        ("millisecond", 250.0),
        ("milliseconds", 250.0),
        ("week", 20.0),
        ("weeks", 20.0),
        ("quarter", 2.0),
        ("quarters", 2.0),
        ("dow", 3.0),
        ("dayofweek", 3.0),
        ("isodow", 3.0),
        ("day_of_week", 3.0),
        ("doy", 136.0),
        ("dayofyear", 136.0),
        ("day_of_year", 136.0),
        ("epoch", expected_epoch),
    ] {
        assert_eq!(
            r.call("date_part", &[Value::String(unit.into()), dt.clone()]),
            Ok(Value::Float(OrderedFloat::from(expected))),
            "date_part({unit})"
        );
    }

    // Sunday distinguishes dow (0) from isodow (7).
    let sunday = make_datetime("2024-05-19T00:00:00Z");
    assert_eq!(
        r.call("date_part", &[Value::String("dow".into()), sunday.clone()]),
        Ok(Value::Float(OrderedFloat::from(0.0)))
    );
    assert_eq!(
        r.call("date_part", &[Value::String("isodow".into()), sunday]),
        Ok(Value::Float(OrderedFloat::from(7.0)))
    );

    // Pre-1970 subsecond timestamp epoch and millisecond.
    let pre_epoch = make_datetime("1969-12-31T23:59:59.250Z");
    assert_eq!(
        r.call("date_part", &[Value::String("millisecond".into()), pre_epoch.clone()]),
        Ok(Value::Float(OrderedFloat::from(250.0)))
    );
    assert_eq!(
        r.call("date_part", &[Value::String("epoch".into()), pre_epoch]),
        Ok(Value::Float(OrderedFloat::from(-0.75)))
    );
}

#[test]
fn test_date_add_and_diff_extended_units() {
    let r = make_registry();
    let jan31 = make_datetime("2024-01-31T12:34:56.789+05:30");
    assert_eq!(
        r.call(
            "date_add",
            &[Value::String("week".into()), Value::Int(2), jan31.clone()]
        ),
        Ok(make_datetime("2024-02-14T12:34:56.789+05:30"))
    );
    assert_eq!(
        r.call(
            "date_add",
            &[Value::String("month".into()), Value::Int(1), jan31.clone()]
        ),
        Ok(make_datetime("2024-02-29T12:34:56.789+05:30")),
        "Jan 31 + 1 month in leap year clamps to Feb 29"
    );
    assert_eq!(
        r.call(
            "date_add",
            &[Value::String("quarter".into()), Value::Int(1), jan31.clone()]
        ),
        Ok(make_datetime("2024-04-30T12:34:56.789+05:30")),
        "Jan 31 + 1 quarter clamps to Apr 30"
    );
    assert_eq!(
        r.call(
            "date_add",
            &[
                Value::String("year".into()),
                Value::Int(1),
                make_datetime("2024-02-29T08:00:00Z")
            ]
        ),
        Ok(make_datetime("2025-02-28T08:00:00Z")),
        "Feb 29 + 1 year clamps to Feb 28"
    );
    assert_eq!(
        r.call(
            "date_add",
            &[
                Value::String("month".into()),
                Value::Int(-1),
                make_datetime("2024-03-31T08:00:00Z")
            ]
        ),
        Ok(make_datetime("2024-02-29T08:00:00Z"))
    );
    // Overflow checks return NumericOverflow cleanly.
    for unit in ["week", "month", "quarter", "year"] {
        assert_eq!(
            r.call(
                "date_add",
                &[Value::String(unit.into()), Value::Int(i64::MAX), jan31.clone()]
            ),
            Err(ExpressionError::NumericOverflow),
            "date_add({unit}, i64::MAX)"
        );
    }

    // date_diff('week', ...) measures elapsed whole 7-day weeks.
    let s = make_datetime("2024-01-01T00:00:00Z");
    let e = make_datetime("2024-01-21T23:59:59Z");
    assert_eq!(
        r.call("date_diff", &[Value::String("week".into()), s.clone(), e.clone()]),
        Ok(Value::Int(2))
    );
    assert_eq!(
        r.call("date_diff", &[Value::String("week".into()), e.clone(), s.clone()]),
        Ok(Value::Int(-2))
    );

    // P2-d: Plural unit names work consistently across date_add, date_diff, and date_trunc
    // (matching date_part).
    for (singular, plural) in [
        ("second", "seconds"),
        ("minute", "minutes"),
        ("hour", "hours"),
        ("day", "days"),
        ("week", "weeks"),
        ("month", "months"),
        ("quarter", "quarters"),
        ("year", "years"),
    ] {
        assert_eq!(
            r.call(
                "date_add",
                &[Value::String(plural.into()), Value::Int(2), jan31.clone()]
            ),
            r.call(
                "date_add",
                &[Value::String(singular.into()), Value::Int(2), jan31.clone()]
            ),
            "date_add plural `{plural}` must match `{singular}`"
        );
        assert_eq!(
            r.call("date_trunc", &[Value::String(plural.into()), jan31.clone()]),
            r.call("date_trunc", &[Value::String(singular.into()), jan31.clone()]),
            "date_trunc plural `{plural}` must match `{singular}`"
        );
    }
    for (singular, plural) in [
        ("second", "seconds"),
        ("minute", "minutes"),
        ("hour", "hours"),
        ("day", "days"),
        ("week", "weeks"),
    ] {
        assert_eq!(
            r.call("date_diff", &[Value::String(plural.into()), s.clone(), e.clone()]),
            r.call("date_diff", &[Value::String(singular.into()), s.clone(), e.clone()]),
            "date_diff plural `{plural}` must match `{singular}`"
        );
    }
}

#[test]
fn test_from_unixtime_float_and_edges() {
    use ordered_float::OrderedFloat;
    let r = make_registry();
    assert_eq!(
        r.call("from_unixtime", &[Value::Float(OrderedFloat(1515734740.494))]),
        Ok(make_datetime("2018-01-12T05:25:40.494Z"))
    );
    assert_eq!(
        r.call("from_unixtime", &[Value::Float(OrderedFloat(0.0))]),
        Ok(make_datetime("1970-01-01T00:00:00Z"))
    );
    assert_eq!(
        r.call("from_unixtime", &[Value::Float(OrderedFloat(-0.5))]),
        Ok(make_datetime("1969-12-31T23:59:59.500Z"))
    );
    assert_eq!(
        r.call("from_unixtime", &[Value::Float(OrderedFloat(-0.0000001))]),
        Ok(make_datetime("1970-01-01T00:00:00Z"))
    );
    assert!(
        r.call("from_unixtime", &[Value::Float(OrderedFloat(f64::NAN))])
            .is_err()
    );
    assert!(
        r.call("from_unixtime", &[Value::Float(OrderedFloat(f64::INFINITY))])
            .is_err()
    );
    assert!(r.call("from_unixtime", &[Value::Float(OrderedFloat(1e30))]).is_err());
}
