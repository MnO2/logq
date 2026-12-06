//! Date and time functions: `date_part`, `time_bucket` (compiled once per query) and related helpers.

use crate::common;
use crate::common::types::Value;
use crate::execution::types::ExpressionError;
use crate::functions::registry::{Arity, BuiltinKernel, FunctionDef, FunctionRegistry, NullHandling, RegistryError};
use chrono::Datelike;
use chrono::Duration;
use chrono::NaiveDate;
use chrono::TimeZone;
use chrono::Timelike;
use ordered_float::OrderedFloat;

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
                let day = i64::from(timestamp.date_naive().num_days_from_ce());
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
    // date_part: extract a date component from a DateTime
    registry.register_builtin(
        BuiltinKernel::DatePart,
        FunctionDef {
            name: "date_part".to_string(),
            arity: Arity::Exact(2),
            null_handling: NullHandling::Propagate,
            func: Box::new(|args| match (&args[0], &args[1]) {
                (Value::String(date_part_unit_str), Value::DateTime(dt)) => {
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
            func: Box::new(|args| match (&args[0], &args[1]) {
                (Value::String(interval), Value::DateTime(timestamp)) => CompiledTimeBucket::parse(interval)?
                    .apply(timestamp)
                    .map(Value::DateTime),
                _ => Err(ExpressionError::InvalidArguments),
            }),
        },
    )?;

    // year: extract year component from DateTime
    registry.register(FunctionDef {
        name: "year".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match &args[0] {
            Value::DateTime(dt) => Ok(Value::Int(i64::from(dt.year()))),
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // month: extract month (1-12)
    registry.register(FunctionDef {
        name: "month".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match &args[0] {
            Value::DateTime(dt) => Ok(Value::Int(i64::from(dt.month()))),
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // day: extract day of month (1-31)
    registry.register(FunctionDef {
        name: "day".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match &args[0] {
            Value::DateTime(dt) => Ok(Value::Int(i64::from(dt.day()))),
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // hour: extract hour (0-23)
    registry.register(FunctionDef {
        name: "hour".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match &args[0] {
            Value::DateTime(dt) => Ok(Value::Int(i64::from(dt.hour()))),
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // minute: extract minute (0-59)
    registry.register(FunctionDef {
        name: "minute".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match &args[0] {
            Value::DateTime(dt) => Ok(Value::Int(i64::from(dt.minute()))),
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // second: extract second (0-59)
    registry.register(FunctionDef {
        name: "second".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match &args[0] {
            Value::DateTime(dt) => Ok(Value::Int(i64::from(dt.second()))),
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // millisecond: extract millisecond component
    registry.register(FunctionDef {
        name: "millisecond".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match &args[0] {
            Value::DateTime(dt) => Ok(Value::Int(i64::from(dt.timestamp_subsec_millis()))),
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // quarter: extract quarter (1-4)
    registry.register(FunctionDef {
        name: "quarter".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match &args[0] {
            Value::DateTime(dt) => Ok(Value::Int(i64::from((dt.month() - 1) / 3 + 1))),
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // week: extract ISO week number
    registry.register(FunctionDef {
        name: "week".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match &args[0] {
            Value::DateTime(dt) => Ok(Value::Int(i64::from(dt.iso_week().week()))),
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // day_of_week: day of week (1=Monday, 7=Sunday)
    registry.register(FunctionDef {
        name: "day_of_week".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match &args[0] {
            Value::DateTime(dt) => Ok(Value::Int(i64::from(dt.weekday().num_days_from_monday()) + 1)),
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // day_of_year: day of year (1-366)
    registry.register(FunctionDef {
        name: "day_of_year".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match &args[0] {
            Value::DateTime(dt) => Ok(Value::Int(i64::from(dt.ordinal()))),
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // date_add: date_add(unit, amount, timestamp) -> DateTime
    registry.register(FunctionDef {
        name: "date_add".to_string(),
        arity: Arity::Exact(3),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match (&args[0], &args[1], &args[2]) {
            (Value::String(unit), Value::Int(amount), Value::DateTime(dt)) => {
                let duration = match unit.as_str() {
                    "second" => Duration::seconds(*amount),
                    "minute" => Duration::minutes(*amount),
                    "hour" => Duration::hours(*amount),
                    "day" => Duration::days(*amount),
                    _ => return Err(ExpressionError::InvalidArguments),
                };
                let new_dt = *dt + duration;
                Ok(Value::DateTime(new_dt))
            }
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // date_diff: date_diff(unit, start, end) -> Int
    registry.register(FunctionDef {
        name: "date_diff".to_string(),
        arity: Arity::Exact(3),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match (&args[0], &args[1], &args[2]) {
            (Value::String(unit), Value::DateTime(start), Value::DateTime(end)) => {
                let diff = *end - *start;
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
        func: Box::new(|args| match (&args[0], &args[1]) {
            (Value::String(unit), Value::DateTime(dt)) => {
                let new_dt = match unit.as_str() {
                    "second" => dt.with_nanosecond(0).unwrap(),
                    "minute" => dt.with_nanosecond(0).and_then(|d| d.with_second(0)).unwrap(),
                    "hour" => dt
                        .with_nanosecond(0)
                        .and_then(|d| d.with_second(0))
                        .and_then(|d| d.with_minute(0))
                        .unwrap(),
                    "day" => dt
                        .with_nanosecond(0)
                        .and_then(|d| d.with_second(0))
                        .and_then(|d| d.with_minute(0))
                        .and_then(|d| d.with_hour(0))
                        .unwrap(),
                    _ => return Err(ExpressionError::InvalidArguments),
                };
                Ok(Value::DateTime(new_dt))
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
        func: Box::new(|args| match &args[0] {
            Value::DateTime(dt) => Ok(Value::Int(dt.timestamp())),
            _ => Err(ExpressionError::InvalidArguments),
        }),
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
}
