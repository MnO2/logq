//! The timestamp text that the date and time functions, their column kernels and
//! `CAST(… AS TIMESTAMP)` read (`datetime::parse_rfc3339_bytes`): RFC 3339 and the ISO 8601
//! spellings DuckDB also reads — no offset (UTC), a date alone (midnight UTC), `+HHMM` and `+HH`
//! offsets — but not leap seconds or a comma before the fraction, which DuckDB rejects as well.

use crate::functions::datetime::parse_timestamp_str;
use chrono::{DateTime, Datelike, FixedOffset, NaiveDate, SecondsFormat, TimeZone, Timelike};

fn parse(text: &str) -> Option<DateTime<FixedOffset>> {
    parse_timestamp_str(text).ok()
}

/// The same instant, offset and nanoseconds: `DateTime`'s own equality ignores the offset.
fn identical(left: &DateTime<FixedOffset>, right: &DateTime<FixedOffset>) -> bool {
    left == right && left.offset() == right.offset() && left.nanosecond() == right.nanosecond()
}

fn rfc3339(text: &str) -> DateTime<FixedOffset> {
    DateTime::parse_from_rfc3339(text).unwrap()
}

#[test]
fn reads_rfc_3339_and_the_iso_8601_spellings_duckdb_reads() {
    for (text, expected) in [
        ("2026-07-11T00:00:00.137Z", "2026-07-11T00:00:00.137Z"),
        ("2026-07-11 00:00:00Z", "2026-07-11T00:00:00Z"),
        ("2026-07-11t00:00:00z", "2026-07-11T00:00:00Z"),
        (
            "2026-04-07T10:13:47.987654321+05:45",
            "2026-04-07T10:13:47.987654321+05:45",
        ),
        ("2026-04-07T10:13:47-00:00", "2026-04-07T10:13:47Z"),
        ("2026-04-07T10:13:47+23:59", "2026-04-07T10:13:47+23:59"),
        // No offset: UTC.
        ("2026-12-06 10:20:30", "2026-12-06T10:20:30Z"),
        ("2026-12-06T10:20:30", "2026-12-06T10:20:30Z"),
        ("2026-12-06t10:20:30.5", "2026-12-06T10:20:30.5Z"),
        ("2026-07-11T00:00:00.123456", "2026-07-11T00:00:00.123456Z"),
        // A date alone: its midnight, UTC.
        ("2026-12-06", "2026-12-06T00:00:00Z"),
        ("2024-02-29", "2024-02-29T00:00:00Z"),
        ("2000-02-29", "2000-02-29T00:00:00Z"),
        // `+HHMM` and `+HH` offsets.
        ("2026-12-06T10:20:30+0800", "2026-12-06T10:20:30+08:00"),
        ("2026-12-06T10:20:30-0545", "2026-12-06T10:20:30-05:45"),
        ("2026-12-06 10:20:30.25+08", "2026-12-06T10:20:30.25+08:00"),
        ("2026-12-06T10:20:30-07", "2026-12-06T10:20:30-07:00"),
        ("2026-12-06T10:20:30+0000", "2026-12-06T10:20:30Z"),
        // One space before a written offset: the text logq prints for a timestamp.
        ("2026-07-11 00:05:00 +00:00", "2026-07-11T00:05:00Z"),
        ("2026-07-11 00:05:00.137 +05:45", "2026-07-11T00:05:00.137+05:45"),
        ("2026-12-06T10:20:30 Z", "2026-12-06T10:20:30Z"),
        ("2026-12-06 10:20:30.5 -0800", "2026-12-06T10:20:30.5-08:00"),
        ("2026-12-06 10:20:30 +08", "2026-12-06T10:20:30+08:00"),
        // More than nine fraction digits are dropped, as chrono drops them, in every spelling.
        (
            "2026-04-07T10:13:47.987654321999-05:45",
            "2026-04-07T10:13:47.987654321-05:45",
        ),
        ("2026-04-07T10:13:47.1234567891234", "2026-04-07T10:13:47.123456789Z"),
        (
            "2026-04-07T10:13:47.1234567891234+0800",
            "2026-04-07T10:13:47.123456789+08:00",
        ),
        (
            "2026-04-07T10:13:47.1234567891234-08",
            "2026-04-07T10:13:47.123456789-08:00",
        ),
        ("2026-04-07T10:13:47.0000000009Z", "2026-04-07T10:13:47Z"),
        ("0000-01-01T00:00:00+05:00", "0000-01-01T00:00:00+05:00"),
        ("0000-01-01", "0000-01-01T00:00:00Z"),
        (
            "9999-12-31T23:59:59.999999999-12:00",
            "9999-12-31T23:59:59.999999999-12:00",
        ),
        ("1969-12-31T23:59:59.999999999Z", "1969-12-31T23:59:59.999999999Z"),
    ] {
        let actual = parse(text).unwrap_or_else(|| panic!("{text:?} should be a timestamp"));
        let expected = rfc3339(expected);
        assert!(
            identical(&actual, &expected),
            "{text:?}: {actual:?}, expected {expected:?}"
        );
    }
}

#[test]
fn rejects_leap_seconds_comma_fractions_and_text_outside_the_grammar() {
    for text in [
        // DuckDB rejects these as well.
        "2026-12-06T23:59:60Z",
        "2026-12-06T23:59:60",
        "2026-12-06T23:59:60.5+05:45",
        "2016-12-31T23:59:60.999999999999Z",
        "2026-12-06T10:20:30,5Z",
        "2026-12-06T10:20:30,5",
        "2026-04-07T10:13:47,25+05",
        "2026-12-06T23:60:00Z",
        "2026-02-30T00:00:00Z",
        "2026-02-29",
        "1900-02-29",
        "2026-04-31",
        "2026-13-01",
        "2026-00-01",
        "2026-01-00",
        // Spellings outside the grammar (DuckDB reads some of them, `24:00` as the next midnight).
        "2026-12-06T24:00:00Z",
        "",
        "2026",
        "2026-12",
        "2026-12-6",
        "2026-1-06",
        "20261206",
        "20261206T102030Z",
        "202-12-06",
        "12026-12-06",
        "+2026-12-06",
        "2026/12/06",
        "2026-12-06T",
        "2026-12-06 ",
        " 2026-12-06",
        "2026-12-06T10",
        "2026-12-06T10:20",
        "2026-12-06T10:20Z",
        "2026-12-06T1:20:30Z",
        "2026-12-06X10:20:30Z",
        "2026-12-06T10-20-30Z",
        "2026-12-06T10:20:30.",
        "2026-12-06T10:20:30.Z",
        "2026-12-06T10:20:30.5a",
        "2026-12-06T10:20:30 ",
        "2026-12-06T10:20:30Z ",
        "2026-12-06T10:20:30  Z",
        "2026-12-06T10:20:30  +08:00",
        "2026-12-06T10:20:30 +",
        "2026-12-06 Z",
        " 2026-12-06T10:20:30Z",
        "2026-12-06T10:20:30ZZ",
        "2026-12-06T10:20:30UTC",
        "2026-12-06T10:20:30+5",
        "2026-12-06T10:20:30+05:",
        "2026-12-06T10:20:30+05:4",
        "2026-12-06T10:20:30+054",
        "2026-12-06T10:20:30+05:45:30",
        "2026-12-06T10:20:30+24:00",
        "2026-12-06T10:20:30+2400",
        "2026-12-06T10:20:30+24",
        "2026-12-06T10:20:30+05:60",
        "2026-12-06T10:20:30+0560",
        "2026-12-06T10:20:30*05:00",
        "2026-12-06T10:20:30+0a:00",
    ] {
        assert!(parse(text).is_none(), "{text:?} is not a timestamp");
    }
    assert!(parse_timestamp_str("2026-12-06T10:20:30\u{ff10}Z").is_err());
    assert!(parse_timestamp_str("\u{ff12}026-12-06").is_err());
}

/// A small deterministic generator, so the property tests need no dependency.
struct Lcg(u64);

impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        self.0 >> 33
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }
}

fn random_timestamp(rng: &mut Lcg) -> DateTime<FixedOffset> {
    let year = rng.below(10_000) as i32;
    let month = 1 + rng.below(12) as u32;
    let day = 1 + rng.below(31) as u32;
    let date = NaiveDate::from_ymd_opt(year, month, day)
        .or_else(|| NaiveDate::from_ymd_opt(year, month, 28))
        .unwrap();
    let nanos = match rng.below(4) {
        0 => 0,
        1 => rng.below(1000) as u32 * 1_000_000,
        2 => rng.below(1_000_000) as u32 * 1000,
        _ => rng.below(1_000_000_000) as u32,
    };
    let local = date
        .and_hms_nano_opt(rng.below(24) as u32, rng.below(60) as u32, rng.below(60) as u32, nanos)
        .unwrap();
    let offset_minutes = match rng.below(3) {
        0 => 0,
        1 => (rng.below(24) as i32 - 12) * 60,
        _ => rng.below(24 * 60 * 2 - 1) as i32 - (24 * 60 - 1),
    };
    FixedOffset::east_opt(offset_minutes * 60)
        .unwrap()
        .from_local_datetime(&local)
        .single()
        .unwrap()
}

/// `timestamp`'s fraction written with exactly `digits` digits (followed by `extra` more).
fn fraction(timestamp: &DateTime<FixedOffset>, digits: usize, extra: &str) -> String {
    if digits == 0 {
        return String::new();
    }
    let nine = format!("{:09}", timestamp.nanosecond());
    format!(".{}{extra}", &nine[..digits])
}

#[test]
fn reads_every_spelling_with_every_fraction_length_as_the_instant_it_names() {
    let mut rng = Lcg(7);
    for _ in 0..4_000 {
        let timestamp = random_timestamp(&mut rng);
        let offset = timestamp.offset().local_minus_utc();
        let (sign, magnitude) = if offset < 0 { ('-', -offset) } else { ('+', offset) };
        let (hours, minutes) = (magnitude / 3600, magnitude % 3600 / 60);
        let local = timestamp.naive_local();
        let date = local.format("%Y-%m-%d").to_string();
        let time = local.format("%H:%M:%S").to_string();
        let digits = rng.below(10) as usize;
        // More digits than nine are dropped, so they may be anything.
        let extra = if digits == 9 && rng.below(2) == 0 { "987" } else { "" };
        let truncated = |value: &DateTime<FixedOffset>| {
            let kept = if digits == 0 {
                0
            } else {
                value.nanosecond() / 10u32.pow(9 - digits as u32) * 10u32.pow(9 - digits as u32)
            };
            value.with_nanosecond(kept).unwrap()
        };
        let expected = truncated(&timestamp);
        let fraction = fraction(&timestamp, digits, extra);
        let mut spellings = vec![
            format!("{date}T{time}{fraction}{sign}{hours:02}:{minutes:02}"),
            format!("{date} {time}{fraction}{sign}{hours:02}{minutes:02}"),
            format!("{date}t{time}{fraction}{sign}{hours:02}:{minutes:02}"),
            format!("{date} {time}{fraction} {sign}{hours:02}:{minutes:02}"),
        ];
        if minutes == 0 {
            spellings.push(format!("{date}T{time}{fraction}{sign}{hours:02}"));
        }
        if offset == 0 {
            spellings.push(format!("{date}T{time}{fraction}Z"));
            spellings.push(format!("{date} {time}{fraction}z"));
            spellings.push(format!("{date}T{time}{fraction}"));
            spellings.push(format!("{date} {time}{fraction}"));
        }
        for text in spellings {
            let actual = parse(&text).unwrap_or_else(|| panic!("{text:?} should be a timestamp"));
            assert!(
                identical(&actual, &expected),
                "{text:?}: {actual:?}, expected {expected:?}"
            );
            // Wherever chrono's RFC 3339 reader accepts the text, both read the same value.
            if let Ok(chrono) = DateTime::parse_from_rfc3339(&text) {
                assert!(identical(&actual, &chrono), "{text:?}");
            }
        }
        // A date alone is the midnight of that date, UTC.
        let midnight = parse(&date).unwrap();
        assert_eq!(midnight.offset().local_minus_utc(), 0, "{date}");
        assert_eq!(
            midnight.naive_utc(),
            local.date().and_hms_opt(0, 0, 0).unwrap(),
            "{date}"
        );
        // The text logq prints for a timestamp (chrono's `Display`) reads back as that value.
        let printed = timestamp.to_string();
        let actual = parse(&printed).unwrap_or_else(|| panic!("{printed:?} should be a timestamp"));
        assert!(identical(&actual, &timestamp), "{printed:?}");
        // Every RFC 3339 rendering reads back, as chrono reads it.
        for text in [
            timestamp.to_rfc3339(),
            timestamp.to_rfc3339_opts(SecondsFormat::Nanos, true),
            timestamp.to_rfc3339_opts(SecondsFormat::AutoSi, true),
        ] {
            let actual = parse(&text).unwrap_or_else(|| panic!("{text:?} should be a timestamp"));
            assert!(identical(&actual, &rfc3339(&text)), "{text:?}");
        }
    }
}

#[test]
fn dates_and_days_count_as_chrono_counts_them() {
    let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
    let mut dates: Vec<NaiveDate> = (0..=9999)
        .flat_map(|year| {
            [(1, 1), (2, 28), (3, 1), (12, 31)]
                .into_iter()
                .chain((year % 4 == 0).then_some((2, 29)))
                .filter_map(move |(month, day)| NaiveDate::from_ymd_opt(year, month, day))
        })
        .collect();
    let mut day = NaiveDate::from_ymd_opt(1899, 12, 1).unwrap();
    while day.year() < 2101 {
        dates.push(day);
        day = day.succ_opt().unwrap();
    }
    for date in dates {
        let text = date.format("%Y-%m-%d").to_string();
        let seconds = (date - epoch).num_days() * 86_400;
        assert_eq!(parse(&text).map(|value| value.timestamp()), Some(seconds), "{text}");
        let text = format!("{text}T13:14:15-0230");
        let expected = seconds + 13 * 3600 + 14 * 60 + 15 + 9000;
        assert_eq!(parse(&text).map(|value| value.timestamp()), Some(expected), "{text}");
    }
}
