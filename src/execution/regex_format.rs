//! User-defined regex formats from a TOML file: named captures become columns, with optional
//! int, float and datetime types. `clf` and `combined` are built-in definitions.
//!
//! [`RegexFormat::parse_line`] is the row reader's decoder and the reference for the batch
//! scan (`regex_batch_scan.rs`), which matches a line with [`LineMatcher`] and converts the
//! captures a query reads with the same rules.

use crate::common::types::{Value, Variables};
use ordered_float::OrderedFloat;
use regex::Regex;
use serde::Deserialize;
use std::collections::BTreeMap;
use std::path::Path;

#[derive(Debug, thiserror::Error)]
pub enum RegexFormatError {
    #[error("could not read regex format file: {0}")]
    Io(#[from] std::io::Error),
    #[error("invalid regex format TOML: {0}")]
    Toml(#[from] toml::de::Error),
    #[error("invalid regex pattern: {0}")]
    Regex(#[from] regex::Error),
    #[error("regex format must contain at least one named capture group")]
    NoNamedCaptures,
    #[error("type declared for unknown capture group `{0}`")]
    UnknownCapture(String),
    #[error("unsupported type `{kind}` for capture group `{field}`")]
    UnsupportedType { field: String, kind: String },
    #[error("input line does not match the configured regex")]
    LineMismatch,
    #[error("capture group `{field}` is not a valid integer: {source}")]
    ParseInteger {
        field: String,
        source: std::num::ParseIntError,
    },
    #[error("capture group `{field}` is not a valid float: {source}")]
    ParseFloat {
        field: String,
        source: std::num::ParseFloatError,
    },
    #[error("capture group `{field}` float is outside finite Float64 range")]
    NonFiniteFloat { field: String },
    #[error("capture group `{field}` is not a valid datetime: {source}")]
    ParseDateTime {
        field: String,
        source: chrono::format::ParseError,
    },
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RegexFormatFile {
    pattern: String,
    #[serde(default)]
    types: BTreeMap<String, String>,
}

#[derive(Debug)]
pub(crate) enum CaptureType {
    String,
    Integer,
    Float,
    DateTime(String),
}

#[derive(Debug)]
struct CaptureField {
    name: String,
    kind: CaptureType,
    /// The capture group's index in the pattern.
    group: usize,
}

#[derive(Debug)]
pub(crate) struct RegexFormat {
    regex: Regex,
    fields: Vec<CaptureField>,
}

/// The `chrono` format of the timestamp of the built-in formats.
pub(crate) const ACCESS_LOG_TIME_FORMAT: &str = "%d/%b/%Y:%H:%M:%S %z";

impl RegexFormat {
    pub(crate) fn from_file(path: &Path) -> Result<Self, RegexFormatError> {
        let contents = std::fs::read_to_string(path)?;
        let definition: RegexFormatFile = toml::from_str(&contents)?;
        Self::from_definition(definition)
    }

    /// The format of a table's format string: `clf`, `combined` or `regex:<definition file>`
    /// (`datasource::is_regex_format`).
    pub(crate) fn for_table(file_format: &str) -> Result<Self, RegexFormatError> {
        match file_format.strip_prefix("regex:") {
            Some(path) => Self::from_file(Path::new(path)),
            None => Self::builtin(file_format),
        }
    }

    /// [`Self::for_table`], shared. The built-in formats are compiled once per process; a
    /// definition file is read again by every call, as each reader of the row pipeline does.
    pub(crate) fn shared(file_format: &str) -> Result<std::sync::Arc<Self>, RegexFormatError> {
        use std::sync::{Arc, OnceLock};
        static CLF: OnceLock<Arc<RegexFormat>> = OnceLock::new();
        static COMBINED: OnceLock<Arc<RegexFormat>> = OnceLock::new();
        let cell = match file_format {
            "clf" => &CLF,
            "combined" => &COMBINED,
            _ => return Self::for_table(file_format).map(Arc::new),
        };
        if let Some(format) = cell.get() {
            return Ok(format.clone());
        }
        let format = Arc::new(Self::builtin(file_format)?);
        Ok(cell.get_or_init(|| format).clone())
    }

    pub(crate) fn builtin(name: &str) -> Result<Self, RegexFormatError> {
        let pattern = match name {
            "clf" => {
                r#"^(?P<remote_addr>\S+) \S+ (?P<remote_user>\S+) \[(?P<timestamp>[^]]+)\] "(?P<method>\S+) (?P<path>\S+) (?P<protocol>[^"]+)" (?P<status>\d{3}) (?P<body_bytes_sent>\d+|-)$"#
            }
            "combined" => {
                r#"^(?P<remote_addr>\S+) \S+ (?P<remote_user>\S+) \[(?P<timestamp>[^]]+)\] "(?P<method>\S+) (?P<path>\S+) (?P<protocol>[^"]+)" (?P<status>\d{3}) (?P<body_bytes_sent>\d+|-) "(?P<referer>[^"]*)" "(?P<user_agent>[^"]*)"$"#
            }
            _ => unreachable!("validated built-in regex format"),
        };
        let types = [
            ("timestamp".to_string(), format!("datetime:{ACCESS_LOG_TIME_FORMAT}")),
            ("status".to_string(), "int".to_string()),
            ("body_bytes_sent".to_string(), "int".to_string()),
        ]
        .into_iter()
        .collect();
        Self::from_definition(RegexFormatFile {
            pattern: pattern.to_string(),
            types,
        })
    }

    fn from_definition(definition: RegexFormatFile) -> Result<Self, RegexFormatError> {
        let regex = Regex::new(&definition.pattern)?;
        let names: Vec<(usize, String)> = regex
            .capture_names()
            .enumerate()
            .filter_map(|(group, name)| Some((group, name?.to_string())))
            .collect();
        if names.is_empty() {
            return Err(RegexFormatError::NoNamedCaptures);
        }
        for name in definition.types.keys() {
            if !names.iter().any(|(_, capture)| capture == name) {
                return Err(RegexFormatError::UnknownCapture(name.clone()));
            }
        }

        let fields = names
            .into_iter()
            .map(|(group, name)| {
                let kind = match definition.types.get(&name).map(String::as_str).unwrap_or("string") {
                    "string" | "varchar" => CaptureType::String,
                    "int" | "integer" => CaptureType::Integer,
                    "float" => CaptureType::Float,
                    value if value.starts_with("datetime:") => {
                        CaptureType::DateTime(value["datetime:".len()..].to_string())
                    }
                    kind => {
                        return Err(RegexFormatError::UnsupportedType {
                            field: name.clone(),
                            kind: kind.to_string(),
                        });
                    }
                };
                Ok(CaptureField { name, kind, group })
            })
            .collect::<Result<Vec<_>, _>>()?;

        Ok(Self { regex, fields })
    }

    /// The number of named captures; fields are numbered in the pattern's order, which is the
    /// order of a record's fields.
    pub(crate) fn field_count(&self) -> usize {
        self.fields.len()
    }

    pub(crate) fn field_name(&self, field: usize) -> &str {
        &self.fields[field].name
    }

    pub(crate) fn field_type(&self, field: usize) -> &CaptureType {
        &self.fields[field].kind
    }

    pub(crate) fn field_index(&self, name: &str) -> Option<usize> {
        self.fields.iter().position(|field| field.name == name)
    }

    /// A matcher for lines of this format. It belongs to one scan; the format is shared.
    pub(crate) fn matcher(&self) -> LineMatcher {
        LineMatcher {
            locations: self.regex.capture_locations(),
        }
    }

    pub(crate) fn parse_line(&self, line: &str) -> Result<Variables, RegexFormatError> {
        let captures = self
            .regex
            .captures(line.trim_end())
            .ok_or(RegexFormatError::LineMismatch)?;
        let mut variables = Variables::with_capacity(self.fields.len());
        for field in &self.fields {
            let Some(value) = captures.name(&field.name).map(|capture| capture.as_str()) else {
                variables.insert(field.name.clone(), Value::Null);
                continue;
            };
            if value == "-" && !matches!(field.kind, CaptureType::String) {
                variables.insert(field.name.clone(), Value::Null);
                continue;
            }
            let value = match &field.kind {
                CaptureType::String => Value::String(value.into()),
                CaptureType::Integer => {
                    Value::Int(value.parse::<i64>().map_err(|source| RegexFormatError::ParseInteger {
                        field: field.name.clone(),
                        source,
                    })?)
                }
                CaptureType::Float => {
                    let f = value.parse::<f64>().map_err(|source| RegexFormatError::ParseFloat {
                        field: field.name.clone(),
                        source,
                    })?;
                    if !f.is_finite() {
                        return Err(RegexFormatError::NonFiniteFloat {
                            field: field.name.clone(),
                        });
                    }
                    Value::Float(OrderedFloat::from(f))
                }
                CaptureType::DateTime(format) => {
                    Value::DateTime(chrono::DateTime::parse_from_str(value, format).map_err(|source| {
                        RegexFormatError::ParseDateTime {
                            field: field.name.clone(),
                            source,
                        }
                    })?)
                }
            };
            variables.insert(field.name.clone(), value);
        }
        Ok(variables)
    }
}

/// One line's match: where each capture lies in the line.
pub(crate) struct LineMatcher {
    locations: regex::CaptureLocations,
}

impl LineMatcher {
    /// Matches `line` — one line as `read_line` frames it — as [`RegexFormat::parse_line`]
    /// does: trailing whitespace is trimmed first. Returns the trimmed text the spans of
    /// [`Self::span`] index, or `None` when the pattern does not match.
    ///
    /// With `spans` off only the answer is computed, which a pattern answers without
    /// resolving its groups; [`Self::span`] must not be called for that line.
    #[inline]
    pub(crate) fn matches<'a>(&mut self, format: &RegexFormat, line: &'a str, spans: bool) -> Option<&'a str> {
        let text = line.trim_end();
        let matched = if spans {
            format.regex.captures_read(&mut self.locations, text).is_some()
        } else {
            format.regex.is_match(text)
        };
        matched.then_some(text)
    }

    /// The byte range of `field`'s capture in the matched text; `None` when its group took no
    /// part in the match.
    #[inline]
    pub(crate) fn span(&self, format: &RegexFormat, field: usize) -> Option<(usize, usize)> {
        self.locations.get(format.fields[field].group)
    }
}

/// `value` as a timestamp of [`ACCESS_LOG_TIME_FORMAT`], decided without `chrono`'s format
/// interpreter when it has the one spelling servers write: `10/Oct/2000:13:55:36 -0700`.
///
/// `Some` is exactly `chrono::DateTime::parse_from_str(value, ACCESS_LOG_TIME_FORMAT)`. `None`
/// decides nothing: `chrono` accepts other spellings too (one-digit numbers, any letter case,
/// blanks, `+hh:mm`, a leap second) and rejects the rest, so the caller asks it.
#[inline]
pub(crate) fn parse_access_log_time(value: &str) -> Option<chrono::DateTime<chrono::FixedOffset>> {
    use chrono::TimeZone;
    let (year, month, day, hour, minute, second, offset) = access_log_time_fields(value.as_bytes())?;
    let local = chrono::NaiveDate::from_ymd_opt(year, month, day)?.and_hms_opt(hour, minute, second)?;
    chrono::FixedOffset::east_opt(offset)?
        .from_local_datetime(&local)
        .single()
}

/// Whether [`parse_access_log_time`] returns a timestamp for `value`, without building it.
#[inline]
pub(crate) fn is_access_log_time(value: &str) -> bool {
    access_log_time_fields(value.as_bytes()).is_some()
}

/// The fields of `dd/Mon/yyyy:HH:MM:SS ±hhmm` — year, month, day, hour, minute, second and the
/// offset in seconds — when every one is in range for a calendar date and a time of day.
#[inline]
fn access_log_time_fields(bytes: &[u8]) -> Option<(i32, u32, u32, u32, u32, u32, i32)> {
    let bytes: &[u8; 26] = bytes.try_into().ok()?;
    #[inline(always)]
    fn two(bytes: &[u8; 26], at: usize) -> Option<u32> {
        let (tens, ones) = (bytes[at].wrapping_sub(b'0'), bytes[at + 1].wrapping_sub(b'0'));
        (tens <= 9 && ones <= 9).then_some(u32::from(tens) * 10 + u32::from(ones))
    }
    if bytes[2] != b'/' || bytes[6] != b'/' || bytes[11] != b':' || bytes[14] != b':' || bytes[17] != b':' {
        return None;
    }
    if bytes[20] != b' ' {
        return None;
    }
    let sign = match bytes[21] {
        b'+' => 1,
        b'-' => -1,
        _ => return None,
    };
    let day = two(bytes, 0)?;
    let month = match &bytes[3..6] {
        b"Jan" => 1,
        b"Feb" => 2,
        b"Mar" => 3,
        b"Apr" => 4,
        b"May" => 5,
        b"Jun" => 6,
        b"Jul" => 7,
        b"Aug" => 8,
        b"Sep" => 9,
        b"Oct" => 10,
        b"Nov" => 11,
        b"Dec" => 12,
        _ => return None,
    };
    let year = (two(bytes, 7)? * 100 + two(bytes, 9)?) as i32;
    let (hour, minute, second) = (two(bytes, 12)?, two(bytes, 15)?, two(bytes, 18)?);
    let (offset_hours, offset_minutes) = (two(bytes, 22)?, two(bytes, 24)?);
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let days = match month {
        2 if leap => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    };
    // A leap second (`:60`) and an offset of a day or more are `chrono`'s to judge.
    if day == 0 || day > days || hour > 23 || minute > 59 || second > 59 || offset_hours > 23 || offset_minutes > 59 {
        return None;
    }
    let offset = sign * (offset_hours * 3600 + offset_minutes * 60) as i32;
    Some((year, month, day, hour, minute, second, offset))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every string the fast timestamp path accepts is one `chrono` accepts, with the same
    /// instant and offset; whatever it leaves undecided is left to `chrono`.
    #[test]
    fn the_fast_timestamp_path_agrees_with_chrono() {
        let reference = |value: &str| chrono::DateTime::parse_from_str(value, ACCESS_LOG_TIME_FORMAT).ok();
        let accepted = std::cell::Cell::new(0);
        let check = |value: &str| {
            let fast = parse_access_log_time(value);
            assert_eq!(is_access_log_time(value), fast.is_some(), "{value:?}");
            if let Some(fast) = fast {
                let expected = reference(value).unwrap_or_else(|| panic!("chrono rejects {value:?}"));
                assert_eq!(fast, expected, "{value:?}");
                assert_eq!(fast.offset(), expected.offset(), "{value:?}");
                assert_eq!(fast.to_rfc3339(), expected.to_rfc3339(), "{value:?}");
                accepted.set(accepted.get() + 1);
            }
        };
        const MONTHS: [&str; 14] = [
            "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec", "jan", "Foo",
        ];
        // Every day of every month over the years that decide leap days, at the edges of the
        // clock and of the offset.
        for year in [
            "0000", "0001", "0004", "0100", "0400", "1900", "1999", "2000", "2023", "2024", "2100", "9999",
        ] {
            for month in MONTHS {
                for day in 0..=32 {
                    for (time, offset) in [
                        ("00:00:00", "+0000"),
                        ("23:59:59", "-2359"),
                        ("12:30:59", "+2359"),
                        ("23:59:60", "+0000"),
                        ("24:00:00", "+0000"),
                        ("00:60:00", "-0000"),
                        ("13:55:36", "-0700"),
                        ("13:55:36", "+2400"),
                        ("13:55:36", "+0960"),
                    ] {
                        check(&format!("{day:02}/{month}/{year}:{time} {offset}"));
                    }
                }
            }
        }
        assert!(
            accepted.get() > 17_000,
            "{} timestamps took the fast path",
            accepted.get()
        );

        // Mutations of a valid timestamp: every byte replaced, dropped or doubled.
        let valid = "29/Feb/2024:13:55:36 -0700";
        let replacements = "0129:/ +-ZzJa\u{a0}\u{662}\u{2212}\t";
        for at in 0..valid.len() {
            for replacement in replacements.chars() {
                let mut mutated = valid.to_string();
                mutated.replace_range(at..=at, &replacement.to_string());
                check(&mutated);
            }
            let mut dropped = valid.to_string();
            dropped.remove(at);
            check(&dropped);
            let mut doubled = valid.to_string();
            doubled.insert(at, valid.as_bytes()[at] as char);
            check(&doubled);
        }
        for spelling in [
            "",
            "1/Oct/2000:3:5:6 -0700",
            "10/OCT/2000:13:55:36 -07:00",
            " 10/Oct/2000:13:55:36 +0000",
            "10/Oct/2000:13:55:36 +0000 ",
            "10/Oct/+2000:13:55:36 +0000",
            "10/Oct/2000:13:55:36  +0000",
        ] {
            check(spelling);
            assert!(!is_access_log_time(spelling), "{spelling:?} is left to chrono");
        }
    }

    /// The matcher finds a line's captures where `parse_line` finds them.
    #[test]
    fn the_matcher_reports_the_captures_parse_line_converts() {
        let format = RegexFormat::builtin("combined").unwrap();
        let mut matcher = format.matcher();
        let line = "127.0.0.1 - frank [10/Oct/2000:13:55:36 -0700] \"GET /a b HTTP/1.0\" 200 - \"\" \"agent\" \t\r\n";
        let text = matcher.matches(&format, line, true).unwrap();
        let record = format.parse_line(line).unwrap();
        assert_eq!(format.field_count(), record.len());
        for field in 0..format.field_count() {
            let (start, end) = matcher.span(&format, field).unwrap();
            let name = format.field_name(field);
            assert_eq!(format.field_index(name), Some(field));
            match (&record[name], format.field_type(field)) {
                (Value::String(value), CaptureType::String) => assert_eq!(value.as_str(), &text[start..end]),
                (Value::Null, CaptureType::Integer) => assert_eq!(&text[start..end], "-"),
                (Value::Int(value), CaptureType::Integer) => assert_eq!(value.to_string(), &text[start..end]),
                (Value::DateTime(value), CaptureType::DateTime(_)) => {
                    assert_eq!(Some(*value), parse_access_log_time(&text[start..end]))
                }
                other => panic!("{name}: {other:?}"),
            }
        }
        assert!(matcher.matches(&format, line, false).is_some());
        for mismatch in ["", "\n", "127.0.0.1 - frank\n"] {
            assert!(matcher.matches(&format, mismatch, true).is_none());
            assert!(matcher.matches(&format, mismatch, false).is_none());
            assert!(format.parse_line(mismatch).is_err());
        }
    }

    #[test]
    fn parses_named_captures_and_declared_types() {
        let definition: RegexFormatFile = toml::from_str(
            r#"
pattern = '^(?P<method>\S+) (?P<status>\d+) (?P<elapsed>[0-9.]+)$'
[types]
status = "int"
elapsed = "float"
"#,
        )
        .unwrap();
        let format = RegexFormat::from_definition(definition).unwrap();
        let values = format.parse_line("GET 200 1.5").unwrap();
        assert_eq!(values["method"], Value::String("GET".into()));
        assert_eq!(values["status"], Value::Int(200));
        assert_eq!(values["elapsed"], Value::Float(OrderedFloat::from(1.5)));
    }

    #[test]
    fn rejects_types_for_unknown_captures() {
        let definition: RegexFormatFile = toml::from_str(
            r#"
pattern = '^(?P<method>\S+)$'
[types]
status = "int"
"#,
        )
        .unwrap();
        assert!(matches!(
            RegexFormat::from_definition(definition),
            Err(RegexFormatError::UnknownCapture(name)) if name == "status"
        ));
    }

    #[test]
    fn parses_datetime_with_a_declared_chrono_format() {
        let definition: RegexFormatFile = toml::from_str(
            r#"
pattern = '^\[(?P<timestamp>[^]]+)\]$'
[types]
timestamp = "datetime:%d/%b/%Y:%H:%M:%S %z"
"#,
        )
        .unwrap();
        let format = RegexFormat::from_definition(definition).unwrap();
        let values = format.parse_line("[10/Oct/2000:13:55:36 -0700]").unwrap();
        assert_eq!(
            values["timestamp"],
            Value::DateTime(chrono::DateTime::parse_from_rfc3339("2000-10-10T13:55:36-07:00").unwrap())
        );
    }

    #[test]
    fn builtin_clf_treats_a_missing_typed_value_as_null() {
        let format = RegexFormat::builtin("clf").unwrap();
        let values = format
            .parse_line(r#"127.0.0.1 - - [10/Oct/2000:13:55:36 -0700] "GET / HTTP/1.0" 304 -"#)
            .unwrap();
        assert_eq!(values["status"], Value::Int(304));
        assert_eq!(values["body_bytes_sent"], Value::Null);
    }
}
