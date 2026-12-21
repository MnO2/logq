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

fn datetime_format_has_timezone(pattern: &str) -> bool {
    use chrono::format::{Fixed, Item, Numeric, StrftimeItems};
    StrftimeItems::new(pattern).any(|item| {
        matches!(
            item,
            Item::Fixed(
                Fixed::TimezoneOffset
                    | Fixed::TimezoneOffsetColon
                    | Fixed::TimezoneOffsetDoubleColon
                    | Fixed::TimezoneOffsetTripleColon
                    | Fixed::TimezoneOffsetColonZ
                    | Fixed::TimezoneOffsetZ
                    | Fixed::TimezoneName
                    | Fixed::RFC2822
                    | Fixed::RFC3339
            ) | Item::Numeric(Numeric::Timestamp, _)
        )
    })
}

pub(crate) fn parse_regex_datetime(
    value: &str,
    pattern: &str,
    has_tz: bool,
) -> Result<chrono::DateTime<chrono::FixedOffset>, chrono::format::ParseError> {
    if has_tz {
        chrono::DateTime::parse_from_str(value, pattern)
    } else {
        chrono::NaiveDateTime::parse_from_str(value, pattern).map(|naive| naive.and_utc().fixed_offset())
    }
}

#[derive(Debug)]
pub(crate) enum CaptureType {
    String,
    Integer,
    Float,
    DateTime(String, bool),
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
    /// A built-in format, whose lines [`tokenize_access_log`] splits without the regex engine.
    access_log: Option<AccessLog>,
}

/// The built-in formats: `combined` is `clf` followed by the quoted referer and user agent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AccessLog {
    Common,
    Combined,
}

/// The captures of `combined`, in the pattern's order; `clf` has the first eight.
const ACCESS_LOG_FIELDS: usize = 10;

/// The `chrono` format of the timestamp of the built-in formats.
pub(crate) const ACCESS_LOG_TIME_FORMAT: &str = "%d/%b/%Y:%H:%M:%S %z";

impl RegexFormat {
    pub(crate) fn from_file(path: &Path) -> Result<Self, RegexFormatError> {
        let contents = std::fs::read_to_string(path)?;
        let definition: RegexFormatFile = toml::from_str(&contents)?;
        Self::from_definition(definition)
    }

    pub(crate) fn schema_fields(&self) -> Vec<(String, String)> {
        self.fields
            .iter()
            .map(|f| {
                let ty = match &f.kind {
                    CaptureType::String => "String".to_string(),
                    CaptureType::Integer => "Int64".to_string(),
                    CaptureType::Float => "Float64".to_string(),
                    CaptureType::DateTime(fmt, _) => format!("DateTime ({fmt})"),
                };
                (f.name.clone(), ty)
            })
            .collect()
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
                r#"^(?P<remote_addr>\S+) \S+ (?P<remote_user>\S+) \[(?P<timestamp>[^]]+)\] "(?:-|(?P<method>(?:\\.|[^\s"\\])+)(?: (?P<path>(?:\\.|[^\s"\\])+)(?: (?P<protocol>(?:\\.|[^"\\])+))?)?|(?:\\.|[^"\\])*)" (?P<status>\d{3}) (?P<body_bytes_sent>\d+|-)$"#
            }
            "combined" => {
                r#"^(?P<remote_addr>\S+) \S+ (?P<remote_user>\S+) \[(?P<timestamp>[^]]+)\] "(?:-|(?P<method>(?:\\.|[^\s"\\])+)(?: (?P<path>(?:\\.|[^\s"\\])+)(?: (?P<protocol>(?:\\.|[^"\\])+))?)?|(?:\\.|[^"\\])*)" (?P<status>\d{3}) (?P<body_bytes_sent>\d+|-) "(?P<referer>(?:\\.|[^"\\])*)" "(?P<user_agent>(?:\\.|[^"\\])*)"$"#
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
        let mut format = Self::from_definition(RegexFormatFile {
            pattern: pattern.to_string(),
            types,
        })?;
        format.access_log = Some(if name == "clf" {
            AccessLog::Common
        } else {
            AccessLog::Combined
        });
        debug_assert!(format.fields.len() <= ACCESS_LOG_FIELDS);
        debug_assert!(
            format
                .fields
                .iter()
                .enumerate()
                .all(|(field, capture)| capture.group == field + 1)
        );
        Ok(format)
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
                        let fmt = value["datetime:".len()..].to_string();
                        let has_tz = datetime_format_has_timezone(&fmt);
                        CaptureType::DateTime(fmt, has_tz)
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

        Ok(Self {
            regex,
            fields,
            access_log: None,
        })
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
            tokens: [(0, 0); ACCESS_LOG_FIELDS],
            tokenized: false,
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
                CaptureType::DateTime(format, has_tz) => {
                    Value::DateTime(parse_regex_datetime(value, format, *has_tz).map_err(|source| {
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
    /// The captures of a line of a built-in format that the tokenizer split, by field.
    tokens: [(usize, usize); ACCESS_LOG_FIELDS],
    /// Whether the last match is the tokenizer's (`tokens`) or the regex engine's (`locations`).
    tokenized: bool,
}

impl LineMatcher {
    /// Matches `line` — the bytes of one line as `read_line` frames it — as the row reader
    /// does: the line must be UTF-8 (`read_line` fails otherwise), and trailing whitespace is
    /// trimmed before the pattern is applied ([`RegexFormat::parse_line`]). Returns the
    /// trimmed text, which the spans of [`Self::span`] index and which is UTF-8 with every
    /// span on character boundaries; `None` when the row reader fails the line here.
    ///
    /// With `spans` off only the answer is computed, which a pattern answers without
    /// resolving its groups; [`Self::span`] must not be called for that line.
    ///
    /// A line of a built-in format is split by [`tokenize_access_log`] when that decides it,
    /// and by the pattern otherwise: both report the pattern's one match.
    #[inline]
    pub(crate) fn matches<'a>(&mut self, format: &RegexFormat, line: &'a [u8], spans: bool) -> Option<&'a [u8]> {
        if let Some(shape) = format.access_log {
            if let Some(len) = tokenize_access_log(line, shape, &mut self.tokens) {
                // The tokenizer splits bytes; whether they are text is a separate question,
                // and for an ASCII line an answered one.
                if !line.is_ascii() && std::str::from_utf8(line).is_err() {
                    return None;
                }
                self.tokenized = true;
                return Some(&line[..len]);
            }
        }
        self.tokenized = false;
        let text = std::str::from_utf8(line).ok()?.trim_end();
        let matched = if spans {
            format.regex.captures_read(&mut self.locations, text).is_some()
        } else {
            format.regex.is_match(text)
        };
        matched.then_some(text.as_bytes())
    }

    /// The byte range of `field`'s capture in the matched text; `None` when its group took no
    /// part in the match.
    #[inline]
    pub(crate) fn span(&self, format: &RegexFormat, field: usize) -> Option<(usize, usize)> {
        if self.tokenized {
            // Every group of the built-in patterns takes part in a match.
            Some(self.tokens[field])
        } else {
            self.locations.get(format.fields[field].group)
        }
    }
}

/// The ASCII characters `trim_end` trims and `\S` excludes (Unicode `White_Space`).
#[inline(always)]
fn is_ascii_blank(byte: u8) -> bool {
    matches!(byte, b'\t'..=b'\r' | b' ')
}

/// `\S+ ` from `start`, where ASCII alone decides it: a run of visible ASCII characters
/// (`!` to `~`) ended by a space. Returns the index of the space.
#[inline(always)]
fn visible_word(text: &[u8], start: usize) -> Option<usize> {
    let mut at = start;
    while at < text.len() && (b'!'..=b'~').contains(&text[at]) {
        at += 1;
    }
    (at > start && text.get(at) == Some(&b' ')).then_some(at)
}

/// Visible ASCII word for request `method`/`path` without `"` or `\` (escaped quotes are left to the regex).
#[inline(always)]
fn request_word(text: &[u8], start: usize) -> Option<usize> {
    let mut at = start;
    while at < text.len() {
        let b = text[at];
        if !(b'!'..=b'~').contains(&b) || b == b'"' || b == b'\\' {
            break;
        }
        at += 1;
    }
    (at > start && text.get(at) == Some(&b' ')).then_some(at)
}

/// Find the closing `"` of an unescaped quoted field, bailing (`None`) if a backslash escape
/// appears so the compiled regex engine handles escaped quotes (`\"`, `\\`) authoritatively.
#[inline(always)]
fn unescaped_quote_end(text: &[u8], start: usize) -> Option<usize> {
    let rel = memchr::memchr2(b'"', b'\\', &text[start..])?;
    let pos = start + rel;
    (text[pos] == b'"').then_some(pos)
}

/// Splits one line of a built-in format — as `read_line` frames it — at its delimiters.
///
/// `Some(len)` says that the format's pattern matches `line.trim_end()`, that this is the
/// first `len` bytes of `line`, and that capture `i` lies at `spans[i]`. `None` decides
/// nothing and the pattern is asked.
///
/// The patterns are anchored and every repetition in them ends at a character its class
/// excludes (`\S+` at a space, `[^]]+` at `]`, `[^"]*` at `"`, `\d{3}` and `\d+` at a space
/// or the end), so a line has at most one match and it is found left to right without
/// backtracking. This function follows the same path wherever bytes decide it: a quoted or
/// bracketed part may hold any text, but a `\S+` part is taken only as visible ASCII and a
/// number only as ASCII digits — other characters there (controls, `\S` or `\d` beyond ASCII,
/// Unicode blanks) are left to the pattern, as is trailing whitespace beyond ASCII.
#[inline]
fn tokenize_access_log(
    line: &[u8],
    shape: AccessLog,
    spans: &mut [(usize, usize); ACCESS_LOG_FIELDS],
) -> Option<usize> {
    let mut end = line.len();
    while end > 0 && is_ascii_blank(line[end - 1]) {
        end -= 1;
    }
    let text = &line[..end];
    // Both patterns end in an ASCII character that is not a blank, so `trim_end` stops where
    // the loop above stopped when the line ends in one.
    match (shape, text.last()) {
        (AccessLog::Combined, Some(b'"')) | (AccessLog::Common, Some(b'0'..=b'9' | b'-')) => {}
        _ => return None,
    }

    // `(\S+) \S+ (\S+) \[`
    let address_end = visible_word(text, 0)?;
    let identity_end = visible_word(text, address_end + 1)?;
    let user_start = identity_end + 1;
    let user_end = visible_word(text, user_start)?;
    if text.get(user_end + 1) != Some(&b'[') {
        return None;
    }
    // `([^]]+)\] "`
    let time_start = user_end + 2;
    let time_end = time_start + memchr::memchr(b']', &text[time_start..])?;
    if time_end == time_start || !text[time_end..].starts_with(b"] \"") {
        return None;
    }
    // `(\S+) (\S+) ([^"\\]+)" ` (escaped quotes or `-`/empty/HTTP-0.9 requests fall back to regex)
    let method_start = time_end + 3;
    let method_end = request_word(text, method_start)?;
    let path_start = method_end + 1;
    let path_end = request_word(text, path_start)?;
    let protocol_start = path_end + 1;
    let protocol_end = unescaped_quote_end(text, protocol_start)?;
    if protocol_end == protocol_start || text.get(protocol_end + 1) != Some(&b' ') {
        return None;
    }
    // `(\d{3}) `
    let status_start = protocol_end + 2;
    let status_end = status_start + 3;
    let status = text.get(status_start..status_end)?;
    if !status.iter().all(u8::is_ascii_digit) || text.get(status_end) != Some(&b' ') {
        return None;
    }
    // `(\d+|-)`
    let size_start = status_end + 1;
    let mut size_end = size_start;
    if text.get(size_start) == Some(&b'-') {
        size_end += 1;
    } else {
        while size_end < end && text[size_end].is_ascii_digit() {
            size_end += 1;
        }
        if size_end == size_start {
            return None;
        }
    }
    spans[0] = (0, address_end);
    spans[1] = (user_start, user_end);
    spans[2] = (time_start, time_end);
    spans[3] = (method_start, method_end);
    spans[4] = (path_start, path_end);
    spans[5] = (protocol_start, protocol_end);
    spans[6] = (status_start, status_end);
    spans[7] = (size_start, size_end);
    match shape {
        AccessLog::Common => (size_end == end).then_some(end),
        AccessLog::Combined => {
            // ` "([^"]*)" "([^"]*)"$`
            if !text[size_end..].starts_with(b" \"") {
                return None;
            }
            let referer_start = size_end + 2;
            let referer_end = unescaped_quote_end(text, referer_start)?;
            if !text[referer_end..].starts_with(b"\" \"") {
                return None;
            }
            let agent_start = referer_end + 3;
            let agent_end = unescaped_quote_end(text, agent_start)?;
            spans[8] = (referer_start, referer_end);
            spans[9] = (agent_start, agent_end);
            (agent_end + 1 == end).then_some(end)
        }
    }
}

/// `value` as a timestamp of [`ACCESS_LOG_TIME_FORMAT`], decided without `chrono`'s format
/// interpreter when it has the one spelling servers write: `10/Oct/2000:13:55:36 -0700`.
///
/// `Some` is exactly `chrono::DateTime::parse_from_str(value, ACCESS_LOG_TIME_FORMAT)`. `None`
/// decides nothing: `chrono` accepts other spellings too (one-digit numbers, any letter case,
/// blanks, `+hh:mm`, a leap second) and rejects the rest, so the caller asks it.
#[inline]
pub(crate) fn parse_access_log_time(value: &[u8]) -> Option<chrono::DateTime<chrono::FixedOffset>> {
    use chrono::TimeZone;
    let (year, month, day, hour, minute, second, offset) = access_log_time_fields(value)?;
    let local = chrono::NaiveDate::from_ymd_opt(year, month, day)?.and_hms_opt(hour, minute, second)?;
    chrono::FixedOffset::east_opt(offset)?
        .from_local_datetime(&local)
        .single()
}

/// Whether [`parse_access_log_time`] returns a timestamp for `value`, without building it.
#[inline]
pub(crate) fn is_access_log_time(value: &[u8]) -> bool {
    access_log_time_fields(value).is_some()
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
            let fast = parse_access_log_time(value.as_bytes());
            assert_eq!(is_access_log_time(value.as_bytes()), fast.is_some(), "{value:?}");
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
            assert!(
                !is_access_log_time(spelling.as_bytes()),
                "{spelling:?} is left to chrono"
            );
        }
    }

    /// SplitMix64.
    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^ (z >> 31)
        }

        fn below(&mut self, n: usize) -> usize {
            (self.next() % n as u64) as usize
        }

        fn pick<'a>(&mut self, items: &[&'a str]) -> &'a str {
            items[self.below(items.len())]
        }
    }

    /// Whenever the tokenizer decides a line, the pattern matches the trimmed line with
    /// exactly those captures; and it decides the lines servers write.
    #[test]
    fn the_access_log_tokenizer_reports_the_patterns_match() {
        const WORDS: [&str; 14] = [
            "127.0.0.1",
            "-",
            "frank",
            "a\"b",
            "[x]",
            "ren\u{e9}",
            "\u{a0}",
            "a\u{2003}b",
            "x\u{1}y",
            "",
            "a b",
            "\u{7f}",
            "~!",
            "tab\there",
        ];
        const TIMES: [&str; 6] = [
            "10/Oct/2000:13:55:36 -0700",
            "",
            "]",
            "any [ text",
            "\u{2713} caf\u{e9}",
            "a\rb",
        ];
        const PROTOCOLS: [&str; 6] = ["HTTP/1.1", "two words HTTP/1.0", "", "\"", "\u{e9}", "]"];
        const STATUSES: [&str; 8] = [
            "200",
            "404",
            "20",
            "2000",
            "\u{662}\u{660}\u{660}",
            "2\u{660}0",
            "abc",
            "-",
        ];
        const SIZES: [&str; 9] = [
            "0",
            "2326",
            "-",
            "--",
            "12\u{663}",
            "\u{665}",
            "",
            "-1",
            "99999999999999999999999",
        ];
        const QUOTED: [&str; 9] = [
            "-",
            "",
            "https://example.com/?q=a b",
            "na\u{ef}ve \u{2713}",
            "a\"b",
            "a\\\"b",
            "a\\\\b",
            "tab\there",
            "x\\",
        ];
        const SEPARATORS: [&str; 5] = [" ", " ", " ", "  ", "\t"];
        const ENDINGS: [&str; 12] = [
            "\n",
            "\n",
            "\n",
            "",
            "\r\n",
            "  \n",
            "\t\u{b}\u{c}\r\n",
            "\u{a0}\n",
            "\u{2003} \n",
            " x\n",
            "\u{1c}\n",
            "\u{85}\n",
        ];
        let mut rng = Rng(20_261_205);
        for (name, shape) in [("clf", AccessLog::Common), ("combined", AccessLog::Combined)] {
            let format = RegexFormat::builtin(name).unwrap();
            assert_eq!(format.access_log, Some(shape));
            let mut locations = format.regex.capture_locations();
            let (mut decided, mut ordinary, mut ordinary_decided) = (0, 0, 0);
            for round in 0..300_000 {
                // Ordinary lines, and lines with something odd in a few places.
                let odd = round % 3 != 0;
                let pick = |usual: &[&'static str], all: &[&'static str], rng: &mut Rng| {
                    if odd && rng.below(5) == 0 {
                        rng.pick(all)
                    } else {
                        rng.pick(usual)
                    }
                };
                let mut line = String::new();
                for _ in 0..3 {
                    line.push_str(pick(&WORDS[..3], &WORDS, &mut rng));
                    line.push_str(pick(&SEPARATORS[..1], &SEPARATORS, &mut rng));
                }
                line.push('[');
                line.push_str(pick(&TIMES[..1], &TIMES, &mut rng));
                line.push_str(pick(&["] \""], &["] \"", "]\"", "] ", "]  \""], &mut rng));
                line.push_str(pick(&["GET", "POST"], &WORDS, &mut rng));
                line.push_str(pick(&SEPARATORS[..1], &SEPARATORS, &mut rng));
                line.push_str(pick(&["/", "/a?b=c"], &WORDS, &mut rng));
                line.push_str(pick(&SEPARATORS[..1], &SEPARATORS, &mut rng));
                line.push_str(pick(&PROTOCOLS[..2], &PROTOCOLS, &mut rng));
                line.push_str(pick(&["\" "], &["\" ", "\"", "\"  "], &mut rng));
                line.push_str(pick(&STATUSES[..2], &STATUSES, &mut rng));
                line.push_str(pick(&SEPARATORS[..1], &SEPARATORS, &mut rng));
                line.push_str(pick(&SIZES[..3], &SIZES, &mut rng));
                if shape == AccessLog::Combined || (odd && rng.below(40) == 0) {
                    line.push_str(pick(&[" \""], &[" \"", "\"", "  \""], &mut rng));
                    line.push_str(pick(&QUOTED[..4], &QUOTED, &mut rng));
                    line.push_str(pick(&["\" \""], &["\" \"", "\"\"", "\"  \""], &mut rng));
                    line.push_str(pick(&QUOTED[..4], &QUOTED, &mut rng));
                    line.push_str(pick(&["\""], &["\"", ""], &mut rng));
                }
                line.push_str(pick(&ENDINGS[..3], &ENDINGS, &mut rng));

                let mut spans = [(usize::MAX, usize::MAX); ACCESS_LOG_FIELDS];
                let tokenized = tokenize_access_log(line.as_bytes(), shape, &mut spans);
                let text = line.trim_end();
                let matched = format.regex.captures_read(&mut locations, text).is_some();
                ordinary += usize::from(!odd);
                if let Some(len) = tokenized {
                    decided += 1;
                    ordinary_decided += usize::from(!odd);
                    assert!(matched, "{name}: the pattern does not match {line:?}");
                    assert_eq!(len, text.len(), "{name}: {line:?}");
                    for (field, capture) in format.fields.iter().enumerate() {
                        assert_eq!(
                            Some(spans[field]),
                            locations.get(capture.group),
                            "{name}: capture `{}` of {line:?}",
                            capture.name
                        );
                    }
                } else if !odd {
                    panic!("{name}: an ordinary line is left to the pattern: {line:?}");
                }
            }
            assert_eq!(ordinary, ordinary_decided);
            assert!(
                decided > ordinary + 10_000,
                "{name}: {decided} lines decided, {ordinary} of them ordinary"
            );
        }
    }

    /// The matcher finds a line's captures where `parse_line` finds them, whether the
    /// tokenizer or the pattern splits the line.
    #[test]
    fn the_matcher_reports_the_captures_parse_line_converts() {
        let format = RegexFormat::builtin("combined").unwrap();
        let mut matcher = format.matcher();
        for (line, tokenized) in [
            (
                "127.0.0.1 - frank [10/Oct/2000:13:55:36 -0700] \"GET /a b HTTP/1.0\" 200 - \"\" \"agent\" \t\r\n",
                true,
            ),
            (
                "127.0.0.1 - frank [10/Oct/2000:13:55:36 -0700] \"GET / HTTP/1.0\" 404 17 \"r\u{e9}f\" \"\u{2713}\"",
                true,
            ),
            // A user name beyond ASCII and a Unicode blank at the end: the pattern's to split.
            (
                "::1 - ren\u{e9} [10/Oct/2000:13:55:36 -0700] \"GET / HTTP/1.0\" 200 5 \"-\" \"agent\"\u{a0}\n",
                false,
            ),
        ] {
            let text = matcher.matches(&format, line.as_bytes(), true).unwrap();
            assert_eq!(text, line.trim_end().as_bytes());
            assert_eq!(matcher.tokenized, tokenized, "{line:?}");
            let record = format.parse_line(line).unwrap();
            assert_eq!(format.field_count(), record.len());
            for field in 0..format.field_count() {
                let (start, end) = matcher.span(&format, field).unwrap();
                let capture = std::str::from_utf8(&text[start..end]).unwrap();
                let name = format.field_name(field);
                assert_eq!(format.field_index(name), Some(field));
                match (&record[name], format.field_type(field)) {
                    (Value::String(value), CaptureType::String) => assert_eq!(value.as_str(), capture),
                    (Value::Null, CaptureType::Integer) => assert_eq!(capture, "-"),
                    (Value::Int(value), CaptureType::Integer) => assert_eq!(value.to_string(), capture),
                    (Value::DateTime(value), CaptureType::DateTime(..)) => {
                        assert_eq!(Some(*value), parse_access_log_time(capture.as_bytes()))
                    }
                    other => panic!("{name}: {other:?}"),
                }
            }
            assert!(matcher.matches(&format, line.as_bytes(), false).is_some());
        }
        for mismatch in ["", "\n", "127.0.0.1 - frank\n"] {
            assert!(matcher.matches(&format, mismatch.as_bytes(), true).is_none());
            assert!(matcher.matches(&format, mismatch.as_bytes(), false).is_none());
            assert!(format.parse_line(mismatch).is_err());
        }
        // A line that is not UTF-8 is no line to `read_line`, wherever the bad byte sits:
        // in a part the tokenizer takes as it is, or in one it leaves to the pattern.
        for not_text in [
            &b"h - - [10/Oct/2000:13:55:36 -0700] \"GET / HTTP/1.0\" 200 5 \"-\" \"a\xffb\"\n"[..],
            b"h - \xff [10/Oct/2000:13:55:36 -0700] \"GET / HTTP/1.0\" 200 5 \"-\" \"ab\"\n",
            b"h - - [10/Oct/2000:13:55:36 -0700] \"GET / HTTP/1.0\" 200 5 \"-\" \"ab\"\xc3\n",
        ] {
            assert!(matcher.matches(&format, not_text, true).is_none());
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
