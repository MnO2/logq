//! The runtime [`Value`] and the shared types around it: hosts and HTTP requests of the
//! fixed log formats, time intervals, path lookup in records (`get_value_by_path_expr`), and
//! the data source registry. A field that is absent reads as MISSING.

use crate::common;
use crate::functions::FunctionRegistry;
use crate::syntax::ast;
use chrono;
use compact_str::CompactString;
use linked_hash_map::LinkedHashMap;
use ordered_float::OrderedFloat;
use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::hash::{Hash, Hasher};
use std::path::PathBuf;
use std::result;
use std::sync::Arc;
use url;

/// `-2^63` as `f64` (exact in IEEE-754 binary64, bit pattern `0xC3E0_0000_0000_0000`).
pub(crate) const MIN_I64_F64: f64 = -9223372036854775808.0;
/// `+2^63` as `f64` (exact in IEEE-754 binary64, bit pattern `0x43E0_0000_0000_0000`).
/// The largest `f64` strictly below `2^63` is `2^63 - 1024 = 9223372036854774784.0`,
/// which is exact in `i64`.
pub(crate) const MAX_I64_EXCL_F64: f64 = 9223372036854775808.0;

/// Canonical IEEE-754 binary64 bit pattern for hashing/keying non-integral floats:
/// all NaN payloads collapse to `f64::NAN.to_bits()`, and `-0.0` collapses to `0.0`.
#[inline]
pub(crate) fn canonical_f64_bits(f: f64) -> u64 {
    if f.is_nan() {
        f64::NAN.to_bits()
    } else if f == 0.0 {
        0.0f64.to_bits()
    } else {
        f.to_bits()
    }
}

/// If `f` is a finite integral binary64 value in `i64::MIN..=i64::MAX`, return that exact `i64`.
/// Formally verified equivalent to `f64NumKey b = intNumKey i` (`f64ToExactI64_iff` in `lean/Logq/Value.lean`).
#[inline]
pub(crate) fn f64_to_exact_i64(f: f64) -> Option<i64> {
    if f.is_finite() && (MIN_I64_F64..MAX_I64_EXCL_F64).contains(&f) && f.trunc() == f {
        Some(f as i64)
    } else {
        None
    }
}

/// Checked truncation toward zero for `CAST(f64 AS INT)`: accepts finite values in `[-2^63, 2^63)`
/// and rejects non-finite or out-of-range values without saturating (`f64TruncToCheckedI64_inI64`).
#[inline]
pub(crate) fn f64_trunc_to_checked_i64(f: f64) -> Option<i64> {
    if f.is_finite() && (MIN_I64_F64..MAX_I64_EXCL_F64).contains(&f) {
        Some(f.trunc() as i64)
    } else {
        None
    }
}

/// Exact mathematical ordering between an `i64` and an `f64` without rounding `i` through `f64`.
/// Matches `OrderedFloat<f64>` conventions: `-0.0 == 0 == 0.0`, NaN is greater than every number.
/// Formally verified in `lean/Logq/Value.lean` (`cmpI64F64_eq`).
#[inline]
pub(crate) fn cmp_i64_f64(i: i64, f: f64) -> Ordering {
    if f.is_nan() {
        return Ordering::Less;
    }
    if f < MIN_I64_F64 {
        return Ordering::Greater;
    }
    if f >= MAX_I64_EXCL_F64 {
        return Ordering::Less;
    }
    let t = f.trunc();
    let ti = t as i64;
    match i.cmp(&ti) {
        Ordering::Less => Ordering::Less,
        Ordering::Greater => Ordering::Greater,
        Ordering::Equal => {
            if f > t {
                Ordering::Less
            } else if f < t {
                Ordering::Greater
            } else {
                Ordering::Equal
            }
        }
    }
}

#[derive(Clone, Debug)]
pub enum Value {
    Int(i64),
    Float(OrderedFloat<f64>),
    Boolean(bool),
    String(CompactString),
    Null,
    DateTime(chrono::DateTime<chrono::offset::FixedOffset>),
    HttpRequest(Box<common::types::HttpRequest>),
    Host(Box<common::types::Host>),
    Missing,
    Object(Box<LinkedHashMap<String, Value>>),
    Array(Vec<Value>),
}

impl Value {
    /// The name of this value's type, as the `typeof` function gives it.
    pub(crate) fn type_name(&self) -> &'static str {
        match self {
            Value::Int(_) => "integer",
            Value::Float(_) => "float",
            Value::String(_) => "string",
            Value::Boolean(_) => "boolean",
            Value::Null => "null",
            Value::Missing => "missing",
            Value::DateTime(_) => "datetime",
            Value::Array(_) => "array",
            Value::Object(_) => "object",
            Value::HttpRequest(_) => "http_request",
            Value::Host(_) => "host",
        }
    }
}

impl PartialEq for Value {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Value::Int(a), Value::Int(b)) => a == b,
            (Value::Float(a), Value::Float(b)) => a == b,
            (Value::Int(i), Value::Float(f)) | (Value::Float(f), Value::Int(i)) => {
                f64_to_exact_i64(f.into_inner()) == Some(*i)
            }
            (Value::Boolean(a), Value::Boolean(b)) => a == b,
            (Value::String(a), Value::String(b)) => a == b,
            (Value::Null, Value::Null) => true,
            (Value::Missing, Value::Missing) => true,
            (Value::DateTime(a), Value::DateTime(b)) => a == b,
            (Value::HttpRequest(a), Value::HttpRequest(b)) => a == b,
            (Value::Host(a), Value::Host(b)) => a == b,
            (Value::Object(a), Value::Object(b)) => a == b,
            (Value::Array(a), Value::Array(b)) => a == b,
            _ => false,
        }
    }
}

impl Eq for Value {}

impl Hash for Value {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            Value::Int(i) => {
                0u8.hash(state);
                i.hash(state);
            }
            Value::Float(f) => {
                let v = f.into_inner();
                if let Some(i) = f64_to_exact_i64(v) {
                    0u8.hash(state);
                    i.hash(state);
                } else {
                    1u8.hash(state);
                    canonical_f64_bits(v).hash(state);
                }
            }
            Value::Boolean(b) => {
                2u8.hash(state);
                b.hash(state);
            }
            Value::String(s) => {
                3u8.hash(state);
                s.hash(state);
            }
            Value::Null => 4u8.hash(state),
            Value::DateTime(dt) => {
                5u8.hash(state);
                dt.hash(state);
            }
            Value::HttpRequest(r) => {
                6u8.hash(state);
                r.hash(state);
            }
            Value::Host(h) => {
                7u8.hash(state);
                h.hash(state);
            }
            Value::Missing => 8u8.hash(state),
            Value::Object(o) => {
                9u8.hash(state);
                o.hash(state);
            }
            Value::Array(a) => {
                10u8.hash(state);
                a.hash(state);
            }
        }
    }
}

pub(crate) type ParseHostResult<T> = result::Result<T, ParseHostError>;

#[derive(thiserror::Error, Debug)]
pub enum ParseHostError {
    #[error("Parse Host Error")]
    ParseHost,
    #[error("{0}")]
    ParsePort(#[from] std::num::ParseIntError),
}

pub(crate) type Hostname = String;
pub(crate) type Port = u16;

#[derive(PartialEq, Eq, Hash, Clone, Debug)]
pub struct Host {
    pub hostname: Hostname,
    pub port: Port,
}

impl fmt::Display for Host {
    fn fmt(&self, fmt: &mut fmt::Formatter) -> fmt::Result {
        write!(fmt, "{}:{}", self.hostname, self.port)
    }
}

/// The host name and port of a `host:port` field, borrowed from it.
fn host_parts(s: &str) -> ParseHostResult<(&str, u16)> {
    let (hostname, port) = s.rsplit_once(':').ok_or(ParseHostError::ParseHost)?;
    Ok((hostname, port.parse::<u16>()?))
}

pub(crate) fn parse_host(s: &str) -> ParseHostResult<Host> {
    let (hostname, port) = host_parts(s)?;
    Ok(Host {
        hostname: hostname.to_string(),
        port,
    })
}

pub(crate) type ParseHttpRequestResult<T> = result::Result<T, ParseHttpRequestError>;

#[derive(thiserror::Error, Debug)]
pub enum ParseHttpRequestError {
    #[error("Parse Http Method Error")]
    ParseHttpMethod,
    #[error("{0}")]
    ParseUrl(#[from] url::ParseError),
    #[error("Parse Http Version Error")]
    ParseHttpVersion,
    #[error("Missing Field")]
    MissingField,
}

pub(crate) type HttpMethod = std::borrow::Cow<'static, str>;
pub(crate) type HttpVersion = std::borrow::Cow<'static, str>;

/// The request line of a client. Clients send anything, and a load balancer logs it: a line that is
/// not `METHOD URL VERSION` is in `url_raw` as it is, and the other two are empty, which they never
/// are in a request line.
#[derive(PartialEq, Eq, Hash, Clone, Debug)]
pub struct HttpRequest {
    pub http_method: std::borrow::Cow<'static, str>,
    pub url_raw: String,
    pub http_version: std::borrow::Cow<'static, str>,
}

impl HttpRequest {
    /// Parse the URL on demand. Only needed for url_* functions.
    pub fn parsed_url(&self) -> Result<url::Url, url::ParseError> {
        url::Url::parse(&self.url_raw)
    }

    fn unread(line: String) -> Self {
        HttpRequest {
            http_method: "".into(),
            url_raw: line,
            http_version: "".into(),
        }
    }

    /// The parts of a request that was written to a temporary file.
    pub(crate) fn from_parts(method: &str, url_raw: String, version: &str) -> ParseHttpRequestResult<Self> {
        if method.is_empty() && version.is_empty() {
            return Ok(Self::unread(url_raw));
        }
        Ok(HttpRequest {
            http_method: parse_http_method(method)?,
            url_raw,
            http_version: parse_http_version(version)?,
        })
    }
}

impl fmt::Display for HttpRequest {
    fn fmt(&self, fmt: &mut fmt::Formatter) -> fmt::Result {
        if self.http_method.is_empty() && self.http_version.is_empty() {
            return fmt.write_str(&self.url_raw);
        }
        fmt.write_str(&self.http_method)?;
        fmt.write_str(" ")?;
        fmt.write_str(&self.url_raw)?;
        fmt.write_str(" ")?;
        fmt.write_str(&self.http_version)?;
        Ok(())
    }
}

#[inline]
fn is_http_tchar(b: u8) -> bool {
    b.is_ascii_alphanumeric()
        || matches!(
            b,
            b'!' | b'#' | b'$' | b'%' | b'&' | b'\'' | b'*' | b'+' | b'-' | b'.' | b'^' | b'_' | b'`' | b'|' | b'~'
        )
}

fn parse_http_method(s: &str) -> ParseHttpRequestResult<HttpMethod> {
    use std::borrow::Cow;
    match s {
        "GET" => Ok(Cow::Borrowed("GET")),
        "POST" => Ok(Cow::Borrowed("POST")),
        "DELETE" => Ok(Cow::Borrowed("DELETE")),
        "HEAD" => Ok(Cow::Borrowed("HEAD")),
        "PUT" => Ok(Cow::Borrowed("PUT")),
        "PATCH" => Ok(Cow::Borrowed("PATCH")),
        "OPTIONS" => Ok(Cow::Borrowed("OPTIONS")),
        "CONNECT" => Ok(Cow::Borrowed("CONNECT")),
        "TRACE" => Ok(Cow::Borrowed("TRACE")),
        _ if !s.is_empty() && s.bytes().all(is_http_tchar) => Ok(Cow::Owned(s.to_string())),
        _ => Err(ParseHttpRequestError::ParseHttpMethod),
    }
}

fn parse_http_version(s: &str) -> ParseHttpRequestResult<HttpVersion> {
    use std::borrow::Cow;
    match s {
        "HTTP/1.1" => Ok(Cow::Borrowed("HTTP/1.1")),
        "HTTP/1.0" => Ok(Cow::Borrowed("HTTP/1.0")),
        "HTTP/2" => Ok(Cow::Borrowed("HTTP/2")),
        "HTTP/2.0" => Ok(Cow::Borrowed("HTTP/2.0")),
        "HTTP/3" => Ok(Cow::Borrowed("HTTP/3")),
        "HTTP/0.9" => Ok(Cow::Borrowed("HTTP/0.9")),
        "HTTP/3.0" => Ok(Cow::Borrowed("HTTP/3.0")),
        _ => {
            if let Some(ver) = s.strip_prefix("HTTP/") {
                let valid = match ver.split_once('.') {
                    Some((maj, min)) => {
                        !maj.is_empty()
                            && !min.is_empty()
                            && maj.bytes().all(|b| b.is_ascii_digit())
                            && min.bytes().all(|b| b.is_ascii_digit())
                    }
                    None => !ver.is_empty() && ver.bytes().all(|b| b.is_ascii_digit()),
                };
                if valid {
                    return Ok(Cow::Owned(s.to_string()));
                }
            }
            Err(ParseHttpRequestError::ParseHttpVersion)
        }
    }
}

/// The method, raw URL and version of a `METHOD URL VERSION` field; the URL is borrowed.
/// Uses `rsplit_once` for the version so URLs containing spaces still parse cleanly.
fn http_request_parts(s: &str) -> ParseHttpRequestResult<(HttpMethod, &str, HttpVersion)> {
    let (method_str, rest) = s.split_once(' ').ok_or(ParseHttpRequestError::MissingField)?;
    let (url_raw, version_str) = rest.rsplit_once(' ').ok_or(ParseHttpRequestError::MissingField)?;

    let http_method = parse_http_method(method_str)?;
    let http_version = parse_http_version(version_str)?;
    Ok((http_method, url_raw, http_version))
}

/// The URL of a `METHOD URL VERSION` line, or `None` if `s` is something else.
pub(crate) fn url_of_request_line(s: &str) -> Option<&str> {
    http_request_parts(s).ok().map(|(_, url, _)| url)
}

pub(crate) fn parse_http_request(s: &str) -> ParseHttpRequestResult<HttpRequest> {
    let (http_method, url_raw, http_version) = http_request_parts(s)?;
    Ok(HttpRequest {
        http_method,
        url_raw: url_raw.to_string(),
        http_version,
    })
}

/// Read a fixed-format `request` field, treating ELB/ALB sentinel values `"-"` and `"- - -"`
/// (emitted for TCP/SSL listeners) as SQL `NULL`. Anything else that is no request line is kept.
pub(crate) fn parse_nullable_http_request(s: &str) -> Option<HttpRequest> {
    let inner = s.trim_matches('"');
    let trimmed = inner.trim();
    if trimmed == "-" || trimmed == "- - -" {
        return None;
    }
    Some(parse_http_request(inner).unwrap_or_else(|_| HttpRequest::unread(inner.to_string())))
}

pub(crate) type ParseTimeIntervalResult<T> = result::Result<T, ParseTimeIntervalError>;

#[derive(thiserror::Error, PartialEq, Eq, Clone, Debug)]
pub enum ParseTimeIntervalError {
    #[error("Parse Integral Error: {0}")]
    ParseIntegral(#[from] std::num::ParseIntError),
    #[error("Missing Part")]
    MissingPart,
    #[error("Unknown Time Unit")]
    UnknownTimeUnit,
    #[error("Unexpected trailing token in time interval")]
    UnexpectedToken,
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub(crate) enum TimeIntervalUnit {
    Second,
    Minute,
    Hour,
    Day,
    Month,
    Year,
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub(crate) struct TimeInterval {
    pub(crate) n: u32,
    pub(crate) unit: TimeIntervalUnit,
}

pub(crate) type ParseDatePartResult<T> = result::Result<T, ParseDatePartError>;

#[derive(thiserror::Error, PartialEq, Eq, Clone, Debug)]
pub enum ParseDatePartError {
    #[error("Unknown DatePart Unit")]
    UnknownDatePartUnit,
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub(crate) enum DatePartUnit {
    Millisecond,
    Second,
    Minute,
    Hour,
    Day,
    Week,
    Month,
    Quarter,
    Year,
    Dow,
    IsoDow,
    Doy,
    Epoch,
}

pub(crate) fn parse_date_part_unit(s: &str) -> ParseDatePartResult<DatePartUnit> {
    if s.eq_ignore_ascii_case("millisecond") || s.eq_ignore_ascii_case("milliseconds") {
        Ok(DatePartUnit::Millisecond)
    } else if s.eq_ignore_ascii_case("second") || s.eq_ignore_ascii_case("seconds") {
        Ok(DatePartUnit::Second)
    } else if s.eq_ignore_ascii_case("minute") || s.eq_ignore_ascii_case("minutes") {
        Ok(DatePartUnit::Minute)
    } else if s.eq_ignore_ascii_case("hour") || s.eq_ignore_ascii_case("hours") {
        Ok(DatePartUnit::Hour)
    } else if s.eq_ignore_ascii_case("day") || s.eq_ignore_ascii_case("days") {
        Ok(DatePartUnit::Day)
    } else if s.eq_ignore_ascii_case("week") || s.eq_ignore_ascii_case("weeks") {
        Ok(DatePartUnit::Week)
    } else if s.eq_ignore_ascii_case("month") || s.eq_ignore_ascii_case("months") {
        Ok(DatePartUnit::Month)
    } else if s.eq_ignore_ascii_case("quarter") || s.eq_ignore_ascii_case("quarters") {
        Ok(DatePartUnit::Quarter)
    } else if s.eq_ignore_ascii_case("year") || s.eq_ignore_ascii_case("years") {
        Ok(DatePartUnit::Year)
    } else if s.eq_ignore_ascii_case("dow") || s.eq_ignore_ascii_case("dayofweek") {
        Ok(DatePartUnit::Dow)
    } else if s.eq_ignore_ascii_case("isodow") || s.eq_ignore_ascii_case("day_of_week") {
        Ok(DatePartUnit::IsoDow)
    } else if s.eq_ignore_ascii_case("doy")
        || s.eq_ignore_ascii_case("dayofyear")
        || s.eq_ignore_ascii_case("day_of_year")
    {
        Ok(DatePartUnit::Doy)
    } else if s.eq_ignore_ascii_case("epoch") {
        Ok(DatePartUnit::Epoch)
    } else {
        Err(ParseDatePartError::UnknownDatePartUnit)
    }
}

pub(crate) fn parse_time_interval_unit(s: &str, plural: bool) -> ParseTimeIntervalResult<TimeIntervalUnit> {
    if plural {
        if s.eq_ignore_ascii_case("seconds") {
            Ok(TimeIntervalUnit::Second)
        } else if s.eq_ignore_ascii_case("minutes") {
            Ok(TimeIntervalUnit::Minute)
        } else if s.eq_ignore_ascii_case("hours") {
            Ok(TimeIntervalUnit::Hour)
        } else if s.eq_ignore_ascii_case("days") {
            Ok(TimeIntervalUnit::Day)
        } else if s.eq_ignore_ascii_case("months") {
            Ok(TimeIntervalUnit::Month)
        } else if s.eq_ignore_ascii_case("years") {
            Ok(TimeIntervalUnit::Year)
        } else {
            Err(ParseTimeIntervalError::UnknownTimeUnit)
        }
    } else if s.eq_ignore_ascii_case("second") {
        Ok(TimeIntervalUnit::Second)
    } else if s.eq_ignore_ascii_case("minute") {
        Ok(TimeIntervalUnit::Minute)
    } else if s.eq_ignore_ascii_case("hour") {
        Ok(TimeIntervalUnit::Hour)
    } else if s.eq_ignore_ascii_case("day") {
        Ok(TimeIntervalUnit::Day)
    } else if s.eq_ignore_ascii_case("month") {
        Ok(TimeIntervalUnit::Month)
    } else if s.eq_ignore_ascii_case("year") {
        Ok(TimeIntervalUnit::Year)
    } else {
        Err(ParseTimeIntervalError::UnknownTimeUnit)
    }
}

pub(crate) fn parse_time_interval(s: &str) -> ParseTimeIntervalResult<TimeInterval> {
    if !s.chars().any(char::is_whitespace) {
        if let Some(split_at) = s.find(|c: char| !c.is_ascii_digit()) {
            if split_at > 0 {
                let n = s[..split_at].parse::<u32>()?;
                let suffix = &s[split_at..];
                let unit = if suffix.eq_ignore_ascii_case("s") {
                    TimeIntervalUnit::Second
                } else if suffix.eq_ignore_ascii_case("m") {
                    TimeIntervalUnit::Minute
                } else if suffix.eq_ignore_ascii_case("h") {
                    TimeIntervalUnit::Hour
                } else if suffix.eq_ignore_ascii_case("d") {
                    TimeIntervalUnit::Day
                } else {
                    return Err(ParseTimeIntervalError::UnknownTimeUnit);
                };
                return Ok(TimeInterval { n, unit });
            }
        }
    }

    let mut iter = s.split_whitespace();

    let integral_opt = if let Some(token) = iter.next() {
        let integral = token.parse::<u32>()?;
        Some(integral)
    } else {
        None
    };

    let time_unit_opt = if let (Some(token), Some(_)) = (iter.next(), integral_opt) {
        let time_unit = parse_time_interval_unit(token, true).or_else(|_| parse_time_interval_unit(token, false))?;
        Some(time_unit)
    } else {
        None
    };

    if iter.next().is_some() {
        return Err(ParseTimeIntervalError::UnexpectedToken);
    }

    if let (Some(integral), Some(time_unit)) = (integral_opt, time_unit_opt) {
        let interval = TimeInterval {
            n: integral,
            unit: time_unit,
        };

        Ok(interval)
    } else {
        Err(ParseTimeIntervalError::MissingPart)
    }
}

pub(crate) type Tuple = Vec<Value>;
pub type VariableName = String;
pub type Variables = LinkedHashMap<String, Value>;

/// Unique planner-assigned identity for one query block's disambiguated internal output slots
/// (e.g. `SELECT x AS a, y AS a` inside a set operation). Carried out-of-band on row `Record`s
/// so different branches cannot collide and raw user JSON keys — even ones sharing an internal
/// prefix — are never confused with planner-synthesized slots.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SlotGroupId(pub std::num::NonZeroU32);

impl SlotGroupId {
    #[inline]
    pub fn new(id: u32) -> Option<Self> {
        std::num::NonZeroU32::new(id).map(Self)
    }

    #[inline]
    pub fn get(self) -> u32 {
        self.0.get()
    }
}

/// Named finalization rule collapsing one [`SlotGroupId`]'s planner-synthesized physical slots
/// back to their user-visible logical column names (last-occurrence wins).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotCollapseRule {
    pub group_id: SlotGroupId,
    pub physical_names: Vec<VariableName>,
    pub logical_names: Vec<VariableName>,
}

/// Runtime positional alignment policy for set operations (`UNION`, `INTERSECT`, `EXCEPT`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum SetOpAlignment {
    /// No runtime positional renaming: branches are already statically aligned at plan time, or
    /// both branches are schemaless `SELECT *` without aligned target slots (PartiQL named-record
    /// identity).
    #[default]
    ExactNames,
    /// At least one branch is runtime-dynamic while at least one side establishes positional
    /// target slots: align matching-arity rows/probes **only** when BOTH branches emit a single
    /// uniform schema across their entire stream (never rewriting heterogeneous PartiQL records).
    ///
    /// - `left_uniform`: `true` iff `left` is statically guaranteed uniform (`Static` or
    ///   `Inferred`), so `INTERSECT`/`EXCEPT` streams `left` without runtime homogeneity probing.
    /// - `right_uniform`: `true` iff `right` is statically guaranteed uniform, so `UNION` streams
    ///   `right` without runtime homogeneity probing once `left` completes.
    /// - `static_left_targets`: known physical column names of `left` when `left` has static or
    ///   aligned slots, used as the `UNION` alignment target when `left` is statically uniform or
    ///   empty (`WHERE false`) — never when a dynamic `left` emitted heterogeneous schemas.
    /// - `static_left_slot_group`: out-of-band [`SlotGroupId`] of `static_left_targets` when
    ///   `left`'s slots are planner-synthesized internal slots, so aligned right rows inherit the
    ///   left branch's slot group identity.
    DynamicPositional {
        left_uniform: bool,
        right_uniform: bool,
        static_left_targets: Option<Vec<VariableName>>,
        static_left_slot_group: Option<SlotGroupId>,
    },
}

impl SetOpAlignment {
    /// Whether `LIMIT`/`OFFSET` may safely be pushed into the right branch of a `UNION ALL`.
    /// Disabled when `DynamicPositional` has a runtime-dynamic right branch (`right_uniform: false`)
    /// whose full-stream schema homogeneity must be observed before deciding positional alignment.
    #[inline]
    pub(crate) fn allows_right_limit_pushdown(&self) -> bool {
        match self {
            Self::ExactNames => true,
            Self::DynamicPositional { right_uniform, .. } => *right_uniform,
        }
    }
}

/// Apply remaining path segments (starting at index `from`) to a single Value.
pub(crate) fn apply_path_to_value(path_expr: &ast::PathExpr, from: usize, value: &Value) -> Value {
    if from >= path_expr.path_segments.len() {
        return value.clone();
    }

    match &path_expr.path_segments[from] {
        ast::PathSegment::AttrName(attr_name) => match value {
            Value::Object(o) => {
                if let Some(v) = o.get(attr_name) {
                    apply_path_to_value(path_expr, from + 1, v)
                } else {
                    Value::Missing
                }
            }
            _ => Value::Missing,
        },
        ast::PathSegment::ArrayIndex(attr_name, idx) => {
            let target = if attr_name.is_empty() {
                value
            } else {
                match value {
                    Value::Object(o) => match o.get(attr_name) {
                        Some(v) => v,
                        None => return Value::Missing,
                    },
                    _ => return Value::Missing,
                }
            };
            match target {
                Value::Array(a) => {
                    if *idx < a.len() {
                        apply_path_to_value(path_expr, from + 1, &a[*idx])
                    } else {
                        Value::Missing
                    }
                }
                _ => Value::Missing,
            }
        }
        ast::PathSegment::Wildcard => {
            // [*] — iterate all elements of an array
            match value {
                Value::Array(arr) => {
                    let results: Vec<Value> = arr
                        .iter()
                        .map(|elem| apply_path_to_value(path_expr, from + 1, elem))
                        .collect();
                    Value::Array(results)
                }
                _ => Value::Missing,
            }
        }
        ast::PathSegment::WildcardAttr => {
            // .* — iterate all values of a tuple/object
            match value {
                Value::Object(obj) => {
                    let results: Vec<Value> = obj
                        .values()
                        .map(|v| apply_path_to_value(path_expr, from + 1, v))
                        .collect();
                    Value::Array(results)
                }
                _ => Value::Missing,
            }
        }
        ast::PathSegment::Hidden(_) => Value::Missing,
    }
}

#[cfg(test)]
pub(crate) fn get_value_by_path_expr(path_expr: &ast::PathExpr, i: usize, variables: &Variables) -> Value {
    get_value_by_path_expr_scoped(path_expr, i, variables, None)
}

/// Like `get_value_by_path_expr`, but also checks a fallback scope for lookups.
/// This avoids the need to merge two variable maps into a single allocation.
pub(crate) fn get_value_by_path_expr_scoped(
    path_expr: &ast::PathExpr,
    i: usize,
    variables: &Variables,
    scope: Option<&Variables>,
) -> Value {
    get_value_by_path_expr_env(path_expr, i, variables, None, scope)
}

/// Resolve `path_expr` against row attributes (`variables`), table-alias scopes
/// (`record_scopes`, checked first for qualified `alias.col` paths and as fallback for
/// bare whole-alias references), and an optional outer scope (`outer_scope`).
pub(crate) fn get_value_by_path_expr_env(
    path_expr: &ast::PathExpr,
    i: usize,
    variables: &Variables,
    record_scopes: Option<&Variables>,
    outer_scope: Option<&Variables>,
) -> Value {
    get_value_by_path_expr_full(path_expr, i, variables, record_scopes, record_scopes, outer_scope, None)
}

/// Resolve `path_expr` against row attributes (`variables`), table-alias scopes (`record_scopes`,
/// checked first for qualified `alias.col` paths), bare-fallback alias scopes (`bare_scopes`,
/// `None` when `record_scopes` is qualifier-only), an optional outer scope (`outer_scope`), and
/// out-of-band hidden keys (`hidden`, queried strictly by [`ast::PathSegment::Hidden`] and never
/// mixed with user `variables`).
#[allow(clippy::too_many_arguments)]
pub(crate) fn get_value_by_path_expr_full(
    path_expr: &ast::PathExpr,
    i: usize,
    variables: &Variables,
    record_scopes: Option<&Variables>,
    bare_scopes: Option<&Variables>,
    outer_scope: Option<&Variables>,
    hidden: Option<&Variables>,
) -> Value {
    if i >= path_expr.path_segments.len() {
        return Value::Missing;
    }

    match &path_expr.path_segments[i] {
        ast::PathSegment::Hidden(name) => {
            if i != 0 {
                return Value::Missing;
            }
            match hidden.and_then(|h| h.get(name)) {
                Some(val) if i + 1 == path_expr.path_segments.len() => val.clone(),
                Some(val) => apply_path_to_value(path_expr, i + 1, val),
                None => Value::Missing,
            }
        }
        ast::PathSegment::AttrName(attr_name) => {
            if i == 0 && path_expr.path_segments.len() > 1 {
                if let Some(val) = record_scopes.and_then(|s| s.get(attr_name)) {
                    return apply_path_to_value(path_expr, 1, val);
                }
            }
            if let Some(val) = scoped_get_env(variables, bare_scopes, outer_scope, attr_name) {
                if i + 1 == path_expr.path_segments.len() {
                    val.clone()
                } else {
                    // Use apply_path_to_value for remaining segments (handles wildcards too)
                    apply_path_to_value(path_expr, i + 1, val)
                }
            } else {
                Value::Missing
            }
        }
        ast::PathSegment::ArrayIndex(attr_name, idx) => {
            if let Some(val) = scoped_get_env(variables, bare_scopes, outer_scope, attr_name) {
                match val {
                    Value::Array(a) => {
                        if *idx < a.len() {
                            if i + 1 == path_expr.path_segments.len() {
                                a[*idx].clone()
                            } else {
                                apply_path_to_value(path_expr, i + 1, &a[*idx])
                            }
                        } else {
                            Value::Missing
                        }
                    }
                    _ => Value::Missing,
                }
            } else {
                Value::Missing
            }
        }
        ast::PathSegment::Wildcard => {
            // [*] at the top level doesn't make sense without a preceding lookup,
            // but handle gracefully
            Value::Missing
        }
        ast::PathSegment::WildcardAttr => {
            // .* at the top level — iterate all values in variables (excluding table-alias wrappers)
            let results: Vec<Value> = variables
                .values()
                .chain(outer_scope.into_iter().flat_map(|s| s.values()))
                .map(|v| apply_path_to_value(path_expr, i + 1, v))
                .collect();
            Value::Array(results)
        }
    }
}

/// Look up a key in row variables, falling back to table-alias scopes, then outer scope.
#[inline(always)]
pub(crate) fn scoped_get_env<'a>(
    variables: &'a Variables,
    record_scopes: Option<&'a Variables>,
    outer_scope: Option<&'a Variables>,
    key: &str,
) -> Option<&'a Value> {
    variables
        .get(key)
        .or_else(|| record_scopes.and_then(|s| s.get(key)))
        .or_else(|| outer_scope.and_then(|s| s.get(key)))
}

pub(crate) fn empty_variables() -> Variables {
    Variables::default()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Binding {
    pub(crate) path_expr: ast::PathExpr,
    pub(crate) name: String,
    pub(crate) idx_name: Option<String>,
    pub(crate) preserve_source: bool,
    /// Whether a bare single-segment reference to `name` may fall back to the whole-row scope
    /// object when no row attribute named `name` exists. `false` for unaliased single-table
    /// references (`FROM it`) so `it` acts only as a qualifier (`it.col`, `it.*`).
    pub(crate) allow_bare_alias: bool,
}

#[derive(Clone)]
pub(crate) struct ParsingContext {
    pub(crate) data_sources: DataSourceRegistry,
    pub(crate) registry: Arc<FunctionRegistry>,
    pub(crate) query_aliases: HashSet<String>,
}

impl std::fmt::Debug for ParsingContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ParsingContext")
            .field("data_sources", &self.data_sources)
            .finish()
    }
}

/// Handle to an anonymous (unlinked on Unix, `FILE_FLAG_DELETE_ON_CLOSE` on Windows) temporary
/// file backing a spooled `stdin` input so multiple scans read independent cursors via positional
/// I/O without leaving files behind in `TMPDIR` on signal termination or crash.
#[doc(hidden)]
#[derive(Clone, Debug)]
pub struct StdinSpool {
    file: std::sync::Arc<std::fs::File>,
    len: u64,
    compressed: bool,
}

impl PartialEq for StdinSpool {
    fn eq(&self, other: &Self) -> bool {
        std::sync::Arc::ptr_eq(&self.file, &other.file)
    }
}

impl Eq for StdinSpool {}

impl StdinSpool {
    pub(crate) fn new(file: std::sync::Arc<std::fs::File>, len: u64, compressed: bool) -> Self {
        Self { file, len, compressed }
    }

    pub(crate) fn file(&self) -> &std::sync::Arc<std::fs::File> {
        &self.file
    }

    pub(crate) fn len(&self) -> u64 {
        self.len
    }

    pub(crate) fn is_compressed(&self) -> bool {
        self.compressed
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DataSource {
    File(PathBuf, String, String),
    Files(Vec<PathBuf>, String, String),
    Stdin(String, String),
    #[doc(hidden)]
    SpooledStdin(StdinSpool, String, String),
}

pub type DataSourceRegistry = HashMap<String, DataSource>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_time_interval() {
        let ans = parse_time_interval("1 minute").unwrap();
        let expected = TimeInterval {
            n: 1,
            unit: TimeIntervalUnit::Minute,
        };

        assert_eq!(expected, ans);

        let ans = parse_time_interval("3 minutes").unwrap();
        let expected = TimeInterval {
            n: 3,
            unit: TimeIntervalUnit::Minute,
        };

        assert_eq!(expected, ans);

        let ans = parse_time_interval("1 second").unwrap();
        let expected = TimeInterval {
            n: 1,
            unit: TimeIntervalUnit::Second,
        };

        assert_eq!(expected, ans);

        let ans = parse_time_interval("13 seconds").unwrap();
        let expected = TimeInterval {
            n: 13,
            unit: TimeIntervalUnit::Second,
        };

        assert_eq!(expected, ans);
    }

    #[test]
    fn test_parse_time_interval_shorthand() {
        for (input, n, unit) in [
            ("1s", 1, TimeIntervalUnit::Second),
            ("5m", 5, TimeIntervalUnit::Minute),
            ("2h", 2, TimeIntervalUnit::Hour),
            ("1d", 1, TimeIntervalUnit::Day),
        ] {
            assert_eq!(parse_time_interval(input).unwrap(), TimeInterval { n, unit });
        }
    }

    #[test]
    fn test_parse_time_interval_rejects_trailing_tokens_and_accepts_zero_plural() {
        assert!(parse_time_interval("1 hour 30 minutes").is_err());
        assert!(parse_time_interval("5 minutes garbage").is_err());
        assert_eq!(
            parse_time_interval("0 seconds").unwrap(),
            TimeInterval {
                n: 0,
                unit: TimeIntervalUnit::Second,
            }
        );
        assert_eq!(
            parse_time_interval("0 second").unwrap(),
            TimeInterval {
                n: 0,
                unit: TimeIntervalUnit::Second,
            }
        );
    }

    #[test]
    fn test_wildcard_array_path_expr() {
        // Given: variables = { "a": [1, 2, 3] }
        // Path: a[*]
        // Expected: Array([Int(1), Int(2), Int(3)])
        let mut variables = Variables::default();
        variables.insert(
            "a".to_string(),
            Value::Array(vec![Value::Int(1), Value::Int(2), Value::Int(3)]),
        );
        let path = ast::PathExpr::new(vec![
            ast::PathSegment::AttrName("a".to_string()),
            ast::PathSegment::Wildcard,
        ]);
        let result = get_value_by_path_expr(&path, 0, &variables);
        assert_eq!(result, Value::Array(vec![Value::Int(1), Value::Int(2), Value::Int(3)]));
    }

    #[test]
    fn test_wildcard_array_on_non_array() {
        // Given: variables = { "a": Int(42) }
        // Path: a[*]
        // Expected: Missing
        let mut variables = Variables::default();
        variables.insert("a".to_string(), Value::Int(42));
        let path = ast::PathExpr::new(vec![
            ast::PathSegment::AttrName("a".to_string()),
            ast::PathSegment::Wildcard,
        ]);
        let result = get_value_by_path_expr(&path, 0, &variables);
        assert_eq!(result, Value::Missing);
    }

    #[test]
    fn test_wildcard_attr_path_expr() {
        // Given: variables = { "a": { "x": 1, "y": 2 } }
        // Path: a.*
        // Expected: Array([Int(1), Int(2)])
        let mut variables = Variables::default();
        let mut obj = LinkedHashMap::default();
        obj.insert("x".to_string(), Value::Int(1));
        obj.insert("y".to_string(), Value::Int(2));
        variables.insert("a".to_string(), Value::Object(Box::new(obj)));
        let path = ast::PathExpr::new(vec![
            ast::PathSegment::AttrName("a".to_string()),
            ast::PathSegment::WildcardAttr,
        ]);
        let result = get_value_by_path_expr(&path, 0, &variables);
        assert_eq!(result, Value::Array(vec![Value::Int(1), Value::Int(2)]));
    }

    #[test]
    fn test_wildcard_attr_on_non_object() {
        // Given: variables = { "a": Int(42) }
        // Path: a.*
        // Expected: Missing
        let mut variables = Variables::default();
        variables.insert("a".to_string(), Value::Int(42));
        let path = ast::PathExpr::new(vec![
            ast::PathSegment::AttrName("a".to_string()),
            ast::PathSegment::WildcardAttr,
        ]);
        let result = get_value_by_path_expr(&path, 0, &variables);
        assert_eq!(result, Value::Missing);
    }

    #[test]
    fn test_wildcard_array_nested_path() {
        // Given: variables = { "a": [ { "b": 10 }, { "b": 20 } ] }
        // Path: a[*].b
        // Expected: Array([Int(10), Int(20)])
        let mut variables = Variables::default();
        let mut obj1 = LinkedHashMap::default();
        obj1.insert("b".to_string(), Value::Int(10));
        let mut obj2 = LinkedHashMap::default();
        obj2.insert("b".to_string(), Value::Int(20));
        variables.insert(
            "a".to_string(),
            Value::Array(vec![Value::Object(Box::new(obj1)), Value::Object(Box::new(obj2))]),
        );
        let path = ast::PathExpr::new(vec![
            ast::PathSegment::AttrName("a".to_string()),
            ast::PathSegment::Wildcard,
            ast::PathSegment::AttrName("b".to_string()),
        ]);
        let result = get_value_by_path_expr(&path, 0, &variables);
        assert_eq!(result, Value::Array(vec![Value::Int(10), Value::Int(20)]));
    }
}

#[cfg(kani)]
mod kani_proofs {
    use super::*;

    #[kani::proof]
    fn verify_f64_to_exact_i64_roundtrips_and_matches_cmp() {
        let bits: u64 = kani::any();
        let f = f64::from_bits(bits);
        if let Some(i) = f64_to_exact_i64(f) {
            assert!(f.is_finite());
            assert!(f.trunc() == f);
            assert!((i as f64) == f);
            assert_eq!(cmp_i64_f64(i, f), Ordering::Equal);
        }
    }

    #[kani::proof]
    fn verify_f64_trunc_to_checked_i64_in_range() {
        let bits: u64 = kani::any();
        let f = f64::from_bits(bits);
        match f64_trunc_to_checked_i64(f) {
            Some(i) => {
                assert!(f.is_finite());
                assert!(f >= MIN_I64_F64 && f < MAX_I64_EXCL_F64);
                assert!((i as f64) == f.trunc());
            }
            None => {
                assert!(!f.is_finite() || f < MIN_I64_F64 || f >= MAX_I64_EXCL_F64);
            }
        }
    }

    #[kani::proof]
    fn verify_cmp_i64_f64_properties() {
        let i: i64 = kani::any();
        let bits: u64 = kani::any();
        let f = f64::from_bits(bits);
        let ord = cmp_i64_f64(i, f);
        if f.is_nan() {
            assert_eq!(ord, Ordering::Less);
        } else if f < MIN_I64_F64 {
            assert_eq!(ord, Ordering::Greater);
        } else if f >= MAX_I64_EXCL_F64 {
            assert_eq!(ord, Ordering::Less);
        } else {
            assert_eq!(ord == Ordering::Equal, f64_to_exact_i64(f) == Some(i));
        }
    }

    #[kani::proof]
    fn verify_canonical_f64_bits_equivalence() {
        let a = f64::from_bits(kani::any());
        let b = f64::from_bits(kani::any());
        let ca = canonical_f64_bits(a);
        let cb = canonical_f64_bits(b);
        if a.is_nan() && b.is_nan() {
            assert_eq!(ca, cb);
        } else if a == 0.0 && b == 0.0 {
            assert_eq!(ca, cb);
        } else if !a.is_nan() && !b.is_nan() {
            assert_eq!(ca == cb, a == b);
        }
    }
}
