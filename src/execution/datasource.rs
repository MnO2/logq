//! Readers for every input: built-in log formats, JSONL, regex formats, stdin, files,
//! globs and comma lists, with gzip detected by extension or magic bytes (all members of a
//! concatenated gzip are read). Also the field schemas of the fixed formats.

use super::regex_format::{RegexFormat, RegexFormatError};
use super::stream::Record;
use crate::common;
use crate::common::types::Value;
use ordered_float::OrderedFloat;
use url;

use crate::execution::field_analysis::JsonProjection;
use flate2::read::MultiGzDecoder;
#[cfg(test)]
use linked_hash_map::LinkedHashMap;
#[cfg(test)]
use serde_json::Value as JsonValue;
use std::collections::VecDeque;
use std::fmt;
use std::fs::File;
use std::io;
use std::io::BufRead;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::result;
use std::str::FromStr;
use std::sync::{Arc, LazyLock};

/// Returns the timestamp column name if this log format guarantees
/// chronological ordering within a single file.
/// Only ELB and ALB individual log files are guaranteed time-ordered by AWS.
pub(crate) fn is_time_ordered(format: &str) -> Option<&'static str> {
    match format {
        "elb" => Some("timestamp"),
        "alb" => Some("timestamp"),
        _ => None,
    }
}

/// Whether standard input of `format` is read in batches (and in parallel, by a stream
/// source). Every format shares one unified tokenizer and field semantics across row and
/// batch scans, so all formats read stdin in batches unless `LOGQ_STDIN_ROW_READER` is set
/// (which integration tests set in `.cargo/config.toml` to keep the stdin row pipeline as
/// a reference oracle).
pub fn schema_fields_for_format(
    format: &str,
    format_file: Option<&std::path::Path>,
) -> Result<Vec<(String, String)>, String> {
    match format {
        "elb" => Ok(ClassicLoadBalancerLogField::schema()
            .into_iter()
            .map(|(f, t)| (f.to_string(), t.to_string()))
            .collect()),
        "alb" => Ok(ApplicationLoadBalancerLogField::schema()
            .into_iter()
            .map(|(f, t)| (f.to_string(), t.to_string()))
            .collect()),
        "s3" => Ok(S3Field::schema()
            .into_iter()
            .map(|(f, t)| (f.to_string(), t.to_string()))
            .collect()),
        "squid" => Ok(SquidLogField::schema()
            .into_iter()
            .map(|(f, t)| (f.to_string(), t.to_string()))
            .collect()),
        "clf" | "combined" => crate::execution::regex_format::RegexFormat::shared(format)
            .map(|rf| rf.schema_fields())
            .map_err(|e| e.to_string()),
        "regex" => {
            let path = format_file.ok_or_else(|| "--format-file is required for `regex` schema".to_string())?;
            crate::execution::regex_format::RegexFormat::from_file(path)
                .map(|rf| rf.schema_fields())
                .map_err(|e| e.to_string())
        }
        _ => Err("Unknown log format".to_string()),
    }
}

pub(crate) fn stdin_reads_in_batches(_format: &str) -> bool {
    static ROW_READER: std::sync::LazyLock<bool> =
        std::sync::LazyLock::new(|| std::env::var_os("LOGQ_STDIN_ROW_READER").is_some());
    !*ROW_READER
}

pub(crate) fn is_delimited_format(format: &str) -> bool {
    matches!(format, "csv" | "tsv")
}

pub(crate) fn delimited_separator(format: &str) -> Option<u8> {
    match format {
        "csv" => Some(b','),
        "tsv" => Some(b'\t'),
        _ => None,
    }
}

pub(crate) fn is_dynamic_format(format: &str) -> bool {
    format == "jsonl" || is_delimited_format(format) || is_regex_format(format)
}

/// The formats a [`RegexFormat`] defines: the built-in `clf` and `combined`, and a
/// `--format-file` definition (`regex:<path>`).
pub(crate) fn is_regex_format(format: &str) -> bool {
    matches!(format, "clf" | "combined") || format.starts_with("regex:")
}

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
    if let Some(dt) = super::regex_format::parse_access_log_time(inner) {
        return Some(dt);
    }
    use chrono::Timelike;
    let s = std::str::from_utf8(inner).ok()?;
    let dt = chrono::DateTime::parse_from_str(s, super::regex_format::ACCESS_LOG_TIME_FORMAT).ok()?;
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

#[derive(PartialEq, Eq, Debug, Clone)]
pub enum DataType {
    DateTime,
    AccessLogDateTime,
    EpochDateTime,
    String,
    Integral,
    NullableIntegral,
    Float,
    Host,
    HttpRequest,
}

impl fmt::Display for DataType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match self {
            DataType::DateTime | DataType::AccessLogDateTime | DataType::EpochDateTime => "DateTime",
            DataType::String => "String",
            DataType::Integral | DataType::NullableIntegral => "Integral",
            DataType::Float => "Float",
            DataType::Host => "Host",
            DataType::HttpRequest => "HttpRequest",
        };

        write!(f, "{}", name)
    }
}

static AWS_ELB_DATATYPES: LazyLock<Vec<DataType>> = LazyLock::new(|| {
    vec![
        DataType::DateTime,
        DataType::String,
        DataType::Host,
        DataType::Host,
        DataType::Float,
        DataType::Float,
        DataType::Float,
        DataType::String,
        DataType::String,
        DataType::Integral,
        DataType::Integral,
        DataType::HttpRequest,
        DataType::String,
        DataType::String,
        DataType::String,
        DataType::String,
        DataType::String,
    ]
});

static AWS_ELB_FIELD_NAMES: LazyLock<Vec<String>> = LazyLock::new(|| {
    [
        "timestamp",
        "elbname",
        "client_and_port",
        "backend_and_port",
        "request_processing_time",
        "backend_processing_time",
        "response_processing_time",
        "elb_status_code",
        "backend_status_code",
        "received_bytes",
        "sent_bytes",
        "request",
        "user_agent",
        "ssl_cipher",
        "ssl_protocol",
        "target_group_arn",
        "trace_id",
    ]
    .into_iter()
    .map(str::to_string)
    .collect()
});

static AWS_ALB_DATATYPES: LazyLock<Vec<DataType>> = LazyLock::new(|| {
    vec![
        DataType::String,
        DataType::DateTime,
        DataType::String,
        DataType::Host,
        DataType::Host,
        DataType::Float,
        DataType::Float,
        DataType::Float,
        DataType::String,
        DataType::String,
        DataType::Integral,
        DataType::Integral,
        DataType::HttpRequest,
        DataType::String,
        DataType::String,
        DataType::String,
        DataType::String,
        DataType::String,
        DataType::String,
        DataType::String,
        DataType::String,
        DataType::String,
        DataType::String,
        DataType::String,
        DataType::String,
    ]
});

static AWS_ALB_FIELD_NAMES: LazyLock<Vec<String>> = LazyLock::new(|| {
    [
        "type",
        "timestamp",
        "elb",
        "client_and_port",
        "target_and_port",
        "request_processing_time",
        "target_processing_time",
        "response_processing_time",
        "elb_status_code",
        "target_status_code",
        "received_bytes",
        "sent_bytes",
        "request",
        "user_agent",
        "ssl_cipher",
        "ssl_protocol",
        "target_group_arn",
        "trace_id",
        "domain_name",
        "chosen_cert_arn",
        "matched_rule_priority",
        "request_creation_time",
        "action_executed",
        "redirect_url",
        "error_reason",
    ]
    .into_iter()
    .map(str::to_string)
    .collect()
});

static AWS_S3_FIELD_NAMES: LazyLock<Vec<String>> = LazyLock::new(|| {
    [
        "bucket_owner",
        "bucket",
        "time",
        "remote_ip",
        "requester",
        "request_id",
        "operation",
        "key",
        "request_uri",
        "http_status",
        "error_code",
        "bytes_sent",
        "object_size",
        "total_time",
        "turn_around_time",
        "refererr",
        "user_agent",
        "version_id",
        "host_id",
        "signature_version",
        "cipher_suite",
        "authentication_type",
        "host_header",
        "tls_version",
    ]
    .into_iter()
    .map(str::to_string)
    .collect()
});

static AWS_S3_DATATYPES: LazyLock<Vec<DataType>> = LazyLock::new(|| {
    vec![
        DataType::String,            // bucket_owner
        DataType::String,            // bucket
        DataType::AccessLogDateTime, // time
        DataType::String,            // remote_ip
        DataType::String,            // requester
        DataType::String,            // request_id
        DataType::String,            // operation
        DataType::String,            // key
        DataType::String,            // request_uri
        DataType::NullableIntegral,  // http_status
        DataType::String,            // error_code
        DataType::NullableIntegral,  // bytes_sent
        DataType::NullableIntegral,  // object_size
        DataType::NullableIntegral,  // total_time
        DataType::NullableIntegral,  // turn_around_time
        DataType::String,            // refererr
        DataType::String,            // user_agent
        DataType::String,            // version_id
        DataType::String,            // host_id
        DataType::String,            // signature_version
        DataType::String,            // cipher_suite
        DataType::String,            // authentication_type
        DataType::String,            // host_header
        DataType::String,            // tls_version
    ]
});

static SQUID_FIELD_NAMES: LazyLock<Vec<String>> = LazyLock::new(|| {
    [
        "timestamp",
        "elapsed",
        "remote_host",
        "code_and_status",
        "bytes",
        "method",
        "url",
        "rfc931",
        "peer_status_and_peer_host",
        "type",
    ]
    .into_iter()
    .map(str::to_string)
    .collect()
});

static SQUID_DATATYPES: LazyLock<Vec<DataType>> = LazyLock::new(|| {
    vec![
        DataType::EpochDateTime,    // timestamp
        DataType::NullableIntegral, // elapsed
        DataType::String,           // remote_host
        DataType::String,           // code_and_status
        DataType::NullableIntegral, // bytes
        DataType::String,           // method
        DataType::String,           // url
        DataType::String,           // rfc931
        DataType::String,           // peer_status_and_peer_host
        DataType::String,           // type
    ]
});

//Reference: https://docs.aws.amazon.com/elasticloadbalancing/latest/classic/access-log-collection.html
pub enum ClassicLoadBalancerLogField {
    Timestamp = 0,
    Elbname = 1,
    ClientAndPort = 2,
    BackendAndPort = 3,
    RequestProcessingTime = 4,
    BackendProcessingTime = 5,
    ResponseProcessingTime = 6,
    ELBStatusCode = 7,
    BackendStatusCode = 8,
    ReceivedBytes = 9,
    SentBytes = 10,
    Request = 11,
    UserAgent = 12,
    SSLCipher = 13,
    SSLProtocol = 14,
    TargetGroupArn = 15,
    TraceID = 16,
}

impl fmt::Display for ClassicLoadBalancerLogField {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match self {
            ClassicLoadBalancerLogField::Timestamp => "timestamp",
            ClassicLoadBalancerLogField::Elbname => "elbname",
            ClassicLoadBalancerLogField::ClientAndPort => "client_and_port",
            ClassicLoadBalancerLogField::BackendAndPort => "backend_and_port",
            ClassicLoadBalancerLogField::RequestProcessingTime => "request_processing_time",
            ClassicLoadBalancerLogField::BackendProcessingTime => "backend_processing_time",
            ClassicLoadBalancerLogField::ResponseProcessingTime => "response_processing_time",
            ClassicLoadBalancerLogField::ELBStatusCode => "elb_status_code",
            ClassicLoadBalancerLogField::BackendStatusCode => "backend_status_code",
            ClassicLoadBalancerLogField::ReceivedBytes => "received_bytes",
            ClassicLoadBalancerLogField::SentBytes => "sent_bytes",
            ClassicLoadBalancerLogField::Request => "request",
            ClassicLoadBalancerLogField::UserAgent => "user_agent",
            ClassicLoadBalancerLogField::SSLCipher => "ssl_cipher",
            ClassicLoadBalancerLogField::SSLProtocol => "ssl_protocol",
            ClassicLoadBalancerLogField::TargetGroupArn => "target_group_arn",
            ClassicLoadBalancerLogField::TraceID => "trace_id",
        };

        write!(f, "{}", name)
    }
}

impl FromStr for ClassicLoadBalancerLogField {
    type Err = String;

    fn from_str(s: &str) -> result::Result<Self, Self::Err> {
        match s {
            "timestamp" => Ok(ClassicLoadBalancerLogField::Timestamp),
            "elbname" => Ok(ClassicLoadBalancerLogField::Elbname),
            "client_and_port" => Ok(ClassicLoadBalancerLogField::ClientAndPort),
            "backend_and_port" => Ok(ClassicLoadBalancerLogField::BackendAndPort),
            "request_processing_time" => Ok(ClassicLoadBalancerLogField::RequestProcessingTime),
            "backend_processing_time" => Ok(ClassicLoadBalancerLogField::BackendProcessingTime),
            "response_processing_time" => Ok(ClassicLoadBalancerLogField::ResponseProcessingTime),
            "elb_status_code" => Ok(ClassicLoadBalancerLogField::ELBStatusCode),
            "backend_status_code" => Ok(ClassicLoadBalancerLogField::BackendStatusCode),
            "received_bytes" => Ok(ClassicLoadBalancerLogField::ReceivedBytes),
            "sent_bytes" => Ok(ClassicLoadBalancerLogField::SentBytes),
            "request" => Ok(ClassicLoadBalancerLogField::Request),
            "user_agent" => Ok(ClassicLoadBalancerLogField::UserAgent),
            "ssl_cipher" => Ok(ClassicLoadBalancerLogField::SSLCipher),
            "ssl_protocol" => Ok(ClassicLoadBalancerLogField::SSLProtocol),
            "target_group_arn" => Ok(ClassicLoadBalancerLogField::TargetGroupArn),
            "trace_id" => Ok(ClassicLoadBalancerLogField::TraceID),
            _ => Err("unknown column name".to_string()),
        }
    }
}

impl ClassicLoadBalancerLogField {
    pub(crate) fn len() -> usize {
        17
    }

    pub(crate) fn field_names<'a>() -> &'a Vec<String> {
        &AWS_ELB_FIELD_NAMES
    }

    pub(crate) fn datatypes() -> Vec<DataType> {
        AWS_ELB_DATATYPES.clone()
    }

    pub fn schema() -> Vec<(String, DataType)> {
        let fields = Self::field_names().clone();
        let datatypes = Self::datatypes();
        fields.into_iter().zip(datatypes).collect()
    }
}

//Reference: https://docs.aws.amazon.com/elasticloadbalancing/latest/application/load-balancer-access-logs.html
pub enum ApplicationLoadBalancerLogField {
    Type = 0,
    Timestamp = 1,
    Elbname = 2,
    ClientAndPort = 3,
    TargetAndPort = 4,
    RequestProcessingTime = 5,
    TargetProcessingTime = 6,
    ResponseProcessingTime = 7,
    ELBStatusCode = 8,
    TargetStatusCode = 9,
    ReceivedBytes = 10,
    SentBytes = 11,
    Request = 12,
    UserAgent = 13,
    SSLCipher = 14,
    SSLProtocol = 15,
    TargetGroupArn = 16,
    TraceID = 17,
    DomainName = 18,
    ChosenCertArn = 19,
    MatchedRulePriority = 20,
    RequestCreationTime = 21,
    ActionExecuted = 22,
    RedirectUrl = 23,
    ErrorReason = 24,
}

impl FromStr for ApplicationLoadBalancerLogField {
    type Err = String;

    fn from_str(s: &str) -> result::Result<Self, Self::Err> {
        match s {
            "type" => Ok(ApplicationLoadBalancerLogField::Type),
            "timestamp" => Ok(ApplicationLoadBalancerLogField::Timestamp),
            "elb" => Ok(ApplicationLoadBalancerLogField::Elbname),
            "client_and_port" => Ok(ApplicationLoadBalancerLogField::ClientAndPort),
            "target_and_port" => Ok(ApplicationLoadBalancerLogField::TargetAndPort),
            "request_processing_time" => Ok(ApplicationLoadBalancerLogField::RequestProcessingTime),
            "target_processing_time" => Ok(ApplicationLoadBalancerLogField::TargetProcessingTime),
            "response_processing_time" => Ok(ApplicationLoadBalancerLogField::ResponseProcessingTime),
            "elb_status_code" => Ok(ApplicationLoadBalancerLogField::ELBStatusCode),
            "target_status_code" => Ok(ApplicationLoadBalancerLogField::TargetStatusCode),
            "received_bytes" => Ok(ApplicationLoadBalancerLogField::ReceivedBytes),
            "sent_bytes" => Ok(ApplicationLoadBalancerLogField::SentBytes),
            "request" => Ok(ApplicationLoadBalancerLogField::Request),
            "user_agent" => Ok(ApplicationLoadBalancerLogField::UserAgent),
            "ssl_cipher" => Ok(ApplicationLoadBalancerLogField::SSLCipher),
            "ssl_protocol" => Ok(ApplicationLoadBalancerLogField::SSLProtocol),
            "target_group_arn" => Ok(ApplicationLoadBalancerLogField::TargetGroupArn),
            "trace_id" => Ok(ApplicationLoadBalancerLogField::TraceID),
            "domain_name" => Ok(ApplicationLoadBalancerLogField::DomainName),
            "chosen_cert_arn" => Ok(ApplicationLoadBalancerLogField::ChosenCertArn),
            "matched_rule_priority" => Ok(ApplicationLoadBalancerLogField::MatchedRulePriority),
            "request_creation_time" => Ok(ApplicationLoadBalancerLogField::RequestCreationTime),
            "action_executed" => Ok(ApplicationLoadBalancerLogField::ActionExecuted),
            "redirect_url" => Ok(ApplicationLoadBalancerLogField::RedirectUrl),
            "error_reason" => Ok(ApplicationLoadBalancerLogField::ErrorReason),
            _ => Err("unknown column name".to_string()),
        }
    }
}

impl ApplicationLoadBalancerLogField {
    pub(crate) fn len() -> usize {
        25
    }

    pub(crate) fn field_names<'a>() -> &'a Vec<String> {
        &AWS_ALB_FIELD_NAMES
    }

    pub(crate) fn datatypes() -> Vec<DataType> {
        AWS_ALB_DATATYPES.clone()
    }

    pub fn schema() -> Vec<(String, DataType)> {
        let fields = Self::field_names().clone();
        let datatypes = Self::datatypes();
        fields.into_iter().zip(datatypes).collect()
    }
}

// https://docs.aws.amazon.com/AmazonS3/latest/dev/LogFormat.html
pub enum S3Field {
    BucketOwner = 0,
    Bucket = 1,
    Time = 2,
    RemoteIp = 3,
    Requester = 4,
    RequestId = 5,
    Operation = 6,
    Key = 7,
    RequestUri = 8,
    HttpStatus = 9,
    ErrorCode = 10,
    BytesSent = 11,
    ObjectSize = 12,
    TotalTime = 13,
    TurnAroundTime = 14,
    Referrer = 15,
    UserAgent = 16,
    VersionId = 17,
    HostId = 18,
    SignatureVersion = 19,
    CipherSuite = 20,
    AuthenticationType = 21,
    HostHeader = 22,
    TlsVersion = 23,
}

impl FromStr for S3Field {
    type Err = String;

    fn from_str(s: &str) -> result::Result<Self, Self::Err> {
        match s {
            "bucket_owner" => Ok(S3Field::BucketOwner),
            "bucket" => Ok(S3Field::Bucket),
            "time" => Ok(S3Field::Time),
            "remote_ip" => Ok(S3Field::RemoteIp),
            "requester" => Ok(S3Field::Requester),
            "request_id" => Ok(S3Field::RequestId),
            "operation" => Ok(S3Field::Operation),
            "key" => Ok(S3Field::Key),
            "request_uri" => Ok(S3Field::RequestUri),
            "http_status" => Ok(S3Field::HttpStatus),
            "error_code" => Ok(S3Field::ErrorCode),
            "bytes_sent" => Ok(S3Field::BytesSent),
            "object_size" => Ok(S3Field::ObjectSize),
            "total_time" => Ok(S3Field::TotalTime),
            "turn_around_time" => Ok(S3Field::TurnAroundTime),
            "refererr" => Ok(S3Field::Referrer),
            "user_agent" => Ok(S3Field::UserAgent),
            "version_id" => Ok(S3Field::VersionId),
            "host_id" => Ok(S3Field::HostId),
            "signature_version" => Ok(S3Field::SignatureVersion),
            "cipher_suite" => Ok(S3Field::CipherSuite),
            "authentication_type" => Ok(S3Field::AuthenticationType),
            "host_header" => Ok(S3Field::HostHeader),
            "tls_version" => Ok(S3Field::TlsVersion),
            _ => Err("unknown column name".to_string()),
        }
    }
}

impl S3Field {
    pub(crate) fn len() -> usize {
        24
    }

    pub(crate) fn field_names<'a>() -> &'a Vec<String> {
        &AWS_S3_FIELD_NAMES
    }

    pub(crate) fn datatypes() -> Vec<DataType> {
        AWS_S3_DATATYPES.clone()
    }

    pub fn schema() -> Vec<(String, DataType)> {
        let fields = Self::field_names().clone();
        let datatypes = Self::datatypes();
        fields.into_iter().zip(datatypes).collect()
    }
}

//Reference: https://wiki.squid-cache.org/Features/LogFormat
pub enum SquidLogField {
    Timestamp = 0,
    Elapsed = 1,
    RemoteHost = 2,
    CodeAndStatus = 3,
    Bytes = 4,
    Method = 5,
    Url = 6,
    Rfc931 = 7,
    PeerstatusAndPeerhost = 8,
    Type = 9,
}

impl FromStr for SquidLogField {
    type Err = String;

    fn from_str(s: &str) -> result::Result<Self, Self::Err> {
        match s {
            "timestamp" => Ok(SquidLogField::Timestamp),
            "elapsed" => Ok(SquidLogField::Elapsed),
            "remote_host" => Ok(SquidLogField::RemoteHost),
            "code_and_status" => Ok(SquidLogField::CodeAndStatus),
            "bytes" => Ok(SquidLogField::Bytes),
            "method" => Ok(SquidLogField::Method),
            "url" => Ok(SquidLogField::Url),
            "rfc931" => Ok(SquidLogField::Rfc931),
            "peer_status_and_peer_host" => Ok(SquidLogField::PeerstatusAndPeerhost),
            "type" => Ok(SquidLogField::Type),
            _ => Err("unknown column name".to_string()),
        }
    }
}

impl SquidLogField {
    pub(crate) fn len() -> usize {
        10
    }

    pub(crate) fn field_names<'a>() -> &'a Vec<String> {
        &SQUID_FIELD_NAMES
    }

    pub(crate) fn datatypes() -> Vec<DataType> {
        SQUID_DATATYPES.clone()
    }

    pub fn schema() -> Vec<(String, DataType)> {
        let fields = Self::field_names().clone();
        let datatypes = Self::datatypes();
        fields.into_iter().zip(datatypes).collect()
    }
}

pub type ReaderResult<T> = result::Result<T, ReaderError>;

/// Source identity and starting-line origin for a scanner, consulted only when formatting an
/// input error so happy-path scanning pays zero extra overhead.
#[derive(Clone)]
pub(crate) enum InputOrigin {
    /// Single file, shard, stdin, or framed chunk with a known 1-based starting line.
    Known { source: String, start_line: usize },
    /// Byte range of a regular file whose 1-based starting line is computed lazily on error.
    FileRange {
        source: String,
        input: Arc<super::pipeline::source::FileInput>,
        start_byte: Arc<std::sync::atomic::AtomicU64>,
    },
}

impl InputOrigin {
    pub(crate) fn known(source: impl Into<String>, start_line: usize) -> Self {
        Self::Known {
            source: source.into(),
            start_line,
        }
    }

    pub(crate) fn source_name(&self) -> &str {
        match self {
            InputOrigin::Known { source, .. } | InputOrigin::FileRange { source, .. } => source,
        }
    }

    fn resolve_start_line(&self) -> usize {
        match self {
            InputOrigin::Known { start_line, .. } => *start_line,
            InputOrigin::FileRange { input, start_byte, .. } => {
                let offset = start_byte.load(std::sync::atomic::Ordering::Acquire);
                input.count_newlines_before(offset) + 1
            }
        }
    }

    /// Format a reader error with `<source>:<line>: <detail>` (for per-line parse/UTF-8 errors)
    /// or `<source>: <detail>` (for stream/decompression I/O errors), avoiding double-prefixing.
    pub(crate) fn format_error(&self, local_line_offset: Option<usize>, detail: &str) -> String {
        let source = self.source_name();
        if detail.starts_with(source) && detail[source.len()..].starts_with(':') {
            return detail.to_string();
        }
        match local_line_offset {
            Some(offset) => format!("{source}:{}: {detail}", self.resolve_start_line() + offset),
            None => format!("{source}: {detail}"),
        }
    }
}

#[derive(thiserror::Error, Debug)]
pub enum ReaderError {
    #[error("{0}")]
    Io(#[from] io::Error),
    #[error("{0}: {1}")]
    IoPath(PathBuf, io::Error),
    #[error("{}", Self::format_context(.origin, *.line, .detail))]
    WithContext {
        origin: String,
        line: Option<usize>,
        detail: String,
    },
    #[error("{0}")]
    ParseDateTime(#[from] chrono::format::ParseError),
    #[error("invalid timestamp field")]
    InvalidDateTime,
    #[error("{0}")]
    ParseIntegral(#[from] std::num::ParseIntError),
    #[error("{0}")]
    ParseFloat(#[from] std::num::ParseFloatError),
    #[error("numeric value out of range")]
    NumericOutOfRange,
    #[error("{0}")]
    ParseUrl(#[from] url::ParseError),
    #[error("{0}")]
    ParseHost(#[from] common::types::ParseHostError),
    #[error("{0}")]
    ParseHttpRequest(#[from] common::types::ParseHttpRequestError),
    #[error("{0}")]
    ParseJson(#[from] serde_json::Error),
    #[error("{0}")]
    CsvParse(String),
    #[error("{0}")]
    RegexFormat(#[from] RegexFormatError),
}

impl ReaderError {
    fn format_context(source: &str, line: Option<usize>, detail: &str) -> String {
        if detail.starts_with(source) && detail[source.len()..].starts_with(':') {
            return detail.to_string();
        }
        match line {
            Some(line) => format!("{source}:{line}: {detail}"),
            None => format!("{source}: {detail}"),
        }
    }

    pub(crate) fn with_context(self, source: Option<&str>, line: Option<usize>) -> Self {
        let Some(source) = source else {
            return self;
        };
        if matches!(self, ReaderError::WithContext { .. } | ReaderError::IoPath(..)) {
            return self;
        }
        let detail = self.detail();
        ReaderError::WithContext {
            origin: source.to_string(),
            line,
            detail,
        }
    }

    /// Canonical user-facing error detail shared across row, batch, and parallel scanners so
    /// every pipeline reports informative context while preserving exact cross-pipeline parity.
    pub(crate) fn detail(&self) -> String {
        match self {
            ReaderError::IoPath(path, err) => format!("{}: {err}", path.display()),
            ReaderError::WithContext { origin, line, detail } => Self::format_context(origin, *line, detail),
            ReaderError::Io(err) => err.to_string(),
            ReaderError::ParseDateTime(_) | ReaderError::InvalidDateTime => "invalid timestamp field".to_string(),
            ReaderError::ParseIntegral(_) => "invalid integer field".to_string(),
            ReaderError::ParseFloat(_) | ReaderError::NumericOutOfRange => "invalid float field".to_string(),
            ReaderError::ParseUrl(err) => err.to_string(),
            ReaderError::ParseHost(_) => "invalid host field".to_string(),
            ReaderError::ParseHttpRequest(_) => "invalid HTTP request field".to_string(),
            ReaderError::ParseJson(_) => "invalid JSON input".to_string(),
            ReaderError::CsvParse(_) => "invalid CSV/TSV input".to_string(),
            ReaderError::RegexFormat(err) => match err {
                RegexFormatError::LineMismatch
                | RegexFormatError::ParseInteger { .. }
                | RegexFormatError::ParseFloat { .. }
                | RegexFormatError::NonFiniteFloat { .. }
                | RegexFormatError::ParseDateTime { .. } => "input line failed regex format parsing".to_string(),
                other => other.to_string(),
            },
        }
    }
}

/// Policy for handling malformed input lines/records during scanning.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OnError {
    /// Abort the query immediately on the first malformed input line (default).
    #[default]
    Fail,
    /// Skip malformed input lines/records and report the skipped count on stderr.
    Skip,
}

impl FromStr for OnError {
    type Err = String;

    fn from_str(s: &str) -> result::Result<Self, Self::Err> {
        match s {
            "fail" => Ok(OnError::Fail),
            "skip" => Ok(OnError::Skip),
            _ => Err(format!("invalid --on-error value `{s}`: expected `fail` or `skip`")),
        }
    }
}

/// Shared, lock-free input error policy and skipped-line counter passed to every scanner in a query.
#[derive(Clone, Default, Debug)]
pub struct ErrorTracker {
    mode: OnError,
    skipped: Option<Arc<std::sync::atomic::AtomicU64>>,
}

impl ErrorTracker {
    pub fn new(mode: OnError) -> Self {
        let skipped = match mode {
            OnError::Fail => None,
            OnError::Skip => Some(Arc::new(std::sync::atomic::AtomicU64::new(0))),
        };
        Self { mode, skipped }
    }

    #[inline]
    pub fn mode(&self) -> OnError {
        self.mode
    }

    #[inline]
    pub fn is_skip(&self) -> bool {
        self.mode == OnError::Skip
    }

    #[inline]
    pub fn record_skipped(&self) {
        if let Some(counter) = &self.skipped {
            counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }

    #[inline]
    pub fn record_skipped_n(&self, n: u64) {
        if n > 0 {
            if let Some(counter) = &self.skipped {
                counter.fetch_add(n, std::sync::atomic::Ordering::Relaxed);
            }
        }
    }

    pub fn skipped_count(&self) -> u64 {
        self.skipped
            .as_ref()
            .map_or(0, |counter| counter.load(std::sync::atomic::Ordering::Relaxed))
    }
}

#[derive(Clone, Debug)]
pub struct ReaderBuilder {
    capacity: usize,
    file_format: String,
    required_fields: Option<Arc<JsonProjection>>,
    source_label: Option<String>,
    error_tracker: ErrorTracker,
}

pub trait RecordRead {
    fn read_record(&mut self) -> ReaderResult<Option<Record>>;
}

const GZIP_MAGIC: [u8; 2] = [0x1f, 0x8b];
const ZSTD_MAGIC: [u8; 4] = [0x28, 0xb5, 0x2f, 0xfd];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Compression {
    None,
    Gzip,
    Zstd,
}

fn extension_compression(path: &Path) -> Compression {
    match path.extension().and_then(|e| e.to_str()) {
        Some(ext) if ext.eq_ignore_ascii_case("gz") => Compression::Gzip,
        Some(ext) if ext.eq_ignore_ascii_case("zst") || ext.eq_ignore_ascii_case("zstd") => Compression::Zstd,
        _ => Compression::None,
    }
}

/// Returns true for both standard zstd data frames (`28 b5 2f fd`) and zstd skippable frames
/// (`50..=5f 2a 4d 18`, emitted at the start of `pzstd` multi-frame streams).
fn is_zstd_magic(magic: &[u8]) -> bool {
    magic.len() >= ZSTD_MAGIC.len()
        && (magic[..ZSTD_MAGIC.len()] == ZSTD_MAGIC
            || ((0x50..=0x5f).contains(&magic[0]) && magic[1] == 0x2a && magic[2] == 0x4d && magic[3] == 0x18))
}

fn detect_compression(path: &Path, magic: &[u8]) -> Compression {
    if is_zstd_magic(magic) {
        Compression::Zstd
    } else if magic.len() >= GZIP_MAGIC.len() && magic[..GZIP_MAGIC.len()] == GZIP_MAGIC {
        Compression::Gzip
    } else {
        extension_compression(path)
    }
}

fn read_magic_prefix(reader: &mut impl Read) -> io::Result<([u8; 4], usize)> {
    let mut magic = [0_u8; 4];
    let mut filled = 0;
    while filled < magic.len() {
        match reader.read(&mut magic[filled..]) {
            Ok(0) => break,
            Ok(n) => filled += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok((magic, filled))
}

pub(crate) fn path_compression(path: &Path) -> io::Result<Compression> {
    let mut file = File::open(path)?;
    // Non-regular files (FIFOs, named pipes, process substitutions) cannot be rewound and
    // peeking bytes here would consume data or block writers before `open_path` reads them.
    if !file.metadata()?.is_file() {
        return Ok(extension_compression(path));
    }
    let (magic, bytes_read) = read_magic_prefix(&mut file)?;
    Ok(detect_compression(path, &magic[..bytes_read]))
}

pub(crate) fn path_is_compressed(path: &Path) -> io::Result<bool> {
    Ok(path_compression(path)? != Compression::None)
}

pub(crate) fn open_path(path: &Path) -> ReaderResult<Box<dyn Read>> {
    let io_err = |err: io::Error| ReaderError::IoPath(path.to_path_buf(), err);
    let mut file = File::open(path).map_err(io_err)?;
    let is_regular = file.metadata().map_err(io_err)?.is_file();
    let (magic, bytes_read) = read_magic_prefix(&mut file).map_err(io_err)?;
    let compression = detect_compression(path, &magic[..bytes_read]);
    if is_regular {
        file.seek(SeekFrom::Start(0)).map_err(io_err)?;
        match compression {
            Compression::Gzip => Ok(Box::new(MultiGzDecoder::new(file))),
            Compression::Zstd => Ok(Box::new(zstd::stream::read::Decoder::new(file).map_err(io_err)?)),
            Compression::None => Ok(Box::new(file)),
        }
    } else {
        let chained = io::Cursor::new(magic[..bytes_read].to_vec()).chain(file);
        match compression {
            Compression::Gzip => Ok(Box::new(MultiGzDecoder::new(chained))),
            Compression::Zstd => Ok(Box::new(zstd::stream::read::Decoder::new(chained).map_err(io_err)?)),
            Compression::None => Ok(Box::new(chained)),
        }
    }
}

/// Open an arbitrary non-seekable reader and auto-detect gzip or zstd streams by magic bytes.
pub(crate) fn open_reader_auto_decompress<R: Read + 'static>(mut rdr: R) -> ReaderResult<Box<dyn Read>> {
    let (magic, filled) = read_magic_prefix(&mut rdr).map_err(ReaderError::Io)?;
    let prefix = &magic[..filled];
    let chained = io::Cursor::new(prefix.to_vec()).chain(rdr);
    if is_zstd_magic(prefix) {
        Ok(Box::new(zstd::stream::read::Decoder::new(chained)?))
    } else if prefix.len() >= GZIP_MAGIC.len() && prefix[..GZIP_MAGIC.len()] == GZIP_MAGIC {
        Ok(Box::new(MultiGzDecoder::new(chained)))
    } else {
        Ok(Box::new(chained))
    }
}

/// Open standard input with transparent gzip and zstd magic-byte auto-decompression.
pub(crate) fn open_stdin() -> ReaderResult<Box<dyn Read>> {
    open_reader_auto_decompress(io::stdin()).map_err(|err| err.with_context(Some("stdin"), None))
}

pub(crate) struct MultiFileReader {
    paths: VecDeque<PathBuf>,
    current: Option<Reader<Box<dyn Read>>>,
    builder: ReaderBuilder,
}

impl RecordRead for MultiFileReader {
    fn read_record(&mut self) -> ReaderResult<Option<Record>> {
        loop {
            if self.current.is_none() {
                let Some(path) = self.paths.pop_front() else {
                    return Ok(None);
                };
                self.current = Some(self.builder.with_path(path)?);
            }
            if let Some(record) = self.current.as_mut().unwrap().read_record()? {
                return Ok(Some(record));
            }
            self.current = None;
        }
    }
}

impl ReaderBuilder {
    pub fn new(file_format: String) -> Self {
        ReaderBuilder {
            capacity: 64 * (1 << 10),
            file_format,
            required_fields: None,
            source_label: None,
            error_tracker: ErrorTracker::default(),
        }
    }

    pub(crate) fn with_error_tracker(mut self, error_tracker: ErrorTracker) -> Self {
        self.error_tracker = error_tracker;
        self
    }

    pub(crate) fn with_source_label(mut self, label: impl Into<String>) -> Self {
        self.source_label = Some(label.into());
        self
    }

    /// Materialize only these root fields for JSONL, validating all input values.
    /// An empty list retains no fields; the default builder retains every field.
    /// Other log formats keep their existing fixed-schema decoding.
    pub fn with_required_fields(mut self, fields: Vec<String>) -> Self {
        self.required_fields = Some(Arc::new(JsonProjection::from_roots(fields)));
        self
    }

    pub(crate) fn with_json_projection(mut self, fields: JsonProjection) -> Self {
        self.required_fields = Some(Arc::new(fields));
        self
    }

    pub(crate) fn with_path<P: AsRef<Path>>(&self, path: P) -> ReaderResult<Reader<Box<dyn Read>>> {
        let path = path.as_ref();
        Reader::new_with_source(
            self,
            open_path(path)?,
            self.file_format.clone(),
            Some(path.display().to_string()),
        )
    }

    pub(crate) fn with_paths(&self, paths: &[PathBuf]) -> MultiFileReader {
        MultiFileReader {
            paths: paths.iter().cloned().collect(),
            current: None,
            builder: self.clone(),
        }
    }

    pub fn with_reader<R: io::Read>(&self, rdr: R) -> ReaderResult<Reader<R>> {
        Reader::new_with_source(self, rdr, self.file_format.clone(), self.source_label.clone())
    }
}

// Keep the old conversion as a test oracle for the direct JSON decoder.
#[cfg(test)]
pub(crate) fn json_to_data_model(parsed: &JsonValue) -> Value {
    match parsed {
        JsonValue::Object(o) => {
            let t: LinkedHashMap<String, Value> =
                o.iter().map(|(k, v)| (k.to_string(), json_to_data_model(v))).collect();
            Value::Object(Box::new(t))
        }
        JsonValue::Array(a) => {
            let a: Vec<Value> = a.iter().map(json_to_data_model).collect();
            Value::Array(a)
        }
        JsonValue::Null => Value::Null,
        JsonValue::String(s) => Value::String(s.clone().into()),
        JsonValue::Bool(b) => Value::Boolean(*b),
        JsonValue::Number(n) => {
            if let Some(i) = n.as_i64() {
                Value::Int(i)
            } else {
                Value::Float(OrderedFloat::from(n.as_f64().unwrap_or_default()))
            }
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum LogFormat {
    Elb,
    Alb,
    S3,
    Squid,
    Jsonl,
    Csv,
    Tsv,
    Regex,
}

impl LogFormat {
    pub(crate) fn from_str(s: &str) -> Self {
        match s {
            "elb" => LogFormat::Elb,
            "alb" => LogFormat::Alb,
            "s3" => LogFormat::S3,
            "squid" => LogFormat::Squid,
            "jsonl" => LogFormat::Jsonl,
            "csv" => LogFormat::Csv,
            "tsv" => LogFormat::Tsv,
            "clf" | "combined" => LogFormat::Regex,
            value if value.starts_with("regex:") => LogFormat::Regex,
            _ => LogFormat::Squid, // default fallback
        }
    }

    pub(crate) fn field_info(self) -> (&'static Vec<String>, &'static Vec<DataType>, usize) {
        match self {
            LogFormat::Elb => (
                ClassicLoadBalancerLogField::field_names(),
                &*AWS_ELB_DATATYPES,
                ClassicLoadBalancerLogField::len(),
            ),
            LogFormat::Alb => (
                ApplicationLoadBalancerLogField::field_names(),
                &*AWS_ALB_DATATYPES,
                ApplicationLoadBalancerLogField::len(),
            ),
            LogFormat::S3 => (S3Field::field_names(), &*AWS_S3_DATATYPES, S3Field::len()),
            LogFormat::Squid => (SquidLogField::field_names(), &*SQUID_DATATYPES, SquidLogField::len()),
            LogFormat::Jsonl | LogFormat::Csv | LogFormat::Tsv | LogFormat::Regex => unreachable!(),
        }
    }
}

#[derive(Debug)]
pub struct Reader<R> {
    rdr: io::BufReader<R>,
    format: LogFormat,
    buf: String,
    raw_buf: Vec<u8>,
    /// Cached field info to avoid per-record match dispatch
    field_names: Vec<String>,
    datatypes: Vec<DataType>,
    field_count: usize,
    /// When set for a fixed format, only fields with `mask[i] == true` are parsed and
    /// materialized, matching `BatchScanOperator`'s column pruning.
    required_field_mask: Option<Vec<bool>>,
    offsets_scratch: Vec<(usize, usize)>,
    regex_format: Option<RegexFormat>,
    json: super::json_reader::RecordDecoder,
    csv: Option<super::csv_batch_scan::CsvRowReader>,
    source_label: Option<String>,
    line_number: usize,
    bom_checked: bool,
    error_tracker: ErrorTracker,
}

impl<R: io::Read> Reader<R> {
    pub fn new(builder: &ReaderBuilder, rdr: R, file_format: String) -> ReaderResult<Reader<R>> {
        Self::new_with_source(builder, rdr, file_format, builder.source_label.clone())
    }

    fn new_with_source(
        builder: &ReaderBuilder,
        rdr: R,
        file_format: String,
        source_label: Option<String>,
    ) -> ReaderResult<Reader<R>> {
        let format = LogFormat::from_str(&file_format);
        let (field_names, datatypes, field_count, required_field_mask) = if !matches!(
            format,
            LogFormat::Jsonl | LogFormat::Csv | LogFormat::Tsv | LogFormat::Regex
        ) {
            let (field_names, datatypes, field_count) = format.field_info();
            let mask = builder.required_fields.as_ref().map(|proj| {
                field_names
                    .iter()
                    .map(|name| proj.fields().contains_key(name))
                    .collect::<Vec<bool>>()
            });
            (field_names.clone(), datatypes.clone(), field_count, mask)
        } else {
            (Vec::new(), Vec::new(), 0, None)
        };
        let regex_format = if let Some(path) = file_format.strip_prefix("regex:") {
            Some(RegexFormat::from_file(Path::new(path))?)
        } else if matches!(format, LogFormat::Regex) {
            Some(RegexFormat::builtin(&file_format)?)
        } else {
            None
        };
        let csv = delimited_separator(&file_format).map(|delim| {
            super::csv_batch_scan::CsvRowReader::new(delim, builder.required_fields.clone())
                .with_error_tracker(builder.error_tracker.clone())
        });
        Ok(Reader {
            rdr: io::BufReader::with_capacity(builder.capacity, rdr),
            format,
            buf: String::with_capacity(512),
            raw_buf: Vec::new(),
            field_names,
            datatypes,
            field_count,
            required_field_mask,
            offsets_scratch: Vec::with_capacity(field_count),
            regex_format,
            json: super::json_reader::RecordDecoder::new(builder.required_fields.as_deref()),
            csv,
            source_label,
            line_number: 0,
            bom_checked: false,
            error_tracker: builder.error_tracker.clone(),
        })
    }

    fn wrap_line_err(&self, err: ReaderError) -> ReaderError {
        err.with_context(self.source_label.as_deref(), Some(self.line_number))
    }

    fn wrap_read_err(&self, err: io::Error) -> ReaderError {
        let line = (err.kind() == io::ErrorKind::InvalidData).then_some(self.line_number + 1);
        ReaderError::Io(err).with_context(self.source_label.as_deref(), line)
    }

    /// Read the next UTF-8 line into `self.buf`. When `error_tracker.is_skip()` is active,
    /// invalid UTF-8 lines are skipped and counted while real I/O errors still propagate.
    fn next_utf8_line(&mut self) -> ReaderResult<bool> {
        if !self.error_tracker.is_skip() {
            self.buf.clear();
            let n = self.rdr.read_line(&mut self.buf).map_err(|e| self.wrap_read_err(e))?;
            if n == 0 {
                return Ok(false);
            }
            self.line_number += 1;
            return Ok(true);
        }
        loop {
            self.raw_buf.clear();
            let n = self
                .rdr
                .read_until(b'\n', &mut self.raw_buf)
                .map_err(|e| self.wrap_read_err(e))?;
            if n == 0 {
                return Ok(false);
            }
            self.line_number += 1;
            match std::str::from_utf8(&self.raw_buf) {
                Ok(s) => {
                    self.buf.clear();
                    self.buf.push_str(s);
                    return Ok(true);
                }
                Err(_) => {
                    self.error_tracker.record_skipped();
                }
            }
        }
    }
}

impl<R: io::Read> RecordRead for Reader<R> {
    fn read_record(&mut self) -> ReaderResult<Option<Record>> {
        if let Some(csv) = self.csv.as_mut() {
            return csv.read_record_with_source(&mut self.rdr, self.source_label.as_deref());
        }
        if matches!(self.format, LogFormat::Regex) {
            loop {
                if !self.next_utf8_line()? {
                    return Ok(None);
                }
                match self.regex_format.as_ref().unwrap().parse_line(&self.buf) {
                    Ok(variables) => return Ok(Some(Record::new_with_variables(variables))),
                    Err(_) if self.error_tracker.is_skip() => {
                        self.error_tracker.record_skipped();
                    }
                    Err(e) => return Err(self.wrap_line_err(e.into())),
                }
            }
        }
        if matches!(self.format, LogFormat::Jsonl) {
            loop {
                if !self.next_utf8_line()? {
                    return Ok(None);
                }
                if !self.bom_checked {
                    self.bom_checked = true;
                    if self.buf.starts_with('\u{FEFF}') {
                        self.buf.drain(..'\u{FEFF}'.len_utf8());
                    }
                }
                if self.buf.bytes().all(|b| matches!(b, b' ' | b'\t' | b'\r' | b'\n')) {
                    continue;
                }
                match self.json.decode(&self.buf) {
                    Ok(variables) => return Ok(Some(Record::new_with_variables(variables))),
                    Err(_) if self.error_tracker.is_skip() => {
                        self.error_tracker.record_skipped();
                    }
                    Err(e) => return Err(self.wrap_line_err(e.into())),
                }
            }
        }

        // Fixed formats (`elb`, `alb`, `s3`, `squid`): skip blank lines and share the exact
        // batch tokenizer and string quote-stripping rules.
        'next_fixed_line: loop {
            if !self.next_utf8_line()? {
                return Ok(None);
            }
            let trimmed = self.buf.trim_end();
            if trimmed.is_empty() {
                continue;
            }

            if self
                .required_field_mask
                .as_ref()
                .is_some_and(|mask| mask.iter().all(|&need| !need))
            {
                return Ok(Some(Record::new_with_variables(common::types::Variables::new())));
            }

            super::batch_tokenizer::tokenize_line_into(trimmed.as_bytes(), &mut self.offsets_scratch);
            let field_names = &self.field_names;
            let datatypes = &self.datatypes;
            let field_count = self.field_count;
            let skip = self.error_tracker.is_skip();
            let mut record_vars = common::types::Variables::with_capacity(field_count);

            for i in 0..field_count {
                if self.required_field_mask.as_ref().is_some_and(|mask| !mask[i]) {
                    continue;
                }
                let Some(&(start, end)) = self.offsets_scratch.get(i) else {
                    record_vars.insert(field_names[i].clone(), Value::Null);
                    continue;
                };
                let s = &trimmed[start..end];
                let parsed: Result<Value, ReaderError> = match &datatypes[i] {
                    DataType::DateTime => parse_utc_timestamp(s).map(Value::DateTime).map_err(Into::into),
                    DataType::AccessLogDateTime => {
                        if s == "-" {
                            Ok(Value::Null)
                        } else {
                            parse_s3_timestamp(s.as_bytes())
                                .map(Value::DateTime)
                                .ok_or(ReaderError::InvalidDateTime)
                        }
                    }
                    DataType::EpochDateTime => {
                        if s == "-" {
                            Ok(Value::Null)
                        } else {
                            parse_epoch_timestamp(s.as_bytes())
                                .map(Value::DateTime)
                                .ok_or(ReaderError::InvalidDateTime)
                        }
                    }
                    DataType::String => {
                        let stripped = super::field_parser::strip_quotes(s.as_bytes());
                        // `s` is valid UTF-8 and `strip_quotes` removes only 1-byte ASCII quotes/brackets.
                        let unquoted = std::str::from_utf8(stripped).expect("ASCII delimiter strip preserves UTF-8");
                        Ok(Value::String(unquoted.into()))
                    }
                    DataType::Integral => s.parse::<i64>().map(Value::Int).map_err(Into::into),
                    DataType::NullableIntegral => {
                        if s == "-" {
                            Ok(Value::Null)
                        } else {
                            s.parse::<i64>().map(Value::Int).map_err(Into::into)
                        }
                    }
                    DataType::Float => s.parse::<f64>().map_err(ReaderError::from).and_then(|f| {
                        if f.is_finite() {
                            Ok(Value::Float(OrderedFloat::from(f)))
                        } else {
                            Err(ReaderError::NumericOutOfRange)
                        }
                    }),
                    DataType::Host => {
                        if s == "-" {
                            Ok(Value::Null)
                        } else {
                            common::types::parse_host(s)
                                .map(|host| Value::Host(Box::new(host)))
                                .map_err(Into::into)
                        }
                    }
                    DataType::HttpRequest => {
                        let s = s.trim_matches('"');
                        common::types::parse_http_request(s)
                            .map(|request| Value::HttpRequest(Box::new(request)))
                            .map_err(Into::into)
                    }
                };
                match parsed {
                    Ok(v) => {
                        record_vars.insert(field_names[i].clone(), v);
                    }
                    Err(_) if skip => {
                        self.error_tracker.record_skipped();
                        continue 'next_fixed_line;
                    }
                    Err(e) => return Err(self.wrap_line_err(e)),
                }
            }

            return Ok(Some(Record::new_with_variables(record_vars)));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common;
    use chrono;
    use std::io::BufReader;
    use std::str::FromStr;

    #[test]
    fn test_jsonl_rejects_non_object_roots_without_panicking() {
        for input in ["[]", "null", "42", "true", r#""text""#] {
            let mut reader = ReaderBuilder::new("jsonl".to_string())
                .with_reader(input.as_bytes())
                .unwrap();
            assert!(reader.read_record().is_err(), "root: {input}");
        }
    }

    #[test]
    fn test_jsonl_matches_existing_value_conversion_and_order() {
        let inputs = [
            r#"{"a":1,"b":2,"a":3,"nested":{"x":1,"y":2,"x":4}}"#,
            r#"{"escaped\u005fkey":"\uD83D\uDE00\n\t\\\"","array":[null,true,false,{},[],[1,"x"]]}"#,
            r#"{"lo":-9223372036854775808,"hi":9223372036854775807,"i32_below":-2147483649,"i32_above":2147483648,"above_2p53":9007199254740993,"float":1.0,"negative_zero":-0.0,"big_float":1e100}"#,
        ];
        for input in inputs {
            let parsed: JsonValue = serde_json::from_str(input).unwrap();
            let expected = json_to_data_model(&parsed);
            let mut reader = ReaderBuilder::new("jsonl".to_string())
                .with_reader(input.as_bytes())
                .unwrap();
            let actual = reader.read_record().unwrap().unwrap().into_variables();
            assert_eq!(Value::Object(Box::new(actual.clone())), expected, "{input}");
            assert_eq!(
                actual.keys().map(String::as_str).collect::<Vec<_>>(),
                parsed
                    .as_object()
                    .unwrap()
                    .keys()
                    .map(String::as_str)
                    .collect::<Vec<_>>(),
                "root order: {input}"
            );
            if let Some(Value::Object(nested)) = actual.get("nested") {
                assert_eq!(nested.keys().map(String::as_str).collect::<Vec<_>>(), ["x", "y"]);
            }
        }
        for out_of_range in [
            r#"{"u64":9223372036854775808}"#,
            r#"{"below":-9223372036854775809}"#,
            r#"{"u64":18446744073709551615}"#,
            r#"{"huge":18446744073709551616}"#,
            r#"{"inf":1e309}"#,
        ] {
            let mut reader = ReaderBuilder::new("jsonl".to_string())
                .with_reader(out_of_range.as_bytes())
                .unwrap();
            assert!(reader.read_record().is_err(), "must reject {out_of_range}");
        }
    }

    #[test]
    fn test_jsonl_projection_keeps_whole_roots_and_original_field_order() {
        let input = r#"{"drop":0,"keep":{"child":[1,null,{"x":"value"}]},"second":2,"keep":{"child":[3,null]},"\u006eull":null}"#;
        let mut reader = ReaderBuilder::new("jsonl".to_string())
            .with_required_fields(vec!["second".into(), "keep".into(), "null".into(), "absent".into()])
            .with_reader(input.as_bytes())
            .unwrap();
        let actual = reader.read_record().unwrap().unwrap().into_variables();
        assert_eq!(
            actual.keys().map(String::as_str).collect::<Vec<_>>(),
            ["keep", "second", "null"]
        );
        let expected = json_to_data_model(
            &serde_json::from_str::<JsonValue>(r#"{"keep":{"child":[3,null]},"second":2,"null":null}"#).unwrap(),
        );
        assert_eq!(Value::Object(Box::new(actual)), expected);
    }

    #[test]
    fn test_jsonl_empty_projection_validates_and_counts_every_object() {
        let input = "{\"x\":1}\n{}\r\n{\"x\": [true, null, {\"nested\": \"value\"}]}";
        let mut reader = ReaderBuilder::new("jsonl".to_string())
            .with_required_fields(vec![])
            .with_reader(input.as_bytes())
            .unwrap();
        for _ in 0..3 {
            assert!(reader.read_record().unwrap().unwrap().to_variables().is_empty());
        }
        assert!(reader.read_record().unwrap().is_none());
    }

    #[test]
    fn test_jsonl_projection_preserves_validation_of_ignored_values() {
        let mut inputs: Vec<String> = [
            r#"{"keep":1,"omit":1e9999}"#,
            r#"{"keep":1,"omit":"\uD800"}"#,
            r#"{"keep":1,"omit":{"\uD800":0}}"#,
            r#"{"keep":1,"omit":[0,]}"#,
            r#"{"keep":1,"omit":01}"#,
            r#"{"keep":1,"omit":1e+}"#,
            r#"{"keep":1,"omit":{"x":true "y":false}}"#,
            r#"{"keep":1,"omit":0} garbage"#,
            r#"{"keep":1,"omit":0} {}"#,
            r#"{"keep":1,"omit":0,"omit":"\x"}"#,
            r#"{"keep":1,"omit": [false, 1e100, {"\u006eame":"\uD83D\uDE00"}]}"#,
        ]
        .into_iter()
        .map(str::to_string)
        .collect();
        for depth in [125, 126, 127, 128, 129, 160] {
            inputs.push(format!(
                "{{\"keep\":1,\"omit\":{}0{}}}",
                "[".repeat(depth),
                "]".repeat(depth)
            ));
        }
        for input in inputs {
            let expected = serde_json::from_str::<JsonValue>(&input);
            for fields in [vec![], vec!["keep".to_string()]] {
                let mut reader = ReaderBuilder::new("jsonl".to_string())
                    .with_required_fields(fields)
                    .with_reader(input.as_bytes())
                    .unwrap();
                match (expected.as_ref(), reader.read_record()) {
                    (Ok(_), Ok(Some(_))) => {}
                    (Err(expected), Err(ReaderError::ParseJson(actual))) => {
                        assert_eq!(actual.to_string(), expected.to_string(), "{input}");
                    }
                    (_, actual) => panic!("validation mismatch for {input}: {actual:?}"),
                }
            }
        }
    }

    #[test]
    fn test_jsonl_projection_is_preserved_across_multiple_files() {
        let dir = tempfile::tempdir().unwrap();
        let paths: Vec<_> = (0..2).map(|i| dir.path().join(format!("{i}.jsonl"))).collect();
        for (i, path) in paths.iter().enumerate() {
            std::fs::write(path, format!("{{\"keep\":{i},\"omit\":\"payload\"}}\n")).unwrap();
        }
        let mut reader = ReaderBuilder::new("jsonl".to_string())
            .with_required_fields(vec!["keep".into()])
            .with_paths(&paths);
        for i in 0..2 {
            let actual = reader.read_record().unwrap().unwrap().into_variables();
            assert_eq!(actual.len(), 1);
            assert_eq!(actual.get("keep"), Some(&Value::Int(i)));
        }
        assert!(reader.read_record().unwrap().is_none());
    }

    #[test]
    fn test_aws_elb_reader() {
        let content = r#"2015-11-07T18:45:33.559871Z elb1 78.168.134.92:4586 10.0.0.215:80 0.000036 0.001035 0.000025 200 200 0 42355 "GET https://example.com:443/ HTTP/1.1" "Mozilla/5.0 (Windows NT 5.1) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/46.0.2490.80 Safari/537.36" ECDHE-RSA-AES128-GCM-SHA256 TLSv1.2"#;
        let mut reader = ReaderBuilder::new("elb".to_string())
            .with_reader(BufReader::new(content.as_bytes()))
            .unwrap();
        let record = reader.read_record().unwrap();
        let fields = ClassicLoadBalancerLogField::field_names();
        let data = vec![
            Value::DateTime(chrono::DateTime::parse_from_rfc3339("2015-11-07T18:45:33.559871Z").unwrap()),
            Value::String("elb1".to_string().into()),
            Value::Host(Box::new(common::types::parse_host("78.168.134.92:4586").unwrap())),
            Value::Host(Box::new(common::types::parse_host("10.0.0.215:80").unwrap())),
            Value::Float(OrderedFloat::from(0.000_036)),
            Value::Float(OrderedFloat::from(0.001_035)),
            Value::Float(OrderedFloat::from(0.000_025)),
            Value::String("200".to_string().into()),
            Value::String("200".to_string().into()),
            Value::Int(0),
            Value::Int(42355),
            Value::HttpRequest(Box::new(
                common::types::parse_http_request("GET https://example.com:443/ HTTP/1.1").unwrap(),
            )),
            Value::String(
                "Mozilla/5.0 (Windows NT 5.1) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/46.0.2490.80 Safari/537.36"
                    .into(),
            ),
            Value::String("ECDHE-RSA-AES128-GCM-SHA256".to_string().into()),
            Value::String("TLSv1.2".to_string().into()),
            Value::Null,
            Value::Null,
        ];
        let expected: Option<Record> = Some(Record::new(fields, data));

        assert_eq!(expected, record);

        let content = r#"2015-11-07T18:45:37.691548Z elb1 176.219.166.226:48384 10.0.2.143:80 0.000023 0.000348 0.000025 200 200 0 41690 "GET http://example.com:80/?mode=json&after=&iteration=1 HTTP/1.1" "Mozilla/5.0 (Linux; Android 5.1.1; Nexus 5 Build/LMY48I; wv) AppleWebKit/537.36 (KHTML, like Gecko) Version/4.0 Chrome/46.0.2490.76 Mobile Safari/537.36 [FB_IAB/FB4A;FBAV/52.0.0.12.18;]" - - arn:aws:elasticloadbalancing:us-west-2:123456789012:targetgroup/my-targets/73e2d6bc24d8a067 "Root=1-58337262-36d228ad5d99923122bbe354""#;
        let mut reader = ReaderBuilder::new("elb".to_string())
            .with_reader(BufReader::new(content.as_bytes()))
            .unwrap();
        let record = reader.read_record().unwrap();
        let fields = ClassicLoadBalancerLogField::field_names();
        let data = vec![
            Value::DateTime(chrono::DateTime::parse_from_rfc3339("2015-11-07T18:45:37.691548Z").unwrap()),
            Value::String("elb1".to_string().into()),
            Value::Host(Box::new(common::types::parse_host("176.219.166.226:48384").unwrap())),
            Value::Host(Box::new(common::types::parse_host("10.0.2.143:80").unwrap())),
            Value::Float(OrderedFloat::from(0.000_023)),
            Value::Float(OrderedFloat::from(0.000_348)),
            Value::Float(OrderedFloat::from(0.000_025)),
            Value::String("200".to_string().into()),
            Value::String("200".to_string().into()),
            Value::Int(0),
            Value::Int(41690),
            Value::HttpRequest(Box::new(common::types::parse_http_request("GET http://example.com:80/?mode=json&after=&iteration=1 HTTP/1.1").unwrap())),
            Value::String("Mozilla/5.0 (Linux; Android 5.1.1; Nexus 5 Build/LMY48I; wv) AppleWebKit/537.36 (KHTML, like Gecko) Version/4.0 Chrome/46.0.2490.76 Mobile Safari/537.36 [FB_IAB/FB4A;FBAV/52.0.0.12.18;]".into()),
            Value::String("-".to_string().into()),
            Value::String("-".to_string().into()),
            Value::String("arn:aws:elasticloadbalancing:us-west-2:123456789012:targetgroup/my-targets/73e2d6bc24d8a067".to_string().into()),
            Value::String("Root=1-58337262-36d228ad5d99923122bbe354".to_string().into()),
        ];
        let expected: Option<Record> = Some(Record::new(fields, data));

        assert_eq!(expected, record)
    }

    #[test]
    fn test_aws_alb_reader() {
        let content = r#"http 2018-07-02T22:23:00.186641Z app/my-loadbalancer/50dc6c495c0c9188 192.168.131.39:2817 10.0.0.1:80 0.000 0.001 0.000 200 200 34 366 "GET http://www.example.com:80/ HTTP/1.1" "curl/7.46.0" - - arn:aws:elasticloadbalancing:us-east-2:123456789012:targetgroup/my-targets/73e2d6bc24d8a067 "Root=1-58337262-36d228ad5d99923122bbe354" "-" "-" 0 2018-07-02T22:22:48.364000Z "forward" "-" "-""#;
        let mut reader = ReaderBuilder::new("alb".to_string())
            .with_reader(BufReader::new(content.as_bytes()))
            .unwrap();
        let record = reader.read_record().unwrap();
        let fields = ApplicationLoadBalancerLogField::field_names();
        let data = vec![
            Value::String("http".to_string().into()),
            Value::DateTime(chrono::DateTime::parse_from_rfc3339("2018-07-02T22:23:00.186641Z").unwrap()),
            Value::String("app/my-loadbalancer/50dc6c495c0c9188".to_string().into()),
            Value::Host(Box::new(common::types::parse_host("192.168.131.39:2817").unwrap())),
            Value::Host(Box::new(common::types::parse_host("10.0.0.1:80").unwrap())),
            Value::Float(OrderedFloat::from(0.000)),
            Value::Float(OrderedFloat::from(0.001)),
            Value::Float(OrderedFloat::from(0.000)),
            Value::String("200".to_string().into()),
            Value::String("200".to_string().into()),
            Value::Int(34),
            Value::Int(366),
            Value::HttpRequest(Box::new(
                common::types::parse_http_request("GET http://www.example.com:80/ HTTP/1.1").unwrap(),
            )),
            Value::String("curl/7.46.0".to_string().into()),
            Value::String("-".to_string().into()),
            Value::String("-".to_string().into()),
            Value::String(
                "arn:aws:elasticloadbalancing:us-east-2:123456789012:targetgroup/my-targets/73e2d6bc24d8a067".into(),
            ),
            Value::String("Root=1-58337262-36d228ad5d99923122bbe354".to_string().into()),
            Value::String("-".to_string().into()),
            Value::String("-".to_string().into()),
            Value::String("0".to_string().into()),
            Value::String("2018-07-02T22:22:48.364000Z".to_string().into()),
            Value::String("forward".to_string().into()),
            Value::String("-".to_string().into()),
            Value::String("-".to_string().into()),
        ];
        let expected: Option<Record> = Some(Record::new(fields, data));

        assert_eq!(expected, record);
    }

    #[test]
    fn test_aws_s3_reader() {
        let content = r#"79a59df900b949e55d96a1e698fbacedfd6e09d98eacf8f8d5218e7cd47ef2be awsexamplebucket [06/Feb/2019:00:00:38 +0000] 192.0.2.3 79a59df900b949e55d96a1e698fbacedfd6e09d98eacf8f8d5218e7cd47ef2be 3E57427F3EXAMPLE REST.GET.VERSIONING - "GET /awsexamplebucket?versioning HTTP/1.1" 200 - 113 - 7 - "-" "S3Console/0.4" - s9lzHYrFp76ZVxRcpX9+5cjAnEH2ROuNkd2BHfIa6UkFVdtjf5mKR3/eTPFvsiP/XV/VLi31234= SigV2 ECDHE-RSA-AES128-GCM-SHA256 AuthHeader awsexamplebucket.s3.amazonaws.com TLSV1.1"#;
        let mut reader = ReaderBuilder::new("s3".to_string())
            .with_reader(BufReader::new(content.as_bytes()))
            .unwrap();
        let record = reader.read_record().unwrap();
        let fields = S3Field::field_names();
        let data = vec![
            Value::String(
                "79a59df900b949e55d96a1e698fbacedfd6e09d98eacf8f8d5218e7cd47ef2be"
                    .to_string()
                    .into(),
            ),
            Value::String("awsexamplebucket".to_string().into()),
            Value::DateTime(chrono::DateTime::parse_from_rfc3339("2019-02-06T00:00:38+00:00").unwrap()),
            Value::String("192.0.2.3".to_string().into()),
            Value::String(
                "79a59df900b949e55d96a1e698fbacedfd6e09d98eacf8f8d5218e7cd47ef2be"
                    .to_string()
                    .into(),
            ),
            Value::String("3E57427F3EXAMPLE".to_string().into()),
            Value::String("REST.GET.VERSIONING".to_string().into()),
            Value::String("-".to_string().into()),
            Value::String("GET /awsexamplebucket?versioning HTTP/1.1".to_string().into()),
            Value::Int(200),
            Value::String("-".to_string().into()),
            Value::Int(113),
            Value::Null,
            Value::Int(7),
            Value::Null,
            Value::String("-".to_string().into()),
            Value::String("S3Console/0.4".to_string().into()),
            Value::String("-".to_string().into()),
            Value::String(
                "s9lzHYrFp76ZVxRcpX9+5cjAnEH2ROuNkd2BHfIa6UkFVdtjf5mKR3/eTPFvsiP/XV/VLi31234="
                    .to_string()
                    .into(),
            ),
            Value::String("SigV2".to_string().into()),
            Value::String("ECDHE-RSA-AES128-GCM-SHA256".to_string().into()),
            Value::String("AuthHeader".to_string().into()),
            Value::String("awsexamplebucket.s3.amazonaws.com".to_string().into()),
            Value::String("TLSV1.1".to_string().into()),
        ];
        let expected: Option<Record> = Some(Record::new(fields, data));

        assert_eq!(expected, record);
    }

    #[test]
    fn test_squid_reader() {
        let content = r#"1515734740.494      1 [MASKEDIPADDRESS] TCP_DENIED/407 3922 CONNECT d.dropbox.com:443 - HIER_NONE/- text/html"#;
        let mut reader = ReaderBuilder::new("squid".to_string())
            .with_reader(BufReader::new(content.as_bytes()))
            .unwrap();
        let record = reader.read_record().unwrap();
        let fields = SquidLogField::field_names();
        let data = vec![
            Value::DateTime(chrono::DateTime::parse_from_rfc3339("2018-01-12T05:25:40.494+00:00").unwrap()),
            Value::Int(1),
            Value::String("MASKEDIPADDRESS".to_string().into()),
            Value::String("TCP_DENIED/407".to_string().into()),
            Value::Int(3922),
            Value::String("CONNECT".to_string().into()),
            Value::String("d.dropbox.com:443".to_string().into()),
            Value::String("-".to_string().into()),
            Value::String("HIER_NONE/-".to_string().into()),
            Value::String("text/html".to_string().into()),
        ];
        let expected: Option<Record> = Some(Record::new(fields, data));

        assert_eq!(expected, record);
    }

    #[test]
    fn test_reader_on_empty_input() {
        let content = r#"                   \n          "#;
        let mut reader = ReaderBuilder::new("elb".to_string())
            .with_reader(BufReader::new(content.as_bytes()))
            .unwrap();
        let record = reader.read_record();

        assert!(record.is_err())
    }

    #[test]
    fn test_reader_on_malformed_input() {
        let content = r#"2015-11-07T18:45:37.691548Z elb1 176.219.166.226:48384 10.0.2.143:80 0.000 on=1 HTTP/1.1" "Mozilla/5.0 (Linux; Android 5.137.36 (KHTML, like Gecko) Version/4.0 Chrome/46.0.2490.76 Mobile Safari/537.36 [FB_IAB/FB4A;FBAV/52.0.0.12.18;]" - - arn:aws:elasticloadbalancing:us-west-2:123456789012:targetgroup/my-targets/73e2d6bc24d8a067 "Root=1-58337262-36d228ad5d99923122bbe354""#;
        let mut reader = ReaderBuilder::new("elb".to_string())
            .with_reader(BufReader::new(content.as_bytes()))
            .unwrap();
        let record = reader.read_record();

        assert!(record.is_err())
    }

    #[test]
    fn test_idempotent_property() {
        for field_name in ClassicLoadBalancerLogField::field_names().iter() {
            let field_enum = ClassicLoadBalancerLogField::from_str(field_name).unwrap();
            let format_field_name = format!("{}", field_enum);
            assert_eq!(&format_field_name, field_name)
        }
    }

    #[test]
    fn test_alb_field_from_str_matches_schema_names() {
        for (idx, field_name) in ApplicationLoadBalancerLogField::field_names().iter().enumerate() {
            let parsed = ApplicationLoadBalancerLogField::from_str(field_name)
                .unwrap_or_else(|e| panic!("failed to parse ALB field `{field_name}`: {e}"));
            assert_eq!(parsed as usize, idx, "index mismatch for `{field_name}`");
        }
    }

    #[cfg(unix)]
    #[test]
    fn test_open_path_and_compression_on_fifo() {
        let dir = tempfile::tempdir().unwrap();
        let fifo_path = dir.path().join("pipe.jsonl");
        let status = std::process::Command::new("mkfifo")
            .arg(&fifo_path)
            .status()
            .expect("mkfifo should run on unix");
        assert!(status.success(), "mkfifo failed");

        let payload = "{\"a\":1}\n{\"a\":2}\n";
        let writer_path = fifo_path.clone();
        let writer = std::thread::spawn(move || {
            let mut f = File::create(&writer_path).unwrap();
            std::io::Write::write_all(&mut f, payload.as_bytes()).unwrap();
        });

        // `path_is_compressed` must not read bytes from the FIFO (or block waiting to rewind).
        // Open directly via `open_path` while the writer feeds the pipe.
        let mut rdr = open_path(&fifo_path).unwrap();
        let mut got = String::new();
        rdr.read_to_string(&mut got).unwrap();
        writer.join().unwrap();
        assert_eq!(got, payload);

        // Also test a gzip-compressed payload streamed over a FIFO with no `.gz` extension.
        let gz_fifo = dir.path().join("gz_pipe.jsonl");
        let status = std::process::Command::new("mkfifo").arg(&gz_fifo).status().unwrap();
        assert!(status.success());
        let gz_writer_path = gz_fifo.clone();
        let gz_writer = std::thread::spawn(move || {
            use flate2::Compression as FlateCompression;
            use flate2::write::GzEncoder;
            let f = File::create(&gz_writer_path).unwrap();
            let mut enc = GzEncoder::new(f, FlateCompression::fast());
            std::io::Write::write_all(&mut enc, payload.as_bytes()).unwrap();
            enc.finish().unwrap();
        });
        let mut gz_rdr = open_path(&gz_fifo).unwrap();
        let mut gz_got = String::new();
        gz_rdr.read_to_string(&mut gz_got).unwrap();
        gz_writer.join().unwrap();
        assert_eq!(gz_got, payload);
    }
}

#[cfg(test)]
mod format_tests {
    #[test]
    fn test_elb_is_time_ordered() {
        assert_eq!(super::is_time_ordered("elb"), Some("timestamp"));
    }

    #[test]
    fn test_alb_is_time_ordered() {
        assert_eq!(super::is_time_ordered("alb"), Some("timestamp"));
    }

    #[test]
    fn test_s3_is_not_time_ordered() {
        assert_eq!(super::is_time_ordered("s3"), None);
    }

    #[test]
    fn test_parse_utc_timestamp_rejects_trailing_and_non_digit_garbage() {
        assert!(super::parse_utc_timestamp("2019-06-07T18:45:33Z").is_ok());
        assert!(super::parse_utc_timestamp("2019-06-07T18:45:33.559871Z").is_ok());
        assert!(super::parse_utc_timestamp("2019-06-07T18:45:33.123456789012Z").is_ok());
        for bad in [
            "2019-06-07T18:45:33GARBAGEZ",
            "2019-06-07T18:45:33.123456789GARBAGEZ",
            "2019-06-07T18:45:33.Z",
            "2019-06-07T18X45Y33Z",
        ] {
            assert!(
                super::parse_utc_timestamp(bad).is_err(),
                "expected parse_utc_timestamp to reject `{bad}`"
            );
        }
    }

    #[test]
    fn test_parse_s3_and_epoch_timestamps() {
        assert_eq!(
            super::parse_s3_timestamp(b"[06/Feb/2019:00:00:38 +0000]"),
            Some(chrono::DateTime::parse_from_rfc3339("2019-02-06T00:00:38+00:00").unwrap())
        );
        assert_eq!(
            super::parse_s3_timestamp(b"[06/Feb/2019:13:55:36 -0700]"),
            Some(chrono::DateTime::parse_from_rfc3339("2019-02-06T13:55:36-07:00").unwrap())
        );
        for bad in [
            b"06/Feb/2019:00:00:38 +0000".as_slice(),
            b"[06/Feb/2019:23:59:60 +0000]",
            b"[32/Feb/2019:00:00:00 +0000]",
            b"[]",
            b"-",
        ] {
            assert!(super::parse_s3_timestamp(bad).is_none(), "should reject {bad:?}");
        }

        assert_eq!(
            super::parse_epoch_timestamp(b"1515734740.494"),
            Some(chrono::DateTime::parse_from_rfc3339("2018-01-12T05:25:40.494+00:00").unwrap())
        );
        assert_eq!(
            super::parse_epoch_timestamp(b"1515734740"),
            Some(chrono::DateTime::parse_from_rfc3339("2018-01-12T05:25:40+00:00").unwrap())
        );
        assert_eq!(
            super::parse_epoch_timestamp(b"0"),
            Some(chrono::DateTime::parse_from_rfc3339("1970-01-01T00:00:00+00:00").unwrap())
        );
        assert_eq!(
            super::parse_epoch_timestamp(b"-0.000"),
            Some(chrono::DateTime::parse_from_rfc3339("1970-01-01T00:00:00+00:00").unwrap())
        );
        assert_eq!(
            super::parse_epoch_timestamp(b"-1.25"),
            Some(chrono::DateTime::parse_from_rfc3339("1969-12-31T23:59:58.750+00:00").unwrap())
        );
        assert_eq!(
            super::parse_epoch_timestamp(b"1515734740.123456789999"),
            Some(chrono::DateTime::parse_from_rfc3339("2018-01-12T05:25:40.123456789+00:00").unwrap())
        );
        for bad in [
            b"".as_slice(),
            b"-",
            b"+",
            b".5",
            b"1515734740.",
            b"1.2.3",
            b"1515734740.49a",
            b"1e9",
            b"NaN",
            b"inf",
            b"99999999999999999999",
        ] {
            assert!(super::parse_epoch_timestamp(bad).is_none(), "should reject {bad:?}");
        }
    }

    #[test]
    fn test_squid_is_not_time_ordered() {
        assert_eq!(super::is_time_ordered("squid"), None);
    }

    #[test]
    fn test_jsonl_is_not_time_ordered() {
        assert_eq!(super::is_time_ordered("jsonl"), None);
    }
}
