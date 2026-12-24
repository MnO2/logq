//! The fields of the built-in fixed log formats (`elb`, `alb`, `s3`, `squid`), in the order of a line.

use std::fmt;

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

/// One field of a fixed format. A format is the list of its fields, and nothing else is kept of it.
#[derive(Debug)]
pub(crate) struct Field {
    pub(crate) name: &'static str,
    pub(crate) datatype: DataType,
}

const fn field(name: &'static str, datatype: DataType) -> Field {
    Field { name, datatype }
}

/// <https://docs.aws.amazon.com/elasticloadbalancing/latest/classic/access-log-collection.html>
pub(super) static ELB: &[Field] = &[
    field("timestamp", DataType::DateTime),
    field("elbname", DataType::String),
    field("client_and_port", DataType::Host),
    field("backend_and_port", DataType::Host),
    field("request_processing_time", DataType::Float),
    field("backend_processing_time", DataType::Float),
    field("response_processing_time", DataType::Float),
    field("elb_status_code", DataType::String),
    field("backend_status_code", DataType::String),
    field("received_bytes", DataType::Integral),
    field("sent_bytes", DataType::Integral),
    field("request", DataType::HttpRequest),
    field("user_agent", DataType::String),
    field("ssl_cipher", DataType::String),
    field("ssl_protocol", DataType::String),
    field("target_group_arn", DataType::String),
    field("trace_id", DataType::String),
];

/// <https://docs.aws.amazon.com/elasticloadbalancing/latest/application/load-balancer-access-logs.html>
pub(super) static ALB: &[Field] = &[
    field("type", DataType::String),
    field("timestamp", DataType::DateTime),
    field("elb", DataType::String),
    field("client_and_port", DataType::Host),
    field("target_and_port", DataType::Host),
    field("request_processing_time", DataType::Float),
    field("target_processing_time", DataType::Float),
    field("response_processing_time", DataType::Float),
    field("elb_status_code", DataType::String),
    field("target_status_code", DataType::String),
    field("received_bytes", DataType::Integral),
    field("sent_bytes", DataType::Integral),
    field("request", DataType::HttpRequest),
    field("user_agent", DataType::String),
    field("ssl_cipher", DataType::String),
    field("ssl_protocol", DataType::String),
    field("target_group_arn", DataType::String),
    field("trace_id", DataType::String),
    field("domain_name", DataType::String),
    field("chosen_cert_arn", DataType::String),
    field("matched_rule_priority", DataType::String),
    field("request_creation_time", DataType::String),
    field("action_executed", DataType::String),
    field("redirect_url", DataType::String),
    field("error_reason", DataType::String),
];

/// <https://docs.aws.amazon.com/AmazonS3/latest/userguide/LogFormat.html>
pub(super) static S3: &[Field] = &[
    field("bucket_owner", DataType::String),
    field("bucket", DataType::String),
    field("time", DataType::AccessLogDateTime),
    field("remote_ip", DataType::String),
    field("requester", DataType::String),
    field("request_id", DataType::String),
    field("operation", DataType::String),
    field("key", DataType::String),
    field("request_uri", DataType::String),
    field("http_status", DataType::NullableIntegral),
    field("error_code", DataType::String),
    field("bytes_sent", DataType::NullableIntegral),
    field("object_size", DataType::NullableIntegral),
    field("total_time", DataType::NullableIntegral),
    field("turn_around_time", DataType::NullableIntegral),
    field("refererr", DataType::String),
    field("user_agent", DataType::String),
    field("version_id", DataType::String),
    field("host_id", DataType::String),
    field("signature_version", DataType::String),
    field("cipher_suite", DataType::String),
    field("authentication_type", DataType::String),
    field("host_header", DataType::String),
    field("tls_version", DataType::String),
];

/// <https://wiki.squid-cache.org/Features/LogFormat>
pub(super) static SQUID: &[Field] = &[
    field("timestamp", DataType::EpochDateTime),
    field("elapsed", DataType::NullableIntegral),
    field("remote_host", DataType::String),
    field("code_and_status", DataType::String),
    field("bytes", DataType::NullableIntegral),
    field("method", DataType::String),
    field("url", DataType::String),
    field("rfc931", DataType::String),
    field("peer_status_and_peer_host", DataType::String),
    field("type", DataType::String),
];
