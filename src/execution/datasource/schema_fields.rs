//! Built-in fixed log format schemas and column enums (`elb`, `alb`, `s3`, `squid`).

use std::fmt;
use std::result;
use std::str::FromStr;
use std::sync::LazyLock;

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

pub(super) static AWS_ELB_DATATYPES: LazyLock<Vec<DataType>> = LazyLock::new(|| {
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

pub(super) static AWS_ALB_DATATYPES: LazyLock<Vec<DataType>> = LazyLock::new(|| {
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

pub(super) static AWS_S3_DATATYPES: LazyLock<Vec<DataType>> = LazyLock::new(|| {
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

pub(super) static SQUID_DATATYPES: LazyLock<Vec<DataType>> = LazyLock::new(|| {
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

// Reference: https://docs.aws.amazon.com/elasticloadbalancing/latest/classic/access-log-collection.html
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

// Reference: https://docs.aws.amazon.com/elasticloadbalancing/latest/application/load-balancer-access-logs.html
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

// Reference: https://wiki.squid-cache.org/Features/LogFormat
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
