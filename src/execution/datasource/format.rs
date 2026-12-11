//! Format classification helpers, schema inspection, and the internal `LogFormat` enum.

use super::schema_fields::{
    AWS_ALB_DATATYPES, AWS_ELB_DATATYPES, AWS_S3_DATATYPES, ApplicationLoadBalancerLogField,
    ClassicLoadBalancerLogField, DataType, S3Field, SQUID_DATATYPES, SquidLogField,
};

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

/// Whether standard input of `format` is read in batches (and in parallel, by a stream
/// source). Every format shares one unified tokenizer and field semantics across row and
/// batch scans, so all formats read stdin in batches unless `LOGQ_STDIN_ROW_READER` is set
/// (which integration tests set in `.cargo/config.toml` to keep the stdin row pipeline as
/// a reference oracle).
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

/// The formats a [`RegexFormat`](crate::execution::regex_format::RegexFormat) defines:
/// the built-in `clf` and `combined`, and a `--format-file` definition (`regex:<path>`).
pub(crate) fn is_regex_format(format: &str) -> bool {
    matches!(format, "clf" | "combined") || format.starts_with("regex:")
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
