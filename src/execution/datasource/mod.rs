//! Readers for every input: built-in log formats, JSONL, regex formats, stdin, files,
//! globs and comma lists, with gzip/zstd detected by extension or magic bytes (all members of a
//! concatenated gzip are read). Also the field schemas and timestamp parsers of the fixed formats.

mod compression;
mod format;
mod reader;
mod schema_fields;
mod timestamp;

#[cfg(test)]
mod tests;

pub(crate) use compression::{is_compressed_magic, open_path, open_spooled_stdin, open_stdin, path_is_compressed};
pub use format::schema_fields_for_format;
pub(crate) use format::{
    LogFormat, delimited_separator, is_delimited_format, is_dynamic_format, is_regex_format, is_time_ordered,
    stdin_reads_in_batches,
};
pub(crate) use reader::InputOrigin;
#[cfg(test)]
pub(crate) use reader::json_to_data_model;
pub use reader::{ErrorTracker, OnError, Reader, ReaderBuilder, ReaderError, ReaderResult, RecordRead};
pub use schema_fields::{
    ApplicationLoadBalancerLogField, ClassicLoadBalancerLogField, DataType, S3Field, SquidLogField,
};
pub(crate) use timestamp::{parse_epoch_timestamp, parse_s3_timestamp, parse_utc_timestamp};
