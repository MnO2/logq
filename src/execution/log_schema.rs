//! Field names and types of the fixed log formats, and lookups by name or index.

use crate::execution::datasource::{DataType, LogFormat};

/// Schema information for a structured log format.
/// Provides field names, types, and lookup methods.
#[derive(Clone)]
pub(crate) struct LogSchema {
    field_names: &'static Vec<String>,
    datatypes: &'static Vec<DataType>,
    field_count: usize,
}

impl LogSchema {
    pub fn from_format(format_str: &str) -> Self {
        let format = LogFormat::from_str(format_str);
        let (field_names, datatypes, field_count) = format.field_info();
        Self {
            field_names,
            datatypes,
            field_count,
        }
    }

    pub fn field_count(&self) -> usize {
        self.field_count
    }

    pub fn field_name(&self, idx: usize) -> &str {
        &self.field_names[idx]
    }

    pub fn field_type(&self, idx: usize) -> DataType {
        self.datatypes[idx].clone()
    }

    pub fn field_index(&self, name: &str) -> Option<usize> {
        self.field_names.iter().position(|n| n == name)
    }

    pub fn field_names(&self) -> impl Iterator<Item = &str> {
        self.field_names.iter().map(String::as_str)
    }

    /// The fields that hold an HTTP status as text, because `-` stands where there was no response.
    pub fn status_codes(&self) -> impl Iterator<Item = &str> {
        let fields = self.field_names().zip(self.datatypes.iter());
        fields.filter_map(|(name, datatype)| {
            (matches!(datatype, DataType::String) && name.ends_with("_status_code")).then_some(name)
        })
    }

    /// Returns true if this field type requires scalar per-row parsing
    /// (Host, HttpRequest) and cannot be used in pushed-down predicates.
    #[cfg(test)]
    pub fn is_mixed_type(&self, idx: usize) -> bool {
        matches!(self.datatypes[idx], DataType::Host | DataType::HttpRequest)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_log_schema_elb() {
        let schema = LogSchema::from_format("elb");
        assert!(schema.field_count() > 0);
        assert_eq!(schema.field_name(0), "timestamp");
    }

    #[test]
    fn status_codes_that_are_text() {
        let of = |format| {
            LogSchema::from_format(format)
                .status_codes()
                .map(str::to_string)
                .collect::<Vec<_>>()
        };
        assert_eq!(of("elb"), ["elb_status_code", "backend_status_code"]);
        assert_eq!(of("alb"), ["elb_status_code", "target_status_code"]);
        // `http_status` is a number, and `code_and_status` is more than a status.
        assert!(of("s3").is_empty());
        assert!(of("squid").is_empty());
    }

    #[test]
    fn test_field_index_by_name() {
        let schema = LogSchema::from_format("elb");
        assert!(schema.field_index("timestamp").is_some());
        assert_eq!(schema.field_index("nonexistent"), None);
    }

    #[test]
    fn test_is_mixed_type() {
        let schema = LogSchema::from_format("elb");
        let ts_idx = schema.field_index("timestamp").unwrap();
        assert!(!schema.is_mixed_type(ts_idx)); // DateTime is not mixed

        // Find a Host field
        for i in 0..schema.field_count() {
            if matches!(schema.field_type(i), DataType::Host) {
                assert!(schema.is_mixed_type(i));
            }
        }
    }

    #[test]
    fn test_log_schema_alb() {
        let schema = LogSchema::from_format("alb");
        assert!(schema.field_count() > 0);
    }

    #[test]
    fn test_log_schema_s3() {
        let schema = LogSchema::from_format("s3");
        assert!(schema.field_count() > 0);
    }
}
