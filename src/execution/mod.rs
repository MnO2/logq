//! Physical execution: plan nodes, row and batch operators, readers, parallel scans, sorting and memory accounting.

pub mod batch;
pub(crate) mod batch_distinct;
pub(crate) mod batch_expression;
pub mod batch_filter;
pub mod batch_groupby;
pub(crate) mod batch_hash_join;
pub(crate) mod batch_kernels;
pub mod batch_limit;
pub(crate) mod batch_orderby;
pub mod batch_predicate;
pub mod batch_project;
pub mod batch_scan;
pub(crate) mod batch_setop;
pub(crate) mod batch_streaming_groupby;
pub mod batch_tokenizer;
pub(crate) mod columnar_sort;
pub mod datasource;
#[cfg(any(test, feature = "bench-internals"))]
pub(crate) mod expression_probe;
pub mod field_analysis;
pub mod field_parser;
pub(crate) mod json_batch_scan;
pub(crate) mod json_column_builder;
pub(crate) mod json_reader;
pub(crate) mod json_tokenizer;
pub mod log_schema;
pub(crate) mod memory;
pub(crate) mod ordered_parallel;
pub(crate) mod parallel;
pub(crate) mod pipeline;
pub mod prefix_sort;
pub(crate) mod regex_format;
pub(crate) mod sort_spill;
pub(crate) mod star_scan;
pub mod stream;
pub mod types;
