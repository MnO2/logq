//! logq: a PartiQL query engine for server logs.
//!
//! The `logq` binary is the main interface (see the README); this library exposes the same
//! engine. [`app::run`] and [`app::run_with_memory_limit`] parse, plan and execute a query
//! against a [`common::types::DataSourceRegistry`] of named tables and write the result to
//! stdout; [`app::explain`] prints the plan.
//!
//! The pipeline is `syntax` (parser, desugaring) → `logical` (planning) → `execution` (row
//! and columnar batch operators, readers, parallel scans) with `functions` (the scalar
//! function registry) and `simd` (bitmaps and typed kernels). The core semantics are
//! modelled and proved in Lean 4 (`lean/` in the repository, see `docs/verification.md`).

pub mod app;
pub mod common;
mod diagnostic;
pub mod execution;
pub mod functions;
pub mod logical;
pub mod simd;
pub mod syntax;

#[cfg(feature = "bench-internals")]
pub mod bench_internals {
    // Parser – wrapped to avoid exposing private ast::Query type
    pub fn parse_query(input: &str) -> bool {
        let result = crate::syntax::parser::query(input);
        std::hint::black_box(&result);
        matches!(result, Ok((rest, _)) if rest.trim().is_empty())
    }

    // AST types
    pub use crate::syntax::ast::{PathExpr, PathSegment};

    // Stream types
    pub use crate::execution::stream::{
        FilterStream, GroupByStream, InMemoryStream, LimitStream, MapStream, Record, RecordStream,
    };

    // Execution plan types
    pub use crate::execution::types::{
        Aggregate, Expression, Formula, Named, NamedAggregate, Node, Ordering, Relation, StreamResult,
    };

    // Datasource
    pub use crate::execution::datasource::{Reader, ReaderBuilder, RecordRead};

    // Common types
    pub use crate::common::types::{DataSource, DataSourceRegistry, Value, VariableName, Variables};

    // PrefixSort
    pub use crate::execution::prefix_sort::PrefixSortEncoder;

    // SIMD foundation types
    pub use crate::simd::bitmap::Bitmap;
    pub use crate::simd::kernels::*;
    pub use crate::simd::padded_vec::{PaddedVec, PaddedVecBuilder};
    pub use crate::simd::selection::SelectionVector;

    // Batch execution types
    pub use crate::execution::batch::{BATCH_SIZE, BatchSchema, BatchStream, ColumnBatch, ColumnType, TypedColumn};
    pub use crate::execution::batch_groupby::probe::{GroupProbeConfig, GroupProbeReport, profile_group_phases};
    pub use crate::execution::expression_probe::{ExpressionProbeConfig, ExpressionProbeReport, profile_expressions};

    /// Differential check of the JSONL batch scan (its SIMD window fast path, the bail to the
    /// framed path and serde_json) against the row reader's full decode, for the cargo-fuzz
    /// target `json_scan`: the same rows with the same values (type and bits) for `fields`, and a
    /// failure exactly where the row reader fails. Returns a description of the first divergence.
    pub fn json_scan_differential(input: &[u8], fields: &[&str], dictionary: bool) -> Result<(), String> {
        use crate::execution::batch::BatchToRowAdapter;
        use crate::execution::datasource::RecordRead;

        let names: Vec<String> = fields.iter().map(|field| field.to_string()).collect();
        let mut expected: Vec<Vec<String>> = Vec::new();
        let mut row_reader = crate::execution::datasource::ReaderBuilder::new("jsonl".to_string())
            .with_reader(std::io::Cursor::new(input))
            .map_err(|error| format!("row reader: {error:?}"))?;
        let row_failed = loop {
            match row_reader.read_record() {
                Ok(Some(record)) => expected.push(
                    names
                        .iter()
                        .map(|name| {
                            let path =
                                crate::syntax::ast::PathExpr::new(vec![crate::syntax::ast::PathSegment::AttrName(
                                    name.clone(),
                                )]);
                            format!("{:?}", record.get(&path))
                        })
                        .collect(),
                ),
                Ok(None) => break false,
                Err(_) => break true,
            }
        };

        let mut scan = crate::execution::json_batch_scan::JsonBatchScanOperator::new(
            Box::new(std::io::BufReader::with_capacity(
                64,
                std::io::Cursor::new(input.to_vec()),
            )),
            names.clone(),
        )
        .with_dictionary_encoding(dictionary);
        let mut actual: Vec<Vec<String>> = Vec::new();
        let batch_failed = loop {
            match scan.next_batch() {
                Ok(Some(batch)) => {
                    for row in 0..batch.len {
                        if !batch.selection.is_active(row, batch.len) {
                            continue;
                        }
                        actual.push(
                            names
                                .iter()
                                .map(|name| {
                                    let index = batch.names.iter().rposition(|column| column == name);
                                    format!(
                                        "{:?}",
                                        index.map_or(Value::Missing, |index| {
                                            BatchToRowAdapter::extract_value(&batch.columns[index], row)
                                        })
                                    )
                                })
                                .collect(),
                        );
                    }
                }
                Ok(None) => break false,
                Err(_) => break true,
            }
        };
        if row_failed != batch_failed {
            return Err(format!(
                "row reader failed: {row_failed}, batch scan failed: {batch_failed} (after {} / {} rows)",
                expected.len(),
                actual.len()
            ));
        }
        // A failing batch may withhold the rows of its own batch before the bad line; it must
        // never invent rows, and every row it returns must be the row reader's.
        let comparable = if batch_failed {
            actual.len()
        } else {
            expected.len().max(actual.len())
        };
        if batch_failed && actual.len() > expected.len() {
            return Err(format!(
                "batch scan returned {} rows, row reader {} before failing",
                actual.len(),
                expected.len()
            ));
        }
        for row in 0..comparable {
            if expected.get(row) != actual.get(row) {
                return Err(format!(
                    "row {row}: row reader {:?}, batch scan {:?}",
                    expected.get(row),
                    actual.get(row)
                ));
            }
        }
        Ok(())
    }

    /// Differential check of [`crate::execution::star_scan::canonical_json_bytes`] against full
    /// `RecordDecoder` + `write_json_record` serialization, for the cargo-fuzz target
    /// `canonical_json`. Whenever `canonical_json_bytes` accepts a line, full decode must succeed
    /// and re-serialize to the exact same bytes. Also re-checks the serialized canonical form so
    /// non-canonical mutated inputs still exercise the acceptance path.
    pub fn canonical_json_differential(input: &[u8]) -> Result<(), String> {
        let Ok(line) = std::str::from_utf8(input) else {
            return Ok(());
        };
        let mut decoder = crate::execution::json_reader::RecordDecoder::new(None);
        if let Some(fast_bytes) = crate::execution::star_scan::canonical_json_bytes(line) {
            let vars = decoder
                .decode(line)
                .map_err(|err| format!("canonical_json_bytes accepted invalid JSON: {err:?}"))?;
            let record = crate::execution::stream::Record::new_with_variables(vars);
            let mut expected = Vec::new();
            crate::app::write_json_record(&mut expected, &record)
                .map_err(|err| format!("write_json_record failed: {err:?}"))?;
            if fast_bytes != expected.as_slice() {
                return Err(format!(
                    "canonical_json_bytes mismatch:\n  fast:     {:?}\n  expected: {:?}",
                    String::from_utf8_lossy(fast_bytes),
                    String::from_utf8_lossy(&expected),
                ));
            }
        } else if let Ok(vars) = decoder.decode(line) {
            let record = crate::execution::stream::Record::new_with_variables(vars);
            let mut expected = Vec::new();
            if crate::app::write_json_record(&mut expected, &record).is_ok() {
                if let Ok(expected_str) = std::str::from_utf8(&expected) {
                    if let Some(rechecked) = crate::execution::star_scan::canonical_json_bytes(expected_str) {
                        if rechecked != expected.as_slice() {
                            return Err(format!(
                                "canonical_json_bytes mismatch on re-serialized output:\n  fast:     {:?}\n  expected: {:?}",
                                String::from_utf8_lossy(rechecked),
                                expected_str,
                            ));
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Exercise the same JSON scanner with controlled reader and dictionary choices.
    /// This diagnostic surface is available only in benchmark builds.
    pub fn json_batch_scanner(
        reader: Box<dyn std::io::BufRead>,
        fields: Vec<String>,
        dictionary: bool,
    ) -> Box<dyn BatchStream> {
        Box::new(
            crate::execution::json_batch_scan::JsonBatchScanOperator::new(reader, fields)
                .with_dictionary_encoding(dictionary),
        )
    }

    /// The sequential batch DISTINCT operator over `child`, for allocation and throughput probes.
    pub fn batch_distinct(child: Box<dyn BatchStream>) -> Box<dyn BatchStream> {
        Box::new(crate::execution::batch_distinct::BatchDistinctOperator::new(child))
    }

    pub fn json_like_filter(scanner: Box<dyn BatchStream>, field: &str, pattern: &str) -> Box<dyn BatchStream> {
        Box::new(crate::execution::batch_filter::BatchFilterOperator::new(
            scanner,
            Formula::Like(
                Box::new(Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(
                    field.into(),
                )]))),
                Box::new(Expression::Constant(Value::String(pattern.into()))),
                Default::default(),
            ),
            Variables::new(),
            std::sync::Arc::new(crate::functions::FunctionRegistry::new()),
        ))
    }
}
