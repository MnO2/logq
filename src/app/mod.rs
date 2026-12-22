//! Query orchestration: parse, desugar, plan and execute a query, then write the result as a
//! table, CSV, JSON or NDJSON. Errors become [`AppError`]s; diagnostics live in [`diagnostics`]
//! and result writers in [`output`] / [`batch_output`] / [`table_output`].

use std::result;
use std::sync::Arc;

use crate::common;
use crate::execution;
use crate::functions;
use crate::logical;
use crate::logical::pushdowns::Pushdowns;
use crate::syntax;

mod batch_output;
mod diagnostics;
#[cfg(any(test, feature = "bench-internals"))]
pub mod fault_probe;
#[cfg(any(test, feature = "bench-internals"))]
pub mod lifecycle_probe;
#[cfg(any(test, feature = "bench-internals"))]
pub mod optimizer_probe;
mod output;
mod row_buffer;
mod table_output;

pub use execution::datasource::OnError;
pub use output::OutputMode;
pub use table_output::write_ascii_table;

#[cfg(test)]
pub(crate) use output::value_to_json;
pub(crate) use output::{JsonValue, write_compact_float, write_json_record};

use diagnostics::{parse_query_input, render_planning_error, render_runtime_error};
use output::{JsonBatchRecord, json_output_columns, static_plan_columns, write_csv_stream, write_json_stream_threaded};
#[cfg(test)]
use output::{write_json_batch_record, write_json_stream};

pub type AppResult<T> = result::Result<T, AppError>;

#[derive(thiserror::Error, Debug)]
pub enum AppError {
    #[error("{0}")]
    Syntax(String),
    #[error("{0}")]
    InputNotAllConsumed(String),
    #[error("{0}")]
    Parse(#[from] logical::parser::ParseError),
    #[error("{0}")]
    Planning(String),
    #[error("{0}")]
    Runtime(String),
    #[error("{0}")]
    CreateStream(#[from] execution::types::CreateStreamError),
    #[error("{0}")]
    Stream(#[from] execution::types::StreamError),
    #[error(
        "Invalid Log File Format '{0}': supported formats are elb, alb, squid, s3, jsonl, csv, tsv, clf, combined, regex"
    )]
    InvalidLogFileFormat(String),
    #[error("--format-file is required for regex tables")]
    RegexFormatFileRequired,
    #[error("Invalid Table Spec String '{0}': expected NAME:FORMAT=PATH (e.g. it:jsonl=data.log)")]
    InvalidTableSpecString(String),
    #[error("No files matched pattern: {0}")]
    NoFilesMatched(String),
    #[error("Invalid glob pattern: {0}")]
    InvalidGlobPattern(String),
    #[error("Duplicate table name: {0}")]
    DuplicateTableName(String),
    #[error("{0}")]
    WriteCsv(#[from] csv::Error),
    #[error("{0}")]
    WriteJson(#[from] serde_json::Error),
    #[error("{0}")]
    WriteIo(#[from] std::io::Error),
    #[error("{0}")]
    Registry(#[from] functions::RegistryError),
}

impl AppError {
    /// Returns true when the error is a downstream pipe closing (`EPIPE` / `BrokenPipe`), which
    /// CLI binaries exit silently on instead of printing noise to stderr (e.g. `logq ... | head`).
    pub fn is_broken_pipe(&self) -> bool {
        match self {
            AppError::WriteIo(err) => err.kind() == std::io::ErrorKind::BrokenPipe,
            AppError::WriteCsv(err) => matches!(
                err.kind(),
                csv::ErrorKind::Io(io_err) if io_err.kind() == std::io::ErrorKind::BrokenPipe
            ),
            AppError::WriteJson(err) => err.io_error_kind() == Some(std::io::ErrorKind::BrokenPipe),
            _ => false,
        }
    }
}

impl PartialEq for AppError {
    fn eq(&self, other: &Self) -> bool {
        matches!(
            (self, other),
            (AppError::Syntax(_), AppError::Syntax(_))
                | (AppError::InputNotAllConsumed(_), AppError::InputNotAllConsumed(_))
                | (AppError::Parse(_), AppError::Parse(_))
                | (AppError::Planning(_), AppError::Planning(_))
                | (AppError::Runtime(_), AppError::Runtime(_))
                | (AppError::CreateStream(_), AppError::CreateStream(_))
                | (AppError::Stream(_), AppError::Stream(_))
                | (AppError::InvalidLogFileFormat(_), AppError::InvalidLogFileFormat(_))
                | (AppError::RegexFormatFileRequired, AppError::RegexFormatFileRequired)
                | (AppError::InvalidTableSpecString(_), AppError::InvalidTableSpecString(_))
                | (AppError::WriteCsv(_), AppError::WriteCsv(_))
                | (AppError::WriteJson(_), AppError::WriteJson(_))
                | (AppError::WriteIo(_), AppError::WriteIo(_))
                | (AppError::Registry(_), AppError::Registry(_))
        ) || matches!((self, other),
            (AppError::NoFilesMatched(a), AppError::NoFilesMatched(b)) if a == b
        ) || matches!((self, other),
            (AppError::InvalidGlobPattern(a), AppError::InvalidGlobPattern(b)) if a == b
        ) || matches!((self, other),
            (AppError::DuplicateTableName(a), AppError::DuplicateTableName(b)) if a == b
        )
    }
}

impl Eq for AppError {}

fn plan_query(
    query_str: &str,
    query: syntax::ast::Query,
    data_sources: common::types::DataSourceRegistry,
    registry: Arc<functions::FunctionRegistry>,
) -> AppResult<logical::types::Node> {
    plan_query_with(query_str, query, data_sources, registry, &Pushdowns::ALL_ON)
}

fn plan_query_with(
    query_str: &str,
    query: syntax::ast::Query,
    data_sources: common::types::DataSourceRegistry,
    registry: Arc<functions::FunctionRegistry>,
    pushdowns: &Pushdowns,
) -> AppResult<logical::types::Node> {
    let mut table_names: Vec<String> = data_sources.keys().cloned().collect();
    table_names.sort();
    logical::parser::parse_query_top(query, data_sources, registry.clone(), pushdowns).map_err(|error| {
        AppError::Planning(render_planning_error(
            query_str,
            &error,
            &table_names,
            registry.as_ref(),
        ))
    })
}

pub fn explain(query_str: &str, data_sources: common::types::DataSourceRegistry) -> AppResult<()> {
    explain_with_options(query_str, data_sources, 0, None)
}

pub fn explain_with_options(
    query_str: &str,
    data_sources: common::types::DataSourceRegistry,
    threads: usize,
    max_memory: Option<usize>,
) -> AppResult<()> {
    let q = parse_query_input(query_str)?;

    let registry = Arc::new(functions::register_all()?);
    let node = plan_query(query_str, q, data_sources, registry)?;
    print_plan(&node.physical(), threads, max_memory)
}

fn print_plan(physical_plan: &execution::types::Node, threads: usize, max_memory: Option<usize>) -> AppResult<()> {
    let variables = common::types::empty_variables();

    use std::io::Write;
    let mut stdout = std::io::stdout().lock();
    let pipeline = physical_plan.execution_pipeline_with_variables_and_memory(&variables, max_memory);
    let batch = matches!(pipeline, execution::types::ExecutionPipeline::Batch);
    match pipeline {
        execution::types::ExecutionPipeline::Batch => {
            writeln!(stdout, "Execution pipeline: batch").map_err(AppError::WriteIo)?;
        }
        execution::types::ExecutionPipeline::Row(fallback) => {
            writeln!(stdout, "Execution pipeline: row").map_err(AppError::WriteIo)?;
            writeln!(stdout, "Batch fallback: {} ({})", fallback.node, fallback.reason).map_err(AppError::WriteIo)?;
        }
    }
    for line in execution::join_build::explain_lines(physical_plan, batch) {
        writeln!(stdout, "{line}").map_err(AppError::WriteIo)?;
    }
    let stdin_reads = physical_plan.stdin_reads();
    if stdin_reads > 1 {
        writeln!(stdout, "Stdin spool: temporary file (read {stdin_reads} times)").map_err(AppError::WriteIo)?;
    }
    writeln!(stdout, "Requested threads: {threads} (0 = auto)").map_err(AppError::WriteIo)?;
    writeln!(
        stdout,
        "Resolved thread limit: {}",
        execution::types::resolve_threads(threads)
    )
    .map_err(AppError::WriteIo)?;
    if let Some(limit) = max_memory {
        writeln!(stdout, "Memory limit: {limit} bytes (retained execution state)").map_err(AppError::WriteIo)?;
    }
    writeln!(stdout, "Query Plan:").map_err(AppError::WriteIo)?;
    for line in execution::plan_trace::render_physical_plan(physical_plan, &variables) {
        writeln!(stdout, "{line}").map_err(AppError::WriteIo)?;
    }
    stdout.flush().map_err(AppError::WriteIo)?;
    Ok(())
}

/// `explain --analyze`: run the query, discard its rows, and print the tree of operators that
/// ran, read from the executed streams themselves (`execution::plan_trace`).
pub fn explain_analyze(
    query_str: &str,
    data_sources: common::types::DataSourceRegistry,
    threads: usize,
    max_memory: Option<usize>,
) -> AppResult<()> {
    use execution::plan_trace::{PlanChild, render};
    use execution::types::ExecutionStream;

    let q = parse_query_input(query_str)?;
    let registry = Arc::new(functions::register_all()?);
    let node = plan_query(query_str, q, data_sources, registry.clone())?;
    let physical_plan = node.physical();
    let variables = common::types::empty_variables();
    let creation_error = |error: execution::types::CreateStreamError| match error {
        execution::types::CreateStreamError::Stream(error) => render_runtime_error(query_str, *error),
        error => AppError::CreateStream(error),
    };
    let started = std::time::Instant::now();
    let stream = physical_plan
        .get_output_with_memory_limit(variables, registry, threads, max_memory)
        .map_err(creation_error)?;
    let runtime_error = |error| render_runtime_error(query_str, error);
    let (rows, lines) = match stream {
        ExecutionStream::Rows(mut records) => {
            let mut rows = 0usize;
            while records.next().map_err(runtime_error)?.is_some() {
                rows += 1;
            }
            (rows, render(PlanChild::Row(records.as_ref())))
        }
        ExecutionStream::Batches(mut batches) | ExecutionStream::StarLines(mut batches) => {
            let mut rows = 0usize;
            while let Some(batch) = batches.next_batch().map_err(runtime_error)? {
                rows += batch.selection.count_active(batch.len);
            }
            (rows, render(PlanChild::Batch(batches.as_ref())))
        }
    };
    let elapsed = started.elapsed();
    use std::io::Write;
    let mut stdout = std::io::stdout().lock();
    writeln!(stdout, "Operators (as run):").map_err(AppError::WriteIo)?;
    for line in lines {
        writeln!(stdout, "{line}").map_err(AppError::WriteIo)?;
    }
    writeln!(stdout, "Rows: {rows}").map_err(AppError::WriteIo)?;
    writeln!(stdout, "Elapsed: {:.1} ms", elapsed.as_secs_f64() * 1000.0).map_err(AppError::WriteIo)?;
    writeln!(stdout, "Requested threads: {threads} (0 = auto)").map_err(AppError::WriteIo)?;
    writeln!(
        stdout,
        "Resolved thread limit: {}",
        execution::types::resolve_threads(threads)
    )
    .map_err(AppError::WriteIo)?;
    if let Some(limit) = max_memory {
        writeln!(stdout, "Memory limit: {limit} bytes (retained execution state)").map_err(AppError::WriteIo)?;
    }
    stdout.flush().map_err(AppError::WriteIo)?;
    Ok(())
}

pub fn run(
    query_str: &str,
    data_sources: common::types::DataSourceRegistry,
    output_mode: OutputMode,
    threads: usize,
) -> AppResult<()> {
    run_with_memory_limit(query_str, data_sources, output_mode, threads, None)
}

pub fn run_with_memory_limit(
    query_str: &str,
    data_sources: common::types::DataSourceRegistry,
    output_mode: OutputMode,
    threads: usize,
    max_memory: Option<usize>,
) -> AppResult<()> {
    run_with_options(query_str, data_sources, output_mode, threads, max_memory, false)
}

pub fn run_with_options(
    query_str: &str,
    data_sources: common::types::DataSourceRegistry,
    output_mode: OutputMode,
    threads: usize,
    max_memory: Option<usize>,
    csv_header: bool,
) -> AppResult<()> {
    run_with_on_error(
        query_str,
        data_sources,
        output_mode,
        threads,
        max_memory,
        csv_header,
        OnError::Fail,
    )
    .map(|_| ())
}

pub fn run_with_on_error(
    query_str: &str,
    data_sources: common::types::DataSourceRegistry,
    output_mode: OutputMode,
    threads: usize,
    max_memory: Option<usize>,
    csv_header: bool,
    on_error: OnError,
) -> AppResult<u64> {
    let q = parse_query_input(query_str)?;

    let registry = Arc::new(functions::register_all()?);
    let node = plan_query(query_str, q, data_sources, registry.clone())?;
    let options = RunOptions {
        output_mode,
        threads,
        max_memory,
        csv_header,
        on_error,
    };
    write_result(query_str, &node.physical(), registry, options)
}

struct RunOptions {
    output_mode: OutputMode,
    threads: usize,
    max_memory: Option<usize>,
    csv_header: bool,
    on_error: OnError,
}

/// Execute a planned query and write its result to stdout. Returns the number of skipped lines.
fn write_result(
    query_str: &str,
    physical_plan: &execution::types::Node,
    registry: Arc<functions::FunctionRegistry>,
    options: RunOptions,
) -> AppResult<u64> {
    let RunOptions {
        output_mode,
        threads,
        max_memory,
        csv_header,
        on_error,
    } = options;
    let variables = common::types::empty_variables();
    let error_tracker = execution::datasource::ErrorTracker::new(on_error);

    // A blocking operator can fail while it consumes its input during construction; render
    // that row error exactly like one raised later by `next()`.
    let creation_error = |error: execution::types::CreateStreamError| match error {
        execution::types::CreateStreamError::Stream(error) => render_runtime_error(query_str, *error),
        error => AppError::CreateStream(error),
    };
    let write_res = match output_mode {
        OutputMode::Json | OutputMode::Ndjson => {
            let stream = physical_plan
                .get_output_with_options(variables, registry, threads, max_memory, error_tracker.clone())
                .map_err(creation_error)?;
            let stdout = std::io::stdout();
            let writer = std::io::BufWriter::new(stdout.lock());
            write_json_stream_threaded(
                writer,
                stream,
                matches!(output_mode, OutputMode::Json),
                query_str,
                execution::types::resolve_threads(threads),
            )
        }
        OutputMode::Csv => {
            // Without `--header` too: the writer keeps the rows of a result whose columns the plan
            // does not name until it has seen them all.
            let static_cols = static_plan_columns(physical_plan);
            let stream = physical_plan
                .get_output_with_options(variables, registry, threads, max_memory, error_tracker.clone())
                .map_err(creation_error)?;
            let stdout = std::io::stdout();
            write_csv_stream(
                stdout.lock(),
                stream,
                query_str,
                execution::types::resolve_threads(threads),
                csv_header,
                static_cols.as_deref(),
                max_memory,
            )
        }
        OutputMode::Table => {
            let static_cols = static_plan_columns(physical_plan);
            let stream = physical_plan
                .get_output_with_options(variables, registry, threads, max_memory, error_tracker.clone())
                .map_err(creation_error)?;
            let stdout = std::io::stdout();
            table_output::write_table_stream(stdout.lock(), stream, query_str, static_cols.as_deref(), max_memory)
        }
    };
    write_res?;
    Ok(error_tracker.skipped_count())
}

#[cfg(test)]
pub(crate) fn run_to_vec(
    query_str: &str,
    data_sources: common::types::DataSourceRegistry,
    threads: usize,
) -> AppResult<Vec<Vec<(String, common::types::Value)>>> {
    let q = parse_query_input(query_str)?;

    let registry = Arc::new(functions::register_all()?);
    let node = plan_query(query_str, q, data_sources, registry.clone())?;
    let physical_plan = node.physical();
    let variables = common::types::empty_variables();

    let mut stream = physical_plan.get(variables, registry, threads)?;
    let mut results = Vec::new();

    while let Some(record) = stream.next().map_err(|error| render_runtime_error(query_str, error))? {
        results.push(record.to_tuples());
    }

    Ok(results)
}

#[cfg(feature = "bench-internals")]
pub fn run_to_records_with_registry(
    query_str: &str,
    data_sources: common::types::DataSourceRegistry,
    registry: Arc<functions::FunctionRegistry>,
    threads: usize,
) -> AppResult<Vec<Vec<(String, common::types::Value)>>> {
    let q = parse_query_input(query_str)?;

    let node = plan_query(query_str, q, data_sources, registry.clone())?;
    let physical_plan = node.physical();

    let mut stream = physical_plan.get(common::types::empty_variables(), registry, threads)?;
    let mut results = Vec::new();

    while let Some(record) = stream.next().map_err(|error| render_runtime_error(query_str, error))? {
        results.push(record.into_tuples());
    }

    Ok(results)
}

#[cfg(test)]
mod reservation_tests;
#[cfg(test)]
mod tests;
