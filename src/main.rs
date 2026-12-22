//! The `logq` command-line interface: `query`, `explain` and `schema`, table mappings
//! (`--table name:format=path`, globs and comma lists), `--format-file` for regex formats,
//! `--threads`, `--max-memory` and the output format.

use logq::app::{self, AppError, OnError, OutputMode};
use logq::common;
use logq::execution;

use clap::{CommandFactory, Parser, Subcommand};
use std::collections::HashSet;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::str::FromStr;

#[derive(Parser)]
#[command(author, version, about = env!("CARGO_PKG_DESCRIPTION"))]
struct Cli {
    #[command(subcommand)]
    command: Option<Commands>,
}

#[derive(Subcommand)]
enum Commands {
    /// Select data using a query string.
    Query {
        /// Output format.
        #[arg(long)]
        output: Option<String>,
        /// Include a column header row when --output csv is selected.
        #[arg(long)]
        header: bool,
        /// Table-to-file mapping. May be provided more than once.
        #[arg(long = "table")]
        tables: Vec<String>,
        /// Number of threads for parallel scanning (0 = auto, 1 = sequential).
        #[arg(long)]
        threads: Option<usize>,
        /// Soft memory ceiling in bytes or with KiB/MiB/GiB suffixes.
        #[arg(long = "max-memory")]
        max_memory: Option<String>,
        /// TOML definition for tables using the regex format.
        #[arg(long = "format-file")]
        format_file: Option<PathBuf>,
        /// How to handle malformed input lines (fail or skip).
        #[arg(long = "on-error")]
        on_error: Option<String>,
        /// Query string.
        query: Option<String>,
    },
    /// Dump the query plan graph.
    Explain {
        /// Table-to-file mapping. May be provided more than once.
        #[arg(long = "table")]
        tables: Vec<String>,
        /// Number of threads for parallel scanning (0 = auto, 1 = sequential).
        #[arg(long)]
        threads: Option<usize>,
        /// Soft memory ceiling in bytes or with KiB/MiB/GiB suffixes.
        #[arg(long = "max-memory")]
        max_memory: Option<String>,
        /// TOML definition for tables using the regex format.
        #[arg(long = "format-file")]
        format_file: Option<PathBuf>,
        /// Run the query, discard its rows, and print the operators that ran (EXPLAIN ANALYZE).
        #[arg(long)]
        analyze: bool,
        /// Query string.
        query: Option<String>,
    },
    /// Show the schema for a log file format.
    Schema {
        /// Log format.
        r#type: Option<String>,
        /// TOML format definition file (required when format is `regex`).
        #[arg(long = "format-file")]
        format_file: Option<PathBuf>,
    },
}

fn print_help(command: Option<&str>) {
    let mut cli = Cli::command();
    let mut stdout = std::io::stdout().lock();
    let res = if let Some(command) = command {
        cli.find_subcommand_mut(command)
            .unwrap()
            .write_help(&mut stdout)
            .and_then(|_| writeln!(stdout))
            .and_then(|_| stdout.flush())
    } else {
        cli.write_help(&mut stdout)
            .and_then(|_| writeln!(stdout))
            .and_then(|_| stdout.flush())
    };
    if let Err(error) = res {
        if error.kind() == std::io::ErrorKind::BrokenPipe {
            std::process::exit(0);
        }
        eprintln!("{error}");
        std::process::exit(1);
    }
}

fn print_schema_table(rows: &[Vec<String>]) {
    let mut stdout = std::io::stdout().lock();
    if let Err(error) = app::write_ascii_table(&mut stdout, &["Field", "Type"], rows).and_then(|_| stdout.flush()) {
        if error.kind() == std::io::ErrorKind::BrokenPipe {
            std::process::exit(0);
        }
        eprintln!("{error}");
        std::process::exit(1);
    }
}

fn is_leading_sql_comment(arg: &std::ffi::OsStr) -> bool {
    let Some(s) = arg.to_str() else {
        return false;
    };
    let Some(rest) = s.strip_prefix("--") else {
        return false;
    };
    // Match SQL line comments (`-- ...`, `---...`, or multi-line `--comment\nSELECT ...`)
    // without matching normal CLI flags (`--output`, `--bogus`, `--help`) or bare `--`.
    rest.starts_with(|c: char| c.is_whitespace() || c == '-') || rest.contains('\n') || rest.contains('\r')
}

/// Allow SQL queries that begin with a `--` line comment to be passed positionally to `query` or
/// `explain` without requiring an explicit `--` separator, while leaving unknown CLI flags
/// (e.g. `--bogus`) to fail clap validation normally.
fn preprocess_sql_comment_args(args: Vec<std::ffi::OsString>) -> Vec<std::ffi::OsString> {
    let Some(subcmd) = args.get(1).and_then(|s| s.to_str()) else {
        return args;
    };
    let value_flags: &[&str] = match subcmd {
        "query" => &[
            "--output",
            "--table",
            "--threads",
            "--max-memory",
            "--format-file",
            "--on-error",
        ],
        "explain" => &["--table", "--threads", "--max-memory", "--format-file"],
        _ => return args,
    };

    let mut out = Vec::with_capacity(args.len() + 1);
    out.push(args[0].clone());
    out.push(args[1].clone());

    let mut comment_query: Option<std::ffi::OsString> = None;
    let mut i = 2usize;
    while i < args.len() {
        let arg = &args[i];
        if arg == "--" {
            return args;
        }
        if let Some(s) = arg.to_str() {
            if value_flags.contains(&s) {
                out.push(arg.clone());
                if i + 1 < args.len() {
                    out.push(args[i + 1].clone());
                    i += 2;
                    continue;
                }
                i += 1;
                continue;
            }
        }
        if comment_query.is_none() && is_leading_sql_comment(arg) {
            comment_query = Some(arg.clone());
        } else {
            out.push(arg.clone());
        }
        i += 1;
    }

    if let Some(query) = comment_query {
        out.push(std::ffi::OsString::from("--"));
        out.push(query);
    }
    out
}

fn parse_table_specs<'a, I>(
    values: I,
    format_file: Option<&Path>,
) -> Result<common::types::DataSourceRegistry, AppError>
where
    I: Iterator<Item = &'a str>,
{
    let mut data_sources = common::types::DataSourceRegistry::new();
    let mut seen_names = HashSet::new();

    for table_spec_string in values {
        let (table_and_format, path_spec) = table_spec_string
            .split_once('=')
            .ok_or_else(|| AppError::InvalidTableSpecString(table_spec_string.to_string()))?;
        let (table_name, file_format) = table_and_format
            .split_once(':')
            .ok_or_else(|| AppError::InvalidTableSpecString(table_spec_string.to_string()))?;
        let valid_table_name = !table_name.is_empty() && table_name.chars().all(|c| c.is_alphanumeric() || c == '_');
        if !valid_table_name {
            return Err(AppError::InvalidTableSpecString(table_spec_string.to_string()));
        }
        if ![
            "elb", "alb", "squid", "s3", "jsonl", "csv", "tsv", "regex", "clf", "combined",
        ]
        .contains(&file_format)
        {
            return Err(AppError::InvalidLogFileFormat(file_format.to_string()));
        }
        let file_format = if file_format == "regex" {
            let path = format_file.ok_or(AppError::RegexFormatFileRequired)?;
            format!("regex:{}", path.display())
        } else {
            file_format.to_string()
        };
        if !seen_names.insert(table_name.to_string()) {
            return Err(AppError::DuplicateTableName(table_name.to_string()));
        }

        let data_source = if path_spec == "stdin" {
            common::types::DataSource::Stdin(file_format.clone(), table_name.to_string())
        } else {
            let mut paths: Vec<PathBuf> = Vec::new();
            for item in path_spec.split(',') {
                if item.is_empty() || item == "stdin" {
                    return Err(AppError::InvalidTableSpecString(table_spec_string.to_string()));
                }
                if item.bytes().any(|b| matches!(b, b'*' | b'?' | b'[')) {
                    let entries = glob::glob(item).map_err(|_| AppError::InvalidGlobPattern(item.to_string()))?;
                    let mut matched = Vec::new();
                    for entry in entries {
                        matched.push(entry.map_err(|e| {
                            AppError::CreateStream(execution::types::CreateStreamError::Io(e.to_string()))
                        })?);
                    }
                    if matched.is_empty() {
                        return Err(AppError::NoFilesMatched(item.to_string()));
                    }
                    paths.extend(matched);
                } else {
                    paths.push(PathBuf::from(item));
                }
            }
            paths.sort();
            paths.dedup();
            if paths.len() == 1 {
                common::types::DataSource::File(paths.pop().unwrap(), file_format.clone(), table_name.to_string())
            } else {
                common::types::DataSource::Files(paths, file_format.clone(), table_name.to_string())
            }
        };

        data_sources.insert(table_name.to_string(), data_source);
    }

    Ok(data_sources)
}

/// Stack of the thread that plans and runs a query. The planner, the evaluation of expressions and
/// `Drop` go down a query by recursion, as far as the limits of the parser (`MAX_CHAIN_LENGTH`,
/// `MAX_PARSE_DEPTH`) let it be deep: 3 MiB in a release build and 23 MiB in a debug build. The
/// main thread has 1 MiB on Windows and 8 MiB elsewhere. The system reserves addresses for the
/// stack and gives it memory only where it is used.
const QUERY_STACK_BYTES: usize = 64 * 1024 * 1024;

fn main() {
    // It has the name of the thread that it stands in for, which a panic shows.
    let thread = std::thread::Builder::new()
        .name("main".into())
        .stack_size(QUERY_STACK_BYTES);
    match thread.spawn(run) {
        // The thread has reported its panic; 101 is how a program ends that panics.
        Ok(query) => {
            if query.join().is_err() {
                std::process::exit(101);
            }
        }
        // Without room for another thread, all but the deepest queries still run on this one.
        Err(_) => run(),
    }
}

fn run() {
    let cli = Cli::parse_from(preprocess_sql_comment_args(std::env::args_os().collect()));
    match cli.command {
        Some(Commands::Query {
            output,
            header,
            tables,
            threads,
            max_memory,
            format_file,
            on_error,
            query,
        }) => {
            if let Some(query_str) = query {
                let output_mode = if let Some(output_format) = output {
                    match OutputMode::from_str(&output_format) {
                        Ok(output_mode) => output_mode,
                        Err(e) => {
                            eprintln!("{}", e);
                            std::process::exit(1);
                        }
                    }
                } else {
                    OutputMode::Table
                };

                let on_error_mode = if let Some(raw) = on_error {
                    match OnError::from_str(&raw) {
                        Ok(mode) => mode,
                        Err(e) => {
                            eprintln!("{e}");
                            std::process::exit(1);
                        }
                    }
                } else {
                    OnError::Fail
                };

                let threads = threads.unwrap_or(0);
                let max_memory = match max_memory.as_deref().map(parse_memory_size).transpose() {
                    Ok(value) => value,
                    Err(error) => {
                        eprintln!("{error}");
                        std::process::exit(1);
                    }
                };

                let result = if tables.is_empty() {
                    Err(AppError::InvalidTableSpecString("missing --table argument".to_string()))
                } else {
                    match parse_table_specs(tables.iter().map(String::as_str), format_file.as_deref()) {
                        Ok(data_sources) => app::run_with_on_error(
                            &query_str,
                            data_sources,
                            output_mode,
                            threads,
                            max_memory,
                            header,
                            on_error_mode,
                        ),
                        Err(e) => Err(e),
                    }
                };

                match result {
                    Ok(skipped) => {
                        if skipped > 0 {
                            let unit = if skipped == 1 { "line" } else { "lines" };
                            eprintln!("warning: skipped {skipped} malformed {unit}");
                        }
                    }
                    Err(e) => {
                        if e.is_broken_pipe() {
                            std::process::exit(0);
                        }
                        eprintln!("{}", e);
                        std::process::exit(1);
                    }
                }
            } else {
                print_help(Some("query"));
            }
        }
        Some(Commands::Explain {
            tables,
            threads,
            max_memory,
            format_file,
            analyze,
            query,
        }) => {
            if let Some(query_str) = query {
                let max_memory = match max_memory.as_deref().map(parse_memory_size).transpose() {
                    Ok(value) => value,
                    Err(error) => {
                        eprintln!("{error}");
                        std::process::exit(1);
                    }
                };
                let data_sources = if tables.is_empty() {
                    let mut ds = common::types::DataSourceRegistry::new();
                    ds.insert(
                        "it".to_string(),
                        common::types::DataSource::Stdin("jsonl".to_string(), "it".to_string()),
                    );
                    ds
                } else {
                    match parse_table_specs(tables.iter().map(String::as_str), format_file.as_deref()) {
                        Ok(ds) => ds,
                        Err(e) => {
                            eprintln!("{}", e);
                            std::process::exit(1);
                        }
                    }
                };
                let result = if analyze {
                    app::explain_analyze(&query_str, data_sources, threads.unwrap_or(0), max_memory)
                } else {
                    app::explain_with_options(&query_str, data_sources, threads.unwrap_or(0), max_memory)
                };

                if let Err(e) = result {
                    if e.is_broken_pipe() {
                        std::process::exit(0);
                    }
                    eprintln!("{}", e);
                    std::process::exit(1);
                }
            } else {
                print_help(Some("explain"));
            }
        }
        Some(Commands::Schema { r#type, format_file }) => {
            if let Some(type_str) = r#type {
                match execution::datasource::schema_fields_for_format(&type_str, format_file.as_deref()) {
                    Ok(fields) => {
                        let rows: Vec<Vec<String>> = fields
                            .into_iter()
                            .map(|(field, datatype)| vec![field, datatype])
                            .collect();
                        print_schema_table(&rows);
                    }
                    Err(msg) => {
                        eprintln!("{msg}");
                        std::process::exit(1);
                    }
                }
            } else {
                let mut stdout = std::io::stdout().lock();
                if let Err(error) = writeln!(
                    stdout,
                    "The supported log formats:\n* elb\n* alb\n* squid\n* s3\n* clf\n* combined\n* regex (with --format-file)"
                )
                .and_then(|_| stdout.flush())
                {
                    if error.kind() == std::io::ErrorKind::BrokenPipe {
                        std::process::exit(0);
                    }
                    eprintln!("{error}");
                    std::process::exit(1);
                }
            }
        }
        None => print_help(None),
    }
}

fn parse_memory_size(input: &str) -> Result<usize, String> {
    let input = input.trim();
    let split = input
        .find(|character: char| !character.is_ascii_digit())
        .unwrap_or(input.len());
    if split == 0 {
        return Err(format!("invalid memory size `{input}`"));
    }
    let value = input[..split]
        .parse::<usize>()
        .map_err(|_| format!("invalid memory size `{input}`"))?;
    let multiplier = match input[split..].to_ascii_lowercase().as_str() {
        "" | "b" => 1,
        "kb" => 1_000,
        "mb" => 1_000_000,
        "gb" => 1_000_000_000,
        "kib" => 1024,
        "mib" => 1024 * 1024,
        "gib" => 1024 * 1024 * 1024,
        _ => return Err(format!("invalid memory size `{input}`")),
    };
    value
        .checked_mul(multiplier)
        .ok_or_else(|| format!("memory size `{input}` is too large"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn parses_human_readable_memory_sizes() {
        assert_eq!(parse_memory_size("512").unwrap(), 512);
        assert_eq!(parse_memory_size("1KiB").unwrap(), 1024);
        assert_eq!(parse_memory_size("2MiB").unwrap(), 2 * 1024 * 1024);
        assert_eq!(parse_memory_size("3GB").unwrap(), 3_000_000_000);
        assert!(parse_memory_size("lots").is_err());
    }

    #[test]
    fn parse_table_specs_expands_globs_in_sorted_order() {
        let dir = tempfile::tempdir().unwrap();
        let second = dir.path().join("b.log");
        let first = dir.path().join("a.log");
        fs::write(&second, "b").unwrap();
        fs::write(&first, "a").unwrap();
        let spec = format!("it:jsonl={}/*.log", dir.path().display());

        let sources = parse_table_specs(std::iter::once(spec.as_str()), None).unwrap();
        assert_eq!(
            sources["it"],
            common::types::DataSource::Files(vec![first, second], "jsonl".to_string(), "it".to_string())
        );
    }

    #[test]
    fn parse_table_specs_accepts_sorted_comma_lists() {
        let spec = "it:jsonl=z.log,a.log";
        let sources = parse_table_specs(std::iter::once(spec), None).unwrap();
        assert_eq!(
            sources["it"],
            common::types::DataSource::Files(
                vec!["a.log".into(), "z.log".into()],
                "jsonl".to_string(),
                "it".to_string(),
            )
        );
    }

    #[test]
    fn parse_table_specs_names_empty_glob() {
        let dir = tempfile::tempdir().unwrap();
        let pattern = format!("{}/*.missing", dir.path().display());
        let spec = format!("it:jsonl={pattern}");
        let error = parse_table_specs(std::iter::once(spec.as_str()), None).unwrap_err();
        assert_eq!(error, AppError::NoFilesMatched(pattern));
    }

    #[test]
    fn parse_table_specs_preserves_stdin() {
        let sources = parse_table_specs(std::iter::once("it:jsonl=stdin"), None).unwrap();
        assert_eq!(
            sources["it"],
            common::types::DataSource::Stdin("jsonl".to_string(), "it".to_string())
        );
    }

    #[test]
    fn regex_table_specs_require_and_encode_the_format_file() {
        assert_eq!(
            parse_table_specs(std::iter::once("it:regex=access.log"), None).unwrap_err(),
            AppError::RegexFormatFileRequired
        );

        let format_path = Path::new("formats/access.toml");
        let sources = parse_table_specs(std::iter::once("it:regex=access.log"), Some(format_path)).unwrap();
        assert_eq!(
            sources["it"],
            common::types::DataSource::File(
                PathBuf::from("access.log"),
                "regex:formats/access.toml".to_string(),
                "it".to_string(),
            )
        );
    }
}
