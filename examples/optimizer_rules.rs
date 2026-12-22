//! `logq query` and `logq explain` with chosen pushdown rules, for `scripts/optimizer_error_fuzz.py`.
//!
//!   optimizer_rules --mask 000 --table a:jsonl=a.jsonl [--trace trace.json] [--explain] -- SQL
//!
//! Prints what `logq query --output ndjson` (or `logq explain`) prints, in the same bytes and with the
//! same exit code, if the mask is 111. The trace says what each rule did and holds the plan; it is
//! written before the query runs, so a query that hangs or crashes has one too.
use clap::Parser;
use logq::app::optimizer_probe::{Planned, Rule, RuleEvent, RuleMask};
use logq::app::{AppError, AppResult};
use logq::common::types::{DataSource, DataSourceRegistry};
use std::path::PathBuf;

#[derive(Parser)]
struct Args {
    /// Three digits, 1 for on: limit into UNION ALL, HAVING below GROUP BY, filters below joins.
    #[arg(long)]
    mask: RuleMask,
    /// NAME:jsonl=PATH, or NAME:jsonl=stdin. May be provided more than once.
    #[arg(long = "table", required = true, value_parser = parse_table)]
    tables: Vec<(String, DataSource)>,
    #[arg(long, default_value_t = 1)]
    threads: usize,
    /// Where to write what the rules did, as JSON.
    #[arg(long)]
    trace: Option<PathBuf>,
    /// Print the plan and do not run the query.
    #[arg(long)]
    explain: bool,
    query: String,
}

#[derive(serde::Serialize)]
struct Trace<'a> {
    mask: String,
    rules: [Rule; 3],
    events: &'a [RuleEvent],
    plan: Vec<String>,
}

fn parse_table(spec: &str) -> Result<(String, DataSource), String> {
    let (name, path) = spec.split_once(":jsonl=").ok_or("expected NAME:jsonl=PATH")?;
    let source = match path {
        "stdin" => DataSource::Stdin("jsonl".into(), name.into()),
        path => DataSource::File(path.into(), "jsonl".into(), name.into()),
    };
    Ok((name.into(), source))
}

fn run(args: Args) -> AppResult<()> {
    let sources: DataSourceRegistry = args.tables.into_iter().collect();
    let planned = Planned::new(&args.query, sources, args.mask)?;
    if let Some(path) = args.trace {
        let trace = Trace {
            mask: args.mask.to_string(),
            rules: [Rule::Limit, Rule::Having, Rule::Filters],
            events: &planned.events,
            plan: planned.plan(),
        };
        std::fs::write(path, serde_json::to_vec(&trace)?).map_err(AppError::WriteIo)?;
    }
    if args.explain {
        planned.explain(args.threads)
    } else {
        planned.run(args.threads)
    }
}

fn main() {
    if let Err(error) = run(Args::parse()) {
        eprintln!("{error}");
        std::process::exit(1);
    }
}
