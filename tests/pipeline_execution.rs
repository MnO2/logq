//! End-to-end parity and invariant tests for the morsel-driven push pipeline engine
//! across streaming Filter/Map/Expression, Aggregate, Distinct, Top-N, error ordering,
//! and `--max-memory` bounds on >16 MiB inputs.

use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::Path;
use std::process::{Command, Output, Stdio};
use tempfile::tempdir;

fn run_cli(args: &[&str], stdin_bytes: Option<&[u8]>) -> Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
    cmd.args(args);
    if stdin_bytes.is_some() {
        cmd.stdin(Stdio::piped());
    }
    cmd.stdout(Stdio::piped()).stderr(Stdio::piped());
    let mut child = cmd.spawn().expect("spawn logq");
    if let Some(input) = stdin_bytes {
        child.stdin.take().unwrap().write_all(input).unwrap();
    }
    child.wait_with_output().expect("wait for logq")
}

fn generate_large_jsonl(path: &Path, rows: usize) {
    let file = File::create(path).unwrap();
    let mut w = BufWriter::with_capacity(256 * 1024, file);
    let regions = ["us-east", "us-west", "eu-west", "ap-south"];
    let services = ["auth", "billing", "gateway", "search"];
    for i in 0..rows {
        let status = match i % 10 {
            0 => 500,
            1 | 2 => 404,
            _ => 200,
        };
        let latency = ((i * 37) % 1000) as f32 + 0.25;
        let region = regions[i % regions.len()];
        let service = services[(i / 3) % services.len()];
        // Pad with an extra unprojected payload field so the file easily exceeds the 16 MiB parallel threshold.
        writeln!(
            w,
            "{{\"request_id\":\"req-{i:07}\",\"status\":{status},\"latency_ms\":{latency},\"region\":\"{region}\",\"service\":\"{service}\",\"pad\":\"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx\"}}"
        )
        .unwrap();
    }
    w.flush().unwrap();
}

fn run_file_query(path: &Path, sql: &str, threads: usize, format: &str) -> Output {
    let table = format!("it:jsonl={}", path.display());
    let t = threads.to_string();
    run_cli(
        &["query", "--output", format, "--threads", &t, "--table", &table, sql],
        None,
    )
}

#[test]
fn morsel_streaming_filter_and_project_match_single_thread_above_parallel_threshold() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("big.jsonl");
    // ~100,000 rows * ~180 bytes ≈ 18 MiB > 16 MiB PARALLEL_THRESHOLD.
    generate_large_jsonl(&path, 100_000);
    assert!(
        fs::metadata(&path).unwrap().len() >= 16 * 1024 * 1024,
        "fixture must cross the 16 MiB parallel threshold"
    );

    let queries = [
        // Selective multi-filter streaming query (x_multi_filter shape).
        "select request_id, latency_ms, service, region from it where status = 500 and latency_ms > 500 and region = 'us-east'",
        // Broad filter with repeated column projections (verifies typed cloning).
        "select region as r1, region as r2, status as s1, status as s2 from it where status >= 400",
        // Computed expressions pushed into parallel workers.
        "select request_id, upper(region) as reg, latency_ms + 1.5 as lat from it where status = 500 and latency_ms > 850",
        // Filter with zero matching rows across all morsels.
        "select request_id from it where status = 999",
        // Worker-local GROUP BY, DISTINCT, and Top-N over the same morsel pipeline.
        "select region, count(*) as n, avg(latency_ms) as avg_lat from it where status >= 400 group by region",
        "select distinct region, service from it where status = 500",
        "select request_id, latency_ms from it where status = 500 order by latency_ms desc limit 25",
    ];

    for sql in queries {
        let single = run_file_query(&path, sql, 1, "csv");
        assert!(
            single.status.success(),
            "single-thread query failed for `{sql}`: {}",
            String::from_utf8_lossy(&single.stderr)
        );
        for threads in [2, 4, 8] {
            let parallel = run_file_query(&path, sql, threads, "csv");
            assert!(
                parallel.status.success(),
                "parallel query failed for `{sql}` (threads={threads}): {}",
                String::from_utf8_lossy(&parallel.stderr)
            );
            assert_eq!(
                parallel.stdout, single.stdout,
                "output mismatch for `{sql}` at threads={threads}"
            );
        }
    }
}

#[test]
fn morsel_streaming_preserves_first_failing_row_and_prefix_rows() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("errors.jsonl");
    {
        let file = File::create(&path).unwrap();
        let mut w = BufWriter::with_capacity(256 * 1024, file);
        // Write ~18 MiB of rows, with an expression error at row 12_345 and a later
        // malformed JSON line at row 80_000. Parallel execution must emit the exact same
        // prefix rows before 12_345 and surface the CAST Type Mismatch (NOT the later JSON error).
        for i in 0..100_000 {
            if i == 12_345 {
                writeln!(
                    w,
                    "{{\"id\":{i},\"code\":\"not-an-int\",\"pad\":\"{}\"}}",
                    "p".repeat(150)
                )
                .unwrap();
            } else if i == 80_000 {
                writeln!(w, "{{malformed json").unwrap();
            } else {
                writeln!(w, "{{\"id\":{i},\"code\":\"{i}\",\"pad\":\"{}\"}}", "p".repeat(150)).unwrap();
            }
        }
        w.flush().unwrap();
    }
    assert!(fs::metadata(&path).unwrap().len() >= 16 * 1024 * 1024);

    let sql = "select id, cast(code as int) as n from it where id >= 12340";
    let single = run_file_query(&path, sql, 1, "csv");
    assert!(!single.status.success(), "expected error on single thread");
    let single_err = String::from_utf8_lossy(&single.stderr);
    assert!(
        single_err.contains("Type Mismatch"),
        "expected Type Mismatch from earlier row, got: {single_err}"
    );

    for threads in [2, 4] {
        let parallel = run_file_query(&path, sql, threads, "csv");
        assert!(!parallel.status.success(), "expected error on threads={threads}");
        assert_eq!(
            parallel.stdout, single.stdout,
            "prefix rows before first failing row must match at threads={threads}"
        );
        let par_err = String::from_utf8_lossy(&parallel.stderr);
        assert!(
            par_err.contains("Type Mismatch"),
            "later morsel error must not mask earlier morsel error at threads={threads}: {par_err}"
        );
    }
}

#[test]
fn morsel_streaming_respects_max_memory_budget() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("mem.jsonl");
    generate_large_jsonl(&path, 100_000);
    let table = format!("it:jsonl={}", path.display());
    let sql = "select request_id, region from it where status = 500";

    // Generous budget succeeds and matches single thread.
    let single = run_file_query(&path, sql, 1, "csv");
    assert!(single.status.success());
    let budgeted_ok = run_cli(
        &[
            "query",
            "--output",
            "csv",
            "--threads",
            "4",
            "--max-memory",
            "64MiB",
            "--table",
            &table,
            sql,
        ],
        None,
    );
    assert!(
        budgeted_ok.status.success(),
        "generous budget failed: {}",
        String::from_utf8_lossy(&budgeted_ok.stderr)
    );
    assert_eq!(budgeted_ok.stdout, single.stdout);

    // Tight budgets (256KiB, 1KiB) must still succeed deterministically at every thread count
    // for pure streaming filter+project queries without emitting partial output and failing.
    for budget in ["256KiB", "1KiB"] {
        for threads in ["1", "4", "12"] {
            let budgeted = run_cli(
                &[
                    "query",
                    "--output",
                    "csv",
                    "--threads",
                    threads,
                    "--max-memory",
                    budget,
                    "--table",
                    &table,
                    sql,
                ],
                None,
            );
            assert!(
                budgeted.status.success(),
                "streaming query failed under --max-memory {budget} --threads {threads}: {}",
                String::from_utf8_lossy(&budgeted.stderr)
            );
            assert_eq!(
                budgeted.stdout, single.stdout,
                "output mismatch under --max-memory {budget} --threads {threads}"
            );
        }
    }
}

/// An ungrouped `COUNT(*)` over a fixed format frames lines without building columns, one
/// contiguous range per worker above the parallel threshold (`ParallelCountStream`). Its count
/// is the one-thread scan's and the stdin row reader's, and a bad line in the middle of the
/// file fails it as it fails the one-thread scan.
#[test]
fn parallel_count_star_over_a_fixed_format_matches_one_thread_and_the_row_reader() {
    let dir = tempdir().unwrap();
    let data = fs::read("data/AWSELB.log").unwrap().repeat(64);
    assert!(
        data.len() as u64 >= 16 * 1024 * 1024,
        "fixture must cross the 16 MiB parallel threshold"
    );
    let path = dir.path().join("big.log");
    fs::write(&path, &data).unwrap();
    let table = format!("it:elb={}", path.display());
    let count = |table: &str, threads: &str, sql: &str, stdin: Option<&[u8]>| {
        run_cli(
            &[
                "query",
                "--output",
                "ndjson",
                "--threads",
                threads,
                "--table",
                table,
                sql,
            ],
            stdin,
        )
    };
    for sql in [
        "select count(*) from it",
        "select count(*) as n from it where elb_status_code = '200'",
        "select count(*) as n from it where sent_bytes > 1000 and user_agent like '%Mobile%'",
    ] {
        let rows = count("it:elb=stdin", "1", sql, Some(&data));
        assert!(
            rows.status.success(),
            "{sql}: {}",
            String::from_utf8_lossy(&rows.stderr)
        );
        for threads in ["1", "4", "0"] {
            let output = count(&table, threads, sql, None);
            assert!(
                output.status.success(),
                "{sql} at {threads} threads: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            assert_eq!(output.stdout, rows.stdout, "{sql} at {threads} threads");
        }
    }

    // A line that is not UTF-8, halfway through the file and so inside a later worker's range.
    let line_start = data[data.len() / 2..].iter().position(|&byte| byte == b'\n').unwrap() + data.len() / 2 + 1;
    let mut broken = data.clone();
    broken.insert(line_start, 0xff);
    let broken_path = dir.path().join("broken.log");
    fs::write(&broken_path, &broken).unwrap();
    let broken_table = format!("it:elb={}", broken_path.display());
    let sql = "select count(*) as n from it";
    let sequential = count(&broken_table, "1", sql, None);
    assert!(!sequential.status.success(), "the bad line must fail the count");
    for threads in ["4", "0"] {
        let output = count(&broken_table, threads, sql, None);
        assert_eq!(output.status.code(), sequential.status.code(), "{threads} threads");
        assert_eq!(output.stdout, sequential.stdout, "{threads} threads");
        assert_eq!(output.stderr, sequential.stderr, "{threads} threads");
    }
}

/// The batch a parallel scan hands on next is in flight, not retained. A join's tables fill most
/// of the budget and its output batch does not fit beside them: one thread never charged that
/// batch, and with more of them the query failed instead of passing it on.
#[test]
fn joined_batches_fit_the_same_budgets_at_every_thread_count() {
    let dir = tempdir().unwrap();
    let (left, right) = (dir.path().join("keys.jsonl"), dir.path().join("rows.jsonl"));
    let keys: String = (0..500).map(|k| format!("{{\"k\":{k}}}\n")).collect();
    fs::write(&left, keys).unwrap();
    let rows: String = (0..2_000)
        .map(|id| {
            format!(
                "{{\"id\":{id},\"h\":{},\"pad\":\"{}\"}}\n",
                id * 7919 % 500,
                "p".repeat(1_000)
            )
        })
        .collect();
    fs::write(&right, rows).unwrap();
    let (left, right) = (
        format!("d:jsonl={}", left.display()),
        format!("t:jsonl={}", right.display()),
    );
    let sql = "select d.k, t.id, t.pad from d join t on t.h = d.k";
    let run = |command: &str, args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_logq"))
            .arg(command)
            .args(args)
            .args(["--table", &left, "--table", &right, sql])
            .env("LOGQ_PARALLEL_SCAN_MIN_BYTES", "1")
            .output()
            .unwrap()
    };
    let plan = run("explain", &["--analyze", "--threads", "4", "--max-memory", "8MiB"]);
    let plan = String::from_utf8_lossy(&plan.stdout).into_owned();
    assert!(
        plan.contains("MorselStreamingStream [source BucketJoin"),
        "the join must run in parallel: {plan}"
    );

    let reference = run("query", &["--output", "ndjson", "--threads", "1"]);
    assert!(reference.status.success());
    for budget in ["2MiB", "2304KiB", "2560KiB", "3MiB", "4MiB", "8MiB"] {
        for threads in ["1", "2", "4", "12"] {
            let context = format!("--threads {threads} --max-memory {budget}");
            let output = run(
                "query",
                &["--output", "ndjson", "--threads", threads, "--max-memory", budget],
            );
            assert!(
                output.status.success(),
                "{context}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(output.stdout == reference.stdout, "{context}: different rows");
        }
    }
}

/// The chunks a framer cuts from compressed or CSV input are in flight as well. A join's table
/// fills the budget to within less than one chunk: the framer used to wait two seconds for room
/// that never came and then failed the query, which one thread answers.
#[test]
fn chunked_input_is_read_beside_a_join_that_fills_the_budget() {
    let dir = tempdir().unwrap();
    let right = dir.path().join("right.jsonl");
    let rows: String = (0..2_500)
        .map(|k| format!("{{\"k\":{k},\"pad\":\"{}\"}}\n", "r".repeat(900)))
        .collect();
    fs::write(&right, rows).unwrap();
    let right = format!("r:jsonl={}", right.display());

    let (mut jsonl, mut csv) = (String::new(), String::from("id,h\n"));
    for id in 0..12_000 {
        let h = id * 7919 % 5_000;
        jsonl.push_str(&format!("{{\"id\":{id},\"h\":{h}}}\n"));
        csv.push_str(&format!("{id},{h}\n"));
    }

    let sql = "select l.id, length(r.pad) as n from l join r on l.h = r.k";
    for (format, text) in [("jsonl", jsonl), ("csv", csv)] {
        let path = dir.path().join(format!("left.{format}.gz"));
        let mut encoder = flate2::write::GzEncoder::new(File::create(&path).unwrap(), flate2::Compression::fast());
        encoder.write_all(text.as_bytes()).unwrap();
        encoder.finish().unwrap();
        let left = format!("l:{format}={}", path.display());
        let run = |command: &str, args: &[&str]| {
            Command::new(env!("CARGO_BIN_EXE_logq"))
                .arg(command)
                .args(args)
                .args(["--table", &left, "--table", &right, sql])
                .env("LOGQ_PARALLEL_SCAN_MIN_BYTES", "1")
                .env("LOGQ_CHUNKED_STREAM_MIN_BYTES", "1")
                .output()
                .unwrap()
        };
        let plan = run("explain", &["--analyze", "--threads", "4", "--max-memory", "8MiB"]);
        let plan = String::from_utf8_lossy(&plan.stdout).into_owned();
        assert!(
            plan.contains("source ChunkedStream") && plan.contains("HashJoinProbe"),
            "{left} must be read in chunks: {plan}"
        );

        let reference = run("query", &["--output", "ndjson", "--threads", "1"]);
        assert!(reference.status.success());
        // Chunks are at least 32 KiB, so one of these budgets leaves less room than one.
        for budget in (2_048..=2_816).step_by(32) {
            for threads in ["2", "4"] {
                let context = format!("{left} --threads {threads} --max-memory {budget}KiB");
                let budget = format!("{budget}KiB");
                let output = run(
                    "query",
                    &["--output", "ndjson", "--threads", threads, "--max-memory", &budget],
                );
                assert!(
                    output.status.success(),
                    "{context}: {}",
                    String::from_utf8_lossy(&output.stderr)
                );
                assert!(output.stdout == reference.stdout, "{context}: different rows");
            }
        }
    }
}

/// Columns the scan workers compute for an aggregation are batches in flight, as scanned ones
/// are: a budget one thread manages must not fail with more workers.
#[test]
fn computed_aggregate_inputs_fit_the_same_budgets_at_every_thread_count() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("objects.jsonl");
    {
        let mut w = BufWriter::new(File::create(&path).unwrap());
        for id in 0..20_000usize {
            writeln!(
                w,
                "{{\"id\":{id},\"g\":{},\"o\":{{\"k\":{},\"v\":\"val-{id}\",\"t\":[\"x{id}\",\"y\",\"z\"],\"u\":{{\"a\":{id}.5,\"b\":\"bbbbbbbbbbbbbbbbbbbb{id}\"}}}}}}",
                id % 10,
                (id * 7) % 5_000
            )
            .unwrap();
        }
    }
    let table = format!("it:jsonl={}", path.display());
    let run = |command: &str, sql: &str, args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_logq"))
            .arg(command)
            .args(args)
            .args(["--table", &table, sql])
            .env("LOGQ_PARALLEL_SCAN_MIN_BYTES", "1")
            .output()
            .unwrap()
    };
    for sql in [
        "select id % 10 as g, count(*) as n, first(o) as f, last(o) as l from it group by id % 10 order by g",
        "select g, first(o) as f, sum(id + 1) as s from it group by g order by g",
        "select first(o) as f, last(o) as l, sum(id + 1) as s from it",
    ] {
        let plan = run("explain", sql, &["--analyze", "--threads", "4", "--max-memory", "8MiB"]);
        let plan = String::from_utf8_lossy(&plan.stdout).into_owned();
        assert!(
            plan.contains("MorselAggregateStream [source FileJson, 4 workers") && plan.contains("ExpressionProject"),
            "{sql} must aggregate in parallel: {plan}"
        );

        let reference = run("query", sql, &["--output", "ndjson", "--threads", "1"]);
        assert!(reference.status.success());
        for budget in ["128KiB", "512KiB", "1MiB", "2MiB", "4MiB", "6MiB"] {
            for threads in ["1", "4", "12"] {
                let context = format!("{sql} (--threads {threads} --max-memory {budget})");
                let output = run(
                    "query",
                    sql,
                    &["--output", "ndjson", "--threads", threads, "--max-memory", budget],
                );
                assert!(
                    output.status.success(),
                    "{context}: {}",
                    String::from_utf8_lossy(&output.stderr)
                );
                assert_eq!(output.stdout, reference.stdout, "{context}");
            }
        }
    }
}
