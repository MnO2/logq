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

    // Tiny budget fails cleanly without deadlock.
    let budgeted_fail = run_cli(
        &[
            "query",
            "--output",
            "csv",
            "--threads",
            "4",
            "--max-memory",
            "1KiB",
            "--table",
            &table,
            sql,
        ],
        None,
    );
    assert!(!budgeted_fail.status.success());
    assert!(
        String::from_utf8_lossy(&budgeted_fail.stderr).contains("memory budget"),
        "expected memory budget error, got: {}",
        String::from_utf8_lossy(&budgeted_fail.stderr)
    );
}
