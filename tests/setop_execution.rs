//! Parity and contract tests for batch and parallel set operations:
//! UNION ALL, UNION (distinct), INTERSECT [ALL], and EXCEPT [ALL].

use std::fs;
use std::io::Write;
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

fn run_setop(a: &Path, b: &Path, sql: &str, threads: usize, format: &str) -> Output {
    let a_arg = format!("a:jsonl={}", a.display());
    let b_arg = format!("b:jsonl={}", b.display());
    let threads_arg = threads.to_string();
    run_cli(
        &[
            "query",
            "--output",
            format,
            "--threads",
            &threads_arg,
            "--table",
            &a_arg,
            "--table",
            &b_arg,
            sql,
        ],
        None,
    )
}

/// Force the row pipeline on `a` (via stdin) to use as the reference oracle against
/// batch (1 thread) and parallel (4 threads) file execution.
fn run_setop_row_oracle(a_bytes: &[u8], b: &Path, sql: &str, format: &str) -> Output {
    let b_arg = format!("b:jsonl={}", b.display());
    run_cli(
        &[
            "query",
            "--output",
            format,
            "--threads",
            "1",
            "--table",
            "a:jsonl=stdin",
            "--table",
            &b_arg,
            sql,
        ],
        Some(a_bytes),
    )
}

#[test]
fn set_operations_match_row_oracle_across_pipelines_and_threads() {
    let dir = tempdir().unwrap();
    let a_path = dir.path().join("a.jsonl");
    let b_path = dir.path().join("b.jsonl");

    let a_bytes = concat!(
        "{\"x\":1,\"s\":\"alpha\"}\n",
        "{\"x\":1,\"s\":\"alpha\"}\n",
        "{\"x\":1,\"s\":\"alpha\"}\n",
        "{\"x\":1.0,\"s\":\"alpha\"}\n",
        "{\"x\":2,\"s\":\"beta\"}\n",
        "{\"x\":null,\"s\":\"n\"}\n",
        "{\"s\":\"m\"}\n",
        "{\"x\":-0.0,\"s\":\"z\"}\n",
        "{\"x\":3,\"s\":\"gamma\"}\n",
    )
    .as_bytes();
    let b_bytes = concat!(
        "{\"x\":1,\"s\":\"alpha\"}\n",
        "{\"x\":1,\"s\":\"alpha\"}\n",
        "{\"x\":2,\"s\":\"beta\"}\n",
        "{\"x\":null,\"s\":\"n\"}\n",
        "{\"x\":0.0,\"s\":\"z\"}\n",
        "{\"x\":4,\"s\":\"delta\"}\n",
    )
    .as_bytes();
    fs::write(&a_path, a_bytes).unwrap();
    fs::write(&b_path, b_bytes).unwrap();

    let queries = [
        "select x, s from a union all select x, s from b",
        "select x, s from a union select x, s from b",
        "select x, s from a intersect select x, s from b",
        "select x, s from a intersect all select x, s from b",
        "select x, s from a except select x, s from b",
        "select x, s from a except all select x, s from b",
        // Mismatched column names must match row pipeline to_tuples() semantics.
        "select x as k from a union all select x as v from b",
        "select x as k from a union select x as v from b",
        "select x as k from a intersect select x as v from b",
        "select x as k from a except select x as v from b",
        // Aggregations inside set op branches.
        "select count(*) as n from a union all select count(*) as n from b",
        // Chained set ops (single read of `a` so stdin oracle stays valid).
        "select x from a where x = 1 union all select x from b where x = 4 union all select x from b where x = 2",
    ];

    for sql in queries {
        for fmt in ["csv", "ndjson"] {
            let oracle = run_setop_row_oracle(a_bytes, &b_path, sql, fmt);
            assert!(
                oracle.status.success(),
                "oracle failed for `{sql}` ({fmt}): {}",
                String::from_utf8_lossy(&oracle.stderr)
            );
            for threads in [1, 4] {
                let actual = run_setop(&a_path, &b_path, sql, threads, fmt);
                assert!(
                    actual.status.success(),
                    "batch failed for `{sql}` (threads={threads}, {fmt}): {}",
                    String::from_utf8_lossy(&actual.stderr)
                );
                assert_eq!(
                    String::from_utf8_lossy(&actual.stdout),
                    String::from_utf8_lossy(&oracle.stdout),
                    "output mismatch for `{sql}` (threads={threads}, {fmt})"
                );
            }
        }
    }
}

#[test]
fn explain_reports_batch_pipeline_for_file_backed_set_operations() {
    let dir = tempdir().unwrap();
    let a_path = dir.path().join("a.jsonl");
    let b_path = dir.path().join("b.jsonl");
    fs::write(&a_path, b"{\"x\":1}\n").unwrap();
    fs::write(&b_path, b"{\"x\":2}\n").unwrap();

    let a_arg = format!("a:jsonl={}", a_path.display());
    let b_arg = format!("b:jsonl={}", b_path.display());
    for sql in [
        "select x from a union all select x from b",
        "select x from a union select x from b",
        "select x from a intersect select x from b",
        "select x from a intersect all select x from b",
        "select x from a except select x from b",
        "select x from a except all select x from b",
        "select count(*) as n from a union all select count(*) as n from b",
    ] {
        let out = run_cli(&["explain", "--table", &a_arg, "--table", &b_arg, sql], None);
        assert!(out.status.success(), "explain failed for `{sql}`");
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            stdout.contains("Execution pipeline: batch"),
            "expected batch pipeline for `{sql}`, got:\n{stdout}"
        );
    }
}

#[test]
fn set_operations_handle_empty_inputs_and_errors_consistently() {
    let dir = tempdir().unwrap();
    let empty_path = dir.path().join("empty.jsonl");
    let data_path = dir.path().join("data.jsonl");
    let bad_path = dir.path().join("bad.jsonl");
    fs::write(&empty_path, b"").unwrap();
    fs::write(&data_path, b"{\"x\":1}\n{\"x\":2}\n").unwrap();
    fs::write(&bad_path, b"{\"x\":1}\nnot json\n").unwrap();

    for sql in [
        "select x from a union all select x from b",
        "select x from a union select x from b",
        "select x from a intersect select x from b",
        "select x from a intersect all select x from b",
        "select x from a except select x from b",
        "select x from a except all select x from b",
    ] {
        for (a_file, b_file) in [
            (&empty_path, &data_path),
            (&data_path, &empty_path),
            (&empty_path, &empty_path),
        ] {
            let a_bytes = fs::read(a_file).unwrap();
            let oracle = run_setop_row_oracle(&a_bytes, b_file, sql, "csv");
            let actual = run_setop(a_file, b_file, sql, 1, "csv");
            assert!(oracle.status.success());
            assert!(actual.status.success());
            assert_eq!(actual.stdout, oracle.stdout, "empty input mismatch for `{sql}`");
        }

        // Right-side malformed JSON must fail even when column names differ or left is empty.
        let bad = run_setop(&empty_path, &bad_path, sql, 1, "csv");
        assert!(!bad.status.success(), "right-side error must propagate for `{sql}`");
    }

    // Demand-driven LIMIT on the right branch of UNION ALL must not read malformed lines
    // past the limit and must match the row oracle.
    let limit_sql = "select x from a union all select x from b limit 1";
    let data_bytes = fs::read(&data_path).unwrap();
    let oracle_limit = run_setop_row_oracle(&data_bytes, &bad_path, limit_sql, "csv");
    assert!(oracle_limit.status.success());
    for threads in [1, 4] {
        let limited = run_setop(&data_path, &bad_path, limit_sql, threads, "csv");
        assert!(
            limited.status.success(),
            "demand-driven LIMIT on UNION ALL branch failed (threads={threads}): {}",
            String::from_utf8_lossy(&limited.stderr)
        );
        assert_eq!(limited.stdout, oracle_limit.stdout);
        assert_eq!(String::from_utf8_lossy(&limited.stdout), "1\n2\n1\n");
    }

    // ORDER BY + LIMIT on a UNION ALL branch must match the row oracle.
    let order_sql = "select x from a union all select x from b order by x desc limit 3";
    let oracle = run_setop_row_oracle(&data_bytes, &data_path, order_sql, "csv");
    assert!(oracle.status.success());
    for threads in [1, 4] {
        let actual = run_setop(&data_path, &data_path, order_sql, threads, "csv");
        assert!(actual.status.success());
        assert_eq!(actual.stdout, oracle.stdout);
    }
}

#[test]
fn set_operations_respect_max_memory_budget() {
    let dir = tempdir().unwrap();
    let a_path = dir.path().join("a.jsonl");
    let b_path = dir.path().join("b.jsonl");
    let mut b_buf = String::new();
    for i in 0..500 {
        b_buf.push_str(&format!("{{\"x\":\"payload-{i:06}-{}\"}}\n", "z".repeat(120)));
    }
    fs::write(&a_path, b"{\"x\":\"a\"}\n").unwrap();
    fs::write(&b_path, b_buf.as_bytes()).unwrap();

    let a_arg = format!("a:jsonl={}", a_path.display());
    let b_arg = format!("b:jsonl={}", b_path.display());
    for sql in [
        "select x from a intersect select x from b",
        "select x from a except select x from b",
    ] {
        let out = run_cli(
            &[
                "query",
                "--output",
                "csv",
                "--max-memory",
                "1KiB",
                "--table",
                &a_arg,
                "--table",
                &b_arg,
                sql,
            ],
            None,
        );
        assert!(!out.status.success(), "expected MemoryBudgetExceeded for `{sql}`");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("memory budget"),
            "expected memory budget error for `{sql}`, got: {stderr}"
        );
    }
}

#[test]
fn high_cardinality_set_operations_spill_under_tight_max_memory() {
    let dir = tempdir().unwrap();
    let a_path = dir.path().join("a.jsonl");
    let b_path = dir.path().join("b.jsonl");
    let mut a_buf = String::new();
    let mut b_buf = String::new();
    for i in 0..4500usize {
        let k = (i * 29) % 3500;
        a_buf.push_str(&format!("{{\"x\":\"setop-key-{k:05}-padding-0123456789abcdef\"}}\n"));
    }
    for i in 0..4500usize {
        let k = (i * 17) % 3500 + 500;
        b_buf.push_str(&format!("{{\"x\":\"setop-key-{k:05}-padding-0123456789abcdef\"}}\n"));
    }
    fs::write(&a_path, a_buf.as_bytes()).unwrap();
    fs::write(&b_path, b_buf.as_bytes()).unwrap();

    let a_arg = format!("a:jsonl={}", a_path.display());
    let b_arg = format!("b:jsonl={}", b_path.display());
    for sql in [
        "select x from a intersect select x from b",
        "select x from a intersect all select x from b",
        "select x from a except select x from b",
        "select x from a except all select x from b",
    ] {
        let unbudgeted = run_setop(&a_path, &b_path, sql, 1, "csv");
        assert!(unbudgeted.status.success());
        for threads in ["1", "4"] {
            let spilled = run_cli(
                &[
                    "query",
                    "--output",
                    "csv",
                    "--threads",
                    threads,
                    "--max-memory",
                    "256KiB",
                    "--table",
                    &a_arg,
                    "--table",
                    &b_arg,
                    sql,
                ],
                None,
            );
            assert!(
                spilled.status.success(),
                "`{sql}` (threads={threads}) failed at 256KiB: {}",
                String::from_utf8_lossy(&spilled.stderr)
            );
            assert_eq!(
                spilled.stdout, unbudgeted.stdout,
                "`{sql}` (threads={threads}) diverged from unbudgeted"
            );
        }
    }
}

#[test]
fn union_all_limit_offset_pushdown_matches_row_oracle_and_preserves_lazy_errors() {
    let dir = tempdir().unwrap();
    let a_path = dir.path().join("a.jsonl");
    let b_path = dir.path().join("b.jsonl");
    let bad_path = dir.path().join("bad.jsonl");
    let a_bytes = concat!(
        "{\"x\":10}\n",
        "{\"x\":10}\n",
        "{\"x\":20}\n",
        "{\"x\":30}\n",
        "{\"x\":40}\n",
    )
    .as_bytes();
    let b_bytes = concat!("{\"x\":50}\n", "{\"x\":60}\n", "{\"x\":70}\n").as_bytes();
    let bad_bytes = b"not valid json\n";
    fs::write(&a_path, a_bytes).unwrap();
    fs::write(&b_path, b_bytes).unwrap();
    fs::write(&bad_path, bad_bytes).unwrap();

    let queries = [
        // UNION ALL with LIMIT & OFFSET (exercises push_limit_into_union_all through CTE Map & ORDER BY branches).
        "with u as (select x from a union all select x from b) select x from u limit 3",
        "with u as (select x from a union all select x from b) select x from u limit 3 offset 2",
        "with u as (select x from a union all select x from b) select x from u limit 4 offset 4",
        "with u as (select x from a union all select x from b) select x from u limit 0",
        "with u as (select x from a order by x desc union all select x from b order by x desc) select x from u limit 2",
        "with u as (select x from a order by x desc union all select x from b order by x desc) select x from u limit 3 offset 4",
        // UNION (distinct): MUST NOT push LIMIT 2 into `a` (since `a` starts with duplicate 10, 10).
        "with u as (select x from a union select x from b) select x from u limit 2",
        "with u as (select x from a union select x from b) select x from u limit 3 offset 1",
    ];
    for sql in queries {
        let oracle = run_setop_row_oracle(a_bytes, &b_path, sql, "ndjson");
        assert!(
            oracle.status.success(),
            "oracle failed for `{sql}`: {}",
            String::from_utf8_lossy(&oracle.stderr)
        );
        for threads in [1, 4] {
            let actual = run_setop(&a_path, &b_path, sql, threads, "ndjson");
            assert!(
                actual.status.success(),
                "batch failed for `{sql}` (threads={threads}): {}",
                String::from_utf8_lossy(&actual.stderr)
            );
            assert_eq!(
                String::from_utf8_lossy(&actual.stdout),
                String::from_utf8_lossy(&oracle.stdout),
                "mismatch for `{sql}` (threads={threads})"
            );
        }
    }

    // Demand-driven lazy error preservation: `a` alone satisfies LIMIT 3 so corrupt `b` is never read.
    let lazy_sql = "with u as (select x from a union all select x from b) select x from u limit 3";
    let oracle_lazy = run_setop_row_oracle(a_bytes, &bad_path, lazy_sql, "ndjson");
    assert!(oracle_lazy.status.success());
    for threads in [1, 4] {
        let actual = run_setop(&a_path, &bad_path, lazy_sql, threads, "ndjson");
        assert!(
            actual.status.success(),
            "lazy LIMIT 3 should not touch corrupt right branch (threads={threads}): {}",
            String::from_utf8_lossy(&actual.stderr)
        );
        assert_eq!(actual.stdout, oracle_lazy.stdout);
    }
}
