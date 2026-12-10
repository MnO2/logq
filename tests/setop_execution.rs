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

    // Demand-driven LIMIT on the whole UNION ALL (`select x from a union all select x from b limit 1`)
    // stops after row 1 of `a` and never reads malformed `b`.
    let outer_limit_sql = "select x from a union all select x from b limit 1";
    let data_bytes = fs::read(&data_path).unwrap();
    let oracle_outer_limit = run_setop_row_oracle(&data_bytes, &bad_path, outer_limit_sql, "csv");
    assert!(oracle_outer_limit.status.success());
    for threads in [1, 4] {
        let limited = run_setop(&data_path, &bad_path, outer_limit_sql, threads, "csv");
        assert!(
            limited.status.success(),
            "demand-driven outer LIMIT on UNION ALL failed (threads={threads}): {}",
            String::from_utf8_lossy(&limited.stderr)
        );
        assert_eq!(limited.stdout, oracle_outer_limit.stdout);
        assert_eq!(String::from_utf8_lossy(&limited.stdout), "1\n");
    }

    // Parenthesized branch-local LIMIT on the right branch of UNION ALL does not read malformed
    // lines past that branch's limit, while keeping all rows of the left branch.
    let branch_limit_sql = "select x from a union all (select x from b limit 1)";
    let oracle_branch_limit = run_setop_row_oracle(&data_bytes, &bad_path, branch_limit_sql, "csv");
    assert!(oracle_branch_limit.status.success());
    for threads in [1, 4] {
        let limited = run_setop(&data_path, &bad_path, branch_limit_sql, threads, "csv");
        assert!(
            limited.status.success(),
            "demand-driven branch LIMIT on UNION ALL failed (threads={threads}): {}",
            String::from_utf8_lossy(&limited.stderr)
        );
        assert_eq!(limited.stdout, oracle_branch_limit.stdout);
        assert_eq!(String::from_utf8_lossy(&limited.stdout), "1\n2\n1\n");
    }

    // Trailing ORDER BY + LIMIT applies to the entire UNION ALL (both branches), not only the right branch.
    let order_sql = "select x from a union all select x from b order by x desc limit 3";
    let oracle = run_setop_row_oracle(&data_bytes, &data_path, order_sql, "csv");
    assert!(oracle.status.success());
    for threads in [1, 4] {
        let actual = run_setop(&data_path, &data_path, order_sql, threads, "csv");
        assert!(actual.status.success());
        assert_eq!(actual.stdout, oracle.stdout);
        assert_eq!(String::from_utf8_lossy(&actual.stdout), "2\n2\n1\n");
    }

    // UNION whose left branch is LIMIT 0 (empty static schema) followed by outer ORDER BY / top-N
    // must still sort and emit the right branch's rows on every pipeline.
    for limit_zero_sql in [
        "(select x from a order by x limit 0) union select x from b order by x desc",
        "(select x from a limit 0) union all select x from b order by x desc limit 1",
    ] {
        let oracle = run_setop_row_oracle(&data_bytes, &data_path, limit_zero_sql, "csv");
        assert!(oracle.status.success());
        for threads in [1, 4] {
            let actual = run_setop(&data_path, &data_path, limit_zero_sql, threads, "csv");
            assert!(actual.status.success());
            assert_eq!(
                actual.stdout, oracle.stdout,
                "limit-0 left union mismatch for `{limit_zero_sql}`"
            );
            assert!(!actual.stdout.is_empty(), "rows dropped for `{limit_zero_sql}`");
        }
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
        "with u as ((select x from a order by x desc) union all (select x from b order by x desc)) select x from u limit 2",
        "with u as ((select x from a order by x desc) union all (select x from b order by x desc)) select x from u limit 3 offset 4",
        // Direct top-level UNION ALL with outer ORDER BY / LIMIT / OFFSET (no CTE wrapper needed).
        "select x from a union all select x from b limit 3",
        "select x from a union all select x from b limit 3 offset 2",
        "select x from a union all select x from b order by x desc limit 3 offset 1",
        "select x from a union select x from b order by x desc limit 3",
        "select x from a intersect select x from b order by x desc",
        "select x from a except select x from b order by x desc limit 2",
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

/// Trailing `ORDER BY` / `LIMIT` / `OFFSET` after a set operation applies to the entire set
/// operation (not only the rightmost branch), and `INTERSECT` binds tighter than `UNION`/`EXCEPT`
/// per standard SQL (`SetOp.unionAll_order_limit_ne_right_only`, `SetOp.union_intersect_precedence`).
#[test]
fn set_operations_outer_order_limit_and_intersect_precedence() {
    let dir = tempdir().unwrap();
    let a_path = dir.path().join("a.jsonl");
    let b_path = dir.path().join("b.jsonl");
    let c_path = dir.path().join("c.jsonl");
    fs::write(&a_path, "{\"v\":10}\n{\"v\":30}\n{\"v\":100}\n{\"v\":5}\n").unwrap();
    fs::write(&b_path, "{\"v\":20}\n{\"v\":50}\n{\"v\":2}\n{\"v\":30}\n").unwrap();
    fs::write(&c_path, "{\"v\":50}\n").unwrap();

    let run = |sql: &str, threads: &str| -> serde_json::Value {
        let out = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query",
                "--output",
                "json",
                "--threads",
                threads,
                "--table",
                &format!("a:jsonl={}", a_path.display()),
                "--table",
                &format!("b:jsonl={}", b_path.display()),
                "--table",
                &format!("c:jsonl={}", c_path.display()),
                sql,
            ])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "query `{sql}` (threads={threads}) failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        serde_json::from_slice(&out.stdout).unwrap()
    };

    for threads in ["1", "4"] {
        assert_eq!(
            run(
                "select v from a union all select v from b order by v desc limit 2",
                threads
            ),
            serde_json::json!([{"v": 100}, {"v": 50}]),
            "UNION ALL outer ORDER BY LIMIT (threads={threads})"
        );
        assert_eq!(
            run(
                "select v from a union all select v from b order by v desc limit 2 offset 1",
                threads
            ),
            serde_json::json!([{"v": 50}, {"v": 30}]),
            "UNION ALL outer ORDER BY LIMIT OFFSET (threads={threads})"
        );
        assert_eq!(
            run("select v from a union select v from b order by v desc limit 3", threads),
            serde_json::json!([{"v": 100}, {"v": 50}, {"v": 30}]),
            "UNION distinct outer ORDER BY LIMIT (threads={threads})"
        );
        assert_eq!(
            run("select v from a intersect select v from b order by v desc", threads),
            serde_json::json!([{"v": 30}]),
            "INTERSECT outer ORDER BY (threads={threads})"
        );
        assert_eq!(
            run(
                "select v from a except select v from b order by v desc limit 2",
                threads
            ),
            serde_json::json!([{"v": 100}, {"v": 10}]),
            "EXCEPT outer ORDER BY LIMIT (threads={threads})"
        );
        // INTERSECT binds tighter than UNION: `a UNION (b INTERSECT c)` = {10, 30, 100, 5, 50},
        // NOT `(a UNION b) INTERSECT c` = {50}.
        assert_eq!(
            run(
                "select v from a union select v from b intersect select v from c order by v asc",
                threads
            ),
            serde_json::json!([{"v": 5}, {"v": 10}, {"v": 30}, {"v": 50}, {"v": 100}]),
            "INTERSECT precedence over UNION (threads={threads})"
        );
        // Parentheses override precedence cleanly: `(a UNION b) INTERSECT c` = {50}.
        assert_eq!(
            run(
                "(select v from a union select v from b) intersect select v from c order by v asc",
                threads
            ),
            serde_json::json!([{"v": 50}]),
            "Parenthesized UNION inside INTERSECT (threads={threads})"
        );
    }
}

#[test]
fn except_deduplicates_left_rows_and_spills_with_empty_right() {
    let dir = tempdir().unwrap();
    let a_path = dir.path().join("a.jsonl");
    let b_path = dir.path().join("b.jsonl");
    let empty_path = dir.path().join("empty.jsonl");
    let a_bytes = concat!(
        "{\"x\":1}\n",
        "{\"x\":4}\n",
        "{\"x\":2}\n",
        "{\"x\":4}\n",
        "{\"x\":4}\n",
        "{\"x\":3}\n",
        "{\"x\":3}\n",
    )
    .as_bytes();
    let b_bytes = b"{\"x\":1}\n{\"x\":2}\n";
    fs::write(&a_path, a_bytes).unwrap();
    fs::write(&b_path, b_bytes).unwrap();
    fs::write(&empty_path, b"").unwrap();

    // `EXCEPT` (distinct) deduplicates surviving left rows in first-occurrence order,
    // while `EXCEPT ALL` preserves duplicates (matching SQL and DuckDB).
    let except_distinct_oracle =
        run_setop_row_oracle(a_bytes, &b_path, "select x from a except select x from b", "csv");
    assert!(except_distinct_oracle.status.success());
    assert_eq!(String::from_utf8_lossy(&except_distinct_oracle.stdout), "4\n3\n");

    let except_all_oracle = run_setop_row_oracle(a_bytes, &b_path, "select x from a except all select x from b", "csv");
    assert!(except_all_oracle.status.success());
    assert_eq!(String::from_utf8_lossy(&except_all_oracle.stdout), "4\n4\n4\n3\n3\n");

    for threads in [1, 4] {
        let distinct_batch = run_setop(
            &a_path,
            &b_path,
            "select x from a except select x from b",
            threads,
            "csv",
        );
        assert!(distinct_batch.status.success());
        assert_eq!(distinct_batch.stdout, except_distinct_oracle.stdout);

        let all_batch = run_setop(
            &a_path,
            &b_path,
            "select x from a except all select x from b",
            threads,
            "csv",
        );
        assert!(all_batch.status.success());
        assert_eq!(all_batch.stdout, except_all_oracle.stdout);
    }

    // High-cardinality left table with empty right table must still deduplicate and spill
    // cleanly under `--max-memory 256KiB`.
    let big_left = dir.path().join("big_left.jsonl");
    let mut buf = String::new();
    for i in 0..4_000usize {
        let k = (i * 19) % 2_000;
        buf.push_str(&format!("{{\"x\":\"except-spill-{k:05}-padding-0123456789abcdef\"}}\n"));
    }
    fs::write(&big_left, buf.as_bytes()).unwrap();
    let big_arg = format!("a:jsonl={}", big_left.display());
    let empty_arg = format!("b:jsonl={}", empty_path.display());
    let unbudgeted = run_setop(
        &big_left,
        &empty_path,
        "select x from a except select x from b",
        1,
        "csv",
    );
    assert!(unbudgeted.status.success());
    assert_eq!(
        String::from_utf8_lossy(&unbudgeted.stdout).lines().count(),
        2_000,
        "EXCEPT with empty right must deduplicate 4,000 rows into 2,000 unique rows"
    );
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
                &big_arg,
                "--table",
                &empty_arg,
                "select x from a except select x from b",
            ],
            None,
        );
        assert!(
            spilled.status.success(),
            "EXCEPT empty-right spill failed (threads={threads}): {}",
            String::from_utf8_lossy(&spilled.stderr)
        );
        assert_eq!(spilled.stdout, unbudgeted.stdout);
    }
}

#[test]
fn heterogeneous_union_all_order_by_matches_row_without_panic() {
    let dir = tempdir().unwrap();
    let elb1 = dir.path().join("e1.elb");
    let elb2 = dir.path().join("e2.elb");
    let line1 = "2015-05-13T23:39:43.945958Z app1 192.168.131.39:2817 10.0.0.1:80 0.000073 0.001048 0.000057 200 200 0 29 \"GET http://www.example.com:80/ HTTP/1.1\" \"curl/7.38.0\" - -\n";
    let line2 = "2015-05-13T23:40:43.945958Z app2 192.168.131.39:2817 10.0.0.1:80 0.000073 0.001048 0.000057 200 200 0 29 \"GET http://www.example.com:80/ HTTP/1.1\" \"curl/7.38.0\" - -\n";
    fs::write(&elb1, line1).unwrap();
    fs::write(&elb2, line2).unwrap();
    let e1_arg = format!("e1:elb={}", elb1.display());
    let e2_arg = format!("e2:elb={}", elb2.display());

    for sql in [
        "(SELECT * FROM e1 WHERE elbname = 'app1') UNION ALL (SELECT elbname FROM e2) ORDER BY elbname",
        "(SELECT * FROM e1 WHERE elbname = 'app1') UNION ALL (SELECT elbname FROM e2) ORDER BY elbname LIMIT 2",
        "(SELECT elbname FROM e2) UNION ALL (SELECT * FROM e1 WHERE elbname = 'app1') ORDER BY elbname",
    ] {
        let out1 = run_cli(
            &[
                "query",
                "--output",
                "json",
                "--threads",
                "1",
                "--table",
                &e1_arg,
                "--table",
                &e2_arg,
                sql,
            ],
            None,
        );
        assert!(
            out1.status.success(),
            "`{sql}` failed: {}",
            String::from_utf8_lossy(&out1.stderr)
        );
        let parsed: serde_json::Value = serde_json::from_slice(&out1.stdout).unwrap();
        let rows = parsed.as_array().unwrap();
        assert_eq!(rows.len(), 2, "`{sql}` expected 2 rows, got {rows:?}");
        assert_eq!(rows[0]["elbname"], "app1", "`{sql}` row 0: {rows:?}");
        assert_eq!(rows[1]["elbname"], "app2", "`{sql}` row 1: {rows:?}");

        let out_spill = run_cli(
            &[
                "query",
                "--output",
                "json",
                "--threads",
                "1",
                "--max-memory",
                "128KiB",
                "--table",
                &e1_arg,
                "--table",
                &e2_arg,
                sql,
            ],
            None,
        );
        assert!(
            out_spill.status.success(),
            "`{sql}` (spilled) failed: {}",
            String::from_utf8_lossy(&out_spill.stderr)
        );
        assert_eq!(out_spill.stdout, out1.stdout, "`{sql}` spilled mismatch");
    }
}
