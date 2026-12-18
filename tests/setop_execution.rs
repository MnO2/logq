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

/// P1-1: Row-pipeline `INTERSECT [ALL]` and `EXCEPT [ALL]` (e.g. `SELECT x, y <op> SELECT *`,
/// duplicate-alias `SELECT x AS a, y AS a <op> SELECT *`, and dynamic-left `SELECT * <op> ...`)
/// must spill cleanly under real `--max-memory 256KiB` / `1MiB` budgets without `LOGQ_SPILL_*`
/// hooks, preserving exact left arrival order, multiplicity, late-error `LIMIT` prefix semantics,
/// and `explain --analyze` child plans.
#[test]
fn row_pipeline_set_operations_spill_under_tight_max_memory() {
    let dir = tempdir().unwrap();
    let it_path = dir.path().join("it.jsonl");
    let n = 10_000usize;
    let mut it_buf = String::with_capacity(n * 24);
    for i in 0..n {
        it_buf.push_str(&format!("{{\"x\":{i},\"y\":{}}}\n", 2 * i));
    }
    fs::write(&it_path, it_buf.as_bytes()).unwrap();
    let it_arg = format!("it:jsonl={}", it_path.display());

    // Confirm which queries actually run on `batch` vs `row` pipelines via EXPLAIN.
    for (sql, expected_pipeline) in [
        (
            "select x, y from it intersect select x, y from it",
            "Execution pipeline: batch",
        ),
        (
            "select x, y from it intersect select * from it",
            "Execution pipeline: row",
        ),
        (
            "select x as a, y as a from it intersect select * from it",
            "Execution pipeline: row",
        ),
        (
            "select * from it intersect select x as p, y as q from it",
            "Execution pipeline: row",
        ),
    ] {
        let exp = run_cli(&["explain", "--table", &it_arg, "--threads", "1", sql], None);
        assert!(exp.status.success(), "explain failed for `{sql}`");
        let stdout = String::from_utf8_lossy(&exp.stdout);
        assert!(
            stdout.contains(expected_pipeline),
            "expected `{expected_pipeline}` for `{sql}`, got:\n{stdout}"
        );
    }

    // 1. 10,000 distinct 2-column rows under real 256 KiB and 1 MiB budgets (no spill hooks).
    for op in ["intersect", "intersect all", "except", "except all"] {
        for (lhs, rhs) in [("x, y", "*"), ("x as a, y as a", "*"), ("*", "x as p, y as q")] {
            let sql = format!("select {lhs} from it {op} select {rhs} from it");
            let unbudgeted = run_cli(
                &[
                    "query",
                    "--output",
                    "ndjson",
                    "--threads",
                    "1",
                    "--table",
                    &it_arg,
                    &sql,
                ],
                None,
            );
            assert!(
                unbudgeted.status.success(),
                "unbudgeted `{sql}` failed: {}",
                String::from_utf8_lossy(&unbudgeted.stderr)
            );
            for budget in ["256KiB", "1MiB"] {
                let spilled = run_cli(
                    &[
                        "query",
                        "--output",
                        "ndjson",
                        "--threads",
                        "1",
                        "--max-memory",
                        budget,
                        "--table",
                        &it_arg,
                        &sql,
                    ],
                    None,
                );
                assert!(
                    spilled.status.success(),
                    "row spill failed for `{sql}` (budget={budget}): {}",
                    String::from_utf8_lossy(&spilled.stderr)
                );
                assert_eq!(
                    spilled.stdout, unbudgeted.stdout,
                    "row spill output mismatch for `{sql}` (budget={budget})"
                );
            }
        }
    }

    // 2. Partial overlap with duplicates on both sides: exercises spilled `ExceptStream` +
    //    spilled `DistinctStream` emitting thousands of surviving rows in exact arrival order.
    let a_path = dir.path().join("a.jsonl");
    let b_path = dir.path().join("b.jsonl");
    let mut a_buf = String::new();
    let mut b_buf = String::new();
    for i in 0..4_500usize {
        let k = (i * 29) % 3_500;
        a_buf.push_str(&format!("{{\"x\":{k},\"y\":\"row-pad-{k:05}-0123456789\"}}\n"));
    }
    for i in 0..4_500usize {
        let k = (i * 17) % 3_500 + 500;
        b_buf.push_str(&format!("{{\"x\":{k},\"y\":\"row-pad-{k:05}-0123456789\"}}\n"));
    }
    fs::write(&a_path, a_buf.as_bytes()).unwrap();
    fs::write(&b_path, b_buf.as_bytes()).unwrap();
    let a_arg = format!("a:jsonl={}", a_path.display());
    let b_arg = format!("b:jsonl={}", b_path.display());

    for op in ["intersect", "intersect all", "except", "except all"] {
        let sql = format!("select x, y from a {op} select * from b");
        let unbudgeted = run_cli(
            &[
                "query",
                "--output",
                "ndjson",
                "--threads",
                "1",
                "--table",
                &a_arg,
                "--table",
                &b_arg,
                &sql,
            ],
            None,
        );
        assert!(unbudgeted.status.success());
        let spilled = run_cli(
            &[
                "query",
                "--output",
                "ndjson",
                "--threads",
                "1",
                "--max-memory",
                "256KiB",
                "--table",
                &a_arg,
                "--table",
                &b_arg,
                &sql,
            ],
            None,
        );
        assert!(
            spilled.status.success(),
            "partial-overlap row spill failed for `{sql}`: {}",
            String::from_utf8_lossy(&spilled.stderr)
        );
        assert_eq!(spilled.stdout, unbudgeted.stdout, "mismatch for `{sql}`");
    }

    // 3. `explain --analyze` on spilled row `IntersectStream` reports both child inputs.
    let analyze = run_cli(
        &[
            "explain",
            "--analyze",
            "--threads",
            "1",
            "--max-memory",
            "256KiB",
            "--table",
            &a_arg,
            "--table",
            &b_arg,
            "select x, y from a intersect select * from b",
        ],
        None,
    );
    assert!(
        analyze.status.success(),
        "explain --analyze failed: {}",
        String::from_utf8_lossy(&analyze.stderr)
    );
    let analyze_out = String::from_utf8_lossy(&analyze.stdout);
    assert!(
        analyze_out.contains("IntersectStream")
            && analyze_out.contains("JsonBatchScanOperator")
            && analyze_out.contains("StarRecordStream"),
        "spilled row IntersectStream should report both left and right children in explain --analyze:\n{analyze_out}"
    );

    // 4. Spilled row `INTERSECT` preserves LIMIT prefix before a late left-side error row,
    //    while unbounded execution still surfaces the error.
    let err_left = dir.path().join("err_left.jsonl");
    let ok_right = dir.path().join("ok_right.jsonl");
    let mut left_str = String::new();
    let mut right_str = String::new();
    for i in 0..3_000usize {
        left_str.push_str(&format!("{{\"k\":{i},\"s\":\"{i}\"}}\n"));
        right_str.push_str(&format!("{{\"n\":{i}}}\n"));
    }
    left_str.push_str("{\"k\":9999,\"s\":\"not_an_int\"}\n");
    fs::write(&err_left, left_str.as_bytes()).unwrap();
    fs::write(&ok_right, right_str.as_bytes()).unwrap();
    let err_a = format!("a:jsonl={}", err_left.display());
    let ok_b = format!("b:jsonl={}", ok_right.display());

    let limited = run_cli(
        &[
            "query",
            "--output",
            "json",
            "--threads",
            "1",
            "--max-memory",
            "256KiB",
            "--table",
            &err_a,
            "--table",
            &ok_b,
            "select cast(s as int) as n from a intersect select * from b limit 10",
        ],
        None,
    );
    assert!(
        limited.status.success(),
        "spilled row INTERSECT + LIMIT should not surface error after satisfied limit: {}",
        String::from_utf8_lossy(&limited.stderr)
    );
    let rows: serde_json::Value = serde_json::from_slice(&limited.stdout).unwrap();
    assert_eq!(rows.as_array().unwrap().len(), 10);

    let full_err = run_cli(
        &[
            "query",
            "--output",
            "json",
            "--threads",
            "1",
            "--max-memory",
            "256KiB",
            "--table",
            &err_a,
            "--table",
            &ok_b,
            "select cast(s as int) as n from a intersect select * from b",
        ],
        None,
    );
    assert!(
        !full_err.status.success(),
        "unbounded spilled row INTERSECT must still surface late left-side error"
    );
}

/// P1-1: Nested multi-branch `INTERSECT` / `EXCEPT` chains (both row and batch pipelines) must
/// remain monotonic across increasing `--max-memory` budgets (128 KiB .. 1 MiB) — never succeeding
/// at 128 KiB and then failing at 252–260 KiB because multiple in-memory right-side indexes stay
/// individually below `limit / 3` while collectively starving downstream merge buffers.
#[test]
fn nested_set_operations_are_monotonic_across_memory_budgets() {
    let dir = tempdir().unwrap();
    let it_path = dir.path().join("it.jsonl");
    let it_arg = format!("it:jsonl={}", it_path.display());

    let write_rows = |n: usize| {
        let mut buf = String::with_capacity(n * 20);
        for i in 0..n {
            buf.push_str(&format!("{{\"x\":{i},\"y\":{}}}\n", i * 2));
        }
        fs::write(&it_path, buf.as_bytes()).unwrap();
    };

    for (cols, n, expected_pipeline) in [
        ("*", 800usize, "Execution pipeline: row"),
        ("x, y", 1_000usize, "Execution pipeline: batch"),
    ] {
        write_rows(n);
        let leaf = format!("select {cols} from it");
        let sql_5 = std::iter::repeat_n(leaf.as_str(), 5)
            .collect::<Vec<_>>()
            .join(" intersect ");
        let exp = run_cli(&["explain", "--table", &it_arg, "--threads", "1", &sql_5], None);
        assert!(exp.status.success());
        let exp_out = String::from_utf8_lossy(&exp.stdout);
        assert!(
            exp_out.contains(expected_pipeline),
            "expected `{expected_pipeline}` for `{sql_5}`, got:\n{exp_out}"
        );

        let unbounded = run_cli(
            &[
                "query",
                "--output",
                "ndjson",
                "--threads",
                "1",
                "--table",
                &it_arg,
                &sql_5,
            ],
            None,
        );
        assert!(unbounded.status.success());

        for budget in [
            "128KiB", "192KiB", "240KiB", "250KiB", "252KiB", "255KiB", "256KiB", "260KiB", "264KiB", "320KiB",
            "384KiB", "1MiB",
        ] {
            let out = run_cli(
                &[
                    "query",
                    "--output",
                    "ndjson",
                    "--threads",
                    "1",
                    "--max-memory",
                    budget,
                    "--table",
                    &it_arg,
                    &sql_5,
                ],
                None,
            );
            assert!(
                out.status.success(),
                "5-way INTERSECT failed (cols={cols}, n={n}, budget={budget}): {}",
                String::from_utf8_lossy(&out.stderr)
            );
            assert_eq!(
                out.stdout, unbounded.stdout,
                "5-way INTERSECT mismatch (cols={cols}, n={n}, budget={budget})"
            );
        }

        // Right-nested 5-way INTERSECT also preserves budget monotonicity.
        let right_nested = format!("{leaf} intersect ({leaf} intersect ({leaf} intersect ({leaf} intersect {leaf})))");
        for budget in ["128KiB", "256KiB", "384KiB"] {
            let out = run_cli(
                &[
                    "query",
                    "--output",
                    "ndjson",
                    "--threads",
                    "1",
                    "--max-memory",
                    budget,
                    "--table",
                    &it_arg,
                    &right_nested,
                ],
                None,
            );
            assert!(
                out.status.success(),
                "right-nested 5-way INTERSECT failed (cols={cols}, n={n}, budget={budget}): {}",
                String::from_utf8_lossy(&out.stderr)
            );
            assert_eq!(out.stdout, unbounded.stdout);
        }
    }

    // 4-way and 5-way `EXCEPT` (distinct) and `EXCEPT ALL` with surviving rows remain monotonic.
    write_rows(900);
    for (op, expected_count) in [("except", 450usize), ("except all", 450)] {
        for cols in ["*", "x, y"] {
            let sql = format!(
                "select {cols} from it {op} select {cols} from it where x >= 450 {op} select {cols} from it where x >= 600 {op} select {cols} from it where x >= 750"
            );
            for budget in ["128KiB", "192KiB", "256KiB", "384KiB", "1MiB"] {
                let out = run_cli(
                    &[
                        "query",
                        "--output",
                        "ndjson",
                        "--threads",
                        "1",
                        "--max-memory",
                        budget,
                        "--table",
                        &it_arg,
                        &sql,
                    ],
                    None,
                );
                assert!(
                    out.status.success(),
                    "chained {op} failed (cols={cols}, budget={budget}): {}",
                    String::from_utf8_lossy(&out.stderr)
                );
                assert_eq!(
                    String::from_utf8_lossy(&out.stdout).lines().count(),
                    expected_count,
                    "chained {op} row count mismatch (cols={cols}, budget={budget})"
                );
            }
        }
    }
}

/// P1: Outer `UNION` deduplication (`DistinctStream` on row and `BatchDistinctOperator` on batch)
/// shares `try_admit_spillable` / `MIN_SPILL_HEADROOM` so it spills before exhausting the budget
/// needed by a lazily opened right-side `INTERSECT`, `ORDER BY`, or nested `UNION`, preserving
/// exact exit status and row order across 128 KiB .. 320 KiB budgets.
#[test]
fn outer_union_distinct_preserves_headroom_for_lazy_right_operators() {
    let dir = tempdir().unwrap();
    let it_path = dir.path().join("it.jsonl");
    let it_arg = format!("it:jsonl={}", it_path.display());

    for n in [1_800usize, 2_400] {
        let mut buf = String::with_capacity(n * 20);
        for i in 0..n {
            buf.push_str(&format!("{{\"x\":{i},\"y\":{}}}\n", 2 * i));
        }
        fs::write(&it_path, buf.as_bytes()).unwrap();

        for cols in ["*", "x, y"] {
            for rhs in [
                format!("(select {cols} from it intersect select {cols} from it)"),
                format!("(select {cols} from it order by x)"),
                format!("(select {cols} from it union select {cols} from it)"),
            ] {
                let sql = format!("select {cols} from it union {rhs}");
                let unbounded = run_cli(
                    &[
                        "query",
                        "--output",
                        "ndjson",
                        "--threads",
                        "1",
                        "--table",
                        &it_arg,
                        &sql,
                    ],
                    None,
                );
                assert!(unbounded.status.success(), "unbounded `{sql}` failed");

                for budget in ["128KiB", "192KiB", "255KiB", "256KiB", "257KiB", "264KiB", "268KiB"] {
                    let out = run_cli(
                        &[
                            "query",
                            "--output",
                            "ndjson",
                            "--threads",
                            "1",
                            "--max-memory",
                            budget,
                            "--table",
                            &it_arg,
                            &sql,
                        ],
                        None,
                    );
                    assert!(
                        out.status.success(),
                        "outer UNION failed (n={n}, cols={cols}, budget={budget}, sql=`{sql}`): {}",
                        String::from_utf8_lossy(&out.stderr)
                    );
                    assert_eq!(
                        out.stdout, unbounded.stdout,
                        "outer UNION order/content mismatch (n={n}, cols={cols}, budget={budget}, sql=`{sql}`)"
                    );
                }
            }
        }
    }
}

/// P1: Chained sorted `UNION ALL` branches drop each exhausted branch (closing it and releasing
/// retained sort buffers / `RunMerge` memory) before lazily opening the next branch, avoiding
/// cross-branch budget exhaustion on both the row (`SELECT *`) and batch (`SELECT x, y`) pipelines
/// while preserving exact row count, order, and content.
#[test]
fn chained_sorted_union_all_releases_exhausted_branches_under_budget() {
    let dir = tempdir().unwrap();
    let it_path = dir.path().join("it.jsonl");
    let it_arg = format!("it:jsonl={}", it_path.display());

    for (n, cols, branches, budgets) in [
        (
            700usize,
            "*",
            5usize,
            &["128KiB", "160KiB", "191KiB", "192KiB", "193KiB", "224KiB"][..],
        ),
        (800usize, "*", 7usize, &["255KiB", "256KiB", "257KiB", "320KiB"][..]),
        (
            600usize,
            "x, y",
            7usize,
            &["128KiB", "160KiB", "192KiB", "224KiB", "256KiB"][..],
        ),
    ] {
        let mut buf = String::with_capacity(n * 20);
        for i in 0..n {
            buf.push_str(&format!("{{\"x\":{i},\"y\":{}}}\n", 2 * i));
        }
        fs::write(&it_path, buf.as_bytes()).unwrap();

        let branch = format!("(select {cols} from it order by x desc)");
        let sql = vec![branch; branches].join(" union all ");
        let unbounded = run_cli(
            &[
                "query",
                "--output",
                "ndjson",
                "--threads",
                "1",
                "--table",
                &it_arg,
                &sql,
            ],
            None,
        );
        assert!(unbounded.status.success(), "unbounded `{sql}` failed");
        assert_eq!(unbounded.stdout.iter().filter(|&&b| b == b'\n').count(), n * branches);

        for budget in budgets {
            let out = run_cli(
                &[
                    "query",
                    "--output",
                    "ndjson",
                    "--threads",
                    "1",
                    "--max-memory",
                    budget,
                    "--table",
                    &it_arg,
                    &sql,
                ],
                None,
            );
            assert!(
                out.status.success(),
                "chained sorted UNION ALL failed (n={n}, cols={cols}, branches={branches}, budget={budget}): {}",
                String::from_utf8_lossy(&out.stderr)
            );
            assert_eq!(
                out.stdout, unbounded.stdout,
                "chained sorted UNION ALL content/order mismatch (n={n}, cols={cols}, branches={branches}, budget={budget})"
            );
        }
    }
}

/// When demand-driven `SpilledStreaming` (spilled `INTERSECT`/`EXCEPT` under `LIMIT` on `stdin`)
/// exceeds its bounded `consumed` map budget, folding consumed keys back into the right spill
/// segments and falling back to full partitioned `run_spilled` must match the unbounded oracle.
#[test]
fn spilled_streaming_setop_consumed_overflow_fallback_matches_oracle() {
    let dir = tempdir().unwrap();
    let left_path = dir.path().join("left.jsonl");
    let right_path = dir.path().join("right.jsonl");
    let mut left = String::new();
    let mut right = String::new();
    let pad = "p".repeat(24);
    for i in 0..2_000 {
        left.push_str(&format!("{{\"id\":{},\"p\":\"{pad}\"}}\n", i % 1_700));
    }
    for i in 0..2_000 {
        right.push_str(&format!("{{\"id\":{},\"p\":\"{pad}\"}}\n", (i * 3) % 2_400));
    }
    fs::write(&left_path, &left).unwrap();
    fs::write(&right_path, &right).unwrap();
    let left_arg = format!("l:jsonl={}", left_path.display());
    let right_arg = format!("r:jsonl={}", right_path.display());

    for op in ["INTERSECT", "INTERSECT ALL", "EXCEPT", "EXCEPT ALL"] {
        let sql = format!("SELECT id, p FROM l {op} SELECT id, p FROM r LIMIT 1200");
        let oracle = run_cli(
            &[
                "query",
                "--output",
                "ndjson",
                "--threads",
                "1",
                "--table",
                &left_arg,
                "--table",
                &right_arg,
                &sql,
            ],
            None,
        );
        assert!(
            oracle.status.success(),
            "oracle `{sql}` failed: {}",
            String::from_utf8_lossy(&oracle.stderr)
        );
        let spilled = run_cli(
            &[
                "query",
                "--output",
                "ndjson",
                "--threads",
                "1",
                "--max-memory",
                "256KiB",
                "--table",
                "l:jsonl=stdin",
                "--table",
                &right_arg,
                &sql,
            ],
            Some(left.as_bytes()),
        );
        assert!(
            spilled.status.success(),
            "spilled streaming `{sql}` failed: {}",
            String::from_utf8_lossy(&spilled.stderr)
        );
        assert_eq!(
            spilled.stdout, oracle.stdout,
            "spilled streaming overflow diverged from oracle for `{sql}`"
        );
    }
}

/// CSV (with and without `--header`) and table output over heterogeneous / reordered / empty-left
/// `UNION ALL` streams must align columns identically to row execution instead of streaming raw
/// ragged batches against the left branch's header.
#[test]
fn heterogeneous_union_csv_and_table_align_columns_with_and_without_header() {
    let dir = tempdir().unwrap();
    let it = dir.path().join("it.jsonl");
    let raw = b"{\"id\":1,\"x\":3}\n{\"id\":2,\"x\":1}\n";
    fs::write(&it, raw).unwrap();
    let it_arg = format!("it:jsonl={}", it.display());

    let cases = [
        (
            "select * from (select id from it) t union all select x, id from it",
            "id,x\n1,\n2,\n1,3\n2,1\n",
            "1,\n2,\n1,3\n2,1\n",
        ),
        (
            "select * from (select id from it where false) t union all select x, id from it",
            "x,id\n3,1\n1,2\n",
            "3,1\n1,2\n",
        ),
        (
            "select * from (select id, x from it) t union all select x, id from it",
            "id,x\n1,3\n2,1\n3,1\n1,2\n",
            "1,3\n2,1\n3,1\n1,2\n",
        ),
        (
            "select id from it union all select id from it",
            "id\n1\n2\n1\n2\n",
            "1\n2\n1\n2\n",
        ),
    ];

    for (sql, want_header, want_no_header) in cases {
        for (with_header, expected) in [(true, want_header), (false, want_no_header)] {
            let mut args = vec!["query", "--output", "csv", "--threads", "1"];
            if with_header {
                args.push("--header");
            }
            args.extend(["--table", &it_arg, sql]);
            let out = run_cli(&args, None);
            assert!(
                out.status.success(),
                "csv (header={with_header}) failed for `{sql}`: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            assert_eq!(
                String::from_utf8(out.stdout.clone()).unwrap(),
                expected,
                "csv (header={with_header}) mismatch for `{sql}`"
            );
            let mut row_args = vec!["query", "--output", "csv", "--threads", "1"];
            if with_header {
                row_args.push("--header");
            }
            row_args.extend(["--table", "it:jsonl=stdin", sql]);
            let row_csv = run_cli(&row_args, Some(raw));
            assert!(row_csv.status.success());
            assert_eq!(
                out.stdout, row_csv.stdout,
                "csv batch vs row (header={with_header}) mismatch for `{sql}`"
            );
        }
        let batch_tbl = run_cli(
            &["query", "--output", "table", "--threads", "1", "--table", &it_arg, sql],
            None,
        );
        let row_tbl = run_cli(
            &[
                "query",
                "--output",
                "table",
                "--threads",
                "1",
                "--table",
                "it:jsonl=stdin",
                sql,
            ],
            Some(raw),
        );
        assert!(batch_tbl.status.success() && row_tbl.status.success());
        assert_eq!(batch_tbl.stdout, row_tbl.stdout, "table mismatch for `{sql}`");
    }
}
