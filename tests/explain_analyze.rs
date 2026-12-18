//! `explain --analyze` runs the query and prints the operators that ran, so tests can assert
//! which pipeline a query takes (parallel, batch, row) instead of only its answer.

use std::io::Write;
use std::process::{Command, Stdio};

fn explain_analyze(tables: &[(&str, &str)], sql: &str, threads: usize, stdin: Option<&str>) -> String {
    let mut command = Command::new(env!("CARGO_BIN_EXE_logq"));
    command.args(["explain", "--analyze", "--threads", &threads.to_string()]);
    for (name, spec) in tables {
        command.args(["--table", &format!("{name}:{spec}")]);
    }
    command.arg(sql);
    command.stdin(if stdin.is_some() { Stdio::piped() } else { Stdio::null() });
    command.stdout(Stdio::piped()).stderr(Stdio::piped());
    let mut child = command.spawn().unwrap();
    if let Some(input) = stdin {
        child.stdin.take().unwrap().write_all(input.as_bytes()).unwrap();
    }
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "`{sql}` failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

/// A JSONL file of at least 16 MiB, the size from which a plain file is scanned in parallel.
fn large_jsonl(dir: &std::path::Path) -> std::path::PathBuf {
    let path = dir.join("large.jsonl");
    let mut file = std::io::BufWriter::new(std::fs::File::create(&path).unwrap());
    let padding = "p".repeat(120);
    for i in 0..120_000 {
        writeln!(file, r#"{{"k":{},"s":"{}","pad":"{padding}"}}"#, i % 7, i % 3).unwrap();
    }
    file.flush().unwrap();
    drop(file);
    assert!(std::fs::metadata(&path).unwrap().len() >= 16 * 1024 * 1024);
    path
}

#[test]
fn analyze_shows_the_parallel_aggregate_and_its_source() {
    let dir = tempfile::tempdir().unwrap();
    let path = large_jsonl(dir.path());
    let spec = format!("jsonl={}", path.display());
    let sql = "select k, count(*) as n from it where s = '1' group by k";

    let parallel = explain_analyze(&[("it", &spec)], sql, 4, None);
    assert!(
        parallel.contains("MorselAggregateStream [source FileJson, 4 workers, stages [Filter"),
        "{parallel}"
    );
    assert!(parallel.contains("Rows: 7"), "{parallel}");

    let sequential = explain_analyze(&[("it", &spec)], sql, 1, None);
    assert!(sequential.contains("batch BatchGroupByOperator"), "{sequential}");
    assert!(!sequential.contains("Morsel"), "{sequential}");
    assert!(sequential.contains("Rows: 7"), "{sequential}");
}

#[test]
fn analyze_shows_scalar_subqueries_running_in_batches_and_stdin_on_rows() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.jsonl");
    std::fs::write(&path, "{\"v\":1}\n{\"v\":2}\n{\"v\":3}\n").unwrap();
    let spec = format!("jsonl={}", path.display());

    // The subquery is evaluated once, before the outer query, which then runs in batches.
    let output = explain_analyze(
        &[("it", &spec)],
        "select v, (select max(v) from it) as x from it",
        1,
        None,
    );
    let first = output
        .lines()
        .find(|line| line.starts_with("batch") || line.starts_with("row"));
    assert!(first.is_some_and(|line| line.starts_with("batch")), "{output}");
    assert!(output.contains("Rows: 3"), "{output}");

    // Standard input is read by the row reader.
    let output = explain_analyze(
        &[("it", "jsonl=stdin")],
        "select v from it where v > 1",
        1,
        Some("{\"v\":1}\n{\"v\":2}\n"),
    );
    assert!(output.contains("row "), "{output}");
    assert!(output.contains("Rows: 1"), "{output}");
}

#[test]
fn plain_explain_predicts_batch_for_scalar_subqueries() {
    let output = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "explain",
            "--table",
            "it:jsonl=input.jsonl",
            "select x, (select count(*) from it) as total from it",
        ])
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("Execution pipeline: batch"), "{stdout}");
}

/// `COUNT(DISTINCT x)` runs as a parallel grouping on `(keys, x)` with no aggregate, and the
/// distinct pairs are counted per group where the grouping merges them, partition by
/// partition, instead of one distinct-value set per group merged on one thread, or a second
/// grouping over every pair on one thread.
#[test]
fn analyze_shows_count_distinct_counted_in_the_parallel_grouping() {
    let dir = tempfile::tempdir().unwrap();
    let path = large_jsonl(dir.path());
    let spec = format!("jsonl={}", path.display());

    let output = explain_analyze(&[("it", &spec)], "select count(distinct s) as n from it", 4, None);
    assert!(
        output.contains(
            "MorselAggregateStream [source FileJson, 4 workers, stages [SimpleProject], 1 keys, aggregates [], \
             distinct counts by 0 keys]"
        ),
        "{output}"
    );
    assert!(!output.contains("BatchGroupByOperator"), "{output}");
    assert!(output.contains("Rows: 1"), "{output}");

    let output = explain_analyze(
        &[("it", &spec)],
        "select k, count(distinct s) as n from it group by k",
        4,
        None,
    );
    assert!(
        output.contains("2 keys, aggregates [], distinct counts by 1 keys]"),
        "{output}"
    );
    assert!(!output.contains("BatchGroupByOperator"), "{output}");
    assert!(output.contains("Rows: 7"), "{output}");

    // One thread keeps the two groupings.
    let output = explain_analyze(
        &[("it", &spec)],
        "select k, count(distinct s) as n from it group by k",
        1,
        None,
    );
    assert!(output.contains("BatchGroupByOperator"), "{output}");
    assert!(output.contains("Rows: 7"), "{output}");
}

/// `PERCENTILE_DISC` aggregates in the parallel workers (its states concatenate in task order,
/// the sequential value list) and answers exactly as on one thread.
#[test]
fn analyze_shows_percentile_disc_aggregating_in_parallel() {
    let dir = tempfile::tempdir().unwrap();
    let path = large_jsonl(dir.path());
    let spec = format!("jsonl={}", path.display());
    for sql in [
        "select percentile_disc(0.9) within group (order by k desc) as p from it",
        "select s, percentile_disc(0.5) within group (order by k) as p from it group by s",
    ] {
        let parallel = explain_analyze(&[("it", &spec)], sql, 4, None);
        assert!(parallel.contains("MorselAggregateStream"), "{parallel}");
        assert!(parallel.contains("PercentileDisc"), "{parallel}");
        let answers = |threads: usize| {
            let output = Command::new(env!("CARGO_BIN_EXE_logq"))
                .args(["query", "--output", "csv", "--threads", &threads.to_string()])
                .args(["--table", &format!("it:{spec}"), sql])
                .output()
                .unwrap();
            assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
            output.stdout
        };
        assert_eq!(answers(4), answers(1), "{sql}");
    }
}

/// `APPROX_COUNT_DISTINCT` aggregates in the parallel workers: its HyperLogLog sketches hash
/// with a fixed key and merge register by register, which gives the registers one sketch over
/// every value would have, so the estimate equals the one-thread estimate.
#[test]
fn analyze_shows_approx_count_distinct_aggregating_in_parallel() {
    let dir = tempfile::tempdir().unwrap();
    let path = large_jsonl(dir.path());
    let spec = format!("jsonl={}", path.display());
    for sql in [
        "select approx_count_distinct(pad) as a, approx_count_distinct(k) as b from it",
        "select s, approx_count_distinct(k) as a from it group by s",
    ] {
        let parallel = explain_analyze(&[("it", &spec)], sql, 4, None);
        assert!(parallel.contains("MorselAggregateStream"), "{parallel}");
        assert!(parallel.contains("ApproxCountDistinct"), "{parallel}");
        let answers = |threads: usize| {
            let output = Command::new(env!("CARGO_BIN_EXE_logq"))
                .args(["query", "--output", "csv", "--threads", &threads.to_string()])
                .args(["--table", &format!("it:{spec}"), sql])
                .output()
                .unwrap();
            assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
            output.stdout
        };
        assert_eq!(answers(4), answers(1), "{sql}");
    }
}

/// `ORDER BY … LIMIT k` over a chunked source (plain CSV, `.gz`, `.zst`) keeps one bounded heap
/// per scan worker across all of its chunks, comparing typed sort keys in place, instead of a
/// fresh heap per chunk whose first `k` rows all become candidates; one heap merges the
/// workers' candidates by their `(chunk, row)` positions.
#[test]
fn analyze_shows_top_n_keeping_one_heap_per_worker_over_chunks() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.csv");
    let mut file = std::io::BufWriter::new(std::fs::File::create(&path).unwrap());
    writeln!(file, "k,v,pad").unwrap();
    for i in 0..60_000 {
        writeln!(file, "{},{},{}", i % 7, (i * 7_919) % 10_007, "p".repeat(30)).unwrap();
    }
    file.flush().unwrap();
    drop(file);
    let spec = format!("csv={}", path.display());
    let sql = "select k, v from it order by v desc, k asc limit 10";

    let parallel = explain_analyze(&[("it", &spec)], sql, 4, None);
    assert!(
        parallel.contains("MorselTopNStream [source ChunkedStream, 3 workers, stages [SimpleProject], top-N 10"),
        "{parallel}"
    );
    assert!(!parallel.contains("TopN(10)"), "no per-chunk heap: {parallel}");
    assert!(parallel.contains("Rows: 10"), "{parallel}");
    let answers = |threads: usize| {
        let output = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args(["query", "--output", "csv", "--threads", &threads.to_string()])
            .args(["--table", &format!("it:{spec}"), sql])
            .output()
            .unwrap();
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        output.stdout
    };
    assert_eq!(answers(4), answers(1), "{sql}");
}

/// `ORDER BY` an input column outside the SELECT list projects it as a hidden column of the
/// parallel scan, so `LIMIT` keeps the per-worker top-N heaps and a full sort keeps the parallel
/// scan; one projection above drops the column. The answers equal those of the query that
/// selects the sort column, without it.
#[test]
fn analyze_shows_hidden_sort_columns_keeping_the_parallel_sort() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("large.jsonl");
    let mut file = std::io::BufWriter::new(std::fs::File::create(&path).unwrap());
    let padding = "p".repeat(120);
    for i in 0..120_000u64 {
        writeln!(
            file,
            r#"{{"k":{},"v":{},"n":{{"x":{}}},"pad":"{padding}"}}"#,
            i % 7,
            (i * 7_919) % 10_007,
            (i * 104_729) % 100_003
        )
        .unwrap();
    }
    file.flush().unwrap();
    drop(file);
    let spec = format!("jsonl={}", path.display());
    let answers = |sql: &str, threads: usize| -> Vec<serde_json::Value> {
        let output = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args(["query", "--output", "json", "--threads", &threads.to_string()])
            .args(["--table", &format!("it:{spec}"), sql])
            .output()
            .unwrap();
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        serde_json::from_slice(&output.stdout).unwrap()
    };
    let without = |rows: Vec<serde_json::Value>, column: &str| -> Vec<serde_json::Value> {
        rows.into_iter()
            .map(|mut row| {
                row.as_object_mut().unwrap().remove(column).unwrap();
                row
            })
            .collect()
    };
    for (sql, stage, explicit, column) in [
        (
            "select k from it order by v desc, k limit 5",
            "MorselTopNStream [source FileJson, 4 workers, stages [SimpleProject], top-N 5]",
            "select k, v from it order by v desc, k limit 5",
            "v",
        ),
        (
            "select k from it order by n.x desc limit 3 offset 2",
            "MorselTopNStream [source FileJson, 4 workers, stages [SimpleProject], top-N 5]",
            "select k, n.x as h from it order by h desc limit 3 offset 2",
            "h",
        ),
        (
            "select k, v as w from it order by n.x, v",
            "MorselStreamingStream [source FileJson, 4 workers",
            "select k, v as w, n.x as h from it order by h, w",
            "h",
        ),
    ] {
        let output = explain_analyze(&[("it", &spec)], sql, 4, None);
        assert!(output.contains(stage), "{output}");
        let expected = without(answers(explicit, 1), column);
        assert_eq!(answers(sql, 4), expected, "{sql}");
        assert_eq!(answers(sql, 1), expected, "{sql}");
    }
}

#[test]
fn analyze_shows_star_record_stream_sort_and_scan_children_in_union_all() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("it.jsonl");
    std::fs::write(&path, "{\"x\":0,\"y\":0}\n{\"x\":1,\"y\":2}\n").unwrap();
    let spec = format!("jsonl={}", path.display());

    for cols in ["*", "x, y"] {
        for (suffix, marker, expected_rows) in [
            ("", "BatchOrderByOperator [full sort]", "Rows: 4"),
            (" limit 1", "BatchOrderByOperator [top-N 1]", "Rows: 2"),
        ] {
            let branch = format!("(select {cols} from it order by x desc{suffix})");
            let sql = format!("{branch} union all {branch}");
            let output = explain_analyze(&[("it", &spec)], &sql, 1, None);
            assert_eq!(output.matches(marker).count(), 2, "{sql}:\n{output}");
            assert_eq!(output.matches("JsonBatchScanOperator").count(), 2, "{sql}:\n{output}");
            if cols == "*" {
                assert_eq!(output.matches("StarRecordStream").count(), 2, "{sql}:\n{output}");
            }
            assert!(output.contains(expected_rows), "{sql}:\n{output}");
        }
    }
}

#[test]
fn analyze_shows_lazy_union_branches_inside_batch_set_filter() {
    let dir = tempfile::tempdir().unwrap();
    let it_path = dir.path().join("it.jsonl");
    let b_path = dir.path().join("b.jsonl");
    std::fs::write(&it_path, "{\"id\":2}\n{\"id\":1}\n").unwrap();
    std::fs::write(&b_path, "{\"id\":2}\n").unwrap();
    let it_spec = format!("jsonl={}", it_path.display());
    let b_spec = format!("jsonl={}", b_path.display());

    for sql in [
        "select id from it intersect (select id from b union all select id from it)",
        "(select id from b union all select id from it) intersect select id from it",
        "select id from it except (select id from b union all select id from b)",
        "(select id from it union all select id from b) except select id from b",
    ] {
        let output = explain_analyze(&[("it", &it_spec), ("b", &b_spec)], sql, 1, None);
        assert!(output.contains("BatchSetFilterOperator"), "{sql}:\n{output}");
        assert_eq!(output.matches("JsonBatchScanOperator").count(), 3, "{sql}:\n{output}");
    }
}

#[test]
fn analyze_shows_both_sides_of_joins_including_lazy_unions_bucket_and_grace() {
    let dir = tempfile::tempdir().unwrap();
    let it_path = dir.path().join("it.jsonl");
    let b_path = dir.path().join("b.jsonl");
    std::fs::write(&it_path, "{\"id\":2}\n{\"id\":1}\n").unwrap();
    std::fs::write(&b_path, "{\"id\":1}\n{\"id\":3}\n").unwrap();
    let it_spec = format!("jsonl={}", it_path.display());
    let b_spec = format!("jsonl={}", b_path.display());

    let run_with_env = |sql: &str, envs: &[(&str, &str)]| -> String {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
        cmd.args([
            "explain",
            "--analyze",
            "--threads",
            "1",
            "--table",
            &format!("it:{it_spec}"),
            "--table",
            &format!("b:{b_spec}"),
            sql,
        ]);
        for &(k, v) in envs {
            cmd.env(k, v);
        }
        let out = cmd.output().unwrap();
        assert!(
            out.status.success(),
            "`{sql}` failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap()
    };

    // In-memory batch hash join (right-built and left-built BucketJoin).
    for (envs, marker) in [
        (&[][..], "BatchHashJoinOperator"),
        (&[("LOGQ_JOIN_BUILD", "left")][..], "TableReplayStream"),
    ] {
        let out = run_with_env("select it.id from it join b on it.id = b.id", envs);
        assert!(out.contains(marker), "{envs:?}:\n{out}");
        assert_eq!(out.matches("JsonBatchScanOperator").count(), 2, "{envs:?}:\n{out}");
    }

    // In-memory batch hash join with a lazily opened UNION ALL right branch.
    let out = run_with_env(
        "select it.id from it join (select id from b union all select id from it) u on it.id = u.id",
        &[],
    );
    assert!(out.contains("BatchHashJoinOperator"), "{out}");
    assert_eq!(out.matches("JsonBatchScanOperator").count(), 3, "{out}");

    // Grace hash join with lazy UNION ALL on left and right sides.
    for sql in [
        "select it.id from it join (select id from b union all select id from it) u on it.id = u.id",
        "select u.id from (select id from it union all select id from b) u join b on u.id = b.id",
    ] {
        let out = run_with_env(sql, &[("LOGQ_SPILL_JOIN_ROWS", "1")]);
        assert!(out.contains("GraceHashJoinOperator"), "{sql}:\n{out}");
        assert_eq!(out.matches("JsonBatchScanOperator").count(), 3, "{sql}:\n{out}");
    }

    // Row HashJoinStream, CrossJoinStream, and LeftJoinStream each retain both input scans.
    for (sql, marker) in [
        ("select * from it join b on it.id = b.id", "HashJoinStream"),
        ("select it.id, b.id from it cross join b", "CrossJoinStream"),
        (
            "select it.id, b.id from it left join b on it.id < b.id",
            "LeftJoinStream",
        ),
    ] {
        let out = run_with_env(sql, &[]);
        assert!(out.contains(marker), "{sql}:\n{out}");
        assert_eq!(out.matches("LogFileStream").count(), 2, "{sql}:\n{out}");
    }

    // `LIMIT 0` does not fabricate an unexecuted scan.
    let out = run_with_env("select it.id, b.id from it cross join b limit 0", &[]);
    assert_eq!(out.matches("LogFileStream").count(), 0, "{out}");
    assert_eq!(out.matches("JsonBatchScanOperator").count(), 0, "{out}");
}

#[test]
fn plain_explain_matches_analyze_pipeline_for_stdin_limit_joins_and_varying_unions() {
    let dir = tempfile::tempdir().unwrap();
    let it_path = dir.path().join("it.jsonl");
    let raw = "{\"id\":1,\"x\":3}\n{\"id\":2,\"x\":1}\n";
    std::fs::write(&it_path, raw).unwrap();
    let file_spec = format!("jsonl={}", it_path.display());
    let union = "select * from (select id from it) t union all select x, id from it";

    type Case<'a> = (&'a [(&'a str, &'a str)], &'a [&'a str], &'a str, &'a str);
    let cases: &[Case<'_>] = &[
        (
            &[("it", "jsonl=stdin"), ("b", &file_spec)],
            &["--max-memory", "256KiB"],
            "select it.id from it join b on it.id = b.id limit 1",
            "row",
        ),
        (
            &[("it", "jsonl=stdin"), ("b", &file_spec)],
            &["--max-memory", "256KiB"],
            "select a.id from (select id from it) a join b on a.id = b.id limit 1",
            "row",
        ),
        (
            &[("it", &file_spec), ("b", &file_spec)],
            &["--max-memory", "256KiB"],
            "select it.id from it join b on it.id = b.id limit 1",
            "batch",
        ),
        (
            &[("it", &file_spec)],
            &[],
            &format!("select u.id from ({union}) u"),
            "row",
        ),
        (
            &[("it", &file_spec)],
            &[],
            &format!("select u.id, b.id from ({union}) u join it b on u.id = b.id"),
            "row",
        ),
        (
            &[("it", "jsonl=stdin"), ("b", &file_spec)],
            &["--max-memory", "256KiB"],
            "(select it.id from it join b on it.id = b.id limit 1) union all select id from b",
            "row",
        ),
    ];

    for &(tables, extra, sql, expected_pipeline) in cases {
        let mut explain_cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
        explain_cmd.env_remove("LOGQ_STDIN_ROW_READER");
        explain_cmd.args(["explain", "--threads", "1"]);
        explain_cmd.args(extra);
        for &(name, spec) in tables {
            explain_cmd.args(["--table", &format!("{name}:{spec}")]);
        }
        explain_cmd.arg(sql);
        let explain_out = explain_cmd.output().unwrap();
        assert!(
            explain_out.status.success(),
            "explain failed for `{sql}`: {}",
            String::from_utf8_lossy(&explain_out.stderr)
        );
        let explain_text = String::from_utf8(explain_out.stdout).unwrap();
        let predicted = explain_text
            .lines()
            .next()
            .and_then(|l| l.split_whitespace().nth(2))
            .unwrap_or("");
        assert_eq!(
            predicted, expected_pipeline,
            "explain mismatch for `{sql}`:\n{explain_text}"
        );

        let uses_stdin = tables.iter().any(|(_, spec)| *spec == "jsonl=stdin");
        let mut analyze_cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
        analyze_cmd.env_remove("LOGQ_STDIN_ROW_READER");
        analyze_cmd.args(["explain", "--analyze", "--threads", "1"]);
        analyze_cmd.args(extra);
        for &(name, spec) in tables {
            analyze_cmd.args(["--table", &format!("{name}:{spec}")]);
        }
        analyze_cmd.arg(sql);
        analyze_cmd
            .stdin(if uses_stdin { Stdio::piped() } else { Stdio::null() })
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let mut child = analyze_cmd.spawn().unwrap();
        if uses_stdin {
            child.stdin.take().unwrap().write_all(raw.as_bytes()).unwrap();
        }
        let analyze_out = child.wait_with_output().unwrap();
        assert!(
            analyze_out.status.success(),
            "explain --analyze failed for `{sql}`: {}",
            String::from_utf8_lossy(&analyze_out.stderr)
        );
        let analyze_text = String::from_utf8(analyze_out.stdout).unwrap();
        let actual = analyze_text
            .lines()
            .find_map(|l| {
                l.starts_with("row ")
                    .then_some("row")
                    .or_else(|| l.starts_with("batch ").then_some("batch"))
            })
            .unwrap_or("");
        assert_eq!(
            actual, expected_pipeline,
            "analyze mismatch for `{sql}`:\n{analyze_text}"
        );
    }
}
