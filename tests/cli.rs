use std::process::Command;

#[path = "../benches/helpers/queries.rs"]
mod benchmark_queries;

fn output(args: &[&str]) -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_logq")).args(args).output().unwrap();
    assert!(output.status.success());
    String::from_utf8(output.stdout).unwrap()
}

#[test]
fn version_comes_from_the_package_manifest() {
    let stdout = output(&["--version"]);
    assert!(stdout.contains(env!("CARGO_PKG_VERSION")));
}

#[test]
fn query_and_explain_fail_with_stderr_and_a_nonzero_exit_code() {
    for command in ["query", "explain"] {
        for (table, query) in [
            ("it:clf=data/structured.log", "selec * from it"),
            ("it:jsonl=data/structured.log", "select * from unknown"),
            ("invalid", "select * from it"),
        ] {
            let result = Command::new(env!("CARGO_BIN_EXE_logq"))
                .args([command, "--table", table, query])
                .output()
                .unwrap();
            assert!(!result.status.success(), "{command}: {table}: {query}");
            assert!(result.stdout.is_empty(), "diagnostics polluted stdout: {result:?}");
            assert!(!result.stderr.is_empty(), "missing diagnostic: {result:?}");
        }
    }
}

#[test]
fn execution_sort_benchmark_executes_the_fixture_rows() {
    let stdout = output(&[
        "query",
        "--output",
        "csv",
        "--table",
        "elb:elb=data/AWSELB.log",
        benchmark_queries::EXEC_E3,
    ]);
    assert_eq!(stdout.lines().count(), 538);
    assert!(stdout.lines().all(|line| line.ends_with(",200")));
    assert!(stdout.lines().zip(stdout.lines().skip(1)).all(|(a, b)| a <= b));
}

#[cfg(feature = "bench-internals")]
#[test]
fn parser_benchmarks_require_complete_successful_queries() {
    for query in [
        benchmark_queries::PARSE_L1,
        benchmark_queries::PARSE_L2,
        benchmark_queries::PARSE_L3,
        benchmark_queries::PARSE_L4,
        benchmark_queries::PARSE_L5,
        benchmark_queries::PARSE_L6,
    ] {
        assert!(logq::bench_internals::parse_query(query), "invalid benchmark: {query}");
    }
    assert!(!logq::bench_internals::parse_query("SELECT a FROM t WHERE"));
    assert!(!logq::bench_internals::parse_query("SELECT a FROM t ORDER BY a BOGUS"));
    assert!(logq::bench_internals::parse_query("SELECT a FROM t ORDER BY a"));
}

#[test]
fn query_help_preserves_public_options() {
    let stdout = output(&["query", "--help"]);
    assert!(stdout.contains("--output"));
    assert!(stdout.contains("--header"));
    assert!(stdout.contains("--table"));
    assert!(stdout.contains("--threads"));
    assert!(stdout.contains("--max-memory"));
    assert!(stdout.contains("--format-file"));
}

#[test]
fn explain_help_preserves_table_option() {
    let stdout = output(&["explain", "--help"]);
    assert!(stdout.contains("--table"));
    assert!(stdout.contains("--format-file"));
    assert!(stdout.contains("--threads"));
    assert!(stdout.contains("--max-memory"));
    assert!(stdout.contains("--analyze"));
}

#[test]
fn explain_validates_the_same_memory_option_as_query() {
    for command in ["query", "explain"] {
        let result = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                command,
                "--table",
                "it:jsonl=data/structured.log",
                "--max-memory",
                "invalid",
                "select count(*) from it",
            ])
            .output()
            .unwrap();
        assert!(!result.status.success());
        assert!(result.stdout.is_empty());
        assert!(String::from_utf8_lossy(&result.stderr).contains("memory"));
    }
}

#[test]
fn explain_reports_batch_pipeline() {
    let stdout = output(&[
        "explain",
        "select elb_status_code from it where sent_bytes > 0",
        "--table",
        "it:elb=data/AWSELB.log",
    ]);
    assert!(stdout.contains("Execution pipeline: batch"), "{stdout}");
}

#[test]
fn explain_reports_batch_for_bound_function_projection() {
    let stdout = output(&[
        "explain",
        "select upper(status) from it",
        "--table",
        "it:jsonl=input.jsonl",
    ]);
    assert!(stdout.contains("Execution pipeline: batch"), "{stdout}");
}

/// A scalar subquery is evaluated once before the outer query and replaced by its value, so a
/// projection that holds one runs in batches.
#[test]
fn explain_runs_scalar_subquery_projections_in_batches() {
    let stdout = output(&[
        "explain",
        "select x, (select count(*) from it) as total from it",
        "--table",
        "it:jsonl=input.jsonl",
    ]);
    assert!(stdout.contains("Execution pipeline: batch"), "{stdout}");
}

#[test]
fn explain_names_dynamic_source_row_fallback() {
    // A JSONL scan needs to know which root fields a query reads; a wildcard path hides them.
    let stdout = output(&[
        "explain",
        "select count(*) as n from it where a[*].b = 1",
        "--table",
        "it:jsonl=data/structured.log",
    ]);
    assert!(stdout.contains("Execution pipeline: row"), "{stdout}");
    assert!(
        stdout.contains("Batch fallback: DataSource (dynamic format `jsonl`)"),
        "{stdout}"
    );
}

#[test]
fn explain_reports_batch_for_regex_format_files() {
    // The captures of a regex format are known: its files are scanned in batches.
    for query in ["select a from it", "select count(*) as n from it where a[*].b = 1"] {
        let stdout = output(&["explain", query, "--table", "it:clf=data/structured.log"]);
        assert!(stdout.contains("Execution pipeline: batch"), "{query}: {stdout}");
    }
}

#[test]
fn explain_reports_batch_for_projected_json() {
    let stdout = output(&["explain", "select a from it", "--table", "it:jsonl=data/structured.log"]);
    assert!(stdout.contains("Execution pipeline: batch"), "{stdout}");
}

#[test]
fn max_memory_stops_materializing_queries_cleanly() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("unique.jsonl");
    let rows: String = (0..200)
        .map(|value| format!("{{\"x\":\"value-{value:04}-{}\"}}\n", "x".repeat(64)))
        .collect();
    std::fs::write(&path, rows).unwrap();
    let table = format!("it:jsonl={}", path.display());

    for query in [
        "select x from it order by x asc",
        "select x from it order by x asc limit 200",
        "select x, count(*) as n from it group by x",
        "select distinct x from it",
    ] {
        let result = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query",
                query,
                "--table",
                &table,
                "--output",
                "ndjson",
                "--max-memory",
                "1KiB",
            ])
            .output()
            .unwrap();
        let combined = format!(
            "{}{}",
            String::from_utf8_lossy(&result.stdout),
            String::from_utf8_lossy(&result.stderr)
        );
        assert!(!result.status.success(), "memory ceiling must fail: {query}");
        assert!(String::from_utf8_lossy(&result.stderr).contains("query exceeded memory budget"));
        assert!(
            combined.contains("query exceeded memory budget (--max-memory)"),
            "query: {query}\noutput: {combined}"
        );
    }

    // Each operator stays below this ceiling on its own. The composed query
    // must still fail when DISTINCT and ORDER BY retain more than the shared
    // query budget in aggregate.
    let result = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "select distinct x from it order by x asc",
            "--table",
            &table,
            "--output",
            "ndjson",
            "--max-memory",
            "60KiB",
        ])
        .output()
        .unwrap();
    let combined = format!(
        "{}{}",
        String::from_utf8_lossy(&result.stdout),
        String::from_utf8_lossy(&result.stderr)
    );
    assert!(!result.status.success(), "shared memory ceiling must fail");
    assert!(String::from_utf8_lossy(&result.stderr).contains("query exceeded memory budget"));
    assert!(
        combined.contains("query exceeded memory budget (--max-memory)"),
        "composed query did not share its budget: {combined}"
    );
}

#[test]
fn explain_renders_readable_indented_tree_without_raw_debug_noise() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sample.jsonl");
    std::fs::write(&path, "{\"k\":\"a\",\"v\":1}\n").unwrap();
    let table = format!("it:jsonl={}", path.display());
    let out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "explain",
            "--table",
            &table,
            "select k, count(*) as c from it where v > 0 group by k order by c desc limit 5",
        ])
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert!(stdout.contains("Query Plan:\nLimit(5)\n"), "{stdout}");
    assert!(stdout.contains("└─ OrderBy(c DESC)"), "{stdout}");
    assert!(stdout.contains("GroupBy(keys=[k], aggs=[count(*) AS c])"), "{stdout}");
    assert!(stdout.contains("Filter(v > 0)"), "{stdout}");
    assert!(stdout.contains("DataSource(it:jsonl="), "{stdout}");
    assert!(
        !stdout.contains("PathExpr {") && !stdout.contains("AttrName("),
        "raw Rust Debug leaked into explain output:\n{stdout}"
    );
}

#[test]
fn explain_handles_broken_pipe_without_panic() {
    use std::io::Read;
    use std::process::Stdio;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sample.jsonl");
    std::fs::write(&path, "{\"k\":\"a\",\"v\":1}\n").unwrap();
    let table = format!("it:jsonl={}", path.display());

    for args in [
        vec!["explain", "--table", &table, "select k, v from it"],
        vec!["explain", "--analyze", "--table", &table, "select k, v from it"],
    ] {
        let mut child = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args(&args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut out = child.stdout.take().unwrap();
        let mut byte = [0u8; 1];
        let _ = out.read(&mut byte);
        drop(out);
        let result = child.wait_with_output().unwrap();
        assert!(
            result.status.success(),
            "`{args:?}` failed on BrokenPipe: {:?}",
            String::from_utf8_lossy(&result.stderr)
        );
        assert!(
            !String::from_utf8_lossy(&result.stderr).contains("panicked"),
            "`{args:?}` panicked on BrokenPipe"
        );
    }
}

#[test]
fn schema_supports_clf_combined_and_custom_format_file() {
    let list_out = output(&["schema"]);
    assert!(list_out.contains("clf"), "{list_out}");
    assert!(list_out.contains("combined"), "{list_out}");

    let clf = output(&["schema", "clf"]);
    assert!(clf.contains("remote_addr") && clf.contains("status"), "{clf}");

    let combined = output(&["schema", "combined"]);
    assert!(
        combined.contains("remote_addr") && combined.contains("user_agent"),
        "{combined}"
    );

    let dir = tempfile::tempdir().unwrap();
    let fmt = dir.path().join("custom.toml");
    std::fs::write(
        &fmt,
        "pattern = '^(?P<level>\\w+) (?P<code>\\d+)$'\n[types]\ncode = 'int'\n",
    )
    .unwrap();
    let custom = output(&["schema", "regex", "--format-file", fmt.to_str().unwrap()]);
    assert!(
        custom.contains("level") && custom.contains("code") && custom.contains("Int64"),
        "{custom}"
    );
}

#[test]
fn schema_s3_and_squid_report_typed_columns_and_preserve_s3_refererr() {
    let parse_schema_table = |text: &str| -> std::collections::HashMap<String, String> {
        text.lines()
            .filter_map(|line| {
                let cells: Vec<&str> = line.split('|').map(str::trim).filter(|s| !s.is_empty()).collect();
                (cells.len() == 2).then(|| (cells[0].to_string(), cells[1].to_string()))
            })
            .collect()
    };

    let s3 = output(&["schema", "s3"]);
    let s3_fields = parse_schema_table(&s3);
    assert_eq!(s3_fields.get("time").map(String::as_str), Some("DateTime"), "{s3}");
    assert_eq!(
        s3_fields.get("http_status").map(String::as_str),
        Some("Integral"),
        "{s3}"
    );
    assert_eq!(
        s3_fields.get("bytes_sent").map(String::as_str),
        Some("Integral"),
        "{s3}"
    );
    assert_eq!(
        s3_fields.get("object_size").map(String::as_str),
        Some("Integral"),
        "{s3}"
    );
    assert_eq!(
        s3_fields.get("total_time").map(String::as_str),
        Some("Integral"),
        "{s3}"
    );
    assert_eq!(
        s3_fields.get("turn_around_time").map(String::as_str),
        Some("Integral"),
        "{s3}"
    );
    assert_eq!(s3_fields.get("refererr").map(String::as_str), Some("String"), "{s3}");

    let squid = output(&["schema", "squid"]);
    let squid_fields = parse_schema_table(&squid);
    assert_eq!(
        squid_fields.get("timestamp").map(String::as_str),
        Some("DateTime"),
        "{squid}"
    );
    assert_eq!(
        squid_fields.get("elapsed").map(String::as_str),
        Some("Integral"),
        "{squid}"
    );
    assert_eq!(
        squid_fields.get("bytes").map(String::as_str),
        Some("Integral"),
        "{squid}"
    );
    assert_eq!(
        squid_fields.get("method").map(String::as_str),
        Some("String"),
        "{squid}"
    );
}
