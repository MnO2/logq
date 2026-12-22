use std::process::Command;

struct ErrorCase {
    name: &'static str,
    query: &'static str,
    expected: &'static str,
}

fn query_output(query: &str) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "csv",
            "--table",
            "it:jsonl=data/structured.log",
            query,
        ])
        .output()
        .unwrap()
}

fn run_query(query: &str) -> String {
    let output = query_output(query);
    assert!(!output.status.success(), "CLI unexpectedly succeeded for {query}");
    assert!(
        output.stdout.is_empty(),
        "diagnostics must not appear on stdout for {query}"
    );
    String::from_utf8(output.stderr).unwrap()
}

#[test]
fn representative_failures_have_stable_diagnostic_categories() {
    let cases = [
        ErrorCase {
            name: "misspelled_select",
            query: "selec * from it",
            expected: "error: could not parse query",
        },
        ErrorCase {
            name: "missing_projection",
            query: "select from it",
            expected: "error: could not parse query",
        },
        ErrorCase {
            name: "missing_from",
            query: "select * it",
            expected: "error: could not parse query",
        },
        ErrorCase {
            name: "unbalanced_parenthesis",
            query: "select (a from it",
            expected: "error: could not parse query",
        },
        ErrorCase {
            name: "dangling_where",
            query: "select * from it where",
            expected: "error: unexpected input",
        },
        ErrorCase {
            name: "incomplete_order_by",
            query: "select * from it order by",
            expected: "error: unexpected input",
        },
        ErrorCase {
            name: "limit_overflow",
            query: "select * from it limit 999999999999999999999",
            expected: "provide a LIMIT value between 0 and 18446744073709551615",
        },
        ErrorCase {
            name: "offset_overflow",
            query: "select * from it limit 1 offset 999999999999999999999",
            expected: "provide an OFFSET value between 0 and 18446744073709551615",
        },
        ErrorCase {
            name: "trailing_input",
            query: "select * from it limit 1 trailing",
            expected: "error: unexpected input",
        },
        ErrorCase {
            name: "unknown_table",
            query: "select * from ti",
            expected: "Unknown table 'ti'",
        },
        ErrorCase {
            name: "unknown_function",
            query: "select nonexistent_func(a) from it",
            expected: "nonexistent_func",
        },
        ErrorCase {
            name: "wrong_function_arity",
            query: "select upper(a, b) from it",
            expected: "expects 1 argument(s), got 2",
        },
        ErrorCase {
            name: "group_without_aggregate",
            query: "select a from it group by a group as g",
            expected: "no aggregate function",
        },
        ErrorCase {
            name: "group_field_mismatch",
            query: "select a, count(*) from it group by b",
            expected: "mismatch",
        },
        ErrorCase {
            name: "having_without_group",
            query: "select a from it having count(*) > 1",
            expected: "HAVING aggregates require an explicit GROUP BY or an aggregate in SELECT",
        },
        ErrorCase {
            name: "star_group_by",
            query: "select * from it group by a",
            expected: "mismatch",
        },
        ErrorCase {
            name: "invalid_arithmetic_arguments",
            query: "select 1 + \"x\" from it",
            expected: "Invalid Arguments",
        },
        ErrorCase {
            name: "invalid_cast",
            query: "select cast(\"x\" as int) from it",
            expected: "Type Mismatch",
        },
        ErrorCase {
            name: "invalid_operator",
            query: "select * from it where a === 1",
            expected: "error: unexpected input",
        },
    ];

    for case in cases {
        let output = run_query(case.query);
        assert!(
            output.contains(case.expected),
            "{}: expected {:#?} in output {:#?}",
            case.name,
            case.expected,
            output
        );
    }
}

#[test]
fn syntax_failures_show_the_query_location_and_a_likely_fix() {
    for (query, hint) in [
        ("selec * from it", "did you mean `select`?"),
        ("select * from it where", "add a boolean expression"),
        ("select * from it where a === 1", "use `=` for equality"),
        ("select (a from it", "unmatched parenthesis"),
    ] {
        let output = run_query(query);
        assert!(output.contains("--> query:1:"), "missing location in {output:#?}");
        assert!(output.contains('^'), "missing caret in {output:#?}");
        assert!(output.contains(hint), "missing hint {hint:#?} in {output:#?}");
    }
}

#[test]
fn planning_failures_point_to_the_invalid_name_and_suggest_a_fix() {
    for (query, label, hint) in [
        ("select uppre(a) from it", "unknown function", "did you mean `upper`?"),
        ("select * from itt", "unknown table", "did you mean `it`?"),
        (
            "select upper(a, b) from it",
            "invalid function arguments",
            "check the function's argument count and types",
        ),
        (
            "select a from it group by a group as g",
            "GROUP BY has no aggregate",
            "add an aggregate function",
        ),
    ] {
        let output = run_query(query);
        assert!(output.contains("--> query:1:"), "missing location in {output:#?}");
        assert!(output.contains('^'), "missing caret in {output:#?}");
        assert!(output.contains(label), "missing label {label:#?} in {output:#?}");
        assert!(output.contains(hint), "missing hint {hint:#?} in {output:#?}");
    }
}

#[test]
fn fixed_schema_columns_are_checked_without_rejecting_dynamic_jsonl_fields() {
    let output = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "csv",
            "--table",
            "it:elb=data/AWSELB.log",
            "select timestmp from it",
        ])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("unknown column `timestmp`"), "{stderr:#?}");
    assert!(stderr.contains("did you mean `timestamp`?"), "{stderr:#?}");
    assert!(stderr.contains("--> query:1:8"), "{stderr:#?}");

    let output = query_output("select field_not_present from it");
    assert!(output.status.success());
    assert!(output.stderr.is_empty());
}

#[test]
fn runtime_type_failures_point_to_the_failing_expression() {
    for (query, label, hint) in [
        (
            "select 1 + \"x\" from it",
            "invalid expression arguments",
            "check the operand and function argument types",
        ),
        (
            "select cast(\"x\" as int) from it",
            "expression type mismatch",
            "check the value and target types",
        ),
    ] {
        let output = run_query(query);
        assert!(output.contains("--> query:1:"), "missing location in {output:#?}");
        assert!(output.contains('^'), "missing caret in {output:#?}");
        assert!(output.contains(label), "missing label {label:#?} in {output:#?}");
        assert!(output.contains(hint), "missing hint {hint:#?} in {output:#?}");
    }
}

#[test]
fn aggregate_type_failures_point_to_the_aggregate() {
    for (query, location) in [
        ("select a, sum(b) as t from it group by a", "--> query:1:11"),
        ("select count(*) as n, AVG(b) as t from it", "--> query:1:23"),
    ] {
        let output = run_query(query);
        assert!(output.starts_with("error: Invalid Type\n"), "{output:#?}");
        assert!(output.contains(location), "missing {location:#?} in {output:#?}");
        assert!(
            output.contains("aggregate input is not a number"),
            "missing label in {output:#?}"
        );
        assert!(
            output.contains("SUM, AVG and approx_percentile take numeric arguments"),
            "missing hint in {output:#?}"
        );
    }
}

#[test]
fn parser_rejects_empty_order_by_unclosed_comment_and_deep_nesting_cleanly() {
    for (query, expected) in [
        ("select * from it order by ", "error: unexpected input"),
        ("select * from it order by limit 1", "error: could not parse query"),
        ("select * from it /* unclosed", "close the block comment"),
    ] {
        let output = run_query(query);
        assert!(
            output.contains(expected),
            "query `{query}`: expected {expected:#?} in {output:#?}"
        );
    }

    let deep = format!("select {}1{} from it", "(".repeat(5_000), ")".repeat(5_000));
    let output = run_query(&deep);
    assert!(
        output.contains("query nesting depth exceeded"),
        "expected depth limit diagnostic, got {output:#?}"
    );

    // Long flat binary/postfix/set-op chains must also fail cleanly with exit 1, never SIGABRT.
    let long_add = format!("select 1{} from it", " + 1".repeat(7_000));
    let long_and = format!("select a from it where a = 1{}", " and a = 1".repeat(10_000));
    let long_postfix = format!("select a{} from it", " is null".repeat(1_000));
    let long_union = format!("select a from it{}", " union all select a from it".repeat(1_000));
    for (name, query) in [
        ("7000 additions", long_add),
        ("10000 ANDs", long_and),
        ("1000 postfix IS NULL", long_postfix),
        ("1000 UNION ALL", long_union),
    ] {
        // A command line ends at 32,767 characters on Windows, too few for more than 8,192 terms.
        if cfg!(windows) && query.len() > 32_000 {
            continue;
        }
        let out = query_output(&query);
        assert_eq!(out.status.code(), Some(1), "{name} should exit 1 cleanly");
        assert!(out.stdout.is_empty(), "{name} should produce no stdout");
        let stderr = String::from_utf8(out.stderr).unwrap();
        assert!(
            stderr.contains("expression chain length exceeded"),
            "{name}: expected chain length diagnostic, got {stderr:#?}"
        );
    }
}

/// Runs a query with 1 MiB of stack for the main thread, which is what Windows gives it. macOS and
/// Linux give it 8 MiB, so a query that overflows on Windows only is not noticed there.
fn output_with_the_main_stack_of_windows(query: &str) -> std::process::Output {
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("in.jsonl");
    std::fs::write(&input, "{\"a\":1}\n").unwrap();
    let table = format!("it:jsonl={}", input.display());
    let args = ["query", "--threads", "1", "--output", "csv", "--table", &table, query];
    let logq = env!("CARGO_BIN_EXE_logq");
    let mut command = if cfg!(unix) {
        let mut shell = Command::new("/bin/sh");
        shell.args(["-c", "ulimit -s 1024 && exec \"$0\" \"$@\"", logq]);
        shell
    } else {
        Command::new(logq)
    };
    command.args(args).output().unwrap()
}

#[test]
fn queries_within_the_parser_limits_do_not_overflow_a_small_main_stack() {
    // As long and as deep as the parser accepts (`MAX_CHAIN_LENGTH`, `MAX_PARSE_DEPTH`).
    for (name, query, expected) in [
        (
            "additions",
            format!("select a{} from it", " + 1".repeat(750)),
            "751\n".to_string(),
        ),
        (
            "IS NULL",
            format!("select a{} from it", " is null".repeat(750)),
            "false\n".to_string(),
        ),
        (
            "UNION ALL",
            format!("select a from it{}", " union all select a from it".repeat(750)),
            "1\n".repeat(751),
        ),
        (
            "calls",
            format!("select {}a{} from it", "abs(".repeat(90), ")".repeat(90)),
            "1\n".to_string(),
        ),
    ] {
        let out = output_with_the_main_stack_of_windows(&query);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(0), "{name}: {stderr}");
        assert_eq!(String::from_utf8_lossy(&out.stdout), expected, "{name}");
    }

    let deep = format!("select {}1{} from it", "(".repeat(5_000), ")".repeat(5_000));
    let out = output_with_the_main_stack_of_windows(&deep);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "{stderr}");
    assert!(stderr.contains("query nesting depth exceeded"), "{stderr}");
}

#[test]
fn input_io_and_cli_errors_include_context_without_query_caret() {
    let dir = tempfile::tempdir().unwrap();

    // 1. Missing file reports the path and OS error without a bogus `--> query:1:1`.
    let missing = dir.path().join("does-not-exist.jsonl");
    let out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--table",
            &format!("it:jsonl={}", missing.display()),
            "select a from it",
        ])
        .output()
        .unwrap();
    assert!(!out.status.success());
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(stderr.contains("does-not-exist.jsonl"), "{stderr:#?}");
    assert!(!stderr.contains("--> query:1:1"), "{stderr:#?}");

    // 2. Directory passed as file reports the path and OS error without `--> query:1:1`.
    let out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--table",
            &format!("it:jsonl={}", dir.path().display()),
            "select a from it",
        ])
        .output()
        .unwrap();
    assert!(!out.status.success());
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(stderr.contains(&dir.path().display().to_string()), "{stderr:#?}");
    assert!(!stderr.contains("--> query:1:1"), "{stderr:#?}");

    // 3. Missing second shard reports the missing shard path without `--> query:1:1`.
    let good = dir.path().join("good.jsonl");
    std::fs::write(&good, "{\"a\":1}\n").unwrap();
    let missing2 = dir.path().join("missing-shard-2.jsonl");
    let out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--table",
            &format!("it:jsonl={},{}", good.display(), missing2.display()),
            "select a from it",
        ])
        .output()
        .unwrap();
    assert!(!out.status.success());
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(stderr.contains("missing-shard-2.jsonl"), "{stderr:#?}");
    assert!(!stderr.contains("--> query:1:1"), "{stderr:#?}");

    // 4. Corrupt JSON line reports filename, 1-based line number, and JSON detail without `--> query:1:1`.
    let bad_json = dir.path().join("bad.jsonl");
    std::fs::write(&bad_json, "{not valid json\n").unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--table",
            &format!("it:jsonl={}", bad_json.display()),
            "select a from it",
        ])
        .output()
        .unwrap();
    assert!(!out.status.success());
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(
        stderr.contains(&format!("Reader Error: {}:1: invalid JSON input", bad_json.display())),
        "{stderr:#?}"
    );
    assert!(!stderr.contains("--> query:1:1"), "{stderr:#?}");

    // 5. Corrupt CSV quotes report filename, 1-based line number, and CSV detail without `--> query:1:1`.
    let bad_csv = dir.path().join("bad.csv");
    std::fs::write(&bad_csv, "a,b\n\"unterminated,1\n").unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--table",
            &format!("it:csv={}", bad_csv.display()),
            "select a from it",
        ])
        .output()
        .unwrap();
    assert!(!out.status.success());
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(
        stderr.contains(&format!("Reader Error: {}:2: invalid CSV/TSV input", bad_csv.display())),
        "{stderr:#?}"
    );
    assert!(!stderr.contains("--> query:1:1"), "{stderr:#?}");

    // 6. Truncated `.gz` and `.zst` files report the filename and decompression/IO reason without `--> query:1:1`.
    let bad_gz = dir.path().join("trunc.jsonl.gz");
    // Valid 10-byte gzip header followed by truncated body.
    std::fs::write(&bad_gz, [0x1f, 0x8b, 0x08, 0x00, 0, 0, 0, 0, 0, 0, 0x03]).unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--table",
            &format!("it:jsonl={}", bad_gz.display()),
            "select a from it",
        ])
        .output()
        .unwrap();
    assert!(!out.status.success());
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(stderr.contains("Reader Error:"), "{stderr:#?}");
    assert!(stderr.contains(&bad_gz.display().to_string()), "{stderr:#?}");
    assert!(!stderr.contains("--> query:1:1"), "{stderr:#?}");

    let bad_zst = dir.path().join("trunc.jsonl.zst");
    let full_zst = zstd::stream::encode_all(b"{\"a\":1}\n{\"a\":2}\n".as_slice(), 1).unwrap();
    std::fs::write(&bad_zst, &full_zst[..full_zst.len() - 4]).unwrap();
    for threads in ["1", "4"] {
        let out = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query",
                "--threads",
                threads,
                "--table",
                &format!("it:jsonl={}", bad_zst.display()),
                "select a from it",
            ])
            .output()
            .unwrap();
        assert!(!out.status.success(), "--threads {threads}");
        let stderr = String::from_utf8(out.stderr).unwrap();
        assert!(stderr.contains(&bad_zst.display().to_string()), "{stderr:#?}");
        assert!(!stderr.contains("--> query:1:1"), "{stderr:#?}");
    }

    // 7. Invalid --table spec and invalid format name include the offending token.
    let out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args(["query", "--table", "bad_spec_no_colon", "select a from it"])
        .output()
        .unwrap();
    assert!(!out.status.success());
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(stderr.contains("'bad_spec_no_colon'"), "{stderr:#?}");
    assert!(stderr.contains("NAME:FORMAT=PATH"), "{stderr:#?}");

    let out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args(["query", "--table", "it:xml=a.xml", "select a from it"])
        .output()
        .unwrap();
    assert!(!out.status.success());
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(stderr.contains("'xml'"), "{stderr:#?}");
    assert!(stderr.contains("supported formats"), "{stderr:#?}");
}

#[test]
fn mid_file_reader_errors_include_exact_path_and_line_across_threads_and_formats() {
    let dir = tempfile::tempdir().unwrap();

    // 1. Large JSONL (>16 MiB so --threads 4 uses parallel FileRangeReader) with bad line mid-file.
    let big_json = dir.path().join("big_mid_bad.jsonl");
    let pad = "x".repeat(400);
    let mut body = String::with_capacity(17 * 1024 * 1024);
    let prefix_lines = 25_000usize;
    for i in 0..prefix_lines {
        body.push_str(&format!("{{\"id\":{i},\"pad\":\"{pad}\"}}\n"));
    }
    let expected_bad_line = prefix_lines + 1;
    body.push_str("{\"id\":broken}\n");
    for i in 0..20_000usize {
        body.push_str(&format!("{{\"id\":{i},\"pad\":\"{pad}\"}}\n"));
    }
    std::fs::write(&big_json, &body).unwrap();
    assert!(std::fs::metadata(&big_json).unwrap().len() >= 16 * 1024 * 1024);

    let expected_msg = format!(
        "Reader Error: {}:{expected_bad_line}: invalid JSON input",
        big_json.display()
    );
    for threads in ["1", "4"] {
        let out = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query",
                "--threads",
                threads,
                "--table",
                &format!("it:jsonl={}", big_json.display()),
                "select count(*) as n from it",
            ])
            .output()
            .unwrap();
        assert!(!out.status.success(), "--threads {threads}");
        let stderr = String::from_utf8(out.stderr).unwrap();
        assert!(stderr.contains(&expected_msg), "--threads {threads}: {stderr:#?}");
    }

    // 2. Fixed-format ELB with blank lines before a bad timestamp reports physical line number.
    let bad_elb = dir.path().join("bad_mid.elb");
    let good_line = "2019-06-07T18:45:33.559871Z elb 1.2.3.4:10 5.6.7.8:80 0.001 0.002 0.003 200 200 0 10 \"GET https://a/ HTTP/1.1\" \"ua\" - -";
    let bad_line = "not-a-timestamp elb 1.2.3.4:10 5.6.7.8:80 0.001 0.002 0.003 200 200 0 10 \"GET https://a/ HTTP/1.1\" \"ua\" - -";
    std::fs::write(&bad_elb, format!("\n{good_line}\n\n{bad_line}\n")).unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--table",
            &format!("it:elb={}", bad_elb.display()),
            "select timestamp from it",
        ])
        .output()
        .unwrap();
    assert!(!out.status.success());
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(
        stderr.contains(&format!(
            "Reader Error: {}:4: invalid timestamp field",
            bad_elb.display()
        )),
        "{stderr:#?}"
    );
}

#[test]
fn diagnostics_handle_nested_oom_multiline_from_comment_agg_and_cte_bomb() {
    let dir = tempfile::tempdir().unwrap();
    let a = dir.path().join("a.jsonl");
    let mut rows = String::new();
    for i in 0..2_000usize {
        rows.push_str(&format!("{{\"id\":{i},\"v\":\"v{i:06}_{}\"}}\n", "x".repeat(200)));
    }
    std::fs::write(&a, rows.as_bytes()).unwrap();
    let a_arg = format!("a:jsonl={}", a.display());

    // 1. MemoryBudgetExceeded inside a UNION ALL right-branch HashJoin must not print `--> query:1:1`.
    let out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--threads",
            "1",
            "--max-memory",
            "64KiB",
            "--table",
            &a_arg,
            "SELECT id, v FROM a UNION ALL SELECT a1.id, a2.v FROM a AS a1 INNER JOIN a AS a2 ON a1.id = a2.id",
        ])
        .output()
        .unwrap();
    assert!(!out.status.success());
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(stderr.contains("query exceeded memory budget"), "{stderr:#?}");
    assert!(!stderr.contains("--> query:1:1"), "bogus caret on OOM:\n{stderr}");

    // 2. Multiline query with FROM must not suggest adding `from <table>`.
    let stderr_multiline = run_query("SELECT a\nFROM it WHERE");
    assert!(
        !stderr_multiline.contains("add `from <table>`"),
        "bogus FROM hint on multiline query:\n{stderr_multiline}"
    );

    // 3. `aggregate_offset` must ignore `sum(` inside string literals/comments and point at `avg(`.
    let bad_avg = dir.path().join("bad_avg.jsonl");
    std::fs::write(&bad_avg, "{\"bad\":\"text\"}\n").unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--table",
            &format!("it:jsonl={}", bad_avg.display()),
            "SELECT '-- sum(x)', avg(bad) FROM it",
        ])
        .output()
        .unwrap();
    assert!(!out.status.success());
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(
        stderr.contains("query:1:21"),
        "caret should point at `avg(` (col 21), not inside string literal:\n{stderr}"
    );

    // 4. Exponential CTE expansion fails cleanly at planning time instead of OOMing.
    let mut cte_sql = String::from("WITH c0 AS (SELECT id FROM a)");
    for i in 1..=26 {
        cte_sql.push_str(&format!(
            ", c{i} AS (SELECT id FROM c{} UNION ALL SELECT id FROM c{})",
            i - 1,
            i - 1
        ));
    }
    cte_sql.push_str(" SELECT * FROM c26");
    let out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args(["explain", "--table", &a_arg, &cte_sql])
        .output()
        .unwrap();
    assert!(!out.status.success(), "exponential CTE bomb should fail cleanly");
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(stderr.contains("plan size limit"), "{stderr:#?}");
}

/// Runs `sql` over the JSONL `rows` on one thread, on the parallel scan and on the row pipeline,
/// which must report the same error, and returns it.
fn runtime_error(rows: &str, sql: &str) -> String {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rows.jsonl");
    std::fs::write(&path, rows).unwrap();
    let run = |source: &str, args: &[&str], env: (&str, &str)| {
        let stdin = std::fs::File::open(&path).unwrap();
        let output = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args(["query", "--output", "ndjson", "--table", &format!("it:jsonl={source}")])
            .args(args)
            .arg(sql)
            .env(env.0, env.1)
            .stdin(stdin)
            .output()
            .unwrap();
        assert!(!output.status.success(), "{sql} must fail");
        String::from_utf8(output.stderr).unwrap().replace(source, "SOURCE")
    };
    let file = path.display().to_string();
    let one = run(&file, &["--threads", "1"], ("LOGQ_UNUSED", "1"));
    let parallel = run(&file, &["--threads", "3"], ("LOGQ_PARALLEL_SCAN_MIN_BYTES", "1"));
    let row = run("stdin", &["--threads", "1"], ("LOGQ_STDIN_ROW_READER", "1"));
    assert_eq!(parallel, one, "{sql}: the parallel scan reports another error");
    assert_eq!(row, one, "{sql}: the row pipeline reports another error");
    one
}

/// The line under the query that carries the caret, as the text of the query it marks.
fn marked(error: &str, sql: &str) -> String {
    let caret = error.lines().find(|line| line.contains('^')).expect("a caret");
    let source = error.lines().find(|line| line.contains(sql)).expect("the query");
    let column = caret.chars().position(|c| c == '^').unwrap();
    let length = caret.chars().skip(column).take_while(|c| "^~".contains(*c)).count();
    source.chars().skip(column).take(length).collect()
}

/// A function or operator that rejects its arguments is shown with them, and the caret is under
/// its call. Only `cast` and the first operator of the query were ever marked, so most
/// functions were blamed on the `select` in column 1.
#[test]
fn rejected_calls_name_the_function_and_mark_it() {
    let rows = "{\"id\":1,\"s\":\"x\",\"ts\":\"2024-01-15T08:15:30Z\",\"o\":{\"k\":1},\"big\":9223372036854775807}\n";
    for (sql, message, at) in [
        ("select id, abs(s) from it", "Invalid Arguments: abs('x')", "abs"),
        (
            "select id - 1, substring(id, 2, 'x') from it",
            "Invalid Arguments: substring(1, 2, 'x')",
            "substring",
        ),
        (
            "select id, regexp_like(s, '(') from it",
            "Invalid Arguments: regexp_like('x', '(')",
            "regexp_like",
        ),
        (
            "select id from it where ceil(s) > 1",
            "Invalid Arguments: ceil('x')",
            "ceil",
        ),
        (
            "select id from it order by abs(o)",
            "Invalid Arguments: abs(object)",
            "abs",
        ),
        ("select max(abs(s)) from it", "Invalid Arguments: abs('x')", "abs"),
        (
            "select id, time_bucket('5x', ts) from it",
            "Unknown Time Unit",
            "time_bucket",
        ),
        (
            "select id, date_add('bogus', 1, ts) from it",
            "Invalid Arguments: date_add('bogus', 1, '2024-01-15T08:15:30Z')",
            "date_add",
        ),
        (
            "select id, date_trunc('day', s) from it",
            "Invalid Arguments: date_trunc('day', 'x')",
            "date_trunc",
        ),
        // An operator is written as in the query, and is found beside others.
        ("select id - 1, s + 1 from it", "Invalid Arguments: 'x' + 1", "+"),
        ("select id * 2, id || s from it", "Invalid Arguments: 1 || 'x'", "||"),
        ("select id - 1, -s from it", "Invalid Arguments: -'x'", "-"),
        (
            "select id + 1, big * 2 from it",
            "Numeric result exceeds the 64-bit integer range",
            "*",
        ),
        // A column that shares the function's name is not the call.
        ("select s as abs, abs(s) from it", "Invalid Arguments: abs('x')", "abs"),
    ] {
        let error = runtime_error(rows, sql);
        assert_eq!(
            error.lines().next(),
            Some(format!("error: {message}").as_str()),
            "{sql}"
        );
        assert_eq!(marked(&error, sql), at, "{sql}: {error}");
        assert!(!error.contains("--> query:1:1\n"), "{sql}: {error}");
    }
    for (sql, column) in [
        ("select s as abs, abs(s) from it", 18),
        // A sign is no subtraction, and the sign of an exponent is no operator.
        ("select id - 1, -s from it", 16),
        ("select -id, s - 1 from it", 15),
        ("select id * 1e-5, s - 1 from it", 21),
        // Nor is anything in a string or a comment.
        ("select 'a - b' as t, s - 1 from it -- s - 1", 24),
    ] {
        let error = runtime_error(rows, sql);
        assert!(error.contains(&format!("--> query:1:{column}\n")), "{sql}: {error}");
    }
}

/// The operation that fails is marked, not the first one of its kind in the query. In each query
/// `[]` stands around the place that must be marked. `u` is text and `s` is a number in text.
#[test]
fn an_error_marks_the_operation_that_failed_among_others_like_it() {
    let rows = "{\"id\":1,\"n\":5,\"s\":\"1\",\"u\":\"x\",\"big\":9223372036854775807}\n\
                {\"id\":2,\"n\":5,\"s\":\"2\",\"u\":\"y\",\"big\":9223372036854775807}\n";
    for sql in [
        // CAST, in every clause.
        "select cast(s as int) as z from it where [cast](u as int) <> 0",
        "select cast(s as int) as z, [cast](u as int) as y from it",
        "select [cast](u as int) as z, cast(s as int) as y from it",
        "select id from it where cast(s as int) in (1, 2) and [cast](u as int) in (1, 2)",
        "select id from it where id = 9 or cast(s as int) = 9 or [cast](u as int) = 9",
        "select cast(s as int) as z from it order by [cast](u as int)",
        "select cast(s as int) as z, count(*) as c from it group by cast(s as int), [cast](u as int)",
        "select max(cast(s as int)) as z, max([cast](u as int)) as y from it",
        "select id from it group by id having max(cast(id as varchar)) = '1' or [cast]('x' as int) = 1",
        "select case when cast(s as int) = 9 then 1 else [cast](u as int) end as z from it",
        "select cast(cast(id as varchar) as int) as z, cast([cast](u as int) as varchar) as y from it",
        "select coalesce(cast(null as int), [cast](u as int)) as z from it",
        "select x.id from it as x join it as y on cast(x.s as int) = [cast](y.u as int)",
        "select x.id from it as x join it as y on x.id = y.id and cast(x.s as int) < [cast](y.u as int)",
        "select x.id from it as x left join it as y on cast(x.s as int) + [cast](y.u as int) > 0",
        "select z from (select id, cast(s as int) as z from it) as d where [cast](cast(d.id as varchar) || 'x' as int) = 1",
        "with c as (select cast(s as int) as z from it) select [cast](cast(z as varchar) || 'x' as int) as y from c",
        "select cast(s as int) as z from it union all select [cast](u as int) as z from it",
        "select cast(s as int) as z from it where id in (select [cast](u as int) as q from it)",
        "select (select max(cast(s as int)) as m from it) as z, (select [cast](u as int) as m from it) as y from it",
        // Calls and operators.
        "select abs(n) as z, [abs](u) as y from it",
        "select ABS(n) as z from it where [Abs](u) = 1",
        "select n + 1 as z, u [+] 1 as y from it",
        "select n + 1 + 2 as z, n + 1 [+] u as y from it",
        "select n * 2 as z, big [*] 2 as y from it",
        "select n - -n as z, [-]u as y from it",
        "select date_trunc('day', '2024-01-15T08:15:30Z') as z, [date_trunc]('day', u) as y from it",
        // Comparisons and LIKE, beside a CAST that is right.
        "select cast(id as varchar) as z from it where id > 0 and u [<] 5",
        "select cast(id as varchar) as z from it where u like 'x' and id [like] 'x'",
        "select cast(id as varchar) as z from it where u not like 'q' and id [not] like 'x'",
        "select cast(id as varchar) as z from it where id between 1 and 2 and u [between] 1 and 2",
        "select cast(id as varchar) as z from it where id + 0 between 1 and 2 and u || '' not [between] 1 and 2",
        // Aggregates.
        "select sum(n) as z, [sum](u) as y from it",
        "select sum(n) as z, [avg](u) as y from it group by id",
        "select sum(distinct n) as z, [sum](distinct u) as y from it",
        "select sum(n) as z from it having [sum](u) > 0",
        "select approx_percentile(0.5) within group (order by n) as z, \
         [approx_percentile](0.5) within group (order by u) as y from it",
        // Scalar subqueries.
        "select (select 1 as o from it limit 1) as z, [(]select id from it) as y from it",
        // The columns of a subquery behind IN.
        "select cast(s as int) as z from it where id in (select 1 as o from it) and s [in] (select * from it)",
        "select cast(s as int) as z from it where id in (select 1 as o from it) or s [not] in (select * from it)",
    ] {
        let sql = sql.replace("not [between]", "[not] between");
        let (before, rest) = sql.split_once('[').unwrap();
        let (at, after) = rest.split_once(']').unwrap();
        let sql = format!("{before}{at}{after}");
        let error = runtime_error(rows, &sql);
        let column = before.chars().count() + 1;
        assert!(error.contains(&format!("--> query:1:{column}\n")), "{sql}: {error}");
        assert!(marked(&error, &sql).starts_with(at), "{sql}: {error}");
    }
}

/// Of two aggregates that fail, the one that fails in the earlier row is marked, and in one row the
/// first of them, also where a batch is added to one aggregate after the other.
#[test]
fn of_two_failing_aggregates_the_earlier_row_decides() {
    for (rows, column) in [
        ("{\"a\":1,\"b\":1}\n{\"a\":1,\"b\":\"x\"}\n{\"a\":\"x\",\"b\":1}\n", 21),
        ("{\"a\":1,\"b\":1}\n{\"a\":\"x\",\"b\":1}\n{\"a\":1,\"b\":\"x\"}\n", 8),
        ("{\"a\":\"x\",\"b\":\"x\"}\n", 8),
    ] {
        for tail in ["", " group by 1 = 1", " where a is not null"] {
            let sql = format!("select sum(a) as p, avg(b) as q from it{tail}");
            let error = runtime_error(rows, &sql);
            assert!(error.contains(&format!("--> query:1:{column}\n")), "{sql}: {error}");
        }
    }
}

/// Positions are of the query as it was typed: lines, comments and characters of several bytes.
#[test]
fn a_place_is_counted_in_the_query_as_it_was_typed() {
    let error = runtime_error(
        "{\"s\":\"1\",\"u\":\"x\"}\n",
        "select cast(s as int) as z, -- cast(u as int)\n  'ä cast(' as t, /* é */ cast(u as int) as y\nfrom it",
    );
    assert!(error.contains("--> query:2:27\n"), "{error}");
}

/// The arguments shown are the failing row's, so every pipeline must write a log field alike.
#[test]
fn rejected_log_fields_are_shown_alike_on_every_pipeline() {
    for (sql, call) in [
        (
            "select abs(timestamp) from it",
            "abs(timestamp '2019-06-07T18:45:33.559871+00:00')",
        ),
        (
            "select lower(client_and_port) from it",
            "lower(host '78.168.134.92:4586')",
        ),
        (
            "select elbname, upper(request) from it",
            "upper(http_request 'GET https://example.com:443/ HTTP/1.1')",
        ),
        // Long text is cut.
        (
            "select abs(user_agent) from it",
            "abs('Mozilla/5.0 (Windows NT 5.1) AppleWebKit/537.36 (KHTML, like…')",
        ),
    ] {
        for (source, env) in [
            ("data/AWSELB.log", ("LOGQ_UNUSED", "1")),
            ("data/AWSELB.log", ("LOGQ_PARALLEL_SCAN_MIN_BYTES", "1")),
            ("stdin", ("LOGQ_STDIN_ROW_READER", "1")),
        ] {
            let output = Command::new(env!("CARGO_BIN_EXE_logq"))
                .args(["query", "--threads", "3", "--table", &format!("it:elb={source}"), sql])
                .env(env.0, env.1)
                .stdin(std::fs::File::open("data/AWSELB.log").unwrap())
                .output()
                .unwrap();
            let stderr = String::from_utf8(output.stderr).unwrap();
            assert_eq!(
                stderr.lines().next(),
                Some(format!("error: Invalid Arguments: {call}").as_str()),
                "{sql} ({env:?})"
            );
        }
    }
}

/// A grouped query that calls an unknown function, or one with the wrong number of arguments,
/// was told that its SELECT list does not match GROUP BY.
#[test]
fn grouped_queries_report_the_wrong_function_first() {
    for (sql, message, at) in [
        (
            "select a, nosuchfn(b) from it group by a",
            "Unknown function 'nosuchfn'",
            "nosuchfn",
        ),
        (
            "select a, count(*), round(nosuchfn(b)) from it group by a",
            "Unknown function 'nosuchfn'",
            "nosuchfn",
        ),
        (
            "select nosuchfn(b), count(*) from it group by a",
            "Unknown function 'nosuchfn'",
            "nosuchfn",
        ),
        (
            "select nosuchfn(a), b from it group by a",
            "Unknown function 'nosuchfn'",
            "nosuchfn",
        ),
        (
            "select a, upper(b, 1) from it group by a",
            "Invalid Arguments: upper expects 1 argument(s), got 2",
            "upper",
        ),
    ] {
        let error = run_query(sql);
        assert_eq!(
            error.lines().next(),
            Some(format!("error: {message}").as_str()),
            "{sql}"
        );
        assert_eq!(marked(&error, sql), at, "{sql}: {error}");
    }
    // With its functions in order, the mismatch is the error.
    let error = run_query("select a, upper(b) from it group by a");
    assert!(error.contains("Group By statement mismatch"), "{error}");
}

/// A line that is JSON, but not an object, is not called invalid JSON.
#[test]
fn json_lines_that_are_not_objects_say_what_they_are() {
    for (line, found) in [
        ("[1,2]", "an array"),
        ("  [ {\"a\":1} ]", "an array"),
        ("\"text\"", "a string"),
        ("-12.5", "a number"),
        ("true", "a boolean"),
        ("null", "null"),
    ] {
        for sql in [
            "select a from it",
            "select * from it",
            "select count(*) from it",
            "select a from it limit 5",
        ] {
            let error = runtime_error(&format!("{{\"a\":1}}\n{line}\n{{\"a\":2}}\n"), sql);
            assert_eq!(
                error.trim_end(),
                format!("error: Reader Error: SOURCE:2: expected a JSON object, found {found}"),
                "{line}: {sql}"
            );
        }
    }
    for line in ["[1,2", "{\"a\":}", "{\"a\":1} {\"a\":2}", "nul", "{\"a\":1e999}"] {
        let error = runtime_error(&format!("{line}\n"), "select a from it");
        assert_eq!(
            error.trim_end(),
            "error: Reader Error: SOURCE:1: invalid JSON input",
            "{line}"
        );
    }
}
