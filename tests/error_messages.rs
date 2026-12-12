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
