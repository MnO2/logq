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
            expected: "error: unexpected input",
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

    // 4. Corrupt JSON line reports JSON detail without `--> query:1:1`.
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
    assert!(stderr.contains("Reader Error: invalid JSON input"), "{stderr:#?}");
    assert!(!stderr.contains("--> query:1:1"), "{stderr:#?}");

    // 5. Corrupt CSV quotes report CSV detail without `--> query:1:1`.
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
    assert!(stderr.contains("Reader Error: invalid CSV/TSV input"), "{stderr:#?}");
    assert!(!stderr.contains("--> query:1:1"), "{stderr:#?}");

    // 6. Truncated `.gz` file reports the gzip/IO reason without `--> query:1:1`.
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
    assert!(!stderr.contains("--> query:1:1"), "{stderr:#?}");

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
