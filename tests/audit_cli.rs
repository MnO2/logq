use std::io::Write;
use std::process::{Command, Output, Stdio};

fn query(input: &str, table: &str, sql: &str) -> Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args(["query", "--output", "ndjson", "--table", table, sql])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(input.as_bytes()).unwrap();
    child.wait_with_output().unwrap()
}

#[cfg(unix)]
fn broken_pipe_stdout() -> Stdio {
    let (reader, writer) = std::os::unix::net::UnixStream::pair().unwrap();
    // macOS sets close-on-exec after creating descriptors. A concurrently
    // spawned child can inherit the reader, so dropping it alone is
    // insufficient. Disable writes on the shared endpoint before spawning.
    writer.shutdown(std::net::Shutdown::Write).unwrap();
    drop(reader);
    Stdio::from(std::os::fd::OwnedFd::from(writer))
}

/// An unconnected Unix datagram socket for stdout so writes fail with `EDESTADDRREQ`/`ENOTCONN`
/// (a genuine I/O error rather than `BrokenPipe` or `EBADF`, which Rust's `Stdout` ignores).
#[cfg(unix)]
fn unwritable_stdout() -> Stdio {
    let sock = std::os::unix::net::UnixDatagram::unbound().unwrap();
    Stdio::from(std::os::fd::OwnedFd::from(sock))
}

#[cfg(unix)]
#[test]
fn short_query_output_reports_write_failures_in_every_format() {
    for format in ["json", "ndjson", "csv", "table"] {
        let mut child = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query",
                "--output",
                format,
                "--table",
                "it:jsonl=stdin",
                "select x from it",
            ])
            .stdin(Stdio::piped())
            .stdout(unwritable_stdout())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child.stdin.take().unwrap().write_all(b"{\"x\":1}\n").unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(!output.status.success(), "{format} silently discarded an output error");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!stderr.is_empty(), "{format}: missing output error");
        assert!(!stderr.contains("panicked"), "{format}: {stderr}");
    }
}

#[cfg(unix)]
#[test]
fn broken_pipe_exits_silently_without_stderr() {
    for format in ["json", "ndjson", "csv", "table"] {
        let mut child = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query",
                "--output",
                format,
                "--table",
                "it:jsonl=stdin",
                "select x from it",
            ])
            .stdin(Stdio::piped())
            .stdout(broken_pipe_stdout())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child.stdin.take().unwrap().write_all(b"{\"x\":1}\n").unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(
            output.status.success(),
            "{format}: broken pipe should exit 0, stderr: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            output.stderr.is_empty(),
            "{format}: broken pipe should not print to stderr, got: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    for format in ["elb", "alb", "s3", "squid"] {
        let output = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args(["schema", format])
            .stdout(broken_pipe_stdout())
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "schema {format}: broken pipe should exit 0, stderr: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(output.stderr.is_empty(), "schema {format}: unexpected stderr");
    }
}

#[test]
fn unknown_schema_format_is_a_command_failure() {
    let output = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args(["schema", "invalid"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert!(String::from_utf8_lossy(&output.stderr).contains("Unknown log format"));
}

#[cfg(unix)]
#[test]
fn schema_reports_stdout_write_failures() {
    for format in ["elb", "alb", "s3", "squid"] {
        let output = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args(["schema", format])
            .stdout(unwritable_stdout())
            .output()
            .unwrap();
        assert!(!output.status.success(), "{format} silently discarded an output error");
        assert!(!output.stderr.is_empty());
        assert!(!String::from_utf8_lossy(&output.stderr).contains("panicked"));
    }
}

#[test]
fn underscored_table_names_are_queryable() {
    for name in ["access_logs", "_logs2"] {
        let output = query(
            "{\"x\":1}\n",
            &format!("{name}:jsonl=stdin"),
            &format!("select x from {name}"),
        );
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        assert_eq!(output.stdout, b"{\"x\":1}\n");
    }
}

#[test]
fn literal_prefixes_do_not_hide_column_names() {
    for name in [
        "true_value",
        "false_value",
        "info",
        "infinite",
        "nanosecond",
        "TRUE值",
        "nullish",
        "missing_value",
    ] {
        let output = query(
            &format!("{{\"{name}\":3}}\n"),
            "it:jsonl=stdin",
            &format!("select {name} as x from it"),
        );
        assert!(
            output.status.success(),
            "{name}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(output.stdout, b"{\"x\":3}\n", "{name}");
    }
}

#[test]
fn scientific_literals_are_consumed_as_one_number() {
    for number in ["1e3", "1E+3", "10000e-1"] {
        let output = query("{}\n", "it:jsonl=stdin", &format!("select {number} as n from it"));
        assert!(
            output.status.success(),
            "{number}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(value["n"].as_f64(), Some(1000.0));
    }
}

#[test]
fn zero_argument_scalar_functions_do_not_panic_during_planning() {
    let output = query("{}\n", "it:jsonl=stdin", "select pi() as p from it");
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!((value["p"].as_f64().unwrap() - std::f64::consts::PI).abs() < 0.000001);
}

#[test]
fn aggregates_reject_invalid_arity_and_percentiles_at_planning_time() {
    for expression in [
        "count()",
        "sum(1, 2)",
        "avg()",
        "upper()",
        "percentile_disc(2.0) within group (order by x asc)",
        "approx_percentile(-0.1) within group (order by x asc)",
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "explain",
                "--table",
                "it:jsonl=unused.jsonl",
                &format!("select {expression} from it"),
            ])
            .output()
            .unwrap();
        assert!(!output.status.success(), "accepted {expression}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("Invalid Arguments"), "{expression}: {stderr}");
        assert!(!stderr.contains("panicked"), "{expression}: {stderr}");
    }
}

#[test]
fn aggregate_names_are_case_insensitive() {
    for expression in [
        "COUNT(*)",
        "SuM(x)",
        "AVG(x)",
        "MIN(x)",
        "MAX(x)",
        "PERCENTILE_DISC(0.0) within group (order by x asc)",
    ] {
        let output = query(
            "{\"x\":1}\n",
            "it:jsonl=stdin",
            &format!("select {expression} as n from it"),
        );
        assert!(
            output.status.success(),
            "{expression}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(value["n"].as_f64(), Some(1.0), "{expression}");
    }
}

#[test]
fn non_boolean_arithmetic_predicates_report_errors_without_panicking() {
    for predicate in ["1 + 2", "x * 2", "true and x / 2"] {
        let output = query(
            "{\"x\":1}\n",
            "it:jsonl=stdin",
            &format!("select x from it where {predicate}"),
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "accepted {predicate}");
        assert!(!stderr.contains("panicked"), "{predicate}: {stderr}");
        assert!(stderr.contains("Type Mismatch"), "{predicate}: {stderr}");
    }
}

#[test]
fn cast_and_postfix_predicates_compose_with_spaced_operators() {
    for predicate in [
        "cast(x as int) > 0",
        "x is not null and x > 0",
        "cast(x as int) in (1, 2) and true",
        "case when x > 0 then true else false end and true",
    ] {
        let output = query(
            "{\"x\":1}\n",
            "it:jsonl=stdin",
            &format!("select x from it where {predicate}"),
        );
        assert!(
            output.status.success(),
            "{predicate}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(output.stdout, b"{\"x\":1}\n", "{predicate}");
    }
}

/// A date function whose result leaves chrono's timestamp range fails the query at its row:
/// the rows before it are written, then the diagnostic, with exit status 1. This holds on the
/// row pipeline (stdin on the row reader) and on the batch pipelines (stdin read in batches,
/// and a file on one and four threads). `date_add` used to panic inside chrono and abort the
/// process (exit status 101), as `date_trunc` and a day `time_bucket` did at the ends of the
/// range.
#[test]
fn date_function_overflow_fails_at_its_row_without_panicking() {
    let directory = tempfile::tempdir().unwrap();
    let elb_line = |sent_bytes: &str| {
        format!(
            "2019-06-07T18:45:31.000001Z elb1 1.1.1.1:1 2.2.2.2:2 0.5 0.25 0.125 200 200 7 {sent_bytes} \
             \"GET https://example.com:443/a?b=1 HTTP/1.1\" \"Mozilla/5.0 (X11) Agent\" cipher TLSv1.2\n"
        )
    };
    let elb = ["12", "13", "9000000000000", "14"].map(elb_line).concat();
    let jsonl = |amounts: [i64; 4], timestamp: &str| {
        amounts
            .iter()
            .map(|n| format!("{{\"n\":{n},\"ts\":\"{timestamp}\"}}\n"))
            .collect::<String>()
    };
    // Epoch seconds of chrono's first and last whole seconds.
    let first = chrono::DateTime::<chrono::Utc>::MIN_UTC.timestamp();
    let last = chrono::DateTime::<chrono::Utc>::MAX_UTC.timestamp();
    let overflow = "error: Numeric result exceeds the 64-bit integer range\n";
    let midnight = "{\"n\":0,\"t\":\"1970-01-01 00:00:00 +01:00\"}\n";
    let cases = [
        // `TimeDelta::days` out of bounds.
        (
            "elb",
            elb,
            "select sent_bytes, date_add('day', sent_bytes, timestamp) as t from it",
            concat!(
                "{\"sent_bytes\":12,\"t\":\"2019-06-19 18:45:31.000001 +00:00\"}\n",
                "{\"sent_bytes\":13,\"t\":\"2019-06-20 18:45:31.000001 +00:00\"}\n",
            )
            .to_string(),
            overflow,
        ),
        // `TimeDelta::seconds` out of bounds, on ISO 8601 strings.
        (
            "jsonl",
            jsonl([1, 2, i64::MAX, 3], "2019-06-07T18:45:31Z"),
            "select n, date_add('second', n, ts) as t from it",
            concat!(
                "{\"n\":1,\"t\":\"2019-06-07 18:45:32 +00:00\"}\n",
                "{\"n\":2,\"t\":\"2019-06-07 18:45:33 +00:00\"}\n",
            )
            .to_string(),
            overflow,
        ),
        // In `TimeDelta`, past chrono's last date.
        (
            "jsonl",
            jsonl([1, 2, 100_000_000, 3], "2019-06-07T18:45:31Z"),
            "select n, date_add('day', n, ts) as t from it",
            concat!(
                "{\"n\":1,\"t\":\"2019-06-08 18:45:31 +00:00\"}\n",
                "{\"n\":2,\"t\":\"2019-06-09 18:45:31 +00:00\"}\n",
            )
            .to_string(),
            overflow,
        ),
        // The first instant at +01:00 reads 01:00 locally; its local midnight is out of range.
        (
            "jsonl",
            jsonl([0, 0, first, 0], "1970-01-01T01:00:00+01:00"),
            "select n, date_trunc('day', date_add('second', n, ts)) as t from it",
            midnight.repeat(2),
            overflow,
        ),
        // The last instant at +01:00 is past chrono's last local date.
        (
            "jsonl",
            jsonl([0, 0, last, 0], "1970-01-01T01:00:00+01:00"),
            "select n, time_bucket('1d', date_add('second', n, ts)) as t from it",
            midnight.repeat(2),
            "error: TimeInterval Not Supported Yet\n",
        ),
    ];
    for (format, input, sql, written, error) in cases {
        let path = directory.path().join(format!("input.{format}"));
        std::fs::write(&path, &input).unwrap();
        for (pipeline, source, threads) in [
            ("row", "stdin", "1"),
            ("stdin batch", "stdin", "1"),
            ("file batch", "file", "1"),
            ("file parallel", "file", "4"),
        ] {
            let table = match source {
                "stdin" => format!("it:{format}=stdin"),
                _ => format!("it:{format}={}", path.display()),
            };
            let mut command = Command::new(env!("CARGO_BIN_EXE_logq"));
            command
                .args([
                    "query",
                    "--output",
                    "ndjson",
                    "--threads",
                    threads,
                    "--table",
                    &table,
                    sql,
                ])
                .stdin(match source {
                    "stdin" => Stdio::from(std::fs::File::open(&path).unwrap()),
                    _ => Stdio::null(),
                });
            if pipeline == "row" {
                command.env("LOGQ_STDIN_ROW_READER", "1");
            } else {
                command.env_remove("LOGQ_STDIN_ROW_READER");
            }
            let output = command.output().unwrap();
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert_eq!(output.status.code(), Some(1), "{pipeline}: `{sql}`: {stderr}");
            assert!(stderr.starts_with(error), "{pipeline}: `{sql}`: {stderr}");
            assert!(stderr.contains("--> query:1:"), "{pipeline}: `{sql}`: {stderr}");
            assert!(!stderr.contains("panicked"), "{pipeline}: `{sql}`: {stderr}");
            assert_eq!(String::from_utf8_lossy(&output.stdout), written, "{pipeline}: `{sql}`");
        }
    }
}

#[test]
fn leading_sql_line_comment_query_is_accepted_while_unknown_flags_still_fail() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.jsonl");
    std::fs::write(&path, "{\"x\":1}\n").unwrap();
    let table = format!("it:jsonl={}", path.display());

    for sql in [
        "-- header comment\nselect x from it",
        "--comment-no-space\nselect x from it",
        "---banner\nselect x from it",
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args(["query", "--output", "ndjson", "--table", &table, sql])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "`{sql}` failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(out.stdout, b"{\"x\":1}\n");

        // Also works when query precedes --table and under `explain`.
        let out_first = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args(["query", sql, "--output", "ndjson", "--table", &table])
            .output()
            .unwrap();
        assert!(
            out_first.status.success(),
            "query-first `{sql}` failed: {}",
            String::from_utf8_lossy(&out_first.stderr)
        );
        assert_eq!(out_first.stdout, b"{\"x\":1}\n");

        let exp = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args(["explain", "--table", &table, sql])
            .output()
            .unwrap();
        assert!(
            exp.status.success(),
            "explain `{sql}` failed: {}",
            String::from_utf8_lossy(&exp.stderr)
        );
    }

    // Genuine unknown CLI flags must still be rejected by clap.
    let bogus = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args(["query", "--table", &table, "--bogus"])
        .output()
        .unwrap();
    assert!(!bogus.status.success(), "--bogus must still fail");
    let stderr = String::from_utf8_lossy(&bogus.stderr);
    assert!(stderr.contains("--bogus"), "{stderr}");
}

#[test]
fn csv_header_aligns_heterogeneous_select_star_columns() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("het.jsonl");
    std::fs::write(
        &path,
        "{\"a\":1,\"b\":2}\n{\"b\":20,\"a\":10}\n{\"a\":30}\n{\"b\":40,\"c\":99}\n",
    )
    .unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "csv",
            "--header",
            "--table",
            &format!("it:jsonl={}", path.display()),
            "select * from it",
        ])
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    assert_eq!(
        String::from_utf8(out.stdout).unwrap(),
        "a,b,c\n1,2,\n10,20,\n30,,\n,40,99\n"
    );
}

/// Runs `sql` with CSV output over `input`, read from a file (`stdin: None`) or from stdin on
/// the row reader (`Some(true)`) or the batch reader (`Some(false)`).
fn csv_output(input: &str, stdin: Option<bool>, flags: &[&str], sql: &str) -> Output {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("it.jsonl");
    std::fs::write(&path, input).unwrap();
    let table = match stdin {
        None => format!("it:jsonl={}", path.display()),
        Some(_) => "it:jsonl=stdin".to_string(),
    };
    let mut command = Command::new(env!("CARGO_BIN_EXE_logq"));
    command
        .args(["query", "--output", "csv", "--table", &table])
        .args(flags)
        .arg(sql)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    match stdin {
        Some(true) => command.env("LOGQ_STDIN_ROW_READER", "1"),
        _ => command.env_remove("LOGQ_STDIN_ROW_READER"),
    };
    let mut child = command.spawn().unwrap();
    let mut pipe = child.stdin.take().unwrap();
    if stdin.is_some() {
        pipe.write_all(input.as_bytes()).unwrap();
    }
    drop(pipe);
    child.wait_with_output().unwrap()
}

fn csv_text(input: &str, stdin: Option<bool>, flags: &[&str], sql: &str) -> String {
    let out = csv_output(input, stdin, flags, sql);
    assert!(
        out.status.success(),
        "{sql} {flags:?} (stdin: {stdin:?}): {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

/// `--header` decides whether the names are written, and nothing else: the rows have one field
/// per column of the result, in the order of the header, whatever order a record keeps its own
/// fields in and whichever of them it lacks. Without `--header` the fields of a `SELECT *` used
/// to follow each record, so a column held `a` in one row and `b` in the next, and a record
/// with fewer fields ended the output with an error after the rows before it.
#[test]
fn csv_rows_have_the_columns_of_the_header_without_it_too() {
    let reordered = "{\"a\":1,\"b\":2}\n{\"b\":3,\"a\":4}\n";
    let ragged = "{\"a\":1,\"b\":2}\n{\"b\":20,\"a\":10}\n{\"a\":30}\n{\"b\":40,\"c\":99}\n{}\n";
    for stdin in [None, Some(true), Some(false)] {
        assert_eq!(
            csv_text(reordered, stdin, &[], "select * from it"),
            "1,2\n4,3\n",
            "{stdin:?}"
        );
        assert_eq!(
            csv_text(ragged, stdin, &[], "select * from it"),
            "1,2,\n10,20,\n30,,\n,40,99\n,,\n",
            "{stdin:?}"
        );
        for input in [reordered, ragged] {
            for sql in [
                "select * from it",
                "select it.* from it",
                "select t.* from it as t",
                "select distinct * from it",
                "select * from it order by b desc",
                "select * from it where a is not missing",
                "select * from it limit 3",
                "select * from it limit 2 offset 1",
                "select *, 7 as z from it",
                "select b, it.* from it",
                "select * from (select * from it) as s",
                "with s as (select * from it) select * from s",
                "select * from it union all select * from it",
                "select x.*, y.b as yb from it as x left join it as y on x.a = y.a",
                "select a, b from it",
                "select b, a, b as b2 from it order by a",
                "select a, count(*) as n from it group by a",
                "select count(*) from it",
                "select * from it where a > 1000",
            ] {
                let with_header = csv_text(input, stdin, &["--header"], sql);
                let rows = with_header.split_once('\n').map_or("", |(_, rows)| rows);
                assert_eq!(
                    csv_text(input, stdin, &[], sql),
                    rows,
                    "{sql} (stdin: {stdin:?}) over {input:?}"
                );
            }
        }
    }
}

/// A plan that names its columns writes each row as it comes, and those rows are the same with
/// and without the header as well: here the 17 fields of an ELB log line.
#[test]
fn csv_rows_of_named_columns_are_the_same_with_and_without_the_header() {
    let line = r#"2019-06-07T18:45:33.559871Z my-elb 192.168.1.1:12345 10.0.0.1:80 0.001 0.002 0.003 200 200 100 250 "GET http://example.com:80/ HTTP/1.1" "curl/7.64" ECDHE-RSA-AES128-GCM-SHA256 TLSv1.2"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("elb.log");
    std::fs::write(&path, format!("{line}\n{line}\n")).unwrap();
    let table = format!("it:elb={}", path.display());
    let run = |flags: &[&str], sql: &str| {
        let out = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args(["query", "--output", "csv", "--table", &table])
            .args(flags)
            .arg(sql)
            .output()
            .unwrap();
        assert!(out.status.success(), "{sql}: {}", String::from_utf8_lossy(&out.stderr));
        String::from_utf8(out.stdout).unwrap()
    };
    for sql in [
        "select * from it",
        "select * from it limit 1",
        "select sent_bytes, elb_status_code from it",
        "select *, 1 as one from it",
        "select distinct * from it",
        "with sub as (select elb_status_code as code from it) select * from sub",
        "select elb_status_code, count(*) from it group by elb_status_code",
    ] {
        let with_header = run(&["--header"], sql);
        let (names, rows) = with_header.split_once('\n').unwrap();
        assert!(!names.is_empty() && !rows.is_empty(), "{sql}: {with_header}");
        assert_eq!(run(&[], sql), rows, "{sql}");
    }
    let all = run(&["--header"], "select * from it");
    assert_eq!(all.lines().next().unwrap().split(',').count(), 17, "{all}");
}

/// The rows are kept until the last one has named its columns, in memory up to a cap and in a
/// temporary file past it (half of `--max-memory` here): a column that only the last row has
/// is the last field of every row.
#[test]
fn csv_rows_wait_for_a_column_that_the_last_row_adds() {
    let mut input = String::new();
    let mut expected = String::new();
    for id in 0..6_000 {
        if id % 2 == 0 {
            input.push_str(&format!("{{\"id\":{id},\"s\":\"row-{id}\"}}\n"));
        } else {
            input.push_str(&format!("{{\"s\":\"row-{id}\",\"id\":{id}}}\n"));
        }
        expected.push_str(&format!("{id},row-{id},\n"));
    }
    input.push_str("{\"late\":true}\n");
    expected.push_str(",,true\n");
    for stdin in [None, Some(true), Some(false)] {
        for budget in [&[][..], &["--max-memory", "128KiB"][..]] {
            assert!(
                csv_text(&input, stdin, budget, "select * from it") == expected,
                "rows (stdin: {stdin:?}, {budget:?})"
            );
            let flags = [budget, &["--header"][..]].concat();
            assert!(
                csv_text(&input, stdin, &flags, "select * from it") == format!("id,s,late\n{expected}"),
                "header and rows (stdin: {stdin:?}, {budget:?})"
            );
        }
    }
}

/// A record without fields is a row all the same: one empty field, as the batch writer writes
/// a row without columns. With `--header` such rows were left out when no row had a column.
#[test]
fn csv_rows_without_columns_are_written() {
    for stdin in [None, Some(true), Some(false)] {
        for flags in [&[][..], &["--header"][..]] {
            assert_eq!(
                csv_text("{}\n{}\n", stdin, flags, "select * from it"),
                "\"\"\n\"\"\n",
                "{stdin:?} {flags:?}"
            );
            assert_eq!(
                csv_text("", stdin, flags, "select * from it"),
                "",
                "{stdin:?} {flags:?}"
            );
        }
        assert_eq!(
            csv_text("{}\n{\"a\":1}\n", stdin, &[], "select * from it"),
            "\"\"\n1\n",
            "{stdin:?}"
        );
        assert_eq!(
            csv_text("{}\n{\"a\":1}\n", stdin, &["--header"], "select * from it"),
            "a\n\"\"\n1\n",
            "{stdin:?}"
        );
    }
}

/// A row that fails ends the query before anything is written, as it does with `--header` and
/// in a table: the rows before it are not a result.
#[test]
fn csv_rows_of_a_failed_query_are_not_written() {
    let input = "{\"a\":1}\n{\"a\":2}\nnot json\n";
    for stdin in [None, Some(true), Some(false)] {
        for flags in [&[][..], &["--header"][..]] {
            let out = csv_output(input, stdin, flags, "select * from it");
            assert!(!out.status.success(), "{stdin:?} {flags:?}");
            assert!(
                out.stdout.is_empty(),
                "{stdin:?} {flags:?}: {}",
                String::from_utf8_lossy(&out.stdout)
            );
            assert!(!out.stderr.is_empty(), "{stdin:?} {flags:?}");
        }
    }
}
