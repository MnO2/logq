use std::io::Write;
use std::process::{Command, Output, Stdio};

fn run_cli(args: &[&str], stdin_bytes: Option<&[u8]>) -> Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
    cmd.args(args).stdout(Stdio::piped()).stderr(Stdio::piped());
    if stdin_bytes.is_some() {
        cmd.stdin(Stdio::piped());
    }
    let mut child = cmd.spawn().unwrap();
    if let Some(bytes) = stdin_bytes {
        child.stdin.take().unwrap().write_all(bytes).unwrap();
    }
    child.wait_with_output().unwrap()
}

fn write_gzip(path: &std::path::Path, data: &[u8]) {
    let f = std::fs::File::create(path).unwrap();
    let mut enc = flate2::write::GzEncoder::new(f, flate2::Compression::fast());
    enc.write_all(data).unwrap();
    enc.finish().unwrap();
}

#[test]
fn jsonl_skips_blank_lines_and_leading_utf8_bom_across_all_pipelines() {
    let dir = tempfile::tempdir().unwrap();
    let content: Vec<u8> = [
        &b"\xef\xbb\xbf"[..],
        b"\n",
        b"{\"a\":1,\"s\":\"one\"}\n",
        b"\n",
        b"   \t\r\n",
        b"{\"a\":2,\"s\":\"two\"}\r\n",
        b"\n",
    ]
    .concat();

    let plain = dir.path().join("bom_blanks.jsonl");
    let gz = dir.path().join("bom_blanks.jsonl.gz");
    std::fs::write(&plain, &content).unwrap();
    write_gzip(&gz, &content);

    let plain_spec = format!("it:jsonl={}", plain.display());
    let gz_spec = format!("it:jsonl={}", gz.display());

    for (sql, expected) in [
        (
            "SELECT a, s FROM it ORDER BY a ASC",
            "{\"a\":1,\"s\":\"one\"}\n{\"a\":2,\"s\":\"two\"}\n",
        ),
        ("SELECT * FROM it", "{\"a\":1,\"s\":\"one\"}\n{\"a\":2,\"s\":\"two\"}\n"),
        ("SELECT a FROM it LIMIT 1", "{\"a\":1}\n"),
        ("SELECT count(*) AS n FROM it", "{\"n\":2}\n"),
    ] {
        for (table, stdin_data, threads) in [
            (plain_spec.as_str(), None, "1"),
            (plain_spec.as_str(), None, "4"),
            (gz_spec.as_str(), None, "2"),
            ("it:jsonl=stdin", Some(content.as_slice()), "1"),
        ] {
            let out = run_cli(
                &[
                    "query",
                    "--output",
                    "ndjson",
                    "--threads",
                    threads,
                    "--table",
                    table,
                    sql,
                ],
                stdin_data,
            );
            assert!(
                out.status.success(),
                "failed for sql=`{sql}` table=`{table}` threads={threads}: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            assert_eq!(
                String::from_utf8(out.stdout).unwrap(),
                expected,
                "mismatch for sql=`{sql}` table=`{table}` threads={threads}"
            );
        }
    }

    // BOM-only and BOM+whitespace files yield 0 rows cleanly.
    for (name, bytes) in [
        ("bom_only.jsonl", b"\xef\xbb\xbf".as_slice()),
        ("bom_ws.jsonl", b"\xef\xbb\xbf\n  \r\n"),
    ] {
        let p = dir.path().join(name);
        std::fs::write(&p, bytes).unwrap();
        let spec = format!("it:jsonl={}", p.display());
        let out = run_cli(
            &[
                "query",
                "--output",
                "ndjson",
                "--table",
                &spec,
                "SELECT count(*) AS n FROM it",
            ],
            None,
        );
        assert!(out.status.success(), "{name}: {}", String::from_utf8_lossy(&out.stderr));
        assert_eq!(String::from_utf8(out.stdout).unwrap(), "{\"n\":0}\n");
    }

    // Error line numbers remain physical 1-based line numbers after skipped blank lines.
    let bad = dir.path().join("bad_after_blank.jsonl");
    std::fs::write(&bad, "{\"a\":1}\n\n{bad}\n").unwrap();
    let bad_spec = format!("it:jsonl={}", bad.display());
    for threads in ["1", "4"] {
        let out = run_cli(
            &[
                "query",
                "--output",
                "ndjson",
                "--threads",
                threads,
                "--table",
                &bad_spec,
                "SELECT a FROM it",
            ],
            None,
        );
        assert!(!out.status.success());
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains(&format!("{}:3:", bad.display())),
            "expected physical line 3 in error, got: {stderr}"
        );
    }

    // BOM on line 2 (not at stream start) must still fail as invalid JSON.
    let bom_line2 = dir.path().join("bom_line2.jsonl");
    std::fs::write(&bom_line2, b"{\"a\":1}\n\xef\xbb\xbf{\"a\":2}\n").unwrap();
    let bom2_spec = format!("it:jsonl={}", bom_line2.display());
    let out = run_cli(
        &["query", "--output", "ndjson", "--table", &bom2_spec, "SELECT a FROM it"],
        None,
    );
    assert!(!out.status.success(), "BOM on line 2 must be rejected");
}

#[test]
fn combined_and_clf_accept_dash_request_and_escaped_quotes() {
    let dir = tempfile::tempdir().unwrap();
    let combined_log = concat!(
        "127.0.0.1 - alice [10/Oct/2000:13:55:36 -0700] \"GET /ok HTTP/1.1\" 200 123 \"https://ex.com\" \"Mozilla/5.0\"\n",
        "127.0.0.1 - - [10/Oct/2000:13:55:37 -0700] \"-\" 408 - \"-\" \"-\"\n",
        "127.0.0.1 - - [10/Oct/2000:13:55:38 -0700] \"\" 400 0 \"-\" \"-\"\n",
        "127.0.0.1 - - [10/Oct/2000:13:55:39 -0700] \"GET /legacy\" 200 42 \"-\" \"Bot \\\"Quoted\\\"/1.0\"\n",
        "127.0.0.1 - - [10/Oct/2000:13:55:40 -0700] \"POST /api HTTP/2\" 201 55 \"https://ex.com/?q=\\\"x\\\"\" \"curl/8.0\"\n",
    );
    let combined_path = dir.path().join("access.log");
    std::fs::write(&combined_path, combined_log).unwrap();
    let spec = format!("it:combined={}", combined_path.display());

    let sql = "SELECT method, path, protocol, status, body_bytes_sent, referer, user_agent FROM it";
    let expected = concat!(
        "{\"method\":\"GET\",\"path\":\"/ok\",\"protocol\":\"HTTP/1.1\",\"status\":200,\"body_bytes_sent\":123,\"referer\":\"https://ex.com\",\"user_agent\":\"Mozilla/5.0\"}\n",
        "{\"method\":null,\"path\":null,\"protocol\":null,\"status\":408,\"body_bytes_sent\":null,\"referer\":\"-\",\"user_agent\":\"-\"}\n",
        "{\"method\":null,\"path\":null,\"protocol\":null,\"status\":400,\"body_bytes_sent\":0,\"referer\":\"-\",\"user_agent\":\"-\"}\n",
        "{\"method\":\"GET\",\"path\":\"/legacy\",\"protocol\":null,\"status\":200,\"body_bytes_sent\":42,\"referer\":\"-\",\"user_agent\":\"Bot \\\\\\\"Quoted\\\\\\\"/1.0\"}\n",
        "{\"method\":\"POST\",\"path\":\"/api\",\"protocol\":\"HTTP/2\",\"status\":201,\"body_bytes_sent\":55,\"referer\":\"https://ex.com/?q=\\\\\\\"x\\\\\\\"\",\"user_agent\":\"curl/8.0\"}\n",
    );

    for (table, stdin_data, threads) in [
        (spec.as_str(), None, "1"),
        (spec.as_str(), None, "4"),
        ("it:combined=stdin", Some(combined_log.as_bytes()), "1"),
    ] {
        let out = run_cli(
            &[
                "query",
                "--output",
                "ndjson",
                "--threads",
                threads,
                "--table",
                table,
                sql,
            ],
            stdin_data,
        );
        assert!(
            out.status.success(),
            "combined failed ({table}, t={threads}): {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(String::from_utf8(out.stdout).unwrap(), expected);
    }

    // CLF with "-" request (408 timeout)
    let clf_log = concat!(
        "127.0.0.1 - - [10/Oct/2000:13:55:36 -0700] \"-\" 408 -\n",
        "127.0.0.1 - - [10/Oct/2000:13:55:37 -0700] \"GET /a HTTP/1.1\" 200 10\n",
    );
    let clf_path = dir.path().join("clf.log");
    std::fs::write(&clf_path, clf_log).unwrap();
    let clf_spec = format!("it:clf={}", clf_path.display());
    let out = run_cli(
        &[
            "query",
            "--output",
            "ndjson",
            "--table",
            &clf_spec,
            "SELECT method, status FROM it",
        ],
        None,
    );
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    assert_eq!(
        String::from_utf8(out.stdout).unwrap(),
        "{\"method\":null,\"status\":408}\n{\"method\":\"GET\",\"status\":200}\n"
    );
}

#[test]
fn on_error_skip_recovers_from_malformed_lines_across_formats_and_pipelines() {
    let dir = tempfile::tempdir().unwrap();

    // 1. JSONL with corrupt middle line, invalid UTF-8 line, and truncated last line.
    let jsonl_bytes: Vec<u8> = [
        &b"{\"id\":1,\"v\":10}\n"[..],
        b"{corrupt json\n",
        b"{\"id\":2,\"v\":20}\n",
        b"{\"bad\":\"\xff\"}\n",
        b"{\"id\":3,\"v\":30}\n",
        b"{\"id\":4,\"v\":", // truncated trailing line
    ]
    .concat();
    let jsonl_path = dir.path().join("mixed.jsonl");
    let jsonl_gz = dir.path().join("mixed.jsonl.gz");
    std::fs::write(&jsonl_path, &jsonl_bytes).unwrap();
    write_gzip(&jsonl_gz, &jsonl_bytes);

    let jsonl_spec = format!("it:jsonl={}", jsonl_path.display());
    let jsonl_gz_spec = format!("it:jsonl={}", jsonl_gz.display());

    // Default (`--on-error fail`) must still fail.
    let fail_out = run_cli(
        &[
            "query",
            "--output",
            "ndjson",
            "--table",
            &jsonl_spec,
            "SELECT id FROM it",
        ],
        None,
    );
    assert!(!fail_out.status.success());

    // `--on-error skip` skips all 3 bad lines across batch, parallel, star, stdin, and gzip.
    for (sql, expected) in [
        (
            "SELECT id, v FROM it ORDER BY id ASC",
            "{\"id\":1,\"v\":10}\n{\"id\":2,\"v\":20}\n{\"id\":3,\"v\":30}\n",
        ),
        (
            "SELECT * FROM it",
            "{\"id\":1,\"v\":10}\n{\"id\":2,\"v\":20}\n{\"id\":3,\"v\":30}\n",
        ),
        ("SELECT count(*) AS n, sum(v) AS s FROM it", "{\"n\":3,\"s\":60}\n"),
    ] {
        for (table, stdin_data, threads) in [
            (jsonl_spec.as_str(), None, "1"),
            (jsonl_spec.as_str(), None, "4"),
            (jsonl_gz_spec.as_str(), None, "2"),
            ("it:jsonl=stdin", Some(jsonl_bytes.as_slice()), "1"),
        ] {
            let out = run_cli(
                &[
                    "query",
                    "--output",
                    "ndjson",
                    "--on-error",
                    "skip",
                    "--threads",
                    threads,
                    "--table",
                    table,
                    sql,
                ],
                stdin_data,
            );
            assert!(
                out.status.success(),
                "skip failed for `{sql}` ({table}, t={threads}): {}",
                String::from_utf8_lossy(&out.stderr)
            );
            assert_eq!(String::from_utf8(out.stdout).unwrap(), expected);
            let stderr = String::from_utf8_lossy(&out.stderr);
            assert!(
                stderr.contains("skipped 3 malformed lines"),
                "expected skip warning on stderr for `{sql}` ({table}, t={threads}), got: {stderr:?}"
            );
        }
    }

    // 2. Combined regex log with 2 malformed lines.
    let combined_path = dir.path().join("bad_combined.log");
    std::fs::write(
        &combined_path,
        concat!(
            "127.0.0.1 - - [10/Oct/2000:13:55:36 -0700] \"GET /a HTTP/1.1\" 200 10 \"-\" \"ua\"\n",
            "not a valid log line\n",
            "127.0.0.1 - - [99/Oct/2000:13:55:36 -0700] \"GET /b HTTP/1.1\" 200 10 \"-\" \"ua\"\n",
            "127.0.0.1 - - [10/Oct/2000:13:55:38 -0700] \"GET /c HTTP/1.1\" 404 20 \"-\" \"ua\"\n",
        ),
    )
    .unwrap();
    let comb_spec = format!("it:combined={}", combined_path.display());
    for threads in ["1", "4"] {
        let out = run_cli(
            &[
                "query",
                "--output",
                "ndjson",
                "--on-error",
                "skip",
                "--threads",
                threads,
                "--table",
                &comb_spec,
                "SELECT path, status FROM it",
            ],
            None,
        );
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
        assert_eq!(
            String::from_utf8(out.stdout).unwrap(),
            "{\"path\":\"/a\",\"status\":200}\n{\"path\":\"/c\",\"status\":404}\n"
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(stderr.contains("skipped 2 malformed lines"), "got: {stderr:?}");
    }

    // 3. Fixed format (ELB) with 1 bad integer line.
    let elb_path = dir.path().join("bad_elb.log");
    std::fs::write(
        &elb_path,
        concat!(
            "2019-06-07T18:45:33.559871Z elb1 78.168.134.92:4586 10.0.0.215:80 0.000036 0.001035 0.000025 200 200 0 100 \"GET https://example.com:443/a HTTP/1.1\" \"ua\" - - - \"-\"\n",
            "2019-06-07T18:45:34.559871Z elb1 78.168.134.92:4586 10.0.0.215:80 0.000036 0.001035 0.000025 200 200 0 NOTANINT \"GET https://example.com:443/b HTTP/1.1\" \"ua\" - - - \"-\"\n",
            "2019-06-07T18:45:35.559871Z elb1 78.168.134.92:4586 10.0.0.215:80 0.000036 0.001035 0.000025 200 200 0 250 \"GET https://example.com:443/c HTTP/1.1\" \"ua\" - - - \"-\"\n",
        ),
    )
    .unwrap();
    let elb_spec = format!("it:elb={}", elb_path.display());
    for (table, stdin_data) in [
        (elb_spec.as_str(), None),
        ("it:elb=stdin", Some(std::fs::read(&elb_path).unwrap())),
    ] {
        let out = run_cli(
            &[
                "query",
                "--output",
                "ndjson",
                "--on-error",
                "skip",
                "--table",
                table,
                "SELECT sum(sent_bytes) AS total FROM it",
            ],
            stdin_data.as_deref(),
        );
        assert!(
            out.status.success(),
            "{table}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(String::from_utf8(out.stdout).unwrap(), "{\"total\":350}\n");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(stderr.contains("skipped 1 malformed line"), "{table}: got {stderr:?}");
    }

    // 4. CSV with malformed record (invalid quote).
    let csv_path = dir.path().join("bad.csv");
    std::fs::write(&csv_path, "a,b\n1,ok\n2,bad\"quote\n3,good\n").unwrap();
    let csv_spec = format!("it:csv={}", csv_path.display());
    for (table, stdin_data) in [
        (csv_spec.as_str(), None),
        ("it:csv=stdin", Some(b"a,b\n1,ok\n2,bad\"quote\n3,good\n".as_slice())),
    ] {
        let out = run_cli(
            &[
                "query",
                "--output",
                "ndjson",
                "--on-error",
                "skip",
                "--table",
                table,
                "SELECT a, b FROM it ORDER BY a ASC",
            ],
            stdin_data,
        );
        assert!(
            out.status.success(),
            "{table}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(
            String::from_utf8(out.stdout).unwrap(),
            "{\"a\":1,\"b\":\"ok\"}\n{\"a\":3,\"b\":\"good\"}\n"
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(stderr.contains("skipped 1 malformed line"), "{table}: got {stderr:?}");
    }

    // 5. Clean input with `--on-error skip` writes nothing to stderr.
    let clean = dir.path().join("clean.jsonl");
    std::fs::write(&clean, "{\"a\":1}\n").unwrap();
    let clean_spec = format!("it:jsonl={}", clean.display());
    let out = run_cli(
        &[
            "query",
            "--output",
            "ndjson",
            "--on-error",
            "skip",
            "--table",
            &clean_spec,
            "SELECT a FROM it",
        ],
        None,
    );
    assert!(out.status.success());
    assert!(
        out.stderr.is_empty(),
        "expected empty stderr on clean file, got: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    // 6. Runtime query errors (not reader errors) still fail even under `--on-error skip`.
    let runtime_err = dir.path().join("runtime_err.jsonl");
    std::fs::write(&runtime_err, "{\"x\":\"abc\"}\n").unwrap();
    let rt_spec = format!("it:jsonl={}", runtime_err.display());
    let out = run_cli(
        &[
            "query",
            "--output",
            "ndjson",
            "--on-error",
            "skip",
            "--table",
            &rt_spec,
            "SELECT x + 1 FROM it",
        ],
        None,
    );
    assert!(
        !out.status.success(),
        "runtime type error must not be swallowed by --on-error skip"
    );

    // 7. Invalid `--on-error` value fails cleanly; SQL comment query works with `--on-error skip`.
    let bad_flag = run_cli(
        &[
            "query",
            "--on-error",
            "bogus",
            "--table",
            &clean_spec,
            "SELECT a FROM it",
        ],
        None,
    );
    assert!(!bad_flag.status.success());
    let comment_out = run_cli(
        &[
            "query",
            "--output",
            "ndjson",
            "--on-error",
            "skip",
            "--table",
            &jsonl_spec,
            "-- leading comment\nSELECT count(*) AS n FROM it",
        ],
        None,
    );
    assert!(
        comment_out.status.success(),
        "{}",
        String::from_utf8_lossy(&comment_out.stderr)
    );
    assert_eq!(String::from_utf8(comment_out.stdout).unwrap(), "{\"n\":3}\n");
}

#[test]
fn s3_and_squid_typed_fields_fail_and_skip_across_pipelines() {
    let dir = tempfile::tempdir().unwrap();

    // S3: bad timestamp on line 2, bad bytes_sent on line 3, valid dash placeholders on line 4.
    let s3_data = concat!(
        "o1 bkt [06/Feb/2019:00:00:38 +0000] 1.2.3.4 o1 R1 REST.GET.OBJECT k1 \"GET /k1 HTTP/1.1\" 200 - 100 100 10 5 \"-\" \"ua\" - h1 SigV4 c a h t\n",
        "o1 bkt [99/Feb/2019:00:00:38 +0000] 1.2.3.4 o1 R2 REST.GET.OBJECT k2 \"GET /k2 HTTP/1.1\" 200 - 200 200 20 5 \"-\" \"ua\" - h2 SigV4 c a h t\n",
        "o1 bkt [06/Feb/2019:00:01:00 +0000] 1.2.3.4 o1 R3 REST.GET.OBJECT k3 \"GET /k3 HTTP/1.1\" 200 - NOTINT 300 30 5 \"-\" \"ua\" - h3 SigV4 c a h t\n",
        "o1 bkt [06/Feb/2019:00:02:00 +0000] 1.2.3.4 o1 R4 REST.PUT.OBJECT k4 \"PUT /k4 HTTP/1.1\" 200 - - 400 40 - \"-\" \"ua\" - h4 SigV4 c a h t\n",
    );
    let s3_path = dir.path().join("bad_s3.log");
    std::fs::write(&s3_path, s3_data).unwrap();
    let s3_spec = format!("it:s3={}", s3_path.display());

    // Default `--on-error fail` fails on both file (batch) and stdin (row oracle).
    for (table, stdin_data) in [(s3_spec.as_str(), None), ("it:s3=stdin", Some(s3_data.as_bytes()))] {
        let out = run_cli(
            &[
                "query",
                "--output",
                "ndjson",
                "--table",
                table,
                "SELECT time, bytes_sent FROM it",
            ],
            stdin_data,
        );
        assert!(!out.status.success(), "{table}: expected fail on malformed S3 line");
    }

    // `--on-error skip` skips both malformed lines across file (1 & 4 threads) and stdin.
    for (table, stdin_data, threads) in [
        (s3_spec.as_str(), None, "1"),
        (s3_spec.as_str(), None, "4"),
        ("it:s3=stdin", Some(s3_data.as_bytes()), "1"),
    ] {
        let out = run_cli(
            &[
                "query",
                "--output",
                "ndjson",
                "--on-error",
                "skip",
                "--threads",
                threads,
                "--table",
                table,
                "SELECT time_bucket('5 minutes', time) tb, sum(bytes_sent) total_sent, sum(object_size) total_obj, count(*) cnt FROM it WHERE http_status = 200 GROUP BY tb",
            ],
            stdin_data,
        );
        assert!(
            out.status.success(),
            "s3 skip ({table}, t={threads}): {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(
            String::from_utf8(out.stdout).unwrap(),
            "{\"tb\":\"2019-02-06 00:00:00 +00:00\",\"total_sent\":100,\"total_obj\":500,\"cnt\":2}\n"
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(stderr.contains("skipped 2 malformed lines"), "{table}: got {stderr:?}");
    }

    // Squid: bad epoch on line 2, bad bytes on line 3, valid dash elapsed/bytes on line 4.
    let squid_data = concat!(
        "1515734740.494 10 [10.0.0.1] TCP_MISS/200 1000 GET http://a.com/ - DIRECT/1.1.1.1 text/html\n",
        "not_an_epoch   20 [10.0.0.2] TCP_MISS/200 2000 GET http://b.com/ - DIRECT/1.1.1.2 text/html\n",
        "1515734742.000 30 [10.0.0.3] TCP_MISS/200 BADB GET http://c.com/ - DIRECT/1.1.1.3 text/html\n",
        "1515734743.500 -  [10.0.0.4] TCP_MISS/200 -    GET http://d.com/ - DIRECT/1.1.1.4 text/html\n",
    );
    let squid_path = dir.path().join("bad_squid.log");
    std::fs::write(&squid_path, squid_data).unwrap();
    let squid_spec = format!("it:squid={}", squid_path.display());

    for (table, stdin_data) in [
        (squid_spec.as_str(), None),
        ("it:squid=stdin", Some(squid_data.as_bytes())),
    ] {
        let out = run_cli(
            &[
                "query",
                "--output",
                "ndjson",
                "--table",
                table,
                "SELECT timestamp, bytes FROM it",
            ],
            stdin_data,
        );
        assert!(!out.status.success(), "{table}: expected fail on malformed Squid line");
    }

    for (table, stdin_data, threads) in [
        (squid_spec.as_str(), None, "1"),
        (squid_spec.as_str(), None, "4"),
        ("it:squid=stdin", Some(squid_data.as_bytes()), "1"),
    ] {
        let out = run_cli(
            &[
                "query",
                "--output",
                "ndjson",
                "--on-error",
                "skip",
                "--threads",
                threads,
                "--table",
                table,
                "SELECT time_bucket('1 minute', timestamp) bucket, sum(bytes) total_bytes, sum(elapsed) total_ms, count(*) cnt FROM it GROUP BY bucket",
            ],
            stdin_data,
        );
        assert!(
            out.status.success(),
            "squid skip ({table}, t={threads}): {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(
            String::from_utf8(out.stdout).unwrap(),
            "{\"bucket\":\"2018-01-12 05:25:00 +00:00\",\"total_bytes\":1000,\"total_ms\":10,\"cnt\":2}\n"
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(stderr.contains("skipped 2 malformed lines"), "{table}: got {stderr:?}");
    }
}

/// Regression 4.5a: `--on-error skip` does not double-count skipped lines when a join's
/// speculative build (left-side build or parallel right-side build) retries on fallback.
#[test]
fn on_error_skip_does_not_double_count_on_join_build_retry() {
    let dir = tempfile::tempdir().unwrap();
    let l = dir.path().join("l.jsonl");
    let r = dir.path().join("r.jsonl");
    let mut lb = String::new();
    for i in 0..1_000 {
        lb.push_str(&format!("{{\"k\":{i}}}\n"));
    }
    lb.push_str("BAD\n");
    let mut rb = String::new();
    for i in 0..4_000 {
        rb.push_str(&format!("{{\"k\":{},\"v\":\"{}\"}}\n", i % 1_000, "x".repeat(90)));
    }
    rb.push_str("BAD_R\n");
    std::fs::write(&l, &lb).unwrap();
    std::fs::write(&r, &rb).unwrap();
    let l_spec = format!("l:jsonl={}", l.display());
    let r_spec = format!("r:jsonl={}", r.display());
    let sql = "select count(*) as n from l join r on l.k = r.k and r.v <> ''";

    for (threads, budget) in [("1", None), ("1", Some("256KiB")), ("4", Some("256KiB"))] {
        let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_logq"));
        cmd.env("LOGQ_PARALLEL_SCAN_MIN_BYTES", "1");
        cmd.args([
            "query",
            "--output",
            "ndjson",
            "--on-error",
            "skip",
            "--threads",
            threads,
        ]);
        if let Some(mem) = budget {
            cmd.args(["--max-memory", mem]);
        }
        cmd.args(["--table", &l_spec, "--table", &r_spec, sql]);
        let out = cmd.output().unwrap();
        assert!(
            out.status.success(),
            "t={threads} b={budget:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "{\"n\":4000}");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("skipped 2 malformed lines"),
            "t={threads} b={budget:?}: expected 2 skipped lines, got {stderr:?}"
        );
    }
}

/// Regression 3.6: row-pipeline `GroupByStream` spills under `--max-memory` (grouped over
/// `LIMIT` subquery or `UNNEST`, and ungrouped `COUNT(DISTINCT)`).
#[test]
fn row_pipeline_group_by_spills_under_max_memory() {
    let dir = tempfile::tempdir().unwrap();
    let g = dir.path().join("g.jsonl");
    let mut gb = String::new();
    for i in 0..5_000 {
        gb.push_str(&format!("{{\"id\":{i},\"k\":{},\"t\":[\"tag-{i}\"]}}\n", i % 7));
    }
    std::fs::write(&g, &gb).unwrap();
    let g_spec = format!("g:jsonl={}", g.display());

    let cases = [
        (
            "select id, count(*) as n from (select id, k from g limit 5000) q group by id",
            "512KiB",
            5_000usize,
        ),
        (
            "select tag, count(*) as n from g, g.t as tag group by tag",
            "256KiB",
            5_000usize,
        ),
        (
            "select count(distinct id) as n from (select id from g limit 5000) q",
            "256KiB",
            1usize,
        ),
    ];
    for &(sql, mem, expected_rows) in &cases {
        let out = run_cli(
            &[
                "query",
                "--output",
                "ndjson",
                "--threads",
                "1",
                "--max-memory",
                mem,
                "--table",
                &g_spec,
                sql,
            ],
            None,
        );
        assert!(
            out.status.success(),
            "`{sql}` @ {mem} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let lines: Vec<&str> = std::str::from_utf8(&out.stdout).unwrap().lines().collect();
        assert_eq!(lines.len(), expected_rows, "`{sql}` @ {mem}");
        if expected_rows == 1 {
            assert_eq!(lines[0], "{\"n\":5000}");
        }
    }
}
