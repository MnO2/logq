//! Standard input runs on the batch and parallel pipelines for JSONL, CSV/TSV and regex
//! formats, read once by a stream source, and answers byte for byte as a file of the same
//! bytes does, errors and `LIMIT` included. Fixed formats keep the row reader on stdin.

use std::io::Write;
use std::process::{Command, Stdio};

fn run(args: &[&str], stdin: Option<&[u8]>) -> std::process::Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args(args)
        // The other integration tests keep stdin on the row reader (`.cargo/config.toml`).
        .env_remove("LOGQ_STDIN_ROW_READER")
        .stdin(if stdin.is_some() { Stdio::piped() } else { Stdio::null() })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    // Feed stdin from another thread while the output is read, so that neither pipe fills up
    // and blocks the other. A query that stops early (LIMIT, an error) may close stdin first.
    let writer = stdin.map(|bytes| {
        let mut pipe = child.stdin.take().unwrap();
        let bytes = bytes.to_vec();
        std::thread::spawn(move || {
            let _ = pipe.write_all(&bytes);
        })
    });
    let output = child.wait_with_output().unwrap();
    if let Some(writer) = writer {
        writer.join().unwrap();
    }
    output
}

fn jsonl_rows(count: usize) -> Vec<u8> {
    let mut out = Vec::new();
    for i in 0..count {
        writeln!(
            out,
            r#"{{"k":{},"s":"s{}","f":{}.5,"pad":"{}"}}"#,
            i % 7,
            i % 13,
            i % 5,
            "p".repeat(i % 40)
        )
        .unwrap();
    }
    out
}

/// Every query answers the same from stdin as from a file of the same bytes, on one thread
/// and on four, in every output format; stdin's plan is the batch pipeline.
#[test]
fn stdin_answers_like_a_file() {
    let dir = tempfile::tempdir().unwrap();
    let jsonl = jsonl_rows(60_000);
    let mut csv = b"k,s,f\n".to_vec();
    for i in 0..60_000 {
        writeln!(csv, "{},\"s,{}\",{}.25", i % 7, i % 13, i % 5).unwrap();
    }
    let jsonl_path = dir.path().join("t.jsonl");
    let csv_path = dir.path().join("t.csv");
    std::fs::write(&jsonl_path, &jsonl).unwrap();
    std::fs::write(&csv_path, &csv).unwrap();
    let queries = [
        "select count(*) as n from it",
        "select k, count(*) as n, sum(f) as t, min(s) as m from it group by k",
        "select s, k from it where k = 3 and s <> 's0'",
        "select k, f from it order by f desc, k limit 5",
        "select distinct s from it",
        "select s from it limit 3",
        "select count(distinct s) as n from it where k > 2",
    ];
    for (format, path, bytes) in [("jsonl", &jsonl_path, &jsonl), ("csv", &csv_path, &csv)] {
        for sql in queries {
            for threads in ["1", "4"] {
                for output in ["json", "csv", "ndjson"] {
                    let from_file = run(
                        &[
                            "query",
                            "--output",
                            output,
                            "--threads",
                            threads,
                            "--table",
                            &format!("it:{format}={}", path.display()),
                            sql,
                        ],
                        None,
                    );
                    let from_stdin = run(
                        &[
                            "query",
                            "--output",
                            output,
                            "--threads",
                            threads,
                            "--table",
                            &format!("it:{format}=stdin"),
                            sql,
                        ],
                        Some(bytes),
                    );
                    assert!(
                        from_file.status.success(),
                        "{}",
                        String::from_utf8_lossy(&from_file.stderr)
                    );
                    assert!(
                        from_stdin.status.success(),
                        "{format} {sql}: {}",
                        String::from_utf8_lossy(&from_stdin.stderr)
                    );
                    assert_eq!(
                        from_stdin.stdout, from_file.stdout,
                        "{format}, {threads} threads, {output}: {sql}"
                    );
                }
            }
            let plan = run(&["explain", "--table", &format!("it:{format}=stdin"), sql], None);
            let plan_text = String::from_utf8_lossy(&plan.stdout);
            if sql == "select s from it limit 3" {
                assert!(
                    plan_text.starts_with("Execution pipeline: row\n"),
                    "prefix LIMIT on stdin should stay demand-driven on row pipeline ({format} {sql}): {plan_text}"
                );
            } else {
                assert!(
                    plan_text.starts_with("Execution pipeline: batch\n"),
                    "{format} {sql}: {plan_text}"
                );
            }
        }
    }
}

/// A bad line fails stdin at the same row, with the same rows written before it, as a file;
/// parallel stdin reads through a stream source.
#[test]
fn stdin_fails_like_a_file_and_reads_in_parallel() {
    let dir = tempfile::tempdir().unwrap();
    let mut bytes = jsonl_rows(30_000);
    bytes.extend_from_slice(b"{\"k\": oops}\n");
    bytes.extend_from_slice(&jsonl_rows(30_000));
    let path = dir.path().join("bad.jsonl");
    std::fs::write(&path, &bytes).unwrap();
    for threads in ["1", "4"] {
        for sql in ["select k, s from it", "select k, count(*) as n from it group by k"] {
            let from_file = run(
                &[
                    "query",
                    "--output",
                    "ndjson",
                    "--threads",
                    threads,
                    "--table",
                    &format!("it:jsonl={}", path.display()),
                    sql,
                ],
                None,
            );
            let from_stdin = run(
                &[
                    "query",
                    "--output",
                    "ndjson",
                    "--threads",
                    threads,
                    "--table",
                    "it:jsonl=stdin",
                    sql,
                ],
                Some(&bytes),
            );
            assert!(!from_file.status.success() && !from_stdin.status.success(), "{sql}");
            assert_eq!(from_stdin.stdout, from_file.stdout, "{threads} threads: {sql}");
            let file_err = String::from_utf8_lossy(&from_file.stderr);
            let stdin_err = String::from_utf8_lossy(&from_stdin.stderr);
            assert!(
                file_err.contains(&format!("{}:30001: invalid JSON input", path.display())),
                "{threads} threads ({sql}): {file_err}"
            );
            assert!(
                stdin_err.contains("stdin:30001: invalid JSON input"),
                "{threads} threads ({sql}): {stdin_err}"
            );
            assert_eq!(
                stdin_err,
                file_err.replace(&path.display().to_string(), "stdin"),
                "{threads} threads: {sql}"
            );
        }
    }
    let plan = run(
        &[
            "explain",
            "--analyze",
            "--threads",
            "4",
            "--table",
            "it:jsonl=stdin",
            "select k, count(*) as n from it group by k",
        ],
        Some(&jsonl_rows(20_000)),
    );
    let plan = String::from_utf8_lossy(&plan.stdout);
    assert!(plan.contains("source ChunkedStream"), "{plan}");
}

/// Fixed formats (`elb`, `alb`, `s3`, `squid`) now share one unified tokenizer and quote-stripping
/// rule across row and batch scans, run in batches on stdin, and return identical unquoted strings
/// regardless of input source (file vs stdin) or query expression (`user_agent` vs `upper(user_agent)`).
#[test]
fn fixed_formats_run_in_batches_on_stdin_with_consistent_unquoted_strings() {
    let plan = run(
        &["explain", "--table", "it:elb=stdin", "select elb_status_code from it"],
        None,
    );
    let plan = String::from_utf8_lossy(&plan.stdout);
    assert!(plan.starts_with("Execution pipeline: batch\n"), "{plan}");

    let elb_bytes = std::fs::read("data/AWSELB.log").unwrap();
    for sql in [
        "select count(*) as n from it where user_agent like '\"%'",
        "select user_agent from it limit 5",
        "select upper(user_agent) as ua from it limit 5",
        "select upper(user_agent) as ua from it where elb_status_code = '200' limit 5",
    ] {
        for threads in ["1", "4"] {
            let from_file = run(
                &[
                    "query",
                    "--output",
                    "json",
                    "--threads",
                    threads,
                    "--table",
                    "it:elb=data/AWSELB.log",
                    sql,
                ],
                None,
            );
            let from_stdin = run(
                &[
                    "query",
                    "--output",
                    "json",
                    "--threads",
                    threads,
                    "--table",
                    "it:elb=stdin",
                    sql,
                ],
                Some(&elb_bytes),
            );
            assert!(
                from_file.status.success(),
                "{}",
                String::from_utf8_lossy(&from_file.stderr)
            );
            assert!(
                from_stdin.status.success(),
                "{}",
                String::from_utf8_lossy(&from_stdin.stderr)
            );
            assert_eq!(from_stdin.stdout, from_file.stdout, "threads={threads}: {sql}");
        }
    }
    // Verify `user_agent like '"%'` is strictly 0 rows on both file and stdin.
    let quoted_count = run(
        &[
            "query",
            "--output",
            "json",
            "--table",
            "it:elb=stdin",
            "select count(*) as n from it where user_agent like '\"%'",
        ],
        Some(&elb_bytes),
    );
    assert_eq!(String::from_utf8_lossy(&quoted_count.stdout).trim(), r#"[{"n":0}]"#);
}

/// Standard input transparently auto-decompresses gzip (including concatenated multi-member gzip)
/// and zstd streams across JSONL, CSV, and ALB formats on both 1-thread and parallel batch paths,
/// as well as when forced onto the row reader via `LOGQ_STDIN_ROW_READER`.
#[test]
fn stdin_auto_decompresses_gzip_and_zstd_streams() {
    use flate2::Compression;
    use flate2::write::GzEncoder;

    let alb_bytes = std::fs::read("data/AWSALB.log").unwrap();
    let jsonl = jsonl_rows(5_000);
    let mut csv = b"k,s,f\n".to_vec();
    for i in 0..5_000 {
        writeln!(csv, "{},\"s,{}\",{}.25", i % 7, i % 13, i % 5).unwrap();
    }

    let gzip_two_members = |plain: &[u8]| -> Vec<u8> {
        let mid = plain.len() / 2;
        let mut out = Vec::new();
        for part in [&plain[..mid], &plain[mid..]] {
            let mut enc = GzEncoder::new(Vec::new(), Compression::fast());
            enc.write_all(part).unwrap();
            out.extend_from_slice(&enc.finish().unwrap());
        }
        out
    };
    let zstd_compress = |plain: &[u8]| -> Vec<u8> { zstd::stream::encode_all(plain, 1).unwrap() };

    let dir = tempfile::tempdir().unwrap();
    let jsonl_path = dir.path().join("t.jsonl");
    let csv_path = dir.path().join("t.csv");
    std::fs::write(&jsonl_path, &jsonl).unwrap();
    std::fs::write(&csv_path, &csv).unwrap();

    for (format, file_arg, plain, sql) in [
        (
            "jsonl",
            format!("it:jsonl={}", jsonl_path.display()),
            jsonl.as_slice(),
            "select k, count(*) as n, sum(f) as s from it group by k order by k asc",
        ),
        (
            "csv",
            format!("it:csv={}", csv_path.display()),
            csv.as_slice(),
            "select k, count(*) as n from it group by k order by k asc",
        ),
        (
            "alb",
            "it:alb=data/AWSALB.log".to_string(),
            alb_bytes.as_slice(),
            "select type, user_agent, sent_bytes from it order by sent_bytes desc",
        ),
    ] {
        let expected = run(
            &["query", "--output", "json", "--threads", "4", "--table", &file_arg, sql],
            None,
        );
        assert!(
            expected.status.success(),
            "{}",
            String::from_utf8_lossy(&expected.stderr)
        );

        for (codec, compressed) in [("gzip", gzip_two_members(plain)), ("zstd", zstd_compress(plain))] {
            for threads in ["1", "4"] {
                let actual = run(
                    &[
                        "query",
                        "--output",
                        "json",
                        "--threads",
                        threads,
                        "--table",
                        &format!("it:{format}=stdin"),
                        sql,
                    ],
                    Some(&compressed),
                );
                assert!(
                    actual.status.success(),
                    "{format} {codec} threads={threads}: {}",
                    String::from_utf8_lossy(&actual.stderr)
                );
                assert_eq!(actual.stdout, expected.stdout, "{format} {codec} threads={threads}");
            }

            // Also verify compressed stdin works on the row reader (`LOGQ_STDIN_ROW_READER=1`).
            let mut child = Command::new(env!("CARGO_BIN_EXE_logq"))
                .args([
                    "query",
                    "--output",
                    "json",
                    "--threads",
                    "1",
                    "--table",
                    &format!("it:{format}=stdin"),
                    sql,
                ])
                .env("LOGQ_STDIN_ROW_READER", "1")
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap();
            let data = compressed.clone();
            let mut pipe = child.stdin.take().unwrap();
            let writer = std::thread::spawn(move || {
                let _ = pipe.write_all(&data);
            });
            let row_out = child.wait_with_output().unwrap();
            writer.join().unwrap();
            assert!(
                row_out.status.success(),
                "{format} {codec} row: {}",
                String::from_utf8_lossy(&row_out.stderr)
            );
            assert_eq!(row_out.stdout, expected.stdout, "{format} {codec} row");
        }
    }
}

/// A `pzstd`-style zstd stream starting with a skippable frame (`50 2a 4d 18`) must be
/// auto-decompressed on stdin just like a standard zstd frame (`28 b5 2f fd`).
#[test]
fn stdin_auto_decompresses_zstd_skippable_frame_like_pzstd() {
    let plain = b"{\"k\":1,\"s\":\"a\"}\n{\"k\":2,\"s\":\"b\"}\n{\"k\":3,\"s\":\"c\"}\n";
    let mut pzstd_bytes = vec![0x50, 0x2a, 0x4d, 0x18, 0x04, 0x00, 0x00, 0x00, b'p', b'z', b's', b't'];
    pzstd_bytes.extend_from_slice(&zstd::stream::encode_all(&plain[..], 1).unwrap());

    for threads in ["1", "4"] {
        let out = run(
            &[
                "query",
                "--output",
                "json",
                "--threads",
                threads,
                "--table",
                "it:jsonl=stdin",
                "select sum(k) as total from it",
            ],
            Some(&pzstd_bytes),
        );
        assert!(
            out.status.success(),
            "pzstd stdin threads={threads} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), r#"[{"total":6}]"#);
    }
}

/// Prefix `LIMIT` on stdin (`tail -f access.log | logq '... limit 3'`) — including `INTERSECT`
/// and `EXCEPT` over an in-memory right table — must exit as soon as `k` rows arrive without
/// waiting for EOF or a full batch/chunk, both under the default CLI environment (clearing any
/// inherited `LOGQ_STDIN_ROW_READER` from `.cargo/config.toml`) and when row reading is forced.
#[test]
fn stdin_prefix_limit_exits_immediately_on_open_pipe() {
    let dir = tempfile::tempdir().unwrap();
    let b_path = dir.path().join("b.jsonl");
    std::fs::write(&b_path, "{\"id\":2}\n").unwrap();
    let b_arg = format!("b:jsonl={}", b_path.display());

    let elb_lines: Vec<String> = std::fs::read_to_string("data/AWSELB.log")
        .unwrap()
        .lines()
        .take(5)
        .map(String::from)
        .collect();
    let elb_payload = format!("{}\n", elb_lines.join("\n"));
    let jsonl_payload = "{\"k\":1}\n{\"k\":2}\n{\"k\":3}\n{\"k\":4}\n{\"k\":5}\n".to_string();
    let setop_payload = "{\"id\":2}\n{\"id\":1}\n".to_string();
    let setop_skip_payload = "{\"id\":9}\n{\"id\":2}\n".to_string();

    for force_row in [false, true] {
        for (format, sql, payload, extra_table, expected_lines) in [
            (
                "elb",
                "select elb_status_code from it limit 3",
                &elb_payload,
                None,
                3usize,
            ),
            ("jsonl", "select k from it limit 3", &jsonl_payload, None, 3),
            (
                "jsonl",
                "select id from it union select id from b limit 1",
                &setop_payload,
                Some(b_arg.as_str()),
                1,
            ),
            (
                "jsonl",
                "select id from it intersect select id from b limit 1",
                &setop_payload,
                Some(b_arg.as_str()),
                1,
            ),
            (
                "jsonl",
                "select id from it intersect all select id from b limit 1",
                &setop_skip_payload,
                Some(b_arg.as_str()),
                1,
            ),
            (
                "jsonl",
                "select id from it except select id from b limit 1",
                &setop_payload,
                Some(b_arg.as_str()),
                1,
            ),
            (
                "jsonl",
                "select id from it except all select id from b limit 1",
                &setop_payload,
                Some(b_arg.as_str()),
                1,
            ),
        ] {
            let mut cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
            cmd.args([
                "query",
                "--output",
                "ndjson",
                "--threads",
                "4",
                "--table",
                &format!("it:{format}=stdin"),
            ]);
            if let Some(extra) = extra_table {
                cmd.args(["--table", extra]);
            }
            cmd.arg(sql);
            if force_row {
                cmd.env("LOGQ_STDIN_ROW_READER", "1");
            } else {
                cmd.env_remove("LOGQ_STDIN_ROW_READER");
            }
            let mut child = cmd
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap();
            let mut stdin_pipe = child.stdin.take().unwrap();
            stdin_pipe.write_all(payload.as_bytes()).unwrap();
            stdin_pipe.flush().unwrap();

            // Keep `stdin_pipe` open (simulating `tail -f`) and verify the child exits promptly.
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            let status = loop {
                if let Some(status) = child.try_wait().unwrap() {
                    break status;
                }
                if std::time::Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    panic!("{format} (force_row={force_row}) `{sql}` hung waiting for EOF on an open pipe");
                }
                std::thread::sleep(std::time::Duration::from_millis(20));
            };
            drop(stdin_pipe);
            assert!(
                status.success(),
                "{format} (force_row={force_row}) `{sql}` failed: {status:?}"
            );
            let mut stdout = String::new();
            std::io::Read::read_to_string(&mut child.stdout.take().unwrap(), &mut stdout).unwrap();
            assert_eq!(
                stdout.lines().count(),
                expected_lines,
                "{format} (force_row={force_row}) `{sql}` expected {expected_lines} rows, got:\n{stdout}"
            );
        }
    }
}

#[test]
fn parallel_hash_join_budget_fallback_does_not_reopen_stdin() {
    let dir = tempfile::tempdir().unwrap();
    let f1 = dir.path().join("a1.jsonl");
    let f2 = dir.path().join("a2.jsonl");
    let mut a1_buf = String::new();
    let mut a2_buf = String::new();
    for i in 0..5_000usize {
        a1_buf.push_str(&format!("{{\"id\":{i},\"v\":\"v{i}\"}}\n"));
    }
    for i in 5_000..10_000usize {
        a2_buf.push_str(&format!("{{\"id\":{i},\"v\":\"v{i}\"}}\n"));
    }
    std::fs::write(&f1, a1_buf.as_bytes()).unwrap();
    std::fs::write(&f2, a2_buf.as_bytes()).unwrap();

    // ~3.3 MiB of unique strings so right-side build exceeds 2 MiB budget and must spill cleanly.
    let pad = "y".repeat(300);
    let mut stdin_buf = String::new();
    for i in 0..10_000usize {
        stdin_buf.push_str(&format!("{{\"id\":{i},\"w\":\"w{i:06}_{pad}\"}}\n"));
    }

    let a_arg = format!("a:jsonl={}/a*.jsonl", dir.path().display());
    let sql = "SELECT count(b.w) AS c FROM a INNER JOIN b ON a.id = b.id";

    let ref_out = run(
        &[
            "query",
            "--output",
            "json",
            "--threads",
            "1",
            "--table",
            &a_arg,
            "--table",
            "b:jsonl=stdin",
            sql,
        ],
        Some(stdin_buf.as_bytes()),
    );
    assert!(
        ref_out.status.success(),
        "reference join failed: {}",
        String::from_utf8_lossy(&ref_out.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&ref_out.stdout).trim(), "[{\"c\":10000}]");

    let spill_out = run(
        &[
            "query",
            "--output",
            "json",
            "--threads",
            "4",
            "--max-memory",
            "2MiB",
            "--table",
            &a_arg,
            "--table",
            "b:jsonl=stdin",
            sql,
        ],
        Some(stdin_buf.as_bytes()),
    );
    assert!(
        spill_out.status.success(),
        "parallel budgeted join with stdin right side failed: {}",
        String::from_utf8_lossy(&spill_out.stderr)
    );
    assert_eq!(spill_out.stdout, ref_out.stdout);
}

#[test]
fn multi_read_stdin_parse_errors_report_stdin_origin_and_limit_zero_does_not_block() {
    // 1. Multi-read stdin parse errors must report `stdin:2`, never the internal temp file path.
    let bad_stdin = b"{\"a\":1}\n{bad\n";
    let err_out = run(
        &[
            "query",
            "--output",
            "json",
            "--table",
            "t:jsonl=stdin",
            "SELECT a FROM t UNION ALL SELECT a FROM t",
        ],
        Some(bad_stdin),
    );
    assert!(!err_out.status.success());
    let stderr = String::from_utf8_lossy(&err_out.stderr);
    assert!(stderr.contains("stdin:2:"), "expected stdin:2 in stderr, got: {stderr}");
    assert!(
        !stderr.contains("logq-stdin-"),
        "temp spool path leaked into stderr: {stderr}"
    );

    // 2. `(SELECT a FROM t LIMIT 0) UNION ALL (SELECT a FROM t LIMIT 0)` must not block on open stdin.
    let mut child = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--table",
            "t:jsonl=stdin",
            "(SELECT a FROM t LIMIT 0) UNION ALL (SELECT a FROM t LIMIT 0)",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let stdin_pipe = child.stdin.take().unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "multi-read LIMIT 0 over open stdin hung waiting for EOF"
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    };
    drop(stdin_pipe);
    assert!(status.success(), "multi-read LIMIT 0 failed: {status:?}");
}

/// Open-pipe prefix `LIMIT 1` over joins (including derived-table left inputs and spilled right
/// tables) and spilled `INTERSECT` / `EXCEPT` (`ALL` and `DISTINCT`) must exit promptly without
/// waiting for EOF, both under the default environment and with `--max-memory 256KiB`.
#[test]
fn stdin_prefix_limit_exits_with_joins_derived_left_and_spilled_setops() {
    let dir = tempfile::tempdir().unwrap();
    let b_path = dir.path().join("b.jsonl");
    let big_path = dir.path().join("big.jsonl");
    std::fs::write(&b_path, "{\"id\":1}\n{\"id\":3}\n").unwrap();
    let mut big = String::new();
    for i in 0..5_000 {
        big.push_str(&format!("{{\"id\":{i}}}\n"));
    }
    std::fs::write(&big_path, &big).unwrap();
    let b_arg = format!("b:jsonl={}", b_path.display());
    let big_arg = format!("big:jsonl={}", big_path.display());
    let payload = b"{\"id\":1}\n{\"id\":9999}\n{\"id\":2}\n";

    let cases = [
        ("select it.id from it join b on it.id = b.id limit 1", r#"{"id":1}"#),
        ("select it.id from it join big on it.id = big.id limit 1", r#"{"id":1}"#),
        (
            "select a.id from (select id from it) a join b on a.id = b.id limit 1",
            r#"{"id":1}"#,
        ),
        (
            "select a.id from (select id from it) a join big on a.id = big.id limit 1",
            r#"{"id":1}"#,
        ),
        (
            "select it.id from it left join big on it.id = big.id limit 1",
            r#"{"id":1}"#,
        ),
        ("select id from it intersect select id from big limit 1", r#"{"id":1}"#),
        (
            "select id from it intersect all select id from big limit 1",
            r#"{"id":1}"#,
        ),
        ("select id from it except select id from big limit 1", r#"{"id":9999}"#),
        (
            "select id from it except all select id from big limit 1",
            r#"{"id":9999}"#,
        ),
    ];

    for force_row in [false, true] {
        for budget in [None, Some("256KiB")] {
            for &(sql, expected) in &cases {
                let mut cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
                cmd.args(["query", "--output", "ndjson", "--threads", "1"]);
                if let Some(mem) = budget {
                    cmd.args(["--max-memory", mem]);
                }
                cmd.args(["--table", "it:jsonl=stdin", "--table", &b_arg, "--table", &big_arg, sql]);
                if force_row {
                    cmd.env("LOGQ_STDIN_ROW_READER", "1");
                } else {
                    cmd.env_remove("LOGQ_STDIN_ROW_READER");
                }
                let mut child = cmd
                    .stdin(Stdio::piped())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::piped())
                    .spawn()
                    .unwrap();
                let mut stdin_pipe = child.stdin.take().unwrap();
                stdin_pipe.write_all(payload).unwrap();
                stdin_pipe.flush().unwrap();

                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
                let status = loop {
                    if let Some(status) = child.try_wait().unwrap() {
                        break status;
                    }
                    if std::time::Instant::now() >= deadline {
                        let _ = child.kill();
                        let _ = child.wait();
                        panic!(
                            "(force_row={force_row}, budget={budget:?}) `{sql}` hung waiting for EOF on an open pipe"
                        );
                    }
                    std::thread::sleep(std::time::Duration::from_millis(20));
                };
                drop(stdin_pipe);
                let mut stderr = String::new();
                std::io::Read::read_to_string(&mut child.stderr.take().unwrap(), &mut stderr).unwrap();
                assert!(
                    status.success(),
                    "(force_row={force_row}, budget={budget:?}) `{sql}` failed: {stderr}"
                );
                let mut stdout = String::new();
                std::io::Read::read_to_string(&mut child.stdout.take().unwrap(), &mut stdout).unwrap();
                assert_eq!(
                    stdout.trim(),
                    expected,
                    "(force_row={force_row}, budget={budget:?}) `{sql}` mismatch"
                );
            }
        }
    }
}
