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
            assert!(
                String::from_utf8_lossy(&plan.stdout).starts_with("Execution pipeline: batch\n"),
                "{format} {sql}: {}",
                String::from_utf8_lossy(&plan.stdout)
            );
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
            assert_eq!(from_stdin.stderr, from_file.stderr, "{threads} threads: {sql}");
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

/// Fixed formats keep the row reader on stdin (their batch scan reads some lines differently).
#[test]
fn fixed_formats_keep_the_row_reader_on_stdin() {
    let plan = run(
        &["explain", "--table", "it:elb=stdin", "select elb_status_code from it"],
        None,
    );
    let plan = String::from_utf8_lossy(&plan.stdout);
    assert!(plan.contains("Execution pipeline: row"), "{plan}");
    assert!(plan.contains("stdin uses the row reader"), "{plan}");
}
