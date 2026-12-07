//! Time functions over timestamp text — the ISO 8601 / RFC 3339 strings of JSONL and CSV logs —
//! through `CAST(x AS TIMESTAMP)` or directly as a function argument. Every pipeline answers
//! alike: the row pipeline (the stdin row reader), the batch pipeline on one thread, the
//! parallel pipeline (compressed and chunked files, standard input read in batches), and both
//! with grouping, DISTINCT and sorting forced to spill, with an error at the same row after the
//! same rows.

use serde_json::{Value, json};
use std::io::Write;
use std::process::{Command, Output, Stdio};

/// The milliseconds between two rows of the generated logs.
const STEP_MS: i64 = 137;
/// 2026-07-11T00:00:00Z.
const START_S: i64 = 1_783_728_000;
const ROWS: i64 = 6_000;
const REGIONS: [&str; 3] = ["us-east-1", "eu-west-1", "ap-south-1"];

/// `2026-07-11T00:00:00.137Z` for row 1, in UTC with milliseconds, every eleventh row without
/// an offset (UTC too); when `offsets` is set, three rows of every seven are written at +05:45,
/// -07:00 and +08 instead, in other spellings of the grammar.
fn timestamp(row: i64, offsets: bool) -> String {
    let instant = chrono::DateTime::from_timestamp_millis(START_S * 1000 + row * STEP_MS).unwrap();
    if offsets && row % 7 == 3 {
        let zone = chrono::FixedOffset::east_opt(5 * 3600 + 45 * 60).unwrap();
        instant
            .with_timezone(&zone)
            .format("%Y-%m-%d %H:%M:%S%.3f %:z")
            .to_string()
    } else if offsets && row % 7 == 1 {
        let zone = chrono::FixedOffset::east_opt(8 * 3600).unwrap();
        instant
            .with_timezone(&zone)
            .format("%Y-%m-%dT%H:%M:%S%.3f+08")
            .to_string()
    } else if row % 11 == 4 {
        instant.format("%Y-%m-%d %H:%M:%S%.3f").to_string()
    } else if offsets && row % 7 == 5 {
        let zone = chrono::FixedOffset::west_opt(7 * 3600).unwrap();
        instant
            .with_timezone(&zone)
            .format("%Y-%m-%dT%H:%M:%S%.6f%z")
            .to_string()
    } else {
        instant.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string()
    }
}

fn jsonl(offsets: bool, bad_row: Option<i64>) -> Vec<u8> {
    let mut out = Vec::new();
    for row in 0..ROWS {
        let ts = if Some(row) == bad_row {
            "07/11/2026 00:00:00".to_string()
        } else {
            timestamp(row, offsets)
        };
        match row % 50 {
            // A NULL and a MISSING timestamp now and then.
            17 => writeln!(out, r#"{{"region":"{}","n":{row}}}"#, REGIONS[row as usize % 3]),
            31 => writeln!(
                out,
                r#"{{"ts":null,"region":"{}","n":{row}}}"#,
                REGIONS[row as usize % 3]
            ),
            _ => writeln!(
                out,
                r#"{{"ts":"{ts}","region":"{}","n":{row}}}"#,
                REGIONS[row as usize % 3]
            ),
        }
        .unwrap();
    }
    out
}

fn csv(offsets: bool, bad_row: Option<i64>) -> Vec<u8> {
    let mut out = b"ts,region,n\n".to_vec();
    for row in 0..ROWS {
        let ts = if Some(row) == bad_row {
            "07/11/2026 00:00:00".to_string()
        } else {
            timestamp(row, offsets)
        };
        writeln!(out, "{ts},{},{row}", REGIONS[row as usize % 3]).unwrap();
    }
    out
}

fn gzip(bytes: &[u8]) -> Vec<u8> {
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    encoder.write_all(bytes).unwrap();
    encoder.finish().unwrap()
}

/// How a query reads its table.
#[derive(Clone, Copy, Debug)]
enum Pipeline {
    /// Standard input through the row reader: the reference.
    Row,
    /// The file on the batch pipeline, one thread.
    Batch,
    /// A gzip copy of the file (JSONL) or the chunked plain file (CSV), four workers.
    Parallel,
    /// Standard input read in batches by a stream source, four workers.
    StdinParallel,
    /// The batch pipeline on one thread, with grouping, DISTINCT and full sorts forced to spill.
    Spilled,
    /// The parallel pipeline (as `Parallel`) with the same spills forced.
    SpilledParallel,
}

const PIPELINES: [Pipeline; 6] = [
    Pipeline::Row,
    Pipeline::Batch,
    Pipeline::Parallel,
    Pipeline::StdinParallel,
    Pipeline::Spilled,
    Pipeline::SpilledParallel,
];

fn run(format: &str, bytes: &[u8], sql: &str, pipeline: Pipeline) -> Output {
    let dir = tempfile::tempdir().unwrap();
    let plain = dir.path().join(format!("input.{format}"));
    std::fs::write(&plain, bytes).unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_logq"));
    command.args(["query", "--output", "ndjson"]);
    let stdin = match pipeline {
        Pipeline::Row | Pipeline::StdinParallel => Some(bytes),
        _ => None,
    };
    if matches!(pipeline, Pipeline::Spilled | Pipeline::SpilledParallel) {
        command
            .env("LOGQ_SPILL_GROUP_ROWS", "2")
            .env("LOGQ_SPILL_DISTINCT_ROWS", "2")
            .env("LOGQ_SORT_RUN_ROWS", "700")
            .env("LOGQ_SORT_FAN_IN", "2")
            .args(["--max-memory", "4MiB"]);
    }
    let source = match pipeline {
        Pipeline::Row => "stdin".to_string(),
        Pipeline::Batch | Pipeline::Spilled => plain.display().to_string(),
        Pipeline::Parallel | Pipeline::SpilledParallel if format == "jsonl" => {
            let compressed = dir.path().join("input.jsonl.gz");
            std::fs::write(&compressed, gzip(bytes)).unwrap();
            compressed.display().to_string()
        }
        Pipeline::Parallel | Pipeline::SpilledParallel => {
            command.env("LOGQ_CHUNKED_STREAM_MIN_BYTES", "1");
            plain.display().to_string()
        }
        Pipeline::StdinParallel => {
            // The other integration tests keep stdin on the row reader (`.cargo/config.toml`).
            command.env_remove("LOGQ_STDIN_ROW_READER");
            "stdin".to_string()
        }
    };
    let threads = match pipeline {
        Pipeline::Row | Pipeline::Batch | Pipeline::Spilled => "1",
        Pipeline::Parallel | Pipeline::StdinParallel | Pipeline::SpilledParallel => "4",
    };
    command
        .args(["--threads", threads, "--table", &format!("it:{format}={source}"), sql])
        .stdin(if stdin.is_some() { Stdio::piped() } else { Stdio::null() })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = command.spawn().unwrap();
    let writer = stdin.map(|bytes| {
        let mut pipe = child.stdin.take().unwrap();
        let bytes = bytes.to_vec();
        // A query that stops early may close stdin before every byte is written.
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

fn rows(output: &Output) -> Vec<Value> {
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

/// `sql` over `bytes` on every pipeline: the same exit status, output bytes and error text as
/// the row pipeline. Returns the row pipeline's output.
fn same_on_every_pipeline(format: &str, bytes: &[u8], sql: &str) -> Output {
    let expected = run(format, bytes, sql, Pipeline::Row);
    for pipeline in &PIPELINES[1..] {
        let actual = run(format, bytes, sql, *pipeline);
        assert_eq!(
            (
                actual.status.code(),
                String::from_utf8_lossy(&actual.stdout),
                String::from_utf8_lossy(&actual.stderr)
            ),
            (
                expected.status.code(),
                String::from_utf8_lossy(&expected.stdout),
                String::from_utf8_lossy(&expected.stderr)
            ),
            "{format} on {pipeline:?}: {sql}"
        );
    }
    expected
}

fn plan(format: &str, sql: &str) -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args(["explain", "--table", &format!("it:{format}=input.{format}"), sql])
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8(output.stdout).unwrap()
}

/// The rows of each 5-minute bucket, computed from the generator: `(label, count)`.
fn five_minute_buckets(format: &str) -> Vec<(String, i64)> {
    let mut buckets: Vec<(i64, i64)> = Vec::new();
    for row in 0..ROWS {
        if format == "jsonl" && matches!(row % 50, 17 | 31) {
            continue;
        }
        let seconds = START_S + row * STEP_MS / 1000;
        let bucket = seconds - seconds.rem_euclid(300);
        match buckets.last_mut() {
            Some((last, count)) if *last == bucket => *count += 1,
            _ => buckets.push((bucket, 1)),
        }
    }
    buckets
        .into_iter()
        .map(|(bucket, count)| {
            let label = chrono::DateTime::from_timestamp(bucket, 0).unwrap().fixed_offset();
            (label.to_string(), count)
        })
        .collect()
}

#[test]
fn time_buckets_of_utc_timestamp_text_answer_alike_on_every_pipeline() {
    for format in ["jsonl", "csv"] {
        let bytes = if format == "jsonl" {
            jsonl(false, None)
        } else {
            csv(false, None)
        };
        let expected: Vec<Value> = five_minute_buckets(format)
            .into_iter()
            .map(|(t, n)| json!({"t": t, "n": n}))
            .collect();
        assert_eq!(expected.len(), 3, "{format}: the generated rows span three buckets");
        // Rows 0..=2189 fall before 00:05:00; JSONL leaves 88 of their timestamps absent.
        let first = if format == "jsonl" { 2102 } else { 2190 };
        assert_eq!(expected[0], json!({"t": "2026-07-11 00:00:00 +00:00", "n": first}));
        for sql in [
            "select time_bucket('5m', ts) as t, count(*) as n from it group by t order by t asc",
            "select time_bucket('5 minutes', cast(ts as timestamp)) as t, count(*) as n from it group by t order by t asc",
            "select time_bucket('5m', ts) as t, count(*) as n from it where ts is not null and ts is not missing group by time_bucket('5m', ts) as t order by t asc",
        ] {
            assert!(
                plan(format, sql).starts_with("Execution pipeline: batch\n"),
                "{format}: {sql}"
            );
            let output = same_on_every_pipeline(format, &bytes, sql);
            let mut actual = rows(&output);
            if sql.contains("is not null") {
                assert_eq!(actual, expected, "{format}: {sql}");
                continue;
            }
            if format == "jsonl" {
                // NULL and MISSING timestamps bucket to NULL and MISSING: two more groups
                // (MISSING prints as null too), which sort last.
                let absent: Vec<Value> = actual.split_off(actual.len() - 2);
                assert_eq!(absent, vec![json!({"t": null, "n": 120}), json!({"t": null, "n": 120})]);
            }
            assert_eq!(actual, expected, "{format}: {sql}");
        }
        for sql in [
            "select date_part('hour', ts) as h, date_part('minute', cast(ts as timestamp)) as m, count(*) as n from it group by h, m order by h asc, m asc",
            "select time_bucket('1h', ts) as t, region, count(*) as n from it group by t, region order by t asc, region asc",
            "select n, ts, cast(ts as timestamp) as c, time_bucket('15s', ts) as b, date_part('second', ts) as s from it where n < 40",
            "select n, cast(ts as timestamp) as c from it order by c desc, n asc limit 3",
            "select n, time_bucket('1m', ts) as b, cast(ts as timestamp) as c from it order by b desc, c asc, n asc",
            "select min(cast(ts as timestamp)) as lo, max(time_bucket('1m', ts)) as hi, count(distinct time_bucket('1m', ts)) as minutes from it",
            "select count(*) as n from it where cast(ts as timestamp) >= cast('2026-07-11T00:10:00Z' as timestamp)",
        ] {
            assert!(
                plan(format, sql).starts_with("Execution pipeline: batch\n"),
                "{format}: {sql}"
            );
            same_on_every_pipeline(format, &bytes, sql);
        }
    }
    let output = same_on_every_pipeline(
        "jsonl",
        &jsonl(false, None),
        "select n, ts, cast(ts as timestamp) as c, time_bucket('15s', ts) as b, date_part('second', ts) as s from it where n < 2",
    );
    assert_eq!(
        rows(&output),
        vec![
            json!({"n": 0, "ts": "2026-07-11T00:00:00.000Z", "c": "2026-07-11 00:00:00 +00:00", "b": "2026-07-11 00:00:00 +00:00", "s": 0.0}),
            json!({"n": 1, "ts": "2026-07-11T00:00:00.137Z", "c": "2026-07-11 00:00:00.137 +00:00", "b": "2026-07-11 00:00:00 +00:00", "s": 0.0}),
        ]
    );
}

#[test]
fn timestamp_text_with_offsets_keeps_them_and_buckets_on_its_own_clock() {
    for format in ["jsonl", "csv"] {
        let bytes = if format == "jsonl" {
            jsonl(true, None)
        } else {
            csv(true, None)
        };
        for sql in [
            "select time_bucket('5m', ts) as t, count(*) as n from it group by t order by t asc",
            "select time_bucket('5m', cast(ts as timestamp)) as t, count(*) as n from it group by t order by t asc",
            "select n, ts, time_bucket('1h', ts) as b, date_part('hour', ts) as h, cast(ts as timestamp) as c from it where n < 30",
            "select date_part('hour', ts) as h, count(*) as n from it group by h order by h asc",
        ] {
            same_on_every_pipeline(format, &bytes, sql);
        }
    }
    // Row 1 is written at +08, row 3 at +05:45, row 4 without an offset (UTC) and row 5 at
    // -07:00: their buckets keep those offsets.
    let output = same_on_every_pipeline(
        "csv",
        &csv(true, None),
        "select n, time_bucket('1h', ts) as b, date_part('hour', ts) as h from it where n >= 1 and n <= 5 and n != 2",
    );
    assert_eq!(
        rows(&output),
        vec![
            json!({"n": 1, "b": "2026-07-11 08:00:00 +08:00", "h": 8.0}),
            json!({"n": 3, "b": "2026-07-11 05:00:00 +05:45", "h": 5.0}),
            json!({"n": 4, "b": "2026-07-11 00:00:00 +00:00", "h": 0.0}),
            json!({"n": 5, "b": "2026-07-10 17:00:00 -07:00", "h": 17.0}),
        ]
    );
}

#[test]
fn a_string_that_is_not_a_timestamp_fails_at_its_row_after_the_rows_before_it() {
    for format in ["jsonl", "csv"] {
        let bad_row = 2_500;
        let bytes = if format == "jsonl" {
            jsonl(false, Some(bad_row))
        } else {
            csv(false, Some(bad_row))
        };
        for (sql, error) in [
            ("select n, time_bucket('5m', ts) as t from it", "Invalid Arguments"),
            ("select n, date_part('minute', ts) as m from it", "Invalid Arguments"),
            ("select n, cast(ts as timestamp) as t from it", "Type Mismatch"),
            (
                "select n, time_bucket('5m', cast(ts as timestamp)) as t from it",
                "Type Mismatch",
            ),
            (
                "select time_bucket('5m', ts) as t, count(*) as n from it group by t",
                "Invalid Arguments",
            ),
            (
                "select count(*) as n from it where cast(ts as timestamp) > cast('2026-07-11' as timestamp)",
                "Type Mismatch",
            ),
        ] {
            let output = same_on_every_pipeline(format, &bytes, sql);
            assert!(!output.status.success(), "{format}: {sql}");
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(stderr.contains(error), "{format}: {sql}: {stderr}");
            if !sql.contains("group by") && !sql.contains("count(*)") {
                // Streamed rows stop right before the bad one.
                let streamed = String::from_utf8_lossy(&output.stdout).lines().count();
                assert_eq!(streamed as i64, bad_row, "{format}: {sql}");
            }
        }
        // `try_cast` makes the same string NULL instead.
        let output = same_on_every_pipeline(
            format,
            &bytes,
            "select count(*) as n, count(try_cast(ts, 'timestamp')) as t from it",
        );
        let absent = if format == "jsonl" { 240 } else { 0 };
        assert_eq!(rows(&output), vec![json!({"n": ROWS, "t": ROWS - absent - 1})]);
    }
}

#[test]
fn alb_request_creation_time_text_buckets_like_its_typed_timestamp() {
    let alb = std::fs::read("data/AWSALB.log").unwrap();
    for sql in [
        "select time_bucket('5m', request_creation_time) as t, count(*) as n from it group by t",
        "select time_bucket('5m', timestamp) as t, time_bucket('1m', request_creation_time) as r from it",
        "select date_part('minute', request_creation_time) as m, cast(request_creation_time as timestamp) as c from it",
    ] {
        let row = run_fixed("alb", &alb, sql, true);
        assert!(row.status.success(), "{sql}: {}", String::from_utf8_lossy(&row.stderr));
        for threads in ["1", "4"] {
            let file = run_fixed_threads("alb", &alb, sql, threads);
            assert_eq!(
                (file.status.code(), String::from_utf8_lossy(&file.stdout)),
                (row.status.code(), String::from_utf8_lossy(&row.stdout)),
                "{sql}, {threads} threads"
            );
        }
    }
    let output = run_fixed_threads(
        "alb",
        &alb,
        "select time_bucket('5m', request_creation_time) as t, count(*) as n from it group by t",
        "1",
    );
    assert_eq!(rows(&output)[0]["t"], json!("2018-07-02 22:20:00 +00:00"));
}

fn run_fixed(format: &str, bytes: &[u8], sql: &str, stdin: bool) -> Output {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("input.log");
    std::fs::write(&path, bytes).unwrap();
    let source = if stdin {
        "stdin".to_string()
    } else {
        path.display().to_string()
    };
    Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "ndjson",
            "--table",
            &format!("it:{format}={source}"),
            sql,
        ])
        .stdin(if stdin {
            Stdio::from(std::fs::File::open(&path).unwrap())
        } else {
            Stdio::null()
        })
        .output()
        .unwrap()
}

fn run_fixed_threads(format: &str, bytes: &[u8], sql: &str, threads: &str) -> Output {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("input.log");
    std::fs::write(&path, bytes).unwrap();
    Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "ndjson",
            "--threads",
            threads,
            "--table",
            &format!("it:{format}={}", path.display()),
            sql,
        ])
        .output()
        .unwrap()
}
