//! SELECT DISTINCT across pipelines, input layouts and thread counts.
//!
//! DISTINCT returns the first occurrence of every distinct row, in input order. That order, the
//! answer and the errors must not depend on `--threads` or on how the input is laid out (one
//! file large enough for the parallel scan, shards, gzip, stdin). The stdin row pipeline
//! (`DistinctStream`) is the reference. A LIMIT above DISTINCT stays demand-driven, and
//! `--max-memory` fails or succeeds the same way at every thread count.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

/// The parallel scan takes plain files of at least 16 MiB (`PARALLEL_THRESHOLD`).
const PARALLEL_BYTES: usize = 17 * 1024 * 1024;

/// SplitMix64: small and reproducible.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

fn gzip(bytes: &[u8]) -> Vec<u8> {
    let mut writer = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    writer.write_all(bytes).unwrap();
    writer.finish().unwrap()
}

/// Run a query; `table` is the source after `it:<format>=`, or `None` for stdin.
fn logq(format: &str, table: Option<&str>, stdin: Option<&Path>, sql: &str, args: &[&str]) -> Output {
    let source = table.unwrap_or("stdin");
    let mut command = Command::new(env!("CARGO_BIN_EXE_logq"));
    command
        .args(["query", "--output", "ndjson", "--table"])
        .arg(format!("it:{format}={source}"))
        .args(args)
        .arg(sql);
    match stdin {
        Some(path) => command.stdin(Stdio::from(std::fs::File::open(path).unwrap())),
        None => command.stdin(Stdio::null()),
    };
    command.output().unwrap()
}

fn rows(output: &Output, context: &str) -> Vec<String> {
    assert!(
        output.status.success(),
        "{context}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout.clone())
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect()
}

/// One table written as a single plain file, a gzip file, and consecutive shards (some
/// compressed), so path order is input order.
struct Layouts {
    _directory: tempfile::TempDir,
    plain: PathBuf,
    compressed: PathBuf,
    shards: String,
}

fn layouts(lines: &[String], shard_count: usize) -> Layouts {
    let directory = tempfile::tempdir().unwrap();
    let plain = directory.path().join("table.jsonl");
    let compressed = directory.path().join("table.jsonl.gz");
    let text = lines.concat();
    std::fs::write(&plain, &text).unwrap();
    std::fs::write(&compressed, gzip(text.as_bytes())).unwrap();
    let mut shards = Vec::new();
    let per_shard = lines.len().div_ceil(shard_count);
    for (index, chunk) in lines.chunks(per_shard.max(1)).enumerate() {
        let data = chunk.concat();
        let path = if index % 2 == 1 {
            let path = directory.path().join(format!("part-{index}.jsonl.gz"));
            std::fs::write(&path, gzip(data.as_bytes())).unwrap();
            path
        } else {
            let path = directory.path().join(format!("part-{index}.jsonl"));
            std::fs::write(&path, data).unwrap();
            path
        };
        shards.push(path.display().to_string());
    }
    Layouts {
        _directory: directory,
        plain,
        compressed,
        shards: shards.join(","),
    }
}

/// Every layout and thread setting that must agree with the stdin row pipeline: the sequential
/// and parallel scans of one file (`0` is the default, one worker per core), the parallel gzip
/// decoder, and sequential and parallel shards.
fn assert_same_everywhere(layouts: &Layouts, sql: &str) -> Vec<String> {
    let reference = rows(&logq("jsonl", None, Some(&layouts.plain), sql, &[]), sql);
    let plain = layouts.plain.display().to_string();
    let compressed = layouts.compressed.display().to_string();
    for (name, table, settings) in [
        ("plain", plain.as_str(), &["1", "4", "0"][..]),
        ("gzip", compressed.as_str(), &["4"][..]),
        ("shards", layouts.shards.as_str(), &["1", "4"][..]),
    ] {
        for &threads in settings {
            let actual = rows(
                &logq("jsonl", Some(table), None, sql, &["--threads", threads]),
                &format!("{sql} ({name}, {threads} threads)"),
            );
            assert_eq!(
                actual, reference,
                "{sql}: {name} with --threads {threads} differs from the row pipeline"
            );
        }
    }
    reference
}

/// Rows with keys whose first occurrences are spread over the whole file, duplicates across
/// every task, and NULL, MISSING and mixed numeric/string values.
fn spread_table() -> (Vec<String>, Vec<(u64, &'static str)>) {
    const STRINGS: [&str; 4] = ["alpha", "β", "", "line\nbreak"];
    let mut rng = Rng(20_261_130);
    let mut lines = Vec::new();
    let mut first = Vec::new();
    let mut seen = std::collections::HashSet::new();
    let mut bytes = 0;
    let mut row = 0u64;
    while bytes < PARALLEL_BYTES {
        // Key `m` can first appear only after row 400·m, so later tasks introduce new keys.
        let k = rng.below(1 + (row / 400).min(299));
        let s = STRINGS[rng.below(STRINGS.len() as u64) as usize];
        if seen.insert((k, s)) {
            first.push((k, s));
        }
        let n = match row % 11 {
            0 => None,
            1 => Some("null".to_string()),
            2 => Some("1.5".to_string()),
            3 => Some("1".to_string()),
            4 => Some("\"1\"".to_string()),
            5 => Some("1.0".to_string()),
            6 => Some("-0.0".to_string()),
            7 => Some("0.0".to_string()),
            _ => Some((row % 3).to_string()),
        };
        let mut line = format!("{{\"k\":{k},\"s\":{}", serde_json::to_string(s).unwrap());
        if let Some(n) = n {
            line.push_str(&format!(",\"n\":{n}"));
        }
        line.push_str(&format!(",\"pad\":\"{}\"}}\n", "x".repeat(96 + (row % 7) as usize)));
        bytes += line.len();
        lines.push(line);
        row += 1;
    }
    (lines, first)
}

#[test]
fn distinct_keeps_first_occurrences_on_every_layout_and_thread_count() {
    let (lines, first) = spread_table();
    let layouts = layouts(&lines, 5);
    assert!(std::fs::metadata(&layouts.plain).unwrap().len() >= 16 * 1024 * 1024);

    let pairs = assert_same_everywhere(&layouts, "select distinct k, s from it");
    let expected: Vec<String> = first
        .iter()
        .map(|(k, s)| serde_json::json!({ "k": k, "s": s }).to_string())
        .collect();
    assert_eq!(pairs, expected, "first occurrences in input order");
    assert!(expected.len() > 1000, "keys are introduced across the whole file");

    for sql in [
        "select distinct n from it",
        "select distinct s, n from it",
        "select distinct mod(k, 7) as m, s from it where k > 3",
        "select distinct n, k * 2 as twice from it where s = 'β'",
        "select distinct s from it order by s desc",
        "select distinct k, n from it order by k desc, n asc limit 5",
    ] {
        assert_same_everywhere(&layouts, sql);
    }
}

#[test]
fn distinct_keeps_null_missing_and_typed_values_apart() {
    let lines: Vec<String> = [
        r#"{"a":1,"b":null}"#,
        r#"{"a":1}"#,
        r#"{"a":1,"b":null}"#,
        r#"{"a":1.0}"#,
        r#"{"a":"1"}"#,
        r#"{"a":-0.0}"#,
        r#"{"a":0.0}"#,
        r#"{"a":0}"#,
        r#"{"a":{"x":1,"y":2}}"#,
        r#"{"a":{"y":2,"x":1}}"#,
        r#"{"a":{"x":1,"y":2}}"#,
        r#"{"a":[1]}"#,
        r#"{"a":"[1]"}"#,
        r#"{"a":true}"#,
        r#"{"a":"true"}"#,
        r#"{"a":1}"#,
        r#"{"b":null}"#,
        r#"{}"#,
        r#"{"a":null,"b":null}"#,
        r#"{"a":null}"#,
    ]
    .iter()
    .map(|line| format!("{line}\n"))
    .collect();
    let layouts = layouts(&lines, 4);
    // Under unified numeric equality, `1` and `1.0` unify (preserving the first occurrence `1`)
    // and `-0.0`, `0.0`, `0` unify (preserving the first occurrence `-0.0`).
    // Each check projects a tag column that shows the value's kind, because JSON output
    // writes MISSING as null.
    let typed = "select distinct a, b, \
        case when a is missing then 'missing' when a is null then 'null' else 'value' end as a_kind, \
        case when b is missing then 'missing' when b is null then 'null' else 'value' end as b_kind \
        from it";
    let expected = [
        r#"{"a":1,"b":null,"a_kind":"value","b_kind":"null"}"#,
        r#"{"a":1,"b":null,"a_kind":"value","b_kind":"missing"}"#,
        r#"{"a":"1","b":null,"a_kind":"value","b_kind":"missing"}"#,
        r#"{"a":-0.0,"b":null,"a_kind":"value","b_kind":"missing"}"#,
        r#"{"a":{"x":1,"y":2},"b":null,"a_kind":"value","b_kind":"missing"}"#,
        r#"{"a":{"y":2,"x":1},"b":null,"a_kind":"value","b_kind":"missing"}"#,
        r#"{"a":[1],"b":null,"a_kind":"value","b_kind":"missing"}"#,
        r#"{"a":"[1]","b":null,"a_kind":"value","b_kind":"missing"}"#,
        r#"{"a":true,"b":null,"a_kind":"value","b_kind":"missing"}"#,
        r#"{"a":"true","b":null,"a_kind":"value","b_kind":"missing"}"#,
        r#"{"a":null,"b":null,"a_kind":"missing","b_kind":"null"}"#,
        r#"{"a":null,"b":null,"a_kind":"missing","b_kind":"missing"}"#,
        r#"{"a":null,"b":null,"a_kind":"null","b_kind":"null"}"#,
        r#"{"a":null,"b":null,"a_kind":"null","b_kind":"missing"}"#,
    ];
    assert_eq!(assert_same_everywhere(&layouts, typed), expected);
    // Without the tags, PartiQL §11.1.1 unifies NULL and MISSING (along with 1 == 1.0 and
    // -0.0 == 0.0 == 0), collapsing the 4 absent combinations into 1 row and (1, null)/(1, missing) into 1 row.
    assert_eq!(
        assert_same_everywhere(&layouts, "select distinct a, b from it").len(),
        10
    );
    // 1 (unified with 1.0), '1', -0.0 (unified with 0.0 and 0), both objects, [1], '[1]', true, 'true', NULL.
    assert_eq!(
        assert_same_everywhere(&layouts, "select distinct a from it where a is not missing").len(),
        10
    );
}

#[test]
fn limit_above_distinct_stays_demand_driven() {
    let mut lines: Vec<String> = Vec::new();
    let mut bytes = 0;
    let mut row = 0;
    while bytes < PARALLEL_BYTES {
        let line = format!(
            "{{\"s\":\"{}\",\"pad\":\"{}\"}}\n",
            ["a", "b", "c"][row % 3],
            "y".repeat(100)
        );
        bytes += line.len();
        lines.push(line);
        row += 1;
    }
    // Only a query that reads the whole input can see this line.
    lines.push("{\"s\": }\n".into());
    let layouts = layouts(&lines, 3);
    let plain = layouts.plain.display().to_string();
    for (name, table) in [("plain", plain.as_str()), ("shards", layouts.shards.as_str())] {
        for threads in ["1", "4", "0"] {
            let context = format!("{name}, {threads} threads");
            assert_eq!(
                rows(
                    &logq(
                        "jsonl",
                        Some(table),
                        None,
                        "select distinct s from it limit 2",
                        &["--threads", threads]
                    ),
                    &context
                ),
                [r#"{"s":"a"}"#, r#"{"s":"b"}"#],
                "{context}"
            );
            for sql in [
                "select distinct s from it",
                "select distinct s from it order by s asc limit 2",
            ] {
                let output = logq("jsonl", Some(table), None, sql, &["--threads", threads]);
                assert!(
                    !output.status.success(),
                    "{sql} ({context}) must read the malformed line"
                );
                assert!(
                    String::from_utf8_lossy(&output.stderr).contains("Reader Error"),
                    "{sql} ({context}): {}",
                    String::from_utf8_lossy(&output.stderr)
                );
            }
        }
    }
}

#[test]
fn max_memory_for_distinct_does_not_depend_on_the_thread_count() {
    let (lines, _) = spread_table();
    let layouts = layouts(&lines, 5);
    let plain = layouts.plain.display().to_string();
    let sql = "select distinct k, s from it";
    let unbudgeted = rows(&logq("jsonl", Some(&plain), None, sql, &["--threads", "1"]), sql);
    for (name, table) in [("plain", plain.as_str()), ("shards", layouts.shards.as_str())] {
        for threads in ["1", "4", "0"] {
            let context = format!("{name}, {threads} threads");
            let output = logq(
                "jsonl",
                Some(table),
                None,
                sql,
                &["--threads", threads, "--max-memory", "16KiB"],
            );
            assert!(!output.status.success(), "{context}: the budget must fail");
            assert!(
                String::from_utf8_lossy(&output.stderr).contains("query exceeded memory budget (--max-memory)"),
                "{context}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            let output = logq(
                "jsonl",
                Some(table),
                None,
                sql,
                &["--threads", threads, "--max-memory", "256MiB"],
            );
            assert_eq!(rows(&output, &context), unbudgeted, "{context}");
        }
    }
}

/// ELB lines like `scripts/bench_e2e/gen_data.py`'s, with repeated typed values: timestamps
/// (microsecond DateTime columns), floats, integers, strings, HTTP requests.
fn elb_table() -> String {
    const AGENTS: [&str; 3] = ["Mozilla/5.0 Firefox/126.0", "curl/8.7.1", "Googlebot/2.1"];
    const METHODS: [&str; 4] = ["GET", "POST", "PUT", "DELETE"];
    let mut rng = Rng(7);
    let mut text = String::new();
    let mut row = 0u64;
    while text.len() < PARALLEL_BYTES {
        let second = rng.below(1 + (row / 1000).min(59));
        let micros = rng.below(4) * 250_000;
        let status = [200, 200, 404, 500][rng.below(4) as usize];
        let latency = ["0.000001", "0.25", "1.5", "0"][rng.below(4) as usize];
        let method = METHODS[rng.below(4) as usize];
        let path = rng.below(1 + (row / 2000).min(40));
        let agent = AGENTS[rng.below(3) as usize];
        text.push_str(&format!(
            "2026-07-11T00:00:{second:02}.{micros:06}Z elb-{} 192.0.2.{}:{} 10.0.0.1:80 0.0001 {latency} 0.0002 \
             {status} {status} 0 {} \"{method} https://example.test/api/{path} HTTP/1.1\" \"{agent}\" \
             ECDHE-RSA-AES128-GCM-SHA256 TLSv1.2\n",
            row % 2,
            row % 250 + 1,
            10_000 + row % 50_000,
            128 * rng.below(5),
        ));
        row += 1;
    }
    text
}

#[test]
fn fixed_format_distinct_keeps_typed_values_and_order_at_every_thread_count() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("elb.log");
    std::fs::write(&path, elb_table()).unwrap();
    let table = path.display().to_string();
    for sql in [
        "select distinct elb_status_code, user_agent from it",
        "select distinct timestamp from it",
        "select distinct request from it",
        "select distinct sent_bytes, backend_processing_time from it",
        "select distinct elbname, request from it where elb_status_code = '500'",
        "select distinct timestamp, elbname from it order by timestamp desc limit 7",
    ] {
        // The stdin row reader keeps the quotes of quoted ELB fields, which the batch scanner
        // strips; the sequential file scan is the reference here.
        let reference = rows(&logq("elb", Some(&table), None, sql, &["--threads", "1"]), sql);
        assert!(!reference.is_empty(), "{sql}");
        for threads in ["4", "0"] {
            assert_eq!(
                rows(
                    &logq("elb", Some(&table), None, sql, &["--threads", threads]),
                    &format!("{sql} ({threads} threads)")
                ),
                reference,
                "{sql}: --threads {threads} differs from --threads 1"
            );
        }
    }
}

#[test]
fn high_cardinality_distinct_and_groupby_spill_under_tight_max_memory_at_every_thread_count() {
    // ~4,500 distinct string keys (~500 KiB+ in RAM) across multiple shards and a plain file.
    let mut lines: Vec<String> = Vec::with_capacity(7000);
    for i in 0..7000usize {
        let k = (i * 37) % 4500;
        let v = (i % 19) as i64 - 5;
        let tag = ["alpha", "beta", "gamma"][i % 3];
        lines.push(format!(
            "{{\"k\":\"high-card-key-{k:05}-padding-0123456789abcdef\",\"v\":{v},\"tag\":\"{tag}\"}}\n"
        ));
    }
    let layouts = layouts(&lines, 4);
    let plain = layouts.plain.display().to_string();

    let queries = [
        "select distinct k, tag from it",
        "select k, count(*) as c, sum(v) as s, min(v) as mn, max(v) as mx, count(distinct v) as cd from it group by k",
        "select k, count(*) as c from it group by k order by c desc, k asc limit 15",
    ];
    for sql in queries {
        let unbudgeted = rows(&logq("jsonl", Some(&plain), None, sql, &["--threads", "1"]), sql);
        assert!(!unbudgeted.is_empty());
        for (name, table) in [("plain", plain.as_str()), ("shards", layouts.shards.as_str())] {
            for threads in ["1", "4"] {
                let context = format!("{sql} ({name}, {threads} threads, --max-memory 256KiB)");
                let output = logq(
                    "jsonl",
                    Some(table),
                    None,
                    sql,
                    &["--threads", threads, "--max-memory", "256KiB"],
                );
                assert_eq!(rows(&output, &context), unbudgeted, "{context}");
            }
        }
    }
}

/// About 18 MiB of rows for `COUNT(DISTINCT x)`: over 65,536 distinct `(g, x)` pairs (the
/// partitioned parallel merge), `x` repeating across tasks with Int/Float spellings of one
/// value, NULL and MISSING `x`, a group whose `x` is always absent, keys whose first
/// occurrence is a float spelling (`1.0` before `1`), NULL and MISSING keys, and a
/// high-cardinality key `h` (one group per three rows).
fn count_distinct_table() -> Vec<String> {
    let mut rng = Rng(20_261_206);
    let mut lines = Vec::new();
    let mut bytes = 0;
    let mut row = 0u64;
    while bytes < PARALLEL_BYTES {
        let choice = if row == 0 { 0 } else { rng.below(9) };
        let g = match choice {
            0 if row > 0 => "1".to_string(),
            0 => "1.0".to_string(),
            1 => "\"1\"".to_string(),
            2 => "null".to_string(),
            3 => "\"empty\"".to_string(),
            4 => String::new(),
            choice => format!("\"g{}\"", choice.min(1 + row / 50_000)),
        };
        let x = match (g.as_str(), row % 13) {
            ("\"empty\"", 0) => String::new(),
            ("\"empty\"", _) => "null".to_string(),
            (_, 0) => "null".to_string(),
            (_, 1) => String::new(),
            (_, 2) => format!("{}.0", row / 2),
            _ => (row / 2).to_string(),
        };
        let mut line = String::from("{");
        if !g.is_empty() {
            line.push_str(&format!("\"g\":{g},"));
        }
        if !x.is_empty() {
            line.push_str(&format!("\"x\":{x},"));
        }
        line.push_str(&format!(
            "\"h\":{},\"pad\":\"{}\"}}\n",
            row / 3,
            "p".repeat(24 + (row % 5) as usize)
        ));
        bytes += line.len();
        lines.push(line);
        row += 1;
    }
    lines
}

/// `COUNT(DISTINCT x)` counts each group's distinct `(keys, x)` pairs where the parallel
/// grouping merges them, partition by partition, instead of materializing every pair for a
/// second grouping on one thread. Every layout and thread count returns the row pipeline's
/// answer: the same counts (a group whose `x` is always absent counts 0), the same key values
/// (the first occurrence's spelling) and the same first-occurrence group order.
#[test]
fn grouped_count_distinct_counts_in_the_parallel_merge_at_every_thread_count() {
    let lines = count_distinct_table();
    let layouts = layouts(&lines, 5);
    for sql in [
        "select g, count(distinct x) as n from it group by g",
        "select g, count(distinct x) as n, count(distinct x) as m from it group by g",
        "select count(distinct x) as n from it",
        "select count(distinct x) as n from it where pad = 'none'",
        "select g, count(distinct x) as n from it where pad = 'none' group by g",
        "select h, count(distinct x) as n from it group by h",
        "select g, count(distinct x) as n from it group by g having count(distinct x) > 1 order by n desc limit 3",
    ] {
        let reference = assert_same_everywhere(&layouts, sql);
        assert!(sql.contains("'none'") || !reference.is_empty(), "{sql}");
    }
    let reference = assert_same_everywhere(&layouts, "select g, count(distinct x) as n from it group by g");
    assert!(
        reference.contains(&r#"{"g":"empty","n":0}"#.to_string()),
        "a group whose x is always absent counts 0: {reference:?}"
    );
    assert!(
        reference[0].starts_with(r#"{"g":1.0,"#),
        "the first occurrence's spelling: {reference:?}"
    );

    // Under a budget, or forced by the test hook, the grouping spills to disk and an outer
    // grouping counts the rows it reads back; the counts come out the same.
    let plain = layouts.plain.display().to_string();
    let sql = "select g, count(distinct x) as n from it group by g";
    for threads in ["1", "4"] {
        let output = logq(
            "jsonl",
            Some(plain.as_str()),
            None,
            sql,
            &["--threads", threads, "--max-memory", "4MiB"],
        );
        assert_eq!(
            rows(&output, sql),
            reference,
            "{sql} with a budget at --threads {threads}"
        );
        let output = Command::new(env!("CARGO_BIN_EXE_logq"))
            .env("LOGQ_SPILL_GROUP_ROWS", "5000")
            .env("LOGQ_SPILL_DISTINCT_ROWS", "5000")
            .args(["query", "--output", "ndjson", "--threads", threads, "--table"])
            .arg(format!("it:jsonl={plain}"))
            .arg(sql)
            .stdin(Stdio::null())
            .output()
            .unwrap();
        assert_eq!(
            rows(&output, sql),
            reference,
            "{sql} forced to spill at --threads {threads}"
        );
    }
}

#[test]
fn low_cardinality_distinct_succeeds_deterministically_under_256kib_at_12_threads() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("distinct_12.jsonl");
    let mut text = String::new();
    let mut i = 0usize;
    while text.len() < 4 * 1024 * 1024 {
        text.push_str(&format!(
            "{{\"s\":\"val-{:02}\",\"pad\":\"padding-0123456789abcdef\"}}\n",
            i % 12
        ));
        i += 1;
    }
    std::fs::write(&path, &text).unwrap();
    let table = path.display().to_string();
    let sql = "select distinct s from it";

    let reference = rows(&logq("jsonl", Some(&table), None, sql, &["--threads", "1"]), sql);
    assert_eq!(reference.len(), 12);

    for run in 0..3 {
        for threads in ["1", "4", "12"] {
            let output = logq(
                "jsonl",
                Some(&table),
                None,
                sql,
                &["--threads", threads, "--max-memory", "256KiB"],
            );
            assert_eq!(
                rows(&output, &format!("run {run}, --threads {threads}, 256KiB")),
                reference,
                "SELECT DISTINCT under 256KiB failed or drifted at --threads {threads} (run {run})"
            );
        }
    }
}

/// Regression 4.6: parallel `SELECT DISTINCT` must emit completed distinct rows prior to a
/// trailing malformed line instead of swallowing the entire output behind a blocking sink.
#[test]
fn parallel_distinct_emits_prior_rows_before_malformed_line() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("d.jsonl");
    let mut body = String::new();
    for i in 0..4_000 {
        body.push_str(&format!("{{\"k\":{},\"pad\":\"{}\"}}\n", i % 5, "x".repeat(40)));
    }
    body.push_str("{bad\n");
    std::fs::write(&path, &body).unwrap();
    let spec = format!("it:jsonl={}", path.display());
    let run = |threads: &str| {
        Command::new(env!("CARGO_BIN_EXE_logq"))
            .env("LOGQ_PARALLEL_SCAN_MIN_BYTES", "1")
            .args([
                "query",
                "--output",
                "ndjson",
                "--threads",
                threads,
                "--table",
                &spec,
                "select distinct k from it",
            ])
            .output()
            .unwrap()
    };
    let one = run("1");
    let four = run("4");
    assert!(!one.status.success());
    assert!(!four.status.success());
    assert_eq!(String::from_utf8_lossy(&one.stdout).lines().count(), 5);
    assert_eq!(four.stdout, one.stdout);
}
