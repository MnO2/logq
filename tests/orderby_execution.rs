//! Full `ORDER BY` (no LIMIT) across pipelines, input layouts, thread counts and memory budgets.
//!
//! The result is the stable sort of the input: rows with equal sort keys — duplicate keys, the
//! NULL/MISSING class, `-0.0`/`0.0`, `Int`/`Float` spellings of one number — keep input order
//! exactly (`stableSort` in `lean/Logq/Sort.lean`). The batch pipeline sorts normalized key
//! prefixes in parallel and, under `--max-memory`, spills sorted runs to a temporary file and
//! merges them (`kWayMerge_eq_stableSort`); neither may change the answer. The stdin row
//! pipeline is the reference.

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

/// Run a query; `table` is the source after `it:jsonl=`, or `None` for stdin.
fn logq(table: Option<&str>, stdin: Option<&Path>, sql: &str, args: &[&str]) -> Output {
    logq_with_env(table, stdin, sql, args, &[])
}

fn logq_with_env(table: Option<&str>, stdin: Option<&Path>, sql: &str, args: &[&str], env: &[(&str, &str)]) -> Output {
    let source = table.unwrap_or("stdin");
    let mut command = Command::new(env!("CARGO_BIN_EXE_logq"));
    command
        .args(["query", "--output", "ndjson", "--table"])
        .arg(format!("it:jsonl={source}"))
        .args(args)
        .arg(sql)
        .env_remove("LOGQ_SORT_RUN_ROWS")
        .env_remove("LOGQ_SORT_FAN_IN")
        .envs(env.iter().copied());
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

/// Every layout and thread setting that must return exactly the reference rows.
fn assert_same_as(reference: &[String], layouts: &Layouts, sql: &str, extra: &[&str]) {
    let plain = layouts.plain.display().to_string();
    let compressed = layouts.compressed.display().to_string();
    for (name, table, settings) in [
        ("plain", plain.as_str(), &["1", "4", "0"][..]),
        ("gzip", compressed.as_str(), &["4"][..]),
        ("shards", layouts.shards.as_str(), &["1", "4"][..]),
    ] {
        for &threads in settings {
            let mut args = vec!["--threads", threads];
            args.extend_from_slice(extra);
            let actual = rows(
                &logq(Some(table), None, sql, &args),
                &format!("{sql} ({name}, {threads} threads, {extra:?})"),
            );
            assert_eq!(
                actual.len(),
                reference.len(),
                "{sql}: {name} --threads {threads} {extra:?}"
            );
            if let Some(position) = actual.iter().zip(reference).position(|(a, b)| a != b) {
                panic!(
                    "{sql}: {name} with --threads {threads} {extra:?} differs from the reference at row {position}:\n  \
                     actual   {}\n  expected {}",
                    actual[position], reference[position]
                );
            }
        }
    }
}

/// Layouts and thread settings that must agree with the stdin row pipeline.
fn assert_same_everywhere(layouts: &Layouts, sql: &str) -> Vec<String> {
    let reference = rows(&logq(None, Some(&layouts.plain), sql, &[]), sql);
    assert_same_as(&reference, layouts, sql, &[]);
    reference
}

/// Sort keys that stress every encoding of the normalized-key sort:
/// * `m`: integers only (typed `Int64`), many ties;
/// * `f`: floats only (typed `Float64`) with `-0.0`/`0.0`;
/// * `t`: 24-byte timestamps sharing long prefixes (typed strings, wider than 16 bytes);
/// * `n`: a dynamic mix — MISSING, NULL, Int/Float spellings of one number, values at and
///   beyond `±2^53` and `2^63` where `i64 as f64` rounds, strings, booleans, objects, arrays;
/// * `s`: strings with embedded NUL, shared prefixes longer than any key prefix, unicode;
/// * `k`: seven values, for ties and filters; `id` is the input ordinal.
fn sort_table() -> Vec<String> {
    const STRINGS: [&str; 10] = [
        "alpha",
        "β",
        "",
        "line\nbreak",
        "a",
        "a\u{0}",
        "a\u{0}b",
        "alphabet",
        "ALPHA",
        "\u{10FFFF}",
    ];
    const NUMBERS: [&str; 16] = [
        "null",
        "1.5",
        "1",
        "\"1\"",
        "1.0",
        "-0.0",
        "0.0",
        "0",
        "9007199254740993",
        "9007199254740992",
        "9007199254740992.0",
        "9223372036854775807",
        "9.223372036854775808e18",
        "-9007199254740993",
        "-9007199254740992.0",
        "true",
    ];
    let mut rng = Rng(20_261_204);
    let mut lines = Vec::new();
    let mut bytes = 0;
    let mut row = 0u64;
    while bytes < PARALLEL_BYTES {
        let k = rng.below(7);
        let m = rng.below(1000) as i64 - 500;
        let f = match rng.below(64) {
            0 => "-0.0".to_string(),
            1 => "0.0".to_string(),
            v => format!("{:?}", (v as f64 - 32.0) / 8.0),
        };
        let t = format!(
            "2026-07-11T00:{:02}:{:02}.{:03}Z",
            rng.below(3),
            rng.below(60),
            rng.below(4) * 250
        );
        let s = match rng.below(14) {
            index @ 0..=9 => STRINGS[index as usize].to_string(),
            10 | 11 => format!(
                "a-shared-prefix-that-is-much-longer-than-thirty-two-bytes-{:02}",
                rng.below(20)
            ),
            _ => format!("req-{:012}", rng.below(50)),
        };
        let n = match rng.below(22) {
            0 => None,
            index @ 1..=16 => Some(NUMBERS[index as usize - 1].to_string()),
            17 => Some("{\"o\":1}".to_string()),
            18 => Some("[1,2]".to_string()),
            _ => Some((row % 3).to_string()),
        };
        let mut line = format!(
            "{{\"k\":{k},\"id\":{row},\"m\":{m},\"f\":{f},\"t\":\"{t}\",\"s\":{}",
            serde_json::to_string(&s).unwrap()
        );
        if let Some(n) = n {
            line.push_str(&format!(",\"n\":{n}"));
        }
        line.push_str(&format!(",\"pad\":\"{}\"}}\n", "x".repeat(40 + (row % 7) as usize)));
        bytes += line.len();
        lines.push(line);
        row += 1;
    }
    lines
}

const FULL_SORT_QUERIES: [&str; 9] = [
    "select id, m from it order by m asc",
    "select id, f from it order by f desc",
    "select id, t, m from it order by t desc, m asc",
    "select id, n from it order by n asc",
    "select id, n, m from it order by n desc, m desc",
    "select id, s, k from it order by s asc, k desc",
    "select id, s from it where k >= 3 order by s desc",
    "select id, k, f, t from it order by k asc, f asc, t asc",
    "select id, missing_key from it order by missing_key asc",
];

#[test]
fn full_sort_keeps_the_stable_order_on_every_layout_and_thread_count() {
    let lines = sort_table();
    let layouts = layouts(&lines, 5);
    assert!(std::fs::metadata(&layouts.plain).unwrap().len() >= 16 * 1024 * 1024);

    for sql in FULL_SORT_QUERIES {
        let reference = assert_same_everywhere(&layouts, sql);
        assert!(!reference.is_empty(), "{sql} returned rows");
    }

    // A key that never appears is one all-MISSING tie: the stable sort is the input order.
    let all = assert_same_everywhere(&layouts, "select id, missing_key from it order by missing_key desc");
    assert_eq!(all.len(), lines.len());
    assert!(
        all.iter()
            .enumerate()
            .all(|(index, row)| row.starts_with(&format!("{{\"id\":{index},"))),
        "an all-MISSING key keeps input order"
    );
}

/// Exact expectations on a small table that still reaches the batch sort: the order of
/// `compare_values`, with ties in input order.
#[test]
fn full_sort_orders_mixed_values_exactly() {
    let table = [
        r#"{"id":0,"v":"b"}"#,
        r#"{"id":1,"v":9007199254740993}"#,
        r#"{"id":2,"v":null}"#,
        r#"{"id":3,"v":9007199254740992.0}"#,
        r#"{"id":4,"v":true}"#,
        r#"{"id":5}"#,
        r#"{"id":6,"v":9007199254740992}"#,
        r#"{"id":7,"v":"a\u0000"}"#,
        r#"{"id":8,"v":-0.0}"#,
        r#"{"id":9,"v":"a"}"#,
        r#"{"id":10,"v":0}"#,
        r#"{"id":11,"v":[1]}"#,
        r#"{"id":12,"v":{"x":1}}"#,
        r#"{"id":13,"v":false}"#,
        r#"{"id":14,"v":9223372036854775807}"#,
        r#"{"id":15,"v":9.223372036854775808e18}"#,
        r#"{"id":16,"v":"a-shared-prefix-that-is-much-longer-than-thirty-two-bytes-2"}"#,
        r#"{"id":17,"v":"a-shared-prefix-that-is-much-longer-than-thirty-two-bytes-1"}"#,
        r#"{"id":18,"v":0.0}"#,
        r#"{"id":19,"v":[0]}"#,
    ];
    let directory = tempfile::tempdir().unwrap();
    let plain = directory.path().join("table.jsonl");
    std::fs::write(&plain, table.join("\n") + "\n").unwrap();
    let path = plain.display().to_string();

    // Booleans, numbers (exact across Int and Float, signed zeros tied), strings bytewise,
    // objects, arrays, then NULL and MISSING as one tie; every tie in input order.
    let ascending = [13, 4, 8, 10, 18, 3, 6, 1, 14, 15, 9, 7, 17, 16, 0, 12, 11, 19, 2, 5];
    let ids = |rows: Vec<String>| -> Vec<u64> {
        rows.iter()
            .map(|row| {
                let value: serde_json::Value = serde_json::from_str(row).unwrap();
                value["id"].as_u64().unwrap()
            })
            .collect()
    };
    for threads in ["1", "4"] {
        let asc = ids(rows(
            &logq(
                Some(&path),
                None,
                "select id, v from it order by v asc",
                &["--threads", threads],
            ),
            "asc",
        ));
        assert_eq!(asc, ascending, "ascending, --threads {threads}");

        // DESC reverses the classes but not the order inside a tie.
        let desc = ids(rows(
            &logq(
                Some(&path),
                None,
                "select id, v from it order by v desc",
                &["--threads", threads],
            ),
            "desc",
        ));
        assert_eq!(
            desc,
            [2, 5, 11, 19, 12, 0, 16, 17, 7, 9, 15, 14, 1, 3, 6, 8, 10, 18, 4, 13],
            "descending, --threads {threads}"
        );
    }
    let row = ids(rows(
        &logq(None, Some(&plain), "select id, v from it order by v asc", &[]),
        "row pipeline",
    ));
    assert_eq!(row, ascending, "the row pipeline agrees");
}

fn assert_rows_eq(actual: &[String], reference: &[String], context: &str) {
    assert_eq!(actual.len(), reference.len(), "{context}");
    if let Some(position) = actual.iter().zip(reference).position(|(a, b)| a != b) {
        panic!(
            "{context} differs from the reference at row {position}:\n  actual   {}\n  expected {}",
            actual[position], reference[position]
        );
    }
}

/// A budget far below the retained rows no longer fails the sort: sorted runs go to a
/// temporary file and are merged, with the answer of the in-memory sort, on the batch
/// pipeline at every thread count and layout and on the row pipeline.
#[test]
fn full_sort_spills_under_a_memory_budget_and_returns_the_same_rows() {
    let lines = sort_table();
    let layouts = layouts(&lines, 5);
    let plain = layouts.plain.display().to_string();
    let compressed = layouts.compressed.display().to_string();

    for sql in [
        "select id, s, t, pad from it order by s asc, t desc",
        "select id, n, f, t, pad from it order by n desc, f asc",
        "select id, t, m, pad from it where k >= 2 order by t asc, m desc",
    ] {
        let reference = rows(&logq(None, Some(&layouts.plain), sql, &[]), sql);
        assert!(reference.len() > 50_000, "{sql} sorts most of the table");
        // Explicit thread counts: the scan above the sort charges the batches its workers
        // hold ready to the same budget, a few per worker.
        for (name, table, threads) in [
            ("plain", plain.as_str(), "1"),
            ("plain", plain.as_str(), "4"),
            ("gzip", compressed.as_str(), "4"),
            ("shards", layouts.shards.as_str(), "1"),
            ("shards", layouts.shards.as_str(), "4"),
        ] {
            let actual = rows(
                &logq(Some(table), None, sql, &["--threads", threads, "--max-memory", "8MiB"]),
                &format!("{sql} ({name}, {threads} threads, 8MiB)"),
            );
            assert_rows_eq(
                &actual,
                &reference,
                &format!("{sql}: {name} --threads {threads} under 8MiB"),
            );
        }
        let row = rows(
            &logq(None, Some(&layouts.plain), sql, &["--max-memory", "8MiB"]),
            &format!("{sql} (row pipeline, 8MiB)"),
        );
        assert_rows_eq(&row, &reference, &format!("{sql}: row pipeline under 8MiB"));
    }

    // A budget that cannot hold even a two-way merge still fails, on every pipeline alike.
    let sql = "select id, s, t, pad from it order by s asc";
    for (table, stdin, threads) in [
        (Some(plain.as_str()), None, "1"),
        (Some(plain.as_str()), None, "4"),
        (None, Some(layouts.plain.as_path()), "1"),
    ] {
        let output = logq(table, stdin, sql, &["--threads", threads, "--max-memory", "8KiB"]);
        assert!(!output.status.success(), "{sql}: an 8KiB budget must fail");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("query exceeded memory budget (--max-memory)"),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

/// The test hook cuts a run every few rows whatever the budget, and caps the merge fan-in so
/// that runs are merged in several passes: every query of the main test returns the same rows.
#[test]
fn forced_runs_and_merge_passes_return_the_stable_sort() {
    let lines = sort_table();
    let layouts = layouts(&lines, 5);
    let plain = layouts.plain.display().to_string();

    for sql in FULL_SORT_QUERIES {
        let reference = rows(&logq(None, Some(&layouts.plain), sql, &[]), sql);
        for (run_rows, fan_in) in [("50000", "2"), ("7001", "3")] {
            let env = [("LOGQ_SORT_RUN_ROWS", run_rows), ("LOGQ_SORT_FAN_IN", fan_in)];
            for threads in ["1", "4"] {
                let actual = rows(
                    &logq_with_env(Some(&plain), None, sql, &["--threads", threads], &env),
                    &format!("{sql} (runs of {run_rows}, fan-in {fan_in}, {threads} threads)"),
                );
                assert_rows_eq(
                    &actual,
                    &reference,
                    &format!("{sql}: runs of {run_rows} rows, fan-in {fan_in}, --threads {threads}"),
                );
            }
            let row = rows(
                &logq_with_env(None, Some(&layouts.plain), sql, &[], &env),
                &format!("{sql} (row pipeline, runs of {run_rows}, fan-in {fan_in})"),
            );
            assert_rows_eq(
                &row,
                &reference,
                &format!("{sql}: row pipeline, runs of {run_rows} rows, fan-in {fan_in}"),
            );
        }
    }
}

/// Runs of one to three rows over the small mixed table: every value kind crosses the run
/// file, and ties are spread over many runs.
#[test]
fn tiny_runs_keep_every_value_kind_and_tie_order() {
    let table = [
        r#"{"id":0,"v":"b","w":{"a":[1,{"b":null}],"z":-0.0}}"#,
        r#"{"id":1,"v":9007199254740993,"w":[1.5,"x",true,null]}"#,
        r#"{"id":2,"v":null,"w":"line\nbreak"}"#,
        r#"{"id":3,"v":9007199254740992.0}"#,
        r#"{"id":4,"v":true,"w":-0.0}"#,
        r#"{"id":5}"#,
        r#"{"id":6,"v":9007199254740992,"w":1e300}"#,
        r#"{"id":7,"v":"a\u0000","w":"\u0000"}"#,
        r#"{"id":8,"v":-0.0,"w":0.1}"#,
        r#"{"id":9,"v":"a","w":""}"#,
        r#"{"id":10,"v":0,"w":-9223372036854775808}"#,
        r#"{"id":11,"v":[1],"w":[]}"#,
        r#"{"id":12,"v":{"x":1},"w":{}}"#,
        r#"{"id":13,"v":false,"w":"β"}"#,
        r#"{"id":14,"v":9223372036854775807,"w":4.9e-324}"#,
        r#"{"id":15,"v":9.223372036854775808e18,"w":null}"#,
        r#"{"id":16,"v":0.0,"w":1}"#,
        r#"{"id":17,"v":[0],"w":1.0}"#,
    ];
    let directory = tempfile::tempdir().unwrap();
    let plain = directory.path().join("table.jsonl");
    std::fs::write(&plain, table.join("\n") + "\n").unwrap();
    let path = plain.display().to_string();

    for sql in [
        "select id, v, w from it order by v asc",
        "select id, v, w from it order by v desc",
        "select id, w, v from it order by w asc, v desc",
    ] {
        let reference = rows(&logq(Some(&path), None, sql, &["--threads", "1"]), sql);
        assert_eq!(reference.len(), table.len());
        for run_rows in ["1", "2", "3", "5"] {
            for fan_in in ["2", "64"] {
                let env = [("LOGQ_SORT_RUN_ROWS", run_rows), ("LOGQ_SORT_FAN_IN", fan_in)];
                let batch = rows(&logq_with_env(Some(&path), None, sql, &["--threads", "1"], &env), sql);
                assert_eq!(batch, reference, "{sql}: batch, runs of {run_rows}, fan-in {fan_in}");
                let row = rows(&logq_with_env(None, Some(&plain), sql, &[], &env), sql);
                assert_eq!(
                    row, reference,
                    "{sql}: row pipeline, runs of {run_rows}, fan-in {fan_in}"
                );
            }
        }
    }
}

/// CSV, JSON and NDJSON output of a large result — formatted a batch at a time on worker
/// threads — is byte for byte the output of the row pipeline, at every thread count, with and
/// without a full sort.
#[test]
fn large_output_bytes_match_the_row_pipeline_in_every_format() {
    let lines = sort_table();
    let layouts = layouts(&lines, 3);
    let plain = layouts.plain.display().to_string();
    let run = |table: Option<&str>, stdin: Option<&Path>, sql: &str, format: &str, threads: &str| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_logq"));
        command
            .args(["query", "--output", format, "--threads", threads, "--table"])
            .arg(format!("it:jsonl={}", table.unwrap_or("stdin")))
            .arg(sql);
        match stdin {
            Some(path) => command.stdin(Stdio::from(std::fs::File::open(path).unwrap())),
            None => command.stdin(Stdio::null()),
        };
        let output = command.output().unwrap();
        assert!(
            output.status.success(),
            "{sql} ({format}, {threads} threads): {}",
            String::from_utf8_lossy(&output.stderr)
        );
        output.stdout
    };
    for sql in [
        "select id, s, n, f, t from it where k >= 1",
        "select id, s, n, f, t, s from it order by n desc, s asc",
    ] {
        for format in ["csv", "json", "ndjson"] {
            let reference = run(None, Some(&layouts.plain), sql, format, "1");
            assert!(reference.len() > 4 * 1024 * 1024, "{sql} ({format}) is a large result");
            for threads in ["1", "4", "0"] {
                let actual = run(Some(&plain), None, sql, format, threads);
                assert!(
                    actual == reference,
                    "{sql}: {format} output with --threads {threads} differs from the row pipeline \
                     ({} bytes against {})",
                    actual.len(),
                    reference.len()
                );
            }
        }
    }
}

/// Row-pipeline `ORDER BY` over a parallel batch child (triggered by `SELECT *` + nested path sort
/// key) must stay monotonic as `--max-memory` increases across worker-activation boundaries.
#[test]
fn row_sort_over_parallel_child_is_monotonic_across_memory_budgets() {
    let dir = tempfile::tempdir().unwrap();
    let plain = dir.path().join("nested_sort.jsonl");
    let pad = "p".repeat(600);
    let mut body = String::with_capacity(18 * 1024 * 1024);
    let mut i = 0u64;
    while body.len() < PARALLEL_BYTES {
        let k = (i.wrapping_mul(2_654_435_761)) % 50_000;
        body.push_str(&format!("{{\"id\":{i},\"obj\":{{\"k\":{k}}},\"pad\":\"{pad}\"}}\n"));
        i += 1;
    }
    std::fs::write(&plain, &body).unwrap();
    let table = plain.display().to_string();
    let sql = "select * from it order by obj.k asc, id asc";

    let reference = rows(&logq(Some(&table), None, sql, &["--threads", "1"]), sql);
    assert_eq!(reference.len(), i as usize);

    for budget in ["1MiB", "4MiB", "8MiB", "16MiB", "32MiB", "64MiB"] {
        let actual = rows(
            &logq(Some(&table), None, sql, &["--threads", "4", "--max-memory", budget]),
            &format!("{sql} (--threads 4 --max-memory {budget})"),
        );
        assert_rows_eq(
            &actual,
            &reference,
            &format!("row sort over parallel child at --threads 4 --max-memory {budget}"),
        );
    }
}

#[test]
fn order_by_qualified_expr_and_distinct_star_sort_correctly_and_validate_scope() {
    let dir = tempfile::tempdir().unwrap();
    let it = dir.path().join("it.jsonl");
    let a = dir.path().join("a.jsonl");
    let b = dir.path().join("b.jsonl");
    std::fs::write(&it, "{\"id\":1,\"x\":5}\n{\"id\":2,\"x\":3}\n{\"id\":3,\"x\":7}\n").unwrap();
    std::fs::write(&a, "{\"id\":1,\"x\":10}\n{\"id\":2,\"x\":20}\n").unwrap();
    std::fs::write(&b, "{\"id\":1,\"y\":100}\n{\"id\":2,\"y\":50}\n").unwrap();
    let it_arg = format!("it:jsonl={}", it.display());
    let a_arg = format!("a:jsonl={}", a.display());
    let b_arg = format!("b:jsonl={}", b.display());

    // 1. `SELECT *, <extra> ... ORDER BY t.x + 1 DESC`
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--table",
            &it_arg,
            "select *, 1 as extra from it as t order by t.x + 1 desc",
        ])
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    let v: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let ids: Vec<i64> = v
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["id"].as_i64().unwrap())
        .collect();
    assert_eq!(ids, vec![3, 1, 2], "SELECT *, extra ORDER BY t.x + 1 DESC: {v}");

    // 2. `SELECT DISTINCT * FROM it AS t ORDER BY t.x DESC`
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--table",
            &it_arg,
            "select distinct * from it as t order by t.x desc",
        ])
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    let v: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let ids: Vec<i64> = v
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["id"].as_i64().unwrap())
        .collect();
    assert_eq!(ids, vec![3, 1, 2], "SELECT DISTINCT * ORDER BY t.x DESC: {v}");

    // 3. `SELECT DISTINCT a.* FROM a JOIN b ... ORDER BY a.x DESC` sorts properly
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--table",
            &a_arg,
            "--table",
            &b_arg,
            "select distinct a.* from a inner join b on a.id = b.id order by a.x desc",
        ])
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    let v: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let ids: Vec<i64> = v
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["id"].as_i64().unwrap())
        .collect();
    assert_eq!(ids, vec![2, 1], "SELECT DISTINCT a.* ORDER BY a.x DESC: {v}");

    // 4. `SELECT DISTINCT a.* FROM a JOIN b ... ORDER BY b.y` must be rejected (not in DISTINCT output)
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--table",
            &a_arg,
            "--table",
            &b_arg,
            "select distinct a.* from a inner join b on a.id = b.id order by b.y",
        ])
        .output()
        .unwrap();
    assert!(
        !out.status.success(),
        "SELECT DISTINCT a.* ORDER BY b.y should fail, got: {}",
        String::from_utf8_lossy(&out.stdout)
    );
}
