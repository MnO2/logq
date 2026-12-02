//! `ORDER BY … LIMIT k` across pipelines, input layouts and thread counts.
//!
//! The result is the first `k` rows of the stable sort: ties — duplicate sort keys, and the
//! NULL/MISSING class, which sorts as one tie — keep input order exactly (`topN_merge` and
//! `topN_flatten` in `lean/Logq/Sort.lean`). The answer, its order and any error must not
//! depend on `--threads` or on how the input is laid out (one file large enough for the
//! parallel scan, shards, gzip, stdin). The stdin row pipeline is the reference; grouped
//! queries emit groups in first-occurrence order on every pipeline, so a tie at the LIMIT
//! cut under a partial ORDER BY is deterministic there too.
//! The grammar has no OFFSET, so there is no OFFSET case.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

/// The parallel scan memory-maps plain files of at least 16 MiB (`PARALLEL_THRESHOLD`).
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
    directory: tempfile::TempDir,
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
        directory,
        plain,
        compressed,
        shards: shards.join(","),
    }
}

/// Every layout and thread setting that must agree with the given reference rows: the
/// sequential and parallel scans of one file (`0` is the default, one worker per core), the
/// parallel gzip decoder, and sequential and parallel shards.
fn assert_same_as(reference: &[String], layouts: &Layouts, sql: &str) {
    let plain = layouts.plain.display().to_string();
    let compressed = layouts.compressed.display().to_string();
    for (name, table, settings) in [
        ("plain", plain.as_str(), &["1", "2", "4", "8", "0"][..]),
        ("gzip", compressed.as_str(), &["4"][..]),
        ("shards", layouts.shards.as_str(), &["1", "2", "4", "8"][..]),
    ] {
        for &threads in settings {
            let actual = rows(
                &logq("jsonl", Some(table), None, sql, &["--threads", threads]),
                &format!("{sql} ({name}, {threads} threads)"),
            );
            assert_eq!(
                actual, reference,
                "{sql}: {name} with --threads {threads} differs from the reference"
            );
        }
    }
}

/// Layouts and thread settings that must agree with the stdin row pipeline.
fn assert_same_everywhere(layouts: &Layouts, sql: &str) -> Vec<String> {
    let reference = rows(&logq("jsonl", None, Some(&layouts.plain), sql, &[]), sql);
    assert_same_as(&reference, layouts, sql);
    reference
}

/// Rows whose sort keys repeat across every scan task: `k` cycles through few values, `n` is a
/// numeric mix (with ties across Int/Float spellings, `-0.0`, NULL and MISSING), `id` is the
/// input ordinal, unique, and `s` carries unicode and line breaks.
fn spread_table() -> Vec<String> {
    const STRINGS: [&str; 4] = ["alpha", "β", "", "line\nbreak"];
    let mut rng = Rng(20_261_201);
    let mut lines = Vec::new();
    let mut bytes = 0;
    let mut row = 0u64;
    while bytes < PARALLEL_BYTES {
        let k = rng.below(7);
        let s = STRINGS[rng.below(STRINGS.len() as u64) as usize];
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
        let mut line = format!("{{\"k\":{k},\"id\":{row},\"s\":{}", serde_json::to_string(s).unwrap());
        if let Some(n) = n {
            line.push_str(&format!(",\"n\":{n}"));
        }
        line.push_str(&format!(",\"pad\":\"{}\"}}\n", "x".repeat(96 + (row % 7) as usize)));
        bytes += line.len();
        lines.push(line);
        row += 1;
    }
    lines
}

#[test]
fn top_n_keeps_the_sequential_order_on_every_layout_and_thread_count() {
    let lines = spread_table();
    let layouts = layouts(&lines, 5);
    assert!(std::fs::metadata(&layouts.plain).unwrap().len() >= 16 * 1024 * 1024);

    // Duplicate keys everywhere: `k` has seven values, `n` a handful, and ascending NULL and
    // MISSING sort last as one big tie — each cut hits a tie that input order must resolve.
    for sql in [
        "select k, id from it order by k asc limit 10",
        "select k, id from it order by k desc limit 7",
        "select n, id from it order by n asc, k desc limit 9",
        "select k, n, id from it order by n desc limit 8",
        "select s, id from it order by s asc, k asc limit 6",
        "select k, id from it where k >= 3 order by k asc limit 5",
    ] {
        let reference = assert_same_everywhere(&layouts, sql);
        assert!(!reference.is_empty(), "{sql} returned rows");
    }

    // NULL and MISSING sort first under DESC and keep input order among themselves: the first
    // rows must be the lowest ids without a numeric `n`.
    let nullish = assert_same_everywhere(&layouts, "select id, n from it order by n desc limit 4");
    assert_eq!(
        nullish,
        vec![
            r#"{"id":0,"n":null}"#.to_string(),
            r#"{"id":1,"n":null}"#.to_string(),
            r#"{"id":11,"n":null}"#.to_string(),
            r#"{"id":12,"n":null}"#.to_string(),
        ],
        "NULL and MISSING rows lead DESC in input order"
    );

    // LIMIT 0 returns nothing, and a LIMIT above the input returns the whole stable sort.
    assert_eq!(
        assert_same_everywhere(&layouts, "select k, id from it order by k asc limit 0"),
        Vec::<String>::new()
    );
    let all = assert_same_everywhere(
        &layouts,
        &format!(
            "select k, id from it order by k desc, id desc limit {}",
            lines.len() + 10_000
        ),
    );
    assert_eq!(all.len(), lines.len(), "LIMIT above the input returns every row");
}

#[test]
fn group_by_top_n_matches_the_row_pipeline_at_every_thread_count() {
    let lines = spread_table();
    let layouts = layouts(&lines, 5);

    // Low cardinality, a unique key (over 65,536 groups, the partitioned parallel merge), a
    // partial ORDER BY whose ties at the cut keep first-occurrence group order, and LIMIT 0.
    // The stdin row pipeline is the reference, like the scan tests.
    for sql in [
        "select k, count(*) as c from it group by k order by c desc, k asc limit 3",
        "select k, min(s) as m from it group by k order by m asc limit 4",
        "select id, count(*) as c from it group by id order by c desc, id asc limit 5",
        "select id, count(*) as c from it group by id order by c desc limit 5",
        "select id, min(n) as m from it group by id order by m asc limit 6",
        "select k, count(*) as c from it group by k order by c asc limit 0",
    ] {
        assert_same_everywhere(&layouts, sql);
    }
}

#[test]
fn group_by_emits_groups_in_first_occurrence_order_on_the_row_pipeline() {
    // Group emission order is the input order of a later ORDER BY, so it decides ties at a
    // LIMIT cut. The batch pipeline and the Lean model emit groups in first-occurrence
    // order; the row pipeline (stdin) must emit the same order, not the hash-map iteration
    // order of a per-process random seed, which made ties differ from run to run.
    let mut lines = Vec::new();
    let mut expected = Vec::new();
    for i in 0..120u64 {
        let k = (i * 77) % 120; // 77 and 120 are coprime: each key occurs exactly once
        lines.push(format!("{{\"k\":{k},\"b\":{}}}\n", k % 2));
        expected.push(format!("{{\"k\":{k},\"c\":1}}"));
    }
    let directory = tempfile::tempdir().unwrap();
    let plain = directory.path().join("table.jsonl");
    std::fs::write(&plain, lines.concat()).unwrap();
    let table = plain.display().to_string();

    // Without ORDER BY, groups arrive in first-occurrence order on both pipelines.
    let sql = "select k, count(*) as c from it group by k";
    let row = rows(&logq("jsonl", None, Some(&plain), sql, &[]), sql);
    assert_eq!(
        row, expected,
        "row-path GROUP BY emits groups in first-occurrence order"
    );
    let batch = rows(
        &logq("jsonl", Some(table.as_str()), None, sql, &["--threads", "1"]),
        sql,
    );
    assert_eq!(batch, expected, "batch GROUP BY emits groups in first-occurrence order");

    // Every (k, b) group counts one row, so this ORDER BY is a single tie spanning the
    // LIMIT cut: the first group in first-occurrence order wins, on every pipeline alike.
    let sql = "select k, b, count(*) as a0 from it group by k, b order by a0 desc limit 1";
    let tied = vec![r#"{"k":0,"b":0,"a0":1}"#.to_string()];
    let row = rows(&logq("jsonl", None, Some(&plain), sql, &[]), sql);
    assert_eq!(
        row, tied,
        "the tie at the cut resolves to the first group on the row pipeline"
    );
    let batch = rows(
        &logq("jsonl", Some(table.as_str()), None, sql, &["--threads", "1"]),
        sql,
    );
    assert_eq!(
        batch, tied,
        "the tie at the cut resolves to the first group on the batch pipeline"
    );
}

#[test]
fn top_n_memory_budget_fails_and_succeeds_alike() {
    let lines = spread_table();
    let layouts = layouts(&lines, 4);
    let plain = layouts.plain.display().to_string();
    let sql = "select k, id, pad from it order by k asc, id asc limit 8";

    // A generous budget returns the same rows at every thread count.
    let reference = rows(
        &logq(
            "jsonl",
            Some(plain.as_str()),
            None,
            sql,
            &["--threads", "1", "--max-memory", "256mb"],
        ),
        sql,
    );
    for threads in ["2", "4", "0"] {
        let actual = rows(
            &logq(
                "jsonl",
                Some(plain.as_str()),
                None,
                sql,
                &["--threads", threads, "--max-memory", "256mb"],
            ),
            &format!("{sql} (budget, {threads} threads)"),
        );
        assert_eq!(actual, reference, "budgeted top-N differs at --threads {threads}");
    }

    // A budget below a single retained row fails identically at every thread count: the
    // per-worker heaps and the merge all charge the one query tracker.
    let mut failures = Vec::new();
    for threads in ["1", "4"] {
        let output = logq(
            "jsonl",
            Some(plain.as_str()),
            None,
            sql,
            &["--threads", threads, "--max-memory", "200"],
        );
        assert!(
            !output.status.success(),
            "a 200-byte budget must fail at --threads {threads}"
        );
        assert!(output.stdout.is_empty(), "no rows before the budget error");
        failures.push((
            output.status.code(),
            String::from_utf8_lossy(&output.stderr).into_owned(),
        ));
    }
    assert_eq!(failures[0], failures[1], "budget failure differs between thread counts");
    assert!(
        failures[0].1.to_lowercase().contains("memory"),
        "budget error names the memory budget: {}",
        failures[0].1
    );
}

#[test]
fn elb_top_n_matches_one_thread_on_the_typed_parallel_scan() {
    // The typed-format route parses ELB columns into typed batches; the per-worker heaps and
    // the consumer merge must return the stdin row pipeline's rows. The status code ties on
    // five values, and the processing time rises in long ramps, so most rows of a ramp beat a
    // task-local heap — the worker-range split keeps that cheap.
    let mut lines = Vec::new();
    let mut bytes = 0usize;
    let mut i = 0u64;
    while bytes < PARALLEL_BYTES {
        let status = [200, 301, 404, 500, 503][(i % 5) as usize];
        let line = format!(
            "2026-07-11T{:02}:{:02}:{:02}.{:06}Z elb-test 192.0.2.{}:{} 10.0.{}.{}:80 \
             0.0001 {} 0.0002 {status} {status} 0 {} \
             \"GET https://example.test/p{} HTTP/1.1\" \"logq-test-agent\" \
             ECDHE-RSA-AES128-GCM-SHA256 TLSv1.2\n",
            (i / 3600) % 24,
            (i / 60) % 60,
            i % 60,
            i % 1_000_000,
            i % 250 + 1,
            10_000 + i % 50_000,
            i % 16,
            i % 250 + 1,
            ((i * 17) % 50_000) as f64 / 10_000.0,
            i % 9_973,
            i % 97,
        );
        bytes += line.len();
        lines.push(line);
        i += 1;
    }
    let directory = tempfile::tempdir().unwrap();
    let plain = directory.path().join("table.log");
    std::fs::write(&plain, lines.concat()).unwrap();
    assert!(std::fs::metadata(&plain).unwrap().len() >= 16 * 1024 * 1024);
    let table = plain.display().to_string();
    for sql in [
        "select elb_status_code, sent_bytes from it order by elb_status_code asc, sent_bytes desc limit 7",
        "select backend_processing_time, elb_status_code from it order by backend_processing_time desc limit 6",
        "select elb_status_code, backend_processing_time from it \
         where elb_status_code in ('500', '503') order by backend_processing_time asc limit 5",
    ] {
        let reference = rows(&logq("elb", None, Some(&plain), sql, &[]), sql);
        assert!(!reference.is_empty(), "{sql} returned rows");
        for threads in ["1", "2", "4", "0"] {
            let actual = rows(
                &logq("elb", Some(table.as_str()), None, sql, &["--threads", threads]),
                &format!("{sql} (elb, {threads} threads)"),
            );
            assert_eq!(
                actual, reference,
                "{sql}: elb with --threads {threads} differs from the row pipeline"
            );
        }
    }
}

#[test]
fn top_n_surfaces_input_errors_like_one_thread() {
    let lines = spread_table();
    let layouts = layouts(&lines, 4);

    // A malformed line close to the end of the big file: the whole input is read (no LIMIT
    // pushdown below ORDER BY), so every thread count reports the same error and no rows.
    let broken = layouts.directory.path().join("broken.jsonl");
    let mut text = lines.concat();
    text.push_str("{\"k\":definitely not json}\n");
    text.push_str(&lines[0]);
    std::fs::write(&broken, text).unwrap();
    let broken = broken.display().to_string();

    // A malformed line inside a middle shard of a sharded table.
    let bad_shard = layouts.directory.path().join("bad-shard.jsonl");
    std::fs::write(&bad_shard, "{\"k\":definitely not json}\n").unwrap();
    let shards: Vec<&str> = layouts.shards.split(',').collect();
    let bad_shards = format!("{},{},{}", shards[0], bad_shard.display(), shards[2..].join(","));

    for sql in [
        "select k, id from it order by k asc, id asc limit 5",
        "select k, count(*) as c from it group by k order by c desc, k asc limit 3",
    ] {
        for (name, table) in [("plain", broken.as_str()), ("shards", bad_shards.as_str())] {
            let mut failures = Vec::new();
            for threads in ["1", "4"] {
                let output = logq("jsonl", Some(table), None, sql, &["--threads", threads]);
                assert!(
                    !output.status.success(),
                    "{sql} ({name}): malformed input must fail at --threads {threads}"
                );
                assert!(
                    output.stdout.is_empty(),
                    "{sql} ({name}): no rows accompany the error at --threads {threads}"
                );
                failures.push((
                    output.status.code(),
                    String::from_utf8_lossy(&output.stderr).into_owned(),
                ));
            }
            assert_eq!(
                failures[0], failures[1],
                "{sql} ({name}): the error depends on the thread count"
            );
        }
    }
}
