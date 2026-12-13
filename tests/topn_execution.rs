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

fn zstd(bytes: &[u8]) -> Vec<u8> {
    zstd::stream::encode_all(bytes, 1).unwrap()
}

/// About 6 MiB of CSV records (the header first), which the chunked stream reader (plain CSV,
/// `.csv.gz`, `.csv.zst`) cuts into a dozen record-aligned chunks of 512 KiB to 1 MiB. `k` has
/// seven values and `n` a few (an empty field, NULL, in every ninth row), so every sort key
/// ties across chunks; `s` needs quoting (commas, quotes, a line break); `id` is the input
/// ordinal.
fn chunked_csv_records() -> Vec<String> {
    const STRINGS: [&str; 5] = ["alpha", "\"quoted, \"\"comma\"\"\"", "β", "\"two\nlines\"", "zeta"];
    let mut rng = Rng(20_261_206);
    let mut records = vec!["k,id,n,s,pad\n".to_string()];
    let mut bytes = 0;
    let mut row = 0u64;
    while bytes < 6 * 1024 * 1024 {
        let k = rng.below(7);
        let n = match row % 9 {
            0 => String::new(),
            1 => "1.5".into(),
            2 => "1".into(),
            3 => "1.0".into(),
            4 => "-0.0".into(),
            _ => (row % 4).to_string(),
        };
        let s = STRINGS[rng.below(STRINGS.len() as u64) as usize];
        let pad = "x".repeat(40 + (row % 13) as usize);
        let record = format!("{k},{row},{n},{s},{pad}\n");
        bytes += record.len();
        records.push(record);
        row += 1;
    }
    records
}

/// `ORDER BY … LIMIT k` over chunked sources keeps one heap per worker across its chunks; the
/// candidates carry their `(chunk, row)` position, so ties resolve exactly as the sequential
/// stable sort does (`topN_worker_heaps` in `lean/Logq/Sort.lean`), at every thread count and
/// for every compression, and for limits that span several chunks.
#[test]
fn chunked_top_n_keeps_the_sequential_order_across_chunks() {
    let records = chunked_csv_records();
    let text = records.concat();
    let directory = tempfile::tempdir().unwrap();
    let plain = directory.path().join("table.csv");
    let gz = directory.path().join("table.csv.gz");
    let zst = directory.path().join("table.csv.zst");
    std::fs::write(&plain, &text).unwrap();
    std::fs::write(&gz, gzip(text.as_bytes())).unwrap();
    std::fs::write(&zst, zstd(text.as_bytes())).unwrap();
    let (plain, gz, zst) = (
        plain.display().to_string(),
        gz.display().to_string(),
        zst.display().to_string(),
    );

    for sql in [
        "select k, id from it order by k asc limit 10",
        "select k, n, id from it order by k desc, n asc limit 3000",
        "select id, n from it order by n desc limit 25",
        "select s, k, id from it order by s asc, k desc limit 7",
        "select k, id, n from it where k >= 3 order by n asc, k asc limit 16384",
        "select id, k from it order by id desc limit 5",
        "select k, id from it order by k asc limit 0",
    ] {
        let stdin = rows(&logq("csv", None, Some(Path::new(&plain)), sql, &[]), sql);
        let reference = rows(&logq("csv", Some(plain.as_str()), None, sql, &["--threads", "1"]), sql);
        assert_eq!(reference, stdin, "{sql}: one thread differs from the stdin row reader");
        for (name, table, settings) in [
            ("csv", plain.as_str(), &["2", "4", "0"][..]),
            ("csv.gz", gz.as_str(), &["3"][..]),
            ("csv.zst", zst.as_str(), &["8"][..]),
        ] {
            for &threads in settings {
                let actual = rows(
                    &logq("csv", Some(table), None, sql, &["--threads", threads]),
                    &format!("{sql} ({name}, {threads} threads)"),
                );
                assert_eq!(
                    actual, reference,
                    "{sql}: {name} with --threads {threads} differs from one thread"
                );
            }
        }
    }

    // A limit above the input returns the whole stable sort.
    let sql = format!("select k, id from it order by k desc limit {}", records.len() + 5);
    let reference = rows(
        &logq("csv", Some(plain.as_str()), None, &sql, &["--threads", "1"]),
        &sql,
    );
    assert_eq!(reference.len(), records.len() - 1);
    let actual = rows(&logq("csv", Some(gz.as_str()), None, &sql, &["--threads", "4"]), &sql);
    assert_eq!(actual, reference, "{sql}: gzip with four threads");
}

/// The per-worker heaps read every chunk; when several chunks fail, the error is the first
/// failing row's in input order, as on one thread, whichever worker meets it first.
#[test]
fn chunked_top_n_reports_the_first_error_in_input_order() {
    let mut records = chunked_csv_records();
    // Only the two rows with `k = 9` pass the filter: `n + 1` fails on a word (Invalid
    // Arguments), `cast(s as int)` on another (Type Mismatch). They sit chunks apart; both
    // orders are checked.
    let early = records.len() / 10;
    let late = records.len() - records.len() / 10;
    let directory = tempfile::tempdir().unwrap();
    let mut cases = Vec::new();
    for (first, second, expected) in [
        ("9,0,word,7,x\n", "9,0,1,zzz,x\n", "Invalid Arguments"),
        ("9,0,1,zzz,x\n", "9,0,word,7,x\n", "Type Mismatch"),
    ] {
        records[early] = first.to_string();
        records[late] = second.to_string();
        let body = records.concat();
        let index = cases.len();
        let plain = directory.path().join(format!("bad-{index}.csv"));
        let gz = directory.path().join(format!("bad-{index}.csv.gz"));
        std::fs::write(&plain, &body).unwrap();
        std::fs::write(&gz, gzip(body.as_bytes())).unwrap();
        cases.push((plain.display().to_string(), gz.display().to_string(), expected));
    }
    let sql = "select k, id, n + 1 as m, cast(s as int) as c from it where k = 9 order by k asc limit 5";
    for (plain, gz, expected) in cases {
        let mut failures = Vec::new();
        for (table, threads) in [(&plain, "1"), (&plain, "4"), (&plain, "0"), (&gz, "3")] {
            let output = logq("csv", Some(table.as_str()), None, sql, &["--threads", threads]);
            assert!(!output.status.success(), "{table} --threads {threads} must fail");
            assert!(output.stdout.is_empty(), "no rows before the error");
            failures.push(String::from_utf8_lossy(&output.stderr).into_owned());
        }
        assert!(failures[0].contains(expected), "{expected}: {}", failures[0]);
        for failure in &failures[1..] {
            assert_eq!(failure, &failures[0], "the error depends on the thread count or layout");
        }
    }
}

#[test]
fn top_n_spills_under_tight_max_memory_and_matches_at_every_thread_count() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("large_topn.jsonl");
    let mut text = String::new();
    for i in 0..8_000usize {
        let k = (i * 2_654_435_761) % 10_000;
        text.push_str(&format!(
            "{{\"k\":{k},\"id\":{i},\"payload\":\"value-{i:06}-abcdefghijklmnopqrstuvwxyz0123456789\"}}\n"
        ));
    }
    std::fs::write(&path, &text).unwrap();
    let table = path.display().to_string();

    for sql in [
        "select k, id, payload from it order by k asc, id asc limit 4000",
        "select k, id, payload from it order by k desc, id asc limit 3500 offset 250",
    ] {
        let reference = rows(&logq("jsonl", Some(&table), None, sql, &["--threads", "1"]), sql);
        assert_eq!(reference.len(), if sql.contains("3500") { 3500 } else { 4000 });
        for threads in ["1", "4", "12"] {
            let output = logq(
                "jsonl",
                Some(&table),
                None,
                sql,
                &["--threads", threads, "--max-memory", "256KiB"],
            );
            let actual = rows(&output, &format!("{sql} (--threads {threads} --max-memory 256KiB)"));
            assert_eq!(
                actual, reference,
                "{sql}: spilling top-N at --threads {threads} differs from unbudgeted sort"
            );
        }
    }
}

/// Parallel per-worker-heap top-N (`MorselTopNStream`) spills worker heaps cleanly when wide rows
/// exceed per-worker share of `--max-memory`, so raising `--max-memory` never regresses from
/// succeeding to failing across worker-count thresholds.
#[test]
fn parallel_top_n_is_monotonic_across_memory_budgets() {
    let dir = tempfile::tempdir().unwrap();
    let plain = dir.path().join("wide_topn.jsonl");
    let pad = "x".repeat(1_800);
    let mut body = String::with_capacity(18 * 1024 * 1024);
    let mut i = 0u64;
    while body.len() < PARALLEL_BYTES {
        let k = (i.wrapping_mul(2_654_435_761)) % 100_000;
        body.push_str(&format!("{{\"k\":{k},\"id\":{i},\"pad\":\"{pad}\"}}\n"));
        i += 1;
    }
    std::fs::write(&plain, &body).unwrap();
    let table = plain.display().to_string();
    let sql = "select k, id, pad from it order by k asc, id asc limit 3000";

    // Verify `MorselTopNStream` is actually chosen even below the old 16 MiB cutoff.
    let explain = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "explain",
            "--analyze",
            "--threads",
            "4",
            "--max-memory",
            "4MiB",
            "--table",
            &format!("it:jsonl={table}"),
            sql,
        ])
        .output()
        .unwrap();
    assert!(
        explain.status.success(),
        "explain --analyze failed: {}",
        String::from_utf8_lossy(&explain.stderr)
    );
    let explain_out = String::from_utf8_lossy(&explain.stdout);
    assert!(
        explain_out.contains("MorselTopNStream"),
        "expected MorselTopNStream at 4MiB, got:\n{explain_out}"
    );

    let reference = rows(&logq("jsonl", Some(&table), None, sql, &["--threads", "1"]), sql);
    assert_eq!(reference.len(), 3000);

    for budget in ["2MiB", "4MiB", "8MiB", "12MiB", "16MiB", "24MiB", "32MiB", "64MiB"] {
        let actual = rows(
            &logq(
                "jsonl",
                Some(&table),
                None,
                sql,
                &["--threads", "4", "--max-memory", budget],
            ),
            &format!("{sql} (--threads 4 --max-memory {budget})"),
        );
        assert_eq!(
            actual, reference,
            "parallel top-N differs at --threads 4 --max-memory {budget}"
        );
    }
}

/// Runs `sql` over `table`, a plain JSONL file of any size, with the parallel scan on.
fn parallel_scan(command: &str, table: &Path, sql: &str, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_logq"))
        .arg(command)
        .args(args)
        .args(["--table", &format!("it:jsonl={}", table.display()), sql])
        .env("LOGQ_PARALLEL_SCAN_MIN_BYTES", "1")
        .stdin(Stdio::null())
        .output()
        .unwrap()
}

/// Columns the scan workers compute — a sort key inside a projected object is one — are batches
/// in flight, not retained rows: a budget one thread manages must not fail with more workers,
/// and a larger budget, which admits more workers, must not fail where a smaller one succeeds.
#[test]
fn computed_top_n_columns_fit_the_same_budgets_at_every_thread_count() {
    let mut rng = Rng(23);
    let mut lines = String::new();
    for id in 0..40_000 {
        let (k, v) = (rng.below(5_000), rng.below(1_000_000_000));
        lines.push_str(&format!(
            "{{\"id\":{id},\"msg\":\"payload-{v:09}-{}\",\"o\":{{\"k\":{k},\"v\":\"val-{v}\"}}}}\n",
            "x".repeat(rng.below(40) as usize),
        ));
    }
    let directory = tempfile::tempdir().unwrap();
    let table = directory.path().join("nested.jsonl");
    std::fs::write(&table, lines).unwrap();

    for sql in [
        "select id, o from it order by o.k, id limit 50",
        "select id * 2 as d, upper(msg) as m, lower(msg) as l, o from it order by d desc limit 50",
        "select id, upper(msg) as m from it order by m, id limit 2000",
    ] {
        let plan = parallel_scan(
            "explain",
            &table,
            sql,
            &["--analyze", "--threads", "4", "--max-memory", "4MiB"],
        );
        let plan = String::from_utf8_lossy(&plan.stdout).into_owned();
        assert!(
            plan.contains("MorselTopNStream [source FileJson, 4 workers") && plan.contains("ExpressionProject"),
            "{sql} must run on parallel heaps: {plan}"
        );

        let reference = rows(
            &parallel_scan("query", &table, sql, &["--output", "ndjson", "--threads", "1"]),
            sql,
        );
        for budget in ["128KiB", "384KiB", "512KiB", "1MiB", "2MiB", "3MiB", "8MiB"] {
            for threads in ["1", "2", "12"] {
                let context = format!("{sql} (--threads {threads} --max-memory {budget})");
                let output = parallel_scan(
                    "query",
                    &table,
                    sql,
                    &["--output", "ndjson", "--threads", threads, "--max-memory", budget],
                );
                assert_eq!(rows(&output, &context), reference, "{context}");
            }
        }
    }
}

/// The rows a top-N kept within the budget are its answer: building the output from them must
/// not need a second, larger share of it. NULL-heavy rows cost more as columns than as rows, so
/// a result that just fit its heap failed, while smaller budgets spilled and succeeded.
#[test]
fn top_n_rows_that_fit_the_budget_are_emitted() {
    let directory = tempfile::tempdir().unwrap();
    let table = directory.path().join("sparse.jsonl");
    let lines: String = (0..30_000).map(|id| format!("{{\"id\":{id}}}\n")).collect();
    std::fs::write(&table, lines).unwrap();
    let absent: Vec<String> = (0..20).map(|index| format!("absent{index} as n{index}")).collect();

    for limit in [500, 1500, 4000, 6000, 8000, 16_000, 24_000] {
        let sql = format!(
            "select id, {} from it order by id desc limit {limit}",
            absent.join(", ")
        );
        let expected: Vec<i64> = (30_000 - limit..30_000).rev().collect();
        // Past 16,384 rows (`PARALLEL_TOP_N_MAX_LIMIT`) one heap reads a parallel scan, from 2 MiB
        // on: the heap and the batch it works on must not shut out the scan's next batch.
        let budgets: &[&str] = if limit > 16_384 {
            &["512KiB", "2MiB", "3MiB", "4MiB"]
        } else {
            &["512KiB", "1MiB", "4MiB"]
        };
        for budget in budgets {
            for threads in ["1", "4", "12"] {
                let context = format!("limit {limit} (--threads {threads} --max-memory {budget})");
                let output = parallel_scan(
                    "query",
                    &table,
                    &sql,
                    &["--output", "ndjson", "--threads", threads, "--max-memory", budget],
                );
                let ids: Vec<i64> = rows(&output, &context)
                    .iter()
                    .map(|row| {
                        let row: serde_json::Value = serde_json::from_str(row).unwrap();
                        row["id"].as_i64().unwrap()
                    })
                    .collect();
                assert_eq!(ids, expected, "{context}");
            }
        }
    }
}
