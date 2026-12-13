//! `SELECT *` over JSONL files across layouts, thread counts and output formats.
//!
//! The batch pipeline scans only the columns the WHERE and ORDER BY read, keeps each row's
//! line beside them, and rebuilds the full record only for rows that reach the output. The
//! records, their field order, their bytes in every output format, the order of rows and the
//! errors must be those of the row pipeline, which decodes every line into a record first.
//! The stdin row pipeline is the reference.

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
fn logq(table: Option<&str>, stdin: Option<&Path>, sql: &str, format: &str, args: &[&str]) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_logq"));
    command
        .args(["query", "--output", format, "--table"])
        .arg(format!("it:jsonl={}", table.unwrap_or("stdin")))
        .args(args)
        .arg(sql)
        .env_remove("LOGQ_SORT_RUN_ROWS")
        .env_remove("LOGQ_SORT_FAN_IN");
    match stdin {
        Some(path) => command.stdin(Stdio::from(std::fs::File::open(path).unwrap())),
        None => command.stdin(Stdio::null()),
    };
    command.output().unwrap()
}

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

/// Lines whose records differ from their text: spaces around tokens, CRLF endings, escapes
/// that serialize differently, floats spelled several ways, duplicate keys, nested values,
/// and rows without the fields the queries filter and sort on.
fn star_table(bytes: usize) -> Vec<String> {
    let mut rng = Rng(20_261_205);
    let mut lines = Vec::new();
    let mut size = 0;
    let mut id = 0u64;
    while size < bytes {
        let k = rng.below(7);
        let m = rng.below(1000) as i64 - 500;
        let f = (rng.below(400) as f64 - 200.0) / 8.0;
        let t = format!(
            "2026-07-11T00:{:02}:{:02}.{:03}Z",
            rng.below(3),
            rng.below(60),
            rng.below(4) * 250
        );
        let line = match id % 6 {
            0 => format!(
                "{{\"id\":{id},\"k\":{k},\"m\":{m},\"s\":\"alpha-{k}\",\"f\":{f:?},\"t\":\"{t}\",\
                 \"nested\":{{\"b\":[1,2,{{\"c\":null}}],\"a\":\"x\"}}}}\n"
            ),
            1 => format!(
                "{{ \"k\" : {k} , \"id\":{id}, \"s\" : \"caf\\u00e9 \\\"q\\\" \\\\ \\n\", \"f\": 1e2, \"extra\": [ ] }}\r\n"
            ),
            2 => format!(
                "{{\"id\":{id},\"k\":{k},\"k\":{},\"dup\":1,\"dup\":2,\"m\":{m}}}\n",
                (k + 3) % 7
            ),
            3 => format!(
                "{{\"id\":{id},\"m\":{m},\"big\":9007199254740993,\"neg\":-0.0,\"e\":1E-7,\"u\":\"\\ud83d\\ude00\",\"t\":\"{t}\"}}\n"
            ),
            4 => format!("{{\"id\":{id},\"k\":null,\"s\":null,\"f\":0.10,\"z\":true,\"zz\":false,\"m\":{m}}}\n"),
            _ => format!(
                "{{\"id\":{id},\"k\":{k},\"s\":\"plain\",\"m\":{m},\"f\":{f:?},\"t\":\"{t}\",\"pad\":\"{}\"}}\n",
                "x".repeat(60 + (id % 9) as usize)
            ),
        };
        size += line.len();
        lines.push(line);
        id += 1;
    }
    lines
}

/// Stdout, exit status and the error line must all equal the reference.
/// Normalize the source filename in a `Reader Error` first line so single-file (`plain`, `gzip`)
/// errors are compared with exact line numbers against `stdin`, while multi-file `shards`
/// (whose line numbers are shard-local) compare the error detail.
fn normalize_error_line(stderr: &[u8], strip_line: bool) -> Option<String> {
    let text = String::from_utf8_lossy(stderr);
    let line = text.lines().next()?.to_string();
    const PREFIX: &str = "error: Reader Error: ";
    let Some(rest) = line.strip_prefix(PREFIX) else {
        return Some(line);
    };
    let Some((prefix_part, detail)) = rest.rsplit_once(": ") else {
        return Some(line);
    };
    if strip_line {
        return Some(format!("{PREFIX}{detail}"));
    }
    if let Some((_, line_num)) = prefix_part.rsplit_once(':') {
        if !line_num.is_empty() && line_num.bytes().all(|b| b.is_ascii_digit()) {
            return Some(format!("{PREFIX}stdin:{line_num}: {detail}"));
        }
    }
    Some(format!("{PREFIX}stdin: {detail}"))
}

fn assert_same_output(actual: &Output, reference: &Output, context: &str) {
    assert_eq!(
        actual.status.success(),
        reference.status.success(),
        "{context}: exit status differs\nactual stderr: {}\nreference stderr: {}",
        String::from_utf8_lossy(&actual.stderr),
        String::from_utf8_lossy(&reference.stderr)
    );
    if actual.stdout != reference.stdout {
        let position = actual
            .stdout
            .iter()
            .zip(&reference.stdout)
            .position(|(a, b)| a != b)
            .unwrap_or(actual.stdout.len().min(reference.stdout.len()));
        let from = position.saturating_sub(120);
        panic!(
            "{context}: output differs at byte {position} ({} bytes against {})\n  actual   …{}\n  expected …{}",
            actual.stdout.len(),
            reference.stdout.len(),
            String::from_utf8_lossy(&actual.stdout[from..(position + 120).min(actual.stdout.len())]),
            String::from_utf8_lossy(&reference.stdout[from..(position + 120).min(reference.stdout.len())]),
        );
    }
    let is_shards = context.contains(", shards,");
    assert_eq!(
        normalize_error_line(&actual.stderr, is_shards),
        normalize_error_line(&reference.stderr, is_shards),
        "{context}: error differs\nactual: {}\nreference: {}",
        String::from_utf8_lossy(&actual.stderr),
        String::from_utf8_lossy(&reference.stderr)
    );
}

/// Every layout and thread setting against the stdin row pipeline.
fn assert_same_everywhere(layouts: &Layouts, sql: &str, format: &str, extra: &[&str]) -> Output {
    let reference = logq(None, Some(&layouts.plain), sql, format, extra);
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
            let actual = logq(Some(table), None, sql, format, &args);
            assert_same_output(
                &actual,
                &reference,
                &format!("{sql} ({format}, {name}, {threads} threads, {extra:?})"),
            );
        }
    }
    reference
}

#[test]
fn select_star_matches_the_row_pipeline_on_every_layout_and_thread_count() {
    let lines = star_table(PARALLEL_BYTES);
    let layouts = layouts(&lines, 5);
    assert!(std::fs::metadata(&layouts.plain).unwrap().len() >= 16 * 1024 * 1024);

    for sql in [
        // Filters: selective, on a string, on a field most rows spell differently, none passing.
        "select * from it where k >= 5",
        "select * from it where s like '%alpha%' and m > 0",
        "select * from it where f = 100.0",
        "select * from it where k = 99",
        "select * from it where pad is missing and k is not null",
        // Full sorts and top-N over fields of the records, with ties in input order.
        "select * from it where k >= 3 order by m asc",
        "select * from it where m > 400 order by t desc, m asc",
        "select * from it order by f desc limit 7",
        "select * from it where k = 2 order by t asc, id desc limit 25",
        "select * from it order by nothing asc limit 5",
    ] {
        let reference = assert_same_everywhere(&layouts, sql, "ndjson", &[]);
        assert!(
            reference.status.success(),
            "{sql}: {}",
            String::from_utf8_lossy(&reference.stderr)
        );
    }

    // The whole table and a JSON array.
    let all = assert_same_everywhere(&layouts, "select * from it", "ndjson", &[]);
    assert_eq!(all.stdout.iter().filter(|&&byte| byte == b'\n').count(), lines.len());
    assert_same_everywhere(&layouts, "select * from it where k < 2", "json", &[]);

    // CSV: rows of one shape; and rows of different shapes, which have one field per column of
    // the result on every pipeline, the same fields as under the names of `--header`.
    let csv = assert_same_everywhere(&layouts, "select * from it where pad is not missing", "csv", &[]);
    assert!(csv.status.success() && !csv.stdout.is_empty());
    let mixed = assert_same_everywhere(&layouts, "select * from it where k >= 0", "csv", &[]);
    assert!(mixed.status.success(), "{}", String::from_utf8_lossy(&mixed.stderr));
    let named = assert_same_everywhere(&layouts, "select * from it where k >= 0", "csv", &["--header"]);
    let names = named.stdout.iter().position(|&byte| byte == b'\n').unwrap() + 1;
    assert_eq!(
        String::from_utf8_lossy(&named.stdout[..names]),
        "id,k,m,s,f,t,nested,extra,dup,pad\n"
    );
    assert!(named.stdout[names..] == mixed.stdout, "the rows differ under the names");
}

#[test]
fn select_star_sorts_within_a_memory_budget() {
    let lines = star_table(PARALLEL_BYTES);
    let layouts = layouts(&lines, 3);
    let plain = layouts.plain.display().to_string();
    let sql = "select * from it where k is not missing order by t asc, m desc";
    let reference = logq(None, Some(&layouts.plain), sql, "ndjson", &[]);
    assert!(reference.status.success());
    assert!(
        reference.stdout.len() > 8 * 1024 * 1024,
        "the sort retains more than the budget"
    );
    for threads in ["1", "4"] {
        let actual = logq(
            Some(&plain),
            None,
            sql,
            "ndjson",
            &["--threads", threads, "--max-memory", "8MiB"],
        );
        assert_same_output(&actual, &reference, &format!("{sql} under 8MiB, {threads} threads"));
    }
}

/// A line that is not a record, a number out of range in a field no clause reads, a line that
/// is not an object and an empty line: the rows before it are written, then the same error, at
/// every thread count.
#[test]
fn select_star_reports_bad_lines_like_the_row_pipeline() {
    let queries = [
        "select * from it where k >= 0",
        "select * from it where k >= 0 order by m asc limit 3",
        "select * from it order by m asc",
    ];
    for (index, bad) in [
        "{\"id\":1,\"k\":3,\n",
        "{\"id\":1,\"k\":3,\"ignored\":18446744073709551616}\n",
        "[1,2,3]\n",
        "\"bare string\"\n",
    ]
    .into_iter()
    .enumerate()
    {
        let mut lines = star_table(PARALLEL_BYTES);
        let at = lines.len() / 2 + 7;
        lines.insert(at, bad.to_string());
        let layouts = layouts(&lines, 3);
        if index == 0 {
            // Every layout once; the other bad lines on the plain file, sequential and parallel.
            for sql in queries {
                let reference = assert_same_everywhere(&layouts, sql, "ndjson", &[]);
                assert!(!reference.status.success(), "{sql} with {bad:?} must fail");
            }
            continue;
        }
        let plain = layouts.plain.display().to_string();
        for sql in &queries[..2] {
            let reference = logq(None, Some(&layouts.plain), sql, "ndjson", &[]);
            assert!(!reference.status.success(), "{sql} with {bad:?} must fail");
            for threads in ["1", "4"] {
                let actual = logq(Some(&plain), None, sql, "ndjson", &["--threads", threads]);
                assert_same_output(&actual, &reference, &format!("{sql} with {bad:?}, {threads} threads"));
            }
        }
    }
}

/// A LIMIT without ORDER BY reads no further than the rows it returns: a bad line after them
/// is never seen, on any thread setting.
#[test]
fn prefix_limit_over_select_star_stays_demand_driven() {
    let mut lines = star_table(PARALLEL_BYTES);
    let at = lines.len() / 2;
    lines.insert(at, "{bad}\n".to_string());
    let layouts = layouts(&lines, 3);
    for sql in ["select * from it limit 5", "select * from it where k >= 5 limit 4"] {
        let reference = assert_same_everywhere(&layouts, sql, "ndjson", &[]);
        assert!(
            reference.status.success(),
            "{sql}: {}",
            String::from_utf8_lossy(&reference.stderr)
        );
        assert!(!reference.stdout.is_empty());
    }
}

#[test]
fn explain_reports_the_pipeline_select_star_takes() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("table.jsonl");
    std::fs::write(&path, "{\"k\":1}\n").unwrap();
    let explain = |sql: &str| {
        let output = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args(["explain", sql, "--table"])
            .arg(format!("it:jsonl={}", path.display()))
            .output()
            .unwrap();
        assert!(output.status.success());
        String::from_utf8(output.stdout).unwrap()
    };
    for sql in [
        "select * from it where k = 1",
        "select * from it",
        "select * from it where k = 1 order by k asc",
        "select * from it order by k desc limit 3",
    ] {
        assert!(
            explain(sql).contains("Execution pipeline: batch"),
            "{sql}: {}",
            explain(sql)
        );
    }
    // A prefix LIMIT keeps the row reader, which stops at the last row it returns.
    for sql in ["select * from it limit 3", "select * from it where k = 1 limit 3"] {
        assert!(
            explain(sql).contains("Execution pipeline: row"),
            "{sql}: {}",
            explain(sql)
        );
    }
}
