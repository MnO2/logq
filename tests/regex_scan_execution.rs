//! `clf`, `combined` and custom `regex:` tables across pipelines, input layouts and thread counts.
//!
//! Files of these formats are read by a batch scan — parallel on large plain files — that
//! builds columns only for the captures a query reads. Stdin keeps the row reader
//! (`Reader::read_record`), which converts every capture of every line into a record. The scan
//! must be indistinguishable from it: the same values and types, NULL for `-` in a typed
//! capture and for an optional group that took no part in the match, the same rows in the same
//! order, and `Reader Error` at the same row — a line the pattern does not match, or a typed
//! capture that does not parse, whether or not the query reads that capture — after the rows
//! before it. The stdin row pipeline is the reference for stdout, exit status and error.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::OnceLock;

/// The parallel scan takes plain files of at least 16 MiB (`PARALLEL_THRESHOLD`).
const PARALLEL_BYTES: usize = 17 * 1024 * 1024;
/// Enough lines for several batches per shard; read sequentially or one shard per worker.
const SMALL_BYTES: usize = 768 * 1024;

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

    fn pick<'a>(&mut self, items: &[&'a str]) -> &'a str {
        items[self.below(items.len() as u64) as usize]
    }
}

fn gzip(bytes: &[u8]) -> Vec<u8> {
    let mut writer = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    writer.write_all(bytes).unwrap();
    writer.finish().unwrap()
}

/// A table format: the name after `it:` and, for `regex`, its `--format-file`.
#[derive(Clone, Copy)]
struct Format<'a> {
    name: &'a str,
    file: Option<&'a Path>,
}

const COMBINED: Format<'static> = Format {
    name: "combined",
    file: None,
};
const CLF: Format<'static> = Format {
    name: "clf",
    file: None,
};

/// Run a subcommand over one table; `table` is the source after `it:<format>=`, or `None` for
/// stdin, which is then fed from the `stdin` file.
fn logq_command(
    subcommand: &str,
    format: Format<'_>,
    table: Option<&str>,
    stdin: Option<&Path>,
    sql: &str,
    args: &[&str],
) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_logq"));
    command.arg(subcommand);
    if subcommand == "query" {
        command.args(["--output", "ndjson"]);
    }
    command
        .arg("--table")
        .arg(format!("it:{}={}", format.name, table.unwrap_or("stdin")));
    if let Some(file) = format.file {
        command.arg("--format-file").arg(file);
    }
    command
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

fn logq(format: Format<'_>, table: Option<&str>, stdin: Option<&Path>, sql: &str, args: &[&str]) -> Output {
    logq_command("query", format, table, stdin, sql, args)
}

/// One table as a single plain file, a gzip file, and consecutive shards (every second one
/// compressed), so path order is input order.
struct Layouts {
    _directory: tempfile::TempDir,
    plain: PathBuf,
    compressed: PathBuf,
    shards: String,
    shard_info: Vec<(PathBuf, usize)>,
}

fn layouts(lines: &[Vec<u8>], shard_count: usize) -> Layouts {
    let directory = tempfile::tempdir().unwrap();
    let plain = directory.path().join("table.log");
    let compressed = directory.path().join("table.log.gz");
    let text = lines.concat();
    std::fs::write(&plain, &text).unwrap();
    std::fs::write(&compressed, gzip(&text)).unwrap();
    let mut shards = Vec::new();
    let mut shard_info = Vec::new();
    let per_shard = lines.len().div_ceil(shard_count);
    for (index, chunk) in lines.chunks(per_shard.max(1)).enumerate() {
        let data = chunk.concat();
        let path = if index % 2 == 1 {
            let path = directory.path().join(format!("part-{index}.log.gz"));
            std::fs::write(&path, gzip(&data)).unwrap();
            path
        } else {
            let path = directory.path().join(format!("part-{index}.log"));
            std::fs::write(&path, data).unwrap();
            path
        };
        shards.push(path.display().to_string());
        shard_info.push((path, chunk.len()));
    }
    Layouts {
        _directory: directory,
        plain,
        compressed,
        shards: shards.join(","),
        shard_info,
    }
}

/// A plain file large enough for the parallel scan.
struct Big {
    _directory: tempfile::TempDir,
    plain: PathBuf,
}

fn big(lines: &[Vec<u8>]) -> Big {
    let directory = tempfile::tempdir().unwrap();
    let plain = directory.path().join("big.log");
    std::fs::write(&plain, lines.concat()).unwrap();
    assert!(std::fs::metadata(&plain).unwrap().len() >= 16 * 1024 * 1024);
    Big {
        _directory: directory,
        plain,
    }
}

/// Expected source-label and 1-based line-number mapping when comparing a `Reader Error`
/// from a file or sharded table against the `stdin` reference.
#[derive(Clone, Copy)]
enum ErrorOrigin<'a> {
    /// Any single-file layout whose global 1-based line number must match `stdin`.
    SingleFile,
    /// Exact single-file path whose `<path>:<line>` must match `stdin:<line>`.
    ExactFile(&'a Path),
    /// Consecutive shards `(path, line_count)` whose exact `<shard_path>:<local_line>` must
    /// match `stdin:<global_line>`.
    Shards(&'a [(PathBuf, usize)]),
}

/// Parse `error: Reader Error: <source>[:<line>]: <detail>` from the first line of stderr.
fn parse_reader_error(line: &str) -> Option<(&str, Option<usize>, &str)> {
    const PREFIX: &str = "error: Reader Error: ";
    let rest = line.strip_prefix(PREFIX)?;
    let (prefix_part, detail) = rest.rsplit_once(": ")?;
    if let Some((source, line_str)) = prefix_part.rsplit_once(':') {
        if !line_str.is_empty() && line_str.bytes().all(|b| b.is_ascii_digit()) {
            return Some((source, line_str.parse::<usize>().ok(), detail));
        }
    }
    Some((prefix_part, None, detail))
}

fn map_global_line_to_shard(shard_info: &[(PathBuf, usize)], global_line: usize) -> Option<(PathBuf, usize)> {
    let mut remaining = global_line;
    for (path, count) in shard_info {
        if remaining <= *count {
            return Some((path.clone(), remaining));
        }
        remaining -= *count;
    }
    None
}

/// Assert that `actual`'s first stderr line matches `reference`'s error detail, exact source
/// filename, and exact 1-based (global or shard-local) line number.
fn assert_same_error_line(actual: &[u8], reference: &[u8], origin: ErrorOrigin<'_>, context: &str) {
    let actual_text = String::from_utf8_lossy(actual);
    let reference_text = String::from_utf8_lossy(reference);
    let actual_line = actual_text.lines().next();
    let reference_line = reference_text.lines().next();
    let (Some(a_line), Some(r_line)) = (actual_line, reference_line) else {
        assert_eq!(
            actual_line, reference_line,
            "{context}: error differs\nactual: {actual_text}\nreference: {reference_text}"
        );
        return;
    };
    let Some((r_src, r_lineno, r_detail)) = parse_reader_error(r_line) else {
        assert_eq!(
            a_line, r_line,
            "{context}: error differs\nactual: {actual_text}\nreference: {reference_text}"
        );
        return;
    };
    let Some((a_src, a_lineno, a_detail)) = parse_reader_error(a_line) else {
        panic!("{context}: expected Reader Error, got:\nactual: {actual_text}\nreference: {reference_text}");
    };
    assert_eq!(
        a_detail, r_detail,
        "{context}: error detail differs\nactual: {actual_text}\nreference: {reference_text}"
    );
    match origin {
        ErrorOrigin::SingleFile => {
            assert_eq!(
                a_lineno, r_lineno,
                "{context}: error line number differs\nactual: {actual_text}\nreference: {reference_text}"
            );
        }
        ErrorOrigin::ExactFile(expected_path) => {
            assert_eq!(
                a_src,
                expected_path.display().to_string(),
                "{context}: error source path differs\nactual: {actual_text}\nreference: {reference_text}"
            );
            assert_eq!(
                a_lineno, r_lineno,
                "{context}: error line number differs\nactual: {actual_text}\nreference: {reference_text}"
            );
        }
        ErrorOrigin::Shards(shard_info) => {
            if r_src == "stdin" {
                let global_line = r_lineno.unwrap_or_else(|| {
                    panic!("{context}: expected line number in stdin reference error: {reference_text}")
                });
                let (expected_shard, expected_local_line) = map_global_line_to_shard(shard_info, global_line)
                    .unwrap_or_else(|| {
                        panic!("{context}: global line {global_line} out of range of shards {shard_info:?}")
                    });
                assert_eq!(
                    a_src,
                    expected_shard.display().to_string(),
                    "{context}: shard source filename differs\nactual: {actual_text}\nreference: {reference_text}"
                );
                assert_eq!(
                    a_lineno,
                    Some(expected_local_line),
                    "{context}: shard-local line number differs\nactual: {actual_text}\nreference: {reference_text}"
                );
            } else {
                assert_eq!(
                    a_lineno, r_lineno,
                    "{context}: error line number differs\nactual: {actual_text}\nreference: {reference_text}"
                );
            }
        }
    }
}

/// Stdout, exit status and the error line (including source and line number) must equal the reference.
fn assert_same_output_with_origin(actual: &Output, reference: &Output, origin: ErrorOrigin<'_>, context: &str) {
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
        let from = position.saturating_sub(160);
        panic!(
            "{context}: output differs at byte {position} ({} bytes against {})\n  actual   …{}\n  expected …{}",
            actual.stdout.len(),
            reference.stdout.len(),
            String::from_utf8_lossy(&actual.stdout[from..(position + 160).min(actual.stdout.len())]),
            String::from_utf8_lossy(&reference.stdout[from..(position + 160).min(reference.stdout.len())]),
        );
    }
    assert_same_error_line(&actual.stderr, &reference.stderr, origin, context);
}

/// Stdout, exit status and the error line must all equal the reference (for single-file layouts).
fn assert_same_output(actual: &Output, reference: &Output, context: &str) {
    assert_same_output_with_origin(actual, reference, ErrorOrigin::SingleFile, context);
}

/// The large plain file at one thread (sequential batch scan), four, and the default (one
/// worker per core) against the stdin row pipeline over the same bytes.
fn assert_big_same(format: Format<'_>, big: &Big, sql: &str) -> Output {
    let reference = logq(format, None, Some(&big.plain), sql, &[]);
    let table = big.plain.display().to_string();
    for threads in ["1", "4", "0"] {
        let actual = logq(format, Some(&table), None, sql, &["--threads", threads]);
        assert_same_output_with_origin(
            &actual,
            &reference,
            ErrorOrigin::ExactFile(&big.plain),
            &format!("{sql} (big plain, --threads {threads})"),
        );
    }
    reference
}

/// Every layout of a small table — plain, gzip, shards — at one thread, four and the default
/// against the stdin row pipeline over the same bytes.
fn assert_layouts_same(format: Format<'_>, layouts: &Layouts, sql: &str) -> Output {
    let reference = logq(format, None, Some(&layouts.plain), sql, &[]);
    let plain = layouts.plain.display().to_string();
    let compressed = layouts.compressed.display().to_string();
    for (name, table, origin, settings) in [
        (
            "plain",
            plain.as_str(),
            ErrorOrigin::ExactFile(&layouts.plain),
            &["1", "4"][..],
        ),
        (
            "gzip",
            compressed.as_str(),
            ErrorOrigin::ExactFile(&layouts.compressed),
            &["1", "4"][..],
        ),
        (
            "shards",
            layouts.shards.as_str(),
            ErrorOrigin::Shards(&layouts.shard_info),
            &["1", "4", "0"][..],
        ),
    ] {
        for &threads in settings {
            let actual = logq(format, Some(table), None, sql, &["--threads", threads]);
            assert_same_output_with_origin(
                &actual,
                &reference,
                origin,
                &format!("{sql} ({name}, --threads {threads})"),
            );
        }
    }
    reference
}

fn stdout_lines(output: &Output) -> Vec<String> {
    String::from_utf8(output.stdout.clone())
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect()
}

fn succeeded(output: &Output, context: &str) -> Vec<String> {
    assert!(
        output.status.success(),
        "{context}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    stdout_lines(output)
}

const MONTHS: [&str; 12] = [
    "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
];

/// One valid access-log line. `id` is the input ordinal and appears in the path, so a row
/// names its line. The fields cover what the patterns allow and the conversions distinguish:
/// `-` as a size (NULL) and as a user (the string), quotes and non-ASCII text inside `\S+`
/// tokens, a protocol with spaces, empty and tab-holding quoted strings, several UTC offsets,
/// timestamps in spellings `chrono` accepts beyond the usual one, CRLF and trailing blanks.
fn access_line(rng: &mut Rng, id: u64, combined: bool) -> Vec<u8> {
    const METHODS: [&str; 6] = ["GET", "GET", "GET", "POST", "PUT", "DELETE"];
    const STATUS: [&str; 12] = [
        "200", "200", "200", "200", "200", "304", "301", "404", "404", "500", "502", "503",
    ];
    const USERS: [&str; 6] = ["-", "-", "-", "frank", "ren\u{e9}", "a\"b[c]"];
    const SECTIONS: [&str; 5] = ["api", "static", "img", "caf\u{e9}", "search"];
    const OFFSETS: [&str; 4] = ["+0000", "-0700", "+0530", "+1345"];
    const REFERERS: [&str; 6] = [
        "-",
        "-",
        "",
        "https://www.example.com/search?q=a b",
        "https://\u{4f8b}\u{3048}.jp/",
        "tab\there",
    ];
    const AGENTS: [&str; 7] = [
        "Mozilla/5.0 (X11; Linux x86_64; rv:126.0) Gecko/20100101 Firefox/126.0",
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko)",
        "curl/8.7.1",
        "Googlebot/2.1 (+http://www.google.com/bot.html)",
        "",
        "na\u{ef}ve bot \u{2713}\u{a0}1.0",
        "-",
    ];
    let status = rng.pick(&STATUS);
    let size = if status == "304" || rng.below(17) == 0 {
        "-".to_string()
    } else {
        let bits = 1 + rng.below(30);
        rng.below(1 << bits).to_string()
    };
    let second = id / 3;
    let (day, month) = (
        1 + (second / 86_400) % 28,
        MONTHS[((second / (86_400 * 28)) % 12) as usize],
    );
    let (hour, minute, sec) = ((second / 3600) % 24, (second / 60) % 60, second % 60);
    let offset = rng.pick(&OFFSETS);
    let timestamp = match rng.below(40) {
        // Spellings the row reader's `chrono` format also accepts.
        0 => format!("{day}/{}/2026:{hour}:{minute}:{sec} {offset}", month.to_lowercase()),
        1 => format!(
            "{day:02}/{month}/2026:{hour:02}:{minute:02}:60 {}:{}",
            &offset[..3],
            &offset[3..]
        ),
        _ => format!("{day:02}/{month}/2026:{hour:02}:{minute:02}:{sec:02} {offset}"),
    };
    let protocol = match rng.below(12) {
        0 => "HTTP/1.0",
        1 => "with spaces HTTP/1.1",
        _ => "HTTP/1.1",
    };
    let ending = match rng.below(13) {
        0 => "\r\n",
        1 => "  \n",
        2 => "\t\r\n",
        _ => "\n",
    };
    let mut line = format!(
        "10.{}.{}.7 - {} [{timestamp}] \"{} /{}/{id} {protocol}\" {status} {size}",
        rng.below(3),
        rng.below(5),
        rng.pick(&USERS),
        rng.pick(&METHODS),
        rng.pick(&SECTIONS),
    );
    if combined {
        line.push_str(&format!(" \"{}\" \"{}\"", rng.pick(&REFERERS), rng.pick(&AGENTS)));
    }
    line.push_str(ending);
    line.into_bytes()
}

fn access_table(bytes: usize, combined: bool, seed: u64) -> Vec<Vec<u8>> {
    let mut rng = Rng(seed);
    let mut lines = Vec::new();
    let mut size = 0;
    while size < bytes {
        let line = access_line(&mut rng, lines.len() as u64, combined);
        size += line.len();
        lines.push(line);
    }
    lines
}

fn combined_big() -> &'static Big {
    static TABLE: OnceLock<Big> = OnceLock::new();
    TABLE.get_or_init(|| big(&access_table(PARALLEL_BYTES, true, 20_261_205)))
}

fn combined_small() -> &'static Layouts {
    static TABLE: OnceLock<Layouts> = OnceLock::new();
    TABLE.get_or_init(|| layouts(&access_table(SMALL_BYTES, true, 7), 5))
}

/// Every layout of the small table against its stdin reference.
fn assert_combined_same(sql: &str) {
    let rows = succeeded(&assert_layouts_same(COMBINED, combined_small(), sql), sql);
    assert!(!rows.is_empty(), "{sql} returned rows");
}

/// The same, and the large file at every thread setting against its own stdin reference.
fn assert_combined_same_at_scale(sql: &str) {
    assert_combined_same(sql);
    let rows = succeeded(&assert_big_same(COMBINED, combined_big(), sql), sql);
    assert!(!rows.is_empty(), "{sql} returned rows");
}

#[test]
fn combined_aggregates_agree_with_the_row_pipeline_on_every_layout_and_thread_count() {
    for sql in [
        // No field at all, a typed field, string fields: none reads the timestamp.
        "select count(*) as n from it",
        "select count(*) as n from it where status >= 500",
        "select status, count(*) as n from it group by status",
        "select method, status, count(*) as n, sum(body_bytes_sent) as bytes, min(body_bytes_sent) as lo, \
         max(body_bytes_sent) as hi, avg(body_bytes_sent) as mean from it group by method, status",
        // Reads the timestamp.
        "select min(timestamp) as first, max(timestamp) as last, count(timestamp) as n from it",
    ] {
        assert_combined_same_at_scale(sql);
    }
    for sql in [
        "select count(*) as n, count(body_bytes_sent) as sized, sum(body_bytes_sent) as bytes from it",
        "select remote_user, count(*) as n from it where method = 'GET' and referer != '-' group by remote_user",
        "select user_agent, count(*) as n from it group by user_agent",
        "select status, min(timestamp) as first from it where body_bytes_sent is null group by status",
    ] {
        assert_combined_same(sql);
    }
}

#[test]
fn combined_rows_keep_input_order_on_every_layout_and_thread_count() {
    for sql in [
        // A filter and a projection without the timestamp.
        "select path, status from it where status = 404 and method = 'POST'",
        // A column the format does not have, and expressions over typed captures.
        "select path, nosuch, upper(method) as m, body_bytes_sent + status as total from it where status = 503",
        // The timestamp as a value.
        "select timestamp, path from it where status = 301",
        // Every capture, in the pattern's order.
        "select * from it where status = 500 and remote_user = 'frank'",
        // A prefix LIMIT deep in the file.
        "select path from it where status = 502 limit 300",
    ] {
        assert_combined_same_at_scale(sql);
    }
    for sql in [
        "select remote_addr, remote_user, method, path, protocol, status, body_bytes_sent, referer, user_agent \
         from it where status = 502",
        "select path from it where user_agent like '%bot%' and body_bytes_sent > 1000000",
        "select path, body_bytes_sent from it where body_bytes_sent is null and status != 304",
        // An aliased table.
        "select a.path, a.status from it as a where a.status = 404 and a.method = 'DELETE'",
        // A prefix LIMIT within the first lines.
        "select path, status from it limit 7",
    ] {
        assert_combined_same(sql);
    }
}

#[test]
fn combined_distinct_and_ordering_agree_with_the_row_pipeline() {
    for sql in [
        "select distinct remote_user, status from it",
        // Top-N: duplicate keys and the NULL class keep input order at the cut.
        "select path, body_bytes_sent from it order by body_bytes_sent desc limit 10",
        "select path, status from it order by status asc limit 9",
        "select status, count(*) as n from it group by status order by n desc limit 3",
    ] {
        assert_combined_same_at_scale(sql);
    }
    for sql in [
        "select distinct method from it where status = 404",
        "select path, body_bytes_sent from it order by body_bytes_sent asc limit 5",
        "select timestamp, path from it where status = 503 order by timestamp desc limit 7",
        // A full sort.
        "select path, body_bytes_sent from it where status = 301 order by body_bytes_sent asc, path asc",
    ] {
        assert_combined_same(sql);
    }
}

#[test]
fn joins_and_set_operations_over_combined_tables_agree_with_the_row_pipeline() {
    let directory = tempfile::tempdir().unwrap();
    let dim = directory.path().join("dim.jsonl");
    std::fs::write(
        &dim,
        "{\"code\":200,\"label\":\"ok\"}\n{\"code\":301,\"label\":\"moved\"}\n\
         {\"code\":404,\"label\":\"missing\"}\n{\"code\":500,\"label\":\"error\"}\n",
    )
    .unwrap();
    let dim = format!("dim:jsonl={}", dim.display());
    let run = |table: Option<&str>, stdin: Option<&Path>, sql: &str, threads: &str| {
        logq(COMBINED, table, stdin, sql, &["--table", &dim, "--threads", threads])
    };
    let small = combined_small();
    let big = combined_big();
    for sql in [
        // The combined table as the probe side and as the build side of a hash join.
        "select a.path, d.label from it as a inner join dim as d on a.status = d.code where a.method = 'DELETE'",
        "select a.path, a.status, d.label from it as a left join dim as d on a.status = d.code where a.status >= 500",
        "select d.label, count(*) as n from it as a inner join dim as d on a.status = d.code group by d.label",
        // A branch of a set operation (stdin can be read once, so the other branch is `dim`).
        "select status from it where status >= 500 union all select code as status from dim",
        "select status from it intersect select code as status from dim",
        "select status from it except select code as status from dim",
    ] {
        let reference = run(None, Some(&small.plain), sql, "0");
        assert!(!succeeded(&reference, sql).is_empty(), "{sql} returned rows");
        let plain = small.plain.display().to_string();
        let compressed = small.compressed.display().to_string();
        for (name, table) in [
            ("plain", plain.as_str()),
            ("gzip", compressed.as_str()),
            ("shards", small.shards.as_str()),
        ] {
            for threads in ["1", "4"] {
                let actual = run(Some(table), None, sql, threads);
                assert_same_output(&actual, &reference, &format!("{sql} ({name}, --threads {threads})"));
            }
        }
    }
    // The combined table as the build side. Stdin cannot be a join's right side, so the
    // reference is the same join with the tables exchanged: the same rows, in the order of the
    // other table. The order itself must not depend on the layout or the thread count.
    let build_side =
        "select d.label, a.path from dim as d inner join it as a on d.code = a.status where a.method = 'PUT'";
    let probe_side =
        "select d.label, a.path from it as a inner join dim as d on a.status = d.code where a.method = 'PUT'";
    let mut expected = succeeded(&run(None, Some(&small.plain), probe_side, "0"), probe_side);
    assert!(!expected.is_empty());
    expected.sort();
    let sequential = run(Some(&small.plain.display().to_string()), None, build_side, "1");
    let mut rows = succeeded(&sequential, build_side);
    rows.sort();
    assert_eq!(rows, expected, "{build_side}");
    for (table, threads) in [
        (small.plain.display().to_string(), "4"),
        (small.compressed.display().to_string(), "1"),
        (small.shards.clone(), "1"),
        (small.shards.clone(), "4"),
    ] {
        let actual = run(Some(&table), None, build_side, threads);
        assert_same_output(
            &actual,
            &sequential,
            &format!("{build_side} ({table}, --threads {threads})"),
        );
    }

    for sql in [
        "select a.path, d.label from it as a inner join dim as d on a.status = d.code where a.method = 'DELETE'",
        "select status from it where status >= 500 union all select code as status from dim",
    ] {
        let reference = run(None, Some(&big.plain), sql, "0");
        assert!(!succeeded(&reference, sql).is_empty(), "{sql} returned rows");
        for threads in ["1", "4", "0"] {
            let actual = run(Some(&big.plain.display().to_string()), None, sql, threads);
            assert_same_output(&actual, &reference, &format!("{sql} (big plain, --threads {threads})"));
        }
    }
}

/// Lines the row reader fails on, by what fails: the match, a typed capture's conversion, or
/// reading the line itself. Each is a line of its own, newline included.
fn bad_lines() -> Vec<(&'static str, Vec<u8>)> {
    let line = |timestamp: &str, status: &str, size: &str, tail: &str| {
        format!("10.9.9.9 - - [{timestamp}] \"GET /bad HTTP/1.1\" {status} {size} \"-\" \"agent\"{tail}\n").into_bytes()
    };
    const TIME: &str = "05/Dec/2026:10:00:00 +0000";
    let mut invalid_utf8 = line(TIME, "200", "1", "");
    let agent = invalid_utf8.iter().position(|&byte| byte == b'a').unwrap();
    invalid_utf8[agent] = 0xff;
    vec![
        ("no match", b"this is not an access log line\n".to_vec()),
        ("blank line", b"\n".to_vec()),
        ("text after the last quote", line(TIME, "200", "1", " trailing")),
        ("a tab between fields", line(TIME, "200\t", "1", "")),
        ("two-digit status", line(TIME, "20", "1", "")),
        ("day out of range", line("31/Feb/2026:10:00:00 +0000", "200", "1", "")),
        ("hour out of range", line("05/Dec/2026:24:00:00 +0000", "200", "1", "")),
        (
            "timestamp in another shape",
            line("2026-12-05T10:00:00Z", "200", "1", ""),
        ),
        (
            "timestamp without an offset",
            line("05/Dec/2026:10:00:00", "200", "1", ""),
        ),
        (
            "offset out of range",
            line("05/Dec/2026:10:00:00 +2400", "200", "1", ""),
        ),
        (
            "non-ASCII digits in the status",
            line(TIME, "\u{662}\u{660}\u{660}", "1", ""),
        ),
        ("size beyond Int64", line(TIME, "200", "9223372036854775808", "")),
        ("non-ASCII digits in the size", line(TIME, "200", "\u{665}", "")),
        ("invalid UTF-8", invalid_utf8),
    ]
}

/// Queries whose answer shows where a scan stopped: none of them reads the timestamp.
const ERROR_QUERIES: [&str; 5] = [
    "select count(*) as n from it",
    "select status, count(*) as n from it group by status",
    "select path from it where status = 404",
    "select path, body_bytes_sent from it order by body_bytes_sent desc limit 3",
    PREFIX_LIMIT,
];

/// DISTINCT streams on the row pipeline and at one thread: the first occurrences before a
/// failing line are printed before its error. Grouped in the scan workers (more threads) it
/// returns nothing before the error — on every format, JSONL included — so there only the
/// failure itself is compared.
const DISTINCT: &str = "select distinct method from it";

/// The failure of the reference, with as much of its output as a pipeline printed first.
fn assert_same_failure(actual: &Output, reference: &Output, origin: ErrorOrigin<'_>, context: &str) {
    assert!(!reference.status.success(), "{context}: the reference fails");
    assert!(!actual.status.success(), "{context}: must fail");
    assert!(
        reference.stdout.starts_with(&actual.stdout),
        "{context}: printed rows the reference does not print"
    );
    assert_same_error_line(&actual.stderr, &reference.stderr, origin, context);
}

/// DISTINCT over tables that fail: `tables` are `(name, source, origin)` triples of the same
/// bytes as `stdin`.
fn assert_distinct_fails_alike(format: Format<'_>, stdin: &Path, tables: &[(&str, &str, ErrorOrigin<'_>)]) {
    let reference = logq(format, None, Some(stdin), DISTINCT, &[]);
    for &(name, table, origin) in tables {
        let sequential = logq(format, Some(table), None, DISTINCT, &["--threads", "1"]);
        assert_same_output_with_origin(
            &sequential,
            &reference,
            origin,
            &format!("{DISTINCT} ({name}, --threads 1)"),
        );
        for threads in ["4", "0"] {
            let actual = logq(format, Some(table), None, DISTINCT, &["--threads", threads]);
            assert_same_failure(
                &actual,
                &reference,
                origin,
                &format!("{DISTINCT} ({name}, --threads {threads})"),
            );
        }
    }
}

/// The one query a bad line after its third row does not fail: it never reads that far.
const PREFIX_LIMIT: &str = "select path from it limit 3";

#[test]
fn a_bad_line_fails_small_tables_at_its_row_like_the_row_reader() {
    let lines = access_table(SMALL_BYTES / 2, true, 11);
    assert!(lines.len() > 1100);
    // The first line, a line inside the second batch, and the last line.
    let positions = [0, 1030, lines.len()];
    let mut cases = Vec::new();
    for (index, (kind, bad)) in bad_lines().into_iter().enumerate() {
        if index == 0 {
            cases.extend(positions.map(|position| (kind, bad.clone(), position)));
        } else {
            cases.push((kind, bad, positions[index % positions.len()]));
        }
    }
    for (kind, bad, position) in cases {
        let mut table = lines.clone();
        table.insert(position, bad);
        let layouts = layouts(&table, 3);
        for sql in ERROR_QUERIES {
            let reference = assert_layouts_same(COMBINED, &layouts, sql);
            assert_eq!(
                reference.status.success(),
                sql == PREFIX_LIMIT && position >= 3,
                "{kind} at line {position}: {sql}: {}",
                String::from_utf8_lossy(&reference.stderr)
            );
        }
        assert_distinct_fails_alike(
            COMBINED,
            &layouts.plain,
            &[
                (
                    "plain",
                    &layouts.plain.display().to_string(),
                    ErrorOrigin::ExactFile(&layouts.plain),
                ),
                (
                    "gzip",
                    &layouts.compressed.display().to_string(),
                    ErrorOrigin::ExactFile(&layouts.compressed),
                ),
                ("shards", &layouts.shards, ErrorOrigin::Shards(&layouts.shard_info)),
            ],
        );
    }

    // A last line without its newline is a line like any other.
    let mut table = lines.clone();
    let mut last = table.pop().unwrap();
    while last.last().is_some_and(u8::is_ascii_whitespace) {
        last.pop();
    }
    table.push(last);
    let unterminated = layouts(&table, 3);
    for sql in ERROR_QUERIES {
        succeeded(&assert_layouts_same(COMBINED, &unterminated, sql), sql);
    }
}

#[test]
fn an_empty_table_has_no_rows_and_a_count_of_zero() {
    let directory = tempfile::tempdir().unwrap();
    let plain = directory.path().join("empty.log");
    let compressed = directory.path().join("empty.log.gz");
    std::fs::write(&plain, b"").unwrap();
    std::fs::write(&compressed, gzip(b"")).unwrap();
    let both = format!("{},{}", plain.display(), compressed.display());
    for sql in ERROR_QUERIES.into_iter().chain([DISTINCT]) {
        let reference = logq(COMBINED, None, Some(&plain), sql, &[]);
        succeeded(&reference, sql);
        for table in [
            plain.display().to_string(),
            compressed.display().to_string(),
            both.clone(),
        ] {
            for threads in ["1", "4"] {
                let actual = logq(COMBINED, Some(&table), None, sql, &["--threads", threads]);
                assert_same_output(&actual, &reference, &format!("{sql} ({table}, --threads {threads})"));
            }
        }
    }
    let counted = logq(COMBINED, Some(&both), None, ERROR_QUERIES[0], &[]);
    assert_eq!(succeeded(&counted, "count"), ["{\"n\":0}"]);
}

#[test]
fn a_bad_line_in_the_middle_of_a_large_file_fails_at_its_row_at_every_thread_count() {
    let lines = access_table(PARALLEL_BYTES, true, 13);
    let bad = bad_lines();
    let kind = |name: &str| bad.iter().find(|(kind, _)| *kind == name).unwrap().1.clone();
    let middle = lines.len() * 2 / 5;
    for (name, placed) in [
        ("no match", vec![(middle, kind("no match"))]),
        // A typed capture none of the queries reads.
        (
            "non-ASCII digits in the status",
            vec![(middle, kind("non-ASCII digits in the status"))],
        ),
        // The earlier line decides, whichever worker reads it.
        (
            "two bad lines",
            vec![
                (middle, kind("day out of range")),
                (lines.len() * 4 / 5, kind("no match")),
            ],
        ),
    ] {
        let mut table = lines.clone();
        for (position, line) in placed.into_iter().rev() {
            table.insert(position, line);
        }
        let big = big(&table);
        for sql in ERROR_QUERIES {
            let reference = assert_big_same(COMBINED, &big, sql);
            assert_eq!(
                reference.status.success(),
                sql == PREFIX_LIMIT,
                "{name}: {sql}: {}",
                String::from_utf8_lossy(&reference.stderr)
            );
            // The rows before the line were produced: the streaming filter printed them.
            if sql.starts_with("select path from it where") {
                let printed = stdout_lines(&reference).len();
                assert!(printed > 1000, "{name}: {printed} rows before the error");
            }
        }
        assert_distinct_fails_alike(
            COMBINED,
            &big.plain,
            &[(
                "big plain",
                &big.plain.display().to_string(),
                ErrorOrigin::ExactFile(&big.plain),
            )],
        );
    }
}

#[test]
fn clf_tables_agree_with_the_row_pipeline() {
    let small = layouts(&access_table(SMALL_BYTES, false, 17), 4);
    let big = big(&access_table(PARALLEL_BYTES, false, 19));
    for (sql, at_scale) in [
        ("select count(*) as n from it", false),
        (
            "select status, count(*) as n, sum(body_bytes_sent) as bytes from it group by status",
            true,
        ),
        (
            "select path, protocol, body_bytes_sent from it where status = 404 and method = 'PUT'",
            true,
        ),
        (
            "select path, timestamp from it order by body_bytes_sent desc limit 5",
            true,
        ),
        ("select * from it where status = 502 and remote_user = 'frank'", false),
        ("select distinct remote_user from it", false),
    ] {
        let rows = succeeded(&assert_layouts_same(CLF, &small, sql), sql);
        assert!(!rows.is_empty(), "{sql} returned rows");
        if at_scale {
            succeeded(&assert_big_same(CLF, &big, sql), sql);
        }
    }

    // A combined line is not a CLF line: the pattern ends at the size.
    let mut table = access_table(SMALL_BYTES / 2, false, 23);
    table.insert(1100, access_line(&mut Rng(1), 0, true));
    let mixed = layouts(&table, 3);
    for sql in ERROR_QUERIES {
        let reference = assert_layouts_same(CLF, &mixed, sql);
        assert_eq!(reference.status.success(), sql == PREFIX_LIMIT, "{sql}");
    }
}

/// A format with every capture type, two optional groups, an unnamed group and a capture
/// that can be empty.
const CUSTOM_FORMAT: &str = r#"
pattern = '^(?P<host>\S+) (?P<code>\S+) (?P<ms>\S+)(?: user=(?P<user>\S+))?(?: at=(?P<seen>\S+))? (\w+) (?P<tag>.*)$'

[types]
code = "int"
ms = "float"
seen = "datetime:%Y-%m-%dT%H:%M:%S%z"
"#;

fn custom_format_file(directory: &Path, definition: &str) -> PathBuf {
    let path = directory.join("format.toml");
    std::fs::write(&path, definition).unwrap();
    path
}

/// One valid line of [`CUSTOM_FORMAT`]: integers with signs, floats in several spellings,
/// `-` in typed captures (NULL) and in string captures (the string), absent optional groups
/// (NULL), and an empty last capture.
fn custom_line(rng: &mut Rng, id: u64) -> Vec<u8> {
    let code = rng.pick(&[
        "200",
        "404",
        "500",
        "+7",
        "-0",
        "-",
        "9223372036854775807",
        "-9223372036854775808",
    ]);
    let ms = rng.pick(&["1.5", "0", "-0.0", "1e3", "2.5E-3", "-", ".5", "17", "1e308"]);
    let mut line = format!("h{} {code} {ms}", rng.below(4));
    match rng.below(4) {
        0 => {}
        1 => line.push_str(" user=-"),
        _ => line.push_str(&format!(" user=u{}", rng.below(6))),
    }
    match rng.below(5) {
        0 | 1 => {}
        2 => line.push_str(" at=-"),
        _ => line.push_str(&format!(
            " at=2026-12-{:02}T{:02}:{:02}:{:02}{}",
            1 + id % 28,
            id % 24,
            id % 60,
            (id * 7) % 60,
            rng.pick(&["+0000", "-0800", "+09:30"])
        )),
    }
    line.push_str(&format!(" w{id} "));
    line.push_str(rng.pick(&["tag one", "-", "x", "caf\u{e9} \u{2713}", "tabs\tinside"]));
    line.push_str(rng.pick(&["\n", "\n", "\n", "\r\n"]));
    line.into_bytes()
}

fn custom_table(bytes: usize, seed: u64) -> Vec<Vec<u8>> {
    let mut rng = Rng(seed);
    let mut lines = Vec::new();
    let mut size = 0;
    while size < bytes {
        let line = custom_line(&mut rng, lines.len() as u64);
        size += line.len();
        lines.push(line);
    }
    lines
}

const CUSTOM_QUERIES: [&str; 12] = [
    "select count(*) as n from it",
    "select * from it where code = 500 and user = 'u3'",
    "select host, code, ms, user, seen, tag from it where code = 404",
    "select host, count(*) as n, count(code) as codes, sum(code) as total, count(user) as users, count(seen) as times \
     from it where code is null or code = 200 or code = 404 or code = 7 group by host",
    "select host, min(ms) as lo, max(ms) as hi, count(ms) as n from it where ms < 1e300 group by host",
    "select tag, count(*) as n from it group by tag",
    "select user, tag from it where user is null and seen is null and tag = '-'",
    "select distinct user from it",
    "select distinct code from it",
    "select host, seen from it where seen is not null order by seen desc limit 6",
    "select code, tag from it order by code desc limit 8",
    "select ms, code + 1 as next, user from it where code < 1000 limit 40",
];

#[test]
fn custom_regex_tables_agree_with_the_row_pipeline() {
    let directory = tempfile::tempdir().unwrap();
    let file = custom_format_file(directory.path(), CUSTOM_FORMAT);
    let format = Format {
        name: "regex",
        file: Some(&file),
    };
    let small = layouts(&custom_table(SMALL_BYTES, 29), 5);
    for sql in CUSTOM_QUERIES {
        let rows = succeeded(&assert_layouts_same(format, &small, sql), sql);
        assert!(!rows.is_empty(), "{sql} returned rows");
    }
    // A float SUM adds in input order on the row pipeline and at one thread. Scan workers
    // add their own rows first, which rounds differently — on every format, JSONL included —
    // so the exact sum is pinned where the order is the input's.
    let float_sum = "select host, sum(ms) as total, avg(ms) as mean from it where ms < 1e300 group by host";
    let reference = logq(format, None, Some(&small.plain), float_sum, &[]);
    assert!(!succeeded(&reference, float_sum).is_empty());
    let plain = small.plain.display().to_string();
    let compressed = small.compressed.display().to_string();
    for table in [plain.as_str(), compressed.as_str(), small.shards.as_str()] {
        let actual = logq(format, Some(table), None, float_sum, &["--threads", "1"]);
        assert_same_output(&actual, &reference, &format!("{float_sum} ({table}, --threads 1)"));
    }

    let big = big(&custom_table(PARALLEL_BYTES, 31));
    for sql in [CUSTOM_QUERIES[2], CUSTOM_QUERIES[3], CUSTOM_QUERIES[9]] {
        let rows = succeeded(&assert_big_same(format, &big, sql), sql);
        assert!(!rows.is_empty(), "{sql} returned rows");
    }
}

#[test]
fn custom_regex_tables_fail_like_the_row_reader() {
    let directory = tempfile::tempdir().unwrap();
    let file = custom_format_file(directory.path(), CUSTOM_FORMAT);
    let format = Format {
        name: "regex",
        file: Some(&file),
    };
    let lines = custom_table(SMALL_BYTES / 4, 37);
    assert!(lines.len() > 1100);
    const LIMIT: &str = "select tag from it limit 3";
    let queries = [
        "select count(*) as n from it",
        "select host, count(*) as n from it group by host",
        "select tag from it where host = 'h1'",
        "select tag from it order by tag asc limit 3",
        LIMIT,
    ];
    let positions = [0, 1030, lines.len()];
    for (index, (kind, bad)) in [
        ("no match", &b"onlyhost\n"[..]),
        // The line is trimmed before it is matched, so the last capture cannot keep the blank
        // the pattern requires before it.
        ("pattern needs the trimmed blank", b"h1 200 1.5 w \n"),
        ("integer does not parse", b"h1 20x 1.5 w tag\n"),
        ("integer beyond Int64", b"h1 9223372036854775808 1.5 w tag\n"),
        ("float does not parse", b"h1 200 1.5.2 w tag\n"),
        ("float is infinite", b"h1 200 inf w tag\n"),
        ("float is not a number", b"h1 200 NaN w tag\n"),
        ("float overflows", b"h1 200 1e999 w tag\n"),
        (
            "datetime does not parse",
            b"h1 200 1.5 at=2026-13-01T00:00:00+0000 w tag\n",
        ),
        ("invalid UTF-8", b"h1 200 1.5 w t\xffg\n"),
    ]
    .into_iter()
    .enumerate()
    {
        let position = positions[index % positions.len()];
        let mut table = lines.clone();
        table.insert(position, bad.to_vec());
        let layouts = layouts(&table, 3);
        for sql in queries {
            let reference = assert_layouts_same(format, &layouts, sql);
            assert_eq!(
                reference.status.success(),
                sql == LIMIT && position >= 3,
                "{kind} at line {position}: {sql}: {}",
                String::from_utf8_lossy(&reference.stderr)
            );
        }
    }
}

#[test]
fn a_pattern_that_matches_the_empty_line_reads_blank_lines_as_records() {
    let directory = tempfile::tempdir().unwrap();
    // Only string captures, so a query that reads none needs no capture at all.
    let file = custom_format_file(directory.path(), "pattern = '^(?P<word>\\S*)(?: (?P<rest>.*))?$'\n");
    let format = Format {
        name: "regex",
        file: Some(&file),
    };
    let mut rng = Rng(41);
    let mut lines = Vec::new();
    for id in 0..4000u64 {
        lines.push(
            match rng.below(6) {
                0 => "\n".to_string(),
                1 => "   \r\n".to_string(),
                2 => format!("w{id}\n"),
                3 => format!("w{} two words {id}\n", id % 5),
                4 => "-\n".to_string(),
                _ => format!("w{} - \n", id % 3),
            }
            .into_bytes(),
        );
    }
    let layouts = layouts(&lines, 4);
    for sql in [
        "select count(*) as n from it",
        "select count(*) as n, count(word) as words, count(rest) as rests from it",
        "select word, count(*) as n from it group by word",
        "select word, rest from it where rest is null and word != ''",
        "select word, rest from it where rest = '-'",
        "select * from it limit 12",
    ] {
        let rows = succeeded(&assert_layouts_same(format, &layouts, sql), sql);
        assert!(!rows.is_empty(), "{sql} returned rows");
    }
    let counted = succeeded(
        &logq(
            format,
            Some(&layouts.plain.display().to_string()),
            None,
            "select count(*) as n from it",
            &[],
        ),
        "count",
    );
    assert_eq!(counted, ["{\"n\":4000}"]);
}

#[test]
fn an_unusable_format_file_fails_alike_from_a_file_and_from_stdin() {
    let directory = tempfile::tempdir().unwrap();
    let log = directory.path().join("table.log");
    std::fs::write(&log, "a b\n").unwrap();
    let table = log.display().to_string();
    for definition in [
        "pattern = '^(?P<a>\\S+'\n",
        "pattern = '^\\S+$'\n",
        "pattern = '^(?P<a>\\S+)$'\n[types]\nb = \"int\"\n",
        "pattern = '^(?P<a>\\S+)$'\n[types]\na = \"decimal\"\n",
        "not toml",
    ] {
        let file = custom_format_file(directory.path(), definition);
        let format = Format {
            name: "regex",
            file: Some(&file),
        };
        for sql in ["select count(*) as n from it", "select a from it where a = 'a'"] {
            let reference = logq(format, None, Some(&log), sql, &[]);
            assert!(!reference.status.success(), "{definition}: {sql}");
            for threads in ["1", "4"] {
                let actual = logq(format, Some(&table), None, sql, &["--threads", threads]);
                assert_same_output(&actual, &reference, &format!("{definition}: {sql}"));
            }
        }
    }
}

#[test]
fn explain_reports_the_batch_pipeline_for_regex_format_files() {
    let directory = tempfile::tempdir().unwrap();
    let log = directory.path().join("table.log");
    std::fs::write(&log, "").unwrap();
    let table = log.display().to_string();
    let file = custom_format_file(directory.path(), CUSTOM_FORMAT);
    let custom = Format {
        name: "regex",
        file: Some(&file),
    };
    let explain = |format: Format<'_>, table: Option<&str>, sql: &str| {
        let output = logq_command("explain", format, table, None, sql, &[]);
        assert!(
            output.status.success(),
            "{sql}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap()
    };
    for (format, column) in [(COMBINED, "status"), (CLF, "status"), (custom, "code")] {
        for sql in [
            "select count(*) as n from it".to_string(),
            format!("select {column}, count(*) as n from it group by {column}"),
            format!("select {column} from it where {column} = 200"),
            format!("select * from it where {column} = 200"),
            format!("select {column} from it order by {column} asc limit 3"),
            format!("select distinct {column} from it"),
        ] {
            let plan = explain(format, Some(&table), &sql);
            assert!(
                plan.starts_with("Execution pipeline: batch\n"),
                "{}: {sql}: {plan}",
                format.name
            );
            assert!(!plan.contains("Batch fallback"), "{}: {sql}: {plan}", format.name);

            let plan = explain(format, None, &sql);
            assert!(
                plan.starts_with("Execution pipeline: row\nBatch fallback: DataSource (stdin uses the row reader)\n"),
                "{}: {sql} from stdin: {plan}",
                format.name
            );
        }
        // A bare scan converts every capture of every row either way: it keeps the row reader.
        let plan = explain(format, Some(&table), "select * from it");
        assert!(plan.starts_with("Execution pipeline: row\n"), "{}: {plan}", format.name);
    }
}
