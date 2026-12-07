//! The side an equi-join builds its hash table on is a physical choice: it must not change a
//! query's rows, their order, column names, qualified/bare column scopes, or errors.
//!
//! The first group of tests pins down where the order of a join's output is observable, by
//! comparing the two spellings `p JOIN q` and `q JOIN p` of the same join: these are different
//! queries (the output follows the left input's order), which is why the build side cannot be
//! chosen by swapping the inputs (`Join.swap_changes_order`, `Join.swap_changes_first` in
//! `lean/Logq/Join.lean`). The second group runs every join on the row reader (stdin), on the
//! batch pipeline with one and four threads, and with the build side forced to the left input,
//! forced to the right input, and chosen from the file sizes; all of them must write the same
//! bytes (`Join.bucketJoin_eq_joinSpec`).
//!
//! `LOGQ_JOIN_BUILD=left|right` is a test hook, not a tuning interface.

use std::fmt::Write as _;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

/// Which input the hash table is built on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Build {
    /// Chosen from the sizes of the input files.
    Auto,
    /// The left input whenever the join supports it.
    Left,
    /// `Left`, failing the query instead of falling back when that build does not complete.
    RequireLeft,
    /// `RequireLeft` with the join emitted in morsels of two candidate pairs
    /// (`LOGQ_JOIN_MORSEL_PAIRS`), so that small tables exercise many morsels.
    RequireLeftInMorsels,
    /// The right input, as every join did before the choice existed.
    Right,
}

const BUILDS: [Build; 3] = [Build::Auto, Build::Left, Build::Right];

struct Tables {
    dir: tempfile::TempDir,
    names: Vec<String>,
    /// Tables that are not JSONL: `(name, format)`; their file is `<name>.<format>`.
    formats: Vec<(String, String)>,
}

impl Tables {
    fn new(tables: &[(&str, &str)]) -> Self {
        let dir = tempfile::tempdir().unwrap();
        for (name, rows) in tables {
            std::fs::write(dir.path().join(format!("{name}.jsonl")), rows).unwrap();
        }
        Self {
            dir,
            names: tables.iter().map(|(name, _)| (*name).to_string()).collect(),
            formats: Vec::new(),
        }
    }

    /// Add a table of another format (`elb`, ...), stored as `<name>.<format>`.
    fn with_table(mut self, name: &str, format: &str, contents: &[u8]) -> Self {
        std::fs::write(self.dir.path().join(format!("{name}.{format}")), contents).unwrap();
        self.names.push(name.to_string());
        self.formats.push((name.to_string(), format.to_string()));
        self
    }

    fn format(&self, name: &str) -> &str {
        self.formats
            .iter()
            .find(|(table, _)| table == name)
            .map_or("jsonl", |(_, format)| format.as_str())
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(format!("{name}.{}", self.format(name)))
    }

    /// Run `sql` with every table read from its file.
    fn files(&self, sql: &str, threads: usize, build: Build, extra: &[&str]) -> Output {
        self.run(sql, threads, build, extra, None)
    }

    /// Run `sql` on the row reader: `stdin_table` (the leftmost table of the query) is piped.
    fn rows(&self, sql: &str, stdin_table: &str, extra: &[&str]) -> Output {
        self.run(sql, 1, Build::Auto, extra, Some(stdin_table))
    }

    fn run(&self, sql: &str, threads: usize, build: Build, extra: &[&str], stdin_table: Option<&str>) -> Output {
        let mut command = Command::new(env!("CARGO_BIN_EXE_logq"));
        command.args(["query", "--output", "json", "--threads", &threads.to_string()]);
        command.args(extra);
        for name in &self.names {
            command.arg("--table");
            let format = self.format(name);
            if stdin_table == Some(name.as_str()) {
                command.arg(format!("{name}:{format}=stdin"));
            } else {
                command.arg(format!("{name}:{format}={}", self.path(name).display()));
            }
        }
        command.arg(sql);
        set_build(&mut command, build);
        command.stdout(Stdio::piped()).stderr(Stdio::piped());
        match stdin_table {
            Some(name) => {
                command.stdin(Stdio::from(std::fs::File::open(self.path(name)).unwrap()));
            }
            None => {
                command.stdin(Stdio::null());
            }
        }
        command.output().unwrap()
    }
}

fn set_build(command: &mut Command, build: Build) {
    command
        .env_remove("LOGQ_JOIN_BUILD")
        .env_remove("LOGQ_JOIN_MORSEL_PAIRS");
    match build {
        Build::Auto => {}
        Build::Left => {
            command.env("LOGQ_JOIN_BUILD", "left");
        }
        Build::RequireLeft => {
            command.env("LOGQ_JOIN_BUILD", "require-left");
        }
        Build::RequireLeftInMorsels => {
            command
                .env("LOGQ_JOIN_BUILD", "require-left")
                .env("LOGQ_JOIN_MORSEL_PAIRS", "2");
        }
        Build::Right => {
            command.env("LOGQ_JOIN_BUILD", "right");
        }
    }
}

/// What a run wrote: its exit status, its output, and its error message.
#[derive(Debug, PartialEq, Eq, Clone)]
struct Outcome {
    success: bool,
    stdout: String,
    stderr: String,
}

fn outcome(output: &Output) -> Outcome {
    Outcome {
        success: output.status.success(),
        stdout: String::from_utf8_lossy(&output.stdout).trim().to_string(),
        stderr: String::from_utf8_lossy(&output.stderr).trim().to_string(),
    }
}

/// The row reader's outcome for `sql`, after checking that the batch pipeline writes the same
/// bytes and reports the same error at one and four threads on every build side.
fn same_everywhere(tables: &Tables, leftmost: &str, sql: &str, extra: &[&str]) -> Outcome {
    let expected = outcome(&tables.rows(sql, leftmost, extra));
    let reference = outcome(&tables.files(sql, 1, Build::Right, extra));
    let leftmost_path = tables.path(leftmost).display().to_string();
    let normalized_reference = Outcome {
        stderr: reference.stderr.replace(&leftmost_path, "stdin"),
        ..reference.clone()
    };
    assert_eq!(
        normalized_reference, expected,
        "`{sql}` on the batch pipeline and on the row reader"
    );
    for threads in [1, 4] {
        for build in BUILDS {
            let actual = outcome(&tables.files(sql, threads, build, extra));
            assert_eq!(
                actual, reference,
                "`{sql}` with {threads} thread(s), build side {build:?}"
            );
        }
    }
    reference
}

/// `same_everywhere` for a query that succeeds, returning its output. The left-side build is
/// also run without its fallback, so the comparison is known to be against that build.
fn rows_everywhere(tables: &Tables, leftmost: &str, sql: &str) -> String {
    let result = same_everywhere(tables, leftmost, sql, &[]);
    assert!(result.success, "`{sql}` failed: {}", result.stderr);
    for (threads, build) in [
        (1, Build::RequireLeft),
        (4, Build::RequireLeft),
        (2, Build::RequireLeftInMorsels),
        (4, Build::RequireLeftInMorsels),
    ] {
        let actual = outcome(&tables.files(sql, threads, build, &[]));
        assert_eq!(actual, result, "`{sql}` with {threads} thread(s), {build:?}");
    }
    result.stdout
}

/// The rows of a JSON array output as sorted strings: the output as a multiset.
fn multiset(json: &str) -> Vec<String> {
    let serde_json::Value::Array(rows) = serde_json::from_str::<serde_json::Value>(json).unwrap() else {
        panic!("not a JSON array: {json}");
    };
    let mut rows: Vec<String> = rows.iter().map(ToString::to_string).collect();
    rows.sort();
    rows
}

// ---------------------------------------------------------------------------------------------
// Where the order of a join's output is observable
// ---------------------------------------------------------------------------------------------

/// `p JOIN q` yields `(p1,q2) (p1,q3) (p2,q1)`; `q JOIN p` yields `(q1,p2) (q2,p1) (q3,p1)`.
fn order_tables() -> Tables {
    Tables::new(&[
        (
            "p",
            concat!(
                "{\"k\": 1, \"t\": \"p1\", \"v\": 1}\n",
                "{\"k\": 2, \"t\": \"p2\", \"v\": 1.0}\n",
            ),
        ),
        (
            "q",
            concat!(
                "{\"k\": 2, \"g\": 1.0, \"u\": \"q1\", \"w\": -0.0}\n",
                "{\"k\": 1, \"g\": 1e100, \"u\": \"q2\", \"w\": 0.0}\n",
                "{\"k\": 1, \"g\": -1e100, \"u\": \"q3\", \"w\": 7}\n",
            ),
        ),
    ])
}

/// Each case: the select list and tail of a query over the join, and what it returns when the
/// join is written `p inner join q` and when it is written `q inner join p`.
fn assert_spellings(cases: &[(&str, &str, &str, &str)]) {
    let tables = order_tables();
    for (select, tail, p_first, q_first) in cases {
        let sql = format!("select {select} from p inner join q on p.k = q.k{tail}");
        assert_eq!(rows_everywhere(&tables, "p", &sql), *p_first, "`{sql}`");
        let sql = format!("select {select} from q inner join p on p.k = q.k{tail}");
        assert_eq!(rows_everywhere(&tables, "q", &sql), *q_first, "`{sql}`");
    }
}

/// `Join.swap_changes_order`: the rows are the same multiset, in the order of the left input.
#[test]
fn the_spelling_of_a_join_decides_its_row_order() {
    assert_spellings(&[(
        "p.t as t, q.u as u",
        "",
        "[{\"t\":\"p1\",\"u\":\"q2\"},{\"t\":\"p1\",\"u\":\"q3\"},{\"t\":\"p2\",\"u\":\"q1\"}]",
        "[{\"t\":\"p2\",\"u\":\"q1\"},{\"t\":\"p1\",\"u\":\"q2\"},{\"t\":\"p1\",\"u\":\"q3\"}]",
    )]);
}

/// `Join.swap_changes_first`: FIRST and LAST read the ends of that order; a float SUM or AVG
/// adds in it, and `1e100 + -1e100 + 1.0` is not `1.0 + 1e100 + -1e100`.
#[test]
fn first_last_and_float_sums_follow_the_join_order() {
    assert_spellings(&[
        (
            "first(q.u) as f, last(p.t) as l",
            "",
            "[{\"f\":\"q2\",\"l\":\"p2\"}]",
            "[{\"f\":\"q1\",\"l\":\"p1\"}]",
        ),
        (
            "sum(q.g) as s, avg(q.g) as a",
            "",
            "[{\"s\":1.0,\"a\":0.3333333333333333}]",
            "[{\"s\":0.0,\"a\":0.0}]",
        ),
    ]);
}

/// The workers emit a join built on its left input in ranges of left rows and may aggregate
/// each range on its own, but a float SUM or AVG stays the sum of the rows in order: here
/// `1.0 + 1e100 + -1e100` is `0.0`, where adding the ranges' sums (`1.0` and `0.0`) gives `1.0`.
/// An integer SUM, COUNT, MIN, MAX, FIRST and LAST merge to the same result in any ranges.
#[test]
fn float_sums_over_a_left_built_join_are_those_of_the_rows_in_order() {
    let tables = Tables::new(&[
        (
            "p",
            "{\"k\": 1, \"t\": \"p1\"}\n{\"k\": 2, \"t\": \"p2\"}\n{\"k\": 3, \"t\": \"p3\"}\n",
        ),
        (
            "q",
            concat!(
                "{\"k\": 2, \"g\": 1e100, \"i\": 2, \"u\": \"q1\"}\n",
                "{\"k\": 1, \"g\": 1.0, \"i\": 3, \"u\": \"q2\"}\n",
                "{\"k\": 2, \"g\": -1e100, \"i\": 5, \"u\": \"q3\"}\n",
                "{\"k\": 3, \"g\": 4, \"i\": 7, \"u\": \"q4\"}\n",
                "{\"k\": 3, \"g\": 0.5, \"i\": 11, \"u\": \"q5\"}\n",
            ),
        ),
    ]);
    for (select, tail, expected) in [
        ("sum(q.g) as s", "", "[{\"s\":4.5}]"),
        ("avg(q.g) as a, count(*) as n", "", "[{\"a\":0.9,\"n\":5}]"),
        (
            "sum(q.g) as s, sum(q.i) as si, min(q.g) as mn, max(q.i) as mx, first(q.u) as f, last(q.u) as l",
            "",
            "[{\"s\":4.5,\"si\":28,\"mn\":-1e+100,\"mx\":11,\"f\":\"q2\",\"l\":\"q5\"}]",
        ),
        (
            "sum(q.i) as si, count(q.g) as c, first(p.t) as f",
            "",
            "[{\"si\":28,\"c\":5,\"f\":\"p1\"}]",
        ),
        (
            "p.t as t, sum(q.g) as s, avg(q.i) as a",
            " group by p.t",
            "[{\"t\":\"p1\",\"s\":1.0,\"a\":3.0},{\"t\":\"p2\",\"s\":0.0,\"a\":3.5},{\"t\":\"p3\",\"s\":4.5,\"a\":9.0}]",
        ),
    ] {
        let sql = format!("select {select} from p inner join q on p.k = q.k{tail}");
        assert_eq!(rows_everywhere(&tables, "p", &sql), expected, "`{sql}`");
        // One candidate pair per morsel: every left row's matches are a range of their own.
        for threads in [2, 3, 4, 8] {
            let mut command = Command::new(env!("CARGO_BIN_EXE_logq"));
            command
                .args(["query", "--output", "json", "--threads", &threads.to_string()])
                .args(["--table", &format!("p:jsonl={}", tables.path("p").display())])
                .args(["--table", &format!("q:jsonl={}", tables.path("q").display())])
                .arg(&sql)
                .env("LOGQ_JOIN_BUILD", "require-left")
                .env("LOGQ_JOIN_MORSEL_PAIRS", "1");
            let output = command.output().unwrap();
            assert_eq!(
                String::from_utf8_lossy(&output.stdout).trim(),
                expected,
                "`{sql}` with {threads} threads, one pair per morsel: {}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
    }
}

/// MIN and MAX keep the first of several numerically equal values, so `1` or `1.0` and `0.0`
/// or `-0.0` is returned according to the order of the rows.
#[test]
fn min_and_max_return_the_first_of_equal_numbers_in_join_order() {
    assert_spellings(&[(
        "max(p.v) as mx, min(q.w) as mn",
        "",
        "[{\"mx\":1,\"mn\":0.0}]",
        "[{\"mx\":1.0,\"mn\":-0.0}]",
    )]);
}

/// Groups and distinct rows appear in first-occurrence order, with the first row's spelling
/// of a number.
#[test]
fn groups_and_distinct_rows_follow_the_join_order() {
    assert_spellings(&[
        (
            "p.k as k, count(*) as n",
            " group by p.k",
            "[{\"k\":1,\"n\":2},{\"k\":2,\"n\":1}]",
            "[{\"k\":2,\"n\":1},{\"k\":1,\"n\":2}]",
        ),
        ("distinct p.v as v", "", "[{\"v\":1}]", "[{\"v\":1.0}]"),
        (
            "p.v as v, count(*) as n",
            " group by p.v",
            "[{\"v\":1,\"n\":3}]",
            "[{\"v\":1.0,\"n\":3}]",
        ),
    ]);
}

/// A stable sort keeps tied rows in input order, so ORDER BY with ties, and a LIMIT over it,
/// follow the join order too.
#[test]
fn order_by_ties_follow_the_join_order() {
    assert_spellings(&[
        (
            "q.u as u, p.v as v",
            " order by v asc",
            "[{\"u\":\"q2\",\"v\":1},{\"u\":\"q3\",\"v\":1},{\"u\":\"q1\",\"v\":1.0}]",
            "[{\"u\":\"q1\",\"v\":1.0},{\"u\":\"q2\",\"v\":1},{\"u\":\"q3\",\"v\":1}]",
        ),
        (
            "q.u as u, p.v as v",
            " order by v desc limit 2",
            "[{\"u\":\"q2\",\"v\":1},{\"u\":\"q3\",\"v\":1}]",
            "[{\"u\":\"q1\",\"v\":1.0},{\"u\":\"q2\",\"v\":1}]",
        ),
    ]);
}

/// `Join.swap_count_eq`: what does not depend on the order — COUNT, an integer SUM, a MIN or
/// MAX without numerically equal candidates, and a sort on a key without ties — is the same
/// in both spellings.
#[test]
fn counts_integer_sums_and_total_orders_ignore_the_join_order() {
    let same = [
        (
            "count(*) as n, count(q.g) as c, sum(p.k) as s, max(q.w) as mx, min(q.u) as mn",
            "",
            "[{\"n\":3,\"c\":3,\"s\":4,\"mx\":7,\"mn\":\"q1\"}]",
        ),
        (
            "q.u as u, p.t as t",
            " order by u desc",
            "[{\"u\":\"q3\",\"t\":\"p1\"},{\"u\":\"q2\",\"t\":\"p1\"},{\"u\":\"q1\",\"t\":\"p2\"}]",
        ),
    ];
    let cases: Vec<(&str, &str, &str, &str)> = same.iter().map(|(s, t, e)| (*s, *t, *e, *e)).collect();
    assert_spellings(&cases);
}

// ---------------------------------------------------------------------------------------------
// Every pipeline and every build side returns the row reader's answer
// ---------------------------------------------------------------------------------------------

/// A small table `s` and a table `b` more than four times its size. Keys are `NULL`, `MISSING`,
/// duplicated on both sides, an integer on one side and the equal float on the other, and a
/// string; `k` and `v` are bare names in both tables, and `v` is absent from some rows of each;
/// `s` has a field named `b` and `b` has a field named `s` (the other table's alias).
fn join_tables() -> Tables {
    join_tables_with(true)
}

/// `join_tables` with or without the two fields named like the other table's alias.
fn join_tables_with(alias_named_fields: bool) -> Tables {
    let s = concat!(
        "{\"k\": 1, \"v\": 1, \"f\": 0.1, \"t\": \"s1\", \"x\": 5, \"c\": true, \"b\": \"sb1\"}\n",
        "{\"k\": 2, \"v\": 1.0, \"f\": 0.2, \"t\": \"s2\", \"x\": 1, \"c\": false}\n",
        "{\"k\": 1.0, \"f\": 0.3, \"t\": \"s3\", \"x\": 3, \"c\": true}\n",
        "{\"k\": null, \"v\": 5, \"t\": \"s4\", \"x\": 4, \"c\": true}\n",
        "{\"v\": 6, \"t\": \"s5\", \"x\": 4, \"c\": false}\n",
        "{\"k\": \"a\", \"v\": -0.0, \"f\": 0.5, \"t\": \"s6\", \"x\": 2, \"c\": true}\n",
        "{\"k\": 3, \"v\": 7, \"t\": \"s7\", \"x\": 2, \"c\": false}\n",
        "{\"k\": 2, \"v\": null, \"f\": 0.7, \"t\": \"s8\", \"x\": 1, \"c\": true}\n",
    );
    let mut b = String::from(concat!(
        "{\"k\": 2, \"w\": 1, \"g\": 0.3, \"u\": \"b1\", \"y\": 2, \"i\": 10, \"c\": true}\n",
        "{\"k\": 1, \"w\": 1.0, \"g\": 0.2, \"u\": \"b2\", \"y\": 5, \"i\": 20, \"v\": 100, \"c\": true}\n",
        "{\"k\": 1, \"w\": -0.0, \"g\": 0.1, \"u\": \"b3\", \"y\": 3, \"i\": 30, \"c\": false, \"s\": \"bs3\"}\n",
        "{\"k\": 2.0, \"w\": 2, \"g\": 0.7, \"u\": \"b4\", \"y\": 1, \"i\": 40, \"v\": null, \"c\": false}\n",
        "{\"k\": null, \"w\": 9, \"u\": \"b5\", \"y\": 1, \"i\": 1, \"c\": true}\n",
        "{\"w\": 9, \"u\": \"b6\", \"y\": 1, \"i\": 1, \"c\": true}\n",
        "{\"k\": \"a\", \"w\": 0, \"g\": 1.5, \"u\": \"b7\", \"y\": 4, \"i\": 50, \"c\": true}\n",
        "{\"k\": 9, \"w\": 3, \"u\": \"b8\", \"y\": 0, \"i\": 60, \"c\": true}\n",
    ));
    for i in 0..40 {
        // Rows that match nothing, except every tenth, which adds another `k = 2`.
        let k = if i % 10 == 9 { 2 } else { 1000 + i };
        writeln!(
            &mut b,
            "{{\"k\": {k}, \"w\": {i}, \"g\": {i}.25, \"u\": \"pad{i}\", \"y\": {}, \"i\": {i}, \"c\": {}}}",
            i % 3,
            i % 2 == 0
        )
        .unwrap();
    }
    // `c`: a second small table for joins of three tables.
    let c = concat!(
        "{\"k\": 2, \"y\": 1, \"z\": \"c1\"}\n",
        "{\"k\": 1, \"y\": 5, \"z\": \"c2\"}\n",
        "{\"k\": 2, \"y\": 3, \"z\": \"c3\"}\n",
        "{\"k\": \"a\", \"y\": null, \"z\": \"c4\"}\n",
    );
    let (s, b) = if alias_named_fields {
        (s.to_string(), b)
    } else {
        (s.replace(", \"b\": \"sb1\"", ""), b.replace(", \"s\": \"bs3\"", ""))
    };
    let tables = Tables::new(&[("s", &s), ("b", &b), ("c", c)]);
    let (small, big) = (file_len(&tables.path("s")), file_len(&tables.path("b")));
    assert!(
        big > 4 * small,
        "b ({big} bytes) must be much larger than s ({small} bytes)"
    );
    tables
}

fn file_len(path: &Path) -> u64 {
    std::fs::metadata(path).unwrap().len()
}

/// Inner joins of `s` and `b`: `(select list, ON condition, tail)`.
const INNER_QUERIES: &[(&str, &str, &str)] = &[
    // Qualified columns: NULL and MISSING keys, duplicates on both sides, 1 = 1.0, a string key.
    ("s.t as st, b.u as bu, s.k as sk, b.k as bk", "s.k = b.k", ""),
    // Bare columns: `k` and `v` exist in both tables, `v` only in some rows of each.
    ("k, v, t, u", "s.k = b.k", ""),
    (
        "s.v as sv, b.v as bv, v, s.v is missing as sm, b.v is missing as bm",
        "s.k = b.k",
        "",
    ),
    // A field named like the other table's alias.
    ("s.b as sb, b.s as bs, s.t as st, b.u as bu", "s.k = b.k", ""),
    // Residual predicates that cannot fail, and one that compares numbers.
    ("s.t as st, b.u as bu", "s.k = b.k and s.x != b.y", ""),
    ("s.t as st, b.u as bu", "s.k = b.k and (s.c = b.c or b.y is null)", ""),
    (
        "s.t as st, b.u as bu, s.x as x, b.y as y",
        "s.k = b.k and s.x > b.y",
        "",
    ),
    // Two keys.
    ("s.t as st, b.u as bu", "s.k = b.k and s.c = b.c", ""),
    ("s.t as st, b.u as bu", "s.k = b.k and s.c = b.c and s.x >= b.y", ""),
    // Post-join WHERE: one side each (pushed below the join), both sides, bare names.
    ("s.t as st, b.u as bu", "s.k = b.k", " where s.c = true and b.y != 3"),
    ("s.t as st, b.u as bu", "s.k = b.k", " where s.x != b.y"),
    ("s.t as st, b.u as bu", "s.k = b.k", " where s.x < b.y or b.i > 20"),
    ("t, u, v", "s.k = b.k", " where v is not null and y > 1"),
    (
        "s.t as st, b.u as bu",
        "s.k = b.k and s.x != b.y",
        " where b.w is not missing and s.f > 0.1",
    ),
    // Computed projections.
    ("upper(s.t) as st, b.i + s.x as n, s.f * 2 as f2", "s.k = b.k", ""),
    // Aggregates, whose results follow the order of the join's rows.
    (
        "count(*) as n, count(b.g) as c, sum(b.i) as si, sum(b.g) as sg, avg(s.f) as af, min(b.w) as mn, max(s.v) as mx, first(b.u) as fu, last(s.t) as lt",
        "s.k = b.k",
        "",
    ),
    (
        "count(*) as n, sum(b.g) as sg, first(s.t) as ft",
        "s.k = b.k and s.x != b.y",
        " where b.i > 5",
    ),
    (
        "s.k as k, count(*) as n, sum(b.g) as sg, first(b.u) as fu",
        "s.k = b.k",
        " group by s.k",
    ),
    (
        "b.c as c, s.c as sc, count(*) as n, last(b.u) as lu",
        "s.k = b.k",
        " group by b.c, s.c",
    ),
    ("b.w as w, count(*) as n", "s.k = b.k", " group by b.w order by n desc"),
    ("k, count(*) as n, max(v) as mv", "s.k = b.k", " group by k"),
    // DISTINCT, ORDER BY with ties, LIMIT.
    ("distinct b.w as w", "s.k = b.k", ""),
    ("distinct s.k as k, b.c as c", "s.k = b.k", ""),
    ("s.t as st, b.u as bu, b.w as w", "s.k = b.k", " order by w asc"),
    (
        "s.t as st, b.u as bu, b.c as c",
        "s.k = b.k",
        " order by c desc limit 5",
    ),
    (
        "s.t as st, b.u as bu, s.x as x",
        "s.k = b.k",
        " order by x asc, bu desc limit 7",
    ),
    ("s.t as st, b.u as bu", "s.k = b.k", " limit 4"),
    ("s.t as st, b.u as bu", "s.k = b.k", " limit 0"),
];

fn spelled(select: &str, on: &str, tail: &str, left: &str, right: &str) -> String {
    format!("select {select} from {left} inner join {right} on {on}{tail}")
}

/// Both spellings of every inner join return the row reader's bytes on every pipeline and
/// build side (`Join.bucketJoin_eq_joinSpec`, `Join.tagRows_chunks`).
#[test]
fn inner_joins_match_the_row_reader_on_every_build_side() {
    let tables = join_tables();
    for (select, on, tail) in INNER_QUERIES {
        rows_everywhere(&tables, "s", &spelled(select, on, tail, "s", "b"));
        rows_everywhere(&tables, "b", &spelled(select, on, tail, "b", "s"));
    }
}

/// `Join.swap_perm`: the two spellings of an inner join return the same multiset of rows when
/// every column is qualified, and the same rows in the same order under a sort without ties.
#[test]
fn the_two_spellings_return_the_same_rows_as_a_multiset() {
    let tables = join_tables();
    for (select, on, tail) in [
        ("s.t as st, b.u as bu, s.k as sk, b.k as bk", "s.k = b.k", ""),
        ("s.v as sv, b.v as bv, s.b as sb, b.s as bs", "s.k = b.k", ""),
        ("s.t as st, b.u as bu", "s.k = b.k and s.x != b.y", ""),
        (
            "s.t as st, b.u as bu",
            "s.k = b.k and s.c = b.c",
            " where s.x < b.y or b.i > 20",
        ),
        ("upper(s.t) as st, b.i + s.x as n", "s.k = b.k", " where b.y != 3"),
        (
            "count(*) as n, count(b.g) as c, sum(b.i) as si, min(b.u) as mn",
            "s.k = b.k",
            "",
        ),
    ] {
        let s_first = rows_everywhere(&tables, "s", &spelled(select, on, tail, "s", "b"));
        let b_first = rows_everywhere(&tables, "b", &spelled(select, on, tail, "b", "s"));
        assert_eq!(multiset(&s_first), multiset(&b_first), "`{select}` on `{on}`{tail}");
    }
    for (select, on, tail) in [
        (
            "s.t as st, b.u as bu, b.i as i",
            "s.k = b.k",
            " order by st asc, bu desc",
        ),
        (
            "s.t as st, b.u as bu",
            "s.k = b.k and s.x != b.y",
            " order by bu asc, st asc limit 6",
        ),
    ] {
        let s_first = rows_everywhere(&tables, "s", &spelled(select, on, tail, "s", "b"));
        let b_first = rows_everywhere(&tables, "b", &spelled(select, on, tail, "b", "s"));
        assert_eq!(s_first, b_first, "`{select}` on `{on}`{tail}");
    }
}

/// The build side is chosen for inner joins only; outer joins, joins of three tables and joins
/// under a set operation give the row reader's answer whatever the hook says.
///
/// The tables have no field named like a table alias here: in a join of three tables the row
/// reader loses the first table's alias when a row of the third has a field of that name
/// (`s.t` reads NULL), which the batch pipeline does not; that difference predates the choice
/// of a build side.
#[test]
fn outer_and_nested_joins_are_unchanged() {
    let tables = join_tables_with(false);
    for sql in [
        "select s.t as st, b.u as bu, v from s left join b on s.k = b.k",
        "select s.t as st, b.u as bu from s left join b on s.k = b.k and s.x != b.y where b.u is missing",
        "select s.t as st, b.u as bu, v from s right join b on s.k = b.k where b.i < 60 or b.i is missing",
        "select count(*) as n, first(b.u) as fu from s left join b on s.k = b.k",
        "select s.t as st, b.u as bu, c.z as cz from s inner join b on s.k = b.k inner join c on b.k = c.k",
        "select s.t as st, c.z as cz, b.u as bu from s inner join c on s.k = c.k inner join b on c.y = b.y",
        "select count(*) as n, first(b.u) as fu, last(c.z) as lz from s inner join b on s.k = b.k inner join c on b.y = c.y",
        "select s.t as n from s inner join b on s.k = b.k union all select b.u as n from c inner join b on c.y = b.y",
    ] {
        rows_everywhere(&tables, "s", sql);
    }
    for sql in [
        "select s.t as st, b.u as bu, v from b left join s on s.k = b.k where b.i < 60 or b.i is missing",
        "select s.t as st, b.u as bu from b right join s on s.k = b.k",
        "select b.u as bu, s.t as st, c.z as cz from b inner join s on b.k = s.k inner join c on s.x = c.y",
        "select b.u as bu, c.z as cz, s.t as st from b inner join c on b.k = c.k inner join s on c.y = s.x",
    ] {
        rows_everywhere(&tables, "b", sql);
    }
}

/// A fixed-format log on either side of a JSONL table: the typed scan's columns go through
/// the left-side table and the tagged right input like the JSONL ones.
#[test]
fn fixed_format_inputs_match_on_every_build_side() {
    let elb = std::fs::read("data/AWSELB.log").unwrap();
    let codes = concat!(
        "{\"code\": \"200\", \"label\": \"ok\", \"sent_bytes\": -1}\n",
        "{\"code\": \"500\", \"label\": \"error\"}\n",
        "{\"code\": \"200\", \"label\": \"fine\"}\n",
        "{\"code\": null, \"label\": \"none\"}\n",
        "{\"code\": 200, \"label\": \"a number\"}\n",
    );
    let tables = Tables::new(&[("d", codes)]).with_table("e", "elb", &elb);
    for (select, on, tail) in [
        (
            "e.elb_status_code as status, d.label as label, e.sent_bytes as sent",
            "e.elb_status_code = d.code",
            "",
        ),
        ("label, sent_bytes, received_bytes", "e.elb_status_code = d.code", ""),
        (
            "e.timestamp as ts, d.label as label",
            "e.elb_status_code = d.code and e.sent_bytes != d.sent_bytes",
            "",
        ),
        (
            "d.label as label, count(*) as n, sum(e.sent_bytes) as sent, first(e.timestamp) as f, max(e.backend_processing_time) as slowest",
            "e.elb_status_code = d.code",
            " group by d.label",
        ),
        (
            "e.elb_status_code as status, e.sent_bytes + 1 as sent, upper(d.label) as label",
            "e.elb_status_code = d.code",
            " where e.sent_bytes > 100 order by sent desc limit 7",
        ),
    ] {
        for (left, right) in [("d", "e"), ("e", "d")] {
            let sql = format!("select {select} from {left} inner join {right} on {on}{tail}");
            let rows = rows_everywhere(&tables, left, &sql);
            assert!(rows.len() > 2, "`{sql}` returned no rows");
        }
    }
}

/// A `clf` log (the regex-format batch scan) on either side of a JSONL table, as the ELB
/// case above: duplicate statuses, a `-` byte count (NULL) and a key the other table lacks.
#[test]
fn regex_format_inputs_match_on_every_build_side() {
    let mut clf = String::new();
    for i in 0..60 {
        let status = [200, 404, 500, 200, 301][i % 5];
        let bytes = if i % 7 == 3 {
            "-".to_string()
        } else {
            (i * 37).to_string()
        };
        writeln!(
            clf,
            "10.0.0.{} - user{} [10/Oct/2000:13:{:02}:36 -0700] \"GET /p/{} HTTP/1.0\" {status} {bytes}",
            i % 9,
            i % 4,
            i % 60,
            i % 11
        )
        .unwrap();
    }
    let labels = concat!(
        "{\"code\": 200, \"label\": \"ok\"}\n",
        "{\"code\": 500, \"label\": \"error\"}\n",
        "{\"code\": 200, \"label\": \"fine\"}\n",
        "{\"code\": null, \"label\": \"none\"}\n",
        "{\"code\": 418, \"label\": \"teapot\"}\n",
    );
    let tables = Tables::new(&[("d", labels)]).with_table("w", "clf", clf.as_bytes());
    for (select, on, tail) in [
        (
            "w.status as status, d.label as label, w.path as path, w.body_bytes_sent as sent",
            "w.status = d.code",
            "",
        ),
        (
            "d.label as label, count(*) as n, sum(w.body_bytes_sent) as sent, first(w.timestamp) as f",
            "w.status = d.code",
            " group by d.label",
        ),
        (
            "w.remote_addr as addr, d.label as label",
            "w.status = d.code and w.remote_user != d.label",
            " where w.body_bytes_sent > 100",
        ),
        (
            "w.path as path, w.body_bytes_sent as sent",
            "w.status = d.code",
            " order by sent desc limit 5",
        ),
    ] {
        for (left, right) in [("d", "w"), ("w", "d")] {
            let sql = format!("select {select} from {left} inner join {right} on {on}{tail}");
            let rows = rows_everywhere(&tables, left, &sql);
            assert!(rows.len() > 2, "`{sql}` returned no rows");
        }
    }
}

/// Empty inputs and inputs without a single matching or present key.
#[test]
fn empty_and_unmatched_inputs() {
    let padding: String = (0..30)
        .map(|i| format!("{{\"k\": {}, \"u\": \"z{i}\"}}\n", 500 + i))
        .collect();
    let nulls: String = (0..30).map(|i| format!("{{\"k\": null, \"u\": \"n{i}\"}}\n")).collect();
    for (s, b) in [
        ("", padding.as_str()),
        ("{\"k\": 1, \"t\": \"s1\"}\n", ""),
        ("", ""),
        ("{\"k\": 1, \"t\": \"s1\"}\n", padding.as_str()),
        ("{\"k\": 1, \"t\": \"s1\"}\n", nulls.as_str()),
        ("{\"k\": null, \"t\": \"s1\"}\n{\"t\": \"s2\"}\n", padding.as_str()),
        (
            "{\"k\": 500, \"t\": \"s1\"}\n{\"k\": 500.0, \"t\": \"s2\"}\n",
            padding.as_str(),
        ),
    ] {
        let tables = Tables::new(&[("s", s), ("b", b)]);
        for (select, tail) in [
            ("s.t as st, b.u as bu", ""),
            ("count(*) as n, first(b.u) as fu", ""),
            ("s.k as k, count(*) as n", " group by s.k"),
        ] {
            rows_everywhere(&tables, "s", &spelled(select, "s.k = b.k", tail, "s", "b"));
            rows_everywhere(&tables, "b", &spelled(select, "s.k = b.k", tail, "b", "s"));
        }
    }
}

/// Errors: a residual predicate or a WHERE that fails on some pair of rows reports the error
/// of the first failing pair in the join's order, after the rows before it; a malformed line in
/// either input is reported as the row reader reports it.
#[test]
fn errors_are_those_of_the_row_reader_on_every_build_side() {
    // `x < y` fails where one side is a string: for (s2, b1) and, later, a different way for
    // (s3, b3). Which comes first depends on the join order.
    let s = concat!(
        "{\"k\": 1, \"t\": \"s1\", \"x\": 1}\n",
        "{\"k\": 2, \"t\": \"s2\", \"x\": \"str\"}\n",
        "{\"k\": 3, \"t\": \"s3\", \"x\": 3}\n",
    );
    let mut b = String::from(concat!(
        "{\"k\": 3, \"u\": \"b3\", \"y\": true}\n",
        "{\"k\": 1, \"u\": \"b1\", \"y\": 2}\n",
        "{\"k\": 2, \"u\": \"b2\", \"y\": 0}\n",
    ));
    for i in 0..30 {
        writeln!(&mut b, "{{\"k\": {}, \"u\": \"pad{i}\", \"y\": {i}}}", 100 + i).unwrap();
    }
    let tables = Tables::new(&[("s", s), ("b", &b)]);
    for (select, on, tail) in [
        ("s.t as st, b.u as bu", "s.k = b.k and s.x < b.y", ""),
        ("s.t as st, b.u as bu", "s.k = b.k", " where s.x < b.y"),
        ("count(*) as n", "s.k = b.k and s.x < b.y", ""),
        ("s.t as st, b.u as bu, s.x + b.y as z", "s.k = b.k", ""),
        ("s.t as st, b.u as bu", "s.k = b.k and s.x < b.y", " limit 1"),
    ] {
        for (left, right) in [("s", "b"), ("b", "s")] {
            let sql = spelled(select, on, tail, left, right);
            let result = same_everywhere(&tables, left, &sql, &[]);
            assert_eq!(result.success, tail == " limit 1" && left == "s", "`{sql}`: {result:?}");
        }
    }

    // A malformed line in the small table, in the large one, and in both.
    let good_s = "{\"k\": 1, \"t\": \"s1\"}\n{\"k\": 2, \"t\": \"s2\"}\n";
    let bad_s = "{\"k\": 1, \"t\": \"s1\"}\n{\"k\": 2, \"t\": \n{\"k\": 2, \"t\": \"s3\"}\n";
    let mut good_b = String::from("{\"k\": 2, \"u\": \"b1\"}\n{\"k\": 1, \"u\": \"b2\"}\n");
    for i in 0..30 {
        writeln!(&mut good_b, "{{\"k\": {}, \"u\": \"pad{i}\"}}", 100 + i).unwrap();
    }
    let bad_b = format!("{good_b}{{\"k\": 1, \"u\": }}\n{{\"k\": 1, \"u\": \"b9\"}}\n");
    for (s, b) in [
        (bad_s, good_b.as_str()),
        (good_s, bad_b.as_str()),
        (bad_s, bad_b.as_str()),
    ] {
        let tables = Tables::new(&[("s", s), ("b", b)]);
        for (select, tail) in [("s.t as st, b.u as bu", ""), ("count(*) as n", "")] {
            for (left, right) in [("s", "b"), ("b", "s")] {
                let sql = spelled(select, "s.k = b.k", tail, left, right);
                let result = same_everywhere(&tables, left, &sql, &[]);
                assert!(!result.success, "`{sql}` succeeded");
            }
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Inputs large enough for the parallel scan
// ---------------------------------------------------------------------------------------------

/// A fact table above the 16 MiB parallel threshold, a dimension that every fact row with a
/// present key matches (with a duplicated key, a NULL key and a float spelling of a key), and a
/// selective dimension that few fact rows match.
fn large_tables() -> Tables {
    let dir = tempfile::tempdir().unwrap();
    {
        let file = std::fs::File::create(dir.path().join("fact.jsonl")).unwrap();
        let mut out = std::io::BufWriter::with_capacity(1 << 20, file);
        let statuses = ["200", "201", "404", "500", "503.0", "null"];
        for i in 0..100_000u32 {
            let status = statuses[(i as usize * 7 + i as usize / 13) % statuses.len()];
            let status = if i % 997 == 5 {
                String::new()
            } else {
                format!("\"status\":{status},")
            };
            writeln!(
                out,
                "{{\"rid\":\"r-{i:06}\",{status}\"lat\":{}.5,\"bytes\":{},\"pad\":\"{}\"}}",
                (i * 29) % 500,
                (i * 31) % 1000,
                "x".repeat(130)
            )
            .unwrap();
        }
        out.flush().unwrap();
    }
    assert!(file_len(&dir.path().join("fact.jsonl")) >= 16 * 1024 * 1024);
    std::fs::write(
        dir.path().join("dim.jsonl"),
        concat!(
            "{\"status\":200,\"tier\":\"ok\",\"rank\":1}\n",
            "{\"status\":201.0,\"tier\":\"ok\",\"rank\":2}\n",
            "{\"status\":404,\"tier\":\"client\",\"rank\":3}\n",
            "{\"status\":500,\"tier\":\"server\",\"rank\":4}\n",
            "{\"status\":null,\"tier\":\"none\",\"rank\":5}\n",
            "{\"status\":500,\"tier\":\"server-again\",\"rank\":6}\n",
            "{\"status\":503,\"tier\":\"server\",\"rank\":7}\n",
            "{\"tier\":\"missing\",\"rank\":8}\n",
        ),
    )
    .unwrap();
    let picked: String = (0..400u32)
        .map(|i| {
            format!(
                "{{\"rid\":\"r-{:06}\",\"owner\":\"o{}\"}}\n",
                (i * 7919) % 120_000,
                i % 7
            )
        })
        .collect();
    std::fs::write(dir.path().join("picked.jsonl"), picked).unwrap();
    Tables {
        dir,
        names: vec!["fact".into(), "dim".into(), "picked".into()],
        formats: Vec::new(),
    }
}

/// With the large input on either side: the parallel probe of the larger input gives the
/// bytes of one thread and of the right-side build, and the row reader's rows.
#[test]
fn large_inputs_match_on_every_build_side_and_thread_count() {
    let tables = large_tables();
    let queries = [
        // Every fact row with a present status matches; 500 matches two dimension rows.
        "select dim.tier as tier, count(*) as n, sum(fact.bytes) as b, first(fact.rid) as f, last(fact.rid) as l from dim inner join fact on dim.status = fact.status group by dim.tier",
        "select fact.rid as rid, dim.rank as rank, fact.lat as lat from dim inner join fact on dim.status = fact.status order by lat desc limit 15",
        "select count(*) as n, sum(fact.lat) as s, first(fact.rid) as f from dim inner join fact on dim.status = fact.status and dim.rank != fact.bytes where fact.lat > 100.5",
        "select distinct dim.tier as tier, fact.status as status from dim inner join fact on dim.status = fact.status",
        // Few fact rows match.
        "select picked.owner as owner, fact.rid as rid, fact.bytes as bytes from picked inner join fact on picked.rid = fact.rid where fact.bytes > 900",
        "select picked.owner as owner, count(*) as n, avg(fact.lat) as a from picked inner join fact on picked.rid = fact.rid group by picked.owner",
        // The large input on the left: the right input is the smaller one already.
        "select dim.tier as tier, count(*) as n, first(fact.rid) as f from fact inner join dim on dim.status = fact.status group by dim.tier",
        "select fact.rid as rid, picked.owner as owner from fact inner join picked on picked.rid = fact.rid where fact.lat < 20.0",
    ];
    for sql in queries {
        let reference = outcome(&tables.files(sql, 1, Build::Right, &[]));
        assert!(reference.success, "`{sql}`: {}", reference.stderr);
        assert!(reference.stdout.len() > 2, "`{sql}` returned no rows");
        for (threads, build) in [
            (1, Build::RequireLeft),
            (1, Build::Auto),
            (4, Build::Right),
            (4, Build::RequireLeft),
            (4, Build::Auto),
            (8, Build::RequireLeft),
        ] {
            let actual = outcome(&tables.files(sql, threads, build, &[]));
            assert_eq!(
                actual, reference,
                "`{sql}` with {threads} thread(s), build side {build:?}"
            );
        }
    }
    // The row reader agrees (the leftmost table on stdin).
    for (sql, leftmost) in [(queries[0], "dim"), (queries[4], "picked")] {
        let reference = outcome(&tables.files(sql, 4, Build::Auto, &[]));
        assert_eq!(
            outcome(&tables.rows(sql, leftmost, &[])),
            reference,
            "`{sql}` on the row reader"
        );
    }
}

/// A malformed line or a failing residual deep in the large input: the same error, after the
/// same rows, at every thread count and build side.
#[test]
fn large_inputs_report_the_same_error_on_every_build_side() {
    let tables = large_tables();
    let fact = std::fs::read_to_string(tables.path("fact")).unwrap();
    let cut = fact.len() * 2 / 3;
    let line_end = cut + fact[cut..].find('\n').unwrap() + 1;
    let broken = format!("{}{{\"rid\": \n{}", &fact[..line_end], &fact[line_end..]);
    std::fs::write(tables.path("fact"), broken).unwrap();
    std::fs::write(
        tables.path("dim"),
        "{\"status\":200,\"tier\":\"ok\",\"rank\":1}\n{\"status\":404,\"tier\":7,\"rank\":\"x\"}\n",
    )
    .unwrap();
    for sql in [
        // The malformed fact line.
        "select dim.tier as tier, fact.rid as rid from dim inner join fact on dim.status = fact.status where fact.bytes = 1",
        "select count(*) as n from dim inner join fact on dim.status = fact.status",
        "select dim.tier as tier, fact.rid as rid from fact inner join dim on dim.status = fact.status where fact.bytes = 1",
        // `rank < bytes` fails for the second dimension row before the malformed line is read.
        "select fact.rid as rid from dim inner join fact on dim.status = fact.status and dim.rank < fact.bytes limit 3",
    ] {
        let reference = outcome(&tables.files(sql, 1, Build::Right, &[]));
        for (threads, build) in [
            (1, Build::Left),
            (1, Build::Auto),
            (4, Build::Right),
            (4, Build::Left),
            (4, Build::Auto),
        ] {
            let actual = outcome(&tables.files(sql, threads, build, &[]));
            assert_eq!(
                actual, reference,
                "`{sql}` with {threads} thread(s), build side {build:?}"
            );
        }
    }
}
// ---------------------------------------------------------------------------------------------
// The choice of the build side, and the memory budget
// ---------------------------------------------------------------------------------------------

fn explain(tables: &Tables, sql: &str, build: Build) -> String {
    let mut command = Command::new(env!("CARGO_BIN_EXE_logq"));
    command.arg("explain");
    for name in &tables.names {
        command.arg("--table");
        command.arg(format!(
            "{name}:{}={}",
            tables.format(name),
            tables.path(name).display()
        ));
    }
    command.arg(sql);
    set_build(&mut command, build);
    let output = command.output().unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8_lossy(&output.stdout).into_owned()
}

/// The build side follows the sizes of the input files, not the spelling: the left input when
/// it is at most half the size of the right one, otherwise the right input.
#[test]
fn explain_reports_the_build_side_chosen_from_file_sizes() {
    let tables = join_tables();
    let small_left = "select s.t as st from s inner join b on s.k = b.k";
    let small_right = "select s.t as st from b inner join s on s.k = b.k";
    assert!(explain(&tables, small_left, Build::Auto).contains("Hash join build side: left"));
    assert!(explain(&tables, small_right, Build::Auto).contains("Hash join build side: right"));
    assert!(explain(&tables, small_left, Build::Right).contains("Hash join build side: right"));
    assert!(explain(&tables, small_right, Build::Left).contains("Hash join build side: left"));
    // LEFT joins (and RIGHT joins, which desugar to swapped LEFT joins) also build on the smaller side.
    let left_outer = "select s.t as st from s left join b on s.k = b.k";
    assert!(explain(&tables, left_outer, Build::Auto).contains("Hash join build side: left"));
    assert!(explain(&tables, left_outer, Build::Left).contains("Hash join build side: left"));
    assert!(explain(&tables, left_outer, Build::Right).contains("Hash join build side: right"));
    let right_outer_small_left = "select s.t as st from s right join b on s.k = b.k";
    assert!(explain(&tables, right_outer_small_left, Build::Auto).contains("Hash join build side: right"));
    let right_outer_small_right = "select s.t as st from b right join s on s.k = b.k";
    assert!(explain(&tables, right_outer_small_right, Build::Auto).contains("Hash join build side: left"));
    // Inputs of similar size keep the right side.
    let twins = Tables::new(&[
        ("s", "{\"k\": 1, \"t\": \"s1\"}\n{\"k\": 2, \"t\": \"s2\"}\n"),
        (
            "b",
            "{\"k\": 1, \"u\": \"b1\"}\n{\"k\": 2, \"u\": \"b2\"}\n{\"k\": 3, \"u\": \"b3\"}\n",
        ),
    ]);
    assert!(explain(&twins, small_left, Build::Auto).contains("Hash join build side: right"));
}

/// Under `--max-memory` the left-side build retains the small input and the matching rows of
/// the large one, so a selective join fits a budget that the right-side build of the whole
/// large input exceeds; a build that does not fit falls back to the right side, so a join that
/// fitted before still does.
#[test]
fn a_memory_budget_is_charged_for_the_side_that_is_built() {
    let tables = large_tables();
    let selective =
        "select picked.owner as owner, fact.rid as rid from picked inner join fact on picked.rid = fact.rid";
    let unbudgeted = outcome(&tables.files(selective, 4, Build::Right, &[]));
    assert!(unbudgeted.success);
    for threads in [1, 4] {
        // Under Grace Hash Join spill, even forcing the build onto the large right input at 2MiB
        // spills hash-partitioned runs and matches the unbudgeted answer byte-for-byte.
        let right = outcome(&tables.files(selective, threads, Build::Right, &["--max-memory", "2MiB"]));
        assert_eq!(right, unbudgeted, "{threads} thread(s), build side Right (Grace spill)");
        for build in [Build::Auto, Build::RequireLeft] {
            let left = outcome(&tables.files(selective, threads, build, &["--max-memory", "2MiB"]));
            assert_eq!(left, unbudgeted, "{threads} thread(s), build side {build:?}");
        }
    }
    // Forced onto the large input, the left-side build exceeds the budget and the join runs
    // with the right-side build, which fits.
    let large_left =
        "select dim.tier as tier, count(*) as n from fact inner join dim on dim.status = fact.status group by dim.tier";
    let unbudgeted = outcome(&tables.files(large_left, 4, Build::Right, &[]));
    assert!(unbudgeted.success);
    for threads in [1, 4] {
        for build in BUILDS {
            let budgeted = outcome(&tables.files(large_left, threads, build, &["--max-memory", "2MiB"]));
            assert_eq!(budgeted, unbudgeted, "{threads} thread(s), build side {build:?}");
        }
    }
    // A budget that neither side fits fails on every build side with the same error.
    let all_match = "select dim.tier as tier, fact.rid as rid from dim inner join fact on dim.status = fact.status";
    let reference = outcome(&tables.files(all_match, 1, Build::Right, &["--max-memory", "64KiB"]));
    assert!(
        !reference.success && reference.stderr.contains("memory budget"),
        "{reference:?}"
    );
    for threads in [1, 4] {
        for build in BUILDS {
            let budgeted = outcome(&tables.files(all_match, threads, build, &["--max-memory", "64KiB"]));
            assert_eq!(budgeted, reference, "{threads} thread(s), build side {build:?}");
        }
    }
}

/// `LEFT JOIN` built on the left input (`BucketJoin`) preserves unmatched left rows (including
/// rows with `NULL`/`MISSING` keys, empty right tables, right row 0 not matching any left row,
/// bare-column `NULL` vs `MISSING` vs left-fallback padding, residual rejections, and residual
/// error ordering) identically to right-side build and the row oracle.
#[test]
fn left_join_left_build_preserves_unmatched_padding_null_keys_and_residuals() {
    let tables = Tables::new(&[
        (
            "l",
            concat!(
                "{\"k\": 1, \"sk\": \"a\", \"lt\": \"l1\", \"shared\": \"left1\", \"x\": 10}\n",
                "{\"k\": null, \"sk\": null, \"lt\": \"l_null\", \"shared\": \"left_null\", \"x\": 20}\n",
                "{\"lt\": \"l_miss\", \"shared\": \"left_miss\", \"x\": 30}\n",
                "{\"k\": 2, \"sk\": \"b\", \"lt\": \"l2\", \"shared\": \"left2\", \"x\": 40}\n",
                "{\"k\": 1.0, \"sk\": \"a\", \"lt\": \"l1f\", \"shared\": \"left1f\", \"x\": 50}\n",
                "{\"k\": 99, \"sk\": \"z\", \"lt\": \"l99\", \"shared\": \"left99\", \"x\": 60}\n",
            ),
        ),
        (
            "r",
            concat!(
                // Row 0 deliberately does NOT match any left key, and carries `present_in_r0`
                // while omitting `absent_in_r0`, exercising exact first-row bare-column padding.
                "{\"k\": 777, \"sk\": \"nomatch\", \"rt\": \"r0\", \"present_in_r0\": \"yes\", \"shared\": \"right0\", \"y\": 5}\n",
                "{\"k\": 1, \"sk\": \"a\", \"rt\": \"r1a\", \"present_in_r0\": \"p1\", \"absent_in_r0\": \"a1\", \"shared\": \"right1\", \"y\": 10}\n",
                "{\"k\": 1, \"sk\": \"a\", \"rt\": \"r1b\", \"present_in_r0\": \"p2\", \"absent_in_r0\": \"a2\", \"y\": 25}\n",
                "{\"k\": 2, \"sk\": \"b\", \"rt\": \"r2\", \"present_in_r0\": \"p3\", \"y\": 100}\n",
                "{\"k\": null, \"sk\": null, \"rt\": \"r_null\", \"y\": 1}\n",
            ),
        ),
        ("empty_r", ""),
        ("all_null_l", "{\"k\": null, \"lt\": \"n1\"}\n{\"lt\": \"m1\"}\n"),
    ]);

    let queries = [
        // Int64/Float64 cross-type keys + NULL/MISSING left keys + unmatched right row 0 bare vs qualified
        "select l.lt as lt, r.rt as rt, r.present_in_r0 is missing as qual_miss, present_in_r0 is null as bare_null, absent_in_r0 is missing as abs_miss, shared from l left join r on l.k = r.k",
        // UTF-8 key index with absent left keys
        "select l.lt as lt, r.rt as rt, present_in_r0 from l left join r on l.sk = r.sk",
        // Multi-key generic index with absent left keys
        "select l.lt as lt, r.rt as rt from l left join r on l.k = r.k and l.sk = r.sk",
        // Residual rejecting all matches for some left rows (must emit padded unmatched row)
        "select l.lt as lt, r.rt as rt, present_in_r0 from l left join r on l.k = r.k and l.x > r.y",
        // Aggregation over left-built LEFT JOIN
        "select l.lt as lt, count(r.rt) as matched, count(*) as total, first(r.rt) as frt from l left join r on l.k = r.k group by l.lt",
        // Non-empty left LEFT JOIN empty right (must emit all left rows, saw_any_row == false)
        "select l.lt as lt, empty_r.rt is missing as em, shared from l left join empty_r on l.k = empty_r.k",
        // All-NULL/MISSING left table LEFT JOIN non-empty right (empty index, non-empty left)
        "select all_null_l.lt as lt, r.rt is missing as rm, present_in_r0 is null as pnull from all_null_l left join r on all_null_l.k = r.k",
        // Empty left LEFT JOIN non-empty right (0 output rows)
        "select empty_r.k as ek, r.rt as rt from empty_r left join r on empty_r.k = r.k",
        // Residual error ordering on LEFT JOIN
        "select l.lt as lt, r.rt as rt from l left join r on l.k = r.k and (l.x / (r.y - 10)) > 0",
    ];

    for sql in queries {
        let leftmost = if sql.contains("from all_null_l") {
            "all_null_l"
        } else if sql.contains("from empty_r") {
            "empty_r"
        } else {
            "l"
        };
        let expected = outcome(&tables.rows(sql, leftmost, &[]));
        for threads in [1, 4] {
            for build in [
                Build::Auto,
                Build::Right,
                Build::Left,
                Build::RequireLeft,
                Build::RequireLeftInMorsels,
            ] {
                let actual = outcome(&tables.files(sql, threads, build, &[]));
                assert_eq!(
                    actual, expected,
                    "LEFT JOIN mismatch for `{sql}` at {threads} thread(s), build={build:?}"
                );
            }
        }
    }
}
