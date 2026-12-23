//! Regression tests for the behaviour that the Lean model (`lean/`) pins down.
//!
//! Each test names the Lean theorem that states the property for every input; the test checks
//! the Rust engine on the row (stdin), batch (file, one thread) and parallel (file, four
//! threads) pipelines. `docs/verification.md` describes how the model was used to find these
//! cases.

use std::io::Write;
use std::process::{Command, Output, Stdio};

/// Run `sql` over a JSONL table on one pipeline: `row` reads stdin (the row reader), otherwise
/// the table is a file read with `threads` workers.
fn query(input: &str, sql: &str, threads: usize, row: bool) -> Output {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("input.jsonl");
    std::fs::write(&path, input).unwrap();
    let source = if row {
        "stdin".into()
    } else {
        path.display().to_string()
    };
    Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--threads",
            &threads.to_string(),
            "--table",
        ])
        .arg(format!("it:jsonl={source}"))
        .arg(sql)
        .stdin(if row {
            Stdio::from(std::fs::File::open(&path).unwrap())
        } else {
            Stdio::null()
        })
        .output()
        .unwrap()
}

/// The three pipelines.
const PIPELINES: [(usize, bool, &str); 3] = [(1, true, "row"), (1, false, "batch"), (4, false, "parallel")];

/// Every pipeline returns `expected` (compact JSON).
fn assert_all(input: &str, sql: &str, expected: &str) {
    for (threads, row, name) in PIPELINES {
        let output = query(input, sql, threads, row);
        assert!(
            output.status.success(),
            "{name}: `{sql}` failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(
            String::from_utf8_lossy(&output.stdout).trim(),
            expected,
            "{name}: `{sql}`"
        );
    }
}

/// Every pipeline fails with an error message containing `message`.
fn assert_all_fail(input: &str, sql: &str, message: &str) {
    for (threads, row, name) in PIPELINES {
        let output = query(input, sql, threads, row);
        assert!(!output.status.success(), "{name}: `{sql}` unexpectedly succeeded");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(message), "{name}: `{sql}`: {stderr}");
    }
}

/// `Form.filterConj_flattenAnd`: an UNKNOWN conjunct rejects the row but does not skip the
/// conjuncts after it, so their errors are reported exactly as by the batch evaluator. The
/// row filter used to stop at the first non-TRUE conjunct (`filterConjOld_hides_error`) and
/// reordered conjuncts by measured cost, so stdin queries could succeed where file queries
/// failed.
#[test]
fn unknown_conjunct_does_not_hide_a_later_error() {
    let input = "{\"a\": null, \"s\": \"bad\"}\n{\"a\": 5, \"s\": \"7\"}\n";
    assert_all_fail(
        input,
        "select s from it where a > 1 and cast(s as int) > 0",
        "Type Mismatch",
    );
    // A FALSE conjunct still short-circuits: the cast is never evaluated for the first row.
    assert_all(
        "{\"a\": 0, \"s\": \"bad\"}\n{\"a\": 5, \"s\": \"7\"}\n",
        "select s from it where a > 1 and cast(s as int) > 0",
        "[{\"s\":\"7\"}]",
    );
    // Nested and reordered spellings of the same conjunction agree on every pipeline.
    for sql in [
        "select s from it where (a > 1 and a < 9) and cast(s as int) > 0",
        "select s from it where a > 1 and (a < 9 and cast(s as int) > 0)",
    ] {
        assert_all_fail(input, sql, "Type Mismatch");
    }
}

/// `Like.regex_dotAll_iff`: `%` and `_` match any character, including a line break.
#[test]
fn like_wildcards_match_line_breaks() {
    let input =
        "{\"n\": 1, \"m\": \"first line\\nerror here\"}\n{\"n\": 2, \"m\": \"a\\nb\"}\n{\"n\": 3, \"m\": \"error\"}\n";
    assert_all(
        input,
        "select n from it where m like \"%error%\"",
        "[{\"n\":1},{\"n\":3}]",
    );
    assert_all(input, "select n from it where m like \"a_b\"", "[{\"n\":2}]");
    assert_all(
        input,
        "select n from it where m like \"%\"",
        "[{\"n\":1},{\"n\":2},{\"n\":3}]",
    );
    assert_all(input, "select n from it where m not like \"%error%\"", "[{\"n\":2}]");
}

/// PartiQL string literals are single-quoted; logq also keeps accepting double quotes.
#[test]
fn single_quoted_strings_are_string_literals() {
    let input = "{\"n\": 1, \"s\": \"x\"}\n{\"n\": 2, \"s\": \"Chrome/1\"}\n{\"n\": 3, \"s\": \"y\"}\n";
    assert_all(input, "select n from it where s = 'x'", "[{\"n\":1}]");
    assert_all(input, "select n from it where s like '%Chrome%'", "[{\"n\":2}]");
    assert_all(input, "select n from it where s in ('x', 'y')", "[{\"n\":1},{\"n\":3}]");
    assert_all(input, "select 'tag' as t from it where n = 1", "[{\"t\":\"tag\"}]");
    assert_all(input, "select n from it where s = \"x\"", "[{\"n\":1}]");
}

/// The README examples use single-quoted literals on the bundled ELB sample.
#[test]
fn readme_single_quoted_examples_parse() {
    let table = format!("it:elb={}/data/AWSELB.log", env!("CARGO_MANIFEST_DIR"));
    for sql in [
        "select * from it where elb_status_code = '500' and sent_bytes > 1000",
        "select * from it where user_agent like '%Chrome%'",
        "select * from it where elb_status_code in ('500', '502', '503')",
        "select time_bucket('5m', timestamp) as t, sum(sent_bytes) as s from it group by time_bucket('5m', timestamp) as t",
        "select case when elb_status_code = '200' then 'ok' when elb_status_code = '500' then 'error' else 'other' end as status from it",
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args(["query", sql, "--table", &table, "--output", "json"])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "`{sql}`: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

/// `Value.compareOld_not_transitive`, `Value.compareRel_eq_sortCmp`: ordered comparisons
/// between an Int and a Float are exact, so WHERE agrees with ORDER BY, MIN and MAX.
/// 16777217 = 2^24 + 1 is the first integer an f32 cannot represent.
#[test]
fn mixed_integer_float_comparisons_are_exact() {
    let input = "{\"i\": 16777217, \"f\": 16777216.0}\n{\"i\": 16777216, \"f\": 16777216.0}\n";
    assert_all(input, "select i from it where i > f", "[{\"i\":16777217}]");
    assert_all(input, "select i from it where f < i", "[{\"i\":16777217}]");
    assert_all(input, "select i from it where i > 16777216.0", "[{\"i\":16777217}]");
    assert_all(input, "select i from it where i >= f and i <= f", "[{\"i\":16777216}]");
    assert_all(
        input,
        "select i from it where 16777217 > 16777216.0",
        "[{\"i\":16777217},{\"i\":16777216}]",
    );
    assert_all(
        "{\"v\": 16777216.0}\n{\"v\": 16777217}\n",
        "select max(v) as m from it",
        "[{\"m\":16777217}]",
    );
}

/// SQL precedence: NOT binds looser than comparisons and tighter than AND, so `NOT s = 'a'` is
/// `NOT (s = 'a')`. It used to parse as `(NOT s) = 'a'`, which silently returned no rows, and
/// `NOT x > 1` failed with a type mismatch. NOT is also accepted inside parentheses and in
/// SELECT, where it used to be a syntax error.
#[test]
fn not_binds_looser_than_comparisons() {
    let input = "{\"x\": 2, \"s\": \"a\", \"b\": true}\n{\"x\": 0, \"s\": \"b\", \"b\": false}\n";
    assert_all(input, "select x from it where not s = 'a'", "[{\"x\":0}]");
    assert_all(input, "select x from it where not x > 1", "[{\"x\":0}]");
    assert_all(input, "select x from it where not b and x > 1", "[]");
    assert_all(input, "select x from it where (not b)", "[{\"x\":0}]");
    assert_all(input, "select x from it where x < 1 and (not b)", "[{\"x\":0}]");
    assert_all(input, "select x from it where not not b", "[{\"x\":2}]");
    assert_all(input, "select not b as nb from it", "[{\"nb\":false},{\"nb\":true}]");
    assert_all(input, "select x from it where not x is null", "[{\"x\":2},{\"x\":0}]");
}

/// IS, LIKE, IN and BETWEEN bind looser than arithmetic, so `a + b IS NULL` is
/// `(a + b) IS NULL`, and a LIKE pattern or a BETWEEN bound may be an arithmetic expression.
/// The predicates used to bind to the operand right before them: `a + b is null` was
/// `a + (b is null)`, a type error, and `a between a - 1 and a * 1` did not parse.
#[test]
fn predicates_bind_looser_than_arithmetic() {
    let input = "{\"a\": 1, \"b\": null, \"s\": \"x\"}\n{\"a\": 2, \"b\": 3, \"s\": \"y\"}\n";
    assert_all(input, "select a from it where a + b is null", "[{\"a\":1}]");
    assert_all(
        input,
        "select a from it where a + b is not missing",
        "[{\"a\":1},{\"a\":2}]",
    );
    assert_all(
        input,
        "select a + b is null as r from it",
        "[{\"r\":true},{\"r\":false}]",
    );
    assert_all(input, "select a from it where a * 2 in (4, 5)", "[{\"a\":2}]");
    assert_all(input, "select a from it where a * 2 not in (4, 5)", "[{\"a\":1}]");
    assert_all(input, "select a from it where a + 1 between 2 and 2", "[{\"a\":1}]");
    assert_all(input, "select a from it where a - 1 not between 0 and 0", "[{\"a\":2}]");
    assert_all(
        input,
        "select a from it where a between a - 1 and a * 1 and s = 'y'",
        "[{\"a\":2}]",
    );
    assert_all(input, "select a from it where s || 'z' like 'x%'", "[{\"a\":1}]");
    assert_all(input, "select a from it where s like 'x' || '%'", "[{\"a\":1}]");
    // NOT takes the whole predicate.
    assert_all(input, "select a from it where not a + 1 between 2 and 2", "[{\"a\":2}]");
    assert_all(input, "select a from it where not s || 'z' like 'x%'", "[{\"a\":2}]");
}

/// Comparisons keep the grouping that existing queries rely on: `=` and `!=` bind looser than
/// `<`, `<=`, `>`, `>=`, and IS, LIKE, IN and BETWEEN bind tighter than every comparison. So
/// `flag = status >= 500` is `flag = (status >= 500)`, `x > 0 = y > 0` is
/// `(x > 0) = (y > 0)` and `flag = x in (1, 2)` is `flag = (x in (1, 2))`, as before the
/// predicates moved below arithmetic. (PartiQL's Kotlin reference grammar would group each of
/// these to the left.) NOT still takes a whole comparison.
#[test]
fn comparisons_keep_their_grouping() {
    let input = "{\"flag\": true, \"status\": 503, \"x\": 1, \"y\": 2}\n\
                 {\"flag\": true, \"status\": 200, \"x\": 5, \"y\": -1}\n\
                 {\"flag\": false, \"status\": 404, \"x\": -3, \"y\": -5}\n";
    for sql in [
        "select status from it where flag = status >= 500",
        "select status from it where x > 0 = y > 0",
        "select status from it where flag = x in (1, 2)",
        "select status from it where flag = x between 0 and 2",
        "select status from it where x < 2 = true",
    ] {
        assert_all(input, sql, "[{\"status\":503},{\"status\":404}]");
    }
    assert_all(
        input,
        "select status from it where flag = x is null",
        "[{\"status\":404}]",
    );
    assert_all(
        input,
        "select status from it where not flag = status >= 500",
        "[{\"status\":200}]",
    );
    assert_all(
        input,
        "select flag = status >= 500 as r from it",
        "[{\"r\":true},{\"r\":false},{\"r\":true}]",
    );
}

/// SQL string literals: a quote inside a literal is written twice (`'it''s'`, and in logq's
/// double-quoted literals `"say ""hi"""`); a backslash is an ordinary character, so `'\d'`
/// is two characters. A literal could not contain its own quote character before.
#[test]
fn doubled_quotes_in_string_literals() {
    let input = r#"{"s": "it's"}
{"s": "say \"hi\""}
{"s": "a\\d"}
"#;
    assert_all(input, r#"select s from it where s = 'it''s'"#, r#"[{"s":"it's"}]"#);
    assert_all(input, r#"select s from it where s = "it's""#, r#"[{"s":"it's"}]"#);
    assert_all(
        input,
        r#"select s from it where s = "say ""hi""""#,
        r#"[{"s":"say \"hi\""}]"#,
    );
    assert_all(
        input,
        r#"select s from it where s = 'say "hi"'"#,
        r#"[{"s":"say \"hi\""}]"#,
    );
    assert_all(input, r#"select s from it where s = 'a\d'"#, r#"[{"s":"a\\d"}]"#);
    assert_all(input, r#"select s from it where s like '%''%'"#, r#"[{"s":"it's"}]"#);
    assert_all(
        input,
        r#"select s from it where s in ('x', 'it''s')"#,
        r#"[{"s":"it's"}]"#,
    );
    assert_all(
        input,
        r#"select 'it''s' as a, '''' as q, """" as d, '' as e from it limit 1"#,
        r#"[{"a":"it's","q":"'","d":"\"","e":""}]"#,
    );
}

/// `''` and `""` are the empty string.
#[test]
fn empty_string_literals_parse() {
    let input = "{\"s\": \"\"}\n{\"s\": \"a\"}\n";
    assert_all(input, "select s from it where s = ''", "[{\"s\":\"\"}]");
    assert_all(input, "select s from it where s = \"\"", "[{\"s\":\"\"}]");
    assert_all(input, "select s from it where s like ''", "[{\"s\":\"\"}]");
    assert_all(input, "select '' as e from it where s = 'a'", "[{\"e\":\"\"}]");
}

/// CASE branches take any expression, including arithmetic and a nested CASE.
#[test]
fn case_branches_accept_expressions() {
    let input = "{\"x\": 2}\n{\"x\": null}\n";
    assert_all(
        input,
        "select case when x > 1 then x + 1 else 0 end as c from it",
        "[{\"c\":3},{\"c\":0}]",
    );
    assert_all(
        input,
        "select case when x is null then case when true then 7 end else x * 10 end as c from it",
        "[{\"c\":20},{\"c\":7}]",
    );
}

/// `Group.groupAcc_chunks`: grouping emits groups in the order in which they first occur, and
/// merging parallel partial states preserves that order. The row pipeline emitted its groups
/// in hash order, which changed from run to run, so rows that tie under ORDER BY (`1` and
/// `1.0`, `-0.0` and `0.0`) came out in a different order on every run from stdin.
#[test]
fn groups_keep_first_occurrence_order() {
    let keys = ["e", "c", "a", "h", "b", "g", "d", "f", "j", "i"];
    let input: String = keys.iter().map(|k| format!("{{\"k\": \"{k}\"}}\n")).collect();
    let rows: Vec<String> = keys.iter().map(|k| format!("{{\"k\":\"{k}\",\"n\":1}}")).collect();
    let expected = format!("[{}]", rows.join(","));
    for _ in 0..3 {
        assert_all(&input, "select k, count(*) as n from it group by k", &expected);
    }
    for _ in 0..3 {
        // Under unified numeric equality, `1.0` and `1` form one group preserving the first
        // occurrence (`1.0`), and `min([0.0, -0.0])` preserves the first tied minimum (`0.0`).
        assert_all(
            "{\"k\": 1.0, \"y\": 0.0}\n{\"k\": 1, \"y\": -0.0}\n",
            "select k, min(y) as m from it group by k order by k asc, m asc",
            "[{\"k\":1.0,\"m\":0.0}]",
        );
    }
}

/// `LIMIT 0` needs no input row, so no row is evaluated and no row error is reported, whatever
/// the query shape (`Logq.runQuery`). Row-path `ORDER BY … LIMIT 0` used to sort, and
/// therefore evaluate, the whole input first.
#[test]
fn limit_zero_evaluates_nothing() {
    let input = "{\"x\": 1, \"s\": \"a\"}\n{\"x\": 2, \"s\": \"bad\"}\n";
    for sql in [
        "select cast(s as int) as c from it limit 0",
        "select cast(s as int) as c from it order by c asc limit 0",
        "select distinct cast(s as int) as c from it limit 0",
        "select x, sum(cast(s as int)) as t from it group by x order by x asc limit 0",
        "select sum(cast(s as int)) as t from it limit 0",
    ] {
        assert_all(input, sql, "[]");
    }
    assert_all_fail(
        input,
        "select cast(s as int) as c from it order by c asc limit 1",
        "Type Mismatch",
    );
}

/// `evalExpr` (`.logic`) and `evalBranches`: a predicate used as a value or as a CASE condition
/// passes its error through unchanged, as it does in WHERE. Every such error used to be
/// reported as `Key Not Found`.
#[test]
fn predicate_errors_in_expressions_keep_their_kind() {
    let input = "{\"x\": 1, \"s\": \"ab\"}\n";
    for sql in [
        "select x < true as r from it",
        "select s like x as r from it",
        "select x < true and true as r from it",
        "select case when x < true then 1 end as r from it",
        "select not (x < true) as r from it",
        "select coalesce(x < true, false) as r from it",
        "select x from it where x < true",
    ] {
        assert_all_fail(input, sql, "Type Mismatch");
    }
    for sql in [
        "select x + 9223372036854775807 > 0 as r from it",
        "select case when x + 9223372036854775807 > 0 then 1 end as r from it",
    ] {
        assert_all_fail(input, sql, "64-bit integer range");
    }
}

/// `Acc.step`: SUM and AVG of a value that is not a number, NULL or MISSING fail with
/// `invalidType`. Every pipeline used to report it as `Aggregate Error`.
#[test]
fn aggregate_type_errors_keep_their_kind() {
    let input = "{\"k\": 1, \"x\": 2, \"s\": \"ab\", \"b\": true}\n";
    for sql in [
        "select sum(s) as t from it",
        "select avg(s) as t from it",
        "select sum(b) as t from it",
        "select count(*) as n, sum(x) as t, avg(b) as a from it",
        "select k, sum(s) as t from it group by k",
        "select k, avg(b) as a from it group by k order by k asc limit 1",
    ] {
        assert_all_fail(input, sql, "error: Invalid Type");
    }
}

/// `scanRows` and `aggregate` (`lean/Logq/Query.lean`) take the rows in input order and fail
/// with the error of the first row that fails; within that row, WHERE comes first, then the
/// SELECT list or the aggregate arguments, then the accumulator steps. The batch and parallel
/// pipelines evaluated WHERE over a whole batch before projecting or aggregating any of its
/// rows, so a WHERE error on a later row won over a projection or aggregate error on an
/// earlier one.
#[test]
fn a_later_where_error_does_not_hide_an_earlier_row_error() {
    // Row 2 overflows in the SELECT list; row 3 fails WHERE.
    let input = "{\"x\": 1, \"s\": \"ab\"}\n{\"x\": 9223372036854775807, \"s\": \"ab\"}\n{\"x\": 1, \"s\": 5}\n";
    for sql in [
        "select x + 1 as c from it where s like 'a%'",
        "select distinct x + 1 as c from it where s like 'a%'",
        "select x + 1 as c from it where s like 'a%' order by c asc",
    ] {
        assert_all_fail(input, sql, "64-bit integer range");
    }
    // Row 1 adds a Boolean to SUM and AVG; row 2 fails WHERE.
    let input = "{\"x\": 10, \"b\": false}\n{\"x\": \"bad\", \"b\": 1}\n";
    for sql in [
        "select sum(x) as a0, sum(b) as a1 from it where not (x < 8)",
        "select count(*) as n, avg(b) as a from it where x > 8",
        "select x, sum(b) as t from it where not (x < 8) group by x",
    ] {
        assert_all_fail(input, sql, "error: Invalid Type");
    }
}

/// The row pipeline writes each result row before it reads the next input row, so the rows
/// before the first failing row are in the output when the query fails. The batch and parallel
/// pipelines wrote none of a failing batch's rows; now they write the same ones.
#[test]
fn rows_before_the_failing_row_are_written_on_every_pipeline() {
    let input =
        "{\"x\": 1, \"s\": \"ab\"}\n{\"x\": 2, \"s\": \"cd\"}\n{\"x\": 3, \"s\": \"ab\"}\n{\"x\": 4, \"s\": 5}\n";
    for (sql, written) in [
        // Row 4 fails WHERE.
        ("select x from it where s like 'a%'", "[{\"x\":1},{\"x\":3}"),
        // Row 3 overflows in the SELECT list (3 * 4e18 > i64::MAX).
        (
            "select x * 4000000000000000000 as y from it",
            "[{\"y\":4000000000000000000},{\"y\":8000000000000000000}",
        ),
    ] {
        for (threads, row, name) in PIPELINES {
            let output = query(input, sql, threads, row);
            assert!(!output.status.success(), "{name}: `{sql}` unexpectedly succeeded");
            assert_eq!(
                String::from_utf8_lossy(&output.stdout).trim(),
                written,
                "{name}: `{sql}`"
            );
        }
    }
}

/// `scanRows` reads and evaluates each row completely before the next line is parsed, so a
/// malformed later line is never seen when an earlier row's expression already fails, and the
/// rows before a malformed line are evaluated and written. The batch reader parsed the whole
/// batch before evaluation, so a later line's Reader Error won over an earlier row's
/// expression error and discarded the parsed rows; queries read from stdin and from files
/// reported different errors.
#[test]
fn a_malformed_line_does_not_hide_an_earlier_rows_error() {
    // Row 2 fails `x < 2` before line 3 is parsed.
    let input = "{\"x\": 1}\n{\"x\": \"a\"}\n{\"x\": }\n";
    for (threads, row, name) in PIPELINES {
        let output = query(input, "select x from it where x < 2", threads, row);
        assert!(!output.status.success(), "{name}: unexpectedly succeeded");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("error: Type Mismatch"), "{name}: {stderr}");
        assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), "[{\"x\":1}", "{name}");
    }
    // A malformed line before the failing row keeps its Reader Error, after the rows before it.
    for (input, sql, written) in [
        (
            "{\"x\": 1}\n{\"x\": }\n{\"x\": \"a\"}\n",
            "select x from it where x < 2",
            "[{\"x\":1}",
        ),
        ("{\"x\": 1}\n{\"x\": }\n", "select x from it", "[{\"x\":1}"),
    ] {
        for (threads, row, name) in PIPELINES {
            let output = query(input, sql, threads, row);
            assert!(!output.status.success(), "{name}: `{sql}` unexpectedly succeeded");
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(stderr.contains("error: Reader Error"), "{name}: `{sql}`: {stderr}");
            assert_eq!(
                String::from_utf8_lossy(&output.stdout).trim(),
                written,
                "{name}: `{sql}`"
            );
        }
    }
}

/// `aggregate` evaluates all aggregate arguments of a row and then steps its accumulators,
/// before it reads the next row. The planner computes the arguments in a projection below the
/// grouping, and the batch and parallel pipelines ran that projection over a whole batch
/// before accumulating any of its rows, so an argument error on a later row won over a SUM or
/// AVG error on an earlier one.
#[test]
fn a_later_aggregate_argument_error_does_not_hide_an_earlier_step_error() {
    // Row 1 adds a Boolean to SUM or AVG; row 2 evaluates `x + 1` of a string.
    let input = "{\"k\": 1, \"x\": 1, \"b\": true}\n{\"k\": 1, \"x\": \"a\", \"b\": 1}\n";
    for sql in [
        "select sum(b) as t, count(x + 1) as n from it",
        "select count(x + 1) as n, sum(b) as t from it",
        "select k, sum(b) as t, count(x + 1) as n from it group by k",
        "select k, avg(b) as a, max(x + 1) as m from it group by k order by k asc limit 1",
    ] {
        assert_all_fail(input, sql, "error: Invalid Type");
    }
    // Within one row the arguments come first: `x + 1` fails before SUM sees the Boolean.
    assert_all_fail(
        "{\"x\": \"a\", \"b\": true}\n",
        "select sum(b) as t, count(x + 1) as n from it",
        "error: Invalid Arguments",
    );
}

/// `Form.evalB_spec` proves only that the bitmap evaluator fails exactly when some selected
/// row fails, not that it raises that row's error: it evaluates one operand over the whole
/// batch before the next. So `p and q` reported `p`'s error on row 2 where the row filter
/// (`whereTruth`, row by row) reports `q`'s on row 1.
#[test]
fn a_predicate_reports_the_error_of_its_first_failing_row() {
    // Row 1: `x + 1 > 0` holds (or `x + 1 < 0` does not) and `s like 'a%'` fails; row 2:
    // `x + 1` overflows.
    let input = "{\"x\": 1, \"s\": 5}\n{\"x\": 9223372036854775807, \"s\": \"ab\"}\n";
    for sql in [
        "select x from it where x + 1 > 0 and s like 'a%'",
        "select x from it where x + 1 < 0 or s like 'a%'",
        "select x from it where not (x + 1 < 0 or s like 'a%')",
        "select count(*) as n from it where x + 1 > 0 and s like 'a%'",
        "select x, count(*) as n from it where x + 1 > 0 and s like 'a%' group by x",
    ] {
        assert_all_fail(input, sql, "error: Type Mismatch");
    }
}

/// `project` evaluates the SELECT list of one row in order before the next row, and a
/// predicate used as a value keeps its error (`evalExpr`, `.logic`). Neither a predicate
/// column of a later row nor a WHERE error of an even later row may win over an earlier
/// column's error on an earlier row (the differential test's seed 358 had this shape).
#[test]
fn select_list_errors_are_reported_for_the_first_failing_row() {
    // Row 1: `x / 2` of a string; row 2: `k >= -2` of a string; row 3 fails WHERE.
    let input = concat!(
        "{\"x\": \"7\", \"k\": 1, \"y\": 0}\n",
        "{\"x\": 1, \"k\": \"b\", \"y\": -8.5}\n",
        "{\"x\": 1, \"k\": \"b\", \"y\": null}\n",
    );
    for sql in [
        "select x / 2 as c0, k >= -2 as c1 from it",
        "select k >= -2 as c1, x / 2 as c0 from it",
        "select x / 2 as c0, null as c1, (k >= (-2)) as c2 from it where (y <= 1.0) or (k between 7 and 8)",
    ] {
        assert_all_fail(input, sql, "error: Invalid Arguments");
    }
}

/// `scanRows_prefix`: a scan with LIMIT never evaluates the rows after the ones that satisfy
/// it, so their errors are not reported. The fixed-format batch scan evaluated its pushed-down
/// WHERE, and the projection its SELECT list, over the whole batch, so the error of a later
/// row failed the query that the row pipeline answers.
#[test]
fn limit_satisfied_before_a_failing_row_reports_no_error() {
    // Two ELB lines: `sent_bytes` is 85, then 42355, and 42355 * 1000000000000000 overflows Int64.
    let lines: Vec<&str> = include_str!("../data/AWSELB.log").lines().take(2).collect();
    let input = format!("{}\n{}\n", lines[1], lines[0]);
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("input.log");
    std::fs::write(&path, &input).unwrap();
    let run = |sql: &str, threads: &str, stdin: bool| {
        let table = if stdin {
            "it:elb=stdin".to_string()
        } else {
            format!("it:elb={}", path.display())
        };
        Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query",
                "--output",
                "json",
                "--threads",
                threads,
                "--table",
                &table,
                sql,
            ])
            .stdin(if stdin {
                Stdio::from(std::fs::File::open(&path).unwrap())
            } else {
                Stdio::null()
            })
            .output()
            .unwrap()
    };
    for (sql, expected) in [
        (
            "select sent_bytes from it where sent_bytes * 1000000000000000 > 0 limit 1",
            "[{\"sent_bytes\":85}]",
        ),
        (
            "select sent_bytes * 1000000000000000 as b from it where sent_bytes > 0 limit 1",
            "[{\"b\":85000000000000000}]",
        ),
    ] {
        for (threads, stdin) in [("1", true), ("1", false), ("4", false)] {
            let output = run(sql, threads, stdin);
            assert!(
                output.status.success(),
                "`{sql}` (threads {threads}, stdin {stdin}): {}",
                String::from_utf8_lossy(&output.stderr)
            );
            assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), expected, "`{sql}`");
        }
        // Without the LIMIT, every pipeline reaches the second row and fails.
        let unlimited = sql.trim_end_matches(" limit 1");
        for (threads, stdin) in [("1", true), ("1", false), ("4", false)] {
            let output = run(unlimited, threads, stdin);
            assert!(!output.status.success(), "`{unlimited}` succeeded");
            assert!(String::from_utf8_lossy(&output.stderr).contains("64-bit integer range"));
        }
    }
}

/// Differential testing (`lean/Logq/MultiQuery.lean`) found that `BatchHashJoinOperator`
/// attached `left_bare_fallback` to `ColumnScope::Both` slots on `INNER JOIN` and residual
/// schemas, leaking `a.y` into qualified `b.y` whenever `y` was `MISSING` in `b`.
#[test]
fn inner_join_missing_right_column_does_not_leak_left_value() {
    let dir = tempfile::tempdir().unwrap();
    let fa = dir.path().join("a.jsonl");
    let fb = dir.path().join("b.jsonl");
    std::fs::write(&fa, "{\"k\": 2, \"y\": 0.5}\n{\"k\": 1, \"y\": 1.0}\n").unwrap();
    std::fs::write(&fb, "{\"k\": 2, \"x\": 7}\n{\"k\": 1, \"y\": 2.0}\n").unwrap();

    let run = |sql: &str, mode: &str| {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
        cmd.args(["query", "--output", "json"]);
        match mode {
            "row" => {
                cmd.args(["--threads", "1", "--table", "a:jsonl=stdin", "--table"]);
                cmd.arg(format!("b:jsonl={}", fb.display()));
                cmd.stdin(Stdio::from(std::fs::File::open(&fa).unwrap()));
            }
            "batch" => {
                cmd.args(["--threads", "1", "--table"]);
                cmd.arg(format!("a:jsonl={}", fa.display()));
                cmd.args(["--table", &format!("b:jsonl={}", fb.display())]);
                cmd.stdin(Stdio::null());
            }
            _ => {
                cmd.args(["--threads", "4", "--table"]);
                cmd.arg(format!("a:jsonl={}", fa.display()));
                cmd.args(["--table", &format!("b:jsonl={}", fb.display())]);
                cmd.stdin(Stdio::null());
            }
        }
        cmd.arg(sql);
        let out = cmd.output().unwrap();
        assert!(
            out.status.success(),
            "`{sql}` ({mode}): {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    };

    for (sql, expected) in [
        (
            "select a.k as ak, a.y as ay, b.y as by_val, b.y is missing as m from a inner join b on a.k = b.k order by ak asc",
            "[{\"ak\":1,\"ay\":1.0,\"by_val\":2.0,\"m\":false},{\"ak\":2,\"ay\":0.5,\"by_val\":null,\"m\":true}]",
        ),
        (
            "select b.k, max(b.y) as mx from a inner join b on a.k = b.k where not b.y < a.y group by b.k",
            "[{\"k\":1,\"mx\":2.0}]",
        ),
        (
            "select a.k as ak, b.y as by_val from a inner join b on a.k = b.k and not b.y < a.y",
            "[{\"ak\":1,\"by_val\":2.0}]",
        ),
    ] {
        for mode in ["row", "batch", "parallel"] {
            assert_eq!(run(sql, mode), expected, "`{sql}` on {mode}");
        }
    }
}

/// Differential testing (`lean/Logq/MultiQuery.lean`) found that `HashJoinStream` let a bare
/// JSON field on the right side (or its NULL-padded record) overwrite the left table's alias
/// scope when they shared the same name (e.g., `a RIGHT JOIN b` where table `a` has field `"b"`).
#[test]
fn join_left_alias_survives_colliding_right_field_name() {
    let dir = tempfile::tempdir().unwrap();
    let fa = dir.path().join("a.jsonl");
    let fb = dir.path().join("b.jsonl");
    std::fs::write(&fa, "{\"k\": 1, \"b\": false}\n").unwrap();
    std::fs::write(
        &fb,
        "{\"k\": 1, \"x\": 10, \"b\": true}\n{\"k\": 2, \"x\": 20, \"b\": false}\n",
    )
    .unwrap();

    for mode in ["row", "batch", "parallel"] {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
        cmd.args(["query", "--output", "json"]);
        match mode {
            "row" => {
                cmd.args(["--threads", "1", "--table", "a:jsonl=stdin", "--table"]);
                cmd.arg(format!("b:jsonl={}", fb.display()));
                cmd.stdin(Stdio::from(std::fs::File::open(&fa).unwrap()));
            }
            "batch" => {
                cmd.args(["--threads", "1", "--table"]);
                cmd.arg(format!("a:jsonl={}", fa.display()));
                cmd.args(["--table", &format!("b:jsonl={}", fb.display())]);
                cmd.stdin(Stdio::null());
            }
            _ => {
                cmd.args(["--threads", "4", "--table"]);
                cmd.arg(format!("a:jsonl={}", fa.display()));
                cmd.args(["--table", &format!("b:jsonl={}", fb.display())]);
                cmd.stdin(Stdio::null());
            }
        }
        cmd.arg("select a.k as ak, b.k as bk, b.x as bx, b.b as bb from a right join b on a.k = b.k order by bk asc");
        let out = cmd.output().unwrap();
        assert!(out.status.success(), "{mode}: {}", String::from_utf8_lossy(&out.stderr));
        assert_eq!(
            String::from_utf8_lossy(&out.stdout).trim(),
            "[{\"ak\":1,\"bk\":1,\"bx\":10,\"bb\":true},{\"ak\":null,\"bk\":2,\"bx\":20,\"bb\":false}]",
            "mode={mode}"
        );
    }
}

/// `Form.eval_fold`: constant folding preserves both successful results and left-hand evaluation
/// errors across row, batch, and parallel pushed-down fixed-format scans:
/// - `FALSE AND <overflow>` and `TRUE OR <overflow>` short-circuit to constant across every path.
/// - `<overflow> AND FALSE` and `<overflow> OR TRUE` evaluate the left operand first and report
///   the integer overflow identically across every path (matching `SELECT (<overflow> AND FALSE)`).
#[test]
fn the_pushed_down_where_folds_constants_like_the_row_filter() {
    // `sent_bytes` is 42355, then 85, and 42355 * 1000000000000000 overflows Int64.
    let lines: Vec<&str> = include_str!("../data/AWSELB.log").lines().take(2).collect();
    let input = format!("{}\n{}\n", lines[0], lines[1]);
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("input.log");
    std::fs::write(&path, &input).unwrap();
    let run = |sql: &str, threads: &str, stdin: bool| {
        let table = if stdin {
            "it:elb=stdin".to_string()
        } else {
            format!("it:elb={}", path.display())
        };
        Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query",
                "--output",
                "json",
                "--threads",
                threads,
                "--table",
                &table,
                sql,
            ])
            .stdin(if stdin {
                Stdio::from(std::fs::File::open(&path).unwrap())
            } else {
                Stdio::null()
            })
            .output()
            .unwrap()
    };
    for (sql, expected) in [
        (
            "select sent_bytes from it where 2 < 1 and sent_bytes * 1000000000000000 > 0",
            "[]",
        ),
        (
            "select count(*) as n from it where 2 < 1 and sent_bytes * 1000000000000000 > 0",
            "[{\"n\":0}]",
        ),
        (
            "select sent_bytes from it where 2 > 1 or sent_bytes * 1000000000000000 > 0",
            "[{\"sent_bytes\":42355},{\"sent_bytes\":85}]",
        ),
    ] {
        for (threads, stdin) in [("1", true), ("1", false), ("4", false)] {
            let output = run(sql, threads, stdin);
            assert!(
                output.status.success(),
                "`{sql}` (threads {threads}, stdin {stdin}): {}",
                String::from_utf8_lossy(&output.stderr)
            );
            assert_eq!(
                String::from_utf8_lossy(&output.stdout).trim(),
                expected,
                "`{sql}` (threads {threads}, stdin {stdin})"
            );
        }
    }
    for sql in [
        "select sent_bytes from it where sent_bytes * 1000000000000000 > 0 and 2 < 1",
        "select count(*) as n from it where sent_bytes * 1000000000000000 > 0 and 2 < 1",
        "select sent_bytes from it where sent_bytes * 1000000000000000 > 0 or 2 > 1",
    ] {
        for (threads, stdin) in [("1", true), ("1", false), ("4", false)] {
            let output = run(sql, threads, stdin);
            assert!(
                !output.status.success(),
                "`{sql}` (threads {threads}, stdin {stdin}) unexpectedly succeeded: {}",
                String::from_utf8_lossy(&output.stdout)
            );
            let err = String::from_utf8_lossy(&output.stderr);
            assert!(
                err.contains("64-bit integer range"),
                "`{sql}` (threads {threads}, stdin {stdin}) wrong error: {err}"
            );
        }
    }
}

/// One fixed-format line per field-value shape, for the tests below.
const ELB_GOOD: &str = "2019-06-07T18:45:31Z elb1 1.1.1.1:1 2.2.2.2:2 0 0 0 200 200 0 5 \"GET https://example.com/ HTTP/1.1\" \"agent\" c t";
const ELB_BAD_TIMESTAMP: &str =
    "BADTS elb1 1.1.1.1:1 2.2.2.2:2 0 0 0 200 200 0 7 \"GET https://example.com/ HTTP/1.1\" \"agent\" c t";
const ELB_BAD_BYTES: &str = "2019-06-07T18:45:31Z elb1 1.1.1.1:1 2.2.2.2:2 0 0 0 200 200 0 bad \"GET https://example.com/ HTTP/1.1\" \"agent\" c t";
const ELB_BIG_BYTES: &str = "2019-06-07T18:45:31Z elb1 1.1.1.1:1 2.2.2.2:2 0 0 0 200 200 0 42355 \"GET https://example.com/ HTTP/1.1\" \"agent\" c t";
const ELB_PLUS_BYTES: &str = "2019-06-07T18:45:31Z elb1 1.1.1.1:1 2.2.2.2:2 0 0 0 200 200 0 +7 \"GET https://example.com/ HTTP/1.1\" \"agent\" c t";
const ELB_HUGE_BYTES: &str = "2019-06-07T18:45:31Z elb1 1.1.1.1:1 2.2.2.2:2 0 0 0 200 200 0 9223372036854775808 \"GET https://example.com/ HTTP/1.1\" \"agent\" c t";
const ELB_INF_TIME: &str = "2019-06-07T18:45:31Z elb1 1.1.1.1:1 2.2.2.2:2 inf 0 0 200 200 0 7 \"GET https://example.com/ HTTP/1.1\" \"agent\" c t";

/// Run `sql` over the ELB file at `path`, read from stdin (the row reader) or as a file.
fn query_elb(path: &std::path::Path, sql: &str, threads: &str, stdin: bool) -> Output {
    let table = if stdin {
        "it:elb=stdin".to_string()
    } else {
        format!("it:elb={}", path.display())
    };
    Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--threads",
            threads,
            "--table",
            &table,
            sql,
        ])
        .stdin(if stdin {
            Stdio::from(std::fs::File::open(path).unwrap())
        } else {
            Stdio::null()
        })
        .output()
        .unwrap()
}

/// `failure` is the error every pipeline must fail with, or `None` for success; `written` is
/// the output before the error, or the whole answer.
fn assert_elb_pipelines_agree(
    path: &std::path::Path,
    sql: &str,
    failure: Option<&str>,
    written: &str,
    pipelines: &[(&str, bool)],
) {
    for &(threads, stdin) in pipelines {
        let output = query_elb(path, sql, threads, stdin);
        let stderr = String::from_utf8_lossy(&output.stderr);
        match failure {
            Some(message) => {
                assert!(
                    !output.status.success(),
                    "`{sql}` (threads {threads}, stdin {stdin}) unexpectedly succeeded"
                );
                assert!(
                    stderr.contains(message),
                    "`{sql}` (threads {threads}, stdin {stdin}): {stderr}"
                );
            }
            None => assert!(
                output.status.success(),
                "`{sql}` (threads {threads}, stdin {stdin}): {stderr}"
            ),
        }
        assert_eq!(
            String::from_utf8_lossy(&output.stdout).trim(),
            written,
            "`{sql}` (threads {threads}, stdin {stdin})"
        );
    }
}

/// The row reader fails a line whose typed field value does not parse, before any later line
/// is read, so the rows before it are written and a WHERE error on an earlier row wins. The
/// fixed-format batch scan read such values as NULL instead, so the same file answered
/// differently from a file and from stdin, and differently again depending on whether the
/// plan took the batch or the row pipeline. The scan now reports a `Reader Error` at the
/// first bad row of the fields it reads — the pushed-down WHERE's fields of every row and
/// the projected fields of the rows that pass it — parsing each token with the row reader's
/// rule for its type. A field the query never reads is still not parsed (the two-phase
/// scan's pruning), which `docs/verification.md` section 7 records.
#[test]
fn an_unparseable_fixed_format_field_is_a_reader_error_on_every_pipeline() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("input.log");
    const STAMP: &str = "{\"timestamp\":\"2019-06-07 18:45:31 +00:00\"";
    let cases: [(&[&str], &str, Option<&str>, String); 11] = [
        // A projected unparseable timestamp fails at its row, after the row before it.
        (
            &[ELB_GOOD, ELB_BAD_TIMESTAMP],
            "select timestamp, sent_bytes from it",
            Some("error: Reader Error"),
            format!("[{STAMP},\"sent_bytes\":5}}"),
        ),
        // A LIMIT satisfied before the bad row never reads it.
        (
            &[ELB_GOOD, ELB_BAD_TIMESTAMP],
            "select timestamp, sent_bytes from it limit 1",
            None,
            format!("[{STAMP},\"sent_bytes\":5}}]"),
        ),
        // An unparseable value in a pushed-down WHERE's field fails at its row.
        (
            &[ELB_GOOD, ELB_BAD_BYTES],
            "select elbname from it where sent_bytes > 0",
            Some("error: Reader Error"),
            "[{\"elbname\":\"elb1\"}".into(),
        ),
        // A WHERE error on an earlier row wins over a later row's parse error.
        (
            &[ELB_BIG_BYTES, ELB_BAD_BYTES],
            "select elbname from it where sent_bytes * 1000000000000000 > 0",
            Some("64-bit integer range"),
            "".into(),
        ),
        // A parse error on the first row is reported before any evaluation.
        (
            &[ELB_BAD_BYTES, ELB_GOOD],
            "select elbname from it where sent_bytes > 0",
            Some("error: Reader Error"),
            "".into(),
        ),
        // A projected field of a row that passes the pushed-down WHERE fails at its row.
        (
            &[ELB_GOOD, ELB_BAD_TIMESTAMP],
            "select timestamp from it where sent_bytes > 0",
            Some("error: Reader Error"),
            format!("[{STAMP}}}"),
        ),
        // That row comes before the row whose WHERE overflows, so its error wins.
        (
            &[ELB_GOOD, ELB_BAD_TIMESTAMP, ELB_BIG_BYTES],
            "select timestamp from it where sent_bytes * 1000000000000000 > 0",
            Some("error: Reader Error"),
            format!("[{STAMP}}}"),
        ),
        // The COUNT(*) scan path reports the same error instead of a count.
        (
            &[ELB_GOOD, ELB_BAD_BYTES],
            "select count(*) as n from it where sent_bytes > 0",
            Some("error: Reader Error"),
            "".into(),
        ),
        // The scan accepts exactly what the row reader accepts: `+7` is 7.
        (
            &[ELB_GOOD, ELB_PLUS_BYTES],
            "select sent_bytes from it",
            None,
            "[{\"sent_bytes\":5},{\"sent_bytes\":7}]".into(),
        ),
        // A byte count outside Int64 and a non-finite processing time are range errors, as
        // the numeric contract requires of every reader.
        (
            &[ELB_GOOD, ELB_HUGE_BYTES],
            "select sent_bytes from it",
            Some("error: Reader Error"),
            "[{\"sent_bytes\":5}".into(),
        ),
        (
            &[ELB_GOOD, ELB_INF_TIME],
            "select request_processing_time from it",
            Some("error: Reader Error"),
            "[{\"request_processing_time\":0.0}".into(),
        ),
    ];
    for (lines, sql, failure, written) in cases {
        std::fs::write(&path, lines.iter().map(|line| format!("{line}\n")).collect::<String>()).unwrap();
        assert_elb_pipelines_agree(
            &path,
            sql,
            failure,
            &written,
            &[("1", true), ("1", false), ("4", false)],
        );
    }
}

/// The same on the parallel scan, which reads plain files of at least 16 MiB through
/// per-worker windows: each
/// task's scan raises its first bad row's error after the rows before it, and the consumer
/// takes tasks in input order, so an earlier task's rows and errors come first and a LIMIT
/// they satisfy never sees a later task's error.
#[test]
fn an_unparseable_fixed_format_field_fails_the_parallel_scan_at_its_row() {
    // Filler rows send 85 bytes. Row 1,000 sends 777; row 2,000 sends 42355, which
    // overflows `sent_bytes * 1000000000000000`; 60% in, a row sending 777 has an unparseable
    // timestamp; 80% in, a row has an unparseable byte count.
    let filler = ELB_GOOD.replace(" 5 ", " 85 ");
    let rows = 17 * 1024 * 1024 / (filler.len() + 1) + 1;
    let mut lines = vec![filler.as_str(); rows];
    let matching = ELB_GOOD.replace(" 5 ", " 777 ");
    let bad_matching = ELB_BAD_TIMESTAMP.replace(" 7 ", " 777 ");
    lines[1_000] = &matching;
    lines[2_000] = ELB_BIG_BYTES;
    lines[rows * 6 / 10] = &bad_matching;
    lines[rows * 8 / 10] = ELB_BAD_BYTES;
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("input.log");
    std::fs::write(&path, lines.iter().map(|line| format!("{line}\n")).collect::<String>()).unwrap();
    assert!(std::fs::metadata(&path).unwrap().len() >= 16 * 1024 * 1024);
    let pipelines = [("1", true), ("1", false), ("4", false)];
    const STAMP: &str = "{\"timestamp\":\"2019-06-07 18:45:31 +00:00\"}";
    // The row reader fails on the bad timestamp; the scan, which does not read `timestamp`
    // here, on the bad byte count. Both are Reader Errors with no rows written.
    assert_elb_pipelines_agree(
        &path,
        "select count(*) as n from it where sent_bytes > 0",
        Some("error: Reader Error"),
        "",
        &pipelines,
    );
    // Row 2,000's overflow comes before either bad row.
    assert_elb_pipelines_agree(
        &path,
        "select count(*) as n from it where sent_bytes * 1000000000000000 > 0",
        Some("64-bit integer range"),
        "",
        &pipelines,
    );
    // Row 1,000 is written; the projected timestamp of the next matching row fails.
    assert_elb_pipelines_agree(
        &path,
        "select timestamp from it where sent_bytes = 777",
        Some("error: Reader Error"),
        &format!("[{STAMP}"),
        &pipelines,
    );
    assert_elb_pipelines_agree(
        &path,
        "select timestamp from it where sent_bytes = 777 limit 1",
        None,
        &format!("[{STAMP}]"),
        &pipelines,
    );
}

/// An ELB line whose bytes are not UTF-8, which no reader can read as a line.
const ELB_INVALID_UTF8: &[u8] =
    b"2019-06-07T18:45:31Z elb1 1.1.1.1:1 2.2.2.2:2 0 0 0 200 200 0 5 \"\xff\" \"agent\" c t";

fn write_lines(path: &std::path::Path, lines: &[&[u8]]) {
    let mut bytes = Vec::new();
    for line in lines {
        bytes.extend_from_slice(line);
        bytes.push(b'\n');
    }
    std::fs::write(path, bytes).unwrap();
}

/// A fixed-format line that fails to read (invalid UTF-8, or an I/O error) ends the row
/// reader's input after the rows before it. The batch scan raised the error as soon as it
/// met the line, dropping the complete lines already read into the same batch, so their rows
/// were not written and the later line's Reader Error won over an earlier row's error, as
/// for JSONL lines (`a_malformed_line_does_not_hide_an_earlier_rows_error`).
#[test]
fn a_fixed_format_line_that_fails_to_read_keeps_the_rows_before_it() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("input.log");
    let (good, big) = (ELB_GOOD.as_bytes(), ELB_BIG_BYTES.as_bytes());
    let cases: [(&[&[u8]], &str, &str, &str); 7] = [
        // The row before the unreadable line is written, with and without a pushed WHERE.
        (
            &[good, ELB_INVALID_UTF8],
            "select elbname from it",
            "error: Reader Error",
            "[{\"elbname\":\"elb1\"}",
        ),
        (
            &[good, ELB_INVALID_UTF8],
            "select elbname from it where sent_bytes > 0",
            "error: Reader Error",
            "[{\"elbname\":\"elb1\"}",
        ),
        // No row before it matches, or none comes before it: the error is still raised.
        (
            &[good, ELB_INVALID_UTF8],
            "select elbname from it where sent_bytes > 100",
            "error: Reader Error",
            "",
        ),
        (
            &[ELB_INVALID_UTF8, good],
            "select elbname from it",
            "error: Reader Error",
            "",
        ),
        // An earlier row's WHERE error wins, on the scan and on its COUNT(*) path.
        (
            &[big, ELB_INVALID_UTF8],
            "select elbname from it where sent_bytes * 1000000000000000 > 0",
            "64-bit integer range",
            "",
        ),
        (
            &[big, ELB_INVALID_UTF8],
            "select count(*) as n from it where sent_bytes * 1000000000000000 > 0",
            "64-bit integer range",
            "",
        ),
        (
            &[good, ELB_INVALID_UTF8],
            "select count(*) as n from it where sent_bytes > 0",
            "error: Reader Error",
            "",
        ),
    ];
    for (lines, sql, failure, written) in cases {
        write_lines(&path, lines);
        assert_elb_pipelines_agree(
            &path,
            sql,
            Some(failure),
            written,
            &[("1", true), ("1", false), ("4", false)],
        );
    }
}

/// The same on the parallel scan over a file of at least 16 MiB.
#[test]
fn a_fixed_format_line_that_fails_to_read_fails_the_parallel_scan_at_its_row() {
    // Filler rows send 85 bytes and row 1,000 sends 777. 70% in, a row sending 42355, which
    // overflows `sent_bytes * 1000000000000000`, comes right before a line that is not UTF-8.
    let filler = ELB_GOOD.replace(" 5 ", " 85 ");
    let rows = 17 * 1024 * 1024 / (filler.len() + 1) + 1;
    let matching = ELB_GOOD.replace(" 5 ", " 777 ");
    let mut lines = vec![filler.as_bytes(); rows];
    lines[1_000] = matching.as_bytes();
    lines[rows * 7 / 10 - 1] = ELB_BIG_BYTES.as_bytes();
    lines[rows * 7 / 10] = ELB_INVALID_UTF8;
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("input.log");
    write_lines(&path, &lines);
    assert!(std::fs::metadata(&path).unwrap().len() >= 16 * 1024 * 1024);
    let pipelines = [("1", true), ("1", false), ("4", false)];
    assert_elb_pipelines_agree(
        &path,
        "select count(*) as n from it where sent_bytes * 1000000000000000 > 0",
        Some("64-bit integer range"),
        "",
        &pipelines,
    );
    assert_elb_pipelines_agree(
        &path,
        "select elbname from it where sent_bytes = 777",
        Some("error: Reader Error"),
        "[{\"elbname\":\"elb1\"}",
        &pipelines,
    );
}

/// In a three-table join `s JOIN c ON s.k = c.k JOIN b ON c.y = b.y`, a field named `"s"` on `b`
/// must not overwrite `s`'s alias scope object in the row pipeline (`restore_left_scopes`).
#[test]
fn three_table_join_preserves_first_table_alias_when_third_table_collides() {
    let dir = tempfile::tempdir().unwrap();
    let s_path = dir.path().join("s.jsonl");
    let c_path = dir.path().join("c.jsonl");
    let b_path = dir.path().join("b.jsonl");
    std::fs::write(&s_path, "{\"k\":1,\"t\":\"from-s\"}\n").unwrap();
    std::fs::write(&c_path, "{\"k\":1,\"y\":10}\n").unwrap();
    std::fs::write(&b_path, "{\"y\":10,\"s\":\"shadow\",\"u\":\"from-b\"}\n").unwrap();

    for sql in [
        "select s.t as st, b.u as bu, b.s as bs from s inner join c on s.k = c.k inner join b on c.y = b.y",
        "select s.t as st, b.u as bu, b.s as bs from s inner join c on s.k = c.k left join b on c.y = b.y",
        "select s.t as st, b.u as bu from s inner join c on s.k = c.k left join b on c.y = b.y and b.y = 999",
    ] {
        let expected_row = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query",
                "--output",
                "json",
                "--table",
                "s:jsonl=stdin",
                "--table",
                &format!("c:jsonl={}", c_path.display()),
                "--table",
                &format!("b:jsonl={}", b_path.display()),
                sql,
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .and_then(|mut child| {
                child.stdin.take().unwrap().write_all(b"{\"k\":1,\"t\":\"from-s\"}\n")?;
                child.wait_with_output()
            })
            .unwrap();
        assert!(
            expected_row.status.success(),
            "row pipeline failed for `{sql}`: {}",
            String::from_utf8_lossy(&expected_row.stderr)
        );
        let row_stdout = String::from_utf8(expected_row.stdout).unwrap();
        assert!(
            row_stdout.contains(r#""st":"from-s""#),
            "row pipeline lost `s.t` for `{sql}`: {row_stdout}"
        );
        for threads in ["1", "4"] {
            let out = Command::new(env!("CARGO_BIN_EXE_logq"))
                .args([
                    "query",
                    "--output",
                    "json",
                    "--threads",
                    threads,
                    "--table",
                    &format!("s:jsonl={}", s_path.display()),
                    "--table",
                    &format!("c:jsonl={}", c_path.display()),
                    "--table",
                    &format!("b:jsonl={}", b_path.display()),
                    sql,
                ])
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "batch ({threads}t) failed for `{sql}`: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            assert_eq!(
                String::from_utf8(out.stdout).unwrap(),
                row_stdout,
                "row vs batch ({threads}t) mismatch for `{sql}`"
            );
        }
    }
}

/// A failing join build input must not emit an unclosed `[` in JSON output on any pipeline.
#[test]
fn failing_join_build_input_writes_no_partial_json_on_any_pipeline() {
    let dir = tempfile::tempdir().unwrap();
    let a_path = dir.path().join("a.jsonl");
    let b_path = dir.path().join("b.jsonl");
    std::fs::write(&a_path, "{\"k\":1}\n").unwrap();
    std::fs::write(&b_path, "{bad json\n").unwrap();
    let sql = "select a.k as k from a inner join b on a.k = b.k";

    let row_out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--table",
            "a:jsonl=stdin",
            "--table",
            &format!("b:jsonl={}", b_path.display()),
            sql,
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .and_then(|mut child| {
            child.stdin.take().unwrap().write_all(b"{\"k\":1}\n")?;
            child.wait_with_output()
        })
        .unwrap();
    assert!(!row_out.status.success());
    assert_eq!(
        String::from_utf8(row_out.stdout).unwrap(),
        "",
        "row pipeline emitted partial JSON before build failure"
    );

    for threads in ["1", "4"] {
        let out = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query",
                "--output",
                "json",
                "--threads",
                threads,
                "--table",
                &format!("a:jsonl={}", a_path.display()),
                "--table",
                &format!("b:jsonl={}", b_path.display()),
                sql,
            ])
            .output()
            .unwrap();
        assert!(!out.status.success());
        assert_eq!(String::from_utf8(out.stdout).unwrap(), "");
    }
}

/// `LIMIT 0` over a join must not read or build the right input (`Logq.runQuery_limit_zero`).
#[test]
fn limit_zero_over_join_does_not_evaluate_corrupt_build_input() {
    let dir = tempfile::tempdir().unwrap();
    let a_path = dir.path().join("a.jsonl");
    let b_path = dir.path().join("b.jsonl");
    std::fs::write(&a_path, "{bad left\n").unwrap();
    std::fs::write(&b_path, "{bad right\n").unwrap();
    let sql = "select a.k as k from a inner join b on a.k = b.k limit 0";

    let row_out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--table",
            "a:jsonl=stdin",
            "--table",
            &format!("b:jsonl={}", b_path.display()),
            sql,
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .and_then(|mut child| {
            child.stdin.take().unwrap().write_all(b"{bad left\n")?;
            child.wait_with_output()
        })
        .unwrap();
    assert!(
        row_out.status.success(),
        "row LIMIT 0 failed: {}",
        String::from_utf8_lossy(&row_out.stderr)
    );
    assert_eq!(String::from_utf8(row_out.stdout).unwrap().trim(), "[]");

    for threads in ["1", "4"] {
        let out = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query",
                "--output",
                "json",
                "--threads",
                threads,
                "--table",
                &format!("a:jsonl={}", a_path.display()),
                "--table",
                &format!("b:jsonl={}", b_path.display()),
                sql,
            ])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "batch ({threads}t) LIMIT 0 failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(String::from_utf8(out.stdout).unwrap().trim(), "[]");
    }
}

/// Helper: run a query over one JSONL table across row (stdin), batch (1t), and parallel (4t, 3 shards)
/// and assert that all three succeed and return the exact same JSON array (or match `expected`).
fn assert_jsonl_pipelines_match_expected(rows: &[&str], sql: &str, expected: serde_json::Value) {
    let dir = tempfile::tempdir().unwrap();
    let full = dir.path().join("all.jsonl");
    let body: String = rows.iter().map(|r| format!("{r}\n")).collect();
    std::fs::write(&full, &body).unwrap();
    let mut shard_paths = Vec::new();
    let chunk = rows.len().div_ceil(3).max(1);
    for (idx, part) in rows.chunks(chunk).enumerate() {
        let p = dir.path().join(format!("part-{idx}.jsonl"));
        std::fs::write(&p, part.iter().map(|r| format!("{r}\n")).collect::<String>()).unwrap();
        shard_paths.push(p.display().to_string());
    }
    if shard_paths.is_empty() {
        shard_paths.push(full.display().to_string());
    }

    // Row (stdin)
    let row_out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--threads",
            "1",
            "--table",
            "it:jsonl=stdin",
            sql,
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .and_then(|mut child| {
            child.stdin.take().unwrap().write_all(body.as_bytes())?;
            child.wait_with_output()
        })
        .unwrap();
    assert!(
        row_out.status.success(),
        "row failed for `{sql}`: {}",
        String::from_utf8_lossy(&row_out.stderr)
    );
    let row_json: serde_json::Value = serde_json::from_slice(&row_out.stdout).unwrap();
    assert_eq!(row_json, expected, "row mismatch for `{sql}`");

    // Batch (1t)
    let batch_out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--threads",
            "1",
            "--table",
            &format!("it:jsonl={}", full.display()),
            sql,
        ])
        .output()
        .unwrap();
    assert!(
        batch_out.status.success(),
        "batch (1t) failed for `{sql}`: {}",
        String::from_utf8_lossy(&batch_out.stderr)
    );
    let batch_json: serde_json::Value = serde_json::from_slice(&batch_out.stdout).unwrap();
    assert_eq!(batch_json, expected, "batch (1t) mismatch for `{sql}`");

    // Parallel (4t)
    let par_out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--threads",
            "4",
            "--table",
            &format!("it:jsonl={}", shard_paths.join(",")),
            sql,
        ])
        .output()
        .unwrap();
    assert!(
        par_out.status.success(),
        "parallel (4t) failed for `{sql}`: {}",
        String::from_utf8_lossy(&par_out.stderr)
    );
    let par_json: serde_json::Value = serde_json::from_slice(&par_out.stdout).unwrap();
    assert_eq!(par_json, expected, "parallel (4t) mismatch for `{sql}`");
}

#[test]
fn milestone2_sql_ergonomics_not_equal_order_default_offset_and_groupby() {
    let rows = [
        r#"{"k": "b", "x": 30, "offset": 3}"#,
        r#"{"k": "a", "x": 10, "offset": 1}"#,
        r#"{"k": "b", "x": 20, "offset": 2}"#,
        r#"{"k": "c", "x": 40, "offset": 4}"#,
        r#"{"k": "a", "x": null, "offset": 5}"#,
        r#"{"k": "a", "x": 10.0, "offset": 6}"#,
    ];

    // `<>` matches `!=` including Int/Float equality and NULL three-valued logic.
    assert_jsonl_pipelines_match_expected(
        &rows,
        "select x from it where x <> 10 order by x",
        serde_json::json!([{"x": 20}, {"x": 30}, {"x": 40}]),
    );

    // Optional ASC default in ORDER BY + mixed directions.
    assert_jsonl_pipelines_match_expected(
        &rows,
        "select k, offset from it order by k, offset desc",
        serde_json::json!([
            {"k": "a", "offset": 6},
            {"k": "a", "offset": 5},
            {"k": "a", "offset": 1},
            {"k": "b", "offset": 3},
            {"k": "b", "offset": 2},
            {"k": "c", "offset": 4},
        ]),
    );

    // LIMIT n OFFSET m, OFFSET m LIMIT n, standalone OFFSET m, OFFSET 0, OFFSET > len.
    let expected_slice = serde_json::json!([
        {"offset": 3},
        {"offset": 4},
    ]);
    assert_jsonl_pipelines_match_expected(
        &rows,
        "select offset from it order by offset limit 2 offset 2",
        expected_slice.clone(),
    );
    assert_jsonl_pipelines_match_expected(
        &rows,
        "select offset from it order by offset offset 2 limit 2",
        expected_slice,
    );
    assert_jsonl_pipelines_match_expected(
        &rows,
        "select offset from it order by offset offset 4",
        serde_json::json!([{"offset": 5}, {"offset": 6}]),
    );
    assert_jsonl_pipelines_match_expected(
        &rows,
        "select offset from it order by offset offset 0 limit 2",
        serde_json::json!([{"offset": 1}, {"offset": 2}]),
    );
    assert_jsonl_pipelines_match_expected(
        &rows,
        "select offset from it order by offset limit 5 offset 100",
        serde_json::json!([]),
    );

    // SELECT * with ORDER BY + LIMIT + OFFSET and standalone OFFSET (exercises star_scan).
    assert_jsonl_pipelines_match_expected(
        &rows,
        "select * from it order by offset limit 2 offset 3",
        serde_json::json!([
            {"k": "c", "x": 40, "offset": 4},
            {"k": "a", "x": null, "offset": 5},
        ]),
    );
    assert_jsonl_pipelines_match_expected(
        &rows,
        "select * from it order by offset offset 4",
        serde_json::json!([
            {"k": "a", "x": null, "offset": 5},
            {"k": "a", "x": 10.0, "offset": 6},
        ]),
    );

    // No-aggregate GROUP BY (deduplicates keys in first-occurrence order; empty input -> []).
    assert_jsonl_pipelines_match_expected(
        &rows,
        "select k from it group by k order by k",
        serde_json::json!([{"k": "a"}, {"k": "b"}, {"k": "c"}]),
    );
    assert_jsonl_pipelines_match_expected(
        &rows,
        "select k from it where x <> 10 group by k order by k desc limit 1 offset 1",
        serde_json::json!([{"k": "b"}]),
    );
    assert_jsonl_pipelines_match_expected(&[], "select k from it group by k", serde_json::json!([]));
}

/// Demand-driven `LIMIT k OFFSET m` without ORDER BY stops reading after row `m + k`,
/// and `LIMIT 0 OFFSET m` reads nothing at all (`Logq.scanRows_offset_prefix`).
#[test]
fn limit_offset_is_demand_driven_and_limit_zero_offset_reads_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("corrupt_tail.jsonl");
    let data = "{\"x\": 1}\n{\"x\": 2}\n{\"x\": 3}\n{\"x\": 4}\n{bad json\n";
    std::fs::write(&path, data).unwrap();

    // LIMIT 2 OFFSET 2 reads rows 1..=4, returns [3, 4], and never reads corrupt row 5.
    for (label, table_arg, use_stdin) in [
        ("row", "it:jsonl=stdin".to_string(), true),
        ("batch-1t", format!("it:jsonl={}", path.display()), false),
    ] {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
        cmd.args([
            "query",
            "--output",
            "json",
            "--threads",
            "1",
            "--table",
            &table_arg,
            "select x from it limit 2 offset 2",
        ]);
        let out = if use_stdin {
            cmd.stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .and_then(|mut child| {
                    child.stdin.take().unwrap().write_all(data.as_bytes())?;
                    child.wait_with_output()
                })
                .unwrap()
        } else {
            cmd.output().unwrap()
        };
        assert!(
            out.status.success(),
            "{label} LIMIT 2 OFFSET 2 failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let actual: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(actual, serde_json::json!([{"x": 3}, {"x": 4}]), "{label}");
    }

    // LIMIT 0 OFFSET 10 must not read row 1 even when row 1 is corrupt.
    let bad_first = dir.path().join("bad_first.jsonl");
    std::fs::write(&bad_first, "{bad first\n").unwrap();
    for threads in ["1", "4"] {
        let out = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query",
                "--output",
                "json",
                "--threads",
                threads,
                "--table",
                &format!("it:jsonl={}", bad_first.display()),
                "select x from it order by x limit 0 offset 10",
            ])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "LIMIT 0 OFFSET 10 ({threads}t) failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(String::from_utf8(out.stdout).unwrap().trim(), "[]");
    }
}

#[test]
fn milestone3_group_by_expressions_and_select_aliases() {
    let rows = [
        r#"{"status": 200, "method": "GET", "ts": 0, "user": "u1"}"#,
        r#"{"status": 204, "method": "get", "ts": 60, "user": "u2"}"#,
        r#"{"status": 404, "method": "POST", "ts": 310, "user": "u1"}"#,
        r#"{"status": 500, "method": "post", "ts": 320, "user": "u3"}"#,
        r#"{"status": 503, "method": "GET", "ts": 330, "user": null}"#,
        r#"{"method": "GET", "ts": 340}"#,
    ];

    // Expression repeated in GROUP BY with SELECT alias (`status / 100 AS cls`).
    assert_jsonl_pipelines_match_expected(
        &rows,
        "select status / 100 as cls, count(*) as n from it group by status / 100 order by cls",
        serde_json::json!([
            {"cls": 2, "n": 2},
            {"cls": 4, "n": 1},
            {"cls": 5, "n": 2},
            {"cls": null, "n": 1},
        ]),
    );

    // GROUP BY referencing a SELECT alias for a CASE expression + HAVING.
    assert_jsonl_pipelines_match_expected(
        &rows,
        "select case when status >= 500 then '5xx' when status >= 400 then '4xx' else 'other' end as cls, count(*) as n from it group by cls having n >= 2 order by cls",
        serde_json::json!([
            {"cls": "5xx", "n": 2},
            {"cls": "other", "n": 3},
        ]),
    );

    // GROUP BY function expression (`lower(method)`) without alias or with SELECT alias.
    assert_jsonl_pipelines_match_expected(
        &rows,
        "select lower(method) as m, count(*) as n from it group by m order by m",
        serde_json::json!([
            {"m": "get", "n": 4},
            {"m": "post", "n": 2},
        ]),
    );
    assert_jsonl_pipelines_match_expected(
        &rows,
        "select lower(method), count(*) as n from it group by lower(method) order by _1",
        serde_json::json!([
            {"_1": "get", "n": 4},
            {"_1": "post", "n": 2},
        ]),
    );

    // GROUP BY desugared COALESCE expression in both SELECT and GROUP BY.
    assert_jsonl_pipelines_match_expected(
        &rows,
        "select coalesce(user, 'anon') as u, count(*) as n from it group by coalesce(user, 'anon') order by u",
        serde_json::json!([
            {"u": "anon", "n": 2},
            {"u": "u1", "n": 2},
            {"u": "u2", "n": 1},
            {"u": "u3", "n": 1},
        ]),
    );

    // Bug 3 regression: `SELECT time_bucket(...) AS t, COUNT(*) FROM it GROUP BY t` returns real buckets, NOT null!
    assert_jsonl_pipelines_match_expected(
        &rows,
        "select time_bucket('5m', from_unixtime(ts)) as t, count(*) as n from it group by t order by t",
        serde_json::json!([
            {"t": "1970-01-01 00:00:00 +00:00", "n": 2},
            {"t": "1970-01-01 00:05:00 +00:00", "n": 4},
        ]),
    );
}

#[test]
fn milestone3_distinct_aggregates_semantics_and_memory() {
    // Unified numeric equality (1 == 1.0, 0 == -0.0 == 0.0), 2^53 vs 2^53+1 precision, NULL/MISSING skipped.
    let rows = [
        r#"{"g": "num", "x": 1, "s": "a"}"#,
        r#"{"g": "num", "x": 1.0, "s": "a"}"#,
        r#"{"g": "num", "x": 0, "s": "b"}"#,
        r#"{"g": "num", "x": -0.0, "s": "b"}"#,
        r#"{"g": "num", "x": 2, "s": null}"#,
        r#"{"g": "num", "x": null}"#,
        r#"{"g": "num"}"#,
        r#"{"g": "big", "x": 9007199254740992, "s": "x"}"#,
        r#"{"g": "big", "x": 9007199254740993, "s": "y"}"#,
        r#"{"g": "big", "x": 9007199254740992.0, "s": "x"}"#,
        r#"{"g": "empty", "x": null, "s": null}"#,
        r#"{"g": "empty"}"#,
    ];

    assert_jsonl_pipelines_match_expected(
        &rows,
        "select g, count(distinct x) as cdx, sum(distinct x) as sdx, avg(distinct x) as adx, count(distinct s) as cds from it group by g order by g",
        serde_json::json!([
            {"g": "big", "cdx": 2, "sdx": 18014398509481985_i64, "adx": 9007199254740992.0, "cds": 2},
            {"g": "empty", "cdx": 0, "sdx": null, "adx": null, "cds": 0},
            {"g": "num", "cdx": 3, "sdx": 3, "adx": 1.0, "cds": 2},
        ]),
    );

    // Exact i128 cancellation in SUM(DISTINCT): duplicate i64::MAX deduplicated, then cancels with -1.
    let cancel_rows = [
        r#"{"x": 9223372036854775807}"#,
        r#"{"x": 9223372036854775807}"#,
        r#"{"x": -1}"#,
    ];
    assert_jsonl_pipelines_match_expected(
        &cancel_rows,
        "select count(distinct x) as c, sum(distinct x) as s from it",
        serde_json::json!([{"c": 2, "s": 9223372036854775806_i64}]),
    );

    // HAVING COUNT(DISTINCT x) > 1 + ORDER BY COUNT(DISTINCT x) DESC LIMIT 1 + expressions inside DISTINCT.
    assert_jsonl_pipelines_match_expected(
        &rows,
        "select g, count(distinct x + 1) as c from it group by g having count(distinct x + 1) > 1 order by c desc limit 1",
        serde_json::json!([{"g": "num", "c": 3}]),
    );

    // Empty table global DISTINCT aggregates.
    assert_jsonl_pipelines_match_expected(
        &[],
        "select count(distinct x) as c, sum(distinct x) as s, avg(distinct x) as a from it",
        serde_json::json!([{"c": 0, "s": null, "a": null}]),
    );

    // Verify `--max-memory` rejects unbounded COUNT(DISTINCT) cardinality on both row and batch.
    let dir = tempfile::tempdir().unwrap();
    let big = dir.path().join("many.jsonl");
    let mut body = String::new();
    for i in 0..4_000 {
        body.push_str(&format!("{{\"u\":\"user-value-padding-{i:06}\"}}\n"));
    }
    std::fs::write(&big, &body).unwrap();
    for (label, table_arg, use_stdin) in [
        ("row", "it:jsonl=stdin".to_string(), true),
        ("batch", format!("it:jsonl={}", big.display()), false),
    ] {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
        cmd.args([
            "query",
            "--output",
            "json",
            "--threads",
            "1",
            "--max-memory",
            "32KB",
            "--table",
            &table_arg,
            "select count(distinct u) as c from it",
        ]);
        let out = if use_stdin {
            cmd.stdin(Stdio::from(std::fs::File::open(&big).unwrap()))
                .output()
                .unwrap()
        } else {
            cmd.output().unwrap()
        };
        assert!(!out.status.success(), "{label} should exceed --max-memory");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.to_ascii_lowercase().contains("memory"),
            "{label} expected memory error, got: {stderr}"
        );
    }

    // Invalid DISTINCT forms are rejected cleanly.
    for bad_sql in [
        "select count(distinct *) from it",
        "select sum(distinct *) from it",
        "select count(distinct x, s) from it",
        "select upper(distinct s) from it",
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args(["query", "--table", &format!("it:jsonl={}", big.display()), bad_sql])
            .output()
            .unwrap();
        assert!(!out.status.success(), "`{bad_sql}` should fail");
    }
}

/// Run a two-table JSONL query (`a`, `b`) on row (a=stdin), batch (1t), and parallel (4t, 3 shards
/// each) and assert every pipeline matches `expected`.
fn assert_two_table_pipelines_match_expected(rows_a: &[&str], rows_b: &[&str], sql: &str, expected: serde_json::Value) {
    let dir = tempfile::tempdir().unwrap();
    let write_table = |name: &str, rows: &[&str]| -> (std::path::PathBuf, Vec<String>, String) {
        let mut full_body = String::new();
        for row in rows {
            full_body.push_str(row);
            full_body.push('\n');
        }
        let full = dir.path().join(format!("{name}.jsonl"));
        std::fs::write(&full, &full_body).unwrap();
        let mut shard_paths = Vec::new();
        let chunk_size = rows.len().div_ceil(3).max(1);
        for shard_idx in 0..3 {
            let start = (shard_idx * chunk_size).min(rows.len());
            let end = ((shard_idx + 1) * chunk_size).min(rows.len());
            let mut shard_body = String::new();
            for row in &rows[start..end] {
                shard_body.push_str(row);
                shard_body.push('\n');
            }
            let shard = dir.path().join(format!("{name}-{shard_idx}.jsonl"));
            std::fs::write(&shard, &shard_body).unwrap();
            shard_paths.push(shard.display().to_string());
        }
        (full, shard_paths, full_body)
    };
    let (full_a, shards_a, _) = write_table("a", rows_a);
    let (full_b, shards_b, _) = write_table("b", rows_b);

    // Row (a=stdin, b=file)
    let row_out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--threads",
            "1",
            "--table",
            "a:jsonl=stdin",
            "--table",
            &format!("b:jsonl={}", full_b.display()),
            sql,
        ])
        .stdin(Stdio::from(std::fs::File::open(&full_a).unwrap()))
        .output()
        .unwrap();
    assert!(
        row_out.status.success(),
        "row failed for `{sql}`: {}",
        String::from_utf8_lossy(&row_out.stderr)
    );
    let row_json: serde_json::Value = serde_json::from_slice(&row_out.stdout).unwrap();
    assert_eq!(row_json, expected, "row mismatch for `{sql}`");

    // Batch (1t)
    let batch_out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--threads",
            "1",
            "--table",
            &format!("a:jsonl={}", full_a.display()),
            "--table",
            &format!("b:jsonl={}", full_b.display()),
            sql,
        ])
        .output()
        .unwrap();
    assert!(
        batch_out.status.success(),
        "batch (1t) failed for `{sql}`: {}",
        String::from_utf8_lossy(&batch_out.stderr)
    );
    let batch_json: serde_json::Value = serde_json::from_slice(&batch_out.stdout).unwrap();
    assert_eq!(batch_json, expected, "batch (1t) mismatch for `{sql}`");

    // Parallel (4t)
    let par_out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--threads",
            "4",
            "--table",
            &format!("a:jsonl={}", shards_a.join(",")),
            "--table",
            &format!("b:jsonl={}", shards_b.join(",")),
            sql,
        ])
        .output()
        .unwrap();
    assert!(
        par_out.status.success(),
        "parallel (4t) failed for `{sql}`: {}",
        String::from_utf8_lossy(&par_out.stderr)
    );
    let par_json: serde_json::Value = serde_json::from_slice(&par_out.stdout).unwrap();
    assert_eq!(par_json, expected, "parallel (4t) mismatch for `{sql}`");
}

#[test]
fn milestone4_with_ctes_across_pipelines_joins_setops_and_elb() {
    let rows_a = [
        r#"{"k": "a", "x": 10}"#,
        r#"{"k": "a", "x": 20}"#,
        r#"{"k": "b", "x": 5}"#,
        r#"{"k": "c", "x": 30}"#,
    ];
    let rows_b = [
        r#"{"k": "a", "w": 100}"#,
        r#"{"k": "c", "w": 300}"#,
        r#"{"k": "d", "w": 400}"#,
    ];

    // Single CTE with filter + GROUP BY in outer query.
    assert_two_table_pipelines_match_expected(
        &rows_a,
        &rows_b,
        "WITH big AS (SELECT k, x FROM a WHERE x >= 10) SELECT k, SUM(x) AS total FROM big GROUP BY k ORDER BY k",
        serde_json::json!([{"k": "a", "total": 30}, {"k": "c", "total": 30}]),
    );

    // Chained CTEs (b references a) + CTE shadowing base table `a`.
    assert_two_table_pipelines_match_expected(
        &rows_a,
        &rows_b,
        "WITH a AS (SELECT k, x FROM a WHERE x > 5), agg AS (SELECT k, COUNT(*) AS cnt FROM a GROUP BY k) SELECT k, cnt FROM agg ORDER BY k",
        serde_json::json!([{"k": "a", "cnt": 2}, {"k": "c", "cnt": 1}]),
    );

    // SELECT * inside CTE + SELECT * over CTE.
    assert_two_table_pipelines_match_expected(
        &rows_a,
        &rows_b,
        "WITH filtered AS (SELECT * FROM a WHERE x >= 20), projected AS (SELECT k, x + 1 AS y FROM filtered) SELECT * FROM projected ORDER BY k",
        serde_json::json!([{"k": "a", "y": 21}, {"k": "c", "y": 31}]),
    );

    // CTEs participating in JOIN (including aggregated CTE joined with filtered CTE).
    assert_two_table_pipelines_match_expected(
        &rows_a,
        &rows_b,
        "WITH totals AS (SELECT k, SUM(x) AS sx FROM a GROUP BY k), weights AS (SELECT k, w FROM b WHERE w >= 100) SELECT t.k, t.sx, w.w FROM totals AS t JOIN weights AS w ON t.k = w.k ORDER BY t.k",
        serde_json::json!([
            {"k": "a", "sx": 30, "w": 100},
            {"k": "c", "sx": 30, "w": 300},
        ]),
    );

    // CTEs inside set operations (UNION / EXCEPT / EXCEPT ALL).
    assert_two_table_pipelines_match_expected(
        &rows_a,
        &rows_b,
        "WITH ca AS (SELECT k FROM a WHERE x >= 10), cb AS (SELECT k FROM b WHERE w >= 300) SELECT k FROM ca EXCEPT SELECT k FROM cb",
        serde_json::json!([{"k": "a"}]),
    );
    assert_two_table_pipelines_match_expected(
        &rows_a,
        &rows_b,
        "WITH ca AS (SELECT k FROM a WHERE x >= 10), cb AS (SELECT k FROM b WHERE w >= 300) SELECT k FROM ca EXCEPT ALL SELECT k FROM cb",
        serde_json::json!([{"k": "a"}, {"k": "a"}]),
    );
    assert_two_table_pipelines_match_expected(
        &rows_a,
        &rows_b,
        "WITH ca AS (SELECT k FROM a WHERE x >= 20), cb AS (SELECT k FROM b WHERE w >= 300) SELECT k FROM ca UNION SELECT k FROM cb",
        serde_json::json!([{"k": "a"}, {"k": "c"}, {"k": "d"}]),
    );

    // Verify `explain` reports `Execution pipeline: batch` for CTE queries and CTE joins.
    let dir = tempfile::tempdir().unwrap();
    let pa = dir.path().join("a.jsonl");
    let pb = dir.path().join("b.jsonl");
    std::fs::write(&pa, rows_a.join("\n") + "\n").unwrap();
    std::fs::write(&pb, rows_b.join("\n") + "\n").unwrap();
    for sql in [
        "WITH big AS (SELECT k, x FROM a WHERE x >= 10) SELECT k, SUM(x) AS total FROM big GROUP BY k",
        "WITH c AS (SELECT * FROM a WHERE x >= 10) SELECT k FROM c",
        "WITH totals AS (SELECT k, SUM(x) AS sx FROM a GROUP BY k), weights AS (SELECT k, w FROM b) SELECT t.k, t.sx, w.w FROM totals AS t JOIN weights AS w ON t.k = w.k",
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "explain",
                "--table",
                &format!("a:jsonl={}", pa.display()),
                "--table",
                &format!("b:jsonl={}", pb.display()),
                sql,
            ])
            .output()
            .unwrap();
        assert!(out.status.success(), "explain failed for `{sql}`");
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            stdout.contains("Execution pipeline: batch"),
            "expected batch pipeline for `{sql}`, got:\n{stdout}"
        );
    }

    // Duplicate CTE name in the same WITH clause is rejected cleanly.
    let dup = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--table",
            &format!("a:jsonl={}", pa.display()),
            "WITH c AS (SELECT k FROM a), c AS (SELECT x FROM a) SELECT * FROM c",
        ])
        .output()
        .unwrap();
    assert!(!dup.status.success(), "duplicate CTE name should be rejected");

    // CTE over fixed-format ELB logs: renaming an ELB column to another ELB column name
    // must NOT touch the unreferenced raw column.
    let elb = dir.path().join("sample.elb");
    std::fs::write(
        &elb,
        "2019-06-07T18:45:33.559871Z my-elb 1.2.3.4:1234 5.6.7.8:80 0.001 0.002 0.003 200 200 100 500 \"GET http://example.com:80/ HTTP/1.1\" \"curl/7.64\" - -\n",
    )
    .unwrap();
    let elb_out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--table",
            &format!("it:elb={}", elb.display()),
            "WITH codes AS (SELECT elb_status_code AS code, sent_bytes FROM it) SELECT code, SUM(sent_bytes) AS total FROM codes GROUP BY code",
        ])
        .output()
        .unwrap();
    assert!(
        elb_out.status.success(),
        "ELB CTE failed: {}",
        String::from_utf8_lossy(&elb_out.stderr)
    );
    let elb_json: serde_json::Value = serde_json::from_slice(&elb_out.stdout).unwrap();
    assert_eq!(elb_json, serde_json::json!([{"code": "200", "total": 500}]));
}

#[test]
fn milestone4_in_subquery_and_exists_verified_three_valued_logic_and_batch() {
    let rows_a = [
        r#"{"id": 1, "k": 1, "s": "alpha"}"#,
        r#"{"id": 2, "k": 2, "s": "beta"}"#,
        r#"{"id": 3, "k": 3, "s": "gamma"}"#,
        r#"{"id": 4, "k": null, "s": null}"#,
        r#"{"id": 5}"#,
        r#"{"id": 6, "k": 9007199254740993, "s": "big"}"#,
    ];
    let rows_b_no_null = [
        r#"{"k": 1.0, "s": "alpha"}"#,
        r#"{"k": 9007199254740992, "s": "gamma"}"#,
    ];
    let rows_b_with_null = [r#"{"k": 2, "s": "beta"}"#, r#"{"k": null}"#];

    // IN (SELECT ...) with unified Int64/Float64 (`1` matches `1.0`) and exact 2^53+1 != 2^53.
    assert_two_table_pipelines_match_expected(
        &rows_a,
        &rows_b_no_null,
        "SELECT id FROM a WHERE k IN (SELECT k FROM b) ORDER BY id",
        serde_json::json!([{"id": 1}]),
    );

    // NOT IN (SELECT ...) without NULL in subquery excludes NULL/MISSING outer rows and matching rows.
    assert_two_table_pipelines_match_expected(
        &rows_a,
        &rows_b_no_null,
        "SELECT id FROM a WHERE k NOT IN (SELECT k FROM b) ORDER BY id",
        serde_json::json!([{"id": 2}, {"id": 3}, {"id": 6}]),
    );

    // CRITICAL SQL 3VL (`Join.antiJoin_naive_null_counterexample`):
    // With NULL/MISSING in subquery, `IN` still returns matches (`id=2`),
    // while `NOT IN` returns NO rows (every non-match is UNKNOWN, never TRUE).
    assert_two_table_pipelines_match_expected(
        &rows_a,
        &rows_b_with_null,
        "SELECT id FROM a WHERE k IN (SELECT k FROM b) ORDER BY id",
        serde_json::json!([{"id": 2}]),
    );
    assert_two_table_pipelines_match_expected(
        &rows_a,
        &rows_b_with_null,
        "SELECT id FROM a WHERE k NOT IN (SELECT k FROM b) ORDER BY id",
        serde_json::json!([]),
    );

    // CRITICAL SQL 3VL for empty subquery:
    // `NULL IN ()` -> FALSE (0 rows), `NULL NOT IN ()` -> TRUE (ALL rows, including id 4 & 5!).
    assert_two_table_pipelines_match_expected(
        &rows_a,
        &rows_b_no_null,
        "SELECT id FROM a WHERE k IN (SELECT k FROM b WHERE k = -999) ORDER BY id",
        serde_json::json!([]),
    );
    assert_two_table_pipelines_match_expected(
        &rows_a,
        &rows_b_no_null,
        "SELECT id FROM a WHERE k NOT IN (SELECT k FROM b WHERE k = -999) ORDER BY id",
        serde_json::json!([
            {"id": 1},
            {"id": 2},
            {"id": 3},
            {"id": 4},
            {"id": 5},
            {"id": 6},
        ]),
    );

    // String IN/NOT IN, computed probe expression, CASE WHEN + SELECT projection, and CTE inside IN.
    assert_two_table_pipelines_match_expected(
        &rows_a,
        &rows_b_no_null,
        "SELECT id, CASE WHEN s IN (SELECT s FROM b) THEN 1 ELSE 0 END AS hit FROM a WHERE id <= 4 ORDER BY id",
        serde_json::json!([
            {"id": 1, "hit": 1},
            {"id": 2, "hit": 0},
            {"id": 3, "hit": 1},
            {"id": 4, "hit": 0},
        ]),
    );
    assert_two_table_pipelines_match_expected(
        &rows_a,
        &rows_b_no_null,
        "WITH targets AS (SELECT k FROM b WHERE k < 10) SELECT id FROM a WHERE k - 1 IN (SELECT k FROM targets) ORDER BY id",
        serde_json::json!([{"id": 2}]),
    );

    // EXISTS and NOT EXISTS (non-empty and empty).
    assert_two_table_pipelines_match_expected(
        &rows_a,
        &rows_b_no_null,
        "SELECT id FROM a WHERE EXISTS (SELECT k FROM b WHERE k = 1.0) AND id <= 2 ORDER BY id",
        serde_json::json!([{"id": 1}, {"id": 2}]),
    );
    assert_two_table_pipelines_match_expected(
        &rows_a,
        &rows_b_no_null,
        "SELECT id FROM a WHERE NOT EXISTS (SELECT k FROM b WHERE k = -999) AND id <= 2 ORDER BY id",
        serde_json::json!([{"id": 1}, {"id": 2}]),
    );
    assert_two_table_pipelines_match_expected(
        &rows_a,
        &rows_b_no_null,
        "SELECT id FROM a WHERE NOT EXISTS (SELECT k FROM b) ORDER BY id",
        serde_json::json!([]),
    );

    let dir = tempfile::tempdir().unwrap();
    let pa = dir.path().join("a.jsonl");
    let pb = dir.path().join("b.jsonl");
    let empty = dir.path().join("empty.jsonl");
    let corrupt_row2 = dir.path().join("corrupt2.jsonl");
    let corrupt_all = dir.path().join("corrupt_all.jsonl");
    std::fs::write(&pa, rows_a.join("\n") + "\n").unwrap();
    std::fs::write(&pb, rows_b_no_null.join("\n") + "\n").unwrap();
    std::fs::write(&empty, "").unwrap();
    std::fs::write(&corrupt_row2, "{\"k\": 1}\n{bad json\n").unwrap();
    std::fs::write(&corrupt_all, "{bad json\n").unwrap();

    // `EXISTS` short-circuits via `LIMIT 1` (`Join.exists_eq_limit_one`), never reading corrupt row 2!
    let exists_sc = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--table",
            &format!("a:jsonl={}", pa.display()),
            "--table",
            &format!("b:jsonl={}", corrupt_row2.display()),
            "SELECT id FROM a WHERE EXISTS (SELECT k FROM b) AND id = 1",
        ])
        .output()
        .unwrap();
    assert!(
        exists_sc.status.success(),
        "EXISTS should short-circuit on row 1, got: {}",
        String::from_utf8_lossy(&exists_sc.stderr)
    );
    let exists_json: serde_json::Value = serde_json::from_slice(&exists_sc.stdout).unwrap();
    assert_eq!(exists_json, serde_json::json!([{"id": 1}]));

    // `LIMIT 0` short-circuits before evaluating corrupt IN / EXISTS subqueries.
    for sql in [
        "SELECT id FROM a WHERE k IN (SELECT k FROM b) LIMIT 0",
        "SELECT id FROM a WHERE EXISTS (SELECT k FROM b) LIMIT 0",
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query",
                "--output",
                "json",
                "--table",
                &format!("a:jsonl={}", pa.display()),
                "--table",
                &format!("b:jsonl={}", corrupt_all.display()),
                sql,
            ])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "`{sql}` should short-circuit before reading corrupt subquery: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let json: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(json, serde_json::json!([]));
    }

    // Multi-column IN subquery rejected cleanly on both non-empty and empty tables, row and batch.
    for (label, tbl_b) in [("non-empty", &pb), ("empty", &empty)] {
        let out = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query",
                "--output",
                "json",
                "--table",
                &format!("a:jsonl={}", pa.display()),
                "--table",
                &format!("b:jsonl={}", tbl_b.display()),
                "SELECT id FROM a WHERE k IN (SELECT k, s FROM b)",
            ])
            .output()
            .unwrap();
        assert!(!out.status.success(), "multi-column IN ({label}) should fail");
    }

    // `--max-memory` rejects unbounded IN (SELECT ...) build set on both row and batch.
    let big_sub = dir.path().join("big_sub.jsonl");
    let mut big_body = String::new();
    for i in 0..4_000 {
        big_body.push_str(&format!("{{\"s\":\"semi-join-padding-{i:06}\"}}\n"));
    }
    std::fs::write(&big_sub, &big_body).unwrap();
    for (label, table_a, use_stdin) in [
        ("row", "a:jsonl=stdin".to_string(), true),
        ("batch", format!("a:jsonl={}", pa.display()), false),
    ] {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
        cmd.args([
            "query",
            "--output",
            "json",
            "--threads",
            "1",
            "--max-memory",
            "32KB",
            "--table",
            &table_a,
            "--table",
            &format!("b:jsonl={}", big_sub.display()),
            "SELECT id FROM a WHERE s IN (SELECT s FROM b)",
        ]);
        let out = if use_stdin {
            cmd.stdin(Stdio::from(std::fs::File::open(&pa).unwrap()))
                .output()
                .unwrap()
        } else {
            cmd.output().unwrap()
        };
        assert!(!out.status.success(), "{label} IN subquery should exceed --max-memory");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.to_ascii_lowercase().contains("memory"),
            "{label} expected memory error, got: {stderr}"
        );
    }

    // `explain` confirms batch pipeline for IN, NOT IN, and EXISTS!
    for sql in [
        "SELECT id FROM a WHERE k IN (SELECT k FROM b)",
        "SELECT id FROM a WHERE k NOT IN (SELECT k FROM b)",
        "SELECT id FROM a WHERE EXISTS (SELECT k FROM b)",
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "explain",
                "--table",
                &format!("a:jsonl={}", pa.display()),
                "--table",
                &format!("b:jsonl={}", pb.display()),
                sql,
            ])
            .output()
            .unwrap();
        assert!(out.status.success(), "explain failed for `{sql}`");
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            stdout.contains("Execution pipeline: batch"),
            "expected batch pipeline for `{sql}`, got:\n{stdout}"
        );
    }
}

/// Finding 19 (`Join.scopedJoin_preserves_left_alias`, `Join.chainedHashJoin_eq_chainedJoinSpec`):
/// In 3-table chained joins where an outer join leaves an alias unmatched (`a LEFT JOIN b` or
/// `a RIGHT JOIN b`, including when the unmatched table is empty), row-mode `HashJoinStream`
/// previously stripped the table prefix (`b.` / `a.`) in `join_value` on `Value::Missing` and
/// read another table's colliding bare key `k`, producing bogus matches in the second join.
#[test]
fn three_table_outer_join_never_strips_unmatched_alias_in_row_key_extraction() {
    let dir = tempfile::tempdir().unwrap();
    let pa = dir.path().join("a.jsonl");
    let pb = dir.path().join("b.jsonl");
    let pc = dir.path().join("c.jsonl");
    let p_empty = dir.path().join("empty.jsonl");
    std::fs::write(&pa, "{\"k\":3,\"x\":10}\n{\"k\":2,\"x\":20}\n").unwrap();
    std::fs::write(&pb, "{\"k\":99,\"x\":1}\n").unwrap();
    std::fs::write(&pc, "{\"k\":3,\"x\":100}\n{\"k\":2,\"x\":200}\n").unwrap();
    std::fs::write(&p_empty, "").unwrap();

    let cases: [(&str, &std::path::Path, serde_json::Value); 4] = [
        // Unmatched `b` (`b.k` is MISSING) must NOT fall back to `a.k = 3` when joining `c` on `b.k = c.k`.
        (
            "select a.k as ak, b.k as bk, c.k as ck from a left join b on a.k = b.k inner join c on b.k = c.k",
            &pb,
            serde_json::json!([]),
        ),
        // Same with an empty `b` table (no `"b"` key in row record at all).
        (
            "select a.k as ak, b.k as bk, c.k as ck from a left join b on a.k = b.k inner join c on b.k = c.k",
            &p_empty,
            serde_json::json!([]),
        ),
        // `a LEFT JOIN b ... LEFT JOIN c ON b.k = c.k`: `c` must stay NULL-padded, never matched via `a.k`.
        (
            "select a.k as ak, b.k as bk, c.k as ck from a left join b on a.k = b.k left join c on b.k = c.k order by ak asc",
            &pb,
            serde_json::json!([{"ak": 2, "bk": null, "ck": null}, {"ak": 3, "bk": null, "ck": null}]),
        ),
        // `a RIGHT JOIN b` with impossible residual `a.k < b.k` leaves `a` unmatched; `INNER JOIN c ON a.k = c.k` must be empty.
        (
            "select distinct a.k as ak, b.k as bk, c.k as ck from a right join b on a.k = b.k and a.k < b.k inner join c on a.k = c.k limit 5",
            &pa,
            serde_json::json!([]),
        ),
    ];

    for (sql, b_file, expected) in cases {
        for (label, threads, stdin) in [("row", "1", true), ("batch", "1", false), ("parallel", "4", false)] {
            let mut cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
            cmd.args(["query", "--output", "json", "--threads", threads]);
            if stdin {
                cmd.args(["--table", "a:jsonl=stdin"]);
                cmd.stdin(Stdio::from(std::fs::File::open(&pa).unwrap()));
            } else {
                cmd.args(["--table", &format!("a:jsonl={}", pa.display())]);
                cmd.stdin(Stdio::null());
            }
            cmd.args([
                "--table",
                &format!("b:jsonl={}", b_file.display()),
                "--table",
                &format!("c:jsonl={}", pc.display()),
                sql,
            ]);
            let out = cmd.output().unwrap();
            assert!(
                out.status.success(),
                "{label} failed for `{sql}`: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            let actual: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
            assert_eq!(actual, expected, "{label} mismatch for `{sql}`");
        }
    }
}

/// Finding 20 (`Join.chainedJoin_eq_materialized_of_ok`, `Join.graceHashJoin_eq_joinSpec`):
/// When `GraceHashJoinOperator` spilled the second join in a 3-table chained join (or any join
/// over a fallible left stream), `execute_grace` previously returned `Err(err)` immediately upon
/// hitting an upstream `left.next_batch()` error after rows `0..left_seq` had already arrived.
/// That dropped the earlier prefix `0..left_seq`, so an earlier downstream error (e.g., `SUM`
/// hitting a string on row 0) or a `LIMIT` short-circuit lost to a later upstream residual error.
/// Deferring the upstream error at `left_seq` until `0..left_seq` is probed and drained matches
/// pipelined row/batch/parallel semantics.
#[test]
fn grace_hash_join_preserves_pipelined_error_precedence_and_limit_over_fallible_left() {
    let dir = tempfile::tempdir().unwrap();
    let pa = dir.path().join("a.jsonl");
    let pb = dir.path().join("b.jsonl");
    let pc = dir.path().join("c.jsonl");
    // Row 0 of `a` (`k=3`) survives join 1 and matches `c` (`s="not-a-number"`), so `SUM(c.s)`
    // fails with Invalid Type on row 0. Row 1 of `a` (`k=2, x="7"`) matches `b` (`k=2`) and
    // fails join 1's residual `a.x < b.k` with Type Mismatch.
    std::fs::write(&pa, "{\"k\":3,\"x\":7}\n{\"k\":2,\"x\":\"7\"}\n").unwrap();
    std::fs::write(&pb, "{\"k\":3}\n{\"k\":2}\n").unwrap();
    std::fs::write(&pc, "{\"k\":3,\"s\":\"not-a-number\"}\n{\"k\":2,\"s\":1}\n").unwrap();

    let sql_sum =
        "select b.k, sum(c.s) as s from a left join b on a.k = b.k and a.x < b.k left join c on a.k = c.k group by b.k";
    let sql_limit = "select a.k, c.s from a left join b on a.k = b.k and a.x < b.k left join c on a.k = c.k limit 1";

    for (label, threads, stdin, spill) in [
        ("row", "1", true, false),
        ("batch", "1", false, false),
        ("parallel", "4", false, false),
        ("batch-jspill", "1", false, true),
        ("parallel-jspill", "4", false, true),
    ] {
        // 1) Row 0's downstream `SUM(c.s)` Invalid Type must beat row 1's upstream residual Type Mismatch.
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
        cmd.args(["query", "--output", "json", "--threads", threads]);
        if spill {
            cmd.env("LOGQ_SPILL_JOIN_ROWS", "1");
        }
        if stdin {
            cmd.args(["--table", "a:jsonl=stdin"]);
            cmd.stdin(Stdio::from(std::fs::File::open(&pa).unwrap()));
        } else {
            cmd.args(["--table", &format!("a:jsonl={}", pa.display())]);
            cmd.stdin(Stdio::null());
        }
        cmd.args([
            "--table",
            &format!("b:jsonl={}", pb.display()),
            "--table",
            &format!("c:jsonl={}", pc.display()),
            sql_sum,
        ]);
        let out = cmd.output().unwrap();
        assert!(!out.status.success(), "{label} unexpectedly succeeded on `{sql_sum}`");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("Invalid Type"),
            "{label} expected Invalid Type on `{sql_sum}`, got: {stderr}"
        );

        // 2) `LIMIT 1` stops after row 0 without tripping row 1's residual Type Mismatch.
        let mut cmd_lim = Command::new(env!("CARGO_BIN_EXE_logq"));
        cmd_lim.args(["query", "--output", "json", "--threads", threads]);
        if spill {
            cmd_lim.env("LOGQ_SPILL_JOIN_ROWS", "1");
        }
        if stdin {
            cmd_lim.args(["--table", "a:jsonl=stdin"]);
            cmd_lim.stdin(Stdio::from(std::fs::File::open(&pa).unwrap()));
        } else {
            cmd_lim.args(["--table", &format!("a:jsonl={}", pa.display())]);
            cmd_lim.stdin(Stdio::null());
        }
        cmd_lim.args([
            "--table",
            &format!("b:jsonl={}", pb.display()),
            "--table",
            &format!("c:jsonl={}", pc.display()),
            sql_limit,
        ]);
        let out_lim = cmd_lim.output().unwrap();
        assert!(
            out_lim.status.success(),
            "{label} failed on `{sql_limit}`: {}",
            String::from_utf8_lossy(&out_lim.stderr)
        );
        let actual: serde_json::Value = serde_json::from_slice(&out_lim.stdout).unwrap();
        assert_eq!(
            actual,
            serde_json::json!([{"k": 3, "s": "not-a-number"}]),
            "{label} mismatch on `{sql_limit}`"
        );
    }
}

/// Run `sql` over JSONL tables `(name, content, read from stdin)`; at most one reads stdin.
fn query_tables(tables: &[(&str, &str, bool)], sql: &str, threads: usize, command: &str) -> Output {
    let directory = tempfile::tempdir().unwrap();
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
    cmd.arg(command);
    if command == "query" {
        cmd.args(["--output", "json", "--threads", &threads.to_string()]);
    }
    cmd.stdin(Stdio::null());
    for (name, content, stdin) in tables {
        let path = directory.path().join(format!("{name}.jsonl"));
        std::fs::write(&path, content).unwrap();
        if *stdin {
            cmd.args(["--table", &format!("{name}:jsonl=stdin")]);
            cmd.stdin(Stdio::from(std::fs::File::open(&path).unwrap()));
        } else {
            cmd.args(["--table", &format!("{name}:jsonl={}", path.display())]);
        }
    }
    cmd.arg(sql).output().unwrap()
}

const SCALAR_ROWS: &str = "{\"v\":1}\n{\"v\":2}\n{\"v\":3}\n";

/// A scalar subquery is not correlated: it is evaluated once, over its own FROM, and an
/// unqualified column inside it names that table's column, never the outer row's. It used to
/// be run again for every outer row with the outer row's fields in scope, so
/// `(select max(v) from it)` returned each row's own `v`, and the query took quadratic time.
#[test]
fn scalar_subqueries_read_their_own_table_once() {
    // (query, the same query with its subquery over `f`, expected). The second form runs the
    // outer query on the row pipeline: its table is stdin, which can be read only once, and `f`
    // is a file of the same rows.
    let cases = [
        (
            "select v, (select max(v) from it) as x from it",
            "select v, (select max(v) from f) as x from it",
            r#"[{"v":1,"x":3},{"v":2,"x":3},{"v":3,"x":3}]"#,
        ),
        (
            "select v from it where v >= (select max(v) from it)",
            "select v from it where v >= (select max(v) from f)",
            r#"[{"v":3}]"#,
        ),
        (
            "select v from it where v > (select avg(v) from it) order by v",
            "select v from it where v > (select avg(v) from f) order by v",
            r#"[{"v":3}]"#,
        ),
        (
            "with m as (select max(v) as mv from it) select v from it where v >= (select mv from m)",
            "with m as (select max(v) as mv from f) select v from it where v >= (select mv from m)",
            r#"[{"v":3}]"#,
        ),
        (
            "select v, count(*) as n from it group by v having v >= (select max(v) from it)",
            "select v, count(*) as n from it group by v having v >= (select max(v) from f)",
            r#"[{"v":3,"n":1}]"#,
        ),
        (
            "select v, (select v from it where v > 100) as x from it",
            "select v, (select v from f where v > 100) as x from it",
            r#"[{"v":1,"x":null},{"v":2,"x":null},{"v":3,"x":null}]"#,
        ),
        (
            "select v from it where v = (select v from it where v = 2)",
            "select v from it where v = (select v from f where v = 2)",
            r#"[{"v":2}]"#,
        ),
    ];
    for (sql, row_sql, expected) in cases {
        for threads in [1, 4] {
            let output = query_tables(&[("it", SCALAR_ROWS, false)], sql, threads, "query");
            assert!(
                output.status.success(),
                "threads {threads}: `{sql}` failed: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            assert_eq!(
                String::from_utf8_lossy(&output.stdout).trim(),
                expected,
                "threads {threads}: `{sql}`"
            );
        }
        let output = query_tables(
            &[("it", SCALAR_ROWS, true), ("f", SCALAR_ROWS, false)],
            row_sql,
            1,
            "query",
        );
        assert!(
            output.status.success(),
            "row: `{row_sql}` failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(
            String::from_utf8_lossy(&output.stdout).trim(),
            expected,
            "row: `{row_sql}`"
        );
    }
}

/// SQL requires a scalar subquery to yield at most one row and exactly one column. A SELECT
/// list of several expressions is rejected while planning (so `explain` rejects it too); more
/// than one row, or a `SELECT *` row with several fields, is an error when the subquery runs.
/// Both used to take the first column of the first row silently.
#[test]
fn scalar_subqueries_reject_several_rows_or_columns() {
    let two_fields = "{\"v\":1,\"w\":2}\n";
    let cases: [(&str, &str, &str); 4] = [
        (
            SCALAR_ROWS,
            "select v, (select v from it) as x from it",
            "more than one row",
        ),
        (
            SCALAR_ROWS,
            "select v from it where v = (select v from it)",
            "more than one row",
        ),
        (
            SCALAR_ROWS,
            "select (select v, v + 1 as w from it) as x from it",
            "exactly one column",
        ),
        (
            two_fields,
            "select (select * from it) as x from it",
            "exactly one column",
        ),
    ];
    for (input, sql, message) in cases {
        for threads in [1, 4] {
            let output = query_tables(&[("it", input, false)], sql, threads, "query");
            assert!(
                !output.status.success(),
                "threads {threads}: `{sql}` unexpectedly succeeded"
            );
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(stderr.contains(message), "threads {threads}: `{sql}`: {stderr}");
        }
    }
    let output = query_tables(
        &[("it", SCALAR_ROWS, false)],
        "select (select v, v + 1 as w from it) as x from it",
        1,
        "explain",
    );
    assert!(
        !output.status.success(),
        "explain accepted a two-column scalar subquery"
    );
    assert!(String::from_utf8_lossy(&output.stderr).contains("exactly one column"));
    // `LIMIT 0` evaluates nothing, the subquery included (`Sort.topN_zero`-style short circuit).
    let output = query_tables(
        &[("it", SCALAR_ROWS, false)],
        "select v, (select v from it) as x from it limit 0",
        1,
        "query",
    );
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), "[]");
}

/// Standard input read more than once (set operations, repeated CTEs, self-joins, subqueries) is
/// automatically spooled once to a temporary file (`logq-stdin-*`) so every reader sees the full
/// stream identically to a regular file, including gzip-compressed stdin and multi-threaded runs.
/// `explain` never blocks on stdin, `LIMIT 0` reads nothing, and single-read stdin (including the
/// right side of a join) streams directly without spooling.
#[test]
fn stdin_read_more_than_once_spools_to_temp_file() {
    for sql in [
        "select v from it where v in (select v from it) order by v",
        "select v from it where exists (select v from it) order by v",
        "select v from it where v >= (select max(v) from it)",
        "select v from it union all select v from it",
        "select v from it union select v from it order by v",
        "select v from it intersect select v from it order by v",
        "select v from it except select v from it",
        "with c as (select v from it) select v from c union all select v from c",
        "with c as (select v from it) select a.v as av, b.v as bv from c a join c b on a.v = b.v order by av",
        "select a.v as av, b.v as bv from it a join it b on a.v = b.v order by av",
        "select a.v as av, b.v as bv from it a cross join it b order by av, bv",
        "select v from it union all select v from it limit 0",
    ] {
        let expected = query_tables(&[("it", SCALAR_ROWS, false)], sql, 1, "query");
        assert!(
            expected.status.success(),
            "file baseline failed for `{sql}`: {}",
            String::from_utf8_lossy(&expected.stderr)
        );
        for threads in [1, 4] {
            let actual = query_tables(&[("it", SCALAR_ROWS, true)], sql, threads, "query");
            assert!(
                actual.status.success(),
                "stdin threads={threads} failed for `{sql}`: {}",
                String::from_utf8_lossy(&actual.stderr)
            );
            assert_eq!(
                String::from_utf8_lossy(&actual.stdout),
                String::from_utf8_lossy(&expected.stdout),
                "stdin vs file mismatch (threads={threads}) for `{sql}`"
            );
        }
    }

    // Stdin on the right side of equi-join and CROSS JOIN (single read).
    for sql in [
        "select f.v as fv, it.v as iv from f join it on f.v = it.v order by fv",
        "select f.v as fv, it.v as iv from f cross join it order by fv, iv",
        "select v from f where v >= (select max(v) from it)",
    ] {
        let expected = query_tables(
            &[("f", SCALAR_ROWS, false), ("it", SCALAR_ROWS, false)],
            sql,
            1,
            "query",
        );
        let actual = query_tables(&[("f", SCALAR_ROWS, false), ("it", SCALAR_ROWS, true)], sql, 1, "query");
        assert!(
            actual.status.success(),
            "`{sql}`: {}",
            String::from_utf8_lossy(&actual.stderr)
        );
        assert_eq!(
            String::from_utf8_lossy(&actual.stdout),
            String::from_utf8_lossy(&expected.stdout),
            "right-side stdin mismatch for `{sql}`"
        );
    }

    // `explain` reports spooling without reading stdin.
    let explain_out = query_tables(
        &[("it", "", true)],
        "select v from it union all select v from it",
        1,
        "explain",
    );
    assert!(
        explain_out.status.success(),
        "explain failed: {}",
        String::from_utf8_lossy(&explain_out.stderr)
    );
    let explain_stdout = String::from_utf8_lossy(&explain_out.stdout);
    assert!(
        explain_stdout.contains("Stdin spool: temporary file (read 2 times)"),
        "explain output:\n{explain_stdout}"
    );

    // `explain --analyze` runs multi-read stdin via the spooled file and reports exact row count.
    let analyze_out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "explain",
            "--analyze",
            "select v from it union all select v from it",
            "--table",
            "it:jsonl=stdin",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map(|mut child| {
            use std::io::Write as _;
            child.stdin.take().unwrap().write_all(SCALAR_ROWS.as_bytes()).unwrap();
            child.wait_with_output().unwrap()
        })
        .unwrap();
    assert!(
        analyze_out.status.success(),
        "explain --analyze failed: {}",
        String::from_utf8_lossy(&analyze_out.stderr)
    );
    assert!(
        String::from_utf8_lossy(&analyze_out.stdout).contains("Rows: 6"),
        "explain --analyze output:\n{}",
        String::from_utf8_lossy(&analyze_out.stdout)
    );

    // Gzip-compressed stdin read twice via UNION ALL decompresses transparently on every open.
    use flate2::{Compression, write::GzEncoder};
    use std::io::Write as _;
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(SCALAR_ROWS.as_bytes()).unwrap();
    let gz_bytes = encoder.finish().unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "select v from it union all select v from it",
            "--table",
            "it:jsonl=stdin",
            "--output",
            "json",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(&gz_bytes).unwrap();
    let gz_out = child.wait_with_output().unwrap();
    assert!(
        gz_out.status.success(),
        "gzip multi-read stdin failed: {}",
        String::from_utf8_lossy(&gz_out.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&gz_out.stdout).trim(),
        r#"[{"v":1},{"v":2},{"v":3},{"v":1},{"v":2},{"v":3}]"#
    );
}

/// `countDistinct_eq_count_of_dedup`: `COUNT(DISTINCT x)` is planned as `GROUP BY keys, x`
/// with no aggregate, then `COUNT(x)` per group. NULL and MISSING are kept by the first grouping
/// and skipped by the count, so a group whose values are all absent counts 0 rather than
/// disappearing; `1` and `1.0` are one value; groups keep the order of their first row; and
/// without GROUP BY an empty input still yields one row of 0.
#[test]
fn count_distinct_keeps_all_absent_groups_and_first_occurrence_order() {
    let input = concat!(
        "{\"g\":\"b\",\"x\":1}\n",
        "{\"g\":\"a\",\"x\":null}\n",
        "{\"g\":\"b\",\"x\":1.0}\n",
        "{\"g\":\"c\",\"x\":\"s\"}\n",
        "{\"g\":\"a\"}\n",
        "{\"g\":\"b\",\"x\":2}\n",
        "{\"g\":\"c\",\"x\":\"s\"}\n",
        "{\"g\":\"c\",\"x\":\"t\"}\n",
    );
    assert_all(
        input,
        "select g, count(distinct x) as n from it group by g",
        r#"[{"g":"b","n":2},{"g":"a","n":0},{"g":"c","n":2}]"#,
    );
    assert_all(
        input,
        "select count(distinct x) as n, count(distinct x) as m from it",
        r#"[{"n":4,"m":4}]"#,
    );
    assert_all(
        input,
        "select count(distinct x) as n from it where g = 'z'",
        r#"[{"n":0}]"#,
    );
    assert_all(
        input,
        "select g, count(distinct x) as n from it group by g having count(distinct x) > 0 order by n desc, g",
        r#"[{"g":"b","n":2},{"g":"c","n":2}]"#,
    );
}

/// Comparisons of computed expressions with a constant (`lower(s) = 'ab'`, `v * 2 > 3`) are
/// evaluated by the column kernels of computed projections over the rows the predicate
/// evaluates (`Kernel.frontier_eq_rowMajor`); where a row fails, or no kernel applies, the
/// row evaluator decides. Every pipeline answers and fails as the row reader does, short
/// circuits included (`v <> 0 and 10 / v > 3`, `s = 'zz' and cast(s as int) > 0`).
#[test]
fn computed_comparisons_in_where_match_the_row_evaluator() {
    let input = concat!(
        "{\"v\":1,\"s\":\"Ab\"}\n",
        "{\"v\":0,\"s\":\"x\"}\n",
        "{\"v\":2}\n",
        "{\"v\":null,\"s\":null}\n",
        "{\"v\":3,\"s\":\"abc\"}\n",
        "{\"v\":4,\"s\":\"AB\"}\n",
        "{\"v\":2.5,\"s\":\"ab\"}\n",
    );
    for (sql, expected) in [
        (
            "select v from it where lower(s) = 'ab'",
            r#"[{"v":1},{"v":4},{"v":2.5}]"#,
        ),
        (
            "select v from it where v * 2 > 3",
            r#"[{"v":2},{"v":3},{"v":4},{"v":2.5}]"#,
        ),
        (
            "select v from it where v <> 0 and 10 / v > 3",
            r#"[{"v":1},{"v":2},{"v":2.5}]"#,
        ),
        ("select v from it where 10 / v > 3", r#"[{"v":1},{"v":2},{"v":2.5}]"#),
        (
            "select v from it where char_length(s) >= 2 or v is missing",
            r#"[{"v":1},{"v":3},{"v":4},{"v":2.5}]"#,
        ),
        (
            "select v from it where substring(s, 1, 1) = 'a'",
            r#"[{"v":3},{"v":2.5}]"#,
        ),
        (
            "select v from it where upper('x') = 'X' and v > 2",
            r#"[{"v":3},{"v":4},{"v":2.5}]"#,
        ),
        ("select v from it where s || 'z' = 'abz'", r#"[{"v":2.5}]"#),
        ("select v from it where cast(v as int) = 2", r#"[{"v":2},{"v":2.5}]"#),
        ("select v from it where 5 < v + 1", "[]"),
        ("select v from it where s = 'zz' and cast(s as int) > 0", "[]"),
    ] {
        assert_all(input, sql, expected);
    }
    for sql in [
        "select v from it where cast(s as int) > 0",
        "select v from it where v > 3 or cast(s as int) > 0",
        "select v from it where v + 1 > 2 and cast(s as int) > 0",
    ] {
        assert_all_fail(input, sql, "Type Mismatch");
    }
}

/// `topN_worker_heaps`: over a compressed table the parallel scan deals record-aligned chunks
/// to its workers as they come, and each worker keeps one bounded heap across all of its
/// chunks, comparing `(keys, input position)`; merging the heaps' candidates by
/// `(keys, input position)` returns the sequential stable sort's first rows, ties across
/// chunks included, at every thread count.
#[test]
fn top_n_worker_heaps_break_ties_by_input_position_across_chunks() {
    use std::io::Write as _;
    // About 1.9 MiB of rows, several chunks. `k` cycles with period 5; `n` is MISSING exactly
    // on rows 998, 1998, …, which all have k = 4.
    let mut text = String::new();
    for i in 0..30_000u64 {
        let k = (i * 3) % 5;
        let n = if i % 1000 == 998 {
            String::new()
        } else {
            format!(",\"n\":{}", i % 3)
        };
        text.push_str(&format!("{{\"i\":{i},\"k\":{k}{n},\"pad\":\"{}\"}}\n", "x".repeat(24)));
    }
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("t.jsonl.gz");
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    encoder.write_all(text.as_bytes()).unwrap();
    std::fs::write(&path, encoder.finish().unwrap()).unwrap();
    let rows = |rows: Vec<serde_json::Value>| serde_json::Value::Array(rows);
    for (sql, expected) in [
        (
            "select i, k from it order by k asc limit 4",
            rows([0, 5, 10, 15].map(|i| serde_json::json!({ "i": i, "k": 0 })).to_vec()),
        ),
        // DESC puts MISSING first; the 25 tied rows span the chunks, in input order.
        (
            "select i, k, n from it order by k desc, n desc limit 25",
            rows(
                (0..25u64)
                    .map(|j| serde_json::json!({ "i": 998 + 1000 * j, "k": 4, "n": null }))
                    .collect(),
            ),
        ),
        // Every row ties: the first rows of the input.
        (
            "select i, pad from it order by pad limit 3",
            rows(
                (0..3)
                    .map(|i| serde_json::json!({ "i": i, "pad": "x".repeat(24) }))
                    .collect(),
            ),
        ),
    ] {
        for threads in [1, 2, 4, 8] {
            let output = Command::new(env!("CARGO_BIN_EXE_logq"))
                .args(["query", "--output", "json", "--threads", &threads.to_string()])
                .arg("--table")
                .arg(format!("it:jsonl={}", path.display()))
                .arg(sql)
                .output()
                .unwrap();
            assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
            let actual: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
            assert_eq!(actual, expected, "{sql} at --threads {threads}");
        }
    }
}

/// `countDistinct_eq_sum_partition_counts`: the parallel grouping on `(g, x)` leaves each
/// distinct pair in one partition, and adding the partitions' counts of present `x` per `g`
/// is `COUNT(DISTINCT x)`. Over a compressed table (chunks dealt to workers as they come) with
/// more than 65,536 distinct pairs (the partitioned merge), each `x` repeated chunks apart and
/// once as a float spelling, and a group whose `x` is always absent: the exact counts, in
/// first-occurrence order, at every thread count.
#[test]
fn count_distinct_adds_partition_counts_across_chunks() {
    use std::io::Write as _;
    let mut text = String::new();
    for i in 0..300_000u64 {
        let g = ["b", "a", "c", "n"][(i % 4) as usize];
        let x = match (g, i % 8) {
            ("n", 3) => ",\"x\":null".to_string(),
            ("n", _) => String::new(),
            _ if i >= 200_000 => format!(",\"x\":{}.0", i % 100_000),
            _ => format!(",\"x\":{}", i % 100_000),
        };
        text.push_str(&format!("{{\"g\":\"{g}\"{x}}}\n"));
    }
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("t.jsonl.gz");
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    encoder.write_all(text.as_bytes()).unwrap();
    std::fs::write(&path, encoder.finish().unwrap()).unwrap();
    for (sql, expected) in [
        (
            "select g, count(distinct x) as n from it group by g",
            serde_json::json!([
                {"g": "b", "n": 25_000},
                {"g": "a", "n": 25_000},
                {"g": "c", "n": 25_000},
                {"g": "n", "n": 0},
            ]),
        ),
        (
            "select count(distinct x) as n from it",
            serde_json::json!([{"n": 75_000}]),
        ),
    ] {
        for threads in [1, 2, 4, 8] {
            let output = Command::new(env!("CARGO_BIN_EXE_logq"))
                .args(["query", "--output", "json", "--threads", &threads.to_string()])
                .arg("--table")
                .arg(format!("it:jsonl={}", path.display()))
                .arg(sql)
                .output()
                .unwrap();
            assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
            let actual: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
            assert_eq!(actual, expected, "{sql} at --threads {threads}");
        }
    }
}

/// `countDistinct_partitioned_merge` and `sumDistinct_intOnly_partitioned_merge`:
/// mixed aggregates (`COUNT(*)`, `SUM`, `COUNT(DISTINCT)`), multiple `COUNT(DISTINCT)`s,
/// integer-only `SUM(DISTINCT)`, and mixed int+float `SUM(DISTINCT)`/`AVG(DISTINCT)` across
/// low-group-count high-distinct-cardinality workloads agree identically at every thread count
/// and under external spill, including all-NULL/MISSING groups and `1 = 1.0` unification.
#[test]
fn mixed_count_distinct_and_sum_distinct_partitioned_merge_matches_sequential() {
    use std::io::Write as _;
    let mut text = String::new();
    // 160,000 rows (> 40,000 distinct strings & ints) so partitioned parallel distinct merge runs.
    // Groups appear in first-occurrence order: "b", "a", "c", "n" (all-absent distinct fields).
    for i in 0..160_000u64 {
        let g = ["b", "a", "c", "n"][(i % 4) as usize];
        let v = (i % 50_000) as i64;
        if g == "n" {
            if i % 8 == 3 {
                text.push_str(&format!("{{\"g\":\"n\",\"s\":null,\"x\":null,\"v\":{v}}}\n"));
            } else {
                text.push_str(&format!("{{\"g\":\"n\",\"v\":{v}}}\n"));
            }
        } else {
            let s = match i % 20_000 {
                0 => String::new(),
                1 => "café-β".to_string(),
                k => format!("req-{k:06}"),
            };
            // Repeat x with float spellings (`k.0`) in second half to verify `1 == 1.0`.
            let x_val = if i >= 80_000 {
                format!("{}.0", i % 40_000)
            } else {
                format!("{}", i % 40_000)
            };
            let m_val = if i % 5 == 0 {
                format!("{}.5", i % 500)
            } else {
                format!("{}", i % 500)
            };
            text.push_str(&format!(
                "{{\"g\":\"{g}\",\"s\":\"{s}\",\"x\":{x_val},\"v\":{v},\"m\":{m_val}}}\n"
            ));
        }
    }
    let directory = tempfile::tempdir().unwrap();
    let plain = directory.path().join("mixed.jsonl");
    let gz = directory.path().join("mixed.jsonl.gz");
    std::fs::write(&plain, text.as_bytes()).unwrap();
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    encoder.write_all(text.as_bytes()).unwrap();
    std::fs::write(&gz, encoder.finish().unwrap()).unwrap();

    let queries = [
        "select count(*) as cnt, count(distinct s) as ds from it",
        "select g, count(*) as cnt, sum(v) as sv, count(distinct s) as ds from it group by g",
        "select count(distinct s) as ds, count(distinct x) as dx from it",
        "select g, count(distinct s) as ds, count(distinct x) as dx from it group by g",
        "select sum(distinct v) as sv, avg(distinct v) as av from it",
        "select g, sum(distinct x) as sx from it group by g",
        "select g, sum(distinct m) as sm, avg(distinct m) as am from it group by g",
    ];

    for sql in queries {
        let ref_out = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args(["query", "--output", "json", "--threads", "1", "--table"])
            .arg(format!("it:jsonl={}", plain.display()))
            .arg(sql)
            .output()
            .unwrap();
        assert!(
            ref_out.status.success(),
            "{sql}: {}",
            String::from_utf8_lossy(&ref_out.stderr)
        );
        let expected: serde_json::Value = serde_json::from_slice(&ref_out.stdout).unwrap();

        for (label, path, extra) in [
            ("plain-t2", &plain, &["--threads", "2"][..]),
            ("plain-t4", &plain, &["--threads", "4"][..]),
            ("plain-t8", &plain, &["--threads", "8"][..]),
            ("gz-t4", &gz, &["--threads", "4"][..]),
        ] {
            let out = Command::new(env!("CARGO_BIN_EXE_logq"))
                .args(["query", "--output", "json"])
                .args(extra)
                .arg("--table")
                .arg(format!("it:jsonl={}", path.display()))
                .arg(sql)
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "{sql} ({label}): {}",
                String::from_utf8_lossy(&out.stderr)
            );
            let actual: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
            assert_eq!(actual, expected, "{sql} ({label}) differed from 1-thread reference");
        }
    }
}

/// `Form.filterConj_prefilter_prefix` and `Form.filterConj_prefilter_all`:
/// `RegexPrefilter` drops strictly `FALSE` rows while keeping `UNKNOWN` rows when later
/// conjuncts remain (`covers_all = false`), so `UNKNOWN AND error` still surfaces identically
/// across row, single-thread batch, and multi-thread parallel pipelines while `FALSE AND error`
/// short-circuits without failing.
#[test]
fn regex_prefilter_keeps_unknown_and_surfaces_later_error() {
    let dir = tempfile::tempdir().unwrap();
    let fmt_path = dir.path().join("kv.toml");
    let log_path = dir.path().join("kv.log");
    std::fs::write(
        &fmt_path,
        r#"
pattern = '^(?P<a_opt>\S+) (?P<tag>\S+)$'

[types]
a_opt = "int"
"#,
    )
    .unwrap();
    // Row 0: a_opt is NULL (`-` in typed int capture), tag = "bad" -> `a_opt = 1` is UNKNOWN,
    // so `a_opt = 1 AND cast(tag as int) > 0` MUST fail on row 0 on every pipeline.
    // Row 1: a_opt = 2 (FALSE for `a_opt = 1`), tag = "bad" -> short-circuits to FALSE, no error.
    let unknown_err_log = "- bad\n2 ok\n";
    let false_short_circuit_log = "2 bad\n1 42\n";

    std::fs::write(&log_path, unknown_err_log).unwrap();
    for threads in ["1", "4"] {
        let out = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query",
                "--output",
                "json",
                "--threads",
                threads,
                "--format-file",
                fmt_path.to_str().unwrap(),
                "--table",
                &format!("it:regex={}", log_path.display()),
                "select tag from it where a_opt = 1 and cast(tag as int) > 0",
            ])
            .output()
            .unwrap();
        assert!(
            !out.status.success(),
            "UNKNOWN AND error must fail at --threads {threads}, got stdout: {}",
            String::from_utf8_lossy(&out.stdout)
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("Type Mismatch"),
            "expected Type Mismatch failure from cast, got stderr: {stderr}"
        );
    }

    std::fs::write(&log_path, false_short_circuit_log).unwrap();
    for threads in ["1", "4"] {
        let out = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query",
                "--output",
                "json",
                "--threads",
                threads,
                "--format-file",
                fmt_path.to_str().unwrap(),
                "--table",
                &format!("it:regex={}", log_path.display()),
                "select tag from it where a_opt = 1 and cast(tag as int) > 0",
            ])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "FALSE AND error must short-circuit at --threads {threads}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let actual: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(actual, serde_json::json!([{"tag": "42"}]), "threads {threads}");
    }

    // Multi-shard `RegexFiles` engages parallel `MorselAggregateStream` workers with
    // `RegexPrefilter` enabled (verified via `explain --analyze --threads 4`), and a `.gz`
    // regex file engages parallel `MorselStreamingStream` workers via `ChunkedStream`.
    let shard_paths: Vec<std::path::PathBuf> = (0..4).map(|i| dir.path().join(format!("shard-{i}.log"))).collect();
    let shards_spec = format!(
        "it:regex={}",
        shard_paths
            .iter()
            .map(|p| p.display().to_string())
            .collect::<Vec<_>>()
            .join(",")
    );
    // Shards with `FALSE AND error` short-circuiting across all 4 shards:
    std::fs::write(&shard_paths[0], "2 bad0\n3 bad1\n").unwrap();
    std::fs::write(&shard_paths[1], "2 bad2\n1 10\n").unwrap();
    std::fs::write(&shard_paths[2], "4 bad3\n1 20\n").unwrap();
    std::fs::write(&shard_paths[3], "2 bad4\n1 30\n").unwrap();
    let agg_sql = "select count(*) as n from it where a_opt = 1 and cast(tag as int) > 0";
    let analyze_agg = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "explain",
            "--analyze",
            "--threads",
            "4",
            "--format-file",
            fmt_path.to_str().unwrap(),
            "--table",
            &shards_spec,
            agg_sql,
        ])
        .output()
        .unwrap();
    assert!(
        analyze_agg.status.success(),
        "parallel prefilter agg explain --analyze failed: {}",
        String::from_utf8_lossy(&analyze_agg.stderr)
    );
    let analyze_agg_stdout = String::from_utf8_lossy(&analyze_agg.stdout);
    assert!(
        analyze_agg_stdout.contains("MorselAggregateStream")
            && analyze_agg_stdout.contains("source RegexFiles")
            && analyze_agg_stdout.contains("4 workers")
            && analyze_agg_stdout.contains("Rows: 1"),
        "expected parallel MorselAggregateStream over RegexFiles, got:\n{analyze_agg_stdout}"
    );
    for threads in ["1", "4"] {
        let out = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query",
                "--output",
                "json",
                "--threads",
                threads,
                "--format-file",
                fmt_path.to_str().unwrap(),
                "--table",
                &shards_spec,
                agg_sql,
            ])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "multi-shard FALSE AND error failed at --threads {threads}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let actual: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(actual, serde_json::json!([{"n": 3}]), "threads {threads}");
    }

    // Shards with `UNKNOWN AND error` in shard 2: parallel prefilter must keep the UNKNOWN row so
    // the later `cast(tag as int)` error surfaces deterministically in `MorselAggregateStream`.
    std::fs::write(&shard_paths[2], "- bad_unknown\n1 20\n").unwrap();
    for threads in ["1", "4"] {
        let out = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query",
                "--output",
                "json",
                "--threads",
                threads,
                "--format-file",
                fmt_path.to_str().unwrap(),
                "--table",
                &shards_spec,
                agg_sql,
            ])
            .output()
            .unwrap();
        assert!(
            !out.status.success(),
            "multi-shard UNKNOWN AND error must fail at --threads {threads}"
        );
        assert!(
            String::from_utf8_lossy(&out.stderr).contains("Type Mismatch"),
            "expected Type Mismatch at --threads {threads}, got: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    // Parallel streaming (`MorselStreamingStream` over `.gz` `ChunkedStream`) with `RegexPrefilter`:
    let gz_ok_path = dir.path().join("ok.log.gz");
    let gz_err_path = dir.path().join("err.log.gz");
    {
        use flate2::Compression;
        use flate2::write::GzEncoder;
        let mut enc_ok = GzEncoder::new(Vec::new(), Compression::fast());
        enc_ok.write_all(b"2 bad0\n1 10\n3 bad1\n1 20\n").unwrap();
        std::fs::write(&gz_ok_path, enc_ok.finish().unwrap()).unwrap();
        let mut enc_err = GzEncoder::new(Vec::new(), Compression::fast());
        enc_err.write_all(b"2 bad0\n1 10\n- bad_unknown\n1 20\n").unwrap();
        std::fs::write(&gz_err_path, enc_err.finish().unwrap()).unwrap();
    }
    let stream_sql = "select tag from it where a_opt = 1 and cast(tag as int) > 0";
    let analyze_stream = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "explain",
            "--analyze",
            "--threads",
            "4",
            "--format-file",
            fmt_path.to_str().unwrap(),
            "--table",
            &format!("it:regex={}", gz_ok_path.display()),
            stream_sql,
        ])
        .output()
        .unwrap();
    assert!(
        analyze_stream.status.success(),
        "parallel streaming prefilter explain --analyze failed: {}",
        String::from_utf8_lossy(&analyze_stream.stderr)
    );
    let analyze_stream_stdout = String::from_utf8_lossy(&analyze_stream.stdout);
    assert!(
        analyze_stream_stdout.contains("MorselStreamingStream") && analyze_stream_stdout.contains("Rows: 2"),
        "expected parallel MorselStreamingStream over gzip regex file, got:\n{analyze_stream_stdout}"
    );
    let err_out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "ndjson",
            "--threads",
            "4",
            "--format-file",
            fmt_path.to_str().unwrap(),
            "--table",
            &format!("it:regex={}", gz_err_path.display()),
            stream_sql,
        ])
        .output()
        .unwrap();
    assert!(
        !err_out.status.success(),
        "parallel streaming UNKNOWN AND error must fail"
    );
    assert!(
        String::from_utf8_lossy(&err_out.stderr).contains("Type Mismatch"),
        "expected Type Mismatch from parallel streaming prefilter, got: {}",
        String::from_utf8_lossy(&err_out.stderr)
    );
    assert_eq!(
        String::from_utf8(err_out.stdout).unwrap(),
        "{\"tag\":\"10\"}\n",
        "rows before failing UNKNOWN row must still be emitted in parallel streaming mode"
    );
}

/// JSONL and CSV ISO-8601 / RFC 3339 string timestamps work in `time_bucket`, `date_part`,
/// and all datetime functions across row, 1-thread batch, and parallel batch pipelines,
/// including UTC (`Z`), non-UTC offsets (`+02:00`), `NULL`/`MISSING`, and invalid-input errors.
#[test]
fn jsonl_and_csv_iso_string_timestamps_work_in_time_bucket_and_date_part() {
    let rows = [
        r#"{"ts": "2026-07-11T00:03:45.123Z", "v": 1}"#,
        r#"{"ts": "2026-07-11 00:04:59Z", "v": 2}"#,
        r#"{"ts": "2026-07-11T02:06:10+02:00", "v": 3}"#,
        r#"{"ts": null, "v": 4}"#,
        r#"{"v": 5}"#,
    ];

    assert_jsonl_pipelines_match_expected(
        &rows,
        "select time_bucket('5m', ts) as b, date_part('hour', ts) as h, count(*) as n from it group by b, h order by b asc, h asc",
        serde_json::json!([
            {"b": "2026-07-11 00:00:00 +00:00", "h": 0.0, "n": 2},
            {"b": "2026-07-11 02:05:00 +02:00", "h": 2.0, "n": 1},
            // PartiQL §11.1.1 unifies NULL and MISSING group keys into a single NULL group.
            {"b": null, "h": null, "n": 2},
        ]),
    );

    assert_jsonl_pipelines_match_expected(
        &rows,
        "select v, year(ts) as y, to_unixtime(ts) as u from it where ts is not null and ts is not missing order by v asc",
        serde_json::json!([
            {"v": 1, "y": 2026, "u": 1783728225},
            {"v": 2, "y": 2026, "u": 1783728299},
            {"v": 3, "y": 2026, "u": 1783728370},
        ]),
    );

    // CSV source + 1T and 4T.
    let dir = tempfile::tempdir().unwrap();
    let csv_path = dir.path().join("ts.csv");
    std::fs::write(
        &csv_path,
        "ts,v\n2026-07-11T00:03:45Z,1\n2026-07-11T00:04:59Z,2\n2026-07-11T00:06:10Z,3\n",
    )
    .unwrap();
    for threads in ["1", "4"] {
        let out = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query",
                "--output",
                "json",
                "--threads",
                threads,
                "--table",
                &format!("it:csv={}", csv_path.display()),
                "select time_bucket('5m', ts) as b, count(*) as n from it group by b order by b asc",
            ])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "CSV ISO timestamp query failed at --threads {threads}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let actual: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(
            actual,
            serde_json::json!([
                {"b": "2026-07-11 00:00:00 +00:00", "n": 2},
                {"b": "2026-07-11 00:05:00 +00:00", "n": 1},
            ]),
            "threads {threads}"
        );
    }

    // Invalid timestamp string must raise an error across 1T and 4T.
    let bad_path = dir.path().join("bad_ts.jsonl");
    std::fs::write(
        &bad_path,
        "{\"ts\":\"2026-07-11T00:03:45Z\"}\n{\"ts\":\"not-a-timestamp\"}\n",
    )
    .unwrap();
    for threads in ["1", "4"] {
        let out = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query",
                "--output",
                "json",
                "--threads",
                threads,
                "--table",
                &format!("it:jsonl={}", bad_path.display()),
                "select time_bucket('5m', ts) as b from it",
            ])
            .output()
            .unwrap();
        assert!(
            !out.status.success(),
            "invalid ISO timestamp must fail at --threads {threads}, stdout: {}",
            String::from_utf8_lossy(&out.stdout)
        );
    }
}

/// Vectorized `WHERE` kernels for computed `LIKE`/`NOT LIKE`, `IN`/`NOT IN`, and
/// `IS [NOT] NULL/MISSING` agree identically with row execution across 1T and 4T.
#[test]
fn where_computed_like_in_and_is_null_match_across_pipelines() {
    let rows = [
        r#"{"id": 1, "method": "GET", "path": "/API/v1/users", "bytes": 100, "tag": "OK"}"#,
        r#"{"id": 2, "method": "POST", "path": "/api/v1/items", "bytes": 200, "tag": "ok"}"#,
        r#"{"id": 3, "method": "DELETE", "path": "/api/v1/items", "bytes": 100, "tag": "ok"}"#,
        r#"{"id": 4, "method": "GET", "path": "/api/v2/items", "bytes": 100, "tag": "ok"}"#,
        r#"{"id": 5, "method": "GET", "path": "/api/v1/items", "bytes": 150, "tag": "ok"}"#,
        r#"{"id": 6, "method": "GET", "path": "/api/v1/items", "bytes": 100, "tag": null}"#,
        r#"{"id": 7, "method": "GET", "path": "/api/v1/items", "bytes": 100}"#,
    ];

    assert_jsonl_pipelines_match_expected(
        &rows,
        "select id from it where lower(path) like '/api/v1/%' and lower(method) in ('get', 'post') and bytes * 2 in (200, 400) and lower(tag) is not null and lower(tag) is not missing order by id asc",
        serde_json::json!([
            {"id": 1},
            {"id": 2},
        ]),
    );

    assert_jsonl_pipelines_match_expected(
        &rows,
        "select id from it where lower(path) not like '/api/v1/%' or lower(tag) is null or lower(tag) is missing order by id asc",
        serde_json::json!([
            {"id": 4},
            {"id": 6},
            {"id": 7},
        ]),
    );
}

const ORDER_INPUT: &str = concat!(
    "{\"id\":\"a\",\"v\":1,\"n\":{\"x\":5},\"m\":{\"x\":3},\"k\":1}\n",
    "{\"id\":\"b\",\"v\":3,\"n\":{\"x\":9},\"m\":{\"x\":1},\"k\":2}\n",
    "{\"id\":\"c\",\"v\":2,\"n\":{\"x\":7},\"m\":{\"x\":2},\"k\":1}\n",
);

/// `Logq.runQuery_orderInput`: an ORDER BY path that is not an output column sorts by the input
/// row, as in SQL. A single name is an output column when the SELECT list has one by that name;
/// any other path is an input expression unless it is a selected path or starts with a column
/// selected under its own name. These queries used to sort by a path evaluated on the
/// projected row, where it was MISSING on every row, and returned the input order.
#[test]
fn order_by_sorts_by_input_columns_outside_the_select_list() {
    for (sql, expected) in [
        (
            "select id, v as w from it order by v desc",
            r#"[{"id":"b","w":3},{"id":"c","w":2},{"id":"a","w":1}]"#,
        ),
        (
            "select id, n.x from it order by n.x desc",
            r#"[{"id":"b","x":9},{"id":"c","x":7},{"id":"a","x":5}]"#,
        ),
        (
            "select id from it order by n.x desc",
            r#"[{"id":"b"},{"id":"c"},{"id":"a"}]"#,
        ),
        (
            "select id from it order by v desc limit 2",
            r#"[{"id":"b"},{"id":"c"}]"#,
        ),
        ("select id from it order by v desc limit 1 offset 1", r#"[{"id":"c"}]"#),
        (
            "select id from it order by v desc offset 1",
            r#"[{"id":"c"},{"id":"a"}]"#,
        ),
        (
            "select id, v + 1 from it order by k desc, v",
            r#"[{"id":"b","_2":4},{"id":"a","_2":2},{"id":"c","_2":3}]"#,
        ),
        // An output name shadows the input column of the same name only as a whole name: the
        // path `n.x` is the input's `n.x`, not the selected `m.x` (DuckDB and PostgreSQL agree).
        (
            "select id, m as n from it order by n.x",
            r#"[{"id":"a","n":{"x":3}},{"id":"c","n":{"x":2}},{"id":"b","n":{"x":1}}]"#,
        ),
        (
            "select v as id, id as v from it order by v",
            r#"[{"id":1,"v":"a"},{"id":3,"v":"b"},{"id":2,"v":"c"}]"#,
        ),
        // A repeated output name keeps its last value at its last position.
        (
            "select id as x, k, v as x from it order by n.x desc",
            r#"[{"k":2,"x":3},{"k":1,"x":2},{"k":1,"x":1}]"#,
        ),
        // DISTINCT sorts by a selected path, or a path into a column selected under its name.
        (
            "select distinct n from it order by n.x desc",
            r#"[{"n":{"x":9}},{"n":{"x":7}},{"n":{"x":5}}]"#,
        ),
        (
            "select distinct n.x from it order by n.x",
            r#"[{"x":5},{"x":7},{"x":9}]"#,
        ),
        // A grouped query sorts by a GROUP BY key named by its expression.
        (
            "select k as kk, count(*) as c from it group by k order by k desc",
            r#"[{"kk":2,"c":1},{"kk":1,"c":2}]"#,
        ),
        (
            "select n.x, count(*) as c from it group by n.x order by n.x desc",
            r#"[{"x":9,"c":1},{"x":7,"c":1},{"x":5,"c":1}]"#,
        ),
    ] {
        assert_all(ORDER_INPUT, sql, expected);
    }

    // Projecting the sort column away preserves MISSING vs NULL (IS MISSING distinguishes
    // them; PartiQL §8 makes IS NULL true for both).
    assert_all(
        concat!(
            "{\"id\":\"a\",\"v\":1,\"n\":{\"x\":5}}\n",
            "{\"id\":\"d\",\"n\":{\"x\":6}}\n",
            "{\"id\":\"e\",\"v\":null,\"n\":{\"x\":8}}\n",
            "{\"id\":\"c\",\"v\":2,\"n\":{\"x\":7}}\n",
        ),
        "with s as (select id, v as w from it order by n.x) select id, w is missing as m, w is null as u from s",
        concat!(
            r#"[{"id":"a","m":false,"u":false},{"id":"d","m":true,"u":true},"#,
            r#"{"id":"c","m":false,"u":false},{"id":"e","m":false,"u":true}]"#,
        ),
    );
}

/// An ORDER BY path that would sort `SELECT DISTINCT` rows, or the groups of an aggregate query,
/// by a value outside them is an error, as in SQL; it used to be MISSING on every row.
#[test]
fn order_by_outside_distinct_or_grouped_output_is_an_error() {
    for sql in [
        "select distinct id from it order by v",
        "select distinct id, m as n from it order by n.x",
        "select distinct k as x, v as x from it order by k",
        "select distinct lower(id) as l from it order by upper(id)",
    ] {
        assert_all_fail(ORDER_INPUT, sql, "must name a column of the SELECT DISTINCT list");
    }
    for sql in [
        "select k, count(*) as c from it group by k order by v",
        "select count(*) as c from it order by v",
        "select k, sum(v) as s from it group by k order by n.x",
    ] {
        assert_all_fail(ORDER_INPUT, sql, "must name an output column or a GROUP BY key");
    }
    // A column inside a GROUP BY expression is not a key by itself. The message names the column
    // that cannot be read: `k` in `upper(id) || k`, not `id`.
    for (sql, column) in [
        (
            "select upper(id) as u, count(*) as c from it group by upper(id) order by id",
            "id",
        ),
        (
            "select upper(id) as u, count(*) as c from it group by upper(id) order by lower(id)",
            "id",
        ),
        (
            "select upper(id) as u, count(*) as c from it group by upper(id) order by upper(id) || k",
            "k",
        ),
        ("select count(*) as c from it group by v + 1 order by v + 2", "v"),
        (
            "select count(*) as c from it group by v + 1 order by (v + 1) * n.x",
            "n.x",
        ),
        ("select count(*) as c from it order by v + 1", "v"),
    ] {
        let message =
            format!("ORDER BY `{column}` must name an output column or a GROUP BY key of the aggregate query");
        assert_all_fail(ORDER_INPUT, sql, &message);
    }
}

/// Groups that return the same row are one row after DISTINCT, so a key or an aggregate that is not
/// returned has no single value to sort it by. Such an aggregate used to be compared by DISTINCT as a
/// hidden column, which left the same row in the result several times.
#[test]
fn order_by_outside_the_rows_of_a_grouped_distinct_is_an_error() {
    for (sql, key) in [
        (
            "select distinct k from it group by k, v order by count(*), k",
            "count(*)",
        ),
        (
            "select distinct k from it group by k, v order by k, sum(v) * 2",
            "sum(v)",
        ),
        (
            "select distinct k from it group by k, v having sum(v) > 0 order by SUM(v)",
            "SUM(v)",
        ),
        (
            "select distinct k + 1 as j from it group by k order by max(n.x) desc limit 1",
            "max(n.x)",
        ),
        (
            "select distinct count(*) + 1 as c from it group by k order by count(distinct v + 1)",
            "count(distinct ...)",
        ),
    ] {
        let message = format!("ORDER BY `{key}` must name a column of the SELECT DISTINCT list");
        assert_all_fail(ORDER_INPUT, sql, &message);
    }
    for (sql, key) in [
        ("select distinct k from it group by k, v order by v", "v"),
        ("select distinct k from it group by k, v order by k, it.v * 2", "it.v"),
        ("select distinct count(*) as c from it group by n order by n.x", "n.x"),
        // Inside an expression `v` is the key, as without DISTINCT, and not the output column.
        ("select distinct 0 - v as v from it group by v order by v * 2", "v"),
        // Of a key that is an expression, the message names the first column.
        (
            "select distinct count(*) as c from it group by v + 1 order by v + 1",
            "v",
        ),
        // A key whose name a later column takes is not returned.
        (
            "select distinct k as x, count(*) as x from it group by k order by k",
            "k",
        ),
        (
            "select distinct upper(id) as x, count(*) as x from it group by upper(id) order by upper(id)",
            "id",
        ),
    ] {
        let message = format!("ORDER BY `{key}` needs a GROUP BY key that the SELECT DISTINCT list does not return");
        assert_all_fail(ORDER_INPUT, sql, &message);
    }
    assert_all_fail(
        ORDER_INPUT,
        "select distinct k + 1 as j from it group by k order by v",
        "ORDER BY `v` must name an output column or a GROUP BY key",
    );
}

/// Correlated subquery references (`outer_alias.col` inside a subquery whose `FROM` does not bind
/// `outer_alias`) are rejected at planning time rather than silently evaluating to `MISSING`.
#[test]
fn correlated_subqueries_are_rejected_while_non_correlated_succeed() {
    let dir = tempfile::tempdir().unwrap();
    let a_path = dir.path().join("a.jsonl");
    let b_path = dir.path().join("b.jsonl");
    std::fs::write(
        &a_path,
        "{\"id\":1,\"k\":\"x\",\"v\":10}\n{\"id\":2,\"k\":\"x\",\"v\":30}\n",
    )
    .unwrap();
    std::fs::write(&b_path, "{\"id\":10,\"k\":\"x\",\"v\":20}\n").unwrap();

    for sql in [
        "select a.id from a where a.v > (select avg(b.v) from b where b.k = a.k)",
        "select a.id from a where exists (select 1 from b where b.k = a.k and b.v > a.v)",
        "select a.id from a where a.v in (select b.v from b where b.k = a.k)",
        "select a.id from a as outer_a where outer_a.v > (select max(b.v) from b where b.k = outer_a.k)",
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query",
                "--output",
                "json",
                "--table",
                &format!("a:jsonl={}", a_path.display()),
                "--table",
                &format!("b:jsonl={}", b_path.display()),
                sql,
            ])
            .output()
            .unwrap();
        assert!(
            !out.status.success(),
            "correlated subquery `{sql}` should fail at planning time, got stdout: {}",
            String::from_utf8_lossy(&out.stdout)
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("correlated subquery"),
            "expected correlated subquery diagnostic for `{sql}`, got: {stderr}"
        );
    }

    // Non-correlated subquery over the same table name still succeeds.
    let ok = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--table",
            &format!("a:jsonl={}", a_path.display()),
            "select id from a where v >= (select max(v) from a)",
        ])
        .output()
        .unwrap();
    assert!(ok.status.success(), "{}", String::from_utf8_lossy(&ok.stderr));
    assert_eq!(String::from_utf8_lossy(&ok.stdout).trim(), r#"[{"id":2}]"#);

    // Correlated-subquery detection is strictly static at planning time (never data-, LIMIT-,
    // or row-order-dependent): a qualified path starting with an enclosing table alias is always
    // rejected as correlated, while qualifying an inner nested object with an explicit inner table
    // alias (`FROM r AS r ... r.n.x`) or using a distinct outer alias always succeeds.
    let it_path = dir.path().join("it.jsonl");
    let r_path = dir.path().join("r.jsonl");
    std::fs::write(&it_path, "{\"id\":1}\n{\"id\":3}\n{\"id\":5}\n").unwrap();
    std::fs::write(&r_path, "{\"n\":{\"x\":3}}\n{\"n\":{\"x\":5}}\n").unwrap();
    for bad_sql in [
        "select n.id from it as n where n.id in (select n.x from r)",
        "select n.id from it as n where n.id in (select n.x from r limit 1)",
        "select n.id from it as n where exists (select 1 from r where n.x = 3)",
        "select n.id from it as n where n.id = (select max(n.x) from r)",
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query",
                "--output",
                "json",
                "--table",
                &format!("it:jsonl={}", it_path.display()),
                "--table",
                &format!("r:jsonl={}", r_path.display()),
                bad_sql,
            ])
            .output()
            .unwrap();
        assert!(
            !out.status.success(),
            "static correlated rule must reject `{bad_sql}`, got stdout={}",
            String::from_utf8_lossy(&out.stdout)
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("correlated subquery"),
            "expected correlated subquery diagnostic for `{bad_sql}`, got: {stderr}"
        );
    }
    // Qualifying the inner nested object with an explicit inner alias (`r.n.x`) works across
    // all pipelines, regardless of LIMIT or row order.
    for (sql, expected) in [
        (
            "select n.id from it as n where n.id in (select r.n.x from r as r) order by n.id asc",
            serde_json::json!([{"id": 3}, {"id": 5}]),
        ),
        (
            "select n.id from it as n where n.id in (select r.n.x from r as r limit 1) order by n.id asc",
            serde_json::json!([{"id": 3}]),
        ),
        (
            "select n.id from it as n where exists (select 1 from r as r where r.n.x = 3) order by n.id asc",
            serde_json::json!([{"id": 1}, {"id": 3}, {"id": 5}]),
        ),
        (
            "select n.id from it as n where n.id = (select max(r.n.x) from r as r)",
            serde_json::json!([{"id": 5}]),
        ),
    ] {
        for threads in ["1", "4"] {
            let out = Command::new(env!("CARGO_BIN_EXE_logq"))
                .args([
                    "query",
                    "--output",
                    "json",
                    "--threads",
                    threads,
                    "--table",
                    &format!("it:jsonl={}", it_path.display()),
                    "--table",
                    &format!("r:jsonl={}", r_path.display()),
                    sql,
                ])
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "inner-qualified nested JSONL field subquery failed (threads={threads}) `{sql}`: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            let actual: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
            assert_eq!(actual, expected, "threads={threads} `{sql}`");
        }
    }
    // Also verify the row pipeline (`stdin` for `r`).
    let row_out = {
        let mut child = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query",
                "--output",
                "json",
                "--threads",
                "1",
                "--table",
                &format!("it:jsonl={}", it_path.display()),
                "--table",
                "r:jsonl=stdin",
                "select n.id from it as n where n.id in (select r.n.x from r as r) order by n.id asc",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(b"{\"n\":{\"x\":3}}\n{\"n\":{\"x\":5}}\n")
            .unwrap();
        child.wait_with_output().unwrap()
    };
    assert!(row_out.status.success(), "{}", String::from_utf8_lossy(&row_out.stderr));
    let row_actual: serde_json::Value = serde_json::from_slice(&row_out.stdout).unwrap();
    assert_eq!(row_actual, serde_json::json!([{"id": 3}, {"id": 5}]));
}

/// When row 0 fails at runtime in `--output json`, stdout must stay completely empty (never a
/// dangling `[`), across row, 1-thread batch, and parallel pipelines.
#[test]
fn row_zero_error_in_json_output_writes_no_dangling_bracket() {
    let input = "{\"v\": 10}\n{\"v\": 20}\n";
    for (threads, row, name) in PIPELINES {
        let out = query(input, "select lower(v) from it", threads, row);
        assert!(!out.status.success(), "{name}: expected runtime error");
        assert_eq!(
            String::from_utf8_lossy(&out.stdout),
            "",
            "{name}: row-0 error must not emit dangling `[`"
        );
    }
    // Empty result still emits `[]\n`.
    assert_all(input, "select v from it where v > 999", "[]");
}

/// `SELECT VALUE ... ORDER BY <input column>` must sort by the referenced input column
/// (just like `SELECT expr ... ORDER BY <input column>`) across row, batch, and parallel pipelines.
#[test]
fn select_value_order_by_input_column_sorts_across_all_pipelines() {
    let input = "{\"v\": \"b\", \"k\": 2}\n{\"v\": \"c\", \"k\": 3}\n{\"v\": \"a\", \"k\": 1}\n";
    for (threads, row, name) in PIPELINES {
        let out = query(input, "select value v from it order by k asc", threads, row);
        assert!(out.status.success(), "{name}: {}", String::from_utf8_lossy(&out.stderr));
        assert_eq!(
            String::from_utf8_lossy(&out.stdout).trim(),
            r#"[{"v":"a"},{"v":"b"},{"v":"c"}]"#,
            "{name}: SELECT VALUE ORDER BY asc"
        );

        let out_desc = query(input, "select value v from it order by k desc", threads, row);
        assert!(
            out_desc.status.success(),
            "{name}: {}",
            String::from_utf8_lossy(&out_desc.stderr)
        );
        assert_eq!(
            String::from_utf8_lossy(&out_desc.stdout).trim(),
            r#"[{"v":"c"},{"v":"b"},{"v":"a"}]"#,
            "{name}: SELECT VALUE ORDER BY desc"
        );

        let out_tuple = query(input, "select value {'item': v} from it order by k asc", threads, row);
        assert!(
            out_tuple.status.success(),
            "{name}: {}",
            String::from_utf8_lossy(&out_tuple.stderr)
        );
        assert_eq!(
            String::from_utf8_lossy(&out_tuple.stdout).trim(),
            r#"[{"item":"a"},{"item":"b"},{"item":"c"}]"#,
            "{name}: SELECT VALUE tuple ORDER BY asc"
        );
    }
}

/// When a grouped `SUM` overflows `i64` during finalization (or accumulation) on a later group,
/// BOTH row (`GroupByStream`) and batch (`BatchGroupByOperator`) pipelines must emit zero rows
/// and fail with the same overflow error.
#[test]
fn group_by_overflow_emits_no_partial_rows_on_row_or_batch() {
    let input = format!(
        "{{\"k\":\"ok\",\"v\":1}}\n{{\"k\":\"boom\",\"v\":{}}}\n{{\"k\":\"boom\",\"v\":1}}\n",
        i64::MAX
    );
    for (threads, row, name) in PIPELINES {
        let out = query(&input, "select k, sum(v) as s from it group by k", threads, row);
        assert!(!out.status.success(), "{name}: expected overflow error");
        assert_eq!(
            String::from_utf8_lossy(&out.stdout),
            "",
            "{name}: overflow during GROUP BY must not emit earlier groups"
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("64-bit integer range") || stderr.contains("overflow"),
            "{name}: expected overflow message, got: {stderr}"
        );
    }
}

/// `LIKE` patterns with >10,000 `%` wildcards share `LikeShape` and `%`-collapsing across row
/// and batch pipelines and succeed without hitting regex size limits.
#[test]
fn like_pattern_with_many_wildcards_matches_identically_on_row_and_batch() {
    let input = "{\"s\":\"alpha_omega\"}\n{\"s\":\"alpha_beta\"}\n{\"s\":\"gamma_omega\"}\n";
    let all_wildcards = "%".repeat(12_000);
    assert_all(
        input,
        &format!("select s from it where s like '{all_wildcards}'"),
        r#"[{"s":"alpha_omega"},{"s":"alpha_beta"},{"s":"gamma_omega"}]"#,
    );
    let prefix_wildcards = format!("alpha{}", "%".repeat(12_000));
    assert_all(
        input,
        &format!("select s from it where s like '{prefix_wildcards}'"),
        r#"[{"s":"alpha_omega"},{"s":"alpha_beta"}]"#,
    );
    let mid_wildcards = format!("alpha{}omega", "%".repeat(12_000));
    assert_all(
        input,
        &format!("select s from it where s like '{mid_wildcards}'"),
        r#"[{"s":"alpha_omega"}]"#,
    );
}

/// High-cardinality chunked gzip `GROUP BY` forced to spill mid-stream via `LOGQ_SPILL_GROUP_ROWS`
/// (without `--max-memory`, so `HighCardinalityTail` activates first) must flush `tail.states`
/// into the spill collector and preserve every single group.
#[test]
fn high_cardinality_tail_preserves_all_groups_when_chunked_spill_triggers() {
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use std::io::Write;

    let dir = tempfile::tempdir().unwrap();
    let gz_path = dir.path().join("high_card.jsonl.gz");
    let total_keys = 30_000usize;
    {
        let file = std::fs::File::create(&gz_path).unwrap();
        let mut enc = GzEncoder::new(file, Compression::fast());
        for i in 0..total_keys {
            writeln!(enc, "{{\"k\":\"key_{i:06}\",\"v\":1}}").unwrap();
        }
        enc.finish().unwrap();
    }

    let sql = "select k, sum(v) as s from it group by k";
    let unspilled = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "ndjson",
            "--threads",
            "4",
            "--table",
            &format!("it:jsonl={}", gz_path.display()),
            sql,
        ])
        .output()
        .unwrap();
    assert!(
        unspilled.status.success(),
        "unspilled failed: {}",
        String::from_utf8_lossy(&unspilled.stderr)
    );

    let spilled = Command::new(env!("CARGO_BIN_EXE_logq"))
        .env("LOGQ_SPILL_GROUP_ROWS", "6000")
        .args([
            "query",
            "--output",
            "ndjson",
            "--threads",
            "4",
            "--table",
            &format!("it:jsonl={}", gz_path.display()),
            sql,
        ])
        .output()
        .unwrap();
    assert!(
        spilled.status.success(),
        "spilled failed: {}",
        String::from_utf8_lossy(&spilled.stderr)
    );
    let spilled_lines = String::from_utf8_lossy(&spilled.stdout).lines().count();
    assert_eq!(spilled_lines, total_keys);
    assert_eq!(unspilled.stdout, spilled.stdout);
}

#[test]
fn modulo_operator_semantics_precedence_and_edge_cases_across_pipelines() {
    let rows = [
        r#"{"id": 1, "a": 7, "b": 3}"#,
        r#"{"id": 2, "a": -7, "b": 3}"#,
        r#"{"id": 3, "a": 7, "b": -3}"#,
        r#"{"id": 4, "a": -7, "b": -3}"#,
        r#"{"id": 5, "a": 10, "b": 0}"#,
        r#"{"id": 6, "a": -9223372036854775808, "b": -1}"#,
        r#"{"id": 7, "a": 5.5, "b": 2.0}"#,
        r#"{"id": 8, "a": 7, "b": 2.5}"#,
        r#"{"id": 9, "a": null, "b": 3}"#,
        r#"{"id": 10, "b": 3}"#,
    ];

    assert_jsonl_pipelines_match_expected(
        &rows,
        "select id, a % b as r from it order by id asc",
        serde_json::json!([
            {"id": 1, "r": 1},
            {"id": 2, "r": -1},
            {"id": 3, "r": 1},
            {"id": 4, "r": -1},
            {"id": 5, "r": null},
            {"id": 6, "r": 0},
            {"id": 7, "r": 1.5},
            {"id": 8, "r": 2.0},
            {"id": 9, "r": null},
            {"id": 10, "r": null},
        ]),
    );

    // Precedence: `%` shares multiplicative precedence with `*` and `/`, tighter than `+`/`-`.
    assert_jsonl_pipelines_match_expected(
        &[r#"{"a": 7, "b": 3}"#],
        "select 1 + a % b as p1, 10 - a % b as p2, 2 * a % b as p3, a % b * 2 as p4 from it",
        serde_json::json!([
            {"p1": 2, "p2": 9, "p3": 2, "p4": 2},
        ]),
    );

    // Vectorized WHERE filter with `%`.
    assert_jsonl_pipelines_match_expected(
        &[
            r#"{"n": 1}"#,
            r#"{"n": 2}"#,
            r#"{"n": 3}"#,
            r#"{"n": 4}"#,
            r#"{"n": 5}"#,
            r#"{"n": 6}"#,
        ],
        "select n from it where n % 2 = 0 order by n asc",
        serde_json::json!([{"n": 2}, {"n": 4}, {"n": 6}]),
    );
}

#[test]
fn order_by_arbitrary_expressions_across_aggregates_distinct_star_and_setops() {
    let rows = [
        r#"{"id": 1, "k": "Beta", "a": 1, "b": 9}"#,
        r#"{"id": 2, "k": "alpha", "a": 5, "b": 2}"#,
        r#"{"id": 3, "k": "Beta", "a": 2, "b": 8}"#,
        r#"{"id": 4, "k": "Gamma", "a": 10, "b": 1}"#,
        r#"{"id": 5, "k": "Beta", "a": 3, "b": 7}"#,
        r#"{"id": 6, "k": "alpha", "a": 4, "b": 6}"#,
    ];

    // 1. Aggregate in ORDER BY without selecting it (hidden aggregate stripped above LIMIT).
    assert_jsonl_pipelines_match_expected(
        &rows,
        "select k, sum(a) as total from it group by k order by count(*) desc, k asc limit 2",
        serde_json::json!([
            {"k": "Beta", "total": 6},
            {"k": "alpha", "total": 9},
        ]),
    );

    // 2. Aggregate in ORDER BY matching visible aggregate (reuses state).
    assert_jsonl_pipelines_match_expected(
        &rows,
        "select k, count(*) as c from it group by k order by count(*) desc, k asc",
        serde_json::json!([
            {"k": "Beta", "c": 3},
            {"k": "alpha", "c": 2},
            {"k": "Gamma", "c": 1},
        ]),
    );

    // 3. Shared hidden aggregate between HAVING and ORDER BY.
    assert_jsonl_pipelines_match_expected(
        &rows,
        "select k from it group by k having count(*) > 1 order by count(*) desc, k asc",
        serde_json::json!([
            {"k": "Beta"},
            {"k": "alpha"},
        ]),
    );

    // 4. Compound expression combining visible and hidden aggregates + expression over renamed group key.
    assert_jsonl_pipelines_match_expected(
        &rows,
        "select k as grp, sum(a) as total from it group by k order by sum(a) / count(*) desc, lower(k) asc",
        serde_json::json!([
            {"grp": "Gamma", "total": 10},
            {"grp": "alpha", "total": 9},
            {"grp": "Beta", "total": 6},
        ]),
    );

    // 5. Arithmetic and function expressions in non-aggregate ORDER BY + Top-N.
    assert_jsonl_pipelines_match_expected(
        &rows,
        "select id, a, b from it order by a + b desc, id asc limit 3",
        serde_json::json!([
            {"id": 4, "a": 10, "b": 1},
            {"id": 1, "a": 1, "b": 9},
            {"id": 3, "a": 2, "b": 8},
        ]),
    );

    // 6. SQL/PostgreSQL/DuckDB ORDER BY name binding:
    //    - bare column (`ORDER BY a`) resolves to the SELECT output alias (`0 - a`)
    //    - compound expression (`ORDER BY a + 0`) evaluates against the FROM input row (`a`)
    // 6. ORDER BY expression scoping:
    //    - Input column shadows same-named SELECT alias (`0 - a AS a ... ORDER BY a + 0` sorts by input `a`).
    //    - Bare column `ORDER BY a` still binds to output alias `a` (`-a`).
    //    - SELECT alias not present in input resolves in ORDER BY expression (`a + 1 AS s ... ORDER BY s * 2 + b`).
    //    - GROUP BY output alias (`ORDER BY total * 2`) still resolves in aggregate scope.
    assert_jsonl_pipelines_match_expected(
        &rows,
        "select id, a + 1 as s from it order by s * 2 + b desc, id asc limit 2",
        serde_json::json!([
            {"id": 4, "s": 11},
            {"id": 6, "s": 5},
        ]),
    );
    assert_jsonl_pipelines_match_expected(
        &rows,
        "select id, 0 - a as a from it order by a + 0 asc, id asc limit 2",
        serde_json::json!([
            {"id": 1, "a": -1},
            {"id": 3, "a": -2},
        ]),
    );
    assert_jsonl_pipelines_match_expected(
        &rows,
        "select id, 0 - a as a from it order by a asc, id asc limit 2",
        serde_json::json!([
            {"id": 4, "a": -10},
            {"id": 2, "a": -5},
        ]),
    );
    assert_jsonl_pipelines_match_expected(
        &rows,
        "select k, sum(a) as total from it group by k order by total * 2 desc",
        serde_json::json!([
            {"k": "Gamma", "total": 10},
            {"k": "alpha", "total": 9},
            {"k": "Beta", "total": 6},
        ]),
    );

    // 7. String function expression in ORDER BY and SELECT DISTINCT.
    assert_jsonl_pipelines_match_expected(
        &rows,
        "select distinct k from it order by lower(k) asc",
        serde_json::json!([
            {"k": "alpha"},
            {"k": "Beta"},
            {"k": "Gamma"},
        ]),
    );

    assert_jsonl_pipelines_match_expected(
        &rows,
        "select distinct a + b as s from it order by a + b desc",
        serde_json::json!([
            {"s": 11},
            {"s": 10},
            {"s": 7},
        ]),
    );

    // 8. SELECT * with expression ORDER BY must NOT leak hidden __order_* columns and must NOT
    //    clobber or strip a user JSON field literally named `__order_post_0`.
    assert_jsonl_pipelines_match_expected(
        &rows,
        "select * from it order by a * 10 - b desc limit 2",
        serde_json::json!([
            {"id": 4, "k": "Gamma", "a": 10, "b": 1},
            {"id": 2, "k": "alpha", "a": 5, "b": 2},
        ]),
    );
    let collision_rows = [
        "{\"id\":1,\"a\":2,\"__order_post_0\":\"keep-a\"}",
        "{\"id\":2,\"a\":9,\"__order_post_0\":\"keep-b\"}",
    ];
    assert_jsonl_pipelines_match_expected(
        &collision_rows,
        "select * from it order by a * 2 desc",
        serde_json::json!([
            {"id": 2, "a": 9, "__order_post_0": "keep-b"},
            {"id": 1, "a": 2, "__order_post_0": "keep-a"},
        ]),
    );

    // 9. Query::Ordered over UNION ALL with an ORDER BY expression.
    let dir = tempfile::tempdir().unwrap();
    let t1 = dir.path().join("t1.jsonl");
    let t2 = dir.path().join("t2.jsonl");
    std::fs::write(&t1, "{\"k\":\"a\",\"v\":3}\n{\"k\":\"b\",\"v\":1}\n").unwrap();
    std::fs::write(&t2, "{\"k\":\"c\",\"v\":5}\n{\"k\":\"d\",\"v\":2}\n").unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--table",
            &format!("t1:jsonl={}", t1.display()),
            "--table",
            &format!("t2:jsonl={}", t2.display()),
            "(select k, v from t1 union all select k, v from t2) order by v * -1 asc limit 2",
        ])
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    let actual: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(actual, serde_json::json!([{"k": "c", "v": 5}, {"k": "a", "v": 3}]));

    // 10. Reject ungrouped / non-distinct / non-aggregate / out-of-output ORDER BY keys cleanly.
    for (bad_sql, expected_err) in [
        ("select k from it group by k order by a + 1 desc", "ORDER BY"),
        ("select distinct k from it order by a + 1 desc", "DISTINCT"),
        (
            "select a from it order by count(*) desc",
            "ORDER BY aggregates require an explicit GROUP BY or an aggregate in SELECT",
        ),
        ("(select k from it) order by v", "must name an output column"),
        ("(select k from it) order by v + 1", "must name an output column"),
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args(["query", "--table", &format!("it:jsonl={}", t1.display()), bad_sql])
            .output()
            .unwrap();
        assert!(!out.status.success(), "expected failure for `{bad_sql}`");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains(expected_err),
            "query `{bad_sql}`: expected {expected_err:?} in {stderr:?}"
        );
    }

    // 11. Set-operation output takes the left branch's column names positionally (standard SQL /
    //     DuckDB): `ORDER BY x` and `ORDER BY 1` work on `select k as x ... union all select k as y`,
    //     while unknown or right-only names (`v`, `y`) are rejected.
    for good_setop_sql in [
        "select k as x from t1 union all select k as y from t2 order by x asc",
        "select k as x from t1 union all select k as y from t2 order by 1 asc",
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query",
                "--output",
                "json",
                "--table",
                &format!("t1:jsonl={}", t1.display()),
                "--table",
                &format!("t2:jsonl={}", t2.display()),
                good_setop_sql,
            ])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "expected success for `{good_setop_sql}`: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let actual: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(
            actual,
            serde_json::json!([{"x": "a"}, {"x": "b"}, {"x": "c"}, {"x": "d"}]),
            "`{good_setop_sql}`"
        );
    }
    for bad_setop_sql in [
        "select k from t1 union all select k from t2 order by v",
        "select k as x from t1 union all select k as y from t2 order by y",
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query",
                "--table",
                &format!("t1:jsonl={}", t1.display()),
                "--table",
                &format!("t2:jsonl={}", t2.display()),
                bad_setop_sql,
            ])
            .output()
            .unwrap();
        assert!(!out.status.success(), "expected failure for `{bad_setop_sql}`");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("ORDER BY"),
            "query `{bad_setop_sql}`: expected ORDER BY diagnostic in {stderr:?}"
        );
    }
}

#[test]
fn batch_a_correctness_and_safety_regressions() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("it.jsonl");
    let rows: &[&str] = &[
        "{\"a\":1,\"b\":20,\"k\":\"x\",\"_2\":999,\"arr\":[3,1],\"s\":\"b,a\",\"casewhen\":7,\"ts\":\"2026-04-07T10:13:47Z\"}",
        "{\"a\":3,\"b\":10,\"k\":\"y\",\"_2\":888,\"arr\":[1,2],\"s\":\"a,b\",\"casewhen\":8,\"ts\":\"2026-04-07T10:18:10Z\"}",
        "{\"a\":2,\"b\":30,\"k\":\"x\",\"_2\":777,\"arr\":[2,9],\"s\":\"c,d\",\"casewhen\":9,\"ts\":\"2026-04-07T11:02:00Z\"}",
    ];
    std::fs::write(&data, format!("{}\n", rows.join("\n"))).unwrap();

    // 1. Empty FROM clause must return a clean parse error, never panic (exit 101).
    for bad in ["select 1 from ", "select 1 from ;", "select arr[-1] from it"] {
        let out = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args(["query", "--table", &format!("it:jsonl={}", data.display()), bad])
            .output()
            .unwrap();
        assert!(!out.status.success(), "expected failure for `{bad}`");
        assert_ne!(out.status.code(), Some(101), "parser panicked on `{bad}`");
    }

    // 2. SELECT VALUE desugars BETWEEN / COALESCE / NULLIF in all constructor forms.
    assert_jsonl_pipelines_match_expected(
        rows,
        "select value a between 1 and 2 from it",
        serde_json::json!([{"_value": true}, {"_value": false}, {"_value": true}]),
    );
    assert_jsonl_pipelines_match_expected(
        rows,
        "select value {'ok': a between 2 and 3, 'n': nullif(a, 2)} from it",
        serde_json::json!([
            {"ok": false, "n": 1},
            {"ok": true, "n": 3},
            {"ok": true, "n": null},
        ]),
    );
    assert_jsonl_pipelines_match_expected(
        rows,
        "select value [coalesce(null, a)] from it",
        serde_json::json!([{"_1": 1}, {"_1": 3}, {"_1": 2}]),
    );

    // 3. format_number keeps exact i64 precision and rejects huge decimal places without OOM.
    assert_jsonl_pipelines_match_expected(
        &["{\"n\":9223372036854775807}"],
        "select format_number(n, 0) as s0, format_number(n, 2) as s2 from it",
        serde_json::json!([{"s0": "9223372036854775807", "s2": "9223372036854775807.00"}]),
    );
    let huge = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--table",
            &format!("it:jsonl={}", data.display()),
            "select format_number(1, 9223372036854775807) from it",
        ])
        .output()
        .unwrap();
    assert!(!huge.status.success());

    // 4. Positional ORDER BY 1, 2 and GROUP BY 1, 2 (including aggregate before key).
    assert_jsonl_pipelines_match_expected(
        rows,
        "select a, b from it order by 1 desc",
        serde_json::json!([{"a": 3, "b": 10}, {"a": 2, "b": 30}, {"a": 1, "b": 20}]),
    );
    assert_jsonl_pipelines_match_expected(
        rows,
        "select k, count(*) as c from it group by 1 order by 2 desc, 1 asc",
        serde_json::json!([{"k": "x", "c": 2}, {"k": "y", "c": 1}]),
    );
    assert_jsonl_pipelines_match_expected(
        rows,
        "select count(*) as c, k from it group by k order by 1 desc",
        serde_json::json!([{"k": "x", "c": 2}, {"k": "y", "c": 1}]),
    );

    // 5. dedup_groupby_map_projections must not shift anonymous projections onto user `_2`.
    assert_jsonl_pipelines_match_expected(
        rows,
        "select min(a) as mn, max(a) as mx, avg(a) as av, min(_2) as m2, sum(a + 1) as s from it",
        serde_json::json!([{"mn": 1, "mx": 3, "av": 2.0, "m2": 777, "s": 9}]),
    );

    // 6. Set operation with differing branch column names aligns positionally to left branch names
    //    (standard SQL / DuckDB): `ORDER BY a` sorts rows from both branches under column `a`.
    let t1 = dir.path().join("t1.jsonl");
    let t2 = dir.path().join("t2.jsonl");
    std::fs::write(&t1, "{\"a\":10}\n").unwrap();
    std::fs::write(&t2, "{\"b\":20}\n").unwrap();
    let union_out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--table",
            &format!("t1:jsonl={}", t1.display()),
            "--table",
            &format!("t2:jsonl={}", t2.display()),
            "(select a from t1 union all select b from t2) order by a * 2 desc",
        ])
        .output()
        .unwrap();
    assert!(
        union_out.status.success(),
        "{}",
        String::from_utf8_lossy(&union_out.stderr)
    );
    let union_json: serde_json::Value = serde_json::from_slice(&union_out.stdout).unwrap();
    assert_eq!(union_json, serde_json::json!([{"a": 20}, {"a": 10}]));

    // 7. GROUP AS with HAVING (unaliased aggregate slot alignment) and GROUP AS alias (`g AS grp`).
    let gas_out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--table",
            &format!("it:jsonl={}", data.display()),
            "select k, g, count(*) from it group by k group as g having count(*) > 1",
        ])
        .output()
        .unwrap();
    assert!(gas_out.status.success(), "{}", String::from_utf8_lossy(&gas_out.stderr));
    let gas_json: serde_json::Value = serde_json::from_slice(&gas_out.stdout).unwrap();
    let gas_rows = gas_json.as_array().unwrap();
    assert_eq!(gas_rows.len(), 1);
    assert_eq!(gas_rows[0]["k"], serde_json::json!("x"));
    assert_eq!(gas_rows[0]["_3"], serde_json::json!(2));

    let gas_alias_out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--table",
            &format!("it:jsonl={}", data.display()),
            "select k, g as grp from it group by k group as g order by k asc",
        ])
        .output()
        .unwrap();
    assert!(
        gas_alias_out.status.success(),
        "{}",
        String::from_utf8_lossy(&gas_alias_out.stderr)
    );
    let gas_alias_json: serde_json::Value = serde_json::from_slice(&gas_alias_out.stdout).unwrap();
    assert_eq!(gas_alias_json.as_array().unwrap().len(), 2);
    assert!(gas_alias_json[0].get("grp").is_some());

    // 8. Identifier starting with `case`, array/computed ORDER BY, scalar function fixes, case-insensitive units.
    assert_jsonl_pipelines_match_expected(
        rows,
        "select casewhen from it order by arr[0] asc",
        serde_json::json!([{"casewhen": 8}, {"casewhen": 9}, {"casewhen": 7}]),
    );
    assert_jsonl_pipelines_match_expected(
        rows,
        "select distinct arr from it order by arr[0] asc",
        serde_json::json!([{"arr": [1, 2]}, {"arr": [2, 9]}, {"arr": [3, 1]}]),
    );
    assert_jsonl_pipelines_match_expected(
        rows,
        "select split(s, ',') as parts from it order by parts[0] asc",
        serde_json::json!([
            {"parts": ["a", "b"]},
            {"parts": ["b", "a"]},
            {"parts": ["c", "d"]},
        ]),
    );
    assert_jsonl_pipelines_match_expected(
        &["{\"j\":\"{\\\"a\\\":[10,20]}\",\"xs\":[\"b\",\"a\",\"c\"],\"ts\":\"2026-04-07T10:13:47Z\"}"],
        "select try_cast('true', 'bool') as b1, try_cast(1, 'bool') as b2, \
         array_min(xs) as amin, array_max(xs) as amax, \
         json_format(xs) as jf_arr, json_format('hi') as jf_str, \
         date_part('YEAR', ts) as yr, date_trunc('DAY', ts) as dtr, \
         time_bucket('5 MINUTES', ts) as tb, date_diff('HOUR', ts, date_add('HOUR', 2, ts)) as dd from it",
        serde_json::json!([{
            "b1": true,
            "b2": null,
            "amin": "a",
            "amax": "c",
            "jf_arr": "[\"b\",\"a\",\"c\"]",
            "jf_str": "\"hi\"",
            "yr": 2026.0,
            "dtr": "2026-04-07 00:00:00 +00:00",
            "tb": "2026-04-07 10:10:00 +00:00",
            "dd": 2,
        }]),
    );
    for bad_path in ["$.a[-1]", "$.a[foo]", "$[*]"] {
        let out = query_tables(
            &[("it", "{\"j\":\"{\\\"a\\\":[10,20]}\"}\n", false)],
            &format!("select json_extract(j, '{bad_path}') from it"),
            1,
            "query",
        );
        assert!(!out.status.success(), "expected error for bad JSONPath `{bad_path}`");
    }

    // 9. Plan-time validation rejections (stray aggregates, unknown column on SELECT * ORDER BY,
    //    correlated Query::Ordered subquery, bad ordinals, COALESCE/NULLIF with *, bad try_cast type,
    //    DISTINCT + WITHIN GROUP, bogus GROUP AS alias).
    let elb_path = std::path::Path::new("data/AWSELB.log");
    let elb_bad = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--table",
            &format!("elb:elb={}", elb_path.display()),
            "select * from elb order by timestmp",
        ])
        .output()
        .unwrap();
    assert!(!elb_bad.status.success());
    assert!(
        String::from_utf8_lossy(&elb_bad.stderr).contains("unknown column `timestmp`"),
        "{}",
        String::from_utf8_lossy(&elb_bad.stderr)
    );

    for bad_sql in [
        "select a from it where count(*) > 1",
        "select group_as(a) from it",
        "select abs(a) within group (order by a) from it",
        "select percentile_disc(distinct 0.5) within group (order by a) from it",
        "select coalesce(*, 1) from it",
        "select nullif(*, 1) from it",
        "select try_cast(a, 'bogus_type') from it",
        "select k, 123 as g from it group by k group as g",
        "select a from it order by 0",
        "select a from it order by 2",
        "select a from it order by 2.0",
        "select * from it order by 1",
        "select a, count(*) from it group by 2",
        "select a, count(*) from it group by 2.0",
        "select * from it group by 1",
        "select a from it as o where a in ((select a from it) order by o.a)",
        "(select a from it union all select a from it) order by count(*)",
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args(["query", "--table", &format!("it:jsonl={}", data.display()), bad_sql])
            .output()
            .unwrap();
        assert!(!out.status.success(), "expected failure for `{bad_sql}`");
        assert_ne!(out.status.code(), Some(101), "panicked on `{bad_sql}`");
    }
}

#[test]
fn batch_b_part1_memory_spill_explain_and_parallel_shards() {
    let dir = tempfile::tempdir().unwrap();

    // 1. Nested sort key (`ORDER BY obj.b LIMIT ...`) runs on batch and spills cleanly under 256KiB.
    let nested_path = dir.path().join("nested.jsonl");
    let mut nested_rows = String::new();
    for i in 0..3_000usize {
        let key = (i * 7919) % 3_000;
        let pad = "p".repeat(120);
        nested_rows.push_str(&format!("{{\"id\":{i},\"obj\":{{\"b\":{key}}},\"pad\":\"{pad}\"}}\n"));
    }
    std::fs::write(&nested_path, &nested_rows).unwrap();
    let nested_sql = "select id, obj from it order by obj.b asc limit 25";

    let explain_nested = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "explain",
            "--max-memory",
            "256KiB",
            "--table",
            &format!("it:jsonl={}", nested_path.display()),
            nested_sql,
        ])
        .output()
        .unwrap();
    assert!(explain_nested.status.success());
    let explain_nested_text = String::from_utf8_lossy(&explain_nested.stdout);
    assert!(
        explain_nested_text.contains("pipeline: batch"),
        "nested ORDER BY should run on batch:\n{explain_nested_text}"
    );

    let unbudgeted = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--threads",
            "1",
            "--table",
            &format!("it:jsonl={}", nested_path.display()),
            nested_sql,
        ])
        .output()
        .unwrap();
    assert!(unbudgeted.status.success());
    for threads in ["1", "4"] {
        let budgeted = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query",
                "--output",
                "json",
                "--threads",
                threads,
                "--max-memory",
                "256KiB",
                "--table",
                &format!("it:jsonl={}", nested_path.display()),
                nested_sql,
            ])
            .output()
            .unwrap();
        assert!(
            budgeted.status.success(),
            "nested top-N spill failed (threads={threads}): {}",
            String::from_utf8_lossy(&budgeted.stderr)
        );
        assert_eq!(budgeted.stdout, unbudgeted.stdout, "threads={threads}");
    }

    // 2. Ungrouped COUNT(DISTINCT), SUM(DISTINCT), AVG(DISTINCT), PERCENTILE_DISC spill under 256KiB.
    let ungrouped_path = dir.path().join("ungrouped.jsonl");
    let mut ungrouped_rows = String::new();
    for i in 0..4_000i64 {
        let v = (i * 37) % 1_500;
        ungrouped_rows.push_str(&format!(
            "{{\"s\":\"key_{:06}_{}\",\"v\":{}}}\n",
            i % 2_000,
            "x".repeat(40),
            v
        ));
    }
    std::fs::write(&ungrouped_path, &ungrouped_rows).unwrap();
    let ungrouped_sql = "select count(*) as n, count(distinct s) as cd, sum(distinct v) as sd, \
                         avg(distinct v) as ad, percentile_disc(0.9) within group (order by v) as p90 from it";
    let expected_ungrouped = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--threads",
            "1",
            "--table",
            &format!("it:jsonl={}", ungrouped_path.display()),
            ungrouped_sql,
        ])
        .output()
        .unwrap();
    assert!(expected_ungrouped.status.success());
    for threads in ["1", "4"] {
        let spilled = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query",
                "--output",
                "json",
                "--threads",
                threads,
                "--max-memory",
                "256KiB",
                "--table",
                &format!("it:jsonl={}", ungrouped_path.display()),
                ungrouped_sql,
            ])
            .output()
            .unwrap();
        assert!(
            spilled.status.success(),
            "ungrouped spill failed (threads={threads}): {}",
            String::from_utf8_lossy(&spilled.stderr)
        );
        assert_eq!(
            spilled.stdout, expected_ungrouped.stdout,
            "ungrouped spill mismatch (threads={threads})"
        );
    }

    // 3. `explain --max-memory` aligns with execution for LIMIT over HashJoin, and
    //    `explain --analyze` reports children of BatchSetFilterOperator and GraceHashJoinOperator.
    let left_path = dir.path().join("jl.jsonl");
    let right_path = dir.path().join("jr.jsonl");
    let mut jl = String::new();
    let mut jr = String::new();
    for i in 0..60 {
        jl.push_str(&format!("{{\"k\":{i},\"lv\":\"{}\"}}\n", "l".repeat(32)));
        jr.push_str(&format!("{{\"k\":{i},\"rv\":\"{}\"}}\n", "r".repeat(32)));
    }
    std::fs::write(&left_path, &jl).unwrap();
    std::fs::write(&right_path, &jr).unwrap();

    let explain_join = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "explain",
            "--max-memory",
            "256KiB",
            "--table",
            &format!("a:jsonl={}", left_path.display()),
            "--table",
            &format!("b:jsonl={}", right_path.display()),
            "select a.k, b.rv from a join b on a.k = b.k limit 5",
        ])
        .output()
        .unwrap();
    assert!(explain_join.status.success());
    let explain_join_text = String::from_utf8_lossy(&explain_join.stdout);
    assert!(
        explain_join_text.contains("pipeline: batch"),
        "LIMIT over budgeted HashJoin should predict batch:\n{explain_join_text}"
    );

    let analyze_grace = Command::new(env!("CARGO_BIN_EXE_logq"))
        .env("LOGQ_SPILL_JOIN_ROWS", "5")
        .args([
            "explain",
            "--analyze",
            "--max-memory",
            "1MiB",
            "--table",
            &format!("a:jsonl={}", left_path.display()),
            "--table",
            &format!("b:jsonl={}", right_path.display()),
            "select a.k, b.rv from a join b on a.k = b.k",
        ])
        .output()
        .unwrap();
    assert!(
        analyze_grace.status.success(),
        "{}",
        String::from_utf8_lossy(&analyze_grace.stderr)
    );
    let analyze_grace_text = String::from_utf8_lossy(&analyze_grace.stdout);
    assert!(
        analyze_grace_text.contains("GraceHashJoinOperator") && analyze_grace_text.matches("BatchScan").count() >= 2,
        "GraceHashJoinOperator should expose both children in explain --analyze:\n{analyze_grace_text}"
    );

    let analyze_setop = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "explain",
            "--analyze",
            "--table",
            &format!("a:jsonl={}", left_path.display()),
            "--table",
            &format!("b:jsonl={}", right_path.display()),
            "select k from a intersect select k from b",
        ])
        .output()
        .unwrap();
    assert!(analyze_setop.status.success());
    let analyze_setop_text = String::from_utf8_lossy(&analyze_setop.stdout);
    assert!(
        analyze_setop_text.contains("BatchSetFilterOperator") && analyze_setop_text.matches("BatchScan").count() >= 2,
        "BatchSetFilterOperator should expose both children in explain --analyze:\n{analyze_setop_text}"
    );

    // 4. Spilled BatchDistinctOperator & BatchSetFilterOperator preserve LIMIT prefix before a late failing row.
    let err_path = dir.path().join("late_err.jsonl");
    let mut err_rows = String::new();
    for i in 0..40 {
        err_rows.push_str(&format!("{{\"k\":{i},\"s\":\"{i}\"}}\n"));
    }
    err_rows.push_str("{\"k\":999,\"s\":\"not_an_int\"}\n");
    std::fs::write(&err_path, &err_rows).unwrap();

    let spilled_distinct_lim = Command::new(env!("CARGO_BIN_EXE_logq"))
        .env("LOGQ_SPILL_DISTINCT_ROWS", "5")
        .args([
            "query",
            "--output",
            "json",
            "--threads",
            "1",
            "--max-memory",
            "1MiB",
            "--table",
            &format!("it:jsonl={}", err_path.display()),
            "select distinct cast(s as int) as n from it limit 10",
        ])
        .output()
        .unwrap();
    assert!(
        spilled_distinct_lim.status.success(),
        "spilled DISTINCT + LIMIT should not surface error after satisfied limit: {}",
        String::from_utf8_lossy(&spilled_distinct_lim.stderr)
    );
    let distinct_json: serde_json::Value = serde_json::from_slice(&spilled_distinct_lim.stdout).unwrap();
    assert_eq!(distinct_json.as_array().unwrap().len(), 10);

    let spilled_setop_lim = Command::new(env!("CARGO_BIN_EXE_logq"))
        .env("LOGQ_SPILL_SETOP_ROWS", "5")
        .args([
            "query",
            "--output",
            "json",
            "--threads",
            "1",
            "--max-memory",
            "1MiB",
            "--table",
            &format!("a:jsonl={}", err_path.display()),
            "--table",
            &format!("b:jsonl={}", right_path.display()),
            "(select cast(s as int) as k from a intersect select k from b) limit 10",
        ])
        .output()
        .unwrap();
    assert!(
        spilled_setop_lim.status.success(),
        "spilled INTERSECT + LIMIT should not surface error after satisfied limit: {}",
        String::from_utf8_lossy(&spilled_setop_lim.stderr)
    );
    let setop_json: serde_json::Value = serde_json::from_slice(&spilled_setop_lim.stdout).unwrap();
    assert_eq!(setop_json.as_array().unwrap().len(), 10);

    // 5. Multi-file fixed-format ELB shards scan in parallel via `FixedFiles` and match single-file × 2.
    let elb = std::path::Path::new("data/AWSELB.log");
    let shard1 = dir.path().join("elb_shard1.log");
    let shard2 = dir.path().join("elb_shard2.log");
    std::fs::copy(elb, &shard1).unwrap();
    std::fs::copy(elb, &shard2).unwrap();
    let single_elb = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--threads",
            "1",
            "--table",
            &format!("elb:elb={}", shard1.display()),
            "select count(*) as n from elb",
        ])
        .output()
        .unwrap();
    assert!(single_elb.status.success());
    let single_n = serde_json::from_slice::<serde_json::Value>(&single_elb.stdout).unwrap()[0]["n"]
        .as_i64()
        .unwrap();

    for threads in ["1", "4"] {
        let multi_elb = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query",
                "--output",
                "json",
                "--threads",
                threads,
                "--table",
                &format!("elb:elb={},{}", shard1.display(), shard2.display()),
                "select count(*) as n from elb",
            ])
            .output()
            .unwrap();
        assert!(
            multi_elb.status.success(),
            "multi-file ELB failed (threads={threads}): {}",
            String::from_utf8_lossy(&multi_elb.stderr)
        );
        let multi_n = serde_json::from_slice::<serde_json::Value>(&multi_elb.stdout).unwrap()[0]["n"]
            .as_i64()
            .unwrap();
        assert_eq!(multi_n, single_n * 2, "threads={threads}");
    }
    let multi_elb_analyze = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "explain",
            "--analyze",
            "--threads",
            "4",
            "--table",
            &format!("elb:elb={},{}", shard1.display(), shard2.display()),
            "select elb_status_code, count(*) as n from elb group by elb_status_code",
        ])
        .output()
        .unwrap();
    assert!(multi_elb_analyze.status.success());
    let multi_elb_text = String::from_utf8_lossy(&multi_elb_analyze.stdout);
    assert!(
        multi_elb_text.contains("source FixedFiles"),
        "multi-file ELB should run on parallel FixedFiles source:\n{multi_elb_text}"
    );
}

#[test]
fn batch_b_part2_sql_ergonomics_across_pipelines() {
    // 1. Unary `-` and `+` operators (precedence, double negation, i64::MIN, float -0.0, errors).
    let num_rows = &[
        r#"{"a":3,"b":4,"f":1.5,"s":"hi"}"#,
        r#"{"a":-2,"b":5,"f":-2.5,"s":"bye"}"#,
        r#"{"a":null,"b":1,"f":null,"s":"ok"}"#,
    ];
    assert_jsonl_pipelines_match_expected(
        num_rows,
        "select -a as na, +a as pa, -(a + b) as nab, - -a as dda, -a * 2 as m1, a * -b as m2, \
         -f as nf, +f as pf, +5 as p5, -9223372036854775808 as imin from it",
        serde_json::json!([
            {"na": -3, "pa": 3, "nab": -7, "dda": 3, "m1": -6, "m2": -12, "nf": -1.5, "pf": 1.5, "p5": 5, "imin": i64::MIN},
            {"na": 2, "pa": -2, "nab": -3, "dda": -2, "m1": 4, "m2": 10, "nf": 2.5, "pf": -2.5, "p5": 5, "imin": i64::MIN},
            {"na": null, "pa": null, "nab": null, "dda": null, "m1": null, "m2": null, "nf": null, "pf": null, "p5": 5, "imin": i64::MIN},
        ]),
    );
    // Overflow on `-i64::MIN` and type error on `+'str'` and plan error on `WHERE -a`.
    let dir = tempfile::tempdir().unwrap();
    let min_path = dir.path().join("min.jsonl");
    std::fs::write(&min_path, format!("{{\"a\":{},\"s\":\"abc\"}}\n", i64::MIN)).unwrap();
    for bad_sql in [
        "select -a from it",
        "select +s from it",
        "select -s from it",
        "select a from it where -a",
    ] {
        for threads in ["1", "4"] {
            let out = Command::new(env!("CARGO_BIN_EXE_logq"))
                .args([
                    "query",
                    "--threads",
                    threads,
                    "--table",
                    &format!("it:jsonl={}", min_path.display()),
                    bad_sql,
                ])
                .output()
                .unwrap();
            assert!(
                !out.status.success(),
                "expected error for `{bad_sql}` (threads={threads})"
            );
            assert_ne!(out.status.code(), Some(101), "panicked on `{bad_sql}`");
        }
    }

    // 2. ILIKE / NOT ILIKE (ASCII exact/prefix/suffix/contains/underscore, Unicode, NULL/MISSING, WHERE & SELECT).
    let like_rows = &[
        r#"{"id":1,"s":"Hello World"}"#,
        r#"{"id":2,"s":"HELLO"}"#,
        r#"{"id":3,"s":"Café Noir"}"#,
        r#"{"id":4,"s":null}"#,
        r#"{"id":5}"#,
    ];
    assert_jsonl_pipelines_match_expected(
        like_rows,
        "select id from it where s ilike 'hello%' order by id",
        serde_json::json!([{"id": 1}, {"id": 2}]),
    );
    assert_jsonl_pipelines_match_expected(
        like_rows,
        "select id from it where s ilike '%WORLD' order by id",
        serde_json::json!([{"id": 1}]),
    );
    assert_jsonl_pipelines_match_expected(
        like_rows,
        "select id from it where s ilike '%llo w%' order by id",
        serde_json::json!([{"id": 1}]),
    );
    assert_jsonl_pipelines_match_expected(
        like_rows,
        "select id from it where s ilike 'café%' order by id",
        serde_json::json!([{"id": 3}]),
    );
    assert_jsonl_pipelines_match_expected(
        like_rows,
        "select id from it where s not ilike 'hello%' order by id",
        serde_json::json!([{"id": 3}]),
    );
    assert_jsonl_pipelines_match_expected(
        like_rows,
        "select id, s ilike 'h_llo' as m1, s not ilike '%noir' as m2 from it order by id",
        serde_json::json!([
            {"id": 1, "m1": false, "m2": true},
            {"id": 2, "m1": true, "m2": true},
            {"id": 3, "m1": false, "m2": false},
            {"id": 4, "m1": null, "m2": null},
            {"id": 5, "m1": null, "m2": null},
        ]),
    );

    // 3. Compound SELECT aggregate expressions (grouped, ungrouped, HAVING, ORDER BY alias/ordinal/agg, DISTINCT).
    let agg_rows = &[
        r#"{"k":"a","v":10,"err":1}"#,
        r#"{"k":"a","v":20,"err":0}"#,
        r#"{"k":"b","v":5,"err":1}"#,
        r#"{"k":"b","v":7,"err":1}"#,
        r#"{"k":"c","v":100,"err":0}"#,
    ];
    assert_jsonl_pipelines_match_expected(
        agg_rows,
        "select round(avg(v), 2) as r, sum(err) * 100.0 / count(*) as pct, -sum(v) as neg_sum from it",
        serde_json::json!([{"r": 28.4, "pct": 60.0, "neg_sum": -142}]),
    );
    assert_jsonl_pipelines_match_expected(
        agg_rows,
        "select k, upper(k) as uk, round(avg(v), 2) as r, sum(err) * 100.0 / count(*) as pct \
         from it group by k having count(*) > 1 order by pct desc",
        serde_json::json!([
            {"k": "b", "uk": "B", "r": 6.0, "pct": 100.0},
            {"k": "a", "uk": "A", "r": 15.0, "pct": 50.0},
        ]),
    );
    assert_jsonl_pipelines_match_expected(
        agg_rows,
        "select k, sum(v) * 2 as doubled from it group by 1 order by 2 desc",
        serde_json::json!([
            {"k": "c", "doubled": 200},
            {"k": "a", "doubled": 60},
            {"k": "b", "doubled": 24},
        ]),
    );
    assert_jsonl_pipelines_match_expected(
        agg_rows,
        "select k, round(avg(v), 1) as r from it group by k order by avg(v) asc, count(*) desc",
        serde_json::json!([
            {"k": "b", "r": 6.0},
            {"k": "a", "r": 15.0},
            {"k": "c", "r": 100.0},
        ]),
    );
    assert_jsonl_pipelines_match_expected(
        agg_rows,
        "select distinct sum(err) * 10 as score from it group by k order by score asc",
        serde_json::json!([{"score": 0}, {"score": 10}, {"score": 20}]),
    );
    assert_jsonl_pipelines_match_expected(
        agg_rows,
        "select coalesce(sum(v), 0) as total from it where v > 9999",
        serde_json::json!([{"total": 0}]),
    );
    // Reject nested aggregates and ungrouped columns in compound aggregate expressions.
    let agg_path = dir.path().join("agg.jsonl");
    std::fs::write(&agg_path, agg_rows.join("\n") + "\n").unwrap();
    for bad_agg in [
        "select sum(avg(v)) from it",
        "select v + count(*) from it",
        "select k, v + count(*) from it group by k",
        "select k, upper(v), count(*) from it group by k",
        "select *, sum(v) + 1 from it group by k",
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args(["query", "--table", &format!("it:jsonl={}", agg_path.display()), bad_agg])
            .output()
            .unwrap();
        assert!(!out.status.success(), "expected error for `{bad_agg}`");
        assert_ne!(out.status.code(), Some(101), "panicked on `{bad_agg}`");
    }

    // 4. ORDER BY ... NULLS FIRST | NULLS LAST (full sort, top-N, multi-key, GROUP BY top-N, external spill).
    let null_rows = &[
        r#"{"id":1,"v":20,"k":"b"}"#,
        r#"{"id":2,"v":null,"k":"a"}"#,
        r#"{"id":3,"v":10,"k":"a"}"#,
        r#"{"id":4,"k":"b"}"#,
        r#"{"id":5,"v":30,"k":"a"}"#,
        r#"{"id":6,"v":null,"k":"c"}"#,
    ];
    assert_jsonl_pipelines_match_expected(
        null_rows,
        "select id, v from it order by v asc nulls first, id asc",
        serde_json::json!([
            {"id": 2, "v": null},
            {"id": 4, "v": null},
            {"id": 6, "v": null},
            {"id": 3, "v": 10},
            {"id": 1, "v": 20},
            {"id": 5, "v": 30},
        ]),
    );
    assert_jsonl_pipelines_match_expected(
        null_rows,
        "select id, v from it order by v desc nulls last, id asc",
        serde_json::json!([
            {"id": 5, "v": 30},
            {"id": 1, "v": 20},
            {"id": 3, "v": 10},
            {"id": 2, "v": null},
            {"id": 4, "v": null},
            {"id": 6, "v": null},
        ]),
    );
    assert_jsonl_pipelines_match_expected(
        null_rows,
        "select id, v from it order by v nulls first, id asc limit 3",
        serde_json::json!([
            {"id": 2, "v": null},
            {"id": 4, "v": null},
            {"id": 6, "v": null},
        ]),
    );
    assert_jsonl_pipelines_match_expected(
        null_rows,
        "select id, v from it order by v desc nulls last, id asc limit 3",
        serde_json::json!([
            {"id": 5, "v": 30},
            {"id": 1, "v": 20},
            {"id": 3, "v": 10},
        ]),
    );
    assert_jsonl_pipelines_match_expected(
        null_rows,
        "select k, avg(v) as av from it group by k order by av desc nulls last limit 2",
        serde_json::json!([
            {"k": "b", "av": 20.0},
            {"k": "a", "av": 20.0},
        ]),
    );
    assert_jsonl_pipelines_match_expected(
        null_rows,
        "select k, avg(v) as av from it group by k order by av asc nulls first limit 2",
        serde_json::json!([
            {"k": "c", "av": null},
            {"k": "b", "av": 20.0},
        ]),
    );
    // Verify spilled ORDER BY ... DESC NULLS LAST matches unbudgeted.
    let spill_null_path = dir.path().join("spill_nulls.jsonl");
    let mut sn = String::new();
    for i in 0..2_500i64 {
        let pad = "q".repeat(100);
        if i % 7 == 0 {
            sn.push_str(&format!("{{\"id\":{i},\"v\":null,\"pad\":\"{pad}\"}}\n"));
        } else {
            sn.push_str(&format!("{{\"id\":{i},\"v\":{},\"pad\":\"{pad}\"}}\n", (i * 13) % 500));
        }
    }
    std::fs::write(&spill_null_path, &sn).unwrap();
    let sn_sql = "select id, v from it order by v desc nulls last, id asc limit 15";
    let sn_ref = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--threads",
            "1",
            "--table",
            &format!("it:jsonl={}", spill_null_path.display()),
            sn_sql,
        ])
        .output()
        .unwrap();
    let sn_spilled = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--threads",
            "4",
            "--max-memory",
            "256KiB",
            "--table",
            &format!("it:jsonl={}", spill_null_path.display()),
            sn_sql,
        ])
        .output()
        .unwrap();
    assert!(
        sn_spilled.status.success(),
        "{}",
        String::from_utf8_lossy(&sn_spilled.stderr)
    );
    assert_eq!(sn_spilled.stdout, sn_ref.stdout);

    // 5. Single-evaluation COALESCE / NULLIF / BETWEEN / NOT BETWEEN with subqueries over stdin!
    let stdin_data = "{\"v\":1}\n{\"v\":2}\n{\"v\":3}\n";
    let file_data = "{\"x\":10}\n";
    let sub_cases = [
        (
            "select coalesce((select max(v) from s), 0) as c from f",
            serde_json::json!([{"c": 3}]),
        ),
        (
            "select coalesce((select max(v) from s where v > 99), 42) as c from f",
            serde_json::json!([{"c": 42}]),
        ),
        (
            "select coalesce((select max(v) from s), cast('bad' as int)) as c from f",
            serde_json::json!([{"c": 3}]),
        ),
        (
            "select nullif((select max(v) from s), 3) as n1 from f",
            serde_json::json!([{"n1": null}]),
        ),
        (
            "select nullif((select max(v) from s), 2) as n2 from f",
            serde_json::json!([{"n2": 3}]),
        ),
        (
            "select x from f where (select max(v) from s) between 1 and 5",
            serde_json::json!([{"x": 10}]),
        ),
        (
            "select x from f where (select max(v) from s) not between 1 and 2",
            serde_json::json!([{"x": 10}]),
        ),
        (
            "select (select max(v) from s) between 1 and 2 as b from f",
            serde_json::json!([{"b": false}]),
        ),
    ];
    for (sql, expected) in sub_cases {
        for threads in [1, 4] {
            let out = query_tables(
                &[("s", stdin_data, true), ("f", file_data, false)],
                sql,
                threads,
                "query",
            );
            assert!(
                out.status.success(),
                "stdin single-eval subquery failed (threads={threads}) on `{sql}`: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            let actual: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
            assert_eq!(actual, expected, "threads={threads}, sql=`{sql}`");
        }
    }
}

/// Regression tests for table aliases (`FROM it AS a` / `FROM it a`) keeping bare columns visible
/// and nested array indexing inside JSON objects (`e.h[1]`, `e.f.h[0].k`, joins, non-object safety).
#[test]
fn table_alias_bare_columns_optional_as_and_nested_object_array_indexing() {
    let rows: &[&str] = &[
        "{\"id\":1,\"v\":5,\"e\":{\"h\":[10,11],\"f\":{\"h\":[{\"k\":\"aa\"}]}}}",
        "{\"id\":2,\"v\":15,\"e\":{\"h\":[5,6],\"f\":{\"h\":[{\"k\":\"bb\"}]}}}",
        "{\"id\":3,\"v\":25,\"e\":[99,100]}",
        "{\"id\":4,\"v\":35,\"e\":{\"h\":[5,7]}}",
    ];

    // 1. `FROM it AS a` and `FROM it a` keep bare columns visible in SELECT, WHERE, GROUP BY, ORDER BY.
    for sql in [
        "select count(*) as n from it as a where v > 10",
        "select count(*) as n from it a where v > 10",
    ] {
        assert_jsonl_pipelines_match_expected(rows, sql, serde_json::json!([{"n": 3}]));
    }
    assert_jsonl_pipelines_match_expected(
        rows,
        "select id, v, a.v as av from it as a where v > 10 order by id asc",
        serde_json::json!([
            {"id": 2, "v": 15, "av": 15},
            {"id": 3, "v": 25, "av": 25},
            {"id": 4, "v": 35, "av": 35},
        ]),
    );
    assert_jsonl_pipelines_match_expected(
        rows,
        "select v, count(*) as n from it a group by v order by v asc",
        serde_json::json!([
            {"v": 5, "n": 1},
            {"v": 15, "n": 1},
            {"v": 25, "n": 1},
            {"v": 35, "n": 1},
        ]),
    );

    // 2. Nested array indexing inside JSON objects (`e.h[1]`, `e.h[0]`, `e.f.h[0].k`),
    //    returning null/missing when `e` is an array rather than an object (`id = 3`).
    assert_jsonl_pipelines_match_expected(
        rows,
        "select id, e.h[1] as h1, e.f.h[0].k as fk from it order by id asc",
        serde_json::json!([
            {"id": 1, "h1": 11, "fk": "aa"},
            {"id": 2, "h1": 6, "fk": "bb"},
            {"id": 3, "h1": null, "fk": null},
            {"id": 4, "h1": 7, "fk": null},
        ]),
    );
    assert_jsonl_pipelines_match_expected(
        rows,
        "select id from it where e.h[0] = 5 order by id asc",
        serde_json::json!([{"id": 2}, {"id": 4}]),
    );

    // 3. Implicit table alias without `AS` and nested array index in a JOIN (`FROM a l JOIN b r`).
    let dir = tempfile::tempdir().unwrap();
    let a_path = dir.path().join("a.jsonl");
    let b_path = dir.path().join("b.jsonl");
    std::fs::write(&a_path, format!("{}\n", rows.join("\n"))).unwrap();
    std::fs::write(&b_path, "{\"id\":5,\"tag\":\"five\"}\n{\"id\":10,\"tag\":\"ten\"}\n").unwrap();
    for threads in ["1", "4"] {
        let out = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query",
                "--output",
                "json",
                "--threads",
                threads,
                "--table",
                &format!("a:jsonl={}", a_path.display()),
                "--table",
                &format!("b:jsonl={}", b_path.display()),
                "select l.id, l.e.h[1] as h1, r.tag from a l join b r on l.e.h[0] = r.id order by l.id asc",
            ])
            .output()
            .unwrap();
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
        let actual: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(
            actual,
            serde_json::json!([
                {"id": 1, "h1": 11, "tag": "ten"},
                {"id": 2, "h1": 6, "tag": "five"},
                {"id": 4, "h1": 7, "tag": "five"},
            ]),
            "threads={threads}"
        );
    }
}

/// Regression tests for Round 3 Batch 1 high-priority silent wrong answers:
/// 1. ORDER BY expression referencing a SELECT alias (input-first, alias-second, error on fixed schema).
/// 2. HAVING referencing a compound aggregate SELECT alias while still filtering before post-Map.
/// 3. Unified keyword table rejecting FULL/NATURAL/USING/WINDOW/QUALIFY/VALUES/FETCH as implicit aliases.
/// 4. `SELECT * FROM it AS x` and `SELECT * FROM a JOIN b` not duplicating fields or leaking alias wrappers.
#[test]
fn round3_batch1_high_priority_regressions() {
    let dir = tempfile::tempdir().unwrap();

    // --- 1. ORDER BY expression referencing SELECT alias ---
    let order_rows: &[&str] = &[
        "{\"id\":1,\"v\":10,\"b\":2}",
        "{\"id\":2,\"v\":30,\"b\":1}",
        "{\"id\":3,\"v\":20,\"b\":2}",
    ];
    assert_jsonl_pipelines_match_expected(
        order_rows,
        "select id, v + 1 as s from it order by s * 2 desc",
        serde_json::json!([
            {"id": 2, "s": 31},
            {"id": 3, "s": 21},
            {"id": 1, "s": 11},
        ]),
    );
    // Mix of direct input-hidden key (`b`) AND post-hidden expression referencing alias (`s * 2`).
    assert_jsonl_pipelines_match_expected(
        order_rows,
        "select id, v + 1 as s from it order by b asc, s * 2 desc",
        serde_json::json!([
            {"id": 2, "s": 31},
            {"id": 3, "s": 21},
            {"id": 1, "s": 11},
        ]),
    );
    // Input column shadows same-named alias even when the alias expression does not mention the column.
    let shadow_rows: &[&str] = &["{\"id\":1,\"a\":30}", "{\"id\":2,\"a\":10}", "{\"id\":3,\"a\":20}"];
    assert_jsonl_pipelines_match_expected(
        shadow_rows,
        "select id, 99 - id as a from it order by a + 0 asc",
        serde_json::json!([
            {"id": 2, "a": 97},
            {"id": 3, "a": 96},
            {"id": 1, "a": 98},
        ]),
    );
    // Fixed-schema ELB: input first, alias second, unknown column rejected.
    let elb_path = dir.path().join("elb.log");
    std::fs::write(
        &elb_path,
        concat!(
            "2015-05-13T23:39:43.945958Z my-loadbalancer 192.168.131.39:2817 10.0.0.1:80 0.000073 0.001048 0.000057 200 200 0 100 \"GET http://www.example.com:80/ HTTP/1.1\" \"curl/7.38.0\" - -\n",
            "2015-05-13T23:39:44.945958Z my-loadbalancer 192.168.131.39:2817 10.0.0.1:80 0.000073 0.001048 0.000057 500 500 0 300 \"GET http://www.example.com:80/ HTTP/1.1\" \"curl/7.38.0\" - -\n",
            "2015-05-13T23:39:45.945958Z my-loadbalancer 192.168.131.39:2817 10.0.0.1:80 0.000073 0.001048 0.000057 404 404 0 200 \"GET http://www.example.com:80/ HTTP/1.1\" \"curl/7.38.0\" - -\n",
        ),
    )
    .unwrap();
    let elb_ok = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--table",
            &format!("elb:elb={}", elb_path.display()),
            "select elb_status_code, sent_bytes + 1 as s from elb order by s * 2 desc",
        ])
        .output()
        .unwrap();
    assert!(elb_ok.status.success(), "{}", String::from_utf8_lossy(&elb_ok.stderr));
    let elb_json: serde_json::Value = serde_json::from_slice(&elb_ok.stdout).unwrap();
    assert_eq!(
        elb_json,
        serde_json::json!([
            {"elb_status_code": "500", "s": 301},
            {"elb_status_code": "404", "s": 201},
            {"elb_status_code": "200", "s": 101},
        ])
    );
    let elb_shadow = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--table",
            &format!("elb:elb={}", elb_path.display()),
            "select elb_status_code, 0 - sent_bytes as sent_bytes from elb order by sent_bytes + 0 asc",
        ])
        .output()
        .unwrap();
    assert!(
        elb_shadow.status.success(),
        "{}",
        String::from_utf8_lossy(&elb_shadow.stderr)
    );
    let elb_shadow_json: serde_json::Value = serde_json::from_slice(&elb_shadow.stdout).unwrap();
    assert_eq!(
        elb_shadow_json,
        serde_json::json!([
            {"elb_status_code": "200", "sent_bytes": -100},
            {"elb_status_code": "404", "sent_bytes": -200},
            {"elb_status_code": "500", "sent_bytes": -300},
        ])
    );
    let elb_bad = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--table",
            &format!("elb:elb={}", elb_path.display()),
            "select elb_status_code, sent_bytes + 1 as s from elb order by bogus * 2 desc",
        ])
        .output()
        .unwrap();
    assert!(
        !elb_bad.status.success(),
        "unknown ELB column in ORDER BY expr must fail"
    );

    // --- 2. HAVING referencing compound aggregate alias ---
    let having_rows: &[&str] = &[
        "{\"g\":\"a\",\"v\":10,\"s\":\"bad\",\"x\":100}",
        "{\"g\":\"b\",\"v\":25,\"s\":\"12\",\"x\":2}",
        "{\"g\":\"b\",\"v\":26,\"s\":\"15\",\"x\":4}",
        "{\"g\":\"c\",\"v\":30,\"s\":\"9\",\"x\":3}",
    ];
    assert_jsonl_pipelines_match_expected(
        having_rows,
        "select g, round(avg(v), 2) as r from it group by g having r > 24 order by g asc",
        serde_json::json!([
            {"g": "b", "r": 25.5},
            {"g": "c", "r": 30.0},
        ]),
    );
    assert_jsonl_pipelines_match_expected(
        having_rows,
        "select g, round(avg(v), 2) as r from it group by g having r > 24 and count(*) > 1 order by g asc",
        serde_json::json!([
            {"g": "b", "r": 25.5},
        ]),
    );
    // HAVING must still run BEFORE post-Map so `cast(min(s) as int)` does not error on group `a`.
    assert_jsonl_pipelines_match_expected(
        having_rows,
        "select g, cast(min(s) as int) as n from it group by g having min(s) != 'bad' order by g asc",
        serde_json::json!([
            {"g": "b", "n": 12},
            {"g": "c", "n": 9},
        ]),
    );
    // Reused aggregate duplicate alias + compound alias in HAVING.
    assert_jsonl_pipelines_match_expected(
        having_rows,
        "select g, avg(v) as a1, avg(v) as a2, round(avg(v), 2) as r from it group by g having a2 > 24 and r > 24 order by g asc",
        serde_json::json!([
            {"g": "b", "a1": 25.5, "a2": 25.5, "r": 25.5},
            {"g": "c", "a1": 30.0, "a2": 30.0, "r": 30.0},
        ]),
    );
    // Aggregate argument inside HAVING (`sum(v)`) must stay input column `v`, not compound alias `v`.
    assert_jsonl_pipelines_match_expected(
        having_rows,
        "select g, round(avg(x), 2) as v from it group by g having sum(v) > 25 order by g asc",
        serde_json::json!([
            {"g": "b", "v": 3.0},
            {"g": "c", "v": 3.0},
        ]),
    );
    // Fixed-schema ELB HAVING on compound aggregate alias.
    let elb_having = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--table",
            &format!("elb:elb={}", elb_path.display()),
            "select elb_status_code, round(avg(sent_bytes), 1) as r from elb group by elb_status_code having r > 150 order by elb_status_code asc",
        ])
        .output()
        .unwrap();
    assert!(
        elb_having.status.success(),
        "{}",
        String::from_utf8_lossy(&elb_having.stderr)
    );
    let elb_having_json: serde_json::Value = serde_json::from_slice(&elb_having.stdout).unwrap();
    assert_eq!(
        elb_having_json,
        serde_json::json!([
            {"elb_status_code": "404", "r": 200.0},
            {"elb_status_code": "500", "r": 300.0},
        ])
    );

    // --- 3. Reserved SQL keywords not swallowed as implicit table aliases ---
    let a_path = dir.path().join("a.jsonl");
    let b_path = dir.path().join("b.jsonl");
    std::fs::write(&a_path, "{\"id\":1,\"v\":\"a1\"}\n{\"id\":2,\"v\":\"a2\"}\n").unwrap();
    std::fs::write(&b_path, "{\"id\":2,\"w\":\"b2\"}\n{\"id\":3,\"w\":\"b3\"}\n").unwrap();
    for bad_sql in [
        "select * from a natural join b",
        "select * from a using (id)",
        "select * from a window w as ()",
        "select * from a qualify id > 0",
        "select * from a fetch first 1 rows only",
        "select * from a values (1)",
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query",
                "--table",
                &format!("a:jsonl={}", a_path.display()),
                "--table",
                &format!("b:jsonl={}", b_path.display()),
                bad_sql,
            ])
            .output()
            .unwrap();
        assert!(
            !out.status.success(),
            "expected error for `{bad_sql}`, got stdout={}",
            String::from_utf8_lossy(&out.stdout)
        );
        assert_ne!(out.status.code(), Some(101), "panicked on `{bad_sql}`");
    }

    // --- 4. `SELECT * FROM it AS x` and `SELECT * FROM a JOIN b` emit clean flat fields ---
    let alias_rows: &[&str] = &["{\"id\":1,\"v\":10}", "{\"id\":2,\"v\":20}"];
    assert_jsonl_pipelines_match_expected(
        alias_rows,
        "select * from it as x order by x.id asc",
        serde_json::json!([
            {"id": 1, "v": 10},
            {"id": 2, "v": 20},
        ]),
    );
    assert_jsonl_pipelines_match_expected(
        alias_rows,
        "select * from it x where x.v > 10",
        serde_json::json!([
            {"id": 2, "v": 20},
        ]),
    );
    assert_jsonl_pipelines_match_expected(
        alias_rows,
        "with c as (select * from it as x) select * from c as y order by y.id desc",
        serde_json::json!([
            {"id": 2, "v": 20},
            {"id": 1, "v": 10},
        ]),
    );
    // Field literally named `x` must not be clobbered by table alias `AS x`.
    let literal_x_rows: &[&str] = &["{\"id\":1,\"x\":42}", "{\"id\":2,\"x\":99}"];
    assert_jsonl_pipelines_match_expected(
        literal_x_rows,
        "select * from it as x order by x.id asc",
        serde_json::json!([
            {"id": 1, "x": 42},
            {"id": 2, "x": 99},
        ]),
    );
    assert_jsonl_pipelines_match_expected(
        literal_x_rows,
        "select x, x.x as xx, x.id as xid from it as x order by x.id asc",
        serde_json::json!([
            {"x": 42, "xx": 42, "xid": 1},
            {"x": 99, "xx": 99, "xid": 2},
        ]),
    );
    // `SELECT * FROM a JOIN b` must not emit `"a": {...}` or `"b": {...}` wrapper objects.
    let join_star = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--table",
            &format!("a:jsonl={}", a_path.display()),
            "--table",
            &format!("b:jsonl={}", b_path.display()),
            "select * from a join b on a.id = b.id",
        ])
        .output()
        .unwrap();
    assert!(
        join_star.status.success(),
        "{}",
        String::from_utf8_lossy(&join_star.stderr)
    );
    let join_star_json: serde_json::Value = serde_json::from_slice(&join_star.stdout).unwrap();
    assert_eq!(join_star_json, serde_json::json!([{"id": 2, "v": "a2", "w": "b2"}]));
}

/// Regression tests for Round 3 Batch 2A:
/// 5 & 11. Positional set-operation column alignment (`UNION`/`INTERSECT`/`EXCEPT` + heterogeneous `ORDER BY`).
#[test]
fn round3_batch2a_setop_positional_alignment() {
    let dir = tempfile::tempdir().unwrap();
    let t1 = dir.path().join("t1.jsonl");
    let t2 = dir.path().join("t2.jsonl");
    std::fs::write(&t1, "{\"id\":1,\"a\":10}\n{\"id\":2,\"a\":20}\n{\"id\":3,\"a\":30}\n").unwrap();
    std::fs::write(&t2, "{\"rid\":2,\"v\":99}\n{\"rid\":4,\"v\":5}\n").unwrap();

    let run = |sql: &str, threads: &str| {
        let out = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query",
                "--output",
                "json",
                "--threads",
                threads,
                "--table",
                &format!("t1:jsonl={}", t1.display()),
                "--table",
                &format!("t2:jsonl={}", t2.display()),
                sql,
            ])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "`{sql}` (threads={threads}): {}",
            String::from_utf8_lossy(&out.stderr)
        );
        serde_json::from_slice::<serde_json::Value>(&out.stdout).unwrap()
    };

    for threads in ["1", "4"] {
        // EXCEPT matches positionally (matching DuckDB: {1, 2, 3} \ {2, 4} = {1, 3}).
        assert_eq!(
            run("select id from t1 except select rid from t2 order by id asc", threads),
            serde_json::json!([{"id": 1}, {"id": 3}]),
            "except threads={threads}"
        );
        // INTERSECT matches positionally ({1, 2, 3} ∩ {2, 4} = {2}).
        assert_eq!(
            run("select id from t1 intersect select rid from t2", threads),
            serde_json::json!([{"id": 2}]),
            "intersect threads={threads}"
        );
        // UNION (distinct) deduplicates positionally ({1, 2, 3} ∪ {2, 4} = {1, 2, 3, 4}).
        assert_eq!(
            run(
                "select id as x from t1 union select rid from t2 order by x asc",
                threads
            ),
            serde_json::json!([{"x": 1}, {"x": 2}, {"x": 3}, {"x": 4}]),
            "union distinct threads={threads}"
        );
        // UNION ALL with different column names accepts ORDER BY left alias AND positional ORDER BY 1.
        assert_eq!(
            run(
                "select id as x from t1 union all select v from t2 order by x desc limit 2",
                threads
            ),
            serde_json::json!([{"x": 99}, {"x": 5}]),
            "union all order by alias threads={threads}"
        );
        assert_eq!(
            run(
                "select id as x from t1 union all select v from t2 order by 1 asc limit 2",
                threads
            ),
            serde_json::json!([{"x": 1}, {"x": 2}]),
            "union all order by 1 threads={threads}"
        );
    }

    // Mismatched arity between set-operation branches is rejected cleanly.
    let mismatch = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--table",
            &format!("t1:jsonl={}", t1.display()),
            "--table",
            &format!("t2:jsonl={}", t2.display()),
            "select id from t1 union all select rid, v from t2",
        ])
        .output()
        .unwrap();
    assert!(!mismatch.status.success(), "mismatched setop arity must fail");
}

/// Regression tests for Round 3 Batch 2B (Medium #6):
/// Fixed-format queries must agree across file, stdin, stdin+LIMIT, shards, thread counts,
/// and memory budgets — including `COUNT(*)` (0 fields parsed) and malformed typed fields on
/// WHERE-rejected rows.
#[test]
fn round3_batch2b_fixed_format_path_parity() {
    let dir = tempfile::tempdir().unwrap();
    let ok_500 = ELB_GOOD.replace(" 200 200 ", " 500 500 ");
    let bad_ts_200 = ELB_BAD_TIMESTAMP; // elb_status_code = 200, bad timestamp
    let bad_bytes_200 = ELB_BAD_BYTES; // elb_status_code = 200, bad sent_bytes

    // 1. `COUNT(*)` parses zero fields across file, stdin, shards, and threads (returns 4).
    let count_content = format!("{ok_500}\n{bad_ts_200}\n{bad_bytes_200}\n{ELB_GOOD}\n");
    let count_file = dir.path().join("count.log");
    let count_s1 = dir.path().join("count_s1.log");
    let count_s2 = dir.path().join("count_s2.log");
    std::fs::write(&count_file, &count_content).unwrap();
    std::fs::write(&count_s1, format!("{ok_500}\n{bad_ts_200}\n")).unwrap();
    std::fs::write(&count_s2, format!("{bad_bytes_200}\n{ELB_GOOD}\n")).unwrap();

    for (args, stdin_data, label) in [
        (
            vec![
                "query",
                "--output",
                "json",
                "--threads",
                "1",
                "--table",
                &format!("it:elb={}", count_file.display()),
                "select count(*) as n from it",
            ],
            None,
            "file 1T",
        ),
        (
            vec![
                "query",
                "--output",
                "json",
                "--threads",
                "4",
                "--table",
                &format!("it:elb={}", count_file.display()),
                "select count(*) as n from it",
            ],
            None,
            "file 4T",
        ),
        (
            vec![
                "query",
                "--output",
                "json",
                "--threads",
                "1",
                "--table",
                "it:elb=stdin",
                "select count(*) as n from it",
            ],
            Some(count_content.as_bytes()),
            "stdin 1T",
        ),
        (
            vec![
                "query",
                "--output",
                "json",
                "--threads",
                "4",
                "--table",
                "it:elb=stdin",
                "select count(*) as n from it",
            ],
            Some(count_content.as_bytes()),
            "stdin 4T",
        ),
        (
            vec![
                "query",
                "--output",
                "json",
                "--threads",
                "1",
                "--table",
                &format!("it:elb={},{}", count_s1.display(), count_s2.display()),
                "select count(*) as n from it",
            ],
            None,
            "shards 1T",
        ),
        (
            vec![
                "query",
                "--output",
                "json",
                "--threads",
                "4",
                "--table",
                &format!("it:elb={},{}", count_s1.display(), count_s2.display()),
                "select count(*) as n from it",
            ],
            None,
            "shards 4T",
        ),
    ] {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
        cmd.args(&args).stdout(Stdio::piped()).stderr(Stdio::piped());
        let out = if let Some(bytes) = stdin_data {
            let mut child = cmd.stdin(Stdio::piped()).spawn().unwrap();
            child.stdin.take().unwrap().write_all(bytes).unwrap();
            child.wait_with_output().unwrap()
        } else {
            cmd.output().unwrap()
        };
        assert!(
            out.status.success(),
            "count(*) failed on {label}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let json: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(json, serde_json::json!([{"n": 4}]), "count(*) mismatch on {label}");
    }

    // 2. Rejected row with bad referenced typed field (`timestamp`): file, file+LIMIT 5, stdin,
    //    and stdin+LIMIT 5 MUST all fail identically with Reader Error after emitting the earlier row.
    let limit_content = format!("{ok_500}\n{bad_ts_200}\n{ok_500}\n");
    let limit_file = dir.path().join("limit.log");
    std::fs::write(&limit_file, &limit_content).unwrap();
    for sql in [
        "select timestamp, elb_status_code from it where elb_status_code = '500'",
        "select timestamp, elb_status_code from it where elb_status_code = '500' limit 5",
    ] {
        for (table_spec, stdin_data, threads, label) in [
            (format!("it:elb={}", limit_file.display()), None, "1", "file 1T"),
            (format!("it:elb={}", limit_file.display()), None, "4", "file 4T"),
            (
                "it:elb=stdin".to_string(),
                Some(limit_content.as_bytes()),
                "1",
                "stdin 1T",
            ),
            (
                "it:elb=stdin".to_string(),
                Some(limit_content.as_bytes()),
                "4",
                "stdin 4T",
            ),
        ] {
            let mut cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
            cmd.args([
                "query",
                "--output",
                "ndjson",
                "--threads",
                threads,
                "--table",
                &table_spec,
                sql,
            ])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
            let out = if let Some(bytes) = stdin_data {
                let mut child = cmd.stdin(Stdio::piped()).spawn().unwrap();
                child.stdin.take().unwrap().write_all(bytes).unwrap();
                child.wait_with_output().unwrap()
            } else {
                cmd.output().unwrap()
            };
            assert!(
                !out.status.success(),
                "`{sql}` ({label}) should fail on bad referenced typed field, got stdout={}",
                String::from_utf8_lossy(&out.stdout)
            );
            assert!(
                String::from_utf8_lossy(&out.stderr).contains("Reader Error"),
                "`{sql}` ({label}) expected Reader Error, got {}",
                String::from_utf8_lossy(&out.stderr)
            );
            assert_eq!(
                String::from_utf8_lossy(&out.stdout).lines().count(),
                1,
                "`{sql}` ({label}) should emit exactly the 1 passing row before the bad line"
            );
        }
    }

    // 3. Shards with a bad referenced typed field (`sent_bytes`) on a WHERE-rejected row must
    //    agree across 1T, 4T, 12T, --max-memory 256KiB, and the single concatenated file.
    let shard1 = dir.path().join("shard1.log");
    let shard2 = dir.path().join("shard2.log");
    let concat = dir.path().join("concat.log");
    let s1_body = format!("{ok_500}\n{ELB_GOOD}\n");
    let s2_body = format!("{bad_bytes_200}\n{ok_500}\n");
    std::fs::write(&shard1, &s1_body).unwrap();
    std::fs::write(&shard2, &s2_body).unwrap();
    std::fs::write(&concat, format!("{s1_body}{s2_body}")).unwrap();
    let shards_spec = format!("it:elb={},{}", shard1.display(), shard2.display());
    let concat_spec = format!("it:elb={}", concat.display());
    let sum_sql = "select sum(sent_bytes) as total from it where elb_status_code = '500'";

    for (spec, extra_args, label) in [
        (&concat_spec, vec!["--threads", "1"], "concat 1T"),
        (&concat_spec, vec!["--threads", "4"], "concat 4T"),
        (&shards_spec, vec!["--threads", "1"], "shards 1T"),
        (&shards_spec, vec!["--threads", "4"], "shards 4T"),
        (&shards_spec, vec!["--threads", "12"], "shards 12T"),
        (
            &shards_spec,
            vec!["--threads", "1", "--max-memory", "256KiB"],
            "shards 1T 256KiB",
        ),
        (
            &shards_spec,
            vec!["--threads", "4", "--max-memory", "256KiB"],
            "shards 4T 256KiB",
        ),
    ] {
        let mut args = vec!["query", "--output", "json"];
        args.extend(extra_args);
        args.extend(["--table", spec.as_str(), sum_sql]);
        let out = Command::new(env!("CARGO_BIN_EXE_logq")).args(&args).output().unwrap();
        assert!(
            !out.status.success(),
            "`{sum_sql}` ({label}) must fail on bad referenced `sent_bytes`, got stdout={}",
            String::from_utf8_lossy(&out.stdout)
        );
        assert!(
            String::from_utf8_lossy(&out.stderr).contains("Reader Error"),
            "`{sum_sql}` ({label}) expected Reader Error, got {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
}

/// Regression tests for Round 3 Batch 2C — Medium #8 & Section II #2:
/// `SUM`, `AVG`, `SUM(DISTINCT)`, and `AVG(DISTINCT)` must accumulate floats/integers
/// exactly and independently of row order, thread count, and spill budget.
#[test]
fn round3_batch2c_exact_float_sum_and_avg_distinct_spill() {
    let dir = tempfile::tempdir().unwrap();

    // 1. AVG(DISTINCT) on large integers > 2^53: in-memory vs 128 KiB spill must match bit-for-bit.
    let big_int_path = dir.path().join("avg_distinct_big.jsonl");
    let mut big_buf = String::new();
    let base: i64 = 9_007_199_254_740_993; // 2^53 + 1
    let mut expected_i128: i128 = 0;
    let n_distinct: i64 = 3_000;
    for i in 0..n_distinct {
        let v = base + i * 4 + (i % 3);
        expected_i128 += i128::from(v);
        big_buf.push_str(&format!("{{\"v\":{v}}}\n"));
    }
    // Duplicate some rows so deduplication actually runs.
    for i in 0..500 {
        let v = base + i * 4 + (i % 3);
        big_buf.push_str(&format!("{{\"v\":{v}}}\n"));
    }
    std::fs::write(&big_int_path, &big_buf).unwrap();
    let expected_avg = (expected_i128 as f64) / (n_distinct as f64);

    let big_spec = format!("it:jsonl={}", big_int_path.display());
    for (extra, label) in [
        (vec!["--threads", "1"], "1T unlimited"),
        (vec!["--threads", "4"], "4T unlimited"),
        (vec!["--threads", "1", "--max-memory", "128KiB"], "1T 128KiB spill"),
        (vec!["--threads", "4", "--max-memory", "128KiB"], "4T 128KiB spill"),
    ] {
        let mut args = vec!["query", "--output", "json"];
        args.extend(extra);
        args.extend([
            "--table",
            big_spec.as_str(),
            "select avg(distinct v) as a, count(distinct v) as c from it",
        ]);
        let out = Command::new(env!("CARGO_BIN_EXE_logq")).args(&args).output().unwrap();
        assert!(
            out.status.success(),
            "{label} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let json: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        let actual_avg = json[0]["a"].as_f64().unwrap();
        assert_eq!(
            actual_avg.to_bits(),
            expected_avg.to_bits(),
            "AVG(DISTINCT) mismatch on {label}: got {actual_avg} (bits {:x}), expected {expected_avg} (bits {:x})",
            actual_avg.to_bits(),
            expected_avg.to_bits()
        );
        assert_eq!(json[0]["c"], serde_json::json!(n_distinct), "{label} count");
    }

    // 2. Order-independent exact float summation: catastrophic cancellation and 1e308 overflow recovery.
    let cancel_path = dir.path().join("cancel.jsonl");
    let mut cancel_buf = String::new();
    // Many groups + repeated rows so parallel chunks & spill both trigger.
    for r in 0..200 {
        let g = r % 5;
        cancel_buf.push_str(&format!("{{\"g\":{g},\"x\":1.0,\"y\":1e308}}\n"));
        cancel_buf.push_str(&format!("{{\"g\":{g},\"x\":1e100,\"y\":1e308}}\n"));
        cancel_buf.push_str(&format!("{{\"g\":{g},\"x\":-1e100,\"y\":-1e308}}\n"));
        cancel_buf.push_str(&format!("{{\"g\":{g},\"x\":4,\"y\":0.0}}\n"));
        cancel_buf.push_str(&format!("{{\"g\":{g},\"x\":0.5,\"y\":0.0}}\n"));
    }
    std::fs::write(&cancel_path, &cancel_buf).unwrap();
    let cancel_spec = format!("it:jsonl={}", cancel_path.display());
    for (extra, label) in [
        (vec!["--threads", "1"], "1T unlimited"),
        (vec!["--threads", "4"], "4T unlimited"),
        (vec!["--threads", "1", "--max-memory", "256KiB"], "1T 256KiB"),
        (vec!["--threads", "4", "--max-memory", "256KiB"], "4T 256KiB"),
    ] {
        let mut args = vec!["query", "--output", "json"];
        args.extend(extra);
        args.extend([
            "--table",
            cancel_spec.as_str(),
            "select g, sum(x) as sx, avg(x) as ax, sum(y) as sy from it group by g order by g asc",
        ]);
        let out = Command::new(env!("CARGO_BIN_EXE_logq")).args(&args).output().unwrap();
        assert!(
            out.status.success(),
            "cancel {label} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let json: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        let rows = json.as_array().unwrap();
        assert_eq!(rows.len(), 5);
        for row in rows {
            // 40 repetitions per group: sum(x) = 40 * 5.5 = 220.0, avg(x) = 220.0 / 200 = 1.1, sum(y) = 40e308 -> +inf?
            // Wait: 40 * 1e308 overflows f64; check exact sx and ax here.
            assert_eq!(row["sx"].as_f64().unwrap(), 220.0, "cancel sx on {label}: {row}");
            assert_eq!(row["ax"].as_f64().unwrap(), 1.1, "cancel ax on {label}: {row}");
        }
    }

    // 3. Exact 1e308 + 1e308 - 1e308 = 1e308 without spurious +inf/NaN overflow.
    let huge_path = dir.path().join("huge.jsonl");
    std::fs::write(&huge_path, "{\"y\":1e308}\n{\"y\":1e308}\n{\"y\":-1e308}\n").unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--table",
            &format!("it:jsonl={}", huge_path.display()),
            "select sum(y) as s, avg(y) as a from it",
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "huge failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let json: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(json[0]["s"].as_f64().unwrap(), 1e308);
    assert_eq!(json[0]["a"].as_f64().unwrap(), 1e308 / 3.0);
}

/// Regression test for Round 3 Batch 2C — Medium #10 & Section II #3:
/// `percentile_disc` under `--max-memory` must use O(1) incremental memory accounting,
/// not O(N^2) re-scanning of `state.values` on every row.
#[test]
fn round3_batch2c_percentile_disc_linear_under_budget() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pct.jsonl");
    let mut buf = String::with_capacity(40_000 * 16);
    for i in 0..40_000u32 {
        let v = (i.wrapping_mul(2654435761)) % 100_000;
        buf.push_str(&format!("{{\"v\":{v}}}\n"));
    }
    std::fs::write(&path, &buf).unwrap();
    let spec = format!("it:jsonl={}", path.display());
    let sql = "select percentile_disc(0.5) within group (order by v asc) as p50 from it";

    let unlimited = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args(["query", "--output", "json", "--table", &spec, sql])
        .output()
        .unwrap();
    assert!(unlimited.status.success());

    let start = std::time::Instant::now();
    let budgeted = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--max-memory",
            "64MiB",
            "--table",
            &spec,
            sql,
        ])
        .output()
        .unwrap();
    let elapsed = start.elapsed();
    assert!(
        budgeted.status.success(),
        "budgeted percentile_disc failed: {}",
        String::from_utf8_lossy(&budgeted.stderr)
    );
    assert_eq!(budgeted.stdout, unlimited.stdout);
    assert!(
        elapsed < std::time::Duration::from_secs(3),
        "40k-row percentile_disc under 64MiB budget took {elapsed:?} (quadratic accounting regression)"
    );
}

/// Regression test for Round 3 Batch 2C — Medium #9:
/// Long flat `OR`/`AND` chains (e.g. 600 terms) must succeed via balanced tree folding, and
/// exceeding chain limits must report "expression chain length exceeded" rather than
/// "query nesting depth exceeded".
#[test]
fn round3_batch2c_long_flat_chains_and_distinct_error_messages() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("chain.jsonl");
    std::fs::write(&path, "{\"id\":0}\n{\"id\":599}\n{\"id\":600}\n").unwrap();
    let spec = format!("it:jsonl={}", path.display());

    // 1. 600-term OR succeeds and returns id=0 and id=599.
    let or_terms: Vec<String> = (0..600).map(|i| format!("id = {i}")).collect();
    let or_sql = format!("select id from it where {} order by id asc", or_terms.join(" or "));
    let out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args(["query", "--output", "json", "--table", &spec, &or_sql])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "600-term OR failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&out.stdout).unwrap(),
        serde_json::json!([{"id": 0}, {"id": 599}])
    );

    // 2. 600-term AND succeeds.
    let and_terms: Vec<String> = (0..600).map(|_| "id >= 0".to_string()).collect();
    let and_sql = format!("select count(*) as n from it where {}", and_terms.join(" and "));
    let out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args(["query", "--output", "json", "--table", &spec, &and_sql])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "600-term AND failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&out.stdout).unwrap(),
        serde_json::json!([{"n": 3}])
    );

    // 3. Exceeding flat chain cap reports "expression chain length exceeded", NOT "nesting depth".
    // A command line ends at 32,767 characters on Windows, too few for more than 8,192 terms.
    if !cfg!(windows) {
        let huge_or = format!("select id from it where id = 0{}", " or id = 1".repeat(10_000));
        let out = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args(["query", "--table", &spec, &huge_or])
            .output()
            .unwrap();
        assert!(!out.status.success());
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("expression chain length exceeded"),
            "expected chain length message, got: {stderr}"
        );
        assert!(
            !stderr.contains("nesting depth"),
            "flat chain should not mention nesting depth: {stderr}"
        );
    }

    // 4. Deep parenthesis nesting still reports "query nesting depth exceeded".
    let deep = format!("select {}1{} from it", "(".repeat(200), ")".repeat(200));
    let out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args(["query", "--table", &spec, &deep])
        .output()
        .unwrap();
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("query nesting depth exceeded"),
        "expected nesting depth message, got: {stderr}"
    );
}

/// Regression tests for Round 3 Batch 3A (all 5 remaining Low-priority items):
/// 1. ELB leap second (`18:45:60`) rejected on both batch and row readers.
/// 2. `ILIKE` Unicode case-folding matches DuckDB on `ς`/`σ`, `ſ`, `µ`, `İ`.
/// 3. CSV `--header` with `SELECT *` keeps columns that appear only after row 0.
/// 4. Row Top-N (`SELECT * ... ORDER BY <expr> LIMIT`) and row HashJoin (`SELECT * FROM a JOIN b`) spill under `--max-memory`.
/// 5. Tight 1–2 MiB budget Top-N preserves cutoff across spills and matches unlimited output.
#[test]
fn round3_batch3a_low_priority_regressions() {
    let dir = tempfile::tempdir().unwrap();

    // 1. ELB leap second rejected on file (batch) and stdin+LIMIT (row).
    let leap_line = ELB_GOOD.replace("18:45:31Z", "18:45:60Z");
    assert!(leap_line.contains("18:45:60Z"));
    let elb_leap_path = dir.path().join("elb_leap.log");
    std::fs::write(&elb_leap_path, format!("{leap_line}\n")).unwrap();
    let leap_file_out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--table",
            &format!("it:elb={}", elb_leap_path.display()),
            "select timestamp from it",
        ])
        .output()
        .unwrap();
    assert!(
        !leap_file_out.status.success(),
        "ELB leap second 18:45:60 must be rejected in batch scan, got: {}",
        String::from_utf8_lossy(&leap_file_out.stdout)
    );
    let mut leap_stdin_cmd = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--table",
            "it:elb=stdin",
            "select timestamp from it limit 5",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    leap_stdin_cmd
        .stdin
        .take()
        .unwrap()
        .write_all(format!("{leap_line}\n").as_bytes())
        .unwrap();
    let leap_stdin_out = leap_stdin_cmd.wait_with_output().unwrap();
    assert!(
        !leap_stdin_out.status.success(),
        "ELB leap second 18:45:60 must be rejected in row scan, got: {}",
        String::from_utf8_lossy(&leap_stdin_out.stdout)
    );

    // 2. ILIKE Unicode case-folding matches DuckDB (`utf8proc_tolower` simple lowercase mapping).
    let ilike_path = dir.path().join("ilike.jsonl");
    std::fs::write(
        &ilike_path,
        concat!(
            "{\"id\":1,\"s\":\"ς\"}\n",
            "{\"id\":2,\"s\":\"σ\"}\n",
            "{\"id\":3,\"s\":\"Σ\"}\n",
            "{\"id\":4,\"s\":\"ſ\"}\n",
            "{\"id\":5,\"s\":\"s\"}\n",
            "{\"id\":6,\"s\":\"µ\"}\n",
            "{\"id\":7,\"s\":\"μ\"}\n",
            "{\"id\":8,\"s\":\"Μ\"}\n",
            "{\"id\":9,\"s\":\"İ\"}\n",
            "{\"id\":10,\"s\":\"i\"}\n",
        ),
    )
    .unwrap();
    let ilike_spec = format!("it:jsonl={}", ilike_path.display());
    for (sql, expected_ids) in [
        ("select id from it where s ilike 'σ' order by id asc", vec![2, 3]),
        ("select id from it where s ilike 's' order by id asc", vec![5]),
        ("select id from it where s ilike 'μ' order by id asc", vec![7, 8]),
        ("select id from it where s ilike 'i' order by id asc", vec![9, 10]),
        (
            "select id from it where s ilike '_' and id in (9, 10) order by id asc",
            vec![9, 10],
        ),
        // Also test dynamic (row-evaluated) expression ILIKE
        (
            "select id from it where concat(s, '') ilike 'σ' order by id asc",
            vec![2, 3],
        ),
        (
            "select id from it where concat(s, '') ilike 'i' order by id asc",
            vec![9, 10],
        ),
        (
            "select id from it where concat(s, '') ilike 's' order by id asc",
            vec![5],
        ),
        (
            "select id from it where concat(s, '') ilike 'μ' order by id asc",
            vec![7, 8],
        ),
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args(["query", "--output", "json", "--table", &ilike_spec, sql])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "`{sql}` failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let got: Vec<i64> = serde_json::from_slice::<serde_json::Value>(&out.stdout)
            .unwrap()
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["id"].as_i64().unwrap())
            .collect();
        assert_eq!(got, expected_ids, "ILIKE mismatch for `{sql}`");
    }

    // 3. CSV --header with SELECT * keeps columns introduced after row 0 (including under spill).
    let csv_star_path = dir.path().join("csv_star.jsonl");
    std::fs::write(
        &csv_star_path,
        "{\"a\":1,\"b\":2}\n{\"b\":20,\"a\":10}\n{\"a\":30}\n{\"b\":40,\"c\":99}\n",
    )
    .unwrap();
    let csv_spec = format!("it:jsonl={}", csv_star_path.display());
    for extra in [vec![], vec!["--max-memory", "128KiB"]] {
        let mut args = vec!["query", "--output", "csv", "--header"];
        args.extend(extra);
        args.extend(["--table", &csv_spec, "select * from it"]);
        let out = Command::new(env!("CARGO_BIN_EXE_logq")).args(&args).output().unwrap();
        assert!(
            out.status.success(),
            "csv star failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(
            String::from_utf8(out.stdout).unwrap(),
            "a,b,c\n1,2,\n10,20,\n30,,\n,40,99\n"
        );
    }

    // 4a. Row Top-N (`SELECT * ... ORDER BY <expr> LIMIT [OFFSET]`) spills cleanly under 128 KiB.
    let topn_star_path = dir.path().join("topn_star.jsonl");
    let pad = "p".repeat(400);
    let mut topn_buf = String::new();
    for i in 0..1_200i64 {
        let v = (i * 7919) % 10_000;
        topn_buf.push_str(&format!("{{\"id\":{i},\"v\":{v},\"pad\":\"{pad}\"}}\n"));
    }
    std::fs::write(&topn_star_path, &topn_buf).unwrap();
    let topn_spec = format!("it:jsonl={}", topn_star_path.display());
    for topn_sql in [
        "select * from it order by v + 1 desc, id asc limit 500",
        "select * from it order by v + 1 desc, id asc limit 200 offset 100",
    ] {
        let topn_unlim = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args(["query", "--output", "ndjson", "--table", &topn_spec, topn_sql])
            .output()
            .unwrap();
        assert!(topn_unlim.status.success());
        let topn_spilled = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query",
                "--output",
                "ndjson",
                "--max-memory",
                "128KiB",
                "--table",
                &topn_spec,
                topn_sql,
            ])
            .output()
            .unwrap();
        assert!(
            topn_spilled.status.success(),
            "row Top-N spill failed for `{topn_sql}`: {}",
            String::from_utf8_lossy(&topn_spilled.stderr)
        );
        assert_eq!(
            topn_spilled.stdout, topn_unlim.stdout,
            "row Top-N spilled output mismatch for `{topn_sql}`"
        );
    }

    // 4b. Row HashJoin (`SELECT * FROM a JOIN b`) spills cleanly under 128 KiB for INNER, LEFT, RIGHT.
    let join_a_path = dir.path().join("join_a.jsonl");
    let join_b_path = dir.path().join("join_b.jsonl");
    let mut a_buf = String::new();
    let mut b_buf = String::new();
    for i in 0..600i64 {
        a_buf.push_str(&format!("{{\"k\":{},\"la\":{i},\"apad\":\"{pad}\"}}\n", i % 400));
        b_buf.push_str(&format!("{{\"k\":{i},\"rb\":{},\"bpad\":\"{pad}\"}}\n", i * 10));
    }
    std::fs::write(&join_a_path, &a_buf).unwrap();
    std::fs::write(&join_b_path, &b_buf).unwrap();
    let a_spec = format!("a:jsonl={}", join_a_path.display());
    let b_spec = format!("b:jsonl={}", join_b_path.display());
    for join_sql in [
        "select * from a inner join b on a.k = b.k",
        "select * from a left join b on a.k = b.k",
        "select * from a right join b on a.k = b.k",
    ] {
        let unlim = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query", "--output", "ndjson", "--table", &a_spec, "--table", &b_spec, join_sql,
            ])
            .output()
            .unwrap();
        assert!(unlim.status.success(), "`{join_sql}` unlim failed");
        let spilled = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query",
                "--output",
                "ndjson",
                "--max-memory",
                "128KiB",
                "--table",
                &a_spec,
                "--table",
                &b_spec,
                join_sql,
            ])
            .output()
            .unwrap();
        assert!(
            spilled.status.success(),
            "`{join_sql}` spill failed: {}",
            String::from_utf8_lossy(&spilled.stderr)
        );
        assert_eq!(spilled.stdout, unlim.stdout, "`{join_sql}` spilled output mismatch");
    }

    // 5. Tight 1–2 MiB budget Top-N preserves cutoff across spills and matches unlimited output.
    let tight_topn_sql = "select id, v, pad from it order by v asc, id asc limit 50";
    let tight_unlim = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args(["query", "--output", "json", "--table", &topn_spec, tight_topn_sql])
        .output()
        .unwrap();
    assert!(tight_unlim.status.success());
    for budget in ["1MiB", "2MiB"] {
        let out = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query",
                "--output",
                "json",
                "--threads",
                "4",
                "--max-memory",
                budget,
                "--table",
                &topn_spec,
                tight_topn_sql,
            ])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "top-N under {budget} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(out.stdout, tight_unlim.stdout, "top-N under {budget} mismatch");
    }
}

/// 0.5.0 PartiQL NULL/MISSING consistency (§8, §11.1.1) and qualified star (`SELECT x.*`, §6.3.2)
/// across row (stdin), batch (1t), parallel (4t), and forced-spill pipelines.
#[test]
fn partiql_null_missing_semantics_and_qualified_star_across_pipelines() {
    let dir = tempfile::tempdir().unwrap();

    // --- Part 1: MISSING IS NULL / IS NOT NULL (PartiQL §8) ---
    let null_input = concat!("{\"id\":1,\"g\":\"a\"}\n", "{\"id\":2,\"g\":null}\n", "{\"id\":3}\n",);
    assert_all(
        null_input,
        "select id, g is null as n, g is not null as nn, g is missing as m, g is not missing as nm from it order by id",
        concat!(
            r#"[{"id":1,"n":false,"nn":true,"m":false,"nm":true},"#,
            r#"{"id":2,"n":true,"nn":false,"m":false,"nm":true},"#,
            r#"{"id":3,"n":true,"nn":false,"m":true,"nm":false}]"#,
        ),
    );
    assert_all(
        null_input,
        "select id, coalesce(g, 'x') as c, case when g is null then 'x' else g end as w from it order by id",
        concat!(
            r#"[{"id":1,"c":"a","w":"a"},"#,
            r#"{"id":2,"c":"x","w":"x"},"#,
            r#"{"id":3,"c":"x","w":"x"}]"#,
        ),
    );

    // LEFT JOIN anti-join pattern: `WHERE b.w IS NULL` must return unmatched rows!
    let a_path = dir.path().join("a.jsonl");
    let b_path = dir.path().join("b.jsonl");
    std::fs::write(
        &a_path,
        "{\"id\":1,\"x\":10}\n{\"id\":2,\"x\":20}\n{\"id\":3,\"x\":30}\n",
    )
    .unwrap();
    std::fs::write(&b_path, "{\"id\":1,\"w\":100}\n{\"id\":3,\"w\":null}\n").unwrap();
    let a_spec = format!("a:jsonl={}", a_path.display());
    let b_spec = format!("b:jsonl={}", b_path.display());
    for (threads, stdin_left) in [("1", true), ("1", false), ("4", false)] {
        let left_spec = if stdin_left {
            "a:jsonl=stdin".to_string()
        } else {
            a_spec.clone()
        };
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
        cmd.args([
            "query",
            "--output",
            "json",
            "--threads",
            threads,
            "--table",
            &left_spec,
            "--table",
            &b_spec,
            "select a.id as id from a left join b on a.id = b.id where b.w is null order by id",
        ]);
        if stdin_left {
            cmd.stdin(Stdio::from(std::fs::File::open(&a_path).unwrap()));
        }
        let out = cmd.output().unwrap();
        assert!(
            out.status.success(),
            "LEFT JOIN WHERE b.w IS NULL failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let parsed: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(
            parsed,
            serde_json::json!([{"id": 2}, {"id": 3}]),
            "threads={threads}, stdin_left={stdin_left}"
        );
    }

    // --- Part 2: GROUP BY / DISTINCT / Set Ops unify NULL and MISSING (PartiQL §11.1.1) ---
    let group_input = "{\"g\":\"a\"}\n{}\n{\"g\":null}\n";
    let group_path = dir.path().join("group.jsonl");
    std::fs::write(&group_path, group_input).unwrap();
    let group_spec = format!("it:jsonl={}", group_path.display());
    assert_all(
        group_input,
        "select g, count(*) as n from it group by g order by g asc",
        r#"[{"g":"a","n":1},{"g":null,"n":2}]"#,
    );
    // Multi-key GROUP BY with an inexact float key (1.0) alongside MISSING vs NULL must still coerce MISSING -> NULL.
    let multi_key_input = "{\"f\":1.0}\n{\"g\":null,\"f\":1}\n";
    assert_all(
        multi_key_input,
        "with r as (select g, f, count(*) as n from it group by g, f) select g is missing as m, g is null as u, f, n from r",
        r#"[{"m":false,"u":true,"f":1.0,"n":2}]"#,
    );
    // HAVING pushdown guard (`having_pushdown_isMissing_unsound`): GROUP BY coerces MISSING -> NULL
    // BEFORE HAVING, so `HAVING g IS MISSING` must yield 0 rows and `HAVING g IS NOT MISSING` yields all groups.
    assert_all(
        group_input,
        "select g, count(*) as n from it group by g having g is missing",
        r#"[]"#,
    );
    assert_all(
        group_input,
        "select g, count(*) as n from it group by g having g is not missing order by g asc",
        r#"[{"g":"a","n":1},{"g":null,"n":2}]"#,
    );
    // Forced-spill GROUP BY and DISTINCT unify NULL & MISSING and preserve first-occurrence MISSING on DISTINCT.
    for (env_key, sql, expected) in [
        (
            "LOGQ_SPILL_GROUP_ROWS",
            "select g, count(*) as n from it group by g order by g asc",
            serde_json::json!([{"g":"a","n":1},{"g":null,"n":2}]),
        ),
        (
            "LOGQ_SPILL_DISTINCT_ROWS",
            "with d as (select distinct g from it) select g, g is missing as m, g is null as u from d",
            serde_json::json!([
                {"g":"a","m":false,"u":false},
                {"g":null,"m":true,"u":true},
            ]),
        ),
    ] {
        for threads in ["1", "4"] {
            let out = Command::new(env!("CARGO_BIN_EXE_logq"))
                .env(env_key, "1")
                .args([
                    "query",
                    "--output",
                    "json",
                    "--threads",
                    threads,
                    "--table",
                    &group_spec,
                    sql,
                ])
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "{env_key} threads={threads} failed: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            let parsed: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
            assert_eq!(parsed, expected, "{env_key} threads={threads} `{sql}`");
        }
    }
    // DISTINCT first-occurrence MISSING vs NULL parity across row, batch, and parallel pipelines.
    assert_all(
        group_input,
        "with d as (select distinct g from it) select g, g is missing as m, g is null as u from d",
        r#"[{"g":"a","m":false,"u":false},{"g":null,"m":true,"u":true}]"#,
    );
    // Set operations: UNION, INTERSECT [ALL], EXCEPT [ALL] unify NULL and MISSING across pipelines.
    let set_l = dir.path().join("set_l.jsonl");
    let set_r = dir.path().join("set_r.jsonl");
    std::fs::write(&set_l, "{}\n{\"g\":\"a\"}\n").unwrap();
    std::fs::write(&set_r, "{\"g\":null}\n{\"g\":\"b\"}\n").unwrap();
    let set_l_spec = format!("l:jsonl={}", set_l.display());
    let set_r_spec = format!("r:jsonl={}", set_r.display());
    for (sql, expected) in [
        (
            "select g from l union select g from r order by g asc",
            serde_json::json!([{"g":"a"},{"g":"b"},{"g":null}]),
        ),
        (
            "select g from l intersect select g from r",
            serde_json::json!([{"g":null}]),
        ),
        (
            "select g from l intersect all select g from r",
            serde_json::json!([{"g":null}]),
        ),
        ("select g from l except select g from r", serde_json::json!([{"g":"a"}])),
        (
            "select g from l except all select g from r",
            serde_json::json!([{"g":"a"}]),
        ),
    ] {
        for (threads, stdin_l) in [("1", true), ("1", false), ("4", false)] {
            let l_arg = if stdin_l {
                "l:jsonl=stdin".to_string()
            } else {
                set_l_spec.clone()
            };
            let mut cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
            cmd.args([
                "query",
                "--output",
                "json",
                "--threads",
                threads,
                "--table",
                &l_arg,
                "--table",
                &set_r_spec,
                sql,
            ]);
            if stdin_l {
                cmd.stdin(Stdio::from(std::fs::File::open(&set_l).unwrap()));
            }
            let out = cmd.output().unwrap();
            assert!(
                out.status.success(),
                "setop `{sql}` threads={threads} stdin_l={stdin_l} failed: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            let parsed: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
            assert_eq!(parsed, expected, "setop `{sql}` threads={threads} stdin_l={stdin_l}");
        }
    }

    // --- Part 3: SELECT x.* qualified star expansion (PartiQL §6.3.2) ---
    let star_input = "{\"id\":1,\"k\":10}\n{\"id\":2,\"k\":20}\n";
    assert_all(
        star_input,
        "select x.* from it as x order by id",
        r#"[{"id":1,"k":10},{"id":2,"k":20}]"#,
    );
    assert_all(
        star_input,
        "select it.* from it order by it.id",
        r#"[{"id":1,"k":10},{"id":2,"k":20}]"#,
    );
    assert_all(
        star_input,
        "with c as (select id, k from it) select c.* from c order by id desc",
        r#"[{"id":2,"k":20},{"id":1,"k":10}]"#,
    );

    // Join qualified star: `SELECT a.*, b.w` keeps `a.id` (no right-side overwrite) and supports `ORDER BY a.id`;
    // `SELECT a.*, b.*` on LEFT JOIN expands matched `b` and emits no bogus fields on unmatched rows.
    let jb_path = dir.path().join("jb.jsonl");
    std::fs::write(&jb_path, "{\"id\":1,\"w\":100}\n").unwrap();
    let jb_spec = format!("b:jsonl={}", jb_path.display());
    for (sql, expected) in [
        (
            "select a.*, b.w from a join b on a.id = b.id order by a.id",
            serde_json::json!([{"id":1,"x":10,"w":100}]),
        ),
        (
            "select a.*, b.* from a left join b on a.id = b.id order by a.id",
            serde_json::json!([
                {"id":1,"x":10,"w":100},
                {"id":2,"x":20},
                {"id":3,"x":30},
            ]),
        ),
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query", "--output", "json", "--table", &a_spec, "--table", &jb_spec, sql,
            ])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "join qualified star `{sql}` failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let parsed: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(parsed, expected, "join qualified star `{sql}`");
    }

    // Nested object qualified star (PartiQL §6.3.2 Example 24) vs aliased path-wildcard array (`nested.* AS values`).
    let nested_star_input = concat!(
        "{\"nested\":{\"a\":1,\"b\":2}}\n",
        "{\"nested\":\"foo\"}\n",
        "{\"nested\":null}\n",
        "{}\n",
    );
    assert_all(
        nested_star_input,
        "select nested.* from it",
        r#"[{"a":1,"b":2},{"_1":"foo"},{},{}]"#,
    );
    assert_all(
        "{\"nested\":{\"a\":1,\"b\":2}}\n",
        "select t.nested.* from it as t",
        r#"[{"a":1,"b":2}]"#,
    );
    assert_all(
        "{\"nested\":{\"a\":1,\"b\":2}}\n",
        "select nested.* as values from it",
        r#"[{"values":[1,2]}]"#,
    );

    // Fixed-format ELB qualified star.
    let elb_out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--table",
            "e:elb=data/AWSELB.log",
            "select e.* from e limit 1",
        ])
        .output()
        .unwrap();
    assert!(
        elb_out.status.success(),
        "ELB qualified star failed: {}",
        String::from_utf8_lossy(&elb_out.stderr)
    );
    let elb_rows: serde_json::Value = serde_json::from_slice(&elb_out.stdout).unwrap();
    assert!(
        elb_rows.as_array().is_some_and(|arr| arr.len() == 1
            && arr[0]
                .as_object()
                .is_some_and(|obj| obj.contains_key("elb_status_code"))),
        "expected expanded ELB tuple, got {elb_rows}"
    );

    // Correlated outer table alias in `outer_t.*` inside a subquery is statically rejected.
    let corr_out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--table",
            &a_spec,
            "--table",
            &b_spec,
            "select (select outer_t.* from b limit 1) from a as outer_t",
        ])
        .output()
        .unwrap();
    assert!(
        !corr_out.status.success(),
        "expected correlated outer_t.* to be rejected"
    );
}

/// Derived tables (`FROM (SELECT ...) [AS] alias`) across row (stdin), batch (1t), and
/// parallel (4t) pipelines: single derived table, unaliased derived table, nested derived
/// tables, JOIN of derived tables, UNION/ORDER/LIMIT inside derived table, CTE + derived
/// table, qualified star `SELECT sub.*`, BETWEEN desugaring inside derived table, and
/// rejection of correlated sibling/outer references & double-stdin reads.
#[test]
fn derived_tables_in_from_clause_across_pipelines() {
    let dir = tempfile::tempdir().unwrap();
    let input = concat!(
        "{\"id\":1,\"g\":\"a\",\"v\":10}\n",
        "{\"id\":2,\"g\":\"a\",\"v\":20}\n",
        "{\"id\":3,\"g\":\"b\",\"v\":5}\n",
        "{\"id\":4,\"g\":\"b\",\"v\":30}\n",
    );

    // 1. Basic derived table with and without AS alias, and unaliased.
    assert_all(
        input,
        "select sub.g, sub.total from (select g, sum(v) as total from it group by g) as sub order by sub.g",
        r#"[{"g":"a","total":30},{"g":"b","total":35}]"#,
    );
    assert_all(
        input,
        "select g, total from (select g, sum(v) as total from it group by g) s where total > 30",
        r#"[{"g":"b","total":35}]"#,
    );
    assert_all(
        input,
        "select id, v from (select id, v from it where v between 10 and 25) order by id",
        r#"[{"id":1,"v":10},{"id":2,"v":20}]"#,
    );

    // 2. Qualified star (`sub.*`) and nested derived tables + CTE reference inside derived table.
    assert_all(
        input,
        "select sub.* from (select id, v * 2 as doubled from it where id <= 2) as sub order by sub.id",
        r#"[{"id":1,"doubled":20},{"id":2,"doubled":40}]"#,
    );
    assert_all(
        input,
        "select outer_s.id, outer_s.v2 from (select inner_s.id, inner_s.v + 1 as v2 from (select id, v from it where v >= 20) inner_s) outer_s order by outer_s.id",
        r#"[{"id":2,"v2":21},{"id":4,"v2":31}]"#,
    );
    assert_all(
        input,
        "with base as (select id, g, v from it where v >= 10) select d.g, count(*) as n from (select g from base) d group by d.g order by d.g",
        r#"[{"g":"a","n":2},{"g":"b","n":1}]"#,
    );

    // 3. Derived table containing UNION / ORDER BY / LIMIT, and JOIN between two derived tables.
    let a_path = dir.path().join("a.jsonl");
    let b_path = dir.path().join("b.jsonl");
    std::fs::write(&a_path, input).unwrap();
    std::fs::write(
        &b_path,
        "{\"g\":\"a\",\"label\":\"alpha\"}\n{\"g\":\"b\",\"label\":\"beta\"}\n",
    )
    .unwrap();
    let a_spec = format!("a:jsonl={}", a_path.display());
    let b_spec = format!("b:jsonl={}", b_path.display());

    for threads in ["1", "4"] {
        for (sql, expected) in [
            (
                "select x.g, y.label, x.total from (select g, sum(v) as total from a group by g) x join (select g, label from b) y on x.g = y.g order by x.g",
                serde_json::json!([
                    {"g": "a", "label": "alpha", "total": 30},
                    {"g": "b", "label": "beta", "total": 35},
                ]),
            ),
            (
                "select u.id from (select id from a where id = 1 union all select id from a where id = 4 order by id desc limit 2) u order by u.id",
                serde_json::json!([{"id": 1}, {"id": 4}]),
            ),
        ] {
            let out = Command::new(env!("CARGO_BIN_EXE_logq"))
                .args([
                    "query",
                    "--output",
                    "json",
                    "--threads",
                    threads,
                    "--table",
                    &a_spec,
                    "--table",
                    &b_spec,
                    sql,
                ])
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "derived table `{sql}` threads={threads} failed: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            let parsed: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
            assert_eq!(parsed, expected, "derived table `{sql}` threads={threads}");
        }
    }

    // 4. Correlated sibling reference inside a non-LATERAL derived table is rejected.
    let corr_sibling = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--table",
            &a_spec,
            "--table",
            &b_spec,
            "select a.id from a join (select g from b where b.g = a.g) sub on a.g = sub.g",
        ])
        .output()
        .unwrap();
    assert!(
        !corr_sibling.status.success(),
        "expected correlated sibling reference in FROM subquery to be rejected"
    );

    // 5. Reading stdin twice via derived table join spools stdin once and matches file execution.
    let double_stdin_sql =
        "select x.id from (select id from it) x join (select id from it) y on x.id = y.id order by x.id";
    let double_file = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--table",
            &format!("it:jsonl={}", a_path.display()),
            double_stdin_sql,
        ])
        .output()
        .unwrap();
    assert!(
        double_file.status.success(),
        "file baseline failed: {}",
        String::from_utf8_lossy(&double_file.stderr)
    );
    let double_stdin = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--table",
            "it:jsonl=stdin",
            double_stdin_sql,
        ])
        .stdin(Stdio::from(std::fs::File::open(&a_path).unwrap()))
        .output()
        .unwrap();
    assert!(
        double_stdin.status.success(),
        "double stdin read across derived tables failed: {}",
        String::from_utf8_lossy(&double_stdin.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&double_stdin.stdout),
        String::from_utf8_lossy(&double_file.stdout)
    );
}

#[test]
fn extended_datetime_units_match_across_row_batch_and_parallel_pipelines() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ts.jsonl");
    // Mix distinct timestamps and repeated timestamps (exercising both Utf8 and DictUtf8),
    // UTC + non-UTC offsets, pre-1970 subsecond timestamp, leap year, and Sunday/Wednesday.
    let mut rows = String::new();
    let samples = [
        "2024-05-15T14:35:22.250Z",
        "2024-05-19T00:00:00.500Z",
        "2024-01-31T12:34:56.789+05:30",
        "1969-12-31T23:59:59.250Z",
    ];
    for i in 0..40 {
        let ts = samples[i % samples.len()];
        rows.push_str(&format!("{{\"id\":{i},\"ts\":\"{ts}\"}}\n"));
    }
    std::fs::write(&path, &rows).unwrap();
    let spec = format!("it:jsonl={}", path.display());

    // Cover TypedColumn::Utf8/DictUtf8 (`ts`) and TypedColumn::DateTime (`cast(ts as timestamp)` on UTC rows).
    let queries = [
        "select id, \
         date_part('week', ts) as wk, \
         date_part('quarter', ts) as q, \
         date_part('dow', ts) as dow, \
         date_part('isodow', ts) as isodow, \
         date_part('doy', ts) as doy, \
         date_part('millisecond', ts) as ms, \
         date_part('epoch', ts) as ep, \
         date_trunc('week', ts) as tw, \
         date_trunc('month', ts) as tm, \
         date_trunc('quarter', ts) as tq, \
         date_trunc('year', ts) as ty, \
         date_add('week', 1, ts) as aw, \
         date_add('month', 1, ts) as am, \
         date_add('year', 1, ts) as ay, \
         date_diff('week', date_trunc('year', ts), ts) as dw \
         from it order by id asc",
        // Exercise TypedColumn::DateTime path (UTC-only timestamps cast to DateTime).
        "select id, \
         date_part('week', cast(ts as timestamp)) as wk, \
         date_part('quarter', cast(ts as timestamp)) as q, \
         date_part('dow', cast(ts as timestamp)) as dow, \
         date_part('isodow', cast(ts as timestamp)) as isodow, \
         date_part('doy', cast(ts as timestamp)) as doy, \
         date_part('millisecond', cast(ts as timestamp)) as ms, \
         date_part('epoch', cast(ts as timestamp)) as ep \
         from it where id != 2 and id != 6 and id != 10 and id != 14 and id != 18 \
         and id != 22 and id != 26 and id != 30 and id != 34 and id != 38 \
         order by id asc",
    ];

    for sql in queries {
        let stdin_out = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args(["query", "--output", "json", "--table", "it:jsonl=stdin", sql])
            .stdin(Stdio::from(std::fs::File::open(&path).unwrap()))
            .output()
            .unwrap();
        assert!(
            stdin_out.status.success(),
            "stdin query failed: {}",
            String::from_utf8_lossy(&stdin_out.stderr)
        );
        let expected: serde_json::Value = serde_json::from_slice(&stdin_out.stdout).unwrap();

        for threads in ["1", "4"] {
            let batch_out = Command::new(env!("CARGO_BIN_EXE_logq"))
                .args(["query", "--output", "json", "--threads", threads, "--table", &spec, sql])
                .output()
                .unwrap();
            assert!(
                batch_out.status.success(),
                "batch threads={threads} failed: {}",
                String::from_utf8_lossy(&batch_out.stderr)
            );
            let actual: serde_json::Value = serde_json::from_slice(&batch_out.stdout).unwrap();
            assert_eq!(actual, expected, "parity mismatch for threads={threads}, sql={sql}");
        }
    }
}

#[test]
fn row_grace_hash_join_spill_parity_across_inner_left_right_and_errors() {
    let dir = tempfile::tempdir().unwrap();
    let left_path = dir.path().join("left.jsonl");
    let right_path = dir.path().join("right.jsonl");

    // Mix matching keys, duplicate keys, cross-type numeric keys (1 vs 1.0, 0 vs -0.0),
    // unmatched non-null keys, and NULL/MISSING keys.
    let mut left_rows = String::new();
    left_rows.push_str("{\"lid\":0,\"k\":1,\"lv\":10}\n");
    left_rows.push_str("{\"lid\":1,\"k\":null,\"lv\":11}\n");
    left_rows.push_str("{\"lid\":2,\"lv\":12}\n"); // MISSING k
    left_rows.push_str("{\"lid\":3,\"k\":-0.0,\"lv\":13}\n");
    left_rows.push_str("{\"lid\":4,\"k\":999,\"lv\":14}\n"); // unmatched non-null k
    for i in 5..35 {
        left_rows.push_str(&format!("{{\"lid\":{i},\"k\":{},\"lv\":{}}}\n", i % 12, i * 2));
    }
    std::fs::write(&left_path, &left_rows).unwrap();

    // Pad right rows so 256 KiB --max-memory genuinely spills without env hooks too.
    let pad = "r".repeat(1200);
    let mut right_rows = String::new();
    right_rows.push_str(&format!("{{\"rid\":0,\"k\":1.0,\"rv\":5,\"pad\":\"{pad}\"}}\n"));
    right_rows.push_str(&format!("{{\"rid\":1,\"k\":1,\"rv\":15,\"pad\":\"{pad}\"}}\n"));
    right_rows.push_str(&format!("{{\"rid\":2,\"k\":0,\"rv\":3,\"pad\":\"{pad}\"}}\n"));
    right_rows.push_str(&format!("{{\"rid\":3,\"k\":null,\"rv\":9,\"pad\":\"{pad}\"}}\n"));
    right_rows.push_str(&format!("{{\"rid\":4,\"rv\":9,\"pad\":\"{pad}\"}}\n"));
    for i in 5..260 {
        right_rows.push_str(&format!(
            "{{\"rid\":{i},\"k\":{},\"rv\":{},\"pad\":\"{pad}\"}}\n",
            i % 25,
            i % 30
        ));
    }
    std::fs::write(&right_path, &right_rows).unwrap();

    let left_spec = format!("a:jsonl={}", left_path.display());
    let right_spec = format!("b:jsonl={}", right_path.display());

    // `SELECT *` over joins runs on the row `HashJoinStream` pipeline.
    for sql in [
        "select * from a join b on a.k = b.k",
        "select * from a left join b on a.k = b.k",
        "select * from a right join b on a.k = b.k",
        "select * from a left join b on a.k = b.k and a.lv >= b.rv",
        "select * from a join b on a.k = b.k limit 15",
    ] {
        let explain = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args(["explain", "--table", &left_spec, "--table", &right_spec, sql])
            .output()
            .unwrap();
        assert!(explain.status.success(), "{}", String::from_utf8_lossy(&explain.stderr));
        let explain_text = String::from_utf8_lossy(&explain.stdout);
        assert!(
            explain_text.contains("Execution pipeline: row"),
            "expected row HashJoinStream pipeline for `{sql}`:\n{explain_text}"
        );

        let baseline = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query",
                "--output",
                "ndjson",
                "--threads",
                "1",
                "--table",
                &left_spec,
                "--table",
                &right_spec,
                sql,
            ])
            .output()
            .unwrap();
        assert!(
            baseline.status.success(),
            "baseline failed for `{sql}`: {}",
            String::from_utf8_lossy(&baseline.stderr)
        );

        let forced = Command::new(env!("CARGO_BIN_EXE_logq"))
            .env("LOGQ_SPILL_JOIN_ROWS", "3")
            .args([
                "query",
                "--output",
                "ndjson",
                "--threads",
                "1",
                "--table",
                &left_spec,
                "--table",
                &right_spec,
                sql,
            ])
            .output()
            .unwrap();
        assert!(
            forced.status.success(),
            "forced row Grace spill failed for `{sql}`: {}",
            String::from_utf8_lossy(&forced.stderr)
        );
        assert_eq!(
            forced.stdout, baseline.stdout,
            "forced row Grace spill diverged from baseline for `{sql}`"
        );

        let budgeted = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query",
                "--output",
                "ndjson",
                "--threads",
                "1",
                "--max-memory",
                "256KiB",
                "--table",
                &left_spec,
                "--table",
                &right_spec,
                sql,
            ])
            .output()
            .unwrap();
        assert!(
            budgeted.status.success(),
            "budgeted row Grace spill failed for `{sql}`: {}",
            String::from_utf8_lossy(&budgeted.stderr)
        );
        assert_eq!(
            budgeted.stdout, baseline.stdout,
            "budgeted row Grace spill diverged from baseline for `{sql}`"
        );
    }

    // Also verify stdin left input with spilled right file matches file-based baseline.
    let sql = "select * from a left join b on a.k = b.k and a.lv >= b.rv";
    let baseline = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "ndjson",
            "--threads",
            "1",
            "--table",
            &left_spec,
            "--table",
            &right_spec,
            sql,
        ])
        .output()
        .unwrap();
    assert!(baseline.status.success());

    let stdin_spilled = Command::new(env!("CARGO_BIN_EXE_logq"))
        .env("LOGQ_SPILL_JOIN_ROWS", "3")
        .args([
            "query",
            "--output",
            "ndjson",
            "--threads",
            "1",
            "--max-memory",
            "256KiB",
            "--table",
            "a:jsonl=stdin",
            "--table",
            &right_spec,
            sql,
        ])
        .stdin(Stdio::from(std::fs::File::open(&left_path).unwrap()))
        .output()
        .unwrap();
    assert!(
        stdin_spilled.status.success(),
        "stdin row Grace spill failed: {}",
        String::from_utf8_lossy(&stdin_spilled.stderr)
    );
    assert_eq!(stdin_spilled.stdout, baseline.stdout);
}

#[test]
fn approx_count_distinct_spills_losslessly_across_high_cardinality_groups_and_pipelines() {
    let dir = tempfile::tempdir().unwrap();

    // 1. High-cardinality grouped query (30,000 groups, 45,000 rows) runs cleanly even at 256 KiB
    //    and 1 MiB --max-memory on both 1 and 4 threads, matching the unbudgeted answer byte-for-byte.
    let big_path = dir.path().join("hll_30k.jsonl");
    {
        use std::io::Write;
        let mut f = std::io::BufWriter::new(std::fs::File::create(&big_path).unwrap());
        for i in 0..45_000u32 {
            let g = i % 30_000;
            let v = i.wrapping_mul(2654435761u32) % 97;
            writeln!(f, "{{\"g\":{g},\"v\":{v}}}").unwrap();
        }
        f.flush().unwrap();
    }
    let big_spec = format!("it:jsonl={}", big_path.display());
    let big_sql = "select g, approx_count_distinct(v) as d from it group by g order by g asc";

    let unbudgeted = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "csv",
            "--threads",
            "1",
            "--table",
            &big_spec,
            big_sql,
        ])
        .output()
        .unwrap();
    assert!(
        unbudgeted.status.success(),
        "unbudgeted 30k approx_count_distinct failed: {}",
        String::from_utf8_lossy(&unbudgeted.stderr)
    );
    assert_eq!(unbudgeted.stdout.iter().filter(|&&b| b == b'\n').count(), 30_000);

    for (threads, budget) in [("1", "256KiB"), ("4", "256KiB"), ("4", "1MiB"), ("4", "16MiB")] {
        let spilled = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query",
                "--output",
                "csv",
                "--threads",
                threads,
                "--max-memory",
                budget,
                "--table",
                &big_spec,
                big_sql,
            ])
            .output()
            .unwrap();
        assert!(
            spilled.status.success(),
            "approx_count_distinct spill failed (threads={threads}, budget={budget}): {}",
            String::from_utf8_lossy(&spilled.stderr)
        );
        assert_eq!(
            spilled.stdout, unbudgeted.stdout,
            "approx_count_distinct spill diverged (threads={threads}, budget={budget})"
        );
    }

    // 2. Small mixed-type + NULL/MISSING + Int/Float canonical equality + ungrouped spill parity
    //    across stdin (row), batch 1t, parallel 4t, and forced spill (LOGQ_SPILL_GROUP_ROWS=3).
    let small_path = dir.path().join("hll_small.jsonl");
    let small_rows = "\
{\"g\":\"a\",\"v\":1,\"u\":\"u1\"}\n\
{\"g\":\"a\",\"v\":1.0,\"u\":\"u2\"}\n\
{\"g\":\"a\",\"v\":null,\"u\":\"u3\"}\n\
{\"g\":\"a\",\"u\":\"u4\"}\n\
{\"g\":\"a\",\"v\":2,\"u\":\"u5\"}\n\
{\"g\":\"b\",\"v\":0,\"u\":\"u6\"}\n\
{\"g\":\"b\",\"v\":-0.0,\"u\":\"u7\"}\n\
{\"g\":\"b\",\"v\":\"x\",\"u\":\"u8\"}\n\
{\"g\":\"c\",\"v\":null,\"u\":\"u9\"}\n\
{\"g\":\"d\",\"v\":10,\"u\":\"u10\"}\n\
{\"g\":\"e\",\"v\":20,\"u\":\"u11\"}\n\
{\"g\":\"f\",\"v\":30,\"u\":\"u12\"}\n";
    std::fs::write(&small_path, small_rows).unwrap();
    let small_spec = format!("it:jsonl={}", small_path.display());

    for sql in [
        "select g, approx_count_distinct(v) as d from it group by g order by g asc",
        "select count(distinct u) as exact_u, approx_count_distinct(v) as approx_v from it",
    ] {
        let row_out = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args(["query", "--output", "json", "--table", "it:jsonl=stdin", sql])
            .stdin(Stdio::from(std::fs::File::open(&small_path).unwrap()))
            .output()
            .unwrap();
        assert!(row_out.status.success(), "{}", String::from_utf8_lossy(&row_out.stderr));

        for (threads, force_spill) in [("1", false), ("4", false), ("1", true), ("4", true)] {
            let mut cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
            if force_spill {
                cmd.env("LOGQ_SPILL_GROUP_ROWS", "3");
            }
            let out = cmd
                .args([
                    "query",
                    "--output",
                    "json",
                    "--threads",
                    threads,
                    "--max-memory",
                    "256KiB",
                    "--table",
                    &small_spec,
                    sql,
                ])
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "sql=`{sql}` threads={threads} spill={force_spill} failed: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            assert_eq!(
                out.stdout, row_out.stdout,
                "sql=`{sql}` threads={threads} spill={force_spill} diverged from row stdin"
            );
        }
    }
}

/// Regression coverage for qualified-star `ORDER BY` (#5), scalar `x.*` synthetic `_N` collision
/// (#6), and `WITH`-wrapped / sibling-shadowed correlated subquery bypasses (#7).
#[test]
fn qualified_star_order_by_collision_and_with_correlation_regressions() {
    let dir = tempfile::tempdir().unwrap();

    // --- #5: `SELECT nested.* ... ORDER BY ...` must honor input, output, nested, and expr keys ---
    let nested_path = dir.path().join("nested.jsonl");
    std::fs::write(
        &nested_path,
        concat!(
            "{\"s\":1,\"nested\":{\"a\":30,\"b\":\"first\"}}\n",
            "{\"s\":3,\"nested\":{\"a\":10,\"b\":\"third\"}}\n",
            "{\"s\":2,\"nested\":{\"a\":20,\"b\":\"second\"}}\n",
        ),
    )
    .unwrap();
    let nested_spec = format!("it:jsonl={}", nested_path.display());

    for (sql, expected) in [
        (
            "select nested.* from it order by s desc",
            serde_json::json!([
                {"a": 10, "b": "third"},
                {"a": 20, "b": "second"},
                {"a": 30, "b": "first"},
            ]),
        ),
        (
            "select nested.* from it order by s desc limit 1",
            serde_json::json!([{"a": 10, "b": "third"}]),
        ),
        (
            "select nested.* from it order by a asc",
            serde_json::json!([
                {"a": 10, "b": "third"},
                {"a": 20, "b": "second"},
                {"a": 30, "b": "first"},
            ]),
        ),
        (
            "select nested.* from it order by s + 1 desc limit 1",
            serde_json::json!([{"a": 10, "b": "third"}]),
        ),
        (
            "select nested.* from it order by nested.a desc limit 1",
            serde_json::json!([{"a": 30, "b": "first"}]),
        ),
        (
            "select nested.*, 0 - s as s from it order by s asc limit 1",
            serde_json::json!([{"a": 10, "b": "third", "s": -3}]),
        ),
    ] {
        for use_stdin in [false, true] {
            let mut cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
            cmd.args([
                "query",
                "--output",
                "json",
                "--table",
                if use_stdin { "it:jsonl=stdin" } else { &nested_spec },
                sql,
            ]);
            if use_stdin {
                cmd.stdin(Stdio::from(std::fs::File::open(&nested_path).unwrap()));
            }
            let out = cmd.output().unwrap();
            assert!(
                out.status.success(),
                "sql=`{sql}` stdin={use_stdin} failed: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            let parsed: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
            assert_eq!(parsed, expected, "sql=`{sql}` stdin={use_stdin}");
        }
    }

    // Join qualified star ordered by an unselected column of the right table.
    let a_path = dir.path().join("a.jsonl");
    let b_path = dir.path().join("b.jsonl");
    std::fs::write(&a_path, "{\"id\":1,\"name\":\"a1\"}\n{\"id\":2,\"name\":\"a2\"}\n").unwrap();
    std::fs::write(
        &b_path,
        "{\"id\":1,\"w\":\"low\",\"score\":10}\n{\"id\":2,\"w\":\"high\",\"score\":99}\n",
    )
    .unwrap();
    let a_spec = format!("a:jsonl={}", a_path.display());
    let b_spec = format!("b:jsonl={}", b_path.display());
    let join_order = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--table",
            &a_spec,
            "--table",
            &b_spec,
            "select a.*, b.w from a join b on a.id = b.id order by b.score desc limit 1",
        ])
        .output()
        .unwrap();
    assert!(
        join_order.status.success(),
        "{}",
        String::from_utf8_lossy(&join_order.stderr)
    );
    let parsed: serde_json::Value = serde_json::from_slice(&join_order.stdout).unwrap();
    assert_eq!(parsed, serde_json::json!([{"id": 2, "name": "a2", "w": "high"}]));

    // --- #6: `SELECT x.*, 5` must not overwrite scalar `x.*` with positional `_1` ---
    let collide_path = dir.path().join("collide.jsonl");
    std::fs::write(
        &collide_path,
        concat!("{\"x\":{\"k\":10},\"y\":\"obj_row\"}\n", "{\"x\":42,\"y\":99}\n",),
    )
    .unwrap();
    let collide_spec = format!("it:jsonl={}", collide_path.display());
    for (sql, check_vals) in [
        (
            "select x.*, 5 from it",
            vec![serde_json::json!(42), serde_json::json!(5)],
        ),
        (
            "select x.*, y.*, 5 from it",
            vec![serde_json::json!(42), serde_json::json!(99), serde_json::json!(5)],
        ),
        (
            "select x.*, 5 as _1 from it",
            vec![serde_json::json!(42), serde_json::json!(5)],
        ),
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args(["query", "--output", "json", "--table", &collide_spec, sql])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "sql=`{sql}` failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let parsed: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        let row1 = parsed.as_array().unwrap()[1].as_object().unwrap();
        assert_eq!(
            row1.len(),
            check_vals.len(),
            "sql=`{sql}` lost column due to _N collision: {row1:?}"
        );
        for v in &check_vals {
            assert!(
                row1.values().any(|rv| rv == v),
                "sql=`{sql}` missing expected value {v} in {row1:?}"
            );
        }
    }

    // --- #7: Correlated references inside `WITH`-wrapped subqueries / derived tables must error ---
    for correlated_sql in [
        "select a.id from a where exists (with c as (select b.id from b where b.id = a.id) select c.id from c)",
        "select a.id from a where a.id in (with c as (select b.id from b where b.id = a.id) select c.id from c)",
        "select a.id from a join (with c as (select b.id from b where b.id = a.id) select c.id from c) sub on a.id = sub.id",
        "select a.id from a join (select b.id from b where b.id = a.id) as a_sub on a.id = 1",
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query",
                "--output",
                "json",
                "--table",
                &a_spec,
                "--table",
                &b_spec,
                correlated_sql,
            ])
            .output()
            .unwrap();
        assert!(
            !out.status.success(),
            "correlated query `{correlated_sql}` should have failed, got stdout={}",
            String::from_utf8_lossy(&out.stdout)
        );
        let stderr = String::from_utf8_lossy(&out.stderr).to_ascii_lowercase();
        assert!(
            stderr.contains("correlat"),
            "expected correlated subquery error for `{correlated_sql}`, got: {stderr}"
        );
    }
}

/// Regression coverage for Grace Hash Join false-positive single-key skew (#8) and per-partition
/// tempfile FD exhaustion under tight `ulimit -n` (#9).
#[test]
fn grace_hash_join_two_key_collision_and_fd_limit_regressions() {
    let dir = tempfile::tempdir().unwrap();

    // --- #8: Two distinct keys (`k=0` and `k=26`) colliding into one sub-partition on seed=1 ---
    // Each key fits under the 160 KiB budget on its own (~100 KiB), while together (~200 KiB)
    // they overflow and force recursive repartitioning; colliding on seed=1 must retry seed=2
    // instead of falsely failing with single-key skew.
    let skew_l = dir.path().join("two_key_l.jsonl");
    let skew_r = dir.path().join("two_key_r.jsonl");
    let payload = "p".repeat(120);
    {
        let mut lf = std::io::BufWriter::new(std::fs::File::create(&skew_l).unwrap());
        writeln!(lf, "{{\"k\":0,\"lv\":1}}").unwrap();
        writeln!(lf, "{{\"k\":26,\"lv\":2}}").unwrap();
        let mut rf = std::io::BufWriter::new(std::fs::File::create(&skew_r).unwrap());
        for i in 0..260 {
            let k = if i % 2 == 0 { 0 } else { 26 };
            writeln!(rf, "{{\"k\":{k},\"i\":{i},\"pad\":\"{payload}\"}}").unwrap();
        }
    }
    let l_spec = format!("a:jsonl={}", skew_l.display());
    let r_spec = format!("b:jsonl={}", skew_r.display());
    let two_key_sql = "select a.k as ak, count(*) as c from a join b on a.k = b.k group by a.k order by a.k asc";

    for use_stdin in [false, true] {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
        cmd.env("LOGQ_SPILL_JOIN_ROWS", "20").args([
            "query",
            "--output",
            "json",
            "--threads",
            "1",
            "--max-memory",
            "160KiB",
            "--table",
            if use_stdin { "a:jsonl=stdin" } else { &l_spec },
            "--table",
            &r_spec,
            two_key_sql,
        ]);
        if use_stdin {
            cmd.stdin(Stdio::from(std::fs::File::open(&skew_l).unwrap()));
        }
        let out = cmd.output().unwrap();
        assert!(
            out.status.success(),
            "two-key Grace join (stdin={use_stdin}) falsely reported skew: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let parsed: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(parsed, serde_json::json!([{"ak": 0, "c": 130}, {"ak": 26, "c": 130}]));
    }

    // --- #9: Many-partition Grace join (both batch and row/stdin) must stay well within low FD limits ---
    let fd_l = dir.path().join("fd_l.jsonl");
    let fd_r = dir.path().join("fd_r.jsonl");
    {
        let mut lf = std::io::BufWriter::new(std::fs::File::create(&fd_l).unwrap());
        let mut rf = std::io::BufWriter::new(std::fs::File::create(&fd_r).unwrap());
        for i in 0..6_000 {
            writeln!(lf, "{{\"k\":{i},\"lv\":{i},\"pad\":\"{payload}\"}}").unwrap();
            writeln!(rf, "{{\"k\":{i},\"rv\":{i},\"pad\":\"{payload}\"}}").unwrap();
        }
    }
    let bin = env!("CARGO_BIN_EXE_logq");
    let fd_sql = "select a.k as k, b.rv as rv from a join b on a.k = b.k order by a.k asc";

    // Run under a tight soft FD limit (`ulimit -n 36`) with 32 hash partitions (`16MiB` + hook)
    // and recursive `256KiB` spills to prove all partition runs share ONE tempfile FD instead of
    // opening 32+ per-partition tempfiles.
    #[cfg(unix)]
    for (budget, force_hook) in [("256KiB", false), ("16MiB", true)] {
        for use_stdin in [false, true] {
            let env_prefix = if force_hook { "LOGQ_SPILL_JOIN_ROWS=50 " } else { "" };
            let cmd_str = if use_stdin {
                format!(
                    "ulimit -n 36 && {env_prefix}\"{bin}\" query --output csv --threads 1 --max-memory {budget} --table a:jsonl=stdin --table \"b:jsonl={}\" \"{fd_sql}\" < \"{}\"",
                    fd_r.display(),
                    fd_l.display()
                )
            } else {
                format!(
                    "ulimit -n 36 && {env_prefix}\"{bin}\" query --output csv --threads 1 --max-memory {budget} --table \"a:jsonl={}\" --table \"b:jsonl={}\" \"{fd_sql}\"",
                    fd_l.display(),
                    fd_r.display()
                )
            };
            let out = Command::new("/bin/sh").args(["-c", &cmd_str]).output().unwrap();
            assert!(
                out.status.success(),
                "Grace join (budget={budget}, stdin={use_stdin}) exhausted FDs under ulimit -n 36: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            let lines = out.stdout.iter().filter(|&&b| b == b'\n').count();
            assert_eq!(
                lines, 6_000,
                "unexpected output row count (budget={budget}, stdin={use_stdin})"
            );
        }
    }
}

/// Regression coverage for table-name qualification (#1), unmatched LEFT JOIN column preservation
/// (#2), grouped SELECT column order (#3), duplicate group-key aliases (#4), GROUP BY input-vs-
/// alias scoping (P2-h), and aliased derived table batch execution (P2-i).
#[test]
fn table_qualifier_left_join_groupby_projection_and_derived_alias_regressions() {
    let dir = tempfile::tempdir().unwrap();

    // --- #1: Unaliased table name as qualifier (`SELECT u.id FROM u`, `IN (SELECT u.id FROM u)`) ---
    let t_path = dir.path().join("t.jsonl");
    let u_path = dir.path().join("u.jsonl");
    std::fs::write(
        &t_path,
        "{\"id\":1,\"v\":10}\n{\"id\":2,\"v\":20}\n{\"id\":3,\"v\":30}\n",
    )
    .unwrap();
    std::fs::write(&u_path, "{\"id\":2,\"v\":200}\n{\"id\":3,\"v\":300}\n").unwrap();
    let t_spec = format!("t:jsonl={}", t_path.display());
    let u_spec = format!("u:jsonl={}", u_path.display());

    for (sql, tables, expected) in [
        (
            "select u.id from u order by u.id asc",
            vec![u_spec.as_str()],
            serde_json::json!([{"id": 2}, {"id": 3}]),
        ),
        (
            "select u.id, u.v from u where u.v > 200 order by u.id",
            vec![u_spec.as_str()],
            serde_json::json!([{"id": 3, "v": 300}]),
        ),
        (
            "select t.id from t where t.id in (select u.id from u) order by t.id asc",
            vec![t_spec.as_str(), u_spec.as_str()],
            serde_json::json!([{"id": 2}, {"id": 3}]),
        ),
        (
            "with c as (select id, v from u) select c.id from c where c.v >= 200 order by c.id asc",
            vec![u_spec.as_str()],
            serde_json::json!([{"id": 2}, {"id": 3}]),
        ),
        (
            "select u.id, count(*) as c from u group by u.id order by u.id asc",
            vec![u_spec.as_str()],
            serde_json::json!([{"id": 2, "c": 1}, {"id": 3, "c": 1}]),
        ),
    ] {
        for (threads, use_stdin_first) in [("1", true), ("1", false), ("4", false)] {
            let mut cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
            cmd.args(["query", "--output", "json", "--threads", threads]);
            for (idx, spec) in tables.iter().enumerate() {
                let arg = if use_stdin_first && idx == 0 {
                    let name = spec.split(':').next().unwrap();
                    format!("{name}:jsonl=stdin")
                } else {
                    (*spec).to_string()
                };
                cmd.args(["--table", &arg]);
            }
            cmd.arg(sql);
            if use_stdin_first {
                let first_path = tables[0].split('=').nth(1).unwrap();
                cmd.stdin(Stdio::from(std::fs::File::open(first_path).unwrap()));
            }
            let out = cmd.output().unwrap();
            assert!(
                out.status.success(),
                "#1 sql=`{sql}` threads={threads} stdin={use_stdin_first} failed: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            let parsed: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
            assert_eq!(
                parsed, expected,
                "#1 sql=`{sql}` threads={threads} stdin={use_stdin_first}"
            );
        }
    }

    // --- #2: Unmatched LEFT JOIN must preserve left columns (never overwrite with right NULLs) ---
    let lj_a = dir.path().join("lj_a.jsonl");
    let lj_b = dir.path().join("lj_b.jsonl");
    std::fs::write(&lj_a, "{\"k\":1,\"v\":10}\n{\"k\":2,\"v\":20}\n").unwrap();
    std::fs::write(&lj_b, "{\"k\":1,\"v\":100,\"w\":\"ok\"}\n").unwrap();
    let lj_a_spec = format!("a:jsonl={}", lj_a.display());
    let lj_b_spec = format!("b:jsonl={}", lj_b.display());

    for (sql, expected) in [
        (
            "select * from a left join b on a.k = b.k order by a.k asc",
            serde_json::json!([
                {"k": 1, "v": 100, "w": "ok"},
                {"k": 2, "v": 20, "w": null},
            ]),
        ),
        (
            "select k, v, w from a left join b on a.k = b.k order by a.k asc",
            serde_json::json!([
                {"k": 1, "v": 100, "w": "ok"},
                {"k": 2, "v": 20, "w": null},
            ]),
        ),
        // Non-equi LeftJoinStream must also preserve unmatched left columns.
        (
            "select * from a left join b on a.k = b.k and a.v > 999 order by a.k asc",
            serde_json::json!([
                {"k": 1, "v": 10, "w": null},
                {"k": 2, "v": 20, "w": null},
            ]),
        ),
        (
            "select * from a left join b on a.k < b.k order by a.k asc",
            serde_json::json!([
                {"k": 1, "v": 10, "w": null},
                {"k": 2, "v": 20, "w": null},
            ]),
        ),
    ] {
        for (threads, use_stdin, force_spill) in [
            ("1", true, false),
            ("1", true, true),
            ("1", false, false),
            ("4", false, false),
            ("1", false, true),
        ] {
            let mut cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
            if force_spill {
                cmd.env("LOGQ_SPILL_JOIN_ROWS", "1");
            }
            cmd.args([
                "query",
                "--output",
                "json",
                "--threads",
                threads,
                "--table",
                if use_stdin { "a:jsonl=stdin" } else { &lj_a_spec },
                "--table",
                &lj_b_spec,
                sql,
            ]);
            if use_stdin {
                cmd.stdin(Stdio::from(std::fs::File::open(&lj_a).unwrap()));
            }
            let out = cmd.output().unwrap();
            assert!(
                out.status.success(),
                "#2 sql=`{sql}` threads={threads} stdin={use_stdin} spill={force_spill} failed: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            let parsed: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
            assert_eq!(
                parsed, expected,
                "#2 sql=`{sql}` threads={threads} stdin={use_stdin} spill={force_spill}"
            );
        }
    }

    // --- #3 & #4 & P2-h: GROUP BY column order, duplicate key aliases, omitted keys, input-first ---
    let gb_path = dir.path().join("gb.jsonl");
    std::fs::write(
        &gb_path,
        concat!(
            "{\"k\":1,\"k2\":\"a\",\"v\":10}\n",
            "{\"k\":1,\"k2\":\"a\",\"v\":20}\n",
            "{\"k\":2,\"k2\":\"b\",\"v\":30}\n",
        ),
    )
    .unwrap();
    let gb_spec = format!("it:jsonl={}", gb_path.display());

    // Exact CSV column order check (header + positional values).
    for (sql, expected_csv) in [
        (
            "select count(*) as c, k from it group by k order by k asc",
            "c,k\n2,1\n1,2\n",
        ),
        (
            "select k2, k, count(*) as c from it group by k, k2 order by k asc",
            "k2,k,c\na,1,2\nb,2,1\n",
        ),
        ("select count(*) as c from it group by k order by k asc", "c\n2\n1\n"),
        (
            "select k as k0, k as k1, count(*) as c from it group by k order by k0 asc",
            "k0,k1,c\n1,1,2\n2,2,1\n",
        ),
        (
            "select k as k0, k as k1 from it group by k order by k0 asc",
            "k0,k1\n1,1\n2,2\n",
        ),
        (
            "select k as k0, k as k1, count(*) as c from it group by k having k = 1",
            "k0,k1,c\n1,1,2\n",
        ),
        (
            "select k as k0, k as k1, count(*) as c from it group by k having k0 = 2",
            "k0,k1,c\n2,2,1\n",
        ),
        // P2-h: `GROUP BY k` prefers input column `k` over self-shadowing alias `k + 1 AS k`,
        // while `GROUP BY alias_only` resolves a new alias.
        (
            "select k + 1 as k, count(*) as c from it group by k order by k asc",
            "k,c\n2,2\n3,1\n",
        ),
        (
            "select k + 1 as k_plus, count(*) as c from it group by k_plus order by k_plus asc",
            "k_plus,c\n2,2\n3,1\n",
        ),
    ] {
        for (threads, use_stdin) in [("1", true), ("1", false), ("4", false)] {
            let mut cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
            cmd.args([
                "query",
                "--output",
                "csv",
                "--header",
                "--threads",
                threads,
                "--table",
                if use_stdin { "it:jsonl=stdin" } else { &gb_spec },
                sql,
            ]);
            if use_stdin {
                cmd.stdin(Stdio::from(std::fs::File::open(&gb_path).unwrap()));
            }
            let out = cmd.output().unwrap();
            assert!(
                out.status.success(),
                "#3/#4 sql=`{sql}` threads={threads} stdin={use_stdin} failed: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            assert_eq!(
                String::from_utf8_lossy(&out.stdout),
                expected_csv,
                "#3/#4 sql=`{sql}` threads={threads} stdin={use_stdin}"
            );
        }
    }

    // --- P2-i: Aliased derived tables `(SELECT ...) s` must stay on the batch pipeline ---
    for sql in [
        "select k from (select k, v from it) s",
        "select * from (select k, v from it) s",
        "select s.k from (select k, v from it) s",
        "select * from (select k, v from it) s where s.k > 1",
        "select k from (select * from it) s",
        "select s.k from (select * from it) s",
    ] {
        let explain = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args(["explain", "--table", &gb_spec, sql])
            .output()
            .unwrap();
        assert!(
            explain.status.success(),
            "explain failed for `{sql}`: {}",
            String::from_utf8_lossy(&explain.stderr)
        );
        let explain_out = String::from_utf8_lossy(&explain.stdout);
        assert!(
            explain_out.contains("Execution pipeline: batch"),
            "P2-i: derived table `{sql}` fell back to row pipeline:\n{explain_out}"
        );
    }
}

#[test]
fn spill_row_distinct_single_group_unbounded_and_approx_percentile() {
    use std::fmt::Write as _;
    let dir = tempfile::tempdir().unwrap();

    // --- #10: Row `DistinctStream` (`SELECT DISTINCT *`) must spill cleanly under tight memory ---
    // Include duplicates both early and late (spanning the pre-spill / post-spill boundary)
    // to verify exact first-occurrence order and cross-boundary deduplication.
    let distinct_path = dir.path().join("distinct_30k.jsonl");
    let mut distinct_data = String::with_capacity(2_400_000);
    for i in 0..30_000usize {
        let key = if i >= 25_000 { i - 25_000 } else { i };
        writeln!(
            distinct_data,
            "{{\"id\":{key},\"tag\":\"row-{key:05}-payload-0123456789abcdef\"}}"
        )
        .unwrap();
    }
    std::fs::write(&distinct_path, &distinct_data).unwrap();
    let distinct_spec = format!("it:jsonl={}", distinct_path.display());

    let baseline_distinct = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "ndjson",
            "--table",
            &distinct_spec,
            "select distinct * from it",
        ])
        .output()
        .unwrap();
    assert!(
        baseline_distinct.status.success(),
        "{}",
        String::from_utf8_lossy(&baseline_distinct.stderr)
    );
    assert_eq!(
        baseline_distinct.stdout.iter().filter(|&&b| b == b'\n').count(),
        25_000,
        "expected 25,000 unique rows"
    );

    for budget in ["2MiB", "256KiB"] {
        let spilled = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query",
                "--output",
                "ndjson",
                "--max-memory",
                budget,
                "--table",
                &distinct_spec,
                "select distinct * from it",
            ])
            .output()
            .unwrap();
        assert!(
            spilled.status.success(),
            "#10 SELECT DISTINCT * failed under --max-memory {budget}: {}",
            String::from_utf8_lossy(&spilled.stderr)
        );
        assert_eq!(
            spilled.stdout, baseline_distinct.stdout,
            "#10 SELECT DISTINCT * under --max-memory {budget} diverged from unbudgeted output"
        );
    }

    // --- #11: Single large group & skewed groups with SUM/AVG/COUNT(DISTINCT) & PERCENTILE_DISC ---
    let single_group_path = dir.path().join("single_group.jsonl");
    let skewed_group_path = dir.path().join("skewed_group.jsonl");
    let mut single_data = String::with_capacity(400_000);
    let mut skewed_data = String::with_capacity(500_000);
    for i in 0..10_000i64 {
        let x = i % 7_500; // duplicates + 7,500 distinct values
        let y = (i % 13) - 6;
        writeln!(single_data, "{{\"k\":\"hot\",\"x\":{x},\"y\":{y}}}").unwrap();
        writeln!(skewed_data, "{{\"k\":\"hot\",\"x\":{x},\"y\":{y}}}").unwrap();
    }
    for g in 0..100i64 {
        for j in 0..5i64 {
            let x = g * 10 + (j % 3);
            writeln!(skewed_data, "{{\"k\":\"g{g:03}\",\"x\":{x},\"y\":{j}}}").unwrap();
        }
    }
    std::fs::write(&single_group_path, &single_data).unwrap();
    std::fs::write(&skewed_group_path, &skewed_data).unwrap();
    let single_spec = format!("it:jsonl={}", single_group_path.display());
    let skewed_spec = format!("it:jsonl={}", skewed_group_path.display());

    let unbounded_queries = [
        "select k, sum(distinct x) as sd, avg(distinct x) as ad, count(distinct x) as cd, sum(y) as sy from it group by k order by k asc",
        "select k, percentile_disc(0.5) within group (order by x) as p50, percentile_disc(0.9) within group (order by x desc) as p90d, count(*) as c from it group by k order by k asc",
    ];
    for (label, spec) in [("single-group", &single_spec), ("skewed-group", &skewed_spec)] {
        for sql in unbounded_queries {
            let base = Command::new(env!("CARGO_BIN_EXE_logq"))
                .args(["query", "--output", "json", "--threads", "1", "--table", spec, sql])
                .output()
                .unwrap();
            assert!(
                base.status.success(),
                "{label} baseline failed: {}",
                String::from_utf8_lossy(&base.stderr)
            );
            for threads in ["1", "4"] {
                let spilled = Command::new(env!("CARGO_BIN_EXE_logq"))
                    .args([
                        "query",
                        "--output",
                        "json",
                        "--threads",
                        threads,
                        "--max-memory",
                        "256KiB",
                        "--table",
                        spec,
                        sql,
                    ])
                    .output()
                    .unwrap();
                assert!(
                    spilled.status.success(),
                    "#11 {label} threads={threads} failed under 256KiB for `{sql}`: {}",
                    String::from_utf8_lossy(&spilled.stderr)
                );
                assert_eq!(
                    spilled.stdout, base.stdout,
                    "#11 {label} threads={threads} under 256KiB diverged for `{sql}`"
                );
            }
        }
    }

    // --- `approx_percentile` spill (high-cardinality groups + single large group under 256KiB) ---
    let ap_many_path = dir.path().join("ap_many.jsonl");
    let mut ap_many = String::with_capacity(600_000);
    for g in 0..5_000i64 {
        for j in 0..3i64 {
            let x = g * 10 + j * 3;
            writeln!(ap_many, "{{\"k\":\"grp-{g:04}\",\"x\":{x}}}").unwrap();
        }
    }
    std::fs::write(&ap_many_path, &ap_many).unwrap();
    let ap_many_spec = format!("it:jsonl={}", ap_many_path.display());

    let ap_sql = "select k, approx_percentile(0.5) within group (order by x) as ap50, approx_percentile(0.95) within group (order by x desc) as ap95d, count(*) as c from it group by k order by k asc";
    let ap_base = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args(["query", "--output", "json", "--table", &ap_many_spec, ap_sql])
        .output()
        .unwrap();
    assert!(ap_base.status.success(), "{}", String::from_utf8_lossy(&ap_base.stderr));

    let ap_spilled = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--max-memory",
            "256KiB",
            "--table",
            &ap_many_spec,
            ap_sql,
        ])
        .output()
        .unwrap();
    assert!(
        ap_spilled.status.success(),
        "approx_percentile spill failed under 256KiB: {}",
        String::from_utf8_lossy(&ap_spilled.stderr)
    );
    assert_eq!(
        ap_spilled.stdout, ap_base.stdout,
        "approx_percentile spill output diverged for 5,000 small groups"
    );

    // Single large group (12,000 rows) with approx_percentile under 256KiB (exercises TDigest
    // buffer compression + centroid serialization across spill chunks).
    let ap_big_path = dir.path().join("ap_big.jsonl");
    let mut ap_big = String::with_capacity(400_000);
    for i in 1..=12_000i64 {
        writeln!(ap_big, "{{\"k\":\"big\",\"x\":{i}}}").unwrap();
    }
    std::fs::write(&ap_big_path, &ap_big).unwrap();
    let ap_big_spec = format!("it:jsonl={}", ap_big_path.display());
    let ap_big_out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--max-memory",
            "256KiB",
            "--table",
            &ap_big_spec,
            "select k, approx_percentile(0.5) within group (order by x) as ap50, count(*) as c from it group by k",
        ])
        .output()
        .unwrap();
    assert!(
        ap_big_out.status.success(),
        "approx_percentile single-group under 256KiB failed: {}",
        String::from_utf8_lossy(&ap_big_out.stderr)
    );
    let ap_big_json: serde_json::Value = serde_json::from_slice(&ap_big_out.stdout).unwrap();
    let ap50 = ap_big_json[0]["ap50"].as_f64().unwrap();
    assert!(
        (ap50 - 6000.0).abs() < 200.0,
        "expected approx median ~6000, got {ap50}"
    );
    assert_eq!(ap_big_json[0]["c"], serde_json::json!(12_000));
}

/// `FULL [OUTER] JOIN` (equi-join, residual `ON`, non-equi nested loop, 3-table chained joins,
/// `NULL`/`MISSING` keys on both sides, bare/qualified colliding columns, empty inputs,
/// `WHERE` filter non-pushdown per `join_push_left_filter_full_unsound` /
/// `join_push_right_filter_full_unsound`, residual error cutoff, and Grace Hash Join spill on
/// both batch and row pipelines).
#[test]
fn full_outer_join_semantics_spill_and_pipelines() {
    use std::fmt::Write as _;

    let dir = tempfile::tempdir().unwrap();
    let a_path = dir.path().join("a.jsonl");
    let b_path = dir.path().join("b.jsonl");
    let c_path = dir.path().join("c.jsonl");
    let empty_path = dir.path().join("empty.jsonl");

    // Table a: unmatched left (k=1), matched (k=2 twice), NULL key, MISSING key, sparse row.
    std::fs::write(
        &a_path,
        concat!(
            "{\"k\":1,\"x\":10,\"s\":\"a1\"}\n",
            "{\"k\":2,\"x\":20,\"s\":\"a2a\"}\n",
            "{\"k\":2,\"x\":25,\"s\":\"a2b\"}\n",
            "{\"k\":null,\"x\":99,\"s\":\"anull\"}\n",
            "{\"x\":88,\"s\":\"amiss\"}\n",
        ),
    )
    .unwrap();
    // Table b: matched (k=2), unmatched right (k=3), NULL key, MISSING key, unmatched right (k=4).
    std::fs::write(
        &b_path,
        concat!(
            "{\"k\":2,\"y\":200,\"s\":\"b2\"}\n",
            "{\"k\":3,\"y\":300,\"s\":\"b3\"}\n",
            "{\"k\":null,\"y\":900,\"s\":\"bnull\"}\n",
            "{\"y\":800,\"s\":\"bmiss\"}\n",
            "{\"k\":4,\"y\":400,\"s\":\"b4\"}\n",
        ),
    )
    .unwrap();
    std::fs::write(
        &c_path,
        concat!(
            "{\"k\":2,\"z\":2000}\n",
            "{\"k\":4,\"z\":4000}\n",
            "{\"k\":5,\"z\":5000}\n",
        ),
    )
    .unwrap();
    std::fs::write(&empty_path, "").unwrap();

    let run_all = |sql: &str, tables: &[(&str, &std::path::Path)]| -> serde_json::Value {
        let mut baseline: Option<serde_json::Value> = None;
        // 1: batch (t=1), 2: batch parallel (t=4), 3: batch Grace spill, 4: row (stdin), 5: row Grace spill
        for mode in ["batch1", "batch4", "batch_spill", "row", "row_spill"] {
            let mut cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
            cmd.args(["query", "--output", "json"]);
            if mode == "batch4" {
                cmd.args(["--threads", "4"]);
            } else {
                cmd.args(["--threads", "1"]);
            }
            if mode == "batch_spill" || mode == "row_spill" {
                cmd.args(["--max-memory", "256KiB"]);
                cmd.env("LOGQ_SPILL_JOIN_ROWS", "2");
            }
            for (idx, (name, path)) in tables.iter().enumerate() {
                if (mode == "row" || mode == "row_spill") && idx == 0 {
                    cmd.args(["--table", &format!("{name}:jsonl=stdin")]);
                    cmd.env("LOGQ_STDIN_ROW_READER", "1");
                    cmd.stdin(Stdio::from(std::fs::File::open(path).unwrap()));
                } else {
                    cmd.args(["--table", &format!("{name}:jsonl={}", path.display())]);
                }
            }
            cmd.arg(sql);
            let out = cmd.output().unwrap();
            assert!(
                out.status.success(),
                "mode={mode} failed for `{sql}`: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            let val: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
            match &baseline {
                None => baseline = Some(val),
                Some(exp) => assert_eq!(&val, exp, "mode={mode} diverged from batch1 for `{sql}`"),
            }
        }
        baseline.unwrap()
    };

    // 1. Basic FULL OUTER JOIN & FULL JOIN (exact arrival order: left rows first, then unmatched right rows).
    let basic = run_all(
        "select a.k as ak, a.x as ax, b.k as bk, b.y as by_val from a full outer join b on a.k = b.k",
        &[("a", &a_path), ("b", &b_path)],
    );
    assert_eq!(
        basic,
        serde_json::json!([
            {"ak": 1, "ax": 10, "bk": null, "by_val": null},
            {"ak": 2, "ax": 20, "bk": 2, "by_val": 200},
            {"ak": 2, "ax": 25, "bk": 2, "by_val": 200},
            {"ak": null, "ax": 99, "bk": null, "by_val": null},
            {"ak": null, "ax": 88, "bk": null, "by_val": null},
            {"ak": null, "ax": null, "bk": 3, "by_val": 300},
            {"ak": null, "ax": null, "bk": null, "by_val": 900},
            {"ak": null, "ax": null, "bk": null, "by_val": 800},
            {"ak": null, "ax": null, "bk": 4, "by_val": 400},
        ])
    );
    let short_syntax = run_all(
        "select a.k as ak, a.x as ax, b.k as bk, b.y as by_val from a full join b on a.k = b.k",
        &[("a", &a_path), ("b", &b_path)],
    );
    assert_eq!(short_syntax, basic);

    // 2. Residual ON predicate: if equi-key matches (k=2) but residual fails for ALL left rows,
    //    both the left rows AND the right row (k=2) must appear unmatched!
    let res_unmatched = run_all(
        "select a.k as ak, a.x as ax, b.k as bk, b.y as by_val from a full outer join b on a.k = b.k and a.x > 100",
        &[("a", &a_path), ("b", &b_path)],
    );
    assert_eq!(
        res_unmatched,
        serde_json::json!([
            {"ak": 1, "ax": 10, "bk": null, "by_val": null},
            {"ak": 2, "ax": 20, "bk": null, "by_val": null},
            {"ak": 2, "ax": 25, "bk": null, "by_val": null},
            {"ak": null, "ax": 99, "bk": null, "by_val": null},
            {"ak": null, "ax": 88, "bk": null, "by_val": null},
            {"ak": null, "ax": null, "bk": 2, "by_val": 200},
            {"ak": null, "ax": null, "bk": 3, "by_val": 300},
            {"ak": null, "ax": null, "bk": null, "by_val": 900},
            {"ak": null, "ax": null, "bk": null, "by_val": 800},
            {"ak": null, "ax": null, "bk": 4, "by_val": 400},
        ])
    );

    // 3. Bare colliding columns & SELECT *: unmatched left preserves left's `k`/`s`; unmatched right
    //    preserves right's `k`/`s` (`gatherBareLeftJoin_eq_merge` & `gatherBareFullUnmatchedLeft_eq_merge`).
    let bare = run_all(
        "select k, s, x, y from a full outer join b on a.k = b.k",
        &[("a", &a_path), ("b", &b_path)],
    );
    assert_eq!(
        bare,
        serde_json::json!([
            {"k": 1, "s": "a1", "x": 10, "y": null},
            {"k": 2, "s": "b2", "x": 20, "y": 200},
            {"k": 2, "s": "b2", "x": 25, "y": 200},
            {"k": null, "s": "anull", "x": 99, "y": null},
            {"k": null, "s": "amiss", "x": 88, "y": null},
            {"k": 3, "s": "b3", "x": null, "y": 300},
            {"k": null, "s": "bnull", "x": null, "y": 900},
            {"k": null, "s": "bmiss", "x": null, "y": 800},
            {"k": 4, "s": "b4", "x": null, "y": 400},
        ])
    );
    let _star = run_all(
        "select * from a full outer join b on a.k = b.k",
        &[("a", &a_path), ("b", &b_path)],
    );

    // 4. Filter pushdown soundness (`join_push_left_filter_full_unsound` & `join_push_right_filter_full_unsound`):
    //    filtering a matched key after FULL OUTER JOIN must NOT invent an unmatched row on the other side!
    let filter_left = run_all(
        "select a.k as ak, b.k as bk from a full outer join b on a.k = b.k where a.x > 22",
        &[("a", &a_path), ("b", &b_path)],
    );
    assert_eq!(
        filter_left,
        serde_json::json!([
            {"ak": 2, "bk": 2},
            {"ak": null, "bk": null},
            {"ak": null, "bk": null},
        ])
    );
    let filter_right = run_all(
        "select a.k as ak, b.k as bk from a full outer join b on a.k = b.k where b.y > 250",
        &[("a", &a_path), ("b", &b_path)],
    );
    assert_eq!(
        filter_right,
        serde_json::json!([
            {"ak": null, "bk": 3},
            {"ak": null, "bk": null},
            {"ak": null, "bk": null},
            {"ak": null, "bk": 4},
        ])
    );
    // Anti-join / unmatched-only queries via IS NULL.
    let only_right_unmatched = run_all(
        "select b.k as bk, b.y as by_val from a full outer join b on a.k = b.k where a.x is null",
        &[("a", &a_path), ("b", &b_path)],
    );
    assert_eq!(
        only_right_unmatched,
        serde_json::json!([
            {"bk": 3, "by_val": 300},
            {"bk": null, "by_val": 900},
            {"bk": null, "by_val": 800},
            {"bk": 4, "by_val": 400},
        ])
    );

    // 5. Empty left and empty right tables (including spilled right with empty left!).
    let empty_left = run_all(
        "select a.k as ak, b.k as bk, b.y as by_val from a full outer join b on a.k = b.k",
        &[("a", &empty_path), ("b", &b_path)],
    );
    assert_eq!(
        empty_left,
        serde_json::json!([
            {"ak": null, "bk": 2, "by_val": 200},
            {"ak": null, "bk": 3, "by_val": 300},
            {"ak": null, "bk": null, "by_val": 900},
            {"ak": null, "bk": null, "by_val": 800},
            {"ak": null, "bk": 4, "by_val": 400},
        ])
    );
    let empty_right = run_all(
        "select a.k as ak, a.x as ax, b.k as bk from a full outer join b on a.k = b.k",
        &[("a", &a_path), ("b", &empty_path)],
    );
    assert_eq!(
        empty_right,
        serde_json::json!([
            {"ak": 1, "ax": 10, "bk": null},
            {"ak": 2, "ax": 20, "bk": null},
            {"ak": 2, "ax": 25, "bk": null},
            {"ak": null, "ax": 99, "bk": null},
            {"ak": null, "ax": 88, "bk": null},
        ])
    );

    // 6. 3-table chained joins combining FULL OUTER JOIN with LEFT JOIN and another FULL OUTER JOIN.
    let chain_fl = run_all(
        "select a.k as ak, b.k as bk, c.k as ck, c.z as cz from a full outer join b on a.k = b.k left join c on b.k = c.k order by ak asc, bk asc, ck asc",
        &[("a", &a_path), ("b", &b_path), ("c", &c_path)],
    );
    assert_eq!(chain_fl.as_array().unwrap().len(), 9);
    let chain_ff = run_all(
        "select a.k as ak, b.k as bk, c.k as ck from a full outer join b on a.k = b.k full outer join c on b.k = c.k order by ak asc, bk asc, ck asc",
        &[("a", &a_path), ("b", &b_path), ("c", &c_path)],
    );
    // 9 rows from (a full b) + 1 unmatched row from c (k=5) = 10 rows.
    assert_eq!(chain_ff.as_array().unwrap().len(), 10);

    // 7. GROUP BY + COALESCE over FULL OUTER JOIN.
    let agg = run_all(
        "select coalesce(a.k, b.k) as ck, count(*) as cnt, sum(a.x) as sx, sum(b.y) as sy from a full outer join b on a.k = b.k group by coalesce(a.k, b.k) order by ck asc",
        &[("a", &a_path), ("b", &b_path)],
    );
    assert_eq!(
        agg,
        serde_json::json!([
            {"ck": 1, "cnt": 1, "sx": 10, "sy": null},
            {"ck": 2, "cnt": 2, "sx": 45, "sy": 400},
            {"ck": 3, "cnt": 1, "sx": null, "sy": 300},
            {"ck": 4, "cnt": 1, "sx": null, "sy": 400},
            {"ck": null, "cnt": 4, "sx": 187, "sy": 1700},
        ])
    );

    // 8. Non-equi FULL OUTER JOIN (`Node::FullJoin` -> `FullJoinStream`).
    let ne_a = dir.path().join("ne_a.jsonl");
    let ne_b = dir.path().join("ne_b.jsonl");
    std::fs::write(&ne_a, "{\"k\":1,\"x\":10}\n{\"k\":2,\"x\":30}\n").unwrap();
    std::fs::write(&ne_b, "{\"k\":10,\"y\":5}\n{\"k\":20,\"y\":20}\n").unwrap();
    let ne_out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--table",
            &format!("a:jsonl={}", ne_a.display()),
            "--table",
            &format!("b:jsonl={}", ne_b.display()),
            "select a.k as ak, b.k as bk from a full outer join b on a.x < b.y",
        ])
        .output()
        .unwrap();
    assert!(ne_out.status.success(), "{}", String::from_utf8_lossy(&ne_out.stderr));
    let ne_json: serde_json::Value = serde_json::from_slice(&ne_out.stdout).unwrap();
    // a.x=10 matches b.y=20; a.x=30 matches nothing; b.y=5 matches nothing!
    assert_eq!(
        ne_json,
        serde_json::json!([
            {"ak": 1, "bk": 20},
            {"ak": 2, "bk": null},
            {"ak": null, "bk": 10},
        ])
    );

    // 9. Residual runtime error: error must surface immediately without leaking unmatched right rows.
    for spill in [false, true] {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
        cmd.args([
            "query",
            "--output",
            "ndjson",
            "--table",
            &format!("a:jsonl={}", a_path.display()),
            "--table",
            &format!("b:jsonl={}", b_path.display()),
            "select a.k as ak, b.k as bk from a full outer join b on a.k = b.k and cast(a.s as int) > 0",
        ]);
        if spill {
            cmd.args(["--max-memory", "256KiB"]);
            cmd.env("LOGQ_SPILL_JOIN_ROWS", "2");
        }
        let err_out = cmd.output().unwrap();
        assert!(!err_out.status.success(), "expected cast error (spill={spill})");
        let stdout = String::from_utf8_lossy(&err_out.stdout);
        assert!(
            !stdout.contains("\"bk\":3") && !stdout.contains("\"bk\":4"),
            "unmatched right row leaked past residual error (spill={spill}): {stdout}"
        );
    }

    // 10. Large-scale Grace Hash Join spill (2,000 rows per side under 256KiB with unmatched left,
    //     unmatched right, NULL keys, and empty partitions) must match in-memory output identically.
    let big_a = dir.path().join("big_a.jsonl");
    let big_b = dir.path().join("big_b.jsonl");
    let mut sa = String::with_capacity(128_000);
    let mut sb = String::with_capacity(128_000);
    for i in 0..2_000i64 {
        if i % 17 == 0 {
            writeln!(sa, "{{\"k\":null,\"av\":{i}}}").unwrap();
        } else {
            writeln!(sa, "{{\"k\":{},\"av\":{i}}}", i * 2).unwrap();
        }
        if i % 19 == 0 {
            writeln!(sb, "{{\"k\":null,\"bv\":{i}}}").unwrap();
        } else {
            // Overlap on multiples of 4 (even keys), disjoint odd keys on right!
            writeln!(
                sb,
                "{{\"k\":{},\"bv\":{i}}}",
                if i % 2 == 0 { i * 2 } else { i * 2 + 1 }
            )
            .unwrap();
        }
    }
    std::fs::write(&big_a, &sa).unwrap();
    std::fs::write(&big_b, &sb).unwrap();
    let big_sql = "select count(*) as total, count(a.av) as ca, count(b.bv) as cb, sum(a.av) as sa, sum(b.bv) as sb from a full outer join b on a.k = b.k";
    let mem_out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--table",
            &format!("a:jsonl={}", big_a.display()),
            "--table",
            &format!("b:jsonl={}", big_b.display()),
            big_sql,
        ])
        .output()
        .unwrap();
    assert!(mem_out.status.success(), "{}", String::from_utf8_lossy(&mem_out.stderr));
    let spill_out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--max-memory",
            "256KiB",
            "--table",
            &format!("a:jsonl={}", big_a.display()),
            "--table",
            &format!("b:jsonl={}", big_b.display()),
            big_sql,
        ])
        .output()
        .unwrap();
    assert!(
        spill_out.status.success(),
        "big FULL OUTER JOIN under 256KiB failed: {}",
        String::from_utf8_lossy(&spill_out.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&spill_out.stdout),
        String::from_utf8_lossy(&mem_out.stdout)
    );
}

/// A `WHERE` above a cross join is an inner join without keys (`Join.joinSpec_no_keys`), so pairs
/// are tested before they are merged, and conditions on one table filter that table
/// (`Join.cross_push_filters`, `Join.cross_push_semifilters`): with the same rows in the same
/// order, and the same error where `UNKNOWN AND error` has one.
#[test]
fn a_filter_above_a_cross_join_is_an_inner_join_without_keys() {
    let a = [
        r#"{"i":1,"v":3,"k":7}"#,
        r#"{"i":2,"v":3,"k":1}"#,
        r#"{"i":3,"v":null,"k":2}"#,
        r#"{"i":4,"v":5,"k":"x"}"#,
    ];
    let b = [
        r#"{"j":1,"w":4,"m":5}"#,
        r#"{"j":2,"w":9,"m":8}"#,
        r#"{"j":3,"w":4,"m":9}"#,
    ];
    for (condition, expected) in [
        ("a.v = 3 and b.w = 4", "[[1,1],[1,3],[2,1],[2,3]]"),
        // The row with the text in `k` has another `v`, so `a.k < b.m` is not reached.
        ("a.v = 3 and a.k < b.m", "[[1,2],[1,3],[2,1],[2,2],[2,3]]"),
        ("b.w = 4 and a.v = 3 and a.k < b.m", "[[1,3],[2,1],[2,3]]"),
        ("a.v < 5 and b.w > 4 and a.k < b.m", "[[1,2],[2,2]]"),
    ] {
        let pairs: Vec<[i64; 2]> = serde_json::from_str(expected).unwrap();
        let rows: Vec<_> = pairs.iter().map(|[i, j]| serde_json::json!({"i": i, "j": j})).collect();
        for from in ["a, b where", "a cross join b where", "a join b on"] {
            let sql = format!("select a.i as i, b.j as j from {from} {condition}");
            assert_two_table_pipelines_match_expected(&a, &b, &sql, serde_json::json!(rows));
        }
    }
    // Nothing decides `a.v = 3` for the third row, so its `a.k < b.m` counts: here it is an error.
    let unknown = [a[0], r#"{"i":3,"v":null,"k":"x"}"#].join("\n") + "\n";
    let right = b.join("\n") + "\n";
    for condition in [
        "a.v = 3 and a.k < b.m",
        "a.v < 5 and a.k < b.m",
        "b.w = 4 and a.v = 3 and a.k < b.m",
    ] {
        let sql = format!("select a.i as i, b.j as j from a, b where {condition}");
        for threads in [1, 4] {
            let out = query_tables(&[("a", &unknown, false), ("b", &right, false)], &sql, threads, "query");
            assert!(!out.status.success(), "{sql}: {}", String::from_utf8_lossy(&out.stdout));
        }
    }
}

/// `a, b JOIN c ON p` is `a, (b JOIN c ON p)`, here with the join in a derived table: the same rows in
/// the same order, or the same error. An inner and a left join are planned from left to right all the
/// same (`Join.joinSpec_cross_assoc`), which a right and a full join cannot be
/// (`Join.rightJoin_cross_assoc_unsound`, `Join.fullJoin_cross_assoc_unsound`).
#[test]
fn a_comma_joins_what_the_joins_after_it_return() {
    let rows_of_a = "{\"i\":1}\n{\"i\":2}\n{\"i\":3}\n";
    let rows_of_b = "{\"j\":1,\"k\":1}\n{\"j\":2,\"k\":null}\n{\"j\":3,\"k\":1}\n{\"j\":4,\"k\":9}\n{\"j\":5}\n";
    let rows_of_c =
        "{\"m\":1,\"k\":1}\n{\"m\":2,\"k\":2}\n{\"m\":3,\"k\":null}\n{\"m\":4,\"k\":1}\n{\"m\":\"x\",\"k\":7}\n";
    let run = |a: &str, b: &str, c: &str, sql: &str, threads: usize| {
        let out = query_tables(
            &[("a", a, false), ("b", b, false), ("c", c, false)],
            sql,
            threads,
            "query",
        );
        match out.status.success() {
            true => Ok(String::from_utf8(out.stdout).unwrap()),
            // The error, without the place in the query.
            false => Err(String::from_utf8(out.stderr)
                .unwrap()
                .lines()
                .next()
                .map(str::to_string)),
        }
    };
    let mut errors = 0;
    for join in ["join", "left join", "right join", "full join"] {
        for on in [
            "b.k = c.k",
            "b.k > c.k",
            "b.k = c.k and b.j > c.k",
            "b.k = c.k and b.j < c.m",
            "b.j < c.m",
        ] {
            let comma = format!("select a.i as i, b.j as j, c.m as m from a, b {join} c on {on}");
            let derived = format!(
                "select a.i as i, s.j as j, s.m as m from a, (select b.j as j, c.m as m from b {join} c on {on}) as s"
            );
            for (b, c) in [(rows_of_b, rows_of_c), ("", rows_of_c), (rows_of_b, "")] {
                for threads in [1, 4] {
                    let expected = run(rows_of_a, b, c, &derived, threads);
                    errors += expected.is_err() as usize;
                    assert_eq!(run(rows_of_a, b, c, &comma, threads), expected, "{comma}");
                }
            }
        }
    }
    // `b.j < c.m` compares a number with the text in `m`, also where a `NULL` in `k` decides nothing:
    // two of the conditions, for each join and number of threads.
    assert_eq!(errors, 2 * 4 * 2);
}

/// Verified semantics for Lean-proved optimizer upgrades (`compareRel_int_numeric_ok`,
/// `finalize_count_isInt`, `Form.eval_and_short_circuit_of_false`, `Form.eval_and_split_of_twoValued`,
/// `Join.join_push_left_semifilter_fallible`, `Join.join_push_right_semifilter_fallible`):
/// 1. `HAVING env = 'prod' AND count(*) > 1` pushes `env = 'prod'` below `GroupBy` safely because
///    `COUNT(*)` always finalizes to `Int`, which compares error-free against numeric constants.
/// 2. `WHERE a.status = 500 AND b.tier = 'vip' AND a.lat > 100` pushes sound semi-filters below
///    `HashJoin` without suppressing `UNKNOWN AND TypeMismatch` errors on `NULL` rows.
#[test]
fn verified_optimizer_having_count_pushdown_and_join_semifilter() {
    let dir = tempfile::tempdir().unwrap();
    let logs = dir.path().join("logs.jsonl");
    std::fs::write(
        &logs,
        concat!(
            "{\"env\":\"prod\",\"v\":10}\n",
            "{\"env\":\"prod\",\"v\":20}\n",
            "{\"env\":\"dev\",\"v\":\"not_a_number\"}\n",
        ),
    )
    .unwrap();

    // 1a. With total aggregates (`count(*)`), `env = 'prod'` IS pushed below GroupBy even alongside
    //     `count(*) > 1` (`compareRel_int_numeric_ok` + `finalize_count_isInt`).
    let having_sql = "select env, count(*) as c from it group by env having env = 'prod' and count(*) > 1";
    let explain = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "explain",
            "--table",
            &format!("it:jsonl={}", logs.display()),
            having_sql,
        ])
        .output()
        .unwrap();
    assert!(explain.status.success(), "{}", String::from_utf8_lossy(&explain.stderr));
    let plan = String::from_utf8_lossy(&explain.stdout);
    let gb_pos = plan.find("GroupBy").expect("expected GroupBy");
    assert!(
        plan[gb_pos..].contains("Filter"),
        "expected env = 'prod' pushed below GroupBy:\n{plan}"
    );
    let out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--table",
            &format!("it:jsonl={}", logs.display()),
            having_sql,
        ])
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&out.stdout).unwrap(),
        serde_json::json!([{"env": "prod", "c": 2}])
    );

    // 1b. With fallible `sum(v)`, `env = 'prod'` MUST NOT be pushed below GroupBy so the type error
    //     on `dev` is still reported (preserves exact SQL / Lean error semantics).
    let having_sum_sql =
        "select env, count(*) as c, sum(v) as s from it group by env having env = 'prod' and count(*) > 1";
    let sum_res = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--table",
            &format!("it:jsonl={}", logs.display()),
            having_sum_sql,
        ])
        .output()
        .unwrap();
    assert!(
        !sum_res.status.success(),
        "HAVING pushdown must not suppress sum(v) error on excluded group"
    );

    // Join semi-filter: NULL status + non-numeric `lat` must STILL raise TypeMismatch on LEFT & INNER joins.
    let a = dir.path().join("a.jsonl");
    let b = dir.path().join("b.jsonl");
    std::fs::write(&a, "{\"id\":1,\"status\":null,\"lat\":\"bad\"}\n").unwrap();
    std::fs::write(&b, "{\"id\":1,\"tier\":\"vip\"}\n").unwrap();
    for join_kw in ["inner join", "left join"] {
        let sql = format!("select a.id from a {join_kw} b on a.id = b.id where a.status = 500 and a.lat > 100");
        let res = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query",
                "--output",
                "json",
                "--table",
                &format!("a:jsonl={}", a.display()),
                "--table",
                &format!("b:jsonl={}", b.display()),
                &sql,
            ])
            .output()
            .unwrap();
        assert!(
            !res.status.success(),
            "semi-filter on {join_kw} suppressed UNKNOWN AND error"
        );
    }
}

/// An output column the query does not name is `_N`, where N is its position in the SELECT list,
/// whatever computes it: a scalar projection, a GROUP BY key, or an aggregate. Keys used to be
/// numbered by their position in GROUP BY and scalars from zero, so `SELECT count(*), id + 1 ...
/// GROUP BY id + 1` called both columns `_1` and returned only one.
#[test]
fn unnamed_output_columns_are_numbered_by_select_position() {
    let rows = &[r#"{"id":1,"s":"a"}"#, r#"{"id":1,"s":"b"}"#, r#"{"id":2,"s":"a"}"#];
    for (sql, expected) in [
        // No column is lost, and a key is named by where it is selected.
        (
            "select count(*), id+1 from it group by id+1",
            r#"[{"_1":2,"_2":2},{"_1":1,"_2":3}]"#,
        ),
        (
            "select id+1, count(*) from it group by id+1 order by 1",
            r#"[{"_1":2,"_2":2},{"_1":3,"_2":1}]"#,
        ),
        (
            "select count(*) + 1, id+1 from it group by id+1",
            r#"[{"_1":3,"_2":2},{"_1":2,"_2":3}]"#,
        ),
        (
            "select id+1, count(*) + 1, upper(s) from it group by upper(s), id+1",
            r#"[{"_1":2,"_2":2,"_3":"A"},{"_1":2,"_2":2,"_3":"B"},{"_1":3,"_2":2,"_3":"A"}]"#,
        ),
        (
            "select id+1, s, count(*) from it group by s, id+1",
            r#"[{"_1":2,"s":"a","_3":1},{"_1":2,"s":"b","_3":1},{"_1":3,"s":"a","_3":1}]"#,
        ),
        (
            "select id+1, count(*), id+1 from it group by id+1",
            r#"[{"_1":2,"_2":2,"_3":2},{"_1":3,"_2":1,"_3":3}]"#,
        ),
        ("select count(*), sum(id) from it", r#"[{"_1":3,"_2":4}]"#),
        // A key that is not selected takes no visible name, so `_1` is the count.
        ("select count(*) from it group by id+1 having _1 > 1", r#"[{"_1":2}]"#),
        // Scalars count the same way.
        (
            "select id+1, s, id*2 from it",
            r#"[{"_1":2,"s":"a","_3":2},{"_1":2,"s":"b","_3":2},{"_1":3,"s":"a","_3":4}]"#,
        ),
        ("select *, id+1 from it where id = 2", r#"[{"id":2,"s":"a","_2":3}]"#),
        ("select value [id, id+1] from it where id = 2", r#"[{"id":2,"_2":3}]"#),
        ("select (select max(id) from it) from it limit 1", r#"[{"_1":2}]"#),
        // The names are columns of the output like any other.
        (
            "select _1, _2 from (select id+1, upper(s) from it) q order by _2 desc, _1 desc",
            r#"[{"_1":2,"_2":"B"},{"_1":3,"_2":"A"},{"_1":2,"_2":"A"}]"#,
        ),
        (
            "select id+1, s from it union select id+2, s from it order by _1, s",
            r#"[{"_1":2,"s":"a"},{"_1":2,"s":"b"},{"_1":3,"s":"a"},{"_1":3,"s":"b"},{"_1":4,"s":"a"}]"#,
        ),
        (
            "select count(*), id+1 from it group by id+1 order by 2 desc",
            r#"[{"_1":1,"_2":3},{"_1":2,"_2":2}]"#,
        ),
        // A written name stays: the unnamed column beside it gives way.
        ("select id as _2, id+1 from it where id = 2", r#"[{"_2":2,"__2":3}]"#),
        (
            "select id+1 as _2, count(*) from it group by id+1",
            r#"[{"_2":2,"__2":2},{"_2":3,"__2":1}]"#,
        ),
        // A key named in GROUP BY keeps that name, in the first item that selects it.
        (
            "select count(*), id+1 from it group by id+1 as k",
            r#"[{"_1":2,"k":2},{"_1":1,"k":3}]"#,
        ),
        (
            "select id+1, id+1, count(*) from it group by id+1 as k",
            r#"[{"k":2,"_2":2,"_3":2},{"k":3,"_2":3,"_3":1}]"#,
        ),
        (
            "select k, id+1, count(*) from it group by id+1 as k",
            r#"[{"k":2,"_2":2,"_3":2},{"k":3,"_2":3,"_3":1}]"#,
        ),
        // `GROUP BY 1` takes the alias of the item it names, which is that item's alone.
        (
            "select id+1 as k, id+1, count(*) from it group by 1",
            r#"[{"k":2,"_2":2,"_3":2},{"k":3,"_2":3,"_3":1}]"#,
        ),
    ] {
        assert_jsonl_pipelines_match_expected(rows, sql, serde_json::from_str(expected).unwrap());
    }
}

/// LIMIT and OFFSET count rows in 64 bits on every path: a count past 2^32 used to be rejected,
/// and one that only a sum of both reaches must not wrap around to a small one.
#[test]
fn limit_and_offset_beyond_32_bits() {
    let rows = &[
        r#"{"id":1,"o":{"k":3}}"#,
        r#"{"id":2,"o":{"k":1}}"#,
        r#"{"id":3,"o":{"k":2}}"#,
        r#"{"id":4,"o":{"k":2}}"#,
    ];
    const MAX: &str = "18446744073709551615";
    for (sql, expected) in [
        ("select id from it limit 4294967296".to_string(), &[1, 2, 3, 4][..]),
        (format!("select id from it limit {MAX}"), &[1, 2, 3, 4]),
        (format!("select id from it limit {MAX} offset 1"), &[2, 3, 4]),
        ("select id from it limit 4 offset 4294967297".to_string(), &[]),
        // 2^32 + 1 is 1 in 32 bits.
        (
            "select id from it order by id desc limit 4294967297".to_string(),
            &[4, 3, 2, 1],
        ),
        (
            "select id from it order by o.k, id limit 4294967297 offset 1".to_string(),
            &[3, 4, 1],
        ),
        (
            format!("select id from it order by id desc limit {MAX} offset 1"),
            &[3, 2, 1],
        ),
        (
            format!("select id from it order by id desc limit {MAX} offset {MAX}"),
            &[],
        ),
        (
            format!("select id from it where id < 3 union all select id from it where id > 3 limit {MAX} offset 2"),
            &[4],
        ),
    ] {
        let expected: Vec<serde_json::Value> = expected.iter().map(|id| serde_json::json!({ "id": id })).collect();
        assert_jsonl_pipelines_match_expected(rows, &sql, serde_json::Value::Array(expected));
    }
    // `SELECT *` sorts on the row pipeline or with late materialization, and keeps whole rows.
    for sql in [
        "select * from it order by o.k desc, id limit 4294967297 offset 3".to_string(),
        format!("select * from it order by o.k desc, id limit {MAX} offset 3"),
        "select * from it order by id limit 4294967297 offset 1".to_string(),
    ] {
        let expected = if sql.contains("o.k") {
            serde_json::json!([{"id": 2, "o": {"k": 1}}])
        } else {
            serde_json::json!([{"id": 2, "o": {"k": 1}}, {"id": 3, "o": {"k": 2}}, {"id": 4, "o": {"k": 2}}])
        };
        assert_jsonl_pipelines_match_expected(rows, &sql, expected);
    }
}

/// Rows for grouping by expressions: keys repeat, and `s` is NULL in one row and absent in another.
const GROUP_KEY_ROWS: [&str; 8] = [
    r#"{"id":1,"s":"b","k":"x","v":5,"o":{"p":3}}"#,
    r#"{"id":2,"s":"C","k":"y","v":1,"o":{"p":1}}"#,
    r#"{"id":3,"s":"a","k":"x","v":4,"o":{"p":2}}"#,
    r#"{"id":4,"s":"B","k":"y","v":9,"o":{"p":3}}"#,
    r#"{"id":5,"k":"z","v":2,"o":{"p":1}}"#,
    r#"{"id":1,"s":"c","k":"z","v":7,"o":{"p":2}}"#,
    r#"{"id":2,"s":"b","k":"x","v":3,"o":null}"#,
    r#"{"id":3,"s":null,"k":"z","v":8,"o":{"p":2}}"#,
];

/// ORDER BY accepts an expression as GROUP BY names it, alone or inside a larger one, whether or not
/// it is selected: it reads the key. `GROUP BY upper(s) ORDER BY upper(s)` used to be rejected,
/// because the columns of the expression were looked up one by one and `s` is gone after grouping.
/// The expected rows are DuckDB's.
#[test]
fn order_by_reads_a_group_by_expression_from_its_key() {
    for (sql, expected) in [
        // The key is selected, with and without an alias.
        (
            "select upper(s), count(*) from it group by upper(s) order by upper(s)",
            r#"[{"_1":"A","_2":1},{"_1":"B","_2":3},{"_1":"C","_2":2},{"_1":null,"_2":2}]"#,
        ),
        (
            "select upper(s) as u, count(*) as n from it group by upper(s) order by upper(s) desc",
            r#"[{"u":null,"n":2},{"u":"C","n":2},{"u":"B","n":3},{"u":"A","n":1}]"#,
        ),
        (
            "select upper(s) as u, count(*) as n from it group by u order by upper(s) desc",
            r#"[{"u":null,"n":2},{"u":"C","n":2},{"u":"B","n":3},{"u":"A","n":1}]"#,
        ),
        (
            "select upper(s) as u, count(*) as n from it group by 1 order by upper(s) desc",
            r#"[{"u":null,"n":2},{"u":"C","n":2},{"u":"B","n":3},{"u":"A","n":1}]"#,
        ),
        (
            "select id + 1 as i, upper(s) as u, sum(v) as t from it group by upper(s), id + 1 order by id + 1 desc, upper(s)",
            r#"[{"i":6,"u":null,"t":2},{"i":5,"u":"B","t":9},{"i":4,"u":"A","t":4},{"i":4,"u":null,"t":8},{"i":3,"u":"B","t":3},{"i":3,"u":"C","t":1},{"i":2,"u":"B","t":5},{"i":2,"u":"C","t":7}]"#,
        ),
        (
            "select upper(q.s) as u, count(*) as n from it as q group by upper(q.s) order by upper(q.s) desc",
            r#"[{"u":null,"n":2},{"u":"C","n":2},{"u":"B","n":3},{"u":"A","n":1}]"#,
        ),
        // The key is not selected.
        (
            "select sum(v) from it group by id + 1 order by id + 1 desc",
            r#"[{"_1":2},{"_1":9},{"_1":12},{"_1":4},{"_1":12}]"#,
        ),
        (
            "select k, sum(v) as t from it group by k, upper(s) order by upper(s) desc, k",
            r#"[{"k":"z","t":10},{"k":"y","t":1},{"k":"z","t":7},{"k":"x","t":8},{"k":"y","t":9},{"k":"x","t":4}]"#,
        ),
        (
            "select sum(v) as t from it group by id + 1 as z order by id + 1 desc",
            r#"[{"t":2},{"t":9},{"t":12},{"t":4},{"t":12}]"#,
        ),
        (
            "select sum(v) as t from it group by case when v > 4 then 'hi' else 'lo' end order by case when v > 4 then 'hi' else 'lo' end desc",
            r#"[{"t":10},{"t":29}]"#,
        ),
        (
            "select sum(v) as t from it group by v between 2 and 5 order by v between 2 and 5 desc",
            r#"[{"t":14},{"t":25}]"#,
        ),
        // The key is part of a larger expression.
        (
            "select upper(s) as u, count(*) as n from it group by upper(s) order by upper(s) || 'x' desc",
            r#"[{"u":null,"n":2},{"u":"C","n":2},{"u":"B","n":3},{"u":"A","n":1}]"#,
        ),
        (
            "select upper(s) as u, count(*) as n from it group by upper(s) order by coalesce(upper(s), 'AZ')",
            r#"[{"u":"A","n":1},{"u":null,"n":2},{"u":"B","n":3},{"u":"C","n":2}]"#,
        ),
        (
            "select upper(s) as u, count(*) as n from it group by upper(s) order by case when upper(s) = 'B' then 0 else 1 end, upper(s) desc",
            r#"[{"u":"B","n":3},{"u":null,"n":2},{"u":"C","n":2},{"u":"A","n":1}]"#,
        ),
        (
            "select upper(s) as u, count(*) as n from it group by upper(s) order by count(*) desc, upper(s)",
            r#"[{"u":"B","n":3},{"u":"C","n":2},{"u":null,"n":2},{"u":"A","n":1}]"#,
        ),
        (
            "select sum(v) as t from it group by id + 1 order by (id + 1) * -1",
            r#"[{"t":2},{"t":9},{"t":12},{"t":4},{"t":12}]"#,
        ),
        (
            "select sum(v) as t from it group by upper(s), id order by coalesce(upper(s), 'AZ') || cast(id as varchar)",
            r#"[{"t":4},{"t":8},{"t":2},{"t":5},{"t":3},{"t":9},{"t":7},{"t":1}]"#,
        ),
        // An aggregate's argument is an expression over input rows.
        (
            "select upper(s) as u, count(*) as n from it group by upper(s) order by count(upper(s)) desc, upper(s)",
            r#"[{"u":"B","n":3},{"u":"C","n":2},{"u":"A","n":1},{"u":null,"n":2}]"#,
        ),
        // Compound selects, HAVING, DISTINCT and LIMIT.
        (
            "select count(*) + 1, upper(s) from it group by upper(s) order by upper(s) desc",
            r#"[{"_1":3,"_2":null},{"_1":3,"_2":"C"},{"_1":4,"_2":"B"},{"_1":2,"_2":"A"}]"#,
        ),
        (
            "select sum(v) * 2 as t from it group by upper(s) order by upper(s) desc",
            r#"[{"t":20},{"t":16},{"t":34},{"t":8}]"#,
        ),
        (
            "select lower(upper(s)) as l, upper(s) || '!' as e from it group by upper(s) order by upper(s) || '!' desc",
            r#"[{"l":null,"e":null},{"l":"c","e":"C!"},{"l":"b","e":"B!"},{"l":"a","e":"A!"}]"#,
        ),
        (
            "select upper(s) as u from it group by upper(s) having count(*) > 1 order by upper(s) desc",
            r#"[{"u":null},{"u":"C"},{"u":"B"}]"#,
        ),
        (
            "select sum(v) as t from it group by upper(s) having upper(s) is not null and sum(v) > 4 order by upper(s) desc",
            r#"[{"t":8},{"t":17}]"#,
        ),
        (
            "select distinct upper(s) as u from it group by upper(s), k order by upper(s) desc",
            r#"[{"u":null},{"u":"C"},{"u":"B"},{"u":"A"}]"#,
        ),
        (
            "select distinct count(*) + 1 as m, upper(s) as u from it group by upper(s) order by upper(s) || 'x' desc",
            r#"[{"m":3,"u":null},{"m":3,"u":"C"},{"m":4,"u":"B"},{"m":2,"u":"A"}]"#,
        ),
        (
            "select upper(s) as u, count(*) as n from it group by upper(s) order by upper(s) desc limit 2",
            r#"[{"u":null,"n":2},{"u":"C","n":2}]"#,
        ),
        (
            "select sum(v) as t from it group by id + 1 order by (id + 1) * -1 limit 2 offset 1",
            r#"[{"t":9},{"t":12}]"#,
        ),
    ] {
        assert_jsonl_pipelines_match_expected(&GROUP_KEY_ROWS, sql, serde_json::from_str(expected).unwrap());
    }
}

/// Inside an ORDER BY expression a GROUP BY key comes before an output column of the same name, as in
/// DuckDB and PostgreSQL; only a name that stands alone is the output column. These queries used to
/// compute the sort key from the output column: most returned the wrong order, and some failed on
/// its type. The expected rows are DuckDB's.
#[test]
fn order_by_expressions_read_keys_before_output_columns_of_the_same_name() {
    for (sql, expected) in [
        // The output column `id` is `0 - id`, which is the key itself.
        (
            "select 0 - id as id, sum(v) as t from it group by 0 - id order by 0 - id",
            r#"[{"id":-5,"t":2},{"id":-4,"t":9},{"id":-3,"t":12},{"id":-2,"t":4},{"id":-1,"t":12}]"#,
        ),
        (
            "select distinct 0 - id as id from it group by 0 - id order by (0 - id) * 2",
            r#"[{"id":-5},{"id":-4},{"id":-3},{"id":-2},{"id":-1}]"#,
        ),
        // Or computed from the key `id`, or another column altogether.
        (
            "select 0 - id as id, sum(v) as t from it group by id order by 0 - id",
            r#"[{"id":-5,"t":2},{"id":-4,"t":9},{"id":-3,"t":12},{"id":-2,"t":4},{"id":-1,"t":12}]"#,
        ),
        (
            "select 0 - id as id, sum(v) as t from it group by id order by id * 2",
            r#"[{"id":-1,"t":12},{"id":-2,"t":4},{"id":-3,"t":12},{"id":-4,"t":9},{"id":-5,"t":2}]"#,
        ),
        (
            "select count(*) as s, upper(s) as u from it group by upper(s) order by upper(s) desc",
            r#"[{"s":2,"u":null},{"s":2,"u":"C"},{"s":3,"u":"B"},{"s":1,"u":"A"}]"#,
        ),
        (
            "select sum(v) as id from it group by id + 1 order by id + 1 desc",
            r#"[{"id":2},{"id":9},{"id":12},{"id":4},{"id":12}]"#,
        ),
        (
            "select sum(v) as id from it group by 0 - id order by (0 - id) * 2",
            r#"[{"id":2},{"id":9},{"id":12},{"id":4},{"id":12}]"#,
        ),
        // A key that is a column: `k` is the sum only where it stands alone.
        (
            "select k as x, sum(v) as k from it group by k order by k || 'x' desc",
            r#"[{"x":"z","k":17},{"x":"y","k":10},{"x":"x","k":12}]"#,
        ),
        (
            "select sum(v) as k from it group by k order by k || 'x' desc",
            r#"[{"k":17},{"k":10},{"k":12}]"#,
        ),
        (
            "select k as x, sum(v) as k from it group by k order by k",
            r#"[{"x":"y","k":10},{"x":"x","k":12},{"x":"z","k":17}]"#,
        ),
        // Both in one expression: the sum is called `id`, which is also the name of the key's column.
        (
            "select id as x, sum(v) as id from it group by id order by sum(v) * 10 - id",
            r#"[{"x":5,"id":2},{"x":2,"id":4},{"x":4,"id":9},{"x":3,"id":12},{"x":1,"id":12}]"#,
        ),
        (
            "select sum(v) as id, id as x from it group by id order by sum(v) * 10 - id",
            r#"[{"id":2,"x":5},{"id":4,"x":2},{"id":9,"x":4},{"id":12,"x":3},{"id":12,"x":1}]"#,
        ),
        (
            "select sum(v) as id from it group by id order by (sum(v) - 8) * id",
            r#"[{"id":2},{"id":4},{"id":12},{"id":9},{"id":12}]"#,
        ),
        // A path is always the input's.
        (
            "select sum(v) as p from it group by o.p order by o.p desc",
            r#"[{"p":3},{"p":14},{"p":19},{"p":3}]"#,
        ),
        (
            "select sum(q.v) as id from it as q group by q.id order by q.id desc",
            r#"[{"id":2},{"id":9},{"id":12},{"id":4},{"id":12}]"#,
        ),
    ] {
        assert_jsonl_pipelines_match_expected(&GROUP_KEY_ROWS, sql, serde_json::from_str(expected).unwrap());
    }
}

/// HAVING, SELECT and ORDER BY recognise an expression that GROUP BY names however it is written:
/// function names ignore case, and a column can come with its table or without. HAVING used to read
/// `UPPER(s)` under `GROUP BY upper(s)` as a function of a column that is gone after grouping, which
/// is MISSING in every group, so it returned no rows, or all of them. The expected rows are DuckDB's.
#[test]
fn a_group_by_expression_is_recognised_however_it_is_written() {
    for (sql, expected) in [
        // Function names ignore case.
        (
            "select upper(s) as u, count(*) as n from it group by upper(s) having UPPER(s) = 'B'",
            r#"[{"u":"B","n":3}]"#,
        ),
        (
            "select UPPER(s) as u, count(*) as n from it group by UPPER(s) having upper(s) is null",
            r#"[{"u":null,"n":2}]"#,
        ),
        (
            "select upper(s) as u, count(*) as n from it group by upper(s) having coalesce(UPPER(s), 'none') = 'none'",
            r#"[{"u":null,"n":2}]"#,
        ),
        (
            "select upper(s) as u, count(*) as n from it group by upper(s) having not (UPPER(s) = 'B') order by u",
            r#"[{"u":"A","n":1},{"u":"C","n":2}]"#,
        ),
        (
            "select upper(s) as u, count(*) as n from it group by upper(s) having UPPER(s) like 'B%' or UPPER(s) in ('C') order by u",
            r#"[{"u":"B","n":3},{"u":"C","n":2}]"#,
        ),
        (
            "select upper(s) as u, count(*) as n from it group by upper(s) having UPPER(s) between 'A' and 'B' order by u",
            r#"[{"u":"A","n":1},{"u":"B","n":3}]"#,
        ),
        (
            "select upper(s) as u, count(*) as n from it group by 1 having UPPER(s) = 'B'",
            r#"[{"u":"B","n":3}]"#,
        ),
        (
            "select upper(s) as u, count(*) as n from it group by u having UPPER(s) = 'B'",
            r#"[{"u":"B","n":3}]"#,
        ),
        (
            "select upper(s) as u, count(*) as n from it group by upper(s) having UPPER(s) in (select upper(s) from it where id = 4)",
            r#"[{"u":"B","n":3}]"#,
        ),
        // A column can come with its table.
        (
            "select upper(s) as u, count(*) as n from it group by upper(s) having upper(it.s) = 'B'",
            r#"[{"u":"B","n":3}]"#,
        ),
        (
            "select upper(q.s) as u, count(*) as n from it as q group by upper(q.s) having upper(s) = 'B'",
            r#"[{"u":"B","n":3}]"#,
        ),
        (
            "select id + 1 as i, sum(v) as t from it group by id + 1 having it.id + 1 > 3 order by i",
            r#"[{"i":4,"t":12},{"i":5,"t":9},{"i":6,"t":2}]"#,
        ),
        (
            "select v > 4 as big, count(*) as n from it group by v > 4 having it.v > 4",
            r#"[{"big":true,"n":4}]"#,
        ),
        (
            "select case when v > 4 then 'hi' else 'lo' end as size, count(*) as n from it group by case when v > 4 then 'hi' else 'lo' end having case when it.v > 4 then 'hi' else 'lo' end = 'hi'",
            r#"[{"size":"hi","n":4}]"#,
        ),
        (
            "select o.p as p, count(*) as n from it group by o.p having it.o.p = 2",
            r#"[{"p":2,"n":3}]"#,
        ),
        (
            "select o as q, count(*) as n from it group by o having it.o.p = 2",
            r#"[{"q":{"p":2},"n":3}]"#,
        ),
        // The key is not selected, or only as a part of something else.
        (
            "select sum(v) as t from it group by upper(s) having UPPER(it.s) = 'B'",
            r#"[{"t":17}]"#,
        ),
        (
            "select sum(v) * 2 as t, lower(upper(s)) as l from it group by upper(s), k having UPPER(it.s) = 'B' and it.k = 'x'",
            r#"[{"t":16,"l":"b"}]"#,
        ),
        // SELECT and ORDER BY recognise a key in the same way.
        (
            "select UPPER(it.s) as u, count(*) as n from it group by upper(s) order by u",
            r#"[{"u":"A","n":1},{"u":"B","n":3},{"u":"C","n":2},{"u":null,"n":2}]"#,
        ),
        (
            "select it.k, count(*) as n from it group by k order by k",
            r#"[{"k":"x","n":3},{"k":"y","n":2},{"k":"z","n":3}]"#,
        ),
        (
            "select count(*) as n, lower(UPPER(it.s)) as l from it group by upper(s) order by l",
            r#"[{"n":1,"l":"a"},{"n":3,"l":"b"},{"n":2,"l":"c"},{"n":2,"l":null}]"#,
        ),
        (
            "select upper(s) as u, count(*) as n from it group by upper(s) order by UPPER(it.s) desc",
            r#"[{"u":null,"n":2},{"u":"C","n":2},{"u":"B","n":3},{"u":"A","n":1}]"#,
        ),
        (
            "select k as x, count(*) as n from it group by k order by it.k desc",
            r#"[{"x":"z","n":3},{"x":"y","n":2},{"x":"x","n":3}]"#,
        ),
        (
            "select it.k as x, count(*) as n from it group by it.k order by k desc",
            r#"[{"x":"z","n":3},{"x":"y","n":2},{"x":"x","n":3}]"#,
        ),
    ] {
        assert_jsonl_pipelines_match_expected(&GROUP_KEY_ROWS, sql, serde_json::from_str(expected).unwrap());
    }
}

/// A name in HAVING is a GROUP BY key first and an output column second, and an aggregate is
/// neither, whatever its column is called. Where two of them had one name, HAVING used to read the
/// wrong one: most of these queries returned other rows, and some failed on the type of a column
/// that they do not mention. The expected rows are DuckDB's.
#[test]
fn having_tells_keys_aggregates_and_output_columns_of_one_name_apart() {
    for (sql, expected) in [
        // `id` is the key, `count(*)` the output column that is called `id`.
        (
            "select id as x, count(*) as id from it group by id having count(*) >= 2 order by x",
            r#"[{"x":1,"id":2},{"x":2,"id":2},{"x":3,"id":2}]"#,
        ),
        (
            "select id as x, count(*) as id from it group by id having id >= 3 order by x",
            r#"[{"x":3,"id":2},{"x":4,"id":1},{"x":5,"id":1}]"#,
        ),
        (
            "select id as x, count(*) as id from it group by id having count(*) >= 2 and id >= 3",
            r#"[{"x":3,"id":2}]"#,
        ),
        (
            "select id as x, count(*) as id from it group by 1 having count(*) >= 2 order by x",
            r#"[{"x":1,"id":2},{"x":2,"id":2},{"x":3,"id":2}]"#,
        ),
        (
            "select count(*) as id, id as x from it group by id having count(*) >= 2 and id >= 3",
            r#"[{"id":2,"x":3}]"#,
        ),
        (
            "select k as x, sum(v) as k from it group by k having sum(v) > 11 order by x",
            r#"[{"x":"x","k":12},{"x":"z","k":17}]"#,
        ),
        (
            "select k as x, s as y, count(*) as k, sum(v) as s from it group by k, s having count(*) > 1 and sum(v) > 5 order by x",
            r#"[{"x":"x","y":"b","k":2,"s":8},{"x":"z","y":null,"k":2,"s":10}]"#,
        ),
        (
            "select k as x, count(*) as k from it group by k having count(*) in (select id from it where id = 2) order by x",
            r#"[{"x":"y","k":2}]"#,
        ),
        // `v` is the second key, not the first one, which is returned as `v`.
        (
            "select id + 1 as v, v as w, count(*) as n from it group by id + 1, it.v having v = 5",
            r#"[{"v":2,"w":5,"n":1}]"#,
        ),
        (
            "select id + 1 as v, v as w, count(*) as n from it group by 1, 2 having v = 5",
            r#"[{"v":2,"w":5,"n":1}]"#,
        ),
        (
            "select id + 1 as v, v as w, count(*) * 2 as n from it group by id + 1, it.v having v = 5",
            r#"[{"v":2,"w":5,"n":2}]"#,
        ),
        (
            "select upper(s) as s, s as w, count(*) as n from it group by upper(s), s having s = 'b'",
            r#"[{"s":"B","w":"b","n":2}]"#,
        ),
        (
            "select o as q, count(*) as o from it group by o having o.p = 2",
            r#"[{"q":{"p":2},"o":3}]"#,
        ),
        // A name that is no key is an output column: `p` is not `o.p`.
        (
            "select o.p as q, count(*) as p from it group by o.p having p > 2",
            r#"[{"q":2,"p":3}]"#,
        ),
        (
            "select o.p as q, count(*) * 2 as p from it group by o.p having p > 4",
            r#"[{"q":2,"p":6}]"#,
        ),
        (
            "select o.p as q, count(*) as p from it group by o.p having o.p > 2",
            r#"[{"q":3,"p":2}]"#,
        ),
        // Two output columns with one name are its last one. The key can still be read.
        (
            "select upper(k) as a, count(*) as a from it group by upper(k) having upper(k) = 'X'",
            r#"[{"a":3}]"#,
        ),
        (
            "select k, count(*) as k from it group by k having k = 'x'",
            r#"[{"k":3}]"#,
        ),
        (
            "select k, sum(v) * 2 as a, count(*) as a from it group by k having a = 2",
            r#"[{"k":"y","a":2}]"#,
        ),
        (
            "select upper(k) as a, sum(v) * 2 as a from it group by upper(k) having a = 24",
            r#"[{"a":24}]"#,
        ),
        (
            "select k as a, upper(k) as a, count(*) as n from it group by k having a = 'X'",
            r#"[{"a":"X","n":3}]"#,
        ),
        (
            "select upper(k) as a, count(*) as a from it group by upper(k) order by upper(k) desc",
            r#"[{"a":3},{"a":2},{"a":3}]"#,
        ),
        (
            "select k, count(*) as n, sum(v) as n from it group by k except select 'x', 3, 12 from it order by k",
            r#"[{"k":"y","n":10},{"k":"z","n":17}]"#,
        ),
        // The SELECT list had the same mistake: `w` is the key `v`, and `e` is made from the key `s`.
        (
            "select id + 1 as v, v as w, count(*) * 2 as n from it group by id + 1, it.v order by w",
            r#"[{"v":3,"w":1,"n":2},{"v":6,"w":2,"n":2},{"v":3,"w":3,"n":2},{"v":4,"w":4,"n":2},{"v":2,"w":5,"n":2},{"v":2,"w":7,"n":2},{"v":4,"w":8,"n":2},{"v":5,"w":9,"n":2}]"#,
        ),
        (
            "select count(*) as n, upper(s) as s, s || '!' as e from it group by upper(s), s order by s, e",
            r#"[{"n":1,"s":"A","e":"a!"},{"n":1,"s":"B","e":"B!"},{"n":2,"s":"B","e":"b!"},{"n":1,"s":"C","e":"C!"},{"n":1,"s":"C","e":"c!"},{"n":2,"s":null,"e":null}]"#,
        ),
        // In an ORDER BY expression, `v` is the key too.
        (
            "select id + 1 as v, v as w, count(*) * 2 as n from it group by id + 1, it.v order by v * 10 desc",
            r#"[{"v":5,"w":9,"n":2},{"v":4,"w":8,"n":2},{"v":2,"w":7,"n":2},{"v":2,"w":5,"n":2},{"v":4,"w":4,"n":2},{"v":3,"w":3,"n":2},{"v":6,"w":2,"n":2},{"v":3,"w":1,"n":2}]"#,
        ),
    ] {
        assert_jsonl_pipelines_match_expected(&GROUP_KEY_ROWS, sql, serde_json::from_str(expected).unwrap());
    }
}

/// PartiQL's `GROUP BY ... AS` and `GROUP AS` name what a group has. These names hide the input's:
/// after `GROUP BY id + 1 AS v`, `v` is the key, and the input's `v` can be read only as another
/// key. DuckDB has neither clause.
#[test]
fn having_reads_the_names_that_group_by_gives() {
    for (sql, expected) in [
        (
            "select v, w, count(*) as n from it group by v as w, id + 1 as v having v = 5",
            r#"[{"v":5,"w":9,"n":1}]"#,
        ),
        (
            "select v, w, count(*) * 2 as n from it group by v as w, id + 1 as v having v = 5",
            r#"[{"v":5,"w":9,"n":2}]"#,
        ),
        (
            "select lower(u) as u, count(*) as n from it group by upper(s) as u having u = 'B'",
            r#"[{"u":"b","n":3}]"#,
        ),
        (
            "select u, count(*) as n from it group by upper(s) as u having UPPER(it.s) = 'B'",
            r#"[{"u":"B","n":3}]"#,
        ),
        // A path names its key when nothing else does.
        (
            "select o.p as q, count(*) as n from it group by o.p having p = 3",
            r#"[{"q":3,"n":2}]"#,
        ),
        // The GROUP AS variable need not be selected.
        (
            "select k, count(*) as n from it group by k group as g having cardinality(g) > 2 order by k",
            r#"[{"k":"x","n":3},{"k":"z","n":3}]"#,
        ),
        (
            "select k from it group by k group as g having cardinality(g) = 2",
            r#"[{"k":"y"}]"#,
        ),
        (
            "select count(*) * 10 as n, k from it group by k group as g having cardinality(g) = 2",
            r#"[{"n":20,"k":"y"}]"#,
        ),
        // ORDER BY reads the same `v`, inside an expression too.
        (
            "select w, count(*) as n from it group by id + 1 as v, v as w order by 0 - v, w",
            r#"[{"w":2,"n":1},{"w":9,"n":1},{"w":4,"n":1},{"w":8,"n":1},{"w":1,"n":1},{"w":3,"n":1},{"w":5,"n":1},{"w":7,"n":1}]"#,
        ),
        // Under DISTINCT, `upper(s)` is the key `u`, which the query returns as `w`.
        (
            "select distinct u as w, count(*) % 2 as m from it group by upper(s) as u, k order by upper(s) desc, m",
            r#"[{"w":null,"m":0},{"w":"C","m":1},{"w":"B","m":0},{"w":"B","m":1},{"w":"A","m":1}]"#,
        ),
    ] {
        assert_jsonl_pipelines_match_expected(&GROUP_KEY_ROWS, sql, serde_json::from_str(expected).unwrap());
    }
}

/// A path that leads into a key is read from the key's column, whatever it is called. `items[0]` of a
/// key that is returned as `x` used to be MISSING.
#[test]
fn having_reads_paths_into_a_key() {
    let rows = [
        r#"{"items":[1,2],"a":{"b":{"c":1}}}"#,
        r#"{"items":[1,2],"a":{"b":{"c":2}}}"#,
        r#"{"items":[3],"a":{"b":{"c":1}}}"#,
    ];
    for (sql, expected) in [
        (
            "select items as x, count(*) as n from it group by items having items[0] = 1",
            serde_json::json!([{"x": [1, 2], "n": 2}]),
        ),
        (
            "select count(*) as items, items as x from it group by items having it.items[0] = 1",
            serde_json::json!([{"items": 2, "x": [1, 2]}]),
        ),
        (
            "select count(*) as n, a.b as x from it group by a.b having it.a.b.c = 1",
            serde_json::json!([{"n": 2, "x": {"c": 1}}]),
        ),
        // The path can start with the name of an output column too.
        (
            "select count(*) as n, a.b as x from it group by a.b having x.c = 2",
            serde_json::json!([{"n": 1, "x": {"c": 2}}]),
        ),
    ] {
        assert_jsonl_pipelines_match_expected(&rows, sql, expected);
    }
}

/// DISTINCT compares the rows that are returned, where a repeated name is its last column. Grouped
/// queries used to compare the overwritten column too, except on the row pipeline.
#[test]
fn distinct_ignores_an_overwritten_group_by_key() {
    assert_jsonl_pipelines_match_expected(
        &GROUP_KEY_ROWS,
        "select distinct k as a, count(*) as a from it group by k order by a",
        serde_json::json!([{"a": 2}, {"a": 3}]),
    );
}

/// With several tables, a column keeps its table: `a.k` and `b.k` are different keys.
#[test]
fn having_tells_the_keys_of_joined_tables_apart() {
    let rows_a = [r#"{"id":1,"k":"x"}"#, r#"{"id":2,"k":"y"}"#, r#"{"id":3,"k":"x"}"#];
    let rows_b = [r#"{"id":1,"k":"y"}"#, r#"{"id":2,"k":"y"}"#, r#"{"id":3,"k":"z"}"#];
    for (sql, expected) in [
        (
            "select upper(a.k) as p, upper(b.k) as q, count(*) as n from a join b on a.id = b.id group by upper(a.k), upper(b.k) having UPPER(b.k) = 'Z'",
            serde_json::json!([{"p": "X", "q": "Z", "n": 1}]),
        ),
        (
            "select upper(a.k) as p, upper(b.k) as q, count(*) as n from a join b on a.id = b.id group by upper(a.k), upper(b.k) having UPPER(a.k) = 'X' and Upper(b.k) = 'Y'",
            serde_json::json!([{"p": "X", "q": "Y", "n": 1}]),
        ),
        (
            "select a.k as p, count(*) as k from a join b on a.id = b.id group by a.k having count(*) > 1",
            serde_json::json!([{"p": "x", "k": 2}]),
        ),
    ] {
        assert_two_table_pipelines_match_expected(&rows_a, &rows_b, sql, expected);
    }
}

/// A grouped column without an alias is called like its path, as without GROUP BY, whatever the
/// grouping calls it inside. `b.id` used to be returned as `__logq_gk_1` if another key ends in `id`
/// too, so `id` was NULL in a query around it, and ORDER BY `id` sorted by the other key.
#[test]
fn a_grouped_column_is_called_like_its_path() {
    let rows = [
        r#"{"a":{"id":1},"b":{"id":2}}"#,
        r#"{"a":{"id":1},"b":{"id":3}}"#,
        r#"{"a":{"id":0},"b":{"id":9}}"#,
    ];
    let grouped = "select b.id, count(*) from it group by a.id, b.id";
    for (sql, expected) in [
        (
            grouped.to_string(),
            r#"[{"id":2,"_2":1},{"id":3,"_2":1},{"id":9,"_2":1}]"#,
        ),
        // The second key by its path, by its name and by its position, and the first key, which is
        // not returned.
        (
            format!("{grouped} having b.id > 2"),
            r#"[{"id":3,"_2":1},{"id":9,"_2":1}]"#,
        ),
        (format!("{grouped} having id > 2 and a.id = 1"), r#"[{"id":3,"_2":1}]"#),
        (
            format!("{grouped} order by b.id desc"),
            r#"[{"id":9,"_2":1},{"id":3,"_2":1},{"id":2,"_2":1}]"#,
        ),
        (format!("{grouped} order by id desc limit 1"), r#"[{"id":9,"_2":1}]"#),
        (format!("{grouped} order by 1 desc limit 1"), r#"[{"id":9,"_2":1}]"#),
        (
            format!("{grouped} order by a.id desc, id desc"),
            r#"[{"id":3,"_2":1},{"id":2,"_2":1},{"id":9,"_2":1}]"#,
        ),
        // In a derived table, in a CTE and in a set operation.
        (
            format!("select s.id from ({grouped}) as s"),
            r#"[{"id":2},{"id":3},{"id":9}]"#,
        ),
        (
            format!("with s as ({grouped} order by a.id) select * from s where id < 9"),
            r#"[{"id":2,"_2":1},{"id":3,"_2":1}]"#,
        ),
        (
            format!("select id, count(*) as n from ({grouped}) as s group by id order by id desc limit 2"),
            r#"[{"id":9,"n":1},{"id":3,"n":1}]"#,
        ),
        (
            format!("{grouped} union select 7, 7 from it order by id desc"),
            r#"[{"id":9,"_2":1},{"id":7,"_2":7},{"id":3,"_2":1},{"id":2,"_2":1}]"#,
        ),
        (
            "select distinct b.id from it group by a.id, b.id order by b.id desc".to_string(),
            r#"[{"id":9},{"id":3},{"id":2}]"#,
        ),
        // However the query writes the keys, and with the names that GROUP BY gives.
        (
            "select b.id, a.id as x from it group by it.a.id, it.b.id".to_string(),
            r#"[{"id":2,"x":1},{"id":3,"x":1},{"id":9,"x":0}]"#,
        ),
        (
            "select b.id, a.id from it group by a.id as x, b.id as y order by x, y".to_string(),
            r#"[{"y":9,"x":0},{"y":2,"x":1},{"y":3,"x":1}]"#,
        ),
        (
            "select b.id from it group by a.id as id, b.id order by id desc".to_string(),
            r#"[{"id":9},{"id":3},{"id":2}]"#,
        ),
    ] {
        assert_jsonl_pipelines_match_expected(&rows, &sql, serde_json::from_str(expected).unwrap());
    }
    assert_two_table_pipelines_match_expected(
        &[r#"{"id":1,"k":"x"}"#],
        &[r#"{"id":1,"k":"z"}"#],
        "select b.k, count(*) as n from a join b on a.id = b.id group by a.k, b.k",
        serde_json::json!([{"k": "z", "n": 1}]),
    );
}

/// Two output columns with one name are its last one, with GROUP BY as without. Both can still be
/// sorted by: a position means the column that stands there. Grouped queries used to read the name
/// that it has, which was the last column's.
#[test]
fn order_by_a_position_reads_a_column_that_another_one_replaces() {
    let rows = [
        r#"{"a":{"id":1},"b":{"id":9},"v":5}"#,
        r#"{"a":{"id":2},"b":{"id":7},"v":7}"#,
        r#"{"a":{"id":3},"b":{"id":8},"v":1}"#,
        r#"{"a":{"id":1},"b":{"id":6},"v":2}"#,
    ];
    for (sql, expected) in [
        (
            "select a.id, b.id from it order by 1, 2",
            r#"[{"id":6},{"id":9},{"id":7},{"id":8}]"#,
        ),
        (
            "select a.id, b.id from it group by a.id, b.id order by 1, 2",
            r#"[{"id":6},{"id":9},{"id":7},{"id":8}]"#,
        ),
        (
            "select a.id, b.id from it group by a.id, b.id order by a.id, b.id desc",
            r#"[{"id":9},{"id":6},{"id":7},{"id":8}]"#,
        ),
        (
            "select a.id as x, b.id as x, count(*) as n from it group by 1, 2 order by 1 desc, 2",
            r#"[{"x":8,"n":1},{"x":7,"n":1},{"x":6,"n":1},{"x":9,"n":1}]"#,
        ),
        (
            "select a.id as n, b.id as n, v as n from it group by a.id, b.id, v order by 1, 2",
            r#"[{"n":2},{"n":5},{"n":7},{"n":1}]"#,
        ),
        // Aggregates, and expressions over them.
        (
            "select count(*) as n, sum(v) as n from it group by a.id order by 1 desc, 2",
            r#"[{"n":7},{"n":1},{"n":7}]"#,
        ),
        (
            "select 0 - max(v) as n, a.id as n from it group by a.id order by 1",
            r#"[{"n":2},{"n":1},{"n":3}]"#,
        ),
        // A path into a key takes the name of the sum. ORDER BY used to read that name for the sum.
        (
            "select sum(v) as id, b.id from it group by b order by 1",
            r#"[{"id":8},{"id":6},{"id":9},{"id":7}]"#,
        ),
        (
            "select sum(v) as id, b.id from it group by b having sum(v) > 1 order by sum(v) desc",
            r#"[{"id":7},{"id":9},{"id":6}]"#,
        ),
        // The key `v` is not the output column `v`.
        (
            "select v, count(*) as v, b.id as i from it group by v, b.id order by 1",
            r#"[{"v":1,"i":8},{"v":1,"i":6},{"v":1,"i":9},{"v":1,"i":7}]"#,
        ),
        (
            "select (v + 1) % 2 as v, count(*) as v from it group by (v + 1) % 2 order by 1",
            r#"[{"v":3},{"v":1}]"#,
        ),
        // Whatever SELECT can compute, even if an ORDER BY expression cannot.
        (
            "select cardinality(g) as n, a.id as n from it group by a.id group as g order by 1, 2",
            r#"[{"n":2},{"n":3},{"n":1}]"#,
        ),
        (
            "select (select max(v) from it) - v as n, b.id as n from it group by v, b.id order by 1",
            r#"[{"n":7},{"n":9},{"n":6},{"n":8}]"#,
        ),
        // A constant sorts nothing, so the second position does.
        (
            "select 5 as n, v, 0 - v as n from it order by 1, 2",
            r#"[{"v":1,"n":-1},{"v":2,"n":-2},{"v":5,"n":-5},{"v":7,"n":-7}]"#,
        ),
        (
            "select 5 as n, v, 0 - v as n from it group by v order by 1, 2",
            r#"[{"v":1,"n":-1},{"v":2,"n":-2},{"v":5,"n":-5},{"v":7,"n":-7}]"#,
        ),
    ] {
        assert_jsonl_pipelines_match_expected(&rows, sql, serde_json::from_str(expected).unwrap());
    }
}

/// A column that is neither a GROUP BY key nor an output column has no value in a group. HAVING used
/// to read it as MISSING, so a misspelt name returned no rows without a word. The message names the
/// column as the query writes it.
#[test]
fn having_outside_the_grouped_output_is_an_error() {
    for (sql, column) in [
        ("select k, count(*) as c from it group by k having v > 1", "v"),
        ("select k, count(*) as c from it group by k having v is null", "v"),
        (
            "select k, count(*) as c from it group by k having count(*) > 1 or v > 1",
            "v",
        ),
        ("select k, count(*) as c from it group by k having total > 1", "total"),
        ("select k, count(*) as c from it group by k having n.x = 5", "n.x"),
        ("select k, count(*) as c from it group by k having it.c > 1", "it.c"),
        ("select count(*) as it, k from it group by k having it.v > 1", "it.v"),
        ("select count(*) * 2 as c from it group by k having v > 1", "v"),
        ("select count(*) as c from it having v > 1", "v"),
        ("select sum(v) * 2 as s from it having k is null", "k"),
        // A column inside a GROUP BY expression is not a key by itself.
        (
            "select upper(id) as u, count(*) as c from it group by upper(id) having id = 'a'",
            "id",
        ),
        (
            "select v + 1 as w, count(*) as c from it group by v + 1 having v + 2 > 3",
            "v",
        ),
        (
            "select n.x as x, count(*) as c from it group by n.x having n.y = 1",
            "n.y",
        ),
    ] {
        let message = format!("HAVING `{column}` must name an output column or a GROUP BY key");
        assert_all_fail(ORDER_INPUT, sql, &message);
    }
}

/// After DISTINCT only the returned rows are left to sort, so an expression of the SELECT list is read
/// from its output column, alone or inside a larger one. Its columns used to be looked up one by one:
/// `SELECT DISTINCT 0 - id AS id ... ORDER BY 0 - id` negated the output column again and returned the
/// reverse order, and `lower(k)` was an error. The expected rows are DuckDB's.
#[test]
fn select_distinct_sorts_by_the_expressions_that_it_returns() {
    for (sql, expected) in [
        // Grouped, and the key itself is not returned.
        (
            "select distinct lower(k) as l from it group by k order by lower(k) desc",
            r#"[{"l":"z"},{"l":"y"},{"l":"x"}]"#,
        ),
        (
            "select distinct lower(k) as l from it group by k order by LOWER(it.k) || 'x' desc",
            r#"[{"l":"z"},{"l":"y"},{"l":"x"}]"#,
        ),
        (
            "select distinct 0 - id as id from it group by id order by 0 - id",
            r#"[{"id":-5},{"id":-4},{"id":-3},{"id":-2},{"id":-1}]"#,
        ),
        (
            "select distinct 0 - id as id from it group by id order by (0 - id) * 2 desc",
            r#"[{"id":-1},{"id":-2},{"id":-3},{"id":-4},{"id":-5}]"#,
        ),
        (
            "select distinct id % 2 as m from it group by id order by id % 2 desc",
            r#"[{"m":1},{"m":0}]"#,
        ),
        (
            "select distinct upper(s) || k as x from it group by upper(s), k order by upper(s) || k desc limit 3",
            r#"[{"x":null},{"x":"Cz"},{"x":"Cy"}]"#,
        ),
        (
            "select distinct count(*) as id from it group by 0 - id order by id desc",
            r#"[{"id":2},{"id":1}]"#,
        ),
        // Aggregates are selected expressions too.
        (
            "select distinct count(*) + 1 as n from it group by k order by (count(*) + 1) * -1",
            r#"[{"n":4},{"n":3}]"#,
        ),
        (
            "select distinct count(distinct s) as n from it group by k order by COUNT(DISTINCT it.s) desc",
            r#"[{"n":2},{"n":1}]"#,
        ),
        (
            "select distinct max(v) - min(v) as d, count(*) as n from it group by k order by COUNT(*), max(v) - min(v) desc",
            r#"[{"d":8,"n":2},{"d":6,"n":3},{"d":2,"n":3}]"#,
        ),
        (
            "select distinct o, count(*) % 2 as m from it group by o, k order by o.p desc, count(*) % 2",
            r#"[{"o":null,"m":1},{"o":{"p":3},"m":1},{"o":{"p":2},"m":0},{"o":{"p":2},"m":1},{"o":{"p":1},"m":1}]"#,
        ),
        // Without GROUP BY.
        (
            "select distinct lower(k) as l from it order by LOWER(it.k) desc",
            r#"[{"l":"z"},{"l":"y"},{"l":"x"}]"#,
        ),
        (
            "select distinct lower(k) as l from it order by lower(k) || 'x' desc",
            r#"[{"l":"z"},{"l":"y"},{"l":"x"}]"#,
        ),
        (
            "select distinct 0 - id as id from it order by (0 - id) * 2",
            r#"[{"id":-5},{"id":-4},{"id":-3},{"id":-2},{"id":-1}]"#,
        ),
        (
            "select distinct id as v, v as w from it order by v + 0 desc",
            r#"[{"v":4,"w":9},{"v":3,"w":8},{"v":1,"w":7},{"v":1,"w":5},{"v":3,"w":4},{"v":2,"w":3},{"v":5,"w":2},{"v":2,"w":1}]"#,
        ),
        (
            "select distinct it.k as x from it order by k desc",
            r#"[{"x":"z"},{"x":"y"},{"x":"x"}]"#,
        ),
        (
            "select distinct k as x, id % 2 as m from it order by (id % 2) * 2 desc, k || 'a'",
            r#"[{"x":"x","m":1},{"x":"z","m":1},{"x":"x","m":0},{"x":"y","m":0}]"#,
        ),
        // A name by itself is the output column, and a number by itself is a position.
        (
            "select distinct count(*) as k, k || '!' as x from it group by k order by k desc, x",
            r#"[{"k":3,"x":"x!"},{"k":3,"x":"z!"},{"k":2,"x":"y!"}]"#,
        ),
        (
            "select distinct id as v, v as w from it order by v desc, w limit 4",
            r#"[{"v":5,"w":2},{"v":4,"w":9},{"v":3,"w":4},{"v":3,"w":8}]"#,
        ),
        (
            "select distinct 2 as two, k from it order by 2 desc",
            r#"[{"two":2,"k":"z"},{"two":2,"k":"y"},{"two":2,"k":"x"}]"#,
        ),
        // `*` also returns `s`, and takes the place of the first column: the expression is computed.
        (
            "select distinct upper(s) as s, * from it where s is not null order by upper(s), id desc limit 2",
            r#"[{"s":"a","id":3,"k":"x","v":4,"o":{"p":2}},{"s":"B","id":4,"k":"y","v":9,"o":{"p":3}}]"#,
        ),
    ] {
        assert_jsonl_pipelines_match_expected(&GROUP_KEY_ROWS, sql, serde_json::from_str(expected).unwrap());
    }
}

/// The same for PartiQL's `SELECT DISTINCT VALUE`, which DuckDB does not have.
#[test]
fn select_distinct_value_sorts_by_the_expressions_that_it_returns() {
    for (sql, expected) in [
        (
            "select distinct value upper(k) from it order by UPPER(it.k) desc",
            r#"[{"_value":"Z"},{"_value":"Y"},{"_value":"X"}]"#,
        ),
        (
            "select distinct value {'id': 0 - id} from it order by 0 - id",
            r#"[{"id":-5},{"id":-4},{"id":-3},{"id":-2},{"id":-1}]"#,
        ),
        (
            "select distinct value {'id': 0 - id} from it order by (0 - id) * 2",
            r#"[{"id":-5},{"id":-4},{"id":-3},{"id":-2},{"id":-1}]"#,
        ),
        (
            "select distinct value [upper(k), id % 2] from it order by upper(k) || 'x' desc, id % 2",
            r#"[{"_1":"Z","_2":1},{"_1":"Y","_2":0},{"_1":"X","_2":0},{"_1":"X","_2":1}]"#,
        ),
    ] {
        assert_jsonl_pipelines_match_expected(&GROUP_KEY_ROWS, sql, serde_json::from_str(expected).unwrap());
    }
}

/// Rows that hold every GROUP BY key are distinct already: DISTINCT does nothing, and ORDER BY can use
/// whatever a group has. The expected rows are DuckDB's.
#[test]
fn select_distinct_over_every_group_by_key_sorts_by_anything_in_a_group() {
    let table = GROUP_KEY_ROWS.join("\n");
    for (sql, expected) in [
        (
            "select distinct k from it group by k order by count(*) desc, k",
            r#"[{"k":"x"},{"k":"z"},{"k":"y"}]"#,
        ),
        (
            "select distinct k as x from it group by k order by sum(v) desc limit 2",
            r#"[{"x":"z"},{"x":"x"}]"#,
        ),
        (
            "select distinct k as x, count(*) * 2 as n from it group by k order by max(v) - count(*), k || 'a'",
            r#"[{"x":"x","n":6},{"x":"z","n":6},{"x":"y","n":4}]"#,
        ),
        (
            "select distinct count(*) as n, upper(s) as u, k from it group by k, upper(s) order by sum(v) desc, k",
            r#"[{"n":2,"u":null,"k":"z"},{"n":1,"u":"B","k":"y"},{"n":2,"u":"B","k":"x"},{"n":1,"u":"C","k":"z"},{"n":1,"u":"A","k":"x"},{"n":1,"u":"C","k":"y"}]"#,
        ),
        ("select distinct count(*) as n from it order by sum(v)", r#"[{"n":8}]"#),
    ] {
        assert_jsonl_pipelines_match_expected(&GROUP_KEY_ROWS, sql, serde_json::from_str(expected).unwrap());
        let plan = query_tables(&[("it", &table, false)], sql, 1, "explain");
        let plan = String::from_utf8_lossy(&plan.stdout);
        assert!(
            plan.contains("GroupBy(") && !plan.contains("Distinct"),
            "`{sql}`: {plan}"
        );
    }
}

#[test]
fn audit_group3_planner_parser_case_regressions() {
    let dir = tempfile::tempdir().unwrap();
    let b_path = dir.path().join("b.jsonl");
    std::fs::write(&b_path, "{\"id\":1,\"v\":10}\n{\"id\":2,\"v\":20}\n").unwrap();
    let b_spec = format!("b:jsonl={}", b_path.display());

    // 2.3: UNION ALL with LIMIT 0 + ORDER BY / GROUP BY left branch preserves right branch columns,
    // and FULL JOIN over LIMIT 0 does not panic.
    let u_out = query_tables(
        &[("b", "{\"id\":1,\"v\":10}\n{\"id\":2,\"v\":20}\n", false)],
        "select * from ((select v as x from b order by 1 limit 0) union all (select id from b)) z order by x",
        1,
        "query",
    );
    assert!(u_out.status.success(), "{}", String::from_utf8_lossy(&u_out.stderr));
    let u_json: serde_json::Value = serde_json::from_slice(&u_out.stdout).unwrap();
    assert_eq!(u_json, serde_json::json!([{"x": 1}, {"x": 2}]));

    let fj_out = query_tables(
        &[("b", "{\"id\":1,\"v\":10}\n{\"id\":2,\"v\":20}\n", false)],
        "select r.id from (select id from b order by 1 limit 0) l full join b r on l.id = r.id order by r.id",
        1,
        "query",
    );
    assert!(fj_out.status.success(), "{}", String::from_utf8_lossy(&fj_out.stderr));
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&fj_out.stdout).unwrap(),
        serde_json::json!([{"id": 1}, {"id": 2}])
    );

    // 2.4: `SELECT u.* ... ORDER BY k` must not fall back to `w.k` when `u.k` is missing.
    let w_data = "{\"id\":1,\"k\":100}\n{\"id\":2,\"k\":1}\n";
    let u_data = "{\"id\":1,\"k\":5}\n{\"id\":2}\n";
    for w_stdin in [false, true] {
        let out = query_tables(
            &[("w", w_data, w_stdin), ("u", u_data, false)],
            "select u.* from w join u on u.id = w.id order by k",
            1,
            "query",
        );
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&out.stdout).unwrap(),
            serde_json::json!([{"id": 1, "k": 5}, {"id": 2}]),
            "w_stdin={w_stdin}"
        );
    }

    // 2.6: Duplicate FROM aliases are rejected instead of becoming a cross join.
    for dup_sql in [
        "select count(*) from b join b on b.id = b.id",
        "select count(*) from b, b",
        "select count(*) from b a join b a on a.id = a.id",
        "select count(*) from b join (select id from b) as b on b.id = 1",
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args(["query", "--table", &b_spec, dup_sql])
            .output()
            .unwrap();
        assert!(!out.status.success(), "expected error for `{dup_sql}`");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("specified more than once"),
            "unexpected stderr for `{dup_sql}`: {stderr}"
        );
    }

    // 2.7: GROUP AS captures the original input rows without injecting missing keys or `g: null`.
    assert_jsonl_pipelines_match_expected(
        &[
            "{\"k\":\"a\",\"v\":1}",
            "{\"k\":\"a\",\"v\":2}",
            "{\"k\":null,\"v\":3}",
            "{\"v\":4}",
        ],
        "select k, g from it group by k group as g order by k",
        serde_json::json!([
            {"k": "a", "g": [{"k": "a", "v": 1}, {"k": "a", "v": 2}]},
            {"k": null, "g": [{"k": null, "v": 3}, {"v": 4}]},
        ]),
    );

    // 3.7: NULL and MISSING literals in boolean positions.
    assert_jsonl_pipelines_match_expected(
        &["{\"id\":1}", "{\"id\":2}"],
        "select id from it where id = 1 or null order by id",
        serde_json::json!([{"id": 1}]),
    );
    assert_jsonl_pipelines_match_expected(
        &["{\"id\":1}", "{\"id\":2}"],
        "select id from it where null or missing or not null",
        serde_json::json!([]),
    );
    assert_jsonl_pipelines_match_expected(
        &["{\"id\":1}", "{\"id\":2}"],
        "select id from it where (null and true) is null and id = 2",
        serde_json::json!([{"id": 2}]),
    );

    // 3.11: Deeply nested simple CASE stays linear, and CASE NULL WHEN NULL yields ELSE.
    let mut nested_case = "id".to_string();
    for _ in 0..16 {
        nested_case = format!("case ({nested_case}) when 1 then 1 when 2 then 2 else 3 end");
    }
    assert_jsonl_pipelines_match_expected(
        &["{\"id\":1}", "{\"id\":2}", "{\"id\":9}"],
        &format!("select id, {nested_case} as c, case null when null then 1 else 2 end as cn from it order by id"),
        serde_json::json!([
            {"id": 1, "c": 1, "cn": 2},
            {"id": 2, "c": 2, "cn": 2},
            {"id": 9, "c": 3, "cn": 2},
        ]),
    );

    // 3.12: percentile_disc / approx_percentile accept general expressions in WITHIN GROUP.
    assert_jsonl_pipelines_match_expected(
        &["{\"v\":10}", "{\"v\":20}", "{\"v\":30}"],
        "select percentile_disc(0.5) within group (order by v + 1) as pd, \
         round(approx_percentile(0.5) within group (order by v * 2)) as ap from it",
        serde_json::json!([{"pd": 21, "ap": 40}]),
    );

    // 4.4: Chained CTEs beyond the cap and deeply nested `IN ((SELECT ...), 1)` do not stack-overflow or hang.
    // 900 are past the cap (768), and fit into the 32,767 characters of a command line on Windows.
    let mut cte_sql = String::from("with c0 as (select id from b)");
    for i in 1..=900 {
        cte_sql.push_str(&format!(", c{i} as (select id from c{})", i - 1));
    }
    cte_sql.push_str(" select id from c900");
    let cte_out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args(["query", "--table", &b_spec, &cte_sql])
        .output()
        .unwrap();
    let cte_err = String::from_utf8_lossy(&cte_out.stderr);
    assert_eq!(cte_out.status.code(), Some(1), "900 chained CTEs: {cte_err}");
    assert!(cte_err.contains("expression chain length exceeded"), "{cte_err}");

    let mut nested_in = "select id from b where id = 1".to_string();
    for _ in 0..15 {
        nested_in = format!("select id from b where id in (({nested_in}), 99)");
    }
    let start = std::time::Instant::now();
    let in_out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args(["query", "--output", "json", "--table", &b_spec, &nested_in])
        .output()
        .unwrap();
    assert!(in_out.status.success(), "{}", String::from_utf8_lossy(&in_out.stderr));
    assert!(
        start.elapsed() < std::time::Duration::from_secs(5),
        "nested IN subquery parsed too slowly: {:?}",
        start.elapsed()
    );
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&in_out.stdout).unwrap(),
        serde_json::json!([{"id": 1}])
    );
}

#[test]
fn audit_group4_functions_aggregates_casts_regressions() {
    // 2.5: MIN/MAX on Host and HttpRequest match ORDER BY ordering (including ELB logs).
    let dir = tempfile::tempdir().unwrap();
    let elb_path = dir.path().join("elb.log");
    std::fs::write(
        &elb_path,
        "2015-05-13T23:39:43.945958Z my-lb 192.168.131.39:2817 10.0.0.1:80 0.000073 0.001048 0.000057 200 200 0 29 \"POST http://www.example.com:80/z HTTP/1.1\" \"ua\" - -\n\
         2015-05-13T23:39:44.945958Z my-lb 10.0.0.2:1000 10.0.0.1:80 0.000073 0.001048 0.000057 200 200 0 29 \"GET https://www.example.com:443/a HTTP/1.1\" \"ua\" - -\n",
    )
    .unwrap();
    let elb_spec = format!("elb:elb={}", elb_path.display());
    let elb_out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--table",
            &elb_spec,
            "select cast(min(client_and_port) as varchar) as minh, \
             cast(max(client_and_port) as varchar) as maxh, \
             cast(min(request) as varchar) as minr, \
             cast(max(request) as varchar) as maxr, \
             cast(min(timestamp) as varchar) as mints, \
             try_cast(min(client_and_port), 'varchar') as tminh, \
             url_port(min(request)) as p443, \
             url_port(max(request)) as p80 from elb",
        ])
        .output()
        .unwrap();
    assert!(elb_out.status.success(), "{}", String::from_utf8_lossy(&elb_out.stderr));
    let elb_json: serde_json::Value = serde_json::from_slice(&elb_out.stdout).unwrap();
    assert_eq!(
        elb_json,
        serde_json::json!([{
            "minh": "10.0.0.2:1000",
            "maxh": "192.168.131.39:2817",
            "minr": "GET https://www.example.com:443/a HTTP/1.1",
            "maxr": "POST http://www.example.com:80/z HTTP/1.1",
            "mints": "2015-05-13 23:39:43.945958 +00:00",
            "tminh": "10.0.0.2:1000",
            "p443": 443,
            "p80": 80,
        }])
    );

    // 2.10: Exact decimal nearest-rank percentile_disc (25 * 0.28 = 7, not 8; 100 * 0.14 = 14).
    let rows_25: Vec<String> = (1..=25).map(|i| format!("{{\"v\":{i}}}")).collect();
    let row_refs_25: Vec<&str> = rows_25.iter().map(String::as_str).collect();
    assert_jsonl_pipelines_match_expected(
        &row_refs_25,
        "select percentile_disc(0.28) within group (order by v) as p28, \
         percentile_disc(0.0) within group (order by v) as p0, \
         percentile_disc(1.0) within group (order by v) as p1 from it",
        serde_json::json!([{"p28": 7, "p0": 1, "p1": 25}]),
    );

    // 2.11: round negative decimals and large integers without binary64 precision loss.
    assert_jsonl_pipelines_match_expected(
        &["{\"n\":123456,\"big\":9007199254740993,\"f\":123456.0,\"neg\":-150}"],
        "select round(n, -5) as rn, round(big, 0) as rbig, round(f, -5) as rf, round(neg, -2) as rneg, \
         round(n, -25) as rzero from it",
        serde_json::json!([{
            "rn": 100000,
            "rbig": 9007199254740993_i64,
            "rf": 100000.0,
            "rneg": -200,
            "rzero": 0,
        }]),
    );
    let ovf = query_tables(
        &[("it", &format!("{{\"n\":{}}}\n", i64::MAX), false)],
        "select round(n, -1) from it",
        1,
        "query",
    );
    assert!(!ovf.status.success(), "expected overflow on round(i64::MAX, -1)");

    // 2.12, 2.13, 3.13: explicit default ports, verbatim paths, unbracketed IPv6 host.
    assert_jsonl_pipelines_match_expected(
        &[
            "{\"u1\":\"http://h:80/\",\"u2\":\"https://[::1]:443/x\",\"u3\":\"http://user:99@h/a\",\
           \"r1\":\"//wp-login.php?x=1\",\"r2\":\"///etc/passwd\",\"r3\":\"/static/../../etc/passwd\",\
           \"a1\":\"http://h/static/../../etc/passwd?q=1\",\"ipv6\":\"http://[::1]:8080/x\"}",
        ],
        "select url_port(u1) as p1, url_port(u2) as p2, url_port(u3) as p3, \
         url_path(r1) as rp1, url_query(r1) as rq1, url_host(r1) as rh1, \
         url_path(r2) as rp2, url_path(r3) as rp3, url_path(a1) as ap1, \
         url_host(ipv6) as h6, is_private_ip(url_host(ipv6)) as priv6, is_private_ip('[::1]') as priv_b from it",
        serde_json::json!([{
            "p1": 80,
            "p2": 443,
            "p3": null,
            "rp1": "//wp-login.php",
            "rq1": "x=1",
            "rh1": null,
            "rp2": "///etc/passwd",
            "rp3": "/static/../../etc/passwd",
            "ap1": "/static/../../etc/passwd",
            "h6": "::1",
            "priv6": true,
            "priv_b": true,
        }]),
    );

    // 2.14 & 2.16: json_extract(_scalar) preserves >64-bit integers and supports quoted keys.
    assert_jsonl_pipelines_match_expected(
        &[
            "{\"j\":\"{\\\"id\\\": 12345678901234567890123, \\\"x-id\\\": 7, \\\"a.b\\\": \\\"ok\\\", \\\"dup\\\": 1, \\\"dup\\\": 2}\"}",
        ],
        "select json_extract(j, '$.id') as je, json_extract_scalar(j, '$.id') as js, \
         json_extract_scalar(j, '$[\"x-id\"]') as q1, json_extract_scalar(j, '$[''x-id'']') as q2, \
         json_extract_scalar(j, '$.\"a.b\"') as q3, json_extract_scalar(j, '$.dup') as dup, \
         json_extract(j, '$.missing') as miss, json_size(j, '$.\"a.b\"') as sz from it",
        serde_json::json!([{
            "je": "12345678901234567890123",
            "js": "12345678901234567890123",
            "q1": "7",
            "q2": "7",
            "q3": "ok",
            "dup": "2",
            "miss": null,
            "sz": 0,
        }]),
    );
    for bad_path in ["", "a", "$.", "$..id", "$[*]", "$.a[-1]", "$.a[foo]", "$[\"unclosed"] {
        let out = query_tables(
            &[("it", "{\"j\":\"{\\\"id\\\":1}\"}\n", false)],
            &format!("select json_extract(j, '{bad_path}') from it"),
            1,
            "query",
        );
        assert!(!out.status.success(), "expected error for JSONPath `{bad_path}`");
    }

    // 2.15: array_join formats nested arrays and objects as JSON.
    assert_jsonl_pipelines_match_expected(
        &["{\"xs\":[[1,2],{\"k\":1},3]}"],
        "select array_join(xs, ',') as j from it",
        serde_json::json!([{"j": "[1,2],{\"k\":1},3"}]),
    );

    // 3.9: time_bucket accepts singular and plural units for any count.
    assert_jsonl_pipelines_match_expected(
        &["{\"ts\":\"2026-04-07T10:13:47Z\"}"],
        "select cast(time_bucket('5 minute', ts) as varchar) as a, \
         cast(time_bucket('1 minutes', ts) as varchar) as b from it",
        serde_json::json!([{
            "a": "2026-04-07 10:10:00 +00:00",
            "b": "2026-04-07 10:13:00 +00:00",
        }]),
    );

    // 4.1: now() is pinned to a single instant across all rows and subqueries of one query.
    let rows_2000: Vec<String> = (0..2000).map(|i| format!("{{\"i\":{i}}}")).collect();
    let row_refs_2000: Vec<&str> = rows_2000.iter().map(String::as_str).collect();
    assert_jsonl_pipelines_match_expected(
        &row_refs_2000,
        "select count(distinct now()) as n from it",
        serde_json::json!([{"n": 1}]),
    );
}

#[test]
fn audit_group5_and_6_io_formats_diagnostics_regressions() {
    use std::io::Write;
    let dir = tempfile::tempdir().unwrap();

    // 2.8: Chunked CSV with `--on-error skip` matches single-threaded after a malformed quote.
    let csv_path = dir.path().join("bad.csv");
    std::fs::write(&csv_path, "id,a,b\n0,\"bad\"x,\"abc\n1,\"hello\nworld\",ok\n2,x,y\n").unwrap();
    let csv_spec = format!("c:csv={}", csv_path.display());
    let csv_1 = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--on-error",
            "skip",
            "--threads",
            "1",
            "--output",
            "json",
            "--table",
            &csv_spec,
            "select * from c",
        ])
        .output()
        .unwrap();
    assert!(csv_1.status.success(), "{}", String::from_utf8_lossy(&csv_1.stderr));
    let csv_4 = Command::new(env!("CARGO_BIN_EXE_logq"))
        .env("LOGQ_CHUNKED_STREAM_MIN_BYTES", "1")
        .args([
            "query",
            "--on-error",
            "skip",
            "--threads",
            "4",
            "--output",
            "json",
            "--table",
            &csv_spec,
            "select * from c",
        ])
        .output()
        .unwrap();
    assert!(csv_4.status.success(), "{}", String::from_utf8_lossy(&csv_4.stderr));
    assert_eq!(csv_4.stdout, csv_1.stdout);
    assert_eq!(csv_4.stderr, csv_1.stderr);

    // 2.9 & 3.2: ELB with IPv6 `[::1]:443`, TCP listener `"- - - "`, extension method, and spaces in URL.
    let elb_path = dir.path().join("elb_edge.log");
    std::fs::write(
        &elb_path,
        "2015-05-13T23:39:43.945958Z lb [::1]:443 10.0.0.1:80 0.1 0.2 0.3 200 200 0 29 \"- - - \" \"-\" - -\n\
         2015-05-13T23:39:44.945958Z lb 10.0.0.2:1234 10.0.0.1:80 0.1 0.2 0.3 207 207 0 29 \"PROPFIND https://example.com:443/a b HTTP/1.1\" \"ua\" - -\n\
         2015-05-13T23:39:45.945958Z lb 10.0.0.2:1234 10.0.0.1:80 0.1 0.2 0.3 200 200 0 29 \"PRI * HTTP/2.0\" \"ua\" - -\n",
    )
    .unwrap();
    let elb_spec = format!("elb:elb={}", elb_path.display());
    for threads in ["1", "4"] {
        let out = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query",
                "--threads",
                threads,
                "--output",
                "json",
                "--table",
                &elb_spec,
                "select cast(client_and_port as varchar) as cli, host_name(client_and_port) as hn, \
                 is_private_ip(client_and_port) as priv, elb_status_code as st, \
                 cast(request as varchar) as req from elb",
            ])
            .output()
            .unwrap();
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&out.stdout).unwrap(),
            serde_json::json!([
                {"cli": "[::1]:443", "hn": "::1", "priv": true, "st": "200", "req": null},
                {"cli": "10.0.0.2:1234", "hn": "10.0.0.2", "priv": true, "st": "207", "req": "PROPFIND https://example.com:443/a b HTTP/1.1"},
                {"cli": "10.0.0.2:1234", "hn": "10.0.0.2", "priv": true, "st": "200", "req": "PRI * HTTP/2.0"},
            ]),
            "threads={threads}"
        );
    }

    // 3.1: combined & clf accept TLS probes, single-word requests, dashes, empty, and trailing-space requests.
    let clf_path = dir.path().join("access.log");
    std::fs::write(
        &clf_path,
        "1.2.3.4 - - [10/Oct/2000:13:55:36 -0700] \"\\x16\\x03\\x01\" 400 0\n\
         1.2.3.4 - - [10/Oct/2000:13:55:36 -0700] \"GET\" 400 0\n\
         1.2.3.4 - - [10/Oct/2000:13:55:36 -0700] \"GET \" 400 0\n\
         1.2.3.4 - - [10/Oct/2000:13:55:36 -0700] \"-\" 408 0\n\
         1.2.3.4 - - [10/Oct/2000:13:55:36 -0700] \"\" 400 0\n\
         1.2.3.4 - - [10/Oct/2000:13:55:36 -0700] \"- / HTTP/1.1\" 400 0\n\
         1.2.3.4 - - [10/Oct/2000:13:55:36 -0700] \"GET /ok\" 200 12\n",
    )
    .unwrap();
    let clf_spec = format!("c:clf={}", clf_path.display());
    let clf_out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--table",
            &clf_spec,
            "select method, path, protocol, status from c",
        ])
        .output()
        .unwrap();
    assert!(clf_out.status.success(), "{}", String::from_utf8_lossy(&clf_out.stderr));
    let clf_json: serde_json::Value = serde_json::from_slice(&clf_out.stdout).unwrap();
    assert_eq!(clf_json.as_array().unwrap().len(), 7);
    assert_eq!(
        clf_json[1],
        serde_json::json!({"method": "GET", "path": null, "protocol": null, "status": 400})
    );
    assert_eq!(
        clf_json[2],
        serde_json::json!({"method": null, "path": null, "protocol": null, "status": 400})
    );
    assert_eq!(
        clf_json[3],
        serde_json::json!({"method": null, "path": null, "protocol": null, "status": 408})
    );
    assert_eq!(
        clf_json[4],
        serde_json::json!({"method": null, "path": null, "protocol": null, "status": 400})
    );
    assert_eq!(
        clf_json[5],
        serde_json::json!({"method": "-", "path": "/", "protocol": "HTTP/1.1", "status": 400})
    );
    assert_eq!(
        clf_json[6],
        serde_json::json!({"method": "GET", "path": "/ok", "protocol": null, "status": 200})
    );

    // 3.10: Naive `datetime:` format in `--format-file` defaults to UTC; bad datetime reports exact cause.
    let fmt_path = dir.path().join("naive.toml");
    std::fs::write(
        &fmt_path,
        "pattern = '^(?P<ts>\\d{4}-\\d{2}-\\d{2} \\d{2}:\\d{2}:\\d{2}) (?P<msg>.*)$'\n[types]\nts = 'datetime:%Y-%m-%d %H:%M:%S'\n",
    )
    .unwrap();
    let naive_log = dir.path().join("naive.log");
    std::fs::write(&naive_log, "2026-04-07 10:13:47 hello\n").unwrap();
    let naive_spec = format!("r:regex={}", naive_log.display());
    let naive_out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--format-file",
            fmt_path.to_str().unwrap(),
            "--table",
            &naive_spec,
            "select cast(ts as varchar) as ts, msg from r",
        ])
        .output()
        .unwrap();
    assert!(
        naive_out.status.success(),
        "{}",
        String::from_utf8_lossy(&naive_out.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&naive_out.stdout).unwrap(),
        serde_json::json!([{"ts": "2026-04-07 10:13:47 +00:00", "msg": "hello"}])
    );

    let bad_naive = dir.path().join("bad_naive.log");
    std::fs::write(&bad_naive, "2026-99-99 10:13:47 boom\n").unwrap();
    let bad_spec = format!("r:regex={}", bad_naive.display());
    let bad_out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--format-file",
            fmt_path.to_str().unwrap(),
            "--table",
            &bad_spec,
            "select ts from r",
        ])
        .output()
        .unwrap();
    assert!(!bad_out.status.success());
    let bad_err = String::from_utf8_lossy(&bad_out.stderr);
    assert!(
        bad_err.contains("not a valid datetime"),
        "expected specific datetime error, got: {bad_err}"
    );

    // 4.5b: Mid-file BOM after skipped invalid UTF-8 line is not stripped in row reader.
    let bom_path = dir.path().join("bom.jsonl");
    std::fs::write(&bom_path, b"\xff\n\xef\xbb\xbf{\"a\":1}\n{\"a\":2}\n").unwrap();
    let bom_spec = format!("b:jsonl={}", bom_path.display());
    let bom_batch = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--on-error",
            "skip",
            "--output",
            "json",
            "--table",
            &bom_spec,
            "select * from b",
        ])
        .output()
        .unwrap();
    let mut bom_child = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--on-error",
            "skip",
            "--output",
            "json",
            "--table",
            "b:jsonl=stdin",
            "select * from b",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    bom_child
        .stdin
        .take()
        .unwrap()
        .write_all(b"\xff\n\xef\xbb\xbf{\"a\":1}\n{\"a\":2}\n")
        .unwrap();
    let bom_row = bom_child.wait_with_output().unwrap();
    assert!(
        bom_batch.status.success(),
        "{}",
        String::from_utf8_lossy(&bom_batch.stderr)
    );
    assert!(bom_row.status.success(), "{}", String::from_utf8_lossy(&bom_row.stderr));
    assert_eq!(bom_row.stdout, bom_batch.stdout);
    assert_eq!(bom_row.stderr, bom_batch.stderr);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&bom_row.stdout).unwrap(),
        serde_json::json!([{"a": 2}])
    );

    // 3.4: Non-ASCII text in query with failing scalar subquery does not panic.
    let diag_out = query_tables(
        &[("it", "{\"a\":1}\n{\"a\":2}\n", false)],
        "select a from it where upper('日本語') <> 'x' and a = (select a from it)",
        1,
        "query",
    );
    assert!(!diag_out.status.success());
    let diag_err = String::from_utf8_lossy(&diag_out.stderr);
    assert!(!diag_err.contains("panicked"), "unexpected panic: {diag_err}");

    // 4.3: `--threads usize::MAX` on batch stdin clamps without panicking or overflowing.
    let mut thr_child = Command::new(env!("CARGO_BIN_EXE_logq"))
        .env_remove("LOGQ_STDIN_ROW_READER")
        .args([
            "query",
            "--threads",
            &usize::MAX.to_string(),
            "--output",
            "json",
            "--table",
            "it:jsonl=stdin",
            "select count(*) as n from it",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    thr_child
        .stdin
        .take()
        .unwrap()
        .write_all(b"{\"a\":1}\n{\"a\":2}\n")
        .unwrap();
    let thr_out = thr_child.wait_with_output().unwrap();
    assert!(thr_out.status.success(), "{}", String::from_utf8_lossy(&thr_out.stderr));
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&thr_out.stdout).unwrap(),
        serde_json::json!([{"n": 2}])
    );

    // 4.8: Column-less rows under `--output table` render `(empty)` header and `{}` rows.
    let empty_path = dir.path().join("empty_objs.jsonl");
    std::fs::write(&empty_path, "{}\n{}\n").unwrap();
    let empty_spec = format!("e:jsonl={}", empty_path.display());
    let tbl_out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args(["query", "--output", "table", "--table", &empty_spec, "select * from e"])
        .output()
        .unwrap();
    assert!(tbl_out.status.success(), "{}", String::from_utf8_lossy(&tbl_out.stderr));
    let tbl_text = String::from_utf8_lossy(&tbl_out.stdout);
    assert!(tbl_text.contains("(empty)"), "got:\n{tbl_text}");
    assert_eq!(tbl_text.matches("{}").count(), 2, "got:\n{tbl_text}");
}
