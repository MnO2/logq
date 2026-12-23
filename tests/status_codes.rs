//! The status codes of ELB and ALB logs are text, `-` where the load balancer had no answer, and a
//! query can compare them with numbers. Every query runs on the row reader, on one thread and in
//! parallel. The expected rows are worked out from the lines below.

use serde_json::{Value, json};
use std::io::Write;
use std::path::Path;
use std::process::{Command, Output, Stdio};
use tempfile::{TempDir, tempdir};

/// `(elb_status_code, backend_status_code)` of each line. `sent_bytes` is its number, from 1.
const CODES: [(&str, &str); 7] = [
    ("200", "200"),
    ("200", "404"),
    ("302", "302"),
    ("404", "404"),
    ("500", "500"),
    ("502", "-"),
    ("503", "-"),
];

fn elb_lines() -> String {
    let line = |(index, (elb, backend)): (usize, &(&str, &str))| {
        format!(
            "2019-06-07T18:45:33Z lb{} 1.1.1.1:1 2.2.2.2:2 0 0 0 {elb} {backend} 0 {} \"GET https://e.com/ HTTP/1.1\" \"agent\" c t\n",
            index % 2,
            index + 1
        )
    };
    CODES.iter().enumerate().map(line).collect()
}

fn alb_lines() -> String {
    let line = |(index, (elb, target)): (usize, &(&str, &str))| {
        format!(
            "http 2018-07-02T22:23:00Z app/lb/1 1.1.1.1:1 2.2.2.2:2 0 0 0 {elb} {target} 0 {} \"GET http://e.com/ HTTP/1.1\" \"agent\" - - arn \"Root=1\" \"-\" \"-\" 0 2018-07-02T22:22:48Z \"forward\" \"-\" \"-\"\n",
            index + 1
        )
    };
    [("200", "200"), ("502", "-"), ("460", "200")]
        .iter()
        .enumerate()
        .map(line)
        .collect()
}

struct Logs {
    dir: TempDir,
}

impl Logs {
    fn new() -> Self {
        let dir = tempdir().unwrap();
        let write = |name: &str, text: &str| std::fs::write(dir.path().join(name), text).unwrap();
        write("it.log", &elb_lines());
        write("alb.log", &alb_lines());
        write(
            "r.jsonl",
            "{\"id\":1,\"label\":\"one\"}\n{\"id\":4,\"label\":\"four\"}\n{\"id\":6,\"label\":\"six\"}\n",
        );
        write(
            "codes.jsonl",
            "{\"id\":1,\"elb_status_code\":200}\n{\"id\":4,\"elb_status_code\":404}\n{\"id\":6,\"elb_status_code\":502}\n",
        );
        write("text.jsonl", "{\"id\":1,\"s\":\"200\"}\n{\"id\":2,\"s\":200}\n");
        Logs { dir }
    }

    /// `it` is standard input if `threads` is 0, which is the row reader.
    fn run(&self, sql: &str, threads: usize) -> Output {
        let path = |name: &str| self.dir.path().join(name).display().to_string();
        let it = if threads == 0 {
            "it:elb=stdin".to_string()
        } else {
            format!("it:elb={}", path("it.log"))
        };
        let mut command = Command::new(env!("CARGO_BIN_EXE_logq"));
        command.args(["query", "--output", "json", "--threads", &threads.max(1).to_string()]);
        for table in [
            it,
            format!("a:alb={}", path("alb.log")),
            format!("r:jsonl={}", path("r.jsonl")),
            format!("codes:jsonl={}", path("codes.jsonl")),
            format!("text:jsonl={}", path("text.jsonl")),
        ] {
            command.args(["--table", &table]);
        }
        command
            .arg(sql)
            .env("LOGQ_PARALLEL_SCAN_MIN_BYTES", "1")
            .env("LOGQ_STDIN_ROW_READER", "1")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let mut child = command.spawn().unwrap();
        // A query that does not read `it` closes the pipe.
        let _ = child.stdin.take().unwrap().write_all(elb_lines().as_bytes());
        child.wait_with_output().unwrap()
    }

    fn check(&self, sql: &str, expected: &Value) {
        for threads in [0, 1, 4] {
            let output = self.run(sql, threads);
            assert!(
                output.status.success(),
                "`{sql}` ({threads} threads): {}",
                String::from_utf8_lossy(&output.stderr)
            );
            let rows: Value = serde_json::from_slice(&output.stdout).unwrap();
            assert_eq!(rows, *expected, "`{sql}` ({threads} threads)");
        }
    }

    /// The numbers of the lines that `condition` lets through.
    fn check_where(&self, condition: &str, expected: &[i64]) {
        let rows = expected.iter().map(|id| json!({"id": id})).collect();
        let sql = format!("select sent_bytes as id from it where {condition} order by id");
        self.check(&sql, &Value::Array(rows));
    }
}

#[test]
fn a_status_code_compares_with_a_number() {
    let logs = Logs::new();
    let cases: &[(&str, &[i64])] = &[
        ("elb_status_code = 200", &[1, 2]),
        ("200 = elb_status_code", &[1, 2]),
        ("it.elb_status_code = 200", &[1, 2]),
        ("elb_status_code = 200.0", &[1, 2]),
        ("elb_status_code = 200.5", &[]),
        ("elb_status_code <> 200", &[3, 4, 5, 6, 7]),
        ("elb_status_code != -1", &[1, 2, 3, 4, 5, 6, 7]),
        ("not elb_status_code = 200", &[3, 4, 5, 6, 7]),
        ("elb_status_code in (200, 302)", &[1, 2, 3]),
        ("elb_status_code not in (200, 302)", &[4, 5, 6, 7]),
        ("elb_status_code in ('404', 500)", &[4, 5]),
        ("404 in (elb_status_code, backend_status_code)", &[2, 4]),
        ("elb_status_code >= 500", &[5, 6, 7]),
        ("500 <= elb_status_code", &[5, 6, 7]),
        ("elb_status_code < 302", &[1, 2]),
        ("elb_status_code > 499.5", &[5, 6, 7]),
        ("elb_status_code between 300 and 499", &[3, 4]),
        ("elb_status_code not between 300 and 499", &[1, 2, 5, 6, 7]),
        ("elb_status_code = 200 and backend_status_code = 404", &[2]),
        ("elb_status_code = 200 or backend_status_code = 500", &[1, 2, 5]),
        ("elb_status_code >= 500 and sent_bytes > 5", &[6, 7]),
    ];
    for (condition, expected) in cases {
        logs.check_where(condition, expected);
    }
}

/// `-` says that there is no status, which is NULL beside a number.
#[test]
fn no_status_is_null_beside_a_number() {
    let logs = Logs::new();
    let cases: &[(&str, &[i64])] = &[
        ("backend_status_code = 404", &[2, 4]),
        ("backend_status_code <> 404", &[1, 3, 5]),
        ("not (backend_status_code = 404)", &[1, 3, 5]),
        ("not (backend_status_code <> 404)", &[2, 4]),
        ("backend_status_code not in (200)", &[2, 3, 4, 5]),
        ("backend_status_code not in (200, null)", &[]),
        ("backend_status_code >= 400", &[2, 4, 5]),
        ("backend_status_code < 400", &[1, 3]),
        ("backend_status_code not between 200 and 299", &[2, 3, 4, 5]),
        ("(backend_status_code = 200) is null", &[6, 7]),
        ("502 not in (elb_status_code, backend_status_code)", &[1, 2, 3, 4, 5]),
        // A list that has text as well reads the column as text.
        ("backend_status_code in ('-', 500)", &[5, 6, 7]),
        ("backend_status_code not in ('-', 500)", &[1, 2, 3, 4]),
    ];
    for (condition, expected) in cases {
        logs.check_where(condition, expected);
    }
}

#[test]
fn a_status_code_is_still_text() {
    let logs = Logs::new();
    let cases: &[(&str, &[i64])] = &[
        ("elb_status_code = '200'", &[1, 2]),
        ("elb_status_code <> '200'", &[3, 4, 5, 6, 7]),
        ("elb_status_code in ('500', '502')", &[5, 6]),
        ("elb_status_code like '5%'", &[5, 6, 7]),
        ("elb_status_code >= '500'", &[5, 6, 7]),
        ("backend_status_code = '-'", &[6, 7]),
        ("backend_status_code <> '404'", &[1, 3, 5, 6, 7]),
        ("elb_status_code = backend_status_code", &[1, 3, 4, 5]),
        ("elb_status_code = true", &[]),
    ];
    for (condition, expected) in cases {
        logs.check_where(condition, expected);
    }
    logs.check(
        "select elb_status_code, backend_status_code from it where elb_status_code = 502",
        &json!([{"elb_status_code": "502", "backend_status_code": "-"}]),
    );
}

#[test]
fn a_status_code_compares_with_a_number_in_every_clause() {
    let logs = Logs::new();
    logs.check(
        "select sent_bytes as id, backend_status_code = 404 as eq, \
         case elb_status_code when 200 then 'ok' when '302' then 'moved' when 404 then 'gone' else 'other' end as c \
         from it order by id",
        &json!([
            {"id": 1, "eq": false, "c": "ok"},
            {"id": 2, "eq": true, "c": "ok"},
            {"id": 3, "eq": false, "c": "moved"},
            {"id": 4, "eq": true, "c": "gone"},
            {"id": 5, "eq": false, "c": "other"},
            {"id": 6, "eq": null, "c": "other"},
            {"id": 7, "eq": null, "c": "other"},
        ]),
    );
    logs.check(
        "select sum(case when elb_status_code >= 500 then 1 else 0 end) as errors, count(*) as n from it",
        &json!([{"errors": 3, "n": 7}]),
    );
    logs.check(
        "select elb_status_code = 200 as ok, count(*) as n from it group by elb_status_code = 200 order by n",
        &json!([{"ok": true, "n": 2}, {"ok": false, "n": 5}]),
    );
    logs.check(
        "select elb_status_code, count(*) as n from it group by elb_status_code having elb_status_code = 200",
        &json!([{"elb_status_code": "200", "n": 2}]),
    );
    logs.check(
        "select elb_status_code as s, count(*) as n from it group by elb_status_code having s >= 502 order by s",
        &json!([{"s": "502", "n": 1}, {"s": "503", "n": 1}]),
    );
    // `lb0` has the lines 1, 3, 5 and 7.
    logs.check(
        "select elbname, max(elb_status_code) as worst from it group by elbname having max(elb_status_code) = 503",
        &json!([{"elbname": "lb0", "worst": "503"}]),
    );
    let first = |id: i64| json!([{"id": id}]);
    for (sql, expected) in [
        (
            "select sent_bytes as id from it order by elb_status_code = 404 desc, id limit 1",
            first(4),
        ),
        (
            "select elb_status_code as s, count(*) as n from it group by elb_status_code order by s = 404 desc, s limit 1",
            json!([{"s": "404", "n": 1}]),
        ),
        (
            "select elb_status_code as s from it order by s = 404 desc, s limit 1",
            json!([{"s": "404"}]),
        ),
        (
            "select distinct elb_status_code as s from it order by s = 404 desc, s limit 2",
            json!([{"s": "404"}, {"s": "200"}]),
        ),
        (
            "select elb_status_code as s from it union select elb_status_code from a order by s = 460 desc, s limit 2",
            json!([{"s": "460"}, {"s": "200"}]),
        ),
    ] {
        logs.check(sql, &expected);
    }
    for items in ["*", "*, 1 as one", "it.*"] {
        let sql = format!(
            "select x.sent_bytes as id from (select {items} from it order by elb_status_code = 404 desc, sent_bytes limit 1) as x"
        );
        logs.check(&sql, &first(4));
    }
}

#[test]
fn a_status_code_compares_with_a_number_behind_a_query() {
    let logs = Logs::new();
    let ids = |ids: &[i64]| Value::Array(ids.iter().map(|id| json!({"id": id})).collect());
    for (sql, expected) in [
        (
            "with c as (select elb_status_code as code, sent_bytes as id from it) select id from c where code = 200 order by id",
            ids(&[1, 2]),
        ),
        (
            "with c as (select elb_status_code as code, sent_bytes as id from it), \
             d as (select code as x, id from c) select id from d where d.x >= 500 order by id",
            ids(&[5, 6, 7]),
        ),
        (
            "with c as (select * from it) select sent_bytes as id from c where backend_status_code <> 404 order by id",
            ids(&[1, 3, 5]),
        ),
        (
            "with c as (select it.* from it) select sent_bytes as id from c where elb_status_code = 404",
            ids(&[4]),
        ),
        (
            "with c as (select *, 7 as seven from it) select sent_bytes as id from c where elb_status_code = 404",
            ids(&[4]),
        ),
        (
            "select d.code as code, d.n as n from \
             (select elb_status_code as code, count(*) as n from it group by elb_status_code) as d \
             where d.code in (200, 404) order by n",
            json!([{"code": "404", "n": 1}, {"code": "200", "n": 2}]),
        ),
        (
            "with u as (select elb_status_code as s, sent_bytes as id from it \
             union all select target_status_code, sent_bytes + 100 from a) \
             select id from u where s = 200 order by id",
            ids(&[1, 2, 101, 103]),
        ),
        (
            "select sent_bytes as id from it \
             where sent_bytes in (select x.sent_bytes from it as x where x.elb_status_code = 200) order by id",
            ids(&[1, 2]),
        ),
        (
            "select sent_bytes as id from a where target_status_code <> 502 order by id",
            ids(&[1, 3]),
        ),
        ("select sent_bytes as id from a where elb_status_code = 460", ids(&[3])),
    ] {
        logs.check(sql, &expected);
    }
}

#[test]
fn a_status_code_compares_with_a_number_in_a_join() {
    let logs = Logs::new();
    let labels = |labels: &[&str]| Value::Array(labels.iter().map(|label| json!({"label": label})).collect());
    for (from, expected) in [
        (
            "it join r on it.sent_bytes = r.id where it.elb_status_code = 200",
            labels(&["one"]),
        ),
        (
            "it join r on it.sent_bytes = r.id where elb_status_code >= 404",
            labels(&["four", "six"]),
        ),
        (
            "it join r on it.sent_bytes = r.id and it.elb_status_code = 404",
            labels(&["four"]),
        ),
        (
            "it, r where it.sent_bytes = r.id and it.elb_status_code in (200, 502)",
            labels(&["one", "six"]),
        ),
        (
            "it cross join r where it.elb_status_code = 302 and r.id = 4",
            labels(&["four"]),
        ),
        (
            "r left join it on it.sent_bytes = r.id and it.elb_status_code = 200 where it.sent_bytes is null",
            labels(&["four", "six"]),
        ),
        (
            "it right join r on it.sent_bytes = r.id and it.elb_status_code <> 200 where it.sent_bytes is null",
            labels(&["one"]),
        ),
        (
            "r join (select elb_status_code as code, sent_bytes as id from it) as d on d.id = r.id and d.code = 502",
            labels(&["six"]),
        ),
        (
            "r, it as x join it as y on x.sent_bytes = y.sent_bytes and y.elb_status_code = 404 where x.sent_bytes = r.id",
            labels(&["four"]),
        ),
    ] {
        logs.check(
            &format!("select r.label as label from {from} order by label"),
            &expected,
        );
    }
}

/// Where a name can also be a column of numbers, those compare as they did.
#[test]
fn a_column_of_numbers_with_the_name_of_a_status_code_compares_as_before() {
    let logs = Logs::new();
    let ids = |ids: &[i64]| Value::Array(ids.iter().map(|id| json!({"id": id})).collect());
    for (condition, expected) in [
        ("elb_status_code = 200", ids(&[1])),
        ("elb_status_code <> 200", ids(&[4, 6])),
        ("elb_status_code between 400 and 499", ids(&[4])),
        ("codes.elb_status_code = 404", ids(&[4])),
    ] {
        logs.check(
            &format!(
                "select codes.id as id from it join codes on it.sent_bytes = codes.id where {condition} order by id"
            ),
            &expected,
        );
    }
    logs.check(
        "select elbname, count(*) as elb_status_code from it group by elbname having elb_status_code = 4",
        &json!([{"elbname": "lb0", "elb_status_code": 4}]),
    );
    // Text and numbers of a log without a schema are different values, as PartiQL has it.
    logs.check("select id from text where s = 200", &ids(&[2]));
    logs.check(
        "select t.id as id from it join text as t on it.sent_bytes = t.id where t.s = 200",
        &ids(&[2]),
    );
}

#[test]
fn a_comparison_with_text_has_the_plan_of_before() {
    let explain = |condition: &str| {
        let output = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args(["explain", "--table"])
            .arg(format!("it:elb={}", Path::new("data/AWSELB.log").display()))
            .arg(format!("select sent_bytes from it where {condition}"))
            .output()
            .unwrap();
        assert!(output.status.success());
        String::from_utf8(output.stdout).unwrap()
    };
    assert!(explain("elb_status_code = '200'").contains("Filter(elb_status_code = \"200\")"));
    assert!(explain("elb_status_code >= '500'").contains("Filter(elb_status_code >= \"500\")"));
    let number = explain("elb_status_code = 200");
    assert!(
        number.contains("NULLIF(elb_status_code, \"-\") IN (200, \"200\")"),
        "{number}"
    );
}
