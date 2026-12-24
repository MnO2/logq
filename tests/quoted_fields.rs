//! A log writes what a client sent between quotes, and does not escape the quotes in it (AWS says so
//! for the request, the referer and the user agent of S3). Such a field must not move the ones after
//! it. Every query runs on the row reader, on one thread and in parallel.

use serde_json::{Value, json};
use std::io::Write;
use std::process::{Command, Output, Stdio};
use tempfile::tempdir;

/// Requests, referers and user agents, each as it stands between the quotes of a line.
const TEXTS: [&str; 14] = [
    "curl/8",
    "-",
    "",
    r#"Moz "Foo" x"#,
    r#""Foo""#,
    r#"""#,
    r#"a ""#,
    r#"" a"#,
    r#"GET /b/a?q="x" HTTP/1.1"#,
    r#"http://e.com/?a="b""#,
    r#"a \"quoted\" agent"#,
    // As many words as there are fields behind it.
    r#"M "F" 1 2 3 4 5 6 7 8 9 10 11 12 13"#,
    r#"M "F" - - - - - - - - - "-" -"#,
    "it's [not] a 'field'",
];

fn run(format: &str, lines: &str, args: &[&str], sql: &str, threads: usize) -> Output {
    let dir = tempdir().unwrap();
    let path = dir.path().join("log");
    std::fs::write(&path, lines).unwrap();
    // Standard input if `threads` is 0, which is the row reader.
    let table = if threads == 0 {
        format!("it:{format}=stdin")
    } else {
        format!("it:{format}={}", path.display())
    };
    let mut child = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args(["query", "--output", "json", "--threads", &threads.max(1).to_string()])
        .args(args)
        .args(["--table", &table, sql])
        .env("LOGQ_PARALLEL_SCAN_MIN_BYTES", "1")
        .env("LOGQ_STDIN_ROW_READER", "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let input = if threads == 0 { lines.to_string() } else { String::new() };
    // In a thread, because the query can fill its output before it has read everything.
    let writer = std::thread::spawn(move || stdin.write_all(input.as_bytes()));
    let output = child.wait_with_output().unwrap();
    // A query that fails closes the pipe early.
    let _ = writer.join().unwrap();
    output
}

/// `sql` returns `expected` and says nothing, neither an error nor that it skipped a line.
fn check(format: &str, lines: &str, sql: &str, expected: &Value) {
    for threads in [0, 1, 4] {
        for args in [&[][..], &["--on-error", "skip"]] {
            let output = run(format, lines, args, sql, threads);
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(output.status.success(), "`{sql}` ({threads} threads): {stderr}");
            assert_eq!(stderr, "", "`{sql}` ({threads} threads)");
            let rows: Value = serde_json::from_slice(&output.stdout).unwrap();
            assert_eq!(rows, *expected, "`{sql}` ({threads} threads)");
        }
    }
}

fn s3_line(key: &str, request: &str, referer: &str, agent: &str) -> String {
    format!(
        "owner bucket [06/Feb/2026:00:00:38 +0000] 192.0.2.3 req id REST.GET.OBJECT {key} \"{request}\" 200 - 113 500 7 3 \"{referer}\" \"{agent}\" ver host= SigV4 cipher AuthHeader b.s3.amazonaws.com TLSv1.2 - -\n"
    )
}

#[test]
fn quotes_in_a_request_a_referer_or_an_agent_of_s3() {
    let sql = "select key, request_uri as uri, http_status as st, bytes_sent as b, refererr as ref, user_agent as ua,
                      version_id as v, tls_version as tls from it";
    let row = |uri: &str, referer: &str, agent: &str| json!({"key": "k", "uri": uri, "st": 200, "b": 113, "ref": referer, "ua": agent, "v": "ver", "tls": "TLSv1.2"});
    let (mut lines, mut rows) = (String::new(), Vec::new());
    for text in TEXTS {
        for (uri, referer, agent) in [
            (text, "-", "curl"),
            ("GET / HTTP/1.1", text, "curl"),
            ("-", "http://r/", text),
        ] {
            lines += &s3_line("k", uri, referer, agent);
            rows.push(row(uri, referer, agent));
        }
    }
    check("s3", &lines, sql, &Value::Array(rows));
}

#[test]
fn quotes_in_two_fields_do_not_move_the_others() {
    let sql = "select http_status, total_time, version_id, tls_version, count(*) as n from it
               group by http_status, total_time, version_id, tls_version";
    let mut lines = String::new();
    for referer in TEXTS {
        for agent in TEXTS {
            lines += &s3_line("k", "GET /?q=\"a b\" HTTP/1.1", referer, agent);
        }
    }
    let n = TEXTS.len() * TEXTS.len();
    let expected =
        json!([{"http_status": 200, "total_time": 7, "version_id": "ver", "tls_version": "TLSv1.2", "n": n}]);
    check("s3", &lines, sql, &expected);
}

#[test]
fn quotes_in_a_request_or_an_agent_of_a_load_balancer() {
    let elb = |request: &str, agent: &str| {
        format!("2026-06-07T18:45:33Z lb 1.1.1.1:1 - -1 -1 -1 400 - 0 7 \"{request}\" \"{agent}\" cipher TLSv1.2\n")
    };
    let alb = |request: &str, agent: &str| {
        format!(
            "http 2026-07-02T22:23:00Z app/lb/1 1.1.1.1:1 - -1 -1 -1 400 - 0 7 \"{request}\" \"{agent}\" cipher TLSv1.2 arn \"Root=1\" \"e.com\" \"-\" 0 2026-07-02T22:22:48Z \"forward\" \"-\" \"-\"\n"
        )
    };
    let (mut elb_lines, mut alb_lines) = (String::new(), String::new());
    let (mut elb_rows, mut alb_rows) = (Vec::new(), Vec::new());
    for text in TEXTS {
        for (request, agent) in [("GET http://e.com/ HTTP/1.1", text), (text, "curl")] {
            // `-` is no request.
            let shown = if request == "-" { Value::Null } else { json!(request) };
            elb_lines += &elb(request, agent);
            elb_rows.push(json!({"r": shown, "ua": agent, "c": "cipher", "p": "TLSv1.2"}));
            alb_lines += &alb(request, agent);
            alb_rows.push(
                json!({"r": shown, "ua": agent, "c": "cipher", "p": "TLSv1.2", "t": "Root=1", "d": "e.com", "a": "forward"}),
            );
        }
    }
    let columns = "request as r, user_agent as ua, ssl_cipher as c, ssl_protocol as p";
    check(
        "elb",
        &elb_lines,
        &format!("select {columns} from it"),
        &Value::Array(elb_rows),
    );
    let sql = format!("select {columns}, trace_id as t, domain_name as d, action_executed as a from it");
    check("alb", &alb_lines, &sql, &Value::Array(alb_rows));
}

/// 16 lines of the sample have an agent like `Optional(\"Mozilla/5.0 ...\") (...)`.
#[test]
fn agents_with_quotes_in_the_sample_of_a_load_balancer() {
    let lines = std::fs::read_to_string("data/AWSELB.log").unwrap();
    let sql = "select count(*) as n, count(distinct ssl_cipher) as ciphers from it
               where user_agent like '%\"%' and target_group_arn like 'arn:%' and trace_id like 'Root=%'";
    check("elb", &lines, sql, &json!([{"n": 16, "ciphers": 1}]));
}

/// The name of an object is written without quotes, so nothing in it delimits it.
#[test]
fn a_key_that_looks_like_the_start_of_a_field() {
    let keys = [
        "'a.txt", "[a.txt", "\"a.txt", "a\"b.txt", "'a'", "[a]", "\"a\"", "[", "'", "\"",
    ];
    let lines: String = keys
        .iter()
        .map(|key| s3_line(key, "GET / HTTP/1.1", "-", "curl"))
        .collect();
    let row =
        |key: &&str| json!({"key": key, "request_uri": "GET / HTTP/1.1", "http_status": 200, "user_agent": "curl"});
    let expected = Value::Array(keys.iter().map(row).collect());
    check(
        "s3",
        &lines,
        "select key, request_uri, http_status, user_agent from it",
        &expected,
    );
}

/// AWS adds fields at the end of a line. They are not read, whatever they hold.
#[test]
fn fields_behind_the_known_ones() {
    let line = s3_line("k", "GET / HTTP/1.1", "-", "Moz \"Foo\" x");
    let lines = format!("{line}{}", line.replace('\n', " region x \"a new one\" y \"-\"\n"));
    let row = json!({"user_agent": "Moz \"Foo\" x", "version_id": "ver", "tls_version": "TLSv1.2"});
    check(
        "s3",
        &lines,
        "select user_agent, version_id, tls_version from it",
        &json!([row, row]),
    );
}

/// A line that ends early has no value for the rest, as before.
#[test]
fn a_line_that_is_cut_off() {
    let whole = s3_line("k", "GET / HTTP/1.1", "-", "curl/8 x");
    let cut = |at: &str| format!("{}\n", &whole[..whole.find(at).unwrap()]);
    let lines = cut(" x\"") + &cut(" 200") + &cut(" SigV4");
    let expected = json!([
        {"request_uri": "GET / HTTP/1.1", "http_status": 200, "user_agent": "curl/8", "version_id": null, "host_id": null},
        {"request_uri": "GET / HTTP/1.1", "http_status": null, "user_agent": null, "version_id": null, "host_id": null},
        {"request_uri": "GET / HTTP/1.1", "http_status": 200, "user_agent": "curl/8 x", "version_id": "ver", "host_id": "host="},
    ]);
    check(
        "s3",
        &lines,
        "select request_uri, http_status, user_agent, version_id, host_id from it",
        &expected,
    );
}

/// AWS has added fields to both formats over the years. They are `NULL` in the lines from before.
#[test]
fn the_newest_fields_of_a_load_balancer_and_of_s3() {
    let first = "h2 2026-07-02T22:23:00Z app/lb/1 1.1.1.1:1 10.0.0.1:80 0 0 0 200 200 0 7 \"GET https://e.com/ HTTP/2.0\" \"a \"b\" c\" cipher TLSv1.2 arn \"Root=1\" \"e.com\" \"-\" 0 2026-07-02T22:22:48Z \"forward\" \"-\" \"-\"";
    let lists = "\"10.0.0.1:80 10.0.0.2:80\" \"200 502\" \"Ambiguous\" \"UndefinedContentLengthSemantics\"";
    let transforms = "TID_1 \"m.e.com\" \"/x?q=\"a b\"\" \"TransformSuccess\"";
    let lines = format!(
        "{first}\n{first} {lists}\n{first} {lists} {transforms}\n{first} {lists} {transforms} 10.0.0.9 0x8 -\n"
    );
    let sql = "select user_agent as ua, error_reason as er, target_port_list as tp, target_status_code_list as ts, classification as c,
                      classification_reason as cr, conn_trace_id as id, transformed_host as th, transformed_uri as tu,
                      request_transform_status as st, ip_address as ip, target_error_code as te, elb_error_code as ee from it";
    let mut row = json!({"ua": "a \"b\" c", "er": "-", "tp": null, "ts": null, "c": null, "cr": null, "id": null, "th": null,
                         "tu": null, "st": null, "ip": null, "te": null, "ee": null});
    let mut rows = vec![row.clone()];
    for values in [
        json!({"tp": "10.0.0.1:80 10.0.0.2:80", "ts": "200 502", "c": "Ambiguous", "cr": "UndefinedContentLengthSemantics"}),
        json!({"id": "TID_1", "th": "m.e.com", "tu": "/x?q=\"a b\"", "st": "TransformSuccess"}),
        json!({"ip": "10.0.0.9", "te": "0x8", "ee": "-"}),
    ] {
        row.as_object_mut().unwrap().extend(values.as_object().unwrap().clone());
        rows.push(row.clone());
    }
    check("alb", &lines, sql, &Value::Array(rows));

    let line = s3_line("k", "GET / HTTP/1.1", "-", "a \"b\" c");
    let first = line.trim_end().trim_end_matches(" - -");
    let lines = format!("{first}\n{first} arn:ap Yes\n{first} - - us-east-1\n");
    let sql = "select user_agent as ua, tls_version as t, access_point_arn as ap, acl_required as acl, source_region as r from it";
    let row =
        |ap: Value, acl: Value, r: Value| json!({"ua": "a \"b\" c", "t": "TLSv1.2", "ap": ap, "acl": acl, "r": r});
    let expected = json!([
        row(Value::Null, Value::Null, Value::Null),
        row(json!("arn:ap"), json!("Yes"), Value::Null),
        row(json!("-"), json!("-"), json!("us-east-1")),
    ]);
    check("s3", &lines, sql, &expected);
}
