//! A URL or an IP address in a log is what a client sent, and can be anything. One that logq cannot
//! read must not end the query: the functions over it are `NULL`, and a request line stays as it is.
//! Every query runs on the row reader, on one thread and in parallel.

use serde_json::{Value, json};
use std::io::Write;
use std::process::{Command, Output, Stdio};
use tempfile::{TempDir, tempdir};

/// `request` of each line. `sent_bytes` is its number, from 1.
const REQUESTS: [&str; 8] = [
    "GET https://e.com:443/a?k=v HTTP/1.1",
    // What a load balancer writes for a request that it could not read.
    "- http://e.com:80- ",
    r"\x16\x03\x01\x02",
    "",
    "GET http://e.com:99999/a HTTP/1.1",
    "GET http://e.com/b",
    "- - -",
    "GET /b/c HTTP/1.1",
];

/// `u` and `ip` of each line. `id` is its number, from 1.
const TEXTS: [(&str, &str); 9] = [
    ("https://a.com:8443/x/y?k=v#f", "10.0.0.1"),
    ("-", "-"),
    ("", ""),
    ("*", "unknown"),
    ("a.com/x", "1.2.3"),
    ("http://[::1", "300.1.1.1"),
    ("http://a.com:99999/", "10.0.0.1, 8.8.8.8"),
    ("/x/y?k=v#f", "8.8.8.8:80"),
    ("GET /x/y?k=v#f HTTP/1.1", "[::1]:443"),
];

fn elb_lines() -> String {
    let line = |(index, request): (usize, &&str)| {
        format!(
            "2019-06-07T18:45:33Z lb 1.1.1.1:1 - -1 -1 -1 400 - 0 {} \"{request}\" \"-\" - -\n",
            index + 1
        )
    };
    REQUESTS.iter().enumerate().map(line).collect()
}

fn alb_lines() -> String {
    let line = |(index, request): (usize, &&str)| {
        format!(
            "http 2018-07-02T22:23:00Z app/lb/1 1.1.1.1:1 - -1 -1 -1 400 - 0 {} \"{request}\" \"-\" - - - \"-\" \"-\" \"-\" - 2018-07-02T22:22:48Z \"-\" \"-\" \"-\"\n",
            index + 1
        )
    };
    REQUESTS.iter().enumerate().map(line).collect()
}

fn text_lines() -> String {
    let line = |(index, (u, ip)): (usize, &(&str, &str))| format!("{}\n", json!({"id": index + 1, "u": u, "ip": ip}));
    TEXTS.iter().enumerate().map(line).collect()
}

fn s3_lines() -> String {
    ["GET /bucket/key?versioning HTTP/1.1", "-"]
        .iter()
        .map(|request| {
            let status = "200 - 113 - 7 - \"-\" \"agent\" - host SigV2 cipher AuthHeader b.s3.amazonaws.com TLSV1.1";
            format!("owner bucket [06/Feb/2019:00:00:38 +0000] - req id REST.GET.OBJECT - \"{request}\" {status}\n")
        })
        .collect()
}

struct Logs {
    dir: TempDir,
}

impl Logs {
    fn new() -> Self {
        let dir = tempdir().unwrap();
        for (name, text) in [
            ("elb", elb_lines()),
            ("alb", alb_lines()),
            ("jsonl", text_lines()),
            ("s3", s3_lines()),
        ] {
            std::fs::write(dir.path().join(name), text).unwrap();
        }
        Logs { dir }
    }

    /// `it` is standard input if `threads` is 0, which is the row reader.
    fn run(&self, format: &str, args: &[&str], sql: &str, threads: usize) -> Output {
        let path = self.dir.path().join(format);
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
        // In a thread, because the query can fill its output before it has read everything.
        let mut stdin = child.stdin.take().unwrap();
        let writer = (threads == 0).then(|| {
            let input = std::fs::read(&path).unwrap();
            std::thread::spawn(move || stdin.write_all(&input))
        });
        let output = child.wait_with_output().unwrap();
        // A query that fails closes the pipe early.
        let _ = writer.map(|writer| writer.join().unwrap());
        output
    }

    fn check_with(&self, format: &str, args: &[&str], sql: &str, expected: &Value) {
        for threads in [0, 1, 4] {
            let output = self.run(format, args, sql, threads);
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(output.status.success(), "`{sql}` ({threads} threads): {stderr}");
            assert_eq!(stderr, "", "`{sql}` ({threads} threads)");
            let rows: Value = serde_json::from_slice(&output.stdout).unwrap();
            assert_eq!(rows, *expected, "`{sql}` ({threads} threads)");
        }
    }

    fn check(&self, format: &str, sql: &str, expected: &Value) {
        self.check_with(format, &[], sql, expected);
    }

    /// The values of `expr` in the lines of the log, in their order.
    fn check_column(&self, format: &str, expr: &str, expected: &[Value]) {
        let rows: Vec<Value> = expected.iter().map(|value| json!({"v": value})).collect();
        self.check(format, &format!("select {expr} as v from it"), &json!(rows));
    }
}

#[test]
fn a_url_that_cannot_be_read_is_null() {
    let logs = Logs::new();
    let null = Value::Null;
    // The first line, the relative URL, and the request line. The others are no URLs.
    for (expr, first, relative, request) in [
        ("url_host(u)", json!("a.com"), null.clone(), null.clone()),
        ("url_port(u)", json!(8443), null.clone(), null.clone()),
        ("url_path(u)", json!("/x/y"), json!("/x/y"), json!("/x/y")),
        ("url_query(u)", json!("k=v"), json!("k=v"), json!("k=v")),
        ("url_fragment(u)", json!("f"), json!("f"), json!("f")),
        ("url_path_segments(u, 1)", json!("y"), json!("y"), json!("y")),
        (
            "url_path_bucket(u, 1, 'z')",
            json!("/x/z"),
            json!("/x/z"),
            json!("/x/z"),
        ),
        ("url_extract_parameter(u, 'k')", json!("v"), json!("v"), json!("v")),
    ] {
        let mut expected = vec![null.clone(); TEXTS.len()];
        expected[0] = first;
        expected[7] = relative;
        expected[8] = request;
        logs.check_column("jsonl", expr, &expected);
    }
}

#[test]
fn an_address_that_cannot_be_read_is_null() {
    let logs = Logs::new();
    let null = Value::Null;
    let of_addresses = |first: Value, eighth: Value, ninth: Value| {
        let mut expected = vec![null.clone(); TEXTS.len()];
        expected[0] = first;
        expected[7] = eighth;
        expected[8] = ninth;
        expected
    };
    logs.check_column(
        "jsonl",
        "is_private_ip(ip)",
        &of_addresses(json!(true), json!(false), json!(true)),
    );
    logs.check_column(
        "jsonl",
        "cidr_match(ip, '10.0.0.0/8')",
        &of_addresses(json!(true), json!(false), json!(false)),
    );
    // Any text without a colon can be the name of a host.
    logs.check(
        "jsonl",
        "select host_name(ip) as h, host_port(ip) as p from it where id in (3, 4, 8, 9)",
        &json!([
            {"h": null, "p": null},
            {"h": "unknown", "p": null},
            {"h": "8.8.8.8", "p": 80},
            {"h": "::1", "p": 443},
        ]),
    );
}

#[test]
fn a_condition_over_a_bad_address_is_unknown() {
    let logs = Logs::new();
    let ids = |ids: &[i64]| json!(ids.iter().map(|id| json!({"id": id})).collect::<Vec<_>>());
    for (condition, expected) in [
        ("is_private_ip(ip)", &[1, 9][..]),
        ("not is_private_ip(ip)", &[8]),
        ("is_private_ip(ip) is null", &[2, 3, 4, 5, 6, 7]),
        ("cidr_match(ip, '8.0.0.0/8') or id = 2", &[2, 8]),
        ("url_host(u) = 'a.com'", &[1]),
        ("coalesce(url_path(u), 'none') = 'none' and id < 4", &[2, 3]),
    ] {
        logs.check("jsonl", &format!("select id from it where {condition}"), &ids(expected));
    }
    logs.check(
        "jsonl",
        "select is_private_ip(ip) as p, count(*) as n from it group by is_private_ip(ip) order by n",
        &json!([{"p": false, "n": 1}, {"p": true, "n": 2}, {"p": null, "n": 6}]),
    );
}

/// These are mistakes of the query, or a value of another type. `NULL` would hide them.
#[test]
fn a_wrong_argument_is_still_an_error() {
    let logs = Logs::new();
    for expr in [
        "cidr_match(ip, '10.0.0.0/33')",
        "cidr_match(ip, '10.0.0.0')",
        "is_private_ip(id)",
        "url_host(id)",
        "host_name(id)",
        "url_path_segments(u, 'x')",
        "url_path_bucket(u, 1, 2)",
        "url_extract_parameter(u, 1)",
    ] {
        // The second line has no URL and no address, and still has to report it.
        for line in [1, 2] {
            let sql = format!("select {expr} as v from it where id = {line}");
            for threads in [0, 1, 4] {
                let output = logs.run("jsonl", &[], &sql, threads);
                let stderr = String::from_utf8_lossy(&output.stderr);
                assert!(!output.status.success(), "`{sql}` ({threads} threads)");
                assert!(
                    stderr.contains("Invalid Arguments"),
                    "`{sql}` ({threads} threads): {stderr}"
                );
            }
        }
    }
}

/// `-` for a listener without requests is `NULL`, as it was.
fn requests() -> Vec<Value> {
    let value = |request: &&str| {
        if *request == "- - -" {
            Value::Null
        } else {
            json!(request)
        }
    };
    REQUESTS.iter().map(value).collect()
}

#[test]
fn a_request_that_is_no_request_line_is_kept() {
    let logs = Logs::new();
    for format in ["elb", "alb"] {
        logs.check_column(format, "request", &requests());
        logs.check_column(format, "cast(request as varchar)", &requests());
        let null = Value::Null;
        logs.check_column(
            format,
            "url_path(request)",
            &[
                json!("/a"),
                null.clone(),
                null.clone(),
                null.clone(),
                null.clone(),
                null.clone(),
                null.clone(),
                json!("/b/c"),
            ],
        );
        // It is a line of the log like any other, so there is nothing to skip.
        let rows = requests()
            .iter()
            .map(|request| json!({"v": request}))
            .collect::<Vec<_>>();
        logs.check_with(
            format,
            &["--on-error", "skip"],
            "select request as v from it",
            &json!(rows),
        );
        logs.check(
            format,
            "select count(*) as n, count(request) as r, count(url_host(request)) as h from it",
            &json!([{"n": 8, "r": 7, "h": 1}]),
        );
    }
}

#[test]
fn a_kept_request_is_the_same_value_in_every_operator() {
    let logs = Logs::new();
    let mut sorted: Vec<&str> = REQUESTS.iter().copied().filter(|request| *request != "- - -").collect();
    sorted.sort_unstable();
    let rows = json!(sorted.iter().map(|request| json!({"r": request})).collect::<Vec<_>>());
    let twice = json!(
        sorted
            .iter()
            .map(|request| json!({"r": request, "n": 2}))
            .collect::<Vec<_>>()
    );
    let both = "(select request, sent_bytes from it union all select request, sent_bytes from it) as t";
    for (sql, expected) in [
        (
            "select request as r from it where request is not null order by request".to_string(),
            &rows,
        ),
        (
            "select distinct request as r from it where request is not null order by r".to_string(),
            &rows,
        ),
        (
            format!(
                "select t.request as r, count(*) as n from {both} where t.request is not null group by t.request order by r"
            ),
            &twice,
        ),
        (
            "select a.request as r from it as a join it as b on a.request = b.request order by r".to_string(),
            &rows,
        ),
    ] {
        logs.check("elb", &sql, expected);
    }
    logs.check(
        "elb",
        "select min(request) as lo, max(request) as hi from it",
        &json!([{"lo": sorted[0], "hi": sorted[sorted.len() - 1]}]),
    );
}

/// 1 MB of requests does not fit into the budget, so they go through temporary files.
#[test]
fn a_kept_request_comes_back_from_a_temporary_file() {
    let logs = Logs::new();
    let request = |line: usize| {
        let filler = "x".repeat(line % 60);
        match line % 3 {
            0 => format!(r"\x16\x03 {line} {filler}"),
            1 => format!("- http://e.com:80/{line}{filler}- "),
            _ => format!("GET http://e.com/{line}{filler} HTTP/1.1"),
        }
    };
    let mut requests: Vec<String> = (0..12_000).map(request).collect();
    let lines: String = requests
        .iter()
        .map(|request| format!("2019-06-07T18:45:33Z lb 1.1.1.1:1 - -1 -1 -1 400 - 0 1 \"{request}\" \"-\" - -\n"))
        .collect();
    std::fs::write(logs.dir.path().join("elb"), lines).unwrap();
    requests.sort_unstable();
    let rows = json!(requests.iter().map(|request| json!({"r": request})).collect::<Vec<_>>());
    for sql in [
        "select request as r from it order by request",
        "select distinct request as r from it order by r",
        "select request as r from it group by request order by r",
    ] {
        logs.check_with("elb", &["--max-memory", "256KiB"], sql, &rows);
    }
}

/// The request of an S3 log is text. It is read like the `request` of a load balancer.
#[test]
fn the_url_of_a_request_line_that_is_text() {
    let logs = Logs::new();
    logs.check(
        "s3",
        "select url_path(request_uri) as p, url_query(request_uri) as q, is_private_ip(remote_ip) as i from it",
        &json!([{"p": "/bucket/key", "q": "versioning", "i": null}, {"p": null, "q": null, "i": null}]),
    );
}

/// A line whose other fields do not hold what they should is still malformed.
#[test]
fn a_malformed_line_is_still_an_error() {
    let logs = Logs::new();
    let text = elb_lines().replacen(" 1.1.1.1:1 ", " 1.1.1.1 ", 1);
    std::fs::write(logs.dir.path().join("elb"), text).unwrap();
    for threads in [0, 1, 4] {
        let output = logs.run("elb", &[], "select client_and_port from it", threads);
        assert!(!output.status.success());
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(":1: invalid host field"), "{threads} threads: {stderr}");
        let output = logs.run(
            "elb",
            &["--on-error", "skip"],
            "select client_and_port from it",
            threads,
        );
        let rows: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(rows.as_array().unwrap().len(), REQUESTS.len() - 1);
    }
}
