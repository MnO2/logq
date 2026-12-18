use flate2::Compression;
use flate2::write::GzEncoder;
use std::io::{Read, Write};
use std::process::{Command, Stdio};

fn write_gzip(path: &std::path::Path, contents: &[u8]) {
    let file = std::fs::File::create(path).unwrap();
    let mut encoder = GzEncoder::new(file, Compression::default());
    encoder.write_all(contents).unwrap();
    encoder.finish().unwrap();
}

fn run_query(query: &str, table: &str) -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args(["query", query, "--table", table, "--output", "json"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

#[test]
fn queries_a_gzipped_alb_file_end_to_end() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("access.renamed");
    write_gzip(&path, include_bytes!("../data/AWSALB.log"));

    let output = run_query("select count(*) as n from it", &format!("it:alb={}", path.display()));

    assert!(output.contains(r#""n":7"#), "unexpected output: {}", output);
}

#[test]
fn scans_a_sorted_glob_of_plain_and_gzipped_jsonl_files() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("a.jsonl"), b"{\"id\":1}\n").unwrap();
    write_gzip(&dir.path().join("b.jsonl.gz"), b"{\"id\":2}\n{\"id\":3}\n");

    let output = run_query("select id from it", &format!("it:jsonl={}/*", dir.path().display()));

    let one = output.find(r#""id":1"#).unwrap();
    let two = output.find(r#""id":2"#).unwrap();
    let three = output.find(r#""id":3"#).unwrap();
    assert!(one < two && two < three, "unexpected output: {}", output);
}

#[test]
fn scans_plain_and_gzipped_alb_shards_through_the_batch_pipeline() {
    let dir = tempfile::tempdir().unwrap();
    let contents = include_bytes!("../data/AWSALB.log");
    std::fs::write(dir.path().join("a.log"), contents).unwrap();
    write_gzip(&dir.path().join("b.log.gz"), contents);

    let output = run_query("select count(*) from it", &format!("it:alb={}/*", dir.path().display()));

    assert!(output.contains(":14"), "unexpected output: {}", output);
}

#[test]
fn empty_glob_error_names_the_pattern() {
    let dir = tempfile::tempdir().unwrap();
    let pattern = format!("{}/*.missing", dir.path().display());
    let output = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "select count(*) from it",
            "--table",
            &format!("it:jsonl={pattern}"),
        ])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert!(String::from_utf8_lossy(&output.stderr).contains(&format!("No files matched pattern: {pattern}")));
}

#[test]
fn stdin_input_remains_supported() {
    let mut child = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "select count(*) as n from it",
            "--table",
            "it:jsonl=stdin",
            "--output",
            "json",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(b"{\"id\":1}\n{\"id\":2}\n")
        .unwrap();
    let mut output = String::new();
    child.stdout.take().unwrap().read_to_string(&mut output).unwrap();
    assert!(child.wait().unwrap().success());
    assert!(output.contains(r#""n":2"#), "unexpected output: {}", output);
}

#[test]
fn jsonl_to_json_output_round_trips_nested_values_and_field_order() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("nested.jsonl");
    std::fs::write(
        &path,
        b"{\"first\":1,\"nested\":{\"answer\":42},\"items\":[true,null]}\n",
    )
    .unwrap();

    let output = run_query("select * from it", &format!("it:jsonl={}", path.display()));

    assert_eq!(
        output.trim(),
        r#"[{"first":1,"nested":{"answer":42},"items":[true,null]}]"#
    );
}

#[test]
fn json_output_uses_the_shortest_f64_representation() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("float.jsonl");
    std::fs::write(&path, b"{\"value\":1.2,\"precise\":1.2345678901234567}\n").unwrap();

    let output = run_query("select * from it", &format!("it:jsonl={}", path.display()));

    assert_eq!(output.trim(), r#"[{"value":1.2,"precise":1.2345678901234567}]"#);
}

#[test]
fn ndjson_output_writes_one_object_per_line() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rows.jsonl");
    std::fs::write(
        &path,
        b"{\"id\":1,\"nested\":{\"ok\":true}}\n{\"id\":2,\"nested\":null}\n",
    )
    .unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "select id, nested from it",
            "--table",
            &format!("it:jsonl={}", path.display()),
            "--output",
            "ndjson",
        ])
        .output()
        .unwrap();

    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        String::from_utf8(output.stdout).unwrap(),
        "{\"id\":1,\"nested\":{\"ok\":true}}\n{\"id\":2,\"nested\":null}\n"
    );
}

#[test]
fn queries_a_typed_user_defined_regex_format() {
    let dir = tempfile::tempdir().unwrap();
    let log_path = dir.path().join("access.log");
    let format_path = dir.path().join("access.toml");
    std::fs::write(&log_path, b"10.0.0.1 GET /ok 200 123\n10.0.0.2 POST /failed 503 42\n").unwrap();
    std::fs::write(
        &format_path,
        r#"
pattern = '^(?P<remote_addr>\S+) (?P<method>\S+) (?P<path>\S+) (?P<status>\d+) (?P<bytes>\d+)$'

[types]
status = "int"
bytes = "int"
"#,
    )
    .unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "select path, status, bytes from it where status >= 500",
            "--table",
            &format!("it:regex={}", log_path.display()),
            "--format-file",
            format_path.to_str().unwrap(),
            "--output",
            "json",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert_eq!(stdout.trim(), r#"[{"path":"/failed","status":503,"bytes":42}]"#);
}

#[test]
fn queries_builtin_common_and_combined_log_formats() {
    let dir = tempfile::tempdir().unwrap();
    let common_path = dir.path().join("common.log");
    let combined_path = dir.path().join("combined.log");
    std::fs::write(
        &common_path,
        b"127.0.0.1 - frank [10/Oct/2000:13:55:36 -0700] \"GET /apache.gif HTTP/1.0\" 200 2326\n",
    )
    .unwrap();
    std::fs::write(
        &combined_path,
        b"127.0.0.1 - frank [10/Oct/2000:13:55:36 -0700] \"GET /apache.gif HTTP/1.0\" 503 2326 \"https://example.com/\" \"Mozilla/5.0\"\n",
    )
    .unwrap();

    let common = run_query(
        "select path, status, body_bytes_sent from it",
        &format!("it:clf={}", common_path.display()),
    );
    assert_eq!(
        common.trim(),
        r#"[{"path":"/apache.gif","status":200,"body_bytes_sent":2326}]"#
    );

    let combined = run_query(
        "select status, referer, user_agent from it",
        &format!("it:combined={}", combined_path.display()),
    );
    assert_eq!(
        combined.trim(),
        r#"[{"status":503,"referer":"https://example.com/","user_agent":"Mozilla/5.0"}]"#
    );
}

#[test]
fn queries_zstd_inputs_single_multiframe_magic_mixed_globs_and_corrupt() {
    let dir = tempfile::tempdir().unwrap();
    let single_zst = dir.path().join("01.jsonl.zst");
    let multi_zstd = dir.path().join("02.jsonl.zstd");
    let magic_only = dir.path().join("03.jsonl");
    let plain_gz = dir.path().join("04.jsonl.gz");
    let corrupt_zst = dir.path().join("corrupt.jsonl.zst");

    let frame1 = zstd::stream::encode_all(
        &b"{\"id\":1,\"svc\":\"auth\",\"ms\":10}\n{\"id\":2,\"svc\":\"api\",\"ms\":20}\n"[..],
        3,
    )
    .unwrap();
    let frame2 = zstd::stream::encode_all(&b"{\"id\":3,\"svc\":\"auth\",\"ms\":30}\n"[..], 3).unwrap();
    let frame3 = zstd::stream::encode_all(&b"{\"id\":4,\"svc\":\"api\",\"ms\":40}\n"[..], 3).unwrap();

    std::fs::write(&single_zst, &frame1).unwrap();
    // Concatenated multi-frame .zstd file.
    let mut concat = Vec::new();
    concat.extend_from_slice(&frame2);
    concat.extend_from_slice(&frame3);
    std::fs::write(&multi_zstd, &concat).unwrap();
    // Zstd magic bytes with plain .jsonl extension.
    let magic_frame = zstd::stream::encode_all(&b"{\"id\":5,\"svc\":\"auth\",\"ms\":50}\n"[..], 3).unwrap();
    std::fs::write(&magic_only, &magic_frame).unwrap();
    // Mixed gzip file alongside zstd files.
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    std::io::Write::write_all(&mut gz, b"{\"id\":6,\"svc\":\"api\",\"ms\":60}\n").unwrap();
    std::fs::write(&plain_gz, gz.finish().unwrap()).unwrap();
    // Corrupted .zst file.
    std::fs::write(&corrupt_zst, b"not valid zstd bytes at all").unwrap();

    // 1. Single-frame .zst, multi-frame .zstd, magic-only .jsonl across 1 and 4 threads.
    for (path, expected) in [
        (&single_zst, r#"[{"id":1,"ms":10},{"id":2,"ms":20}]"#),
        (&multi_zstd, r#"[{"id":3,"ms":30},{"id":4,"ms":40}]"#),
        (&magic_only, r#"[{"id":5,"ms":50}]"#),
    ] {
        for threads in ["1", "4"] {
            let out = Command::new(env!("CARGO_BIN_EXE_logq"))
                .args([
                    "query",
                    "select id, ms from it",
                    "--table",
                    &format!("it:jsonl={}", path.display()),
                    "--threads",
                    threads,
                    "--output",
                    "json",
                ])
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "path={} threads={threads} stderr={}",
                path.display(),
                String::from_utf8_lossy(&out.stderr)
            );
            assert_eq!(String::from_utf8(out.stdout).unwrap().trim(), expected);
        }
    }

    // 2. Mixed .zst + .zstd + magic-only + .gz glob with GROUP BY across 1 and 4 threads.
    let glob_spec = format!("it:jsonl={}/0*.jsonl*", dir.path().display());
    for threads in ["1", "4"] {
        let out = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query",
                "select svc, count(*) as c, sum(ms) as total from it group by svc order by svc asc",
                "--table",
                &glob_spec,
                "--threads",
                threads,
                "--output",
                "json",
            ])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "mixed glob threads={threads} stderr={}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(
            String::from_utf8(out.stdout).unwrap().trim(),
            r#"[{"svc":"api","c":3,"total":120},{"svc":"auth","c":3,"total":90}]"#
        );
    }

    // 3. Single .zst GROUP BY parallel aggregation.
    let agg_out = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "select svc, sum(ms) as total from it group by svc order by svc asc",
            "--table",
            &format!("it:jsonl={}", multi_zstd.display()),
            "--threads",
            "4",
            "--output",
            "json",
        ])
        .output()
        .unwrap();
    assert!(
        agg_out.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&agg_out.stderr)
    );
    assert_eq!(
        String::from_utf8(agg_out.stdout).unwrap().trim(),
        r#"[{"svc":"api","total":40},{"svc":"auth","total":30}]"#
    );

    // 4. Corrupted .zst file returns a clean non-zero error.
    let bad = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "select id from it",
            "--table",
            &format!("it:jsonl={}", corrupt_zst.display()),
            "--output",
            "json",
        ])
        .output()
        .unwrap();
    assert!(!bad.status.success(), "corrupted .zst must fail cleanly");

    // 5. Fixed-format (.elb) compressed with .zst also works seamlessly.
    let elb_zst = dir.path().join("access.elb.zst");
    let elb_line = b"2019-06-07T18:45:33.559871Z elb-1 192.0.2.1:1234 10.0.0.1:80 0.001 0.002 0.003 200 200 0 512 \"GET https://example.com:443/ok HTTP/1.1\" \"curl/8.0\" ECDHE TLSv1.2\n";
    std::fs::write(&elb_zst, zstd::stream::encode_all(&elb_line[..], 3).unwrap()).unwrap();
    let elb_out = run_query(
        "select elbname, elb_status_code, sent_bytes from it",
        &format!("it:elb={}", elb_zst.display()),
    );
    assert_eq!(
        elb_out.trim(),
        r#"[{"elbname":"elb-1","elb_status_code":"200","sent_bytes":512}]"#
    );
}

#[test]
fn fixed_format_schema_validation_ignores_unrelated_registered_tables() {
    let dir = tempfile::tempdir().unwrap();
    let jsonl = dir.path().join("extra.jsonl");
    std::fs::write(&jsonl, "{\"id\":1,\"x\":2}\n").unwrap();
    let jsonl_arg = format!("b:jsonl={}", jsonl.display());
    let elb_arg = "it:elb=data/AWSELB.log";

    let run_multi = |tables: &[&str], sql: &str| {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
        cmd.args(["query", "--output", "json", "--threads", "1"]);
        for t in tables {
            cmd.args(["--table", t]);
        }
        cmd.arg(sql).output().unwrap()
    };

    // Unrelated JSONL table must not suppress ELB schema validation (including inside subqueries,
    // UNION branches, and ELB self-joins).
    for (tables, sql) in [
        (&[elb_arg][..], "SELECT count(*) FROM it WHERE sent_byte > 0"),
        (
            &[elb_arg, &jsonl_arg][..],
            "SELECT count(*) FROM it WHERE sent_byte > 0",
        ),
        (
            &[elb_arg, &jsonl_arg][..],
            "SELECT count(*) FROM b WHERE id IN (SELECT sent_byte FROM it)",
        ),
        (
            &[elb_arg, &jsonl_arg][..],
            "SELECT count(*) FROM it WHERE sent_byte IN (SELECT id FROM b)",
        ),
        (
            &[elb_arg, &jsonl_arg][..],
            "SELECT count(*) FROM it WHERE sent_byte > 0 UNION ALL SELECT count(*) FROM b",
        ),
        (
            &[elb_arg, &jsonl_arg][..],
            "SELECT count(*) FROM it a JOIN it c ON a.sent_bytes = c.sent_bytes WHERE sent_byte > 0",
        ),
    ] {
        let out = run_multi(tables, sql);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            !out.status.success() && stderr.contains("unknown column"),
            "expected unknown column for `{sql}` tables={tables:?}, stdout={}, stderr={stderr}",
            String::from_utf8_lossy(&out.stdout)
        );
    }

    // Valid subqueries and ELB-joined-with-JSONL queries referencing dynamic JSONL columns succeed.
    for sql in [
        "SELECT count(*) FROM it WHERE sent_bytes IN (SELECT id FROM b)",
        "SELECT count(*) FROM it a JOIN b ON a.sent_bytes = b.id WHERE x > 0",
    ] {
        let out = run_multi(&[elb_arg, &jsonl_arg], sql);
        assert!(
            out.status.success(),
            "expected success for `{sql}`: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
}
