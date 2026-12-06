use flate2::Compression;
use flate2::write::GzEncoder;
use std::io::{Read, Write};
use std::path::Path;
use std::process::{Command, Stdio};

fn write_gzip(path: &Path, contents: &[u8]) {
    let file = std::fs::File::create(path).unwrap();
    let mut encoder = GzEncoder::new(file, Compression::default());
    encoder.write_all(contents).unwrap();
    encoder.finish().unwrap();
}

fn write_zstd(path: &Path, contents: &[u8]) {
    let file = std::fs::File::create(path).unwrap();
    let mut encoder = zstd::stream::write::Encoder::new(file, 1).unwrap();
    encoder.write_all(contents).unwrap();
    encoder.finish().unwrap();
}

fn run_query(query: &str, tables: &[&str], extra_args: &[&str]) -> String {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
    cmd.args(["query", query, "--output", "ndjson"]);
    for table in tables {
        cmd.args(["--table", table]);
    }
    cmd.args(extra_args);
    let output = cmd.output().unwrap();
    assert!(
        output.status.success(),
        "query failed: {query}\nstderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

fn run_query_stdin(query: &str, format: &str, input: &[u8]) -> String {
    let mut child = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            query,
            "--table",
            &format!("it:{format}=stdin"),
            "--output",
            "ndjson",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(input).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "stdin query failed: {query}\nstderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

#[test]
fn csv_row_batch_and_parallel_shards_match_byte_for_byte() {
    let dir = tempfile::tempdir().unwrap();
    let header = "\u{feff}id,region,amount,active,zip,note\r\n";
    let shard_a = "\
1,\"us-east,1\",100,true,02139,\"hello\nworld\"\r\n\
2,eu-west,25.5,false,007,\"quoted \"\"quote\"\"\"\r\n\
3,us-east,,true,94107,\"\"\r\n\
4,ap-south,-5,false,10001\n";
    let shard_b = "\
5,eu-west,74.5,true,90210,plain\n\
6,us-east,10,false,007,\"123\"\n\
7,ap-south,15,true,98101,ok\n";

    let single_path = dir.path().join("all.csv");
    let full_bytes = format!("{header}{shard_a}{shard_b}");
    std::fs::write(&single_path, &full_bytes).unwrap();

    let shard_dir = dir.path().join("shards");
    std::fs::create_dir(&shard_dir).unwrap();
    std::fs::write(shard_dir.join("01.csv"), format!("{header}{shard_a}")).unwrap();
    write_gzip(
        &shard_dir.join("02.csv.gz"),
        format!("id,region,amount,active,zip,note\n{shard_b}").as_bytes(),
    );

    let queries = [
        "SELECT id, region, amount, active, zip, note FROM it",
        "SELECT id, amount, nonexistent FROM it WHERE active = true ORDER BY id DESC",
        "SELECT region, COUNT(*) AS n, SUM(amount) AS total FROM it GROUP BY region ORDER BY region ASC",
        "SELECT DISTINCT region FROM it ORDER BY region ASC",
        "SELECT COUNT(*) AS total_rows FROM it",
        "SELECT id, note FROM it WHERE amount IS NULL",
        "SELECT id, note FROM it WHERE note = ''",
        "SELECT id, zip FROM it WHERE zip = '007' ORDER BY id ASC",
        "SELECT id, amount FROM it ORDER BY id ASC LIMIT 3 OFFSET 2",
    ];

    for query in queries {
        let oracle = run_query_stdin(query, "csv", full_bytes.as_bytes());
        let batch_1t = run_query(
            query,
            &[&format!("it:csv={}", single_path.display())],
            &["--threads", "1"],
        );
        let batch_4t = run_query(
            query,
            &[&format!("it:csv={}", single_path.display())],
            &["--threads", "4"],
        );
        let shards_4t = run_query(
            query,
            &[&format!("it:csv={}/*", shard_dir.display())],
            &["--threads", "4"],
        );
        assert_eq!(batch_1t, oracle, "1-thread mismatch on `{query}`");
        assert_eq!(batch_4t, oracle, "4-thread single-file mismatch on `{query}`");
        assert_eq!(shards_4t, oracle, "4-thread shards mismatch on `{query}`");
    }

    // `SELECT *` runs via the row reader and matches stdin identically.
    let star_oracle = run_query_stdin("SELECT * FROM it", "csv", full_bytes.as_bytes());
    let star_file = run_query(
        "SELECT * FROM it",
        &[&format!("it:csv={}", single_path.display())],
        &["--threads", "4"],
    );
    assert_eq!(star_file, star_oracle);
}

#[test]
fn csv_explain_uses_batch_pipeline_for_projected_queries() {
    let dir = tempfile::tempdir().unwrap();
    let csv_path = dir.path().join("data.csv");
    let tsv_path = dir.path().join("data.tsv");
    std::fs::write(&csv_path, "a,b\n1,2\n").unwrap();
    std::fs::write(&tsv_path, "a\tb\n1\t2\n").unwrap();

    for (fmt, path) in [("csv", &csv_path), ("tsv", &tsv_path)] {
        let output = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "explain",
                "SELECT a, COUNT(*) AS n FROM it GROUP BY a",
                "--table",
                &format!("it:{fmt}={}", path.display()),
            ])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "stderr: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stdout = String::from_utf8(output.stdout).unwrap();
        assert!(
            stdout.contains("Execution pipeline: batch"),
            "expected batch pipeline for {fmt}, got:\n{stdout}"
        );
    }
}

#[test]
fn tsv_and_compressed_csv_zst_gz_shards_with_reordered_headers() {
    let dir = tempfile::tempdir().unwrap();
    // Different header orders and an optional column absent in shard 1.
    let s1 = "id\tregion\tval\n1\tus\t10\n2\teu\t20\n";
    let s2 = "val\textra\tid\tregion\n30\tfoo\t3\tus\n40\tbar\t4\tap\n";
    std::fs::write(dir.path().join("a.tsv"), s1).unwrap();
    write_zstd(&dir.path().join("b.tsv.zst"), s2.as_bytes());

    let out_1t = run_query(
        "SELECT region, COUNT(*) AS c, SUM(val) AS s FROM it GROUP BY region ORDER BY region ASC",
        &[&format!("it:tsv={}/*", dir.path().display())],
        &["--threads", "1"],
    );
    let out_4t = run_query(
        "SELECT region, COUNT(*) AS c, SUM(val) AS s FROM it GROUP BY region ORDER BY region ASC",
        &[&format!("it:tsv={}/*", dir.path().display())],
        &["--threads", "4"],
    );
    assert_eq!(out_1t, out_4t);
    assert_eq!(
        out_4t,
        "{\"region\":\"ap\",\"c\":1,\"s\":40}\n\
         {\"region\":\"eu\",\"c\":1,\"s\":20}\n\
         {\"region\":\"us\",\"c\":2,\"s\":40}\n"
    );

    // Optional column `extra` is MISSING in shard 1 and present in shard 2.
    let missing_rows = run_query(
        "SELECT id FROM it WHERE extra IS MISSING ORDER BY id ASC",
        &[&format!("it:tsv={}/*", dir.path().display())],
        &["--threads", "4"],
    );
    assert_eq!(missing_rows, "{\"id\":1}\n{\"id\":2}\n");
    let present_rows = run_query(
        "SELECT id, extra FROM it WHERE extra IS NOT MISSING ORDER BY id ASC",
        &[&format!("it:tsv={}/*", dir.path().display())],
        &["--threads", "4"],
    );
    assert_eq!(
        present_rows,
        "{\"id\":3,\"extra\":\"foo\"}\n{\"id\":4,\"extra\":\"bar\"}\n"
    );
}

#[test]
fn cross_format_join_csv_with_jsonl_and_tsv() {
    let dir = tempfile::tempdir().unwrap();
    let users_csv = dir.path().join("users.csv");
    let events_jsonl = dir.path().join("events.jsonl");
    let regions_tsv = dir.path().join("regions.tsv.zst");

    std::fs::write(
        &users_csv,
        "uid,name,region_id\n1,\"Alice\",10\n2,\"Bob\",20\n3,\"Cara\",10\n",
    )
    .unwrap();
    std::fs::write(
        &events_jsonl,
        "{\"uid\":2,\"bytes\":500}\n{\"uid\":1,\"bytes\":120}\n{\"uid\":1,\"bytes\":80}\n",
    )
    .unwrap();
    write_zstd(&regions_tsv, b"rid\tlabel\n10\tNorth\n20\tSouth\n");

    let query = "SELECT u.name AS name, r.label AS region, SUM(e.bytes) AS total \
                 FROM users AS u \
                 JOIN events AS e ON u.uid = e.uid \
                 JOIN regions AS r ON u.region_id = r.rid \
                 GROUP BY u.name, r.label \
                 ORDER BY u.name ASC";

    let tables = [
        format!("users:csv={}", users_csv.display()),
        format!("events:jsonl={}", events_jsonl.display()),
        format!("regions:tsv={}", regions_tsv.display()),
    ];
    let table_refs: Vec<&str> = tables.iter().map(String::as_str).collect();
    let out_1t = run_query(query, &table_refs, &["--threads", "1"]);
    let out_4t = run_query(query, &table_refs, &["--threads", "4"]);
    assert_eq!(out_1t, out_4t);
    assert_eq!(
        out_4t,
        "{\"name\":\"Alice\",\"region\":\"North\",\"total\":200}\n\
         {\"name\":\"Bob\",\"region\":\"South\",\"total\":500}\n"
    );
}

#[test]
fn csv_output_round_trips_into_csv_input() {
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("source.jsonl");
    std::fs::write(
        &src,
        "{\"k\":1,\"msg\":\"hello, world\",\"v\":3.5,\"ok\":true}\n\
         {\"k\":2,\"msg\":\"with \\\"quotes\\\"\",\"v\":-2,\"ok\":false}\n",
    )
    .unwrap();

    let exported = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "SELECT k, msg, v, ok FROM it ORDER BY k ASC",
            "--table",
            &format!("it:jsonl={}", src.display()),
            "--output",
            "csv",
        ])
        .output()
        .unwrap();
    assert!(exported.status.success());

    // `--output csv` writes headerless RFC 4180 rows; prepend column names to reload as CSV input.
    let csv_path = dir.path().join("roundtrip.csv");
    let mut with_header = b"k,msg,v,ok\n".to_vec();
    with_header.extend_from_slice(&exported.stdout);
    std::fs::write(&csv_path, &with_header).unwrap();

    let reloaded = run_query(
        "SELECT k, msg, v, ok FROM it ORDER BY k ASC",
        &[&format!("it:csv={}", csv_path.display())],
        &["--threads", "1"],
    );
    assert_eq!(
        reloaded,
        "{\"k\":1,\"msg\":\"hello, world\",\"v\":3.5,\"ok\":true}\n\
         {\"k\":2,\"msg\":\"with \\\"quotes\\\"\",\"v\":-2,\"ok\":false}\n"
    );
}

#[test]
fn empty_header_only_malformed_and_prefix_limit_semantics() {
    let dir = tempfile::tempdir().unwrap();
    let empty_path = dir.path().join("empty.csv");
    let header_only = dir.path().join("header_only.csv");
    let bad_after_2 = dir.path().join("bad_after_2.csv");

    std::fs::write(&empty_path, b"").unwrap();
    std::fs::write(&header_only, b"a,b\n").unwrap();
    std::fs::write(&bad_after_2, b"a,b\n1,ok\n2,also_ok\n3,\"unterminated\n").unwrap();

    assert_eq!(
        run_query("SELECT a FROM it", &[&format!("it:csv={}", empty_path.display())], &[]),
        ""
    );
    assert_eq!(
        run_query("SELECT a FROM it", &[&format!("it:csv={}", header_only.display())], &[]),
        ""
    );
    assert_eq!(
        run_query(
            "SELECT COUNT(*) AS n FROM it",
            &[&format!("it:csv={}", header_only.display())],
            &[]
        ),
        "{\"n\":0}\n"
    );

    // Prefix LIMIT 2 stops before reading row 3 (which is malformed) on both stdin and file!
    let limit_file = run_query(
        "SELECT a FROM it LIMIT 2",
        &[&format!("it:csv={}", bad_after_2.display())],
        &["--threads", "4"],
    );
    let limit_stdin = run_query_stdin(
        "SELECT a FROM it LIMIT 2",
        "csv",
        b"a,b\n1,ok\n2,also_ok\n3,\"unterminated\n",
    );
    assert_eq!(limit_file, "{\"a\":1}\n{\"a\":2}\n");
    assert_eq!(limit_file, limit_stdin);

    // Reading past row 2 fails on both stdin and file.
    let fail_file = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "SELECT a FROM it",
            "--table",
            &format!("it:csv={}", bad_after_2.display()),
        ])
        .output()
        .unwrap();
    assert!(!fail_file.status.success());

    let mut fail_stdin_child = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args(["query", "SELECT a FROM it", "--table", "it:csv=stdin"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    fail_stdin_child
        .stdin
        .take()
        .unwrap()
        .write_all(b"a,b\n1,ok\n2,also_ok\n3,\"unterminated\n")
        .unwrap();
    let mut err_buf = String::new();
    fail_stdin_child
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut err_buf)
        .unwrap();
    assert!(!fail_stdin_child.wait().unwrap().success());
}

#[test]
fn high_cardinality_csv_spills_under_tight_max_memory() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("many.csv");
    {
        let mut f = std::fs::File::create(&path).unwrap();
        writeln!(f, "k,v").unwrap();
        for i in 0..8000 {
            writeln!(f, "key_{:05},{}", i % 4000, i % 10).unwrap();
        }
    }
    let query = "SELECT k, COUNT(*) AS c, SUM(v) AS s FROM it GROUP BY k ORDER BY k ASC LIMIT 5";
    let expected = run_query(query, &[&format!("it:csv={}", path.display())], &["--threads", "1"]);
    let spilled_1t = run_query(
        query,
        &[&format!("it:csv={}", path.display())],
        &["--threads", "1", "--max-memory", "256KiB"],
    );
    let spilled_4t = run_query(
        query,
        &[&format!("it:csv={}", path.display())],
        &["--threads", "4", "--max-memory", "256KiB"],
    );
    assert_eq!(spilled_1t, expected);
    assert_eq!(spilled_4t, expected);
}
