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

fn run_query_with_env(query: &str, tables: &[&str], extra_args: &[&str], envs: &[(&str, &str)]) -> String {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
    cmd.args(["query", query, "--output", "ndjson"]);
    for table in tables {
        cmd.args(["--table", table]);
    }
    cmd.args(extra_args);
    for (k, v) in envs {
        cmd.env(k, v);
    }
    let output = cmd.output().unwrap();
    assert!(
        output.status.success(),
        "query failed: {query}\nstderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

#[test]
fn chunked_stream_parallel_parity_across_zstd_gzip_csv_tsv_jsonl_alb_and_combined() {
    let dir = tempfile::tempdir().unwrap();

    // Generate > 700 KiB uncompressed records so 256 KiB / 512 KiB chunks split across multiple workers.
    let mut jsonl_buf = String::with_capacity(900_000);
    let mut csv_buf = String::with_capacity(900_000);
    let mut tsv_buf = String::with_capacity(900_000);
    csv_buf.push_str("id,region,score,note\n");
    tsv_buf.push_str("id\tregion\tscore\tnote\n");
    let regions = ["us-east", "eu-west", "ap-south", "sa-east", "ca-central"];
    for i in 0..10_000u64 {
        let region = regions[(i as usize) % regions.len()];
        let score = ((i * 37) % 1000) as i64 - 200;
        jsonl_buf.push_str(&format!(
            "{{\"id\":{i},\"region\":\"{region}\",\"score\":{score},\"payload\":\"padding_text_for_chunking_{i:05}\"}}\n"
        ));
        if i % 10 == 0 {
            // Multiline quoted CSV field + escaped quotes to stress quote-aware chunk boundaries!
            csv_buf.push_str(&format!(
                "{i},{region},{score},\"lineA_{i:05}\nlineB \"\"quoted\"\" payload_padding_text\"\n"
            ));
        } else {
            csv_buf.push_str(&format!("{i},{region},{score},plain_padding_text_{i:05}\n"));
        }
        tsv_buf.push_str(&format!("{i}\t{region}\t{score}\tplain_padding_text_{i:05}\n"));
    }

    let jsonl_zst = dir.path().join("events.jsonl.zst");
    let jsonl_gz = dir.path().join("events.jsonl.gz");
    let csv_plain = dir.path().join("events.csv");
    let csv_zst = dir.path().join("events.csv.zst");
    let tsv_gz = dir.path().join("events.tsv.gz");
    let dim_gz = dir.path().join("dim.csv.gz");

    write_zstd(&jsonl_zst, jsonl_buf.as_bytes());
    write_gzip(&jsonl_gz, jsonl_buf.as_bytes());
    std::fs::write(&csv_plain, csv_buf.as_bytes()).unwrap();
    write_zstd(&csv_zst, csv_buf.as_bytes());
    write_gzip(&tsv_gz, tsv_buf.as_bytes());
    write_gzip(&dim_gz, b"region,tier\nus-east,gold\neu-west,silver\nap-south,bronze\n");

    // 1. JSONL .zst and .gz across streaming, star_plan, Top-N, GROUP BY + Top-N, DISTINCT, and HashJoin.
    let json_queries = [
        "SELECT id, score + 1 AS s FROM it WHERE score > 750",
        "SELECT * FROM it WHERE score > 760 ORDER BY id DESC LIMIT 10",
        "SELECT id, region, score FROM it WHERE score > 500 ORDER BY score DESC, id ASC LIMIT 12",
        "SELECT region, COUNT(*) AS c, SUM(score) AS total FROM it GROUP BY region ORDER BY total DESC LIMIT 3",
        "SELECT DISTINCT region FROM it",
    ];
    for query in json_queries {
        let zst_spec = format!("it:jsonl={}", jsonl_zst.display());
        let gz_spec = format!("it:jsonl={}", jsonl_gz.display());
        let expected = run_query(query, &[&zst_spec], &["--threads", "1"]);
        for threads in ["2", "4", "8"] {
            assert_eq!(
                run_query(query, &[&zst_spec], &["--threads", threads]),
                expected,
                "jsonl.zst threads={threads} mismatch on `{query}`"
            );
            assert_eq!(
                run_query(query, &[&gz_spec], &["--threads", threads]),
                expected,
                "jsonl.gz threads={threads} mismatch on `{query}`"
            );
        }
    }

    // Compressed HashJoin (.jsonl.zst probed against .csv.gz).
    let join_q = "SELECT d.tier AS tier, COUNT(*) AS c, SUM(e.score) AS total \
                  FROM events AS e JOIN dim AS d ON e.region = d.region \
                  WHERE e.score > 400 GROUP BY d.tier ORDER BY d.tier ASC";
    let join_tables = [
        format!("events:jsonl={}", jsonl_zst.display()),
        format!("dim:csv={}", dim_gz.display()),
    ];
    let join_refs: Vec<&str> = join_tables.iter().map(String::as_str).collect();
    let join_1t = run_query(join_q, &join_refs, &["--threads", "1"]);
    assert_eq!(run_query(join_q, &join_refs, &["--threads", "4"]), join_1t);

    // 2. Plain CSV (forced chunked via env), .csv.zst, and .tsv.gz with multiline quotes!
    let csv_queries = [
        "SELECT id, score, note FROM it WHERE id <= 25 OR id >= 9950",
        "SELECT id, score FROM it ORDER BY score DESC, id ASC LIMIT 10",
        "SELECT region, COUNT(*) AS c, SUM(score) AS total FROM it GROUP BY region ORDER BY region ASC",
        "SELECT DISTINCT region FROM it",
    ];
    for query in csv_queries {
        let plain_spec = format!("it:csv={}", csv_plain.display());
        let zst_spec = format!("it:csv={}", csv_zst.display());
        let tsv_spec = format!("it:tsv={}", tsv_gz.display());
        let expected_csv = run_query(query, &[&plain_spec], &["--threads", "1"]);
        for threads in ["2", "4"] {
            assert_eq!(
                run_query_with_env(
                    query,
                    &[&plain_spec],
                    &["--threads", threads],
                    &[("LOGQ_CHUNKED_STREAM_MIN_BYTES", "1")],
                ),
                expected_csv,
                "plain chunked csv threads={threads} mismatch on `{query}`"
            );
            assert_eq!(
                run_query(query, &[&zst_spec], &["--threads", threads]),
                expected_csv,
                "csv.zst threads={threads} mismatch on `{query}`"
            );
        }
        if !query.contains("note") {
            let expected_tsv = run_query(query, &[&tsv_spec], &["--threads", "1"]);
            assert_eq!(
                run_query(query, &[&tsv_spec], &["--threads", "4"]),
                expected_tsv,
                "tsv.gz threads=4 mismatch on `{query}`"
            );
        }
    }

    // 3. Fixed-format (.alb.zst) with pushed filter + GROUP BY, and regex (.combined.zst).
    let alb_sample = include_str!("../data/AWSALB.log");
    let alb_big = alb_sample.repeat(200);
    let alb_zst = dir.path().join("alb.log.zst");
    write_zstd(&alb_zst, alb_big.as_bytes());
    let alb_spec = format!("it:alb={}", alb_zst.display());
    for q in [
        "SELECT elb_status_code, COUNT(*) AS c, SUM(sent_bytes) AS b FROM it WHERE sent_bytes > 0 GROUP BY elb_status_code ORDER BY elb_status_code ASC",
        "SELECT elb_status_code, sent_bytes FROM it WHERE elb_status_code = '200' ORDER BY sent_bytes DESC LIMIT 5",
    ] {
        let e1 = run_query(q, &[&alb_spec], &["--threads", "1"]);
        let e4 = run_query(q, &[&alb_spec], &["--threads", "4"]);
        assert_eq!(e4, e1, "alb.zst mismatch on `{q}`");
    }

    let mut combined_buf = String::with_capacity(400_000);
    for i in 0..4000u64 {
        let status = if i % 5 == 0 { 500 } else { 200 };
        combined_buf.push_str(&format!(
            "192.0.2.{} - - [10/Oct/2026:13:55:36 -0700] \"GET /item/{} HTTP/1.1\" {} {} \"-\" \"curl/8.0\"\n",
            i % 250,
            i,
            status,
            (i % 1024) + 100
        ));
    }
    let combined_zst = dir.path().join("access.combined.zst");
    write_zstd(&combined_zst, combined_buf.as_bytes());
    let combined_spec = format!("it:combined={}", combined_zst.display());
    let comb_q = "SELECT status, COUNT(*) AS c, SUM(bytes) AS total FROM it WHERE bytes >= 500 GROUP BY status ORDER BY status ASC";
    assert_eq!(
        run_query(comb_q, &[&combined_spec], &["--threads", "4"]),
        run_query(comb_q, &[&combined_spec], &["--threads", "1"])
    );
}

#[test]
fn chunked_stream_compressed_spills_under_max_memory_at_multiple_threads() {
    let dir = tempfile::tempdir().unwrap();
    let mut csv_buf = String::with_capacity(1_000_000);
    csv_buf.push_str("k,v\n");
    for i in 0..24_000u64 {
        csv_buf.push_str(&format!("group_key_{:05},{}\n", i % 12_000, (i % 17) + 1));
    }
    let csv_zst = dir.path().join("many.csv.zst");
    write_zstd(&csv_zst, csv_buf.as_bytes());
    let spec = format!("it:csv={}", csv_zst.display());

    let group_q = "SELECT k, COUNT(*) AS c, SUM(v) AS s FROM it GROUP BY k ORDER BY k ASC LIMIT 10";
    let expected_group = run_query(group_q, &[&spec], &["--threads", "1"]);
    // 2MiB triggers ChunkedStream (>= MIN_CHUNKED_STREAM_BUDGET) AND forces external spill!
    let spilled_group = run_query(group_q, &[&spec], &["--threads", "4", "--max-memory", "2MiB"]);
    assert_eq!(spilled_group, expected_group);

    let distinct_q = "SELECT DISTINCT k FROM it ORDER BY k DESC LIMIT 10";
    let expected_distinct = run_query(distinct_q, &[&spec], &["--threads", "1"]);
    let spilled_distinct = run_query(distinct_q, &[&spec], &["--threads", "4", "--max-memory", "2MiB"]);
    assert_eq!(spilled_distinct, expected_distinct);
}

#[test]
fn chunked_stream_empty_compressed_and_error_precedence() {
    let dir = tempfile::tempdir().unwrap();
    let empty_csv_zst = dir.path().join("empty.csv.zst");
    let header_csv_gz = dir.path().join("header.csv.gz");
    let empty_jsonl_zst = dir.path().join("empty.jsonl.zst");
    write_zstd(&empty_csv_zst, b"");
    write_gzip(&header_csv_gz, b"a,b\n");
    write_zstd(&empty_jsonl_zst, b"");

    for (spec, q, expected) in [
        (format!("it:csv={}", empty_csv_zst.display()), "SELECT a FROM it", ""),
        (
            format!("it:csv={}", header_csv_gz.display()),
            "SELECT COUNT(*) AS n FROM it",
            "{\"n\":0}\n",
        ),
        (
            format!("it:jsonl={}", empty_jsonl_zst.display()),
            "SELECT a, COUNT(*) AS n FROM it GROUP BY a",
            "",
        ),
    ] {
        assert_eq!(run_query(q, &[&spec], &["--threads", "4"]), expected);
    }

    // Truncated/corrupted gzip after valid rows: an earlier runtime expression error (`a + 'bad'`)
    // must still outrank the trailing decompression error on 4 threads.
    let mut valid_gz = Vec::new();
    {
        let mut enc = GzEncoder::new(&mut valid_gz, Compression::default());
        enc.write_all(b"{\"a\":1,\"b\":\"bad\"}\n").unwrap();
        for i in 0..8000 {
            writeln!(enc, "{{\"a\":{i},\"b\":1,\"pad\":\"xxxxxxxxxxxxxxxxxxxxxxxxxxxx\"}}").unwrap();
        }
        enc.finish().unwrap();
    }
    // Truncate the tail so decompression fails near the end.
    let truncated_len = valid_gz.len() - 12;
    let trunc_gz = dir.path().join("trunc.jsonl.gz");
    std::fs::write(&trunc_gz, &valid_gz[..truncated_len]).unwrap();

    let err_1t = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "SELECT a + b AS q FROM it",
            "--table",
            &format!("it:jsonl={}", trunc_gz.display()),
            "--threads",
            "1",
        ])
        .output()
        .unwrap();
    let err_4t = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "SELECT a + b AS q FROM it",
            "--table",
            &format!("it:jsonl={}", trunc_gz.display()),
            "--threads",
            "4",
        ])
        .output()
        .unwrap();
    assert!(!err_1t.status.success());
    assert!(!err_4t.status.success());
    let stderr_1t = String::from_utf8_lossy(&err_1t.stderr);
    let stderr_4t = String::from_utf8_lossy(&err_4t.stderr);
    assert_eq!(
        stderr_4t, stderr_1t,
        "4-thread error must match 1-thread error precedence"
    );
    assert!(
        !stderr_4t.contains("Reader Error"),
        "expected expression error to outrank trailing gzip error, got: {stderr_4t}"
    );
}

#[test]
fn csv_header_flag_writes_column_headers_on_batch_row_empty_and_error_cases() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data.jsonl");
    std::fs::write(&path, "{\"a\":1,\"b\":\"hi\"}\n{\"a\":2,\"b\":\"there,world\"}\n").unwrap();
    let table = format!("it:jsonl={}", path.display());

    // 1. Default `--output csv` omits headers.
    let no_hdr = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "csv",
            "--table",
            &table,
            "select a, b from it order by a asc",
        ])
        .output()
        .unwrap();
    assert!(no_hdr.status.success());
    assert_eq!(String::from_utf8(no_hdr.stdout).unwrap(), "1,hi\n2,\"there,world\"\n");

    // 2. `--output csv --header` writes header row on batch path (1T and 4T) and row path (SELECT *).
    for (threads, sql, expected) in [
        (
            "1",
            "select a, b from it order by a asc",
            "a,b\n1,hi\n2,\"there,world\"\n",
        ),
        (
            "4",
            "select a, b from it order by a asc",
            "a,b\n1,hi\n2,\"there,world\"\n",
        ),
        (
            "1",
            "select a as x, b as x from it order by a asc",
            "x\nhi\n\"there,world\"\n",
        ),
        ("1", "select * from it order by a asc", "a,b\n1,hi\n2,\"there,world\"\n"),
        ("1", "select a, b from it where a > 99", "a,b\n"),
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query",
                "--output",
                "csv",
                "--header",
                "--threads",
                threads,
                "--table",
                &table,
                sql,
            ])
            .output()
            .unwrap();
        assert!(out.status.success(), "{sql}: {}", String::from_utf8_lossy(&out.stderr));
        assert_eq!(
            String::from_utf8(out.stdout).unwrap(),
            expected,
            "{sql} (threads={threads})"
        );
    }

    // 3. Row-0 runtime error with `--header` leaves stdout completely empty (no dangling header).
    let bad = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "csv",
            "--header",
            "--table",
            &table,
            "select cast(b as int) as x from it",
        ])
        .output()
        .unwrap();
    assert!(!bad.status.success());
    assert!(
        bad.stdout.is_empty(),
        "row-0 error must not emit a dangling CSV header, got: {:?}",
        String::from_utf8_lossy(&bad.stdout)
    );
}

#[test]
fn sparse_wide_jsonl_csv_output_spills_cleanly_under_max_memory() {
    let dir = tempfile::tempdir().unwrap();
    let wide_first = dir.path().join("wide_first.jsonl");
    let wide_last = dir.path().join("wide_last.jsonl");

    let mut wide_fields = String::from("{");
    for i in 0..256 {
        if i > 0 {
            wide_fields.push(',');
        }
        use std::fmt::Write as _;
        let _ = write!(wide_fields, "\"c{i}\":{i}");
    }
    wide_fields.push_str("}\n");

    let mut narrow_block = String::new();
    for i in 0..400 {
        use std::fmt::Write as _;
        let _ = writeln!(narrow_block, "{{\"c0\":{i}}}");
    }

    std::fs::write(&wide_first, format!("{wide_fields}{narrow_block}")).unwrap();
    std::fs::write(&wide_last, format!("{narrow_block}{wide_fields}")).unwrap();

    for (label, path) in [("wide_first", &wide_first), ("wide_last", &wide_last)] {
        for header in [false, true] {
            let mut cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
            cmd.args([
                "query",
                "SELECT * FROM it",
                "--table",
                &format!("it:jsonl={}", path.display()),
                "--output",
                "csv",
                "--threads",
                "1",
                "--max-memory",
                "256KiB",
            ]);
            if header {
                cmd.arg("--header");
            }
            let out = cmd.output().unwrap();
            assert!(
                out.status.success(),
                "{label} header={header}: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            let text = String::from_utf8(out.stdout).unwrap();
            let lines: Vec<&str> = text.lines().collect();
            assert_eq!(lines.len(), 401 + usize::from(header), "{label} header={header}");
            for line in &lines {
                // Every row (and header) must have all 256 columns (255 commas).
                assert_eq!(line.matches(',').count(), 255, "{label} header={header}");
            }
        }
    }
}
