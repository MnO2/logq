//! Comprehensive parity and contract tests for vectorized and parallel Batch Hash Join:
//! INNER, LEFT, RIGHT, multi-key, residual predicates, NULL/MISSING keys, scoped vs bare
//! column resolution, empty tables, error propagation, 3-way joins, >16 MiB morsel-parallel
//! fused pipelines, and `--max-memory` bounds.

use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::Path;
use std::process::{Command, Output, Stdio};
use tempfile::tempdir;

fn run_cli(args: &[&str], stdin_bytes: Option<&[u8]>) -> Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
    cmd.args(args);
    if stdin_bytes.is_some() {
        cmd.stdin(Stdio::piped());
    }
    cmd.stdout(Stdio::piped()).stderr(Stdio::piped());
    let mut child = cmd.spawn().expect("spawn logq");
    let writer = stdin_bytes.map(|input| {
        let mut stdin = child.stdin.take().unwrap();
        let data = input.to_vec();
        std::thread::spawn(move || {
            let _ = stdin.write_all(&data);
        })
    });
    let output = child.wait_with_output().expect("wait for logq");
    if let Some(handle) = writer {
        let _ = handle.join();
    }
    output
}

fn run_join_files(tables: &[(&str, &Path)], sql: &str, threads: usize, format: &str) -> Output {
    let t = threads.to_string();
    let table_args: Vec<String> = tables
        .iter()
        .map(|(name, path)| format!("{name}:jsonl={}", path.display()))
        .collect();
    let mut args = vec!["query", "--output", format, "--threads", &t];
    for arg in &table_args {
        args.push("--table");
        args.push(arg);
    }
    args.push(sql);
    run_cli(&args, None)
}

/// Force row-mode execution by piping the first table via `stdin` (valid for INNER/LEFT
/// where `a` is the left probe side).
fn run_join_row_oracle(
    first_name: &str,
    first_bytes: &[u8],
    rest: &[(&str, &Path)],
    sql: &str,
    format: &str,
) -> Output {
    let first_arg = format!("{first_name}:jsonl=stdin");
    let rest_args: Vec<String> = rest
        .iter()
        .map(|(name, path)| format!("{name}:jsonl={}", path.display()))
        .collect();
    let mut args = vec!["query", "--output", format, "--threads", "1", "--table", &first_arg];
    for arg in &rest_args {
        args.push("--table");
        args.push(arg);
    }
    args.push(sql);
    run_cli(&args, Some(first_bytes))
}

#[test]
fn join_inner_left_right_match_row_oracle_across_threads_and_formats() {
    let dir = tempdir().unwrap();
    let a_path = dir.path().join("a.jsonl");
    let b_path = dir.path().join("b.jsonl");
    let c_path = dir.path().join("c.jsonl");

    let a_bytes = concat!(
        "{\"id\":1,\"k\":\"u\",\"score\":10,\"lat\":12.5,\"meta\":{\"env\":\"prod\"}}\n",
        "{\"id\":1,\"k\":\"v\",\"score\":5,\"lat\":20.0,\"meta\":{\"env\":\"stage\"}}\n",
        "{\"id\":1.0,\"k\":\"u\",\"score\":10,\"lat\":99.0,\"meta\":{\"env\":\"float\"}}\n",
        "{\"id\":2,\"k\":\"u\",\"score\":3,\"lat\":7.5,\"meta\":{\"env\":\"dev\"}}\n",
        "{\"id\":null,\"k\":\"u\",\"score\":9,\"lat\":1.0}\n",
        "{\"k\":\"u\",\"score\":9,\"lat\":2.0}\n",
        "{\"id\":3,\"k\":\"w\",\"score\":15,\"lat\":30.0,\"meta\":{\"env\":\"prod\"}}\n",
        "{\"id\":-0.0,\"k\":\"z\",\"score\":1,\"lat\":4.0}\n",
    )
    .as_bytes();
    let b_bytes = concat!(
        "{\"id\":1,\"k\":\"u\",\"min_s\":6,\"tier\":\"ok\",\"cid\":100}\n",
        "{\"id\":1,\"k\":\"u\",\"min_s\":8,\"tier\":\"ok2\",\"cid\":101}\n",
        "{\"id\":1,\"k\":\"v\",\"min_s\":20,\"tier\":\"strict\",\"cid\":100}\n",
        "{\"id\":3,\"k\":\"w\",\"min_s\":10,\"tier\":\"err\",\"cid\":101}\n",
        "{\"id\":4,\"k\":\"u\",\"min_s\":1,\"tier\":\"only_b\",\"cid\":100}\n",
        "{\"id\":null,\"k\":\"u\",\"min_s\":1,\"tier\":\"null_b\",\"cid\":100}\n",
        "{\"id\":0.0,\"k\":\"z\",\"min_s\":0,\"tier\":\"zero\",\"cid\":100}\n",
    )
    .as_bytes();
    let c_bytes = concat!(
        "{\"cid\":100,\"label\":\"alpha\"}\n",
        "{\"cid\":101,\"label\":\"beta\"}\n",
    )
    .as_bytes();

    fs::write(&a_path, a_bytes).unwrap();
    fs::write(&b_path, b_bytes).unwrap();
    fs::write(&c_path, c_bytes).unwrap();

    let queries = [
        // Basic INNER & duplicate M*N matches in build order, NULL/MISSING & Int vs Float distinction.
        "select a.id, a.score, b.tier from a inner join b on a.id = b.id",
        // Comma join rewritten to HashJoin.
        "select a.id, b.tier from a, b where a.id = b.id",
        // Single Utf8 key join.
        "select a.id, a.k, b.tier from a inner join b on a.k = b.k",
        // Multi-key join.
        "select a.id, a.k, b.tier from a inner join b on a.id = b.id and a.k = b.k",
        // LEFT JOIN: scoped, bare, explicit AS aliases, duplicate bare column override.
        "select a.id, a.score, b.tier from a left join b on a.id = b.id",
        "select score, tier from a left join b on a.id = b.id",
        "select id, tier from a left join b on a.id = b.id",
        "select l.id, l.score, r.tier from a as l left join b as r on l.id = r.id",
        // LEFT JOIN NULL vs MISSING semantics for qualified vs bare references.
        "select a.id, b.tier from a left join b on a.id = b.id where b.tier is missing",
        "select a.id, b.tier from a left join b on a.id = b.id where b.tier is null",
        "select a.id, b.tier from a left join b on a.id = b.id where tier is null",
        "select a.id, b.tier from a left join b on a.id = b.id where tier is missing",
        // Residual predicates on INNER and LEFT (including fallback when all candidates fail residual).
        "select a.id, a.score, b.tier from a inner join b on a.id = b.id and a.score > b.min_s",
        "select a.id, a.score, b.tier from a left join b on a.id = b.id and a.k = b.k and a.score > b.min_s",
        // Post-join WHERE, GROUP BY, ORDER BY, LIMIT, DISTINCT, computed expressions, nested fields.
        "select b.tier, count(*) as cnt, avg(a.lat) as avg_lat from a inner join b on a.id = b.id group by b.tier order by cnt desc, b.tier asc",
        "select distinct b.tier from a left join b on a.id = b.id",
        "select a.meta.env as env, upper(b.tier) as utier, a.lat + 1.5 as lat2 from a inner join b on a.id = b.id where a.score >= 5",
        "select a.id, b.tier from a inner join b on a.id = b.id order by a.lat desc limit 4",
        // 3-way join.
        "select a.id, b.tier, c.label from a inner join b on a.id = b.id inner join c on b.cid = c.cid",
        "select a.id, b.tier, c.label from a left join b on a.id = b.id left join c on b.cid = c.cid",
    ];

    for sql in queries {
        for fmt in ["csv", "ndjson"] {
            let oracle = run_join_row_oracle("a", a_bytes, &[("b", &b_path), ("c", &c_path)], sql, fmt);
            assert!(
                oracle.status.success(),
                "oracle failed for `{sql}` ({fmt}): {}",
                String::from_utf8_lossy(&oracle.stderr)
            );
            for threads in [1, 4] {
                let actual = run_join_files(&[("a", &a_path), ("b", &b_path), ("c", &c_path)], sql, threads, fmt);
                assert!(
                    actual.status.success(),
                    "batch failed for `{sql}` (threads={threads}, {fmt}): {}",
                    String::from_utf8_lossy(&actual.stderr)
                );
                assert_eq!(
                    String::from_utf8_lossy(&actual.stdout),
                    String::from_utf8_lossy(&oracle.stdout),
                    "mismatch for `{sql}` (threads={threads}, {fmt})"
                );
            }
        }
    }

    // Unsupported batch shapes (SELECT *, whole-alias) must fall back to row and match oracle in ndjson.
    for sql in [
        "select * from a inner join b on a.id = b.id",
        "select a, b.tier from a inner join b on a.id = b.id",
    ] {
        let oracle = run_join_row_oracle("a", a_bytes, &[("b", &b_path)], sql, "ndjson");
        assert!(oracle.status.success());
        let actual = run_join_files(&[("a", &a_path), ("b", &b_path)], sql, 4, "ndjson");
        assert!(actual.status.success());
        assert_eq!(actual.stdout, oracle.stdout, "fallback mismatch for `{sql}`");
    }

    // RIGHT JOIN (swapped internally to LEFT JOIN; pipe `a` as stdin to force row-mode oracle).
    for sql in [
        "select a.id as aid, b.id as bid, b.tier from a right join b on a.id = b.id",
        "select score, tier from a right outer join b on a.id = b.id and a.score > b.min_s",
    ] {
        for fmt in ["csv", "ndjson"] {
            let oracle = run_join_row_oracle("a", a_bytes, &[("b", &b_path)], sql, fmt);
            assert!(
                oracle.status.success(),
                "RIGHT oracle failed for `{sql}` ({fmt}): {}",
                String::from_utf8_lossy(&oracle.stderr)
            );
            for threads in [1, 4] {
                let actual = run_join_files(&[("a", &a_path), ("b", &b_path)], sql, threads, fmt);
                assert!(actual.status.success());
                assert_eq!(
                    String::from_utf8_lossy(&actual.stdout),
                    String::from_utf8_lossy(&oracle.stdout),
                    "RIGHT mismatch for `{sql}` (threads={threads}, {fmt})"
                );
            }
        }
    }

    // Heterogeneous ELB x JSONL join must execute in batch mode and match row oracle.
    let elb_dim_path = dir.path().join("elb_dim.jsonl");
    fs::write(
        &elb_dim_path,
        "{\"code\":\"200\",\"label\":\"ok\"}\n{\"code\":\"500\",\"label\":\"err\"}\n",
    )
    .unwrap();
    let elb_sql = "select e.elb_status_code, d.label from e inner join d on e.elb_status_code = d.code";
    let elb_bytes = fs::read("data/AWSELB.log").unwrap();
    let d_arg = format!("d:jsonl={}", elb_dim_path.display());
    let elb_oracle = run_cli(
        &[
            "query",
            "--output",
            "csv",
            "--threads",
            "1",
            "--table",
            "e:elb=stdin",
            "--table",
            &d_arg,
            elb_sql,
        ],
        Some(&elb_bytes),
    );
    assert!(
        elb_oracle.status.success(),
        "ELB join oracle failed: {}",
        String::from_utf8_lossy(&elb_oracle.stderr)
    );
    let elb_batch = run_cli(
        &[
            "query",
            "--output",
            "csv",
            "--threads",
            "4",
            "--table",
            "e:elb=data/AWSELB.log",
            "--table",
            &d_arg,
            elb_sql,
        ],
        None,
    );
    assert!(elb_batch.status.success());
    assert_eq!(elb_batch.stdout, elb_oracle.stdout);
    let elb_explain = run_cli(
        &[
            "explain",
            "--table",
            "e:elb=data/AWSELB.log",
            "--table",
            &d_arg,
            elb_sql,
        ],
        None,
    );
    assert!(
        String::from_utf8_lossy(&elb_explain.stdout).contains("Execution pipeline: batch"),
        "expected batch pipeline for ELB x JSONL join, got:\n{}",
        String::from_utf8_lossy(&elb_explain.stdout)
    );
}

#[test]
fn join_empty_tables_and_error_ordering() {
    let dir = tempdir().unwrap();
    let empty_path = dir.path().join("empty.jsonl");
    let data_path = dir.path().join("data.jsonl");
    let bad_path = dir.path().join("bad.jsonl");
    let cast_path = dir.path().join("cast.jsonl");

    let data_bytes = b"{\"id\":1,\"x\":\"a\"}\n{\"id\":2,\"x\":\"b\"}\n";
    let bad_bytes = b"{\"id\":1,\"x\":\"a\"}\nnot json\n";
    let cast_bytes = b"{\"id\":1,\"tag\":\"10\"}\n{\"id\":1,\"tag\":\"bad\"}\n{\"id\":1,\"tag\":\"20\"}\n";

    fs::write(&empty_path, b"").unwrap();
    fs::write(&data_path, data_bytes).unwrap();
    fs::write(&bad_path, bad_bytes).unwrap();
    fs::write(&cast_path, cast_bytes).unwrap();

    // Empty right on INNER and LEFT (including bare `id` preservation on empty right LEFT JOIN).
    for sql in [
        "select a.id, b.x as bx from a inner join b on a.id = b.id",
        "select a.id, b.x as bx from a left join b on a.id = b.id",
        "select id, x from a left join b on a.id = b.id",
    ] {
        let oracle = run_join_row_oracle("a", data_bytes, &[("b", &empty_path)], sql, "csv");
        let actual = run_join_files(&[("a", &data_path), ("b", &empty_path)], sql, 1, "csv");
        assert!(oracle.status.success());
        assert!(actual.status.success());
        assert_eq!(actual.stdout, oracle.stdout, "empty-right mismatch for `{sql}`");
    }

    // INNER JOIN with empty right MUST still drain left and surface malformed left JSON.
    let bad_left = run_join_files(
        &[("a", &bad_path), ("b", &empty_path)],
        "select a.id, b.id as bid from a inner join b on a.id = b.id",
        1,
        "csv",
    );
    assert!(
        !bad_left.status.success(),
        "INNER JOIN with empty right must still validate left JSON"
    );

    // Empty left MUST still build right and surface malformed right JSON.
    let bad_right = run_join_files(
        &[("a", &empty_path), ("b", &bad_path)],
        "select a.id, b.id as bid from a inner join b on a.id = b.id",
        1,
        "csv",
    );
    assert!(
        !bad_right.status.success(),
        "empty left must still surface malformed right JSON"
    );

    // Residual predicate evaluation error emits earlier rows and surfaces exact Type Mismatch.
    let res_sql = "select a.id, a.tag, b.x from a inner join b on a.id = b.id and cast(a.tag as int) > 5";
    let oracle = run_join_row_oracle("a", cast_bytes, &[("b", &data_path)], res_sql, "csv");
    let actual = run_join_files(&[("a", &cast_path), ("b", &data_path)], res_sql, 1, "csv");
    assert!(!oracle.status.success());
    assert!(!actual.status.success());
    assert_eq!(
        actual.stdout, oracle.stdout,
        "prefix rows before residual error must match"
    );
    assert!(
        String::from_utf8_lossy(&actual.stderr).contains("Type Mismatch"),
        "expected Type Mismatch, got: {}",
        String::from_utf8_lossy(&actual.stderr)
    );
}

#[test]
fn join_large_parallel_morsel_pipeline_explain_and_max_memory() {
    let dir = tempdir().unwrap();
    let fact_path = dir.path().join("fact.jsonl");
    let dim_path = dir.path().join("dim.jsonl");

    // >16 MiB fact table crossing PARALLEL_THRESHOLD.
    {
        let file = File::create(&fact_path).unwrap();
        let mut w = BufWriter::with_capacity(256 * 1024, file);
        let statuses = [200, 201, 400, 404, 500, 503, 999];
        for i in 0..100_000 {
            let status = statuses[i % statuses.len()];
            let latency = ((i * 29) % 500) as f32 + 0.5;
            writeln!(
                w,
                "{{\"request_id\":\"r-{i:07}\",\"status\":{status},\"latency_ms\":{latency},\"pad\":\"{}\"}}",
                "x".repeat(140)
            )
            .unwrap();
        }
        w.flush().unwrap();
    }
    assert!(fs::metadata(&fact_path).unwrap().len() >= 16 * 1024 * 1024);

    fs::write(
        &dim_path,
        concat!(
            "{\"status\":200,\"tier\":\"ok\"}\n",
            "{\"status\":201,\"tier\":\"ok\"}\n",
            "{\"status\":400,\"tier\":\"client_err\"}\n",
            "{\"status\":404,\"tier\":\"client_err\"}\n",
            "{\"status\":500,\"tier\":\"server_err\"}\n",
            "{\"status\":503,\"tier\":\"server_err\"}\n",
        ),
    )
    .unwrap();

    let fact_arg = format!("it:jsonl={}", fact_path.display());
    let dim_arg = format!("dim:jsonl={}", dim_path.display());

    // Explain must report `Execution pipeline: batch` for batchable joins.
    for sql in [
        "select dim.tier, count(*) as cnt, avg(it.latency_ms) as avg_lat from it inner join dim on it.status = dim.status group by dim.tier order by cnt desc",
        "select it.request_id, dim.tier from it left join dim on it.status = dim.status where it.latency_ms > 450",
        "select it.request_id, dim.tier from it right join dim on it.status = dim.status",
    ] {
        let out = run_cli(&["explain", "--table", &fact_arg, "--table", &dim_arg, sql], None);
        assert!(out.status.success(), "explain failed for `{sql}`");
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            stdout.contains("Execution pipeline: batch"),
            "expected batch pipeline for `{sql}`, got:\n{stdout}"
        );
    }

    // Parallel morsel-fused JOIN + GROUP BY + ORDER BY and streaming JOIN + WHERE must match 1 thread.
    for sql in [
        "select dim.tier, count(*) as cnt, avg(it.latency_ms) as avg_lat from it inner join dim on it.status = dim.status group by dim.tier order by cnt desc, dim.tier asc",
        "select it.request_id, dim.tier from it inner join dim on it.status = dim.status where it.latency_ms > 490",
        "select it.request_id, dim.tier from it left join dim on it.status = dim.status where it.status = 999",
        "select it.request_id, it.latency_ms, dim.tier from it inner join dim on it.status = dim.status order by it.latency_ms desc, it.request_id asc limit 20",
    ] {
        let single = run_join_files(&[("it", &fact_path), ("dim", &dim_path)], sql, 1, "csv");
        assert!(
            single.status.success(),
            "single-thread failed for `{sql}`: {}",
            String::from_utf8_lossy(&single.stderr)
        );
        for threads in [2, 4, 8] {
            let par = run_join_files(&[("it", &fact_path), ("dim", &dim_path)], sql, threads, "csv");
            assert!(
                par.status.success(),
                "parallel failed for `{sql}` (threads={threads}): {}",
                String::from_utf8_lossy(&par.stderr)
            );
            assert_eq!(par.stdout, single.stdout, "mismatch for `{sql}` at threads={threads}");
        }
    }

    // `--max-memory` must reject an oversized build table cleanly.
    let big_dim_path = dir.path().join("big_dim.jsonl");
    let mut buf = String::new();
    for i in 0..500 {
        buf.push_str(&format!("{{\"status\":{i},\"tier\":\"{}\"}}\n", "z".repeat(120)));
    }
    fs::write(&big_dim_path, buf.as_bytes()).unwrap();
    let big_dim_arg = format!("dim:jsonl={}", big_dim_path.display());
    let oom = run_cli(
        &[
            "query",
            "--output",
            "csv",
            "--max-memory",
            "1KiB",
            "--table",
            &fact_arg,
            "--table",
            &big_dim_arg,
            "select dim.tier from it inner join dim on it.status = dim.status",
        ],
        None,
    );
    assert!(!oom.status.success(), "expected memory budget failure");
    assert!(
        String::from_utf8_lossy(&oom.stderr).contains("memory budget"),
        "expected memory budget error, got: {}",
        String::from_utf8_lossy(&oom.stderr)
    );
}

#[test]
fn join_predicate_pushdown_and_groupby_projection_dedup() {
    let dir = tempdir().unwrap();
    let a_path = dir.path().join("a.jsonl");
    let b_path = dir.path().join("b.jsonl");
    let a_bytes = concat!(
        "{\"status\":200,\"lat\":10.0}\n",
        "{\"status\":500,\"lat\":50.0}\n",
        "{\"status\":500,\"lat\":70.0}\n",
        "{\"status\":404,\"lat\":20.0}\n",
    )
    .as_bytes();
    let b_bytes = concat!(
        "{\"status\":200,\"tier\":\"ok\"}\n",
        "{\"status\":500,\"tier\":\"server_err\"}\n",
        "{\"status\":404,\"tier\":\"client_err\"}\n",
    )
    .as_bytes();
    fs::write(&a_path, a_bytes).unwrap();
    fs::write(&b_path, b_bytes).unwrap();

    let a_arg = format!("a:jsonl={}", a_path.display());
    let b_arg = format!("b:jsonl={}", b_path.display());

    // Error-free WHERE conjuncts push onto BOTH sides of INNER JOIN.
    let inner_sql = "select b.tier, count(*) as n, avg(a.lat) as avg_l, min(a.lat) as min_l, max(a.lat) as max_l from a inner join b on a.status = b.status where a.status = 500 and b.tier = 'server_err' group by b.tier";
    let explain = run_cli(&["explain", "--table", &a_arg, "--table", &b_arg, inner_sql], None);
    assert!(explain.status.success());
    let plan = String::from_utf8_lossy(&explain.stdout);
    assert!(plan.contains("Execution pipeline: batch"), "{plan}");
    assert!(
        plan.contains("HashJoin(INNER") && plan.contains("├─ Filter(") && plan.contains("└─ Filter("),
        "expected error-free filters pushed to both sides of INNER JOIN:\n{plan}"
    );
    // Repeated pure projection of `a.lat` for avg/min/max must be deduplicated in Map.
    let map_line = plan
        .lines()
        .find(|line| line.contains("Map(["))
        .expect("expected Map in plan");
    assert_eq!(
        map_line.matches("AS lat").count(),
        1,
        "expected deduplicated `lat` projection in Map:\n{plan}"
    );

    // LEFT JOIN pushes left-only filter but keeps right-only filter ABOVE the join.
    let left_sql = "select a.status, b.tier from a left join b on a.status = b.status where a.status = 500 and b.tier = 'server_err'";
    let explain_left = run_cli(&["explain", "--table", &a_arg, "--table", &b_arg, left_sql], None);
    assert!(explain_left.status.success());
    let left_plan = String::from_utf8_lossy(&explain_left.stdout);
    let filter_pos = left_plan.find("Filter(").expect("outer Filter");
    let join_pos = left_plan.find("HashJoin(LEFT").expect("HashJoin");
    assert!(
        filter_pos < join_pos
            && left_plan[join_pos..].contains("├─ Filter(")
            && left_plan[join_pos..].contains("└─ DataSource("),
        "LEFT JOIN must push left predicate only and keep right predicate above join:\n{left_plan}"
    );

    // Parity against row oracle for both pushed plans.
    for sql in [inner_sql, left_sql] {
        let oracle = run_join_row_oracle("a", a_bytes, &[("b", &b_path)], sql, "csv");
        let actual = run_join_files(&[("a", &a_path), ("b", &b_path)], sql, 4, "csv");
        assert!(oracle.status.success());
        assert!(actual.status.success());
        assert_eq!(actual.stdout, oracle.stdout, "mismatch for `{sql}`");
    }
}

#[test]
fn limit_over_hash_join_spills_under_tight_max_memory() {
    let dir = tempdir().unwrap();
    let a_path = dir.path().join("a.jsonl");
    let b_path = dir.path().join("b.jsonl");
    let mut a_buf = String::new();
    let mut b_buf = String::new();
    for i in 0..3_000usize {
        a_buf.push_str(&format!(
            "{{\"k\":{i},\"apay\":\"left-payload-{i:05}-0123456789abcdef0123456789abcdef\"}}\n"
        ));
        b_buf.push_str(&format!(
            "{{\"k\":{i},\"bpay\":\"right-payload-{i:05}-0123456789abcdef0123456789abcdef\"}}\n"
        ));
    }
    fs::write(&a_path, &a_buf).unwrap();
    fs::write(&b_path, &b_buf).unwrap();

    let a_arg = format!("a:jsonl={}", a_path.display());
    let b_arg = format!("b:jsonl={}", b_path.display());
    let sql = "select a.k, a.apay, b.bpay from a inner join b on a.k = b.k limit 5";

    for threads in ["1", "4"] {
        let out = run_cli(
            &[
                "query",
                "--output",
                "csv",
                "--threads",
                threads,
                "--max-memory",
                "256KiB",
                "--table",
                &a_arg,
                "--table",
                &b_arg,
                sql,
            ],
            None,
        );
        assert!(
            out.status.success(),
            "LIMIT over HashJoin must spill instead of failing under --max-memory 256KiB --threads {threads}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let lines: Vec<&str> = std::str::from_utf8(&out.stdout).unwrap().lines().collect();
        assert_eq!(lines.len(), 5, "expected 5 joined rows, got: {lines:?}");
        for line in lines {
            let parts: Vec<&str> = line.split(',').collect();
            assert_eq!(parts.len(), 3);
            let k: usize = parts[0].parse().unwrap();
            assert!(parts[1].contains(&format!("left-payload-{k:05}")));
            assert!(parts[2].contains(&format!("right-payload-{k:05}")));
        }
    }
}

#[test]
fn right_join_bare_column_precedence_and_star_order() {
    let dir = tempdir().unwrap();
    let a_path = dir.path().join("a.jsonl");
    let b_path = dir.path().join("b.jsonl");
    let c_path = dir.path().join("c.jsonl");
    let a_bytes = concat!(
        "{\"id\":1,\"shared\":\"from_a\",\"x\":\"alpha\"}\n",
        "{\"id\":3,\"shared\":\"from_a3\",\"x\":\"gamma\"}\n",
    )
    .as_bytes();
    let b_bytes = concat!(
        "{\"id\":1,\"shared\":\"from_b1\",\"y\":\"one\"}\n",
        "{\"id\":2,\"shared\":\"from_b2\",\"y\":\"two\"}\n",
        "{\"id\":4,\"y\":\"four\"}\n",
    )
    .as_bytes();
    let c_bytes = b"{\"tag\":\"c1\"}\n";
    fs::write(&a_path, a_bytes).unwrap();
    fs::write(&b_path, b_bytes).unwrap();
    fs::write(&c_path, c_bytes).unwrap();

    // Bare `id` and `shared` come from `b` (right table) on matched and unmatched rows;
    // when `b` lacks `shared` (id=4, unmatched), `a`'s NULL-padded `shared` is visible.
    let bare_sql = "select id, shared, a.id as aid, b.id as bid, x, y from a right join b on a.id = b.id";
    let oracle = run_join_row_oracle("a", a_bytes, &[("b", &b_path)], bare_sql, "json");
    assert!(oracle.status.success(), "{}", String::from_utf8_lossy(&oracle.stderr));
    let expected = serde_json::json!([
        {"id": 1, "shared": "from_b1", "aid": 1, "bid": 1, "x": "alpha", "y": "one"},
        {"id": 2, "shared": "from_b2", "aid": null, "bid": 2, "x": null, "y": "two"},
        {"id": 4, "shared": null, "aid": null, "bid": 4, "x": null, "y": "four"},
    ]);
    let oracle_json: serde_json::Value = serde_json::from_slice(&oracle.stdout).unwrap();
    assert_eq!(oracle_json, expected);

    for threads in [1, 4] {
        let out = run_join_files(&[("a", &a_path), ("b", &b_path)], bare_sql, threads, "json");
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
        let actual: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(actual, expected, "batch threads={threads} mismatch");
    }

    // SELECT * FROM a RIGHT JOIN b also preserves bare `id` from `b` on unmatched rows.
    let star_sql = "select * from a right join b on a.id = b.id";
    let star_out = run_join_files(&[("a", &a_path), ("b", &b_path)], star_sql, 1, "json");
    assert!(
        star_out.status.success(),
        "{}",
        String::from_utf8_lossy(&star_out.stderr)
    );
    let star_json: serde_json::Value = serde_json::from_slice(&star_out.stdout).unwrap();
    let arr = star_json.as_array().unwrap();
    assert_eq!(arr.len(), 3);
    assert_eq!(arr[1]["id"], serde_json::json!(2));
    assert_eq!(arr[1]["x"], serde_json::Value::Null);
    assert_eq!(arr[1]["y"], serde_json::json!("two"));

    // Chaining CROSS JOIN after INNER JOIN parses and executes cleanly.
    let cross_sql = "select a.id, b.y, c.tag from a inner join b on a.id = b.id cross join c";
    let cross_out = run_join_files(&[("a", &a_path), ("b", &b_path), ("c", &c_path)], cross_sql, 1, "json");
    assert!(
        cross_out.status.success(),
        "{}",
        String::from_utf8_lossy(&cross_out.stderr)
    );
    let cross_json: serde_json::Value = serde_json::from_slice(&cross_out.stdout).unwrap();
    assert_eq!(cross_json, serde_json::json!([{"id": 1, "y": "one", "tag": "c1"}]));
}

#[test]
fn equi_join_extraction_preserves_preceding_fallible_errors_and_fixed_format_aliases() {
    let dir = tempdir().unwrap();
    let a = dir.path().join("a.jsonl");
    let b = dir.path().join("b.jsonl");
    let elb = dir.path().join("logs.elb");
    fs::write(&a, "{\"id\":1,\"x\":\"bad\"}\n").unwrap();
    fs::write(&b, "{\"id\":2,\"y\":10}\n").unwrap();
    fs::write(
        &elb,
        "2015-05-13T23:39:43.945958Z app1 192.168.131.39:2817 10.0.0.1:80 0.000073 0.001048 0.000057 200 200 0 29 \"GET http://www.example.com:80/ HTTP/1.1\" \"curl/7.38.0\" - -\n",
    )
    .unwrap();
    let a_arg = format!("a:jsonl={}", a.display());
    let b_arg = format!("b:jsonl={}", b.display());
    let elb_arg = format!("logs:elb={}", elb.display());

    // Preceding fallible conjuncts before equi-predicate must not be skipped by HashJoin extraction.
    for sql in [
        "select a.id from a, b where cast(a.x as int) = 1 and a.id = b.id",
        "select a.id from a inner join b on cast(a.x as int) = 1 and a.id = b.id",
    ] {
        let out = run_cli(
            &["query", "--output", "json", "--table", &a_arg, "--table", &b_arg, sql],
            None,
        );
        assert!(
            !out.status.success(),
            "`{sql}` should fail with TypeMismatch, got: {}",
            String::from_utf8_lossy(&out.stdout)
        );
    }

    // Fixed-format tables allow FROM table aliases and AT index bindings.
    for sql in ["select e from logs as e", "select timestamp, idx from logs as e at idx"] {
        let out = run_cli(&["query", "--output", "json", "--table", &elb_arg, sql], None);
        assert!(
            out.status.success(),
            "`{sql}` failed on fixed-format table: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
}

#[test]
fn non_equi_right_join_and_join_using_match_across_pipelines() {
    let dir = tempdir().unwrap();
    let a = dir.path().join("a.jsonl");
    let b = dir.path().join("b.jsonl");
    let a_bytes = b"{\"id\":1,\"k\":\"x\",\"val\":10}\n{\"id\":2,\"k\":\"y\",\"val\":20}\n";
    let b_bytes = b"{\"id\":2,\"k\":\"y\",\"val\":15}\n{\"id\":3,\"k\":\"z\",\"val\":5}\n";
    fs::write(&a, a_bytes).unwrap();
    fs::write(&b, b_bytes).unwrap();

    // Non-equi RIGHT JOIN preserves unmatched right rows and keeps original left-then-right column order.
    let non_equi_sql =
        "select a.id as aid, b.id as bid, val from a right join b on a.val < b.val order by bid asc, aid asc";
    let row = run_join_row_oracle("a", a_bytes, &[("b", &b)], non_equi_sql, "json");
    assert!(row.status.success(), "{}", String::from_utf8_lossy(&row.stderr));
    let expected: serde_json::Value = serde_json::from_slice(&row.stdout).unwrap();
    assert_eq!(
        expected,
        serde_json::json!([
            {"aid": 1, "bid": 2, "val": 15},
            {"aid": null, "bid": 3, "val": 5}
        ])
    );
    let file_out = run_join_files(&[("a", &a), ("b", &b)], non_equi_sql, 4, "json");
    assert!(file_out.status.success());
    assert_eq!(file_out.stdout, row.stdout);

    // JOIN ... USING across INNER, LEFT, RIGHT, FULL and multi-column USING(id, k).
    for sql in [
        "select id, a.val as av, b.val as bv from a join b using (id) order by id asc",
        "select id, a.val as av, b.val as bv from a left join b using (id) order by id asc",
        "select id, a.val as av, b.val as bv from a right join b using (id) order by id asc",
        "select id, a.val as av, b.val as bv from a full outer join b using (id) order by id asc",
        "select id, k, a.val as av, b.val as bv from a inner join b using (id, k) order by id asc",
    ] {
        let oracle = run_join_row_oracle("a", a_bytes, &[("b", &b)], sql, "json");
        assert!(
            oracle.status.success(),
            "`{sql}` row failed: {}",
            String::from_utf8_lossy(&oracle.stderr)
        );
        for threads in [1, 4] {
            let batch = run_join_files(&[("a", &a), ("b", &b)], sql, threads, "json");
            assert!(
                batch.status.success(),
                "`{sql}` threads={threads} failed: {}",
                String::from_utf8_lossy(&batch.stderr)
            );
            assert_eq!(batch.stdout, oracle.stdout, "mismatch for `{sql}` threads={threads}");
        }
    }
}

/// Joins without an equality compare every pair of rows. Conditions on one table filter that table
/// first, and a pair is tested before its rows are merged. Neither may show: the expected rows are
/// computed here, pair by pair, and an error that a pair causes is still reported.
#[test]
fn nested_loop_joins_return_the_pairs_that_pass_in_order() {
    use serde_json::{Value, json};
    let a_rows = [
        json!({"id": 1, "v": 3, "k": 10, "s": "x"}),
        json!({"id": 2, "v": 3, "k": 30, "s": "y"}),
        json!({"id": 3, "v": null, "k": 20, "s": "x"}),
        json!({"id": 4, "k": 5}),
        json!({"id": 5, "v": 4, "k": 15, "s": null}),
    ];
    let b_rows = [
        json!({"id": 11, "v": 4, "k": 20, "t": "p"}),
        json!({"id": 12, "v": 3, "k": 12}),
        json!({"id": 13, "v": 4, "k": 40, "t": null}),
        json!({"id": 14, "v": null, "k": 11, "t": "q"}),
    ];
    let lines = |rows: &[Value]| rows.iter().map(|row| format!("{row}\n")).collect::<String>();
    let dir = tempdir().unwrap();
    let (a, b) = (dir.path().join("a.jsonl"), dir.path().join("b.jsonl"));
    fs::write(&a, lines(&a_rows)).unwrap();
    fs::write(&b, lines(&b_rows)).unwrap();
    let query = |a: &Path, sql: &str| {
        let row = run_join_row_oracle("a", &fs::read(a).unwrap(), &[("b", &b)], sql, "ndjson");
        for threads in [1, 4] {
            let out = run_join_files(&[("a", a), ("b", &b)], sql, threads, "ndjson");
            assert_eq!(out.status.success(), row.status.success(), "{threads} threads: {sql}");
            assert_eq!(out.stdout, row.stdout, "{threads} threads: {sql}");
        }
        row
    };
    let rows = |out: Output, sql: &str| -> Vec<Value> {
        assert!(out.status.success(), "{sql}: {}", String::from_utf8_lossy(&out.stderr));
        let text = String::from_utf8(out.stdout).unwrap();
        text.lines().map(|line| serde_json::from_str(line).unwrap()).collect()
    };

    let int = |row: &Value, name: &str| row[name].as_i64();
    let less = |a: Option<i64>, b: Option<i64>| a.zip(b).is_some_and(|(a, b)| a < b);
    type Passes<'a> = &'a dyn Fn(&Value, &Value) -> bool;
    let conditions: [(&str, Passes<'_>); 13] = [
        ("a.k > 12 and b.k < 20", &|a, b| {
            less(Some(12), int(a, "k")) && less(int(b, "k"), Some(20))
        }),
        ("b.v < 4 and a.v > 2 and a.k > b.k", &|a, b| {
            less(int(b, "v"), Some(4)) && less(Some(2), int(a, "v")) && less(int(b, "k"), int(a, "k"))
        }),
        ("not (a.v > 3) and lower(b.t) != 'p'", &|a, b| {
            int(a, "v").is_some_and(|v| v <= 3) && b["t"].as_str().is_some_and(|t| t != "p")
        }),
        ("a.v = 3 and b.v = 4", &|a, b| {
            int(a, "v") == Some(3) && int(b, "v") == Some(4)
        }),
        ("b.v = 4 and a.v = 3", &|a, b| {
            int(a, "v") == Some(3) && int(b, "v") == Some(4)
        }),
        ("a.v = 3 and a.k < b.k", &|a, b| {
            int(a, "v") == Some(3) && less(int(a, "k"), int(b, "k"))
        }),
        ("a.k < b.k and a.v = 3", &|a, b| {
            int(a, "v") == Some(3) && less(int(a, "k"), int(b, "k"))
        }),
        ("a.v is null and a.k < b.k", &|a, b| {
            int(a, "v").is_none() && less(int(a, "k"), int(b, "k"))
        }),
        ("b.t is not null and b.k < a.k", &|a, b| {
            b["t"].is_string() && less(int(b, "k"), int(a, "k"))
        }),
        ("a.v != b.v", &|a, b| {
            int(a, "v").zip(int(b, "v")).is_some_and(|(a, b)| a != b)
        }),
        ("a.v = 3 or b.v = 3", &|a, b| {
            int(a, "v") == Some(3) || int(b, "v") == Some(3)
        }),
        // Both tables have a `v`, and the name alone is the right one's. `s` is in the left one only.
        ("v = 3 and s = 'x'", &|a, b| int(b, "v") == Some(3) && a["s"] == "x"),
        ("a.k + 5 > b.k and b.id in (12, 14)", &|a, b| {
            less(int(b, "k"), int(a, "k").map(|k| k + 5)) && [12, 14].contains(&int(b, "id").unwrap())
        }),
    ];
    for (condition, passes) in conditions {
        let pair = |a: &Value, b: &Value| json!({"x": a["id"], "y": b["id"], "v": b["v"], "s": a["s"]});
        let list = "a.id as x, b.id as y, v, s";
        let mut inner = Vec::new();
        let (mut left, mut right, mut full) = (Vec::new(), Vec::new(), Vec::new());
        for a in &a_rows {
            let matches: Vec<Value> = b_rows.iter().filter(|b| passes(a, b)).map(|b| pair(a, b)).collect();
            inner.extend(matches.iter().cloned());
            // A row without a partner keeps its own `v`.
            let alone = matches
                .is_empty()
                .then(|| json!({"x": a["id"], "y": null, "v": a["v"], "s": a["s"]}));
            left.extend(matches.into_iter().chain(alone));
        }
        full.extend(left.iter().cloned());
        for b in &b_rows {
            let matches: Vec<Value> = a_rows.iter().filter(|a| passes(a, b)).map(|a| pair(a, b)).collect();
            if matches.is_empty() {
                full.push(json!({"x": null, "y": b["id"], "v": b["v"], "s": null}));
                right.push(json!({"x": null, "y": b["id"], "v": b["v"], "s": null}));
            }
            right.extend(matches);
        }
        for (from, expected) in [
            (format!("a, b where {condition}"), &inner),
            (format!("a cross join b where {condition}"), &inner),
            (format!("a join b on {condition}"), &inner),
            (format!("a left join b on {condition}"), &left),
            (format!("a right join b on {condition}"), &right),
            (format!("a full join b on {condition}"), &full),
        ] {
            let sql = format!("select {list} from {from}");
            // `MISSING` is left out of a row; this compares it as NULL.
            let mut found = rows(query(&a, &sql), &sql);
            for row in &mut found {
                for name in ["x", "y", "v", "s"] {
                    row.as_object_mut().unwrap().entry(name).or_insert(Value::Null);
                }
            }
            assert_eq!(&found, expected, "{sql}");
        }
    }

    // `a.k < b.k` fails for the text in the last row. A condition before it that is false for the
    // row hides that. One that is unknown does not, nor does one that comes after it.
    for (v, sql, fails) in [
        ("5", "select a.id as x from a, b where a.v = 3 and a.k < b.k", false),
        ("null", "select a.id as x from a, b where a.v = 3 and a.k < b.k", true),
        ("3", "select a.id as x from a, b where a.v = 3 and a.k < b.k", true),
        ("5", "select a.id as x from a, b where a.k < b.k and a.v = 3", true),
        (
            "5",
            "select a.id as x from a left join b on a.v = 3 and a.k < b.k",
            false,
        ),
        (
            "5",
            "select a.id as x from a left join b on a.k < b.k and a.v = 3",
            true,
        ),
        (
            "5",
            "select a.id as x from a full join b on a.k < b.k and a.v = 3",
            true,
        ),
        (
            "5",
            "select a.id as x from a right join b on a.k < b.k and a.v = 3",
            true,
        ),
        // The same holds for conditions on one table each, in either order.
        ("5", "select a.id as x from a, b where a.v > 3 and a.k > 1", true),
        ("2", "select a.id as x from a, b where a.v > 3 and a.k > 1", false),
        (
            "2",
            "select a.id as x from a left join b on a.v > 3 and b.k > 1 and a.k > 1",
            false,
        ),
        (
            "null",
            "select a.id as x from a, b where a.v > 3 and b.k > 1 and a.k > 1",
            true,
        ),
        ("5", "select a.id as x from a, b where b.id > 99 and a.k > 1", false),
        (
            "5",
            "select a.id as x from a right join b on b.id > 99 and a.k > 1",
            false,
        ),
        ("5", "select a.id as x from a, b where b.k > 39 and a.k > 1", true),
        // `b.v` is NULL in one row, so this is unknown there.
        ("5", "select a.id as x from a, b where b.v > 99 and a.k > 1", true),
        ("5", "select a.id as x from a full join b on b.v > 99 and a.k > 1", true),
    ] {
        let bad = dir.path().join("bad.jsonl");
        fs::write(
            &bad,
            format!("{}{{\"id\":9,\"v\":{v},\"k\":\"ten\"}}\n", lines(&a_rows)),
        )
        .unwrap();
        let out = query(&bad, sql);
        assert_eq!(out.status.success(), !fails, "v={v}: {sql}");
        assert!(
            !fails || String::from_utf8_lossy(&out.stderr).contains("type"),
            "v={v}: {sql}"
        );
    }

    // LIMIT reads the left table no further than it has to, with a filter on it too.
    let cut = dir.path().join("cut.jsonl");
    fs::write(&cut, lines(&a_rows) + "not json\n").unwrap();
    for condition in ["a.v = 3", "a.v = 3 and b.v = 4", "a.v = 3 and a.k < b.k"] {
        let sql = format!("select a.id as x, b.id as y from a, b where {condition} limit 2");
        assert_eq!(rows(query(&cut, &sql), &sql).len(), 2, "{sql}");
        let all = format!("select a.id as x, b.id as y from a, b where {condition}");
        assert!(!query(&cut, &all).status.success(), "{all}");
    }

    // The plan says where a condition is tested.
    for (condition, below, above) in [
        ("a.v = 3 and b.v = 4", 2, 0),
        ("a.v = 3 and a.k < b.k", 1, 1),
        ("a.k < b.k and a.v = 3", 0, 1),
    ] {
        let sql = format!("select a.id as x from a, b where {condition}");
        let tables = [format!("a:jsonl={}", a.display()), format!("b:jsonl={}", b.display())];
        let out = run_cli(&["explain", "--table", &tables[0], "--table", &tables[1], &sql], None);
        let plan = String::from_utf8(out.stdout).unwrap();
        let (top, bottom) = plan.rsplit_once("CrossJoin").unwrap_or_else(|| panic!("{sql}\n{plan}"));
        let filters = (bottom.matches("Filter(").count(), top.matches("Filter(").count());
        assert_eq!(filters, (below, above), "{sql}\n{plan}");
    }
}

#[test]
fn join_pure_prefix_pushdown_and_three_table_comma_join_hash_extraction() {
    let dir = tempdir().unwrap();
    let a = dir.path().join("a.jsonl");
    let b = dir.path().join("b.jsonl");
    let c = dir.path().join("c.jsonl");

    let a_bytes = concat!(
        "{\"id\":1,\"status\":500,\"lat\":150}\n",
        "{\"id\":2,\"status\":200,\"lat\":\"bad\"}\n",
        "{\"id\":3,\"status\":500,\"lat\":50}\n",
    )
    .as_bytes();
    let b_bytes = concat!(
        "{\"id\":1,\"tier\":\"vip\"}\n",
        "{\"id\":2,\"tier\":\"free\"}\n",
        "{\"id\":3,\"tier\":\"vip\"}\n",
    )
    .as_bytes();
    let c_bytes = concat!(
        "{\"id\":1,\"region\":\"us\"}\n",
        "{\"id\":2,\"region\":\"eu\"}\n",
        "{\"id\":3,\"region\":\"ap\"}\n",
    )
    .as_bytes();
    fs::write(&a, a_bytes).unwrap();
    fs::write(&b, b_bytes).unwrap();
    fs::write(&c, c_bytes).unwrap();

    // 1. Pure prefix ahead of fallible `a.lat > 100`: `status = 200` with `lat = "bad"` must
    //    short-circuit to FALSE (succeeding with id=1), and EXPLAIN must push semi-filters
    //    below the HashJoin while retaining the full predicate above.
    let semi_sql = "select a.id, b.tier from a inner join b on a.id = b.id where a.status = 500 and b.tier = 'vip' and a.lat > 100";
    let explain = run_cli(
        &[
            "explain",
            "--table",
            &format!("a:jsonl={}", a.display()),
            "--table",
            &format!("b:jsonl={}", b.display()),
            semi_sql,
        ],
        None,
    );
    assert!(explain.status.success(), "{}", String::from_utf8_lossy(&explain.stderr));
    let plan = String::from_utf8_lossy(&explain.stdout);
    let join_pos = plan.find("HashJoin").expect("expected HashJoin in plan");
    assert!(
        plan[join_pos..].contains("Filter"),
        "expected pushed semi-filter below HashJoin, got:\n{plan}"
    );
    let oracle = run_join_row_oracle("a", a_bytes, &[("b", &b)], semi_sql, "json");
    assert!(oracle.status.success(), "{}", String::from_utf8_lossy(&oracle.stderr));
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&oracle.stdout).unwrap(),
        serde_json::json!([{"id": 1, "tier": "vip"}])
    );
    for threads in [1, 4] {
        let out = run_join_files(&[("a", &a), ("b", &b)], semi_sql, threads, "json");
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
        assert_eq!(out.stdout, oracle.stdout);
    }

    // 2. UNKNOWN AND error must STILL fail when `a.status` is NULL and `a.lat` is `"bad"`,
    //    proving the pushed semi-filter (`status = 500 OR status IS NULL`) preserves NULL rows.
    let a_null = dir.path().join("a_null.jsonl");
    let a_null_bytes = b"{\"id\":1,\"status\":null,\"lat\":\"bad\"}\n";
    fs::write(&a_null, a_null_bytes).unwrap();
    for threads in [1, 4] {
        let err_out = run_join_files(&[("a", &a_null), ("b", &b)], semi_sql, threads, "json");
        assert!(
            !err_out.status.success(),
            "UNKNOWN AND TypeMismatch must fail (threads={threads}), got stdout={}",
            String::from_utf8_lossy(&err_out.stdout)
        );
    }

    // 3. Strictly two-valued `a.status IS NOT NULL` ahead of `a.lat > 100` DOES drop NULL rows
    //    before the join, so `status = null, lat = "bad"` succeeds with empty output.
    let two_val_sql =
        "select a.id, b.tier from a inner join b on a.id = b.id where a.status is not null and a.lat > 100";
    let two_val_oracle = run_join_row_oracle("a", a_null_bytes, &[("b", &b)], two_val_sql, "json");
    assert!(
        two_val_oracle.status.success(),
        "{}",
        String::from_utf8_lossy(&two_val_oracle.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&two_val_oracle.stdout).unwrap(),
        serde_json::json!([])
    );
    for threads in [1, 4] {
        let out = run_join_files(&[("a", &a_null), ("b", &b)], two_val_sql, threads, "json");
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
        assert_eq!(out.stdout, two_val_oracle.stdout);
    }

    // 4. Three-table comma join extracts both equi-predicates into left-deep HashJoins (no CrossJoin).
    let comma3_sql = "select a.id, b.tier, c.region from a, b, c where a.id = b.id and b.id = c.id and a.status = 500 order by a.id asc";
    let explain3 = run_cli(
        &[
            "explain",
            "--table",
            &format!("a:jsonl={}", a.display()),
            "--table",
            &format!("b:jsonl={}", b.display()),
            "--table",
            &format!("c:jsonl={}", c.display()),
            comma3_sql,
        ],
        None,
    );
    assert!(
        explain3.status.success(),
        "{}",
        String::from_utf8_lossy(&explain3.stderr)
    );
    let plan3 = String::from_utf8_lossy(&explain3.stdout);
    assert_eq!(
        plan3.matches("HashJoin").count(),
        2,
        "expected two HashJoin nodes for 3-table comma join, got:\n{plan3}"
    );
    assert!(
        !plan3.contains("CrossJoin"),
        "unexpected CrossJoin in 3-table equi comma join:\n{plan3}"
    );

    let oracle3 = run_join_row_oracle("a", a_bytes, &[("b", &b), ("c", &c)], comma3_sql, "json");
    assert!(oracle3.status.success(), "{}", String::from_utf8_lossy(&oracle3.stderr));
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&oracle3.stdout).unwrap(),
        serde_json::json!([
            {"id": 1, "tier": "vip", "region": "us"},
            {"id": 3, "tier": "vip", "region": "ap"}
        ])
    );
    for threads in [1, 4] {
        let out = run_join_files(&[("a", &a), ("b", &b), ("c", &c)], comma3_sql, threads, "json");
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
        assert_eq!(out.stdout, oracle3.stdout);
    }
}

#[test]
fn parallel_full_outer_join_probe_matches_row_oracle_across_sinks() {
    use std::fmt::Write as _;
    let dir = tempdir().unwrap();
    let a_big = dir.path().join("a_big.jsonl");
    let b = dir.path().join("b.jsonl");
    let empty = dir.path().join("empty.jsonl");
    let empty_gz = dir.path().join("empty.jsonl.gz");
    fs::write(&empty, b"").unwrap();
    // Valid empty gzip member so ChunkedStreamSource runs the parallel pipeline with 0 morsels.
    fs::write(
        &empty_gz,
        [
            0x1f, 0x8b, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x03, 0x03, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00,
        ],
    )
    .unwrap();

    // Generate 4,000 rows in `a_buf` (for the fast stdin row oracle) and an identical >16 MiB
    // padded copy in `a_big` so `a_big` crosses PARALLEL_THRESHOLD and genuinely exercises
    // multi-morsel parallel probing across MorselStreamingStream / MorselAggregateStream / MorselTopNStream.
    let mut a_buf = String::with_capacity(256 * 1024);
    let mut b_buf = String::with_capacity(64 * 1024);
    let pad = "p".repeat(4_300);
    {
        let file = File::create(&a_big).unwrap();
        let mut w = BufWriter::with_capacity(256 * 1024, file);
        for i in 0..4_000i64 {
            if i % 13 == 0 {
                writeln!(a_buf, "{{\"id\":null,\"av\":{i},\"tag\":\"a-{}\"}}", i % 5).unwrap();
                writeln!(
                    w,
                    "{{\"id\":null,\"av\":{i},\"tag\":\"a-{}\",\"pad\":\"{pad}\"}}",
                    i % 5
                )
                .unwrap();
            } else if i % 17 == 0 {
                writeln!(a_buf, "{{\"av\":{i},\"tag\":\"missing-id\"}}").unwrap();
                writeln!(w, "{{\"av\":{i},\"tag\":\"missing-id\",\"pad\":\"{pad}\"}}").unwrap();
            } else {
                writeln!(a_buf, "{{\"id\":{},\"av\":{i},\"tag\":\"a-{}\"}}", i * 2, i % 5).unwrap();
                writeln!(
                    w,
                    "{{\"id\":{},\"av\":{i},\"tag\":\"a-{}\",\"pad\":\"{pad}\"}}",
                    i * 2,
                    i % 5
                )
                .unwrap();
            }
        }
        w.flush().unwrap();
    }
    assert!(fs::metadata(&a_big).unwrap().len() >= 16 * 1024 * 1024);
    for j in 0..600i64 {
        if j % 11 == 0 {
            writeln!(b_buf, "{{\"id\":null,\"bv\":{j},\"tag\":\"b-null\"}}").unwrap();
        } else {
            // Even keys match `a`, odd keys are unmatched right rows.
            let key = if j % 2 == 0 { j * 2 } else { j * 2 + 1 };
            writeln!(b_buf, "{{\"id\":{key},\"bv\":{j},\"tag\":\"b-{}\"}}", j % 7).unwrap();
        }
    }
    fs::write(&b, &b_buf).unwrap();

    let queries = [
        // 1. Streaming sink
        "select a.id as aid, b.id as bid, a.av, b.bv, tag from a full outer join b on a.id = b.id",
        // 2. Streaming sink with LIMIT cutting into probe phase vs unmatched-right phase
        "select a.id as aid, b.id as bid from a full outer join b on a.id = b.id limit 20",
        "select a.id as aid, b.id as bid from a full outer join b on a.id = b.id limit 4050",
        // 3. Streaming sink with post-join filter
        "select a.id as aid, b.id as bid, b.bv from a full outer join b on a.id = b.id where b.bv is not null",
        // 4. Aggregate sink (MorselAggregateStream)
        "select count(*) as total, count(a.av) as ca, count(b.bv) as cb, sum(a.av) as sa, sum(b.bv) as sb from a full outer join b on a.id = b.id",
        "select b.tag as bt, count(*) as n from a full outer join b on a.id = b.id group by b.tag order by bt asc",
        // 5. Top-N sink (MorselTopNStream) with tie-breaking across probe & unmatched right rows
        "select a.id as aid, b.id as bid, b.bv from a full outer join b on a.id = b.id order by b.bv desc, aid asc limit 25",
    ];

    for sql in queries {
        let oracle = run_join_row_oracle("a", a_buf.as_bytes(), &[("b", &b)], sql, "json");
        assert!(
            oracle.status.success(),
            "row oracle failed for `{sql}`: {}",
            String::from_utf8_lossy(&oracle.stderr)
        );
        for threads in [1, 4] {
            let out = run_join_files(&[("a", &a_big), ("b", &b)], sql, threads, "json");
            assert!(
                out.status.success(),
                "batch threads={threads} failed for `{sql}`: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            assert_eq!(
                out.stdout, oracle.stdout,
                "parallel FULL OUTER JOIN mismatch for `{sql}` (threads={threads})"
            );
        }
    }

    // 6. Verify `explain --analyze` runs MorselStreamingStream / MorselAggregateStream / MorselTopNStream on 4T.
    for (sql, expected_op) in [
        (
            "select a.id as aid, b.id as bid from a full outer join b on a.id = b.id",
            "MorselStreamingStream",
        ),
        (
            "select count(*) as n from a full outer join b on a.id = b.id",
            "MorselAggregateStream",
        ),
        (
            "select a.id as aid, b.id as bid from a full outer join b on a.id = b.id order by bid asc limit 10",
            "MorselTopNStream",
        ),
    ] {
        let analyze = run_cli(
            &[
                "explain",
                "--analyze",
                "--threads",
                "4",
                "--table",
                &format!("a:jsonl={}", a_big.display()),
                "--table",
                &format!("b:jsonl={}", b.display()),
                sql,
            ],
            None,
        );
        assert!(analyze.status.success(), "{}", String::from_utf8_lossy(&analyze.stderr));
        let text = String::from_utf8_lossy(&analyze.stdout);
        assert!(
            text.contains(expected_op),
            "expected {expected_op} in explain --analyze for `{sql}`, got:\n{text}"
        );
    }

    // 7. Empty left input (both plain and compressed 0-morsel parallel) MUST still emit all
    //    unmatched right rows across streaming, aggregate, and top-N.
    for sql in [
        "select a.id as aid, b.id as bid, b.bv from a full outer join b on a.id = b.id limit 10",
        "select count(*) as n, sum(b.bv) as sb from a full outer join b on a.id = b.id",
        "select b.id as bid, b.bv from a full outer join b on a.id = b.id order by b.bv asc limit 10",
    ] {
        let oracle = run_join_row_oracle("a", b"", &[("b", &b)], sql, "json");
        assert!(oracle.status.success());
        for empty_path in [&empty, &empty_gz] {
            for threads in [1, 4] {
                let out = run_join_files(&[("a", empty_path), ("b", &b)], sql, threads, "json");
                assert!(
                    out.status.success(),
                    "empty-left `{sql}` ({}) threads={threads}: {}",
                    empty_path.display(),
                    String::from_utf8_lossy(&out.stderr)
                );
                assert_eq!(
                    out.stdout,
                    oracle.stdout,
                    "empty-left `{sql}` ({}) threads={threads}",
                    empty_path.display()
                );
            }
        }
    }

    // 8. Residual evaluation error during a parallel probe morsel MUST fail the query and NOT
    //    proceed to emit unmatched right rows. Row i=400 (id=800) matches b (j=400, id=800).
    for sql in [
        "select a.id as aid, b.id as bid from a full outer join b on a.id = b.id and (case when a.av = 400 then regexp_like(a.tag, '[') else true end)",
        "select count(*) as n from a full outer join b on a.id = b.id and (case when a.av = 400 then regexp_like(a.tag, '[') else true end)",
        "select a.id as aid, b.id as bid from a full outer join b on a.id = b.id and (case when a.av = 400 then regexp_like(a.tag, '[') else true end) order by bid asc limit 10",
    ] {
        for threads in [1, 4] {
            let out = run_join_files(&[("a", &a_big), ("b", &b)], sql, threads, "json");
            assert!(
                !out.status.success(),
                "expected residual error for `{sql}` threads={threads}, stdout={}",
                String::from_utf8_lossy(&out.stdout)
            );
        }
    }
}

#[test]
fn three_table_using_rejects_ambiguity_and_preserves_chained_using() {
    let dir = tempdir().unwrap();
    let it = dir.path().join("it.jsonl");
    let a_full = dir.path().join("af.jsonl");
    let b_full = dir.path().join("bf.jsonl");
    let c_full = dir.path().join("cf.jsonl");
    let it_bytes = b"{\"id\":2,\"k\":1}\n{\"id\":1,\"k\":2}\n";
    let af_bytes = b"{\"id\":1,\"av\":\"a1\"}\n{\"id\":2,\"av\":\"a2\"}\n";
    let bf_bytes = b"{\"id\":2,\"bv\":\"b2\"}\n{\"id\":3,\"bv\":\"b3\"}\n";
    let cf_bytes = b"{\"id\":1,\"cv\":\"c1\"}\n{\"id\":3,\"cv\":\"c3\"}\n{\"id\":4,\"cv\":\"c4\"}\n";
    fs::write(&it, it_bytes).unwrap();
    fs::write(&a_full, af_bytes).unwrap();
    fs::write(&b_full, bf_bytes).unwrap();
    fs::write(&c_full, cf_bytes).unwrap();
    let it_arg = format!("it:jsonl={}", it.display());

    // Ambiguous three-table `USING` after `ON` or a different `USING` column fails regardless of alias spelling.
    for sql in [
        "select a.id as l, z.id as r, c.id as matched from it a join it z on a.id <> z.id join it c using (id)",
        "select z.id as l, a.id as r, c.id as matched from it z join it a on z.id <> a.id join it c using (id)",
        "select c.id from it a join it z using (k) join it c using (id)",
        "select c.id from it a cross join it z join it c using (id)",
    ] {
        let out = run_cli(&["query", "--output", "json", "--table", &it_arg, sql], None);
        assert!(
            !out.status.success(),
            "expected ambiguous USING error for `{sql}`, got: {}",
            String::from_utf8_lossy(&out.stdout)
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("ambiguous"),
            "expected `ambiguous` in `{sql}`: {stderr}"
        );
    }

    // Chained `INNER JOIN USING` and `FULL OUTER JOIN USING` succeed and stay invariant under alias renaming.
    for (q1, q2) in [
        (
            "select a.id as l, z.id as r, c.id as m from it a join it z using (id) join it c using (id) order by m asc",
            "select z.id as l, a.id as r, c.id as m from it z join it a using (id) join it c using (id) order by m asc",
        ),
        (
            "select a.id as l, z.id as r, c.id as m from it a left join it z using (id, k) join it c using (id) order by m asc",
            "select z.id as l, a.id as r, c.id as m from it z left join it a using (id, k) join it c using (id) order by m asc",
        ),
    ] {
        let r1 = run_join_files(&[("it", &it)], q1, 1, "json");
        let r2 = run_join_files(&[("it", &it)], q2, 1, "json");
        assert!(r1.status.success(), "{}", String::from_utf8_lossy(&r1.stderr));
        assert!(r2.status.success(), "{}", String::from_utf8_lossy(&r2.stderr));
        assert_eq!(r1.stdout, r2.stdout);
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&r1.stdout).unwrap(),
            serde_json::json!([{"l": 1, "r": 1, "m": 1}, {"l": 2, "r": 2, "m": 2}])
        );
    }

    let full_q1 = "select coalesce(a.id, z.id, c.id) as k, a.av, z.bv, c.cv from af a full outer join bf z using (id) full outer join cf c using (id) order by k asc";
    let full_q2 = "select coalesce(z.id, a.id, c.id) as k, z.av, a.bv, c.cv from af z full outer join bf a using (id) full outer join cf c using (id) order by k asc";
    let fr1 = run_join_files(&[("af", &a_full), ("bf", &b_full), ("cf", &c_full)], full_q1, 1, "json");
    let fr2 = run_join_files(&[("af", &a_full), ("bf", &b_full), ("cf", &c_full)], full_q2, 1, "json");
    let fro = run_join_row_oracle("af", af_bytes, &[("bf", &b_full), ("cf", &c_full)], full_q1, "json");
    assert!(fr1.status.success(), "{}", String::from_utf8_lossy(&fr1.stderr));
    assert_eq!(fr1.stdout, fr2.stdout);
    assert_eq!(fr1.stdout, fro.stdout);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&fr1.stdout).unwrap(),
        serde_json::json!([
            {"k": 1, "av": "a1", "bv": null, "cv": "c1"},
            {"k": 2, "av": "a2", "bv": "b2", "cv": null},
            {"k": 3, "av": null, "bv": "b3", "cv": "c3"},
            {"k": 4, "av": null, "bv": null, "cv": "c4"},
        ])
    );
}

/// Runs `sql` over the tables `a` to `d` with their files in `dir`: on one thread and on eight, with
/// each table in turn from `stdin`, and with joins that spill. Every run has to agree.
fn run_abcd(dir: &Path, sql: &str) -> Result<serde_json::Value, String> {
    let tables: Vec<(&str, std::path::PathBuf)> = ["a", "b", "c", "d"]
        .into_iter()
        .map(|name| (name, dir.join(format!("{name}.jsonl"))))
        .collect();
    let run = |threads: &str, piped: Option<&str>, spill: bool| {
        let mut args: Vec<String> = ["query", "--output", "json", "--threads", threads]
            .map(String::from)
            .to_vec();
        for (name, path) in &tables {
            let source = if piped == Some(*name) {
                "stdin".to_string()
            } else {
                path.display().to_string()
            };
            args.extend(["--table".to_string(), format!("{name}:jsonl={source}")]);
        }
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
        if spill {
            args.extend(["--max-memory", "4MiB"].map(String::from));
            cmd.env("LOGQ_SPILL_JOIN_ROWS", "1");
        }
        args.push(sql.to_string());
        let input = piped.map(|name| fs::read(dir.join(format!("{name}.jsonl"))).unwrap());
        let args: Vec<&str> = args.iter().map(String::as_str).collect();
        let out = run_cli_with_cmd(cmd, &args, input.as_deref());
        if out.status.success() {
            Ok(serde_json::from_slice(&out.stdout).unwrap())
        } else {
            Err(String::from_utf8_lossy(&out.stderr).into_owned())
        }
    };
    let first = run("1", None, false);
    assert_eq!(run("8", None, false), first, "8 threads: {sql}");
    assert_eq!(run("1", None, true), first, "spilled: {sql}");
    for (name, _) in &tables {
        if sql.contains(&format!("{name}.id")) {
            assert_eq!(run("1", Some(name), false), first, "`{name}` from stdin: {sql}");
        }
    }
    first
}

fn write_abcd(dir: &Path) {
    for (name, rows) in [
        (
            "a",
            "{\"id\":1,\"x\":10,\"items\":[1,5]}\n{\"id\":2,\"x\":20,\"items\":[]}\n",
        ),
        ("b", "{\"id\":1,\"y\":100}\n"),
        ("c", "{\"id\":1,\"z\":7}\n{\"id\":5,\"z\":8}\n"),
        ("d", "{\"id\":5,\"w\":0}\n{\"id\":6,\"w\":1}\n"),
    ] {
        fs::write(dir.join(format!("{name}.jsonl")), rows).unwrap();
    }
}

/// `a, b RIGHT JOIN c ON p` is `a, (b RIGHT JOIN c ON p)`: a `JOIN` binds tighter than a comma. The
/// rows are DuckDB's, in the order of the tables before the comma, then of the joined ones.
#[test]
fn join_binds_tighter_than_comma() {
    use serde_json::json;
    let dir = tempdir().unwrap();
    write_abcd(dir.path());
    let abc = "a.id as a, b.id as b, c.id as c";
    let abcd = "a.id as a, b.id as b, c.id as c, d.id as d";
    let n = json!(null);

    for (select, from, expected) in [
        // One equality is a hash join, and an order is a nested loop.
        (
            abc,
            "a, b right join c on b.id = c.id",
            json!([[1, 1, 1], [1, n, 5], [2, 1, 1], [2, n, 5]]),
        ),
        (
            abc,
            "a, b full join c on b.id = c.id",
            json!([[1, 1, 1], [1, n, 5], [2, 1, 1], [2, n, 5]]),
        ),
        (
            abc,
            "a, b right join c on b.id > c.id",
            json!([[1, n, 1], [1, n, 5], [2, n, 1], [2, n, 5]]),
        ),
        (
            abc,
            "a, b full join c on b.id > c.id",
            json!([[1, 1, n], [1, n, 1], [1, n, 5], [2, 1, n], [2, n, 1], [2, n, 5]]),
        ),
        // `USING` reads the tables of its own join, so `a.id` does not make it ambiguous.
        (
            abc,
            "a, b right join c using (id)",
            json!([[1, 1, 1], [1, n, 5], [2, 1, 1], [2, n, 5]]),
        ),
        (abc, "a, b join c using (id)", json!([[1, 1, 1], [2, 1, 1]])),
        (abc, "a, b left join c using (id)", json!([[1, 1, 1], [2, 1, 1]])),
        // Joins, commas and `CROSS JOIN` before and after it.
        (
            abcd,
            "a, b right join c on b.id = c.id left join d on c.id = d.id",
            json!([[1, 1, 1, n], [1, n, 5, 5], [2, 1, 1, n], [2, n, 5, 5]]),
        ),
        (
            abcd,
            "a, b right join c on b.id = c.id full join d on c.id = d.id",
            json!([
                [1, 1, 1, n],
                [1, n, 5, 5],
                [1, n, n, 6],
                [2, 1, 1, n],
                [2, n, 5, 5],
                [2, n, n, 6]
            ]),
        ),
        (
            abcd,
            "a, b cross join d right join c on b.id = c.id and d.id = 6",
            json!([[1, 1, 1, 6], [1, n, 5, n], [2, 1, 1, 6], [2, n, 5, n]]),
        ),
        (
            abcd,
            "a, d, b right join c on b.id = c.id",
            json!([
                [1, 1, 1, 5],
                [1, n, 5, 5],
                [1, 1, 1, 6],
                [1, n, 5, 6],
                [2, 1, 1, 5],
                [2, n, 5, 5],
                [2, 1, 1, 6],
                [2, n, 5, 6]
            ]),
        ),
        (
            abcd,
            "a, b right join c on b.id = c.id, d",
            json!([
                [1, 1, 1, 5],
                [1, 1, 1, 6],
                [1, n, 5, 5],
                [1, n, 5, 6],
                [2, 1, 1, 5],
                [2, 1, 1, 6],
                [2, n, 5, 5],
                [2, n, 5, 6]
            ]),
        ),
        (
            abcd,
            "a full join b on a.id = b.id, c right join d on c.id = d.id",
            json!([[1, 1, 5, 5], [1, 1, n, 6], [2, n, 5, 5], [2, n, n, 6]]),
        ),
        // A condition and a grouping above it.
        (
            abc,
            "a, b right join c on b.id = c.id where a.id = 2 and b.id is null",
            json!([[2, n, 5]]),
        ),
        (
            "a.id as a, count(b.id) as n, count(*) as m",
            "a, b right join c on b.id = c.id group by a.id",
            json!([[1, 1, 2], [2, 1, 2]]),
        ),
        // Unlike a comma, `CROSS JOIN` is a join as the others are: left to right.
        (
            abc,
            "a cross join b right join c on b.id = c.id",
            json!([[1, 1, 1], [2, 1, 1], [n, n, 5]]),
        ),
    ] {
        let sql = format!("select {select} from {from}");
        let rows = run_abcd(dir.path(), &sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
        let values: Vec<Vec<&serde_json::Value>> = rows
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row.as_object().unwrap().values().collect())
            .collect();
        assert_eq!(json!(values), expected, "{sql}");
    }

    // All columns, in the order of the tables.
    let star = run_abcd(
        dir.path(),
        "select * from (select id as aid from a) as p, (select id as bid from b) as q right join \
         (select id as cid from c) as r on q.bid = r.cid",
    );
    assert_eq!(
        serde_json::to_string(&star.unwrap()).unwrap(),
        "[{\"aid\":1,\"bid\":1,\"cid\":1},{\"aid\":1,\"bid\":null,\"cid\":5},\
         {\"aid\":2,\"bid\":1,\"cid\":1},{\"aid\":2,\"bid\":null,\"cid\":5}]"
    );
}

/// The `ON` of a `RIGHT` or `FULL JOIN` cannot read a table before the comma, which is joined later.
/// An inner or a left join can: joined left to right, it returns the same rows.
#[test]
fn tables_before_a_comma_in_on_and_lateral_unnest() {
    use serde_json::json;
    let dir = tempdir().unwrap();
    write_abcd(dir.path());

    for (from, table) in [
        ("a, b right join c on a.id = c.id", "`a.id`"),
        ("a, b full join c on b.id = c.id and a.x > c.z", "`a.x`"),
        ("a, b join d on a.id = d.id right join c on b.id = c.id", "`a.id`"),
        (
            "a, d, b left join c on b.id = c.id full join d as e on d.w = e.w",
            "`d.w`",
        ),
    ] {
        let error = run_abcd(dir.path(), &format!("select a.id, b.id, c.id from {from}")).unwrap_err();
        assert!(
            error.contains(table) && error.contains("comma"),
            "{from}: the error should name {table}: {error}"
        );
    }
    for from in [
        "a, a.items as i right join c on i = c.id",
        "a, a.items as i join b on i = b.id full join c on i = c.id",
        "a, b left join a.items as i on true right join c on i = c.id",
    ] {
        let error = run_abcd(dir.path(), &format!("select a.id, i, c.id from {from}")).unwrap_err();
        assert!(error.contains("lateral unnest"), "{from}: {error}");
    }

    for (sql, expected) in [
        (
            "select a.id as a, b.id as b, c.id as c from a, b left join c on a.id = c.id",
            json!([{"a": 1, "b": 1, "c": 1}, {"a": 2, "b": 1, "c": null}]),
        ),
        (
            "select a.id as a, b.id as b, c.id as c from a, b join c on a.id = c.id",
            json!([{"a": 1, "b": 1, "c": 1}]),
        ),
        (
            "select a.id as a, i, c.id as c from a, a.items as i left join c on i = c.id",
            json!([{"a": 1, "i": 1, "c": 1}, {"a": 1, "i": 5, "c": 5}]),
        ),
        // After the last `RIGHT` or `FULL JOIN`, the tables before the comma are back.
        (
            "select a.id as a, c.id as c, i from a, b right join c on b.id = c.id left join a.items as i on i = c.id",
            json!([
                {"a": 1, "c": 1, "i": 1},
                {"a": 1, "c": 5, "i": 5},
                {"a": 2, "c": 1, "i": null},
                {"a": 2, "c": 5, "i": null}
            ]),
        ),
    ] {
        assert_eq!(run_abcd(dir.path(), sql), Ok(expected), "{sql}");
    }
}

#[test]
fn hash_join_null_key_preserves_trailing_residual_errors_and_short_circuits_false() {
    let dir = tempdir().unwrap();
    let it = dir.path().join("it.jsonl");
    let bad_null = dir.path().join("bad_null.jsonl");
    let bad_miss = dir.path().join("bad_miss.jsonl");
    let bad_false = dir.path().join("bad_false.jsonl");
    let it_bytes = b"{\"id\":2}\n{\"id\":1}\n";
    fs::write(&it, it_bytes).unwrap();
    fs::write(&bad_null, b"{\"id\":null,\"s\":\"invalid\"}\n").unwrap();
    fs::write(&bad_miss, b"{\"s\":\"invalid\"}\n").unwrap();
    fs::write(&bad_false, b"{\"id\":999,\"s\":\"invalid\"}\n").unwrap();

    // `NULL`/`MISSING` join key produces UNKNOWN, so trailing `CAST(bad.s AS int) = 1` must raise Type Mismatch
    // identically to `(it.id = bad.id OR FALSE) AND CAST(bad.s AS int) = 1`.
    for bad in [&bad_null, &bad_miss] {
        for sql in [
            "select it.id from it join bad on it.id = bad.id and cast(bad.s as int) = 1",
            "select it.id from it join bad on (it.id = bad.id or false) and cast(bad.s as int) = 1",
            "select it.id from it left join bad on it.id = bad.id and cast(bad.s as int) = 1",
            "select it.id from it right join bad on it.id = bad.id and cast(bad.s as int) = 1",
            "select it.id from it full outer join bad on it.id = bad.id and cast(bad.s as int) = 1",
            "select it.id from it, bad where it.id = bad.id and cast(bad.s as int) = 1",
        ] {
            for threads in [1, 4] {
                let out = run_join_files(&[("it", &it), ("bad", bad)], sql, threads, "json");
                let stderr = String::from_utf8_lossy(&out.stderr);
                assert!(
                    !out.status.success() && stderr.contains("Type Mismatch"),
                    "expected Type Mismatch for `{sql}` threads={threads}, stdout={}, stderr={stderr}",
                    String::from_utf8_lossy(&out.stdout)
                );
            }
            let oracle = run_join_row_oracle("it", it_bytes, &[("bad", bad)], sql, "json");
            let oracle_err = String::from_utf8_lossy(&oracle.stderr);
            assert!(
                !oracle.status.success() && oracle_err.contains("Type Mismatch"),
                "oracle expected Type Mismatch for `{sql}`, stderr={oracle_err}"
            );
        }
    }

    // Definite non-null mismatch (`1 = 999` -> FALSE) still short-circuits and returns empty cleanly.
    let false_sql = "select it.id from it join bad on it.id = bad.id and cast(bad.s as int) = 1";
    for threads in [1, 4] {
        let out = run_join_files(&[("it", &it), ("bad", &bad_false)], false_sql, threads, "json");
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
        assert_eq!(out.stdout.trim_ascii(), b"[]");
    }
    let oracle = run_join_row_oracle("it", it_bytes, &[("bad", &bad_false)], false_sql, "json");
    assert!(oracle.status.success());
    assert_eq!(oracle.stdout.trim_ascii(), b"[]");

    // Explicit `IS NOT NULL` on both join keys keeps `HashJoin` and short-circuits NULL keys cleanly.
    let guarded_sql = "select it.id from it join bad on it.id = bad.id and it.id is not null and bad.id is not null and cast(bad.s as int) = 1";
    let explain = run_cli(
        &[
            "explain",
            "--table",
            &format!("it:jsonl={}", it.display()),
            "--table",
            &format!("bad:jsonl={}", bad_null.display()),
            guarded_sql,
        ],
        None,
    );
    assert!(explain.status.success());
    assert!(
        String::from_utf8_lossy(&explain.stdout).contains("HashJoin"),
        "expected guarded join to keep HashJoin:\n{}",
        String::from_utf8_lossy(&explain.stdout)
    );
    for bad in [&bad_null, &bad_miss] {
        let out = run_join_files(&[("it", &it), ("bad", bad)], guarded_sql, 1, "json");
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
        assert_eq!(out.stdout.trim_ascii(), b"[]");
    }
}

#[test]
fn join_using_rejects_duplicate_table_name_or_alias() {
    let dir = tempdir().unwrap();
    let it = dir.path().join("it.jsonl");
    let b = dir.path().join("b.jsonl");
    let c = dir.path().join("c.jsonl");
    fs::write(&it, b"{\"id\":2}\n{\"id\":1}\n").unwrap();
    fs::write(&b, b"{\"id\":1}\n{\"id\":3}\n").unwrap();
    fs::write(&c, b"{\"id\":1}\n{\"id\":2}\n").unwrap();

    for sql in [
        "select count(*) as n from it join it using(id)",
        "select count(*) as n from it left join it using(id)",
        "select id from it x join b x using(id)",
        "select id from it a join b c using(id) join b a using(id)",
        "select id from it join (select id from it) it using(id)",
    ] {
        let out = run_join_files(&[("it", &it), ("b", &b), ("c", &c)], sql, 1, "json");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            !out.status.success() && stderr.contains("specified more than once"),
            "expected duplicate alias error for `{sql}`, stdout={}, stderr={stderr}",
            String::from_utf8_lossy(&out.stdout)
        );
    }

    // Distinct aliases and chained USING keep matching accurately (including duplicates and NULLs).
    let out = run_join_files(
        &[("it", &it), ("b", &b)],
        "select count(*) as n from it a join it b using(id)",
        1,
        "json",
    );
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    assert_eq!(out.stdout.trim_ascii(), br#"[{"n":2}]"#);

    let out = run_join_files(
        &[("it", &it), ("b", &b), ("c", &c)],
        "select id from it a join b d using(id) join c e using(id) order by id",
        1,
        "json",
    );
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    assert_eq!(out.stdout.trim_ascii(), br#"[{"id":1}]"#);
}

#[test]
fn unguarded_hash_join_keeps_hash_algorithm_spill_and_absent_key_semantics() {
    let dir = tempdir().unwrap();
    let it = dir.path().join("it.jsonl");
    let b = dir.path().join("b.jsonl");
    let mut rows = String::new();
    for i in 0..1_000 {
        rows.push_str(&format!("{{\"id\":{i},\"v\":{}}}\n", i + 1));
    }
    fs::write(&it, &rows).unwrap();
    fs::write(&b, &rows).unwrap();
    let it_arg = format!("it:jsonl={}", it.display());
    let b_arg = format!("b:jsonl={}", b.display());

    // Both explicit JOIN ... ON and 2-table comma join with fallible residuals stay HashJoin
    // (not CrossJoin) and succeed under a tight 256 KiB budget via Grace spill.
    for sql in [
        "select count(*) as n from it a join b d on a.id = d.id and a.v >= d.v",
        "select count(*) as n from it a, b d where a.id = d.id and a.v >= d.v",
    ] {
        let explain = run_cli(&["explain", "--table", &it_arg, "--table", &b_arg, sql], None);
        assert!(explain.status.success(), "{}", String::from_utf8_lossy(&explain.stderr));
        let plan = String::from_utf8_lossy(&explain.stdout);
        assert!(
            plan.contains("HashJoin") && !plan.contains("CrossJoin"),
            "{sql}:\n{plan}"
        );

        let analyze = run_cli(
            &[
                "explain",
                "--analyze",
                "--threads",
                "1",
                "--table",
                &it_arg,
                "--table",
                &b_arg,
                sql,
            ],
            None,
        );
        assert!(analyze.status.success(), "{}", String::from_utf8_lossy(&analyze.stderr));
        let analyze_out = String::from_utf8_lossy(&analyze.stdout);
        assert!(
            analyze_out.contains("BatchHashJoinOperator"),
            "expected BatchHashJoinOperator for `{sql}`:\n{analyze_out}"
        );

        let budgeted = run_cli(
            &[
                "query",
                "--output",
                "json",
                "--threads",
                "1",
                "--max-memory",
                "256KiB",
                "--table",
                &it_arg,
                "--table",
                &b_arg,
                sql,
            ],
            None,
        );
        assert!(
            budgeted.status.success(),
            "256KiB failed for `{sql}`: {}",
            String::from_utf8_lossy(&budgeted.stderr)
        );
        assert_eq!(budgeted.stdout.trim_ascii(), br#"[{"n":1000}]"#);
    }

    // Absent-key error checks under forced Grace spill (both batch and row, 1 and 4 threads)
    // plus multi-key `UNKNOWN AND FALSE = FALSE` short-circuit and `LIMIT 1` error ordering.
    let small_l = dir.path().join("small_l.jsonl");
    let bad_after = dir.path().join("bad_after.jsonl");
    let bad_before = dir.path().join("bad_before.jsonl");
    let short_l = dir.path().join("short_l.jsonl");
    let short_r = dir.path().join("short_r.jsonl");
    fs::write(&small_l, b"{\"id\":1}\n").unwrap();
    fs::write(&bad_after, b"{\"id\":1,\"s\":\"1\"}\n{\"id\":null,\"s\":\"invalid\"}\n").unwrap();
    fs::write(
        &bad_before,
        b"{\"id\":null,\"s\":\"invalid\"}\n{\"id\":1,\"s\":\"1\"}\n",
    )
    .unwrap();
    fs::write(&short_l, b"{\"k\":1,\"m\":1}\n").unwrap();
    fs::write(&short_r, b"{\"k\":null,\"m\":2,\"s\":\"invalid\"}\n").unwrap();

    for spill in [false, true] {
        for use_star in [false, true] {
            let proj = if use_star { "*" } else { "a.id" };
            for join_kw in ["join", "left join", "right join", "full outer join"] {
                let sql = format!("select {proj} from a {join_kw} d on a.id = d.id and cast(d.s as int) = 1");
                for threads in [1usize, 4] {
                    let mut cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
                    if spill {
                        cmd.env("LOGQ_SPILL_JOIN_ROWS", "1");
                    } else {
                        cmd.env_remove("LOGQ_SPILL_JOIN_ROWS");
                    }
                    let out = cmd
                        .args([
                            "query",
                            "--output",
                            "json",
                            "--threads",
                            &threads.to_string(),
                            "--table",
                            &format!("a:jsonl={}", small_l.display()),
                            "--table",
                            &format!("d:jsonl={}", bad_after.display()),
                            &sql,
                        ])
                        .output()
                        .unwrap();
                    let stderr = String::from_utf8_lossy(&out.stderr);
                    assert!(
                        !out.status.success() && stderr.contains("Type Mismatch"),
                        "expected Type Mismatch (spill={spill}, star={use_star}, threads={threads}) `{sql}`, stderr={stderr}"
                    );
                }
            }

            // `LIMIT 1`: matching row before failing NULL row succeeds; failing NULL row first errors.
            let limit_sql = format!("select {proj} from a join d on a.id = d.id and cast(d.s as int) = 1 limit 1");
            for (rpath, expect_ok) in [(&bad_after, true), (&bad_before, false)] {
                let mut cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
                if spill {
                    cmd.env("LOGQ_SPILL_JOIN_ROWS", "1");
                } else {
                    cmd.env_remove("LOGQ_SPILL_JOIN_ROWS");
                }
                let out = cmd
                    .args([
                        "query",
                        "--output",
                        "json",
                        "--threads",
                        "1",
                        "--table",
                        &format!("a:jsonl={}", small_l.display()),
                        "--table",
                        &format!("d:jsonl={}", rpath.display()),
                        &limit_sql,
                    ])
                    .output()
                    .unwrap();
                let stderr = String::from_utf8_lossy(&out.stderr);
                if expect_ok {
                    assert!(
                        out.status.success(),
                        "expected LIMIT 1 success (spill={spill}, star={use_star}) `{limit_sql}`, stderr={stderr}"
                    );
                    let parsed: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
                    assert_eq!(parsed.as_array().unwrap().len(), 1);
                } else {
                    assert!(
                        !out.status.success() && stderr.contains("Type Mismatch"),
                        "expected LIMIT 1 Type Mismatch (spill={spill}, star={use_star}) `{limit_sql}`, stderr={stderr}"
                    );
                }
            }

            // Multi-key: `a.k = d.k` is UNKNOWN, `a.m = d.m` is FALSE -> short-circuits cleanly.
            let sc_sql = format!("select {proj} from a join d on a.k = d.k and a.m = d.m and cast(d.s as int) = 1");
            let mut cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
            if spill {
                cmd.env("LOGQ_SPILL_JOIN_ROWS", "1");
            } else {
                cmd.env_remove("LOGQ_SPILL_JOIN_ROWS");
            }
            let out = cmd
                .args([
                    "query",
                    "--output",
                    "json",
                    "--threads",
                    "1",
                    "--table",
                    &format!("a:jsonl={}", short_l.display()),
                    "--table",
                    &format!("d:jsonl={}", short_r.display()),
                    &sc_sql,
                ])
                .output()
                .unwrap();
            assert!(
                out.status.success() && out.stdout.trim_ascii() == b"[]",
                "expected short-circuit empty (spill={spill}, star={use_star}) `{sc_sql}`, stdout={}, stderr={}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            );
        }
    }
}

/// Heterogeneous / mixed-width `UNION ALL` inputs feeding a `JOIN`, aliased derived table, or CTE
/// must fall back to row execution instead of freezing batch `HashJoin` or `ScopedBatchStream`
/// metadata to the left branch's width/order (preventing panics, wrong join pairs, and miscomputed
/// qualified aggregates across default, parallel, and `--max-memory` runs).
#[test]
fn heterogeneous_union_in_join_and_qualified_aggregation_matches_row_oracle() {
    let dir = tempdir().unwrap();
    let it = dir.path().join("it.jsonl");
    let raw = b"{\"id\":1,\"x\":3,\"v\":[1,2]}\n{\"id\":2,\"x\":1,\"v\":[5]}\n";
    fs::write(&it, raw).unwrap();
    let it_arg = format!("it:jsonl={}", it.display());

    let union = "select * from (select id from it) t union all select x, id from it";
    let empty_left = "select * from (select id from it where false) t union all select x, id from it";
    let reordered = "select * from (select id, x from it) t union all select x, id from it";

    let queries = [
        format!("select u.id as a, b.id as b from it b join ({union}) u on u.id = b.id"),
        format!("select u.id as a, b.id as b from ({union}) u join it b on u.id = b.id"),
        format!("select u.id as a, b.id as b from it b left join ({union}) u on u.id = b.id"),
        format!("select u.id as a, b.id as b from it b right join ({union}) u on u.id = b.id"),
        format!("select u.id as a, b.id as b from it b full outer join ({union}) u on u.id = b.id"),
        format!("select u.id as a, b.id as b from ({reordered}) u join it b on u.id = b.id"),
        format!("select sum(id) as s, sum(u.id) as q from ({union}) u"),
        format!("select sum(id) as s, sum(u.id) as q from ({empty_left}) u"),
        format!("with u as ({union}) select sum(id) as s, sum(u.id) as q from u"),
        format!("with u as ({union}) select u.id from u where u.id = 1"),
        format!("select sum(u.id) as q from (({union}) intersect select id, x from it) u"),
        format!("select id, x from ({union}) u"),
        format!("select sum(id) as s, sum(x) as sx, count(*) as c from ({union}) u"),
    ];

    for sql in &queries {
        let mut oracle_cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
        oracle_cmd.env("LOGQ_STDIN_ROW_READER", "1");
        let oracle = run_cli_with_cmd(
            oracle_cmd,
            &[
                "query",
                "--output",
                "json",
                "--threads",
                "1",
                "--table",
                "it:jsonl=stdin",
                sql,
            ],
            Some(raw),
        );
        assert!(
            oracle.status.success(),
            "row oracle failed for `{sql}`: {}",
            String::from_utf8_lossy(&oracle.stderr)
        );
        let mut exp: Vec<serde_json::Value> = serde_json::from_slice(&oracle.stdout).unwrap();
        exp.sort_by_cached_key(|v| serde_json::to_string(v).unwrap());

        for threads in [1usize, 4] {
            for budget in [None, Some("256KiB")] {
                let mut cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
                cmd.env_remove("LOGQ_STDIN_ROW_READER");
                let t = threads.to_string();
                let mut args = vec!["query", "--output", "json", "--threads", &t];
                if let Some(mem) = budget {
                    args.extend(["--max-memory", mem]);
                }
                args.extend(["--table", &it_arg, sql]);
                let out = run_cli_with_cmd(cmd, &args, None);
                assert!(
                    out.status.success(),
                    "failed (threads={threads}, budget={budget:?}) `{sql}`: {}",
                    String::from_utf8_lossy(&out.stderr)
                );
                let mut got: Vec<serde_json::Value> = serde_json::from_slice(&out.stdout).unwrap();
                got.sort_by_cached_key(|v| serde_json::to_string(v).unwrap());
                assert_eq!(got, exp, "mismatch (threads={threads}, budget={budget:?}) `{sql}`");
            }
        }
    }
}

/// Regression 2.1: bare and mixed qualified/bare nested paths on joined right (and FULL left)
/// tables must resolve across INNER, LEFT, RIGHT, FULL, and comma joins, plus WHERE/GROUP BY.
#[test]
fn join_bare_nested_paths_resolve_across_all_join_types() {
    let dir = tempfile::tempdir().unwrap();
    let a = dir.path().join("a.jsonl");
    let b = dir.path().join("b.jsonl");
    let l = dir.path().join("l.jsonl");
    let a_raw = "{\"id\":1,\"o\":{\"q\":\"x\",\"p\":1}}\n{\"id\":2,\"o\":{\"q\":\"y\",\"p\":2}}\n{\"id\":3,\"o\":{\"q\":\"z\",\"p\":3}}\n";
    let b_raw = "{\"id\":1,\"v\":10}\n{\"id\":2,\"v\":20}\n{\"id\":4,\"v\":40}\n";
    let l_raw = "{\"id\":1,\"o\":{\"q\":\"lx\",\"p\":10}}\n{\"id\":2,\"o\":{\"q\":\"ly\",\"p\":20}}\n";
    std::fs::write(&a, a_raw).unwrap();
    std::fs::write(&b, b_raw).unwrap();
    std::fs::write(&l, l_raw).unwrap();
    let a_arg = format!("a:jsonl={}", a.display());
    let b_arg = format!("b:jsonl={}", b.display());
    let l_arg = format!("l:jsonl={}", l.display());

    let queries = [
        (
            "select b.id, o.q from b join a on a.id = b.id order by b.id",
            b_raw,
            "b",
        ),
        (
            "select b.id, a.o.q from b join a on a.id = b.id order by b.id",
            b_raw,
            "b",
        ),
        (
            "select b.id, a.o.p, o.q from b join a on a.id = b.id order by b.id",
            b_raw,
            "b",
        ),
        ("select b.id from b join a on a.id = b.id where o.q = 'x'", b_raw, "b"),
        (
            "select b.id, o.q from b left join a on a.id = b.id order by b.id",
            b_raw,
            "b",
        ),
        (
            "select b.id, a.o.p, o.q from b left join a on a.id = b.id order by b.id",
            b_raw,
            "b",
        ),
        (
            "select o.q, count(*) as c from b left join a on a.id = b.id group by o.q order by o.q",
            b_raw,
            "b",
        ),
        (
            "select a.id, o.q from b right join a on a.id = b.id order by a.id",
            b_raw,
            "b",
        ),
        (
            "select coalesce(b.id, a.id) as id, o.q, a.o.p from b full join a on a.id = b.id order by id",
            b_raw,
            "b",
        ),
        (
            "select coalesce(a.id, b.id) as id, o.q, a.o.p from a full join b on a.id = b.id order by id",
            a_raw,
            "a",
        ),
        ("select b.id, o.q from b, a where a.id = b.id order by b.id", b_raw, "b"),
        (
            "select l.id, o.q, l.o.q as lq, a.o.q as aq from l join a on a.id = l.id order by l.id",
            l_raw,
            "l",
        ),
        (
            "select b.id, a.o, o.q from b join a on a.id = b.id order by b.id",
            b_raw,
            "b",
        ),
        (
            "select l.id, o.q, l.o.q as lq from l left join a on a.id = l.id order by l.id",
            l_raw,
            "l",
        ),
    ];
    for &(sql, stdin_raw, stdin_tbl) in &queries {
        let mut row_cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
        row_cmd.env("LOGQ_STDIN_ROW_READER", "1");
        let a_row = if stdin_tbl == "a" {
            "a:jsonl=stdin".to_string()
        } else {
            a_arg.clone()
        };
        let b_row = if stdin_tbl == "b" {
            "b:jsonl=stdin".to_string()
        } else {
            b_arg.clone()
        };
        let l_row = if stdin_tbl == "l" {
            "l:jsonl=stdin".to_string()
        } else {
            l_arg.clone()
        };
        let row_out = run_cli_with_cmd(
            row_cmd,
            &[
                "query",
                "--output",
                "json",
                "--threads",
                "1",
                "--table",
                &a_row,
                "--table",
                &b_row,
                "--table",
                &l_row,
                sql,
            ],
            Some(stdin_raw.as_bytes()),
        );
        assert!(
            row_out.status.success(),
            "row failed `{sql}`: {}",
            String::from_utf8_lossy(&row_out.stderr)
        );
        let exp: serde_json::Value = serde_json::from_slice(&row_out.stdout).unwrap();
        for threads in ["1", "4"] {
            for budget in [None, Some("256KiB")] {
                let mut cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
                cmd.env("LOGQ_PARALLEL_SCAN_MIN_BYTES", "1");
                let mut args = vec!["query", "--output", "json", "--threads", threads];
                if let Some(mem) = budget {
                    args.extend(["--max-memory", mem]);
                }
                args.extend(["--table", &a_arg, "--table", &b_arg, "--table", &l_arg, sql]);
                let out = run_cli_with_cmd(cmd, &args, None);
                assert!(
                    out.status.success(),
                    "failed (t={threads}, b={budget:?}) `{sql}`: {}",
                    String::from_utf8_lossy(&out.stderr)
                );
                let got: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
                assert_eq!(got, exp, "mismatch (t={threads}, b={budget:?}) `{sql}`");
            }
        }
    }
    // Sanity-check the core failing query actually yields "x" and "y" (not null).
    let out = run_cli_with_cmd(
        Command::new(env!("CARGO_BIN_EXE_logq")),
        &[
            "query",
            "--output",
            "json",
            "--threads",
            "1",
            "--table",
            &a_arg,
            "--table",
            &b_arg,
            "select o.q from b join a on a.id = b.id order by b.id",
        ],
        None,
    );
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(rows, vec![serde_json::json!({"q":"x"}), serde_json::json!({"q":"y"})]);
}

/// Regression 2.2: `ORDER BY ... LIMIT` (and full `ORDER BY`) producing `Mixed` columns with
/// `NULL`/`MISSING` keys must keep accurate bitmaps so `NULL` never matches `0` or `""` in joins
/// and never hides probe-side `UNKNOWN AND err` residual errors.
#[test]
fn join_over_sorted_and_top_n_subquery_preserves_null_keys() {
    let dir = tempfile::tempdir().unwrap();
    let ev = dir.path().join("ev.jsonl");
    let us = dir.path().join("us.jsonl");
    let l = dir.path().join("l.jsonl");
    let r = dir.path().join("r.jsonl");
    std::fs::write(&ev, "{\"uid\":null}\n{\"uid\":null}\n{\"uid\":1}\n").unwrap();
    std::fs::write(
        &us,
        "{\"uid\":0,\"name\":\"zero\"}\n{\"uid\":1,\"name\":\"one\"}\n{\"uid\":\"\",\"name\":\"empty\"}\n",
    )
    .unwrap();
    std::fs::write(&l, "{\"i\":1}\n{\"i\":2}\n{\"i\":null}\n").unwrap();
    std::fs::write(
        &r,
        "{\"id\":0,\"t\":\"oops\"}\n{\"id\":1,\"t\":\"7\"}\n{\"id\":2,\"t\":\"9\"}\n",
    )
    .unwrap();
    let ev_arg = format!("ev:jsonl={}", ev.display());
    let us_arg = format!("us:jsonl={}", us.display());
    let l_arg = format!("l:jsonl={}", l.display());
    let r_arg = format!("r:jsonl={}", r.display());

    for join_kw in ["join", "left join", "right join", "full join"] {
        for lim in ["limit 3", ""] {
            let sql = format!(
                "with top as (select uid, count(*) as n from ev group by uid order by n desc {lim}) \
                 select us.name, top.uid, top.n from us {join_kw} top on us.uid = top.uid"
            );
            let out = run_cli_with_cmd(
                Command::new(env!("CARGO_BIN_EXE_logq")),
                &[
                    "query",
                    "--output",
                    "json",
                    "--threads",
                    "1",
                    "--table",
                    &ev_arg,
                    "--table",
                    &us_arg,
                    &sql,
                ],
                None,
            );
            assert!(
                out.status.success(),
                "failed `{sql}`: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            let rows: Vec<serde_json::Value> = serde_json::from_slice(&out.stdout).unwrap();
            // `zero` and `empty` must never acquire `n == 2` from the `null` uid group.
            for row in &rows {
                if row["name"] == "zero" || row["name"] == "empty" {
                    assert!(
                        row["n"].is_null(),
                        "NULL key matched `{}` in `{sql}`: {rows:?}",
                        row["name"]
                    );
                }
            }
            if join_kw == "join" {
                assert_eq!(rows, vec![serde_json::json!({"name":"one","uid":1,"n":1})]);
            }
        }
    }

    // String NULL key from Top-N must not match empty string `""`.
    let out = run_cli_with_cmd(
        Command::new(env!("CARGO_BIN_EXE_logq")),
        &[
            "query",
            "--output",
            "json",
            "--threads",
            "1",
            "--table",
            &ev_arg,
            "--table",
            &us_arg,
            "with top as (select case when uid is null then null else 'x' end as s, count(*) as n from ev group by uid order by n desc limit 3) \
             select us.name, top.n from us join top on us.uid = top.s",
        ],
        None,
    );
    assert!(out.status.success());
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&out.stdout).unwrap();
    assert!(rows.is_empty(), "NULL matched empty string: {rows:?}");

    // Probe-side `ORDER BY ... LIMIT` with NULL key must still trigger `UNKNOWN AND err`.
    for lim in [" limit 10", ""] {
        let sql = format!(
            "select d.v as v, r.id as id from (select i as v from l order by v{lim}) d join r on d.v = r.id and cast(r.t as int) > 0"
        );
        let out = run_cli_with_cmd(
            Command::new(env!("CARGO_BIN_EXE_logq")),
            &[
                "query",
                "--output",
                "ndjson",
                "--threads",
                "1",
                "--table",
                &l_arg,
                "--table",
                &r_arg,
                &sql,
            ],
            None,
        );
        assert!(
            !out.status.success(),
            "expected `UNKNOWN AND err` for `{sql}`, got stdout={}",
            String::from_utf8_lossy(&out.stdout)
        );
    }
}

/// Regression 1.1 & 4.2: `FALSE AND err` short-circuits, type-compatible ordered residuals with
/// NULL keys stay fast (no quadratic blowup), type-incompatible residuals still fail, and
/// left-built joins succeed across every `--max-memory` step in `128..=200 KiB`.
#[test]
fn join_null_key_residual_and_left_build_budget_window() {
    let dir = tempfile::tempdir().unwrap();
    let m = dir.path().join("m.jsonl");
    let mut buf = String::new();
    for i in 0..8_000 {
        let k = if i % 2 == 0 { "null".to_string() } else { i.to_string() };
        buf.push_str(&format!("{{\"k\":{k},\"x\":{i}}}\n"));
    }
    std::fs::write(&m, &buf).unwrap();
    let m_arg_a = format!("a:jsonl={}", m.display());
    let m_arg_b = format!("b:jsonl={}", m.display());

    // Homogeneous Int64 `a.x >= b.x` with 50% NULL keys: 8k x 8k = 64M pairs if quadratic,
    // completes cleanly and matches row count (4000) in well under a few seconds even in debug.
    let out = run_cli_with_cmd(
        Command::new(env!("CARGO_BIN_EXE_logq")),
        &[
            "query",
            "--output",
            "json",
            "--threads",
            "1",
            "--table",
            &m_arg_a,
            "--table",
            &m_arg_b,
            "select count(*) as n from a join b on a.k = b.k and a.x >= b.x",
        ],
        None,
    );
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(rows, vec![serde_json::json!({"n": 4000})]);

    // `FALSE AND err` short-circuits even with NULL keys.
    let out = run_cli_with_cmd(
        Command::new(env!("CARGO_BIN_EXE_logq")),
        &[
            "query",
            "--output",
            "json",
            "--threads",
            "1",
            "--table",
            &m_arg_a,
            "--table",
            &m_arg_b,
            "select count(*) as n from a join b on a.k = b.k and false and (1 / 0) = 1",
        ],
        None,
    );
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(rows, vec![serde_json::json!({"n": 0})]);

    // Actual incompatible type (`x = "oops"`) on a non-matching row must still fail.
    let bad = dir.path().join("bad.jsonl");
    std::fs::write(&bad, "{\"k\":null,\"x\":\"oops\"}\n").unwrap();
    let bad_arg = format!("b:jsonl={}", bad.display());
    let out = run_cli_with_cmd(
        Command::new(env!("CARGO_BIN_EXE_logq")),
        &[
            "query",
            "--output",
            "json",
            "--threads",
            "1",
            "--table",
            &m_arg_a,
            "--table",
            &bad_arg,
            "select count(*) as n from a join b on a.k = b.k and a.x >= b.x",
        ],
        None,
    );
    assert!(!out.status.success(), "expected type mismatch error");

    // 4.2: narrow budget sweep for left-built join + ORDER BY.
    let t = dir.path().join("t.jsonl");
    let v = dir.path().join("v.jsonl");
    let mut tb = String::new();
    for i in 0..2_000 {
        tb.push_str(&format!(
            "{{\"id\":{i},\"x\":{},\"s\":\"value-{i:05}\"}}\n",
            (i * 7) % 2_000
        ));
    }
    let mut vb = String::new();
    for i in 0..700 {
        vb.push_str(&format!("{{\"id\":{i},\"u\":{}}}\n", (i * 3) % 2_000));
    }
    std::fs::write(&t, &tb).unwrap();
    std::fs::write(&v, &vb).unwrap();
    let t_arg = format!("t:jsonl={}", t.display());
    let v_arg = format!("v:jsonl={}", v.display());
    let sql = "select v.id as i, t.s as s, t.x as x from v join t on t.id = v.u order by x";
    let expected = run_cli_with_cmd(
        Command::new(env!("CARGO_BIN_EXE_logq")),
        &[
            "query",
            "--output",
            "ndjson",
            "--threads",
            "1",
            "--table",
            &t_arg,
            "--table",
            &v_arg,
            sql,
        ],
        None,
    );
    assert!(expected.status.success());
    for kib in (128..=200).step_by(8) {
        let mem = format!("{kib}KiB");
        let out = run_cli_with_cmd(
            Command::new(env!("CARGO_BIN_EXE_logq")),
            &[
                "query",
                "--output",
                "ndjson",
                "--threads",
                "1",
                "--max-memory",
                &mem,
                "--table",
                &t_arg,
                "--table",
                &v_arg,
                sql,
            ],
            None,
        );
        assert!(
            out.status.success(),
            "budget {mem} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(out.stdout, expected.stdout, "budget {mem} output mismatch");
    }
}

/// Regression 1.1 (row pipeline + arithmetic/cast residuals): `ValueSummary` interval & type
/// analysis skips quadratic absent-key scans across batch arithmetic, casts, in-memory row joins
/// (`LIMIT` / `SELECT *`), and spilled row Grace joins, while preserving exact `UNKNOWN AND err`
/// overflow/type-mismatch errors and `LIMIT` error ordering.
#[test]
fn join_absent_keys_row_pipeline_and_arithmetic_skip_quadratic_scan_while_preserving_errors() {
    let dir = tempfile::tempdir().unwrap();
    let m = dir.path().join("m.jsonl");
    let mut buf = String::new();
    for i in 0..8_000 {
        if i % 2 == 0 {
            buf.push_str(&format!("{{\"k\":null,\"x\":{i}}}\n"));
        } else {
            buf.push_str(&format!("{{\"k\":{i},\"x\":{i}}}\n"));
        }
    }
    std::fs::write(&m, &buf).unwrap();
    let m_arg_a = format!("a:jsonl={}", m.display());
    let m_arg_b = format!("b:jsonl={}", m.display());

    // Batch arithmetic and cast residuals with 50% NULL keys (64M pairs if quadratic).
    for sql in [
        "select count(*) as n from a join b on a.k = b.k and a.x + 1 >= b.x",
        "select count(*) as n from a join b on a.k = b.k and cast(a.x as varchar) >= cast(b.x as varchar)",
    ] {
        let out = run_cli_with_cmd(
            Command::new(env!("CARGO_BIN_EXE_logq")),
            &[
                "query",
                "--output",
                "json",
                "--threads",
                "1",
                "--table",
                &m_arg_a,
                "--table",
                &m_arg_b,
                sql,
            ],
            None,
        );
        assert!(
            out.status.success(),
            "`{sql}`: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let rows: Vec<serde_json::Value> = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(rows, vec![serde_json::json!({"n": 4000})], "`{sql}`");
    }

    // Row pipeline (`LIMIT` and `SELECT *`) with 50% NULL keys and arithmetic/comparison residual.
    for sql in [
        "select a.k as k from a join b on a.k = b.k and a.x >= b.x limit 100000",
        "select * from a join b on a.k = b.k and a.x + 1 >= b.x",
    ] {
        let out = run_cli_with_cmd(
            Command::new(env!("CARGO_BIN_EXE_logq")),
            &[
                "query",
                "--output",
                "ndjson",
                "--threads",
                "1",
                "--table",
                &m_arg_a,
                "--table",
                &m_arg_b,
                sql,
            ],
            None,
        );
        assert!(
            out.status.success(),
            "`{sql}`: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(
            String::from_utf8_lossy(&out.stdout).lines().count(),
            4_000,
            "`{sql}` row count"
        );
    }

    // Spilled row Grace join (`SELECT *` + tight budget) with NULL keys and arithmetic residual.
    let small = dir.path().join("small.jsonl");
    let mut sbuf = String::new();
    for i in 0..2_000 {
        if i % 2 == 0 {
            sbuf.push_str(&format!("{{\"k\":null,\"x\":{i},\"pad\":\"{}\"}}\n", "p".repeat(64)));
        } else {
            sbuf.push_str(&format!("{{\"k\":{i},\"x\":{i},\"pad\":\"{}\"}}\n", "p".repeat(64)));
        }
    }
    std::fs::write(&small, &sbuf).unwrap();
    let sa = format!("a:jsonl={}", small.display());
    let sb = format!("b:jsonl={}", small.display());
    let out = run_cli_with_cmd(
        Command::new(env!("CARGO_BIN_EXE_logq")),
        &[
            "query",
            "--output",
            "ndjson",
            "--threads",
            "1",
            "--max-memory",
            "256KiB",
            "--table",
            &sa,
            "--table",
            &sb,
            "select * from a join b on a.k = b.k and a.x + 1 >= b.x",
        ],
        None,
    );
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    assert_eq!(String::from_utf8_lossy(&out.stdout).lines().count(), 1_000);

    // Soundness: integer overflow (`i64::MAX + 1`) on an absent-key row MUST still error in both
    // batch and row pipelines, and respect `LIMIT 1` row ordering.
    let ovf_first = dir.path().join("ovf_first.jsonl");
    let ovf_second = dir.path().join("ovf_second.jsonl");
    let right_ok = dir.path().join("right_ok.jsonl");
    std::fs::write(
        &ovf_first,
        "{\"k\":null,\"x\":9223372036854775807}\n{\"k\":1,\"x\":1}\n",
    )
    .unwrap();
    std::fs::write(
        &ovf_second,
        "{\"k\":1,\"x\":1}\n{\"k\":null,\"x\":9223372036854775807}\n",
    )
    .unwrap();
    std::fs::write(&right_ok, "{\"k\":1,\"x\":1}\n").unwrap();
    let of_arg = format!("a:jsonl={}", ovf_first.display());
    let os_arg = format!("a:jsonl={}", ovf_second.display());
    let ro_arg = format!("b:jsonl={}", right_ok.display());

    for sql in [
        "select count(*) as n from a join b on a.k = b.k and a.x + 1 >= b.x",
        "select * from a join b on a.k = b.k and a.x + 1 >= b.x",
        "select a.k as k from a join b on a.k = b.k and a.x + 1 >= b.x limit 1",
    ] {
        let out = run_cli_with_cmd(
            Command::new(env!("CARGO_BIN_EXE_logq")),
            &[
                "query",
                "--output",
                "ndjson",
                "--threads",
                "1",
                "--table",
                &of_arg,
                "--table",
                &ro_arg,
                sql,
            ],
            None,
        );
        assert!(!out.status.success(), "expected overflow error for `{sql}`");
        assert!(
            String::from_utf8_lossy(&out.stderr)
                .to_ascii_lowercase()
                .contains("overflow"),
            "expected overflow diagnostic for `{sql}`, got: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    // Matching row precedes overflowing absent-key row: `LIMIT 1` succeeds cleanly.
    let out = run_cli_with_cmd(
        Command::new(env!("CARGO_BIN_EXE_logq")),
        &[
            "query",
            "--output",
            "ndjson",
            "--threads",
            "1",
            "--table",
            &os_arg,
            "--table",
            &ro_arg,
            "select a.k as k from a join b on a.k = b.k and a.x + 1 >= b.x limit 1",
        ],
        None,
    );
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    assert_eq!(String::from_utf8_lossy(&out.stdout), "{\"k\":1}\n");

    // Soundness: incompatible type on an absent-key build row in row pipeline (in-memory & spilled).
    let right_bad = dir.path().join("right_bad.jsonl");
    std::fs::write(&right_bad, "{\"k\":null,\"x\":\"oops\"}\n{\"k\":1,\"x\":1}\n").unwrap();
    let rb_arg = format!("b:jsonl={}", right_bad.display());
    for force_spill in [false, true] {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
        if force_spill {
            cmd.env("LOGQ_SPILL_JOIN_ROWS", "1");
        }
        let out = run_cli_with_cmd(
            cmd,
            &[
                "query",
                "--output",
                "ndjson",
                "--threads",
                "1",
                "--table",
                &ro_arg.replace("b:", "a:"),
                "--table",
                &rb_arg,
                "select * from a join b on a.k = b.k and a.x >= b.x",
            ],
            None,
        );
        assert!(
            !out.status.success(),
            "expected type mismatch (force_spill={force_spill})"
        );
    }
}

fn run_cli_with_cmd(mut cmd: Command, args: &[&str], stdin_bytes: Option<&[u8]>) -> Output {
    cmd.args(args);
    if stdin_bytes.is_some() {
        cmd.stdin(Stdio::piped());
    }
    cmd.stdout(Stdio::piped()).stderr(Stdio::piped());
    let mut child = cmd.spawn().expect("spawn logq");
    if let Some(input) = stdin_bytes {
        let mut stdin = child.stdin.take().unwrap();
        let data = input.to_vec();
        std::thread::spawn(move || {
            let _ = stdin.write_all(&data);
        });
    }
    child.wait_with_output().expect("wait for logq")
}
