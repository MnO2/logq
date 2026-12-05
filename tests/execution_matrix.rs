//! Generated independent oracles across input encodings and execution settings.
use proptest::prelude::*;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::process::{Command, Stdio};

fn gzip(bytes: &[u8]) -> Vec<u8> {
    let mut writer = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    writer.write_all(bytes).unwrap();
    writer.finish().unwrap()
}

fn run(path: &std::path::Path, sql: &str, mode: &str, threads: usize) -> Vec<Value> {
    let source = match mode {
        "stdin" => "stdin".to_owned(),
        "shards" => format!("{}/*", path.display()),
        _ => path.display().to_string(),
    };
    let output = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            sql,
            "--output",
            "ndjson",
            "--threads",
            &threads.to_string(),
            "--table",
        ])
        .arg(format!("it:jsonl={source}"))
        .stdin(if mode == "stdin" {
            Stdio::from(std::fs::File::open(path).unwrap())
        } else {
            Stdio::null()
        })
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{sql}, {mode}, {threads}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn assert_semantic_equal(actual: &Value, expected: &Value) {
    match (actual, expected) {
        (Value::Number(left), Value::Number(right)) => assert_eq!(left.as_f64(), right.as_f64()),
        (Value::Array(left), Value::Array(right)) => {
            assert_eq!(left.len(), right.len());
            for (left, right) in left.iter().zip(right) {
                assert_semantic_equal(left, right);
            }
        }
        (Value::Object(left), Value::Object(right)) => {
            assert_eq!(left.len(), right.len());
            for (name, value) in right {
                assert_semantic_equal(left.get(name).expect("missing output key"), value);
            }
        }
        _ => assert_eq!(actual, expected),
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(12))]
    #[test]
    fn generated_queries_match_independent_oracles(
        rows in prop::collection::vec((-12_i32..13, 0_u8..4, -20_i32..21, 0_u8..5), 1..40)
    ) {
        let directory = tempfile::tempdir().unwrap();
        let plain = directory.path().join("input.jsonl");
        let compressed = directory.path().join("input.gz");
        let shards = directory.path().join("shards");
        std::fs::create_dir(&shards).unwrap();
        let mut lines = Vec::new();
        let mut projection = Vec::new();
        let mut groups = BTreeMap::<i32, usize>::new();
        let mut sum = 0_i64;
        let mut float_sum = 0.0_f64;
        for &(x, shape, f, text) in &rows {
            let payload = ["", "a", "雪", "\"\\", "\n\t"][text as usize];
            let mut row = json!({"x":x,"f":f as f64 * 0.25,"g":0.5,"payload":payload});
            match shape {
                0 => row["nested"] = json!({"v":x,"ignored":[payload, payload]}),
                1 => row["nested"] = Value::Null,
                2 => row["nested"] = json!({"v":null,"ignored":payload}),
                _ => (),
            }
            let n = if shape == 0 { json!(x) } else { Value::Null };
            projection.push(json!({"n":n,"z":x+1,"payload":payload}));
            *groups.entry(x).or_default() += 1;
            sum += i64::from(x);
            float_sum += f as f64 * 0.25 + 0.5;
            lines.push(serde_json::to_string(&row).unwrap() + "\n");
        }
        let input = lines.concat();
        std::fs::write(&plain, &input).unwrap();
        // Member boundaries deliberately split a JSON row's byte stream.
        let split = input.len() / 2;
        std::fs::write(&compressed, [gzip(&input.as_bytes()[..split]), gzip(&input.as_bytes()[split..])].concat()).unwrap();
        let midpoint = lines.len() / 2;
        std::fs::write(shards.join("a.jsonl"), lines[..midpoint].concat()).unwrap();
        std::fs::write(shards.join("b.gz"), gzip(lines[midpoint..].concat().as_bytes())).unwrap();
        let distinct: Vec<_> = rows.iter().map(|row| row.0).collect::<BTreeSet<_>>().into_iter().map(|x| json!({"x":x})).collect();
        let grouped: Vec<_> = groups.into_iter().map(|(x,n)| json!({"x":x,"n":n})).collect();
        let mut selected: Vec<_> = rows.iter().map(|row| row.0).filter(|x| [-2,0,2].contains(x)).collect();
        selected.sort();
        let queries = [
            ("select nested.v as n, x + 1 as z, payload from it", projection),
            ("select count(*) as n, sum(x) as s, sum(f + g) as f from it", vec![json!({"n":rows.len(),"s":sum,"f":float_sum})]),
            ("select distinct x from it order by x asc", distinct),
            ("select x, count(*) as n from it group by x order by x asc", grouped),
            ("select x from it where x in (-2,0,2) order by x asc", selected.into_iter().map(|x| json!({"x":x})).collect()),
        ];
        for (sql, expected) in queries {
            for (path, mode, threads) in [(&plain, "stdin", 1), (&plain, "plain", 1), (&plain, "plain", 4), (&compressed, "gzip", 4), (&shards, "shards", 4)] {
                let actual = run(path, sql, mode, threads);
                assert_semantic_equal(&json!(actual), &json!(expected));
            }
        }
    }
}

fn run_raw(path: &std::path::Path, sql: &str, mode: &str, threads: usize, output_fmt: &str) -> std::process::Output {
    let source = match mode {
        "stdin" => "stdin".to_owned(),
        "shards" => format!("{}/*", path.display()),
        _ => path.display().to_string(),
    };
    Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            sql,
            "--output",
            output_fmt,
            "--threads",
            &threads.to_string(),
            "--table",
        ])
        .arg(format!("it:jsonl={source}"))
        .stdin(if mode == "stdin" {
            Stdio::from(std::fs::File::open(path).unwrap())
        } else {
            Stdio::null()
        })
        .output()
        .unwrap()
}

fn write_layouts(
    directory: &std::path::Path,
    lines: &[String],
) -> (std::path::PathBuf, std::path::PathBuf, std::path::PathBuf) {
    let plain = directory.join("input.jsonl");
    let compressed = directory.join("input.gz");
    let shards = directory.join("shards");
    let _ = std::fs::remove_dir_all(&shards);
    std::fs::create_dir_all(&shards).unwrap();
    let input = lines.concat();
    std::fs::write(&plain, &input).unwrap();
    let split = input.len() / 2;
    std::fs::write(
        &compressed,
        [gzip(&input.as_bytes()[..split]), gzip(&input.as_bytes()[split..])].concat(),
    )
    .unwrap();
    let mid = lines.len() / 2;
    std::fs::write(shards.join("a.jsonl"), lines[..mid].concat()).unwrap();
    std::fs::write(shards.join("b.gz"), gzip(lines[mid..].concat().as_bytes())).unwrap();
    (plain, compressed, shards)
}

#[test]
fn int64_float64_adoption_gates_hold_across_all_pipelines_and_layouts() {
    let dir = tempfile::tempdir().unwrap();

    // 1. Exact Int64 precision above 2^31 and 2^53, exact ordering vs Float64, and distinct keys.
    let boundary_lines: Vec<String> = [
        r#"{"x":-9223372036854775808}"#,
        r#"{"x":-9007199254740993}"#,
        r#"{"x":-9007199254740992}"#,
        r#"{"x":-2147483649}"#,
        r#"{"x":2147483648}"#,
        r#"{"x":2147483649}"#,
        r#"{"x":9007199254740992}"#,
        r#"{"x":9007199254740993}"#,
        r#"{"x":9223372036854775807}"#,
    ]
    .iter()
    .map(|l| format!("{l}\n"))
    .collect();
    let (plain, compressed, shards) = write_layouts(&dir.path().join("bounds"), &boundary_lines);
    let expected_i64: Vec<i64> = vec![
        i64::MIN,
        -9_007_199_254_740_993,
        -9_007_199_254_740_992,
        -2_147_483_649,
        2_147_483_648,
        2_147_483_649,
        9_007_199_254_740_992,
        9_007_199_254_740_993,
        i64::MAX,
    ];
    for (path, mode, threads) in [
        (&plain, "stdin", 1),
        (&plain, "plain", 1),
        (&plain, "plain", 4),
        (&compressed, "gzip", 4),
        (&shards, "shards", 4),
    ] {
        // Projection, DISTINCT, GROUP BY, ORDER BY, Top-N all keep exact i64 values without f64 rounding.
        for sql in [
            "select x from it",
            "select distinct x from it order by x asc",
            "select x, count(*) as n from it group by x order by x asc",
            "select x from it order by x asc limit 9",
        ] {
            let rows = run(path, sql, mode, threads);
            let actual: Vec<i64> = rows.iter().map(|r| r["x"].as_i64().unwrap()).collect();
            assert_eq!(actual, expected_i64, "{sql} ({mode}, {threads})");
        }
        // CSV & table output format Int64 exactly too.
        let csv_out = run_raw(path, "select x from it order by x desc limit 2", mode, threads, "csv");
        assert!(csv_out.status.success());
        assert_eq!(
            String::from_utf8_lossy(&csv_out.stdout).trim(),
            "9223372036854775807\n9007199254740993"
        );
    }

    // 2. Cross-type exact comparisons & unequal keys: 9007199254740993 > 9007199254740992.0 and i64::MAX < 2^63.
    let cross_lines: Vec<String> = [
        r#"{"k":9007199254740993}"#,
        r#"{"k":9007199254740992.0}"#,
        r#"{"k":9223372036854775807}"#,
        r#"{"k":9223372036854775808.0}"#,
    ]
    .iter()
    .map(|l| format!("{l}\n"))
    .collect();
    let (plain, compressed, shards) = write_layouts(&dir.path().join("cross"), &cross_lines);
    for (path, mode, threads) in [
        (&plain, "stdin", 1),
        (&plain, "plain", 1),
        (&plain, "plain", 4),
        (&compressed, "gzip", 4),
        (&shards, "shards", 4),
    ] {
        let out = run_raw(
            path,
            "select distinct k from it order by k asc",
            mode,
            threads,
            "ndjson",
        );
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
        let lines_out: Vec<&str> = std::str::from_utf8(&out.stdout).unwrap().lines().collect();
        assert_eq!(
            lines_out,
            vec![
                r#"{"k":9007199254740992.0}"#,
                r#"{"k":9007199254740993}"#,
                r#"{"k":9223372036854775807}"#,
                r#"{"k":9.223372036854776e+18}"#,
            ],
            "cross-type order/distinct ({mode}, {threads})"
        );
        let cmp_rows = run(
            path,
            "select 9007199254740993 > 9007199254740992.0 as a, \
                    9007199254740993 = 9007199254740992.0 as b, \
                    9223372036854775807 < 9223372036854775808.0 as c, \
                    9223372036854775807 = 9223372036854775808.0 as d \
             from it limit 1",
            mode,
            threads,
        );
        assert_eq!(cmp_rows, vec![json!({"a": true, "b": false, "c": true, "d": false})]);
    }

    // 3. Out-of-range JSON integers and non-finite decimals fail even inside ignored/pruned fields.
    for (name, line) in [
        ("u63_plus_1", "{\"x\":9223372036854775808}\n"),
        ("u64_max", "{\"x\":18446744073709551615}\n"),
        ("below_i64_min", "{\"x\":-9223372036854775809}\n"),
        ("pruned_u64", "{\"keep\":1,\"ignored\":9223372036854775808}\n"),
        (
            "pruned_nested_u64",
            "{\"keep\":1,\"ignored\":{\"nested\":[18446744073709551615]}}\n",
        ),
        ("overflow_float", "{\"x\":1e309}\n"),
        ("pruned_nested_float", "{\"keep\":1,\"ignored\":{\"nested\":[1e309]}}\n"),
    ] {
        let p = dir.path().join(format!("range_{name}.jsonl"));
        std::fs::write(&p, line).unwrap();
        for (mode, threads) in [("stdin", 1), ("plain", 1), ("plain", 4)] {
            let out = run_raw(&p, "select keep from it", mode, threads, "ndjson");
            assert!(
                !out.status.success(),
                "expected range error for {name} ({mode}, {threads}), stdout={}",
                String::from_utf8_lossy(&out.stdout)
            );
        }
    }

    // 4. Arithmetic and cast overflow errors (no panic, no saturation).
    let one_row = dir.path().join("one.jsonl");
    std::fs::write(&one_row, "{\"x\":1}\n").unwrap();
    for sql in [
        "select 9223372036854775807 + 1 as r from it",
        "select (-9223372036854775807 - 1) / -1 as r from it",
        "select cast(9223372036854775808.0 as int) as r from it",
        "select cast(-9223372036854777856.0 as int) as r from it",
    ] {
        for (mode, threads) in [("stdin", 1), ("plain", 1), ("plain", 4)] {
            let out = run_raw(&one_row, sql, mode, threads, "ndjson");
            assert!(!out.status.success(), "{sql} ({mode}, {threads}) should fail");
            let stderr = String::from_utf8_lossy(&out.stderr);
            assert!(
                stderr.contains("64-bit integer range"),
                "{sql} ({mode}, {threads}): unexpected stderr: {stderr}"
            );
        }
    }

    // 5. Checked exact i128 integer SUM: [i64::MAX, 1, -1] == i64::MAX; [i64::MAX, 1] overflows.
    let cancel_lines: Vec<String> = [r#"{"x":9223372036854775807}"#, r#"{"x":1}"#, r#"{"x":-1}"#]
        .iter()
        .map(|l| format!("{l}\n"))
        .collect();
    let (plain, compressed, shards) = write_layouts(&dir.path().join("sum_cancel"), &cancel_lines);
    for (path, mode, threads) in [
        (&plain, "stdin", 1),
        (&plain, "plain", 1),
        (&plain, "plain", 4),
        (&compressed, "gzip", 4),
        (&shards, "shards", 4),
    ] {
        let rows = run(path, "select sum(x) as s from it", mode, threads);
        assert_eq!(rows[0]["s"].as_i64(), Some(i64::MAX), "sum cancel ({mode}, {threads})");
    }

    let overflow_lines: Vec<String> = [r#"{"x":9223372036854775807}"#, r#"{"x":1}"#]
        .iter()
        .map(|l| format!("{l}\n"))
        .collect();
    let (plain, compressed, shards) = write_layouts(&dir.path().join("sum_overflow"), &overflow_lines);
    for (path, mode, threads) in [
        (&plain, "stdin", 1),
        (&plain, "plain", 1),
        (&plain, "plain", 4),
        (&compressed, "gzip", 4),
        (&shards, "shards", 4),
    ] {
        let out = run_raw(path, "select sum(x) as s from it", mode, threads, "ndjson");
        assert!(!out.status.success(), "sum overflow should fail ({mode}, {threads})");
        assert!(
            String::from_utf8_lossy(&out.stderr).contains("64-bit integer range"),
            "stderr: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    // 6. Unified numeric keys & first-occurrence representative: Int64(0), Float64(0.0), Float64(-0.0), Int64(1), Float64(1.0).
    let zero_lines: Vec<String> = [
        r#"{"k":-0.0,"v":1}"#,
        r#"{"k":0.0,"v":2}"#,
        r#"{"k":0,"v":3}"#,
        r#"{"k":1.0,"v":4}"#,
        r#"{"k":1,"v":5}"#,
    ]
    .iter()
    .map(|l| format!("{l}\n"))
    .collect();
    let (plain, compressed, shards) = write_layouts(&dir.path().join("unified"), &zero_lines);
    for (path, mode, threads) in [
        (&plain, "stdin", 1),
        (&plain, "plain", 1),
        (&plain, "plain", 4),
        (&compressed, "gzip", 4),
        (&shards, "shards", 4),
    ] {
        let out = run_raw(path, "select distinct k from it", mode, threads, "ndjson");
        assert!(out.status.success());
        let lines_out: Vec<&str> = std::str::from_utf8(&out.stdout).unwrap().lines().collect();
        assert_eq!(
            lines_out,
            vec![r#"{"k":-0.0}"#, r#"{"k":1.0}"#],
            "distinct ({mode}, {threads})"
        );

        let out = run_raw(
            path,
            "select k, sum(v) as s, count(*) as n from it group by k",
            mode,
            threads,
            "ndjson",
        );
        assert!(out.status.success());
        let lines_out: Vec<&str> = std::str::from_utf8(&out.stdout).unwrap().lines().collect();
        assert_eq!(
            lines_out,
            vec![r#"{"k":-0.0,"s":6,"n":3}"#, r#"{"k":1.0,"s":9,"n":2}"#],
            "group by ({mode}, {threads})"
        );
    }

    // 7. Cross-type hash join: Int64(1) joins with Float64(1.0), Int64(0) joins with Float64(-0.0),
    //    Int64(9007199254740993) does NOT join with Float64(9007199254740992.0).
    let left_join = dir.path().join("left.jsonl");
    let right_join = dir.path().join("right.jsonl");
    std::fs::write(
        &left_join,
        "{\"k\":1,\"l\":\"a\"}\n{\"k\":0,\"l\":\"b\"}\n{\"k\":9007199254740993,\"l\":\"c\"}\n",
    )
    .unwrap();
    std::fs::write(
        &right_join,
        "{\"k\":1.0,\"r\":\"x\"}\n{\"k\":-0.0,\"r\":\"y\"}\n{\"k\":9007199254740992.0,\"r\":\"z\"}\n",
    )
    .unwrap();
    for (left_src, threads, use_stdin) in [
        ("stdin".to_string(), "1", true),
        (left_join.display().to_string(), "1", false),
        (left_join.display().to_string(), "4", false),
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_logq"))
            .args([
                "query",
                "select a.l as l, b.r as r from a inner join b on a.k = b.k order by l asc",
                "--output",
                "ndjson",
                "--threads",
                threads,
                "--table",
                &format!("a:jsonl={left_src}"),
                "--table",
                &format!("b:jsonl={}", right_join.display()),
            ])
            .stdin(if use_stdin {
                Stdio::from(std::fs::File::open(&left_join).unwrap())
            } else {
                Stdio::null()
            })
            .output()
            .unwrap();
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
        let lines_out: Vec<&str> = std::str::from_utf8(&out.stdout).unwrap().lines().collect();
        assert_eq!(lines_out, vec![r#"{"l":"a","r":"x"}"#, r#"{"l":"b","r":"y"}"#]);
    }
}
