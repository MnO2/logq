//! Object keys select the same fields whatever their order, on every pipeline.
//!
//! The JSONL readers predict each object key from the key at the same position in the
//! previous object. These inputs reorder keys between rows, leave keys out, add and repeat
//! keys, escape them, and change the shared key order in the middle of a file and of a
//! parallel task. Every pipeline must return the answers written out here.

use serde_json::{Value, json};
use std::path::Path;
use std::process::{Command, Stdio};

/// Run `sql` on one pipeline: `row` pipes `path` through stdin (the row reader), `batch`
/// reads `path` with one thread, and `parallel` reads `path` (a file or a shard pattern)
/// with four threads.
fn run(path: &str, sql: &str, pipeline: &str) -> Vec<Value> {
    let (source, threads) = match pipeline {
        "row" => ("stdin", "1"),
        "batch" => (path, "1"),
        _ => (path, "4"),
    };
    let output = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args(["query", "--output", "ndjson", "--threads", threads, "--table"])
        .arg(format!("it:jsonl={source}"))
        .arg(sql)
        .stdin(if pipeline == "row" {
            Stdio::from(std::fs::File::open(path).unwrap())
        } else {
            Stdio::null()
        })
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{pipeline}: `{sql}` failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn write_shards(directory: &Path, rows: &[&str], shards: usize) -> String {
    let shard_directory = directory.join("shards");
    std::fs::create_dir(&shard_directory).unwrap();
    for (shard, chunk) in rows.chunks(rows.len().div_ceil(shards)).enumerate() {
        let contents: String = chunk.iter().map(|row| format!("{row}\n")).collect();
        std::fs::write(shard_directory.join(format!("{shard}.jsonl")), contents).unwrap();
    }
    format!("{}/*", shard_directory.display())
}

const ROWS: [&str; 11] = [
    r#"{"a":1,"b":2,"s":"x","n":{"x":1,"y":2},"drop":[1,2]}"#,
    r#"{"a":3,"b":4,"s":"y","n":{"x":5,"y":6},"drop":[3]}"#,
    r#"{"s":"y","drop":{"k":1},"n":{"y":3},"b":3,"a":4}"#,
    r#"{"a":5,"s":"x"}"#,
    r#"{"a":6,"extra1":1,"b":7,"extra2":"z","s":"y","drop":0,"n":null}"#,
    r#"{"a":8,"b":9,"a":10,"s":"x","s":"z","n":{"x":1},"n":{"x":2,"y":0}}"#,
    r#"{"a":11,"b":12,"s":"y","n":{"x":5,"y":1}}"#,
    r#"{"a":13,"drop":2,"ab":1,"ab":2,"ba":3,"é":4,"é":5}"#,
    r#"{"b":16,"a":17,"b":18,"a":19,"s":"x"}"#,
    "{}",
    r#"{"s":"x","a":20,"b":null}"#,
];

#[test]
fn reordered_missing_extra_duplicate_and_escaped_keys_agree_on_every_pipeline() {
    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("input.jsonl");
    let contents: String = ROWS.iter().map(|row| format!("{row}\n")).collect();
    std::fs::write(&file, contents).unwrap();
    let file = file.display().to_string();
    let shards = write_shards(directory.path(), &ROWS, 3);
    let row = |a: Value, b: Value, s: Value, nx: Value, bm: bool| json!({"a":a,"b":b,"s":s,"nx":nx,"bm":bm});
    let cases = [
        (
            "select a, b, s, n.x as nx, b is missing as bm from it",
            vec![
                row(json!(1), json!(2), json!("x"), json!(1), false),
                row(json!(3), json!(4), json!("y"), json!(5), false),
                row(json!(4), json!(3), json!("y"), Value::Null, false),
                row(json!(5), Value::Null, json!("x"), Value::Null, true),
                row(json!(6), json!(7), json!("y"), Value::Null, false),
                row(json!(10), json!(9), json!("z"), json!(2), false),
                row(json!(11), json!(12), json!("y"), json!(5), false),
                row(json!(13), Value::Null, Value::Null, Value::Null, true),
                row(json!(19), json!(18), json!("x"), Value::Null, false),
                row(Value::Null, Value::Null, Value::Null, Value::Null, true),
                row(json!(20), Value::Null, json!("x"), Value::Null, false),
            ],
        ),
        (
            "select s, count(*) as n, sum(a) as total from it where s is not missing group by s order by s asc",
            vec![
                json!({"s":"x","n":4,"total":45}),
                json!({"s":"y","n":4,"total":24}),
                json!({"s":"z","n":1,"total":10}),
            ],
        ),
        ("select count(*) as n from it where b is missing", vec![json!({"n":3})]),
    ];
    for (sql, expected) in cases {
        for (path, pipeline) in [(&file, "row"), (&file, "batch"), (&shards, "parallel")] {
            assert_eq!(run(path, sql, pipeline), expected, "{pipeline}: {sql}");
        }
    }
}

/// A file above the 16 MiB parallel-scan threshold, so four threads split it into tasks.
/// The shared key order changes every 997 rows, so it changes inside tasks, and each task
/// starts in the middle of a block with no previous row of its own.
#[test]
fn key_order_changes_inside_parallel_tasks_agree_on_every_pipeline() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("input.jsonl");
    let pad = "p".repeat(64);
    let mut contents = String::new();
    let mut groups = std::collections::BTreeMap::<&str, (i64, i64, i64)>::new();
    let mut selected = Vec::new();
    let mut row = 0_i64;
    while contents.len() <= 17 * 1024 * 1024 {
        let a = row % 1000;
        // SUM returns Float32: keep every total below 2^24, where it is exact.
        let v = row % 10;
        let s = ["x", "y", "z"][(row % 3) as usize];
        let line = match (row / 997) % 4 {
            _ if row % 101 == 0 => format!(r#"{{"a":-1,"s":"{s}","a":{a},"v":{v},"drop":"{pad}"}}"#),
            _ if row % 103 == 0 => format!(r#"{{"s":"{s}","v":{v},"drop":"{pad}"}}"#),
            0 => format!(r#"{{"a":{a},"s":"{s}","v":{v},"drop":"{pad}"}}"#),
            1 => format!(r#"{{"drop":"{pad}","v":{v},"s":"{s}","a":{a}}}"#),
            2 => format!(r#"{{"s":"{s}","a":{a},"extra":[{a}],"v":{v}}}"#),
            _ => format!(r#"{{"x1":1,"a":{a},"x2":{{"a":0}},"s":"{s}","v":{v},"drop":"{pad}"}}"#),
        };
        contents.push_str(&line);
        contents.push('\n');
        let group = groups.entry(s).or_default();
        group.0 += 1;
        group.1 += v;
        // Rows divisible by 103 leave out `a`, except those that repeat it.
        if row % 103 != 0 || row % 101 == 0 {
            group.2 += 1;
            if a == 999 {
                selected.push(json!({"a":999,"s":s}));
            }
        }
        row += 1;
    }
    std::fs::write(&path, contents).unwrap();
    let path = path.display().to_string();
    let grouped: Vec<Value> = groups
        .into_iter()
        .map(|(s, (n, total, present))| json!({"s":s,"n":n,"total":total,"present":present}))
        .collect();
    let cases = [
        (
            "select s, count(*) as n, sum(v) as total, count(a) as present from it group by s order by s asc",
            grouped,
        ),
        ("select a, s from it where a = 999", selected),
    ];
    for (sql, expected) in cases {
        for pipeline in ["row", "batch", "parallel"] {
            assert_eq!(run(&path, sql, pipeline), expected, "{pipeline}: {sql}");
        }
    }
}
