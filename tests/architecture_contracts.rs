//! Independent byte oracles for interactions between binding and positional projection.
use std::io::Write;
use std::process::{Command, Stdio};

fn check_queries(queries: &[&str], expected: &str) {
    let input = b"{\"id\":2}\n{\"id\":3}\n{\"id\":3}\n{\"id\":4}\n";
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("input.jsonl");
    std::fs::write(&path, input).unwrap();
    let file = format!("it:jsonl={}", path.display());
    for sql in queries {
        for (table, threads) in [("it:jsonl=stdin", "1"), (file.as_str(), "1"), (file.as_str(), "4")] {
            let mut cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
            cmd.env("LOGQ_STDIN_ROW_READER", "1")
                .args(["query", "--output", "json", "--threads", threads, "--table", table, sql])
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped());
            let mut child = cmd.spawn().unwrap();
            if table == "it:jsonl=stdin" {
                child.stdin.take().unwrap().write_all(input).unwrap();
            } else {
                drop(child.stdin.take());
            }
            let output = child.wait_with_output().unwrap();
            let context = format!("{table} threads={threads} {sql}");
            assert!(
                output.status.success(),
                "{context}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            assert_eq!(
                String::from_utf8(output.stdout).unwrap().trim_end(),
                expected,
                "{context}"
            );
        }
    }
}

#[test]
fn same_name_binds_group_in_having_and_output_in_order() {
    // Ordering by the input instead reverses the two rows. Filtering by the count drops both.
    check_queries(
        &[
            "select id as x, count(*) as id from it group by id having id >= 3 order by id",
            "select id as x, count(*) as id from it group by 1 having id >= 3 order by 2",
            "select id as x, count(*) as id from it group by id having id >= 3 order by count(*)",
        ],
        r#"[{"x":4,"id":1},{"x":3,"id":2}]"#,
    );
}

#[test]
fn union_right_alias_collision_preserves_both_positions() {
    check_queries(
        &[
            "select id as x, id+1 as y from it where id=4 union all select id as z, id+1 as z from it where id=3",
            "select id as x, id+1 as y from it where id=4 union all select id as y, id+1 as x from it where id=3",
        ],
        r#"[{"x":4,"y":5},{"x":3,"y":4},{"x":3,"y":4}]"#,
    );
}

/// A query whose error is known ends, although nobody closes the pipe that it reads. The thread that
/// reads used to be waited for, so with several threads the query hung until the pipe was closed.
#[test]
fn an_error_ends_a_query_whose_pipe_stays_open() {
    use std::time::{Duration, Instant};
    // The bad line is in the first chunk of either size (256 and 512 KiB), and the pipe goes quiet
    // in the middle of a later one.
    let mut rows: Vec<String> = (0..14_000)
        .map(|id| format!("{{\"id\":{id},\"v\":{},\"pad\":\"{}\"}}\n", id % 7, "x".repeat(60)))
        .collect();
    let good = rows.concat();
    rows.insert(3_000, "{bad}\n".into());
    let bad = rows.concat();
    let logq = |command: &[&str], threads: &str, sql: &str| {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
        cmd.env_remove("LOGQ_STDIN_ROW_READER")
            .args(command)
            .args(["--threads", threads, "--table", "it:jsonl=stdin", sql])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        cmd.spawn().unwrap()
    };
    let mut hung = Vec::new();
    for (sink, sql) in [
        ("MorselStreamingStream", "select id from it where v = 3"),
        ("MorselAggregateStream", "select v, count(*) as n from it group by v"),
        ("MorselAggregateStream", "select distinct v from it"),
        ("MorselTopNStream", "select id from it order by v, id limit 3"),
        ("MorselStreamingStream", "select id from it order by v, id"),
    ] {
        // The query runs on the sink that this is about.
        let mut child = logq(&["explain", "--analyze"], "4", sql);
        let mut stdin = child.stdin.take().unwrap();
        stdin.write_all(good.as_bytes()).unwrap();
        drop(stdin);
        let output = child.wait_with_output().unwrap();
        let plan = String::from_utf8(output.stdout).unwrap();
        assert!(plan.contains(sink) && plan.contains("ChunkedStream"), "{sql}: {plan}");

        for threads in ["1", "4"] {
            let mut child = logq(&["query", "--output", "json"], threads, sql);
            let mut stdin = child.stdin.take().unwrap();
            let input = bad.clone();
            // The query can end before it has read everything.
            let writer = std::thread::spawn(move || {
                let _ = stdin.write_all(input.as_bytes());
                stdin
            });
            let started = Instant::now();
            while child.try_wait().unwrap().is_none() && started.elapsed() < Duration::from_secs(20) {
                std::thread::sleep(Duration::from_millis(5));
            }
            if child.try_wait().unwrap().is_none() {
                hung.push((threads, sql));
                child.kill().unwrap();
            }
            drop(writer.join().unwrap());
            let output = child.wait_with_output().unwrap();
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                !hung.is_empty() || stderr.contains("stdin:3001: invalid JSON"),
                "{sql}: {stderr}"
            );
        }
    }
    assert!(hung.is_empty(), "waits for the pipe: {hung:?}");
}
