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
