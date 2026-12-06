//! `explain --analyze` runs the query and prints the operators that ran, so tests can assert
//! which pipeline a query takes (parallel, batch, row) instead of only its answer.

use std::io::Write;
use std::process::{Command, Stdio};

fn explain_analyze(tables: &[(&str, &str)], sql: &str, threads: usize, stdin: Option<&str>) -> String {
    let mut command = Command::new(env!("CARGO_BIN_EXE_logq"));
    command.args(["explain", "--analyze", "--threads", &threads.to_string()]);
    for (name, spec) in tables {
        command.args(["--table", &format!("{name}:{spec}")]);
    }
    command.arg(sql);
    command.stdin(if stdin.is_some() { Stdio::piped() } else { Stdio::null() });
    command.stdout(Stdio::piped()).stderr(Stdio::piped());
    let mut child = command.spawn().unwrap();
    if let Some(input) = stdin {
        child.stdin.take().unwrap().write_all(input.as_bytes()).unwrap();
    }
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "`{sql}` failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

/// A JSONL file of at least 16 MiB, the size from which a plain file is scanned in parallel.
fn large_jsonl(dir: &std::path::Path) -> std::path::PathBuf {
    let path = dir.join("large.jsonl");
    let mut file = std::io::BufWriter::new(std::fs::File::create(&path).unwrap());
    let padding = "p".repeat(120);
    for i in 0..120_000 {
        writeln!(file, r#"{{"k":{},"s":"{}","pad":"{padding}"}}"#, i % 7, i % 3).unwrap();
    }
    file.flush().unwrap();
    drop(file);
    assert!(std::fs::metadata(&path).unwrap().len() >= 16 * 1024 * 1024);
    path
}

#[test]
fn analyze_shows_the_parallel_aggregate_and_its_source() {
    let dir = tempfile::tempdir().unwrap();
    let path = large_jsonl(dir.path());
    let spec = format!("jsonl={}", path.display());
    let sql = "select k, count(*) as n from it where s = '1' group by k";

    let parallel = explain_analyze(&[("it", &spec)], sql, 4, None);
    assert!(
        parallel.contains("MorselAggregateStream [source FileJson, 4 workers, stages [Filter"),
        "{parallel}"
    );
    assert!(parallel.contains("Rows: 7"), "{parallel}");

    let sequential = explain_analyze(&[("it", &spec)], sql, 1, None);
    assert!(sequential.contains("batch BatchGroupByOperator"), "{sequential}");
    assert!(!sequential.contains("Morsel"), "{sequential}");
    assert!(sequential.contains("Rows: 7"), "{sequential}");
}

#[test]
fn analyze_shows_scalar_subqueries_running_in_batches_and_stdin_on_rows() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.jsonl");
    std::fs::write(&path, "{\"v\":1}\n{\"v\":2}\n{\"v\":3}\n").unwrap();
    let spec = format!("jsonl={}", path.display());

    // The subquery is evaluated once, before the outer query, which then runs in batches.
    let output = explain_analyze(
        &[("it", &spec)],
        "select v, (select max(v) from it) as x from it",
        1,
        None,
    );
    let first = output
        .lines()
        .find(|line| line.starts_with("batch") || line.starts_with("row"));
    assert!(first.is_some_and(|line| line.starts_with("batch")), "{output}");
    assert!(output.contains("Rows: 3"), "{output}");

    // Standard input is read by the row reader.
    let output = explain_analyze(
        &[("it", "jsonl=stdin")],
        "select v from it where v > 1",
        1,
        Some("{\"v\":1}\n{\"v\":2}\n"),
    );
    assert!(output.contains("row "), "{output}");
    assert!(output.contains("Rows: 1"), "{output}");
}

#[test]
fn plain_explain_predicts_batch_for_scalar_subqueries() {
    let output = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "explain",
            "--table",
            "it:jsonl=input.jsonl",
            "select x, (select count(*) from it) as total from it",
        ])
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("Execution pipeline: batch"), "{stdout}");
}

