use serde_json::Value;
use std::process::{Command, Output, Stdio};

/// CLI execution configurations exercised by the metamorphic test suite.
///
/// Note: these represent requested CLI modes (threads, stdin reader, tight memory + spill hooks),
/// not a guarantee that the planner chooses a specific physical operator pipeline (e.g. a dynamic
/// `SELECT *` set operation may choose the row pipeline even under `File1`). Use `EXPLAIN` when a
/// test must assert a specific physical pipeline.
#[derive(Clone, Copy, Debug)]
pub(crate) enum ExecutionConfig {
    File1,
    File4,
    StdinRow,
    LowMemSpill,
}

pub(crate) const CONFIGS: [ExecutionConfig; 4] = [
    ExecutionConfig::File1,
    ExecutionConfig::File4,
    ExecutionConfig::StdinRow,
    ExecutionConfig::LowMemSpill,
];

pub(crate) fn run_tables(tables: &[(&str, &str)], sql: &str, config: ExecutionConfig) -> Output {
    let dir = tempfile::tempdir().unwrap();
    let mut paths = Vec::with_capacity(tables.len());
    for (name, content) in tables {
        let path = dir.path().join(format!("{name}.jsonl"));
        std::fs::write(&path, content).unwrap();
        paths.push((*name, path));
    }
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
    cmd.args(["query", "--output", "json"]);
    cmd.env_remove("LOGQ_STDIN_ROW_READER");
    match config {
        ExecutionConfig::File1 => {
            cmd.args(["--threads", "1"]);
        }
        ExecutionConfig::File4 => {
            cmd.args(["--threads", "4"]);
            cmd.env("LOGQ_PARALLEL_SCAN_MIN_BYTES", "1");
        }
        ExecutionConfig::StdinRow => {
            cmd.args(["--threads", "1"]);
            cmd.env("LOGQ_STDIN_ROW_READER", "1");
        }
        ExecutionConfig::LowMemSpill => {
            cmd.args(["--threads", "2", "--max-memory", "256KiB"]);
            cmd.env("LOGQ_SPILL_GROUP_ROWS", "2");
            cmd.env("LOGQ_SPILL_JOIN_ROWS", "2");
            cmd.env("LOGQ_SPILL_DISTINCT_ROWS", "1");
            cmd.env("LOGQ_SPILL_SETOP_ROWS", "1");
            cmd.env("LOGQ_SORT_RUN_ROWS", "2");
            cmd.env("LOGQ_SORT_FAN_IN", "2");
        }
    }
    for (idx, (name, path)) in paths.iter().enumerate() {
        if matches!(config, ExecutionConfig::StdinRow) && idx == 0 {
            cmd.args(["--table", &format!("{name}:jsonl=stdin")]);
            cmd.stdin(Stdio::from(std::fs::File::open(path).unwrap()));
        } else {
            cmd.args(["--table", &format!("{name}:jsonl={}", path.display())]);
        }
    }
    cmd.arg(sql);
    cmd.output().unwrap()
}

pub(crate) fn assert_tables(tables: &[(&str, &str)], sql: &str, expected: Value) {
    for config in CONFIGS {
        let output = run_tables(tables, sql, config);
        assert!(
            output.status.success(),
            "sql=`{sql}` config={config:?} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let actual: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(actual, expected, "sql=`{sql}` config={config:?}");
    }
}

pub(crate) fn assert_tables_unordered(tables: &[(&str, &str)], sql: &str, expected: Value) {
    let mut expected_canon: Vec<String> = expected
        .as_array()
        .unwrap()
        .iter()
        .map(|v| serde_json::to_string(v).unwrap())
        .collect();
    expected_canon.sort();
    for config in CONFIGS {
        let output = run_tables(tables, sql, config);
        assert!(
            output.status.success(),
            "sql=`{sql}` config={config:?} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let actual: Value = serde_json::from_slice(&output.stdout).unwrap_or_else(|e| {
            panic!(
                "sql=`{sql}` config={config:?} bad JSON: {e}\n{}",
                String::from_utf8_lossy(&output.stdout)
            )
        });
        let mut actual_canon: Vec<String> = actual
            .as_array()
            .unwrap()
            .iter()
            .map(|v| serde_json::to_string(v).unwrap())
            .collect();
        actual_canon.sort();
        assert_eq!(actual_canon, expected_canon, "sql=`{sql}` config={config:?}");
    }
}

pub(crate) fn assert_tables_fail(tables: &[(&str, &str)], sql: &str, expected_err: &str) {
    for config in CONFIGS {
        let output = run_tables(tables, sql, config);
        assert!(
            !output.status.success(),
            "expected failure for sql=`{sql}` config={config:?}, got stdout={}",
            String::from_utf8_lossy(&output.stdout)
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains(expected_err),
            "sql=`{sql}` config={config:?}: expected `{expected_err}` in stderr:\n{stderr}"
        );
    }
}

pub(crate) fn eval_json(tables: &[(&str, &str)], sql: &str, config: ExecutionConfig) -> Value {
    let output = run_tables(tables, sql, config);
    assert!(
        output.status.success(),
        "sql=`{sql}` config={config:?} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

pub(crate) fn explain_tables(tables: &[(&str, &str)], sql: &str) -> String {
    let dir = tempfile::tempdir().unwrap();
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
    cmd.args(["explain", sql, "--threads", "1"]);
    cmd.env_remove("LOGQ_STDIN_ROW_READER");
    for (name, content) in tables {
        let path = dir.path().join(format!("{name}.jsonl"));
        std::fs::write(&path, content).unwrap();
        cmd.args(["--table", &format!("{name}:jsonl={}", path.display())]);
    }
    let output = cmd.output().unwrap();
    assert!(
        output.status.success(),
        "explain sql=`{sql}` failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).into_owned()
}

/// Normalize JSON object key order when comparing queries that permute independent SELECT columns.
pub(crate) fn assert_same_rows_ignoring_col_order(tables: &[(&str, &str)], base_sql: &str, variant_sql: &str) {
    for config in CONFIGS {
        let base = eval_json(tables, base_sql, config);
        let variant = eval_json(tables, variant_sql, config);
        assert_eq!(
            base, variant,
            "metamorphic mismatch (config={config:?}):\n  base:    {base_sql}\n  variant: {variant_sql}"
        );
    }
}

/// Compare two queries requiring identical JSON bytes (preserving exact column order and names).
pub(crate) fn assert_identical_json(tables: &[(&str, &str)], base_sql: &str, variant_sql: &str) {
    for config in CONFIGS {
        let out_a = run_tables(tables, base_sql, config);
        let out_b = run_tables(tables, variant_sql, config);
        assert!(
            out_a.status.success(),
            "base sql=`{base_sql}` failed: {}",
            String::from_utf8_lossy(&out_a.stderr)
        );
        assert!(
            out_b.status.success(),
            "variant sql=`{variant_sql}` failed: {}",
            String::from_utf8_lossy(&out_b.stderr)
        );
        assert_eq!(
            String::from_utf8_lossy(&out_a.stdout),
            String::from_utf8_lossy(&out_b.stdout),
            "exact JSON mismatch (config={config:?}):\n  base:    {base_sql}\n  variant: {variant_sql}"
        );
    }
}

pub(crate) const IT_ROWS: &str = concat!(
    "{\"id\":1,\"v\":3,\"s\":\"a\",\"o\":{\"p\":3},\"a\":[30,3]}\n",
    "{\"id\":2,\"v\":2,\"s\":\"b\",\"o\":{\"p\":2},\"a\":[20,2]}\n",
    "{\"id\":3,\"v\":1,\"s\":\"c\",\"o\":{\"p\":1},\"a\":[10,1]}\n",
);

pub(crate) const R_ROWS: &str = concat!(
    "{\"j\":1,\"id\":3,\"s\":\"z\",\"o\":{\"p\":30}}\n",
    "{\"j\":2,\"id\":2,\"s\":\"y\",\"o\":{\"p\":20}}\n",
    "{\"j\":3,\"id\":1,\"s\":\"x\",\"o\":{\"p\":10}}\n",
);
