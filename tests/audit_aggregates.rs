use serde_json::{Value, json};
use std::process::Command;

fn query(input: &str, sql: &str) -> Value {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("input.jsonl");
    std::fs::write(&path, input).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args(["query", "--output", "ndjson", "--threads", "1", "--table"])
        .arg(format!("it:jsonl={}", path.display()))
        .arg(sql)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{sql}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

#[test]
fn min_max_ignore_absent_values_and_compare_mixed_numbers() {
    for input in [
        "{\"x\":null}\n{}\n{\"x\":3}\n{\"x\":1.5}\n{\"x\":4.5}\n",
        "{\"x\":1.5}\n{\"x\":null}\n{\"x\":3}\n{\"x\":4.5}\n{}\n",
    ] {
        assert_eq!(
            query(input, "select min(x) as lo, max(x) as hi from it"),
            json!({"lo":1.5,"hi":4.5})
        );
    }
    assert_eq!(
        query("{\"x\":null}\n{}\n", "select min(x) as lo, max(x) as hi from it"),
        json!({"lo":null,"hi":null})
    );
}

#[test]
fn exact_percentile_uses_nearest_rank_and_accepts_endpoints() {
    let input = "{\"x\":10}\n{\"x\":20}\n{\"x\":30}\n{\"x\":40}\n";
    for (p, asc, desc) in [("0.0", 10, 40), ("0.5", 20, 30), ("1.0", 40, 10)] {
        for (order, expected) in [("asc", asc), ("desc", desc)] {
            assert_eq!(
                query(
                    input,
                    &format!("select percentile_disc({p}) within group (order by x {order}) as p from it")
                ),
                json!({"p":expected})
            );
        }
    }
}

#[test]
fn percentiles_ignore_null_and_missing_values() {
    for (name, expected) in [
        ("percentile_disc", json!({"p":7})),
        ("approx_percentile", json!({"p":7.0})),
    ] {
        assert_eq!(
            query(
                "{\"x\":null}\n{}\n{\"x\":7}\n",
                &format!("select {name}(0.9) within group (order by x asc) as p from it")
            ),
            expected
        );
        assert_eq!(
            query(
                "{\"x\":null}\n{}\n",
                &format!("select {name}(0.9) within group (order by x asc) as p from it")
            ),
            json!({"p":null})
        );
    }
}

#[test]
fn approximate_percentile_respects_descending_order() {
    let input = "{\"x\":10}\n{\"x\":20}\n{\"x\":30}\n{\"x\":40}\n";
    assert_eq!(
        query(
            input,
            "select approx_percentile(0.0) within group (order by x desc) as p from it"
        ),
        json!({"p":40.0})
    );
    assert_eq!(
        query(
            input,
            "select approx_percentile(1.0) within group (order by x desc) as p from it"
        ),
        json!({"p":10.0})
    );
}

#[test]
fn approx_percentile_matches_across_memory_budgets_for_seven_groups_200k_rows() {
    use std::fmt::Write as _;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ap_7g_200k.jsonl");
    let mut content = String::with_capacity(6_000_000);
    // Deterministic LCG producing uniform values in [0.0, 100.0) across 7 groups.
    let mut state: u64 = 0x5eed_cafe_1234_5678;
    for i in 0..200_000u64 {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        let v = ((state >> 11) as f64) * (100.0 / ((1u64 << 53) as f64));
        let g = i % 7;
        writeln!(content, "{{\"g\":\"g{g}\",\"v\":{v:.6}}}").unwrap();
    }
    std::fs::write(&path, &content).unwrap();
    let table_spec = format!("it:jsonl={}", path.display());
    let sql = "SELECT g, approx_percentile(0.9) WITHIN GROUP (ORDER BY v) AS p90 FROM it GROUP BY g ORDER BY g ASC";

    let run = |budget: Option<&str>| -> Vec<u8> {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_logq"));
        cmd.args(["query", "--output", "json", "--threads", "1", "--table", &table_spec]);
        if let Some(limit) = budget {
            cmd.args(["--max-memory", limit]);
        }
        cmd.arg(sql);
        let out = cmd.output().unwrap();
        assert!(
            out.status.success(),
            "approx_percentile failed under budget={budget:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        out.stdout
    };

    let baseline = run(None);
    let rows: Vec<Value> = serde_json::from_slice(&baseline).unwrap();
    assert_eq!(rows.len(), 7);
    for row in &rows {
        let p90 = row["p90"].as_f64().unwrap();
        assert!(
            (p90 - 90.0).abs() < 1.0,
            "expected p90 near 90.0 for uniform [0,100), got {p90} in {row}"
        );
    }

    for budget in ["1MiB", "512KiB", "256KiB", "128KiB"] {
        let actual = run(Some(budget));
        assert_eq!(
            actual, baseline,
            "approx_percentile result changed under --max-memory {budget}"
        );
    }
}

#[test]
fn approx_percentile_spills_identically_for_many_groups_under_128kib() {
    use std::fmt::Write as _;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ap_64g.jsonl");
    let mut content = String::with_capacity(2_000_000);
    // 64 groups x 1,000 rows = 64,000 rows: forces disk spill under 128KiB.
    for row in 0..1_000u64 {
        for g in 0..64u64 {
            let v = (row * 17 + g * 31) % 1_000;
            writeln!(content, "{{\"g\":\"grp_{g:02}\",\"v\":{v}}}").unwrap();
        }
    }
    std::fs::write(&path, &content).unwrap();
    let table_spec = format!("it:jsonl={}", path.display());
    let sql = "SELECT g, approx_percentile(0.95) WITHIN GROUP (ORDER BY v) AS p95, count(*) AS c FROM it GROUP BY g ORDER BY g ASC";

    let base = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--threads",
            "1",
            "--table",
            &table_spec,
            sql,
        ])
        .output()
        .unwrap();
    assert!(base.status.success(), "{}", String::from_utf8_lossy(&base.stderr));

    let spilled = Command::new(env!("CARGO_BIN_EXE_logq"))
        .args([
            "query",
            "--output",
            "json",
            "--threads",
            "1",
            "--max-memory",
            "128KiB",
            "--table",
            &table_spec,
            sql,
        ])
        .output()
        .unwrap();
    assert!(
        spilled.status.success(),
        "64-group approx_percentile spill failed under 128KiB: {}",
        String::from_utf8_lossy(&spilled.stderr)
    );
    assert_eq!(
        spilled.stdout, base.stdout,
        "64-group spilled approx_percentile diverged from in-memory"
    );
}
