use std::process::Command;

fn run_ndjson(sql: &str, tables: &[&str]) -> String {
    let mut args = vec!["query", "--output", "ndjson"];
    for t in tables {
        args.push("--table");
        args.push(t);
    }
    args.push(sql);
    let out = Command::new(env!("CARGO_BIN_EXE_logq")).args(&args).output().unwrap();
    assert!(
        out.status.success(),
        "query failed:\nsql: {sql}\nstderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

fn run_expect_err(sql: &str, tables: &[&str]) -> String {
    let mut args = vec!["query", "--output", "ndjson"];
    for t in tables {
        args.push("--table");
        args.push(t);
    }
    args.push(sql);
    let out = Command::new(env!("CARGO_BIN_EXE_logq")).args(&args).output().unwrap();
    assert!(
        !out.status.success(),
        "expected failure for `{sql}`, got stdout:\n{}",
        String::from_utf8_lossy(&out.stdout)
    );
    String::from_utf8(out.stderr).unwrap()
}

fn run_explain(sql: &str, tables: &[&str]) -> String {
    let mut args = vec!["explain"];
    for t in tables {
        args.push("--table");
        args.push(t);
    }
    args.push(sql);
    let out = Command::new(env!("CARGO_BIN_EXE_logq")).args(&args).output().unwrap();
    assert!(
        out.status.success(),
        "explain failed:\nsql: {sql}\nstderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

#[test]
fn comma_lateral_unnest_same_table_and_aliased_table() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("items.jsonl");
    std::fs::write(
        &path,
        concat!(
            "{\"id\":1,\"tags\":[\"a\",\"b\"]}\n",
            "{\"id\":2,\"tags\":[\"c\",\"d\"]}\n",
            "{\"id\":3,\"tags\":[\"e\",\"f\"]}\n",
        ),
    )
    .unwrap();
    let spec = format!("t:jsonl={}", path.display());

    // Regression for P0 #3: `FROM t, t.tags AS a WHERE id = 1` must return 2 rows (row 1's own
    // tags), never 6 rows from a t × t CrossJoin.
    let out_same = run_ndjson("SELECT id, a FROM t, t.tags AS a WHERE id = 1", &[&spec]);
    assert_eq!(out_same, "{\"id\":1,\"a\":\"a\"}\n{\"id\":1,\"a\":\"b\"}\n");

    let out_all = run_ndjson("SELECT t.id, a FROM t, t.tags AS a ORDER BY t.id ASC, a ASC", &[&spec]);
    assert_eq!(
        out_all,
        concat!(
            "{\"id\":1,\"a\":\"a\"}\n",
            "{\"id\":1,\"a\":\"b\"}\n",
            "{\"id\":2,\"a\":\"c\"}\n",
            "{\"id\":2,\"a\":\"d\"}\n",
            "{\"id\":3,\"a\":\"e\"}\n",
            "{\"id\":3,\"a\":\"f\"}\n",
        )
    );

    // Aliased form: `FROM t AS x, x.tags AS a AT idx`
    let out_aliased = run_ndjson(
        "SELECT x.id, a, idx FROM t AS x, x.tags AS a AT idx ORDER BY x.id ASC, idx ASC",
        &[&spec],
    );
    assert_eq!(
        out_aliased,
        concat!(
            "{\"id\":1,\"a\":\"a\",\"idx\":0}\n",
            "{\"id\":1,\"a\":\"b\",\"idx\":1}\n",
            "{\"id\":2,\"a\":\"c\",\"idx\":0}\n",
            "{\"id\":2,\"a\":\"d\",\"idx\":1}\n",
            "{\"id\":3,\"a\":\"e\",\"idx\":0}\n",
            "{\"id\":3,\"a\":\"f\",\"idx\":1}\n",
        )
    );

    // CROSS JOIN form
    let out_cross = run_ndjson(
        "SELECT x.id, a FROM t AS x CROSS JOIN x.tags AS a WHERE x.id = 2",
        &[&spec],
    );
    assert_eq!(out_cross, "{\"id\":2,\"a\":\"c\"}\n{\"id\":2,\"a\":\"d\"}\n");
}

#[test]
fn lateral_unnest_handles_empty_null_missing_scalar_and_left_join() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("edge.jsonl");
    std::fs::write(
        &path,
        concat!(
            "{\"id\":1,\"tags\":[\"x\",\"y\"]}\n",
            "{\"id\":2,\"tags\":[]}\n",
            "{\"id\":3,\"tags\":null}\n",
            "{\"id\":4}\n",
            "{\"id\":5,\"tags\":\"solo\"}\n",
        ),
    )
    .unwrap();
    let spec = format!("t:jsonl={}", path.display());

    // Inner/comma lateral unnest drops empty/null/missing arrays and coerces scalar to singleton.
    let inner = run_ndjson(
        "SELECT x.id, a, idx FROM t AS x, x.tags AS a AT idx ORDER BY x.id ASC, idx ASC",
        &[&spec],
    );
    assert_eq!(
        inner,
        concat!(
            "{\"id\":1,\"a\":\"x\",\"idx\":0}\n",
            "{\"id\":1,\"a\":\"y\",\"idx\":1}\n",
            "{\"id\":5,\"a\":\"solo\",\"idx\":null}\n",
        )
    );

    // LEFT JOIN lateral unnest preserves rows with empty/null/missing arrays padded with NULL.
    let left = run_ndjson(
        "SELECT x.id, a, idx FROM t AS x LEFT JOIN x.tags AS a AT idx ON true ORDER BY x.id ASC, idx ASC",
        &[&spec],
    );
    assert_eq!(
        left,
        concat!(
            "{\"id\":1,\"a\":\"x\",\"idx\":0}\n",
            "{\"id\":1,\"a\":\"y\",\"idx\":1}\n",
            "{\"id\":2,\"a\":null,\"idx\":null}\n",
            "{\"id\":3,\"a\":null,\"idx\":null}\n",
            "{\"id\":4,\"a\":null,\"idx\":null}\n",
            "{\"id\":5,\"a\":\"solo\",\"idx\":null}\n",
        )
    );

    // LEFT JOIN with selective ON condition pads rows where no element matched.
    let left_cond = run_ndjson(
        "SELECT x.id, a FROM t AS x LEFT JOIN x.tags AS a ON a = 'y' ORDER BY x.id ASC",
        &[&spec],
    );
    assert_eq!(
        left_cond,
        concat!(
            "{\"id\":1,\"a\":\"y\"}\n",
            "{\"id\":2,\"a\":null}\n",
            "{\"id\":3,\"a\":null}\n",
            "{\"id\":4,\"a\":null}\n",
            "{\"id\":5,\"a\":null}\n",
        )
    );

    // INNER JOIN with ON condition filters elements cleanly.
    let inner_cond = run_ndjson(
        "SELECT x.id, a FROM t AS x INNER JOIN x.tags AS a ON a = 'y' ORDER BY x.id ASC",
        &[&spec],
    );
    assert_eq!(inner_cond, "{\"id\":1,\"a\":\"y\"}\n");
}

#[test]
fn chained_lateral_unnest_over_nested_objects_cte_and_derived_table() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("nested.jsonl");
    std::fs::write(
        &path,
        concat!(
            "{\"id\":1,\"groups\":[{\"name\":\"g1\",\"vals\":[10,20]},{\"name\":\"g2\",\"vals\":[]}]}\n",
            "{\"id\":2,\"groups\":[{\"name\":\"g3\",\"vals\":[30]}]}\n",
        ),
    )
    .unwrap();
    let spec = format!("t:jsonl={}", path.display());

    // Chained lateral unnest + GROUP BY
    let chained = run_ndjson(
        "SELECT x.id, g.name, v, pos FROM t AS x, x.groups AS g, g.vals AS v AT pos ORDER BY x.id ASC, v ASC",
        &[&spec],
    );
    assert_eq!(
        chained,
        concat!(
            "{\"id\":1,\"name\":\"g1\",\"v\":10,\"pos\":0}\n",
            "{\"id\":1,\"name\":\"g1\",\"v\":20,\"pos\":1}\n",
            "{\"id\":2,\"name\":\"g3\",\"v\":30,\"pos\":0}\n",
        )
    );

    let grouped = run_ndjson(
        "SELECT g.name, sum(v) AS total FROM t AS x, x.groups AS g, g.vals AS v GROUP BY g.name ORDER BY g.name ASC",
        &[&spec],
    );
    assert_eq!(
        grouped,
        "{\"name\":\"g1\",\"total\":30}\n{\"name\":\"g3\",\"total\":30}\n"
    );

    // Lateral unnest over CTE
    let cte = run_ndjson(
        "WITH c AS (SELECT id, groups FROM t WHERE id = 1) SELECT c.id, g.name FROM c, c.groups AS g ORDER BY g.name ASC",
        &[&spec],
    );
    assert_eq!(cte, "{\"id\":1,\"name\":\"g1\"}\n{\"id\":1,\"name\":\"g2\"}\n");

    // Lateral unnest over derived table
    let derived = run_ndjson(
        "SELECT sub.id, g.name FROM (SELECT id, groups FROM t) AS sub, sub.groups AS g ORDER BY sub.id ASC, g.name ASC",
        &[&spec],
    );
    assert_eq!(
        derived,
        "{\"id\":1,\"name\":\"g1\"}\n{\"id\":1,\"name\":\"g2\"}\n{\"id\":2,\"name\":\"g3\"}\n"
    );
}

#[test]
fn lateral_unnest_errors_and_explain_visibility() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("items.jsonl");
    std::fs::write(&path, "{\"id\":1,\"tags\":[\"a\"]}\n").unwrap();
    let spec = format!("t:jsonl={}", path.display());

    // Table `t` was aliased as `x`; referencing `t.tags` must fail cleanly instead of CrossJoining t × t.
    let err_aliased_away = run_expect_err("SELECT x.id, a FROM t AS x, t.tags AS a", &[&spec]);
    assert!(
        err_aliased_away.contains("aliased as") || err_aliased_away.contains("x.tags"),
        "unexpected error: {err_aliased_away}"
    );

    // Missing `AS` alias on lateral unnest path
    let err_no_as = run_expect_err("SELECT x.id FROM t AS x, x.tags", &[&spec]);
    assert!(
        err_no_as.to_ascii_lowercase().contains("alias") || err_no_as.to_ascii_lowercase().contains("as"),
        "unexpected error: {err_no_as}"
    );

    // Unsupported RIGHT / FULL JOIN lateral unnest
    for sql in [
        "SELECT x.id, a FROM t AS x RIGHT JOIN x.tags AS a ON true",
        "SELECT x.id, a FROM t AS x FULL JOIN x.tags AS a ON true",
    ] {
        let err = run_expect_err(sql, &[&spec]);
        assert!(
            err.to_ascii_lowercase().contains("lateral") || err.to_ascii_lowercase().contains("unnest"),
            "unexpected error for `{sql}`: {err}"
        );
    }

    // EXPLAIN shows Unnest path cleanly (never CrossJoin), and single-table FROM t.tags shows `.tags`.
    let exp_lateral = run_explain("SELECT x.id, a FROM t AS x, x.tags AS a", &[&spec]);
    assert!(exp_lateral.contains("Unnest(x.tags AS a)"), "{exp_lateral}");
    assert!(!exp_lateral.contains("CrossJoin"), "{exp_lateral}");

    let exp_single = run_explain("SELECT a FROM t.tags AS a", &[&spec]);
    assert!(exp_single.contains("tags AS a"), "{exp_single}");
}

#[test]
fn lateral_unnest_limit_is_demand_driven_and_supports_qualified_star_and_joins() {
    let dir = tempfile::tempdir().unwrap();
    let bad_after = dir.path().join("bad_after.jsonl");
    std::fs::write(
        &bad_after,
        concat!(
            "{\"id\":1,\"tags\":[\"a\",\"b\"]}\n",
            "{\"id\":2,\"tags\":[\"c\"]}\n",
            "{not valid json\n",
        ),
    )
    .unwrap();
    let spec_bad = format!("t:jsonl={}", bad_after.display());
    // LIMIT 2 is satisfied by row 1 alone; row 3's corrupt JSON must never be read.
    let limited = run_ndjson("SELECT x.id, a FROM t AS x, x.tags AS a LIMIT 2", &[&spec_bad]);
    assert_eq!(limited, "{\"id\":1,\"a\":\"a\"}\n{\"id\":1,\"a\":\"b\"}\n");

    // Qualified star on unnested object alias (`SELECT g.*`) and join + lateral unnest.
    let users = dir.path().join("users.jsonl");
    let teams = dir.path().join("teams.jsonl");
    std::fs::write(
        &users,
        concat!(
            "{\"uid\":1,\"team_id\":10,\"items\":[{\"k\":\"p\",\"v\":1},{\"k\":\"q\",\"v\":2}]}\n",
            "{\"uid\":2,\"team_id\":20,\"items\":[]}\n",
        ),
    )
    .unwrap();
    std::fs::write(
        &teams,
        "{\"tid\":10,\"tname\":\"core\"}\n{\"tid\":20,\"tname\":\"infra\"}\n",
    )
    .unwrap();
    let u_spec = format!("u:jsonl={}", users.display());
    let t_spec = format!("tm:jsonl={}", teams.display());

    let qstar = run_ndjson(
        "SELECT x.uid, g.* FROM u AS x, x.items AS g ORDER BY x.uid ASC, g.v ASC",
        &[&u_spec],
    );
    assert_eq!(
        qstar,
        "{\"uid\":1,\"k\":\"p\",\"v\":1}\n{\"uid\":1,\"k\":\"q\",\"v\":2}\n"
    );

    let joined = run_ndjson(
        "SELECT x.uid, tm.tname, g.k FROM u AS x INNER JOIN tm ON x.team_id = tm.tid LEFT JOIN x.items AS g ON true ORDER BY x.uid ASC, g.k ASC",
        &[&u_spec, &t_spec],
    );
    assert_eq!(
        joined,
        concat!(
            "{\"uid\":1,\"tname\":\"core\",\"k\":\"p\"}\n",
            "{\"uid\":1,\"tname\":\"core\",\"k\":\"q\"}\n",
            "{\"uid\":2,\"tname\":\"infra\",\"k\":null}\n",
        )
    );
}
