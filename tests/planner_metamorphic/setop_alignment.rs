use crate::helpers::{
    CONFIGS, IT_ROWS, assert_identical_json, assert_tables, assert_tables_fail, assert_tables_unordered, run_tables,
};
use serde_json::json;

/// P0 #2: Set operations (`UNION`, `INTERSECT`, `EXCEPT`) must preserve each right-branch column's
/// positional identity through `ORDER BY`, `LIMIT`, `DISTINCT`, `GROUP BY`, parenthesized ordered
/// queries, and nested set operations, even when right-branch aliases collide or swap with left's.
#[test]
fn setop_right_branch_preserves_positional_columns() {
    let tables = &[("it", IT_ROWS)];

    // INTERSECT & EXCEPT with duplicate aliases + right ORDER BY.
    assert_tables(
        tables,
        "SELECT id AS x, v AS y FROM it INTERSECT (SELECT id AS a, v AS a FROM it ORDER BY a) ORDER BY x",
        json!([{"x": 1, "y": 3}, {"x": 2, "y": 2}, {"x": 3, "y": 1}]),
    );
    assert_tables(
        tables,
        "SELECT id AS x, v AS y FROM it EXCEPT (SELECT id AS a, v AS a FROM it ORDER BY a)",
        json!([]),
    );

    // UNION ALL with duplicate aliases + ORDER BY a (last `a` = `v`) + LIMIT.
    assert_tables(
        tables,
        "SELECT id AS x, v AS y FROM it WHERE id = 1 UNION ALL (SELECT id AS a, v AS a FROM it ORDER BY a LIMIT 2)",
        json!([{"x": 1, "y": 3}, {"x": 3, "y": 1}, {"x": 2, "y": 2}]),
    );

    // Right branch ORDER BY positional 1 (shadowed first `a` = `id`) + LIMIT.
    assert_tables(
        tables,
        "SELECT id AS x, v AS y FROM it INTERSECT (SELECT id AS a, v AS a FROM it ORDER BY 1 LIMIT 2) ORDER BY x",
        json!([{"x": 1, "y": 3}, {"x": 2, "y": 2}]),
    );

    // Right branch ORDER BY computed expression (`v + 1`) + duplicate aliases + LIMIT.
    assert_tables(
        tables,
        "SELECT id AS x, v AS y FROM it INTERSECT (SELECT id AS a, v AS a FROM it ORDER BY v + 1 LIMIT 2) ORDER BY x",
        json!([{"x": 2, "y": 2}, {"x": 3, "y": 1}]),
    );

    // Right branch DISTINCT with duplicate aliases must distinguish rows by both positions.
    let same_v_rows = concat!("{\"id\":1,\"v\":5}\n", "{\"id\":2,\"v\":5}\n",);
    assert_tables(
        &[("it", same_v_rows)],
        "SELECT id AS x, v AS y FROM it INTERSECT SELECT DISTINCT id AS a, v AS a FROM it ORDER BY x",
        json!([{"x": 1, "y": 5}, {"x": 2, "y": 5}]),
    );

    // Right branch GROUP BY + duplicate aliases + ORDER BY (`a` and positional `1`).
    assert_tables(
        tables,
        "SELECT id AS x, v AS y FROM it INTERSECT (SELECT id AS a, max(v) AS a FROM it GROUP BY id ORDER BY a) ORDER BY x",
        json!([{"x": 1, "y": 3}, {"x": 2, "y": 2}, {"x": 3, "y": 1}]),
    );
    assert_tables(
        tables,
        "SELECT id AS x, v AS y FROM it INTERSECT (SELECT id AS a, max(v) AS a FROM it GROUP BY id ORDER BY 1 LIMIT 2) ORDER BY x",
        json!([{"x": 1, "y": 3}, {"x": 2, "y": 2}]),
    );

    // Swapped aliases between left and right: right ORDER BY x must sort by right's `x` (= `id`).
    assert_tables(
        tables,
        "SELECT v AS y, id AS x FROM it INTERSECT (SELECT id AS x, v AS y FROM it ORDER BY x LIMIT 2) ORDER BY y",
        json!([{"y": 1, "x": 3}, {"y": 2, "x": 2}]),
    );

    // Parenthesized Query::Ordered on the right branch.
    assert_tables(
        tables,
        "SELECT id AS x, v AS y FROM it INTERSECT ((SELECT id AS a, v AS a FROM it) ORDER BY a LIMIT 2) ORDER BY x",
        json!([{"x": 2, "y": 2}, {"x": 3, "y": 1}]),
    );

    // Nested SetOp inside right branch.
    assert_tables(
        tables,
        "SELECT id AS x, v AS y FROM it INTERSECT ((SELECT id AS a, v AS a FROM it WHERE id = 1 ORDER BY a) UNION ALL (SELECT id AS b, v AS b FROM it WHERE id = 3 ORDER BY 1)) ORDER BY x",
        json!([{"x": 1, "y": 3}, {"x": 3, "y": 1}]),
    );

    // Left has duplicate names, right sorts by first column before final alignment.
    assert_tables(
        tables,
        "SELECT id AS a, v AS a FROM it EXCEPT (SELECT id AS p, v AS q FROM it ORDER BY p LIMIT 1) ORDER BY a",
        json!([{"a": 1}, {"a": 2}]),
    );

    // Arity mismatch with ORDER BY must still fail.
    assert_tables_fail(
        tables,
        "SELECT id AS x, v AS y FROM it INTERSECT (SELECT id AS a, v AS a, s AS a FROM it ORDER BY a)",
        "set operation branches must have the same number of columns",
    );
}

/// P0 regression + P1 follow-ups: nested SetOp with dynamic `SELECT *` branches must never drop
/// rows, produce NULLs, or leak `__logq_setop_slot_*` internal names; arity checks must hold even
/// under `ORDER BY 1`; and `SELECT DISTINCT` inside a SetOp right branch must bind expressions
/// across all preserved positional slots.
#[test]
fn setop_dynamic_schema_arity_and_distinct_slots() {
    let xy_rows = concat!("{\"x\":1,\"y\":20}\n", "{\"x\":2,\"y\":10}\n",);
    let xyo_rows = concat!(
        "{\"x\":1,\"y\":20,\"o\":{\"p\":2}}\n",
        "{\"x\":2,\"y\":10,\"o\":{\"p\":1}}\n",
    );
    let tables = &[("it", xy_rows)];

    // P0: Nested UNION ALL with dynamic `SELECT *` inside INTERSECT / UNION ALL must preserve
    // all rows, align static sibling branches to the enclosing left schema, and never produce
    // NULLs or leak `__logq_setop_slot_*` internal names.
    assert_tables(
        tables,
        "SELECT x, y FROM it INTERSECT (SELECT x AS a, y AS b FROM it WHERE false UNION ALL SELECT x, y FROM it) ORDER BY x",
        json!([{"x": 1, "y": 20}, {"x": 2, "y": 10}]),
    );
    assert_tables(
        tables,
        "SELECT x, y FROM it INTERSECT (SELECT x AS a, y AS b FROM it WHERE false UNION ALL SELECT * FROM it) ORDER BY x",
        json!([{"x": 1, "y": 20}, {"x": 2, "y": 10}]),
    );
    assert_tables(
        tables,
        "SELECT x, y FROM it WHERE false UNION ALL (SELECT x AS a, y AS b FROM it WHERE x = 1 UNION ALL SELECT x, y FROM it WHERE x = 2)",
        json!([{"x": 1, "y": 20}, {"x": 2, "y": 10}]),
    );
    assert_tables(
        tables,
        "SELECT x, y FROM it WHERE false UNION ALL (SELECT x AS a, y AS b FROM it WHERE x = 1 UNION ALL SELECT * FROM it WHERE x = 2)",
        json!([{"x": 1, "y": 20}, {"x": 2, "y": 10}]),
    );
    assert_tables(
        tables,
        "SELECT x, y FROM it WHERE false UNION ALL (SELECT * FROM it WHERE x = 2 UNION ALL SELECT x AS a, y AS a FROM it WHERE x = 1)",
        json!([{"x": 2, "y": 10}, {"x": 1, "y": 20}]),
    );
    assert_tables(
        tables,
        "SELECT x, y FROM it INTERSECT (SELECT x AS a, y AS a FROM it WHERE x = 1 UNION ALL SELECT * FROM it WHERE x = 2) ORDER BY x",
        json!([{"x": 1, "y": 20}, {"x": 2, "y": 10}]),
    );
    // 3-level nested SetOp mixing duplicate-alias static branches and dynamic `SELECT *`.
    assert_tables(
        tables,
        "SELECT x, y FROM it INTERSECT (SELECT x AS a, y AS a FROM it WHERE false UNION ALL (SELECT x AS c, y AS c FROM it WHERE x = 1 UNION ALL SELECT * FROM it WHERE x = 2)) ORDER BY x",
        json!([{"x": 1, "y": 20}, {"x": 2, "y": 10}]),
    );
    // Swapping dynamic/static branches with duplicate aliases + ORDER BY must never leak `__logq_setop_slot_*`.
    for sql in [
        "SELECT x, y FROM it WHERE false UNION ALL (SELECT * FROM it UNION ALL SELECT x AS a, y AS a FROM it)",
        "SELECT x, y FROM it WHERE false UNION ALL (SELECT x AS a, y AS a FROM it UNION ALL SELECT * FROM it)",
        "SELECT x, y FROM it WHERE false UNION ALL ((SELECT x AS a, y AS a FROM it ORDER BY a) UNION ALL SELECT * FROM it)",
    ] {
        for config in CONFIGS {
            let out = run_tables(tables, sql, config);
            assert!(
                out.status.success(),
                "sql=`{sql}` config={config:?} failed: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            let stdout = String::from_utf8_lossy(&out.stdout);
            assert!(
                !stdout.contains("__logq_setop_slot_"),
                "sql=`{sql}` config={config:?} leaked internal slot name:\n{stdout}"
            );
        }
    }
    // Static EXCEPT Dynamic still emits left's static schema cleanly.
    assert_tables(
        tables,
        "SELECT x, y FROM it INTERSECT (SELECT x AS a, y AS b FROM it EXCEPT SELECT * FROM it WHERE false) ORDER BY x",
        json!([{"x": 1, "y": 20}, {"x": 2, "y": 10}]),
    );
    // Arity mismatch on a static branch paired with a dynamic sibling is still rejected.
    assert_tables_fail(
        tables,
        "SELECT x, y FROM it WHERE false UNION ALL (SELECT * FROM it WHERE x = 2 UNION ALL SELECT x AS a, y AS a, x + y AS b FROM it WHERE x = 1)",
        "set operation branches must have the same number of columns",
    );

    // P1: SetOp arity check must not be bypassed by `ORDER BY 1` collapsing duplicate aliases.
    for sql in [
        "SELECT x, y FROM it WHERE false UNION ALL (SELECT x AS a, y AS a, x + y AS b FROM it)",
        "SELECT x, y FROM it WHERE false UNION ALL (SELECT x AS a, y AS a, x + y AS b FROM it ORDER BY 1)",
        "SELECT x, y FROM it WHERE false UNION ALL (SELECT x AS a, y AS a, x + y AS b FROM it ORDER BY 2)",
        "(SELECT x AS a, y AS a, x + y AS b FROM it ORDER BY 1) UNION ALL SELECT x, y FROM it WHERE false",
        "SELECT x, y FROM it WHERE false INTERSECT (SELECT x AS a, y AS a, x + y AS b FROM it ORDER BY 1)",
    ] {
        assert_tables_fail(
            tables,
            sql,
            "set operation branches must have the same number of columns",
        );
    }

    // P1: DISTINCT + duplicate aliases inside a SetOp right branch preserves all slots for ORDER BY.
    assert_tables(
        tables,
        "SELECT x, y FROM it WHERE false UNION ALL (SELECT DISTINCT x AS a, y AS a FROM it ORDER BY x LIMIT 1)",
        json!([{"x": 1, "y": 20}]),
    );
    assert_tables(
        tables,
        "SELECT x, y FROM it WHERE false UNION ALL (SELECT DISTINCT x AS a, y AS a FROM it ORDER BY a LIMIT 1)",
        json!([{"x": 2, "y": 10}]),
    );
    assert_tables(
        tables,
        "SELECT x, y FROM it WHERE false UNION ALL (SELECT DISTINCT x AS a, y AS a FROM it ORDER BY 1 LIMIT 1)",
        json!([{"x": 1, "y": 20}]),
    );
    assert_tables(
        tables,
        "SELECT x, y FROM it WHERE false UNION ALL (SELECT DISTINCT 0 - x AS a, y AS a FROM it ORDER BY 0 - x LIMIT 1)",
        json!([{"x": -2, "y": 10}]),
    );
    assert_tables(
        tables,
        "SELECT x, y FROM it WHERE false UNION ALL (SELECT DISTINCT x AS a, y AS a FROM it ORDER BY x + 1 LIMIT 1)",
        json!([{"x": 1, "y": 20}]),
    );
    assert_tables(
        tables,
        "SELECT x, y FROM it WHERE false UNION ALL (SELECT DISTINCT x AS a, count(*) % 2 AS a FROM it GROUP BY x, y ORDER BY x LIMIT 1)",
        json!([{"x": 1, "y": 1}]),
    );
    assert_tables(
        tables,
        "SELECT x, y FROM it WHERE false UNION ALL (SELECT x AS a, y AS a FROM it ORDER BY x LIMIT 1)",
        json!([{"x": 1, "y": 20}]),
    );
    assert_tables(
        &[("it", xyo_rows)],
        "SELECT o, y FROM it WHERE false UNION ALL (SELECT DISTINCT o AS a, y AS a FROM it ORDER BY o.p LIMIT 1)",
        json!([{"o": {"p": 1}, "y": 10}]),
    );
    // Unselected column under DISTINCT inside SetOp must still be rejected.
    assert_tables_fail(
        tables,
        "SELECT x, y FROM it WHERE false UNION ALL (SELECT DISTINCT x AS a, y AS a FROM it ORDER BY z LIMIT 1)",
        "must name a column of the SELECT DISTINCT list",
    );
}

/// P0/P1: Outer set-operation aliases must never leak downward into inner `UNION` deduplication,
/// inner `ORDER BY` / `LIMIT`, or inner `INTERSECT` / `EXCEPT`; dynamic `SELECT *` branches align
/// positionally on matching-arity uniform schemas while preserving heterogeneous PartiQL records.
#[test]
fn setop_outer_alias_isolation_and_dynamic_positional_alignment() {
    let xy_rows = concat!("{\"x\":1,\"y\":20}\n", "{\"x\":2,\"y\":10}\n",);
    let tables = &[("it", xy_rows)];

    // P0: Outer alias must not cause inner UNION (distinct) to double-count matching rows.
    for sql in [
        "SELECT count(*) AS n FROM (SELECT x, y FROM it WHERE false UNION ALL (SELECT x, y FROM it UNION SELECT * FROM it)) AS s",
        "SELECT count(*) AS n FROM (SELECT x AS p, y AS q FROM it WHERE false UNION ALL (SELECT x, y FROM it UNION SELECT x, y FROM it)) AS s",
        "SELECT count(*) AS n FROM (SELECT x AS p, y AS q FROM it WHERE false UNION ALL (SELECT x, y FROM it UNION SELECT * FROM it)) AS s",
        "SELECT count(*) AS n FROM (SELECT x AS p, y AS q FROM it WHERE false UNION ALL (SELECT * FROM it UNION SELECT x, y FROM it)) AS s",
        "SELECT count(*) AS n FROM (SELECT x AS p, y AS q FROM it WHERE false UNION ALL (SELECT * FROM it UNION SELECT x AS a, y AS a FROM it)) AS s",
        "SELECT count(*) AS n FROM (SELECT x AS p, y AS q FROM it WHERE false UNION ALL (SELECT x AS a, y AS a FROM it UNION SELECT * FROM it)) AS s",
    ] {
        assert_tables(tables, sql, json!([{"n": 2}]));
    }

    // P0: Outer alias must not break inner ORDER BY / LIMIT on a dynamic-sibling union.
    assert_tables(
        tables,
        "SELECT x, y FROM it WHERE false UNION ALL (SELECT x, y FROM it UNION ALL SELECT * FROM it WHERE false ORDER BY x DESC LIMIT 1)",
        json!([{"x": 2, "y": 10}]),
    );
    assert_tables(
        tables,
        "SELECT x AS p, y AS q FROM it WHERE false UNION ALL (SELECT x, y FROM it UNION ALL SELECT x, y FROM it WHERE false ORDER BY x DESC LIMIT 1)",
        json!([{"p": 2, "q": 10}]),
    );
    assert_tables(
        tables,
        "SELECT x AS p, y AS q FROM it WHERE false UNION ALL (SELECT x, y FROM it UNION ALL SELECT * FROM it WHERE false ORDER BY x DESC LIMIT 1)",
        json!([{"p": 2, "q": 10}]),
    );
    // Inner ORDER BY on a duplicate-alias static+dynamic union still resolves `a` to the last slot.
    assert_tables(
        tables,
        "SELECT x AS p, y AS q FROM it WHERE false UNION ALL (SELECT x AS a, y AS a FROM it WHERE x = 1 UNION ALL SELECT * FROM it WHERE x = 2 ORDER BY a ASC LIMIT 1)",
        json!([{"p": 2, "q": 10}]),
    );

    // P1: INTERSECT and EXCEPT with dynamic `SELECT *` align positionally (both standalone and nested).
    assert_tables(
        tables,
        "SELECT x, y FROM it WHERE false UNION ALL (SELECT x AS a, y AS a FROM it INTERSECT SELECT * FROM it) ORDER BY x",
        json!([{"x": 1, "y": 20}, {"x": 2, "y": 10}]),
    );
    assert_tables(
        tables,
        "SELECT x AS p, y AS q FROM it WHERE false UNION ALL (SELECT x AS a, y AS a FROM it INTERSECT SELECT * FROM it) ORDER BY p",
        json!([{"p": 1, "q": 20}, {"p": 2, "q": 10}]),
    );
    assert_tables(
        tables,
        "SELECT x, y FROM it WHERE false UNION ALL (SELECT x AS a, y AS a FROM it EXCEPT SELECT * FROM it)",
        json!([]),
    );
    assert_tables(
        tables,
        "SELECT x AS p, y AS q FROM it WHERE false UNION ALL (SELECT x AS a, y AS a FROM it EXCEPT SELECT * FROM it)",
        json!([]),
    );
    assert_tables(
        tables,
        "SELECT x AS p, y AS q FROM it INTERSECT SELECT * FROM it ORDER BY p",
        json!([{"p": 1, "q": 20}, {"p": 2, "q": 10}]),
    );
    assert_tables(
        tables,
        "SELECT x AS p, y AS q FROM it EXCEPT SELECT * FROM it",
        json!([]),
    );
    // Symmetric Dynamic-left + Static-right set operations on uniform input schema.
    assert_tables(
        tables,
        "SELECT * FROM it UNION SELECT x AS p, y AS q FROM it ORDER BY x",
        json!([{"x": 1, "y": 20}, {"x": 2, "y": 10}]),
    );
    assert_tables(
        tables,
        "SELECT * FROM it INTERSECT SELECT x AS p, y AS q FROM it ORDER BY x",
        json!([{"x": 1, "y": 20}, {"x": 2, "y": 10}]),
    );
    assert_tables(
        tables,
        "SELECT * FROM it EXCEPT SELECT x AS p, y AS q FROM it",
        json!([]),
    );
    // Standalone Dynamic-left INTERSECT/EXCEPT with duplicate-alias static right branch.
    assert_tables(
        tables,
        "SELECT * FROM it INTERSECT (SELECT x AS a, y AS a FROM it ORDER BY x) ORDER BY x",
        json!([{"x": 1, "y": 20}, {"x": 2, "y": 10}]),
    );
    assert_tables(
        tables,
        "SELECT * FROM it EXCEPT SELECT x AS a, y AS a FROM it",
        json!([]),
    );
    // Empty dynamic left + duplicate-alias static right must never leak `__logq_setop_slot_*`.
    assert_tables(
        tables,
        "SELECT * FROM it WHERE false UNION ALL SELECT x AS a, y AS a FROM it ORDER BY a",
        json!([{"a": 10}, {"a": 20}]),
    );
    assert_tables(
        tables,
        "SELECT x AS p, y AS q FROM it WHERE false UNION ALL (SELECT * FROM it WHERE false UNION ALL (SELECT x AS a, y AS a FROM it ORDER BY a LIMIT 1))",
        json!([{"p": 2, "q": 10}]),
    );
    // 3-way left-associative chain mixing static, dynamic, and static branches.
    assert_tables(
        tables,
        "SELECT x AS p, y AS q FROM it WHERE x = 1 UNION ALL SELECT * FROM it WHERE x = 2 UNION ALL SELECT x AS a, y AS b FROM it WHERE x = 1 ORDER BY p, q",
        json!([{"p": 1, "q": 20}, {"p": 1, "q": 20}, {"p": 2, "q": 10}]),
    );

    // Heterogeneous JSONL preservation: records with varying field names on the left must not
    // falsely match unrelated field names on the right.
    let hetero_tables = &[("h", "{\"a\":1}\n{\"b\":1}\n"), ("s", "{\"a\":1}\n")];
    assert_tables(
        hetero_tables,
        "SELECT * FROM h INTERSECT SELECT * FROM s",
        json!([{"a": 1}]),
    );
}

/// P0: Batch wildcard (`SELECT *` / `SELECT DISTINCT *`) over a `UNION ALL` whose branches differ
/// in schema must never freeze `*` to the left branch's schema and drop/nullify right-branch fields.
#[test]
fn batch_star_over_union_matches_distinct_and_count_across_pipelines() {
    let xy_rows = concat!("{\"x\":1,\"y\":20}\n", "{\"x\":2,\"y\":10}\n",);
    let tables = &[("it", xy_rows)];
    let left = "SELECT * FROM (SELECT x, y FROM it) t";

    for (name, inner, expected_count) in [
        (
            "uniform",
            format!("{left} UNION ALL SELECT x AS p, y AS q FROM it"),
            2usize,
        ),
        (
            "empty-explicit",
            "SELECT x, y FROM (SELECT x, y FROM it) t WHERE false UNION ALL SELECT x AS p, y AS q FROM it".to_string(),
            2,
        ),
        (
            "empty-star",
            format!("{left} WHERE false UNION ALL SELECT x AS p, y AS q FROM it"),
            2,
        ),
        ("mixed-width", format!("{left} UNION ALL SELECT x AS p FROM it"), 4),
    ] {
        let query = format!("SELECT DISTINCT * FROM ({inner}) s");
        let count_sql = format!("SELECT count(*) AS n FROM ({query}) d");
        for config in CONFIGS {
            let out_rows = run_tables(tables, &query, config);
            assert!(
                out_rows.status.success(),
                "{name} query failed ({config:?}): {}",
                String::from_utf8_lossy(&out_rows.stderr)
            );
            let rows: Vec<serde_json::Value> = serde_json::from_slice(&out_rows.stdout).unwrap();
            let out_count = run_tables(tables, &count_sql, config);
            assert!(
                out_count.status.success(),
                "{name} count failed ({config:?}): {}",
                String::from_utf8_lossy(&out_count.stderr)
            );
            let count_val: serde_json::Value = serde_json::from_slice(&out_count.stdout).unwrap();
            let n = count_val[0]["n"].as_u64().unwrap() as usize;
            assert_eq!(
                rows.len(),
                expected_count,
                "{name} ({config:?}) DISTINCT row count mismatch: rows={rows:?}"
            );
            assert_eq!(
                n, expected_count,
                "{name} ({config:?}) COUNT(*) mismatch: n={n}, rows={rows:?}"
            );
        }
    }
}

/// P0-1, P0-2, P0-3: Mixed dynamic/static set operations must be invariant to heterogeneous JSONL
/// row order (`ab` vs `ba`), symmetric when swapping `UNION`/`INTERSECT` branches, never rewrite
/// heterogeneous field names (`{"b":2}` -> `{"a":2}`), and preserve positional alignment when an
/// empty `UNION ALL SELECT * ... WHERE false` branch is added to a fixed-schema sibling.
#[test]
fn setop_mixed_schema_symmetry_order_invariance_and_empty_branch() {
    let ab_tables = &[("it", "{\"a\":1}\n{\"b\":2}\n"), ("s", "{\"a\":2}\n")];
    let ba_tables = &[("it", "{\"b\":2}\n{\"a\":1}\n"), ("s", "{\"a\":2}\n")];

    // P0-1: Dynamic + Static (explicit or derived) INTERSECT/EXCEPT must not depend on input order.
    for (op, expected) in [
        ("INTERSECT", json!([])),
        ("INTERSECT ALL", json!([])),
        ("EXCEPT", json!([{"a": 1}, {"b": 2}])),
        ("EXCEPT ALL", json!([{"a": 1}, {"b": 2}])),
    ] {
        for right in [
            "SELECT * FROM s",
            "SELECT a FROM s",
            "SELECT * FROM (SELECT a FROM s) u",
        ] {
            let sql = format!("SELECT * FROM it {op} {right}");
            assert_tables_unordered(ab_tables, &sql, expected.clone());
            assert_tables_unordered(ba_tables, &sql, expected.clone());
        }
    }

    // P0-2: Static + Dynamic UNION [ALL] must never rewrite heterogeneous rows (`{"b":2}` -> `{"a":2}`)
    // and must remain symmetric with Dynamic + Static in both row orders.
    let union_expected = json!([{"a": 1}, {"b": 2}, {"a": 2}]);
    for op in ["UNION", "UNION ALL"] {
        for right in ["SELECT * FROM s", "SELECT a FROM s"] {
            let lr = format!("{right} {op} SELECT * FROM it");
            let rl = format!("SELECT * FROM it {op} {right}");
            assert_tables_unordered(ab_tables, &lr, union_expected.clone());
            assert_tables_unordered(ba_tables, &lr, union_expected.clone());
            assert_tables_unordered(ab_tables, &rl, union_expected.clone());
            assert_tables_unordered(ba_tables, &rl, union_expected.clone());
        }
    }

    // Duplicate-alias static branch paired with heterogeneous 2-column dynamic branch must collapse
    // only internal slots and never overwrite unrelated 2-column heterogeneous rows.
    let hetero2_tables = &[
        ("it", "{\"x\":1,\"y\":20}\n"),
        ("h", "{\"c\":1,\"d\":20}\n{\"e\":3,\"f\":4}\n"),
    ];
    assert_tables_unordered(
        hetero2_tables,
        "SELECT x AS a, y AS a FROM it UNION ALL SELECT * FROM h",
        json!([{"a": 20}, {"c": 1, "d": 20}, {"e": 3, "f": 4}]),
    );
    // Empty dynamic left + duplicate-alias static right with UNION (distinct) must deduplicate
    // across BOTH positional slots before collapsing to the logical alias.
    let dup_y_tables = &[("it", "{\"x\":1,\"y\":20}\n{\"x\":2,\"y\":20}\n")];
    assert_tables(
        dup_y_tables,
        "SELECT count(*) AS n FROM (SELECT * FROM it WHERE false UNION SELECT x AS a, y AS a FROM it) z",
        json!([{"n": 2}]),
    );

    // P0-3: Adding an empty `UNION ALL SELECT * FROM it WHERE false` branch to a fixed-schema
    // sibling must preserve positional set-operation semantics in both left/right orientations.
    let xy_tables = &[("it", "{\"x\":1,\"y\":20}\n{\"x\":2,\"y\":10}\n")];
    let star = "SELECT * FROM it";
    let fixed = "SELECT x AS p, y AS q FROM it";
    for (op, expected_n) in [
        ("UNION", 2),
        ("INTERSECT", 2),
        ("INTERSECT ALL", 2),
        ("EXCEPT", 0),
        ("EXCEPT ALL", 0),
        ("UNION ALL", 4),
    ] {
        for rhs in [
            fixed.to_string(),
            format!("{fixed} UNION ALL SELECT * FROM it WHERE false"),
            format!("SELECT * FROM it WHERE false UNION ALL {fixed}"),
            format!("{fixed} UNION ALL SELECT x, y FROM it WHERE false"),
        ] {
            for (l, r) in [(star, rhs.as_str()), (rhs.as_str(), star)] {
                let sql = format!("SELECT count(*) AS n FROM (({l}) {op} ({r})) z");
                assert_tables(xy_tables, &sql, json!([{"n": expected_n}]));
            }
        }
    }
    // Nested empty wildcard branch + duplicate aliases must keep BOTH positional slots until
    // outer alignment completes.
    assert_tables_unordered(
        xy_tables,
        "SELECT * FROM it UNION (SELECT * FROM it WHERE false UNION ALL SELECT x AS a, y AS a FROM it)",
        json!([{"x": 1, "y": 20}, {"x": 2, "y": 10}]),
    );
    assert_tables_unordered(
        xy_tables,
        "SELECT * FROM it INTERSECT (SELECT * FROM it WHERE false UNION ALL SELECT x AS a, y AS a FROM it)",
        json!([{"x": 1, "y": 20}, {"x": 2, "y": 10}]),
    );
}

/// P0-1 (Row / Batch / Spill): Reordering branches of a heterogeneous `UNION ALL` feeding
/// `INTERSECT [ALL]` or `EXCEPT [ALL]` against a static single-column branch must yield the exact
/// same multiset across all execution pipelines (including batch and forced-spill).
#[test]
fn setop_batch_row_spill_heterogeneous_order_invariance() {
    let tables = &[("it", "{\"x\":1,\"y\":20}\n{\"x\":2,\"y\":10}\n")];
    for (op, expected) in [
        ("INTERSECT", json!([])),
        ("INTERSECT ALL", json!([])),
        (
            "EXCEPT",
            json!([{"b": 1}, {"b": 2}, {"x": 1, "y": 20}, {"x": 2, "y": 10}]),
        ),
        (
            "EXCEPT ALL",
            json!([{"b": 1}, {"b": 2}, {"x": 1, "y": 20}, {"x": 2, "y": 10}]),
        ),
    ] {
        let q_narrow_first = format!(
            "(SELECT * FROM (SELECT x AS b FROM it) t UNION ALL SELECT x, y FROM it) {op} SELECT x AS a FROM it"
        );
        let q_wide_first = format!(
            "(SELECT * FROM (SELECT x, y FROM it) t UNION ALL SELECT x AS b FROM it) {op} SELECT x AS a FROM it"
        );
        assert_tables_unordered(tables, &q_narrow_first, expected.clone());
        assert_tables_unordered(tables, &q_wide_first, expected);
    }
}

/// P0-1: `LIMIT` / `OFFSET` pushdown must NOT truncate the dynamic right branch of a
/// `DynamicPositional` `UNION ALL` before full-source schema uniformity is known, while still
/// aligning when the entire right branch is genuinely uniform.
#[test]
fn setop_limit_offset_preserves_dynamic_schema_probe() {
    let hetero = &[("it", "{\"b\":2}\n{\"b\":3}\n{\"c\":4}\n")];
    let full = "SELECT 1 AS a FROM it WHERE b = 2 UNION ALL SELECT * FROM it";

    // Full query keeps heterogeneous right column names intact.
    assert_tables(hetero, full, json!([{"a": 1}, {"b": 2}, {"b": 3}, {"c": 4}]));
    // Prefix LIMIT k must match the first k rows of the full query — never renaming `b` to `a`.
    assert_tables(hetero, &format!("{full} LIMIT 2"), json!([{"a": 1}, {"b": 2}]));
    assert_tables(hetero, &format!("{full} LIMIT 1 OFFSET 1"), json!([{"b": 2}]));
    assert_tables(
        hetero,
        "SELECT 1 AS a FROM it WHERE false UNION ALL SELECT * FROM it LIMIT 1",
        json!([{"b": 2}]),
    );
    assert_tables(
        hetero,
        "SELECT 1 AS a FROM it WHERE b = 2 UNION ALL (SELECT * FROM it ORDER BY b ASC NULLS LAST) LIMIT 2",
        json!([{"a": 1}, {"b": 2}]),
    );
    // Outer aggregation over limited DynamicPositional UNION ALL must see original `b` column.
    assert_tables(
        hetero,
        &format!("SELECT SUM(b) AS n FROM ({full} LIMIT 2) s"),
        json!([{"n": 2}]),
    );
    assert_identical_json(
        hetero,
        &format!("SELECT * FROM ({full}) s WHERE true LIMIT 2"),
        &format!("{full} LIMIT 2"),
    );
    assert_identical_json(
        hetero,
        &format!("SELECT * FROM ({full}) s LIMIT 2"),
        &format!("{full} LIMIT 2"),
    );
    assert_identical_json(
        hetero,
        &format!("WITH c AS ({full}) SELECT * FROM c LIMIT 2"),
        &format!("{full} LIMIT 2"),
    );
    // Pure-batch dynamic right branch (batch_build.rs `right_limit` guard).
    let xy = &[("it", "{\"x\":1,\"y\":20}\n{\"x\":2,\"y\":10}\n")];
    assert_tables(
        xy,
        "SELECT 9 AS a FROM it WHERE false UNION ALL (SELECT * FROM (SELECT x AS b FROM it) t UNION ALL SELECT x, y FROM it) LIMIT 2",
        json!([{"b": 1}, {"b": 2}]),
    );
    // Genuinely uniform right branch STILL aligns to the left's target alias `a` under LIMIT.
    let uniform = &[("it", "{\"b\":2}\n{\"b\":3}\n")];
    assert_tables(uniform, &format!("{full} LIMIT 2"), json!([{"a": 1}, {"a": 2}]));
}

/// P1-A / P1-B: `Inferred` narrow left + nested wide `SetOp` right permits mixed-width PartiQL
/// set operations symmetrically, and empty `Static UNION ALL Dynamic` wrapped in a CTE or derived
/// table retains its fallback target schema names.
#[test]
fn setop_inferred_mixed_width_symmetry_and_derived_target_schema() {
    let s = &[("s", "{\"a\":1,\"b\":2}\n")];
    assert_tables_unordered(
        s,
        "SELECT * FROM (SELECT a FROM s) u UNION ALL (SELECT * FROM (SELECT a FROM s) u2 UNION ALL SELECT a, b FROM s)",
        json!([{"a": 1}, {"a": 1}, {"a": 1, "b": 2}]),
    );
    assert_tables_unordered(
        s,
        "SELECT * FROM (SELECT a FROM s) u INTERSECT (SELECT * FROM (SELECT a FROM s) u2 UNION ALL SELECT a, b FROM s)",
        json!([{"a": 1}]),
    );

    let xy = &[("it", "{\"x\":1,\"y\":20}\n{\"x\":2,\"y\":10}\n")];
    assert_tables_unordered(
        xy,
        "WITH c AS (SELECT x AS p, y AS q FROM it WHERE false UNION ALL SELECT * FROM it WHERE false) SELECT * FROM c UNION ALL SELECT * FROM it",
        json!([{"p": 1, "q": 20}, {"p": 2, "q": 10}]),
    );
    assert_tables_unordered(
        xy,
        "SELECT * FROM (SELECT x AS p, y AS q FROM it WHERE false UNION ALL SELECT * FROM it WHERE false) t UNION ALL SELECT * FROM it",
        json!([{"p": 1, "q": 20}, {"p": 2, "q": 10}]),
    );
}

/// P0-1: Mixed-width `Inferred` + `Static` set operations with implicit (`src.id, dst.id`) or
/// explicit (`AS id, AS id`) duplicate column names must NEVER prematurely finalize the right
/// branch; swapping left/right branches preserves disjointness and counts across all 6 operators.
#[test]
fn setop_mixed_width_inferred_and_duplicate_aliases_are_symmetric() {
    let ids = &[(
        "it",
        "{\"src\":{\"id\":10},\"dst\":{\"id\":1}}\n{\"src\":{\"id\":20},\"dst\":{\"id\":2}}\n",
    )];
    let one = "SELECT * FROM (SELECT dst.id FROM it) t";
    let two_implicit = "SELECT src.id, dst.id FROM it";
    let two_explicit = "SELECT src.id AS id, dst.id AS id FROM it";
    let two_unique = "SELECT src.id AS sid, dst.id FROM it";

    for (op, expected_n) in [
        ("INTERSECT", 0i64),
        ("INTERSECT ALL", 0),
        ("EXCEPT", 2),
        ("EXCEPT ALL", 2),
        ("UNION", 4),
        ("UNION ALL", 4),
    ] {
        for two in [two_implicit, two_explicit, two_unique] {
            for (l, r) in [(one, two), (two, one)] {
                let sql = format!("SELECT count(*) AS n FROM ({l} {op} {r}) z");
                assert_tables(ids, &sql, json!([{"n": expected_n}]));
            }
        }
    }

    // Mixed-width `UNION` keeps both 1-column and 2-column rows distinct before finalization.
    assert_tables_unordered(
        ids,
        "SELECT * FROM (SELECT dst.id FROM it) t UNION SELECT src.id, dst.id FROM it",
        json!([{"id": 1}, {"id": 2}, {"id": 1}, {"id": 2}]),
    );
    assert_tables_unordered(
        ids,
        "SELECT src.id, dst.id FROM it UNION SELECT * FROM (SELECT dst.id FROM it) t",
        json!([{"id": 1}, {"id": 2}, {"id": 1}, {"id": 2}]),
    );
}
