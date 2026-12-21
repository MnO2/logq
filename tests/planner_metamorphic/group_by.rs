use crate::helpers::{
    CONFIGS, IT_ROWS, R_ROWS, assert_identical_json, assert_same_rows_ignoring_col_order, assert_tables,
    assert_tables_fail, assert_tables_unordered, eval_json, explain_tables,
};
use serde_json::json;

/// P0 #1: In a multi-table JOIN, a qualified column (`t.id`) and a bare column (`id`) are distinct
/// expressions — swapping SELECT order, using HAVING, or using DISTINCT ORDER BY must not confuse
/// them.
#[test]
fn join_qualified_and_bare_columns_stay_distinct() {
    let tables = &[("it", IT_ROWS), ("r", R_ROWS)];

    // Swapping SELECT order with independent aliases must preserve each alias's value.
    assert_tables(
        tables,
        "SELECT t.id AS l, id AS rr FROM it AS t JOIN r AS u ON t.id = u.j GROUP BY t.id, id ORDER BY l LIMIT 1",
        json!([{"l": 1, "rr": 3}]),
    );
    assert_tables(
        tables,
        "SELECT id AS rr, t.id AS l FROM it AS t JOIN r AS u ON t.id = u.j GROUP BY t.id, id ORDER BY l LIMIT 1",
        json!([{"rr": 3, "l": 1}]),
    );

    // HAVING on bare `id` must read the bare `id` key (= u.id), not `t.id`.
    assert_tables(
        tables,
        "SELECT t.id AS l, id AS rr FROM it AS t JOIN r AS u ON t.id = u.j GROUP BY t.id, id HAVING id = 3",
        json!([{"l": 1, "rr": 3}]),
    );
    assert_tables(
        tables,
        "SELECT id AS rr, t.id AS l FROM it AS t JOIN r AS u ON t.id = u.j GROUP BY t.id, id HAVING t.id = 1 AND id = 3",
        json!([{"rr": 3, "l": 1}]),
    );

    // DISTINCT ORDER BY must not bind bare `id` to `t.id`.
    assert_tables(
        tables,
        "SELECT DISTINCT t.id AS l, id AS rr FROM it AS t JOIN r AS u ON t.id = u.j ORDER BY 0 - id LIMIT 1",
        json!([{"l": 1, "rr": 3}]),
    );
    assert_tables(
        tables,
        "SELECT DISTINCT id AS rr, t.id AS l FROM it AS t JOIN r AS u ON t.id = u.j ORDER BY 0 - id LIMIT 1",
        json!([{"rr": 3, "l": 1}]),
    );

    // When only `t.id` is grouped, bare `id` is NOT grouped and must be rejected in SELECT/HAVING/ORDER BY.
    assert_tables_fail(
        tables,
        "SELECT id AS rr, t.id AS l FROM it AS t JOIN r AS u ON t.id = u.j GROUP BY t.id",
        "GROUP BY",
    );
    assert_tables_fail(
        tables,
        "SELECT t.id AS l, count(*) AS n FROM it AS t JOIN r AS u ON t.id = u.j GROUP BY t.id HAVING id > 1",
        "HAVING `id` must name an output column or a GROUP BY key",
    );
    assert_tables_fail(
        tables,
        "SELECT t.id AS l, count(*) AS n FROM it AS t JOIN r AS u ON t.id = u.j GROUP BY t.id ORDER BY id",
        "ORDER BY `id` must name an output column or a GROUP BY key",
    );

    // LEFT JOIN: bare `id` takes `u.id` on matched rows and preserves `t.id` on unmatched rows.
    let left_it = concat!("{\"id\":1,\"v\":10}\n", "{\"id\":4,\"v\":40}\n",);
    assert_tables(
        &[("it", left_it), ("r", R_ROWS)],
        "SELECT id AS rr, t.id AS l FROM it AS t LEFT JOIN r AS u ON t.id = u.j GROUP BY t.id, id ORDER BY l",
        json!([{"rr": 3, "l": 1}, {"rr": 4, "l": 4}]),
    );
    // RIGHT JOIN: bare `id` takes `u.id` on all rows (matched and unmatched right).
    let right_r = concat!("{\"j\":1,\"id\":3}\n", "{\"j\":9,\"id\":99}\n",);
    assert_tables(
        &[("it", left_it), ("r", right_r)],
        "SELECT id AS rr, t.id AS l FROM it AS t RIGHT JOIN r AS u ON t.id = u.j GROUP BY t.id, id ORDER BY rr",
        json!([{"rr": 3, "l": 1}, {"rr": 99, "l": null}]),
    );
    // FULL JOIN: matched takes `u.id`, unmatched left keeps `t.id`, unmatched right keeps `u.id`.
    assert_tables(
        &[("it", left_it), ("r", right_r)],
        "SELECT id AS rr, t.id AS l FROM it AS t FULL JOIN r AS u ON t.id = u.j GROUP BY t.id, id ORDER BY rr",
        json!([{"rr": 3, "l": 1}, {"rr": 4, "l": 4}, {"rr": 99, "l": null}]),
    );
}

/// P0 #3: Function name case and single-table qualifier in GROUP BY / SELECT must not change
/// output column names or break outer derived-table references.
#[test]
fn group_by_expression_case_and_qualifier_preserve_output_names() {
    let tables = &[("it", IT_ROWS)];

    for sql in [
        "SELECT upper(s), count(*) FROM it GROUP BY upper(s) AS t ORDER BY t",
        "SELECT UPPER(s), count(*) FROM it GROUP BY upper(s) AS t ORDER BY t",
        "SELECT upper(it.s), count(*) FROM it GROUP BY upper(s) AS t ORDER BY t",
        "SELECT UPPER(it.s), count(*) FROM it GROUP BY upper(s) AS t ORDER BY t",
        "SELECT upper(s), count(*) FROM it GROUP BY UPPER(it.s) AS t ORDER BY t",
    ] {
        assert_tables(
            tables,
            sql,
            json!([{"t": "A", "_2": 1}, {"t": "B", "_2": 1}, {"t": "C", "_2": 1}]),
        );
    }

    // Derived table wrapping must see `sub.t` regardless of function case or qualifier.
    for inner in [
        "SELECT upper(s), count(*) FROM it GROUP BY upper(s) AS t",
        "SELECT UPPER(s), count(*) FROM it GROUP BY upper(s) AS t",
        "SELECT upper(it.s), count(*) FROM it GROUP BY upper(s) AS t",
    ] {
        assert_tables(
            tables,
            &format!("SELECT sub.t FROM ({inner}) AS sub ORDER BY sub.t"),
            json!([{"t": "A"}, {"t": "B"}, {"t": "C"}]),
        );
    }

    // Reusing the SELECT alias of a case/qualifier-variant GROUP BY expression in another SELECT item.
    for sql in [
        "SELECT UPPER(s) AS u, u || '!' AS e FROM it GROUP BY upper(s) ORDER BY u",
        "SELECT upper(it.s) AS u, u || '!' AS e FROM it GROUP BY upper(s) ORDER BY u",
    ] {
        assert_tables(
            tables,
            sql,
            json!([{"u": "A", "e": "A!"}, {"u": "B", "e": "B!"}, {"u": "C", "e": "C!"}]),
        );
    }

    // In a multi-table JOIN, case still matches the same qualified column, but bare `s` does not match `t.s`.
    let join_tables = &[("it", IT_ROWS), ("r", R_ROWS)];
    assert_tables(
        join_tables,
        "SELECT UPPER(t.s), count(*) FROM it AS t JOIN r AS u ON t.id = u.j GROUP BY upper(t.s) AS x ORDER BY x",
        json!([{"x": "A", "_2": 1}, {"x": "B", "_2": 1}, {"x": "C", "_2": 1}]),
    );
}

/// P1 #5: Nested object/array paths into a GROUP BY key in ORDER BY must work regardless of SELECT
/// column order, renaming, aggregate shadowing, or unselected keys.
#[test]
fn nested_group_by_order_by_is_independent_of_select_order() {
    let tables = &[("it", IT_ROWS)];

    // Object attribute path `o.p` with natural vs compound SELECT layouts.
    assert_tables(
        tables,
        "SELECT o AS z, count(*) AS n FROM it GROUP BY o ORDER BY o.p",
        json!([{"z": {"p": 1}, "n": 1}, {"z": {"p": 2}, "n": 1}, {"z": {"p": 3}, "n": 1}]),
    );
    assert_tables(
        tables,
        "SELECT count(*) AS n, o AS z FROM it GROUP BY o ORDER BY o.p",
        json!([{"n": 1, "z": {"p": 1}}, {"n": 1, "z": {"p": 2}}, {"n": 1, "z": {"p": 3}}]),
    );
    // Qualified single-table path `it.o.p` and expression `o.p + 1`.
    assert_tables(
        tables,
        "SELECT o AS z, count(*) AS n FROM it GROUP BY o ORDER BY it.o.p",
        json!([{"z": {"p": 1}, "n": 1}, {"z": {"p": 2}, "n": 1}, {"z": {"p": 3}, "n": 1}]),
    );
    assert_tables(
        tables,
        "SELECT o AS z, count(*) AS n FROM it GROUP BY o ORDER BY o.p + 1",
        json!([{"z": {"p": 1}, "n": 1}, {"z": {"p": 2}, "n": 1}, {"z": {"p": 3}, "n": 1}]),
    );

    // Array index path `a[0]` regardless of SELECT order.
    assert_tables(
        tables,
        "SELECT a AS z, count(*) AS n FROM it GROUP BY a ORDER BY a[0]",
        json!([{"z": [10, 1], "n": 1}, {"z": [20, 2], "n": 1}, {"z": [30, 3], "n": 1}]),
    );
    assert_tables(
        tables,
        "SELECT count(*) AS n, a AS z FROM it GROUP BY a ORDER BY a[0]",
        json!([{"n": 1, "z": [10, 1]}, {"n": 1, "z": [20, 2]}, {"n": 1, "z": [30, 3]}]),
    );

    // Unselected nested key in ORDER BY (object path & array index).
    assert_tables(
        tables,
        "SELECT count(*) AS n, max(id) AS m FROM it GROUP BY o ORDER BY o.p",
        json!([{"n": 1, "m": 3}, {"n": 1, "m": 2}, {"n": 1, "m": 1}]),
    );
    assert_tables(
        tables,
        "SELECT count(*) AS n, max(id) AS m FROM it GROUP BY a ORDER BY a[0]",
        json!([{"n": 1, "m": 3}, {"n": 1, "m": 2}, {"n": 1, "m": 1}]),
    );

    // Aggregate shadowing the key's raw name (`count(*) AS o`).
    assert_tables(
        tables,
        "SELECT o AS z, count(*) AS o FROM it GROUP BY o ORDER BY o.p",
        json!([{"z": {"p": 1}, "o": 1}, {"z": {"p": 2}, "o": 1}, {"z": {"p": 3}, "o": 1}]),
    );
    assert_tables(
        tables,
        "SELECT count(*) AS o, o AS z FROM it GROUP BY o ORDER BY o.p",
        json!([{"o": 1, "z": {"p": 1}}, {"o": 1, "z": {"p": 2}}, {"o": 1, "z": {"p": 3}}]),
    );

    // SELECT DISTINCT with aliased nested key in ORDER BY.
    assert_tables(
        tables,
        "SELECT DISTINCT o AS z, count(*) % 2 AS m FROM it GROUP BY o, id ORDER BY o.p",
        json!([{"z": {"p": 1}, "m": 1}, {"z": {"p": 2}, "m": 1}, {"z": {"p": 3}, "m": 1}]),
    );
    assert_tables(
        tables,
        "SELECT DISTINCT o AS z FROM it ORDER BY o.p",
        json!([{"z": {"p": 1}}, {"z": {"p": 2}}, {"z": {"p": 3}}]),
    );

    // Multi-table JOIN: `t.o.p` matches `GROUP BY t.o`, while bare `o.p` does not.
    let join_tables = &[("it", IT_ROWS), ("r", R_ROWS)];
    assert_tables(
        join_tables,
        "SELECT t.o AS z, count(*) AS n FROM it AS t JOIN r AS u ON t.id = u.j GROUP BY t.o ORDER BY t.o.p",
        json!([{"z": {"p": 1}, "n": 1}, {"z": {"p": 2}, "n": 1}, {"z": {"p": 3}, "n": 1}]),
    );
    assert_tables_fail(
        join_tables,
        "SELECT t.o AS z, count(*) AS n FROM it AS t JOIN r AS u ON t.id = u.j GROUP BY t.o ORDER BY o.p",
        "ORDER BY `o.p` must name an output column or a GROUP BY key",
    );
}

/// Systematic metamorphic invariants for planner semantics across single-table, JOIN, GROUP BY,
/// HAVING, DISTINCT, derived tables, and set operations.
#[test]
fn metamorphic_planner_invariants_hold_across_all_pipelines() {
    let single = &[("it", IT_ROWS)];
    let joined = &[("it", IT_ROWS), ("r", R_ROWS)];

    // 1. Function case invariance (`upper(s)` <-> `UPPER(s)`): identical values and output names.
    for (base, variant) in [
        (
            "SELECT upper(s), count(*) FROM it GROUP BY upper(s) AS t ORDER BY t",
            "SELECT UPPER(s), count(*) FROM it GROUP BY upper(s) AS t ORDER BY t",
        ),
        (
            "SELECT upper(s) AS u, count(*) AS n FROM it GROUP BY upper(s) HAVING upper(s) > 'A' ORDER BY upper(s)",
            "SELECT UPPER(s) AS u, count(*) AS n FROM it GROUP BY UPPER(s) HAVING Upper(s) > 'A' ORDER BY UPPER(s)",
        ),
        (
            "SELECT DISTINCT upper(s) AS u FROM it ORDER BY upper(s) DESC",
            "SELECT DISTINCT UPPER(s) AS u FROM it ORDER BY Upper(s) DESC",
        ),
        (
            "SELECT upper(t.s), count(*) FROM it AS t JOIN r AS u ON t.id = u.j GROUP BY upper(t.s) AS k HAVING upper(t.s) != 'B' ORDER BY k",
            "SELECT UPPER(t.s), count(*) FROM it AS t JOIN r AS u ON t.id = u.j GROUP BY UPPER(t.s) AS k HAVING Upper(t.s) != 'B' ORDER BY k",
        ),
    ] {
        assert_identical_json(if base.contains("JOIN") { joined } else { single }, base, variant);
    }

    // 2. Single-table qualifier invariance (`s` <-> `it.s`).
    for (base, variant) in [
        (
            "SELECT upper(s), count(*) FROM it GROUP BY upper(s) AS t HAVING upper(s) >= 'B' ORDER BY t",
            "SELECT upper(it.s), count(*) FROM it GROUP BY upper(it.s) AS t HAVING UPPER(it.s) >= 'B' ORDER BY t",
        ),
        (
            "SELECT o AS z, count(*) AS n FROM it GROUP BY o HAVING o.p > 1 ORDER BY o.p",
            "SELECT it.o AS z, count(*) AS n FROM it GROUP BY it.o HAVING it.o.p > 1 ORDER BY it.o.p",
        ),
        (
            "SELECT DISTINCT *, 0-id AS id FROM it ORDER BY 0-id",
            "SELECT DISTINCT it.*, 0-it.id AS id FROM it ORDER BY 0-it.id",
        ),
    ] {
        assert_identical_json(single, base, variant);
    }

    // 3. Swapping independent-alias SELECT columns preserves every column's value (natural <-> compound GroupBy).
    for (tables, base, swapped) in [
        (
            joined as &[(&str, &str)],
            "SELECT t.id AS l, id AS rr, count(*) AS n FROM it AS t JOIN r AS u ON t.id = u.j GROUP BY t.id, id ORDER BY l",
            "SELECT id AS rr, count(*) AS n, t.id AS l FROM it AS t JOIN r AS u ON t.id = u.j GROUP BY t.id, id ORDER BY l",
        ),
        (
            single,
            "SELECT o AS z, count(*) AS n FROM it GROUP BY o ORDER BY o.p",
            "SELECT count(*) AS n, o AS z FROM it GROUP BY o ORDER BY o.p",
        ),
        (
            single,
            "SELECT a AS z, count(*) AS n FROM it GROUP BY a ORDER BY a[0]",
            "SELECT count(*) AS n, a AS z FROM it GROUP BY a ORDER BY a[0]",
        ),
        (
            single,
            "SELECT upper(s) AS u, count(*) AS n FROM it GROUP BY upper(s) HAVING count(*) >= 1 ORDER BY upper(s)",
            "SELECT count(*) AS n, upper(s) AS u FROM it GROUP BY upper(s) HAVING count(*) >= 1 ORDER BY upper(s)",
        ),
    ] {
        assert_same_rows_ignoring_col_order(tables, base, swapped);
    }

    // 4. Adding an unlimited ORDER BY to a set-operation branch must not change set contents.
    for (base, ordered_variant) in [
        (
            "SELECT id AS x, v AS y FROM it INTERSECT SELECT id AS a, v AS a FROM it ORDER BY x",
            "SELECT id AS x, v AS y FROM it INTERSECT (SELECT id AS a, v AS a FROM it ORDER BY a) ORDER BY x",
        ),
        (
            "SELECT id AS x, v AS y FROM it INTERSECT SELECT id AS a, v AS a FROM it ORDER BY x",
            "SELECT id AS x, v AS y FROM it INTERSECT (SELECT id AS a, v AS a FROM it ORDER BY 1 DESC) ORDER BY x",
        ),
        (
            "SELECT id AS x, v AS y FROM it EXCEPT SELECT id AS a, v AS a FROM it ORDER BY x",
            "SELECT id AS x, v AS y FROM it EXCEPT (SELECT id AS a, v AS a FROM it ORDER BY a DESC) ORDER BY x",
        ),
        (
            "SELECT id AS x, v AS y FROM it UNION SELECT id AS a, v AS a FROM it ORDER BY x",
            "SELECT id AS x, v AS y FROM it UNION (SELECT id AS a, v AS a FROM it ORDER BY a DESC) ORDER BY x",
        ),
    ] {
        assert_identical_json(single, base, ordered_variant);
    }

    // 5. Derived table & CTE wrapping preserves visible column names and values.
    for inner in [
        "SELECT UPPER(s), count(*) FROM it GROUP BY upper(s) AS t ORDER BY t",
        "SELECT upper(it.s), count(*) FROM it GROUP BY upper(s) AS t ORDER BY t",
        "SELECT o AS z, count(*) AS n FROM it GROUP BY o ORDER BY o.p",
    ] {
        assert_identical_json(single, inner, &format!("SELECT * FROM ({inner}) AS sub"));
        assert_identical_json(single, inner, &format!("WITH sub AS ({inner}) SELECT * FROM sub"));
    }

    // 6. ORDER BY <expr> <-> ORDER BY <alias> when semantically equivalent.
    for (by_expr, by_alias) in [
        (
            "SELECT DISTINCT *, 0-id AS id FROM it ORDER BY 0-id",
            "SELECT DISTINCT *, 0-id AS id FROM it ORDER BY id",
        ),
        (
            "SELECT DISTINCT upper(s) AS u FROM it ORDER BY UPPER(it.s) DESC",
            "SELECT DISTINCT upper(s) AS u FROM it ORDER BY u DESC",
        ),
        (
            "SELECT upper(s) AS u, count(*) AS n FROM it GROUP BY upper(s) ORDER BY UPPER(s) DESC",
            "SELECT upper(s) AS u, count(*) AS n FROM it GROUP BY upper(s) ORDER BY u DESC",
        ),
    ] {
        assert_identical_json(single, by_expr, by_alias);
    }
}

/// P1: In a multi-table JOIN, natural GROUP BY must reject an ungrouped bare column regardless of
/// SELECT column order (`SELECT id, count(*)` and `SELECT count(*), id` under `GROUP BY t.id`).
#[test]
fn join_natural_group_by_rejects_ungrouped_bare_column_in_any_order() {
    let tables = &[("it", IT_ROWS), ("r", R_ROWS)];

    assert_tables_fail(
        tables,
        "SELECT id, count(*) AS n FROM it AS t JOIN r AS u ON t.id = u.j GROUP BY t.id",
        "GROUP BY",
    );
    assert_tables_fail(
        tables,
        "SELECT count(*) AS n, id FROM it AS t JOIN r AS u ON t.id = u.j GROUP BY t.id",
        "GROUP BY",
    );
    // Qualified key and explicit GROUP BY AS alias continue to work in any order.
    assert_tables(
        tables,
        "SELECT t.id, count(*) AS n FROM it AS t JOIN r AS u ON t.id = u.j GROUP BY t.id ORDER BY t.id",
        json!([{"id": 1, "n": 1}, {"id": 2, "n": 1}, {"id": 3, "n": 1}]),
    );
    assert_tables(
        tables,
        "SELECT k, count(*) AS n FROM it AS t JOIN r AS u ON t.id = u.j GROUP BY t.id AS k ORDER BY k",
        json!([{"k": 1, "n": 1}, {"k": 2, "n": 1}, {"k": 3, "n": 1}]),
    );
}

/// Qualified `GROUP BY t.g` with bare `SELECT g AS key0` must recognize `g` as the grouped key,
/// preserve the `AS key0` alias in both debug and release builds, and resolve `ORDER BY` over both
/// the alias and expressions referencing `g`.
#[test]
fn groupby_qualified_key_preserves_select_alias_and_orderby() {
    let rows = concat!(
        "{\"g\":\"a\",\"f\":1.5}\n",
        "{\"g\":\"a\",\"f\":2.5}\n",
        "{\"g\":\"b\",\"f\":1.0}\n",
    );
    let tables = &[("b", rows)];

    assert_tables(
        tables,
        "SELECT g AS key0, COUNT(*) AS n FROM b GROUP BY b.g ORDER BY key0",
        json!([{"key0": "a", "n": 2}, {"key0": "b", "n": 1}]),
    );
    assert_tables(
        tables,
        "SELECT g AS key0, SUM(f) AS s FROM b GROUP BY b.g HAVING COUNT(*) >= 1 ORDER BY SUM(f) + 1 DESC, key0",
        json!([{"key0": "a", "s": 4.0}, {"key0": "b", "s": 1.0}]),
    );
    assert_tables(
        tables,
        "SELECT g AS key0, COUNT(*) AS n FROM b AS x GROUP BY x.g ORDER BY key0",
        json!([{"key0": "a", "n": 2}, {"key0": "b", "n": 1}]),
    );
}

/// Regression: `GROUP BY` on an explicitly aliased single table `FROM it t` must keep bare `t`
/// (which falls back to the whole row when attribute `t` is missing) distinct from qualified `t.t`
/// (attribute `t` of the row), regardless of `GROUP BY` key order.
#[test]
fn group_by_keeps_bare_table_alias_distinct_from_self_named_field() {
    let no_t = &[("it", "{\"id\":1,\"x\":3}\n{\"id\":2,\"x\":1}\n")];
    let mixed = &[("it", "{\"id\":1,\"t\":{\"k\":9}}\n{\"id\":2,\"x\":1}\n")];

    for keys in ["t, t.t", "t.t, t"] {
        assert_tables_unordered(
            no_t,
            &format!("SELECT t AS obj, t.t AS prop FROM it t GROUP BY {keys}"),
            json!([
                {"obj": {"id": 1, "x": 3}, "prop": null},
                {"obj": {"id": 2, "x": 1}, "prop": null}
            ]),
        );
        assert_tables_unordered(
            mixed,
            &format!("SELECT t AS obj, t.t AS prop FROM it t GROUP BY {keys}"),
            json!([
                {"obj": {"k": 9}, "prop": {"k": 9}},
                {"obj": {"id": 2, "x": 1}, "prop": null}
            ]),
        );
    }

    assert_tables_unordered(
        mixed,
        "SELECT t.t AS prop, t.t.k AS k FROM it t GROUP BY t.t",
        json!([{"prop": {"k": 9}, "k": 9}, {"prop": null, "k": null}]),
    );
    assert_tables_fail(
        no_t,
        "SELECT t AS obj FROM it t GROUP BY t.t",
        "Group By statement mismatch",
    );
    assert_tables_fail(
        mixed,
        "SELECT t AS obj, t.t AS prop FROM it t GROUP BY t",
        "Group By statement mismatch",
    );
}

#[test]
fn distinct_and_group_by_reject_invalid_star_and_arity_mismatch() {
    let tables = &[("it", IT_ROWS)];
    for (sql, expected_err) in [
        (
            "SELECT count(*) AS n FROM it GROUP BY id ORDER BY count()",
            "count expects 1 argument(s), got 0",
        ),
        (
            "SELECT DISTINCT count(*) AS n FROM it GROUP BY id ORDER BY count()",
            "must name a column of the SELECT DISTINCT list",
        ),
        (
            "SELECT DISTINCT count(*) AS n, id FROM it GROUP BY id ORDER BY count()",
            "count expects 1 argument(s), got 0",
        ),
        (
            "SELECT DISTINCT count(*) AS n FROM it GROUP BY id ORDER BY count(*, *)",
            "must name a column of the SELECT DISTINCT list",
        ),
        (
            "SELECT DISTINCT count(*) AS n FROM it GROUP BY id HAVING count() > 0",
            "count expects 1 argument(s), got 0",
        ),
        (
            "SELECT DISTINCT upper('a') AS r FROM it ORDER BY upper('a', *)",
            "upper expects 1 argument(s), got 2",
        ),
        (
            "SELECT DISTINCT upper(s) AS r FROM it ORDER BY upper(s, *)",
            "must name a column of the SELECT DISTINCT list",
        ),
    ] {
        assert_tables_fail(tables, sql, expected_err);
    }
    assert_tables(
        tables,
        "SELECT DISTINCT count(*) AS n FROM it GROUP BY id ORDER BY count(*)",
        json!([{"n": 1}]),
    );
    assert_tables(
        tables,
        "SELECT DISTINCT upper('a') AS r FROM it ORDER BY UPPER('a')",
        json!([{"r": "A"}]),
    );
}

#[test]
fn volatile_aggregates_and_order_by_stay_independent() {
    let tables = &[("it", IT_ROWS)];

    // Volatile compound aggregates must not be collapsed into one aggregate state.
    for sql in [
        "SELECT sum(random()) + 0 AS a, sum(random()) + 0 AS b FROM it",
        "SELECT sum(rand()) + 0 AS a, sum(rand()) + 0 AS b FROM it",
        "SELECT sum(cardinality(shuffle(a))) + 0 AS a, sum(cardinality(shuffle(a))) + 0 AS b FROM it",
    ] {
        let plan = explain_tables(tables, sql);
        assert!(
            plan.contains("__logq_agg_1") && plan.contains("__logq_agg_2"),
            "expected two distinct aggregate bindings for `{sql}`:\n{plan}"
        );
    }

    // Deterministic compound aggregates still share one aggregate binding.
    let det_plan = explain_tables(tables, "SELECT sum(v) + 0 AS a, sum(v) + 1 AS b FROM it");
    assert!(det_plan.contains("__logq_agg_1"), "plan:\n{det_plan}");
    assert!(!det_plan.contains("__logq_agg_2"), "plan:\n{det_plan}");

    // `ORDER BY random()` must not reuse `SELECT random() AS r`, while `ORDER BY r` sorts by `r`.
    let order_call_plan = explain_tables(tables, "SELECT random() AS r FROM it ORDER BY random()");
    assert!(
        order_call_plan.contains("__order_0"),
        "expected fresh hidden sort key for `ORDER BY random()`:\n{order_call_plan}"
    );
    let order_twice_plan = explain_tables(tables, "SELECT id FROM it ORDER BY random(), random()");
    assert!(
        order_twice_plan.contains("__order_0") && order_twice_plan.contains("__order_1"),
        "expected two distinct hidden sort keys for `ORDER BY random(), random()`:\n{order_twice_plan}"
    );

    for sql in [
        "SELECT random() AS r FROM it ORDER BY r ASC",
        "SELECT DISTINCT random() AS r FROM it ORDER BY r ASC",
        "SELECT DISTINCT sum(random()) AS r FROM it GROUP BY id ORDER BY r ASC",
    ] {
        for config in CONFIGS {
            let rows = eval_json(tables, sql, config);
            let vals: Vec<f64> = rows
                .as_array()
                .unwrap()
                .iter()
                .map(|row| row["r"].as_f64().unwrap())
                .collect();
            assert_eq!(vals.len(), 3, "sql=`{sql}` config={config:?}");
            assert!(
                vals.windows(2).all(|w| w[0] <= w[1]),
                "expected sorted values for `{sql}` ({config:?}), got {vals:?}"
            );
        }
    }

    // Under `SELECT DISTINCT`, pure special forms (`COALESCE`, `NULLIF`) still bind to their
    // selected columns even when an output alias shadows an input column.
    assert_tables(
        tables,
        "SELECT DISTINCT coalesce(v, 0) AS key0, NOT (v BETWEEN 0 AND 2) AS v FROM it ORDER BY Coalesce(v, 0) ASC",
        json!([
            {"key0": 1, "v": false},
            {"key0": 2, "v": false},
            {"key0": 3, "v": true}
        ]),
    );
    assert_tables(
        tables,
        "SELECT DISTINCT nullif(v, 2) AS key0, 0 AS v FROM it GROUP BY it.v ORDER BY NULLIF(v, 2) ASC NULLS LAST",
        json!([
            {"key0": 1, "v": 0},
            {"key0": 3, "v": 0},
            {"key0": null, "v": 0}
        ]),
    );

    // Under `SELECT DISTINCT`, repeating a volatile aggregate in `ORDER BY` cannot alias the selected one.
    assert_tables_fail(
        tables,
        "SELECT DISTINCT sum(random()) AS r FROM it GROUP BY id ORDER BY sum(random())",
        "SELECT DISTINCT",
    );

    // End-to-end check that `json_array_contains` stays exact beyond 64-bit integer bounds.
    assert_tables(
        tables,
        "SELECT json_array_contains('[-9223372036854775809]', -9223372036854775808) AS a, \
                json_array_contains('[-9223372036854775808]', -9223372036854775808) AS b, \
                json_array_contains('[18446744073709551617]', 18446744073709551616.0) AS c, \
                json_array_contains('[18446744073709551616]', 18446744073709551616.0) AS d \
         FROM it LIMIT 1",
        json!([{"a": false, "b": true, "c": false, "d": true}]),
    );
}
