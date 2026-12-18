use crate::helpers::{IT_ROWS, R_ROWS, assert_tables, assert_tables_fail};
use serde_json::json;

/// P1 #4: `SELECT DISTINCT *, <expr> AS col ORDER BY <expr>` (and `t.*`) must bind `<expr>` to the
/// trailing column that overrides `*`, instead of skipping rewrites and evaluating `<expr>` twice.
#[test]
fn distinct_star_order_by_uses_trailing_overriding_columns() {
    let tables = &[("it", IT_ROWS)];

    // Without DISTINCT, DISTINCT + ORDER BY id, and DISTINCT + ORDER BY 0-id must all pick id=-3.
    let expected_top = json!([{"id": -3, "v": 1, "s": "c", "o": {"p": 1}, "a": [10, 1]}]);
    for sql in [
        "SELECT *, 0-id AS id FROM it ORDER BY 0-id LIMIT 1",
        "SELECT DISTINCT *, 0-id AS id FROM it ORDER BY id LIMIT 1",
        "SELECT DISTINCT *, 0-id AS id FROM it ORDER BY 0-id LIMIT 1",
        "SELECT DISTINCT *, 0-id AS id FROM it ORDER BY (0-id) * 2 LIMIT 1",
        "SELECT DISTINCT t.*, 0-id AS id FROM it AS t ORDER BY 0-id LIMIT 1",
        "SELECT DISTINCT t.*, 0-t.id AS id FROM it AS t ORDER BY 0-id LIMIT 1",
        "SELECT DISTINCT t.*, 0-id AS id FROM it AS t ORDER BY 0-t.id LIMIT 1",
    ] {
        assert_tables(tables, sql, expected_top.clone());
    }

    // When `*` follows `0-id AS id`, `*` overwrites `id` back to the raw input `id`, so `0-id`
    // must be evaluated once on the raw `id` (= -3 for id=3).
    assert_tables(
        tables,
        "SELECT DISTINCT 0-id AS id, * FROM it ORDER BY 0-id LIMIT 1",
        json!([{"id": 3, "v": 1, "s": "c", "o": {"p": 1}, "a": [10, 1]}]),
    );
    // Function case and single-table qualifier after `*`.
    assert_tables(
        tables,
        "SELECT DISTINCT *, upper(s) AS s FROM it ORDER BY UPPER(it.s) DESC LIMIT 1",
        json!([{"id": 3, "v": 1, "s": "C", "o": {"p": 1}, "a": [10, 1]}]),
    );
    // Trailing duplicate name keeps the last expression (`id + 1`).
    assert_tables(
        tables,
        "SELECT DISTINCT *, 0-id AS id, id + 1 AS id FROM it ORDER BY id + 1 LIMIT 1",
        json!([{"id": 2, "v": 3, "s": "a", "o": {"p": 3}, "a": [30, 3]}]),
    );

    // Qualified star in a multi-table JOIN with trailing computed column from the other table.
    let join_tables = &[("it", IT_ROWS), ("r", R_ROWS)];
    assert_tables(
        join_tables,
        "SELECT DISTINCT t.*, 0-u.id AS id FROM it AS t JOIN r AS u ON t.id = u.j ORDER BY 0-u.id LIMIT 1",
        json!([{"id": -3, "v": 3, "s": "a", "o": {"p": 3}, "a": [30, 3]}]),
    );
}

/// P1-1 & P1-2: Nested `ORDER BY` uses out-of-band `Record::slot_group()` provenance (never
/// testing slot field existence), and dynamic `ORDER BY` hidden sort expressions live in
/// out-of-band `Record::hidden` so arbitrary JSON keys (including `\u0000` and `__order_*`) are
/// never misread, overwritten, or deleted across all pipelines including external sort spill.
#[test]
fn order_by_slot_group_provenance_and_out_of_band_hidden_sort_keys() {
    // P1-1: User JSON containing literal internal slot names (with or without `\u0000`).
    for raw in [
        "{\"a\":9,\"\\u0000__logq_setop_slot_g1_1\":1}\n{\"a\":3}\n",
        "{\"a\":9,\"__logq_setop_slot_g1_1\":1}\n{\"a\":3}\n",
    ] {
        let tables = &[("it", raw)];
        let top = "SELECT * FROM it UNION ALL SELECT 1 AS a, 2 AS a FROM it WHERE false ORDER BY a LIMIT 1";
        let wrap = format!("SELECT * FROM it WHERE false UNION ALL ({top})");
        assert_tables(tables, top, json!([{"a": 3}]));
        assert_tables(tables, &wrap, json!([{"a": 3}]));
        let wrap_expr = "SELECT * FROM it WHERE false UNION ALL (SELECT * FROM it UNION ALL SELECT 1 AS a, 2 AS a FROM it WHERE false ORDER BY a + 0 LIMIT 1)";
        assert_tables(tables, wrap_expr, json!([{"a": 3}]));
    }

    // P1-2: User JSON containing literal hidden sort column names (both NUL-prefixed and plain).
    let nul_hidden = &[("it", "{\"a\":9,\"\\u0000__logq_order_post_0\":1}\n{\"a\":3}\n")];
    let expected_nul = json!([{"a": 3}, {"a": 9, "\u{0}__logq_order_post_0": 1}]);
    assert_tables(nul_hidden, "SELECT * FROM it ORDER BY a", expected_nul.clone());
    assert_tables(nul_hidden, "SELECT * FROM it ORDER BY a + 0", expected_nul);

    let plain_hidden = &[(
        "it",
        "{\"a\":1,\"__order_post_0\":20,\"__order_in_0\":7,\"o\":{\"b\":2}}\n{\"a\":1,\"__order_post_0\":10,\"__order_in_0\":8,\"o\":{\"b\":1}}\n",
    )];
    // Simultaneous hidden expression (`a + 0` -> hidden `__order_post_0`) AND user column `__order_post_0`.
    assert_tables(
        plain_hidden,
        "SELECT * FROM it ORDER BY a + 0, __order_post_0",
        json!([
            {"a": 1, "__order_post_0": 10, "__order_in_0": 8, "o": {"b": 1}},
            {"a": 1, "__order_post_0": 20, "__order_in_0": 7, "o": {"b": 2}},
        ]),
    );
    // Flattened nested sort path (`o.b`) and qualified star (`t.*`) keep user hidden-looking keys intact.
    assert_tables(
        plain_hidden,
        "SELECT * FROM it ORDER BY o.b",
        json!([
            {"a": 1, "__order_post_0": 10, "__order_in_0": 8, "o": {"b": 1}},
            {"a": 1, "__order_post_0": 20, "__order_in_0": 7, "o": {"b": 2}},
        ]),
    );
    assert_tables(
        plain_hidden,
        "SELECT t.* FROM it AS t ORDER BY t.__order_post_0",
        json!([
            {"a": 1, "__order_post_0": 10, "__order_in_0": 8, "o": {"b": 1}},
            {"a": 1, "__order_post_0": 20, "__order_in_0": 7, "o": {"b": 2}},
        ]),
    );
    // `SELECT *, <expr>` with overriding alias keeps user `__order_in_0` untouched.
    assert_tables(
        plain_hidden,
        "SELECT *, 0 - __order_post_0 AS __order_post_0 FROM it ORDER BY __order_post_0",
        json!([
            {"a": 1, "__order_post_0": -20, "__order_in_0": 7, "o": {"b": 2}},
            {"a": 1, "__order_post_0": -10, "__order_in_0": 8, "o": {"b": 1}},
        ]),
    );
}

#[test]
fn single_table_bare_name_resolution_is_independent_of_qualifiers() {
    // Unaliased single-table `FROM it` binds `it` only as a qualifier (`it.col`, `it.*`);
    // bare `it` stays a plain column lookup (matching the Lean model) both with and without
    // qualified `it.*` references elsewhere in the query.
    let no_it = &[("it", "{\"id\":2}\n{\"id\":1}\n")];
    for sql in [
        "SELECT id FROM it WHERE it IS MISSING ORDER BY id",
        "SELECT id FROM it WHERE it IS MISSING ORDER BY it.id",
        "WITH it AS (SELECT id FROM it) SELECT id FROM it WHERE it IS MISSING ORDER BY id",
        "WITH it AS (SELECT id FROM it) SELECT id FROM it WHERE it IS MISSING ORDER BY it.id",
    ] {
        assert_tables(no_it, sql, json!([{"id": 1}, {"id": 2}]));
    }
    for sql in [
        "SELECT * FROM it WHERE it IS MISSING ORDER BY id",
        "SELECT it.* FROM it WHERE it IS MISSING ORDER BY id",
    ] {
        assert_tables(no_it, sql, json!([{"id": 1}, {"id": 2}]));
    }
    for sql in [
        "SELECT count(it) AS n FROM it WHERE id > 0",
        "SELECT count(it) AS n FROM it WHERE it.id > 0",
        "WITH it AS (SELECT id FROM it) SELECT count(it) AS n FROM it WHERE id > 0",
        "WITH it AS (SELECT id FROM it) SELECT count(it) AS n FROM it WHERE it.id > 0",
    ] {
        assert_tables(no_it, sql, json!([{"n": 0}]));
    }

    // Input field literally named `it` stays the bare column while `it.id` still qualifies the table row.
    let with_it = &[("it", "{\"id\":2,\"it\":20}\n{\"id\":1,\"it\":null}\n")];
    for sql in ["SELECT it FROM it ORDER BY id", "SELECT it FROM it ORDER BY it.id"] {
        assert_tables(with_it, sql, json!([{"it": null}, {"it": 20}]));
    }
    let with_nested_it = &[("it", "{\"id\":2,\"it\":{\"id\":1}}\n{\"id\":1,\"it\":{\"id\":99}}\n")];
    for sql in ["SELECT it FROM it ORDER BY id", "SELECT it FROM it ORDER BY it.id"] {
        assert_tables(with_nested_it, sql, json!([{"it": {"id": 99}}, {"it": {"id": 1}}]));
    }
    let with_array_it = &[("it", "{\"id\":2,\"it\":[20]}\n{\"id\":1,\"it\":[10]}\n")];
    assert_tables(
        with_array_it,
        "SELECT it[0] AS v FROM it ORDER BY it.id",
        json!([{"v": 10}, {"v": 20}]),
    );
    for sql in [
        "SELECT count(it) AS n FROM it WHERE id > 0",
        "SELECT count(it) AS n FROM it WHERE it.id > 0",
    ] {
        assert_tables(with_it, sql, json!([{"n": 1}]));
    }

    // Explicit `AS x` hides `it` and binds `x` (including bare whole-row fallback) consistently.
    for sql in [
        "SELECT id FROM it AS x WHERE it IS MISSING ORDER BY id",
        "SELECT id FROM it AS x WHERE it IS MISSING ORDER BY x.id",
    ] {
        assert_tables(no_it, sql, json!([{"id": 1}, {"id": 2}]));
    }
    for sql in [
        "SELECT id FROM it AS x WHERE x IS MISSING ORDER BY id",
        "SELECT id FROM it AS x WHERE x IS MISSING ORDER BY x.id",
        "SELECT id FROM it AS it WHERE it IS MISSING ORDER BY id",
        "SELECT id FROM it AS it WHERE it IS MISSING ORDER BY it.id",
    ] {
        assert_tables(no_it, sql, json!([]));
    }
}

#[test]
fn array_alias_in_order_by_expression_prefers_input_and_falls_back_to_alias() {
    let no_z = &[(
        "it",
        "{\"id\":2,\"arr\":[2],\"objs\":[{\"k\":20}]}\n{\"id\":1,\"arr\":[1],\"objs\":[{\"k\":10}]}\n",
    )];
    assert_tables(
        no_z,
        "SELECT arr AS z FROM it ORDER BY z[0] + 0 LIMIT 1",
        json!([{"z": [1]}]),
    );
    assert_tables(
        no_z,
        "SELECT arr AS z FROM it ORDER BY arr[0] + 0 LIMIT 1",
        json!([{"z": [1]}]),
    );
    assert_tables(
        no_z,
        "SELECT objs AS z FROM it ORDER BY z[0].k + 0 LIMIT 1",
        json!([{"z": [{"k": 10}]}]),
    );

    // Input field `z` takes precedence over SELECT alias `AS z`, including when `z` is an empty array.
    let with_z = &[("it", "{\"arr\":[100],\"z\":[1]}\n{\"arr\":[1],\"z\":[100]}\n")];
    assert_tables(
        with_z,
        "SELECT arr AS z FROM it ORDER BY z[0] + 0 LIMIT 1",
        json!([{"z": [100]}]),
    );
    let empty_z = &[("it", "{\"arr\":[1],\"z\":[]}\n{\"arr\":[100],\"z\":[5]}\n")];
    assert_tables(
        empty_z,
        "SELECT arr AS z FROM it ORDER BY z[0] + 0 ASC NULLS LAST LIMIT 1",
        json!([{"z": [100]}]),
    );

    // Unrelated WHERE mentions of `z` must not suppress alias fallback on dynamic schemas.
    for where_clause in ["", " WHERE true OR z = 0", " WHERE true OR z IS MISSING"] {
        assert_tables(
            no_z,
            &format!("SELECT id + 1 AS z FROM it{where_clause} ORDER BY z + 0 LIMIT 1"),
            json!([{"z": 2}]),
        );
        assert_tables(
            no_z,
            &format!("SELECT arr AS z FROM it{where_clause} ORDER BY z[0] + 0 LIMIT 1"),
            json!([{"z": [1]}]),
        );
    }

    // `SELECT *` and `SELECT t.*` must check root-attribute presence (`z IS NOT MISSING`), matching
    // non-star projections when `z` is missing, `null`, `[]`, or `{}`.
    assert_tables(
        empty_z,
        "SELECT *, arr AS z FROM it ORDER BY z[0] + 0 ASC NULLS LAST LIMIT 1",
        json!([{"arr": [100], "z": [100]}]),
    );
    assert_tables(
        empty_z,
        "SELECT t.*, arr AS z FROM it t ORDER BY z[0] + 0 ASC NULLS LAST LIMIT 1",
        json!([{"arr": [100], "z": [100]}]),
    );
    let null_z = &[("it", "{\"arr\":[1],\"z\":null}\n{\"arr\":[100],\"z\":[5]}\n")];
    assert_tables(
        null_z,
        "SELECT *, arr AS z FROM it ORDER BY z[0] + 0 ASC NULLS LAST LIMIT 1",
        json!([{"arr": [100], "z": [100]}]),
    );
    let empty_obj_z = &[(
        "it",
        "{\"obj\":{\"k\":1},\"z\":{}}\n{\"obj\":{\"k\":100},\"z\":{\"k\":5}}\n",
    )];
    assert_tables(
        empty_obj_z,
        "SELECT obj AS z FROM it ORDER BY z.k + 0 ASC NULLS LAST LIMIT 1",
        json!([{"z": {"k": 100}}]),
    );
    assert_tables(
        empty_obj_z,
        "SELECT *, obj AS z FROM it ORDER BY z.k + 0 ASC NULLS LAST LIMIT 1",
        json!([{"obj": {"k": 100}, "z": {"k": 100}}]),
    );

    // Bare indexed / nested alias paths (`z[0]`, `z.n`) match expression paths (`z[0] + 0`,
    // `z.n + 0`): input-first when `z` exists (including `[]`/`null`/`{}`), alias-second when absent.
    let nested_no_z = &[("it", "{\"v\":[1,2],\"o\":{\"n\":1}}\n{\"v\":[5],\"o\":{\"n\":5}}\n")];
    for key in ["z[0]", "z[0] + 0", "v[0]"] {
        assert_tables(
            nested_no_z,
            &format!("SELECT v AS z FROM it ORDER BY {key} DESC LIMIT 1"),
            json!([{"z": [5]}]),
        );
    }
    for key in ["z.n", "z.n + 0", "o.n"] {
        assert_tables(
            nested_no_z,
            &format!("SELECT o AS z FROM it ORDER BY {key} DESC LIMIT 1"),
            json!([{"z": {"n": 5}}]),
        );
    }
    assert_tables(
        empty_z,
        "SELECT arr AS z FROM it ORDER BY z[0] ASC NULLS LAST LIMIT 1",
        json!([{"z": [100]}]),
    );
    assert_tables(
        empty_z,
        "SELECT *, arr AS z FROM it ORDER BY z[0] ASC NULLS LAST LIMIT 1",
        json!([{"arr": [100], "z": [100]}]),
    );
    assert_tables(
        empty_z,
        "SELECT t.*, arr AS z FROM it t ORDER BY z[0] ASC NULLS LAST LIMIT 1",
        json!([{"arr": [100], "z": [100]}]),
    );
    assert_tables(
        empty_obj_z,
        "SELECT *, obj AS z FROM it ORDER BY z.k ASC NULLS LAST LIMIT 1",
        json!([{"obj": {"k": 100}, "z": {"k": 100}}]),
    );

    // Under `DISTINCT` and `GROUP BY`, array-indexed alias paths (`z[0]`) resolve against the
    // output alias (matching DuckDB), while dotted `o AS z ... ORDER BY z.n` stays rejected.
    let dup_arr = &[("it", "{\"v\":[1,2]}\n{\"v\":[5]}\n{\"v\":[1,2]}\n")];
    for sql in [
        "SELECT DISTINCT v AS z FROM it ORDER BY z[0] DESC",
        "SELECT DISTINCT v AS z FROM it ORDER BY z[0] + 0 DESC",
        "SELECT v AS z FROM it GROUP BY v ORDER BY z[0] DESC",
        "SELECT v AS z FROM it GROUP BY v ORDER BY z[0] + 0 DESC",
    ] {
        assert_tables(dup_arr, sql, json!([{"z": [5]}, {"z": [1, 2]}]));
    }
    assert_tables_fail(
        nested_no_z,
        "SELECT DISTINCT o AS z FROM it ORDER BY z.n DESC",
        "must name a column of the SELECT DISTINCT list",
    );
}

#[test]
fn select_value_array_avoids_implicit_name_collisions() {
    let rows = &[(
        "it",
        "{\"id\":2,\"_1\":90,\"__1\":99}\n{\"id\":1,\"_1\":80,\"__1\":88}\n",
    )];
    assert_tables(
        rows,
        "SELECT VALUE [id + 1, _1] FROM it",
        json!([{"__1": 3, "_1": 90}, {"__1": 2, "_1": 80}]),
    );
    assert_tables(
        rows,
        "SELECT VALUE [id + 1, __1, _1] FROM it",
        json!([{"___1": 3, "__1": 99, "_1": 90}, {"___1": 2, "__1": 88, "_1": 80}]),
    );
    assert_tables(
        rows,
        "SELECT DISTINCT VALUE [id + 1, _1] FROM it ORDER BY __1 ASC",
        json!([{"__1": 2, "_1": 80}, {"__1": 3, "_1": 90}]),
    );
    // Explicit duplicate path names keep last-occurrence-wins semantics.
    let dup = &[("it", "{\"x\":7}\n")];
    assert_tables(dup, "SELECT VALUE [x, x] FROM it", json!([{"x": 7}]));
}
