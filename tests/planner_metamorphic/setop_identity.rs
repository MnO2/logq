use crate::helpers::{assert_identical_json, assert_tables, assert_tables_fail, assert_tables_unordered};
use serde_json::json;

/// P0: Set operations (`INTERSECT [ALL]`, `EXCEPT [ALL]`, `UNION [ALL]`) must preserve every
/// positional column on BOTH left and right branches before set comparison/deduplication, even
/// when the left branch has duplicate aliases or default names (`SELECT src.id, dst.id`).
#[test]
fn setop_left_duplicate_aliases_preserve_positional_identity() {
    let xy_rows = concat!("{\"x\":1,\"y\":20}\n", "{\"x\":2,\"y\":10}\n",);
    let tables = &[("it", xy_rows)];
    let dup = "SELECT x AS a, y AS a FROM it";
    let other = "SELECT x + 100 AS p, y AS q FROM it";
    let empty = "SELECT x, y FROM it WHERE false UNION ALL ";

    for (op, expected) in [
        ("INTERSECT", 0i64),
        ("INTERSECT ALL", 0),
        ("EXCEPT", 2),
        ("EXCEPT ALL", 2),
        ("UNION", 4),
        ("UNION ALL", 4),
    ] {
        let inner = format!("{dup} {op} {other}");
        let right_dup = format!("{other} {op} {dup}");
        let renamed = inner.replace("y AS a", "y AS b");
        let wrapped = format!("{empty}({inner})");
        for body in [inner, right_dup, renamed, wrapped] {
            let sql = format!("SELECT count(*) AS n FROM ({body}) AS z");
            assert_tables(tables, &sql, json!([{"n": expected}]));
        }
    }

    // Default duplicate column names from nested paths (`src.id`, `dst.id`) must also compare both columns.
    let nested_rows = concat!(
        "{\"src\":{\"id\":1},\"dst\":{\"id\":20}}\n",
        "{\"src\":{\"id\":2},\"dst\":{\"id\":10}}\n",
    );
    assert_tables(
        &[("it", nested_rows)],
        "SELECT count(*) AS n FROM (SELECT src.id, dst.id FROM it INTERSECT SELECT src.id + 100 AS p, dst.id AS q FROM it) AS z",
        json!([{"n": 0}]),
    );
    assert_tables(
        &[("it", nested_rows)],
        "SELECT count(*) AS n FROM (SELECT src.id, dst.id FROM it EXCEPT SELECT src.id + 100 AS p, dst.id AS q FROM it) AS z",
        json!([{"n": 2}]),
    );
}

/// P0/P1/P2: Heterogeneous JSONL `SELECT * <op> SELECT *` preserves exact PartiQL record identity
/// regardless of input row order; `SELECT * UNION [ALL] <dup-alias>` preserves all positional
/// columns; empty derived-table/CTE `SELECT *` propagates inferred schema; and a user-written
/// `__logq_setop_slot_0` alias never triggers internal-slot assertions.
#[test]
fn setop_heterogeneous_jsonl_dynamic_left_empty_derived_and_user_slot_alias() {
    let assert_unordered = assert_tables_unordered;

    let s_rows = "{\"a\":1}\n";
    let ab_rows = "{\"a\":1}\n{\"b\":1}\n";
    let ba_rows = "{\"b\":1}\n{\"a\":1}\n";
    for it_rows in [ab_rows, ba_rows] {
        let tables = &[("it", it_rows), ("s", s_rows)];
        for (op, expected) in [
            ("INTERSECT", json!([{"a": 1}])),
            ("INTERSECT ALL", json!([{"a": 1}])),
            ("EXCEPT", json!([{"b": 1}])),
            ("EXCEPT ALL", json!([{"b": 1}])),
        ] {
            assert_unordered(tables, &format!("SELECT * FROM it {op} SELECT * FROM s"), expected);
        }
    }
    let hetero_tables = &[("it", ab_rows), ("s", s_rows)];
    assert_unordered(
        hetero_tables,
        "SELECT * FROM it UNION SELECT * FROM s",
        json!([{"a": 1}, {"b": 1}]),
    );
    assert_unordered(
        hetero_tables,
        "SELECT * FROM s UNION SELECT * FROM it",
        json!([{"a": 1}, {"b": 1}]),
    );
    assert_unordered(
        hetero_tables,
        "SELECT * FROM s UNION ALL SELECT * FROM it",
        json!([{"a": 1}, {"a": 1}, {"b": 1}]),
    );

    let xy_rows = concat!("{\"x\":1,\"y\":20}\n", "{\"x\":2,\"y\":10}\n",);
    let xy_tables = &[("it", xy_rows)];
    let xy_expected = json!([{"x": 1, "y": 20}, {"x": 2, "y": 10}]);
    let xy_twice = json!([{"x": 1, "y": 20}, {"x": 2, "y": 10}, {"x": 1, "y": 20}, {"x": 2, "y": 10}]);

    // Dynamic left + static right (unique and duplicate aliases).
    assert_unordered(
        xy_tables,
        "SELECT * FROM it UNION SELECT x AS a, y AS b FROM it",
        xy_expected.clone(),
    );
    assert_unordered(
        xy_tables,
        "SELECT * FROM it INTERSECT SELECT x AS a, y AS a FROM it",
        xy_expected.clone(),
    );
    assert_unordered(
        xy_tables,
        "SELECT * FROM it UNION SELECT x AS a, y AS a FROM it",
        xy_expected,
    );
    assert_unordered(
        xy_tables,
        "SELECT * FROM it UNION ALL SELECT x AS a, y AS a FROM it",
        xy_twice,
    );

    // Empty derived-table / CTE `SELECT *` propagates inferred column names into UNION ALL.
    let derived = "SELECT * FROM (SELECT x, y FROM it) t WHERE false UNION ALL SELECT x AS p, y AS q FROM it";
    assert_tables(
        xy_tables,
        &format!("SELECT cast(sum(x) AS integer) AS total FROM ({derived}) z"),
        json!([{"total": 3}]),
    );
    assert_tables(
        xy_tables,
        &format!("{derived} ORDER BY x DESC LIMIT 1"),
        json!([{"x": 2, "y": 10}]),
    );
    // Inferred derived-table setop supports positional ORDER BY and rejects nonexistent columns.
    assert_tables(
        xy_tables,
        &format!("({derived}) ORDER BY 1 DESC LIMIT 1"),
        json!([{"x": 2, "y": 10}]),
    );
    assert_tables_fail(xy_tables, &format!("({derived}) ORDER BY missing_col"), "ORDER BY");
    assert_tables(
        xy_tables,
        "WITH t AS (SELECT x, y FROM it) SELECT cast(sum(x) AS integer) AS total FROM (SELECT * FROM t WHERE false UNION ALL SELECT x AS p, y AS q FROM it) z",
        json!([{"total": 3}]),
    );

    // User-written `__logq_setop_slot_0` alias must work cleanly in debug and release builds.
    assert_tables(
        xy_tables,
        "SELECT x AS __logq_setop_slot_0 FROM it ORDER BY __logq_setop_slot_0",
        json!([{"__logq_setop_slot_0": 1}, {"__logq_setop_slot_0": 2}]),
    );
    assert_tables(
        xy_tables,
        "SELECT x AS __logq_setop_slot_0, y AS __logq_setop_slot_0 FROM it UNION ALL SELECT x AS a, y AS a FROM it",
        json!([
            {"__logq_setop_slot_0": 20},
            {"__logq_setop_slot_0": 10},
            {"__logq_setop_slot_0": 20},
            {"__logq_setop_slot_0": 10}
        ]),
    );
}

/// P0-2: Out-of-band `SlotGroupId` provenance prevents cross-branch internal-slot collisions
/// (even with empty branches), keeps repeated identical duplicate-alias schemas consistent across
/// heterogeneous set operations, and never rewrites raw JSON containing internal-looking keys.
#[test]
fn setop_slot_group_isolation_and_user_slot_keys() {
    let hetero = &[("it", "{\"b\":2}\n{\"b\":3}\n{\"c\":4}\n")];

    // Adding an empty duplicate-alias branch (`1 AS x, 2 AS x`) must not rename a later branch (`z`).
    assert_tables_unordered(
        hetero,
        "SELECT * FROM it UNION ALL SELECT 1 AS x, 2 AS x FROM it WHERE false UNION ALL SELECT 3 AS z, 4 AS z FROM it WHERE b = 2",
        json!([{"b": 2}, {"b": 3}, {"c": 4}, {"z": 4}]),
    );
    assert_tables_unordered(
        hetero,
        "SELECT * FROM it UNION ALL SELECT 1 AS x, 2 AS x FROM it WHERE b = 2 UNION ALL SELECT 3 AS z, 4 AS z FROM it WHERE b = 2",
        json!([{"b": 2}, {"b": 3}, {"c": 4}, {"x": 2}, {"z": 4}]),
    );
    assert_tables_unordered(
        hetero,
        "SELECT * FROM it UNION ALL SELECT 1 AS x, 2 AS y FROM it WHERE false UNION ALL SELECT 3 AS z, 4 AS z FROM it WHERE b = 2",
        json!([{"b": 2}, {"b": 3}, {"c": 4}, {"z": 4}]),
    );

    // Repeated branches with the SAME duplicate-alias schema (`[x, x]`) share a SlotGroupId so
    // heterogeneous UNION / INTERSECT / EXCEPT deduplicate and match them consistently.
    assert_tables_unordered(
        hetero,
        "SELECT * FROM it UNION SELECT 1 AS x, 2 AS x FROM it WHERE b = 2 UNION SELECT 1 AS x, 2 AS x FROM it WHERE b = 2",
        json!([{"b": 2}, {"b": 3}, {"c": 4}, {"x": 2}]),
    );
    assert_tables_unordered(
        hetero,
        "(SELECT * FROM it UNION ALL SELECT 1 AS x, 2 AS x FROM it WHERE b = 2) INTERSECT SELECT 1 AS x, 2 AS x FROM it WHERE b = 2",
        json!([{"x": 2}]),
    );
    assert_tables_unordered(
        hetero,
        "(SELECT * FROM it UNION ALL SELECT 1 AS x, 2 AS x FROM it WHERE b = 2) EXCEPT SELECT 1 AS x, 2 AS x FROM it WHERE b = 2",
        json!([{"b": 2}, {"b": 3}, {"c": 4}]),
    );

    // Raw JSON containing `__logq_setop_slot_*` or even NUL-prefixed internal slot key names must
    // pass through untouched because `CollapseSlots` matches strictly by out-of-band `SlotGroupId`.
    let user_slot_hetero = &[(
        "it",
        "{\"__logq_setop_slot_0\":1,\"__logq_setop_slot_1\":2}\n{\"c\":3}\n",
    )];
    assert_tables_unordered(
        user_slot_hetero,
        "SELECT * FROM it UNION ALL SELECT 1 AS x, 2 AS x FROM it WHERE false",
        json!([{"__logq_setop_slot_0": 1, "__logq_setop_slot_1": 2}, {"c": 3}]),
    );
    let user_slot_uniform = &[("it", "{\"__logq_setop_slot_0\":1,\"__logq_setop_slot_1\":2}\n")];
    assert_tables_unordered(
        user_slot_uniform,
        "SELECT * FROM it UNION ALL SELECT 1 AS x, 2 AS x FROM it WHERE false",
        json!([{"__logq_setop_slot_0": 1, "__logq_setop_slot_1": 2}]),
    );
    let user_nul_slot = &[(
        "it",
        "{\"\\u0000__logq_setop_slot_g1_0\":1,\"\\u0000__logq_setop_slot_g1_1\":2}\n{\"c\":3}\n",
    )];
    assert_tables_unordered(
        user_nul_slot,
        "SELECT * FROM it UNION ALL SELECT 1 AS x, 2 AS x FROM it WHERE false",
        json!([{"\u{0}__logq_setop_slot_g1_0": 1, "\u{0}__logq_setop_slot_g1_1": 2}, {"c": 3}]),
    );
}

/// P1-1: Nested `ORDER BY` over a dynamic/duplicate-alias branch inside an enclosing set operation
/// must sort by the last-occurrence physical slot (and preserve dynamic rows' real columns) while
/// keeping all positional slots intact for outer set alignment.
#[test]
fn setop_nested_order_by_pending_collapses_and_dynamic_rows() {
    let xy_fwd = &[("it", "{\"x\":1,\"y\":20}\n{\"x\":2,\"y\":10}\n")];
    let xy_rev = &[("it", "{\"x\":2,\"y\":10}\n{\"x\":1,\"y\":20}\n")];

    for tables in [xy_fwd, xy_rev] {
        assert_tables(
            tables,
            "SELECT x AS p, y AS q FROM it WHERE false UNION ALL (SELECT * FROM it WHERE false UNION ALL SELECT x AS a, y AS a FROM it ORDER BY a LIMIT 1)",
            json!([{"p": 2, "q": 10}]),
        );
        assert_tables(
            tables,
            "SELECT x AS p, y AS q FROM it WHERE false UNION ALL (SELECT * FROM it WHERE false UNION ALL SELECT x AS a, y AS a FROM it ORDER BY a + 0 LIMIT 1)",
            json!([{"p": 2, "q": 10}]),
        );
        assert_tables(
            tables,
            "SELECT x AS p, y AS q FROM it WHERE false UNION ALL (SELECT * FROM it WHERE false UNION ALL SELECT x AS a, y AS a FROM it ORDER BY a DESC LIMIT 1)",
            json!([{"p": 1, "q": 20}]),
        );
        assert_tables(
            tables,
            "SELECT x, y FROM it INTERSECT (SELECT * FROM it WHERE false UNION ALL SELECT x AS a, y AS a FROM it ORDER BY a LIMIT 1)",
            json!([{"x": 2, "y": 10}]),
        );
    }

    // Heterogeneous `Static(dup-alias) UNION ALL SELECT *` sorted by `a` must compare `y` (20) on
    // the tagged row against actual `a` (5) on the dynamic row, both standalone and nested.
    let mixed = &[("it", "{\"x\":1,\"y\":20}\n{\"x\":2,\"a\":5,\"z\":99}\n")];
    assert_tables(
        mixed,
        "SELECT x AS a, y AS a FROM it WHERE x = 1 UNION ALL SELECT * FROM it WHERE x = 2 ORDER BY a",
        json!([{"x": 2, "a": 5, "z": 99}, {"a": 20}]),
    );
    assert_tables(
        mixed,
        "SELECT x AS p, y AS q FROM it WHERE false UNION ALL (SELECT x AS a, y AS a FROM it WHERE x = 1 UNION ALL SELECT * FROM it WHERE x = 2 ORDER BY a LIMIT 1)",
        json!([{"x": 2, "a": 5, "z": 99}]),
    );
}

/// P0-2: An enclosing outer set operation's column count must NEVER suppress positional slot
/// allocation inside nested `Inferred` / `Dynamic` set operations (`ORDER BY + LIMIT`, `DISTINCT`,
/// or deeper nesting).
#[test]
fn setop_outer_arity_never_corrupts_inner_positional_slots() {
    let xy = &[("it", "{\"x\":1,\"y\":20}\n{\"x\":2,\"y\":10}\n")];
    let prefix_narrow = "SELECT x FROM it WHERE false UNION ALL ";
    let prefix_wide = "SELECT x, y FROM it WHERE false UNION ALL ";
    let prefix_star = "SELECT * FROM it WHERE false UNION ALL ";
    let inferred_base = "SELECT * FROM (SELECT x, y FROM it) t WHERE false UNION ALL ";

    for (inner_expr, want) in [
        (
            "SELECT x AS a, y AS a FROM it ORDER BY a LIMIT 1",
            json!([{"x": 2, "y": 10}]),
        ),
        (
            "SELECT DISTINCT x AS a, y AS a FROM it",
            json!([{"x": 1, "y": 20}, {"x": 2, "y": 10}]),
        ),
    ] {
        let base_query = format!("{inferred_base}({inner_expr})");
        assert_tables_unordered(xy, &base_query, want.clone());
        for prefix in [prefix_narrow, prefix_wide, prefix_star] {
            let nested = format!("{prefix}({base_query})");
            assert_tables_unordered(xy, &nested, want.clone());
            let unique_nested = format!("{prefix}({})", base_query.replace("x AS a", "x AS b"));
            assert_tables_unordered(xy, &unique_nested, want.clone());
        }
    }

    // 3-level nesting: narrow outer static -> inferred 2-col middle -> dynamic inner -> static 2-col.
    assert_tables_unordered(
        xy,
        "SELECT x FROM it WHERE false UNION ALL (SELECT * FROM (SELECT x, y FROM it) t WHERE false UNION ALL (SELECT * FROM it WHERE false UNION ALL SELECT x AS a, y AS a FROM it ORDER BY a LIMIT 1))",
        json!([{"x": 2, "y": 10}]),
    );
}

/// P0-1: A uniform-left `DynamicPositional` `INTERSECT`/`EXCEPT` must normalize its emitted
/// `Record::slot_group()` back to `None` at its output boundary so outer `ExactNames` set
/// operations match rows symmetrically across all 6 operators and implicit/explicit duplicate names.
#[test]
fn setop_nested_intersect_except_normalizes_uniform_slot_group() {
    let xy = &[("it", "{\"x\":1,\"y\":20}\n{\"x\":2,\"y\":10}\n")];
    let inners = [
        "SELECT x AS a, y AS a FROM it INTERSECT SELECT * FROM it",
        "SELECT x AS a, y AS a FROM it EXCEPT SELECT * FROM it WHERE false",
    ];
    let outer_rhs = "SELECT x, y FROM it";

    for inner in inners {
        for (op, expected_n) in [
            ("INTERSECT", 2i64),
            ("INTERSECT ALL", 2),
            ("EXCEPT", 0),
            ("EXCEPT ALL", 0),
            ("UNION", 2),
            ("UNION ALL", 4),
        ] {
            let fwd = format!("SELECT count(*) AS n FROM (({inner}) {op} ({outer_rhs})) z");
            let rev = format!("SELECT count(*) AS n FROM (({outer_rhs}) {op} ({inner})) z");
            let uniq = fwd.replace("x AS a, y AS a", "x AS p, y AS q");
            assert_tables(xy, &fwd, json!([{"n": expected_n}]));
            assert_tables(xy, &rev, json!([{"n": expected_n}]));
            assert_tables(xy, &uniq, json!([{"n": expected_n}]));
        }
    }

    // Implicit duplicate default names (`src.id`, `dst.id`): subtracting an empty wildcard set
    // must never break downstream `INTERSECT` / `EXCEPT` / `UNION`.
    let nested = &[(
        "it",
        "{\"src\":{\"id\":10},\"dst\":{\"id\":1}}\n{\"src\":{\"id\":20},\"dst\":{\"id\":2}}\n",
    )];
    for (op, expected_n) in [("INTERSECT", 2i64), ("EXCEPT", 0), ("UNION", 2)] {
        let direct = format!(
            "SELECT count(*) AS n FROM (SELECT src.id, dst.id FROM it {op} SELECT src.id AS p, dst.id AS q FROM it) z"
        );
        let with_empty_except = format!(
            "SELECT count(*) AS n FROM ((SELECT src.id, dst.id FROM it EXCEPT SELECT * FROM it WHERE false) {op} SELECT src.id AS p, dst.id AS q FROM it) z"
        );
        assert_tables(nested, &direct, json!([{"n": expected_n}]));
        assert_tables(nested, &with_empty_except, json!([{"n": expected_n}]));
    }

    // Double-nested `INTERSECT` feeding a third `INTERSECT` / `EXCEPT`.
    assert_tables_unordered(
        xy,
        "((SELECT x AS a, y AS a FROM it INTERSECT SELECT * FROM it) INTERSECT SELECT x AS p, y AS q FROM it) INTERSECT SELECT x, y FROM it",
        json!([{"a": 20}, {"a": 10}]),
    );
}

/// P1-1: Referencing an internal-looking column name in `WHERE` (e.g. `WHERE __logq_setop_slot_g1_0 = 50`)
/// must not split identical duplicate-alias schemas across branches into distinct `SlotGroupId`s.
#[test]
fn setop_reserved_slot_name_filter_preserves_schema_identity() {
    let tables = &[("it", "{\"x\":1,\"y\":20,\"__logq_setop_slot_g1_0\":50}\n")];
    let left = "SELECT * FROM it UNION ALL SELECT x AS a, y AS a FROM it";

    for (op, expected_n) in [
        ("INTERSECT", 1i64),
        ("INTERSECT ALL", 1),
        ("EXCEPT", 1),
        ("EXCEPT ALL", 1),
        ("UNION", 2),
        ("UNION ALL", 3),
    ] {
        let base = format!("SELECT count(*) AS n FROM (({left}) {op} SELECT x AS a, y AS a FROM it) z");
        let filtered_slot = format!(
            "SELECT count(*) AS n FROM (({left}) {op} SELECT x AS a, y AS a FROM it WHERE __logq_setop_slot_g1_0 = 50) z"
        );
        let filtered_x =
            format!("SELECT count(*) AS n FROM (({left}) {op} SELECT x AS a, y AS a FROM it WHERE x = 1) z");
        assert_tables(tables, &base, json!([{"n": expected_n}]));
        assert_tables(tables, &filtered_slot, json!([{"n": expected_n}]));
        assert_tables(tables, &filtered_x, json!([{"n": expected_n}]));
    }

    // Swapped orientation with `UNION` / `INTERSECT` remains symmetric even with the reserved filter.
    assert_identical_json(
        tables,
        "SELECT count(*) AS n FROM ((SELECT * FROM it UNION ALL SELECT x AS a, y AS a FROM it) INTERSECT SELECT x AS a, y AS a FROM it WHERE __logq_setop_slot_g1_0 = 50) z",
        "SELECT count(*) AS n FROM (SELECT x AS a, y AS a FROM it WHERE __logq_setop_slot_g1_0 = 50 INTERSECT (SELECT * FROM it UNION ALL SELECT x AS a, y AS a FROM it)) z",
    );
}

/// P1-2: Nested `ORDER BY` over uncollapsed duplicate-alias rows must never expose private
/// physical slot values when the query orders by a user column whose name matches a slot prefix.
#[test]
fn setop_nested_order_by_never_exposes_private_physical_slots() {
    let tables = &[(
        "it",
        "{\"x\":1,\"y\":20,\"__logq_setop_slot_g1_0\":50,\"__logq_setop_slot_g1_1\":60}\n",
    )];
    let expected = json!([{"x": 1, "y": 20, "__logq_setop_slot_g1_0": 50, "__logq_setop_slot_g1_1": 60}]);

    for order_expr in [
        "__logq_setop_slot_g1_0",
        "__logq_setop_slot_g1_0 + 0",
        "__logq_setop_slot_g1_1",
        "__logq_setop_slot_g1_1 + 0",
    ] {
        let inner = format!(
            "SELECT * FROM it UNION ALL SELECT x AS a, y AS a FROM it ORDER BY {order_expr} ASC NULLS LAST LIMIT 1"
        );
        let wrapped = format!("SELECT * FROM it WHERE false UNION ALL ({inner})");
        assert_tables(tables, &inner, expected.clone());
        assert_tables(tables, &wrapped, expected.clone());
    }
}

/// P1-2: Outer set-operation arity expectations must NOT leak into the filter-only right branch of
/// a dynamic-left `INTERSECT [ALL]` or `EXCEPT [ALL]` (symmetric regardless of outer branch order),
/// while local strict-to-strict mismatches and `UNION` output-branch mismatches remain rejected.
#[test]
fn setop_outer_arity_never_leaks_into_inner_intersect_or_except_right_branch() {
    let xy = &[("it", "{\"x\":1,\"y\":20}\n{\"x\":2,\"y\":10}\n")];
    let want_xy = json!([{"x": 1, "y": 20}, {"x": 2, "y": 10}]);
    let outer = "SELECT x, y FROM it WHERE false";

    for (op, want) in [
        ("EXCEPT", want_xy.clone()),
        ("EXCEPT ALL", want_xy.clone()),
        ("INTERSECT", json!([])),
        ("INTERSECT ALL", json!([])),
    ] {
        for rhs in [
            "SELECT x FROM it WHERE false",
            "SELECT x, y FROM it WHERE false",
            "SELECT * FROM (SELECT x FROM it) t WHERE false",
        ] {
            let inner = format!("(SELECT * FROM it {op} {rhs})");
            let suffix = format!("{inner} UNION ALL {outer}");
            let prefix = format!("{outer} UNION ALL {inner}");
            assert_tables(xy, &suffix, want.clone());
            assert_tables(xy, &prefix, want.clone());
        }
    }

    // Nested filter chain inside `EXCEPT` right branch stays symmetric with suffix order.
    let nested_filter =
        "(SELECT * FROM it EXCEPT (SELECT * FROM it WHERE false UNION ALL SELECT x FROM it WHERE false))";
    assert_tables(xy, &format!("{nested_filter} UNION ALL {outer}"), want_xy.clone());
    assert_tables(xy, &format!("{outer} UNION ALL {nested_filter}"), want_xy);

    // Local strict-to-strict arity mismatch and `UNION` dynamic+strict mismatch still fail.
    for invalid in [
        "SELECT x, y FROM it WHERE false UNION ALL (SELECT x, y FROM it EXCEPT SELECT x FROM it WHERE false)",
        "SELECT x, y FROM it WHERE false UNION ALL (SELECT x FROM it WHERE false EXCEPT SELECT * FROM it WHERE false)",
        "SELECT x, y FROM it WHERE false UNION ALL (SELECT * FROM it UNION ALL SELECT x FROM it WHERE false)",
    ] {
        assert_tables_fail(
            xy,
            invalid,
            "set operation branches must have the same number of columns",
        );
    }
}

/// P1-2 (dynamic UNION symmetry): An empty `SELECT *` branch inside a `UNION` must never bypass
/// strict SQL arity checks against an explicit-column sibling, regardless of which side holds the
/// wildcard branch or which outer set operator wraps it, while matching widths and `Inferred`
/// mixed-width PartiQL unions continue to succeed.
#[test]
fn setop_dynamic_union_propagates_strict_arity_symmetrically() {
    let xy = &[("it", "{\"x\":1,\"y\":20}\n{\"x\":2,\"y\":10}\n")];
    let a = "SELECT x, y FROM it";
    let b = "SELECT * FROM it WHERE false";
    let c = "SELECT x FROM it";

    for op in [
        "UNION",
        "UNION ALL",
        "INTERSECT",
        "INTERSECT ALL",
        "EXCEPT",
        "EXCEPT ALL",
    ] {
        for (l, r) in [
            (a.to_string(), c.to_string()),
            (a.to_string(), format!("({b} UNION ALL {c})")),
            (format!("({b} UNION ALL {c})"), a.to_string()),
            (format!("({c} UNION ALL {b})"), a.to_string()),
            (format!("(({b} UNION ALL {c}) UNION ALL {b})"), a.to_string()),
            (format!("({b} UNION ALL {c})"), format!("({b} UNION ALL {a})")),
        ] {
            let sql = format!("{l} {op} {r}");
            assert_tables_fail(xy, &sql, "set operation branches must have the same number of columns");
        }
    }

    // Matching strict widths through empty wildcards succeed in both directions.
    assert_tables_unordered(
        xy,
        &format!("({b} UNION ALL {c}) UNION ALL {c}"),
        json!([{"x": 1}, {"x": 2}, {"x": 1}, {"x": 2}]),
    );
    assert_tables_unordered(
        xy,
        &format!("{c} UNION ALL ({b} UNION ALL {c})"),
        json!([{"x": 1}, {"x": 2}, {"x": 1}, {"x": 2}]),
    );
    // `Inferred` mixed-width PartiQL union remains allowed.
    assert_tables_unordered(
        xy,
        "SELECT * FROM (SELECT x FROM it) t UNION ALL SELECT x, y FROM it",
        json!([{"x": 1}, {"x": 2}, {"x": 1, "y": 20}, {"x": 2, "y": 10}]),
    );
}

/// P0: A late runtime error (`CAST('bad' AS INT)`) after a uniform prefix in a dynamic
/// `DynamicPositional` branch must preserve positional alignment for the buffered prefix (matching
/// the same-alias query under `LIMIT 1`), surface the error when unbounded, and still stop with
/// exact-name comparison when a genuinely differing schema precedes the error.
#[test]
fn setop_late_error_preserves_uniform_prefix_positional_alignment() {
    let dirty = &[("it", "{\"x\":\"1\"}\n{\"x\":\"2\"}\n{\"x\":\"bad\"}\n")];
    let hetero = &[("it", "{\"x\":\"1\"}\n{\"x\":\"2\"}\n{\"y\":\"3\"}\n")];

    for alias in ["x", "a"] {
        for (sql, want_limit_1) in [
            (
                format!("SELECT * FROM it WHERE CAST(x AS INT) > 0 EXCEPT SELECT x AS {alias} FROM it WHERE x = '1'"),
                json!([{"x": "2"}]),
            ),
            (
                format!(
                    "SELECT * FROM it WHERE CAST(x AS INT) > 0 EXCEPT ALL SELECT x AS {alias} FROM it WHERE x = '1'"
                ),
                json!([{"x": "2"}]),
            ),
            (
                format!(
                    "SELECT * FROM it WHERE CAST(x AS INT) > 0 INTERSECT SELECT x AS {alias} FROM it WHERE x = '1'"
                ),
                json!([{"x": "1"}]),
            ),
            (
                format!(
                    "SELECT * FROM it WHERE CAST(x AS INT) > 0 INTERSECT ALL SELECT x AS {alias} FROM it WHERE x = '1'"
                ),
                json!([{"x": "1"}]),
            ),
            (
                format!("SELECT x AS {alias} FROM it WHERE false UNION SELECT * FROM it WHERE CAST(x AS INT) > 0"),
                json!([{alias: "1"}]),
            ),
            (
                format!("SELECT x AS {alias} FROM it WHERE false UNION ALL SELECT * FROM it WHERE CAST(x AS INT) > 0"),
                json!([{alias: "1"}]),
            ),
        ] {
            assert_tables(dirty, &format!("{sql} LIMIT 1"), want_limit_1);
            assert_tables_fail(dirty, &sql, "Type Mismatch");
        }
    }

    // Genuinely heterogeneous input (`x`, `x`, `y`) still uses exact-name matching (no renaming).
    assert_tables(
        hetero,
        "SELECT * FROM it EXCEPT SELECT x AS a FROM it WHERE x = '1' LIMIT 1",
        json!([{"x": "1"}]),
    );
    assert_tables(
        hetero,
        "SELECT x AS a FROM it WHERE false UNION ALL SELECT * FROM it LIMIT 1",
        json!([{"x": "1"}]),
    );
}

/// P1: Pure bottom-up `OutputLayout::strict_arity` guarantees that a mixed-width `Inferred`
/// `UNION` (derived table or CTE, empty or non-empty, 3- or 4-branch) behaves symmetrically
/// whether placed on the left or right of any enclosing set operator.
#[test]
fn setop_inferred_mixed_width_arity_is_symmetric_across_branches() {
    let xy = &[("it", "{\"x\":1,\"y\":20}\n{\"x\":2,\"y\":10}\n")];
    let a = "SELECT x, y FROM it";
    let ops = [
        "UNION",
        "UNION ALL",
        "INTERSECT",
        "INTERSECT ALL",
        "EXCEPT",
        "EXCEPT ALL",
    ];

    for (with_prefix, t_ref) in [
        ("", "(SELECT x, y FROM it) t"),
        ("WITH t AS (SELECT x, y FROM it) ", "t"),
    ] {
        for empty_filter in ["", " WHERE false"] {
            let inferred = format!("SELECT * FROM {t_ref}{empty_filter}");
            for mixed in [
                format!("(SELECT x FROM it UNION ALL {inferred})"),
                format!("((SELECT x FROM it UNION ALL SELECT x FROM it) UNION ALL {inferred})"),
            ] {
                for op in ops {
                    let lr = format!("{with_prefix}SELECT count(*) AS n FROM ({a} {op} {mixed}) z");
                    let rl = format!("{with_prefix}SELECT count(*) AS n FROM ({mixed} {op} {a}) z");
                    if op.starts_with("EXCEPT") {
                        // Both orientations must succeed (never reject one side with an arity error).
                        let out_lr = crate::helpers::run_tables(xy, &lr, crate::helpers::ExecutionConfig::File1);
                        let out_rl = crate::helpers::run_tables(xy, &rl, crate::helpers::ExecutionConfig::File1);
                        assert!(
                            out_lr.status.success(),
                            "expected success for `{lr}`: {}",
                            String::from_utf8_lossy(&out_lr.stderr)
                        );
                        assert!(
                            out_rl.status.success(),
                            "expected success for `{rl}`: {}",
                            String::from_utf8_lossy(&out_rl.stderr)
                        );
                    } else {
                        assert_identical_json(xy, &lr, &rl);
                    }
                }
            }
        }
    }
}

/// P1: `OutputLayout::arity` (`ArityConstraint::{Unconstrained, Strict, Flexible}`) is tracked
/// orthogonally to `slots`, so re-parenthesizing a `UNION` / `UNION ALL` chain that mixes raw
/// `SELECT *`, an `Inferred` derived table or CTE, and explicit `SELECT` branches never loses
/// `Flexible` or changes arity acceptance across derived tables, CTEs, or enclosing set operators,
/// while filter-only `INTERSECT`/`EXCEPT` right branches never leak `Flexible`.
#[test]
fn setop_union_arity_is_independent_of_parenthesization() {
    let xy = &[("it", "{\"x\":0,\"y\":0}\n{\"x\":1,\"y\":2}\n")];
    let s = "SELECT * FROM it WHERE false";
    let a = "SELECT x FROM it";
    let b = "SELECT x, y FROM it";
    let ops = [
        "UNION",
        "UNION ALL",
        "INTERSECT",
        "INTERSECT ALL",
        "EXCEPT",
        "EXCEPT ALL",
    ];

    for (with_prefix, t_ref, t2_ref) in [
        ("", "(SELECT x FROM it) t", "(SELECT x, y FROM it) t2"),
        ("WITH t AS (SELECT x FROM it), t2 AS (SELECT x, y FROM it) ", "t", "t2"),
    ] {
        let i1 = format!("SELECT * FROM {t_ref}");
        let i2 = format!("SELECT * FROM {t2_ref}");
        for inner_op in ["UNION", "UNION ALL"] {
            for (lhs, rhs) in [
                (
                    format!("(({s} {inner_op} {i1}) {inner_op} {a})"),
                    format!("({s} {inner_op} ({i1} {inner_op} {a}))"),
                ),
                (
                    format!("(({i2} {inner_op} {a}) {inner_op} {a})"),
                    format!("({i2} {inner_op} ({a} {inner_op} {a}))"),
                ),
            ] {
                for op in ops {
                    let q1 = format!("{with_prefix}{lhs} {op} {b}");
                    let q2 = format!("{with_prefix}{rhs} {op} {b}");
                    let r1 = crate::helpers::run_tables(xy, &q1, crate::helpers::ExecutionConfig::File1);
                    let r2 = crate::helpers::run_tables(xy, &q2, crate::helpers::ExecutionConfig::File1);
                    assert!(
                        r1.status.success(),
                        "expected success for `{q1}`: {}",
                        String::from_utf8_lossy(&r1.stderr)
                    );
                    assert!(
                        r2.status.success(),
                        "expected success for `{q2}`: {}",
                        String::from_utf8_lossy(&r2.stderr)
                    );
                    assert_eq!(r1.stdout, r2.stdout, "mismatch between `{q1}` and `{q2}`");
                }
            }
        }
        // Filter-only `EXCEPT` right branch with `Inferred` schema must NOT make the left `Flexible`.
        let leaked = format!("{with_prefix}({s} EXCEPT SELECT * FROM {t_ref}) UNION ALL {a} UNION ALL {b}");
        assert_tables_fail(
            xy,
            &leaked,
            "set operation branches must have the same number of columns",
        );
    }
}

/// Scalar and `IN`/`NOT IN` subqueries check pre-finalization positional arity (so collapsing
/// duplicate aliases inside a `UNION ALL` cannot disguise a 2-column subquery as 1 column) and
/// reject 0-field `{}` rows while still returning `NULL` for 0-row scalar subqueries.
#[test]
fn subquery_arity_rejects_duplicate_alias_setops_and_empty_objects() {
    let tables = &[
        ("it", "{\"id\":2,\"v\":10}\n{\"id\":1,\"v\":20}\n"),
        ("b", "{\"id\":2}\n"),
        ("empty_obj", "{}\n"),
        ("empty_tbl", ""),
    ];

    for (sql, expected_err) in [
        (
            "SELECT (SELECT id AS x, v AS x FROM it LIMIT 1) AS n FROM b",
            "exactly one column",
        ),
        (
            "SELECT (SELECT id AS x, v AS x FROM it UNION ALL SELECT id, v FROM it WHERE false LIMIT 1) AS n FROM b",
            "exactly one column",
        ),
        (
            "SELECT (SELECT * FROM it WHERE false UNION ALL SELECT id AS x, v AS x FROM it LIMIT 1) AS n FROM b",
            "exactly one column",
        ),
        (
            "SELECT (SELECT id AS x, v AS x FROM empty_tbl UNION ALL SELECT id, v FROM empty_tbl) AS n FROM b",
            "exactly one column",
        ),
        ("SELECT (SELECT * FROM empty_obj) AS n FROM b", "exactly one column"),
        (
            "SELECT id FROM it WHERE v IN (SELECT id AS x, v AS x FROM it)",
            "exactly one column",
        ),
        (
            "SELECT id FROM it WHERE v IN (SELECT id AS x, v AS x FROM it UNION ALL SELECT id, v FROM it WHERE false)",
            "exactly one column",
        ),
        (
            "SELECT id FROM it WHERE v NOT IN (SELECT * FROM it WHERE false UNION ALL SELECT id AS x, v AS x FROM it)",
            "exactly one column",
        ),
        (
            "SELECT id FROM it WHERE v IN (SELECT * FROM empty_obj)",
            "Invalid Arguments",
        ),
    ] {
        assert_tables_fail(tables, sql, expected_err);
    }

    // 0-row scalar subquery still returns NULL; single-column IN returns empty.
    assert_tables(
        tables,
        "SELECT (SELECT * FROM empty_tbl) AS n FROM b",
        json!([{"n": null}]),
    );
    assert_tables(
        tables,
        "SELECT id FROM it WHERE v IN (SELECT * FROM empty_tbl)",
        json!([]),
    );
    // Single-column setop subquery continues to succeed.
    assert_tables(
        tables,
        "SELECT (SELECT id FROM b UNION ALL SELECT id FROM it WHERE false LIMIT 1) AS n FROM b",
        json!([{"n": 2}]),
    );

    // Mixed-width derived-star + 2-column (and duplicate-alias) UNION ALL subqueries must be
    // rejected identically across batch and row pipelines, scalar and IN/NOT IN, and CTE wrappers.
    let one = &[
        ("it", "{\"id\":2,\"v\":20}\n{\"id\":1,\"v\":10}\n"),
        ("b", "{\"id\":1}\n{\"id\":3}\n"),
        ("one", "{\"id\":1}\n"),
    ];
    for alias in ["y", "x"] {
        let mixed = format!(
            "SELECT * FROM (SELECT id FROM b WHERE false) a UNION ALL SELECT id AS x, v AS {alias} FROM it WHERE id = 2"
        );
        let swapped = format!(
            "SELECT id AS x, v AS {alias} FROM it WHERE id = 2 UNION ALL SELECT * FROM (SELECT id FROM b WHERE false) a"
        );
        for sub in [&mixed, &swapped] {
            assert_tables_fail(one, &format!("SELECT ({sub}) AS n FROM one"), "exactly one column");
            assert_tables_fail(
                one,
                &format!("SELECT id FROM one WHERE id IN ({sub})"),
                "exactly one column",
            );
            assert_tables_fail(
                one,
                &format!("SELECT id FROM one WHERE id NOT IN ({sub})"),
                "exactly one column",
            );
        }
    }
    assert_tables_fail(
        one,
        "SELECT id FROM one WHERE id IN (WITH u AS (SELECT * FROM (SELECT id FROM b WHERE false) a UNION ALL SELECT id, v FROM it) SELECT * FROM u)",
        "Invalid Arguments",
    );
    // General mixed-width UNION ALL outside scalar/IN subqueries remains accepted.
    assert_tables_unordered(
        one,
        "SELECT * FROM (SELECT id FROM b WHERE false) a UNION ALL SELECT id, v FROM it",
        json!([{"id": 2, "v": 20}, {"id": 1, "v": 10}]),
    );
}
