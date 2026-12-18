use crate::helpers::{assert_identical_json, assert_tables};
use serde_json::json;

/// Cross-query-block metamorphic invariants: outer aliases, `*` vs explicit columns on uniform
/// tables, swapping UNION branches, empty UNION ALL branches, duplicate vs unique aliases, and
/// derived-table wrapping must all preserve query semantics across all 4 pipelines.
#[test]
fn cross_block_setop_metamorphic_invariants() {
    let xy_rows = concat!("{\"x\":1,\"y\":20}\n", "{\"x\":2,\"y\":10}\n",);
    let tables = &[("it", xy_rows)];

    // 1. Changing outer aliases leaves inner row counts, sums, and ORDER BY + LIMIT unchanged.
    for (base, renamed) in [
        (
            "SELECT count(*) AS n, sum(x) AS sx, sum(y) AS sy FROM (SELECT x, y FROM it WHERE false UNION ALL (SELECT x, y FROM it UNION SELECT * FROM it)) AS s",
            "SELECT count(*) AS n, sum(p) AS sx, sum(q) AS sy FROM (SELECT x AS p, y AS q FROM it WHERE false UNION ALL (SELECT x, y FROM it UNION SELECT * FROM it)) AS s",
        ),
        (
            "SELECT count(*) AS n, sum(x) AS sx, sum(y) AS sy FROM (SELECT x, y FROM it WHERE false UNION ALL (SELECT x, y FROM it UNION ALL SELECT * FROM it WHERE false ORDER BY x DESC LIMIT 1)) AS s",
            "SELECT count(*) AS n, sum(p) AS sx, sum(q) AS sy FROM (SELECT x AS p, y AS q FROM it WHERE false UNION ALL (SELECT x, y FROM it UNION ALL SELECT * FROM it WHERE false ORDER BY x DESC LIMIT 1)) AS s",
        ),
        (
            "SELECT count(*) AS n, sum(x) AS sx, sum(y) AS sy FROM (SELECT x, y FROM it WHERE false UNION ALL (SELECT x AS a, y AS a FROM it INTERSECT SELECT * FROM it)) AS s",
            "SELECT count(*) AS n, sum(p) AS sx, sum(q) AS sy FROM (SELECT x AS p, y AS q FROM it WHERE false UNION ALL (SELECT x AS a, y AS a FROM it INTERSECT SELECT * FROM it)) AS s",
        ),
    ] {
        assert_identical_json(tables, base, renamed);
    }

    // 2. `SELECT x, y` <-> `SELECT *` on a uniform 2-column schema produces identical setop results.
    for (explicit_sql, star_sql) in [
        (
            "SELECT x AS p, y AS q FROM it INTERSECT SELECT x, y FROM it ORDER BY p",
            "SELECT x AS p, y AS q FROM it INTERSECT SELECT * FROM it ORDER BY p",
        ),
        (
            "SELECT x AS p, y AS q FROM it EXCEPT SELECT x, y FROM it",
            "SELECT x AS p, y AS q FROM it EXCEPT SELECT * FROM it",
        ),
        (
            "SELECT x AS p, y AS q FROM it UNION SELECT x, y FROM it ORDER BY p",
            "SELECT x AS p, y AS q FROM it UNION SELECT * FROM it ORDER BY p",
        ),
        (
            "SELECT x AS p, y AS q FROM it WHERE false UNION ALL (SELECT x, y FROM it UNION ALL SELECT x, y FROM it WHERE false ORDER BY x DESC LIMIT 1)",
            "SELECT x AS p, y AS q FROM it WHERE false UNION ALL (SELECT x, y FROM it UNION ALL SELECT * FROM it WHERE false ORDER BY x DESC LIMIT 1)",
        ),
    ] {
        assert_identical_json(tables, explicit_sql, star_sql);
    }

    // 3. Swapping UNION branches preserves deduplicated set contents and counts.
    for (lhs_first, rhs_first) in [
        (
            "SELECT count(*) AS n FROM (SELECT x, y FROM it UNION SELECT * FROM it) AS s",
            "SELECT count(*) AS n FROM (SELECT * FROM it UNION SELECT x, y FROM it) AS s",
        ),
        (
            "SELECT count(*) AS n FROM (SELECT x AS p, y AS q FROM it UNION SELECT * FROM it) AS s",
            "SELECT count(*) AS n FROM (SELECT * FROM it UNION SELECT x AS p, y AS q FROM it) AS s",
        ),
        (
            "SELECT count(*) AS n FROM (SELECT x AS p, y AS q FROM it WHERE false UNION ALL (SELECT x, y FROM it UNION SELECT * FROM it)) AS s",
            "SELECT count(*) AS n FROM (SELECT x AS p, y AS q FROM it WHERE false UNION ALL (SELECT * FROM it UNION SELECT x, y FROM it)) AS s",
        ),
    ] {
        assert_identical_json(tables, lhs_first, rhs_first);
    }

    // 4. Adding an empty UNION ALL branch (`WHERE false`) preserves output values.
    for (direct, with_empty_prefix) in [
        (
            "SELECT x, y FROM it UNION SELECT * FROM it ORDER BY x",
            "SELECT x, y FROM it WHERE false UNION ALL (SELECT x, y FROM it UNION SELECT * FROM it) ORDER BY x",
        ),
        (
            "SELECT x, y FROM it INTERSECT SELECT * FROM it ORDER BY x",
            "SELECT x, y FROM it WHERE false UNION ALL (SELECT x, y FROM it INTERSECT SELECT * FROM it) ORDER BY x",
        ),
    ] {
        assert_identical_json(tables, direct, with_empty_prefix);
    }

    // 5. Duplicate aliases <-> unique aliases agree after positional alignment.
    for (unique_sql, dup_sql) in [
        (
            "SELECT x AS p, y AS q FROM it WHERE false UNION ALL (SELECT x AS a, y AS b FROM it INTERSECT SELECT * FROM it) ORDER BY p",
            "SELECT x AS p, y AS q FROM it WHERE false UNION ALL (SELECT x AS a, y AS a FROM it INTERSECT SELECT * FROM it) ORDER BY p",
        ),
        (
            "SELECT x AS p, y AS q FROM it WHERE false UNION ALL (SELECT x AS a, y AS b FROM it EXCEPT SELECT * FROM it)",
            "SELECT x AS p, y AS q FROM it WHERE false UNION ALL (SELECT x AS a, y AS a FROM it EXCEPT SELECT * FROM it)",
        ),
        (
            "SELECT x AS p, y AS q FROM it WHERE false UNION ALL (SELECT x AS a, y AS b FROM it WHERE x = 1 UNION ALL SELECT * FROM it WHERE x = 2) ORDER BY p",
            "SELECT x AS p, y AS q FROM it WHERE false UNION ALL (SELECT x AS a, y AS a FROM it WHERE x = 1 UNION ALL SELECT * FROM it WHERE x = 2) ORDER BY p",
        ),
    ] {
        assert_identical_json(tables, unique_sql, dup_sql);
    }

    // 6. Wrapping in a derived table preserves COUNT(*), SUM, and DISTINCT results.
    for inner in [
        "SELECT x AS p, y AS q FROM it INTERSECT SELECT * FROM it",
        "SELECT x AS p, y AS q FROM it WHERE false UNION ALL (SELECT x, y FROM it UNION SELECT * FROM it)",
        "SELECT x AS p, y AS q FROM it WHERE false UNION ALL (SELECT x, y FROM it UNION ALL SELECT * FROM it WHERE false ORDER BY x DESC LIMIT 1)",
    ] {
        assert_identical_json(
            tables,
            &format!("SELECT count(*) AS n, sum(p) AS sp, sum(q) AS sq FROM ({inner}) AS s"),
            &format!("SELECT count(*) AS n, sum(p) AS sp, sum(q) AS sq FROM (SELECT * FROM ({inner}) AS s1) AS s2"),
        );
    }
}

/// Systematic combinatorial metamorphic matrix across schema certainty (`Static`, `Inferred`,
/// `Dynamic`), arity (1 vs 2), alias style (unique, explicit duplicate, implicit duplicate),
/// wrappers (`plain`, `ORDER BY + LIMIT`, `DISTINCT`), and enclosing contexts (standalone, empty
/// outer narrow/wide/star branches, CTE, derived table), checking branch-swap invariance,
/// zero-row outer-branch invariance, and alias-renaming invariance across all 4 pipelines.
#[test]
fn setop_combinatorial_metamorphic_matrix() {
    let tables = &[("it", "{\"x\":1,\"y\":20}\n{\"x\":2,\"y\":10}\n")];

    // 1. Commutative count invariance (`INTERSECT [ALL]`, `UNION [ALL]`) across Static/Inferred/Dynamic
    //    and unique vs duplicate aliases (same-arity and mixed-width).
    let branches_2 = [
        "SELECT x, y FROM it",
        "SELECT x AS a, y AS a FROM it",
        "SELECT * FROM (SELECT x, y FROM it) d2",
        "SELECT * FROM it",
    ];
    let branches_1 = ["SELECT * FROM (SELECT y FROM it) d1"];
    for op in ["INTERSECT", "INTERSECT ALL", "UNION", "UNION ALL"] {
        for (i, a) in branches_2.iter().enumerate() {
            for b in &branches_2[i..] {
                assert_identical_json(
                    tables,
                    &format!("SELECT count(*) AS n FROM (({a}) {op} ({b})) z"),
                    &format!("SELECT count(*) AS n FROM (({b}) {op} ({a})) z"),
                );
            }
            for b1 in &branches_1 {
                assert_identical_json(
                    tables,
                    &format!("SELECT count(*) AS n FROM (({a}) {op} ({b1})) z"),
                    &format!("SELECT count(*) AS n FROM (({b1}) {op} ({a})) z"),
                );
            }
        }
    }

    // 2. Zero-row outer-branch & alias-renaming invariance across wrappers (`plain`, `ORDER BY + LIMIT`,
    //    `DISTINCT`) and enclosing contexts (standalone, narrow/wide/star empty prefix, derived table, CTE).
    let wrappers = [
        ("SELECT x AS a, y AS a FROM it", "SELECT x AS u, y AS v FROM it"),
        (
            "SELECT x AS a, y AS a FROM it ORDER BY a LIMIT 1",
            "SELECT x AS u, y AS v FROM it ORDER BY v LIMIT 1",
        ),
        (
            "SELECT DISTINCT x AS a, y AS a FROM it",
            "SELECT DISTINCT x AS u, y AS v FROM it",
        ),
    ];
    let outer_contexts = [
        "",
        "SELECT x FROM it WHERE false UNION ALL ",
        "SELECT x, y FROM it WHERE false UNION ALL ",
        "SELECT * FROM it WHERE false UNION ALL ",
    ];
    for (dup_branch, uniq_branch) in wrappers {
        let dup_base = format!("SELECT * FROM (SELECT x, y FROM it) t WHERE false UNION ALL ({dup_branch})");
        let uniq_base = format!("SELECT * FROM (SELECT x, y FROM it) t WHERE false UNION ALL ({uniq_branch})");
        for prefix in outer_contexts {
            let dup_q = if prefix.is_empty() {
                dup_base.clone()
            } else {
                format!("{prefix}({dup_base})")
            };
            let uniq_q = if prefix.is_empty() {
                uniq_base.clone()
            } else {
                format!("{prefix}({uniq_base})")
            };
            assert_identical_json(
                tables,
                &format!("SELECT x, y FROM ({dup_q}) s ORDER BY x, y"),
                &format!("SELECT x, y FROM ({uniq_q}) s ORDER BY x, y"),
            );
            assert_identical_json(
                tables,
                &format!("WITH c AS ({dup_q}) SELECT x, y FROM c ORDER BY x, y"),
                &format!("SELECT x, y FROM ({uniq_base}) s ORDER BY x, y"),
            );
        }
    }
}

/// Three-branch algebraic metamorphic matrix covering nested set-operation compositions:
/// - `(A INTERSECT B) <op> C` vs `C <op> (A INTERSECT B)` and `A <op> (B <op> C)`
/// - `(A EXCEPT EMPTY) <op> C` invariance for static, inferred, and dynamic empty branches
/// - `(A INTERSECT B) UNION C` and `(A EXCEPT EMPTY) EXCEPT C`
///
/// across `Static`, `DupAlias`, `Inferred`, and `Dynamic` branches on all 4 execution configurations.
#[test]
fn setop_three_branch_depth_metamorphic_matrix() {
    let tables = &[("it", "{\"x\":1,\"y\":20}\n{\"x\":2,\"y\":10}\n")];
    let s = "SELECT x, y FROM it";
    let d = "SELECT x AS a, y AS a FROM it";
    let inf = "SELECT * FROM (SELECT x, y FROM it) d2";
    let star = "SELECT * FROM it";
    let branches = [s, d, inf, star];

    // 1. `(A INTERSECT B) <op2> C` preserves exact set algebra for both nesting directions
    //    (especially when `A` is `DupAlias` and `B` is `Dynamic`, triggering `TagSlotGroup` inside
    //    the inner `DynamicPositional` node before entering an outer `ExactNames` node).
    for (op2, expected_n) in [("INTERSECT", 2i64), ("UNION", 2), ("EXCEPT", 0)] {
        for c in branches {
            let left_assoc = format!("SELECT count(*) AS n FROM ((({d}) INTERSECT ({star})) {op2} ({c})) z");
            let right_assoc = format!("SELECT count(*) AS n FROM (({c}) {op2} (({d}) INTERSECT ({star}))) z");
            assert_tables(tables, &left_assoc, json!([{"n": expected_n}]));
            assert_tables(tables, &right_assoc, json!([{"n": expected_n}]));
        }
    }

    // 2. Associativity: `((A INTERSECT B) INTERSECT C)` == `(A INTERSECT (B INTERSECT C))` across
    //    mixed `Static`, `DupAlias`, `Inferred`, and `Dynamic` triples.
    for (a, b, c) in [
        (d, star, s),
        (d, star, inf),
        (d, star, d),
        (star, d, s),
        (inf, d, star),
        (s, d, star),
    ] {
        assert_identical_json(
            tables,
            &format!("SELECT count(*) AS n FROM ((({a}) INTERSECT ({b})) INTERSECT ({c})) z"),
            &format!("SELECT count(*) AS n FROM (({a}) INTERSECT (({b}) INTERSECT ({c}))) z"),
        );
    }

    // 3. Subtracting an empty branch (`EXCEPT EMPTY`) is an algebraic identity for every downstream
    //    set operation, regardless of whether the empty branch is `Static`, `Inferred`, or `Dynamic`.
    let empties = [
        "SELECT x, y FROM it WHERE false",
        "SELECT * FROM (SELECT x, y FROM it) e WHERE false",
        "SELECT * FROM it WHERE false",
    ];
    for empty in empties {
        for (op2, expected_n) in [("INTERSECT", 2i64), ("UNION", 2), ("EXCEPT", 0)] {
            for c in [s, d, inf, star] {
                let sql = format!("SELECT count(*) AS n FROM ((({d}) EXCEPT ({empty})) {op2} ({c})) z");
                assert_tables(tables, &sql, json!([{"n": expected_n}]));
            }
        }
    }

    // 4. `(A INTERSECT B) <op2> C` when `C` is disjoint (`x + 100`) still distinguishes rows by
    //    BOTH positional columns (no premature collapse of `x AS a, y AS a` on `y`).
    let disjoint = "SELECT x + 100 AS p, y AS q FROM it";
    for (op2, expected_n) in [("INTERSECT", 0i64), ("EXCEPT", 2), ("UNION", 4)] {
        let from_intersect = format!("SELECT count(*) AS n FROM ((({d}) INTERSECT ({star})) {op2} ({disjoint})) z");
        let from_except =
            format!("SELECT count(*) AS n FROM ((({d}) EXCEPT (SELECT * FROM it WHERE false)) {op2} ({disjoint})) z");
        assert_tables(tables, &from_intersect, json!([{"n": expected_n}]));
        assert_tables(tables, &from_except, json!([{"n": expected_n}]));
    }
}
