//! Transformations of a query that must not change what its names mean. Each states when it is an
//! equivalence, and the queries are built so that the condition holds.
use crate::helpers::{ExecutionConfig, run_tables};
use serde_json::{Value, json};

/// Rows with fields called like the aliases below, so that a name read from the wrong place has a value.
const ROWS: &str = "\
{\"id\":2,\"v\":10,\"s\":\"b\",\"x\":7,\"o\":{\"p\":1}}
{\"id\":3,\"v\":20,\"s\":\"a\",\"x\":8,\"o\":{\"p\":2}}
{\"id\":3,\"v\":5,\"s\":\"B\",\"x\":9,\"o\":{\"p\":2}}
{\"id\":4,\"v\":null,\"s\":\"b\",\"o\":{\"p\":1}}
{\"id\":1,\"v\":20,\"s\":null,\"x\":5}
";

/// The rows of a query, or `None` if it is rejected.
fn rows(sql: &str, config: ExecutionConfig) -> Option<Vec<Value>> {
    let out = run_tables(&[("it", ROWS)], sql, config);
    out.status.success().then(|| {
        let text = String::from_utf8(out.stdout).unwrap();
        serde_json::from_str(&text).unwrap_or_else(|error| panic!("{sql}: {error}: {text}"))
    })
}

fn both(sql: &str) -> Option<Vec<Value>> {
    let batch = rows(sql, ExecutionConfig::File1);
    assert_eq!(batch, rows(sql, ExecutionConfig::StdinRow), "pipelines differ: {sql}");
    batch
}

fn permutations(items: &[&'static str]) -> Vec<Vec<&'static str>> {
    if items.len() <= 1 {
        return vec![items.to_vec()];
    }
    let mut all = Vec::new();
    for index in 0..items.len() {
        let mut rest = items.to_vec();
        let first = rest.remove(index);
        all.extend(permutations(&rest).into_iter().map(|mut rest| {
            rest.insert(0, first);
            rest
        }));
    }
    all
}

/// Clauses after FROM, for the items that each list has. The names collide on purpose.
const BLOCKS: &[(&[&str], &[&str])] = &[
    (
        &["id as x", "count(*) as id", "max(v) as v"],
        &[
            "group by id having id >= 3 order by id, x",
            "group by id having v > 5 order by 0 - id",
            "group by id order by count(*) desc, x desc",
            "group by id having max(v) is not null order by v, x",
        ],
    ),
    (
        &["upper(s) as s", "s as t", "count(*) as n"],
        &[
            "group by upper(s), s order by s, t",
            "group by upper(s), s having s = 'b' order by t",
            "group by UPPER(it.s), it.s order by upper(s) || t, n",
        ],
    ),
    (
        &["o.p as q", "sum(v) as p"],
        &[
            "group by o.p order by p nulls last",
            "group by o.p having p > 1 order by o.p",
        ],
    ),
    (
        &["v as id", "id as v"],
        &[
            "order by id nulls first, v",
            "order by v + 0, id nulls first",
            "where id > 1 order by v, id",
        ],
    ),
];

/// Independent items keep their values in every order. Holds if no two items have one name and no
/// clause counts positions.
#[test]
fn reordering_select_items_changes_the_order_of_columns_only() {
    for (items, clauses) in BLOCKS {
        for clause in *clauses {
            let written = both(&format!("select {} from it {clause}", items.join(", ")));
            let expected = written.unwrap_or_else(|| panic!("{clause} is valid"));
            for order in permutations(items) {
                let sql = format!("select {} from it {clause}", order.join(", "));
                let found = both(&sql).unwrap_or_else(|| panic!("rejected: {sql}"));
                // Objects compare without regard to the order of their fields.
                assert_eq!(found, expected, "{sql}");
                let names: Vec<_> = order.iter().map(|item| item.rsplit(' ').next().unwrap()).collect();
                if let Some(Value::Object(row)) = found.first() {
                    assert_eq!(row.keys().collect::<Vec<_>>(), names, "{sql}");
                }
            }
        }
    }
}

/// What is an error stays one wherever the item stands: a name does not become known because the
/// planner gave something that name.
#[test]
fn reordering_select_items_does_not_hide_an_error() {
    for (items, clause) in [
        (&["count(*) as n", "v", "id"][..], "group by id"),
        (&["count(*) as n", "id"], "group by id having v > 1"),
        (&["count(*) as n", "id"], "group by id order by v"),
        (&["count(*) as n", "o as z"], "group by o order by z.p"),
    ] {
        for order in permutations(items) {
            let sql = format!("select {} from it {clause}", order.join(", "));
            assert_eq!(both(&sql), None, "{sql}");
        }
    }
    // A fixed format knows its columns. `foo` was NULL behind an aggregate, and an error before it.
    let elb = concat!(env!("CARGO_MANIFEST_DIR"), "/data/AWSELB.log");
    for sql in [
        "select foo, count(*) as n from e group by foo",
        "select count(*) as n, foo from e group by foo",
        "select count(*) as n from e group by foo, elbname",
        "select count(*) as n, elbname from e group by elbname, length(foo)",
    ] {
        let out = std::process::Command::new(env!("CARGO_BIN_EXE_logq"))
            .args(["query", "--table", &format!("e:elb={elb}"), sql])
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            !out.status.success() && stderr.contains("unknown column `foo`"),
            "{sql}: {stderr}"
        );
    }
}

/// `t.x` and `x` agree if there is one table and no field has its name, and the table can be
/// called anything.
#[test]
fn table_names_and_qualifiers_do_not_change_what_a_column_is() {
    for template in [
        "select @id as x, count(*) as id from it as # group by @id having @id >= 3 order by id, @id",
        "select upper(@s) as u, count(*) as n from it as # group by upper(@s) order by upper(@s) || 'x'",
        "select @o.p as q, max(@v) as p from it as # group by @o.p having @o.p > 0 order by @o.p + 0",
        "select distinct @v as w from it as # order by @v nulls first",
        "select @v as id, @id as v from it as # order by @id + 0, id nulls first",
        "select count(*) as n, @s as t from it as # group by @s order by @s desc nulls last",
    ] {
        let plain = both(&template.replace('@', "").replace('#', "t"));
        assert!(
            plain.as_ref().is_some_and(|rows| rows.len() > 1),
            "{template}: {plain:?}"
        );
        for table in ["t", "a_long_name", "x1"] {
            let sql = template.replace('@', &format!("{table}.")).replace('#', table);
            assert_eq!(both(&sql), plain, "{sql}");
        }
    }
}

/// An alias is a name for the result. Another one that nothing else has renames the field, and the
/// rows and their order stay.
#[test]
fn renaming_an_output_column_renames_the_field_only() {
    for (template, name) in [
        (
            "select id as @, count(*) as n from it group by id having count(*) > 0 order by id",
            "x",
        ),
        (
            "select count(*) as n, id as @ from it group by id order by @ desc",
            "id",
        ),
        (
            "select id, count(*) as @ from it group by id having @ < 2 order by @, id",
            "s",
        ),
        ("select upper(s) as @ from it order by upper(s) nulls first, id", "s"),
        ("select distinct o.p as @ from it order by o.p nulls first", "p"),
    ] {
        let rename = |rows: Vec<Value>, from: &str| -> Vec<Value> {
            let rename = |row: Value| match row {
                Value::Object(row) => row
                    .into_iter()
                    .map(|(key, value)| (if key == from { "@".to_string() } else { key }, value))
                    .collect::<Value>(),
                other => other,
            };
            rows.into_iter().map(rename).collect()
        };
        let read = |name: &str| {
            let sql = template.replace('@', name);
            rename(both(&sql).unwrap_or_else(|| panic!("rejected: {sql}")), name)
        };
        assert_eq!(read(name), read("unused_name"), "{template}");
    }
}

/// `SELECT * FROM (q)` returns what `q` returns: the names of the inner block end at its result,
/// and none of the planner's gets out.
#[test]
fn a_block_returns_its_own_columns_to_the_query_around_it() {
    for inner in [
        "select id as x, count(*) as id from it group by id having id >= 3 order by id",
        "select count(*) as n, max(v) as n from it group by id order by 1, 2 nulls last",
        "select id, v as id from it order by 1, 2",
        "select count(*) as n from it group by id having max(v) > 5 order by min(x), n",
        "select upper(s) as s from it order by s || 'x', id",
        "select v as z from it order by z + id nulls last, id",
    ] {
        let expected = both(inner).unwrap_or_else(|| panic!("rejected: {inner}"));
        for sql in [
            format!("select * from ({inner}) as d"),
            format!("select d.* from ({inner}) as d"),
            format!("with d as ({inner}) select * from d"),
        ] {
            assert_eq!(both(&sql), Some(expected.clone()), "{sql}");
        }
    }
}

/// GROUP AS collects the input's rows. The keys and arguments that the planner computes beside them
/// used to be fields of these rows too, and to replace fields of the same name.
#[test]
fn group_as_collects_the_rows_of_the_input() {
    let row = |index: usize| -> Value { serde_json::from_str(ROWS.lines().nth(index).unwrap()).unwrap() };
    for (sql, expected) in [
        (
            "select id as x, g from it where id = 2 group by id group as g",
            json!([{"x": 2, "g": [row(0)]}]),
        ),
        (
            "select g, id + 1 as v from it where id = 2 group by id + 1 group as g",
            json!([{"v": 3, "g": [row(0)]}]),
        ),
        (
            "select id, g, max(o.p) as m, sum(v + 1) as t from it where id = 3 group by id group as g",
            json!([{"id": 3, "g": [row(1), row(2)], "m": 2, "t": 27}]),
        ),
        (
            "select upper(s) as s, g from it where id = 4 group by upper(s) group as g having max(o.p) = 1",
            json!([{"s": "B", "g": [row(3)]}]),
        ),
        (
            "select id, g, percentile_disc(0.5) within group (order by o.p asc) as x from it where id = 2 group by id group as g",
            json!([{"id": 2, "g": [row(0)], "x": 1}]),
        ),
        (
            "select t.id as v, g from it as t where t.id = 2 group by t.id group as g",
            json!([{"v": 2, "g": [row(0)]}]),
        ),
    ] {
        assert_eq!(both(sql).map(Value::Array), Some(expected), "{sql}");
    }
}
