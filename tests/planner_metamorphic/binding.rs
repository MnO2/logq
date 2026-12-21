//! Transformations of a query that must not change what its names mean. Each states when it is an
//! equivalence, and the queries are built so that the condition holds.
use crate::helpers::{CONFIGS, ExecutionConfig, assert_tables, run_tables};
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

/// One group per row, so that the value of a column is a function of the row that it stands for.
/// `z`, `a` and `p` are fields too: a name that is read from the input instead has another value.
const KEY_ROWS: &str = "\
{\"id\":1,\"k\":7,\"s\":\"a\",\"z\":100,\"a\":-1,\"p\":-2,\"o\":{\"p\":2,\"q\":5},\"u\":{\"f\":10},\"w\":{\"f\":20}}
{\"id\":2,\"k\":8,\"s\":\"B\",\"z\":200,\"a\":-3,\"p\":-4,\"o\":{\"p\":1,\"q\":6},\"u\":{\"f\":11},\"w\":{\"f\":21}}
{\"id\":3,\"k\":9,\"s\":\"c\",\"z\":300,\"a\":-5,\"p\":-6,\"o\":{\"p\":3,\"q\":4},\"u\":{\"f\":12},\"w\":{\"f\":22}}
";

/// A `SELECT` item: its alias, what the query writes, and what it is on the row of its group.
type KeyItem = (&'static str, &'static str, fn(&Value) -> Value);

fn int(row: &Value, path: &[&str]) -> i64 {
    let value = path.iter().fold(row, |value, name| &value[*name]);
    value.as_i64().unwrap_or_else(|| panic!("{path:?} of {row}"))
}

/// What a query over [`KEY_ROWS`] returns in each configuration: its rows, or its error.
fn key_rows(sql: &str, config: ExecutionConfig) -> Result<Vec<Value>, String> {
    let out = run_tables(&[("it", KEY_ROWS)], sql, config);
    if !out.status.success() {
        return Err(String::from_utf8_lossy(&out.stderr).into_owned());
    }
    let text = String::from_utf8(out.stdout).unwrap();
    Ok(serde_json::from_str(&text).unwrap_or_else(|error| panic!("{sql}: {error}: {text}")))
}

/// Every order of `items` returns, in every configuration, the rows that the functions of the items
/// give for the fixture, with the columns in the order of the list. The rows are sorted by `sort`,
/// a column whose values are distinct. The expected values come from the fixture and never from
/// another order or another pipeline: all of them share one planner.
fn assert_every_order(items: &[KeyItem], clause: &str, sort: fn(&Value) -> i64) {
    let mut input: Vec<Value> = KEY_ROWS
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    input.sort_by_key(sort);
    let written: Vec<&'static str> = items.iter().map(|(alias, ..)| *alias).collect();
    for order in permutations(&written) {
        let item = |alias: &&str| items.iter().find(|(name, ..)| name == alias).unwrap();
        let list: Vec<String> = order
            .iter()
            .map(item)
            .map(|(alias, sql, _)| format!("{sql} as {alias}"))
            .collect();
        let sql = format!("select {} from it {clause}", list.join(", "));
        let expected: Vec<Value> = input
            .iter()
            .map(|row| {
                let fields = order
                    .iter()
                    .map(item)
                    .map(|(alias, _, value)| (alias.to_string(), value(row)));
                Value::Object(fields.collect())
            })
            .collect();
        for config in CONFIGS {
            let found = key_rows(&sql, config).unwrap_or_else(|error| panic!("{config:?} rejected: {sql}\n{error}"));
            assert_eq!(found, expected, "{config:?}: {sql}");
            for row in &found {
                let names: Vec<&str> = row.as_object().unwrap().keys().map(String::as_str).collect();
                assert_eq!(names, order, "{config:?}: {sql}");
            }
        }
    }
}

/// Every order of `items` is rejected with the same kind of error.
fn assert_no_order(items: &[&'static str], clause: &str, error: &str) {
    for order in permutations(items) {
        let sql = format!("select {} from it {clause}", order.join(", "));
        for config in [ExecutionConfig::File1, ExecutionConfig::StdinRow] {
            let found = key_rows(&sql, config).expect_err(&sql);
            assert!(
                found.contains(error) && !found.contains("panicked"),
                "{config:?}: {sql}\n{found}"
            );
        }
    }
}

/// A key has every alias that `SELECT` gives it, wherever the items stand. The planner used to
/// keep the first one only: `p` below was then the last name of the other key's path, and the
/// query returned `o.p + 1` without an error; `z` was unknown, and the query was rejected.
#[test]
fn every_alias_of_a_key_names_it_wherever_the_items_stand() {
    let id: KeyItem = ("a", "id", |row| json!(int(row, &["id"])));
    let by_id = |row: &Value| int(row, &["id"]);
    // The alias comes before the name that the path of another key ends in.
    assert_every_order(
        &[
            id,
            ("p", "id", |row| json!(int(row, &["id"]))),
            ("r", "p + 1", |row| json!(int(row, &["id"]) + 1)),
        ],
        "group by id, o.p order by a",
        by_id,
    );
    // No key but this one could be meant. The input's `z` is not grouped.
    for keys in ["id", "it.id", "id, id", "id, k"] {
        assert_every_order(
            &[
                id,
                ("z", "id", |row| json!(int(row, &["id"]))),
                ("r", "z + 1", |row| json!(int(row, &["id"]) + 1)),
            ],
            &format!("group by {keys} order by a"),
            by_id,
        );
    }
    // Three names of one key, all read by a fourth item.
    assert_every_order(
        &[
            id,
            ("b", "it.id", |row| json!(int(row, &["id"]))),
            ("c", "id", |row| json!(int(row, &["id"]))),
            ("r", "a + b * 10 + c * 100", |row| json!(int(row, &["id"]) * 111)),
        ],
        "group by id order by a",
        by_id,
    );
    // A key that is an expression, and one that functions and qualifiers spell differently.
    assert_every_order(
        &[
            ("a", "id + k", |row| json!(int(row, &["id"]) + int(row, &["k"]))),
            ("z", "it.id + it.k", |row| json!(int(row, &["id"]) + int(row, &["k"]))),
            ("r", "z * 2", |row| json!((int(row, &["id"]) + int(row, &["k"])) * 2)),
        ],
        "group by id + k order by a",
        by_id,
    );
    let upper = |row: &Value| json!(row["s"].as_str().unwrap().to_uppercase());
    assert_every_order(
        &[
            ("a", "upper(s)", upper),
            ("z", "UPPER(it.s)", upper),
            ("r", "z || '!'", |row| {
                json!(row["s"].as_str().unwrap().to_uppercase() + "!")
            }),
        ],
        "group by Upper(s) order by a",
        by_id,
    );
    // A key that is a path: its aliases, and the name that the path ends in, beside each other.
    assert_every_order(
        &[
            ("a", "o.p", |row| json!(int(row, &["o", "p"]))),
            ("z", "it.o.p", |row| json!(int(row, &["o", "p"]))),
            ("r", "z + 1", |row| json!(int(row, &["o", "p"]) + 1)),
            ("t", "p + 2", |row| json!(int(row, &["o", "p"]) + 2)),
        ],
        "group by it.o.p order by a",
        |row| int(row, &["o", "p"]),
    );
    // A path into a key, read through an alias.
    assert_every_order(
        &[
            ("a", "o", |row| row["o"].clone()),
            ("z", "o", |row| row["o"].clone()),
            ("r", "z.q - a.p", |row| {
                json!(int(row, &["o", "q"]) - int(row, &["o", "p"]))
            }),
        ],
        "group by o order by o.q desc",
        |row| -int(row, &["o", "q"]),
    );
    // GROUP BY names one item, and another one has the same expression.
    assert_every_order(
        &[
            ("a", "id + 1", |row| json!(int(row, &["id"]) + 1)),
            ("z", "id + 1", |row| json!(int(row, &["id"]) + 1)),
            ("r", "z + 1", |row| json!(int(row, &["id"]) + 2)),
        ],
        "group by a order by a",
        by_id,
    );
}

/// The other clauses, and what else a group has, do not change what an alias of a key is: an
/// aggregate reads its argument from the input, where `z` is a field.
#[test]
fn an_alias_of_a_key_is_the_key_beside_every_other_clause() {
    let id = |row: &Value| json!(int(row, &["id"]));
    let next = |row: &Value| json!(int(row, &["id"]) + 1);
    let by_id = |row: &Value| int(row, &["id"]);
    let items: [KeyItem; 3] = [("a", "id", id), ("z", "id", id), ("r", "z + 1", next)];
    let descending = |row: &Value| -int(row, &["id"]);
    assert_every_order(
        &items,
        "group by id having z >= 1 and a < 9 order by z + 0 desc",
        descending,
    );
    assert_every_order(
        &items,
        "group by id group as g having cardinality(g) = 1 order by r",
        by_id,
    );
    // DISTINCT stands before the first item, whichever that is.
    for order in permutations(&["id as a", "id as z", "z + 1 as r"]) {
        let sql = format!("select distinct {} from it group by id order by z", order.join(", "));
        for config in CONFIGS {
            let found = key_rows(&sql, config).unwrap_or_else(|error| panic!("{sql}\n{error}"));
            let values: Vec<_> = found
                .iter()
                .map(|row| (int(row, &["a"]), int(row, &["z"]), int(row, &["r"])))
                .collect();
            assert_eq!(values, [(1, 1, 2), (2, 2, 3), (3, 3, 4)], "{config:?}: {sql}");
        }
    }
    // An aggregate reads its argument from the input, where `z` is a field.
    assert_every_order(
        &[
            items[1],
            items[2],
            ("n", "count(*)", |_| json!(1)),
            ("t", "sum(z)", |row| json!(int(row, &["z"]))),
        ],
        "group by id order by z",
        by_id,
    );
}

/// A name that `GROUP BY ... AS` gives comes before every alias and every implied name, in every
/// order of the items. This is the control of the test above: a planner that lets an alias of
/// `SELECT` win everywhere fails here.
#[test]
fn a_name_that_group_by_gives_comes_before_an_alias_of_select() {
    let id: KeyItem = ("a", "id", |row| json!(int(row, &["id"])));
    let by_id = |row: &Value| int(row, &["id"]);
    assert_every_order(
        &[
            id,
            ("p", "id", |row| json!(int(row, &["id"]))),
            ("r", "p + 1", |row| json!(int(row, &["o", "p"]) + 1)),
        ],
        "group by id, o.p as p order by a",
        by_id,
    );
    // An item that returns the key under the name that GROUP BY gives has that key's aliases.
    assert_every_order(
        &[
            ("a", "v", |row| json!(int(row, &["id"]) + 1)),
            ("z", "id + 1", |row| json!(int(row, &["id"]) + 1)),
            ("r", "z + a", |row| json!((int(row, &["id"]) + 1) * 2)),
        ],
        "group by id + 1 as v order by v",
        by_id,
    );
    // After `GROUP BY u AS w, w AS u`, the item `u` returns the input's `w`, and so does its alias.
    assert_every_order(
        &[
            ("m", "u", |row| row["w"].clone()),
            ("r", "m.f", |row| json!(int(row, &["w", "f"]))),
        ],
        "group by u as w, w as u order by r",
        by_id,
    );
    // The GROUP AS variable comes before an alias too.
    assert_every_order(
        &[
            id,
            ("g", "id", |row| json!(int(row, &["id"]))),
            ("n", "cardinality(g)", |_| json!(1)),
        ],
        "group by id group as g order by a",
        by_id,
    );
}

/// Only a key has aliases that `SELECT` can read. Everything else that an item is called stays
/// unknown beside it, in every order: an input column that is not grouped, an expression over a
/// key, an aggregate, an alias of an alias, and an alias that the input has a column for.
#[test]
fn a_name_that_is_no_alias_of_a_key_is_an_error_wherever_the_items_stand() {
    let mismatch = "Group By statement mismatch";
    assert_no_order(&["id as a", "q + 1 as r"], "group by id", mismatch);
    assert_no_order(&["id as a", "id as z", "k + 1 as r"], "group by id", mismatch);
    assert_no_order(&["id + 1 as z", "z + 1 as r", "id as a"], "group by id", mismatch);
    assert_no_order(&["count(*) as n", "n + 1 as r", "id as a"], "group by id", mismatch);
    assert_no_order(&["id as a", "a as b", "b + 1 as r"], "group by id", mismatch);
    assert_no_order(&["o.p as b", "p as c", "c + 1 as r"], "group by o.p", mismatch);
    // An item that reads the input's `z` under the name `z` is about the input's, and so is GROUP BY.
    assert_no_order(&["id + z as z", "k as y"], "group by z", mismatch);
    // The input's `z` is the key here, under two more names.
    assert_every_order(
        &[
            ("y", "z", |row| json!(int(row, &["z"]))),
            ("x", "it.z", |row| json!(int(row, &["z"]))),
            ("r", "x + y", |row| json!(int(row, &["z"]) * 2)),
        ],
        "group by z order by z",
        |row| int(row, &["id"]),
    );
}

/// One alias for two keys: the query is ambiguous, and the rule is the first of the keys in GROUP BY,
/// whichever item stands first. The row holds the last column of the name, as everywhere.
#[test]
fn an_alias_of_two_keys_is_the_first_of_them_in_group_by() {
    for (items, keys, expected) in [
        ("id as x, o.p as x, x * 10 as r", "id, o.p", [(2, 10), (1, 20), (3, 30)]),
        ("o.p as x, id as x, x * 10 as r", "id, o.p", [(1, 10), (2, 20), (3, 30)]),
        (
            "x * 10 as r, id as b, o.p as x, id as x",
            "id, o.p",
            [(1, 10), (2, 20), (3, 30)],
        ),
        (
            "id as x, id as b, o.p as x, x * 10 as r",
            "id, o.p",
            [(2, 10), (1, 20), (3, 30)],
        ),
        ("id as x, o.p as x, x * 10 as r", "o.p, id", [(1, 10), (2, 20), (3, 30)]),
        (
            "o.p as x, id as b, id as x, x * 10 as r",
            "o.p, id",
            [(2, 10), (1, 20), (3, 30)],
        ),
    ] {
        let sql = format!("select {items} from it group by {keys} order by r");
        for config in CONFIGS {
            let found = key_rows(&sql, config).unwrap_or_else(|error| panic!("{sql}\n{error}"));
            let values: Vec<_> = found.iter().map(|row| (int(row, &["x"]), int(row, &["r"]))).collect();
            assert_eq!(values, expected, "{config:?}: {sql}");
        }
    }
}

/// Two rows share `z`, and no two share `p`: grouping by the wrong one of them shows in the counts.
const SHADOWED_ROWS: &str = "\
{\"p\":1,\"z\":7,\"b\":true}
{\"p\":2,\"z\":7,\"b\":true}
{\"p\":3,\"z\":8,\"b\":false}
";

/// `GROUP BY p` means the item called `p`, whichever columns the rest of the query reads. A
/// condition that every row passes used to turn it into the input's `p`: the query had three groups
/// then, or was rejected. The expected rows are worked out by hand from the fixture.
#[test]
fn what_a_group_by_alias_means_does_not_depend_on_the_rest_of_the_query() {
    let tables = [("t", SHADOWED_ROWS), ("u", "{\"p\":1}\n{\"p\":2}\n{\"p\":3}\n")];
    let two_groups = json!([{"p": 7, "c": 2}, {"p": 8, "c": 1}]);
    for rest in [
        "from t",
        "from t where p > 0",
        "from t where t.p > 0",
        "from t where z > 0 and p in (1, 2, 3)",
        "from t join u on t.p = u.p",
        "from t join u on t.p <= u.p and t.p >= u.p",
        "from (select * from t) as t where p > 0",
    ] {
        for keys in ["p", "p, z", "z, p", "z"] {
            let sql = format!("select z as p, count(*) as c {rest} group by {keys} order by p");
            assert_tables(&tables, &sql, two_groups.clone());
        }
    }
    // Neither does a clause above the grouping, nor another item, wherever it stands. An aggregate
    // reads the input's `p`, and an item beside the key reads the key.
    for (items, expected) in [
        (
            ["z as p", "count(*) as c", "max(p) as m"],
            json!([{"p": 7, "c": 2, "m": 2}, {"p": 8, "c": 1, "m": 3}]),
        ),
        (
            ["z as p", "count(*) as c", "p + 1 as m"],
            json!([{"p": 7, "c": 2, "m": 8}, {"p": 8, "c": 1, "m": 9}]),
        ),
    ] {
        for order in permutations(&items) {
            for clause in ["group by p", "group by p, z", "group by p having min(p) > 0"] {
                let sql = format!("select {} from t {clause} order by p", order.join(", "));
                assert_tables(&tables, &sql, expected.clone());
            }
        }
    }
    let sql = "select z as p, count(*) as c from t group by p having max(p) < 3 order by p";
    assert_tables(&tables, sql, json!([{"p": 7, "c": 2}]));
    // A position is the item that stands there: the second one is the input's `p`, whatever the
    // first one is called.
    for clause in ["group by 1, 2", "group by 2, 1", "group by p, 2", "group by z, t.p"] {
        let sql = format!("select z as p, t.p as q, count(*) as c from t where p > 0 {clause} order by q");
        let rows = json!([{"p": 7, "q": 1, "c": 1}, {"p": 7, "q": 2, "c": 1}, {"p": 8, "q": 3, "c": 1}]);
        assert_tables(&tables, &sql, rows.clone());
        if clause.contains('2') {
            assert_tables(&tables, &sql.replace("t.p as q", "p as q"), rows);
        }
    }
    // What a grouping computes is no key of it, so the name is the input's again.
    for item in ["cardinality(g)", "count(*)"] {
        for rest in ["", "where z > 0"] {
            let sql = format!("select {item} as z, count(*) as c from t {rest} group by z group as g order by c");
            assert_tables(&tables, &sql, json!([{"z": 1, "c": 1}, {"z": 2, "c": 2}]));
        }
    }
}

/// The control of the test above: `GROUP BY` means the input's column if an item of that name reads
/// it itself, as in SQL, or if the format has such a column. No other clause changes that either.
#[test]
fn a_group_by_name_that_its_own_item_reads_is_the_input_column() {
    let tables = [("t", SHADOWED_ROWS)];
    for rest in ["from t", "from t where p > 0", "from t where b or t.p > 0"] {
        for item in ["p * 0 + 1", "t.p * 0 + 1", "case when p > 0 then 1 end"] {
            // One group for each `p` of the input, though the item is the same in all of them.
            let sql = format!("select {item} as p, count(*) as c {rest} group by p");
            let row = json!({"p": 1, "c": 1});
            assert_tables(&tables, &sql, json!([row, row, row]));
        }
        // Of two items with the name, one that reads it is enough, in both orders.
        for items in ["p * 0 + 1 as p, z as p", "z as p, p * 0 + 1 as p"] {
            for config in CONFIGS {
                let sql = format!("select {items}, count(*) as c {rest} group by p, z");
                let out = run_tables(&tables, &sql, config);
                let error = String::from_utf8_lossy(&out.stderr).into_owned();
                assert!(out.status.success(), "{config:?}: {sql}: {error}");
                let rows: Vec<Value> = serde_json::from_slice(&out.stdout).unwrap();
                assert_eq!(rows.len(), 3, "{config:?}: {sql}");
            }
        }
    }
    let elb = concat!(env!("CARGO_MANIFEST_DIR"), "/data/AWSELB.log");
    for rest in ["", "where elbname is not null"] {
        let sql = format!("select sent_bytes as elbname, count(*) as n from e {rest} group by elbname");
        let out = std::process::Command::new(env!("CARGO_BIN_EXE_logq"))
            .args(["query", "--table", &format!("e:elb={elb}"), &sql])
            .output()
            .unwrap();
        let error = String::from_utf8_lossy(&out.stderr);
        assert!(
            !out.status.success() && error.contains("Group By statement mismatch"),
            "{sql}: {error}"
        );
    }
}
