//! Every rule has to be controllable alone, in every part of a query, and for this query only.

use super::*;
use crate::common::types::DataSource;
use crate::logical::types::Node;

/// Filters below a join, filters below a `GROUP BY`, and limits on the branches of a `UNION`.
type Placed = (usize, usize, usize);

const JOIN: &str = "select a.id as x from a, b where a.id = 1";
const HAVING: &str = "select id, count(*) as n from a group by id having id = 1";
const UNION: &str = "select id from a union all select id from b limit 2";
/// `HAVING` has to leave its place before a join can take the condition further down.
const HAVING_ON_JOIN: &str = "select a.k as k, count(*) as n from a, b group by a.k having a.k = 1";

fn sources() -> DataSourceRegistry {
    ["a", "b"]
        .map(|name| {
            let path = format!("{name}.jsonl").into();
            (name.into(), DataSource::File(path, "jsonl".into(), name.into()))
        })
        .into_iter()
        .collect()
}

fn planned(query: &str, mask: &str) -> Planned {
    Planned::new(query, sources(), mask.parse().unwrap()).unwrap()
}

fn placed(query: &str, mask: &str) -> Placed {
    fn walk(node: &Node, above: [bool; 3], found: &mut Placed) {
        let [join, group, union] = above;
        let mut below = above;
        match node {
            Node::Filter(..) => {
                found.0 += usize::from(join);
                found.1 += usize::from(group);
            }
            Node::Limit(..) => found.2 += usize::from(union),
            Node::CrossJoin(..) | Node::HashJoin { .. } => below[0] = true,
            Node::GroupBy(..) => below[1] = true,
            Node::Union(..) => below[2] = true,
            _ => {}
        }
        node.clone().map_children(|child| {
            walk(&child, below, found);
            child
        });
    }
    let mut found = (0, 0, 0);
    walk(&planned(query, mask).logical, [false; 3], &mut found);
    found
}

/// What a rule did over the whole query: the strongest outcome of its calls.
fn did(query: &str, mask: &str, rule: Rule) -> Outcome {
    let of_rule = planned(query, mask)
        .events
        .into_iter()
        .filter(|event| event.rule == rule);
    let outcomes: Vec<Outcome> = of_rule.map(|event| event.outcome).collect();
    [Outcome::Rewrote, Outcome::Refused, Outcome::Idle, Outcome::Off]
        .into_iter()
        .find(|outcome| outcomes.contains(outcome))
        .unwrap()
}

#[test]
fn a_mask_is_three_digits() {
    let masks: Vec<String> = RuleMask::all().map(|mask| mask.to_string()).collect();
    assert_eq!(masks, ["000", "001", "010", "011", "100", "101", "110", "111"]);
    for text in ["", "1", "11", "1111", "012", "abc", " 11", "+11"] {
        assert!(text.parse::<RuleMask>().is_err(), "{text:?}");
    }
}

#[test]
fn every_rule_can_be_turned_off_alone() {
    for mask in RuleMask::all().map(|mask| mask.to_string()) {
        let on = |digit: usize| mask.as_bytes()[digit] == b'1';
        assert_eq!(placed(UNION, &mask), (0, 0, if on(0) { 2 } else { 0 }), "{mask}");
        assert_eq!(placed(HAVING, &mask), (0, usize::from(on(1)), 0), "{mask}");
        assert_eq!(placed(JOIN, &mask), (usize::from(on(2)), 0, 0), "{mask}");
    }
}

#[test]
fn a_condition_of_having_goes_below_a_join_in_two_steps() {
    // With one rule alone the condition stays above the grouping, or above the join.
    assert_eq!(placed(HAVING_ON_JOIN, "000"), (0, 0, 0));
    assert_eq!(placed(HAVING_ON_JOIN, "001"), (0, 0, 0));
    assert_eq!(placed(HAVING_ON_JOIN, "010"), (0, 1, 0));
    assert_eq!(placed(HAVING_ON_JOIN, "011"), (1, 1, 0));
    let events = planned(HAVING_ON_JOIN, "111").events;
    let first: Vec<_> = events.iter().filter(|event| event.pass == 0).collect();
    let outcomes: Vec<_> = first.iter().map(|event| (event.rule, event.outcome)).collect();
    assert_eq!(
        outcomes,
        [
            (Rule::Limit, Outcome::Idle),
            (Rule::Having, Outcome::Rewrote),
            (Rule::Filters, Outcome::Rewrote)
        ]
    );
    assert_eq!(did(HAVING_ON_JOIN, "001", Rule::Filters), Outcome::Idle);
}

#[test]
fn subqueries_and_branches_have_the_rules_of_their_query() {
    // Each query has one condition or limit for every rule that is named in `most`.
    let inner = "select a.id as x from a, b where a.id = 1";
    for (query, most) in [
        (format!("with c as ({inner}) select x from c"), (1, 0, 0)),
        (format!("select q.x as y from ({inner}) as q"), (1, 0, 0)),
        (format!("{inner} union all {inner}"), (2, 0, 0)),
        (
            format!("{inner} intersect {HAVING_ON_JOIN}").replace("a.k as k, count(*) as n", "a.k as x"),
            (2, 1, 0),
        ),
        (format!("with c as ({UNION}) select id from c"), (0, 0, 2)),
        (format!("select q.id as y from ({HAVING}) as q"), (0, 1, 0)),
    ] {
        assert_eq!(placed(&query, "111"), most, "{query}");
        assert_eq!(placed(&query, "000"), (0, 0, 0), "{query}");
    }
}

#[test]
fn a_subquery_in_an_expression_has_the_rules_of_its_query() {
    // Its plan is part of an expression, so only the trace of the rules shows it.
    for query in [
        "select id from b where id in (select a.id as x from a, b where a.id = 1)",
        "select id from b where exists (select a.id as x from a, b where a.id = 1)",
        "select id, (select max(a.id) as m from a, b where a.id = 1) as m from b",
    ] {
        assert_eq!(did(query, "111", Rule::Filters), Outcome::Rewrote, "{query}");
        assert_eq!(did(query, "001", Rule::Filters), Outcome::Rewrote, "{query}");
        assert_eq!(did(query, "110", Rule::Filters), Outcome::Off, "{query}");
        assert_ne!(planned(query, "111").logical, planned(query, "110").logical, "{query}");
    }
}

#[test]
fn a_rule_is_refused_only_where_it_had_something_to_rewrite() {
    let cases = [
        (Rule::Limit, UNION, Outcome::Rewrote),
        (
            Rule::Limit,
            "select id from a union select id from b limit 2",
            Outcome::Refused,
        ),
        (
            Rule::Limit,
            "select id from a union all select id from b limit 0",
            Outcome::Refused,
        ),
        (
            Rule::Limit,
            "select id from a union all select id from b order by id limit 2",
            Outcome::Refused,
        ),
        (Rule::Limit, "select id from a limit 2", Outcome::Idle),
        (Rule::Having, HAVING, Outcome::Rewrote),
        (
            Rule::Having,
            "select id, sum(cast(s as int)) as n from a group by id having id = 1",
            Outcome::Refused,
        ),
        // Three conditions come back in a tree of another shape. That is no rewrite.
        (
            Rule::Having,
            "select id, sum(k) as n from a group by id having id = 1 and id = 1 and id = 1",
            Outcome::Refused,
        ),
        (
            Rule::Having,
            "select id, count(*) as n from a group by id",
            Outcome::Idle,
        ),
        (Rule::Filters, JOIN, Outcome::Rewrote),
        (
            Rule::Filters,
            "select a.id as x from a, b where cast(a.s as int) > 0 and a.id = 1 and b.id = 1",
            Outcome::Refused,
        ),
        (
            Rule::Filters,
            "select a.id as x from a left join b on a.k = b.k where b.id = 1",
            Outcome::Refused,
        ),
        (Rule::Filters, "select id from a where id = 1", Outcome::Idle),
        (Rule::Filters, "select a.id as x from a, b", Outcome::Idle),
    ];
    for (rule, query, outcome) in cases {
        assert_eq!(did(query, "111", rule), outcome, "{rule:?} {query}");
        assert_eq!(did(query, "000", rule), Outcome::Off, "{rule:?} {query}");
    }
}

#[test]
fn all_rules_on_is_what_the_program_plans() {
    let queries = [
        JOIN,
        HAVING,
        UNION,
        HAVING_ON_JOIN,
        "select id from a union all select id from b order by id limit 2 offset 1",
        "with c as (select id from a union all select id from b) select id from c limit 2",
        "select a.id as x, b.id as y from a left join b on a.k = b.k where a.id = 1 and b.id is null",
        "select id, count(distinct k) as n from a where id in (select id from b limit 1) group by id having id = 1",
        "select a.id as x from a, b where a.k = 1 and cast(a.s as int) > 0 and b.k is not null",
    ];
    for query in queries {
        let syntax = parse_query_input(query).unwrap();
        let registry = Arc::new(functions::register_all().unwrap());
        let program = super::super::plan_query(query, syntax, sources(), registry).unwrap();
        assert_eq!(planned(query, "111").logical, program, "{query}");
    }
}

#[test]
fn queries_that_are_planned_side_by_side_keep_their_own_rules() {
    let plans = || RuleMask::all().map(|mask| planned(HAVING_ON_JOIN, &mask.to_string()).logical);
    let alone: Vec<Node> = plans().collect();
    // The mask that has only the limit rule has nothing to do here, and neither has the join rule alone.
    let distinct = alone
        .iter()
        .enumerate()
        .filter(|(at, plan)| !alone[..*at].contains(plan))
        .count();
    assert_eq!(distinct, 3);
    let barrier = std::sync::Barrier::new(8);
    std::thread::scope(|scope| {
        for (mask, expected) in RuleMask::all().zip(&alone) {
            let barrier = &barrier;
            scope.spawn(move || {
                barrier.wait();
                for _ in 0..200 {
                    assert_eq!(&planned(HAVING_ON_JOIN, &mask.to_string()).logical, expected, "{mask}");
                }
            });
        }
    });
}
