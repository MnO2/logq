"""The fuzzer has to see every way in which a moved condition or LIMIT can go wrong.

The model is checked against answers worked out by hand. Engines with known faults stand in for logq:
each of them shows the right answer but for one thing, and has to fail for that very thing. No logq
binary is needed; optimizer_error_mutants.py does the same with faults in the real one.
"""

import base64
import contextlib
import io
import json
import re
import stat
import sys
import tempfile
import unittest
from collections import Counter
from dataclasses import replace
from pathlib import Path
from unittest import mock

import optimizer_error_fuzz as fuzz
import optimizer_error_model as model
import optimizer_error_mutants as mutants
from optimizer_error_fuzz import CLI, FIRST_ALIKE, Failure, Outcome, Run, Task
from optimizer_error_model import (
    MASKS,
    RULES,
    Agg,
    And,
    Arith,
    Block,
    Cast,
    Cmp,
    Col,
    Const,
    Damaged,
    In,
    Invalid,
    IsNull,
    Item,
    Join,
    Not,
    Or,
    Product,
    Query,
    Row,
)
from optimizer_error_shrink import shrink, size

FIXTURES = Path(__file__).resolve().parent.parent / "tests/fixtures/optimizer_errors"
ID, K, S, U = (Col("a", name) for name in ("id", "k", "s", "u"))
BID, BK, BS = (Col("b", name) for name in ("id", "k", "s"))


def row(id, k=1, s="1", u="1"):
    return Row((("id", id), ("k", k), ("s", s), ("u", u)))


def rows_of(*rows, b=()):
    return {"a": rows, "b": tuple(b)}


def block(*exprs, table="a", **more):
    return Block(tuple(Item(expr, alias) for expr, alias in zip(exprs, "xyz")), table, **more)


def above(expr, bound=0):
    return Cmp(">", expr, Const(bound))


def equal(column, value):
    return Cmp("=", column, Const(value))


COMMA = Join("comma", None)
KEYS = Cmp("=", K, BK)


class Answers(unittest.TestCase):
    """Each answer is worked out from the rules in the docstring of the model, not from logq."""

    def expect(self, query, data, sql, stdout, error=""):
        case = model.Case(0, 0, "read", query, data)
        model.validate(query)
        self.assertEqual(case.sql, sql)
        self.assertEqual(case.answer.stdout.decode(), stdout)
        self.assertEqual(case.answer.error, error)
        self.assertEqual(case.answer.exit, int(bool(error)))

    def test_rows_before_a_cast_that_fails(self):
        self.expect(
            Query((block(ID, where=above(Cast(S, 0))),)),
            rows_of(row(1), row(2, s="0"), row(3), row(3), row(4, s="x"), row(5)),
            "select id as x from a where cast(s as int) > 0",
            '{"x":1}\n{"x":3}\n{"x":3}\n',
            "cast:29",
        )

    def test_the_second_cast_is_the_one_that_fails(self):
        query = Query((block(ID, where=And(above(Cast(S, 0)), above(Cast(U, 1)))),))
        sql = "select id as x from a where cast(s as int) > 0 and cast(u as int) > 0"
        self.expect(query, rows_of(row(1), row(2, u="x")), sql, '{"x":1}\n', "cast:52")
        self.expect(query, rows_of(row(1), row(2, s="x", u="x")), sql, '{"x":1}\n', "cast:29")
        self.expect(query, rows_of(row(1), row(2, s="0", u="x")), sql, '{"x":1}\n')

    def test_where_comes_before_select_in_a_row_and_rows_come_one_by_one(self):
        query = Query((block(ID, Cast(S, 0), where=above(Product(ID, 3, 1))),))
        sql = f"select id as x, cast(s as int) as y from a where id * {2**63 // 2 - 1} > 0"
        self.expect(query, rows_of(row(1), row(3, s="x")), sql, '{"x":1,"y":1}\n', "overflow:53")
        self.expect(query, rows_of(row(1), row(2, s="x"), row(3)), sql, '{"x":1,"y":1}\n', "cast:17")

    def test_null_does_not_stop_and(self):
        def query(first):
            return Query((block(ID, where=And(first, above(Cast(S, 0)))),))

        data = rows_of(row(1), row(2, k=None, s="x"))
        self.expect(
            query(equal(K, 1)),
            data,
            "select id as x from a where k = 1 and cast(s as int) > 0",
            '{"x":1}\n',
            "cast:39",
        )
        self.expect(
            query(IsNull(K, negated=True)),
            data,
            "select id as x from a where k is not null and cast(s as int) > 0",
            '{"x":1}\n',
        )
        self.expect(
            query(In(K, (1, 2), negated=True)),
            data,
            "select id as x from a where k not in (1, 2) and cast(s as int) > 0",
            "",
            "cast:49",
        )

    def test_true_stops_or_and_null_does_not(self):
        query = Query((block(ID, where=Or(equal(K, 1), above(Cast(S, 0)))),))
        sql = "select id as x from a where k = 1 or cast(s as int) > 0"
        self.expect(query, rows_of(row(1, s="x"), row(2, k=2)), sql, '{"x":1}\n{"x":2}\n')
        self.expect(query, rows_of(row(1, s="x"), row(2, k=None, s="x")), sql, '{"x":1}\n', "cast:38")

    def test_not_of_null_is_null(self):
        query = Query((block(ID, where=Not(equal(K, 1))),))
        sql = "select id as x from a where not (k = 1)"
        self.expect(query, rows_of(row(1), row(2, k=None), row(3, k=2)), sql, '{"x":3}\n')

    def test_a_join_reads_its_right_table_first(self):
        query = Query((block(ID, BID, join=COMMA),))
        sql = "select a.id as x, b.id as y from a, b"
        broken = Damaged("x")
        self.expect(query, rows_of(row(1), broken, b=(row(5), row(6), broken)), sql, "", "json:b:3")
        self.expect(
            query,
            rows_of(row(1), broken, row(2), b=(row(5), row(6))),
            sql,
            '{"x":1,"y":5}\n{"x":1,"y":6}\n',
            "json:a:2",
        )
        self.expect(query, rows_of(row(1), broken), sql, "", "json:a:2")

    def test_pairs_come_left_row_by_left_row(self):
        query = Query((block(ID, BID, join=COMMA, where=And(above(Cast(BS, 0)), equal(ID, 2))),))
        sql = "select a.id as x, b.id as y from a, b where cast(b.s as int) > 0 and a.id = 2"
        self.expect(
            query, rows_of(row(2), row(2), b=(row(5), row(6, s="x"))), sql, '{"x":2,"y":5}\n', "cast:45"
        )
        self.expect(query, rows_of(b=(row(6, s="x"),)), sql, "")

    def test_a_left_join_keeps_a_row_without_a_match(self):
        left = Join("left", KEYS)
        data = rows_of(row(1), row(2, k=None), row(3), b=(row(5), row(6)))
        sql = "select a.id as x, b.id as y from a left join b on a.k = b.k"
        shown = '{"x":1,"y":5}\n{"x":1,"y":6}\n{"x":2,"y":null}\n{"x":3,"y":5}\n{"x":3,"y":6}\n'
        self.expect(Query((block(ID, BID, join=left),)), data, sql, shown)
        # A condition below the join would leave rows with NULL instead of none.
        where = equal(BID, 7)
        self.expect(Query((block(ID, BID, join=left, where=where),)), data, sql + " where b.id = 7", "")

    def test_groups_come_in_the_order_of_their_first_row_and_read_all_rows_before(self):
        query = Query((block(K, Agg("count"), Agg("max", S), keys=(K,)),))
        sql = "select k as x, count(*) as y, max(s) as z from a group by k"
        data = rows_of(row(1, k=2, s="9"), row(2, k=None, s="1"), row(3, k=2, s="10"))
        self.expect(query, data, sql, '{"x":2,"y":2,"z":"9"}\n{"x":null,"y":1,"z":"1"}\n')
        self.expect(query, {**data, "a": (*data["a"], Damaged("x"))}, sql, "", "json:a:4")

    def test_an_aggregate_fails_before_having_and_having_group_by_group(self):
        query = Query((block(K, Agg("sum", Cast(S, 0)), keys=(K,), having=equal(K, 1)),))
        sql = "select k as x, sum(cast(s as int)) as y from a group by k having k = 1"
        self.expect(query, rows_of(row(1), row(2, k=2, s="x")), sql, "", "cast:20")
        self.expect(query, rows_of(row(1, s="4"), row(2, k=2), row(3, s="5")), sql, '{"x":1,"y":9}\n')
        query = Query((block(K, keys=(K,), having=above(Cast(Agg("max", S), 0))),))
        sql = "select k as x from a group by k having cast(max(s) as int) > 0"
        self.expect(query, rows_of(row(1), row(2, k=2, s="x"), row(3, k=3)), sql, '{"x":1}\n', "cast:40")

    def test_sum_of_text_fails_on_the_first_row(self):
        query = Query((block(K, Agg("sum", S, 0), keys=(K,), having=equal(K, 9)),))
        sql = "select k as x, sum(s) as y from a group by k having k = 9"
        self.expect(query, rows_of(row(1)), sql, "", "sum:16")
        self.expect(query, rows_of(), sql, "")

    def test_limit_asks_for_no_row_after_its_last(self):
        data = rows_of(row(1), row(2), row(3, s="x"))
        plain = Query((block(ID, where=above(Cast(S, 0))),))
        sql = "select id as x from a where cast(s as int) > 0"
        self.expect(replace(plain, limit=2), data, sql + " limit 2", '{"x":1}\n{"x":2}\n')
        self.expect(replace(plain, limit=3), data, sql + " limit 3", '{"x":1}\n{"x":2}\n', "cast:29")
        self.expect(replace(plain, limit=1, offset=1), data, sql + " limit 1 offset 1", '{"x":2}\n')
        self.expect(replace(plain, limit=1, offset=2), data, sql + " limit 1 offset 2", "", "cast:29")
        self.expect(replace(plain, limit=0), rows_of(Damaged("x")), sql + " limit 0", "")

    def test_union_returns_the_left_branch_first(self):
        query = Query((block(ID), block(Cast(BS, 0), table="b")))
        sql = "select id as x from a union all select cast(s as int) as x from b"
        data = rows_of(row(1), row(1), b=(row(5, s="7"), row(6, s="x")))
        self.expect(query, data, sql, '{"x":1}\n{"x":1}\n{"x":7}\n', "cast:40")
        self.expect(replace(query, limit=3), data, sql + " limit 3", '{"x":1}\n{"x":1}\n{"x":7}\n')
        self.expect(
            replace(query, distinct=True, limit=3),
            data,
            sql.replace("union all", "union").replace("x from b", "x from b limit 3"),
            '{"x":1}\n{"x":7}\n',
            "cast:36",
        )

    def test_order_by_shows_no_row_before_an_error(self):
        query = Query((block(ID, where=above(Cast(S, 0))),), order=(("x", True),))
        sql = "select id as x from a where cast(s as int) > 0 order by x desc"
        self.expect(query, rows_of(row(1), row(3), row(2)), sql, '{"x":3}\n{"x":2}\n{"x":1}\n')
        self.expect(replace(query, limit=1), rows_of(row(1), row(2, s="x")), sql + " limit 1", "", "cast:29")

    def test_the_outer_condition_of_a_wrapped_query(self):
        query = Query((block(Arith("-", ID, Const(3))),), wrap="derived", outer_where=above(Col("q", "x")))
        sql = "select q.x as x from (select id - 3 as x from a) as q where q.x > 0"
        self.expect(query, rows_of(row(1), row(5)), sql, '{"x":2}\n')

    def test_what_has_no_single_answer_is_refused(self):
        plain = block(ID)
        for query in (
            Query((plain,), offset=1),
            Query((plain,), outer_where=above(Col("q", "x"))),
            Query((block(ID, S),), order=(("x", False),)),
            Query((block(BID),)),
            Query((block(S, keys=(K,)),)),
            Query((block(ID, where=And(above(Cast(S, 0)), above(Cast(U, 0)))),)),
        ):
            with self.subTest(sql=model.render(query)[0]), self.assertRaises(Invalid):
                model.validate(query)


class ExpectedRules(unittest.TestCase):
    """By the contract in docs/architecture.md."""

    def expect(self, query, **wanted):
        model.validate(query)
        found = model.expected_rules(query, "111")
        self.assertEqual({rule: found[rule] for rule in wanted}, wanted, model.render(query)[0])

    def test_conditions_below_joins(self):
        cast = above(Cast(S, 0))
        cross, inner, left = COMMA, Join("inner", KEYS), Join("left", KEYS)
        for join, where, wanted in (
            (None, equal(K, 1), "idle"),
            (cross, None, "idle"),
            (cross, equal(K, 1), "rewrote"),
            (inner, equal(BK, 1), "rewrote"),
            (left, equal(K, 1), "rewrote"),
            (left, equal(BK, 1), "refused"),
            (cross, Cmp("=", ID, BID), "idle"),  # the key of a hash join
            (cross, Cmp("<>", ID, BID), "refused"),
            (cross, cast, "refused"),
            (cross, And(cast, equal(K, 1)), "refused"),
            (cross, And(equal(K, 1), cast), "rewrote"),  # with OR IS NULL
            (cross, And(IsNull(K), cast), "rewrote"),
            (cross, And(Or(equal(K, 1), equal(ID, 2)), cast), "refused"),
            (cross, Or(equal(K, 1), cast), "refused"),
        ):
            with self.subTest(join=join, where=where):
                self.expect(
                    Query((block(ID, join=join, where=where),)), filters=wanted, limit="idle", having="idle"
                )

    def test_having_below_group_by(self):
        on_key, count = equal(K, 1), above(Agg("count"))
        for agg, having, wanted in (
            (Agg("count"), None, "idle"),
            (Agg("count"), on_key, "rewrote"),
            (Agg("max", S), And(count, on_key), "rewrote"),
            (Agg("count"), count, "refused"),
            (Agg("count"), Or(on_key, count), "refused"),
            (Agg("sum", ID), on_key, "refused"),
            (Agg("max", Cast(S, 0)), on_key, "refused"),
            (Agg("count"), And(on_key, above(Cast(Agg("max", S), 0))), "refused"),
        ):
            with self.subTest(agg=agg, having=having):
                self.expect(Query((block(K, agg, keys=(K,), having=having),)), having=wanted, filters="idle")

    def test_limit_below_union_all(self):
        both = (block(ID), block(BID, table="b"))
        self.expect(Query(both), limit="idle")
        self.expect(Query(both[:1], limit=1), limit="idle")
        self.expect(Query(both, limit=1, offset=2), limit="rewrote")
        self.expect(Query(both, limit=1, wrap="cte"), limit="rewrote")
        self.expect(Query(both, limit=0), limit="refused")
        self.expect(Query(both, limit=1, distinct=True), limit="refused")
        self.expect(Query(both, limit=1, order=(("x", False),)), limit="refused")
        self.expect(Query(both, limit=1, wrap="cte", outer_where=above(Col("q", "x"))), limit="refused")

    def test_having_gives_a_join_its_condition(self):
        query = Query((block(K, Agg("count"), join=COMMA, keys=(K,), having=equal(K, 1)),))
        done = {mask: model.expected_rules(query, mask) for mask in MASKS}
        self.assertEqual(done["011"], {"limit": "off", "having": "rewrote", "filters": "rewrote"})
        self.assertEqual(done["001"], {"limit": "off", "having": "off", "filters": "idle"})
        self.assertEqual(done["010"], {"limit": "off", "having": "rewrote", "filters": "off"})
        self.assertTrue(fuzz._is_composed(model.Case(0, 0, "having", query, rows_of()), ["000", "111"]))


class Generation(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cases = {seed: [model.generate(seed, index) for index in range(100)] for seed in (42, 137)}

    def test_a_case_depends_on_its_seed_and_index_only(self):
        for index in (99, 5, 17):
            again, held = model.generate(42, index), self.cases[42][index]
            self.assertEqual((again, again.tables), (held, held.tables))
        self.assertNotEqual(model.generate(43, 5).sql, self.cases[42][5].sql)

    def test_a_hundred_cases_cover_every_scenario_and_what_every_rule_does(self):
        for seed, cases in self.cases.items():
            with self.subTest(seed=seed):
                self.assertEqual(len({case.scenario for case in cases}), 13)
                self.assertGreater(len({model.structure(case.query) for case in cases}), 90)
                for rule in RULES:
                    done = Counter(model.expected_rules(case.query, "111")[rule] for case in cases)
                    self.assertGreaterEqual(
                        min(done["rewrote"], done["refused"], done["idle"]), 5, (rule, done)
                    )
                self.assertTrue(any(fuzz._is_composed(case, ["111"]) for case in cases))

    def test_errors_stand_on_every_side_of_the_limit(self):
        for seed, cases in self.cases.items():
            seen = Counter(name for case in cases for name in model.features(case))
            for name in (
                "error before the limit",
                "error at the limit",
                "error just after the limit",
                "error far after the limit",
                "rows before the error",
                "repeated rows",
                "no rows",
                "no error",
                "cast error",
                "overflow error",
                "sum error",
                "json error",
                "cast error before overflow error",
                "overflow error before cast error",
                "empty a",
                "empty b",
                "left join",
                "or",
                "not",
            ):
                self.assertGreater(seen[name], 0, (seed, name))

    def test_every_answer_is_a_prefix_of_the_rows_without_the_fault(self):
        for case in self.cases[42]:
            shown, fault = model.run(case.query, case.data)
            if not fault:
                continue
            try:
                after = model.run(*model._repaired(case.query, case.data, fault)).rows
            except Invalid:
                continue
            if fault[0] == "cast":  # one value is another one: the rows before it stay
                self.assertEqual(shown, after[: len(shown)], case.sql)

    def test_the_cases_are_not_those_of_the_fixed_harness(self):
        for name in ("optimizer_error_model", "optimizer_error_fuzz", "optimizer_error_shrink"):
            source = (Path(__file__).parent / f"{name}.py").read_text(encoding="utf-8")
            self.assertNotIn("optimizer_error_harness", source)


# --- Engines ------------------------------------------------------------------------------------

WORDS = {
    "cast": ("Type Mismatch", "expression type mismatch"),
    "overflow": ("Numeric result exceeds the 64-bit integer range", "integer overflow"),
    "sum": ("Invalid Type", "aggregate input is not a number"),
}


def stderr_of(error, sql, mode="file"):
    if not error:
        return b""
    kind, *where = error.split(":")
    if kind == "json":
        source = "stdin" if (mode, where[0]) == ("row", "a") else f"/tmp/{where[0]}.jsonl"
        return f"error: Reader Error: {source}:{where[1]}: invalid JSON input\n".encode()
    message, label = WORDS[kind]
    at = int(where[0])
    mark = " " * (at - 1) + "^"
    return (
        f"error: {message}\n  --> query:1:{at}\n  |\n1 | {sql}\n  | {mark} {label}\n  = hint: none\n"
    ).encode()


def plan_of(rules):
    """A plan in which the rules that rewrote have left what they leave."""
    done = {rule for rule, what in rules.items() if what == "rewrote"}
    lines = ["Union", *["├─ Limit(1)"] * ("limit" in done), "└─ HashJoin"]
    lines += ["   ├─ Filter((a.k = 1))"] * ("filters" in done)
    lines += ["Map", *["└─ Filter(k = 1)"] * ("having" not in done)]
    return [*lines, "   └─ GroupBy" if "having" not in done else "└─ GroupBy"]


def trace_of(mask, rules):
    events = [{"pass": 0, "rule": rule, "outcome": rules[rule]} for rule in RULES]
    return {"mask": mask, "rules": list(RULES), "events": events, "plan": plan_of(rules)}


def right_run(task, mode, mask):
    trace = trace_of(mask, task.rules["111" if mask == CLI else mask])
    answer = task.answer
    return Run(answer.exit, answer.stdout, stderr_of(answer.error, task.sql, mode), "", trace)


class Engine:
    """Stands in for fuzz.Runner. `fault` returns the run to show in the place of the right one."""

    def __init__(self, fault=lambda task, mode, mask, run: run, cli=False):
        self.fault, self.cli, self.calls = fault, cli, 0

    def __call__(self, task, modes, masks):
        keys = [(mode, mask) for mode in modes for mask in [*masks, *([CLI] if self.cli else [])]]
        self.calls += len(keys)
        return {key: self.fault(task, *key, right_run(task, *key)) for key in keys}


def task(answer=None, masks=("000", "111"), **changes) -> Task:
    """Rows, then an error, with a rewrite of each rule."""
    answer = answer or model.Answer(1, b'{"x":1,"y":"a"}\n{"x":2,"y":"a"}\n{"x":2,"y":"b"}\n', "cast:42")
    sql = "select cast(id as int) as x, s as y where cast(s as int) > 0"
    rules = {
        mask: {rule: "rewrote" if on == "1" else "off" for rule, on in zip(RULES, mask)} for mask in masks
    }
    return replace(Task(sql, {"a": b"", "b": b""}, answer, rules), **changes)


class Judge(unittest.TestCase):
    """Each fault has a name of its own."""

    def outcome(self, fault, of=None, masks=("000", "111"), modes=fuzz.MODES, cli=False) -> Outcome:
        return fuzz.evaluate(of or task(masks=masks), modes, masks, Engine(fault, cli))

    def assert_common(self, change, kinds, of=None):
        """The fault is in every run, so that the runs agree and only the answer is against them."""
        found = self.outcome(lambda task, mode, mask, run: change(run), of)
        self.assertEqual({failure.kinds for failure in found.failures}, {tuple(kinds)})
        self.assertEqual(len(found.failures), 4)
        self.assertEqual((found.classes, found.failed), (("common_error",), True))

    def test_the_right_answer_passes(self):
        for error in ("cast:42", "overflow:5", "sum:3", "json:a:7", "json:b:1"):
            held = task(model.Answer(1, b'{"x":1}\n', error))
            found = self.outcome(lambda task, mode, mask, run: run, held, cli=True)
            self.assertEqual((found.failures, found.classes, found.failed), ([], (), False), error)
        held = task(model.Answer(0, b"", ""), masks=MASKS)
        self.assertFalse(self.outcome(lambda task, mode, mask, run: run, held, MASKS).failed)

    def test_both_sides_lose_the_rows_before_the_error(self):
        self.assert_common(lambda run: run_with(run, stdout=b""), ["lost_rows"])
        self.assert_common(lambda run: run_with(run, stdout=run.stdout[:32]), ["lost_rows"])

    def test_both_sides_show_another_error_first(self):
        for error in ("cast:30", "overflow:42", "json:a:42"):
            self.assert_common(lambda run, error=error: failing(run, error), ["wrong_error"])

    def test_both_sides_show_an_error_that_the_query_does_not_reach(self):
        held = task(model.Answer(0, b'{"x":1}\n', ""))
        self.assert_common(lambda run: failing(run, "json:a:3"), ["unexpected_error"], held)
        # The other way round: the error is not seen.
        self.assert_common(lambda run: run_with(run, exit=0, stderr=b""), ["missing_error"])

    def test_another_line_of_a_table_and_the_other_table(self):
        held = task(model.Answer(1, b"", "json:a:3"))
        for error in ("json:a:4", "json:b:3"):
            self.assert_common(lambda run, error=error: failing(run, error), ["wrong_error"], held)

    def test_the_output(self):
        for old, new, kind in (
            (b'"x":1', b'"x":"1"', "wrong_type"),
            (b'"x":1', b'"x":1.0', "wrong_type"),
            (b'"x":1,"y":"a"', b'"y":"a","x":1', "wrong_columns"),
            (b'"x":1', b'"x":3', "wrong_value"),
            (b'"x":1', b'"x": 1', "other_spelling"),
            (b'"x":1', b'"x":1,"x":1', "bad_output"),
            (b'"b"}\n', b'"b"}', "bad_output"),
            (b'{"x":1,"y":"a"}\n', b"", "wrong_row_count"),
        ):
            with self.subTest(new=new):
                self.assert_common(
                    lambda run, old=old, new=new: run_with(run, stdout=run.stdout.replace(old, new)), [kind]
                )
        self.assert_common(
            lambda run: run_with(run, stdout=b"".join(reversed(run.stdout.splitlines(True)))), ["wrong_order"]
        )
        self.assert_common(
            lambda run: run_with(run, stdout=run.stdout + b'{"x":9,"y":"a"}\n'), ["extra_rows"]
        )

    def test_rows_and_error_can_both_be_wrong(self):
        self.assert_common(
            lambda run: failing(run_with(run, stdout=b""), "json:a:1"), ["lost_rows", "wrong_error"]
        )

    def test_exit_code_and_error_have_to_agree(self):
        self.assert_common(lambda run: run_with(run, exit=0), ["exit_and_error_differ"])
        self.assert_common(lambda run: run_with(run, stderr=b""), ["exit_and_error_differ"])

    def test_a_message_that_is_not_known_or_marks_another_place(self):
        for old, new in (
            (b"Type Mismatch", b"Mismatch"),
            (b"| " + b" " * 41 + b"^", b"| ^"),
            (b"= hint", b"error: x"),
        ):
            self.assert_common(
                lambda run, old=old, new=new: run_with(run, stderr=run.stderr.replace(old, new)),
                ["wrong_error"],
            )

    def test_only_paths_and_thread_numbers_may_differ(self):
        def shown(stderr, **more):
            return fuzz.shown(Run(1, b"", stderr, **more))

        one, other = stderr_of("json:a:3", ""), stderr_of("json:a:3", "", "row")
        self.assertNotEqual(one, other)
        self.assertEqual(shown(one), shown(other))
        self.assertNotEqual(shown(one), shown(stderr_of("json:b:3", "")))
        self.assertNotEqual(shown(one), shown(stderr_of("json:a:4", "")))
        self.assertEqual(
            shown(b"thread 'main' (12) panicked at x"), shown(b"thread 'main' (7) panicked at x")
        )
        self.assertNotEqual(
            shown(b"thread 'main' (12) panicked at x"), shown(b"thread 'main' (7) panicked at y")
        )

    def test_a_program_that_does_not_end_as_it_should(self):
        for change, kind in (
            (dict(exit=None, problem="timeout"), "timeout"),
            (dict(exit=None, problem="not_run"), "not_run"),
            (dict(exit=101, stderr=b"thread 'main' panicked at src/x.rs:1"), "panic"),
            (dict(exit=1, stderr=b"thread 'worker' (3) panicked at src/x.rs:1"), "panic"),
            (dict(exit=-11), "crash"),
            (dict(exit=2, stderr=b"error: unexpected argument"), "tool_error"),
        ):
            with self.subTest(kind=kind):
                found = self.outcome(
                    lambda task, mode, mask, run, change=change: (
                        run_with(run, **change) if mask == "111" else run
                    )
                )
                self.assertEqual({f.kinds for f in found.failures}, {(kind,)})
                self.assertEqual({f.mask for f in found.failures}, {"111"})
                self.assertEqual(found.classes, (kind, "rule_difference"))

    def test_one_rule_is_wrong(self):
        for at, rule in enumerate(RULES):
            found = self.outcome(
                lambda task, mode, mask, run, at=at: run_with(run, stdout=b"") if mask[at] == "1" else run,
                masks=MASKS,
            )
            self.assertEqual((found.classes, found.blamed), (("rule_difference",), (rule,)))
            self.assertEqual({f.mask for f in found.failures}, {mask for mask in MASKS if mask[at] == "1"})

    def test_one_reader_is_wrong(self):
        found = self.outcome(
            lambda task, mode, mask, run: run_with(run, stdout=b"") if mode == "row" else run
        )
        self.assertEqual((found.classes, found.blamed), (("mode_difference",), ()))

    def test_the_official_program_differs_from_mask_111(self):
        def fault(change):
            found = self.outcome(lambda t, mode, mask, run: change(run) if mask == CLI else run, cli=True)
            return found.classes, found.failed

        self.assertEqual(fault(lambda run: run), ((), False))
        for change in (dict(stderr=b""), dict(stdout=b""), dict(exit=0)):
            found = fault(lambda run, change=change: run_with(run, **change))
            self.assertEqual(found, (("cli_difference",), True))
        self.assertEqual(
            fault(lambda run: run_with(run, trace={"plan": ["Map"]})), (("cli_difference",), True)
        )

    # What the rules did.

    def plan_kinds(self, change, masks=("000", "111")):
        def fault(task, mode, mask, run):
            return run_with(run, trace=change(mask, json.loads(json.dumps(run.trace))))

        found = self.outcome(fault, masks=masks)
        self.assertEqual(found.classes, ("plan",) if found.failures else ())
        self.assertEqual(found.failed, bool(found.failures))
        return {(failure.mask, kind) for failure in found.failures for kind in failure.kinds}

    def test_the_mask_is_ignored(self):
        everything = {rule: "rewrote" for rule in RULES}
        nothing = {rule: "off" for rule in RULES}
        self.assertEqual(
            self.plan_kinds(lambda mask, trace: trace_of(mask, everything)),
            {("000", f"mask_ignored:{rule}") for rule in RULES}
            | {("111", f"plan_unchanged:{rule}") for rule in RULES},
        )
        self.assertEqual(
            self.plan_kinds(lambda mask, trace: trace_of(mask, nothing)),
            {("111", f"mask_ignored:{rule}") for rule in RULES},
        )
        self.assertEqual(
            self.plan_kinds(lambda mask, trace: {**trace, "mask": "111"}), {("000", "mask_ignored")}
        )

    def test_the_mask_is_ignored_and_the_trace_denies_it(self):
        plan = plan_of({rule: "rewrote" for rule in RULES})
        self.assertEqual(
            self.plan_kinds(lambda mask, trace: {**trace, "plan": plan}),
            {("111", f"plan_unchanged:{rule}") for rule in RULES},
        )
        moved = plan_of({"limit": "off", "having": "off", "filters": "rewrote"})
        self.assertEqual(
            self.plan_kinds(lambda mask, trace: {**trace, "plan": moved} if mask == "100" else trace, MASKS),
            {("100", "mask_ignored:filters"), ("100", "plan_unchanged:limit")},
        )

    def test_a_rule_does_too_little_or_too_much(self):
        for done, wanted, kinds in (
            ("refused", "rewrote", {("111", "not_rewritten:filters")}),
            ("rewrote", "refused", {("111", "rewritten:filters")}),
            ("idle", "refused", {("111", "other_place:filters")}),
        ):
            rules = {"limit": "idle", "having": "idle", "filters": wanted}
            held = task(masks=("000", "111"))
            held = replace(held, rules={**held.rules, "111": rules})

            def fault(task, mode, mask, run, done=done, rules=rules):
                return (
                    run_with(run, trace=trace_of(mask, {**rules, "filters": done})) if mask == "111" else run
                )

            found = self.outcome(fault, held)
            self.assertEqual({(f.mask, kind) for f in found.failures for kind in f.kinds}, kinds)
            self.assertEqual(found.classes, ("plan",))

    def test_a_run_without_a_trace(self):
        found = self.outcome(lambda task, mode, mask, run: run_with(run, trace=None))
        self.assertEqual({f.kinds for f in found.failures}, {("no_trace",)})
        self.assertTrue(found.failed)

    # The known defect.

    def test_the_first_of_two_casts_is_reported(self):
        found = self.outcome(lambda task, mode, mask, run: failing(run, "cast:8"), cli=True)
        self.assertEqual({f.kinds for f in found.failures}, {(FIRST_ALIKE,)})
        self.assertEqual((found.classes, found.known, found.failed), (("known_defect",), True, False))

    def test_the_known_defect_hides_nothing(self):
        for fault in (
            lambda task, mode, mask, run: failing(run_with(run, stdout=b""), "cast:8"),  # rows are lost too
            lambda task, mode, mask, run: failing(run, "cast:8") if mask == "111" else run,  # one rule only
            lambda task, mode, mask, run: failing(run, "cast:8") if mode == "row" else run,  # one reader only
            lambda task, mode, mask, run: failing(run, "cast:9"),  # neither of them
            lambda task, mode, mask, run: failing(run, "overflow:8"),
            lambda task, mode, mask, run: run_with(failing(run, "cast:8"), trace=None),
        ):
            found = self.outcome(fault)
            self.assertEqual((found.known, found.failed), (False, True), found)


def run_with(run, **changes) -> Run:
    return replace(run, **changes)


def failing(run, error) -> Run:
    sql = task().sql
    return replace(run, exit=1, stderr=stderr_of(error, sql))


class Places(unittest.TestCase):
    def test_the_parts_of_a_plan_that_a_rule_changes(self):
        plan = [
            "Limit(3)",
            "└─ Union",
            "   ├─ Limit(3)",
            "   │  └─ Map([k AS x])",
            "   │     └─ Filter((count(*) > 1 AND k = 1))",
            "   │        └─ GroupBy([k])",
            "   │           └─ HashJoin Inner",
            "   │              ├─ Filter(a.k = 1)",
            "   │              │  └─ DataSource(a)",
            "   │              └─ DataSource(b)",
            "   └─ Filter(b.k = 2)",
            "      └─ DataSource(b)",
        ]
        self.assertEqual(
            fuzz.places(plan),
            {"limit": ("Limit(3)",), "having": ("Filtercount*>1ANDk=1",), "filters": ("Filtera.k=1",)},
        )


# --- Programs ------------------------------------------------------------------------------------


class Programs(unittest.TestCase):
    """The runner as a process: what it is given, and what becomes of one that hangs."""

    def setUp(self):
        held = tempfile.TemporaryDirectory()
        self.addCleanup(held.cleanup)
        self.directory = Path(held.name)

    def program(self, body) -> Path:
        path = self.directory / "program"
        path.write_text(f"#!{sys.executable}\nimport json, os, sys, time\n{body}\n")
        path.chmod(path.stat().st_mode | stat.S_IXUSR)
        return path

    def runs(self, body, timeout=20.0, cli=False, modes=fuzz.MODES):
        path = self.program(body)
        execute = fuzz.Runner(path, path if cli else None, self.directory, timeout)
        with execute.pool:
            return execute(replace(task(), tables={"a": b"A\n", "b": b"B\n"}), modes, ("000", "111"))

    def test_each_mode_reads_the_same_bytes_with_its_mask(self):
        body = """
tables = [part.split("=", 1) for part in sys.argv if ":jsonl=" in part]
held = {name[0]: sys.stdin.read() if path == "stdin" else open(path).read() for name, path in tables}
if "--trace" in sys.argv:
    open(sys.argv[sys.argv.index("--trace") + 1], "w").write(json.dumps({"mask": sys.argv[2]}))
print(json.dumps([held, tables[0][1], {k: v for k, v in os.environ.items() if k.startswith("LOGQ_")}, sys.argv[-2:]]))
"""
        with mock.patch.dict("os.environ", {"LOGQ_THREADS": "7", "LOGQ_STDIN_ROW_READER": "0"}):
            runs = self.runs(body, cli=True)
        self.assertEqual(len(runs), 6)
        for (mode, mask), run in runs.items():
            held, path, env, last = json.loads(run.stdout)
            self.assertEqual(held, {"a": "A\n", "b": "B\n"})
            self.assertEqual(path, "stdin" if mode == "row" else "a.jsonl")
            self.assertEqual(env, {"LOGQ_STDIN_ROW_READER": "1"} if mode == "row" else {})
            self.assertEqual(last, ["--", task().sql])
            if mask != CLI:
                self.assertEqual(run.trace, {"mask": mask})

    def test_a_program_that_hangs_is_stopped_and_its_output_kept(self):
        run = self.runs("print('x', flush=True); time.sleep(30)", timeout=1.0, modes=("file",))["file", "000"]
        self.assertEqual((run.problem, run.exit, run.stdout), ("timeout", None, b"x\n"))

    def test_a_trace_of_an_earlier_case_is_not_taken_for_a_new_one(self):
        (self.directory / "file-000.json").write_text('{"mask": "000"}')
        self.assertIsNone(self.runs("pass")["file", "000"].trace)


# --- The whole tool --------------------------------------------------------------------------------


class Tool(unittest.TestCase):
    def setUp(self):
        held = tempfile.TemporaryDirectory()
        self.addCleanup(held.cleanup)
        self.out = Path(held.name) / "out"

    def main(self, *arguments, fault=None):
        """Exit code and output of the tool, with an engine in the place of the runner."""
        engine = Engine(fault or (lambda task, mode, mask, run: run))
        engine.pool = contextlib.nullcontext()
        printed = io.StringIO()
        with mock.patch.object(fuzz, "Runner", lambda *_: engine), contextlib.redirect_stdout(printed):
            code = fuzz.main(["--runner", sys.executable, *map(str, arguments)])
        return code, printed.getvalue()

    def held(self, name):
        return json.loads((self.out / name).read_text(encoding="utf-8"))

    def test_a_right_engine_passes(self):
        code, printed = self.main("--cases", 100, "--out", self.out)
        self.assertEqual(code, 0, printed)
        summary = self.held("summary.json")
        self.assertEqual((summary["cases"], summary["executions"]), (100, 400))
        self.assertEqual((summary["failed"], summary["not_covered"], summary["known_defect"]), ([], [], []))
        self.assertGreater(len(summary["having_then_join"]), 0)
        self.assertEqual([path.name for path in self.out.iterdir()], ["summary.json"])

    def test_a_missing_scenario_or_an_unseen_rule_fails(self):
        code, printed = self.main("--cases", 12)
        self.assertEqual(code, 1)
        self.assertIn("no case of: read", printed)
        self.assertNotIn("FAIL ", printed)
        with mock.patch.object(model, "expected_rules", idle_rules):
            code, printed = self.main("--cases", 13)
        self.assertEqual(code, 1)
        self.assertIn("not covered: limit never rewrote, limit never refused", printed)
        self.assertEqual(self.main("--cases", 26, "--scenarios", "join")[0], 0)
        code, printed = self.main("--cases", 2, "--scenarios", "read")
        self.assertEqual(code, 1)
        self.assertIn("no case of: read", printed)

    def test_a_trace_without_events_fails_and_counts_for_no_rule(self):
        for trace in (None, {}, {"events": [{"rule": "limit"}]}):
            code, printed = self.main(
                "--cases", 13, fault=lambda task, mode, mask, run, trace=trace: run_with(run, trace=trace)
            )
            self.assertEqual(code, 1)
            self.assertIn("no_trace=13", printed)
            self.assertIn("limit never rewrote", printed)

    def test_a_scenario_that_cannot_be_generated_fails(self):
        with mock.patch.object(model, "MAX_DRAWS", 0):
            code, printed = self.main("--index", 0)
        self.assertEqual(code, 1)
        self.assertIn("NOT GENERATED", printed)

    def test_a_defect_is_saved_replayed_and_reduced(self):
        code, printed = self.main("--cases", 13, "--out", self.out, "--shrink", fault=eager_filters)
        self.assertEqual(code, 1)
        first, small = self.held("first.json"), self.held("first.min.json")
        self.assertEqual((first["classes"], first["blamed"]), (["rule_difference"], ["filters"]))
        self.assertEqual(first["masks"], ["000", "100", "110", "111"])
        self.assertEqual(self.held(small["reduction"]["original"]), first)
        self.assertEqual(small["failures"], first["failures"])
        self.assertEqual(small["expected"]["error"].split(":")[0], first["expected"]["error"].split(":")[0])
        self.assertLess(
            small["reduction"]["after"]["input_bytes"], small["reduction"]["before"]["input_bytes"]
        )
        self.assertTrue(small["reduction"]["complete"])
        for name in ("first.json", "first.min.json"):
            code, printed = self.main("--replay", self.out / name, fault=eager_filters)
            self.assertEqual((code, printed.splitlines()[-1]), (1, "fails as recorded"))
            code, printed = self.main("--replay", self.out / name)
            self.assertEqual((code, printed.splitlines()[-1]), (0, "passes now"))
            code, printed = self.main(
                "--replay", self.out / name, fault=lambda task, mode, mask, run: run_with(run, stdout=b"no")
            )
            self.assertEqual((code, printed.splitlines()[-1]), (1, "fails in another way than recorded"))

    def test_an_artifact_holds_what_a_reader_needs(self):
        self.main(
            "--index", 0, "--out", self.out, fault=lambda task, mode, mask, run: run_with(run, stdout=b"")
        )
        held, case = self.held("first.json"), model.generate(42, 0)
        self.assertEqual((held["seed"], held["index"], held["scenario"]), (42, 0, "join"))
        self.assertEqual(held["sql"], case.sql)
        self.assertEqual({t: base64.b64decode(held["tables"][t]["base64"]) for t in "ab"}, case.tables)
        self.assertEqual(held["expected"]["stdout"].encode(), case.answer.stdout)
        self.assertEqual(len(held["runs"]), 4)
        self.assertRegex(held["runner_sha256"], "^[0-9a-f]{64}$")
        for name in ("version", "commit", "changed", "modes", "masks", "plan_differences", "classes"):
            self.assertIn(name, held)

    def test_the_known_defect_is_counted_and_with_strict_it_fails(self):
        def fault(task, mode, mask, run):
            kind, _, at = task.answer.error.partition(":")
            first = task.sql.find("cast(") + 1
            if kind != "cast" or int(at) == first:
                return run
            return replace(run, stderr=stderr_of(f"cast:{first}", task.sql, mode))

        code, printed = self.main("--out", self.out, fault=fault)
        self.assertEqual(code, 0, printed)
        self.assertGreater(len(self.held("summary.json")["known_defect"]), 0)
        self.assertEqual(self.held("known.json")["classes"], ["known_defect"])
        self.assertIn("KNOWN DEFECT", printed)
        known = self.out / "known.json"
        self.assertIn("but for the known defect", self.main("--replay", known, fault=fault)[1])
        self.assertEqual(self.main("--replay", known, "--strict", fault=fault)[0], 1)
        self.assertTrue(self.main("--replay", known, "--strict")[1].endswith("passes now\n"))
        self.assertEqual(self.main("--strict", fault=fault)[0], 1)

    def test_files_of_others_are_left_alone(self):
        self.out.mkdir()
        (self.out / "first.json").write_text('{"format": "mine"}')
        with self.assertRaises(SystemExit) as stopped, contextlib.redirect_stderr(io.StringIO()):
            self.main("--out", self.out)
        self.assertEqual(stopped.exception.code, 2)
        self.assertEqual((self.out / "first.json").read_text(), '{"format": "mine"}')

    def test_wrong_arguments(self):
        for arguments in (
            ("--masks", "111"),
            ("--masks", "000,222"),
            ("--masks", "000,000"),
            ("--modes", "file,csv"),
            ("--modes", ""),
            ("--scenarios", "join,unknown"),
            ("--cases", 0),
            ("--index", -1),
            ("--index", 1, "--cases", 5),
            ("--index", 1, "--scenarios", "join"),
            ("--shrink",),
            ("--timeout", 0),
            ("--jobs", 0),
            ("--cli", "/does/not/exist"),
            ("--cli", sys.executable, "--masks", "000,001"),
            ("--replay", "/does/not/exist"),
            ("--replay", FIXTURES / "filters_pass_errors.json", "--seed", 1),
        ):
            with self.subTest(arguments=arguments), self.assertRaises(SystemExit) as stopped:
                with contextlib.redirect_stderr(io.StringIO()):
                    self.main(*arguments)
            self.assertEqual(stopped.exception.code, 2)

    def test_a_replay_takes_no_command_from_its_file(self):
        held = json.loads((FIXTURES / "filters_pass_errors.json").read_text(encoding="utf-8"))
        self.out.mkdir()
        path = self.out / "case.json"
        path.write_text(
            json.dumps({**held, "runner": "/bin/rm", "argv": ["x"], "env": {"A": "1"}, "timeout": 0})
        )
        self.assertEqual(self.main("--replay", path)[0], 0)
        for change in (
            {"format": "x"},
            {"version": 2},
            {"sql": ["rm"]},
            {"sql": "select\n1"},
            {"tables": {"a": {"base64": ""}}},
            {"tables": {"a": {"base64": "?"}, "b": {"base64": ""}}},
            {"tables": {"a": {"path": "/etc/passwd"}, "b": {"base64": ""}}},
            {"modes": ["file", "--explain"]},
            {"modes": []},
            {"masks": ["111"]},
            {"masks": ["000", "--trace"]},
            {"expected": {"exit": 0}},
            {"expected": {**held["expected"], "exit": 3}},
            {"expected": {**held["expected"], "rules": {}}},
            {"failures": None},
        ):
            path.write_text(json.dumps({**held, **change}))
            with self.subTest(change=change), self.assertRaises(ValueError):
                fuzz.load_artifact(path)


def idle_rules(query, mask):
    return {rule: "idle" if on == "1" else "off" for rule, on in zip(RULES, mask)}


def eager_filters(task, mode, mask, run):
    """The rule for joins loses the errors of a query that has a join and a second condition."""
    if (
        mask[2] == "1"
        and re.search(r"from a(, b| cross join b).* and ", task.sql)
        and "cast:" in task.answer.error
    ):
        return replace(run, exit=0, stderr=b"")
    return run


class Shrinking(unittest.TestCase):
    def reduce(self, case, fails, attempts=2000):
        """The smallest case for which `fails` holds, and all that were run."""
        tried = []

        def signature_of(candidate):
            tried.append(candidate)
            return fails(candidate)

        return shrink(case, True, signature_of, attempts), tried

    def test_every_step_is_a_smaller_case_of_the_same_scenario(self):
        for index in range(26):
            case = model.generate(42, index)
            found, tried = self.reduce(case, lambda _: True)
            self.assertEqual(found.case.scenario, case.scenario)
            self.assertEqual((found.accepted, found.complete), (len(tried), True))
            sizes = [size(held) for held in (case, *tried)]
            self.assertEqual(sizes, sorted(set(sizes), reverse=True), case.scenario)
            again = model.make_case(1, 1, case.scenario, found.case.query, found.case.data)
            self.assertEqual(again.answer, found.case.answer)

    def test_the_smallest_query_that_still_fails(self):
        case = next(
            c for c in (model.generate(42, i) for i in range(4, 100, 13)) if "cast:" in c.answer.error
        )
        found, _ = self.reduce(case, lambda held: held.answer.error.startswith("cast:"))
        self.assertLess(len(found.case.sql), 100, found.case.sql)
        self.assertLessEqual(sum(map(len, found.case.data.values())), 3)
        self.assertEqual(found.case.sql[int(found.case.answer.error[5:]) - 1 :][:5], "cast(")

    def test_a_case_that_fails_in_another_way_is_not_taken(self):
        case = model.generate(42, 2)
        found, tried = self.reduce(case, lambda held: False)
        self.assertEqual((found.case, found.accepted), (case, 0))
        self.assertGreater(len(tried), 5)

    def test_the_number_of_runs_is_bounded(self):
        found, tried = self.reduce(model.generate(42, 2), lambda _: False, 3)
        self.assertEqual((len(tried), found.attempts, found.complete), (3, 3, False))


class Defects(unittest.TestCase):
    def test_every_defect_still_fits_the_source(self):
        """Without a build. optimizer_error_mutants.py builds them and checks that they are found."""
        files = {change[0] for mutant in mutants.MUTANTS.values() for change in mutant.changes}
        for file in sorted(files):
            text = (mutants.ROOT / file).read_text(encoding="utf-8")
            self.assertNotEqual(mutants.mutated(file, text), text)
            self.assertNotIn("crate::mutant", text)
        for name in mutants.MUTANTS:
            changed = " ".join(change[2] for mutant in mutants.MUTANTS.values() for change in mutant.changes)
            self.assertIn(f'crate::mutant("{name}")', changed)

    def test_the_kept_cases_can_be_read_and_pass_on_a_right_engine(self):
        paths = sorted(FIXTURES.glob("*.json"))
        self.assertGreaterEqual(len(paths), 3)
        for path in paths:
            held, modes, masks, saved = fuzz.load_artifact(path)
            self.assertTrue(saved["outcome"].failures)
            self.assertFalse(fuzz.evaluate(held, modes, masks, Engine()).failed)
            for failure in saved["outcome"].failures:
                self.assertIsInstance(failure, Failure)


if __name__ == "__main__":
    unittest.main()
