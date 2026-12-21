"""The fuzzer has to see every way in which two equivalent queries can go wrong.

Answers are checked against literals worked out by hand, and engines with known faults stand in for
logq: the one that lost aliases until d049ee7, engines that are wrong alike on both sides, and
programs that print, hang or crash as the test says. No logq binary is needed.
"""

import contextlib
import io
import json
import os
import stat
import sys
import tempfile
import unittest
from collections import Counter
from dataclasses import replace
from pathlib import Path
from unittest import mock

import metamorphic_fuzz as fuzz
import metamorphic_model as model
from metamorphic_model import (
    AddAlias,
    Aggregate,
    Arith,
    Const,
    Field,
    Item,
    Key,
    Name,
    PermuteItems,
    PermuteKeys,
    QualifyPaths,
    Query,
    RenameTable,
    Term,
)
from metamorphic_shrink import shrink

ID, OP = ("id",), ("o", "p")
ROWS = (
    {"id": 2, "o": {"p": 5}, "v": 1, "p": 90},
    {"id": 1, "o": {"p": 9}, "v": 4, "p": 91},
    {"id": 2, "o": {"p": 7}, "v": 6, "p": 92},
    {"id": 2, "o": {"p": 5}, "v": 3, "p": 93},
)


def plus(expr, value=1):
    return Arith("+", expr, Const(value))


def query(items, keys=(ID, OP), order=(ID, OP), **more):
    """Items as (expression, alias); keys and order as paths or as nodes."""
    return Query(
        items=tuple(Item(expr, alias) for expr, alias in items),
        keys=tuple(k if isinstance(k, Key) else Key(Field(k, 0)) for k in keys),
        order=tuple(t if isinstance(t, Term) else Term(Field(t, 0)) for t in order),
        **more,
    )


def columns(found, *names):
    return [tuple(row[name] for name in names) for row in found]


# `p` is an alias of `id` here, and the last name of the other key.
CLASH = query([(Field(ID, 1), "a"), (Field(ID, 2), "p"), (plus(Name("p")), "r")])
EXPLICIT = replace(CLASH, keys=(Key(Field(ID, 3)), Key(Field(OP, 4), "p")))


class AnswerTest(unittest.TestCase):
    """Names and answers, against what a reader of the rules works out."""

    def test_sql_is_rendered_from_the_nodes(self):
        found = query(
            [
                (Field(ID, 1, qualified=True), "a"),
                (Arith("*", plus(Name("a")), Const(2)), "r"),
                (Aggregate("count"), "n"),
                (Aggregate("sum", Field(("v",), 2)), "s"),
            ],
            keys=(Key(Field(ID, 3)), Key(Field(OP, 4, qualified=True), "k")),
            order=(Term(Name("a"), descending=True), Term(Field(OP, 5))),
            table_alias="t",
        )
        self.assertEqual(
            model.render(found),
            "select t.id as a, (a + 1) * 2 as r, count(*) as n, sum(v) as s from it as t "
            "group by id, t.o.p as k order by a desc, o.p",
        )

    def test_an_alias_comes_before_the_last_name_of_a_path(self):
        found = model.answer(CLASH, ROWS)
        self.assertEqual(columns(found, "a", "p", "r"), [(1, 1, 2), (2, 2, 3), (2, 2, 3)])
        self.assertEqual(list(found[0]), ["a", "p", "r"])

    def test_a_name_that_group_by_gives_comes_before_an_alias(self):
        found = model.answer(EXPLICIT, ROWS)
        self.assertEqual(columns(found, "a", "p", "r"), [(1, 1, 10), (2, 2, 6), (2, 2, 8)])

    def test_the_last_name_of_a_path_is_a_name_of_its_key(self):
        found = query([(Field(ID, 1), "a"), (plus(Name("p")), "r")])
        self.assertEqual(columns(model.answer(found, ROWS), "r"), [(10,), (6,), (8,)])

    def test_order_by_reads_the_output_column_first(self):
        by_p = replace(CLASH, order=(Term(Name("p"), True), Term(Field(OP, 3), True)))
        self.assertEqual(columns(model.answer(by_p, ROWS), "a"), [(2,), (2,), (1,)])
        no_alias = query([(Aggregate("count"), "n")], order=(Term(Name("p")), Term(Field(ID, 1))))
        self.assertEqual(columns(model.answer(no_alias, ROWS), "n"), [(2,), (1,), (1,)])

    def test_aggregates_read_the_rows_of_a_group(self):
        value = Field(("v",), 9)
        found = query(
            [(Aggregate(f, value), f[0:2]) for f in ("sum", "min", "max")] + [(Aggregate("count"), "n")]
        )
        self.assertEqual(
            columns(model.answer(found, ROWS), "su", "mi", "ma", "n"),
            [(4, 4, 4, 1), (4, 1, 3, 2), (6, 6, 6, 1)],
        )

    def test_a_name_without_one_meaning_is_invalid(self):
        for items, keys in (
            ([(plus(Name("nothing")), "r")], (ID, OP)),
            # An alias of an alias, or of an expression, is no name for another item.
            ([(Field(ID, 1), "a"), (Name("a"), "b"), (plus(Name("b")), "r")], (ID,)),
            ([(plus(Field(ID, 1)), "a"), (plus(Name("a")), "r")], (ID,)),
            # Two paths that end in p.
            ([(plus(Name("p")), "r")], (OP, ("u", "p"))),
            # The alias would hide a column of the input that the query reads.
            ([(Field(OP, 1), "id")], (ID, OP)),
            ([(Field(ID, 1), "a"), (Field(ID, 2), "a")], (ID,)),
        ):
            with self.assertRaises(model.Invalid, msg=(items, keys)):
                model.answer(query(items, keys, order=keys), ROWS)

    def test_order_by_has_to_leave_no_ties(self):
        with self.assertRaises(model.Invalid):
            model.answer(replace(CLASH, order=(Term(Field(ID, 3)),)), ROWS)


class RelationTest(unittest.TestCase):
    def case(self, scenario, base, change, rows=ROWS):
        return model.make_case(1, 0, scenario, base, change, rows)

    def test_each_relation_changes_its_own_nodes_only(self):
        one = query([(Field(ID, 1), "a"), (plus(Name("a")), "r")], keys=(ID,), order=(ID,))
        named = query(
            [(Field(ID, 1, True), "a"), (Field(OP, 2), "b")],
            order=(Term(Name("a")), Term(Field(OP, 3, True))),
        )
        named = replace(named, table_alias="t")
        for scenario, base, change, before, after in (
            (
                "permute",
                CLASH,
                PermuteItems(("r", "p", "a")),
                "select id as a, id as p, p + 1 as r from it group by id, o.p order by id, o.p",
                "select p + 1 as r, id as p, id as a from it group by id, o.p order by id, o.p",
            ),
            (
                "explicit",
                EXPLICIT,
                PermuteItems(("p", "a", "r")),
                "select id as a, id as p, p + 1 as r from it group by id, o.p as p order by id, o.p",
                "select id as p, id as a, p + 1 as r from it group by id, o.p as p order by id, o.p",
            ),
            (
                "duplicate",
                one,
                AddAlias("z", Field(ID, 9), ("a", "r")),
                "select id as a, a + 1 as r from it group by id order by id",
                "select id as z, id as a, a + 1 as r from it group by id order by id",
            ),
            (
                "qualified",
                replace(one, keys=(Key(Field(ID, 3, True)),)),
                AddAlias("z", Field(ID, 9), ("r",)),
                "select id as a, a + 1 as r from it group by it.id order by id",
                "select id as a, id as z, a + 1 as r from it group by it.id order by id",
            ),
            (
                "rename",
                named,
                RenameTable("u"),
                "select t.id as a, o.p as b from it as t group by id, o.p order by a, t.o.p",
                "select u.id as a, o.p as b from it as u group by id, o.p order by a, u.o.p",
            ),
            (
                "path",
                named,
                QualifyPaths(frozenset([2])),
                "select t.id as a, o.p as b from it as t group by id, o.p order by a, t.o.p",
                "select t.id as a, t.o.p as b from it as t group by id, o.p order by a, t.o.p",
            ),
            (
                "keys",
                named,
                PermuteKeys((OP, ID)),
                "select t.id as a, o.p as b from it as t group by id, o.p order by a, t.o.p",
                "select t.id as a, o.p as b from it as t group by o.p, id order by a, t.o.p",
            ),
        ):
            with self.subTest(scenario):
                found = self.case(scenario, base, change)
                self.assertEqual((found.sql("base"), found.sql("variant")), (before, after))
                self.assertEqual(found.relation, model.SCENARIOS[scenario])
                self.assertTrue(found.precondition)

    def test_a_new_alias_has_the_values_of_its_key(self):
        one = query([(Field(ID, 1), "a"), (plus(Name("a")), "r")], keys=(ID,), order=(ID,))
        found = self.case("duplicate", one, AddAlias("z", Field(ID, 9), ("a",)))
        self.assertEqual(found.added, (("z", "a"),))
        self.assertEqual(found.column_map, (("a", "a"), ("r", "r")))
        self.assertEqual(found.expected("variant"), [{"z": 1, "a": 1, "r": 2}, {"z": 2, "a": 2, "r": 3}])

    def test_a_transformation_that_changes_a_meaning_is_refused(self):
        # `p` reads o.p until an item gives it to id.
        implied = query([(Field(ID, 1), "a"), (plus(Name("a")), "r"), (plus(Name("p")), "s")])
        named = replace(query([(Field(ID, 1, True), "a")], keys=(ID,), order=(ID,)), table_alias="t")
        for scenario, base, change in (
            ("duplicate", implied, AddAlias("p", Field(ID, 9), ("a",))),
            ("duplicate", implied, AddAlias("a", Field(ID, 9), ("a",))),
            ("duplicate", implied, AddAlias("id", Field(OP, 9), ("a",))),
            ("permute", CLASH, PermuteItems(("a", "p", "r"))),
            # The first alias of the key stays the first: this is not the scenario.
            ("permute", CLASH, PermuteItems(("a", "r", "p"))),
            ("rename", named, RenameTable("t")),
            ("rename", named, RenameTable("id")),
            ("rename", named, RenameTable("a")),
            ("path", CLASH, QualifyPaths(frozenset())),
            ("keys", CLASH, PermuteKeys((ID, OP))),
        ):
            with self.subTest(scenario=scenario, change=change):
                with self.assertRaises(model.Invalid):
                    self.case(scenario, base, change)

    def test_the_two_ends_of_a_clash_have_to_differ(self):
        rows = ({"id": 1, "o": {"p": 1}},)
        with self.assertRaises(model.Invalid):
            self.case("permute", CLASH, PermuteItems(("p", "a", "r")), rows)


class StructureTest(unittest.TestCase):
    def test_spelling_and_constants_do_not_count_and_clashes_do(self):
        def shape(alias, name, value, leaf="p"):
            found = query(
                [(Field(ID, 1), "a"), (Field(ID, 2), alias), (plus(Name(name), value), "r")],
                keys=(ID, ("o", leaf)),
                order=(ID, ("o", leaf)),
            )
            return model.structure(found, found)

        self.assertEqual(shape("p", "p", 1), shape("q", "q", 7, leaf="q"))
        self.assertNotEqual(shape("p", "p", 1), shape("z", "z", 1))
        self.assertNotEqual(shape("p", "p", 1), shape("p", "a", 1))


class GeneratorTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cases = [model.generate(42, index) for index in range(100)]

    def test_a_case_depends_on_its_seed_and_index_only(self):
        self.assertEqual(self.cases[17], model.generate(42, 17))
        self.assertEqual(self.cases[3], model.generate(42, 3))
        self.assertNotEqual(self.cases[17], model.generate(43, 17))

    def test_scenarios_take_turns_and_differ_in_structure(self):
        counts = Counter(case.scenario for case in self.cases)
        self.assertEqual(set(counts), set(model.SCENARIOS))
        self.assertLessEqual(max(counts.values()) - min(counts.values()), 1)
        self.assertEqual(len(set(model.SCENARIOS.values())), 5)
        for scenario in model.SCENARIOS:
            shapes = {c.structure for c in self.cases if c.scenario == scenario}
            self.assertGreaterEqual(len(shapes), 2, scenario)

    def test_structures_vary_in_every_way_that_is_drawn(self):
        seen = Counter(feature for case in self.cases for feature in model.features(case))
        for feature in (
            *("keys=1", "keys=2", "keys=3", "aliases=1", "aliases=2", "aliases=3"),
            *("reads alias", "reads implied name", "reads GROUP BY name", "reads path"),
            *("qualified path", "GROUP BY ... AS", "key not returned", "aggregate", "descending"),
            *("input field named like an alias", "alias named like another key's path"),
        ):
            self.assertGreaterEqual(seen[feature], 5, feature)
        counted = {feature for feature in seen if feature.startswith(("keys=", "aliases="))}
        self.assertEqual(len(counted), 6, counted)

    def test_data_show_a_lost_key_and_a_lost_duplicate(self):
        for case in self.cases:
            self.assertGreater(len(case.rows), len(case.expected("base")), case.index)
            if len(case.base.keys) > 1:
                fewer = {
                    tuple(model.value(row, k.field.path) for k in case.base.keys[1:]) for row in case.rows
                }
                first = {
                    tuple(model.value(row, k.field.path) for k in case.base.keys[:1]) for row in case.rows
                }
                self.assertLess(min(len(fewer), len(first)), len(case.expected("base")), case.index)
            for row in case.rows:
                keys = [model.value(row, key.field.path) for key in case.base.keys]
                self.assertEqual(len(keys), len(set(keys)), case.index)

    def test_both_sides_have_the_answer_that_the_relation_promises(self):
        for case in self.cases:
            base, variant = case.expected("base"), case.expected("variant")
            back = [{old: row[new] for old, new in case.column_map} for row in variant]
            self.assertEqual(back, base, case.index)
            self.assertNotEqual(case.sql("base"), case.sql("variant"))

    def test_redrawing_ends(self):
        with mock.patch.object(model, "make_case", side_effect=model.Invalid("never")) as made:
            with self.assertRaises(model.GenerationError):
                model.generate(42, 0)
        self.assertTrue(0 < made.call_count <= model.MAX_DRAWS)


def lines(rows):
    return "".join(json.dumps(row) + "\n" for row in rows)


def right(pair, side, mode):
    return fuzz.Run(0, lines(pair.expected[side]), "")


def first_alias_only(query_, name):
    """`aliased_key` as the planner had it before d049ee7: a key kept the alias of the first item that
    is the expression in GROUP BY. An item that returns the key by its GROUP BY name gave it none."""
    kept = {}
    for item in query_.items:
        if isinstance(item.expr, Field) and item.expr.path in query_.key_paths:
            kept.setdefault(item.expr.path, item.alias)
    return next((key for key, alias in kept.items() if alias == name), None)


def with_lost_aliases(case):
    """An engine for `case` with the historical fault. It also sorts by what the fault makes of a name."""

    def execute(_pair, side, _mode):
        try:
            with mock.patch.multiple(model, aliased_key=first_alias_only, check_order=lambda _query: None):
                return fuzz.Run(0, lines(model.answer(case.query(side), case.rows)), "")
        except model.Invalid:
            return fuzz.Run(1, "", "error: Group By statement mismatch\n  --> query:1:9")

    return execute


def fails(case, execute, modes=("file", "row")):
    return fuzz.evaluate(fuzz.pair_of(case), modes, execute)


class JudgeTest(unittest.TestCase):
    EXPECTED = [{"a": 1, "b": 2}, {"a": 1, "b": 2}, {"a": 3, "b": 4}]

    def judge(self, stdout, exit_code=0, stderr=""):
        return fuzz.judge(fuzz.Run(exit_code, stdout, stderr), self.EXPECTED).kind

    def test_the_answer_passes(self):
        self.assertEqual(self.judge(lines(self.EXPECTED)), "ok")

    def test_every_difference_has_a_name(self):
        one, two, three = self.EXPECTED
        for kind, stdout in (
            ("wrong_value", lines([one, two, {"a": 3, "b": 5}])),
            ("wrong_value", lines([one, two, {"a": 3, "b": None}])),
            ("wrong_type", lines([one, two, {"a": 3.0, "b": 4}])),
            ("wrong_type", lines([{"a": True, "b": 2}, two, three])),
            ("wrong_columns", lines([{"b": 2, "a": 1}, two, three])),
            ("wrong_columns", lines([one, two, {"a": 3}])),
            # One of two equal rows is lost: a set would not see it.
            ("wrong_row_count", lines([one, three])),
            ("wrong_row_count", ""),
            ("wrong_order", lines([three, one, two])),
            ("bad_output", '{"a":1,"b":2,"b":2}\n' + lines([two, three])),
            ("bad_output", "[]\n" + lines([two, three])),
            ("bad_output", "no json\n"),
            ("bad_output", lines(self.EXPECTED)[:-4]),
            ("bad_output", '{"a":NaN,"b":2}\n' + lines([two, three])),
        ):
            with self.subTest(kind=kind, stdout=stdout):
                self.assertEqual(self.judge(stdout), kind)

    def test_ways_to_end(self):
        good = lines(self.EXPECTED)
        self.assertEqual(self.judge(good, 1, "error: no"), "rejected")
        self.assertEqual(self.judge(good, 101, "thread 'main' panicked at src/a.rs:1"), "panic")
        self.assertEqual(self.judge(good, 0, "thread 'w' panicked at src/a.rs:1"), "panic")
        self.assertEqual(self.judge(good, -11), "crash")
        self.assertEqual(fuzz.judge(fuzz.Run(None, good, "", "timeout"), self.EXPECTED).kind, "timeout")
        self.assertEqual(fuzz.judge(fuzz.Run(None, "", "", "not_run"), self.EXPECTED).kind, "not_run")


class EvaluateTest(unittest.TestCase):
    CASE = model.make_case(1, 0, "permute", CLASH, PermuteItems(("p", "a", "r")), ROWS)

    def test_the_right_answers_pass(self):
        for index in range(28):
            self.assertFalse(fails(model.generate(7, index), right).failed)

    def test_two_sides_that_are_wrong_alike_fail(self):
        def alike(pair, side, mode):
            rows = [dict(row, r=row["r"] + 1) for row in pair.expected[side]]
            return fuzz.Run(0, lines(rows), "")

        found = fails(self.CASE, alike)
        self.assertTrue(found.failed)
        self.assertEqual(found.relations, {"file": "holds", "row": "holds"})
        self.assertEqual({f.kind for f in found.failures}, {"wrong_value"})
        self.assertEqual(len(found.failures), 4)

    def test_two_sides_that_are_rejected_alike_fail(self):
        found = fails(self.CASE, lambda *_: fuzz.Run(1, "", "error: no"))
        self.assertEqual([f.kind for f in found.failures], ["rejected"] * 4)
        self.assertEqual(found.relations, {"file": "not compared", "row": "not compared"})

    def test_a_side_that_is_wrong_alone_breaks_the_relation(self):
        def one_side(pair, side, mode):
            rows = pair.expected[side]
            if (side, mode) == ("variant", "row"):
                rows = [dict(row, r=row["r"] + 1) for row in rows]
            return fuzz.Run(0, lines(rows), "")

        found = fails(self.CASE, one_side)
        self.assertEqual(
            [(f.mode, f.side, f.kind) for f in found.failures], [("row", "variant", "wrong_value")]
        )
        self.assertEqual(found.relations, {"file": "holds", "row": "broken"})

    def test_a_new_alias_with_other_values_breaks_the_relation(self):
        one = query([(Field(ID, 1), "a"), (plus(Name("a")), "r")], keys=(ID,), order=(ID,))
        case = model.make_case(1, 0, "duplicate", one, AddAlias("z", Field(ID, 9), ("a",)), ROWS)

        def other(pair, side, mode):
            rows = [dict(row, z=0) if "z" in row else row for row in pair.expected[side]]
            return fuzz.Run(0, lines(rows), "")

        self.assertEqual(fails(case, other).relations, {"file": "broken", "row": "broken"})

    def test_the_order_of_modes_changes_no_verdict(self):
        engine = with_lost_aliases(self.CASE)
        one, other = fails(self.CASE, engine, ("file", "row")), fails(self.CASE, engine, ("row", "file"))
        self.assertEqual(one.signature, other.signature)

    def test_the_historical_fault_is_found_as_wrong_rows_and_as_a_rejection(self):
        kinds = Counter()
        for index in range(100):
            case = model.generate(42, index)
            for failure in fails(case, with_lost_aliases(case), ("file",)).failures:
                kinds[case.scenario, failure.kind] += 1
        self.assertTrue(kinds["permute", "wrong_value"], kinds)
        self.assertTrue(kinds["duplicate", "rejected"] and kinds["qualified", "rejected"], kinds)
        # The control reads names that GROUP BY gives, and no key ever lost one of these.
        self.assertFalse([kind for kind in kinds if kind[0] == "explicit"], kinds)


class ShrinkTest(unittest.TestCase):
    def reduce(self, scenario, kind, limit=300, spoil=None):
        """Reduce the first `scenario` of seed 42 that fails with `kind` under the historical fault."""
        for index in range(100):
            case = model.generate(42, index)
            if case.scenario != scenario:
                continue
            engine = with_lost_aliases(case)
            wanted = fails(case, engine)
            if {failure.kind for failure in wanted.failures} == {kind}:
                break
        else:
            self.fail(f"no {kind}")

        def evaluate(candidate):
            execute = with_lost_aliases(candidate)
            return fails(candidate, spoil(candidate, execute) if spoil else execute)

        return case, wanted, evaluate, shrink(case, wanted.signature, evaluate, limit)

    def test_a_wrong_value_gets_small_and_stays_one(self):
        case, wanted, evaluate, found = self.reduce("permute", "wrong_value")
        self.assertEqual(evaluate(found.case).signature, wanted.signature)
        self.assertEqual((found.case.scenario, found.case.relation), (case.scenario, case.relation))
        self.assertEqual(len(found.case.rows), 1)
        self.assertEqual(len(found.case.base.items), 3, found.case.sql("base"))
        self.assertEqual(len(found.case.base.keys), 2)
        self.assertLess(len(found.case.sql("base")), len(case.sql("base")))
        self.assertLessEqual(max(abs(n) for row in found.case.rows for n in model.numbers(row)), 2)
        # The answer is the one of the rows that are left.
        self.assertEqual(found.case.expected("base"), model.answer(found.case.base, found.case.rows))

    def test_a_rejection_gets_small_and_stays_one(self):
        _, wanted, evaluate, found = self.reduce("duplicate", "rejected")
        self.assertEqual(evaluate(found.case).signature, wanted.signature)
        # Both sides are refused, which takes two aliases and an item that reads the second.
        self.assertEqual(
            {(f.side, f.kind) for f in wanted.failures}, {("base", "rejected"), ("variant", "rejected")}
        )
        self.assertEqual(len(found.case.base.items), 3, found.case.sql("base"))
        self.assertEqual((len(found.case.base.keys), len(found.case.rows)), (1, 1))

    def test_attempts_are_limited(self):
        calls = []

        def count(candidate, execute):
            calls.append(candidate)
            return execute

        *_, found = self.reduce("permute", "wrong_value", limit=5, spoil=count)
        self.assertEqual((found.attempts, len(calls)), (5, 5))

    def test_a_candidate_that_fails_in_another_way_is_refused(self):
        for run in (
            fuzz.Run(1, "", "error: could not parse query"),
            fuzz.Run(None, "", "", "timeout"),
            fuzz.Run(0, "", ""),
            fuzz.Run(0, "no json", ""),
        ):
            with self.subTest(run=run):
                case, *_, found = self.reduce(
                    "permute", "wrong_value", spoil=lambda *_, run=run: lambda *_: run
                )
                self.assertEqual((found.case, found.accepted), (case, 0))

    def test_a_rejection_for_another_reason_is_refused(self):
        other = fuzz.Run(1, "", "error: could not parse query")
        case, *_, found = self.reduce("duplicate", "rejected", spoil=lambda *_: lambda *_: other)
        self.assertEqual(found.case, case)


@unittest.skipUnless(os.name == "posix", "the stand-in for logq is a script")
class CliTest(unittest.TestCase):
    """`main` with a program that answers each query as the test says."""

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.out = self.root / "out"

    def program(self, script):
        path = self.root / "logq"
        path.write_text(script)
        path.chmod(path.stat().st_mode | stat.S_IXUSR)
        return path

    def answering(self, change=lambda rows, side: rows, seed=42, cases=7):
        """A program that knows the answers of a run, as `change` leaves them."""
        answers = {}
        for index in range(cases):
            pair = fuzz.pair_of(model.generate(seed, index))
            for side in ("base", "variant"):
                answers[pair.sql[side]] = lines(change(pair.expected[side], side))
        (self.root / "answers.json").write_text(json.dumps(answers))
        return self.program(
            f"#!{sys.executable} -IS\n"
            "import json, os, sys\n"
            f"answers = json.load(open({str(self.root / 'answers.json')!r}))\n"
            "table = sys.argv[sys.argv.index('--table') + 1]\n"
            "is_row = table == 'it:jsonl=stdin'\n"
            "assert is_row == (os.environ.get('LOGQ_STDIN_ROW_READER') == '1')\n"
            "data = sys.stdin.read() if is_row else open(table.split('=', 1)[1]).read()\n"
            "assert data.count('\\n') > 1 and 'LOGQ_SPILL_GROUP_ROWS' not in os.environ\n"
            "sys.stdout.write(answers[sys.argv[-1]])\n"
        )

    def main(self, *arguments):
        output = io.StringIO()
        with contextlib.redirect_stdout(output), contextlib.redirect_stderr(output):
            try:
                code = fuzz.main([str(argument) for argument in arguments])
            except SystemExit as exc:
                code = exc.code
        return code, output.getvalue()

    def run_cases(self, program, *more, cases=7):
        return self.main("--binary", program, "--seed", 42, "--cases", cases, "--out", self.out, *more)

    def test_right_answers_pass_in_both_modes(self):
        with mock.patch.dict(os.environ, LOGQ_STDIN_ROW_READER="1", LOGQ_SPILL_GROUP_ROWS="4"):
            code, output = self.run_cases(self.answering())
        self.assertEqual(code, 0, output)
        self.assertIn("7 pairs, 28 executions, 0 failed pairs", output)
        summary = json.loads((self.out / "summary.json").read_text())
        self.assertEqual((summary["pairs"], summary["executions"], summary["failed"]), (7, 28, []))
        self.assertEqual(set(summary["scenarios"]), set(model.SCENARIOS))
        for numbers in summary["scenarios"].values():
            self.assertEqual((numbers["generated"], numbers["run"], numbers["structures"]), (1, 1, 1))
            self.assertGreater(numbers["seconds"], 0)
        self.assertFalse((self.out / "first.json").exists())

    def test_wrong_answers_fail_even_if_both_sides_agree(self):
        def reverse(rows, _side):
            return [dict(reversed(list(row.items()))) for row in rows]

        def shift(rows, _side):
            return [{name: value + 1 for name, value in row.items()} for row in rows]

        def floats(rows, _side):
            return [{name: float(value) for name, value in row.items()} for row in rows]

        for kind, change in (
            ("wrong_value", shift),
            ("wrong_columns", reverse),
            ("wrong_type", floats),
            ("wrong_row_count", lambda rows, _side: rows[:-1]),
        ):
            with self.subTest(kind):
                code, output = self.run_cases(self.answering(change, cases=2), "--modes", "file", cases=2)
                self.assertEqual(code, 1, output)
                self.assertIn(kind, output)
                self.assertIn("2 failed pairs", output)

    def test_programs_that_do_not_answer_fail(self):
        for kind, script in (
            ("rejected", "echo 'error: no' >&2; exit 1"),
            ("panic", "echo 'thread main panicked at src/a.rs:1:2' >&2; exit 101"),
            ("crash", "kill -9 $$"),
            ("bad_output", "echo no json"),
            ("bad_output", "printf '\\377\\n'"),
            ("bad_output", 'echo \'{"a":1,"a":1}\''),
            ("wrong_row_count", "exit 0"),
            ("timeout", "sleep 30"),
        ):
            with self.subTest(kind=kind, script=script):
                program = self.program(f"#!/bin/sh\n{script}\n")
                code, output = self.run_cases(program, "--modes", "file", "--timeout", 0.5, cases=1)
                self.assertEqual(code, 1, output)
                self.assertIn(kind, output)

    def test_a_program_that_does_not_start_fails(self):
        code, output = self.run_cases(self.program("#!/nonexistent/program\n"), cases=1)
        self.assertEqual(code, 1, output)
        self.assertIn("not_run", output)

    def test_a_run_without_the_cases_that_it_was_asked_for_fails(self):
        code, output = self.run_cases(self.answering(), "--scenarios", "permute,keys", cases=3)
        self.assertEqual(code, 1, output)
        self.assertIn("no case of: keys", output)
        program = self.answering()
        with mock.patch.object(model, "generate", side_effect=model.GenerationError("never")):
            code, output = self.run_cases(program)
        self.assertEqual(code, 1, output)
        self.assertIn("0 pairs", output)

    def test_one_case_can_be_run_by_its_index(self):
        code, output = self.main("--binary", self.answering(), "--seed", 42, "--index", 5)
        self.assertEqual(code, 0, output)
        self.assertIn("1 pairs, 4 executions", output)

    def test_arguments_have_to_make_sense(self):
        program = self.answering(cases=1)
        for arguments in (
            ("--binary", self.root / "nothing"),
            ("--binary", self.root / "answers.json"),
            ("--binary", program, "--cases", 0),
            ("--binary", program, "--index", -1),
            ("--binary", program, "--cases", 3, "--index", 1),
            ("--binary", program, "--modes", "file,shell"),
            ("--binary", program, "--modes", ""),
            ("--binary", program, "--scenarios", "nothing"),
            ("--binary", program, "--timeout", 0),
            ("--binary", program, "--shrink"),
            ("--binary", program, "--replay", self.root / "nothing"),
            ("--binary", program, "--replay", self.root / "answers.json"),
            ("--binary", program, "--replay", self.root / "answers.json", "--seed", 1),
        ):
            with self.subTest(arguments):
                self.assertEqual(self.main(*arguments)[0], 2)

    def failing(self):
        """The artifact of a case whose variant has one wrong column."""

        def change(rows, side):
            return [dict(row, **{list(row)[0]: 1000}) if side == "variant" else row for row in rows]

        code, output = self.run_cases(self.answering(change, cases=1), cases=1)
        self.assertEqual(code, 1, output)
        return self.out / "first.json"

    def test_an_artifact_holds_all_that_a_replay_needs(self):
        path = self.failing()
        held = json.loads(path.read_text())
        case = model.generate(42, 0)
        self.assertEqual((held["format"], held["version"]), (fuzz.FORMAT, fuzz.VERSION))
        self.assertEqual((held["seed"], held["index"]), (42, 0))
        self.assertEqual((held["scenario"], held["relation"]), (case.scenario, case.relation))
        self.assertEqual([json.loads(line) for line in held["jsonl"].splitlines()], list(case.rows))
        self.assertEqual(held["modes"], ["file", "row"])
        self.assertEqual(held["variant"]["sql"], case.sql("variant"))
        self.assertEqual(held["variant"]["expected"], case.expected("variant"))
        self.assertEqual(held["column_map"], [list(pair) for pair in case.column_map])
        self.assertEqual(len(held["runs"]), 4)
        self.assertEqual({r["verdict"] for r in held["runs"] if r["side"] == "base"}, {"ok"})
        for run in held["runs"]:
            self.assertTrue({"mode", "side", "exit", "stdout", "stderr", "verdict", "detail"} <= set(run))
        self.assertEqual((self.out / "case-0.json").read_text(), path.read_text())

    def test_a_replay_says_whether_the_failure_is_the_same(self):
        path = self.failing()
        code, output = self.main("--binary", self.root / "logq", "--replay", path)
        self.assertEqual(code, 1, output)
        self.assertIn("fails as recorded", output)
        code, output = self.main("--binary", self.root / "logq", "--replay", path, "--modes", "row")
        self.assertEqual(code, 1, output)
        self.assertIn("fails as recorded", output)
        code, output = self.main("--binary", self.program("#!/bin/sh\nexit 1\n"), "--replay", path)
        self.assertEqual(code, 1, output)
        self.assertIn("fails in another way", output)
        code, output = self.main("--binary", self.answering(cases=1), "--replay", path)
        self.assertEqual(code, 0, output)
        self.assertIn("passes now", output)

    def test_a_replay_runs_nothing_that_the_file_says(self):
        path = self.failing()
        held = json.loads(path.read_text())
        mark = self.root / "mark"
        held.update(command=f"touch {mark}", binary=f"touch {mark}")
        path.write_text(json.dumps(held))
        self.main("--binary", self.root / "logq", "--replay", path)
        self.assertFalse(mark.exists())
        for change in (
            {"modes": ["file", "shell"]},
            {"modes": []},
            {"version": fuzz.VERSION + 1},
            {"format": "other"},
            {"jsonl": 3},
            {"variant": {"sql": ["rm"], "expected": []}},
            {"column_map": [["a"]]},
        ):
            with self.subTest(change):
                path.write_text(json.dumps(dict(held, **change)))
                self.assertEqual(self.main("--binary", self.root / "logq", "--replay", path)[0], 2)

    def test_shrinking_keeps_the_original_and_writes_a_smaller_case(self):
        # Every query that groups by two keys is refused: the smallest one still does.
        program = self.program(
            '#!/bin/sh\ncase "$*" in *"group by "*,*) echo "error: no" >&2; exit 1;; esac\n'
        )
        code, output = self.main(
            *("--binary", program, "--seed", 42, "--index", 6, "--modes", "file"),
            *("--out", self.out, "--shrink", "--shrink-attempts", 60),
        )
        self.assertEqual(code, 1, output)
        original = json.loads((self.out / "case-6.json").read_text())
        reduced = json.loads((self.out / "case-6.min.json").read_text())
        self.assertEqual((self.out / "first.json").read_text(), (self.out / "case-6.json").read_text())
        self.assertEqual(
            (self.out / "first.min.json").read_text(), (self.out / "case-6.min.json").read_text()
        )
        self.assertLess(len(reduced["jsonl"]), len(original["jsonl"]))
        self.assertLess(len(reduced["base"]["sql"]), len(original["base"]["sql"]))
        self.assertEqual(reduced["failure"], original["failure"])
        self.assertLessEqual(reduced["reduction"]["attempts"], 60)
        self.assertEqual(self.main("--binary", program, "--replay", self.out / "first.min.json")[0], 1)

    def test_a_run_replaces_what_an_earlier_one_left(self):
        self.failing()
        (self.out / "notes.txt").write_text("mine")
        self.assertEqual(self.run_cases(self.answering())[0], 0)
        self.assertEqual({path.name for path in self.out.iterdir()}, {"summary.json", "notes.txt"})

    def test_a_file_of_another_origin_is_not_replaced(self):
        self.out.mkdir()
        for held in ('{"format": "other"}', "[]", "no json"):
            (self.out / "summary.json").write_text(held)
            self.assertEqual(self.run_cases(self.answering())[0], 2)
            self.assertEqual((self.out / "summary.json").read_text(), held)


if __name__ == "__main__":
    unittest.main()
