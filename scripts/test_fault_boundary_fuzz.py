"""The fuzzer has to see each way in which a query can end wrongly or leave something behind.

The answers and the contract of the budget are checked against ones worked out by hand. An engine that is
right stands in for logq, and then the same engine with one thing wrong, which has to fail for that very
thing. No logq binary is needed; fault_boundary_mutants.py does the same with defects in the real one.
"""

import contextlib
import copy
import functools
import io
import json
import stat
import sys
import tempfile
import unittest
from collections import Counter
from dataclasses import replace
from pathlib import Path
from unittest import mock

import fault_boundary_fuzz as fuzz
import fault_boundary_model as model
import fault_boundary_mutants as mutants
from fault_boundary_fuzz import Run
from fault_boundary_model import BOUNDARIES, KINDS, OPERATORS, SHAPES, Case, Fault, Invalid, Row
from fault_boundary_shrink import shrink, size

FIXTURES = Path(__file__).resolve().parent.parent / "tests/fixtures/fault_boundaries"
A = (Row(1, 2, "y"), Row(2, 1, "x"), Row(3, 2, "x"), Row(4, 3, "y"), Row(3, 2, "x"))
B = (Row(7, 2, "x"), Row(8, 1, "z"), Row(9, 2, "x"))
ROWS = tuple(Row(number, number % 3 + 1, f"t{number % 5}") for number in range(1, 13))


@functools.lru_cache(maxsize=None)
def cases_of(seed, count):
    return [model.generate(seed, index) for index in range(count)]


def case_of(shape="sort_text", boundary="rows", *faults, a=ROWS, b=(), **more):
    return Case(0, 0, shape, boundary, a, b, faults or (Fault("write", "fail"),), **more)


class Answers(unittest.TestCase):
    """Each answer is worked out from the SQL, not from logq."""

    def expect(self, shape, *rows):
        b = B if SHAPES[shape].operator in ("join", "setop") else ()
        self.assertEqual(self.rows(shape, a=A, b=b), list(rows))

    def rows(self, shape, **tables):
        return [json.loads(line) for line in case_of(shape, **tables).answer.splitlines()]

    def test_order_by_breaks_ties_with_the_id(self):
        ids = [{"id": 2, "s": "x"}, {"id": 3, "s": "x"}, {"id": 3, "s": "x"}, {"id": 1, "s": "y"}]
        self.expect("sort_text", *ids, {"id": 4, "s": "y"})
        self.expect(
            "sort_descending", *({"id": id, "k": k} for id, k in ((4, 3), (1, 2), (3, 2), (3, 2), (2, 1)))
        )

    def test_a_limit_keeps_the_first_rows_of_the_order(self):
        rows = tuple(Row(number, 1, "b" if number < 50 else "a") for number in range(100))
        ids = [json.loads(line)["id"] for line in case_of("sort_top", a=rows).answer.splitlines()]
        self.assertEqual(ids, [*range(50, 100), *range(10)])

    def test_groups_come_in_the_order_of_their_first_row(self):
        self.expect("group_sum", {"k": 2, "n": 3, "t": 7}, {"k": 1, "n": 1, "t": 2}, {"k": 3, "n": 1, "t": 4})
        self.expect("group_text", {"s": "y", "lo": 1, "hi": 4}, {"s": "x", "lo": 2, "hi": 3})
        self.expect("group_distinct", {"k": 2, "n": 2}, {"k": 1, "n": 1}, {"k": 3, "n": 1})

    def test_distinct_keeps_the_first(self):
        self.expect("distinct_text", {"s": "y"}, {"s": "x"})
        self.expect("distinct_star", *(row._asdict() for row in A[:4]))

    def test_pairs_come_left_row_by_left_row(self):
        two = [{"x": 1, "y": "x"}, {"x": 1, "y": "x"}]
        three = [{"x": 3, "y": "x"}, {"x": 3, "y": "x"}]
        self.expect("join_number", *two, {"x": 2, "y": "z"}, *three, *three)
        self.expect("join_left", *two, {"x": 2, "y": "z"}, *three, {"x": 4, "y": None}, *three)
        self.expect("join_text", *({"x": x, "y": y} for x in (2, 3, 3) for y in (7, 9)))

    def test_a_full_join_ends_with_the_right_rows_that_nobody_has(self):
        pairs = [{"x": 1, "y": "x"}] * 2 + [{"x": 2, "y": "z"}] + [{"x": 3, "y": "x"}] * 2
        pairs += [{"x": 4, "y": None}] + [{"x": 3, "y": "x"}] * 2
        self.assertEqual(self.rows("join_full", a=A, b=B), pairs)
        lonely = (*B, Row(10, 8, "lonely"), Row(11, 7, "too"))
        rest = [{"x": None, "y": "lonely"}, {"x": None, "y": "too"}]
        self.assertEqual(self.rows("join_full", a=A, b=lonely), pairs + rest)
        everything = [{"x": None, "y": row.s} for row in B]
        self.assertEqual(self.rows("join_full", a=(), b=B), everything)

    def test_aggregates_of_the_whole_table(self):
        self.expect("distinct_count", {"n": 2})
        self.expect("distinct_sums", {"n": 2, "t": 6, "m": 2.0})
        self.expect("median", {"m": "x"})
        self.expect("group_median", {"k": 2, "m": "x"}, {"k": 1, "m": "x"}, {"k": 3, "m": "y"})
        for shape, row in {
            "distinct_count": {"n": 0},
            "distinct_sums": {"n": 0, "t": None, "m": None},
            "median": {"m": None},
        }.items():
            self.assertEqual(self.rows(shape, a=()), [row], shape)
        self.assertEqual(self.rows("group_median", a=()), [])

    def test_a_median_is_a_value_of_the_table(self):
        for count, expected in {1: "a", 2: "a", 3: "b", 4: "b", 5: "c"}.items():
            rows = tuple(Row(number, 1, text) for number, text in enumerate("edcba"[5 - count :]))
            self.assertEqual(self.rows("median", a=rows), [{"m": expected}], count)

    def test_set_operations(self):
        self.expect("except_number", {"k": 3})
        self.expect("intersect_pair", {"k": 2, "s": "x"})
        # Two rows of `b` have an x, so only two of the three go away.
        self.expect("except_all_text", {"s": "y"}, {"s": "y"}, {"s": "x"})

    def test_what_an_operator_holds(self):
        for shape, held in {"sort_text": 5, "group_sum": 3, "group_distinct": 4, "distinct_text": 2}.items():
            self.assertEqual(case_of(shape, a=A).held, held, shape)
        for shape, held in {"distinct_count": 2, "distinct_sums": 5, "median": 5, "group_median": 3}.items():
            self.assertEqual(case_of(shape, a=A).held, held, shape)
        for shape, held in {
            "join_number": 3,
            "join_full": 3,
            "except_number": 2,
            "intersect_pair": 2,
        }.items():
            self.assertEqual(case_of(shape, a=A, b=B).held, held, shape)


class Boundaries(unittest.TestCase):
    def test_the_sides_differ_in_one_number(self):
        for case in cases_of(42, 100)[: len(model.SCENARIOS)]:
            sides = model.sides(case, 50_000)
            self.assertEqual([side.name for side in sides], ["below", "at", "above"])
            numbers = [(side.budget, *(value for _, value in side.settings)) for side in sides]
            self.assertEqual(len({tuple(name for name, _ in side.settings) for side in sides}), 1)
            moved = [column for column in zip(*numbers) if len(set(column)) > 1]
            self.assertEqual(len(moved), 1, case.boundary)
            self.assertEqual((moved[0][1] - moved[0][0], moved[0][2] - moved[0][1]), (1, 1))

    def test_the_sides_differ_in_what_the_engine_has_to_do(self):
        seen = set()
        for case in cases_of(42, 100)[: len(model.SCENARIOS)]:
            below, at, _ = (
                replace(side, name="", budget=0, settings=()) for side in model.sides(case, 50_000)
            )
            seen.add(case.boundary)
            is_full_at = case.operator == "sort" or case.query.counts_the_new_row
            if case.boundary == "rows" and is_full_at:
                # The hook takes its number for full, so the strategy changes above it.
                self.assertEqual(at.spills, True)
            else:
                self.assertNotEqual(below, at, (case.boundary, case.operator))
        self.assertEqual(seen, set(BOUNDARIES))

    def test_where_each_strategy_begins(self):
        sort = model.sides(case_of("sort_text", spill_rows=0))
        self.assertEqual([side.spills for side in sort], [True, True, False])
        group = model.sides(case_of("group_sum"))
        self.assertEqual([side.spills for side in group], [True, False, False])
        self.assertEqual([dict(side.settings)["LOGQ_SPILL_GROUP_ROWS"] for side in group], [2, 3, 4])
        merge = model.sides(case_of("sort_text", "fan_in", spill_rows=3))
        self.assertEqual([side.merge for side in merge], [(4, 3), (4, 4), (4, 4)])
        budget = model.sides(case_of("distinct_text", "hash_spill"))
        self.assertEqual([side.budget for side in budget], [131_071, 131_072, 131_073])
        self.assertEqual(
            [(side.spills, side.fails) for side in budget], [(False, True), (True, False), (True, False)]
        )
        exact = model.sides(case_of("group_sum", "reservation"), 700)
        self.assertEqual(
            [(side.budget, side.peak, side.refused_at) for side in exact],
            [(699, None, 700), (700, 700, None), (701, 700, None)],
        )
        chunks = model.sides(case_of("stream", "chunked", threads=4))
        self.assertEqual(
            [(side.budget, side.is_chunked) for side in chunks],
            [(2097151, False), (2097152, True), (2097153, True)],
        )
        for shape, each in (("stream", 1048576), ("group_sum", 524288), ("sort_top", 262144)):
            workers = model.sides(case_of(shape, "workers", threads=4, worker=2))
            self.assertEqual([side.budget for side in workers], [2 * each - 1, 2 * each, 2 * each + 1])
            self.assertEqual([side.workers for side in workers], [0, 2, 2])

    def test_a_case_without_its_boundary_is_refused(self):
        wide = tuple(Row(number, 1, "x" * 3000) for number in range(80))
        for case in (
            case_of(a=ROWS[:2]),
            case_of("sort_text", "fan_in"),
            case_of("sort_text", "fan_in", spill_rows=6),
            case_of("distinct_text", "hash_spill"),
            case_of("join_number", "hash_spill", a=ROWS, b=wide),  # all rows of one key
            case_of("sort_text", "reservation", spill_rows=20),
            case_of("group_sum", "workers", threads=2, worker=3),
            case_of("group_sum", "chunked", threads=1),
            replace(case_of(), faults=()),
        ):
            with self.assertRaises(Invalid, msg=case.boundary):
                model.check(case)


class Generation(unittest.TestCase):
    def test_a_case_depends_on_its_seed_and_index_only(self):
        for index in (0, 17, 99):
            self.assertEqual(model.generate(42, index), model.generate(42, index))
            self.assertEqual(model.generate(42, index).tables, model.generate(42, index).tables)
            self.assertNotEqual(model.generate(42, index), model.generate(137, index))
            self.assertEqual(model.sweep(42, index), model.sweep(42, index))

    def test_a_hundred_cases_have_every_operator_boundary_and_kind(self):
        for seed in (42, 137):
            cases = cases_of(seed, 100)
            seen = {(case.operator, case.boundary, case.faults[0].kind) for case in cases}
            self.assertEqual(seen, set(model.SCENARIOS))
            self.assertEqual({operator for operator, _, _ in seen}, set(OPERATORS))
            self.assertEqual({boundary for _, boundary, _ in seen}, set(BOUNDARIES))
            for operator in model.SPILLING:
                self.assertEqual({kind for one, _, kind in seen if one == operator}, set(KINDS))
            ways = {(fault.kind, fault.action) for case in cases for fault in case.faults}
            self.assertEqual(ways, {(kind, action) for kind, actions in KINDS.items() for action in actions})
            self.assertEqual({case.ending[0] for case in cases}, {"rows", "bytes"})
            self.assertEqual({case.faults[0].at for case in cases}, set(model.POSITIONS))

    def test_the_data_have_what_operators_find_hard(self):
        cases = cases_of(42, 100) + [model.generate(42, index) for index in range(100, 180)]
        self.assertTrue(any(len(set(case.a)) < len(case.a) for case in cases), "no row stands twice")
        self.assertTrue(
            any(max(Counter(r.k for r in case.a).values(), default=0) > len(case.a) * 0.8 for case in cases)
        )
        self.assertTrue(any(len(r.s) > 1500 for case in cases for r in case.a), "no wide text")
        self.assertTrue(any(not case.a for case in cases), "no empty table")
        self.assertTrue(any(case.boundary == "fan_in" and model.runs_of(case) >= 4 for case in cases))
        self.assertLess(max(len(case.answer) for case in cases if case.operator == "join"), 2**20)

    def test_a_read_fails_in_the_middle_of_a_run(self):
        """A run of one frame is read when it is opened, and never while it is merged."""
        for seed in (42, 137, 7):
            cases = [case for case in cases_of(seed, 100) if case.boundary == "fan_in"]
            reads = [case for case in cases if case.faults[0].kind == "read"]
            self.assertTrue(reads)
            for case in reads:
                below = model.sides(case)[0]
                fan_in = dict(below.settings)[model.FAN_IN]
                # What a merge leaves for the buffer of each run, and the rows of a run that it made.
                buffer = max(case.budget // 2 // (int(fan_in) + 1), 4096)
                run = int(fan_in) * case.spill_rows * min(len(row.s) for row in case.a)
                self.assertGreater(run, buffer)
                self.assertTrue(case.query.text(case.a, case.b), "the rows that it keeps are narrow")
                self.assertLess(model.runs_of(case), case.budget // 2 // 4096, "memory limits the merge")
                self.assertEqual(case.faults[0].at, "last")

    def test_a_sweep_fails_every_event_of_every_query_that_spills(self):
        cases = [model.sweep(42, index) for index in range(len(model.SWEEPS))]
        # A top-N spills for its size only, so it is not among the small ones.
        self.assertEqual({case.shape for case in cases}, set(SHAPES) - {"stream", "sort_top"})
        for case in cases:
            self.assertEqual({fault.at for fault in case.faults}, {"each"})
            self.assertEqual(len(case.faults), sum(map(len, KINDS.values())))


class Refusals(unittest.TestCase):
    """What a refused charge has to lead to. Not every error is a right one, nor every answer."""

    def expect(
        self, wanted, site, shape="group_sum", budget=262_144, before=None, after=0, rank=1, held=0, **more
    ):
        case = case_of(shape, b=B, **more)
        owner = {"rank": rank, "before": before or {}, "after": after}
        side = replace(model.undivided(case), budget=budget)
        hit = {"site": site, "bytes": 100, "held": held}
        self.assertEqual(model.after_refusal(case, side, hit, owner, True), wanted, site)

    def test_a_table_goes_to_a_file_if_there_is_something_in_it(self):
        site = "batch_distinct::next_batch"
        self.expect(model.ASIDE, site, "distinct_text", before={site: 1})
        self.expect(model.FAILS, site, "distinct_text")
        self.expect(model.FAILS, site, "distinct_text", budget=131_071, before={site: 1})
        group = "batch_groupby/state::find_or_insert_i64"
        self.expect(model.ASIDE, group, before={"batch_groupby/state::find_or_insert": 1})
        self.expect(model.FAILS, group)

    def test_a_sort_writes_what_was_refused_with_any_budget(self):
        self.expect(model.ASIDE, "batch_orderby::consume_into_runs", "sort_text", budget=4096)
        self.expect(model.FAILS, "sort_spill::into_merge", "sort_text")

    def test_a_top_n_writes_only_with_a_budget_for_it(self):
        site = "columnar_top_n::push_batch_from_or_spill_at"
        self.expect(model.ASIDE, site, "sort_top", budget=131_072)
        self.expect(model.FAILS, site, "sort_top", budget=131_071)

    def test_a_partition_is_divided_unless_it_has_one_key(self):
        site = "batch_distinct::dedup_spilled_partition"
        self.expect(model.SPLITS, site, "distinct_text", after=1)
        self.expect(model.FAILS, site, "distinct_text")
        join = "batch_hash_join/table::build_in_with_plan"
        self.expect(model.SPLITS_OR_FAILS, join, "join_number")

    def test_a_partition_of_an_ungrouped_aggregate_is_divided_too(self):
        for name in ("count_distinct_partition", "dedup_num_partition"):
            site = f"batch_groupby/ungrouped_spill::{name}"
            self.expect(model.SPLITS, site, "distinct_sums", before={site: 1})
            self.expect(model.FAILS, site, "distinct_sums")

    def test_the_values_of_a_median_are_written_if_there_are_any(self):
        site = "batch_groupby/ungrouped_spill::push_value"
        # It may have had some before, which are in a file by now.
        for held, wanted in {100: model.ASIDE, 0: model.FAILS}.items():
            self.expect(wanted, site, "median", before={site: 3}, held=held)

    def test_an_aggregate_of_the_whole_table_can_be_put_aside(self):
        site = "batch_groupby/mod::update_charge"
        for shape in ("distinct_sums", "median", "group_median"):
            self.expect(model.ASIDE, site, shape, before={"batch_groupby/state::find_or_insert": 1})
            self.expect(model.FAILS, site, shape, budget=131_071)

    def test_an_item_in_flight_asks_again(self):
        self.expect(model.AGAIN, "pipeline/streaming_sink::reserve", threads=2)
        self.expect(model.AGAIN, "pipeline/chunked::grow", threads=2)

    def test_a_chunk_of_headroom_is_not_needed(self):
        case = case_of("group_sum")
        side = replace(model.undivided(case), budget=2 * model.MIB)
        owner = {"rank": 1, "before": {}, "after": 0}
        hit = {"site": "batch_groupby/state::find_or_insert", "bytes": 8192}
        self.assertEqual(model.after_refusal(case, side, hit, owner, False), model.AGAIN)
        self.assertEqual(model.after_refusal(case, side, dict(hit, bytes=90), owner, False), model.FAILS)

    def test_a_function_that_nobody_has_declared(self):
        self.expect(None, "batch_orderby::something_new")


# --- Engines ---------------------------------------------------------------------------------------

SITES = {
    "sort": "batch_orderby::consume_into_runs",
    "top_n": "columnar_top_n::push_batch_from_or_spill_at",
    "group": "batch_groupby/state::find_or_insert",
    "distinct": "batch_distinct::next_batch",
    "join": "batch_hash_join/table::build_or_spill_with_tracker",
    "setop": "setop_spill::insert_key",
    "stream": "pipeline/streaming_sink::reserve",
}
PEAK = 900
TRANSFERS = 6


class Engine:
    """A right logq, as its reports show it. `wrong` changes a report, or a whole run, on its way."""

    def __init__(self, wrong=None, wrong_run=None, only=None):
        self.wrong, self.wrong_run, self.only = wrong, wrong_run, only
        self.made = 0

    def tables(self, case):
        self.made += 1
        return {}

    def close(self, tables):
        self.made -= 1

    def __call__(self, case, side, tables, steps):
        reports = []
        for step in steps:
            for report in self.step(case, side, step):
                name = step["name"].split()[0]
                if self.wrong and (self.only is None or name == self.only):
                    report = copy.deepcopy(report)
                    self.wrong(report)
                reports.append(report)
        run = Run(side, tuple(steps), tuple(reports), (1, 1), 0)
        return self.wrong_run(run) if self.wrong_run else run

    def step(self, case, side, step):
        clean = self.clean(case, side, step["name"])
        if "fault" not in step:
            yield self.ended(case, clean, step["ending"]) if "ending" in step else clean
            return
        aim = step["fault"]
        events = {"create": clean["created"], "write": clean["written"], "read": clean["read"]}
        count = dict(events, reserve=clean["charged"])[aim["kind"]]
        if (
            aim.get("lane")
            and side.workers == 0
            or side.is_chunked is False
            and side.workers is None
            and aim.get("lane")
        ):
            count = 0
        if aim.get("lane") == {"morsel": fuzz.NO_LANE}:
            numbers, count = [1], 0
        elif not count:
            yield {name: clean[name] for name in ("step", "threads", "budget")} | {"reachable": 0}
            return
        elif aim["at"] == "each":
            numbers = [*range(1, count + 2)]
        else:
            numbers = [
                {"first": 1, "middle": (count + 1) // 2, "last": count, "beyond": count + 1}[aim["at"]]
            ]
        for nth in numbers:
            yield self.failed(case, side, clean, aim, nth, count)

    def clean(self, case, side, name):
        fails = side.fails
        rows = case.answer.count("\n")
        runs, fan_in = side.merge or (2, 2)
        spills = bool(side.spills)
        merges = [{"runs": runs, "fan_in": fan_in}] * (2 if runs > fan_in else 1) if side.merge else []
        operators = ["batch Project"]
        if side.workers or side.is_chunked:
            kind = "ChunkedStream" if side.is_chunked else "JsonFile"
            operators.append(f"  source {kind}, {side.workers or 2} workers")
        begun = (side.workers or 2) + 1 if side.workers or side.is_chunked else 0
        refusal = {"used": side.budget - 9, "bytes": 10}
        if side.refused_at:
            refusal = {"used": side.refused_at - 10, "bytes": 10}
        return {
            "step": name,
            "threads": case.threads,
            "budget": side.budget,
            "error": f"error: {fuzz.BUDGET_ERROR}" if fails else None,
            "stdout": "" if fails else case.answer,
            "rows": 0 if fails else rows,
            "operators": operators,
            "hits": [],
            "after": [],
            "is_same_work": True,
            "created": (len(merges) or 1) if spills else 0,
            "written": TRANSFERS if spills else 0,
            "read": TRANSFERS if spills else 0,
            "charged": 4,
            "refused": int(fails),
            "peak": PEAK,
            "first_refusal": refusal if fails else None,
            "merges": merges,
            "passed_uncharged": 0,
            "left": {
                "charged": 0,
                "trackers": 0,
                "waiting_for_memory": 0,
                "released_too_much": 0,
                "files": {"begun": 1, "ended": 1},
                "threads": {"begun": begun, "ended": begun},
                "waits": {"due": {"begun": 2, "ended": 2}},
                "descriptors": [4, 4],
            },
        }

    def ended(self, case, clean, ending):
        if clean["error"]:
            return clean
        if "bytes" in ending:
            stdout = case.answer.encode()[: ending["bytes"]].decode()
            return dict(clean, stdout=stdout, error="error: broken pipe")
        return dict(clean, stdout=fuzz.first_lines(case.answer, ending["rows"]), rows=ending["rows"])

    def failed(self, case, side, clean, aim, nth, count):
        fault = {"kind": aim["kind"], "nth": nth, "action": aim["action"]}
        held = dict(clean, reachable=count, fault=fault)
        if nth > count:
            return held
        kind, action = aim["kind"], aim["action"]
        site = SITES[case.operator]
        # One row is out before the last read fails.
        rows = int(kind == "read" and nth == count and case.answer != "" and not side.fails)
        hit = {"kind": kind, "nth": nth, "rows": rows, "injected": action, "calls": 1}
        held["hits"] = [hit]
        if kind == "reserve":
            hit.update(site=site, bytes=10, used=20, held=20, owner=1, limit=side.budget)
            held["owner"] = {"rank": 1, "before": {site: nth - 1} if nth > 1 else {}, "after": count - nth}
            wanted = model.after_refusal(case, side, hit, held["owner"], clean["created"] > 0)
            if wanted == model.FAILS:
                return dict(held, error=f"error: {fuzz.BUDGET_ERROR}", stdout="", rows=0)
            if wanted == model.AGAIN:
                held["after"] = [{"kind": "reserve", "site": site, "owner": 1, "held": 20}]
            else:
                held["after"] = [{"kind": "write"}, {"kind": "reserve", "site": "x", "owner": 1, "held": 0}]
            return held
        if action not in model.FATAL:
            hit["calls"] = 2
            return held
        text = f"error: temporary spill file: {fuzz.fault_message(fault)} {nth}"
        return dict(held, error=text, stdout=fuzz.first_lines(case.answer, rows), rows=rows)


def kinds_of(case, engine):
    return {failure.kind for failure in fuzz.evaluate(case, engine).failures}


def set_left(name, value):
    return lambda report: "left" in report and report["left"].update({name: value})


def change(**fields):
    return lambda report: "hits" in report and report.update(fields)


class Judge(unittest.TestCase):
    """Each engine is right but for one thing."""

    def setUp(self):
        self.case = case_of("group_sum", "rows", Fault("read", "fail", "last"), ending=("rows", 2))

    def expect(self, *kinds, case=None, **engine):
        self.assertEqual(kinds_of(case or self.case, Engine(**engine)), set(kinds))

    def with_fault(self, *fault, shape="group_sum", **more):
        return case_of(shape, "rows", Fault(*fault), **more)

    def test_a_right_engine_passes_every_case(self):
        for case in cases_of(42, 100)[: len(model.SCENARIOS)]:
            engine = Engine()
            outcome = fuzz.evaluate(case, engine)
            self.assertEqual(outcome.failures, (), fuzz.label(case))
            self.assertEqual(outcome.counts.clean, outcome.counts.runs)
            self.assertEqual(engine.made, 0, "tables are left")
        self.assertEqual(kinds_of(model.sweep(42, 0), Engine()), set())

    # The tool

    def test_a_fault_that_was_set_up_and_did_not_hit_is_no_fault(self):
        def missed(report):
            if report.get("hits"):
                report.update(hits=[])

        self.expect("missed_hit", wrong=missed)
        outcome = fuzz.evaluate(self.case, Engine(wrong=missed))
        self.assertEqual(sum(outcome.counts.configured.values()), 2)
        self.assertEqual(sum(outcome.counts.hits.values()), 0)

    def test_two_events_that_failed(self):
        self.expect(
            "hit_twice", wrong=lambda report: report.get("hits") and report["hits"].append(report["hits"][0])
        )

    def test_a_fault_behind_the_last_event_that_hits(self):
        hit = {"kind": "read", "nth": 1, "rows": 0}
        self.expect("control_hit", wrong=change(hits=[hit]), only="control")
        self.expect("control_differs", wrong=change(stdout=""), only="control")
        self.expect("other_work", wrong=change(is_same_work=False), only="control")

    def test_an_event_that_is_not_there_or_should_not_be(self):
        def gone(report):
            for name in ("hits", "fault"):
                report.pop(name, None)
            report["reachable"] = 0

        self.expect("not_reachable", wrong=gone, only="fault")
        case = replace(self.case, faults=(Fault("create", "fail"),))

        class Makes(Engine):
            def step(self, case, side, step):
                if "fault" in step and not side.spills and side.name != "empty":
                    side = replace(side, spills=True)
                return super().step(case, side, step)

        self.assertEqual(kinds_of(case, Makes()), {"reachable"})

    # Errors and rows

    def test_an_error_that_is_swallowed(self):
        answer = self.case.answer
        self.expect(
            "hidden_error",
            wrong=lambda r: (
                r.get("hits")
                and r.update(error=None, stdout=answer, rows=3)
                or r.get("hits")
                and r["hits"][0].update(rows=3)
            ),
        )
        self.expect("hidden_error", wrong=lambda r: r.get("hits") and r.update(error=None))

    def test_not_every_error_is_the_right_one(self):
        for text in (
            fuzz.BUDGET_ERROR,
            "injected write failure 1",
            "failed to fill whole buffer",
            "panicked",
        ):
            self.expect("wrong_error", wrong=lambda r: r.get("hits") and r.update(error=f"error: {text}"))
        case = self.with_fault("reserve", "refuse")
        text = "error: injected read failure 1"
        self.expect("wrong_error", case=case, wrong=lambda r: r.get("hits") and r.update(error=text))

    def test_rows_before_an_error(self):
        lines = self.case.answer.splitlines(keepends=True)
        for stdout in ("", lines[1], lines[0] * 2, lines[0][:-2], lines[0] + lines[2]):
            self.expect("wrong_prefix", wrong=lambda r: r.get("hits") and r.update(stdout=stdout))

    def test_rows_that_come_after_the_error(self):
        two = fuzz.first_lines(self.case.answer, 2)
        self.expect("rows_after_error", wrong=lambda r: r.get("hits") and r.update(stdout=two, rows=2))

    def test_some_operators_return_what_they_have_and_then_the_error(self):
        """The partitions of a join are read before its rows are put in order. A set operation, or the
        DISTINCT that it needs, keeps the error of its input for when its own rows are out."""
        for shape in ("join_number", "except_all_text"):
            case = self.with_fault("read", "fail", "last", shape=shape, b=B)
            two = fuzz.first_lines(case.answer, 2)
            self.expect(case=case, wrong=lambda r: r.get("hits") and r.update(stdout=two, rows=2))
            # These rows are the first of the answer all the same, and the error does come.
            wrong = two.splitlines(keepends=True)[0] + "{}\n"
            self.expect(
                "wrong_prefix", case=case, wrong=lambda r: r.get("hits") and r.update(stdout=wrong, rows=2)
            )
            self.expect("hidden_error", case=case, wrong=lambda r: r.get("hits") and r.update(error=None))

    def test_a_short_transfer_is_not_seen_outside(self):
        for action in ("short", "interrupt"):
            case = self.with_fault("write", action)
            self.expect(case=case)
            self.expect(
                "not_retried", case=case, wrong=lambda r: r.get("hits") and r["hits"][0].update(calls=1)
            )
            self.expect(
                "unexpected_error", case=case, wrong=lambda r: r.get("hits") and r.update(error="error: x")
            )
            self.expect("wrong_answer", case=case, wrong=lambda r: r.get("hits") and r.update(stdout=""))

    def test_zeros_in_a_file_are_never_a_value(self):
        case = self.with_fault("read", "hole")
        self.expect(case=case)
        self.expect("hidden_error", case=case, wrong=lambda r: r.get("hits") and r.update(error=None))
        zeros = {"error": None, "stdout": '{"k":0}\n'}
        self.expect(
            "hidden_error", "wrong_prefix", case=case, wrong=lambda r: r.get("hits") and r.update(zeros)
        )
        for text in ("a row has the wrong number of columns", "failed to fill whole buffer"):
            self.expect("wrong_error", case=case, wrong=lambda r: r.get("hits") and r.update(error=text))

    def test_a_run_that_nobody_disturbs(self):
        # All others are held against this one.
        others = ("control_differs", "not_restored")
        self.expect("unexpected_error", *others, wrong=change(error="error: x"), only="before")
        self.expect("wrong_answer", *others, wrong=change(stdout="{}\n"), only="before")
        self.expect("other_work", wrong=change(is_same_work=False), only="before")

    def test_the_query_after_a_fault_has_to_work_again(self):
        self.expect("not_restored", "unexpected_error", wrong=change(error="error: x"), only="after")
        self.expect("not_restored", "wrong_answer", wrong=change(stdout=""), only="after")
        self.expect("other_work", wrong=change(is_same_work=False), only="after")
        self.expect("hit_without_fault", wrong=change(hits=[{}]), only="after")

    # What is left

    def test_everything_that_a_query_can_leave_behind(self):
        open_one = {"begun": 2, "ended": 1}
        for name, value, kind in (
            ("charged", 1, "left_charge"),
            ("trackers", 1, "left_tracker"),
            ("waiting_for_memory", 1, "left_waiter"),
            ("released_too_much", 1, "released_too_much"),
            ("files", open_one, "left_file"),
            ("threads", open_one, "left_thread"),
            ("waits", {"room": open_one}, "left_wait:room"),
            ("descriptors", [4, 5], "left_descriptor"),
        ):
            for step in ("before", "fault", "control", "after", "ending"):
                self.expect(kind, wrong=set_left(name, value), only=step)

    def test_a_thread_that_the_system_still_has(self):
        self.expect("left_os_thread", wrong_run=lambda run: replace(run, os_threads=(1, 2)))

    def test_a_process_that_does_not_end_as_it_should(self):
        for problem in ("timeout", "crash", "tool_error"):
            stopped = lambda run: replace(run, reports=run.reports[:1], problem=problem, stderr="why")  # noqa: E731
            outcome = fuzz.evaluate(self.case, Engine(wrong_run=stopped))
            self.assertEqual({failure.kind for failure in outcome.failures}, {problem})
            # It is the step after the last one that was reported.
            self.assertEqual({failure.step for failure in outcome.failures}, {"fault", "after"})
        self.expect("tool_error", wrong_run=lambda run: replace(run, reports=run.reports[:-1]))
        self.expect("tool_error", wrong_run=lambda run: replace(run, reports=()))

    # A refused charge

    def test_a_refusal_that_the_operator_does_not_notice(self):
        case = self.with_fault("reserve", "refuse", "last")
        self.expect(case=case)
        self.expect("refusal_ignored", case=case, wrong=lambda r: r.get("hits") and r.update(after=[]))
        first = self.with_fault("reserve", "refuse", "first")
        answer = case.answer
        self.expect(
            "refusal_ignored",
            case=first,
            wrong=lambda r: (
                r.get("hits")
                and r.update(error=None, stdout=answer, rows=3)
                or r.get("hits")
                and r["hits"][0].update(rows=3)
            ),
        )

    def test_a_refusal_that_ends_a_query_that_could_go_on(self):
        case = self.with_fault("reserve", "refuse", "last")
        error = f"error: {fuzz.BUDGET_ERROR}"
        self.expect(
            "not_recovered", case=case, wrong=lambda r: r.get("hits") and r.update(error=error, stdout="")
        )
        self.expect("wrong_answer", case=case, wrong=lambda r: r.get("hits") and r.update(stdout=""))
        self.expect(
            "unknown_function", case=case, wrong=lambda r: r.get("hits") and r["hits"][0].update(site="x::y")
        )

    def test_a_partition_of_a_join_has_to_be_divided_before_it_is_given_up(self):
        case = self.with_fault("reserve", "refuse", "last", shape="join_number", b=B)
        site = "batch_hash_join/table::build_in_with_plan"

        def refused(after, error):
            def wrong(report):
                if report.get("hits"):
                    report["hits"][0]["site"] = site
                    report.update(after=after, error=error, **({"stdout": "", "rows": 0} if error else {}))

            # Only the side that spills has partitions.
            engine = Engine(wrong=wrong)
            outcome = fuzz.evaluate(case, engine)
            return {failure.kind for failure in outcome.failures if failure.side == "below"}

        error = f"error: {fuzz.BUDGET_ERROR}"
        self.assertEqual(refused([{"kind": "create"}], None), set())
        self.assertEqual(refused([{"kind": "create"}], error), set())
        self.assertEqual(refused([], error), {"not_recovered"})
        self.assertEqual(refused([], None), {"refusal_ignored"})

    # Boundaries

    def test_both_sides_with_the_same_strategy(self):
        for case, fields in (
            (self.case, {"created": 0}),
            (self.case, {"created": 1}),
            (case_of("distinct_text", "hash_spill"), {"created": 0}),
            (case_of("sort_text", "fan_in", spill_rows=3), {"merges": [{"runs": 4, "fan_in": 4}]}),
            (case_of("sort_text", "fan_in", spill_rows=3), {"created": 1}),
            (case_of("stream", "chunked", threads=4), {"operators": ["source ChunkedStream, 2 workers"]}),
            (case_of("stream", "chunked", threads=4), {"operators": []}),
            (
                case_of("stream", "workers", threads=4, worker=3),
                {"operators": ["source JsonFile, 3 workers"]},
            ),
        ):
            found = kinds_of(case, Engine(wrong=change(**fields), only="before"))
            self.assertTrue(
                found and all(kind.startswith("boundary_lost") for kind in found), (fields, found)
            )

    def test_a_reservation_that_is_one_byte_off(self):
        case = case_of("group_sum", "reservation", Fault("reserve", "refuse"), budget=131_071)
        self.expect(case=case)
        self.expect(
            "boundary_lost:refusal",
            case=case,
            wrong=lambda r: r.get("first_refusal") and r["first_refusal"].update(bytes=11),
        )

        class Generous(Engine):
            """One byte more than the budget is not refused."""

            def clean(self, case, side, name):
                return super().clean(case, replace(side, fails=False), name)

        found = kinds_of(case, Generous())
        self.assertLessEqual({"hidden_error", "boundary_lost:refusal"}, found)

        class Mean(Engine):
            """What needs its whole budget is refused."""

            def clean(self, case, side, name):
                return super().clean(case, replace(side, fails=side.name in ("below", "at")), name)

        self.assertLessEqual({"unexpected_error", "boundary_lost:peak"}, kinds_of(case, Mean()))

    def test_a_peak_that_cannot_be_measured(self):
        case = case_of("group_sum", "reservation", Fault("reserve", "refuse"), budget=131_071)
        self.expect("no_peak", case=case, wrong=change(refused=1), only="before")

    # A reader that goes away

    def test_a_reader_that_goes_away(self):
        self.expect("wrong_prefix", wrong=change(stdout=""), only="ending")
        self.expect("unexpected_error", wrong=change(error="error: x"), only="ending")
        cut = replace(self.case, ending=("bytes", 7))
        self.expect(case=cut)
        self.expect("wrong_prefix", case=cut, wrong=change(stdout=self.case.answer[:9]), only="ending")
        self.expect("hidden_error", case=cut, wrong=change(error=None), only="ending")

    def test_how_queries_end_is_seen_and_not_asked_for(self):
        endings = fuzz.evaluate(self.case, Engine()).counts.endings
        self.assertEqual(set(endings), {"complete", "error after rows", "reader left"})
        stream = case_of(
            "stream",
            "workers",
            Fault("reserve", "refuse", lane=("morsel", 0)),
            threads=4,
            worker=3,
            ending=("rows", 1),
        )
        self.assertIn("cancelled scan", fuzz.evaluate(stream, Engine()).counts.endings)


# --- The program -----------------------------------------------------------------------------------


class Programs(unittest.TestCase):
    """Scripts stand in for the runner."""

    def run_script(self, body, timeout=20.0, steps=2, **env):
        with tempfile.TemporaryDirectory() as name:
            directory = Path(name)
            script = directory / "runner"
            script.write_text(
                f"#!{sys.executable}\nimport json, os, sys, time\ncase = json.load(sys.stdin)\n{body}\n"
            )
            script.chmod(script.stat().st_mode | stat.S_IXUSR)
            with mock.patch.dict("os.environ", env):
                execute = fuzz.Runner(script, directory, timeout, 2)
            case = case_of("join_star", b=B)
            tables = execute.tables(case)
            side = model.sides(case)[0]
            run = execute(case, side, tables, [{"name": f"step {number}"} for number in range(steps)])
            execute.close(tables)
            self.assertEqual([path.name for path in directory.iterdir()], ["runner"])
            return run

    def test_the_runner_gets_the_case_and_no_hook_of_the_caller(self):
        body = (
            "hooks = {name: held for name, held in os.environ.items() if name.startswith('LOGQ_')}\n"
            "print(json.dumps(dict(case=case, hooks=hooks, b=open(case['tables']['b']).readline())))"
        )
        run = self.run_script(body, LOGQ_SORT_RUN_ROWS="1", LOGQ_SPILL_JOIN_ROWS="77")
        (held,) = run.reports
        self.assertEqual(held["hooks"], {"LOGQ_SPILL_JOIN_ROWS": "2"})
        self.assertEqual(set(held["case"]), {"sql", "tables", "threads", "budget", "steps"})
        self.assertEqual(held["b"], '{"bid":7,"bk":2,"bs":"x"}\n')

    def test_a_program_that_hangs_is_stopped_and_what_it_said_is_kept(self):
        body = "print('{\"step\": \"step 0\"}', flush=True)\nprint('why', file=sys.stderr, flush=True)\ntime.sleep(60)"
        run = self.run_script(body, timeout=1.5)
        self.assertEqual((run.problem, run.reports, run.stderr), ("timeout", ({"step": "step 0"},), "why\n"))

    def test_a_program_that_ends_early(self):
        self.assertEqual(self.run_script("os.abort()").problem, "crash")
        self.assertEqual(self.run_script("sys.exit(1)").problem, "tool_error")
        self.assertEqual(self.run_script("print('no JSON')").problem, "tool_error")

    def test_the_last_line_has_the_threads(self):
        self.assertEqual(self.run_script("print('{\"os_threads\": [1, 2]}')").os_threads, (1, 2))


class Tool(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.out = Path(directory.name) / "out"

    def run_tool(self, *arguments, engine=None):
        text = io.StringIO()
        with mock.patch.object(fuzz, "Runner", lambda *_: engine or Engine()):
            with contextlib.redirect_stdout(text), contextlib.redirect_stderr(text):
                try:
                    status = fuzz.main(["--runner", sys.executable, *map(str, arguments)])
                except SystemExit as exc:
                    status = exc.code
        return status, text.getvalue()

    def summary(self):
        return json.loads((self.out / "summary.json").read_text(encoding="utf-8"))

    def test_a_right_engine_passes_with_everything_covered(self):
        status, text = self.run_tool("--cases", 100, "--out", self.out)
        self.assertEqual(status, 0, text)
        held = self.summary()
        self.assertEqual((held["failed"], held["not_covered"]), ([], []))
        self.assertEqual(held["left_nothing"], held["queries"])
        for name in ("hits", "beyond_the_last_event"):
            self.assertTrue(
                all(held[name][f"{kind} {action}"] for kind in KINDS for action in KINDS[kind]), name
            )
        self.assertEqual(set(held["boundaries"]), {f"{one}/{two}" for one, two, _ in model.SCENARIOS})
        self.assertEqual(
            [side["side"] for side in held["boundaries"]["sort/fan_in"]["sides"]], ["below", "at", "above"]
        )

    def test_too_few_cases_fail(self):
        status, text = self.run_tool("--cases", 3)
        self.assertEqual(status, 1)
        self.assertIn("not covered: ", text)

    def test_a_kind_that_never_hits_is_not_covered(self):
        class Silent(Engine):
            def step(self, case, side, step):
                for report in super().step(case, side, step):
                    if step.get("fault", {}).get("kind") == "read" and case.operator == "setop":
                        report = {"step": step["name"], "reachable": 0}
                    yield report

        with mock.patch.object(fuzz.Judge, "reachable", lambda *_: None):
            status, text = self.run_tool("--cases", 100, engine=Silent())
        self.assertEqual(status, 1)
        self.assertIn("not covered: setop read\n", text)

    def test_every_event(self):
        status, text = self.run_tool("--every-event", "--out", self.out)
        self.assertEqual(status, 0, text)
        held = self.summary()
        self.assertEqual(held["cases"], len(model.SWEEPS))
        # On the side that spills, each of the transfers failed in each way.
        self.assertEqual(held["hits"]["write short"] % TRANSFERS, 0)

    def one_failure(self):
        """An engine that swallows an error, and the file of its first case."""

        def swallows(report):
            if report.get("hits") and report["fault"] == {"kind": "create", "nth": 1, "action": "fail"}:
                report.update(error=None)

        engine = Engine(swallows)
        index = next(i for i, case in enumerate(cases_of(42, 100)) if case.faults[0].kind == "create")
        status, text = self.run_tool("--index", index, "--out", self.out, "--shrink", engine=engine)
        self.assertEqual(status, 1, text)
        return engine, text

    def test_a_defect_is_saved_replayed_and_reduced(self):
        engine, text = self.one_failure()
        self.assertIn("hidden_error", text)
        for name in ("first.json", "first.min.json"):
            status, again = self.run_tool("--replay", self.out / name, engine=engine)
            self.assertEqual((status, "fails as recorded" in again), (1, True), again)
            status, again = self.run_tool("--replay", self.out / name)
            self.assertEqual((status, "passes now" in again), (0, True), again)
        first, small = (
            json.loads((self.out / name).read_text()) for name in ("first.json", "first.min.json")
        )
        self.assertTrue(small["reduction"]["same_failure"])
        for name in ("operator", "boundary"):
            self.assertEqual(first["case"][name], small["case"][name])
        self.assertLess(small["reduction"]["after"]["rows"], small["reduction"]["before"]["rows"])
        self.assertEqual(small["reduction"]["original"], f"case-{first['case']['index']}.json")

    def test_an_artifact_holds_what_a_reader_needs(self):
        self.one_failure()
        held = json.loads((self.out / "first.json").read_text())
        for name in (
            "commit",
            "changed",
            "logq",
            "runner_sha256",
            "case",
            "expected",
            "failures",
            "hits",
            "sides",
        ):
            self.assertIn(name, held)
        case = held["case"]
        self.assertTrue(case["sql"] and case["tables"]["a"] and case["faults"])
        for side in held["sides"][:3]:
            self.assertEqual(
                {"budget", "settings", "steps", "stderr", "reports", "exit", "os_threads"} - set(side), set()
            )
            self.assertEqual(side["reports"][0]["left"]["charged"], 0)
        prints = [
            report["fingerprint"]
            for side in held["sides"]
            for report in side["reports"]
            if "fingerprint" in report
        ]
        self.assertEqual({(one["kind"], one["nth"]) for one in prints}, {("create", 1)})

    def test_files_of_others_are_left_alone(self):
        self.out.mkdir()
        (self.out / "case-1.json").write_text('{"format": "other"}')
        status, text = self.run_tool("--cases", 1, "--out", self.out)
        self.assertEqual(status, 2, text)
        self.assertEqual((self.out / "case-1.json").read_text(), '{"format": "other"}')

    def test_wrong_arguments(self):
        for arguments in (
            ("--cases", 0),
            ("--cases", -1),
            ("--index", -1),
            ("--timeout", 0),
            ("--jobs", 0),
            ("--shrink",),
            ("--index", 1, "--cases", 2),
            ("--replay", self.out / "none.json"),
        ):
            self.assertEqual(self.run_tool(*arguments)[0], 2, arguments)
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as raised:
            fuzz.main(["--runner", str(self.out / "none")])
        self.assertEqual(raised.exception.code, 2)

    def test_a_replay_takes_nothing_but_names_and_numbers_from_its_file(self):
        self.one_failure()
        right = json.loads((self.out / "first.json").read_text())
        path = self.out.parent / "changed.json"

        def refused(change):
            held = copy.deepcopy(right)
            change(held)
            path.write_text(json.dumps(held))
            ran = []
            engine = Engine()
            engine.tables = lambda case: ran.append(case)
            status, text = self.run_tool("--replay", path, engine=engine)
            self.assertEqual((status, ran), (2, []), text)

        def in_case(**fields):
            return lambda held: held["case"].update(fields)

        fault = right["case"]["faults"][0]
        for changed in (
            lambda held: held.update(format="other"),
            lambda held: held.update(version=99),
            lambda held: held.pop("case"),
            lambda held: held.pop("failures"),
            in_case(sql="select * from a"),
            in_case(shape="../x"),
            in_case(boundary="none"),
            in_case(runner="/bin/sh"),
            in_case(threads=0),
            in_case(threads=10_000),
            in_case(threads=True),
            in_case(budget=-1),
            in_case(budget="1"),
            in_case(ending=["shell", 1]),
            in_case(faults=[]),
            in_case(faults=[dict(fault, kind="delete")]),
            in_case(faults=[dict(fault, action="refuse")]),
            in_case(faults=[dict(fault, at=3)]),
            in_case(faults=[dict(fault, lane=["thread", 1])]),
            in_case(faults=[dict(fault, path="/etc/passwd")]),
            in_case(tables={"a": [], "b": [], "c": []}),
            in_case(tables={"a": "/etc/passwd", "b": []}),
            in_case(tables={"a": [[1, 2, 3]], "b": []}),
        ):
            refused(changed)

        # What the file says about programs, settings and answers is not used.
        held = copy.deepcopy(right)
        held.update(runner="/bin/sh", expected="other")
        held["sides"][0]["settings"] = {"PATH": "/tmp"}
        path.write_text(json.dumps(held))
        self.assertEqual(self.run_tool("--replay", path)[0], 0)
        self.assertEqual(self.run_tool("--replay", path, "--seed", 1)[0], 2)


class Shrinking(unittest.TestCase):
    def setUp(self):
        self.case = model.generate(42, 0)

    def test_every_candidate_is_smaller_and_still_has_its_boundary(self):
        for index in range(0, len(model.SCENARIOS), 7):
            seen = []
            case = model.generate(137, index)

            def record(candidate):
                seen.append(candidate)
                return "same"

            reduction = shrink(case, "same", record, 400)
            last = case
            for candidate in seen:  # each of them is taken
                self.assertLess(size(candidate), size(last))
                model.check(candidate)
                self.assertEqual((candidate.shape, candidate.boundary), (case.shape, case.boundary))
                ways = [(fault.kind, fault.action) for one in (candidate, case) for fault in one.faults]
                self.assertEqual(len(set(ways)), 1)
                last = candidate
            self.assertEqual(
                (reduction.case, reduction.attempts, reduction.complete), (last, len(seen), True)
            )

    def test_the_smallest_case_that_still_fails(self):
        # An engine that cannot sort the text t3, and only if the last write is short.
        case = case_of("sort_text", "rows", Fault("write", "short", "last"), ending=("rows", 2))

        class Wrong(Engine):
            def failed(self, case, side, clean, aim, nth, count):
                held = super().failed(case, side, clean, aim, nth, count)
                if held["hits"] and nth == count and "t3" in clean["stdout"]:
                    held["stdout"] = clean["stdout"].replace("t3", "t4")
                return held

        def signature_of(case):
            return fuzz.signature(fuzz.evaluate(case, Wrong()))

        wanted = signature_of(case)
        self.assertIn(("below", "fault", "wrong_answer"), wanted[-1])
        found = shrink(case, wanted, signature_of, 500)
        self.assertTrue(found.complete)
        # Three rows are the least for a boundary of rows.
        self.assertEqual((len(found.case.a), found.case.ending), (3, None))
        self.assertEqual(sum("t3" in row.s for row in found.case.a), 1)
        # The event is looked for again, and the first one does not fail.
        self.assertEqual(found.case.faults[0].at, "last")
        self.assertEqual(signature_of(found.case), wanted)

    def test_a_case_that_fails_in_another_way_or_on_another_side_is_not_taken(self):
        case = case_of("sort_text")
        found = shrink(case, "one way", lambda _: "another", 1000)
        self.assertEqual((found.case, found.accepted, found.complete), (case, 0, True))
        base = fuzz.Outcome(case, (), (fuzz.Failure("below", "fault", "hidden_error", ""),), fuzz.Counts())
        for other in (
            replace(base, failures=(fuzz.Failure("at", "fault", "hidden_error", ""),)),
            replace(base, failures=(fuzz.Failure("below", "after", "hidden_error", ""),)),
            replace(base, failures=(fuzz.Failure("below", "fault", "wrong_error", ""),)),
            replace(base, case=case_of("sort_text", "rows", Fault("write", "zero"))),
            replace(base, case=case_of("distinct_text")),
        ):
            self.assertNotEqual(fuzz.signature(base), fuzz.signature(other))

    def test_the_number_of_runs_is_bounded(self):
        runs = []
        found = shrink(self.case, "same", lambda case: runs.append(case) or "same", 5)
        self.assertEqual((len(runs), found.attempts, found.complete), (5, 5, False))


class Defects(unittest.TestCase):
    def test_every_defect_still_fits_the_source(self):
        """Without a build. fault_boundary_mutants.py builds them and checks that they are found."""
        files = {change[0] for mutant in mutants.MUTANTS.values() for change in mutant.changes}
        for file in files:
            text = (mutants.ROOT / file).read_text(encoding="utf-8")
            self.assertNotEqual(mutants.mutated(file, text), text)
        for name, mutant in mutants.MUTANTS.items():
            for change_of in mutant.changes:
                self.assertTrue(f'"{name}"' in change_of[2], name)

    def test_there_is_a_defect_for_what_the_judge_has_to_see(self):
        found = {mutant.finds for mutant in mutants.MUTANTS.values()}
        needed = {
            "missed_hit",
            "hidden_error",
            "wrong_prefix",
            "left_charge",
            "left_file",
            "left_thread",
            "timeout",
        }
        self.assertLessEqual(needed, found)

    def test_the_kept_cases_can_be_read_and_pass_on_a_right_engine(self):
        paths = sorted(FIXTURES.glob("*.json"))
        self.assertTrue(paths)
        for path in paths:
            case, recorded = fuzz.load_artifact(path)
            self.assertTrue(recorded[-1], path.name)
            self.assertEqual(kinds_of(case, Engine()), set(), path.name)


if __name__ == "__main__":
    unittest.main()
