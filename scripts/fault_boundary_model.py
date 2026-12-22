"""Queries whose operators spill, on both sides of a boundary, with one event that fails.

A case is a query, the rows of its tables, a boundary and a fault. The answer is worked out here from the
rows, never by an engine. A boundary is one number: `sides` gives the same query with that number one
below, at and one above the point where the engine changes its strategy, says what has to differ, and
changes nothing else.

  rows         the test hook that makes an operator spill after so many rows, groups or keys
  fan_in       the runs that a sort merges at a time, against the runs that it has
  hash_spill   the smallest budget with which a hash operator or a top-N spills: 128 KiB
  reservation  the budget against the most that the query charges, which has to be measured first. With
               one byte less a hash operator below 128 KiB fails, and so does a sort without room for
               the buffers of a merge of two runs
  chunked      the smallest budget for the parallel scan of a compressed file: 2 MiB
  workers      the budget with which a parallel scan has one worker more

`after_refusal` is the contract of the budget: what a refused charge has to lead to, by the function that
asked and by what its reservation held. Requires Python 3.9+.
"""

import gzip
import json
import random
from collections import Counter
from dataclasses import dataclass, replace
from typing import Callable, Dict, List, NamedTuple, Optional, Sequence, Tuple

KIB, MIB = 1024, 1024 * 1024
MIN_HASH_SPILL_BUDGET = 128 * KIB
MIN_CHUNKED_STREAM_BUDGET = 2 * MIB
STREAMING_WORKER_BUDGET, AGGREGATE_WORKER_BUDGET, TOP_N_WORKER_BUDGET = MIB, 512 * KIB, 256 * KIB

TABLES = ("a", "b")
OPERATORS = ("sort", "top_n", "group", "distinct", "join", "setop", "stream")
SPILLING = OPERATORS[:-1]
BOUNDARIES = ("rows", "fan_in", "hash_spill", "reservation", "chunked", "workers")
PARALLEL = ("chunked", "workers")
MAX_ANSWER = 1024 * 1024  # a join has a row for every pair
SIDES = {"below": -1, "at": 0, "above": 1}
KINDS = {
    "create": ("fail",),
    "write": ("fail", "short", "interrupt", "zero"),
    "read": ("fail", "truncate", "hole", "interrupt", "short", "zero"),
    "reserve": ("refuse",),
}
# These may return rows after an event failed, and before its error: the ones that they had found.
HANDS_ON_FIRST = ("join", "setop")
FATAL = ("fail", "zero", "truncate", "hole")
POSITIONS = ("first", "middle", "last")
HOOKS = {
    "sort": "LOGQ_SORT_RUN_ROWS",
    "group": "LOGQ_SPILL_GROUP_ROWS",
    "distinct": "LOGQ_SPILL_DISTINCT_ROWS",
    "join": "LOGQ_SPILL_JOIN_ROWS",
    "setop": "LOGQ_SPILL_SETOP_ROWS",
}
FAN_IN = "LOGQ_SORT_FAN_IN"
SETTINGS = (*HOOKS.values(), FAN_IN, "LOGQ_PARALLEL_SCAN_MIN_BYTES")


class Invalid(ValueError):
    """Not a case that has the boundary it is for."""


class Row(NamedTuple):
    id: int
    k: int
    s: str


Rows = Sequence[Row]


# --- Queries and their answers -------------------------------------------------------------------


@dataclass(frozen=True)
class Shape:
    """A query. `answer` has the rows in the order in which logq has to return them."""

    operator: str
    sql: str
    answer: Callable[[Rows, Rows], List[dict]]
    # What the hook of the operator counts: rows, groups or keys that it has to hold.
    held: Callable[[Rows, Rows], int]
    # Bytes of text that it has to hold, at the least.
    text: Callable[[Rows, Rows], int] = lambda a, b: 0
    in_batches: bool = True
    # One group alone can be put aside: its aggregates keep every value, or a set of them.
    splits_a_group: bool = False
    # The hook looks when a row is in, and not at what is there before the next one.
    counts_the_new_row: bool = False
    key: str = ""  # of a join
    # What each worker of a parallel scan has to have.
    worker_budget: int = STREAMING_WORKER_BUDGET


def _first(values) -> list:
    """Each value once, where it stands first."""
    return list(dict.fromkeys(values))


def _groups(rows: Rows, key: Callable) -> Dict[object, List[Row]]:
    found: Dict[object, List[Row]] = {}
    for row in rows:
        found.setdefault(key(row), []).append(row)
    return found


def _pairs(a: Rows, b: Rows, key: str) -> List[Tuple[Row, Row]]:
    matches = _groups(b, lambda row: getattr(row, key))
    return [(left, right) for left in a for right in matches.get(getattr(left, key), ())]


def _median(values) -> object:
    """PERCENTILE_DISC(0.5): the first value that has half of them up to it."""
    ordered = sorted(values)
    return next((value for number, value in enumerate(ordered, 1) if 2 * number >= len(ordered)), None)


def _setop(a: Rows, b: Rows, key: Callable, keeps_matches: bool, every: bool) -> list:
    """EXCEPT, or INTERSECT if `keeps_matches`. With ALL, a row of `b` stands for one row of `a`."""
    if not every:
        right = {key(row) for row in b}
        return _first(key(row) for row in a if (key(row) in right) == keeps_matches)
    counts, kept = Counter(key(row) for row in b), []
    for row in a:
        is_match = counts[key(row)] > 0
        counts[key(row)] -= is_match
        if is_match == keeps_matches:
            kept.append(key(row))
    return kept


def _distinct_sums(texts: set, numbers: set) -> dict:
    total = sum(numbers) if numbers else None
    return {"n": len(texts), "t": total, "m": total / len(numbers) if numbers else None}


def _text(rows: Rows) -> int:
    return sum(len(row.s) for row in rows)


def _distinct_text(rows: Rows) -> int:
    return sum(map(len, {row.s for row in rows}))


SHAPES: Dict[str, Shape] = {
    "sort_text": Shape(
        "sort",
        "select id, s from a order by s, id",
        lambda a, b: [{"id": r.id, "s": r.s} for r in sorted(a, key=lambda r: (r.s, r.id))],
        lambda a, b: len(a),
        lambda a, b: _text(a),
    ),
    "sort_descending": Shape(
        "sort",
        "select id, k from a order by k desc, id",
        lambda a, b: [{"id": r.id, "k": r.k} for r in sorted(a, key=lambda r: (-r.k, r.id))],
        lambda a, b: len(a),
    ),
    "sort_star": Shape(
        "sort",
        "select * from a order by s, id",
        lambda a, b: [r._asdict() for r in sorted(a, key=lambda r: (r.s, r.id))],
        lambda a, b: len(a),
        lambda a, b: _text(a),
    ),
    "sort_top": Shape(
        "top_n",
        "select id, s from a order by s, id limit 60",
        lambda a, b: [{"id": r.id, "s": r.s} for r in sorted(a, key=lambda r: (r.s, r.id))[:60]],
        lambda a, b: min(len(a), 60),
        lambda a, b: _text(sorted(a, key=lambda r: (r.s, r.id))[:60]),
        worker_budget=TOP_N_WORKER_BUDGET,
    ),
    "group_sum": Shape(
        "group",
        "select k, count(*) as n, sum(id) as t from a group by k",
        lambda a, b: [
            {"k": k, "n": len(rows), "t": sum(r.id for r in rows)}
            for k, rows in _groups(a, lambda r: r.k).items()
        ],
        lambda a, b: len({r.k for r in a}),
        worker_budget=AGGREGATE_WORKER_BUDGET,
    ),
    "group_text": Shape(
        "group",
        "select s, min(id) as lo, max(id) as hi from a group by s",
        lambda a, b: [
            {"s": s, "lo": min(r.id for r in rows), "hi": max(r.id for r in rows)}
            for s, rows in _groups(a, lambda r: r.s).items()
        ],
        lambda a, b: len({r.s for r in a}),
        lambda a, b: _distinct_text(a),
        worker_budget=AGGREGATE_WORKER_BUDGET,
    ),
    # Grouped by (k, s) first and then by k.
    "group_distinct": Shape(
        "group",
        "select k, count(distinct s) as n from a group by k",
        lambda a, b: [
            {"k": k, "n": len({r.s for r in rows})} for k, rows in _groups(a, lambda r: r.k).items()
        ],
        lambda a, b: len({(r.k, r.s) for r in a}),
        lambda a, b: _distinct_text(a),
        worker_budget=AGGREGATE_WORKER_BUDGET,
    ),
    # Each group holds the set of its values.
    "group_sets": Shape(
        "group",
        "select k, count(distinct s) as n, sum(id) as t from a group by k",
        lambda a, b: [
            {"k": k, "n": len({r.s for r in rows}), "t": sum(r.id for r in rows)}
            for k, rows in _groups(a, lambda r: r.k).items()
        ],
        lambda a, b: len({r.k for r in a}),
        lambda a, b: _distinct_text(a),
        splits_a_group=True,
        worker_budget=AGGREGATE_WORKER_BUDGET,
    ),
    "group_median": Shape(
        "group",
        "select k, percentile_disc(0.5) within group (order by s asc) as m from a group by k",
        lambda a, b: [
            {"k": k, "m": _median(r.s for r in rows)} for k, rows in _groups(a, lambda r: r.k).items()
        ],
        lambda a, b: len({r.k for r in a}),
        lambda a, b: _text(a),
        splits_a_group=True,
    ),
    # Grouped by s first, and then the groups are counted.
    "distinct_count": Shape(
        "group",
        "select count(distinct s) as n from a",
        lambda a, b: [{"n": len({r.s for r in a})}],
        lambda a, b: len({r.s for r in a}),
        lambda a, b: _distinct_text(a),
        worker_budget=AGGREGATE_WORKER_BUDGET,
    ),
    # One row of aggregates, each with files of its own.
    "distinct_sums": Shape(
        "group",
        "select count(distinct s) as n, sum(distinct k) as t, avg(distinct k) as m from a",
        lambda a, b: [_distinct_sums({r.s for r in a}, {r.k for r in a})],
        lambda a, b: len(a),
        lambda a, b: _distinct_text(a),
        splits_a_group=True,
        counts_the_new_row=True,
    ),
    "median": Shape(
        "group",
        "select percentile_disc(0.5) within group (order by s asc) as m from a",
        lambda a, b: [{"m": _median(r.s for r in a)}],
        lambda a, b: len(a),
        lambda a, b: _text(a),
        splits_a_group=True,
        counts_the_new_row=True,
    ),
    "distinct_text": Shape(
        "distinct",
        "select distinct s from a",
        lambda a, b: [{"s": s} for s in _first(r.s for r in a)],
        lambda a, b: len({r.s for r in a}),
        lambda a, b: _distinct_text(a),
    ),
    "distinct_pair": Shape(
        "distinct",
        "select distinct k, s from a",
        lambda a, b: [{"k": k, "s": s} for k, s in _first((r.k, r.s) for r in a)],
        lambda a, b: len({(r.k, r.s) for r in a}),
        lambda a, b: _distinct_text(a),
    ),
    "distinct_star": Shape(
        "distinct",
        "select distinct * from a",
        lambda a, b: [r._asdict() for r in _first(a)],
        lambda a, b: len(set(a)),
        lambda a, b: _distinct_text(a),
        in_batches=False,
    ),
    "join_number": Shape(
        "join",
        "select a.id as x, b.s as y from a join b on a.k = b.k",
        lambda a, b: [{"x": x.id, "y": y.s} for x, y in _pairs(a, b, "k")],
        lambda a, b: len(b),
        lambda a, b: _text(b),
        key="k",
    ),
    "join_text": Shape(
        "join",
        "select a.id as x, b.id as y from a join b on a.s = b.s",
        lambda a, b: [{"x": x.id, "y": y.id} for x, y in _pairs(a, b, "s")],
        lambda a, b: len(b),
        lambda a, b: _text(b),
        key="s",
    ),
    "join_left": Shape(
        "join",
        "select a.id as x, b.s as y from a left join b on a.k = b.k",
        lambda a, b: [
            {"x": x.id, "y": y.s if y else None}
            for x in a
            for y in ([right for right in b if right.k == x.k] or [None])
        ],
        lambda a, b: len(b),
        lambda a, b: _text(b),
        key="k",
    ),
    # The rows of the right table that no row matched come last.
    "join_full": Shape(
        "join",
        "select a.id as x, b.s as y from a full join b on a.k = b.k",
        lambda a, b: (
            [
                {"x": x.id, "y": y.s if y else None}
                for x in a
                for y in ([right for right in b if right.k == x.k] or [None])
            ]
            + [{"x": None, "y": y.s} for y in b if y.k not in {x.k for x in a}]
        ),
        lambda a, b: len(b),
        lambda a, b: _text(b),
        key="k",
    ),
    "join_star": Shape(
        "join",
        "select * from a join b on a.k = b.bk",
        lambda a, b: [{**x._asdict(), "bid": y.id, "bk": y.k, "bs": y.s} for x, y in _pairs(a, b, "k")],
        lambda a, b: len(b),
        lambda a, b: _text(b),
        in_batches=False,
        key="k",
    ),
    "except_number": Shape(
        "setop",
        "select k from a except select k from b",
        lambda a, b: [{"k": k} for k in _setop(a, b, lambda r: r.k, False, False)],
        lambda a, b: len({r.k for r in b}),
    ),
    "except_all_text": Shape(
        "setop",
        "select s from a except all select s from b",
        lambda a, b: [{"s": s} for s in _setop(a, b, lambda r: r.s, False, True)],
        lambda a, b: len({r.s for r in b}),
        lambda a, b: _distinct_text(b),
    ),
    "intersect_pair": Shape(
        "setop",
        "select k, s from a intersect select k, s from b",
        lambda a, b: [{"k": k, "s": s} for k, s in _setop(a, b, lambda r: (r.k, r.s), True, False)],
        lambda a, b: len({(r.k, r.s) for r in b}),
        lambda a, b: _distinct_text(b),
    ),
    "except_star": Shape(
        "setop",
        "select * from a except select * from b",
        lambda a, b: [r._asdict() for r in _setop(a, b, lambda r: r, False, False)],
        lambda a, b: len(set(b)),
        lambda a, b: _distinct_text(b),
        in_batches=False,
    ),
    "stream": Shape(
        "stream",
        "select id, s from a where k >= 2",
        lambda a, b: [{"id": r.id, "s": r.s} for r in a if r.k >= 2],
        lambda a, b: 0,
    ),
}


# --- Cases ---------------------------------------------------------------------------------------


@dataclass(frozen=True)
class Fault:
    """Which event fails and how. `at` is first, middle, last, or `each` for a run of each of them."""

    kind: str
    action: str
    at: str = "first"
    lane: Optional[Tuple[str, int]] = None  # ("morsel" or "chunk", number)

    @property
    def is_fatal(self) -> bool:
        return self.action in FATAL


@dataclass(frozen=True)
class Case:
    seed: int
    index: int
    shape: str
    boundary: str
    a: Tuple[Row, ...]
    b: Tuple[Row, ...]
    faults: Tuple[Fault, ...]
    threads: int = 1
    budget: int = 256 * KIB  # unless it is the boundary
    # Rows for the hook of the operator where that is not the boundary, and 0 for no hook.
    spill_rows: int = 0
    # The worker whose budget is the boundary.
    worker: int = 0
    # How a reader that goes away does so: ("rows" or "bytes", number).
    ending: Optional[Tuple[str, int]] = None

    @property
    def query(self) -> Shape:
        return SHAPES[self.shape]

    @property
    def operator(self) -> str:
        return self.query.operator

    @property
    def sql(self) -> str:
        return self.query.sql

    @property
    def tables(self) -> Dict[str, bytes]:
        """The files. Compressed ones have no time in them, so that they depend on the case only."""
        names = ("bid", "bk", "bs") if self.shape == "join_star" else Row._fields
        files = {
            "a": to_lines(r._asdict() for r in self.a),
            "b": to_lines(dict(zip(names, r)) for r in self.b),
        }
        if self.boundary == "chunked":
            files["a"] = gzip.compress(files["a"], 6, mtime=0)
        return files

    @property
    def answer(self) -> str:
        return to_lines(self.query.answer(self.a, self.b)).decode()

    @property
    def held(self) -> int:
        return self.query.held(self.a, self.b)

    def is_reached(self, limit: int) -> bool:
        """Whether the hook of the operator makes it spill, if it is `limit`."""
        counts_the_new_row = self.operator == "sort" or self.query.counts_the_new_row
        return self.held >= limit if counts_the_new_row else self.held > limit


def to_lines(rows) -> bytes:
    return "".join(json.dumps(row, separators=(",", ":")) + "\n" for row in rows).encode()


# --- Boundaries ----------------------------------------------------------------------------------


@dataclass(frozen=True)
class Side:
    """The settings on one side of a boundary, and what the engine does with them. None: not said."""

    name: str
    budget: int
    settings: Tuple[Tuple[str, int], ...]
    spills: Optional[bool] = None
    fails: bool = False  # even without a fault, for want of memory
    peak: Optional[int] = None  # the most that is charged
    refused_at: Optional[int] = None  # what would have been charged with the first refused charge
    merge: Optional[Tuple[int, int]] = None  # runs, and how many of them the first pass reads at a time
    workers: Optional[int] = None
    is_chunked: Optional[bool] = None


def needs_peak(case: Case) -> bool:
    return case.boundary == "reservation"


def runs_of(case: Case) -> int:
    """Sorted runs of so many rows each, with what is left in one more."""
    return -(-len(case.a) // case.spill_rows)


def undivided(case: Case) -> Side:
    """What all sides have in common."""
    settings: Dict[str, int] = {}
    if case.boundary in PARALLEL:
        settings["LOGQ_PARALLEL_SCAN_MIN_BYTES"] = 1
    if case.spill_rows:
        settings[HOOKS[case.operator]] = case.spill_rows
    spills = case.is_reached(case.spill_rows) if case.spill_rows else None
    return Side("measure", case.budget, tuple(settings.items()), spills)


def sides(case: Case, peak: Optional[int] = None) -> List[Side]:
    """`peak` is what the query charges at most with the budget of the case (`needs_peak`)."""
    found = []
    for name, delta in SIDES.items():
        side = replace(undivided(case), name=name)
        if case.boundary == "rows":
            limit = case.held + delta
            hook = ((HOOKS[case.operator], limit),)
            side = replace(side, settings=(*side.settings, *hook), spills=case.is_reached(limit))
        elif case.boundary == "fan_in":
            runs = runs_of(case)
            hook = ((FAN_IN, runs + delta),)
            side = replace(side, settings=(*side.settings, *hook), merge=(runs, min(runs, runs + delta)))
        elif case.boundary == "hash_spill":
            budget = MIN_HASH_SPILL_BUDGET + delta
            side = replace(side, budget=budget, spills=delta >= 0, fails=delta < 0)
        elif case.boundary == "reservation":
            is_refused = delta < 0
            side = replace(
                side,
                budget=peak + delta,
                spills=case.operator == "sort",
                fails=is_refused,
                peak=None if is_refused else peak,
                refused_at=peak if is_refused else None,
            )
        elif case.boundary == "chunked":
            is_chunked = delta >= 0
            side = replace(side, budget=MIN_CHUNKED_STREAM_BUDGET + delta, is_chunked=is_chunked)
        else:
            each = case.query.worker_budget
            workers = case.worker - (delta < 0)
            workers = 0 if workers == 1 else workers  # one worker is no parallel scan
            side = replace(side, budget=case.worker * each + delta, workers=workers, is_chunked=False)
        found.append(side)
    return found


def check(case: Case) -> None:
    """Whether the case has its boundary at all. What the engine makes of it is seen when it runs."""

    def need(condition, what):
        if not condition:
            raise Invalid(what)

    need(case.faults, "nothing fails")
    held = case.held
    if case.boundary == "rows":
        need(held >= 3, "too little to hold")
        need(case.query.text(case.a, case.b) * 8 < case.budget, "it may spill for its size")
    elif case.boundary == "fan_in":
        need(case.operator == "sort" and case.spill_rows >= 2 and runs_of(case) >= 3, "too few runs")
    elif case.boundary == "hash_spill":
        need(case.operator in SPILLING[1:], "a full sort spills with any budget")
        need(case.query.text(case.a, case.b) > MIN_HASH_SPILL_BUDGET * 5 // 4, "it may fit")
        if case.operator == "join":
            # All rows of one key have to fit, since nothing can divide them.
            keys = _groups(case.b, lambda row: getattr(row, case.query.key))
            need(max(map(_text, keys.values())) <= 40 * KIB, "too much for one key")
    elif case.boundary == "reservation":
        need(held >= 1, "nothing to hold")
        if case.operator == "sort":
            need(case.spill_rows >= 2 and runs_of(case) >= 2, "nothing to merge")
            need(case.query.text(case.a, case.b) <= 2 * KIB, "the rows need more than the merge")
    elif case.boundary == "workers":
        need(2 <= case.worker <= case.threads, "no such worker")
    need(len(case.answer) <= MAX_ANSWER, "too long an answer")
    if case.boundary in PARALLEL:
        need(case.threads >= 2 and case.a, "nothing to share")
        need(not case.spill_rows or held > case.spill_rows, "it does not spill")


def empty(case: Case) -> Case:
    """The same case without a row: no boundary is reached, and no file is made."""
    return replace(case, a=(), b=())


# --- What a refused charge leads to ----------------------------------------------------------------

FAILS = "fails"  # the query ends with the error of the budget
ASIDE = "aside"  # the operator writes what it holds, or what was refused, to a file
SPLITS = "splits"  # the partition is divided once more
AGAIN = "again"  # it asks once more, or goes on with one item that is not charged
SKIPS = "skips"  # the item goes on
SPLITS_OR_FAILS = "splits or fails"  # it is divided, and only if it has a single key the query ends

# Tables that can be put aside once there is something in them.
TABLES_THAT_SPILL = {
    "batch_distinct::next_batch",
    "batch_hash_join/table::build_or_spill_with_tracker",
    "setop_spill::insert_key",
    "stream/setop::next",
}
# These write what was refused as it is, so they need not hold anything.
WRITERS = {
    "batch_orderby::consume_into_runs",
    "columnar_top_n::push_batch_from_or_spill_at",
    "stream/join::build",
}
# One partition, which is charged key by key. With one key only there is nothing to divide.
PARTITIONS_BY_KEY = {
    "batch_distinct::dedup_spilled_partition",
    "batch_groupby/ungrouped_spill::count_distinct_partition",
    "batch_groupby/ungrouped_spill::dedup_num_partition",
    "setop_spill::eval_spilled_setop_partition",
    "stream/setop::try_dedup_row_distinct_partition",
}
# The same, charged row by row or as a whole.
PARTITIONS_BY_ROW = {
    "batch_hash_join/index::build_int64",
    "batch_hash_join/table::build_in_with_plan",
    "stream/join::try_load_right_partition",
}
MERGED_GROUPS = "batch_groupby/spill::try_merge_partition_in_memory"
# One group, by the type of its key.
GROUPS = (
    "batch_groupby/state::find_or_insert",
    "batch_groupby/state::find_or_insert_i64",
    "batch_groupby/state::find_or_insert_utf8",
)
AGGREGATES = "batch_groupby/mod::update_charge"
# The values of a percentile, once it has a file. They go there together, as a sorted run.
PERCENTILE = "batch_groupby/ungrouped_spill::push_value"
# What has to be there for the query to go on.
NEEDED = {
    "batch_groupby/state::finish",
    "batch_groupby/state::merge",
    "batch_groupby/state::new",
    "sort_spill::into_merge",
}
# Items in flight, for which there is room as soon as the ones before them are gone.
IN_FLIGHT = {
    "batch_orderby::consume_column_top_n",
    "pipeline/chunked::grow",
    "pipeline/planner::extract_pipeline",
    "pipeline/streaming_sink::reserve",
    "pipeline/top_n_sink::reserve_worker_batch",
}
SKIPPED = {"batch_project::charge_output"}
# With 1 MiB or more these ask for a whole chunk first, and then for what they need.
IN_CHUNKS = {*GROUPS, AGGREGATES, MERGED_GROUPS}


def chunk_bytes(budget: int) -> int:
    return min(budget // 256, 64 * KIB) if budget >= MIB else 0


def after_refusal(case: Case, side: Side, hit: dict, owner: dict, has_spilled: bool) -> Optional[str]:
    """What the refused charge `hit` has to lead to, or None for a function that nobody has declared.

    `owner` is what its reservation has been charged: `before`, by function, and `after`, by the same
    function. `has_spilled` says whether the run without a fault made a file.
    """
    site = hit["site"]
    before = owner["before"]
    own, later = before.get(site, 0), owner["after"]
    groups = sum(before.get(name, 0) for name in GROUPS)
    may_spill = case.operator == "sort" or side.budget >= MIN_HASH_SPILL_BUDGET
    if site in IN_CHUNKS and hit["bytes"] == chunk_bytes(side.budget):
        return AGAIN
    if site in NEEDED:
        return FAILS
    if site in IN_FLIGHT:
        return AGAIN
    if site in SKIPPED:
        return SKIPS
    if site in WRITERS:
        return ASIDE if may_spill else FAILS
    if site == "batch_distinct::next_batch" and owner["rank"] == 2:
        return ASIDE if may_spill else FAILS  # the batch that it hands out, next to the table
    if site in TABLES_THAT_SPILL:
        return ASIDE if may_spill and own else FAILS
    if site in GROUPS:
        return ASIDE if may_spill and groups else FAILS
    if site == AGGREGATES and MERGED_GROUPS not in before:
        # A row that is counted already stays in its group, which needs another one beside it.
        return ASIDE if may_spill and (groups >= 2 or case.query.splits_a_group) else FAILS
    if site in (AGGREGATES, MERGED_GROUPS):
        # The first charge of a merge is for the empty table.
        charges = own + later + 1 if site == MERGED_GROUPS else before[MERGED_GROUPS]
        return SPLITS if case.query.splits_a_group or charges >= 3 else FAILS
    if site == PERCENTILE:
        return ASIDE if hit["held"] else FAILS
    if site in PARTITIONS_BY_KEY:
        return SPLITS if own + later >= 1 else FAILS
    if site in PARTITIONS_BY_ROW:
        if not has_spilled:  # the table of a join that has all of its rows
            return (AGAIN if case.threads > 1 else ASIDE) if may_spill else FAILS
        keys = {getattr(row, case.query.key) for row in case.b}
        return FAILS if len(keys) == 1 else SPLITS_OR_FAILS
    return None


# --- Generation ------------------------------------------------------------------------------------

# Queries of each operator, those for a boundary of parallel scans apart.
_BY_OPERATOR = {
    operator: [name for name, shape in SHAPES.items() if shape.operator == operator] for operator in OPERATORS
}


def _shapes(operator: str, boundary: str, kind: str) -> List[str]:
    names = _BY_OPERATOR[operator]
    if boundary in PARALLEL:
        return [name for name in names if SHAPES[name].in_batches and not SHAPES[name].splits_a_group]
    if boundary == "hash_spill" or (boundary, kind) == ("fan_in", "read"):
        return [name for name in names if SHAPES[name].text([Row(1, 1, "x")], [Row(1, 1, "x")])]
    return names


def _scenarios() -> List[Tuple[str, str, str]]:
    """Every operator with every boundary that it has and every kind of event that can fail there."""
    found = []
    for operator in OPERATORS:
        for boundary in BOUNDARIES:
            kinds: Tuple[str, ...] = tuple(KINDS)
            if operator == "stream":
                # It holds nothing, so there is no file.
                kinds = ("reserve",) if boundary in PARALLEL else ()
            elif (
                boundary == "fan_in" and operator != "sort" or boundary == "hash_spill" and operator == "sort"
            ):
                kinds = ()
            elif operator == "top_n" and boundary != "hash_spill":
                # It has no hook that makes it spill, so only its budget is a boundary.
                kinds = ("reserve",) if boundary in PARALLEL else ()
            elif boundary == "reservation" and operator != "sort":
                kinds = ("reserve",)  # below 128 KiB a hash operator makes no file
            elif boundary in PARALLEL and operator == "join":
                kinds = ("reserve",)  # a join that spills reads its inputs on one thread
            found += [(operator, boundary, kind) for kind in kinds]
    # In an order in which every part of the list has all operators, boundaries and kinds.
    random.Random(0).shuffle(found)
    chosen: List[Tuple[str, str, str]] = []
    counts: Counter = Counter()
    while found:
        best = min(found, key=lambda parts: (sum(counts[part] for part in parts), found.index(parts)))
        found.remove(best)
        counts.update(best)
        chosen.append(best)
    return chosen


SCENARIOS = _scenarios()


def _letters(rng: random.Random, length: int) -> str:
    """Text that no compression makes much smaller."""
    return "".join(rng.choices("0123456789abcdefghijklmnopqrstuvwxyz", k=length))


def _rows(rng, count, first_id, keys, texts, skew, repeats) -> Tuple[Row, ...]:
    """`skew` of the rows have the first key, and `repeats` of them stand twice."""
    rows: List[Row] = []
    for number in range(count):
        if rows and rng.random() < repeats:
            rows.append(rng.choice(rows))
            continue
        is_heavy = rng.random() < skew
        rows.append(Row(first_id + number, keys[0] if is_heavy else rng.choice(keys), rng.choice(texts)))
    return tuple(rows)


def _draw(rng, seed, index, scenario, turn) -> Case:
    operator, boundary, kind = scenario
    shape = rng.choice(_shapes(operator, boundary, kind))
    actions = KINDS[kind]
    fault = Fault(kind, actions[turn % len(actions)], rng.choice(POSITIONS))
    case = Case(seed, index, shape, boundary, (), (), (fault,))
    is_join = operator == "join"
    skew, repeats = rng.choice((0, 0, 0.5, 0.9)), rng.choice((0, 0.2))
    if boundary in PARALLEL:
        # Enough for two morsels and for two chunks.
        count, width, texts, keys = rng.randint(300, 500), 900, 200, list(range(1, 90))
        case = replace(case, threads=rng.choice((3, 4)))
        if boundary == "workers":
            case = replace(case, worker=rng.randint(2, case.threads))
        if kind == "reserve":
            lanes = [("morsel", 0), ("morsel", 1)] + [("chunk", 0), ("chunk", 1)] * (boundary == "chunked")
            case = replace(case, faults=(replace(fault, lane=rng.choice(lanes), at="first"),))
        elif operator != "stream":
            case = replace(case, spill_rows=rng.randint(3, 20))
        skew = 0 if is_join else min(skew, 0.5)
    elif boundary == "hash_spill":
        width = 3000 if operator == "top_n" else rng.choice((1500, 3000))
        texts = count = rng.randint(210_000, 260_000) // width
        keys = list(range(1, 100 if is_join else rng.choice((6, 40))))
        skew = repeats = 0
    elif boundary == "reservation" and operator == "sort":
        # The buffers of the smallest merge are more than all rows. The peak is that of the merge.
        count, width, texts, keys = rng.randint(8, 24), rng.choice((0, 40)), 6, list(range(1, 8))
        case = replace(case, budget=16_000, spill_rows=rng.randint(2, 4))
    elif boundary == "reservation":
        width, texts, keys = rng.choice((400, 1200)), 60, list(range(1, 8))
        count = rng.randint(15_000, 25_000) // width
        case = replace(case, budget=MIN_HASH_SPILL_BUDGET - 1)
    else:
        count, width = rng.randint(8, 24), rng.choice((0, 0, 60, 2000))
        texts, keys = rng.randint(4, 9), list(range(1, rng.randint(5, 10)))
        case = replace(case, budget=rng.choice((256 * KIB, 512 * KIB, MIB, 4 * MIB)))
        if boundary == "fan_in":
            case = replace(case, spill_rows=rng.randint(2, 4))
            if kind == "read":
                # A pass that has little memory makes runs of several frames. The last read is that of
                # a frame in the middle of one, where a merge must not take an error for the end.
                count, width = rng.randint(12, 20), 2000
                case = replace(case, spill_rows=rng.randint(3, 4), budget=64 * KIB)
                case = replace(case, faults=(replace(fault, at="last"),))
    # With a wide text for each row, and otherwise a few of them for all rows.
    pool = [f"s{number}-{_letters(rng, width)}" if width else f"s{number}" for number in range(texts)]
    a_count, b_count = count, max(4, count * 2 // 3) if operator in ("join", "setop") else 0
    if b_count and boundary in ("hash_spill", "reservation"):
        b_count = count
    if is_join and boundary != "rows":
        # The table is made of the smaller input, and this is about a table of the right one.
        a_count, b_count = (count, count // 5) if boundary in PARALLEL else (count * 5 // 4, count)
    other = [key + rng.choice((0, 0, 3)) for key in keys]
    a = _rows(rng, a_count, 1, keys, pool, skew, repeats)
    b = _rows(rng, b_count, 1, other, pool, skew, repeats)
    if boundary == "hash_spill":
        # Each text once in the table that has to be held, so that it cannot fit.
        full = [row._replace(s=text) for row, text in zip(b if b else a, pool)]
        a, b = (a, tuple(full)) if b else (tuple(full), b)
    if operator in ("join", "setop") and boundary == "rows" and rng.random() < 0.2:
        a = ()
    case = replace(case, a=a, b=b)
    size = len(case.answer)
    if rng.random() < 0.5 and size > 1:
        case = replace(case, ending=("bytes", rng.randint(1, size - 1)))
    else:
        case = replace(case, ending=("rows", rng.randint(1, 5)))
    return case


MAX_DRAWS = 50


def generate(seed: int, index: int) -> Case:
    """Case `index` of a seed: the scenarios one after the other, each with rows of its own."""
    scenario = SCENARIOS[index % len(SCENARIOS)]
    # How often this kind came up before, so that each way to fail has its turn.
    same = [number for number, other in enumerate(SCENARIOS) if other[2] == scenario[2]]
    turn = same.index(index % len(SCENARIOS)) + index // len(SCENARIOS)
    rng = random.Random(f"fault-boundary/{seed}/{index}")
    for _ in range(MAX_DRAWS):
        case = _draw(rng, seed, index, scenario, turn)
        try:
            check(case)
            return case
        except Invalid:
            continue
    raise Invalid(f"seed {seed}, index {index}: no case in {MAX_DRAWS} draws")


SWEEPS = [name for name, shape in SHAPES.items() if shape.operator not in ("stream", "top_n")]


def sweep(seed: int, index: int) -> Case:
    """A small case in which every single event fails once, in every way in which it can."""
    shape = SWEEPS[index % len(SWEEPS)]
    rng = random.Random(f"fault-boundary/each/{seed}/{index}")
    faults = tuple(Fault(kind, action, "each") for kind, actions in KINDS.items() for action in actions)
    for _ in range(MAX_DRAWS):
        texts = [f"s{number}-{_letters(rng, rng.choice((3, 40)))}" for number in range(5)]
        keys = list(range(1, 6))
        skew = rng.choice((0, 0.5))
        a = _rows(rng, rng.randint(7, 10), 1, keys, texts, skew, 0.1)
        b = _rows(rng, rng.randint(5, 7), 1, keys, texts, skew, 0.1)
        needs_b = SHAPES[shape].operator in ("join", "setop")
        case = Case(seed, index, shape, "rows", a, b if needs_b else (), faults)
        try:
            check(case)
            return case
        except Invalid:
            continue
    raise Invalid(f"seed {seed}, sweep {index}: no case in {MAX_DRAWS} draws")
