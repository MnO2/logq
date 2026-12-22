#!/usr/bin/env python3
"""Fail one event of a query that spills, on both sides of a boundary, and check what is left of it.

Each case is a query on small tables, with a number that decides how the engine runs it: a row threshold,
a fan-in, a budget. One process runs it below that number, one at it and one above. In each process the
query first runs undisturbed, then with one event that fails, then with a fault behind its last event,
then with a reader that goes away, and undisturbed again after each of these. After every run, with the
process still there, nothing of the query may be left: no charge, file, thread or waiter.

  cargo build --locked --all-features --example fault_probe
  runner=target/debug/examples/fault_probe
  fault_boundary_fuzz.py --runner $runner --seed 42 --cases 100 --out target/fault42 --shrink
  fault_boundary_fuzz.py --runner $runner --seed 42 --index 17
  fault_boundary_fuzz.py --runner $runner --every-event --out target/fault-each
  fault_boundary_fuzz.py --runner $runner --replay target/fault42/first.json

The events that can fail are those of the undisturbed run: a file is made, written or read, or memory is
charged. The runner says which event it made to fail, so a fault that is only set up counts for nothing.
Answers are worked out from the rows, and what a refused charge has to lead to is in
fault_boundary_model.py. --every-event takes small cases and fails each event of them, in every way.

A case depends on its seed and index only. With --out, each failing case is written as case-N.json, the
first of them also as first.json, and --shrink adds a smaller case that fails in the same way
(*.min.json) for the first case of each set of failures. The exit code is 0 if every case passed, 1 if one
failed or if an operator, a boundary or a kind of event was not covered, and 2 for wrong arguments.
Requires Python 3.9+ only.
"""

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Dict, List, NamedTuple, Optional, Sequence, Tuple

import fault_boundary_model as model
from fault_boundary_model import BOUNDARIES, KINDS, OPERATORS, SHAPES, Case, Fault, Row, Side
from fault_boundary_shrink import shrink
from fuzz_common import Output, earlier_files, text_of

FORMAT, VERSION = "logq-fault-boundary-case", 1
SUMMARY = "logq-fault-boundary-summary"
BUDGET_ERROR = "query exceeded memory budget (--max-memory)"
MAX_PRINTED = 10
ENDINGS = (
    "complete",
    "error before a row",
    "error after rows",
    "reader left",
    "cancelled scan",
    "output closed",
)
NO_LANE = 1_000_000  # a morsel that no query has


@dataclass(frozen=True)
class Run:
    """One process: the reports that it wrote, and how it ended."""

    side: Side
    steps: Tuple[dict, ...]
    reports: Tuple[dict, ...]
    os_threads: Optional[Tuple[int, int]] = None
    exit: Optional[int] = None
    stderr: str = ""
    problem: str = ""  # timeout, crash or tool_error


class Failure(NamedTuple):
    side: str
    step: str  # what was done, without a number
    kind: str
    detail: str


@dataclass
class Counts:
    """What was seen to happen, not what was asked for."""

    runs: int = 0
    configured: Counter = field(default_factory=Counter)  # (kind, action): runs with a fault set up
    hits: Counter = field(default_factory=Counter)  # (kind, action): events that failed
    beyond: Counter = field(default_factory=Counter)  # (kind, action): faults behind the last event
    absent: Counter = field(default_factory=Counter)  # (kind, action): sides without such an event
    outcomes: Counter = field(default_factory=Counter)  # what became of a refused charge
    sites: Counter = field(default_factory=Counter)  # (function, outcome)
    endings: Counter = field(default_factory=Counter)  # how the queries ended
    clean: int = 0  # runs after which nothing was left

    def add(self, other: "Counts") -> None:
        for name, held in vars(other).items():
            setattr(self, name, getattr(self, name) + held)


@dataclass(frozen=True)
class Outcome:
    case: Case
    runs: Tuple[Run, ...]
    failures: Tuple[Failure, ...]
    counts: Counts
    seconds: float = 0.0


# --- Execution ---------------------------------------------------------------------------------


def aim_of(fault: Fault, at) -> dict:
    aim = {"kind": fault.kind, "action": fault.action, "at": at}
    return dict(aim, lane=dict([fault.lane])) if fault.lane else aim


def control_of(fault: Fault) -> dict:
    """A fault that cannot hit. The events of a morsel are not always as many, so another one is meant."""
    if fault.lane:
        return aim_of(replace(fault, lane=("morsel", NO_LANE)), {"nth": 1})
    return aim_of(fault, "beyond")


def steps_of(case: Case) -> List[dict]:
    steps: List[dict] = [{"name": "before"}]
    for number, fault in enumerate(case.faults):
        steps.append({"name": f"fault {number}", "fault": aim_of(fault, fault.at)})
        if fault.at != "each":  # which has one of its own
            steps.append({"name": f"control {number}", "fault": control_of(fault)})
        steps.append({"name": f"after {number}"})
    if case.ending:
        steps += [{"name": "ending", "ending": dict([case.ending])}, {"name": "after ending"}]
    return steps


class Runner:
    """Runs a case with the program from the command line. A case has no say in which program that is."""

    def __init__(self, runner: Path, directory: Path, timeout: float, jobs: int):
        self.runner = str(runner.resolve())
        self.directory = directory
        self.timeout = timeout
        self.lock = threading.Lock()
        self.made = 0
        # The sides of a case run at the same time, and all cases together have this many processes.
        self.slots = threading.BoundedSemaphore(jobs)
        # Test hooks of the caller's environment must not choose the strategy.
        self.env = {name: held for name, held in os.environ.items() if not name.startswith("LOGQ_")}

    def tables(self, case: Case) -> Dict[str, str]:
        with self.lock:
            self.made += 1
            where = self.directory / str(self.made)
        where.mkdir()
        for name, held in case.tables.items():
            (where / f"{name}.jsonl").write_bytes(held)
        return {name: f"{where.name}/{name}.jsonl" for name in case.tables}

    def __call__(self, case: Case, side: Side, tables: Dict[str, str], steps: List[dict]) -> Run:
        held = dict(sql=case.sql, tables=tables, threads=case.threads, budget=side.budget, steps=steps)
        env = dict(self.env, **{name: str(value) for name, value in side.settings})
        problem = ""
        try:
            with self.slots:
                done = subprocess.run(
                    [self.runner],
                    input=json.dumps(held).encode(),
                    capture_output=True,
                    timeout=self.timeout,
                    env=env,
                    cwd=self.directory,
                )
            status, stdout, stderr = done.returncode, done.stdout, done.stderr
        except subprocess.TimeoutExpired as exc:
            status, stdout, stderr, problem = None, exc.stdout or b"", exc.stderr or b"", "timeout"
        except OSError as exc:
            return Run(side, tuple(steps), (), None, None, str(exc), "tool_error")
        try:
            lines = [json.loads(line) for line in stdout.split(b"\n")[:-1]]
        except ValueError:
            lines, problem = [], problem or "tool_error"
        threads = lines.pop().get("os_threads") if lines and "os_threads" in lines[-1] else None
        if not problem and status:
            problem = "tool_error" if status in (1, 2) else "crash"
        threads = tuple(threads) if threads else None
        return Run(side, tuple(steps), tuple(lines), threads, status, text_of(stderr), problem)

    def close(self, tables: Dict[str, str]) -> None:
        for path in tables.values():
            (self.directory / path).unlink()
        (self.directory / path).parent.rmdir()


# --- What a run shows ----------------------------------------------------------------------------


def first_lines(text: str, rows: int) -> str:
    return "".join(text.splitlines(keepends=True)[:rows])


def is_whole_prefix(held: str, answer: str) -> bool:
    return answer.startswith(held) and (not held or held.endswith("\n"))


def what_is_left(report: dict) -> List[Tuple[str, str]]:
    """Everything of the query that is still there."""
    left, found = report["left"], []
    for name, kind in (
        ("charged", "left_charge"),
        ("trackers", "left_tracker"),
        ("waiting_for_memory", "left_waiter"),
        ("released_too_much", "released_too_much"),
    ):
        if left[name]:
            found.append((kind, str(left[name])))
    tallies = {"file": left["files"], "thread": left["threads"]}
    tallies.update({f"wait:{name}": tally for name, tally in left["waits"].items()})
    for name, tally in tallies.items():
        if tally["begun"] != tally["ended"]:
            found.append((f"left_{name}", f"{tally['begun']} begun, {tally['ended']} ended"))
    descriptors = left["descriptors"]
    if descriptors and descriptors[0] != descriptors[1]:
        found.append(("left_descriptor", f"{descriptors[0]} before, {descriptors[1]} after"))
    return found


def is_budget_error(error: Optional[str]) -> bool:
    return bool(error) and error.removeprefix("error: ") == BUDGET_ERROR


def fault_message(fault: dict) -> str:
    """The error that a fault makes, as the engine has to pass it on."""
    if fault["action"] == "fail":
        return f"injected {fault['kind']} failure"
    if fault["action"] == "hole":  # the read works, and what it read is not what was written
        return "corrupt spill data"
    return "failed to write whole buffer" if fault["kind"] == "write" else "failed to fill whole buffer"


def way_out(hit: dict, report: dict) -> set:
    """What the engine did next where the charge was refused, from the events that followed."""
    found = set()
    after = report["after"]
    if any(event["kind"] in ("create", "write") for event in after):
        found |= {model.ASIDE, model.SPLITS}
    for event in after:
        if event["kind"] != "reserve":
            continue
        if event["owner"] == hit["owner"] and event["held"] < hit["held"]:
            found.add(model.ASIDE)  # the table was put aside, and its files wait for more
        if event["site"] == hit["site"]:
            found.add(model.AGAIN)
    if report["passed_uncharged"]:
        found.add(model.AGAIN)
    return found


class Judge:
    """Holds the reports of one side against what the case has to show there."""

    def __init__(self, case: Case, run: Run):
        self.case, self.run, self.side = case, run, run.side
        self.answer = case.answer
        self.failures: List[Failure] = []
        self.counts = Counts()
        self.is_sequential = case.threads == 1

    def fail(self, step: str, kind: str, detail: str = "") -> None:
        self.failures.append(Failure(self.side.name, step, kind, detail[:300]))

    def judge(self) -> None:
        reports = list(self.run.reports)
        done = Counter(report["step"] for report in reports)
        if self.run.problem:
            waiting = [step["name"] for step in self.run.steps if not done[step["name"]]]
            last = waiting[0] if waiting else self.run.steps[-1]["name"]
            self.fail(last.split()[0], self.run.problem, self.run.stderr.strip())
        elif len(done) != len(self.run.steps) or not reports:
            self.fail("before", "tool_error", f"{len(done)} of {len(self.run.steps)} steps")
        if not reports:
            return
        before = reports[0]
        self.clean(before, "before")
        self.boundary(before)
        for report in reports[1:]:
            step = report["step"].split()[0]
            if step == "after":
                self.clean(report, "after")
                shown = ("stdout", "error")
                if any(report[name] != before[name] for name in shown):
                    self.fail("after", "not_restored", str(report["error"]))
            elif step == "ending":
                self.ending(report)
            else:
                self.fault(report, before)
        threads = self.run.os_threads
        if threads and threads[0] != threads[1]:
            self.fail("process", "left_os_thread", f"{threads[0]} before, {threads[1]} after")

    def left(self, report: dict, step: str) -> None:
        self.counts.runs += 1
        found = what_is_left(report)
        self.counts.clean += not found
        self.counts.endings[self.end_of(report)] += 1
        for kind, detail in found:
            self.fail(step, kind, detail)

    def end_of(self, report: dict) -> str:
        if report["error"]:
            if "broken pipe" in report["error"].lower():
                return "output closed"
            return "error after rows" if report["rows"] else "error before a row"
        if report["step"] == "ending" and report["stdout"] != self.answer:
            # With workers that were still ahead of the reader, this cancels a scan.
            return "cancelled scan" if report["left"]["threads"]["begun"] else "reader left"
        return "complete"

    def clean(self, report: dict, step: str) -> None:
        """A run that nobody disturbs."""
        self.left(report, step)
        if report["hits"]:
            self.fail(step, "hit_without_fault")
        if self.is_sequential and not report["is_same_work"]:
            self.fail(step, "other_work")
        if self.side.fails:
            self.budget_failure(report, step)
            return
        if report["error"]:
            self.fail(step, "unexpected_error", report["error"])
        elif report["stdout"] != self.answer:
            self.fail(step, "wrong_answer", self.difference(report["stdout"]))

    def budget_failure(self, report: dict, step: str, before: Optional[int] = None) -> None:
        """The query ends for want of memory, after the rows that it had handed out."""
        if not report["error"]:
            self.fail(step, "refusal_ignored" if step == "fault" else "hidden_error")
        elif not is_budget_error(report["error"]):
            self.fail(step, "wrong_error", report["error"])
        self.prefix(report, step, before)

    def prefix(self, report: dict, step: str, before: Optional[int] = None, defers: bool = False) -> None:
        """The output is every row that the engine handed out, and these are the first of the answer.

        `before` of them were out when the event failed. No more may come, unless workers are at work
        ahead of the reader or the operator puts its error where the row of the event would stand.
        """
        rows = report["rows"]
        if report["stdout"] != first_lines(self.answer, rows):
            self.fail(step, "wrong_prefix", f"{rows} rows handed out; {self.difference(report['stdout'])}")
        elif before is not None and (rows < before or rows > before and self.is_sequential and not defers):
            self.fail(step, "rows_after_error", f"{before} rows at the event, {rows} in the end")

    def difference(self, held: str) -> str:
        same = 0
        rows, wanted = held.splitlines(), self.answer.splitlines()
        while same < min(len(rows), len(wanted)) and rows[same] == wanted[same]:
            same += 1
        seen = f": {rows[same][:80]}" if same < len(rows) else ""
        return f"{len(rows)} rows for {len(wanted)}, the first {same} are right{seen}"

    # --- The boundary ---

    def boundary(self, report: dict) -> None:
        """Whether the engine does on this side what makes the number a boundary."""
        side = self.side

        def need(condition, what):
            if not condition:
                self.fail("before", f"boundary_lost:{what}", self.evidence(report))

        if side.spills is not None:
            need((report["created"] > 0) == side.spills, "spills")
        if side.fails:
            refused = report.get("first_refusal")
            need(refused and refused["used"] + refused["bytes"] > side.budget, "refusal")
        if side.peak is not None:
            need(report["refused"] == 0 and report["peak"] == side.peak, "peak")
        if side.refused_at is not None:
            refused = report.get("first_refusal")
            need(refused and refused["used"] + refused["bytes"] == side.refused_at, "refusal")
        if side.merge is not None:
            merges = [(event["runs"], event["fan_in"]) for event in report["merges"]]
            need(merges[:1] == [side.merge], "merge")
            # If one pass cannot read all runs, it writes longer ones to another file first.
            has_passes = side.merge[0] > side.merge[1]
            need((len(merges), report["created"]) == ((2, 2) if has_passes else (1, 1)), "passes")
        plan = " ".join(report["operators"])
        found = re.search(r"source (\w+), (\d+) workers", plan)
        if side.is_chunked is not None:
            need(("source ChunkedStream" in plan) == side.is_chunked, "source")
        if side.workers is not None:
            need((int(found[2]) if found else 0) == side.workers, "workers")
            need(report["left"]["threads"]["begun"] >= side.workers, "threads")

    @staticmethod
    def evidence(report: dict) -> str:
        names = ("created", "written", "read", "refused", "peak", "error")
        held = [f"{name}={report[name]}" for name in names]
        held.append("merges=" + ",".join(f"{event['runs']}/{event['fan_in']}" for event in report["merges"]))
        return " ".join(held) + " " + " / ".join(report["operators"])[:160]

    # --- A reader that goes away ---

    def ending(self, report: dict) -> None:
        how, count = self.case.ending
        self.left(report, "ending")
        error = report["error"]
        is_short = self.side.fails and is_budget_error(error)
        if how == "bytes":
            wanted = self.answer.encode()[:count].decode()
            if not (report["stdout"] == wanted or is_short and wanted.startswith(report["stdout"])):
                self.fail("ending", "wrong_prefix", self.difference(report["stdout"]))
            if not is_short and "broken pipe" not in (error or ""):
                self.fail("ending", "hidden_error", str(error))
            return
        if error and not is_short:
            self.fail("ending", "unexpected_error", error)
        rows = report["stdout"].count("\n")
        wanted = min(count, self.answer.count("\n"))
        if not is_whole_prefix(report["stdout"], self.answer) or rows < wanted and not is_short:
            self.fail("ending", "wrong_prefix", self.difference(report["stdout"]))

    # --- A fault ---

    def fault(self, report: dict, before: dict) -> None:
        number = int(report["step"].split()[1])
        fault = self.case.faults[number]
        key = (fault.kind, fault.action)
        is_control = report["step"].startswith("control")
        self.reachable(report, fault, is_control)
        if "hits" not in report:
            self.counts.absent[key] += 1  # nothing to aim at, so nothing ran
            return
        self.counts.configured[key] += 1
        nth, reachable = report["fault"]["nth"], report["reachable"]
        if is_control or nth > reachable:
            # A fault behind the last event: the run is like any other.
            self.counts.beyond[key] += 1
            self.left(report, "control")
            if report["hits"]:
                self.fail("control", "control_hit", json.dumps(report["hits"][0]))
            for name in ("stdout", "error"):
                if report[name] != before[name]:
                    self.fail("control", "control_differs", str(report["error"]))
            if self.is_sequential and not report["is_same_work"]:
                self.fail("control", "other_work")
            return
        self.left(report, "fault")
        self.counts.hits[key] += len(report["hits"])
        if len(report["hits"]) != 1:
            self.fail("fault", "hit_twice" if report["hits"] else "missed_hit", json.dumps(report["fault"]))
            return
        hit = report["hits"][0]
        if fault.kind == "reserve":
            self.refusal(report, hit, before)
        elif fault.is_fatal:
            self.io_failure(report, hit)
        else:
            # The rest of the transfer is asked for once more, and nobody sees a difference.
            self.unchanged(report, before)
            if hit["calls"] < 2:
                self.fail("fault", "not_retried", json.dumps(hit))
            if self.is_sequential and not report["is_same_work"]:
                self.fail("fault", "other_work")

    def reachable(self, report: dict, fault: Fault, is_control: bool) -> None:
        """Whether there are events to fail where the case says so, and none where it does not."""
        if is_control or self.side.fails and fault.kind in ("read", "reserve"):
            return
        if fault.kind == "read" and self.case.b and not self.case.a:
            return  # nobody asks for the partitions
        spills, chunked = self.side.spills, self.side.is_chunked
        if fault.lane:
            is_there = (chunked if self.side.workers is None else self.side.workers > 0) or False
        elif fault.kind == "reserve":
            is_there = True
        elif spills is None:
            return
        else:
            is_there = spills
        if bool(report["reachable"]) != is_there:
            kind = "not_reachable" if is_there else "reachable"
            self.fail("fault", kind, f"{fault.kind} {fault.lane or ''}")

    def unchanged(self, report: dict, before: dict) -> None:
        if report["error"] != before["error"]:
            self.fail(
                "fault", "unexpected_error" if report["error"] else "hidden_error", str(report["error"])
            )
        elif report["stdout"] != before["stdout"]:
            self.fail("fault", "wrong_answer", self.difference(report["stdout"]))

    def io_failure(self, report: dict, hit: dict) -> None:
        error = report["error"]
        if not error:
            self.fail("fault", "hidden_error", json.dumps(hit))
        elif fault_message(report["fault"]) not in error:
            self.fail("fault", "wrong_error", error)
        self.prefix(report, "fault", hit["rows"], defers=self.case.operator in model.HANDS_ON_FIRST)

    def refusal(self, report: dict, hit: dict, before: dict) -> None:
        has_spilled = before["created"] > 0
        wanted = model.after_refusal(self.case, self.side, hit, report["owner"], has_spilled)
        error = report["error"]
        if wanted is None:
            self.fail("fault", "unknown_function", hit["site"])
            return
        if wanted == model.SPLITS_OR_FAILS:
            # That it has one key only shows when it is divided, so it may not end before.
            has_tried = model.SPLITS in way_out(hit, report)
            wanted = model.FAILS if is_budget_error(error) and has_tried else model.SPLITS
        if wanted != model.FAILS and self.side.fails and is_budget_error(error):
            # It went on, and then ended as it does without a fault.
            self.prefix(report, "fault")
            wanted = "fails later"
        elif wanted == model.FAILS:
            self.budget_failure(report, "fault", hit["rows"])
        elif error:
            self.fail("fault", "not_recovered", f"{hit['site']} has to go on ({wanted}): {error}")
        elif report["stdout"] != self.answer:
            self.fail("fault", "wrong_answer", self.difference(report["stdout"]))
        elif wanted != model.SKIPS and wanted not in way_out(hit, report):
            self.fail("fault", "refusal_ignored", f"{hit['site']} did not: {wanted}")
        self.counts.outcomes[wanted] += 1
        self.counts.sites[f"{hit['site']}: {wanted}"] += 1


def evaluate(case: Case, execute: Runner) -> Outcome:
    """Runs a case on every side of its boundary, and then once without a row."""
    began = time.monotonic()
    tables = execute.tables(case)
    runs, failures, counts = [], [], Counts()
    try:
        peak = None
        if model.needs_peak(case):
            # The boundary depends on what the query needs, so that is measured, each time anew.
            run = execute(case, model.undivided(case), tables, [{"name": "before"}])
            judge = Judge(case, run)
            judge.judge()
            counts.add(judge.counts)
            if judge.failures or run.reports[0]["refused"]:
                failures += judge.failures or [Failure("measure", "before", "no_peak", "")]
                return Outcome(case, (run,), tuple(failures), counts, time.monotonic() - began)
            peak = run.reports[0]["peak"]
        steps = steps_of(case)
        found = model.sides(case, peak)
        with ThreadPoolExecutor(len(found)) as pool:
            runs += pool.map(lambda side: execute(case, side, tables, steps), found)
    finally:
        execute.close(tables)
    if case.boundary == "rows":
        # The same settings with nothing to read.
        none = model.empty(case)
        settings = runs[0].side
        side = replace(settings, name="empty", spills=False)
        tables = execute.tables(none)
        try:
            runs.append(execute(none, side, tables, [{"name": "before"}, {"name": "after 0"}]))
        finally:
            execute.close(tables)
    for run in runs:
        judge = Judge(model.empty(case) if run.side.name == "empty" else case, run)
        judge.judge()
        failures += judge.failures
        counts.add(judge.counts)
    return Outcome(case, tuple(runs), tuple(failures), counts, time.monotonic() - began)


def signature(outcome: Outcome) -> tuple:
    """How a case fails: a smaller one has to fail like this, on the same sides, with the same fault."""
    faults = frozenset((fault.kind, fault.action) for fault in outcome.case.faults)
    ways = frozenset((failure.side, failure.step, failure.kind) for failure in outcome.failures)
    return outcome.case.operator, outcome.case.boundary, faults, ways


# --- Artifacts ---------------------------------------------------------------------------------


def revision() -> dict:
    """Which source the tool belongs to. The runner says nothing about its own."""

    def git(*command):
        where = Path(__file__).resolve().parent
        try:
            done = subprocess.run(["git", *command], cwd=where, capture_output=True, text=True, timeout=10)
        except (OSError, subprocess.TimeoutExpired):
            return ""
        return done.stdout.strip() if done.returncode == 0 else ""

    manifest = (Path(__file__).resolve().parent.parent / "Cargo.toml").read_text(encoding="utf-8")
    return {
        "logq": re.search(r'^version = "(.+)"', manifest, re.MULTILINE)[1],
        "commit": git("rev-parse", "HEAD") or None,
        "changed": bool(git("status", "--porcelain", "-uno")),
    }


def pack(case: Case) -> dict:
    """The case as a file holds it. The SQL is only there to be read: a replay takes it by its name."""
    return {
        "seed": case.seed,
        "index": case.index,
        "operator": case.operator,
        "shape": case.shape,
        "sql": case.sql,
        "boundary": case.boundary,
        "threads": case.threads,
        "budget": case.budget,
        "spill_rows": case.spill_rows,
        "worker": case.worker,
        "ending": list(case.ending) if case.ending else None,
        "faults": [
            {
                "kind": fault.kind,
                "action": fault.action,
                "at": fault.at,
                "lane": list(fault.lane) if fault.lane else None,
            }
            for fault in case.faults
        ],
        "tables": {"a": [list(row) for row in case.a], "b": [list(row) for row in case.b]},
    }


def unpack(held: dict) -> Case:
    """The case of a file, or ValueError. Names are looked up, and everything else is a number or text."""

    def check(condition, what):
        if not condition:
            raise ValueError(what)

    def number(value, most=2**40):
        check(type(value) is int and 0 <= value <= most, f"not a number that a case can have: {value!r}")
        return value

    def pair(value, names):
        check(isinstance(value, list) and len(value) == 2 and value[0] in names, f"not one of {names}")
        return value[0], number(value[1])

    check(isinstance(held, dict), "no case")
    names = {"seed", "index", "operator", "shape", "sql", "boundary", "threads", "budget", "spill_rows"}
    names |= {"worker", "ending", "faults", "tables"}
    check(set(held) == names, f"a case has {', '.join(sorted(names))}")
    check(held["shape"] in SHAPES and held["boundary"] in BOUNDARIES, "no such query or boundary")
    shape = SHAPES[held["shape"]]
    check((held["sql"], held["operator"]) == (shape.sql, shape.operator), "the SQL is another one")
    faults = []
    check(isinstance(held["faults"], list) and held["faults"], "no fault")
    for fault in held["faults"]:
        check(isinstance(fault, dict) and set(fault) == {"kind", "action", "at", "lane"}, "not a fault")
        check(fault["kind"] in KINDS and fault["action"] in KINDS[fault["kind"]], "no such fault")
        check(fault["at"] in (*model.POSITIONS, "each"), "no such position")
        lane = pair(fault["lane"], ("morsel", "chunk")) if fault["lane"] is not None else None
        faults.append(Fault(fault["kind"], fault["action"], fault["at"], lane))
    check(isinstance(held["tables"], dict) and set(held["tables"]) == set(model.TABLES), "no tables")
    tables = {}
    for name, rows in held["tables"].items():
        check(isinstance(rows, list), "no rows")
        for row in rows:
            check(isinstance(row, list) and len(row) == 3 and isinstance(row[2], str), "not a row")
        tables[name] = tuple(Row(number(row[0]), number(row[1]), row[2]) for row in rows)
    check(1 <= number(held["threads"]) <= 64, "threads have to be 1 to 64")
    case = Case(
        number(held["seed"]),
        number(held["index"]),
        held["shape"],
        held["boundary"],
        tables["a"],
        tables["b"],
        tuple(faults),
        held["threads"],
        number(held["budget"]),
        number(held["spill_rows"]),
        number(held["worker"]),
        pair(held["ending"], ("rows", "bytes")) if held["ending"] is not None else None,
    )
    model.check(case)
    return case


def artifact(outcome: Outcome, args, reduction: Optional[dict] = None) -> dict:
    case = outcome.case

    def shown(report: dict) -> dict:
        """A report, with the fault that hit named in one line."""
        held = dict(report)
        if report.get("hits"):
            hit = report["hits"][0]
            parts = ("kind", "nth", "lane", "site", "place", "part", "offset", "bytes", "used", "limit")
            held["fingerprint"] = {name: hit[name] for name in parts if name in hit}
        return held

    held = {
        "format": FORMAT,
        "version": VERSION,
        **args.revision,
        "runner_sha256": hashlib.sha256(args.runner.read_bytes()).hexdigest(),
        "case": pack(case),
        "expected": case.answer,
        "failures": [failure._asdict() for failure in outcome.failures],
        "hits": {f"{kind} {action}": count for (kind, action), count in outcome.counts.hits.items()},
        "sides": [
            {
                "side": run.side.name,
                "budget": run.side.budget,
                "settings": dict(run.side.settings),
                "exit": run.exit,
                "problem": run.problem,
                "stderr": run.stderr,
                "os_threads": run.os_threads,
                "steps": list(run.steps),
                "reports": [shown(report) for report in run.reports],
            }
            for run in outcome.runs
        ],
    }
    if reduction:
        held["reduction"] = reduction
    return held


def load_artifact(path: Path) -> Tuple[Case, tuple]:
    """The case of a file and how it failed. Nothing else in the file is used."""
    held = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(held, dict) or held.get("format") != FORMAT:
        raise ValueError(f"{path}: not a {FORMAT} file")
    if held.get("version") != VERSION:
        raise ValueError(f"{path}: version {held.get('version')}, expected {VERSION}")
    try:
        case = unpack(held.get("case"))
        failures = [Failure(f["side"], f["step"], f["kind"], f["detail"]) for f in held["failures"]]
    except (KeyError, TypeError):
        raise ValueError(f"{path}: the failure is not recorded") from None
    except ValueError as exc:
        raise ValueError(f"{path}: {exc}") from None
    return case, signature(Outcome(case, (), tuple(failures), Counts()))


# --- Reports -----------------------------------------------------------------------------------


def label(case: Case) -> str:
    faults = {f"{fault.kind} {fault.action} {fault.at}" for fault in case.faults}
    what = faults.pop() if len(faults) == 1 else f"{len(case.faults)} faults"
    return f"{case.operator}/{case.boundary} {what}, seed {case.seed} index {case.index}"


def describe(outcome: Outcome) -> str:
    case = outcome.case
    rows = f"{len(case.a)} and {len(case.b)} rows"
    text = [f"  sql: {case.sql}", f"  {rows}, {case.threads} threads"]
    for run in outcome.runs:
        settings = " ".join(f"{name}={value}" for name, value in run.side.settings)
        text.append(f"  {run.side.name}: budget {run.side.budget} {settings}".rstrip())
    for failure in outcome.failures[:6]:
        text.append(f"  {failure.side}, {failure.step}: {failure.kind} {failure.detail}".rstrip())
    if len(outcome.failures) > 6:
        text.append(f"  and {len(outcome.failures) - 6} more")
    return "\n".join(text)


def _by_kind(counter: Counter) -> Dict[str, int]:
    return {kind: sum(count for (one, _), count in counter.items() if one == kind) for kind in KINDS}


def _plain(counter: Counter) -> Dict[str, int]:
    return {key if isinstance(key, str) else " ".join(key): count for key, count in sorted(counter.items())}


def _evidence(outcome: Outcome) -> List[dict]:
    """What the undisturbed run did on each side: the boundary as it was crossed."""
    found = []
    for run in outcome.runs:
        if not run.reports:
            continue
        report = run.reports[0]
        workers = re.search(r"source (\w+), (\d+) workers", " ".join(report["operators"]))
        held = {
            "side": run.side.name,
            "budget": run.side.budget,
            "settings": dict(run.side.settings),
            "files": report["created"],
            "written": report["written"],
            "merges": [[event["runs"], event["fan_in"]] for event in report["merges"]],
            "refused": report["refused"],
            "peak": report["peak"],
            "source": workers[1] if workers else None,
            "workers": int(workers[2]) if workers else 0,
            "error": report["error"],
        }
        found.append(held)
    return found


def fuzz(args, execute: Runner) -> int:
    make = model.sweep if args.every_event else model.generate
    indices = [args.index] if args.index is not None else range(args.cases)
    output = Output(args.out, (FORMAT, SUMMARY))
    counts, classes, failed, reduced = Counts(), Counter(), [], set()
    covered: Dict[Tuple[str, str], Counter] = {}
    evidence: Dict[str, dict] = {}
    seconds: Counter = Counter()
    start = time.monotonic()
    cases = [make(args.seed, index) for index in indices]
    with ThreadPoolExecutor(args.jobs) as pool:
        for outcome in pool.map(lambda case: evaluate(case, execute), cases):
            case = outcome.case
            counts.add(outcome.counts)
            seconds[case.operator] += outcome.seconds
            where = covered.setdefault((case.operator, case.boundary), Counter())
            where["cases"] += 1
            where.update({kind: count for kind, count in _by_kind(outcome.counts.hits).items() if count})
            if not outcome.failures:
                key = f"{case.operator}/{case.boundary}"
                evidence.setdefault(key, {"index": case.index, "sql": case.sql, "sides": _evidence(outcome)})
                continue
            failed.append(case.index)
            classes.update({failure.kind for failure in outcome.failures})
            saved = output.save(case, artifact(outcome, args))
            if len(failed) <= MAX_PRINTED:
                print(f"FAIL {label(case)}\n{describe(outcome)}")
                again = " --every-event" if args.every_event else ""
                again = f"  again: --seed {case.seed} --index {case.index}{again}"
                print(f"  replay: --replay {saved}" if saved else again)
            kinds = frozenset(failure.kind for failure in outcome.failures)
            if args.shrink and saved and kinds not in reduced:
                reduced.add(kinds)
                _reduce(args, execute, output, outcome)
    elapsed = time.monotonic() - start
    if len(failed) > MAX_PRINTED:
        print(f"... and {len(failed) - MAX_PRINTED} more failed cases")

    for (operator, boundary), held in sorted(covered.items()):
        hits = ", ".join(f"{kind} {held[kind]}" for kind in KINDS if held[kind]) or "none"
        print(f"{operator}/{boundary}: {held['cases']} cases, events that failed: {hits}")
    hits, beyond, absent = (_by_kind(held) for held in (counts.hits, counts.beyond, counts.absent))
    for kind in KINDS:
        print(
            f"{kind}: {hits[kind]} failed, {beyond[kind]} faults behind the last event, "
            f"{absent[kind]} sides without such an event"
        )
    print(
        "refused charges: "
        + (", ".join(f"{n} {what}" for what, n in counts.outcomes.most_common()) or "none")
    )
    print("endings: " + ", ".join(f"{n} {what}" for what, n in counts.endings.most_common()))
    print(
        f"{len(cases)} cases, {counts.runs} queries, {counts.clean} of them left nothing, "
        f"{len(failed)} failed cases, {elapsed:.2f}s (seed {args.seed})"
    )
    if classes:
        print("failures: " + ", ".join(f"{kind}={count}" for kind, count in sorted(classes.items())))
    missing = _missing(covered, beyond, counts.endings) if args.index is None and not args.every_event else []
    if args.every_event and args.index is None:
        missing = [f"{kind} {action}" for kind, held in KINDS.items() for action in held]
        missing = [name for name in missing if not counts.hits[tuple(name.split())]]
    if missing:
        print(f"not covered: {', '.join(missing)}")
    output.write(
        "summary.json",
        {
            "format": SUMMARY,
            "version": VERSION,
            **args.revision,
            "runner_sha256": hashlib.sha256(args.runner.read_bytes()).hexdigest(),
            "seed": args.seed,
            "every_event": args.every_event,
            "cases": len(cases),
            "queries": counts.runs,
            "left_nothing": counts.clean,
            "seconds": round(elapsed, 3),
            "seconds_by_operator": {name: round(held, 3) for name, held in seconds.items()},
            "failed": failed,
            "failure_classes": dict(classes),
            "configured": _plain(counts.configured),
            "hits": _plain(counts.hits),
            "beyond_the_last_event": _plain(counts.beyond),
            "sides_without_the_event": _plain(counts.absent),
            "refused_charges": dict(counts.outcomes),
            "refused_charges_by_function": _plain(counts.sites),
            "endings": dict(counts.endings),
            "coverage": {f"{one}/{two}": dict(held) for (one, two), held in sorted(covered.items())},
            "boundaries": evidence,
            "not_covered": missing,
        },
    )
    return int(bool(failed or missing or not cases))


def _missing(covered: Dict[Tuple[str, str], Counter], beyond: Dict[str, int], endings: Counter) -> List[str]:
    """What a set of cases has to show. Too few cases fail like a boundary that is no longer one."""
    by_operator, boundaries = {}, set()
    for (operator, boundary), held in covered.items():
        boundaries.add(boundary)
        by_operator.setdefault(operator, Counter()).update(held)
    found = [name for name in BOUNDARIES if name not in boundaries]
    for operator in OPERATORS:
        held = by_operator.get(operator, Counter())
        # A plain scan keeps nothing, so it has no files.
        kinds = ("reserve",) if operator == "stream" else KINDS
        found += [f"{operator} {kind}" for kind in kinds if not held[kind]]
    found += [f"{kind} without a hit" for kind in KINDS if not beyond[kind]]
    return found + [end for end in ENDINGS if not endings[end]]


def measures(case: Case) -> dict:
    return {
        "rows": len(case.a) + len(case.b),
        "input_bytes": sum(len(model.to_lines(row._asdict() for row in rows)) for rows in (case.a, case.b)),
        "budget": case.budget,
        "threads": case.threads,
    }


def _reduce(args, execute: Runner, output: Output, outcome: Outcome) -> None:
    wanted = signature(outcome)
    found = shrink(
        outcome.case, wanted, lambda case: signature(evaluate(case, execute)), args.shrink_attempts
    )
    small = evaluate(found.case, execute)
    before, after = measures(outcome.case), measures(found.case)
    held = artifact(
        small,
        args,
        {
            "original": f"case-{outcome.case.index}.json",
            "attempts": found.attempts,
            "accepted": found.accepted,
            "complete": found.complete,
            "before": before,
            "after": after,
            "same_failure": signature(small) == wanted,
        },
    )
    path = output.save(outcome.case, held, ".min")
    sizes = ", ".join(f"{what} {before[what]} -> {after[what]}" for what in before)
    end = "" if found.complete else ", stopped at the limit"
    print(f"  reduced in {found.attempts} attempts{end}: {sizes}\n    replay: --replay {path}")


def replay(args, execute: Runner) -> int:
    case, recorded = args.replay
    outcome = evaluate(case, execute)
    print(f"{label(case)}\n{describe(outcome)}")
    for name, held in (("failed", outcome.counts.hits), ("behind the last event", outcome.counts.beyond)):
        print(f"  {name}: " + (", ".join(f"{key} {count}" for key, count in _plain(held).items()) or "none"))
    if not outcome.failures:
        print("passes now")
        return 0
    print("fails as recorded" if signature(outcome) == recorded else "fails in another way than recorded")
    return 1


# --- Arguments ---------------------------------------------------------------------------------


def parse_arguments(argv):
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "--runner", type=Path, required=True, help="the executable of the example fault_probe"
    )
    parser.add_argument("--seed", type=int, help="default: 42")
    which = parser.add_mutually_exclusive_group()
    which.add_argument("--cases", type=int, help="run the cases 0 to N-1 (default: 100, or one per query)")
    which.add_argument("--index", type=int, help="run this case only")
    which.add_argument("--replay", type=Path, help="run a saved case")
    parser.add_argument("--every-event", action="store_true", help="small cases, and each event fails once")
    parser.add_argument("--out", type=Path, help="directory for failing cases and summary.json")
    parser.add_argument("--shrink", action="store_true", help="also write smaller cases (needs --out)")
    parser.add_argument(
        "--shrink-attempts", type=int, default=200, help="cases tried for each (default: 200)"
    )
    parser.add_argument("--timeout", type=float, default=60, help="seconds for one process (default: 60)")
    parser.add_argument("--jobs", type=int, default=4, help="processes at a time (default: 4)")
    args = parser.parse_args(argv)
    if not args.runner.is_file() or not os.access(args.runner, os.X_OK):
        parser.error(f"{args.runner} is not an executable file")
    if args.timeout <= 0 or args.shrink_attempts < 1 or args.jobs < 1:
        parser.error("--timeout, --shrink-attempts and --jobs have to be positive")
    if args.replay is not None:
        if args.seed is not None or args.out or args.shrink or args.every_event:
            parser.error("--replay takes everything but --runner and --timeout from its file")
        try:
            args.replay = load_artifact(args.replay)
        except (OSError, ValueError) as exc:
            parser.error(str(exc))
        return args
    args.seed = 42 if args.seed is None else args.seed
    if args.index is None and args.cases is None:
        args.cases = len(model.SWEEPS) if args.every_event else 100
    if args.cases is not None and args.cases < 1 or (args.index or 0) < 0:
        parser.error("--cases has to be positive, and --index the number of a case")
    if args.shrink and not args.out:
        parser.error("--shrink needs --out")
    if args.out:
        try:
            args.out.mkdir(parents=True, exist_ok=True)
            earlier_files(args.out, (FORMAT, SUMMARY))
        except (OSError, ValueError) as exc:
            parser.error(f"--out: {exc}")
    args.revision = revision()
    return args


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_arguments(argv)
    with tempfile.TemporaryDirectory(prefix="logq_fault_") as directory:
        execute = Runner(args.runner, Path(directory), args.timeout, args.jobs)
        return replay(args, execute) if args.replay else fuzz(args, execute)


if __name__ == "__main__":
    sys.exit(main())
