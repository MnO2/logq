#!/usr/bin/env python3
"""Run random queries, many of which fail, with and without three optimizer rules, and check what is seen.

A query that fails prints rows first. Moving a condition or a LIMIT must not change which rows these
are, nor which error comes first, nor bring out an error that the query would not have reached. Each
query runs with several sets of rules over the same input, and each run is held against one answer,
worked out from the input lines (optimizer_error_model.py). Runs that are wrong alike fail too.

  cargo build --locked --all-features --bin logq --example optimizer_rules
  runner=target/debug/examples/optimizer_rules
  optimizer_error_fuzz.py --runner $runner --seed 42 --cases 100 --masks 000,111 --out target/opt42 --shrink
  optimizer_error_fuzz.py --runner $runner --seed 42 --index 17 --masks all
  optimizer_error_fuzz.py --runner $runner --replay target/opt42/first.json

A mask has a digit for each rule, 1 for on: LIMIT into UNION ALL, HAVING below GROUP BY, conditions
below joins. 111 is what logq does; --cli target/debug/logq checks that too, byte by byte. 000 turns
these three off and nothing else: the other rewrites, the keys that the parser finds for hash joins and
the executor are the same in every mask, so only the answer watches over them.

There is one known defect of logq that the answers keep: a plan has no positions, so of two CASTs, or
of two products, the first in the text is reported, also where the second one failed. A case that is
wrong in this and in nothing else, and in every run alike, is counted as a known defect. The first is
written as known.json, and --strict makes them failures.

A case depends on its seed and index only. With --out, each failing case is written as case-N.json, the
first of them also as first.json, and --shrink adds a smaller case that fails in the same way
(*.min.json) for the first failure of each kind. The exit code is 0 if every case passed, 1 if one
failed, if a scenario had no case or if a rule was never seen to rewrite or to refuse, and 2 for wrong
arguments. Requires Python 3.9+ only.
"""

import argparse
import base64
import difflib
import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Dict, FrozenSet, List, Optional, Sequence, Tuple

import optimizer_error_model as model
from fuzz_common import Output, choices, earlier_files, read_rows, text_of, typed
from optimizer_error_model import MASKS, RULES, TABLES, Answer
from optimizer_error_shrink import measures, shrink

FORMAT, VERSION = "logq-optimizer-error-case", 1
SUMMARY = "logq-optimizer-error-summary"
MODES = ("file", "row")
CLI = "cli"  # stands in the place of a mask for a run of logq itself
OFF = "000"
ONE_BY_ONE = ("000", "100", "110", "111")  # one rule more each time, in the order in which they run
MAX_PRINTED = 10
FIRST_ALIKE = "position_of_the_first_alike"  # the known defect, as a kind of failure
KNOWN = "known_defect"


@dataclass(frozen=True)
class Task:
    """What a run needs of a case. A replay reads it from a file, without the generator."""

    sql: str
    tables: Dict[str, bytes]
    answer: Answer
    rules: Dict[str, Dict[str, str]]  # mask -> rule -> what it has to do


@dataclass(frozen=True)
class Run:
    """How one execution ended. `problem` is set where it did not end by itself."""

    exit: Optional[int]
    stdout: bytes
    stderr: bytes
    problem: str = ""
    trace: Optional[dict] = field(default=None, repr=False)
    seconds: float = 0.0


@dataclass(frozen=True)
class Failure:
    mode: str
    mask: str
    kinds: Tuple[str, ...]


@dataclass(frozen=True)
class Outcome:
    runs: Dict[Tuple[str, str], Run]  # (mode, mask)
    failures: List[Failure]
    classes: Tuple[str, ...]  # what the failures have in common
    blamed: Tuple[str, ...] = ()  # rules that change what is seen when they alone are turned over

    @property
    def known(self) -> bool:
        return self.classes == (KNOWN,)

    @property
    def failed(self) -> bool:
        return bool(self.classes) and not self.known


# --- Execution ---------------------------------------------------------------------------------


class Runner:
    """Runs a task with the rules of a mask, on one thread, over a file or on the stdin row reader."""

    def __init__(self, runner: Path, cli: Optional[Path], directory: Path, timeout: float, jobs: int = 4):
        self.runner = str(runner.resolve())
        self.cli = str(cli.resolve()) if cli else None
        self.directory = directory
        self.timeout = timeout
        self.calls = 0
        self.pool = ThreadPoolExecutor(jobs)
        # Test hooks of the caller's environment must not choose the pipeline.
        self.env = {name: held for name, held in os.environ.items() if not name.startswith("LOGQ_")}

    def __call__(self, task: Task, modes: Sequence[str], masks: Sequence[str]) -> Dict[Tuple[str, str], Run]:
        for name in TABLES:
            (self.directory / f"{name}.jsonl").write_bytes(task.tables[name])
        keys = [(mode, mask) for mode in modes for mask in [*masks, *([CLI] if self.cli else [])]]
        self.calls += len(keys)
        return dict(zip(keys, self.pool.map(lambda key: self._run(task, *key), keys)))

    def _run(self, task, mode, mask) -> Run:
        sources = {name: "stdin" if (mode, name) == ("row", "a") else f"{name}.jsonl" for name in TABLES}
        tables = [part for name, held in sources.items() for part in ("--table", f"{name}:jsonl={held}")]
        env, stdin = self.env, b""
        if mode == "row":
            env, stdin = dict(self.env, LOGQ_STDIN_ROW_READER="1"), task.tables["a"]
        common = ["--threads", "1", *tables, "--", task.sql]
        if mask == CLI:
            run = self._execute([self.cli, "query", "--output", "ndjson", *common], stdin, env)
            plan = self._execute([self.cli, "explain", *common], b"", env)
            lines = text_of(plan.stdout).partition("Query Plan:\n")[2].splitlines()
            return Run(run.exit, run.stdout, run.stderr, run.problem, {"plan": lines}, run.seconds)
        trace = self.directory / f"{mode}-{mask}.json"
        trace.unlink(missing_ok=True)
        run = self._execute([self.runner, "--mask", mask, "--trace", trace.name, *common], stdin, env)
        try:
            held = json.loads(trace.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            held = None
        return Run(run.exit, run.stdout, run.stderr, run.problem, held, run.seconds)

    def _execute(self, command, stdin, env) -> Run:
        began = time.monotonic()
        try:
            # In the directory of the tables, so that a plan or a message names no path of this machine.
            done = subprocess.run(
                command, input=stdin, capture_output=True, timeout=self.timeout, env=env, cwd=self.directory
            )
        except subprocess.TimeoutExpired as exc:
            return Run(None, exc.stdout or b"", exc.stderr or b"", "timeout", None, self.timeout)
        except OSError as exc:
            return Run(None, b"", str(exc).encode(), "not_run")
        return Run(done.returncode, done.stdout, done.stderr, "", None, time.monotonic() - began)


# --- What a run shows ----------------------------------------------------------------------------

READER = re.compile(r"error: Reader Error: (?P<source>[^\n]*):(?P<line>\d+): invalid JSON input\n?")
MESSAGES = {
    "Type Mismatch": "cast",
    "Numeric result exceeds the 64-bit integer range": "overflow",
    "Invalid Type": "sum",
}
VALUE = re.compile(r"error: (?P<message>[^\n]*)\n  --> query:1:(?P<column>\d+)\n(?P<rest>(?:[^\n]*\n?)*)")


def _table_of(source: str) -> str:
    if source == "stdin":
        return "a"
    name = re.split(r"[/\\]", source)[-1]
    return name[: -len(".jsonl")] if name.endswith(".jsonl") else source


def error_of(run: Run, sql: str) -> str:
    """The error as an answer names it. The hint and the wording of a message do not count."""
    text = text_of(run.stderr)
    if not text:
        return ""
    reader = READER.fullmatch(text)
    if reader:
        return f"json:{_table_of(reader['source'])}:{reader['line']}"
    value = VALUE.fullmatch(text)
    # One error only, and the mark under the query has to point at the same place.
    if value and value["message"] in MESSAGES and "error:" not in value["rest"]:
        mark = re.search(r"\n1 \| (?P<sql>[^\n]*)\n  \| (?P<space> *)\^", "\n" + value["rest"])
        if mark and mark["sql"] == sql and len(mark["space"]) + 1 == int(value["column"]):
            return f"{MESSAGES[value['message']]}:{value['column']}"
    return "other:" + text.splitlines()[0][:200]


def shown(run: Run) -> tuple:
    """All that a user sees, without the name of the file or pipe of a table and the number of a thread."""
    source = re.compile(rb"(Reader Error: )[^\n]*?(?:([ab])\.jsonl|stdin)(:\d+:)")
    stderr = source.sub(lambda m: m[1] + b"<" + (m[2] or b"a") + b">" + m[3], run.stderr)
    stderr = re.sub(rb"(thread '[^']*' )\(\d+\) (panicked)", rb"\1\2", stderr)
    return run.problem, run.exit, run.stdout, stderr


def judge_output(stdout: bytes, expected: bytes) -> Optional[str]:
    """What is wrong with the rows. They are compared as they stand, also where an error follows."""
    if stdout == expected:
        return None
    try:
        rows = [typed(row) for row in read_rows(text_of(stdout))]
    except (ValueError, RecursionError):
        return "bad_output"
    wanted = [typed(row) for row in read_rows(text_of(expected))]
    if rows == wanted:
        return "other_spelling"
    if rows == wanted[: len(rows)]:
        return "lost_rows"
    if wanted == rows[: len(wanted)]:
        return "extra_rows"
    names = {tuple(name for name, *_ in row) for row in wanted}
    if names and any(tuple(name for name, *_ in row) not in names for row in rows):
        return "wrong_columns"
    if len(rows) != len(wanted):
        return "wrong_row_count"

    def values(row):  # 1, 1.0 and "1" alike
        return [(name, held.strip("'").removesuffix(".0")) for name, _, held in row]

    if [values(row) for row in rows] == [values(row) for row in wanted]:
        return "wrong_type"
    return "wrong_order" if Counter(map(repr, rows)) == Counter(map(repr, wanted)) else "wrong_value"


def names_the_first_alike(error: str, sql: str, answer: Answer) -> bool:
    """Whether the kind of error is right and its position that of the first such operation in the query."""
    kind = answer.error.split(":")[0]
    first = {"cast": sql.find("cast(") + 1, "overflow": sql.find(" * ") + 2, "sum": sql.find("sum(") + 1}
    return kind in first and error == f"{kind}:{first[kind]}"


def judge(run: Run, sql: str, answer: Answer) -> Tuple[str, ...]:
    """Everything that is wrong with one execution. Nothing if it shows the answer."""
    if run.problem:
        return (run.problem,)
    if b"panicked at" in run.stderr:
        return ("panic",)
    if run.exit < 0 or run.exit >= 128:
        return ("crash",)
    if run.exit not in (0, 1):
        return ("tool_error",)
    found = [judge_output(run.stdout, answer.stdout)]
    error = error_of(run, sql)
    if bool(error) != bool(run.exit):
        found.append("exit_and_error_differ")
    elif error != answer.error and names_the_first_alike(error, sql, answer):
        found.append(FIRST_ALIKE)
    elif error != answer.error:
        found.append("missing_error" if not error else "wrong_error" if answer.error else "unexpected_error")
    return tuple(kind for kind in found if kind)


# --- What the rules did --------------------------------------------------------------------------


def places(plan: Sequence[str]) -> Dict[str, tuple]:
    """The parts of a plan that each rule changes, read from the printed tree and not from the trace.

    limit: the limits below a UNION. having: the conditions right above a GROUP BY. filters: the
    conditions below a join.
    """
    found: Dict[str, list] = {rule: [] for rule in RULES}
    above: List[Tuple[int, str]] = []
    for line in plan:
        name = line.lstrip(" │├└─")
        depth = len(line) - len(name)
        while above and above[-1][0] >= depth:
            above.pop()
        kinds = [re.split(r"[\s(]", held)[0] for _, held in above]
        kind = re.split(r"[\s(]", name)[0]
        if kind == "Limit" and any(held.startswith("Union") for held in kinds):
            found["limit"].append(name)
        if kind == "Filter" and any(held.endswith("Join") for held in kinds):
            found["filters"].append(re.sub(r"[()\s]", "", name))
        if kind == "GroupBy" and kinds and kinds[-1] == "Filter":
            found["having"].append(re.sub(r"[()\s]", "", above[-1][1]))
        above.append((depth, name))
    return {rule: tuple(held) for rule, held in found.items()}


def outcomes(trace: Optional[dict]) -> Dict[str, str]:
    """What each rule did in the whole query. A block is optimized more than once, so the most counts."""
    done = {rule: [event["outcome"] for event in trace["events"] if event["rule"] == rule] for rule in RULES}
    return {
        rule: next(what for what in ("rewrote", "refused", "idle", "off") if what in done[rule])
        for rule in RULES
    }


def judge_rules(run: Run, mask: str, wanted: Dict[str, str], off: Optional[Run]) -> Tuple[str, ...]:
    """Whether the rules of the mask, and no others, did what the query asks of them."""
    try:
        if run.trace["mask"] != mask or run.trace["rules"] != list(RULES):
            return ("mask_ignored",)
        did, plan = outcomes(run.trace), places(run.trace["plan"])
        before = places(off.trace["plan"])
    except (AttributeError, KeyError, TypeError, StopIteration):
        return ("no_trace",)
    found = []
    for rule in RULES:
        moved = plan[rule] != before[rule]
        if (did[rule] == "off") != (wanted[rule] == "off") or (wanted[rule] == "off" and moved):
            found.append(f"mask_ignored:{rule}")
        elif wanted[rule] == "rewrote" and did[rule] != "rewrote":
            found.append(f"not_rewritten:{rule}")
        elif wanted[rule] != "rewrote" and did[rule] == "rewrote":
            found.append(f"rewritten:{rule}")
        elif did[rule] != wanted[rule]:
            found.append(f"other_place:{rule}")
        elif moved != (did[rule] == "rewrote"):
            found.append(f"plan_unchanged:{rule}" if not moved else f"plan_changed:{rule}")
    return tuple(found)


BROKEN = ("timeout", "not_run", "panic", "crash", "tool_error", "no_trace")


def evaluate(task: Task, modes: Sequence[str], masks: Sequence[str], execute: Callable) -> Outcome:
    """Run the task with every mask in every mode. Each run is held against the answer first."""
    runs = execute(task, modes, masks)
    failures, classes = [], []
    wrong = False
    for (mode, mask), run in runs.items():
        kinds = judge(run, task.sql, task.answer)
        wrong = wrong or (mask != CLI and bool(set(kinds) - {FIRST_ALIKE}))
        if mask != CLI and not set(kinds) & set(BROKEN):
            kinds += judge_rules(run, mask, task.rules[mask], runs.get((mode, OFF)))
        if kinds:
            failures.append(Failure(mode, mask, kinds))
        classes += [kind for kind in kinds if kind in BROKEN]
        if any(":" in kind or kind == "mask_ignored" for kind in kinds):
            classes.append("plan")
    seen = {key: shown(run) for key, run in runs.items()}
    by_rule = any(len({seen[mode, mask] for mask in masks}) > 1 for mode in modes)
    by_mode = any(len({seen[mode, mask] for mode in modes}) > 1 for mask in masks)
    classes += ["rule_difference"] * by_rule + ["mode_difference"] * by_mode
    if wrong and not by_rule and not by_mode:
        classes.append("common_error")
    for mode in modes:
        if (mode, CLI) in runs and (mode, "111") in runs:
            same = seen[mode, CLI] == seen[mode, "111"]
            plans = [(runs[mode, mask].trace or {}).get("plan") for mask in (CLI, "111")]
            if not same or plans[0] != plans[1]:
                classes.append("cli_difference")
    if failures and not classes:
        classes.append(KNOWN)
    blamed = [
        rule
        for at, rule in enumerate(RULES)
        if any(
            seen[mode, mask] != seen[mode, other]
            for mode in modes
            for mask in masks
            if mask[at] == "0" and (other := mask[:at] + "1" + mask[at + 1 :]) in masks
        )
    ]
    return Outcome(runs, failures, tuple(dict.fromkeys(classes)), tuple(blamed))


def signature(task: Task, outcome: Outcome) -> tuple:
    """How a case fails. A smaller one has to fail like this, for an answer of the same kind."""
    kind = task.answer.error.split(":")[0]
    rules: FrozenSet = frozenset((mask, *held.items()) for mask, held in task.rules.items())
    return kind, rules, frozenset(outcome.failures), frozenset(outcome.classes), outcome.blamed


# --- Artifacts ---------------------------------------------------------------------------------


def task_of(case: model.Case, masks: Sequence[str]) -> Task:
    rules = {mask: model.expected_rules(case.query, mask) for mask in masks}
    return Task(case.sql, case.tables, case.answer, rules)


def revision() -> dict:
    """Which source the tool belongs to. The runner says nothing about its own."""

    def git(*command):
        where = Path(__file__).resolve().parent
        try:
            done = subprocess.run(["git", *command], cwd=where, capture_output=True, text=True, timeout=10)
        except (OSError, subprocess.TimeoutExpired):
            return ""
        return done.stdout.strip() if done.returncode == 0 else ""

    return {"commit": git("rev-parse", "HEAD") or None, "changed": bool(git("status", "--porcelain", "-uno"))}


def artifact(case, task: Task, outcome: Outcome, args, reduction: Optional[dict] = None) -> dict:
    def pack(data: bytes) -> str:
        return base64.b64encode(data).decode()

    def plan(mode, mask):
        run = outcome.runs.get((mode, mask))
        return (run.trace or {}).get("plan", []) if run else []

    first = args.modes[0]
    held = {
        "format": FORMAT,
        "version": VERSION,
        **args.revision,
        "runner_sha256": hashlib.sha256(args.runner.read_bytes()).hexdigest(),
        "seed": case.seed,
        "index": case.index,
        "scenario": case.scenario,
        "sql": task.sql,
        "tables": {name: {"base64": pack(data)} for name, data in task.tables.items()},
        "modes": list(args.modes),
        "masks": list(task.rules),
        "expected": {
            "exit": task.answer.exit,
            "stdout": text_of(task.answer.stdout),
            "error": task.answer.error,
            "rules": task.rules,
        },
        "classes": list(outcome.classes),
        "blamed": list(outcome.blamed),
        "failures": [vars(failure) for failure in outcome.failures],
        "plan_differences": {
            mask: list(difflib.unified_diff(plan(first, OFF), plan(first, mask), OFF, mask, lineterm="", n=9))
            for mask in task.rules
            if mask != OFF
        },
        "runs": [
            {
                "mode": mode,
                "mask": mask,
                "exit": run.exit,
                "problem": run.problem,
                "stdout": text_of(run.stdout),
                "stderr": text_of(run.stderr),
                "error": error_of(run, task.sql),
                "events": (run.trace or {}).get("events"),
                "plan": plan(mode, mask),
            }
            for (mode, mask), run in outcome.runs.items()
        ],
    }
    if reduction:
        held["reduction"] = reduction
    return held


def load_artifact(path: Path) -> Tuple[Task, List[str], List[str], dict]:
    """Input, query, answer, modes and masks of a saved case. Nothing else in the file is used."""

    def check(condition, what):
        if not condition:
            raise ValueError(f"{path}: {what}")

    held = json.loads(path.read_text(encoding="utf-8"))
    check(isinstance(held, dict) and held.get("format") == FORMAT, f"not a {FORMAT} file")
    check(held.get("version") == VERSION, f"version {held.get('version')}, expected {VERSION}")
    sql, tables, expected = held.get("sql"), held.get("tables"), held.get("expected")
    check(isinstance(sql, str) and sql.isprintable(), "sql is not one line of text")
    check(isinstance(tables, dict) and set(tables) == set(TABLES), f"tables have to be {TABLES}")
    try:
        data = {name: base64.b64decode(tables[name]["base64"], validate=True) for name in TABLES}
    except (TypeError, KeyError, ValueError):
        raise ValueError(f"{path}: a table is not base64") from None
    modes, masks = held.get("modes"), held.get("masks")
    for names, allowed in ((modes, MODES), (masks, MASKS)):
        check(
            isinstance(names, list) and names and all(name in allowed for name in names),
            f"modes have to be of {MODES} and masks of {MASKS}",
        )
    check(OFF in masks, f"masks have to include {OFF}")
    check(isinstance(expected, dict) and expected.get("exit") in (0, 1), "no answer")
    check(all(isinstance(expected.get(name), str) for name in ("stdout", "error")), "no answer")
    rules = expected.get("rules")
    check(
        isinstance(rules, dict)
        and all(isinstance(rules.get(mask), dict) and set(rules[mask]) == set(RULES) for mask in masks),
        "it does not say what the rules have to do",
    )
    try:
        recorded = [Failure(f["mode"], f["mask"], tuple(f["kinds"])) for f in held["failures"]]
        classes, blamed = tuple(held["classes"]), tuple(held["blamed"])
    except (KeyError, TypeError):
        raise ValueError(f"{path}: the failure is not recorded") from None
    answer = Answer(expected["exit"], expected["stdout"].encode(), expected["error"])
    task = Task(sql, data, answer, {mask: rules[mask] for mask in masks})
    return task, modes, masks, dict(held, outcome=Outcome({}, recorded, classes, blamed))


# --- Reports -----------------------------------------------------------------------------------


def describe(task: Task, outcome: Outcome) -> str:
    def lines(data: bytes) -> str:
        return " ".join(text_of(data).splitlines()) or "nothing"

    text = [f"  sql: {task.sql}"]
    text += [f"  {name}: {lines(data)}" for name, data in task.tables.items()]
    text.append(f"  expected: {lines(task.answer.stdout)}, then {task.answer.error or 'no error'}")
    if outcome.classes:
        by = f" (by {', '.join(outcome.blamed)})" if outcome.blamed else ""
        text.append(f"  {', '.join(outcome.classes)}{by}")
    for failure in outcome.failures:
        run = outcome.runs.get((failure.mode, failure.mask))
        seen = (
            f": {lines(run.stdout)}, then {run.problem or error_of(run, task.sql) or 'no error'}"
            if run
            else ""
        )
        text.append(f"  {failure.mode}/{failure.mask}: {', '.join(failure.kinds)}{seen}")
    return "\n".join(text)


def _is_composed(case, masks) -> bool:
    """A condition that only reaches a join because HAVING gave it up first."""
    alone = model.expected_rules(case.query, "001")["filters"]
    both = model.expected_rules(case.query, "011")["filters"]
    return any(mask.endswith("11") for mask in masks) and (alone, both) == ("idle", "rewrote")


def fuzz(args, execute: Runner) -> int:
    names = list(model.SCENARIOS)
    indices = [args.index] if args.index is not None else range(args.cases)
    wanted = args.scenarios or (names if args.index is None else [names[args.index % len(names)]])
    output = Output(args.out, (FORMAT, SUMMARY))
    stats = {
        name: dict(
            cases=0, executions=0, no_error=0, expected_errors=0, redraws=0, failed=0, known=0, seconds=0.0
        )
        for name in wanted
    }
    rules = {rule: Counter() for rule in RULES}
    shapes, covered, classes, blamed = set(), Counter(), Counter(), Counter()
    composed, failed, known, ungenerated, reduced = [], [], [], [], set()
    start = time.monotonic()
    for index in indices:
        name = names[index % len(names)]
        if name not in stats:
            continue
        numbers, began, calls = stats[name], time.monotonic(), execute.calls
        try:
            case = model.generate(args.seed, index)
        except model.GenerationError as exc:
            ungenerated.append(index)
            print(f"NOT GENERATED {exc}")
            continue
        task = task_of(case, args.masks)
        outcome = evaluate(task, args.modes, args.masks, execute)
        numbers["cases"] += 1
        numbers["executions"] += execute.calls - calls
        numbers["redraws"] += case.redraws
        numbers["expected_errors" if task.answer.error else "no_error"] += 1
        numbers["seconds"] += time.monotonic() - began
        shapes.add(model.structure(case.query))
        covered.update(set(model.features(case)))
        for at, rule in enumerate(RULES):
            # From the traces: the most that the rule did under a mask that has it.
            did = {
                event.get("outcome")
                for (_, mask), run in outcome.runs.items()
                if mask != CLI and mask[at] == "1"
                for event in (run.trace or {}).get("events", ())
                if event.get("rule") == rule
            }
            rules[rule].update(
                [next((what for what in ("rewrote", "refused", "idle") if what in did), "off")]
            )
        if _is_composed(case, args.masks) and not outcome.failed:
            composed.append(index)
        if outcome.known:
            if not known:
                output.write("known.json", artifact(case, task, outcome, args))
                print(f"KNOWN DEFECT {name} seed={args.seed} index={index}\n{describe(task, outcome)}")
            known.append(index)
            numbers["known"] += 1
        if not (outcome.failed or (outcome.known and args.strict)):
            continue
        failed.append(index)
        numbers["failed"] += 1
        masks = args.masks
        if "rule_difference" in outcome.classes and not outcome.blamed:
            masks = [mask for mask in MASKS if mask in args.masks or mask in ONE_BY_ONE]
            task = task_of(case, masks)
            outcome = evaluate(task, args.modes, masks, execute)
        classes.update(outcome.classes)
        blamed.update(outcome.blamed)
        saved = output.save(case, artifact(case, task, outcome, args))
        if len(failed) <= MAX_PRINTED:
            print(f"FAIL {name} seed={args.seed} index={index}\n{describe(task, outcome)}")
            print(f"  replay: --replay {saved}" if saved else f"  again: --seed {args.seed} --index {index}")
        # One reduction for each way to fail in each scenario. More of them show the same again.
        if args.shrink and saved and (name, outcome.classes, outcome.blamed) not in reduced:
            reduced.add((name, outcome.classes, outcome.blamed))
            _reduce(args, masks, execute, output, case, task, outcome)
    elapsed = time.monotonic() - start

    if len(failed) > MAX_PRINTED:
        print(f"... and {len(failed) - MAX_PRINTED} more failed cases")
    for name, numbers in stats.items():
        numbers["seconds"] = round(numbers["seconds"], 3)
        print(
            f"{name}: {numbers['cases']} cases, {numbers['executions']} executions, {numbers['no_error']} without "
            f"and {numbers['expected_errors']} with an expected error, {numbers['failed']} failed, "
            f"{numbers['known']} with the known defect, "
            f"{numbers['seconds']:.2f}s"
        )
    cases = sum(numbers["cases"] for numbers in stats.values())
    executions = sum(numbers["executions"] for numbers in stats.values())
    missing = [name for name, numbers in stats.items() if not numbers["cases"]]
    for rule in RULES:
        print(
            f"rule {rule}: {', '.join(f'{rules[rule][what]} {what}' for what in ('rewrote', 'refused', 'idle'))}"
        )
    print(f"HAVING gave a join its condition in {len(composed)} cases: {composed[:10]}")
    print(
        f"{cases} cases, {executions} executions, {len(failed)} failed cases, {len(known)} with the known defect, "
        f"{len(shapes)} structures, "
        f"{elapsed:.2f}s (seed {args.seed}, modes {','.join(args.modes)}, masks {','.join(args.masks)})"
    )
    if classes:
        print("failures: " + ", ".join(f"{kind}={count}" for kind, count in sorted(classes.items())))
    # A run of every scenario has to show each rule at work, and a query that it has to leave alone.
    uncovered = [
        f"{rule} never {what}"
        for at, rule in enumerate(RULES)
        for what in ("rewrote", "refused")
        if set(stats) == set(names) and any(mask[at] == "1" for mask in args.masks) and not rules[rule][what]
    ]
    if missing:
        print(f"no case of: {', '.join(missing)}")
    if uncovered:
        print(f"not covered: {', '.join(uncovered)}")
    output.write(
        "summary.json",
        {
            "format": SUMMARY,
            "version": VERSION,
            **args.revision,
            "seed": args.seed,
            "modes": list(args.modes),
            "masks": list(args.masks),
            "cli": bool(args.cli),
            "cases": cases,
            "executions": executions,
            "seconds": round(elapsed, 3),
            "structures": len(shapes),
            "failed": failed,
            "known_defect": known,
            "failure_classes": dict(classes),
            "blamed": dict(blamed),
            "not_generated": ungenerated,
            "scenarios_without_a_case": missing,
            "rules": {rule: dict(rules[rule]) for rule in RULES},
            "not_covered": uncovered,
            "having_then_join": composed,
            "coverage": dict(sorted(covered.items())),
            "scenarios": stats,
        },
    )
    return int(bool(failed or ungenerated or missing or uncovered or not cases))


def _reduce(args, masks, execute, output, case, task, outcome):
    def signature_of(candidate):
        held = task_of(candidate, masks)
        return signature(held, evaluate(held, args.modes, masks, execute))

    found = shrink(case, signature(task, outcome), signature_of, args.shrink_attempts)
    before, after = measures(case), measures(found.case)
    small = task_of(found.case, masks)
    held = artifact(
        found.case,
        small,
        evaluate(small, args.modes, masks, execute),
        args,
        {
            "original": f"case-{case.index}.json",
            "attempts": found.attempts,
            "accepted": found.accepted,
            "complete": found.complete,
            "before": before,
            "after": after,
        },
    )
    path = output.save(case, held, ".min")
    sizes = ", ".join(f"{what} {before[what]} -> {after[what]}" for what in before)
    end = "" if found.complete else ", stopped at the limit"
    print(f"  reduced in {found.attempts} attempts{end}: {sizes}\n    sql: {found.case.sql}")
    print(f"    replay: --replay {path}")


def replay(args, execute: Runner) -> int:
    task, modes, masks, held = args.replay
    modes, masks = args.modes or modes, args.masks or masks
    if not set(masks) <= set(task.rules):
        print(f"the file has no answer for the masks {', '.join(sorted(set(masks) - set(task.rules)))}")
        return 2
    outcome = evaluate(task, modes, masks, execute)
    label = " ".join(f"{name}={held[name]}" for name in ("scenario", "seed", "index") if name in held)
    print(f"{label} modes={','.join(modes)} masks={','.join(masks)}\n{describe(task, outcome)}")
    if not outcome.classes:
        print("passes now")
        return 0
    if outcome.known and not args.strict:
        print("passes now, but for the known defect")
        return 0

    def of(found):
        return {f for f in found.failures if f.mode in modes and f.mask in masks}

    same = of(outcome) == of(held["outcome"])
    if (modes, masks) == (held["modes"], held["masks"]) and not args.cli:
        same = same and set(outcome.classes) == set(held["outcome"].classes)
    print("fails as recorded" if same else "fails in another way than recorded")
    return 1


# --- Arguments ---------------------------------------------------------------------------------


def _masks(text):
    masks = list(MASKS) if text == "all" else choices(MASKS)(text)
    if OFF not in masks:
        raise argparse.ArgumentTypeError(f"{OFF} is missing: the other plans are compared with it")
    return masks


def parse_arguments(argv):
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "--runner", type=Path, required=True, help="the executable of the example optimizer_rules"
    )
    parser.add_argument("--cli", type=Path, help="a logq that has to show the same as mask 111")
    parser.add_argument("--seed", type=int, help="default: 42")
    which = parser.add_mutually_exclusive_group()
    which.add_argument("--cases", type=int, help="run the cases 0 to N-1 (default: 100)")
    which.add_argument("--index", type=int, help="run this case only")
    which.add_argument("--replay", type=Path, help="run the input and query of a saved case")
    parser.add_argument("--masks", type=_masks, help="a list with 000 in it, or all (default: 000,111)")
    parser.add_argument(
        "--modes", type=choices(MODES), help="file, row (stdin row reader), or both (default)"
    )
    parser.add_argument(
        "--scenarios", type=choices(tuple(model.SCENARIOS)), help="run these only; each has to have a case"
    )
    parser.add_argument("--out", type=Path, help="directory for failing cases and summary.json")
    parser.add_argument("--shrink", action="store_true", help="also write smaller cases (needs --out)")
    parser.add_argument(
        "--shrink-attempts", type=int, default=400, help="cases tried for each (default: 400)"
    )
    parser.add_argument("--strict", action="store_true", help="the known defect is a failure too")
    parser.add_argument("--timeout", type=float, default=10, help="seconds for one query (default: 10)")
    parser.add_argument("--jobs", type=int, default=4, help="runs of one case at a time (default: 4)")
    args = parser.parse_args(argv)
    for path in filter(None, (args.runner, args.cli)):
        if not path.is_file() or not os.access(path, os.X_OK):
            parser.error(f"{path} is not an executable file")
    if args.timeout <= 0 or args.shrink_attempts < 1 or args.jobs < 1:
        parser.error("--timeout, --shrink-attempts and --jobs have to be positive")
    if args.replay is not None:
        if args.seed is not None or args.scenarios or args.out or args.shrink:
            parser.error("--replay takes everything but --runner, --cli, --modes and --masks from its file")
        try:
            args.replay = load_artifact(args.replay)
        except (OSError, ValueError) as exc:
            parser.error(str(exc))
        return args
    args.seed = 42 if args.seed is None else args.seed
    args.modes = args.modes or list(MODES)
    args.masks = args.masks or [OFF, "111"]
    if args.cli and "111" not in args.masks:
        parser.error("--cli is compared with the mask 111")
    if args.index is None:
        args.cases = 100 if args.cases is None else args.cases
        if args.cases < 1:
            parser.error("--cases has to be positive")
    elif args.index < 0 or args.scenarios:
        parser.error("--index has to be a case by its number, without --scenarios")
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
    with tempfile.TemporaryDirectory(prefix="logq_optimizer_") as directory:
        execute = Runner(args.runner, args.cli, Path(directory), args.timeout, args.jobs)
        with execute.pool:
            return replay(args, execute) if args.replay else fuzz(args, execute)


if __name__ == "__main__":
    sys.exit(main())
