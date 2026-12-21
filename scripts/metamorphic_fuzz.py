#!/usr/bin/env python3
"""Run random pairs of equivalent queries on logq and check each result against its own answer.

A planner that is wrong is wrong in every pipeline, so comparing pipelines does not show it. Here one
question is asked in two ways, and the answer to each is worked out from the input rows
(metamorphic_model.py). A pair fails if a query is refused, hangs, crashes or prints anything but
its answer: field names and their order, integer types, values, rows and their order. Two queries
that are wrong alike fail too.

  metamorphic_fuzz.py --binary target/debug/logq --seed 42 --cases 100 --out target/meta
  metamorphic_fuzz.py --binary target/debug/logq --seed 42 --index 17
  metamorphic_fuzz.py --binary target/debug/logq --replay target/meta/first.json

A pair depends on its seed and index only. With --out, each failing pair is written as case-N.json,
the first of them also as first.json, and --shrink adds a smaller pair that fails in the same way
(*.min.json) for the first failure of each kind. The exit code is 0 if every pair passed, 1 if one
failed or a requested scenario did not run, and 2 for wrong arguments. Requires Python 3.9+ only.
"""

import argparse
import json
import os
import re
import subprocess
import sys
import tempfile
import time
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Dict, List, Optional, Sequence, Tuple

import metamorphic_model as model
from metamorphic_shrink import measures, shrink

FORMAT, VERSION = "logq-metamorphic-case", 1
SUMMARY = "logq-metamorphic-summary"
MODES = ("file", "row")
SIDES = ("base", "variant")
MAX_SAVED = 200  # failing pairs that one run writes
MAX_PRINTED = 10


@dataclass(frozen=True)
class Pair:
    """What a run needs of a case. A replay reads it from a file, without the generator."""

    jsonl: str
    sql: Dict[str, str]
    expected: Dict[str, List[dict]]
    column_map: Tuple[Tuple[str, str], ...]
    added: Tuple[Tuple[str, str], ...]


@dataclass(frozen=True)
class Run:
    """How one execution ended. `problem` is set where it did not end by itself."""

    exit: Optional[int]
    stdout: str
    stderr: str
    problem: str = ""


@dataclass(frozen=True)
class Verdict:
    kind: str
    detail: str = ""
    rows: Optional[List[dict]] = field(default=None, repr=False)  # if the output could be read


@dataclass(frozen=True)
class Failure:
    mode: str
    side: str
    kind: str
    reason: str  # of a rejection or a panic, without the names and numbers in it


@dataclass(frozen=True)
class Outcome:
    runs: List[Tuple[str, str, Run, Verdict]]
    relations: Dict[str, str]
    failures: List[Failure]

    @property
    def signature(self) -> frozenset:
        return frozenset(self.failures)

    @property
    def failed(self) -> bool:
        return bool(self.failures)

    @property
    def kinds(self) -> Tuple[str, ...]:
        return tuple(sorted({failure.kind for failure in self.failures}))


# --- Execution ---------------------------------------------------------------------------------


class Cli:
    """Runs a query with the logq binary, on one thread, over a file or on the stdin row reader."""

    def __init__(self, binary: Path, directory: Path, timeout: float):
        self.binary = str(binary.resolve())
        self.input = directory / "input.jsonl"
        self.timeout = timeout
        self.calls = 0
        # Test hooks of the caller's environment must not choose the pipeline.
        self.env = {name: held for name, held in os.environ.items() if not name.startswith("LOGQ_")}

    def __call__(self, pair: Pair, side: str, mode: str) -> Run:
        data = pair.jsonl.encode()
        source, env, stdin = "stdin", dict(self.env, LOGQ_STDIN_ROW_READER="1"), data
        if mode == "file":
            self.input.write_bytes(data)
            source, env, stdin = str(self.input), self.env, b""
        command = [self.binary, "query", "--output", "ndjson", "--threads", "1"]
        command += ["--table", f"{model.TABLE}:jsonl={source}", "--", pair.sql[side]]
        self.calls += 1
        try:
            done = subprocess.run(command, input=stdin, capture_output=True, timeout=self.timeout, env=env)
        except subprocess.TimeoutExpired as exc:
            return Run(None, _text(exc.stdout), _text(exc.stderr), "timeout")
        except OSError as exc:
            return Run(None, "", str(exc), "not_run")
        return Run(done.returncode, _text(done.stdout), _text(done.stderr))


def _text(data: Optional[bytes]) -> str:
    return (data or b"").decode("utf-8", errors="backslashreplace")


# --- Verdicts ----------------------------------------------------------------------------------


def read_rows(stdout: str) -> List[dict]:
    """NDJSON as logq has to write it: one object on each line, no field twice, plain numbers."""

    def unique(pairs):
        if len(dict(pairs)) != len(pairs):
            raise ValueError("a field stands twice in one row")
        return dict(pairs)

    def constant(name):
        raise ValueError(f"{name} is no JSON")

    if stdout and not stdout.endswith("\n"):
        raise ValueError("the last line does not end")
    rows = []
    for line in stdout.split("\n")[:-1]:
        row = json.loads(line, object_pairs_hook=unique, parse_constant=constant)
        if not isinstance(row, dict):
            raise ValueError(f"not an object: {line[:80]}")
        rows.append(row)
    return rows


def _typed(row):
    """1, 1.0 and true are equal in Python, but not here. Neither is another order of fields."""
    return [(name, type(held).__name__, repr(held)) for name, held in row.items()]


def judge(run: Run, expected: List[dict]) -> Verdict:
    """The first thing that is wrong with one execution, or `ok`."""
    if run.problem:
        return Verdict(run.problem, run.stderr[:400])
    if "panicked at" in run.stderr:
        return Verdict("panic", run.stderr[:400])
    if run.exit < 0 or run.exit >= 128:
        return Verdict("crash", f"exit {run.exit} {run.stderr[:400]}")
    if run.exit:
        return Verdict("rejected", f"exit {run.exit} {run.stderr[:400]}")
    try:
        rows = read_rows(run.stdout)
    except (ValueError, RecursionError) as exc:
        return Verdict("bad_output", f"{exc}: {run.stdout[:200]!r}")
    if [_typed(row) for row in rows] == [_typed(row) for row in expected]:
        return Verdict("ok", rows=rows)
    names = list(expected[0]) if expected else []
    other = next((row for row in rows if list(row) != names), None)
    if other is not None:
        return Verdict("wrong_columns", f"expected {names}, got {list(other)}", rows)
    if len(rows) != len(expected):
        return Verdict("wrong_row_count", f"expected {len(expected)} rows, got {len(rows)}", rows)
    at = next(i for i, row in enumerate(rows) if _typed(row) != _typed(expected[i]))
    detail = f"row {at + 1}: expected {json.dumps(expected[at])}, got {json.dumps(rows[at])}"
    if rows == expected:
        return Verdict("wrong_type", detail, rows)
    # As multisets, so that a duplicate row counts as often as it is there.
    if Counter(map(repr, map(_typed, rows))) == Counter(map(repr, map(_typed, expected))):
        return Verdict("wrong_order", detail, rows)
    return Verdict("wrong_value", detail, rows)


def compare_sides(pair: Pair, base: Verdict, variant: Verdict) -> str:
    """Whether the two results are related as promised, whatever the right answer is."""
    if base.rows is None or variant.rows is None:
        return "not compared"
    try:
        # A new column first: it has to repeat the column that returned its key before.
        added = [{new: row[new] for new, _ in pair.added} for row in variant.rows]
        copied = [{new: row[old] for new, old in pair.added} for row in base.rows]
        restored = [{old: row[new] for old, new in pair.column_map} for row in variant.rows]
        kept = [{old: row[old] for old, _ in pair.column_map} for row in base.rows]
    except KeyError:
        return "broken"
    same = [_typed(row) for row in added] == [_typed(row) for row in copied]
    same = same and [_typed(row) for row in restored] == [_typed(row) for row in kept]
    return "holds" if same else "broken"


def _reason(kind: str, stderr: str) -> str:
    if kind not in ("rejected", "panic"):
        return ""
    lines = stderr.splitlines() or [""]
    line = next((line for line in lines if "panicked at" in line), lines[0])
    return re.sub(r"`[^`]*`|'[^']*'|\"[^\"]*\"|\d+", "_", line)


def evaluate(pair: Pair, modes: Sequence[str], execute: Callable[[Pair, str, str], Run]) -> Outcome:
    """Run both queries in each mode. Each result is held against its own answer first."""
    runs, relations, failures = [], {}, []
    for mode in modes:
        verdicts = {}
        for side in SIDES:
            run = execute(pair, side, mode)
            verdict = verdicts[side] = judge(run, pair.expected[side])
            runs.append((mode, side, run, verdict))
            if verdict.kind != "ok":
                failures.append(Failure(mode, side, verdict.kind, _reason(verdict.kind, run.stderr)))
        relations[mode] = compare_sides(pair, verdicts["base"], verdicts["variant"])
        if relations[mode] == "broken" and all(verdict.kind == "ok" for verdict in verdicts.values()):
            failures.append(Failure(mode, "variant", "relation_broken", ""))
    return Outcome(runs, relations, failures)


# --- Artifacts ---------------------------------------------------------------------------------


def pair_of(case: model.Case) -> Pair:
    return Pair(
        case.jsonl,
        {side: case.sql(side) for side in SIDES},
        {side: case.expected(side) for side in SIDES},
        case.column_map,
        case.added,
    )


def artifact(
    case: model.Case, modes: Sequence[str], outcome: Outcome, reduction: Optional[dict] = None
) -> dict:
    pair = pair_of(case)
    held = {
        "format": FORMAT,
        "version": VERSION,
        "seed": case.seed,
        "index": case.index,
        "scenario": case.scenario,
        "relation": case.relation,
        "precondition": case.precondition,
        "failure": [vars(failure) for failure in outcome.failures],
        "relation_result": outcome.relations,
        "modes": list(modes),
        "jsonl": pair.jsonl,
    }
    for side in SIDES:
        held[side] = {"sql": pair.sql[side], "expected": pair.expected[side]}
    held["column_map"] = [list(names) for names in pair.column_map]
    held["added"] = [list(names) for names in pair.added]
    held["runs"] = [
        {
            "mode": mode,
            "side": side,
            "exit": run.exit,
            "stdout": run.stdout,
            "stderr": run.stderr,
            "verdict": verdict.kind,
            "detail": verdict.detail,
        }
        for mode, side, run, verdict in outcome.runs
    ]
    if reduction:
        held["reduction"] = reduction
    return held


def load_artifact(path: Path) -> Tuple[Pair, List[str], frozenset, dict]:
    """Data, queries, answers and modes of a saved case. Nothing else in the file is used."""

    def check(condition, what):
        if not condition:
            raise ValueError(f"{path}: {what}")

    def is_pairs(held):
        return isinstance(held, list) and all(
            isinstance(names, list) and len(names) == 2 and all(isinstance(n, str) for n in names)
            for names in held
        )

    held = json.loads(path.read_text(encoding="utf-8"))
    check(isinstance(held, dict) and held.get("format") == FORMAT, f"not a {FORMAT} file")
    check(held.get("version") == VERSION, f"version {held.get('version')}, expected {VERSION}")
    check(isinstance(held.get("jsonl"), str), "jsonl is not text")
    for side in SIDES:
        query = held.get(side)
        check(isinstance(query, dict) and isinstance(query.get("sql"), str), f"{side} has no sql")
        rows = query.get("expected")
        check(isinstance(rows, list) and all(isinstance(row, dict) for row in rows), f"{side} has no answer")
    check(is_pairs(held.get("column_map")) and is_pairs(held.get("added")), "columns are not mapped by name")
    modes = held.get("modes")
    check(
        isinstance(modes, list) and modes and all(mode in MODES for mode in modes),
        f"modes have to be of {MODES}",
    )
    failures = held.get("failure")
    try:
        recorded = frozenset(Failure(**failure) for failure in failures)
    except TypeError:
        raise ValueError(f"{path}: the failure is not recorded") from None
    pair = Pair(
        held["jsonl"],
        {side: held[side]["sql"] for side in SIDES},
        {side: held[side]["expected"] for side in SIDES},
        tuple(tuple(names) for names in held["column_map"]),
        tuple(tuple(names) for names in held["added"]),
    )
    return pair, modes, recorded, held


# --- Reports -----------------------------------------------------------------------------------


def describe(pair: Pair, outcome: Outcome) -> str:
    text = [f"  base:    {pair.sql['base']}", f"  variant: {pair.sql['variant']}"]
    for mode, side, _, verdict in outcome.runs:
        if verdict.kind != "ok":
            text.append(f"  {mode}/{side}: {verdict.kind}: {(verdict.detail.splitlines() or [''])[0]}")
    if outcome.failed and "holds" in outcome.relations.values():
        text.append("  the two queries agree with each other where both are wrong")
    return "\n".join(text)


def earlier_files(directory: Path) -> List[Path]:
    """What an earlier run left in `directory`. A file of another origin with such a name is an error."""
    found = []
    for path in sorted(directory.iterdir()):
        if re.fullmatch(r"(case-\d+|first)(\.min)?\.json|summary\.json", path.name):
            held = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(held, dict) or held.get("format") not in (FORMAT, SUMMARY):
                raise ValueError(f"{path} is not a file of this program")
            found.append(path)
    return found


class Output:
    """The files of a run. They replace those of an earlier one."""

    def __init__(self, directory: Optional[Path]):
        self.directory = directory
        self.saved = 0
        if directory:
            for path in earlier_files(directory):
                path.unlink()

    def write(self, name: str, held: dict) -> Optional[Path]:
        if not self.directory:
            return None
        path = self.directory / name
        path.write_text(json.dumps(held, indent=1) + "\n", encoding="utf-8")
        return path

    def save(self, case, held, suffix="") -> Optional[Path]:
        is_first = self.saved == 0
        if not suffix:
            if self.saved == MAX_SAVED:
                return None
            self.saved += 1
        if is_first or (suffix and self.saved == 1):
            self.write(f"first{suffix}.json", held)
        return self.write(f"case-{case.index}{suffix}.json", held)


def fuzz(args, cli: Cli) -> int:
    indices = [args.index] if args.index is not None else range(args.cases)
    names = list(model.SCENARIOS)
    wanted = (
        [names[args.index % len(names)]] if args.index is not None else args.scenarios or names[: args.cases]
    )
    output = Output(args.out)
    stats = {
        name: dict(generated=0, run=0, redraws=0, failed=0, executions=0, seconds=0.0, failures=Counter())
        for name in wanted
    }
    shapes: Dict[str, set] = {name: set() for name in wanted}
    features: Dict[str, Counter] = {name: Counter() for name in wanted}
    failed, ungenerated, reduced = [], [], set()
    start = time.monotonic()
    for index in indices:
        name = names[index % len(names)]
        if name not in stats:
            continue
        numbers, began = stats[name], time.monotonic()
        try:
            case = model.generate(args.seed, index)
        except model.GenerationError as exc:
            ungenerated.append(index)
            print(f"NOT GENERATED {exc}")
            continue
        numbers["generated"] += 1
        numbers["redraws"] += case.redraws
        shapes[name].add(case.structure)
        features[name].update(model.features(case))
        pair, calls = pair_of(case), cli.calls
        outcome = evaluate(pair, args.modes, cli)
        numbers["run"] += 1
        numbers["executions"] += cli.calls - calls
        numbers["seconds"] += time.monotonic() - began
        if not outcome.failed:
            continue
        failed.append(index)
        numbers["failed"] += 1
        numbers["failures"].update(outcome.kinds)
        saved = output.save(case, artifact(case, args.modes, outcome))
        if len(failed) <= MAX_PRINTED:
            print(f"FAIL {name} ({case.relation}) seed={args.seed} index={index}\n{describe(pair, outcome)}")
            print(f"  replay: --replay {saved}" if saved else f"  again: --seed {args.seed} --index {index}")
        # One reduction for each way to fail in each scenario. More of them show the same again.
        if args.shrink and saved and (name, outcome.kinds) not in reduced:
            reduced.add((name, outcome.kinds))
            _reduce(args, cli, output, case, outcome)
    elapsed = time.monotonic() - start
    if len(failed) > MAX_PRINTED:
        print(f"... and {len(failed) - MAX_PRINTED} more failed pairs")
    if args.out and len(failed) > output.saved:
        print(f"{len(failed) - output.saved} failed pairs are not saved, see `failed` in summary.json")

    for name, numbers in stats.items():
        numbers["structures"] = len(shapes[name])
        kinds = ", ".join(f"{kind}={count}" for kind, count in sorted(numbers["failures"].items()))
        print(
            f"{name}: {numbers['generated']} generated, {numbers['run']} run, {numbers['structures']} structures, "
            f"{numbers['redraws']} redraws, {numbers['failed']} failed{f' ({kinds})' if kinds else ''}, "
            f"{numbers['seconds']:.2f}s"
        )
    pairs = sum(numbers["run"] for numbers in stats.values())
    executions = sum(numbers["executions"] for numbers in stats.values())
    missing = [name for name, numbers in stats.items() if not numbers["run"]]
    print(
        f"{pairs} pairs, {executions} executions, {len(failed)} failed pairs, "
        f"{len(set().union(*shapes.values()))} structures, {elapsed:.2f}s "
        f"(seed {args.seed}, modes {','.join(args.modes)})"
    )
    if missing:
        print(f"no case of: {', '.join(missing)}")
    for name, numbers in stats.items():
        numbers["coverage"] = dict(sorted(features[name].items()))
        numbers["seconds"] = round(numbers["seconds"], 3)
    output.write(
        "summary.json",
        {
            "format": SUMMARY,
            "version": VERSION,
            "seed": args.seed,
            "modes": list(args.modes),
            "pairs": pairs,
            "executions": executions,
            "seconds": round(elapsed, 3),
            "failed": failed,
            "not_generated": ungenerated,
            "scenarios_without_a_case": missing,
            "scenarios": stats,
        },
    )
    return int(bool(failed or ungenerated or missing or not pairs))


def _reduce(args, cli, output, case, outcome):
    def again(candidate):
        return evaluate(pair_of(candidate), args.modes, cli)

    found = shrink(case, outcome.signature, again, args.shrink_attempts)
    before, after = measures(case), measures(found.case)
    held = artifact(
        found.case,
        args.modes,
        again(found.case),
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
    print(f"  reduced in {found.attempts} attempts{end}: {sizes}")
    print(f"    base:    {found.case.sql('base')}\n    variant: {found.case.sql('variant')}")
    print(f"    replay: --replay {path}")


def replay(args, cli: Cli) -> int:
    pair, modes, recorded, held = args.replay
    modes = args.modes or modes
    outcome = evaluate(pair, modes, cli)
    recorded = frozenset(failure for failure in recorded if failure.mode in modes)
    label = " ".join(
        f"{name}={held[name]}" for name in ("scenario", "relation", "seed", "index") if name in held
    )
    print(f"{label} modes={','.join(modes)}\n{describe(pair, outcome)}")
    if not outcome.failed:
        print("passes now")
        return 0
    same = outcome.signature == recorded
    print("fails as recorded" if same else "fails in another way than recorded")
    return 1


# --- Arguments ---------------------------------------------------------------------------------


def _choices(allowed):
    def parse(text):
        names = [name.strip() for name in text.split(",")]
        unknown = [name for name in names if name not in allowed]
        if unknown or len(set(names)) != len(names):
            raise argparse.ArgumentTypeError(f"{text!r} is not a list of {', '.join(allowed)}")
        return names

    return parse


def parse_arguments(argv):
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--binary", type=Path, required=True, help="the logq executable to test")
    parser.add_argument("--seed", type=int, help="default: 42")
    which = parser.add_mutually_exclusive_group()
    which.add_argument("--cases", type=int, help="run the pairs 0 to N-1 (default: 100)")
    which.add_argument("--index", type=int, help="run this pair only")
    which.add_argument("--replay", type=Path, help="run the data and queries of a saved pair")
    parser.add_argument(
        "--modes", type=_choices(MODES), help="file, row (stdin row reader), or both (default)"
    )
    parser.add_argument(
        "--scenarios", type=_choices(tuple(model.SCENARIOS)), help="run these only; each has to have a pair"
    )
    parser.add_argument("--out", type=Path, help="directory for failing pairs and summary.json")
    parser.add_argument("--shrink", action="store_true", help="also write smaller pairs (needs --out)")
    parser.add_argument(
        "--shrink-attempts", type=int, default=300, help="pairs tried for each (default: 300)"
    )
    parser.add_argument("--timeout", type=float, default=10, help="seconds for one query (default: 10)")
    args = parser.parse_args(argv)
    if not args.binary.is_file() or not os.access(args.binary, os.X_OK):
        parser.error(f"{args.binary} is not an executable file")
    if args.timeout <= 0 or args.shrink_attempts < 1:
        parser.error("--timeout and --shrink-attempts have to be positive")
    if args.replay is not None:
        if args.seed is not None or args.scenarios or args.out or args.shrink:
            parser.error("--replay takes everything but --binary, --modes and --timeout from its file")
        try:
            args.replay = load_artifact(args.replay)
        except (OSError, ValueError) as exc:
            parser.error(str(exc))
        return args
    args.seed = 42 if args.seed is None else args.seed
    args.modes = args.modes or list(MODES)
    if args.index is None:
        args.cases = 100 if args.cases is None else args.cases
        if args.cases < 1:
            parser.error("--cases has to be positive")
    elif args.index < 0 or args.scenarios:
        parser.error("--index has to be a pair by its number, without --scenarios")
    if args.shrink and not args.out:
        parser.error("--shrink needs --out")
    if args.out:
        try:
            args.out.mkdir(parents=True, exist_ok=True)
            earlier_files(args.out)
        except (OSError, ValueError) as exc:
            parser.error(f"--out: {exc}")
    return args


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_arguments(argv)
    with tempfile.TemporaryDirectory(prefix="logq_metamorphic_") as directory:
        cli = Cli(args.binary, Path(directory), args.timeout)
        return replay(args, cli) if args.replay else fuzz(args, cli)


if __name__ == "__main__":
    sys.exit(main())
