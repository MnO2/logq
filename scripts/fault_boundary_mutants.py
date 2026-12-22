#!/usr/bin/env python3
"""Break logq on purpose, in a copy, and check that fault_boundary_fuzz.py finds each defect.

  fault_boundary_mutants.py [--runner target/debug/examples/fault_probe] [--only NAME,...]

The copy is made in target/fault-mutants (or --root), with the files as they are now. It is built once,
with every defect in it, and FAULT_MUTANT chooses the one that is active. The program itself has none of
this. bin/NAME in that directory is a runner with one defect, for --runner of the fuzzer:

  fault_boundary_fuzz.py --runner target/fault-mutants/bin/charge_leaks --seed 42 --index 6

A defect counts as found if the run fails, if it fails as MUTANTS says, and if a smaller case that fails
in the same way was found, passes with the copy that has no active defect (bin/none), and still fails in
the same way when its file is run again. bin/none, and --runner if it is given, have to pass every case.
The failing cases and the smaller ones are in out/NAME. The exit code is 0 if all of this holds, 1 if not,
and 2 if the source has changed so that a defect no longer fits. Requires Python 3.9+ and cargo.
"""

import argparse
import json
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Dict, List, NamedTuple, Optional, Tuple

import fuzz_mutants
from fault_boundary_model import PARALLEL
from fuzz_mutants import ROOT, Changed

FUZZER = str(ROOT / "scripts/fault_boundary_fuzz.py")
VARIABLE = "FAULT_MUTANT"
MEMORY = "src/execution/memory.rs"
SPILL = "src/execution/spill/mod.rs"
FILES = "src/execution/spill/io.rs"
SORT = "src/execution/sort_spill.rs"
GROUPS = "src/execution/batch_groupby/state.rs"
UNGROUPED = "src/execution/batch_groupby/ungrouped_spill.rs"
PROGRESS = "src/execution/pipeline/progress.rs"
FEED = "src/execution/pipeline/feed.rs"


class Mutant(NamedTuple):
    what: str
    finds: str  # the class of failure that has to be among those found
    changes: Tuple[fuzz_mutants.Change, ...]
    arguments: Tuple[str, ...] = ()


MUTANTS: Dict[str, Mutant] = {
    # The tool is wrong: a fault that is set up and never fires must not pass for a survived one.
    "fault_never_fires": Mutant(
        "the event that is to fail is counted, and does not fail",
        "missed_hit",
        (
            (
                "src/execution/probe/on.rs",
                "event.injected = (seen.counted == fault.nth).then_some(fault.action);",
                'event.injected = (seen.counted == fault.nth && !crate::mutant("fault_never_fires")).then_some(fault.action);',
            ),
        ),
    ),
    # An error does not arrive, or arrives with the wrong rows.
    "failed_run_is_dropped": Mutant(
        "a sort takes a run that it could not write for one that it wrote, and the rows are gone",
        "hidden_error",
        (
            (
                SORT,
                "                .append_frame(&self.buffer, &mut self.comp_scratch)\n                .map_err(io_error)?;\n",
                "                .append_frame(&self.buffer, &mut self.comp_scratch)\n                .map(|_| ())\n"
                '                .or_else(|error| if crate::mutant("failed_run_is_dropped") { Ok(()) } else { Err(io_error(error)) })?;\n',
            ),
        ),
    ),
    "failed_read_is_the_end": Mutant(
        "a run that cannot be read any further is taken for one that is over",
        "hidden_error",
        (
            (
                SORT,
                "        self.heads[index] = self.read(index)?;\n",
                "        self.heads[index] = match self.read(index) {\n"
                '            Err(_) if crate::mutant("failed_read_is_the_end") => None,\n            read => read?,\n        };\n',
            ),
        ),
    ),
    "error_drops_rows": Mutant(
        "a query that fails does not show the rows that came before",
        "wrong_prefix",
        (
            (
                "src/app/output.rs",
                "pub(super) fn write_json_stream_threaded<W: Write>(\n    mut writer: W,\n    stream: execution::types::ExecutionStream,\n    array: bool,\n    query: &str,\n    threads: usize,\n) -> AppResult<()> {\n",
                "struct Held<W: Write>(W, Vec<u8>);\n"
                "impl<W: Write> Write for Held<W> {\n"
                "    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {\n"
                '        if !crate::mutant("error_drops_rows") {\n            return self.0.write(data);\n        }\n'
                "        self.1.extend_from_slice(data);\n        Ok(data.len())\n    }\n"
                "    fn flush(&mut self) -> std::io::Result<()> {\n"
                "        self.0.write_all(&std::mem::take(&mut self.1))?;\n        self.0.flush()\n    }\n}\n"
                "pub(super) fn write_json_stream_threaded<W: Write>(\n    writer: W,\n    stream: execution::types::ExecutionStream,\n    array: bool,\n    query: &str,\n    threads: usize,\n) -> AppResult<()> {\n"
                "    let mut writer = Held(writer, Vec::new());\n",
            ),
        ),
    ),
    "one_write_is_enough": Mutant(
        "a write is not repeated for the bytes that are left, nor after an interruption",
        "unexpected_error",
        (
            (
                FILES,
                "    file.write_all_at(buf, offset)\n",
                '    if crate::mutant("one_write_is_enough") {\n        return file.write_at(buf, offset).map(|_| ());\n    }\n'
                "    file.write_all_at(buf, offset)\n",
            ),
        ),
    ),
    "checksum_is_not_looked_at": Mutant(
        "a block of a temporary file is decoded, whatever its checksum says",
        "hidden_error",
        (
            (
                FILES,
                "        if frame_checksum(&header[..8], payload) != checksum {\n",
                '        if frame_checksum(&header[..8], payload) != checksum && !crate::mutant("checksum_is_not_looked_at") {\n',
            ),
        ),
        ("--every-event",),
    ),
    # Something of the query is left behind.
    "charge_leaks": Mutant(
        "a reservation gives back what it uses, and not what it took ahead for the next rows",
        "left_charge",
        (
            (
                MEMORY,
                "        self.tracker.release(self.reserved);\n",
                '        self.tracker.release(if crate::mutant("charge_leaks") { self.bytes } else { self.reserved });\n',
            ),
        ),
    ),
    "refusal_keeps_the_charge": Mutant(
        "a refused charge is counted all the same",
        "left_charge",
        (
            (
                MEMORY,
                "                charge.end(cur, false);\n",
                '                charge.end(cur, false);\n                if crate::mutant("refusal_keeps_the_charge") {\n'
                "                    state.used.fetch_add(bytes, Ordering::SeqCst);\n                }\n",
            ),
        ),
    ),
    "charge_released_twice": Mutant(
        "a reservation that takes over another leaves that one its charge, which goes back twice",
        "released_too_much",
        (
            (
                MEMORY,
                "        self.reserved = self.reserved.saturating_add(std::mem::take(&mut other.reserved));\n",
                "        self.reserved = self.reserved.saturating_add(other.reserved);\n"
                '        if !crate::mutant("charge_released_twice") {\n            other.reserved = 0;\n        }\n',
            ),
        ),
    ),
    "failed_file_stays_open": Mutant(
        "a file that cannot be written is never closed",
        "left_file",
        (
            (
                FILES,
                "            self.file.write_all_at(payload_at, payload, Part::Payload, self.place)?;\n",
                "            let done = self.file.write_all_at(payload_at, payload, Part::Payload, self.place);\n"
                '            if done.is_err() && crate::mutant("failed_file_stays_open") {\n'
                "                std::mem::forget(Arc::clone(&self.file));\n            }\n            done?;\n",
            ),
        ),
    ),
    "workers_outlive_the_query": Mutant(
        "nobody waits for the workers of a scan, and the last thing they do takes a while",
        "left_thread",
        (
            (
                FEED,
                "        for worker in self.workers.drain(..) {\n            let _ = worker.join();\n        }\n        self.end_framer();\n",
                "        for worker in self.workers.drain(..) {\n"
                '            if !crate::mutant("workers_outlive_the_query") {\n                let _ = worker.join();\n            }\n        }\n'
                "        self.end_framer();\n",
            ),
            (
                PROGRESS,
                "    fn drop(&mut self) {\n        let mut slots = self.exchange.lock();\n        slots.workers -= 1;\n",
                "    fn drop(&mut self) {\n"
                '        if crate::mutant("workers_outlive_the_query") {\n            std::thread::sleep(std::time::Duration::from_millis(200));\n        }\n'
                "        let mut slots = self.exchange.lock();\n        slots.workers -= 1;\n",
            ),
        ),
        ("--shrink-attempts", "12"),
    ),
    "due_batch_waits": Mutant(
        "the batch that the reader waits for waits for memory, which only that reader gives back",
        "timeout",
        (
            (
                PROGRESS,
                "            Turn::Next if budget >= MIN_HASH_SPILL_BUDGET => Refused::PassUncharged,\n",
                '            Turn::Next if crate::mutant("due_batch_waits") => Refused::Wait,\n'
                "            Turn::Next if budget >= MIN_HASH_SPILL_BUDGET => Refused::PassUncharged,\n",
            ),
        ),
        ("--timeout", "5", "--shrink-attempts", "8"),
    ),
    # A refusal does not lead where it has to.
    "refused_group_goes_in": Mutant(
        "a group for which there is no room is kept all the same",
        "refusal_ignored",
        (
            (
                GROUPS,
                "                    let charge = estimate_group(bytes.len(), &self.accumulators[first..], exact.as_deref());\n                    if let Err(error) = self.reservation.add_buffered(charge) {\n",
                "                    let charge = estimate_group(bytes.len(), &self.accumulators[first..], exact.as_deref());\n"
                "                    let done = self.reservation.add_buffered(charge);\n"
                '                    if let Err(error) = if crate::mutant("refused_group_goes_in") { Ok(()) } else { done } {\n',
            ),
        ),
        ("--every-event",),
    ),
    "refused_partition_is_done": Mutant(
        "COUNT(DISTINCT) stops at the value of a partition for which there is no room",
        "refusal_ignored",
        (
            (
                UNGROUPED,
                "            if mem.is_enabled() && mem.add(KEY_OVERHEAD.saturating_add(key.len())).is_err() {\n                return Ok(None);\n            }\n",
                "            if mem.is_enabled() && mem.add(KEY_OVERHEAD.saturating_add(key.len())).is_err() {\n"
                '                return Ok(if crate::mutant("refused_partition_is_done") { Some(seen.len() as u64) } else { None });\n            }\n',
            ),
        ),
        ("--every-event",),
    ),
    # A boundary is one off.
    "budget_is_one_less": Mutant(
        "a query that needs exactly its budget is refused",
        "boundary_lost:peak",
        (
            (
                MEMORY,
                "            if next > state.limit || charge.is_refused() {\n",
                '            if next > state.limit || charge.is_refused() || next == state.limit && crate::mutant("budget_is_one_less") {\n',
            ),
        ),
    ),
    "budget_is_one_more": Mutant(
        "a query gets one byte more than its budget",
        "boundary_lost:refusal",
        (
            (
                MEMORY,
                "        let charge = self.probe.charge(state.limit, cur, held, bytes);\n",
                "        let charge = self.probe.charge(state.limit, cur, held, bytes);\n"
                '        let bytes = if crate::mutant("budget_is_one_more") && cur.saturating_add(bytes) == state.limit + 1 { bytes - 1 } else { bytes };\n',
            ),
        ),
    ),
    "spills_above_128_kib": Mutant(
        "a budget of exactly 128 KiB is taken for one that is too small to spill",
        "boundary_lost:spills",
        (
            (
                SPILL,
                "    spill_hook.is_some() || memory.limit().is_some_and(|limit| limit >= MIN_HASH_SPILL_BUDGET)\n",
                '    let least = MIN_HASH_SPILL_BUDGET + usize::from(crate::mutant("spills_above_128_kib"));\n'
                "    spill_hook.is_some() || memory.limit().is_some_and(|limit| limit >= least)\n",
            ),
        ),
    ),
    "merge_reads_one_run_less": Mutant(
        "a merge that may read as many runs as there are takes a pass more",
        "boundary_lost:passes",
        (
            (
                SORT,
                "        while self.runs.len() > fan_in {\n",
                '        while self.runs.len() > fan_in || self.runs.len() == fan_in && fan_in > 2 && crate::mutant("merge_reads_one_run_less") {\n',
            ),
        ),
    ),
    "chunks_above_2_mib": Mutant(
        "a budget of exactly 2 MiB is taken for one that is too small for chunks",
        "boundary_lost:source",
        (
            (
                "src/execution/pipeline/planner.rs",
                "    let chunked_budget_ok = memory.limit().is_none_or(|b| b >= MIN_CHUNKED_STREAM_BUDGET);\n",
                '    let least = MIN_CHUNKED_STREAM_BUDGET + usize::from(crate::mutant("chunks_above_2_mib"));\n'
                "    let chunked_budget_ok = memory.limit().is_none_or(|b| b >= least);\n",
            ),
        ),
    ),
    "worker_needs_a_byte_more": Mutant(
        "a budget that is exactly enough for its workers gives one fewer",
        "boundary_lost:workers",
        (
            (
                MEMORY,
                "        Some(budget) => (budget / per_worker_bytes.max(1)).clamp(1, requested),\n",
                '        Some(budget) => (budget.saturating_sub(usize::from(crate::mutant("worker_needs_a_byte_more"))) / per_worker_bytes.max(1)).clamp(1, requested),\n',
            ),
        ),
    ),
}


def mutated(path: str, text: str) -> str:
    """The text of a file of the copy, with every defect that belongs into it."""
    changes = ((name, change) for name, mutant in MUTANTS.items() for change in mutant.changes)
    return fuzz_mutants.mutated(changes, VARIABLE, path, text)


def build(root: Path) -> Dict[str, Path]:
    """A runner for each defect, and `none`, which has none."""
    return fuzz_mutants.build(root, "fault_boundary_mutants", VARIABLE, MUTANTS, "fault_probe", mutated)


def fuzzer(runner: Path, *arguments: str) -> subprocess.CompletedProcess:
    command = [sys.executable, FUZZER, "--runner", str(runner), *arguments]
    return subprocess.run(command, capture_output=True, text=True)


def check(name: str, runners: Dict[str, Path], out: Path, args) -> Tuple[bool, str]:
    """Runs the fuzzer. Whether it ends as it has to for this defect, and a line that says how."""
    mutant = MUTANTS.get(name)
    began = time.monotonic()
    shared = ["--seed", str(args.seed), "--out", str(out), "--jobs", "3", "--shrink"]
    done = fuzzer(runners[name], *shared, "--shrink-attempts", "60", *(mutant.arguments if mutant else ()))
    summary = out / "summary.json"
    if done.returncode not in (0, 1) or not summary.is_file():
        return False, f"the fuzzer ended with {done.returncode}: {done.stderr.strip()[-300:]}"
    held = json.loads(summary.read_text(encoding="utf-8"))
    classes = held["failure_classes"]
    seen = ", ".join(f"{kind}={count}" for kind, count in sorted(classes.items())) or "no failure"
    if mutant is None:
        return done.returncode == 0, f"{seen}, {time.monotonic() - began:.1f}s"
    seen = f"{len(held['failed'])} of {held['cases']} cases, {seen}"
    is_found = done.returncode == 1 and mutant.finds in classes
    small = sorted(out.glob("case-*.min.json"))
    timeout = mutant.arguments[:2] if "--timeout" in mutant.arguments else ()
    kept = again = again_clean = 0
    for path in small:
        case = json.loads(path.read_text(encoding="utf-8"))
        kinds = {failure["kind"] for failure in case["failures"]}
        # What else goes wrong after the defect depends on the order of the workers, if there are some.
        is_a_race = case["case"]["boundary"] in PARALLEL
        kept += case["reduction"]["same_failure"] or is_a_race and mutant.finds in kinds
        told = fuzzer(runners[name], "--replay", str(path), *timeout).stdout
        again += "fails as recorded" in told or is_a_race and f": {mutant.finds}" in told
        again_clean += fuzzer(runners["none"], "--replay", str(path)).returncode == 0
    seen += f"; {len(small)} smaller cases, {again} fail again, {again_clean} pass without the defect"
    is_kept = bool(small) and kept == len(small) == again == again_clean
    return is_found and is_kept, f"{seen}, {time.monotonic() - began:.1f}s"


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--runner", type=Path, help="the runner of the real source, which has to pass too")
    parser.add_argument("--root", type=Path, default=ROOT / "target/fault-mutants")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--only", help="names of defects, with commas between them")
    parser.add_argument("--build-only", action="store_true", help="make the runners and do not run them")
    args = parser.parse_args(argv)
    names = args.only.split(",") if args.only else list(MUTANTS)
    unknown = [name for name in names if name not in MUTANTS]
    if unknown:
        parser.error(f"no such defect: {', '.join(unknown)} (there are {', '.join(MUTANTS)})")
    root = args.root.resolve()
    try:
        runners = build(root)
    except (Changed, OSError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    if args.build_only:
        print(root / "bin")
        return 0
    checked = ["none", *names]
    if args.runner:
        runners["runner"] = args.runner
        checked.insert(0, "runner")
    # Three at a time, each with three processes at a time.
    with ThreadPoolExecutor(3) as pool:
        found = list(pool.map(lambda name: check(name, runners, root / "out" / name, args), checked))
    for name, (as_wanted, seen) in zip(checked, found):
        good, bad = ("found", "MISSED") if name in MUTANTS else ("passes", "FAILS")
        print(f"{good if as_wanted else bad:6} {name}: {seen}")
    missed = sum(not as_wanted for as_wanted, _ in found)
    print(f"{len(names)} defects, {missed} not as wanted (seed {args.seed})")
    return int(missed > 0)


if __name__ == "__main__":
    sys.exit(main())
