#!/usr/bin/env python3
"""Break logq on purpose, in a copy, and check that optimizer_error_fuzz.py finds each defect.

  optimizer_error_mutants.py [--runner target/debug/examples/optimizer_rules] [--only NAME,...]

The copy is made in target/optimizer-mutants (or --root), with the files as they are now. It is built
once, with every defect in it, and OPTIMIZER_MUTANT chooses the one that is active. The program itself
has none of this. bin/NAME in that directory is a runner with one defect, for --runner of the fuzzer:

  optimizer_error_fuzz.py --runner target/optimizer-mutants/bin/having_ignores_aggregates --seed 42 --index 6

A defect counts as found if the run fails, if it fails as MUTANTS says and if the rule at fault, where
there is one, is the only one to be blamed. The copy without an active defect (bin/none), and --runner if it is given, have to pass. The
failing cases and smaller ones are in out/NAME. The exit code is 0 if all of this holds, 1 if not, and 2
if the source has changed so that a defect no longer fits. Requires Python 3.9+ and cargo.
"""

import argparse
import json
import shutil
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Dict, List, NamedTuple, Optional, Tuple

ROOT = Path(__file__).resolve().parent.parent
COPIED = ("Cargo.toml", "Cargo.lock", ".cargo", "src", "examples", "benches")
OPTIMIZER, PUSHDOWNS = "src/logical/optimizer.rs", "src/logical/pushdowns.rs"


class Mutant(NamedTuple):
    what: str
    finds: str  # the class of failure that has to be among those found
    rule: Optional[str]  # the only rule to blame, or None if the fault is in none
    changes: Tuple[Tuple[str, str, str], ...]  # file, text, text with the defect
    arguments: Tuple[str, ...] = ()


MUTANTS: Dict[str, Mutant] = {
    # One rule is wrong: the masks differ.
    "filters_pass_errors": Mutant(
        "a condition behind a CAST goes below the join, in front of it",
        "rule_difference",
        "filters",
        (
            (
                OPTIMIZER,
                "let all_pure = conjuncts.iter().all(is_error_free_formula);\n    let mut seen_fallible",
                'let all_pure = crate::mutant("filters_pass_errors") || crate::mutant("filters_forget_null") || conjuncts.iter().all(is_error_free_formula);\n    let mut seen_fallible',
            ),
            (
                OPTIMIZER,
                "seen_fallible |= !is_error_free_formula(&conjunct);",
                'seen_fallible |= !crate::mutant("filters_pass_errors") && !is_error_free_formula(&conjunct);',
            ),
        ),
    ),
    "filters_forget_null": Mutant(
        "`k = 1` in front of a CAST goes below the join whole, though NULL does not stop AND",
        "rule_difference",
        "filters",
        (),  # the first change of filters_pass_errors
    ),
    "filters_below_left_join": Mutant(
        "a condition on the right table goes below a LEFT JOIN",
        "rule_difference",
        "filters",
        (
            (
                OPTIMIZER,
                "let allow_right = join_type == LogicalJoinType::Inner;",
                'let allow_right = crate::mutant("filters_below_left_join") || join_type == LogicalJoinType::Inner;',
            ),
        ),
    ),
    "filters_do_nothing": Mutant(
        "the rule returns every plan as it was",
        "plan",
        None,
        (
            (
                OPTIMIZER,
                "    let Node::Filter(formula, child) = node else {\n        return node.map_children(push_filters_below_joins);",
                '    if crate::mutant("filters_do_nothing") {\n        return node;\n    }\n'
                "    let Node::Filter(formula, child) = node else {\n        return node.map_children(push_filters_below_joins);",
            ),
        ),
    ),
    "having_ignores_aggregates": Mutant(
        "HAVING goes below a SUM or a CAST that fails on the rows it takes away",
        "rule_difference",
        "having",
        (
            (
                OPTIMIZER,
                "if !aggs.iter().all(|na| is_total_aggregate(&na.aggregate)) {",
                'if !crate::mutant("having_ignores_aggregates") && !aggs.iter().all(|na| is_total_aggregate(&na.aggregate)) {',
            ),
            (
                OPTIMIZER,
                "                if !is_error_free_expr(expr) {\n                    return None;",
                '                if !crate::mutant("having_ignores_aggregates") && !is_error_free_expr(expr) {\n                    return None;',
            ),
        ),
    ),
    "having_ignores_conditions": Mutant(
        "a condition on keys goes below GROUP BY though another one can fail",
        "rule_difference",
        "having",
        (
            (
                OPTIMIZER,
                "let all_pure = conjuncts.iter().all(|c| is_error_free_having_formula(c, &int_cols));",
                'let all_pure = crate::mutant("having_ignores_conditions") || conjuncts.iter().all(|c| is_error_free_having_formula(c, &int_cols));',
            ),
        ),
    ),
    "having_panics": Mutant(
        "the rule panics on a condition that it could move",
        "panic",
        "having",
        (
            (
                OPTIMIZER,
                "let pushed_formula = rebuild_conjunction(push);",
                'assert!(!crate::mutant("having_panics"), "injected");\n                    let pushed_formula = rebuild_conjunction(push);',
            ),
        ),
    ),
    "limit_forgets_offset": Mutant(
        "the branches of a UNION ALL return LIMIT rows, not LIMIT + OFFSET",
        "rule_difference",
        "limit",
        (
            (
                OPTIMIZER,
                "Node::Offset(m, Box::new(push_bound_into_union_all(*inner, bound)))",
                'Node::Offset(m, Box::new(push_bound_into_union_all(*inner, if crate::mutant("limit_forgets_offset") { k } else { bound })))',
            ),
        ),
    ),
    "limit_passes_filters": Mutant(
        "LIMIT goes below a condition and below the DISTINCT of a UNION",
        "rule_difference",
        "limit",
        (
            (
                OPTIMIZER,
                "Node::Map(named, child) => Node::Map(named, Box::new(push_bound_into_union_all(*child, bound))),",
                "Node::Map(named, child) => Node::Map(named, Box::new(push_bound_into_union_all(*child, bound))),\n"
                '        Node::Filter(f, child) if crate::mutant("limit_passes_filters") => Node::Filter(f, Box::new(push_bound_into_union_all(*child, bound))),\n'
                '        Node::Distinct(child) if crate::mutant("limit_passes_filters") => Node::Distinct(Box::new(push_bound_into_union_all(*child, bound))),',
            ),
        ),
    ),
    "limit_hangs": Mutant(
        "the rule never returns",
        "timeout",
        "limit",
        (
            (
                OPTIMIZER,
                "fn push_bound_into_union_all(node: Node, bound: u64) -> Node {\n",
                "fn push_bound_into_union_all(node: Node, bound: u64) -> Node {\n"
                '    while crate::mutant("limit_hangs") && matches!(node, Node::Union(..)) {\n'
                "        std::thread::sleep(std::time::Duration::from_secs(1));\n    }\n",
            ),
        ),
        ("--timeout", "0.5", "--cases", "9", "--shrink-attempts", "6"),  # index 7 has a LIMIT on a UNION ALL
    ),
    # The runner does not do what its mask says.
    "mask_ignored": Mutant(
        "every rule runs under every mask",
        "plan",
        None,
        (
            (
                PUSHDOWNS,
                "            self.0[rule as usize]\n",
                '            crate::mutant("mask_ignored") || self.0[rule as usize]\n',
            ),
        ),
    ),
    "mask_ignored_and_denied": Mutant(
        "a rule runs though it is off, and the trace says that it did not",
        "plan",
        None,
        (
            (
                PUSHDOWNS,
                "                (node, Outcome::Off)\n",
                '                (if crate::mutant("mask_ignored_and_denied") { rule.rewrite(node) } else { node }, Outcome::Off)\n',
            ),
        ),
    ),
    # What every mask shares is wrong: the runs agree with each other, and only the answer tells.
    "and_starts_at_its_right": Mutant(
        "AND tests its second condition first, so that another error is the first one",
        "common_error",
        None,
        (
            (
                "src/logical/types.rs",
                "Box::new(execution::Formula::And(l.physical(), r.physical()))",
                'Box::new(if crate::mutant("and_starts_at_its_right") { execution::Formula::And(r.physical(), l.physical()) } else { execution::Formula::And(l.physical(), r.physical()) })',
            ),
        ),
    ),
    "limit_reads_on": Mutant(
        "LIMIT reads its input to the end, and shows an error behind the last row that it needs",
        "common_error",
        None,
        (
            (
                "src/execution/stream/scan.rs",
                "        if self.curr >= self.row_count {\n            return Ok(None);",
                "        if self.curr >= self.row_count {\n"
                '            while crate::mutant("limit_reads_on") && self.source.next()?.is_some() {}\n            return Ok(None);',
            ),
            (
                "src/execution/batch_limit.rs",
                "        if self.remaining == 0 {\n            return Ok(None);\n        }\n\n        match self.child.next_batch()? {\n            Some(mut batch) => {\n                let active",
                '        if self.remaining == 0 {\n            while crate::mutant("limit_reads_on") && self.child.next_batch()?.is_some() {}\n'
                "            return Ok(None);\n        }\n\n        match self.child.next_batch()? {\n            Some(mut batch) => {\n                let active",
            ),
        ),
    ),
    "marks_the_first_cast": Mutant(
        "of two CASTs the first in the text is marked, whichever failed",
        "common_error",
        None,
        (
            (
                "src/app/diagnostics.rs",
                "    let offset = position.offset_in(query).unwrap_or(0);\n",
                "    let offset = position.offset_in(query).unwrap_or(0);\n"
                '    let offset = if crate::mutant("marks_the_first_cast") && query[offset..].starts_with("cast(") {\n'
                '        query.find("cast(").unwrap()\n    } else {\n        offset\n    };\n',
            ),
        ),
    ),
    "error_drops_rows": Mutant(
        "a query that fails does not show the rows that came before",
        "common_error",
        None,
        (
            (
                "src/app/mod.rs",
                "            let writer = std::io::BufWriter::new(stdout.lock());\n            write_json_stream_threaded(\n                writer,\n",
                "            let writer = std::io::BufWriter::new(stdout.lock());\n"
                "            struct Held<W: std::io::Write>(W, Vec<u8>);\n"
                "            impl<W: std::io::Write> std::io::Write for Held<W> {\n"
                "                fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {\n"
                '                    if !crate::mutant("error_drops_rows") {\n                        return self.0.write(data);\n                    }\n'
                "                    self.1.extend_from_slice(data);\n                    Ok(data.len())\n                }\n"
                "                fn flush(&mut self) -> std::io::Result<()> {\n"
                "                    self.0.write_all(&std::mem::take(&mut self.1))?;\n                    self.0.flush()\n                }\n            }\n"
                "            let writer = Held(writer, Vec::new());\n"
                "            write_json_stream_threaded(\n                writer,\n",
            ),
        ),
    ),
}


class Changed(ValueError):
    """The source does not have the text that a defect replaces."""


def mutated(path: str, text: str) -> str:
    """The text of a file of the copy, with every defect that belongs into it."""
    for name, mutant in MUTANTS.items():
        for file, right, broken in mutant.changes:
            if file == path:
                if text.count(right) != 1:
                    raise Changed(f"{name}: {path} has its text {text.count(right)} times")
                text = text.replace(right, broken)
    if path == "src/lib.rs":
        text += (
            "\npub(crate) fn mutant(name: &str) -> bool {\n"
            '    std::env::var("OPTIMIZER_MUTANT").is_ok_and(|held| held == name)\n}\n'
        )
    return text


def copy_source(source: Path, copy: Path) -> None:
    """Writes only what has changed, so that cargo builds only that."""
    wanted = set()
    for name in COPIED:
        for path in sorted((source / name).rglob("*")) if (source / name).is_dir() else [source / name]:
            if not path.is_file():
                continue
            relative = path.relative_to(source)
            wanted.add(relative)
            held = path.read_bytes()
            if relative.suffix == ".rs":
                held = mutated(relative.as_posix(), held.decode()).encode()
            to = copy / relative
            if not to.is_file() or to.read_bytes() != held:
                to.parent.mkdir(parents=True, exist_ok=True)
                to.write_bytes(held)
    for path in copy.rglob("*"):
        if path.is_file() and path.relative_to(copy) not in wanted:
            path.unlink()


def build(root: Path) -> Dict[str, Path]:
    """A runner for each defect, and `none`, which has none."""
    mark = root / "made-by-optimizer_error_mutants"
    if root.exists() and any(root.iterdir()) and not mark.exists():
        raise Changed(f"{root} is not a directory of this program")
    root.mkdir(parents=True, exist_ok=True)
    mark.touch()
    copy_source(ROOT, root / "source")
    command = ["cargo", "build", "--locked", "--all-features", "--example", "optimizer_rules", "--quiet"]
    done = subprocess.run([*command, "--target-dir", str(root / "target")], cwd=root / "source")
    if done.returncode:
        raise Changed("the copy does not build")
    shutil.rmtree(root / "bin", ignore_errors=True)
    (root / "bin").mkdir()
    runners = {}
    for name in ("none", *MUTANTS):
        runners[name] = root / "bin" / name
        binary = root / "target/debug/examples/optimizer_rules"
        runners[name].write_text(f"#!/bin/sh\nOPTIMIZER_MUTANT={name} exec '{binary}' \"$@\"\n")
        runners[name].chmod(0o755)
    return runners


def check(name: str, runner: Path, out: Path, seed: int) -> Tuple[bool, str]:
    """Runs the fuzzer. Whether it ends as it has to for this defect, and a line that says how."""
    mutant = MUTANTS.get(name)
    began = time.monotonic()
    command = [sys.executable, str(ROOT / "scripts/optimizer_error_fuzz.py"), "--runner", str(runner)]
    command += ["--seed", str(seed), "--out", str(out), "--shrink", *(mutant.arguments if mutant else ())]
    done = subprocess.run(command, capture_output=True, text=True)
    summary = out / "summary.json"
    if done.returncode not in (0, 1) or not summary.is_file():
        return False, f"the fuzzer ended with {done.returncode}: {done.stderr.strip()[-300:]}"
    held = json.loads(summary.read_text(encoding="utf-8"))
    classes, blamed = held["failure_classes"], held["blamed"]
    seen = f"{len(held['failed'])} of {held['cases']} cases, " if mutant else ""
    seen += ", ".join(f"{kind}={count}" for kind, count in sorted(classes.items())) or "no failure"
    seen += f", blames {'/'.join(blamed)}" if blamed else ""
    seen += f", {time.monotonic() - began:.1f}s"
    if mutant is None:
        return done.returncode == 0, seen
    right_rule = mutant.rule is None or list(blamed) == [mutant.rule]
    return done.returncode == 1 and mutant.finds in classes and right_rule, seen


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--runner", type=Path, help="the runner of the real source, which has to pass too")
    parser.add_argument("--root", type=Path, default=ROOT / "target/optimizer-mutants")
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
    checked = {"none": runners["none"], **{name: runners[name] for name in names}}
    if args.runner:
        checked = {"runner": args.runner, **checked}
    # Three at a time, each with the four runs at a time of the fuzzer.
    with ThreadPoolExecutor(3) as pool:
        found = list(
            pool.map(lambda held: check(held[0], held[1], root / "out" / held[0], args.seed), checked.items())
        )
    for name, (as_wanted, seen) in zip(checked, found):
        good, bad = ("found", "MISSED") if name in MUTANTS else ("passes", "FAILS")
        print(f"{good if as_wanted else bad:6} {name}: {seen}")
    missed = sum(not as_wanted for as_wanted, _ in found)
    print(f"{len(names)} defects, {missed} not as wanted (seed {args.seed})")
    return int(missed > 0)


if __name__ == "__main__":
    sys.exit(main())
