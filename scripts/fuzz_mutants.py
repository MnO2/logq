"""A copy of logq with defects in it, one of which a variable of the environment turns on.

The fuzzers use this to check that they find what they are made to find. The copy has the files as they
are now, is built once with all defects, and lies under target/. The program itself has none of this.
Requires Python 3.9+ and cargo.
"""

import shutil
import subprocess
from pathlib import Path
from typing import Callable, Dict, Iterable, Tuple

ROOT = Path(__file__).resolve().parent.parent
COPIED = ("Cargo.toml", "Cargo.lock", ".cargo", "src", "examples", "benches")

Change = Tuple[str, str, str]  # file, text, text with the defect


class Changed(ValueError):
    """The source does not have the text that a defect replaces."""


def mutated(changes: Iterable[Tuple[str, Change]], variable: str, path: str, text: str) -> str:
    """The text of a file of the copy, with every defect (its name and a change) that belongs into it."""
    for name, (file, right, broken) in changes:
        if file == path:
            if text.count(right) != 1:
                raise Changed(f"{name}: {path} has its text {text.count(right)} times")
            text = text.replace(right, broken)
    if path == "src/lib.rs":
        text += (
            "\npub(crate) fn mutant(name: &str) -> bool {\n"
            f'    std::env::var("{variable}").is_ok_and(|held| held == name)\n}}\n'
        )
    return text


def copy_source(source: Path, copy: Path, change: Callable[[str, str], str]) -> None:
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
                held = change(relative.as_posix(), held.decode()).encode()
            to = copy / relative
            if not to.is_file() or to.read_bytes() != held:
                to.parent.mkdir(parents=True, exist_ok=True)
                to.write_bytes(held)
    for path in copy.rglob("*"):
        if path.is_file() and path.relative_to(copy) not in wanted:
            path.unlink()


def build(
    root: Path,
    tool: str,
    variable: str,
    names: Iterable[str],
    example: str,
    change: Callable[[str, str], str],
) -> Dict[str, Path]:
    """A runner for each defect in bin/NAME, and `none`, which has none."""
    mark = root / f"made-by-{tool}"
    if root.exists() and any(root.iterdir()) and not mark.exists():
        raise Changed(f"{root} is not a directory of this program")
    root.mkdir(parents=True, exist_ok=True)
    mark.touch()
    copy_source(ROOT, root / "source", change)
    command = ["cargo", "build", "--locked", "--all-features", "--example", example, "--quiet"]
    done = subprocess.run([*command, "--target-dir", str(root / "target")], cwd=root / "source")
    if done.returncode:
        raise Changed("the copy does not build")
    shutil.rmtree(root / "bin", ignore_errors=True)
    (root / "bin").mkdir()
    runners = {}
    for name in ("none", *names):
        runners[name] = root / "bin" / name
        binary = root / "target/debug/examples" / example
        runners[name].write_text(f"#!/bin/sh\n{variable}={name} exec '{binary}' \"$@\"\n")
        runners[name].chmod(0o755)
    return runners
