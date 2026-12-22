"""What the fuzzers share: strict NDJSON, lists of names as arguments, and the files that a run leaves.

Used by metamorphic_fuzz.py and optimizer_error_fuzz.py. Requires Python 3.9+.
"""

import argparse
import json
import re
from pathlib import Path
from typing import Callable, List, Optional, Sequence, Tuple

MAX_SAVED = 200  # failing cases that one run writes


def text_of(data: Optional[bytes]) -> str:
    return (data or b"").decode("utf-8", errors="backslashreplace")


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


def typed(row) -> List[tuple]:
    """1, 1.0 and true are equal in Python, but not here. Neither is another order of fields."""
    return [(name, type(held).__name__, repr(held)) for name, held in row.items()]


def choices(allowed: Sequence[str]) -> Callable[[str], List[str]]:
    """For argparse: a list of names with commas between them, each of `allowed` and none twice."""

    def parse(text):
        names = [name.strip() for name in text.split(",")]
        unknown = [name for name in names if name not in allowed]
        if unknown or len(set(names)) != len(names):
            raise argparse.ArgumentTypeError(f"{text!r} is not a list of {', '.join(allowed)}")
        return names

    return parse


def earlier_files(directory: Path, formats: Tuple[str, ...]) -> List[Path]:
    """What an earlier run left in `directory`. A file of another origin with such a name is an error."""
    found = []
    for path in sorted(directory.iterdir()):
        if re.fullmatch(r"(case-\d+|first)(\.min)?\.json|(known|summary)\.json", path.name):
            held = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(held, dict) or held.get("format") not in formats:
                raise ValueError(f"{path} is not a file of this program")
            found.append(path)
    return found


class Output:
    """The files of a run. They replace those of an earlier one."""

    def __init__(self, directory: Optional[Path], formats: Tuple[str, ...]):
        self.directory = directory
        self.saved = 0
        if directory:
            for path in earlier_files(directory, formats):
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
