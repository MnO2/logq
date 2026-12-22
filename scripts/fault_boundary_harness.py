"""Probe spill creation at row and byte boundaries. Unix, Python 3.9+, no global changes."""

import argparse
from collections import Counter
import errno
import os
from pathlib import Path
import random
import subprocess
import sys
import tempfile

SQL = {
    "sort": "select id from a order by id desc",
    "group": "select id,count(*) as n from a group by id",
    "distinct": "select distinct id from a",
    "join": "select a.id as x from a join b on a.id=b.id",
    "setop": "select id from a except select id from b",
}
MIN_HASH = 128 * 1024


def forced(op, n, threshold):
    return n >= threshold if op == "sort" else n > threshold


def lines(ids, name="id"):
    return b"".join(f'{{"{name}":{i}}}\n'.encode() for i in ids)


def answer(op, ids):
    # Unique integers. B replaces the first key with one absent from A.
    if op == "sort":
        return lines(sorted(ids, reverse=True))
    if op == "group":
        return b"".join(f'{{"id":{i},"n":1}}\n'.encode() for i in ids)
    if op == "join":
        return lines(ids[1:], "x")
    if op == "setop":
        return lines(ids[:1])
    return lines(ids)


# Set the cap in a fresh interpreter only. exec keeps the same PID for timeout handling.
CAP = """
import os, resource, signal, sys
signal.signal(signal.SIGXFSZ, signal.SIG_IGN)
resource.setrlimit(resource.RLIMIT_FSIZE, (8, 8))
os.execv(sys.argv[1], sys.argv[1:])
"""


def execute(cmd, env):
    try:
        p = subprocess.run(cmd, env=env, input=b"", capture_output=True, timeout=15)
        return p.returncode, p.stdout, p.stderr
    except subprocess.TimeoutExpired as e:
        return -1, e.stdout or b"", b"timeout"


def matches(result, kind, expected):
    status, out, err = result
    if kind == "ok":
        return result == (0, expected, b"")
    if status != 1 or b"panicked" in err:
        return False
    if kind in ("create", "write"):
        code = errno.ENOTDIR if kind == "create" else errno.EFBIG
        prefixes = (b"error: temporary spill file: ",)
        if kind == "write":
            prefixes += (b"error: temporary sort file: ",)
        first = err.partition(b"\n")[0]
        return (
            not out
            and first.startswith(prefixes)
            and first.endswith(f"(os error {code})".encode())
        )
    if err.strip() not in (
        b"error: query exceeded memory budget (--max-memory)",
        b"query exceeded memory budget (--max-memory)",
    ):
        return False
    if kind == "prefix":
        return (
            0 < len(out) < len(expected)
            and out.endswith(b"\n")
            and expected.startswith(out)
        )
    return kind == "budget" and not out


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("binary", type=Path)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--rounds", type=int, default=3)
    p.add_argument("--operator", choices=SQL)
    args = p.parse_args()
    binary = args.binary.resolve()
    if (
        os.name != "posix"
        or not binary.is_file()
        or not os.access(binary, os.X_OK)
        or args.rounds < 1
    ):
        p.error("requires Unix, an executable binary and positive --rounds")
    counts = Counter()
    failed = 0
    env = {k: v for k, v in os.environ.items() if not k.startswith("LOGQ_")}
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp).resolve()
        a, b = root / "a.jsonl", root / "b.jsonl"
        scratch, blocked = root / "scratch", root / "not-a-directory"
        scratch.mkdir()
        blocked.touch()

        def probe(op, ids, budget, threshold, index):
            nonlocal failed
            a.write_bytes(lines(ids))
            b.write_bytes(lines(ids[1:] + [max(ids) + 1]))
            expected = answer(op, ids)
            cmd = [
                binary,
                "query",
                "--threads",
                "1",
                "--max-memory",
                str(budget),
                "--output",
                "ndjson",
                "--table",
                f"a:jsonl={a}",
                "--table",
                f"b:jsonl={b}",
                SQL[op],
            ]
            config = env.copy()
            normal = "ok"
            if threshold is not None:
                hook = (
                    "LOGQ_SORT_RUN_ROWS"
                    if op == "sort"
                    else f"LOGQ_SPILL_{op.upper()}_ROWS"
                )
                config[hook] = str(threshold)
                fault = "create" if forced(op, len(ids), threshold) else "ok"
            elif budget < MIN_HASH and op != "sort":
                normal = fault = "prefix" if op == "distinct" else "budget"
            else:
                fault = "create"
            baseline = None
            for phase, path, kind in [
                ("before", scratch, normal),
                ("blocked", blocked, fault),
                ("capped", scratch, "write" if fault == "create" else normal),
                ("after", scratch, normal),
            ]:
                argv = (
                    [sys.executable, "-I", "-S", "-c", CAP, *cmd]
                    if phase == "capped"
                    else cmd
                )
                result = execute(argv, dict(config, TMPDIR=str(path)))
                counts[kind] += 1
                if phase == "before":
                    baseline = result
                if (
                    not matches(result, kind, expected)
                    or (kind == normal and result != baseline)
                    or any(scratch.iterdir())
                ):
                    failed += 1
                    if failed <= 5:
                        code, out, err = result
                        print(
                            f"FAIL {op} seed={args.seed} index={index} rows={len(ids)} budget={budget} threshold={threshold} {phase} want={kind} exit={code} bytes={len(out)} stdout={out[:100]!r} stderr={err[:180]!r} scratch={list(scratch.iterdir())[:3]}"
                        )

        for op in SQL:
            if args.operator and op != args.operator:
                continue
            for index in range(args.rounds):
                rng = random.Random(f"{args.seed}/{index}")
                t = rng.randint(3, 16)
                ids = rng.sample(range(100, 1000), t + 1)
                for n in (t - 1, t, t + 1):
                    probe(op, ids[:n], 2 * MIN_HASH, t, index)
            for budget in (MIN_HASH - 1, MIN_HASH, MIN_HASH + 1):
                probe(op, list(range(8000)), budget, None, "bytes")
    print(
        f"{sum(counts.values())} executions, expected={dict(counts)}, failures={failed}"
    )
    return int(bool(failed))


if __name__ == "__main__":
    raise SystemExit(main())
