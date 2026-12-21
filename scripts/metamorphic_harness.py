"""Independent black-box binding contracts. Python 3.9+, no DuckDB required."""

import argparse
import json
import os
import random
import subprocess
import tempfile
from collections import Counter
from pathlib import Path

FAMILIES = ("permute", "duplicate", "qualified", "explicit", "rename", "path", "keys")


def cases(seed, rounds):
    for index in range(rounds):
        rng = random.Random(f"{seed}/{index}")
        ids = sorted(rng.sample(range(-50, 51), rng.randint(2, 7)))
        groups = [(i, i + rng.randint(1, 9), rng.randint(1, 4)) for i in ids]
        rows = [{"id": i, "o": {"p": p}} for i, p, n in groups for _ in range(n)]
        rng.shuffle(rows)
        data = "".join(json.dumps(row) + "\n" for row in rows).encode()

        def query(fields, keys, source="it", explicit=False):
            items = ", ".join(f"{expr} as {name}" for name, expr in fields)
            sql = f"select {items} from {source} group by {keys} order by a"
            expected = []
            for i, p, n in groups:
                values = dict(a=i, z=i, p=i, b=p, n=n, r=(p if explicit else i) + 1)
                expected.append({k: values[k] for k, _ in fields})
            return sql, expected

        for family in FAMILIES:
            if family in ("permute", "explicit"):
                explicit = family == "explicit"
                keys = "id, o.p" + (" as p" if explicit else "")
                fields = [("p", "id"), ("a", "id"), ("r", "p+1")]
                base = query(fields, keys, explicit=explicit)
                variant = query(fields[1:] + fields[:1], keys, explicit=explicit)
            elif family in ("duplicate", "qualified"):
                keys = "id" if family == "duplicate" else "it.id"
                fields = [("a", "id"), ("r", "a+1")]
                base = query(fields, keys)
                variant = query([("z", "id")] + fields, keys)
            else:

                def grouped(prefix="", source="it", reverse=False):
                    x, y = prefix + "id", prefix + "o.p"
                    keys = (y, x) if reverse else (x, y)
                    return query(
                        [("a", x), ("b", y), ("n", "count(*)")], ", ".join(keys), source
                    )

                if family == "rename":
                    base, variant = grouped("t.", "it as t"), grouped("u.", "it as u")
                elif family == "path":
                    base, variant = grouped(), grouped("it.")
                else:
                    base, variant = grouped(), grouped(reverse=True)
            yield index, family, data, base, variant


def check(stdout, expected):
    def unique(pairs):
        if len(dict(pairs)) != len(pairs):
            raise ValueError("duplicate field")
        return dict(pairs)

    actual = [
        json.loads(line, object_pairs_hook=unique) for line in stdout.splitlines()
    ]
    # Canonical whitespace only. Preserve object order and distinguish 1, 1.0 and true.
    if json.dumps(actual) != json.dumps(expected):
        raise ValueError(f"expected={expected} got={actual}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--family", choices=FAMILIES)
    args = parser.parse_args()
    if (
        args.rounds < 1
        or not args.binary.is_file()
        or not os.access(args.binary, os.X_OK)
    ):
        parser.error("provide an executable and positive --rounds")
    total, failed = Counter(), Counter()
    env = os.environ.copy()
    env.pop("LOGQ_STDIN_ROW_READER", None)
    with tempfile.TemporaryDirectory() as root:
        path = Path(root) / "input.jsonl"
        for index, family, data, base, variant in cases(args.seed, args.rounds):
            if args.family and family != args.family:
                continue
            path.write_bytes(data)
            for mode in ("file", "row"):
                source = path if mode == "file" else "stdin"
                cmd = [
                    str(args.binary.resolve()),
                    "query",
                    "--output",
                    "ndjson",
                    "--threads",
                    "1",
                    "--table",
                    f"it:jsonl={source}",
                ]
                for side, (sql, expected) in zip(("base", "variant"), (base, variant)):
                    total[family] += 1
                    try:
                        proc = subprocess.run(
                            cmd + [sql],
                            capture_output=True,
                            timeout=10,
                            env=env
                            if mode == "file"
                            else dict(env, LOGQ_STDIN_ROW_READER="1"),
                            input=data if mode == "row" else b"",
                        )
                        if proc.returncode or b"panicked" in proc.stderr:
                            raise ValueError(
                                f"exit={proc.returncode} stderr={proc.stderr[:400]!r}"
                            )
                        check(proc.stdout, expected)
                    except (ValueError, subprocess.TimeoutExpired) as exc:
                        failed[family] += 1
                        if failed[family] == 1:
                            print(
                                f"FAIL {family} seed={args.seed} index={index} {mode} {side}\n"
                                f"{base[0]}\n{variant[0]}\n{data.decode()}{exc}"
                            )
    for family, count in total.items():
        print(f"{family}: {count - failed[family]}/{count} passed")
    print(f"{sum(failed.values())} failures / {sum(total.values())} executions")
    return int(bool(failed))


if __name__ == "__main__":
    raise SystemExit(main())
