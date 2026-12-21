"""Black-box logq contracts. Python 3.9+. Run with the path of a freshly built logq."""
import argparse
import itertools
import json
import subprocess
import tempfile
from collections import Counter
from pathlib import Path


def cases():
    rows = b'{"id":1,"o":{"p":2}}\n{"id":2,"o":{"p":1}}\n'
    # Expected values come from the fixture and clause priorities, never another pipeline.
    for label, alias, keys, result in [
        ("implied", "p", "id,o.p", [2, 3]),
        ("missing", "z", "id", [2, 3]),
        ("qualified", "z", "it.id", [2, 3]),
        ("explicit", "p", "id,o.p as p", [3, 2]),
    ]:
        for order in itertools.permutations(["a", alias, "r"]):
            fields = {"a": "id", alias: "id", "r": alias + "+1"}
            items = ", ".join(fields[k] + " as " + k for k in order)
            sql = f"select {items} from it group by {keys} order by a"
            expected = [{"a": i, alias: i, "r": result[i-1]} for i in (1, 2)]
            yield label, rows, sql, expected, order, None
    yield "invalid", rows, "select id, z+1 as r from it group by id", [], (), "Group By statement mismatch"
    yield "join", rows, ("select it.id as l, b.id as r from it left join b "
                         "on it.id=b.id order by it.id"), [{"l": 1, "r": 1}, {"l": 2, "r": None}], ("l", "r"), None
    bad = rows + b'broken\n{"id":4}\n'
    prefix = [{"id": 1}, {"id": 2}]
    yield "prefix", bad, "select id from it", prefix, ("id",), ":3: invalid JSON input"
    yield "limit", bad, "select id from it limit 2", prefix, ("id",), None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    args = parser.parse_args()
    total, errors = Counter(), Counter()
    with tempfile.TemporaryDirectory() as root:
        left, right = Path(root)/"a.jsonl", Path(root)/"b.jsonl"
        right.write_bytes(b'{"id":1}\n')
        for label, data, sql, expected, order, diagnostic in cases():
            left.write_bytes(data)
            for source, threads in itertools.product([left, "stdin"], ["1", "4"]):
                total[label] += 1
                cmd = [str(args.binary.resolve()), "query", "--output", "ndjson",
                       "--threads", threads, "--table", f"it:jsonl={source}"]
                if label == "join":
                    cmd += ["--table", f"b:jsonl={right}"]
                try:
                    p = subprocess.run(cmd+[sql], input=data if source == "stdin" else b"",
                                       capture_output=True, timeout=10)
                    err = p.stderr.decode().strip()
                    got = [json.loads(line) for line in p.stdout.splitlines()]
                    status = (p.returncode == 0 if diagnostic is None else
                              0 < p.returncode < 128 and diagnostic in err and "panicked" not in err)
                    if status and got == expected and all(tuple(row) == order for row in got):
                        continue
                    detail = f"exit={p.returncode} expected={expected} got={got} {err[:150]}"
                except (ValueError, subprocess.TimeoutExpired) as exc:
                    detail = str(exc)
                errors[label] += 1
                if errors[label] == 1:
                    print(f"FAIL {label} {source} threads={threads}\n{sql}\n{detail}")
        shards = Path(root)/"shards"
        shards.mkdir()
        for i in range(1, 4):
            (shards/f"{i}.jsonl").write_text(json.dumps({"id": i}) + "\n")
        for _ in range(10):
            total["startup"] += 1
            cmd = [str(args.binary.resolve()), "query", "--output", "ndjson",
                   "--threads", "2", "--table", f"it:jsonl={shards}/*.jsonl",
                   "select sum(id) as s,count(*) as n from it"]
            try:
                p = subprocess.run(cmd, input=b"", capture_output=True, timeout=10)
                if p.returncode == 0 and json.loads(p.stdout) == {"s": 6, "n": 3}:
                    continue
                print("FAIL startup", p.returncode, p.stdout[:120], p.stderr[:120])
            except (ValueError, subprocess.TimeoutExpired) as exc:
                print("FAIL startup", exc)
            errors["startup"] += 1
    for label, count in total.items():
        print(f"{label}: {count-errors[label]}/{count} passed")
    print(f"{sum(errors.values())} failures / {sum(total.values())} cases")
    return int(bool(errors))


if __name__ == "__main__":
    raise SystemExit(main())
