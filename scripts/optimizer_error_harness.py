"""Check SQL outcomes independently and optionally compare a three-rule reference build."""

import argparse
import os
import random
import re
import subprocess
import tempfile
from collections import Counter
from pathlib import Path
from typing import NamedTuple


class Outcome(NamedTuple):
    status: int
    stdout: bytes
    error: str


def classify(p):
    err = p.stderr.decode(errors="replace").strip()
    cast = re.match(r"error: Type Mismatch\s+--> query:1:(\d+)\b", err)
    reader = re.fullmatch(
        r"error: Reader Error: (?:stdin|[^\n]*/a.jsonl):(\d+): invalid JSON input", err
    )
    if "panicked" in err:
        kind = "panic"
    elif cast:
        kind = "cast:" + cast[1]
    elif reader:
        kind = "json:" + reader[1]
    else:
        kind = err[:300]
    return Outcome(p.returncode, p.stdout, kind)


def execute(cmd, data, env):
    try:
        return classify(
            subprocess.run(cmd, input=data, env=env, capture_output=True, timeout=10)
        )
    except subprocess.TimeoutExpired as exc:
        return Outcome(-1, exc.stdout or b"", "timeout")


def mismatches(expected, actual):
    return {k: v for k, v in actual.items() if v != expected}


def cases(seed, rounds):
    for index in range(rounds):
        rng = random.Random(f"{seed}/{index}")
        n = rng.randint(1, 6)
        k = n + 1
        good = b"".join(
            f'{{"id":{i},"s":"{rng.randint(1, 99)}"}}\n'.encode() for i in range(1, k)
        )
        rows = good + f'{{"id":{k},"s":"bad"}}\n'.encode()
        right = b'{"t":"bad"}\n'

        def prefix(count, name="id"):
            return b"".join(f'{{"{name}":{i}}}\n'.encode() for i in range(1, count + 1))

        def case(label, sql, out, fault="", data=rows, b=right):
            if fault == "cast":
                fault = f"cast:{sql.index('cast(') + 1}"
            return index, label, sql, data, b, Outcome(int(bool(fault)), out, fault)

        cross = "select a.id as x from a,b where "
        guard = f"a.id<{k}"
        test = "cast(a.s as int)>0"
        yield case("join", cross + "a.id=1", prefix(1, "x"))
        yield case("guard", cross + guard + " and " + test, prefix(n, "x"))
        yield case("reverse", cross + test + " and " + guard, prefix(n, "x"), "cast")
        yield case("empty", cross + test, b"", b=b"")
        yield case(
            "first",
            cross + "cast(b.t as int)>0 and cast(a.s as int)>0",
            b"",
            "cast",
            data=rows.splitlines(keepends=True)[-1],
        )
        yield case(
            "having",
            "select id,count(*) as n from a group by id having id=1",
            b'{"id":1,"n":1}\n',
        )
        yield case(
            "aggregate",
            "select id,sum(cast(s as int)) as n from a group by id having id=1",
            b"",
            "cast",
        )
        union = "select id from a union all select cast(t as int) as id from b limit "
        yield case("union", union + str(n), prefix(n))
        yield case("branch", union + str(k + 1), prefix(k), "cast")
        scan = "select id from a where cast(s as int)>0"
        yield case("stream", scan, prefix(n), "cast")
        yield case("sort", scan + " order by id", b"", "cast")
        damaged = good + b"broken\n"
        yield case("limit", f"select id from a limit {n}", prefix(n), data=damaged)
        yield case("read", "select id from a", prefix(n), f"json:{k}", data=damaged)


def plan_ok(label, plan, enabled):
    if label == "union":
        return plan.count(b"Limit(") == (3 if enabled else 1)
    op = b"CrossJoin" if label == "join" else b"GroupBy("
    tree = plan.partition(b"Query Plan:")[2]
    return (
        op in tree
        and b"Filter(" in tree
        and (tree.index(op) < tree.index(b"Filter(")) == enabled
    )


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("binary", type=Path)
    p.add_argument("--reference", type=Path)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--rounds", type=int, default=3)
    args = p.parse_args()
    bins = {"on": args.binary.resolve()}
    if args.reference:
        bins["off"] = args.reference.resolve()
    if args.rounds < 1 or any(
        not path.is_file() or not os.access(path, os.X_OK) for path in bins.values()
    ):
        p.error("provide executable binaries and positive --rounds")
    env = {k: v for k, v in os.environ.items() if not k.startswith("LOGQ_")}
    counts, errors = Counter(), Counter()
    plans = 0
    with tempfile.TemporaryDirectory() as tmp:
        a, b = Path(tmp) / "a.jsonl", Path(tmp) / "b.jsonl"
        for index, label, sql, data, right, want in cases(args.seed, args.rounds):
            a.write_bytes(data)
            b.write_bytes(right)
            for mode in ("file", "row"):
                source = a if mode == "file" else "stdin"
                opts = [
                    "--threads",
                    "1",
                    "--table",
                    f"a:jsonl={source}",
                    "--table",
                    f"b:jsonl={b}",
                    sql,
                ]
                actual = {}
                for key, path in bins.items():
                    if (
                        index == 0
                        and mode == "file"
                        and label in ("join", "having", "union")
                    ):
                        plan = execute([path, "explain", *opts], b"", env)
                        plans += 1
                        if plan.status or not plan_ok(label, plan.stdout, key == "on"):
                            print(f"FAIL plan {label} {key}: {plan}")
                            errors["plan"] += 1
                    actual[key] = execute(
                        [path, "query", "--output", "ndjson", *opts],
                        data if mode == "row" else b"",
                        dict(env, LOGQ_STDIN_ROW_READER="1") if mode == "row" else env,
                    )
                counts[label] += 1
                if mismatches(want, actual):
                    errors[label] += 1
                    if errors[label] == 1:
                        print(
                            f"FAIL {label} seed={args.seed} index={index} {mode}\n{sql}\na={data!r} b={right!r}\nexpected={want} actual={actual}"
                        )
    total = sum(counts.values())
    print(
        "differential" if args.reference else "oracle only",
        f"{total} checks, {total * len(bins)} queries, {plans} plans, failures={dict(errors)}",
    )
    return int(bool(errors))


if __name__ == "__main__":
    raise SystemExit(main())
