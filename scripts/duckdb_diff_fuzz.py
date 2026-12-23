#!/usr/bin/env python3
"""Differential fuzzer comparing logq (across 5 execution pipelines) against DuckDB.

Generates randomized SQL queries covering single-table scans, table-qualified
references, nested JSON objects (2- and 3-level paths, whole-object + leaf
projections, nested WHERE/GROUP BY/JOIN, and projected/aliased/unprojected
nested-path ORDER BY + Top-N), expressions, three-valued NULL logic, GROUP BY
(reordered columns, multi-aliased keys, omitted keys, self-shadowing aliases,
HAVING, DISTINCT aggregates, PERCENTILE_DISC, compound aggregates, and the grouped
expressions in SELECT, HAVING and ORDER BY, written in other ways and beside output
columns of the same name),
INNER/LEFT/RIGHT/FULL/3-table joins, joins beside a comma or CROSS JOIN, CTEs (WITH), derived tables,
IN/NOT IN/EXISTS/scalar subqueries, set operations (UNION/INTERSECT/EXCEPT),
datetime/string functions, TIME_BUCKET, CAST(... AS TIMESTAMP), computed and
nested columns over a larger table (wide batches beside a tight budget), unnamed
output columns, and ORDER BY / LIMIT / OFFSET.

Each DuckDB-comparable query is checked against DuckDB CLI (`-json`) AND strictly
across 5 logq pipelines (preserving Int vs Float, -0.0 vs 0.0, and NaN parity):
  1. batch1: `--threads 1`
  2. batch4: `--threads 4` on the parallel scan, whatever the size of the table
             (`LOGQ_PARALLEL_SCAN_MIN_BYTES=1`)
  3. spill:  `--threads 2 --max-memory 256KiB` with low spill thresholds
  4. budget: as batch4, under a `--max-memory` at which a worker is admitted or
             refused (`BUDGETS`, rotating with the case), without spill thresholds
  5. row:    `LOGQ_STDIN_ROW_READER=1` (via stdin on table 0 across all families)

Additionally generates PartiQL-specific queries (`x.*`, `IS MISSING`, `GROUP AS`,
`SELECT DISTINCT *` over duplicate rows, unmatched `LEFT`/`FULL JOIN SELECT *`,
`TIME_BUCKET`, `CAST(... AS TIMESTAMP)`) and checks strict 5-pipeline parity
within logq.

Requires stdlib Python 3.10+ plus `logq` and `duckdb` CLI binaries.
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
import json
import math
import os
from pathlib import Path
import random
import re
import shutil
import subprocess
import sys
import tempfile
import time
from typing import Any


ROOT = Path(__file__).resolve().parents[1]

# `(--threads, --max-memory)` of the `budget` pipeline. logq admits one worker per 256 KiB (Top-N),
# 512 KiB (aggregation) or 1 MiB (streaming) of budget, so these sit on both sides of a step.
BUDGETS = (
    ("4", "128KiB"),
    ("2", "512KiB"),
    ("4", "560KiB"),
    ("3", "768KiB"),
    ("4", "1MiB"),
    ("12", "2MiB"),
    ("12", "3MiB"),
)


@dataclass(frozen=True)
class FuzzCase:
    idx: int
    family: str
    logq_sql: str
    duckdb_sql: str | None  # None => logq parity across its pipelines only
    tables: tuple[str, ...]
    ordered: bool  # True if row order is deterministic (total ORDER BY)
    check_col_names: bool = True
    check_col_order: bool = True
    allow_approx: bool = False
    budget: str | None = None  # `--max-memory` of `spill` and `budget`, if theirs is too small


def make_datasets(tmpdir: Path, seed: int) -> dict[str, Path]:
    """Generate deterministic multi-table JSONL datasets with rich edge cases."""
    rng = random.Random(seed)
    paths: dict[str, Path] = {}

    # Primary table `t`: 48 rows with ints, floats, strings, bools, timestamps, NULLs, duplicates
    t_rows = []
    keys = ["a", "b", "c", "d", "A", None]
    tags = ["alpha", "beta", "gamma", "Alpha", "a_b", "x%y", "", None]
    ts_pool = [
        "2024-01-15T08:15:30Z",
        "2024-02-29T14:45:00Z",
        "2024-05-19T23:59:59Z",
        "2024-07-04T00:00:00Z",
        "2024-12-31T12:30:45Z",
        None,
    ]
    for i in range(1, 49):
        k = keys[rng.randrange(len(keys))]
        g = rng.choice([1, 2, 3, 4, None])
        x = rng.choice([-10, -3, 0, 1, 2, 5, 7, 10, 15, None])
        f = rng.choice([-2.5, 0.0, 1.5, 2.0, 3.25, 10.0, None])
        s = tags[rng.randrange(len(tags))]
        b = rng.choice([True, False, None])
        ts = ts_pool[rng.randrange(len(ts_pool))]
        t_rows.append({"id": i, "k": k, "g": g, "x": x, "f": f, "s": s, "b": b, "ts": ts})
    t_path = tmpdir / "t.jsonl"
    t_path.write_text("\n".join(json.dumps(r) for r in t_rows) + "\n", encoding="utf-8")
    paths["t"] = t_path

    # Secondary table `u`: 28 rows (overlapping & non-overlapping ids/k, duplicates, NULL join keys)
    u_rows = []
    for i in range(1, 29):
        uid = rng.choice([1, 2, 3, 5, 8, 12, 15, 20, 30, 60, 70, None])
        k = rng.choice(["a", "b", "c", "e", None])
        v = rng.choice([-5, 0, 10, 20, 30, 50, None])
        label = rng.choice(["u1", "u2", "u3", None])
        u_rows.append({"uid": i, "id": uid, "k": k, "v": v, "label": label})
    u_path = tmpdir / "u.jsonl"
    u_path.write_text("\n".join(json.dumps(r) for r in u_rows) + "\n", encoding="utf-8")
    paths["u"] = u_path

    # Third table `w`: 20 rows (for 3-table joins & set operations)
    w_rows = []
    for i in range(1, 21):
        wid = rng.choice([1, 2, 5, 8, 12, 20, 99, None])
        k = rng.choice(["a", "b", "d", "z", None])
        score = rng.choice([1, 2, 3, 100, None])
        w_rows.append({"wid": i, "id": wid, "k": k, "score": score})
    w_path = tmpdir / "w.jsonl"
    w_path.write_text("\n".join(json.dumps(r) for r in w_rows) + "\n", encoding="utf-8")
    paths["w"] = w_path

    # Structured nested JSON table `j`: 48 rows with 2- and 3-level nested objects,
    # nullable inner/outer structs, NULL leaf values, and duplicates. Loaded into both
    # DuckDB (as typed STRUCT columns) and logq for oracle + pipeline parity.
    j_rows = []
    for i in range(1, 49):
        if i == 1:
            # Guarantee non-null values for every field on row 1 for schema inference.
            j_rows.append({
                "id": 1,
                "req": {
                    "status": 200,
                    "method": "GET",
                    "deep": {"code": 5, "tag": "x"},
                },
                "resp": {"latency": 1.5, "bytes": 100},
                "client": {"region": "us", "vip": True},
            })
            continue
        if rng.random() < 0.15:
            req_val: Any = None
        else:
            if rng.random() < 0.2:
                deep_val: Any = None
            else:
                deep_val = {
                    "code": rng.choice([-5, 0, 1, 2, 5, 7, None]),
                    "tag": rng.choice(["x", "y", "z", "X", None]),
                }
            req_val = {
                "status": rng.choice([200, 201, 404, 500, None]),
                "method": rng.choice(["GET", "POST", "PUT", None]),
                "deep": deep_val,
            }
        if rng.random() < 0.15:
            resp_val: Any = None
        else:
            resp_val = {
                "latency": rng.choice([-1.5, 0.0, 1.25, 2.5, 10.0, None]),
                "bytes": rng.choice([0, 100, 250, 1000, None]),
            }
        if rng.random() < 0.15:
            client_val: Any = None
        else:
            client_val = {
                "region": rng.choice(["us", "eu", "ap", None]),
                "vip": rng.choice([True, False, None]),
            }
        j_rows.append({"id": i, "req": req_val, "resp": resp_val, "client": client_val})
    j_path = tmpdir / "j.jsonl"
    j_path.write_text("\n".join(json.dumps(r) for r in j_rows) + "\n", encoding="utf-8")
    paths["j"] = j_path

    # Nested/schemaless table `n`: heterogeneous shapes (2/3-level objects, scalar, array,
    # null, missing) for logq-only PartiQL pipeline parity checks.
    n_rows = []
    for i in range(1, 41):
        kind = i % 5
        if kind == 0:
            deep = {"v": (i * 7) % 13 - 4} if (i % 10 != 0) else None
            row: dict[str, Any] = {"id": i, "s": i * 3, "nested": {"a": i, "b": f"v{i % 5}", "deep": deep}}
        elif kind == 1:
            row = {"id": i, "s": 100 - i, "nested": i * 10}  # scalar nested for `_N` collision tests
        elif kind == 2:
            row = {"id": i, "s": i % 7, "nested": None}
        elif kind == 3:
            row = {"id": i, "s": i % 11}  # `nested` is MISSING
        else:
            # Object with missing `a` or scalar `deep` to stress schemaless nested paths
            row = {"id": i, "s": i * 2, "nested": {"b": f"v{i % 3}", "deep": "not-an-obj"}}
        n_rows.append(row)
    n_path = tmpdir / "n.jsonl"
    n_path.write_text("\n".join(json.dumps(r) for r in n_rows) + "\n", encoding="utf-8")
    paths["n"] = n_path

    # Duplicate-row table `d`: guarantees SELECT DISTINCT * actually deduplicates full rows
    d_rows = []
    for _ in range(40):
        d_rows.append({
            "k": rng.choice(["a", "b", "c", None]),
            "g": rng.choice([1, 2, None]),
            "v": rng.choice([0, 1, 2]),
        })
    d_path = tmpdir / "d.jsonl"
    d_path.write_text("\n".join(json.dumps(r) for r in d_rows) + "\n", encoding="utf-8")
    paths["d"] = d_path

    # Larger table `b`: every worker of a parallel scan reads full batches of strings and nested
    # objects, each several hundred KiB, so the `budget` pipeline's budgets bind.
    b_rows = []
    for i in range(1, 12_001):
        b_rows.append({
            "id": i,
            "g": rng.randrange(8),
            "s": rng.choice(["north", "south", "east", None]),
            "f": rng.randrange(-400, 4000) / 4,
            "msg": f"payload-{rng.randrange(10**8):08d}-" + "x" * rng.randrange(40),
            "o": {
                "k": rng.randrange(2000),
                "v": f"val-{rng.randrange(10**9)}",
                "d": {"x": rng.choice([rng.randrange(50), None]), "y": f"deep-{i % 97}", "k": i % 11},
            },
        })
    b_path = tmpdir / "b.jsonl"
    b_path.write_text("\n".join(json.dumps(r) for r in b_rows) + "\n", encoding="utf-8")
    paths["b"] = b_path

    return paths


def init_duckdb(duckdb_bin: str, db_path: Path, datasets: dict[str, Path]) -> None:
    """Create a read-only DuckDB database holding `t`, `u`, `w`, `j`, `b` with matching types."""
    ddl = f"""
    CREATE TABLE t AS
      SELECT CAST(id AS BIGINT) AS id,
             CAST(k AS VARCHAR) AS k,
             CAST(g AS BIGINT) AS g,
             CAST(x AS BIGINT) AS x,
             CAST(f AS DOUBLE) AS f,
             CAST(s AS VARCHAR) AS s,
             CAST(b AS BOOLEAN) AS b,
             CAST(ts AS TIMESTAMPTZ) AS ts
      FROM read_json_auto('{datasets["t"].as_posix()}');
    CREATE TABLE u AS
      SELECT CAST(uid AS BIGINT) AS uid,
             CAST(id AS BIGINT) AS id,
             CAST(k AS VARCHAR) AS k,
             CAST(v AS BIGINT) AS v,
             CAST(label AS VARCHAR) AS label
      FROM read_json_auto('{datasets["u"].as_posix()}');
    CREATE TABLE w AS
      SELECT CAST(wid AS BIGINT) AS wid,
             CAST(id AS BIGINT) AS id,
             CAST(k AS VARCHAR) AS k,
             CAST(score AS BIGINT) AS score
      FROM read_json_auto('{datasets["w"].as_posix()}');
    CREATE TABLE j AS
      SELECT CAST(id AS BIGINT) AS id,
             CAST(req AS STRUCT(
                 status BIGINT,
                 method VARCHAR,
                 deep STRUCT(code BIGINT, tag VARCHAR)
             )) AS req,
             CAST(resp AS STRUCT(latency DOUBLE, bytes BIGINT)) AS resp,
             CAST(client AS STRUCT(region VARCHAR, vip BOOLEAN)) AS client
      FROM read_json_auto('{datasets["j"].as_posix()}');
    CREATE TABLE b AS
      SELECT CAST(id AS BIGINT) AS id,
             CAST(g AS BIGINT) AS g,
             CAST(s AS VARCHAR) AS s,
             CAST(f AS DOUBLE) AS f,
             CAST(msg AS VARCHAR) AS msg,
             CAST(o AS STRUCT(k BIGINT, v VARCHAR, d STRUCT(x BIGINT, y VARCHAR, k BIGINT))) AS o
      FROM read_json_auto('{datasets["b"].as_posix()}');
    """
    duck_env = os.environ.copy()
    duck_env["TZ"] = "UTC"
    proc = subprocess.run(
        [duckdb_bin, str(db_path), "-c", ddl],
        capture_output=True,
        text=True,
        env=duck_env,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"failed to initialize DuckDB: {proc.stderr}")


def duck_order(terms: list[tuple[str, str]]) -> tuple[str, str]:
    """Build (logq ORDER BY clause, DuckDB ORDER BY clause matching logq's NULLS order).

    In logq (like PostgreSQL), NULL/MISSING sorts LAST on ASC and FIRST on DESC.
    DuckDB defaults to NULLS LAST for both, so emit explicit NULLS LAST / NULLS FIRST.
    """
    logq_parts = [f"{expr} {direction}" for expr, direction in terms]
    duck_parts = [
        f"{expr} {direction} {'NULLS LAST' if direction.upper() == 'ASC' else 'NULLS FIRST'}"
        for expr, direction in terms
    ]
    return "ORDER BY " + ", ".join(logq_parts), "ORDER BY " + ", ".join(duck_parts)


def rand_predicate(rng: random.Random, prefix: str = "") -> str:
    p = f"{prefix}." if prefix else ""
    kind = rng.randrange(11)
    if kind == 0:
        op = rng.choice(["=", "<>", "<", "<=", ">", ">="])
        return f"{p}x {op} {rng.choice([-5, 0, 2, 5, 10])}"
    if kind == 1:
        return f"{p}k IS NULL" if rng.random() < 0.5 else f"{p}k IS NOT NULL"
    if kind == 2:
        return f"{p}x IS NULL" if rng.random() < 0.5 else f"{p}x IS NOT NULL"
    if kind == 3:
        lo, hi = sorted([rng.choice([-5, 0, 2, 5]), rng.choice([2, 5, 10, 15])])
        neg = "NOT " if rng.random() < 0.35 else ""
        return f"{p}x {neg}BETWEEN {lo} AND {hi}"
    if kind == 4:
        vals = rng.sample([-3, 0, 1, 2, 5, 10], rng.randint(1, 3))
        if rng.random() < 0.25:
            vals_str = ", ".join([str(v) for v in vals] + ["NULL"])
        else:
            vals_str = ", ".join(str(v) for v in vals)
        neg = "NOT " if rng.random() < 0.4 else ""
        return f"{p}x {neg}IN ({vals_str})"
    if kind == 5:
        pat = rng.choice(["'a%'", "'%a'", "'%b%'", "'____'", "'A%'"])
        op = rng.choice(["LIKE", "NOT LIKE", "ILIKE"])
        return f"{p}s {op} {pat}"
    if kind == 6:
        val = rng.choice(["'a'", "'b'", "'c'", "'A'"])
        op = rng.choice(["=", "!="])
        return f"{p}k {op} {val}"
    if kind == 7:
        return f"{p}b = true" if rng.random() < 0.5 else f"{p}b = false"
    if kind == 8:
        op = rng.choice(["<", ">=", "="])
        return f"{p}f {op} {rng.choice([0.0, 1.5, 2.0, 5.0])}"
    if kind == 9:
        return f"COALESCE({p}x, 0) > {rng.choice([-2, 0, 3])}"
    kv = rng.choice(["'a'", "'b'"])
    return f"({p}g = {rng.choice([1, 2, 3])} OR {p}k = {kv})"


def rand_where(rng: random.Random, prefix: str = "") -> str:
    n = rng.choice([0, 1, 1, 2])
    if n == 0:
        return ""
    if n == 1:
        pred = rand_predicate(rng, prefix)
        if rng.random() < 0.25:
            pred = f"NOT ({pred})"
        return f"WHERE {pred}"
    comb = rng.choice(["AND", "OR"])
    return f"WHERE ({rand_predicate(rng, prefix)}) {comb} ({rand_predicate(rng, prefix)})"


def gen_single_table(idx: int, rng: random.Random) -> FuzzCase:
    alias_mode = rng.choice(["none", "table_qual", "as_alias", "bare_alias"])
    if alias_mode == "none":
        from_sql = "FROM t"
        p = ""
    elif alias_mode == "table_qual":
        from_sql = "FROM t"
        p = "t"
    elif alias_mode == "as_alias":
        from_sql = "FROM t AS q"
        p = "q"
    else:
        from_sql = "FROM t q"
        p = "q"

    dot = f"{p}." if p else ""
    distinct = "DISTINCT " if rng.random() < 0.25 else ""
    exprs = [
        f"{dot}id AS id",
        f"{dot}k AS k",
        f"{dot}x AS x_alias",
        f"{dot}x + 1 AS x1",
        f"COALESCE({dot}x, -99) AS cx",
        f"NULLIF({dot}g, 2) AS ng",
        f"CASE WHEN {dot}x > 2 THEN 'hi' WHEN {dot}x IS NULL THEN 'unk' ELSE 'lo' END AS bucket",
        f"UPPER({dot}s) AS us",
        f"CHAR_LENGTH({dot}s) AS slen",
    ]
    if distinct:
        # Omit `id` for DISTINCT so deduplication actually triggers!
        chosen = rng.sample(exprs[1:], rng.randint(2, 4))
    else:
        chosen = [exprs[0]] + rng.sample(exprs[1:], rng.randint(1, 3))

    where_sql = rand_where(rng, p)
    ordered = False
    limit_sql = ""
    if rng.random() < 0.7:
        if distinct:
            # Order by all projected aliases for total order
            aliases = [c.split(" AS ")[1] for c in chosen]
            terms = [(a, rng.choice(["ASC", "DESC"])) for a in aliases]
            ordered = True
        else:
            first_term = rng.choice([
                (f"{dot}x", rng.choice(["ASC", "DESC"])),
                (f"{dot}k", rng.choice(["ASC", "DESC"])),
                ("1", rng.choice(["ASC", "DESC"])),
                (f"COALESCE({dot}x, 0) + {dot}id", rng.choice(["ASC", "DESC"])),
            ])
            terms = [first_term, (f"{dot}id", "ASC")]
            ordered = True
        lq_ord, dk_ord = duck_order(terms)
        if rng.random() < 0.45:
            lim = rng.choice([0, 1, 5, 12, 30])
            off = rng.choice([0, 0, 2, 5])
            limit_sql = f"LIMIT {lim}" + (f" OFFSET {off}" if off else "")
    else:
        lq_ord = dk_ord = ""

    lq = f"SELECT {distinct}{', '.join(chosen)} {from_sql} {where_sql} {lq_ord} {limit_sql}".strip()
    dk = f"SELECT {distinct}{', '.join(chosen)} {from_sql} {where_sql} {dk_ord} {limit_sql}".strip()
    return FuzzCase(idx, "single_table", lq, dk, ("t",), ordered)


def gen_groupby(idx: int, rng: random.Random) -> FuzzCase:
    variant = rng.choice([
        "reordered",
        "multi_alias_key",
        "omitted_key",
        "self_shadow",
        "compound_agg",
        "distinct_aggs",
        "percentile_disc",
        "having_mix",
        "expr_groupby",
        "ungrouped",
    ])
    where_sql = rand_where(rng)

    if variant == "ungrouped":
        aggs = rng.sample([
            "COUNT(*) AS c",
            "COUNT(x) AS cx",
            "SUM(x) AS sx",
            "AVG(x) AS ax",
            "MIN(x) AS mnx",
            "MAX(s) AS mxs",
            "COUNT(DISTINCT x) AS cdx",
            "SUM(DISTINCT x) AS sdx",
            "AVG(DISTINCT x) AS adx",
            "PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY x ASC) AS p50",
            "PERCENTILE_DISC(0.75) WITHIN GROUP (ORDER BY x DESC) AS p75d",
            "SUM(x) + COUNT(*) AS sc",
        ], rng.randint(2, 5))
        sql = f"SELECT {', '.join(aggs)} FROM t {where_sql}".strip()
        return FuzzCase(idx, "groupby_ungrouped", sql, sql, ("t",), True)

    key_choices = rng.choice([["k"], ["g"], ["k", "g"], ["b"]])
    gb_cols = ", ".join(key_choices)
    agg_pool = [
        "COUNT(*) AS c",
        "COUNT(x) AS cx",
        "SUM(x) AS sx",
        "AVG(x) AS ax",
        "MIN(x) AS mnx",
        "MAX(x) AS mxx",
        "COUNT(DISTINCT x) AS cdx",
        "SUM(DISTINCT x) AS sdx",
        "AVG(DISTINCT x) AS adx",
    ]
    aggs = rng.sample(agg_pool, rng.randint(1, 3))

    having_sql = ""
    if rng.random() < 0.45:
        having_sql = rng.choice([
            "HAVING COUNT(*) >= 2",
            "HAVING SUM(x) > 0",
            "HAVING COUNT(DISTINCT x) >= 1",
        ])

    if variant == "reordered":
        # Aggregates BEFORE group keys or keys in reverse order (#3!)
        sel = aggs + list(reversed(key_choices))
        lq_ord, dk_ord = duck_order([(k, "ASC") for k in key_choices])
        lq = f"SELECT {', '.join(sel)} FROM t {where_sql} GROUP BY {gb_cols} {having_sql} {lq_ord}"
        dk = f"SELECT {', '.join(sel)} FROM t {where_sql} GROUP BY {gb_cols} {having_sql} {dk_ord}"
        return FuzzCase(idx, "groupby_reordered", lq, dk, ("t",), True)

    if variant == "multi_alias_key":
        # Same group key given two aliases (#4!)
        k0 = key_choices[0]
        sel = [f"{k0} AS k0", f"{k0} AS k1"] + aggs
        if rng.random() < 0.4:
            sel = aggs[:1] + [f"{k0} AS k0", f"{k0} AS k1"]
        lq_ord, dk_ord = duck_order([("k0", "ASC")])
        lq = f"SELECT {', '.join(sel)} FROM t {where_sql} GROUP BY {k0} {having_sql} {lq_ord}"
        dk = f"SELECT {', '.join(sel)} FROM t {where_sql} GROUP BY {k0} {having_sql} {dk_ord}"
        return FuzzCase(idx, "groupby_multi_alias", lq, dk, ("t",), True)

    if variant == "omitted_key":
        # Omitted group key + ORDER BY group key
        k0 = key_choices[0]
        lq_ord, dk_ord = duck_order([(k0, "ASC")])
        lq = f"SELECT {', '.join(aggs)} FROM t {where_sql} GROUP BY {k0} {having_sql} {lq_ord}"
        dk = f"SELECT {', '.join(aggs)} FROM t {where_sql} GROUP BY {k0} {having_sql} {dk_ord}"
        return FuzzCase(idx, "groupby_omitted_key", lq, dk, ("t",), True)

    if variant == "self_shadow":
        # Self-shadowing alias in GROUP BY (P2-h!)
        sel = ["g + 1 AS g", "COUNT(*) AS c", "SUM(x) AS sx"]
        lq_ord, dk_ord = duck_order([("g", "ASC")])
        lq = f"SELECT {', '.join(sel)} FROM t {where_sql} GROUP BY g {having_sql} {lq_ord}"
        dk = f"SELECT {', '.join(sel)} FROM t {where_sql} GROUP BY g {having_sql} {dk_ord}"
        return FuzzCase(idx, "groupby_self_shadow", lq, dk, ("t",), True)

    if variant == "compound_agg":
        k0 = key_choices[0]
        sel = [
            f"{k0} AS grp",
            "COUNT(*) * 2 AS c2",
            "ROUND(AVG(x), 2) AS ravg",
            "COALESCE(SUM(x), 0) + COUNT(*) AS adj",
        ]
        lq_ord, dk_ord = duck_order([("grp", "ASC")])
        lq = f"SELECT {', '.join(sel)} FROM t {where_sql} GROUP BY {k0} {having_sql} {lq_ord}"
        dk = f"SELECT {', '.join(sel)} FROM t {where_sql} GROUP BY {k0} {having_sql} {dk_ord}"
        return FuzzCase(idx, "groupby_compound", lq, dk, ("t",), True)

    if variant == "distinct_aggs":
        sel = key_choices + [
            "COUNT(DISTINCT x) AS cdx",
            "SUM(DISTINCT x) AS sdx",
            "AVG(DISTINCT x) AS adx",
            "SUM(x) AS sx",
        ]
        lq_ord, dk_ord = duck_order([(k, "ASC") for k in key_choices])
        lq = f"SELECT {', '.join(sel)} FROM t {where_sql} GROUP BY {gb_cols} {having_sql} {lq_ord}"
        dk = f"SELECT {', '.join(sel)} FROM t {where_sql} GROUP BY {gb_cols} {having_sql} {dk_ord}"
        return FuzzCase(idx, "groupby_distinct_aggs", lq, dk, ("t",), True)

    if variant == "percentile_disc":
        k0 = key_choices[0]
        p = rng.choice(["0.0", "0.25", "0.5", "0.75", "1.0"])
        d = rng.choice(["ASC", "DESC"])
        sel = [
            f"{k0} AS k0",
            f"PERCENTILE_DISC({p}) WITHIN GROUP (ORDER BY x {d}) AS pd",
            "COUNT(*) AS c",
        ]
        lq_ord, dk_ord = duck_order([("k0", "ASC")])
        lq = f"SELECT {', '.join(sel)} FROM t {where_sql} GROUP BY {k0} {having_sql} {lq_ord}"
        dk = f"SELECT {', '.join(sel)} FROM t {where_sql} GROUP BY {k0} {having_sql} {dk_ord}"
        return FuzzCase(idx, "groupby_percentile_disc", lq, dk, ("t",), True)

    if variant == "expr_groupby":
        expr_key = rng.choice([
            ("COALESCE(k, 'none')", "ck"),
            ("UPPER(k)", "uk"),
            ("g + 10", "g10"),
        ])
        e_sql, alias = expr_key
        use_ordinal = rng.random() < 0.4
        gb_ref = "1" if use_ordinal else rng.choice([e_sql, alias])
        lq_ord, dk_ord = duck_order([(alias, "ASC")])
        lq = f"SELECT {e_sql} AS {alias}, COUNT(*) AS c, SUM(x) AS sx FROM t {where_sql} GROUP BY {gb_ref} {having_sql} {lq_ord}"
        dk = f"SELECT {e_sql} AS {alias}, COUNT(*) AS c, SUM(x) AS sx FROM t {where_sql} GROUP BY {gb_ref} {having_sql} {dk_ord}"
        return FuzzCase(idx, "groupby_expr", lq, dk, ("t",), True)

    # having_mix: renamed group key + HAVING on raw key name or hidden aggregate + ORDER BY hidden agg
    k0 = key_choices[0]
    hav = rng.choice([
        f"HAVING {k0} IS NOT NULL AND COUNT(*) >= 2",
        "HAVING SUM(x) > 0",
        "HAVING COUNT(*) > 1",
    ])
    lq_ord, dk_ord = duck_order([("COUNT(*)", "DESC"), ("kk", "ASC")])
    lq = f"SELECT {k0} AS kk, SUM(x) AS sx FROM t {where_sql} GROUP BY {k0} {hav} {lq_ord}"
    dk = f"SELECT {k0} AS kk, SUM(x) AS sx FROM t {where_sql} GROUP BY {k0} {hav} {dk_ord}"
    return FuzzCase(idx, "groupby_having_order", lq, dk, ("t",), True)


def gen_join(idx: int, rng: random.Random) -> FuzzCase:
    roll = rng.random()
    if roll < 0.25:
        # 3-table chained join (including RIGHT JOIN and FULL OUTER JOIN in stage 1 or stage 2!)
        jt1 = rng.choice(["INNER JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL OUTER JOIN"])
        jt2 = rng.choice(["INNER JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL OUTER JOIN"])
        on1 = rng.choice(["t.id = u.id", "t.k = u.k"])
        on2 = rng.choice(["t.id = w.id", "u.k = w.k"])
        sel = "t.id AS tid, u.uid AS uid, w.wid AS wid, t.k AS tk, u.v AS uv, w.score AS ws"
        lq_ord, dk_ord = duck_order([("tid", "ASC"), ("uid", "ASC"), ("wid", "ASC")])
        lim = "LIMIT 25" if rng.random() < 0.4 else ""
        lq = f"SELECT {sel} FROM t {jt1} u ON {on1} {jt2} w ON {on2} {lq_ord} {lim}".strip()
        dk = f"SELECT {sel} FROM t {jt1} u ON {on1} {jt2} w ON {on2} {dk_ord} {lim}".strip()
        return FuzzCase(idx, "join_3table", lq, dk, ("t", "u", "w"), True)
    if roll < 0.40:
        # Self-join with explicit aliases
        jt = rng.choice(["INNER JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL OUTER JOIN"])
        on_sql = rng.choice(["a.id = b.id", "a.g = b.g AND a.id < b.id"])
        sel = "a.id AS aid, b.id AS bid, a.k AS ak, b.x AS bx"
        lq_ord, dk_ord = duck_order([("aid", "ASC"), ("bid", "ASC")])
        lim = "LIMIT 25" if rng.random() < 0.4 else ""
        lq = f"SELECT {sel} FROM t AS a {jt} t AS b ON {on_sql} {lq_ord} {lim}".strip()
        dk = f"SELECT {sel} FROM t AS a {jt} t AS b ON {on_sql} {dk_ord} {lim}".strip()
        return FuzzCase(idx, "join_self", lq, dk, ("t",), True)

    jt = rng.choice(["INNER JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL OUTER JOIN", "FULL JOIN"])
    equi = rng.choice(["t.id = u.id", "t.k = u.k", "t.id = u.id AND t.k = u.k"])
    residual = ""
    if rng.random() < 0.35:
        residual = rng.choice([" AND t.x > 0", " AND u.v >= 10", " AND (t.x IS NULL OR u.v > 5)"])
    on_sql = equi + residual
    where_sql = ""
    if rng.random() < 0.35:
        where_sql = rng.choice([
            "WHERE t.id <= 25",
            "WHERE t.id IS NULL",
            "WHERE u.v IS NULL",
            "WHERE t.k IS NOT NULL",
            "WHERE COALESCE(t.x, 0) + COALESCE(u.v, 0) > 5",
        ])

    if rng.random() < 0.35:
        # Join + GROUP BY
        sel = "COALESCE(t.k, u.k) AS gk, COUNT(*) AS c, SUM(u.v) AS sv, COUNT(u.uid) AS cu"
        lq_ord, dk_ord = duck_order([("gk", "ASC")])
        lq = f"SELECT {sel} FROM t {jt} u ON {on_sql} {where_sql} GROUP BY COALESCE(t.k, u.k) {lq_ord}".strip()
        dk = f"SELECT {sel} FROM t {jt} u ON {on_sql} {where_sql} GROUP BY COALESCE(t.k, u.k) {dk_ord}".strip()
        return FuzzCase(idx, "join_groupby", lq, dk, ("t", "u"), True)

    sel = "t.id AS tid, u.uid AS uid, t.k AS tk, u.k AS uk, t.x AS tx, u.v AS uv"
    lq_ord, dk_ord = duck_order([("tid", "ASC"), ("uid", "ASC")])
    lim = f"LIMIT {rng.choice([0, 5, 20])}" if rng.random() < 0.35 else ""
    lq = f"SELECT {sel} FROM t {jt} u ON {on_sql} {where_sql} {lq_ord} {lim}".strip()
    dk = f"SELECT {sel} FROM t {jt} u ON {on_sql} {where_sql} {dk_ord} {lim}".strip()
    return FuzzCase(idx, "join_2table", lq, dk, ("t", "u"), True)


def gen_comma_join(idx: int, rng: random.Random) -> FuzzCase:
    """Joins beside a comma, which binds looser than they do, or beside a CROSS JOIN, which does not."""

    def join(left: str, right: str, kinds: tuple[str, ...], using: bool = True, table: str = "") -> str:
        on = rng.choice([
            f"ON {left}.id = {right}.id",
            f"ON {left}.k = {right}.k",
            f"ON {left}.k = {right}.k AND {left}.id < {right}.id",
            f"ON {left}.id > {right}.id + 30",
            "USING (id)" if using else f"ON {left}.id = {right}.id",
        ])
        return f"{rng.choice(kinds)} {table or right} {on}"

    any_join = ("JOIN", "LEFT JOIN", "RIGHT JOIN", "RIGHT JOIN", "FULL JOIN", "FULL OUTER JOIN")
    a, b, c = rng.sample(["t", "u", "w"], 3)
    shape = rng.choice(["comma_first", "comma_first", "comma_last", "cross_first", "on_before", "four"])
    if shape == "comma_first":
        from_sql = f"{a}, {b} {join(b, c, any_join)}"
    elif shape == "comma_last":
        from_sql = f"{a} {join(a, b, any_join)}, {c}"
    elif shape == "cross_first":
        # USING would be ambiguous: the tables on its left have two columns `id`.
        from_sql = f"{a} CROSS JOIN {b} {join(b, c, any_join, using=False)}"
    elif shape == "on_before":
        # The ON of an inner or a left join may read the table before the comma.
        from_sql = f"{a}, {b} {join(a, c, ('JOIN', 'LEFT JOIN'), using=False)}"
    else:
        fourth = join(c, "e", any_join, using=False, table="w AS e")
        from_sql = f"{a}, {b} {join(b, c, any_join)} {fourth}"
    where_sql = rng.choice([
        "",
        "",
        f"WHERE {a}.id <= 12",
        f"WHERE {b}.id IS NULL",
        f"WHERE {a}.id = {c}.id",
        f"WHERE {a}.id <= 20 AND {c}.id IS NOT NULL",
    ])
    # A cross join and a join without an equality retain the rows of an input, and do not spill.
    options: dict[str, Any] = {"tables": (a, b, c), "ordered": True, "budget": "16MiB"}
    if rng.random() < 0.3:
        sel = f"{a}.k AS gk, COUNT(*) AS n, COUNT({b}.id) AS nb, COUNT({c}.id) AS nc"
        lq_ord, dk_ord = duck_order([("gk", "ASC")])
        body = f"SELECT {sel} FROM {from_sql} {where_sql} GROUP BY {a}.k"
        return FuzzCase(idx, "comma_join_groupby", f"{body} {lq_ord}", f"{body} {dk_ord}", **options)
    row_ids = {"t": "t.id AS tid", "u": "u.uid AS uid", "w": "w.wid AS wid"}
    names = ["tid", "uid", "wid"]
    sel = ", ".join(row_ids.values())
    if shape == "four":
        sel += ", e.wid AS eid"
        names.append("eid")
    lq_ord, dk_ord = duck_order([(name, "ASC") for name in names])
    lim = "LIMIT 40" if rng.random() < 0.3 else ""
    body = f"SELECT {sel} FROM {from_sql} {where_sql}"
    return FuzzCase(idx, "comma_join", f"{body} {lq_ord} {lim}".strip(), f"{body} {dk_ord} {lim}".strip(), **options)


def gen_derived_and_cte(idx: int, rng: random.Random) -> FuzzCase:
    kind = rng.choice(["derived_alias", "derived_qual", "cte_chain", "cte_join", "derived_star_where"])
    where_sql = rand_where(rng)
    if kind == "derived_alias":
        lq_ord, dk_ord = duck_order([("id", "ASC")])
        lq = f"SELECT id, x2 FROM (SELECT id, x * 2 AS x2, k FROM t {where_sql}) s WHERE x2 IS NOT NULL OR k = 'a' {lq_ord}"
        dk = f"SELECT id, x2 FROM (SELECT id, x * 2 AS x2, k FROM t {where_sql}) s WHERE x2 IS NOT NULL OR k = 'a' {dk_ord}"
        return FuzzCase(idx, "derived_alias", lq, dk, ("t",), True)
    if kind == "derived_qual":
        lq_ord, dk_ord = duck_order([("id", "ASC")])
        lq = f"SELECT s.id AS id, s.k AS k, s.c AS c FROM (SELECT id, k, COALESCE(x, 0) AS c FROM t {where_sql}) AS s WHERE s.c >= 0 {lq_ord}"
        dk = f"SELECT s.id AS id, s.k AS k, s.c AS c FROM (SELECT id, k, COALESCE(x, 0) AS c FROM t {where_sql}) AS s WHERE s.c >= 0 {dk_ord}"
        return FuzzCase(idx, "derived_qual", lq, dk, ("t",), True)
    if kind == "derived_star_where":
        lq_ord, dk_ord = duck_order([("id", "ASC")])
        lq = f"SELECT * FROM (SELECT id, k, x FROM t {where_sql}) s WHERE s.id <= 30 {lq_ord}"
        dk = f"SELECT * FROM (SELECT id, k, x FROM t {where_sql}) s WHERE s.id <= 30 {dk_ord}"
        return FuzzCase(idx, "derived_star_where", lq, dk, ("t",), True)
    if kind == "cte_chain":
        lq_ord, dk_ord = duck_order([("k", "ASC")])
        lq = (
            f"WITH c1 AS (SELECT id, k, x FROM t {where_sql}), "
            f"c2 AS (SELECT k, COUNT(*) AS n, SUM(x) AS sx FROM c1 GROUP BY k) "
            f"SELECT c2.k AS k, c2.n AS n, c2.sx AS sx FROM c2 WHERE c2.n >= 1 {lq_ord}"
        )
        dk = (
            f"WITH c1 AS (SELECT id, k, x FROM t {where_sql}), "
            f"c2 AS (SELECT k, COUNT(*) AS n, SUM(x) AS sx FROM c1 GROUP BY k) "
            f"SELECT c2.k AS k, c2.n AS n, c2.sx AS sx FROM c2 WHERE c2.n >= 1 {dk_ord}"
        )
        return FuzzCase(idx, "cte_chain", lq, dk, ("t",), True)
    lq_ord, dk_ord = duck_order([("tid", "ASC"), ("uid", "ASC")])
    lq = (
        f"WITH ct AS (SELECT id, k, x FROM t {where_sql}), "
        f"cu AS (SELECT uid, id, v FROM u WHERE v IS NOT NULL) "
        f"SELECT ct.id AS tid, cu.uid AS uid, ct.x AS tx, cu.v AS uv "
        f"FROM ct LEFT JOIN cu ON ct.id = cu.id {lq_ord}"
    )
    dk = (
        f"WITH ct AS (SELECT id, k, x FROM t {where_sql}), "
        f"cu AS (SELECT uid, id, v FROM u WHERE v IS NOT NULL) "
        f"SELECT ct.id AS tid, cu.uid AS uid, ct.x AS tx, cu.v AS uv "
        f"FROM ct LEFT JOIN cu ON ct.id = cu.id {dk_ord}"
    )
    return FuzzCase(idx, "cte_join", lq, dk, ("t", "u"), True)


def gen_subquery(idx: int, rng: random.Random) -> FuzzCase:
    kind = rng.choice(["in_qual", "not_in_null", "exists", "scalar_where", "scalar_select", "with_in_subquery"])
    lq_ord, dk_ord = duck_order([("id", "ASC")])
    if kind == "in_qual":
        # Exact Bug #1 pattern: table-qualified outer & inner columns in IN subquery!
        u_filter = rng.choice(["", "WHERE u.v > 10", "WHERE u.id IS NOT NULL"])
        lq = f"SELECT t.id AS id, t.k AS k FROM t WHERE t.id IN (SELECT u.id FROM u {u_filter}) {lq_ord}"
        dk = f"SELECT t.id AS id, t.k AS k FROM t WHERE t.id IN (SELECT u.id FROM u {u_filter}) {dk_ord}"
        return FuzzCase(idx, "subquery_in_qual", lq, dk, ("t", "u"), True)
    if kind == "not_in_null":
        u_filter = rng.choice(["WHERE u.id IS NOT NULL AND u.v > 10", ""])
        lq = f"SELECT t.id AS id FROM t WHERE t.id NOT IN (SELECT u.id FROM u {u_filter}) {lq_ord}"
        dk = f"SELECT t.id AS id FROM t WHERE t.id NOT IN (SELECT u.id FROM u {u_filter}) {dk_ord}"
        return FuzzCase(idx, "subquery_not_in", lq, dk, ("t", "u"), True)
    if kind == "exists":
        neg = "NOT " if rng.random() < 0.5 else ""
        u_filter = rng.choice(["WHERE u.v > 20", "WHERE u.v > 9999", ""])
        lq = f"SELECT t.id AS id, t.x AS x FROM t WHERE {neg}EXISTS (SELECT u.uid FROM u {u_filter}) AND t.id <= 15 {lq_ord}"
        dk = f"SELECT t.id AS id, t.x AS x FROM t WHERE {neg}EXISTS (SELECT u.uid FROM u {u_filter}) AND t.id <= 15 {dk_ord}"
        return FuzzCase(idx, "subquery_exists", lq, dk, ("t", "u"), True)
    if kind == "scalar_where":
        agg = rng.choice(["MAX(u.v)", "MIN(u.v)", "COUNT(*)"])
        lq = f"SELECT t.id AS id, t.x AS x FROM t WHERE t.x <= (SELECT {agg} FROM u WHERE u.v IS NOT NULL) {lq_ord}"
        dk = f"SELECT t.id AS id, t.x AS x FROM t WHERE t.x <= (SELECT {agg} FROM u WHERE u.v IS NOT NULL) {dk_ord}"
        return FuzzCase(idx, "subquery_scalar_where", lq, dk, ("t", "u"), True)
    if kind == "scalar_select":
        lq = f"SELECT t.id AS id, (SELECT COUNT(*) FROM u WHERE u.v > 10) AS ucnt FROM t WHERE t.id <= 10 {lq_ord}"
        dk = f"SELECT t.id AS id, (SELECT COUNT(*) FROM u WHERE u.v > 10) AS ucnt FROM t WHERE t.id <= 10 {dk_ord}"
        return FuzzCase(idx, "subquery_scalar_select", lq, dk, ("t", "u"), True)
    lq = f"SELECT t.id AS id FROM t WHERE t.k IN (WITH uk AS (SELECT u.k FROM u WHERE u.v > 0) SELECT uk.k FROM uk) {lq_ord}"
    dk = f"SELECT t.id AS id FROM t WHERE t.k IN (WITH uk AS (SELECT u.k FROM u WHERE u.v > 0) SELECT uk.k FROM uk) {dk_ord}"
    return FuzzCase(idx, "subquery_with", lq, dk, ("t", "u"), True)


def gen_setop(idx: int, rng: random.Random) -> FuzzCase:
    op = rng.choice(["UNION", "UNION ALL", "INTERSECT", "INTERSECT ALL", "EXCEPT", "EXCEPT ALL"])
    kind = rng.choice([
        "basic_positional",
        "duplicate_aliases",
        "star_derived",
        "raw_star_mixed",
        "union_limit_prefix",
        "nested_outer_alias",
        "distinct_star_union",
    ])
    if kind == "basic_positional":
        diff_names = rng.random() < 0.5
        if diff_names:
            left = "SELECT t.k AS a, t.g AS b FROM t WHERE t.id <= 30"
            right = "SELECT u.k AS c, u.id AS d FROM u WHERE u.uid <= 20"
        else:
            left = "SELECT t.k AS a, t.id AS b FROM t WHERE t.id <= 30"
            right = "SELECT u.k AS a, u.id AS b FROM u WHERE u.uid <= 20"
        if rng.random() < 0.35:
            r_lq_ord, r_dk_ord = duck_order([("1", "ASC"), ("2", "DESC")])
            right_lq = f"({right} {r_lq_ord})"
            right_dk = f"({right} {r_dk_ord})"
        else:
            right_lq = right
            right_dk = right
        lq_ord, dk_ord = duck_order([("a", "ASC"), ("b", "ASC")])
        lim = f"LIMIT {rng.choice([0, 5, 15])}" if rng.random() < 0.4 else ""
        lq = f"({left} {op} {right_lq}) {lq_ord} {lim}".strip()
        dk = f"({left} {op} {right_dk}) {dk_ord} {lim}".strip()
        return FuzzCase(idx, "setop", lq, dk, ("t", "u"), True)

    if kind == "duplicate_aliases":
        dup = "SELECT t.g AS a, t.id AS a FROM t WHERE t.id <= 25"
        other = "SELECT u.id AS p, u.uid AS q FROM u WHERE u.uid <= 20"
        if rng.random() < 0.35:
            ord_col = rng.choice(["1", "a"])
            d_lq_ord, d_dk_ord = duck_order([(ord_col, "ASC")])
            dup_lq = f"({dup} {d_lq_ord})"
            dup_dk = f"({dup} {d_dk_ord})"
        else:
            dup_lq = dup
            dup_dk = dup
        placement = rng.choice(["left", "right", "wrapped"])
        if placement == "left":
            lq_inner = f"{dup_lq} {op} {other}"
            dk_inner = f"{dup_dk} {op} {other}"
        elif placement == "right":
            lq_inner = f"{other} {op} {dup_lq}"
            dk_inner = f"{other} {op} {dup_dk}"
        else:
            prefix = "SELECT t.g, t.id FROM t WHERE false UNION ALL "
            lq_inner = f"{prefix}({dup_lq} {op} {other})"
            dk_inner = f"{prefix}({dup_dk} {op} {other})"
        lq = f"SELECT COUNT(*) AS n FROM ({lq_inner}) z"
        dk = f"SELECT COUNT(*) AS n FROM ({dk_inner}) z"
        return FuzzCase(idx, "setop_dup_alias", lq, dk, ("t", "u"), True)

    if kind == "star_derived":
        empty_left = rng.random() < 0.4
        where_empty = " WHERE false" if empty_left else ""
        star_side = f"SELECT * FROM (SELECT t.k, t.g FROM t WHERE t.id <= 25) s1{where_empty}"
        explicit_side = "SELECT u.k AS p, u.id AS q FROM u WHERE u.uid <= 20"
        if rng.random() < 0.4:
            zero_star = "SELECT * FROM (SELECT t.k, t.g FROM t WHERE false) s0"
            if rng.random() < 0.5:
                explicit_side = f"({explicit_side} UNION ALL {zero_star})"
            else:
                explicit_side = f"({zero_star} UNION ALL {explicit_side})"
        if rng.random() < 0.6:
            body = f"{star_side} {op} {explicit_side}"
            lq_ord, dk_ord = duck_order([("k", "ASC"), ("g", "ASC")])
        else:
            body = f"{explicit_side} {op} {star_side}"
            lq_ord, dk_ord = duck_order([("1", "ASC"), ("2", "ASC")])
        if rng.random() < 0.4:
            lq = f"SELECT COUNT(*) AS n FROM ({body}) z"
            dk = lq
            return FuzzCase(idx, "setop_star_derived", lq, dk, ("t", "u"), True)
        lim = f"LIMIT {rng.choice([3, 10])}" if rng.random() < 0.5 else ""
        lq = f"({body}) {lq_ord} {lim}".strip()
        dk = f"({body}) {dk_ord} {lim}".strip()
        return FuzzCase(idx, "setop_star_derived", lq, dk, ("t", "u"), True)

    if kind == "raw_star_mixed":
        star = "SELECT * FROM u WHERE u.uid <= 18"
        fixed = "SELECT u.uid AS c1, u.id AS c2, u.k AS c3, u.v AS c4, u.label AS c5 FROM u WHERE u.uid >= 10"
        variant = rng.choice(["plain", "zero_star_right", "zero_star_left", "zero_explicit"])
        if variant == "zero_star_right":
            rhs = f"{fixed} UNION ALL SELECT * FROM u WHERE false"
        elif variant == "zero_star_left":
            rhs = f"SELECT * FROM u WHERE false UNION ALL {fixed}"
        elif variant == "zero_explicit":
            rhs = f"{fixed} UNION ALL SELECT u.uid, u.id, u.k, u.v, u.label FROM u WHERE false"
        else:
            rhs = fixed
        star_left = rng.random() < 0.5
        if star_left:
            body = f"({star}) {op} ({rhs})"
            out_cols = ("uid", "id")
        else:
            body = f"({rhs}) {op} ({star})"
            out_cols = ("c1", "c2")
        # DuckDB keeps `u`'s static column names even when `SELECT * FROM u WHERE false` is on the
        # left, whereas logq's raw JSONL wildcard is schemaless when empty; compare row values and
        # column names directly whenever both sides agree on output column names.
        if (star_left or variant != "zero_star_left") and rng.random() < 0.7:
            mode = rng.choice(["rows", "sum"])
            if mode == "sum":
                lq = f"SELECT COUNT(*) AS n, SUM({out_cols[0]}) AS s0 FROM ({body}) z"
                dk = lq
                return FuzzCase(idx, "setop_raw_star", lq, dk, ("u",), True)
            lq_ord, dk_ord = duck_order([(out_cols[0], "ASC"), (out_cols[1], "ASC")])
            lim = f"LIMIT {rng.choice([3, 8])}" if rng.random() < 0.5 else ""
            lq = f"({body}) {lq_ord} {lim}".strip()
            dk = f"({body}) {dk_ord} {lim}".strip()
            return FuzzCase(idx, "setop_raw_star", lq, dk, ("u",), True)
        lq = f"SELECT COUNT(*) AS n FROM ({body}) z"
        dk = lq
        return FuzzCase(idx, "setop_raw_star", lq, dk, ("u",), True)

    if kind == "union_limit_prefix":
        # Prefix LIMIT / OFFSET over DynamicPositional UNION ALL (ordered branches for deterministic
        # row order), checking exact column names, values, and outer SUM aggregation against DuckDB.
        left_ord_lq, left_ord_dk = duck_order([("c1", "ASC")])
        right_ord_lq, right_ord_dk = duck_order([("uid", "ASC")])
        left_lq = (
            f"(SELECT u.uid AS c1, u.id AS c2, u.k AS c3, u.v AS c4, u.label AS c5 "
            f"FROM u WHERE u.uid <= 5 {left_ord_lq})"
        )
        left_dk = (
            f"(SELECT u.uid AS c1, u.id AS c2, u.k AS c3, u.v AS c4, u.label AS c5 "
            f"FROM u WHERE u.uid <= 5 {left_ord_dk})"
        )
        right_lq = f"(SELECT * FROM u WHERE u.uid > 5 AND u.uid <= 20 {right_ord_lq})"
        right_dk = f"(SELECT * FROM u WHERE u.uid > 5 AND u.uid <= 20 {right_ord_dk})"
        lim = rng.choice([2, 7, 12])
        off = f" OFFSET {rng.choice([1, 3])}" if rng.random() < 0.4 else ""
        if rng.random() < 0.5:
            lq = f"{left_lq} UNION ALL {right_lq} LIMIT {lim}{off}"
            dk = f"{left_dk} UNION ALL {right_dk} LIMIT {lim}{off}"
        else:
            lq = f"SELECT COUNT(*) AS n, SUM(c1) AS s1 FROM ({left_lq} UNION ALL {right_lq} LIMIT {lim}{off}) z"
            dk = f"SELECT COUNT(*) AS n, SUM(c1) AS s1 FROM ({left_dk} UNION ALL {right_dk} LIMIT {lim}{off}) z"
        return FuzzCase(idx, "setop_limit_prefix", lq, dk, ("u",), True)

    if kind == "nested_outer_alias":
        outer = "SELECT t.k AS p, t.id AS q FROM t WHERE false"
        if rng.random() < 0.5:
            inner_op = rng.choice(["UNION", "INTERSECT", "EXCEPT"])
            inner = (
                f"SELECT t.k, t.id FROM t WHERE t.id <= 20 {inner_op} "
                f"SELECT * FROM (SELECT t.k, t.id FROM t WHERE t.id <= 15) s1"
            )
            lq = f"SELECT COUNT(*) AS n FROM ({outer} UNION ALL ({inner})) s"
            dk = lq
        else:
            in_lq_ord, in_dk_ord = duck_order([("k", "DESC"), ("id", "DESC")])
            lim = rng.choice([1, 5])
            lq_inner = (
                f"SELECT t.k, t.id FROM t WHERE t.id <= 25 UNION ALL "
                f"SELECT * FROM (SELECT t.k, t.id FROM t WHERE false) s1 {in_lq_ord} LIMIT {lim}"
            )
            dk_inner = (
                f"SELECT t.k, t.id FROM t WHERE t.id <= 25 UNION ALL "
                f"SELECT * FROM (SELECT t.k, t.id FROM t WHERE false) s1 {in_dk_ord} LIMIT {lim}"
            )
            lq_ord, dk_ord = duck_order([("p", "ASC"), ("q", "ASC")])
            lq = f"({outer} UNION ALL ({lq_inner})) {lq_ord}"
            dk = f"({outer} UNION ALL ({dk_inner})) {dk_ord}"
        return FuzzCase(idx, "setop_nested_alias", lq, dk, ("t",), True)

    # distinct_star_union: `SELECT DISTINCT *` over UNION ALL (including empty derived-table left)
    where_empty = " WHERE false" if rng.random() < 0.5 else ""
    inner = (
        f"SELECT * FROM (SELECT t.k, t.g FROM t WHERE t.id <= 25) s1{where_empty} "
        f"UNION ALL SELECT u.k AS p, u.id AS q FROM u WHERE u.uid <= 20"
    )
    if rng.random() < 0.5:
        lq = f"SELECT COUNT(*) AS n FROM (SELECT DISTINCT * FROM ({inner}) s) d"
        dk = lq
    else:
        lq_ord, dk_ord = duck_order([("k", "ASC"), ("g", "ASC")])
        lq = f"SELECT DISTINCT * FROM ({inner}) s {lq_ord}"
        dk = f"SELECT DISTINCT * FROM ({inner}) s {dk_ord}"
    return FuzzCase(idx, "setop_distinct_star", lq, dk, ("t", "u"), True)


def gen_datetime_and_strings(idx: int, rng: random.Random) -> FuzzCase:
    lq_ord, dk_ord = duck_order([("id", "ASC")])
    if rng.random() < 0.6:
        unit = rng.choice([
            "second", "seconds", "minute", "minutes", "hour", "hours",
            "day", "days", "week", "weeks", "month", "months",
            "quarter", "quarters", "year", "years",
        ])
        fn = rng.choice(["date_part", "date_trunc", "date_add", "date_diff"])
        if fn == "date_part":
            lq = f"SELECT id, DATE_PART('{unit}', ts) AS p FROM t WHERE ts IS NOT NULL {lq_ord}"
            dk = f"SELECT id, CAST(DATE_PART('{unit}', ts) AS DOUBLE) AS p FROM t WHERE ts IS NOT NULL {dk_ord}"
        elif fn == "date_trunc":
            # Compare epoch seconds of truncated timestamp to avoid RFC3339 string format diffs
            lq = f"SELECT id, TO_UNIXTIME(DATE_TRUNC('{unit}', ts)) AS ep FROM t WHERE ts IS NOT NULL {lq_ord}"
            dk = f"SELECT id, CAST(EPOCH(DATE_TRUNC('{unit}', ts)) AS BIGINT) AS ep FROM t WHERE ts IS NOT NULL {dk_ord}"
        elif fn == "date_add":
            amt = rng.choice([-2, 0, 1, 3])
            lq = f"SELECT id, TO_UNIXTIME(DATE_ADD('{unit}', {amt}, ts)) AS ep FROM t WHERE ts IS NOT NULL {lq_ord}"
            dk = (
                f"SELECT id, CAST(EPOCH(ts + INTERVAL ({amt}) {unit.upper()}) AS BIGINT) AS ep "
                f"FROM t WHERE ts IS NOT NULL {dk_ord}"
            )
        else:
            diff_unit = rng.choice(["second", "seconds", "minute", "minutes", "hour", "hours", "day", "days", "week", "weeks"])
            # DuckDB `date_diff` counts unit boundaries crossed; elapsed whole units match `TRUNC(EPOCH(end-start)/unit_secs)`.
            secs_map = {"second": 1, "seconds": 1, "minute": 60, "minutes": 60, "hour": 3600, "hours": 3600, "day": 86400, "days": 86400, "week": 604800, "weeks": 604800}
            div = secs_map[diff_unit]
            lq = f"SELECT id, DATE_DIFF('{diff_unit}', '2024-03-01T00:00:00Z', ts) AS d FROM t WHERE ts IS NOT NULL {lq_ord}"
            dk = f"SELECT id, CAST(TRUNC(EPOCH(ts - TIMESTAMPTZ '2024-03-01 00:00:00+00') / {div}) AS BIGINT) AS d FROM t WHERE ts IS NOT NULL {dk_ord}"
        return FuzzCase(idx, f"datetime_{fn}", lq, dk, ("t",), True)

    sel = [
        "id",
        "UPPER(s) AS u",
        "LOWER(s) AS l",
        "TRIM(s) AS tr",
        "REPLACE(s, 'a', 'X') AS rep",
        f"SUBSTRING(s, {rng.randint(-8, 8)}, {rng.randint(0, 7)}) AS sub",
        f"SUBSTRING(s, {rng.randint(-8, 8)}) AS rest",
        "CHAR_LENGTH(s) AS len",
    ]
    lq = f"SELECT {', '.join(sel)} FROM t {lq_ord}"
    dk = f"SELECT {', '.join(sel)} FROM t {dk_ord}"
    return FuzzCase(idx, "strings", lq, dk, ("t",), True)


def gen_logq_partiql_parity(idx: int, rng: random.Random) -> FuzzCase:
    """PartiQL-specific queries verified across all logq pipelines (not DuckDB)."""
    kind = rng.choice([
        "qstar_order_limit",
        "qstar_collision",
        "distinct_star",
        "left_join_star",
        "full_join_star",
        "missing_check",
        "approx_aggs",
        "millisecond_part",
        "group_as",
        "time_bucket_and_cast_ts",
    ])
    if kind == "qstar_order_limit":
        direction = rng.choice(["ASC", "DESC"])
        lim = rng.choice([1, 5, 15])
        sql = f"SELECT nested.* FROM n ORDER BY s {direction}, id ASC LIMIT {lim}"
        return FuzzCase(idx, "partiql_qstar_order", sql, None, ("n",), True)
    if kind == "qstar_collision":
        sql = "SELECT nested.*, 5, 9 FROM n ORDER BY id ASC LIMIT 20"
        return FuzzCase(idx, "partiql_qstar_collision", sql, None, ("n",), True)
    if kind == "distinct_star":
        sql = "SELECT DISTINCT * FROM d ORDER BY k ASC, g ASC, v ASC"
        return FuzzCase(idx, "partiql_distinct_star", sql, None, ("d",), True)
    if kind == "left_join_star":
        sql = "SELECT * FROM t LEFT JOIN u ON t.id = u.id ORDER BY t.id ASC, u.uid ASC LIMIT 30"
        return FuzzCase(idx, "partiql_left_join_star", sql, None, ("t", "u"), True)
    if kind == "full_join_star":
        sql = "SELECT * FROM t FULL OUTER JOIN u ON t.id = u.id ORDER BY t.id ASC, u.uid ASC LIMIT 30"
        return FuzzCase(idx, "partiql_full_join_star", sql, None, ("t", "u"), True)
    if kind == "missing_check":
        sql = "SELECT id, nested IS MISSING AS m, nested IS NULL AS nu FROM n ORDER BY id ASC"
        return FuzzCase(idx, "partiql_missing", sql, None, ("n",), True)
    if kind == "approx_aggs":
        sql = "SELECT k, APPROX_COUNT_DISTINCT(x) AS acd, APPROX_PERCENTILE(0.5) WITHIN GROUP (ORDER BY x) AS ap FROM t GROUP BY k ORDER BY k ASC"
        return FuzzCase(idx, "partiql_approx", sql, None, ("t",), True, allow_approx=True)
    if kind == "group_as":
        sql = "SELECT k, COUNT(*) AS n, g FROM t GROUP BY k GROUP AS g ORDER BY k ASC"
        return FuzzCase(idx, "partiql_group_as", sql, None, ("t",), True)
    if kind == "time_bucket_and_cast_ts":
        sql = "SELECT TIME_BUCKET('1 day', CAST(ts AS TIMESTAMP)) AS b, COUNT(*) AS n FROM t WHERE ts IS NOT NULL GROUP BY b ORDER BY b ASC"
        return FuzzCase(idx, "partiql_time_bucket", sql, None, ("t",), True)
    sql = "SELECT id, DATE_PART('millisecond', ts) AS ms FROM t WHERE ts IS NOT NULL ORDER BY id ASC"
    return FuzzCase(idx, "partiql_millisecond", sql, None, ("t",), True)


def rand_nested_predicate(rng: random.Random, prefix: str = "") -> str:
    p = f"{prefix}." if prefix else ""
    kind = rng.randrange(9)
    if kind == 0:
        op = rng.choice(["=", "<>", "<", "<=", ">", ">="])
        return f"{p}req.status {op} {rng.choice([200, 201, 404, 500])}"
    if kind == 1:
        op = rng.choice(["<", ">=", "="])
        return f"{p}resp.latency {op} {rng.choice([0.0, 1.25, 2.5, 5.0])}"
    if kind == 2:
        return f"{p}req.deep.code IS NULL" if rng.random() < 0.5 else f"{p}req.deep.code IS NOT NULL"
    if kind == 3:
        op = rng.choice(["=", "<>", ">"])
        return f"{p}req.deep.code {op} {rng.choice([-5, 0, 1, 5])}"
    if kind == 4:
        val = rng.choice(["'us'", "'eu'", "'ap'"])
        op = rng.choice(["=", "!="])
        return f"{p}client.region {op} {val}"
    if kind == 5:
        vals = rng.sample([200, 201, 404, 500], rng.randint(1, 3))
        neg = "NOT " if rng.random() < 0.35 else ""
        return f"{p}req.status {neg}IN ({', '.join(str(v) for v in vals)})"
    if kind == 6:
        pat = rng.choice(["'G%'", "'P%'", "'%T'"])
        op = rng.choice(["LIKE", "ILIKE"])
        return f"{p}req.method {op} {pat}"
    if kind == 7:
        return f"{p}client.vip = true" if rng.random() < 0.5 else f"{p}client.vip = false"
    return f"({p}req.status = 200 OR {p}client.region = 'eu')"


def rand_nested_where(rng: random.Random, prefix: str = "") -> str:
    n = rng.choice([0, 1, 1, 2])
    if n == 0:
        return ""
    if n == 1:
        pred = rand_nested_predicate(rng, prefix)
        if rng.random() < 0.25:
            pred = f"NOT ({pred})"
        return f"WHERE {pred}"
    comb = rng.choice(["AND", "OR"])
    return f"WHERE ({rand_nested_predicate(rng, prefix)}) {comb} ({rand_nested_predicate(rng, prefix)})"


def gen_nested_json(idx: int, rng: random.Random) -> FuzzCase:
    """Nested JSON queries covering 2/3-level paths, whole+leaf projection, and nested ORDER BY."""
    variant = rng.choice([
        "order_unprojected",
        "order_projected_unaliased",
        "order_aliased_by_raw_path",
        "whole_and_leaf",
        "expr_order",
        "groupby",
        "distinct_order",
        "cte_order",
        "join_order",
        "schemaless_order",
        "schemaless_whole_and_leaf",
        "schemaless_groupby",
    ])

    alias_mode = rng.choice(["none", "table_qual", "as_alias"])
    if alias_mode == "none":
        from_sql = "FROM j"
        p = ""
    elif alias_mode == "table_qual":
        from_sql = "FROM j"
        p = "j"
    else:
        from_sql = "FROM j AS q"
        p = "q"
    dot = f"{p}." if p else ""
    where_sql = rand_nested_where(rng, p)

    lim_sql = ""
    if rng.random() < 0.5:
        lim = rng.choice([0, 1, 5, 12, 25])
        off = rng.choice([0, 0, 2, 4])
        lim_sql = f"LIMIT {lim}" + (f" OFFSET {off}" if off else "")

    if variant == "order_unprojected":
        # ORDER BY nested path(s) NOT present in SELECT output (2- and 3-level paths).
        sel = rng.choice([
            f"{dot}id AS id",
            f"{dot}id AS id, {dot}client.region AS reg",
            f"{dot}id AS id, {dot}req.method AS m",
        ])
        sort_pool = [
            f"{dot}resp.latency",
            f"{dot}resp.bytes",
            f"{dot}req.status",
            f"{dot}req.deep.code",
            f"{dot}req.deep.tag",
        ]
        k1, k2 = rng.sample(sort_pool, 2)
        terms = [
            (k1, rng.choice(["ASC", "DESC"])),
            (k2, rng.choice(["ASC", "DESC"])),
            (f"{dot}id", "ASC"),
        ]
        lq_ord, dk_ord = duck_order(terms)
        lq = f"SELECT {sel} {from_sql} {where_sql} {lq_ord} {lim_sql}".strip()
        dk = f"SELECT {sel} {from_sql} {where_sql} {dk_ord} {lim_sql}".strip()
        return FuzzCase(idx, "nested_order_unproj", lq, dk, ("j",), True)

    if variant == "order_projected_unaliased":
        # Unaliased nested SELECT paths + ORDER BY the same or another nested path.
        sel_pool = [
            f"{dot}req.status",
            f"{dot}req.deep.code",
            f"{dot}resp.latency",
            f"{dot}client.region",
        ]
        chosen = [f"{dot}id"] + rng.sample(sel_pool, rng.randint(2, 3))
        order_col = rng.choice(sel_pool)
        terms = [(order_col, rng.choice(["ASC", "DESC"])), (f"{dot}id", "ASC")]
        lq_ord, dk_ord = duck_order(terms)
        lq = f"SELECT {', '.join(chosen)} {from_sql} {where_sql} {lq_ord} {lim_sql}".strip()
        dk = f"SELECT {', '.join(chosen)} {from_sql} {where_sql} {dk_ord} {lim_sql}".strip()
        return FuzzCase(idx, "nested_order_proj", lq, dk, ("j",), True)

    if variant == "order_aliased_by_raw_path":
        # Projected nested paths given different aliases, ordered by raw nested paths!
        sel = f"{dot}id AS id, {dot}req.status AS st, {dot}req.deep.code AS dc, {dot}resp.latency AS lat"
        order_choice = rng.choice([
            [(f"{dot}req.status", "DESC"), (f"{dot}req.deep.code", "ASC"), (f"{dot}id", "ASC")],
            [(f"{dot}resp.latency", "DESC"), (f"{dot}req.status", "ASC"), (f"{dot}id", "ASC")],
            [(f"{dot}req.deep.tag", "ASC"), (f"{dot}resp.bytes", "DESC"), (f"{dot}id", "ASC")],
        ])
        lq_ord, dk_ord = duck_order(order_choice)
        lq = f"SELECT {sel} {from_sql} {where_sql} {lq_ord} {lim_sql}".strip()
        dk = f"SELECT {sel} {from_sql} {where_sql} {dk_ord} {lim_sql}".strip()
        return FuzzCase(idx, "nested_order_aliased_raw", lq, dk, ("j",), True)

    if variant == "whole_and_leaf":
        # Project whole nested object alongside its flattened leaves + nested ORDER BY.
        sel = f"{dot}id AS id, {dot}req AS whole_req, {dot}req.status AS st, {dot}req.deep.code AS dc"
        sort_key = rng.choice([f"{dot}req.status", f"{dot}req.deep.code", f"{dot}resp.latency"])
        terms = [(sort_key, rng.choice(["ASC", "DESC"])), (f"{dot}id", "ASC")]
        lq_ord, dk_ord = duck_order(terms)
        lq = f"SELECT {sel} {from_sql} {where_sql} {lq_ord} {lim_sql}".strip()
        dk = f"SELECT {sel} {from_sql} {where_sql} {dk_ord} {lim_sql}".strip()
        return FuzzCase(idx, "nested_whole_leaf", lq, dk, ("j",), True)

    if variant == "expr_order":
        sel = (
            f"{dot}id AS id, COALESCE({dot}req.deep.code, -1) AS dc, "
            f"{dot}resp.latency * 2 AS lat2, UPPER({dot}client.region) AS ureg"
        )
        ord_expr = rng.choice([
            f"COALESCE({dot}req.deep.code, 0) + {dot}id",
            f"{dot}resp.bytes + {dot}id",
            f"{dot}req.deep.tag",
        ])
        terms = [(ord_expr, rng.choice(["ASC", "DESC"])), (f"{dot}id", "ASC")]
        lq_ord, dk_ord = duck_order(terms)
        lq = f"SELECT {sel} {from_sql} {where_sql} {lq_ord} {lim_sql}".strip()
        dk = f"SELECT {sel} {from_sql} {where_sql} {dk_ord} {lim_sql}".strip()
        return FuzzCase(idx, "nested_expr_order", lq, dk, ("j",), True)

    if variant == "groupby":
        gb_style = rng.choice(["single", "deep", "two_keys", "omitted_key"])
        having = rng.choice(["", "HAVING COUNT(*) >= 2", f"HAVING SUM({dot}resp.bytes) > 0"])
        if gb_style == "single":
            lq_ord, dk_ord = duck_order([("reg", "ASC")])
            sel = (
                f"{dot}client.region AS reg, COUNT(*) AS c, "
                f"SUM({dot}resp.bytes) AS sb, COUNT(DISTINCT {dot}req.status) AS cds"
            )
            lq = f"SELECT {sel} {from_sql} {where_sql} GROUP BY {dot}client.region {having} {lq_ord}".strip()
            dk = f"SELECT {sel} {from_sql} {where_sql} GROUP BY {dot}client.region {having} {dk_ord}".strip()
        elif gb_style == "deep":
            lq_ord, dk_ord = duck_order([("tag", "ASC")])
            sel = (
                f"{dot}req.deep.tag AS tag, COUNT(*) AS c, "
                f"MIN({dot}req.deep.code) AS mc, AVG({dot}resp.latency) AS al"
            )
            lq = f"SELECT {sel} {from_sql} {where_sql} GROUP BY {dot}req.deep.tag {having} {lq_ord}".strip()
            dk = f"SELECT {sel} {from_sql} {where_sql} GROUP BY {dot}req.deep.tag {having} {dk_ord}".strip()
        elif gb_style == "two_keys":
            lq_ord, dk_ord = duck_order([("st", "ASC"), ("reg", "ASC")])
            sel = f"{dot}req.status AS st, {dot}client.region AS reg, COUNT(*) AS c, SUM({dot}resp.bytes) AS sb"
            lq = f"SELECT {sel} {from_sql} {where_sql} GROUP BY {dot}req.status, {dot}client.region {having} {lq_ord}".strip()
            dk = f"SELECT {sel} {from_sql} {where_sql} GROUP BY {dot}req.status, {dot}client.region {having} {dk_ord}".strip()
        else:
            lq_ord, dk_ord = duck_order([(f"{dot}client.region", "ASC")])
            sel = f"COUNT(*) AS c, SUM({dot}resp.bytes) AS sb"
            lq = f"SELECT {sel} {from_sql} {where_sql} GROUP BY {dot}client.region {having} {lq_ord}".strip()
            dk = f"SELECT {sel} {from_sql} {where_sql} GROUP BY {dot}client.region {having} {dk_ord}".strip()
        return FuzzCase(idx, "nested_groupby", lq, dk, ("j",), True)

    if variant == "distinct_order":
        sel = f"{dot}req.status AS st, {dot}client.region AS reg, {dot}req.deep.tag AS tag"
        terms = [
            ("st", rng.choice(["ASC", "DESC"])),
            ("reg", rng.choice(["ASC", "DESC"])),
            ("tag", "ASC"),
        ]
        lq_ord, dk_ord = duck_order(terms)
        lq = f"SELECT DISTINCT {sel} {from_sql} {where_sql} {lq_ord} {lim_sql}".strip()
        dk = f"SELECT DISTINCT {sel} {from_sql} {where_sql} {dk_ord} {lim_sql}".strip()
        return FuzzCase(idx, "nested_distinct", lq, dk, ("j",), True)

    if variant == "cte_order":
        sort_key = rng.choice(["s.resp.latency", "s.req.deep.code", "s.req.status"])
        terms = [(sort_key, rng.choice(["ASC", "DESC"])), ("s.id", "ASC")]
        lq_ord, dk_ord = duck_order(terms)
        lq = (
            f"WITH s AS (SELECT id, req, resp FROM j WHERE id <= 36) "
            f"SELECT s.id AS id, s.req.status AS st, s.req.deep.tag AS tag FROM s {lq_ord} {lim_sql}"
        ).strip()
        dk = (
            f"WITH s AS (SELECT id, req, resp FROM j WHERE id <= 36) "
            f"SELECT s.id AS id, s.req.status AS st, s.req.deep.tag AS tag FROM s {dk_ord} {lim_sql}"
        ).strip()
        return FuzzCase(idx, "nested_cte_order", lq, dk, ("j",), True)

    if variant == "join_order":
        jt = rng.choice(["INNER JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL OUTER JOIN"])
        sel = "j.id AS jid, u.uid AS uid, j.req.status AS st, j.req.deep.code AS dc, u.v AS uv"
        sort_key = rng.choice(["j.resp.latency", "j.req.deep.code", "j.req.status"])
        terms = [(sort_key, rng.choice(["ASC", "DESC"])), ("jid", "ASC"), ("uid", "ASC")]
        lq_ord, dk_ord = duck_order(terms)
        lim = f"LIMIT {rng.choice([0, 5, 20])}" if rng.random() < 0.5 else ""
        lq = f"SELECT {sel} FROM j {jt} u ON j.id = u.id {lq_ord} {lim}".strip()
        dk = f"SELECT {sel} FROM j {jt} u ON j.id = u.id {dk_ord} {lim}".strip()
        return FuzzCase(idx, "nested_join_order", lq, dk, ("j", "u"), True)

    if variant == "schemaless_order":
        # Heterogeneous `n` (object/scalar/null/missing): unprojected & projected nested ORDER BY.
        direction = rng.choice(["ASC", "DESC"])
        sort_path = rng.choice(["nested.a", "nested.b", "nested.deep.v"])
        sub = rng.choice(["unproj", "proj", "missing_pred"])
        if sub == "unproj":
            sql = f"SELECT id, s FROM n ORDER BY {sort_path} {direction}, id ASC {lim_sql}".strip()
        elif sub == "proj":
            sql = f"SELECT id, nested.a, nested.deep.v FROM n ORDER BY {sort_path} {direction}, id ASC {lim_sql}".strip()
        else:
            sql = (
                f"SELECT id, nested.a AS a, nested.deep.v AS dv, nested.a IS MISSING AS am "
                f"FROM n WHERE nested.a IS NOT NULL OR nested IS MISSING "
                f"ORDER BY {sort_path} {direction}, id ASC {lim_sql}"
            ).strip()
        return FuzzCase(idx, "nested_schemaless_order", sql, None, ("n",), True)

    if variant == "schemaless_whole_and_leaf":
        direction = rng.choice(["ASC", "DESC"])
        sort_path = rng.choice(["nested.a", "nested.deep.v"])
        sql = f"SELECT id, nested AS whole, nested.a AS a, nested.deep.v AS dv FROM n ORDER BY {sort_path} {direction}, id ASC {lim_sql}".strip()
        return FuzzCase(idx, "nested_schemaless_whole", sql, None, ("n",), True)

    # schemaless_groupby
    sql = "SELECT nested.b AS b, COUNT(*) AS c, SUM(nested.a) AS sa, COUNT(nested.deep.v) AS cdv FROM n GROUP BY nested.b ORDER BY b ASC"
    return FuzzCase(idx, "nested_schemaless_groupby", sql, None, ("n",), True)


def gen_wide_batches(idx: int, rng: random.Random) -> FuzzCase:
    """Computed and nested columns over `b`, whose batches are large beside a tight budget."""
    variant = rng.choice(["topn_nested", "topn_computed", "full_sort", "groupby", "ungrouped", "distinct", "filter"])
    where_sql = rng.choice(["", "", f"WHERE g < {rng.randint(1, 7)}", f"WHERE o.d.x > {rng.randint(0, 45)}"])
    direction = rng.choice(["ASC", "DESC"])
    limit_sql = f"LIMIT {rng.choice([1, 20, 300, 2500])}" + rng.choice(["", "", f" OFFSET {rng.choice([3, 700])}"])
    if variant == "topn_nested":
        sel = rng.choice(["id, o", "id, o, msg", "id, g, o, f"])
        terms = [(rng.choice(["o.k", "o.v", "o.d.x"]), direction), ("id", "ASC")]
    elif variant == "topn_computed":
        sel = "id, id * 2 AS twice, UPPER(msg) AS up, o"
        terms = [(rng.choice(["up", "twice", "f", "o.d.y", "f + id"]), direction), ("id", "ASC")]
    elif variant == "full_sort":
        sel, limit_sql = "id, LOWER(msg) AS low, o", ""
        terms = [(rng.choice(["low", "o.k", "f"]), direction), ("id", "ASC")]
    elif variant == "filter":
        sel, limit_sql = "id, o, UPPER(msg) AS up, f * 2 AS f2", ""
        terms = [("id", "ASC")]
    elif variant == "distinct":
        sel, limit_sql = "DISTINCT UPPER(s) AS us, g, o.d.y AS y", rng.choice(["", "LIMIT 50"])
        terms = [("us", direction), ("g", "ASC"), ("y", "ASC")]
    else:
        aggs = "COUNT(*) AS c, MAX(UPPER(msg)) AS mu, MIN(o.v) AS mv, SUM(f) AS sf, COUNT(DISTINCT o.k) AS dk"
        if variant == "ungrouped":
            sql = f"SELECT {aggs} FROM b {where_sql}".strip()
            return FuzzCase(idx, "wide_ungrouped", sql, sql, ("b",), True)
        buckets = rng.choice([5, 900, 6000])
        having = rng.choice(["", "HAVING COUNT(*) > 1"])
        limit_sql = rng.choice(["", limit_sql])
        lq_ord, dk_ord = duck_order([(rng.choice(["c", "sf", "bucket"]), direction), ("bucket", "ASC")])
        head = f"SELECT id % {buckets} AS bucket, {aggs} FROM b {where_sql} GROUP BY id % {buckets} {having}"
        return FuzzCase(idx, "wide_groupby", f"{head} {lq_ord} {limit_sql}", f"{head} {dk_ord} {limit_sql}", ("b",), True)
    lq_ord, dk_ord = duck_order(terms)
    head = f"SELECT {sel} FROM b {where_sql}"
    return FuzzCase(idx, f"wide_{variant}", f"{head} {lq_ord} {limit_sql}", f"{head} {dk_ord} {limit_sql}", ("b",), True)


def gen_unnamed_columns(idx: int, rng: random.Random) -> FuzzCase:
    """Columns without an alias: logq calls the N-th SELECT item `_N`, and DuckDB is told to."""

    def select_lists(items: list[str]) -> tuple[str, str]:
        named = [item if item.isidentifier() else f'{item} AS "_{n}"' for n, item in enumerate(items, 1)]
        return ", ".join(items), ", ".join(named)

    where_sql = rand_where(rng)
    if rng.random() < 0.3:
        pool = ["x + 1", "UPPER(s)", "COALESCE(x, 0)", "f * 2", "k", "CASE WHEN x > 2 THEN 'hi' ELSE 'lo' END"]
        lq, dk = select_lists(rng.sample(pool, rng.randint(1, 4)) + ["id"])
        return FuzzCase(idx, "unnamed_scalar", f"SELECT {lq} FROM t {where_sql} ORDER BY id", f"SELECT {dk} FROM t {where_sql} ORDER BY id", ("t",), True)

    keys = rng.sample(["g + 1", "UPPER(k)", "x % 3", "s", "CASE WHEN x > 2 THEN 'hi' ELSE 'lo' END"], rng.randint(1, 3))
    aggregates = rng.sample(["COUNT(*)", "SUM(x)", "COUNT(*) + 1", "MAX(UPPER(s))", "MIN(f)", "COUNT(DISTINCT k)"], rng.randint(1, 3))
    selected = keys if rng.random() < 0.7 else rng.sample(keys, rng.randint(0, len(keys)))
    items = selected + aggregates
    if rng.random() < 0.6:
        rng.shuffle(items)
    lq, dk = select_lists(items)
    tail = f"FROM t {where_sql} GROUP BY {', '.join(rng.sample(keys, len(keys)))}"
    ordered = len(selected) == len(keys)
    lq_ord = dk_ord = ""
    if ordered:
        # Every key is selected, so ordering by their positions is total.
        lq_ord, dk_ord = duck_order([(str(items.index(key) + 1), rng.choice(["ASC", "DESC"])) for key in keys])
    return FuzzCase(idx, "unnamed_groupby", f"SELECT {lq} {tail} {lq_ord}".strip(), f"SELECT {dk} {tail} {dk_ord}".strip(), ("t",), ordered)


# GROUP BY expressions over `t` and `b`, with their types.
GROUP_EXPRESSIONS = {
    "t": [
        ("k", "text"),
        ("UPPER(k)", "text"),
        ("s || '-'", "text"),
        ("CASE WHEN x > 2 THEN 'hi' ELSE 'lo' END", "text"),
        ("g", "int"),
        ("g + 1", "int"),
        ("0 - x", "int"),
        ("COALESCE(x, 0)", "int"),
        ("x BETWEEN 0 AND 5", "bool"),
        ("f IS NULL", "bool"),
    ],
    "b": [
        ("g", "int"),
        ("id % 900", "int"),
        ("o.k", "int"),
        ("o.d.k", "int"),
        ("o.k % 50", "int"),
        ("UPPER(s)", "text"),
        ("LOWER(o.d.y)", "text"),
    ],
}

# Larger expressions over a key, without and with an aggregate.
KEY_IN_EXPRESSION = {
    "text": (["({}) || 'z'", "COALESCE({}, 'M')", "CASE WHEN ({}) = 'A' THEN 0 ELSE 1 END"], ["MAX({})"]),
    "int": (["({}) * -1", "COALESCE({}, 1)", "({}) % 2"], ["MIN({})", "COUNT(*) * 5 - ({})", "SUM(f) + ({})"]),
    "bool": (["NOT ({})", "({}) IS NULL", "CASE WHEN {} THEN 0 ELSE 1 END"], []),
}

# What SELECT DISTINCT can return in the place of a key, with its type.
MADE_OF_KEY = {
    "text": [("({}) || 'z'", "text"), ("CASE WHEN ({}) = 'A' THEN 0 ELSE 1 END", "int")],
    "int": [("({}) * -1", "int"), ("({}) % 2", "int")],
    "bool": [("NOT ({})", "bool")],
}

# Aggregates over `t` and `b`, with their types.
AGGREGATES = [
    ("COUNT(*)", "int"),
    ("COUNT(*) + 1", "int"),
    ("SUM(f)", "int"),
    ("MAX(UPPER(s))", "text"),
    ("MIN(f) * 2", "int"),
    ("COUNT(DISTINCT g)", "int"),
]

# HAVING conditions on an output column, and more of them on a key or an aggregate. `f IS NULL` can be
# a key, and then it is not a condition on an output column `f`.
OUTPUT_CONDITIONS = {
    "text": ["{} >= 'M'", "NOT ({} LIKE '%A%')"],
    "int": ["{} > 1", "{} BETWEEN 0 AND 4"],
    "bool": ["{}", "NOT {}"],
}
CONDITIONS = {
    "text": OUTPUT_CONDITIONS["text"] + ["{} IS NULL", "{} IN ('A', 'hi', 'a-')"],
    "int": OUTPUT_CONDITIONS["int"] + ["{} IS NOT NULL", "{} + 1 <> 3"],
    "bool": OUTPUT_CONDITIONS["bool"] + ["{} IS NULL"],
}


def spell(expr: str, table: str, rng: random.Random | None = None) -> str:
    """`expr` with the table before each column. With `rng`, as one might write it: with the table
    before some columns only, and function names in any case."""

    def column(match: re.Match[str]) -> str:
        return match[0] if rng and rng.random() < 0.7 else f"{table}.{match[0]}"

    def function(match: re.Match[str]) -> str:
        return rng.choice([match[0], match[0].lower(), match[0].title()]) if rng else match[0]

    expr = re.sub(r"(?<![\w.'])(id|k|g|x|f|s|o)(?![\w'(])", column, expr)
    return re.sub(r"\b[A-Z]+(?=\()", function, expr)


def gen_group_by_expressions(idx: int, rng: random.Random) -> FuzzCase:
    """GROUP BY expressions in SELECT, HAVING and ORDER BY: alone and inside larger ones, selected or
    not, written in other ways than in GROUP BY, and beside output columns that are called like a
    key or like a column inside one. SELECT DISTINCT is also used without GROUP BY, and some queries
    stand inside another one."""
    table = rng.choice(["t", "t", "t", "b"])
    keys = rng.sample(GROUP_EXPRESSIONS[table], rng.randint(1, 3 if table == "t" else 2))
    if table == "b" and rng.random() < 0.4:
        keys = rng.sample([("o.k", "int"), ("o.d.k", "int")], 2)
    columns = [expr for expr, _ in keys if expr.isidentifier()]
    distinct = rng.random() < 0.3
    # Of two columns with one name, logq returns the last, and DISTINCT compares only that one.
    may_repeat = not distinct and rng.random() < 0.3
    grouped = not distinct or rng.random() < 0.7
    selected = keys if rng.random() < 0.5 else rng.sample(keys, rng.randint(int(distinct), len(keys)))
    own_columns = [expr for expr, _ in selected if expr in columns]
    if distinct:
        made = [rng.choice(MADE_OF_KEY[kind]) for _, kind in selected]
        selected = [
            (form.format(expr), made_kind) if rng.random() < 0.4 else (expr, kind)
            for (expr, kind), (form, made_kind) in zip(selected, made)
        ]

    # SELECT items as (expression, type, name or None), some named like an input column. A selected
    # expression is named like a key only if the list uses that key too, under another name: without a
    # schema, `GROUP BY k` would mean the expression.
    inputs = ["id", "k", "g", "x", "f", "s", "b"] if table == "t" else ["id", "k", "g", "s", "f", "msg", "o"]
    names = [name for name in rng.sample(inputs, len(inputs)) if name not in columns]
    names += own_columns
    items = [(expr, kind, rng.choice([None, f"key{n}", names.pop()])) for n, (expr, kind) in enumerate(selected)]
    taken = [name or expr.split(".")[-1] for expr, _, name in items]
    items = [
        (expr, kind, f"own{n}" if name == expr or name is None and taken.count(implied) > 1 and not may_repeat else name)
        for n, ((expr, kind, name), implied) in enumerate(zip(items, taken))
    ]
    if grouped:
        taken = [name or expr.split(".")[-1] for expr, _, name in items]
        names = [name for name in names + columns if name not in taken]
        repeatable = [name for name in taken if may_repeat and name.isidentifier()]
        for n, (expr, kind) in enumerate(rng.sample(AGGREGATES, rng.randint(int(not selected), 2))):
            items.append((expr, kind, rng.choice([None, f"agg{n}", names.pop(), *repeatable])))
        if rng.random() < 0.5:
            rng.shuffle(items)
    if may_repeat and rng.random() < 0.3:
        items[:2] = [(expr, kind, "twice") for expr, kind, _ in items[:2]]
    paths = [expr.split(".")[-1] if expr.replace(".", "").isidentifier() else None for expr, _, _ in items]
    output = [name or path or f"_{n}" for n, ((_, _, name), path) in enumerate(zip(items, paths), 1)]
    repeated = [name for name in output if output.count(name) > 1]
    lq_items = [spell(expr, table, rng) + (f" AS {name}" if name else "") for expr, _, name in items]
    dk_items = [
        f"{expr} AS {name}" if name else expr if expr.replace(".", "").isidentifier() else f'{expr} AS "_{n}"'
        for n, (expr, _, name) in enumerate(items, 1)
    ]

    # Each key is a term by itself, so the order is total. DISTINCT sorts by what it returns, unless
    # it returns every key, which makes a row of every group.
    whole_groups = grouped and (not distinct or all(key in selected for key in keys))
    positions = {expr: str(n) for n, (expr, _, _) in enumerate(items, 1)}
    terms = []
    for expr, kind in keys if whole_groups else [(expr, kind) for expr, kind, _ in items]:
        if rng.random() < 0.4:
            scalar, with_aggregate = KEY_IN_EXPRESSION[kind]
            terms.append(rng.choice(scalar + with_aggregate if whole_groups else scalar).format(expr))
        if expr in positions and rng.random() < 0.2:
            expr = positions[expr]
        elif expr in [name for _, _, name in items]:
            # By itself, this name is the output column, which is not the key.
            expr = f"{expr} || ''" if kind == "text" else f"{expr} + 0"
        terms.append(expr)
    terms = [(spell(term, table, rng), term) for term in terms]
    if rng.random() < 0.2:
        # Any column by its position, even if a later one has its name.
        terms.insert(rng.randint(0, len(terms)), (str(rng.randint(1, len(items))),) * 2)
    aliases = [name for _, _, name in items if name and name not in repeated]
    if aliases and rng.random() < 0.3:
        # An output column by its name, even if that is a key's.
        terms.insert(rng.randint(0, len(terms)), (rng.choice(aliases),) * 2)
    terms = [(*term, rng.choice(["ASC", "DESC"])) for term in terms]
    lq_ord, _ = duck_order([(term, direction) for term, _, direction in terms])
    _, dk_ord = duck_order([(term, direction) for _, term, direction in terms])

    # An output column by its name, unless that is a key's. DuckDB reads any other name as the output
    # column, even inside a GROUP BY expression, so there a key's columns come with their table.
    conditions = []
    for expr, kind in rng.sample(keys + AGGREGATES, rng.randint(0, 2) if grouped else 0):
        condition = rng.choice(CONDITIONS[kind]).format("({})")
        conditions.append((condition.format(spell(expr, table, rng)), condition.format(spell(expr, table))))
    implied = [path for (_, _, name), path in zip(items, paths) if not name]
    outputs = {name: kind for _, kind, name in items if name and name not in columns + implied}
    if grouped and outputs and rng.random() < 0.3:
        name, kind = rng.choice(list(outputs.items()))
        conditions.append((rng.choice(OUTPUT_CONDITIONS[kind]).format(name),) * 2)
    connective = rng.choice([" AND ", " OR "])
    lq_having, dk_having = (
        "HAVING " + connective.join(condition[side] for condition in conditions) if conditions else ""
        for side in (0, 1)
    )

    group_by = [
        (positions[expr],) * 2 if expr in positions and rng.random() < 0.2 else (spell(expr, table, rng), expr)
        for expr, _ in rng.sample(keys, len(keys))
    ]
    lq_group, dk_group = (
        "GROUP BY " + ", ".join(key[side] for key in group_by) if grouped else "" for side in (0, 1)
    )
    where_sql = rand_where(rng) if table == "t" else rng.choice(["", f"WHERE g < {rng.randint(1, 7)}"])
    limit_sql = rng.choice(["", f"LIMIT {rng.choice([1, 3, 10, 200])}"]) + rng.choice(["", f" OFFSET {rng.choice([1, 5])}"])
    head = "SELECT DISTINCT" if distinct else "SELECT"
    lq = f"{head} {', '.join(lq_items)} FROM {table} {where_sql} {lq_group} {lq_having} {lq_ord} {limit_sql}"
    dk = f"{head} {', '.join(dk_items)} FROM {table} {where_sql} {dk_group} {dk_having} {dk_ord} {limit_sql}"
    if rng.random() < 0.75:
        # Python keeps a repeated name where it first stands, logq where it last does.
        return FuzzCase(idx, "groupby_expr", lq, dk, (table,), True, check_col_order=not repeated)
    # A query around it sees the same names. DuckDB numbers the columns instead.
    last = sorted({name: n for n, name in enumerate(output, 1)}.items(), key=lambda column: column[1])
    numbered = ", ".join(f"c{n}" for n in range(1, len(items) + 1))
    lq = rng.choice([
        f"SELECT * FROM ({lq}) AS inside",
        f"SELECT {', '.join(f'inside.{name}' for name, _ in last)} FROM ({lq}) AS inside",
        f"WITH inside AS ({lq}) SELECT {', '.join(name for name, _ in last)} FROM inside",
    ])
    dk_items = ", ".join(f'inside.c{n} AS "{name}"' for name, n in last)
    dk = f"SELECT {dk_items} FROM ({dk}) AS inside({numbered})"
    return FuzzCase(idx, "groupby_expr_inside", lq, dk, (table,), False)


def generate_cases(n: int, seed: int) -> list[FuzzCase]:
    rng = random.Random(seed)
    generators = [
        (gen_single_table, 18),
        (gen_groupby, 20),
        (gen_join, 14),
        (gen_nested_json, 16),
        (gen_derived_and_cte, 10),
        (gen_subquery, 8),
        (gen_setop, 5),
        (gen_datetime_and_strings, 5),
        (gen_logq_partiql_parity, 4),
        (gen_wide_batches, 8),
        (gen_unnamed_columns, 6),
        (gen_group_by_expressions, 8),
    ]
    funcs = [f for f, _ in generators]
    weights = [w for _, w in generators]
    cases = [rng.choices(funcs, weights=weights, k=1)[0](i, rng) for i in range(n)]
    # Every 16th query is a comma join, from random numbers of its own: the others of a seed stay as they
    # were before there were any.
    joins = random.Random(f"comma joins {seed}")
    for i in range(7, n, 16):
        cases[i] = gen_comma_join(i, joins)
    return cases


DEFAULT_SUBPROCESS_TIMEOUT = 30.0
CANONICAL_INT_RE = re.compile(r"^-?(?:0|[1-9][0-9]*)$")


def parse_json_arrays(text: str) -> list[list[dict[str, Any]]]:
    """Decode one or more concatenated JSON arrays emitted by DuckDB `-json`."""
    decoder = json.JSONDecoder()
    arrays: list[list[dict[str, Any]]] = []
    pos = 0
    length = len(text)
    while pos < length:
        while pos < length and text[pos].isspace():
            pos += 1
        if pos >= length:
            break
        obj, end = decoder.raw_decode(text, pos)
        if not isinstance(obj, list):
            raise json.JSONDecodeError("expected JSON array", text, pos)
        arrays.append(obj)
        pos = end
    return arrays


def run_duckdb(
    duckdb_bin: str,
    db_path: Path,
    sql: str,
    timeout: float = DEFAULT_SUBPROCESS_TIMEOUT,
) -> tuple[bool, tuple[list[dict[str, Any]], frozenset[str]] | str]:
    duck_env = os.environ.copy()
    duck_env["TZ"] = "UTC"
    body = sql.strip().rstrip(";").strip()
    script = f"DESCRIBE ({body});\n{body};"
    try:
        proc = subprocess.run(
            [duckdb_bin, str(db_path), "-readonly", "-json", "-c", script],
            capture_output=True,
            text=True,
            env=duck_env,
            timeout=timeout,
            check=False,
        )
    except subprocess.TimeoutExpired:
        return False, f"DuckDB timed out after {timeout:.1f}s"
    if proc.returncode != 0:
        return False, proc.stderr.strip()
    out = proc.stdout.strip()
    if not out:
        return True, ([], frozenset())
    try:
        arrays = parse_json_arrays(out)
    except json.JSONDecodeError as exc:
        return False, f"invalid DuckDB JSON ({exc}): {out[:200]!r}"
    if not arrays:
        return True, ([], frozenset())
    desc_rows = arrays[0]
    col_types = {row["column_name"]: row["column_type"] for row in desc_rows if "column_name" in row}
    hugeint_cols = frozenset(name for name, typ in col_types.items() if typ in ("HUGEINT", "UHUGEINT"))
    rows = arrays[1] if len(arrays) >= 2 else []
    return True, (rows, hugeint_cols)


def run_logq(
    logq_bin: str,
    datasets: dict[str, Path],
    case: FuzzCase,
    pipeline: str,
    timeout: float = DEFAULT_SUBPROCESS_TIMEOUT,
) -> tuple[bool, list[dict[str, Any]] | str]:
    env = os.environ.copy()
    env.pop("LOGQ_STDIN_ROW_READER", None)
    args = [logq_bin, "query", "--output", "json"]
    stdin_bytes: bytes | None = None

    if pipeline == "batch1":
        args += ["--threads", "1"]
    elif pipeline == "batch4":
        args += ["--threads", "4"]
        env["LOGQ_PARALLEL_SCAN_MIN_BYTES"] = "1"
    elif pipeline == "budget":
        threads, budget = BUDGETS[case.idx % len(BUDGETS)]
        args += ["--threads", threads, "--max-memory", case.budget or budget]
        env["LOGQ_PARALLEL_SCAN_MIN_BYTES"] = "1"
    elif pipeline == "spill":
        args += ["--threads", "2", "--max-memory", case.budget or "256KiB"]
        env["LOGQ_SPILL_GROUP_ROWS"] = "4"
        env["LOGQ_SPILL_JOIN_ROWS"] = "4"
        env["LOGQ_SPILL_DISTINCT_ROWS"] = "4"
        env["LOGQ_SPILL_SETOP_ROWS"] = "4"
        env["LOGQ_SORT_RUN_ROWS"] = "4"
        env["LOGQ_SORT_FAN_IN"] = "2"
    elif pipeline == "row":
        args += ["--threads", "1"]
        env["LOGQ_STDIN_ROW_READER"] = "1"
    else:
        raise ValueError(f"unknown pipeline {pipeline}")

    # Feed table 0 via stdin whenever running the `row` pipeline (including CTEs, joins,
    # derived tables, and set operations, via logq's multi-read stdin spool + ForceRowGuard).
    use_stdin_for_first = pipeline == "row"
    for idx_t, name in enumerate(case.tables):
        if use_stdin_for_first and idx_t == 0:
            args += ["--table", f"{name}:jsonl=stdin"]
            stdin_bytes = datasets[name].read_bytes()
        else:
            args += ["--table", f"{name}:jsonl={datasets[name]}"]
    args.append(case.logq_sql)

    try:
        proc = subprocess.run(
            args,
            input=stdin_bytes,
            capture_output=True,
            env=env,
            timeout=timeout,
            check=False,
        )
    except subprocess.TimeoutExpired:
        return False, f"logq timed out after {timeout:.1f}s"
    if proc.returncode != 0:
        return False, proc.stderr.decode("utf-8", errors="replace").strip()
    raw = proc.stdout.decode("utf-8").strip()
    if not raw:
        return True, []
    try:
        return True, json.loads(raw)
    except json.JSONDecodeError as exc:
        return False, f"invalid logq JSON ({exc}): {raw[:200]!r}"


def norm_val(v: Any) -> Any:
    """One form for the values that DuckDB and logq spell differently: an integral double is the
    integer it holds. Integers stay integers: as doubles they would lose their last digits."""
    if v is None or isinstance(v, (bool, int)):
        return v
    if isinstance(v, float):
        if math.isnan(v):
            return ("NaN",)
        if v.is_integer() and abs(v) < 2**53:
            return int(v)
    return v


def strict_values_equal(a: Any, b: Any, approx: bool = False) -> bool:
    """Strict equality among logq pipelines: preserves Int vs Float, -0.0 vs 0.0, and NaN vs string."""
    if type(a) is not type(b):
        return False
    if a is None or isinstance(a, (bool, int, str)):
        return a == b
    if isinstance(a, float):
        if math.isnan(a) and math.isnan(b):
            return True
        if math.isnan(a) or math.isnan(b):
            return False
        if approx:
            return math.isclose(a, b, rel_tol=1e-2, abs_tol=1e-2)
        if a == 0.0 and b == 0.0:
            return math.copysign(1.0, a) == math.copysign(1.0, b)
        return a == b
    if isinstance(a, list):
        return len(a) == len(b) and all(strict_values_equal(x, y, approx=approx) for x, y in zip(a, b))
    if isinstance(a, dict):
        return list(a.keys()) == list(b.keys()) and all(
            strict_values_equal(a[k], b[k], approx=approx) for k in a
        )
    return a == b


# Up to this magnitude every integer is a binary64 value.
EXACT_DOUBLE_INT = 2**53


def is_int(v: Any) -> bool:
    return isinstance(v, int) and not isinstance(v, bool)


def is_number(v: Any) -> bool:
    return is_int(v) or (isinstance(v, float) and not math.isnan(v))


def numbers_equal(a: int | float, b: int | float, approx: bool = False) -> bool:
    """Compare a number of DuckDB with a number of logq.

    Integers are exact on both sides (BIGINT and HUGEINT there, Int64 here), so two of them are
    equal or they are not: under a tolerance a COUNT or SUM that is one off passes from 10**9 up.
    A double that holds an integer of up to 2**53 is that integer, whichever side returned it
    (`round` is DOUBLE in DuckDB). Only what a double may have rounded keeps a tolerance.
    """
    if approx:
        return math.isclose(a, b, rel_tol=1e-2, abs_tol=1e-2)
    if is_int(a) and is_int(b):
        return a == b
    if is_int(a) or is_int(b):
        integral = all(is_int(v) or v.is_integer() for v in (a, b))
        if integral and abs(a) <= EXACT_DOUBLE_INT and abs(b) <= EXACT_DOUBLE_INT:
            return a == b
    return math.isclose(a, b, rel_tol=1e-9, abs_tol=1e-9)


def values_equal(a: Any, b: Any, approx: bool = False, allow_hugeint_str: bool = False) -> bool:
    # DuckDB `-json` serializes top-level HUGEINT/UHUGEINT columns (e.g. SUM(BIGINT)) as canonical
    # decimal strings. Restrict coercion to canonical integer spellings on HUGEINT columns only.
    if allow_hugeint_str and isinstance(a, str) and is_int(b) and CANONICAL_INT_RE.match(a):
        if numbers_equal(int(a), b, approx):
            return True
    if isinstance(a, dict) and isinstance(b, dict):
        return list(a.keys()) == list(b.keys()) and all(
            values_equal(a[k], b[k], approx=approx, allow_hugeint_str=allow_hugeint_str) for k in a
        )
    if isinstance(a, list) and isinstance(b, list):
        return len(a) == len(b) and all(
            values_equal(x, y, approx=approx, allow_hugeint_str=allow_hugeint_str) for x, y in zip(a, b)
        )
    if is_number(a) and is_number(b):
        return numbers_equal(a, b, approx)
    na, nb = norm_val(a), norm_val(b)
    if type(na) is bool or type(nb) is bool:
        return type(na) is type(nb) and na == nb
    return na == nb


def row_sort_key(
    row: dict[str, Any],
    hugeint_cols: frozenset[str] | set[str] = frozenset(),
) -> tuple[Any, ...]:
    def key_item(col: str, v: Any) -> tuple[int, Any]:
        if col in hugeint_cols and isinstance(v, str) and CANONICAL_INT_RE.match(v):
            return (2, int(v))
        nv = norm_val(v)
        if nv is None:
            return (0, 0)
        if isinstance(nv, bool):
            return (1, int(nv))
        if isinstance(nv, (int, float)):
            # Python orders an integer and a double by their exact values: as doubles, two large
            # integers would tie and pair the rows by the order they came in.
            return (2, nv)
        if isinstance(nv, str):
            return (3, nv)
        return (4, json.dumps(nv, sort_keys=True))

    return tuple((k, key_item(k, v)) for k, v in row.items())


def compare_results(
    expected: list[dict[str, Any]],
    actual: list[dict[str, Any]],
    case: FuzzCase,
    from_duckdb: bool = False,
    hugeint_cols: frozenset[str] | set[str] = frozenset(),
) -> str | None:
    if len(expected) != len(actual):
        return f"row count mismatch: expected {len(expected)}, got {len(actual)}"
    exp_hugeint = hugeint_cols if from_duckdb else frozenset()
    exp_rows = expected if case.ordered else sorted(expected, key=lambda r: row_sort_key(r, hugeint_cols=exp_hugeint))
    act_rows = actual if case.ordered else sorted(actual, key=lambda r: row_sort_key(r))
    for row_i, (er, ar) in enumerate(zip(exp_rows, act_rows)):
        ek, ak = list(er.keys()), list(ar.keys())
        if case.check_col_names and case.check_col_order and ek != ak:
            return f"row {row_i} column order/names mismatch: expected {ek}, got {ak}"
        if case.check_col_names and set(ek) != set(ak):
            return f"row {row_i} column names mismatch: expected {ek}, got {ak}"
        for k in ek:
            if from_duckdb:
                eq = values_equal(er[k], ar[k], approx=case.allow_approx, allow_hugeint_str=(k in hugeint_cols))
            else:
                eq = strict_values_equal(er[k], ar[k], approx=case.allow_approx)
            if not eq:
                return f"row {row_i} col `{k}` mismatch: expected {er[k]!r}, got {ar[k]!r}\n  exp={er}\n  act={ar}"
    return None


def check_case(
    case: FuzzCase,
    logq_bin: str,
    duckdb_bin: str | None,
    db_path: Path | None,
    datasets: dict[str, Path],
    pipelines: tuple[str, ...],
    timeout: float = DEFAULT_SUBPROCESS_TIMEOUT,
) -> tuple[int, str | None]:
    duck_rows: list[dict[str, Any]] | None = None
    duck_hugeint_cols: frozenset[str] = frozenset()
    if case.duckdb_sql is not None and duckdb_bin is not None and db_path is not None:
        ok, res = run_duckdb(duckdb_bin, db_path, case.duckdb_sql, timeout=timeout)
        if not ok:
            return case.idx, f"[case {case.idx} {case.family}] DuckDB oracle failed: {res}\n  sql: {case.duckdb_sql}"
        assert isinstance(res, tuple)
        duck_rows, duck_hugeint_cols = res

    ref_pipe = pipelines[0]
    ok, ref_res = run_logq(logq_bin, datasets, case, ref_pipe, timeout=timeout)
    if not ok:
        return case.idx, (
            f"[case {case.idx} {case.family}] logq ({ref_pipe}) failed: {ref_res}\n"
            f"  logq_sql:   {case.logq_sql}\n"
            f"  duckdb_sql: {case.duckdb_sql}"
        )
    assert isinstance(ref_res, list)
    if duck_rows is not None:
        diff = compare_results(duck_rows, ref_res, case, from_duckdb=True, hugeint_cols=duck_hugeint_cols)
        if diff is not None:
            return case.idx, (
                f"[case {case.idx} {case.family}] logq ({ref_pipe}) diverged from duckdb: {diff}\n"
                f"  logq_sql:   {case.logq_sql}\n"
                f"  duckdb_sql: {case.duckdb_sql}"
            )

    for pipe in pipelines[1:]:
        ok, res = run_logq(logq_bin, datasets, case, pipe, timeout=timeout)
        if not ok:
            return case.idx, (
                f"[case {case.idx} {case.family}] logq ({pipe}) error vs logq/{ref_pipe}: {res}\n"
                f"  logq_sql:   {case.logq_sql}\n"
                f"  duckdb_sql: {case.duckdb_sql}"
            )
        assert isinstance(res, list)
        # Strict logq-to-logq parity (Int vs Float, -0.0 vs 0.0, NaN vs string).
        diff = compare_results(ref_res, res, case, from_duckdb=False)
        if diff is not None:
            return case.idx, (
                f"[case {case.idx} {case.family}] logq ({pipe}) diverged from logq/{ref_pipe}: {diff}\n"
                f"  logq_sql:   {case.logq_sql}\n"
                f"  duckdb_sql: {case.duckdb_sql}"
            )
    return case.idx, None


def newest_source_mtime(root: Path) -> float:
    newest = 0.0
    for candidate in (root / "Cargo.toml", root / "Cargo.lock"):
        if candidate.exists():
            newest = max(newest, candidate.stat().st_mtime)
    src_dir = root / "src"
    if src_dir.exists():
        for path in src_dir.rglob("*.rs"):
            newest = max(newest, path.stat().st_mtime)
    return newest


def warn_if_binary_stale(bin_path: Path, root: Path = ROOT) -> None:
    if not bin_path.exists():
        return
    bin_mtime = bin_path.stat().st_mtime
    src_mtime = newest_source_mtime(root)
    if src_mtime > bin_mtime:
        print(
            f"warning: logq binary {bin_path} is older than src/ or Cargo.toml; "
            f"rebuild (`cargo build --release` or pass `--logq`) to test current sources",
            file=sys.stderr,
        )


def main() -> int:
    parser = argparse.ArgumentParser(description="DuckDB differential fuzzer for logq")
    parser.add_argument("--queries", type=int, default=500, help="Number of randomized queries to run")
    parser.add_argument("--seed", type=int, default=42, help="PRNG seed")
    parser.add_argument("--jobs", type=int, default=min(8, os.cpu_count() or 4), help="Parallel worker count")
    parser.add_argument("--max-failures", type=int, default=10, help="Stop reporting after N failures")
    parser.add_argument(
        "--timeout",
        type=float,
        default=DEFAULT_SUBPROCESS_TIMEOUT,
        help="Per-query subprocess timeout in seconds",
    )
    parser.add_argument("--logq", type=str, default=None, help="Path to logq binary")
    parser.add_argument("--duckdb", type=str, default=None, help="Path to duckdb CLI binary")
    parser.add_argument(
        "--pipelines",
        type=str,
        default="batch1,batch4,spill,budget,row",
        help="Comma-separated logq pipelines (batch1,batch4,spill,budget,row)",
    )
    args = parser.parse_args()

    logq_bin = args.logq
    if logq_bin is None:
        release = ROOT / "target" / "release" / "logq"
        debug = ROOT / "target" / "debug" / "logq"
        if release.exists() and debug.exists():
            logq_bin = str(release if release.stat().st_mtime >= debug.stat().st_mtime else debug)
        else:
            logq_bin = str(release if release.exists() else debug)
    if not Path(logq_bin).exists():
        print(f"error: logq binary not found at {logq_bin} (run `cargo build --release`)", file=sys.stderr)
        return 2
    warn_if_binary_stale(Path(logq_bin))

    duckdb_bin = args.duckdb or shutil.which("duckdb") or ("/opt/homebrew/bin/duckdb" if Path("/opt/homebrew/bin/duckdb").exists() else None)
    if duckdb_bin is None:
        print("error: duckdb CLI not found on PATH or /opt/homebrew/bin/duckdb", file=sys.stderr)
        return 2

    pipelines = tuple(p.strip() for p in args.pipelines.split(",") if p.strip())
    t0 = time.monotonic()

    with tempfile.TemporaryDirectory(prefix="logq_duckdb_fuzz_") as tmp:
        tmpdir = Path(tmp)
        datasets = make_datasets(tmpdir, args.seed)
        db_path = tmpdir / "oracle.duckdb"
        init_duckdb(duckdb_bin, db_path, datasets)
        cases = generate_cases(args.queries, args.seed)

        failures: list[str] = []
        family_counts: dict[str, int] = {}
        for c in cases:
            family_counts[c.family] = family_counts.get(c.family, 0) + 1

        with ThreadPoolExecutor(max_workers=args.jobs) as pool:
            futs = [
                pool.submit(check_case, case, logq_bin, duckdb_bin, db_path, datasets, pipelines, args.timeout)
                for case in cases
            ]
            for fut in as_completed(futs):
                _, err = fut.result()
                if err is not None:
                    failures.append(err)
                    if len(failures) <= args.max_failures:
                        print(err, file=sys.stderr)

    elapsed = time.monotonic() - t0
    top_families = ", ".join(f"{k}={v}" for k, v in sorted(family_counts.items()))
    print(
        f"duckdb_diff_fuzz: {args.queries} queries x {len(pipelines)} pipelines "
        f"(seed={args.seed}, {elapsed:.1f}s) -> {args.queries - len(failures)} passed, {len(failures)} failed\n"
        f"  families: {top_families}"
    )
    if failures:
        if len(failures) > args.max_failures:
            print(f"... and {len(failures) - args.max_failures} more failures", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
