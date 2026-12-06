# End-to-end benchmarks

These benchmarks compare complete command-line invocations, including startup,
JSONL parsing, query execution, and result formatting. They are intended to make
performance work reproducible and to identify gaps, not to claim that the tools
have identical goals or execution models.

See [the 2026-09-05 implementation and measurements](performance/2026-09-05-results.md)
for later results, thread controls and memory tradeoffs. Additional September 5
reports cover [expanded workloads](performance/2026-09-05-expansion.md) and
[operator/file-pipeline controls](performance/2026-09-05-next-milestones.md).
Full `ORDER BY`, sorting under `--max-memory`, peak RSS of scans and large CSV/NDJSON
output were measured on the 1 GB corpus on 2026-12-04, against the previous binary and
DuckDB 2.0.1: see [the full-sort, spill and output report](performance/2026-12-04-full-sort-spill-output.md).
Computed projections — string functions, `LIKE`, `CAST`, integer arithmetic, `CASE` — and
computed projections over ELB files were measured the same day:
see [the typed projection kernels report](performance/2026-12-04-typed-projection-kernels.md).
The peak-RSS figures of 108–114 MiB "with default threads" quoted below predate it: the
input is no longer memory-mapped.
`SELECT *` queries were measured on 2026-12-05: see
[the late-materialization report](performance/2026-12-05-select-star-late-materialization.md).
Combined logs (`clf`, `combined` and `--format-file` tables) were measured the same day, at
100 MB and 1 GB against the previous binary: see
[the regex-format batch scan report](performance/2026-12-05-regex-format-batch-scan.md).
Joins of a small table with the 1 GB corpus, in both spellings, were measured the same day
against the previous binary and DuckDB: see
[the join build-side report](performance/2026-12-05-join-build-side.md).
The first section below is the current measurement and the two sections after it are the
previous measurement rounds; the remaining sections are the historical 0.2.0 development
baseline, measured with the `logq 0.1.19` binary listed under Versions, and do not
describe the current checkout.

## Current measurements (2026-12-05 — JSONL, CSV, gzip, zstd, and LZ4 external spill vs DuckDB 2.0.1)

Measured on Apple M4 Pro (12-core, macOS, warm filesystem cache), median of 5 runs after warmup, with answers verified 100% identical against DuckDB 2.0.1 (`1,200,000` synthetic log rows, `WHERE status >= 400` + `GROUP BY service, region` + Top-10):

| Dataset | logq (1T) | logq (default) | MT Speedup | DuckDB 2.0.1 | logq vs DuckDB |
| --- | ---: | ---: | ---: | ---: | ---: |
| JSONL plain (213.5 MiB) | 209.2 ms | **38.7 ms** | 5.41× | 81.4 ms | **2.10× faster** |
| JSONL `.gz` (24.8 MiB) | 293.7 ms | **114.2 ms** | 2.57× | 429.4 ms | **3.76× faster** |
| JSONL `.zst` (17.3 MiB) | 283.5 ms | **102.9 ms** | 2.75× | 319.8 ms | **3.11× faster** |
| CSV plain (108.2 MiB) | 105.0 ms | **26.3 ms** | 3.99× | 73.5 ms | **2.80× faster** |
| CSV `.zst` (15.8 MiB) | 155.4 ms | **76.8 ms** | 2.02× | 175.1 ms | **2.28× faster** |

External LZ4-compressed spill under `--max-memory 16MiB` (`300,000` rows, `150,000` distinct keys / `300K × 120K` join, byte-identical to unbudgeted runs; DuckDB 2.0.1 OOMs at `SET memory_limit='16MiB'` on default threads):

| Spill Query (`--max-memory 16MiB`) | logq 16 MiB | logq unbudgeted |
| --- | ---: | ---: |
| `ORDER BY ... LIMIT 10` (300K rows) | 12.5 ms | 12.6 ms |
| `ORDER BY k ASC` (300K rows, LZ4 external sort) | 58.0 ms | 14.6 ms |
| `GROUP BY` (150K groups, LZ4 hash-partitioned spill) | 232.7 ms | 15.0 ms |
| `DISTINCT` (150K keys, LZ4 hash-partitioned spill) | 113.8 ms | 15.7 ms |
| Grace Hash Join (300K × 120K rows, forced spill at `4MiB`) | 220.4 ms (`4MiB`) / 25.2 ms (`16MiB`) | 24.9 ms |

## Previous measurements (2026-12-02)

Same corpus (`jsonl-100mb.jsonl`, 457,048 rows, SHA-256
`39768e2134e7a47c838700ca84d3dba455960d51d0fdd206b3aeb4fc48971a4a`), host model (Apple M4
Pro, macOS 27.0.1, rustc 1.97.0) and answer-checked protocol as the previous round: two
rounds per configuration with the binary order reversed in the second, five measured runs
after one warmup each, and the median of the ten samples in the table. A round counts only
if no compiler ran during it and the middle three of each query's five runs span at most
4.5% of their median; otherwise it is repeated. `perf` is commit `a4981e4`, the same binary
as in the previous round (SHA-256 `0a2d31b8…`). `tokenizer` is commit `fe61719` (binary
SHA-256 `e4da1238…`), which adds the hand-written JSONL tokenizer, bitmap evaluation of IN
lists and two error-reporting fixes. Answers were identical between the binaries.

| Query | perf, 1 thread | tokenizer, 1 thread |
| --- | ---: | ---: |
| Full-file count | 104.0 ms | 80.6 ms |
| Selective status filter | 107.0 ms | 84.0 ms |
| Group by status | 111.9 ms | 88.7 ms |
| Top-10 latency | 127.9 ms | 104.6 ms |
| User-agent substring | 110.1 ms | 87.4 ms |

Every query is 1.22–1.29× faster on one thread, `count(*)` included (1.29×). A query that
reads no fields still tokenizes every line, because ignored values are still validated.
The speedups are close to the tokenizer's 1 GB measurements in the CHANGELOG (1.22–1.33×
on one thread). Peak RSS is the same for both binaries (7.6–8.8 MiB). The two
rounds' medians agree within 1.1%, and every sample lies within 3.6% of its cell's median.
The `perf` medians are 2.5–3.6% below the previous round's published numbers for the same
binary. The host's speed shifts from day to day, so compare binaries within one section,
not across sections. The suite has no IN query; the IN-list change is measured in
[its report](performance/2026-12-01-in-list-predicate.md).

Default threads are not reported for this round. Each default-thread run takes about
20 ms, so a millisecond of scheduling delay from other work on the shared host moves a run
by 5%. From 2026-12-02 to 2026-12-05 the host was never quiet long enough: no
default-thread round passed the check above for both binaries, and the protocol does not
publish rounds that fail it. The previous section's default-thread numbers remain the
latest for `perf`. The tokenizer's default-thread speedup on the 1 GB corpus is in the
CHANGELOG (1.14–1.29×).

## Previous measurements (2026-12-01)

Same corpus as the previous round (`jsonl-100mb.jsonl`, 457,048 rows, regenerated with
`scripts/bench_e2e/gen_data.py` and verified against SHA-256
`39768e2134e7a47c838700ca84d3dba455960d51d0fdd206b3aeb4fc48971a4a`), same host model
(Apple M4 Pro, macOS 27.0.1, rustc 1.97.0), and the same answer-checked harness and
protocol: before any timing, `scripts/bench_e2e/benchmark.py` checks every answer against
an independent reading of the corpus; two rounds per configuration with the binary order
reversed in the second, five measured runs after one warmup each; the table shows the
median of the ten samples. `fixes` is commit `2d163ac`, the previous round's binary — the
release rebuild from its clean tree reproduced the published binary SHA-256 `5d18824d…`
bit for bit. `perf` is commit `a4981e4` (binary SHA-256 `0a2d31b8…`), which adds the four
optimizations adopted from the
[DuckDB comparison](performance/2026-11-30-duckdb-comparison.md#what-to-adopt):
previous-key JSON field lookup, worker-local DISTINCT, flat high-cardinality GROUP BY
state, and per-worker top-N heaps. Answers were identical between the binaries in every
run.

| Query | fixes, default threads | perf, default threads | fixes, 1 thread | perf, 1 thread |
| --- | ---: | ---: | ---: | ---: |
| Full-file count | 20.0 ms | 19.7 ms | 108.1 ms | 107.8 ms |
| Selective status filter | 23.8 ms | 21.0 ms | 130.3 ms | 110.6 ms |
| Group by status | 24.8 ms | 22.6 ms | 134.2 ms | 115.0 ms |
| Top-10 latency | 30.6 ms | 25.7 ms | 151.6 ms | 131.2 ms |
| User-agent substring | 25.3 ms | 22.7 ms | 132.5 ms | 114.2 ms |

Default threads resolve to 12 workers on this host. The four queries that read fields are
1.10–1.19× faster with default threads and 1.16–1.18× faster on one thread, driven by the
previous-key field lookup; Top-10 latency additionally engages the per-worker top-N
heaps. `count(*)` reads no fields and is unchanged within variation. Peak RSS is also
unchanged: 7.5–8.9 MiB on one thread, and 108–114 MiB with default threads, which mostly
counts the memory-mapped input. Run-to-run variation — the disagreement between the two
rounds' medians — was at most ±2% on one thread and ±6% with default threads: the host
carried light background load, and occasional outlier runs are tolerated because the
reported value is the median. The `fixes` medians agree with the previous round's
published numbers for the same binary within 3% on one thread and within 7% with default
threads. Parallel DISTINCT and
high-cardinality GROUP BY are not exercised by this five-query suite; they were measured
on the 1 GB corpus in the
[high-cardinality GROUP BY report](performance/2026-11-30-high-cardinality-groupby.md)
and the CHANGELOG's performance entries.

## Previous measurements (2026-11-30)

Same corpus as the historical results (`jsonl-100mb.jsonl`, 457,048 rows, SHA-256
`39768e2134e7a47c838700ca84d3dba455960d51d0fdd206b3aeb4fc48971a4a`), same host model
(Apple M4 Pro, macOS 27.0.1, rustc 1.97.0), and the same answer-checked harness: before
any timing, `scripts/bench_e2e/benchmark.py` checks every answer against an independent
reading of the corpus. Two rounds per configuration with the binary order reversed in the
second, five measured runs after one warmup each; the table shows the median of the ten
samples. `0.3.0` is commit `fbbfb7c` (binary SHA-256 `6d96feb9…`); `fixes` is commit
`2d163ac`, the defects fixed by the [Lean verification](verification.md#6-defects-found-and-fixed)
(binary SHA-256 `5d18824d…`). Both are release builds from clean worktrees, and their
answers were identical in every run.

| Query | 0.3.0, default threads | fixes, default threads | 0.3.0, 1 thread | fixes, 1 thread |
| --- | ---: | ---: | ---: | ---: |
| Full-file count | 21.8 ms | 20.9 ms | 110.7 ms | 111.0 ms |
| Selective status filter | 25.5 ms | 25.4 ms | 135.9 ms | 133.1 ms |
| Group by status | 26.4 ms | 25.6 ms | 136.5 ms | 138.2 ms |
| Top-10 latency | 32.2 ms | 31.1 ms | 154.7 ms | 155.4 ms |
| User-agent substring | 26.1 ms | 27.0 ms | 135.3 ms | 136.3 ms |

Default threads resolve to 12 workers on this host. Peak RSS is unchanged: 7.5–8.8 MiB on
one thread, and 108–114 MiB with default threads, which mostly counts the memory-mapped
input. The differences are within run-to-run variation (±4% with default threads, ±2% on
one thread): the fixes do not change the file-based pipelines' performance.

The row pipeline is where the WHERE evaluation changed, so it was measured separately,
reading the same corpus from stdin with a three-conjunct filter
(`status_code >= 500 and latency > 0.25 and user_agent like "%Chrome%"`, nine runs after one
warmup, both orders; identical answers):

| Order | 0.3.0 | fixes |
| --- | ---: | ---: |
| 0.3.0 first | 305.9 ms | 291.2 ms |
| fixes first | 298.4 ms | 297.1 ms |

The fixed row filter is as fast or up to 5% faster: it no longer reads the clock twice per
conjunct and row to drive the removed run-time reordering.

Against the historical baseline, `count(*)` over this corpus went from 671 ms (0.1.19) to
about 21 ms with default threads and 111 ms on one thread. DuckDB, ClickHouse local and
angle-grinder were not installed on the measurement host and were not re-measured; their
numbers below are from July 2026 and are not a like-for-like comparison with these.
DuckDB 2.0.1 was measured later the same day against the same `fixes` binary, at 100 MB
and 1 GB with 15 queries: see the
[DuckDB comparison](performance/2026-11-30-duckdb-comparison.md).

## Historical 0.2.0 results

Dataset: `jsonl-100mb.jsonl` (100.0 MiB, 457,048 rows). Host: Apple M4 Pro with
24 GiB RAM. OS: macOS 26.1 arm64. Date: 2026-07-11. Hyperfine: five measured runs
after one warmup run, using a warm filesystem cache.

| Query | logq | DuckDB | ClickHouse local | angle-grinder |
| --- | ---: | ---: | ---: | ---: |
| Full-file count | 671.0 ± 10.8 ms | 50.2 ± 0.8 ms | 245.7 ± 3.6 ms | 426.3 ± 8.1 ms |
| Selective status filter | 712.8 ± 5.1 ms | 52.2 ± 0.5 ms | 292.2 ± 0.9 ms | 509.6 ± 10.6 ms |
| Group by status | 1,017.4 ± 13.6 ms | 54.6 ± 1.7 ms | 298.0 ± 2.4 ms | 425.4 ± 9.5 ms |
| Top-10 latency | 848.3 ± 4.0 ms | 58.8 ± 8.5 ms | 295.4 ± 2.2 ms | — |
| User-agent substring | 1,981.7 ± 25.5 ms | 54.6 ± 0.4 ms | 299.7 ± 1.0 ms | 592.8 ± 4.4 ms |

`—` means the tool cannot express equivalent semantics. angle-grinder's
`limit` executes before `sort`, so it cannot produce the same bounded top-N
result. A full-sort substitute was deliberately not reported.

## Peak memory

Peak RSS is a separate single warm-cache run measured with `/usr/bin/time`.

| Query | logq | DuckDB | ClickHouse local | angle-grinder |
| --- | ---: | ---: | ---: | ---: |
| Full-file count | 7.7 MiB | 148.5 MiB | 303.9 MiB | 8.1 MiB |
| Selective status filter | 7.8 MiB | 152.8 MiB | 406.7 MiB | 8.0 MiB |
| Group by status | 7.8 MiB | 156.8 MiB | 412.6 MiB | 8.2 MiB |
| Top-10 latency | 7.8 MiB | 153.8 MiB | 409.7 MiB | — |
| User-agent substring | 9.0 MiB | 150.3 MiB | 408.4 MiB | 8.0 MiB |

logq's streaming paths are notably memory-efficient. The original top-10 run
used 233.3 MiB; after WS8's bounded-heap implementation, a repeat peak-RSS run
used 7.8 MiB while still considering the complete input.

## 1 GiB materialization ceilings

These single-process runs use the deterministic `jsonl-1gb.jsonl` corpus
(1,073,741,862 bytes, 4,680,190 rows) on the same host. Output was streamed to
`/dev/null`; peak RSS is `/usr/bin/time -l`'s maximum resident set size. The
queries deliberately stress high-cardinality state rather than the small
grouping keys in the comparison suite.

| Operation | Query shape | Peak RSS | Wall time |
| --- | --- | ---: | ---: |
| High-cardinality GROUP BY | `GROUP BY request_id` | 1,318.6 MiB | 14.75 s |
| Full ORDER BY | `ORDER BY latency DESC` (no limit) | 2,140.6 MiB | 10.28 s |
| DISTINCT | `SELECT DISTINCT request_id` | 1,485.4 MiB | 11.00 s |

The input SHA-256 was
`cc87df3720c3e5b7703874bd2181f34600a928d33bdd73cb223b2531385e4801`.
These measurements motivate the soft memory budget shipped in WS8: full
sort is the highest observed ceiling, while high-cardinality grouping and
deduplication also exceed the input size once hash-table and record overhead is
included.

## Reproduce

The generator uses fixed seed `20260711`. The exact JSONL input above has SHA-256
`39768e2134e7a47c838700ca84d3dba455960d51d0fdd206b3aeb4fc48971a4a`.
Generated data and raw hyperfine JSON are ignored by Git.

```sh
scripts/bench_e2e/gen_data.py
scripts/bench_e2e/run.sh --scale 100mb
```

The default generator creates 100 MB and 1 GB ELB, ALB, and JSONL files plus
deterministic gzip copies. The runner detects each competitor and skips missing
binaries. See [`scripts/bench_e2e/README.md`](../scripts/bench_e2e/README.md) for
installation, environment overrides, gzip runs, and quick smoke commands.

The five operations are defined in
[`scripts/bench_e2e/queries.json`](../scripts/bench_e2e/queries.json). Each tool
uses its native JSONL reader and idiomatic query syntax. Output is redirected so
terminal rendering is not measured, but producing the result is part of the
timed command.

Versions:

- logq: `logq 0.1.19`
- DuckDB: `v1.5.4 (Variegata) 08e34c447b`
- ClickHouse local: `26.4.4.38 (official build)`
- angle-grinder: `ag 0.19.5`
- hyperfine: `1.20.0`

## Historical gaps

These results defined the performance work for WS8. The following observations
describe that baseline; JSONL batching and parallel execution have since changed.

1. **JSONL scan throughput:** even `count(*)` is 13.4× slower than DuckDB. Before
   changing operators, `logq explain` needed to show whether the query used the
   batch or row pipeline and why any fallback occurred.
2. **String predicates:** the user-agent substring query is the largest gap at
   36.3× versus DuckDB and 3.3× versus angle-grinder. Profile JSON string
   extraction, LIKE compilation/cache use, and batch predicate coverage.
3. **Low-cardinality grouping:** grouping only nine status values is 18.6×
   slower than DuckDB despite using 7.8 MiB RSS. Determine whether parsing,
   hashing, or a batch-to-row boundary dominates before optimizing it.
4. **Bounded top-N:** resolved in WS8 with an O(N log K) heap. Peak RSS for the
   100 MiB top-10 query fell from 233.3 MiB to 7.8 MiB.

The baseline's pipeline-aware `explain` reported the same fallback for all five shared queries:
the dynamic `jsonl` datasource. There is no isolated filter, grouping, or sort
node to add to the batch pipeline—the fixed-schema versions of those operators
already run in batch mode. Dynamic JSON batching would first require schema
inference and typed JSON column construction, so WS8 does not add a speculative
operator-specific fast path.

## Limitations

- This is one synthetic dataset on one ARM laptop, not a universal ranking.
- Warm-cache numbers emphasize parsing and execution rather than storage speed.
- CLI startup is included. That particularly affects ClickHouse local at small
  file sizes, though the published file is large enough for scan work to
  dominate logq and DuckDB.
- JSONL is the shared format all four tools can query. The generator also makes
  ELB/ALB and gzip inputs, but those format-specific runs are not in the
  headline comparison.
