# logq and DuckDB on JSONL (2026-11-30)

Fifteen queries were run on logq and DuckDB 2.0.1 over the same JSONL files. The
goal was to find which DuckDB techniques logq should adopt. Every answer was checked
before timing. Where each engine spends its time was then profiled, using
DuckDB's operator profile and a stack sampler on logq.

**Summary.** With default threads at 100 MB, logq is 2.1–3.1× faster than DuckDB on 13
of the 15 queries. Most of that lead is DuckDB's fixed cost: about 18 ms of startup and
about 29 ms of schema detection per query. At 1 GB, logq is 1.33–1.76× slower on the
same 13 queries, 2.9× slower on DISTINCT, and 5.9× slower on a query that groups by a
unique key. logq keeps more cores busy than DuckDB, so thread count is not the gap.
logq's real gaps are:

- **Per-row CPU:** logq spends 2.2× DuckDB's user CPU on the same rows, mostly
  parsing JSON.
- **Serial operators:** DISTINCT, ORDER BY … LIMIT and the merge and finalization of
  high-cardinality groups all run on one thread.
- **Memory per group:** each group takes several heap allocations.

The [recommendations](#what-to-adopt) are ordered by expected gain per effort.

## Setup

| Item | Value |
| --- | --- |
| Host | Apple M4 Pro (8 performance + 4 efficiency cores), 24 GB, macOS 27.0.1 |
| logq | Commit `2d163ac` (branch `verify/lean-model`), release build from a clean worktree, rustc 1.97.0, binary SHA-256 `5d18824d7ba1ae778b325649930a454c2f4964d5a1eb9fa766c1ca9b099bf28e` |
| DuckDB | `v2.0.1 (Cyanoptera) 8d78114e90` (Homebrew), `duckdb -init /dev/null -csv :memory: "<sql>"` with `read_ndjson_auto('<file>')` |
| Data | `scripts/bench_e2e/gen_data.py`, seed `20260711`: `jsonl-100mb.jsonl` (457,048 rows, SHA-256 `39768e2134e7a47c838700ca84d3dba455960d51d0fdd206b3aeb4fc48971a4a`) and `jsonl-1gb.jsonl` (4,680,190 rows, SHA-256 `cc87df3720c3e5b7703874bd2181f34600a928d33bdd73cb223b2531385e4801`) |
| Timing | hyperfine 1.20.0, `-N`, one warmup run and five measured runs per command; the tables show the median. Warm page cache. |
| Memory | Peak RSS from `/usr/bin/time -l`, measured in a separate run, in MiB |
| Threads | Default: logq resolves to 12 workers, and DuckDB uses its default thread count. One thread: logq `--threads 1`, DuckDB `SET threads=1` |

**Answer checks.** Before timing each query, logq's CSV answer was compared with
DuckDB's. Numbers had to agree within a relative tolerance of 1e-5. Results without
ORDER BY were compared as multisets, and ordered results row by row. All 60
query/configuration pairs agreed.

The DuckDB `x_arith_agg` query uses `bytes // 1024`, because DuckDB's `/` on integers
returns a double while logq's integer `/` truncates.

**Key cardinalities in the 1 GB file:** `status_code` 9, `region` 3, `method` 4,
`user_agent` 5, `path` 10,000, and `request_id` 4,680,190 (every value is unique).

## Results

Each cell shows logq / DuckDB in milliseconds, then logq's time as a multiple of
DuckDB's. A ratio below 1 means logq was faster.

### Harness queries

These are the five queries of [`queries.json`](../../scripts/bench_e2e/queries.json).

| Query | 100 MB, default | 100 MB, 1 thread | 1 GB, default | 1 GB, 1 thread |
| --- | ---: | ---: | ---: | ---: |
| `full_count` | 19.2 / 60.2 (0.32) | 109.7 / 93.6 (1.17) | 150.6 / 113.4 (1.33) | 1124.9 / 500.3 (2.25) |
| `selective_filter` | 25.1 / 65.1 (0.39) | 132.3 / 113.0 (1.17) | 194.6 / 139.3 (1.40) | 1353.4 / 714.0 (1.90) |
| `group_by_status` | 25.6 / 66.1 (0.39) | 136.7 / 114.6 (1.19) | 196.9 / 140.0 (1.41) | 1392.1 / 723.6 (1.92) |
| `top_latency` | 28.9 / 66.1 (0.44) | 153.7 / 118.7 (1.30) | 258.4 / 146.8 (1.76) | 1609.2 / 815.4 (1.97) |
| `user_agent_like` | 25.2 / 64.7 (0.39) | 135.5 / 114.7 (1.18) | 198.0 / 143.0 (1.38) | 1394.5 / 734.0 (1.90) |

### Extended queries

| Query | SQL (logq) | 100 MB, default | 100 MB, 1 thread | 1 GB, default | 1 GB, 1 thread |
| --- | --- | ---: | ---: | ---: | ---: |
| `x_multi_agg_region` | `select region, count(*), sum(bytes), avg(latency), min(latency), max(latency) … group by region` | 27.8 / 69.2 (0.40) | 154.8 / 125.4 (1.23) | 245.1 / 159.4 (1.54) | 1581.5 / 836.6 (1.89) |
| `x_group_two_keys` | `select method, region, count(*), avg(latency) … group by method, region` | 27.2 / 70.8 (0.38) | 154.1 / 128.7 (1.20) | 217.0 / 163.6 (1.33) | 1563.0 / 853.4 (1.83) |
| `x_high_card_topn` | `select path, count(*) as n … group by path order by n desc, path asc limit 10` | 32.4 / 69.0 (0.47) | 145.3 / 118.5 (1.23) | 212.8 / 154.5 (1.38) | 1473.9 / 760.3 (1.94) |
| `x_unique_group_topn` | `select request_id, count(*) as n … group by request_id order by n desc, request_id asc limit 5` | 97.8 / 73.6 (1.33) | 235.1 / 135.4 (1.74) | 1149.0 / 193.3 (5.94) | 2777.5 / 987.4 (2.81) |
| `x_multi_filter` | `… where status_code >= 500 and latency > 4.99 and method = 'GET'` | 25.7 / 68.4 (0.38) | 143.4 / 124.0 (1.16) | 228.7 / 158.4 (1.44) | 1452.1 / 823.6 (1.76) |
| `x_in_lists` | `select count(*) … where region in (2 values) and method in (2 values)` | 32.2 / 68.8 (0.47) | 172.6 / 123.2 (1.40) | 250.3 / 157.5 (1.59) | 1756.3 / 790.0 (2.22) |
| `x_like_prefix` | `select count(*) … where path like '/api/v1/resource/1%'` | 28.5 / 67.5 (0.42) | 149.8 / 119.0 (1.26) | 218.7 / 148.1 (1.48) | 1527.9 / 764.3 (2.00) |
| `x_case_agg` | `select sum(case when status_code >= 500 then 1 else 0 end), count(*)` | 26.4 / 65.8 (0.40) | 144.3 / 114.9 (1.26) | 218.5 / 144.9 (1.51) | 1474.8 / 728.6 (2.02) |
| `x_arith_agg` | `select sum(bytes / 1024), avg(latency * 1000)` | 28.1 / 66.4 (0.42) | 156.0 / 119.5 (1.31) | 218.9 / 150.6 (1.45) | 1572.0 / 767.8 (2.05) |
| `x_distinct_pairs` | `select distinct region, method` | 49.3 / 67.1 (0.74) | 178.8 / 123.5 (1.45) | 452.3 / 153.2 (2.95) | 1842.0 / 805.8 (2.29) |

The full SQL of every query is in the runner, `run.py`, which is saved with the raw
results (see [Reproduce](#reproduce)).

### Fixed costs: startup and schema detection

These were measured with hyperfine over 10 runs, after 2 warmups (5 runs, after 1
warmup, at 1 GB). The table shows means.

| Measurement | Time |
| --- | ---: |
| `duckdb … 'select 1'` | 18.4 ms |
| DuckDB, `count(*)` over a 10-row JSONL file | 19.5 ms |
| logq, `count(*)` over the same 10-row file | 2.4 ms |
| DuckDB, group by status, 100 MB: `read_ndjson_auto` → `read_ndjson` with explicit `columns` | 63.4 → 34.8 ms |
| DuckDB, group by status, 1 GB, default threads: auto → explicit | 142.6 → 111.9 ms |
| DuckDB, unique-key group, 1 GB, default threads: auto → explicit | 187.5 → 159.0 ms |
| DuckDB, group by status, 1 GB, 1 thread: auto → explicit | 701.6 → 674.2 ms |

Schema detection costs DuckDB 27–31 ms per query, whatever the file size. The answers
with and without explicit columns were identical. On the 100 MB group-by, DuckDB
with an explicit schema takes 34.8 ms against logq's 25.6 ms. Most of logq's
lead on small files therefore comes from DuckDB's start-up and detection costs, not
from faster scanning. On query work alone, after startup, logq is slower: about 23 ms
against about 16 ms.

### CPU time and thread scaling

The user CPU times below are hyperfine means over the same five runs.

| 1 GB, default threads | logq wall | logq user CPU | DuckDB wall | DuckDB user CPU |
| --- | ---: | ---: | ---: | ---: |
| `group_by_status` | 196.9 ms | 1,843 ms | 140.0 ms | 836 ms |
| `x_unique_group_topn` | 1,149.0 ms | 3,331 ms | 193.3 ms | 1,208 ms |

From one thread to the default, logq speeds up 7.1× (1,392 → 197 ms) and DuckDB
5.2× (724 → 140 ms). Counting user and system CPU over wall time, logq keeps about 9.7
cores busy against DuckDB's 6.9, but spends 2.2× the user CPU on the same rows.

### Peak memory (MiB)

| Configuration | logq | DuckDB |
| --- | ---: | ---: |
| 1 thread, all queries except the unique-key group | 7.5–12.3 | 63.0–67.8 |
| 1 thread, unique-key group, 100 MB / 1 GB | 148.4 / 1,496.4 | 103.4 / 475.3 |
| Default threads, 100 MB, except the unique-key group | 107.9–144.7 | 154.9–179.6 |
| Default threads, 1 GB, except the unique-key group | 1,031.9–1,069.0 | 265.1–298.9 |
| Default threads, unique-key group, 100 MB / 1 GB | 295.1 / 2,952.0 | 238.4 / 669.8 |

With default threads, logq's RSS is mostly memory-mapped input pages. These are clean
pages backed by the file, which the kernel can reclaim; `--max-memory` excludes them by
design. DuckDB reads the file through buffers. Grouping by a unique key is a real
difference: logq retains 2.9 GiB against DuckDB's 670 MiB.

## Where the time goes

### DuckDB (1 GB, 1 thread, JSON profile)

| Query | Scan (`READ_NDJSON_AUTO`) | Aggregation (`HASH_GROUP_BY`) | `TOP_N` |
| --- | ---: | ---: | ---: |
| `group_by_status` | 0.638 s | 0.019 s | — |
| `x_unique_group_topn` | 0.631 s | 0.234 s | 0.033 s |

### logq, one thread (`/usr/bin/sample`, 1 ms interval)

Self-time samples, grouped by component. The status query was sampled on a table of
two copies of the 1 GB file, so that the run outlasted the sampler's start-up.

| Component | `group_by_status` | `x_unique_group_topn` |
| --- | ---: | ---: |
| JSON parsing (serde_json and logq's visitors) | 57.4% | 35.1% |
| Line framing and `read` | 15.4% | 9.5% |
| Object key → column lookup (SipHash) | 10.0% | 6.6% |
| Merged generic functions (`<deduplicated_symbol>`, origin not resolved) | 6.9% | 5.3% |
| UTF-8 validation | 2.7% | 3.8% |
| Group-by hash table (hashbrown, foldhash, insert) | 3.0% | 18.4% |
| malloc, free, memmove | 1.6% | 16.1% |
| Other | 3.0% | 5.2% |

The status query spends 85–92% of its 1.39 s scanning, depending on where the merged
generic functions belong: about 1.2–1.3 s against DuckDB's 0.64 s. That roughly 2×
per-thread scan gap accounts for almost all of the difference on low-cardinality
queries.

On one thread, the unique-key query takes 1,385 ms longer than the status query
(2,777.5 against 1,392.1 ms): that is the cost of its 4.68 million groups. For DuckDB
the difference is 264 ms (987.4 against 723.6 ms), matching its profile's aggregation
and top-N, so logq's grouping costs 5.2× DuckDB's.

The key lookup is in `src/execution/json_reader.rs`. Both `ColumnKeySeed` and the row
reader's `KeySeed` look up every object key, wanted or not, in a
`std::collections::HashMap<String, _>`, which hashes with SipHash-1-3.

### logq, default threads, unique key (1 GB)

The consumer thread, which runs `ParallelAggregateStream`, spent its 1,316 samples
as follows:

| Activity on the consumer thread | Samples (ms) |
| --- | ---: |
| Waiting for scan workers | 546 |
| `PartialAggregateState::merge`, one worker state after another | 338 |
| — of which hashbrown `insert` growing the table (`reserve_rehash`) | 146 |
| `PartialAggregateState::finish` | 286 |
| — of which `free` of per-group allocations | ≈130 |
| — of which `AccumulatorState::finalize` | 44 |

About 620 of the consumer thread's 1,316 sampled milliseconds are single-threaded work
after the scan; without the sampler the run takes 1,149 ms. The code explains why:

- **Retained groups.** `PartialAggregateState` (`src/execution/batch_groupby.rs`) keeps a
  `hashbrown::HashMap<Vec<u8>, usize>` index and a `Vec<RetainedGroup>`, where each
  group holds `key: Vec<Value>` and `accumulators: Vec<AccumulatorState>`. Each group
  therefore takes several heap allocations, and its key is stored twice: as encoded
  bytes and as values.
- **Merge.** `merge` inserts the later state's groups one at a time, without reserving
  space first. It hashes each new key twice (`get`, then `insert`). Each time the table
  grows, the rehash reads every key from the heap again.
- **Finish.** `finish` frees the groups one by one.

Three other operators serialize on the consumer thread, as the code shows:

- **DISTINCT.** `Node::Distinct` becomes a `BatchDistinctOperator`
  (`src/execution/types.rs`). For every input row it builds a `Vec<Value>`, cloning
  string values, before it probes the seen-set. `x_distinct_pairs` takes 452 ms,
  against 217 ms for `x_group_two_keys`, which groups by the same two keys and also
  computes two aggregates.
- **ORDER BY … LIMIT.** This is one bounded heap
  (`BatchOrderByOperator::new_top_n`) on the consumer thread, which the workers send
  every row's sort key and payload. `top_latency` is the slowest harness query at
  1 GB: 31% over `group_by_status`. DuckDB's top-N adds 5%.
- **MIN and MAX.** Worker-local aggregation covers only COUNT, SUM and AVG
  (see [architecture](../architecture.md#parallel-scanning-and-aggregation)), so
  `x_multi_agg_region` aggregates sequentially. With three groups this costs
  little: 245 ms, against 217 ms for `x_group_two_keys`.

### DuckDB native storage, for scale

This measures what a columnar format buys for repeated queries. The 1 GB file was
loaded into a DuckDB database with
`create table it as select * from read_ndjson(…, columns=…)`:

- The load took 1.36 s (3.24 s of CPU) and produced a 116.5 MiB file, 8.8× smaller
  than the 1,024 MiB of JSONL.
- With default threads, the five harness queries took 20.7, 22.2, 22.7, 31.7 and
  21.6 ms, and the unique-key group took 69.1 ms. About 18 ms of each is
  startup.
- The answers were identical to those from `read_ndjson_auto`.

logq's raw-file scans take 151–258 ms at this size. If a logq columnar format
performed like DuckDB's, its preparation would pay for itself after about 6–11 queries
over the same file. For one-off queries over fresh logs, a raw scan remains the right
default.

## What to adopt

The recommendations are ordered by expected gain per effort. Each stays within the
[execution invariants](../../CLAUDE.md): it must preserve NULL/MISSING, numeric types and
output order across pipelines and thread settings. It must validate ignored JSON values,
keep LIMIT demand-driven, and charge new state to the shared memory tracker.

1. **Object-key lookup without SipHash (small).** Remember the column each key
   position had in the previous row, which log records almost always repeat, and
   confirm it with one byte comparison. Fall back to a map with a fast hasher;
   foldhash already ships with hashbrown. This applies to both `ColumnKeySeed` and
   `KeySeed`.
   - *Expected gain:* up to the 6.6–10% of single-thread time the lookup takes now,
     on every JSONL query.
   - *Constraints:* the duplicate-key behaviour (`insert_preserving_order`) and the
     pruning rules must stay the same.

2. **DISTINCT as grouping without aggregates (small to medium).** DuckDB plans
   `SELECT DISTINCT` as `HASH_GROUP_BY` (verified with `EXPLAIN`). logq can send an
   eligible `SELECT DISTINCT cols` through `ParallelAggregateStream` with no
   accumulators, so worker-local states and the existing merge do the work.
   - *Output order:* in the Lean model, `groupAcc_chunks`
     ([GroupMerge.lean](../../lean/Logq/GroupMerge.lean)) proves that merging chunk
     states in task order gives the sequential first-occurrence order. That is the
     order `BatchDistinctOperator` emits today, so results stay the same at every
     thread setting. Add parallel DISTINCT cases to `tests/lean_differential.rs`.
   - *Sequential path too:* hash the borrowed column values, and allocate a key only
     for rows not seen before.
   - *Expected gain:* the DISTINCT query falls to the GROUP BY time, about 2× at 1 GB
     with default threads.

3. **High-cardinality aggregation in DuckDB's style (large).** DuckDB's
   radix-partitioned hash aggregation (described in the DuckDB blog post *Parallel
   Grouped Aggregation in DuckDB*, 2022) partitions each thread's local table by hash
   bits. It then combines and finalizes the partitions in parallel, and keeps groups
   in row-format pages rather than one heap object per group. Steps for logq, each
   measurable on its own:
   1. **Store hashes.** Compute each group's hash once in the worker and store it
      (for example with `hashbrown::HashTable`), so a resize or merge never reads
      or hashes a key again. Reserve space before merging, and probe once per key
      instead of `get` and `insert`.
   2. **Flat group storage.** Keep encoded keys in one byte arena, and accumulators
      in one vector with a fixed stride per group. Build output values from them in
      `finish`. This removes the per-group allocations, the duplicated key, and
      most of the 130 ms of `free`.
   3. **Partitioned merge.** Partition worker states by hash bits, and merge the
      partitions in parallel. Restore the first-occurrence order by sorting the
      groups on (task index, position in task). Extend `groupAcc_chunks` to this
      partitioned merge in `GroupMerge.lean` before relying on it.
   - *Expected gain:* most of the 620 ms of serial work goes, and the retained bytes
     per group fall. This is the "high-cardinality state and finalization" item of
     the [2026-09-05 sequence](2026-09-05-expansion.md#next-implementation-sequence),
     now with numbers.

4. **A faster JSON tokenizer that still validates everything (large, highest
   payoff).** The per-thread scan is 2× DuckDB's, and DuckDB's JSON reader is built
   on the yyjson parser. Candidates:
   - a SIMD parser, as in simdjson; in Rust, `simd-json` (a port of simdjson) and
     `sonic-rs` scan with SIMD;
   - a hand-written tokenizer for flat records that decodes only the required fields
     and still validates every value.

   The work must keep exactly the same number conversion to Int32 and Float32, the
   same duplicate-key and field-presence semantics, and the same errors. Follow the
   earlier plan: profile a zero-column scan first, holding the reader backend
   constant, then compare tokenizers behind the existing JSON probes. The Lean
   differential test and the conformance tests are the guard.

5. **Per-worker top-N (medium).** Give each worker a bounded heap whose candidates
   carry (task index, row number), so ties break exactly as in the sequential stable
   sort. The consumer then merges at most k × workers candidates.
   - *Expected gain:* most of `top_latency`'s 31% overhead at 1 GB.
   - *Proof:* extend `Sort.lean` with "the top k of `xs ++ ys` is the top k of
     (top k of `xs`) ++ (top k of `ys`)", next to `topN_eq_take`.
   - The 2026-09-05 report deferred worker heaps because the narrow top-10 query was
     then close to the low-cardinality scan time. At 1 GB it is now 61 ms slower than
     `group_by_status`.

6. **IN lists (small; profile first).** On one thread, `x_in_lists` takes 12–21%
   longer than the other single-scan filter and aggregate queries: 1,756 ms against
   1,452–1,572 ms for `x_multi_filter`, `x_like_prefix`, `x_case_agg` and
   `x_arith_agg`. DuckDB shows no extra cost. This was not profiled. Check whether
   the predicate leaves the bitmap kernels or compares values one element at a time
   before choosing a set or dictionary lookup.

7. **Mapped-page residency (small, optional).** Mapping each task's range and
   unmapping it when the task completes, or reading large files with `pread` into
   reused buffers, would bring the reported RSS near DuckDB's. `madvise` hints alone
   behave differently on Linux and macOS. This affects only what RSS reports, not
   memory pressure, so it matters only if users judge memory by RSS.

8. **Prepared columnar data (long term, opt-in).** DuckDB's native table answers
   in 21–32 ms after a 1.36 s load. The earlier prepared-data experiments
   ([2026-09-05](2026-09-05-next-milestones.md#representation-and-adoption-boundaries),
   [2026-09-06](2026-09-06-execution.md)) found two requirements:
   - a prepared copy must represent every `Value` losslessly, including MISSING
     against NULL, numeric types, duplicate keys and out-of-range numbers;
   - it must reject stale inputs.

   Those reports kept plan reuse as a diagnostic, and asked for a native
   prepared-data pilot before any session API. DuckDB's numbers bound what such a
   pilot could gain: an explicit cache for repeated analysis of the same files would
   pay off after roughly 6–11 queries.

### What not to copy

- **Startup and schema detection.** DuckDB pays about 18 ms to start and about 29 ms
  to detect a schema on every query. logq starts in 2.4 ms and needs no schema, the
  right trade for one-off log queries.
- **Baseline memory.** On one thread, logq streams in 7.5–12 MiB against DuckDB's
  63–68 MiB.
- **Thread scheduling.** logq's newline-aligned memory-mapped tasks already scale
  better than DuckDB's on this host (7.1× against 5.2×). Effort belongs in per-row
  CPU and in the operators that serialize on the consumer thread.

## Caveats

- **Scope.** This is one synthetic dataset with nine flat fields, on one laptop, with a
  warm cache.
- **Schema detection.** Unless stated otherwise, the DuckDB times include it, which is
  how DuckDB is usually invoked on a raw file.
- **DuckDB agent mode.** DuckDB 2.0.1 turns on an "agent mode" when `AI_AGENT` is set
  and stdout is not a terminal, and these runs were launched with that set. A control
  with `-no-agent` differed by at most 7%, in no consistent direction.
- **Sampling.** The stack samples attribute self time. The labels show where time
  went; they are not measured speedups.
- **Harness compatibility.** The harness DuckDB answer check in
  `scripts/bench_e2e/benchmark.py` fails with DuckDB 2.0.1: `-csv` now prints a header
  row (`count_star()`), which the check parses as a number. This comparison used its
  own answer check instead. Passing `-noheader`, or skipping the first row, would fix
  the harness.

## Reproduce

The raw hyperfine JSON, the answer-checked summaries, the DuckDB profiles, the logq
stack samples and the runner (`run.py`) are in
`scripts/bench_e2e/results/duckdb-2026-11-30/`, which is ignored by Git. The runner
needs `duckdb` and `hyperfine` on `PATH`. It checks every answer, then times the query
and measures its peak RSS. Its third argument is the thread setting: `default` or `1`.

```sh
scripts/bench_e2e/gen_data.py
R=scripts/bench_e2e/results/duckdb-2026-11-30
python3 $R/run.py LOGQ_BIN DATA_FILE default OUT_DIR                  # extended queries
CATALOG=harness python3 $R/run.py LOGQ_BIN DATA_FILE default OUT_DIR  # harness queries
```
