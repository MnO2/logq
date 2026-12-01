# High-cardinality GROUP BY (2026-11-30)

The [DuckDB comparison](2026-11-30-duckdb-comparison.md) found that grouping 4.68 million
JSONL rows by a unique key took logq 1,149 ms and 2,952 MiB with default threads, against
DuckDB's 193 ms and 670 MiB. About 620 ms of it was single-threaded work on the consumer
thread after the parallel scan: merging the 12 worker states one after another, then
finishing the merged state. Its recommendation 3 proposed three steps in the style of
DuckDB's radix-partitioned aggregation. This report measures each step, as committed on the
branch `perf/high-cardinality-groupby`.

**Summary.** With default threads, the unique-key query went from 1,137 ms to 454 ms
(2.5× faster) and its peak RSS from 2,936 MiB to 1,360 MiB. On one thread it went from
2,934 ms to 2,065 ms and from 1,497 MiB to 772 MiB. The merge and finish, single-threaded
work of about 285 ms even after the first two steps, now take about 37 ms in parallel.
Grouping by 9 or 10,000 keys is unchanged within measurement noise. DuckDB took 193 ms and
670 MiB on this query, so the gap with default threads fell from 5.9× to 2.3×.

## Setup

| Item | Value |
| --- | --- |
| Host | Apple M4 Pro (8 performance + 4 efficiency cores), 24 GB, macOS 27.0.1 |
| logq | Release builds (rustc 1.97.0) of the branch commits listed below |
| Data | `scripts/bench_e2e/gen_data.py --sizes 1gb`, seed `20260711`: `jsonl-1gb.jsonl`, 4,680,190 rows, SHA-256 `cc87df3720c3e5b7703874bd2181f34600a928d33bdd73cb223b2531385e4801` (the comparison's file) |
| Timing | hyperfine 1.20.0, `-N --warmup 1 --runs 5`, all five builds in one hyperfine invocation per query and thread setting, in two rounds with the builds in opposite orders. Warm page cache. |
| Memory | Peak RSS from `/usr/bin/time -l`, median of three separate runs, in MiB |
| Threads | Default: 12 workers. One thread: `--threads 1` |
| Answers | Before timing, every build's CSV answer was checked to be identical to the baseline's (row order ignored for `status`, which has no ORDER BY) |

Other sessions and applications were running on the host (load average 4–12), so medians
moved between invocations; each table compares builds measured side by side.

| Build | Commit | Change | Binary SHA-256 |
| --- | --- | --- | --- |
| base | `019a19e` | `verify/lean-model`, before this work | `52eeee7d…` |
| step 1 | `b92d7db` | Stored key hashes, one probe per key, reserve before merging | `c2c67661…` |
| step 2 | `8757bea` | Flat group storage, each key once | `50ebcfa6…` |
| step 2b | `611556c` | Boxed t-digest: 40-byte accumulator slots instead of 96 | `7724fe26…` |
| step 3 | `dab6a1a` | Parallel partitioned merge and finish | `51adcee1…` |
| final | `6b1c546` | Step 3, and each state keeps a copy of the key hasher | `7136a72b…` |

Queries:

- `unique`: `select request_id, count(*) as n from it group by request_id order by n desc, request_id asc limit 5` (4,680,190 groups)
- `path`: `select path, count(*) as n from it group by path order by n desc, path asc limit 10` (10,000 groups)
- `status`: `select status_code, count(*) as count from it group by status_code` (9 groups)

## Results

Each cell is the median of ten runs: two rounds of five, with the builds in opposite orders,
so that load that drifted during a round does not favour one build. The range of the ten
runs is in brackets.

### Unique key (4,680,190 groups)

| Build | Default threads | Peak RSS | One thread | Peak RSS |
| --- | ---: | ---: | ---: | ---: |
| base | 1,137 ms [1,110–1,186] | 2,936 MiB | 2,934 ms [2,722–3,315] | 1,497 MiB |
| step 1 | 808 ms [760–882] | 2,523 MiB | 2,569 ms [2,400–5,557] | 1,445 MiB |
| step 2 | 750 ms [720–911] | 2,065 MiB | 2,145 ms [2,005–2,374] | 1,022 MiB |
| step 2b | 659 ms [639–684] | 1,782 MiB | 2,037 ms [1,932–2,424] | 771 MiB |
| step 3 | 454 ms [439–990] | 1,360 MiB | 2,065 ms [1,986–2,424] | 772 MiB |

Each step's own gain, measured against the previous build in separate runs while the work
progressed (default threads / one thread): step 1 1,098 → 809 ms / 2,788 → 2,510 ms; step 2
791 → 697 ms / 2,401 → 1,950 ms; step 2b 706 → 631 ms / 1,950 → 1,877 ms; step 3 691 →
445 ms / unchanged. Step 3 does not change the one-thread path, which has no merge.

### Fewer groups

The `path` query groups 10,000 keys, so its 12 worker states hold 120,000 groups and take the
parallel merge of step 3; `status` groups 9 keys and keeps the serial merge.

| Build | `status`, default threads | `status`, one thread | `path`, default threads |
| --- | ---: | ---: | ---: |
| base | 214 ms [195–268] | 1,422 ms [1,398–1,508] | 214 ms [207–228] |
| step 1 | 211 ms [198–271] | 1,488 ms [1,401–2,762] | 216 ms [207–239] |
| step 2 | 224 ms [193–304] | 1,418 ms [1,394–1,450] | 206 ms [196–263] |
| step 2b | 226 ms [193–310] | 1,375 ms [1,356–1,465] | 198 ms [187–207] |
| step 3 | 234 ms [204–303] | 1,426 ms [1,415–1,434] | 211 ms [195–232] |

These queries take about 200 ms with default threads, so the load of other work on the host
moved them by up to 50%: in the first round, run in build order, every later build was
slower; in the second, run in reverse order, that trend did not appear. To settle
whether they regressed, the base and the final builds were timed in interleaved pairs
(A B B A …), so that drift affects both equally. The table shows the median ratio of the
pairs, with the interquartile range:

| Case | Pairs | Ratio to base | Interquartile range |
| --- | ---: | ---: | --- |
| `status`, default threads, step 3 | 20 | 1.027 | 0.978–1.067 |
| `path`, default threads, step 3 | 20 | 0.980 | 0.952–1.023 |
| `status`, one thread, step 3 | 10 | 1.011 | 1.003–1.020 |
| `status`, one thread, final | 12 | 1.008 | 0.996–1.011 |

Step 3 left about 1% on the one-thread status query: hashing went through a `OnceLock` on
every row. The final commit hashes with a copy of the hasher kept in each state (0.993× of
step 3), which leaves the query within noise of the base.

## Where the consumer's time went

A temporary timer around `ParallelAggregateStream::consume` (not committed), default
threads, typical of five runs:

| Phase on the consumer thread | Comparison's sample (base) | step 2b | step 3 |
| --- | ---: | ---: | ---: |
| Waiting for the worker states | 546 ms | ≈200 ms | ≈210 ms |
| Merging the states | 338 ms | 160–185 ms | — |
| Finishing (output values) | 286 ms | ≈113 ms | — |
| Partitioned merge and finish, in parallel | — | — | 34–38 ms |

The sampler in the comparison slowed the run down (1,316 sampled ms against 1,149 ms
measured), so its column shows proportions rather than times. After step 3, most of the
remaining time after the scan is the ORDER BY … LIMIT top-N over 4.68 million rows on the
consumer thread, which recommendation 5 (per-worker top-N) addresses.

## What each step changed

1. **Stored hashes.** A group's key hash is computed once, when the worker groups the key's
   first row, and kept with the group. The table (`hashbrown::HashTable`) holds 8-byte
   entries: the hash's high half and the group index. Resizes read only the entries, a probe
   compares a key only when 32 bits of its hash agree, and `merge` reserves room first and
   finds or places each group with one probe. All states share one seeded hasher.
2. **Flat storage.** Groups live in a few vectors in first-occurrence order: stored hashes,
   one byte arena of canonical key encodings with end offsets, and the accumulators with a
   fixed stride per group. `finish` decodes the output values from the encodings. A
   canonical encoding cannot reproduce every first-row value (`-0.0`, NaN payloads, date-time
   offsets, composite values); such groups keep their first row's values beside it, so
   the output is unchanged.
3. **Smaller accumulators (2b).** `AccumulatorState` was 96 bytes because `approx_percentile`
   kept its t-digest inline. Boxing that state makes every accumulator 40 bytes.
4. **Partitioned merge.** When every worker produces one state, the consumer keeps them all.
   From 65,536 groups in total it assigns each group to one of 4 × threads partitions by the
   low half of its stored hash, and merges the partitions in parallel, task by task. A key's
   first group stays in its chunk state; only a key that recurs in a later task gets a
   merged copy of its accumulators. Each chunk state then emits, in parallel, the groups it
   owns in its own order, so the batches in task order are in first-occurrence order.
   `groupAcc_chunks_partitioned` in
   [`lean/Logq/GroupMerge.lean`](../../lean/Logq/GroupMerge.lean) proves that this gives the
   task-order merge, and so the sequential grouping. Fewer groups, or more tasks than workers
   (many shards), keep the serial merge.

All accumulators keep their f64 SUM/AVG and i64 COUNT states until the output, with the same
NULL/MISSING policies; the partition merges combine each key's states in task order, as the
serial merge does. The `--max-memory` tracker is charged for the flat storage, the partition
indexes and merges, and each output batch.

## Peak memory per group

On one thread, the peak comes while `finish` holds both the grouping state and the output
batch of 4.68 million groups. Peak RSS less the 8 MiB of a low-cardinality run, per group:

| Build | Bytes per group at the peak |
| --- | ---: |
| base | 333 |
| step 1 | 322 |
| step 2 | 227 |
| step 2b / step 3 | 171 |

After step 2b a group keeps its 25-byte key encoding, an 8-byte key end, an 8-byte hash, one
40-byte accumulator and about 16 bytes of table (8-byte entries in a table at most 7/8 full),
and the output holds two 32-byte `Value`s per group. Before, each group also had three heap
allocations: its encoded key, its key values and its accumulator vector (a 96-byte
accumulator), and the table held a 32-byte entry.

With default threads, peak RSS also counts the memory-mapped input, which the kernel can
reclaim and `--max-memory` does not count: `status`, which keeps almost no state, peaks at
1,032 MiB. Recommendation 7 of the comparison (map and unmap ranges per task) addresses that
part.

## Reproduce

The runners (`bench.py` checks the answers, then runs hyperfine and `/usr/bin/time -l`;
`combine.py` merges the rounds; `abtest.py` times interleaved pairs), the hyperfine JSON of
every comparison, the summaries, the binaries and their hashes are in
`scripts/bench_e2e/results/high-cardinality-groupby-2026-11-30/`, which Git ignores. For each
commit, run `cargo build --release` and copy `target/release/logq`; then

```sh
R=scripts/bench_e2e/results/high-cardinality-groupby-2026-11-30
D=scripts/bench_e2e/data/jsonl-1gb.jsonl
CASES=unique-default,unique-1 python3 $R/bench.py OUT_1 $D base=BIN_BASE step3=BIN_STEP3
CASES=unique-default,unique-1 python3 $R/bench.py OUT_2 $D step3=BIN_STEP3 base=BIN_BASE
python3 $R/combine.py combined.json OUT_1 OUT_2
python3 $R/abtest.py ab.json $D 20 base=BIN_BASE final=BIN_FINAL status-default status-1
```

The cases are `unique`, `status` and `path`, each with `default` or `1` thread.
