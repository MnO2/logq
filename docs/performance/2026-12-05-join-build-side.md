# The build side of an INNER join follows the sizes of its inputs (2026-12-05)

The [second gap table](2026-12-05-select-star-late-materialization.md) confirmed that a
join's speed depended on how it was written: the hash table was always built on the right
input, so `small JOIN large` hashed the large table on one thread. This report covers the
change that removes that dependence for `INNER` joins. Commits `9b57f3e` … `c086a99` on
`claude/optimistic-jones-8b8c2f`; base is master `702e18e`.

**Summary.** When the left input's files hold at most half the bytes of the right input's,
the table is built on the left input, and the left input's row order is restored by
bucketing rather than given up. The output is the same bytes as before on every pipeline and
thread count.

| 1 GB JSONL (`it`, 4,680,190 rows), 12 workers | master `702e18e` | this branch | DuckDB 2.0.1 | swapped spelling, this branch |
| --- | ---: | ---: | ---: | ---: |
| **`dim JOIN it`: 100,000 of the rows of `it` match** | | | | |
| `select count(*) …` | 476 ms | 146 ms | 169 ms | 146 ms |
| `select dim.tier, count(*), sum(it.bytes) … group by dim.tier` | 492 ms | 146 ms | 186 ms | 146 ms |
| `select … order by latency desc, request_id asc limit 10` | 447 ms | 136 ms | 172 ms | 146 ms |
| **`paths JOIN it`: every row of `it` matches** | | | | |
| `select count(*) …` | 268 ms | 161 ms | 161 ms | 127 ms |
| `select it.method, count(*), sum(paths.shard) … group by it.method` | 401 ms | 193 ms | 169 ms | 151 ms |
| `select … order by latency desc, request_id asc limit 10` | 608 ms | 233 ms | 172 ms | 166 ms |

A join that few right rows match takes about 3.3× less time than before (3.25–3.37×), as
little as the same join written the other way round, and 13–21% less than DuckDB. A join
that every right row matches takes 1.7–2.6× less time than before; it is level with DuckDB
for `count(*)`, 14% slower for the aggregate and 36% slower for the top-10, and 1.3–1.4×
slower than its swapped spelling. That
remaining distance is the price of the order: to emit the left rows in order, each with its
matches, the matching right rows must be stored and then read back grouped by key, where the
swapped spelling streams the large table once (see [what remains](#what-remains)).

Peak memory falls in every case, because only the right rows that match are kept:

| Query | master `702e18e` | this branch | this branch, `--threads 1` |
| --- | ---: | ---: | ---: |
| `dim JOIN it`, `count(*)` | 418 MiB | 20 MiB | 15 MiB |
| `paths JOIN it`, `count(*)` | 287 MiB | 182 MiB | 168 MiB |
| `paths JOIN it`, aggregate | 344 MiB | 230 MiB | 224 MiB |
| `paths JOIN it`, top-10 | 481 MiB | 339 MiB | 319 MiB |

## What the investigation found first

The brief proposed two designs: (a) swap the inputs under consumers that do not read the
order, or (b) build on the left and still emit in left order. Before choosing,
[`tests/join_build_side.rs`](../../tests/join_build_side.rs) pinned where the order of a
join's output shows, by running `p JOIN q` and `q JOIN p` on the stdin row reader and on the
batch pipeline at one and four threads:

| Consumer | `p JOIN q` | `q JOIN p` |
| --- | --- | --- |
| rows | `(p1,q2) (p1,q3) (p2,q1)` | `(p2,q1) (p1,q2) (p1,q3)` |
| `first(q.u)`, `last(p.t)` | `q2`, `p2` | `q1`, `p1` |
| `sum(q.g)` over `1e100, -1e100, 1.0` | `1.0` | `0.0` |
| `max(p.v)` over `1, 1, 1.0` | `1` | `1.0` |
| `min(q.w)` over `0.0, 7, -0.0` | `0.0` | `-0.0` |
| `group by p.k` | `k=1`, then `k=2` | `k=2`, then `k=1` |
| `distinct p.v` | `1` | `1.0` |
| `order by v asc` (all rows tie), `limit 2` | `q2, q3` | `q1, q2` |
| `count(*)`, `sum` of integers, a sort without ties | same | same |

The brief expected `MIN` and `MAX` to be order-blind. They are not: they return the first of
numerically equal values, so `1` or `1.0`, and `0.0` or `-0.0`, depending on the order. On
JSONL, whose columns have no declared type, a swap is therefore provably unobservable under
little more than a global `COUNT`. So design (b) was taken alone: it needs no analysis of the
consumer, and it applies to plain selects, `DISTINCT`, and `ORDER BY … LIMIT` as well.

Two findings corrected the first notes of this work: `ORDER BY x` needs an explicit `asc` or
`desc` (the qualified name was not the problem), and `request_id` is unique in the corpus, so
the brief's `dim` join matches only 100,000 right rows. A join in which every right row
matches is a different cost case; it is the second half of the table above.

## The change

- **Tag.** The left input goes into the usual `HashJoinTable`. The right input is then read
  once, by the morsel workers where it is a parallel input (`WorkerOp::JoinKeyTag`): a row
  whose key some left row has is kept and tagged with that key's bucket, the first left row
  with the key; every other row is dropped. The input is read to its end either way.
- **Bucket.** The kept rows are stored and chained per bucket in arrival order
  (`HashJoinTable::build_bucketed`). This is the one sequential step.
- **Replay.** The left rows are replayed in their order through the existing probe, which
  reads each row's chain instead of hashing its key. Output plan, column scopes, residual
  evaluation and error handling are the existing code. With several threads the join is the
  source of a morsel pipeline (`PipelineSource::BucketJoin`): a morsel is a contiguous range
  of left rows, cut by the number of candidate pairs, so the workers emit the join and run
  the filters, projections, partial aggregation and top-N above it.

`lean/Logq/Join.lean` proves the equalities this relies on: `bucketJoin_eq_joinSpec` (the
bucketed join returns the nested-loop join's rows, order and first error, for every residual
predicate, including one that fails), `tagRows_chunks` and `bucketJoin_chunks` (tagging and
emission are the same at every morsel split), and for the road not taken
`joinSpec_swap_perm` (a swapped join is the same multiset when the residual cannot fail) with
the counterexamples `swap_changes_order` and `swap_changes_first`. `Audit.lean` checks 262
theorems, 13 of them new.

**Float sums.** Before this change a join with a small left input was aggregated on one
thread, so its float `SUM` and `AVG` were the sums of the rows in order at every thread
count. Ranges of left rows follow neither threads nor shards, and merging their partial float
sums would have changed the last bits. They are kept exact: `AVG` is aggregated on the
consumer from the rows the workers emit in order, and a `SUM` that added a float in some
range is taken again from the join's rows in order (the tables are in memory). `COUNT`, `MIN`,
`MAX`, `FIRST`, `LAST` and integer `SUM` merge exactly from the ranges. A test pins this with
`1.0 + 1e100 + -1e100`; without the second pass it returns `5.5` for `4.5`.

**The choice.** `explain` prints it:

```text
Hash join build side: left (left input 4800000 bytes, right input 1073741862 bytes)
```

It reads the sizes of the plan's files and nothing else: two `stat` calls, the same on every
run, no scan. Standard input, gzip files (whose size says little about their rows) and join
subtrees have no known size and keep the right side, as do `LEFT` and `RIGHT` joins and the
row operators. The threshold of one half was measured, with the build side forced each way
on one binary (`db6f28a`) for `part JOIN it` on the unique `request_id`, where `part` is a
prefix of `it`:

| Left input, as a share of the right | built on the right | built on the left |
| --- | ---: | ---: |
| 1/1 | 965 ms | 1,166 ms |
| 1/2 | 926 ms | 757 ms |
| 1/4 | 782 ms | 537 ms |
| 1/8 | 750 ms | 451 ms |
| 1/16 | 565 ms | 371 ms |

At equal sizes the left-side build reads no less and adds the bucketing; from half the size
down it wins.

## Memory under `--max-memory`

Built on the left input, a join retains the left rows with a present key and their hash
index, the right rows whose key some left row has (each once, however many left rows share
the key), and one chain link per row. Both tables are charged to the query's tracker, or to
one 512 MiB build ceiling for the two when there is no budget.

- A left-side build that cannot be charged is discarded with its reservations, and the join
  is built on the right input instead, so the join's own tables never exceed a budget that
  the right-side build fits. The same fallback serves an input that fails: the right-side
  build reads the inputs again and reproduces the rows and the error the join had before.
- A selective join now fits budgets it did not: `dim JOIN it` with `--max-memory 64MiB`
  failed on master (`query exceeded memory budget`) and runs here in 0.15 s; at 8 MiB
  neither build fits and both fail with that error.
- When every right row matches, the left table is charged in addition to what the
  right-side build retains, for the life of the join. That part is not available to the
  operators above it.
- The estimate is of retained state. The probe's working memory is outside it, as before:
  it materializes the output of one batch of left rows at a time. With the join emitted by
  twelve workers that briefly raised the peak footprint of `paths JOIN it` above master's
  (557 against 282 MiB for `count(*)`); the replayed left batches are now cut by their
  candidate pairs (`c086a99`), which gives the figures in the second table above.

## Setup

| Item | Value |
| --- | --- |
| Host | Apple M4 Pro (8 performance + 4 efficiency cores), 24 GB, macOS 27.0.1 |
| logq | Release builds (rustc 1.97.0) from `git archive` exports: master `702e18e` (SHA-256 `a8255567c3fa…`), new `c086a99` (`5367e04513f0…`) |
| DuckDB | 2.0.1, `duckdb -init /dev/null -csv -noheader :memory: "<sql>"` with `read_ndjson_auto('<file>')` for each table |
| Data | `it`: `jsonl-1gb.jsonl`, 4,680,190 rows, SHA-256 `cc87df3720c3…`. `dim`: 100,000 rows `{"request_id", "tier"}`, every 46th `request_id` of `it` (4.8 MB). `paths`: 10,000 rows `{"path", "owner", "shard"}`, one per distinct `path` of `it` (0.9 MB) |
| Timing | hyperfine 1.20.0, `-N --warmup 1 --runs 5`, the three commands paired per query, two rounds with the command order reversed; the tables give the median of the ten samples. Output discarded by hyperfine. Default threads |
| Validity | `ps` sampled every 0.5 s during each round for rustc, cargo, lake, lean, clang, ld; a round with a sighting was discarded and repeated. A query whose two rounds' medians differed by more than 6% for any command was run again |
| Answers | Before timing each query: CSV output of master, new, and new at `--threads 1` byte-identical; equal to DuckDB's as sorted lines (in order for the `ORDER BY` queries, whose second sort key makes the order total) |
| Memory | Single `/usr/bin/time -l` runs, stdout to `/dev/null`; peak memory footprint |

The queries, with `J` standing for `dim inner join it on dim.request_id = it.request_id`
and `P` for `paths inner join it on paths.path = it.path` (the swapped spellings exchange
the two tables):

```sql
select count(*) as n from J
select dim.tier as tier, count(*) as n, sum(it.bytes) as bytes from J group by dim.tier
select it.request_id as request_id, dim.tier as tier, it.latency as latency from J
  order by latency desc, request_id asc limit 10
select count(*) as n from P
select it.method as method, count(*) as n, sum(paths.shard) as shards from P group by it.method
select it.request_id as request_id, paths.owner as owner, it.latency as latency from P
  order by latency desc, request_id asc limit 10
```

All twelve queries, medians in ms:

| Query | master | new | DuckDB |
| --- | ---: | ---: | ---: |
| `dim JOIN it` count | 475.5 | 146.3 | 169.1 |
| `it JOIN dim` count | 141.9 | 146.1 | 182.5 |
| `dim JOIN it` aggregate | 491.9 | 145.8 | 185.6 |
| `it JOIN dim` aggregate | 142.7 | 146.3 | 180.6 |
| `dim JOIN it` top-10 | 446.9 | 136.0 | 171.5 |
| `it JOIN dim` top-10 | 143.2 | 146.0 | 182.5 |
| `paths JOIN it` count | 267.5 | 161.1 | 161.2 |
| `it JOIN paths` count ¹ | 128.1 | 126.9 | 165.1 |
| `paths JOIN it` aggregate | 401.1 | 192.9 | 169.2 |
| `it JOIN paths` aggregate | 148.1 | 151.1 | 176.7 |
| `paths JOIN it` top-10 | 608.1 | 233.0 | 171.7 |
| `it JOIN paths` top-10 ² | 158.9 | 165.8 | 168.4 |

The swapped spellings (`it JOIN …`) take the right-side build as before. On them the new
binary measures between 1% faster and 4% slower than master, slower in five of the six
cells (2.3% at the median). The difference is real and small: the scan is unchanged (a
filter-only `count(*)` uses 1,234 ms of CPU against master's 1,239 ms), and the probe's key
lookup became a function shared with the tag operator. On one thread `it JOIN dim`
`count(*)` used 860 ms of CPU against master's 826–835 ms; with the lookup and the probe-row
function inlined into their loops again (the commit after `c086a99`) it uses 848 ms, about
1.5% more than master. The tables here were measured with `c086a99`.

¹ DuckDB's two rounds differed by 6.6% (161.8 and 172.5 ms); two other runs of this query
gave 127.7 / 127.5 / 161.9 and 124.5 / 125.7 / 160.9.

² Taken in a later, quieter window, its rounds within 1.2%. Four earlier attempts at this
query, made while the host was under interactive load (load average 19), failed the 6%
check and were discarded.

On one thread (single runs) `dim JOIN it` `count(*)` takes 0.91 s against master's 1.19 s,
and `paths JOIN it` `count(*)` 1.01 s against 1.00 s: without workers the gain is only the
smaller table.

## What remains

- **`LEFT` and `RIGHT` joins** keep the right-side build. A left join pads unmatched rows
  from the right input's first row (`first_row_present`, `saw_any_row`), which the tagged
  right input does not carry. `bucketJoin_eq_joinSpec` already covers the `LEFT` case in
  the model; the tag operator would have to pass the first row's presence along.
- **The all-match case** is still 1.3–1.4× slower than the swapped spelling. Two steps
  account for it: storing the matching right rows is sequential, and emission gathers them
  back grouped by key, which is random access over the stored rows. Building the stored
  rows in the workers (per-morsel segments) would remove the first; the second is inherent
  in emitting the left input's order.
- **A plain swap under a global `COUNT`** (design (a)) was not built. It should bring
  `count(*)` over an all-match join from 161 ms to about the swapped spelling's 127 ms
  (an estimate, not a measurement), and it helps that one consumer only.
- **Sizes of gzip inputs and of join subtrees** are unknown to the choice, so those joins
  keep the right side.
- **A failed left-side build under a fused pipeline** can be attempted twice before the
  right-side build runs, since the fused planner and the node's own builder each try it.
  This costs time only on a query that fails or exceeds its build memory.
- Found on the way and left as they are (recorded in
  [the verification guide](../verification.md#7-deviations-and-open-findings)): when a
  join's build input fails, the row reader's JSON writer has already written `[` and the
  batch pipeline has written nothing; in a join of three tables the row reader loses the
  first table's alias when a row of the third has a field of that name; and `ORDER BY x`
  without `asc` or `desc` is a parse error.

## Reproducing

```bash
cargo build --release
```

The runner used here builds its commands from the list above, checks the answers, watches
for compilers and writes one hyperfine JSON file per round; the raw files of this run are in
the session's scratch directory and are not part of the repository. A single cell:

```bash
hyperfine -N --warmup 1 --runs 5 "target/release/logq query --output csv --table it:jsonl=scripts/bench_e2e/data/jsonl-1gb.jsonl --table dim:jsonl=dim.jsonl 'select count(*) as n from dim inner join it on dim.request_id = it.request_id'"
```
