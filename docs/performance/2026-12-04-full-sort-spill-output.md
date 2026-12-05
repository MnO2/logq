# Full ORDER BY, spill to disk, windowed reads and parallel output (2026-12-04)

A roadmap proposal claimed three gaps against DuckDB on the 1 GB JSONL corpus: peak RSS three
to four times higher, a single-threaded full `ORDER BY` that fails instead of spilling under
`--max-memory`, and slow large CSV output. This report checks each claim, describes what was
changed, and gives the measurements. Commits `5372938` … `4d491b9` on
`perf/route4-sort-spill-rss`; base is `65f2cdf`.

**Summary.**

| 1 GB JSONL, 4,680,190 rows, 12 workers | base `65f2cdf` | this branch | DuckDB 2.0.1 |
| --- | ---: | ---: | ---: |
| Peak RSS, `count(*)` / group-by / top-10 | 1,032–1,034 MiB | 11–13 MiB | 270 MiB |
| Full ORDER BY, 2 columns → NDJSON | 1,484 ms | 229 ms | 328 ms |
| Full ORDER BY, 9 columns → NDJSON | 2,867 ms | 377 ms | 567 ms |
| Full ORDER BY, 9 columns → CSV | 6,188 ms | 382 ms | 490 ms |
| 9 columns, no sort → CSV | 5,174 ms | 248 ms | 411 ms |
| Full ORDER BY, 2 columns, peak footprint | 928 MiB | 468 MiB | 972 MiB |
| Same sort under a 64 MiB budget | fails | 0.83 s, 109 MiB | fails at ≤ 512 MB |

Every answer is unchanged: logq's output is byte-identical between the two binaries for every
query, and the sorted row order equals DuckDB's on both full sorts.

## What the claims looked like when measured

1. **"Peak RSS is 3–4× DuckDB's."** True as a number, misleading as a description. The
   baseline's 1,032 MiB was the whole input file mapped into the process: clean, file-backed
   pages the kernel can drop at no cost. Its *private* memory (`peak memory footprint` in
   `/usr/bin/time -l`) was 3–6 MiB against DuckDB's 253 MiB, so in memory actually owned logq
   was already far below DuckDB. The number is still worth fixing — RSS is what monitors and
   container working-set accounting read — but the proposed fix did not work: on macOS
   `madvise(MADV_DONTNEED)` and `MADV_FREE` leave file-backed pages in RSS (a 512 MiB probe
   stayed at 524 MiB under both). Reading instead of mapping does.
2. **"Full ORDER BY is single-threaded, boxed, and cannot spill."** Confirmed, and it was the
   real gap, missed by the 16-query suite because none of its queries sorts without a LIMIT:
   4.5× slower than DuckDB on two columns, 5× on nine, with a 4 GiB footprint for a 1 GiB
   file. `SELECT *` with ORDER BY was worse still (13 s, 6.8 GiB): it runs on the row pipeline,
   whose scan — not its sort — dominates.
3. **"Large CSV output is slow."** Confirmed and larger than stated: CSV went through the row
   adapter, 5.2 s for a nine-column projection that DuckDB writes in 0.41 s. NDJSON was
   batch-native already but formatted on one thread (1.3 s).

## Changes

- **Columnar full sort** (`columnar_sort.rs`, `5372938`). The input batches are retained as
  typed columns. Each row gets one entry of `u64` words — per key an optional type-tag word
  and an order-preserving payload (exact `i64` or binary64 keys, big-endian string prefixes
  sized to the column, up to 32 bytes), then the row position — and the entries are sorted in
  parallel. A key whose prefix cannot decide is compared through the columns before the next
  key. The position word makes the order total, so an unstable sort returns the stable sort.
- **Parallel gather** (`ordered_parallel.rs`, `0e8e865`). Output batches are gathered from
  the retained columns by worker threads, a bounded number ahead, and handed over in order.
- **External merge sort** (`sort_spill.rs`, `b40d810`). When the retained rows outgrow
  `--max-memory`, they are written as a sorted run to an unnamed temporary file and
  collection restarts; the output is the k-way merge of the runs, in several passes when the
  budget cannot buffer all runs at once. Both pipelines spill. The Lean model proves the
  merge equals the stable sort (`kWayMerge_eq_stableSort`, `kWayMerge_passes`), and the
  differential test forces it on every full sort.
- **Windowed reads** (`pipeline/source.rs`, `bd1a81c`). Plain files are read with positional
  reads into one 264 KiB window per worker; nothing is mapped.
- **Batch-native parallel output** (`app/batch_output.rs`, `4d491b9`). NDJSON, JSON and CSV
  are formatted a batch at a time, on up to eight threads once a result exceeds 16 batches,
  and written in batch order.

## Setup

| Item | Value |
| --- | --- |
| Host | Apple M4 Pro (8 performance + 4 efficiency cores), 24 GB, macOS 27.0.1 |
| logq | Release builds (rustc 1.97.0): base `65f2cdf` from a `git archive` export (SHA-256 `926f78a2…`), new `4d491b9` |
| DuckDB | 2.0.1 (`8d78114e90`), `COPY (…) TO '/dev/null' (FORMAT json\|csv)` |
| Data | `scripts/bench_e2e/gen_data.py` seed `20260711`: `jsonl-1gb.jsonl`, 4,680,190 rows, SHA-256 `cc87df37…` |
| Timing | hyperfine 1.20.0, `--warmup 2 --runs 7`, the three commands paired in one invocation per query and format; output discarded by hyperfine; warm page cache; default threads (12). No compiler was running (checked with `ps` before the run). |
| Memory | one `/usr/bin/time -l` run per cell with stdout to `/dev/null`: maximum resident set size and peak memory footprint |
| Answers | SHA-256/MD5 of the full output, base against new, for every query in NDJSON and CSV; for the two full sorts the `request_id` column of the CSV output against DuckDB's (identical order, 4,680,190 rows); budgeted and unbudgeted outputs against each other |

A measurement pitfall worth recording: in zsh, `cmd 2>&1 >/dev/null | grep …` does not
discard stdout — with `MULTIOS` (the default) it is duplicated into the pipe as well, which
added up to 0.7 s to large-output timings in early runs. All numbers here come from hyperfine
or from `>/dev/null 2>file`.

## Timings

Medians in milliseconds; ratios below 1 mean logq is faster.

| Query | Format | base | new | DuckDB | new / base | new / DuckDB |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `count(*)` | NDJSON | 104.1 | 98.8 | 145.8 | 0.95 | 0.68 |
| `group by status_code` | NDJSON | 123.9 | 117.7 | 173.7 | 0.95 | 0.68 |
| `order by latency desc, request_id asc limit 10` | NDJSON | 147.6 | 142.1 | 179.7 | 0.96 | 0.79 |
| `select request_id, latency … order by latency desc, request_id asc` | NDJSON | 1,483.6 | 228.6 | 327.7 | 0.15 | 0.70 |
| | CSV | 2,478.8 | 232.0 | 323.5 | 0.09 | 0.72 |
| `select <9 columns> … order by timestamp desc` | NDJSON | 2,867.0 | 376.7 | 566.9 | 0.13 | 0.66 |
| | CSV | 6,188.2 | 381.9 | 489.8 | 0.06 | 0.78 |
| `select <9 columns> from it` | NDJSON | 1,305.3 | 259.3 | 482.2 | 0.20 | 0.54 |
| | CSV | 5,173.9 | 247.7 | 411.2 | 0.05 | 0.60 |
| `select request_id, path, status_code, latency … where status_code >= 500` | NDJSON | 188.9 | 132.4 | 207.4 | 0.70 | 0.64 |
| | CSV | 710.5 | 138.5 | 203.4 | 0.19 | 0.68 |

The three aggregate queries do not sort or emit much: their 4–5% gain is the windowed reads
(paired separately against the mapping: 2–9% lower medians on four queries). Standard
deviations were 2–6 ms for the new binary, up to 52 ms for the base on the long runs.

Inside the two-column sort, the sort proper — key encoding and parallel sort of 4.68M
four-word entries — takes about 35 ms; the scan about 130 ms; the rest is gathering and
formatting, now in parallel.

## Memory

| Query | Binary | Wall | Peak RSS | Peak footprint |
| --- | --- | ---: | ---: | ---: |
| `count(*)` | base | — | 1,032.0 MiB | 2.9 MiB |
| | new | — | 11.2 MiB | 5.7 MiB |
| | DuckDB | — | 269.5 MiB | 252.7 MiB |
| `group by status_code` | base / new | — | 1,032.6 / 11.8 MiB | 3.5 / 6.2 MiB |
| top-10 | base / new | — | 1,033.6 / 13.3 MiB | 4.4 / 7.5 MiB |
| Full sort, 2 columns | base | 1.42 s | 1,090.9 MiB | 928.3 MiB |
| | new | 0.21 s | 473.5 MiB | 467.8 MiB |
| | DuckDB | 0.33 s | 989.1 MiB | 972.3 MiB |
| Full sort, 9 columns | base | 3.35 s | 3,149.0 MiB | 4,070.6 MiB |
| | new | 0.37 s | 1,538.8 MiB | 1,533.7 MiB |
| | DuckDB | 0.65 s | 2,696.2 MiB | 2,680.1 MiB |

The new footprint of scans is about 3 MiB higher than the base's: the read windows, twelve
of 264 KiB, are private memory where the mapping was not.

### Under `--max-memory`

The base stops with `query exceeded memory budget (--max-memory)` at every budget below the
sort's retained state. The new binary spills and returns the same rows:

| Query | Budget | Wall | Peak RSS | Peak footprint |
| --- | --- | ---: | ---: | ---: |
| Full sort, 2 columns | 256 MiB | 0.82 s | 297.7 MiB | 292.0 MiB |
| | 64 MiB | 0.83 s | 115.1 MiB | 109.1 MiB |
| | 16 MiB | 0.81 s | 48.1 MiB | 42.0 MiB |
| Full sort, 9 columns | 256 MiB | 2.50 s | 316.2 MiB | 273.2 MiB |
| | 64 MiB | 2.65 s | 114.5 MiB | 108.4 MiB |
| | 16 MiB | 4.25 s | 37.3 MiB | 31.4 MiB |

The budget is the estimate of retained state, not an RSS cap: the footprint exceeds it by the
scan windows, formatting buffers and allocator overhead — by about 45 MiB at 64 MiB, less in
proportion as the budget grows. At 64–256 MiB spilling costs 4× on the narrow sort and 7× on
the wide one against sorting in memory: rows cross the run file in a row-oriented encoding
and come back as dynamic values.

For reference, DuckDB 2.0.1 at its default thread count fails the two-column sort with an
out-of-memory error under `memory_limit` of 256 MB and of 512 MB and completes it at 1 GB
(0.37 s); its message suggests fewer threads. This is one configuration, not a general claim
about DuckDB's out-of-core sort.

On the row pipeline (stdin, a 200 MB slice of 914,098 rows, `select * … order by timestamp
desc, request_id asc`): 2.14 s and a 1,288 MiB footprint unbudgeted, as before; 2.49 s and
115 MiB under 64 MiB, with the same output, where the base stops at the budget.

## Not done

- **`SELECT *` with ORDER BY** still runs on the row pipeline (dynamic schema); it is now
  bounded by `--max-memory` but not faster.
- **GROUP BY, DISTINCT, set operations and joins do not spill**; they still stop at the
  budget.
- **Spilled rows come back as dynamic values**, and the run file is not compressed and not
  reclaimed between merge passes.
- The remaining routes of the proposal — typed expression kernels, CLF/Combined/regex batch
  scans, compressed sources in the morsel pipeline, window functions and the optimizer — are
  untouched.

## Verification

`./scripts/verify.sh` (Lean build with the axiom audit, 237 theorems; `cargo test
--all-features` with the differential test required, 400 tables): 0 divergences, including
7,758 runs of full sorts through the forced external merge.
