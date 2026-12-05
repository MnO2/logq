# `SELECT *` with late materialization; a second gap table checked (2026-12-05)

A second review listed where logq still trailed DuckDB after the
[full-sort, spill and output work](2026-12-04-full-sort-spill-output.md). This report
re-measures that table, says which of its proposals were taken up, and gives the measurements
of the one implemented here: `SELECT *` over JSONL files. Commits `ddc2af3` and `71a1c0f` on
`perf/select-star-late-materialization`; base is master `303b171`.

**Summary.** `SELECT *` ran on the row reader — one thread, a record per line before the WHERE
— and was the largest remaining gap. It now runs on the batch pipeline and decodes a record
only for a row it returns.

| 1 GB JSONL, 4,680,190 rows, 12 workers | master `303b171` | this branch | DuckDB 2.0.1 |
| --- | ---: | ---: | ---: |
| `select * … where latency > 4.99` (9,265 rows) | 5,037 ms | 140 ms | 297 ms |
| `select * … where user_agent like '%curl%' and status_code = 503` (85,095 rows) | 5,380 ms | 151 ms | 228 ms |
| `select * … order by latency desc limit 10` | 5,188 ms | 155 ms | 252 ms |
| `select * … where status_code >= 500 order by bytes desc limit 100` | 5,240 ms | 144 ms | 231 ms |
| `select * … where status_code >= 500` (1,276,415 rows) | 5,460 ms | 430 ms | 332 ms |
| `select * from it` (all rows) | 6,013 ms | 1,276 ms | 694 ms |
| `select * … order by timestamp desc` (all rows) | 13,523 ms | 1,664 ms | 598 ms |

Queries that return few rows are 33–36× faster than before and 1.5–2× faster than DuckDB.
Queries that return a large share of the table are 5–13× faster than before and still slower
than DuckDB, because every returned row is decoded into a record and serialized again. The
output of the two binaries is byte-identical for all seven queries, at default threads and on
one thread.

## The second gap table, re-measured

Same host and corpus as the previous report, master `303b171`, hyperfine medians with output
discarded, DuckDB reading with `read_ndjson_auto`. `kernels` is
`perf/route5-typed-projection-kernels` at `3974654`, not merged when this was measured.

| Claim | Reported (logq / DuckDB) | Measured here | Verdict |
| --- | ---: | ---: | --- |
| `SELECT *` + filter, 1 GB | 6,294 / 376 ms | 5,178 / 290 ms | Confirmed; fixed here |
| `SELECT *` + top-10 | 588 / 108 ms at 100 MB | 5,000 / 217 ms at 1 GB | Confirmed; fixed here |
| Small table on the left of a join | 926 / 322 ms; swapped 220 ms | 416 / 197 ms; swapped 130 ms | Confirmed: the build side is always the right input |
| `count(*)` on one thread | 886 / 595 ms | 793 / 542 ms | Confirmed (1.46×) |
| `sum(bytes*2+1), avg(latency*1000+0.5)` | 230 / 175 ms | master 151, kernels 116 / 191 ms | Not reproduced: logq is ahead |
| `lower(method) = 'get' and … like` | 189 / 165 ms | master 168, kernels 173 / 219 ms | Not reproduced: logq is ahead |
| `group by request_id`, 4.68M groups | 570 / 475 ms | 353 / 328 ms | A 7% gap |
| Combined log, 100 MB, `group by status` | 1,201 ms | 1,251 ms | Confirmed: row pipeline, 84 MB/s |
| `IN (SELECT …)`, `EXISTS (SELECT …)` | parse error | parse error | Confirmed; only scalar subqueries parse |

The two expression rows may differ because the reported DuckDB figures were described as
"typed" (an explicit schema instead of auto-detection); this repository's comparisons use
`read_ndjson_auto`.

What was done with the six proposals:

- **`SELECT *` late materialization** — implemented here.
- **Typed expression kernels and computed projections over fixed formats** — already built on
  `perf/route5-typed-projection-kernels`; re-verified independently (`verify.sh`, 1,268 tests,
  244 audited theorems) and waiting to be merged once it is brought up to date with master.
- **CLF/Combined/regex batch scans** and **choosing the join's build side** — confirmed and
  worth doing; proposed as separate tasks. The join one needs care: a join's output order is its
  left input's order, which every pipeline must keep, so the sides cannot simply be swapped.
- **SIMD tokenizer** — the one-thread gap is real, but with default threads logq is ahead, and
  the tokenizer was rewritten days ago on another branch; not taken up.
- **Spill for GROUP BY, DISTINCT and joins**, **`IN (SELECT …)` and CTEs** — real gaps, larger
  pieces of work, not started. Window functions are out of scope for this project.
- **Splitting the large source files** — not taken up while several branches touch them.

## The change

`SELECT *` has no fixed set of columns, so its rows could not be batches of fields. They are
batches of lines:

- The scan decodes only the fields the WHERE and the ORDER BY read and keeps each row's line,
  as `read_line` frames it, in a last string column (`JsonProjection::with_line`,
  `json_batch_scan.rs`).
- Filter, full sort — spilling under `--max-memory` — and bounded top-N are the existing batch
  operators on those columns, parallel where the source allows.
- The record is decoded from its line with the row reader's decoder only for a row that is
  written: on the formatting threads for NDJSON and JSON (`batch_output.rs`), through
  `StarRecordStream` for CSV, the table and the row API (`star_scan.rs`).

The batch scan validates every line it consumes, so the rows before a bad line are written and
the row reader's error follows. A LIMIT without ORDER BY keeps the row reader, which must not
read past the rows it returns; so do stdin, table bindings, nested sort keys and predicates
that may read any field. `lateFilterSort` and `lateFilterTopN` in `lean/Logq/Sort.lean` prove
that decoding last returns the rows of decoding first.

## Setup

| Item | Value |
| --- | --- |
| Host | Apple M4 Pro (8 performance + 4 efficiency cores), 24 GB, macOS 27.0.1 |
| logq | Release builds (rustc 1.97.0): master `303b171` from a `git archive` export, new `ddc2af3` plus the formatting-thread change committed with this report |
| DuckDB | 2.0.1, `COPY (SELECT * FROM read_ndjson_auto(…) …) TO '/dev/null' (FORMAT json)` |
| Data | `jsonl-1gb.jsonl`, 4,680,190 rows, SHA-256 `cc87df37…` |
| Timing | hyperfine 1.20.0, `--warmup 1 --runs 5` (3 for the two all-row queries), the three commands paired per query; output discarded by hyperfine; default threads; no compiler running |
| Answers | MD5 of the full NDJSON output, master against new at default threads and against new at `--threads 1`, for every query: identical |

## Memory and one thread

Single `/usr/bin/time -l` runs, stdout to `/dev/null`.

| Query | Binary | Wall | Peak RSS | Peak footprint |
| --- | --- | ---: | ---: | ---: |
| `where latency > 4.99` | master | 5.59 s | 7.8 MiB | 2.2 MiB |
| | new | 0.13 s | 19.8 MiB | 14.0 MiB |
| | new, `--threads 1` | 0.90 s | 9.2 MiB | 3.6 MiB |
| `where status_code >= 500` | master | 5.25 s | 7.7 MiB | 2.3 MiB |
| | new | 0.39 s | 39.5 MiB | 33.7 MiB |
| `order by timestamp desc` | master | 15.04 s | 4,839 MiB | 6,497 MiB |
| | new | 1.53 s | 1,614 MiB | 1,609 MiB |
| | new, `--max-memory 256MiB` | 2.13 s | 309 MiB | 303 MiB |
| | DuckDB | 0.60 s | 2,389 MiB | 2,278 MiB |

On one thread the selective filter is still 5.5× faster than the row reader: the scan decodes
one field per line instead of a record. The parallel scan holds batches of lines in flight,
which is the 12–30 MiB of added footprint. The full sort retains lines instead of records: a
quarter of the memory, and it now spills.

## Not done

- **Rows returned in bulk are decoded twice**: validated by the scan, then decoded into a
  record and serialized. That is the remaining distance to DuckDB on `select * from it` and on
  the full sort. Writing the normalized JSON straight from the line would need the row
  reader's rules — number spelling, escapes, the last of duplicate keys — without the record.
- **CSV and table output of `SELECT *`** decode on one thread: the CSV writer checks every
  record against the width of the first.
- **A LIMIT without ORDER BY** stays on the row reader, by design.
- **Fixed formats, CLF, Combined and regex sources** are unchanged.
