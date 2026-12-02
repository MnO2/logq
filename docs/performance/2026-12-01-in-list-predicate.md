# IN-list predicates as bitmap columns (2026-12-01)

The [DuckDB comparison](2026-11-30-duckdb-comparison.md) found (recommendation 6) that on
one thread `x_in_lists` — `select count(*) from it where region in ('us-east-1',
'eu-west-1') and method in ('GET', 'POST')` over the 1 GB JSONL file — took 12–21% longer
than the other single-scan filter and aggregate queries, while DuckDB showed no extra
cost for IN. The recommendation asked for a profile before any change. This report holds
the profile, the change (committed as `c6e9cb0` on this branch), and the paired
measurements.

**Summary.** The whole gap was the two IN predicates falling out of the bitmap kernels
into per-row interpretation. IN/NOT IN over a column with batch-invariant items now
builds its truth as bitmaps (one cached two-pass string filter, or a dictionary match
table, for all string items at once; per-item `Equal` columns otherwise). On one thread
`x_in_lists` went from 1.504 s to 1.239 s (1.21×), from +23.0% over the `x_case_agg`
control to +0.8% — the parity DuckDB shows. With default threads it went from 204 ms to
181 ms (1.13×) and from 2.04 s to 1.73 s of user CPU. Answers are byte-identical, the
control is unchanged, and `./scripts/verify.sh` passes with 1,000 differential scenarios.

## Setup

| Item | Value |
| --- | --- |
| Host | Apple M4 Pro (8 performance + 4 efficiency cores), 24 GB, macOS 27.0.1 |
| logq | Release builds (rustc 1.97.0): base `a4981e4` (SHA-256 `0a2d31b8…`), fixed `c6e9cb0` (SHA-256 `ed8ad648…`) |
| Data | `scripts/bench_e2e/gen_data.py` seed `20260711`: `jsonl-1gb.jsonl`, 4,680,190 rows, SHA-256 `cc87df37…` (the comparison's file) |
| Timing | hyperfine 1.20.0, `-N --warmup 1 --runs 5` (default threads: `--warmup 2 --runs 10`), base and fixed paired in one invocation per query and thread setting, while holding this host's shared benchmark lock. Warm page cache. An earlier overlapped measurement agreed (1.493 → 1.265 s on one thread, 204 → 182 ms with default threads). |
| Profile | `/usr/bin/sample <pid> 1 1` while the query ran under `--threads 1` |
| Answers | Counts compared directly; the row-emitting variant `select request_id, region, method … where region in (…) and method in (…)` compared by SHA-256 of the full CSV, base against fixed, at `--threads 1` and default threads |

## Profile: where the 12–21% went

On `a4981e4`, 121 of 610 main-thread samples (19.8%) of the single-threaded `x_in_lists`
run sat in `evaluate_batch_predicate`, split between the two IN conjuncts (67 + 54).
`evaluate_truth` (`src/execution/batch_predicate.rs`) had kernel paths for
column-versus-constant comparisons, IS NULL/MISSING and LIKE, but `Formula::In` fell
through the catch-all into `evaluate_scalar_truth`: a `BoundFormula` bound once per batch,
then evaluated row by row — per active row an owned `Value` extracted from the column
(`BatchToRowAdapter::extract_value`), each constant item cloned and compared with
`Value::eq`. The sibling queries' `=`, `>=` and LIKE filters all stayed in the typed
kernels, which is the whole difference the comparison saw: both suspicions in the
recommendation (leaving the bitmap kernels, comparing the list one element at a time per
row) were right, and the list was not re-planned per row — binding was already per batch.

## The change

`evaluate_truth` now handles `Formula::In`/`Formula::NotIn` when the subject is a plain
single-attribute column and every list item is batch-invariant (a literal, or a scope name
that is not a column). The membership truth (`evaluate_column_in_truth`) is TRUE where
some item equals the row value, UNKNOWN where nothing matched and the row value or an item
is NULL/MISSING, FALSE elsewhere — with `Value` equality, exactly the OR of the per-item
`Relation::Equal` column truths:

- `Utf8` columns test all string items in one `evaluate_cached_two_pass` call (each
  distinct string hashed once per batch, compared against the few needles once);
- `DictUtf8` columns mark matching dictionary entries in one match table and broadcast it
  over the codes;
- other columns (Int32, Float32, Mixed, …) OR the per-item `Equal` truths, so the NaN
  kernel gate and the row-wise `compare_ref` fallback apply per item unchanged. Items of
  a type that cannot equal the column's values only keep NULL/MISSING rows UNKNOWN, which
  the validity mask already does.

NOT IN is the three-valued NOT of that truth, as in the `Formula::Not` arm. Subjects that
are not plain columns, items that are expressions (which the row evaluator evaluates per
row, stopping at the first match, so their errors surface for exactly the same rows), and
empty lists keep the row fallback.

## Measurements

Paired hyperfine means ± σ, 1 GB JSONL:

| Query | Threads | base `a4981e4` | fixed `c6e9cb0` | Ratio |
| --- | --- | ---: | ---: | ---: |
| `x_in_lists` | 1 | 1.504 s ± 0.081 | 1.239 s ± 0.006 | 1.21× |
| `x_case_agg` (control) | 1 | 1.223 s ± 0.028 | 1.229 s ± 0.026 | 1.00× |
| `x_in_lists` | default (12) | 203.7 ms ± 5.9 | 180.6 ms ± 6.9 | 1.13× |

`x_in_lists` user CPU with default threads fell from 2.04 s to 1.73 s; at 12 workers the
scan hides most of the predicate's wall time, so the CPU saving is the clearer signal
there. The IN overhead over the control went from +23.0% to +0.8%. In the single-threaded
profile the predicate's
share fell from 19.8% (121/610 samples, row loop) to 6.3% (50/790, almost all hashing in
the shared two-pass filter cache). An intermediate version that evaluated one `Equal`
kernel per item measured 1.46 s and 14.7%; fusing the string items into one pass closed
the rest.

Answers: the count (1,560,063), the NOT IN count of a three-item variant (2,340,095), and
the SHA-256 of the full row-emitting CSV are identical between base and fixed at both
thread settings.

## Semantics and verification

Three-valued logic is pinned by new tests
(`batch_in_and_not_in_match_row_semantics_across_column_types`,
`batch_in_respects_selection_and_scope_shadowing` in `src/execution/batch_predicate.rs`)
that compare the batch result against the row evaluator across Utf8, DictUtf8, Int32,
Float32 (with and without NaN) and Mixed columns; item lists with NULL, MISSING,
cross-typed and non-constant members; NOT wrappers that expose UNKNOWN-versus-FALSE
confusions; selection vectors; and scope shadowing. `Value` equality still never equates
Int with Float, and NaN = NaN stays true (the Float32 per-item path keeps the existing
NaN kernel gate). In the Lean model (`lean/Logq/Formula.lean`) IN is a leaf of the batch
skeleton, so no definition changed; `./scripts/verify.sh` with
`LOGQ_DIFF_SCENARIOS=1000` — whose generator draws IN subjects and items as columns,
literals and arithmetic — passes, as do fmt, clippy `-D warnings` and
`cargo test --all-features`.
