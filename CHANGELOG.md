# CHANGELOG — PartiQL Implementation Progress

## Unreleased — Scalar subqueries evaluated once; stdin read at most once; faster `count(*)` and hash join builds; `explain --analyze`; parallel `COUNT(DISTINCT)`, `PERCENTILE_DISC` and `APPROX_COUNT_DISTINCT`; faster CSV/compressed aggregation and top-N; vectorized computed `WHERE` comparisons, string filters and `LIKE`; parallel stdin (2026-12-06)

### Fixed

- **Scalar subqueries returned wrong answers and ran once per row (verification finding #21)**: `(SELECT …)` used as a value was evaluated again for every outer row with that row's fields in scope, so an unqualified column the outer table also has named the outer row's value: `select v, (select max(v) from it) as x from it` returned each row's own `v`, and `where v >= (select max(v) from it)` kept every row (the README's own `sent_bytes > (select avg(sent_bytes) from it)` example was affected). The query also took quadratic time. `Expression::materialize_subqueries` now evaluates each scalar subquery once, before the outer query, like `IN` and `EXISTS` (`SemiJoinSet::eval_scalar`), so the outer query can run in batches and in parallel: on the 1 GB benchmark corpus `select count(*) from it where latency > (select avg(latency) from it)` takes 0.38 s, with DuckDB's answer.
- **Scalar subqueries with several rows or columns are errors** (SQL's cardinality rule, as DuckDB): a SELECT list of several expressions is rejected while planning (`scalar subquery must return exactly one column, but its SELECT list has N`, also by `explain`); a second row, or a `SELECT *` row with several fields, fails when the subquery runs (`scalar subquery returned more than one row` / `… must return exactly one column`). They used to give the first column of the first row. No row is still `NULL`. Only two rows of the subquery are read.
- **Queries that read stdin twice answered from an empty second read (finding #22)**: a subquery over the outer stdin table, both sides of a set operation over stdin, or a CTE over stdin used twice saw standard input already consumed (`select v from it union all select v from it` returned 3 rows for 6). The planner now counts every stdin scan of the plan, subqueries included, and rejects a second one (`Stdin can only be read once …`), generalising the existing join check.

### Added

- **`logq explain --analyze`** runs the query, discards its rows, and prints the tree of operators that actually ran, with the row count and elapsed time (`src/execution/plan_trace.rs`). Every batch and row stream describes itself and lists the streams it reads; the parallel sinks report their source kind, worker count, morsel cut, worker stages, aggregates and top-N pruning, and `ORDER BY` whether it is a top-N or a full sort. The tree is read from the executed streams, so unlike the plain `explain` it cannot disagree with execution; `tests/explain_analyze.rs` uses it to pin queries to their pipeline.
- The plain `explain` now predicts the batch pipeline for scalar subqueries, which are replaced by their value before execution; field analysis no longer treats a scalar subquery as reading every outer field.

### Performance

- **JSONL `count(*)` keeps the key prediction (`src/execution/json_reader.rs`)**: with no field to read, `KeyResolver::resolve` returned before remembering any key, so the window scanner's raw-byte key match (`match_predicted_quoted`) never hit and every key was decoded and validated: `count(*)` was 1.5× slower than `count(*) where region is not missing`. Keys are now remembered as `None`. 1 GB JSONL, 4.68M rows: one thread 926 → 531 ms (median of 9; DuckDB 2.0.1 with an explicit schema: 479 ms), default threads 112 → 74.5 ms (DuckDB: 86.8 ms).

- **Hash join tables are built in one pass (`src/execution/batch_hash_join/table.rs`)**: `build_int64_index`, `build_utf8_index` and `build_generic_index` kept a `(key, head, tail)` table to chain each key's rows in build order and then re-hashed every key into a second `(key, head)` table (the dense index kept a `tails` array). They now walk the build rows backwards and prepend each row to its key's chain, which gives the same chains (`Join.prepend_chains`) with one table, one hash per row and no second copy at its peak. A self-join of the 1 GB corpus on `request_id` (4.68M build rows, 425K output rows): default threads 476 → 305 ms (DuckDB 2.0.1: 310 ms), one thread 1,582 → 1,394 ms.

- **`COUNT(DISTINCT x)` runs as two groupings (`rewrite_count_distinct`, `src/logical/optimizer.rs`)**: when every aggregate of a GROUP BY is `COUNT(DISTINCT x)` of one plain column that is not a key, the plan is `GROUP BY keys, x` with no aggregate, then `COUNT(x)` per `keys`. The first grouping takes the parallel aggregation path with its partitioned merge, where each group's distinct-value set used to be merged on one thread; NULL and MISSING `x` are kept there and skipped by the count, so a group whose values are all absent still counts 0. 1 GB JSONL (4.68M distinct `request_id`): ungrouped 562 → 168 ms (DuckDB 2.0.1: 148 ms), grouped by status 499 → 249 ms (162 ms), one thread 1,074 → 926 ms (948 ms); low-cardinality `count(distinct path)` unchanged (120 → 118 ms).
- **`COUNT(DISTINCT x)` is counted where the parallel grouping merges (`PartialAggregateState::finish_distinct_counts`, `src/execution/pipeline/aggregate_sink.rs`)**: the two-grouping plan emitted every distinct `(keys, x)` — 4.68M rows of `request_id` strings for `count(distinct request_id) … group by status_code` — and the outer `COUNT(x)` grouping read them all again on one thread. When the first grouping runs in parallel, the planner now hands it the outer keys and counts instead (`try_build_parallel_distinct_counts`, `with_distinct_counts`): after the partitioned merge, which leaves one owner per distinct pair, each partition counts its owners whose `x` is present per outer key, reading the outer key from the encoded pair key (`skip_any_encoded_value`); the partitions' tables are added up in parallel shards of the outer keys; and each outer group is emitted where its first owner stands, which is its first row, so groups keep first-occurrence order and the first row's spellings, and a group whose `x` is always absent still counts 0. No `(keys, x)` row is built. A first grouping that spills under `--max-memory` is still read back and counted by an outer `BatchGroupByOperator`. 1 GB, default threads, two answer-checked rounds: grouped by status 257/255 → 166/165 ms (DuckDB 2.0.1 with an explicit schema: 159–176 ms; ratio 1.5 → 1.04), over the CSV copy 246/249 → 178/168 ms (161–169 ms); ungrouped 172/172 → 153/146 ms (145–152 ms), CSV 184/176 → 163/157 ms (157 ms); low-cardinality `count(distinct path)` unchanged; one thread unchanged (the two groupings remain).
- **Flat-arena `DistinctKeySet`, integer-only `DistinctNumState`, and parallel radix-partitioned distinct merge (`src/execution/types/accumulator.rs`, `src/execution/batch_groupby/state.rs`, `src/execution/pipeline/aggregate_sink.rs`)**: queries combining `COUNT(DISTINCT)` with other aggregates (`count(*), count(distinct request_id)`), multiple `COUNT(DISTINCT)` columns, or `SUM(DISTINCT)` previously bypassed `rewrite_count_distinct` and fell back to `HashSet<Box<str>>` (per-string heap allocation + double hashing) merged serially on one thread. String distinct sets now store keys in a contiguous byte arena with retained 64-bit hashes (`StrDistinctSet`, single hash per insert, zero per-string allocation), integer distinct sets use 1-cycle multiplicative hashing (`IntDistinctSet` / `DistinctNumInner::IntOnly`), and `PartialAggregateState::finish_merged_with_top_n` merges large per-group `CountDistinct` and integer-only `SumDistinct` sets in parallel across `threads * 4` hash partitions (`countDistinct_partitioned_merge`, `sumDistinct_intOnly_partitioned_merge`; mixed int+float `SUM`/`AVG(DISTINCT)` keep exact first-occurrence order). `HighCardinalityTail` also detects high-cardinality distinct sets on stream sources (CSV/`.gz`/`.zst`/stdin). 1 GB JSONL (`dist`, default threads, answer-checked vs DuckDB 2.0.1 explicit schema): `count(*), count(distinct request_id)` 597.9 → 132.3 ms (DuckDB: 170.6 ms), `region, count(*), count(distinct request_id)` 564.9 → 147.2 ms (DuckDB: 195.8 ms), `count(distinct request_id), count(distinct path)` 630.2 → 149.2 ms (DuckDB: 187.9 ms), `sum(distinct bytes)` 187.7 → 112.1 ms (DuckDB: 148.8 ms), CSV `region, count(*), count(distinct request_id)` 99.6 ms (DuckDB: 184.7 ms).
- **Typed `GROUP BY` output, single-key `Int64`/`Utf8`/`DictUtf8` key stores, direct CSV formatting, and parallel large-batch output (`src/execution/batch_groupby/{column_builder.rs,state.rs,mod.rs,spill.rs}`, `src/app/batch_output.rs`, `src/execution/group_key.rs`)**: `PartialAggregateState::{finish, finish_segment, finish_distinct_counts}`, `records_to_batch`, and `SpilledGroupOutputStream` now emit typed `TypedColumn::{Int64, Float64, Boolean, Utf8, DateTime}` columns directly via `TypedColumnBuilder` (upgrading transparently to `Mixed` only on heterogeneous or composite values) instead of materializing `Vec<Value>` and `CompactString`s for every output cell. Single-column present `Int64` and `Utf8` keys stay packed in specialized `GroupKeyStore::{Int64, Utf8}` buffers with consistent 64-bit hashing across worker promotion, inline `(i64, owner)` probing and borrowed `merge_accumulator_ref` in `merge_partition`, parallel `merges` drop, and lazy per-batch `DictUtf8` code→group caching; `group_key::encode_value` skips redundant UTF-8 scans on `Value::String`; unused `src/simd/filter_cache.rs` was removed. `BatchFormat::Csv` formats typed columns directly with a digit-pair integer writer and `memchr`-accelerated RFC 4180 quoting matching `csv::Writer` byte-for-byte, and `write_batches` activates `FormatPool` immediately for batches with `>= 4,096` rows (fixing single-threaded formatting when partitioned `GROUP BY` returns `threads < 16` huge batches). 1 GB JSONL (`dist`, answer-checked vs DuckDB 2.0.1 explicit schema): `GROUP BY request_id` emitting all 4.68M rows (12T) 294.7 → 153.4 ms (DuckDB `COPY`: 213.8 ms, 0.72×), CSV 3.5M-group emit (12T) 127.1 ms (DuckDB: 189.7 ms, 0.67×), 1T `GROUP BY request_id` top-5 1,128.9 → 879.8 ms (DuckDB: 962.9 ms, 0.91×), 1T `GROUP BY bytes` (`count(*), sum(bytes)`) 880.8 → 797.5 ms (DuckDB: 831.4 ms, 0.96×), 12T `GROUP BY bytes` 205.1 → 176.6 ms (DuckDB: 146.8 ms).

- **`PERCENTILE_DISC` aggregates in parallel and selects its rank in linear time (`src/execution/batch_groupby/mod.rs`, `src/execution/types/accumulator.rs`)**: worker states hold their chunk's values in input order and concatenate in task order, the sequential list, so the aggregate joins the parallel path; finalization selects the rank under (value, input position) instead of sorting every value, which returns the same element (`1` or `1.0` included). 1 GB: ungrouped p95 419 → 143 ms (DuckDB: 127 ms), grouped by status 390 → 151 ms (132 ms), one thread 896 → 623 ms (734 ms). Answers identical.

- **`APPROX_COUNT_DISTINCT` aggregates in parallel**: its HyperLogLog sketches (`pdatastructs`, dense registers, a fixed-key hasher) merge register by register, which gives the registers of one sketch over every value, so the estimate equals the one-thread estimate. It still cannot spill, so a high-cardinality grouping under `--max-memory` stops with the budget error as before. 1 GB, grouped by status over 4.68M `request_id`: 269 → 118 ms (DuckDB 2.0.1: 125 ms).

- **Compressed and CSV inputs: larger chunks for stateful pipelines, and a parallel merge for high-cardinality grouping (`src/execution/pipeline/chunked.rs`, `aggregate_sink.rs`)**: a `ChunkedStream` source (single `.gz`/`.zst` files of every format, plain CSV/TSV) cut 512 KiB chunks for aggregation, DISTINCT and top-N, and each chunk cost a partial state or a heap of top-N candidates built as row records (about 1,100 heaps of 1,000 records for a top-1000 over the 563 MB CSV, 4.1 s of CPU). Without a memory budget the chunks now double every 8 chunks up to 2 MiB (`ramped_chunk_bytes`; sizes depend on the chunk index only, so results are the same at every `--threads`; float `SUM`/`AVG` of these inputs change in their last bits because the chunks end elsewhere). And when a chunk's grouping keys turn out mostly new, the following chunk states are kept and merged at the end by the partitioned parallel merge instead of one by one on the consumer thread; a 1-in-64 sample of the held key hashes notices as soon as a chunk repeats more than half of its keys and goes back to merging one by one. 1 GB as CSV (563 MB), default threads: `ORDER BY bytes DESC LIMIT 1000` 383 → 222 ms (DuckDB 2.0.1: 128 ms), `GROUP BY request_id` top-5 320 → 151 ms (170 ms); `.zst` JSONL top-1000 128 → 103 ms; low-cardinality groupings unchanged. Trade-off: keys that are all new for a long stretch and then recur (the 1 GB CSV concatenated 4 times) take 1.49 → 1.83 s and 596 MB → 1.28 GB peak, because the first stretch's chunk states are held before the merge resumes.

- **`ORDER BY … LIMIT k` keeps one heap per scan worker across its chunks and compares typed keys in place (`src/execution/columnar_top_n.rs`, `src/execution/pipeline/top_n_sink.rs`)**: over a stream source (plain CSV/TSV, `.gz`, `.zst`, stdin) each chunk still started a fresh bounded heap, so the first `k` rows of every chunk, and every later row that beat that chunk's worst, were built as row records, and each chunk sent `k` more candidates to the consumer's heap, which built them as records again. `MorselTopNStream` now keeps one `ColumnTopN` per worker across all the morsels it claims. A candidate's sort keys are compared in place against the worst held row's (typed cells; strings borrowed from the column) and only an admitted row is copied out of its batch, as one `Vec<Value>`. Every row carries its `(morsel, row)` position, which orders tied rows in the heaps and in the consumer's merge of the workers' candidates by `(keys, position)`, so the answer is the sequential stable sort's first `k` rows however the chunks are dealt to workers (`topN_worker_heaps`). The one-thread `BatchOrderByOperator` top-N and the per-batch pruning above a parallel GROUP BY use the same heap; nested-path sort keys keep the row heap. 1 GB as CSV (563 MB), `select request_id, bytes from it order by bytes desc, request_id asc limit 1000`, two answer-checked rounds: default threads 225/220 → 106/106 ms (DuckDB 2.0.1 with an explicit schema: 128/134 ms; CPU 2.3 → 0.48 s), one thread 568/582 → 365/365 ms (545/538 ms); the same query over JSONL 125/129 → 92/91 ms (122/124 ms).

- **`WHERE` comparisons of computed expressions run on the column kernels (`src/execution/batch_predicate.rs`)**: the bitmap evaluator only had typed kernels for `column op constant`; a comparison such as `lower(method) = 'get'` or `bytes * 2 > 1000000` was evaluated row by row as `Value`s. When one side is a batch constant and the other an expression with kernels, the expression is now evaluated by the column kernels of computed projections over the rows the predicate evaluates (`Kernel.frontier_eq_rowMajor`) and compared like a scanned column; if any of those rows fails, or no kernel applies, the row evaluator decides as before, so results and errors are unchanged (`computed_comparisons_in_where_match_the_row_evaluator`). 1 GB, `where lower(method) = 'get' and bytes * 2 > 1000000`: one thread 995 → 689 ms (DuckDB 2.0.1: 768 ms), default threads 150 → 104 ms (125 ms).

- **String filters without hashing, and `LIKE` without a regex where the pattern allows (`src/execution/batch_predicate.rs`)**: `=`, `!=` and ordering comparisons of a `Utf8` column with a string went through a per-batch cache of results per distinct value (`filter_cache`), which hashed every row twice even on unique columns; they now compare each row's bytes (low-cardinality columns arrive as `DictUtf8` and are evaluated per dictionary entry), and a string `IN` list scans up to eight items or probes a set of them. A `LIKE` pattern without `_` whose literal text is one piece between `%`s is decided by byte equality, `starts_with`, `ends_with` or `memmem` instead of the regex (`like_lits_iff`, `like_prefix_iff`, `like_suffix_iff`, `like_infix_iff`, `like_collapse_any_iff` in `lean/Logq/Like.lean`; `like_shapes_decide_like_the_regex` checks every such shape against the regex). 1 GB, one thread: `path like '/api/v1/resource/1%'` 778 → 593 ms (DuckDB 2.0.1: 737 ms), `request_id = 'req-000000123456'` 696 → 592 ms (686 ms).
- **Standard input runs on the batch and parallel pipelines (`src/execution/pipeline/chunked.rs`, `planner.rs`, `types/batch_build.rs`)**: stdin always took the row reader, so `cat app.jsonl | logq …` was 18× slower than reading the file. For JSONL, CSV/TSV and the regex formats, stdin is now read once, in order, by a stream source's framer thread (`ChunkInput::Stdin`) and parsed by the workers, or by the sequential batch scan on one thread; fixed formats (ELB, ALB, S3, Squid) keep the row reader on stdin, because their batch scan reads some lines differently (`docs/verification.md`, section 7). Output and errors are byte for byte those of a file of the same bytes (`tests/stdin_execution.rs`). As before, stdin is not decompressed. 1M rows (219 MiB), `group by status_code`: `cat file |` 451 → 61 ms (DuckDB 2.0.1 reading stdin: 123 ms; the pipe alone takes 55 ms), one thread 134 ms, `< file` 457 → 27 ms (the file itself: 26 ms). The integration tests keep stdin on the row reader, their reference pipeline, through `LOGQ_STDIN_ROW_READER` in `.cargo/config.toml`.

### Verification

- **Lean 4 (`lean/Logq/Audit.lean` checks 330 theorems, up from 311; standard axioms only)**: in addition to the 9 aggregation/top-N/join/scalar-subquery theorems above (`countDistinct_eq_sum_partition_counts`, `countDistinct_partitioned_merge`, `sumDistinct_intOnly_partitioned_merge`, `Sort.topN_worker_heaps`, `Join.prepend_chains`, `countDistinct_eq_count_of_dedup`, `Sort.stableSort_get_eq_ranked`, `scalarValue_*`, `bindScalar_eq_perRow`), added 8 further theorems:
  - `lean/Logq/Split.lean` (`Split.alignedSlice_eq_nextLineStart`, `Split.alignedRange_partition_concat`, `Split.alignedRange_nonempty_boundaries`): proves `FileRangeReader::aligned_range` partitions any byte sequence into exact, non-overlapping, line-bounded slices across arbitrary monotone cutpoints.
  - `lean/Logq/Formula.lean` (`Form.filterConj_prefilter_prefix`, `Form.filterConj_prefilter_all`): proves `RegexPrefilter`'s partial Kleene prefix pushdown preserves exact filter results and downstream error semantics (including `UNKNOWN AND error`).
  - `lean/Logq/IEEE.lean` (`IEEE.clinger_pow10_exact_mantissa`, `IEEE.skipNumber_int_18_lt_i64_max`, `IEEE.skipNumber_float_300_lt_f64_max`): proves Clinger's exact `POW10[0..=22]` mantissa bound (`5^k < 2^53 < 5^23`) and `Scanner::skip_number`'s safe integer (`<= 18` digits) and exponent-free float (`<= 300` integer digits) thresholds.
- **Canonical JSON differential fuzzing (`fuzz/fuzz_targets/canonical_json.rs`, `src/execution/star_scan.rs`)**: added `bench_internals::canonical_json_differential`, a `canonical_json` cargo-fuzz target comparing `star_scan::canonical_json_bytes` byte-for-byte against `RecordDecoder` + `write_json_record` (598,873 local libFuzzer runs in 16 s, 2,533 coverage points, zero divergences), plus a `proptest` generator in `star_scan.rs`.
- **Narrow-scope Miri and Kani harnesses (`src/execution/json_tokenizer.rs`, `src/common/types.rs`, `src/execution/spill.rs`, `Cargo.toml`)**: gated NEON/SSE2 in `find_special` with `not(miri)` and ran `cargo +nightly miri test` across `simd::padded_vec`, `simd::bitmap`, `common::types`, `find_special_swar`, and `lz4` (34/34 tests passed with zero UB); added `#[cfg(kani)]` bounded proof harnesses for `find_special_swar`, `f64_to_exact_i64`, `f64_trunc_to_checked_i64`, `cmp_i64_f64`, `canonical_f64_bits`, and `lz4_compress`/`lz4_decompress`.
- **Test hygiene (`src/app/tests.rs`)**: replaced all 58 remaining `assert_eq!(result, Ok(()))` assertions with exact row/value assertions (and exact JSON/NDJSON/CSV byte assertions for `test_integration_json_output_mode`), removing `run_format_query` so zero `Ok(())`-only query tests remain.
- **Differential testing (`tests/lean_differential.rs`)**: generated scalar subqueries over `b` (which has `a`'s column names) used in `WHERE` comparisons and in the SELECT list, with one row, no row, or several rows, on every pipeline. With the fix reverted the test reports 102 divergences in 40 scenarios; with it, none in 200.
- **JSONL scan fuzzing (`fuzz/fuzz_targets/json_scan.rs`)**: a differential cargo-fuzz target runs the JSONL batch scan (SIMD window fast path, bail to the framed path, serde_json) and the row reader's full decode over the same bytes and requires the same rows and values (type and bits) and failure at the same place (`bench_internals::json_scan_differential`), with a seed corpus and a dictionary of JSON tokens and range-edge numbers. A first 10-minute run on 4 workers (about 22M inputs, 4,898 coverage points) found no divergence.
- **Regression tests**: `top_n_worker_heaps_break_ties_by_input_position_across_chunks` and `count_distinct_adds_partition_counts_across_chunks` in `tests/verified_semantics.rs`; `grouped_count_distinct_counts_in_the_parallel_merge_at_every_thread_count` (plain, gzip and sharded layouts, more than 65,536 pairs, Int/Float spellings, NULL/MISSING keys and values, a high-cardinality outer key, a budget and a forced spill) in `tests/distinct_execution.rs`; `test_distinct_counts_equal_counting_the_merged_pairs_again` (serial and partitioned, every encoded key kind before and as `x`) and `skipping_any_value_stops_where_the_next_begins`; `analyze_shows_count_distinct_counted_in_the_parallel_grouping`; `chunked_top_n_keeps_the_sequential_order_across_chunks` and `chunked_top_n_reports_the_first_error_in_input_order` (plain CSV, `.csv.gz`, `.csv.zst`, 2–8 threads, ties across chunks, limits up to 16,384, the first failing row's error) in `tests/topn_execution.rs`; `analyze_shows_top_n_keeping_one_heap_per_worker_over_chunks`; `scalar_subqueries_read_their_own_table_once`, `scalar_subqueries_reject_several_rows_or_columns` and `stdin_read_more_than_once_is_rejected` in `tests/verified_semantics.rs`; the scalar-subquery tests in `src/app/tests.rs` now check the returned rows instead of only `Ok(())`.

## Unreleased — Direction 3 & Direction 5: Final Performance Polish (SIMD JSON, Zero-DOM `SELECT *`, Left-Build `LEFT JOIN`, Expanded Kernels & `RegexPrefilter`) and Deep Formal Verification (311 Lean 4 Theorems + Verified Optimizer Passes) (2026-12-05)

### Added

- **Zero-DOM clean-line fast path for `SELECT *` (`src/execution/star_scan.rs`, `src/app/batch_output.rs`)**:
  - `canonical_json_bytes` validates in one zero-allocation pass whether a JSONL line is already byte-for-byte identical to `serde_json` output (compact spacing, distinct keys up to 64/object and depth 32, canonical escapes, exact `i64` range excluding `-0`, and stack-buffered `serde_json::to_writer` float canonicality). Clean lines copy straight to the output buffer; non-canonical lines fall back transparently to full DOM decode.
- **SIMD JSON tokenizer & scanner fast paths (`src/execution/json_tokenizer.rs`, `src/execution/json_reader.rs`)**:
  - 16-byte SIMD `find_special` (`aarch64` NEON nibble-mask via `vshrn_n_u16`/`vmaxvq_u8`, `x86_64` SSE2 `pmovmskb`) for string scanning, predicted raw `"key"` matching (`KeyResolver::match_predicted_quoted`), and zero-multiply `Scanner::skip_number`.
- **Left-side bucketed build (`BucketJoin`) for `LEFT JOIN` and desugared `RIGHT JOIN` (`src/execution/join_build.rs`, `batch_hash_join/{table,left_build}.rs`, `pipeline/{operators,planner}.rs`)**:
  - Unlocks left-side bucketed hash builds when `left_bytes <= right_bytes / 2` for `LEFT JOIN` (and `RIGHT JOIN`, desugared to swapped `LEFT JOIN`), retaining absent-key left rows via `build_in_with_unmatched`, capturing right row 0 presence metadata via a `-1` bucket sentinel in `JoinKeyTagOperator`, weighting unmatched left rows in `BucketJoinSource::pairs_before`, and batching reservation charging per batch.
- **Expanded vectorized column kernels & `RegexPrefilter` pushdown (`src/execution/batch_kernels.rs`, `batch_project.rs`, `regex_batch_scan.rs`, `pipeline/planner.rs`)**:
  - Added vectorized kernels for `concat` (`||`), `trim`/`ltrim`/`rtrim`, `substring`, `char_length`, `date_part`, and `time_bucket` (preserving `DictUtf8` dictionary pushdown).
  - Enabled vectorized kernels under `--max-memory` (guarding uncompacted passthrough/borrowed moves on sparse selections so `estimate_batch` accounting stays exact).
  - Added `RegexPrefilter` `WHERE` pushdown into `RegexBatchScanOperator` (skipping column materialization for rejected rows while keeping full line/capture validation) across `FileRegex`, `RegexFiles`, `ChunkedStream::Regex`, and sequential scans.
- **Two new Lean-verified logical optimizer passes (`src/logical/optimizer.rs`)**:
  - `push_having_below_groupby`: pushes error-free `HAVING` group-key conjuncts below `GroupBy` (and below error-free `Map`s, composing with `push_filters_below_joins`) when grouping has explicit non-empty keys and every aggregate is total (`COUNT(*)`, `COUNT`, `MIN`, `MAX`, `FIRST`, `LAST`, `COUNT(DISTINCT)`), refusing ungrouped `HAVING`, fallible aggregates (`SUM`/`AVG`), fallible `HAVING` siblings, and shadowed key aliases.
  - `push_limit_into_union_all`: pushes `LIMIT k` and `LIMIT k OFFSET m` through 1-to-1 `Map`/`Alias` wrappers into `UNION ALL` branches (enabling bounded Top-N heaps and tightening existing limits) while refusing `UNION` distinct, `Filter`, `OrderBy`, `GroupBy`, and `LIMIT 0`.

### Fixed

- **Row-pipeline 3-table chained outer-join key alias stripping (Lean differential finding #19)**: `HashJoinStream` (`src/execution/stream.rs`, `src/execution/types/row_build.rs`) no longer strips table prefixes in `join_value` (or fabricates alias scopes in `add_join_scopes`) when a qualified key references a known left or right table alias that is unmatched (`Value::Null`), empty, or missing that field, and `restore_left_scopes` now preserves unmatched `Value::Null` alias markers as well as `Value::Object`. Regression-tested in `tests/verified_semantics.rs`.
- **Spilled Grace Hash Join pipelined error precedence & `LIMIT` preservation (Lean differential finding #20)**: `GraceHashJoinOperator::execute_grace` (`src/execution/batch_hash_join/grace_spill.rs`) now defers upstream `left.next_batch()` errors (other than `MemoryBudgetExceeded`) at `left_seq` until all already-received left rows `0..left_seq` have been probed and drained downstream, so earlier residual errors, downstream aggregate errors on earlier rows in chained joins, and `LIMIT` short-circuits take exact pipelined precedence. Regression-tested in `tests/verified_semantics.rs`.
- **Parallel sort-spill memory headroom under compressed `ChunkedStream` (`src/execution/batch_orderby.rs`, `src/execution/pipeline/chunked.rs`)**: Capped budgeted `ChunkedStream` in-flight raw chunk memory to `<= 1/8` of `--max-memory` and bounded parallel `BatchOrderByOperator` retained sort state to `<= limit / 2` (accounting for uncompacted upstream batch sizes), preventing background framer/worker threads from racing past `--max-memory` during run spills.

### Performance

Paired release benchmarks (Apple M4 Pro, median of 5 runs after warmup, identical results verified against DuckDB 2.0.1; 1,200,000-row 219 MiB JSONL, 5,000-row dim table, 1,000,000-row 101.6 MiB `combined` log):

| Workload | logq 1T (ms) | logq MT (ms) | DuckDB 2.0.1 (ms) | logq MT vs DuckDB |
| --- | ---: | ---: | ---: | ---: |
| JSONL 1.2M `WHERE status >= 400` + `GROUP BY service, region` + Top-10 | 178.1 | **31.0** | 83.5 | **2.69× faster** |
| JSONL 1.2M `SELECT * WHERE status >= 500` NDJSON (225K output rows) | 208.4 | **52.0** | 397.2 | **7.64× faster** |
| `small (5K) LEFT JOIN large (1.2M)` + `GROUP BY tier` (`BucketJoin` left-build) | 148.5 | **30.3** (vs 41.3 right-build) | 88.4 | **2.92× faster** |
| `combined` 1M `WHERE status >= 500` + `GROUP BY status` (`RegexPrefilter`) | 80.5 | **18.8** | — | — |
| Vectorized string kernels (`\|\|`, `trim`, `char_length`, `substring`, 225K rows) | 209.0 | **38.4** (43.4 at `--max-memory 64MiB`) | — | — |

### Verification

- **Lean 4 proofs (`lean/Logq/Audit.lean` checks 311 theorems, up from 285 — standard axioms only, 0 new warnings)**:
  - `GroupMerge.lean` (+6): `Acc.step_total`, `Group.stepAll_total`, `Group.insertRow_total`, `Group.insertRow_filter_keyPred_false`, `Group.insertRow_filter_keyPred_true`, `groupAcc_filter_keyPred`.
  - `Query.lean` (+7): `having_hiddenAgg_rewrite`, `having_pushdown_ungrouped_unsound`, `having_pushdown_sum_error_unsound`, `pruneJson_all_id`, `pruneJson_lookup_eq`, `decodePruned_isSome_iff`, `decodePruned_lookup_eq`.
  - `Join.lean` (+6): `ColumnScope` resolution (`Join.scopedJoin_preserves_left_alias`, `Join.scopedJoin_bare_right_shadows`, `Join.scopedJoin_qualifiedOnly_never_shadows_bare`) and pipelined 3-table chained hash joins (`Join.chainedHashJoin_eq_chainedJoinSpec`, `Join.chainedHashJoin_chunks`, `Join.chainedJoin_eq_materialized_of_ok`).
  - `SetOp.lean` (+3): `SetOp.unionAll_take_pushdown`, `SetOp.unionAll_offset_limit_pushdown`, `SetOp.union_distinct_take_pushdown_unsound`.
  - `Kernel.lean` (+4): `Kernel.dictMap_eq_utf8Map`, `Kernel.castColumn_spec`, `Kernel.mergeBranches_spec`, `Kernel.mergePieces_disjoint_perm`.
- **Differential testing (`tests/lean_differential.rs` + `lean/Main.lean`)**:
  - Extended `logq-model` and `tests/lean_differential.rs` with randomized `GROUP BY ... HAVING ...` (visible & hidden aggregates, ungrouped/fallible refusal, verified pushdown), left-side bucketed `LEFT`/`RIGHT` joins, 3-table chained joins (`join3`) with colliding field names across `row`, `batch`, `parallel`, `-left`, and `-jspill`, and a dedicated `SELECT *` differential suite over mixed clean canonical + dirty non-canonical JSONL lines asserting both Lean `NULL` vs `MISSING` parity and byte-for-byte stdout equality against the row oracle in `json` and `ndjson` modes.

## Unreleased — Architecture Cleanup, Module Decomposition & Documentation Overhaul (2026-12-05)

### Changed

- **Codebase & pipeline simplification**:
  - Removed superseded `src/execution/json_gzip.rs` (replaced by unified `ChunkedStream`) along with its legacy `gzip_phase_probe` / `json_gzip_pipeline_probe` examples and unused `lazy_static` / `anyhow` crate dependencies (migrated all 9 `lazy_static!` blocks to `std::sync::LazyLock` and removed legacy Rust 2015 `extern crate` lines).
  - Split and deduplicated `src/execution/pipeline/sinks.rs` into `streaming_sink.rs` (`StreamingFeeder::{Fixed, Chunked}`) and `aggregate_sink.rs` (`AggFeeder::{Fixed, Chunked}`), eliminating duplicated worker loops.
  - Decomposed large source files so every non-test module stays cleanly scoped and readable: `src/execution/batch_groupby/{mod,state,spill,probe,tests}.rs`, `src/app/{mod,tests}.rs`, and extracted test modules for `syntax/parser_tests.rs`, `logical/parser_tests.rs`, `execution/batch_kernels_tests.rs`, and `execution/stream_tests.rs`.
- **Documentation overhaul**:
  - Removed 111 obsolete April 2026 draft/review files in `docs/plans/` (history remains in git).
  - Modernized `README.md`, `CLAUDE.md`, `docs/README.md`, `docs/architecture.md`, `docs/benchmarks.md`, and `CONTRIBUTING.md` to accurately reflect `Int64`/`Float64` numeric semantics, `csv`/`tsv`/`.zst` formats, `WITH`/`IN`/`EXISTS`/`COUNT(DISTINCT)`/`OFFSET`/`<>`, universal LZ4 spill, Dec 2026 DuckDB 2.0.1 comparisons, and 285 Lean 4 theorems.

## Unreleased — Direction 1 & Direction 4: Universal LZ4-Compressed External Spill (All 5 Stateful Operators + Synchronized Lean 4 Proofs), Native Zstandard (`.zst`), Columnar CSV/TSV, and Unified Parallel `ChunkedStream` (2026-12-05)

### Added

- **Universal LZ4-compressed external spill layer (`src/execution/spill.rs`, `sort_spill.rs`, `batch_groupby.rs`, `batch_distinct.rs`, `batch_hash_join/grace_spill.rs`, `batch_setop.rs`)**:
  - Zero-dependency pure-Rust LZ4 block codec (`lz4_compress`/`lz4_decompress`), framed `SpillSegment`s backed by per-pass/per-partition `Arc<File>` anonymous temporary files (reclaiming disk space immediately as passes finish), lossless `Value` and columnar `TypedColumn` codecs, `MIN_HASH_SPILL_BUDGET = 128 KiB`, recursive skew repartitioning up to depth 4 under fresh seeds, and adaptive `spill_output_batch_bytes(budget)` so downstream operators stay inside `--max-memory`.
  - Upgraded external `ORDER BY` (`sort_spill.rs`) to LZ4-compressed runs with immediate per-pass temporary file reclamation.
  - Added lossless `AccumulatorState` spill serialization covering all 13 exact SQL/PartiQL accumulators (`src/execution/types/accumulator.rs`) and partitioned hash-spill execution for both sequential and parallel `GROUP BY` (`batch_groupby.rs`, `MorselAggregateStream`) and `DISTINCT` (`batch_distinct.rs`), restoring exact first-occurrence order via `first_seq` k-way merge.
  - Added external **Grace Hash Join** (`src/execution/batch_hash_join/grace_spill.rs`) preserving columnar `TypedColumn` batches, `INNER`/`LEFT` absent-key handling, exact `(left_seq, match_idx)` output order, and globally earliest failing `left_seq` residual error precedence.
  - Added external hash-partitioned spill (`RightRowIndex::Spilled`) for `INTERSECT [ALL]` and `EXCEPT [ALL]` (`src/execution/batch_setop.rs`), preserving exact left-input order and multiset multiplicities.
- **Native Zstandard (`.zst`/`.zstd`) input (`src/execution/datasource.rs`)**:
  - Automatic detection by extension (`.zst`/`.zstd`) or 4-byte magic (`28 b5 2f fd`) with multi-frame streaming decompression across single files, mixed plain/`.gz`/`.zst` globs, and every supported log format (`jsonl`, `csv`, `tsv`, `clf`, `combined`, `regex`, `elb`, `alb`, `s3`, `squid`).
- **Native RFC 4180 columnar CSV & TSV input (`src/execution/csv_batch_scan.rs`, `src/main.rs`)**:
  - `--table name:csv=<path>` and `--table name:tsv=<path>` sharing one zero-allocation RFC 4180 parser and dynamic cell typer across the row reader (`stdin`, `SELECT *`, prefix `LIMIT`) and `CsvBatchScanOperator` (SIMD unquoted fast path, column pruning, direct primitive `Int64`/`Float64`/`Boolean`/`Utf8` columns, UTF-8 BOM stripping, strict quote & UTF-8 validation, `NULL` vs `""` vs `MISSING` preservation, and multi-file parallel `CsvFiles` supporting differing header column orders across shards).
- **Unified parallel `ChunkedStream` source (`src/execution/pipeline/chunked.rs`, `source.rs`, `sinks.rs`, `planner.rs`)**:
  - Single-file `.gz` and `.zst` inputs across **all** formats (`jsonl`, `csv`, `tsv`, `clf`, `combined`, `regex`, `elb`, `alb`, `s3`, `squid`), plus single plain CSV/TSV files `>= 2 MiB` (using a 3-state quote-aware RFC 4180 framer that never splits multiline quoted fields), now execute in multi-core parallel across streaming (`WHERE`, `Map`, `SELECT *`, `HashJoin`), `GROUP BY`, `DISTINCT`, `ORDER BY ... LIMIT k` top-N, and `--max-memory` external spill (for budgets `>= 2 MiB`), preserving exact chunk order, earliest-error precedence, and demand-driven cancellation.

### Performance

Measured on 1,200,000 synthetic log rows (paired medians of 5 runs after warmup, default threads, verified 100% identical results against DuckDB 2.0.1):

| Dataset (`WHERE status >= 400` + `GROUP BY service, region` + Top-10) | logq 1T (ms) | logq MT (ms) | MT Speedup | DuckDB 2.0.1 (ms) | logq vs DuckDB |
| --- | ---: | ---: | ---: | ---: | ---: |
| JSONL plain (213.5 MiB) | 209.2 | 38.7 | 5.41× | 81.4 | 2.10× |
| JSONL `.gz` (24.8 MiB) | 293.7 | 114.2 | 2.57× | 429.4 | 3.76× |
| JSONL `.zst` (17.3 MiB) | 283.5 | 102.9 | 2.75× | 319.8 | 3.11× |
| CSV plain (108.2 MiB) | 105.0 | 26.3 | 3.99× | 73.5 | 2.80× |
| CSV `.zst` (15.8 MiB) | 155.4 | 76.8 | 2.02× | 175.1 | 2.28× |

External LZ4-compressed spill under tight `--max-memory 16MiB` (300,000 rows, 150,000 distinct keys / 300K × 120K join, verified byte-identical to unbudgeted runs; DuckDB 2.0.1 OOMs at `SET memory_limit='16MiB'` on default threads):

| Spill Query (`--max-memory 16MiB`) | logq 16 MiB (ms) | logq unbudgeted (ms) |
| --- | ---: | ---: |
| `ORDER BY ... LIMIT 10` (300K rows) | 12.5 | 12.6 |
| `ORDER BY k ASC` (all 300K rows, LZ4 external sort) | 58.0 | 14.6 |
| `GROUP BY` (150K groups, LZ4 hash-partitioned spill) | 232.7 | 15.0 |
| `DISTINCT` (150K keys, LZ4 hash-partitioned spill) | 113.8 | 15.7 |
| Grace Hash Join (300K × 120K rows, forced spill at `4MiB`) | 220.4 (`4MiB`) / 25.2 (`16MiB`) | 24.9 |

### Verification

- **Lean 4 proofs (`lean/Logq/Audit.lean` checks 285 theorems, up from 274 — standard axioms only)**:
  - `GroupMerge.lean`: `sortBySeq_eq_of_perm_strict`, `Group.firstSeqIn_strict_of_groupAcc`, `Group.partMerge_repartition`, `spillGroupBy_eq_groupAcc`.
  - `Distinct.lean`: `dedupAfterKeys_filter_comm`, `spillDistinct_eq_dedup`.
  - `Join.lean`: `Join.lexPairCmp_lawful`, `Join.sortByLexPair_eq_of_perm_strict`, `Join.graceHashJoin_eq_joinSpec`.
  - `SetOp.lean`: `SetOp.partitionedIntersect_eq_intersect`, `SetOp.partitionedExcept_eq_except`.
- **Differential & end-to-end testing**:
  - Extended `tests/lean_differential.rs` with forced hash-spill (`batch-hspill`, `parallel-hspill`) and Grace Hash Join / SetOp spill (`batch-jspill`, `parallel-jspill`) pipelines.
  - Added integration test coverage across `tests/csv_tsv_execution.rs`, `tests/table_inputs.rs`, `tests/distinct_execution.rs`, `tests/join_build_side.rs`, and `tests/setop_execution.rs`.

## Unreleased — Direction 2: SQL ergonomics, analytical queries (`GROUP BY` expressions, `DISTINCT` aggregates, `WITH` CTEs, `[NOT] IN`/`EXISTS` subqueries), open semantic bug fixes, and synchronized Lean 4 verification (2026-12-05)

### Added

- **SQL ergonomics**:
  - `<>` as an alias for `!=` (`src/syntax/parser.rs`).
  - Optional `ASC` default on `ORDER BY` and `WITHIN GROUP (ORDER BY ...)` terms (`ORDER BY a, b DESC`).
  - `LIMIT n OFFSET m`, `OFFSET m LIMIT n`, and standalone `OFFSET m` (`Node::Offset`, `BatchOffsetOperator`, `OffsetStream`, `star_scan`). Demand-driven on scans (`LIMIT k OFFSET m` reads only `m + k` rows; `LIMIT 0 OFFSET m` evaluates nothing), fused as `topN(m + k).drop(m)` over `ORDER BY`.
  - Standard SQL no-aggregate `GROUP BY` (`SELECT k FROM it GROUP BY k` deduplicates keys in first-occurrence order; empty input yields `[]`).
- **Analytical `GROUP BY` & exact `DISTINCT` aggregates**:
  - `GROUP BY <expression>` and `GROUP BY <select_alias>` (e.g., `GROUP BY CASE WHEN ...`, `GROUP BY time_bucket('5m', timestamp)` / `GROUP BY t`), resolving expressions and SELECT aliases directly into the `Map` feeding `GroupBy` so both batch and parallel morsel aggregation run vectorized with column pruning.
  - Exact `COUNT(DISTINCT expr)`, `SUM(DISTINCT expr)`, and `AVG(DISTINCT expr)` (`DistinctKeySet` and `DistinctNumState` in `src/execution/types/accumulator.rs`, keeping `size_of::<AccumulatorState>() <= 40`), with specialized `HashSet<i64>` / `HashSet<Box<str>>` fast paths, unified `Int64`/`Float64` deduplication, exact `i128` integer sums, canonical bit-for-bit float summation across parallel chunks, and full `--max-memory` accounting. `MIN(DISTINCT x)` / `MAX(DISTINCT x)` lower directly to `MIN`/`MAX`.
- **Non-recursive `WITH` CTEs (`src/syntax/parser.rs`, `src/logical/parser.rs`, `Node::Alias`)**:
  - Single, chained, and base-table-shadowing `WITH cte1 AS (q1), cte2 AS (q2) <query>` usable in `FROM`, `JOIN`, set operations, and subqueries.
  - Unaliased single-table CTEs inline directly into the logical tree (with `eliminate_redundant_star_maps` stripping redundant inner `SELECT *` wrappers beneath outer projections) so `MorselStreamingStream` and `MorselAggregateStream` execute across CTE boundaries with full column pruning. Aliased and joined CTEs wrap in `Node::Alias` (`ScopedBatchStream` on batches, `ProjectionStream` on rows).
- **Verified batch semi-join / anti-join & `EXISTS` (`src/execution/semi_join.rs`, `src/execution/batch_predicate.rs`, `src/execution/batch_expression.rs`)**:
  - `WHERE expr [NOT] IN (SELECT col FROM ...)` (also usable in `SELECT` and `CASE WHEN`) materializes once after `LIMIT 0` short-circuiting into an immutable, `Send + Sync` `Arc<SemiJoinSet>` (`DenseInt64` bitset for `(max - min) <= 65_536`, `HashSet<i64>`, `HashSet<Box<str>>`, or unified `HashSet<Value>`) with exact SQL three-valued `is_empty` and `has_absent` (`NULL`/`MISSING`) semantics, vectorized column probing (including `DictUtf8` dictionary pushdown), and `--max-memory` tracking.
  - `[NOT] EXISTS (SELECT ...)` evaluates via `Node::Limit(1, sub)` into `Formula::Constant(bool)`, short-circuiting after the first row.

### Fixed

- **Three-table row join alias loss**: `collect_table_aliases` now collects every left-subtree table alias so `HashJoinStream`, `LeftJoinStream`, and `CrossJoinStream` preserve earlier aliases when a later table has a colliding bare field name (`docs/verification.md`, finding 16).
- **Row-pipeline `HashJoinStream` partial `[` on failing build input & `LIMIT 0` over joins/set operations**: `HashJoinStream` now builds its hash table eagerly before streaming output (matching batch `BatchHashJoinOperator`, `IntersectStream`, `ExceptStream`, and `OrderBy`), and `Node::Limit(0, _)` short-circuits before constructing blocking children or materializing subqueries (`docs/verification.md`, finding 17).
- **`GROUP BY <select_alias>` returning `null` and scanning all fixed-format fields**: `SELECT time_bucket('5m', timestamp) AS t, COUNT(*) FROM it GROUP BY t` now projects `time_bucket('5m', timestamp)` directly rather than reading a nonexistent raw column `t` (`docs/verification.md`, finding 18).

### Performance

Measured on a 1,000,000-row (153.4 MB) synthetic JSONL dataset + 5,000-row dimension table (paired medians of 5 runs after warmup, default threads, verified identical answers against DuckDB 2.0.1):

| Query | logq (ms) | DuckDB 2.0.1 (ms) | Speedup |
| --- | ---: | ---: | ---: |
| `GROUP BY CASE ...` + `<>` + `ORDER BY` | 30.1 | 71.0 | 2.36× |
| `COUNT(DISTINCT user_id)` + `SUM(DISTINCT status)` grouped | 34.4 | 82.0 | 2.38× |
| `WITH` CTE + `GROUP BY` + `LIMIT 3 OFFSET 1` | 31.3 | 75.2 | 2.41× |
| `WHERE user_id IN (SELECT id FROM bad)` (`DenseInt64` semi-join) | 29.8 | 74.3 | 2.49× |
| `WHERE user_id NOT IN (SELECT id FROM bad)` (verified anti-join) | 27.6 | 72.0 | 2.61× |

### Verification

- **Lean 4 proofs (`lean/Logq/Audit.lean` checks 274 theorems, up from 262 — standard axioms only)**:
  - `Sort.topN_offset_eq`, `Sort.topN_offset_zero`, `scanRows_offset_prefix` (`Sort.lean`, `Query.lean`).
  - `insertDistinctKey_mergeDistinctKeys`, `insertDistinctVal_mergeDistinctVals`, `Acc.foldAcc_countDistinct_append`, `Acc.foldAcc_sumDistinct_append`, `Acc.foldAcc_avgDistinct_append` (`Aggregate.lean`, automatically covered by `GroupMerge.lean`).
  - `Join.semiJoin_eq_inSubquery`, `Join.antiJoin_eq_notInSubquery`, `Join.antiJoin_naive_null_counterexample`, `Join.exists_eq_limit_one` (`Join.lean`).
  - Extended `MultiQuery.lean` (`cte`, `in-sub`, `exists-sub`, plus candidate-by-candidate `foldJoinRow` streaming matching `HashJoinStream` and `BatchHashJoinOperator`'s deferred-error precedence).
- **Differential & regression testing**:
  - `LOGQ_REQUIRE_LEAN_MODEL=1 LOGQ_DIFF_SCENARIOS=400 cargo test --test lean_differential`: 8,000 single-table queries (9,870 forced-spill runs) + 6,400 multi-table join/setop/CTE/`IN`/`NOT IN`/`EXISTS` queries across row, batch, parallel, spill, and left-build pipelines — **0 divergences**.
  - Added end-to-end regression suites in `tests/verified_semantics.rs` covering all four milestones across row, batch, and parallel pipelines, `--max-memory`, `LIMIT 0`, and `explain` batch verification.

## Unreleased — Structural cleanup: the legacy parallel scan removed, `types.rs` and `batch_hash_join.rs` split (2026-12-05)

No query changes its answer, its errors or the pipeline it runs on.

### Removed

- **The legacy parallel scan of `src/execution/parallel.rs` (2,762 → 322 lines)**. Since the morsel pipeline (`src/execution/pipeline/`) took over the parallel plans, `ParallelBatchStream` and `ParallelAggregateStream` ran one query shape in production: an ungrouped `COUNT(*)`, with or without a WHERE, over an ELB, ALB, S3 or Squid file of at least 16 MiB. Everything else in the file — batch-message workers, `map_workers`, the multi-file JSON scan, `split_chunks`, `parallel_scan_chunks*`, `merge_count` … `merge_max`, `kway_merge`, a second copy of `aligned_range`, and the tests of all of these — was reachable only from its own tests and from one benchmark probe. That `COUNT(*)` now runs on `ParallelCountStream`: each worker frames one contiguous range, the workers are joined in range order and cancelled after the first error, and the counts are merged by the same `PartialAggregateState` code, so the count, the error and the memory charged are those of the stream it replaces.
- **The `json_parallel_probe` example and `logq::bench_internals::profile_json_parallel`** (`--features bench-internals`). It timed the legacy JSON scan, not the morsel pipeline production uses; its README entry still said `range` "uses the production task policy". `WorkerProbeReport` stays, exported from `json_gzip.rs` for `json_gzip_pipeline_probe`.

### Changed (internal)

- `json_gzip.rs` is mounted as `execution::json_gzip` instead of `parallel::gzip_probe`, and `TopNPruneSpec` moved to `batch_groupby.rs`, beside the merge that applies it.
- **`src/execution/types.rs` (6,936 lines) is the module directory `src/execution/types/`**, split along the concerns it mixed: `error.rs`; `expression.rs` (`Expression`, `Relation`, `Formula`, `CAST`, `LIKE`); `node.rs` (`Node` and the options of stream construction); `pipeline_choice.rs` (batch support, the `SELECT *` plan, the fixed-format reader below each node); `batch_paths.rs` (scan-time `COUNT(*)`, the morsel pipeline's parallel aggregation, Top-N and DISTINCT, time buckets); `batch_build.rs` (the general batch builder); `row_build.rs` (entry points and the row pipeline); `aggregate.rs`; `accumulator.rs`; and the two test modules. The code moved verbatim — apart from imports and module scaffolding, the only changed lines widen 13 private helpers to `pub(super)` and spell two relative paths in full — and every item keeps its path `crate::execution::types::…`. The largest production file of the module is now `accumulator.rs` (943 lines), and each file imports what it uses. The citations in `lean/`, `tests/lean_differential.rs` and `docs/` name the new files.
- **`src/execution/batch_hash_join.rs` (3,402 lines) is the module directory `src/execution/batch_hash_join/`**: `mod.rs` (the constants and key helpers), `build_column.rs` (the columnar storage of a build-side table and its gather into output columns), `table.rs` (`HashJoinTable` and its key index), `probe.rs` (`BatchHashJoinOperator`), `left_build.rs` (the join built on its left input: `JoinKeyTagOperator`, `TableReplayStream`, `BucketJoinSource`) and `build_side_tests.rs`. Moved verbatim; the only changed lines widen items a sibling file uses to `pub(super)`.
- **The key encoding shared by GROUP BY, DISTINCT, the hash join and the set operations moved from `batch_groupby.rs` to `src/execution/group_key.rs`**, so `batch_distinct.rs`, `batch_hash_join/` and `batch_setop.rs` no longer import it from the GROUP BY operator. Moved verbatim apart from visibility.
- **`TypedColumn::masks()`** returns a column's `null` and `missing` bitmaps; it replaces four copies of the same seven-arm `match` (`TypedColumn::validity_bitmap`, `TypedColumn::all_present`, `batch_groupby::masks`, `batch_predicate::get_null_missing_bitmaps`).
- The module comments of `batch_distinct.rs` and `batch_setop.rs` said that 1 and 1.0 are different keys. They are one key for DISTINCT, GROUP BY and the set operations, at every thread count, as `CLAUDE.md` requires (`Int64(n) == Float64(n as f64)`) and as `tests/distinct_execution.rs` and `tests/setop_execution.rs` already check; the comments now say so.

### Verification

- **`parallel_count_star_over_a_fixed_format_matches_one_thread_and_the_row_reader` (`tests/pipeline_execution.rs`)**: a 17 MiB ELB file counted with no WHERE, an equality and a `LIKE` conjunction at 1, 4 and all threads gives the stdin row reader's output, and a line that is not UTF-8 halfway through fails 4 and all threads with the exit code, stdout and stderr of one thread. Before, only the error cases of `an_unparseable_fixed_format_field_fails_the_parallel_scan_at_its_row` (`tests/verified_semantics.rs`) reached the parallel `COUNT(*)` from the CLI, where the earlier of two failing rows must win at 4 threads; no test checked a count it returned. Making the workers count one row too many fails the new test.
- Unit tests of `ParallelCountStream`: blank lines and an unterminated last line, an empty input, invalid UTF-8 and a budget error (with the memory released afterwards), a pushed predicate in every worker, and which files are parallel inputs. The exhaustive newline-layout test of `aligned_range` moved to `pipeline/source.rs`, beside the range reader it specifies. The merge, partitioned merge and fused Top-N that the removed driver tests reached are tested directly in `batch_groupby.rs`.

## Unreleased — An INNER join builds its hash table on the smaller input (2026-12-05)

Measurements, method, the threshold sweep and what remains:
[`docs/performance/2026-12-05-join-build-side.md`](docs/performance/2026-12-05-join-build-side.md).
1 GB JSONL (`it`, 4,680,190 rows), 12 workers, paired hyperfine medians with output
discarded; answers byte-identical to master `702e18e` at default threads and on one thread,
and equal to DuckDB's.

### Performance

- **The build side of an `INNER` equi-join follows the sizes of its inputs, not its spelling (`src/execution/join_build.rs`, `batch_hash_join.rs`, `pipeline/`)**. The hash table was always built on the right input, on one thread, and probed by the left one, so `small JOIN large` hashed the large table and probed it with a handful of rows. When the left input's plain files hold at most half the bytes of the right input's, the table is now built on the left input. The inputs are not swapped — a join's rows follow its left input, and almost every consumer reads that order (below) — the order is restored instead: the right input is read once, in the morsel workers where it qualifies (`WorkerOp::JoinKeyTag`), keeping the rows whose key some left row has, each tagged with that key's bucket; the kept rows are chained per bucket in arrival order (`HashJoinTable::build_bucketed`); and the left rows are replayed in their order through the existing probe (`TableReplayStream`) — by the morsel workers, for which the join is a pipeline source cut into ranges of left rows (`PipelineSource::BucketJoin`), so the filters, projections, partial aggregation and top-N above the join run in the workers as they do over a file; a float `SUM` or `AVG` stays the sum of the rows in order, as when such a join was aggregated on one thread (`AVG` is taken on the consumer, and a `SUM` that met a float in some range is taken again in order). Rows, their order, column names, qualified and bare scopes, the evaluation order of a residual `ON` predicate and its first error are those of the right-side build on every pipeline and thread count. The choice reads the sizes of the plan's files only (two `stat` calls, the same on every run); stdin, gzip files and join subtrees have no known size and keep the right side, as do `LEFT`/`RIGHT` joins and the row operators. `logq explain` prints the side and the sizes compared (`Hash join build side: left (left input … bytes, right input … bytes)`).

  | Query (`small JOIN it`) | Before | After | DuckDB 2.0.1 | `it JOIN small` |
  | --- | ---: | ---: | ---: | ---: |
  | 100,000 rows of `it` match: `count(*)` | 476 ms | 146 ms | 169 ms | 146 ms |
  | … `group by dim.tier` with `count(*)`, `sum(it.bytes)` | 492 ms | 146 ms | 186 ms | 146 ms |
  | … `order by latency desc, request_id asc limit 10` | 447 ms | 136 ms | 172 ms | 146 ms |
  | every row of `it` matches: `count(*)` | 268 ms | 161 ms | 161 ms | 127 ms |
  | … `group by it.method` with `count(*)`, `sum(paths.shard)` | 401 ms | 193 ms | 169 ms | 151 ms |
  | … `order by latency desc, request_id asc limit 10` | 608 ms | 233 ms | 172 ms | 166 ms |

  Peak memory footprint falls from 418 MiB to 20 MiB for the first row and from 287, 344 and 481 MiB to 182, 230 and 339 MiB for the last three. `dim JOIN it` under `--max-memory 64MiB` failed before and now runs. When every right row matches, the join is still 1.3–1.4× slower than its swapped spelling: the matching rows are stored on one thread and read back grouped by key, which is what emitting the left input's order costs. Joins that keep the right-side build measure about 2% slower than before (0–4%), from the probe's key lookup now shared with the tag operator; on one thread the difference is 1.5% of CPU time.

- **Memory**: built on the left input, a join retains the left rows and only the right rows that match, instead of every right row. Both tables are charged to the `--max-memory` budget (or to the 512 MiB build ceiling shared by the two when there is no budget). A left-side build that does not complete — an input fails, or the tables do not fit — is discarded with its reservations and the join runs with the right-side build, which reads the inputs again and reproduces the rows and the error the join had before; so the join's own tables never exceed a budget the right-side build fits. When every right row matches, the left table is charged in addition for the life of the join.

### Verification

- **Where a join's order is observable (`tests/join_build_side.rs`)**: `p JOIN q` and `q JOIN p` differ in row order, `FIRST`/`LAST`, a float `SUM`/`AVG`, the first-occurrence order and number spelling of groups and distinct rows, the ties of a stable `ORDER BY` with or without `LIMIT` — and in `MIN`/`MAX`, which return the first of numerically equal values (`1` or `1.0`, `0.0` or `-0.0`). `COUNT`, an integer `SUM` and a sort without ties are the same. Swapping the inputs under consumers believed order-blind would therefore be sound for little more than `COUNT`; the build-left join needs no such analysis.
- **Both spellings, both build sides, every pipeline**: each inner join runs as `s JOIN b` and `b JOIN s` on the stdin row reader and on the batch pipeline at one and four threads, with the build side chosen from the sizes and forced either way (`LOGQ_JOIN_BUILD=left|right|require-left`, a test hook like `LOGQ_SORT_RUN_ROWS`; `require-left` fails the query instead of falling back, so the comparison is known to be against the left-side build). Covered: NULL and MISSING keys, duplicate keys on both sides, `1 = 1.0`, string and two-column keys, bare columns present in both tables, fields named like the other table's alias, residual `ON` predicates, post-join `WHERE`, computed projections, all eight aggregates, DISTINCT, ORDER BY/LIMIT, a fixed-format (ELB) table on either side, outer and three-table joins, empty inputs, failing residuals and malformed lines in either input, inputs above the 16 MiB parallel threshold at one, four and eight threads, and `--max-memory` (a selective join fits a budget the right-side build exceeds; a left-side build that does not fit falls back). Unit tests compare the two builds on every key index (`build_side_tests`) and pin the size rule.
- **Lean (`lean/Logq/Join.lean`)**: `bucketJoin_eq_joinSpec` — the join built on its left input by tagging, bucketing and replay returns exactly the nested-loop join's rows, order and first error, for every residual predicate; `tagRows_chunks` and `bucketJoin_chunks` — tagging the right input and emitting the join are the same at every morsel split; `joinSpec_swap_perm` — the swapped join is the same multiset when the residual cannot fail, with `swap_changes_order` and `swap_changes_first` as the counterexamples for order and `FIRST`. `Audit.lean` checks **262** theorems (up from 249). The differential test runs every `INNER` join on both build sides (`batch-left`, `parallel-left`).
- **Found on the way, not changed** ([verification guide, section 7](docs/verification.md#7-deviations-and-open-findings)): when a join's build input fails, the row reader's JSON writer has already written `[` and the batch pipeline has written nothing; and in a join of three tables the row reader loses the first table's alias when a row of the third has a field of that name.

## Unreleased — Batch scans for `clf`, `combined` and custom regex formats (2026-12-05)

The profile, the row reader's behaviour the scan keeps, method and measurements:
[`docs/performance/2026-12-05-regex-format-batch-scan.md`](docs/performance/2026-12-05-regex-format-batch-scan.md).
Combined logs of 104.9 MB (592,678 lines) and 1.07 GB (6,067,084 lines); hyperfine medians of
paired rounds with output discarded, a run during which a compiler or another benchmark was
seen repeated; answers byte-identical to the previous binary in every cell.

### Performance

- **Files of the regex formats run on the batch pipeline (`src/execution/regex_batch_scan.rs`, `regex_format.rs`, `types.rs`, `pipeline/planner.rs`, `pipeline/source.rs`)**: `clf`, `combined` and `--format-file` tables were read by the row reader — one thread, and every capture of every line converted into a record (per line: seven strings, ten cloned and hashed capture names, a map and a `chrono` parse — three quarters of the time of a query that reads one integer). `RegexBatchScanOperator` matches a line once and builds typed columns only for the captures the query reads; it is a sequential scan for small, gzip and sharded inputs and the `FileRegex`/`RegexFiles` sources of the morsel pipeline, so filters, projections, GROUP BY, DISTINCT, top-N and join probes run in the scan workers. Lines of the built-in formats are split by a tokenizer where ASCII decides the pattern's one match and by the pattern otherwise (with the conversions pruned, 80% of the scan's samples were in the regex engine); their timestamp is checked without `chrono`'s format interpreter in the usual spelling.

  | 1.07 GB, 6,067,084 lines | Before | After, 12 workers | After, one thread |
  | --- | ---: | ---: | ---: |
  | `select count(*) …` | 9,128 ms | 105 ms | 717 ms |
  | `select path, status, body_bytes_sent … where status >= 500` | 9,265 ms | 134 ms | 841 ms |
  | `select status, count(*) … group by status` | 10,009 ms | 125 ms | 791 ms |
  | `select path, body_bytes_sent … order by body_bytes_sent desc limit 10` | 10,358 ms | 137 ms | 926 ms |
  | `select min(timestamp), max(timestamp) …` | 9,924 ms | 129 ms | 840 ms |
  | `select status, count(*) … group by status`, the same pattern as a `--format-file` | 9,838 ms | 667 ms | 3,019 ms |

  On the 104.9 MB log the first four take 24–29 ms at default threads and 90–112 ms on one thread instead of 0.9–1.0 s, each run timed as its own invocation; timed back to back, as usual, 15–18 ms and 72–92 ms. Peak footprint over 1 GB goes from 3 MiB to 7–9 MiB with 12 workers and is unchanged on one thread. A gzip file of these formats is still scanned on one thread, and the WHERE is not pushed into the scan.

### Changed

- **`explain` reports `Execution pipeline: batch` for `clf`, `combined` and `regex` files.** Stdin and a bare `SELECT *` keep the row reader and are reported as `row`. The `dynamic format` fallback remains for JSONL queries whose fields cannot be determined (a wildcard path).
- **What a query can observe is unchanged**, and now pinned: a line is trimmed before it is matched; a group that took no part in the match and `-` in a typed capture are NULL; a line the pattern does not match, or a typed capture that does not convert — whether or not the query reads it — is `Reader Error` at its row, after the rows before it.

### Verification

- **`tests/regex_scan_execution.rs`**: stdout, exit status and error against the stdin row pipeline for plain, gzip and sharded layouts at 1, 4 and default threads — aggregates, filters, projections with and without the timestamp, `SELECT *` above a filter, DISTINCT, top-N, full sorts, prefix LIMITs, joins and set operations over `combined`; `clf`; a custom format with every capture type, optional groups and an unnamed group; fourteen kinds of bad line at the first row, inside the second batch, at the last row and in the middle of a 17 MiB file; an empty table; unusable definition files.
- **Differential unit tests**: every projection of the scan against `Reader::read_record` on generated and corrupted inputs through reader windows of 1 byte to 64 KiB; the tokenizer's captures against the pattern's on 600,000 lines; the timestamp path against `chrono` over the days of twelve years and single-byte mutations.
- Two differences between thread settings that this work met, and that JSONL shows on the previous binary as well, are pinned where they hold exactly and described in the report: a float `SUM` grouped in scan workers rounds differently from the sequential sum, and a parallel `SELECT DISTINCT` prints nothing before a later `Reader Error`.

## Unreleased — `SELECT *` over JSONL in batches with late materialization (2026-12-05)

Measurements, method and a re-measured table of the remaining gaps against DuckDB:
[`docs/performance/2026-12-05-select-star-late-materialization.md`](docs/performance/2026-12-05-select-star-late-materialization.md).
1 GB JSONL, 4,680,190 rows, 12 workers, hyperfine medians with output discarded; answers
byte-identical to the previous binary.

### Performance

- **`SELECT *` over JSONL files runs on the batch pipeline (`src/execution/star_scan.rs`, `json_batch_scan.rs`, `types.rs`, `src/app/batch_output.rs`)**: it used the row reader — one thread, a record of every field per line before the WHERE had looked at it. The scan now decodes only the fields the WHERE and the ORDER BY read and keeps each row's line, as `read_line` frames it, in a last string column (`JsonProjection::with_line`); filter, full sort (spilling under `--max-memory`) and bounded top-N are the batch operators on those columns; and the record is decoded from its line, with the row reader's decoder, only for a row that is written — on the formatting threads for NDJSON and JSON, through `StarRecordStream` for CSV, the table and the row API. A LIMIT without ORDER BY, stdin, table bindings, nested sort keys and predicates that may read any field keep the row reader; `explain` reports the pipeline taken.

  | Query | Before | After | DuckDB 2.0.1 |
  | --- | ---: | ---: | ---: |
  | `select * … where latency > 4.99` (9,265 rows) | 5,037 ms | 140 ms | 297 ms |
  | `select * … where user_agent like '%curl%' and status_code = 503` | 5,380 ms | 151 ms | 228 ms |
  | `select * … order by latency desc limit 10` | 5,188 ms | 155 ms | 252 ms |
  | `select * … where status_code >= 500 order by bytes desc limit 100` | 5,240 ms | 144 ms | 231 ms |
  | `select * … where status_code >= 500` (1,276,415 rows) | 5,460 ms | 430 ms | 332 ms |
  | `select * from it` | 6,013 ms | 1,276 ms | 694 ms |
  | `select * … order by timestamp desc` | 13,523 ms | 1,664 ms | 598 ms |

  The full sort's peak footprint falls from 6,497 MiB to 1,609 MiB (DuckDB: 2,278 MiB) and it completes in 2.13 s under `--max-memory 256MiB`. On one thread the selective filter goes from 4.95 s to 0.90 s. Rows returned in bulk are still decoded into records and serialized again, which is the remaining distance to DuckDB on the last two rows.

### Verification

- **Late materialization proved equal to decoding first (`lean/Logq/Sort.lean`)**: `lateFilter`, `lateSort`, `lateTopN`, `lateFilterSort` and `lateFilterTopN` — filtering, stably sorting or taking the top k of the scanned rows and decoding the result gives the rows, in the order, of decoding every line first, given that the batch predicate and comparator decide on the scanned columns as the row pipeline's decide on the record. `lean/Logq/Audit.lean` now checks **249** theorems (up from 244).
- **`tests/star_execution.rs`**: bytes, row order, exit status and error against the stdin row pipeline on every layout and thread count — lines whose records differ from their text (spacing, CRLF, escapes, float spellings, duplicate keys), NDJSON, JSON and CSV, sorts within a budget, four kinds of bad line, and the prefix LIMIT that must stay demand-driven. A scanner test pins the kept lines to `read_line` framing on every framing path.

## Unreleased — File and stdin input report the same errors (2026-12-05)

A query reading a file now fails with the same error, after the same rows, as the same query
reading the input from stdin, in the cases below that the first-failing-row work of
2026-11-30 left open.

### Fixed

- A failed JSONL line — malformed JSON, invalid UTF-8, or a mid-stream read error — no longer discards or outranks the complete rows before it on the batch and parallel pipelines. Those rows are passed on as a batch of their own and the line's Reader Error is raised after them, so an expression error on an earlier row wins, the rows before the failed line are written, and queries read from stdin and from files report the same error: `{"x": 1}` / `{"x": "a"}` / `{"x": }` with `where x < 2` failed with `Type Mismatch` from stdin but `Reader Error` from a file, and wrote the first row only from stdin.
- A fixed-format line that fails to read — invalid UTF-8 or a mid-stream read error — likewise no longer discards or outranks the complete lines read before it into the same batch on the batch and parallel pipelines. Their rows are passed on and the Reader Error is raised after them, also on the COUNT(*) scan path, as the row reader does. An ELB file whose first row's `sent_bytes * 1000000000000000` overflows and whose second line is not UTF-8 failed with the overflow from stdin but with Reader Error from a file.
- The fixed-format scan's pushed-down WHERE folds constants before evaluation, as the row filter and the batch WHERE operator do (`eval_fold_of_ok`, `fold_hides_error`: folding never changes a successful answer and may drop the error of an operand of `AND FALSE` / `OR TRUE`). `select sent_bytes from it where sent_bytes * 1000000000000000 > 0 and 2 < 1` returned no rows from stdin but failed with the overflow of the never-needed operand from an ELB file; both now return no rows through the one folding path.
- An unparseable value in a typed field of an ELB or ALB file — a timestamp, a byte count outside Int64, a processing time that is not a finite Float64 (`inf`, `1e309`), a host or a request — is a Reader Error on the batch and parallel pipelines, as it is on the row reader, instead of NULL. The batch scan parses each token it reads with the row reader's rule for the field's type and fails at the first bad row, after the rows before it; an expression error on an earlier row still wins, and a LIMIT satisfied before the bad row never reads it. A second line starting `BADTS elb1 …` failed with Reader Error from stdin and returned a NULL timestamp from a file. The scan converges on the row reader because that behaviour is the pinned one: the only test of a malformed fixed-format field (`fixed_format_expressions_preserve_quoted_strings_and_row_parse_errors`) requires the query to fail from stdin and from a file, nothing documented or tested the NULL reading, and the numeric contract ([`docs/proposals/numeric-migration.md`](docs/proposals/numeric-migration.md)) requires fixed-format integral and floating fields to make the same range decisions as the other readers. The NULL reading also made one file answer differently by plan: `select sent_bytes from it` returned NULL for a malformed byte count where `select sent_bytes + 1 as n from it`, which takes the row pipeline, failed. A quoted or bracketed timestamp is now an error, as in the row reader (the scan unquoted it first). The scan still parses only the fields a query reads, so a malformed value in another field is not seen; [the verification guide](docs/verification.md#7-deviations-and-open-findings) records that deviation and three ways the fixed-format row reader and batch scan still read input differently.

## Unreleased — Typed projection kernels; computed projections over fixed formats in batches (2026-12-04)

Measurements, method and the review of the roadmap claims that prompted this work:
[`docs/performance/2026-12-04-typed-projection-kernels.md`](docs/performance/2026-12-04-typed-projection-kernels.md).
1 GB JSONL (4,680,190 rows) and 1 GB ELB (4,710,764 rows), 12 workers, paired hyperfine
medians with output discarded; answers byte-identical to the previous binary and equal to
DuckDB's.

### Changed

- **Computed projections over ELB, ALB, S3 and Squid files run on the batch pipeline (`src/execution/batch_scan.rs`, `types.rs`, `pipeline/planner.rs`)**. `select sent_bytes * 8 / 1024 …`, `sum(sent_bytes * 8)`, `upper(user_agent)` and every other non-column projection over a fixed-format file used to send the whole query to the row pipeline (`Map: general batch expressions require JSONL input`). The fallback is gone. The obstacle was that the lenient batch scan and the row reader give different values — quotes stripped or kept, blank lines skipped or returned as a record of NULLs, different token boundaries, only the read fields or every field of the line checked (and, until the entry above, an unparseable token NULL or `Reader Error`) — so the scan gained a second reader, `FixedScanMode::RowCompatible`, that is the row reader exactly: the row tokenizer's token boundaries (`tokenize_line_row_compatible_into`, equal to `LogTokenizer` on every line of up to six bytes over the bytes either treats specially), its framing, its values, and its error for the first line with a rejected token in any field, raised after the rows before that line, sequentially and across parallel morsels. Each source keeps the reader the previous binary used for it (`Node::fixed_scan_below` replays that decision), so every answer is unchanged — with one exception, a defect: a computed projection **over a filter or join** ran as a row `Map` above a batch subtree that had been pruned to the subtree's own columns, so every expression over another column was NULL (`select received_bytes + 1 … where elb_status_code = '200'` returned `null`; from stdin it returned the value). Those queries now return the values, and — the columns being read now — fail with the scan's `Reader Error` at the row of an unparseable token in one of them, by the rule of the entry above.

### Performance

- **Column kernels for computed projections (`src/execution/batch_kernels.rs`)**. `BatchExpressionOperator` evaluated every computed expression one `Value` at a time; only a left-associated chain of `Float64` `+`/`*` had a column path. `BoundExpression::evaluate_column` now evaluates an expression over the whole batch where the operand columns' types determine the result, and returns `None` otherwise (nested paths, untagged functions, `Mixed` operands, type errors), which leaves that expression to the row evaluator. Errors keep row order through a frontier: subexpressions are evaluated in the row evaluator's order over the rows before the first failure found so far, so the batch ends at the first failing row with the error of the first subexpression that fails on it, and expressions without a kernel are then evaluated row by row up to exactly that point (their side effects and errors are those of the row loop). Kernels are chosen by a tag only the function library's own registration sets (`BuiltinKernel`), never by name. An expression that contains a function without a kernel or a nested path is not started on (`has_kernel_shape`), so no kernel's work is thrown away. Budgeted queries keep the row evaluation, as the `Float64` chain did.
- **String kernels: `lower`, `upper`, `split_part`**. Over a dictionary column the function is applied once per dictionary entry and the rows keep their codes; over a plain string column it writes into one byte arena, with ASCII fast paths that equal `CompactString`'s Unicode case mapping on ASCII and `memchr` for one-character delimiters.

- **Formulas as values: `x LIKE p`, comparisons, `AND`/`OR`/`NOT`, `IS NULL`, `IN`**. A projected formula (`user_agent like '%Firefox%' as ff`, `status_code >= 500 as failed`) is evaluated by the bitmap evaluator of WHERE (`batch_predicate`, proved equal to the row evaluator by `evalB_spec`): TRUE and FALSE become a boolean column and UNKNOWN its NULLs, with LIKE matched once per dictionary entry or distinct string. That evaluator says that some row fails, not which is first, so on that path the formula is evaluated again row by row up to the first failing row.

- **Checked `Int64` arithmetic kernels (`+ - * /`), and `Int64`/`Float64` mixes**. Two integer operands — columns, or a column and a constant — are combined in one branch-free pass that computes wrapping results and records only *whether* some row overflowed; a second pass over the evaluated rows then finds the first row that really overflows (`Numeric result exceeds the 64-bit integer range`), so an overflow in the stale data of a NULL, MISSING or filtered row is never an error. An integer divided by zero is NULL; `i64::MIN / -1` overflows. An integer and a float give the float the row evaluator gives, the integer rounded to binary64 first, bit for bit. NULL and MISSING are the AND of the operands' bitmaps.
- **`CASE WHEN` on selection bitmaps**. Each condition is evaluated (by the bitmap evaluator above) on the rows no earlier branch took, and each branch's value on the rows its condition is TRUE for, so a condition or a value fails only for a row the row evaluator would evaluate it on: `case when status >= 500 then 0 else cast(text as int) end` never casts the text of a failed request. The branches' columns are merged into one typed column — constants into a dictionary of the branch strings with one code per row — when every branch holds values of one type; branches of different types keep the dynamic column of the row evaluator.
- **`CAST` kernels for the scalar types**. Integer, float and boolean columns convert to each other and to strings in typed loops, and string columns parse to `Int`, `Float` and `Boolean` — once per dictionary entry for a dictionary column. A string that does not parse (`Type Mismatch`) or a float outside `Int64` (`Numeric Overflow`) is the error of its own row; `Mixed` and timestamp sources, and pairs of types that never convert, stay with the row evaluator.

- **Results** (medians, ms):

  | Query | Before | After | DuckDB 2.0.1 |
  | --- | ---: | ---: | ---: |
  | JSONL: `lower`, `upper`, `split_part` | 348.8 | 178.6 | 228.4 |
  | JSONL: `user_agent like '%Firefox%'` as a column | 201.7 | 142.7 | 171.5 |
  | JSONL: two `cast`s | 179.0 | 151.2 | 186.6 |
  | JSONL: `bytes * 8 / 1024` and `case when status_code >= 500 …` | 182.8 | 154.1 | 189.9 |
  | JSONL: `bytes * 8 / 1024` | 158.3 | 143.5 | 169.2 |
  | JSONL: `case when status_code >= 500 then 'err' else 'ok' end` | 152.3 | 140.7 | 167.7 |
  | ELB: `sent_bytes * 8 / 1024` | 7,744 | 223 | — |
  | ELB: `sum(sent_bytes * 8)` | 7,099 | 195 | — |
  | ELB: `upper(user_agent)`, `backend_processing_time * 1000.0` | 8,537 | 236 | — |

  On one thread the cost of an expression over the plain projection of its columns falls from +106% to +14% (string functions), +32% to −6% (`LIKE`), +28% to +8% (`CAST`), +19% to +3% (`Int64` arithmetic) and +14% to +2% (`CASE`). Plain projections are unchanged.

### Verification

- **The kernels' error order and three of the kernels proved (`lean/Logq/Kernel.lean`)**: `frontier_eq_rowMajor` (evaluating a list of evaluations one after another, each over the rows before the first failure found so far, ends at the first row on which any of them fails with the error of the first that fails on it — where row-by-row evaluation stops; `advance_advance` is the two-evaluation case and `firstFail_spec` the scan), `truthColumn_spec` (conditions: the bitmap evaluator when no row fails, by `evalB_spec`, and rows up to the first failure otherwise), `caseColumn_spec` (`CASE` on selection masks gives every row the row evaluator's value and fails on the row and with the error it fails with; a branch never fails on a row that does not take it) and `arithColumn_spec` with `arith_cell` (the wrapping pass, overflow flag and scan of the `Int64` kernel are `Value.arith` on every row, with MISSING before NULL, NULL for division by zero and `NumericOverflow` on the first active row that overflows; stale data in absent or inactive rows raises nothing). `lean/Logq/Audit.lean` now checks **244** theorems (up from 237), standard axioms only. The string, `CAST` and float kernels and the merge of `CASE` branches are tested, not modelled.
- **`./scripts/verify.sh`**: the differential test, whose generated queries project arithmetic, `CASE`, `COALESCE`, `NULLIF` and `CAST` through the row, batch and parallel pipelines, passes against the Lean interpreter: 400 tables, 8,000 queries and 4,800 join/set-operation queries, 0 divergences.
- **`src/execution/batch_kernels.rs` tests**: every kernel against the bound row evaluator on the same batch, under four selections — same first failing row and error, same value (floats by bits) in every active row before it, MISSING in inactive rows — over plain and dictionary columns holding empty strings, text beyond ASCII (ß, final sigma, İ, the Kelvin sign, titlecase digraphs), bytes that are not UTF-8, NULL and MISSING; `split_part` for ten delimiters (empty, multi-byte, multi-character, U+FFFD) × nine indexes from `i64::MIN` to `i64::MAX`; shapes that must stay with the row evaluator; and functions a caller registers under a kernel's name.
- **`tests/batch_expressions.rs`**: computed projections over all four formats against the stdin row reader, byte for byte including exit status and the rows printed before an error; 25 kinds of bad line (bad and out-of-range numbers, non-finite floats, bad timestamps, hosts and requests, short, blank and whitespace-only lines, stray quotes, apostrophes and brackets, an unterminated quote, CR, form feed, extra fields, invalid UTF-8) at every position among good lines, with and without a final newline; a 17 MiB file through the parallel workers with a bad token and an overflow in either order, under filters, grouping, ordering and prefix LIMIT; and the plans that keep the lenient scan.
- **After merging the entry above (`master` `303b171`)**: the merged binary against master's on 450 more random ELB files (5,400 runs): 0 differences; the nine benchmark queries' outputs are byte-identical to the timed binary's, and their single-thread paired medians are within 1.3% of it. Two tests here that pinned the lenient scan's NULL for an unparseable token now pin its `Reader Error`.
- **Differential run against the binary this work started from (`dd34cea`, before the entry above)**: 1,200 random ELB files (0–2,500 lines, up to half of them corrupted in 20 ways, plain and gzip) × 6 of 29 query shapes (projections, filters, aliases, aggregates, grouping, DISTINCT, ORDER BY, LIMIT, joins, set operations, time buckets) × 1 and 4 threads: 14,400 runs, 6,226 queries moved from the row to the batch pipeline, 0 differences in output, error text or exit status. 750 of the files ran before the kernels existed, 450 on the final binary. Queries over a filter carried `(c is null or c is not null)` conjuncts for the projected columns so that the previous binary read them.

## Unreleased — Columnar parallel full ORDER BY, spill to disk, windowed reads and parallel output (2026-12-04)

Measurements, method and the review of the proposal that prompted this work:
[`docs/performance/2026-12-04-full-sort-spill-output.md`](docs/performance/2026-12-04-full-sort-spill-output.md).
1 GB JSONL, 4,680,190 rows, 12 workers, hyperfine medians with output discarded; answers
byte-identical to the previous binary and in DuckDB's row order.

### Changed

- **A full `ORDER BY` no longer fails at `--max-memory`: it spills (`src/execution/sort_spill.rs`)**. When the rows retained for a sort without LIMIT outgrow the budget, they are written as a sorted run to an unnamed temporary file in the system temporary directory (`TMPDIR`), removed by the operating system however the query ends, and the result is the k-way merge of the runs — in several passes when the budget cannot buffer every run. Rows cross the file in a lossless encoding of `Value` (MISSING and NULL distinct, float bits, timestamp nanoseconds and offset, object key order). Both pipelines spill, so `SELECT *` and nested-key sorts are bounded too. Merge read buffers are charged to the query tracker; a budget too small for a two-way merge still fails with `MemoryBudgetExceeded`, and GROUP BY, DISTINCT, set operations and joins still stop at the budget. The 2-column sort that needed 468 MiB completes in 0.83 s under 64 MiB (109 MiB footprint) and in 0.81 s under 16 MiB (42 MiB).
- **Plain files are read, never memory-mapped (`src/execution/pipeline/source.rs`)**. `FileRangeReader` reads each newline-aligned range with positional reads into one 264 KiB window per worker and finds its own line boundaries; `aligned_range` remains as its tested specification. A file that shrinks under a query ends its ranges early instead of faulting, and logq no longer has an `unsafe` mapping. `memmap2` moves to dev-dependencies (one diagnostic example); `tempfile` becomes a dependency.

### Performance

- **Columnar parallel full sort (`src/execution/columnar_sort.rs`, `batch_orderby.rs`)**: the batch `ORDER BY` without LIMIT kept one boxed `Value` per cell, sorted a permutation on one thread and scattered into a second set of vectors. It now retains the input batches as typed columns, sorts one fixed-width entry of `u64` words per row in parallel — per key an optional type-tag word and an exact `i64`/binary64 key or a big-endian string prefix sized to the column, then the row position, which makes the unstable sort stable — and compares through the columns only where a prefix cannot decide. Output batches are gathered ahead by worker threads in order (`src/execution/ordered_parallel.rs`). Sorting 4.68M rows by `latency DESC, request_id ASC` takes about 35 ms of the query.
- **Batch-native parallel output (`src/app/batch_output.rs`)**: NDJSON, JSON and CSV are formatted a batch at a time into one buffer per batch; after 16 batches up to eight threads format while the calling thread pulls and writes in batch order. CSV no longer goes through `BatchToRowAdapter`. Rows returned before a stream error are still written before the error.
- **Results**:

  | Query | Format | Before | After | DuckDB 2.0.1 |
  | --- | --- | ---: | ---: | ---: |
  | Full ORDER BY, 2 columns | NDJSON / CSV | 1,484 / 2,479 ms | 229 / 232 ms | 328 / 324 ms |
  | Full ORDER BY, 9 columns | NDJSON / CSV | 2,867 / 6,188 ms | 377 / 382 ms | 567 / 490 ms |
  | 9 columns, no sort | NDJSON / CSV | 1,305 / 5,174 ms | 259 / 248 ms | 482 / 411 ms |
  | `where status_code >= 500`, 4 columns | NDJSON / CSV | 189 / 711 ms | 132 / 139 ms | 207 / 203 ms |
  | `count(*)`, group-by, top-10 | NDJSON | 104 / 124 / 148 ms | 99 / 118 / 142 ms | 146 / 174 / 180 ms |

  Peak RSS of scans falls from 1,032 MiB (the mapped file) to 11–13 MiB (DuckDB: 270 MiB). The full sort's peak footprint falls from 928 MiB to 468 MiB on two columns and from 4,071 MiB to 1,534 MiB on nine (DuckDB: 972 and 2,680 MiB).

### Verification

- **External merge sort proved equal to the stable sort (`lean/Logq/Sort.lean`)**: `kWayMerge_eq_stableSort` (merging the stably sorted consecutive chunks of the input, least head first and lowest run index on ties, is the stable sort of the input), `kWayMerge_multiPass` and `kWayMerge_passes` (any number of intermediate passes over consecutive groups of runs), `externalSort_eq_stableSort` (with any correct, possibly unstable, run sorter over `(row, sequence)` entries) and `kWayMerge_heap_unique` (the heap's root is the row the model selects). `lean/Logq/Audit.lean` now checks **237** theorems (up from 225), standard axioms only.
- **Forced-spill pipelines in the differential test (`tests/lean_differential.rs`)**: every query that sorts its whole output also runs on `row-spill`, `batch-spill` and `parallel-spill`, where the test hook `LOGQ_SORT_RUN_ROWS` cuts a run every one to three rows and `LOGQ_SORT_FAN_IN=2` forces several merge passes. 400 tables: 7,758 forced-spill runs, 0 divergences.
- **`tests/orderby_execution.rs`**: full sorts against the stdin row pipeline on every layout and thread count; exact order of mixed values; budgets that spill and budgets that must still fail; forced runs and merge passes on both pipelines; every value kind through runs of one to five rows; and CSV, JSON and NDJSON bytes of large results against the row pipeline.

## Unreleased — Full `Int64 / Float64` numeric migration with synchronized Lean 4 proofs (2026-12-04)

### Breaking / Numeric Contract (`docs/proposals/numeric-migration.md`)

- **Runtime widened from `Int32 / Float32` to signed `Int64` and IEEE 754 binary64 `Float64`**:
  - Migrated `Value::Int(i64)`, `Value::Float(OrderedFloat<f64>)`, `TypedColumn::{Int64, Float64}`, SIMD/bitmap kernels (`src/simd/kernels.rs`), SQL/AST literals (`src/syntax/`), logical planning/folding (`src/logical/`), all scalar and aggregate functions (`src/functions/`), all log readers (`json_tokenizer`, `json_reader`, `json_column_builder`, `field_parser`, `datasource`, `regex_format`), row/batch/parallel execution engines, and output formatters.
  - Updated the runtime numeric invariant in `CLAUDE.md` and marked `docs/proposals/numeric-migration.md` implemented.
- **Unified cross-type numeric equality, hashing, canonical keys, and ordering**:
  - `Int64(n) == Float64(n as f64)` holds consistently across `=`, `!=`, `IN`, `BETWEEN`, `DISTINCT`, `GROUP BY`, hash joins (`JoinKey::SingleInt(i64)` and `DenseInt64`/`SparseInt64` via `f64_to_exact_i64`), `ORDER BY`, `array_sort`, and extrema.
  - `Int64(0) == Float64(0.0) == Float64(-0.0)` share one canonical key and hash while preserving the first-occurrence representative and original projected float sign bit.
  - Exact `cmp_i64_f64` compares `Int64` and `Float64` by mathematical value without rounding `i64` through `f64` (`9007199254740993 > 9007199254740992.0`, `i64::MAX < 2^63`). All NaN payloads form one equality/key class sorting after `+inf`.
  - Guarded `(H2)` interior check in `PrefixSortEncoder` keeps 8-byte numeric prefix slots while falling back to exact `compare_records` only on collisions outside `|x| < 2^53`.
- **Exact checked `i128` integer `SUM` and `Float64` `AVG`/mixed `SUM`**:
  - Integer-only `SUM` accumulates in a checked 2-limb `i128` `SumState` (keeping `size_of::<AccumulatorState>() <= 40` bytes) and finalizes to checked `Int64`, making integer `SUM` strictly order-independent across every partition layout (`[i64::MAX, 1, -1] = i64::MAX`, `[i64::MAX, 1]` errors at finalization). Mixed/float `SUM` and `AVG` return `Float64` and retain parallel `f64` partial-sum merging.
- **Strict JSON/input range validation & exact binary64 round-tripping**:
  - JSON/input integers outside `i64::MIN..=i64::MAX` (including `u64 > i64::MAX` such as `9223372036854775808` and `18446744073709551615`) and non-finite floats (`1e309`) return explicit numeric-range errors, including inside pruned/ignored/nested fields; `-0` parses as `Float64(-0.0)`.
  - Enabled `serde_json`'s `float_roundtrip` feature so fallback paths and JSON serialization preserve shortest exact binary64 round-tripping (`1.0` stays distinct from `1`, `-0.0` retains its sign bit); aligned `MAX_FAST_DEPTH = 127` in `json_tokenizer.rs` with `serde_json`.

### Verification

- **Synchronized Lean 4 proofs (`lean/Logq/{Value,ValueIEEE,Aggregate,Bitmap,Query,MultiQuery,Audit}.lean`, `lean/Main.lean`)**:
  - Proved exact `Int64`/`Float64` comparison & unified numeric equality (`cmpNumKey_*`, `eqv_iff_sortCmp_eq`, `eqv_int_float_iff`, `f64InI64Range_iff_specCmp`), O(1) Rust helpers (`cmpI64F64_eq`, `f64ToExactI64_iff`, `f64TruncToCheckedI64_inI64`), guarded `(H2)` prefix-sort soundness (`prefixKey64_monotone`, `prefixKey64_exact_interior`), exact checked `i128` integer-only `SUM` associativity (`SumState.combine_*`, `Acc.foldAcc_sum_intOnly_append`), and `i64/f64` SIMD filter/sum kernels (`Bitmap.filter*`, `sumI64Selected_no_overflow`).
  - `lean/Logq/Audit.lean` now verifies **225** headline theorems (up from 207) using only Lean's standard axioms (zero `sorry`, zero `native_decide`).
  - Added chunked parallel reference evaluation (`runQueryChunked` / `query-chunks` and `runMultiQueryChunked` / `query-multi-chunks`) and expanded `tests/lean_differential.rs` to 64-bit boundaries (`±2^53 ± 1`, `±2^63`, `i64::MIN/MAX`) with **0-ULP bit-exact** checking across 400 single-table (8,000 queries) and 400 multi-table (4,800 queries) scenarios (**0 divergences**).
  - Replaced the deferred-width test in `tests/execution_matrix.rs` with `int64_float64_adoption_gates_hold_across_all_pipelines_and_layouts` covering every gate across `stdin`, `plain (1t/4t)`, concatenated `gzip`, and mixed shards.

### Performance

- **Answer-checked 16-query 3-way benchmark (hyperfine, default threads, pre-migration `cc5c644 i32/f32` vs `i64/f64` vs DuckDB 2.0.1)**:
  - `i64/f64` matches DuckDB 2.0.1 with **exact integer equality** on `SUM(bytes)` (eliminating `f32` truncation loss present in `cc5c644`) and `<= 1e-9` relative tolerance on `f64` floats across all 16 queries.
  - Beats DuckDB 2.0.1 on **all 16/16 queries** (`0.30×–0.98×` DuckDB; geometric mean **0.647×** DuckDB, i.e. 1.55× faster).
  - Geometric mean widening overhead vs `cc5c644 (i32/f32)` is only **+2.0%** (`1.020×`), with virtually unchanged peak RSS (1 GB queries ~1,033 MiB vs ~1,033 MiB; 4.68M-group `core_unique_topn` 1,580.2 MiB vs 1,581.0 MiB).

## Unreleased — Formal verification & performance in lockstep: parallel MIN/MAX/FIRST/LAST, fused Top-N GroupBy, and multi-table Lean differential testing (2026-12-04)

### Verification

- **Family-partitioned parallel `MIN`/`MAX`, `FIRST`/`LAST`, and fused Top-N proofs (`lean/Logq/Value.lean`, `Aggregate.lean`, `GroupMerge.lean`, `Sort.lean`, `Join.lean`, `Formula.lean`)**:
  - Formalize `ValueFamily` (`num | str | bool`) and prove within-family left-biased associativity of `MIN`/`MAX` (`lessThan_min_assoc`, `lessThan_max_assoc`), including mixed `Int`/`Float` ties, `-0.0`/`0.0`, and `NaN`.
  - Introduce `ExtremumState` (tracking the first observed family and per-family extrema) and prove `ExtremumState.wf_step`, `wf_merge`, `merge_step`, and `finalize_fold_eq_seq`: finalizing merged family-partitioned partial states equals sequential `MIN`/`MAX` on every heterogeneous stream (contrasting naive 1-slot merge `minMerge_not_sequential`).
  - Add `AggKind.first`/`last` (skipping `MISSING` while retaining `NULL`, matching Rust `AccumulatorState`) and remove the `k ≠ .min ∧ k ≠ .max` restriction from `Acc.foldAcc_append`, `groupAcc_append`, `groupAcc_chunks`, `groupAcc_chunks_cons`, and `groupAcc_chunks_partitioned` — now proved for all 8 modelled aggregates.
  - Prove fused partitioned GroupBy + lazy per-segment Top-N (`topN_partitioned_groupAcc`) and hash-partitioned per-partition Top-N with ordinal restoration (`Sort.topN_partition_prune`, `topN_mergePartition_groupAcc`) preserve exact `ORDER BY … LIMIT k` results including tie-break order.
  - Prove `Form.eval_and_split_of_errorFree`, `Join.join_push_left_filter_left_pure`, `Join.join_push_right_filter_pure`, and counterexample `Join.join_push_right_filter_left_unsound` (right filter pushdown below `LEFT JOIN` is unsound).
  - `lean/Logq/Audit.lean` now audits **207** headline theorems (up from 188) using only Lean's standard axioms.
- **Multi-table reference interpreter & differential testing (`lean/Logq/MultiQuery.lean`, `lean/Main.lean`, `tests/lean_differential.rs`)**:
  - Extend `logq-model` with named multi-table inputs (`(table NAME)`), `INNER`/`LEFT`/`RIGHT` joins over `Logq.Join`, and all 6 set operations (`UNION [ALL]`, `INTERSECT [ALL]`, `EXCEPT [ALL]`) over `Logq.SetOp`, plus `FIRST`/`LAST` aggregates.
  - Extend `tests/lean_differential.rs` with `FIRST`/`LAST` in single-table queries and a new `logq_agrees_with_the_lean_model_on_joins_and_set_operations` suite (400 table pairs × 12 join/setop queries × 3 pipelines = 14,400 multi-table runs alongside 400 × 20 single-table runs; **0 divergences**).

### Performance

- **Parallel family-partitioned `MIN`/`MAX` and `FIRST`/`LAST` (`src/execution/types.rs`, `src/execution/batch_groupby.rs`)**: replace `AccumulatorState::Min`/`Max`'s single `Option<Value>` with `ExtremumState` (`Empty | Single(Value) | Multi(Box<FamilyExtremum>)`), keeping `size_of::<AccumulatorState>() <= 40` inline with zero heap allocation on homogeneous inputs and enabling `Min`/`Max`/`First`/`Last` in `BatchGroupByOperator::supports_parallel` with typed `Int32`/`Float32` ungrouped fast paths and accurate `--max-memory` reservation accounting on merges. On 1 GB JSONL (`core_multi_agg_region`: `COUNT(*), SUM(bytes), AVG(latency), MIN(latency), MAX(latency) GROUP BY region`), median wall time drops from **247.2 ms → 140.0 ms** (**1.77× faster**, beating DuckDB 2.0.1's 162.9 ms at **0.86×**).
- **Fused zero-allocation borrowed-key Top-N in partitioned GroupBy (`src/execution/prefix_sort.rs`, `src/execution/types.rs`, `src/execution/batch_groupby.rs`, `src/execution/pipeline/sinks.rs`, `src/execution/parallel.rs`)**: add `BoundedTopN::try_push_lazy_with` (caching `heap[0]` sort-key values) and fuse lazy Top-N directly into `PartialAggregateState::finish_segment_top_n` and `finish_top_n`, comparing borrowed encoded key slices and unfinalized accumulator states with zero heap allocations on rejected rows while still validating `COUNT` cardinality overflow on every group. Also defer `stored_key` lookup inside `merge_partition` until a 32-bit hash match (avoiding random `key_ends` cache misses on unique keys) and add an ASCII fast path in `encode_string`. On 1 GB JSONL (`core_unique_topn`: 4.68M unique `request_id` groups, `ORDER BY n DESC, request_id ASC LIMIT 5`), median wall time drops from **222.6 ms → 178.8 ms** (**1.24× faster**, beating DuckDB 2.0.1's 188.1 ms at **0.95×**).

### Fixed

- **Qualified `INNER JOIN` columns no longer inherit left values when right cells are `MISSING` (`src/execution/batch_hash_join.rs`)**: caught by the new multi-table Lean differential test. On `INNER JOIN` and residual evaluation schemas, when a right-side `ColumnScope::Both` column shared a name with a left-side column, `left_bare_fallback` was attached directly to the shared slot, causing qualified `right.col` to silently read `left.col` when absent in `right`. Now emits a separate `QualifiedOnly` slot without fallback and a `BareOnly` slot with fallback only when needed (regression test `inner_join_missing_right_column_does_not_leak_left_value` in `tests/verified_semantics.rs`).
- **Row-pipeline `HashJoinStream` preserves left table alias scopes across colliding right-side field names (`src/execution/stream.rs`)**: caught by the new multi-table Lean differential test. When the right input (or its `LEFT JOIN` NULL-padded record) contained a bare JSON field matching the left table's alias (e.g. `a RIGHT JOIN b` where table `a` has field `"b"`), `left.merge(right)` overwrote the left table's alias object. Now restores left alias scope objects in `merge_records` and `residual_variables` (regression test `join_left_alias_survives_colliding_right_field_name` in `tests/verified_semantics.rs`).

## Unreleased — Morsel-driven pipeline, parallel batch hash join, and batch set operations (2026-12-03)

### Verification

- Add Lean 4 formalizations and proofs for equi-joins and set operations in `lean/Logq/Join.lean` and `lean/Logq/SetOp.lean`, plus `Form.ErrorFree` and `Form.eval_and_swap_of_errorFree` in `lean/Logq/Formula.lean`. Prove hash-table build/probe equivalence with nested-loop specification (`Join.hashJoin_eq_joinSpec`), morsel-parallel probing order-equivalence (`Join.hashJoin_chunks`), NULL/MISSING and empty-right join semantics, pure left-filter pushdown (`Join.join_push_left_filter_pure`), and chunked batch execution and exact multiplicities for `UNION ALL`, `INTERSECT [ALL]`, and `EXCEPT [ALL]` (`SetOp.unionAll_chunks`, `SetOp.intersect_batch_chunks`, `SetOp.except_batch_chunks`). `lean/Logq/Audit.lean` now verifies **188** headline theorems (up from 172) using only Lean's standard axioms.

### Architecture & Performance

- **Unified morsel-driven push pipeline (`src/execution/pipeline/`)**: replace ad-hoc parallel scan/aggregate/distinct/top-N wiring with a composable `PipelineSource` + `WorkerOp` planner (`planner.rs`, `source.rs`, `operators.rs`, `sinks.rs`). `MorselStreamingStream` schedules 256 KiB newline-aligned mmap morsels dynamically across workers with per-slot targeted condition variables (eliminating broadcast wakeups), bounded reorder buffers, sparse-batch compaction (`ColumnBatch::compact_if_sparse`), exact first-failing-row error cutoff, demand-driven `LIMIT` cancellation, and shared `--max-memory` tracking. Filters, simple/expression projections, and hash-join probing now execute inside worker threads rather than serializing intermediate batches onto the consumer thread.
- **Vectorized morsel-parallel batch hash join (`src/execution/batch_hash_join.rs`)**: execute `INNER`, `LEFT`, and `RIGHT` equi-joins (with optional batch residual predicates) directly in the batch pipeline instead of falling back to row `HashJoinStream`. Add `BatchStream::scopes()` (`ColumnScope::Both`, `QualifiedOnly`, `BareOnly`) and per-alias `ScopedProjections` pushdown (`src/execution/field_analysis.rs`) so each side scans only its required fields while preserving exact `LEFT JOIN` qualified (`MISSING`) versus bare (`NULL`/left-fallback) semantics and zero overhead on single-table queries. `HashJoinTable` stores compact columnar build payloads behind specialized `Empty`, `DenseInt32` (single-array L1 lookup), `SparseInt32`, `SingleUtf8`, and `Generic` indices; `WorkerOp::HashJoinProbe` probes the shared `Arc<HashJoinTable>` lock-free in parallel workers and fuses directly into `MorselAggregateStream`.
- **Batch set operations (`src/execution/batch_setop.rs`)**: execute `UNION [ALL]`, `INTERSECT [ALL]`, and `EXCEPT [ALL]` in the batch pipeline (`BatchUnionOperator`, `RightRowBag`, `BatchSetFilterOperator`, and multi-schema `BatchDistinctOperator`) with independent per-branch JSON/scoped projections, lazy right-branch opening on `UNION ALL`, and sequential branch worker lifetimes.
- **Safe logical optimizer passes (`src/logical/optimizer.rs`)**: enable `optimize_plan` in logical planning with two semantic-preserving rewrites: (1) `push_filters_below_joins` pushes statically error-free single-side conjuncts below `INNER` (left/right) and `LEFT` (left only) joins when all conjuncts and join residuals are error-free (`is_error_free_formula`), and (2) `dedup_groupby_map_projections` collapses duplicate variable projections under `GroupBy` (e.g. `AVG(x), MIN(x), MAX(x)`).
- **Projection fast paths (`src/execution/batch_project.rs`)**: preserve typed columns on repeated source references (cloning instead of degrading to `TypedColumn::Mixed`) and cache column-resolution plans with a zero-allocation identity passthrough path.
- **Answer-checked 3-way benchmarks (hyperfine, default 12 threads, vs `fbf6d74` baseline and DuckDB 2.0.1)**:
  - 100 MB JSONL × dim `INNER JOIN` + `GROUP BY`: 1,612 ms → 19.5 ms (**82.8× faster**, 0.28× DuckDB 70.3 ms).
  - 1 GB JSONL × dim joins (`INNER`, `LEFT`, and pushed-filter `INNER`): 137–151 ms vs DuckDB 161–172 ms (**0.83–0.88× DuckDB**).
  - 100 MB JSONL set operations (`UNION ALL`, `UNION`, `INTERSECT`, `EXCEPT`): 897–1,144 ms → 29–34 ms (**31–34× faster**, 0.29–0.33× DuckDB 99–115 ms).
  - 1 GB JSONL multi-filter streaming (`x_multi_filter_1gb`, `s_filter_large_out_csv`): 1.03–1.08× faster than baseline and faster than DuckDB, with zero regressions across core `COUNT`, `GROUP BY`, `ORDER BY ... LIMIT`, and `DISTINCT` workloads.

## Unreleased — Lean verification and semantic fixes (2026-11-30)

### Verification

- Add a Lean 4 model of logq's query semantics in `lean/` (core Lean only): three-valued logic, predicate evaluation with errors and short-circuiting, the row filter, constant folding, the batch bitmap evaluator, exact value comparison, LIKE, accumulators and the merge of parallel partial states, stable sort, top-N, the prefix sort and its IEEE-754 keys, and the bitmap kernels. Merging worker-local GROUP BY states in task order is proved equal to sequential grouping. A build-time audit checks that the 172 headline theorems use only Lean's standard axioms.
- Add `tests/lean_differential.rs`, which runs random queries over random tables through the row, batch and parallel pipelines and requires each to return the answer of the model's reference interpreter, a `verified-model` CI job, and `scripts/verify.sh`. See [the verification guide](docs/verification.md).
- Prove that DISTINCT is the representatives of grouping without aggregates (`dedup_eq_groupAcc`), so that merging the chunk groupings in task order is DISTINCT of the whole input, in the same order (`dedup_chunks`, `lean/Logq/Distinct.lean`). The differential test now compares DISTINCT results in first-occurrence order and adds four DISTINCT queries per table.
- Prove that the partitioned parallel GROUP BY merge restores the task-order merge (`groupAcc_chunks_partitioned`): merging each key partition's groups chunk by chunk, then walking the chunk states in task order and emitting each key at its first occurrence, gives the sequential grouping.
- Prove that merging per-task bounded top-N candidates in task order is the sequential `ORDER BY … LIMIT k` over the whole input, order-exact with duplicate sort keys (`topN_merge`, `topN_idem`, `topN_flatten` in `lean/Logq/Sort.lean`, over `map_fst_stableSort_of_tie_monotone`: tags that are distinct and increase along ties — such as `(task, row)` pairs — sort like input positions). The differential test adds four `ORDER BY … LIMIT` queries per table over duplicate-heavy keys, each also run with two and eight threads, and `tests/topn_execution.rs` pins scan and GROUP BY top-N across layouts and thread counts: tie order, NULL/MISSING keys, `LIMIT 0`, a LIMIT above the input, `--max-memory` acceptance and failure, and input errors.
- The differential test prints queries with only the parentheses the grammar requires, and generates arithmetic and other expressions as operands of IS, LIKE, IN and BETWEEN and comparisons as left operands of comparisons, so it also checks operator precedence. String literals in its queries contain quotes and backslashes.
- The differential test compares error kinds. When the model reports an error, every pipeline must fail with the same kind (`Type Mismatch`, `Invalid Arguments`, the 32-bit integer overflow, `Invalid Type`). When several rows fail, that is the kind of the first failing row in input order. The temporary tolerance that let batch and parallel report another failing row's kind is removed. 400 and 2,000 tables run without a divergence.
- Refresh the parser fuzz seed corpus from the current tests and conformance cases (221 → 575 queries), add a keyword and operator dictionary (`fuzz/parse_query.dict`), and keep fuzzer-discovered seeds across refreshes (`scripts/extract_sql_corpus.py` now removes only its own `.sql` files). A 45-minute, 360-million-execution local soak of the reworked parser (8 jobs, ASan, `-max_len=512`, 30 s timeout) found no panics, hangs or memory errors; its set-cover-minimized discoveries (2,196 inputs, 289 KB) are checked in, raising the corpus's loaded coverage from 1,548 to 2,990 edges.

### Performance

- JSONL readers resolve an object's root keys to fields by comparing each key with the previous row's key at the same position, the first recommendation of the [DuckDB comparison](docs/performance/2026-11-30-duckdb-comparison.md#what-to-adopt). Only keys that differ are hashed, with hashbrown's default hasher instead of SipHash. This applies to the batch, parallel and row readers. Each reader remembers at most 256 key positions and keys of at most 64 bytes. Duplicate keys, field presence, validation of ignored values and error messages are unchanged. On the 1 GB benchmark file, the four harness queries that read fields run 1.15–1.18× faster on one thread and 1.09–1.23× faster with default threads; `count(*)` is unchanged.
- `SELECT DISTINCT` groups in the scan workers when it reads its whole input. An eligible plan (a supported projection over a plain file of at least 16 MiB, JSONL shards, or one gzip JSONL file) groups by every projected column with no aggregates, as GROUP BY does, and the consumer merges the worker states in task order. The result keeps the first occurrence of each row in input order at every `--threads` setting. A LIMIT above DISTINCT keeps the streaming operator, so input after the requested rows stays unread; so does `--max-memory`, because each worker would hold its own copy of a repeated key. An eligible DISTINCT that fails on more than one thread no longer prints rows before the error; the exit status and message are unchanged. On the 1 GB JSONL benchmark file (hyperfine medians, paired), `select distinct region, method from it` takes 216 ms instead of 468 ms with default threads (12 workers), the time of the GROUP BY control `select method, region, count(*), avg(latency) from it group by method, region` (212 ms, unchanged), and 1,530 ms instead of 1,815 ms with `--threads 1` (GROUP BY control: 1,559 ms, unchanged). `select distinct path` (10,000 keys) and `select distinct request_id` (4.68 million keys) are about 1.4× and 1.2× faster with default threads.
- The streaming DISTINCT operator encodes each row's key from the borrowed column values with GROUP BY's key encoding, so it allocates only for rows not seen before (1.7 KB instead of 2.1 MB for 32,768 rows with 12 keys). It keeps the existing typed equality, NULL/MISSING distinctness and memory charging; a stored key is charged by its encoded size.
- High-cardinality GROUP BY (recommendation 3 of the DuckDB comparison), measured step by step in [the report](docs/performance/2026-11-30-high-cardinality-groupby.md). Grouping 4.68 million JSONL rows by a unique key now takes 454 ms and 1,360 MiB peak RSS with default threads (was 1,137 ms and 2,936 MiB) and 2,065 ms and 772 MiB on one thread (was 2,934 ms and 1,497 MiB).
  - Each group's key hash is computed once by the worker and stored; table entries are 8 bytes (hash half and group index), so resizes and merges never re-read or re-hash a key, and merging reserves room and probes once per group. All states hash with copies of one seeded hasher.
  - Groups are stored flat (stored hashes, one byte arena of canonical key encodings, accumulators with a fixed stride), keeping each key once and decoding output values in `finish`. Groups whose first-row key values the encoding cannot reproduce (`-0.0`, NaN payloads, date-time offsets, composite values) keep those values, so output is unchanged.
  - `approx_percentile`'s t-digest state is boxed, so every accumulator slot shrinks from 96 to 40 bytes.
  - When every worker produces one state, the consumer merges 65,536 or more groups in parallel key partitions and builds each task's share of the output in parallel, in first-occurrence order; fewer groups or more tasks than workers keep the serial merge.
  - Answers, first-occurrence order at every `--threads` setting, COUNT/SUM/AVG states (i64/f64 until output) and their NULL/MISSING policies, `--max-memory` charges, and error and cancellation behaviour are unchanged. Low-cardinality grouping is unchanged.
- JSONL lines are tokenized by a hand-written scanner (`src/execution/json_tokenizer.rs`) instead of serde_json's visitor machinery (recommendation 4 of the [DuckDB comparison](docs/performance/2026-11-30-duckdb-comparison.md#what-to-adopt)), in the batch, parallel, gzip and row readers. For everything it accepts, the scanner reproduces serde_json 1.0.150's semantics exactly: the same number conversions bit for bit (the u64/i64/f64 visitor split and serde_json's non-`float_roundtrip` float algorithm, with its 19-digit significand truncation, POW10 scaling and saturated exponents), the same strict escape and surrogate validation, the same duplicate-key effects and field presence — and it validates every ignored value in full (escapes, number ranges, container grammar), so required-field pruning still rejects the same lines. Everything else — malformed input, anything serde_json rejects, nesting past 100 containers — makes the scanner bail before deciding anything, and the unchanged serde_json path re-parses the whole line, so every error keeps serde_json's message and position; wanted nested values are validated by the scanner, then decoded by the existing serde_json seeds over exactly their extent. A new test battery pins number conversions in float bits, unescaping byte for byte, error strings, the recursion limit, and random line sequences against serde_json itself as the oracle. SIMD parser crates were rejected without timing them: simd-json and sonic-rs parse floats correctly rounded where serde_json's default algorithm deliberately is not (that is what serde_json's `float_roundtrip` feature changes), so Float32 results could change bit patterns; their error messages and positions differ, which would force the same whole-line re-parse fallback; and simd-json mutates its input, which the immutable mapped files forbid. On the 1 GB benchmark file (hyperfine `-N --warmup 1 --runs 5` medians, two clean rounds, answers byte-identical in every cell): with `--threads 1`, `count(*)` 1,127 → 846 ms (1.33×), the selective filter 1,140 → 880 ms (1.30×), group-by-status 1,184 → 927 ms (1.28×), the LIKE filter 1,177 → 922 ms (1.28×), top-latency 1,349 → 1,104 ms (1.22×); with default threads the same queries run 1.14–1.29× faster (`count(*)` 148 → 115 ms, group-by-status 175 → 138 ms). The scan-only probe (mapped backend) improves 1.33× with no fields and 1.21–1.29× with fields. Controls: the unique-key group and DISTINCT, dominated by grouping, improve 1.09–1.27×, and the ELB reader is unchanged (1.01× ± noise). In the remaining zero-column scan, about a quarter of the time is line framing (`read_line`'s newline search, UTF-8 validation and copy), which is the comparison's separate framing item, not the tokenizer.
- JSONL batch scans take rows straight from the reader's window instead of framing each line with `read_line` first, removing the framing item above: the separate newline search, the line copy, and the whole-line UTF-8 validation pass. The scanner gains a window mode that ends the line at its newline — a newline is never whitespace there, so a line `read_line` would split is never merged (nothing else in the grammar can cross one), and the accepted extent is exactly `read_line`'s line — and validates UTF-8 where framing used to: ignored values and object keys where they are skipped, root keys where they are resolved (as decoded key bytes, so no `&str` is made per key), and wanted strings as they are resolved, where a span the word-at-a-time string scan saw as pure ASCII converts without being read again (one documented unsafe, pinned by an exhaustive test of the scan against a byte-at-a-time model and a debug assertion exercised by the whole test suite); everything outside strings only accepts ASCII, so an accepted line is valid UTF-8 in full. Anything else — a malformed line, a line crossing the reader window, a final line without a newline — bails with nothing consumed, and a fallback replicates `read_line` byte for byte (memchr to the first newline, spill assembly across windows, whole-line UTF-8 validation with the identical io error) and re-parses the complete line through the unchanged line-mode fast path and serde_json, so acceptance, values, error messages and positions are unchanged; a bailed window attempt leaves only column writes the re-parse repeats. The mapped, buffered-file, gzip-chunk and gzip-stream readers all flow through the one scan loop; the row reader keeps `read_line`, and mapped inputs are only read. Framing is pinned to a `read_line` oracle at window sizes from one byte up (CRLF and lone carriage returns, missing final newlines, blank and whitespace-only lines, newlines splitting values or inside strings, invalid UTF-8 in every position, overlong encodings and surrogates, multi-byte characters split across windows, lines longer than the reader buffer, an error after a full batch, Interrupted and failing readers, and a property test over random streams), and the window scanner to the line scanner on framed lines with arbitrary following bytes. On the 1 GB benchmark file (hyperfine `-N --warmup 1 --runs 5` medians of two clean rounds with binary order reversed, paired pristine-tree builds, answers byte-identical in every cell): with `--threads 1`, `count(*)` 877 → 793 ms (1.11×), the selective filter 918 → 806 ms (1.14×), group-by-status 962 → 869 ms (1.11×), top-latency 1,157 → 1,012 ms (1.14×), the LIKE filter 951 → 836 ms (1.14×); with default threads the same queries run 1.09–1.16× faster (`count(*)` 125 → 111 ms, the selective filter 144 → 124 ms). The scan-only probe (mapped backend) improves 1.14× with no fields (869 → 762 ms), 1.15× with one and 1.17× with all nine.
- `ORDER BY … LIMIT k` keeps a bounded heap of `k` candidates per parallel scan worker instead of sending every row to one consumer heap (recommendation 5 of the DuckDB comparison). On an eligible plan — the parallel grouping shapes: a supported projection over a plain file of at least 16 MiB or JSONL shards, with `k` at most 16,384 — each worker scans one contiguous range (or one shard per task) through its own heap and sends only the candidates, in the task's stable order, and the consumer's heap merges at most `k` rows per task. The same plan shape above an eligible parallel GROUP BY instead prunes each merged output batch to its local top `k` in parallel. The rows are exactly the sequential plan's at every `--threads` setting, duplicate sort keys included: tasks arrive in input order, so the consumer's arrival ordinal is the `(task index, row index in task)` tie-break (`topN_merge` and `topN_flatten` in `lean/Logq/Sort.lean`). ORDER BY still reads every task's whole range, so an input error surfaces exactly as with one thread. The per-worker heaps charge the query's shared memory tracker; a `--max-memory` budget close to the retained-state size can therefore fail at thread counts where the single heap fit, while a LIMIT above 16,384 keeps the single consumer heap. On the 1 GB JSONL file (hyperfine medians, paired, answers byte-identical): `order by latency desc, request_id asc limit 10` 262 → 198 ms with default threads (1.32×); `group by request_id order by n desc limit 5` over 4.68 million unique groups 343 → 247 ms (1.39×); `group by path order by n desc, path asc limit 10` (10,000 groups) 180 → 175 ms; the low-cardinality `group by status` control and all `--threads 1` timings are unchanged.
- IN and NOT IN over a plain column with batch-invariant items (literals, or scope names that are not columns) are evaluated as bitmap columns instead of a per-row interpreter loop (recommendation 6 of the DuckDB comparison; profile and measurements in [the report](docs/performance/2026-12-01-in-list-predicate.md)). Utf8 columns test all string items in one cached two-pass filter, DictUtf8 columns in one dictionary match table; other columns OR the per-item `Equal` column truths, keeping the NaN kernel gate. Three-valued logic (NULL/MISSING items and subjects), `Value` equality (Int never equals Float, NaN = NaN), item expressions' per-row errors with their first-match cutoff, selection and scope shadowing are unchanged and pinned by new batch-versus-row tests. On the 1 GB JSONL file (hyperfine, paired, answers byte-identical) `where region in (2 values) and method in (2 values)` went from 1.504 s to 1.239 s on one thread — from +23.0% over the `x_case_agg` control to +0.8%, the parity DuckDB shows — and from 204 ms to 181 ms (2.04 s to 1.73 s of CPU) with default threads.

### Fixed

- `IS`, `LIKE`, `IN` and `BETWEEN` bind looser than arithmetic and tighter than comparisons: `a + b is null` means `(a + b) is null` instead of `a + (b is null)`, which was a type error, and a LIKE pattern or a BETWEEN bound may be an arithmetic expression (`x between y - 1 and y + 1`). Queries that parsed before keep their meaning: `flag = x in (1, 2)` is still `flag = (x in (1, 2))`, and `=` and `!=` still bind looser than `<`, `<=`, `>` and `>=`, so `flag = status >= 500` is `flag = (status >= 500)`.
- The row filter evaluates conjuncts in written order with the semantics of the batch evaluator: an UNKNOWN conjunct no longer skips later conjuncts (and their errors), and conjuncts are no longer reordered by measured evaluation time, which made errors depend on timing. Queries read from stdin and from files now fail or succeed alike.
- `LIKE` wildcards `%` and `_` match line breaks.
- Ordered comparisons between Int and Float are exact instead of rounding the integer to Float32, so `16777217 > 16777216.0` holds and WHERE agrees with ORDER BY, MIN and MAX.
- Single-quoted string literals (`'500'`, PartiQL's syntax, used throughout the README) and empty string literals (`''`, `""`) parse.
- A quote inside a string literal is written twice, as in SQL: `'it''s'`, and `"say ""hi"""` in double-quoted literals. Such literals were syntax errors; a backslash remains an ordinary character, so no query that parsed before changes meaning.
- `NOT` binds looser than comparisons and tighter than `AND`: `not s = 'a'` means `not (s = 'a')` instead of `(not s) = 'a'`, which silently returned no rows. `NOT` is accepted inside parentheses and in SELECT.
- CASE `THEN`/`ELSE` branches accept any expression, including arithmetic and a nested CASE.
- Row-path `ORDER BY … LIMIT 0` returns before reading input, like every other `LIMIT 0`.
- The row pipeline emits GROUP BY groups in order of first occurrence, like the batch and parallel pipelines, instead of hash order, which changed from run to run and reordered rows that tie under ORDER BY (such as the groups of `1` and `1.0`). The differential test's aggregate top-N queries again order by a nonempty prefix of the output columns, and `tests/topn_execution.rs` uses the stdin row pipeline as the GROUP BY reference, like the scan tests.
- Row errors raised while a blocking row operator consumes its input are reported with their cause and location instead of `Stream Error`.
- A predicate used as a value (a SELECT item, a CASE condition, a function argument) reports its own error, as it does in WHERE: `select x < true as r from it` fails with `Type Mismatch` instead of `Key Not Found` and the hint to check the column name.
- The batch and parallel pipelines report the error of the first failing row in input order, as the row pipeline does. They evaluated WHERE, and the projection that computes SELECT items and aggregate arguments, over a whole batch before passing any of its rows on. The bitmap WHERE evaluator also evaluates one operand at a time over the whole batch. So a later row's error could win: `select sum(x) as a0, sum(b) as a1 from it where not (x < 8)` reported WHERE's `Type Mismatch` on a later row instead of `Invalid Type` for an earlier row's SUM of a Boolean. A failing batch stage now passes on the rows before its failing row and raises the error after them. Later stages can still fail on those rows first, a LIMIT they satisfy never sees the error, and the rows written before an error are the ones the row pipeline writes. For example, `select sent_bytes from it where sent_bytes * 100000 > 0 limit 1` over an ELB file no longer fails with an overflow when its first row matches. Only the error path changes: a WHERE is evaluated again row by row there to find the first failing row.
- Aggregate errors keep their kind and message on every pipeline: `sum(s)` over a string fails with `Invalid Type`, pointing at the aggregate call, instead of `Aggregate Error`. `StreamError::Aggregate` now carries the `AggregateError`, including cardinality and percentile errors, which were `StreamError::General` before.
- `scripts/bench_e2e/benchmark.py` passes `-noheader` to DuckDB: DuckDB 2.0.1 prints a CSV header row in `-csv` mode, which the harness's answer validation reads as data.
- `scripts/bench_e2e/format_results.py` renders results from a single measured run (`--runs 1`). hyperfine exports no standard deviation for one run, and the report step crashed on it after the answers had been validated and the raw results written.

### Documentation

- Reorganize `docs/`: an index ([docs/README.md](docs/README.md)), dated performance reports under `docs/performance/`, the numeric proposal under `docs/proposals/`, the PartiQL specification under `docs/reference/`, and an index of the design history ([docs/plans/README.md](docs/plans/README.md)). Add [CONTRIBUTING.md](CONTRIBUTING.md) with the repository layout, workflow and release steps, and current benchmark measurements to [docs/benchmarks.md](docs/benchmarks.md).
- Exclude `lean/` from the published crate.
- Add a [DuckDB comparison](docs/performance/2026-11-30-duckdb-comparison.md): 15 answer-checked queries against DuckDB 2.0.1 at 100 MB and 1 GB, with default threads and with one thread. It includes peak memory, DuckDB's startup and schema-detection costs, a native-table control, and profiles of both engines. It ends with a ranked list of DuckDB techniques to adopt.
- Re-measure the five-query 100 MB suite after the four optimizations above and add the 2026-12-01 round to [docs/benchmarks.md](docs/benchmarks.md), paired against the previous round's `2d163ac` binary (rebuilt bit-identically from its clean tree) with the documented answer-checked protocol: the four field-reading queries are 1.10–1.19× faster with default threads and 1.16–1.18× faster on one thread, while `count(*)` and peak RSS are unchanged.
- Re-measure the five-query 100 MB suite after the JSONL tokenizer and IN-list changes and add the 2026-12-02 round to [docs/benchmarks.md](docs/benchmarks.md). It is paired against the previous round's `a4981e4` binary with the same answer-checked protocol. On one thread every query is 1.22–1.29× faster, `count(*)` included, and peak RSS is unchanged. Default threads are not reported for this round: the shared host was never quiet enough for both binaries of a round to pass the protocol's precision check.

## 0.3.0 - 2026-09-07

### execution, reuse, and capacity milestones (2026-09-06)

- Prune unneeded nested object descendants across JSONL row, batch, gzip and parallel readers, while validating every consumed JSON value. Index column projection masks once per batch and retain safe whole-value fallbacks for arrays, wildcards and scoped paths.
- Serialize JSON/NDJSON directly from borrowed batch columns, preserving field order, duplicate-alias replacement, Float32 spelling, lazy errors and output failure propagation. Add trusted Float32 column addition and constant multiplication kernels with per-operation rounding and scalar fallbacks.
- Support HAVING aggregate calls, including hidden aggregate outputs; reject unsupported global and nested-aggregate forms clearly. Bind nested, array and aliased aggregate inputs to their materialized columns without overwriting grouping keys or other aggregate arguments.
- Keep SQL constants out of the source-field namespace, apply FROM aliases to stdin consistently with files, and fix duplicate-alias full-sort/Top-N binding and a Top-N panic. Accept following clauses after IN, postfix and CAST expressions.
- Add a same-engine fresh/reused-plan diagnostic and a bounded fixed-schema external-sort example with temporary-disk quotas and exact-output validation. Retain both as experiments: measurements do not justify a production session API, and production spilling still needs lossless dynamic-value storage and shared query accounting.
- Add generated cross-path correctness checks and a generated conformance index checked in CI. Runtime numbers remain Int32/Float32.
- Publish reproducible CLI, lifecycle, kernel and external-sort runners with independent answer checks, immutable manifests and archived source/binary identities. Record the completed plan, [measured adoption decisions](docs/performance/2026-09-06-execution.md), and a proposed [Int64/Float64 compatibility contract](docs/proposals/numeric-migration.md).

### correctness, performance, and documentation audit (2026-09-06)

- Read every member of concatenated gzip files, including rows split across members, and report corruption or truncation in later members. Keep JSON prefix LIMIT demand-driven for simple projections, filters, and DISTINCT.
- Preserve literal-prefixed field names and scientific notation; allow spaced operators after CAST, CASE, and postfix predicates. Validate aggregate arity and percentile bounds during planning, accept case-insensitive aggregate names, and prevent zero-argument scalar calls or non-boolean arithmetic predicates from panicking.
- Correct Unicode character lengths, extreme substring/split indexes, integer overflow and invalid bit shifts. Validate arity on public function-registry calls and give array_sort the same total ordering as ORDER BY. MIN/MAX and percentiles ignore NULL/MISSING; mixed numeric extrema, discrete percentile ranks/endpoints, and descending approximate percentiles now return correct results.
- Propagate final output-write failures for every query output format and schema tables, reject unknown schema formats with a failing exit status, and accept underscores in table names.
- Bound parallel newline searches for oversized log rows, reduce Levenshtein workspace to the shorter string, stop split_part after the requested segment, and reuse cached regex matching workspace. Add correctness and allocation regressions for these paths.
- Protect benchmark result directories from accidental reuse so failed reruns cannot mix new samples with an earlier report.
- Refresh current architecture, CLI examples, development checks, memory and numeric limits, and historical benchmark labels.
- Make closed-stdout regressions deterministic when macOS tests launch subprocesses concurrently.

### next performance milestones (2026-09-05)

- Borrow nested batch values when resolving paths, retain movable columns in mixed projections, and evaluate supported complex predicates without copying unrelated columns. Preserve aliases, active masks, lazy errors and demand-driven LIMIT; budgeted mixed projections retain their existing materialization policy.
- Add answer-checked narrow/wide, predicate-selectivity, plain/gzip and 1/8/32/125-file controls, with paired CPU/wall measurements and reproducible input manifests. Track independent follow-on work in [the milestone plan](docs/plans/2026-09-05-performance-next-milestones.md).
- Execute eligible JSONL shards through one bounded worker pool with per-file filtering, projection and partial aggregation, including independent gzip decoders. Preserve ordered merging and cancellation; non-regular inputs retain lazy sequential processing so later FIFOs cannot block earlier errors.
- Use flate2's Rust zlib-rs backend after isolated decode/parse/CLI comparisons; keep the pinned flate2 version and Rust 1.85 compatibility requirement.
- Pipeline eligible single-gzip full aggregations through bounded decoded chunks and worker-local filters, expressions and aggregate states. Count the decoder within `--threads`; preserve one-thread and memory-budget fallbacks, decoded-prefix errors, cancellation and worker teardown.
- Bind batch calls to their actual function definitions and specialize trusted Float32 Plus chains into typed output, preserving per-step rounding, custom functions, masks, duplicate aliases and lazy errors. Serialize borrowed JSON/NDJSON records without rebuilding object trees, retaining exact public float formatting.
- Add diagnostic aggregation, expression, reader/task and gzip phase probes. Keep plain aggregate task scheduling unchanged after skew controls; do not enable broader kernels from isolated timings alone.
- Add opt-in Parquet/persisted ClickHouse reuse experiments with full representation checks, immutable prepared identities, preparation/storage costs and actual 1/10/100-query fresh-process and session controls. General transparent caching remains deferred outside the validated input contract.
- Resolve the existing lru dependency to 0.18.2 for RUSTSEC-2026-0253 and pass the advisory gates.
- Record final paired CLI controls, phase measurements, adoption decisions and limitations in [the next-milestones report](docs/performance/2026-09-05-next-milestones.md).

### performance expansion (2026-09-05)

- Build homogeneous JSONL primitive columns directly, avoiding per-row owned values and long-string allocations; preserve strict parsing, duplicate keys, mixed types and validity masks. Use a 64 KiB sequential JSON buffer.
- Execute supported JSONL projections and computed aggregate inputs with bound batch expressions. Preserve active-row masks, lazy CASE branches, duplicate aliases and demand-driven expression LIMIT behavior; fixed-format expressions retain their existing reader semantics.
- Correct computed SUM/AVG/COUNT inputs that previously read missing projection fields. Keep separate function occurrences independent and report COUNT/approximate cardinality outside the public Int32 range instead of silently narrowing, including the fixed-format COUNT scan fast path.
- Add deterministic paired workloads with independent answer checking, thread/CPU/RSS controls and reproducible provenance. Add identical-kernel JSON reader and allocation probes; JSON dictionary construction remains experimental because measured total query cost did not show a stable benefit.
- Track implementation and the acceptance criteria for subsequent aggregation, Top-K, shard scheduling, spilling, columnar reuse and numeric-width work in [the expansion plan](docs/plans/2026-09-05-performance-expansion.md).
- Recorded paired 100K/500K-row workloads, isolated scanner/allocation experiments and original JSONL/ELB/ClickHouse controls in [the expansion report](docs/performance/2026-09-05-expansion.md), including the remaining COUNT gap and CPU/RSS tradeoffs.

### performance corrections (2026-09-05)

- Parse JSONL directly into required root fields and typed batches while validating ignored input; preserve nested values, NULL/MISSING, duplicate keys and aliases. Keep unsupported dynamic projections on the strict row reader.
- Execute scans with shared mmap ranges, lazy file opening, bounded queues and controlled workers. Small ordered scan tasks avoid queue stalls; worker-local COUNT/SUM/AVG states merge without rounding intermediate results. `--threads 0` now resolves to available CPUs.
- Preserve batch execution under `--max-memory`, charging queued batches and retained grouping, sorting, DISTINCT and bucket state through shared reservations. Failures cancel workers and return nonzero CLI status.
- Correct COUNT(column), aggregate aliases and schemas, typed/Mixed grouping equality, NULL/MISSING predicates and aggregates, projection dependencies, stable mixed-value sorting, duplicate aliases and constant projections. Accumulate SUM in f64 and round once to the existing public f32 representation.
- Skip unchanged memory reservations so a generous budget does not serialize fixed-size parallel aggregate updates.
- Reuse LIKE regex search caches and dictionary matching, tokenizer offset storage and group key buffers. Compare TopK keys before constructing rejected payloads, and move full-sort output through its permutation.
- Compile time-bucket intervals once and aggregate computed batch buckets without assuming raw logs are sorted. Preserve timezone offsets, fractional timestamps and arbitrary input ordering.
- Make benchmark queries fail visibly, validate answers against an independent oracle, fix multi-key ORDER BY parsing and LIMIT timing, and record thread settings, data/query/binary hashes and build provenance.
- Recorded answer-checked 100 MiB/1 GiB comparisons, 1/2/4/8-thread scaling and memory-ceiling controls in [the performance report](docs/performance/2026-09-05-results.md).

## 0.2.0 - 2026-07-11

- Query a substantially expanded PartiQL subset, including INNER/RIGHT joins, subqueries, set operations, three-valued NULL/MISSING logic, approximate aggregates, array/string/date functions, and completed `time_bucket` intervals.
- Read gzip files transparently and scan deterministic globs or comma-separated shards without concatenating them first.
- Query schema-free JSONL, custom named-capture regex formats, and built-in Apache/nginx `clf` and `combined` logs.
- Stream newline-delimited JSON with `--output ndjson`; inspect batch/row selection with pipeline-aware `explain`; cap materializing queries with `--max-memory`.
- Diagnose syntax, planning, schema, and runtime failures with source locations, carets, contextual hints, and did-you-mean suggestions.
- Bound `ORDER BY ... LIMIT` memory to O(k), retain fixed-schema batch execution where supported, and publish reproducible end-to-end performance and memory measurements.
- Require Rust 1.85 or newer and ship current, advisory-clean dependencies with multi-platform CI.

## Current Status
Phase 4 complete. All phases done.

## Improvement Roadmap (2026-07-11)

- **WS1:** Cleared all compiler and Clippy warnings through Rust 1.97, restored all-target benchmark compilation, and modernized CI with current GitHub Actions, strict formatting/Clippy gates, an all-features check, and Linux/macOS/Windows tests.
- **WS2:** Added transparent gzip input plus deterministic glob and comma-list expansion for tables. Mixed compressed/plain shards are supported, while eligible plain files retain per-file mmap scanning.
- **WS3:** Migrated from clap 2's YAML configuration to clap 4's derive API, with version metadata sourced directly from `Cargo.toml`. Replaced the unmaintained `json` crate with `serde_json`, preserving JSONL field order and making nested objects/arrays round-trip through JSON output. Adopted Rust edition 2024 with a documented and CI-tested Rust 1.85 MSRV. Updated the remaining dependency graph to the newest MSRV-compatible releases, removed unused or vulnerable direct dependencies, and modernized chrono/criterion call sites. CI now rejects RustSec advisories through both `cargo audit` and `cargo deny`.
- **WS4:** Added a nightly parser-fuzz target with 221 source-derived seeds and a one-minute non-blocking CI smoke run, plus six proptest properties for numeric comparisons, three-valued logic, null arithmetic, and null ordering. Fuzzing found and fixed panics on overflowing integers and `LIMIT` values. Added a 54-case, source-attributed PartiQL execution subset with a reasoned skip list for unsupported upstream areas.
- **WS5:** Added deterministic 100 MB/1 GB ELB, ALB, and JSONL dataset generation (including gzip), a hyperfine-based four-tool comparison harness, peak-RSS collection, and Markdown formatting. Published the 100 MiB JSONL results and recorded the scan, grouping, LIKE, and top-N gaps that feed WS8.
- **WS6:** Added statement-level syntax locations and hand-rendered multi-line caret diagnostics, with targeted hints for malformed syntax. Planner errors now identify and suggest functions, tables, and fixed-schema columns while preserving PartiQL `MISSING` behavior for dynamic JSONL fields. Runtime type and argument failures retain query context and point to the failing expression.
- **WS7a:** Audited INNER, bare, and RIGHT OUTER JOIN behavior across aliases, NULL keys, unmatched rows, aggregation, and residual predicates. Fixed qualified table scopes in hash and nested-loop joins and kept output columns in SELECT-list order.
- **WS7b:** Added user-defined regex log formats through `--table it:regex=... --format-file definition.toml`. Named captures become columns with optional integer, float, and chrono-formatted datetime types; the normal stdin, gzip, glob, and multi-file readers remain available.
- **WS7c:** Added `clf` and `combined` formats for standard Apache/nginx logs as predefined definitions on the regex-format engine, including typed timestamps, status codes, byte counts, and null handling for `-` numeric placeholders.
- **WS7d:** Completed `time_bucket` with compact `s`/`m`/`h`/`d` intervals and offset-preserving calendar-day buckets, including grouped coverage through both batch and row execution pipelines.
- **WS7e:** Added streaming `--output ndjson`, emitting one JSON object per row without buffering the complete result set.
- **WS8 (observability):** Extended `explain` with the selected batch/row execution pipeline and a specific plan-node reason whenever batch execution falls back.
- **WS8 (top-N):** Added bounded-heap execution for `ORDER BY ... LIMIT` in both batch and row pipelines, with tests that cap retained candidates at `k`. Corrected parallel batch planning so LIMIT never truncates the input before sorting, grouping, filtering, or deduplication.
- **WS8 (ceilings):** Measured the deterministic 1 GiB JSONL corpus: high-cardinality GROUP BY peaked at 1,318.6 MiB RSS, full ORDER BY at 2,140.6 MiB, and DISTINCT at 1,485.4 MiB. The WS5 query set consistently falls back at the dynamic JSONL datasource rather than at an unsupported batch operator.
- **WS8 (memory budget):** Added `--max-memory` with byte and `KiB`/`MiB`/`GiB` values. One query-wide tracker now covers sorting, top-N, grouping, deduplication, set operations, and materialized joins, while JSON array output streams without retaining the full result. Execution aborts with a clear error before combined estimated state crosses the ceiling.
- **WS9:** Published version 0.2.0 to crates.io and released dist 0.32.0 binaries for Apple Silicon/Intel macOS, x86-64 musl Linux, and x86-64 Windows, with shell and PowerShell installers and checksums attached to the `v0.2.0` GitHub Release.

## Completed Tasks

### Phase 0: Code Cleanup (2026-04-04)
- **Step 1:** Fixed case-sensitivity — replaced all `tag()` with `tag_no_case()`, expanded KEYWORDS list, removed lowercasing. Fixed precedence table panic on uppercase AND/OR.
- **Step 2:** Migrated `failure` to `thiserror`/`anyhow` — 13 error types, 23 manual `From` impls replaced. Net -210 lines.
- **Step 3:** Deduplicated `get_value_by_path_expr` into common/types.rs.
- **Step 4:** Fixed `ApproxCountDistinctAggregate::PartialEq` stub.
- **Step 5:** Fixed version mismatch (cli.yml → 0.1.19).
- **Step 6:** Fixed `is_match_group_by_fields` nondeterministic HashSet bug.
- **Step 7:** Fixed `LimitStream` early termination bug.

### Phase 1: Foundation (2026-04-04)
- **Step 8:** Float arithmetic + NULL/MISSING propagation in binary ops.
- **Step 9:** Int/Float coercion in comparisons, NULL returns None.
- **Step 10:** Three-valued logic — Formula::evaluate returns Option<bool>.
- **Step 11:** IS [NOT] NULL/MISSING operators + NULL/MISSING literals.
- **Step 12:** ORDER BY handles NULL/MISSING (last ASC, first DESC).
- **Step 13:** Multi-branch CASE WHEN.
- **Step 14:** parse_logic handles FuncCall/CaseWhen/Column via ExpressionPredicate.

### Phase 2: Expressions (2026-04-04)
- **Step 15:** Post-parse AST desugaring infrastructure (desugar.rs).
- **Step 16:** LIKE/NOT LIKE with % and _ wildcards (regex-based, NULL propagation).
- **Step 17:** BETWEEN/NOT BETWEEN parsed as postfix, desugared to >= AND <=.
- **Step 18:** IN/NOT IN with NULL-aware membership testing.
- **Step 19:** CAST(expr AS type) for Int/Float/Varchar/Boolean conversions.
- **Step 20:** String concatenation (||) as binary operator.
- **Step 21:** COALESCE/NULLIF desugared to CASE WHEN.
- **Step 22:** String functions (UPPER, LOWER, CHAR_LENGTH, SUBSTRING, TRIM) + date_part extended to Hour/Day/Month/Year.

### Phase 3: Clauses & Query Structure (2026-04-04)
- **Step 23:** SELECT VALUE for scalar/tuple/array value constructors.
- **Step 24:** DISTINCT via DistinctStream with HashSet dedup.
- **Step 25:** Path wildcards ([*] and .*) for array/tuple iteration.
- **Step 26:** CROSS JOIN (explicit and comma syntax) with nested-loop stream.
- **Step 27:** LEFT [OUTER] JOIN ... ON with NULL-padded non-matching rows. Refactored AST to use FromClause enum (Tables | Join) instead of Vec<TableReference>.
- **Step 28:** Non-correlated scalar subqueries in WHERE and SELECT. Added Expression::Subquery, recursive parse_query, data_source to ParsingContext.

### Phase 4: Set Operations (2026-04-04)
- **Step 29:** UNION / UNION ALL — top-level Query enum wrapping SelectStatement + SetOp. UnionStream drains left then right. UNION uses Distinct for dedup.
- **Step 30:** INTERSECT / EXCEPT (+ ALL variants) — materializes right query into multiset, filters left. Fixed IN/INTERSECT parser ambiguity with word boundary check.
- **Step 31:** Comprehensive integration tests exercising full pipeline.

### Performance Optimization (2026-04-05)

**Benchmark infrastructure:** Added Criterion microbenchmarks for parser (6 tiers), execution (E2E + operators), datasource (5 formats), and UDFs (6 functions).

**Optimizations applied (Rounds 1–15):**
- Replaced `HashMap` with `hashbrown::HashMap` across codebase (5–10% across all ops)
- Pre-sized `Variables` maps via `with_capacity` in hot paths
- Eliminated redundant `to_lowercase()` calls in GroupBy key comparison
- Converted `DateTime` from `Box<DateTime>` to inline `Value::DateTime(DateTime)` (udf -42%)
- Switched datasource field storage from `BTreeMap` to `Vec<(String,Value)>` → `LinkedHashMap`
- Pre-allocated `FunctionRegistry` HashMap capacity, hoisted registry creation out of bench loops
- Added `into_tuples()` consuming method to avoid cloning record fields at output
- Zero-clone rename-free projection path in MapStream

**Attempted but reverted:**
- Projection pushdown (skipping unused fields in datasource parser): correct in principle but `count(*)` leaks `Named::Star` into the Map projection list, causing `collect_needed_fields` to treat all GROUP BY queries as `SELECT *`. Would require top-down pushdown rewrite to fix correctly.

**Final benchmark results (cumulative):**
| Benchmark | Before | After | Improvement |
|-----------|--------|-------|-------------|
| E1 (scan+limit) | 121 us | 31.9 us | 74% |
| E2 (groupby+count) | 6.79 ms | 2.16 ms | 68% |
| E3 (filter+orderby) | 8.58 us | 2.19 us | 74% |
| map/100K | 75.4 ms | 21.4 ms | 72% |
| filter/100K | 52.8 ms | 14.9 ms | 72% |
| datasource/ELB | 2.89 ms | 933 us | 68% |

## Failed Approaches
- Worktree isolation caused branch confusion when two agents ran in parallel. Avoided worktrees after that.

## Known Limitations
- No correlated subqueries (only non-correlated scalar subqueries supported)
- No window functions
- No PIVOT, Ion literals, bag literals
