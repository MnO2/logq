# Verification

This document says precisely what is proved about logq, what is only tested, and how the two
are connected. The short version:

* The **semantics** that a query depends on — three-valued logic, predicate evaluation with
  errors and short-circuiting, value comparison, LIKE, aggregation, sorting, top-N, the
  prefix-sort keys, bitmaps — are modelled in Lean 4, and their correctness properties are
  **proved** for all inputs.
* The **optimized algorithms** are proved equal to the plain semantics: the bitmap evaluator of
  the batch pipeline, the row filter over flattened conjuncts, constant folding, worker-local
  aggregation merged in task order, the bounded top-N heap, the prefix sort with its
  IEEE-754 bit tricks, and the word-level bitmap kernels.
* The **Rust code** is **not** verified line by line. It is tied to the model by differential
  testing: the model is compiled into a reference interpreter, and on random tables and
  queries the row, batch and parallel pipelines of the logq CLI must all return the model's
  answer, including when the answer is an error.
* Building the model and running the differential test found **twenty-four defects** in logq
  (section 6 & `CHANGELOG.md`). All are fixed, each with a regression test that names the
  theorem it checks where the defect is in modelled semantics.
* Complementary fuzzing and UB checks cover the Rust boundary below the model: `cargo-fuzz`
  differential targets for JSONL scanning (`fuzz/fuzz_targets/json_scan.rs`) and `SELECT *`
  canonical fast-path validation (`fuzz/fuzz_targets/canonical_json.rs`), narrow-scope Miri
  checks (`simd::padded_vec`, `simd::bitmap`, `common::types`, `find_special_swar`, `lz4`),
  and `#[cfg(kani)]` bounded harnesses.

This is the approach known as verification-guided development, used for example by AWS
Cedar: a proved model plus differential testing of the production implementation against it.

Contents:

1. [Reproducing everything](#1-reproducing-everything)
2. [The model](#2-the-model)
3. [What is proved](#3-what-is-proved)
4. [Axioms](#4-axioms)
5. [Differential testing](#5-differential-testing)
6. [Defects found and fixed](#6-defects-found-and-fixed)
7. [Deviations and open findings](#7-deviations-and-open-findings)
8. [What is not proved](#8-what-is-not-proved)
9. [Keeping model and code in sync](#9-keeping-model-and-code-in-sync)

## 1. Reproducing everything

```bash
./scripts/verify.sh
```

This runs `lake build` in [`lean/`](../lean) (checks every proof, runs the axiom audit, builds
the `logq-model` executable) and then `cargo test --all-features` with the differential test
required rather than optional and 400 random tables (`LOGQ_DIFF_SCENARIOS` changes the depth).

Requirements: a Rust toolchain and [elan](https://github.com/leanprover/elan), which fetches
the Lean version pinned in `lean/lean-toolchain` (4.36.0). The Lean project uses core Lean
only — no Mathlib, no network dependencies — has about 20,500 lines across 18 modules, and builds
from scratch in under a minute.

The pieces separately:

```bash
(cd lean && lake build)                                    # proofs + audit + model
LOGQ_REQUIRE_LEAN_MODEL=1 cargo test --test lean_differential -- --nocapture
cargo test --test verified_semantics                       # regression tests of section 6
```

Without the model executable, `lean_differential` passes with a "SKIPPED" notice, so a plain
`cargo test` works without Lean. CI's `verified-model` job builds the model and runs the
differential test with `LOGQ_REQUIRE_LEAN_MODEL=1`.

Parts of logq that Lean does not model have contracts of their own: which column a name means
(`src/logical/binding/`), how a parallel scan goes on and ends
(`src/execution/pipeline/progress.rs`), that a query is planned with its own set of rules
(`src/logical/pushdowns.rs`), and that an error marks what failed (`src/common/position.rs`). They are
tests by name, listed in five suites:

```bash
python3 scripts/architecture_harness.py                      # all suites, about 40 s
python3 scripts/architecture_harness.py --suite progress --repeat 5
```

The run fails if a listed test is missing, ignored, failing or too slow. Section 8 says what
these tests do and do not show.

## 2. The model

| Module | Models | Rust source |
| --- | --- | --- |
| [`Truth`](../lean/Logq/Truth.lean) | `Option<bool>` truth values, AND/OR/NOT | `Formula::evaluate_impl` (`src/execution/types/expression.rs`) |
| [`Formula`](../lean/Logq/Formula.lean) | Predicate trees with abstract leaves; row evaluation with errors; the row filter; constant folding; bitmap evaluation | `Formula::evaluate_impl`, `BoundFormula::evaluate`, `FilterStream`, `Formula::fold_constants`, `evaluate_truth` (`src/execution/batch_predicate.rs`) |
| [`Value`](../lean/Logq/Value.lean) | Int (i64), Float (f64 bits), Bool, String, NULL, MISSING; unified numeric equality; exact comparison; ORDER BY order; arithmetic; O(1) Rust helpers | `Value` (`src/common/types.rs`), `cmp_i64_f64`, `f64_to_exact_i64`, `Relation::compare_ref`, `compare_values` (`src/execution/prefix_sort.rs`), `value_less_than`, `src/functions/arithmetic.rs`, `FunctionDef::call` |
| [`Aggregate`](../lean/Logq/Aggregate.lean) | Accumulators (`COUNT(*)`, `COUNT`, exact integer `i128` / float `SUM`, `AVG`, exact `COUNT`/`SUM`/`AVG(DISTINCT)`, family-partitioned `MIN`/`MAX`, `FIRST`, `LAST`) and their merge | `AccumulatorState`, `SumState`, `DistinctKeySet`, `DistinctNumState`, `ExtremumState`, `merge_accumulator`, `PartialAggregateState` (`src/execution/types/accumulator/`, `src/execution/batch_groupby/`) |
| [`GroupMerge`](../lean/Logq/GroupMerge.lean) | Merging worker-local grouping states in task order, serially or by key partition, fused lazy top-N, partitioned external hash-spill grouping (including recursive skew repartitioning & first-occurrence order restoration), and verified `HAVING` group-key pushdown for total aggregates | `PartialAggregateState::merge`, `finish_merged_with_top_n`, `finish_segment_top_n`, `GroupSpillPartitions`, `SpilledGroupOutputStream`, `MorselAggregateStream`, `push_having_below_groupby` |
| [`Distinct`](../lean/Logq/Distinct.lean) | DISTINCT as grouping without aggregates, merged in task order, partitioned external hash-spill DISTINCT, and DISTINCT over a grouping that returns its keys | `try_build_parallel_distinct` (`src/execution/pipeline/planner.rs`), `BatchDistinctOperator` (`src/execution/batch_distinct.rs`), `GroupedSelect::bind_clauses` (`src/logical/binding/grouping.rs`) |
| [`Join`](../lean/Logq/Join.lean) | INNER/LEFT equi-join + residual, hash table lookup, morsel-parallel probing, pure filter pushdown (and unsound LEFT-right counterexample); left-side bucketed build (`INNER` and `LEFT`) and the swapped join as a permutation (with order and `FIRST` counterexamples); batch semi-join / anti-join (`IN`/`NOT IN (SELECT …)`) with NULL/MISSING counterexample and `EXISTS` `LIMIT 1`; external Grace Hash Join spill with `(left_seq, match_idx)` order & earliest-error restoration; `ColumnScope` scoped column resolution and pipelined 3-table chained hash joins | `HashJoinTable`, `BatchHashJoinOperator`, `GraceHashJoinOperator`, `JoinKeyTagOperator`, `TableReplayStream` (`src/execution/batch_hash_join/`), `src/execution/join_build.rs`, `resolve_column_path` (`src/execution/batch.rs`), `SemiJoinSet` (`src/execution/semi_join.rs`), `push_filters_below_joins` (`src/logical/optimizer.rs`) |
| [`SetOp`](../lean/Logq/SetOp.lean) | UNION ALL, INTERSECT [ALL], EXCEPT [ALL] chunked batch execution, multiset multiplicities, partitioned hash-spill execution, and verified `LIMIT [OFFSET]` pushdown into `UNION ALL` (with unsound `UNION` distinct counterexample) | `BatchUnionOperator`, `RightRowBag`, `RightRowIndex::Spilled`, `BatchSetFilterOperator` (`src/execution/batch_setop.rs`), `push_limit_into_union_all` (`src/logical/optimizer.rs`) |
| [`Like`](../lean/Logq/Like.lean) | SQL LIKE, the regex text and its language | `like_pattern_to_regex`, `with_like_regex` |
| [`Sort`](../lean/Logq/Sort.lean) | Comparators, stable sort, top-N, top-N with `OFFSET`, hash-partitioned top-N, prefix sort, external k-way merge sort, late materialization | `compare_records`, `direct_sort`, `BoundedTopN`, `ColumnTopN` and `MorselTopNStream` (per-worker top-N), `PrefixSortEncoder::sort`, `RowStore::sorted_order` (`columnar_sort.rs`), `SpilledRuns::into_merge` and `Merger` (`sort_spill.rs`) |
| [`IEEE`](../lean/Logq/IEEE.lean) | IEEE-754 bit patterns, `encode_number`, exact conversions, numeric sort slots | `encode_number`, `encode_value` |
| [`ValueIEEE`](../lean/Logq/ValueIEEE.lean) | The interpreter's float keys against the IEEE-754 binary64 decoding and guarded prefix-sort monotonicity | `OrderedFloat<f64>`, `Value` equality/comparison, guarded `(H2)` `PrefixSortEncoder` |
| [`Bitmap`](../lean/Logq/Bitmap.lean) | Bitmaps, selection vectors, byte and i64/f64 kernels | `src/simd/bitmap.rs`, `src/simd/selection.rs`, `src/simd/kernels.rs` |
| [`Kernel`](../lean/Logq/Kernel.lean) | Column evaluation of projections: the error frontier, conditions over bitmaps, `CASE` on selection masks, checked `Int64` arithmetic, `DictUtf8` dictionary pushdown, columnar `CAST`, and order-independent disjoint branch merging | `BoundExpression::evaluate_column`, `Frontier`, `truth`, `arithmetic`, `map_string_unary`, `cast_column`, `merge_branches` (`src/execution/batch_kernels/`), the kernel pass of `BatchExpressionOperator` |
| [`Split`](../lean/Logq/Split.lean) | Newline-aligned parallel file range partitioning (`alignedRange`, `nextLineStart`, exact byte concatenation and line-boundary preservation) | `aligned_range`, `FileRangeReader` (`src/execution/pipeline/source.rs`) |
| [`Query`](../lean/Logq/Query.lean) | Single-table reference interpreter (sequential and chunked parallel `runQueryChunked`), including `HAVING` + hidden aggregates (with rewrite soundness and pushdown counterexamples), `SELECT *`, `OFFSET`, no-aggregate `GROUP BY`, `COUNT`/`SUM`/`AVG(DISTINCT)`, and nested JSON projection pruning equivalence | the planner, `binding/grouping.rs`, `field_analysis.rs`, `json_reader.rs`, and single-table operators |
| [`MultiQuery`](../lean/Logq/MultiQuery.lean) | Multi-table reference interpreter (2-table and 3-table chained `INNER`/`LEFT`/`RIGHT` joins, set operations, `WITH` CTEs, `[NOT] IN (SELECT …)`, `[NOT] EXISTS (SELECT …)`, sequential and chunked `runMultiQueryChunked`) | `BatchHashJoinOperator`, `HashJoinStream`, `BatchUnionOperator`, `BatchSetFilterOperator`, `SemiJoinSet`, `Node::Alias` |

Floats are modelled by their IEEE-754 binary64 (`UInt64`) bit patterns. Everything that decides a result through an
*order* — comparisons, unified numeric equality, sorting, grouping, MIN/MAX — is defined in pure Lean on those bits and
is therefore provable; `cmpNumKey_f64NumKey` and `eqv_int_float_iff` prove the interpreter's numeric order and equality
equal to exact real-value comparison and `OrderedFloat<f64>::cmp` of the `IEEE` module. Mixed/float `SUM`, `AVG`, and
`AVG(DISTINCT)` accumulate in an exact order-independent signed fixed-point superaccumulator (`ExactSum`, proved
associative and commutative by `exactSumOps_lawful` and `exactSumOps_comm`), matching Rust's `ExactFloatSum`. Scalar
float *arithmetic* (`+ - * /` on f64) uses Lean's native IEEE-754 operations, which are the same correctly rounded
operations Rust uses; the theorems never depend on the values of scalar float arithmetic.

## 3. What is proved

Statements are summarised; the exact forms are in the files named, and
[`Audit.lean`](../lean/Logq/Audit.lean) lists the 374 headline theorems.

### Three-valued logic and predicates

* Kleene logic as the Rust `match` arms compute it is a De Morgan algebra: AND and OR are
  commutative, associative and distribute; NOT is an involution; absorption holds
  (`Truth.lean`). `passes_and3`: a conjunction is TRUE exactly when both sides are, so
  conjuncts may be split into successive filters.
* `Form.filterConj_flattenAnd`: the row filter — the AND tree flattened into conjuncts,
  evaluated left to right, stopping at FALSE, continuing past UNKNOWN — returns exactly what
  evaluating the whole predicate returns, **including which error**, for every predicate.
* `Form.evalB_spec`: the bitmap evaluator of the batch pipeline computes, for every row of a
  batch, the TRUE/UNKNOWN encoding of the row evaluator's result, and fails exactly when the
  row evaluator fails on some selected row. The masks with which it evaluates the right
  operands of AND and OR select exactly the rows on which the row evaluator evaluates them, so
  no error is invented and none is lost. `evalB_yes`: the rows kept by WHERE are the rows the
  row evaluator accepts.
* Constant folding (`Form.eval_fold`, `fold_invariant`, `eval_fold_ok`, `eval_fold_of_ok`):
  left-to-right 3VL folding (`FALSE AND right` → `FALSE`, `TRUE OR right` → `TRUE`, keeping
  `left AND FALSE` and `left OR TRUE` unfolded so errors in `left` are preserved) evaluates
  identically to the original predicate on every row, including errors. `Form.foldOld_hides_error`
  records the counterexample to the previous folding that dropped errors in `left AND FALSE` /
  `left OR TRUE`.
* `evalCond_eq_eval`, `whereTruth_of_ok`: the reference interpreter's WHERE is literally
  folding followed by this row evaluator, so the theorems above apply to it.
* `Form.eval_and_swap_of_errorFree`, `Form.eval_and_split_of_errorFree`,
  `Form.eval_and_short_circuit_of_false`, `Form.eval_and_split_of_twoValued`: when both
  conjuncts satisfy `Form.ErrorFree` (no leaf can fail), `p AND q` and `q AND p` evaluate
  identically on every row and `passes (eval (and p q))` splits cleanly into
  `passes (eval p) ∧ passes (eval q)`. Even when a later conjunct `q` may fail, a leading
  error-free two-valued prefix `p` short-circuits on `FALSE` and splits cleanly, justifying
  pure-prefix semi-filter pushdown below joins.
* `Form.filterConj_prefilter_prefix`, `Form.filterConj_prefilter_all`: `RegexPrefilter`'s partial
  Kleene prefix pushdown (`covers_all = false`) drops only strictly `FALSE` rows while retaining
  `TRUE` and `UNKNOWN`, preserving exact filter results and downstream errors (including
  `UNKNOWN AND error`); when `covers_all = true`, `filterConj` equals `.ok (prefilterKeep true)`.

### Values and comparison

* `compareRel_eq_sortCmp`, `eqv_iff_sortCmp_eq`: on numbers, `=`, `!=`, `<`, `<=`, `>`, `>=`
  agree with the ORDER BY order `compare_values`, unifying `Int64` and `Float64` by exact
  mathematical value (`1 = 1.0`, `0 = 0.0 = -0.0`, `9007199254740993 > 9007199254740992.0`,
  `i64::MAX < 2^63`). `compareRel_lt_trans`: comparisons are transitive across any mix of
  integers and floats. `compareOld_not_transitive`: rounding the integer to float first is not.
* `cmpI64F64_eq`, `f64ToExactI64_iff`, `f64TruncToCheckedI64_inI64`: the O(1) Rust helpers
  comparing `i64` against `f64`, converting exact integral `f64` keys to `i64` (used by
  canonical key encoding and hash join indices), and truncating `f64` for `CAST(... AS INT)`
  match the exact real-number specification on all 64-bit inputs.
* `compareRel_absent`: NULL or MISSING makes every comparison UNKNOWN before any type check;
  `compareRel_eq_ok`: equality never fails; `compareRel_int_numeric_ok`: comparing an `Int64`
  value (such as a `COUNT(*)`/`COUNT` result, `finalize_count_isInt`) against any numeric
  constant never fails for any ordering relation (`=`, `!=`, `<`, `<=`, `>`, `>=`).
* Arithmetic: MISSING takes precedence over NULL (`arith_missing`); checked Int64 arithmetic is
  exact or an overflow error (`arith_int_add`); integer division by zero is NULL
  (`arith_div_zero`); `i64::MIN / -1` is the only overflowing division (`arith_div_overflow`).
  Modulo (`%`) returns NULL for integer division by zero (`arith_mod_zero`), `0` for
  `i64::MIN % -1` (`arith_mod_min_neg1`), and never overflows `Int64` (`inI64_tmod`,
  `arith_mod_no_overflow`), with bit-exact pure-Lean IEEE-754 remainder (`f64Rem`/`f64FromMag`)
  for `Float64`.

### IEEE-754 sort keys and conversions

For a generic binary format with `E` exponent and `M` fraction bits (instantiated at f32 and
f64):

* `compare_encodeKey`, `compare_encodeNumber64`: comparing `encode_number` keys as unsigned
  integers is exactly `OrderedFloat::cmp` (NaNs equal and greatest, `-0.0 = 0.0`, infinities
  at the ends, finite values by value). `orderedCmp_eq_specCmp` checks this order against a
  literal transcription of ordered-float 5.3.0's `cmp`. `realValue_pack` relates the decoded
  values to the textbook IEEE formula for normal and subnormal numbers.
* `cmpNumKey_f64NumKey`, `eqv_float_iff`, `eqv_int_float_iff`, `f64InI64Range_iff_specCmp`:
  the reference interpreter's numeric keys order floats exactly as `OrderedFloat<f64>`, unify
  equal `Int64`/`Float64` values without rounding `i64` through `f64`, and prove exact range
  classification for `f64` against `i64::MIN..=i64::MAX`.
* `prefixKey64_monotone`, `prefixKey64_exact_interior`: encoding `Int64` as `(i as f64)` in an
  8-byte big-endian IEEE-754 sort slot is monotone over all `Int64`/`Float64` pairs and
  injective on the interior `|x| < 2^53` (raw key `0x3CBF_FFFF_FFFF_FFFF < raw < 0xC340_0000_0000_0000`,
  guarded `(H2)` in `PrefixSortEncoder`). Equal prefix slots outside that interior fall back to
  exact `compare_records`, preserving exact ordering for integers with `|i| >= 2^53` without
  widening sort slots.
* `compare_prefixKey`, `lexCmp_numericSlot`: comparing whole numeric sort slots bytewise matches
  the numeric order on exact slots.
* `clinger_pow10_exact_mantissa`, `skipNumber_int_18_lt_i64_max`,
  `skipNumber_float_300_lt_f64_max`: every power `10^k` for `k ≤ 22` has odd significand
  `5^k < 2^53 < 5^23` (exact in binary64 for Clinger's `finish_float` fast path), every
  `≤ 18`-digit integer fits in `i64`, and every exponent-free float with `≤ 300` integer digits
  is strictly below `f64::MAX` (`Scanner::skip_number`).

### Newline-aligned file splitting (`Split.lean`)

* `Split.alignedSlice_eq_nextLineStart`, `Split.alignedRange_partition_concat`,
  `Split.alignedRange_nonempty_boundaries`: `FileRangeReader::aligned_range` maps any cell
  `[s, e)` to the canonical line-bounded slice `[nextLineStart s, nextLineStart e)`; concatenating
  slices over arbitrary monotone cutpoints from `0` to `bs.length` recovers `bs` verbatim with
  zero dropped or duplicated bytes, and every non-empty range starts and ends on a line boundary.

### Sorting and top-N

* Lawfulness of comparators is preserved by DESC, lexicographic composition and the ordinal
  tie-break (`Lawful.desc`, `Lawful.lex`, `Lawful.ranked`, `compareRecords_lawful`).
* `stableSort_eq_map_ranked`, `map_fst_eq_stableSort`: sorting by (key, input position) as a
  strict total order is the stable sort.
* `topN_eq_take`: the bounded top-N heap returns `(stable sort).take k` for every `k`,
  including 0; `topNLazy_eq_take`: the same with lazy materialisation of rejected rows
  (`try_push_lazy`), which decides acceptance without ordinals exactly as `try_push` does
  (`topNAcceptsLazy_eq`); `topN_offset_eq` and `topN_offset_zero`: `(topN (m + k)).drop m`
  equals `((stable sort).drop m).take k` for every offset `m` and limit `k`. The batch heap
  `ColumnTopN` admits a row exactly when `topNAccepts` does — its keys against the worst
  held row's, its position on a full tie — and keeps rows as `(values, position)`.
* `topN_worker_heaps`: one heap per scan worker over *any* share of the input (the morsels it
  happens to claim, not a contiguous range), comparing `(keys, position)`, and a merge of the
  workers' candidates by `(keys, position)` return `topN` of the whole input, ties included.
  `MorselTopNStream` positions a row by `(morsel, row in morsel)`, which orders rows as their
  input indices do. With two contiguous shares this is `topN_merge`, the statement that the
  top `k` of `xs ++ ys` is the top `k` of `topN k xs ++ topN k ys`.
* `prefixSort_eq_stableSort`, `strategies_agree`: for any threshold, the prefix sort — phase 2
  comparing encoded slots, falling back to `compare_records` for the incomplete string,
  timestamp, host and request tags — returns the stable sort, given sound slot encodings
  (`PrefixKey.Sound`; proved for numbers by `lexCmp_numericSlot`, and preserved by DESC byte
  inversion, `PrefixKey.Sound.desc`, `bytesCmp_complement`).
* `map_fst_eq_stableSort` is also what the batch pipeline's full sort rests on: `RowStore`
  sorts `(key words, row position)` entries with an unstable parallel sort, and any sorted
  permutation of the position-tagged rows is the stable sort. Its key words follow the same
  two hypotheses as the prefix sort — monotone, and compared through the columns wherever
  equal words do not prove equal values.
* `kWayMerge_eq_stableSort`: the external merge sort. Cutting the input into consecutive
  chunks, sorting each stably, and merging the runs — least head first, lowest run index on
  ties — is the stable sort of the whole input (`kWayMerge_eq_stableSort_of_sorted` for any
  sorted runs). `kWayMerge_multiPass` and `kWayMerge_passes`: merging consecutive groups of
  runs first, in any number of passes with any group sizes, gives the same result.
  `externalSort_eq_stableSort`: the same with any correct, possibly unstable, run sorter over
  `(row, sequence)` entries. `topNSpillToRuns_eq_take` and `topNSpillToRuns_passes`: flushing a
  bounded `ColumnTopN` heap mid-stream into `SpilledRuns` when `--max-memory` fills, continuing
  run spilling for the remaining batches, k-way merging in one or more passes, and taking `k`
  rows equals `(stableSort).take k` on the whole input. `kWayMerge_heap_unique`: the
  `(head row, run index)` minimum is unique, so the binary heap of `Merger` pops the row the
  list model selects.
* `lateFilter`, `lateSort`, `lateTopN`, `lateFilterSort`, `lateFilterTopN`: late materialization
  of `SELECT *`. If the batch predicate and comparator decide on a scanned row (the columns
  the WHERE and ORDER BY read, plus the line) as the row pipeline's decide on the record
  decoded from it, then filtering, sorting or taking the top `k` scanned rows and decoding the
  result gives exactly the rows — and the order, ties included — of decoding every line first.
* `runQuery_orderInput`: ORDER BY keys outside the SELECT list. A scan without DISTINCT whose
  ORDER BY names input columns that the SELECT list does not output under that name projects
  them as hidden columns after the SELECT list, sorts by them and drops them
  (`Projection::read` and `src/logical/parser/post_select.rs`; the model reads a key selected as a bare column from its output
  slot, as Rust does). This is SQL's ORDER BY — the passing rows sorted stably by keys read from
  the output column of that name or else from the input row — with the scan's error when a row
  fails. The proof rests on core's `List.map_mergeSort`: a stable merge sort commutes with a map
  that the sort keys factor through.

### LIKE

* `likeMatch_iff`: the O(|s|·|p|) matcher is sound and complete for SQL LIKE as defined by
  SQL:2016 §8.5 (`%` any sequence of characters, `_` exactly one).
* `readRegex_likePatternToRegex`: the regex text `like_pattern_to_regex` emits — modelled
  character by character — reads back as the dot-matches-newline flag and exactly the
  tokenised pattern: every metacharacter is escaped. `regex_dotAll_iff`: with `(?s)` the regex
  matches exactly LIKE. `regex_default_counterexample`: without it, `'a\nb' LIKE '%'` was false
  (section 6).
* Pattern algebra: `%` matches everything; literal, prefix, suffix and infix patterns mean
  equality, `starts with`, `ends with` and `contains`; `_`·k matches exactly length k; `%%` is
  `%`.

### Bitmaps and kernels

Under the tail-bit invariant `WF n` (bits at positions ≥ n are 0, `(n + 63) / 64` words):
`all_set`, `all_unset`, `set`, `unset`, `and`, `and_inplace`, `or`, `not`, `count_ones`,
`any`, `pack_from_bytes`, `unpack_to_bytes` and the selection-vector queries denote the
expected Boolean-list operations and preserve `WF`; the i64/f64 filter kernels produce
well-formed bitmaps of the predicate; `sumI64Selected_no_overflow`: the i128 accumulator of
`sum_i64_selected` cannot overflow for up to 2^63 rows. `not_oversized` states exactly what
`not` does when the word count does not match the length (callers always pass matching
lengths).

### Column kernels of projections

A computed projection is specified row by row: for each active row in order the SELECT-list
expressions are evaluated left to right, each depth first, and the first evaluation that fails
ends the batch after the rows before it. The kernels evaluate one expression — one
subexpression — over the whole batch at a time, each over the rows before the first failure
found so far (the frontier).

* `frontier_eq_rowMajor` (with `advance_advance` for two evaluations and `firstFail_spec` for
  the scan): for any list of evaluations, this ends at the first row on which any of them
  fails, with the error of the first of them that fails on that row — exactly where row-by-row
  evaluation stops. A row an evaluation is not reached on counts as not failing it.
* `truthColumn_spec`: a condition evaluated by the bitmap evaluator when no row fails
  (`evalB_spec`) and row by row up to the first failing row otherwise moves the frontier to the
  first row on which the row evaluator fails and marks exactly the TRUE rows before it.
* `caseColumn_spec`: `CASE` with each condition evaluated on the rows no earlier branch took and
  each value on the rows its condition is TRUE for gives every row the row evaluator's value,
  and fails on the row and with the error — of a condition it reaches or of the value it takes
  — that the row evaluator fails with. A branch never fails on a row that does not take it.
* `arithColumn_spec` (through `arith_cell`): the `Int64` kernel — wrapped results for every
  row, a flag that some row overflowed, then a scan of the active rows present in both operands
  — is `Value.arith` on every row: MISSING before NULL, NULL for division by zero, the exact
  result otherwise, and `NumericOverflow` on the first active row whose result leaves `i64`.
  Stale data in NULL, MISSING or inactive rows raises nothing, and skipping the scan when the
  flag is clear loses nothing.

* `dictMap_eq_utf8Map`: mapping a pure string function once per dictionary entry of a
  `DictUtf8` column yields the exact same cell values as row-wise string mapping on every row,
  preserving `NULL` and `MISSING` identically (`lower`, `upper`, `trim`, `ltrim`, `rtrim`,
  `substring`, `char_length`).
* `castColumn_spec`: columnar `CAST` skipping `NULL`/`MISSING` cells during the error scan
  finds the exact first failing active row and writes `castFn (col i)` on every active row
  before the frontier. `CAST(… AS TIMESTAMP)` over string columns scans the same way, but
  through timestamps, which the model has no values for; it is tested against the bound row
  evaluator instead (`timestamp_text_kernels_match_rows_on_plain_and_dictionary_strings`), as
  are the `date_part` and `time_bucket` kernels over timestamp text.
* `mergeBranches_spec`, `mergePieces_disjoint_perm`: merging pairwise-disjoint `CASE` branch
  pieces into one output column produces the active branch's value on every row regardless of
  the order in which disjoint branches are scattered.

### Aggregation

* `countDistinct_eq_count_of_dedup`: `COUNT(DISTINCT x)` over a group's values counts the present
  keys among the first occurrences of all its keys, NULL and MISSING included — the plan of
  `rewrite_count_distinct`, `GROUP BY keys, x` with no aggregate followed by `COUNT(x)`. A group
  whose values are all absent counts 0; deduplicating only the present values first would drop
  it. The order of the groups (a group's first `(keys, x)` row is its first row) is tested by
  `count_distinct_keeps_all_absent_groups_and_first_occurrence_order` and the differential test.
* `countDistinct_eq_sum_partition_counts`: dealing the distinct `(keys, x)` to partitions in any
  way, counting each partition's present `x` and adding the counts gives `COUNT(DISTINCT x)` —
  how the parallel grouping counts without emitting its pairs
  (`PartialAggregateState::finish_distinct_counts`). That each outer group is emitted at its
  first owner, in first-occurrence order and with the first row's key values, rests on the
  partitioned merge keeping a pair's first occurrence as its owner (`GroupMerge`); it is tested
  against the two groupings on every encoded key kind
  (`test_distinct_counts_equal_counting_the_merged_pairs_again`), on a compressed table
  (`count_distinct_adds_partition_counts_across_chunks`) and on every layout and thread count
  (`grouped_count_distinct_counts_in_the_parallel_merge_at_every_thread_count`).
* `Sort.stableSort_get_eq_ranked`: the element at rank `k` of any permutation of the indexed
  input sorted by `compare_ranked` is the stable sort's element at `k`, so `PERCENTILE_DISC`
  selects its rank under (value, input position) in linear time and returns what sorting
  returned. That `select_nth_unstable_by` places that element at `k` is the standard library's
  contract, tested against the sort by `percentile_selection_returns_the_stable_sort_element`.
* `foldAcc_append`, `Acc.foldAcc_sum_intOnly_append`, `Acc.foldAcc_countDistinct_append`,
  `Acc.foldAcc_sumDistinct_append`, `Acc.foldAcc_avgDistinct_append`: for all eleven modelled
  aggregates — COUNT(*), COUNT, exact integer-only `i128` SUM (strictly associative across every
  partition layout, including `[i64::MAX, 1, -1] = i64::MAX` and final overflow on `[i64::MAX, 1]`),
  SUM/AVG (over an associative addition with a zero), exact `COUNT(DISTINCT)`, `SUM(DISTINCT)`
  and `AVG(DISTINCT)` (deduplicating via canonical `gkey` / `insertDistinctKey_mergeDistinctKeys`
  and `insertDistinctVal_mergeDistinctVals` so worker-local sets merge identically regardless of
  partitioning), family-partitioned MIN/MAX, FIRST, and LAST — accumulating `xs ++ ys` equals
  merging the state of `xs` with the state of `ys`, and fails with the same error.
* `ExtremumState.wf_step`, `wf_merge`, `merge_step`, `finalize_fold_eq_seq`: storing the first
  observed `ValueFamily` alongside one extremum slot per comparable family (`lessThan_min_assoc`,
  `lessThan_max_assoc`) makes parallel `MIN`/`MAX` exact on arbitrarily heterogeneous streams,
  contrasting naive 1-slot merging (`minMerge_not_sequential`).
* `groupAcc_append`, `groupAcc_chunks`, `groupAcc_chunks_cons`: the same for whole grouping
  states across all eight aggregates. For any split of the input into consecutive chunks,
  merging the workers' states in task order gives the sequential grouping: the same groups,
  representative key values, accumulators, order of first occurrence and error.
* `groupAcc_chunks_partitioned`: the same for the partitioned merge that the consumer uses for
  many groups (`partMerge_eq`, `restore_partMerge`), plus `topN_partitioned_groupAcc` and
  `topN_mergePartition_groupAcc` (via `Sort.topN_partition_prune`), proving that fusing lazy
  bounded top-N directly into partitioned GROUP BY finalization returns the exact sequential
  `GROUP BY … ORDER BY … LIMIT k` result including duplicate-key tie-break order.
* `spillGroupBy_eq_groupAcc` (with `sortBySeq_eq_of_perm_strict`,
  `Group.firstSeqIn_strict_of_groupAcc`, `Group.partMerge_repartition`): external hash-partitioned
  `GROUP BY` spill — partitioning partial states into `P` hash buckets (and recursively
  repartitioning skewed buckets under a fresh seed), merging each bucket in sequence order,
  and k-way merging finalized buckets by `first_seq` — equals sequential `groupAcc` with exact
  accumulators and exact first-occurrence group order (`GroupSpillPartitions`,
  `SpilledGroupOutputStream`).
* NULL/MISSING policies: COUNT(*) counts rows (`foldAcc_countStar`); COUNT counts arguments that
  are neither NULL nor MISSING (`foldAcc_count`); SUM of only NULL/MISSING stays empty, i.e.
  NULL (`foldAcc_sum_absent`); MIN, MAX, SUM, AVG ignore NULL and MISSING (`step_absent`),
  while FIRST and LAST skip only MISSING and retain NULL.
* `dedup_eq_groupAcc`, `dedup_chunks`: DISTINCT (`dedup`, the first occurrence of every
  distinct row) is the representatives of grouping by the whole row with no aggregates, so
  merging the chunk groupings of any split in task order is DISTINCT of the whole input, with
  the same rows in the same order. `spillDistinct_eq_dedup` (via `dedupAfterKeys_filter_comm`):
  external hash-partitioned `DISTINCT` spill — partitioning already-emitted seen keys and
  remaining rows by hash, deduplicating each partition independently, and k-way merging
  survivors by sequence number — returns exact sequential `dedup` (`BatchDistinctOperator`).
  `dedup_groups_of_returned_keys`: DISTINCT does nothing to the rows of a grouping, filtered by
  HAVING or not, when each row holds its group's keys. The planner drops such a DISTINCT
  (`GroupedSelect::bind_clauses`), so that ORDER BY can use every key and aggregate of a group.
* `gkey_eq_iff` & `Value.gkey_coerceMissingToNull`: two values fall into the same group/set-op
  equivalence class exactly when canonical PartiQL §11.1.1 equality (`eqv` / `gkey`) says they
  are equal (`NULL` and `MISSING` unify to `GKey.null`, `GROUP BY` coerces `MISSING` group keys
  to `NULL` before grouping, `OrderedFloat<f64>` for floats, and `Int64(n) == Float64(x)` iff
  `x` is exact integral equal to `n`, with `Int64(0) == Float64(0.0) == Float64(-0.0)`).
* `groupAcc_filter_keyPred` (with `Acc.step_total`, `Group.stepAll_total`, `Group.insertRow_total`,
  `Group.insertRow_filter_keyPred_false`, `Group.insertRow_filter_keyPred_true`,
  `finalize_count_isInt`, `compareRel_int_numeric_ok`): when grouping
  has explicit non-empty keys and every aggregate is total (`COUNT(*)`, `COUNT`, `MIN`, `MAX`,
  `FIRST`, `LAST`, `COUNT(DISTINCT)`), filtering groups after `GROUP BY` by a group-key predicate
  that factors through `GKey` (i.e. does not distinguish `MISSING` from `NULL`) — including alongside
  `COUNT(*)`/`COUNT(expr)` comparisons against numeric constants such as
  `HAVING k = 'prod' AND count(*) > 10` — returns the exact same groups, representatives,
  accumulators, and first-occurrence order as filtering input rows before `GROUP BY`
  (`push_having_below_groupby`).
* `evalCond_isNull_absent`, `having_hiddenAgg_rewrite`, `having_pushdown_ungrouped_unsound`,
  `having_pushdown_sum_error_unsound`, `having_pushdown_isMissing_unsound`:
  PartiQL §8 `IS [NOT] NULL` treats `NULL` and `MISSING` identically (`evalCond_isNull_absent`);
  evaluating `HAVING` over visible + hidden aggregates and stripping trailing hidden columns
  (`GroupedSelect::compute`, `src/logical/binding/grouping.rs`) matches direct `(visible, hidden)` evaluation with exact first-group
  error precedence; counterexamples prove `HAVING` pushdown is unsound for ungrouped aggregates
  (`keys = []`), for fallible aggregates (`SUM`), and for predicates distinguishing `MISSING`
  from `NULL` (`HAVING k IS MISSING`, since `GROUP BY` coerces `MISSING` keys to `NULL` first).

### Joins and set operations

* `Join.lookupTable_buildTable`, `Join.probeRow_eq_joinRowSpec`, `Join.hashJoin_eq_joinSpec`:
  probing the hash index built over the right input preserves exact build-side match order
  and matches the nested-loop specification for both `INNER` and `LEFT` equi-joins with
  optional residual predicates.
* `Join.hashJoin_chunks`: splitting the probe input into arbitrary morsels, probing each
  morsel independently against the shared read-only hash table, and concatenating outputs in
  morsel order equals sequential hash join (`MorselStreamingStream` + `WorkerOp::HashJoinProbe`).
* `Join.probeRow_absent_inner`, `Join.probeRow_absent_left`, `Join.hashJoin_inner_empty_right`:
  NULL/MISSING join keys never match (`INNER` drops, `LEFT` emits right-padded row); an
  empty right input short-circuits `INNER` join to empty.
* `Join.join_push_left_filter_pure`, `Join.join_push_left_filter_left_pure`,
  `Join.join_push_right_filter_pure`, `Join.join_push_right_filter_left_unsound`,
  `Join.join_push_left_semifilter_fallible`, and `Join.join_push_right_semifilter_fallible`:
  pushing a pure left-only predicate below `INNER` or `LEFT` join, or a pure right-only
  predicate below `INNER` join, yields the exact same row sequence (`push_filters_below_joins`),
  whereas pushing a right-only predicate below `LEFT` join is proved unsound by counterexample.
  Even when later `WHERE` conjuncts or the join residual may fail, pushing a leading error-free
  two-valued prefix conjunct as a semi-filter below the join preserves exact output rows and
  first-error semantics (`join_push_left_semifilter_fallible`,
  `join_push_right_semifilter_fallible`).
* `Join.joinSpec_no_keys`, `Join.cross_push_filters`, and `Join.cross_push_semifilters`: a `WHERE`
  above a cross join is an inner join without keys whose residual is that condition, with the same
  rows in the same order and the same first error. So `CrossJoinStream` can test a pair of rows
  without merging it, and error-free conditions on one table, or semi-filters in front of a
  condition that can fail, can filter that table below the cross join. That a pair reads like the
  merged row (`EvalEnv::of_pair`) is not modelled; `a_pair_of_rows_reads_like_the_merged_row`
  compares the two on random rows.
* `Join.joinSpec_cross_assoc`: `a, b JOIN c ON p` is `a, (b JOIN c ON p)`, and for an inner or a left
  join that is what joining `c` to the pairs of `a` and `b` returns: the same rows in the same order,
  and the same first error, if `a` has a row. So `from::join_tables` joins from left to right there.
  `Join.rightJoin_cross_assoc_unsound` and `Join.fullJoin_cross_assoc_unsound` are counterexamples for
  the other two joins, which are planned by themselves and then joined to `a`. How the parser groups
  the tables is not modelled; `join_binds_tighter_than_comma`, `a_comma_joins_what_the_joins_after_it_return`
  and the DuckDB fuzzer test it.
* `Join.bucketJoin_eq_joinSpec`: the join built on its **left** input — build the table on
  `left`, tag each row of `right` with the bucket of that table its key falls in and drop the
  rows without one (`tagRow`), collect the tagged rows per bucket in arrival order
  (`bucketTable`), then walk `left` in order and emit each row's bucket through the same
  probe — returns exactly what the nested-loop join returns: the same rows in the same order
  and the same first error, for `INNER` and `LEFT` joins and every residual predicate,
  including one that fails. The side the table is built on is therefore not observable
  (`HashJoinTable::build_bucketed`, `JoinKeyTagOperator`, `TableReplayStream`, planned by
  `src/execution/join_build.rs`; logq uses it for both `INNER` and `LEFT` joins, including
  desugared `RIGHT` joins). Its lemmas:
  `Join.lookupTable_bucketTable` (a bucket holds the tagged rows of its key, in arrival order)
  and `Join.lookupTable_bucketTable_tagRows` (for a key some left row has, that is the bucket
  a table built on all of `right` holds).
* `Join.bucketJoin_chunks`: with both tables built, emitting that join for consecutive ranges
  of left rows and concatenating in range order equals emitting it whole, with the same first
  error (`BucketJoinSource`, whose morsels are such ranges, under `MorselStreamingStream` and
  `MorselAggregateStream`).
* `Join.tagRows_chunks`: tagging each morsel of the right input against the shared left table
  and concatenating in morsel order equals tagging the whole input, so the buckets are in the
  right input's order at every thread count (`WorkerOp::JoinKeyTag` under
  `MorselStreamingStream`). `Join.tagRows_length_le`: the buckets hold at most the rows of
  the right input, each once, however many left rows share its key — the bound behind the
  memory the left-side build retains.
* `Join.joinSpec_swap_perm` (with `Join.keysMatch_comm`, `Join.joinSpec_inner_pure`,
  `Join.flatMap_filter_swap_perm`): *swapping* the inputs of an inner join whose residual
  cannot fail returns the same rows only as a multiset, a permutation of the original's;
  `Join.joinSpec_swap_count` is what an order-blind consumer (`COUNT(*)`) keeps.
  `Join.swap_changes_order` and `Join.swap_changes_first` are the counterexamples: the swapped
  join's rows come in another order, and `FIRST` over them is another value. This is why logq
  restores the left input's order by bucketing instead of swapping the inputs under consumers
  believed not to read it: `tests/join_build_side.rs` shows the order in a join's rows,
  `FIRST`/`LAST`, a float `SUM`/`AVG`, `MIN`/`MAX` among numerically equal values, the order
  and number spelling of groups and distinct rows, and the ties of a stable sort.
* `Join.semiJoin_eq_inSubquery`, `Join.antiJoin_eq_notInSubquery`,
  `Join.antiJoin_naive_null_counterexample`, `Join.exists_eq_limit_one`: probing a
  pre-materialized `SemiJoinSet` (`src/execution/semi_join.rs`) that tracks `isEmpty` and
  `hasAbsent` reproduces exact SQL three-valued `IN (SELECT …)` and `NOT IN (SELECT …)`
  semantics (including empty subqueries, `NULL`/`MISSING`, and unified `Int64`/`Float64`
  equality), whereas omitting `hasAbsent` wrongly accepts `1 NOT IN (2, NULL)`; and
  `EXISTS (SELECT …)` is equivalent to checking whether `LIMIT 1` emits a row.
* `Join.graceHashJoin_eq_joinSpec` (with `Join.lexPairCmp_lawful`,
  `Join.sortByLexPair_eq_of_perm_strict`): external Grace Hash Join spill (`GraceHashJoinOperator`)
  — partitioning both inputs into `P` hash buckets (with a dedicated absent-key lane for
  `NULL`/`MISSING` left keys on `LEFT JOIN`), probing each bucket pair with `HashJoinTable`
  (recursively repartitioning skewed buckets under a fresh seed), and k-way merging emitted
  rows by `(left_seq, match_idx)` — produces the exact nested-loop join rows, exact left-input
  match order, and globally earliest failing `left_seq` residual error across all partitions.
* `Join.scopedJoin_preserves_left_alias`, `Join.scopedJoin_bare_right_shadows`,
  `Join.scopedJoin_qualifiedOnly_never_shadows_bare`, `Join.scopedRightJoin_bare_eq`,
  `Join.scopedRightJoin_qualified_eq`, `Join.gatherBarePreferLeft_eq_merge`,
  `Join.gatherBareLeftJoin_eq_merge`, `Join.gatherBareFullUnmatchedLeft_eq_merge`,
  `Join.fullHashJoin_eq_fullJoinSpec`, `Join.join_push_left_filter_full_unsound`,
  `Join.join_push_right_filter_full_unsound`: appending right-side
  columns with distinct aliases (or `bareOnly` outer-join padding) never shadows an earlier
  table's qualified alias (`a.col`), bare right-side columns shadow earlier bare columns
  (`rposition`), and `qualifiedOnly` columns never shadow earlier bare columns (`ColumnScope` /
  `resolve_column_path`). For unmatched `LEFT`/`FULL` join rows, bare columns preserve non-`MISSING`
  left values rather than letting right-side `NULL` padding overwrite them
  (`gatherBareLeftJoin_eq_merge` / `Record::merge_unmatched` / `gather_bare_with_fallback`), and
  for unmatched `FULL OUTER JOIN` right rows, bare columns preserve non-`MISSING` right values
  with row-0 left `NULL` fallback (`gatherBareFullUnmatchedLeft_eq_merge` / `gather_bare_unmatched_left`).
  Hash `FULL OUTER JOIN` equals the nested-loop specification including absent keys and errors
  (`fullHashJoin_eq_fullJoinSpec`), while counterexamples prove pushing either a left-only or
  right-only `WHERE` filter below `FULL OUTER JOIN` is unsound (`join_push_left_filter_full_unsound`,
  `join_push_right_filter_full_unsound`).
  For swapped `RIGHT JOIN` (`a RIGHT JOIN b` executed as `b LEFT JOIN a`),
  bare columns resolve with original-right-wins precedence (`gather_bare_prefer_left`) while
  qualified `a.*`/`b.*` keep exact matched-or-`MISSING` scope semantics.
* `Join.chainedHashJoin_eq_chainedJoinSpec`, `Join.chainedHashJoin_chunks`,
  `Join.chainedJoin_eq_materialized_of_ok`: pipelined 3-table left-deep chained hash joins
  `((A ⋈₁ B) ⋈₂ C)` match the pipelined nested-loop specification in row order and earliest
  cross-stage residual error, commute with morsel-parallel chunking of `A`, and equal the
  materialized 2-stage join whenever stage 1 succeeds.
* `SetOp.unionAll_chunks`, `SetOp.intersect_batch_chunks`, `SetOp.except_batch_chunks`:
  chunked batch execution of `UNION ALL`, `INTERSECT [ALL]`, and `EXCEPT [ALL]` matches
  row-by-row semantics; `intersect_all_count` (`min`), `intersect_distinct_count` (0 or 1),
  `except_all_count` (`left - right`), `except_distinct_count` (0 or 1), and
  `except_distinct_spec` (`dedupNamed` of left rows absent from right) pin exact set and
  multiset counts.
  `SetOp.partitionedIntersect_eq_intersect` and `SetOp.partitionedExcept_eq_except` prove that
  external hash-partitioned `INTERSECT [ALL]` and `EXCEPT [ALL]` spill (`RightRowIndex::Spilled`
  in `src/execution/batch_setop.rs`) followed by sequence-order k-way merge reproduce exact
  sequential left-input order and multiset multiplicities.
* `SetOp.unionAll_take_pushdown`, `SetOp.unionAll_offset_limit_pushdown`,
  `SetOp.union_distinct_take_pushdown_unsound`: capping both branches of `UNION ALL` at `k`
  (or `m + k` under `OFFSET m`) preserves the exact output when branches are plain row sequences
  (`ExactNames` or statically uniform right branches in `push_limit_into_union_all` and
  `batch_build::build_union_batch`; pushdown into the right branch is disabled for
  `SetOpAlignment::DynamicPositional { right_uniform: false, .. }` because runtime schema
  homogeneity probing depends on the entire right stream rather than a prefix), whereas pushing
  `LIMIT` into `UNION` (distinct) branches before deduplication is proved unsound by
  counterexample.

### The reference interpreter and nested JSON pruning

* `scanRows_prefix`: a scan with `LIMIT n` depends only on the shortest input prefix that yields
  `n` rows, so later rows — including rows whose evaluation would fail — are never evaluated.
* `scanRows_offset_prefix`: a scan with `LIMIT n OFFSET m` depends only on the shortest input
  prefix yielding `m + n` rows.
* `runQuery_limit_zero`: `LIMIT 0` returns no rows and evaluates nothing.
* `pruneJson_all_id`, `pruneJson_lookup_eq`, `decodePruned_isSome_iff`, `decodePruned_lookup_eq`,
  `streamFlat_eq_rawLookupPath`, `decodeFlatLeaf_eq_decodeFull`:
  nested JSON projection pruning and static leaf-path direct extraction (`field_analysis.rs`,
  `json_tokenizer.rs`, `json_reader.rs` validating skipped subtrees and non-objects with
  `skip_value` and resetting flattened leaf slots to `MISSING` on duplicate enclosing keys)
  accept the exact same lines and return identical values for every covered path as full
  last-key-wins DOM decoding.

## 4. Axioms

[`lean/Logq/Audit.lean`](../lean/Logq/Audit.lean) runs as part of `lake build` and fails the
build if any of the 374 headline theorems depends on anything other than Lean's three standard
axioms, `propext`, `Classical.choice` and `Quot.sound` — in particular on `sorry` or on
`native_decide`:

```text
info: Logq/Audit.lean: 12 theorems checked: standard axioms only    -- three-valued logic
info: Logq/Audit.lean: 17 theorems checked: standard axioms only    -- predicate evaluation, error-preserving folding, safe reordering/splitting & regex prefilter pushdown
info: Logq/Audit.lean: 32 theorems checked: standard axioms only    -- values, exact Int64/Float64 comparison, MISSING→NULL coercion, unary neg, % modulo, NULLS FIRST/LAST & O(1) helpers
info: Logq/Audit.lean: 28 theorems checked: standard axioms only    -- aggregation, exact i128 & Kulisch ExactSum, DISTINCT aggregates & family-partitioned MIN/MAX
info: Logq/Audit.lean: 12 theorems checked: standard axioms only    -- parallel grouping & verified HAVING group-key pushdown
info: Logq/Audit.lean:  5 theorems checked: standard axioms only    -- parallel DISTINCT, partitioned hash-spill DISTINCT & DISTINCT over returned GROUP BY keys
info: Logq/Audit.lean: 13 theorems checked: standard axioms only    -- hash join, morsel probing, pure filter & pure-prefix semi-filter pushdown
info: Logq/Audit.lean:  6 theorems checked: standard axioms only    -- cross joins: conditions above them & a comma before a join
info: Logq/Audit.lean: 13 theorems checked: standard axioms only    -- join build side: bucketed left build & swap
info: Logq/Audit.lean: 23 theorems checked: standard axioms only    -- semi/anti-join, EXISTS, Grace spill, ColumnScope, unmatched LEFT/RIGHT/FULL JOIN, FULL OUTER JOIN & 3-table chained joins
info: Logq/Audit.lean:  4 theorems checked: standard axioms only    -- scalar subqueries
info: Logq/Audit.lean:  4 theorems checked: standard axioms only    -- COUNT(DISTINCT) rewrite & parallel partitioned distinct merge
info: Logq/Audit.lean:  1 theorems checked: standard axioms only    -- PERCENTILE_DISC selection rank
info: Logq/Audit.lean: 16 theorems checked: standard axioms only    -- set ops, EXCEPT deduplication, hash-spill INTERSECT/EXCEPT, UNION ALL LIMIT pushdown & outer ORDER BY/precedence
info: Logq/Audit.lean: 12 theorems checked: standard axioms only    -- partitioned parallel merging, fused top-N & hash-spill GROUP BY
info: Logq/Audit.lean: 15 theorems checked: standard axioms only    -- binary64 float order & guarded prefix-sort
info: Logq/Audit.lean: 19 theorems checked: standard axioms only    -- interpreter (LIMIT/OFFSET, PartiQL §8 IS NULL), ORDER BY input keys, HAVING rewrite/COUNT pushdown & nested JSON pruning
info: Logq/Audit.lean: 16 theorems checked: standard axioms only    -- LIKE
info: Logq/Audit.lean: 30 theorems checked: standard axioms only    -- sorting, top-N, hash-partitioned & per-worker top-N
info: Logq/Audit.lean: 14 theorems checked: standard axioms only    -- external merge sort & mid-stream ColumnTopN spill
info: Logq/Audit.lean:  7 theorems checked: standard axioms only    -- late materialization & top-N with OFFSET
info: Logq/Audit.lean: 30 theorems checked: standard axioms only    -- bitmaps & i64/f64 kernels
info: Logq/Audit.lean: 31 theorems checked: standard axioms only    -- IEEE-754 & fast decimal parser bounds
info: Logq/Audit.lean:  3 theorems checked: standard axioms only    -- newline-aligned parallel file range partitioning
info: Logq/Audit.lean: 11 theorems checked: standard axioms only    -- column kernels (frontier, CASE, Int64 arith, DictUtf8, CAST, branch merge)
```

## 5. Differential testing

[`tests/lean_differential.rs`](../tests/lean_differential.rs) generates random JSONL tables
and queries, runs every query through `logq-model` — the Lean interpreter compiled to native
code, evaluating the very definitions the theorems are about — and through the logq CLI on
three pipelines:

| Pipeline | How the table is read | What it exercises |
| --- | --- | --- |
| row | piped through stdin | the row reader, `FilterStream`, row operators, `BoundedTopN`, `PrefixSortEncoder` |
| batch | one file, `--threads 1` | typed batch scans, bitmap predicates, batch projection, grouping, sorting |
| parallel | three shards, `--threads 4` | worker-local scans and partial aggregation merged in task order |
| row-spill, batch-spill, parallel-spill | as above, for queries that sort their whole output | the external merge sort, forced: `LOGQ_SORT_RUN_ROWS` cuts a sorted run every one to three rows and `LOGQ_SORT_FAN_IN=2` makes the merge take several passes |
| batch-hspill, parallel-hspill | as batch and parallel, for grouped and `DISTINCT` queries | external hash-partitioned `GROUP BY` / `DISTINCT` spill, forced via `LOGQ_SPILL_GROUP_ROWS` and `LOGQ_SPILL_DISTINCT_ROWS` |
| batch-jspill, parallel-jspill | as batch and parallel, for joins and `INTERSECT`/`EXCEPT` queries | external Grace Hash Join and partitioned `INTERSECT`/`EXCEPT` spill, forced via `LOGQ_SPILL_JOIN_ROWS` and `LOGQ_SPILL_SETOP_ROWS` |
| batch-left, parallel-left | as batch and parallel, for `INNER`, `LEFT`, and `RIGHT` joins | the join built on its left input, forced: `LOGQ_JOIN_BUILD=left` builds the table on the left input whatever the sizes of the two tables |

`LOGQ_SORT_RUN_ROWS` and `LOGQ_SORT_FAN_IN` are a test hook read by the two full-sort
operators, not a tuning interface: without them a sort spills only when it outgrows
`--max-memory`, which a forty-row table never does. `LOGQ_JOIN_BUILD` (`left`, `right`, or
`require-left`, which fails the query instead of falling back when the left-side build does
not complete) is the same kind of hook for the build side of a join, which is otherwise
chosen from the sizes of the two tables' files; the plain batch and parallel pipelines take
that choice, so their joins are built on the left input whenever table `a` happens to be at
most half the size of table `b`. The `-left` pipelines also set `LOGQ_JOIN_MORSEL_PAIRS` to
one to three, the number of candidate pairs after which the workers start a new range of
left rows (2,048 otherwise), so a join of two forty-row tables is emitted in many morsels.

**Tables** have up to 40 rows over five fields with deliberately awkward values: small and
boundary 64-bit integers (`2^31`, `2^53 - 1`, `2^53`, `2^53 + 1`, `i64::MIN`, `i64::MAX`),
dyadic and boundary binary64 floats (`±2^53`, `±2^63`, `-0.0`), strings with line breaks, `%`,
`_`, quotes, backslashes, accents and CJK characters, Booleans, NULL, MISSING, and fields of
the wrong type.

**Queries** cover single-table, multi-table, and `SELECT *` SQL:
* Single-table queries: scans (projection, WHERE, DISTINCT, ORDER BY with optional `ASC` on
  output columns, input columns, arithmetic expressions with alias shadowing, and 1-based
  ordinals, `FROM it [AS] t` mixed qualified/bare references, `SELECT VALUE ... ORDER BY <input>`,
  LIMIT, OFFSET) and aggregations (global or grouped by one or two keys including no-aggregate `GROUP BY`,
  all 11 aggregates, WHERE, `HAVING` with visible & hidden aggregates and pure group-key pushdown,
  ORDER BY including 1-based ordinals, LIMIT, OFFSET).
* Multi-table queries (`logq_agrees_with_the_lean_model_on_joins_and_set_operations`, evaluated
  by `Logq.MultiQuery`): 2-table and 3-table chained `INNER`, `LEFT`, and `RIGHT` equi-joins
  (colliding field names across `a`, `b`, `c`, including bare-column `RIGHT JOIN` shadowing,
  1–2 keys, optional `ON` residual predicates,
  post-join `WHERE` mixing pure single-side pushable conjuncts and impure cross-side predicates,
  scan/DISTINCT/GROUP BY with all 11 aggregates, ORDER BY on output and input columns, LIMIT,
  OFFSET), all six set operations
  (`UNION ALL`, `UNION`, `INTERSECT`, `INTERSECT ALL`, `EXCEPT`, `EXCEPT ALL`), `WITH` CTEs
  (filtered scans, aggregated CTEs, and CTE-to-CTE joins), `WHERE col [NOT] IN (SELECT …)`, and
  `WHERE [NOT] EXISTS (SELECT …)` over triples of randomly sharded heterogeneous tables.
* `SELECT *` queries (`logq_agrees_with_the_lean_model_on_select_star`): `SELECT * FROM it
  [WHERE …] [ORDER BY …] [LIMIT …] [OFFSET …]` over JSONL tables mixing clean canonical lines
  (zero-DOM `canonical_json_bytes` fast path) and dirty non-canonical lines (extra whitespace,
  duplicate top-level/nested keys, `\uXXXX`/`\/` escapes, `-0`, `1e2`, `1.00`), verified against
  both the Lean model (`NULL` present vs `MISSING` omitted) and byte-for-byte stdout equality
  with the row oracle in both `json` and `ndjson` modes.
Expressions include arithmetic (`+`, `-`, `*`, `/`, `%`) with overflow and division/modulo by zero, CASE, COALESCE, NULLIF, CAST;
predicates include all six comparisons (`!=` and `<>`) between any two types, AND/OR/NOT, IS [NOT] NULL/MISSING,
[NOT] LIKE, [NOT] IN, [NOT] BETWEEN, truthiness and constants. The operands of IS, LIKE, IN and
BETWEEN, LIKE patterns, IN items and BETWEEN bounds may be arithmetic or other expressions, and a
comparison's left operand may be another comparison or predicate. String literals are randomly
single- or double-quoted, with that quote character written twice inside.

**Printing**: the model receives each query as an explicit tree, while the SQL text carries
only the parentheses the grammar requires (plus an occasional redundant pair). So the test also
checks how the parser groups operators: `x + 1 is null`, `x between y - 1 and 2`,
`a = b < c`, `x = 1 is null`, `not x = 1 and b`, `a or b and c`, `x - y * 2`.

**Comparison**: the same rows in the same order where SQL defines the order (scans in input
order, any ORDER BY, which must be stable, and LIMIT after it) or logq does (DISTINCT keeps
the first occurrence of each row in input order on every pipeline); the same multiset where
neither does (GROUP BY without ORDER BY); and, when the model reports an error, an error of the
same kind on every pipeline (`error_kind` maps the CLI's message to the model's name). When
several rows fail, that is the error of the first failing row in input order.
JSON output cannot distinguish NULL from MISSING and renders NaN and infinities as `null`,
while integers and floats are distinguished in JSON (`1` vs `1.0`) and checked **0-ULP
bit-for-bit** (exact `i64` integer equality and exact `f64::to_bits()` binary64 bit equality,
including `-0.0` sign bits). Parallel multi-shard pipelines are also checked against the chunked
reference entrypoints (`query-chunks` / `query-multi-chunks`) matching the exact shard cuts, and
because mixed/float `SUM`, `AVG`, and `AVG(DISTINCT)` use exact order-independent Kulisch
summation (`ExactSum` / `ExactFloatSum`), sequential, parallel, multi-shard, and spilled runs all
match bit-for-bit with zero ULP tolerance.

**Depth**: `cargo test` runs 48 tables × 20 queries × 3 pipelines (12 general queries, 4
DISTINCT queries over mostly plain columns — the shape the parallel pipeline groups in its
scan workers — and 4 `ORDER BY … LIMIT` queries, which also run at two and eight threads);
CI and `scripts/verify.sh` run 400 tables, which include 7,758 runs of full sorts on the
forced-spill pipelines. Larger runs found no divergence: 600 tables with
the DISTINCT queries (21,600 pipeline runs), 2,000 tables with the precedence-exercising
generator (24,000 queries, 72,000 pipeline runs), and 2,000 tables with error kinds compared
(40,000 queries, 136,000 pipeline runs).

**Does it detect bugs?** Each of the defects of section 6 that is visible in query results and
deterministic was re-introduced on its own, and the differential test (200 tables) reported it:

| Re-introduced defect | Divergences |
| --- | ---: |
| LIKE regex without `(?s)` | 18 |
| Int/Float comparison through f32 | 6 |
| Row filter stops at the first UNKNOWN conjunct | 36 |
| Row-path `ORDER BY … LIMIT 0` reads the input | 40 |
| `IS`, `LIKE`, `IN`, `BETWEEN` bind to the operand before them | 357 |
| A doubled quote ends a string literal | 96 |
| Batch and parallel stages raise a later row's error | 70 |

Grouping the comparisons and IS, LIKE, IN and BETWEEN on one level instead, as
partiql-lang-kotlin does, gives 9 divergences, so the test also pins the grouping logq keeps.
Each half of finding 13's fix is needed: batch stages that drop the rows before the failing
row give 55 divergences, and a WHERE that raises the bitmap evaluator's error without the rows
before it gives 59.

Finding 11 is not in the table: its hash order was random, so a single run reported it only
by chance, and repeated runs found it.

The task-order merge of parallel DISTINCT is checked the same way: merging each worker's state
into the next one's instead, which puts later first occurrences first, gives 271 divergences
with 200 tables, all of them DISTINCT queries on the parallel pipeline (GROUP BY without
ORDER BY is compared as a multiset).

### External SQL oracle differential fuzzing (`scripts/duckdb_diff_fuzz.py`)

Because the Lean reference interpreter encodes logq's own specified semantics, SQL conformance bugs
shared by both the engine and the Lean model require an independent external oracle.
[`scripts/duckdb_diff_fuzz.py`](../scripts/duckdb_diff_fuzz.py) generates randomized multi-table
JSONL schemas and SQL queries — covering single-table scans, unaliased/aliased table qualifiers,
nested JSON objects (2- and 3-level paths, whole-object + leaf projections, nested `WHERE` /
`GROUP BY` / `DISTINCT` / CTE / `JOIN`, and projected, aliased-by-raw-path, and unprojected
nested-path `ORDER BY` + Top-N against DuckDB `STRUCT`s), three-valued logic, `GROUP BY`
(reordered output columns, duplicate group-key aliases, omitted group keys, self-shadowing
aliases, compound aggregates, `DISTINCT` aggregates, `PERCENTILE_DISC`, `HAVING`, and the grouped
expressions in `SELECT [DISTINCT]`, `HAVING` and `ORDER BY`, in other spellings and beside output
columns named like a key or its inputs),
2-table/3-table/self `INNER`/`LEFT`/`RIGHT`/`FULL OUTER` joins, joins of three or four tables beside a
comma or `CROSS JOIN`, CTEs, derived tables,
`IN`/`NOT IN`/`EXISTS`/scalar subqueries, set operations, and datetime/string functions — plus
PartiQL-specific pipeline parity shapes (schemaless/heterogeneous nested paths and nested
`ORDER BY`, `x.*`, `DISTINCT *`, `LEFT`/`FULL JOIN *`, `IS MISSING`, `approx_*`), and
verifies exact column order, column names, and values across `logq`'s `batch1`, `batch4`, `spill`,
`budget`, and `row` pipelines against DuckDB CLI (`TZ=UTC`).

Its tables are small, and a plain file below 16 MiB is scanned on one thread whatever `--threads`
says, so `batch4` and `budget` set the test hook `LOGQ_PARALLEL_SCAN_MIN_BYTES=1`. `budget` takes
its `--threads` and `--max-memory` from a list on both sides of the budgets at which one more
worker is admitted, and the 12,000-row table `b` holds strings and nested objects whose batches
are several hundred KiB, so those budgets bind.

### Moved conditions and limits (`scripts/optimizer_error_fuzz.py`)

A query that fails shows rows first. The three rules that push something down (`LIMIT` into `UNION
ALL`, `HAVING` below `GROUP BY`, conditions below joins) must not change which rows these are, which
error comes first, or whether there is one. [`scripts/optimizer_error_fuzz.py`](../scripts/optimizer_error_fuzz.py)
runs random queries, about half of which fail, with and without the rules, and holds every run
against one answer that is worked out from the input lines. So runs that are wrong alike fail too.

```bash
cargo build --locked --all-features --bin logq --example optimizer_rules
runner=target/debug/examples/optimizer_rules
python3 scripts/optimizer_error_fuzz.py --runner "$runner" --cli target/debug/logq --seed 42 --cases 100 --masks 000,111 --modes file,row --out target/opt42 --shrink
python3 scripts/optimizer_error_fuzz.py --runner "$runner" --seed 42 --index 17 --masks all
python3 scripts/optimizer_error_fuzz.py --runner "$runner" --replay target/opt42/first.json    # after a failure
python3 -m unittest discover -s scripts -p 'test_optimizer_error_fuzz.py'                      # the tool itself
python3 scripts/optimizer_error_mutants.py --runner "$runner"                                  # does it find defects?
```

**Masks.** [`examples/optimizer_rules.rs`](../examples/optimizer_rules.rs) (feature `bench-internals`)
runs one query with the rules of a mask, three digits for `limit`, `having` and `filters`. `111` is
what logq does, and `--cli` checks that byte by byte, the plan included. `000` turns these three off
and nothing else: the other rewrites, the keys that the parser finds for hash joins and the executor
stay, so only the answer watches over them. The mask belongs to one query
([`pushdowns.rs`](../src/logical/pushdowns.rs)) and reaches its subqueries and branches. A default
build of logq has no such switch. For each `optimize_plan` the runner writes what each rule did: `off`,
`idle` (the plan has no place for it), `refused` (it has one, and the plan stays) or `rewrote`.

**Cases.** A query is a small tree ([`optimizer_error_model.py`](../scripts/optimizer_error_model.py))
that renders the SQL and with it the column of whatever can fail. A case depends on its seed and index
only, and is the same for every mask and mode. 13 scenarios take turns: `join`, `guard`, `reverse`,
`empty`, `first`, `having`, `aggregate`, `union`, `branch`, `stream`, `sort`, `limit` and `read`. Drawn
at random are the kind of join, the conditions and their order, `AND`/`OR`/`NOT`, the side and row of
each fault, repeated and NULL keys, empty tables, the aggregates, CTEs and derived tables, `ORDER BY`,
and `LIMIT`/`OFFSET` in front of, at and behind the error. Four things fail, each with a message of its
own: a `CAST` of text, a product outside of 64 bits, `SUM` of text, and a line that is no JSON.

**Answers.** The model evaluates the tree one row at a time: a join reads its right table first and
then pairs row by row, a grouping and `ORDER BY` read everything, `LIMIT` asks for no row after its
last, and NULL does not stop `AND` or `OR`. It never looks at logq's output or plan. From the same tree
it says which rules have to rewrite the query, and which have to leave it alone.

**Verdicts.** Each run is held against the answer first: exit code, NDJSON as written, and the error
with its kind and its column in the SQL, or its table and line. Rows are never sorted, and rows before
an error count like any others. Then the runs are compared with each other as they stand, but for the
name of the input and the number of a thread, and the rules with the trace and, apart from it, with
the printed plan. A failed case is a `common_error`, `rule_difference` (it is then run with one rule
more at a time, which names the rule), `mode_difference`, `cli_difference`, `plan` (`not_rewritten`,
`rewritten`, `mask_ignored`, `plan_unchanged`, ...), `timeout`, `panic`, `crash` or `tool_error`. The
exit code is 1 for a failed case, for a scenario without a case and for a rule that was never seen to
rewrite or to refuse, and 2 for wrong arguments.

`--out` holds `summary.json` and `case-N.json` with the revision, the hash of the runner, the SQL, the
input lines (base64), the answer, each run with its trace and plan, and the differences between plans.
`--replay` reads the query and the lines from there and takes the program from the command line only.
`--shrink` drops lines, conditions and columns and makes limits and values small, works the answer and
the columns out again, and keeps a step only if every mask and mode fails as before and the rules do
the same.

**Results.** Seeds 42 and 137, 100 cases each, masks `000` and `111`, both modes, beside logq itself:
1,200 runs, no failure. 26 cases with all eight masks: 468 runs, no failure. Other seeds: 4,490 cases,
29,840 runs, no failure.

| Seed 42 / 137, 100 cases each | rewrote | refused | nothing to do |
| --- | --- | --- | --- |
| `limit` | 11 / 12 | 7 / 7 | 82 / 81 |
| `having` | 7 / 7 | 11 / 11 | 82 / 82 |
| `filters` | 25 / 22 | 15 / 20 | 60 / 58 |

In 3 cases of each seed (5, 44 and 96), `HAVING` gives its condition to the `WHERE` below the grouping
and the join rule takes it on from there: `filters` is `idle` under `001` and `rewrote` under `011`.

**The place of an error.** The fuzzer found that logq marked the first of two `CAST`s, also where the
second one failed: a plan kept no positions, and the column was looked for in the text of the query.
Every run was wrong alike, so only the answer showed it. Operations carry their position now
([architecture](architecture.md#where-an-error-is-marked)), and the column of the answer has to be met
like the rest of it. So two `CAST`s that fail with the same message are told apart, and a rule that
swapped them would be seen. The build before the change fails 2 and 1 of the 100 cases above;
`first_cast_marked.min.json` below is one of them, reduced to a line of input.

**Does it detect bugs?** [`optimizer_error_mutants.py`](../scripts/optimizer_error_mutants.py) builds a
copy of the source with 16 defects, one of which is active at a time. The program itself has none of
them. All are found with 100 cases of seed 42, 137, 7 or 2026, and where one rule is at fault, it alone
is blamed.

| Defect | Failed cases (seed 42) |
| --- | --- |
| a condition behind a `CAST` goes below the join; or `k = 1` in front of one goes there whole | 13; 1, `rule_difference` by `filters` |
| a condition on the right table goes below a `LEFT JOIN` | 2, `rule_difference` by `filters` |
| `HAVING` moves in spite of a `SUM` that fails; in spite of another condition that fails | 2; 3, `rule_difference` by `having` |
| branches return `LIMIT` rows, not `LIMIT + OFFSET`; `LIMIT` passes a condition and `DISTINCT` | 2; 5, `rule_difference` by `limit` |
| a rule panics; hangs; does nothing | 7 `panic`; 2 of 9 `timeout`; 25 `plan` |
| the mask is ignored; is ignored and the trace denies it | 100; 39 `plan` |
| `AND` starts at its right side; `LIMIT` reads on; an error drops the rows before it | 20; 14; 30, `common_error` |
| of two `CAST`s the first is marked | 2, `common_error` |

[`tests/fixtures/optimizer_errors`](../tests/fixtures/optimizer_errors) keeps a case of the first
defect as it was found (8 lines, 263 bytes of input, 96 characters of SQL) and reduced (3 lines, 37
bytes, 67 characters). It fails on the copy and passes on logq:

```bash
python3 scripts/optimizer_error_mutants.py --build-only
case=tests/fixtures/optimizer_errors/filters_pass_errors.min.json
python3 scripts/optimizer_error_fuzz.py --runner target/optimizer-mutants/bin/filters_pass_errors --replay "$case"   # fails as recorded
python3 scripts/optimizer_error_fuzz.py --runner "$runner" --replay "$case"                                          # passes now
```

**The black-box harness** ([`optimizer_error_harness.py`](../scripts/optimizer_error_harness.py)) stays
as an independent check: 13 fixed queries on logq and on a build of an older revision without the three
rules. `build_optimizer_reference.sh` takes the rules out of the `optimize_plan` of `6c1d421`, whose
shape has changed since, so it needs that revision:

```bash
ref=$(bash scripts/build_optimizer_reference.sh 6c1d421)
python3 scripts/optimizer_error_harness.py target/debug/logq --reference "$ref" --seed 42 --rounds 3     # 78 checks
python3 scripts/optimizer_error_harness.py target/debug/logq --reference "$ref" --seed 137 --rounds 10   # 260 checks
```

CI runs 100 cases with two masks and 13 with all eight on Linux after `cargo test --all-features`,
which has built both programs. That is 834 runs, in 3 s on an idle machine and 10 s on a busy one. One thread, JSONL and small inputs only:
parallel scans, spilling, the other rewrites and `RIGHT`/`FULL JOIN` are not covered here.

### Faults on both sides of a boundary (`scripts/fault_boundary_fuzz.py`)

An operator that spills has two ways to an answer, and more ways to end without one: a disk that is
full, a file that is cut, memory that is not there, a reader that goes away.
[`scripts/fault_boundary_fuzz.py`](../scripts/fault_boundary_fuzz.py) runs a query on both sides of the
number at which its strategy changes, makes one event of it fail, and looks at the process afterwards,
while it is still there.

```bash
cargo build --locked --all-features --example fault_probe
runner=target/debug/examples/fault_probe
python3 scripts/fault_boundary_fuzz.py --runner "$runner" --seed 42 --cases 100 --out target/fault42 --shrink
python3 scripts/fault_boundary_fuzz.py --runner "$runner" --seed 137 --cases 100 --out target/fault137
python3 scripts/fault_boundary_fuzz.py --runner "$runner" --every-event --out target/fault-each   # each event of small cases
python3 scripts/fault_boundary_fuzz.py --runner "$runner" --seed 42 --index 17
python3 scripts/fault_boundary_fuzz.py --runner "$runner" --replay target/fault42/first.json      # after a failure
python3 -m unittest discover -s scripts -p 'test_fault_boundary_fuzz.py'                          # the tool itself
python3 scripts/fault_boundary_mutants.py --runner "$runner"                                      # does it find defects?
```

**Runner.** [`examples/fault_probe.rs`](../examples/fault_probe.rs) (feature `bench-internals`) reads one
case and runs its query several times in one process, through the program's own parser, planner,
pipelines and writer: undisturbed, with an event that fails, with a fault behind the last event,
undisturbed again, and with a reader that goes away. It only reports. The events come from a probe that
the query's memory tracker carries ([architecture](architecture.md#memory-budget)); a default build has
none of it. A position (`first`, `middle`, `last`) is looked up among the events of the undisturbed run.
Workers are never in the same order twice, so in a parallel scan the event is that of a morsel or a
chunk. The report has the event that did fail, with its file, partition, offset or function: that a
fault was set up counts for nothing.

**Boundaries.** A case has one number that is one below, at and one above, and nothing else changes. The
undisturbed run has to show that the strategy changed there; if not, the case fails as `boundary_lost`.

| Boundary | Number | What has to be seen |
| --- | --- | --- |
| `rows` | a test hook (`LOGQ_SPILL_*_ROWS`, `LOGQ_SORT_RUN_ROWS`) against the rows, groups or keys | files on one side, none on the other, and none for empty tables |
| `fan_in` | `LOGQ_SORT_FAN_IN` against the runs of a sort | one more pass and a second file with one fewer |
| `hash_spill` | 128 KiB (`MIN_HASH_SPILL_BUDGET`), for data that do not fit | the budget's error with 131,071 bytes, files with 131,072 |
| `reservation` | the most that the query charges, which is measured first | a charge that would reach that peak is refused with one byte less |
| `chunked` | 2 MiB (`MIN_CHUNKED_STREAM_BUDGET`), gzip input | `ChunkedStream` in the plan, or no parallel scan |
| `workers` | n times the budget of a worker | n workers, or n - 1 (and no parallel scan for one) |

**Faults.** A file cannot be made. A write fails, is short, is interrupted or moves nothing. A read
fails, finds the file cut, finds a hole (it works, and the bytes are zeros), is short, is interrupted or
moves nothing. A charge is refused. No disk is filled and no memory is used up for this. What has to
follow is decided for each of them:

- A file or a transfer that fails: the error of that event, after exactly the rows that were out by
  then. A join that reads its partitions back may still return the rows before the one that failed, and
  so may a set operation, or the `DISTINCT` above it, that has kept the error of its input until its own
  rows are out. They have to be the first rows of the answer, and the error has to follow.
- A hole: the error `corrupt spill data`, after the same rows. Zeros are never a value.
- A short or an interrupted transfer: a second call, and the same rows and the same work as before.
- A refused charge depends on the function that asked and on what its reservation holds
  (`after_refusal` in [`fault_boundary_model.py`](../scripts/fault_boundary_model.py)): the table goes to
  a file, the partition is divided, the charge is asked for again or the one item that is due goes on
  without, or the query ends with the error of the budget. The events after the refusal have to show
  which it was. An error where the query could go on fails the case like an answer where it could not,
  and so does a function that nobody has declared.
- A fault behind the last event: no hit, and nothing differs.

**What is left.** After every run the tracker is at 0 and nobody else holds it, no more was given back
than was charged, every file is closed and every worker has ended, no thread waits, and the process has
as many descriptors as before. The probe itself does not keep the tracker alive. At the end of the
process the system has to list as many threads as at the start.

**Results** (2026-12-22, Apple M4 Pro, logq 0.6.0 with this change). No case failed and every query left
nothing behind. A pair stands for an event that failed / a fault behind the last event, which must not
be hit:

| Run | Cases | Queries | create | write | read | reserve |
| --- | --- | --- | --- | --- | --- | --- |
| `--seed 42 --cases 100` | 100 | 1,797 | 51 / 66 | 51 / 66 | 52 / 69 | 90 / 99 |
| `--seed 137 --cases 100` | 100 | 1,795 | 50 / 66 | 52 / 66 | 53 / 69 | 87 / 99 |
| `--every-event` | 23 | 5,265 | 67 / 69 | 1,176 / 276 | 1,632 / 414 | 619 / 69 |

The other faults that were set up had no event on their side of the boundary, such as a write where
nothing spills (56, 58 and 0); they are counted apart and are neither. Of the 90 refused charges of seed
42, 45 ended the query, 36 were asked for again, 6 went to a file, 2 divided a partition, and one was an
error at a later row. The sweep has 351 that went to a file, 213 that ended the query and 55 that
divided a partition.

The sweep has every query that spills with a row hook, so also `FULL JOIN`, `PERCENTILE_DISC` with and
without groups, and `COUNT`, `SUM` and `AVG(DISTINCT)` of a whole table, whose values go to files of
their own (`ungrouped_spill.rs`).

**What it found.** The bytes of a temporary file were taken for right. A write that is lost leaves a hole,
which reads as zeros, and zeros are valid to a decoder: a row without columns, an empty text, a group
that no row belongs to. With each read of 21 queries zeroed in turn, a release build without the
checksum panicked for top-N, `GROUP BY`, `LEFT JOIN` and `FULL JOIN`, and returned a wrong answer without
an error for `percentile_disc` (6 of 12 reads), `SELECT * ... EXCEPT` (6 of 164) and `SELECT DISTINCT *`
(1 of 92). Every block now has a CRC-32 ([architecture](architecture.md#5-execution)), and each of
these reads ends the query with `corrupt spill data`. A disk or a file system has to lose the bytes for
this to happen. No case was found where the engine damages its own files.

What the undisturbed runs of seed 42 did, below | at the number (above it was like at it, except for
`rows` of a sort, whose hook counts the row that reaches it):

| Case | Number | Below | At |
| --- | --- | --- | --- |
| sort, `fan_in` | fan-in 6, 6 runs | 2 files: 6 runs, 5 at a time, then 2 | 1 file, one merge of 6 |
| sort, `reservation` | 12,288 bytes | budget error, no merge | peak 12,288, merges of 3 and 2 runs |
| top-N, `hash_spill` | 131,072 bytes | budget error, no file | 1 file, a merge of 2 runs |
| `count(DISTINCT s)`, `reservation` | 58,057 bytes | one charge refused, budget error | peak 58,057 |
| `DISTINCT`, `hash_spill` | 131,072 bytes | budget error, no file | 3 files, 4 partitions merged |
| join, `rows` | hook 13 / 14, 14 rows | 3 files | no file |
| set operation, `workers` | 3,145,728 bytes | 2 workers for each input | 3 workers for each input |
| parallel scan, `chunked` | 2,097,152 bytes | no parallel scan | `ChunkedStream` |

**Does it detect bugs?** [`fault_boundary_mutants.py`](../scripts/fault_boundary_mutants.py) builds a copy
of the source with 20 defects, one of which is active at a time. It is found if the fuzzer fails in the
way that is declared for it, and if each case that was made smaller fails again with the defect and
passes without it. Seed 42, 100 cases, and the sweep for the three defects with 23 cases:

| Defect | What it does | Declared failure, cases | Failed cases | Smaller ones |
| --- | --- | --- | --- | --- |
| `fault_never_fires` | the event that is to fail is counted, and does not fail | `missed_hit` 99 | 99 of 100 | 1 |
| `failed_run_is_dropped` | a sort takes a run that it could not write for one that it wrote, and the rows are gone | `hidden_error` 6 | 6 of 100 | 2 |
| `failed_read_is_the_end` | a run that cannot be read any further is taken for one that is over | `hidden_error` 6 | 6 of 100 | 1 |
| `error_drops_rows` | a query that fails does not show the rows that came before | `wrong_prefix` 11 | 11 of 100 | 1 |
| `one_write_is_enough` | a write is not repeated for the bytes that are left, nor after an interruption | `unexpected_error` 11 | 17 of 100 | 4 |
| `checksum_is_not_looked_at` | a block of a temporary file is decoded, whatever its checksum says | `hidden_error` 7 | 13 of 23 | 7 |
| `charge_leaks` | a reservation gives back what it uses, and not what it took ahead for the next rows | `left_charge` 8 | 8 of 100 | 1 |
| `refusal_keeps_the_charge` | a refused charge is counted all the same | `left_charge` 54 | 54 of 100 | 6 |
| `charge_released_twice` | a reservation that takes over another leaves that one its charge, which goes back twice | `released_too_much` 2 | 2 of 100 | 1 |
| `failed_file_stays_open` | a file that cannot be written is never closed | `left_file` 8 | 8 of 100 | 1 |
| `workers_outlive_the_query` | nobody waits for the workers of a scan, and the last thing they do takes a while | `left_thread` 40 | 40 of 100 | 5 |
| `due_batch_waits` | the batch that the reader waits for waits for memory, which only that reader gives back | `timeout` 5 | 5 of 100 | 1 |
| `refused_group_goes_in` | a group for which there is no room is kept all the same | `refusal_ignored` 8 | 8 of 23 | 1 |
| `refused_partition_is_done` | `COUNT(DISTINCT)` stops at the value of a partition for which there is no room | `refusal_ignored` 1 | 1 of 23 | 1 |
| `budget_is_one_less` | a query that needs exactly its budget is refused | `boundary_lost:peak` 9 | 9 of 100 | 4 |
| `budget_is_one_more` | a query gets one byte more than its budget | `boundary_lost:refusal` 9 | 9 of 100 | 1 |
| `spills_above_128_kib` | a budget of exactly 128 KiB is taken for one that is too small to spill | `boundary_lost:spills` 9 | 9 of 100 | 5 |
| `merge_reads_one_run_less` | a merge that may read as many runs as there are takes a pass more | `boundary_lost:passes` 5 | 5 of 100 | 1 |
| `chunks_above_2_mib` | a budget of exactly 2 MiB is taken for one that is too small for chunks | `boundary_lost:source` 21 | 21 of 100 | 2 |
| `worker_needs_a_byte_more` | a budget that is exactly enough for its workers gives one fewer | `boundary_lost:workers` 21 | 37 of 100 | 4 |

All 20 were found. The build without a defect passes, as does the real one. What else goes wrong after a
defect depends on the order of the workers, so in a parallel scan only the declared failure has to come
back; elsewhere all of them have to. For the same reason the counts of a defect that shows in parallel
scans, such as `due_batch_waits`, change by a few from run to run. Seed 137 finds all 20 as well.
At first it did not find `failed_read_is_the_end`: a run has one frame unless a merge pass with little
memory made it, and one frame is read when the run is opened. `fan_in` now has such a pass.

**A counterexample.** [`tests/fixtures/fault_boundaries`](../tests/fixtures/fault_boundaries) keeps one
of them as it was found and as it was reduced. With the defect `error_drops_rows`, a query that fails
does not write the rows that it had already found:

| | Found | Reduced, in 9 attempts |
| --- | --- | --- |
| Query | `select distinct * from a` | the same |
| Rows, bytes of input | 21, 515 | 3, 66 |
| Budget, row hook | 4 MiB, 17 | 256 KiB, 2 |
| Event | write 22, payload of run 0, moves nothing | write 1, header of partition 2, moves nothing |
| Rows before the error | 17 were out and none was written | 2 were out and none was written |

Operator, boundary, kind of fault and way to fail are the same, and the fault was looked up again in the
smaller query. Both files fail like that on the build with the defect and pass on the one without:

```bash
python3 scripts/fault_boundary_mutants.py --only error_drops_rows --build-only
kept=tests/fixtures/fault_boundaries/error_drops_rows.min.json
python3 scripts/fault_boundary_fuzz.py --runner target/fault-mutants/bin/error_drops_rows --replay $kept   # exit 1
python3 scripts/fault_boundary_fuzz.py --runner "$runner" --replay $kept                                   # exit 0
```

A replay runs only the program given with `--runner`, and only cases that the model accepts: a file
cannot name a program, a path or a variable of the environment, and its query has to be one of the list.

**The black-box harness** ([`fault_boundary_harness.py`](../scripts/fault_boundary_harness.py)) stays as an
independent check of the built program. It makes files and writes fail from outside, with a temporary
directory that is none and with a limit on the size of files, and knows nothing of the probe:

```bash
python3 scripts/fault_boundary_harness.py target/debug/logq --seed 42 --rounds 3      # 240 checks
python3 scripts/fault_boundary_harness.py target/debug/logq --seed 137 --rounds 10    # 660 checks
```

**Not covered.** A framer that waits for the writer of a silent pipe is left behind when its scan stops,
with what it holds of the tracker; only the writer or the end of the process ends that wait
(`a_silent_pipe_keeps_the_thread_that_reads_it`). Reading the input fails nowhere here, only temporary
files do. No query here has `approx_*`, whose answers cannot be worked out from the rows; the Rust tests
let the reads of one find holes. A parallel join is only refused memory: with the hook that makes it
spill it is planned on one thread. Of the ways in which the bytes of a file can be wrong, queries meet
zeros only. A unit test changes each bit of a block (`each_changed_bit_of_a_frame_is_reported`). A block
that is whole and stands in the wrong place has a right checksum, and nothing looks for it.

**CI.** The two seeds and the sweep run on Linux after `cargo test --all-features`, which has built the
runner: 8,857 queries for 59 s of CPU time on the M4 Pro, which is about 7 s, 7 s and 2 s there. The
defects are not built in CI. That check takes some minutes for a build of the copy and 21 runs of the
fuzzer, and belongs to a change of the fuzzer, of
the probe, or of a file that a defect changes (its unit test says when a defect no longer fits).

### Metamorphic fuzzing of grouped queries (`scripts/metamorphic_fuzz.py`)

All pipelines share one planner, so a name that it reads wrong is wrong in each of them and no
comparison of pipelines shows it. [`scripts/metamorphic_fuzz.py`](../scripts/metamorphic_fuzz.py)
asks one question in two ways and works out the answer to each from the input rows. It needs Python
3.9 and a logq binary, and neither DuckDB nor Lean.

```bash
cargo build --locked --all-features --bin logq
python3 scripts/metamorphic_fuzz.py --binary target/debug/logq --seed 42 --cases 100 --out target/meta --shrink
python3 scripts/metamorphic_fuzz.py --binary target/debug/logq --seed 42 --index 17
python3 scripts/metamorphic_fuzz.py --binary target/debug/logq --replay target/meta/first.json   # after a failure
python3 -m unittest discover -s scripts -p 'test_metamorphic_fuzz.py'                            # the tool itself
```

**Pairs.** A query is a small tree ([`metamorphic_model.py`](../scripts/metamorphic_model.py)), and
the SQL is rendered from it. A relation changes nodes of the tree and nothing else. A pair is only
run if its precondition holds and every item and sort key means the same key after the change as
before.

| Relation | Scenarios | Changes | Holds if |
| --- | --- | --- | --- |
| `permute-items` | `permute`, `explicit` | the order of the `SELECT` list | output names are distinct, no position is used, and every item is deterministic |
| `add-key-alias` | `duplicate`, `qualified` | one more item that returns a key | the key is returned already, and nothing reads or defines the new name |
| `rename-table` | `rename` | the table alias and what it qualifies | the new name is no column, path part, alias or `GROUP BY` name |
| `qualify-paths` | `path` | `p` to `t.p`, for some paths into the input | there is one table, and no column has its name |
| `permute-keys` | `keys` | the order of the `GROUP BY` keys | the keys are distinct, and `ORDER BY` covers all of them |

`permute` has an alias that is also the last name of another key's path, and swaps the aliases of
its key. `explicit` is its control: `GROUP BY o.p AS p` gives the name, and no item reads an alias.
`qualified` is `duplicate` with the key written `it.id` in `GROUP BY`. The scenarios take turns by
index. Drawn at random are 1 to 3 keys and aliases of a key, where and how names are read, nested
paths, qualifiers, `GROUP BY ... AS`, aggregates over integers, the sort keys and the rows. The rows
have several values of the second key beside one of the first, duplicates, and other values wherever
a name could be read wrong, often with input fields that are called like the aliases.

**Answers.** `answer` groups, computes and sorts the rows itself, by the order in which a `SELECT`
item looks a name up: a name from `GROUP BY ... AS`, a key column, an alias of a key, the last name
of one key's path. Each result is held against its own answer first: exit status, NDJSON, field
names and order, integer type, values, number and order of rows. Then the new column is checked and
the variant mapped back to the base. Two results that agree and are both wrong fail, and so do two
rejections.

**Failures.** The exit code is 0 if all pairs passed, 1 if one failed, could not be generated or a
requested scenario has no pair, and 2 for wrong arguments. `--out` holds `summary.json` (counts,
structures and coverage of each scenario) and `case-N.json` for each failing pair, the first one also
as `first.json`: the rows, both queries, the column map, the answers, and exit code, output and
verdict of each run. `--replay` runs these rows and queries; the binary comes from the command line,
modes only from `file` and `row`, and nothing in the file is executed. `--shrink` adds
`case-N.min.json` for the first failure of each kind in each scenario: it removes rows, items, keys
and unused fields and makes values small, for at most `--shrink-attempts` candidates (300). A
candidate counts only if every mode and side fails as before, with the same error where it was
rejected, so a wrong value cannot turn into a syntax error, a timeout or an empty input.

**Does it detect bugs?** Before `d049ee7` a key kept one alias only. Build the revision before it and
run the same pairs:

```bash
old=$(mktemp -d)
git archive 9cafee0 | tar -x -C "$old"
(cd "$old" && cargo build --locked --all-features --bin logq)
python3 scripts/metamorphic_fuzz.py --binary "$old/target/debug/logq" --seed 42 --cases 100 --out target/meta-old --shrink
python3 scripts/metamorphic_fuzz.py --binary "$old/target/debug/logq" --replay target/meta-old/case-7.min.json   # wrong value
python3 scripts/metamorphic_fuzz.py --binary target/debug/logq --replay target/meta-old/case-7.min.json          # passes
```

| Scenario | Pairs = structures | Failed at `9cafee0` | of these wrong values / rejected | Failed at `409269d` |
| --- | ---: | ---: | ---: | ---: |
| `permute` | 15 | 15 | 13 / 4 | 0 |
| `duplicate` | 15 | 12 | 0 / 12 | 0 |
| `qualified` | 14 | 8 | 0 / 8 | 0 |
| `explicit` | 14 | 0 | 0 / 0 | 0 |
| `rename` | 14 | 5 | 0 / 5 | 0 |
| `path` | 14 | 5 | 0 / 5 | 0 |
| `keys` | 14 | 5 | 0 / 5 | 0 |

A pair counts as both if one side is wrong and the other rejected. The 50 pairs are one defect: a
model of it (`with_lost_aliases` in the tests) predicts all 200 results of the old binary, row by
row. In pairs 84 and 98 the two queries succeed, agree and are wrong. A further 2,800 pairs (seeds 7,
99, 137 and 2026) found nothing at `409269d`.

**Cost and limits.** On an M4 Pro under other load, 100 pairs took 2.3 s in `file` mode (200
executions) and 4.6 s in both (400), with a debug build. CI runs the `file` mode after the tests and
keeps the failing pairs as a build artifact. Both modes ask for one thread: the parallel, spilled and
budgeted pipelines are not run here. Joins, CTEs, `HAVING`, `DISTINCT`, `LIMIT`, positions, stars,
`NULL`/`MISSING`, floats and queries without a total order are not generated.

## 6. Defects found and fixed

Each fix has a regression test in [`tests/verified_semantics.rs`](../tests/verified_semantics.rs)
that runs on all three pipelines and names the theorem it checks.

1. **The row filter could hide errors, and whether a query failed depended on timing.**
   `FilterStream` stopped evaluating at the first conjunct that was not TRUE, and reordered
   conjuncts every 1024 rows by measured evaluation time. The batch evaluator — like
   `Formula::evaluate_impl` — skips the right operand of AND only when the left is FALSE. So
   `select s from it where a > 1 and cast(s as int) > 0` on `{"a": null, "s": "bad"}` succeeded
   from stdin and failed from a file, and with conjuncts such as `x = 2 and cast(s as int) > 0`
   the outcome depended on which order the timing heuristic chose
   (`filterConjOld_hides_error`, `filterConjOld_order_matters`). The filter now evaluates
   conjuncts in written order with the same semantics (`filterConj_flattenAnd`); dropping the
   per-conjunct timers also removes two clock reads per conjunct and row.
2. **LIKE wildcards did not match line breaks.** The regex crate's `.` excludes `\n`, so
   `msg like '%error%'` missed `"first line\nerror here"` and `'%'` did not match every string.
   The regex is now compiled with `(?s)` (`regex_dotAll_iff`, `regex_default_counterexample`).
3. **Mixed Int/Float comparisons rounded the integer to f32.** `16777217 > 16777216.0` was
   false, `<` was not transitive, and WHERE disagreed with ORDER BY, MIN and MAX, which compare
   exactly. Comparisons are now exact through f64, as PartiQL requires
   (`compareOld_not_transitive`, `compareRel_eq_sortCmp`, `specCmp64_ofInt32_widen_real`).
4. **Single-quoted string literals did not parse**, although they are PartiQL's string syntax
   and the README used them throughout (`where elb_status_code = '500'`). They are now string
   literals; double quotes keep working.
5. **Empty string literals (`''`, `""`) did not parse.**
6. **`NOT` had the wrong precedence and was rejected in most positions.** `not s = 'a'` parsed
   as `(not s) = 'a'` and silently returned no rows; `not x > 1` failed with a type mismatch;
   `(not b)` and `select not b` were syntax errors. `NOT` is now a prefix operator that binds
   looser than comparisons and tighter than AND, as in SQL.
7. **CASE branches accepted only a primary expression**, so `then x + 1` and a nested CASE
   without parentheses were syntax errors.
8. **Row-path `ORDER BY … LIMIT 0` evaluated the whole input**, reporting errors from rows that
   no other pipeline reads (every other `LIMIT 0` returns before reading;
   `runQuery_limit_zero`).
9. **Row errors raised while a blocking row operator consumed its input were reported as
   `Stream Error`**, without the cause or location. They are now rendered like every other
   runtime error.
10. **`IS`, `LIKE`, `IN` and `BETWEEN` bound tighter than arithmetic.** `a + b is null`
    parsed as `a + (b is null)`, a type error, and a BETWEEN bound or LIKE pattern could only
    be a primary, so `x between y - 1 and y + 1` did not parse. The predicates now bind looser
    than arithmetic and tighter than the comparisons, and a LIKE pattern or BETWEEN bound may
    be an arithmetic expression. Every query that parsed before keeps its meaning: `=` and
    `!=` still bind looser than `<`, `<=`, `>`, `>=`, so `flag = status >= 500` is
    `flag = (status >= 500)` and `x > 0 = y > 0` is `(x > 0) = (y > 0)`, and
    `flag = x in (1, 2)` is still `flag = (x in (1, 2))`.
11. **The row pipeline emitted GROUP BY groups in hash order**, which changed from run to run,
    while the batch and parallel pipelines emit them in order of first occurrence
    (`groupAcc_chunks`). Rows that tie under ORDER BY — the groups of `1` and `1.0`, or a MIN of
    `-0.0` and one of `0.0` — therefore came out in a different order on every run from stdin.
    The row pipeline now emits groups in order of first occurrence too.
12. **A string literal could not contain its own quote character.** The parser used nom's
    `escaped` combinator, but its ordinary-character parser also accepted the backslash, so no
    escape was ever recognised: `"a\"b"`, `'a\'b'` and SQL's `'it''s'` were syntax errors. As
    in SQL and PartiQL, a quote inside a literal is now written twice (`'it''s'`, and
    `"say ""hi"""` in logq's double-quoted literals), and a backslash stays an ordinary
    character, so no query that parsed before changes meaning.
13. **The batch and parallel pipelines reported the error of a later row.** The model and the
    row pipeline take the rows in input order and fail with the first failing row's error
    (`scanRows`, `aggregate`): WHERE, then the SELECT list or the aggregate arguments, then the
    accumulator steps of that row. The batch and parallel pipelines ran each stage over a whole
    batch before the next stage saw any of its rows: WHERE before the projection, and the
    projection that computes the aggregate arguments before the accumulators. The bitmap WHERE
    evaluator also evaluates one operand over the whole batch before the next; `evalB_spec`
    proves that it fails exactly when some row fails, not which row's error it raises. So in
    `select sum(x) as a0, sum(b) as a1 from it where not (x < 8)`, a type mismatch in WHERE on
    a later row won over the SUM of a Boolean on an earlier one, and `p and q` reported `p`'s
    error on row 2 instead of `q`'s on row 1. Comparing error kinds found 138 such runs in 400
    tables, all on the batch and parallel pipelines. A failing batch stage (the WHERE operator,
    the fixed-format scan's pushed-down WHERE, the projection, and the time-bucket keys of the
    streaming GROUP BY) now finds its first failing row, re-evaluating a WHERE row by row on
    that error path only. It passes on the rows before that row and raises the error on the
    next pull, so later stages can still fail on those rows first, and a LIMIT they satisfy
    never sees the error (`scanRows_prefix`). For example,
    `select sent_bytes from it where sent_bytes * 100000 > 0 limit 1` over an ELB file used to
    fail on its second row although the first one matches. The batch readers follow the same
    rule: a JSONL line that fails to read or parse, and a fixed-format line that fails to read
    or has an unparseable value in a field the scan reads, end the scan after the complete
    rows before them, so an earlier row's error comes first. The JSONL reader parsed a whole
    batch before any of it was evaluated, so `{"x": 1}` / `{"x": "a"}` / `{"x": }` with
    `where x < 2` reported the third line's Reader Error from a file and the second row's Type
    Mismatch from stdin.

14. **Qualified `INNER JOIN` columns leaked left values when the right cell was `MISSING`.**
    Found by the multi-table differential test (`MultiQuery.lean`): `BatchHashJoinOperator`
    attached `left_bare_fallback` directly to `ColumnScope::Both` slots on `INNER JOIN` and
    residual schemas, so whenever a column existed on both tables and was `MISSING` on the right
    side, qualified `right.col` silently returned `left.col`. Fixed by emitting a dedicated
    `QualifiedOnly` slot without fallback alongside an optional `BareOnly` slot
    (`inner_join_missing_right_column_does_not_leak_left_value`).
15. **Row-pipeline `HashJoinStream` let a colliding right field overwrite the left table alias.**
    Found by the multi-table differential test (`MultiQuery.lean`): in `a RIGHT JOIN b` (lowered
    as `b LEFT JOIN a`) where table `a` had a bare JSON field named `"b"`, `left.merge(right)`
    and `left.merge(&null_right)` replaced table `b`'s alias object with `a`'s field (or `NULL`),
    turning every qualified `b.*` lookup into `MISSING`. Fixed by restoring left alias scope
    objects after merging (`join_left_alias_survives_colliding_right_field_name`).
16. **Multi-way row joins lost earlier table aliases when a later table had a colliding field.**
    In `s JOIN c ON s.k = c.k JOIN b ON c.y = b.y` where `b` held a bare field `"s"`,
    `restore_left_scopes` only restored aliases named in the outer join's keys (`c`), losing
    `s`'s scope object on the row pipeline. Fixed by collecting all table aliases from the left
    subtree (`collect_table_aliases`) and restoring every left alias object across `HashJoinStream`,
    `LeftJoinStream`, and `CrossJoinStream`
    (`three_table_join_preserves_first_table_alias_when_third_table_collides`).
17. **Row-pipeline `HashJoinStream` emitted `[` before a failing build input.**
    `HashJoinStream` built its right hash table lazily on the first `next()` after the JSON
    writer had already emitted `[`, whereas the batch pipeline, `IntersectStream`, `ExceptStream`,
    and `OrderBy` built before streaming output. Fixed by short-circuiting `LIMIT 0` before
    constructing blocking children (`limit_zero_over_join_does_not_evaluate_corrupt_build_input`)
    and building `HashJoinStream` eagerly in `row_build.rs`
    (`failing_join_build_input_writes_no_partial_json_on_any_pipeline`).
18. **`GROUP BY <select_alias>` projected a nonexistent raw column and returned `null`.**
    For `SELECT time_bucket('5m', timestamp) AS t, COUNT(*) FROM it GROUP BY t` (and any
    aliased computed expression in `SELECT` referenced in `GROUP BY`), `logical/parser.rs`
    inserted raw `Variable("t")` into the `Map` below `GroupBy` and discarded the aliased
    `SELECT` expression, so every row collapsed into a single `t: null` group (and on ELB,
    required-field analysis found zero known columns and fell back to scanning all 15 fields).
    Fixed by resolving `GROUP BY` expressions and `SELECT` aliases directly into the `Map`
    below `GroupBy` (`milestone3_group_by_expressions_and_select_aliases`).
19. **Row-pipeline 3-table chained outer joins stripped unmatched table aliases in join keys.**
    When a 3-table join had an outer join whose unmatched side was referenced in the second join's
    equi-key (e.g., `a LEFT JOIN b ON a.k = b.k INNER JOIN c ON b.k = c.k`, or `a RIGHT JOIN b
    ... INNER JOIN c ON a.k = c.k`), `HashJoinStream`'s `join_value` fell back to stripping the
    table prefix (`b.` / `a.`) whenever `record.get(b.k)` returned `Value::Missing`, silently
    reading another table's colliding bare column `k` and fabricating spurious matches (and
    `add_join_scopes` could similarly synthesize an empty outer-join alias from the left record,
    while `restore_left_scopes` only preserved `Value::Object` and not unmatched `Value::Null`).
    Found by the 400-scenario `join3` Lean differential suite (`Join.scopedJoin_preserves_left_alias`,
    `Join.chainedHashJoin_eq_chainedJoinSpec`); fixed by passing both `left_aliases` and
    `right_aliases` into `HashJoinStream` so qualified paths over known aliases never fall back
    to bare fields (`three_table_outer_join_never_strips_unmatched_alias_in_row_key_extraction`).
20. **Spilled Grace Hash Join aborted eagerly on upstream left errors, losing pipelined error precedence.**
    In 3-table chained joins where the second join spilled (`GraceHashJoinOperator::execute_grace`),
    an upstream error from the first join on row `left_seq` (e.g., a residual `Type Mismatch` on
    row 4 after rows `0..4` had already arrived) returned immediately via `?`, discarding rows
    `0..4` before probing and draining them downstream — so an earlier downstream error on row 0
    (e.g., `SUM` `Invalid Type`) or a `LIMIT` short-circuit was preempted. Found by the 400-scenario
    `join3` forced-jspill Lean differential suite (`Join.chainedJoin_eq_materialized_of_ok`); fixed
    by recording the upstream error at `earliest_error = Some((left_seq, err))` and probing/draining
    the prefix `0..left_seq` first (`grace_hash_join_preserves_pipelined_error_precedence_and_limit_over_fallible_left`).
21. **Scalar subqueries read the outer row's fields and ran once per row.** `(SELECT …)` used as
    a value was left in the plan by `Expression::materialize_subqueries`, which builds `IN` and
    `EXISTS` subqueries once, and evaluated for every outer row with that row's variables in
    scope. An unqualified column of the subquery that the outer table also has resolved to the
    outer row's value, so `select v, (select max(v) from it) as x from it` returned each row's own
    `v`, a filter `v >= (select max(v) from it)` kept every row, and the query took quadratic time
    (a 4,000-row table took 3.7 s; a 1 GB table would have taken days). A subquery yielding
    several rows or columns silently gave the first. Found while benchmarking against DuckDB on
    2026-12-06; outside the model until then. The subquery is now evaluated once, before the
    outer query, with the query's variables (`SemiJoinSet::eval_scalar`): NULL without a row, an
    error for a second row or for not exactly one column (a SELECT list of several expressions
    is rejected while planning). The model's `scalarSubquery` and `scalarValue` state this, and
    `bindScalar_eq_perRow` proves that evaluating once equals evaluating per outer row whenever
    there is an outer row. The differential test generates scalar subqueries over a table with
    the outer table's column names, in WHERE and in the SELECT list; with the fix reverted it
    reports 102 divergences in 40 scenarios (`scalar_subqueries_read_their_own_table_once`,
    `scalar_subqueries_reject_several_rows_or_columns`).
22. **A query that read stdin twice answered from an empty second read.** A subquery over the
    outer stdin table, a set operation with stdin on both sides, or a CTE over stdin used twice
    consumed standard input in its first reader, so `select v from it union all select v from it`
    returned 3 rows for 6 and `v in (select v from it)` returned none. Only a join with stdin on
    its right side was rejected. The engine now counts stdin reads across the whole plan
    (`src/execution/types/stdin_spool.rs`) and automatically spools stdin once to an anonymous
    temporary file whenever a query reads it more than once — preserving exact `stdin:line`
    diagnostics, raw gzip/zstd bytes, and `LIMIT 0` short-circuiting
    (`stdin_read_more_than_once_spools_to_temp_file`).

23. **ORDER BY a column outside the SELECT output did not sort.** `OrderBy` sorted the projected
    rows, where a key naming no output column — an input column renamed (`SELECT v AS w …
    ORDER BY v`), selected as a path (`SELECT n.x … ORDER BY n.x`, whose output is `x`), or not
    selected at all — was MISSING on every row, so every pipeline returned the rows in input
    order; under DISTINCT or GROUP BY such a key was ignored the same way. Found on 2026-12-06 by
    answer-checking sorted queries against DuckDB over nested JSON. The differential test
    generated ORDER BY keys by output name only, and the model read an unknown name as NULL, the
    same mistake. `src/logical/order_by.rs` now scopes keys as SQL does and sorts by input
    columns through hidden columns (`runQuery_orderInput`); under DISTINCT or an aggregate a key
    outside the output is a planning error. The generator now also orders scans, top-N queries
    and joins by input columns, and DISTINCT by the input name of a selected column; with the
    fix reverted it reports 228 divergences in 48 single-table scenarios and 63 in 48
    multi-table ones (`order_by_sorts_by_input_columns_outside_the_select_list`,
    `order_by_outside_distinct_or_grouped_output_is_an_error`,
    `analyze_shows_hidden_sort_columns_keeping_the_parallel_sort`).

Findings 4–15 came from the differential test: its first version worked around 10 and 12 with
parentheses and quote-free strings, and 11 appeared once it stopped doing so. Findings 1–3 came
from writing the model and its proofs. The proof work also confirmed several things the code
does right, for example that the prefix sort's bit tricks are exact (`compare_encodeKey`), that
the bitmap evaluator's masks are exactly the short-circuit semantics (`evalB_spec`), and that
`try_push_lazy` decides like `try_push` (`topNAcceptsLazy_eq`).

## 7. Deviations and open findings

These are documented behaviours or findings that were not changed, because they are either
deliberate or need a product decision:

* **`SELECT DISTINCT … ORDER BY` a column outside the SELECT list is an error**, as in
  PostgreSQL (`select distinct id from it order by v`). DuckDB accepts it and sorts each distinct
  row by one of its group's values (`first(v)` in a hash aggregate), which parallel execution
  does not make deterministic.
* **Constant folding preserves left-to-right errors.** `Formula::fold_constants` folds
  `FALSE AND right` → `FALSE` and `TRUE OR right` → `TRUE`, while keeping `left AND FALSE` and
  `left OR TRUE` unfolded so any runtime error in `left` is never dropped (`Form.eval_fold`,
  contrasting the previous error-dropping fold `Form.foldOld_hides_error`).
* **Conjunct reordering stays off; error-free join pushdown and pure-prefix semi-filters are enabled.** `logical/optimizer.rs`
  retains `reorder_and_conjuncts` disabled because arbitrary reordering changes which errors a
  query reports (`filterConjOld_order_matters`). By contrast, `push_filters_below_joins` pushes
  statically error-free conjuncts (`is_error_free_formula`, justified by
  `eval_and_swap_of_errorFree` and `join_push_left_filter_pure`) and leading error-free
  two-valued semi-filter prefixes (`join_push_left_semifilter_fallible`,
  `join_push_right_semifilter_fallible`).
* **The fixed-format row reader and batch scan share one tokenizer, blank-line policy, and
  field-validation order.** Both `Reader::read_record` and `BatchScanOperator` skip blank
  lines, tokenize with `batch_tokenizer::tokenize_line_into`, which leaves out the quotes and
  brackets that the format writes around a field (`"agent"` reads as `agent`) and keeps those
  that a client put into it (`tests/quoted_fields.rs`), and prune unread schema columns (including `COUNT(*)` which
  validates line structure with zero projected columns across files, `stdin`, and shards).
  Standard input for fixed formats (`elb`, `alb`, `s3`, `squid`) auto-decompresses gzip and
  zstd streams, uses the batch/parallel pipeline for unbounded queries and the demand-driven
  row reader under prefix `LIMIT`, and validates fallible typed projected fields consistently
  across pushed `WHERE`, `stdin`, single files, and shards at every thread count and memory
  budget.
* **A join's results follow the order of its left input, so `a JOIN b` and `b JOIN a` are
  different queries** wherever order is read: the order of the rows, `FIRST`/`LAST`, the
  first-occurrence order of groups and distinct rows, and the ties of a stable `ORDER BY`. It
  also decides which spelling of a number is returned where several are numerically equal,
  because the first one seen is kept: `MAX` over `1` and `1.0` is `1` or `1.0`, `MIN` over
  `0.0` and `-0.0` is either, and a group or distinct row for `1`/`1.0` shows the first.
  `tests/join_build_side.rs` pins each of these on the three pipelines. The side a join's hash
  table is built on is a physical choice that changes none of them (`Join.bucketJoin_eq_joinSpec`).
* **Numeric equality unifies `Int64` and `Float64`** (`1 = 1.0` and `0 = 0.0 = -0.0` are true)
  consistently across `=`, `!=`, `IN`, `BETWEEN`, `DISTINCT`, `GROUP BY`, joins, and `ORDER BY`
  without rounding `i64` through `f64` (`9007199254740993 > 9007199254740992.0`, `i64::MAX < 2^63`).
* **ORDER BY differs from the PartiQL order in two places**: NaN sorts after every number
  (PartiQL: before `-inf`), and strings sort before timestamps (PartiQL: timestamps first).
* **Double-quoted text is a string literal**, where PartiQL reads `"…"` as a quoted
  identifier. In both kinds of literal the quote character is written twice (`'it''s'`,
  `"say ""hi"""`; finding 12), and a backslash is an ordinary character, as in SQL:
  `"a\nb"` is four characters and `'\d+'` reaches the regex functions verbatim.
* **Operator precedence differs from partiql-lang-kotlin's grammar**, which puts the six
  comparisons and IS, LIKE, IN and BETWEEN on one left-associative level. logq keeps the
  grouping its queries have always had (finding 10): `=` and `!=` bind looser than `<`, `<=`,
  `>`, `>=`, as in partiql-lang-rust and SQLite, so `x > 0 = y > 0` is `(x > 0) = (y > 0)`
  rather than `((x > 0) = y) > 0`; and IS, LIKE, IN and BETWEEN bind tighter than every
  comparison, so `flag = x in (1, 2)` is `flag = (x in (1, 2))` rather than
  `(flag = x) in (1, 2)`. partiql-lang-rust instead puts IS looser than `=`, and both PartiQL
  parsers give `||` its own level, looser than `+` and `-`, where logq binds it like them:
  `'a' || 1 + 2` is `('a' || 1) + 2`.
* **LIKE** has no `ESCAPE` clause. Both the row and batch evaluators share `LikeShape` fast
  paths and collapse consecutive `%` wildcards in `like_pattern_to_regex` (`like_collapse_any_iff`).
* **Exact order-independent float summation (`ExactFloatSum` / `ExactSum`).** Integer-only
  `SUM` (and `SUM(DISTINCT)`) accumulates in exact checked `i128` across every partition layout
  (`Acc.foldAcc_sum_intOnly_append`). Mixed/float `SUM`, `AVG`, and `AVG(DISTINCT)` accumulate
  exact signed fixed-point totals in units of $2^{-1074}$ (2304-bit Kulisch superaccumulator,
  `ExactFloatSum` in `src/execution/types/accumulator/exact_sum.rs`, with fast inline paths for
  0, 1, and 2 floats and IEEE-754 round-to-nearest-even finalization). Because exact addition is
  associative and commutative (`exactSumOps_lawful`, `exactSumOps_comm`), `SUM`, `AVG`, and
  `AVG(DISTINCT)` return identical binary64 bits across sequential, parallel, multi-shard,
  left-built join, and `--max-memory` spilled executions at every thread count and budget.
* **Static non-correlated subquery scoping.** Correlated subqueries are rejected statically at
  planning time (`ParseError::CorrelatedSubquery`) whenever a qualified path references an
  enclosing `FROM` alias not rebound in the subquery's own `FROM` clause, ensuring query
  validity never depends on runtime row contents or `LIMIT`/`EXISTS` short-circuit order.
* **Preconditions checked only by `debug_assert`**: bitmap operands of equal length, bytes 0/1
  for `pack_from_bytes`, a key per sort column for `try_push_lazy`. The model states what
  happens outside them (`not_oversized`, `packFromBytes_lowbit_spec`); all call sites satisfy
  them. The prefix sort stores row indices as u32 and would misbehave beyond 2^32 rows in one
  sort.

## 8. What is not proved

* **That the Rust code implements the model.** There is no mechanical translation from Rust to
  Lean. The link is the differential test of section 5 and the regression tests: strong
  evidence, not proof.
* **The parser and the planner.** The grammar is exercised by the differential test (every
  generated query is parsed by the real parser, and printed with minimal parentheses, so the
  grouping of operators is checked against the model's explicit trees) but not modelled;
  neither is planning.
* **What a name means.** The model's queries name each column once. Which column a name is when
  a key, an aggregate and an output column share it, where each clause looks
  (`Clause::tiers`), and which columns the rows still hold when names repeat are tested: by unit
  tests of the binder (`logical/binding/`), by transformations that must not change a result
  (`tests/planner_metamorphic/binding.rs`: reordering SELECT items, renaming tables and output
  columns), and by DuckDB as an oracle (`scripts/duckdb_diff_fuzz.py`). Not proved.
* **Language outside the differential fragment**: non-equi/cross joins,
  GROUP AS, percentiles, approximate aggregates, DateTime/Host/HttpRequest values (with them
  `CAST(… AS TIMESTAMP)` and the timestamp text of `datetime::parse_rfc3339_bytes`), object and
  array paths, and the function library beyond arithmetic and CAST remain outside the Lean model.
  Timestamp text is covered by property tests against chrono (`functions::timestamp_text_tests`),
  kernel tests against the row evaluator, and `tests/string_timestamps.rs`, which runs every
  pipeline (row, batch, parallel, parallel stdin, forced spill; JSONL and CSV) and checks errors
  at the same row.
* **Input formats and fuzzing**: JSON validation and selective parsing, SQL parsing, ELB/ALB/S3/Squid/CLF/regex
  readers, and gzip/zstd decoding are outside the Lean model. Three `cargo-fuzz` targets under `fuzz/fuzz_targets/`
  exercise parser and scanner invariants directly: `parse_query` (panic-free SQL parsing including depth bounds),
  `json_scan` (differential checking of `JsonBatchScanOperator` against the row `RecordDecoder`), and `canonical_json`
  (checking `canonical_json_bytes` against `serde_json`). Memory-safety tooling (`Miri` / `Kani`) applies only to
  narrow scalar/SWAR helpers (`padded_vec`, SWAR `find_special`, numeric helpers) because NEON/SSE intrinsics are
  unsupported by those tools.
* **Resource behaviour**: the `--max-memory` accounting, worker queues, cancellation and
  thread interleavings (the parallel pipeline is tested, not proved). For a scan of a stream
  under a budget, a model in Rust (`pipeline/progress_tests.rs`) uses the pipeline's own decision
  functions and tries every order of events of scans with up to three workers and four chunks: no
  state is left in which the scan waits for ever, and each of four rules that hung in logq's
  history hangs in the model. The model is not the code: locks and condition variables are
  modelled by hand, and scans of files, the spilling operators and the output threads are outside
  it. A deadlock in a scan of several small files was outside it too and was found by the
  differential test of section 5; a unit test now holds the rule that it broke
  (`whoever_starts_the_workers_claims_first_morsels_without_waiting`). That every reservation
  comes back at every ending of a query is tested per operator (`app/reservation_tests.rs`).
* **The plumbing of the left-side join build.** `Join.bucketJoin` names a bucket by its
  canonical key; `JoinKeyTagOperator` names it by the first left row with that key and
  `build_bucketed` gives every later left row of the key the same chain. That these name the
  same buckets, that a left-side build which does not complete is replaced by a right-side
  build of the same join, and the choice of the side from file sizes are tested
  (`batch_hash_join/build_side_tests.rs`, `tests/join_build_side.rs`, the `-left`
  pipelines of the differential test), not proved.
* **The sort's encodings and files**: the key words of `columnar_sort.rs` (only their two
  hypotheses are modelled; a randomized test compares the store with `slice::sort_by` over
  every column encoding), the run file's value codec (round-trip tests over every value
  kind), when a run is cut, and I/O errors. The model's runs are lists of rows.
* **The hypotheses of late materialization**: that the columns a `SELECT *` scan decodes agree
  with the fields of the record decoded from the same line, and that both pipelines report the
  same error for a bad line, are tested (`json_batch_scan.rs` against the row reader,
  `tests/star_execution.rs` on whole queries, and the `logq_agrees_with_the_lean_model_on_select_star`
  differential suite across mixed clean canonical and dirty non-canonical JSONL lines), not proved.
* **Output formatting**: that the batch writers produce the bytes of the row writers, and the
  ordered hand-over of formatted batches, are tested (`app.rs`, `tests/orderby_execution.rs`),
  not proved.
* **Float arithmetic values.** Orders, keys and conversions of floats are proved; the results
  of float `+ - * /` are trusted to be the correctly rounded IEEE-754 operations, which both Lean
  and Rust delegate to the hardware.

## 9. Keeping model and code in sync

When changing one of these Rust items, update the Lean definition that names it in its doc
comment, rebuild the model, and run `./scripts/verify.sh`:

| Rust | Lean |
| --- | --- |
| `Formula::evaluate_impl`, `BoundFormula::evaluate` | `Form.eval`, `evalCond` |
| `FilterStream::next` | `Form.filterConj` |
| `Formula::fold_constants`, `evaluate_constant_comparison` | `Form.fold`, `constVal` |
| `evaluate_truth` (`batch_predicate.rs`) | `Form.evalB` |
| `Relation::compare_ref`, `cmp_i64_f64`, `f64_to_exact_i64` | `Value.compareRel`, `cmpI64F64`, `f64ToExactI64` |
| `compare_values`, `type_rank` | `Value.sortCmp`, `Value.typeRank` |
| `value_less_than` | `Value.lessThan` |
| `src/functions/arithmetic.rs`, `FunctionDef::call` | `Value.arith`, `f64Rem` |
| `cast_value` (the `INT`, `FLOAT`, `VARCHAR` and `BOOLEAN` targets) | `castValue`, `f64TruncToCheckedI64` |
| `like_pattern_to_regex` | `Like.likePatternToRegex`, `Like.tokenize` |
| `AccumulatorState`, `SumState`, `DistinctKeySet`, `DistinctNumState`, `ExtremumState`, `merge_accumulator` | `Acc.step`, `Acc.merge`, `SumState.combine`, `insertDistinctKey`/`mergeDistinctKeys`, `insertDistinctVal`/`mergeDistinctVals`, `ExtremumState.merge`, `finalize` |
| `PartialAggregateState::merge` | `Group.mergeGroups` |
| `HashJoinTable`, `BatchHashJoinOperator`, `FullJoinProbeState`, `gather_bare_prefer_left`, `push_filters_below_joins`, `CrossJoinStream` | `Join.buildTable`, `Join.probeRow`, `Join.hashJoin`, `Join.fullHashJoin_eq_fullJoinSpec`, `Join.scopedRightJoin_bare_eq`, `Join.gatherBarePreferLeft_eq_merge`, `Join.join_push_left_filter_pure`, `Join.join_push_left_semifilter_fallible`, `Join.join_push_right_semifilter_fallible`, `Join.joinSpec_no_keys`, `Join.cross_push_semifilters` |
| `from::join_tables` | `Join.joinSpec_cross_assoc`, `Join.rightJoin_cross_assoc_unsound`, `Join.fullJoin_cross_assoc_unsound` |
| `JoinKeyTagOperator`, `HashJoinTable::build_bucketed`, `TableReplayStream`, `BucketJoinSource`, `join_build::bucket_join_source` | `Join.tagRow`, `Join.tagRows`, `Join.bucketTable`, `Join.bucketJoin`, `Join.bucketJoin_chunks` |
| `SemiJoinSet` (`semi_join.rs`), `evaluate_column_in_set_truth` (`batch_predicate.rs`), `Node::materialize_subqueries` | `Join.buildSemiJoinSet`, `Join.probeSemiJoin`, `Join.probeAntiJoin`, `Join.semiJoin_eq_inSubquery`, `Join.antiJoin_eq_notInSubquery`, `Join.exists_eq_limit_one` |
| `SemiJoinSet::eval_scalar`, `Expression::materialize_subqueries` (scalar subqueries) | `scalarValue`, `bindScalar`, `MultiQuery.scalarSubquery`, `bindScalar_eq_perRow` |
| `GroupedSelect::bind_clauses` (`logical/binding/grouping.rs`) | `dedup`, `dedup_groups_of_returned_keys` |
| `rewrite_count_distinct`, `push_having_below_groupby` (`logical/optimizer.rs`) | `distinctPresentKeys`, `countDistinct_eq_count_of_dedup`, `groupAcc_filter_keyPred`, `finalize_count_isInt`, `compareRel_int_numeric_ok` |
| `PartialAggregateState::finish_distinct_counts`, `MorselAggregateStream::with_distinct_counts` | `countDistinct_eq_sum_partition_counts`, `countDistinct_eq_count_of_dedup` |
| `DistinctKeySet::parallel_count_union`, `DistinctNumState::parallel_sum_int_only`, `PartialAggregateState::merge_states_parallel_distinct` | `countDistinct_partitioned_merge`, `sumDistinct_intOnly_partitioned_merge` |
| `select_discrete_percentile` (`types/accumulator/mod.rs`) | `Sort.stableSort_get_eq_ranked`, `Sort.map_fst_eq_stableSort` |
| `JoinHashIndex::build_int64`, `build_utf8`, `build_generic` (`batch_hash_join/index.rs`) | `Join.prepend_chains` |
| `BatchUnionOperator`, `RightRowBag`, `BatchSetFilterOperator` | `SetOp.unionAll`, `SetOp.intersectAll`, `SetOp.intersectDistinct`, `SetOp.exceptAll`, `SetOp.exceptDistinct` |
| `compare_records`, `BoundedTopN`, `PrefixSortEncoder::sort`, `BatchOffsetOperator`, `OffsetStream` | `Sort.compareRecords`, `Sort.topN`, `Sort.topN_offset_eq`, `Sort.prefixSort`, `prefixKey64_exact_interior`, `scanRows_offset_prefix` |
| `ColumnTopN::push_batch`, `ColumnTopN::merge`, `ColumnTopN::spill_to_runs`, `MorselTopNStream` | `Sort.topNPush`, `Sort.topNAccepts`, `Sort.topN_eq_take`, `Sort.topN_worker_heaps`, `Sort.topNSpillToRuns_eq_take`, `Sort.topNSpillToRuns_passes` |
| `Node::try_star_stream`, `JsonProjection::with_line`, `star_scan::decode_row` | `Sort.lateFilter`, `Sort.lateSort`, `Sort.lateTopN`, `Sort.lateFilterSort`, `Sort.lateFilterTopN` |
| `RowStore::sorted_order`, `BatchOrderByOperator::spill`, `sort_records`, `SpilledRuns::into_merge`, `Merger` | `Sort.sortedRun_eq_stableSort`, `Sort.kWayMerge`, `Sort.MergePasses`, `Sort.externalSort`, `Sort.selectMin` |
| `encode_number`, `encode_value` | `IEEE.encodeNumber64`, `IEEE.numericSlot` |
| `finish_float`, `skip_number` (`json_tokenizer.rs`, `star_scan.rs`) | `IEEE.clinger_pow10_exact_mantissa`, `IEEE.skipNumber_int_18_lt_i64_max`, `IEEE.skipNumber_float_300_lt_f64_max` |
| `RegexPrefilter::keep` (`regex_batch_scan.rs`) | `Form.prefilterKeep`, `Form.filterConj_prefilter_prefix`, `Form.filterConj_prefilter_all` |
| `aligned_range`, `FileRangeReader` (`pipeline/source.rs`) | `Split.alignedRange`, `Split.alignedRange_partition_concat`, `Split.alignedRange_nonempty_boundaries` |
| `Bitmap`, `SelectionVector`, `kernels.rs` | `Bitmap.Bitmap`, `Bitmap.SelectionVector`, `Bitmap.filter*`, `Bitmap.sumI64Selected` |

A change of semantics that the differential test exercises makes it fail until the model is
updated; a change of an optimized algorithm should come with the corresponding equivalence
theorem.
