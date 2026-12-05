# Lean 4 model and proofs

A model of logq's query semantics in Lean 4, proofs of its correctness properties, and an
executable reference interpreter that the Rust engine is compared against on every pipeline.
Core Lean only (no Mathlib, no network dependencies); the toolchain is pinned in
[`lean-toolchain`](lean-toolchain).

What is proved, what is only tested, and how the Rust code is connected to this model is
explained in [`docs/verification.md`](../docs/verification.md).

```bash
lake build                                   # checks every proof, runs the axiom audit, builds logq-model
.lake/build/bin/logq-model cases.txt         # runs queries through the reference interpreter
```

A clean build takes about ten seconds. From the repository
root, `./scripts/verify.sh` builds this project and then runs the Rust test suite with the
differential test required rather than optional.

## Files

| File | Contents |
| --- | --- |
| `Logq/Truth.lean` | Three-valued logic over `Option Bool` as the Rust `match` arms compute it: commutativity, associativity, De Morgan, distributivity, absorption, and `passes_and3` (a conjunction may be split into successive filters). |
| `Logq/Formula.lean` | Predicate evaluation with errors and short-circuiting (`Formula::evaluate_impl`); the row filter over flattened conjuncts (`filterConj_flattenAnd`) and the counterexamples to the previous filter (`filterConjOld_hides_error`, `filterConjOld_order_matters`); constant folding (`fold_invariant`, `eval_fold_ok`, `eval_fold_of_ok`, `fold_hides_error`); the bitmap evaluator of `batch_predicate.rs` (`evalB_spec`, `evalB_yes`). |
| `Logq/Value.lean` | Runtime values with f32 bit patterns; equality as Rust's `PartialEq`; `compare_ref` with exact Int/Float comparison (`compareRel_eq_sortCmp`, `compareRel_lt_trans`) and the previous rounding comparison (`compareOld_not_transitive`); the ORDER BY order `compare_values`; checked Int32 arithmetic with NULL/MISSING propagation. |
| `Logq/Aggregate.lean` | `AccumulatorState` for COUNT(*), COUNT, SUM, AVG, MIN, MAX; the merge of worker-local partial states (`foldAcc_append`); NULL/MISSING policies; why MIN/MAX are not merged (`minMerge_not_sequential`); grouping. |
| `Logq/GroupMerge.lean` | Parallel GROUP BY: grouping `xs ++ ys` is merging the groupings of `xs` and `ys` (`groupAcc_append`), so merging the chunk states of any split in task order — starting from the first chunk's state, as the consumer does — is sequential grouping, with the same groups, representative key values, accumulators, first-occurrence order and error (`groupAcc_chunks`, `groupAcc_chunks_cons`). The same holds when keys are split into partitions that are merged separately and the chunk states are then walked in task order to restore the order of first occurrence (`groupAcc_chunks_partitioned`). |
| `Logq/Distinct.lean` | Parallel DISTINCT: DISTINCT is the representatives of grouping by the whole row with no aggregates (`dedup_eq_groupAcc`), so merging the chunk groupings of any split in task order gives DISTINCT of the whole input, with the same rows in the same order (`dedup_chunks`). |
| `Logq/Like.lean` | SQL LIKE (SQL:2016 §8.5), an O(\|s\|·\|p\|) matcher proved sound and complete (`likeMatch_iff`), the character-exact regex text emitted by `like_pattern_to_regex` (`readRegex_likePatternToRegex`) and its language with and without `(?s)` (`regex_dotAll_iff`, `regex_default_counterexample`). |
| `Logq/Sort.lean` | Lawful comparators and their lexicographic/DESC/ordinal compositions; stable sort; bounded top-N equals `take k` of the stable sort (`topN_eq_take`), also with lazy materialisation (`topNLazy_eq_take`); the prefix sort equals the stable sort for any threshold (`prefixSort_eq_stableSort`, `strategies_agree`); the external merge sort — consecutive chunks sorted into runs, the runs merged k ways with the lowest run index winning ties, in any number of passes and with any (even unstable) run sorter — equals the stable sort of the whole input (`kWayMerge_eq_stableSort`, `kWayMerge_multiPass`, `externalSort_eq_stableSort`), and its `(head key, run index)` heap root is the list-based selection (`kWayMerge_heap_unique`). Late materialization of `SELECT *`: filtering, sorting or taking the top k of the scanned rows and decoding afterwards equals decoding every line first (`lateFilterSort`, `lateFilterTopN`). |
| `Logq/IEEE.lean` | IEEE-754 binary formats from bit patterns: `encode_number`'s key order is `OrderedFloat::cmp` (`compare_encodeKey`, `compare_encodeNumber64`); `i32 as f64` and `f32 as f64` are exact (`decode_ofInt32`, `decode_widen`); whole numeric sort slots compare bytewise exactly as `compare_values` (`lexCmp_numericSlot`). |
| `Logq/ValueIEEE.lean` | The interpreter's float order is `OrderedFloat<f32>::cmp`: the bit fields of `Value` are those of `IEEE` (`f32Exp_eq`, `f32Sign_eq`, …), and comparing `f32Scaled` keys is `specCmp32` (`cmpKey_f32Scaled`), so float equality is `OrderedFloat` equality (`eqv_float_iff`). |
| `Logq/Bitmap.lean` | Word-level `Bitmap`, `SelectionVector` and the byte kernels against their Boolean-list meaning, under the tail-bit invariant `WF` (`and_spec`, `not_spec`, `countOnes_spec`, `pack_unpack`, `sumI32Selected_no_overflow`, …), and the exact behaviour outside it (`not_oversized`). |
| `Logq/Kernel.lean` | Column kernels of computed projections (`src/execution/batch_kernels.rs`): evaluating subexpressions one after another over the rows before the first failure found so far stops where row-by-row evaluation stops (`frontier_eq_rowMajor`, `advance_advance`); conditions on the bitmap evaluator with a row-order fallback (`truthColumn_spec`); `CASE` on selection masks (`caseColumn_spec`); and the checked `Int64` kernel against `Value.arith` (`arithColumn_spec`). |
| `Logq/Query.lean` | The reference interpreter of the differential test: scans, WHERE (folded, then evaluated by `Form.eval`: `evalCond_eq_eval`, `whereTruth_of_ok`), DISTINCT, GROUP BY with f64 accumulators, ORDER BY by the stable sort, demand-driven LIMIT (`scanRows_prefix`, `runQuery_limit_zero`). |
| `Logq/Audit.lean` | Build-time check that the headline theorems use only `propext`, `Classical.choice` and `Quot.sound`. |
| `Main.lean` | `logq-model`: reads a table and queries (S-expressions) and prints the interpreter's answers. |

## Input format of `logq-model`

One JSONL record per `row` line, then any number of queries; strings are UTF-8 bytes in hex,
floats are f32 bit patterns:

```text
(row (k (i 1)) (x (f 3fc00000)) (s (s 610a62)) (b (b 1)))
(row (k null))
(query (scan 0 (proj (c0 (col x))) (where (cmp gt (col x) (lit (i 1)))) (order (c0 desc)) (limit 3)))
(query (agg (keys k) (aggs (n countstar) (t sum (col x))) (where) (order) (limit)))
```

The full grammar is in the header of [`Main.lean`](Main.lean).
[`tests/lean_differential.rs`](../tests/lean_differential.rs) generates such files, runs the
model and the logq CLI on the row, batch and parallel pipelines, and compares the answers.
