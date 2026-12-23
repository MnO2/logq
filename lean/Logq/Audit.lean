import Lean
import Logq.Truth
import Logq.Formula
import Logq.Value
import Logq.Aggregate
import Logq.GroupMerge
import Logq.Distinct
import Logq.Join
import Logq.SetOp
import Logq.Query
import Logq.Like
import Logq.Sort
import Logq.Bitmap
import Logq.IEEE
import Logq.ValueIEEE
import Logq.Kernel
import Logq.Split
import Logq.MultiQuery

/-!
# Axiom audit

`lake build` fails here if any headline theorem depends on an axiom other than Lean's three
standard ones (`propext`, `Classical.choice`, `Quot.sound`); in particular, none of them may
depend on `sorry` or on `native_decide` (which adds `Lean.ofReduceBool`).
-/

open Lean Elab Command

private def standardAxioms : List Name := [``propext, ``Classical.choice, ``Quot.sound]

/-- Fails unless every listed theorem depends only on the standard axioms. -/
elab "assert_standard_axioms " ids:ident+ : command => do
  let mut checked : Nat := 0
  for id in ids do
    let name ← liftCoreM <| realizeGlobalConstNoOverloadWithInfo id
    let axioms ← collectAxioms name
    let bad := axioms.filter fun a => !standardAxioms.contains a
    unless bad.isEmpty do
      throwErrorAt id "{name} depends on non-standard axioms: {bad}"
    checked := checked + 1
  logInfo m!"{checked} theorems checked: standard axioms only"

open Logq

-- Three-valued logic.
assert_standard_axioms Truth.and3_comm Truth.and3_assoc Truth.or3_comm Truth.or3_assoc
  Truth.not3_not3 Truth.not3_and3 Truth.not3_or3 Truth.and3_or3 Truth.and3_or3_self
  Truth.passes_and3 Truth.or3_eq_false Truth.passes_not3

-- Predicate evaluation: row filter, constant folding, bitmaps, safe reordering/splitting, regex prefilter pushdown.
assert_standard_axioms Form.filterConj_flattenAnd Form.filterConj_assoc Form.filterConjOld_hides_error
  Form.filterConjOld_order_matters Form.eval_fold Form.fold_invariant Form.eval_fold_of_ok Form.eval_fold_ok
  Form.foldOld_hides_error Form.evalB_spec Form.evalB_yes Form.eval_and_swap_of_errorFree
  Form.eval_and_split_of_errorFree Form.eval_and_short_circuit_of_false
  Form.eval_and_split_of_twoValued Form.filterConj_prefilter_prefix Form.filterConj_prefilter_all

-- Values: exact Int64/Float64 comparison, unified numeric equality, ORDER BY order, O(1) Rust helpers.
assert_standard_axioms cmpNumKey_eq_iff cmpNumKey_swap cmpNumKey_le_trans cmpNumKey_lt_trans
  Value.gkey_coerceMissingToNull
  eqv_iff_sortCmp_eq compareRel_lt_trans compareRel_eq_sortCmp compareOld_not_transitive
  compareRel_absent compareRel_eq_ok compareRel_int_numeric_ok f64TruncToCheckedI64_inI64 f64ToExactI64_iff cmpI64F64_eq
  arith_missing arith_int_add arith_div_zero arith_div_overflow
  arith_mod_zero arith_mod_min_neg1 inI64_tmod arith_mod_no_overflow neg_int_min
  sortCmpDir_refl sortCmpDir_swap
  strCmp_swap strCmp_le_trans strCmp_lt_trans strCmp_eq_iff lessThan_min_assoc lessThan_max_assoc

-- Aggregation and merging of partial states (including exact integer-only SUM, family-partitioned MIN/MAX, FIRST/LAST, DISTINCT aggregates).
assert_standard_axioms intOps_lawful exactSumOps_lawful exactSumOps_comm
  SumState.combine_empty SumState.combine_addInt
  SumState.combine_addF64 Acc.merge_step Acc.merge_step_error Acc.foldAcc_from
  Acc.foldAcc_append Acc.step_absent Acc.foldAcc_countStar Acc.foldAcc_count Acc.foldAcc_sum_absent
  Acc.foldAcc_sum_intOnly_append Acc.foldAcc_min_finalize Acc.foldAcc_max_finalize
  insertDistinctKey_mergeDistinctKeys insertDistinctVal_mergeDistinctVals
  Acc.foldAcc_countDistinct_append Acc.foldAcc_sumDistinct_append Acc.foldAcc_avgDistinct_append
  ExtremumState.wf_step ExtremumState.wf_merge ExtremumState.merge_step
  ExtremumState.finalize_fold_eq_seq minMerge_not_sequential gkey_eq_iff

-- Parallel grouping: merging worker states in task order is sequential grouping, plus verified HAVING pushdown.
assert_standard_axioms groupAcc_append groupAcc_chunks groupAcc_chunks_cons groupAcc_append_chunks
  groupAcc_distinct Group.mergeGroups_nil_left
  Acc.step_total Group.stepAll_total Group.insertRow_total
  Group.insertRow_filter_keyPred_false Group.insertRow_filter_keyPred_true groupAcc_filter_keyPred

-- Parallel DISTINCT, partitioned hash-spill DISTINCT, and DISTINCT over a grouping that returns its keys.
assert_standard_axioms dedup_eq_groupAcc dedup_groups_of_returned_keys dedup_chunks
  dedupAfterKeys_filter_comm spillDistinct_eq_dedup

-- Hash join, morsel-parallel probing, and optimizer filter pushdown.
assert_standard_axioms Join.lookupTable_buildTable Join.probeRow_eq_joinRowSpec
  Join.hashJoin_eq_joinSpec Join.hashJoin_chunks Join.probeRow_absent_inner
  Join.probeRow_absent_left Join.hashJoin_inner_empty_right Join.join_push_left_filter_pure
  Join.join_push_left_filter_left_pure Join.join_push_right_filter_pure
  Join.join_push_right_filter_left_unsound Join.join_push_left_semifilter_fallible
  Join.join_push_right_semifilter_fallible

-- A filter above a cross join: an inner join without keys, whose inputs can be filtered. A comma before a
-- join: from left to right for an inner and a left join, not for a right one.
assert_standard_axioms Join.filterList_append Join.joinSpec_no_keys Join.cross_push_filters
  Join.cross_push_semifilters Join.joinSpec_cross_assoc Join.rightJoin_cross_assoc_unsound

-- Join build side: the build-left join keeps the nested-loop order; swapping the inputs does not.
assert_standard_axioms Join.lookupTable_bucketTable Join.lookupTable_bucketTable_tagRows
  Join.bucketJoin_eq_joinSpec Join.bucketJoin_chunks Join.tagRows_chunks Join.tagRows_length_le
  Join.keysMatch_comm
  Join.joinSpec_inner_pure Join.flatMap_filter_swap_perm Join.joinSpec_swap_perm
  Join.joinSpec_swap_count Join.swap_changes_order Join.swap_changes_first

-- Semi-join / anti-join (`[NOT] IN (SELECT ...)`) and `EXISTS` short-circuiting, Grace Hash Join external spill,
-- scoped column resolution (`ColumnScope`), and 3-table chained joins.
assert_standard_axioms Join.semiJoin_eq_inSubquery Join.antiJoin_eq_notInSubquery
  Join.antiJoin_naive_null_counterexample Join.exists_eq_limit_one
  Join.lexPairCmp_lawful Join.sortByLexPair_eq_of_perm_strict Join.graceHashJoin_eq_joinSpec
  Join.scopedJoin_preserves_left_alias Join.scopedJoin_bare_right_shadows
  Join.scopedJoin_qualifiedOnly_never_shadows_bare Join.scopedRightJoin_bare_eq
  Join.scopedRightJoin_qualified_eq Join.gatherBarePreferLeft_eq_merge
  Join.gatherBareLeftJoin_eq_merge Join.gatherBareFullUnmatchedLeft_eq_merge
  Join.fullHashJoin_eq_fullJoinSpec Join.join_push_left_filter_full_unsound
  Join.join_push_right_filter_full_unsound Join.fullJoin_cross_assoc_unsound
  Join.chainedHashJoin_eq_chainedJoinSpec
  Join.chainedHashJoin_chunks Join.chainedJoin_eq_materialized_of_ok Join.prepend_chains

-- Scalar subqueries (`(SELECT …)` as a value): evaluated once, NULL without a row, an error for a
-- second row or a result without exactly one column.
assert_standard_axioms Logq.scalarValue_no_row Logq.scalarValue_two_rows Logq.scalarValue_columns
  Logq.bindScalar_eq_perRow

-- `COUNT(DISTINCT x)` planned as two groupings (`rewrite_count_distinct`), and partitioned
-- parallel merge of worker-local distinct sets (`DistinctKeySet`, integer-only `DistinctNumState`).
assert_standard_axioms Logq.countDistinct_eq_count_of_dedup Logq.countDistinct_eq_sum_partition_counts
  Logq.countDistinct_partitioned_merge Logq.sumDistinct_intOnly_partitioned_merge

-- `PERCENTILE_DISC` by selection under (value, input position).
assert_standard_axioms Sort.stableSort_get_eq_ranked

-- Set operations: UNION, INTERSECT, EXCEPT (batch streaming, multiplicities, partitioned hash spill,
-- LIMIT pushdown, outer ORDER BY/LIMIT, and SQL INTERSECT precedence).
assert_standard_axioms SetOp.unionAll_chunks SetOp.intersect_batch_chunks SetOp.except_batch_chunks
  SetOp.intersect_all_count SetOp.intersect_distinct_count SetOp.except_all_count
  SetOp.except_distinct_count SetOp.except_distinct_spec
  SetOp.partitionedIntersect_eq_intersect SetOp.partitionedExcept_eq_except
  SetOp.unionAll_take_pushdown SetOp.unionAll_offset_limit_pushdown
  SetOp.union_distinct_take_pushdown_unsound
  SetOp.unionAll_take_rightOnly_ne_outer SetOp.union_intersect_precedence_differs
  SetOp.orderedSetOp_limit_zero

-- Partitioned parallel merging, fused per-segment / per-partition lazy top-N pruning, and partitioned hash-spill GROUP BY.
assert_standard_axioms groupAcc_chunks_partitioned Group.restore_partMerge Group.partMerge_eq
  Group.filter_mergeSpec Group.restore_foldl Group.restoreSegments_flatten topN_partitioned_groupAcc
  topN_mergePartition_groupAcc sortBySeq_eq_of_perm_strict Group.firstSeqIn_strict_of_groupAcc
  Group.partMerge_repartition spillGroupBy_eq_groupAcc

-- The interpreter's float order is OrderedFloat<f64> and Int64/Float64 prefix-sort is sound.
assert_standard_axioms f64Exp_eq f64Frac_eq f64Sign_eq f64IsNaN_eq f64IsInf_eq f64Mag_eq
  toXVal_f64NumKey cmpNumKey_f64NumKey eqv_float_iff eqv_int_float_iff
  f64InI64Range_iff_specCmp f64NumKey_intToF64 intToF64_exact
  prefixKey64_monotone prefixKey64_exact_interior

-- The reference interpreter, ORDER BY input keys, HAVING hidden-aggregate rewrite, pushdown counterexamples,
-- and nested JSON pruning.
assert_standard_axioms evalCond_eq_eval evalCond_isNull_absent constVal_sound whereTruth_of_ok
  scanRows_prefix scanRows_offset_prefix runQuery_limit_zero
  runQuery_orderInput
  finalize_count_isInt having_hiddenAgg_rewrite having_pushdown_ungrouped_unsound
  having_pushdown_sum_error_unsound having_pushdown_isMissing_unsound
  pruneJson_all_id pruneJson_lookup_eq decodePruned_isSome_iff decodePruned_lookup_eq
  streamFlat_eq_rawLookupPath decodeFlatLeaf_eq_decodeFull

-- LIKE.
assert_standard_axioms Like.likeMatch_iff Like.regex_dotAll_iff Like.regex_default_iff
  Like.regex_default_counterexample Like.regexMatch_sound Like.like_any Like.like_lits_iff
  Like.like_prefix_iff Like.like_suffix_iff Like.like_infix_iff Like.like_replicate_one_iff
  Like.like_collapse_any_iff Like.readRegex_likePatternToRegex Like.likeString_iff
  Like.likeString_iff_regex_dotAll Like.likeString_iff_regex_default

-- ORDER BY: comparators, stable sort, top-N, per-task top-N merging, prefix sort.
assert_standard_axioms Sort.Lawful.desc Sort.Lawful.then Sort.Lawful.lex Sort.Lawful.ranked
  Sort.compareRecords_lawful Sort.rankedCmp_eq_iff Sort.rankedCmp_lt_or_gt Sort.stableSort_perm
  Sort.stableSort_sorted Sort.stableSort_filter_tied Sort.stableSort_eq_map_ranked
  Sort.eq_of_perm_of_sorted Sort.map_fst_eq_stableSort Sort.popMax_unique Sort.topN_eq_take
  Sort.map_fst_stableSort_of_tie_monotone Sort.topN_merge Sort.topN_idem Sort.topN_flatten
  Sort.topN_partition_prune Sort.topN_worker_heaps
  Sort.rankedCmp_lt_iff_of_lt Sort.topNAcceptsLazy_eq Sort.topNLazy_eq_take Sort.bytesCmp_complement
  Sort.PrefixKey.Sound.desc Sort.phase2Cmp_eq Sort.prefixSort_eq_stableSort
  Sort.prefixSort_eq_directSort Sort.strategies_agree

-- External merge sort: k-way merge of sorted runs is the stable sort, and mid-stream ColumnTopN spill is exact.
assert_standard_axioms Sort.stableSort_cons_min Sort.stableSort_flatten_map_stableSort
  Sort.selectMin_spec Sort.kWayMerge_eq_stableSort_of_sorted Sort.kWayMerge_eq_stableSort
  Sort.kWayMerge_pass Sort.kWayMerge_multiPass Sort.kWayMerge_passes Sort.sortedRun_eq_stableSort
  Sort.externalSort_eq_stableSort Sort.externalSort_passes Sort.topNSpillToRuns_eq_take
  Sort.topNSpillToRuns_passes Sort.kWayMerge_heap_unique

-- Late materialization: filtering, sorting and top-N before decoding the records of SELECT *, plus OFFSET.
assert_standard_axioms Sort.lateFilter Sort.lateSort Sort.lateTopN Sort.lateFilterSort
  Sort.lateFilterTopN Sort.topN_offset_eq Sort.topN_offset_zero

-- Bitmaps, selection vectors and byte kernels.
assert_standard_axioms Bitmap.Bitmap.allSet_spec Bitmap.Bitmap.allUnset_spec Bitmap.Bitmap.allSet_zero
  Bitmap.Bitmap.allSet_mul64 Bitmap.Bitmap.isSet_spec Bitmap.Bitmap.set_spec Bitmap.Bitmap.unset_spec
  Bitmap.Bitmap.and_spec Bitmap.Bitmap.or_spec Bitmap.Bitmap.andInplace_spec Bitmap.Bitmap.not_spec
  Bitmap.Bitmap.not_oversized Bitmap.Bitmap.countOnes_spec Bitmap.Bitmap.any_spec
  Bitmap.Bitmap.unpackToBytes_spec Bitmap.Bitmap.packFromBytes_spec
  Bitmap.Bitmap.packFromBytes_lowbit_spec Bitmap.Bitmap.pack_unpack Bitmap.Bitmap.unpack_pack
  Bitmap.SelectionVector.anyActive_spec Bitmap.SelectionVector.countActive_spec
  Bitmap.SelectionVector.toBitmap_spec Bitmap.SelectionVector.isActive_spec
  Bitmap.filterGeI64ToBitmap_spec Bitmap.filterEqI64ToBitmap_spec Bitmap.filterI64_spec
  Bitmap.filterCmpF64_spec Bitmap.sumI64Selected_spec Bitmap.sumI64Selected_no_overflow
  Bitmap.countSelected_spec

-- IEEE-754 order keys, exact conversions, and fast decimal parser bounds (`finish_float`, `skip_number`).
assert_standard_axioms IEEE.magOf_lt_magOf IEEE.compare_encodeKey IEEE.specCmp_self IEEE.specCmp_swap
  IEEE.specCmp_trans_lt IEEE.specCmp_trans_le IEEE.encodeKey_eq_iff IEEE.orderedCmp_eq_specCmp
  IEEE.toNat_encodeNumber64 IEEE.compare_encodeNumber64 IEEE.toNat_encodeNumber32
  IEEE.compare_encodeNumber32 IEEE.decode_ofInt32 IEEE.specCmp64_ofInt32 IEEE.decode_widen
  IEEE.specCmp64_widen IEEE.specCmp64_ofInt32_widen IEEE.specCmp64_ofInt32_widen_real
  IEEE.realValue_pack IEEE.realValue_ofInt32 IEEE.realValue_widen IEEE.compare_prefixKey
  IEEE.prefixKey_eq_iff IEEE.compareValues_self IEEE.compareValues_swap IEEE.compareValues_trans_lt
  IEEE.compareValues_trans_le IEEE.lexCmp_numericSlot IEEE.clinger_pow10_exact_mantissa
  IEEE.skipNumber_int_18_lt_i64_max IEEE.skipNumber_float_300_lt_f64_max

-- Newline-aligned parallel file range partitioning (`FileRangeReader::aligned_range`).
assert_standard_axioms Split.alignedSlice_eq_nextLineStart Split.alignedRange_partition_concat
  Split.alignedRange_nonempty_boundaries

-- Column kernels of computed projections: error frontier, conditions, CASE, checked Int64 arithmetic,
-- DictUtf8 pushdown, columnar CAST, and disjoint branch merging.
assert_standard_axioms Kernel.firstFail_spec Kernel.advance_advance Kernel.frontier_eq_rowMajor
  Kernel.truthColumn_spec Kernel.caseColumn_spec Kernel.arith_cell Kernel.arithColumn_spec
  Kernel.dictMap_eq_utf8Map Kernel.castColumn_spec Kernel.mergeBranches_spec
  Kernel.mergePieces_disjoint_perm
