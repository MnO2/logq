//! The probe operator: a left batch against the shared table, with the residual and the
//! `LEFT` join's unmatched rows.

use super::*;
use crate::common::types::Variables;
use crate::execution::batch::{
    BATCH_SIZE, BatchSchema, BatchStream, ColumnBatch, ColumnScope, ColumnType, DeferredError, ResolvedColumn,
    TypedColumn, resolve_column_path_detail,
};
use crate::execution::batch_predicate::evaluate_batch_predicate_in_row_order_scoped;
use crate::execution::field_analysis::ScopedProjections;
use crate::execution::grace_join::GraceErrorState;
use crate::execution::plan_trace::{CapturedPlan, PlanChild, join_plan_children};
use crate::execution::types::{Formula, LogicalJoinType, Relation, StreamError, StreamResult};
use crate::functions::FunctionRegistry;
use crate::simd::selection::SelectionVector;
use crate::syntax::ast::PathExpr;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex};

/// Shared match-tracking state for morsel-parallel `FULL OUTER JOIN` probing.
///
/// Each probe worker records matched right-table row indices lock-free (`AtomicBool`) and its
/// earliest active left row's column-presence mask keyed by `morsel_id`. Only after ALL probe
/// morsels complete without error does a single [`FullJoinUnmatchedRightStream`] emit unmatched
/// right rows in build-table input order.
pub(crate) struct FullJoinProbeState {
    right_matched: Vec<AtomicBool>,
    first_left_row: Mutex<Option<(usize, Vec<bool>)>>,
}

impl FullJoinProbeState {
    pub(crate) fn new(right_rows: usize) -> Self {
        Self {
            right_matched: (0..right_rows).map(|_| AtomicBool::new(false)).collect(),
            first_left_row: Mutex::new(None),
        }
    }

    #[inline]
    pub(crate) fn mark_right_matched(&self, right_idx: usize) {
        let slot = &self.right_matched[right_idx];
        if !slot.load(AtomicOrdering::Relaxed) {
            slot.store(true, AtomicOrdering::Relaxed);
        }
    }

    pub(crate) fn record_first_left_row(&self, morsel_id: usize, present: Vec<bool>) {
        let mut guard = self.first_left_row.lock().unwrap_or_else(|e| e.into_inner());
        if guard.as_ref().is_none_or(|(prev, _)| morsel_id < *prev) {
            *guard = Some((morsel_id, present));
        }
    }
}

/// Emits unmatched right-side rows for a parallel `FULL OUTER JOIN` in exact build-table input
/// order after all probe workers have completed cleanly.
pub(crate) struct FullJoinUnmatchedRightStream {
    table: Arc<HashJoinTable>,
    plan: JoinOutputPlan,
    state: Arc<FullJoinProbeState>,
    cursor: usize,
    left_meta: Option<(bool, Vec<bool>)>,
}

impl FullJoinUnmatchedRightStream {
    pub(crate) fn new(table: Arc<HashJoinTable>, plan: JoinOutputPlan, state: Arc<FullJoinProbeState>) -> Self {
        Self {
            table,
            plan,
            state,
            cursor: 0,
            left_meta: None,
        }
    }
}

impl BatchStream for FullJoinUnmatchedRightStream {
    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        let (left_saw_any_row, left_first_row_present) = self.left_meta.get_or_insert_with(|| {
            let guard = self.state.first_left_row.lock().unwrap_or_else(|e| e.into_inner());
            match guard.as_ref() {
                Some((_, present)) => (true, present.clone()),
                None => (false, Vec::new()),
            }
        });
        let mut unmatched = Vec::new();
        while self.cursor < self.table.rows && unmatched.len() < BATCH_SIZE {
            let idx = self.cursor;
            self.cursor += 1;
            if !self.state.right_matched[idx].load(AtomicOrdering::Acquire) {
                unmatched.push(idx as u32);
            }
        }
        if unmatched.is_empty() {
            Ok(None)
        } else {
            Ok(Some(materialize_unmatched_right_from(
                &self.table,
                &self.plan,
                *left_saw_any_row,
                left_first_row_present,
                &unmatched,
            )))
        }
    }

    fn schema(&self) -> &BatchSchema {
        &self.plan.schema
    }

    fn scopes(&self) -> &[ColumnScope] {
        &self.plan.scopes
    }

    fn close(&self) {}
}

fn materialize_unmatched_right_from(
    table: &HashJoinTable,
    plan: &JoinOutputPlan,
    left_saw_any_row: bool,
    left_first_row_present: &[bool],
    right_slice: &[u32],
) -> ColumnBatch {
    let n = right_slice.len();
    let mut out_cols = Vec::with_capacity(plan.schema.names.len());
    for lspec in &plan.left_specs {
        let is_null = lspec.null_when_unmatched
            && left_saw_any_row
            && left_first_row_present.get(lspec.left_col).copied().unwrap_or(false);
        out_cols.push(TypedColumn::all_absent(&lspec.col_type, n, is_null));
    }
    for rspec in &plan.right_specs {
        let build_col = &table.columns[rspec.right_col];
        let col = if let Some(left_fb_idx) = rspec.left_bare_fallback {
            let left_unmatched_null =
                left_saw_any_row && left_first_row_present.get(left_fb_idx).copied().unwrap_or(false);
            build_col.gather_bare_unmatched_left(right_slice, left_unmatched_null)
        } else {
            build_col.gather(right_slice, UnmatchedFill::Missing)
        };
        out_cols.push(col);
    }
    ColumnBatch {
        columns: out_cols,
        names: plan.schema.names.clone(),
        selection: SelectionVector::All,
        len: n,
    }
}

#[derive(Clone)]
pub(super) struct LeftOutputCol {
    pub(super) left_col: usize,
    pub(super) col_type: ColumnType,
    /// If true (`BareOnly` slot), unmatched right rows fill with `NULL` when
    /// `left_first_row_present[left_col]` is true (else `MISSING`).
    /// If false (`QualifiedOnly` slot), unmatched right rows always fill with `MISSING`.
    pub(super) null_when_unmatched: bool,
}

#[derive(Clone)]
pub(super) struct RightOutputCol {
    pub(super) right_col: usize,
    pub(super) unmatched: UnmatchedFill,
    pub(super) left_bare_fallback: Option<usize>,
    pub(super) unmatched_null: bool,
    /// When true (`LogicalJoinType::Right`, where original `a RIGHT JOIN b` was swapped to
    /// `left = b, right = a`), `left` shadows `right` on bare names even when `right` is present
    /// or `NULL`-padded.
    pub(super) prefer_left_bare: bool,
}

#[derive(Clone)]
pub(crate) struct JoinOutputPlan {
    pub(crate) schema: BatchSchema,
    pub(crate) scopes: Vec<ColumnScope>,
    pub(super) left_specs: Vec<LeftOutputCol>,
    pub(super) right_specs: Vec<RightOutputCol>,
    pub(super) residual_names: Vec<String>,
    pub(super) residual_scopes: Vec<ColumnScope>,
    pub(super) residual_right_specs: Vec<RightOutputCol>,
}

/// Vectorized probe operator for `INNER`, `LEFT`, `RIGHT`, and `FULL OUTER` hash joins over an
/// immutable `Arc<HashJoinTable>`. Safe to instantiate independently in every morsel worker thread
/// for `INNER`, `LEFT`, and `RIGHT`.
pub(crate) struct BatchHashJoinOperator {
    left: Box<dyn BatchStream>,
    table: Arc<HashJoinTable>,
    left_key_fields: Vec<PathExpr>,
    resolved_left_keys: Vec<Option<ResolvedColumn>>,
    residual: Option<Formula>,
    join_type: LogicalJoinType,
    variables: Variables,
    registry: Arc<FunctionRegistry>,
    plan: JoinOutputPlan,
    /// Pending output batches when a 1-to-many probe produces > BATCH_SIZE rows.
    pending: VecDeque<ColumnBatch>,
    /// Reusable scratch vectors avoiding per-batch allocations.
    left_indices: Vec<u32>,
    right_indices: Vec<u32>,
    key_buf: Vec<u8>,
    /// Rows of `left` read before the batch being probed ([`JoinHashIndex::ByProbeRow`]).
    probe_base: usize,
    failed: DeferredError,
    /// Per-right-row matched flags for sequential `FULL OUTER JOIN` (`table.rows` long when `Full`).
    right_matched: Vec<bool>,
    /// Shared match-tracking state for morsel-parallel `FULL OUTER JOIN` probing (`(state, morsel_id)`).
    parallel_full: Option<(Arc<FullJoinProbeState>, usize)>,
    right_unmatched_cursor: usize,
    left_exhausted: bool,
    left_saw_any_row: bool,
    left_first_row_present: Vec<bool>,
    /// When true (Grace Hash Join partition probe), `left_saw_any_row` and
    /// `left_first_row_present` reflect the global left input rather than the local partition.
    left_meta_fixed: bool,
    /// Optional hidden column index carrying global `left_seq` during Grace Hash Join probing.
    grace_seq_col: Option<usize>,
    /// Optional hidden column index carrying global `right_seq` inside `self.table.columns`.
    grace_right_table_col: Option<usize>,
    /// Global `(left_seq, right_seq)` of the probe pair whose residual predicate failed (Grace Hash Join).
    last_failed_left_seq: Option<u64>,
    last_failed_right_seq: Option<u32>,
    /// When true, retain and evaluate `residual` on absent-key (`UNKNOWN`) pairs whose remaining
    /// equi-keys are not definitely `FALSE`, preserving `UNKNOWN AND err` without emitting matches.
    check_absent_key_errors: bool,
    right_key_fields: Vec<PathExpr>,
    resolved_right_keys: Vec<Option<ResolvedColumn>>,
    /// Lazily cached non-absent value summaries (type masks + integer bounds) for
    /// `self.table.columns`, populated only when `check_absent_key_errors` actually encounters a
    /// `NULL`/`MISSING` equi-key.
    right_value_summaries: Option<Vec<crate::execution::batch::value_type_mask::ValueSummary>>,
    /// Captured execution plan of the drained build-side stream for `EXPLAIN --analyze`.
    right_plan: Option<CapturedPlan>,
}

/// Shared probe specification for [`BatchHashJoinOperator`], [`BucketJoinSource`], and
/// [`GraceHashJoinOperator`].
pub(crate) struct JoinProbeSpec<'a> {
    pub(crate) left_key_fields: Vec<PathExpr>,
    pub(crate) residual: Option<Formula>,
    pub(crate) join_type: LogicalJoinType,
    pub(crate) projections: Option<&'a ScopedProjections>,
    pub(crate) variables: Variables,
    pub(crate) registry: Arc<FunctionRegistry>,
}

impl BatchHashJoinOperator {
    pub(crate) fn new(left: Box<dyn BatchStream>, table: Arc<HashJoinTable>, spec: JoinProbeSpec<'_>) -> Self {
        let JoinProbeSpec {
            left_key_fields,
            residual,
            join_type,
            projections,
            variables,
            registry,
        } = spec;
        let left_schema = left.schema().clone();
        let left_scopes = left.scopes().to_vec();
        let resolved_left_keys = left_key_fields
            .iter()
            .map(|p| resolve_column_path_detail(&left_schema.names, &left_scopes, p))
            .collect();
        let plan = table.output_plan(&left_schema, &left_scopes, join_type, projections);
        let residual = residual.map(|f| f.fold_constants());
        let right_matched = if join_type == LogicalJoinType::Full {
            vec![false; table.rows]
        } else {
            Vec::new()
        };
        let left_first_row_present = if join_type == LogicalJoinType::Full {
            vec![false; left_schema.names.len()]
        } else {
            Vec::new()
        };
        let grace_right_table_col = table
            .names
            .iter()
            .rposition(|n| n == super::grace_spill::GRACE_RIGHT_SEQ_COLUMN);
        Self {
            left,
            table,
            left_key_fields,
            resolved_left_keys,
            residual,
            join_type,
            variables,
            registry,
            plan,
            pending: VecDeque::new(),
            left_indices: Vec::with_capacity(BATCH_SIZE),
            right_indices: Vec::with_capacity(BATCH_SIZE),
            key_buf: Vec::new(),
            probe_base: 0,
            failed: DeferredError::default(),
            right_matched,
            parallel_full: None,
            right_unmatched_cursor: 0,
            left_exhausted: false,
            left_saw_any_row: false,
            left_first_row_present,
            left_meta_fixed: false,
            grace_seq_col: None,
            grace_right_table_col,
            last_failed_left_seq: None,
            last_failed_right_seq: None,
            check_absent_key_errors: false,
            right_key_fields: Vec::new(),
            resolved_right_keys: Vec::new(),
            right_value_summaries: None,
            right_plan: None,
        }
    }

    /// Attach the captured build-side execution plan for `EXPLAIN --analyze`.
    pub(crate) fn with_right_plan(mut self, right_plan: CapturedPlan) -> Self {
        self.right_plan = Some(right_plan);
        self
    }

    /// Enable `UNKNOWN AND err` residual error checking for pairs with `NULL`/`MISSING` equi-keys.
    pub(crate) fn with_absent_key_check(mut self, right_key_fields: Vec<PathExpr>) -> Self {
        if self.residual.is_some() {
            self.check_absent_key_errors = true;
            self.resolved_right_keys = if right_key_fields.len() > 1 {
                right_key_fields
                    .iter()
                    .map(|p| resolve_column_path_detail(&self.table.names, &self.table.scopes, p))
                    .collect()
            } else {
                Vec::new()
            };
            self.right_key_fields = right_key_fields;
        }
        self
    }

    /// Attach shared match-tracking state for a morsel-parallel `FULL OUTER JOIN` probe worker:
    /// right-row matches are recorded into `state` and unmatched right rows are deferred to the
    /// post-EOF [`FullJoinUnmatchedRightStream`] once every morsel finishes cleanly.
    pub(crate) fn with_parallel_full(mut self, state: Arc<FullJoinProbeState>, morsel_id: usize) -> Self {
        self.right_matched = Vec::new();
        self.parallel_full = Some((state, morsel_id));
        self
    }

    #[inline]
    fn mark_right_matched(&mut self, right_idx: usize) {
        if let Some((ref shared, _)) = self.parallel_full {
            shared.mark_right_matched(right_idx);
        } else {
            self.right_matched[right_idx] = true;
        }
    }

    /// Mark the hidden `left_seq` column for Grace Hash Join residual error tracking.
    pub(super) fn with_grace_seq_col(mut self, col_idx: usize) -> Self {
        self.grace_seq_col = Some(col_idx);
        self
    }

    /// Supply global left-side row-0 metadata for Grace Hash Join `FULL OUTER JOIN` partitions.
    pub(super) fn with_global_left_metadata(mut self, saw_any_row: bool, first_row_present: Vec<bool>) -> Self {
        self.left_saw_any_row = saw_any_row;
        self.left_first_row_present = first_row_present;
        self.left_meta_fixed = true;
        self
    }

    /// Output column index holding `GRACE_SEQ_COLUMN` in batches yielded by this operator.
    pub(super) fn grace_left_seq_out_col(&self) -> usize {
        let raw_idx = self.grace_seq_col.expect("grace_seq_col configured");
        if self.plan.left_specs.is_empty() {
            raw_idx
        } else {
            self.plan
                .left_specs
                .iter()
                .rposition(|s| s.left_col == raw_idx)
                .expect("GRACE_SEQ_COLUMN present in left_specs")
        }
    }

    /// Output column index holding `GRACE_RIGHT_SEQ_COLUMN` when present (`FULL OUTER JOIN` spill).
    pub(super) fn grace_right_seq_out_col(&self) -> Option<usize> {
        self.plan
            .schema
            .names
            .iter()
            .rposition(|n| n == super::grace_spill::GRACE_RIGHT_SEQ_COLUMN)
    }

    #[inline]
    fn record_first_left_row(&mut self, batch: &ColumnBatch, row: usize) {
        if !self.left_meta_fixed && !self.left_saw_any_row && self.join_type == LogicalJoinType::Full {
            self.left_saw_any_row = true;
            for (c, col) in batch.columns.iter().enumerate() {
                if c < self.left_first_row_present.len() {
                    self.left_first_row_present[c] = !is_column_missing(col, row);
                }
            }
            if let Some((ref shared, morsel_id)) = self.parallel_full {
                shared.record_first_left_row(morsel_id, self.left_first_row_present.clone());
            }
        }
    }

    /// Global `left_seq` of the probe row that triggered a residual error, if recorded.
    pub(super) fn last_failed_left_seq(&self) -> Option<u64> {
        self.last_failed_left_seq
    }

    /// Global `right_seq` of the build row that triggered a residual error, if recorded.
    pub(super) fn last_failed_right_seq(&self) -> Option<u32> {
        self.last_failed_right_seq
    }

    #[inline]
    fn row_equi_key_absent(&self, batch: &ColumnBatch, row: usize) -> bool {
        for (k_idx, key_path) in self.left_key_fields.iter().enumerate() {
            let Some(res) = self.resolved_left_keys[k_idx] else {
                return true;
            };
            if res.is_direct(key_path) {
                if is_column_absent(&batch.columns[res.index], row) {
                    return true;
                }
            } else if matches!(
                extract_path_value(batch, row, key_path, res),
                Value::Null | Value::Missing
            ) {
                return true;
            }
        }
        false
    }

    #[inline]
    fn batch_has_any_absent_key(&self, batch: &ColumnBatch) -> bool {
        if self.left_key_fields.len() == 1 {
            if let Some(res) = self.resolved_left_keys[0] {
                if res.is_direct(&self.left_key_fields[0])
                    && matches!(batch.selection, SelectionVector::All)
                    && batch.columns[res.index].all_present(batch.len)
                {
                    return false;
                }
            }
        }
        (0..batch.len).any(|row| batch.selection.is_active(row, batch.len) && self.row_equi_key_absent(batch, row))
    }

    /// Whether no equi-key pair on `(left_row, right_row)` evaluates to definite `FALSE`
    /// (two non-null, non-missing unequal values), which short-circuits trailing residual errors.
    fn equi_keys_not_false(&self, left_batch: &ColumnBatch, left_row: usize, right_row: usize) -> bool {
        if self.left_key_fields.len() <= 1 {
            return true;
        }
        for k_idx in 0..self.left_key_fields.len() {
            let (Some(l_res), Some(r_res)) = (self.resolved_left_keys[k_idx], self.resolved_right_keys[k_idx]) else {
                continue;
            };
            let lv = extract_path_value(left_batch, left_row, &self.left_key_fields[k_idx], l_res);
            if matches!(lv, Value::Null | Value::Missing) {
                continue;
            }
            let r_root = self.table.columns[r_res.index].extract_value(right_row);
            let r_path = &self.right_key_fields[k_idx];
            let rv = if r_res.is_direct(r_path) {
                r_root
            } else {
                eval_resolved_column(r_path, r_res, &r_root)
            };
            if matches!(rv, Value::Null | Value::Missing) {
                continue;
            }
            if matches!(Relation::Equal.compare_ref(&lv, &rv), Ok(Some(false))) {
                return false;
            }
        }
        true
    }

    #[inline]
    pub(super) fn right_row_seq(&self, right_row: u32) -> Option<u32> {
        let col = self.grace_right_table_col?;
        match self.table.columns[col].extract_value(right_row as usize) {
            Value::Int(v) => Some(v as u32),
            _ => None,
        }
    }

    /// The position in the left table of the first row `left` yields, for a join built on
    /// the left input whose rows are replayed in ranges ([`BucketJoinSource`]).
    pub(super) fn with_probe_base(mut self, base: usize) -> Self {
        self.probe_base = base;
        self
    }

    /// Collect hash-table matches for a single active probe row `row`.
    /// Appends matched `(row, right_idx)` pairs into `left_out`/`right_out` and returns
    /// the number of matches appended.
    #[inline(always)]
    fn probe_row(
        &mut self,
        batch: &ColumnBatch,
        row: usize,
        left_out: &mut Vec<u32>,
        right_out: &mut Vec<u32>,
    ) -> usize {
        let mut cur = match &self.table.index {
            JoinHashIndex::Empty => return 0,
            // The probe rows are the left table's rows in order (`TableReplayStream`).
            JoinHashIndex::ByProbeRow { heads, .. } => heads[self.probe_base + row],
            _ => self.table.probe_head(
                &self.left_key_fields,
                &self.resolved_left_keys,
                &mut self.key_buf,
                batch,
                row,
            ),
        };
        let next = self.table.chain_next();
        let row_u32 = row as u32;
        let mut count = 0;
        while cur != NO_ROW {
            left_out.push(row_u32);
            right_out.push(cur);
            count += 1;
            cur = next[cur as usize];
        }
        count
    }

    /// Materialize one output batch from `(left_slice, right_slice)` using the final output plan.
    /// When `can_move_left` is true and `left_slice` is `0..left_batch.len`, left columns are
    /// moved zero-copy without calling `gather`.
    fn materialize_output(
        &self,
        left_batch: &mut ColumnBatch,
        left_slice: &[u32],
        right_slice: &[u32],
        is_identity_left: bool,
        can_move_left: bool,
    ) -> ColumnBatch {
        let mut out_cols = Vec::with_capacity(self.plan.schema.names.len());
        let needs_left_after = self
            .plan
            .right_specs
            .iter()
            .any(|spec| spec.left_bare_fallback.is_some());

        if !self.plan.left_specs.is_empty() {
            for lspec in &self.plan.left_specs {
                out_cols.push(left_batch.columns[lspec.left_col].gather(left_slice));
            }
        } else if is_identity_left && can_move_left && !needs_left_after {
            out_cols.extend(std::mem::take(&mut left_batch.columns));
        } else if is_identity_left && !needs_left_after {
            out_cols.extend(left_batch.columns.iter().cloned());
        } else {
            for col in &left_batch.columns {
                out_cols.push(col.gather(left_slice));
            }
        }

        for spec in &self.plan.right_specs {
            let build_col = &self.table.columns[spec.right_col];
            let col = if let Some(left_fb_idx) = spec.left_bare_fallback {
                if spec.prefer_left_bare {
                    build_col.gather_bare_prefer_left(
                        right_slice,
                        &left_batch.columns[left_fb_idx],
                        left_slice,
                        spec.unmatched_null,
                    )
                } else {
                    build_col.gather_bare_with_fallback(
                        right_slice,
                        &left_batch.columns[left_fb_idx],
                        left_slice,
                        spec.unmatched_null,
                    )
                }
            } else {
                build_col.gather(right_slice, spec.unmatched)
            };
            out_cols.push(col);
        }

        ColumnBatch {
            columns: out_cols,
            names: self.plan.schema.names.clone(),
            selection: SelectionVector::All,
            len: left_slice.len(),
        }
    }

    /// Materialize one batch of unmatched right rows for `FULL OUTER JOIN`:
    /// left columns are filled with `MISSING` (qualified) or `NULL` (bare present in left row 0),
    /// and right columns are gathered from `self.table` with left row-0 `NULL` fallback on bare
    /// colliding columns.
    fn materialize_unmatched_right(&self, right_slice: &[u32]) -> ColumnBatch {
        materialize_unmatched_right_from(
            &self.table,
            &self.plan,
            self.left_saw_any_row,
            &self.left_first_row_present,
            right_slice,
        )
    }

    /// Drain the next chunk of unmatched right rows for `FULL OUTER JOIN` after `left` reaches EOF.
    fn next_unmatched_right_batch(&mut self) -> Option<ColumnBatch> {
        let mut unmatched = Vec::new();
        while self.right_unmatched_cursor < self.table.rows && unmatched.len() < BATCH_SIZE {
            let idx = self.right_unmatched_cursor;
            self.right_unmatched_cursor += 1;
            if !self.right_matched[idx] {
                unmatched.push(idx as u32);
            }
        }
        if unmatched.is_empty() {
            None
        } else {
            Some(self.materialize_unmatched_right(&unmatched))
        }
    }

    /// Materialize a candidate batch for residual predicate evaluation (all pairs are matched).
    fn materialize_residual_candidates(
        &self,
        left_batch: &ColumnBatch,
        cand_left: &[u32],
        cand_right: &[u32],
    ) -> ColumnBatch {
        let mut out_cols = Vec::with_capacity(self.plan.residual_names.len());
        for col in &left_batch.columns {
            out_cols.push(col.gather(cand_left));
        }
        for spec in &self.plan.residual_right_specs {
            let build_col = &self.table.columns[spec.right_col];
            let col = if let Some(left_fb_idx) = spec.left_bare_fallback {
                if spec.prefer_left_bare {
                    build_col.gather_bare_prefer_left(cand_right, &left_batch.columns[left_fb_idx], cand_left, false)
                } else {
                    build_col.gather_bare_with_fallback(cand_right, &left_batch.columns[left_fb_idx], cand_left, false)
                }
            } else {
                build_col.gather(cand_right, UnmatchedFill::Missing)
            };
            out_cols.push(col);
        }
        ColumnBatch {
            columns: out_cols,
            names: self.plan.residual_names.clone(),
            selection: SelectionVector::All,
            len: cand_left.len(),
        }
    }

    /// Probe one input batch without a residual predicate (hot vectorized path).
    fn probe_batch_no_residual(&mut self, mut left_batch: ColumnBatch) -> Option<ColumnBatch> {
        let mut left_indices = std::mem::take(&mut self.left_indices);
        let mut right_indices = std::mem::take(&mut self.right_indices);
        left_indices.clear();
        right_indices.clear();

        let is_left_join = matches!(
            self.join_type,
            LogicalJoinType::Left | LogicalJoinType::Right | LogicalJoinType::Full
        );
        let is_full = self.join_type == LogicalJoinType::Full;
        let mut is_identity = matches!(left_batch.selection, SelectionVector::All) && !is_full;

        // Tight specialized loop for DenseInt64 + All-selected Int64 probe column (e.g. s_join_100mb).
        let fast_dense_int64 =
            if let (JoinHashIndex::DenseInt64 { min_key, heads, next }, Some(res), SelectionVector::All) =
                (&self.table.index, self.resolved_left_keys[0], &left_batch.selection)
            {
                if res.is_direct(&self.left_key_fields[0]) {
                    let col_idx = res.index;
                    if let TypedColumn::Int64 { data, null, missing } = &left_batch.columns[col_idx] {
                        let min_k = *min_key;
                        let heads_len = heads.len() as u64;
                        let all_present = left_batch.columns[col_idx].all_present(left_batch.len);
                        if left_batch.len > 0 && !self.left_meta_fixed && !self.left_saw_any_row && is_full {
                            self.left_saw_any_row = true;
                            for (c, col) in left_batch.columns.iter().enumerate() {
                                if c < self.left_first_row_present.len() {
                                    self.left_first_row_present[c] = !is_column_missing(col, 0);
                                }
                            }
                            if let Some((ref shared, morsel_id)) = self.parallel_full {
                                shared.record_first_left_row(morsel_id, self.left_first_row_present.clone());
                            }
                        }
                        for row in 0..left_batch.len {
                            let valid = all_present || (missing.is_set(row) && null.is_set(row));
                            let mut cur = if valid {
                                let k = data[row];
                                if k >= min_k {
                                    let delta = k.wrapping_sub(min_k) as u64;
                                    if delta < heads_len {
                                        heads[delta as usize]
                                    } else {
                                        NO_ROW
                                    }
                                } else {
                                    NO_ROW
                                }
                            } else {
                                NO_ROW
                            };
                            if cur == NO_ROW {
                                if is_left_join {
                                    left_indices.push(row as u32);
                                    right_indices.push(NO_ROW);
                                } else {
                                    is_identity = false;
                                }
                            } else {
                                let mut count = 0usize;
                                while cur != NO_ROW {
                                    if is_full {
                                        if let Some((ref shared, _)) = self.parallel_full {
                                            shared.mark_right_matched(cur as usize);
                                        } else {
                                            self.right_matched[cur as usize] = true;
                                        }
                                    }
                                    left_indices.push(row as u32);
                                    right_indices.push(cur);
                                    count += 1;
                                    cur = next[cur as usize];
                                }
                                if count != 1 {
                                    is_identity = false;
                                }
                            }
                        }
                        true
                    } else {
                        false
                    }
                } else {
                    false
                }
            } else {
                false
            };

        if !fast_dense_int64 {
            for row in 0..left_batch.len {
                if !left_batch.selection.is_active(row, left_batch.len) {
                    continue;
                }
                self.record_first_left_row(&left_batch, row);
                let before = right_indices.len();
                let matched = self.probe_row(&left_batch, row, &mut left_indices, &mut right_indices);
                if matched == 0 {
                    if is_left_join {
                        left_indices.push(row as u32);
                        right_indices.push(NO_ROW);
                    } else {
                        is_identity = false;
                    }
                } else {
                    if is_full {
                        for &r in &right_indices[before..] {
                            self.mark_right_matched(r as usize);
                        }
                    }
                    if matched != 1 {
                        is_identity = false;
                    }
                }
            }
        }

        let total = left_indices.len();
        let first = if total == 0 {
            None
        } else if total <= BATCH_SIZE {
            Some(self.materialize_output(&mut left_batch, &left_indices, &right_indices, is_identity, true))
        } else {
            let mut offset = 0;
            while offset < total {
                let end = (offset + BATCH_SIZE).min(total);
                let chunk = self.materialize_output(
                    &mut left_batch,
                    &left_indices[offset..end],
                    &right_indices[offset..end],
                    false,
                    false,
                );
                self.pending.push_back(chunk);
                offset = end;
            }
            self.pending.pop_front()
        };

        self.left_indices = left_indices;
        self.right_indices = right_indices;
        first
    }

    /// Returns `true` when `self.residual` is guaranteed not to raise a runtime error on any
    /// `(left_batch, self.table)` row pair, given the actual non-absent value domains present
    /// in both inputs. Allows keeping the fast `O(|L|)` hash-probe path even when join keys
    /// contain `NULL`/`MISSING` values, without weakening `UNKNOWN AND err` when incompatible
    /// types, integer overflows, or fallible expressions are actually present.
    pub(super) fn residual_error_free_for_batch(&mut self, left_batch: &ColumnBatch) -> bool {
        let Some(residual) = self.residual.as_ref() else {
            return true;
        };
        let table = &self.table;
        let right_summaries = self
            .right_value_summaries
            .get_or_insert_with(|| table.columns.iter().map(|c| c.present_value_summary()).collect());
        let left_summaries: Vec<_> = left_batch
            .columns
            .iter()
            .map(|c| c.present_value_summary(left_batch.len))
            .collect();
        let col_summaries =
            build_residual_value_summaries(&left_summaries, right_summaries, &self.plan.residual_right_specs);
        formula_error_free_for_columns(
            residual,
            &self.plan.residual_names,
            &self.plan.residual_scopes,
            &col_summaries,
            &self.variables,
            &self.registry,
        )
    }

    /// Probe one input batch with a residual predicate, preserving exact row-by-row error
    /// order and LEFT JOIN unmatched fallback when all candidates fail the residual.
    fn probe_batch_with_residual(&mut self, mut left_batch: ColumnBatch) -> StreamResult<Option<ColumnBatch>> {
        if self.check_absent_key_errors
            && self.table.rows > 0
            && (self.table.has_absent_keys() || self.batch_has_any_absent_key(&left_batch))
            && !self.residual_error_free_for_batch(&left_batch)
        {
            return self.probe_batch_with_residual_absent(left_batch);
        }
        let residual = self.residual.clone().expect("residual present");
        let is_left_join = matches!(
            self.join_type,
            LogicalJoinType::Left | LogicalJoinType::Right | LogicalJoinType::Full
        );
        let is_full = self.join_type == LogicalJoinType::Full;

        // Track candidate pairs and per-probe-row spans `(left_row, start_cand, end_cand)`.
        let mut cand_left: Vec<u32> = Vec::with_capacity(BATCH_SIZE);
        let mut cand_right: Vec<u32> = Vec::with_capacity(BATCH_SIZE);
        let mut probe_spans: Vec<(u32, usize, usize)> = Vec::with_capacity(left_batch.len);

        for row in 0..left_batch.len {
            if !left_batch.selection.is_active(row, left_batch.len) {
                continue;
            }
            self.record_first_left_row(&left_batch, row);
            let start = cand_left.len();
            self.probe_row(&left_batch, row, &mut cand_left, &mut cand_right);
            let end = cand_left.len();
            probe_spans.push((row as u32, start, end));
        }

        let mut final_left: Vec<u32> = Vec::with_capacity(probe_spans.len());
        let mut final_right: Vec<u32> = Vec::with_capacity(probe_spans.len());
        let mut residual_error: Option<StreamError> = None;

        if cand_left.is_empty() {
            if is_left_join {
                for (row, _, _) in probe_spans {
                    final_left.push(row);
                    final_right.push(NO_ROW);
                }
            }
        } else {
            // Evaluate candidates in chunks so M*N candidate batches stay bounded.
            let mut span_cursor = 0;
            'chunks: while span_cursor < probe_spans.len() {
                let chunk_span_start = span_cursor;
                let cand_start = probe_spans[span_cursor].1;
                let mut cand_end = probe_spans[span_cursor].2;
                span_cursor += 1;
                while span_cursor < probe_spans.len() && (cand_end - cand_start) < BATCH_SIZE {
                    let next_end = probe_spans[span_cursor].2;
                    if next_end - cand_start > BATCH_SIZE * 2 && cand_end > cand_start {
                        break;
                    }
                    cand_end = next_end;
                    span_cursor += 1;
                }

                if cand_start == cand_end {
                    if is_left_join {
                        for &(row, _, _) in &probe_spans[chunk_span_start..span_cursor] {
                            final_left.push(row);
                            final_right.push(NO_ROW);
                        }
                    }
                    continue;
                }

                let cand_batch = self.materialize_residual_candidates(
                    &left_batch,
                    &cand_left[cand_start..cand_end],
                    &cand_right[cand_start..cand_end],
                );
                match evaluate_batch_predicate_in_row_order_scoped(
                    &residual,
                    &cand_batch,
                    &self.plan.residual_scopes,
                    &self.variables,
                    &self.registry,
                ) {
                    Ok(passed) => {
                        for &(row, s, e) in &probe_spans[chunk_span_start..span_cursor] {
                            let mut any_passed = false;
                            for global_c in s..e {
                                if passed.is_set(global_c - cand_start) {
                                    let right_idx = cand_right[global_c];
                                    if is_full {
                                        self.mark_right_matched(right_idx as usize);
                                    }
                                    final_left.push(cand_left[global_c]);
                                    final_right.push(right_idx);
                                    any_passed = true;
                                }
                            }
                            if !any_passed && is_left_join {
                                final_left.push(row);
                                final_right.push(NO_ROW);
                            }
                        }
                    }
                    Err(failure) => {
                        let fail_global = cand_start + failure.failed_row;
                        if let Some(seq_col) = self.grace_seq_col {
                            let fail_left_row = cand_left[fail_global] as usize;
                            if let TypedColumn::Int64 { data, .. } = &left_batch.columns[seq_col] {
                                self.last_failed_left_seq = Some(data[fail_left_row] as u64);
                            }
                            self.last_failed_right_seq = self.right_row_seq(cand_right[fail_global]);
                        }
                        for &(row, s, e) in &probe_spans[chunk_span_start..span_cursor] {
                            if e <= fail_global {
                                // Entire probe row completed strictly before the failing candidate.
                                let mut any_passed = false;
                                for global_c in s..e {
                                    if failure.passed.is_set(global_c - cand_start) {
                                        final_left.push(cand_left[global_c]);
                                        final_right.push(cand_right[global_c]);
                                        any_passed = true;
                                    }
                                }
                                if !any_passed && is_left_join {
                                    final_left.push(row);
                                    final_right.push(NO_ROW);
                                }
                            } else {
                                // Probe row owning the failing candidate: emit passing candidates
                                // before `fail_global`, do NOT emit unmatched NULL row.
                                for global_c in s..fail_global {
                                    if failure.passed.is_set(global_c - cand_start) {
                                        final_left.push(cand_left[global_c]);
                                        final_right.push(cand_right[global_c]);
                                    }
                                }
                                break;
                            }
                        }
                        residual_error = Some(failure.error);
                        break 'chunks;
                    }
                }
            }
        }

        self.finish_residual_output(&mut left_batch, &final_left, &final_right, residual_error)
    }

    fn finish_residual_output(
        &mut self,
        left_batch: &mut ColumnBatch,
        final_left: &[u32],
        final_right: &[u32],
        residual_error: Option<StreamError>,
    ) -> StreamResult<Option<ColumnBatch>> {
        let total = final_left.len();
        if total > 0 {
            let mut offset = 0;
            while offset < total {
                let end = (offset + BATCH_SIZE).min(total);
                let chunk = self.materialize_output(
                    left_batch,
                    &final_left[offset..end],
                    &final_right[offset..end],
                    false,
                    false,
                );
                self.pending.push_back(chunk);
                offset = end;
            }
        }

        if let Some(err) = residual_error {
            if let Some(first) = self.pending.pop_front() {
                if self.pending.is_empty() {
                    return self.failed.defer(first, err);
                }
                // Defer error until all prefix chunks in `pending` have been emitted.
                let _ = self.failed.defer(
                    ColumnBatch {
                        columns: vec![],
                        names: vec![],
                        selection: SelectionVector::All,
                        len: 1,
                    },
                    err,
                );
                return Ok(Some(first));
            }
            return Err(err);
        }

        Ok(self.pending.pop_front())
    }

    /// Bounded-memory residual probe used only when `check_absent_key_errors` is active AND at
    /// least one side contains a `NULL`/`MISSING` equi-key. Merges hash-matched candidates with
    /// absent-key (`UNKNOWN`) candidates in ascending build-row order so errors surface at the
    /// exact nested-loop position while absent-key candidates never emit matches.
    fn probe_batch_with_residual_absent(&mut self, mut left_batch: ColumnBatch) -> StreamResult<Option<ColumnBatch>> {
        let residual = self.residual.clone().expect("residual present");
        let is_left_join = matches!(
            self.join_type,
            LogicalJoinType::Left | LogicalJoinType::Right | LogicalJoinType::Full
        );
        let is_full = self.join_type == LogicalJoinType::Full;
        let table_rows = self.table.rows as u32;

        let mut final_left: Vec<u32> = Vec::new();
        let mut final_right: Vec<u32> = Vec::new();
        let mut cand_left: Vec<u32> = Vec::with_capacity(BATCH_SIZE.min(table_rows as usize));
        let mut cand_right: Vec<u32> = Vec::with_capacity(BATCH_SIZE.min(table_rows as usize));
        let mut cand_absent: Vec<bool> = Vec::with_capacity(BATCH_SIZE.min(table_rows as usize));
        let mut tmp_left: Vec<u32> = Vec::new();
        let mut bucket: Vec<u32> = Vec::new();
        let mut residual_error: Option<StreamError> = None;

        'rows: for row in 0..left_batch.len {
            if !left_batch.selection.is_active(row, left_batch.len) {
                continue;
            }
            self.record_first_left_row(&left_batch, row);
            let row_u32 = row as u32;
            let left_absent = self.row_equi_key_absent(&left_batch, row);
            let mut any_passed = false;
            cand_left.clear();
            cand_right.clear();
            cand_absent.clear();

            let flush = |this: &mut Self,
                         left_batch: &ColumnBatch,
                         cand_left: &mut Vec<u32>,
                         cand_right: &mut Vec<u32>,
                         cand_absent: &mut Vec<bool>,
                         final_left: &mut Vec<u32>,
                         final_right: &mut Vec<u32>,
                         any_passed: &mut bool,
                         residual_error: &mut Option<StreamError>|
             -> bool {
                if cand_left.is_empty() {
                    return true;
                }
                let cand_batch = this.materialize_residual_candidates(left_batch, cand_left, cand_right);
                let ok = match evaluate_batch_predicate_in_row_order_scoped(
                    &residual,
                    &cand_batch,
                    &this.plan.residual_scopes,
                    &this.variables,
                    &this.registry,
                ) {
                    Ok(passed) => {
                        for c in 0..cand_left.len() {
                            if !cand_absent[c] && passed.is_set(c) {
                                let r_idx = cand_right[c];
                                if is_full {
                                    this.mark_right_matched(r_idx as usize);
                                }
                                final_left.push(cand_left[c]);
                                final_right.push(r_idx);
                                *any_passed = true;
                            }
                        }
                        true
                    }
                    Err(failure) => {
                        if let Some(seq_col) = this.grace_seq_col {
                            if let TypedColumn::Int64 { data, .. } = &left_batch.columns[seq_col] {
                                this.last_failed_left_seq = Some(data[cand_left[failure.failed_row] as usize] as u64);
                            }
                            this.last_failed_right_seq = this.right_row_seq(cand_right[failure.failed_row]);
                        }
                        for c in 0..failure.failed_row {
                            if !cand_absent[c] && failure.passed.is_set(c) {
                                final_left.push(cand_left[c]);
                                final_right.push(cand_right[c]);
                            }
                        }
                        *residual_error = Some(failure.error);
                        false
                    }
                };
                cand_left.clear();
                cand_right.clear();
                cand_absent.clear();
                ok
            };

            if left_absent {
                for r in 0..table_rows {
                    if !self.equi_keys_not_false(&left_batch, row, r as usize) {
                        continue;
                    }
                    cand_left.push(row_u32);
                    cand_right.push(r);
                    cand_absent.push(true);
                    if cand_left.len() >= BATCH_SIZE
                        && !flush(
                            self,
                            &left_batch,
                            &mut cand_left,
                            &mut cand_right,
                            &mut cand_absent,
                            &mut final_left,
                            &mut final_right,
                            &mut any_passed,
                            &mut residual_error,
                        )
                    {
                        break 'rows;
                    }
                }
            } else {
                tmp_left.clear();
                bucket.clear();
                self.probe_row(&left_batch, row, &mut tmp_left, &mut bucket);
                let mut bi = 0usize;
                let mut ai = 0usize;
                let absent_len = self.table.absent_rows.len();
                while bi < bucket.len() || ai < absent_len {
                    let take_bucket = match (bucket.get(bi), self.table.absent_rows.get(ai)) {
                        (Some(&b), Some(&a)) => b < a,
                        (Some(_), None) => true,
                        (None, Some(_)) => false,
                        (None, None) => unreachable!(),
                    };
                    if take_bucket {
                        cand_left.push(row_u32);
                        cand_right.push(bucket[bi]);
                        cand_absent.push(false);
                        bi += 1;
                    } else {
                        let a = self.table.absent_rows[ai];
                        ai += 1;
                        if !self.equi_keys_not_false(&left_batch, row, a as usize) {
                            continue;
                        }
                        cand_left.push(row_u32);
                        cand_right.push(a);
                        cand_absent.push(true);
                    }
                    if cand_left.len() >= BATCH_SIZE
                        && !flush(
                            self,
                            &left_batch,
                            &mut cand_left,
                            &mut cand_right,
                            &mut cand_absent,
                            &mut final_left,
                            &mut final_right,
                            &mut any_passed,
                            &mut residual_error,
                        )
                    {
                        break 'rows;
                    }
                }
            }

            if !flush(
                self,
                &left_batch,
                &mut cand_left,
                &mut cand_right,
                &mut cand_absent,
                &mut final_left,
                &mut final_right,
                &mut any_passed,
                &mut residual_error,
            ) {
                break 'rows;
            }
            if !any_passed && is_left_join {
                final_left.push(row_u32);
                final_right.push(NO_ROW);
            }
        }

        self.finish_residual_output(&mut left_batch, &final_left, &final_right, residual_error)
    }

    /// Evaluate `residual` across `(left_batch × self.table)` absent-key candidate pairs in small
    /// bounded chunks for Grace Hash Join, recording the earliest failing `(left_seq, right_seq)`
    /// into `error_state` without emitting any rows.
    pub(super) fn check_grace_absent_batch_errors(
        &mut self,
        left_batch: &ColumnBatch,
        left_seq_col: usize,
        error_state: &mut GraceErrorState,
    ) {
        const CHUNK: usize = 256;
        if self.residual.is_none() || self.residual_error_free_for_batch(left_batch) {
            return;
        }
        let residual = self.residual.as_ref().expect("checked above");
        let TypedColumn::Int64 { data: lseq_data, .. } = &left_batch.columns[left_seq_col] else {
            unreachable!("grace left sequence column is always Int64");
        };
        let mut cand_left: Vec<u32> = Vec::with_capacity(CHUNK);
        let mut cand_right: Vec<u32> = Vec::with_capacity(CHUNK);
        let mut cand_rseq: Vec<u32> = Vec::with_capacity(CHUNK);

        for row in 0..left_batch.len {
            if !left_batch.selection.is_active(row, left_batch.len) {
                continue;
            }
            let left_seq = lseq_data[row] as u64;
            if error_state.exceeds_cutoff_at(left_seq, 0) {
                break;
            }
            cand_left.clear();
            cand_right.clear();
            cand_rseq.clear();
            let mut failed = false;
            for r in 0..self.table.rows as u32 {
                let rseq = self.right_row_seq(r).unwrap_or(r);
                if error_state.exceeds_cutoff_at(left_seq, rseq) {
                    break;
                }
                if !self.equi_keys_not_false(left_batch, row, r as usize) {
                    continue;
                }
                cand_left.push(row as u32);
                cand_right.push(r);
                cand_rseq.push(rseq);
                if cand_left.len() >= CHUNK {
                    let cand_batch = self.materialize_residual_candidates(left_batch, &cand_left, &cand_right);
                    if let Err(failure) = evaluate_batch_predicate_in_row_order_scoped(
                        residual,
                        &cand_batch,
                        &self.plan.residual_scopes,
                        &self.variables,
                        &self.registry,
                    ) {
                        error_state.record_at(left_seq, cand_rseq[failure.failed_row], failure.error);
                        failed = true;
                        break;
                    }
                    cand_left.clear();
                    cand_right.clear();
                    cand_rseq.clear();
                }
            }
            if !failed && !cand_left.is_empty() {
                let cand_batch = self.materialize_residual_candidates(left_batch, &cand_left, &cand_right);
                if let Err(failure) = evaluate_batch_predicate_in_row_order_scoped(
                    residual,
                    &cand_batch,
                    &self.plan.residual_scopes,
                    &self.variables,
                    &self.registry,
                ) {
                    error_state.record_at(left_seq, cand_rseq[failure.failed_row], failure.error);
                }
            }
        }
    }
}

/// Combine left-batch column summaries and right-table column summaries into the residual
/// evaluation schema order (`left` columns followed by `residual_right_specs`, unioning any
/// `left_bare_fallback`).
pub(super) fn build_residual_value_summaries(
    left_summaries: &[crate::execution::batch::value_type_mask::ValueSummary],
    right_summaries: &[crate::execution::batch::value_type_mask::ValueSummary],
    residual_right_specs: &[RightOutputCol],
) -> Vec<crate::execution::batch::value_type_mask::ValueSummary> {
    let mut out = Vec::with_capacity(left_summaries.len() + residual_right_specs.len());
    out.extend_from_slice(left_summaries);
    for spec in residual_right_specs {
        let mut summary = right_summaries[spec.right_col];
        if let Some(lcol) = spec.left_bare_fallback {
            summary = summary.union(left_summaries[lcol]);
        }
        out.push(summary);
    }
    out
}

/// Sound check that `formula` cannot raise a runtime evaluation error on any row whose column
/// values fall within the non-absent domains listed in `col_summaries`.
pub(super) fn formula_error_free_for_columns(
    formula: &Formula,
    names: &[String],
    scopes: &[ColumnScope],
    col_summaries: &[crate::execution::batch::value_type_mask::ValueSummary],
    variables: &Variables,
    registry: &FunctionRegistry,
) -> bool {
    use crate::execution::batch::value_type_mask::ValueSummary;
    use crate::execution::types::formula_error_free_with_summaries;
    use crate::syntax::ast::PathSegment;

    formula_error_free_with_summaries(
        formula,
        registry,
        &|path| match resolve_column_path_detail(names, scopes, path) {
            Some(rc) if rc.is_direct(path) => Some(col_summaries[rc.index]),
            Some(_) => None,
            None => match path.path_segments.first() {
                Some(PathSegment::AttrName(name) | PathSegment::ArrayIndex(name, _)) => {
                    if variables.contains_key(name) {
                        let val = crate::common::types::get_value_by_path_expr_full(
                            path, 0, variables, None, None, None, None,
                        );
                        Some(ValueSummary::of_value(&val))
                    } else {
                        Some(ValueSummary::EMPTY)
                    }
                }
                _ => None,
            },
        },
    )
}

impl BatchStream for BatchHashJoinOperator {
    fn plan_children(&self) -> Vec<PlanChild<'_>> {
        join_plan_children(Some(PlanChild::Batch(self.left.as_ref())), self.right_plan.as_ref())
    }

    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        if let Some(batch) = self.pending.pop_front() {
            return Ok(Some(batch));
        }
        self.failed.raise()?;

        if self.left_exhausted {
            if self.parallel_full.is_some() {
                return Ok(None);
            }
            return Ok(self.next_unmatched_right_batch());
        }

        while let Some(left_batch) = self.left.next_batch()? {
            let rows = left_batch.len;
            let produced = if self.residual.is_some() {
                self.probe_batch_with_residual(left_batch)?
            } else {
                self.probe_batch_no_residual(left_batch)
            };
            self.probe_base += rows;
            if let Some(batch) = produced {
                return Ok(Some(batch));
            }
        }
        self.left_exhausted = true;
        if self.join_type == LogicalJoinType::Full && self.parallel_full.is_none() {
            return Ok(self.next_unmatched_right_batch());
        }
        Ok(None)
    }

    fn schema(&self) -> &BatchSchema {
        &self.plan.schema
    }

    fn scopes(&self) -> &[ColumnScope] {
        &self.plan.scopes
    }

    fn close(&self) {
        self.left.close();
    }
}
