//! A join built on its left input: the right rows tagged with their bucket, the left rows
//! replayed in order, and the morsel source that emits the join (`bucketJoin` in
//! `lean/Logq/Join.lean`).

use super::*;
use crate::common::types::Variables;
use crate::execution::batch::{
    BATCH_SIZE, BatchSchema, BatchStream, ColumnBatch, ColumnScope, ColumnType, ResolvedColumn, TypedColumn,
    resolve_column_path_detail,
};
use crate::execution::field_analysis::ScopedProjections;
use crate::execution::plan_trace::{CapturedPlan, PlanChild};
use crate::execution::types::{Formula, LogicalJoinType, StreamResult};
use crate::functions::FunctionRegistry;
use crate::simd::bitmap::Bitmap;
use crate::simd::padded_vec::PaddedVecBuilder;
use crate::simd::selection::SelectionVector;
use crate::syntax::ast::PathExpr;
use std::sync::Arc;

/// Tags the rows of a join's right input with the bucket of the left table their key falls in
/// (`tagRow` in `lean/Logq/Join.lean`), for a join whose table is built on the left input.
///
/// A row whose key some left row has stays active and gets, in the appended
/// [`JOIN_BUCKET_COLUMN`], the first left row with that key; every other row (`NULL` or
/// `MISSING` key, or a key the left table lacks) is deselected. The input is still read to its
/// end, so its errors are reported whether or not anything matches. Runs in each morsel
/// worker against the shared immutable left table (`tagRows_chunks`).
pub(crate) struct JoinKeyTagOperator {
    child: Box<dyn BatchStream>,
    table: Arc<HashJoinTable>,
    key_fields: Vec<PathExpr>,
    resolved_keys: Vec<Option<ResolvedColumn>>,
    key_buf: Vec<u8>,
    schema: BatchSchema,
    scopes: Vec<ColumnScope>,
    /// When true (LEFT JOIN), also retain the first active row in this stream with sentinel
    /// bucket `-1` if it does not match any left key, so `build_bucketed` captures exact
    /// `saw_any_row` and `first_row_present` metadata from right row 0.
    report_first_active: bool,
}

impl JoinKeyTagOperator {
    #[cfg(test)]
    pub(crate) fn new(child: Box<dyn BatchStream>, table: Arc<HashJoinTable>, key_fields: Vec<PathExpr>) -> Self {
        Self::new_with_first_row(child, table, key_fields, false)
    }

    pub(crate) fn new_with_first_row(
        child: Box<dyn BatchStream>,
        table: Arc<HashJoinTable>,
        key_fields: Vec<PathExpr>,
        report_first_active: bool,
    ) -> Self {
        let resolved_keys = key_fields
            .iter()
            .map(|path| resolve_column_path_detail(&child.schema().names, child.scopes(), path))
            .collect();
        let (schema, scopes) = Self::output_schema_and_scopes(child.schema(), child.scopes());
        Self {
            child,
            table,
            key_fields,
            resolved_keys,
            key_buf: Vec::new(),
            schema,
            scopes,
            report_first_active,
        }
    }

    /// The input's columns followed by the bucket column.
    pub(crate) fn output_schema_and_scopes(
        input: &BatchSchema,
        input_scopes: &[ColumnScope],
    ) -> (BatchSchema, Vec<ColumnScope>) {
        let mut schema = input.clone();
        schema.names.push(JOIN_BUCKET_COLUMN.to_string());
        schema.types.push(ColumnType::Int64);
        let mut scopes = input_scopes.to_vec();
        if !scopes.is_empty() {
            scopes.push(ColumnScope::BareOnly);
        }
        (schema, scopes)
    }
}

impl BatchStream for JoinKeyTagOperator {
    fn plan_children(&self) -> Vec<crate::execution::plan_trace::PlanChild<'_>> {
        vec![crate::execution::plan_trace::PlanChild::Batch(self.child.as_ref())]
    }

    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        while let Some(mut batch) = self.child.next_batch()? {
            let mut buckets = PaddedVecBuilder::with_capacity(batch.len);
            let mut matched = Bitmap::all_unset(batch.len);
            let mut matches = 0usize;
            for row in 0..batch.len {
                if !batch.selection.is_active(row, batch.len) {
                    buckets.push(0i64);
                    continue;
                }
                let head = self
                    .table
                    .probe_head(&self.key_fields, &self.resolved_keys, &mut self.key_buf, &batch, row);
                if head == NO_ROW {
                    if self.report_first_active {
                        self.report_first_active = false;
                        buckets.push(-1i64);
                        matched.set(row);
                        matches += 1;
                    } else {
                        buckets.push(0i64);
                    }
                } else {
                    self.report_first_active = false;
                    buckets.push(i64::from(head));
                    matched.set(row);
                    matches += 1;
                }
            }
            if matches == 0 {
                continue;
            }
            batch.selection = if matches == batch.len {
                SelectionVector::All
            } else {
                SelectionVector::Bitmap(matched)
            };
            batch.columns.push(TypedColumn::Int64 {
                data: buckets.seal(),
                null: Bitmap::all_set(batch.len),
                missing: Bitmap::all_set(batch.len),
            });
            batch.names.push(JOIN_BUCKET_COLUMN.to_string());
            return Ok(Some(batch));
        }
        Ok(None)
    }

    fn schema(&self) -> &BatchSchema {
        &self.schema
    }

    fn scopes(&self) -> &[ColumnScope] {
        &self.scopes
    }

    fn close(&self) {
        self.child.close();
    }
}

/// The rows of a left-side table in the order they were read, as the probe input of the join
/// (`bucketJoin` in `lean/Logq/Join.lean` walks `left` in order). Rows with a `NULL` or
/// `MISSING` key are not stored and not replayed: an `INNER` join emits nothing for them.
pub(crate) struct TableReplayStream {
    table: Arc<HashJoinTable>,
    schema: BatchSchema,
    next_row: usize,
    end_row: usize,
    /// Candidate pairs before each row (one entry more than rows), when the batches are cut
    /// by the join's output rather than by rows ([`Self::with_pair_counts`]).
    pairs_before: Option<Arc<Vec<u64>>>,
    indices: Vec<u32>,
    source_plan: Option<CapturedPlan>,
}

/// Candidate pairs after which [`TableReplayStream`] ends a batch of left rows. The probe
/// materializes the whole output of a left batch before returning its first rows, so a batch
/// of rows with many matches each would hold that many rows per worker at once.
const REPLAY_BATCH_PAIRS: u64 = 4 * BATCH_SIZE as u64;

impl TableReplayStream {
    pub(crate) fn new(table: Arc<HashJoinTable>) -> Self {
        let rows = 0..table.rows;
        Self::range(table, rows)
    }

    /// The rows `rows` of the table, in order.
    pub(crate) fn range(table: Arc<HashJoinTable>, rows: std::ops::Range<usize>) -> Self {
        let schema = BatchSchema {
            names: table.names.clone(),
            types: table.columns.iter().map(BuildColumn::column_type).collect(),
        };
        Self {
            table,
            schema,
            next_row: rows.start,
            end_row: rows.end,
            pairs_before: None,
            indices: Vec::with_capacity(BATCH_SIZE),
            source_plan: None,
        }
    }

    /// End each batch once its rows have [`REPLAY_BATCH_PAIRS`] candidate pairs
    /// (`pairs_before[i]` is the number of pairs of the rows before row `i`), and after
    /// [`BATCH_SIZE`] rows at the latest. A batch always holds at least one row, so one row's
    /// matches are never split.
    fn with_pair_counts(mut self, pairs_before: Arc<Vec<u64>>) -> Self {
        self.pairs_before = Some(pairs_before);
        self
    }

    fn with_source_plan(mut self, plan: CapturedPlan) -> Self {
        self.source_plan = Some(plan);
        self
    }
}

impl BatchStream for TableReplayStream {
    fn plan_children(&self) -> Vec<PlanChild<'_>> {
        self.source_plan.iter().map(PlanChild::Captured).collect()
    }
    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        if self.next_row >= self.end_row {
            return Ok(None);
        }
        let mut end = (self.next_row + BATCH_SIZE).min(self.end_row);
        if let Some(pairs_before) = &self.pairs_before {
            let limit = pairs_before[self.next_row].saturating_add(REPLAY_BATCH_PAIRS);
            let rows = pairs_before[self.next_row + 1..=end].partition_point(|&before| before < limit);
            end = (self.next_row + rows + 1).min(end);
        }
        self.indices.clear();
        self.indices.extend(self.next_row as u32..end as u32);
        self.next_row = end;
        Ok(Some(ColumnBatch {
            columns: self
                .table
                .columns
                .iter()
                .map(|column| column.gather(&self.indices, UnmatchedFill::Missing))
                .collect(),
            names: self.schema.names.clone(),
            selection: SelectionVector::All,
            len: self.indices.len(),
        }))
    }

    fn schema(&self) -> &BatchSchema {
        &self.schema
    }

    fn scopes(&self) -> &[ColumnScope] {
        &self.table.scopes
    }

    fn close(&self) {}
}

/// Candidate pairs a streaming morsel of a [`BucketJoinSource`] covers: two batches, the
/// size of the 256 KiB file morsels of the scans, so a morsel fits its slot of the bounded
/// reorder queue.
const JOIN_MORSEL_PAIRS: u64 = 2 * BATCH_SIZE as u64;

/// [`JOIN_MORSEL_PAIRS`], or the value of the test hook `LOGQ_JOIN_MORSEL_PAIRS`, which lets
/// tests cut the join of two forty-row tables into many morsels. Not a tuning interface.
pub(super) fn join_morsel_pairs() -> u64 {
    static PAIRS: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *PAIRS.get_or_init(|| {
        std::env::var("LOGQ_JOIN_MORSEL_PAIRS")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .filter(|&pairs| pairs > 0)
            .unwrap_or(JOIN_MORSEL_PAIRS)
    })
}

/// A join built on its left input, as the source of a morsel pipeline: both tables are
/// built, and what remains is to emit, for the left rows in order, each row's matches. A
/// morsel is a contiguous range of left rows (`bucketJoin_chunks` in `lean/Logq/Join.lean`:
/// replaying the ranges in order is replaying the table), so the workers emit the join and
/// run the operators above it, and the sinks keep the left input's order as they do over a
/// file. Ranges are cut where the number of candidate pairs before a row crosses a multiple
/// of the morsel size, so a row with many matches does not share a morsel with many others;
/// one row's matches are never split.
pub(crate) struct BucketJoinSource {
    left: Arc<HashJoinTable>,
    right: Arc<HashJoinTable>,
    left_keys: Vec<PathExpr>,
    residual: Option<Formula>,
    join_type: LogicalJoinType,
    projections: Option<Arc<ScopedProjections>>,
    variables: Variables,
    registry: Arc<FunctionRegistry>,
    /// `pairs_before[i]`: candidate pairs (or 1 for unmatched LEFT rows) of the left rows
    /// before row `i`; one entry more than there are rows.
    pub(super) pairs_before: Arc<Vec<u64>>,
    plan: JoinOutputPlan,
    left_plan: Option<CapturedPlan>,
    right_plan: Option<CapturedPlan>,
}

impl BucketJoinSource {
    /// `left` is the left input's table and `right` the table [`HashJoinTable::build_bucketed`]
    /// made of the right input for it.
    pub(crate) fn new(left: Arc<HashJoinTable>, right: Arc<HashJoinTable>, spec: JoinProbeSpec<'_>) -> Self {
        let JoinProbeSpec {
            left_key_fields: left_keys,
            residual,
            join_type,
            projections,
            variables,
            registry,
        } = spec;
        let mut pairs_before = Vec::with_capacity(left.rows + 1);
        let mut pairs = 0u64;
        pairs_before.push(pairs);
        match (&right.index, join_type) {
            (JoinHashIndex::ByProbeRow { matches, .. }, LogicalJoinType::Inner) => {
                for &count in matches {
                    pairs += u64::from(count);
                    pairs_before.push(pairs);
                }
            }
            (JoinHashIndex::ByProbeRow { matches, .. }, LogicalJoinType::Left | LogicalJoinType::Right) => {
                for &count in matches {
                    pairs += u64::from(count).max(1);
                    pairs_before.push(pairs);
                }
            }
            (_, LogicalJoinType::Left | LogicalJoinType::Right) => {
                for i in 1..=left.rows {
                    pairs_before.push(i as u64);
                }
            }
            (_, _) => {
                // No right row matched: no left row has a pair.
                pairs_before.resize(left.rows + 1, 0);
            }
        }
        let replay = TableReplayStream::new(left.clone());
        let plan = right.output_plan(replay.schema(), replay.scopes(), join_type, projections);
        Self {
            left,
            right,
            left_keys,
            residual,
            join_type,
            projections: projections.cloned().map(Arc::new),
            variables,
            registry,
            pairs_before: Arc::new(pairs_before),
            plan,
            left_plan: None,
            right_plan: None,
        }
    }

    /// Attach the captured execution plans of the materialized left and right inputs so
    /// `explain --analyze` retains both sides when replaying a left-built join.
    pub(crate) fn with_plans(mut self, left_plan: CapturedPlan, right_plan: CapturedPlan) -> Self {
        self.left_plan = Some(left_plan);
        self.right_plan = Some(right_plan);
        self
    }

    pub(crate) fn schema(&self) -> &BatchSchema {
        &self.plan.schema
    }

    pub(crate) fn scopes(&self) -> &[ColumnScope] {
        &self.plan.scopes
    }

    /// Candidate pairs of the whole join (before the residual predicate).
    pub(super) fn pairs(&self) -> u64 {
        *self.pairs_before.last().expect("one entry more than rows")
    }

    /// `(workers, morsels)` for `threads` workers: morsels of [`join_morsel_pairs`] pairs for a
    /// streaming sink, at most one range per worker for a stateful one. No morsel when
    /// nothing matches.
    pub(crate) fn plan_morsels(&self, threads: usize, streaming: bool) -> (usize, usize) {
        let pairs = self.pairs();
        if pairs == 0 {
            return (0, 0);
        }
        let mut morsels = pairs.div_ceil(join_morsel_pairs());
        if !streaming {
            morsels = morsels.min(threads as u64);
        }
        let morsels = usize::try_from(morsels).unwrap_or(usize::MAX).max(1);
        (threads.min(morsels).max(1), morsels)
    }

    /// The left rows of morsel `morsel` of `morsels`: those whose first candidate pair falls
    /// in the morsel's share of the pairs. The ranges of consecutive morsels are consecutive,
    /// and together they hold every left row that has a match.
    pub(super) fn morsel_rows(&self, morsel: usize, morsels: usize) -> std::ops::Range<usize> {
        let pairs = u128::from(self.pairs());
        let bound = |index: usize| (pairs * index as u128 / morsels as u128) as u64;
        let (low, high) = (bound(morsel), bound(morsel + 1));
        let starts = &self.pairs_before[..self.left.rows];
        starts.partition_point(|&before| before < low)..starts.partition_point(|&before| before < high)
    }

    /// The join's rows for morsel `morsel` of `morsels`, in the left input's order.
    pub(crate) fn open_morsel(&self, morsel: usize, morsels: usize) -> Box<dyn BatchStream> {
        self.open_rows(self.morsel_rows(morsel, morsels))
    }

    /// The whole join on the calling thread.
    pub(crate) fn open(&self) -> Box<dyn BatchStream> {
        self.open_rows(0..self.left.rows)
    }

    fn open_rows(&self, rows: std::ops::Range<usize>) -> Box<dyn BatchStream> {
        let base = rows.start;
        let mut replay = TableReplayStream::range(self.left.clone(), rows).with_pair_counts(self.pairs_before.clone());
        if let Some(left_plan) = &self.left_plan {
            replay = replay.with_source_plan(left_plan.clone());
        }
        let mut op = BatchHashJoinOperator::new(
            Box::new(replay),
            self.right.clone(),
            JoinProbeSpec {
                left_key_fields: self.left_keys.clone(),
                residual: self.residual.clone(),
                join_type: self.join_type,
                projections: self.projections.as_deref(),
                variables: self.variables.clone(),
                registry: self.registry.clone(),
            },
        )
        .with_probe_base(base);
        if let Some(right_plan) = &self.right_plan {
            op = op.with_right_plan(right_plan.clone());
        }
        Box::new(op)
    }
}
