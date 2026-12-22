//! Grace Hash Join external spill (`Join.graceHashJoin_eq_joinSpec` in `lean/Logq/Join.lean`).
//!
//! When the build side of an `INNER` or `LEFT` hash join outgrows `--max-memory` (with budget
//! `>= MIN_HASH_SPILL_BUDGET`, or under the test hook `LOGQ_SPILL_JOIN_ROWS`), both inputs are
//! hash-partitioned into LZ4-compressed columnar [`SpillSegment`]s using canonical `group_key`
//! join-key bytes (so `Int(1)` and `Float(1.0)`, `-0.0` and `0.0`, and NaNs always map to the
//! same partition). Each partition pair is built and probed independently via the existing
//! vectorized [`HashJoinTable`] and [`BatchHashJoinOperator`], with recursive salted
//! repartitioning for skewed build partitions, immediate per-partition disk reclamation,
//! exact `(left_seq, match_idx)` order restoration via [`SpilledRuns`], and exact globally
//! earliest failing `left_seq` error precedence across partitions.

use super::*;
use crate::common::types::{Value, Variables};
use crate::execution::batch::{
    BATCH_SIZE, BatchSchema, BatchStream, BatchToRowAdapter, ColumnBatch, ColumnScope, ColumnType, ResolvedColumn,
    TypedColumn, resolve_column_path_detail,
};
use crate::execution::field_analysis::ScopedProjections;
use crate::execution::grace_join::{
    GraceBackend, GraceDrain, GraceErrorState, RightRepartition, execute_grace_partitions,
};
use crate::execution::group_key::{encode_column, encode_value as encode_key_value};
use crate::execution::memory::{MemoryTracker, estimate_value};
use crate::execution::plan_trace::{CapturedPlan, PlanChild, join_plan_children};
use crate::execution::sort_spill::{SpillRow, SpilledRuns};
use crate::execution::spill::{
    PartitionedSpillWriter, SpillBlockReader, SpillBlockWriter, SpillSegment, choose_hash_partitions, decode_batch,
    encode_batch_rows, partition_hash, spill_io_error, spill_output_batch_bytes,
};
use crate::execution::types::{Formula, LogicalJoinType, StreamError, StreamResult};
use crate::functions::FunctionRegistry;
use crate::simd::bitmap::Bitmap;
use crate::simd::padded_vec::PaddedVec;
use crate::simd::selection::SelectionVector;
use crate::syntax::ast::PathExpr;
use std::sync::Arc;

/// Hidden column appended to spilled left partition batches to carry each left row's global
/// arrival sequence number through [`BatchHashJoinOperator`]. A leading NUL cannot collide
/// with any user column name.
pub(super) const GRACE_SEQ_COLUMN: &str = "\u{0}grace-seq";
/// Hidden column appended to spilled right partition batches for `FULL OUTER JOIN` to carry each
/// right row's global arrival sequence number across partitions and recursive repartitioning.
pub(super) const GRACE_RIGHT_SEQ_COLUMN: &str = "\u{0}grace-right-seq";
const SPILL_OUTPUT_BATCH_ROWS: usize = 4096;

/// Result of building the right side of a hash join: either an in-memory [`HashJoinTable`]
/// or LZ4-compressed columnar hash partitions for [`GraceHashJoinOperator`].
pub(crate) enum JoinBuildResult {
    InMemory(Arc<HashJoinTable>),
    Spilled(SpilledRightJoinTable),
}

/// Partitioned, LZ4-compressed build-side table produced when the right side exceeds memory.
pub(crate) struct SpilledRightJoinTable {
    pub(super) names: Vec<String>,
    pub(super) scopes: Vec<ColumnScope>,
    pub(super) first_row_present: Vec<bool>,
    pub(super) saw_any_row: bool,
    pub(super) segments: Vec<Option<SpillSegment>>,
    /// Dedicated spill segment holding right rows with `NULL`/`MISSING` join keys (`FULL OUTER JOIN`).
    pub(super) absent_segment: Option<SpillSegment>,
    /// True when spilled right batches include a trailing `GRACE_RIGHT_SEQ_COLUMN` (`FULL OUTER JOIN`).
    pub(super) has_right_seq: bool,
    pub(super) right_key_fields: Vec<PathExpr>,
    pub(super) tracker: MemoryTracker,
}

/// Encode the canonical join key of row `row` in `batch` into `out`. Returns `false` if any
/// equi-key column is `NULL` or `MISSING` (SQL: NULL never matches NULL).
pub(super) fn encode_batch_join_key(
    batch: &ColumnBatch,
    row: usize,
    key_fields: &[PathExpr],
    resolved_keys: &[Option<ResolvedColumn>],
    out: &mut Vec<u8>,
) -> bool {
    out.clear();
    for (k_idx, key_path) in key_fields.iter().enumerate() {
        let Some(res) = resolved_keys[k_idx] else {
            return false;
        };
        if res.is_direct(key_path) {
            if is_column_absent(&batch.columns[res.index], row) {
                return false;
            }
            encode_column(&batch.columns[res.index], row, out);
        } else {
            let val = extract_path_value(batch, row, key_path, res);
            if matches!(val, Value::Null | Value::Missing) {
                return false;
            }
            encode_key_value(&val, out);
        }
    }
    true
}

/// Key paths, resolved column indices, and partition hash seed for build-side scatter.
pub(super) struct JoinScatterKeys<'a> {
    pub(super) key_fields: &'a [PathExpr],
    pub(super) resolved_keys: &'a [Option<ResolvedColumn>],
    pub(super) seed: u64,
}

/// Flush accumulated `BuildColumn` rows `0..num_rows` into `writers` partitioned by `keys.seed`,
/// optionally appending a trailing `GRACE_RIGHT_SEQ_COLUMN` and routing absent-key rows to
/// `absent_writer` for `FULL OUTER JOIN`.
pub(super) fn flush_build_columns_to_partitions_with_seq(
    columns: &[BuildColumn],
    names: &[String],
    num_rows: usize,
    keys: &JoinScatterKeys<'_>,
    writers: &mut PartitionedSpillWriter,
    mut absent_writer: Option<&mut SpillBlockWriter>,
    mut right_seq: Option<&mut i64>,
) -> StreamResult<()> {
    let num_parts = writers.num_parts();
    let mut key_buf = Vec::new();
    let mut part_rows: Vec<Vec<usize>> = (0..num_parts).map(|_| Vec::new()).collect();
    let mut absent_rows: Vec<usize> = Vec::new();
    let mut offset = 0usize;
    while offset < num_rows {
        let end = (offset + BATCH_SIZE).min(num_rows);
        let indices: Vec<u32> = (offset as u32..end as u32).collect();
        let n = indices.len();
        let mut chunk_cols: Vec<TypedColumn> = columns
            .iter()
            .map(|c| c.gather(&indices, UnmatchedFill::Missing))
            .collect();
        let mut chunk_names = names.to_vec();
        if let Some(seq_counter) = right_seq.as_deref_mut() {
            let start = *seq_counter;
            let seq_vec: Vec<i64> = (start..start + n as i64).collect();
            *seq_counter += n as i64;
            chunk_cols.push(TypedColumn::Int64 {
                data: PaddedVec::from_vec(seq_vec),
                null: Bitmap::all_set(n),
                missing: Bitmap::all_set(n),
            });
            chunk_names.push(GRACE_RIGHT_SEQ_COLUMN.to_string());
        }
        let chunk = ColumnBatch {
            columns: chunk_cols,
            names: chunk_names,
            selection: SelectionVector::All,
            len: n,
        };
        for p in &mut part_rows {
            p.clear();
        }
        absent_rows.clear();
        for r in 0..chunk.len {
            if encode_batch_join_key(&chunk, r, keys.key_fields, keys.resolved_keys, &mut key_buf) {
                let p = (partition_hash(&key_buf, keys.seed) as usize) % num_parts;
                part_rows[p].push(r);
            } else if absent_writer.is_some() {
                absent_rows.push(r);
            }
        }
        if let Some(aw) = absent_writer.as_deref_mut() {
            if !absent_rows.is_empty() {
                encode_batch_rows(&chunk, Some(&absent_rows), aw.buf());
                aw.maybe_flush()?;
            }
        }
        for (p, rows) in part_rows.iter().enumerate() {
            if !rows.is_empty() {
                encode_batch_rows(&chunk, Some(rows), writers.buf(p));
                writers.maybe_flush(p)?;
            }
        }
        offset = end;
    }
    Ok(())
}

/// Scatter active non-absent-key rows from `batch` (starting at `start_row`) into `writers`,
/// invoking `on_key` with each row's encoded canonical key bytes.
fn scatter_batch_with_hook(
    batch: &ColumnBatch,
    start_row: usize,
    keys: &JoinScatterKeys<'_>,
    writers: &mut PartitionedSpillWriter,
    part_rows: &mut [Vec<usize>],
    key_buf: &mut Vec<u8>,
    mut on_key: impl FnMut(&[u8]),
) -> StreamResult<()> {
    let num_parts = writers.num_parts();
    for p in part_rows.iter_mut() {
        p.clear();
    }
    for row in start_row..batch.len {
        if !batch.selection.is_active(row, batch.len) {
            continue;
        }
        if encode_batch_join_key(batch, row, keys.key_fields, keys.resolved_keys, key_buf) {
            on_key(key_buf);
            let p = (partition_hash(key_buf, keys.seed) as usize) % num_parts;
            part_rows[p].push(row);
        }
    }
    for (p, rows) in part_rows.iter().enumerate() {
        if !rows.is_empty() {
            encode_batch_rows(batch, Some(rows), writers.buf(p));
            writers.maybe_flush(p)?;
        }
    }
    Ok(())
}

/// Scatter active rows from `batch` (starting at `start_row`) into `writers`, optionally appending
/// `GRACE_RIGHT_SEQ_COLUMN` and routing absent-key rows into `absent_writer` (`FULL OUTER JOIN`).
#[allow(clippy::too_many_arguments)]
pub(super) fn scatter_right_batch_with_seq(
    batch: &mut ColumnBatch,
    start_row: usize,
    keys: &JoinScatterKeys<'_>,
    writers: &mut PartitionedSpillWriter,
    absent_writer: Option<&mut SpillBlockWriter>,
    right_seq: Option<&mut i64>,
    part_rows: &mut [Vec<usize>],
    key_buf: &mut Vec<u8>,
) -> StreamResult<()> {
    let Some(seq_counter) = right_seq else {
        return scatter_batch_with_hook(batch, start_row, keys, writers, part_rows, key_buf, |_| {});
    };
    let num_parts = writers.num_parts();
    for p in part_rows.iter_mut() {
        p.clear();
    }
    let mut absent_rows: Vec<usize> = Vec::new();
    let mut seq_vec = vec![0i64; batch.len];
    for (row, seq_slot) in seq_vec.iter_mut().enumerate().take(batch.len).skip(start_row) {
        if !batch.selection.is_active(row, batch.len) {
            continue;
        }
        *seq_slot = *seq_counter;
        *seq_counter += 1;
        if encode_batch_join_key(batch, row, keys.key_fields, keys.resolved_keys, key_buf) {
            let p = (partition_hash(key_buf, keys.seed) as usize) % num_parts;
            part_rows[p].push(row);
        } else if absent_writer.is_some() {
            absent_rows.push(row);
        }
    }
    let n = batch.len;
    batch.columns.push(TypedColumn::Int64 {
        data: PaddedVec::from_vec(seq_vec),
        null: Bitmap::all_set(n),
        missing: Bitmap::all_set(n),
    });
    batch.names.push(GRACE_RIGHT_SEQ_COLUMN.to_string());

    let res = (|| -> StreamResult<()> {
        if let Some(aw) = absent_writer {
            if !absent_rows.is_empty() {
                encode_batch_rows(batch, Some(&absent_rows), aw.buf());
                aw.maybe_flush()?;
            }
        }
        for (p, rows) in part_rows.iter().enumerate() {
            if !rows.is_empty() {
                encode_batch_rows(batch, Some(rows), writers.buf(p));
                writers.maybe_flush(p)?;
            }
        }
        Ok(())
    })();
    batch.columns.pop();
    batch.names.pop();
    res
}

/// Scatter active non-absent-key rows from `batch` (starting at `start_row`) into `writers`.
pub(super) fn scatter_right_batch(
    batch: &ColumnBatch,
    start_row: usize,
    keys: &JoinScatterKeys<'_>,
    writers: &mut PartitionedSpillWriter,
    part_rows: &mut [Vec<usize>],
    key_buf: &mut Vec<u8>,
) -> StreamResult<()> {
    scatter_batch_with_hook(batch, start_row, keys, writers, part_rows, key_buf, |_| {})
}

/// Streaming reader decoding LZ4-compressed columnar [`ColumnBatch`]es from one [`SpillSegment`].
struct SpillBatchStream {
    reader: SpillBlockReader,
    schema: BatchSchema,
    scopes: Vec<ColumnScope>,
}

impl SpillBatchStream {
    fn open(seg: SpillSegment, names: Vec<String>, scopes: Vec<ColumnScope>) -> Self {
        let types = vec![ColumnType::Mixed; names.len()];
        Self {
            reader: SpillBlockReader::open(seg),
            schema: BatchSchema { names, types },
            scopes,
        }
    }
}

impl BatchStream for SpillBatchStream {
    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        if self.reader.is_exhausted() {
            return Ok(None);
        }
        let batch = decode_batch(&mut self.reader, self.schema.names.clone()).map_err(spill_io_error)?;
        Ok(Some(batch))
    }

    fn schema(&self) -> &BatchSchema {
        &self.schema
    }

    fn scopes(&self) -> &[ColumnScope] {
        &self.scopes
    }

    fn close(&self) {}
}

struct GraceProbeConfig {
    left_orig_names: Vec<String>,
    left_orig_scopes: Vec<ColumnScope>,
    left_names_with_seq: Vec<String>,
    left_scopes_with_seq: Vec<ColumnScope>,
    left_num_cols: usize,
    left_saw_any_row: bool,
    left_first_row_present: Vec<bool>,
    left_key_fields: Vec<PathExpr>,
    resolved_left_keys: Vec<Option<ResolvedColumn>>,
    right_names: Vec<String>,
    right_scopes: Vec<ColumnScope>,
    right_names_with_seq: Vec<String>,
    right_scopes_with_seq: Vec<ColumnScope>,
    right_key_fields: Vec<PathExpr>,
    resolved_right_keys: Vec<Option<ResolvedColumn>>,
    first_row_present: Vec<bool>,
    first_row_present_with_seq: Vec<bool>,
    saw_any_row: bool,
    has_right_seq: bool,
    check_absent_key_errors: bool,
    residual: Option<Formula>,
    join_type: LogicalJoinType,
    projections: Option<ScopedProjections>,
    variables: Variables,
    registry: Arc<FunctionRegistry>,
    tracker: MemoryTracker,
}

enum GraceState {
    Pending(Box<GracePending>),
    Draining(GraceDraining),
    Done,
}

struct GracePending {
    left: Box<dyn BatchStream>,
    spilled_right: SpilledRightJoinTable,
    left_key_fields: Vec<PathExpr>,
    residual: Option<Formula>,
    join_type: LogicalJoinType,
    check_absent_key_errors: bool,
    projections: Option<ScopedProjections>,
    variables: Variables,
    registry: Arc<FunctionRegistry>,
}

struct GraceDraining {
    drain: GraceDrain<Vec<Value>>,
    max_batch_bytes: usize,
}

/// External Grace Hash Join operator (`INNER`, `LEFT`, and `RIGHT`, arbitrary residual predicates).
pub(crate) struct GraceHashJoinOperator {
    state: GraceState,
    schema: BatchSchema,
    scopes: Vec<ColumnScope>,
    left_plan: Option<CapturedPlan>,
    right_plan: Option<CapturedPlan>,
}

impl GraceHashJoinOperator {
    pub(crate) fn new(
        left: Box<dyn BatchStream>,
        spilled_right: SpilledRightJoinTable,
        spec: JoinProbeSpec<'_>,
    ) -> Self {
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
        let meta_table = HashJoinTable::empty_with_metadata(
            spilled_right.names.clone(),
            spilled_right.scopes.clone(),
            spilled_right.first_row_present.clone(),
            spilled_right.saw_any_row,
        );
        let plan = meta_table.output_plan(&left_schema, &left_scopes, join_type, projections);
        let schema = BatchSchema {
            types: vec![ColumnType::Mixed; plan.schema.names.len()],
            names: plan.schema.names,
        };
        let scopes = plan.scopes;
        Self {
            state: GraceState::Pending(Box::new(GracePending {
                left,
                spilled_right,
                left_key_fields,
                residual,
                join_type,
                check_absent_key_errors: false,
                projections: projections.cloned(),
                variables,
                registry,
            })),
            schema,
            scopes,
            left_plan: None,
            right_plan: None,
        }
    }

    pub(crate) fn with_right_plan(mut self, right_plan: CapturedPlan) -> Self {
        self.right_plan = Some(right_plan);
        self
    }

    pub(crate) fn with_absent_key_check(mut self, enable: bool) -> Self {
        if let GraceState::Pending(ref mut pending) = self.state {
            pending.check_absent_key_errors = enable && pending.residual.is_some();
        }
        self
    }

    fn execute_grace(pending: GracePending, left_plan_slot: &mut Option<CapturedPlan>) -> StreamResult<GraceDraining> {
        let GracePending {
            mut left,
            spilled_right,
            left_key_fields,
            residual,
            join_type,
            check_absent_key_errors,
            projections,
            variables,
            registry,
        } = pending;

        let tracker = spilled_right.tracker.clone();
        let num_parts = spilled_right.segments.len();
        let (_, flush_bytes) = choose_hash_partitions(tracker.limit());

        let left_orig_names = left.schema().names.clone();
        let left_orig_scopes = left.scopes().to_vec();
        let left_num_cols = left_orig_names.len();
        let resolved_left_keys: Vec<Option<ResolvedColumn>> = left_key_fields
            .iter()
            .map(|p| resolve_column_path_detail(&left_orig_names, &left_orig_scopes, p))
            .collect();
        let resolved_right_keys: Vec<Option<ResolvedColumn>> = spilled_right
            .right_key_fields
            .iter()
            .map(|p| resolve_column_path_detail(&spilled_right.names, &spilled_right.scopes, p))
            .collect();

        let mut left_names_with_seq = left_orig_names.clone();
        left_names_with_seq.push(GRACE_SEQ_COLUMN.to_string());
        let mut left_scopes_with_seq = left_orig_scopes.clone();
        left_scopes_with_seq.push(ColumnScope::QualifiedOnly {
            alias: "\u{0}".to_string(),
        });

        let mut right_names_with_seq = spilled_right.names.clone();
        let mut right_scopes_with_seq = spilled_right.scopes.clone();
        let mut first_row_present_with_seq = spilled_right.first_row_present.clone();
        if spilled_right.has_right_seq {
            right_names_with_seq.push(GRACE_RIGHT_SEQ_COLUMN.to_string());
            right_scopes_with_seq.push(ColumnScope::QualifiedOnly {
                alias: "\u{0}".to_string(),
            });
            first_row_present_with_seq.push(false);
        }

        let is_left_outer = matches!(
            join_type,
            LogicalJoinType::Left | LogicalJoinType::Right | LogicalJoinType::Full
        );
        let mut left_writer = PartitionedSpillWriter::create(&tracker, num_parts, flush_bytes)?;
        let mut absent_writer = if is_left_outer || check_absent_key_errors {
            Some(SpillBlockWriter::create(&tracker, flush_bytes)?)
        } else {
            None
        };

        let mut part_rows: Vec<Vec<usize>> = (0..num_parts).map(|_| Vec::new()).collect();
        let mut absent_rows: Vec<usize> = Vec::new();
        let mut key_buf = Vec::new();
        let mut left_seq: u64 = 0;
        let mut left_saw_any_row = false;
        let mut left_first_row_present = vec![false; left_num_cols];
        let mut error_state = GraceErrorState::new();

        loop {
            let mut batch = match left.next_batch() {
                Ok(Some(batch)) => batch,
                Ok(None) => break,
                Err(err) => {
                    // Preserve pipelined semantics (`chainedJoin_eq_materialized_of_ok` /
                    // `graceHashJoin_eq_joinSpec`): `MemoryBudgetExceeded` fails immediately,
                    // while upstream row/I/O errors defer behind `0..left_seq` so earlier rows,
                    // earlier residual errors, or downstream `LIMIT` take precedence.
                    if let Err(fatal) = error_state.record_upstream_left_error(left_seq, err) {
                        *left_plan_slot = Some(CapturedPlan::capture(PlanChild::Batch(left.as_ref())));
                        left.close();
                        return Err(fatal);
                    }
                    break;
                }
            };
            let mut seq_vec = vec![0i64; batch.len];
            for p in &mut part_rows {
                p.clear();
            }
            absent_rows.clear();

            for (row, seq_slot) in seq_vec.iter_mut().enumerate().take(batch.len) {
                if !batch.selection.is_active(row, batch.len) {
                    continue;
                }
                if !left_saw_any_row {
                    left_saw_any_row = true;
                    for (c, col) in batch.columns[..left_num_cols].iter().enumerate() {
                        left_first_row_present[c] = !is_column_missing(col, row);
                    }
                }
                *seq_slot = left_seq as i64;
                left_seq += 1;
                if encode_batch_join_key(&batch, row, &left_key_fields, &resolved_left_keys, &mut key_buf) {
                    let p = (partition_hash(&key_buf, 0) as usize) % num_parts;
                    part_rows[p].push(row);
                } else if absent_writer.is_some() {
                    absent_rows.push(row);
                }
            }

            // Append hidden sequence column so each spilled left batch carries exact global ordinals.
            let n = batch.len;
            batch.columns.push(TypedColumn::Int64 {
                data: PaddedVec::from_vec(seq_vec),
                null: Bitmap::all_set(n),
                missing: Bitmap::all_set(n),
            });
            batch.names.push(GRACE_SEQ_COLUMN.to_string());

            if let Some(aw) = absent_writer.as_mut() {
                if !absent_rows.is_empty() {
                    encode_batch_rows(&batch, Some(&absent_rows), aw.buf());
                    aw.maybe_flush()?;
                }
            }
            for (p, rows) in part_rows.iter().enumerate() {
                if !rows.is_empty() {
                    encode_batch_rows(&batch, Some(rows), left_writer.buf(p));
                    left_writer.maybe_flush(p)?;
                }
            }
        }
        *left_plan_slot = Some(CapturedPlan::capture(PlanChild::Batch(left.as_ref())));
        left.close();

        let absent_seg = match absent_writer {
            Some(aw) => aw.finish()?,
            None => None,
        };
        let left_segs = left_writer.finish()?;

        let cfg = GraceProbeConfig {
            left_orig_names,
            left_orig_scopes,
            left_names_with_seq,
            left_scopes_with_seq,
            left_num_cols,
            left_saw_any_row,
            left_first_row_present,
            left_key_fields,
            resolved_left_keys,
            right_names: spilled_right.names,
            right_scopes: spilled_right.scopes,
            right_names_with_seq,
            right_scopes_with_seq,
            right_key_fields: spilled_right.right_key_fields,
            resolved_right_keys,
            first_row_present: spilled_right.first_row_present,
            first_row_present_with_seq,
            saw_any_row: spilled_right.saw_any_row,
            has_right_seq: spilled_right.has_right_seq,
            check_absent_key_errors,
            residual,
            join_type,
            projections,
            variables,
            registry,
            tracker: tracker.clone(),
        };

        if cfg.check_absent_key_errors && (absent_seg.is_some() || spilled_right.absent_segment.is_some()) {
            check_batch_grace_absent_errors(
                &cfg,
                &spilled_right.segments,
                &left_segs,
                absent_seg.as_ref(),
                spilled_right.absent_segment.as_ref(),
                &mut error_state,
            )?;
        }

        let drain = execute_grace_partitions(
            &cfg,
            spilled_right.segments,
            left_segs,
            absent_seg,
            spilled_right.absent_segment,
            error_state,
        )?;
        Ok(GraceDraining {
            drain,
            max_batch_bytes: spill_output_batch_bytes(tracker.limit()),
        })
    }
}

impl GraceBackend for GraceProbeConfig {
    type OutputItem = Vec<Value>;
    type PartitionTable = Arc<HashJoinTable>;

    fn tracker(&self) -> &MemoryTracker {
        &self.tracker
    }

    fn is_outer(&self) -> bool {
        matches!(
            self.join_type,
            LogicalJoinType::Left | LogicalJoinType::Right | LogicalJoinType::Full
        )
    }

    fn is_right_outer(&self) -> bool {
        self.join_type == LogicalJoinType::Full
    }

    fn try_load_right_partition(&self, right_seg: &SpillSegment) -> StreamResult<Option<Self::PartitionTable>> {
        let right_stream = Box::new(SpillBatchStream::open(
            right_seg.clone(),
            self.right_names_with_seq.clone(),
            self.right_scopes_with_seq.clone(),
        ));
        match HashJoinTable::build_partition_in(
            right_stream,
            &self.right_key_fields,
            self.first_row_present_with_seq.clone(),
            self.saw_any_row,
            self.tracker.clone(),
        ) {
            Ok(table) => Ok(Some(table)),
            Err(StreamError::MemoryBudgetExceeded) => Ok(None),
            Err(err) => Err(err),
        }
    }

    fn repartition_right(
        &self,
        right_seg: SpillSegment,
        sub_parts: usize,
        sub_flush: usize,
        next_seed: u64,
    ) -> StreamResult<RightRepartition> {
        let mut sub_r_writer = PartitionedSpillWriter::create(&self.tracker, sub_parts, sub_flush)?;
        let mut part_rows: Vec<Vec<usize>> = (0..sub_parts).map(|_| Vec::new()).collect();
        let mut key_buf = Vec::new();
        let mut part_seen = vec![false; sub_parts];
        let mut non_empty_parts = 0usize;
        let mut first_key: Option<Vec<u8>> = None;
        let mut has_multiple_keys = false;
        let mut r_reader = SpillBlockReader::open(right_seg);
        let scatter_keys = JoinScatterKeys {
            key_fields: &self.right_key_fields,
            resolved_keys: &self.resolved_right_keys,
            seed: next_seed,
        };
        while !r_reader.is_exhausted() {
            let batch = decode_batch(&mut r_reader, self.right_names_with_seq.clone()).map_err(spill_io_error)?;
            scatter_batch_with_hook(
                &batch,
                0,
                &scatter_keys,
                &mut sub_r_writer,
                &mut part_rows,
                &mut key_buf,
                |key| {
                    if !has_multiple_keys {
                        match &first_key {
                            None => first_key = Some(key.to_vec()),
                            Some(first) if first.as_slice() != key => has_multiple_keys = true,
                            Some(_) => {}
                        }
                    }
                },
            )?;
            for (p, rows) in part_rows.iter().enumerate() {
                if !rows.is_empty() && !part_seen[p] {
                    part_seen[p] = true;
                    non_empty_parts += 1;
                }
            }
        }
        Ok(RightRepartition {
            segments: sub_r_writer.finish()?,
            non_empty_parts,
            has_multiple_keys,
        })
    }

    fn repartition_left(
        &self,
        left_seg: SpillSegment,
        sub_parts: usize,
        sub_flush: usize,
        next_seed: u64,
    ) -> StreamResult<Vec<Option<SpillSegment>>> {
        let mut sub_l_writer = PartitionedSpillWriter::create(&self.tracker, sub_parts, sub_flush)?;
        let mut part_rows: Vec<Vec<usize>> = (0..sub_parts).map(|_| Vec::new()).collect();
        let mut key_buf = Vec::new();
        let mut l_reader = SpillBlockReader::open(left_seg);
        let scatter_keys = JoinScatterKeys {
            key_fields: &self.left_key_fields,
            resolved_keys: &self.resolved_left_keys,
            seed: next_seed,
        };
        while !l_reader.is_exhausted() {
            let batch = decode_batch(&mut l_reader, self.left_names_with_seq.clone()).map_err(spill_io_error)?;
            scatter_right_batch(
                &batch,
                0,
                &scatter_keys,
                &mut sub_l_writer,
                &mut part_rows,
                &mut key_buf,
            )?;
        }
        sub_l_writer.finish()
    }

    fn probe_partition(
        &self,
        table: Option<Self::PartitionTable>,
        left_seg: SpillSegment,
        runs: &mut SpilledRuns,
        error_state: &mut GraceErrorState,
    ) -> StreamResult<()> {
        let table = table.unwrap_or_else(|| {
            HashJoinTable::empty_with_metadata(
                self.right_names_with_seq.clone(),
                self.right_scopes_with_seq.clone(),
                self.first_row_present_with_seq.clone(),
                self.saw_any_row,
            )
        });
        let (_, flush_bytes) = choose_hash_partitions(self.tracker.limit());
        let left_stream = Box::new(SpillBatchStream::open(
            left_seg,
            self.left_names_with_seq.clone(),
            self.left_scopes_with_seq.clone(),
        ));
        let mut probe_op = BatchHashJoinOperator::new(
            left_stream,
            table,
            JoinProbeSpec {
                left_key_fields: self.left_key_fields.clone(),
                residual: self.residual.clone(),
                join_type: self.join_type,
                projections: self.projections.as_ref(),
                variables: self.variables.clone(),
                registry: self.registry.clone(),
            },
        )
        .with_grace_seq_col(self.left_num_cols)
        .with_global_left_metadata(self.left_saw_any_row, self.left_first_row_present.clone());

        let left_seq_col = probe_op.grace_left_seq_out_col();
        let right_seq_col = probe_op.grace_right_seq_out_col();
        let mut run_writer = runs.begin_run_with_flush(flush_bytes)?;
        let mut prev_seq: Option<u64> = None;
        let mut match_idx: u32 = 0;

        loop {
            match probe_op.next_batch() {
                Ok(Some(batch)) => {
                    let total_cols = batch.columns.len();
                    let hidden_count = 1 + usize::from(right_seq_col.is_some());
                    let out_cols = total_cols.saturating_sub(hidden_count);
                    let mut cutoff_hit = false;
                    for row in 0..batch.len {
                        if !batch.selection.is_active(row, batch.len) {
                            continue;
                        }
                        let (seq, row_match_idx) = if !is_column_missing(&batch.columns[left_seq_col], row) {
                            let TypedColumn::Int64 { data: seq_data, .. } = &batch.columns[left_seq_col] else {
                                unreachable!("grace sequence column is always Int64");
                            };
                            let seq = seq_data[row] as u64;
                            if error_state.exceeds_cutoff(seq) {
                                cutoff_hit = true;
                                break;
                            }
                            if prev_seq == Some(seq) {
                                match_idx = match_idx.saturating_add(1);
                            } else {
                                debug_assert!(prev_seq.is_none_or(|p| p < seq));
                                prev_seq = Some(seq);
                                match_idx = 0;
                            }
                            let ordered_idx = if let Some(rcol) = right_seq_col {
                                if is_column_missing(&batch.columns[rcol], row) {
                                    u32::MAX
                                } else {
                                    let TypedColumn::Int64 { data: rseq_data, .. } = &batch.columns[rcol] else {
                                        unreachable!("grace right sequence column is always Int64");
                                    };
                                    rseq_data[row] as u32
                                }
                            } else {
                                match_idx
                            };
                            (seq, ordered_idx)
                        } else {
                            // Unmatched right row emitted by `FULL OUTER JOIN` after left EOF.
                            if error_state.exceeds_cutoff(u64::MAX) {
                                cutoff_hit = true;
                                break;
                            }
                            let rcol = right_seq_col.expect("GRACE_RIGHT_SEQ_COLUMN present for FULL OUTER JOIN");
                            let TypedColumn::Int64 { data: rseq_data, .. } = &batch.columns[rcol] else {
                                unreachable!("grace right sequence column is always Int64");
                            };
                            (u64::MAX, rseq_data[row] as u32)
                        };
                        let mut values = Vec::with_capacity(out_cols);
                        for (c, col) in batch.columns.iter().enumerate() {
                            if c == left_seq_col || right_seq_col == Some(c) {
                                continue;
                            }
                            values.push(BatchToRowAdapter::extract_value(col, row));
                        }
                        (seq, row_match_idx, values).encode(run_writer.row());
                        run_writer.end_row()?;
                    }
                    if cutoff_hit {
                        break;
                    }
                }
                Ok(None) => break,
                Err(err) => {
                    let fail_seq = probe_op.last_failed_left_seq().unwrap_or(0);
                    error_state.record_at(fail_seq, probe_op.last_failed_right_seq().unwrap_or(u32::MAX), err);
                    break;
                }
            }
        }
        probe_op.close();
        run_writer.finish()?;
        Ok(())
    }

    fn emit_unmatched_right_segment(
        &self,
        right_seg: SpillSegment,
        runs: &mut SpilledRuns,
        error_state: &mut GraceErrorState,
    ) -> StreamResult<()> {
        if !self.is_right_outer() || !self.has_right_seq || error_state.exceeds_cutoff(u64::MAX) {
            return Ok(());
        }
        let left_schema = BatchSchema {
            types: vec![ColumnType::Mixed; self.left_orig_names.len()],
            names: self.left_orig_names.clone(),
        };
        let meta_table = HashJoinTable::empty_with_metadata(
            self.right_names.clone(),
            self.right_scopes.clone(),
            self.first_row_present.clone(),
            self.saw_any_row,
        );
        let plan = meta_table.output_plan(
            &left_schema,
            &self.left_orig_scopes,
            self.join_type,
            self.projections.as_ref(),
        );
        let left_values: Vec<Value> = plan
            .left_specs
            .iter()
            .map(|lspec| {
                if lspec.null_when_unmatched
                    && self.left_saw_any_row
                    && self
                        .left_first_row_present
                        .get(lspec.left_col)
                        .copied()
                        .unwrap_or(false)
                {
                    Value::Null
                } else {
                    Value::Missing
                }
            })
            .collect();

        let (_, flush_bytes) = choose_hash_partitions(self.tracker.limit());
        let mut run_writer = runs.begin_run_with_flush(flush_bytes)?;
        let right_seq_col = self.right_names.len();
        let mut reader = SpillBlockReader::open(right_seg);
        while !reader.is_exhausted() {
            let batch = decode_batch(&mut reader, self.right_names_with_seq.clone()).map_err(spill_io_error)?;
            let TypedColumn::Int64 { data: rseq_data, .. } = &batch.columns[right_seq_col] else {
                unreachable!("grace right sequence column is always Int64");
            };
            for row in 0..batch.len {
                if !batch.selection.is_active(row, batch.len) {
                    continue;
                }
                let mut values = Vec::with_capacity(plan.schema.names.len());
                values.extend(left_values.iter().cloned());
                for rspec in &plan.right_specs {
                    let rv = BatchToRowAdapter::extract_value(&batch.columns[rspec.right_col], row);
                    let val = if let Some(left_fb_idx) = rspec.left_bare_fallback {
                        if matches!(rv, Value::Missing)
                            && self.left_saw_any_row
                            && self.left_first_row_present.get(left_fb_idx).copied().unwrap_or(false)
                        {
                            Value::Null
                        } else {
                            rv
                        }
                    } else {
                        rv
                    };
                    values.push(val);
                }
                (u64::MAX, rseq_data[row] as u32, values).encode(run_writer.row());
                run_writer.end_row()?;
            }
        }
        run_writer.finish()?;
        Ok(())
    }
}

impl BatchStream for GraceHashJoinOperator {
    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        if matches!(self.state, GraceState::Pending(_)) {
            let prev = std::mem::replace(&mut self.state, GraceState::Done);
            let GraceState::Pending(pending) = prev else {
                unreachable!();
            };
            let draining = Self::execute_grace(*pending, &mut self.left_plan)?;
            self.state = GraceState::Draining(draining);
        }

        let GraceState::Draining(draining) = &mut self.state else {
            return Ok(None);
        };

        let chunk = match draining
            .drain
            .next_chunk(SPILL_OUTPUT_BATCH_ROWS, draining.max_batch_bytes, |row| {
                row.iter().fold(0usize, |acc, val| {
                    acc.saturating_add(std::mem::size_of::<Value>() + estimate_value(val))
                })
            }) {
            Ok(Some(rows)) => rows,
            Ok(None) => {
                self.state = GraceState::Done;
                return Ok(None);
            }
            Err(err) => {
                self.state = GraceState::Done;
                return Err(err);
            }
        };

        let row_count = chunk.len();
        let num_cols = self.schema.names.len();
        let mut builders: Vec<crate::execution::batch_groupby::TypedColumnBuilder> = (0..num_cols)
            .map(|_| crate::execution::batch_groupby::TypedColumnBuilder::with_capacity(row_count))
            .collect();
        for row in chunk {
            for (builder, val) in builders.iter_mut().zip(row) {
                builder.push_value(val);
            }
        }
        let columns = builders.into_iter().map(|b| b.finish()).collect();
        Ok(Some(ColumnBatch {
            columns,
            names: self.schema.names.clone(),
            selection: SelectionVector::All,
            len: row_count,
        }))
    }

    fn plan_children(&self) -> Vec<PlanChild<'_>> {
        let left_child = if let Some(ref lp) = self.left_plan {
            Some(PlanChild::Captured(lp))
        } else if let GraceState::Pending(ref pending) = self.state {
            Some(PlanChild::Batch(pending.left.as_ref()))
        } else {
            None
        };
        join_plan_children(left_child, self.right_plan.as_ref())
    }

    fn schema(&self) -> &BatchSchema {
        &self.schema
    }

    fn scopes(&self) -> &[ColumnScope] {
        &self.scopes
    }

    fn close(&self) {
        if let GraceState::Pending(pending) = &self.state {
            pending.left.close();
        }
    }
}

struct EmptyScopedBatchStream {
    schema: BatchSchema,
    scopes: Vec<ColumnScope>,
}

impl BatchStream for EmptyScopedBatchStream {
    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        Ok(None)
    }

    fn schema(&self) -> &BatchSchema {
        &self.schema
    }

    fn scopes(&self) -> &[ColumnScope] {
        &self.scopes
    }

    fn close(&self) {}
}

/// Evaluate `residual` across every spilled `(left, right)` pair where at least one side has an
/// absent (`NULL`/`MISSING`) equi-key and no remaining equi-key is definitely `FALSE`, recording
/// the earliest failing `(left_seq, right_seq)` into `error_state` in bounded memory.
fn segment_value_summaries(
    seg: &SpillSegment,
    names: &[String],
) -> StreamResult<Vec<crate::execution::batch::value_type_mask::ValueSummary>> {
    use crate::execution::batch::value_type_mask::ValueSummary;
    let mut summaries = vec![ValueSummary::EMPTY; names.len()];
    let mut reader = SpillBlockReader::open(seg.clone());
    while !reader.is_exhausted() {
        let batch = decode_batch(&mut reader, names.to_vec()).map_err(spill_io_error)?;
        for (c, col) in batch.columns.iter().enumerate() {
            summaries[c] = summaries[c].union(col.present_value_summary(batch.len));
        }
    }
    Ok(summaries)
}

fn check_batch_grace_absent_errors(
    cfg: &GraceProbeConfig,
    right_segs: &[Option<SpillSegment>],
    left_segs: &[Option<SpillSegment>],
    absent_left: Option<&SpillSegment>,
    absent_right: Option<&SpillSegment>,
    error_state: &mut GraceErrorState,
) -> StreamResult<()> {
    const RIGHT_CHUNK: usize = 256;
    let Some(residual) = cfg.residual.as_ref() else {
        return Ok(());
    };
    let left_schema = BatchSchema {
        types: vec![ColumnType::Mixed; cfg.left_names_with_seq.len()],
        names: cfg.left_names_with_seq.clone(),
    };
    let empty_right = HashJoinTable::empty_with_metadata(
        cfg.right_names_with_seq.clone(),
        cfg.right_scopes_with_seq.clone(),
        cfg.first_row_present_with_seq.clone(),
        cfg.saw_any_row,
    );
    let plan = empty_right.output_plan(
        &left_schema,
        &cfg.left_scopes_with_seq,
        cfg.join_type,
        cfg.projections.as_ref(),
    );
    let folded_residual = residual.clone().fold_constants();
    let check_pair = |lseg: &SpillSegment,
                      lsummaries: &[crate::execution::batch::value_type_mask::ValueSummary],
                      rseg: &SpillSegment,
                      rsummaries: &[crate::execution::batch::value_type_mask::ValueSummary],
                      error_state: &mut GraceErrorState|
     -> StreamResult<()> {
        let col_summaries = build_residual_value_summaries(lsummaries, rsummaries, &plan.residual_right_specs);
        if formula_error_free_for_columns(
            &folded_residual,
            &plan.residual_names,
            &plan.residual_scopes,
            &col_summaries,
            &cfg.variables,
            &cfg.registry,
        ) {
            return Ok(());
        }
        let mut r_reader = SpillBlockReader::open(rseg.clone());
        let mut active_rows = Vec::with_capacity(RIGHT_CHUNK);
        while !r_reader.is_exhausted() {
            let r_batch = decode_batch(&mut r_reader, cfg.right_names_with_seq.clone()).map_err(spill_io_error)?;
            let mut cursor = 0usize;
            while cursor < r_batch.len {
                active_rows.clear();
                while cursor < r_batch.len && active_rows.len() < RIGHT_CHUNK {
                    if r_batch.selection.is_active(cursor, r_batch.len) {
                        active_rows.push(cursor);
                    }
                    cursor += 1;
                }
                if active_rows.is_empty() {
                    break;
                }
                let table = HashJoinTable::from_batch_rows_unindexed(
                    &r_batch,
                    &active_rows,
                    cfg.right_scopes_with_seq.clone(),
                    cfg.first_row_present_with_seq.clone(),
                    cfg.saw_any_row,
                );
                let dummy_left = Box::new(EmptyScopedBatchStream {
                    schema: left_schema.clone(),
                    scopes: cfg.left_scopes_with_seq.clone(),
                });
                let mut checker = BatchHashJoinOperator::new(
                    dummy_left,
                    table,
                    JoinProbeSpec {
                        left_key_fields: cfg.left_key_fields.clone(),
                        residual: cfg.residual.clone(),
                        join_type: cfg.join_type,
                        projections: cfg.projections.as_ref(),
                        variables: cfg.variables.clone(),
                        registry: cfg.registry.clone(),
                    },
                )
                .with_absent_key_check(cfg.right_key_fields.clone());
                let min_rseq = checker.right_row_seq(0).unwrap_or(0);
                if error_state.exceeds_cutoff_at(0, min_rseq) {
                    return Ok(());
                }
                let mut l_reader = SpillBlockReader::open(lseg.clone());
                while !l_reader.is_exhausted() {
                    let l_batch =
                        decode_batch(&mut l_reader, cfg.left_names_with_seq.clone()).map_err(spill_io_error)?;
                    if let TypedColumn::Int64 { data: lseq_data, .. } = &l_batch.columns[cfg.left_num_cols] {
                        if let Some(first_active) =
                            (0..l_batch.len).find(|&row| l_batch.selection.is_active(row, l_batch.len))
                        {
                            if error_state.exceeds_cutoff_at(lseq_data[first_active] as u64, min_rseq) {
                                break;
                            }
                        }
                    }
                    checker.check_grace_absent_batch_errors(&l_batch, cfg.left_num_cols, error_state);
                }
            }
        }
        Ok(())
    };

    let absent_right_summaries = absent_right
        .map(|seg| segment_value_summaries(seg, &cfg.right_names_with_seq))
        .transpose()?;
    if let (Some(r_abs), Some(r_abs_summaries)) = (absent_right, absent_right_summaries.as_deref()) {
        for lseg in left_segs.iter().flatten() {
            let lsummaries = segment_value_summaries(lseg, &cfg.left_names_with_seq)?;
            check_pair(lseg, &lsummaries, r_abs, r_abs_summaries, error_state)?;
        }
    }
    if let Some(l_abs) = absent_left {
        let l_abs_summaries = segment_value_summaries(l_abs, &cfg.left_names_with_seq)?;
        for rseg in right_segs.iter().flatten() {
            let rsummaries = segment_value_summaries(rseg, &cfg.right_names_with_seq)?;
            check_pair(l_abs, &l_abs_summaries, rseg, &rsummaries, error_state)?;
        }
        if let (Some(r_abs), Some(r_abs_summaries)) = (absent_right, absent_right_summaries.as_deref()) {
            check_pair(l_abs, &l_abs_summaries, r_abs, r_abs_summaries, error_state)?;
        }
    }
    Ok(())
}
