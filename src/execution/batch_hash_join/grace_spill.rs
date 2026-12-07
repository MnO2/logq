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
    BATCH_SIZE, BatchSchema, BatchStream, BatchToRowAdapter, ColumnBatch, ColumnScope, ColumnType, TypedColumn,
    resolve_column_path,
};
use crate::execution::field_analysis::ScopedProjections;
use crate::execution::group_key::{encode_column, encode_value as encode_key_value};
use crate::execution::memory::{MemoryTracker, estimate_value};
use crate::execution::sort_spill::{RunMerge, SpillHook, SpillRow, SpilledRuns};
use crate::execution::spill::{
    MAX_SPILL_RECURSION_DEPTH, PartitionedSpillWriter, SpillBlockReader, SpillBlockWriter, SpillSegment,
    choose_hash_partitions, decode_batch, encode_batch_rows, partition_hash, spill_io_error, spill_output_batch_bytes,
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
    pub(super) right_key_fields: Vec<PathExpr>,
    pub(super) tracker: MemoryTracker,
}

/// Encode the canonical join key of row `row` in `batch` into `out`. Returns `false` if any
/// equi-key column is `NULL` or `MISSING` (SQL: NULL never matches NULL).
pub(super) fn encode_batch_join_key(
    batch: &ColumnBatch,
    row: usize,
    key_fields: &[PathExpr],
    resolved_keys: &[Option<(usize, usize)>],
    out: &mut Vec<u8>,
) -> bool {
    out.clear();
    for (k_idx, key_path) in key_fields.iter().enumerate() {
        let Some((col_idx, next_seg)) = resolved_keys[k_idx] else {
            return false;
        };
        if next_seg >= key_path.path_segments.len() {
            if is_column_absent(&batch.columns[col_idx], row) {
                return false;
            }
            encode_column(&batch.columns[col_idx], row, out);
        } else {
            let val = extract_path_value(batch, row, key_path, col_idx, next_seg);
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
    pub(super) resolved_keys: &'a [Option<(usize, usize)>],
    pub(super) seed: u64,
}

/// Flush accumulated `BuildColumn` rows `0..num_rows` into `writers` partitioned by `keys.seed`.
pub(super) fn flush_build_columns_to_partitions(
    columns: &[BuildColumn],
    names: &[String],
    num_rows: usize,
    keys: &JoinScatterKeys<'_>,
    writers: &mut PartitionedSpillWriter,
) -> StreamResult<()> {
    let num_parts = writers.num_parts();
    let mut key_buf = Vec::new();
    let mut part_rows: Vec<Vec<usize>> = (0..num_parts).map(|_| Vec::new()).collect();
    let mut offset = 0usize;
    while offset < num_rows {
        let end = (offset + BATCH_SIZE).min(num_rows);
        let indices: Vec<u32> = (offset as u32..end as u32).collect();
        let chunk_cols: Vec<TypedColumn> = columns
            .iter()
            .map(|c| c.gather(&indices, UnmatchedFill::Missing))
            .collect();
        let chunk = ColumnBatch {
            columns: chunk_cols,
            names: names.to_vec(),
            selection: SelectionVector::All,
            len: indices.len(),
        };
        for p in &mut part_rows {
            p.clear();
        }
        for r in 0..chunk.len {
            if encode_batch_join_key(&chunk, r, keys.key_fields, keys.resolved_keys, &mut key_buf) {
                let p = (partition_hash(&key_buf, keys.seed) as usize) % num_parts;
                part_rows[p].push(r);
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

/// Scatter active non-absent-key rows from `batch` (starting at `start_row`) into `writers`.
pub(super) fn scatter_right_batch(
    batch: &ColumnBatch,
    start_row: usize,
    keys: &JoinScatterKeys<'_>,
    writers: &mut PartitionedSpillWriter,
    part_rows: &mut [Vec<usize>],
    key_buf: &mut Vec<u8>,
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
    left_names_with_seq: Vec<String>,
    left_scopes_with_seq: Vec<ColumnScope>,
    left_num_cols: usize,
    left_key_fields: Vec<PathExpr>,
    resolved_left_keys: Vec<Option<(usize, usize)>>,
    right_names: Vec<String>,
    right_scopes: Vec<ColumnScope>,
    right_key_fields: Vec<PathExpr>,
    resolved_right_keys: Vec<Option<(usize, usize)>>,
    first_row_present: Vec<bool>,
    saw_any_row: bool,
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
    projections: Option<ScopedProjections>,
    variables: Variables,
    registry: Arc<FunctionRegistry>,
}

struct GraceDraining {
    merge: Option<RunMerge<(u64, u32, Vec<Value>)>>,
    earliest_error: Option<(u64, StreamError)>,
    max_batch_bytes: usize,
}

/// External Grace Hash Join operator (`INNER`, `LEFT`, and `RIGHT`, arbitrary residual predicates).
pub(crate) struct GraceHashJoinOperator {
    state: GraceState,
    schema: BatchSchema,
    scopes: Vec<ColumnScope>,
    child_plans: Vec<crate::execution::plan_trace::CapturedPlan>,
}

impl GraceHashJoinOperator {
    pub(crate) fn new(
        left: Box<dyn BatchStream>,
        spilled_right: SpilledRightJoinTable,
        spec: JoinProbeSpec<'_>,
    ) -> Self {
        let left_plan = crate::execution::plan_trace::CapturedPlan::capture(
            crate::execution::plan_trace::PlanChild::Batch(left.as_ref()),
        );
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
                projections: projections.cloned(),
                variables,
                registry,
            })),
            schema,
            scopes,
            child_plans: vec![left_plan],
        }
    }

    pub(crate) fn with_right_plan(mut self, right_plan: crate::execution::plan_trace::CapturedPlan) -> Self {
        self.child_plans.push(right_plan);
        self
    }

    fn execute_grace(pending: GracePending) -> StreamResult<GraceDraining> {
        let GracePending {
            mut left,
            spilled_right,
            left_key_fields,
            residual,
            join_type,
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
        let resolved_left_keys: Vec<Option<(usize, usize)>> = left_key_fields
            .iter()
            .map(|p| resolve_column_path(&left_orig_names, &left_orig_scopes, p))
            .collect();
        let resolved_right_keys: Vec<Option<(usize, usize)>> = spilled_right
            .right_key_fields
            .iter()
            .map(|p| resolve_column_path(&spilled_right.names, &spilled_right.scopes, p))
            .collect();

        let mut left_names_with_seq = left_orig_names;
        left_names_with_seq.push(GRACE_SEQ_COLUMN.to_string());
        let mut left_scopes_with_seq = left_orig_scopes;
        left_scopes_with_seq.push(ColumnScope::QualifiedOnly {
            alias: "\u{0}".to_string(),
        });

        let mut left_writer = PartitionedSpillWriter::create(num_parts, flush_bytes)?;
        let mut absent_writer = if matches!(join_type, LogicalJoinType::Left | LogicalJoinType::Right) {
            Some(SpillBlockWriter::create(flush_bytes)?)
        } else {
            None
        };

        let mut part_rows: Vec<Vec<usize>> = (0..num_parts).map(|_| Vec::new()).collect();
        let mut absent_rows: Vec<usize> = Vec::new();
        let mut key_buf = Vec::new();
        let mut left_seq: u64 = 0;
        let mut earliest_error: Option<(u64, StreamError)> = None;

        loop {
            let mut batch = match left.next_batch() {
                Ok(Some(batch)) => batch,
                Ok(None) => break,
                Err(StreamError::MemoryBudgetExceeded) => {
                    left.close();
                    return Err(StreamError::MemoryBudgetExceeded);
                }
                Err(err) => {
                    // Preserve pipelined semantics (`chainedJoin_eq_materialized_of_ok` /
                    // `graceHashJoin_eq_joinSpec`): left rows `0..left_seq` already arrived
                    // before this upstream failure, so finish probing and draining them first.
                    // Any residual error on `seq < left_seq` or downstream error / `LIMIT`
                    // stop on `0..left_seq` then takes precedence over `err`.
                    earliest_error = Some((left_seq, err));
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
        left.close();

        let absent_seg = match absent_writer {
            Some(aw) => aw.finish()?,
            None => None,
        };
        let left_segs = left_writer.finish()?;

        let cfg = GraceProbeConfig {
            left_names_with_seq,
            left_scopes_with_seq,
            left_num_cols,
            left_key_fields,
            resolved_left_keys,
            right_names: spilled_right.names,
            right_scopes: spilled_right.scopes,
            right_key_fields: spilled_right.right_key_fields,
            resolved_right_keys,
            first_row_present: spilled_right.first_row_present,
            saw_any_row: spilled_right.saw_any_row,
            residual,
            join_type,
            projections,
            variables,
            registry,
            tracker: tracker.clone(),
        };

        let mut runs = SpilledRuns::create(SpillHook::from_env())?;

        // 1. Emit absent-key unmatched LEFT JOIN lane (cannot fail residual).
        if let Some(aseg) = absent_seg {
            let empty_table = HashJoinTable::empty_with_metadata(
                cfg.right_names.clone(),
                cfg.right_scopes.clone(),
                cfg.first_row_present.clone(),
                cfg.saw_any_row,
            );
            probe_partition_into_run(empty_table, aseg, &cfg, &mut runs, &mut earliest_error)?;
        }

        // 2. Process each hash partition pair independently; drop segments immediately after each.
        for (right_seg, left_seg) in spilled_right.segments.into_iter().zip(left_segs) {
            let Some(left_seg) = left_seg else {
                // No left rows in this partition -> drop `right_seg` immediately!
                continue;
            };
            process_grace_partition(right_seg, left_seg, 0, 0, &cfg, &mut runs, &mut earliest_error)?;
        }

        let max_batch_bytes = spill_output_batch_bytes(tracker.limit());
        let merge = if runs.is_empty() {
            None
        } else {
            Some(runs.into_merge(
                &tracker,
                Box::new(|a: &(u64, u32, Vec<Value>), b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1))),
            )?)
        };
        Ok(GraceDraining {
            merge,
            earliest_error,
            max_batch_bytes,
        })
    }
}

fn process_grace_partition(
    right_seg: Option<SpillSegment>,
    left_seg: SpillSegment,
    seed: u64,
    depth: usize,
    cfg: &GraceProbeConfig,
    runs: &mut SpilledRuns,
    earliest_error: &mut Option<(u64, StreamError)>,
) -> StreamResult<()> {
    let Some(rseg) = right_seg else {
        if matches!(cfg.join_type, LogicalJoinType::Left | LogicalJoinType::Right) {
            let empty_table = HashJoinTable::empty_with_metadata(
                cfg.right_names.clone(),
                cfg.right_scopes.clone(),
                cfg.first_row_present.clone(),
                cfg.saw_any_row,
            );
            probe_partition_into_run(empty_table, left_seg, cfg, runs, earliest_error)?;
        }
        return Ok(());
    };

    let right_stream = Box::new(SpillBatchStream::open(
        rseg.clone(),
        cfg.right_names.clone(),
        cfg.right_scopes.clone(),
    ));
    match HashJoinTable::build_partition_in(
        right_stream,
        &cfg.right_key_fields,
        cfg.first_row_present.clone(),
        cfg.saw_any_row,
        cfg.tracker.clone(),
    ) {
        Ok(table) => {
            // Reclaim right partition disk space immediately before probing.
            drop(rseg);
            probe_partition_into_run(table, left_seg, cfg, runs, earliest_error)
        }
        Err(StreamError::MemoryBudgetExceeded) if depth < MAX_SPILL_RECURSION_DEPTH => {
            let next_seed = seed + 1;
            let (sub_parts, sub_flush) = choose_hash_partitions(cfg.tracker.limit());
            let mut sub_r_writer = PartitionedSpillWriter::create(sub_parts, sub_flush)?;
            let mut sub_l_writer = PartitionedSpillWriter::create(sub_parts, sub_flush)?;
            let mut part_rows: Vec<Vec<usize>> = (0..sub_parts).map(|_| Vec::new()).collect();
            let mut key_buf = Vec::new();
            let mut non_empty_r_parts = 0usize;
            {
                let mut r_reader = SpillBlockReader::open(rseg);
                let mut part_seen = vec![false; sub_parts];
                while !r_reader.is_exhausted() {
                    let batch = decode_batch(&mut r_reader, cfg.right_names.clone()).map_err(spill_io_error)?;
                    let scatter_keys = JoinScatterKeys {
                        key_fields: &cfg.right_key_fields,
                        resolved_keys: &cfg.resolved_right_keys,
                        seed: next_seed,
                    };
                    scatter_right_batch(
                        &batch,
                        0,
                        &scatter_keys,
                        &mut sub_r_writer,
                        &mut part_rows,
                        &mut key_buf,
                    )?;
                    for (p, rows) in part_rows.iter().enumerate() {
                        if !rows.is_empty() && !part_seen[p] {
                            part_seen[p] = true;
                            non_empty_r_parts += 1;
                        }
                    }
                }
            }
            // If every key in this right partition collided into 1 sub-partition (extreme single-key
            // skew), further hashing cannot shrink it.
            if non_empty_r_parts <= 1 {
                return Err(StreamError::MemoryBudgetExceeded);
            }
            {
                let mut l_reader = SpillBlockReader::open(left_seg);
                while !l_reader.is_exhausted() {
                    let batch = decode_batch(&mut l_reader, cfg.left_names_with_seq.clone()).map_err(spill_io_error)?;
                    for p in &mut part_rows {
                        p.clear();
                    }
                    for row in 0..batch.len {
                        if !batch.selection.is_active(row, batch.len) {
                            continue;
                        }
                        if encode_batch_join_key(
                            &batch,
                            row,
                            &cfg.left_key_fields,
                            &cfg.resolved_left_keys,
                            &mut key_buf,
                        ) {
                            let p = (partition_hash(&key_buf, next_seed) as usize) % sub_parts;
                            part_rows[p].push(row);
                        }
                    }
                    for (p, rows) in part_rows.iter().enumerate() {
                        if !rows.is_empty() {
                            encode_batch_rows(&batch, Some(rows), sub_l_writer.buf(p));
                            sub_l_writer.maybe_flush(p)?;
                        }
                    }
                }
            }

            let sub_r_segs = sub_r_writer.finish()?;
            let sub_l_segs = sub_l_writer.finish()?;
            for (sr, sl) in sub_r_segs.into_iter().zip(sub_l_segs) {
                if let Some(sl) = sl {
                    process_grace_partition(sr, sl, next_seed, depth + 1, cfg, runs, earliest_error)?;
                }
            }
            Ok(())
        }
        Err(err) => Err(err),
    }
}

fn probe_partition_into_run(
    table: Arc<HashJoinTable>,
    left_seg: SpillSegment,
    cfg: &GraceProbeConfig,
    runs: &mut SpilledRuns,
    earliest_error: &mut Option<(u64, StreamError)>,
) -> StreamResult<()> {
    let (_, flush_bytes) = choose_hash_partitions(cfg.tracker.limit());
    let left_stream = Box::new(SpillBatchStream::open(
        left_seg,
        cfg.left_names_with_seq.clone(),
        cfg.left_scopes_with_seq.clone(),
    ));
    let mut probe_op = BatchHashJoinOperator::new(
        left_stream,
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
    .with_grace_seq_col(cfg.left_num_cols);

    let seq_col = cfg.left_num_cols;
    let mut run_writer = SpillBlockWriter::create(flush_bytes)?;
    let mut prev_seq: Option<u64> = None;
    let mut match_idx: u32 = 0;

    loop {
        match probe_op.next_batch() {
            Ok(Some(batch)) => {
                let total_cols = batch.columns.len();
                let out_cols = total_cols.saturating_sub(1);
                let TypedColumn::Int64 { data: seq_data, .. } = &batch.columns[seq_col] else {
                    unreachable!("grace sequence column is always Int64");
                };
                let mut cutoff_hit = false;
                for row in 0..batch.len {
                    if !batch.selection.is_active(row, batch.len) {
                        continue;
                    }
                    let seq = seq_data[row] as u64;
                    if let Some((err_seq, _)) = earliest_error {
                        if seq > *err_seq {
                            cutoff_hit = true;
                            break;
                        }
                    }
                    if prev_seq == Some(seq) {
                        match_idx = match_idx.saturating_add(1);
                    } else {
                        debug_assert!(prev_seq.is_none_or(|p| p < seq));
                        prev_seq = Some(seq);
                        match_idx = 0;
                    }
                    let mut values = Vec::with_capacity(out_cols);
                    for c in 0..total_cols {
                        if c == seq_col {
                            continue;
                        }
                        values.push(BatchToRowAdapter::extract_value(&batch.columns[c], row));
                    }
                    (seq, match_idx, values).encode(run_writer.buf());
                    run_writer.maybe_flush()?;
                }
                if cutoff_hit {
                    break;
                }
            }
            Ok(None) => break,
            Err(err) => {
                let fail_seq = probe_op.last_failed_left_seq().unwrap_or(0);
                let is_earlier = match earliest_error {
                    None => true,
                    Some((cur_seq, _)) => fail_seq < *cur_seq,
                };
                if is_earlier {
                    *earliest_error = Some((fail_seq, err));
                }
                break;
            }
        }
    }
    probe_op.close();
    if let Some(seg) = run_writer.finish()? {
        runs.push_segment(seg);
    }
    Ok(())
}

impl BatchStream for GraceHashJoinOperator {
    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        if matches!(self.state, GraceState::Pending(_)) {
            let prev = std::mem::replace(&mut self.state, GraceState::Done);
            let GraceState::Pending(pending) = prev else {
                unreachable!();
            };
            let draining = Self::execute_grace(*pending)?;
            self.state = GraceState::Draining(draining);
        }

        let GraceState::Draining(draining) = &mut self.state else {
            return Ok(None);
        };

        let num_cols = self.schema.names.len();
        let mut cols: Vec<Vec<Value>> = (0..num_cols).map(|_| Vec::new()).collect();
        let mut row_count = 0usize;
        let mut batch_bytes = 0usize;
        let mut reached_end = false;

        if let Some(merge) = draining.merge.as_mut() {
            while row_count < SPILL_OUTPUT_BATCH_ROWS && (row_count == 0 || batch_bytes < draining.max_batch_bytes) {
                match merge.next()? {
                    Some((seq, _, row)) => {
                        if let Some((fail_seq, _)) = &draining.earliest_error {
                            if seq > *fail_seq {
                                reached_end = true;
                                break;
                            }
                        }
                        for val in &row {
                            batch_bytes =
                                batch_bytes.saturating_add(std::mem::size_of::<Value>() + estimate_value(val));
                        }
                        for (col, val) in cols.iter_mut().zip(row) {
                            col.push(val);
                        }
                        row_count += 1;
                    }
                    None => {
                        reached_end = true;
                        break;
                    }
                }
            }
        } else {
            reached_end = true;
        }

        if reached_end {
            draining.merge = None;
        }

        if row_count > 0 {
            let columns = cols
                .into_iter()
                .map(|data| {
                    let mut null = Bitmap::all_set(row_count);
                    let mut missing = Bitmap::all_set(row_count);
                    for (i, v) in data.iter().enumerate() {
                        match v {
                            Value::Missing => missing.unset(i),
                            Value::Null => null.unset(i),
                            _ => {}
                        }
                    }
                    TypedColumn::Mixed { data, null, missing }
                })
                .collect();
            return Ok(Some(ColumnBatch {
                columns,
                names: self.schema.names.clone(),
                selection: SelectionVector::All,
                len: row_count,
            }));
        }

        if let Some((_, err)) = draining.earliest_error.take() {
            self.state = GraceState::Done;
            return Err(err);
        }
        self.state = GraceState::Done;
        Ok(None)
    }

    fn plan_children(&self) -> Vec<crate::execution::plan_trace::PlanChild<'_>> {
        self.child_plans
            .iter()
            .map(crate::execution::plan_trace::PlanChild::Captured)
            .collect()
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
