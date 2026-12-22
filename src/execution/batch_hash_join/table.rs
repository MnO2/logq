//! The immutable build-side table, unified row ingestion, and join output planning.

use super::*;
use crate::common::types::Value;
use crate::execution::batch::{
    BatchSchema, BatchStream, ColumnBatch, ColumnScope, ColumnType, ResolvedColumn, TypedColumn,
    resolve_column_path_detail,
};
use crate::execution::field_analysis::ScopedProjections;
use crate::execution::group_key::encode_column;
use crate::execution::memory::{MemoryReservation, MemoryTracker};
use crate::execution::plan_trace::{CapturedPlan, PlanChild};
use crate::execution::spill::{
    MIN_HASH_SPILL_BUDGET, PartitionedSpillWriter, SpillBlockWriter, choose_hash_partitions, spill_row_threshold,
};
use crate::execution::types::{LogicalJoinType, StreamError, StreamResult};
use crate::simd::bitmap::Bitmap;
use crate::simd::selection::SelectionVector;
use crate::syntax::ast::PathExpr;
use std::sync::Arc;

/// Resolved build-side key paths and optional single-column specialization index.
struct ResolvedBuildKeys {
    resolved: Vec<Option<ResolvedColumn>>,
    direct_single_key: Option<usize>,
}

impl ResolvedBuildKeys {
    fn resolve(names: &[String], scopes: &[ColumnScope], key_fields: &[PathExpr]) -> Self {
        let resolved: Vec<Option<ResolvedColumn>> = key_fields
            .iter()
            .map(|p| resolve_column_path_detail(names, scopes, p))
            .collect();
        let direct_single_key = if key_fields.len() == 1 {
            resolved[0].filter(|r| r.is_direct(&key_fields[0])).map(|r| r.index)
        } else {
            None
        };
        Self {
            resolved,
            direct_single_key,
        }
    }

    fn key_is_absent(&self, batch: &ColumnBatch, row: usize, key_fields: &[PathExpr]) -> bool {
        for (k_idx, key_path) in key_fields.iter().enumerate() {
            let Some(res) = self.resolved[k_idx] else {
                return true;
            };
            if res.is_direct(key_path) {
                if is_column_absent(&batch.columns[res.index], row) {
                    return true;
                }
            } else {
                let v = extract_path_value(batch, row, key_path, res);
                if matches!(v, Value::Null | Value::Missing) {
                    return true;
                }
            }
        }
        false
    }

    fn encode_generic_key(&self, batch: &ColumnBatch, row: usize, key_fields: &[PathExpr], out: &mut Vec<u8>) {
        out.clear();
        for (k_idx, key_path) in key_fields.iter().enumerate() {
            let res = self.resolved[k_idx].expect("checked non-absent");
            if res.is_direct(key_path) {
                encode_column(&batch.columns[res.index], row, out);
            } else {
                let val = extract_path_value(batch, row, key_path, res);
                let tmp = TypedColumn::Mixed {
                    data: vec![val],
                    null: Bitmap::all_set(1),
                    missing: Bitmap::all_set(1),
                };
                encode_column(&tmp, 0, out);
            }
        }
    }
}

/// Shared build-side columnar accumulator used by both [`HashJoinTable::build_or_spill_with_options`]
/// and [`HashJoinTable::build_in_with_unmatched_with_threads`].
struct BuildAccumulator {
    columns: Vec<BuildColumn>,
    first_row_present: Vec<bool>,
    saw_any_row: bool,
    generic_arena: Vec<u8>,
    generic_spans: Vec<(u32, u32)>,
    generic_row_ids: Vec<u32>,
    key_present: Vec<bool>,
    /// Ascending stored row indices whose join key is `NULL`/`MISSING` (populated when `retain_absent_keys`).
    absent_rows: Vec<u32>,
    key_buf: Vec<u8>,
    num_stored: usize,
    num_indexed: usize,
}

impl BuildAccumulator {
    fn new(num_cols: usize) -> Self {
        Self {
            columns: (0..num_cols).map(|_| BuildColumn::new()).collect(),
            first_row_present: vec![false; num_cols],
            saw_any_row: false,
            generic_arena: Vec::new(),
            generic_spans: Vec::new(),
            generic_row_ids: Vec::new(),
            key_present: Vec::new(),
            absent_rows: Vec::new(),
            key_buf: Vec::new(),
            num_stored: 0,
            num_indexed: 0,
        }
    }

    #[inline]
    fn record_first_row(&mut self, batch: &ColumnBatch, row: usize, num_cols: usize) {
        if !self.saw_any_row {
            self.saw_any_row = true;
            for (c, col) in batch.columns[..num_cols].iter().enumerate() {
                self.first_row_present[c] = !is_column_missing(col, row);
            }
        }
    }

    /// Append one active row into columnar storage and generic key buffers if indexed; returns
    /// the estimated byte delta to charge against the build reservation.
    fn append_row(
        &mut self,
        batch: &ColumnBatch,
        row: usize,
        keys: &ResolvedBuildKeys,
        key_fields: &[PathExpr],
        retain_absent_keys: bool,
        key_absent: bool,
    ) -> usize {
        let mut row_bytes: usize = 16; // intrusive chain + hash entry overhead
        for (c, col) in batch.columns.iter().enumerate() {
            row_bytes = row_bytes.saturating_add(self.columns[c].append_from(col, row));
        }
        if retain_absent_keys {
            self.key_present.push(!key_absent);
            if key_absent {
                self.absent_rows.push(self.num_stored as u32);
            }
        }
        if !key_absent {
            if keys.direct_single_key.is_none() {
                keys.encode_generic_key(batch, row, key_fields, &mut self.key_buf);
                let start = self.generic_arena.len() as u32;
                self.generic_arena.extend_from_slice(&self.key_buf);
                let end = self.generic_arena.len() as u32;
                self.generic_spans.push((start, end));
                if retain_absent_keys {
                    self.generic_row_ids.push(self.num_stored as u32);
                }
                row_bytes = row_bytes.saturating_add(self.key_buf.len() + 8);
            }
            self.num_indexed += 1;
        }
        self.num_stored += 1;
        row_bytes
    }

    /// Fast bulk append for a dense all-active batch with a single all-present direct key column.
    fn append_dense_batch(&mut self, batch: &ColumnBatch, retain_absent_keys: bool) -> usize {
        self.record_first_row(batch, 0, self.columns.len());
        let mut batch_bytes = batch.len.saturating_mul(16);
        for (c, col) in batch.columns.iter().enumerate() {
            if col.all_present(batch.len) {
                if let Some(added) = self.columns[c].append_dense_all_present_batch(col, batch.len) {
                    batch_bytes = batch_bytes.saturating_add(added);
                    continue;
                }
            }
            for row in 0..batch.len {
                batch_bytes = batch_bytes.saturating_add(self.columns[c].append_from(col, row));
            }
        }
        if retain_absent_keys {
            self.key_present.resize(self.key_present.len() + batch.len, true);
        }
        self.num_stored += batch.len;
        self.num_indexed += batch.len;
        batch_bytes
    }

    fn build_index(
        &mut self,
        direct_single_key: Option<usize>,
        retain_absent_keys: bool,
        threads: usize,
        reservation: &mut MemoryReservation,
    ) -> StreamResult<JoinHashIndex> {
        let present = retain_absent_keys.then_some(self.key_present.as_slice());
        let generic_arena = std::mem::take(&mut self.generic_arena);
        let generic_spans = std::mem::take(&mut self.generic_spans);
        let generic_row_ids = retain_absent_keys.then(|| std::mem::take(&mut self.generic_row_ids));
        JoinHashIndex::build_from_columns(
            IndexBuildInput {
                columns: &self.columns,
                direct_single_key,
                num_indexed: self.num_indexed,
                num_stored: self.num_stored,
                present,
                generic_arena,
                generic_spans,
                generic_row_ids,
            },
            threads,
            reservation,
        )
    }
}

/// Immutable, thread-safe build-side hash join table shared via `Arc<HashJoinTable>` across
/// all morsel-parallel probe workers.
pub(crate) struct HashJoinTable {
    pub(super) columns: Vec<BuildColumn>,
    pub(super) names: Vec<String>,
    pub(super) scopes: Vec<ColumnScope>,
    /// Whether row 0 of right had each column present (not MISSING); controls LEFT JOIN
    /// bare-column NULL padding (`HashJoinStream::null_padded_right_record`).
    first_row_present: Vec<bool>,
    /// Whether the right stream produced at least one row (even if its join key was NULL).
    saw_any_row: bool,
    /// Rows stored (those with a present join key, or all rows when `retain_absent_keys`).
    pub(crate) rows: usize,
    /// Ascending build-row indices with `NULL`/`MISSING` join keys (non-empty only when
    /// `retain_absent_keys` was enabled and at least one absent key was observed).
    pub(super) absent_rows: Vec<u32>,
    pub(super) index: JoinHashIndex,
    /// Keeps build-side memory reserved for the lifetime of this table.
    _memory: MemoryReservation,
}

impl HashJoinTable {
    #[inline]
    pub(super) fn has_absent_keys(&self) -> bool {
        !self.absent_rows.is_empty()
    }

    /// Wrap a slice of active row indices from `batch` in an unindexed [`HashJoinTable`] so Grace
    /// Hash Join absent-key residual error checks reuse [`BatchHashJoinOperator`]'s exact candidate
    /// materialization and bare-column fallback rules without duplicating column logic.
    pub(super) fn from_batch_rows_unindexed(
        batch: &ColumnBatch,
        active_rows: &[usize],
        scopes: Vec<ColumnScope>,
        first_row_present: Vec<bool>,
        saw_any_row: bool,
    ) -> Arc<Self> {
        let mut columns: Vec<BuildColumn> = (0..batch.columns.len()).map(|_| BuildColumn::new()).collect();
        for &row in active_rows {
            for (c, col) in batch.columns.iter().enumerate() {
                columns[c].append_from(col, row);
            }
        }
        Arc::new(Self {
            columns,
            names: batch.names.clone(),
            scopes,
            first_row_present,
            saw_any_row,
            rows: active_rows.len(),
            absent_rows: (0..active_rows.len() as u32).collect(),
            index: JoinHashIndex::Empty,
            _memory: MemoryReservation::default(),
        })
    }

    /// Build an empty [`HashJoinTable`] carrying global build-side metadata (`first_row_present`,
    /// `saw_any_row`) so empty Grace Hash Join partitions and the absent-key LEFT JOIN lane
    /// produce identical bare-column NULL padding.
    pub(super) fn empty_with_metadata(
        names: Vec<String>,
        scopes: Vec<ColumnScope>,
        first_row_present: Vec<bool>,
        saw_any_row: bool,
    ) -> Arc<Self> {
        let num_cols = names.len();
        Arc::new(Self {
            columns: (0..num_cols).map(|_| BuildColumn::new()).collect(),
            names,
            scopes,
            first_row_present,
            saw_any_row,
            rows: 0,
            absent_rows: Vec::new(),
            index: JoinHashIndex::Empty,
            _memory: MemoryReservation::default(),
        })
    }

    /// Build an in-memory [`HashJoinTable`] for one Grace Hash Join partition, overriding
    /// `(first_row_present, saw_any_row)` with the global build-side metadata.
    pub(super) fn build_partition_in(
        right: Box<dyn BatchStream>,
        right_key_fields: &[PathExpr],
        first_row_present: Vec<bool>,
        saw_any_row: bool,
        tracker: MemoryTracker,
    ) -> StreamResult<Arc<Self>> {
        let mut table = Arc::try_unwrap(Self::build_in(right, right_key_fields, tracker)?)
            .unwrap_or_else(|_| unreachable!("fresh Arc has refcount 1"));
        table.first_row_present = first_row_present;
        table.saw_any_row = saw_any_row;
        Ok(Arc::new(table))
    }

    /// Build or spill the right side of a hash join, returning `(result, right_plan)` where
    /// `right_plan` is captured after draining `right` (before `close()`) so lazily opened child
    /// branches such as `BatchUnionOperator` appear in `EXPLAIN --analyze`. When `retain_absent_keys`
    /// is true (`FULL OUTER JOIN` or `UNKNOWN AND err` residual check), rows with `NULL`/`MISSING`
    /// join keys are kept in storage (and routed to `absent_segment` with global `right_seq` when
    /// spilling).
    pub(crate) fn build_or_spill_with_options(
        right: Box<dyn BatchStream>,
        right_key_fields: &[PathExpr],
        memory: MemoryTracker,
        threads: usize,
        retain_absent_keys: bool,
    ) -> StreamResult<(JoinBuildResult, CapturedPlan)> {
        let tracker = Self::build_tracker(memory.clone());
        Self::build_or_spill_with_tracker(right, right_key_fields, memory, tracker, threads, retain_absent_keys)
    }

    fn build_or_spill_with_tracker(
        mut right: Box<dyn BatchStream>,
        right_key_fields: &[PathExpr],
        memory: MemoryTracker,
        tracker: MemoryTracker,
        threads: usize,
        retain_absent_keys: bool,
    ) -> StreamResult<(JoinBuildResult, CapturedPlan)> {
        let spill_hook = spill_row_threshold("LOGQ_SPILL_JOIN_ROWS");
        let can_spill = spill_hook.is_some() || tracker.limit().is_some_and(|limit| limit >= MIN_HASH_SPILL_BUDGET);
        if !can_spill {
            let (table, plan) =
                Self::build_in_with_plan(right, right_key_fields, tracker, retain_absent_keys, threads)?;
            return Ok((JoinBuildResult::InMemory(table), plan));
        }

        let names = right.schema().names.clone();
        let scopes = right.scopes().to_vec();
        let keys = ResolvedBuildKeys::resolve(&names, &scopes, right_key_fields);
        let mut acc = BuildAccumulator::new(names.len());
        let mut reservation = MemoryReservation::new(tracker.clone());

        let spill_all_and_drain = |mut acc: BuildAccumulator,
                                   current: Option<(&mut ColumnBatch, usize)>,
                                   right: &mut Box<dyn BatchStream>,
                                   reservation: &mut MemoryReservation|
         -> StreamResult<(SpilledRightJoinTable, CapturedPlan)> {
            let (num_parts, flush_bytes) = choose_hash_partitions(tracker.limit());
            let mut writers = PartitionedSpillWriter::create(&tracker, num_parts, flush_bytes)?;
            let mut absent_writer = if retain_absent_keys {
                Some(SpillBlockWriter::create(&tracker, flush_bytes)?)
            } else {
                None
            };
            let mut right_seq: i64 = 0;
            let scatter_keys = JoinScatterKeys {
                key_fields: right_key_fields,
                resolved_keys: &keys.resolved,
                seed: 0,
            };
            let stored_rows = if retain_absent_keys {
                acc.num_stored
            } else {
                acc.num_indexed
            };
            if stored_rows > 0 {
                flush_build_columns_to_partitions_with_seq(
                    &acc.columns,
                    &names,
                    stored_rows,
                    &scatter_keys,
                    &mut writers,
                    absent_writer.as_mut(),
                    retain_absent_keys.then_some(&mut right_seq),
                )?;
            }
            acc.columns.clear();
            reservation.resize(0)?;

            let mut part_rows: Vec<Vec<usize>> = (0..num_parts).map(|_| Vec::new()).collect();
            let mut key_buf = Vec::new();
            if let Some((batch, start_row)) = current {
                scatter_right_batch_with_seq(
                    batch,
                    start_row,
                    &scatter_keys,
                    &mut writers,
                    absent_writer.as_mut(),
                    retain_absent_keys.then_some(&mut right_seq),
                    &mut part_rows,
                    &mut key_buf,
                )?;
            }
            while let Some(mut batch) = right.next_batch()? {
                if !acc.saw_any_row {
                    for row in 0..batch.len {
                        if batch.selection.is_active(row, batch.len) {
                            acc.record_first_row(&batch, row, names.len());
                            break;
                        }
                    }
                }
                scatter_right_batch_with_seq(
                    &mut batch,
                    0,
                    &scatter_keys,
                    &mut writers,
                    absent_writer.as_mut(),
                    retain_absent_keys.then_some(&mut right_seq),
                    &mut part_rows,
                    &mut key_buf,
                )?;
            }
            let right_plan = CapturedPlan::capture(PlanChild::Batch(right.as_ref()));
            right.close();
            let absent_segment = match absent_writer {
                Some(aw) => aw.finish()?,
                None => None,
            };
            let segments = writers.finish()?;
            Ok((
                SpilledRightJoinTable {
                    names: names.clone(),
                    scopes: scopes.clone(),
                    first_row_present: acc.first_row_present,
                    saw_any_row: acc.saw_any_row,
                    segments,
                    absent_segment,
                    has_right_seq: retain_absent_keys,
                    right_key_fields: right_key_fields.to_vec(),
                    tracker: tracker.clone(),
                },
                right_plan,
            ))
        };

        let soft_limit = memory.limit().map(|b| b / 3);
        while let Some(mut batch) = right.next_batch()? {
            if batch.len == 0 {
                continue;
            }
            // Keep the dense bulk append fast path when unbudgeted (`soft_limit` is `None`), while
            // still spilling cleanly to Grace Hash Join if the 512 MiB default ceiling is hit.
            if spill_hook.is_none() && soft_limit.is_none() && matches!(batch.selection, SelectionVector::All) {
                if let Some(key_col) = keys.direct_single_key {
                    if batch.columns[key_col].all_present(batch.len) {
                        let batch_bytes = acc.append_dense_batch(&batch, retain_absent_keys);
                        let new_count = if retain_absent_keys {
                            acc.num_stored
                        } else {
                            acc.num_indexed
                        };
                        match reservation.add(batch_bytes) {
                            Ok(()) => continue,
                            Err(StreamError::MemoryBudgetExceeded) if new_count > 1 => {
                                let (spilled, right_plan) =
                                    spill_all_and_drain(acc, None, &mut right, &mut reservation)?;
                                return Ok((JoinBuildResult::Spilled(spilled), right_plan));
                            }
                            Err(err) => {
                                right.close();
                                return Err(err);
                            }
                        }
                    }
                }
            }
            for row in 0..batch.len {
                if !batch.selection.is_active(row, batch.len) {
                    continue;
                }
                acc.record_first_row(&batch, row, names.len());
                let key_absent = keys.key_is_absent(&batch, row, right_key_fields);
                if key_absent && !retain_absent_keys {
                    continue;
                }
                let prev_count = if retain_absent_keys {
                    acc.num_stored
                } else {
                    acc.num_indexed
                };
                if spill_hook.is_some_and(|n| prev_count >= n) {
                    let (spilled, right_plan) =
                        spill_all_and_drain(acc, Some((&mut batch, row)), &mut right, &mut reservation)?;
                    return Ok((JoinBuildResult::Spilled(spilled), right_plan));
                }

                let row_bytes = acc.append_row(&batch, row, &keys, right_key_fields, retain_absent_keys, key_absent);
                let add_res = reservation.add(row_bytes);
                let new_count = if retain_absent_keys {
                    acc.num_stored
                } else {
                    acc.num_indexed
                };
                let over_soft = soft_limit.is_some_and(|s| reservation.bytes() >= s);
                if matches!(add_res, Err(StreamError::MemoryBudgetExceeded)) || (over_soft && new_count > 1) {
                    if matches!(add_res, Err(StreamError::MemoryBudgetExceeded)) && new_count <= 1 {
                        right.close();
                        return Err(StreamError::MemoryBudgetExceeded);
                    }
                    // Current row was already appended into `acc.columns`, so continue from `row + 1`.
                    let (spilled, right_plan) =
                        spill_all_and_drain(acc, Some((&mut batch, row + 1)), &mut right, &mut reservation)?;
                    return Ok((JoinBuildResult::Spilled(spilled), right_plan));
                }
                add_res?;
            }
        }
        let right_plan = CapturedPlan::capture(PlanChild::Batch(right.as_ref()));
        right.close();

        let total_rows = if retain_absent_keys {
            acc.num_stored
        } else {
            acc.num_indexed
        };
        let index = match acc.build_index(keys.direct_single_key, retain_absent_keys, threads, &mut reservation) {
            Ok(idx) => idx,
            Err(StreamError::MemoryBudgetExceeded) if total_rows > 1 => {
                let (num_parts, flush_bytes) = choose_hash_partitions(tracker.limit());
                let mut writers = PartitionedSpillWriter::create(&tracker, num_parts, flush_bytes)?;
                let mut absent_writer = if retain_absent_keys {
                    Some(SpillBlockWriter::create(&tracker, flush_bytes)?)
                } else {
                    None
                };
                let mut right_seq: i64 = 0;
                let scatter_keys = JoinScatterKeys {
                    key_fields: right_key_fields,
                    resolved_keys: &keys.resolved,
                    seed: 0,
                };
                flush_build_columns_to_partitions_with_seq(
                    &acc.columns,
                    &names,
                    total_rows,
                    &scatter_keys,
                    &mut writers,
                    absent_writer.as_mut(),
                    retain_absent_keys.then_some(&mut right_seq),
                )?;
                drop(acc.columns);
                reservation.resize(0)?;
                let absent_segment = match absent_writer {
                    Some(aw) => aw.finish()?,
                    None => None,
                };
                let segments = writers.finish()?;
                return Ok((
                    JoinBuildResult::Spilled(SpilledRightJoinTable {
                        names,
                        scopes,
                        first_row_present: acc.first_row_present,
                        saw_any_row: acc.saw_any_row,
                        segments,
                        absent_segment,
                        has_right_seq: retain_absent_keys,
                        right_key_fields: right_key_fields.to_vec(),
                        tracker,
                    }),
                    right_plan,
                ));
            }
            Err(err) => return Err(err),
        };

        Ok((
            JoinBuildResult::InMemory(Arc::new(Self {
                columns: acc.columns,
                names,
                scopes,
                first_row_present: acc.first_row_present,
                saw_any_row: acc.saw_any_row,
                rows: total_rows,
                absent_rows: acc.absent_rows,
                index,
                _memory: reservation,
            })),
            right_plan,
        ))
    }

    /// Materialize `right` into compact columnar storage and build the most specialized
    /// hash index for `right_key_fields`. Closes `right` before returning.
    #[cfg(test)]
    pub(crate) fn build(
        right: Box<dyn BatchStream>,
        right_key_fields: &[PathExpr],
        memory: MemoryTracker,
    ) -> StreamResult<Arc<Self>> {
        Self::build_with_options(right, right_key_fields, memory, false, 1)
    }

    pub(crate) fn build_with_options(
        right: Box<dyn BatchStream>,
        right_key_fields: &[PathExpr],
        memory: MemoryTracker,
        retain_absent_keys: bool,
        threads: usize,
    ) -> StreamResult<Arc<Self>> {
        Self::build_in_with_unmatched_with_threads(
            right,
            right_key_fields,
            Self::build_tracker(memory),
            retain_absent_keys,
            threads,
        )
    }

    /// The tracker a join's tables are charged to: the query's when it has a budget, otherwise
    /// the default build ceiling. A left-side build charges both of its tables to one of these.
    pub(crate) fn build_tracker(memory: MemoryTracker) -> MemoryTracker {
        if memory.limit().is_some() {
            memory
        } else {
            MemoryTracker::new(Some(DEFAULT_BUILD_MEMORY_LIMIT))
        }
    }

    /// [`Self::build`] charged to `tracker` (see [`Self::build_tracker`]).
    pub(crate) fn build_in(
        right: Box<dyn BatchStream>,
        right_key_fields: &[PathExpr],
        tracker: MemoryTracker,
    ) -> StreamResult<Arc<Self>> {
        Self::build_in_with_threads(right, right_key_fields, tracker, 1)
    }

    pub(crate) fn build_in_with_threads(
        right: Box<dyn BatchStream>,
        right_key_fields: &[PathExpr],
        tracker: MemoryTracker,
        threads: usize,
    ) -> StreamResult<Arc<Self>> {
        Self::build_in_with_unmatched_with_threads(right, right_key_fields, tracker, false, threads)
    }

    /// Build a hash join table charged to `tracker`. When `retain_absent_keys` is true
    /// (used for the left table of a left-built `LEFT JOIN`), rows whose join key is `NULL`
    /// or `MISSING` are still stored in `columns` at their exact input row index so they are
    /// replayed as unmatched rows, without being inserted into the hash index.
    pub(crate) fn build_in_with_unmatched_with_threads(
        right: Box<dyn BatchStream>,
        right_key_fields: &[PathExpr],
        tracker: MemoryTracker,
        retain_absent_keys: bool,
        threads: usize,
    ) -> StreamResult<Arc<Self>> {
        Self::build_in_with_plan(right, right_key_fields, tracker, retain_absent_keys, threads).map(|(t, _)| t)
    }

    pub(crate) fn build_in_with_plan(
        mut right: Box<dyn BatchStream>,
        right_key_fields: &[PathExpr],
        tracker: MemoryTracker,
        retain_absent_keys: bool,
        threads: usize,
    ) -> StreamResult<(Arc<Self>, CapturedPlan)> {
        let names = right.schema().names.clone();
        let scopes = right.scopes().to_vec();
        let keys = ResolvedBuildKeys::resolve(&names, &scopes, right_key_fields);
        let mut acc = BuildAccumulator::new(names.len());
        let mut reservation = MemoryReservation::new(tracker);

        while let Some(batch) = right.next_batch()? {
            if batch.len == 0 {
                continue;
            }
            // Fast bulk batch path: dense selection + single direct key column with all keys present.
            if matches!(batch.selection, SelectionVector::All) {
                if let Some(key_col) = keys.direct_single_key {
                    if batch.columns[key_col].all_present(batch.len) {
                        let batch_bytes = acc.append_dense_batch(&batch, retain_absent_keys);
                        reservation.add(batch_bytes)?;
                        continue;
                    }
                }
            }

            let mut batch_bytes: usize = 0;
            for row in 0..batch.len {
                if !batch.selection.is_active(row, batch.len) {
                    continue;
                }
                acc.record_first_row(&batch, row, names.len());
                let key_absent = keys.key_is_absent(&batch, row, right_key_fields);
                if key_absent && !retain_absent_keys {
                    continue;
                }
                let row_bytes = acc.append_row(&batch, row, &keys, right_key_fields, retain_absent_keys, key_absent);
                batch_bytes = batch_bytes.saturating_add(row_bytes);
            }
            if batch_bytes > 0 {
                reservation.add(batch_bytes)?;
            }
        }
        let right_plan = CapturedPlan::capture(PlanChild::Batch(right.as_ref()));
        right.close();

        let index = acc.build_index(keys.direct_single_key, retain_absent_keys, threads, &mut reservation)?;

        Ok((
            Arc::new(Self {
                columns: acc.columns,
                names,
                scopes,
                first_row_present: acc.first_row_present,
                saw_any_row: acc.saw_any_row,
                rows: acc.num_stored,
                absent_rows: acc.absent_rows,
                index,
                _memory: reservation,
            }),
            right_plan,
        ))
    }

    /// The right-side table of a join whose hash table was built on the left input.
    ///
    /// `tagged` is the right input after [`JoinKeyTagOperator`]: its rows whose key some row of
    /// `left` has, in the right input's order, each with the bucket of `left` it falls in as
    /// its last column. The rows are stored like those of [`Self::build`] and chained per
    /// bucket in arrival order; the index then gives, for every row of `left`, the head of its
    /// bucket's chain. Probing it with the rows of `left` in order ([`TableReplayStream`])
    /// yields what probing a table built on the whole right input would
    /// (`bucketJoin_eq_joinSpec`), while retaining only the right rows that match.
    #[cfg(test)]
    pub(crate) fn build_bucketed(
        tagged: Box<dyn BatchStream>,
        left: &HashJoinTable,
        tracker: MemoryTracker,
    ) -> StreamResult<Arc<Self>> {
        Self::build_bucketed_with_plan(tagged, left, tracker).map(|(t, _)| t)
    }

    /// Like [`Self::build_bucketed`], also returning the captured execution plan of `tagged`
    /// recorded immediately before closing it so `explain --analyze` retains the build-side subtree.
    pub(crate) fn build_bucketed_with_plan(
        mut tagged: Box<dyn BatchStream>,
        left: &HashJoinTable,
        tracker: MemoryTracker,
    ) -> StreamResult<(Arc<Self>, CapturedPlan)> {
        let mut names = tagged.schema().names.clone();
        let mut scopes = tagged.scopes().to_vec();
        if names.pop().as_deref() != Some(JOIN_BUCKET_COLUMN) {
            return Err(StreamError::General("join input carries no bucket column".into()));
        }
        scopes.pop();
        let num_cols = names.len();
        let mut acc = BuildAccumulator::new(num_cols);
        let mut buckets: Vec<u32> = Vec::new();
        let mut reservation = MemoryReservation::new(tracker);

        while let Some(batch) = tagged.next_batch()? {
            let Some(TypedColumn::Int64 { data: bucket_of, .. }) = batch.columns.get(num_cols) else {
                return Err(StreamError::General("join input carries no bucket column".into()));
            };
            let mut batch_bytes: usize = 0;
            for row in 0..batch.len {
                if !batch.selection.is_active(row, batch.len) {
                    continue;
                }
                acc.record_first_row(&batch, row, num_cols);
                // Negative bucket is a first-active-row presence sentinel emitted for LEFT JOIN
                // so `saw_any_row` / `first_row_present` match right row 0 even when unmatched.
                let bucket = bucket_of[row];
                if bucket < 0 {
                    continue;
                }
                let mut row_bytes: usize = 16; // chain link + bucket, as charged by `build`
                for (c, col) in batch.columns[..num_cols].iter().enumerate() {
                    row_bytes = row_bytes.saturating_add(acc.columns[c].append_from(col, row));
                }
                buckets.push(bucket as u32);
                batch_bytes = batch_bytes.saturating_add(row_bytes);
            }
            if batch_bytes > 0 {
                reservation.add(batch_bytes)?;
            }
        }
        let right_plan = CapturedPlan::capture(PlanChild::Batch(tagged.as_ref()));
        tagged.close();

        let index = if buckets.is_empty() {
            JoinHashIndex::Empty
        } else {
            reservation.add(left.rows.saturating_mul(8))?;
            let mut heads = vec![NO_ROW; left.rows];
            let mut matches = vec![0u32; left.rows];
            let mut tails = vec![NO_ROW; left.rows];
            let mut next = vec![NO_ROW; buckets.len()];
            for (idx, &bucket) in buckets.iter().enumerate() {
                let (bucket, row_id) = (bucket as usize, idx as u32);
                if heads[bucket] == NO_ROW {
                    heads[bucket] = row_id;
                } else {
                    next[tails[bucket] as usize] = row_id;
                }
                tails[bucket] = row_id;
                matches[bucket] += 1;
            }
            // A bucket is named by the first left row with its key; the later left rows with
            // that key (after it in the left table's chain) read the same chain.
            let left_next = left.chain_next();
            debug_assert_eq!(left_next.len(), left.rows);
            for bucket in 0..left.rows {
                if tails[bucket] == NO_ROW {
                    continue;
                }
                let (head, count) = (heads[bucket], matches[bucket]);
                let mut cur = left_next[bucket];
                while cur != NO_ROW {
                    heads[cur as usize] = head;
                    matches[cur as usize] = count;
                    cur = left_next[cur as usize];
                }
            }
            JoinHashIndex::ByProbeRow { heads, matches, next }
        };

        Ok((
            Arc::new(Self {
                columns: acc.columns,
                names,
                scopes,
                first_row_present: acc.first_row_present,
                saw_any_row: acc.saw_any_row,
                rows: buckets.len(),
                absent_rows: Vec::new(),
                index,
                _memory: reservation,
            }),
            right_plan,
        ))
    }

    /// The duplicate chains of the index: `next[row]` is the next stored row with the same key
    /// (or, under [`JoinHashIndex::ByProbeRow`], in the same bucket).
    pub(super) fn chain_next(&self) -> &[u32] {
        self.index.chain_next()
    }

    pub(crate) fn output_plan(
        &self,
        left_schema: &BatchSchema,
        left_scopes: &[ColumnScope],
        join_type: LogicalJoinType,
        projections: Option<&ScopedProjections>,
    ) -> JoinOutputPlan {
        let mut names = Vec::new();
        let mut types = Vec::new();
        let mut scopes = Vec::new();
        let mut left_specs = Vec::new();
        let mut right_specs = Vec::new();

        if join_type == LogicalJoinType::Full {
            // For FULL OUTER JOIN, left columns may also be unmatched (emitting `MISSING` for
            // qualified `alias.col` and `NULL` for bare `col` present in left row 0).
            for (l, lname) in left_schema.names.iter().enumerate() {
                let ltype = left_schema.types[l].clone();
                let lscope = left_scopes.get(l).cloned().unwrap_or(ColumnScope::BareOnly);
                match lscope {
                    ColumnScope::Both {
                        alias,
                        preserve_bare: true,
                    } => {
                        let want_qual = projections.is_none_or(|p| p.is_qualified(&alias, lname));
                        let want_bare = projections.is_none_or(|p| p.is_bare(lname));
                        if want_qual || !want_bare {
                            names.push(lname.clone());
                            types.push(ltype.clone());
                            scopes.push(ColumnScope::QualifiedOnly { alias });
                            left_specs.push(LeftOutputCol {
                                left_col: l,
                                col_type: ltype.clone(),
                                null_when_unmatched: false,
                            });
                        }
                        if want_bare {
                            names.push(lname.clone());
                            types.push(ltype.clone());
                            scopes.push(ColumnScope::BareOnly);
                            left_specs.push(LeftOutputCol {
                                left_col: l,
                                col_type: ltype,
                                null_when_unmatched: true,
                            });
                        }
                    }
                    ColumnScope::Both {
                        alias,
                        preserve_bare: false,
                    }
                    | ColumnScope::QualifiedOnly { alias } => {
                        names.push(lname.clone());
                        types.push(ltype.clone());
                        scopes.push(ColumnScope::QualifiedOnly { alias });
                        left_specs.push(LeftOutputCol {
                            left_col: l,
                            col_type: ltype,
                            null_when_unmatched: false,
                        });
                    }
                    ColumnScope::BareOnly => {
                        names.push(lname.clone());
                        types.push(ltype.clone());
                        scopes.push(ColumnScope::BareOnly);
                        left_specs.push(LeftOutputCol {
                            left_col: l,
                            col_type: ltype,
                            null_when_unmatched: true,
                        });
                    }
                }
            }
        } else {
            names = left_schema.names.clone();
            types = left_schema.types.clone();
            scopes = left_scopes.to_vec();
        }

        let prefer_left_bare = join_type == LogicalJoinType::Right;

        for (c, rname) in self.names.iter().enumerate() {
            let rtype = self.columns[c].column_type();
            let rscope = self.scopes.get(c).cloned();
            let left_bare_col = left_schema
                .names
                .iter()
                .zip(left_scopes.iter())
                .rposition(|(n, s)| s.allows_bare() && n == rname);

            match join_type {
                LogicalJoinType::Inner => {
                    let scope = rscope.unwrap_or(ColumnScope::BareOnly);
                    if let (
                        ColumnScope::Both {
                            alias,
                            preserve_bare: true,
                        },
                        Some(lcol),
                    ) = (&scope, left_bare_col)
                    {
                        // A qualified reference (`alias.col`) must keep `MISSING` when the right
                        // cell is absent, never falling back to the left table's bare column.
                        // Emit a dedicated `QualifiedOnly` slot without fallback, and a `BareOnly`
                        // slot with left fallback only when bare `col` is referenced.
                        let want_qual = projections.is_none_or(|p| p.is_qualified(alias, rname));
                        let want_bare = projections.is_none_or(|p| p.is_bare(rname));
                        if want_qual || !want_bare {
                            names.push(rname.clone());
                            types.push(rtype.clone());
                            scopes.push(ColumnScope::QualifiedOnly { alias: alias.clone() });
                            right_specs.push(RightOutputCol {
                                right_col: c,
                                unmatched: UnmatchedFill::Missing,
                                left_bare_fallback: None,
                                unmatched_null: false,
                                prefer_left_bare: false,
                            });
                        }
                        if want_bare {
                            names.push(rname.clone());
                            types.push(ColumnType::Mixed);
                            scopes.push(ColumnScope::BareOnly);
                            right_specs.push(RightOutputCol {
                                right_col: c,
                                unmatched: UnmatchedFill::Missing,
                                left_bare_fallback: Some(lcol),
                                unmatched_null: false,
                                prefer_left_bare: false,
                            });
                        }
                    } else {
                        let fallback = if scope.allows_bare() { left_bare_col } else { None };
                        names.push(rname.clone());
                        types.push(if fallback.is_some() { ColumnType::Mixed } else { rtype });
                        scopes.push(scope);
                        right_specs.push(RightOutputCol {
                            right_col: c,
                            unmatched: UnmatchedFill::Missing,
                            left_bare_fallback: fallback,
                            unmatched_null: false,
                            prefer_left_bare: false,
                        });
                    }
                }
                LogicalJoinType::Left | LogicalJoinType::Right | LogicalJoinType::Full => {
                    if !self.saw_any_row {
                        // Empty right table: no bare override; qualified references resolve to MISSING.
                        if let Some(ColumnScope::Both { alias, .. } | ColumnScope::QualifiedOnly { alias }) = rscope {
                            names.push(rname.clone());
                            types.push(ColumnType::Mixed);
                            scopes.push(ColumnScope::QualifiedOnly { alias });
                            right_specs.push(RightOutputCol {
                                right_col: c,
                                unmatched: UnmatchedFill::Missing,
                                left_bare_fallback: None,
                                unmatched_null: false,
                                prefer_left_bare: false,
                            });
                        }
                        continue;
                    }
                    let (alias_opt, preserve_bare) = match &rscope {
                        Some(ColumnScope::Both { alias, preserve_bare }) => (Some(alias.as_str()), *preserve_bare),
                        Some(ColumnScope::QualifiedOnly { alias }) => (Some(alias.as_str()), false),
                        Some(ColumnScope::BareOnly) | None => (None, true),
                    };
                    let want_qual =
                        alias_opt.is_some_and(|alias| projections.is_none_or(|p| p.is_qualified(alias, rname)));
                    let want_bare = preserve_bare && projections.is_none_or(|p| p.is_bare(rname));

                    // Emit QualifiedOnly column when accessed as `alias.col` (unmatched -> MISSING).
                    if want_qual || !want_bare {
                        if let Some(alias) = alias_opt {
                            names.push(rname.clone());
                            types.push(rtype.clone());
                            scopes.push(ColumnScope::QualifiedOnly {
                                alias: alias.to_string(),
                            });
                            right_specs.push(RightOutputCol {
                                right_col: c,
                                unmatched: UnmatchedFill::Missing,
                                left_bare_fallback: None,
                                unmatched_null: false,
                                prefer_left_bare: false,
                            });
                        }
                    }
                    // Emit BareOnly column when accessed bare (unmatched -> NULL if in row 0, else left fallback;
                    // for swapped RIGHT JOIN, left shadows right on both matched and unmatched rows).
                    if want_bare {
                        let unmatched_null = self.first_row_present[c];
                        let unmatched = if unmatched_null {
                            UnmatchedFill::Null
                        } else {
                            UnmatchedFill::Missing
                        };
                        names.push(rname.clone());
                        types.push(if left_bare_col.is_some() {
                            ColumnType::Mixed
                        } else {
                            rtype
                        });
                        scopes.push(ColumnScope::BareOnly);
                        right_specs.push(RightOutputCol {
                            right_col: c,
                            unmatched,
                            left_bare_fallback: left_bare_col,
                            unmatched_null,
                            prefer_left_bare,
                        });
                    }
                }
            }
        }

        // Residual evaluation schema: all candidates are matched rows, so every right column
        // uses its natural matched scope (`Both`/`QualifiedOnly`).
        let mut residual_names = left_schema.names.clone();
        let mut residual_scopes = left_scopes.to_vec();
        let mut residual_right_specs = Vec::with_capacity(self.names.len());
        for (c, rname) in self.names.iter().enumerate() {
            let scope = self.scopes.get(c).cloned().unwrap_or(ColumnScope::BareOnly);
            let left_bare_col = if scope.allows_bare() {
                left_schema
                    .names
                    .iter()
                    .zip(left_scopes.iter())
                    .rposition(|(n, s)| s.allows_bare() && n == rname)
            } else {
                None
            };
            if let (
                ColumnScope::Both {
                    alias,
                    preserve_bare: true,
                },
                Some(lcol),
            ) = (&scope, left_bare_col)
            {
                residual_names.push(rname.clone());
                residual_scopes.push(ColumnScope::QualifiedOnly { alias: alias.clone() });
                residual_right_specs.push(RightOutputCol {
                    right_col: c,
                    unmatched: UnmatchedFill::Missing,
                    left_bare_fallback: None,
                    unmatched_null: false,
                    prefer_left_bare: false,
                });
                residual_names.push(rname.clone());
                residual_scopes.push(ColumnScope::BareOnly);
                residual_right_specs.push(RightOutputCol {
                    right_col: c,
                    unmatched: UnmatchedFill::Missing,
                    left_bare_fallback: Some(lcol),
                    unmatched_null: false,
                    prefer_left_bare,
                });
            } else {
                residual_names.push(rname.clone());
                residual_scopes.push(scope);
                residual_right_specs.push(RightOutputCol {
                    right_col: c,
                    unmatched: UnmatchedFill::Missing,
                    left_bare_fallback: left_bare_col,
                    unmatched_null: false,
                    prefer_left_bare: prefer_left_bare && left_bare_col.is_some(),
                });
            }
        }

        JoinOutputPlan {
            schema: BatchSchema { names, types },
            scopes,
            left_specs,
            right_specs,
            residual_names,
            residual_scopes,
            residual_right_specs,
        }
    }

    /// The first stored row whose key equals the key of `row` in `batch` (`NO_ROW` when there
    /// is none, or the row's key is `NULL`/`MISSING`); the rest follow in [`Self::chain_next`].
    #[inline(always)]
    pub(super) fn probe_head(
        &self,
        key_fields: &[PathExpr],
        resolved: &[Option<ResolvedColumn>],
        key_buf: &mut Vec<u8>,
        batch: &ColumnBatch,
        row: usize,
    ) -> u32 {
        self.index
            .probe_head(&self.columns, key_fields, resolved, key_buf, batch, row)
    }
}

#[cfg(test)]
mod unbudgeted_spill_tests {
    use super::*;
    use crate::execution::batch::{BatchSchema, ColumnType, PrecomputedBatchStream};
    use crate::simd::bitmap::Bitmap;
    use crate::simd::padded_vec::PaddedVec;
    use crate::syntax::ast::PathSegment;

    #[test]
    fn unbudgeted_build_spills_when_default_ceiling_is_exceeded() {
        let rows = 8_192usize;
        let ids: Vec<i64> = (0..rows as i64).collect();
        let pad = "x".repeat(64);
        let mut utf8_data = Vec::with_capacity(rows * pad.len());
        let mut offsets = Vec::with_capacity(rows + 1);
        offsets.push(0u32);
        for _ in 0..rows {
            utf8_data.extend_from_slice(pad.as_bytes());
            offsets.push(utf8_data.len() as u32);
        }
        let batch = ColumnBatch {
            columns: vec![
                TypedColumn::Int64 {
                    data: PaddedVec::from_vec(ids),
                    null: Bitmap::all_set(rows),
                    missing: Bitmap::all_set(rows),
                },
                TypedColumn::Utf8 {
                    data: PaddedVec::from_vec(utf8_data),
                    offsets: PaddedVec::from_vec(offsets),
                    null: Bitmap::all_set(rows),
                    missing: Bitmap::all_set(rows),
                },
            ],
            names: vec!["id".into(), "pad".into()],
            selection: SelectionVector::All,
            len: rows,
        };
        let stream = Box::new(PrecomputedBatchStream::new(
            vec![batch],
            BatchSchema {
                names: vec!["id".into(), "pad".into()],
                types: vec![ColumnType::Int64, ColumnType::Utf8],
            },
        ));
        let key = [PathExpr::new(vec![PathSegment::AttrName("id".into())])];
        // Unbudgeted caller (`memory.limit() == None`) with a tight synthetic default ceiling.
        let (result, _) = HashJoinTable::build_or_spill_with_tracker(
            stream,
            &key,
            MemoryTracker::new(None),
            MemoryTracker::new(Some(256 * 1024)),
            1,
            false,
        )
        .expect("unbudgeted join exceeding ceiling should spill instead of failing");
        assert!(matches!(result, JoinBuildResult::Spilled(_)));
    }
}
