//! The immutable build-side table and its key index, built on either input of the join.

use super::*;
use crate::common::types::Value;
use crate::execution::batch::{
    BatchSchema, BatchStream, ColumnBatch, ColumnScope, ColumnType, TypedColumn, resolve_column_path,
};
use crate::execution::field_analysis::ScopedProjections;
use crate::execution::group_key::encode_column;
use crate::execution::memory::{MemoryReservation, MemoryTracker};
use crate::execution::spill::{MIN_HASH_SPILL_BUDGET, SpillBlockWriter, choose_hash_partitions, spill_row_threshold};
use crate::execution::types::{LogicalJoinType, StreamError, StreamResult};
use crate::simd::bitmap::Bitmap;
use crate::simd::selection::SelectionVector;
use crate::syntax::ast::PathExpr;
use hashbrown::{DefaultHashBuilder, HashTable};
use std::sync::Arc;

/// Minimum build-side row count before parallel radix-partitioned index construction engages.
const PARALLEL_BUILD_MIN_ROWS: usize = 65_536;
/// Number of L2-resident hash partitions for parallel large build-side index construction.
const HASH_BUILD_PARTITIONS: usize = 64;
/// Shift extracting the top 6 bits of a 64-bit hash into `0..HASH_BUILD_PARTITIONS`.
const HASH_BUILD_PART_SHIFT: u32 = 58;

/// Specialized read-only hash index over build-side equi-keys with intrusive duplicate chains
/// in exact build input order.
pub(super) enum JoinHashIndex {
    Empty,
    /// Direct array lookup for small-span Int64 keys (e.g. HTTP status codes): 1 L1 load/row.
    DenseInt64 {
        min_key: i64,
        heads: Vec<u32>,
        next: Vec<u32>,
    },
    /// Open-addressed Int64 table with min/max pre-filter and 1-cycle multiplicative hash.
    SparseInt64 {
        min_key: i64,
        max_key: i64,
        table: HashTable<(i64, u32)>,
        next: Vec<u32>,
    },
    /// 64-way radix-partitioned Int64 table built in parallel across workers for large build sides.
    PartitionedInt64 {
        min_key: i64,
        max_key: i64,
        tables: Box<[HashTable<(i64, u32)>; HASH_BUILD_PARTITIONS]>,
        next: Vec<u32>,
    },
    /// Zero-copy `&[u8]` probe referencing `columns[key_col]` directly (no duplicate key arena).
    SingleUtf8 {
        key_col: usize,
        table: HashTable<u32>,
        next: Vec<u32>,
        hasher: DefaultHashBuilder,
    },
    /// 64-way radix-partitioned zero-copy Utf8 table built in parallel for large build sides.
    PartitionedUtf8 {
        key_col: usize,
        tables: Box<[HashTable<u32>; HASH_BUILD_PARTITIONS]>,
        next: Vec<u32>,
        hasher: DefaultHashBuilder,
    },
    /// Canonical `encode_column` tuple keys (multi-key, Float64, Boolean, DateTime, Mixed).
    Generic {
        arena: Vec<u8>,
        spans: Vec<(u32, u32)>,
        table: HashTable<(u32, u32)>,
        next: Vec<u32>,
        hasher: DefaultHashBuilder,
    },
    /// No key lookup: the probe rows are the rows of the left table replayed in order.
    /// `heads[i]` is the first matching row for the `i`-th of them and `matches[i]` the
    /// length of its chain (`build_bucketed`).
    ByProbeRow {
        heads: Vec<u32>,
        matches: Vec<u32>,
        next: Vec<u32>,
    },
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
    /// Rows stored (those with a present join key).
    pub(super) rows: usize,
    pub(super) index: JoinHashIndex,
    /// Keeps build-side memory reserved for the lifetime of this table.
    _memory: MemoryReservation,
}

impl HashJoinTable {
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

    /// Build the right side of a hash join either in-memory (`JoinBuildResult::InMemory`) or,
    /// when `--max-memory` (`>= MIN_HASH_SPILL_BUDGET`) fills or `LOGQ_SPILL_JOIN_ROWS` fires,
    /// hash-partitioned into LZ4-compressed columnar spill files (`JoinBuildResult::Spilled`).
    pub(crate) fn build_or_spill_with_threads(
        mut right: Box<dyn BatchStream>,
        right_key_fields: &[PathExpr],
        memory: MemoryTracker,
        threads: usize,
    ) -> StreamResult<JoinBuildResult> {
        let spill_hook = spill_row_threshold("LOGQ_SPILL_JOIN_ROWS");
        let can_spill = spill_hook.is_some() || memory.limit().is_some_and(|limit| limit >= MIN_HASH_SPILL_BUDGET);
        let tracker = Self::build_tracker(memory.clone());
        if !can_spill {
            return Ok(JoinBuildResult::InMemory(Self::build_in_with_threads(
                right,
                right_key_fields,
                tracker,
                threads,
            )?));
        }

        let names = right.schema().names.clone();
        let scopes = right.scopes().to_vec();
        let num_cols = names.len();
        let mut columns: Vec<BuildColumn> = (0..num_cols).map(|_| BuildColumn::new()).collect();
        let mut first_row_present = vec![false; num_cols];
        let mut saw_any_row = false;
        let mut reservation = MemoryReservation::new(tracker.clone());

        let resolved_keys: Vec<Option<(usize, usize)>> = right_key_fields
            .iter()
            .map(|p| resolve_column_path(&names, &scopes, p))
            .collect();
        let direct_single_key = if right_key_fields.len() == 1 {
            resolved_keys[0]
                .filter(|&(_, next)| next >= right_key_fields[0].path_segments.len())
                .map(|(col_idx, _)| col_idx)
        } else {
            None
        };

        let mut generic_key_arena: Vec<u8> = Vec::new();
        let mut generic_key_spans: Vec<(u32, u32)> = Vec::new();
        let mut key_buf: Vec<u8> = Vec::new();
        let mut num_indexed: usize = 0;

        let spill_all_and_drain = |columns: Vec<BuildColumn>,
                                   num_indexed: usize,
                                   current: Option<(&ColumnBatch, usize)>,
                                   right: &mut Box<dyn BatchStream>,
                                   first_row_present: &mut [bool],
                                   saw_any_row: &mut bool,
                                   reservation: &mut MemoryReservation|
         -> StreamResult<SpilledRightJoinTable> {
            let (num_parts, flush_bytes) = choose_hash_partitions(memory.limit());
            let mut writers = Vec::with_capacity(num_parts);
            for _ in 0..num_parts {
                writers.push(SpillBlockWriter::create(flush_bytes)?);
            }
            if num_indexed > 0 {
                flush_build_columns_to_partitions(
                    &columns,
                    &names,
                    num_indexed,
                    right_key_fields,
                    &resolved_keys,
                    0,
                    &mut writers,
                )?;
            }
            drop(columns);
            reservation.resize(0)?;

            let mut part_rows: Vec<Vec<usize>> = (0..num_parts).map(|_| Vec::new()).collect();
            let mut key_buf = Vec::new();
            if let Some((batch, start_row)) = current {
                scatter_right_batch(
                    batch,
                    start_row,
                    right_key_fields,
                    &resolved_keys,
                    0,
                    &mut writers,
                    &mut part_rows,
                    &mut key_buf,
                )?;
            }
            while let Some(batch) = right.next_batch()? {
                if !*saw_any_row {
                    for row in 0..batch.len {
                        if batch.selection.is_active(row, batch.len) {
                            *saw_any_row = true;
                            for (c, col) in batch.columns.iter().enumerate() {
                                first_row_present[c] = !is_column_missing(col, row);
                            }
                            break;
                        }
                    }
                }
                scatter_right_batch(
                    &batch,
                    0,
                    right_key_fields,
                    &resolved_keys,
                    0,
                    &mut writers,
                    &mut part_rows,
                    &mut key_buf,
                )?;
            }
            right.close();
            let mut segments = Vec::with_capacity(num_parts);
            for w in writers {
                segments.push(w.finish()?);
            }
            Ok(SpilledRightJoinTable {
                names: names.clone(),
                scopes: scopes.clone(),
                first_row_present: first_row_present.to_vec(),
                saw_any_row: *saw_any_row,
                segments,
                right_key_fields: right_key_fields.to_vec(),
                tracker: tracker.clone(),
            })
        };

        while let Some(batch) = right.next_batch()? {
            for row in 0..batch.len {
                if !batch.selection.is_active(row, batch.len) {
                    continue;
                }
                if !saw_any_row {
                    saw_any_row = true;
                    for (c, col) in batch.columns.iter().enumerate() {
                        first_row_present[c] = !is_column_missing(col, row);
                    }
                }

                let mut key_absent = false;
                for (k_idx, key_path) in right_key_fields.iter().enumerate() {
                    let Some((col_idx, next_seg)) = resolved_keys[k_idx] else {
                        key_absent = true;
                        break;
                    };
                    if next_seg >= key_path.path_segments.len() {
                        if is_column_absent(&batch.columns[col_idx], row) {
                            key_absent = true;
                            break;
                        }
                    } else {
                        let v = extract_path_value(&batch, row, key_path, col_idx, next_seg);
                        if matches!(v, Value::Null | Value::Missing) {
                            key_absent = true;
                            break;
                        }
                    }
                }
                if key_absent {
                    continue;
                }

                if spill_hook.is_some_and(|n| num_indexed >= n) {
                    let spilled = spill_all_and_drain(
                        columns,
                        num_indexed,
                        Some((&batch, row)),
                        &mut right,
                        &mut first_row_present,
                        &mut saw_any_row,
                        &mut reservation,
                    )?;
                    return Ok(JoinBuildResult::Spilled(spilled));
                }

                let mut row_bytes: usize = 16;
                for (c, col) in batch.columns.iter().enumerate() {
                    row_bytes = row_bytes.saturating_add(columns[c].append_from(col, row));
                }

                if direct_single_key.is_none() {
                    key_buf.clear();
                    for (k_idx, key_path) in right_key_fields.iter().enumerate() {
                        let (col_idx, next_seg) = resolved_keys[k_idx].expect("checked non-absent");
                        if next_seg >= key_path.path_segments.len() {
                            encode_column(&batch.columns[col_idx], row, &mut key_buf);
                        } else {
                            let val = extract_path_value(&batch, row, key_path, col_idx, next_seg);
                            let tmp = TypedColumn::Mixed {
                                data: vec![val],
                                null: Bitmap::all_set(1),
                                missing: Bitmap::all_set(1),
                            };
                            encode_column(&tmp, 0, &mut key_buf);
                        }
                    }
                    let start = generic_key_arena.len() as u32;
                    generic_key_arena.extend_from_slice(&key_buf);
                    let end = generic_key_arena.len() as u32;
                    generic_key_spans.push((start, end));
                    row_bytes = row_bytes.saturating_add(key_buf.len() + 8);
                }

                let soft_limit = memory.limit().map(|b| b / 3);
                num_indexed += 1;
                let add_res = reservation.add(row_bytes);
                let over_soft = soft_limit.is_some_and(|s| reservation.bytes() >= s);
                if matches!(add_res, Err(StreamError::MemoryBudgetExceeded)) || (over_soft && num_indexed > 1) {
                    if matches!(add_res, Err(StreamError::MemoryBudgetExceeded)) && num_indexed <= 1 {
                        right.close();
                        return Err(StreamError::MemoryBudgetExceeded);
                    }
                    // Current row was already appended into `columns` (`num_indexed` includes it),
                    // so continue scattering `batch` from `row + 1`.
                    let spilled = spill_all_and_drain(
                        columns,
                        num_indexed,
                        Some((&batch, row + 1)),
                        &mut right,
                        &mut first_row_present,
                        &mut saw_any_row,
                        &mut reservation,
                    )?;
                    return Ok(JoinBuildResult::Spilled(spilled));
                }
                add_res?;
            }
        }
        right.close();

        let index_res = if num_indexed == 0 {
            Ok(JoinHashIndex::Empty)
        } else if let Some(key_col) = direct_single_key {
            match &columns[key_col] {
                BuildColumn::Int64 { data, .. } => Self::build_int64_index(data, None, threads, &mut reservation),
                BuildColumn::Utf8 { data, offsets, .. } => {
                    Self::build_utf8_index(key_col, data, offsets, None, threads, &mut reservation)
                }
                other => Self::build_generic_single_col_index(other, num_indexed, None, &mut reservation),
            }
        } else {
            Self::build_generic_index(
                generic_key_arena,
                &generic_key_spans,
                None,
                num_indexed,
                &mut reservation,
            )
        };

        let index = match index_res {
            Ok(idx) => idx,
            Err(StreamError::MemoryBudgetExceeded) if num_indexed > 1 => {
                let (num_parts, flush_bytes) = choose_hash_partitions(memory.limit());
                let mut writers = Vec::with_capacity(num_parts);
                for _ in 0..num_parts {
                    writers.push(SpillBlockWriter::create(flush_bytes)?);
                }
                flush_build_columns_to_partitions(
                    &columns,
                    &names,
                    num_indexed,
                    right_key_fields,
                    &resolved_keys,
                    0,
                    &mut writers,
                )?;
                drop(columns);
                reservation.resize(0)?;
                let mut segments = Vec::with_capacity(num_parts);
                for w in writers {
                    segments.push(w.finish()?);
                }
                return Ok(JoinBuildResult::Spilled(SpilledRightJoinTable {
                    names,
                    scopes,
                    first_row_present,
                    saw_any_row,
                    segments,
                    right_key_fields: right_key_fields.to_vec(),
                    tracker,
                }));
            }
            Err(err) => return Err(err),
        };

        Ok(JoinBuildResult::InMemory(Arc::new(Self {
            columns,
            names,
            scopes,
            first_row_present,
            saw_any_row,
            rows: num_indexed,
            index,
            _memory: reservation,
        })))
    }

    /// Materialize `right` into compact columnar storage and build the most specialized
    /// hash index for `right_key_fields`. Closes `right` before returning.
    #[cfg(test)]
    pub(crate) fn build(
        right: Box<dyn BatchStream>,
        right_key_fields: &[PathExpr],
        memory: MemoryTracker,
    ) -> StreamResult<Arc<Self>> {
        Self::build_with_threads(right, right_key_fields, memory, 1)
    }

    pub(crate) fn build_with_threads(
        right: Box<dyn BatchStream>,
        right_key_fields: &[PathExpr],
        memory: MemoryTracker,
        threads: usize,
    ) -> StreamResult<Arc<Self>> {
        Self::build_in_with_threads(right, right_key_fields, Self::build_tracker(memory), threads)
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
        mut right: Box<dyn BatchStream>,
        right_key_fields: &[PathExpr],
        tracker: MemoryTracker,
        retain_absent_keys: bool,
        threads: usize,
    ) -> StreamResult<Arc<Self>> {
        let names = right.schema().names.clone();
        let scopes = right.scopes().to_vec();
        let num_cols = names.len();
        let mut columns: Vec<BuildColumn> = (0..num_cols).map(|_| BuildColumn::new()).collect();
        let mut first_row_present = vec![false; num_cols];
        let mut saw_any_row = false;

        let mut reservation = MemoryReservation::new(tracker);

        // Resolve key paths once against right schema + scopes.
        let resolved_keys: Vec<Option<(usize, usize)>> = right_key_fields
            .iter()
            .map(|p| resolve_column_path(&names, &scopes, p))
            .collect();
        let direct_single_key = if right_key_fields.len() == 1 {
            resolved_keys[0]
                .filter(|&(_, next)| next >= right_key_fields[0].path_segments.len())
                .map(|(col_idx, _)| col_idx)
        } else {
            None
        };

        // Collect encoded generic keys on the fly when needed; if we have a single direct key
        // column we can specialize straight from `columns[key_col]` after building!
        let mut generic_key_arena: Vec<u8> = Vec::new();
        let mut generic_key_spans: Vec<(u32, u32)> = Vec::new();
        let mut generic_row_ids: Vec<u32> = Vec::new();
        let mut key_present: Vec<bool> = Vec::new();
        let mut key_buf: Vec<u8> = Vec::new();
        let mut num_stored: usize = 0;
        let mut num_indexed: usize = 0;

        while let Some(batch) = right.next_batch()? {
            if batch.len == 0 {
                continue;
            }
            // Fast bulk batch path: dense selection + single direct key column with all keys present.
            if matches!(batch.selection, SelectionVector::All) {
                if let Some(key_col) = direct_single_key {
                    if batch.columns[key_col].all_present(batch.len) {
                        if !saw_any_row {
                            saw_any_row = true;
                            for (c, col) in batch.columns.iter().enumerate() {
                                first_row_present[c] = !is_column_missing(col, 0);
                            }
                        }
                        let mut batch_bytes = batch.len.saturating_mul(16);
                        for (c, col) in batch.columns.iter().enumerate() {
                            if col.all_present(batch.len) {
                                if let Some(added) = columns[c].append_dense_all_present_batch(col, batch.len) {
                                    batch_bytes = batch_bytes.saturating_add(added);
                                    continue;
                                }
                            }
                            for row in 0..batch.len {
                                batch_bytes = batch_bytes.saturating_add(columns[c].append_from(col, row));
                            }
                        }
                        if retain_absent_keys {
                            key_present.resize(key_present.len() + batch.len, true);
                        }
                        reservation.add(batch_bytes)?;
                        num_stored += batch.len;
                        num_indexed += batch.len;
                        continue;
                    }
                }
            }

            let mut batch_bytes: usize = 0;
            for row in 0..batch.len {
                if !batch.selection.is_active(row, batch.len) {
                    continue;
                }
                if !saw_any_row {
                    saw_any_row = true;
                    for (c, col) in batch.columns.iter().enumerate() {
                        first_row_present[c] = !is_column_missing(col, row);
                    }
                }

                // Check whether any join key is NULL or MISSING (SQL: NULL != NULL).
                let mut key_absent = false;
                for (k_idx, key_path) in right_key_fields.iter().enumerate() {
                    let Some((col_idx, next_seg)) = resolved_keys[k_idx] else {
                        key_absent = true;
                        break;
                    };
                    if next_seg >= key_path.path_segments.len() {
                        if is_column_absent(&batch.columns[col_idx], row) {
                            key_absent = true;
                            break;
                        }
                    } else {
                        let v = extract_path_value(&batch, row, key_path, col_idx, next_seg);
                        if matches!(v, Value::Null | Value::Missing) {
                            key_absent = true;
                            break;
                        }
                    }
                }
                if key_absent && !retain_absent_keys {
                    continue;
                }

                // Append row into columnar buffers.
                let mut row_bytes: usize = 16; // intrusive chain + hash entry overhead
                for (c, col) in batch.columns.iter().enumerate() {
                    row_bytes = row_bytes.saturating_add(columns[c].append_from(col, row));
                }

                if retain_absent_keys {
                    key_present.push(!key_absent);
                }
                if !key_absent {
                    if direct_single_key.is_none() {
                        key_buf.clear();
                        for (k_idx, key_path) in right_key_fields.iter().enumerate() {
                            let (col_idx, next_seg) = resolved_keys[k_idx].expect("checked non-absent");
                            if next_seg >= key_path.path_segments.len() {
                                encode_column(&batch.columns[col_idx], row, &mut key_buf);
                            } else {
                                let val = extract_path_value(&batch, row, key_path, col_idx, next_seg);
                                let tmp = TypedColumn::Mixed {
                                    data: vec![val],
                                    null: Bitmap::all_set(1),
                                    missing: Bitmap::all_set(1),
                                };
                                encode_column(&tmp, 0, &mut key_buf);
                            }
                        }
                        let start = generic_key_arena.len() as u32;
                        generic_key_arena.extend_from_slice(&key_buf);
                        let end = generic_key_arena.len() as u32;
                        generic_key_spans.push((start, end));
                        if retain_absent_keys {
                            generic_row_ids.push(num_stored as u32);
                        }
                        row_bytes = row_bytes.saturating_add(key_buf.len() + 8);
                    }
                    num_indexed += 1;
                }

                batch_bytes = batch_bytes.saturating_add(row_bytes);
                num_stored += 1;
            }
            if batch_bytes > 0 {
                reservation.add(batch_bytes)?;
            }
        }
        right.close();

        // Build the most specialized index from the accumulated rows.
        let present = retain_absent_keys.then_some(key_present.as_slice());
        let index = if num_indexed == 0 {
            JoinHashIndex::Empty
        } else if let Some(key_col) = direct_single_key {
            match &columns[key_col] {
                BuildColumn::Int64 { data, .. } => Self::build_int64_index(data, present, threads, &mut reservation)?,
                BuildColumn::Utf8 { data, offsets, .. } => {
                    Self::build_utf8_index(key_col, data, offsets, present, threads, &mut reservation)?
                }
                other => Self::build_generic_single_col_index(other, num_stored, present, &mut reservation)?,
            }
        } else {
            let row_ids = retain_absent_keys.then_some(generic_row_ids.as_slice());
            Self::build_generic_index(
                generic_key_arena,
                &generic_key_spans,
                row_ids,
                num_stored,
                &mut reservation,
            )?
        };

        Ok(Arc::new(Self {
            columns,
            names,
            scopes,
            first_row_present,
            saw_any_row,
            rows: num_stored,
            index,
            _memory: reservation,
        }))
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
    pub(crate) fn build_bucketed(
        mut tagged: Box<dyn BatchStream>,
        left: &HashJoinTable,
        tracker: MemoryTracker,
    ) -> StreamResult<Arc<Self>> {
        let mut names = tagged.schema().names.clone();
        let mut scopes = tagged.scopes().to_vec();
        if names.pop().as_deref() != Some(JOIN_BUCKET_COLUMN) {
            return Err(StreamError::General("join input carries no bucket column".into()));
        }
        scopes.pop();
        let num_cols = names.len();
        let mut columns: Vec<BuildColumn> = (0..num_cols).map(|_| BuildColumn::new()).collect();
        let mut first_row_present = vec![false; num_cols];
        let mut saw_any_row = false;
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
                if !saw_any_row {
                    saw_any_row = true;
                    for (c, col) in batch.columns[..num_cols].iter().enumerate() {
                        first_row_present[c] = !is_column_missing(col, row);
                    }
                }
                // Negative bucket is a first-active-row presence sentinel emitted for LEFT JOIN
                // so `saw_any_row` / `first_row_present` match right row 0 even when unmatched.
                let bucket = bucket_of[row];
                if bucket < 0 {
                    continue;
                }
                let mut row_bytes: usize = 16; // chain link + bucket, as charged by `build`
                for (c, col) in batch.columns[..num_cols].iter().enumerate() {
                    row_bytes = row_bytes.saturating_add(columns[c].append_from(col, row));
                }
                buckets.push(bucket as u32);
                batch_bytes = batch_bytes.saturating_add(row_bytes);
            }
            if batch_bytes > 0 {
                reservation.add(batch_bytes)?;
            }
        }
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

        Ok(Arc::new(Self {
            columns,
            names,
            scopes,
            first_row_present,
            saw_any_row,
            rows: buckets.len(),
            index,
            _memory: reservation,
        }))
    }

    /// The duplicate chains of the index: `next[row]` is the next stored row with the same key
    /// (or, under [`JoinHashIndex::ByProbeRow`], in the same bucket).
    pub(super) fn chain_next(&self) -> &[u32] {
        match &self.index {
            JoinHashIndex::Empty => &[],
            JoinHashIndex::DenseInt64 { next, .. }
            | JoinHashIndex::SparseInt64 { next, .. }
            | JoinHashIndex::PartitionedInt64 { next, .. }
            | JoinHashIndex::SingleUtf8 { next, .. }
            | JoinHashIndex::PartitionedUtf8 { next, .. }
            | JoinHashIndex::Generic { next, .. }
            | JoinHashIndex::ByProbeRow { next, .. } => next,
        }
    }

    fn build_int64_index(
        data: &[i64],
        present: Option<&[bool]>,
        threads: usize,
        reservation: &mut MemoryReservation,
    ) -> StreamResult<JoinHashIndex> {
        let mut min_key = i64::MAX;
        let mut max_key = i64::MIN;
        for (idx, &k) in data.iter().enumerate() {
            if present.is_some_and(|p| !p[idx]) {
                continue;
            }
            if k < min_key {
                min_key = k;
            }
            if k > max_key {
                max_key = k;
            }
        }
        let span = (max_key as i128) - (min_key as i128);
        let mut next = vec![NO_ROW; data.len()];

        if (0..=DENSE_INT64_MAX_SPAN).contains(&span) {
            let len = (span as usize) + 1;
            reservation.add(len * 4)?;
            let mut heads = vec![NO_ROW; len];
            // Rows are prepended in reverse, so every chain runs in build order (`prepend_chains`).
            for (idx, &k) in data.iter().enumerate().rev() {
                if present.is_some_and(|p| !p[idx]) {
                    continue;
                }
                let slot = k.wrapping_sub(min_key) as usize;
                next[idx] = heads[slot];
                heads[slot] = idx as u32;
            }
            return Ok(JoinHashIndex::DenseInt64 { min_key, heads, next });
        }

        // Parallel 64-way radix-partitioned Int64 build for large build sides (`>= 65,536` rows).
        if data.len() >= PARALLEL_BUILD_MIN_ROWS && threads > 1 {
            let workers = threads.min(data.len() / 16_384).max(1);
            if workers > 1 {
                let n = data.len();
                let mut scatter_res = MemoryReservation::new(reservation.tracker());
                if scatter_res.is_enabled() {
                    // Charge temporary `(Vec<i64>, Vec<u32>)` scatter buffers (~12 bytes/row)
                    // so tight `--max-memory` budgets spill cleanly instead of overshooting.
                    scatter_res.add(n.saturating_mul(12))?;
                }
                let chunk_size = n.div_ceil(workers);
                let per_part_cap = (chunk_size / HASH_BUILD_PARTITIONS).saturating_add(16);

                // Phase 1: each worker scatters its contiguous row range into 64 hash partitions
                // in ascending row order.
                let mut all_parts: Vec<Vec<(Vec<i64>, Vec<u32>)>> = std::thread::scope(|s| {
                    let mut handles = Vec::with_capacity(workers);
                    for w in 0..workers {
                        let start = (w * chunk_size).min(n);
                        let end = ((w + 1) * chunk_size).min(n);
                        handles.push(s.spawn(move || {
                            let mut parts: Vec<(Vec<i64>, Vec<u32>)> = (0..HASH_BUILD_PARTITIONS)
                                .map(|_| (Vec::with_capacity(per_part_cap), Vec::with_capacity(per_part_cap)))
                                .collect();
                            for (idx, &k) in data[start..end].iter().enumerate() {
                                let row = start + idx;
                                if present.is_some_and(|p| !p[row]) {
                                    continue;
                                }
                                let p = (hash_i64(k) >> HASH_BUILD_PART_SHIFT) as usize;
                                parts[p].0.push(k);
                                parts[p].1.push(row as u32);
                            }
                            parts
                        }));
                    }
                    handles
                        .into_iter()
                        .map(|h| h.join().expect("join build worker"))
                        .collect()
                });

                // Phase 2: build the 64 disjoint partition hash tables in parallel, iterating
                // workers and rows in reverse so every duplicate chain preserves exact build order.
                type BuiltInt64Partition = (HashTable<(i64, u32)>, Vec<(u32, u32)>);
                let parts_per_worker = HASH_BUILD_PARTITIONS.div_ceil(workers);
                let built_chunks: Vec<Vec<BuiltInt64Partition>> = {
                    let all_parts_ref = &all_parts;
                    std::thread::scope(|s| {
                        let mut handles = Vec::with_capacity(workers);
                        for w in 0..workers {
                            let p_start = (w * parts_per_worker).min(HASH_BUILD_PARTITIONS);
                            let p_end = ((w + 1) * parts_per_worker).min(HASH_BUILD_PARTITIONS);
                            handles.push(s.spawn(move || {
                                let mut out = Vec::with_capacity(p_end.saturating_sub(p_start));
                                for p in p_start..p_end {
                                    let cap: usize = all_parts_ref.iter().map(|wp| wp[p].1.len()).sum();
                                    let mut table: HashTable<(i64, u32)> = HashTable::with_capacity(cap);
                                    let mut links: Vec<(u32, u32)> = Vec::new();
                                    for wp in all_parts_ref.iter().rev() {
                                        let (keys, rows) = &wp[p];
                                        for (&k, &row_id) in keys.iter().zip(rows.iter()).rev() {
                                            let slot_h = hash_i64(k).rotate_left(6);
                                            if let Some((_, head)) = table.find_mut(slot_h, |&(ek, _)| ek == k) {
                                                links.push((row_id, *head));
                                                *head = row_id;
                                            } else {
                                                table.insert_unique(slot_h, (k, row_id), |&(ek, _)| {
                                                    hash_i64(ek).rotate_left(6)
                                                });
                                            }
                                        }
                                    }
                                    out.push((table, links));
                                }
                                out
                            }));
                        }
                        handles
                            .into_iter()
                            .map(|h| h.join().expect("join build worker"))
                            .collect()
                    })
                };

                // Release scatter buffers in parallel while stitching duplicate chains.
                let mut tables: Vec<HashTable<(i64, u32)>> = Vec::with_capacity(HASH_BUILD_PARTITIONS);
                std::thread::scope(|s| {
                    for wp in all_parts.drain(..) {
                        s.spawn(move || drop(wp));
                    }
                    for chunk in built_chunks {
                        for (table, links) in chunk {
                            tables.push(table);
                            for (row_id, prev_head) in links {
                                next[row_id as usize] = prev_head;
                            }
                        }
                    }
                });
                let tables: Box<[HashTable<(i64, u32)>; HASH_BUILD_PARTITIONS]> =
                    tables.into_boxed_slice().try_into().expect("exactly 64 partitions");
                return Ok(JoinHashIndex::PartitionedInt64 {
                    min_key,
                    max_key,
                    tables,
                    next,
                });
            }
        }

        // Sparse Int64 hash table; rows are prepended in reverse, so every chain runs in build
        // order (`prepend_chains`).
        let mut table: HashTable<(i64, u32)> = HashTable::with_capacity(data.len());
        for (idx, &k) in data.iter().enumerate().rev() {
            if present.is_some_and(|p| !p[idx]) {
                continue;
            }
            let row_id = idx as u32;
            let h = hash_i64(k);
            if let Some((_, head)) = table.find_mut(h, |&(ek, _)| ek == k) {
                next[idx] = *head;
                *head = row_id;
            } else {
                table.insert_unique(h, (k, row_id), |&(ek, _)| hash_i64(ek));
            }
        }
        Ok(JoinHashIndex::SparseInt64 {
            min_key,
            max_key,
            table,
            next,
        })
    }

    fn build_utf8_index(
        key_col: usize,
        data: &[u8],
        offsets: &[u32],
        present: Option<&[bool]>,
        threads: usize,
        reservation: &mut MemoryReservation,
    ) -> StreamResult<JoinHashIndex> {
        let n = offsets.len().saturating_sub(1);
        let hasher = DefaultHashBuilder::default();
        let mut next = vec![NO_ROW; n];

        // Parallel 64-way radix-partitioned zero-copy Utf8 build for large build sides (`>= 65,536` rows).
        if n >= PARALLEL_BUILD_MIN_ROWS && threads > 1 {
            let workers = threads.min(n / 16_384).max(1);
            if workers > 1 {
                let mut scatter_res = MemoryReservation::new(reservation.tracker());
                if scatter_res.is_enabled() {
                    // Charge temporary `(Vec<u64>, Vec<u32>)` scatter buffers (~12 bytes/row)
                    // so tight `--max-memory` budgets spill cleanly instead of overshooting.
                    scatter_res.add(n.saturating_mul(12))?;
                }
                let chunk_size = n.div_ceil(workers);
                let per_part_cap = (chunk_size / HASH_BUILD_PARTITIONS).saturating_add(16);

                // Phase 1: compute hashes and scatter into 64 partitions in ascending row order.
                let mut all_parts: Vec<Vec<(Vec<u64>, Vec<u32>)>> = std::thread::scope(|s| {
                    let hasher_ref = &hasher;
                    let mut handles = Vec::with_capacity(workers);
                    for w in 0..workers {
                        let start = (w * chunk_size).min(n);
                        let end = ((w + 1) * chunk_size).min(n);
                        handles.push(s.spawn(move || {
                            let mut parts: Vec<(Vec<u64>, Vec<u32>)> = (0..HASH_BUILD_PARTITIONS)
                                .map(|_| (Vec::with_capacity(per_part_cap), Vec::with_capacity(per_part_cap)))
                                .collect();
                            for row in start..end {
                                if present.is_some_and(|p| !p[row]) {
                                    continue;
                                }
                                let s_off = offsets[row] as usize;
                                let e_off = offsets[row + 1] as usize;
                                let h = hash_bytes(hasher_ref, &data[s_off..e_off]);
                                let p = (h >> HASH_BUILD_PART_SHIFT) as usize;
                                parts[p].0.push(h);
                                parts[p].1.push(row as u32);
                            }
                            parts
                        }));
                    }
                    handles
                        .into_iter()
                        .map(|h| h.join().expect("join build worker"))
                        .collect()
                });

                // Phase 2: build 64 disjoint zero-copy `HashTable<u32>` partitions in parallel,
                // referencing `columns[key_col]` directly and walking reverse row order (`prepend_chains`).
                type BuiltUtf8Partition = (HashTable<u32>, Vec<(u32, u32)>);
                let parts_per_worker = HASH_BUILD_PARTITIONS.div_ceil(workers);
                let built_chunks: Vec<Vec<BuiltUtf8Partition>> = {
                    let all_parts_ref = &all_parts;
                    let hasher_ref = &hasher;
                    std::thread::scope(|s| {
                        let mut handles = Vec::with_capacity(workers);
                        for w in 0..workers {
                            let p_start = (w * parts_per_worker).min(HASH_BUILD_PARTITIONS);
                            let p_end = ((w + 1) * parts_per_worker).min(HASH_BUILD_PARTITIONS);
                            handles.push(s.spawn(move || {
                                let mut out = Vec::with_capacity(p_end.saturating_sub(p_start));
                                for p in p_start..p_end {
                                    let cap: usize = all_parts_ref.iter().map(|wp| wp[p].1.len()).sum();
                                    let mut table: HashTable<u32> = HashTable::with_capacity(cap);
                                    let mut links: Vec<(u32, u32)> = Vec::new();
                                    for wp in all_parts_ref.iter().rev() {
                                        let (hashes, rows) = &wp[p];
                                        for (&h, &row_id) in hashes.iter().zip(rows.iter()).rev() {
                                            let slot_h = h.rotate_left(6);
                                            let r = row_id as usize;
                                            let slice = &data[offsets[r] as usize..offsets[r + 1] as usize];
                                            if let Some(head) = table.find_mut(slot_h, |&existing_id| {
                                                let er = existing_id as usize;
                                                &data[offsets[er] as usize..offsets[er + 1] as usize] == slice
                                            }) {
                                                links.push((row_id, *head));
                                                *head = row_id;
                                            } else {
                                                table.insert_unique(slot_h, row_id, |&existing_id| {
                                                    let er = existing_id as usize;
                                                    hash_bytes(
                                                        hasher_ref,
                                                        &data[offsets[er] as usize..offsets[er + 1] as usize],
                                                    )
                                                    .rotate_left(6)
                                                });
                                            }
                                        }
                                    }
                                    out.push((table, links));
                                }
                                out
                            }));
                        }
                        handles
                            .into_iter()
                            .map(|h| h.join().expect("join build worker"))
                            .collect()
                    })
                };

                let mut tables: Vec<HashTable<u32>> = Vec::with_capacity(HASH_BUILD_PARTITIONS);
                std::thread::scope(|s| {
                    for wp in all_parts.drain(..) {
                        s.spawn(move || drop(wp));
                    }
                    for chunk in built_chunks {
                        for (table, links) in chunk {
                            tables.push(table);
                            for (row_id, prev_head) in links {
                                next[row_id as usize] = prev_head;
                            }
                        }
                    }
                });
                let tables: Box<[HashTable<u32>; HASH_BUILD_PARTITIONS]> =
                    tables.into_boxed_slice().try_into().expect("exactly 64 partitions");
                return Ok(JoinHashIndex::PartitionedUtf8 {
                    key_col,
                    tables,
                    next,
                    hasher,
                });
            }
        }

        // Single-threaded zero-copy Utf8 index; rows are prepended in reverse (`prepend_chains`).
        let mut table: HashTable<u32> = HashTable::with_capacity(n);
        for idx in (0..n).rev() {
            if present.is_some_and(|p| !p[idx]) {
                continue;
            }
            let s = offsets[idx] as usize;
            let e = offsets[idx + 1] as usize;
            let slice = &data[s..e];
            let h = hash_bytes(&hasher, slice);
            let row_id = idx as u32;
            if let Some(head) = table.find_mut(h, |&existing_id| {
                let er = existing_id as usize;
                &data[offsets[er] as usize..offsets[er + 1] as usize] == slice
            }) {
                next[idx] = *head;
                *head = row_id;
            } else {
                table.insert_unique(h, row_id, |&existing_id| {
                    let er = existing_id as usize;
                    hash_bytes(&hasher, &data[offsets[er] as usize..offsets[er + 1] as usize])
                });
            }
        }
        Ok(JoinHashIndex::SingleUtf8 {
            key_col,
            table,
            next,
            hasher,
        })
    }

    fn build_generic_single_col_index(
        col: &BuildColumn,
        num_rows: usize,
        present: Option<&[bool]>,
        reservation: &mut MemoryReservation,
    ) -> StreamResult<JoinHashIndex> {
        let all_indices: Vec<u32> = (0..num_rows as u32).collect();
        let typed = col.gather(&all_indices, UnmatchedFill::Missing);
        let mut arena = Vec::new();
        let mut spans = Vec::with_capacity(num_rows);
        let mut row_ids = Vec::new();
        let mut buf = Vec::new();
        for row in 0..num_rows {
            if present.is_some_and(|p| !p[row]) {
                continue;
            }
            buf.clear();
            encode_column(&typed, row, &mut buf);
            let s = arena.len() as u32;
            arena.extend_from_slice(&buf);
            let e = arena.len() as u32;
            spans.push((s, e));
            if present.is_some() {
                row_ids.push(row as u32);
            }
        }
        Self::build_generic_index(
            arena,
            &spans,
            present.map(|_| row_ids.as_slice()),
            num_rows,
            reservation,
        )
    }

    fn build_generic_index(
        raw_arena: Vec<u8>,
        raw_spans: &[(u32, u32)],
        row_ids: Option<&[u32]>,
        total_rows: usize,
        reservation: &mut MemoryReservation,
    ) -> StreamResult<JoinHashIndex> {
        let n = raw_spans.len();
        let hasher = DefaultHashBuilder::default();
        let mut arena: Vec<u8> = Vec::new();
        let mut spans: Vec<(u32, u32)> = Vec::new();
        let mut table: HashTable<(u32, u32)> = HashTable::with_capacity(n);
        let mut next = vec![NO_ROW; total_rows];

        // Rows are prepended in reverse, so every chain runs in build order (`prepend_chains`).
        for (idx, &(rs, re)) in raw_spans.iter().enumerate().rev() {
            let slice = &raw_arena[rs as usize..re as usize];
            let h = hash_bytes(&hasher, slice);
            let row_id = row_ids.map_or(idx as u32, |ids| ids[idx]);
            if let Some((_, head)) = table.find_mut(h, |&(span_idx, _)| {
                let (as_, ae) = spans[span_idx as usize];
                &arena[as_ as usize..ae as usize] == slice
            }) {
                next[row_id as usize] = *head;
                *head = row_id;
            } else {
                let span_idx = spans.len() as u32;
                let a_start = arena.len() as u32;
                arena.extend_from_slice(slice);
                let a_end = arena.len() as u32;
                spans.push((a_start, a_end));
                table.insert_unique(h, (span_idx, row_id), |&(si, _)| {
                    let (as_, ae) = spans[si as usize];
                    hash_bytes(&hasher, &arena[as_ as usize..ae as usize])
                });
            }
        }
        reservation.add(arena.len() + spans.len() * 8)?;
        Ok(JoinHashIndex::Generic {
            arena,
            spans,
            table,
            next,
            hasher,
        })
    }

    pub(crate) fn output_plan(
        &self,
        left_schema: &BatchSchema,
        left_scopes: &[ColumnScope],
        join_type: LogicalJoinType,
        projections: Option<&ScopedProjections>,
    ) -> JoinOutputPlan {
        let mut names = left_schema.names.clone();
        let mut types = left_schema.types.clone();
        let mut scopes = left_scopes.to_vec();
        let mut right_specs = Vec::new();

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
                        });
                    }
                }
                LogicalJoinType::Left | LogicalJoinType::Right => {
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
                            });
                        }
                    }
                    // Emit BareOnly column when accessed bare (unmatched -> NULL if in row 0, else left fallback).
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
                });
                residual_names.push(rname.clone());
                residual_scopes.push(ColumnScope::BareOnly);
                residual_right_specs.push(RightOutputCol {
                    right_col: c,
                    unmatched: UnmatchedFill::Missing,
                    left_bare_fallback: Some(lcol),
                    unmatched_null: false,
                });
            } else {
                residual_names.push(rname.clone());
                residual_scopes.push(scope);
                residual_right_specs.push(RightOutputCol {
                    right_col: c,
                    unmatched: UnmatchedFill::Missing,
                    left_bare_fallback: left_bare_col,
                    unmatched_null: false,
                });
            }
        }

        JoinOutputPlan {
            schema: BatchSchema { names, types },
            scopes,
            right_specs,
            residual_names,
            residual_scopes,
            residual_right_specs,
        }
    }

    #[inline]
    fn probe_int64_head(&self, key: i64) -> u32 {
        match &self.index {
            JoinHashIndex::DenseInt64 { min_key, heads, .. } => {
                if key >= *min_key {
                    let delta = key.wrapping_sub(*min_key) as u64;
                    if delta < heads.len() as u64 {
                        heads[delta as usize]
                    } else {
                        NO_ROW
                    }
                } else {
                    NO_ROW
                }
            }
            JoinHashIndex::SparseInt64 {
                min_key,
                max_key,
                table,
                ..
            } => {
                if key < *min_key || key > *max_key {
                    return NO_ROW;
                }
                table
                    .find(hash_i64(key), |&(ek, _)| ek == key)
                    .map_or(NO_ROW, |&(_, h)| h)
            }
            JoinHashIndex::PartitionedInt64 {
                min_key,
                max_key,
                tables,
                ..
            } => {
                if key < *min_key || key > *max_key {
                    return NO_ROW;
                }
                let h = hash_i64(key);
                let p = (h >> HASH_BUILD_PART_SHIFT) as usize;
                tables[p]
                    .find(h.rotate_left(6), |&(ek, _)| ek == key)
                    .map_or(NO_ROW, |&(_, head)| head)
            }
            _ => NO_ROW,
        }
    }

    #[inline]
    fn probe_utf8_head(&self, bytes: &[u8]) -> u32 {
        match &self.index {
            JoinHashIndex::SingleUtf8 {
                key_col, table, hasher, ..
            } => {
                let BuildColumn::Utf8 { data, offsets, .. } = &self.columns[*key_col] else {
                    return NO_ROW;
                };
                let h = hash_bytes(hasher, bytes);
                table
                    .find(h, |&head| {
                        let r = head as usize;
                        &data[offsets[r] as usize..offsets[r + 1] as usize] == bytes
                    })
                    .copied()
                    .unwrap_or(NO_ROW)
            }
            JoinHashIndex::PartitionedUtf8 {
                key_col,
                tables,
                hasher,
                ..
            } => {
                let BuildColumn::Utf8 { data, offsets, .. } = &self.columns[*key_col] else {
                    return NO_ROW;
                };
                let h = hash_bytes(hasher, bytes);
                let p = (h >> HASH_BUILD_PART_SHIFT) as usize;
                tables[p]
                    .find(h.rotate_left(6), |&head| {
                        let r = head as usize;
                        &data[offsets[r] as usize..offsets[r + 1] as usize] == bytes
                    })
                    .copied()
                    .unwrap_or(NO_ROW)
            }
            _ => NO_ROW,
        }
    }

    #[inline]
    fn probe_generic_head(&self, encoded: &[u8]) -> u32 {
        let JoinHashIndex::Generic {
            arena,
            spans,
            table,
            hasher,
            ..
        } = &self.index
        else {
            return NO_ROW;
        };
        let h = hash_bytes(hasher, encoded);
        table
            .find(h, |&(si, _)| {
                let (s, e) = spans[si as usize];
                &arena[s as usize..e as usize] == encoded
            })
            .map_or(NO_ROW, |&(_, head)| head)
    }

    /// The first stored row whose key equals the key of `row` in `batch` (`NO_ROW` when there
    /// is none, or the row's key is `NULL`/`MISSING`); the rest follow in [`Self::chain_next`].
    /// `key_fields` are the probing side's key paths, `resolved` their columns in `batch`.
    /// Inlined into its two loops, the probe's and the tag operator's.
    #[inline(always)]
    pub(super) fn probe_head(
        &self,
        key_fields: &[PathExpr],
        resolved: &[Option<(usize, usize)>],
        key_buf: &mut Vec<u8>,
        batch: &ColumnBatch,
        row: usize,
    ) -> u32 {
        match &self.index {
            JoinHashIndex::Empty | JoinHashIndex::ByProbeRow { .. } => NO_ROW,
            JoinHashIndex::DenseInt64 { .. }
            | JoinHashIndex::SparseInt64 { .. }
            | JoinHashIndex::PartitionedInt64 { .. } => {
                let Some((col_idx, next_seg)) = resolved[0] else {
                    return NO_ROW;
                };
                let key_opt = if next_seg >= key_fields[0].path_segments.len() {
                    match &batch.columns[col_idx] {
                        TypedColumn::Int64 { data, null, missing } => {
                            if missing.is_set(row) && null.is_set(row) {
                                Some(data[row])
                            } else {
                                None
                            }
                        }
                        TypedColumn::Float64 { data, null, missing } => {
                            if missing.is_set(row) && null.is_set(row) {
                                crate::common::types::f64_to_exact_i64(data[row])
                            } else {
                                None
                            }
                        }
                        TypedColumn::Mixed { data, null, missing } => {
                            if missing.is_set(row) && null.is_set(row) {
                                match data[row] {
                                    Value::Int(v) => Some(v),
                                    Value::Float(f) => crate::common::types::f64_to_exact_i64(f.into_inner()),
                                    _ => None,
                                }
                            } else {
                                None
                            }
                        }
                        _ => None,
                    }
                } else {
                    match extract_path_value(batch, row, &key_fields[0], col_idx, next_seg) {
                        Value::Int(v) => Some(v),
                        Value::Float(f) => crate::common::types::f64_to_exact_i64(f.into_inner()),
                        _ => None,
                    }
                };
                key_opt.map_or(NO_ROW, |key| self.probe_int64_head(key))
            }
            JoinHashIndex::SingleUtf8 { .. } | JoinHashIndex::PartitionedUtf8 { .. } => {
                let Some((col_idx, next_seg)) = resolved[0] else {
                    return NO_ROW;
                };
                let owned_bytes: Option<Vec<u8>>;
                let slice_opt: Option<&[u8]> = if next_seg >= key_fields[0].path_segments.len() {
                    match &batch.columns[col_idx] {
                        TypedColumn::Utf8 {
                            data,
                            offsets,
                            null,
                            missing,
                        } => {
                            if missing.is_set(row) && null.is_set(row) {
                                Some(&data[offsets[row] as usize..offsets[row + 1] as usize])
                            } else {
                                None
                            }
                        }
                        TypedColumn::DictUtf8 {
                            dict_data,
                            dict_offsets,
                            codes,
                            null,
                            missing,
                        } => {
                            if missing.is_set(row) && null.is_set(row) {
                                let code = codes[row] as usize;
                                Some(&dict_data[dict_offsets[code] as usize..dict_offsets[code + 1] as usize])
                            } else {
                                None
                            }
                        }
                        TypedColumn::Mixed { data, null, missing } => {
                            if missing.is_set(row) && null.is_set(row) {
                                match &data[row] {
                                    Value::String(s) => Some(s.as_bytes()),
                                    _ => None,
                                }
                            } else {
                                None
                            }
                        }
                        _ => None,
                    }
                } else {
                    owned_bytes = match extract_path_value(batch, row, &key_fields[0], col_idx, next_seg) {
                        Value::String(s) => Some(s.as_bytes().to_vec()),
                        _ => None,
                    };
                    owned_bytes.as_deref()
                };
                slice_opt.map_or(NO_ROW, |bytes| self.probe_utf8_head(bytes))
            }
            JoinHashIndex::Generic { .. } => {
                key_buf.clear();
                for (k_idx, key_path) in key_fields.iter().enumerate() {
                    let Some((col_idx, next_seg)) = resolved[k_idx] else {
                        return NO_ROW;
                    };
                    if next_seg >= key_path.path_segments.len() {
                        if is_column_absent(&batch.columns[col_idx], row) {
                            return NO_ROW;
                        }
                        encode_column(&batch.columns[col_idx], row, key_buf);
                    } else {
                        let v = extract_path_value(batch, row, key_path, col_idx, next_seg);
                        if matches!(v, Value::Null | Value::Missing) {
                            return NO_ROW;
                        }
                        let tmp = TypedColumn::Mixed {
                            data: vec![v],
                            null: Bitmap::all_set(1),
                            missing: Bitmap::all_set(1),
                        };
                        encode_column(&tmp, 0, key_buf);
                    }
                }
                self.probe_generic_head(key_buf)
            }
        }
    }
}

#[cfg(test)]
mod chain_order_tests {
    use super::*;

    /// The rows of the chain that starts at `head`, in chain order.
    fn chain(next: &[u32], mut head: u32) -> Vec<u32> {
        let mut rows = Vec::new();
        while head != NO_ROW {
            rows.push(head);
            head = next[head as usize];
        }
        rows
    }

    /// Every index kind chains a key's present rows in build order (`Join.prepend_chains`):
    /// the probe emits matches in the right input's order, so a chain out of order would
    /// reorder join output.
    #[test]
    fn every_index_chains_duplicate_keys_in_build_order() {
        let present = [true, true, false, true, true, true, true];
        let expected = |keys: &[usize]| -> Vec<Vec<u32>> {
            // Distinct key ids 0, 1, 2 at these row positions; row 2 is absent.
            (0..3)
                .map(|id| {
                    (0..keys.len() as u32)
                        .filter(|&row| keys[row as usize] == id && present[row as usize])
                        .collect()
                })
                .collect()
        };
        let ids = [0, 1, 0, 2, 1, 0, 1];
        let want = expected(&ids);
        let mut reservation = MemoryReservation::default();

        for keys in [[5, 3, 9], [5_000_000_000, -7, i64::MIN]] {
            let data: Vec<i64> = ids.iter().map(|&id| keys[id]).collect();
            let index = HashJoinTable::build_int64_index(&data, Some(&present), 1, &mut reservation).unwrap();
            let got: Vec<Vec<u32>> = match &index {
                JoinHashIndex::DenseInt64 { min_key, heads, next } => keys
                    .iter()
                    .map(|&k| chain(next, heads[k.wrapping_sub(*min_key) as usize]))
                    .collect(),
                JoinHashIndex::SparseInt64 { table, next, .. } => keys
                    .iter()
                    .map(|&k| chain(next, table.find(hash_i64(k), |&(ek, _)| ek == k).unwrap().1))
                    .collect(),
                _ => unreachable!("an Int64 key column builds an Int64 index"),
            };
            assert_eq!(got, want, "keys {keys:?}");
        }

        let words = ["b", "", "a\u{0}"];
        let mut data = Vec::new();
        let mut offsets = vec![0u32];
        for &id in &ids {
            data.extend_from_slice(words[id].as_bytes());
            offsets.push(data.len() as u32);
        }
        let index = HashJoinTable::build_utf8_index(0, &data, &offsets, Some(&present), 1, &mut reservation).unwrap();
        let JoinHashIndex::SingleUtf8 {
            table, next, hasher, ..
        } = &index
        else {
            unreachable!("a Utf8 key column builds a Utf8 index")
        };
        let head = |key: &[u8]| {
            *table
                .find(hash_bytes(hasher, key), |&rid| {
                    let r = rid as usize;
                    &data[offsets[r] as usize..offsets[r + 1] as usize] == key
                })
                .unwrap()
        };
        let got: Vec<Vec<u32>> = words.iter().map(|w| chain(next, head(w.as_bytes()))).collect();
        assert_eq!(got, want, "utf8");

        // Generic keys arrive as encoded spans of the present rows, with their row ids.
        let mut raw = Vec::new();
        let mut raw_spans = Vec::new();
        let mut row_ids = Vec::new();
        for (row, &id) in ids.iter().enumerate() {
            if !present[row] {
                continue;
            }
            let start = raw.len() as u32;
            raw.extend_from_slice(words[id].as_bytes());
            raw_spans.push((start, raw.len() as u32));
            row_ids.push(row as u32);
        }
        let index =
            HashJoinTable::build_generic_index(raw, &raw_spans, Some(&row_ids), ids.len(), &mut reservation).unwrap();
        let JoinHashIndex::Generic {
            arena,
            spans,
            table,
            next,
            hasher,
        } = &index
        else {
            unreachable!("build_generic_index builds a Generic index")
        };
        let head = |key: &[u8]| {
            table
                .find(hash_bytes(hasher, key), |&(span, _)| {
                    let (s, e) = spans[span as usize];
                    &arena[s as usize..e as usize] == key
                })
                .unwrap()
                .1
        };
        let got: Vec<Vec<u32>> = words.iter().map(|w| chain(next, head(w.as_bytes()))).collect();
        assert_eq!(got, want, "generic");
    }

    /// Parallel radix-partitioned index construction (`>= 65,536` rows, `threads > 1`)
    /// preserves exact `prepend_chains` build order for duplicate keys, respects absent-key
    /// masks, and matches single-threaded `SingleUtf8` and `SparseInt64` probes on every key.
    #[test]
    fn parallel_partitioned_utf8_and_int64_indexes_match_serial_and_preserve_chain_order() {
        let n = 80_000usize;
        let present: Vec<bool> = (0..n).map(|i| i % 13 != 0).collect();

        // 1. High-cardinality + duplicate Utf8 keys.
        let mut data = Vec::with_capacity(n * 12);
        let mut offsets = Vec::with_capacity(n + 1);
        offsets.push(0u32);
        for i in 0..n {
            // Mix unique keys and repeating keys (20,000 distinct buckets -> 4x duplicates).
            let key = format!("req-{:06}", i % 20_000);
            data.extend_from_slice(key.as_bytes());
            offsets.push(data.len() as u32);
        }
        let mut res_s = MemoryReservation::default();
        let mut res_p = MemoryReservation::default();
        let serial_utf8 = HashJoinTable::build_utf8_index(0, &data, &offsets, Some(&present), 1, &mut res_s).unwrap();
        let parallel_utf8 = HashJoinTable::build_utf8_index(0, &data, &offsets, Some(&present), 4, &mut res_p).unwrap();
        assert!(matches!(serial_utf8, JoinHashIndex::SingleUtf8 { .. }));
        assert!(matches!(parallel_utf8, JoinHashIndex::PartitionedUtf8 { .. }));

        let lookup_utf8 = |idx: &JoinHashIndex, key: &[u8]| -> Vec<u32> {
            match idx {
                JoinHashIndex::SingleUtf8 {
                    table, next, hasher, ..
                } => {
                    let h = hash_bytes(hasher, key);
                    let head = table
                        .find(h, |&rid| {
                            let r = rid as usize;
                            &data[offsets[r] as usize..offsets[r + 1] as usize] == key
                        })
                        .copied()
                        .unwrap_or(NO_ROW);
                    chain(next, head)
                }
                JoinHashIndex::PartitionedUtf8 {
                    tables, next, hasher, ..
                } => {
                    let h = hash_bytes(hasher, key);
                    let p = (h >> HASH_BUILD_PART_SHIFT) as usize;
                    let head = tables[p]
                        .find(h.rotate_left(6), |&rid| {
                            let r = rid as usize;
                            &data[offsets[r] as usize..offsets[r + 1] as usize] == key
                        })
                        .copied()
                        .unwrap_or(NO_ROW);
                    chain(next, head)
                }
                _ => unreachable!(),
            }
        };
        for k in (0..20_000).step_by(37) {
            let key = format!("req-{k:06}");
            let expected: Vec<u32> = (0..n)
                .filter(|&i| i % 20_000 == k && present[i])
                .map(|i| i as u32)
                .collect();
            assert_eq!(lookup_utf8(&serial_utf8, key.as_bytes()), expected, "serial key {key}");
            assert_eq!(
                lookup_utf8(&parallel_utf8, key.as_bytes()),
                expected,
                "parallel key {key}"
            );
        }
        assert!(lookup_utf8(&parallel_utf8, b"req-missing").is_empty());

        // 2. Sparse Int64 keys (wide span > DENSE_INT64_MAX_SPAN) with duplicates & negatives.
        let ints: Vec<i64> = (0..n)
            .map(|i| ((i % 20_000) as i64).wrapping_mul(100_003) - 500_000_000)
            .collect();
        let serial_i64 = HashJoinTable::build_int64_index(&ints, Some(&present), 1, &mut res_s).unwrap();
        let parallel_i64 = HashJoinTable::build_int64_index(&ints, Some(&present), 4, &mut res_p).unwrap();
        assert!(matches!(serial_i64, JoinHashIndex::SparseInt64 { .. }));
        assert!(matches!(parallel_i64, JoinHashIndex::PartitionedInt64 { .. }));

        let lookup_i64 = |idx: &JoinHashIndex, key: i64| -> Vec<u32> {
            match idx {
                JoinHashIndex::SparseInt64 { table, next, .. } => {
                    let head = table
                        .find(hash_i64(key), |&(ek, _)| ek == key)
                        .map_or(NO_ROW, |&(_, h)| h);
                    chain(next, head)
                }
                JoinHashIndex::PartitionedInt64 { tables, next, .. } => {
                    let h = hash_i64(key);
                    let p = (h >> HASH_BUILD_PART_SHIFT) as usize;
                    let head = tables[p]
                        .find(h.rotate_left(6), |&(ek, _)| ek == key)
                        .map_or(NO_ROW, |&(_, h)| h);
                    chain(next, head)
                }
                _ => unreachable!(),
            }
        };
        for k in (0..20_000).step_by(37) {
            let key = (k as i64).wrapping_mul(100_003) - 500_000_000;
            let expected: Vec<u32> = (0..n)
                .filter(|&i| i % 20_000 == k && present[i])
                .map(|i| i as u32)
                .collect();
            assert_eq!(lookup_i64(&serial_i64, key), expected, "serial i64 {key}");
            assert_eq!(lookup_i64(&parallel_i64, key), expected, "parallel i64 {key}");
        }
        assert!(lookup_i64(&parallel_i64, i64::MAX).is_empty());
    }
}
