//! Specialized read-only hash indexes and probing for [`HashJoinTable`].
//!
//! Covers direct dense-array `Int64`, open-addressed `SparseInt64`, zero-copy `SingleUtf8`,
//! 64-way radix-partitioned parallel `PartitionedInt64` / `PartitionedUtf8`, canonical-key
//! `Generic`, and left-built `ByProbeRow`. Every index kind prepends duplicate keys in
//! reverse build order (`Join.prepend_chains`) so probing emits matches in exact build order.

use super::*;
use crate::common::types::Value;
use crate::execution::batch::{ColumnBatch, TypedColumn};
use crate::execution::group_key::encode_column;
use crate::execution::memory::MemoryReservation;
use crate::execution::types::StreamResult;
use crate::simd::bitmap::Bitmap;
use crate::syntax::ast::PathExpr;
use hashbrown::{DefaultHashBuilder, HashTable};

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

/// Accumulated build-side columns and optional generic key buffers passed to
/// [`JoinHashIndex::build_from_columns`].
pub(super) struct IndexBuildInput<'a> {
    pub(super) columns: &'a [BuildColumn],
    pub(super) direct_single_key: Option<usize>,
    pub(super) num_indexed: usize,
    pub(super) num_stored: usize,
    pub(super) present: Option<&'a [bool]>,
    pub(super) generic_arena: Vec<u8>,
    pub(super) generic_spans: Vec<(u32, u32)>,
    pub(super) generic_row_ids: Option<Vec<u32>>,
}

impl JoinHashIndex {
    /// The duplicate chains of the index: `next[row]` is the next stored row with the same key
    /// (or, under [`Self::ByProbeRow`], in the same bucket).
    pub(super) fn chain_next(&self) -> &[u32] {
        match self {
            Self::Empty => &[],
            Self::DenseInt64 { next, .. }
            | Self::SparseInt64 { next, .. }
            | Self::PartitionedInt64 { next, .. }
            | Self::SingleUtf8 { next, .. }
            | Self::PartitionedUtf8 { next, .. }
            | Self::Generic { next, .. }
            | Self::ByProbeRow { next, .. } => next,
        }
    }

    /// Build the most specialized index over `input.columns` for the accumulated rows.
    pub(super) fn build_from_columns(
        input: IndexBuildInput<'_>,
        threads: usize,
        reservation: &mut MemoryReservation,
    ) -> StreamResult<Self> {
        if input.num_indexed == 0 {
            return Ok(Self::Empty);
        }
        if let Some(key_col) = input.direct_single_key {
            match &input.columns[key_col] {
                BuildColumn::Int64 { data, .. } => Self::build_int64(data, input.present, threads, reservation),
                BuildColumn::Utf8 { data, offsets, .. } => {
                    Self::build_utf8(key_col, data, offsets, input.present, threads, reservation)
                }
                other => Self::build_generic_single_col(other, input.num_stored, input.present, reservation),
            }
        } else {
            Self::build_generic(
                input.generic_arena,
                &input.generic_spans,
                input.generic_row_ids.as_deref(),
                input.num_stored,
                reservation,
            )
        }
    }

    pub(super) fn build_int64(
        data: &[i64],
        present: Option<&[bool]>,
        threads: usize,
        reservation: &mut MemoryReservation,
    ) -> StreamResult<Self> {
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
            return Ok(Self::DenseInt64 { min_key, heads, next });
        }

        // Parallel 64-way radix-partitioned Int64 build for large build sides (`>= 65,536` rows).
        // If temporary scatter buffers do not fit in the active budget (or the default 512 MiB
        // build ceiling when `--max-memory` is unset), fall through cleanly to the single-threaded
        // build path which requires zero scatter buffer memory.
        if data.len() >= PARALLEL_BUILD_MIN_ROWS && threads > 1 {
            let workers = threads.min(data.len() / 16_384).max(1);
            if workers > 1 {
                let n = data.len();
                let mut scatter_res = MemoryReservation::new(reservation.tracker());
                if !scatter_res.is_enabled() || scatter_res.add(n.saturating_mul(12)).is_ok() {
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
                    return Ok(Self::PartitionedInt64 {
                        min_key,
                        max_key,
                        tables,
                        next,
                    });
                }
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
        Ok(Self::SparseInt64 {
            min_key,
            max_key,
            table,
            next,
        })
    }

    pub(super) fn build_utf8(
        key_col: usize,
        data: &[u8],
        offsets: &[u32],
        present: Option<&[bool]>,
        threads: usize,
        reservation: &mut MemoryReservation,
    ) -> StreamResult<Self> {
        let n = offsets.len().saturating_sub(1);
        let hasher = DefaultHashBuilder::default();
        let mut next = vec![NO_ROW; n];

        // Parallel 64-way radix-partitioned zero-copy Utf8 build for large build sides (`>= 65,536` rows).
        // If temporary scatter buffers do not fit in the active budget (or the default 512 MiB
        // build ceiling when `--max-memory` is unset), fall through cleanly to the single-threaded
        // build path which requires zero scatter buffer memory.
        if n >= PARALLEL_BUILD_MIN_ROWS && threads > 1 {
            let workers = threads.min(n / 16_384).max(1);
            if workers > 1 {
                let mut scatter_res = MemoryReservation::new(reservation.tracker());
                if !scatter_res.is_enabled() || scatter_res.add(n.saturating_mul(12)).is_ok() {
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
                    return Ok(Self::PartitionedUtf8 {
                        key_col,
                        tables,
                        next,
                        hasher,
                    });
                }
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
        Ok(Self::SingleUtf8 {
            key_col,
            table,
            next,
            hasher,
        })
    }

    pub(super) fn build_generic_single_col(
        col: &BuildColumn,
        num_rows: usize,
        present: Option<&[bool]>,
        reservation: &mut MemoryReservation,
    ) -> StreamResult<Self> {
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
        Self::build_generic(
            arena,
            &spans,
            present.map(|_| row_ids.as_slice()),
            num_rows,
            reservation,
        )
    }

    pub(super) fn build_generic(
        raw_arena: Vec<u8>,
        raw_spans: &[(u32, u32)],
        row_ids: Option<&[u32]>,
        total_rows: usize,
        reservation: &mut MemoryReservation,
    ) -> StreamResult<Self> {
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
        Ok(Self::Generic {
            arena,
            spans,
            table,
            next,
            hasher,
        })
    }

    #[inline]
    fn probe_int64_head(&self, key: i64) -> u32 {
        match self {
            Self::DenseInt64 { min_key, heads, .. } => {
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
            Self::SparseInt64 {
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
            Self::PartitionedInt64 {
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
    fn probe_utf8_head(&self, columns: &[BuildColumn], bytes: &[u8]) -> u32 {
        match self {
            Self::SingleUtf8 {
                key_col, table, hasher, ..
            } => {
                let BuildColumn::Utf8 { data, offsets, .. } = &columns[*key_col] else {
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
            Self::PartitionedUtf8 {
                key_col,
                tables,
                hasher,
                ..
            } => {
                let BuildColumn::Utf8 { data, offsets, .. } = &columns[*key_col] else {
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
        let Self::Generic {
            arena,
            spans,
            table,
            hasher,
            ..
        } = self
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
    #[inline(always)]
    pub(super) fn probe_head(
        &self,
        columns: &[BuildColumn],
        key_fields: &[PathExpr],
        resolved: &[Option<crate::execution::batch::ResolvedColumn>],
        key_buf: &mut Vec<u8>,
        batch: &ColumnBatch,
        row: usize,
    ) -> u32 {
        match self {
            Self::Empty | Self::ByProbeRow { .. } => NO_ROW,
            Self::DenseInt64 { .. } | Self::SparseInt64 { .. } | Self::PartitionedInt64 { .. } => {
                let Some(res) = resolved[0] else {
                    return NO_ROW;
                };
                let key_opt = if res.is_direct(&key_fields[0]) {
                    match &batch.columns[res.index] {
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
                    match extract_path_value(batch, row, &key_fields[0], res) {
                        Value::Int(v) => Some(v),
                        Value::Float(f) => crate::common::types::f64_to_exact_i64(f.into_inner()),
                        _ => None,
                    }
                };
                key_opt.map_or(NO_ROW, |key| self.probe_int64_head(key))
            }
            Self::SingleUtf8 { .. } | Self::PartitionedUtf8 { .. } => {
                let Some(res) = resolved[0] else {
                    return NO_ROW;
                };
                let owned_bytes: Option<Vec<u8>>;
                let slice_opt: Option<&[u8]> = if res.is_direct(&key_fields[0]) {
                    match &batch.columns[res.index] {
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
                    owned_bytes = match extract_path_value(batch, row, &key_fields[0], res) {
                        Value::String(s) => Some(s.as_bytes().to_vec()),
                        _ => None,
                    };
                    owned_bytes.as_deref()
                };
                slice_opt.map_or(NO_ROW, |bytes| self.probe_utf8_head(columns, bytes))
            }
            Self::Generic { .. } => {
                key_buf.clear();
                for (k_idx, key_path) in key_fields.iter().enumerate() {
                    let Some(res) = resolved[k_idx] else {
                        return NO_ROW;
                    };
                    if res.is_direct(key_path) {
                        if is_column_absent(&batch.columns[res.index], row) {
                            return NO_ROW;
                        }
                        encode_column(&batch.columns[res.index], row, key_buf);
                    } else {
                        let v = extract_path_value(batch, row, key_path, res);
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
            let index = JoinHashIndex::build_int64(&data, Some(&present), 1, &mut reservation).unwrap();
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
        let index = JoinHashIndex::build_utf8(0, &data, &offsets, Some(&present), 1, &mut reservation).unwrap();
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
        let index = JoinHashIndex::build_generic(raw, &raw_spans, Some(&row_ids), ids.len(), &mut reservation).unwrap();
        let JoinHashIndex::Generic {
            arena,
            spans,
            table,
            next,
            hasher,
        } = &index
        else {
            unreachable!("build_generic builds a Generic index")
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
        let serial_utf8 = JoinHashIndex::build_utf8(0, &data, &offsets, Some(&present), 1, &mut res_s).unwrap();
        let parallel_utf8 = JoinHashIndex::build_utf8(0, &data, &offsets, Some(&present), 4, &mut res_p).unwrap();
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
        let serial_i64 = JoinHashIndex::build_int64(&ints, Some(&present), 1, &mut res_s).unwrap();
        let parallel_i64 = JoinHashIndex::build_int64(&ints, Some(&present), 4, &mut res_p).unwrap();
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

    #[test]
    fn parallel_index_build_falls_back_to_serial_when_scatter_buffer_exceeds_budget() {
        let n = 70_000usize;
        // Budget too small for the `n * 12` (~840 KiB) scatter buffer, so parallel build must
        // fall back cleanly to the single-threaded index without failing with MemoryBudgetExceeded.
        let tight_tracker = crate::execution::memory::MemoryTracker::new(Some(64 * 1024));
        let mut res_i64 = MemoryReservation::new(tight_tracker.clone());
        let ints: Vec<i64> = (0..n).map(|i| (i as i64) * 100_003 - 500_000_000).collect();
        let built_i64 = JoinHashIndex::build_int64(&ints, None, 4, &mut res_i64).unwrap();
        assert!(matches!(built_i64, JoinHashIndex::SparseInt64 { .. }));

        let mut data = Vec::new();
        let mut offsets = Vec::with_capacity(n + 1);
        offsets.push(0u32);
        for i in 0..n {
            let s = format!("k-{i:06}");
            data.extend_from_slice(s.as_bytes());
            offsets.push(data.len() as u32);
        }
        let mut res_utf8 = MemoryReservation::new(tight_tracker);
        let built_utf8 = JoinHashIndex::build_utf8(0, &data, &offsets, None, 4, &mut res_utf8).unwrap();
        assert!(matches!(built_utf8, JoinHashIndex::SingleUtf8 { .. }));
    }
}
