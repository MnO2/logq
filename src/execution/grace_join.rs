//! Shared Grace Hash Join engine (`Join.graceHashJoin_eq_joinSpec` in `lean/Logq/Join.lean`).
//!
//! Both the columnar batch Grace join (`batch_hash_join::grace_spill::GraceHashJoinOperator`)
//! and the row-oriented Grace join (`stream::join::HashJoinStream`) share this single
//! partition-recursion, single-key skew detection, earliest-error cutoff (`seq > err_seq`),
//! and `(left_seq, match_idx)` ordered draining state machine.

use crate::execution::memory::MemoryTracker;
use crate::execution::sort_spill::{RunMerge, SpillHook, SpillRow, SpilledRuns};
use crate::execution::spill::{MAX_SPILL_RECURSION_DEPTH, SpillSegment, choose_hash_partitions};
use crate::execution::types::{StreamError, StreamResult};

/// Tracks the globally earliest failing `(left_seq, right_seq)` across all Grace partitions (and
/// optional absent-key `UNKNOWN AND err` residual checks) so probing and draining apply one
/// identical cutoff rule.
pub(crate) struct GraceErrorState {
    earliest: Option<(u64, u32, StreamError)>,
}

impl GraceErrorState {
    pub(crate) fn new() -> Self {
        Self { earliest: None }
    }

    /// Record an error observed at `(fail_seq, fail_right_seq)`, retaining the strictly earliest
    /// position in `(left_seq, right_seq)` order.
    pub(crate) fn record_at(&mut self, fail_seq: u64, fail_right_seq: u32, err: StreamError) {
        if self
            .earliest
            .as_ref()
            .is_none_or(|(prev_seq, prev_right, _)| (fail_seq, fail_right_seq) < (*prev_seq, *prev_right))
        {
            self.earliest = Some((fail_seq, fail_right_seq, err));
        }
    }

    /// Record an error from reading the upstream left input after `left_seq` rows arrived.
    /// `MemoryBudgetExceeded` fails immediately; row/I/O errors defer behind `0..left_seq`
    /// so earlier rows (and any earlier residual error or `LIMIT` stop) preserve pipelined order.
    pub(crate) fn record_upstream_left_error(&mut self, left_seq: u64, err: StreamError) -> StreamResult<()> {
        if matches!(err, StreamError::MemoryBudgetExceeded) {
            return Err(err);
        }
        self.record_at(left_seq, 0, err);
        Ok(())
    }

    /// Whether `seq` lies strictly after the earliest known failing left row.
    #[inline]
    pub(crate) fn exceeds_cutoff(&self, seq: u64) -> bool {
        self.earliest.as_ref().is_some_and(|(err_seq, _, _)| seq > *err_seq)
    }

    /// Whether `(seq, match_idx)` lies at or after the earliest known failing `(left_seq, right_seq)`.
    #[inline]
    pub(crate) fn exceeds_cutoff_at(&self, seq: u64, match_idx: u32) -> bool {
        self.earliest.as_ref().is_some_and(|(err_seq, err_right, _)| {
            seq > *err_seq || (seq == *err_seq && *err_right != u32::MAX && match_idx >= *err_right)
        })
    }

    pub(crate) fn take_error(&mut self) -> Option<StreamError> {
        self.earliest.take().map(|(_, _, err)| err)
    }
}

/// Outcome of hash-repartitioning an oversized right build partition under a new seed.
pub(crate) struct RightRepartition {
    pub(crate) segments: Vec<Option<SpillSegment>>,
    pub(crate) non_empty_parts: usize,
    /// `true` when at least two distinct canonical join keys were observed in the partition.
    /// `false` proves single-key skew: every row shares one identical key so no hash seed
    /// can ever split the partition.
    pub(crate) has_multiple_keys: bool,
}

/// Format-specific build/probe/repartition hooks plugged into the shared Grace Hash Join driver.
pub(crate) trait GraceBackend {
    /// Output payload carried alongside `(left_seq, match_idx)` inside [`SpilledRuns`].
    type OutputItem: Send + 'static;
    /// In-memory build-side table loaded for one hash partition.
    type PartitionTable;

    fn tracker(&self) -> &MemoryTracker;
    fn is_outer(&self) -> bool;

    /// Whether unmatched right-side rows must also be emitted (`FULL OUTER JOIN`).
    fn is_right_outer(&self) -> bool {
        false
    }

    /// Attempt to load `right_seg` into memory under `self.tracker()`.
    /// Returns `Ok(Some(table))` if it fits, or `Ok(None)` when the partition exceeds the
    /// memory budget and must be recursively repartitioned.
    fn try_load_right_partition(&self, right_seg: &SpillSegment) -> StreamResult<Option<Self::PartitionTable>>;

    /// Repartition `right_seg` into `sub_parts` sub-partitions using `next_seed`.
    fn repartition_right(
        &self,
        right_seg: SpillSegment,
        sub_parts: usize,
        sub_flush: usize,
        next_seed: u64,
    ) -> StreamResult<RightRepartition>;

    /// Repartition `left_seg` into `sub_parts` sub-partitions using `next_seed`.
    fn repartition_left(
        &self,
        left_seg: SpillSegment,
        sub_parts: usize,
        sub_flush: usize,
        next_seed: u64,
    ) -> StreamResult<Vec<Option<SpillSegment>>>;

    /// Probe `left_seg` against `table` (or `None` when the matching right partition is empty
    /// on an outer join), writing `(left_seq, match_idx, OutputItem)` rows in ascending order
    /// into `runs` and recording any failing `left_seq` into `error_state`.
    fn probe_partition(
        &self,
        table: Option<Self::PartitionTable>,
        left_seg: SpillSegment,
        runs: &mut SpilledRuns,
        error_state: &mut GraceErrorState,
    ) -> StreamResult<()>;

    /// Stream every row in an unmatched right partition (or absent-key right lane) directly into
    /// `runs` with key `(u64::MAX, right_seq)` for `FULL OUTER JOIN` in O(1) memory.
    fn emit_unmatched_right_segment(
        &self,
        _right_seg: SpillSegment,
        _runs: &mut SpilledRuns,
        _error_state: &mut GraceErrorState,
    ) -> StreamResult<()> {
        Ok(())
    }
}

/// Ordered `(left_seq, match_idx)` drain over merged Grace partition output runs, applying
/// [`GraceErrorState::exceeds_cutoff`] and clean exhaustion on error or EOF.
pub(crate) struct GraceDrain<T: Send + 'static> {
    merge: Option<RunMerge<(u64, u32, T)>>,
    error_state: GraceErrorState,
}

impl<T: Send + 'static> GraceDrain<T>
where
    (u64, u32, T): SpillRow,
{
    pub(crate) fn from_runs(
        runs: SpilledRuns,
        tracker: &MemoryTracker,
        error_state: GraceErrorState,
    ) -> StreamResult<Self> {
        let merge = if runs.is_empty() {
            None
        } else {
            Some(runs.into_merge(
                tracker,
                Box::new(|a: &(u64, u32, T), b: &(u64, u32, T)| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1))),
            )?)
        };
        Ok(Self { merge, error_state })
    }

    /// Yield the next single item in `(left_seq, match_idx)` order (row pipeline).
    pub(crate) fn next_item(&mut self) -> StreamResult<Option<T>> {
        if let Some(merge) = self.merge.as_mut() {
            match merge.next()? {
                Some((seq, match_idx, item)) => {
                    if !self.error_state.exceeds_cutoff_at(seq, match_idx) {
                        return Ok(Some(item));
                    }
                    self.merge = None;
                }
                None => {
                    self.merge = None;
                }
            }
        }
        if let Some(err) = self.error_state.take_error() {
            return Err(err);
        }
        Ok(None)
    }

    /// Drain up to `max_rows` / `max_bytes` items in `(left_seq, match_idx)` order (batch pipeline).
    /// Any cutoff error is deferred until the next call if earlier rows were already collected,
    /// so earlier rows (and downstream `LIMIT`) are preserved before surfacing the error.
    pub(crate) fn next_chunk<F>(
        &mut self,
        max_rows: usize,
        max_bytes: usize,
        mut item_bytes: F,
    ) -> StreamResult<Option<Vec<T>>>
    where
        F: FnMut(&T) -> usize,
    {
        let mut out = Vec::new();
        let mut bytes = 0usize;
        if let Some(merge) = self.merge.as_mut() {
            while out.len() < max_rows && (out.is_empty() || bytes < max_bytes) {
                match merge.next()? {
                    Some((seq, match_idx, item)) => {
                        if self.error_state.exceeds_cutoff_at(seq, match_idx) {
                            self.merge = None;
                            break;
                        }
                        bytes = bytes.saturating_add(item_bytes(&item));
                        out.push(item);
                    }
                    None => {
                        self.merge = None;
                        break;
                    }
                }
            }
        }
        if !out.is_empty() {
            return Ok(Some(out));
        }
        if let Some(err) = self.error_state.take_error() {
            return Err(err);
        }
        Ok(None)
    }
}

/// Probe all Grace hash partitions (plus optional outer-join absent-key lanes), recursively
/// repartitioning any build partition that exceeds the memory budget, and return a unified
/// [`GraceDrain`] over the resulting sorted runs.
pub(crate) fn execute_grace_partitions<B: GraceBackend>(
    backend: &B,
    right_segs: Vec<Option<SpillSegment>>,
    left_segs: Vec<Option<SpillSegment>>,
    absent_left_seg: Option<SpillSegment>,
    absent_right_seg: Option<SpillSegment>,
    mut error_state: GraceErrorState,
) -> StreamResult<GraceDrain<B::OutputItem>>
where
    (u64, u32, B::OutputItem): SpillRow,
{
    let mut runs = SpilledRuns::create(backend.tracker(), SpillHook::from_env())?;

    // 1. Emit absent-key unmatched outer-join left lane (for inner joins, `absent_left_seg` is
    //    only kept for absent-key residual error checking and must not emit unmatched rows).
    if let Some(aseg) = absent_left_seg {
        if backend.is_outer() {
            backend.probe_partition(None, aseg, &mut runs, &mut error_state)?;
        }
    }

    // 2. Process each hash partition pair independently; drop unused segments immediately.
    for (right_seg, left_seg) in right_segs.into_iter().zip(left_segs) {
        match (right_seg, left_seg) {
            (rseg, Some(lseg)) => {
                process_grace_partition(backend, rseg, lseg, 0, 0, &mut runs, &mut error_state)?;
            }
            (Some(rseg), None) if backend.is_right_outer() => {
                backend.emit_unmatched_right_segment(rseg, &mut runs, &mut error_state)?;
            }
            _ => {}
        }
    }

    // 3. Emit absent-key unmatched right lane for FULL OUTER JOIN (cannot match any left row).
    if let Some(r_absent) = absent_right_seg {
        if backend.is_right_outer() {
            backend.emit_unmatched_right_segment(r_absent, &mut runs, &mut error_state)?;
        }
    }

    GraceDrain::from_runs(runs, backend.tracker(), error_state)
}

fn process_grace_partition<B: GraceBackend>(
    backend: &B,
    right_seg: Option<SpillSegment>,
    left_seg: SpillSegment,
    seed: u64,
    depth: usize,
    runs: &mut SpilledRuns,
    error_state: &mut GraceErrorState,
) -> StreamResult<()> {
    let Some(rseg) = right_seg else {
        if backend.is_outer() {
            backend.probe_partition(None, left_seg, runs, error_state)?;
        }
        return Ok(());
    };

    if let Some(table) = backend.try_load_right_partition(&rseg)? {
        // Reclaim right partition disk space immediately before probing.
        drop(rseg);
        return backend.probe_partition(Some(table), left_seg, runs, error_state);
    }

    let mut cur_rseg = rseg;
    let mut cur_seed = seed;
    let mut cur_depth = depth;
    let (sub_r_segs, sub_parts, sub_flush, split_seed, next_depth) = loop {
        if cur_depth >= MAX_SPILL_RECURSION_DEPTH {
            return Err(StreamError::MemoryBudgetExceeded);
        }
        let next_seed = cur_seed + 1;
        let (sub_parts, sub_flush) = choose_hash_partitions(backend.tracker().limit());
        let rep = backend.repartition_right(cur_rseg, sub_parts, sub_flush, next_seed)?;
        // Only fail fast when every row shares one identical canonical key (true single-key
        // skew). If multiple distinct keys happened to collide into one sub-partition under
        // `next_seed`, advance the seed and retry without wasting a pass over `left_seg`.
        if !rep.has_multiple_keys {
            return Err(StreamError::MemoryBudgetExceeded);
        }
        if rep.non_empty_parts > 1 {
            break (rep.segments, sub_parts, sub_flush, next_seed, cur_depth + 1);
        }
        let Some(only_seg) = rep.segments.into_iter().flatten().next() else {
            return Ok(());
        };
        cur_rseg = only_seg;
        cur_seed = next_seed;
        cur_depth += 1;
    };
    let sub_l_segs = backend.repartition_left(left_seg, sub_parts, sub_flush, split_seed)?;
    for (sr, sl) in sub_r_segs.into_iter().zip(sub_l_segs) {
        match (sr, sl) {
            (sr, Some(sl)) => {
                process_grace_partition(backend, sr, sl, split_seed, next_depth, runs, error_state)?;
            }
            (Some(sr), None) if backend.is_right_outer() => {
                backend.emit_unmatched_right_segment(sr, runs, error_state)?;
            }
            _ => {}
        }
    }
    Ok(())
}
