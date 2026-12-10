//! Partitioned parallel state merge, parallel distinct-set merge, and accumulator folding.

use super::key_store::{GroupKeyStore, GroupSlot, LOW_HALF, check_group_count, slot_hash, stored_key, table_hash};
use super::state::PartialAggregateState;
use super::top_n::TopNPruneSpec;
use super::{estimate_accumulator, estimate_group, update_charge};
use crate::execution::batch::ColumnBatch;
use crate::execution::memory::{MemoryReservation, MemoryTracker};
use crate::execution::types::{AccumulatorState, StreamError, StreamResult};
use hashbrown::hash_table::Entry;

impl PartialAggregateState {
    /// Merge chunk states in task order and finish them: the groups, order and values of
    /// merging each state into the first one with `merge` and calling `finish`, as non-empty
    /// batches in order, each with its own memory charge. From `min_groups` groups in all
    /// (normally `PARALLEL_MERGE_MIN_GROUPS`) and with more than one thread, the merge is
    /// partitioned and parallel (`finish_partitioned`).
    pub(crate) fn finish_merged(
        states: Vec<Self>,
        threads: usize,
        min_groups: usize,
    ) -> StreamResult<Vec<(ColumnBatch, MemoryReservation)>> {
        Self::finish_merged_with_top_n(states, threads, min_groups, None).map(|(batches, _)| batches)
    }

    /// Merge chunk states in task order and finish them, optionally fusing zero-allocation
    /// borrowed-key Top-N pruning directly into each segment (`topN_partitioned_groupAcc` in
    /// `lean/Logq/GroupMerge.lean`).
    ///
    /// Returns `(batches, fused)` where `fused` is `true` when `top_n` was applied during
    /// finalization (so the caller does not need a second post-finalization `prune_top_n` pass).
    pub(crate) fn finish_merged_with_top_n(
        states: Vec<Self>,
        threads: usize,
        min_groups: usize,
        top_n: Option<&TopNPruneSpec>,
    ) -> StreamResult<(Vec<(ColumnBatch, MemoryReservation)>, bool)> {
        let groups: usize = states.iter().map(Self::len).sum();
        let fused_cols = top_n.and_then(|spec| {
            states
                .iter()
                .find(|s| !s.accumulators.is_empty())
                .or_else(|| states.first())
                .and_then(|s| s.resolve_fused_top_n(spec))
        });
        if threads > 1 && states.len() > 1 && groups >= min_groups {
            let fused = top_n.zip(fused_cols.as_deref());
            let batches = Self::finish_partitioned_with_top_n(states, threads, fused)?;
            return Ok((batches, fused.is_some()));
        }
        let merged = if threads > 1
            && states.len() > 1
            && states.iter().map(Self::distinct_elem_count).sum::<usize>() >= PARALLEL_DISTINCT_MIN_ELEMS
        {
            Self::merge_states_parallel_distinct(states, threads)?
        } else {
            let mut states = states.into_iter();
            let Some(mut acc) = states.next() else {
                return Ok((Vec::new(), top_n.is_some()));
            };
            for state in states {
                acc.merge(state)?;
            }
            acc
        };
        if let (Some(spec), Some(sort_cols)) = (top_n, fused_cols.as_deref()) {
            if merged.len() > spec.limit {
                return Ok((merged.finish_top_n(spec, sort_cols)?.into_iter().collect(), true));
            }
            let (batch, reservation) = merged.finish()?;
            return Ok((
                if batch.len == 0 {
                    Vec::new()
                } else {
                    vec![(batch, reservation)]
                },
                true,
            ));
        }
        let (batch, reservation) = merged.finish()?;
        Ok((
            if batch.len == 0 {
                Vec::new()
            } else {
                vec![(batch, reservation)]
            },
            false,
        ))
    }

    /// Merge chunk states in task order while deferring `CountDistinct` and `SumDistinct`
    /// accumulators so large per-group distinct sets are deduplicated and summed in parallel by
    /// radix partitioning (`countDistinct_partitioned_merge`,
    /// `sumDistinct_intOnly_partitioned_merge` in `lean/Logq/Aggregate.lean`).
    fn merge_states_parallel_distinct(states: Vec<Self>, threads: usize) -> StreamResult<Self> {
        use crate::execution::types::{DistinctKeySet, DistinctNumState};

        enum DeferredDistinct {
            None,
            CountDistinct(Vec<DistinctKeySet>),
            SumDistinct(Vec<DistinctNumState>),
        }

        let mut iter = states.into_iter();
        let mut merged = iter.next().expect("caller checked states.len() > 1");
        merged.key_store.ensure_bytes();
        let stride = merged.stride;
        let charge_enabled = merged.reservation.is_enabled();
        let mut deferred_mem = MemoryReservation::new(merged.reservation.tracker());
        let mut deferred: Vec<(DeferredDistinct, usize, usize)> = Vec::with_capacity(merged.accumulators.len());
        for acc in &mut merged.accumulators {
            let before = if charge_enabled { estimate_accumulator(acc) } else { 0 };
            match acc {
                AccumulatorState::CountDistinct(set) => {
                    let taken = std::mem::replace(set.as_mut(), DistinctKeySet::new());
                    deferred.push((DeferredDistinct::CountDistinct(vec![taken]), before, 0));
                }
                AccumulatorState::SumDistinct(num) => {
                    let taken = std::mem::replace(num.as_mut(), DistinctNumState::new());
                    deferred.push((DeferredDistinct::SumDistinct(vec![taken]), before, 0));
                }
                _ => deferred.push((DeferredDistinct::None, 0, 0)),
            }
        }

        for mut later in iter {
            later.reservation.resize(0)?;
            later.key_store.ensure_bytes();
            let (merged_keys, merged_key_ends) = merged.key_store.ensure_bytes();
            let GroupKeyStore::Bytes {
                keys: later_keys,
                key_ends: later_key_ends,
            } = later.key_store
            else {
                unreachable!()
            };
            merged.table.reserve(later.hashes.len(), slot_hash);
            merged.hashes.reserve(later.hashes.len());
            merged_key_ends.reserve(later_key_ends.len());
            merged_keys.reserve(later_keys.len());
            merged.accumulators.reserve(later.accumulators.len());
            let mut later_exact = later.exact_keys.into_iter().peekable();
            let mut later_accs = later.accumulators.into_iter();
            let mut start = 0;
            for (group, (&hash, &end)) in later.hashes.iter().zip(&later_key_ends).enumerate() {
                let bytes = &later_keys[start..end];
                start = end;
                let exact = later_exact
                    .next_if(|(index, _)| *index == group)
                    .map(|(_, values)| values);
                let entry = merged.table.entry(
                    table_hash(hash),
                    |slot| slot.matches(hash) && stored_key(merged_keys, merged_key_ends, slot.index()) == bytes,
                    slot_hash,
                );
                match entry {
                    Entry::Occupied(entry) => {
                        let index = entry.get().index();
                        let base = index * stride;
                        for offset in 0..stride {
                            let right = later_accs.next().expect("stride matches accumulator count");
                            let slot = base + offset;
                            match (&mut deferred[slot], right) {
                                (
                                    (DeferredDistinct::CountDistinct(sets), _, extra),
                                    AccumulatorState::CountDistinct(set),
                                ) => {
                                    if charge_enabled {
                                        let payload = set.estimated_payload_bytes();
                                        deferred_mem.add(payload)?;
                                        *extra = extra.saturating_add(payload);
                                    }
                                    sets.push(*set);
                                }
                                (
                                    (DeferredDistinct::SumDistinct(nums), _, extra),
                                    AccumulatorState::SumDistinct(num),
                                ) => {
                                    if charge_enabled {
                                        let payload = num.estimated_payload_bytes();
                                        deferred_mem.add(payload)?;
                                        *extra = extra.saturating_add(payload);
                                    }
                                    nums.push(*num);
                                }
                                (_, right) => {
                                    let left = &mut merged.accumulators[slot];
                                    let before = if charge_enabled { estimate_accumulator(left) } else { 0 };
                                    merge_accumulator(left, right)?;
                                    if charge_enabled {
                                        update_charge(&mut merged.reservation, left, before)?;
                                    }
                                }
                            }
                        }
                    }
                    Entry::Vacant(entry) => {
                        let index = merged.hashes.len();
                        check_group_count(index)?;
                        let first = merged.accumulators.len();
                        let mut added_deferred_bytes = 0usize;
                        for right in later_accs.by_ref().take(stride) {
                            match right {
                                AccumulatorState::CountDistinct(set) => {
                                    let payload = if charge_enabled {
                                        set.estimated_payload_bytes()
                                    } else {
                                        0
                                    };
                                    if charge_enabled {
                                        deferred_mem.add(payload)?;
                                        added_deferred_bytes = added_deferred_bytes.saturating_add(payload);
                                    }
                                    let empty = AccumulatorState::CountDistinct(Box::new(DistinctKeySet::new()));
                                    let before = if charge_enabled {
                                        estimate_accumulator(&empty)
                                    } else {
                                        0
                                    };
                                    deferred.push((DeferredDistinct::CountDistinct(vec![*set]), before, payload));
                                    merged.accumulators.push(empty);
                                }
                                AccumulatorState::SumDistinct(num) => {
                                    let payload = if charge_enabled {
                                        num.estimated_payload_bytes()
                                    } else {
                                        0
                                    };
                                    if charge_enabled {
                                        deferred_mem.add(payload)?;
                                        added_deferred_bytes = added_deferred_bytes.saturating_add(payload);
                                    }
                                    let empty = AccumulatorState::SumDistinct(Box::new(DistinctNumState::new()));
                                    let before = if charge_enabled {
                                        estimate_accumulator(&empty)
                                    } else {
                                        0
                                    };
                                    deferred.push((DeferredDistinct::SumDistinct(vec![*num]), before, payload));
                                    merged.accumulators.push(empty);
                                }
                                other => {
                                    deferred.push((DeferredDistinct::None, 0, 0));
                                    merged.accumulators.push(other);
                                }
                            }
                        }
                        if charge_enabled {
                            let charge = estimate_group(bytes.len(), &merged.accumulators[first..], exact.as_deref());
                            if let Err(error) = merged.reservation.add(charge) {
                                merged.accumulators.truncate(first);
                                deferred.truncate(first);
                                let _ = deferred_mem.resize(deferred_mem.bytes().saturating_sub(added_deferred_bytes));
                                return Err(error);
                            }
                        }
                        entry.insert(GroupSlot::new(hash, index));
                        merged.hashes.push(hash);
                        merged_keys.extend_from_slice(bytes);
                        merged_key_ends.push(merged_keys.len());
                        if let Some(values) = exact {
                            merged.exact_keys.push((index, values));
                        }
                    }
                }
            }
        }

        // Resolve large deferred distinct sets via parallel radix partitioning; batch smaller
        // multi-worker slots and resolve them in parallel across slots.
        let mut small_slots: Vec<(usize, DeferredDistinct, usize, usize)> = Vec::new();
        for (slot, (item, before, extra)) in deferred.into_iter().enumerate() {
            match item {
                DeferredDistinct::None => {}
                DeferredDistinct::CountDistinct(mut sets) => {
                    let total_elems: usize = sets.iter().map(DistinctKeySet::len).sum();
                    if sets.len() > 1 && total_elems >= PARALLEL_DISTINCT_MIN_ELEMS {
                        let count = DistinctKeySet::parallel_count_union(sets, threads);
                        merged.accumulators[slot] =
                            AccumulatorState::CountDistinct(Box::new(DistinctKeySet::from_count(count)));
                        if charge_enabled {
                            deferred_mem.resize(deferred_mem.bytes().saturating_sub(extra))?;
                            update_charge(&mut merged.reservation, &merged.accumulators[slot], before)?;
                        }
                    } else if sets.len() == 1 {
                        merged.accumulators[slot] = AccumulatorState::CountDistinct(Box::new(sets.pop().unwrap()));
                        if charge_enabled {
                            deferred_mem.resize(deferred_mem.bytes().saturating_sub(extra))?;
                            update_charge(&mut merged.reservation, &merged.accumulators[slot], before)?;
                        }
                    } else {
                        small_slots.push((slot, DeferredDistinct::CountDistinct(sets), before, extra));
                    }
                }
                DeferredDistinct::SumDistinct(mut nums) => {
                    let total_elems: usize = nums.iter().map(DistinctNumState::len).sum();
                    if nums.len() > 1 && total_elems >= PARALLEL_DISTINCT_MIN_ELEMS {
                        if let Some(res) = DistinctNumState::parallel_sum_int_only(&nums, threads) {
                            merged.accumulators[slot] = AccumulatorState::Sum(res?);
                            if charge_enabled {
                                deferred_mem.resize(deferred_mem.bytes().saturating_sub(extra))?;
                                update_charge(&mut merged.reservation, &merged.accumulators[slot], before)?;
                            }
                        } else {
                            small_slots.push((slot, DeferredDistinct::SumDistinct(nums), before, extra));
                        }
                    } else if nums.len() == 1 {
                        merged.accumulators[slot] = AccumulatorState::SumDistinct(Box::new(nums.pop().unwrap()));
                        if charge_enabled {
                            deferred_mem.resize(deferred_mem.bytes().saturating_sub(extra))?;
                            update_charge(&mut merged.reservation, &merged.accumulators[slot], before)?;
                        }
                    } else {
                        small_slots.push((slot, DeferredDistinct::SumDistinct(nums), before, extra));
                    }
                }
            }
        }

        if !small_slots.is_empty() {
            let resolved: Vec<(usize, AccumulatorState, usize, usize)> =
                run_parallel(threads, small_slots, |_, (slot, item, before, extra)| {
                    let acc = match item {
                        DeferredDistinct::CountDistinct(sets) => {
                            let mut iter = sets.into_iter();
                            let mut acc = iter.next().unwrap_or_else(DistinctKeySet::new);
                            for s in iter {
                                acc.merge_from(s);
                            }
                            AccumulatorState::CountDistinct(Box::new(acc))
                        }
                        DeferredDistinct::SumDistinct(nums) => {
                            let mut iter = nums.into_iter();
                            let mut acc = iter.next().unwrap_or_else(DistinctNumState::new);
                            for n in iter {
                                acc.merge_from(n);
                            }
                            AccumulatorState::SumDistinct(Box::new(acc))
                        }
                        DeferredDistinct::None => unreachable!(),
                    };
                    Ok((slot, acc, before, extra))
                })?;
            for (slot, acc, before, extra) in resolved {
                merged.accumulators[slot] = acc;
                if charge_enabled {
                    deferred_mem.resize(deferred_mem.bytes().saturating_sub(extra))?;
                    update_charge(&mut merged.reservation, &merged.accumulators[slot], before)?;
                }
            }
        }
        drop(deferred_mem);

        Ok(merged)
    }
}

/// From this many groups in all chunk states, `finish_merged` merges partitions in parallel.
pub(crate) const PARALLEL_MERGE_MIN_GROUPS: usize = 1 << 16;

/// From this many distinct elements across chunk states (when outer group count is below
/// `PARALLEL_MERGE_MIN_GROUPS`), `finish_merged_with_top_n` merges `CountDistinct` and
/// integer-only `SumDistinct` sets in parallel by radix partitioning.
pub(crate) const PARALLEL_DISTINCT_MIN_ELEMS: usize = 1 << 14;

/// The partition of a key hash: the low half of the hash scaled to `0..partitions`. Table
/// entries keep only the high half, so each partition's table sees well-mixed hashes.
pub(super) fn partition_of(hash: u64, partitions: usize) -> usize {
    (((hash & LOW_HALF) * partitions as u64) >> 32) as usize
}

/// One chunk state's group indices, by partition, each partition's in group order.
pub(super) struct PartitionIndex {
    starts: Vec<u32>,
    groups: Vec<u32>,
}

impl PartitionIndex {
    pub(super) fn new(hashes: &[u64], partitions: usize) -> Self {
        let mut starts = vec![0u32; partitions + 1];
        for &hash in hashes {
            starts[partition_of(hash, partitions) + 1] += 1;
        }
        for partition in 0..partitions {
            starts[partition + 1] += starts[partition];
        }
        let mut next = starts.clone();
        let mut groups = vec![0u32; hashes.len()];
        for (group, &hash) in hashes.iter().enumerate() {
            let slot = &mut next[partition_of(hash, partitions)];
            groups[*slot as usize] = group as u32;
            *slot += 1;
        }
        Self { starts, groups }
    }

    pub(super) fn of(&self, partition: usize) -> &[u32] {
        &self.groups[self.starts[partition] as usize..self.starts[partition + 1] as usize]
    }
}

/// The first group of a key in task order: its task and its index in that task's state, and
/// the position of its merged accumulators if its key recurs in a later task.
#[derive(Clone, Copy)]
pub(super) struct Owner {
    pub(super) task: u32,
    pub(super) group: u32,
    pub(super) merged: u32,
}

pub(super) const UNMERGED: u32 = u32::MAX;

/// One partition's merge: the owners of its keys, in task and group order, and the merged
/// accumulators of the owners whose key recurs.
pub(super) struct PartitionMerge {
    pub(super) owners: Vec<Owner>,
    /// Where each task's owners end in `owners`.
    task_ends: Vec<usize>,
    pub(super) merged: Vec<AccumulatorState>,
    _reservation: MemoryReservation,
}

impl PartitionMerge {
    pub(super) fn owners_of(&self, task: usize) -> &[Owner] {
        let start = if task == 0 { 0 } else { self.task_ends[task - 1] };
        &self.owners[start..self.task_ends[task]]
    }
}

#[derive(Clone, Copy)]
pub(super) enum PartitionKeyMode {
    Int64,
    Utf8,
    Bytes,
}

/// Normalize all chunk states into a single uniform key representation before `merge_partition`:
/// stays `Int64` or `Utf8` when every non-empty state agrees, otherwise promotes all states to
/// canonical `Bytes` (stored hashes already agree without rehashing).
pub(super) fn normalize_partition_key_mode(states: &mut [PartialAggregateState]) -> PartitionKeyMode {
    let mut saw_int = false;
    let mut saw_utf8 = false;
    let mut saw_bytes = false;
    for state in states.iter() {
        if state.len() == 0 {
            continue;
        }
        match &state.key_store {
            GroupKeyStore::Empty => {}
            GroupKeyStore::Int64(_) => saw_int = true,
            GroupKeyStore::Utf8 { .. } => saw_utf8 = true,
            GroupKeyStore::Bytes { .. } => saw_bytes = true,
        }
    }
    if saw_int && !saw_utf8 && !saw_bytes {
        PartitionKeyMode::Int64
    } else if saw_utf8 && !saw_int && !saw_bytes {
        PartitionKeyMode::Utf8
    } else {
        for state in states.iter_mut() {
            state.key_store.ensure_bytes();
        }
        PartitionKeyMode::Bytes
    }
}

/// Merge one partition's groups of every chunk state, task by task, as `merge` would: a key's
/// first group becomes its owner, and later groups of the key are merged into a copy of the
/// owner's accumulators. The states are not changed.
pub(super) fn merge_partition(
    states: &[PartialAggregateState],
    indexes: &[PartitionIndex],
    partition: usize,
    mode: PartitionKeyMode,
    tracker: &MemoryTracker,
) -> StreamResult<PartitionMerge> {
    let stride = states[0].stride;
    let candidates: usize = indexes.iter().map(|index| index.of(partition).len()).sum();
    let mut reservation = MemoryReservation::new(tracker.clone());
    if reservation.is_enabled() {
        let entry_size = match mode {
            PartitionKeyMode::Int64 => size_of::<(i64, u32)>(),
            PartitionKeyMode::Utf8 | PartitionKeyMode::Bytes => size_of::<GroupSlot>(),
        };
        reservation
            .add(candidates * (size_of::<Owner>() + 3 * (entry_size + 1)) + states.len() * size_of::<usize>())?;
    }
    let mut owners: Vec<Owner> = Vec::with_capacity(candidates);
    let mut task_ends = Vec::with_capacity(states.len());
    let mut merged: Vec<AccumulatorState> = Vec::new();
    let mut merged_groups = 0u32;
    let charge_enabled = reservation.is_enabled();

    if matches!(mode, PartitionKeyMode::Int64) {
        // Store `(i64, owner_idx)` directly in the hash table so duplicate lookups compare keys
        // in-place without cross-worker random memory reads into `states[owner.task].key_store`.
        let mut table: hashbrown::HashTable<(i64, u32)> = hashbrown::HashTable::with_capacity(candidates);
        for (task, (state, index)) in states.iter().zip(indexes).enumerate() {
            let slice = index.of(partition);
            if slice.is_empty() {
                task_ends.push(owners.len());
                continue;
            }
            let GroupKeyStore::Int64(cur_vals) = &state.key_store else {
                unreachable!("normalized Int64 mode");
            };
            for &group_u32 in slice {
                let group = group_u32 as usize;
                let hash = state.hashes[group];
                let cur_val = cur_vals[group];
                match table.entry(
                    table_hash(hash),
                    |&(k, _)| k == cur_val,
                    |&(_, owner_idx)| {
                        let o = owners[owner_idx as usize];
                        table_hash(states[o.task as usize].hashes[o.group as usize])
                    },
                ) {
                    Entry::Occupied(entry) => {
                        let owner = &mut owners[entry.get().1 as usize];
                        if owner.merged == UNMERGED {
                            if merged.is_empty() && stride > 0 {
                                merged.reserve((candidates / 2).max(64) * stride);
                            }
                            let first = states[owner.task as usize].accumulators_of(owner.group as usize);
                            if charge_enabled {
                                reservation.add(estimate_group(0, first, None))?;
                            }
                            owner.merged = merged_groups;
                            merged_groups += 1;
                            merged.extend_from_slice(first);
                        }
                        let copy = owner.merged as usize;
                        let earlier = &mut merged[copy * stride..(copy + 1) * stride];
                        for (left, right) in earlier.iter_mut().zip(state.accumulators_of(group)) {
                            let before = if charge_enabled { estimate_accumulator(left) } else { 0 };
                            merge_accumulator_ref(left, right)?;
                            if charge_enabled {
                                update_charge(&mut reservation, left, before)?;
                            }
                        }
                    }
                    Entry::Vacant(entry) => {
                        check_group_count(owners.len())?;
                        entry.insert((cur_val, owners.len() as u32));
                        owners.push(Owner {
                            task: task as u32,
                            group: group_u32,
                            merged: UNMERGED,
                        });
                    }
                }
            }
            task_ends.push(owners.len());
        }
        return Ok(PartitionMerge {
            owners,
            task_ends,
            merged,
            _reservation: reservation,
        });
    }

    let mut table = hashbrown::HashTable::with_capacity(candidates);
    for (task, (state, index)) in states.iter().zip(indexes).enumerate() {
        for &group in index.of(partition) {
            let group = group as usize;
            let hash = state.hashes[group];
            let entry = match mode {
                PartitionKeyMode::Int64 => unreachable!(),
                PartitionKeyMode::Utf8 => {
                    let GroupKeyStore::Utf8 {
                        data: cur_data,
                        ends: cur_ends,
                    } = &state.key_store
                    else {
                        unreachable!("normalized Utf8 mode");
                    };
                    let cur_key = stored_key(cur_data, cur_ends, group);
                    table.entry(
                        table_hash(hash),
                        |slot: &GroupSlot| {
                            if !slot.matches(hash) {
                                return false;
                            }
                            let owner = owners[slot.index()];
                            let GroupKeyStore::Utf8 {
                                data: first_data,
                                ends: first_ends,
                            } = &states[owner.task as usize].key_store
                            else {
                                unreachable!("normalized Utf8 mode");
                            };
                            stored_key(first_data, first_ends, owner.group as usize) == cur_key
                        },
                        slot_hash,
                    )
                }
                PartitionKeyMode::Bytes => {
                    let GroupKeyStore::Bytes {
                        keys: cur_keys,
                        key_ends: cur_ends,
                    } = &state.key_store
                    else {
                        unreachable!("normalized Bytes mode");
                    };
                    let cur_key = stored_key(cur_keys, cur_ends, group);
                    table.entry(
                        table_hash(hash),
                        |slot: &GroupSlot| {
                            if !slot.matches(hash) {
                                return false;
                            }
                            let owner = owners[slot.index()];
                            let GroupKeyStore::Bytes {
                                keys: first_keys,
                                key_ends: first_ends,
                            } = &states[owner.task as usize].key_store
                            else {
                                unreachable!("normalized Bytes mode");
                            };
                            stored_key(first_keys, first_ends, owner.group as usize) == cur_key
                        },
                        slot_hash,
                    )
                }
            };
            match entry {
                Entry::Occupied(entry) => {
                    let owner = &mut owners[entry.get().index()];
                    if owner.merged == UNMERGED {
                        if merged.is_empty() && stride > 0 {
                            merged.reserve((candidates / 2).max(64) * stride);
                        }
                        let first = states[owner.task as usize].accumulators_of(owner.group as usize);
                        if charge_enabled {
                            reservation.add(estimate_group(0, first, None))?;
                        }
                        owner.merged = merged_groups;
                        merged_groups += 1;
                        merged.extend_from_slice(first);
                    }
                    let copy = owner.merged as usize;
                    let earlier = &mut merged[copy * stride..(copy + 1) * stride];
                    for (left, right) in earlier.iter_mut().zip(state.accumulators_of(group)) {
                        let before = if charge_enabled { estimate_accumulator(left) } else { 0 };
                        merge_accumulator_ref(left, right)?;
                        if charge_enabled {
                            update_charge(&mut reservation, left, before)?;
                        }
                    }
                }
                Entry::Vacant(entry) => {
                    check_group_count(owners.len())?;
                    entry.insert(GroupSlot::new(hash, owners.len()));
                    owners.push(Owner {
                        task: task as u32,
                        group: group as u32,
                        merged: UNMERGED,
                    });
                }
            }
        }
        task_ends.push(owners.len());
    }
    Ok(PartitionMerge {
        owners,
        task_ends,
        merged,
        _reservation: reservation,
    })
}

/// Run `run(index, job)` for every job on up to `threads` scoped threads, taking jobs in
/// order. The results in job order; or, if a job fails, the error of the first job that
/// failed, after the jobs already running have finished.
pub(crate) fn run_parallel<J: Send, T: Send>(
    threads: usize,
    jobs: Vec<J>,
    run: impl Fn(usize, J) -> StreamResult<T> + Sync,
) -> StreamResult<Vec<T>> {
    let count = jobs.len();
    let queue = std::sync::Mutex::new(jobs.into_iter().enumerate());
    let failed = std::sync::atomic::AtomicBool::new(false);
    let finished: Vec<_> = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..threads.clamp(1, count.max(1)))
            .map(|_| {
                scope.spawn(|| {
                    let mut done = Vec::new();
                    while !failed.load(std::sync::atomic::Ordering::Relaxed) {
                        let Some((index, job)) = queue.lock().unwrap().next() else {
                            break;
                        };
                        let result = run(index, job);
                        if result.is_err() {
                            failed.store(true, std::sync::atomic::Ordering::Relaxed);
                        }
                        done.push((index, result));
                    }
                    done
                })
            })
            .collect();
        workers.into_iter().map(|worker| worker.join()).collect()
    });
    let mut results: Vec<Option<StreamResult<T>>> = (0..count).map(|_| None).collect();
    for done in finished {
        let done = done.map_err(|_| StreamError::General("parallel GROUP BY merge panicked".into()))?;
        for (index, result) in done {
            results[index] = Some(result);
        }
    }
    // Jobs are taken in order, so every job before a failed one has a result.
    results
        .into_iter()
        .map(|result| result.unwrap_or_else(|| Err(StreamError::General("parallel GROUP BY merge stopped".into()))))
        .collect()
}

/// Borrowed-right merge avoiding `AccumulatorState::clone()` for `Copy` / borrowed accumulators
/// (`Count`, `CountStar`, `Sum`, `Avg`, `ApproxCountDistinct`) inside `merge_partition`.
#[inline]
fn merge_accumulator_ref(left: &mut AccumulatorState, right: &AccumulatorState) -> StreamResult<()> {
    use crate::execution::types::AggregateError;
    match (left, right) {
        (AccumulatorState::Count(a), AccumulatorState::Count(b))
        | (AccumulatorState::CountStar(a), AccumulatorState::CountStar(b)) => {
            *a = a.checked_add(*b).ok_or(AggregateError::CardinalityOverflow)?;
            Ok(())
        }
        (AccumulatorState::Sum(a), AccumulatorState::Sum(b)) => {
            a.merge_ref(b)?;
            Ok(())
        }
        (
            AccumulatorState::Avg { sum, count },
            AccumulatorState::Avg {
                sum: other_sum,
                count: other_count,
            },
        ) => {
            sum.merge_ref(other_sum)?;
            *count = count
                .checked_add(*other_count)
                .ok_or(AggregateError::CardinalityOverflow)?;
            Ok(())
        }
        (AccumulatorState::ApproxCountDistinct(a), AccumulatorState::ApproxCountDistinct(b)) => {
            a.merge(b);
            Ok(())
        }
        (left, right) => merge_accumulator(left, right.clone()),
    }
}

pub(super) fn merge_accumulator(left: &mut AccumulatorState, right: AccumulatorState) -> StreamResult<()> {
    use crate::execution::types::AggregateError;
    match (left, right) {
        (AccumulatorState::Count(a), AccumulatorState::Count(b))
        | (AccumulatorState::CountStar(a), AccumulatorState::CountStar(b)) => {
            *a = a.checked_add(b).ok_or(AggregateError::CardinalityOverflow)?;
        }
        (AccumulatorState::Sum(a), AccumulatorState::Sum(b)) => {
            a.merge(b)?;
        }
        (
            AccumulatorState::Avg { sum, count },
            AccumulatorState::Avg {
                sum: other_sum,
                count: other_count,
            },
        ) => {
            sum.merge(other_sum)?;
            *count = count
                .checked_add(other_count)
                .ok_or(AggregateError::CardinalityOverflow)?;
        }
        (AccumulatorState::Min(a), AccumulatorState::Min(b)) => a.merge_from(b, false),
        (AccumulatorState::Max(a), AccumulatorState::Max(b)) => a.merge_from(b, true),
        (AccumulatorState::First(a), AccumulatorState::First(b)) => {
            if a.is_none() {
                *a = b;
            }
        }
        (AccumulatorState::Last(a), AccumulatorState::Last(b)) => {
            if b.is_some() {
                *a = b;
            }
        }
        (AccumulatorState::CountDistinct(a), AccumulatorState::CountDistinct(b)) => {
            a.merge_from(*b);
        }
        (AccumulatorState::SumDistinct(a), AccumulatorState::SumDistinct(b))
        | (AccumulatorState::AvgDistinct(a), AccumulatorState::AvgDistinct(b)) => {
            a.merge_from(*b);
        }
        (AccumulatorState::GroupAs(a), AccumulatorState::GroupAs(b)) => {
            a.extend_from(*b);
        }
        (AccumulatorState::PercentileDisc(a), AccumulatorState::PercentileDisc(b)) => {
            a.extend_from(*b);
        }
        (AccumulatorState::ApproxCountDistinct(a), AccumulatorState::ApproxCountDistinct(b)) => {
            a.merge(&b);
        }
        (AccumulatorState::ApproxPercentile(a), AccumulatorState::ApproxPercentile(b)) => {
            a.merge_from(*b)?;
        }
        _ => unreachable!("parallel and spill planning only permit mergeable aggregates"),
    }
    Ok(())
}
