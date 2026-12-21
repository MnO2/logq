//! Fused parallel `COUNT(DISTINCT x)` counting directly over merged `(keys, x)` partitions
//! (`rewrite_count_distinct` + `finish_distinct_counts`).

use super::column_builder::TypedColumnBuilder;
use super::key_store::{GroupKeyStore, key_hasher, stored_key};
use super::merge::{PartitionIndex, merge_partition, normalize_partition_key_mode, partition_of, run_parallel};
use super::state::PartialAggregateState;
use crate::execution::batch::{ColumnBatch, TypedColumn};
use crate::execution::group_key::skip_any_encoded_value;
use crate::execution::memory::{MemoryReservation, MemoryTracker, estimate_batch};
use crate::execution::types::{StreamError, StreamResult};
use crate::simd::bitmap::Bitmap;
use crate::simd::padded_vec::PaddedVec;
use crate::simd::selection::SelectionVector;
use hashbrown::hash_table::Entry;
use std::hash::BuildHasher;

/// `COUNT(x)` per outer group over the distinct `(keys, x)` groups of a grouping on
/// `keys ++ [x]` with no aggregate (`rewrite_count_distinct`): the count of one outer key so
/// far, and the first `(keys, x)` group with that key.
struct PrefixCount<'a> {
    /// The encoded outer key: the leading key columns of the `(keys, x)` groups.
    prefix: &'a [u8],
    hash: u64,
    /// The `(keys, x)` groups whose `x` is present (neither NULL nor MISSING).
    count: u64,
    /// The `(task, group)` of the earliest `(keys, x)` group with this outer key.
    first: (u32, u32),
}

/// Outer keys and their counts, in the order they were first added.
#[derive(Default)]
struct PrefixCounts<'a> {
    table: hashbrown::HashTable<usize>,
    entries: Vec<PrefixCount<'a>>,
}

impl<'a> PrefixCounts<'a> {
    fn add(&mut self, count: PrefixCount<'a>) {
        let entries = &mut self.entries;
        match self.table.entry(
            count.hash,
            |&index| entries[index].hash == count.hash && entries[index].prefix == count.prefix,
            |&index| entries[index].hash,
        ) {
            Entry::Occupied(entry) => {
                let held = &mut entries[*entry.get()];
                held.count += count.count;
                held.first = held.first.min(count.first);
            }
            Entry::Vacant(entry) => {
                entry.insert(entries.len());
                entries.push(count);
            }
        }
    }

    fn bytes(&self) -> usize {
        self.entries.capacity() * size_of::<PrefixCount<'_>>() + self.table.capacity() * (size_of::<usize>() + 1)
    }
}

/// The encoded leading `outer_keys` columns of a `(keys, x)` key, and whether its last column
/// `x` is present.
fn split_outer_key(key: &[u8], outer_keys: usize) -> Option<(&[u8], bool)> {
    let mut rest = key;
    for _ in 0..outer_keys {
        skip_any_encoded_value(&mut rest)?;
    }
    let present = *rest.first()? != 4;
    Some((&key[..key.len() - rest.len()], present))
}

/// Count the `(keys, x)` groups at `owners` — each a distinct pair, given as `(task, group)` in
/// `states` — by outer key, into `shards` tables split by the outer key's hash.
fn count_outer_keys<'a>(
    states: &'a [PartialAggregateState],
    owners: impl Iterator<Item = (u32, u32)>,
    outer_keys: usize,
    shards: usize,
    tracker: &MemoryTracker,
) -> StreamResult<(Vec<PrefixCounts<'a>>, MemoryReservation)> {
    let mut tables: Vec<PrefixCounts<'a>> = (0..shards).map(|_| PrefixCounts::default()).collect();
    let mut reservation = MemoryReservation::new(tracker.clone());
    let mut charged = 0usize;
    let empty_hash = key_hasher().hash_one(&[] as &[u8]);
    for (task, group) in owners {
        let state = &states[task as usize];
        let (prefix, present, hash): (&'a [u8], bool, u64) = match &state.key_store {
            GroupKeyStore::Int64(_) | GroupKeyStore::Utf8 { .. } => {
                debug_assert_eq!(outer_keys, 0);
                (&[], true, empty_hash)
            }
            GroupKeyStore::Bytes { keys, key_ends } => {
                let key = stored_key(keys, key_ends, group as usize);
                let (prefix, present) = split_outer_key(key, outer_keys)
                    .ok_or_else(|| StreamError::General("GROUP BY key could not be decoded".into()))?;
                let hash = if prefix.is_empty() {
                    empty_hash
                } else {
                    key_hasher().hash_one(prefix)
                };
                (prefix, present, hash)
            }
            GroupKeyStore::Empty => unreachable!("owner references existing group"),
        };
        let table = &mut tables[partition_of(hash, shards)];
        table.add(PrefixCount {
            prefix,
            hash,
            count: u64::from(present),
            first: (task, group),
        });
        if reservation.is_enabled() && table.entries.len() == table.entries.capacity() {
            let bytes: usize = tables.iter().map(PrefixCounts::bytes).sum();
            reservation.add(bytes.saturating_sub(charged))?;
            charged = charged.max(bytes);
        }
    }
    Ok((tables, reservation))
}

impl PartialAggregateState {
    /// Finish a grouping on `keys ++ [x]` with no aggregate as the grouping on `keys` with
    /// `COUNT(x)` over its rows (`rewrite_count_distinct`, `countDistinct_eq_count_of_dedup`),
    /// without building those rows. The chunk states are merged as `finish_merged` merges them
    /// — partitioned and parallel from `min_groups` groups on several threads — which leaves
    /// one owner per distinct `(keys, x)`, the first in task and group order. Each partition
    /// counts its owners by outer key; the partitions' counts are added up per outer key, in
    /// parallel shards of the outer keys; and an outer group is emitted where its first owner
    /// stands, which in task and group order is the order of first occurrence, with that
    /// owner's key values (the first row's). `names` are the outer keys' and the counts' output
    /// names. With no outer key, there is one row even over no input.
    pub(crate) fn finish_distinct_counts(
        states: Vec<Self>,
        threads: usize,
        min_groups: usize,
        outer_keys: usize,
        names: &[String],
        memory: &MemoryTracker,
    ) -> StreamResult<Vec<(ColumnBatch, MemoryReservation)>> {
        let groups: usize = states.iter().map(Self::len).sum();
        let partitioned = threads > 1 && states.len() > 1 && groups >= min_groups;
        let mut states = if partitioned {
            states
        } else {
            let mut states = states.into_iter();
            match states.next() {
                Some(mut merged) => {
                    for state in states {
                        merged.merge(state)?;
                    }
                    vec![merged]
                }
                None => Vec::new(),
            }
        };
        let shards = if partitioned { threads } else { 1 };
        let (counted, _count_charges): (Vec<Vec<PrefixCounts<'_>>>, Vec<MemoryReservation>) = if partitioned {
            let mode = normalize_partition_key_mode(&mut states);
            let partitions = threads.saturating_mul(4);
            let mut index_charge = MemoryReservation::new(memory.clone());
            if index_charge.is_enabled() {
                index_charge.add((groups + states.len() * (partitions + 1)) * size_of::<u32>())?;
            }
            let indexes = run_parallel(threads, (0..states.len()).collect(), |_, task| {
                Ok(PartitionIndex::new(&states[task].hashes, partitions))
            })?;
            let merges = run_parallel(threads, (0..partitions).collect(), |_, partition| {
                merge_partition(&states, &indexes, partition, mode, memory)
            })?;
            drop(indexes);
            drop(index_charge);
            run_parallel(threads, merges, |_, merge| {
                let owners = merge.owners.iter().map(|owner| (owner.task, owner.group));
                count_outer_keys(&states, owners, outer_keys, shards, memory)
            })?
            .into_iter()
            .unzip()
        } else {
            let owners = (0..states.first().map_or(0, Self::len) as u32).map(|group| (0, group));
            let (tables, charge) = count_outer_keys(&states, owners, outer_keys, shards, memory)?;
            (vec![tables], vec![charge])
        };
        // Shard `s` adds up table `s` of every partition.
        let mut by_shard: Vec<Vec<PrefixCounts<'_>>> = (0..shards).map(|_| Vec::new()).collect();
        for tables in counted {
            for (shard, table) in tables.into_iter().enumerate() {
                by_shard[shard].push(table);
            }
        }
        let totals = run_parallel(threads, by_shard, |_, tables| {
            let mut tables = tables.into_iter();
            let mut total = tables.next().unwrap_or_default();
            for table in tables {
                for count in table.entries {
                    total.add(count);
                }
            }
            Ok(total
                .entries
                .into_iter()
                .map(|count| (count.first, count.count))
                .collect::<Vec<_>>())
        })?;
        let mut by_task: Vec<Vec<(u32, u64)>> = vec![Vec::new(); states.len().max(1)];
        for ((task, group), count) in totals.into_iter().flatten() {
            by_task[task as usize].push((group, count));
        }
        if outer_keys == 0 && by_task.iter().all(Vec::is_empty) {
            // An ungrouped count over no rows is one row of 0.
            let batch = ColumnBatch {
                columns: names
                    .iter()
                    .map(|_| TypedColumn::Int64 {
                        data: PaddedVec::from_vec(vec![0i64]),
                        null: Bitmap::all_set(1),
                        missing: Bitmap::all_set(1),
                    })
                    .collect(),
                names: names.to_vec(),
                selection: SelectionVector::All,
                len: 1,
            };
            let mut reservation = MemoryReservation::new(memory.clone());
            if reservation.is_enabled() {
                reservation.add(estimate_batch(&batch))?;
            }
            return Ok(vec![(batch, reservation)]);
        }
        let batches = run_parallel(threads, by_task, |task, mut groups| {
            if groups.is_empty() {
                return Ok(None);
            }
            groups.sort_unstable_by_key(|&(group, _)| group);
            let state = &states[task];
            let mut builders: Vec<TypedColumnBuilder> = names
                .iter()
                .map(|_| TypedColumnBuilder::with_capacity(groups.len()))
                .collect();
            let (key_builders, count_builders) = builders.split_at_mut(outer_keys);
            for &(group, count) in &groups {
                let group = group as usize;
                if outer_keys > 0 {
                    let exact = state
                        .exact_keys
                        .binary_search_by_key(&group, |(index, _)| *index)
                        .ok()
                        .map(|index| &state.exact_keys[index].1);
                    match exact {
                        Some(values) => {
                            for (builder, value) in key_builders.iter_mut().zip(values.iter()) {
                                builder.push_value(value.clone());
                            }
                        }
                        None => {
                            let GroupKeyStore::Bytes { keys, key_ends } = &state.key_store else {
                                unreachable!("outer_keys > 0 implies >= 2 key columns (Bytes store)");
                            };
                            let mut key = stored_key(keys, key_ends, group);
                            for builder in key_builders.iter_mut() {
                                builder
                                    .push_encoded_key_value(&mut key)
                                    .ok_or_else(|| StreamError::General("GROUP BY key could not be decoded".into()))?;
                            }
                        }
                    }
                }
                let count =
                    i64::try_from(count).map_err(|_| crate::execution::types::AggregateError::CardinalityOverflow)?;
                for builder in count_builders.iter_mut() {
                    builder.push_int(count);
                }
            }
            let batch = ColumnBatch {
                columns: builders.into_iter().map(TypedColumnBuilder::finish).collect(),
                names: names.to_vec(),
                selection: SelectionVector::All,
                len: groups.len(),
            };
            let mut reservation = MemoryReservation::new(memory.clone());
            if reservation.is_enabled() {
                reservation.add(estimate_batch(&batch))?;
            }
            Ok(Some((batch, reservation)))
        })?;
        Ok(batches.into_iter().flatten().collect())
    }
}
