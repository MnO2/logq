//! Flat hash table and core worker-local `PartialAggregateState` operations.

use super::column_builder::TypedColumnBuilder;
#[cfg(test)]
use super::key_store::KEY_HASHES;
use super::key_store::{
    GroupKeyStore, GroupSlot, check_group_count, i64_hash_seed, key_hasher, push_key_typed, slot_hash, stored_key,
    table_hash,
};
use super::merge::merge_accumulator;
use super::{estimate_accumulator, estimate_group, update_charge};
use crate::common::types::Value;
use crate::execution::batch::{ColumnBatch, TypedColumn};
use crate::execution::memory::{MemoryReservation, MemoryTracker, estimate_batch};
use crate::execution::types::{
    AccumulatorKind, AccumulatorState, AggregateDef, ExtractionStrategy, NamedAggregate, StreamResult,
};
use crate::simd::bitmap::Bitmap;
use crate::simd::padded_vec::PaddedVec;
use crate::simd::selection::SelectionVector;
use hashbrown::hash_table::Entry;
use std::hash::BuildHasher;

/// Worker output owns its memory charge until merging or final output transfers
/// the retained state. Integer-only SUM uses exact i128 state; mixed/float SUM
/// and AVG accumulate in f64.
///
/// Groups are stored flat, in order of first occurrence. Group `g` has the stored hash
/// `hashes[g]`, its key in `key_store`, and the accumulators `accumulators[g * stride..][..stride]`.
/// Only when the canonical encoding does not reproduce the first row's key values (`key_is_exact`),
/// as for integral floats (`1.0`, `-0.0`, `0.0`), non-canonical NaNs, or a date-time offset, are
/// those values kept as well, in `exact_keys`.
pub(crate) struct PartialAggregateState {
    pub(super) hasher: hashbrown::DefaultHashBuilder,
    pub(super) table: hashbrown::HashTable<GroupSlot>,
    pub(super) hashes: Vec<u64>,
    pub(super) key_store: GroupKeyStore,
    pub(super) accumulators: Vec<AccumulatorState>,
    pub(super) stride: usize,
    pub(super) key_columns: usize,
    /// The first row's key values of each group that needs them, by ascending group index.
    pub(super) exact_keys: Vec<(usize, Box<[Value]>)>,
    pub(super) names: Vec<String>,
    pub(super) reservation: MemoryReservation,
}

impl PartialAggregateState {
    pub(crate) fn count_star(count: i128, output_name: String, memory: MemoryTracker) -> StreamResult<Self> {
        let count = u64::try_from(count).map_err(|_| crate::execution::types::AggregateError::CardinalityOverflow)?;
        let defs = [AggregateDef {
            kind: AccumulatorKind::CountStar,
            extraction: ExtractionStrategy::None,
            name: Some(output_name.clone()),
        }];
        let mut state = Self::new(vec![output_name], &defs, true, memory)?;
        state.accumulators[0] = AccumulatorState::CountStar(count);
        Ok(state)
    }

    pub(super) fn new(
        names: Vec<String>,
        defs: &[AggregateDef],
        ungrouped: bool,
        memory: MemoryTracker,
    ) -> StreamResult<Self> {
        let key_columns = names.len().saturating_sub(defs.len());
        let mut state = Self {
            hasher: key_hasher().clone(),
            table: hashbrown::HashTable::new(),
            hashes: Vec::new(),
            key_store: GroupKeyStore::initial(key_columns, ungrouped),
            accumulators: Vec::new(),
            stride: defs.len(),
            key_columns,
            exact_keys: Vec::new(),
            names,
            reservation: MemoryReservation::new(memory),
        };
        if state.reservation.is_enabled() {
            state.reservation.add(
                size_of::<Self>()
                    + state
                        .names
                        .iter()
                        .map(|s| size_of::<String>() + s.capacity())
                        .sum::<usize>(),
            )?;
        }
        if ungrouped {
            let hash = state.hash_key(&[]);
            state.find_or_insert(hash, &[], defs, || None)?;
        }
        Ok(state)
    }

    /// Hash a single canonical `Int64` group key (identical to hashing `[0, v.to_le_bytes()]`).
    #[inline]
    pub(super) fn hash_i64_key(v: i64) -> u64 {
        #[cfg(test)]
        KEY_HASHES.with(|count| count.set(count.get() + 1));
        let mut x = (v as u64) ^ i64_hash_seed();
        x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        x ^ (x >> 31)
    }

    /// Hash a single canonical valid UTF-8 group key (identical to hashing `[3, len, bytes]`).
    #[inline]
    pub(super) fn hash_utf8_key(&self, bytes: &[u8]) -> u64 {
        #[cfg(test)]
        KEY_HASHES.with(|count| count.set(count.get() + 1));
        self.hasher.hash_one(bytes)
    }

    /// Hash an encoded key (with the process's key hasher, agreeing with [`Self::hash_i64_key`]
    /// and [`Self::hash_utf8_key`] for single-column `Int64` and `Utf8` keys).
    #[inline]
    pub(super) fn hash_key(&self, bytes: &[u8]) -> u64 {
        if bytes.len() == 9 && bytes[0] == 0 {
            return Self::hash_i64_key(i64::from_le_bytes(bytes[1..9].try_into().unwrap()));
        }
        if bytes.len() >= 9 && bytes[0] == 3 {
            let slen = u64::from_le_bytes(bytes[1..9].try_into().unwrap()) as usize;
            if slen == bytes.len() - 9 {
                return self.hash_utf8_key(&bytes[9..]);
            }
        }
        #[cfg(test)]
        KEY_HASHES.with(|count| count.set(count.get() + 1));
        self.hasher.hash_one(bytes)
    }

    /// The number of groups.
    pub(crate) fn len(&self) -> usize {
        self.hashes.len()
    }

    /// Each group's key hash, in group order.
    pub(crate) fn group_hashes(&self) -> &[u64] {
        &self.hashes
    }

    pub(crate) fn reservation_bytes(&self) -> usize {
        self.reservation.bytes()
    }

    /// Total number of deduplicated keys held across all `CountDistinct` and `SumDistinct`
    /// accumulators in this state.
    pub(crate) fn distinct_elem_count(&self) -> usize {
        self.accumulators
            .iter()
            .map(|acc| match acc {
                AccumulatorState::CountDistinct(set) => set.len(),
                AccumulatorState::SumDistinct(num) => num.len(),
                _ => 0,
            })
            .sum()
    }

    /// Visit one 64-bit hash per deduplicated key held across all `CountDistinct` / `SumDistinct`
    /// accumulators in this state (used by `HighCardinalityTail` sampling on stream sources).
    pub(crate) fn for_each_distinct_hash(&self, mut f: impl FnMut(u64)) {
        for acc in &self.accumulators {
            match acc {
                AccumulatorState::CountDistinct(set) => set.for_each_hash(&mut f),
                AccumulatorState::SumDistinct(num) => num.for_each_hash(&mut f),
                _ => {}
            }
        }
    }

    pub(super) fn base_bytes(&self) -> usize {
        size_of::<Self>()
            + self
                .names
                .iter()
                .map(|s| size_of::<String>() + s.capacity())
                .sum::<usize>()
    }

    pub(super) fn contains_key(&self, hash: u64, bytes: &[u8]) -> bool {
        match &self.key_store {
            GroupKeyStore::Empty => false,
            GroupKeyStore::Int64(vals) => {
                if bytes.len() != 9 || bytes[0] != 0 {
                    return false;
                }
                let k = i64::from_le_bytes(bytes[1..9].try_into().unwrap());
                self.table
                    .find(table_hash(hash), |slot| slot.matches(hash) && vals[slot.index()] == k)
                    .is_some()
            }
            GroupKeyStore::Utf8 { data, ends } => {
                if bytes.len() < 9 || bytes[0] != 3 {
                    return false;
                }
                let slen = u64::from_le_bytes(bytes[1..9].try_into().unwrap()) as usize;
                if slen != bytes.len() - 9 {
                    return false;
                }
                let needle = &bytes[9..];
                self.table
                    .find(table_hash(hash), |slot| {
                        slot.matches(hash) && stored_key(data, ends, slot.index()) == needle
                    })
                    .is_some()
            }
            GroupKeyStore::Bytes { keys, key_ends } => self
                .table
                .find(table_hash(hash), |slot| {
                    slot.matches(hash) && stored_key(keys, key_ends, slot.index()) == bytes
                })
                .is_some(),
        }
    }

    /// Clear all accumulated groups and release their memory reservation while preserving schema.
    pub(crate) fn clear_groups(&mut self) -> StreamResult<()> {
        self.table = hashbrown::HashTable::new();
        self.hashes = Vec::new();
        self.key_store = GroupKeyStore::initial(self.key_columns, false);
        self.accumulators = Vec::new();
        self.exact_keys = Vec::new();
        if self.reservation.is_enabled() {
            let base = self.base_bytes();
            self.reservation.resize(base)?;
        }
        Ok(())
    }

    /// Whether a SUM of this state has added a float. Such a sum is the result of float
    /// additions in the order its rows arrived, so merging it with another state's adds in a
    /// different association than one pass over all the rows; a SUM of integers only is exact
    /// (`i128`) and merges to the same total in any partition (`Acc.foldAcc_sum_intOnly_append`).
    pub(crate) fn has_float_sum(&self) -> bool {
        self.accumulators.iter().any(|accumulator| {
            matches!(
                accumulator,
                AccumulatorState::Sum(crate::execution::types::SumState::Float(_))
            )
        })
    }

    /// Whether worker-local states of these aggregates merge to exactly the result of one pass
    /// in input order, provided no SUM adds a float ([`Self::has_float_sum`]): every mergeable
    /// aggregate but AVG, which always accumulates in `f64`.
    pub(crate) fn merges_exactly_without_float_sums(aggregates: &[NamedAggregate]) -> bool {
        aggregates
            .iter()
            .all(|aggregate| !matches!(AggregateDef::from_named_aggregate(aggregate).kind, AccumulatorKind::Avg))
    }

    /// Fast single-key `Int64` probe/insert. Caller must verify `self.key_store.is_int64_or_empty()`.
    #[inline]
    pub(super) fn find_or_insert_i64(&mut self, value: i64, defs: &[AggregateDef]) -> StreamResult<usize> {
        if matches!(self.key_store, GroupKeyStore::Empty) {
            self.key_store = GroupKeyStore::Int64(Vec::new());
        }
        let hash = Self::hash_i64_key(value);
        let GroupKeyStore::Int64(ref mut vals) = self.key_store else {
            unreachable!("caller verified Int64 key store");
        };
        match self.table.entry(
            table_hash(hash),
            |slot| slot.matches(hash) && vals[slot.index()] == value,
            slot_hash,
        ) {
            Entry::Occupied(entry) => Ok(entry.get().index()),
            Entry::Vacant(entry) => {
                let index = self.hashes.len();
                check_group_count(index)?;
                let first = self.accumulators.len();
                self.accumulators
                    .extend(defs.iter().map(|def| AccumulatorState::new(&def.kind)));
                if self.reservation.is_enabled() {
                    // Charge the canonical 9-byte size so a later promotion to `Bytes` stays within budget.
                    let charge = estimate_group(9, &self.accumulators[first..], None);
                    if let Err(error) = self.reservation.add_buffered(charge) {
                        self.accumulators.truncate(first);
                        return Err(error);
                    }
                }
                entry.insert(GroupSlot::new(hash, index));
                self.hashes.push(hash);
                vals.push(value);
                Ok(index)
            }
        }
    }

    /// Fast single-key valid UTF-8 probe/insert. Caller must verify `self.key_store.is_utf8_or_empty()`.
    #[inline]
    pub(super) fn find_or_insert_utf8(&mut self, bytes: &[u8], defs: &[AggregateDef]) -> StreamResult<usize> {
        if matches!(self.key_store, GroupKeyStore::Empty) {
            self.key_store = GroupKeyStore::Utf8 {
                data: Vec::new(),
                ends: Vec::new(),
            };
        }
        let hash = self.hash_utf8_key(bytes);
        let GroupKeyStore::Utf8 {
            ref mut data,
            ref mut ends,
        } = self.key_store
        else {
            unreachable!("caller verified Utf8 key store");
        };
        match self.table.entry(
            table_hash(hash),
            |slot| slot.matches(hash) && stored_key(data, ends, slot.index()) == bytes,
            slot_hash,
        ) {
            Entry::Occupied(entry) => Ok(entry.get().index()),
            Entry::Vacant(entry) => {
                let index = self.hashes.len();
                check_group_count(index)?;
                let first = self.accumulators.len();
                self.accumulators
                    .extend(defs.iter().map(|def| AccumulatorState::new(&def.kind)));
                if self.reservation.is_enabled() {
                    // Charge canonical 9 + len bytes so a later promotion to `Bytes` stays within budget.
                    let charge = estimate_group(9 + bytes.len(), &self.accumulators[first..], None);
                    if let Err(error) = self.reservation.add_buffered(charge) {
                        self.accumulators.truncate(first);
                        return Err(error);
                    }
                }
                entry.insert(GroupSlot::new(hash, index));
                self.hashes.push(hash);
                data.extend_from_slice(bytes);
                ends.push(data.len());
                Ok(index)
            }
        }
    }

    /// The index of the group with this encoded key, found with one probe. For a new group,
    /// `exact` gives the first row's key values if the encoding does not reproduce them. A new
    /// group is added only once its memory charge succeeds.
    pub(super) fn find_or_insert(
        &mut self,
        hash: u64,
        bytes: &[u8],
        defs: &[AggregateDef],
        exact: impl FnOnce() -> Option<Box<[Value]>>,
    ) -> StreamResult<usize> {
        let (keys, key_ends) = self.key_store.ensure_bytes();
        let entry = self.table.entry(
            table_hash(hash),
            |slot| slot.matches(hash) && stored_key(keys, key_ends, slot.index()) == bytes,
            slot_hash,
        );
        match entry {
            Entry::Occupied(entry) => Ok(entry.get().index()),
            Entry::Vacant(entry) => {
                let index = self.hashes.len();
                check_group_count(index)?;
                let exact = exact();
                let first = self.accumulators.len();
                self.accumulators
                    .extend(defs.iter().map(|def| AccumulatorState::new(&def.kind)));
                if self.reservation.is_enabled() {
                    let charge = estimate_group(bytes.len(), &self.accumulators[first..], exact.as_deref());
                    if let Err(error) = self.reservation.add_buffered(charge) {
                        self.accumulators.truncate(first);
                        return Err(error);
                    }
                }
                entry.insert(GroupSlot::new(hash, index));
                self.hashes.push(hash);
                keys.extend_from_slice(bytes);
                key_ends.push(keys.len());
                if let Some(values) = exact {
                    self.exact_keys.push((index, values));
                }
                Ok(index)
            }
        }
    }

    pub(crate) fn merge(&mut self, mut later: Self) -> StreamResult<()> {
        // Move ownership; no finalized values or cloned group payloads cross the
        // queue. Release the donor charge before charging transferred storage.
        later.reservation.resize(0)?;
        if later.len() == 0 {
            return Ok(());
        }
        let stride = self.stride;
        if self.len() == 0 {
            let res = std::mem::take(&mut self.reservation);
            *self = later;
            self.reservation = res;
            if self.reservation.is_enabled() {
                let total = self.base_bytes().saturating_add(self.estimate_all_groups_bytes());
                self.reservation.resize(total)?;
            }
            return Ok(());
        }
        // Homogeneous Int64 fast merge.
        if matches!(&self.key_store, GroupKeyStore::Int64(_)) && matches!(&later.key_store, GroupKeyStore::Int64(_)) {
            let GroupKeyStore::Int64(ref mut left_vals) = self.key_store else {
                unreachable!()
            };
            let GroupKeyStore::Int64(right_vals) = later.key_store else {
                unreachable!()
            };
            self.table.reserve(later.hashes.len(), slot_hash);
            self.hashes.reserve(later.hashes.len());
            left_vals.reserve(right_vals.len());
            self.accumulators.reserve(later.accumulators.len());
            let mut later_accumulators = later.accumulators.into_iter();
            let charge_enabled = self.reservation.is_enabled();
            for (&hash, k) in later.hashes.iter().zip(right_vals) {
                match self.table.entry(
                    table_hash(hash),
                    |slot| slot.matches(hash) && left_vals[slot.index()] == k,
                    slot_hash,
                ) {
                    Entry::Occupied(entry) => {
                        let index = entry.get().index();
                        let earlier = &mut self.accumulators[index * stride..(index + 1) * stride];
                        for (left, right) in earlier.iter_mut().zip(later_accumulators.by_ref().take(stride)) {
                            let before = if charge_enabled { estimate_accumulator(left) } else { 0 };
                            merge_accumulator(left, right)?;
                            if charge_enabled {
                                update_charge(&mut self.reservation, left, before)?;
                            }
                        }
                    }
                    Entry::Vacant(entry) => {
                        let index = self.hashes.len();
                        check_group_count(index)?;
                        let first = self.accumulators.len();
                        self.accumulators.extend(later_accumulators.by_ref().take(stride));
                        if charge_enabled {
                            let charge = estimate_group(9, &self.accumulators[first..], None);
                            if let Err(error) = self.reservation.add(charge) {
                                self.accumulators.truncate(first);
                                return Err(error);
                            }
                        }
                        entry.insert(GroupSlot::new(hash, index));
                        self.hashes.push(hash);
                        left_vals.push(k);
                    }
                }
            }
            return Ok(());
        }
        // Homogeneous Utf8 fast merge.
        if matches!(&self.key_store, GroupKeyStore::Utf8 { .. })
            && matches!(&later.key_store, GroupKeyStore::Utf8 { .. })
        {
            let GroupKeyStore::Utf8 {
                data: ref mut left_data,
                ends: ref mut left_ends,
            } = self.key_store
            else {
                unreachable!()
            };
            let GroupKeyStore::Utf8 {
                data: right_data,
                ends: right_ends,
            } = later.key_store
            else {
                unreachable!()
            };
            self.table.reserve(later.hashes.len(), slot_hash);
            self.hashes.reserve(later.hashes.len());
            left_ends.reserve(right_ends.len());
            left_data.reserve(right_data.len());
            self.accumulators.reserve(later.accumulators.len());
            let mut later_accumulators = later.accumulators.into_iter();
            let charge_enabled = self.reservation.is_enabled();
            let mut start = 0usize;
            for (&hash, &end) in later.hashes.iter().zip(&right_ends) {
                let slice = &right_data[start..end];
                start = end;
                match self.table.entry(
                    table_hash(hash),
                    |slot| slot.matches(hash) && stored_key(left_data, left_ends, slot.index()) == slice,
                    slot_hash,
                ) {
                    Entry::Occupied(entry) => {
                        let index = entry.get().index();
                        let earlier = &mut self.accumulators[index * stride..(index + 1) * stride];
                        for (left, right) in earlier.iter_mut().zip(later_accumulators.by_ref().take(stride)) {
                            let before = if charge_enabled { estimate_accumulator(left) } else { 0 };
                            merge_accumulator(left, right)?;
                            if charge_enabled {
                                update_charge(&mut self.reservation, left, before)?;
                            }
                        }
                    }
                    Entry::Vacant(entry) => {
                        let index = self.hashes.len();
                        check_group_count(index)?;
                        let first = self.accumulators.len();
                        self.accumulators.extend(later_accumulators.by_ref().take(stride));
                        if charge_enabled {
                            let charge = estimate_group(9 + slice.len(), &self.accumulators[first..], None);
                            if let Err(error) = self.reservation.add(charge) {
                                self.accumulators.truncate(first);
                                return Err(error);
                            }
                        }
                        entry.insert(GroupSlot::new(hash, index));
                        self.hashes.push(hash);
                        left_data.extend_from_slice(slice);
                        left_ends.push(left_data.len());
                    }
                }
            }
            return Ok(());
        }

        // General Bytes merge.
        let (left_keys, left_key_ends) = self.key_store.ensure_bytes();
        later.key_store.ensure_bytes();
        let GroupKeyStore::Bytes {
            keys: right_keys,
            key_ends: right_key_ends,
        } = later.key_store
        else {
            unreachable!()
        };
        self.table.reserve(later.hashes.len(), slot_hash);
        self.hashes.reserve(later.hashes.len());
        left_key_ends.reserve(right_key_ends.len());
        left_keys.reserve(right_keys.len());
        self.accumulators.reserve(later.accumulators.len());
        let mut later_exact = later.exact_keys.into_iter().peekable();
        let mut later_accumulators = later.accumulators.into_iter();
        let mut start = 0;
        for (group, (&hash, &end)) in later.hashes.iter().zip(&right_key_ends).enumerate() {
            let bytes = &right_keys[start..end];
            start = end;
            let exact = later_exact
                .next_if(|(index, _)| *index == group)
                .map(|(_, values)| values);
            let entry = self.table.entry(
                table_hash(hash),
                |slot| slot.matches(hash) && stored_key(left_keys, left_key_ends, slot.index()) == bytes,
                slot_hash,
            );
            match entry {
                Entry::Occupied(entry) => {
                    let index = entry.get().index();
                    let earlier = &mut self.accumulators[index * stride..(index + 1) * stride];
                    let charge_enabled = self.reservation.is_enabled();
                    for (left, right) in earlier.iter_mut().zip(later_accumulators.by_ref().take(stride)) {
                        let before = if charge_enabled { estimate_accumulator(left) } else { 0 };
                        merge_accumulator(left, right)?;
                        if charge_enabled {
                            update_charge(&mut self.reservation, left, before)?;
                        }
                    }
                }
                Entry::Vacant(entry) => {
                    let index = self.hashes.len();
                    check_group_count(index)?;
                    let first = self.accumulators.len();
                    self.accumulators.extend(later_accumulators.by_ref().take(stride));
                    if self.reservation.is_enabled() {
                        let charge = estimate_group(bytes.len(), &self.accumulators[first..], exact.as_deref());
                        if let Err(error) = self.reservation.add(charge) {
                            self.accumulators.truncate(first);
                            return Err(error);
                        }
                    }
                    entry.insert(GroupSlot::new(hash, index));
                    self.hashes.push(hash);
                    left_keys.extend_from_slice(bytes);
                    left_key_ends.push(left_keys.len());
                    if let Some(values) = exact {
                        self.exact_keys.push((index, values));
                    }
                }
            }
        }
        Ok(())
    }

    fn estimate_all_groups_bytes(&self) -> usize {
        let stride = self.stride;
        let mut total = 0usize;
        let mut exact_iter = self.exact_keys.iter().peekable();
        for group in 0..self.len() {
            let key_len = match &self.key_store {
                GroupKeyStore::Empty => 0,
                GroupKeyStore::Int64(_) => 9,
                GroupKeyStore::Utf8 { data, ends } => 9 + stored_key(data, ends, group).len(),
                GroupKeyStore::Bytes { keys, key_ends } => stored_key(keys, key_ends, group).len(),
            };
            let exact = exact_iter
                .next_if(|(idx, _)| *idx == group)
                .map(|(_, vals)| vals.as_ref());
            let accs = &self.accumulators[group * stride..(group + 1) * stride];
            total = total.saturating_add(estimate_group(key_len, accs, exact));
        }
        total
    }

    pub(crate) fn finish(mut self) -> StreamResult<(ColumnBatch, MemoryReservation)> {
        let len = self.len();
        let stride = self.stride;
        let retained_bytes = self.reservation.bytes();

        let mut agg_builders: Vec<TypedColumnBuilder> =
            (0..stride).map(|_| TypedColumnBuilder::with_capacity(len)).collect();
        let mut output_columns: Vec<TypedColumn> = Vec::with_capacity(self.names.len());

        let key_store = std::mem::replace(&mut self.key_store, GroupKeyStore::Empty);
        match key_store {
            GroupKeyStore::Empty => {
                debug_assert_eq!(len, 0);
                for _ in 0..self.key_columns {
                    output_columns.push(TypedColumnBuilder::with_capacity(0).finish());
                }
            }
            GroupKeyStore::Int64(vals) => {
                debug_assert_eq!(self.key_columns, 1);
                for group in 0..len {
                    let accumulators = &mut self.accumulators[group * stride..(group + 1) * stride];
                    for (builder, accumulator) in agg_builders.iter_mut().zip(accumulators) {
                        builder.push_accumulator(accumulator)?;
                    }
                }
                output_columns.push(TypedColumn::Int64 {
                    data: PaddedVec::from_vec(vals),
                    null: Bitmap::all_set(len),
                    missing: Bitmap::all_set(len),
                });
            }
            GroupKeyStore::Utf8 { data, ends } => {
                debug_assert_eq!(self.key_columns, 1);
                for group in 0..len {
                    let accumulators = &mut self.accumulators[group * stride..(group + 1) * stride];
                    for (builder, accumulator) in agg_builders.iter_mut().zip(accumulators) {
                        builder.push_accumulator(accumulator)?;
                    }
                }
                if u32::try_from(data.len()).is_ok() {
                    let mut offsets = Vec::with_capacity(len + 1);
                    offsets.push(0u32);
                    offsets.extend(ends.iter().map(|&e| e as u32));
                    output_columns.push(TypedColumn::Utf8 {
                        data: PaddedVec::from_vec(data),
                        offsets: PaddedVec::from_vec(offsets),
                        null: Bitmap::all_set(len),
                        missing: Bitmap::all_set(len),
                    });
                } else {
                    let mut kb = TypedColumnBuilder::with_capacity(len);
                    let mut start = 0usize;
                    for end in ends {
                        kb.push_utf8(&data[start..end]);
                        start = end;
                    }
                    output_columns.push(kb.finish());
                }
            }
            GroupKeyStore::Bytes { keys, key_ends } => {
                let mut key_builders: Vec<TypedColumnBuilder> = (0..self.key_columns)
                    .map(|_| TypedColumnBuilder::with_capacity(len))
                    .collect();
                let mut exact = std::mem::take(&mut self.exact_keys).into_iter().peekable();
                let mut start = 0;
                for (group, &end) in key_ends.iter().enumerate() {
                    let exact_values = exact.next_if(|(index, _)| *index == group).map(|(_, values)| values);
                    push_key_typed(&mut key_builders, &keys[start..end], exact_values)?;
                    start = end;
                    let accumulators = &mut self.accumulators[group * stride..(group + 1) * stride];
                    for (builder, accumulator) in agg_builders.iter_mut().zip(accumulators) {
                        builder.push_accumulator(accumulator)?;
                    }
                }
                output_columns.extend(key_builders.into_iter().map(TypedColumnBuilder::finish));
            }
        }
        output_columns.extend(agg_builders.into_iter().map(TypedColumnBuilder::finish));

        let batch = ColumnBatch {
            columns: output_columns,
            names: self.names,
            selection: SelectionVector::All,
            len,
        };
        if self.reservation.is_enabled() {
            let output_bytes = estimate_batch(&batch);
            self.reservation.resize(retained_bytes.saturating_add(output_bytes))?;
            self.table = hashbrown::HashTable::new();
            self.accumulators = Vec::new();
            self.reservation.resize(output_bytes)?;
        }
        Ok((batch, self.reservation))
    }

    pub(super) fn accumulators_of(&self, group: usize) -> &[AccumulatorState] {
        &self.accumulators[group * self.stride..(group + 1) * self.stride]
    }
}
