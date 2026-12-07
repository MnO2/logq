//! Flat hash table, parallel partial aggregation state, and deterministic partition merge.

use super::column_builder::TypedColumnBuilder;
use super::{
    compare_group_sort_col, estimate_accumulator, estimate_group, materialize_group_record, records_to_batch,
    update_charge,
};
use crate::common::types::Value;
use crate::execution::batch::{ColumnBatch, TypedColumn};
use crate::execution::group_key::{decode_value, encode_valid_utf8, skip_any_encoded_value};
use crate::execution::memory::{MemoryReservation, MemoryTracker, estimate_batch};
use crate::execution::prefix_sort::{BoundedTopN, compare_values};
use crate::execution::stream::Record;
use crate::execution::types::{
    AccumulatorKind, AccumulatorState, AggregateDef, ExtractionStrategy, NamedAggregate, StreamError, StreamResult,
};
use crate::simd::bitmap::Bitmap;
use crate::simd::padded_vec::PaddedVec;
use crate::simd::selection::SelectionVector;
use crate::syntax::ast::{PathExpr, PathSegment};
use hashbrown::hash_table::Entry;
use std::hash::BuildHasher;
use std::sync::OnceLock;

/// The process's one seeded key hasher. Every state hashes with a copy of it, so that states
/// built by different workers can be merged by their stored hashes.
pub(super) fn key_hasher() -> &'static hashbrown::DefaultHashBuilder {
    static HASHER: OnceLock<hashbrown::DefaultHashBuilder> = OnceLock::new();
    HASHER.get_or_init(Default::default)
}

/// Process-wide seed for the 1-step bijective `Int64` key mixer.
#[inline]
fn i64_hash_seed() -> u64 {
    static SEED: OnceLock<u64> = OnceLock::new();
    *SEED.get_or_init(|| key_hasher().hash_one(0x243f_6a88_85a3_08d3u64))
}

#[cfg(test)]
thread_local! {
    static KEY_HASHES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The number of keys this thread has hashed.
#[cfg(test)]
pub(super) fn key_hashes() -> usize {
    KEY_HASHES.with(|count| count.get())
}

const LOW_HALF: u64 = 0xffff_ffff;

/// A table entry: the high half of the group's key hash, and the group's index in the low
/// half. The table takes both the bucket and the tag of an entry from that high half
/// (`table_hash`), so a resize reads the entries alone, and a probe compares a key only
/// when 32 bits of its hash match.
#[derive(Clone, Copy)]
pub(super) struct GroupSlot(u64);

impl GroupSlot {
    pub(super) fn new(hash: u64, index: usize) -> Self {
        Self(hash & !LOW_HALF | index as u64)
    }
    pub(super) fn index(self) -> usize {
        (self.0 & LOW_HALF) as usize
    }
    pub(super) fn matches(self, hash: u64) -> bool {
        (self.0 ^ hash) & !LOW_HALF == 0
    }
}

/// hashbrown takes a bucket from the low bits of a hash and a tag from its top seven bits.
/// This puts the high half of a key hash in both places.
pub(super) fn table_hash(hash: u64) -> u64 {
    hash & !LOW_HALF | hash >> 32
}

pub(super) fn slot_hash(slot: &GroupSlot) -> u64 {
    table_hash(slot.0)
}

/// Group indices live in the low half of a table entry.
pub(super) fn check_group_count(groups: usize) -> StreamResult<()> {
    if groups as u64 > LOW_HALF {
        return Err(StreamError::General(format!("GROUP BY exceeds {LOW_HALF} groups")));
    }
    Ok(())
}

/// Storage of group keys inside [`PartialAggregateState`].
///
/// Single-column present `Int64` and `Utf8` keys stay packed in specialized typed buffers
/// (eliminating per-row `group_key` framing, double-copying, and decode allocations on `finish`),
/// promoting transparently to canonical `Bytes` if a later batch introduces `NULL`/`MISSING` or
/// another type. Every variant shares identical 64-bit hashes per key so worker states merge
/// without rehashing even when some workers promote and others do not.
pub(super) enum GroupKeyStore {
    /// Single-key grouping before its first group is inserted.
    Empty,
    /// Single-column present `Int64` keys (8 bytes/group, exact).
    Int64(Vec<i64>),
    /// Single-column present valid UTF-8 keys (packed raw bytes, no tag/len header, exact).
    Utf8 { data: Vec<u8>, ends: Vec<usize> },
    /// Canonical `group_key` byte encodings (any arity, NULL/MISSING, floats, composites, mixed).
    Bytes { keys: Vec<u8>, key_ends: Vec<usize> },
}

/// Group `group`'s encoded key in a flat key store.
#[inline]
pub(super) fn stored_key<'a>(keys: &'a [u8], key_ends: &[usize], group: usize) -> &'a [u8] {
    let start = if group == 0 { 0 } else { key_ends[group - 1] };
    &keys[start..key_ends[group]]
}

impl GroupKeyStore {
    pub(super) fn initial(key_columns: usize, ungrouped: bool) -> Self {
        if key_columns == 1 && !ungrouped {
            Self::Empty
        } else {
            Self::Bytes {
                keys: Vec::new(),
                key_ends: Vec::new(),
            }
        }
    }

    #[inline]
    pub(super) fn is_int64_or_empty(&self) -> bool {
        matches!(self, Self::Empty | Self::Int64(_))
    }

    #[inline]
    pub(super) fn is_utf8_or_empty(&self) -> bool {
        matches!(self, Self::Empty | Self::Utf8 { .. })
    }

    /// Promote `Empty` / `Int64` / `Utf8` into canonical `Bytes` in place. Stored hashes in
    /// `PartialAggregateState` remain valid without rehashing.
    pub(super) fn ensure_bytes(&mut self) -> (&mut Vec<u8>, &mut Vec<usize>) {
        if !matches!(self, Self::Bytes { .. }) {
            let old = std::mem::replace(
                self,
                Self::Bytes {
                    keys: Vec::new(),
                    key_ends: Vec::new(),
                },
            );
            let Self::Bytes { keys, key_ends } = self else {
                unreachable!()
            };
            match old {
                Self::Empty => {}
                Self::Int64(vals) => {
                    keys.reserve(vals.len() * 9);
                    key_ends.reserve(vals.len());
                    for v in vals {
                        keys.push(0);
                        keys.extend_from_slice(&v.to_le_bytes());
                        key_ends.push(keys.len());
                    }
                }
                Self::Utf8 { data, ends } => {
                    keys.reserve(data.len() + ends.len() * 9);
                    key_ends.reserve(ends.len());
                    let mut start = 0usize;
                    for end in ends {
                        encode_valid_utf8(&data[start..end], keys);
                        key_ends.push(keys.len());
                        start = end;
                    }
                }
                Self::Bytes { .. } => unreachable!(),
            }
        }
        let Self::Bytes { keys, key_ends } = self else {
            unreachable!()
        };
        (keys, key_ends)
    }

    /// Write group `group`'s canonical `group_key` encoding into `out` (cleared first), used
    /// when spilling without allocating a whole promoted `Bytes` store.
    pub(super) fn write_canonical_key<'a>(&'a self, group: usize, scratch: &'a mut Vec<u8>) -> &'a [u8] {
        match self {
            Self::Bytes { keys, key_ends } => stored_key(keys, key_ends, group),
            Self::Int64(vals) => {
                scratch.clear();
                scratch.push(0);
                scratch.extend_from_slice(&vals[group].to_le_bytes());
                scratch.as_slice()
            }
            Self::Utf8 { data, ends } => {
                scratch.clear();
                encode_valid_utf8(stored_key(data, ends, group), scratch);
                scratch.as_slice()
            }
            Self::Empty => unreachable!("Empty store has no groups"),
        }
    }
}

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

    fn accumulators_of(&self, group: usize) -> &[AccumulatorState] {
        &self.accumulators[group * self.stride..(group + 1) * self.stride]
    }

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
        let mut deferred: Vec<DeferredDistinct> = Vec::with_capacity(merged.accumulators.len());
        for acc in &mut merged.accumulators {
            match acc {
                AccumulatorState::CountDistinct(set) => {
                    let taken = std::mem::replace(set.as_mut(), DistinctKeySet::new());
                    deferred.push(DeferredDistinct::CountDistinct(vec![taken]));
                }
                AccumulatorState::SumDistinct(num) => {
                    let taken = std::mem::replace(num.as_mut(), DistinctNumState::new());
                    deferred.push(DeferredDistinct::SumDistinct(vec![taken]));
                }
                _ => deferred.push(DeferredDistinct::None),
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
                        let charge_enabled = merged.reservation.is_enabled();
                        for offset in 0..stride {
                            let right = later_accs.next().expect("stride matches accumulator count");
                            let slot = base + offset;
                            match (&mut deferred[slot], right) {
                                (DeferredDistinct::CountDistinct(sets), AccumulatorState::CountDistinct(set)) => {
                                    sets.push(*set);
                                }
                                (DeferredDistinct::SumDistinct(nums), AccumulatorState::SumDistinct(num)) => {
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
                        for right in later_accs.by_ref().take(stride) {
                            match right {
                                AccumulatorState::CountDistinct(set) => {
                                    deferred.push(DeferredDistinct::CountDistinct(vec![*set]));
                                    merged
                                        .accumulators
                                        .push(AccumulatorState::CountDistinct(Box::new(DistinctKeySet::new())));
                                }
                                AccumulatorState::SumDistinct(num) => {
                                    deferred.push(DeferredDistinct::SumDistinct(vec![*num]));
                                    merged
                                        .accumulators
                                        .push(AccumulatorState::SumDistinct(Box::new(DistinctNumState::new())));
                                }
                                other => {
                                    deferred.push(DeferredDistinct::None);
                                    merged.accumulators.push(other);
                                }
                            }
                        }
                        if merged.reservation.is_enabled() {
                            let charge = estimate_group(bytes.len(), &merged.accumulators[first..], exact.as_deref());
                            if let Err(error) = merged.reservation.add(charge) {
                                merged.accumulators.truncate(first);
                                deferred.truncate(first);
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
        let mut small_slots: Vec<(usize, DeferredDistinct)> = Vec::new();
        for (slot, item) in deferred.into_iter().enumerate() {
            match item {
                DeferredDistinct::None => {}
                DeferredDistinct::CountDistinct(mut sets) => {
                    let total_elems: usize = sets.iter().map(DistinctKeySet::len).sum();
                    if sets.len() > 1 && total_elems >= PARALLEL_DISTINCT_MIN_ELEMS {
                        let count = DistinctKeySet::parallel_count_union(sets, threads);
                        merged.accumulators[slot] =
                            AccumulatorState::CountDistinct(Box::new(DistinctKeySet::from_count(count)));
                    } else if sets.len() == 1 {
                        merged.accumulators[slot] = AccumulatorState::CountDistinct(Box::new(sets.pop().unwrap()));
                    } else {
                        small_slots.push((slot, DeferredDistinct::CountDistinct(sets)));
                    }
                }
                DeferredDistinct::SumDistinct(mut nums) => {
                    let total_elems: usize = nums.iter().map(DistinctNumState::len).sum();
                    if nums.len() > 1 && total_elems >= PARALLEL_DISTINCT_MIN_ELEMS {
                        if let Some(res) = DistinctNumState::parallel_sum_int_only(&nums, threads) {
                            merged.accumulators[slot] = AccumulatorState::Sum(res?);
                        } else {
                            small_slots.push((slot, DeferredDistinct::SumDistinct(nums)));
                        }
                    } else if nums.len() == 1 {
                        merged.accumulators[slot] = AccumulatorState::SumDistinct(Box::new(nums.pop().unwrap()));
                    } else {
                        small_slots.push((slot, DeferredDistinct::SumDistinct(nums)));
                    }
                }
            }
        }

        if !small_slots.is_empty() {
            let resolved: Vec<(usize, AccumulatorState)> = run_parallel(threads, small_slots, |_, (slot, item)| {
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
                Ok((slot, acc))
            })?;
            for (slot, acc) in resolved {
                merged.accumulators[slot] = acc;
            }
        }

        Ok(merged)
    }

    /// Resolve `spec` to output column indices when every sort key is a simple column name
    /// and every accumulator supports zero-alloc borrowed comparison & immutable finalization.
    fn resolve_fused_top_n(&self, spec: &TopNPruneSpec) -> Option<Vec<Option<usize>>> {
        if !spec
            .sort_columns
            .iter()
            .all(|path| matches!(path.path_segments.as_slice(), [PathSegment::AttrName(_)]))
        {
            return None;
        }
        if !self.accumulators.is_empty()
            && !self.accumulators[..self.stride]
                .iter()
                .all(AccumulatorState::supports_borrowed_compare)
        {
            return None;
        }
        Some(
            spec.sort_columns
                .iter()
                .map(|path| match path.path_segments.first() {
                    Some(PathSegment::AttrName(name)) => self.names.iter().rposition(|column| column == name),
                    _ => None,
                })
                .collect(),
        )
    }

    /// Fused single-state finalization + zero-allocation lazy Top-N pruning.
    fn finish_top_n(
        mut self,
        spec: &TopNPruneSpec,
        sort_cols: &[Option<usize>],
    ) -> StreamResult<Option<(ColumnBatch, MemoryReservation)>> {
        let len = self.len();
        if len == 0 {
            return Ok(None);
        }
        let stride = self.stride;
        let key_columns = self.key_columns;
        let tracker = self.reservation.tracker();
        let mut top_n = BoundedTopN::new(spec.limit, spec.sort_columns.clone(), spec.orderings.clone());
        let mut top_n_charge = MemoryReservation::new(tracker.clone());
        let track_memory = top_n_charge.is_enabled();
        match &self.key_store {
            GroupKeyStore::Empty => unreachable!("len > 0"),
            GroupKeyStore::Int64(vals) => {
                for (group, &val) in vals.iter().enumerate() {
                    let accumulators = &self.accumulators[group * stride..(group + 1) * stride];
                    for accumulator in accumulators {
                        accumulator.validate_finalize()?;
                    }
                    let admitted = top_n.try_push_lazy_with(
                        |sort_idx, other| compare_int64_sort_col(sort_cols[sort_idx], val, accumulators, other),
                        || materialize_single_key_record(&self.names, Value::Int(val), accumulators),
                    )?;
                    if track_memory && admitted {
                        top_n_charge.resize(top_n.estimated_bytes())?;
                    }
                }
            }
            GroupKeyStore::Utf8 { data, ends } => {
                let mut start = 0usize;
                for (group, &end) in ends.iter().enumerate() {
                    let slice = &data[start..end];
                    start = end;
                    let text = std::str::from_utf8(slice)
                        .map_err(|_| StreamError::General("corrupt UTF-8 GROUP BY key".into()))?;
                    let accumulators = &self.accumulators[group * stride..(group + 1) * stride];
                    for accumulator in accumulators {
                        accumulator.validate_finalize()?;
                    }
                    let admitted = top_n.try_push_lazy_with(
                        |sort_idx, other| compare_utf8_sort_col(sort_cols[sort_idx], text, accumulators, other),
                        || materialize_single_key_record(&self.names, Value::String(text.into()), accumulators),
                    )?;
                    if track_memory && admitted {
                        top_n_charge.resize(top_n.estimated_bytes())?;
                    }
                }
            }
            GroupKeyStore::Bytes { keys, key_ends } => {
                let mut exact = std::mem::take(&mut self.exact_keys).into_iter().peekable();
                let mut start = 0;
                for (group, &end) in key_ends.iter().enumerate() {
                    let key = &keys[start..end];
                    start = end;
                    let exact_values = exact.next_if(|(index, _)| *index == group).map(|(_, values)| values);
                    let accumulators = &self.accumulators[group * stride..(group + 1) * stride];
                    for accumulator in accumulators {
                        accumulator.validate_finalize()?;
                    }
                    let exact_ref = exact_values.as_deref();
                    let admitted = top_n.try_push_lazy_with(
                        |sort_idx, other| {
                            compare_group_sort_col(
                                sort_cols[sort_idx],
                                key_columns,
                                key,
                                exact_ref,
                                accumulators,
                                other,
                            )
                        },
                        || materialize_group_record(&self.names, key_columns, key, exact_ref, accumulators),
                    )?;
                    if track_memory && admitted {
                        top_n_charge.resize(top_n.estimated_bytes())?;
                    }
                }
            }
        }
        let Some(batch) = records_to_batch(&self.names, top_n.finish()) else {
            return Ok(None);
        };
        let mut reservation = MemoryReservation::new(tracker);
        if reservation.is_enabled() {
            reservation.add(estimate_batch(&batch))?;
        }
        drop(top_n_charge);
        Ok(Some((batch, reservation)))
    }

    /// The partitioned merge, as `groupAcc_chunks_partitioned` in `lean/Logq/GroupMerge.lean`
    /// models it. Every key belongs to a partition chosen by bits of its stored hash. Each
    /// partition, in parallel, merges its groups of every chunk state in task order: the first
    /// group of a key becomes its owner and stays where it is, and only an owner whose key
    /// recurs gets a merged copy of its accumulators (`merge_partition`). Then each chunk
    /// state, in parallel, emits its owners in its own group order, which in task order is the
    /// order of first occurrence (`finish_segment`), optionally fused with per-segment Top-N
    /// pruning (`topN_partitioned_groupAcc`).
    fn finish_partitioned_with_top_n(
        mut states: Vec<Self>,
        threads: usize,
        top_n: Option<(&TopNPruneSpec, &[Option<usize>])>,
    ) -> StreamResult<Vec<(ColumnBatch, MemoryReservation)>> {
        let mode = normalize_partition_key_mode(&mut states);
        let tracker = states[0].reservation.tracker();
        let partitions = threads * 4;
        let mut index_charge = MemoryReservation::new(tracker.clone());
        if index_charge.is_enabled() {
            let groups: usize = states.iter().map(Self::len).sum();
            index_charge.add((groups + states.len() * (partitions + 1)) * size_of::<u32>())?;
        }
        let indexes = run_parallel(threads, (0..states.len()).collect(), |_, task| {
            Ok(PartitionIndex::new(&states[task].hashes, partitions))
        })?;
        let merges = run_parallel(threads, (0..partitions).collect(), |_, partition| {
            merge_partition(&states, &indexes, partition, mode, &tracker)
        })?;
        drop(indexes);
        drop(index_charge);
        let segments = run_parallel(threads, states, |task, state| match top_n {
            Some((spec, sort_cols)) => state.finish_segment_top_n(task, &merges, spec, sort_cols),
            None => state.finish_segment(task, &merges),
        })?;
        // Dropping `merges` frees potentially millions of `AccumulatorState` slots across partitions;
        // do it in parallel instead of serially on the calling thread.
        if merges.iter().any(|m| !m.merged.is_empty() || m.owners.len() >= 16_384) {
            let _ = run_parallel(threads, merges, |_, m| {
                drop(m);
                Ok(())
            });
        }
        Ok(segments.into_iter().flatten().collect())
    }

    /// Fused segment finalization + zero-allocation lazy Top-N pruning (`topN_partitioned_groupAcc`
    /// in `lean/Logq/GroupMerge.lean`). Streams `self.key_store` and `self.accumulators` sequentially
    /// in group order, compares against the cached worst heap key with zero heap allocations on
    /// rejected rows, and materializes only the few groups admitted into the bounded heap.
    fn finish_segment_top_n(
        mut self,
        task: usize,
        merges: &[PartitionMerge],
        spec: &TopNPruneSpec,
        sort_cols: &[Option<usize>],
    ) -> StreamResult<Option<(ColumnBatch, MemoryReservation)>> {
        let mut owners: Vec<_> = merges
            .iter()
            .map(|merge| merge.owners_of(task).iter().peekable())
            .collect();
        let len: usize = owners.iter().map(|owners| owners.len()).sum();
        if len == 0 {
            return Ok(None);
        }
        if len <= spec.limit {
            drop(owners);
            return self.finish_segment(task, merges);
        }
        let stride = self.stride;
        let key_columns = self.key_columns;
        let tracker = self.reservation.tracker();
        let mut top_n = BoundedTopN::new(spec.limit, spec.sort_columns.clone(), spec.orderings.clone());
        let mut top_n_charge = MemoryReservation::new(tracker.clone());
        let track_memory = top_n_charge.is_enabled();
        match &self.key_store {
            GroupKeyStore::Empty => unreachable!("len > 0"),
            GroupKeyStore::Int64(vals) => {
                for (group, (&hash, &val)) in self.hashes.iter().zip(vals).enumerate() {
                    let partition = partition_of(hash, merges.len());
                    let Some(&owner) = owners[partition].next_if(|owner| owner.group as usize == group) else {
                        continue;
                    };
                    let accumulators: &[AccumulatorState] = if owner.merged == UNMERGED {
                        &self.accumulators[group * stride..(group + 1) * stride]
                    } else {
                        let merged = owner.merged as usize;
                        &merges[partition].merged[merged * stride..(merged + 1) * stride]
                    };
                    for accumulator in accumulators {
                        accumulator.validate_finalize()?;
                    }
                    let admitted = top_n.try_push_lazy_with(
                        |sort_idx, other| compare_int64_sort_col(sort_cols[sort_idx], val, accumulators, other),
                        || materialize_single_key_record(&self.names, Value::Int(val), accumulators),
                    )?;
                    if track_memory && admitted {
                        top_n_charge.resize(top_n.estimated_bytes())?;
                    }
                }
            }
            GroupKeyStore::Utf8 { data, ends } => {
                let mut start = 0usize;
                for (group, (&hash, &end)) in self.hashes.iter().zip(ends).enumerate() {
                    let slice = &data[start..end];
                    start = end;
                    let partition = partition_of(hash, merges.len());
                    let Some(&owner) = owners[partition].next_if(|owner| owner.group as usize == group) else {
                        continue;
                    };
                    let text = std::str::from_utf8(slice)
                        .map_err(|_| StreamError::General("corrupt UTF-8 GROUP BY key".into()))?;
                    let accumulators: &[AccumulatorState] = if owner.merged == UNMERGED {
                        &self.accumulators[group * stride..(group + 1) * stride]
                    } else {
                        let merged = owner.merged as usize;
                        &merges[partition].merged[merged * stride..(merged + 1) * stride]
                    };
                    for accumulator in accumulators {
                        accumulator.validate_finalize()?;
                    }
                    let admitted = top_n.try_push_lazy_with(
                        |sort_idx, other| compare_utf8_sort_col(sort_cols[sort_idx], text, accumulators, other),
                        || materialize_single_key_record(&self.names, Value::String(text.into()), accumulators),
                    )?;
                    if track_memory && admitted {
                        top_n_charge.resize(top_n.estimated_bytes())?;
                    }
                }
            }
            GroupKeyStore::Bytes { keys, key_ends } => {
                let mut exact = std::mem::take(&mut self.exact_keys).into_iter().peekable();
                let mut start = 0;
                for (group, (&hash, &end)) in self.hashes.iter().zip(key_ends).enumerate() {
                    let key = &keys[start..end];
                    start = end;
                    let exact_values = exact.next_if(|(index, _)| *index == group).map(|(_, values)| values);
                    let partition = partition_of(hash, merges.len());
                    let Some(&owner) = owners[partition].next_if(|owner| owner.group as usize == group) else {
                        continue;
                    };
                    let accumulators: &[AccumulatorState] = if owner.merged == UNMERGED {
                        &self.accumulators[group * stride..(group + 1) * stride]
                    } else {
                        let merged = owner.merged as usize;
                        &merges[partition].merged[merged * stride..(merged + 1) * stride]
                    };
                    for accumulator in accumulators {
                        accumulator.validate_finalize()?;
                    }
                    let exact_ref = exact_values.as_deref();
                    let admitted = top_n.try_push_lazy_with(
                        |sort_idx, other| {
                            compare_group_sort_col(
                                sort_cols[sort_idx],
                                key_columns,
                                key,
                                exact_ref,
                                accumulators,
                                other,
                            )
                        },
                        || materialize_group_record(&self.names, key_columns, key, exact_ref, accumulators),
                    )?;
                    if track_memory && admitted {
                        top_n_charge.resize(top_n.estimated_bytes())?;
                    }
                }
            }
        }
        debug_assert!(owners.iter_mut().all(|owners| owners.next().is_none()));
        let Some(batch) = records_to_batch(&self.names, top_n.finish()) else {
            return Ok(None);
        };
        let mut reservation = MemoryReservation::new(tracker);
        if reservation.is_enabled() {
            reservation.add(estimate_batch(&batch))?;
        }
        drop(top_n_charge);
        Ok(Some((batch, reservation)))
    }

    /// This chunk state's share of the partitioned output: its groups that own their key, in
    /// group order, with the merged accumulators of the owners whose key recurs.
    fn finish_segment(
        mut self,
        task: usize,
        merges: &[PartitionMerge],
    ) -> StreamResult<Option<(ColumnBatch, MemoryReservation)>> {
        // The owners of this task in each partition, in group order.
        let mut owners: Vec<_> = merges
            .iter()
            .map(|merge| merge.owners_of(task).iter().peekable())
            .collect();
        let len: usize = owners.iter().map(|owners| owners.len()).sum();
        if len == 0 {
            return Ok(None);
        }
        let stride = self.stride;
        let mut agg_builders: Vec<TypedColumnBuilder> =
            (0..stride).map(|_| TypedColumnBuilder::with_capacity(len)).collect();
        let mut output_columns: Vec<TypedColumn> = Vec::with_capacity(self.names.len());

        let key_store = std::mem::replace(&mut self.key_store, GroupKeyStore::Empty);
        match key_store {
            GroupKeyStore::Empty => unreachable!("len > 0"),
            GroupKeyStore::Int64(vals) => {
                let mut out_keys = Vec::with_capacity(len);
                for (group, (&hash, &val)) in self.hashes.iter().zip(&vals).enumerate() {
                    let partition = partition_of(hash, merges.len());
                    let Some(&owner) = owners[partition].next_if(|owner| owner.group as usize == group) else {
                        continue;
                    };
                    out_keys.push(val);
                    push_segment_accumulators(
                        &mut agg_builders,
                        &mut self.accumulators,
                        &merges[partition].merged,
                        group,
                        owner.merged,
                        stride,
                    )?;
                }
                output_columns.push(TypedColumn::Int64 {
                    data: PaddedVec::from_vec(out_keys),
                    null: Bitmap::all_set(len),
                    missing: Bitmap::all_set(len),
                });
            }
            GroupKeyStore::Utf8 { data, ends } => {
                let mut kb = TypedColumnBuilder::with_capacity(len);
                let mut start = 0usize;
                for (group, (&hash, &end)) in self.hashes.iter().zip(&ends).enumerate() {
                    let slice = &data[start..end];
                    start = end;
                    let partition = partition_of(hash, merges.len());
                    let Some(&owner) = owners[partition].next_if(|owner| owner.group as usize == group) else {
                        continue;
                    };
                    kb.push_utf8(slice);
                    push_segment_accumulators(
                        &mut agg_builders,
                        &mut self.accumulators,
                        &merges[partition].merged,
                        group,
                        owner.merged,
                        stride,
                    )?;
                }
                output_columns.push(kb.finish());
            }
            GroupKeyStore::Bytes { keys, key_ends } => {
                let mut key_builders: Vec<TypedColumnBuilder> = (0..self.key_columns)
                    .map(|_| TypedColumnBuilder::with_capacity(len))
                    .collect();
                let mut exact = std::mem::take(&mut self.exact_keys).into_iter().peekable();
                let mut start = 0;
                for (group, (&hash, &end)) in self.hashes.iter().zip(&key_ends).enumerate() {
                    let key = &keys[start..end];
                    start = end;
                    let exact_values = exact.next_if(|(index, _)| *index == group).map(|(_, values)| values);
                    let partition = partition_of(hash, merges.len());
                    let Some(&owner) = owners[partition].next_if(|owner| owner.group as usize == group) else {
                        // A later occurrence of a key that an earlier task owns.
                        continue;
                    };
                    push_key_typed(&mut key_builders, key, exact_values)?;
                    push_segment_accumulators(
                        &mut agg_builders,
                        &mut self.accumulators,
                        &merges[partition].merged,
                        group,
                        owner.merged,
                        stride,
                    )?;
                }
                output_columns.extend(key_builders.into_iter().map(TypedColumnBuilder::finish));
            }
        }
        debug_assert!(owners.iter_mut().all(|owners| owners.next().is_none()));
        output_columns.extend(agg_builders.into_iter().map(TypedColumnBuilder::finish));
        let batch = ColumnBatch {
            columns: output_columns,
            names: self.names.clone(),
            selection: SelectionVector::All,
            len,
        };
        // Charge the output while this state's charge is still held; dropping the state
        // releases its charge.
        let mut reservation = MemoryReservation::new(self.reservation.tracker());
        if reservation.is_enabled() {
            reservation.add(estimate_batch(&batch))?;
        }
        Ok(Some((batch, reservation)))
    }
}

#[inline]
fn push_segment_accumulators(
    agg_builders: &mut [TypedColumnBuilder],
    local_accs: &mut [AccumulatorState],
    merged_accs: &[AccumulatorState],
    group: usize,
    owner_merged: u32,
    stride: usize,
) -> StreamResult<()> {
    if owner_merged == UNMERGED {
        let accumulators = &mut local_accs[group * stride..(group + 1) * stride];
        for (builder, accumulator) in agg_builders.iter_mut().zip(accumulators) {
            builder.push_accumulator(accumulator)?;
        }
    } else {
        let merged = owner_merged as usize;
        let accumulators = &merged_accs[merged * stride..(merged + 1) * stride];
        for (builder, accumulator) in agg_builders.iter_mut().zip(accumulators) {
            builder.push_accumulator_immutable(accumulator)?;
        }
    }
    Ok(())
}

#[inline]
fn compare_int64_sort_col(
    col_idx: Option<usize>,
    key_val: i64,
    accumulators: &[AccumulatorState],
    other: &Value,
) -> StreamResult<std::cmp::Ordering> {
    let Some(col) = col_idx else {
        return Ok(compare_values(&Value::Missing, other));
    };
    if col == 0 {
        Ok(compare_values(&Value::Int(key_val), other))
    } else {
        Ok(accumulators[col - 1].compare_finalized(other)?)
    }
}

#[inline]
fn compare_utf8_sort_col(
    col_idx: Option<usize>,
    key_text: &str,
    accumulators: &[AccumulatorState],
    other: &Value,
) -> StreamResult<std::cmp::Ordering> {
    let Some(col) = col_idx else {
        return Ok(compare_values(&Value::Missing, other));
    };
    if col == 0 {
        Ok(match other {
            Value::String(os) => key_text.cmp(os.as_str()),
            Value::Null | Value::Missing => std::cmp::Ordering::Less,
            _ => compare_values(&Value::String(compact_str::CompactString::const_new("")), other),
        })
    } else {
        Ok(accumulators[col - 1].compare_finalized(other)?)
    }
}

fn materialize_single_key_record(
    names: &[String],
    key_value: Value,
    accumulators: &[AccumulatorState],
) -> StreamResult<Record> {
    let mut values = Vec::with_capacity(names.len());
    values.push(key_value);
    for accumulator in accumulators {
        values.push(accumulator.finalize_immutable()?);
    }
    Ok(Record::new(names, values))
}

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
    let present = !matches!(rest.first()?, 4 | 8);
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
            let partitions = threads * 4;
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

/// With an `ORDER BY … LIMIT` consumer directly above, prune each merged GROUP BY output
/// batch to the first `limit` rows of the batch's own stable sort, in parallel
/// ([`PartialAggregateState::finish_merged_with_top_n`], the pipeline's aggregate sink).
pub(crate) struct TopNPruneSpec {
    pub(crate) sort_columns: Vec<PathExpr>,
    pub(crate) orderings: Vec<crate::execution::types::Ordering>,
    pub(crate) limit: usize,
}

/// From this many groups in all chunk states, `finish_merged` merges partitions in parallel.
pub(crate) const PARALLEL_MERGE_MIN_GROUPS: usize = 1 << 16;

/// From this many distinct elements across chunk states (when outer group count is below
/// `PARALLEL_MERGE_MIN_GROUPS`), `finish_merged_with_top_n` merges `CountDistinct` and
/// integer-only `SumDistinct` sets in parallel by radix partitioning.
pub(crate) const PARALLEL_DISTINCT_MIN_ELEMS: usize = 1 << 14;

/// The partition of a key hash: the low half of the hash scaled to `0..partitions`. Table
/// entries keep only the high half, so each partition's table sees well-mixed hashes.
fn partition_of(hash: u64, partitions: usize) -> usize {
    (((hash & LOW_HALF) * partitions as u64) >> 32) as usize
}

/// One chunk state's group indices, by partition, each partition's in group order.
struct PartitionIndex {
    starts: Vec<u32>,
    groups: Vec<u32>,
}

impl PartitionIndex {
    fn new(hashes: &[u64], partitions: usize) -> Self {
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

    fn of(&self, partition: usize) -> &[u32] {
        &self.groups[self.starts[partition] as usize..self.starts[partition + 1] as usize]
    }
}

/// The first group of a key in task order: its task and its index in that task's state, and
/// the position of its merged accumulators if its key recurs in a later task.
#[derive(Clone, Copy)]
struct Owner {
    task: u32,
    group: u32,
    merged: u32,
}

const UNMERGED: u32 = u32::MAX;

/// One partition's merge: the owners of its keys, in task and group order, and the merged
/// accumulators of the owners whose key recurs.
struct PartitionMerge {
    owners: Vec<Owner>,
    /// Where each task's owners end in `owners`.
    task_ends: Vec<usize>,
    merged: Vec<AccumulatorState>,
    _reservation: MemoryReservation,
}

impl PartitionMerge {
    fn owners_of(&self, task: usize) -> &[Owner] {
        let start = if task == 0 { 0 } else { self.task_ends[task - 1] };
        &self.owners[start..self.task_ends[task]]
    }
}

#[derive(Clone, Copy)]
enum PartitionKeyMode {
    Int64,
    Utf8,
    Bytes,
}

/// Normalize all chunk states into a single uniform key representation before `merge_partition`:
/// stays `Int64` or `Utf8` when every non-empty state agrees, otherwise promotes all states to
/// canonical `Bytes` (stored hashes already agree without rehashing).
fn normalize_partition_key_mode(states: &mut [PartialAggregateState]) -> PartitionKeyMode {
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
fn merge_partition(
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

/// Append one group's key values to typed key builders without intermediate `Value` allocations.
pub(super) fn push_key_typed(
    builders: &mut [TypedColumnBuilder],
    mut key: &[u8],
    exact: Option<Box<[Value]>>,
) -> StreamResult<()> {
    match exact {
        Some(values) => {
            for (builder, value) in builders.iter_mut().zip(values) {
                builder.push_value(value);
            }
        }
        None => {
            for builder in builders.iter_mut() {
                builder
                    .push_encoded_key_value(&mut key)
                    .ok_or_else(|| StreamError::General("GROUP BY key could not be decoded".into()))?;
            }
        }
    }
    Ok(())
}

/// Append one group's key values to the key columns: its exact first-row values if the group
/// kept them, else the values decoded from its encoded key.
pub(super) fn push_key(columns: &mut [Vec<Value>], mut key: &[u8], exact: Option<Box<[Value]>>) -> StreamResult<()> {
    match exact {
        Some(values) => {
            for (column, value) in columns.iter_mut().zip(values) {
                column.push(value);
            }
        }
        None => {
            for column in columns.iter_mut() {
                let value = decode_value(&mut key)
                    .ok_or_else(|| StreamError::General("GROUP BY key could not be decoded".into()))?;
                column.push(value);
            }
        }
    }
    Ok(())
}

/// A `Mixed` column with its NULL and MISSING masks.
#[cfg(test)]
pub(super) fn mixed_column(data: Vec<Value>) -> TypedColumn {
    let len = data.len();
    let mut null = Bitmap::all_set(len);
    let mut missing = Bitmap::all_set(len);
    for (row, value) in data.iter().enumerate() {
        match value {
            Value::Null => null.unset(row),
            Value::Missing => missing.unset(row),
            _ => {}
        }
    }
    TypedColumn::Mixed { data, null, missing }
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
            a.merge(*b)?;
            Ok(())
        }
        (
            AccumulatorState::Avg { sum, count },
            AccumulatorState::Avg {
                sum: other_sum,
                count: other_count,
            },
        ) => {
            *sum += *other_sum;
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
            *sum += other_sum;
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
            a.extend(b);
        }
        (AccumulatorState::PercentileDisc(a), AccumulatorState::PercentileDisc(b)) => {
            a.values.extend(b.values);
        }
        (AccumulatorState::ApproxCountDistinct(a), AccumulatorState::ApproxCountDistinct(b)) => {
            a.merge(&b);
        }
        _ => unreachable!("parallel and spill planning only permit mergeable aggregates"),
    }
    Ok(())
}
