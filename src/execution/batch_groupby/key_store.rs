//! Process-wide key hashing, compact `GroupSlot` entries, specialized `GroupKeyStore`,
//! and canonical key decoding helpers for `BatchGroupByOperator`.

use super::column_builder::TypedColumnBuilder;
use crate::common::types::Value;
#[cfg(test)]
use crate::execution::batch::TypedColumn;
use crate::execution::group_key::{decode_value, encode_valid_utf8};
use crate::execution::types::{StreamError, StreamResult};
#[cfg(test)]
use crate::simd::bitmap::Bitmap;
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
pub(super) fn i64_hash_seed() -> u64 {
    static SEED: OnceLock<u64> = OnceLock::new();
    *SEED.get_or_init(|| key_hasher().hash_one(0x243f_6a88_85a3_08d3u64))
}

#[cfg(test)]
thread_local! {
    pub(super) static KEY_HASHES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The number of keys this thread has hashed.
#[cfg(test)]
pub(super) fn key_hashes() -> usize {
    KEY_HASHES.with(|count| count.get())
}

pub(super) const LOW_HALF: u64 = 0xffff_ffff;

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
