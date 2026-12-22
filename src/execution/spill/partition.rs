//! Salted hash partitioning and shared recursive repartition helpers with single-key skew
//! fast-fail for external hash-spill operators (`DISTINCT`, `INTERSECT`/`EXCEPT`, ungrouped
//! `DISTINCT` aggregates).

use super::io::{PartitionedSpillWriter, SpillBlockReader, SpillSegment};
use super::{MAX_SPILL_RECURSION_DEPTH, choose_hash_partitions};
use crate::execution::memory::MemoryTracker;
use crate::execution::types::{StreamError, StreamResult};

/// Compute a deterministic 64-bit hash of `key_bytes` salted by `seed` for recursive hash
/// partitioning (identical key bytes always map to the same partition at any recursion depth).
#[inline]
pub(crate) fn partition_hash(key_bytes: &[u8], seed: u64) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325_u64 ^ seed.wrapping_mul(0x9e37_79b9_7f4a_7c15_u64);
    for &b in key_bytes {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3_u64);
    }
    // Final avalanche (Murmur3 fmix64) so high/low bits are well-distributed for `% P`.
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51_afd7_ed55_8ccd_u64);
    h ^= h >> 33;
    h = h.wrapping_mul(0xc4ce_b9fe_1a85_ec53_u64);
    h ^ (h >> 33)
}

/// Tracks key diversity and partition occupancy while repartitioning a spilled hash segment.
///
/// If every key in a spilled partition is identical (single-key skew), further repartitioning
/// can never split it, so callers fail fast with [`StreamError::MemoryBudgetExceeded`] instead
/// of repeating useless disk passes.
pub(crate) struct RepartitionKeyTracker {
    part_seen: Vec<bool>,
    non_empty_parts: usize,
    first_key: Option<Vec<u8>>,
    has_multiple_keys: bool,
}

impl RepartitionKeyTracker {
    pub(crate) fn new(num_parts: usize) -> Self {
        Self {
            part_seen: vec![false; num_parts],
            non_empty_parts: 0,
            first_key: None,
            has_multiple_keys: false,
        }
    }

    /// Record `key`, update occupancy for its hashed partition, and return the partition index.
    #[inline]
    pub(crate) fn route(&mut self, key: &[u8], seed: u64) -> usize {
        if !self.has_multiple_keys {
            match &self.first_key {
                None => self.first_key = Some(key.to_vec()),
                Some(first) if first.as_slice() != key => self.has_multiple_keys = true,
                Some(_) => {}
            }
        }
        let p = (partition_hash(key, seed) as usize) % self.part_seen.len();
        if !self.part_seen[p] {
            self.part_seen[p] = true;
            self.non_empty_parts += 1;
        }
        p
    }

    /// Hash `key` into a partition index without recording key diversity or occupancy
    /// (used for the non-memory-constrained side of a paired repartition).
    #[inline]
    pub(crate) fn hash_partition(&self, key: &[u8], seed: u64) -> usize {
        (partition_hash(key, seed) as usize) % self.part_seen.len()
    }

    #[inline]
    pub(crate) fn has_multiple_keys(&self) -> bool {
        self.has_multiple_keys
    }

    #[inline]
    pub(crate) fn non_empty_parts(&self) -> usize {
        self.non_empty_parts
    }
}

/// Repartition a single spilled [`SpillSegment`] across freshly hashed sub-partitions, retrying
/// with incremented seeds if all distinct keys hash into a single sub-partition, and failing fast
/// with [`StreamError::MemoryBudgetExceeded`] if all records share a single key or recursion
/// depth reaches [`MAX_SPILL_RECURSION_DEPTH`].
pub(crate) fn repartition_single_segment<F>(
    seg: SpillSegment,
    seed: u64,
    depth: usize,
    memory: &MemoryTracker,
    mut route_segment: F,
) -> StreamResult<(Vec<Option<SpillSegment>>, u64, usize)>
where
    F: FnMut(&mut SpillBlockReader, u64, &mut PartitionedSpillWriter, &mut RepartitionKeyTracker) -> StreamResult<()>,
{
    if depth >= MAX_SPILL_RECURSION_DEPTH {
        return Err(StreamError::MemoryBudgetExceeded);
    }
    let (sub_parts, flush_bytes) = choose_hash_partitions(memory.limit());
    let mut try_seed = seed + 1;
    let mut try_depth = depth + 1;
    loop {
        let mut sub_writer = PartitionedSpillWriter::create(memory, sub_parts, flush_bytes)?;
        let mut tracker = RepartitionKeyTracker::new(sub_parts);
        let mut reader = SpillBlockReader::open(seg.clone());
        route_segment(&mut reader, try_seed, &mut sub_writer, &mut tracker)?;
        if !tracker.has_multiple_keys() {
            return Err(StreamError::MemoryBudgetExceeded);
        }
        if tracker.non_empty_parts() > 1 {
            return Ok((sub_writer.finish()?, try_seed, try_depth));
        }
        if try_depth >= MAX_SPILL_RECURSION_DEPTH {
            return Err(StreamError::MemoryBudgetExceeded);
        }
        try_seed += 1;
        try_depth += 1;
    }
}

/// Output of [`repartition_paired_segments`]: `(sub_segments_a, sub_segments_b, next_seed, next_depth)`.
pub(crate) type PairedRepartition = (Vec<Option<SpillSegment>>, Vec<Option<SpillSegment>>, u64, usize);

/// Repartition a pair of aligned spilled segments `(optional_side, primary_side)` (such as
/// `(emitted_keys, candidate_rows)` in `BatchDistinct` or `(right_counts, left_rows)` in
/// `BatchSetFilter`) with single-key skew fast-fail and hash-collision seed retries.
pub(crate) fn repartition_paired_segments<F1, F2>(
    side_a: Option<SpillSegment>,
    side_b: SpillSegment,
    seed: u64,
    depth: usize,
    memory: &MemoryTracker,
    mut route_a: F1,
    mut route_b: F2,
) -> StreamResult<PairedRepartition>
where
    F1: FnMut(&mut SpillBlockReader, u64, &mut PartitionedSpillWriter, &mut RepartitionKeyTracker) -> StreamResult<()>,
    F2: FnMut(&mut SpillBlockReader, u64, &mut PartitionedSpillWriter, &mut RepartitionKeyTracker) -> StreamResult<()>,
{
    if depth >= MAX_SPILL_RECURSION_DEPTH {
        return Err(StreamError::MemoryBudgetExceeded);
    }
    let (sub_parts, flush_bytes) = choose_hash_partitions(memory.limit());
    let mut try_seed = seed + 1;
    let mut try_depth = depth + 1;
    loop {
        let mut writer_a = PartitionedSpillWriter::create(memory, sub_parts, flush_bytes)?;
        let mut writer_b = PartitionedSpillWriter::create(memory, sub_parts, flush_bytes)?;
        let mut tracker = RepartitionKeyTracker::new(sub_parts);
        if let Some(ref seg_a) = side_a {
            let mut reader_a = SpillBlockReader::open(seg_a.clone());
            route_a(&mut reader_a, try_seed, &mut writer_a, &mut tracker)?;
        }
        {
            let mut reader_b = SpillBlockReader::open(side_b.clone());
            route_b(&mut reader_b, try_seed, &mut writer_b, &mut tracker)?;
        }
        if !tracker.has_multiple_keys() {
            return Err(StreamError::MemoryBudgetExceeded);
        }
        if tracker.non_empty_parts() > 1 {
            return Ok((writer_a.finish()?, writer_b.finish()?, try_seed, try_depth));
        }
        if try_depth >= MAX_SPILL_RECURSION_DEPTH {
            return Err(StreamError::MemoryBudgetExceeded);
        }
        try_seed += 1;
        try_depth += 1;
    }
}
