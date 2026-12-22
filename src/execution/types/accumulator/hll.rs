//! Fixed-size HyperLogLog sketch (`p = 8`, `m = 256` registers) for `APPROX_COUNT_DISTINCT`.
//!
//! Uses Rust's fixed-key `DefaultHasher` (SipHash-1-3 with key `(0, 0)` within a given binary
//! and Rust std version) over `Value`'s canonical `Hash` implementation, so:
//! - Equivalent numeric values (`Int(1)` and `Float(1.0)`, `0` and `-0.0`) map to the same hash.
//! - Register-wise `max` merges are commutative, associative, and idempotent across parallel
//!   workers and spilled hash partitions, producing bit-for-bit identical estimates regardless
//!   of thread count or `--max-memory` spill.
//! - `size_of::<HllState>() == 8` bytes (`Box<[u8; 256]>`), keeping `AccumulatorState <= 40`
//!   bytes with an exact 256-byte heap payload per group and trivial lossless spill encoding.

use crate::common::types::Value;
use crate::execution::spill::{SpillBlockReader, corrupt};
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::io;

const PRECISION: u32 = 8;
const NUM_REGISTERS: usize = 1 << PRECISION;
/// Maximum valid register rank: `64 - PRECISION + 1` (with sentinel bit at bit `PRECISION - 1`).
const MAX_RHO: u8 = (64 - PRECISION + 1) as u8;
const ALPHA_M: f64 = 0.7213 / (1.0 + 1.079 / (NUM_REGISTERS as f64));

const fn build_pow2_neg_table() -> [f64; 65] {
    let mut table = [0.0f64; 65];
    let mut r = 0usize;
    while r <= 64 {
        // Exact IEEE 754 binary64 encoding of 2^(-r) for 0 <= r <= 64.
        table[r] = f64::from_bits((1023u64 - r as u64) << 52);
        r += 1;
    }
    table
}

const POW2_NEG: [f64; 65] = build_pow2_neg_table();

/// Compact 256-register HyperLogLog sketch over canonical [`Value`] hashes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HllState {
    regs: Box<[u8; NUM_REGISTERS]>,
}

impl HllState {
    pub(crate) fn new() -> Self {
        Self {
            regs: Box::new([0u8; NUM_REGISTERS]),
        }
    }

    #[inline]
    pub(crate) fn add(&mut self, value: &Value) {
        let mut hasher = DefaultHasher::new();
        value.hash(&mut hasher);
        let h = hasher.finish();
        let idx = (h >> (64 - PRECISION)) as usize;
        // Shift off the index bits and place a sentinel 1-bit immediately below the remaining
        // `64 - PRECISION` value bits so `leading_zeros() + 1` lies strictly in `1..=MAX_RHO`.
        let w = (h << PRECISION) | (1u64 << (PRECISION - 1));
        let rho = (w.leading_zeros() + 1) as u8;
        if rho > self.regs[idx] {
            self.regs[idx] = rho;
        }
    }

    #[inline]
    pub(crate) fn merge(&mut self, other: &Self) {
        for (a, &b) in self.regs.iter_mut().zip(other.regs.iter()) {
            if b > *a {
                *a = b;
            }
        }
    }

    pub(crate) fn count(&self) -> u64 {
        let mut inv_sum = 0.0f64;
        let mut zeros = 0u32;
        for &r in self.regs.iter() {
            inv_sum += POW2_NEG[usize::from(r)];
            zeros += u32::from(r == 0);
        }
        let m = NUM_REGISTERS as f64;
        let raw = ALPHA_M * m * m / inv_sum;
        let est = if raw <= 2.5 * m && zeros > 0 {
            m * (m / f64::from(zeros)).ln()
        } else {
            raw
        };
        est.round() as u64
    }

    #[inline]
    pub(crate) fn estimated_payload_bytes(&self) -> usize {
        NUM_REGISTERS
    }

    pub(crate) fn encode_spill(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.regs[..]);
    }

    pub(crate) fn decode_spill(reader: &mut SpillBlockReader) -> io::Result<Self> {
        let regs: [u8; NUM_REGISTERS] = reader.fixed()?;
        if regs.iter().any(|&r| r > MAX_RHO) {
            return Err(corrupt("HllState register"));
        }
        Ok(Self { regs: Box::new(regs) })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution::spill::SpillBlockWriter;
    use ordered_float::OrderedFloat;

    #[test]
    fn hll_empty_small_and_canonical_numeric_equality() {
        let mut hll = HllState::new();
        assert_eq!(hll.count(), 0);

        hll.add(&Value::Int(1));
        hll.add(&Value::Float(OrderedFloat(1.0)));
        assert_eq!(hll.count(), 1, "Int(1) and Float(1.0) must hash identically");

        hll.add(&Value::Int(0));
        hll.add(&Value::Float(OrderedFloat(-0.0)));
        assert_eq!(hll.count(), 2, "Int(0) and Float(-0.0) must hash identically");
    }

    #[test]
    fn hll_merge_and_spill_round_trip_are_bit_identical() {
        let mut whole = HllState::new();
        let mut left = HllState::new();
        let mut right = HllState::new();
        for i in 0..5_000i64 {
            let v = Value::Int(i);
            whole.add(&v);
            if i % 2 == 0 {
                left.add(&v);
            } else {
                right.add(&v);
            }
        }
        // Spill both halves, decode, merge, and compare register-for-register against `whole`.
        let mut writer = SpillBlockWriter::create(&crate::execution::memory::MemoryTracker::default(), 4096).unwrap();
        left.encode_spill(writer.buf());
        right.encode_spill(writer.buf());
        let seg = writer.finish().unwrap().unwrap();
        let mut reader = SpillBlockReader::open(seg);
        let mut dec_left = HllState::decode_spill(&mut reader).unwrap();
        let dec_right = HllState::decode_spill(&mut reader).unwrap();
        assert!(reader.is_exhausted());

        dec_left.merge(&dec_right);
        assert_eq!(dec_left, whole);
        assert_eq!(dec_left.count(), whole.count());
        // Relative error for m = 256 (standard error ~6.5%) should stay comfortably within ±20%.
        let est = whole.count();
        assert!(
            (4_000..=6_000).contains(&est),
            "unexpected HLL estimate for 5000: {est}"
        );
    }

    #[test]
    fn hll_decode_rejects_corrupt_register() {
        let mut writer = SpillBlockWriter::create(&crate::execution::memory::MemoryTracker::default(), 4096).unwrap();
        let mut bad = [0u8; NUM_REGISTERS];
        bad[17] = MAX_RHO + 1;
        writer.buf().extend_from_slice(&bad);
        let seg = writer.finish().unwrap().unwrap();
        let mut reader = SpillBlockReader::open(seg);
        assert!(HllState::decode_spill(&mut reader).is_err());
    }
}
