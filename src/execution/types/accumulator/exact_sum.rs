//! Exact, order-independent IEEE-754 binary64 summation (`ExactFloatSum`) and compact
//! `SumState` (`Empty`, `IntOnly`, `FloatSingle`, `FloatPair`, `FloatExact`).
//!
//! Matches `ExactSum` and `exactSumOps` in `lean/Logq/Aggregate.lean`: every finite `f64`
//! and `i128` is represented in exact integer multiples of `2^-1074` (the smallest binary64
//! subnormal), while non-finite flags (`+Inf`, `-Inf`, `NaN`) and signed-zero tracking
//! (`all_neg_zero`) form a commutative, associative monoid. Finalization rounds the exact
//! real sum to IEEE-754 binary64 round-to-nearest-even (`to_f64`), so `SUM`, `AVG`,
//! `SUM(DISTINCT)`, and `AVG(DISTINCT)` produce bit-identical answers regardless of row
//! order, thread count, chunk boundaries, or spill partitions.

use crate::common::types::Value;
use crate::execution::types::{AggregateError, AggregateResult, cardinality_value};
use ordered_float::OrderedFloat;

/// 36 × 64 = 2,304-bit signed two's-complement integer in units of `2^-1074`.
///
/// Binary64 finite values span bits `0..=2097` (`2^-1074` to `(2^53 - 1) * 2^971`),
/// leaving 206 bits of headroom above `f64::MAX` (enough to sum > 2^200 copies of
/// `f64::MAX` without overflow).
const NUM_LIMBS: usize = 36;
/// Bit index representing `2^0 = 1` in units of `2^-1074` (`16 * 64 + 50 = 1074`).
const INT_BIT_OFFSET: usize = 1074;

/// Maximum magnitude for inline `two_sum` fast paths (`FloatSingle` / `FloatPair`).
/// Well below `f64::MAX` (~1.797e308) so `a + b` cannot overflow during `two_sum`.
const SAFE_TWO_SUM_BOUND: f64 = 1e290;

const FLAG_POS_INF: u8 = 1 << 0;
const FLAG_NEG_INF: u8 = 1 << 1;
const FLAG_NAN: u8 = 1 << 2;
const FLAG_ALL_NEG_ZERO: u8 = 1 << 3;

/// Exact fixed-point Kulisch superaccumulator for IEEE-754 binary64 values and integers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ExactFloatSum {
    limbs: [u64; NUM_LIMBS],
    flags: u8,
}

impl ExactFloatSum {
    /// Additive identity: exact 0 with `all_neg_zero = true` so `zero + (-0.0) = -0.0`
    /// and `zero + (+0.0) = +0.0`.
    pub(crate) fn zero() -> Self {
        Self {
            limbs: [0; NUM_LIMBS],
            flags: FLAG_ALL_NEG_ZERO,
        }
    }

    pub(crate) fn from_f64(v: f64) -> Self {
        let mut s = Self::zero();
        s.add_f64(v);
        s
    }

    pub(crate) fn from_i128(v: i128) -> Self {
        let mut s = Self::zero();
        s.add_i128(v);
        s
    }

    #[inline]
    fn add_u64_shifted(&mut self, neg: bool, val: u64, shift: usize) {
        if val == 0 {
            return;
        }
        let idx = shift / 64;
        let off = shift % 64;
        let lo = val << off;
        let hi = if off == 0 { 0 } else { val >> (64 - off) };
        if !neg {
            let (s0, c0) = self.limbs[idx].overflowing_add(lo);
            self.limbs[idx] = s0;
            let mut carry = u64::from(c0);
            if idx + 1 < NUM_LIMBS {
                let (s1, c1) = self.limbs[idx + 1].overflowing_add(hi);
                let (s2, c2) = s1.overflowing_add(carry);
                self.limbs[idx + 1] = s2;
                carry = u64::from(c1) + u64::from(c2);
                let mut i = idx + 2;
                while carry != 0 && i < NUM_LIMBS {
                    let (s, c) = self.limbs[i].overflowing_add(carry);
                    self.limbs[i] = s;
                    carry = u64::from(c);
                    i += 1;
                }
            }
        } else {
            let (d0, b0) = self.limbs[idx].overflowing_sub(lo);
            self.limbs[idx] = d0;
            let mut borrow = u64::from(b0);
            if idx + 1 < NUM_LIMBS {
                let (d1, b1) = self.limbs[idx + 1].overflowing_sub(hi);
                let (d2, b2) = d1.overflowing_sub(borrow);
                self.limbs[idx + 1] = d2;
                borrow = u64::from(b1) + u64::from(b2);
                let mut i = idx + 2;
                while borrow != 0 && i < NUM_LIMBS {
                    let (d, b) = self.limbs[i].overflowing_sub(borrow);
                    self.limbs[i] = d;
                    borrow = u64::from(b);
                    i += 1;
                }
            }
        }
    }

    #[inline]
    pub(crate) fn add_f64(&mut self, v: f64) {
        let bits = v.to_bits();
        let sign = (bits >> 63) != 0;
        let exp = ((bits >> 52) & 0x7ff) as usize;
        let frac = bits & ((1u64 << 52) - 1);
        if exp == 0x7ff {
            self.flags &= !FLAG_ALL_NEG_ZERO;
            if frac != 0 {
                self.flags |= FLAG_NAN;
            } else if sign {
                self.flags |= FLAG_NEG_INF;
            } else {
                self.flags |= FLAG_POS_INF;
            }
            return;
        }
        if exp == 0 && frac == 0 {
            if !sign {
                self.flags &= !FLAG_ALL_NEG_ZERO;
            }
            return;
        }
        self.flags &= !FLAG_ALL_NEG_ZERO;
        let (sig, shift) = if exp == 0 {
            (frac, 0)
        } else {
            ((1u64 << 52) | frac, exp - 1)
        };
        self.add_u64_shifted(sign, sig, shift);
    }

    #[inline]
    pub(crate) fn add_i128(&mut self, v: i128) {
        self.flags &= !FLAG_ALL_NEG_ZERO;
        if v == 0 {
            return;
        }
        let neg = v < 0;
        let mag = v.unsigned_abs();
        let lo = mag as u64;
        let hi = (mag >> 64) as u64;
        self.add_u64_shifted(neg, lo, INT_BIT_OFFSET);
        if hi != 0 {
            self.add_u64_shifted(neg, hi, INT_BIT_OFFSET + 64);
        }
    }

    pub(crate) fn merge_from(&mut self, other: &Self) {
        let inf_nan = (self.flags | other.flags) & (FLAG_POS_INF | FLAG_NEG_INF | FLAG_NAN);
        let all_neg_zero = (self.flags & other.flags) & FLAG_ALL_NEG_ZERO;
        self.flags = inf_nan | all_neg_zero;
        let mut carry = 0u128;
        for i in 0..NUM_LIMBS {
            let sum = u128::from(self.limbs[i]) + u128::from(other.limbs[i]) + carry;
            self.limbs[i] = sum as u64;
            carry = sum >> 64;
        }
    }

    /// Round the exact mathematical sum to IEEE-754 binary64 round-to-nearest-even.
    pub(crate) fn to_f64(&self) -> f64 {
        if (self.flags & FLAG_NAN) != 0 || ((self.flags & FLAG_POS_INF) != 0 && (self.flags & FLAG_NEG_INF) != 0) {
            return f64::NAN;
        }
        if (self.flags & FLAG_POS_INF) != 0 {
            return f64::INFINITY;
        }
        if (self.flags & FLAG_NEG_INF) != 0 {
            return f64::NEG_INFINITY;
        }

        let neg = (self.limbs[NUM_LIMBS - 1] >> 63) != 0;
        let mut mag = self.limbs;
        if neg {
            let mut carry = 1u64;
            for limb in &mut mag {
                let (s, c) = (!*limb).overflowing_add(carry);
                *limb = s;
                carry = u64::from(c);
            }
        }

        let Some(top) = (0..NUM_LIMBS).rev().find(|&i| mag[i] != 0) else {
            return if (self.flags & FLAG_ALL_NEG_ZERO) != 0 {
                -0.0
            } else {
                0.0
            };
        };

        let msb = top * 64 + (63 - mag[top].leading_zeros() as usize);
        if msb < 52 {
            return f64::from_bits((u64::from(neg) << 63) | mag[0]);
        }

        let mut shift = msb - 52;
        let li = shift / 64;
        let bo = shift % 64;
        let mut sig = if bo == 0 {
            mag[li]
        } else {
            (mag[li] >> bo) | (mag.get(li + 1).copied().unwrap_or(0) << (64 - bo))
        };
        debug_assert!(((1u64 << 52)..(1u64 << 53)).contains(&sig));

        if shift > 0 {
            let half_pos = shift - 1;
            let half_bit = ((mag[half_pos / 64] >> (half_pos % 64)) & 1) != 0;
            if half_bit {
                let sticky = any_bit_below(&mag, half_pos);
                if sticky || (sig & 1) != 0 {
                    sig += 1;
                    if sig == (1u64 << 53) {
                        sig >>= 1;
                        shift += 1;
                    }
                }
            }
        }

        let exp_bits = shift + 1;
        if exp_bits >= 0x7ff {
            return if neg { f64::NEG_INFINITY } else { f64::INFINITY };
        }
        let bits = (u64::from(neg) << 63) | ((exp_bits as u64) << 52) | (sig & ((1u64 << 52) - 1));
        f64::from_bits(bits)
    }

    pub(crate) fn encode_spill(&self, out: &mut Vec<u8>) {
        out.push(self.flags);
        let neg = (self.limbs[NUM_LIMBS - 1] >> 63) != 0;
        let fill = if neg { u64::MAX } else { 0 };
        let mut active = NUM_LIMBS;
        while active > 0 && self.limbs[active - 1] == fill {
            active -= 1;
        }
        out.push(u8::from(neg));
        out.push(active as u8);
        for &limb in &self.limbs[..active] {
            out.extend_from_slice(&limb.to_le_bytes());
        }
    }

    pub(crate) fn decode_spill(reader: &mut crate::execution::spill::SpillBlockReader) -> std::io::Result<Self> {
        use crate::execution::spill::corrupt;
        let flags = reader.byte()?;
        let neg = match reader.byte()? {
            0 => false,
            1 => true,
            _ => return Err(corrupt("ExactFloatSum sign")),
        };
        let active = reader.byte()? as usize;
        if active > NUM_LIMBS {
            return Err(corrupt("ExactFloatSum limb count"));
        }
        let fill = if neg { u64::MAX } else { 0 };
        let mut limbs = [fill; NUM_LIMBS];
        for limb in limbs.iter_mut().take(active) {
            *limb = u64::from_le_bytes(reader.fixed()?);
        }
        Ok(Self { limbs, flags })
    }
}

#[inline]
fn any_bit_below(mag: &[u64; NUM_LIMBS], bit_pos: usize) -> bool {
    let limb = bit_pos / 64;
    let rem = bit_pos % 64;
    if rem > 0 && (mag[limb] & ((1u64 << rem) - 1)) != 0 {
        return true;
    }
    mag[..limb].iter().any(|&w| w != 0)
}

#[inline]
fn two_sum(a: f64, b: f64) -> (f64, f64) {
    let s = a + b;
    let v = s - a;
    let e = (a - (s - v)) + (b - v);
    (s, e)
}

/// Exact integer / order-independent IEEE-754 binary64 sum accumulator state, matching
/// `SumState ExactSum` in `lean/Logq/Aggregate.lean`.
///
/// The `i128` integer total is stored as two 64-bit limbs and the common float fast paths
/// (`FloatSingle`, `FloatPair`) stay inline at 24 bytes total so `AccumulatorState` stays
/// compact (`<= 40` bytes) with zero heap allocation unless 3+ non-overlapping float terms
/// or extreme/non-finite floats require `Box<ExactFloatSum>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SumState {
    Empty,
    IntOnly(u64, u64),
    FloatSingle(OrderedFloat<f64>),
    /// Exact non-overlapping `two_sum` pair `(hi, lo)` where `lo != 0.0`,
    /// `|hi| <= SAFE_TWO_SUM_BOUND`, `rn(hi + lo) == hi`, and at least one non-zero value
    /// has been accumulated (`all_neg_zero == false`).
    FloatPair(OrderedFloat<f64>, OrderedFloat<f64>),
    FloatExact(Box<ExactFloatSum>),
}

impl SumState {
    #[inline]
    pub(crate) fn from_i128(v: i128) -> Self {
        let bits = v as u128;
        Self::IntOnly(bits as u64, (bits >> 64) as u64)
    }

    #[inline]
    pub(crate) fn int_total(lo: u64, hi: u64) -> i128 {
        ((u128::from(hi) << 64) | u128::from(lo)) as i128
    }

    #[inline]
    pub(crate) fn is_int_compatible(&self) -> bool {
        matches!(self, Self::Empty | Self::IntOnly(..))
    }

    #[inline]
    pub(crate) fn estimated_payload_bytes(&self) -> usize {
        match self {
            Self::FloatExact(_) => std::mem::size_of::<ExactFloatSum>(),
            _ => 0,
        }
    }

    fn promote_to_exact(&mut self) -> &mut ExactFloatSum {
        let prev = std::mem::replace(self, Self::Empty);
        let acc = match prev {
            Self::Empty => Box::new(ExactFloatSum::zero()),
            Self::IntOnly(lo, hi) => Box::new(ExactFloatSum::from_i128(Self::int_total(lo, hi))),
            Self::FloatSingle(f) => Box::new(ExactFloatSum::from_f64(f.into_inner())),
            Self::FloatPair(hi, lo) => {
                let mut acc = ExactFloatSum::from_f64(hi.into_inner());
                acc.add_f64(lo.into_inner());
                Box::new(acc)
            }
            Self::FloatExact(acc) => acc,
        };
        *self = Self::FloatExact(acc);
        let Self::FloatExact(acc) = self else { unreachable!() };
        acc
    }

    #[inline]
    pub(crate) fn add_int(&mut self, v: i64) -> AggregateResult<()> {
        self.add_int_i128(i128::from(v))
    }

    #[inline]
    pub(crate) fn add_int_i128(&mut self, v: i128) -> AggregateResult<()> {
        match self {
            Self::Empty => *self = Self::from_i128(v),
            Self::IntOnly(lo, hi) => {
                let total = Self::int_total(*lo, *hi)
                    .checked_add(v)
                    .ok_or(AggregateError::NumericOverflow)?;
                *self = Self::from_i128(total);
            }
            Self::FloatSingle(_) | Self::FloatPair(..) => {
                if (-(1i128 << 53)..=(1i128 << 53)).contains(&v) {
                    self.add_f64(v as f64);
                } else {
                    self.promote_to_exact().add_i128(v);
                }
            }
            Self::FloatExact(acc) => acc.add_i128(v),
        }
        Ok(())
    }

    #[inline]
    pub(crate) fn add_f64(&mut self, v: f64) {
        match self {
            Self::Empty => {
                if v.is_finite() && v.abs() <= SAFE_TWO_SUM_BOUND {
                    *self = Self::FloatSingle(OrderedFloat(v));
                } else {
                    *self = Self::FloatExact(Box::new(ExactFloatSum::from_f64(v)));
                }
            }
            Self::IntOnly(lo, hi) => {
                let total = Self::int_total(*lo, *hi);
                if (-(1i128 << 53)..=(1i128 << 53)).contains(&total) && v.is_finite() && v.abs() <= SAFE_TWO_SUM_BOUND {
                    *self = Self::FloatSingle(OrderedFloat(total as f64));
                    self.add_f64(v);
                } else {
                    let mut acc = ExactFloatSum::from_i128(total);
                    acc.add_f64(v);
                    *self = Self::FloatExact(Box::new(acc));
                }
            }
            Self::FloatSingle(a) => {
                let a_val = a.into_inner();
                if v.is_finite() && v.abs() <= SAFE_TWO_SUM_BOUND {
                    let (s, e) = two_sum(a_val, v);
                    if s.abs() <= SAFE_TWO_SUM_BOUND {
                        if e == 0.0 {
                            *self = Self::FloatSingle(OrderedFloat(s));
                        } else {
                            *self = Self::FloatPair(OrderedFloat(s), OrderedFloat(e));
                        }
                        return;
                    }
                }
                self.promote_to_exact().add_f64(v);
            }
            Self::FloatPair(hi, lo) => {
                let hi_val = hi.into_inner();
                let lo_val = lo.into_inner();
                if v.is_finite() && v.abs() <= SAFE_TWO_SUM_BOUND {
                    let (s1, e1) = two_sum(lo_val, v);
                    if e1 == 0.0 {
                        let (s2, e2) = two_sum(hi_val, s1);
                        if s2.abs() <= SAFE_TWO_SUM_BOUND {
                            if e2 == 0.0 {
                                // At least one non-zero value entered `FloatPair`, so exact 0 is +0.0.
                                *self = Self::FloatSingle(OrderedFloat(if s2 == 0.0 { 0.0 } else { s2 }));
                            } else {
                                *self = Self::FloatPair(OrderedFloat(s2), OrderedFloat(e2));
                            }
                            return;
                        }
                    }
                }
                self.promote_to_exact().add_f64(v);
            }
            Self::FloatExact(acc) => acc.add_f64(v),
        }
    }

    pub(crate) fn merge_ref(&mut self, other: &Self) -> AggregateResult<()> {
        match (&*self, other) {
            (_, Self::Empty) => return Ok(()),
            (Self::Empty, other) => {
                *self = other.clone();
                return Ok(());
            }
            (Self::IntOnly(a_lo, a_hi), Self::IntOnly(b_lo, b_hi)) => {
                let total = Self::int_total(*a_lo, *a_hi)
                    .checked_add(Self::int_total(*b_lo, *b_hi))
                    .ok_or(AggregateError::NumericOverflow)?;
                *self = Self::from_i128(total);
                return Ok(());
            }
            _ => {}
        }
        match other {
            Self::Empty => {}
            Self::IntOnly(b_lo, b_hi) => {
                self.add_int_i128(Self::int_total(*b_lo, *b_hi))?;
            }
            Self::FloatSingle(b) => {
                self.add_f64(b.into_inner());
            }
            Self::FloatPair(b_hi, b_lo) => {
                self.add_f64(b_hi.into_inner());
                self.add_f64(b_lo.into_inner());
            }
            Self::FloatExact(b_acc) => {
                self.promote_to_exact().merge_from(b_acc);
            }
        }
        Ok(())
    }

    #[inline]
    pub(crate) fn merge(&mut self, other: Self) -> AggregateResult<()> {
        if matches!(other, Self::Empty) {
            return Ok(());
        }
        if matches!(self, Self::Empty) {
            *self = other;
            return Ok(());
        }
        self.merge_ref(&other)
    }

    /// Exact round-to-nearest-even `f64` representation of the accumulated sum (for `AVG` and float `SUM`).
    #[inline]
    pub(crate) fn to_f64(&self) -> f64 {
        match self {
            Self::Empty => 0.0,
            Self::IntOnly(lo, hi) => Self::int_total(*lo, *hi) as f64,
            Self::FloatSingle(f) => f.into_inner(),
            Self::FloatPair(hi, _) => hi.into_inner(),
            Self::FloatExact(acc) => acc.to_f64(),
        }
    }

    #[inline]
    pub(crate) fn finalize(&self) -> AggregateResult<Value> {
        match self {
            Self::Empty => Ok(Value::Null),
            Self::IntOnly(lo, hi) => i64::try_from(Self::int_total(*lo, *hi))
                .map(Value::Int)
                .map_err(|_| AggregateError::NumericOverflow),
            Self::FloatSingle(total) => Ok(Value::Float(*total)),
            Self::FloatPair(hi, _) => Ok(Value::Float(*hi)),
            Self::FloatExact(acc) => Ok(Value::Float(OrderedFloat(acc.to_f64()))),
        }
    }

    #[inline]
    pub(crate) fn finalize_avg(&self, count: u64) -> AggregateResult<Value> {
        if count == 0 {
            return Ok(Value::Null);
        }
        let Value::Int(checked_count) = cardinality_value(count)? else {
            unreachable!("checked cardinality is Int64");
        };
        Ok(Value::Float(OrderedFloat(self.to_f64() / checked_count as f64)))
    }

    #[inline]
    pub(crate) fn validate_finalize(&self) -> AggregateResult<()> {
        match self {
            Self::IntOnly(lo, hi) => i64::try_from(Self::int_total(*lo, *hi))
                .map(|_| ())
                .map_err(|_| AggregateError::NumericOverflow),
            Self::Empty | Self::FloatSingle(_) | Self::FloatPair(..) | Self::FloatExact(_) => Ok(()),
        }
    }

    pub(crate) fn encode_spill(&self, out: &mut Vec<u8>) {
        match self {
            Self::Empty => out.push(0),
            Self::IntOnly(lo, hi) => {
                out.push(1);
                out.extend_from_slice(&lo.to_le_bytes());
                out.extend_from_slice(&hi.to_le_bytes());
            }
            Self::FloatSingle(f) => {
                out.push(2);
                out.extend_from_slice(&f.into_inner().to_bits().to_le_bytes());
            }
            Self::FloatPair(hi, lo) => {
                out.push(3);
                out.extend_from_slice(&hi.into_inner().to_bits().to_le_bytes());
                out.extend_from_slice(&lo.into_inner().to_bits().to_le_bytes());
            }
            Self::FloatExact(acc) => {
                out.push(4);
                acc.encode_spill(out);
            }
        }
    }

    pub(crate) fn decode_spill(reader: &mut crate::execution::spill::SpillBlockReader) -> std::io::Result<Self> {
        use crate::execution::spill::corrupt;
        match reader.byte()? {
            0 => Ok(Self::Empty),
            1 => {
                let lo = u64::from_le_bytes(reader.fixed()?);
                let hi = u64::from_le_bytes(reader.fixed()?);
                Ok(Self::IntOnly(lo, hi))
            }
            2 => Ok(Self::FloatSingle(OrderedFloat(f64::from_bits(u64::from_le_bytes(
                reader.fixed()?,
            ))))),
            3 => {
                let hi = f64::from_bits(u64::from_le_bytes(reader.fixed()?));
                let lo = f64::from_bits(u64::from_le_bytes(reader.fixed()?));
                Ok(Self::FloatPair(OrderedFloat(hi), OrderedFloat(lo)))
            }
            4 => Ok(Self::FloatExact(Box::new(ExactFloatSum::decode_spill(reader)?))),
            _ => Err(corrupt("SumState tag")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_sum_round_trips_special_and_subnormal_values() {
        let cases = [
            0.0,
            -0.0,
            1.0,
            -1.0,
            f64::MIN_POSITIVE,
            -f64::MIN_POSITIVE,
            f64::from_bits(1), // smallest subnormal 2^-1074
            f64::from_bits((1u64 << 63) | 1),
            f64::from_bits((1u64 << 52) - 1), // largest subnormal
            f64::MAX,
            f64::MIN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            1e100,
            -1e100,
            1e-300,
            -1e-300,
        ];
        for v in cases {
            let acc = ExactFloatSum::from_f64(v);
            assert_eq!(acc.to_f64().to_bits(), v.to_bits(), "round-trip failed for {v:e}");
        }
        assert!(ExactFloatSum::from_f64(f64::NAN).to_f64().is_nan());
    }

    #[test]
    fn exact_sum_is_order_independent_and_handles_cancellation_and_overflow() {
        let vals = [1.0, 1e100, -1e100, 4.0, 0.5, 1e-100, -1e-100];
        let mut fwd = SumState::Empty;
        for &v in &vals {
            fwd.add_f64(v);
        }
        let mut rev = SumState::Empty;
        for &v in vals.iter().rev() {
            rev.add_f64(v);
        }
        assert_eq!(fwd.to_f64(), 5.5);
        assert_eq!(rev.to_f64(), 5.5);

        // 1e308 + 1e308 - 1e308 = 1e308 (no spurious overflow)
        let mut huge = SumState::Empty;
        huge.add_f64(1e308);
        huge.add_f64(1e308);
        huge.add_f64(-1e308);
        assert_eq!(huge.to_f64(), 1e308);

        // 1e308 + 1e308 overflows to +inf
        let mut ov = SumState::Empty;
        ov.add_f64(1e308);
        ov.add_f64(1e308);
        assert_eq!(ov.to_f64(), f64::INFINITY);

        // Signed zero semantics
        let mut neg_zeros = SumState::Empty;
        neg_zeros.add_f64(-0.0);
        neg_zeros.add_f64(-0.0);
        assert_eq!(neg_zeros.to_f64().to_bits(), (-0.0f64).to_bits());

        neg_zeros.add_f64(0.0);
        assert_eq!(neg_zeros.to_f64().to_bits(), 0.0f64.to_bits());

        // Tie-to-even rounding: 1.0 + 2^-53 + 2^-1074 rounds up; 1.0 + 2^-53 ties to even (1.0).
        let mut tie_even = SumState::Empty;
        tie_even.add_f64(1.0);
        tie_even.add_f64(f64::from_bits(0x3ca0_0000_0000_0000)); // 2^-53
        assert_eq!(tie_even.to_f64(), 1.0);

        tie_even.add_f64(f64::from_bits(1)); // + 2^-1074 -> strictly above midpoint
        assert_eq!(tie_even.to_f64().to_bits(), 1.0f64.to_bits() + 1);

        // Odd significand tie rounds up: (1.0 + 2^-52) + 2^-53 -> 1.0 + 2*2^-52
        let mut tie_odd = SumState::Empty;
        tie_odd.add_f64(f64::from_bits(1.0f64.to_bits() + 1));
        tie_odd.add_f64(f64::from_bits(0x3ca0_0000_0000_0000));
        assert_eq!(tie_odd.to_f64().to_bits(), 1.0f64.to_bits() + 2);
    }

    #[test]
    fn exact_sum_spill_round_trips_negative_and_positive() {
        let mut s = SumState::Empty;
        s.add_f64(-1e308);
        s.add_f64(-1e308);
        s.add_f64(1e-300);
        s.add_int_i128(9_007_199_254_740_993).unwrap();
        let mut buf = Vec::new();
        s.encode_spill(&mut buf);
        let mut writer = crate::execution::spill::SpillBlockWriter::create(
            &crate::execution::memory::MemoryTracker::default(),
            4096,
        )
        .unwrap();
        writer.buf().extend_from_slice(&buf);
        let seg = writer.finish().unwrap().unwrap();
        let mut reader = crate::execution::spill::SpillBlockReader::open(seg);
        let decoded = SumState::decode_spill(&mut reader).unwrap();
        assert_eq!(decoded, s);
        assert_eq!(decoded.to_f64().to_bits(), s.to_f64().to_bits());
    }
}
