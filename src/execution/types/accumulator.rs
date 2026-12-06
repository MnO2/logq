//! `AccumulatorState`: the mergeable per-group state of COUNT/SUM/AVG/MIN/MAX/… shared by
//! the batch GROUP BY and its partial merges; SUM and AVG accumulate exactly or in f64
//! (`lean/Logq/Aggregate.lean`).

use super::*;
use crate::common;
use crate::common::types::Value;
use ordered_float::OrderedFloat;
use pdatastructs::hyperloglog::HyperLogLog;
use tdigest::TDigest;

/// How a given aggregate extracts its input value from each row.
#[derive(Debug, Clone)]
pub(crate) enum ExtractionStrategy {
    /// Evaluate an expression against the row's variables (most aggregates).
    Expression(Expression),
    /// Look up a column by name in the row's variables (PercentileDisc, ApproxPercentile).
    ColumnLookup(String),
    /// Capture the entire record as a Value::Object (GroupAs).
    RecordCapture,
    /// No value needed; just count rows (count(*)).
    None,
}

/// What kind of accumulator to create (no data, just the type tag).
#[derive(Debug, Clone)]
pub(crate) enum AccumulatorKind {
    Count,
    CountStar,
    Sum,
    Avg,
    Min,
    Max,
    First,
    Last,
    GroupAs,
    ApproxCountDistinct,
    PercentileDisc {
        percentile: OrderedFloat<f64>,
        ordering: Ordering,
    },
    ApproxPercentile {
        percentile: OrderedFloat<f64>,
        ordering: Ordering,
    },
}

/// Per-group accumulator state (one per aggregate in the SELECT).
///
/// Comparable value families of `value_less_than` (matching `ValueFamily` in
/// `lean/Logq/Value.lean`, extended with `DateTime` and non-comparable `Other`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ValueFamily {
    Number = 0,
    String = 1,
    Boolean = 2,
    DateTime = 3,
    Other = 4,
}

impl ValueFamily {
    #[inline]
    pub(crate) fn of(v: &Value) -> Self {
        match v {
            Value::Int(_) | Value::Float(_) => Self::Number,
            Value::String(_) => Self::String,
            Value::Boolean(_) => Self::Boolean,
            Value::DateTime(_) => Self::DateTime,
            _ => Self::Other,
        }
    }

    #[inline]
    fn idx(self) -> usize {
        self as usize
    }
}

#[derive(Debug, Clone)]
pub(crate) struct FamilyExtremum {
    first: ValueFamily,
    slots: [Option<Value>; 5],
}

/// Family-partitioned partial state for parallel `MIN` / `MAX`
/// (verified in `lean/Logq/Aggregate.lean`: `ExtremumState.merge_step`,
/// `ExtremumState.finalize_fold_eq_seq`).
///
/// Homogeneous inputs remain inline in `Single(Value)` with zero heap allocation
/// and keep `size_of::<AccumulatorState>() <= 40`. Only a group that observes values
/// from multiple type families promotes to `Multi(Box<FamilyExtremum>)`.
#[derive(Debug, Clone)]
pub(crate) enum ExtremumState {
    Empty,
    Single(Value),
    Multi(Box<FamilyExtremum>),
}

impl ExtremumState {
    #[inline]
    fn is_strictly_better(candidate: &Value, current: &Value, is_max: bool) -> bool {
        if is_max {
            value_less_than(current, candidate)
        } else {
            value_less_than(candidate, current)
        }
    }

    #[inline]
    fn update_slot(slot: &mut Option<Value>, val: &Value, is_max: bool) {
        match slot {
            None => *slot = Some(val.clone()),
            Some(cur) => {
                if Self::is_strictly_better(val, cur, is_max) {
                    *cur = val.clone();
                }
            }
        }
    }

    #[inline]
    fn merge_slot_owned(earlier: &mut Option<Value>, later: Value, is_max: bool) {
        match earlier {
            None => *earlier = Some(later),
            Some(cur) => {
                if Self::is_strictly_better(&later, cur, is_max) {
                    *cur = later;
                }
            }
        }
    }

    /// Accumulate one non-absent (`val != Null && val != Missing`) value.
    pub(crate) fn accumulate(&mut self, val: &Value, is_max: bool) {
        match self {
            Self::Empty => *self = Self::Single(val.clone()),
            Self::Single(cur) => {
                let cur_fam = ValueFamily::of(cur);
                let val_fam = ValueFamily::of(val);
                if cur_fam == val_fam {
                    if Self::is_strictly_better(val, cur, is_max) {
                        *cur = val.clone();
                    }
                } else {
                    let prev = std::mem::replace(cur, Value::Missing);
                    let mut slots: [Option<Value>; 5] = std::array::from_fn(|_| None);
                    slots[cur_fam.idx()] = Some(prev);
                    slots[val_fam.idx()] = Some(val.clone());
                    *self = Self::Multi(Box::new(FamilyExtremum { first: cur_fam, slots }));
                }
            }
            Self::Multi(multi) => {
                let idx = ValueFamily::of(val).idx();
                Self::update_slot(&mut multi.slots[idx], val, is_max);
            }
        }
    }

    /// Typed fast path for `Int64` columns.
    #[inline]
    pub(crate) fn accumulate_i64(&mut self, v: i64, is_max: bool) {
        match self {
            Self::Empty => *self = Self::Single(Value::Int(v)),
            Self::Single(Value::Int(cur)) => {
                if (is_max && *cur < v) || (!is_max && v < *cur) {
                    *cur = v;
                }
            }
            _ => self.accumulate(&Value::Int(v), is_max),
        }
    }

    /// Typed fast path for `Float64` columns.
    #[inline]
    pub(crate) fn accumulate_f64(&mut self, v: f64, is_max: bool) {
        let f = OrderedFloat(v);
        match self {
            Self::Empty => *self = Self::Single(Value::Float(f)),
            Self::Single(Value::Float(cur)) => {
                if (is_max && *cur < f) || (!is_max && f < *cur) {
                    *cur = f;
                }
            }
            _ => self.accumulate(&Value::Float(f), is_max),
        }
    }

    /// Merge a later chunk's state (`other`) into this earlier chunk's state (`self`).
    pub(crate) fn merge_from(&mut self, other: Self, is_max: bool) {
        match other {
            Self::Empty => {}
            Self::Single(b) => match self {
                Self::Empty => *self = Self::Single(b),
                Self::Single(a) => {
                    let fa = ValueFamily::of(a);
                    let fb = ValueFamily::of(&b);
                    if fa == fb {
                        if Self::is_strictly_better(&b, a, is_max) {
                            *a = b;
                        }
                    } else {
                        let prev = std::mem::replace(a, Value::Missing);
                        let mut slots: [Option<Value>; 5] = std::array::from_fn(|_| None);
                        slots[fa.idx()] = Some(prev);
                        slots[fb.idx()] = Some(b);
                        *self = Self::Multi(Box::new(FamilyExtremum { first: fa, slots }));
                    }
                }
                Self::Multi(ma) => {
                    let idx = ValueFamily::of(&b).idx();
                    Self::merge_slot_owned(&mut ma.slots[idx], b, is_max);
                }
            },
            Self::Multi(mut mb) => match std::mem::replace(self, Self::Empty) {
                Self::Empty => *self = Self::Multi(mb),
                Self::Single(a) => {
                    let fa = ValueFamily::of(&a);
                    let slot = &mut mb.slots[fa.idx()];
                    match slot {
                        None => *slot = Some(a),
                        Some(b) => {
                            if !Self::is_strictly_better(b, &a, is_max) {
                                *b = a;
                            }
                        }
                    }
                    mb.first = fa;
                    *self = Self::Multi(mb);
                }
                Self::Multi(mut ma) => {
                    for (slot_a, slot_b) in ma.slots.iter_mut().zip(mb.slots) {
                        if let Some(b) = slot_b {
                            Self::merge_slot_owned(slot_a, b, is_max);
                        }
                    }
                    *self = Self::Multi(ma);
                }
            },
        }
    }

    #[inline]
    pub(crate) fn finalize_ref(&self) -> Option<&Value> {
        match self {
            Self::Empty => None,
            Self::Single(v) => Some(v),
            Self::Multi(multi) => multi.slots[multi.first.idx()].as_ref(),
        }
    }

    pub(crate) fn finalize(&self) -> Value {
        self.finalize_ref().cloned().unwrap_or(Value::Null)
    }

    pub(crate) fn estimated_payload_bytes(&self) -> usize {
        use crate::execution::memory::estimate_value;
        match self {
            Self::Empty => 0,
            Self::Single(v) => estimate_value(v),
            Self::Multi(multi) => {
                std::mem::size_of::<FamilyExtremum>() + multi.slots.iter().flatten().map(estimate_value).sum::<usize>()
            }
        }
    }
}

/// Exact integer / IEEE 754 binary64 sum accumulator state, matching
/// `SumState` in `lean/Logq/Aggregate.lean`.
///
/// The `i128` integer total is stored as two 64-bit limbs so `SumState` keeps
/// 8-byte alignment and does not inflate `AccumulatorState`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SumState {
    Empty,
    IntOnly(u64, u64),
    Float(OrderedFloat<f64>),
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
    pub(crate) fn add_int(&mut self, v: i64) -> AggregateResult<()> {
        self.add_int_i128(i128::from(v))
    }

    #[inline]
    pub(crate) fn add_int_i128(&mut self, v: i128) -> AggregateResult<()> {
        match *self {
            Self::Empty => *self = Self::from_i128(v),
            Self::IntOnly(lo, hi) => {
                let total = Self::int_total(lo, hi)
                    .checked_add(v)
                    .ok_or(AggregateError::NumericOverflow)?;
                *self = Self::from_i128(total);
            }
            Self::Float(total) => {
                *self = Self::Float(OrderedFloat(total.into_inner() + (v as f64)));
            }
        }
        Ok(())
    }

    #[inline]
    pub(crate) fn add_f64(&mut self, v: f64) {
        match *self {
            Self::Empty => *self = Self::Float(OrderedFloat(v)),
            Self::IntOnly(lo, hi) => {
                let total = Self::int_total(lo, hi) as f64;
                *self = Self::Float(OrderedFloat(total + v));
            }
            Self::Float(total) => {
                *self = Self::Float(OrderedFloat(total.into_inner() + v));
            }
        }
    }

    #[inline]
    pub(crate) fn merge(&mut self, other: Self) -> AggregateResult<()> {
        match (*self, other) {
            (_, Self::Empty) => {}
            (Self::Empty, other) => *self = other,
            (Self::IntOnly(a_lo, a_hi), Self::IntOnly(b_lo, b_hi)) => {
                let total = Self::int_total(a_lo, a_hi)
                    .checked_add(Self::int_total(b_lo, b_hi))
                    .ok_or(AggregateError::NumericOverflow)?;
                *self = Self::from_i128(total);
            }
            (Self::IntOnly(a_lo, a_hi), Self::Float(b)) => {
                let a = Self::int_total(a_lo, a_hi) as f64;
                *self = Self::Float(OrderedFloat(a + b.into_inner()));
            }
            (Self::Float(a), Self::IntOnly(b_lo, b_hi)) => {
                let b = Self::int_total(b_lo, b_hi) as f64;
                *self = Self::Float(OrderedFloat(a.into_inner() + b));
            }
            (Self::Float(a), Self::Float(b)) => {
                *self = Self::Float(OrderedFloat(a.into_inner() + b.into_inner()));
            }
        }
        Ok(())
    }

    #[inline]
    pub(crate) fn finalize(&self) -> AggregateResult<Value> {
        match *self {
            Self::Empty => Ok(Value::Null),
            Self::IntOnly(lo, hi) => i64::try_from(Self::int_total(lo, hi))
                .map(Value::Int)
                .map_err(|_| AggregateError::NumericOverflow),
            Self::Float(total) => Ok(Value::Float(total)),
        }
    }

    #[inline]
    pub(crate) fn validate_finalize(&self) -> AggregateResult<()> {
        match *self {
            Self::IntOnly(lo, hi) => i64::try_from(Self::int_total(lo, hi))
                .map(|_| ())
                .map_err(|_| AggregateError::NumericOverflow),
            Self::Empty | Self::Float(_) => Ok(()),
        }
    }
}

/// Derives `Debug` and `Clone` only.
/// Does NOT derive `PartialEq` or `Eq` because:
///   - `HyperLogLog` (pdatastructs) does not implement `PartialEq`
///   - `TDigest` does not soundly implement `Eq` (NaN in f64 centroids)
#[derive(Debug, Clone)]
pub(crate) enum AccumulatorState {
    Count(u64),
    CountStar(u64),
    Sum(SumState),
    Avg {
        sum: OrderedFloat<f64>,
        count: u64,
    },
    Min(ExtremumState),
    Max(ExtremumState),
    First(Option<Value>),
    Last(Option<Value>),
    GroupAs(Vec<Value>),
    ApproxCountDistinct(HyperLogLog<Value>),
    /// Boxed to keep `AccumulatorState` compact (40 bytes) when `percentile` is `f64`.
    PercentileDisc(Box<PercentileDiscState>),
    /// Boxed: kept inline, the t-digest would more than double the size of every
    /// accumulator, and GROUP BY keeps one accumulator per group and aggregate.
    ApproxPercentile(Box<ApproxPercentileState>),
}

#[derive(Debug, Clone)]
pub(crate) struct PercentileDiscState {
    pub(crate) values: Vec<Value>,
    pub(crate) percentile: OrderedFloat<f64>,
    pub(crate) ordering: Ordering,
}

#[derive(Debug, Clone)]
pub(crate) struct ApproxPercentileState {
    pub(crate) digest: TDigest,
    pub(crate) buffer: Vec<Value>,
    pub(crate) percentile: OrderedFloat<f64>,
    pub(crate) ordering: Ordering,
}

impl AccumulatorState {
    /// Create a fresh accumulator from its kind tag.
    pub(crate) fn new(kind: &AccumulatorKind) -> Self {
        match kind {
            AccumulatorKind::Count => AccumulatorState::Count(0),
            AccumulatorKind::CountStar => AccumulatorState::CountStar(0),
            AccumulatorKind::Sum => AccumulatorState::Sum(SumState::Empty),
            AccumulatorKind::Avg => AccumulatorState::Avg {
                sum: OrderedFloat(0.0),
                count: 0,
            },
            AccumulatorKind::Min => AccumulatorState::Min(ExtremumState::Empty),
            AccumulatorKind::Max => AccumulatorState::Max(ExtremumState::Empty),
            AccumulatorKind::First => AccumulatorState::First(None),
            AccumulatorKind::Last => AccumulatorState::Last(None),
            AccumulatorKind::GroupAs => AccumulatorState::GroupAs(Vec::new()),
            AccumulatorKind::ApproxCountDistinct => AccumulatorState::ApproxCountDistinct(HyperLogLog::new(8)),
            AccumulatorKind::PercentileDisc { percentile, ordering } => {
                AccumulatorState::PercentileDisc(Box::new(PercentileDiscState {
                    values: Vec::new(),
                    percentile: *percentile,
                    ordering: *ordering,
                }))
            }
            AccumulatorKind::ApproxPercentile { percentile, ordering } => {
                AccumulatorState::ApproxPercentile(Box::new(ApproxPercentileState {
                    digest: TDigest::new_with_size(100),
                    buffer: Vec::new(),
                    percentile: *percentile,
                    ordering: *ordering,
                }))
            }
        }
    }

    /// Per-row update with a value.
    ///
    /// Null/Missing policy:
    /// - Value::Missing: always skipped (no-op) for all variants
    /// - Value::Null: skipped except for First/Last/GroupAs, which retain it
    pub(crate) fn accumulate(&mut self, val: &Value) -> AggregateResult<()> {
        // Universal Missing skip
        if matches!(val, Value::Missing) {
            return Ok(());
        }
        if matches!(val, Value::Null)
            && matches!(
                self,
                Self::Min(_) | Self::Max(_) | Self::PercentileDisc(_) | Self::ApproxPercentile(_)
            )
        {
            return Ok(());
        }
        match self {
            AccumulatorState::Count(count) => {
                if !matches!(val, Value::Null) {
                    *count = count.checked_add(1).ok_or(AggregateError::CardinalityOverflow)?;
                }
            }
            AccumulatorState::Sum(state) => {
                if matches!(val, Value::Null) {
                    return Ok(());
                }
                match val {
                    Value::Int(i) => state.add_int(*i)?,
                    Value::Float(f) => state.add_f64(f.into_inner()),
                    _ => return Err(AggregateError::InvalidType),
                }
            }
            AccumulatorState::Avg { sum, count } => {
                if matches!(val, Value::Null) {
                    return Ok(());
                }
                let fval: f64 = match val {
                    Value::Int(i) => *i as f64,
                    Value::Float(f) => f.into_inner(),
                    _ => return Err(AggregateError::InvalidType),
                };
                *sum += fval;
                *count = count.checked_add(1).ok_or(AggregateError::CardinalityOverflow)?;
            }
            AccumulatorState::Min(ext) => {
                ext.accumulate(val, false);
            }
            AccumulatorState::Max(ext) => {
                ext.accumulate(val, true);
            }
            AccumulatorState::First(slot) => {
                if slot.is_none() {
                    *slot = Some(val.clone());
                }
            }
            AccumulatorState::Last(slot) => {
                *slot = Some(val.clone());
            }
            AccumulatorState::GroupAs(vals) => {
                vals.push(val.clone());
            }
            AccumulatorState::ApproxCountDistinct(hll) => {
                if !matches!(val, Value::Null) {
                    hll.add(val);
                }
            }
            AccumulatorState::PercentileDisc(state) => {
                state.values.push(val.clone());
            }
            AccumulatorState::ApproxPercentile(state) => {
                let ApproxPercentileState { digest, buffer, .. } = state.as_mut();
                if !matches!(val, Value::Int(_) | Value::Float(_)) {
                    return Err(AggregateError::InvalidType);
                }
                buffer.push(val.clone());
                if buffer.len() >= 10000 {
                    let mut fvec = Vec::new();
                    for v in buffer.iter() {
                        match v {
                            Value::Float(f) => fvec.push(f.into_inner()),
                            Value::Int(i) => fvec.push(*i as f64),
                            _ => return Err(AggregateError::InvalidType),
                        }
                    }
                    *digest = digest.merge_unsorted(fvec);
                    buffer.clear();
                }
            }
            AccumulatorState::CountStar(_) => {
                unreachable!("CountStar should use accumulate_row()");
            }
        }
        Ok(())
    }

    /// Per-row update with no value (for count(*) only).
    pub(crate) fn accumulate_row(&mut self) -> AggregateResult<()> {
        match self {
            AccumulatorState::CountStar(count) => {
                *count = count.checked_add(1).ok_or(AggregateError::CardinalityOverflow)?;
                Ok(())
            }
            _ => unreachable!("accumulate_row called on non-CountStar"),
        }
    }

    /// Produce the output value for emission.
    ///
    /// Takes `&mut self` because `ApproxPercentile` must flush its internal
    /// buffer into the TDigest before computing the quantile.
    pub(crate) fn finalize(&mut self) -> AggregateResult<Value> {
        match self {
            AccumulatorState::Count(c) | AccumulatorState::CountStar(c) => cardinality_value(*c),
            AccumulatorState::Sum(state) => state.finalize(),
            AccumulatorState::Avg { sum, count } => {
                if *count == 0 {
                    return Ok(Value::Null);
                }
                let Value::Int(checked_count) = cardinality_value(*count)? else {
                    unreachable!("checked cardinality is Int64");
                };
                Ok(Value::Float(OrderedFloat(sum.into_inner() / checked_count as f64)))
            }
            AccumulatorState::Min(ext) | AccumulatorState::Max(ext) => Ok(ext.finalize()),
            AccumulatorState::First(v) | AccumulatorState::Last(v) => Ok(v.clone().unwrap_or(Value::Null)),
            AccumulatorState::GroupAs(vals) => Ok(Value::Array(vals.clone())),
            AccumulatorState::ApproxCountDistinct(hll) => cardinality_value(hll.count()),
            AccumulatorState::PercentileDisc(state) => {
                let PercentileDiscState {
                    values,
                    percentile,
                    ordering,
                } = state.as_mut();
                validate_percentile(percentile.into_inner())?;
                if values.is_empty() {
                    return Ok(Value::Null);
                }
                values.sort_by(|a, b| value_cmp(a, b, ordering));
                let idx = discrete_percentile_index(values.len(), percentile.into_inner());
                Ok(values[idx].clone())
            }
            AccumulatorState::ApproxPercentile(state) => {
                let ApproxPercentileState {
                    digest,
                    buffer,
                    percentile,
                    ordering,
                } = state.as_mut();
                validate_percentile(percentile.into_inner())?;
                if buffer.is_empty() && digest.count() <= f64::EPSILON {
                    return Ok(Value::Null);
                }
                // Flush remaining buffer
                if !buffer.is_empty() {
                    let mut fvec = Vec::new();
                    for v in buffer.iter() {
                        match v {
                            Value::Float(f) => fvec.push(f.into_inner()),
                            Value::Int(i) => fvec.push(*i as f64),
                            _ => return Err(AggregateError::InvalidType),
                        }
                    }
                    *digest = digest.merge_unsorted(fvec);
                    buffer.clear();
                }
                let mut f64_pct = percentile.into_inner();
                if *ordering == Ordering::Desc {
                    f64_pct = 1.0 - f64_pct;
                }
                let result = digest.estimate_quantile(f64_pct);
                Ok(Value::Float(OrderedFloat(result)))
            }
        }
    }

    /// Whether this accumulator's finalized value can be validated, compared, and materialized
    /// from `&self` with zero intermediate heap allocations.
    #[inline]
    pub(crate) fn supports_borrowed_compare(&self) -> bool {
        matches!(
            self,
            AccumulatorState::Count(_)
                | AccumulatorState::CountStar(_)
                | AccumulatorState::Sum(_)
                | AccumulatorState::Avg { .. }
                | AccumulatorState::Min(_)
                | AccumulatorState::Max(_)
                | AccumulatorState::First(_)
                | AccumulatorState::Last(_)
        )
    }

    /// Validate that finalizing this accumulator cannot fail (e.g. `i64` cardinality overflow
    /// on `COUNT`/`AVG` or `i64` range overflow on integer-only `SUM`), so fused Top-N pruning
    /// preserves the exact error behavior of full output.
    #[inline]
    pub(crate) fn validate_finalize(&self) -> AggregateResult<()> {
        match self {
            AccumulatorState::Count(c) | AccumulatorState::CountStar(c) => cardinality_value(*c).map(|_| ()),
            AccumulatorState::Sum(state) => state.validate_finalize(),
            AccumulatorState::Avg { count, .. } => cardinality_value(*count).map(|_| ()),
            AccumulatorState::Min(_)
            | AccumulatorState::Max(_)
            | AccumulatorState::First(_)
            | AccumulatorState::Last(_) => Ok(()),
            _ => Err(AggregateError::InvalidType),
        }
    }

    /// Compare this accumulator's finalized value against `other` with zero heap allocations.
    /// Caller must verify `self.supports_borrowed_compare()`.
    #[inline]
    pub(crate) fn compare_finalized(&self, other: &Value) -> AggregateResult<std::cmp::Ordering> {
        use crate::execution::prefix_sort::compare_values;
        match self {
            AccumulatorState::Count(c) | AccumulatorState::CountStar(c) => {
                let val = cardinality_value(*c)?;
                Ok(compare_values(&val, other))
            }
            AccumulatorState::Sum(state) => {
                let val = state.finalize()?;
                Ok(compare_values(&val, other))
            }
            AccumulatorState::Avg { sum, count } => {
                let val = if *count == 0 {
                    Value::Null
                } else {
                    let Value::Int(checked_count) = cardinality_value(*count)? else {
                        unreachable!("checked cardinality is Int64");
                    };
                    Value::Float(OrderedFloat(sum.into_inner() / checked_count as f64))
                };
                Ok(compare_values(&val, other))
            }
            AccumulatorState::Min(ext) | AccumulatorState::Max(ext) => {
                Ok(compare_values(ext.finalize_ref().unwrap_or(&Value::Null), other))
            }
            AccumulatorState::First(v) | AccumulatorState::Last(v) => {
                Ok(compare_values(v.as_ref().unwrap_or(&Value::Null), other))
            }
            _ => unreachable!("compare_finalized requires supports_borrowed_compare()"),
        }
    }

    /// Finalize an immutable mergeable accumulator without cloning its internal container.
    /// Caller must verify `self.supports_borrowed_compare()`.
    #[inline]
    pub(crate) fn finalize_immutable(&self) -> AggregateResult<Value> {
        match self {
            AccumulatorState::Count(c) | AccumulatorState::CountStar(c) => cardinality_value(*c),
            AccumulatorState::Sum(state) => state.finalize(),
            AccumulatorState::Avg { sum, count } => {
                if *count == 0 {
                    Ok(Value::Null)
                } else {
                    let Value::Int(checked_count) = cardinality_value(*count)? else {
                        unreachable!("checked cardinality is Int64");
                    };
                    Ok(Value::Float(OrderedFloat(sum.into_inner() / checked_count as f64)))
                }
            }
            AccumulatorState::Min(ext) | AccumulatorState::Max(ext) => Ok(ext.finalize()),
            AccumulatorState::First(v) | AccumulatorState::Last(v) => Ok(v.clone().unwrap_or(Value::Null)),
            _ => unreachable!("finalize_immutable requires supports_borrowed_compare()"),
        }
    }

    /// Merge another accumulator's state into this one.
    /// Used to combine partial aggregations from adjacent parallel chunks.
    /// `self` is from the earlier chunk, `other` is from the later chunk.
    #[cfg(test)]
    pub(crate) fn merge(&mut self, other: &AccumulatorState) {
        match (self, other) {
            (AccumulatorState::Count(a), AccumulatorState::Count(b)) => *a = a.saturating_add(*b),
            (AccumulatorState::CountStar(a), AccumulatorState::CountStar(b)) => *a = a.saturating_add(*b),
            (AccumulatorState::Sum(a), AccumulatorState::Sum(b)) => {
                let _ = a.merge(*b);
            }
            (
                AccumulatorState::Avg {
                    sum: a_sum,
                    count: a_count,
                },
                AccumulatorState::Avg {
                    sum: b_sum,
                    count: b_count,
                },
            ) => {
                *a_sum = OrderedFloat(a_sum.0 + b_sum.0);
                *a_count = a_count.saturating_add(*b_count);
            }
            (AccumulatorState::Min(a), AccumulatorState::Min(b)) => {
                a.merge_from(b.clone(), false);
            }
            (AccumulatorState::Max(a), AccumulatorState::Max(b)) => {
                a.merge_from(b.clone(), true);
            }
            (AccumulatorState::First(a), AccumulatorState::First(b)) => {
                if a.is_none() {
                    *a = b.clone();
                }
            }
            (AccumulatorState::Last(a), AccumulatorState::Last(b)) => {
                if b.is_some() {
                    *a = b.clone();
                }
            }
            (AccumulatorState::GroupAs(a_vals), AccumulatorState::GroupAs(b_vals)) => {
                a_vals.extend(b_vals.iter().cloned());
            }
            (AccumulatorState::ApproxCountDistinct(a), AccumulatorState::ApproxCountDistinct(b)) => {
                a.merge(b);
            }
            (AccumulatorState::PercentileDisc(a), AccumulatorState::PercentileDisc(b)) => {
                a.values.extend(b.values.iter().cloned());
            }
            (AccumulatorState::ApproxPercentile(a), AccumulatorState::ApproxPercentile(b)) => {
                let ApproxPercentileState {
                    digest: a_digest,
                    buffer: a_buf,
                    ..
                } = a.as_mut();
                let ApproxPercentileState {
                    digest: b_digest,
                    buffer: b_buf,
                    ..
                } = b.as_ref();
                // Flush a's buffer
                if !a_buf.is_empty() {
                    let mut a_values: Vec<f64> = a_buf
                        .drain(..)
                        .filter_map(|v| match v {
                            Value::Float(f) => Some(f.0),
                            Value::Int(i) => Some(i as f64),
                            _ => None,
                        })
                        .collect();
                    if !a_values.is_empty() {
                        a_values.sort_by(|x, y| x.partial_cmp(y).unwrap_or(std::cmp::Ordering::Equal));
                        *a_digest = TDigest::merge_digests(vec![
                            a_digest.clone(),
                            TDigest::new_with_size(100).merge_sorted(a_values),
                        ]);
                    }
                }
                // Flush b's buffer and merge
                let b_flushed = if !b_buf.is_empty() {
                    let mut b_values: Vec<f64> = b_buf
                        .iter()
                        .filter_map(|v| match v {
                            Value::Float(f) => Some(f.0),
                            Value::Int(i) => Some(*i as f64),
                            _ => None,
                        })
                        .collect();
                    if !b_values.is_empty() {
                        b_values.sort_by(|x, y| x.partial_cmp(y).unwrap_or(std::cmp::Ordering::Equal));
                        TDigest::merge_digests(vec![
                            b_digest.clone(),
                            TDigest::new_with_size(100).merge_sorted(b_values),
                        ])
                    } else {
                        b_digest.clone()
                    }
                } else {
                    b_digest.clone()
                };
                *a_digest = TDigest::merge_digests(vec![a_digest.clone(), b_flushed]);
            }
            _ => {
                panic!("mismatched accumulator types in merge");
            }
        }
    }
}

/// All aggregate state for a single group.
#[derive(Debug, Clone)]
pub(crate) struct GroupState {
    pub(crate) accumulators: Vec<AccumulatorState>,
}

impl GroupState {
    pub(crate) fn new(defs: &[AggregateDef]) -> Self {
        GroupState {
            accumulators: defs.iter().map(|d| AccumulatorState::new(&d.kind)).collect(),
        }
    }

    /// Merge another GroupState into this one, element-wise.
    /// `self` is from the earlier chunk, `other` is from the later chunk.
    #[cfg(test)]
    pub(crate) fn merge(&mut self, other: &GroupState) {
        assert_eq!(self.accumulators.len(), other.accumulators.len());
        for (a, b) in self.accumulators.iter_mut().zip(other.accumulators.iter()) {
            a.merge(b);
        }
    }
}

/// Definition of one aggregate (built once in GroupByStream::new).
#[derive(Debug, Clone)]
pub(crate) struct AggregateDef {
    pub(crate) kind: AccumulatorKind,
    pub(crate) extraction: ExtractionStrategy,
    pub(crate) name: Option<String>,
}

impl AggregateDef {
    pub(crate) fn from_named_aggregate(na: &NamedAggregate) -> Self {
        let (kind, extraction) = match &na.aggregate {
            Aggregate::Count(_, Named::Star) => (AccumulatorKind::CountStar, ExtractionStrategy::None),
            Aggregate::Count(_, Named::Expression(expr, _)) => {
                (AccumulatorKind::Count, ExtractionStrategy::Expression(expr.clone()))
            }
            Aggregate::Sum(_, Named::Expression(expr, _)) => {
                (AccumulatorKind::Sum, ExtractionStrategy::Expression(expr.clone()))
            }
            Aggregate::Avg(_, Named::Expression(expr, _)) => {
                (AccumulatorKind::Avg, ExtractionStrategy::Expression(expr.clone()))
            }
            Aggregate::Min(_, Named::Expression(expr, _)) => {
                (AccumulatorKind::Min, ExtractionStrategy::Expression(expr.clone()))
            }
            Aggregate::Max(_, Named::Expression(expr, _)) => {
                (AccumulatorKind::Max, ExtractionStrategy::Expression(expr.clone()))
            }
            Aggregate::First(_, Named::Expression(expr, _)) => {
                (AccumulatorKind::First, ExtractionStrategy::Expression(expr.clone()))
            }
            Aggregate::Last(_, Named::Expression(expr, _)) => {
                (AccumulatorKind::Last, ExtractionStrategy::Expression(expr.clone()))
            }
            Aggregate::ApproxCountDistinct(_, Named::Expression(expr, _)) => (
                AccumulatorKind::ApproxCountDistinct,
                ExtractionStrategy::Expression(expr.clone()),
            ),
            Aggregate::GroupAs(_, _) => (AccumulatorKind::GroupAs, ExtractionStrategy::RecordCapture),
            Aggregate::PercentileDisc(agg, col_name) => (
                AccumulatorKind::PercentileDisc {
                    percentile: agg.percentile,
                    ordering: agg.ordering,
                },
                ExtractionStrategy::ColumnLookup(col_name.clone()),
            ),
            Aggregate::ApproxPercentile(agg, col_name) => (
                AccumulatorKind::ApproxPercentile {
                    percentile: agg.percentile,
                    ordering: agg.ordering,
                },
                ExtractionStrategy::ColumnLookup(col_name.clone()),
            ),
            _ => unreachable!("Star variant not valid for non-Count aggregates"),
        };
        AggregateDef {
            kind,
            extraction,
            name: na.name_opt.clone(),
        }
    }
}

/// Returns true if `a < b` for comparable Value types.
/// Used by Min/Max accumulators.
pub(crate) fn value_less_than(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Int(i1), Value::Int(i2)) => i1 < i2,
        (Value::Float(f1), Value::Float(f2)) => f1 < f2,
        (Value::Int(i), Value::Float(f)) => common::types::cmp_i64_f64(*i, f.into_inner()).is_lt(),
        (Value::Float(f), Value::Int(i)) => common::types::cmp_i64_f64(*i, f.into_inner()).is_gt(),
        (Value::String(s1), Value::String(s2)) => s1 < s2,
        (Value::DateTime(d1), Value::DateTime(d2)) => d1 < d2,
        (Value::Boolean(b1), Value::Boolean(b2)) => !b1 & b2,
        _ => false,
    }
}

/// Compare two Values with a given ordering direction.
/// Used by PercentileDisc finalize for sorting.
pub(crate) fn value_cmp(a: &Value, b: &Value, ordering: &Ordering) -> std::cmp::Ordering {
    let base = crate::execution::prefix_sort::compare_values(a, b);
    match ordering {
        Ordering::Asc => base,
        Ordering::Desc => base.reverse(),
    }
}
