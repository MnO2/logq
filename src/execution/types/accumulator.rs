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
    CountDistinct,
    SumDistinct,
    AvgDistinct,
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

    #[inline]
    fn from_u8(tag: u8) -> std::io::Result<Self> {
        match tag {
            0 => Ok(Self::Number),
            1 => Ok(Self::String),
            2 => Ok(Self::Boolean),
            3 => Ok(Self::DateTime),
            4 => Ok(Self::Other),
            _ => Err(crate::execution::spill::corrupt("ValueFamily tag")),
        }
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

    pub(crate) fn encode_spill(&self, out: &mut Vec<u8>) {
        use crate::execution::spill::encode_value;
        match self {
            Self::Empty => out.push(0),
            Self::Single(v) => {
                out.push(1);
                encode_value(v, out);
            }
            Self::Multi(multi) => {
                out.push(2);
                out.push(multi.first as u8);
                for slot in &multi.slots {
                    match slot {
                        None => out.push(0),
                        Some(v) => {
                            out.push(1);
                            encode_value(v, out);
                        }
                    }
                }
            }
        }
    }

    pub(crate) fn decode_spill(reader: &mut crate::execution::spill::SpillBlockReader) -> std::io::Result<Self> {
        use crate::execution::spill::corrupt;
        match reader.byte()? {
            0 => Ok(Self::Empty),
            1 => Ok(Self::Single(reader.value()?)),
            2 => {
                let first = ValueFamily::from_u8(reader.byte()?)?;
                let mut slots: [Option<Value>; 5] = std::array::from_fn(|_| None);
                for slot in &mut slots {
                    match reader.byte()? {
                        0 => *slot = None,
                        1 => *slot = Some(reader.value()?),
                        _ => return Err(corrupt("ExtremumState slot tag")),
                    }
                }
                Ok(Self::Multi(Box::new(FamilyExtremum { first, slots })))
            }
            _ => Err(corrupt("ExtremumState tag")),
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

    pub(crate) fn encode_spill(&self, out: &mut Vec<u8>) {
        match *self {
            Self::Empty => out.push(0),
            Self::IntOnly(lo, hi) => {
                out.push(1);
                out.extend_from_slice(&lo.to_le_bytes());
                out.extend_from_slice(&hi.to_le_bytes());
            }
            Self::Float(f) => {
                out.push(2);
                out.extend_from_slice(&f.into_inner().to_bits().to_le_bytes());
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
            2 => Ok(Self::Float(OrderedFloat(f64::from_bits(u64::from_le_bytes(
                reader.fixed()?,
            ))))),
            _ => Err(corrupt("SumState tag")),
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
    /// Boxed to keep `AccumulatorState` compact (<= 40 bytes).
    CountDistinct(Box<DistinctKeySet>),
    SumDistinct(Box<DistinctNumState>),
    AvgDistinct(Box<DistinctNumState>),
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

/// Canonical deduplication key matching `group_key::encode_value` and `Logq.gkey`:
/// integral floats (including `-0.0` and `0.0`) share `Int(i64)` with exact integers,
/// non-integral floats use canonical NaN bits, and complex types use `group_key` bytes.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum DistinctKey {
    Int(i64),
    Float(u64),
    Bool(bool),
    Str(Box<str>),
    Bytes(Box<[u8]>),
}

impl DistinctKey {
    fn from_value(val: &Value) -> Self {
        match val {
            Value::Int(i) => Self::Int(*i),
            Value::Float(f) => match common::types::f64_to_exact_i64(f.0) {
                Some(i) => Self::Int(i),
                None => Self::Float(common::types::canonical_f64_bits(f.0)),
            },
            Value::Boolean(b) => Self::Bool(*b),
            Value::String(s) => Self::Str(s.as_str().into()),
            _ => {
                let mut buf = Vec::new();
                crate::execution::group_key::encode_value(val, &mut buf);
                Self::Bytes(buf.into_boxed_slice())
            }
        }
    }

    fn extra_bytes(&self) -> usize {
        match self {
            Self::Str(s) => s.len(),
            Self::Bytes(b) => b.len(),
            Self::Int(_) | Self::Float(_) | Self::Bool(_) => 0,
        }
    }
}

#[derive(Debug, Clone)]
enum DistinctKeySetInner {
    Empty,
    Int(hashbrown::HashSet<i64>),
    Str(hashbrown::HashSet<Box<str>>),
    Generic(hashbrown::HashSet<DistinctKey>),
}

/// Exact deduplication set for `COUNT(DISTINCT expr)` (`Acc.countDistinct` in
/// `lean/Logq/Aggregate.lean`). Homogeneous integer and string columns stay in
/// specialized `HashSet<i64>` / `HashSet<Box<str>>` (zero per-row allocation on
/// duplicate hits), promoting transparently to `Generic` on mixed types.
#[derive(Debug, Clone)]
pub(crate) struct DistinctKeySet {
    inner: DistinctKeySetInner,
    extra_bytes: usize,
}

impl DistinctKeySet {
    pub(crate) fn new() -> Self {
        Self {
            inner: DistinctKeySetInner::Empty,
            extra_bytes: 0,
        }
    }

    fn promote_to_generic(&mut self) {
        let prev = std::mem::replace(&mut self.inner, DistinctKeySetInner::Empty);
        let set: hashbrown::HashSet<DistinctKey> = match prev {
            DistinctKeySetInner::Empty => hashbrown::HashSet::new(),
            DistinctKeySetInner::Int(s) => s.into_iter().map(DistinctKey::Int).collect(),
            DistinctKeySetInner::Str(s) => s.into_iter().map(DistinctKey::Str).collect(),
            DistinctKeySetInner::Generic(s) => s,
        };
        self.inner = DistinctKeySetInner::Generic(set);
    }

    #[inline]
    pub(crate) fn insert_i64(&mut self, i: i64) {
        match &mut self.inner {
            DistinctKeySetInner::Empty => {
                let mut set = hashbrown::HashSet::new();
                set.insert(i);
                self.inner = DistinctKeySetInner::Int(set);
            }
            DistinctKeySetInner::Int(set) => {
                set.insert(i);
            }
            DistinctKeySetInner::Str(_) => {
                self.promote_to_generic();
                if let DistinctKeySetInner::Generic(set) = &mut self.inner {
                    set.insert(DistinctKey::Int(i));
                }
            }
            DistinctKeySetInner::Generic(set) => {
                set.insert(DistinctKey::Int(i));
            }
        }
    }

    #[inline]
    pub(crate) fn insert_f64(&mut self, f: f64) {
        if let Some(i) = common::types::f64_to_exact_i64(f) {
            self.insert_i64(i);
            return;
        }
        let bits = common::types::canonical_f64_bits(f);
        if !matches!(self.inner, DistinctKeySetInner::Generic(_)) {
            self.promote_to_generic();
        }
        if let DistinctKeySetInner::Generic(set) = &mut self.inner {
            set.insert(DistinctKey::Float(bits));
        }
    }

    #[inline]
    pub(crate) fn insert_str(&mut self, s: &str) {
        match &mut self.inner {
            DistinctKeySetInner::Empty => {
                let mut set = hashbrown::HashSet::new();
                let owned: Box<str> = s.into();
                self.extra_bytes = self.extra_bytes.saturating_add(owned.len());
                set.insert(owned);
                self.inner = DistinctKeySetInner::Str(set);
            }
            DistinctKeySetInner::Str(set) => {
                if !set.contains(s) {
                    let owned: Box<str> = s.into();
                    self.extra_bytes = self.extra_bytes.saturating_add(owned.len());
                    set.insert(owned);
                }
            }
            DistinctKeySetInner::Int(_) => {
                self.promote_to_generic();
                self.insert_generic(DistinctKey::Str(s.into()));
            }
            DistinctKeySetInner::Generic(_) => {
                self.insert_generic(DistinctKey::Str(s.into()));
            }
        }
    }

    fn insert_generic(&mut self, key: DistinctKey) {
        if !matches!(self.inner, DistinctKeySetInner::Generic(_)) {
            self.promote_to_generic();
        }
        if let DistinctKeySetInner::Generic(set) = &mut self.inner {
            let extra = key.extra_bytes();
            if set.insert(key) {
                self.extra_bytes = self.extra_bytes.saturating_add(extra);
            }
        }
    }

    pub(crate) fn insert_value(&mut self, val: &Value) {
        match val {
            Value::Int(i) => self.insert_i64(*i),
            Value::Float(f) => self.insert_f64(f.0),
            Value::String(s) => self.insert_str(s.as_str()),
            _ => self.insert_generic(DistinctKey::from_value(val)),
        }
    }

    pub(crate) fn merge_from(&mut self, other: Self) {
        if matches!(other.inner, DistinctKeySetInner::Empty) {
            return;
        }
        if matches!(self.inner, DistinctKeySetInner::Empty) {
            *self = other;
            return;
        }
        match (&mut self.inner, other.inner) {
            (DistinctKeySetInner::Int(a), DistinctKeySetInner::Int(mut b)) => {
                if b.len() > a.len() {
                    std::mem::swap(a, &mut b);
                }
                a.extend(b);
            }
            (DistinctKeySetInner::Str(a), DistinctKeySetInner::Str(mut b)) => {
                if b.len() > a.len() {
                    std::mem::swap(a, &mut b);
                    self.extra_bytes = other.extra_bytes;
                }
                for s in b {
                    let len = s.len();
                    if a.insert(s) {
                        self.extra_bytes = self.extra_bytes.saturating_add(len);
                    }
                }
            }
            (_, other_inner) => {
                self.promote_to_generic();
                let DistinctKeySetInner::Generic(a) = &mut self.inner else {
                    unreachable!();
                };
                match other_inner {
                    DistinctKeySetInner::Empty => {}
                    DistinctKeySetInner::Int(b) => {
                        for i in b {
                            a.insert(DistinctKey::Int(i));
                        }
                    }
                    DistinctKeySetInner::Str(b) => {
                        for s in b {
                            let len = s.len();
                            if a.insert(DistinctKey::Str(s)) {
                                self.extra_bytes = self.extra_bytes.saturating_add(len);
                            }
                        }
                    }
                    DistinctKeySetInner::Generic(mut b) => {
                        if b.len() > a.len() {
                            std::mem::swap(a, &mut b);
                            self.extra_bytes = other.extra_bytes;
                        }
                        for key in b {
                            let extra = key.extra_bytes();
                            if a.insert(key) {
                                self.extra_bytes = self.extra_bytes.saturating_add(extra);
                            }
                        }
                    }
                }
            }
        }
    }

    #[inline]
    pub(crate) fn len(&self) -> usize {
        match &self.inner {
            DistinctKeySetInner::Empty => 0,
            DistinctKeySetInner::Int(s) => s.len(),
            DistinctKeySetInner::Str(s) => s.len(),
            DistinctKeySetInner::Generic(s) => s.len(),
        }
    }

    #[inline]
    pub(crate) fn estimated_payload_bytes(&self) -> usize {
        use std::mem::size_of;
        let table_bytes = match &self.inner {
            DistinctKeySetInner::Empty => 0,
            DistinctKeySetInner::Int(s) => s.capacity() * (size_of::<i64>() + 1),
            DistinctKeySetInner::Str(s) => s.capacity() * (size_of::<Box<str>>() + 1),
            DistinctKeySetInner::Generic(s) => s.capacity() * (size_of::<DistinctKey>() + 1),
        };
        size_of::<Self>() + table_bytes + self.extra_bytes
    }

    pub(crate) fn encode_spill(&self, out: &mut Vec<u8>) {
        use crate::execution::spill::{put_bytes, put_len};
        match &self.inner {
            DistinctKeySetInner::Empty => out.push(0),
            DistinctKeySetInner::Int(s) => {
                out.push(1);
                put_len(out, s.len());
                for &i in s {
                    out.extend_from_slice(&i.to_le_bytes());
                }
            }
            DistinctKeySetInner::Str(s) => {
                out.push(2);
                put_len(out, s.len());
                for st in s {
                    put_bytes(out, st.as_bytes());
                }
            }
            DistinctKeySetInner::Generic(s) => {
                out.push(3);
                put_len(out, s.len());
                for key in s {
                    match key {
                        DistinctKey::Int(i) => {
                            out.push(0);
                            out.extend_from_slice(&i.to_le_bytes());
                        }
                        DistinctKey::Float(bits) => {
                            out.push(1);
                            out.extend_from_slice(&bits.to_le_bytes());
                        }
                        DistinctKey::Bool(b) => {
                            out.push(2);
                            out.push(u8::from(*b));
                        }
                        DistinctKey::Str(st) => {
                            out.push(3);
                            put_bytes(out, st.as_bytes());
                        }
                        DistinctKey::Bytes(bytes) => {
                            out.push(4);
                            put_bytes(out, bytes);
                        }
                    }
                }
            }
        }
    }

    pub(crate) fn decode_spill(reader: &mut crate::execution::spill::SpillBlockReader) -> std::io::Result<Self> {
        use crate::execution::spill::corrupt;
        match reader.byte()? {
            0 => Ok(Self::new()),
            1 => {
                let n = reader.len()?;
                let mut set = hashbrown::HashSet::with_capacity(n);
                for _ in 0..n {
                    set.insert(i64::from_le_bytes(reader.fixed()?));
                }
                Ok(Self {
                    inner: DistinctKeySetInner::Int(set),
                    extra_bytes: 0,
                })
            }
            2 => {
                let n = reader.len()?;
                let mut set = hashbrown::HashSet::with_capacity(n);
                let mut extra_bytes: usize = 0;
                for _ in 0..n {
                    let s: Box<str> = reader.string()?.into_boxed_str();
                    extra_bytes = extra_bytes.saturating_add(s.len());
                    set.insert(s);
                }
                Ok(Self {
                    inner: DistinctKeySetInner::Str(set),
                    extra_bytes,
                })
            }
            3 => {
                let n = reader.len()?;
                let mut set = hashbrown::HashSet::with_capacity(n);
                let mut extra_bytes: usize = 0;
                for _ in 0..n {
                    let key = match reader.byte()? {
                        0 => DistinctKey::Int(i64::from_le_bytes(reader.fixed()?)),
                        1 => DistinctKey::Float(u64::from_le_bytes(reader.fixed()?)),
                        2 => DistinctKey::Bool(reader.byte()? != 0),
                        3 => DistinctKey::Str(reader.string()?.into_boxed_str()),
                        4 => DistinctKey::Bytes(reader.bytes()?.into_boxed_slice()),
                        _ => return Err(corrupt("DistinctKey tag")),
                    };
                    extra_bytes = extra_bytes.saturating_add(key.extra_bytes());
                    set.insert(key);
                }
                Ok(Self {
                    inner: DistinctKeySetInner::Generic(set),
                    extra_bytes,
                })
            }
            _ => Err(corrupt("DistinctKeySet tag")),
        }
    }
}

/// Canonical numeric deduplication key matching `Logq.gkey` (`Int` and integral `Float` share
/// `Int(i64)`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum NumDistinctKey {
    Int(i64),
    Float(u64),
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum DistinctNumVal {
    Int(i64),
    Float(f64),
}

/// Exact deduplication state for `SUM(DISTINCT expr)` and `AVG(DISTINCT expr)`
/// (`Acc.sumDistinct` / `Acc.avgDistinct` in `lean/Logq/Aggregate.lean`).
/// Preserves exact first-occurrence order across parallel chunk merges so even IEEE-754 float
/// summation agrees bit-for-bit between row, batch, and parallel pipelines.
#[derive(Debug, Clone)]
pub(crate) struct DistinctNumState {
    seen: hashbrown::HashSet<NumDistinctKey>,
    values: Vec<DistinctNumVal>,
}

impl DistinctNumState {
    pub(crate) fn new() -> Self {
        Self {
            seen: hashbrown::HashSet::new(),
            values: Vec::new(),
        }
    }

    #[inline]
    pub(crate) fn insert_i64(&mut self, i: i64) {
        if self.seen.insert(NumDistinctKey::Int(i)) {
            self.values.push(DistinctNumVal::Int(i));
        }
    }

    #[inline]
    pub(crate) fn insert_f64(&mut self, f: f64) {
        let key = match common::types::f64_to_exact_i64(f) {
            Some(i) => NumDistinctKey::Int(i),
            None => NumDistinctKey::Float(common::types::canonical_f64_bits(f)),
        };
        if self.seen.insert(key) {
            self.values.push(DistinctNumVal::Float(f));
        }
    }

    pub(crate) fn insert_value(&mut self, val: &Value) -> AggregateResult<()> {
        match val {
            Value::Int(i) => {
                self.insert_i64(*i);
                Ok(())
            }
            Value::Float(f) => {
                self.insert_f64(f.0);
                Ok(())
            }
            _ => Err(AggregateError::InvalidType),
        }
    }

    /// Merge a later chunk's state into this earlier chunk's state, preserving exact
    /// first-occurrence order (`insertDistinctVal_mergeDistinctVals` in `lean/Logq/Aggregate.lean`).
    pub(crate) fn merge_from(&mut self, other: Self) {
        for val in other.values {
            match val {
                DistinctNumVal::Int(i) => self.insert_i64(i),
                DistinctNumVal::Float(f) => self.insert_f64(f),
            }
        }
    }

    pub(crate) fn finalize_sum(&self) -> AggregateResult<Value> {
        let mut sum = SumState::Empty;
        for &val in &self.values {
            match val {
                DistinctNumVal::Int(i) => sum.add_int(i)?,
                DistinctNumVal::Float(f) => sum.add_f64(f),
            }
        }
        sum.finalize()
    }

    pub(crate) fn finalize_avg(&self) -> AggregateResult<Value> {
        if self.values.is_empty() {
            return Ok(Value::Null);
        }
        let mut total = 0.0f64;
        for &val in &self.values {
            match val {
                DistinctNumVal::Int(i) => total += i as f64,
                DistinctNumVal::Float(f) => total += f,
            }
        }
        let Value::Int(checked_count) = cardinality_value(self.values.len())? else {
            unreachable!("checked cardinality is Int64");
        };
        Ok(Value::Float(OrderedFloat(total / checked_count as f64)))
    }

    #[inline]
    pub(crate) fn estimated_payload_bytes(&self) -> usize {
        use std::mem::size_of;
        size_of::<Self>()
            + self.seen.capacity() * (size_of::<NumDistinctKey>() + 1)
            + self.values.capacity() * size_of::<DistinctNumVal>()
    }

    pub(crate) fn encode_spill(&self, out: &mut Vec<u8>) {
        use crate::execution::spill::put_len;
        put_len(out, self.values.len());
        for &val in &self.values {
            match val {
                DistinctNumVal::Int(i) => {
                    out.push(0);
                    out.extend_from_slice(&i.to_le_bytes());
                }
                DistinctNumVal::Float(f) => {
                    out.push(1);
                    out.extend_from_slice(&f.to_bits().to_le_bytes());
                }
            }
        }
    }

    pub(crate) fn decode_spill(reader: &mut crate::execution::spill::SpillBlockReader) -> std::io::Result<Self> {
        use crate::execution::spill::corrupt;
        let n = reader.len()?;
        let mut state = Self {
            seen: hashbrown::HashSet::with_capacity(n),
            values: Vec::with_capacity(n),
        };
        for _ in 0..n {
            match reader.byte()? {
                0 => state.insert_i64(i64::from_le_bytes(reader.fixed()?)),
                1 => state.insert_f64(f64::from_bits(u64::from_le_bytes(reader.fixed()?))),
                _ => return Err(corrupt("DistinctNumVal tag")),
            }
        }
        Ok(state)
    }
}

impl AccumulatorState {
    /// Whether this accumulator kind supports lossless partitioned hash spill to disk.
    pub(crate) fn supports_spill(kind: &AccumulatorKind) -> bool {
        !matches!(
            kind,
            AccumulatorKind::ApproxCountDistinct | AccumulatorKind::ApproxPercentile { .. }
        )
    }

    /// Losslessly serialize a partial accumulator state into a compressed spill partition.
    pub(crate) fn encode_spill(&self, out: &mut Vec<u8>) {
        use crate::execution::spill::{encode_value, put_len};
        match self {
            AccumulatorState::Count(c) => {
                out.push(0);
                out.extend_from_slice(&c.to_le_bytes());
            }
            AccumulatorState::CountStar(c) => {
                out.push(1);
                out.extend_from_slice(&c.to_le_bytes());
            }
            AccumulatorState::Sum(s) => {
                out.push(2);
                s.encode_spill(out);
            }
            AccumulatorState::Avg { sum, count } => {
                out.push(3);
                out.extend_from_slice(&sum.into_inner().to_bits().to_le_bytes());
                out.extend_from_slice(&count.to_le_bytes());
            }
            AccumulatorState::Min(ext) => {
                out.push(4);
                ext.encode_spill(out);
            }
            AccumulatorState::Max(ext) => {
                out.push(5);
                ext.encode_spill(out);
            }
            AccumulatorState::First(v) => {
                out.push(6);
                match v {
                    None => out.push(0),
                    Some(val) => {
                        out.push(1);
                        encode_value(val, out);
                    }
                }
            }
            AccumulatorState::Last(v) => {
                out.push(7);
                match v {
                    None => out.push(0),
                    Some(val) => {
                        out.push(1);
                        encode_value(val, out);
                    }
                }
            }
            AccumulatorState::CountDistinct(set) => {
                out.push(8);
                set.encode_spill(out);
            }
            AccumulatorState::SumDistinct(state) => {
                out.push(9);
                state.encode_spill(out);
            }
            AccumulatorState::AvgDistinct(state) => {
                out.push(10);
                state.encode_spill(out);
            }
            AccumulatorState::GroupAs(vals) => {
                out.push(11);
                put_len(out, vals.len());
                for v in vals {
                    encode_value(v, out);
                }
            }
            AccumulatorState::PercentileDisc(state) => {
                out.push(12);
                out.extend_from_slice(&state.percentile.into_inner().to_bits().to_le_bytes());
                out.push(match state.ordering {
                    Ordering::Asc => 0,
                    Ordering::Desc => 1,
                });
                put_len(out, state.values.len());
                for v in &state.values {
                    encode_value(v, out);
                }
            }
            AccumulatorState::ApproxCountDistinct(_) | AccumulatorState::ApproxPercentile(_) => {
                unreachable!("caller checked AccumulatorState::supports_spill")
            }
        }
    }

    /// Decode a partial accumulator state written by [`Self::encode_spill`].
    pub(crate) fn decode_spill(reader: &mut crate::execution::spill::SpillBlockReader) -> std::io::Result<Self> {
        use crate::execution::spill::corrupt;
        match reader.byte()? {
            0 => Ok(AccumulatorState::Count(u64::from_le_bytes(reader.fixed()?))),
            1 => Ok(AccumulatorState::CountStar(u64::from_le_bytes(reader.fixed()?))),
            2 => Ok(AccumulatorState::Sum(SumState::decode_spill(reader)?)),
            3 => {
                let sum = OrderedFloat(f64::from_bits(u64::from_le_bytes(reader.fixed()?)));
                let count = u64::from_le_bytes(reader.fixed()?);
                Ok(AccumulatorState::Avg { sum, count })
            }
            4 => Ok(AccumulatorState::Min(ExtremumState::decode_spill(reader)?)),
            5 => Ok(AccumulatorState::Max(ExtremumState::decode_spill(reader)?)),
            6 => {
                let v = match reader.byte()? {
                    0 => None,
                    1 => Some(reader.value()?),
                    _ => return Err(corrupt("First Option tag")),
                };
                Ok(AccumulatorState::First(v))
            }
            7 => {
                let v = match reader.byte()? {
                    0 => None,
                    1 => Some(reader.value()?),
                    _ => return Err(corrupt("Last Option tag")),
                };
                Ok(AccumulatorState::Last(v))
            }
            8 => Ok(AccumulatorState::CountDistinct(Box::new(DistinctKeySet::decode_spill(
                reader,
            )?))),
            9 => Ok(AccumulatorState::SumDistinct(Box::new(DistinctNumState::decode_spill(
                reader,
            )?))),
            10 => Ok(AccumulatorState::AvgDistinct(Box::new(DistinctNumState::decode_spill(
                reader,
            )?))),
            11 => {
                let n = reader.len()?;
                let mut vals = Vec::with_capacity(n);
                for _ in 0..n {
                    vals.push(reader.value()?);
                }
                Ok(AccumulatorState::GroupAs(vals))
            }
            12 => {
                let percentile = OrderedFloat(f64::from_bits(u64::from_le_bytes(reader.fixed()?)));
                let ordering = match reader.byte()? {
                    0 => Ordering::Asc,
                    1 => Ordering::Desc,
                    _ => return Err(corrupt("PercentileDisc ordering")),
                };
                let n = reader.len()?;
                let mut values = Vec::with_capacity(n);
                for _ in 0..n {
                    values.push(reader.value()?);
                }
                Ok(AccumulatorState::PercentileDisc(Box::new(PercentileDiscState {
                    values,
                    percentile,
                    ordering,
                })))
            }
            _ => Err(corrupt("AccumulatorState tag")),
        }
    }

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
            AccumulatorKind::CountDistinct => AccumulatorState::CountDistinct(Box::new(DistinctKeySet::new())),
            AccumulatorKind::SumDistinct => AccumulatorState::SumDistinct(Box::new(DistinctNumState::new())),
            AccumulatorKind::AvgDistinct => AccumulatorState::AvgDistinct(Box::new(DistinctNumState::new())),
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
            AccumulatorState::CountDistinct(set) => {
                if !matches!(val, Value::Null) {
                    set.insert_value(val);
                }
            }
            AccumulatorState::SumDistinct(state) | AccumulatorState::AvgDistinct(state) => {
                if !matches!(val, Value::Null) {
                    state.insert_value(val)?;
                }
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
            AccumulatorState::CountDistinct(set) => cardinality_value(set.len()),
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
            AccumulatorState::SumDistinct(state) => state.finalize_sum(),
            AccumulatorState::AvgDistinct(state) => state.finalize_avg(),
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
                Ok(select_discrete_percentile(values, percentile.into_inner(), ordering))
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
                | AccumulatorState::CountDistinct(_)
        )
    }

    /// Validate that finalizing this accumulator cannot fail (e.g. `i64` cardinality overflow
    /// on `COUNT`/`AVG` or `i64` range overflow on integer-only `SUM`), so fused Top-N pruning
    /// preserves the exact error behavior of full output.
    #[inline]
    pub(crate) fn validate_finalize(&self) -> AggregateResult<()> {
        match self {
            AccumulatorState::Count(c) | AccumulatorState::CountStar(c) => cardinality_value(*c).map(|_| ()),
            AccumulatorState::CountDistinct(set) => cardinality_value(set.len()).map(|_| ()),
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
            AccumulatorState::CountDistinct(set) => {
                let val = cardinality_value(set.len())?;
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
            AccumulatorState::CountDistinct(set) => cardinality_value(set.len()),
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
            (AccumulatorState::CountDistinct(a), AccumulatorState::CountDistinct(b)) => {
                a.merge_from((**b).clone());
            }
            (AccumulatorState::SumDistinct(a), AccumulatorState::SumDistinct(b))
            | (AccumulatorState::AvgDistinct(a), AccumulatorState::AvgDistinct(b)) => {
                a.merge_from((**b).clone());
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
            Aggregate::CountDistinct(_, Named::Expression(expr, _)) => (
                AccumulatorKind::CountDistinct,
                ExtractionStrategy::Expression(expr.clone()),
            ),
            Aggregate::SumDistinct(_, Named::Expression(expr, _)) => (
                AccumulatorKind::SumDistinct,
                ExtractionStrategy::Expression(expr.clone()),
            ),
            Aggregate::AvgDistinct(_, Named::Expression(expr, _)) => (
                AccumulatorKind::AvgDistinct,
                ExtractionStrategy::Expression(expr.clone()),
            ),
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

/// The value at the discrete percentile's rank of `values` stably sorted by `ordering`, found
/// by selection in linear time instead of a sort. Selecting under (value, input position), a
/// strict total order, returns the very element the stable sort puts at that rank
/// (`Sort.stableSort_eq_map_ranked`, `Sort.stableSort_get_eq_ranked`), so of several equal
/// numbers (`1`, `1.0`) the one the sort would return. `values` must not be empty.
pub(crate) fn select_discrete_percentile(values: &[Value], percentile: f64, ordering: &Ordering) -> Value {
    let rank = discrete_percentile_index(values.len(), percentile);
    let mut positions: Vec<usize> = (0..values.len()).collect();
    let (_, &mut position, _) = positions.select_nth_unstable_by(rank, |&a, &b| {
        value_cmp(&values[a], &values[b], ordering).then(a.cmp(&b))
    });
    values[position].clone()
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
