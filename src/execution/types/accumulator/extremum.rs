//! Comparable value families and family-partitioned `MIN`/`MAX` accumulator state.

use super::value_less_than;
use crate::common::types::Value;
use ordered_float::OrderedFloat;

/// Comparable value families of `value_less_than` (matching `ValueFamily` in
/// `lean/Logq/Value.lean`, extended with `DateTime` and non-comparable `Other`).
const FAMILY_COUNT: usize = 7;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ValueFamily {
    Number = 0,
    String = 1,
    Boolean = 2,
    DateTime = 3,
    Other = 4,
    Host = 5,
    HttpRequest = 6,
}

impl ValueFamily {
    #[inline]
    pub(crate) fn of(v: &Value) -> Self {
        match v {
            Value::Int(_) | Value::Float(_) => Self::Number,
            Value::String(_) => Self::String,
            Value::Boolean(_) => Self::Boolean,
            Value::DateTime(_) => Self::DateTime,
            Value::Host(_) => Self::Host,
            Value::HttpRequest(_) => Self::HttpRequest,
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
            5 => Ok(Self::Host),
            6 => Ok(Self::HttpRequest),
            _ => Err(crate::execution::spill::corrupt("ValueFamily tag")),
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct FamilyExtremum {
    first: ValueFamily,
    slots: [Option<Value>; FAMILY_COUNT],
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
                    let mut slots: [Option<Value>; FAMILY_COUNT] = std::array::from_fn(|_| None);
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
                        let mut slots: [Option<Value>; FAMILY_COUNT] = std::array::from_fn(|_| None);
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
                let mut slots: [Option<Value>; FAMILY_COUNT] = std::array::from_fn(|_| None);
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
