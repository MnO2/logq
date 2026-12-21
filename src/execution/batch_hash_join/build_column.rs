//! Columnar storage of a build-side table's columns, and their gather into output columns.

use super::*;
use crate::common::types::Value;
use crate::execution::batch::{BatchToRowAdapter, ColumnType, TypedColumn};
use crate::execution::memory::estimate_value;
use crate::simd::bitmap::Bitmap;
use crate::simd::padded_vec::PaddedVecBuilder;

/// Compact columnar storage for one build-side column in [`HashJoinTable`].
pub(super) enum BuildColumn {
    /// No present (non-NULL, non-MISSING) value seen yet.
    Absent { null: Vec<bool>, missing: Vec<bool> },
    Int64 {
        data: Vec<i64>,
        null: Vec<bool>,
        missing: Vec<bool>,
    },
    Float64 {
        data: Vec<f64>,
        null: Vec<bool>,
        missing: Vec<bool>,
    },
    Boolean {
        data: Vec<bool>,
        null: Vec<bool>,
        missing: Vec<bool>,
    },
    DateTime {
        data: Vec<i64>,
        null: Vec<bool>,
        missing: Vec<bool>,
    },
    Utf8 {
        data: Vec<u8>,
        offsets: Vec<u32>,
        null: Vec<bool>,
        missing: Vec<bool>,
    },
    Mixed {
        data: Vec<Value>,
        null: Vec<bool>,
        missing: Vec<bool>,
    },
}

/// How unmatched LEFT JOIN rows (`NO_ROW`) should populate a gathered right-side column.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum UnmatchedFill {
    /// Qualified right column (`b.y`): `Value::Missing` (since `b` is `Value::Null` in PartiQL).
    Missing,
    /// Bare right column (`y`) present in row 0 of right: `Value::Null`.
    Null,
}

impl BuildColumn {
    pub(super) fn new() -> Self {
        Self::Absent {
            null: Vec::new(),
            missing: Vec::new(),
        }
    }

    pub(super) fn column_type(&self) -> ColumnType {
        match self {
            Self::Int64 { .. } => ColumnType::Int64,
            Self::Float64 { .. } => ColumnType::Float64,
            Self::Boolean { .. } => ColumnType::Boolean,
            Self::DateTime { .. } => ColumnType::DateTime,
            Self::Utf8 { .. } => ColumnType::Utf8,
            Self::Absent { .. } | Self::Mixed { .. } => ColumnType::Mixed,
        }
    }

    /// Sound summary of non-absent runtime value categories and integer bounds stored in this column.
    pub(super) fn present_value_summary(&self) -> crate::execution::batch::value_type_mask::ValueSummary {
        use crate::execution::batch::value_type_mask::{self as vm, ValueSummary};
        let any_present = |null: &[bool], missing: &[bool]| null.iter().zip(missing.iter()).any(|(&n, &m)| n && m);
        match self {
            Self::Absent { .. } => ValueSummary::EMPTY,
            Self::Int64 { data, null, missing } => {
                let mut s = ValueSummary::EMPTY;
                for i in 0..data.len() {
                    if null[i] && missing[i] {
                        s.observe_i64(data[i]);
                    }
                }
                s
            }
            Self::Float64 { null, missing, .. } => {
                if any_present(null, missing) {
                    ValueSummary::of_mask(vm::FLOAT)
                } else {
                    ValueSummary::EMPTY
                }
            }
            Self::Utf8 { null, missing, .. } => {
                if any_present(null, missing) {
                    ValueSummary::of_mask(vm::STR)
                } else {
                    ValueSummary::EMPTY
                }
            }
            Self::Boolean { null, missing, .. } => {
                if any_present(null, missing) {
                    ValueSummary::of_mask(vm::BOOL)
                } else {
                    ValueSummary::EMPTY
                }
            }
            Self::DateTime { null, missing, .. } => {
                if any_present(null, missing) {
                    ValueSummary::of_mask(vm::DATETIME)
                } else {
                    ValueSummary::EMPTY
                }
            }
            Self::Mixed { data, null, missing } => {
                let mut s = ValueSummary::EMPTY;
                for i in 0..data.len() {
                    if null[i] && missing[i] {
                        s.observe(&data[i]);
                        if s.is_saturated() {
                            break;
                        }
                    }
                }
                s
            }
        }
    }

    fn promote_to_mixed(&mut self) {
        let prev = std::mem::replace(
            self,
            Self::Absent {
                null: Vec::new(),
                missing: Vec::new(),
            },
        );
        let (data, null, missing) = match prev {
            Self::Absent { null, missing } => {
                let data = null
                    .iter()
                    .zip(&missing)
                    .map(|(&n, &m)| {
                        if !m {
                            Value::Missing
                        } else if !n {
                            Value::Null
                        } else {
                            Value::Missing
                        }
                    })
                    .collect();
                (data, null, missing)
            }
            Self::Int64 { data, null, missing } => {
                let vals = data
                    .into_iter()
                    .zip(null.iter().zip(&missing))
                    .map(|(v, (&n, &m))| {
                        if !m {
                            Value::Missing
                        } else if !n {
                            Value::Null
                        } else {
                            Value::Int(v)
                        }
                    })
                    .collect();
                (vals, null, missing)
            }
            Self::Float64 { data, null, missing } => {
                let vals = data
                    .into_iter()
                    .zip(null.iter().zip(&missing))
                    .map(|(v, (&n, &m))| {
                        if !m {
                            Value::Missing
                        } else if !n {
                            Value::Null
                        } else {
                            Value::Float(ordered_float::OrderedFloat(v))
                        }
                    })
                    .collect();
                (vals, null, missing)
            }
            Self::Boolean { data, null, missing } => {
                let vals = data
                    .into_iter()
                    .zip(null.iter().zip(&missing))
                    .map(|(v, (&n, &m))| {
                        if !m {
                            Value::Missing
                        } else if !n {
                            Value::Null
                        } else {
                            Value::Boolean(v)
                        }
                    })
                    .collect();
                (vals, null, missing)
            }
            Self::DateTime { data, null, missing } => {
                let vals = data
                    .into_iter()
                    .zip(null.iter().zip(&missing))
                    .map(|(v, (&n, &m))| {
                        if !m {
                            Value::Missing
                        } else if !n {
                            Value::Null
                        } else {
                            let secs = v.div_euclid(1_000_000);
                            let nanos = (v.rem_euclid(1_000_000) * 1000) as u32;
                            let dt = chrono::DateTime::from_timestamp(secs, nanos)
                                .unwrap_or_default()
                                .fixed_offset();
                            Value::DateTime(dt)
                        }
                    })
                    .collect();
                (vals, null, missing)
            }
            Self::Utf8 {
                data,
                offsets,
                null,
                missing,
            } => {
                let n = null.len();
                let mut vals = Vec::with_capacity(n);
                for i in 0..n {
                    if !missing[i] {
                        vals.push(Value::Missing);
                    } else if !null[i] {
                        vals.push(Value::Null);
                    } else {
                        let s = offsets[i] as usize;
                        let e = offsets[i + 1] as usize;
                        vals.push(Value::String(String::from_utf8_lossy(&data[s..e]).into_owned().into()));
                    }
                }
                (vals, null, missing)
            }
            Self::Mixed { data, null, missing } => (data, null, missing),
        };
        *self = Self::Mixed { data, null, missing };
    }

    /// Bulk-append an entire dense, all-present batch (`len` rows, `SelectionVector::All`,
    /// `col.all_present(len)`) directly into a matching `BuildColumn`, returning approximate
    /// incremental bytes retained. Returns `None` if types differ, `col` is `Mixed`, or a `Utf8`
    /// arena would overflow `u32` offsets, in which case the caller falls back to `append_from`.
    pub(super) fn append_dense_all_present_batch(&mut self, col: &TypedColumn, len: usize) -> Option<usize> {
        if len == 0 {
            return Some(0);
        }
        match col {
            TypedColumn::Int64 { data: src, .. } => {
                if let Self::Absent { null: pn, missing: pm } = self {
                    let prev = pn.len();
                    *self = Self::Int64 {
                        data: vec![0; prev],
                        null: std::mem::take(pn),
                        missing: std::mem::take(pm),
                    };
                }
                if let Self::Int64 { data, null, missing } = self {
                    data.extend_from_slice(&src[..len]);
                    null.resize(null.len() + len, true);
                    missing.resize(missing.len() + len, true);
                    return Some(len * 10);
                }
                None
            }
            TypedColumn::Float64 { data: src, .. } => {
                if let Self::Absent { null: pn, missing: pm } = self {
                    let prev = pn.len();
                    *self = Self::Float64 {
                        data: vec![0.0; prev],
                        null: std::mem::take(pn),
                        missing: std::mem::take(pm),
                    };
                }
                if let Self::Float64 { data, null, missing } = self {
                    data.extend_from_slice(&src[..len]);
                    null.resize(null.len() + len, true);
                    missing.resize(missing.len() + len, true);
                    return Some(len * 10);
                }
                None
            }
            TypedColumn::DateTime { data: src, .. } => {
                if let Self::Absent { null: pn, missing: pm } = self {
                    let prev = pn.len();
                    *self = Self::DateTime {
                        data: vec![0; prev],
                        null: std::mem::take(pn),
                        missing: std::mem::take(pm),
                    };
                }
                if let Self::DateTime { data, null, missing } = self {
                    data.extend_from_slice(&src[..len]);
                    null.resize(null.len() + len, true);
                    missing.resize(missing.len() + len, true);
                    return Some(len * 10);
                }
                None
            }
            TypedColumn::Boolean { data: src, .. } => {
                if let Self::Absent { null: pn, missing: pm } = self {
                    let prev = pn.len();
                    *self = Self::Boolean {
                        data: vec![false; prev],
                        null: std::mem::take(pn),
                        missing: std::mem::take(pm),
                    };
                }
                if let Self::Boolean { data, null, missing } = self {
                    data.reserve(len);
                    for row in 0..len {
                        data.push(src.is_set(row));
                    }
                    null.resize(null.len() + len, true);
                    missing.resize(missing.len() + len, true);
                    return Some(len * 3);
                }
                None
            }
            TypedColumn::Utf8 {
                data: src_data,
                offsets: src_offsets,
                ..
            } => {
                let first = src_offsets[0] as usize;
                let last = src_offsets[len] as usize;
                let added_bytes = last - first;
                if let Self::Absent { null: pn, missing: pm } = self {
                    let prev = pn.len();
                    *self = Self::Utf8 {
                        data: Vec::new(),
                        offsets: vec![0u32; prev + 1],
                        null: std::mem::take(pn),
                        missing: std::mem::take(pm),
                    };
                }
                if let Self::Utf8 {
                    data,
                    offsets,
                    null,
                    missing,
                } = self
                {
                    let base = data.len();
                    u32::try_from(base.checked_add(added_bytes)?).ok()?;
                    data.extend_from_slice(&src_data[first..last]);
                    let delta = (base as u32).wrapping_sub(src_offsets[0]);
                    offsets.reserve(len);
                    offsets.extend(src_offsets[1..=len].iter().map(|&o| o.wrapping_add(delta)));
                    null.resize(null.len() + len, true);
                    missing.resize(missing.len() + len, true);
                    return Some(added_bytes + len * 6);
                }
                None
            }
            TypedColumn::DictUtf8 {
                dict_data,
                dict_offsets,
                codes,
                ..
            } => {
                let mut added_bytes = 0usize;
                for &code in &codes[..len] {
                    let c = code as usize;
                    added_bytes = added_bytes.checked_add((dict_offsets[c + 1] - dict_offsets[c]) as usize)?;
                }
                if let Self::Absent { null: pn, missing: pm } = self {
                    let prev = pn.len();
                    *self = Self::Utf8 {
                        data: Vec::new(),
                        offsets: vec![0u32; prev + 1],
                        null: std::mem::take(pn),
                        missing: std::mem::take(pm),
                    };
                }
                if let Self::Utf8 {
                    data,
                    offsets,
                    null,
                    missing,
                } = self
                {
                    u32::try_from(data.len().checked_add(added_bytes)?).ok()?;
                    data.reserve(added_bytes);
                    offsets.reserve(len);
                    for &code in &codes[..len] {
                        let c = code as usize;
                        let s = dict_offsets[c] as usize;
                        let e = dict_offsets[c + 1] as usize;
                        data.extend_from_slice(&dict_data[s..e]);
                        offsets.push(data.len() as u32);
                    }
                    null.resize(null.len() + len, true);
                    missing.resize(missing.len() + len, true);
                    return Some(added_bytes + len * 6);
                }
                None
            }
            TypedColumn::Mixed { .. } => None,
        }
    }

    /// Append a single row from `col` and return approximate incremental bytes retained.
    pub(super) fn append_from(&mut self, col: &TypedColumn, row: usize) -> usize {
        // Check absence first so Absent columns stay polymorphic until first present value.
        match col {
            TypedColumn::Int64 { data, null, missing } => {
                let m = missing.is_set(row);
                let n = null.is_set(row);
                if !m || !n {
                    return self.push_absent(n, m);
                }
                let v = data[row];
                if let Self::Absent { null: pn, missing: pm } = self {
                    let len = pn.len();
                    *self = Self::Int64 {
                        data: vec![0; len],
                        null: std::mem::take(pn),
                        missing: std::mem::take(pm),
                    };
                }
                if let Self::Int64 { data, null, missing } = self {
                    data.push(v);
                    null.push(true);
                    missing.push(true);
                    return 10;
                }
                self.promote_to_mixed();
                self.push_mixed(Value::Int(v))
            }
            TypedColumn::Float64 { data, null, missing } => {
                let m = missing.is_set(row);
                let n = null.is_set(row);
                if !m || !n {
                    return self.push_absent(n, m);
                }
                let v = data[row];
                if let Self::Absent { null: pn, missing: pm } = self {
                    let len = pn.len();
                    *self = Self::Float64 {
                        data: vec![0.0; len],
                        null: std::mem::take(pn),
                        missing: std::mem::take(pm),
                    };
                }
                if let Self::Float64 { data, null, missing } = self {
                    data.push(v);
                    null.push(true);
                    missing.push(true);
                    return 10;
                }
                self.promote_to_mixed();
                self.push_mixed(Value::Float(ordered_float::OrderedFloat(v)))
            }
            TypedColumn::Boolean { data, null, missing } => {
                let m = missing.is_set(row);
                let n = null.is_set(row);
                if !m || !n {
                    return self.push_absent(n, m);
                }
                let v = data.is_set(row);
                if let Self::Absent { null: pn, missing: pm } = self {
                    let len = pn.len();
                    *self = Self::Boolean {
                        data: vec![false; len],
                        null: std::mem::take(pn),
                        missing: std::mem::take(pm),
                    };
                }
                if let Self::Boolean { data, null, missing } = self {
                    data.push(v);
                    null.push(true);
                    missing.push(true);
                    return 3;
                }
                self.promote_to_mixed();
                self.push_mixed(Value::Boolean(v))
            }
            TypedColumn::DateTime { data, null, missing } => {
                let m = missing.is_set(row);
                let n = null.is_set(row);
                if !m || !n {
                    return self.push_absent(n, m);
                }
                let v = data[row];
                if let Self::Absent { null: pn, missing: pm } = self {
                    let len = pn.len();
                    *self = Self::DateTime {
                        data: vec![0; len],
                        null: std::mem::take(pn),
                        missing: std::mem::take(pm),
                    };
                }
                if let Self::DateTime { data, null, missing } = self {
                    data.push(v);
                    null.push(true);
                    missing.push(true);
                    return 10;
                }
                self.promote_to_mixed();
                let val = BatchToRowAdapter::extract_value(col, row);
                self.push_mixed(val)
            }
            TypedColumn::Utf8 {
                data,
                offsets,
                null,
                missing,
            } => {
                let m = missing.is_set(row);
                let n = null.is_set(row);
                if !m || !n {
                    return self.push_absent(n, m);
                }
                let slice = &data[offsets[row] as usize..offsets[row + 1] as usize];
                self.push_utf8_bytes(slice)
            }
            TypedColumn::DictUtf8 {
                dict_data,
                dict_offsets,
                codes,
                null,
                missing,
            } => {
                let m = missing.is_set(row);
                let n = null.is_set(row);
                if !m || !n {
                    return self.push_absent(n, m);
                }
                let code = codes[row] as usize;
                let slice = &dict_data[dict_offsets[code] as usize..dict_offsets[code + 1] as usize];
                self.push_utf8_bytes(slice)
            }
            TypedColumn::Mixed { .. } => {
                let val = BatchToRowAdapter::extract_value(col, row);
                match val {
                    Value::Missing => self.push_absent(true, false),
                    Value::Null => self.push_absent(false, true),
                    Value::Int(v) => {
                        if let Self::Absent { null: pn, missing: pm } = self {
                            let len = pn.len();
                            *self = Self::Int64 {
                                data: vec![0; len],
                                null: std::mem::take(pn),
                                missing: std::mem::take(pm),
                            };
                        }
                        if let Self::Int64 { data, null, missing } = self {
                            data.push(v);
                            null.push(true);
                            missing.push(true);
                            return 10;
                        }
                        self.promote_to_mixed();
                        self.push_mixed(Value::Int(v))
                    }
                    Value::Float(v) => {
                        if let Self::Absent { null: pn, missing: pm } = self {
                            let len = pn.len();
                            *self = Self::Float64 {
                                data: vec![0.0; len],
                                null: std::mem::take(pn),
                                missing: std::mem::take(pm),
                            };
                        }
                        if let Self::Float64 { data, null, missing } = self {
                            data.push(v.into_inner());
                            null.push(true);
                            missing.push(true);
                            return 10;
                        }
                        self.promote_to_mixed();
                        self.push_mixed(Value::Float(v))
                    }
                    Value::Boolean(v) => {
                        if let Self::Absent { null: pn, missing: pm } = self {
                            let len = pn.len();
                            *self = Self::Boolean {
                                data: vec![false; len],
                                null: std::mem::take(pn),
                                missing: std::mem::take(pm),
                            };
                        }
                        if let Self::Boolean { data, null, missing } = self {
                            data.push(v);
                            null.push(true);
                            missing.push(true);
                            return 3;
                        }
                        self.promote_to_mixed();
                        self.push_mixed(Value::Boolean(v))
                    }
                    Value::String(s) => self.push_utf8_bytes(s.as_bytes()),
                    other => {
                        self.promote_to_mixed();
                        self.push_mixed(other)
                    }
                }
            }
        }
    }

    fn push_utf8_bytes(&mut self, slice: &[u8]) -> usize {
        if let Self::Absent { null: pn, missing: pm } = self {
            let len = pn.len();
            *self = Self::Utf8 {
                data: Vec::new(),
                offsets: vec![0u32; len + 1],
                null: std::mem::take(pn),
                missing: std::mem::take(pm),
            };
        }
        if let Self::Utf8 {
            data,
            offsets,
            null,
            missing,
        } = self
        {
            data.extend_from_slice(slice);
            offsets.push(data.len() as u32);
            null.push(true);
            missing.push(true);
            return slice.len() + 6;
        }
        self.promote_to_mixed();
        self.push_mixed(Value::String(String::from_utf8_lossy(slice).into_owned().into()))
    }

    fn push_absent(&mut self, is_non_null: bool, is_non_missing: bool) -> usize {
        match self {
            Self::Absent { null, missing } => {
                null.push(is_non_null);
                missing.push(is_non_missing);
                2
            }
            Self::Int64 { data, null, missing } => {
                data.push(0);
                null.push(is_non_null);
                missing.push(is_non_missing);
                10
            }
            Self::Float64 { data, null, missing } => {
                data.push(0.0);
                null.push(is_non_null);
                missing.push(is_non_missing);
                10
            }
            Self::Boolean { data, null, missing } => {
                data.push(false);
                null.push(is_non_null);
                missing.push(is_non_missing);
                3
            }
            Self::DateTime { data, null, missing } => {
                data.push(0);
                null.push(is_non_null);
                missing.push(is_non_missing);
                10
            }
            Self::Utf8 {
                data,
                offsets,
                null,
                missing,
            } => {
                offsets.push(data.len() as u32);
                null.push(is_non_null);
                missing.push(is_non_missing);
                6
            }
            Self::Mixed { data, null, missing } => {
                data.push(if !is_non_missing { Value::Missing } else { Value::Null });
                null.push(is_non_null);
                missing.push(is_non_missing);
                std::mem::size_of::<Value>() + 2
            }
        }
    }

    fn push_mixed(&mut self, value: Value) -> usize {
        let bytes = estimate_value(&value) + 2;
        if let Self::Mixed { data, null, missing } = self {
            let is_missing = matches!(value, Value::Missing);
            let is_null = matches!(value, Value::Null);
            data.push(value);
            null.push(!is_null);
            missing.push(!is_missing);
        }
        bytes
    }

    pub(super) fn extract_value(&self, row: usize) -> Value {
        match self {
            Self::Absent { null, missing } => {
                if !missing[row] {
                    Value::Missing
                } else if !null[row] {
                    Value::Null
                } else {
                    Value::Missing
                }
            }
            Self::Int64 { data, null, missing } => {
                if !missing[row] {
                    Value::Missing
                } else if !null[row] {
                    Value::Null
                } else {
                    Value::Int(data[row])
                }
            }
            Self::Float64 { data, null, missing } => {
                if !missing[row] {
                    Value::Missing
                } else if !null[row] {
                    Value::Null
                } else {
                    Value::Float(ordered_float::OrderedFloat(data[row]))
                }
            }
            Self::Boolean { data, null, missing } => {
                if !missing[row] {
                    Value::Missing
                } else if !null[row] {
                    Value::Null
                } else {
                    Value::Boolean(data[row])
                }
            }
            Self::DateTime { data, null, missing } => {
                if !missing[row] {
                    Value::Missing
                } else if !null[row] {
                    Value::Null
                } else {
                    let v = data[row];
                    let secs = v.div_euclid(1_000_000);
                    let nanos = (v.rem_euclid(1_000_000) * 1000) as u32;
                    let dt = chrono::DateTime::from_timestamp(secs, nanos)
                        .unwrap_or_default()
                        .fixed_offset();
                    Value::DateTime(dt)
                }
            }
            Self::Utf8 {
                data,
                offsets,
                null,
                missing,
            } => {
                if !missing[row] {
                    Value::Missing
                } else if !null[row] {
                    Value::Null
                } else {
                    let s = offsets[row] as usize;
                    let e = offsets[row + 1] as usize;
                    Value::String(String::from_utf8_lossy(&data[s..e]).into_owned().into())
                }
            }
            Self::Mixed { data, null, missing } => {
                if !missing[row] {
                    Value::Missing
                } else if !null[row] {
                    Value::Null
                } else {
                    data[row].clone()
                }
            }
        }
    }

    /// Gather rows at `right_indices` (`NO_ROW` filled per `unmatched`) into a typed column.
    pub(super) fn gather(&self, right_indices: &[u32], unmatched: UnmatchedFill) -> TypedColumn {
        let n = right_indices.len();
        let mut out_null = Bitmap::all_set(n);
        let mut out_missing = Bitmap::all_set(n);
        match self {
            Self::Absent { null, missing } => {
                let mut out = Vec::with_capacity(n);
                for (dst, &r) in right_indices.iter().enumerate() {
                    if r == NO_ROW {
                        match unmatched {
                            UnmatchedFill::Missing => {
                                out_missing.unset(dst);
                                out.push(Value::Missing);
                            }
                            UnmatchedFill::Null => {
                                out_null.unset(dst);
                                out.push(Value::Null);
                            }
                        }
                    } else {
                        let r = r as usize;
                        if !missing[r] {
                            out_missing.unset(dst);
                            out.push(Value::Missing);
                        } else if !null[r] {
                            out_null.unset(dst);
                            out.push(Value::Null);
                        } else {
                            out_missing.unset(dst);
                            out.push(Value::Missing);
                        }
                    }
                }
                TypedColumn::Mixed {
                    data: out,
                    null: out_null,
                    missing: out_missing,
                }
            }
            Self::Int64 { data, null, missing } => {
                let mut out = PaddedVecBuilder::with_capacity(n);
                for (dst, &r) in right_indices.iter().enumerate() {
                    if r == NO_ROW {
                        out.push(0);
                        match unmatched {
                            UnmatchedFill::Missing => out_missing.unset(dst),
                            UnmatchedFill::Null => out_null.unset(dst),
                        }
                    } else {
                        let r = r as usize;
                        out.push(data[r]);
                        if !null[r] {
                            out_null.unset(dst);
                        }
                        if !missing[r] {
                            out_missing.unset(dst);
                        }
                    }
                }
                TypedColumn::Int64 {
                    data: out.seal(),
                    null: out_null,
                    missing: out_missing,
                }
            }
            Self::Float64 { data, null, missing } => {
                let mut out = PaddedVecBuilder::with_capacity(n);
                for (dst, &r) in right_indices.iter().enumerate() {
                    if r == NO_ROW {
                        out.push(0.0);
                        match unmatched {
                            UnmatchedFill::Missing => out_missing.unset(dst),
                            UnmatchedFill::Null => out_null.unset(dst),
                        }
                    } else {
                        let r = r as usize;
                        out.push(data[r]);
                        if !null[r] {
                            out_null.unset(dst);
                        }
                        if !missing[r] {
                            out_missing.unset(dst);
                        }
                    }
                }
                TypedColumn::Float64 {
                    data: out.seal(),
                    null: out_null,
                    missing: out_missing,
                }
            }
            Self::DateTime { data, null, missing } => {
                let mut out = PaddedVecBuilder::with_capacity(n);
                for (dst, &r) in right_indices.iter().enumerate() {
                    if r == NO_ROW {
                        out.push(0);
                        match unmatched {
                            UnmatchedFill::Missing => out_missing.unset(dst),
                            UnmatchedFill::Null => out_null.unset(dst),
                        }
                    } else {
                        let r = r as usize;
                        out.push(data[r]);
                        if !null[r] {
                            out_null.unset(dst);
                        }
                        if !missing[r] {
                            out_missing.unset(dst);
                        }
                    }
                }
                TypedColumn::DateTime {
                    data: out.seal(),
                    null: out_null,
                    missing: out_missing,
                }
            }
            Self::Boolean { data, null, missing } => {
                let mut out = Bitmap::all_unset(n);
                for (dst, &r) in right_indices.iter().enumerate() {
                    if r == NO_ROW {
                        match unmatched {
                            UnmatchedFill::Missing => out_missing.unset(dst),
                            UnmatchedFill::Null => out_null.unset(dst),
                        }
                    } else {
                        let r = r as usize;
                        if data[r] {
                            out.set(dst);
                        }
                        if !null[r] {
                            out_null.unset(dst);
                        }
                        if !missing[r] {
                            out_missing.unset(dst);
                        }
                    }
                }
                TypedColumn::Boolean {
                    data: out,
                    null: out_null,
                    missing: out_missing,
                }
            }
            Self::Utf8 {
                data,
                offsets,
                null,
                missing,
            } => {
                let mut out_data = PaddedVecBuilder::with_capacity(n * 8);
                let mut out_offsets = PaddedVecBuilder::with_capacity(n + 1);
                out_offsets.push(0u32);
                for (dst, &r) in right_indices.iter().enumerate() {
                    if r == NO_ROW {
                        match unmatched {
                            UnmatchedFill::Missing => out_missing.unset(dst),
                            UnmatchedFill::Null => out_null.unset(dst),
                        }
                    } else {
                        let r = r as usize;
                        if !missing[r] {
                            out_missing.unset(dst);
                        } else if !null[r] {
                            out_null.unset(dst);
                        } else {
                            let s = offsets[r] as usize;
                            let e = offsets[r + 1] as usize;
                            out_data.extend_from_slice(&data[s..e]);
                        }
                    }
                    out_offsets.push(out_data.len() as u32);
                }
                TypedColumn::Utf8 {
                    data: out_data.seal(),
                    offsets: out_offsets.seal(),
                    null: out_null,
                    missing: out_missing,
                }
            }
            Self::Mixed { data, null, missing } => {
                let mut out = Vec::with_capacity(n);
                for (dst, &r) in right_indices.iter().enumerate() {
                    if r == NO_ROW {
                        match unmatched {
                            UnmatchedFill::Missing => {
                                out_missing.unset(dst);
                                out.push(Value::Missing);
                            }
                            UnmatchedFill::Null => {
                                out_null.unset(dst);
                                out.push(Value::Null);
                            }
                        }
                    } else {
                        let r = r as usize;
                        if !missing[r] {
                            out_missing.unset(dst);
                        }
                        if !null[r] {
                            out_null.unset(dst);
                        }
                        out.push(data[r].clone());
                    }
                }
                TypedColumn::Mixed {
                    data: out,
                    null: out_null,
                    missing: out_missing,
                }
            }
        }
    }

    /// Bare right-column gather with left bare-column fallback whenever right is absent:
    /// on matched rows right shadows left (falling back to left when right is `MISSING`),
    /// while on unmatched `LEFT JOIN` rows left's own non-`MISSING` value is preserved and
    /// only absent left fields fall back to right's row-0 `NULL` padding (`Record::merge_unmatched`).
    pub(super) fn gather_bare_with_fallback(
        &self,
        right_indices: &[u32],
        left_col: &TypedColumn,
        left_indices: &[u32],
        unmatched_null: bool,
    ) -> TypedColumn {
        let n = right_indices.len();
        let mut out = Vec::with_capacity(n);
        let mut out_null = Bitmap::all_set(n);
        let mut out_missing = Bitmap::all_set(n);
        for (dst, (&r, &l)) in right_indices.iter().zip(left_indices.iter()).enumerate() {
            let val = if r == NO_ROW {
                let lv = BatchToRowAdapter::extract_value(left_col, l as usize);
                if !matches!(lv, Value::Missing) {
                    lv
                } else if unmatched_null {
                    Value::Null
                } else {
                    Value::Missing
                }
            } else {
                let rv = self.extract_value(r as usize);
                if matches!(rv, Value::Missing) {
                    BatchToRowAdapter::extract_value(left_col, l as usize)
                } else {
                    rv
                }
            };
            match &val {
                Value::Null => out_null.unset(dst),
                Value::Missing => out_missing.unset(dst),
                _ => {}
            }
            out.push(val);
        }
        TypedColumn::Mixed {
            data: out,
            null: out_null,
            missing: out_missing,
        }
    }

    /// Bare right-column gather for swapped `RIGHT JOIN` (`left` = preserved original right table,
    /// `right` = nullable original left table): `left` shadows `right` on both matched and
    /// unmatched rows, falling back to `right` (or `NULL` when unmatched and present in right's
    /// row 0) only when `left` is `MISSING`, matching `right.merge(left)`.
    pub(super) fn gather_bare_prefer_left(
        &self,
        right_indices: &[u32],
        left_col: &TypedColumn,
        left_indices: &[u32],
        unmatched_null: bool,
    ) -> TypedColumn {
        let n = right_indices.len();
        let mut out = Vec::with_capacity(n);
        let mut out_null = Bitmap::all_set(n);
        let mut out_missing = Bitmap::all_set(n);
        for (dst, (&r, &l)) in right_indices.iter().zip(left_indices.iter()).enumerate() {
            let lv = BatchToRowAdapter::extract_value(left_col, l as usize);
            let val = if !matches!(lv, Value::Missing) {
                lv
            } else if r == NO_ROW {
                if unmatched_null { Value::Null } else { Value::Missing }
            } else {
                self.extract_value(r as usize)
            };
            match &val {
                Value::Null => out_null.unset(dst),
                Value::Missing => out_missing.unset(dst),
                _ => {}
            }
            out.push(val);
        }
        TypedColumn::Mixed {
            data: out,
            null: out_null,
            missing: out_missing,
        }
    }

    /// Bare right-column gather for unmatched right rows of a `FULL OUTER JOIN`:
    /// right's non-`MISSING` value wins, falling back to `NULL` when right is `MISSING`
    /// and left's row 0 had the column (`null_left.merge(right_rec)`).
    pub(super) fn gather_bare_unmatched_left(&self, right_indices: &[u32], left_unmatched_null: bool) -> TypedColumn {
        let n = right_indices.len();
        let mut out = Vec::with_capacity(n);
        let mut out_null = Bitmap::all_set(n);
        let mut out_missing = Bitmap::all_set(n);
        for (dst, &r) in right_indices.iter().enumerate() {
            let rv = self.extract_value(r as usize);
            let val = if matches!(rv, Value::Missing) && left_unmatched_null {
                Value::Null
            } else {
                rv
            };
            match &val {
                Value::Null => out_null.unset(dst),
                Value::Missing => out_missing.unset(dst),
                _ => {}
            }
            out.push(val);
        }
        TypedColumn::Mixed {
            data: out,
            null: out_null,
            missing: out_missing,
        }
    }
}
