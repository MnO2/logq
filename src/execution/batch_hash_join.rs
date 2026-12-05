//! Vectorized and parallel-probe Batch Hash Join (`INNER`, `LEFT`, and `RIGHT` via planner swap).
//!
//! Verified in `lean/Logq/Join.lean`:
//! * `hashJoin_eq_joinSpec`: build-then-probe hash join equals nested-loop join semantics,
//!   including SQL NULL/MISSING non-matching, duplicate right keys in build order, and
//!   residual predicate evaluation with exact error propagation.
//! * `hashJoin_chunks`: morsel-parallel probing of an immutable `Arc<HashJoinTable>` across
//!   left chunks preserves exact output order and values.
//! * `hashJoin_inner_empty_right`: empty right table on INNER JOIN still drains/validates left.
//! * `bucketJoin_eq_joinSpec`, `tagRows_chunks`: an `INNER` join whose left input is the
//!   smaller one builds its table on the left ([`HashJoinTable::build_bucketed`]). The right
//!   input is read once, in parallel where it can be, by [`JoinKeyTagOperator`], which keeps
//!   the rows whose key some left row has and tags each with that key's bucket; the kept rows
//!   are chained per bucket in arrival order, and the join is emitted by replaying the left
//!   rows in their order ([`TableReplayStream`]) through the same probe. Rows, their order and
//!   the first error are those of the right-side build. Swapping the inputs instead would
//!   change the order (`swap_changes_order`, `swap_changes_first`).

use crate::common::types::{Value, Variables, apply_path_to_value};
use crate::execution::batch::{
    BATCH_SIZE, BatchSchema, BatchStream, BatchToRowAdapter, ColumnBatch, ColumnScope, ColumnType, DeferredError,
    TypedColumn, resolve_column_path,
};
use crate::execution::batch_groupby::encode_column;
use crate::execution::batch_predicate::evaluate_batch_predicate_in_row_order_scoped;
use crate::execution::field_analysis::ScopedProjections;
use crate::execution::memory::{MemoryReservation, MemoryTracker, estimate_value};
use crate::execution::types::{Formula, LogicalJoinType, StreamError, StreamResult};
use crate::functions::FunctionRegistry;
use crate::simd::bitmap::Bitmap;
use crate::simd::padded_vec::PaddedVecBuilder;
use crate::simd::selection::SelectionVector;
use crate::syntax::ast::{PathExpr, PathSegment};

/// Name of the column [`JoinKeyTagOperator`] appends: the bucket of the left table (the first
/// left row with the same key) that a right row falls in. A NUL cannot start a field name the
/// planner resolves, so no query column collides with it.
pub(crate) const JOIN_BUCKET_COLUMN: &str = "\u{0}join-bucket";
use hashbrown::{DefaultHashBuilder, HashTable};
use std::collections::VecDeque;
use std::hash::{BuildHasher, Hasher};
use std::sync::Arc;

/// Sentinel for end of intrusive hash chain or unmatched LEFT JOIN right row.
const NO_ROW: u32 = u32::MAX;

/// Maximum span `(max - min)` for direct dense-array Int64 lookup (covers HTTP status codes,
/// small dimension tables, etc. in 1 L1 load with zero hashing).
const DENSE_INT64_MAX_SPAN: i128 = 4096;

/// Default build-side memory ceiling when `--max-memory` is unset (matches `HashJoinStream`).
const DEFAULT_BUILD_MEMORY_LIMIT: usize = 512 * 1024 * 1024;

#[inline]
fn hash_i64(key: i64) -> u64 {
    (key as u64).wrapping_mul(0x517c_c1b7_2722_0a95)
}

#[inline]
fn hash_bytes(hasher: &DefaultHashBuilder, bytes: &[u8]) -> u64 {
    let mut h = hasher.build_hasher();
    h.write(bytes);
    h.finish()
}

/// Extract a scalar value from a batch using a resolved `(col_idx, next_segment)` path.
fn extract_path_value(batch: &ColumnBatch, row: usize, path: &PathExpr, col_idx: usize, next_segment: usize) -> Value {
    if next_segment >= path.path_segments.len() {
        return BatchToRowAdapter::extract_value(&batch.columns[col_idx], row);
    }
    let root = BatchToRowAdapter::extract_value(&batch.columns[col_idx], row);
    if let PathSegment::ArrayIndex(_, arr_idx) = &path.path_segments[next_segment] {
        return match root {
            Value::Array(values) => values
                .get(*arr_idx)
                .map(|v| apply_path_to_value(path, next_segment + 1, v))
                .unwrap_or(Value::Missing),
            _ => Value::Missing,
        };
    }
    apply_path_to_value(path, next_segment, &root)
}

/// Check whether row `row` in `col` is `NULL` or `MISSING`.
#[inline]
fn is_column_absent(col: &TypedColumn, row: usize) -> bool {
    match col {
        TypedColumn::Int64 { null, missing, .. }
        | TypedColumn::Float64 { null, missing, .. }
        | TypedColumn::Boolean { null, missing, .. }
        | TypedColumn::Utf8 { null, missing, .. }
        | TypedColumn::DictUtf8 { null, missing, .. }
        | TypedColumn::DateTime { null, missing, .. } => !missing.is_set(row) || !null.is_set(row),
        TypedColumn::Mixed { data, null, missing } => {
            !missing.is_set(row) || !null.is_set(row) || matches!(data[row], Value::Null | Value::Missing)
        }
    }
}

#[inline]
fn is_column_missing(col: &TypedColumn, row: usize) -> bool {
    match col {
        TypedColumn::Int64 { missing, .. }
        | TypedColumn::Float64 { missing, .. }
        | TypedColumn::Boolean { missing, .. }
        | TypedColumn::Utf8 { missing, .. }
        | TypedColumn::DictUtf8 { missing, .. }
        | TypedColumn::DateTime { missing, .. } => !missing.is_set(row),
        TypedColumn::Mixed { data, missing, .. } => !missing.is_set(row) || matches!(data[row], Value::Missing),
    }
}

/// Compact columnar storage for one build-side column in [`HashJoinTable`].
enum BuildColumn {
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
enum UnmatchedFill {
    /// Qualified right column (`b.y`): `Value::Missing` (since `b` is `Value::Null` in PartiQL).
    Missing,
    /// Bare right column (`y`) present in row 0 of right: `Value::Null`.
    Null,
}

impl BuildColumn {
    fn new() -> Self {
        Self::Absent {
            null: Vec::new(),
            missing: Vec::new(),
        }
    }

    fn column_type(&self) -> ColumnType {
        match self {
            Self::Int64 { .. } => ColumnType::Int64,
            Self::Float64 { .. } => ColumnType::Float64,
            Self::Boolean { .. } => ColumnType::Boolean,
            Self::DateTime { .. } => ColumnType::DateTime,
            Self::Utf8 { .. } => ColumnType::Utf8,
            Self::Absent { .. } | Self::Mixed { .. } => ColumnType::Mixed,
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

    /// Append a single row from `col` and return approximate incremental bytes retained.
    fn append_from(&mut self, col: &TypedColumn, row: usize) -> usize {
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

    fn extract_value(&self, row: usize) -> Value {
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
    fn gather(&self, right_indices: &[u32], unmatched: UnmatchedFill) -> TypedColumn {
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

    /// Bare right-column gather with left bare-column fallback whenever right is absent
    /// (on matched rows where right didn't contain the field, or unmatched LEFT JOIN rows
    /// where row 0 of right didn't contain the field), matching `Record::merge`.
    fn gather_bare_with_fallback(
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
                if unmatched_null {
                    Value::Null
                } else {
                    BatchToRowAdapter::extract_value(left_col, l as usize)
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
}

/// Specialized read-only hash index over build-side equi-keys with intrusive duplicate chains
/// in exact build input order.
enum JoinHashIndex {
    Empty,
    /// Direct array lookup for small-span Int64 keys (e.g. HTTP status codes): 1 L1 load/row.
    DenseInt64 {
        min_key: i64,
        heads: Vec<u32>,
        next: Vec<u32>,
    },
    /// Open-addressed Int64 table with min/max pre-filter and 1-cycle multiplicative hash.
    SparseInt64 {
        min_key: i64,
        max_key: i64,
        table: HashTable<(i64, u32)>,
        next: Vec<u32>,
    },
    /// Zero-allocation `&[u8]` probe over flat byte arena.
    SingleUtf8 {
        arena: Vec<u8>,
        spans: Vec<(u32, u32)>,
        table: HashTable<(u32, u32)>,
        next: Vec<u32>,
        hasher: DefaultHashBuilder,
    },
    /// Canonical `encode_column` tuple keys (multi-key, Float64, Boolean, DateTime, Mixed).
    Generic {
        arena: Vec<u8>,
        spans: Vec<(u32, u32)>,
        table: HashTable<(u32, u32)>,
        next: Vec<u32>,
        hasher: DefaultHashBuilder,
    },
    /// No key lookup: the probe rows are the rows of the left table replayed in order.
    /// `heads[i]` is the first matching row for the `i`-th of them and `matches[i]` the
    /// length of its chain (`build_bucketed`).
    ByProbeRow {
        heads: Vec<u32>,
        matches: Vec<u32>,
        next: Vec<u32>,
    },
}

/// Immutable, thread-safe build-side hash join table shared via `Arc<HashJoinTable>` across
/// all morsel-parallel probe workers.
pub(crate) struct HashJoinTable {
    columns: Vec<BuildColumn>,
    names: Vec<String>,
    scopes: Vec<ColumnScope>,
    /// Whether row 0 of right had each column present (not MISSING); controls LEFT JOIN
    /// bare-column NULL padding (`HashJoinStream::null_padded_right_record`).
    first_row_present: Vec<bool>,
    /// Whether the right stream produced at least one row (even if its join key was NULL).
    saw_any_row: bool,
    /// Rows stored (those with a present join key).
    rows: usize,
    index: JoinHashIndex,
    /// Keeps build-side memory reserved for the lifetime of this table.
    _memory: MemoryReservation,
}

impl HashJoinTable {
    /// Materialize `right` into compact columnar storage and build the most specialized
    /// hash index for `right_key_fields`. Closes `right` before returning.
    pub(crate) fn build(
        right: Box<dyn BatchStream>,
        right_key_fields: &[PathExpr],
        memory: MemoryTracker,
    ) -> StreamResult<Arc<Self>> {
        Self::build_in(right, right_key_fields, Self::build_tracker(memory))
    }

    /// The tracker a join's tables are charged to: the query's when it has a budget, otherwise
    /// the default build ceiling. A left-side build charges both of its tables to one of these.
    pub(crate) fn build_tracker(memory: MemoryTracker) -> MemoryTracker {
        if memory.limit().is_some() {
            memory
        } else {
            MemoryTracker::new(Some(DEFAULT_BUILD_MEMORY_LIMIT))
        }
    }

    /// [`Self::build`] charged to `tracker` (see [`Self::build_tracker`]).
    pub(crate) fn build_in(
        mut right: Box<dyn BatchStream>,
        right_key_fields: &[PathExpr],
        tracker: MemoryTracker,
    ) -> StreamResult<Arc<Self>> {
        let names = right.schema().names.clone();
        let scopes = right.scopes().to_vec();
        let num_cols = names.len();
        let mut columns: Vec<BuildColumn> = (0..num_cols).map(|_| BuildColumn::new()).collect();
        let mut first_row_present = vec![false; num_cols];
        let mut saw_any_row = false;

        let mut reservation = MemoryReservation::new(tracker);

        // Resolve key paths once against right schema + scopes.
        let resolved_keys: Vec<Option<(usize, usize)>> = right_key_fields
            .iter()
            .map(|p| resolve_column_path(&names, &scopes, p))
            .collect();
        let direct_single_key = if right_key_fields.len() == 1 {
            resolved_keys[0]
                .filter(|&(_, next)| next >= right_key_fields[0].path_segments.len())
                .map(|(col_idx, _)| col_idx)
        } else {
            None
        };

        // Collect encoded generic keys on the fly when needed; if we have a single direct key
        // column we can specialize straight from `columns[key_col]` after building!
        let mut generic_key_arena: Vec<u8> = Vec::new();
        let mut generic_key_spans: Vec<(u32, u32)> = Vec::new();
        let mut key_buf: Vec<u8> = Vec::new();
        let mut num_indexed: usize = 0;

        while let Some(batch) = right.next_batch()? {
            for row in 0..batch.len {
                if !batch.selection.is_active(row, batch.len) {
                    continue;
                }
                if !saw_any_row {
                    saw_any_row = true;
                    for (c, col) in batch.columns.iter().enumerate() {
                        first_row_present[c] = !is_column_missing(col, row);
                    }
                }

                // Skip rows with NULL or MISSING join key (SQL: NULL != NULL).
                let mut key_absent = false;
                for (k_idx, key_path) in right_key_fields.iter().enumerate() {
                    let Some((col_idx, next_seg)) = resolved_keys[k_idx] else {
                        key_absent = true;
                        break;
                    };
                    if next_seg >= key_path.path_segments.len() {
                        if is_column_absent(&batch.columns[col_idx], row) {
                            key_absent = true;
                            break;
                        }
                    } else {
                        let v = extract_path_value(&batch, row, key_path, col_idx, next_seg);
                        if matches!(v, Value::Null | Value::Missing) {
                            key_absent = true;
                            break;
                        }
                    }
                }
                if key_absent {
                    continue;
                }

                // Append row into columnar buffers.
                let mut row_bytes: usize = 16; // intrusive chain + hash entry overhead
                for (c, col) in batch.columns.iter().enumerate() {
                    row_bytes = row_bytes.saturating_add(columns[c].append_from(col, row));
                }

                if direct_single_key.is_none() {
                    key_buf.clear();
                    for (k_idx, key_path) in right_key_fields.iter().enumerate() {
                        let (col_idx, next_seg) = resolved_keys[k_idx].expect("checked non-absent");
                        if next_seg >= key_path.path_segments.len() {
                            encode_column(&batch.columns[col_idx], row, &mut key_buf);
                        } else {
                            let val = extract_path_value(&batch, row, key_path, col_idx, next_seg);
                            let tmp = TypedColumn::Mixed {
                                data: vec![val],
                                null: Bitmap::all_set(1),
                                missing: Bitmap::all_set(1),
                            };
                            encode_column(&tmp, 0, &mut key_buf);
                        }
                    }
                    let start = generic_key_arena.len() as u32;
                    generic_key_arena.extend_from_slice(&key_buf);
                    let end = generic_key_arena.len() as u32;
                    generic_key_spans.push((start, end));
                    row_bytes = row_bytes.saturating_add(key_buf.len() + 8);
                }

                reservation.add(row_bytes)?;
                num_indexed += 1;
            }
        }
        right.close();

        // Build the most specialized index from the accumulated rows.
        let index = if num_indexed == 0 {
            JoinHashIndex::Empty
        } else if let Some(key_col) = direct_single_key {
            match &columns[key_col] {
                BuildColumn::Int64 { data, .. } => Self::build_int64_index(data, &mut reservation)?,
                BuildColumn::Utf8 { data, offsets, .. } => Self::build_utf8_index(data, offsets, &mut reservation)?,
                other => Self::build_generic_single_col_index(other, num_indexed, &mut reservation)?,
            }
        } else {
            Self::build_generic_index(generic_key_arena, &generic_key_spans, &mut reservation)?
        };

        Ok(Arc::new(Self {
            columns,
            names,
            scopes,
            first_row_present,
            saw_any_row,
            rows: num_indexed,
            index,
            _memory: reservation,
        }))
    }

    /// The right-side table of a join whose hash table was built on the left input.
    ///
    /// `tagged` is the right input after [`JoinKeyTagOperator`]: its rows whose key some row of
    /// `left` has, in the right input's order, each with the bucket of `left` it falls in as
    /// its last column. The rows are stored like those of [`Self::build`] and chained per
    /// bucket in arrival order; the index then gives, for every row of `left`, the head of its
    /// bucket's chain. Probing it with the rows of `left` in order ([`TableReplayStream`])
    /// yields what probing a table built on the whole right input would
    /// (`bucketJoin_eq_joinSpec`), while retaining only the right rows that match.
    pub(crate) fn build_bucketed(
        mut tagged: Box<dyn BatchStream>,
        left: &HashJoinTable,
        tracker: MemoryTracker,
    ) -> StreamResult<Arc<Self>> {
        let mut names = tagged.schema().names.clone();
        let mut scopes = tagged.scopes().to_vec();
        if names.pop().as_deref() != Some(JOIN_BUCKET_COLUMN) {
            return Err(StreamError::General("join input carries no bucket column".into()));
        }
        scopes.pop();
        let num_cols = names.len();
        let mut columns: Vec<BuildColumn> = (0..num_cols).map(|_| BuildColumn::new()).collect();
        let mut first_row_present = vec![false; num_cols];
        let mut saw_any_row = false;
        let mut buckets: Vec<u32> = Vec::new();
        let mut reservation = MemoryReservation::new(tracker);

        while let Some(batch) = tagged.next_batch()? {
            let Some(TypedColumn::Int64 { data: bucket_of, .. }) = batch.columns.get(num_cols) else {
                return Err(StreamError::General("join input carries no bucket column".into()));
            };
            for row in 0..batch.len {
                if !batch.selection.is_active(row, batch.len) {
                    continue;
                }
                if !saw_any_row {
                    saw_any_row = true;
                    for (c, col) in batch.columns[..num_cols].iter().enumerate() {
                        first_row_present[c] = !is_column_missing(col, row);
                    }
                }
                let mut row_bytes: usize = 16; // chain link + bucket, as charged by `build`
                for (c, col) in batch.columns[..num_cols].iter().enumerate() {
                    row_bytes = row_bytes.saturating_add(columns[c].append_from(col, row));
                }
                buckets.push(bucket_of[row] as u32);
                reservation.add(row_bytes)?;
            }
        }
        tagged.close();

        let index = if buckets.is_empty() {
            JoinHashIndex::Empty
        } else {
            reservation.add(left.rows.saturating_mul(8))?;
            let mut heads = vec![NO_ROW; left.rows];
            let mut matches = vec![0u32; left.rows];
            let mut tails = vec![NO_ROW; left.rows];
            let mut next = vec![NO_ROW; buckets.len()];
            for (idx, &bucket) in buckets.iter().enumerate() {
                let (bucket, row_id) = (bucket as usize, idx as u32);
                if heads[bucket] == NO_ROW {
                    heads[bucket] = row_id;
                } else {
                    next[tails[bucket] as usize] = row_id;
                }
                tails[bucket] = row_id;
                matches[bucket] += 1;
            }
            // A bucket is named by the first left row with its key; the later left rows with
            // that key (after it in the left table's chain) read the same chain.
            let left_next = left.chain_next();
            for bucket in 0..left.rows {
                if tails[bucket] == NO_ROW {
                    continue;
                }
                let (head, count) = (heads[bucket], matches[bucket]);
                let mut cur = left_next[bucket];
                while cur != NO_ROW {
                    heads[cur as usize] = head;
                    matches[cur as usize] = count;
                    cur = left_next[cur as usize];
                }
            }
            JoinHashIndex::ByProbeRow { heads, matches, next }
        };

        Ok(Arc::new(Self {
            columns,
            names,
            scopes,
            first_row_present,
            saw_any_row,
            rows: buckets.len(),
            index,
            _memory: reservation,
        }))
    }

    /// The duplicate chains of the index: `next[row]` is the next stored row with the same key
    /// (or, under [`JoinHashIndex::ByProbeRow`], in the same bucket).
    fn chain_next(&self) -> &[u32] {
        match &self.index {
            JoinHashIndex::Empty => &[],
            JoinHashIndex::DenseInt64 { next, .. }
            | JoinHashIndex::SparseInt64 { next, .. }
            | JoinHashIndex::SingleUtf8 { next, .. }
            | JoinHashIndex::Generic { next, .. }
            | JoinHashIndex::ByProbeRow { next, .. } => next,
        }
    }

    fn build_int64_index(data: &[i64], reservation: &mut MemoryReservation) -> StreamResult<JoinHashIndex> {
        let mut min_key = i64::MAX;
        let mut max_key = i64::MIN;
        for &k in data {
            if k < min_key {
                min_key = k;
            }
            if k > max_key {
                max_key = k;
            }
        }
        let span = (max_key as i128) - (min_key as i128);
        let mut next = vec![NO_ROW; data.len()];

        if (0..=DENSE_INT64_MAX_SPAN).contains(&span) {
            let len = (span as usize) + 1;
            reservation.add(len * 4)?;
            let mut heads = vec![NO_ROW; len];
            let mut tails = vec![NO_ROW; len];
            for (idx, &k) in data.iter().enumerate() {
                let slot = k.wrapping_sub(min_key) as usize;
                let row_id = idx as u32;
                if heads[slot] == NO_ROW {
                    heads[slot] = row_id;
                    tails[slot] = row_id;
                } else {
                    next[tails[slot] as usize] = row_id;
                    tails[slot] = row_id;
                }
            }
            return Ok(JoinHashIndex::DenseInt64 { min_key, heads, next });
        }

        // Sparse Int64 hash table preserving build order via (key, head, tail).
        let mut build_table: HashTable<(i64, u32, u32)> = HashTable::with_capacity(data.len());
        for (idx, &k) in data.iter().enumerate() {
            let row_id = idx as u32;
            let h = hash_i64(k);
            if let Some((_, _, tail)) = build_table.find_mut(h, |&(ek, _, _)| ek == k) {
                next[*tail as usize] = row_id;
                *tail = row_id;
            } else {
                build_table.insert_unique(h, (k, row_id, row_id), |&(ek, _, _)| hash_i64(ek));
            }
        }
        let mut table: HashTable<(i64, u32)> = HashTable::with_capacity(build_table.len());
        for (k, head, _) in build_table {
            table.insert_unique(hash_i64(k), (k, head), |&(ek, _)| hash_i64(ek));
        }
        Ok(JoinHashIndex::SparseInt64 {
            min_key,
            max_key,
            table,
            next,
        })
    }

    fn build_utf8_index(
        data: &[u8],
        offsets: &[u32],
        reservation: &mut MemoryReservation,
    ) -> StreamResult<JoinHashIndex> {
        let n = offsets.len().saturating_sub(1);
        let hasher = DefaultHashBuilder::default();
        let mut arena: Vec<u8> = Vec::new();
        let mut spans: Vec<(u32, u32)> = Vec::new();
        let mut build_table: HashTable<(u32, u32, u32)> = HashTable::with_capacity(n);
        let mut next = vec![NO_ROW; n];

        for idx in 0..n {
            let s = offsets[idx] as usize;
            let e = offsets[idx + 1] as usize;
            let slice = &data[s..e];
            let h = hash_bytes(&hasher, slice);
            let row_id = idx as u32;
            if let Some((_, _, tail)) = build_table.find_mut(h, |&(span_idx, _, _)| {
                let (as_, ae) = spans[span_idx as usize];
                &arena[as_ as usize..ae as usize] == slice
            }) {
                next[*tail as usize] = row_id;
                *tail = row_id;
            } else {
                let span_idx = spans.len() as u32;
                let a_start = arena.len() as u32;
                arena.extend_from_slice(slice);
                let a_end = arena.len() as u32;
                spans.push((a_start, a_end));
                build_table.insert_unique(h, (span_idx, row_id, row_id), |&(si, _, _)| {
                    let (as_, ae) = spans[si as usize];
                    hash_bytes(&hasher, &arena[as_ as usize..ae as usize])
                });
            }
        }
        reservation.add(arena.len() + spans.len() * 8)?;
        let mut table: HashTable<(u32, u32)> = HashTable::with_capacity(build_table.len());
        for (span_idx, head, _) in build_table {
            let (as_, ae) = spans[span_idx as usize];
            let h = hash_bytes(&hasher, &arena[as_ as usize..ae as usize]);
            table.insert_unique(h, (span_idx, head), |&(si, _)| {
                let (s, e) = spans[si as usize];
                hash_bytes(&hasher, &arena[s as usize..e as usize])
            });
        }
        Ok(JoinHashIndex::SingleUtf8 {
            arena,
            spans,
            table,
            next,
            hasher,
        })
    }

    fn build_generic_single_col_index(
        col: &BuildColumn,
        num_rows: usize,
        reservation: &mut MemoryReservation,
    ) -> StreamResult<JoinHashIndex> {
        let all_indices: Vec<u32> = (0..num_rows as u32).collect();
        let typed = col.gather(&all_indices, UnmatchedFill::Missing);
        let mut arena = Vec::new();
        let mut spans = Vec::with_capacity(num_rows);
        let mut buf = Vec::new();
        for row in 0..num_rows {
            buf.clear();
            encode_column(&typed, row, &mut buf);
            let s = arena.len() as u32;
            arena.extend_from_slice(&buf);
            let e = arena.len() as u32;
            spans.push((s, e));
        }
        Self::build_generic_index(arena, &spans, reservation)
    }

    fn build_generic_index(
        raw_arena: Vec<u8>,
        raw_spans: &[(u32, u32)],
        reservation: &mut MemoryReservation,
    ) -> StreamResult<JoinHashIndex> {
        let n = raw_spans.len();
        let hasher = DefaultHashBuilder::default();
        let mut arena: Vec<u8> = Vec::new();
        let mut spans: Vec<(u32, u32)> = Vec::new();
        let mut build_table: HashTable<(u32, u32, u32)> = HashTable::with_capacity(n);
        let mut next = vec![NO_ROW; n];

        for (idx, &(rs, re)) in raw_spans.iter().enumerate() {
            let slice = &raw_arena[rs as usize..re as usize];
            let h = hash_bytes(&hasher, slice);
            let row_id = idx as u32;
            if let Some((_, _, tail)) = build_table.find_mut(h, |&(span_idx, _, _)| {
                let (as_, ae) = spans[span_idx as usize];
                &arena[as_ as usize..ae as usize] == slice
            }) {
                next[*tail as usize] = row_id;
                *tail = row_id;
            } else {
                let span_idx = spans.len() as u32;
                let a_start = arena.len() as u32;
                arena.extend_from_slice(slice);
                let a_end = arena.len() as u32;
                spans.push((a_start, a_end));
                build_table.insert_unique(h, (span_idx, row_id, row_id), |&(si, _, _)| {
                    let (as_, ae) = spans[si as usize];
                    hash_bytes(&hasher, &arena[as_ as usize..ae as usize])
                });
            }
        }
        reservation.add(arena.len() + spans.len() * 8)?;
        let mut table: HashTable<(u32, u32)> = HashTable::with_capacity(build_table.len());
        for (span_idx, head, _) in build_table {
            let (as_, ae) = spans[span_idx as usize];
            let h = hash_bytes(&hasher, &arena[as_ as usize..ae as usize]);
            table.insert_unique(h, (span_idx, head), |&(si, _)| {
                let (s, e) = spans[si as usize];
                hash_bytes(&hasher, &arena[s as usize..e as usize])
            });
        }
        Ok(JoinHashIndex::Generic {
            arena,
            spans,
            table,
            next,
            hasher,
        })
    }

    pub(crate) fn output_plan(
        &self,
        left_schema: &BatchSchema,
        left_scopes: &[ColumnScope],
        join_type: LogicalJoinType,
        projections: Option<&ScopedProjections>,
    ) -> JoinOutputPlan {
        let mut names = left_schema.names.clone();
        let mut types = left_schema.types.clone();
        let mut scopes = left_scopes.to_vec();
        let mut right_specs = Vec::new();

        for (c, rname) in self.names.iter().enumerate() {
            let rtype = self.columns[c].column_type();
            let rscope = self.scopes.get(c).cloned();
            let left_bare_col = left_schema
                .names
                .iter()
                .zip(left_scopes.iter())
                .rposition(|(n, s)| s.allows_bare() && n == rname);

            match join_type {
                LogicalJoinType::Inner => {
                    let scope = rscope.unwrap_or(ColumnScope::BareOnly);
                    if let (
                        ColumnScope::Both {
                            alias,
                            preserve_bare: true,
                        },
                        Some(lcol),
                    ) = (&scope, left_bare_col)
                    {
                        // A qualified reference (`alias.col`) must keep `MISSING` when the right
                        // cell is absent, never falling back to the left table's bare column.
                        // Emit a dedicated `QualifiedOnly` slot without fallback, and a `BareOnly`
                        // slot with left fallback only when bare `col` is referenced.
                        let want_qual = projections.is_none_or(|p| p.is_qualified(alias, rname));
                        let want_bare = projections.is_none_or(|p| p.is_bare(rname));
                        if want_qual || !want_bare {
                            names.push(rname.clone());
                            types.push(rtype.clone());
                            scopes.push(ColumnScope::QualifiedOnly { alias: alias.clone() });
                            right_specs.push(RightOutputCol {
                                right_col: c,
                                unmatched: UnmatchedFill::Missing,
                                left_bare_fallback: None,
                                unmatched_null: false,
                            });
                        }
                        if want_bare {
                            names.push(rname.clone());
                            types.push(ColumnType::Mixed);
                            scopes.push(ColumnScope::BareOnly);
                            right_specs.push(RightOutputCol {
                                right_col: c,
                                unmatched: UnmatchedFill::Missing,
                                left_bare_fallback: Some(lcol),
                                unmatched_null: false,
                            });
                        }
                    } else {
                        let fallback = if scope.allows_bare() { left_bare_col } else { None };
                        names.push(rname.clone());
                        types.push(if fallback.is_some() { ColumnType::Mixed } else { rtype });
                        scopes.push(scope);
                        right_specs.push(RightOutputCol {
                            right_col: c,
                            unmatched: UnmatchedFill::Missing,
                            left_bare_fallback: fallback,
                            unmatched_null: false,
                        });
                    }
                }
                LogicalJoinType::Left | LogicalJoinType::Right => {
                    if !self.saw_any_row {
                        // Empty right table: no bare override; qualified references resolve to MISSING.
                        if let Some(ColumnScope::Both { alias, .. } | ColumnScope::QualifiedOnly { alias }) = rscope {
                            names.push(rname.clone());
                            types.push(ColumnType::Mixed);
                            scopes.push(ColumnScope::QualifiedOnly { alias });
                            right_specs.push(RightOutputCol {
                                right_col: c,
                                unmatched: UnmatchedFill::Missing,
                                left_bare_fallback: None,
                                unmatched_null: false,
                            });
                        }
                        continue;
                    }
                    let (alias_opt, preserve_bare) = match &rscope {
                        Some(ColumnScope::Both { alias, preserve_bare }) => (Some(alias.as_str()), *preserve_bare),
                        Some(ColumnScope::QualifiedOnly { alias }) => (Some(alias.as_str()), false),
                        Some(ColumnScope::BareOnly) | None => (None, true),
                    };
                    let want_qual =
                        alias_opt.is_some_and(|alias| projections.is_none_or(|p| p.is_qualified(alias, rname)));
                    let want_bare = preserve_bare && projections.is_none_or(|p| p.is_bare(rname));

                    // Emit QualifiedOnly column when accessed as `alias.col` (unmatched -> MISSING).
                    if want_qual || !want_bare {
                        if let Some(alias) = alias_opt {
                            names.push(rname.clone());
                            types.push(rtype.clone());
                            scopes.push(ColumnScope::QualifiedOnly {
                                alias: alias.to_string(),
                            });
                            right_specs.push(RightOutputCol {
                                right_col: c,
                                unmatched: UnmatchedFill::Missing,
                                left_bare_fallback: None,
                                unmatched_null: false,
                            });
                        }
                    }
                    // Emit BareOnly column when accessed bare (unmatched -> NULL if in row 0, else left fallback).
                    if want_bare {
                        let unmatched_null = self.first_row_present[c];
                        let unmatched = if unmatched_null {
                            UnmatchedFill::Null
                        } else {
                            UnmatchedFill::Missing
                        };
                        names.push(rname.clone());
                        types.push(if left_bare_col.is_some() {
                            ColumnType::Mixed
                        } else {
                            rtype
                        });
                        scopes.push(ColumnScope::BareOnly);
                        right_specs.push(RightOutputCol {
                            right_col: c,
                            unmatched,
                            left_bare_fallback: left_bare_col,
                            unmatched_null,
                        });
                    }
                }
            }
        }

        // Residual evaluation schema: all candidates are matched rows, so every right column
        // uses its natural matched scope (`Both`/`QualifiedOnly`).
        let mut residual_names = left_schema.names.clone();
        let mut residual_scopes = left_scopes.to_vec();
        let mut residual_right_specs = Vec::with_capacity(self.names.len());
        for (c, rname) in self.names.iter().enumerate() {
            let scope = self.scopes.get(c).cloned().unwrap_or(ColumnScope::BareOnly);
            let left_bare_col = if scope.allows_bare() {
                left_schema
                    .names
                    .iter()
                    .zip(left_scopes.iter())
                    .rposition(|(n, s)| s.allows_bare() && n == rname)
            } else {
                None
            };
            if let (
                ColumnScope::Both {
                    alias,
                    preserve_bare: true,
                },
                Some(lcol),
            ) = (&scope, left_bare_col)
            {
                residual_names.push(rname.clone());
                residual_scopes.push(ColumnScope::QualifiedOnly { alias: alias.clone() });
                residual_right_specs.push(RightOutputCol {
                    right_col: c,
                    unmatched: UnmatchedFill::Missing,
                    left_bare_fallback: None,
                    unmatched_null: false,
                });
                residual_names.push(rname.clone());
                residual_scopes.push(ColumnScope::BareOnly);
                residual_right_specs.push(RightOutputCol {
                    right_col: c,
                    unmatched: UnmatchedFill::Missing,
                    left_bare_fallback: Some(lcol),
                    unmatched_null: false,
                });
            } else {
                residual_names.push(rname.clone());
                residual_scopes.push(scope);
                residual_right_specs.push(RightOutputCol {
                    right_col: c,
                    unmatched: UnmatchedFill::Missing,
                    left_bare_fallback: left_bare_col,
                    unmatched_null: false,
                });
            }
        }

        JoinOutputPlan {
            schema: BatchSchema { names, types },
            scopes,
            right_specs,
            residual_names,
            residual_scopes,
            residual_right_specs,
        }
    }

    #[inline]
    fn probe_int64_head(&self, key: i64) -> u32 {
        match &self.index {
            JoinHashIndex::DenseInt64 { min_key, heads, .. } => {
                if key >= *min_key {
                    let delta = key.wrapping_sub(*min_key) as u64;
                    if delta < heads.len() as u64 {
                        heads[delta as usize]
                    } else {
                        NO_ROW
                    }
                } else {
                    NO_ROW
                }
            }
            JoinHashIndex::SparseInt64 {
                min_key,
                max_key,
                table,
                ..
            } => {
                if key < *min_key || key > *max_key {
                    return NO_ROW;
                }
                table
                    .find(hash_i64(key), |&(ek, _)| ek == key)
                    .map_or(NO_ROW, |&(_, h)| h)
            }
            _ => NO_ROW,
        }
    }

    #[inline]
    fn probe_utf8_head(&self, bytes: &[u8]) -> u32 {
        let JoinHashIndex::SingleUtf8 {
            arena,
            spans,
            table,
            hasher,
            ..
        } = &self.index
        else {
            return NO_ROW;
        };
        let h = hash_bytes(hasher, bytes);
        table
            .find(h, |&(si, _)| {
                let (s, e) = spans[si as usize];
                &arena[s as usize..e as usize] == bytes
            })
            .map_or(NO_ROW, |&(_, head)| head)
    }

    #[inline]
    fn probe_generic_head(&self, encoded: &[u8]) -> u32 {
        let JoinHashIndex::Generic {
            arena,
            spans,
            table,
            hasher,
            ..
        } = &self.index
        else {
            return NO_ROW;
        };
        let h = hash_bytes(hasher, encoded);
        table
            .find(h, |&(si, _)| {
                let (s, e) = spans[si as usize];
                &arena[s as usize..e as usize] == encoded
            })
            .map_or(NO_ROW, |&(_, head)| head)
    }

    /// The first stored row whose key equals the key of `row` in `batch` (`NO_ROW` when there
    /// is none, or the row's key is `NULL`/`MISSING`); the rest follow in [`Self::chain_next`].
    /// `key_fields` are the probing side's key paths, `resolved` their columns in `batch`.
    /// Inlined into its two loops, the probe's and the tag operator's.
    #[inline(always)]
    fn probe_head(
        &self,
        key_fields: &[PathExpr],
        resolved: &[Option<(usize, usize)>],
        key_buf: &mut Vec<u8>,
        batch: &ColumnBatch,
        row: usize,
    ) -> u32 {
        match &self.index {
            JoinHashIndex::Empty | JoinHashIndex::ByProbeRow { .. } => NO_ROW,
            JoinHashIndex::DenseInt64 { .. } | JoinHashIndex::SparseInt64 { .. } => {
                let Some((col_idx, next_seg)) = resolved[0] else {
                    return NO_ROW;
                };
                let key_opt = if next_seg >= key_fields[0].path_segments.len() {
                    match &batch.columns[col_idx] {
                        TypedColumn::Int64 { data, null, missing } => {
                            if missing.is_set(row) && null.is_set(row) {
                                Some(data[row])
                            } else {
                                None
                            }
                        }
                        TypedColumn::Float64 { data, null, missing } => {
                            if missing.is_set(row) && null.is_set(row) {
                                crate::common::types::f64_to_exact_i64(data[row])
                            } else {
                                None
                            }
                        }
                        TypedColumn::Mixed { data, null, missing } => {
                            if missing.is_set(row) && null.is_set(row) {
                                match data[row] {
                                    Value::Int(v) => Some(v),
                                    Value::Float(f) => crate::common::types::f64_to_exact_i64(f.into_inner()),
                                    _ => None,
                                }
                            } else {
                                None
                            }
                        }
                        _ => None,
                    }
                } else {
                    match extract_path_value(batch, row, &key_fields[0], col_idx, next_seg) {
                        Value::Int(v) => Some(v),
                        Value::Float(f) => crate::common::types::f64_to_exact_i64(f.into_inner()),
                        _ => None,
                    }
                };
                key_opt.map_or(NO_ROW, |key| self.probe_int64_head(key))
            }
            JoinHashIndex::SingleUtf8 { .. } => {
                let Some((col_idx, next_seg)) = resolved[0] else {
                    return NO_ROW;
                };
                let owned_bytes: Option<Vec<u8>>;
                let slice_opt: Option<&[u8]> = if next_seg >= key_fields[0].path_segments.len() {
                    match &batch.columns[col_idx] {
                        TypedColumn::Utf8 {
                            data,
                            offsets,
                            null,
                            missing,
                        } => {
                            if missing.is_set(row) && null.is_set(row) {
                                Some(&data[offsets[row] as usize..offsets[row + 1] as usize])
                            } else {
                                None
                            }
                        }
                        TypedColumn::DictUtf8 {
                            dict_data,
                            dict_offsets,
                            codes,
                            null,
                            missing,
                        } => {
                            if missing.is_set(row) && null.is_set(row) {
                                let code = codes[row] as usize;
                                Some(&dict_data[dict_offsets[code] as usize..dict_offsets[code + 1] as usize])
                            } else {
                                None
                            }
                        }
                        TypedColumn::Mixed { data, null, missing } => {
                            if missing.is_set(row) && null.is_set(row) {
                                match &data[row] {
                                    Value::String(s) => Some(s.as_bytes()),
                                    _ => None,
                                }
                            } else {
                                None
                            }
                        }
                        _ => None,
                    }
                } else {
                    owned_bytes = match extract_path_value(batch, row, &key_fields[0], col_idx, next_seg) {
                        Value::String(s) => Some(s.as_bytes().to_vec()),
                        _ => None,
                    };
                    owned_bytes.as_deref()
                };
                slice_opt.map_or(NO_ROW, |bytes| self.probe_utf8_head(bytes))
            }
            JoinHashIndex::Generic { .. } => {
                key_buf.clear();
                for (k_idx, key_path) in key_fields.iter().enumerate() {
                    let Some((col_idx, next_seg)) = resolved[k_idx] else {
                        return NO_ROW;
                    };
                    if next_seg >= key_path.path_segments.len() {
                        if is_column_absent(&batch.columns[col_idx], row) {
                            return NO_ROW;
                        }
                        encode_column(&batch.columns[col_idx], row, key_buf);
                    } else {
                        let v = extract_path_value(batch, row, key_path, col_idx, next_seg);
                        if matches!(v, Value::Null | Value::Missing) {
                            return NO_ROW;
                        }
                        let tmp = TypedColumn::Mixed {
                            data: vec![v],
                            null: Bitmap::all_set(1),
                            missing: Bitmap::all_set(1),
                        };
                        encode_column(&tmp, 0, key_buf);
                    }
                }
                self.probe_generic_head(key_buf)
            }
        }
    }
}

#[derive(Clone)]
struct RightOutputCol {
    right_col: usize,
    unmatched: UnmatchedFill,
    left_bare_fallback: Option<usize>,
    unmatched_null: bool,
}

#[derive(Clone)]
pub(crate) struct JoinOutputPlan {
    pub(crate) schema: BatchSchema,
    pub(crate) scopes: Vec<ColumnScope>,
    right_specs: Vec<RightOutputCol>,
    residual_names: Vec<String>,
    residual_scopes: Vec<ColumnScope>,
    residual_right_specs: Vec<RightOutputCol>,
}

/// Vectorized probe operator for `INNER` and `LEFT` hash joins over an immutable
/// `Arc<HashJoinTable>`. Safe to instantiate independently in every morsel worker thread.
pub(crate) struct BatchHashJoinOperator {
    left: Box<dyn BatchStream>,
    table: Arc<HashJoinTable>,
    left_key_fields: Vec<PathExpr>,
    resolved_left_keys: Vec<Option<(usize, usize)>>,
    residual: Option<Formula>,
    join_type: LogicalJoinType,
    variables: Variables,
    registry: Arc<FunctionRegistry>,
    plan: JoinOutputPlan,
    /// Pending output batches when a 1-to-many probe produces > BATCH_SIZE rows.
    pending: VecDeque<ColumnBatch>,
    /// Reusable scratch vectors avoiding per-batch allocations.
    left_indices: Vec<u32>,
    right_indices: Vec<u32>,
    key_buf: Vec<u8>,
    /// Rows of `left` read before the batch being probed ([`JoinHashIndex::ByProbeRow`]).
    probe_base: usize,
    failed: DeferredError,
}

impl BatchHashJoinOperator {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        left: Box<dyn BatchStream>,
        table: Arc<HashJoinTable>,
        left_key_fields: Vec<PathExpr>,
        residual: Option<Formula>,
        join_type: LogicalJoinType,
        projections: Option<&ScopedProjections>,
        variables: Variables,
        registry: Arc<FunctionRegistry>,
    ) -> Self {
        let left_schema = left.schema().clone();
        let left_scopes = left.scopes().to_vec();
        let resolved_left_keys = left_key_fields
            .iter()
            .map(|p| resolve_column_path(&left_schema.names, &left_scopes, p))
            .collect();
        let plan = table.output_plan(&left_schema, &left_scopes, join_type, projections);
        let residual = residual.map(|f| f.fold_constants());
        Self {
            left,
            table,
            left_key_fields,
            resolved_left_keys,
            residual,
            join_type,
            variables,
            registry,
            plan,
            pending: VecDeque::new(),
            left_indices: Vec::with_capacity(BATCH_SIZE),
            right_indices: Vec::with_capacity(BATCH_SIZE),
            key_buf: Vec::new(),
            probe_base: 0,
            failed: DeferredError::default(),
        }
    }

    /// The position in the left table of the first row `left` yields, for a join built on
    /// the left input whose rows are replayed in ranges ([`BucketJoinSource`]).
    fn with_probe_base(mut self, base: usize) -> Self {
        self.probe_base = base;
        self
    }

    /// Collect hash-table matches for a single active probe row `row`.
    /// Appends matched `(row, right_idx)` pairs into `left_out`/`right_out` and returns
    /// the number of matches appended.
    #[inline(always)]
    fn probe_row(
        &mut self,
        batch: &ColumnBatch,
        row: usize,
        left_out: &mut Vec<u32>,
        right_out: &mut Vec<u32>,
    ) -> usize {
        let mut cur = match &self.table.index {
            JoinHashIndex::Empty => return 0,
            // The probe rows are the left table's rows in order (`TableReplayStream`).
            JoinHashIndex::ByProbeRow { heads, .. } => heads[self.probe_base + row],
            _ => self.table.probe_head(
                &self.left_key_fields,
                &self.resolved_left_keys,
                &mut self.key_buf,
                batch,
                row,
            ),
        };
        let next = self.table.chain_next();
        let row_u32 = row as u32;
        let mut count = 0;
        while cur != NO_ROW {
            left_out.push(row_u32);
            right_out.push(cur);
            count += 1;
            cur = next[cur as usize];
        }
        count
    }

    /// Materialize one output batch from `(left_slice, right_slice)` using the final output plan.
    /// When `can_move_left` is true and `left_slice` is `0..left_batch.len`, left columns are
    /// moved zero-copy without calling `gather`.
    fn materialize_output(
        &self,
        left_batch: &mut ColumnBatch,
        left_slice: &[u32],
        right_slice: &[u32],
        is_identity_left: bool,
        can_move_left: bool,
    ) -> ColumnBatch {
        let mut out_cols = Vec::with_capacity(self.plan.schema.names.len());
        let needs_left_after = self
            .plan
            .right_specs
            .iter()
            .any(|spec| spec.left_bare_fallback.is_some());

        if is_identity_left && can_move_left && !needs_left_after {
            out_cols.extend(std::mem::take(&mut left_batch.columns));
        } else if is_identity_left && !needs_left_after {
            out_cols.extend(left_batch.columns.iter().cloned());
        } else {
            for col in &left_batch.columns {
                out_cols.push(col.gather(left_slice));
            }
        }

        for spec in &self.plan.right_specs {
            let build_col = &self.table.columns[spec.right_col];
            let col = if let Some(left_fb_idx) = spec.left_bare_fallback {
                build_col.gather_bare_with_fallback(
                    right_slice,
                    &left_batch.columns[left_fb_idx],
                    left_slice,
                    spec.unmatched_null,
                )
            } else {
                build_col.gather(right_slice, spec.unmatched)
            };
            out_cols.push(col);
        }

        ColumnBatch {
            columns: out_cols,
            names: self.plan.schema.names.clone(),
            selection: SelectionVector::All,
            len: left_slice.len(),
        }
    }

    /// Materialize a candidate batch for residual predicate evaluation (all pairs are matched).
    fn materialize_residual_candidates(
        &self,
        left_batch: &ColumnBatch,
        cand_left: &[u32],
        cand_right: &[u32],
    ) -> ColumnBatch {
        let mut out_cols = Vec::with_capacity(self.plan.residual_names.len());
        for col in &left_batch.columns {
            out_cols.push(col.gather(cand_left));
        }
        for spec in &self.plan.residual_right_specs {
            let build_col = &self.table.columns[spec.right_col];
            let col = if let Some(left_fb_idx) = spec.left_bare_fallback {
                build_col.gather_bare_with_fallback(cand_right, &left_batch.columns[left_fb_idx], cand_left, false)
            } else {
                build_col.gather(cand_right, UnmatchedFill::Missing)
            };
            out_cols.push(col);
        }
        ColumnBatch {
            columns: out_cols,
            names: self.plan.residual_names.clone(),
            selection: SelectionVector::All,
            len: cand_left.len(),
        }
    }

    /// Probe one input batch without a residual predicate (hot vectorized path).
    fn probe_batch_no_residual(&mut self, mut left_batch: ColumnBatch) -> Option<ColumnBatch> {
        let mut left_indices = std::mem::take(&mut self.left_indices);
        let mut right_indices = std::mem::take(&mut self.right_indices);
        left_indices.clear();
        right_indices.clear();

        let is_left_join = self.join_type == LogicalJoinType::Left;
        let mut is_identity = matches!(left_batch.selection, SelectionVector::All);

        // Tight specialized loop for DenseInt64 + All-selected Int64 probe column (e.g. s_join_100mb).
        let fast_dense_int64 = if let (
            JoinHashIndex::DenseInt64 { min_key, heads, next },
            Some((col_idx, next_seg)),
            SelectionVector::All,
        ) = (&self.table.index, self.resolved_left_keys[0], &left_batch.selection)
        {
            if next_seg >= self.left_key_fields[0].path_segments.len() {
                if let TypedColumn::Int64 { data, null, missing } = &left_batch.columns[col_idx] {
                    let min_k = *min_key;
                    let heads_len = heads.len() as u64;
                    let all_present = left_batch.columns[col_idx].all_present(left_batch.len);
                    for row in 0..left_batch.len {
                        let valid = all_present || (missing.is_set(row) && null.is_set(row));
                        let mut cur = if valid {
                            let k = data[row];
                            if k >= min_k {
                                let delta = k.wrapping_sub(min_k) as u64;
                                if delta < heads_len {
                                    heads[delta as usize]
                                } else {
                                    NO_ROW
                                }
                            } else {
                                NO_ROW
                            }
                        } else {
                            NO_ROW
                        };
                        if cur == NO_ROW {
                            if is_left_join {
                                left_indices.push(row as u32);
                                right_indices.push(NO_ROW);
                            } else {
                                is_identity = false;
                            }
                        } else {
                            let mut count = 0usize;
                            while cur != NO_ROW {
                                left_indices.push(row as u32);
                                right_indices.push(cur);
                                count += 1;
                                cur = next[cur as usize];
                            }
                            if count != 1 {
                                is_identity = false;
                            }
                        }
                    }
                    true
                } else {
                    false
                }
            } else {
                false
            }
        } else {
            false
        };

        if !fast_dense_int64 {
            for row in 0..left_batch.len {
                if !left_batch.selection.is_active(row, left_batch.len) {
                    continue;
                }
                let matched = self.probe_row(&left_batch, row, &mut left_indices, &mut right_indices);
                if matched == 0 {
                    if is_left_join {
                        left_indices.push(row as u32);
                        right_indices.push(NO_ROW);
                    } else {
                        is_identity = false;
                    }
                } else if matched != 1 {
                    is_identity = false;
                }
            }
        }

        let total = left_indices.len();
        let first = if total == 0 {
            None
        } else if total <= BATCH_SIZE {
            Some(self.materialize_output(&mut left_batch, &left_indices, &right_indices, is_identity, true))
        } else {
            let mut offset = 0;
            while offset < total {
                let end = (offset + BATCH_SIZE).min(total);
                let chunk = self.materialize_output(
                    &mut left_batch,
                    &left_indices[offset..end],
                    &right_indices[offset..end],
                    false,
                    false,
                );
                self.pending.push_back(chunk);
                offset = end;
            }
            self.pending.pop_front()
        };

        self.left_indices = left_indices;
        self.right_indices = right_indices;
        first
    }

    /// Probe one input batch with a residual predicate, preserving exact row-by-row error
    /// order and LEFT JOIN unmatched fallback when all candidates fail the residual.
    fn probe_batch_with_residual(&mut self, mut left_batch: ColumnBatch) -> StreamResult<Option<ColumnBatch>> {
        let residual = self.residual.clone().expect("residual present");
        let is_left_join = self.join_type == LogicalJoinType::Left;

        // Track candidate pairs and per-probe-row spans `(left_row, start_cand, end_cand)`.
        let mut cand_left: Vec<u32> = Vec::with_capacity(BATCH_SIZE);
        let mut cand_right: Vec<u32> = Vec::with_capacity(BATCH_SIZE);
        let mut probe_spans: Vec<(u32, usize, usize)> = Vec::with_capacity(left_batch.len);

        for row in 0..left_batch.len {
            if !left_batch.selection.is_active(row, left_batch.len) {
                continue;
            }
            let start = cand_left.len();
            self.probe_row(&left_batch, row, &mut cand_left, &mut cand_right);
            let end = cand_left.len();
            probe_spans.push((row as u32, start, end));
        }

        let mut final_left: Vec<u32> = Vec::with_capacity(probe_spans.len());
        let mut final_right: Vec<u32> = Vec::with_capacity(probe_spans.len());
        let mut residual_error: Option<StreamError> = None;

        if cand_left.is_empty() {
            if is_left_join {
                for (row, _, _) in probe_spans {
                    final_left.push(row);
                    final_right.push(NO_ROW);
                }
            }
        } else {
            // Evaluate candidates in chunks so M*N candidate batches stay bounded.
            let mut span_cursor = 0;
            'chunks: while span_cursor < probe_spans.len() {
                let chunk_span_start = span_cursor;
                let cand_start = probe_spans[span_cursor].1;
                let mut cand_end = probe_spans[span_cursor].2;
                span_cursor += 1;
                while span_cursor < probe_spans.len() && (cand_end - cand_start) < BATCH_SIZE {
                    let next_end = probe_spans[span_cursor].2;
                    if next_end - cand_start > BATCH_SIZE * 2 && cand_end > cand_start {
                        break;
                    }
                    cand_end = next_end;
                    span_cursor += 1;
                }

                if cand_start == cand_end {
                    if is_left_join {
                        for &(row, _, _) in &probe_spans[chunk_span_start..span_cursor] {
                            final_left.push(row);
                            final_right.push(NO_ROW);
                        }
                    }
                    continue;
                }

                let cand_batch = self.materialize_residual_candidates(
                    &left_batch,
                    &cand_left[cand_start..cand_end],
                    &cand_right[cand_start..cand_end],
                );
                match evaluate_batch_predicate_in_row_order_scoped(
                    &residual,
                    &cand_batch,
                    &self.plan.residual_scopes,
                    &self.variables,
                    &self.registry,
                ) {
                    Ok(passed) => {
                        for &(row, s, e) in &probe_spans[chunk_span_start..span_cursor] {
                            let mut any_passed = false;
                            for global_c in s..e {
                                if passed.is_set(global_c - cand_start) {
                                    final_left.push(cand_left[global_c]);
                                    final_right.push(cand_right[global_c]);
                                    any_passed = true;
                                }
                            }
                            if !any_passed && is_left_join {
                                final_left.push(row);
                                final_right.push(NO_ROW);
                            }
                        }
                    }
                    Err(failure) => {
                        let fail_global = cand_start + failure.failed_row;
                        for &(row, s, e) in &probe_spans[chunk_span_start..span_cursor] {
                            if e <= fail_global {
                                // Entire probe row completed strictly before the failing candidate.
                                let mut any_passed = false;
                                for global_c in s..e {
                                    if failure.passed.is_set(global_c - cand_start) {
                                        final_left.push(cand_left[global_c]);
                                        final_right.push(cand_right[global_c]);
                                        any_passed = true;
                                    }
                                }
                                if !any_passed && is_left_join {
                                    final_left.push(row);
                                    final_right.push(NO_ROW);
                                }
                            } else {
                                // Probe row owning the failing candidate: emit passing candidates
                                // before `fail_global`, do NOT emit unmatched NULL row.
                                for global_c in s..fail_global {
                                    if failure.passed.is_set(global_c - cand_start) {
                                        final_left.push(cand_left[global_c]);
                                        final_right.push(cand_right[global_c]);
                                    }
                                }
                                break;
                            }
                        }
                        residual_error = Some(failure.error);
                        break 'chunks;
                    }
                }
            }
        }

        let total = final_left.len();
        if total > 0 {
            let mut offset = 0;
            while offset < total {
                let end = (offset + BATCH_SIZE).min(total);
                let chunk = self.materialize_output(
                    &mut left_batch,
                    &final_left[offset..end],
                    &final_right[offset..end],
                    false,
                    false,
                );
                self.pending.push_back(chunk);
                offset = end;
            }
        }

        if let Some(err) = residual_error {
            if let Some(first) = self.pending.pop_front() {
                if self.pending.is_empty() {
                    return self.failed.defer(first, err);
                }
                // Defer error until all prefix chunks in `pending` have been emitted.
                let _ = self.failed.defer(
                    ColumnBatch {
                        columns: vec![],
                        names: vec![],
                        selection: SelectionVector::All,
                        len: 1,
                    },
                    err,
                );
                return Ok(Some(first));
            }
            return Err(err);
        }

        Ok(self.pending.pop_front())
    }
}

impl BatchStream for BatchHashJoinOperator {
    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        if let Some(batch) = self.pending.pop_front() {
            return Ok(Some(batch));
        }
        self.failed.raise()?;

        while let Some(left_batch) = self.left.next_batch()? {
            let rows = left_batch.len;
            let produced = if self.residual.is_some() {
                self.probe_batch_with_residual(left_batch)?
            } else {
                self.probe_batch_no_residual(left_batch)
            };
            self.probe_base += rows;
            if let Some(batch) = produced {
                return Ok(Some(batch));
            }
        }
        Ok(None)
    }

    fn schema(&self) -> &BatchSchema {
        &self.plan.schema
    }

    fn scopes(&self) -> &[ColumnScope] {
        &self.plan.scopes
    }

    fn close(&self) {
        self.left.close();
    }
}

/// Tags the rows of a join's right input with the bucket of the left table their key falls in
/// (`tagRow` in `lean/Logq/Join.lean`), for a join whose table is built on the left input.
///
/// A row whose key some left row has stays active and gets, in the appended
/// [`JOIN_BUCKET_COLUMN`], the first left row with that key; every other row (`NULL` or
/// `MISSING` key, or a key the left table lacks) is deselected. The input is still read to its
/// end, so its errors are reported whether or not anything matches. Runs in each morsel
/// worker against the shared immutable left table (`tagRows_chunks`).
pub(crate) struct JoinKeyTagOperator {
    child: Box<dyn BatchStream>,
    table: Arc<HashJoinTable>,
    key_fields: Vec<PathExpr>,
    resolved_keys: Vec<Option<(usize, usize)>>,
    key_buf: Vec<u8>,
    schema: BatchSchema,
    scopes: Vec<ColumnScope>,
}

impl JoinKeyTagOperator {
    pub(crate) fn new(child: Box<dyn BatchStream>, table: Arc<HashJoinTable>, key_fields: Vec<PathExpr>) -> Self {
        let resolved_keys = key_fields
            .iter()
            .map(|path| resolve_column_path(&child.schema().names, child.scopes(), path))
            .collect();
        let (schema, scopes) = Self::output_schema_and_scopes(child.schema(), child.scopes());
        Self {
            child,
            table,
            key_fields,
            resolved_keys,
            key_buf: Vec::new(),
            schema,
            scopes,
        }
    }

    /// The input's columns followed by the bucket column.
    pub(crate) fn output_schema_and_scopes(
        input: &BatchSchema,
        input_scopes: &[ColumnScope],
    ) -> (BatchSchema, Vec<ColumnScope>) {
        let mut schema = input.clone();
        schema.names.push(JOIN_BUCKET_COLUMN.to_string());
        schema.types.push(ColumnType::Int64);
        let mut scopes = input_scopes.to_vec();
        if !scopes.is_empty() {
            scopes.push(ColumnScope::BareOnly);
        }
        (schema, scopes)
    }
}

impl BatchStream for JoinKeyTagOperator {
    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        while let Some(mut batch) = self.child.next_batch()? {
            let mut buckets = PaddedVecBuilder::with_capacity(batch.len);
            let mut matched = Bitmap::all_unset(batch.len);
            let mut matches = 0usize;
            for row in 0..batch.len {
                let head = if batch.selection.is_active(row, batch.len) {
                    self.table
                        .probe_head(&self.key_fields, &self.resolved_keys, &mut self.key_buf, &batch, row)
                } else {
                    NO_ROW
                };
                if head == NO_ROW {
                    buckets.push(0i64);
                } else {
                    buckets.push(i64::from(head));
                    matched.set(row);
                    matches += 1;
                }
            }
            if matches == 0 {
                continue;
            }
            batch.selection = if matches == batch.len {
                SelectionVector::All
            } else {
                SelectionVector::Bitmap(matched)
            };
            batch.columns.push(TypedColumn::Int64 {
                data: buckets.seal(),
                null: Bitmap::all_set(batch.len),
                missing: Bitmap::all_set(batch.len),
            });
            batch.names.push(JOIN_BUCKET_COLUMN.to_string());
            return Ok(Some(batch));
        }
        Ok(None)
    }

    fn schema(&self) -> &BatchSchema {
        &self.schema
    }

    fn scopes(&self) -> &[ColumnScope] {
        &self.scopes
    }

    fn close(&self) {
        self.child.close();
    }
}

/// The rows of a left-side table in the order they were read, as the probe input of the join
/// (`bucketJoin` in `lean/Logq/Join.lean` walks `left` in order). Rows with a `NULL` or
/// `MISSING` key are not stored and not replayed: an `INNER` join emits nothing for them.
pub(crate) struct TableReplayStream {
    table: Arc<HashJoinTable>,
    schema: BatchSchema,
    next_row: usize,
    end_row: usize,
    /// Candidate pairs before each row (one entry more than rows), when the batches are cut
    /// by the join's output rather than by rows ([`Self::with_pair_counts`]).
    pairs_before: Option<Arc<Vec<u64>>>,
    indices: Vec<u32>,
}

/// Candidate pairs after which [`TableReplayStream`] ends a batch of left rows. The probe
/// materializes the whole output of a left batch before returning its first rows, so a batch
/// of rows with many matches each would hold that many rows per worker at once.
const REPLAY_BATCH_PAIRS: u64 = 4 * BATCH_SIZE as u64;

impl TableReplayStream {
    pub(crate) fn new(table: Arc<HashJoinTable>) -> Self {
        let rows = 0..table.rows;
        Self::range(table, rows)
    }

    /// The rows `rows` of the table, in order.
    pub(crate) fn range(table: Arc<HashJoinTable>, rows: std::ops::Range<usize>) -> Self {
        let schema = BatchSchema {
            names: table.names.clone(),
            types: table.columns.iter().map(BuildColumn::column_type).collect(),
        };
        Self {
            table,
            schema,
            next_row: rows.start,
            end_row: rows.end,
            pairs_before: None,
            indices: Vec::with_capacity(BATCH_SIZE),
        }
    }

    /// End each batch once its rows have [`REPLAY_BATCH_PAIRS`] candidate pairs
    /// (`pairs_before[i]` is the number of pairs of the rows before row `i`), and after
    /// [`BATCH_SIZE`] rows at the latest. A batch always holds at least one row, so one row's
    /// matches are never split.
    fn with_pair_counts(mut self, pairs_before: Arc<Vec<u64>>) -> Self {
        self.pairs_before = Some(pairs_before);
        self
    }
}

impl BatchStream for TableReplayStream {
    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        if self.next_row >= self.end_row {
            return Ok(None);
        }
        let mut end = (self.next_row + BATCH_SIZE).min(self.end_row);
        if let Some(pairs_before) = &self.pairs_before {
            let limit = pairs_before[self.next_row].saturating_add(REPLAY_BATCH_PAIRS);
            let rows = pairs_before[self.next_row + 1..=end].partition_point(|&before| before < limit);
            end = (self.next_row + rows + 1).min(end);
        }
        self.indices.clear();
        self.indices.extend(self.next_row as u32..end as u32);
        self.next_row = end;
        Ok(Some(ColumnBatch {
            columns: self
                .table
                .columns
                .iter()
                .map(|column| column.gather(&self.indices, UnmatchedFill::Missing))
                .collect(),
            names: self.schema.names.clone(),
            selection: SelectionVector::All,
            len: self.indices.len(),
        }))
    }

    fn schema(&self) -> &BatchSchema {
        &self.schema
    }

    fn scopes(&self) -> &[ColumnScope] {
        &self.table.scopes
    }

    fn close(&self) {}
}

/// Candidate pairs a streaming morsel of a [`BucketJoinSource`] covers: two batches, the
/// size of the 256 KiB file morsels of the scans, so a morsel fits its slot of the bounded
/// reorder queue.
const JOIN_MORSEL_PAIRS: u64 = 2 * BATCH_SIZE as u64;

/// [`JOIN_MORSEL_PAIRS`], or the value of the test hook `LOGQ_JOIN_MORSEL_PAIRS`, which lets
/// tests cut the join of two forty-row tables into many morsels. Not a tuning interface.
fn join_morsel_pairs() -> u64 {
    static PAIRS: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *PAIRS.get_or_init(|| {
        std::env::var("LOGQ_JOIN_MORSEL_PAIRS")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .filter(|&pairs| pairs > 0)
            .unwrap_or(JOIN_MORSEL_PAIRS)
    })
}

/// A join built on its left input, as the source of a morsel pipeline: both tables are
/// built, and what remains is to emit, for the left rows in order, each row's matches. A
/// morsel is a contiguous range of left rows (`bucketJoin_chunks` in `lean/Logq/Join.lean`:
/// replaying the ranges in order is replaying the table), so the workers emit the join and
/// run the operators above it, and the sinks keep the left input's order as they do over a
/// file. Ranges are cut where the number of candidate pairs before a row crosses a multiple
/// of the morsel size, so a row with many matches does not share a morsel with many others;
/// one row's matches are never split.
pub(crate) struct BucketJoinSource {
    left: Arc<HashJoinTable>,
    right: Arc<HashJoinTable>,
    left_keys: Vec<PathExpr>,
    residual: Option<Formula>,
    projections: Option<Arc<ScopedProjections>>,
    variables: Variables,
    registry: Arc<FunctionRegistry>,
    /// `pairs_before[i]`: candidate pairs of the left rows before row `i`; one entry more
    /// than there are rows.
    pairs_before: Arc<Vec<u64>>,
    plan: JoinOutputPlan,
}

impl BucketJoinSource {
    /// `left` is the left input's table and `right` the table [`HashJoinTable::build_bucketed`]
    /// made of the right input for it.
    pub(crate) fn new(
        left: Arc<HashJoinTable>,
        right: Arc<HashJoinTable>,
        left_keys: Vec<PathExpr>,
        residual: Option<Formula>,
        projections: Option<&ScopedProjections>,
        variables: Variables,
        registry: Arc<FunctionRegistry>,
    ) -> Self {
        let mut pairs_before = Vec::with_capacity(left.rows + 1);
        let mut pairs = 0u64;
        pairs_before.push(pairs);
        if let JoinHashIndex::ByProbeRow { matches, .. } = &right.index {
            for &count in matches {
                pairs += u64::from(count);
                pairs_before.push(pairs);
            }
        } else {
            // No right row matched: no left row has a pair.
            pairs_before.resize(left.rows + 1, 0);
        }
        let replay = TableReplayStream::new(left.clone());
        let plan = right.output_plan(replay.schema(), replay.scopes(), LogicalJoinType::Inner, projections);
        Self {
            left,
            right,
            left_keys,
            residual,
            projections: projections.cloned().map(Arc::new),
            variables,
            registry,
            pairs_before: Arc::new(pairs_before),
            plan,
        }
    }

    pub(crate) fn schema(&self) -> &BatchSchema {
        &self.plan.schema
    }

    pub(crate) fn scopes(&self) -> &[ColumnScope] {
        &self.plan.scopes
    }

    /// Candidate pairs of the whole join (before the residual predicate).
    fn pairs(&self) -> u64 {
        *self.pairs_before.last().expect("one entry more than rows")
    }

    /// `(workers, morsels)` for `threads` workers: morsels of [`join_morsel_pairs`] pairs for a
    /// streaming sink, at most one range per worker for a stateful one. No morsel when
    /// nothing matches.
    pub(crate) fn plan_morsels(&self, threads: usize, streaming: bool) -> (usize, usize) {
        let pairs = self.pairs();
        if pairs == 0 {
            return (0, 0);
        }
        let mut morsels = pairs.div_ceil(join_morsel_pairs());
        if !streaming {
            morsels = morsels.min(threads as u64);
        }
        let morsels = usize::try_from(morsels).unwrap_or(usize::MAX).max(1);
        (threads.min(morsels).max(1), morsels)
    }

    /// The left rows of morsel `morsel` of `morsels`: those whose first candidate pair falls
    /// in the morsel's share of the pairs. The ranges of consecutive morsels are consecutive,
    /// and together they hold every left row that has a match.
    fn morsel_rows(&self, morsel: usize, morsels: usize) -> std::ops::Range<usize> {
        let pairs = u128::from(self.pairs());
        let bound = |index: usize| (pairs * index as u128 / morsels as u128) as u64;
        let (low, high) = (bound(morsel), bound(morsel + 1));
        let starts = &self.pairs_before[..self.left.rows];
        starts.partition_point(|&before| before < low)..starts.partition_point(|&before| before < high)
    }

    /// The join's rows for morsel `morsel` of `morsels`, in the left input's order.
    pub(crate) fn open_morsel(&self, morsel: usize, morsels: usize) -> Box<dyn BatchStream> {
        self.open_rows(self.morsel_rows(morsel, morsels))
    }

    /// The whole join on the calling thread.
    pub(crate) fn open(&self) -> Box<dyn BatchStream> {
        self.open_rows(0..self.left.rows)
    }

    fn open_rows(&self, rows: std::ops::Range<usize>) -> Box<dyn BatchStream> {
        let base = rows.start;
        Box::new(
            BatchHashJoinOperator::new(
                Box::new(TableReplayStream::range(self.left.clone(), rows).with_pair_counts(self.pairs_before.clone())),
                self.right.clone(),
                self.left_keys.clone(),
                self.residual.clone(),
                LogicalJoinType::Inner,
                self.projections.as_deref(),
                self.variables.clone(),
                self.registry.clone(),
            )
            .with_probe_base(base),
        )
    }
}

#[cfg(test)]
mod build_side_tests {
    use super::*;
    use crate::execution::batch::{PrecomputedBatchStream, ScopedBatchStream};

    fn mixed(values: &[Value]) -> TypedColumn {
        let mut null = Bitmap::all_set(values.len());
        let mut missing = Bitmap::all_set(values.len());
        for (row, value) in values.iter().enumerate() {
            match value {
                Value::Null => null.unset(row),
                Value::Missing => missing.unset(row),
                _ => {}
            }
        }
        TypedColumn::Mixed {
            data: values.to_vec(),
            null,
            missing,
        }
    }

    fn ints(values: &[Option<i64>]) -> TypedColumn {
        let mut data = PaddedVecBuilder::with_capacity(values.len());
        let mut null = Bitmap::all_set(values.len());
        for (row, value) in values.iter().enumerate() {
            data.push(value.unwrap_or(0));
            if value.is_none() {
                null.unset(row);
            }
        }
        TypedColumn::Int64 {
            data: data.seal(),
            null,
            missing: Bitmap::all_set(values.len()),
        }
    }

    fn floats(values: &[f64]) -> TypedColumn {
        let mut data = PaddedVecBuilder::with_capacity(values.len());
        for value in values {
            data.push(*value);
        }
        TypedColumn::Float64 {
            data: data.seal(),
            null: Bitmap::all_set(values.len()),
            missing: Bitmap::all_set(values.len()),
        }
    }

    fn strings(values: &[&str]) -> TypedColumn {
        let mut data = PaddedVecBuilder::with_capacity(16);
        let mut offsets = PaddedVecBuilder::with_capacity(values.len() + 1);
        offsets.push(0u32);
        for value in values {
            data.extend_from_slice(value.as_bytes());
            offsets.push(data.len() as u32);
        }
        TypedColumn::Utf8 {
            data: data.seal(),
            offsets: offsets.seal(),
            null: Bitmap::all_set(values.len()),
            missing: Bitmap::all_set(values.len()),
        }
    }

    /// One input: its column names and its batches (each with the rows that are active).
    #[derive(Clone)]
    struct Input {
        alias: &'static str,
        names: Vec<&'static str>,
        batches: Vec<(Vec<TypedColumn>, Option<Vec<usize>>)>,
    }

    impl Input {
        fn stream(&self) -> Box<dyn BatchStream> {
            let names: Vec<String> = self.names.iter().map(|name| (*name).to_string()).collect();
            let batches = self
                .batches
                .iter()
                .map(|(columns, active)| {
                    let len = match &columns[0] {
                        TypedColumn::Mixed { data, .. } => data.len(),
                        TypedColumn::Int64 { data, .. } => data.len(),
                        TypedColumn::Float64 { data, .. } => data.len(),
                        TypedColumn::Utf8 { offsets, .. } => offsets.len() - 1,
                        _ => unreachable!("test column"),
                    };
                    let selection = match active {
                        None => SelectionVector::All,
                        Some(rows) => {
                            let mut bitmap = Bitmap::all_unset(len);
                            for &row in rows {
                                bitmap.set(row);
                            }
                            SelectionVector::Bitmap(bitmap)
                        }
                    };
                    ColumnBatch {
                        columns: columns.clone(),
                        names: names.clone(),
                        selection,
                        len,
                    }
                })
                .collect();
            let schema = BatchSchema {
                types: vec![ColumnType::Mixed; names.len()],
                names,
            };
            Box::new(ScopedBatchStream::new(
                Box::new(PrecomputedBatchStream::new(batches, schema)),
                self.alias.to_string(),
                true,
            ))
        }
    }

    fn key(alias: &str, name: &str) -> PathExpr {
        PathExpr::new(vec![
            PathSegment::AttrName(alias.to_string()),
            PathSegment::AttrName(name.to_string()),
        ])
    }

    type Rows = (Vec<String>, Vec<ColumnScope>, Vec<Vec<Value>>);

    fn drain(mut join: BatchHashJoinOperator) -> Rows {
        let names = join.schema().names.clone();
        let scopes = join.scopes().to_vec();
        let mut rows = Vec::new();
        while let Some(batch) = join.next_batch().unwrap() {
            for row in 0..batch.len {
                if batch.selection.is_active(row, batch.len) {
                    rows.push(
                        batch
                            .columns
                            .iter()
                            .map(|column| BatchToRowAdapter::extract_value(column, row))
                            .collect(),
                    );
                }
            }
        }
        (names, scopes, rows)
    }

    fn registry() -> Arc<FunctionRegistry> {
        Arc::new(crate::functions::register_all().unwrap())
    }

    /// The join with its table built on the right input, as every join was built before.
    fn right_build(left: &Input, right: &Input, keys: &[&'static str]) -> Rows {
        let right_keys: Vec<PathExpr> = keys.iter().map(|name| key(right.alias, name)).collect();
        let left_keys: Vec<PathExpr> = keys.iter().map(|name| key(left.alias, name)).collect();
        let table = HashJoinTable::build(right.stream(), &right_keys, MemoryTracker::default()).unwrap();
        drain(BatchHashJoinOperator::new(
            left.stream(),
            table,
            left_keys,
            None,
            LogicalJoinType::Inner,
            None,
            Variables::new(),
            registry(),
        ))
    }

    /// The join with its table built on the left input, and the rows its right table retains.
    fn left_build(left: &Input, right: &Input, keys: &[&'static str]) -> (Rows, usize) {
        let right_keys: Vec<PathExpr> = keys.iter().map(|name| key(right.alias, name)).collect();
        let left_keys: Vec<PathExpr> = keys.iter().map(|name| key(left.alias, name)).collect();
        let tracker = HashJoinTable::build_tracker(MemoryTracker::default());
        let left_table = HashJoinTable::build_in(left.stream(), &left_keys, tracker.clone()).unwrap();
        let tagged = JoinKeyTagOperator::new(right.stream(), left_table.clone(), right_keys);
        let right_table = HashJoinTable::build_bucketed(Box::new(tagged), &left_table, tracker).unwrap();
        let retained = right_table.rows;
        let rows = drain(BatchHashJoinOperator::new(
            Box::new(TableReplayStream::new(left_table)),
            right_table,
            left_keys,
            None,
            LogicalJoinType::Inner,
            None,
            Variables::new(),
            registry(),
        ));
        (rows, retained)
    }

    fn int(value: i64) -> Value {
        Value::Int(value)
    }

    fn float(value: f64) -> Value {
        Value::Float(ordered_float::OrderedFloat(value))
    }

    fn text(value: &str) -> Value {
        Value::String(value.to_string().into())
    }

    /// `bucketJoin_eq_joinSpec` on every kind of key index: names, scopes, rows and their order
    /// are those of the right-side build, and the right table keeps only the rows that match.
    #[test]
    fn the_left_side_build_returns_the_rows_of_the_right_side_build() {
        let tags = |prefix: &str, count: usize| -> TypedColumn {
            mixed(&(0..count).map(|i| text(&format!("{prefix}{i}"))).collect::<Vec<_>>())
        };
        let cases: Vec<(&str, Input, Input, Vec<&'static str>, usize)> = vec![
            (
                "dense Int64 keys with duplicates, NULL and MISSING on both sides",
                Input {
                    alias: "l",
                    names: vec!["k", "t"],
                    batches: vec![
                        (
                            vec![
                                mixed(&[int(2), int(1), Value::Null, int(2), Value::Missing, int(7)]),
                                tags("l", 6),
                            ],
                            None,
                        ),
                        (vec![ints(&[Some(1), None, Some(3)]), tags("m", 3)], None),
                    ],
                },
                Input {
                    alias: "r",
                    names: vec!["k", "u"],
                    batches: vec![
                        (
                            vec![ints(&[Some(1), Some(2), None, Some(1), Some(9)]), tags("r", 5)],
                            None,
                        ),
                        (
                            vec![mixed(&[int(3), Value::Missing, int(2), int(8)]), tags("s", 4)],
                            None,
                        ),
                    ],
                },
                vec!["k"],
                5,
            ),
            (
                "sparse Int64 keys",
                Input {
                    alias: "l",
                    names: vec!["k", "t"],
                    batches: vec![(
                        vec![ints(&[Some(1_000_000), Some(5), Some(-70_000), Some(5)]), tags("l", 4)],
                        None,
                    )],
                },
                Input {
                    alias: "r",
                    names: vec!["k", "u"],
                    batches: vec![(
                        vec![
                            ints(&[Some(5), Some(-70_000), Some(42), Some(1_000_000), Some(5)]),
                            tags("r", 5),
                        ],
                        None,
                    )],
                },
                vec!["k"],
                4,
            ),
            (
                "an integer on one side and the equal float on the other",
                Input {
                    alias: "l",
                    names: vec!["k", "t"],
                    batches: vec![(vec![ints(&[Some(1), Some(0), Some(2)]), tags("l", 3)], None)],
                },
                Input {
                    alias: "r",
                    names: vec!["k", "u"],
                    batches: vec![(vec![floats(&[1.0, -0.0, 2.5, 2.0, 0.0]), tags("r", 5)], None)],
                },
                vec!["k"],
                4,
            ),
            (
                "floats on the left, integers and floats on the right",
                Input {
                    alias: "l",
                    names: vec!["k", "t"],
                    batches: vec![(vec![floats(&[1.0, -0.0, 2.5]), tags("l", 3)], None)],
                },
                Input {
                    alias: "r",
                    names: vec!["k", "u"],
                    batches: vec![(
                        vec![mixed(&[int(1), int(0), float(2.5), float(0.0), int(3)]), tags("r", 5)],
                        None,
                    )],
                },
                vec!["k"],
                4,
            ),
            (
                "string keys",
                Input {
                    alias: "l",
                    names: vec!["k", "t"],
                    batches: vec![(vec![strings(&["b", "a", "b", "z"]), tags("l", 4)], None)],
                },
                Input {
                    alias: "r",
                    names: vec!["k", "u"],
                    batches: vec![(
                        vec![
                            mixed(&[text("a"), text("b"), int(1), text("c"), text("a")]),
                            tags("r", 5),
                        ],
                        None,
                    )],
                },
                vec!["k"],
                3,
            ),
            (
                "two keys",
                Input {
                    alias: "l",
                    names: vec!["k", "j", "t"],
                    batches: vec![(
                        vec![
                            ints(&[Some(1), Some(1), Some(2), None]),
                            strings(&["x", "y", "x", "x"]),
                            tags("l", 4),
                        ],
                        None,
                    )],
                },
                Input {
                    alias: "r",
                    names: vec!["k", "j", "u"],
                    batches: vec![(
                        vec![
                            mixed(&[int(1), float(1.0), int(2), int(2), int(1)]),
                            mixed(&[text("y"), text("x"), text("y"), text("x"), Value::Null]),
                            tags("r", 5),
                        ],
                        None,
                    )],
                },
                vec!["k", "j"],
                3,
            ),
            (
                "boolean keys",
                Input {
                    alias: "l",
                    names: vec!["k", "t"],
                    batches: vec![(
                        vec![mixed(&[Value::Boolean(true), Value::Boolean(false)]), tags("l", 2)],
                        None,
                    )],
                },
                Input {
                    alias: "r",
                    names: vec!["k", "u"],
                    batches: vec![(
                        vec![
                            mixed(&[
                                Value::Boolean(false),
                                int(1),
                                Value::Boolean(false),
                                Value::Boolean(true),
                            ]),
                            tags("r", 4),
                        ],
                        None,
                    )],
                },
                vec!["k"],
                3,
            ),
            (
                "inactive rows on both sides",
                Input {
                    alias: "l",
                    names: vec!["k", "t"],
                    batches: vec![(
                        vec![ints(&[Some(1), Some(2), Some(1), Some(3)]), tags("l", 4)],
                        Some(vec![1, 2]),
                    )],
                },
                Input {
                    alias: "r",
                    names: vec!["k", "u"],
                    batches: vec![(
                        vec![ints(&[Some(1), Some(2), Some(1), Some(2), Some(3)]), tags("r", 5)],
                        Some(vec![0, 3, 4]),
                    )],
                },
                vec!["k"],
                2,
            ),
            (
                "a bare column in both inputs, absent from some right rows",
                Input {
                    alias: "l",
                    names: vec!["k", "v"],
                    batches: vec![(
                        vec![ints(&[Some(1), Some(2)]), mixed(&[text("left-1"), text("left-2")])],
                        None,
                    )],
                },
                Input {
                    alias: "r",
                    names: vec!["k", "v"],
                    batches: vec![(
                        vec![
                            ints(&[Some(2), Some(1), Some(2)]),
                            mixed(&[Value::Missing, text("right"), Value::Null]),
                        ],
                        None,
                    )],
                },
                vec!["k"],
                3,
            ),
            (
                "no key in common",
                Input {
                    alias: "l",
                    names: vec!["k", "t"],
                    batches: vec![(vec![ints(&[Some(1), Some(2)]), tags("l", 2)], None)],
                },
                Input {
                    alias: "r",
                    names: vec!["k", "u"],
                    batches: vec![(vec![ints(&[Some(3), None]), tags("r", 2)], None)],
                },
                vec!["k"],
                0,
            ),
            (
                "an empty left input",
                Input {
                    alias: "l",
                    names: vec!["k", "t"],
                    batches: vec![],
                },
                Input {
                    alias: "r",
                    names: vec!["k", "u"],
                    batches: vec![(vec![ints(&[Some(3)]), tags("r", 1)], None)],
                },
                vec!["k"],
                0,
            ),
            (
                "an empty right input",
                Input {
                    alias: "l",
                    names: vec!["k", "t"],
                    batches: vec![(vec![ints(&[Some(3)]), tags("l", 1)], None)],
                },
                Input {
                    alias: "r",
                    names: vec!["k", "u"],
                    batches: vec![],
                },
                vec!["k"],
                0,
            ),
        ];
        for (name, left, right, keys, retained) in cases {
            let expected = right_build(&left, &right, &keys);
            let (actual, kept) = left_build(&left, &right, &keys);
            assert_eq!(actual, expected, "{name}");
            assert_eq!(kept, retained, "{name}: right rows retained");
        }
    }

    /// The replay of the left table spans several batches: each batch's rows find their own
    /// bucket (`probe_base`), and a row with more matches than a batch holds keeps their order.
    #[test]
    fn the_left_side_build_keeps_the_order_across_batches() {
        let left_rows = 2 * BATCH_SIZE + 300;
        let left = Input {
            alias: "l",
            names: vec!["k", "t"],
            batches: vec![(
                vec![
                    ints(&(0..left_rows).map(|i| Some((i % 37) as i64)).collect::<Vec<_>>()),
                    ints(&(0..left_rows).map(|i| Some(i as i64)).collect::<Vec<_>>()),
                ],
                None,
            )],
        };
        let right_rows = BATCH_SIZE + 500;
        let right = Input {
            alias: "r",
            names: vec!["k", "u"],
            batches: vec![
                (
                    vec![
                        ints(&(0..right_rows).map(|i| Some((i % 53) as i64)).collect::<Vec<_>>()),
                        ints(&(0..right_rows).map(|i| Some(i as i64)).collect::<Vec<_>>()),
                    ],
                    None,
                ),
                (
                    vec![
                        ints(&vec![Some(36); 2 * BATCH_SIZE]),
                        ints(&(0..2 * BATCH_SIZE).map(|i| Some(-(i as i64))).collect::<Vec<_>>()),
                    ],
                    None,
                ),
            ],
        };
        let expected = right_build(&left, &right, &["k"]);
        assert!(expected.2.len() > 100 * BATCH_SIZE);
        let (actual, _) = left_build(&left, &right, &["k"]);
        assert_eq!(actual, expected);
    }

    fn drain_stream(mut stream: Box<dyn BatchStream>) -> Vec<Vec<Value>> {
        let mut rows = Vec::new();
        while let Some(batch) = stream.next_batch().unwrap() {
            for row in 0..batch.len {
                if batch.selection.is_active(row, batch.len) {
                    rows.push(
                        batch
                            .columns
                            .iter()
                            .map(|column| BatchToRowAdapter::extract_value(column, row))
                            .collect(),
                    );
                }
            }
        }
        rows
    }

    /// `bucketJoin_chunks`: emitting the join morsel by morsel, in morsel order, gives the rows
    /// of emitting it in one piece, for every number of morsels; the morsels' row ranges are
    /// consecutive, and a left row's matches stay in one morsel.
    #[test]
    fn the_left_side_join_is_the_same_in_every_number_of_morsels() {
        let left_rows = 3 * BATCH_SIZE + 17;
        // Keys 0..40: key 0 has one huge bucket, keys 1..20 a few rows each, 20..40 none.
        let left = Input {
            alias: "l",
            names: vec!["k", "t"],
            batches: vec![(
                vec![
                    ints(
                        &(0..left_rows)
                            .map(|i| if i % 97 == 5 { None } else { Some((i % 40) as i64) })
                            .collect::<Vec<_>>(),
                    ),
                    ints(&(0..left_rows).map(|i| Some(i as i64)).collect::<Vec<_>>()),
                ],
                None,
            )],
        };
        let right_rows = 2 * BATCH_SIZE;
        let right = Input {
            alias: "r",
            names: vec!["k", "u"],
            batches: vec![(
                vec![
                    ints(
                        &(0..right_rows)
                            .map(|i| Some(if i % 3 == 0 { 0 } else { (i % 19 + 1) as i64 }))
                            .collect::<Vec<_>>(),
                    ),
                    ints(&(0..right_rows).map(|i| Some(i as i64)).collect::<Vec<_>>()),
                ],
                None,
            )],
        };
        let (left_keys, right_keys) = (vec![key("l", "k")], vec![key("r", "k")]);
        let tracker = HashJoinTable::build_tracker(MemoryTracker::default());
        let left_table = HashJoinTable::build_in(left.stream(), &left_keys, tracker.clone()).unwrap();
        let tagged = JoinKeyTagOperator::new(right.stream(), left_table.clone(), right_keys);
        let right_table = HashJoinTable::build_bucketed(Box::new(tagged), &left_table, tracker).unwrap();
        let source = BucketJoinSource::new(
            left_table,
            right_table,
            left_keys,
            None,
            None,
            Variables::new(),
            registry(),
        );
        let whole = drain_stream(source.open());
        assert_eq!(whole.len() as u64, source.pairs());
        assert_eq!(whole, right_build(&left, &right, &["k"]).2);

        for morsels in [1, 2, 3, 7, 12, 64, 1000, 100_000] {
            let mut rows = Vec::new();
            let mut next_row = 0;
            for morsel in 0..morsels {
                let range = source.morsel_rows(morsel, morsels);
                assert!(range.start >= next_row, "{morsels} morsels: ranges overlap");
                // Rows skipped between two morsels have no match.
                for skipped in next_row..range.start {
                    assert_eq!(source.pairs_before[skipped], source.pairs_before[skipped + 1]);
                }
                next_row = range.end;
                rows.extend(drain_stream(source.open_morsel(morsel, morsels)));
            }
            assert_eq!(rows, whole, "{morsels} morsels");
        }

        // A streaming sink gets morsels of two batches of pairs; a stateful one a range per worker.
        let pairs = source.pairs();
        assert_eq!(
            source.plan_morsels(4, true),
            (4, pairs.div_ceil(join_morsel_pairs()) as usize)
        );
        assert_eq!(source.plan_morsels(4, false), (4, 4));
        assert_eq!(source.plan_morsels(1, false), (1, 1));
    }

    /// A join in which nothing matches has no morsel, and no rows.
    #[test]
    fn a_left_side_join_without_matches_has_no_morsel() {
        let left = Input {
            alias: "l",
            names: vec!["k"],
            batches: vec![(vec![ints(&[Some(1), Some(2)])], None)],
        };
        let right = Input {
            alias: "r",
            names: vec!["k"],
            batches: vec![(vec![ints(&[Some(3), None])], None)],
        };
        let (left_keys, right_keys) = (vec![key("l", "k")], vec![key("r", "k")]);
        let tracker = HashJoinTable::build_tracker(MemoryTracker::default());
        let left_table = HashJoinTable::build_in(left.stream(), &left_keys, tracker.clone()).unwrap();
        let tagged = JoinKeyTagOperator::new(right.stream(), left_table.clone(), right_keys);
        let right_table = HashJoinTable::build_bucketed(Box::new(tagged), &left_table, tracker).unwrap();
        let source = BucketJoinSource::new(
            left_table,
            right_table,
            left_keys,
            None,
            None,
            Variables::new(),
            registry(),
        );
        assert_eq!(source.plan_morsels(8, true), (0, 0));
        assert_eq!(source.plan_morsels(8, false), (0, 0));
        assert!(drain_stream(source.open()).is_empty());
    }

    /// Both tables of a left-side build are charged to one tracker, and a build that does not
    /// fit fails (the planner then runs the right-side build) and releases what it charged.
    #[test]
    fn the_left_side_build_is_charged_to_the_tracker() {
        let rows = 4 * BATCH_SIZE;
        let left = Input {
            alias: "l",
            names: vec!["k"],
            batches: vec![(vec![ints(&[Some(1), Some(2), Some(3)])], None)],
        };
        let right = Input {
            alias: "r",
            names: vec!["k", "u"],
            batches: vec![(
                vec![
                    ints(&(0..rows).map(|i| Some((i % 3 + 1) as i64)).collect::<Vec<_>>()),
                    ints(&(0..rows).map(|i| Some(i as i64)).collect::<Vec<_>>()),
                ],
                None,
            )],
        };
        let (left_keys, right_keys) = (vec![key("l", "k")], vec![key("r", "k")]);
        let build = |limit: usize| {
            let tracker = MemoryTracker::new(Some(limit));
            let left_table = HashJoinTable::build_in(left.stream(), &left_keys, tracker.clone())?;
            let tagged = JoinKeyTagOperator::new(right.stream(), left_table.clone(), right_keys.clone());
            let right_table = HashJoinTable::build_bucketed(Box::new(tagged), &left_table, tracker.clone())?;
            Ok::<_, StreamError>((tracker, left_table, right_table))
        };
        let (tracker, left_table, right_table) = build(1 << 20).unwrap();
        // Each right row: a 10-byte key, a 10-byte value and 16 bytes of chain.
        assert!(tracker.used() >= rows * 36, "{} bytes charged", tracker.used());
        drop((left_table, right_table));
        assert_eq!(tracker.used(), 0);
        assert!(matches!(build(rows * 8), Err(StreamError::MemoryBudgetExceeded)));
    }
}
