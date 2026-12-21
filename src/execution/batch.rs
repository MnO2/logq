//! Columnar batches: [`TypedColumn`] (typed data plus NULL and MISSING bitmaps), [`ColumnBatch`]
//! with a selection vector, the [`BatchStream`] trait, and the adapter that turns batches back
//! into rows for row-only consumers.

use crate::common::types::Value;
use crate::execution::stream::{Record, RecordStream};
use crate::execution::types::{StreamError, StreamResult};
use crate::simd::bitmap::Bitmap;
use crate::simd::padded_vec::{PaddedVec, PaddedVecBuilder};
use crate::simd::selection::SelectionVector;
use linked_hash_map::LinkedHashMap;
use ordered_float::OrderedFloat;
use std::borrow::Cow;
use std::collections::VecDeque;

/// Compile-time tunable batch size.
pub const BATCH_SIZE: usize = 1024;

/// Compact bitmask and integer range summary of non-absent runtime [`Value`] categories used to
/// prove predicates (ordered comparisons, `LIKE`, checked integer arithmetic, casts, and pure
/// built-in functions) error-free over an entire column or row-join input domain.
pub(crate) mod value_type_mask {
    use crate::common::types::Value;

    pub(crate) const INT: u8 = 1 << 0;
    pub(crate) const FLOAT: u8 = 1 << 1;
    pub(crate) const STR: u8 = 1 << 2;
    pub(crate) const BOOL: u8 = 1 << 3;
    pub(crate) const DATETIME: u8 = 1 << 4;
    pub(crate) const HOST: u8 = 1 << 5;
    pub(crate) const HTTP_REQUEST: u8 = 1 << 6;
    pub(crate) const OTHER: u8 = 1 << 7;
    pub(crate) const NUM: u8 = INT | FLOAT;
    pub(crate) const VARCHAR_CASTABLE: u8 = INT | FLOAT | STR | BOOL | DATETIME | HOST | HTTP_REQUEST;
    pub(crate) const ALL: u8 = 0xFF;

    /// Sound over-approximation of the non-absent [`Value`]s observed in a column or row domain.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub(crate) struct ValueSummary {
        pub(crate) mask: u8,
        /// Inclusive `[int_min, int_max]` bounds over observed `Value::Int` entries (valid when
        /// `mask & INT != 0`; initialized to `(i64::MAX, i64::MIN)` when no `Int` was observed).
        pub(crate) int_min: i64,
        pub(crate) int_max: i64,
    }

    impl ValueSummary {
        pub(crate) const EMPTY: Self = Self {
            mask: 0,
            int_min: i64::MAX,
            int_max: i64::MIN,
        };

        pub(crate) const ANY: Self = Self {
            mask: ALL,
            int_min: i64::MIN,
            int_max: i64::MAX,
        };

        #[inline]
        pub(crate) const fn of_mask(mask: u8) -> Self {
            if mask & INT != 0 {
                Self {
                    mask,
                    int_min: i64::MIN,
                    int_max: i64::MAX,
                }
            } else {
                Self {
                    mask,
                    int_min: i64::MAX,
                    int_max: i64::MIN,
                }
            }
        }

        #[inline]
        pub(crate) const fn int_range(int_min: i64, int_max: i64) -> Self {
            Self {
                mask: INT,
                int_min,
                int_max,
            }
        }

        #[inline]
        pub(crate) const fn has_int(self) -> bool {
            self.mask & INT != 0
        }

        #[inline]
        pub(crate) const fn has_float(self) -> bool {
            self.mask & FLOAT != 0
        }

        #[inline]
        pub(crate) fn of_value(v: &Value) -> Self {
            let mut s = Self::EMPTY;
            s.observe(v);
            s
        }

        #[inline]
        pub(crate) fn observe_i64(&mut self, i: i64) {
            self.mask |= INT;
            if i < self.int_min {
                self.int_min = i;
            }
            if i > self.int_max {
                self.int_max = i;
            }
        }

        #[inline]
        pub(crate) fn observe(&mut self, v: &Value) {
            match v {
                Value::Null | Value::Missing => {}
                Value::Int(i) => self.observe_i64(*i),
                Value::Float(_) => self.mask |= FLOAT,
                Value::String(_) => self.mask |= STR,
                Value::Boolean(_) => self.mask |= BOOL,
                Value::DateTime(_) => self.mask |= DATETIME,
                Value::Host(_) => self.mask |= HOST,
                Value::HttpRequest(_) => self.mask |= HTTP_REQUEST,
                Value::Object(_) | Value::Array(_) => self.mask |= OTHER,
            }
        }

        #[inline]
        pub(crate) const fn union(self, other: Self) -> Self {
            let int_min = if self.int_min < other.int_min {
                self.int_min
            } else {
                other.int_min
            };
            let int_max = if self.int_max > other.int_max {
                self.int_max
            } else {
                other.int_max
            };
            Self {
                mask: self.mask | other.mask,
                int_min,
                int_max,
            }
        }

        #[inline]
        pub(crate) const fn is_saturated(self) -> bool {
            self.mask == ALL && self.int_min == i64::MIN && self.int_max == i64::MAX
        }
    }

    /// Exact compatibility check for `Relation::ordered_cmp`: returns `true` iff every non-absent
    /// pair drawn from categories `a` and `b` compares without raising `TypeMismatch`.
    #[inline]
    pub(crate) const fn is_order_compatible(a: u8, b: u8) -> bool {
        let combined = a | b;
        a == 0 || b == 0 || (combined & !NUM == 0) || combined == STR || combined == DATETIME
    }
}

/// A typed columnar array with NULL and MISSING tracking.
///
/// Each variant carries two bitmaps encoding PartiQL's three-valued logic:
/// - `missing` bit 0: value is MISSING (`null` bit and data are don't-care)
/// - `missing` bit 1, `null` bit 0: value is NULL
/// - `missing` bit 1, `null` bit 1: value is present (read from `data`)
#[derive(Clone)]
pub enum TypedColumn {
    Int64 {
        data: PaddedVec<i64>,
        null: Bitmap,
        missing: Bitmap,
    },
    Float64 {
        data: PaddedVec<f64>,
        null: Bitmap,
        missing: Bitmap,
    },
    Boolean {
        data: Bitmap,
        null: Bitmap,
        missing: Bitmap,
    },
    Utf8 {
        data: PaddedVec<u8>,
        offsets: PaddedVec<u32>,
        null: Bitmap,
        missing: Bitmap,
    },
    /// Dictionary-encoded strings.  Stores each unique string once in
    /// `dict_data`/`dict_offsets` and a per-row `codes` array that indexes
    /// into the dictionary.  Used automatically when cardinality is low.
    DictUtf8 {
        dict_data: PaddedVec<u8>,
        dict_offsets: PaddedVec<u32>, // len = num_unique + 1
        codes: PaddedVec<u16>,
        null: Bitmap,
        missing: Bitmap,
    },
    DateTime {
        data: PaddedVec<i64>,
        null: Bitmap,
        missing: Bitmap,
    },
    Mixed {
        data: Vec<Value>,
        null: Bitmap,
        missing: Bitmap,
    },
}

/// Scalar view of a column cell. Strings and dynamic trees stay borrowed;
/// fixed-width values use the same conversion as the row adapter.
pub(crate) enum ColumnValueRef<'a> {
    Owned(Value),
    Borrowed(&'a Value),
    Utf8(Cow<'a, str>),
}

impl TypedColumn {
    /// Extract `row` as an owned [`Value`]. Mixed columns move their value out to avoid cloning
    /// strings, objects, and arrays; other typed encodings decode only the selected row.
    pub(crate) fn take_value(&mut self, row: usize) -> Value {
        if let TypedColumn::Mixed { data, null, missing } = self {
            if !missing.is_set(row) {
                Value::Missing
            } else if !null.is_set(row) {
                Value::Null
            } else {
                std::mem::replace(&mut data[row], Value::Missing)
            }
        } else {
            BatchToRowAdapter::extract_value(self, row)
        }
    }

    pub(crate) fn value_ref(&self, row: usize) -> ColumnValueRef<'_> {
        match self {
            Self::Utf8 {
                data,
                offsets,
                null,
                missing,
            } if missing.is_set(row) && null.is_set(row) => {
                let start = offsets[row] as usize;
                let end = offsets[row + 1] as usize;
                ColumnValueRef::Utf8(String::from_utf8_lossy(&data[start..end]))
            }
            Self::DictUtf8 {
                dict_data,
                dict_offsets,
                codes,
                null,
                missing,
            } if missing.is_set(row) && null.is_set(row) => {
                let code = codes[row] as usize;
                let start = dict_offsets[code] as usize;
                let end = dict_offsets[code + 1] as usize;
                ColumnValueRef::Utf8(String::from_utf8_lossy(&dict_data[start..end]))
            }
            Self::Mixed { data, null, missing } if missing.is_set(row) && null.is_set(row) => {
                ColumnValueRef::Borrowed(&data[row])
            }
            _ => ColumnValueRef::Owned(BatchToRowAdapter::extract_value(self, row)),
        }
    }

    /// The column's `null` and `missing` bitmaps: a row is MISSING where its `missing` bit is
    /// unset, and NULL where only its `null` bit is.
    #[inline]
    pub(crate) fn masks(&self) -> (&crate::simd::bitmap::Bitmap, &crate::simd::bitmap::Bitmap) {
        match self {
            TypedColumn::Int64 { null, missing, .. }
            | TypedColumn::Float64 { null, missing, .. }
            | TypedColumn::Boolean { null, missing, .. }
            | TypedColumn::Utf8 { null, missing, .. }
            | TypedColumn::DictUtf8 { null, missing, .. }
            | TypedColumn::DateTime { null, missing, .. }
            | TypedColumn::Mixed { null, missing, .. } => (null, missing),
        }
    }

    /// Returns a bitmap where bit i is set iff row i is present (non-null and non-missing).
    pub fn validity_bitmap(&self, _len: usize) -> crate::simd::bitmap::Bitmap {
        let (null, missing) = self.masks();
        null.and(missing)
    }

    /// Construct a `TypedColumn::Mixed` whose `null` and `missing` bitmaps stay consistent with
    /// any `Value::Null` and `Value::Missing` entries stored in `data`.
    pub(crate) fn mixed_from_values(data: Vec<Value>) -> Self {
        let len = data.len();
        let mut null = Bitmap::all_set(len);
        let mut missing = Bitmap::all_set(len);
        for (i, v) in data.iter().enumerate() {
            match v {
                Value::Null => null.unset(i),
                Value::Missing => missing.unset(i),
                _ => {}
            }
        }
        TypedColumn::Mixed { data, null, missing }
    }

    /// Returns a sound summary of non-absent runtime value categories and integer bounds present
    /// in `0..len` (`NULL` and `MISSING` contribute nothing).
    pub(crate) fn present_value_summary(&self, len: usize) -> value_type_mask::ValueSummary {
        use value_type_mask::{self as vm, ValueSummary};
        if len == 0 {
            return ValueSummary::EMPTY;
        }
        let (null, missing) = self.masks();
        let null_ones = null.count_ones();
        let missing_ones = missing.count_ones();
        if null_ones == 0 || missing_ones == 0 {
            return ValueSummary::EMPTY;
        }
        match self {
            TypedColumn::Int64 { data, .. } => {
                let mut s = ValueSummary::EMPTY;
                if null_ones == len && missing_ones == len {
                    for &v in &data[..len] {
                        s.observe_i64(v);
                    }
                } else {
                    for (i, &v) in data[..len].iter().enumerate() {
                        if null.is_set(i) && missing.is_set(i) {
                            s.observe_i64(v);
                        }
                    }
                }
                s
            }
            TypedColumn::Float64 { .. } => ValueSummary::of_mask(vm::FLOAT),
            TypedColumn::Utf8 { .. } | TypedColumn::DictUtf8 { .. } => ValueSummary::of_mask(vm::STR),
            TypedColumn::Boolean { .. } => ValueSummary::of_mask(vm::BOOL),
            TypedColumn::DateTime { .. } => ValueSummary::of_mask(vm::DATETIME),
            TypedColumn::Mixed { data, .. } => {
                let mut s = ValueSummary::EMPTY;
                for (i, v) in data.iter().take(len).enumerate() {
                    if null.is_set(i) && missing.is_set(i) {
                        s.observe(v);
                        if s.is_saturated() {
                            break;
                        }
                    }
                }
                s
            }
        }
    }

    /// Returns true when all rows have present (non-null, non-missing) values.
    /// When true, predicate evaluation can skip null/missing bitmap checks.
    #[inline]
    pub fn all_present(&self, len: usize) -> bool {
        let (null, missing) = self.masks();
        if null.count_ones() != len || missing.count_ones() != len {
            return false;
        }
        match self {
            TypedColumn::Mixed { data, .. } => {
                !data.iter().take(len).any(|v| matches!(v, Value::Null | Value::Missing))
            }
            _ => true,
        }
    }

    /// Gather rows at `indices` into a new typed column preserving NULL/MISSING bitmaps.
    pub(crate) fn gather(&self, indices: &[u32]) -> TypedColumn {
        let n = indices.len();
        let mut out_null = Bitmap::all_set(n);
        let mut out_missing = Bitmap::all_set(n);
        match self {
            TypedColumn::Int64 { data, null, missing } => {
                let mut out = PaddedVecBuilder::with_capacity(n);
                for (dst, &src) in indices.iter().enumerate() {
                    let src = src as usize;
                    out.push(data[src]);
                    if !null.is_set(src) {
                        out_null.unset(dst);
                    }
                    if !missing.is_set(src) {
                        out_missing.unset(dst);
                    }
                }
                TypedColumn::Int64 {
                    data: out.seal(),
                    null: out_null,
                    missing: out_missing,
                }
            }
            TypedColumn::Float64 { data, null, missing } => {
                let mut out = PaddedVecBuilder::with_capacity(n);
                for (dst, &src) in indices.iter().enumerate() {
                    let src = src as usize;
                    out.push(data[src]);
                    if !null.is_set(src) {
                        out_null.unset(dst);
                    }
                    if !missing.is_set(src) {
                        out_missing.unset(dst);
                    }
                }
                TypedColumn::Float64 {
                    data: out.seal(),
                    null: out_null,
                    missing: out_missing,
                }
            }
            TypedColumn::DateTime { data, null, missing } => {
                let mut out = PaddedVecBuilder::with_capacity(n);
                for (dst, &src) in indices.iter().enumerate() {
                    let src = src as usize;
                    out.push(data[src]);
                    if !null.is_set(src) {
                        out_null.unset(dst);
                    }
                    if !missing.is_set(src) {
                        out_missing.unset(dst);
                    }
                }
                TypedColumn::DateTime {
                    data: out.seal(),
                    null: out_null,
                    missing: out_missing,
                }
            }
            TypedColumn::Boolean { data, null, missing } => {
                let mut out = Bitmap::all_unset(n);
                for (dst, &src) in indices.iter().enumerate() {
                    let src = src as usize;
                    if data.is_set(src) {
                        out.set(dst);
                    }
                    if !null.is_set(src) {
                        out_null.unset(dst);
                    }
                    if !missing.is_set(src) {
                        out_missing.unset(dst);
                    }
                }
                TypedColumn::Boolean {
                    data: out,
                    null: out_null,
                    missing: out_missing,
                }
            }
            TypedColumn::Utf8 {
                data,
                offsets,
                null,
                missing,
            } => {
                let mut out_data = PaddedVecBuilder::with_capacity(n * 8);
                let mut out_offsets = PaddedVecBuilder::with_capacity(n + 1);
                out_offsets.push(0u32);
                for (dst, &src) in indices.iter().enumerate() {
                    let src = src as usize;
                    let is_missing = !missing.is_set(src);
                    let is_null = !null.is_set(src);
                    if is_missing {
                        out_missing.unset(dst);
                    }
                    if is_null {
                        out_null.unset(dst);
                    }
                    if !is_missing && !is_null {
                        let start = offsets[src] as usize;
                        let end = offsets[src + 1] as usize;
                        out_data.extend_from_slice(&data[start..end]);
                    }
                    out_offsets.push(u32::try_from(out_data.len()).expect("column string buffer exceeds 4 GiB"));
                }
                TypedColumn::Utf8 {
                    data: out_data.seal(),
                    offsets: out_offsets.seal(),
                    null: out_null,
                    missing: out_missing,
                }
            }
            TypedColumn::DictUtf8 {
                dict_data,
                dict_offsets,
                codes,
                null,
                missing,
            } => {
                let dict_entries = dict_offsets.len().saturating_sub(1);
                if n * 2 < dict_entries {
                    // Compact sparse selections into Utf8 so unused dictionary strings are not retained.
                    let mut out_data = PaddedVecBuilder::with_capacity(n * 8);
                    let mut out_offsets = PaddedVecBuilder::with_capacity(n + 1);
                    out_offsets.push(0u32);
                    for (dst, &src) in indices.iter().enumerate() {
                        let src = src as usize;
                        let is_missing = !missing.is_set(src);
                        let is_null = !null.is_set(src);
                        if is_missing {
                            out_missing.unset(dst);
                        }
                        if is_null {
                            out_null.unset(dst);
                        }
                        if !is_missing && !is_null {
                            let code = codes[src] as usize;
                            let start = dict_offsets[code] as usize;
                            let end = dict_offsets[code + 1] as usize;
                            out_data.extend_from_slice(&dict_data[start..end]);
                        }
                        out_offsets.push(u32::try_from(out_data.len()).expect("column string buffer exceeds 4 GiB"));
                    }
                    TypedColumn::Utf8 {
                        data: out_data.seal(),
                        offsets: out_offsets.seal(),
                        null: out_null,
                        missing: out_missing,
                    }
                } else {
                    let mut out_codes = PaddedVecBuilder::with_capacity(n);
                    for (dst, &src) in indices.iter().enumerate() {
                        let src = src as usize;
                        out_codes.push(codes[src]);
                        if !null.is_set(src) {
                            out_null.unset(dst);
                        }
                        if !missing.is_set(src) {
                            out_missing.unset(dst);
                        }
                    }
                    TypedColumn::DictUtf8 {
                        dict_data: dict_data.clone(),
                        dict_offsets: dict_offsets.clone(),
                        codes: out_codes.seal(),
                        null: out_null,
                        missing: out_missing,
                    }
                }
            }
            TypedColumn::Mixed { data, null, missing } => {
                let mut out = Vec::with_capacity(n);
                for (dst, &src) in indices.iter().enumerate() {
                    let src = src as usize;
                    out.push(data[src].clone());
                    if !null.is_set(src) {
                        out_null.unset(dst);
                    }
                    if !missing.is_set(src) {
                        out_missing.unset(dst);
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

    /// Build a typed column of `len` absent entries: `NULL` when `is_null` is true, or `MISSING`
    /// when `is_null` is false.
    pub(crate) fn all_absent(col_type: &ColumnType, len: usize, is_null: bool) -> TypedColumn {
        let null = if is_null {
            Bitmap::all_unset(len)
        } else {
            Bitmap::all_set(len)
        };
        let missing = if is_null {
            Bitmap::all_set(len)
        } else {
            Bitmap::all_unset(len)
        };
        match col_type {
            ColumnType::Int64 => TypedColumn::Int64 {
                data: PaddedVec::from_vec(vec![0; len]),
                null,
                missing,
            },
            ColumnType::Float64 => TypedColumn::Float64 {
                data: PaddedVec::from_vec(vec![0.0; len]),
                null,
                missing,
            },
            ColumnType::Boolean => TypedColumn::Boolean {
                data: Bitmap::all_unset(len),
                null,
                missing,
            },
            ColumnType::Utf8 => TypedColumn::Utf8 {
                data: PaddedVec::from_vec(Vec::new()),
                offsets: PaddedVec::from_vec(vec![0; len + 1]),
                null,
                missing,
            },
            ColumnType::DateTime => TypedColumn::DateTime {
                data: PaddedVec::from_vec(vec![0; len]),
                null,
                missing,
            },
            ColumnType::Mixed => TypedColumn::Mixed {
                data: vec![if is_null { Value::Null } else { Value::Missing }; len],
                null,
                missing,
            },
        }
    }
}

/// A batch of up to BATCH_SIZE rows in columnar layout.
pub struct ColumnBatch {
    pub columns: Vec<TypedColumn>,
    pub names: Vec<String>,
    pub selection: SelectionVector,
    pub len: usize,
}

impl ColumnBatch {
    /// When a selective filter leaves fewer than `1 / divisor` of rows active, compact into
    /// a dense batch so inactive string arenas and column storage are freed on the worker
    /// thread rather than held in reorder queues or dropped on the single consumer thread.
    pub(crate) fn compact_if_sparse(self, divisor: usize) -> Self {
        let SelectionVector::Bitmap(ref bitmap) = self.selection else {
            return self;
        };
        let active = bitmap.count_ones();
        if active == 0 || active.saturating_mul(divisor) >= self.len {
            return self;
        }
        let mut indices = Vec::with_capacity(active);
        for row in 0..self.len {
            if bitmap.is_set(row) {
                indices.push(row as u32);
            }
        }
        let columns = self.columns.iter().map(|col| col.gather(&indices)).collect();
        ColumnBatch {
            columns,
            names: self.names,
            selection: SelectionVector::All,
            len: indices.len(),
        }
    }
}

/// Schema information for a batch.
#[derive(Clone)]
pub struct BatchSchema {
    pub names: Vec<String>,
    pub types: Vec<ColumnType>,
}

/// Column type tag (without data).
#[derive(Clone, Debug, PartialEq)]
pub enum ColumnType {
    Int64,
    Float64,
    Boolean,
    Utf8,
    DateTime,
    Mixed,
}

/// Table-scope visibility of a column in a [`BatchStream`].
///
/// Streams without table aliases return an empty slice from [`BatchStream::scopes`]
/// (zero overhead on single-table queries).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ColumnScope {
    /// Visible under `alias.col` and (when `preserve_bare`) also under bare `col`.
    Both { alias: String, preserve_bare: bool },
    /// Visible only under `alias.col` (used for explicit `AS` or LEFT JOIN right qualified refs).
    QualifiedOnly { alias: String },
    /// Visible only under bare `col` (used for LEFT JOIN right bare NULL-padded refs).
    BareOnly,
}

impl ColumnScope {
    #[inline]
    pub(crate) fn matches_alias(&self, alias: &str) -> bool {
        match self {
            Self::Both { alias: a, .. } | Self::QualifiedOnly { alias: a } => a == alias,
            Self::BareOnly => false,
        }
    }

    #[inline]
    pub(crate) fn allows_bare(&self) -> bool {
        match self {
            Self::Both { preserve_bare, .. } => *preserve_bare,
            Self::QualifiedOnly { .. } => false,
            Self::BareOnly => true,
        }
    }
}

/// Detailed resolution of a [`PathExpr`] against batch columns and scopes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ResolvedColumn {
    pub(crate) index: usize,
    pub(crate) next_segment: usize,
    /// When `Some(idx)`, the column itself holds the array named in `PathSegment::ArrayIndex(col, idx)`,
    /// so `idx` indexes directly into the column value before applying `path_segments[next_segment..]`.
    pub(crate) direct_array_index: Option<usize>,
}

impl ResolvedColumn {
    #[inline]
    pub(crate) fn is_direct(&self, path: &crate::syntax::ast::PathExpr) -> bool {
        self.direct_array_index.is_none() && self.next_segment >= path.path_segments.len()
    }
}

/// Apply the trailing segments of a [`ResolvedColumn`] to the extracted column value.
pub(crate) fn eval_resolved_column(
    path: &crate::syntax::ast::PathExpr,
    resolved: ResolvedColumn,
    value: &Value,
) -> Value {
    if let Some(arr_idx) = resolved.direct_array_index {
        match value {
            Value::Array(values) => values
                .get(arr_idx)
                .map(|v| crate::common::types::apply_path_to_value(path, resolved.next_segment, v))
                .unwrap_or(Value::Missing),
            _ => Value::Missing,
        }
    } else {
        crate::common::types::apply_path_to_value(path, resolved.next_segment, value)
    }
}

/// Resolve a bare column name against `names` and optional table `scopes`, returning the
/// rightmost column whose scope allows bare access (preserving right-side shadowing).
#[inline]
pub(crate) fn resolve_bare_column_index(names: &[String], scopes: &[ColumnScope], target: &str) -> Option<usize> {
    if scopes.is_empty() {
        names.iter().rposition(|n| n == target)
    } else {
        names
            .iter()
            .enumerate()
            .rev()
            .find(|&(idx, n)| n == target && scopes.get(idx).is_none_or(ColumnScope::allows_bare))
            .map(|(idx, _)| idx)
    }
}

/// Resolve a `PathExpr` against column `names` and optional table `scopes`.
pub(crate) fn resolve_column_path_detail(
    names: &[String],
    scopes: &[ColumnScope],
    path: &crate::syntax::ast::PathExpr,
) -> Option<ResolvedColumn> {
    use crate::execution::field_analysis::{LEAF_COLUMN_PREFIX, leaf_column_name};
    use crate::syntax::ast::PathSegment;

    let find_leaf = |segments: &[PathSegment], predicate: &dyn Fn(&ColumnScope) -> bool| -> Option<(usize, usize)> {
        if segments.len() < 2 || !names.iter().any(|n| n.starts_with(LEAF_COLUMN_PREFIX)) {
            return None;
        }
        let mut attr_prefix: Vec<&str> = Vec::with_capacity(segments.len());
        for seg in segments {
            match seg {
                PathSegment::AttrName(s) if !s.contains('\u{0}') => attr_prefix.push(s.as_str()),
                _ => break,
            }
        }
        for depth in (2..=attr_prefix.len()).rev() {
            let candidate = leaf_column_name(&attr_prefix[..depth]);
            let found = if scopes.is_empty() {
                names.iter().rposition(|n| n == &candidate)
            } else {
                names
                    .iter()
                    .zip(scopes.iter())
                    .rposition(|(n, s)| predicate(s) && n == &candidate)
            };
            if let Some(i) = found {
                return Some((i, depth));
            }
        }
        None
    };

    let first = path.path_segments.first()?;
    if scopes.is_empty() {
        if let Some((index, next_segment)) = find_leaf(&path.path_segments, &|_| true) {
            return Some(ResolvedColumn {
                index,
                next_segment,
                direct_array_index: None,
            });
        }
        return match first {
            PathSegment::AttrName(name) => names.iter().rposition(|n| n == name).map(|index| ResolvedColumn {
                index,
                next_segment: 1,
                direct_array_index: None,
            }),
            PathSegment::ArrayIndex(name, arr_idx) => {
                names.iter().rposition(|n| n == name).map(|index| ResolvedColumn {
                    index,
                    next_segment: 1,
                    direct_array_index: Some(*arr_idx),
                })
            }
            _ => None,
        };
    }
    debug_assert_eq!(names.len(), scopes.len());
    if path.path_segments.len() > 1 {
        if let PathSegment::AttrName(alias) = first {
            if scopes.iter().any(|s| s.matches_alias(alias)) {
                if let Some((index, depth)) = find_leaf(&path.path_segments[1..], &|s| s.matches_alias(alias)) {
                    return Some(ResolvedColumn {
                        index,
                        next_segment: 1 + depth,
                        direct_array_index: None,
                    });
                }
                let second = path.path_segments.get(1)?;
                return match second {
                    PathSegment::AttrName(col) => names
                        .iter()
                        .zip(scopes.iter())
                        .rposition(|(n, s)| s.matches_alias(alias) && n == col)
                        .map(|index| ResolvedColumn {
                            index,
                            next_segment: 2,
                            direct_array_index: None,
                        }),
                    PathSegment::ArrayIndex(col, arr_idx) => names
                        .iter()
                        .zip(scopes.iter())
                        .rposition(|(n, s)| s.matches_alias(alias) && n == col)
                        .map(|index| ResolvedColumn {
                            index,
                            next_segment: 2,
                            direct_array_index: Some(*arr_idx),
                        }),
                    _ => None,
                };
            }
        }
    }
    if let Some((index, next_segment)) = find_leaf(&path.path_segments, &|s| s.allows_bare()) {
        return Some(ResolvedColumn {
            index,
            next_segment,
            direct_array_index: None,
        });
    }
    match first {
        PathSegment::AttrName(col) => resolve_bare_column_index(names, scopes, col).map(|index| ResolvedColumn {
            index,
            next_segment: 1,
            direct_array_index: None,
        }),
        PathSegment::ArrayIndex(col, arr_idx) => {
            resolve_bare_column_index(names, scopes, col).map(|index| ResolvedColumn {
                index,
                next_segment: 1,
                direct_array_index: Some(*arr_idx),
            })
        }
        _ => None,
    }
}

/// Resolve a `PathExpr` against column `names` and optional table `scopes`.
///
/// Returns `(column_index, next_segment_idx)`:
/// - `next_segment_idx == path.path_segments.len()` means a direct column read with no nested traversal.
/// - Otherwise trailing nested/array segments remain (`next_segment_idx < path.path_segments.len()`).
pub(crate) fn resolve_column_path(
    names: &[String],
    scopes: &[ColumnScope],
    path: &crate::syntax::ast::PathExpr,
) -> Option<(usize, usize)> {
    resolve_column_path_detail(names, scopes, path).map(|r| {
        let next = if r.direct_array_index.is_some() {
            r.next_segment.saturating_sub(1)
        } else {
            r.next_segment
        };
        (r.index, next)
    })
}

/// Batch-oriented stream trait. Replaces RecordStream for SIMD operators.
pub trait BatchStream {
    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>>;
    fn schema(&self) -> &BatchSchema;
    fn scopes(&self) -> &[ColumnScope] {
        &[]
    }
    fn close(&self);
    /// The operator and the choices it was built with, for `explain --analyze`; by default
    /// its type name.
    fn describe(&self) -> String {
        crate::execution::plan_trace::short_type_name(std::any::type_name_of_val(self))
    }
    /// The streams this operator reads, for `explain --analyze`.
    fn plan_children(&self) -> Vec<crate::execution::plan_trace::PlanChild<'_>> {
        Vec::new()
    }
}

/// Zero-overhead adapter attaching table-alias [`ColumnScope`] metadata to a leaf [`BatchStream`].
pub(crate) struct ScopedBatchStream {
    child: Box<dyn BatchStream>,
    scopes: Vec<ColumnScope>,
}

impl ScopedBatchStream {
    pub(crate) fn new(child: Box<dyn BatchStream>, alias: String, preserve_bare: bool) -> Self {
        let len = child.schema().names.len();
        let scope = if preserve_bare {
            ColumnScope::Both {
                alias,
                preserve_bare: true,
            }
        } else {
            ColumnScope::QualifiedOnly { alias }
        };
        Self {
            child,
            scopes: vec![scope; len],
        }
    }
}

impl BatchStream for ScopedBatchStream {
    fn plan_children(&self) -> Vec<crate::execution::plan_trace::PlanChild<'_>> {
        vec![crate::execution::plan_trace::PlanChild::Batch(self.child.as_ref())]
    }

    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        let batch = self.child.next_batch()?;
        if let Some(batch) = &batch {
            debug_assert_eq!(
                batch.names.len(),
                self.scopes.len(),
                "ScopedBatchStream requires a uniform batch schema"
            );
        }
        Ok(batch)
    }

    fn schema(&self) -> &BatchSchema {
        self.child.schema()
    }

    fn scopes(&self) -> &[ColumnScope] {
        &self.scopes
    }

    fn close(&self) {
        self.child.close();
    }
}

/// The error of the first failing row of a batch, raised after the rows before it.
///
/// The row pipeline processes each row completely before it reads the next (`scanRows` and
/// `aggregate` in `lean/Logq/Query.lean`), so a later stage can still fail on a row before the
/// failing one, and a LIMIT those rows satisfy never sees the error. A batch stage whose
/// evaluation fails on row `p` therefore returns its output for the active rows before `p`,
/// and raises `p`'s error on the next pull.
#[derive(Default)]
pub(crate) struct DeferredError(Option<StreamError>);

impl DeferredError {
    /// Raise the deferred error, if any. A stage calls this before it pulls more input.
    pub(crate) fn raise(&mut self) -> StreamResult<()> {
        self.0.take().map_or(Ok(()), Err)
    }

    /// Return `batch`, already narrowed to the rows before the failing one, and raise `error`
    /// on the next pull; when no row is left, raise it now.
    pub(crate) fn defer(&mut self, batch: ColumnBatch, error: StreamError) -> StreamResult<Option<ColumnBatch>> {
        if batch.selection.any_active(batch.len) {
            self.0 = Some(error);
            Ok(Some(batch))
        } else {
            Err(error)
        }
    }
}

/// A [`BatchStream`] backed by pre-computed batches (e.g. from parallel scanning).
/// Yields batches one at a time from an internal queue.
pub struct PrecomputedBatchStream {
    batches: VecDeque<ColumnBatch>,
    batch_schema: BatchSchema,
}

impl PrecomputedBatchStream {
    pub fn new(batches: Vec<ColumnBatch>, batch_schema: BatchSchema) -> Self {
        Self {
            batches: batches.into(),
            batch_schema,
        }
    }
}

impl BatchStream for PrecomputedBatchStream {
    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        Ok(self.batches.pop_front())
    }

    fn schema(&self) -> &BatchSchema {
        &self.batch_schema
    }

    fn close(&self) {}
}

/// A sequence of batch streams, used to scan sharded tables in path order.
pub struct ConcatBatchStream {
    streams: VecDeque<Box<dyn BatchStream>>,
    batch_schema: BatchSchema,
}

impl ConcatBatchStream {
    pub fn new(streams: Vec<Box<dyn BatchStream>>, batch_schema: BatchSchema) -> Self {
        Self {
            streams: streams.into(),
            batch_schema,
        }
    }
}

impl BatchStream for ConcatBatchStream {
    fn plan_children(&self) -> Vec<crate::execution::plan_trace::PlanChild<'_>> {
        self.streams
            .iter()
            .map(|stream| crate::execution::plan_trace::PlanChild::Batch(stream.as_ref()))
            .collect()
    }

    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        loop {
            let Some(stream) = self.streams.front_mut() else {
                return Ok(None);
            };
            if let Some(batch) = stream.next_batch()? {
                return Ok(Some(batch));
            }
            stream.close();
            self.streams.pop_front();
        }
    }

    fn schema(&self) -> &BatchSchema {
        &self.batch_schema
    }

    fn close(&self) {
        for stream in &self.streams {
            stream.close();
        }
    }
}

type BatchStreamFactory = dyn FnMut() -> StreamResult<Option<Box<dyn BatchStream>>>;

/// Opens one file at a time, so glob size does not determine open descriptors,
/// mapped regions or idle scanner buffers. A LIMIT never opens later files.
pub(crate) struct LazyConcatBatchStream {
    next_stream: Box<BatchStreamFactory>,
    current: Option<Box<dyn BatchStream>>,
    batch_schema: BatchSchema,
    closed: std::cell::Cell<bool>,
}

impl LazyConcatBatchStream {
    pub(crate) fn new(
        batch_schema: BatchSchema,
        next_stream: impl FnMut() -> StreamResult<Option<Box<dyn BatchStream>>> + 'static,
    ) -> Self {
        Self {
            next_stream: Box::new(next_stream),
            current: None,
            batch_schema,
            closed: std::cell::Cell::new(false),
        }
    }
}

impl BatchStream for LazyConcatBatchStream {
    fn plan_children(&self) -> Vec<crate::execution::plan_trace::PlanChild<'_>> {
        self.current
            .as_deref()
            .map(crate::execution::plan_trace::PlanChild::Batch)
            .into_iter()
            .collect()
    }

    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        if self.closed.get() {
            return Ok(None);
        }
        loop {
            if let Some(stream) = &mut self.current {
                match stream.next_batch() {
                    Ok(Some(batch)) => return Ok(Some(batch)),
                    Ok(None) => stream.close(),
                    Err(error) => {
                        stream.close();
                        self.current = None;
                        self.closed.set(true);
                        return Err(error);
                    }
                }
                self.current = None;
            }
            match (self.next_stream)() {
                Ok(Some(stream)) => self.current = Some(stream),
                Ok(None) => {
                    self.closed.set(true);
                    return Ok(None);
                }
                Err(error) => {
                    self.closed.set(true);
                    return Err(error);
                }
            }
        }
    }

    fn schema(&self) -> &BatchSchema {
        &self.batch_schema
    }

    fn close(&self) {
        self.closed.set(true);
        if let Some(stream) = &self.current {
            stream.close();
        }
    }
}

/// Converts a [`BatchStream`] into a [`RecordStream`] by materializing each
/// columnar batch into individual [`Record`] rows, respecting the
/// [`SelectionVector`] (skipping inactive rows).
pub struct BatchToRowAdapter {
    source: Box<dyn BatchStream>,
    current_batch: Option<ColumnBatch>,
    row_idx: usize,
}

impl BatchToRowAdapter {
    pub fn new(source: Box<dyn BatchStream>) -> Self {
        BatchToRowAdapter {
            source,
            current_batch: None,
            row_idx: 0,
        }
    }

    /// Extracts a single [`Value`] from a [`TypedColumn`] at the given row index.
    ///
    /// Checks `missing` bitmap first (if false -> `Value::Missing`), then
    /// `null` bitmap (if false -> `Value::Null`), then reads the actual data.
    pub(crate) fn extract_value(col: &TypedColumn, row: usize) -> Value {
        match col {
            TypedColumn::Int64 { data, null, missing } => {
                if !missing.is_set(row) {
                    return Value::Missing;
                }
                if !null.is_set(row) {
                    return Value::Null;
                }
                Value::Int(data[row])
            }
            TypedColumn::Float64 { data, null, missing } => {
                if !missing.is_set(row) {
                    return Value::Missing;
                }
                if !null.is_set(row) {
                    return Value::Null;
                }
                Value::Float(OrderedFloat(data[row]))
            }
            TypedColumn::Boolean { data, null, missing } => {
                if !missing.is_set(row) {
                    return Value::Missing;
                }
                if !null.is_set(row) {
                    return Value::Null;
                }
                Value::Boolean(data.is_set(row))
            }
            TypedColumn::Utf8 {
                data,
                offsets,
                null,
                missing,
            } => {
                if !missing.is_set(row) {
                    return Value::Missing;
                }
                if !null.is_set(row) {
                    return Value::Null;
                }
                let start = offsets[row] as usize;
                let end = offsets[row + 1] as usize;
                let s = String::from_utf8_lossy(&data[start..end]).into_owned();
                Value::String(s.into())
            }
            TypedColumn::DictUtf8 {
                dict_data,
                dict_offsets,
                codes,
                null,
                missing,
            } => {
                if !missing.is_set(row) {
                    return Value::Missing;
                }
                if !null.is_set(row) {
                    return Value::Null;
                }
                let code = codes[row] as usize;
                let start = dict_offsets[code] as usize;
                let end = dict_offsets[code + 1] as usize;
                let s = String::from_utf8_lossy(&dict_data[start..end]).into_owned();
                Value::String(s.into())
            }
            TypedColumn::DateTime { data, null, missing } => {
                if !missing.is_set(row) {
                    return Value::Missing;
                }
                if !null.is_set(row) {
                    return Value::Null;
                }
                let micros = data[row];
                let secs = micros.div_euclid(1_000_000);
                let nanos = (micros.rem_euclid(1_000_000) * 1000) as u32;
                let fixed = chrono::DateTime::from_timestamp(secs, nanos)
                    .expect("invalid timestamp")
                    .fixed_offset();
                Value::DateTime(fixed)
            }
            TypedColumn::Mixed { data, null, missing } => {
                if !missing.is_set(row) {
                    return Value::Missing;
                }
                if !null.is_set(row) {
                    return Value::Null;
                }
                data[row].clone()
            }
        }
    }
}

impl RecordStream for BatchToRowAdapter {
    fn plan_children(&self) -> Vec<crate::execution::plan_trace::PlanChild<'_>> {
        vec![crate::execution::plan_trace::PlanChild::Batch(self.source.as_ref())]
    }

    fn next(&mut self) -> StreamResult<Option<Record>> {
        loop {
            // If we have no current batch, fetch the next one
            if self.current_batch.is_none() {
                match self.source.next_batch()? {
                    Some(batch) => {
                        self.current_batch = Some(batch);
                        self.row_idx = 0;
                    }
                    None => return Ok(None),
                }
            }

            let batch = self.current_batch.as_ref().unwrap();

            // Scan forward through remaining rows in the batch
            while self.row_idx < batch.len {
                let row = self.row_idx;
                self.row_idx += 1;

                // Skip inactive rows per the selection vector
                if !batch.selection.is_active(row, batch.len) {
                    continue;
                }

                // Build the Variables map from each column
                let mut variables = LinkedHashMap::with_capacity(batch.columns.len());
                for (col_idx, col) in batch.columns.iter().enumerate() {
                    let value = Self::extract_value(col, row);
                    variables.insert(batch.names[col_idx].clone(), value);
                }

                return Ok(Some(Record::new_with_variables(variables)));
            }

            // Current batch exhausted; drop it and try next
            self.current_batch = None;
        }
    }

    fn close(&self) {
        self.source.close();
    }
}

/// Converts a [`RecordStream`] into a [`BatchStream`] by buffering up to
/// [`BATCH_SIZE`] rows and packing them into columnar [`ColumnBatch`]es.
#[cfg(test)]
pub struct RowToBatchAdapter {
    source: Box<dyn RecordStream>,
    schema: BatchSchema,
    done: bool,
}

#[cfg(test)]
impl RowToBatchAdapter {
    pub fn new(source: Box<dyn RecordStream>, schema: BatchSchema) -> Self {
        RowToBatchAdapter {
            source,
            schema,
            done: false,
        }
    }
}

#[cfg(test)]
impl BatchStream for RowToBatchAdapter {
    fn plan_children(&self) -> Vec<crate::execution::plan_trace::PlanChild<'_>> {
        vec![crate::execution::plan_trace::PlanChild::Row(self.source.as_ref())]
    }

    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        if self.done {
            return Ok(None);
        }

        // Collect up to BATCH_SIZE records from the source.
        let mut records = Vec::with_capacity(BATCH_SIZE);
        for _ in 0..BATCH_SIZE {
            match self.source.next()? {
                Some(record) => records.push(record),
                None => {
                    self.done = true;
                    break;
                }
            }
        }

        if records.is_empty() {
            return Ok(None);
        }

        let num_rows = records.len();
        let num_cols = self.schema.types.len();
        let mut columns = Vec::with_capacity(num_cols);

        for col_idx in 0..num_cols {
            let col_name = &self.schema.names[col_idx];
            let col_type = &self.schema.types[col_idx];

            let column = match col_type {
                ColumnType::Int64 => {
                    let mut data = Vec::with_capacity(num_rows);
                    let mut null_bm = Bitmap::all_set(num_rows);
                    let mut missing_bm = Bitmap::all_set(num_rows);
                    for (row_idx, record) in records.iter().enumerate() {
                        match record.to_variables().get(col_name) {
                            Some(Value::Int(v)) => data.push(*v),
                            Some(Value::Null) => {
                                data.push(0);
                                null_bm.unset(row_idx);
                            }
                            Some(Value::Missing) | None => {
                                data.push(0);
                                missing_bm.unset(row_idx);
                            }
                            _ => {
                                // Type mismatch — treat as null
                                data.push(0);
                                null_bm.unset(row_idx);
                            }
                        }
                    }
                    TypedColumn::Int64 {
                        data: PaddedVec::from_vec(data),
                        null: null_bm,
                        missing: missing_bm,
                    }
                }
                ColumnType::Float64 => {
                    let mut data = Vec::with_capacity(num_rows);
                    let mut null_bm = Bitmap::all_set(num_rows);
                    let mut missing_bm = Bitmap::all_set(num_rows);
                    for (row_idx, record) in records.iter().enumerate() {
                        match record.to_variables().get(col_name) {
                            Some(Value::Float(v)) => data.push(v.into_inner()),
                            Some(Value::Null) => {
                                data.push(0.0);
                                null_bm.unset(row_idx);
                            }
                            Some(Value::Missing) | None => {
                                data.push(0.0);
                                missing_bm.unset(row_idx);
                            }
                            _ => {
                                data.push(0.0);
                                null_bm.unset(row_idx);
                            }
                        }
                    }
                    TypedColumn::Float64 {
                        data: PaddedVec::from_vec(data),
                        null: null_bm,
                        missing: missing_bm,
                    }
                }
                ColumnType::Utf8 => {
                    let mut data_builder = PaddedVecBuilder::<u8>::new();
                    let mut offsets_builder = PaddedVecBuilder::<u32>::with_capacity(num_rows + 1);
                    offsets_builder.push(0);
                    let mut null_bm = Bitmap::all_set(num_rows);
                    let mut missing_bm = Bitmap::all_set(num_rows);
                    for (row_idx, record) in records.iter().enumerate() {
                        match record.to_variables().get(col_name) {
                            Some(Value::String(s)) => {
                                data_builder.extend_from_slice(s.as_bytes());
                                offsets_builder.push(data_builder.len() as u32);
                            }
                            Some(Value::Null) => {
                                null_bm.unset(row_idx);
                                offsets_builder.push(data_builder.len() as u32);
                            }
                            Some(Value::Missing) | None => {
                                missing_bm.unset(row_idx);
                                offsets_builder.push(data_builder.len() as u32);
                            }
                            _ => {
                                null_bm.unset(row_idx);
                                offsets_builder.push(data_builder.len() as u32);
                            }
                        }
                    }
                    TypedColumn::Utf8 {
                        data: data_builder.seal(),
                        offsets: offsets_builder.seal(),
                        null: null_bm,
                        missing: missing_bm,
                    }
                }
                ColumnType::Boolean | ColumnType::DateTime | ColumnType::Mixed => {
                    let mut data = Vec::with_capacity(num_rows);
                    let mut null_bm = Bitmap::all_set(num_rows);
                    let mut missing_bm = Bitmap::all_set(num_rows);
                    for (row_idx, record) in records.iter().enumerate() {
                        match record.to_variables().get(col_name) {
                            Some(Value::Null) => {
                                data.push(Value::Null);
                                null_bm.unset(row_idx);
                            }
                            Some(Value::Missing) | None => {
                                data.push(Value::Missing);
                                missing_bm.unset(row_idx);
                            }
                            Some(v) => {
                                data.push(v.clone());
                            }
                        }
                    }
                    TypedColumn::Mixed {
                        data,
                        null: null_bm,
                        missing: missing_bm,
                    }
                }
            };

            columns.push(column);
        }

        Ok(Some(ColumnBatch {
            columns,
            names: self.schema.names.clone(),
            selection: SelectionVector::All,
            len: num_rows,
        }))
    }

    fn schema(&self) -> &BatchSchema {
        &self.schema
    }

    fn close(&self) {
        self.source.close();
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn datetime_column_extracts_negative_fractional_epoch_without_panicking() {
        let column = super::TypedColumn::DateTime {
            data: crate::simd::padded_vec::PaddedVec::from_vec(vec![-1, -1_000_001]),
            null: crate::simd::bitmap::Bitmap::all_set(2),
            missing: crate::simd::bitmap::Bitmap::all_set(2),
        };
        for (row, micros) in [-1, -1_000_001].into_iter().enumerate() {
            let crate::common::types::Value::DateTime(timestamp) =
                super::BatchToRowAdapter::extract_value(&column, row)
            else {
                panic!("expected timestamp")
            };
            assert_eq!(timestamp.timestamp_micros(), micros);
        }
    }
    use super::*;

    #[test]
    fn lazy_concat_opens_only_the_requested_file_and_stops_after_close() {
        use std::cell::Cell;
        use std::rc::Rc;
        let opened = Rc::new(Cell::new(0));
        let opened_by_factory = opened.clone();
        let schema = BatchSchema {
            names: vec![],
            types: vec![],
        };
        let child_schema = schema.clone();
        let mut stream = LazyConcatBatchStream::new(schema, move || {
            opened_by_factory.set(opened_by_factory.get() + 1);
            Ok(Some(Box::new(PrecomputedBatchStream::new(
                vec![ColumnBatch {
                    columns: vec![],
                    names: vec![],
                    selection: SelectionVector::All,
                    len: 1,
                }],
                child_schema.clone(),
            )) as Box<dyn BatchStream>))
        });
        assert_eq!(opened.get(), 0);
        assert_eq!(stream.next_batch().unwrap().unwrap().len, 1);
        assert_eq!(opened.get(), 1);
        stream.close();
        assert!(stream.next_batch().unwrap().is_none());
        assert_eq!(opened.get(), 1);
    }

    #[test]
    fn lazy_concat_releases_previous_file_before_opening_next_and_preserves_errors() {
        use std::cell::Cell;
        use std::rc::Rc;
        struct TrackedBatch {
            active: Rc<Cell<usize>>,
            schema: BatchSchema,
            remaining: usize,
        }
        impl BatchStream for TrackedBatch {
            fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
                if self.remaining == 0 {
                    return Ok(None);
                }
                self.remaining = 0;
                Ok(Some(ColumnBatch {
                    columns: vec![],
                    names: vec![],
                    selection: SelectionVector::All,
                    len: 1,
                }))
            }
            fn schema(&self) -> &BatchSchema {
                &self.schema
            }
            fn close(&self) {}
        }
        impl Drop for TrackedBatch {
            fn drop(&mut self) {
                self.active.set(self.active.get() - 1);
            }
        }
        let active = Rc::new(Cell::new(0));
        let factory_active = active.clone();
        let schema = BatchSchema {
            names: vec![],
            types: vec![],
        };
        let child_schema = schema.clone();
        let mut opened = 0;
        let mut stream = LazyConcatBatchStream::new(schema, move || {
            assert_eq!(factory_active.get(), 0, "previous file remains open");
            opened += 1;
            if opened == 3 {
                return Err(crate::execution::types::StreamError::Reader("test error".to_string()));
            }
            factory_active.set(1);
            Ok(Some(Box::new(TrackedBatch {
                active: factory_active.clone(),
                schema: child_schema.clone(),
                remaining: opened - 1,
            }) as Box<dyn BatchStream>))
        });
        assert_eq!(stream.next_batch().unwrap().unwrap().len, 1);
        assert_eq!(active.get(), 1);
        assert!(matches!(
            stream.next_batch(),
            Err(crate::execution::types::StreamError::Reader(_))
        ));
        assert_eq!(active.get(), 0);
    }
    use crate::simd::bitmap::Bitmap;
    use crate::simd::padded_vec::{PaddedVec, PaddedVecBuilder};

    #[test]
    fn test_typed_column_int64_construction() {
        let data = PaddedVec::from_vec(vec![1i64, 2, 3]);
        let null = Bitmap::all_set(3);
        let missing = Bitmap::all_set(3);
        let col = TypedColumn::Int64 { data, null, missing };
        match &col {
            TypedColumn::Int64 { data, .. } => assert_eq!(data.len(), 3),
            _ => panic!("expected Int64"),
        }
    }

    #[test]
    fn test_typed_column_utf8_builder() {
        let mut data_builder = PaddedVecBuilder::<u8>::new();
        let mut offsets_builder = PaddedVecBuilder::<u32>::with_capacity(4);
        offsets_builder.push(0);
        data_builder.extend_from_slice(b"hello");
        offsets_builder.push(data_builder.len() as u32);
        data_builder.extend_from_slice(b"world");
        offsets_builder.push(data_builder.len() as u32);

        let data = data_builder.seal();
        let offsets = offsets_builder.seal();
        assert_eq!(&*data, b"helloworld");
        assert_eq!(&*offsets, &[0u32, 5, 10]);
    }

    #[test]
    fn test_batch_stream_trait_is_object_safe() {
        // Verify trait can be used as dyn
        fn _takes_stream(_s: &dyn BatchStream) {}
    }

    struct EmptyBatchStream {
        schema: BatchSchema,
    }

    impl BatchStream for EmptyBatchStream {
        fn next_batch(&mut self) -> crate::execution::types::StreamResult<Option<ColumnBatch>> {
            Ok(None)
        }
        fn schema(&self) -> &BatchSchema {
            &self.schema
        }
        fn close(&self) {}
    }

    #[test]
    fn test_empty_batch_stream() {
        let mut stream = EmptyBatchStream {
            schema: BatchSchema {
                names: vec![],
                types: vec![],
            },
        };
        assert!(stream.next_batch().unwrap().is_none());
    }

    #[test]
    fn test_column_batch_construction() {
        let col = TypedColumn::Int64 {
            data: PaddedVec::from_vec(vec![10, 20]),
            null: Bitmap::all_set(2),
            missing: Bitmap::all_set(2),
        };
        let batch = ColumnBatch {
            columns: vec![col],
            names: vec!["x".to_string()],
            selection: crate::simd::selection::SelectionVector::All,
            len: 2,
        };
        assert_eq!(batch.len, 2);
        assert_eq!(batch.names.len(), 1);
    }

    #[test]
    fn test_batch_to_row_adapter_empty() {
        use crate::execution::stream::RecordStream;
        let schema = BatchSchema {
            names: vec![],
            types: vec![],
        };
        struct NoBatches {
            schema: BatchSchema,
        }
        impl BatchStream for NoBatches {
            fn next_batch(&mut self) -> crate::execution::types::StreamResult<Option<ColumnBatch>> {
                Ok(None)
            }
            fn schema(&self) -> &BatchSchema {
                &self.schema
            }
            fn close(&self) {}
        }
        let mut adapter = BatchToRowAdapter::new(Box::new(NoBatches { schema }));
        assert!(adapter.next().unwrap().is_none());
    }

    #[test]
    fn test_batch_to_row_adapter_converts_int64() {
        use crate::execution::stream::RecordStream;
        let col = TypedColumn::Int64 {
            data: PaddedVec::from_vec(vec![10, 20, 30]),
            null: Bitmap::all_set(3),
            missing: Bitmap::all_set(3),
        };
        let batch = ColumnBatch {
            columns: vec![col],
            names: vec!["x".to_string()],
            selection: crate::simd::selection::SelectionVector::All,
            len: 3,
        };
        let schema = BatchSchema {
            names: vec!["x".to_string()],
            types: vec![ColumnType::Int64],
        };
        struct OneBatch {
            batch: Option<ColumnBatch>,
            schema: BatchSchema,
        }
        impl BatchStream for OneBatch {
            fn next_batch(&mut self) -> crate::execution::types::StreamResult<Option<ColumnBatch>> {
                Ok(self.batch.take())
            }
            fn schema(&self) -> &BatchSchema {
                &self.schema
            }
            fn close(&self) {}
        }
        let mut adapter = BatchToRowAdapter::new(Box::new(OneBatch {
            batch: Some(batch),
            schema,
        }));
        let r1 = adapter.next().unwrap().unwrap();
        assert_eq!(r1.to_variables()["x"], crate::common::types::Value::Int(10));
        let r2 = adapter.next().unwrap().unwrap();
        assert_eq!(r2.to_variables()["x"], crate::common::types::Value::Int(20));
        let r3 = adapter.next().unwrap().unwrap();
        assert_eq!(r3.to_variables()["x"], crate::common::types::Value::Int(30));
        assert!(adapter.next().unwrap().is_none());
    }

    #[test]
    fn test_batch_to_row_adapter_respects_selection() {
        use crate::execution::stream::RecordStream;
        let col = TypedColumn::Int64 {
            data: PaddedVec::from_vec(vec![10, 20, 30]),
            null: Bitmap::all_set(3),
            missing: Bitmap::all_set(3),
        };
        let mut sel = Bitmap::all_unset(3);
        sel.set(0);
        sel.set(2);
        let batch = ColumnBatch {
            columns: vec![col],
            names: vec!["x".to_string()],
            selection: crate::simd::selection::SelectionVector::Bitmap(sel),
            len: 3,
        };
        let schema = BatchSchema {
            names: vec!["x".to_string()],
            types: vec![ColumnType::Int64],
        };
        struct OneBatch {
            batch: Option<ColumnBatch>,
            schema: BatchSchema,
        }
        impl BatchStream for OneBatch {
            fn next_batch(&mut self) -> crate::execution::types::StreamResult<Option<ColumnBatch>> {
                Ok(self.batch.take())
            }
            fn schema(&self) -> &BatchSchema {
                &self.schema
            }
            fn close(&self) {}
        }
        let mut adapter = BatchToRowAdapter::new(Box::new(OneBatch {
            batch: Some(batch),
            schema,
        }));
        let r1 = adapter.next().unwrap().unwrap();
        assert_eq!(r1.to_variables()["x"], crate::common::types::Value::Int(10));
        let r2 = adapter.next().unwrap().unwrap();
        assert_eq!(r2.to_variables()["x"], crate::common::types::Value::Int(30));
        assert!(adapter.next().unwrap().is_none());
    }

    #[test]
    fn test_row_to_batch_adapter() {
        use crate::common::types::Value;
        use crate::execution::stream::InMemoryStream;
        use std::collections::VecDeque;

        let records = vec![
            Record::new_with_variables({
                let mut v = LinkedHashMap::new();
                v.insert("x".to_string(), Value::Int(1));
                v.insert("y".to_string(), Value::String("hello".to_string().into()));
                v
            }),
            Record::new_with_variables({
                let mut v = LinkedHashMap::new();
                v.insert("x".to_string(), Value::Int(2));
                v.insert("y".to_string(), Value::String("world".to_string().into()));
                v
            }),
        ];
        let source = InMemoryStream::new(VecDeque::from(records));
        let schema = BatchSchema {
            names: vec!["x".to_string(), "y".to_string()],
            types: vec![ColumnType::Int64, ColumnType::Utf8],
        };
        let mut adapter = RowToBatchAdapter::new(Box::new(source), schema);
        let batch = adapter.next_batch().unwrap().unwrap();
        assert_eq!(batch.len, 2);
        assert_eq!(batch.columns.len(), 2);
        match &batch.columns[0] {
            TypedColumn::Int64 { data, .. } => {
                assert_eq!(data[0], 1);
                assert_eq!(data[1], 2);
            }
            _ => panic!("expected Int64"),
        }
        assert!(adapter.next_batch().unwrap().is_none());
    }

    #[test]
    fn test_adapter_round_trip() {
        use crate::common::types::Value;
        use crate::execution::stream::{InMemoryStream, RecordStream};
        use std::collections::VecDeque;

        let records: Vec<Record> = (0..3)
            .map(|i| {
                let mut v = LinkedHashMap::new();
                v.insert("id".to_string(), Value::Int(i));
                v.insert("name".to_string(), Value::String(format!("item_{}", i).into()));
                Record::new_with_variables(v)
            })
            .collect();

        let source = InMemoryStream::new(VecDeque::from(records));
        let schema = BatchSchema {
            names: vec!["id".to_string(), "name".to_string()],
            types: vec![ColumnType::Int64, ColumnType::Utf8],
        };
        let batch_stream = RowToBatchAdapter::new(Box::new(source), schema);
        let mut row_stream = BatchToRowAdapter::new(Box::new(batch_stream));

        for i in 0..3 {
            let record = row_stream.next().unwrap().unwrap();
            assert_eq!(record.to_variables()["id"], Value::Int(i));
            assert_eq!(
                record.to_variables()["name"],
                Value::String(format!("item_{}", i).into())
            );
        }
        assert!(row_stream.next().unwrap().is_none());
    }

    #[test]
    fn typed_column_gather_preserves_values_types_and_null_missing_across_all_variants() {
        let mut null = Bitmap::all_set(4);
        null.unset(1);
        let mut missing = Bitmap::all_set(4);
        missing.unset(2);

        let mut bool_data = Bitmap::all_unset(4);
        bool_data.set(0);
        bool_data.set(3);

        let columns = vec![
            TypedColumn::Int64 {
                data: PaddedVec::from_vec(vec![10, 0, 0, 40]),
                null: null.clone(),
                missing: missing.clone(),
            },
            TypedColumn::Float64 {
                data: PaddedVec::from_vec(vec![1.5, 0.0, 0.0, -2.5]),
                null: null.clone(),
                missing: missing.clone(),
            },
            TypedColumn::DateTime {
                data: PaddedVec::from_vec(vec![1_000_000, 0, 0, 2_000_000]),
                null: null.clone(),
                missing: missing.clone(),
            },
            TypedColumn::Boolean {
                data: bool_data,
                null: null.clone(),
                missing: missing.clone(),
            },
            TypedColumn::Utf8 {
                data: PaddedVec::from_vec(b"alphagamma".to_vec()),
                offsets: PaddedVec::from_vec(vec![0, 5, 5, 5, 10]),
                null: null.clone(),
                missing: missing.clone(),
            },
            TypedColumn::DictUtf8 {
                dict_data: PaddedVec::from_vec(b"redblue".to_vec()),
                dict_offsets: PaddedVec::from_vec(vec![0, 3, 7]),
                codes: PaddedVec::from_vec(vec![0, 0, 0, 1]),
                null: null.clone(),
                missing: missing.clone(),
            },
            TypedColumn::Mixed {
                data: vec![Value::Int(7), Value::Null, Value::Missing, Value::String("ok".into())],
                null,
                missing,
            },
        ];

        let indices = [3u32, 1, 2, 0, 3];
        for col in &columns {
            let gathered = col.gather(&indices);
            for (dst, &src) in indices.iter().enumerate() {
                assert_eq!(
                    BatchToRowAdapter::extract_value(&gathered, dst),
                    BatchToRowAdapter::extract_value(col, src as usize),
                    "mismatch at dst={dst}, src={src}"
                );
            }
        }
    }
}
