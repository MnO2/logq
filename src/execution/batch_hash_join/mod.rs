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

use crate::common::types::{Value, apply_path_to_value};
use crate::execution::batch::{BatchToRowAdapter, ColumnBatch, TypedColumn};
use crate::syntax::ast::{PathExpr, PathSegment};
use hashbrown::DefaultHashBuilder;
use std::hash::{BuildHasher, Hasher};

mod build_column;
mod grace_spill;
mod index;
mod left_build;
mod probe;
mod table;

use build_column::*;
pub(crate) use grace_spill::*;
use index::*;
pub(crate) use left_build::*;
pub(crate) use probe::*;
pub(crate) use table::*;

#[cfg(test)]
mod build_side_tests;

/// Name of the column [`JoinKeyTagOperator`] appends: the bucket of the left table (the first
/// left row with the same key) that a right row falls in. A NUL cannot start a field name the
/// planner resolves, so no query column collides with it.
pub(crate) const JOIN_BUCKET_COLUMN: &str = "\u{0}join-bucket";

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
