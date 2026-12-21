//! The key encoding of GROUP BY, DISTINCT, the hash join and the set operations.
//!
//! Two cells or values get the same encoding under PartiQL §11.1.1 grouping/set equality
//! (`Logq.gkey` in `lean/Logq/Value.lean`): NULL and MISSING share canonical tag `4`, an
//! integral float and the equal integer share a key, -0.0 equals 0.0, every NaN is one value,
//! and a string's key is its (lossy) UTF-8 text. A key of exact kinds (`value_is_exact`) can
//! be decoded and compared without materializing it (`decode_value`, `compare_encoded_value`).

use crate::common::types::Value;
use crate::execution::batch::{BatchToRowAdapter, TypedColumn};
use ordered_float::OrderedFloat;

fn encode_bytes(bytes: &[u8], out: &mut Vec<u8>) {
    out.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
    out.extend_from_slice(bytes);
}

/// Canonical numeric key encoding for Float64: any float mathematically equal to an
/// Int64 (including `-0.0` and `0.0`) encodes identically to that Int64 under tag `0`;
/// all other floats encode under tag `1` with canonical NaN bits.
#[inline]
fn encode_float(value: f64, out: &mut Vec<u8>) {
    if let Some(exact_int) = crate::common::types::f64_to_exact_i64(value) {
        out.push(0);
        out.extend_from_slice(&exact_int.to_le_bytes());
    } else {
        out.push(1);
        out.extend_from_slice(&crate::common::types::canonical_f64_bits(value).to_le_bytes());
    }
}

fn encode_string(bytes: &[u8], out: &mut Vec<u8>) {
    out.push(3);
    match std::str::from_utf8(bytes) {
        Ok(s) => encode_bytes(s.as_bytes(), out),
        Err(_) => encode_bytes(String::from_utf8_lossy(bytes).as_bytes(), out),
    }
}

/// Encode a single already-valid UTF-8 string without scanning it for UTF-8 validity.
#[inline]
pub(crate) fn encode_valid_utf8(bytes: &[u8], out: &mut Vec<u8>) {
    out.push(3);
    encode_bytes(bytes, out);
}

/// Coerce `Value::Missing` to `Value::Null` (PartiQL §11.1.1 for `GROUP BY` keys).
#[inline]
pub(crate) fn coerce_missing_to_null(value: Value) -> Value {
    match value {
        Value::Missing => Value::Null,
        other => other,
    }
}

fn encode_slot_group_tag(slot_group: Option<crate::common::types::SlotGroupId>, out: &mut Vec<u8>) {
    match slot_group {
        None => out.push(0),
        Some(gid) => {
            out.push(1);
            out.extend_from_slice(&gid.get().to_le_bytes());
        }
    }
}

/// Encode a named `Record` (column names, canonical values in order, and out-of-band `slot_group`)
/// into `out` for row-pipeline `DISTINCT`, `INTERSECT`, and `EXCEPT`, matching
/// `BatchDistinctOperator`, `BatchSetFilterOperator`, and Lean's `SetOp.namedRowKey`.
pub(crate) fn encode_named_record_key(record: &crate::execution::stream::Record, out: &mut Vec<u8>) {
    out.clear();
    let vars = record.to_variables();
    out.extend_from_slice(&(vars.len() as u64).to_le_bytes());
    for (name, value) in vars.iter() {
        encode_bytes(name.as_bytes(), out);
        encode_value(value, out);
    }
    encode_slot_group_tag(record.slot_group(), out);
}

/// Encode `record`'s field values in positional order paired with `target_names` and
/// `target_slot_group` (1-to-1 with `record`'s fields) so uniform-schema `INTERSECT`/`EXCEPT`
/// probes align positionally without mutating the emitted `record`.
pub(crate) fn encode_aligned_record_key(
    record: &crate::execution::stream::Record,
    target_names: &[String],
    target_slot_group: Option<crate::common::types::SlotGroupId>,
    out: &mut Vec<u8>,
) {
    out.clear();
    let vars = record.to_variables();
    debug_assert_eq!(vars.len(), target_names.len());
    out.extend_from_slice(&(target_names.len() as u64).to_le_bytes());
    for (name, (_, value)) in target_names.iter().zip(vars.iter()) {
        encode_bytes(name.as_bytes(), out);
        encode_value(value, out);
    }
    encode_slot_group_tag(target_slot_group, out);
}

/// Append the GROUP BY (and DISTINCT) key encoding of one cell: equal encodings under
/// PartiQL §11.1.1 (`Logq.gkey`: NULL and MISSING unify to tag `4`). Inlined into both
/// per-row loops, as it was into GROUP BY's alone.
#[inline]
pub(crate) fn encode_column(column: &TypedColumn, row: usize, out: &mut Vec<u8>) {
    let (null, missing) = column.masks();
    if !missing.is_set(row) || !null.is_set(row) {
        out.push(4);
        return;
    }
    match column {
        TypedColumn::Int64 { data, .. } => {
            out.push(0);
            out.extend_from_slice(&data[row].to_le_bytes());
        }
        TypedColumn::Float64 { data, .. } => encode_float(data[row], out),
        TypedColumn::Boolean { data, .. } => {
            out.push(2);
            out.push(data.is_set(row) as u8);
        }
        TypedColumn::Utf8 { data, offsets, .. } => {
            encode_string(&data[offsets[row] as usize..offsets[row + 1] as usize], out)
        }
        TypedColumn::DictUtf8 {
            dict_data,
            dict_offsets,
            codes,
            ..
        } => {
            let code = codes[row] as usize;
            encode_string(
                &dict_data[dict_offsets[code] as usize..dict_offsets[code + 1] as usize],
                out,
            );
        }
        TypedColumn::Mixed { data, .. } => encode_value(&data[row], out),
        TypedColumn::DateTime { .. } => encode_value(&BatchToRowAdapter::extract_value(column, row), out),
    }
}

pub(crate) fn encode_value(value: &Value, out: &mut Vec<u8>) {
    match value {
        Value::Int(value) => {
            out.push(0);
            out.extend_from_slice(&value.to_le_bytes());
        }
        Value::Float(value) => encode_float(value.0, out),
        Value::Boolean(value) => {
            out.push(2);
            out.push(*value as u8);
        }
        Value::String(value) => encode_valid_utf8(value.as_bytes(), out),
        Value::Null | Value::Missing => out.push(4),
        Value::DateTime(value) => {
            out.push(5);
            out.extend_from_slice(&value.timestamp().to_le_bytes());
            out.extend_from_slice(&value.timestamp_subsec_nanos().to_le_bytes());
        }
        Value::HttpRequest(value) => {
            out.push(6);
            encode_bytes(value.http_method.as_bytes(), out);
            encode_bytes(value.url_raw.as_bytes(), out);
            encode_bytes(value.http_version.as_bytes(), out);
        }
        Value::Host(value) => {
            out.push(7);
            encode_bytes(value.hostname.as_bytes(), out);
            out.extend_from_slice(&value.port.to_le_bytes());
        }
        // LinkedHashMap equality includes insertion order, as does this key.
        Value::Object(values) => {
            out.push(9);
            out.extend_from_slice(&(values.len() as u64).to_le_bytes());
            for (name, value) in values.iter() {
                encode_bytes(name.as_bytes(), out);
                encode_value(value, out);
            }
        }
        Value::Array(values) => {
            out.push(10);
            out.extend_from_slice(&(values.len() as u64).to_le_bytes());
            for value in values {
                encode_value(value, out);
            }
        }
    }
}

/// Whether `decode_value` reproduces this cell's desired output `Value` without storing
/// `exact_keys`. When `coerce_missing_to_null` is `true` (`GROUP BY`), tag `4` decodes to
/// `Value::Null` for both `Null` and `Missing`. When `false` (parallel `DISTINCT`), `Missing`
/// is not exact so first-occurrence `Value::Missing` is preserved via `exact_keys`.
pub(crate) fn cell_is_exact(column: &TypedColumn, row: usize, coerce_missing_to_null: bool) -> bool {
    let (null, missing) = column.masks();
    if !missing.is_set(row) {
        return coerce_missing_to_null;
    }
    if !null.is_set(row) {
        return true;
    }
    match column {
        TypedColumn::Float64 { data, .. } => float_is_exact(data[row]),
        TypedColumn::Mixed { data, .. } => value_is_exact(&data[row], coerce_missing_to_null),
        // A string column's key holds the same lossy UTF-8 conversion that its values show,
        // and a date-time column holds UTC instants.
        _ => true,
    }
}

pub(crate) fn value_is_exact(value: &Value, coerce_missing_to_null: bool) -> bool {
    match value {
        Value::Int(_) | Value::Boolean(_) | Value::String(_) | Value::Null => true,
        Value::Missing => coerce_missing_to_null,
        Value::Float(value) => float_is_exact(value.0),
        Value::DateTime(value) => {
            value.offset().local_minus_utc() == 0
                && chrono::DateTime::from_timestamp(value.timestamp(), value.timestamp_subsec_nanos()).is_some()
        }
        Value::HttpRequest(_) | Value::Host(_) | Value::Object(_) | Value::Array(_) => false,
    }
}

/// Returns `true` iff `decode_value` reproduces this exact `Value::Float` (same variant
/// and exact bit pattern). Integral floats in the Int64 range encode under tag `0` (so
/// they share a key with Int64) and must record `exact_keys` to preserve the `Float`
/// first-occurrence representative; non-canonical NaNs also record `exact_keys`.
fn float_is_exact(value: f64) -> bool {
    crate::common::types::f64_to_exact_i64(value).is_none()
        && crate::common::types::canonical_f64_bits(value) == value.to_bits()
}

/// Decode the next value of an encoded key, if it is of a kind whose exact values the
/// encoding keeps whole (`value_is_exact`): an integer, float, boolean, string, NULL,
/// MISSING, or a UTC date-time.
pub(crate) fn decode_value(bytes: &mut &[u8]) -> Option<Value> {
    let (&tag, rest) = bytes.split_first()?;
    *bytes = rest;
    Some(match tag {
        0 => Value::Int(i64::from_le_bytes(take(bytes)?)),
        1 => Value::Float(OrderedFloat(f64::from_bits(u64::from_le_bytes(take(bytes)?)))),
        2 => Value::Boolean(take::<1>(bytes)?[0] != 0),
        3 => {
            let len = usize::try_from(u64::from_le_bytes(take(bytes)?)).ok()?;
            let (text, rest) = bytes.split_at_checked(len)?;
            *bytes = rest;
            Value::String(std::str::from_utf8(text).ok()?.into())
        }
        4 => Value::Null,
        5 => {
            let seconds = i64::from_le_bytes(take(bytes)?);
            let nanos = u32::from_le_bytes(take(bytes)?);
            Value::DateTime(chrono::DateTime::from_timestamp(seconds, nanos)?.fixed_offset())
        }
        _ => return None,
    })
}

/// Skip one exact-encoded value inside a `PartialAggregateState` key buffer.
#[inline]
pub(crate) fn skip_encoded_value(bytes: &mut &[u8]) -> Option<()> {
    let (&tag, rest) = bytes.split_first()?;
    *bytes = rest;
    match tag {
        0 | 1 => {
            take::<8>(bytes)?;
            Some(())
        }
        2 => {
            take::<1>(bytes)?;
            Some(())
        }
        3 => {
            let len = usize::try_from(u64::from_le_bytes(take(bytes)?)).ok()?;
            let (_, rest) = bytes.split_at_checked(len)?;
            *bytes = rest;
            Some(())
        }
        4 => Some(()),
        5 => {
            take::<12>(bytes)?;
            Some(())
        }
        _ => None,
    }
}

/// Skip one encoded value of any kind, the composite ones (`HttpRequest`, `Host`, objects and
/// arrays) included: where a key's leading columns end inside the key.
pub(crate) fn skip_any_encoded_value(bytes: &mut &[u8]) -> Option<()> {
    fn skip_bytes(bytes: &mut &[u8]) -> Option<()> {
        let len = usize::try_from(u64::from_le_bytes(take(bytes)?)).ok()?;
        let (_, rest) = bytes.split_at_checked(len)?;
        *bytes = rest;
        Some(())
    }
    let (&tag, rest) = bytes.split_first()?;
    match tag {
        6 => {
            *bytes = rest;
            for _ in 0..3 {
                skip_bytes(bytes)?;
            }
        }
        7 => {
            *bytes = rest;
            skip_bytes(bytes)?;
            take::<2>(bytes)?;
        }
        9 | 10 => {
            *bytes = rest;
            let count = u64::from_le_bytes(take(bytes)?);
            for _ in 0..count {
                if tag == 9 {
                    skip_bytes(bytes)?;
                }
                skip_any_encoded_value(bytes)?;
            }
        }
        _ => skip_encoded_value(bytes)?,
    }
    Some(())
}

/// Compare one exact-encoded value directly against `other` with zero heap allocations.
/// Produces the exact ordering of `compare_values_ordered(&decode_value(..), other, ordering)`.
#[inline]
pub(crate) fn compare_encoded_value(
    bytes: &mut &[u8],
    other: &Value,
    ordering: crate::execution::types::Ordering,
) -> Option<std::cmp::Ordering> {
    use crate::execution::prefix_sort::{compare_value_with_str_ordered, compare_values_ordered};
    let (&tag, rest) = bytes.split_first()?;
    *bytes = rest;
    Some(match tag {
        0 => compare_values_ordered(&Value::Int(i64::from_le_bytes(take(bytes)?)), other, ordering),
        1 => compare_values_ordered(
            &Value::Float(OrderedFloat(f64::from_bits(u64::from_le_bytes(take(bytes)?)))),
            other,
            ordering,
        ),
        2 => compare_values_ordered(&Value::Boolean(take::<1>(bytes)?[0] != 0), other, ordering),
        3 => {
            let len = usize::try_from(u64::from_le_bytes(take(bytes)?)).ok()?;
            let (text, rest) = bytes.split_at_checked(len)?;
            *bytes = rest;
            let s = std::str::from_utf8(text).ok()?;
            compare_value_with_str_ordered(other, s, ordering).reverse()
        }
        4 => compare_values_ordered(&Value::Null, other, ordering),
        5 => {
            let seconds = i64::from_le_bytes(take(bytes)?);
            let nanos = u32::from_le_bytes(take(bytes)?);
            let dt = chrono::DateTime::from_timestamp(seconds, nanos)?.fixed_offset();
            compare_values_ordered(&Value::DateTime(dt), other, ordering)
        }
        _ => return None,
    })
}

fn take<const N: usize>(bytes: &mut &[u8]) -> Option<[u8; N]> {
    let (head, rest) = bytes.split_first_chunk::<N>()?;
    *bytes = rest;
    Some(*head)
}

#[cfg(test)]
mod skip_tests {
    use super::*;
    use crate::common::types::{Host, HttpRequest};
    use linked_hash_map::LinkedHashMap;

    /// Every kind of value, nested ones included: skipping one encoded value leaves exactly the
    /// bytes after it.
    #[test]
    fn skipping_any_value_stops_where_the_next_begins() {
        let mut object = LinkedHashMap::new();
        object.insert("a".to_string(), Value::Int(1));
        object.insert(
            "b".to_string(),
            Value::Array(vec![Value::Null, Value::String("x".into())]),
        );
        let values = vec![
            Value::Int(-7),
            Value::Float(OrderedFloat(1.5)),
            Value::Float(OrderedFloat(2.0)),
            Value::Boolean(true),
            Value::String("β, text".into()),
            Value::Null,
            Value::Missing,
            Value::DateTime(
                chrono::DateTime::from_timestamp(1_700_000_000, 5)
                    .unwrap()
                    .fixed_offset(),
            ),
            Value::Host(Box::new(Host {
                hostname: "example.test".into(),
                port: 8080,
            })),
            Value::HttpRequest(Box::new(HttpRequest {
                http_method: "GET".into(),
                url_raw: "https://example.test/p?q=1".into(),
                http_version: "HTTP/1.1".into(),
            })),
            Value::Object(Box::new(object)),
            Value::Array(vec![Value::Int(1), Value::Array(vec![]), Value::Missing]),
        ];
        for first in &values {
            for second in &values {
                let mut encoded = Vec::new();
                encode_value(first, &mut encoded);
                let first_len = encoded.len();
                encode_value(second, &mut encoded);
                let mut rest = encoded.as_slice();
                assert_eq!(skip_any_encoded_value(&mut rest), Some(()), "{first:?}");
                assert_eq!(encoded.len() - rest.len(), first_len, "{first:?}");
                assert_eq!(skip_any_encoded_value(&mut rest), Some(()), "{second:?}");
                assert!(rest.is_empty(), "{second:?}");
            }
        }
        let mut truncated: &[u8] = &[3, 9, 0, 0, 0, 0, 0, 0, 0, b'a'];
        assert_eq!(skip_any_encoded_value(&mut truncated), None);
    }
}
