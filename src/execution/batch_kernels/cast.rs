//! Typed `CAST` kernels including UTC/offset-preserving `CAST(x AS TIMESTAMP)`.

use super::{Frontier, Operand, evaluated_rows, first_set_below, set_rows, validity};
use crate::common::types::Value;
use crate::execution::batch::TypedColumn;
use crate::execution::types::{ExpressionError, cast_value};
use crate::simd::bitmap::Bitmap;
use crate::simd::padded_vec::PaddedVec;
use crate::syntax::ast::CastType;
use compact_str::CompactString;
use std::borrow::Cow;
use std::io::Write;

/// `CAST(operand AS kind)` (`cast_value`) for a typed operand: NULL and MISSING pass through,
/// and a value that does not convert is its row's error. Sources without a typed kernel —
/// `Mixed` columns, and pairs of types `cast_value` always rejects — are `None`.
pub(super) fn cast<'a>(
    operand: Operand<'a>,
    kind: &CastType,
    len: usize,
    active: &Bitmap,
    frontier: &mut Frontier,
) -> Option<Operand<'a>> {
    let column = match operand {
        Operand::Scalar(value) => {
            return Some(Operand::Scalar(match cast_value(value, kind) {
                Ok(value) => value,
                Err(error) => {
                    if let Some(row) = first_set_below(active, frontier.limit()) {
                        frontier.fail(row, error);
                    }
                    Value::Null
                }
            }));
        }
        Operand::Column(column) => column,
    };
    let (null, missing) = validity(&column);
    let output = match (column.as_ref(), kind) {
        (TypedColumn::Int64 { .. }, CastType::Int)
        | (TypedColumn::Float64 { .. }, CastType::Float)
        | (TypedColumn::Boolean { .. }, CastType::Boolean)
        | (TypedColumn::Utf8 { .. } | TypedColumn::DictUtf8 { .. }, CastType::Varchar)
        | (TypedColumn::DateTime { .. }, CastType::Timestamp) => {
            return Some(Operand::Column(column));
        }
        (TypedColumn::Utf8 { .. } | TypedColumn::DictUtf8 { .. }, CastType::Timestamp) => {
            let mut timestamps = vec![None; len];
            parse_strings(
                &column,
                active,
                frontier,
                |text| crate::functions::datetime::parse_timestamp_str(text).ok(),
                |row, timestamp| timestamps[row] = Some(timestamp),
            );
            timestamp_column(timestamps, null, missing)
        }
        (TypedColumn::Int64 { data, .. }, CastType::Float) => TypedColumn::Float64 {
            data: PaddedVec::from_vec(data.iter().map(|&value| value as f64).collect()),
            null: null.clone(),
            missing: missing.clone(),
        },
        (TypedColumn::Int64 { data, .. }, CastType::Varchar) => {
            format_strings(&column, len, active, |row, out| push_i64(data[row], out))?
        }
        (TypedColumn::Float64 { data, .. }, CastType::Int) => {
            let mut out = vec![0i64; len];
            for row in set_rows(&evaluated_rows(&column, active, frontier)) {
                match crate::common::types::f64_trunc_to_checked_i64(data[row]) {
                    Some(value) => out[row] = value,
                    None => {
                        frontier.fail(row, ExpressionError::NumericOverflow);
                        break;
                    }
                }
            }
            TypedColumn::Int64 {
                data: PaddedVec::from_vec(out),
                null: null.clone(),
                missing: missing.clone(),
            }
        }
        (TypedColumn::Float64 { data, .. }, CastType::Varchar) => format_strings(&column, len, active, |row, out| {
            // `OrderedFloat`'s `to_string`, as `cast_value` formats it.
            let _ = write!(out, "{}", ordered_float::OrderedFloat(data[row]));
        })?,
        (TypedColumn::Boolean { data, .. }, CastType::Int) => TypedColumn::Int64 {
            data: PaddedVec::from_vec((0..len).map(|row| i64::from(data.is_set(row))).collect()),
            null: null.clone(),
            missing: missing.clone(),
        },
        (TypedColumn::Boolean { data, .. }, CastType::Varchar) => format_strings(&column, len, active, |row, out| {
            out.extend_from_slice(if data.is_set(row) { b"true" } else { b"false" });
        })?,
        (TypedColumn::Utf8 { .. } | TypedColumn::DictUtf8 { .. }, CastType::Int) => {
            let mut out = vec![0i64; len];
            parse_strings(
                &column,
                active,
                frontier,
                |text| text.parse::<i64>().ok(),
                |row, value| out[row] = value,
            );
            TypedColumn::Int64 {
                data: PaddedVec::from_vec(out),
                null: null.clone(),
                missing: missing.clone(),
            }
        }
        (TypedColumn::Utf8 { .. } | TypedColumn::DictUtf8 { .. }, CastType::Float) => {
            let mut out = vec![0f64; len];
            parse_strings(
                &column,
                active,
                frontier,
                |text| text.parse::<f64>().ok().filter(|value| value.is_finite()),
                |row, value| out[row] = value,
            );
            TypedColumn::Float64 {
                data: PaddedVec::from_vec(out),
                null: null.clone(),
                missing: missing.clone(),
            }
        }
        (TypedColumn::Utf8 { .. } | TypedColumn::DictUtf8 { .. }, CastType::Boolean) => {
            let mut out = Bitmap::all_unset(len);
            parse_strings(
                &column,
                active,
                frontier,
                |text| match CompactString::from_str_to_lowercase(text).as_str() {
                    "true" => Some(true),
                    "false" => Some(false),
                    _ => None,
                },
                |row, value| {
                    if value {
                        out.set(row)
                    }
                },
            );
            TypedColumn::Boolean {
                data: out,
                null: null.clone(),
                missing: missing.clone(),
            }
        }
        _ => return None,
    };
    Some(Operand::Column(Cow::Owned(output)))
}

/// The column of `CAST(text AS TIMESTAMP)` from the timestamps read on the evaluated rows: a
/// typed `DateTime` column when every one is UTC in whole microseconds, which that column holds
/// exactly (UTC microseconds), and otherwise a `Mixed` column of the `Value::DateTime`s with
/// their offsets and nanoseconds.
fn timestamp_column(
    timestamps: Vec<Option<chrono::DateTime<chrono::FixedOffset>>>,
    null: &Bitmap,
    missing: &Bitmap,
) -> TypedColumn {
    let typed = timestamps
        .iter()
        .flatten()
        .all(|timestamp| timestamp.offset().local_minus_utc() == 0 && timestamp.timestamp_subsec_nanos() % 1000 == 0);
    if typed {
        TypedColumn::DateTime {
            data: PaddedVec::from_vec(
                timestamps
                    .iter()
                    .map(|timestamp| timestamp.map_or(0, |timestamp| timestamp.timestamp_micros()))
                    .collect(),
            ),
            null: null.clone(),
            missing: missing.clone(),
        }
    } else {
        TypedColumn::Mixed {
            data: timestamps
                .into_iter()
                .map(|timestamp| timestamp.map_or(Value::Null, Value::DateTime))
                .collect(),
            null: null.clone(),
            missing: missing.clone(),
        }
    }
}

/// `value.to_string()` appended to `out`.
pub(super) fn push_i64(value: i64, out: &mut Vec<u8>) {
    let mut digits = [0u8; 20];
    let mut at = digits.len();
    let mut rest = value.unsigned_abs();
    loop {
        at -= 1;
        digits[at] = b'0' + (rest % 10) as u8;
        rest /= 10;
        if rest == 0 {
            break;
        }
    }
    if value < 0 {
        out.push(b'-');
    }
    out.extend_from_slice(&digits[at..]);
}

/// A string column with the text `format` writes for each present active row of `column`.
fn format_strings(
    column: &TypedColumn,
    len: usize,
    active: &Bitmap,
    mut format: impl FnMut(usize, &mut Vec<u8>),
) -> Option<TypedColumn> {
    let (null, missing) = validity(column);
    let mut present = null.and(missing);
    present.and_inplace(active);
    let dense = present.count_ones() == len;
    let mut data = Vec::with_capacity(len * 8 + 8);
    let mut offsets = Vec::with_capacity(len + 1);
    offsets.push(0u32);
    for row in 0..len {
        if dense || present.is_set(row) {
            format(row, &mut data);
        }
        offsets.push(u32::try_from(data.len()).ok()?);
    }
    Some(TypedColumn::Utf8 {
        data: PaddedVec::from_vec(data),
        offsets: PaddedVec::from_vec(offsets),
        null: null.clone(),
        missing: missing.clone(),
    })
}

/// Parses the strings of the rows a cast evaluates, in row order, passing each value to
/// `store`; the first string `parse` rejects is its row's `TypeMismatch`. A dictionary entry
/// is parsed once. Bytes that are not UTF-8 never parse: the row evaluator reads them with
/// U+FFFD, which no number or boolean contains.
fn parse_strings<T: Copy>(
    column: &TypedColumn,
    active: &Bitmap,
    frontier: &mut Frontier,
    parse: impl Fn(&str) -> Option<T>,
    mut store: impl FnMut(usize, T),
) {
    let parse = |bytes: &[u8]| std::str::from_utf8(bytes).ok().and_then(&parse);
    let rows = evaluated_rows(column, active, frontier);
    match column {
        TypedColumn::Utf8 { data, offsets, .. } => {
            for row in set_rows(&rows) {
                match parse(&data[offsets[row] as usize..offsets[row + 1] as usize]) {
                    Some(value) => store(row, value),
                    None => {
                        frontier.fail(row, ExpressionError::TypeMismatch);
                        return;
                    }
                }
            }
        }
        TypedColumn::DictUtf8 {
            dict_data,
            dict_offsets,
            codes,
            ..
        } => {
            let mut parsed: Vec<Option<Option<T>>> = vec![None; dict_offsets.len().saturating_sub(1)];
            for row in set_rows(&rows) {
                let code = codes[row] as usize;
                let entry = *parsed[code].get_or_insert_with(|| {
                    parse(&dict_data[dict_offsets[code] as usize..dict_offsets[code + 1] as usize])
                });
                match entry {
                    Some(value) => store(row, value),
                    None => {
                        frontier.fail(row, ExpressionError::TypeMismatch);
                        return;
                    }
                }
            }
        }
        _ => unreachable!("string columns only"),
    }
}
