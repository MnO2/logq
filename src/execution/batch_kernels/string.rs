//! Typed string kernels (`lower`, `upper`, `trim`, `substring`, `char_length`, `concat`).

use super::{Operand, validity};
use crate::common::types::Value;
use crate::execution::batch::TypedColumn;
use crate::functions::registry::BuiltinKernel;
use crate::simd::bitmap::Bitmap;
use crate::simd::padded_vec::PaddedVec;
use compact_str::CompactString;

/// `lower(s)`: `CompactString::to_lowercase`, which is ASCII lowercasing on ASCII text. Bytes
/// that are not UTF-8 read as the row evaluator reads them, with U+FFFD for each bad sequence.
pub(super) fn lowercase_into(bytes: &[u8], out: &mut Vec<u8>) {
    if bytes.is_ascii() {
        let start = out.len();
        out.extend_from_slice(bytes);
        out[start..].make_ascii_lowercase();
    } else {
        out.extend_from_slice(CompactString::from_str_to_lowercase(&String::from_utf8_lossy(bytes)).as_bytes());
    }
}

/// `upper(s)`: `CompactString::to_uppercase`; see [`lowercase_into`].
pub(super) fn uppercase_into(bytes: &[u8], out: &mut Vec<u8>) {
    if bytes.is_ascii() {
        let start = out.len();
        out.extend_from_slice(bytes);
        out[start..].make_ascii_uppercase();
    } else {
        out.extend_from_slice(CompactString::from_str_to_uppercase(&String::from_utf8_lossy(bytes)).as_bytes());
    }
}

/// `trim`/`ltrim`/`rtrim`: matches `str::trim`/`trim_start`/`trim_end` over UTF-8 (with lossy
/// decoding for invalid bytes, matching `Value::String`).
pub(super) fn trim_into(kernel: BuiltinKernel, bytes: &[u8], out: &mut Vec<u8>) {
    fn apply(kernel: BuiltinKernel, s: &str) -> &str {
        match kernel {
            BuiltinKernel::LTrim => s.trim_start(),
            BuiltinKernel::RTrim => s.trim_end(),
            _ => s.trim(),
        }
    }
    match std::str::from_utf8(bytes) {
        Ok(s) => out.extend_from_slice(apply(kernel, s).as_bytes()),
        Err(_) => {
            let owned = String::from_utf8_lossy(bytes);
            out.extend_from_slice(apply(kernel, &owned).as_bytes());
        }
    }
}

/// `substring(s, start[, len])` with 0-based `start` and optional `take` character count.
pub(super) fn substring_into(bytes: &[u8], start: usize, take: Option<usize>, out: &mut Vec<u8>) {
    if bytes.is_ascii() {
        let s = start.min(bytes.len());
        let e = match take {
            Some(n) => s.saturating_add(n).min(bytes.len()),
            None => bytes.len(),
        };
        out.extend_from_slice(&bytes[s..e]);
        return;
    }
    let slice_utf8 = |text: &str, out: &mut Vec<u8>| {
        let mut iter = text.char_indices();
        let Some((start_byte, _)) = iter.nth(start) else {
            return;
        };
        match take {
            Some(0) => {}
            Some(n) => match iter.nth(n - 1) {
                Some((end_byte, _)) => out.extend_from_slice(&text.as_bytes()[start_byte..end_byte]),
                None => out.extend_from_slice(&text.as_bytes()[start_byte..]),
            },
            None => out.extend_from_slice(&text.as_bytes()[start_byte..]),
        }
    };
    match std::str::from_utf8(bytes) {
        Ok(text) => slice_utf8(text, out),
        Err(_) => {
            let owned = String::from_utf8_lossy(bytes);
            slice_utf8(&owned, out);
        }
    }
}

#[inline]
fn utf8_char_len(bytes: &[u8]) -> i64 {
    if bytes.is_ascii() {
        bytes.len() as i64
    } else {
        match std::str::from_utf8(bytes) {
            Ok(text) => text.chars().count() as i64,
            Err(_) => String::from_utf8_lossy(bytes).chars().count() as i64,
        }
    }
}

/// `char_length(s)` / `character_length(s)` over `Utf8` or `DictUtf8` columns.
pub(super) fn char_length_column(column: &TypedColumn, len: usize, active: &Bitmap) -> Option<TypedColumn> {
    match column {
        TypedColumn::DictUtf8 {
            dict_data,
            dict_offsets,
            codes,
            null,
            missing,
        } => {
            let entries = dict_offsets.len().saturating_sub(1);
            let mut lens = Vec::with_capacity(entries);
            for entry in 0..entries {
                let bytes = &dict_data[dict_offsets[entry] as usize..dict_offsets[entry + 1] as usize];
                lens.push(utf8_char_len(bytes));
            }
            let mut present = null.and(missing);
            present.and_inplace(active);
            let dense = present.count_ones() == len;
            let mut out = vec![0i64; len];
            for (row, dst) in out.iter_mut().enumerate() {
                if dense || present.is_set(row) {
                    *dst = lens[codes[row] as usize];
                }
            }
            Some(TypedColumn::Int64 {
                data: PaddedVec::from_vec(out),
                null: null.clone(),
                missing: missing.clone(),
            })
        }
        TypedColumn::Utf8 {
            data,
            offsets,
            null,
            missing,
        } => {
            let mut present = null.and(missing);
            present.and_inplace(active);
            let dense = present.count_ones() == len;
            let mut out = vec![0i64; len];
            for (row, dst) in out.iter_mut().enumerate() {
                if dense || present.is_set(row) {
                    *dst = utf8_char_len(&data[offsets[row] as usize..offsets[row + 1] as usize]);
                }
            }
            Some(TypedColumn::Int64 {
                data: PaddedVec::from_vec(out),
                null: null.clone(),
                missing: missing.clone(),
            })
        }
        _ => None,
    }
}

#[inline]
fn string_cell_bytes(column: &TypedColumn, row: usize) -> &[u8] {
    match column {
        TypedColumn::Utf8 { data, offsets, .. } => &data[offsets[row] as usize..offsets[row + 1] as usize],
        TypedColumn::DictUtf8 {
            dict_data,
            dict_offsets,
            codes,
            ..
        } => {
            let code = codes[row] as usize;
            &dict_data[dict_offsets[code] as usize..dict_offsets[code + 1] as usize]
        }
        _ => unreachable!("validated string column"),
    }
}

/// Binary string concatenation (`a || b`) over string columns and/or string constants.
pub(super) fn concat_strings(
    left: &Operand<'_>,
    right: &Operand<'_>,
    len: usize,
    active: &Bitmap,
) -> Option<TypedColumn> {
    match (left, right) {
        (Operand::Column(col), Operand::Scalar(Value::String(suffix))) => {
            let suffix = suffix.as_bytes();
            map_strings(col, len, active, |bytes, out| {
                out.extend_from_slice(bytes);
                out.extend_from_slice(suffix);
            })
        }
        (Operand::Scalar(Value::String(prefix)), Operand::Column(col)) => {
            let prefix = prefix.as_bytes();
            map_strings(col, len, active, |bytes, out| {
                out.extend_from_slice(prefix);
                out.extend_from_slice(bytes);
            })
        }
        (Operand::Column(left_col), Operand::Column(right_col)) => {
            let is_str = |c: &TypedColumn| matches!(c, TypedColumn::Utf8 { .. } | TypedColumn::DictUtf8 { .. });
            if !is_str(left_col) || !is_str(right_col) {
                return None;
            }
            let (l_null, l_missing) = validity(left_col);
            let (r_null, r_missing) = validity(right_col);
            let null = l_null.and(r_null);
            let missing = l_missing.and(r_missing);
            let mut present = null.and(&missing);
            present.and_inplace(active);
            let dense = present.count_ones() == len;
            let mut out = Vec::with_capacity(present.count_ones().saturating_mul(16) + 8);
            let mut offsets = Vec::with_capacity(len + 1);
            offsets.push(0u32);
            for row in 0..len {
                if dense || present.is_set(row) {
                    out.extend_from_slice(string_cell_bytes(left_col, row));
                    out.extend_from_slice(string_cell_bytes(right_col, row));
                }
                offsets.push(u32::try_from(out.len()).ok()?);
            }
            Some(TypedColumn::Utf8 {
                data: PaddedVec::from_vec(out),
                offsets: PaddedVec::from_vec(offsets),
                null,
                missing,
            })
        }
        _ => None,
    }
}

/// A string function of one string column and constants, as a column: applied once per
/// dictionary entry of a `DictUtf8` column, whose rows keep their codes, and once per present
/// active row of a `Utf8` column. NULL and MISSING rows stay NULL and MISSING, which is the
/// function's `NullHandling::Propagate`. `None` for a column that does not hold strings.
pub(super) fn map_strings(
    column: &TypedColumn,
    len: usize,
    active: &Bitmap,
    mut transform: impl FnMut(&[u8], &mut Vec<u8>),
) -> Option<TypedColumn> {
    match column {
        TypedColumn::DictUtf8 {
            dict_data,
            dict_offsets,
            codes,
            null,
            missing,
        } => {
            let entries = dict_offsets.len().saturating_sub(1);
            let mut data = Vec::with_capacity(dict_data.len() + 8);
            let mut offsets = Vec::with_capacity(entries + 1);
            offsets.push(0u32);
            for entry in 0..entries {
                let bytes = &dict_data[dict_offsets[entry] as usize..dict_offsets[entry + 1] as usize];
                transform(bytes, &mut data);
                offsets.push(u32::try_from(data.len()).ok()?);
            }
            Some(TypedColumn::DictUtf8 {
                dict_data: PaddedVec::from_vec(data),
                dict_offsets: PaddedVec::from_vec(offsets),
                codes: codes.clone(),
                null: null.clone(),
                missing: missing.clone(),
            })
        }
        TypedColumn::Utf8 {
            data,
            offsets,
            null,
            missing,
        } => {
            let mut present = null.and(missing);
            present.and_inplace(active);
            let active_count = present.count_ones();
            let dense = active_count == len;
            let init_cap = if dense {
                data.len() + 8
            } else {
                active_count.saturating_mul(16).min(data.len()) + 8
            };
            let mut out = Vec::with_capacity(init_cap);
            let mut out_offsets = Vec::with_capacity(len + 1);
            out_offsets.push(0u32);
            for row in 0..len {
                if dense || present.is_set(row) {
                    transform(&data[offsets[row] as usize..offsets[row + 1] as usize], &mut out);
                }
                out_offsets.push(u32::try_from(out.len()).ok()?);
            }
            Some(TypedColumn::Utf8 {
                data: PaddedVec::from_vec(out),
                offsets: PaddedVec::from_vec(out_offsets),
                null: null.clone(),
                missing: missing.clone(),
            })
        }
        _ => None,
    }
}
