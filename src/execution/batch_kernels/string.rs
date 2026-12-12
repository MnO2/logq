//! Typed string kernels (`lower`, `upper`, `trim`, `substring`, `char_length`, `concat`).

use super::{Frontier, Operand, evaluated_rows, first_set_below, set_rows, validity};
use crate::common::types::Value;
use crate::execution::batch::TypedColumn;
use crate::execution::types::ExpressionError;
use crate::functions::registry::BuiltinKernel;
use crate::functions::string::substring_window;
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

/// `substring(s, start[, length])`: the characters of its [`substring_window`].
pub(super) fn substring_into(bytes: &[u8], start: i64, length: Option<i64>, out: &mut Vec<u8>) {
    if bytes.is_ascii() {
        let (skip, take) = substring_window(start, length, || bytes.len());
        let s = skip.min(bytes.len());
        let e = match take {
            Some(n) => s.saturating_add(n).min(bytes.len()),
            None => bytes.len(),
        };
        out.extend_from_slice(&bytes[s..e]);
        return;
    }
    let slice_utf8 = |text: &str, out: &mut Vec<u8>| {
        let (skip, take) = substring_window(start, length, || text.chars().count());
        let mut iter = text.char_indices();
        let Some((start_byte, _)) = iter.nth(skip) else {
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

/// `starts_with(col, prefix)` or `ends_with(col, suffix)` over `Utf8` / `DictUtf8` columns.
pub(super) fn starts_or_ends_with_column(
    column: &TypedColumn,
    needle: &str,
    is_starts: bool,
    len: usize,
    active: &Bitmap,
) -> Option<TypedColumn> {
    let needle_bytes = needle.as_bytes();
    let matches_bytes = |bytes: &[u8]| -> bool {
        if std::str::from_utf8(bytes).is_ok() {
            if is_starts {
                bytes.starts_with(needle_bytes)
            } else {
                bytes.ends_with(needle_bytes)
            }
        } else {
            let owned = String::from_utf8_lossy(bytes);
            if is_starts {
                owned.starts_with(needle)
            } else {
                owned.ends_with(needle)
            }
        }
    };
    match column {
        TypedColumn::DictUtf8 {
            dict_data,
            dict_offsets,
            codes,
            null,
            missing,
        } => {
            let dict_len = dict_offsets.len().saturating_sub(1);
            let mut matched = vec![false; dict_len];
            for (i, slot) in matched.iter_mut().enumerate() {
                let bytes = &dict_data[dict_offsets[i] as usize..dict_offsets[i + 1] as usize];
                *slot = matches_bytes(bytes);
            }
            let mut present = null.and(missing);
            present.and_inplace(active);
            let mut data = Bitmap::all_unset(len);
            for row in set_rows(&present) {
                if matched[codes[row] as usize] {
                    data.set(row);
                }
            }
            Some(TypedColumn::Boolean {
                data,
                null: null.clone(),
                missing: missing.clone(),
            })
        }
        TypedColumn::Utf8 {
            data: bytes_buf,
            offsets,
            null,
            missing,
        } => {
            let mut present = null.and(missing);
            present.and_inplace(active);
            let mut data = Bitmap::all_unset(len);
            for row in set_rows(&present) {
                let bytes = &bytes_buf[offsets[row] as usize..offsets[row + 1] as usize];
                if matches_bytes(bytes) {
                    data.set(row);
                }
            }
            Some(TypedColumn::Boolean {
                data,
                null: null.clone(),
                missing: missing.clone(),
            })
        }
        _ => None,
    }
}

/// `position(col, sub)` / `strpos(col, sub)` over `Utf8` / `DictUtf8` columns (1-based char index, 0 if absent).
pub(super) fn position_column(column: &TypedColumn, needle: &str, len: usize, active: &Bitmap) -> Option<TypedColumn> {
    let finder = (!needle.is_empty()).then(|| memchr::memmem::Finder::new(needle.as_bytes()));
    let find_pos = |bytes: &[u8]| -> i64 {
        let Some(ref finder) = finder else {
            return 1;
        };
        if let Ok(s) = std::str::from_utf8(bytes) {
            match finder.find(bytes) {
                Some(byte_pos) => {
                    if bytes[..byte_pos].is_ascii() {
                        (byte_pos + 1) as i64
                    } else {
                        (s[..byte_pos].chars().count() + 1) as i64
                    }
                }
                None => 0,
            }
        } else {
            let owned = String::from_utf8_lossy(bytes);
            match owned.find(needle) {
                Some(byte_pos) => (owned[..byte_pos].chars().count() + 1) as i64,
                None => 0,
            }
        }
    };
    match column {
        TypedColumn::DictUtf8 {
            dict_data,
            dict_offsets,
            codes,
            null,
            missing,
        } => {
            let dict_len = dict_offsets.len().saturating_sub(1);
            let mut positions = vec![0i64; dict_len];
            for (i, slot) in positions.iter_mut().enumerate() {
                let bytes = &dict_data[dict_offsets[i] as usize..dict_offsets[i + 1] as usize];
                *slot = find_pos(bytes);
            }
            let mut present = null.and(missing);
            present.and_inplace(active);
            let mut out = vec![0i64; len];
            for row in set_rows(&present) {
                out[row] = positions[codes[row] as usize];
            }
            Some(TypedColumn::Int64 {
                data: PaddedVec::from_vec(out),
                null: null.clone(),
                missing: missing.clone(),
            })
        }
        TypedColumn::Utf8 {
            data: bytes_buf,
            offsets,
            null,
            missing,
        } => {
            let mut present = null.and(missing);
            present.and_inplace(active);
            let mut out = vec![0i64; len];
            for row in set_rows(&present) {
                let bytes = &bytes_buf[offsets[row] as usize..offsets[row + 1] as usize];
                out[row] = find_pos(bytes);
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

/// `replace(s, search, replacement)` streaming directly into `out`.
pub(super) fn replace_into(
    bytes: &[u8],
    search: &str,
    finder: Option<&memchr::memmem::Finder<'_>>,
    replacement: &str,
    out: &mut Vec<u8>,
) {
    let Some(finder) = finder else {
        let s = String::from_utf8_lossy(bytes);
        out.extend_from_slice(s.replace(search, replacement).as_bytes());
        return;
    };
    if std::str::from_utf8(bytes).is_ok() {
        let rep_bytes = replacement.as_bytes();
        let search_len = search.len();
        let mut pos = 0usize;
        while let Some(rel) = finder.find(&bytes[pos..]) {
            let hit = pos + rel;
            out.extend_from_slice(&bytes[pos..hit]);
            out.extend_from_slice(rep_bytes);
            pos = hit + search_len;
        }
        out.extend_from_slice(&bytes[pos..]);
    } else {
        let owned = String::from_utf8_lossy(bytes);
        out.extend_from_slice(owned.replace(search, replacement).as_bytes());
    }
}

/// `regexp_like(col, pattern)` compiling `pattern` once per batch (with dictionary-entry
/// deduplication on `DictUtf8` columns).
pub(super) fn regexp_like_column(
    column: &TypedColumn,
    pattern: &str,
    len: usize,
    active: &Bitmap,
    frontier: &mut Frontier,
) -> Option<TypedColumn> {
    let (null, missing) = match column {
        TypedColumn::Utf8 { null, missing, .. } | TypedColumn::DictUtf8 { null, missing, .. } => (null, missing),
        _ => return None,
    };
    let rows = evaluated_rows(column, active, frontier);
    let re = match regex::Regex::new(pattern) {
        Ok(re) => re,
        Err(_) => {
            if let Some(row) = first_set_below(&rows, frontier.limit()) {
                frontier.fail(row, ExpressionError::InvalidArguments);
            }
            return Some(TypedColumn::Boolean {
                data: Bitmap::all_unset(len),
                null: null.clone(),
                missing: missing.clone(),
            });
        }
    };
    let match_bytes = |bytes: &[u8]| -> bool {
        match std::str::from_utf8(bytes) {
            Ok(s) => re.is_match(s),
            Err(_) => re.is_match(&String::from_utf8_lossy(bytes)),
        }
    };
    let mut data = Bitmap::all_unset(len);
    match column {
        TypedColumn::DictUtf8 {
            dict_data,
            dict_offsets,
            codes,
            ..
        } => {
            let dict_len = dict_offsets.len().saturating_sub(1);
            let mut matched: Vec<Option<bool>> = vec![None; dict_len];
            for row in set_rows(&rows) {
                let c = codes[row] as usize;
                let hit = match matched[c] {
                    Some(v) => v,
                    None => {
                        let bytes = &dict_data[dict_offsets[c] as usize..dict_offsets[c + 1] as usize];
                        let v = match_bytes(bytes);
                        matched[c] = Some(v);
                        v
                    }
                };
                if hit {
                    data.set(row);
                }
            }
        }
        TypedColumn::Utf8 {
            data: bytes_buf,
            offsets,
            ..
        } => {
            for row in set_rows(&rows) {
                let bytes = &bytes_buf[offsets[row] as usize..offsets[row + 1] as usize];
                if match_bytes(bytes) {
                    data.set(row);
                }
            }
        }
        _ => unreachable!(),
    }
    Some(TypedColumn::Boolean {
        data,
        null: null.clone(),
        missing: missing.clone(),
    })
}
