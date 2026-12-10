//! `CASE` branch merging kernel over disjoint typed pieces.

use super::{Operand, set_rows, validity};
use crate::common::types::Value;
use crate::execution::batch::TypedColumn;
use crate::simd::bitmap::Bitmap;
use crate::simd::padded_vec::PaddedVec;
use std::borrow::Cow;

/// The type of the cells of a `CASE` branch's value.
#[derive(Clone, Copy, PartialEq, Eq)]
enum CellKind {
    Int,
    Float,
    Boolean,
    String,
    DateTime,
}

#[inline]
fn utc_micros_exact(dt: &chrono::DateTime<chrono::FixedOffset>) -> Option<i64> {
    let nanos = dt.timestamp_subsec_nanos();
    if dt.offset().local_minus_utc() == 0 && nanos < 1_000_000_000 && nanos % 1_000 == 0 {
        dt.timestamp()
            .checked_mul(1_000_000)
            .and_then(|m| m.checked_add(i64::from(nanos / 1_000)))
    } else {
        None
    }
}

/// The column of a `CASE`: on the rows of each piece, that piece's operand. The pieces' row
/// sets are disjoint. The result is typed when every branch that holds values holds values
/// of one type; NULL and MISSING constants fit any type. Branches of different types, or of
/// values without a typed column, are `None`: the row evaluator builds that dynamic column.
pub(super) fn merge_branches<'a>(mut pieces: Vec<(Bitmap, Operand<'a>)>, len: usize) -> Option<Operand<'a>> {
    match pieces.len() {
        // No row is evaluated: any column will do.
        0 => return Some(Operand::Scalar(Value::Null)),
        // Every evaluated row took the same branch.
        1 => return pieces.pop().map(|(_, operand)| operand),
        _ => {}
    }
    let mut kind = None;
    for (_, operand) in &pieces {
        let piece = match operand {
            Operand::Scalar(Value::Null | Value::Missing) => continue,
            Operand::Scalar(Value::Int(_)) => CellKind::Int,
            Operand::Scalar(Value::Float(_)) => CellKind::Float,
            Operand::Scalar(Value::Boolean(_)) => CellKind::Boolean,
            Operand::Scalar(Value::String(_)) => CellKind::String,
            Operand::Scalar(Value::DateTime(dt)) if utc_micros_exact(dt).is_some() => CellKind::DateTime,
            Operand::Scalar(_) => return None,
            Operand::Column(column) => match column.as_ref() {
                TypedColumn::Int64 { .. } => CellKind::Int,
                TypedColumn::Float64 { .. } => CellKind::Float,
                TypedColumn::Boolean { .. } => CellKind::Boolean,
                TypedColumn::Utf8 { .. } | TypedColumn::DictUtf8 { .. } => CellKind::String,
                TypedColumn::DateTime { .. } => CellKind::DateTime,
                TypedColumn::Mixed { .. } => return None,
            },
        };
        if kind.is_some_and(|kind| kind != piece) {
            return None;
        }
        kind = Some(piece);
    }
    let kind = kind?;

    // A row is NULL or MISSING as its piece's cell is; rows of no piece are not evaluated.
    let mut null = Bitmap::all_unset(len);
    let mut missing = Bitmap::all_unset(len);
    let or_masked = |into: &mut Bitmap, bits: Option<&Bitmap>, rows: &Bitmap| {
        for (index, word) in into.words.iter_mut().enumerate() {
            *word |= bits.map_or(u64::MAX, |bits| bits.words[index]) & rows.words[index];
        }
    };
    for (rows, operand) in &pieces {
        match operand {
            Operand::Scalar(Value::Missing) => {}
            Operand::Scalar(Value::Null) => or_masked(&mut missing, None, rows),
            Operand::Scalar(_) => {
                or_masked(&mut null, None, rows);
                or_masked(&mut missing, None, rows);
            }
            Operand::Column(column) => {
                let (piece_null, piece_missing) = validity(column);
                or_masked(&mut null, Some(piece_null), rows);
                or_masked(&mut missing, Some(piece_missing), rows);
            }
        }
    }

    let column = match kind {
        CellKind::Int => {
            let mut data = vec![0i64; len];
            for (rows, operand) in &pieces {
                match operand {
                    Operand::Scalar(Value::Int(value)) => set_rows(rows).for_each(|row| data[row] = *value),
                    Operand::Column(column) => {
                        if let TypedColumn::Int64 { data: piece, .. } = column.as_ref() {
                            set_rows(rows).for_each(|row| data[row] = piece[row]);
                        }
                    }
                    _ => {}
                }
            }
            TypedColumn::Int64 {
                data: PaddedVec::from_vec(data),
                null,
                missing,
            }
        }
        CellKind::Float => {
            let mut data = vec![0f64; len];
            for (rows, operand) in &pieces {
                match operand {
                    Operand::Scalar(Value::Float(value)) => {
                        set_rows(rows).for_each(|row| data[row] = value.into_inner())
                    }
                    Operand::Column(column) => {
                        if let TypedColumn::Float64 { data: piece, .. } = column.as_ref() {
                            set_rows(rows).for_each(|row| data[row] = piece[row]);
                        }
                    }
                    _ => {}
                }
            }
            TypedColumn::Float64 {
                data: PaddedVec::from_vec(data),
                null,
                missing,
            }
        }
        CellKind::Boolean => {
            let mut data = Bitmap::all_unset(len);
            for (rows, operand) in &pieces {
                match operand {
                    Operand::Scalar(Value::Boolean(true)) => or_masked(&mut data, None, rows),
                    Operand::Column(column) => {
                        if let TypedColumn::Boolean { data: piece, .. } = column.as_ref() {
                            or_masked(&mut data, Some(piece), rows);
                        }
                    }
                    _ => {}
                }
            }
            TypedColumn::Boolean { data, null, missing }
        }
        CellKind::DateTime => {
            let mut data = vec![0i64; len];
            for (rows, operand) in &pieces {
                match operand {
                    Operand::Scalar(Value::DateTime(dt)) => {
                        let micros = utc_micros_exact(dt).expect("verified UTC microseconds");
                        set_rows(rows).for_each(|row| data[row] = micros);
                    }
                    Operand::Column(column) => {
                        if let TypedColumn::DateTime { data: piece, .. } = column.as_ref() {
                            set_rows(rows).for_each(|row| data[row] = piece[row]);
                        }
                    }
                    _ => {}
                }
            }
            TypedColumn::DateTime {
                data: PaddedVec::from_vec(data),
                null,
                missing,
            }
        }
        CellKind::String if pieces.iter().all(|(_, operand)| matches!(operand, Operand::Scalar(_))) => {
            // Constants only: a dictionary of the branches' strings, a code per row.
            let mut dict_data = Vec::new();
            let mut dict_offsets = vec![0u32];
            let mut codes = vec![0u16; len];
            for (rows, operand) in &pieces {
                if let Operand::Scalar(Value::String(text)) = operand {
                    let code = u16::try_from(dict_offsets.len() - 1).ok()?;
                    dict_data.extend_from_slice(text.as_bytes());
                    dict_offsets.push(u32::try_from(dict_data.len()).ok()?);
                    set_rows(rows).for_each(|row| codes[row] = code);
                }
            }
            TypedColumn::DictUtf8 {
                dict_data: PaddedVec::from_vec(dict_data),
                dict_offsets: PaddedVec::from_vec(dict_offsets),
                codes: PaddedVec::from_vec(codes),
                null,
                missing,
            }
        }
        CellKind::String => {
            // Strings of several columns: copied in row order into one arena.
            const NO_PIECE: u8 = u8::MAX;
            if pieces.len() >= usize::from(NO_PIECE) {
                return None;
            }
            let mut piece_of = vec![NO_PIECE; len];
            for (index, (rows, _)) in pieces.iter().enumerate() {
                set_rows(rows).for_each(|row| piece_of[row] = index as u8);
            }
            let mut data = Vec::new();
            let mut offsets = Vec::with_capacity(len + 1);
            offsets.push(0u32);
            for (row, &piece) in piece_of.iter().enumerate() {
                if piece != NO_PIECE && null.is_set(row) && missing.is_set(row) {
                    match &pieces[usize::from(piece)].1 {
                        Operand::Scalar(Value::String(text)) => data.extend_from_slice(text.as_bytes()),
                        Operand::Scalar(_) => {}
                        Operand::Column(column) => match column.as_ref() {
                            TypedColumn::Utf8 {
                                data: piece, offsets, ..
                            } => data.extend_from_slice(&piece[offsets[row] as usize..offsets[row + 1] as usize]),
                            TypedColumn::DictUtf8 {
                                dict_data,
                                dict_offsets,
                                codes,
                                ..
                            } => {
                                let code = codes[row] as usize;
                                data.extend_from_slice(
                                    &dict_data[dict_offsets[code] as usize..dict_offsets[code + 1] as usize],
                                );
                            }
                            _ => {}
                        },
                    }
                }
                offsets.push(u32::try_from(data.len()).ok()?);
            }
            TypedColumn::Utf8 {
                data: PaddedVec::from_vec(data),
                offsets: PaddedVec::from_vec(offsets),
                null,
                missing,
            }
        }
    };
    Some(Operand::Column(Cow::Owned(column)))
}
