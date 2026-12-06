//! Direct typed output column builder for `GROUP BY`, `DISTINCT`, and `COUNT(DISTINCT)` finalization.
//!
//! Emits compact `TypedColumn::{Int64, Float64, Boolean, Utf8, DateTime}` columns directly from
//! encoded group keys and accumulator states without constructing intermediate `Vec<Value>` or
//! heap-allocated `CompactString`s, upgrading transparently to `TypedColumn::Mixed` only when a
//! column contains heterogeneous or composite values.

use crate::common::types::Value;
use crate::execution::batch::TypedColumn;
use crate::execution::types::{AccumulatorState, AggregateError, StreamResult, SumState};
use crate::simd::bitmap::Bitmap;
use crate::simd::padded_vec::PaddedVec;
use ordered_float::OrderedFloat;

enum ColumnBuf {
    Empty,
    Int64(Vec<i64>),
    Float64(Vec<f64>),
    Boolean(Bitmap),
    Utf8 { data: Vec<u8>, offsets: Vec<u32> },
    DateTime(Vec<i64>),
    Mixed(Vec<Value>),
}

/// Typed column builder that tracks NULL and MISSING bitmaps separately and promotes to `Mixed`
/// on demand while preserving exact values, bit patterns, and NULL vs MISSING distinctions.
pub(super) struct TypedColumnBuilder {
    buf: ColumnBuf,
    null: Bitmap,
    missing: Bitmap,
    len: usize,
    capacity: usize,
}

impl TypedColumnBuilder {
    pub(super) fn with_capacity(capacity: usize) -> Self {
        let words = capacity.div_ceil(64);
        Self {
            buf: ColumnBuf::Empty,
            null: Bitmap {
                words: vec![u64::MAX; words],
            },
            missing: Bitmap {
                words: vec![u64::MAX; words],
            },
            len: 0,
            capacity,
        }
    }

    #[inline]
    fn ensure_bit_capacity(&mut self, row: usize) {
        let needed_words = (row + 1).div_ceil(64);
        if self.null.words.len() < needed_words {
            self.null.words.resize(needed_words, u64::MAX);
            self.missing.words.resize(needed_words, u64::MAX);
        }
        if let ColumnBuf::Boolean(ref mut data) = self.buf {
            if data.words.len() < needed_words {
                data.words.resize(needed_words, 0);
            }
        }
        if self.capacity < row + 1 {
            self.capacity = row + 1;
        }
    }

    #[inline]
    pub(super) fn push_null(&mut self) {
        let row = self.len;
        self.ensure_bit_capacity(row);
        self.null.unset(row);
        self.missing.set(row);
        match &mut self.buf {
            ColumnBuf::Empty | ColumnBuf::Boolean(_) => {}
            ColumnBuf::Int64(v) => v.push(0),
            ColumnBuf::Float64(v) => v.push(0.0),
            ColumnBuf::DateTime(v) => v.push(0),
            ColumnBuf::Utf8 { data, offsets } => offsets.push(data.len() as u32),
            ColumnBuf::Mixed(v) => v.push(Value::Null),
        }
        self.len = row + 1;
    }

    #[inline]
    pub(super) fn push_missing(&mut self) {
        let row = self.len;
        self.ensure_bit_capacity(row);
        self.null.set(row);
        self.missing.unset(row);
        match &mut self.buf {
            ColumnBuf::Empty | ColumnBuf::Boolean(_) => {}
            ColumnBuf::Int64(v) => v.push(0),
            ColumnBuf::Float64(v) => v.push(0.0),
            ColumnBuf::DateTime(v) => v.push(0),
            ColumnBuf::Utf8 { data, offsets } => offsets.push(data.len() as u32),
            ColumnBuf::Mixed(v) => v.push(Value::Missing),
        }
        self.len = row + 1;
    }

    #[inline]
    pub(super) fn push_int(&mut self, value: i64) {
        let row = self.len;
        self.ensure_bit_capacity(row);
        if matches!(self.buf, ColumnBuf::Empty) {
            let mut v = Vec::with_capacity(self.capacity);
            v.resize(row, 0);
            self.buf = ColumnBuf::Int64(v);
        }
        match &mut self.buf {
            ColumnBuf::Int64(v) => {
                v.push(value);
                self.len = row + 1;
            }
            _ => {
                self.promote_to_mixed();
                self.push_mixed_present(Value::Int(value));
            }
        }
    }

    #[inline]
    pub(super) fn push_float(&mut self, value: f64) {
        let row = self.len;
        self.ensure_bit_capacity(row);
        if matches!(self.buf, ColumnBuf::Empty) {
            let mut v = Vec::with_capacity(self.capacity);
            v.resize(row, 0.0);
            self.buf = ColumnBuf::Float64(v);
        }
        match &mut self.buf {
            ColumnBuf::Float64(v) => {
                v.push(value);
                self.len = row + 1;
            }
            _ => {
                self.promote_to_mixed();
                self.push_mixed_present(Value::Float(OrderedFloat(value)));
            }
        }
    }

    #[inline]
    pub(super) fn push_bool(&mut self, value: bool) {
        let row = self.len;
        self.ensure_bit_capacity(row);
        if matches!(self.buf, ColumnBuf::Empty) {
            self.buf = ColumnBuf::Boolean(Bitmap::all_unset(self.capacity.max(row + 1)));
        }
        match &mut self.buf {
            ColumnBuf::Boolean(bits) => {
                if value {
                    bits.set(row);
                }
                self.len = row + 1;
            }
            _ => {
                self.promote_to_mixed();
                self.push_mixed_present(Value::Boolean(value));
            }
        }
    }

    #[inline]
    pub(super) fn push_utf8(&mut self, bytes: &[u8]) {
        let row = self.len;
        self.ensure_bit_capacity(row);
        if matches!(self.buf, ColumnBuf::Empty) {
            if u32::try_from(bytes.len()).is_ok() {
                let mut offsets = Vec::with_capacity(self.capacity + 1);
                offsets.resize(row + 1, 0);
                let data = Vec::with_capacity(self.capacity.saturating_mul(bytes.len().clamp(8, 64)));
                self.buf = ColumnBuf::Utf8 { data, offsets };
            } else {
                self.promote_to_mixed();
            }
        }
        if let ColumnBuf::Utf8 { data, offsets } = &mut self.buf {
            if let Some(end) = data.len().checked_add(bytes.len()).and_then(|n| u32::try_from(n).ok()) {
                data.extend_from_slice(bytes);
                offsets.push(end);
                self.len = row + 1;
                return;
            }
        }
        self.promote_to_mixed();
        let text = std::str::from_utf8(bytes).expect("Utf8 builder requires valid UTF-8");
        self.push_mixed_present(Value::String(text.into()));
    }

    #[inline]
    fn push_datetime_micros(&mut self, micros: i64) {
        let row = self.len;
        self.ensure_bit_capacity(row);
        if matches!(self.buf, ColumnBuf::Empty) {
            let mut v = Vec::with_capacity(self.capacity);
            v.resize(row, 0);
            self.buf = ColumnBuf::DateTime(v);
        }
        match &mut self.buf {
            ColumnBuf::DateTime(v) => {
                v.push(micros);
                self.len = row + 1;
            }
            _ => {
                self.promote_to_mixed();
                let secs = micros.div_euclid(1_000_000);
                let nanos = (micros.rem_euclid(1_000_000) * 1000) as u32;
                let dt = chrono::DateTime::from_timestamp(secs, nanos)
                    .expect("valid timestamp")
                    .fixed_offset();
                self.push_mixed_present(Value::DateTime(dt));
            }
        }
    }

    #[inline]
    fn push_mixed_present(&mut self, value: Value) {
        let row = self.len;
        self.ensure_bit_capacity(row);
        let ColumnBuf::Mixed(ref mut values) = self.buf else {
            unreachable!("caller promoted to Mixed")
        };
        values.push(value);
        self.len = row + 1;
    }

    pub(super) fn push_value(&mut self, value: Value) {
        match value {
            Value::Null => self.push_null(),
            Value::Missing => self.push_missing(),
            Value::Int(v) => self.push_int(v),
            Value::Float(v) => self.push_float(v.into_inner()),
            Value::Boolean(v) => self.push_bool(v),
            Value::String(v) => self.push_utf8(v.as_bytes()),
            Value::DateTime(dt) => {
                let nanos = dt.timestamp_subsec_nanos();
                if dt.offset().local_minus_utc() == 0 && nanos < 1_000_000_000 && nanos % 1000 == 0 {
                    if let Some(micros) = dt
                        .timestamp()
                        .checked_mul(1_000_000)
                        .and_then(|m| m.checked_add(i64::from(nanos / 1000)))
                    {
                        self.push_datetime_micros(micros);
                        return;
                    }
                }
                self.promote_to_mixed();
                self.push_mixed_present(Value::DateTime(dt));
            }
            other => {
                self.promote_to_mixed();
                self.push_mixed_present(other);
            }
        }
    }

    /// Decode one exact-encoded `group_key` cell straight into this typed builder without
    /// constructing an intermediate `Value` or heap-allocated `CompactString`.
    #[inline]
    pub(super) fn push_encoded_key_value(&mut self, bytes: &mut &[u8]) -> Option<()> {
        let (&tag, rest) = bytes.split_first()?;
        *bytes = rest;
        match tag {
            0 => {
                let raw = take::<8>(bytes)?;
                self.push_int(i64::from_le_bytes(raw));
            }
            1 => {
                let raw = take::<8>(bytes)?;
                self.push_float(f64::from_bits(u64::from_le_bytes(raw)));
            }
            2 => {
                let raw = take::<1>(bytes)?;
                self.push_bool(raw[0] != 0);
            }
            3 => {
                let len = usize::try_from(u64::from_le_bytes(take::<8>(bytes)?)).ok()?;
                let (text, rest) = bytes.split_at_checked(len)?;
                *bytes = rest;
                let _ = std::str::from_utf8(text).ok()?;
                self.push_utf8(text);
            }
            4 => self.push_null(),
            5 => {
                let seconds = i64::from_le_bytes(take::<8>(bytes)?);
                let nanos = u32::from_le_bytes(take::<4>(bytes)?);
                let dt = chrono::DateTime::from_timestamp(seconds, nanos)?;
                if nanos < 1_000_000_000 && nanos % 1000 == 0 {
                    if let Some(micros) = seconds
                        .checked_mul(1_000_000)
                        .and_then(|m| m.checked_add(i64::from(nanos / 1000)))
                    {
                        self.push_datetime_micros(micros);
                        return Some(());
                    }
                }
                self.promote_to_mixed();
                self.push_mixed_present(Value::DateTime(dt.fixed_offset()));
            }
            8 => self.push_missing(),
            _ => return None,
        }
        Some(())
    }

    /// Finalize a mutable `AccumulatorState` directly into this typed builder.
    #[inline]
    pub(super) fn push_accumulator(&mut self, acc: &mut AccumulatorState) -> StreamResult<()> {
        match acc {
            AccumulatorState::Count(c) | AccumulatorState::CountStar(c) => {
                let v = i64::try_from(*c).map_err(|_| AggregateError::CardinalityOverflow)?;
                self.push_int(v);
            }
            AccumulatorState::CountDistinct(set) => {
                let v = i64::try_from(set.len_u64()).map_err(|_| AggregateError::CardinalityOverflow)?;
                self.push_int(v);
            }
            AccumulatorState::Sum(SumState::Empty) => self.push_null(),
            AccumulatorState::Sum(SumState::IntOnly(lo, hi)) => {
                let v = i64::try_from(SumState::int_total(*lo, *hi)).map_err(|_| AggregateError::NumericOverflow)?;
                self.push_int(v);
            }
            AccumulatorState::Sum(SumState::Float(total)) => self.push_float(total.into_inner()),
            AccumulatorState::Avg { sum, count } => {
                if *count == 0 {
                    self.push_null();
                } else {
                    let checked = i64::try_from(*count).map_err(|_| AggregateError::CardinalityOverflow)?;
                    self.push_float(sum.into_inner() / checked as f64);
                }
            }
            AccumulatorState::ApproxCountDistinct(hll) => {
                let v = i64::try_from(hll.count()).map_err(|_| AggregateError::CardinalityOverflow)?;
                self.push_int(v);
            }
            other => self.push_value(other.finalize()?),
        }
        Ok(())
    }

    /// Finalize an immutable `AccumulatorState` directly into this typed builder.
    #[inline]
    pub(super) fn push_accumulator_immutable(&mut self, acc: &AccumulatorState) -> StreamResult<()> {
        match acc {
            AccumulatorState::Count(c) | AccumulatorState::CountStar(c) => {
                let v = i64::try_from(*c).map_err(|_| AggregateError::CardinalityOverflow)?;
                self.push_int(v);
            }
            AccumulatorState::CountDistinct(set) => {
                let v = i64::try_from(set.len_u64()).map_err(|_| AggregateError::CardinalityOverflow)?;
                self.push_int(v);
            }
            AccumulatorState::Sum(SumState::Empty) => self.push_null(),
            AccumulatorState::Sum(SumState::IntOnly(lo, hi)) => {
                let v = i64::try_from(SumState::int_total(*lo, *hi)).map_err(|_| AggregateError::NumericOverflow)?;
                self.push_int(v);
            }
            AccumulatorState::Sum(SumState::Float(total)) => self.push_float(total.into_inner()),
            AccumulatorState::Avg { sum, count } => {
                if *count == 0 {
                    self.push_null();
                } else {
                    let checked = i64::try_from(*count).map_err(|_| AggregateError::CardinalityOverflow)?;
                    self.push_float(sum.into_inner() / checked as f64);
                }
            }
            AccumulatorState::ApproxCountDistinct(hll) => {
                let v = i64::try_from(hll.count()).map_err(|_| AggregateError::CardinalityOverflow)?;
                self.push_int(v);
            }
            other => {
                let value = if other.supports_borrowed_compare() {
                    other.finalize_immutable()?
                } else {
                    other.clone().finalize()?
                };
                self.push_value(value);
            }
        }
        Ok(())
    }

    fn promote_to_mixed(&mut self) {
        if matches!(self.buf, ColumnBuf::Mixed(_)) {
            return;
        }
        let old = std::mem::replace(&mut self.buf, ColumnBuf::Empty);
        let mut values = Vec::with_capacity(self.capacity.max(self.len));
        for row in 0..self.len {
            values.push(if !self.missing.is_set(row) {
                Value::Missing
            } else if !self.null.is_set(row) {
                Value::Null
            } else {
                match &old {
                    ColumnBuf::Int64(data) => Value::Int(data[row]),
                    ColumnBuf::Float64(data) => Value::Float(OrderedFloat(data[row])),
                    ColumnBuf::Boolean(bits) => Value::Boolean(bits.is_set(row)),
                    ColumnBuf::Utf8 { data, offsets } => Value::String(
                        std::str::from_utf8(&data[offsets[row] as usize..offsets[row + 1] as usize])
                            .expect("Utf8 builder holds valid UTF-8")
                            .into(),
                    ),
                    ColumnBuf::DateTime(data) => {
                        let micros = data[row];
                        let secs = micros.div_euclid(1_000_000);
                        let nanos = (micros.rem_euclid(1_000_000) * 1000) as u32;
                        Value::DateTime(
                            chrono::DateTime::from_timestamp(secs, nanos)
                                .expect("valid timestamp")
                                .fixed_offset(),
                        )
                    }
                    ColumnBuf::Empty => unreachable!("empty builder has no present values"),
                    ColumnBuf::Mixed(_) => unreachable!(),
                }
            });
        }
        self.buf = ColumnBuf::Mixed(values);
    }

    pub(super) fn finish(self) -> TypedColumn {
        let len = self.len;
        let null = finish_bitmap(self.null, len);
        let missing = finish_bitmap(self.missing, len);
        match self.buf {
            ColumnBuf::Empty => TypedColumn::Mixed {
                data: (0..len)
                    .map(|row| {
                        if missing.is_set(row) {
                            Value::Null
                        } else {
                            Value::Missing
                        }
                    })
                    .collect(),
                null,
                missing,
            },
            ColumnBuf::Int64(data) => TypedColumn::Int64 {
                data: PaddedVec::from_vec(data),
                null,
                missing,
            },
            ColumnBuf::Float64(data) => TypedColumn::Float64 {
                data: PaddedVec::from_vec(data),
                null,
                missing,
            },
            ColumnBuf::Boolean(bits) => TypedColumn::Boolean {
                data: finish_bitmap(bits, len),
                null,
                missing,
            },
            ColumnBuf::Utf8 { data, offsets } => TypedColumn::Utf8 {
                data: PaddedVec::from_vec(data),
                offsets: PaddedVec::from_vec(offsets),
                null,
                missing,
            },
            ColumnBuf::DateTime(data) => TypedColumn::DateTime {
                data: PaddedVec::from_vec(data),
                null,
                missing,
            },
            ColumnBuf::Mixed(data) => TypedColumn::Mixed { data, null, missing },
        }
    }
}

fn finish_bitmap(mut bitmap: Bitmap, len: usize) -> Bitmap {
    let words = len.div_ceil(64);
    bitmap.words.truncate(words);
    let remainder = len % 64;
    if remainder > 0 && words > 0 {
        bitmap.words[words - 1] &= (1u64 << remainder) - 1;
    }
    bitmap
}

#[inline]
fn take<const N: usize>(bytes: &mut &[u8]) -> Option<[u8; N]> {
    let (head, rest) = bytes.split_first_chunk::<N>()?;
    *bytes = rest;
    Some(*head)
}
