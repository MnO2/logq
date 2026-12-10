//! Lossless binary encoding/decoding for [`Value`], [`Bitmap`], [`ColumnBatch`], and
//! order-preserving merged-run drains ([`SpilledSchemaRowDrain`]).

use super::io::SpillBlockReader;
use super::{
    COL_BOOLEAN, COL_DATETIME, COL_DICT_UTF8, COL_FLOAT64, COL_INT64, COL_MIXED, COL_UTF8, TAG_ARRAY, TAG_DATETIME,
    TAG_FALSE, TAG_FLOAT, TAG_HOST, TAG_HTTP_REQUEST, TAG_INT, TAG_MISSING, TAG_NULL, TAG_OBJECT, TAG_STRING, TAG_TRUE,
    corrupt,
};
use crate::common::types::{Host, HttpRequest, Value, parse_http_method, parse_http_version};
use crate::execution::batch::{ColumnBatch, TypedColumn};
use crate::execution::types::{StreamError, StreamResult};
use crate::simd::bitmap::Bitmap;
use crate::simd::padded_vec::PaddedVec;
use crate::simd::selection::SelectionVector;
use linked_hash_map::LinkedHashMap;
use ordered_float::OrderedFloat;
use std::io;

impl SpillBlockReader {
    pub(crate) fn value(&mut self) -> io::Result<Value> {
        Ok(match self.byte()? {
            TAG_MISSING => Value::Missing,
            TAG_NULL => Value::Null,
            TAG_FALSE => Value::Boolean(false),
            TAG_TRUE => Value::Boolean(true),
            TAG_INT => Value::Int(i64::from_le_bytes(self.fixed()?)),
            TAG_FLOAT => Value::Float(OrderedFloat(f64::from_bits(u64::from_le_bytes(self.fixed()?)))),
            TAG_STRING => Value::String(self.string()?.into()),
            TAG_DATETIME => {
                let seconds = i64::from_le_bytes(self.fixed()?);
                let nanos = u32::from_le_bytes(self.fixed()?);
                let offset = i32::from_le_bytes(self.fixed()?);
                let offset = chrono::FixedOffset::east_opt(offset).ok_or_else(|| corrupt("offset"))?;
                let instant = chrono::DateTime::from_timestamp(seconds, nanos).ok_or_else(|| corrupt("timestamp"))?;
                Value::DateTime(instant.with_timezone(&offset))
            }
            TAG_HOST => {
                let hostname = self.string()?;
                let port = u16::from_le_bytes(self.fixed()?);
                Value::Host(Box::new(Host { hostname, port }))
            }
            TAG_HTTP_REQUEST => {
                let method = self.string()?;
                let url_raw = self.string()?;
                let version = self.string()?;
                Value::HttpRequest(Box::new(HttpRequest {
                    http_method: parse_http_method(&method).map_err(|_| corrupt("method"))?,
                    url_raw,
                    http_version: parse_http_version(&version).map_err(|_| corrupt("version"))?,
                }))
            }
            TAG_OBJECT => {
                let count = self.len()?;
                let mut fields = LinkedHashMap::with_capacity(count);
                for _ in 0..count {
                    let name = self.string()?;
                    fields.insert(name, self.value()?);
                }
                Value::Object(Box::new(fields))
            }
            TAG_ARRAY => {
                let count = self.len()?;
                let mut values = Vec::with_capacity(count);
                for _ in 0..count {
                    values.push(self.value()?);
                }
                Value::Array(values)
            }
            _ => return Err(corrupt("tag")),
        })
    }
}

// ---------------------------------------------------------------------------
// Lossless binary Value helpers
// ---------------------------------------------------------------------------

/// Unsigned LEB128.
#[inline]
pub(crate) fn put_len(out: &mut Vec<u8>, mut len: usize) {
    while len >= 0x80 {
        out.push(len as u8 | 0x80);
        len >>= 7;
    }
    out.push(len as u8);
}

#[inline]
pub(crate) fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    put_len(out, bytes.len());
    out.extend_from_slice(bytes);
}

/// A string cell, as `encode_value(&Value::String(..))` writes it.
#[inline]
pub(crate) fn put_string(out: &mut Vec<u8>, text: &str) {
    out.push(TAG_STRING);
    put_bytes(out, text.as_bytes());
}

pub(crate) fn encode_value(value: &Value, out: &mut Vec<u8>) {
    match value {
        Value::Missing => out.push(TAG_MISSING),
        Value::Null => out.push(TAG_NULL),
        Value::Boolean(false) => out.push(TAG_FALSE),
        Value::Boolean(true) => out.push(TAG_TRUE),
        Value::Int(value) => {
            out.push(TAG_INT);
            out.extend_from_slice(&value.to_le_bytes());
        }
        Value::Float(value) => {
            out.push(TAG_FLOAT);
            out.extend_from_slice(&value.to_bits().to_le_bytes());
        }
        Value::String(text) => put_string(out, text),
        Value::DateTime(value) => {
            out.push(TAG_DATETIME);
            out.extend_from_slice(&value.timestamp().to_le_bytes());
            out.extend_from_slice(&value.timestamp_subsec_nanos().to_le_bytes());
            out.extend_from_slice(&value.offset().local_minus_utc().to_le_bytes());
        }
        Value::Host(host) => {
            out.push(TAG_HOST);
            put_bytes(out, host.hostname.as_bytes());
            out.extend_from_slice(&host.port.to_le_bytes());
        }
        Value::HttpRequest(request) => {
            out.push(TAG_HTTP_REQUEST);
            put_bytes(out, request.http_method.as_bytes());
            put_bytes(out, request.url_raw.as_bytes());
            put_bytes(out, request.http_version.as_bytes());
        }
        Value::Object(fields) => {
            out.push(TAG_OBJECT);
            put_len(out, fields.len());
            for (name, value) in fields.iter() {
                put_bytes(out, name.as_bytes());
                encode_value(value, out);
            }
        }
        Value::Array(values) => {
            out.push(TAG_ARRAY);
            put_len(out, values.len());
            for value in values {
                encode_value(value, out);
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Columnar ColumnBatch codec (compacts active rows; preserves TypedColumns lossless)
// ---------------------------------------------------------------------------

fn encode_bitmap(bm: &Bitmap, len: usize, out: &mut Vec<u8>) {
    let words = len.div_ceil(64);
    for w in 0..words {
        let word = bm.words.get(w).copied().unwrap_or(0);
        out.extend_from_slice(&word.to_le_bytes());
    }
}

fn decode_bitmap(reader: &mut SpillBlockReader, len: usize) -> io::Result<Bitmap> {
    let word_count = len.div_ceil(64);
    let mut words = Vec::with_capacity(word_count);
    for _ in 0..word_count {
        words.push(u64::from_le_bytes(reader.fixed()?));
    }
    let remainder = len % 64;
    if remainder > 0 && !words.is_empty() {
        let last = words.len() - 1;
        words[last] &= (1u64 << remainder) - 1;
    }
    Ok(Bitmap { words })
}

fn compact_bitmap(src: &Bitmap, active_rows: &[usize]) -> Bitmap {
    let mut bm = Bitmap::all_unset(active_rows.len());
    for (dst_idx, &src_row) in active_rows.iter().enumerate() {
        if src.is_set(src_row) {
            bm.set(dst_idx);
        }
    }
    bm
}

/// Encode the selected rows of `batch` into `out` in a compact columnar format.
/// If `rows` is `None`, encodes every active row according to `batch.selection`; if `Some(slice)`,
/// encodes only those row indices (used when scattering a batch across hash partitions).
pub(crate) fn encode_batch_rows(batch: &ColumnBatch, rows: Option<&[usize]>, out: &mut Vec<u8>) {
    let owned_active: Vec<usize>;
    let active: &[usize] = match rows {
        Some(slice) => slice,
        None => match &batch.selection {
            SelectionVector::All => {
                // Fast uncompacted path: serialize directly without building an index vector.
                encode_full_batch(batch, out);
                return;
            }
            SelectionVector::Bitmap(bm) => {
                owned_active = (0..batch.len).filter(|&r| bm.is_set(r)).collect();
                &owned_active
            }
        },
    };
    let n = active.len();
    put_len(out, n);
    put_len(out, batch.columns.len());
    if n == 0 {
        return;
    }

    for col in &batch.columns {
        match col {
            TypedColumn::Int64 { data, null, missing } => {
                out.push(COL_INT64);
                encode_bitmap(&compact_bitmap(null, active), n, out);
                encode_bitmap(&compact_bitmap(missing, active), n, out);
                for &r in active {
                    out.extend_from_slice(&data[r].to_le_bytes());
                }
            }
            TypedColumn::Float64 { data, null, missing } => {
                out.push(COL_FLOAT64);
                encode_bitmap(&compact_bitmap(null, active), n, out);
                encode_bitmap(&compact_bitmap(missing, active), n, out);
                for &r in active {
                    out.extend_from_slice(&data[r].to_bits().to_le_bytes());
                }
            }
            TypedColumn::Boolean { data, null, missing } => {
                out.push(COL_BOOLEAN);
                encode_bitmap(&compact_bitmap(null, active), n, out);
                encode_bitmap(&compact_bitmap(missing, active), n, out);
                encode_bitmap(&compact_bitmap(data, active), n, out);
            }
            TypedColumn::Utf8 {
                data,
                offsets,
                null,
                missing,
            } => {
                out.push(COL_UTF8);
                encode_bitmap(&compact_bitmap(null, active), n, out);
                encode_bitmap(&compact_bitmap(missing, active), n, out);
                let mut total_bytes: usize = 0;
                for &r in active {
                    if missing.is_set(r) && null.is_set(r) {
                        total_bytes += (offsets[r + 1] - offsets[r]) as usize;
                    }
                }
                let mut cur: u32 = 0;
                out.extend_from_slice(&cur.to_le_bytes());
                for &r in active {
                    if missing.is_set(r) && null.is_set(r) {
                        cur += offsets[r + 1] - offsets[r];
                    }
                    out.extend_from_slice(&cur.to_le_bytes());
                }
                put_len(out, total_bytes);
                for &r in active {
                    if missing.is_set(r) && null.is_set(r) {
                        out.extend_from_slice(&data[offsets[r] as usize..offsets[r + 1] as usize]);
                    }
                }
            }
            TypedColumn::DictUtf8 {
                dict_data,
                dict_offsets,
                codes,
                null,
                missing,
            } => {
                out.push(COL_DICT_UTF8);
                encode_bitmap(&compact_bitmap(null, active), n, out);
                encode_bitmap(&compact_bitmap(missing, active), n, out);
                put_len(out, dict_offsets.len());
                for &off in dict_offsets.iter() {
                    out.extend_from_slice(&off.to_le_bytes());
                }
                put_bytes(out, dict_data);
                for &r in active {
                    out.extend_from_slice(&codes[r].to_le_bytes());
                }
            }
            TypedColumn::DateTime { data, null, missing } => {
                out.push(COL_DATETIME);
                encode_bitmap(&compact_bitmap(null, active), n, out);
                encode_bitmap(&compact_bitmap(missing, active), n, out);
                for &r in active {
                    out.extend_from_slice(&data[r].to_le_bytes());
                }
            }
            TypedColumn::Mixed { data, null, missing } => {
                out.push(COL_MIXED);
                encode_bitmap(&compact_bitmap(null, active), n, out);
                encode_bitmap(&compact_bitmap(missing, active), n, out);
                for &r in active {
                    if missing.is_set(r) && null.is_set(r) {
                        encode_value(&data[r], out);
                    }
                }
            }
        }
    }
}

fn encode_full_batch(batch: &ColumnBatch, out: &mut Vec<u8>) {
    let n = batch.len;
    put_len(out, n);
    put_len(out, batch.columns.len());
    if n == 0 {
        return;
    }
    for col in &batch.columns {
        match col {
            TypedColumn::Int64 { data, null, missing } => {
                out.push(COL_INT64);
                encode_bitmap(null, n, out);
                encode_bitmap(missing, n, out);
                for &v in &data[..n] {
                    out.extend_from_slice(&v.to_le_bytes());
                }
            }
            TypedColumn::Float64 { data, null, missing } => {
                out.push(COL_FLOAT64);
                encode_bitmap(null, n, out);
                encode_bitmap(missing, n, out);
                for &v in &data[..n] {
                    out.extend_from_slice(&v.to_bits().to_le_bytes());
                }
            }
            TypedColumn::Boolean { data, null, missing } => {
                out.push(COL_BOOLEAN);
                encode_bitmap(null, n, out);
                encode_bitmap(missing, n, out);
                encode_bitmap(data, n, out);
            }
            TypedColumn::Utf8 {
                data,
                offsets,
                null,
                missing,
            } => {
                out.push(COL_UTF8);
                encode_bitmap(null, n, out);
                encode_bitmap(missing, n, out);
                let base = offsets[0];
                for &off in &offsets[..=n] {
                    out.extend_from_slice(&(off - base).to_le_bytes());
                }
                let start = base as usize;
                let end = offsets[n] as usize;
                put_bytes(out, &data[start..end]);
            }
            TypedColumn::DictUtf8 {
                dict_data,
                dict_offsets,
                codes,
                null,
                missing,
            } => {
                out.push(COL_DICT_UTF8);
                encode_bitmap(null, n, out);
                encode_bitmap(missing, n, out);
                put_len(out, dict_offsets.len());
                for &off in dict_offsets.iter() {
                    out.extend_from_slice(&off.to_le_bytes());
                }
                put_bytes(out, dict_data);
                for &c in &codes[..n] {
                    out.extend_from_slice(&c.to_le_bytes());
                }
            }
            TypedColumn::DateTime { data, null, missing } => {
                out.push(COL_DATETIME);
                encode_bitmap(null, n, out);
                encode_bitmap(missing, n, out);
                for &v in &data[..n] {
                    out.extend_from_slice(&v.to_le_bytes());
                }
            }
            TypedColumn::Mixed { data, null, missing } => {
                out.push(COL_MIXED);
                encode_bitmap(null, n, out);
                encode_bitmap(missing, n, out);
                for (r, val) in data.iter().take(n).enumerate() {
                    if missing.is_set(r) && null.is_set(r) {
                        encode_value(val, out);
                    }
                }
            }
        }
    }
}

/// Decode one columnar [`ColumnBatch`] written by [`encode_batch_rows`].
pub(crate) fn decode_batch(reader: &mut SpillBlockReader, names: Vec<String>) -> io::Result<ColumnBatch> {
    let n = reader.varint_usize()?;
    let num_cols = reader.varint_usize()?;
    if num_cols != names.len() {
        return Err(corrupt("batch column count mismatch"));
    }
    // Every encoded column carries at least a 1-byte tag plus two 64-bit-aligned bitmaps
    // (`null` and `missing`, 16 bytes per 64 rows). Validate `n` against that true minimum
    // rather than assuming >= 1 byte/row, so dense bit-packed batches (e.g. 1-col Boolean
    // or all-NULL Mixed, 0.25-0.375 B/row) and 0-column batches are never rejected as corrupt.
    if num_cols > 0 && n > 0 {
        let bitmap_bytes_per_col = (n.div_ceil(64) as u64).saturating_mul(16);
        let min_bytes = (num_cols as u64).saturating_mul(1u64.saturating_add(bitmap_bytes_per_col));
        if min_bytes > reader.max_plausible_len() {
            return Err(corrupt("length"));
        }
    }
    let mut columns = Vec::with_capacity(num_cols);
    if n == 0 {
        for _ in 0..num_cols {
            columns.push(TypedColumn::Mixed {
                data: Vec::new(),
                null: Bitmap::all_unset(0),
                missing: Bitmap::all_unset(0),
            });
        }
        return Ok(ColumnBatch {
            columns,
            names,
            selection: SelectionVector::All,
            len: 0,
        });
    }

    for _ in 0..num_cols {
        let tag = reader.byte()?;
        let null = decode_bitmap(reader, n)?;
        let missing = decode_bitmap(reader, n)?;
        let col = match tag {
            COL_INT64 => {
                let mut data = Vec::with_capacity(n);
                for _ in 0..n {
                    data.push(i64::from_le_bytes(reader.fixed()?));
                }
                TypedColumn::Int64 {
                    data: PaddedVec::from_vec(data),
                    null,
                    missing,
                }
            }
            COL_FLOAT64 => {
                let mut data = Vec::with_capacity(n);
                for _ in 0..n {
                    data.push(f64::from_bits(u64::from_le_bytes(reader.fixed()?)));
                }
                TypedColumn::Float64 {
                    data: PaddedVec::from_vec(data),
                    null,
                    missing,
                }
            }
            COL_BOOLEAN => {
                let data = decode_bitmap(reader, n)?;
                TypedColumn::Boolean { data, null, missing }
            }
            COL_UTF8 => {
                let mut offsets = Vec::with_capacity(n + 1);
                for _ in 0..=n {
                    offsets.push(u32::from_le_bytes(reader.fixed()?));
                }
                let data = reader.bytes()?;
                TypedColumn::Utf8 {
                    data: PaddedVec::from_vec(data),
                    offsets: PaddedVec::from_vec(offsets),
                    null,
                    missing,
                }
            }
            COL_DICT_UTF8 => {
                let offset_count = reader.len()?;
                let mut dict_offsets = Vec::with_capacity(offset_count);
                for _ in 0..offset_count {
                    dict_offsets.push(u32::from_le_bytes(reader.fixed()?));
                }
                let dict_data = reader.bytes()?;
                let mut codes = Vec::with_capacity(n);
                for _ in 0..n {
                    codes.push(u16::from_le_bytes(reader.fixed()?));
                }
                TypedColumn::DictUtf8 {
                    dict_data: PaddedVec::from_vec(dict_data),
                    dict_offsets: PaddedVec::from_vec(dict_offsets),
                    codes: PaddedVec::from_vec(codes),
                    null,
                    missing,
                }
            }
            COL_DATETIME => {
                let mut data = Vec::with_capacity(n);
                for _ in 0..n {
                    data.push(i64::from_le_bytes(reader.fixed()?));
                }
                TypedColumn::DateTime {
                    data: PaddedVec::from_vec(data),
                    null,
                    missing,
                }
            }
            COL_MIXED => {
                let mut data = Vec::with_capacity(n);
                for r in 0..n {
                    if !missing.is_set(r) {
                        data.push(Value::Missing);
                    } else if !null.is_set(r) {
                        data.push(Value::Null);
                    } else {
                        data.push(reader.value()?);
                    }
                }
                TypedColumn::Mixed { data, null, missing }
            }
            _ => return Err(corrupt("column tag")),
        };
        columns.push(col);
    }

    Ok(ColumnBatch {
        columns,
        names,
        selection: SelectionVector::All,
        len: n,
    })
}

const SPILL_SCHEMA_DRAIN_ROWS: usize = 4096;

/// Shared merged-run drain for spilled row streams tagged with `(seq, schema_id, values)`.
///
/// Groups consecutive rows that share the same `schema_id` and column count into dense
/// `TypedColumn::Mixed` batches bounded by `max_batch_bytes`, and surfaces any deferred
/// child `pending_error` only after all valid prefix rows have drained.
pub(crate) struct SpilledSchemaRowDrain {
    merge: Option<crate::execution::sort_spill::RunMerge<(u64, u32, Vec<Value>)>>,
    schemas: Vec<Vec<String>>,
    peeked: Option<(u64, u32, Vec<Value>)>,
    max_batch_bytes: usize,
    pending_error: Option<StreamError>,
    done: bool,
}

impl SpilledSchemaRowDrain {
    pub(crate) fn empty() -> Self {
        Self {
            merge: None,
            schemas: Vec::new(),
            peeked: None,
            max_batch_bytes: 0,
            pending_error: None,
            done: true,
        }
    }

    pub(crate) fn new(
        merge: Option<crate::execution::sort_spill::RunMerge<(u64, u32, Vec<Value>)>>,
        schemas: Vec<Vec<String>>,
        max_batch_bytes: usize,
        pending_error: Option<StreamError>,
    ) -> Self {
        let done = merge.is_none() && pending_error.is_none();
        Self {
            merge,
            schemas,
            peeked: None,
            max_batch_bytes,
            pending_error,
            done,
        }
    }

    pub(crate) fn next_batch(&mut self, default_names: &[String]) -> StreamResult<Option<ColumnBatch>> {
        if self.done {
            return Ok(None);
        }
        let Some(merge) = self.merge.as_mut() else {
            self.done = true;
            if let Some(err) = self.pending_error.take() {
                return Err(err);
            }
            return Ok(None);
        };
        let first = match self.peeked.take() {
            Some(row) => row,
            None => match merge.next()? {
                Some(row) => row,
                None => {
                    self.done = true;
                    self.merge = None;
                    if let Some(err) = self.pending_error.take() {
                        return Err(err);
                    }
                    return Ok(None);
                }
            },
        };
        let target_sid = first.1;
        let num_cols = first.2.len();
        let mut batch_bytes: usize = first
            .2
            .iter()
            .map(|v| std::mem::size_of::<Value>() + crate::execution::memory::estimate_value(v))
            .sum();
        let mut builders: Vec<crate::execution::batch_groupby::TypedColumnBuilder> = (0..num_cols)
            .map(|_| crate::execution::batch_groupby::TypedColumnBuilder::with_capacity(64))
            .collect();
        for (builder, val) in builders.iter_mut().zip(first.2) {
            builder.push_value(val);
        }
        let mut row_count = 1usize;
        while row_count < SPILL_SCHEMA_DRAIN_ROWS && batch_bytes < self.max_batch_bytes {
            match merge.next()? {
                Some(row) if row.1 == target_sid && row.2.len() == num_cols => {
                    for val in &row.2 {
                        batch_bytes = batch_bytes.saturating_add(
                            std::mem::size_of::<Value>() + crate::execution::memory::estimate_value(val),
                        );
                    }
                    for (builder, val) in builders.iter_mut().zip(row.2) {
                        builder.push_value(val);
                    }
                    row_count += 1;
                }
                Some(other) => {
                    self.peeked = Some(other);
                    break;
                }
                None => {
                    self.merge = None;
                    if self.pending_error.is_none() {
                        self.done = true;
                    }
                    break;
                }
            }
        }
        let names = self
            .schemas
            .get(target_sid as usize)
            .cloned()
            .unwrap_or_else(|| default_names.to_vec());
        let columns = builders.into_iter().map(|b| b.finish()).collect();
        Ok(Some(ColumnBatch {
            columns,
            names,
            selection: SelectionVector::All,
            len: row_count,
        }))
    }
}
