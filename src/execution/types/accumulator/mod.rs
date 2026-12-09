//! `AccumulatorState`: the mergeable per-group state of COUNT/SUM/AVG/MIN/MAX/… shared by
//! the batch GROUP BY and its partial merges; SUM and AVG accumulate exactly or in f64
//! (`lean/Logq/Aggregate.lean`).

use super::*;
use crate::common;
use crate::common::types::Value;
use ordered_float::OrderedFloat;
use tdigest::TDigest;

mod distinct;
mod distinct_num;
mod exact_sum;
mod extremum;
mod hll;

pub(crate) use distinct::*;
pub(crate) use distinct_num::*;
pub(crate) use exact_sum::*;
pub(crate) use extremum::*;
pub(crate) use hll::*;
/// How a given aggregate extracts its input value from each row.
#[derive(Debug, Clone)]
pub(crate) enum ExtractionStrategy {
    /// Evaluate an expression against the row's variables (most aggregates).
    Expression(Expression),
    /// Look up a column by name in the row's variables (PercentileDisc, ApproxPercentile).
    ColumnLookup(String),
    /// Capture the entire record as a Value::Object (GroupAs).
    RecordCapture,
    /// No value needed; just count rows (count(*)).
    None,
}

/// What kind of accumulator to create (no data, just the type tag).
#[derive(Debug, Clone)]
pub(crate) enum AccumulatorKind {
    Count,
    CountStar,
    Sum,
    Avg,
    Min,
    Max,
    First,
    Last,
    CountDistinct,
    SumDistinct,
    AvgDistinct,
    GroupAs,
    ApproxCountDistinct,
    PercentileDisc {
        percentile: OrderedFloat<f64>,
        ordering: Ordering,
    },
    ApproxPercentile {
        percentile: OrderedFloat<f64>,
        ordering: Ordering,
    },
}

/// Derives `Debug` and `Clone` only.
/// Does NOT derive `PartialEq` or `Eq` because:
///   - `TDigest` does not soundly implement `Eq` (NaN in f64 centroids)
#[derive(Debug, Clone)]
pub(crate) enum AccumulatorState {
    Count(u64),
    CountStar(u64),
    Sum(SumState),
    Avg {
        sum: SumState,
        count: u64,
    },
    Min(ExtremumState),
    Max(ExtremumState),
    First(Option<Value>),
    Last(Option<Value>),
    /// Boxed to keep `AccumulatorState` compact (<= 40 bytes).
    CountDistinct(Box<DistinctKeySet>),
    SumDistinct(Box<DistinctNumState>),
    AvgDistinct(Box<DistinctNumState>),
    /// Boxed with incremental payload byte tracking so memory accounting is O(1) per row.
    GroupAs(Box<GroupAsState>),
    ApproxCountDistinct(HllState),
    /// Boxed to keep `AccumulatorState` compact (40 bytes) with O(1) incremental byte tracking.
    PercentileDisc(Box<PercentileDiscState>),
    /// Boxed: kept inline, the t-digest would more than double the size of every
    /// accumulator, and GROUP BY keeps one accumulator per group and aggregate.
    ApproxPercentile(Box<ApproxPercentileState>),
}

#[derive(Debug, Clone)]
pub(crate) struct GroupAsState {
    pub(crate) values: Vec<Value>,
    pub(crate) values_payload_bytes: usize,
}

impl GroupAsState {
    pub(crate) fn new() -> Self {
        Self {
            values: Vec::new(),
            values_payload_bytes: 0,
        }
    }

    #[inline]
    pub(crate) fn push(&mut self, val: Value) {
        self.values_payload_bytes = self
            .values_payload_bytes
            .saturating_add(crate::execution::memory::estimate_value(&val));
        self.values.push(val);
    }

    pub(crate) fn extend_from(&mut self, other: Self) {
        self.values_payload_bytes = self.values_payload_bytes.saturating_add(other.values_payload_bytes);
        self.values.extend(other.values);
    }

    #[cfg(test)]
    pub(crate) fn extend_cloned(&mut self, other: &Self) {
        self.values_payload_bytes = self.values_payload_bytes.saturating_add(other.values_payload_bytes);
        self.values.extend(other.values.iter().cloned());
    }

    #[inline]
    pub(crate) fn estimated_payload_bytes(&self) -> usize {
        std::mem::size_of::<Self>() + self.values.capacity() * std::mem::size_of::<Value>() + self.values_payload_bytes
    }
}

#[derive(Debug, Clone)]
pub(crate) struct PercentileDiscState {
    pub(crate) values: Vec<Value>,
    pub(crate) values_payload_bytes: usize,
    pub(crate) percentile: OrderedFloat<f64>,
    pub(crate) ordering: Ordering,
}

impl PercentileDiscState {
    pub(crate) fn new(percentile: OrderedFloat<f64>, ordering: Ordering) -> Self {
        Self {
            values: Vec::new(),
            values_payload_bytes: 0,
            percentile,
            ordering,
        }
    }

    #[inline]
    pub(crate) fn push(&mut self, val: Value) {
        self.values_payload_bytes = self
            .values_payload_bytes
            .saturating_add(crate::execution::memory::estimate_value(&val));
        self.values.push(val);
    }

    pub(crate) fn extend_from(&mut self, other: Self) {
        self.values_payload_bytes = self.values_payload_bytes.saturating_add(other.values_payload_bytes);
        self.values.extend(other.values);
    }

    #[cfg(test)]
    pub(crate) fn extend_cloned(&mut self, other: &Self) {
        self.values_payload_bytes = self.values_payload_bytes.saturating_add(other.values_payload_bytes);
        self.values.extend(other.values.iter().cloned());
    }

    #[inline]
    pub(crate) fn estimated_payload_bytes(&self) -> usize {
        std::mem::size_of::<Self>() + self.values.capacity() * std::mem::size_of::<Value>() + self.values_payload_bytes
    }
}

#[derive(Debug, Clone)]
pub(crate) struct ApproxPercentileState {
    pub(crate) digest: TDigest,
    pub(crate) buffer: Vec<Value>,
    pub(crate) buffer_payload_bytes: usize,
    pub(crate) percentile: OrderedFloat<f64>,
    pub(crate) ordering: Ordering,
}

impl ApproxPercentileState {
    #[inline]
    pub(crate) fn push_buffered(&mut self, val: Value) {
        self.buffer_payload_bytes = self
            .buffer_payload_bytes
            .saturating_add(crate::execution::memory::estimate_value(&val));
        self.buffer.push(val);
    }

    #[inline]
    pub(crate) fn clear_buffer(&mut self) {
        self.buffer.clear();
        self.buffer_payload_bytes = 0;
    }

    /// Compress buffered numeric values into `self.digest` and release the buffer allocation.
    pub(crate) fn flush_buffer(&mut self) -> AggregateResult<()> {
        if self.buffer.is_empty() {
            return Ok(());
        }
        let mut fvec = Vec::with_capacity(self.buffer.len());
        for v in self.buffer.iter() {
            match v {
                Value::Float(f) => fvec.push(f.into_inner()),
                Value::Int(i) => fvec.push(*i as f64),
                _ => return Err(AggregateError::InvalidType),
            }
        }
        self.digest = self.digest.merge_unsorted(fvec);
        self.buffer = Vec::new();
        self.buffer_payload_bytes = 0;
        Ok(())
    }

    /// Merge another partial `ApproxPercentileState` into `self`. When both digests are still
    /// empty and the combined buffer stays below the flush threshold, concatenating buffers
    /// preserves bit-for-bit equality with sequential accumulation.
    pub(crate) fn merge_from(&mut self, mut other: Self) -> AggregateResult<()> {
        if self.digest.is_empty() && other.digest.is_empty() && self.buffer.len() + other.buffer.len() < 10_000 {
            for v in other.buffer {
                self.push_buffered(v);
            }
            return Ok(());
        }
        self.flush_buffer()?;
        other.flush_buffer()?;
        if self.digest.is_empty() {
            self.digest = other.digest;
        } else if !other.digest.is_empty() {
            let left = std::mem::replace(&mut self.digest, TDigest::new_with_size(100));
            self.digest = TDigest::merge_digests(vec![left, other.digest]);
        }
        Ok(())
    }

    #[inline]
    pub(crate) fn estimated_payload_bytes(&self) -> usize {
        let centroid_bytes = if self.digest.is_empty() {
            0
        } else {
            self.digest.max_size() * std::mem::size_of::<tdigest::Centroid>()
        };
        std::mem::size_of::<Self>()
            + centroid_bytes
            + self.buffer.capacity() * std::mem::size_of::<Value>()
            + self.buffer_payload_bytes
    }

    pub(crate) fn encode_spill(&self, out: &mut Vec<u8>) {
        use crate::execution::spill::{encode_value, put_len};
        out.extend_from_slice(&self.percentile.into_inner().to_bits().to_le_bytes());
        out.push(if self.ordering.is_descending() { 1 } else { 0 });
        put_len(out, self.buffer.len());
        for v in &self.buffer {
            encode_value(v, out);
        }
        if self.digest.is_empty() {
            out.push(0);
            out.extend_from_slice(&(self.digest.max_size() as u32).to_le_bytes());
        } else {
            out.push(1);
            out.extend_from_slice(&(self.digest.max_size() as u32).to_le_bytes());
            out.extend_from_slice(&self.digest.sum().to_bits().to_le_bytes());
            out.extend_from_slice(&self.digest.count().to_bits().to_le_bytes());
            out.extend_from_slice(&self.digest.max().to_bits().to_le_bytes());
            out.extend_from_slice(&self.digest.min().to_bits().to_le_bytes());
            let centroids = extract_tdigest_centroids(&self.digest);
            put_len(out, centroids.len());
            for (mean, weight) in centroids {
                out.extend_from_slice(&mean.to_bits().to_le_bytes());
                out.extend_from_slice(&weight.to_bits().to_le_bytes());
            }
        }
    }

    pub(crate) fn decode_spill(reader: &mut crate::execution::spill::SpillBlockReader) -> std::io::Result<Self> {
        use crate::execution::spill::corrupt;
        let percentile = OrderedFloat(f64::from_bits(u64::from_le_bytes(reader.fixed()?)));
        let ordering = match reader.byte()? {
            0 => Ordering::Asc,
            1 => Ordering::Desc,
            _ => return Err(corrupt("ApproxPercentile ordering")),
        };
        let buf_len = reader.len()?;
        let mut buffer = Vec::with_capacity(buf_len);
        let mut buffer_payload_bytes = 0usize;
        for _ in 0..buf_len {
            let v = reader.value()?;
            buffer_payload_bytes = buffer_payload_bytes.saturating_add(crate::execution::memory::estimate_value(&v));
            buffer.push(v);
        }
        let digest = match reader.byte()? {
            0 => {
                let max_size = u32::from_le_bytes(reader.fixed()?) as usize;
                TDigest::new_with_size(max_size)
            }
            1 => {
                let max_size = u32::from_le_bytes(reader.fixed()?) as usize;
                let sum = f64::from_bits(u64::from_le_bytes(reader.fixed()?));
                let count = f64::from_bits(u64::from_le_bytes(reader.fixed()?));
                let max = f64::from_bits(u64::from_le_bytes(reader.fixed()?));
                let min = f64::from_bits(u64::from_le_bytes(reader.fixed()?));
                let n = reader.len()?;
                let mut centroids = Vec::with_capacity(n);
                for _ in 0..n {
                    let mean = f64::from_bits(u64::from_le_bytes(reader.fixed()?));
                    let weight = f64::from_bits(u64::from_le_bytes(reader.fixed()?));
                    centroids.push(tdigest::Centroid::new(mean, weight));
                }
                TDigest::new(centroids, sum, count, max, min, max_size)
            }
            _ => return Err(corrupt("ApproxPercentile digest tag")),
        };
        Ok(Self {
            digest,
            buffer,
            buffer_payload_bytes,
            percentile,
            ordering,
        })
    }
}

/// Extract `(mean, weight)` centroid pairs from `tdigest::TDigest` via its `use_serde`
/// `Serialize` impl (preserving exact IEEE-754 bits including non-finite values without JSON).
fn extract_tdigest_centroids(digest: &TDigest) -> Vec<(f64, f64)> {
    use serde::ser::{self, Impossible, Serialize, SerializeSeq, SerializeStruct, Serializer};

    #[derive(Debug)]
    struct ExtractErr;
    impl std::fmt::Display for ExtractErr {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("tdigest centroid extraction failed")
        }
    }
    impl std::error::Error for ExtractErr {}
    impl ser::Error for ExtractErr {
        fn custom<T: std::fmt::Display>(_: T) -> Self {
            ExtractErr
        }
    }

    struct F64Ser;
    impl Serializer for F64Ser {
        type Ok = f64;
        type Error = ExtractErr;
        type SerializeSeq = Impossible<f64, ExtractErr>;
        type SerializeTuple = Impossible<f64, ExtractErr>;
        type SerializeTupleStruct = Impossible<f64, ExtractErr>;
        type SerializeTupleVariant = Impossible<f64, ExtractErr>;
        type SerializeMap = Impossible<f64, ExtractErr>;
        type SerializeStruct = Impossible<f64, ExtractErr>;
        type SerializeStructVariant = Impossible<f64, ExtractErr>;

        fn serialize_f64(self, v: f64) -> Result<f64, ExtractErr> {
            Ok(v)
        }
        fn serialize_newtype_struct<T: ?Sized + Serialize>(
            self,
            _name: &'static str,
            value: &T,
        ) -> Result<f64, ExtractErr> {
            value.serialize(self)
        }
        fn serialize_bool(self, _: bool) -> Result<f64, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_i8(self, _: i8) -> Result<f64, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_i16(self, _: i16) -> Result<f64, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_i32(self, _: i32) -> Result<f64, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_i64(self, _: i64) -> Result<f64, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_u8(self, _: u8) -> Result<f64, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_u16(self, _: u16) -> Result<f64, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_u32(self, _: u32) -> Result<f64, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_u64(self, _: u64) -> Result<f64, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_f32(self, v: f32) -> Result<f64, ExtractErr> {
            Ok(f64::from(v))
        }
        fn serialize_char(self, _: char) -> Result<f64, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_str(self, _: &str) -> Result<f64, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_bytes(self, _: &[u8]) -> Result<f64, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_none(self) -> Result<f64, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_some<T: ?Sized + Serialize>(self, _: &T) -> Result<f64, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_unit(self) -> Result<f64, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_unit_struct(self, _: &'static str) -> Result<f64, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_unit_variant(self, _: &'static str, _: u32, _: &'static str) -> Result<f64, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_newtype_variant<T: ?Sized + Serialize>(
            self,
            _: &'static str,
            _: u32,
            _: &'static str,
            _: &T,
        ) -> Result<f64, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_seq(self, _: Option<usize>) -> Result<Self::SerializeSeq, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_tuple(self, _: usize) -> Result<Self::SerializeTuple, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_tuple_struct(self, _: &'static str, _: usize) -> Result<Self::SerializeTupleStruct, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_tuple_variant(
            self,
            _: &'static str,
            _: u32,
            _: &'static str,
            _: usize,
        ) -> Result<Self::SerializeTupleVariant, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_map(self, _: Option<usize>) -> Result<Self::SerializeMap, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_struct(self, _: &'static str, _: usize) -> Result<Self::SerializeStruct, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_struct_variant(
            self,
            _: &'static str,
            _: u32,
            _: &'static str,
            _: usize,
        ) -> Result<Self::SerializeStructVariant, ExtractErr> {
            Err(ExtractErr)
        }
    }

    struct CentroidStruct {
        mean: f64,
        weight: f64,
    }
    impl SerializeStruct for CentroidStruct {
        type Ok = (f64, f64);
        type Error = ExtractErr;
        fn serialize_field<T: ?Sized + Serialize>(&mut self, key: &'static str, value: &T) -> Result<(), ExtractErr> {
            match key {
                "mean" => self.mean = value.serialize(F64Ser)?,
                "weight" => self.weight = value.serialize(F64Ser)?,
                _ => {}
            }
            Ok(())
        }
        fn end(self) -> Result<(f64, f64), ExtractErr> {
            Ok((self.mean, self.weight))
        }
    }

    struct CentroidSer;
    impl Serializer for CentroidSer {
        type Ok = (f64, f64);
        type Error = ExtractErr;
        type SerializeSeq = Impossible<(f64, f64), ExtractErr>;
        type SerializeTuple = Impossible<(f64, f64), ExtractErr>;
        type SerializeTupleStruct = Impossible<(f64, f64), ExtractErr>;
        type SerializeTupleVariant = Impossible<(f64, f64), ExtractErr>;
        type SerializeMap = Impossible<(f64, f64), ExtractErr>;
        type SerializeStruct = CentroidStruct;
        type SerializeStructVariant = Impossible<(f64, f64), ExtractErr>;

        fn serialize_struct(self, _: &'static str, _: usize) -> Result<CentroidStruct, ExtractErr> {
            Ok(CentroidStruct { mean: 0.0, weight: 0.0 })
        }
        fn serialize_bool(self, _: bool) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_i8(self, _: i8) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_i16(self, _: i16) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_i32(self, _: i32) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_i64(self, _: i64) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_u8(self, _: u8) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_u16(self, _: u16) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_u32(self, _: u32) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_u64(self, _: u64) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_f32(self, _: f32) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_f64(self, _: f64) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_char(self, _: char) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_str(self, _: &str) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_bytes(self, _: &[u8]) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_none(self) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_some<T: ?Sized + Serialize>(self, _: &T) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_unit(self) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_unit_struct(self, _: &'static str) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_unit_variant(self, _: &'static str, _: u32, _: &'static str) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_newtype_struct<T: ?Sized + Serialize>(
            self,
            _: &'static str,
            _: &T,
        ) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_newtype_variant<T: ?Sized + Serialize>(
            self,
            _: &'static str,
            _: u32,
            _: &'static str,
            _: &T,
        ) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_seq(self, _: Option<usize>) -> Result<Self::SerializeSeq, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_tuple(self, _: usize) -> Result<Self::SerializeTuple, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_tuple_struct(self, _: &'static str, _: usize) -> Result<Self::SerializeTupleStruct, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_tuple_variant(
            self,
            _: &'static str,
            _: u32,
            _: &'static str,
            _: usize,
        ) -> Result<Self::SerializeTupleVariant, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_map(self, _: Option<usize>) -> Result<Self::SerializeMap, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_struct_variant(
            self,
            _: &'static str,
            _: u32,
            _: &'static str,
            _: usize,
        ) -> Result<Self::SerializeStructVariant, ExtractErr> {
            Err(ExtractErr)
        }
    }

    struct CentroidSeq(Vec<(f64, f64)>);
    impl SerializeSeq for CentroidSeq {
        type Ok = Vec<(f64, f64)>;
        type Error = ExtractErr;
        fn serialize_element<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), ExtractErr> {
            self.0.push(value.serialize(CentroidSer)?);
            Ok(())
        }
        fn end(self) -> Result<Vec<(f64, f64)>, ExtractErr> {
            Ok(self.0)
        }
    }

    struct CentroidSeqSer;
    impl Serializer for CentroidSeqSer {
        type Ok = Vec<(f64, f64)>;
        type Error = ExtractErr;
        type SerializeSeq = CentroidSeq;
        type SerializeTuple = Impossible<Self::Ok, ExtractErr>;
        type SerializeTupleStruct = Impossible<Self::Ok, ExtractErr>;
        type SerializeTupleVariant = Impossible<Self::Ok, ExtractErr>;
        type SerializeMap = Impossible<Self::Ok, ExtractErr>;
        type SerializeStruct = Impossible<Self::Ok, ExtractErr>;
        type SerializeStructVariant = Impossible<Self::Ok, ExtractErr>;

        fn serialize_seq(self, len: Option<usize>) -> Result<CentroidSeq, ExtractErr> {
            Ok(CentroidSeq(Vec::with_capacity(len.unwrap_or(0))))
        }
        fn serialize_bool(self, _: bool) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_i8(self, _: i8) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_i16(self, _: i16) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_i32(self, _: i32) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_i64(self, _: i64) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_u8(self, _: u8) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_u16(self, _: u16) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_u32(self, _: u32) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_u64(self, _: u64) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_f32(self, _: f32) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_f64(self, _: f64) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_char(self, _: char) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_str(self, _: &str) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_bytes(self, _: &[u8]) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_none(self) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_some<T: ?Sized + Serialize>(self, _: &T) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_unit(self) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_unit_struct(self, _: &'static str) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_unit_variant(self, _: &'static str, _: u32, _: &'static str) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_newtype_struct<T: ?Sized + Serialize>(
            self,
            _: &'static str,
            _: &T,
        ) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_newtype_variant<T: ?Sized + Serialize>(
            self,
            _: &'static str,
            _: u32,
            _: &'static str,
            _: &T,
        ) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_tuple(self, _: usize) -> Result<Self::SerializeTuple, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_tuple_struct(self, _: &'static str, _: usize) -> Result<Self::SerializeTupleStruct, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_tuple_variant(
            self,
            _: &'static str,
            _: u32,
            _: &'static str,
            _: usize,
        ) -> Result<Self::SerializeTupleVariant, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_map(self, _: Option<usize>) -> Result<Self::SerializeMap, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_struct(self, _: &'static str, _: usize) -> Result<Self::SerializeStruct, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_struct_variant(
            self,
            _: &'static str,
            _: u32,
            _: &'static str,
            _: usize,
        ) -> Result<Self::SerializeStructVariant, ExtractErr> {
            Err(ExtractErr)
        }
    }

    struct DigestStruct(Vec<(f64, f64)>);
    impl SerializeStruct for DigestStruct {
        type Ok = Vec<(f64, f64)>;
        type Error = ExtractErr;
        fn serialize_field<T: ?Sized + Serialize>(&mut self, key: &'static str, value: &T) -> Result<(), ExtractErr> {
            if key == "centroids" {
                self.0 = value.serialize(CentroidSeqSer)?;
            }
            Ok(())
        }
        fn end(self) -> Result<Vec<(f64, f64)>, ExtractErr> {
            Ok(self.0)
        }
    }

    struct DigestSer;
    impl Serializer for DigestSer {
        type Ok = Vec<(f64, f64)>;
        type Error = ExtractErr;
        type SerializeSeq = Impossible<Self::Ok, ExtractErr>;
        type SerializeTuple = Impossible<Self::Ok, ExtractErr>;
        type SerializeTupleStruct = Impossible<Self::Ok, ExtractErr>;
        type SerializeTupleVariant = Impossible<Self::Ok, ExtractErr>;
        type SerializeMap = Impossible<Self::Ok, ExtractErr>;
        type SerializeStruct = DigestStruct;
        type SerializeStructVariant = Impossible<Self::Ok, ExtractErr>;

        fn serialize_struct(self, _: &'static str, _: usize) -> Result<DigestStruct, ExtractErr> {
            Ok(DigestStruct(Vec::new()))
        }
        fn serialize_bool(self, _: bool) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_i8(self, _: i8) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_i16(self, _: i16) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_i32(self, _: i32) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_i64(self, _: i64) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_u8(self, _: u8) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_u16(self, _: u16) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_u32(self, _: u32) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_u64(self, _: u64) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_f32(self, _: f32) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_f64(self, _: f64) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_char(self, _: char) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_str(self, _: &str) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_bytes(self, _: &[u8]) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_none(self) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_some<T: ?Sized + Serialize>(self, _: &T) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_unit(self) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_unit_struct(self, _: &'static str) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_unit_variant(self, _: &'static str, _: u32, _: &'static str) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_newtype_struct<T: ?Sized + Serialize>(
            self,
            _: &'static str,
            _: &T,
        ) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_newtype_variant<T: ?Sized + Serialize>(
            self,
            _: &'static str,
            _: u32,
            _: &'static str,
            _: &T,
        ) -> Result<Self::Ok, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_seq(self, _: Option<usize>) -> Result<Self::SerializeSeq, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_tuple(self, _: usize) -> Result<Self::SerializeTuple, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_tuple_struct(self, _: &'static str, _: usize) -> Result<Self::SerializeTupleStruct, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_tuple_variant(
            self,
            _: &'static str,
            _: u32,
            _: &'static str,
            _: usize,
        ) -> Result<Self::SerializeTupleVariant, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_map(self, _: Option<usize>) -> Result<Self::SerializeMap, ExtractErr> {
            Err(ExtractErr)
        }
        fn serialize_struct_variant(
            self,
            _: &'static str,
            _: u32,
            _: &'static str,
            _: usize,
        ) -> Result<Self::SerializeStructVariant, ExtractErr> {
            Err(ExtractErr)
        }
    }

    digest.serialize(DigestSer).expect("TDigest serde structure is fixed")
}

impl AccumulatorState {
    /// Whether this accumulator kind supports partitioned hash spill to disk.
    pub(crate) fn supports_spill(_kind: &AccumulatorKind) -> bool {
        true
    }

    /// Losslessly serialize a partial accumulator state into a compressed spill partition.
    pub(crate) fn encode_spill(&self, out: &mut Vec<u8>) {
        use crate::execution::spill::{encode_value, put_len};
        match self {
            AccumulatorState::Count(c) => {
                out.push(0);
                out.extend_from_slice(&c.to_le_bytes());
            }
            AccumulatorState::CountStar(c) => {
                out.push(1);
                out.extend_from_slice(&c.to_le_bytes());
            }
            AccumulatorState::Sum(s) => {
                out.push(2);
                s.encode_spill(out);
            }
            AccumulatorState::Avg { sum, count } => {
                out.push(3);
                sum.encode_spill(out);
                out.extend_from_slice(&count.to_le_bytes());
            }
            AccumulatorState::Min(ext) => {
                out.push(4);
                ext.encode_spill(out);
            }
            AccumulatorState::Max(ext) => {
                out.push(5);
                ext.encode_spill(out);
            }
            AccumulatorState::First(v) => {
                out.push(6);
                match v {
                    None => out.push(0),
                    Some(val) => {
                        out.push(1);
                        encode_value(val, out);
                    }
                }
            }
            AccumulatorState::Last(v) => {
                out.push(7);
                match v {
                    None => out.push(0),
                    Some(val) => {
                        out.push(1);
                        encode_value(val, out);
                    }
                }
            }
            AccumulatorState::CountDistinct(set) => {
                out.push(8);
                set.encode_spill(out);
            }
            AccumulatorState::SumDistinct(state) => {
                out.push(9);
                state.encode_spill(out);
            }
            AccumulatorState::AvgDistinct(state) => {
                out.push(10);
                state.encode_spill(out);
            }
            AccumulatorState::GroupAs(state) => {
                out.push(11);
                put_len(out, state.values.len());
                for v in &state.values {
                    encode_value(v, out);
                }
            }
            AccumulatorState::PercentileDisc(state) => {
                out.push(12);
                out.extend_from_slice(&state.percentile.into_inner().to_bits().to_le_bytes());
                out.push(if state.ordering.is_descending() { 1 } else { 0 });
                put_len(out, state.values.len());
                for v in &state.values {
                    encode_value(v, out);
                }
            }
            AccumulatorState::ApproxCountDistinct(hll) => {
                out.push(13);
                hll.encode_spill(out);
            }
            AccumulatorState::ApproxPercentile(state) => {
                out.push(14);
                state.encode_spill(out);
            }
        }
    }

    /// Decode a partial accumulator state written by [`Self::encode_spill`].
    pub(crate) fn decode_spill(reader: &mut crate::execution::spill::SpillBlockReader) -> std::io::Result<Self> {
        use crate::execution::spill::corrupt;
        match reader.byte()? {
            0 => Ok(AccumulatorState::Count(u64::from_le_bytes(reader.fixed()?))),
            1 => Ok(AccumulatorState::CountStar(u64::from_le_bytes(reader.fixed()?))),
            2 => Ok(AccumulatorState::Sum(SumState::decode_spill(reader)?)),
            3 => {
                let sum = SumState::decode_spill(reader)?;
                let count = u64::from_le_bytes(reader.fixed()?);
                Ok(AccumulatorState::Avg { sum, count })
            }
            4 => Ok(AccumulatorState::Min(ExtremumState::decode_spill(reader)?)),
            5 => Ok(AccumulatorState::Max(ExtremumState::decode_spill(reader)?)),
            6 => {
                let v = match reader.byte()? {
                    0 => None,
                    1 => Some(reader.value()?),
                    _ => return Err(corrupt("First Option tag")),
                };
                Ok(AccumulatorState::First(v))
            }
            7 => {
                let v = match reader.byte()? {
                    0 => None,
                    1 => Some(reader.value()?),
                    _ => return Err(corrupt("Last Option tag")),
                };
                Ok(AccumulatorState::Last(v))
            }
            8 => Ok(AccumulatorState::CountDistinct(Box::new(DistinctKeySet::decode_spill(
                reader,
            )?))),
            9 => Ok(AccumulatorState::SumDistinct(Box::new(DistinctNumState::decode_spill(
                reader,
            )?))),
            10 => Ok(AccumulatorState::AvgDistinct(Box::new(DistinctNumState::decode_spill(
                reader,
            )?))),
            11 => {
                let n = reader.len()?;
                let mut state = GroupAsState::new();
                state.values.reserve(n);
                for _ in 0..n {
                    state.push(reader.value()?);
                }
                Ok(AccumulatorState::GroupAs(Box::new(state)))
            }
            12 => {
                let percentile = OrderedFloat(f64::from_bits(u64::from_le_bytes(reader.fixed()?)));
                let ordering = match reader.byte()? {
                    0 => Ordering::Asc,
                    1 => Ordering::Desc,
                    _ => return Err(corrupt("PercentileDisc ordering")),
                };
                let n = reader.len()?;
                let mut state = PercentileDiscState::new(percentile, ordering);
                state.values.reserve(n);
                for _ in 0..n {
                    state.push(reader.value()?);
                }
                Ok(AccumulatorState::PercentileDisc(Box::new(state)))
            }
            13 => Ok(AccumulatorState::ApproxCountDistinct(HllState::decode_spill(reader)?)),
            14 => Ok(AccumulatorState::ApproxPercentile(Box::new(
                ApproxPercentileState::decode_spill(reader)?,
            ))),
            _ => Err(corrupt("AccumulatorState tag")),
        }
    }

    /// Create a fresh accumulator from its kind tag.
    pub(crate) fn new(kind: &AccumulatorKind) -> Self {
        match kind {
            AccumulatorKind::Count => AccumulatorState::Count(0),
            AccumulatorKind::CountStar => AccumulatorState::CountStar(0),
            AccumulatorKind::Sum => AccumulatorState::Sum(SumState::Empty),
            AccumulatorKind::Avg => AccumulatorState::Avg {
                sum: SumState::Empty,
                count: 0,
            },
            AccumulatorKind::Min => AccumulatorState::Min(ExtremumState::Empty),
            AccumulatorKind::Max => AccumulatorState::Max(ExtremumState::Empty),
            AccumulatorKind::First => AccumulatorState::First(None),
            AccumulatorKind::Last => AccumulatorState::Last(None),
            AccumulatorKind::CountDistinct => AccumulatorState::CountDistinct(Box::new(DistinctKeySet::new())),
            AccumulatorKind::SumDistinct => AccumulatorState::SumDistinct(Box::new(DistinctNumState::new())),
            AccumulatorKind::AvgDistinct => AccumulatorState::AvgDistinct(Box::new(DistinctNumState::new())),
            AccumulatorKind::GroupAs => AccumulatorState::GroupAs(Box::new(GroupAsState::new())),
            AccumulatorKind::ApproxCountDistinct => AccumulatorState::ApproxCountDistinct(HllState::new()),
            AccumulatorKind::PercentileDisc { percentile, ordering } => {
                AccumulatorState::PercentileDisc(Box::new(PercentileDiscState::new(*percentile, *ordering)))
            }
            AccumulatorKind::ApproxPercentile { percentile, ordering } => {
                AccumulatorState::ApproxPercentile(Box::new(ApproxPercentileState {
                    digest: TDigest::new_with_size(100),
                    buffer: Vec::new(),
                    buffer_payload_bytes: 0,
                    percentile: *percentile,
                    ordering: *ordering,
                }))
            }
        }
    }

    /// Per-row update with a value.
    ///
    /// Null/Missing policy:
    /// - Value::Missing: always skipped (no-op) for all variants
    /// - Value::Null: skipped except for First/Last/GroupAs, which retain it
    pub(crate) fn accumulate(&mut self, val: &Value) -> AggregateResult<()> {
        // Universal Missing skip
        if matches!(val, Value::Missing) {
            return Ok(());
        }
        if matches!(val, Value::Null)
            && matches!(
                self,
                Self::Min(_) | Self::Max(_) | Self::PercentileDisc(_) | Self::ApproxPercentile(_)
            )
        {
            return Ok(());
        }
        match self {
            AccumulatorState::Count(count) => {
                if !matches!(val, Value::Null) {
                    *count = count.checked_add(1).ok_or(AggregateError::CardinalityOverflow)?;
                }
            }
            AccumulatorState::Sum(state) => {
                if matches!(val, Value::Null) {
                    return Ok(());
                }
                match val {
                    Value::Int(i) => state.add_int(*i)?,
                    Value::Float(f) => state.add_f64(f.into_inner()),
                    _ => return Err(AggregateError::InvalidType),
                }
            }
            AccumulatorState::Avg { sum, count } => {
                if matches!(val, Value::Null) {
                    return Ok(());
                }
                match val {
                    Value::Int(i) => sum.add_int(*i)?,
                    Value::Float(f) => sum.add_f64(f.into_inner()),
                    _ => return Err(AggregateError::InvalidType),
                }
                *count = count.checked_add(1).ok_or(AggregateError::CardinalityOverflow)?;
            }
            AccumulatorState::Min(ext) => {
                ext.accumulate(val, false);
            }
            AccumulatorState::Max(ext) => {
                ext.accumulate(val, true);
            }
            AccumulatorState::First(slot) => {
                if slot.is_none() {
                    *slot = Some(val.clone());
                }
            }
            AccumulatorState::Last(slot) => {
                *slot = Some(val.clone());
            }
            AccumulatorState::CountDistinct(set) => {
                if !matches!(val, Value::Null) {
                    set.insert_value(val);
                }
            }
            AccumulatorState::SumDistinct(state) | AccumulatorState::AvgDistinct(state) => {
                if !matches!(val, Value::Null) {
                    state.insert_value(val)?;
                }
            }
            AccumulatorState::GroupAs(state) => {
                state.push(val.clone());
            }
            AccumulatorState::ApproxCountDistinct(hll) => {
                if !matches!(val, Value::Null) {
                    hll.add(val);
                }
            }
            AccumulatorState::PercentileDisc(state) => {
                state.push(val.clone());
            }
            AccumulatorState::ApproxPercentile(state) => {
                if !matches!(val, Value::Int(_) | Value::Float(_)) {
                    return Err(AggregateError::InvalidType);
                }
                state.push_buffered(val.clone());
                if state.buffer.len() >= 10000 {
                    let mut fvec = Vec::new();
                    for v in state.buffer.iter() {
                        match v {
                            Value::Float(f) => fvec.push(f.into_inner()),
                            Value::Int(i) => fvec.push(*i as f64),
                            _ => return Err(AggregateError::InvalidType),
                        }
                    }
                    state.digest = state.digest.merge_unsorted(fvec);
                    state.clear_buffer();
                }
            }
            AccumulatorState::CountStar(_) => {
                unreachable!("CountStar should use accumulate_row()");
            }
        }
        Ok(())
    }

    /// Per-row update with no value (for count(*) only).
    pub(crate) fn accumulate_row(&mut self) -> AggregateResult<()> {
        match self {
            AccumulatorState::CountStar(count) => {
                *count = count.checked_add(1).ok_or(AggregateError::CardinalityOverflow)?;
                Ok(())
            }
            _ => unreachable!("accumulate_row called on non-CountStar"),
        }
    }

    /// Produce the output value for emission.
    ///
    /// Takes `&mut self` because `ApproxPercentile` must flush its internal
    /// buffer into the TDigest before computing the quantile.
    pub(crate) fn finalize(&mut self) -> AggregateResult<Value> {
        match self {
            AccumulatorState::Count(c) | AccumulatorState::CountStar(c) => cardinality_value(*c),
            AccumulatorState::CountDistinct(set) => cardinality_value(set.len_u64()),
            AccumulatorState::Sum(state) => state.finalize(),
            AccumulatorState::Avg { sum, count } => sum.finalize_avg(*count),
            AccumulatorState::Min(ext) | AccumulatorState::Max(ext) => Ok(ext.finalize()),
            AccumulatorState::First(v) | AccumulatorState::Last(v) => Ok(v.clone().unwrap_or(Value::Null)),
            AccumulatorState::SumDistinct(state) => state.finalize_sum(),
            AccumulatorState::AvgDistinct(state) => state.finalize_avg(),
            AccumulatorState::GroupAs(state) => Ok(Value::Array(state.values.clone())),
            AccumulatorState::ApproxCountDistinct(hll) => cardinality_value(hll.count()),
            AccumulatorState::PercentileDisc(state) => {
                let PercentileDiscState {
                    values,
                    percentile,
                    ordering,
                    ..
                } = state.as_mut();
                validate_percentile(percentile.into_inner())?;
                if values.is_empty() {
                    return Ok(Value::Null);
                }
                Ok(select_discrete_percentile(values, percentile.into_inner(), ordering))
            }
            AccumulatorState::ApproxPercentile(state) => {
                let ApproxPercentileState {
                    digest,
                    buffer,
                    buffer_payload_bytes,
                    percentile,
                    ordering,
                } = state.as_mut();
                validate_percentile(percentile.into_inner())?;
                if buffer.is_empty() && digest.count() <= f64::EPSILON {
                    return Ok(Value::Null);
                }
                // Flush remaining buffer
                if !buffer.is_empty() {
                    let mut fvec = Vec::new();
                    for v in buffer.iter() {
                        match v {
                            Value::Float(f) => fvec.push(f.into_inner()),
                            Value::Int(i) => fvec.push(*i as f64),
                            _ => return Err(AggregateError::InvalidType),
                        }
                    }
                    *digest = digest.merge_unsorted(fvec);
                    buffer.clear();
                    *buffer_payload_bytes = 0;
                }
                let mut f64_pct = percentile.into_inner();
                if ordering.is_descending() {
                    f64_pct = 1.0 - f64_pct;
                }
                let result = digest.estimate_quantile(f64_pct);
                Ok(Value::Float(OrderedFloat(result)))
            }
        }
    }

    /// Whether this accumulator's finalized value can be validated, compared, and materialized
    /// from `&self` with zero intermediate heap allocations.
    #[inline]
    pub(crate) fn supports_borrowed_compare(&self) -> bool {
        matches!(
            self,
            AccumulatorState::Count(_)
                | AccumulatorState::CountStar(_)
                | AccumulatorState::Sum(_)
                | AccumulatorState::Avg { .. }
                | AccumulatorState::Min(_)
                | AccumulatorState::Max(_)
                | AccumulatorState::First(_)
                | AccumulatorState::Last(_)
                | AccumulatorState::CountDistinct(_)
        )
    }

    /// Validate that finalizing this accumulator cannot fail (e.g. `i64` cardinality overflow
    /// on `COUNT`/`AVG` or `i64` range overflow on integer-only `SUM`), so fused Top-N pruning
    /// preserves the exact error behavior of full output.
    #[inline]
    pub(crate) fn validate_finalize(&self) -> AggregateResult<()> {
        match self {
            AccumulatorState::Count(c) | AccumulatorState::CountStar(c) => cardinality_value(*c).map(|_| ()),
            AccumulatorState::CountDistinct(set) => cardinality_value(set.len_u64()).map(|_| ()),
            AccumulatorState::Sum(state) => state.validate_finalize(),
            AccumulatorState::Avg { count, .. } => cardinality_value(*count).map(|_| ()),
            AccumulatorState::Min(_)
            | AccumulatorState::Max(_)
            | AccumulatorState::First(_)
            | AccumulatorState::Last(_) => Ok(()),
            _ => Err(AggregateError::InvalidType),
        }
    }

    /// Compare this accumulator's finalized value against `other` with zero heap allocations.
    /// Caller must verify `self.supports_borrowed_compare()`.
    #[inline]
    pub(crate) fn compare_finalized(&self, other: &Value, ordering: Ordering) -> AggregateResult<std::cmp::Ordering> {
        use crate::execution::prefix_sort::compare_values_ordered;
        match self {
            AccumulatorState::Count(c) | AccumulatorState::CountStar(c) => {
                let val = cardinality_value(*c)?;
                Ok(compare_values_ordered(&val, other, ordering))
            }
            AccumulatorState::CountDistinct(set) => {
                let val = cardinality_value(set.len_u64())?;
                Ok(compare_values_ordered(&val, other, ordering))
            }
            AccumulatorState::Sum(state) => {
                let val = state.finalize()?;
                Ok(compare_values_ordered(&val, other, ordering))
            }
            AccumulatorState::Avg { sum, count } => {
                let val = sum.finalize_avg(*count)?;
                Ok(compare_values_ordered(&val, other, ordering))
            }
            AccumulatorState::Min(ext) | AccumulatorState::Max(ext) => Ok(compare_values_ordered(
                ext.finalize_ref().unwrap_or(&Value::Null),
                other,
                ordering,
            )),
            AccumulatorState::First(v) | AccumulatorState::Last(v) => Ok(compare_values_ordered(
                v.as_ref().unwrap_or(&Value::Null),
                other,
                ordering,
            )),
            _ => unreachable!("compare_finalized requires supports_borrowed_compare()"),
        }
    }

    /// Finalize an immutable mergeable accumulator without cloning its internal container.
    /// Caller must verify `self.supports_borrowed_compare()`.
    #[inline]
    pub(crate) fn finalize_immutable(&self) -> AggregateResult<Value> {
        match self {
            AccumulatorState::Count(c) | AccumulatorState::CountStar(c) => cardinality_value(*c),
            AccumulatorState::CountDistinct(set) => cardinality_value(set.len_u64()),
            AccumulatorState::Sum(state) => state.finalize(),
            AccumulatorState::Avg { sum, count } => sum.finalize_avg(*count),
            AccumulatorState::Min(ext) | AccumulatorState::Max(ext) => Ok(ext.finalize()),
            AccumulatorState::First(v) | AccumulatorState::Last(v) => Ok(v.clone().unwrap_or(Value::Null)),
            _ => unreachable!("finalize_immutable requires supports_borrowed_compare()"),
        }
    }

    /// Merge another accumulator's state into this one.
    /// Used to combine partial aggregations from adjacent parallel chunks.
    /// `self` is from the earlier chunk, `other` is from the later chunk.
    #[cfg(test)]
    pub(crate) fn merge(&mut self, other: &AccumulatorState) {
        match (self, other) {
            (AccumulatorState::Count(a), AccumulatorState::Count(b)) => *a = a.saturating_add(*b),
            (AccumulatorState::CountStar(a), AccumulatorState::CountStar(b)) => *a = a.saturating_add(*b),
            (AccumulatorState::Sum(a), AccumulatorState::Sum(b)) => {
                let _ = a.merge_ref(b);
            }
            (
                AccumulatorState::Avg {
                    sum: a_sum,
                    count: a_count,
                },
                AccumulatorState::Avg {
                    sum: b_sum,
                    count: b_count,
                },
            ) => {
                let _ = a_sum.merge_ref(b_sum);
                *a_count = a_count.saturating_add(*b_count);
            }
            (AccumulatorState::Min(a), AccumulatorState::Min(b)) => {
                a.merge_from(b.clone(), false);
            }
            (AccumulatorState::Max(a), AccumulatorState::Max(b)) => {
                a.merge_from(b.clone(), true);
            }
            (AccumulatorState::First(a), AccumulatorState::First(b)) => {
                if a.is_none() {
                    *a = b.clone();
                }
            }
            (AccumulatorState::Last(a), AccumulatorState::Last(b)) => {
                if b.is_some() {
                    *a = b.clone();
                }
            }
            (AccumulatorState::CountDistinct(a), AccumulatorState::CountDistinct(b)) => {
                a.merge_from((**b).clone());
            }
            (AccumulatorState::SumDistinct(a), AccumulatorState::SumDistinct(b))
            | (AccumulatorState::AvgDistinct(a), AccumulatorState::AvgDistinct(b)) => {
                a.merge_from((**b).clone());
            }
            (AccumulatorState::GroupAs(a_vals), AccumulatorState::GroupAs(b_vals)) => {
                a_vals.extend_cloned(b_vals);
            }
            (AccumulatorState::ApproxCountDistinct(a), AccumulatorState::ApproxCountDistinct(b)) => {
                a.merge(b);
            }
            (AccumulatorState::PercentileDisc(a), AccumulatorState::PercentileDisc(b)) => {
                a.extend_cloned(b);
            }
            (AccumulatorState::ApproxPercentile(a), AccumulatorState::ApproxPercentile(b)) => {
                let ApproxPercentileState {
                    digest: a_digest,
                    buffer: a_buf,
                    buffer_payload_bytes: a_buf_bytes,
                    ..
                } = a.as_mut();
                let ApproxPercentileState {
                    digest: b_digest,
                    buffer: b_buf,
                    ..
                } = b.as_ref();
                // Flush a's buffer
                if !a_buf.is_empty() {
                    let mut a_values: Vec<f64> = a_buf
                        .drain(..)
                        .filter_map(|v| match v {
                            Value::Float(f) => Some(f.0),
                            Value::Int(i) => Some(i as f64),
                            _ => None,
                        })
                        .collect();
                    *a_buf_bytes = 0;
                    if !a_values.is_empty() {
                        a_values.sort_by(|x, y| x.partial_cmp(y).unwrap_or(std::cmp::Ordering::Equal));
                        *a_digest = TDigest::merge_digests(vec![
                            a_digest.clone(),
                            TDigest::new_with_size(100).merge_sorted(a_values),
                        ]);
                    }
                }
                // Flush b's buffer and merge
                let b_flushed = if !b_buf.is_empty() {
                    let mut b_values: Vec<f64> = b_buf
                        .iter()
                        .filter_map(|v| match v {
                            Value::Float(f) => Some(f.0),
                            Value::Int(i) => Some(*i as f64),
                            _ => None,
                        })
                        .collect();
                    if !b_values.is_empty() {
                        b_values.sort_by(|x, y| x.partial_cmp(y).unwrap_or(std::cmp::Ordering::Equal));
                        TDigest::merge_digests(vec![
                            b_digest.clone(),
                            TDigest::new_with_size(100).merge_sorted(b_values),
                        ])
                    } else {
                        b_digest.clone()
                    }
                } else {
                    b_digest.clone()
                };
                *a_digest = TDigest::merge_digests(vec![a_digest.clone(), b_flushed]);
            }
            _ => {
                panic!("mismatched accumulator types in merge");
            }
        }
    }
}

/// All aggregate state for a single group.
#[derive(Debug, Clone)]
pub(crate) struct GroupState {
    pub(crate) accumulators: Vec<AccumulatorState>,
}

impl GroupState {
    pub(crate) fn new(defs: &[AggregateDef]) -> Self {
        GroupState {
            accumulators: defs.iter().map(|d| AccumulatorState::new(&d.kind)).collect(),
        }
    }

    /// Merge another GroupState into this one, element-wise.
    /// `self` is from the earlier chunk, `other` is from the later chunk.
    #[cfg(test)]
    pub(crate) fn merge(&mut self, other: &GroupState) {
        assert_eq!(self.accumulators.len(), other.accumulators.len());
        for (a, b) in self.accumulators.iter_mut().zip(other.accumulators.iter()) {
            a.merge(b);
        }
    }
}

/// Definition of one aggregate (built once in GroupByStream::new).
#[derive(Debug, Clone)]
pub(crate) struct AggregateDef {
    pub(crate) kind: AccumulatorKind,
    pub(crate) extraction: ExtractionStrategy,
    pub(crate) name: Option<String>,
}

impl AggregateDef {
    pub(crate) fn from_named_aggregate(na: &NamedAggregate) -> Self {
        let (kind, extraction) = match &na.aggregate {
            Aggregate::Count(_, Named::Star) => (AccumulatorKind::CountStar, ExtractionStrategy::None),
            Aggregate::Count(_, Named::Expression(expr, _)) => {
                (AccumulatorKind::Count, ExtractionStrategy::Expression(expr.clone()))
            }
            Aggregate::Sum(_, Named::Expression(expr, _)) => {
                (AccumulatorKind::Sum, ExtractionStrategy::Expression(expr.clone()))
            }
            Aggregate::Avg(_, Named::Expression(expr, _)) => {
                (AccumulatorKind::Avg, ExtractionStrategy::Expression(expr.clone()))
            }
            Aggregate::Min(_, Named::Expression(expr, _)) => {
                (AccumulatorKind::Min, ExtractionStrategy::Expression(expr.clone()))
            }
            Aggregate::Max(_, Named::Expression(expr, _)) => {
                (AccumulatorKind::Max, ExtractionStrategy::Expression(expr.clone()))
            }
            Aggregate::First(_, Named::Expression(expr, _)) => {
                (AccumulatorKind::First, ExtractionStrategy::Expression(expr.clone()))
            }
            Aggregate::Last(_, Named::Expression(expr, _)) => {
                (AccumulatorKind::Last, ExtractionStrategy::Expression(expr.clone()))
            }
            Aggregate::CountDistinct(_, Named::Expression(expr, _)) => (
                AccumulatorKind::CountDistinct,
                ExtractionStrategy::Expression(expr.clone()),
            ),
            Aggregate::SumDistinct(_, Named::Expression(expr, _)) => (
                AccumulatorKind::SumDistinct,
                ExtractionStrategy::Expression(expr.clone()),
            ),
            Aggregate::AvgDistinct(_, Named::Expression(expr, _)) => (
                AccumulatorKind::AvgDistinct,
                ExtractionStrategy::Expression(expr.clone()),
            ),
            Aggregate::ApproxCountDistinct(_, Named::Expression(expr, _)) => (
                AccumulatorKind::ApproxCountDistinct,
                ExtractionStrategy::Expression(expr.clone()),
            ),
            Aggregate::GroupAs(_, _) => (AccumulatorKind::GroupAs, ExtractionStrategy::RecordCapture),
            Aggregate::PercentileDisc(agg, col_name) => (
                AccumulatorKind::PercentileDisc {
                    percentile: agg.percentile,
                    ordering: agg.ordering,
                },
                ExtractionStrategy::ColumnLookup(col_name.clone()),
            ),
            Aggregate::ApproxPercentile(agg, col_name) => (
                AccumulatorKind::ApproxPercentile {
                    percentile: agg.percentile,
                    ordering: agg.ordering,
                },
                ExtractionStrategy::ColumnLookup(col_name.clone()),
            ),
            _ => unreachable!("Star variant not valid for non-Count aggregates"),
        };
        AggregateDef {
            kind,
            extraction,
            name: na.name_opt.clone(),
        }
    }
}

/// Returns true if `a < b` for comparable Value types.
/// Used by Min/Max accumulators.
pub(crate) fn value_less_than(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Int(i1), Value::Int(i2)) => i1 < i2,
        (Value::Float(f1), Value::Float(f2)) => f1 < f2,
        (Value::Int(i), Value::Float(f)) => common::types::cmp_i64_f64(*i, f.into_inner()).is_lt(),
        (Value::Float(f), Value::Int(i)) => common::types::cmp_i64_f64(*i, f.into_inner()).is_gt(),
        (Value::String(s1), Value::String(s2)) => s1 < s2,
        (Value::DateTime(d1), Value::DateTime(d2)) => d1 < d2,
        (Value::Boolean(b1), Value::Boolean(b2)) => !b1 & b2,
        _ => false,
    }
}

/// The value at the discrete percentile's rank of `values` stably sorted by `ordering`, found
/// by selection in linear time instead of a sort. Selecting under (value, input position), a
/// strict total order, returns the very element the stable sort puts at that rank
/// (`Sort.stableSort_eq_map_ranked`, `Sort.stableSort_get_eq_ranked`), so of several equal
/// numbers (`1`, `1.0`) the one the sort would return. `values` must not be empty.
pub(crate) fn select_discrete_percentile(values: &[Value], percentile: f64, ordering: &Ordering) -> Value {
    let rank = discrete_percentile_index(values.len(), percentile);
    let mut positions: Vec<usize> = (0..values.len()).collect();
    let (_, &mut position, _) = positions.select_nth_unstable_by(rank, |&a, &b| {
        value_cmp(&values[a], &values[b], ordering).then(a.cmp(&b))
    });
    values[position].clone()
}

/// Compare two Values with a given ordering direction.
/// Used by PercentileDisc finalize for sorting.
pub(crate) fn value_cmp(a: &Value, b: &Value, ordering: &Ordering) -> std::cmp::Ordering {
    crate::execution::prefix_sort::compare_values_ordered(a, b, *ordering)
}

#[cfg(test)]
mod approx_percentile_spill_tests {
    use super::*;
    use crate::execution::spill::{SpillBlockReader, SpillBlockWriter};

    #[test]
    fn approx_percentile_non_empty_tdigest_round_trips_losslessly() {
        assert!(std::mem::size_of::<AccumulatorState>() <= 40);
        let mut acc = AccumulatorState::new(&AccumulatorKind::ApproxPercentile {
            percentile: OrderedFloat(0.95),
            ordering: Ordering::Asc,
        });
        for i in 1..=10_500i64 {
            acc.accumulate(&Value::Int(i)).unwrap();
        }
        // Buffer flushed once at 10,000 (non-empty TDigest) and holds 500 buffered values.
        let mut writer = SpillBlockWriter::create(4096).unwrap();
        acc.encode_spill(writer.buf());
        let seg = writer.finish().unwrap().unwrap();
        let mut reader = SpillBlockReader::open(seg);
        let mut decoded = AccumulatorState::decode_spill(&mut reader).unwrap();
        assert!(reader.is_exhausted());

        let expected = acc.finalize().unwrap();
        let actual = decoded.finalize().unwrap();
        assert_eq!(actual, expected);
    }
}
