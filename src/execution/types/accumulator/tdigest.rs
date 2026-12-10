//! Streaming approximate percentile state (`ApproxPercentileState`) backed by `tdigest::TDigest`,
//! including exact IEEE-754 centroid extraction for lossless hash-partitioned spill.

use super::{AggregateError, AggregateResult, Ordering};
use crate::common::types::Value;
use ordered_float::OrderedFloat;
use tdigest::TDigest;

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
