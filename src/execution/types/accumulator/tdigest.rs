//! In-house Dunning merging t-digest (`k_1` arcsin scale function) and streaming
//! approximate percentile state (`ApproxPercentileState`) with direct binary spill encoding.

use super::{AggregateError, AggregateResult, Ordering, validate_percentile};
use crate::common::types::Value;
use ordered_float::OrderedFloat;

/// Default compression parameter δ for `k_1(q) = (δ / 2π) * asin(2q - 1)`.
/// Total `k`-span is `δ / 2 = 100`, bounding centroid count to `<= δ = 200`
/// (typically ~120–160 centroids, ~2–3 KiB/group).
pub(crate) const DEFAULT_COMPRESSION: f64 = 200.0;

/// Fixed sample buffer size before merging into centroids (`256 * 8 = 2 KiB`).
/// Keeping the flush cadence small and constant bounds per-group memory to ~3.7 KiB so
/// queries fit cleanly inside tight `--max-memory` budgets (>= 128 KiB) and produce
/// deterministic estimates independent of memory pressure.
pub(crate) const FLUSH_THRESHOLD: usize = 256;

#[derive(Debug, Clone, Copy)]
pub(crate) struct Centroid {
    pub(crate) mean: f64,
    pub(crate) weight: f64,
}

impl PartialEq for Centroid {
    fn eq(&self, other: &Self) -> bool {
        OrderedFloat(self.mean) == OrderedFloat(other.mean) && OrderedFloat(self.weight) == OrderedFloat(other.weight)
    }
}

impl Eq for Centroid {}

/// Merging t-digest (Dunning 2019) using the `k_1` arcsin scale function with alternating
/// merge direction to avoid directional drift across repeated batch merges.
#[derive(Debug, Clone)]
pub(crate) struct TDigest {
    centroids: Vec<Centroid>,
    compression: f64,
    min: f64,
    max: f64,
    total_weight: f64,
    reverse_merge: bool,
}

impl PartialEq for TDigest {
    fn eq(&self, other: &Self) -> bool {
        self.centroids == other.centroids
            && OrderedFloat(self.compression) == OrderedFloat(other.compression)
            && OrderedFloat(self.min) == OrderedFloat(other.min)
            && OrderedFloat(self.max) == OrderedFloat(other.max)
            && OrderedFloat(self.total_weight) == OrderedFloat(other.total_weight)
            && self.reverse_merge == other.reverse_merge
    }
}

impl Eq for TDigest {}

#[inline]
fn k1(q: f64, delta: f64) -> f64 {
    (delta / std::f64::consts::TAU) * (2.0 * q - 1.0).clamp(-1.0, 1.0).asin()
}

#[inline]
fn k1_inv(k: f64, delta: f64) -> f64 {
    let limit = delta * 0.25;
    if k <= -limit {
        0.0
    } else if k >= limit {
        1.0
    } else {
        ((k * std::f64::consts::TAU / delta).sin() + 1.0) * 0.5
    }
}

#[inline]
fn merge_mean(m1: f64, w1: f64, m2: f64, w2: f64) -> f64 {
    if m1 == m2 {
        m1
    } else {
        let w = w1 + w2;
        let diff = m2 - m1;
        if diff.is_finite() {
            m1 + diff * (w2 / w)
        } else {
            m1 * (w1 / w) + m2 * (w2 / w)
        }
    }
}

#[inline]
fn min_total(a: f64, b: f64) -> f64 {
    if a.total_cmp(&b).is_le() { a } else { b }
}

#[inline]
fn max_total(a: f64, b: f64) -> f64 {
    if a.total_cmp(&b).is_ge() { a } else { b }
}

impl TDigest {
    pub(crate) fn new(compression: f64) -> Self {
        Self {
            centroids: Vec::new(),
            compression,
            min: f64::INFINITY,
            max: f64::NEG_INFINITY,
            total_weight: 0.0,
            reverse_merge: false,
        }
    }

    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.total_weight == 0.0
    }

    #[inline]
    pub(crate) fn centroids_capacity_bytes(&self) -> usize {
        self.centroids.capacity() * std::mem::size_of::<Centroid>()
    }

    /// Sort `values` in place and merge them into `self`.
    pub(crate) fn merge_unsorted(&mut self, values: &mut [f64]) {
        if values.is_empty() {
            return;
        }
        values.sort_unstable_by(f64::total_cmp);
        let first = values[0];
        let last = values[values.len() - 1];
        if self.is_empty() {
            self.min = first;
            self.max = last;
        } else {
            self.min = min_total(self.min, first);
            self.max = max_total(self.max, last);
        }
        self.total_weight += values.len() as f64;

        let mut incoming = Vec::with_capacity(self.centroids.len() + values.len());
        let mut ci = 0usize;
        let mut vi = 0usize;
        while ci < self.centroids.len() && vi < values.len() {
            if self.centroids[ci].mean.total_cmp(&values[vi]).is_le() {
                incoming.push(self.centroids[ci]);
                ci += 1;
            } else {
                incoming.push(Centroid {
                    mean: values[vi],
                    weight: 1.0,
                });
                vi += 1;
            }
        }
        incoming.extend_from_slice(&self.centroids[ci..]);
        incoming.extend(values[vi..].iter().map(|&v| Centroid { mean: v, weight: 1.0 }));

        self.compress_into(&incoming);
    }

    /// Merge another `TDigest`'s centroids into `self`.
    pub(crate) fn merge_digest(&mut self, other: &TDigest) {
        if other.is_empty() {
            return;
        }
        if self.is_empty() {
            *self = other.clone();
            return;
        }
        self.min = min_total(self.min, other.min);
        self.max = max_total(self.max, other.max);
        self.total_weight += other.total_weight;

        let mut incoming = Vec::with_capacity(self.centroids.len() + other.centroids.len());
        let mut ai = 0usize;
        let mut bi = 0usize;
        while ai < self.centroids.len() && bi < other.centroids.len() {
            if self.centroids[ai].mean.total_cmp(&other.centroids[bi].mean).is_le() {
                incoming.push(self.centroids[ai]);
                ai += 1;
            } else {
                incoming.push(other.centroids[bi]);
                bi += 1;
            }
        }
        incoming.extend_from_slice(&self.centroids[ai..]);
        incoming.extend_from_slice(&other.centroids[bi..]);

        self.compress_into(&incoming);
    }

    fn compress_into(&mut self, incoming: &[Centroid]) {
        if incoming.is_empty() {
            self.centroids.clear();
            return;
        }
        let delta = self.compression;
        let total = self.total_weight;
        let max_k = delta * 0.25;
        let cap = delta.ceil() as usize + 2;
        let mut merged = Vec::with_capacity(cap);

        let reverse = self.reverse_merge;
        self.reverse_merge = !reverse;

        let next_limit = |weight_so_far: f64| -> f64 {
            let q0 = weight_so_far / total;
            let next_k = k1(q0, delta) + 1.0;
            if next_k >= max_k {
                f64::INFINITY
            } else {
                k1_inv(next_k, delta) * total
            }
        };

        let mut weight_so_far = 0.0_f64;
        let mut weight_limit = next_limit(0.0);
        let mut current = if reverse {
            incoming[incoming.len() - 1]
        } else {
            incoming[0]
        };

        let step = |c: Centroid,
                    current: &mut Centroid,
                    weight_so_far: &mut f64,
                    weight_limit: &mut f64,
                    merged: &mut Vec<Centroid>| {
            let proposed = current.weight + c.weight;
            if *weight_so_far + proposed <= *weight_limit {
                current.mean = merge_mean(current.mean, current.weight, c.mean, c.weight);
                current.weight = proposed;
            } else {
                merged.push(*current);
                *weight_so_far += current.weight;
                *weight_limit = next_limit(*weight_so_far);
                *current = c;
            }
        };

        if reverse {
            for &c in incoming[..incoming.len() - 1].iter().rev() {
                step(c, &mut current, &mut weight_so_far, &mut weight_limit, &mut merged);
            }
            merged.push(current);
            merged.reverse();
        } else {
            for &c in &incoming[1..] {
                step(c, &mut current, &mut weight_so_far, &mut weight_limit, &mut merged);
            }
            merged.push(current);
        }

        merged.shrink_to_fit();
        self.centroids = merged;
    }

    /// Estimate the quantile `q` in `[0.0, 1.0]` via piecewise-linear interpolation between
    /// centroid midpoints anchored at exact `min` and `max`.
    pub(crate) fn estimate_quantile(&self, q: f64) -> f64 {
        if self.centroids.is_empty() || self.total_weight == 0.0 {
            return f64::NAN;
        }
        if self.centroids.len() == 1 {
            return self.centroids[0].mean;
        }
        if q <= 0.0 {
            return self.min;
        }
        if q >= 1.0 {
            return self.max;
        }

        let index = q * self.total_weight;
        let first = self.centroids[0];
        if index < first.weight * 0.5 {
            if first.weight <= 1.0 {
                return self.min;
            }
            let frac = index / (first.weight * 0.5);
            return interpolate(self.min, first.mean, frac);
        }

        let last = self.centroids[self.centroids.len() - 1];
        let right_anchor = self.total_weight - last.weight * 0.5;
        if index > right_anchor {
            if last.weight <= 1.0 {
                return self.max;
            }
            let frac = (self.total_weight - index) / (last.weight * 0.5);
            return interpolate(self.max, last.mean, frac);
        }

        let mut weight_so_far = first.weight * 0.5;
        for pair in self.centroids.windows(2) {
            let left = pair[0];
            let right = pair[1];
            let dw = (left.weight + right.weight) * 0.5;
            if weight_so_far + dw > index {
                let frac = (index - weight_so_far) / dw;
                return interpolate(left.mean, right.mean, frac);
            }
            weight_so_far += dw;
        }
        last.mean
    }
}

#[inline]
fn interpolate(a: f64, b: f64, frac: f64) -> f64 {
    if a == b {
        a
    } else {
        let diff = b - a;
        if diff.is_finite() {
            a + diff * frac
        } else {
            a * (1.0 - frac) + b * frac
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct ApproxPercentileState {
    pub(crate) digest: TDigest,
    pub(crate) buffer: Vec<f64>,
    pub(crate) percentile: OrderedFloat<f64>,
    pub(crate) ordering: Ordering,
}

impl ApproxPercentileState {
    pub(crate) fn new(percentile: OrderedFloat<f64>, ordering: Ordering) -> Self {
        Self {
            digest: TDigest::new(DEFAULT_COMPRESSION),
            buffer: Vec::new(),
            percentile,
            ordering,
        }
    }

    #[inline]
    pub(crate) fn push_f64(&mut self, val: f64) {
        self.buffer.push(val);
        if self.buffer.len() >= FLUSH_THRESHOLD {
            self.flush_buffer();
        }
    }

    #[inline]
    pub(crate) fn push_value(&mut self, val: &Value) -> AggregateResult<()> {
        match val {
            Value::Int(i) => {
                self.push_f64(*i as f64);
                Ok(())
            }
            Value::Float(f) => {
                self.push_f64(f.into_inner());
                Ok(())
            }
            _ => Err(AggregateError::InvalidType),
        }
    }

    /// Compress buffered samples into `self.digest` and release the buffer allocation.
    pub(crate) fn flush_buffer(&mut self) {
        if self.buffer.is_empty() {
            return;
        }
        self.digest.merge_unsorted(&mut self.buffer);
        self.buffer = Vec::new();
    }

    /// Finalize this state into its estimated percentile value (or `NULL` when empty).
    pub(crate) fn finalize(&mut self) -> AggregateResult<Value> {
        validate_percentile(self.percentile.into_inner())?;
        if self.buffer.is_empty() && self.digest.is_empty() {
            return Ok(Value::Null);
        }
        self.flush_buffer();
        let mut q = self.percentile.into_inner();
        if self.ordering.is_descending() {
            q = 1.0 - q;
        }
        Ok(Value::Float(OrderedFloat(self.digest.estimate_quantile(q))))
    }

    /// Merge another partial `ApproxPercentileState` into `self`.
    ///
    /// When `other.digest` is still empty (the common case for spilled hash chunks),
    /// replaying `other.buffer` through `push_f64` preserves exact `FLUSH_THRESHOLD`
    /// flush boundaries, guaranteeing bit-for-bit parity between spilled and in-memory
    /// execution.
    pub(crate) fn merge_from(&mut self, mut other: Self) {
        if other.digest.is_empty() {
            for v in other.buffer {
                self.push_f64(v);
            }
            return;
        }
        self.flush_buffer();
        other.flush_buffer();
        self.digest.merge_digest(&other.digest);
    }

    #[cfg(test)]
    pub(crate) fn merge_ref(&mut self, other: &Self) {
        self.merge_from(other.clone());
    }

    #[inline]
    pub(crate) fn estimated_payload_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.digest.centroids_capacity_bytes()
            + self.buffer.capacity() * std::mem::size_of::<f64>()
    }

    pub(crate) fn encode_spill(&self, out: &mut Vec<u8>) {
        use crate::execution::spill::put_len;
        out.extend_from_slice(&self.percentile.into_inner().to_bits().to_le_bytes());
        out.push(if self.ordering.is_descending() { 1 } else { 0 });
        put_len(out, self.buffer.len());
        for &v in &self.buffer {
            out.extend_from_slice(&v.to_bits().to_le_bytes());
        }
        if self.digest.is_empty() {
            out.push(0);
            out.extend_from_slice(&self.digest.compression.to_bits().to_le_bytes());
        } else {
            out.push(1);
            out.extend_from_slice(&self.digest.compression.to_bits().to_le_bytes());
            out.extend_from_slice(&self.digest.min.to_bits().to_le_bytes());
            out.extend_from_slice(&self.digest.max.to_bits().to_le_bytes());
            out.extend_from_slice(&self.digest.total_weight.to_bits().to_le_bytes());
            out.push(u8::from(self.digest.reverse_merge));
            put_len(out, self.digest.centroids.len());
            for c in &self.digest.centroids {
                out.extend_from_slice(&c.mean.to_bits().to_le_bytes());
                out.extend_from_slice(&c.weight.to_bits().to_le_bytes());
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
        for _ in 0..buf_len {
            buffer.push(f64::from_bits(u64::from_le_bytes(reader.fixed()?)));
        }
        let digest = match reader.byte()? {
            0 => {
                let compression = f64::from_bits(u64::from_le_bytes(reader.fixed()?));
                TDigest::new(compression)
            }
            1 => {
                let compression = f64::from_bits(u64::from_le_bytes(reader.fixed()?));
                let min = f64::from_bits(u64::from_le_bytes(reader.fixed()?));
                let max = f64::from_bits(u64::from_le_bytes(reader.fixed()?));
                let total_weight = f64::from_bits(u64::from_le_bytes(reader.fixed()?));
                let reverse_merge = match reader.byte()? {
                    0 => false,
                    1 => true,
                    _ => return Err(corrupt("ApproxPercentile reverse_merge")),
                };
                let n = reader.len()?;
                let mut centroids = Vec::with_capacity(n);
                for _ in 0..n {
                    let mean = f64::from_bits(u64::from_le_bytes(reader.fixed()?));
                    let weight = f64::from_bits(u64::from_le_bytes(reader.fixed()?));
                    centroids.push(Centroid { mean, weight });
                }
                TDigest {
                    centroids,
                    compression,
                    min,
                    max,
                    total_weight,
                    reverse_merge,
                }
            }
            _ => return Err(corrupt("ApproxPercentile digest tag")),
        };
        Ok(Self {
            digest,
            buffer,
            percentile,
            ordering,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tdigest_endpoints_singletons_and_constant_distributions_are_exact() {
        let mut single = TDigest::new(DEFAULT_COMPRESSION);
        single.merge_unsorted(&mut [7.0]);
        assert_eq!(single.estimate_quantile(0.0), 7.0);
        assert_eq!(single.estimate_quantile(0.5), 7.0);
        assert_eq!(single.estimate_quantile(1.0), 7.0);

        let mut small = TDigest::new(DEFAULT_COMPRESSION);
        small.merge_unsorted(&mut [40.0, 10.0, 30.0, 20.0]);
        assert_eq!(small.estimate_quantile(0.0), 10.0);
        assert_eq!(small.estimate_quantile(0.5), 25.0);
        assert_eq!(small.estimate_quantile(1.0), 40.0);

        // 99% zeros and 1% 100s: p95 must stay at 0.0 (not distorted by a single giant centroid).
        let mut skewed = ApproxPercentileState::new(OrderedFloat(0.95), Ordering::Asc);
        for _ in 0..9_900 {
            skewed.push_f64(0.0);
        }
        for _ in 0..100 {
            skewed.push_f64(100.0);
        }
        assert_eq!(skewed.finalize().unwrap(), Value::Float(OrderedFloat(0.0)));
    }

    #[test]
    fn tdigest_accuracy_and_bounded_memory_on_large_stream() {
        let mut st = ApproxPercentileState::new(OrderedFloat(0.99), Ordering::Asc);
        for i in 1..=100_000 {
            st.push_f64(i as f64);
        }
        assert!(
            st.estimated_payload_bytes() < 6 * 1024,
            "per-group state should stay compact (<6 KiB), got {} bytes",
            st.estimated_payload_bytes()
        );
        st.flush_buffer();
        assert!(
            st.digest.centroids.len() <= DEFAULT_COMPRESSION as usize + 2,
            "centroid count {} exceeded bound",
            st.digest.centroids.len()
        );
        let p50 = st.digest.estimate_quantile(0.50);
        let p90 = st.digest.estimate_quantile(0.90);
        let p99 = st.digest.estimate_quantile(0.99);
        assert!((p50 - 50_000.0).abs() < 200.0, "p50={p50}");
        assert!((p90 - 90_000.0).abs() < 150.0, "p90={p90}");
        assert!((p99 - 99_000.0).abs() < 50.0, "p99={p99}");
        assert_eq!(st.digest.estimate_quantile(0.0), 1.0);
        assert_eq!(st.digest.estimate_quantile(1.0), 100_000.0);
    }

    #[test]
    fn tdigest_merge_from_preserves_exact_in_memory_parity_for_chunked_buffers() {
        let mut single = ApproxPercentileState::new(OrderedFloat(0.9), Ordering::Asc);
        let mut merged = ApproxPercentileState::new(OrderedFloat(0.9), Ordering::Asc);
        let mut chunk = ApproxPercentileState::new(OrderedFloat(0.9), Ordering::Asc);

        for i in 0..1_500 {
            let v = ((i * 73 + 19) % 1_000) as f64;
            single.push_f64(v);
            chunk.push_f64(v);
            // Simulate hash spill flushing every 111 rows (< FLUSH_THRESHOLD).
            if (i + 1) % 111 == 0 {
                let flushed =
                    std::mem::replace(&mut chunk, ApproxPercentileState::new(OrderedFloat(0.9), Ordering::Asc));
                merged.merge_from(flushed);
            }
        }
        merged.merge_from(chunk);

        assert_eq!(merged.finalize().unwrap(), single.finalize().unwrap());
    }
}
