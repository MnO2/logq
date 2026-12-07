//! Deduplication state for `SUM(DISTINCT)` and `AVG(DISTINCT)`, preserving first-occurrence
//! order for mixed int/float sums and supporting parallel radix-partitioned integer sums.

use super::SumState;
use super::distinct::{distinct_hasher, distinct_mix_i64, distinct_partition_of};
use crate::common;
use crate::common::types::Value;
use crate::execution::types::{AggregateError, AggregateResult, cardinality_value};
use ordered_float::OrderedFloat;

/// Canonical numeric deduplication key matching `Logq.gkey` (`Int` and integral `Float` share
/// `Int(i64)`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum NumDistinctKey {
    Int(i64),
    Float(u64),
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum DistinctNumVal {
    Int(i64),
    Float(f64),
}

#[derive(Debug, Clone)]
enum DistinctNumInner {
    /// Homogeneous `Int64` fast path: 1-cycle multiplicative hash + compact `Vec<i64>`,
    /// supporting exact parallel radix-partitioned summation (`sumDistinct_intOnly_partitioned_merge`)
    /// while preserving insertion order for `AVG(DISTINCT)`.
    IntOnly {
        table: hashbrown::HashTable<i64>,
        values: Vec<i64>,
    },
    /// General Int64/Float64 state preserving exact first-occurrence order for bit-for-bit
    /// float summation across row, batch, and parallel pipelines.
    Mixed {
        seen: hashbrown::HashSet<NumDistinctKey>,
        values: Vec<DistinctNumVal>,
    },
}

/// Exact deduplication state for `SUM(DISTINCT expr)` and `AVG(DISTINCT expr)`
/// (`Acc.sumDistinct` / `Acc.avgDistinct` in `lean/Logq/Aggregate.lean`).
/// Preserves exact first-occurrence order across parallel chunk merges so even IEEE-754 float
/// summation agrees bit-for-bit between row, batch, and parallel pipelines.
#[derive(Debug, Clone)]
pub(crate) struct DistinctNumState {
    inner: DistinctNumInner,
}

impl DistinctNumState {
    pub(crate) fn new() -> Self {
        Self {
            inner: DistinctNumInner::IntOnly {
                table: hashbrown::HashTable::new(),
                values: Vec::new(),
            },
        }
    }

    fn promote_to_mixed(&mut self) {
        let prev = std::mem::replace(
            &mut self.inner,
            DistinctNumInner::IntOnly {
                table: hashbrown::HashTable::new(),
                values: Vec::new(),
            },
        );
        match prev {
            DistinctNumInner::IntOnly { values, .. } => {
                let mut seen = hashbrown::HashSet::with_capacity(values.len());
                let mut mixed_vals = Vec::with_capacity(values.len());
                for i in values {
                    seen.insert(NumDistinctKey::Int(i));
                    mixed_vals.push(DistinctNumVal::Int(i));
                }
                self.inner = DistinctNumInner::Mixed {
                    seen,
                    values: mixed_vals,
                };
            }
            mixed @ DistinctNumInner::Mixed { .. } => {
                self.inner = mixed;
            }
        }
    }

    #[inline]
    pub(crate) fn len(&self) -> usize {
        match &self.inner {
            DistinctNumInner::IntOnly { values, .. } => values.len(),
            DistinctNumInner::Mixed { values, .. } => values.len(),
        }
    }

    #[inline]
    pub(crate) fn is_int_only(&self) -> bool {
        matches!(self.inner, DistinctNumInner::IntOnly { .. })
    }

    pub(crate) fn for_each_hash(&self, mut f: impl FnMut(u64)) {
        use std::hash::BuildHasher;
        match &self.inner {
            DistinctNumInner::IntOnly { values, .. } => {
                for &i in values {
                    f(distinct_mix_i64(i));
                }
            }
            DistinctNumInner::Mixed { seen, .. } => {
                let hasher = distinct_hasher();
                for k in seen {
                    f(hasher.hash_one(k));
                }
            }
        }
    }

    #[inline]
    pub(crate) fn insert_i64(&mut self, i: i64) {
        match &mut self.inner {
            DistinctNumInner::IntOnly { table, values } => {
                let h = distinct_mix_i64(i);
                if table.find(h, |&x| x == i).is_none() {
                    table.insert_unique(h, i, |&x| distinct_mix_i64(x));
                    values.push(i);
                }
            }
            DistinctNumInner::Mixed { seen, values } => {
                if seen.insert(NumDistinctKey::Int(i)) {
                    values.push(DistinctNumVal::Int(i));
                }
            }
        }
    }

    #[inline]
    pub(crate) fn insert_f64(&mut self, f: f64) {
        self.promote_to_mixed();
        let DistinctNumInner::Mixed { seen, values } = &mut self.inner else {
            unreachable!();
        };
        let key = match common::types::f64_to_exact_i64(f) {
            Some(i) => NumDistinctKey::Int(i),
            None => NumDistinctKey::Float(common::types::canonical_f64_bits(f)),
        };
        if seen.insert(key) {
            values.push(DistinctNumVal::Float(f));
        }
    }

    pub(crate) fn insert_value(&mut self, val: &Value) -> AggregateResult<()> {
        match val {
            Value::Int(i) => {
                self.insert_i64(*i);
                Ok(())
            }
            Value::Float(f) => {
                self.insert_f64(f.0);
                Ok(())
            }
            _ => Err(AggregateError::InvalidType),
        }
    }

    /// Merge a later chunk's state into this earlier chunk's state, preserving exact
    /// first-occurrence order (`insertDistinctVal_mergeDistinctVals` in `lean/Logq/Aggregate.lean`).
    pub(crate) fn merge_from(&mut self, other: Self) {
        match other.inner {
            DistinctNumInner::IntOnly { values, .. } => {
                for i in values {
                    self.insert_i64(i);
                }
            }
            DistinctNumInner::Mixed { values, .. } => {
                for val in values {
                    match val {
                        DistinctNumVal::Int(i) => self.insert_i64(i),
                        DistinctNumVal::Float(f) => self.insert_f64(f),
                    }
                }
            }
        }
    }

    /// Parallel radix-partitioned exact integer sum across worker states
    /// (`sumDistinct_intOnly_partitioned_merge` in `lean/Logq/Aggregate.lean`).
    /// Returns `None` if any state observed a float (caller falls back to order-preserving merge).
    pub(crate) fn parallel_sum_int_only(states: &[Self], threads: usize) -> Option<AggregateResult<SumState>> {
        if !states.iter().all(Self::is_int_only) {
            return None;
        }
        let non_empty: Vec<&[i64]> = states
            .iter()
            .filter_map(|s| match &s.inner {
                DistinctNumInner::IntOnly { values, .. } if !values.is_empty() => Some(values.as_slice()),
                _ => None,
            })
            .collect();
        if non_empty.is_empty() {
            return Some(Ok(SumState::Empty));
        }
        let workers = threads.max(1);
        let partitions = (workers * 4).max(8);
        let non_empty_ref = &non_empty;
        let scattered: Vec<Vec<Vec<i64>>> = std::thread::scope(|scope| {
            let n = non_empty_ref.len();
            let chunk_len = n.div_ceil(workers);
            let mut handles = Vec::new();
            for base in (0..n).step_by(chunk_len) {
                let end = (base + chunk_len).min(n);
                handles.push(scope.spawn(move || {
                    let mut out = Vec::with_capacity(end - base);
                    for &vals in &non_empty_ref[base..end] {
                        let per_p = (vals.len() / partitions).max(4);
                        let mut buckets: Vec<Vec<i64>> = (0..partitions).map(|_| Vec::with_capacity(per_p)).collect();
                        for &k in vals {
                            buckets[distinct_partition_of(distinct_mix_i64(k), partitions)].push(k);
                        }
                        out.push(buckets);
                    }
                    out
                }));
            }
            let mut all = Vec::with_capacity(n);
            for h in handles {
                all.extend(h.join().expect("sum distinct scatter worker panicked"));
            }
            all
        });
        let scat_ref = &scattered;
        let next_part = std::sync::atomic::AtomicUsize::new(0);
        let next_ref = &next_part;
        let partials: Vec<AggregateResult<SumState>> = std::thread::scope(|scope| {
            let mut handles = Vec::new();
            for _ in 0..workers.min(partitions) {
                handles.push(scope.spawn(move || {
                    let mut local_sum = SumState::Empty;
                    let mut table: hashbrown::HashTable<i64> = hashbrown::HashTable::new();
                    loop {
                        let p = next_ref.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        if p >= partitions {
                            break;
                        }
                        table.clear();
                        for buckets in scat_ref {
                            for &k in &buckets[p] {
                                let h = distinct_mix_i64(k);
                                if table.find(h, |&x| x == k).is_none() {
                                    table.insert_unique(h, k, |&x| distinct_mix_i64(x));
                                    local_sum.add_int(k)?;
                                }
                            }
                        }
                    }
                    Ok(local_sum)
                }));
            }
            handles
                .into_iter()
                .map(|h| h.join().expect("sum distinct merge worker panicked"))
                .collect()
        });
        let mut total = SumState::Empty;
        for part in partials {
            match part {
                Ok(s) => {
                    if let Err(e) = total.merge(s) {
                        return Some(Err(e));
                    }
                }
                Err(e) => return Some(Err(e)),
            }
        }
        Some(Ok(total))
    }

    pub(crate) fn finalize_sum(&self) -> AggregateResult<Value> {
        let mut sum = SumState::Empty;
        match &self.inner {
            DistinctNumInner::IntOnly { values, .. } => {
                for &i in values {
                    sum.add_int(i)?;
                }
            }
            DistinctNumInner::Mixed { values, .. } => {
                for &val in values {
                    match val {
                        DistinctNumVal::Int(i) => sum.add_int(i)?,
                        DistinctNumVal::Float(f) => sum.add_f64(f),
                    }
                }
            }
        }
        sum.finalize()
    }

    pub(crate) fn finalize_avg(&self) -> AggregateResult<Value> {
        let count = self.len();
        if count == 0 {
            return Ok(Value::Null);
        }
        let mut total = 0.0f64;
        match &self.inner {
            DistinctNumInner::IntOnly { values, .. } => {
                for &i in values {
                    total += i as f64;
                }
            }
            DistinctNumInner::Mixed { values, .. } => {
                for &val in values {
                    match val {
                        DistinctNumVal::Int(i) => total += i as f64,
                        DistinctNumVal::Float(f) => total += f,
                    }
                }
            }
        }
        let Value::Int(checked_count) = cardinality_value(count)? else {
            unreachable!("checked cardinality is Int64");
        };
        Ok(Value::Float(OrderedFloat(total / checked_count as f64)))
    }

    #[inline]
    pub(crate) fn estimated_payload_bytes(&self) -> usize {
        use std::mem::size_of;
        match &self.inner {
            DistinctNumInner::IntOnly { table, values } => {
                size_of::<Self>() + table.capacity() * (size_of::<i64>() + 1) + values.capacity() * size_of::<i64>()
            }
            DistinctNumInner::Mixed { seen, values } => {
                size_of::<Self>()
                    + seen.capacity() * (size_of::<NumDistinctKey>() + 1)
                    + values.capacity() * size_of::<DistinctNumVal>()
            }
        }
    }

    /// Visit every distinct numeric value in exact first-occurrence insertion order.
    pub(crate) fn for_each_value(&self, mut f: impl FnMut(Value)) {
        match &self.inner {
            DistinctNumInner::IntOnly { values, .. } => {
                for &i in values {
                    f(Value::Int(i));
                }
            }
            DistinctNumInner::Mixed { values, .. } => {
                for &val in values {
                    match val {
                        DistinctNumVal::Int(i) => f(Value::Int(i)),
                        DistinctNumVal::Float(x) => f(Value::Float(OrderedFloat(x))),
                    }
                }
            }
        }
    }

    pub(crate) fn clear(&mut self) {
        self.inner = DistinctNumInner::IntOnly {
            table: hashbrown::HashTable::new(),
            values: Vec::new(),
        };
    }

    pub(crate) fn encode_spill(&self, out: &mut Vec<u8>) {
        use crate::execution::spill::put_len;
        match &self.inner {
            DistinctNumInner::IntOnly { values, .. } => {
                put_len(out, values.len());
                for &i in values {
                    out.push(0);
                    out.extend_from_slice(&i.to_le_bytes());
                }
            }
            DistinctNumInner::Mixed { values, .. } => {
                put_len(out, values.len());
                for &val in values {
                    match val {
                        DistinctNumVal::Int(i) => {
                            out.push(0);
                            out.extend_from_slice(&i.to_le_bytes());
                        }
                        DistinctNumVal::Float(f) => {
                            out.push(1);
                            out.extend_from_slice(&f.to_bits().to_le_bytes());
                        }
                    }
                }
            }
        }
    }

    pub(crate) fn decode_spill(reader: &mut crate::execution::spill::SpillBlockReader) -> std::io::Result<Self> {
        use crate::execution::spill::corrupt;
        let n = reader.len()?;
        let mut state = Self {
            inner: DistinctNumInner::IntOnly {
                table: hashbrown::HashTable::with_capacity(n),
                values: Vec::with_capacity(n),
            },
        };
        for _ in 0..n {
            match reader.byte()? {
                0 => state.insert_i64(i64::from_le_bytes(reader.fixed()?)),
                1 => state.insert_f64(f64::from_bits(u64::from_le_bytes(reader.fixed()?))),
                _ => return Err(corrupt("DistinctNumVal tag")),
            }
        }
        Ok(state)
    }
}
