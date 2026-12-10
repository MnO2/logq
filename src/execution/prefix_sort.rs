//! ORDER BY machinery for the row pipeline.
//!
//! * `compare_values` is the total order of ORDER BY: numbers compare exactly across Int and
//!   Float (NaN last), then by type family; NULL and MISSING sort last ascending.
//! * `BoundedTopN` keeps the best `k` rows of `ORDER BY … LIMIT k` in a max-heap; ties keep
//!   input order through an ordinal. It returns exactly the first `k` rows of the stable sort
//!   (`topN_eq_take` in `lean/Logq/Sort.lean`).
//! * `PrefixSortEncoder` sorts by fixed-width byte keys (`encode_number` is the IEEE-754 binary64
//!   total-order transform, proved monotone `(H1)` and exact on `(-2^53, 2^53)` `(H2)` in
//!   `lean/Logq/ValueIEEE.lean`), falling back to `compare_records` for truncated strings,
//!   timestamps, and equal numeric prefix keys outside `(-2^53, 2^53)`; the result is the stable
//!   sort (`prefixSort_eq_stableSort`).

use chrono;
use std::collections::VecDeque;
use std::convert::TryInto;

use crate::common::types::Value;
use crate::execution::stream::Record;
use crate::execution::types::Ordering;
use crate::syntax::ast::PathExpr;

/// Encode bool into 1 byte: false -> 0x00, true -> 0x01.
#[inline]
fn encode_bool(value: bool, dest: &mut [u8]) {
    dest[0] = value as u8;
}

/// Map any binary64 (or `i64 as f64`) to a big-endian order-preserving 8-byte prefix key.
/// Monotone across all `Int64` and `Float64` (`prefixKey64_monotone`), and injective on
/// `(-2^53, +2^53)` (`prefixKey64_exact_interior`); equal keys at/beyond `±2^53` resolve via
/// exact `compare_records`.
fn encode_number(value: f64, dest: &mut [u8]) {
    dest[..8].copy_from_slice(&number_prefix_key(value).to_be_bytes());
}

/// The order-preserving 64-bit key of a binary64 (or of `i64 as f64`): unsigned comparison of
/// keys is `OrderedFloat::cmp` (`compare_encodeNumber64` in `lean/Logq/IEEE.lean`), with every
/// NaN mapped to the largest key and both zeros to one key.
#[inline]
pub(crate) fn number_prefix_key(value: f64) -> u64 {
    if value.is_nan() {
        u64::MAX
    } else {
        // OrderedFloat considers signed zero equal, so preserve input ties.
        let bits = if value == 0.0 {
            0.0f64.to_bits()
        } else {
            value.to_bits()
        };
        if bits & (1 << 63) != 0 { !bits } else { bits ^ (1 << 63) }
    }
}

/// Keys strictly between these are numbers inside `(-2^53, +2^53)`, where `i64 as f64` is exact
/// and so equal keys mean equal numbers (`prefixKey64_exact_interior` in
/// `lean/Logq/ValueIEEE.lean`). At or beyond them distinct `i64` values, or `i64::MAX` and
/// `2^63`, can share a key and must be compared exactly.
pub(crate) const PREFIX_NEG_2P53: u64 = 0x3CBF_FFFF_FFFF_FFFF;
pub(crate) const PREFIX_POS_2P53: u64 = 0xC340_0000_0000_0000;

/// Encode DateTime as i64 epoch seconds, sign-flipped big-endian.
#[inline]
fn encode_datetime(dt: &chrono::DateTime<chrono::FixedOffset>, dest: &mut [u8]) {
    let secs = dt.timestamp();
    let unsigned = (secs as u64) ^ 0x8000000000000000;
    dest[..8].copy_from_slice(&unsigned.to_be_bytes());
}

/// Encode a string into a fixed-width prefix. Copies the first min(len, prefix_len)
/// bytes of the UTF-8 representation and zero-pads the rest.
#[inline]
fn encode_string_prefix(s: &str, dest: &mut [u8], prefix_len: usize) {
    let bytes = s.as_bytes();
    let copy_len = bytes.len().min(prefix_len);
    dest[..copy_len].copy_from_slice(&bytes[..copy_len]);
    if copy_len < prefix_len {
        dest[copy_len..prefix_len].fill(0);
    }
}

pub(crate) const TYPE_TAG_NULL: u8 = 0x00;
pub(crate) const TYPE_TAG_BOOL: u8 = 0x01;
pub(crate) const TYPE_TAG_INT: u8 = 0x02;
pub(crate) const TYPE_TAG_STRING: u8 = 0x04;
pub(crate) const TYPE_TAG_DATETIME: u8 = 0x05;
pub(crate) const TYPE_TAG_HOST: u8 = 0x06;
pub(crate) const TYPE_TAG_HTTP_REQUEST: u8 = 0x07;
pub(crate) const TYPE_TAG_OBJECT: u8 = 0x08;
pub(crate) const TYPE_TAG_ARRAY: u8 = 0x09;

const NULL_BYTE_NON_NULL: u8 = 0x00;
const NULL_BYTE_NULL: u8 = 0xFF;

fn type_rank(value: &Value) -> u8 {
    match value {
        Value::Boolean(_) => TYPE_TAG_BOOL,
        Value::Int(_) | Value::Float(_) => TYPE_TAG_INT,
        Value::String(_) => TYPE_TAG_STRING,
        Value::DateTime(_) => TYPE_TAG_DATETIME,
        Value::Host(_) => TYPE_TAG_HOST,
        Value::HttpRequest(_) => TYPE_TAG_HTTP_REQUEST,
        Value::Object(_) => TYPE_TAG_OBJECT,
        Value::Array(_) => TYPE_TAG_ARRAY,
        Value::Null | Value::Missing => u8::MAX,
    }
}

/// Compare two Values by reference for sorting. Returns Ordering assuming ascending.
/// Null/Missing sort after all non-null values in ascending order.
pub(crate) fn compare_values(a: &Value, b: &Value) -> std::cmp::Ordering {
    match (a, b) {
        (Value::Int(i1), Value::Int(i2)) => i1.cmp(i2),
        (Value::Float(f1), Value::Float(f2)) => f1.cmp(f2),
        (Value::Int(i), Value::Float(f)) => crate::common::types::cmp_i64_f64(*i, f.into_inner()),
        (Value::Float(f), Value::Int(i)) => crate::common::types::cmp_i64_f64(*i, f.into_inner()).reverse(),
        (Value::String(s1), Value::String(s2)) => s1.cmp(s2),
        (Value::Boolean(b1), Value::Boolean(b2)) => b1.cmp(b2),
        (Value::DateTime(dt1), Value::DateTime(dt2)) => dt1.cmp(dt2),
        (Value::Host(h1), Value::Host(h2)) => {
            let s1 = h1.to_string();
            let s2 = h2.to_string();
            s1.cmp(&s2)
        }
        (Value::HttpRequest(h1), Value::HttpRequest(h2)) => {
            let s1 = h1.to_string();
            let s2 = h2.to_string();
            s1.cmp(&s2)
        }
        (Value::Null, Value::Null)
        | (Value::Missing, Value::Missing)
        | (Value::Null, Value::Missing)
        | (Value::Missing, Value::Null) => std::cmp::Ordering::Equal,
        (Value::Null, _) | (Value::Missing, _) => std::cmp::Ordering::Greater,
        (_, Value::Null) | (_, Value::Missing) => std::cmp::Ordering::Less,
        // Same-type complex values remain ties. Different type families must
        // have a consistent order to keep sorting and heap comparison transitive.
        _ => type_rank(a).cmp(&type_rank(b)),
    }
}

/// `compare_values(value, &Value::String(text))` without building the string value.
pub(crate) fn compare_value_with_str(value: &Value, text: &str) -> std::cmp::Ordering {
    match value {
        Value::String(other) => other.as_str().cmp(text),
        Value::Null | Value::Missing => std::cmp::Ordering::Greater,
        other => type_rank(other).cmp(&TYPE_TAG_STRING),
    }
}

/// Compare two values according to `ordering`, applying `nulls_first` independently of
/// ascending/descending value direction.
#[inline]
pub(crate) fn compare_values_ordered(a: &Value, b: &Value, ordering: Ordering) -> std::cmp::Ordering {
    let a_null = matches!(a, Value::Null | Value::Missing);
    let b_null = matches!(b, Value::Null | Value::Missing);
    match (a_null, b_null) {
        (true, true) => std::cmp::Ordering::Equal,
        (true, false) => {
            if ordering.nulls_first() {
                std::cmp::Ordering::Less
            } else {
                std::cmp::Ordering::Greater
            }
        }
        (false, true) => {
            if ordering.nulls_first() {
                std::cmp::Ordering::Greater
            } else {
                std::cmp::Ordering::Less
            }
        }
        (false, false) => {
            let ord = compare_values(a, b);
            if ordering.is_descending() { ord.reverse() } else { ord }
        }
    }
}

/// Compare `value` against non-null string `text` according to `ordering`.
#[inline]
pub(crate) fn compare_value_with_str_ordered(value: &Value, text: &str, ordering: Ordering) -> std::cmp::Ordering {
    match value {
        Value::Null | Value::Missing => {
            if ordering.nulls_first() {
                std::cmp::Ordering::Less
            } else {
                std::cmp::Ordering::Greater
            }
        }
        _ => {
            let ord = compare_value_with_str(value, text);
            if ordering.is_descending() { ord.reverse() } else { ord }
        }
    }
}

pub(crate) fn compare_records(
    a: &Record,
    b: &Record,
    sort_keys: &[PathExpr],
    orderings: &[Ordering],
) -> std::cmp::Ordering {
    for (idx, key) in sort_keys.iter().enumerate() {
        let a_owned;
        let b_owned;
        let a_ref = match a.get_ref(key) {
            Some(value) => value,
            None => {
                a_owned = a.get(key);
                &a_owned
            }
        };
        let b_ref = match b.get_ref(key) {
            Some(value) => value,
            None => {
                b_owned = b.get(key);
                &b_owned
            }
        };
        let ordering = orderings.get(idx).copied().unwrap_or(Ordering::Asc);
        let result = compare_values_ordered(a_ref, b_ref, ordering);
        if result != std::cmp::Ordering::Equal {
            return result;
        }
    }
    std::cmp::Ordering::Equal
}

/// Fallback: direct sort using compare_values (used for small result sets).
fn direct_sort(records: &mut [Record], sort_keys: &[PathExpr], orderings: &[Ordering]) {
    records.sort_by(|a, b| compare_records(a, b, sort_keys, orderings));
}

struct RankedRecord {
    record: Record,
    ordinal: usize,
    estimated_bytes: usize,
}

fn compare_ranked(
    a: &RankedRecord,
    b: &RankedRecord,
    sort_keys: &[PathExpr],
    orderings: &[Ordering],
) -> std::cmp::Ordering {
    compare_records(&a.record, &b.record, sort_keys, orderings).then_with(|| a.ordinal.cmp(&b.ordinal))
}

/// Retains only the best `capacity` records in a max-heap while scanning.
pub(crate) struct BoundedTopN {
    heap: Vec<RankedRecord>,
    capacity: usize,
    sort_keys: Vec<PathExpr>,
    orderings: Vec<Ordering>,
    next_ordinal: usize,
    peak_retained: usize,
    reservation: crate::execution::memory::MemoryReservation,
    /// Cached sort-key values of `heap[0]` for zero-lookup lazy rejection.
    /// Cleared whenever `heap` mutates.
    worst_keys: Vec<Value>,
}

impl BoundedTopN {
    pub(crate) fn new(capacity: usize, sort_keys: Vec<PathExpr>, orderings: Vec<Ordering>) -> Self {
        Self::new_with_memory_limit(capacity, sort_keys, orderings, None)
    }

    pub(crate) fn new_with_memory_limit(
        capacity: usize,
        sort_keys: Vec<PathExpr>,
        orderings: Vec<Ordering>,
        max_memory: Option<usize>,
    ) -> Self {
        Self::new_with_memory_tracker(
            capacity,
            sort_keys,
            orderings,
            crate::execution::memory::MemoryTracker::new(max_memory),
        )
    }

    pub(crate) fn new_with_memory_tracker(
        capacity: usize,
        sort_keys: Vec<PathExpr>,
        orderings: Vec<Ordering>,
        memory: crate::execution::memory::MemoryTracker,
    ) -> Self {
        Self {
            // LIMIT is user-controlled. Allocate only as rows are retained.
            heap: Vec::new(),
            capacity,
            sort_keys,
            orderings,
            next_ordinal: 0,
            peak_retained: 0,
            reservation: crate::execution::memory::MemoryReservation::new(memory),
            worst_keys: Vec::new(),
        }
    }

    #[cfg(test)]
    pub(crate) fn push(&mut self, record: Record) {
        self.try_push(record)
            .expect("unlimited top-N memory tracker cannot fail");
    }

    pub(crate) fn try_push(&mut self, record: Record) -> crate::execution::types::StreamResult<()> {
        self.try_push_or_return(record).map_err(|(_, err)| err)
    }

    /// Push `record` into the bounded heap, returning ownership of `record` on
    /// `MemoryBudgetExceeded` so callers can spill without pre-cloning every row.
    pub(crate) fn try_push_or_return(
        &mut self,
        record: Record,
    ) -> Result<(), (Record, crate::execution::types::StreamError)> {
        let estimated_bytes = crate::execution::memory::estimate_record(&record);
        let ranked = RankedRecord {
            record,
            ordinal: self.next_ordinal,
            estimated_bytes,
        };
        if self.capacity == 0 {
            self.next_ordinal += 1;
            return Ok(());
        }

        if self.heap.len() < self.capacity {
            if let Err(err) = self.reservation.add(estimated_bytes) {
                return Err((ranked.record, err));
            }
            self.next_ordinal += 1;
            self.heap.push(ranked);
            self.sift_up(self.heap.len() - 1);
            self.peak_retained = self.peak_retained.max(self.heap.len());
            self.worst_keys.clear();
        } else if compare_ranked(&ranked, &self.heap[0], &self.sort_keys, &self.orderings).is_lt() {
            let new_total = self
                .reservation
                .bytes()
                .saturating_sub(self.heap[0].estimated_bytes)
                .saturating_add(estimated_bytes);
            if let Err(err) = self.reservation.resize(new_total) {
                return Err((ranked.record, err));
            }
            self.next_ordinal += 1;
            self.heap[0] = ranked;
            self.sift_down(0);
            self.worst_keys.clear();
        } else {
            self.next_ordinal += 1;
        }
        Ok(())
    }

    /// The supplied keys must describe the record returned by `materialize`, in
    /// sort-key order. Rejected rows do not construct their payload; equal keys
    /// retain earlier input rows exactly as the eager heap does.
    #[cfg(test)]
    pub(crate) fn try_push_lazy(
        &mut self,
        keys: &[Value],
        materialize: impl FnOnce() -> Record,
    ) -> crate::execution::types::StreamResult<bool> {
        debug_assert_eq!(keys.len(), self.sort_keys.len());
        let accepted = self.capacity > 0
            && (self.heap.len() < self.capacity || {
                let worst = &self.heap[0].record;
                let mut ordering = std::cmp::Ordering::Equal;
                for (index, (key, path)) in keys.iter().zip(&self.sort_keys).enumerate() {
                    let owned;
                    let other = if let Some(value) = worst.get_ref(path) {
                        value
                    } else {
                        owned = worst.get(path);
                        &owned
                    };
                    let key_order = self.orderings.get(index).copied().unwrap_or(Ordering::Asc);
                    ordering = compare_values_ordered(key, other, key_order);
                    if !ordering.is_eq() {
                        break;
                    }
                }
                ordering.is_lt()
            });
        if accepted {
            self.try_push(materialize())?;
        } else {
            self.next_ordinal += 1;
        }
        Ok(accepted)
    }

    /// Zero-allocation variant of `try_push_lazy`: compares each sort key on demand
    /// against the cached sort-key values of `heap[0]` without constructing intermediate
    /// `Value`s or probing the worst record's map on rejected rows.
    ///
    /// `compare_key(index, worst_value, ordering)` must return
    /// `compare_values_ordered(candidate[index], worst_value, ordering)`.
    pub(crate) fn try_push_lazy_with(
        &mut self,
        mut compare_key: impl FnMut(usize, &Value, Ordering) -> crate::execution::types::StreamResult<std::cmp::Ordering>,
        materialize: impl FnOnce() -> crate::execution::types::StreamResult<Record>,
    ) -> crate::execution::types::StreamResult<bool> {
        let accepted = self.capacity > 0
            && (self.heap.len() < self.capacity || {
                if self.worst_keys.is_empty() && !self.sort_keys.is_empty() {
                    let worst = &self.heap[0].record;
                    self.worst_keys
                        .extend(self.sort_keys.iter().map(|path| worst.get(path)));
                }
                let mut ordering = std::cmp::Ordering::Equal;
                for (index, other) in self.worst_keys.iter().enumerate() {
                    let key_order = self.orderings.get(index).copied().unwrap_or(Ordering::Asc);
                    ordering = compare_key(index, other, key_order)?;
                    if !ordering.is_eq() {
                        break;
                    }
                }
                ordering.is_lt()
            });
        if accepted {
            let record = materialize()?;
            self.try_push(record)?;
        } else {
            self.next_ordinal += 1;
        }
        Ok(accepted)
    }

    /// Exact bytes currently charged to `self.reservation`.
    pub(crate) fn tracked_bytes(&self) -> usize {
        self.reservation.bytes()
    }

    pub(crate) fn estimated_bytes(&self) -> usize {
        self.reservation
            .bytes()
            .saturating_add(self.heap.capacity() * std::mem::size_of::<RankedRecord>())
    }

    fn sift_up(&mut self, mut index: usize) {
        while index > 0 {
            let parent = (index - 1) / 2;
            if !compare_ranked(&self.heap[index], &self.heap[parent], &self.sort_keys, &self.orderings).is_gt() {
                break;
            }
            self.heap.swap(index, parent);
            index = parent;
        }
    }

    fn sift_down(&mut self, mut index: usize) {
        loop {
            let left = index * 2 + 1;
            if left >= self.heap.len() {
                break;
            }
            let right = left + 1;
            let mut larger = left;
            if right < self.heap.len()
                && compare_ranked(&self.heap[right], &self.heap[left], &self.sort_keys, &self.orderings).is_gt()
            {
                larger = right;
            }
            if !compare_ranked(&self.heap[larger], &self.heap[index], &self.sort_keys, &self.orderings).is_gt() {
                break;
            }
            self.heap.swap(index, larger);
            index = larger;
        }
    }

    #[cfg(test)]
    pub(crate) fn peak_retained(&self) -> usize {
        self.peak_retained
    }

    pub(crate) fn finish(mut self) -> VecDeque<Record> {
        self.heap
            .sort_by(|a, b| compare_ranked(a, b, &self.sort_keys, &self.orderings));
        self.heap.into_iter().map(|ranked| ranked.record).collect()
    }
}

pub struct PrefixSortEncoder {
    pub threshold: usize,
    pub string_prefix_len: usize,
}

impl Default for PrefixSortEncoder {
    fn default() -> Self {
        PrefixSortEncoder {
            threshold: 64,
            string_prefix_len: 16,
        }
    }
}

impl PrefixSortEncoder {
    /// Width of the encoded value portion (max across all types).
    fn max_value_width(&self) -> usize {
        self.string_prefix_len.max(8)
    }

    /// Total width of one key slot: null_byte + type_tag + value.
    pub fn slot_width(&self) -> usize {
        2 + self.max_value_width()
    }

    /// Total entry width for K sort keys: K * slot_width + 4 (row index).
    pub fn entry_width(&self, num_keys: usize) -> usize {
        num_keys * self.slot_width() + 4
    }

    /// Key portion width (everything except the trailing row index).
    pub fn key_width(&self, num_keys: usize) -> usize {
        num_keys * self.slot_width()
    }

    /// Encode a single Value into a key slot according to `ordering`.
    pub fn encode_value(&self, value: &Value, slot: &mut [u8], ordering: Ordering) {
        let max_w = self.max_value_width();
        slot[..2 + max_w].fill(0);

        let is_nullish = matches!(value, Value::Null | Value::Missing);
        match value {
            Value::Null | Value::Missing => {
                slot[0] = if ordering.nulls_first() {
                    NULL_BYTE_NON_NULL
                } else {
                    NULL_BYTE_NULL
                };
                slot[1] = TYPE_TAG_NULL;
            }
            Value::Boolean(b) => {
                slot[0] = if ordering.nulls_first() {
                    NULL_BYTE_NULL
                } else {
                    NULL_BYTE_NON_NULL
                };
                slot[1] = TYPE_TAG_BOOL;
                encode_bool(*b, &mut slot[2..]);
            }
            Value::Int(i) => {
                slot[0] = if ordering.nulls_first() {
                    NULL_BYTE_NULL
                } else {
                    NULL_BYTE_NON_NULL
                };
                slot[1] = TYPE_TAG_INT;
                encode_number(*i as f64, &mut slot[2..]);
            }
            Value::Float(f) => {
                slot[0] = if ordering.nulls_first() {
                    NULL_BYTE_NULL
                } else {
                    NULL_BYTE_NON_NULL
                };
                slot[1] = TYPE_TAG_INT;
                encode_number(f.into_inner(), &mut slot[2..]);
            }
            Value::String(s) => {
                slot[0] = if ordering.nulls_first() {
                    NULL_BYTE_NULL
                } else {
                    NULL_BYTE_NON_NULL
                };
                slot[1] = TYPE_TAG_STRING;
                encode_string_prefix(s, &mut slot[2..], self.string_prefix_len);
            }
            Value::DateTime(dt) => {
                slot[0] = if ordering.nulls_first() {
                    NULL_BYTE_NULL
                } else {
                    NULL_BYTE_NON_NULL
                };
                slot[1] = TYPE_TAG_DATETIME;
                encode_datetime(dt, &mut slot[2..]);
            }
            Value::Host(h) => {
                slot[0] = if ordering.nulls_first() {
                    NULL_BYTE_NULL
                } else {
                    NULL_BYTE_NON_NULL
                };
                slot[1] = TYPE_TAG_HOST;
                let s = h.to_string();
                encode_string_prefix(&s, &mut slot[2..], self.string_prefix_len);
            }
            Value::HttpRequest(r) => {
                slot[0] = if ordering.nulls_first() {
                    NULL_BYTE_NULL
                } else {
                    NULL_BYTE_NON_NULL
                };
                slot[1] = TYPE_TAG_HTTP_REQUEST;
                let s = r.to_string();
                encode_string_prefix(&s, &mut slot[2..], self.string_prefix_len);
            }
            Value::Object(_) => {
                slot[0] = if ordering.nulls_first() {
                    NULL_BYTE_NULL
                } else {
                    NULL_BYTE_NON_NULL
                };
                slot[1] = TYPE_TAG_OBJECT;
            }
            Value::Array(_) => {
                slot[0] = if ordering.nulls_first() {
                    NULL_BYTE_NULL
                } else {
                    NULL_BYTE_NON_NULL
                };
                slot[1] = TYPE_TAG_ARRAY;
            }
        }

        if !is_nullish && ordering.is_descending() {
            for byte in slot[1..2 + max_w].iter_mut() {
                *byte = !*byte;
            }
        }
    }

    /// Main entry point: sort records by the given keys and orderings.
    /// Returns a VecDeque of sorted records.
    pub fn sort(&self, mut records: Vec<Record>, sort_keys: &[PathExpr], orderings: &[Ordering]) -> VecDeque<Record> {
        if records.len() <= 1 {
            return VecDeque::from(records);
        }

        if records.len() < self.threshold {
            direct_sort(&mut records, sort_keys, orderings);
            return VecDeque::from(records);
        }

        // Phase 1: Encode keys into prefix buffer
        let num_keys = sort_keys.len();
        let slot_w = self.slot_width();
        let entry_w = self.entry_width(num_keys);
        let key_w = self.key_width(num_keys);
        let n = records.len();

        let mut buffer = vec![0u8; n * entry_w];

        for (i, record) in records.iter().enumerate().take(n) {
            let entry_offset = i * entry_w;
            for (k, key) in sort_keys.iter().enumerate() {
                let slot_offset = entry_offset + k * slot_w;
                let val_owned;
                let val = match record.get_ref(key) {
                    Some(v) => v,
                    None => {
                        val_owned = record.get(key);
                        &val_owned
                    }
                };
                let ordering = orderings.get(k).copied().unwrap_or(Ordering::Asc);
                self.encode_value(val, &mut buffer[slot_offset..slot_offset + slot_w], ordering);
            }
            // Write row index as u32 big-endian
            let idx_offset = entry_offset + key_w;
            buffer[idx_offset..idx_offset + 4].copy_from_slice(&(i as u32).to_be_bytes());
        }

        // Phase 2: Sort index array
        let mut indices: Vec<usize> = (0..n).collect();
        indices.sort_unstable_by(|&a, &b| {
            let a_off = a * entry_w;
            let b_off = b * entry_w;
            // Resolve each prefix collision before consulting the next key:
            // a long string or subsecond timestamp can still decide ordering.
            for (k, key) in sort_keys.iter().enumerate() {
                let a_slot = &buffer[a_off + k * slot_w..a_off + (k + 1) * slot_w];
                let b_slot = &buffer[b_off + k * slot_w..b_off + (k + 1) * slot_w];
                let encoded_order = a_slot.cmp(b_slot);
                if !encoded_order.is_eq() {
                    return encoded_order;
                }
                let direction = orderings.get(k).copied().unwrap_or(Ordering::Asc);
                let null_marker = if direction.nulls_first() {
                    NULL_BYTE_NON_NULL
                } else {
                    NULL_BYTE_NULL
                };
                if a_slot[0] == null_marker {
                    // Both values are NULL/MISSING, so they tie completely.
                    continue;
                }
                let descending = direction.is_descending();
                let mut tag = a_slot[1];
                if descending {
                    tag = !tag;
                }
                if tag == TYPE_TAG_INT {
                    // `encode_number` is monotone everywhere (H1) and exact on the open interior
                    // `(-2^53, +2^53)` (`prefixKey64_exact_interior` in `lean/Logq/ValueIEEE.lean`).
                    // Equal numeric prefix keys with `|x| >= 2^53`, `±inf`, or `NaN` can represent
                    // distinct `i64` values or `i64::MAX` vs `2^63`, so resolve via `compare_records`.
                    let mut raw = u64::from_be_bytes(a_slot[2..10].try_into().unwrap());
                    if descending {
                        raw = !raw;
                    }
                    if raw > PREFIX_NEG_2P53 && raw < PREFIX_POS_2P53 {
                        continue;
                    }
                } else if !matches!(
                    tag,
                    TYPE_TAG_STRING | TYPE_TAG_DATETIME | TYPE_TAG_HOST | TYPE_TAG_HTTP_REQUEST
                ) {
                    // Boolean, nullish, and empty-payload encodings are complete.
                    continue;
                }
                let full_order = compare_records(&records[a], &records[b], std::slice::from_ref(key), &[direction]);
                if !full_order.is_eq() {
                    return full_order;
                }
            }
            // The row index makes equal keys stable even with unstable sorting.
            a.cmp(&b)
        });

        // Phase 3: Reorder records
        let mut opt_records: Vec<Option<Record>> = records.into_iter().map(Some).collect();
        let mut result = VecDeque::with_capacity(n);
        for &idx in &indices {
            let row_idx = u32::from_be_bytes(
                buffer[idx * entry_w + key_w..idx * entry_w + key_w + 4]
                    .try_into()
                    .unwrap(),
            ) as usize;
            result.push_back(opt_records[row_idx].take().unwrap());
        }

        result
    }
}

#[cfg(test)]
#[path = "prefix_sort_tests.rs"]
mod tests;
