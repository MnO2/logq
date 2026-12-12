//! Bounded top-N over column batches (`ORDER BY … LIMIT k` with single-name sort keys).
//!
//! [`ColumnTopN`] keeps at most `k` rows in a max-heap whose root is the worst row held. A
//! candidate's sort keys are compared in place against the root's — typed cells, strings
//! borrowed from their column — and only a row that beats the root is copied out of its batch.
//! Every row carries its input position `(chunk, row)`; rows that tie on every key are ordered
//! by position, so the result is the first `k` rows of the stable sort of the input
//! (`topN_eq_take` in `lean/Logq/Sort.lean`).
//!
//! Because the position orders ties and not the order rows arrive in, one heap can take the
//! chunks of a parallel scan that one worker happens to claim, and the candidates of several
//! heaps merge by `(keys, position)` into the sequential answer (`topN_worker_heaps`).

use crate::common::types::Value;
use crate::execution::batch::{BATCH_SIZE, ColumnBatch, ColumnValueRef, TypedColumn};
use crate::execution::columnar_sort::SortKey;
use crate::execution::memory::{MemoryReservation, estimate_values};
use crate::execution::prefix_sort::{compare_value_with_str_ordered, compare_values_ordered};
use crate::execution::types::{Ordering, StreamError, StreamResult};
use crate::simd::bitmap::Bitmap;
use crate::simd::selection::SelectionVector;
use std::cmp::Ordering as CmpOrdering;

/// A row's place in the input: the chunk (morsel) it was read in and its index there. Pairs
/// compare lexicographically, which is input order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct RowPosition {
    pub(crate) chunk: u64,
    pub(crate) row: u64,
}

/// One retained row: every output column's value, and where it came from.
#[derive(Debug)]
pub(crate) struct HeldRow {
    pub(crate) values: Vec<Value>,
    pub(crate) position: RowPosition,
    bytes: usize,
}

impl HeldRow {
    /// Clone only the sort-key column values (leaving non-key columns as `Value::Missing`)
    /// so a running spill cutoff retains minimal memory.
    fn clone_keys_only(&self, keys: &[SortKey]) -> Self {
        let mut values = vec![Value::Missing; self.values.len()];
        for key in keys {
            if let Some(col) = key.column {
                if col < self.values.len() {
                    values[col] = self.values[col].clone();
                }
            }
        }
        Self {
            values,
            position: self.position,
            bytes: 0,
        }
    }
}

/// The bounded heap. Keys are output columns (`SortKey::column`); a key that is not an output
/// column is MISSING on every row and ties them all.
pub(crate) struct ColumnTopN {
    limit: usize,
    keys: Vec<SortKey>,
    heap: Vec<HeldRow>,
    /// Tightest upper-bound cutoff learned from a full (`len == limit`) spill so later batches
    /// keep rejecting worse rows in place instead of re-filling and spilling repeatedly.
    cutoff: Option<HeldRow>,
    retained_bytes: usize,
    peak_rows: usize,
}

/// `compare_values_ordered(cell, value, ordering)` for the cell at `row` of `column`,
/// without building strings.
fn compare_cell(column: &TypedColumn, row: usize, value: &Value, ordering: Ordering) -> CmpOrdering {
    match column {
        TypedColumn::Int64 { data, null, missing } if missing.is_set(row) && null.is_set(row) => match value {
            Value::Int(other) => {
                let ord = data[row].cmp(other);
                if ordering.is_descending() { ord.reverse() } else { ord }
            }
            _ => compare_values_ordered(&Value::Int(data[row]), value, ordering),
        },
        TypedColumn::Float64 { data, null, missing } if missing.is_set(row) && null.is_set(row) => {
            compare_values_ordered(&Value::Float(ordered_float::OrderedFloat(data[row])), value, ordering)
        }
        _ => match column.value_ref(row) {
            ColumnValueRef::Utf8(text) => compare_value_with_str_ordered(value, &text, ordering).reverse(),
            ColumnValueRef::Owned(cell) => compare_values_ordered(&cell, value, ordering),
            ColumnValueRef::Borrowed(cell) => compare_values_ordered(cell, value, ordering),
        },
    }
}

impl ColumnTopN {
    pub(crate) fn new(limit: usize, keys: Vec<SortKey>) -> Self {
        Self {
            limit,
            keys,
            // LIMIT is user-controlled: allocate as rows are retained.
            heap: Vec::new(),
            cutoff: None,
            retained_bytes: 0,
            peak_rows: 0,
        }
    }

    /// The estimated bytes of the retained rows and the heap's slots.
    pub(crate) fn retained_bytes(&self) -> usize {
        self.retained_bytes
            .saturating_add(self.heap.capacity() * std::mem::size_of::<HeldRow>())
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.heap.is_empty()
    }

    /// Drain all currently retained rows in sorted `(keys, position)` order and reset the heap.
    /// If the heap had reached `limit` rows, retains the `limit`-th row's sort keys as a running
    /// cutoff so subsequent rows worse than that spilled run are rejected in place.
    pub(crate) fn drain_sorted(&mut self) -> Vec<HeldRow> {
        let mut rows = std::mem::take(&mut self.heap);
        self.retained_bytes = 0;
        let keys = &self.keys;
        rows.sort_unstable_by(|left, right| Self::compare_rows(keys, left, right));
        if self.limit > 0 && rows.len() >= self.limit {
            let candidate = &rows[self.limit - 1];
            let tighter = self
                .cutoff
                .as_ref()
                .is_none_or(|prev| Self::compare_rows(&self.keys, candidate, prev).is_lt());
            if tighter {
                self.cutoff = Some(candidate.clone_keys_only(&self.keys));
            }
        }
        rows
    }

    /// The most rows held at once (at most the limit).
    #[cfg(test)]
    pub(crate) fn peak_rows(&self) -> usize {
        self.peak_rows
    }

    /// `(keys, position)` order of two held rows; `Greater` is worse.
    pub(crate) fn compare_rows(keys: &[SortKey], left: &HeldRow, right: &HeldRow) -> CmpOrdering {
        for key in keys {
            let Some(column) = key.column else { continue };
            let order = compare_values_ordered(&left.values[column], &right.values[column], key.ordering);
            if order.is_ne() {
                return order;
            }
        }
        left.position.cmp(&right.position)
    }

    /// Whether the row at `row` of `batch`, at `position`, sorts before `bound`.
    fn beats_held(&self, bound: &HeldRow, batch: &ColumnBatch, row: usize, position: RowPosition) -> bool {
        for key in &self.keys {
            let Some(column) = key.column else { continue };
            let order = compare_cell(&batch.columns[column], row, &bound.values[column], key.ordering);
            if order.is_ne() {
                return order.is_lt();
            }
        }
        position < bound.position
    }

    /// Whether the row at `row` of `batch`, at `position`, sorts before the worst row held.
    fn beats_root(&self, batch: &ColumnBatch, row: usize, position: RowPosition) -> bool {
        self.beats_held(&self.heap[0], batch, row, position)
    }

    /// Offer every active row of `batch`; row `i` is at `(chunk, first_row + i)`. Admitted rows
    /// are moved out of `batch` via `take_value`, leaving placeholders behind. `memory` is
    /// updated to [`Self::retained_bytes`] on each admission.
    #[cfg(test)]
    pub(crate) fn push_batch(
        &mut self,
        chunk: u64,
        first_row: u64,
        batch: &mut ColumnBatch,
        memory: &mut MemoryReservation,
    ) -> StreamResult<()> {
        if self
            .push_batch_or_spill_at(chunk, first_row, batch, memory, false)?
            .is_some()
        {
            return Err(StreamError::MemoryBudgetExceeded);
        }
        Ok(())
    }

    /// Offer every active row of `batch`. When `allow_spill` is true and growing `memory` exceeds
    /// the budget after admitting `row`, returns `Ok(Some(row + 1))` (with rows `0..=row` already
    /// held in the heap and rows `row + 1..batch.len` untouched in `batch`) so the caller can
    /// spill the heap and continue into external merge sort without losing or duplicating rows.
    #[cfg(test)]
    pub(crate) fn push_batch_or_spill_at(
        &mut self,
        chunk: u64,
        first_row: u64,
        batch: &mut ColumnBatch,
        memory: &mut MemoryReservation,
        allow_spill: bool,
    ) -> StreamResult<Option<usize>> {
        self.push_batch_from_or_spill_at(chunk, first_row, batch, 0, memory, allow_spill, None)
    }

    /// Like [`Self::push_batch_or_spill_at`], starting from `start_row` and also returning
    /// `Ok(Some(row + 1))` once `retained_bytes` reaches `soft_cap` (when `allow_spill` is true).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn push_batch_from_or_spill_at(
        &mut self,
        chunk: u64,
        first_row: u64,
        batch: &mut ColumnBatch,
        start_row: usize,
        memory: &mut MemoryReservation,
        allow_spill: bool,
        soft_cap: Option<usize>,
    ) -> StreamResult<Option<usize>> {
        if self.limit == 0 {
            return Ok(None);
        }
        let track = memory.is_enabled();
        for row in start_row..batch.len {
            if !batch.selection.is_active(row, batch.len) {
                continue;
            }
            let position = RowPosition {
                chunk,
                row: first_row + row as u64,
            };
            if let Some(ref cutoff) = self.cutoff {
                if !self.beats_held(cutoff, batch, row, position) {
                    continue;
                }
            }
            let full = self.heap.len() >= self.limit;
            if full && !self.beats_root(batch, row, position) {
                continue;
            }
            let values: Vec<Value> = batch.columns.iter_mut().map(|column| column.take_value(row)).collect();
            let bytes = std::mem::size_of::<HeldRow>().saturating_add(estimate_values(&values));
            let held = HeldRow {
                values,
                position,
                bytes,
            };
            if full {
                self.retained_bytes = self.retained_bytes.saturating_sub(self.heap[0].bytes);
                self.heap[0] = held;
                self.sift_down(0);
            } else {
                self.heap.push(held);
                self.sift_up(self.heap.len() - 1);
                self.peak_rows = self.peak_rows.max(self.heap.len());
            }
            self.retained_bytes = self.retained_bytes.saturating_add(bytes);
            let current_bytes = self.retained_bytes();
            if track {
                match memory.resize(current_bytes) {
                    Ok(()) => {
                        if allow_spill && soft_cap.is_some_and(|cap| current_bytes >= cap) {
                            return Ok(Some(row + 1));
                        }
                    }
                    Err(StreamError::MemoryBudgetExceeded) if allow_spill => {
                        return Ok(Some(row + 1));
                    }
                    Err(err) => return Err(err),
                }
            }
        }
        Ok(None)
    }

    fn sift_up(&mut self, mut index: usize) {
        while index > 0 {
            let parent = (index - 1) / 2;
            if Self::compare_rows(&self.keys, &self.heap[index], &self.heap[parent]).is_le() {
                break;
            }
            self.heap.swap(index, parent);
            index = parent;
        }
    }

    fn sift_down(&mut self, mut index: usize) {
        loop {
            let left = 2 * index + 1;
            if left >= self.heap.len() {
                break;
            }
            let right = left + 1;
            let mut larger = left;
            if right < self.heap.len() && Self::compare_rows(&self.keys, &self.heap[right], &self.heap[left]).is_gt() {
                larger = right;
            }
            if Self::compare_rows(&self.keys, &self.heap[larger], &self.heap[index]).is_le() {
                break;
            }
            self.heap.swap(index, larger);
            index = larger;
        }
    }

    /// The held rows, best first.
    pub(crate) fn finish(self) -> Vec<HeldRow> {
        let keys = self.keys;
        let mut rows = self.heap;
        rows.sort_unstable_by(|left, right| Self::compare_rows(&keys, left, right));
        rows
    }

    /// The first `limit` rows of several heaps' candidates, by `(keys, position)`: the top-N
    /// of the union of their inputs when the positions are distinct.
    pub(crate) fn merge(limit: usize, keys: &[SortKey], parts: Vec<Vec<HeldRow>>) -> Vec<HeldRow> {
        let mut rows: Vec<HeldRow> = parts.into_iter().flatten().collect();
        rows.sort_unstable_by(|left, right| Self::compare_rows(keys, left, right));
        rows.truncate(limit);
        rows
    }
}

impl crate::execution::sort_spill::SpillRow for HeldRow {
    fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.position.chunk.to_le_bytes());
        out.extend_from_slice(&self.position.row.to_le_bytes());
        self.values.encode(out);
    }

    fn decode(reader: &mut crate::execution::sort_spill::RunReader) -> std::io::Result<Self> {
        let chunk = u64::from_le_bytes(reader.fixed()?);
        let row = u64::from_le_bytes(reader.fixed()?);
        let values = Vec::<Value>::decode(reader)?;
        let bytes = std::mem::size_of::<HeldRow>().saturating_add(estimate_values(&values));
        Ok(HeldRow {
            values,
            position: RowPosition { chunk, row },
            bytes,
        })
    }
}

/// What `rows` are charged while they are held: their values and their slots.
pub(crate) fn held_bytes(rows: &[HeldRow]) -> usize {
    rows.iter()
        .map(|row| row.bytes.saturating_add(std::mem::size_of::<HeldRow>()))
        .sum()
}

/// The next batch of a top-N's held rows. They are cut into batches as they are asked for and
/// stay charged as rows, so a result that fits the budget never needs room for a second copy of
/// itself as columns.
pub(crate) fn next_held_batch(rows: &mut std::vec::IntoIter<HeldRow>, names: &[String]) -> Option<ColumnBatch> {
    let chunk: Vec<HeldRow> = rows.by_ref().take(BATCH_SIZE).collect();
    (!chunk.is_empty()).then(|| held_rows_to_batch(chunk, names))
}

/// The rows' values as one output batch. A name that several columns share holds its last
/// column's value in each of them, as a row (`Record`) holds one value per name.
pub(crate) fn held_rows_to_batch(rows: Vec<HeldRow>, names: &[String]) -> ColumnBatch {
    let source: Vec<usize> = names
        .iter()
        .enumerate()
        .map(|(index, name)| names.iter().rposition(|other| other == name).unwrap_or(index))
        .collect();
    let len = rows.len();
    let mut columns = vec![Vec::with_capacity(len); names.len()];
    for row in rows {
        let mut values = row.values;
        values.resize(names.len(), Value::Missing);
        for (index, &from) in source.iter().enumerate() {
            if from != index {
                columns[index].push(values[from].clone());
            }
        }
        for (index, value) in values.into_iter().enumerate().take(names.len()) {
            if source[index] == index {
                columns[index].push(value);
            }
        }
    }
    ColumnBatch {
        columns: columns
            .into_iter()
            .map(|data| TypedColumn::Mixed {
                data,
                null: Bitmap::all_set(len),
                missing: Bitmap::all_set(len),
            })
            .collect(),
        names: names.to_vec(),
        selection: SelectionVector::All,
        len,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution::json_batch_scan::typed_column;
    use crate::execution::memory::MemoryTracker;
    use ordered_float::OrderedFloat;

    /// SplitMix64.
    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^ (z >> 31)
        }

        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }
    }

    /// Few distinct values per family, so keys tie often; Int/Float spellings of one number,
    /// `-0.0`, NULL and MISSING tie with each other as `compare_values` says.
    fn random_value(rng: &mut Rng, family: u64) -> Value {
        match (family, rng.below(10)) {
            (_, 0) => Value::Null,
            (_, 1) => Value::Missing,
            (0, _) => Value::Int(rng.below(5) as i64 - 2),
            (1, _) => Value::Float(OrderedFloat([-0.0, 0.0, 1.0, 1.5, -2.0][rng.below(5) as usize])),
            (2, _) => Value::String(["", "a", "ab", "β", "b"][rng.below(5) as usize].into()),
            (3, choice) if choice % 2 == 0 => Value::Int(rng.below(3) as i64),
            (3, _) => Value::Float(OrderedFloat(rng.below(3) as f64)),
            _ => Value::Boolean(rng.below(2) == 0),
        }
    }

    /// A column of `values`, typed where `typed_column` can, else Mixed.
    fn column(values: Vec<Value>, typed: bool) -> TypedColumn {
        if typed {
            typed_column(values)
        } else {
            let len = values.len();
            let mut null = Bitmap::all_set(len);
            let mut missing = Bitmap::all_set(len);
            for (row, value) in values.iter().enumerate() {
                match value {
                    Value::Null => null.unset(row),
                    Value::Missing => missing.unset(row),
                    _ => {}
                }
            }
            TypedColumn::Mixed {
                data: values,
                null,
                missing,
            }
        }
    }

    fn reference(rows: &[(Vec<Value>, RowPosition)], keys: &[SortKey], limit: usize) -> Vec<RowPosition> {
        let mut sorted: Vec<&(Vec<Value>, RowPosition)> = rows.iter().collect();
        // Stable sort by the keys alone: ties keep input order.
        sorted.sort_by(|left, right| {
            for key in keys {
                let Some(column) = key.column else { continue };
                let order = compare_values_ordered(&left.0[column], &right.0[column], key.ordering);
                if order.is_ne() {
                    return order;
                }
            }
            CmpOrdering::Equal
        });
        sorted.into_iter().take(limit).map(|row| row.1).collect()
    }

    /// Random chunks of random batches, pushed into one heap and into several heaps that each
    /// take an arbitrary subset of the chunks (in increasing order, as scan workers claim
    /// them): both return the first `limit` rows of the stable sort, positions and values.
    #[test]
    fn heaps_and_their_merge_return_the_stable_sort_prefix() {
        let mut rng = Rng(7);
        let all_orderings = [
            Ordering::Asc,
            Ordering::Desc,
            Ordering::AscNullsFirst,
            Ordering::DescNullsLast,
        ];
        for case in 0..300 {
            let families = [rng.below(5), rng.below(5), rng.below(5)];
            let keys: Vec<SortKey> = (0..1 + rng.below(3) as usize)
                .map(|_| SortKey {
                    column: if rng.below(8) == 0 {
                        None
                    } else {
                        Some(rng.below(3) as usize)
                    },
                    ordering: all_orderings[rng.below(4) as usize],
                })
                .collect();
            let limit = [0, 1, 2, 5, 17, 64, 1000][rng.below(7) as usize];
            let mut input = Vec::new();
            let mut chunks = Vec::new();
            for chunk in 0..1 + rng.below(6) {
                let mut batches = Vec::new();
                let mut first_row = 0u64;
                for _ in 0..1 + rng.below(3) {
                    let len = rng.below(40) as usize;
                    let rows: Vec<Vec<Value>> = (0..len)
                        .map(|_| families.iter().map(|&family| random_value(&mut rng, family)).collect())
                        .collect();
                    let mut active = Bitmap::all_set(len);
                    for (row, values) in rows.iter().enumerate() {
                        if rng.below(5) == 0 {
                            active.unset(row);
                        } else {
                            let position = RowPosition {
                                chunk,
                                row: first_row + row as u64,
                            };
                            input.push((values.clone(), position));
                        }
                    }
                    let typed = rng.below(2) == 0;
                    batches.push((first_row, rows, active, typed));
                    first_row += len as u64;
                }
                chunks.push((chunk, batches));
            }
            let expected = reference(&input, &keys, limit);
            let values_at = |position: RowPosition| input.iter().find(|row| row.1 == position).unwrap().0.clone();

            let mut memory = MemoryReservation::new(MemoryTracker::default());
            let mut one = ColumnTopN::new(limit, keys.clone());
            let mut workers: Vec<ColumnTopN> = (0..3).map(|_| ColumnTopN::new(limit, keys.clone())).collect();
            let batch = |rows: &[Vec<Value>], active: &Bitmap, typed: bool| ColumnBatch {
                columns: (0..3)
                    .map(|index| column(rows.iter().map(|row| row[index].clone()).collect(), typed))
                    .collect(),
                names: vec!["a".into(), "b".into(), "c".into()],
                selection: SelectionVector::Bitmap(active.clone()),
                len: rows.len(),
            };
            for (chunk, batches) in &chunks {
                let worker = rng.below(3) as usize;
                for (first_row, rows, active, typed) in batches {
                    one.push_batch(*chunk, *first_row, &mut batch(rows, active, *typed), &mut memory)
                        .unwrap();
                    workers[worker]
                        .push_batch(*chunk, *first_row, &mut batch(rows, active, *typed), &mut memory)
                        .unwrap();
                }
            }
            assert!(one.peak_rows() <= limit);
            let single = one.finish();
            let merged = ColumnTopN::merge(limit, &keys, workers.into_iter().map(ColumnTopN::finish).collect());
            for (name, rows) in [("one heap", single), ("merged heaps", merged)] {
                let positions: Vec<RowPosition> = rows.iter().map(|row| row.position).collect();
                assert_eq!(positions, expected, "case {case}: {name}, keys {keys:?}, limit {limit}");
                for row in rows {
                    let want = values_at(row.position);
                    assert_eq!(row.values.len(), want.len());
                    for (got, want) in row.values.iter().zip(&want) {
                        // Typed columns keep the value; `-0.0` and `0.0` must stay apart.
                        assert!(
                            got == want && format!("{got:?}") == format!("{want:?}"),
                            "case {case}: {got:?} != {want:?}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn a_budget_fails_when_a_retained_row_does_not_fit() {
        let tracker = MemoryTracker::new(Some(64));
        let mut memory = MemoryReservation::new(tracker);
        let mut heap = ColumnTopN::new(
            2,
            vec![SortKey {
                column: Some(0),
                ordering: Ordering::Asc,
            }],
        );
        let mut batch = ColumnBatch {
            columns: vec![column(vec![Value::String("a fairly long string value".into())], false)],
            names: vec!["s".into()],
            selection: SelectionVector::All,
            len: 1,
        };
        assert!(heap.push_batch(0, 0, &mut batch, &mut memory).is_err());
    }
}
