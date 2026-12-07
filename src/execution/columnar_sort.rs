//! Columnar full sort for `ORDER BY` without LIMIT.
//!
//! Input batches are retained as they arrive (dense and typed) instead of being exploded into
//! one `Value` per cell. Every row gets one fixed-width entry of `u64` words: per sort key an
//! optional type-tag word and an order-preserving payload (exact integer or binary64 keys,
//! big-endian string prefixes), then the row's position `(batch, row)`. Entries compare word by
//! word with the position last, so equal keys keep input order even under an unstable parallel
//! sort: any sorted permutation of the position-tagged rows is the stable sort
//! (`map_fst_eq_stableSort` in `lean/Logq/Sort.lean`).
//!
//! A key whose prefix cannot decide — a string longer than its prefix or containing NUL, numbers
//! at or beyond ±2^53 in a column mixing Int and Float, sub-microsecond timestamps — is compared
//! through the retained columns with `compare_values` before the next key is consulted, exactly
//! as `PrefixSortEncoder` does (`prefixSort_eq_stableSort`). Output batches are gathered from the
//! retained columns in sorted order on demand.

use crate::common::types::Value;
use crate::execution::batch::{BatchToRowAdapter, ColumnBatch, ColumnValueRef, TypedColumn};
use crate::execution::memory::estimate_batch;
use crate::execution::prefix_sort::{
    PREFIX_NEG_2P53, PREFIX_POS_2P53, TYPE_TAG_ARRAY, TYPE_TAG_BOOL, TYPE_TAG_DATETIME, TYPE_TAG_HOST,
    TYPE_TAG_HTTP_REQUEST, TYPE_TAG_INT, TYPE_TAG_OBJECT, TYPE_TAG_STRING, compare_value_with_str_ordered,
    compare_values_ordered, number_prefix_key,
};
use crate::execution::sort_spill::{encode_value, put_len, put_string};
use crate::execution::types::Ordering;
use crate::simd::bitmap::Bitmap;
use crate::simd::padded_vec::PaddedVecBuilder;
use crate::simd::selection::SelectionVector;
use rayon::prelude::*;
use std::cmp::Ordering as CmpOrdering;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};

/// Entries are at most this many words, the row position included.
const MAX_ENTRY_WORDS: usize = 8;
/// A string key keeps at most this many 8-byte prefix words.
const MAX_STRING_WORDS: usize = 4;
/// Below this many rows one thread sorts faster than a pool starts.
const PARALLEL_MIN_ROWS: usize = 1 << 15;
/// NULL and MISSING are one class after every value (`type_rank` in `prefix_sort.rs`).
const TAG_NULLISH: u8 = u8::MAX;
const SIGN: u64 = 1 << 63;

/// One `ORDER BY` key resolved against the batch schema; `column` is `None` for a key that is
/// not an output column, which ties every row.
#[derive(Clone, Copy, Debug)]
pub(crate) struct SortKey {
    pub(crate) column: Option<usize>,
    pub(crate) ordering: Ordering,
}

const SEEN_INT: u8 = 1 << 0;
const SEEN_FLOAT: u8 = 1 << 1;
const SEEN_BOOL: u8 = 1 << 2;
const SEEN_STRING: u8 = 1 << 3;
const SEEN_DATETIME: u8 = 1 << 4;
/// Host, HttpRequest, Object or Array: several type classes, always tagged.
const SEEN_OTHER: u8 = 1 << 5;

/// What a sort key's column has held so far; decides the entry layout.
#[derive(Clone, Copy, Debug, Default)]
struct KeyStats {
    seen: u8,
    nullable: bool,
    max_len: usize,
}

impl KeyStats {
    fn observe(&mut self, column: &TypedColumn, len: usize) {
        if len == 0 {
            return;
        }
        if !column.all_present(len) {
            self.nullable = true;
        }
        match column {
            TypedColumn::Int64 { .. } => self.seen |= SEEN_INT,
            TypedColumn::Float64 { .. } => self.seen |= SEEN_FLOAT,
            TypedColumn::Boolean { .. } => self.seen |= SEEN_BOOL,
            TypedColumn::DateTime { .. } => self.seen |= SEEN_DATETIME,
            TypedColumn::Utf8 { offsets, .. } => {
                self.seen |= SEEN_STRING;
                let longest = offsets[..=len].windows(2).map(|pair| pair[1] - pair[0]).max();
                self.max_len = self.max_len.max(longest.unwrap_or(0) as usize);
            }
            TypedColumn::DictUtf8 { dict_offsets, .. } => {
                self.seen |= SEEN_STRING;
                let longest = dict_offsets.windows(2).map(|pair| pair[1] - pair[0]).max();
                self.max_len = self.max_len.max(longest.unwrap_or(0) as usize);
            }
            TypedColumn::Mixed { data, null, missing } => {
                for (row, value) in data.iter().enumerate().take(len) {
                    if !missing.is_set(row) || !null.is_set(row) {
                        continue;
                    }
                    match value {
                        Value::Int(_) => self.seen |= SEEN_INT,
                        Value::Float(_) => self.seen |= SEEN_FLOAT,
                        Value::Boolean(_) => self.seen |= SEEN_BOOL,
                        Value::String(text) => {
                            self.seen |= SEEN_STRING;
                            self.max_len = self.max_len.max(text.len());
                        }
                        Value::DateTime(_) => self.seen |= SEEN_DATETIME,
                        Value::Host(_) | Value::HttpRequest(_) => {
                            // Compared by their text; the prefix is never trusted (see `value_key`).
                            self.seen |= SEEN_OTHER | SEEN_STRING;
                            self.max_len = self.max_len.max(MAX_STRING_WORDS * 8);
                        }
                        Value::Object(_) | Value::Array(_) => self.seen |= SEEN_OTHER,
                        Value::Null | Value::Missing => self.nullable = true,
                    }
                }
            }
        }
    }
}

/// How numbers of one key are encoded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum NumberMode {
    /// Only integers: the sign-flipped `i64`, exact for every value.
    Int,
    /// Only floats: the binary64 total-order key, exact for every value.
    Float,
    /// Both: the binary64 key of `i64 as f64` and of the float, exact strictly inside ±2^53.
    Mixed,
}

#[derive(Clone, Copy, Debug)]
struct KeyLayout {
    column: usize,
    ordering: Ordering,
    /// A leading type-tag word: the column holds NULL/MISSING or more than one type class.
    tagged: bool,
    payload_words: usize,
    number: NumberMode,
    /// First word of this key's slot in an entry.
    offset: usize,
    /// False for a key that did not fit into the entry; it is compared through the columns.
    encoded: bool,
}

impl KeyLayout {
    fn words(&self) -> usize {
        self.tagged as usize + self.payload_words
    }
}

#[derive(Clone, Debug)]
struct Layout {
    keys: Vec<KeyLayout>,
    /// Entry width in words, the position word included.
    words: usize,
}

fn plan_layout(keys: &[SortKey], stats: &[KeyStats]) -> Layout {
    let mut planned = Vec::with_capacity(keys.len());
    let mut offset = 0;
    let mut fits = true;
    for (key, stats) in keys.iter().zip(stats) {
        let Some(column) = key.column else {
            continue;
        };
        let numeric = stats.seen & (SEEN_INT | SEEN_FLOAT) != 0;
        let classes =
            numeric as u32 + (stats.seen & (SEEN_BOOL | SEEN_STRING | SEEN_DATETIME | SEEN_OTHER)).count_ones();
        let tagged = stats.nullable || classes != 1 || stats.seen & SEEN_OTHER != 0;
        let payload_words = if stats.seen & SEEN_STRING != 0 {
            stats.max_len.div_ceil(8).clamp(1, MAX_STRING_WORDS)
        } else if stats.seen & (SEEN_INT | SEEN_FLOAT | SEEN_BOOL | SEEN_DATETIME) != 0 {
            1
        } else {
            0
        };
        let number = if stats.seen & SEEN_FLOAT == 0 {
            NumberMode::Int
        } else if stats.seen & SEEN_INT == 0 {
            NumberMode::Float
        } else {
            NumberMode::Mixed
        };
        let mut layout = KeyLayout {
            column,
            ordering: key.ordering,
            tagged,
            payload_words,
            number,
            offset,
            encoded: false,
        };
        // Once a key does not fit, later keys stay out as well: they are only consulted after a
        // full comparison of this one, so their prefixes would rarely be read.
        fits = fits && offset + layout.words() < MAX_ENTRY_WORDS;
        if fits {
            layout.encoded = true;
            offset += layout.words();
        }
        planned.push(layout);
    }
    Layout {
        keys: planned,
        words: offset + 1,
    }
}

#[inline]
fn pack_position(batch: usize, row: usize) -> u64 {
    ((batch as u64) << 32) | row as u64
}

#[inline]
fn unpack_position(position: u64) -> (usize, usize) {
    ((position >> 32) as usize, (position & u32::MAX as u64) as usize)
}

#[inline]
fn put<const N: usize>(entry: &mut [u64; N], key: &KeyLayout, tag: u8, payload: &[u64; MAX_STRING_WORDS]) {
    let flip = if key.ordering.is_descending() { u64::MAX } else { 0 };
    let mut at = key.offset;
    if key.tagged {
        entry[at] = if tag == TAG_NULLISH {
            if key.ordering.nulls_first() { 0 } else { u64::MAX }
        } else {
            (tag as u64 ^ flip) & 0xFF
        };
        at += 1;
    }
    if tag == TAG_NULLISH {
        for slot in entry[at..at + key.payload_words].iter_mut() {
            *slot = 0;
        }
    } else {
        for (slot, word) in entry[at..at + key.payload_words].iter_mut().zip(payload) {
            *slot = word ^ flip;
        }
    }
}

#[inline]
fn one(word: u64) -> [u64; MAX_STRING_WORDS] {
    let mut payload = [0; MAX_STRING_WORDS];
    payload[0] = word;
    payload
}

#[inline]
fn number_word(mode: NumberMode, value: f64, exact: &mut bool) -> u64 {
    let key = number_prefix_key(value);
    if mode == NumberMode::Mixed && !(key > PREFIX_NEG_2P53 && key < PREFIX_POS_2P53) {
        *exact = false;
    }
    key
}

#[inline]
fn int_word(mode: NumberMode, value: i64, exact: &mut bool) -> u64 {
    match mode {
        NumberMode::Int => value as u64 ^ SIGN,
        _ => number_word(mode, value as f64, exact),
    }
}

/// The first `words * 8` bytes of the string, zero-padded. Exact when nothing was cut off and
/// the zero padding cannot be mistaken for content.
#[inline]
fn string_payload(bytes: &[u8], words: usize, exact: &mut bool) -> [u64; MAX_STRING_WORDS] {
    let width = words * 8;
    let take = bytes.len().min(width);
    let mut buffer = [0u8; MAX_STRING_WORDS * 8];
    buffer[..take].copy_from_slice(&bytes[..take]);
    if bytes.len() > width || buffer[..take].contains(&0) {
        *exact = false;
    }
    let mut payload = [0; MAX_STRING_WORDS];
    for (word, chunk) in payload.iter_mut().zip(buffer.chunks_exact(8)).take(words) {
        *word = u64::from_be_bytes(chunk.try_into().unwrap());
    }
    payload
}

/// Column bytes become strings through `from_utf8_lossy`; encode what a comparison would see.
#[inline]
fn column_string_payload(bytes: &[u8], words: usize, exact: &mut bool) -> [u64; MAX_STRING_WORDS] {
    if bytes.is_ascii() || std::str::from_utf8(bytes).is_ok() {
        string_payload(bytes, words, exact)
    } else {
        string_payload(String::from_utf8_lossy(bytes).as_bytes(), words, exact)
    }
}

fn value_key(value: &Value, key: &KeyLayout, exact: &mut bool) -> (u8, [u64; MAX_STRING_WORDS]) {
    match value {
        Value::Null | Value::Missing => (TAG_NULLISH, [0; MAX_STRING_WORDS]),
        Value::Boolean(value) => (TYPE_TAG_BOOL, one(*value as u64)),
        Value::Int(value) => (TYPE_TAG_INT, one(int_word(key.number, *value, exact))),
        Value::Float(value) => (TYPE_TAG_INT, one(number_word(key.number, value.into_inner(), exact))),
        Value::String(text) => (
            TYPE_TAG_STRING,
            string_payload(text.as_bytes(), key.payload_words, exact),
        ),
        Value::DateTime(value) => {
            // Typed timestamp columns hold microseconds; keep one encoding for both.
            if value.timestamp_subsec_nanos() % 1000 != 0 {
                *exact = false;
            }
            (TYPE_TAG_DATETIME, one(value.timestamp_micros() as u64 ^ SIGN))
        }
        Value::Host(value) => {
            *exact = false;
            (
                TYPE_TAG_HOST,
                string_payload(value.to_string().as_bytes(), key.payload_words, &mut false),
            )
        }
        Value::HttpRequest(value) => {
            *exact = false;
            (
                TYPE_TAG_HTTP_REQUEST,
                string_payload(value.to_string().as_bytes(), key.payload_words, &mut false),
            )
        }
        // Values of one complex type are a tie.
        Value::Object(_) => (TYPE_TAG_OBJECT, [0; MAX_STRING_WORDS]),
        Value::Array(_) => (TYPE_TAG_ARRAY, [0; MAX_STRING_WORDS]),
    }
}

/// Writes one key of every row of a batch into its entries. Returns false when some prefix may
/// tie where the values differ.
fn encode_column<const N: usize>(entries: &mut [[u64; N]], column: &TypedColumn, key: &KeyLayout) -> bool {
    const NULLISH: [u64; MAX_STRING_WORDS] = [0; MAX_STRING_WORDS];
    let mut exact = true;
    // An untagged key was never NULL or MISSING, so its validity bitmaps need no reading.
    let absent = |null: &Bitmap, missing: &Bitmap, row: usize| key.tagged && !(missing.is_set(row) && null.is_set(row));
    match column {
        TypedColumn::Int64 { data, null, missing } => {
            for (row, entry) in entries.iter_mut().enumerate() {
                if absent(null, missing, row) {
                    put(entry, key, TAG_NULLISH, &NULLISH);
                } else {
                    put(
                        entry,
                        key,
                        TYPE_TAG_INT,
                        &one(int_word(key.number, data[row], &mut exact)),
                    );
                }
            }
        }
        TypedColumn::Float64 { data, null, missing } => {
            for (row, entry) in entries.iter_mut().enumerate() {
                if absent(null, missing, row) {
                    put(entry, key, TAG_NULLISH, &NULLISH);
                } else {
                    put(
                        entry,
                        key,
                        TYPE_TAG_INT,
                        &one(number_word(key.number, data[row], &mut exact)),
                    );
                }
            }
        }
        TypedColumn::Boolean { data, null, missing } => {
            for (row, entry) in entries.iter_mut().enumerate() {
                if absent(null, missing, row) {
                    put(entry, key, TAG_NULLISH, &NULLISH);
                } else {
                    put(entry, key, TYPE_TAG_BOOL, &one(data.is_set(row) as u64));
                }
            }
        }
        TypedColumn::DateTime { data, null, missing } => {
            for (row, entry) in entries.iter_mut().enumerate() {
                if absent(null, missing, row) {
                    put(entry, key, TAG_NULLISH, &NULLISH);
                } else {
                    put(entry, key, TYPE_TAG_DATETIME, &one(data[row] as u64 ^ SIGN));
                }
            }
        }
        TypedColumn::Utf8 {
            data,
            offsets,
            null,
            missing,
        } => {
            for (row, entry) in entries.iter_mut().enumerate() {
                if absent(null, missing, row) {
                    put(entry, key, TAG_NULLISH, &NULLISH);
                } else {
                    let bytes = &data[offsets[row] as usize..offsets[row + 1] as usize];
                    put(
                        entry,
                        key,
                        TYPE_TAG_STRING,
                        &column_string_payload(bytes, key.payload_words, &mut exact),
                    );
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
            for (row, entry) in entries.iter_mut().enumerate() {
                if absent(null, missing, row) {
                    put(entry, key, TAG_NULLISH, &NULLISH);
                } else {
                    let code = codes[row] as usize;
                    let bytes = &dict_data[dict_offsets[code] as usize..dict_offsets[code + 1] as usize];
                    put(
                        entry,
                        key,
                        TYPE_TAG_STRING,
                        &column_string_payload(bytes, key.payload_words, &mut exact),
                    );
                }
            }
        }
        TypedColumn::Mixed { data, null, missing } => {
            for (row, entry) in entries.iter_mut().enumerate() {
                if !missing.is_set(row) || !null.is_set(row) {
                    put(entry, key, TAG_NULLISH, &NULLISH);
                } else {
                    let (tag, payload) = value_key(&data[row], key, &mut exact);
                    put(entry, key, tag, &payload);
                }
            }
        }
    }
    exact
}

fn value_of<'a>(cell: &'a ColumnValueRef<'a>) -> Option<&'a Value> {
    match cell {
        ColumnValueRef::Owned(value) => Some(value),
        ColumnValueRef::Borrowed(value) => Some(value),
        ColumnValueRef::Utf8(_) => None,
    }
}

/// `compare_values_ordered` on two column cells without copying strings out of their columns.
fn compare_cells_ordered(left: &ColumnValueRef<'_>, right: &ColumnValueRef<'_>, ordering: Ordering) -> CmpOrdering {
    match (left, right) {
        (ColumnValueRef::Utf8(left), ColumnValueRef::Utf8(right)) => {
            let ord = left.as_ref().cmp(right.as_ref());
            if ordering.is_descending() { ord.reverse() } else { ord }
        }
        (ColumnValueRef::Utf8(left), right) => {
            compare_value_with_str_ordered(value_of(right).unwrap(), left, ordering).reverse()
        }
        (left, ColumnValueRef::Utf8(right)) => compare_value_with_str_ordered(value_of(left).unwrap(), right, ordering),
        (left, right) => compare_values_ordered(value_of(left).unwrap(), value_of(right).unwrap(), ordering),
    }
}

const KIND_INT: u8 = 1 << 0;
const KIND_FLOAT: u8 = 1 << 1;
const KIND_BOOL: u8 = 1 << 2;
const KIND_STRING: u8 = 1 << 3;
const KIND_DATETIME: u8 = 1 << 4;
const KIND_MIXED: u8 = 1 << 5;

fn column_kind(column: &TypedColumn) -> u8 {
    match column {
        TypedColumn::Int64 { .. } => KIND_INT,
        TypedColumn::Float64 { .. } => KIND_FLOAT,
        TypedColumn::Boolean { .. } => KIND_BOOL,
        TypedColumn::Utf8 { .. } | TypedColumn::DictUtf8 { .. } => KIND_STRING,
        TypedColumn::DateTime { .. } => KIND_DATETIME,
        TypedColumn::Mixed { .. } => KIND_MIXED,
    }
}

/// The rows retained for one sort, in arrival order.
pub(crate) struct RowStore {
    keys: Vec<SortKey>,
    batches: Vec<ColumnBatch>,
    rows: usize,
    batch_bytes: usize,
    stats: Vec<KeyStats>,
    /// Per output column, the encodings its batches arrived in.
    kinds: Vec<u8>,
}

impl RowStore {
    pub(crate) fn new(keys: Vec<SortKey>, columns: usize) -> Self {
        Self {
            stats: vec![KeyStats::default(); keys.len()],
            keys,
            batches: Vec::new(),
            rows: 0,
            batch_bytes: 0,
            kinds: vec![0; columns],
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.rows == 0
    }

    pub(crate) fn rows(&self) -> usize {
        self.rows
    }

    /// The first `rows` rows of a dense batch, and the rest if any.
    pub(crate) fn split(batch: ColumnBatch, rows: usize) -> (ColumnBatch, Option<ColumnBatch>) {
        if rows >= batch.len {
            return (batch, None);
        }
        let part = |range: std::ops::Range<usize>| {
            let indices: Vec<u32> = range.map(|row| row as u32).collect();
            ColumnBatch {
                columns: batch.columns.iter().map(|column| column.gather(&indices)).collect(),
                names: batch.names.clone(),
                selection: SelectionVector::All,
                len: indices.len(),
            }
        };
        (part(0..rows), Some(part(rows..batch.len)))
    }

    /// Appends the row at `position` to `out` as a spilled `Vec<Value>` row
    /// (`SpillRow for Vec<Value>`), without building the values of typed cells.
    pub(crate) fn encode_row(&self, position: u64, out: &mut Vec<u8>) {
        let (batch, row) = unpack_position(position);
        let columns = &self.batches[batch].columns;
        put_len(out, columns.len());
        for column in columns {
            match column.value_ref(row) {
                ColumnValueRef::Utf8(text) => put_string(out, &text),
                ColumnValueRef::Owned(value) => encode_value(&value, out),
                ColumnValueRef::Borrowed(value) => encode_value(value, out),
            }
        }
    }

    /// Drops inactive rows so that positions index retained rows only.
    pub(crate) fn compact(batch: ColumnBatch) -> ColumnBatch {
        let SelectionVector::Bitmap(bitmap) = &batch.selection else {
            return batch;
        };
        let indices: Vec<u32> = (0..batch.len as u32)
            .filter(|&row| bitmap.is_set(row as usize))
            .collect();
        if indices.len() == batch.len {
            return ColumnBatch {
                selection: SelectionVector::All,
                ..batch
            };
        }
        ColumnBatch {
            columns: batch.columns.iter().map(|column| column.gather(&indices)).collect(),
            names: batch.names,
            selection: SelectionVector::All,
            len: indices.len(),
        }
    }

    /// Estimated bytes of everything retained, sort scratch included.
    pub(crate) fn retained_bytes(&self) -> usize {
        self.batch_bytes
            .saturating_add(self.rows.saturating_mul(self.scratch_bytes_per_row()))
    }

    fn scratch_bytes_per_row(&self) -> usize {
        // One entry and one output-order word per row.
        (plan_layout(&self.keys, &self.stats).words + 1) * std::mem::size_of::<u64>()
    }

    /// Retains a dense batch (see [`RowStore::compact`]) and returns its estimated bytes.
    pub(crate) fn push(&mut self, batch: ColumnBatch) -> usize {
        debug_assert!(matches!(batch.selection, SelectionVector::All));
        if batch.len == 0 {
            return 0;
        }
        for (key, stats) in self.keys.iter().zip(&mut self.stats) {
            if let Some(column) = key.column {
                stats.observe(&batch.columns[column], batch.len);
            }
        }
        for (kind, column) in self.kinds.iter_mut().zip(&batch.columns) {
            *kind |= column_kind(column);
        }
        let bytes = estimate_batch(&batch);
        self.rows += batch.len;
        self.batch_bytes = self.batch_bytes.saturating_add(bytes);
        self.batches.push(batch);
        bytes
    }

    /// Positions of all retained rows in `ORDER BY` order, ties in arrival order.
    pub(crate) fn sorted_order(&self, threads: usize) -> Vec<u64> {
        let layout = plan_layout(&self.keys, &self.stats);
        match layout.words {
            2 => self.sort_entries::<2>(&layout, threads),
            3 => self.sort_entries::<3>(&layout, threads),
            4 => self.sort_entries::<4>(&layout, threads),
            5 => self.sort_entries::<5>(&layout, threads),
            6 => self.sort_entries::<6>(&layout, threads),
            7 => self.sort_entries::<7>(&layout, threads),
            8 => self.sort_entries::<8>(&layout, threads),
            // No key names an output column: every row ties, so the order is arrival order.
            _ => self
                .batches
                .iter()
                .enumerate()
                .flat_map(|(batch, columns)| (0..columns.len).map(move |row| pack_position(batch, row)))
                .collect(),
        }
    }

    fn sort_entries<const N: usize>(&self, layout: &Layout, threads: usize) -> Vec<u64> {
        debug_assert_eq!(layout.words, N);
        let pool = (threads > 1 && self.rows >= PARALLEL_MIN_ROWS)
            .then(|| rayon::ThreadPoolBuilder::new().num_threads(threads).build().ok())
            .flatten();

        let mut entries = vec![[0u64; N]; self.rows];
        let inexact: Vec<AtomicBool> = layout.keys.iter().map(|_| AtomicBool::new(false)).collect();
        let mut jobs = Vec::with_capacity(self.batches.len());
        let mut rest = entries.as_mut_slice();
        for (index, batch) in self.batches.iter().enumerate() {
            let (head, tail) = rest.split_at_mut(batch.len);
            jobs.push((index, batch, head));
            rest = tail;
        }
        let encode = |(index, batch, entries): (usize, &ColumnBatch, &mut [[u64; N]])| {
            for (row, entry) in entries.iter_mut().enumerate() {
                entry[N - 1] = pack_position(index, row);
            }
            for (key, inexact) in layout.keys.iter().zip(&inexact) {
                if key.encoded && !encode_column(entries, &batch.columns[key.column], key) {
                    inexact.store(true, AtomicOrdering::Relaxed);
                }
            }
        };
        match &pool {
            Some(pool) => pool.install(|| jobs.into_par_iter().for_each(encode)),
            None => jobs.into_iter().for_each(encode),
        }

        let inexact: Vec<bool> = inexact.into_iter().map(AtomicBool::into_inner).collect();
        let prefixes_decide = layout
            .keys
            .iter()
            .zip(&inexact)
            .all(|(key, inexact)| key.encoded && !inexact);
        if prefixes_decide {
            // Whole entries compare as their words: every key prefix, then the position.
            match &pool {
                Some(pool) => pool.install(|| entries.par_sort_unstable()),
                None => entries.sort_unstable(),
            }
        } else {
            let compare = |left: &[u64; N], right: &[u64; N]| self.compare_entries(layout, &inexact, left, right);
            match &pool {
                Some(pool) => pool.install(|| entries.par_sort_unstable_by(compare)),
                None => entries.sort_unstable_by(compare),
            }
        }
        entries.iter().map(|entry| entry[N - 1]).collect()
    }

    /// Each key in turn: its prefix words, then — where equal prefixes do not prove equal values —
    /// the values themselves; finally the position, which makes the order total and stable.
    fn compare_entries<const N: usize>(
        &self,
        layout: &Layout,
        inexact: &[bool],
        left: &[u64; N],
        right: &[u64; N],
    ) -> CmpOrdering {
        for (key, inexact) in layout.keys.iter().zip(inexact) {
            if key.encoded {
                let slot = key.offset..key.offset + key.words();
                let order = left[slot.clone()].cmp(&right[slot]);
                if order.is_ne() {
                    return order;
                }
                if !inexact {
                    continue;
                }
            }
            let order = self.compare_key(key.column, left[N - 1], right[N - 1], key.ordering);
            if order.is_ne() {
                return order;
            }
        }
        left[N - 1].cmp(&right[N - 1])
    }

    /// `compare_values_ordered` of one column at two positions.
    pub(crate) fn compare_key(&self, column: usize, left: u64, right: u64, ordering: Ordering) -> CmpOrdering {
        let (left_batch, left_row) = unpack_position(left);
        let (right_batch, right_row) = unpack_position(right);
        compare_cells_ordered(
            &self.batches[left_batch].columns[column].value_ref(left_row),
            &self.batches[right_batch].columns[column].value_ref(right_row),
            ordering,
        )
    }

    /// Builds one output batch holding the rows at `positions`, in that order. A column whose
    /// batches all arrived in one typed encoding stays typed; others become `Mixed`, whose
    /// values are moved out of the store — so every position may be gathered only once.
    pub(crate) fn gather(&mut self, positions: &[u64], names: &[String]) -> ColumnBatch {
        let len = positions.len();
        let columns = (0..self.kinds.len())
            .map(|column| match self.gather_typed(column, positions) {
                Some(typed) => typed,
                // NULL and MISSING live in the values, as the row adapter reports them.
                None => TypedColumn::Mixed {
                    data: positions
                        .iter()
                        .map(|&position| self.take_value(column, position))
                        .collect(),
                    null: Bitmap::all_set(len),
                    missing: Bitmap::all_set(len),
                },
            })
            .collect();
        ColumnBatch {
            columns,
            names: names.to_vec(),
            selection: SelectionVector::All,
            len,
        }
    }

    /// [`RowStore::gather`] for a store shared between threads: dynamic values are cloned
    /// instead of moved, so positions may be gathered concurrently.
    pub(crate) fn gather_shared(&self, positions: &[u64], names: &[String]) -> ColumnBatch {
        let len = positions.len();
        let columns = (0..self.kinds.len())
            .map(|column| match self.gather_typed(column, positions) {
                Some(typed) => typed,
                None => TypedColumn::Mixed {
                    data: positions
                        .iter()
                        .map(|&position| {
                            let (batch, row) = unpack_position(position);
                            BatchToRowAdapter::extract_value(&self.batches[batch].columns[column], row)
                        })
                        .collect(),
                    null: Bitmap::all_set(len),
                    missing: Bitmap::all_set(len),
                },
            })
            .collect();
        ColumnBatch {
            columns,
            names: names.to_vec(),
            selection: SelectionVector::All,
            len,
        }
    }

    /// Moves a dynamic value out of the store; typed cells are read as the row adapter would.
    fn take_value(&mut self, column: usize, position: u64) -> Value {
        let (batch, row) = unpack_position(position);
        match &mut self.batches[batch].columns[column] {
            TypedColumn::Mixed { data, null, missing } => {
                if !missing.is_set(row) {
                    Value::Missing
                } else if !null.is_set(row) {
                    Value::Null
                } else {
                    std::mem::replace(&mut data[row], Value::Missing)
                }
            }
            typed => BatchToRowAdapter::extract_value(typed, row),
        }
    }

    /// The column at `positions` in its typed encoding, or `None` for a column that is dynamic
    /// or arrived in more than one encoding.
    fn gather_typed(&self, column: usize, positions: &[u64]) -> Option<TypedColumn> {
        let len = positions.len();
        if !matches!(
            self.kinds[column],
            KIND_INT | KIND_FLOAT | KIND_DATETIME | KIND_BOOL | KIND_STRING
        ) {
            return None;
        }
        let mut out_null = Bitmap::all_set(len);
        let mut out_missing = Bitmap::all_set(len);
        macro_rules! validity {
            ($null:expr, $missing:expr, $row:expr, $index:expr) => {
                if !$null.is_set($row) {
                    out_null.unset($index);
                }
                if !$missing.is_set($row) {
                    out_missing.unset($index);
                }
            };
        }
        let source = |position: u64| {
            let (batch, row) = unpack_position(position);
            (&self.batches[batch].columns[column], row)
        };
        Some(match self.kinds[column] {
            KIND_INT => {
                let mut out = PaddedVecBuilder::with_capacity(len);
                for (index, &position) in positions.iter().enumerate() {
                    let (TypedColumn::Int64 { data, null, missing }, row) = source(position) else {
                        unreachable!("column kinds are tracked per batch")
                    };
                    out.push(data[row]);
                    validity!(null, missing, row, index);
                }
                TypedColumn::Int64 {
                    data: out.seal(),
                    null: out_null,
                    missing: out_missing,
                }
            }
            KIND_FLOAT => {
                let mut out = PaddedVecBuilder::with_capacity(len);
                for (index, &position) in positions.iter().enumerate() {
                    let (TypedColumn::Float64 { data, null, missing }, row) = source(position) else {
                        unreachable!("column kinds are tracked per batch")
                    };
                    out.push(data[row]);
                    validity!(null, missing, row, index);
                }
                TypedColumn::Float64 {
                    data: out.seal(),
                    null: out_null,
                    missing: out_missing,
                }
            }
            KIND_DATETIME => {
                let mut out = PaddedVecBuilder::with_capacity(len);
                for (index, &position) in positions.iter().enumerate() {
                    let (TypedColumn::DateTime { data, null, missing }, row) = source(position) else {
                        unreachable!("column kinds are tracked per batch")
                    };
                    out.push(data[row]);
                    validity!(null, missing, row, index);
                }
                TypedColumn::DateTime {
                    data: out.seal(),
                    null: out_null,
                    missing: out_missing,
                }
            }
            KIND_BOOL => {
                let mut out = Bitmap::all_unset(len);
                for (index, &position) in positions.iter().enumerate() {
                    let (TypedColumn::Boolean { data, null, missing }, row) = source(position) else {
                        unreachable!("column kinds are tracked per batch")
                    };
                    if data.is_set(row) {
                        out.set(index);
                    }
                    validity!(null, missing, row, index);
                }
                TypedColumn::Boolean {
                    data: out,
                    null: out_null,
                    missing: out_missing,
                }
            }
            KIND_STRING => {
                let mut out = PaddedVecBuilder::with_capacity(len * 16);
                let mut out_offsets = PaddedVecBuilder::with_capacity(len + 1);
                out_offsets.push(0u32);
                for (index, &position) in positions.iter().enumerate() {
                    match source(position) {
                        (
                            TypedColumn::Utf8 {
                                data,
                                offsets,
                                null,
                                missing,
                            },
                            row,
                        ) => {
                            validity!(null, missing, row, index);
                            if null.is_set(row) && missing.is_set(row) {
                                out.extend_from_slice(&data[offsets[row] as usize..offsets[row + 1] as usize]);
                            }
                        }
                        (
                            TypedColumn::DictUtf8 {
                                dict_data,
                                dict_offsets,
                                codes,
                                null,
                                missing,
                            },
                            row,
                        ) => {
                            validity!(null, missing, row, index);
                            if null.is_set(row) && missing.is_set(row) {
                                let code = codes[row] as usize;
                                out.extend_from_slice(
                                    &dict_data[dict_offsets[code] as usize..dict_offsets[code + 1] as usize],
                                );
                            }
                        }
                        _ => unreachable!("column kinds are tracked per batch"),
                    }
                    out_offsets.push(out.len() as u32);
                }
                TypedColumn::Utf8 {
                    data: out.seal(),
                    offsets: out_offsets.seal(),
                    null: out_null,
                    missing: out_missing,
                }
            }
            _ => unreachable!("dynamic columns returned above"),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::types::{Host, HttpRequest};
    use crate::simd::padded_vec::PaddedVec;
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

    fn random_value(rng: &mut Rng, family: u64) -> Value {
        const TWO_53: i64 = 1 << 53;
        let strings = [
            "",
            "a",
            "a\u{0}",
            "a\u{0}b",
            "alpha",
            "alphabet",
            "β",
            "2026-07-11T00:00:00.000Z",
            "2026-07-11T00:00:00.001Z",
            "a-shared-prefix-that-is-much-longer-than-thirty-two-bytes-1",
            "a-shared-prefix-that-is-much-longer-than-thirty-two-bytes-2",
        ];
        let ints = [
            0,
            1,
            -1,
            7,
            TWO_53,
            TWO_53 + 1,
            TWO_53 - 1,
            -TWO_53,
            -TWO_53 - 1,
            i64::MAX,
            i64::MAX - 1,
            i64::MIN,
        ];
        let floats = [
            0.0,
            -0.0,
            1.0,
            1.5,
            -1.0,
            7.0,
            TWO_53 as f64,
            -(TWO_53 as f64),
            9_223_372_036_854_775_808.0,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::NAN,
        ];
        match family {
            0 => Value::Int(ints[rng.below(ints.len() as u64) as usize]),
            1 => Value::Float(OrderedFloat(floats[rng.below(floats.len() as u64) as usize])),
            2 => Value::String(strings[rng.below(strings.len() as u64) as usize].into()),
            3 => Value::Boolean(rng.below(2) == 0),
            4 => Value::Null,
            5 => Value::Missing,
            6 => {
                let nanos = [0, 1, 999, 1000, 500_000_000][rng.below(5) as usize];
                Value::DateTime(
                    chrono::DateTime::from_timestamp(rng.below(3) as i64 - 1, nanos)
                        .unwrap()
                        .fixed_offset(),
                )
            }
            7 => Value::Host(Box::new(Host {
                hostname: [
                    "a",
                    "b",
                    "a-host-name-longer-than-the-prefix-words-0",
                    "a-host-name-longer-than-the-prefix-words-1",
                ][rng.below(4) as usize]
                    .into(),
                port: rng.below(3) as u16,
            })),
            8 => Value::HttpRequest(Box::new(HttpRequest {
                http_method: ["GET", "POST"][rng.below(2) as usize],
                url_raw: format!("http://example.com/{}", rng.below(3)),
                http_version: "HTTP/1.1",
            })),
            9 => Value::Object(Box::default()),
            _ => Value::Array(vec![Value::Int(rng.below(3) as i64)]),
        }
    }

    /// A column of `values`, in the tightest encoding the values allow unless `mixed`.
    fn column(values: &[Value], mixed: bool) -> TypedColumn {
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
        let present = || {
            values
                .iter()
                .filter(|value| !matches!(value, Value::Null | Value::Missing))
        };
        if !mixed && present().all(|value| matches!(value, Value::Int(_))) {
            let data = values
                .iter()
                .map(|value| if let Value::Int(value) = value { *value } else { 0 })
                .collect();
            return TypedColumn::Int64 {
                data: PaddedVec::from_vec(data),
                null,
                missing,
            };
        }
        if !mixed && present().all(|value| matches!(value, Value::Float(_))) {
            let data = values
                .iter()
                .map(|value| {
                    if let Value::Float(value) = value {
                        value.into_inner()
                    } else {
                        0.0
                    }
                })
                .collect();
            return TypedColumn::Float64 {
                data: PaddedVec::from_vec(data),
                null,
                missing,
            };
        }
        if !mixed && present().all(|value| matches!(value, Value::Boolean(_))) {
            let mut data = Bitmap::all_unset(len);
            for (row, value) in values.iter().enumerate() {
                if matches!(value, Value::Boolean(true)) {
                    data.set(row);
                }
            }
            return TypedColumn::Boolean { data, null, missing };
        }
        if !mixed && present().all(|value| matches!(value, Value::String(_))) {
            let mut data = Vec::new();
            let mut offsets = vec![0u32];
            for value in values {
                if let Value::String(text) = value {
                    data.extend_from_slice(text.as_bytes());
                }
                offsets.push(data.len() as u32);
            }
            return TypedColumn::Utf8 {
                data: PaddedVec::from_vec(data),
                offsets: PaddedVec::from_vec(offsets),
                null,
                missing,
            };
        }
        TypedColumn::Mixed {
            data: values.to_vec(),
            null: Bitmap::all_set(len),
            missing: Bitmap::all_set(len),
        }
    }

    fn compare_rows(left: &[Value], right: &[Value], keys: &[SortKey]) -> CmpOrdering {
        for key in keys {
            let Some(column) = key.column else { continue };
            let order = compare_values_ordered(&left[column], &right[column], key.ordering);
            if order.is_ne() {
                return order;
            }
        }
        CmpOrdering::Equal
    }

    /// Bit-exact equality: `Value`'s own equality ties `-0.0` with `0.0` and `1` with `1.0`.
    fn same_bits(left: &Value, right: &Value) -> bool {
        match (left, right) {
            (Value::Float(left), Value::Float(right)) => left.to_bits() == right.to_bits(),
            (Value::Int(left), Value::Int(right)) => left == right,
            (Value::Int(_), _) | (_, Value::Int(_)) | (Value::Float(_), _) | (_, Value::Float(_)) => false,
            (Value::Null, Value::Null) | (Value::Missing, Value::Missing) => true,
            (Value::Null | Value::Missing, _) | (_, Value::Null | Value::Missing) => false,
            (left, right) => left == right,
        }
    }

    /// Sorts random tables through the store and through `slice::sort_by` with
    /// `compare_values`, and compares every cell: the store returns the stable sort.
    #[test]
    fn sorted_order_and_gather_equal_the_stable_sort_of_the_rows() {
        let mut rng = Rng(42);
        for round in 0..300 {
            let column_count = 1 + rng.below(4) as usize;
            // Each column draws from a few value families, so some columns are homogeneous
            // (typed, untagged) and others mix types, NULL and MISSING.
            let families: Vec<Vec<u64>> = (0..column_count)
                .map(|_| {
                    let count = 1 + rng.below(4);
                    (0..count).map(|_| rng.below(11)).collect()
                })
                .collect();
            let key_count = 1 + rng.below(12) as usize;
            let all_orderings = [
                Ordering::Asc,
                Ordering::Desc,
                Ordering::AscNullsFirst,
                Ordering::DescNullsLast,
            ];
            let keys: Vec<SortKey> = (0..key_count)
                .map(|_| SortKey {
                    column: (rng.below(8) != 0).then(|| rng.below(column_count as u64) as usize),
                    ordering: all_orderings[rng.below(4) as usize],
                })
                .collect();
            let names: Vec<String> = (0..column_count).map(|index| format!("c{index}")).collect();
            let mut store = RowStore::new(keys.clone(), column_count);
            let mut rows: Vec<Vec<Value>> = Vec::new();
            for _ in 0..1 + rng.below(6) {
                let len = rng.below(40) as usize;
                let batch_rows: Vec<Vec<Value>> = (0..len)
                    .map(|_| {
                        families
                            .iter()
                            .map(|families| {
                                let family = families[rng.below(families.len() as u64) as usize];
                                random_value(&mut rng, family)
                            })
                            .collect()
                    })
                    .collect();
                // Half of the batches carry a selection, to exercise compaction.
                let selected: Vec<bool> = (0..len).map(|_| rng.below(4) != 0).collect();
                let select = rng.below(2) == 0;
                let columns = (0..column_count)
                    .map(|index| {
                        let values: Vec<Value> = batch_rows.iter().map(|row| row[index].clone()).collect();
                        column(&values, rng.below(3) == 0)
                    })
                    .collect();
                let selection = if select {
                    let mut bitmap = Bitmap::all_unset(len);
                    for (row, &active) in selected.iter().enumerate() {
                        if active {
                            bitmap.set(row);
                        }
                    }
                    SelectionVector::Bitmap(bitmap)
                } else {
                    SelectionVector::All
                };
                for (row, values) in batch_rows.into_iter().enumerate() {
                    if !select || selected[row] {
                        rows.push(values);
                    }
                }
                store.push(RowStore::compact(ColumnBatch {
                    columns,
                    names: names.clone(),
                    selection,
                    len,
                }));
            }
            assert_eq!(store.rows(), rows.len());

            let mut expected = rows.clone();
            expected.sort_by(|left, right| compare_rows(left, right, &keys));

            let order = store.sorted_order(1);
            assert_eq!(order.len(), rows.len());
            let mut actual: Vec<Vec<Value>> = Vec::new();
            for chunk in order.chunks(17) {
                let batch = store.gather(chunk, &names);
                assert_eq!(batch.len, chunk.len());
                for row in 0..batch.len {
                    actual.push(
                        batch
                            .columns
                            .iter()
                            .map(|column| BatchToRowAdapter::extract_value(column, row))
                            .collect(),
                    );
                }
            }
            for (index, (actual, expected)) in actual.iter().zip(&expected).enumerate() {
                assert!(
                    actual.len() == expected.len()
                        && actual.iter().zip(expected).all(|(left, right)| same_bits(left, right)),
                    "round {round}, row {index}: {actual:?} != {expected:?} (keys {keys:?})"
                );
            }
        }
    }

    /// Enough rows for the thread pool: the parallel sort returns the sequential order, with
    /// and without the comparator that falls back to the columns.
    #[test]
    fn parallel_sort_returns_the_sequential_order() {
        for long_strings in [false, true] {
            let mut rng = Rng(7);
            let keys = vec![
                SortKey {
                    column: Some(0),
                    ordering: Ordering::Desc,
                },
                SortKey {
                    column: Some(1),
                    ordering: Ordering::Asc,
                },
            ];
            let mut store = RowStore::new(keys.clone(), 2);
            let mut rows: Vec<Vec<Value>> = Vec::new();
            while rows.len() < PARALLEL_MIN_ROWS + 5000 {
                let len = 1 + rng.below(1024) as usize;
                let batch_rows: Vec<Vec<Value>> = (0..len)
                    .map(|_| {
                        let text = if long_strings {
                            format!("{}{}", "shared".repeat(8), rng.below(50))
                        } else {
                            format!("s{}", rng.below(50))
                        };
                        vec![Value::Int(rng.below(40) as i64), Value::String(text.into())]
                    })
                    .collect();
                store.push(ColumnBatch {
                    columns: (0..2)
                        .map(|index| {
                            column(
                                &batch_rows.iter().map(|row| row[index].clone()).collect::<Vec<_>>(),
                                false,
                            )
                        })
                        .collect(),
                    names: vec!["i".into(), "s".into()],
                    selection: SelectionVector::All,
                    len,
                });
                rows.extend(batch_rows);
            }
            let sequential = store.sorted_order(1);
            assert_eq!(store.sorted_order(4), sequential, "long strings: {long_strings}");

            let mut expected: Vec<usize> = (0..rows.len()).collect();
            expected.sort_by(|&left, &right| compare_rows(&rows[left], &rows[right], &keys));
            let mut starts = vec![0usize];
            for batch in &store.batches {
                starts.push(starts.last().unwrap() + batch.len);
            }
            let actual: Vec<usize> = sequential
                .iter()
                .map(|&position| {
                    let (batch, row) = unpack_position(position);
                    starts[batch] + row
                })
                .collect();
            assert_eq!(actual, expected, "long strings: {long_strings}");
        }
    }

    #[test]
    fn homogeneous_keys_need_no_tag_and_wide_strings_get_wide_prefixes() {
        let ints = column(&[Value::Int(3), Value::Int(1)], false);
        let stamps = column(
            &[
                Value::String("2026-07-11T00:00:00.137Z".into()),
                Value::String("2026-07-11T00:00:00.000Z".into()),
            ],
            false,
        );
        let mut store = RowStore::new(
            vec![
                SortKey {
                    column: Some(0),
                    ordering: Ordering::Asc,
                },
                SortKey {
                    column: Some(1),
                    ordering: Ordering::Desc,
                },
            ],
            2,
        );
        store.push(ColumnBatch {
            columns: vec![ints, stamps],
            names: vec!["i".into(), "t".into()],
            selection: SelectionVector::All,
            len: 2,
        });
        let layout = plan_layout(&store.keys, &store.stats);
        // One integer word, three words for the 24-byte timestamps, one position word.
        assert_eq!(layout.words, 5);
        assert!(layout.keys.iter().all(|key| key.encoded && !key.tagged));
        assert_eq!(layout.keys[0].number, NumberMode::Int);
        assert_eq!(layout.keys[1].payload_words, 3);
        assert_eq!(store.sorted_order(1), vec![pack_position(0, 1), pack_position(0, 0)]);
    }

    #[test]
    fn keys_beyond_the_entry_width_are_compared_through_the_columns() {
        let long = |tail: &str| Value::String(format!("{}{tail}", "p".repeat(40)).into());
        let rows = [
            [long("b"), long("b"), Value::Int(2)],
            [long("b"), long("a"), Value::Int(1)],
            [long("a"), long("z"), Value::Int(0)],
            [long("b"), long("a"), Value::Int(0)],
        ];
        let keys: Vec<SortKey> = (0..3)
            .map(|column| SortKey {
                column: Some(column),
                ordering: Ordering::Asc,
            })
            .collect();
        let mut store = RowStore::new(keys, 3);
        store.push(ColumnBatch {
            columns: (0..3)
                .map(|index| column(&rows.iter().map(|row| row[index].clone()).collect::<Vec<_>>(), false))
                .collect(),
            names: vec!["a".into(), "b".into(), "c".into()],
            selection: SelectionVector::All,
            len: rows.len(),
        });
        let layout = plan_layout(&store.keys, &store.stats);
        // Two keys of four prefix words would need nine words with the position.
        assert_eq!(
            layout.keys.iter().map(|key| key.encoded).collect::<Vec<_>>(),
            [true, false, false]
        );
        let order: Vec<_> = store
            .sorted_order(1)
            .into_iter()
            .map(|position| position as usize)
            .collect();
        assert_eq!(order, [2, 3, 1, 0]);
    }
}
