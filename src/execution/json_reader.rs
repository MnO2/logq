//! Decode JSON rows directly into logq values, retaining only required object paths.
//!
//! Discarded values still use `deserialize_any`, rather than `IgnoredAny`, so
//! numeric range checks, string decoding and nesting limits match full decoding.
//! Root keys find their fields through a [`KeyResolver`], which usually confirms the
//! previous row's key order instead of hashing every key.
//!
//! Most lines are decoded by the hand-written scanner in
//! [`json_tokenizer`](super::json_tokenizer), which replicates serde_json's
//! semantics exactly for everything it accepts and validates ignored values in
//! full. Whenever it bails, the serde_json path below re-runs the whole line
//! and decides, so every error keeps serde_json's message and position.

use crate::common::types::{Value, Variables};
use crate::execution::field_analysis::{JsonFieldProjection, JsonProjection, JsonTarget};
use crate::execution::json_column_builder::JsonColumnBuilder;
use ordered_float::OrderedFloat;
use serde::de::{DeserializeSeed, Deserializer, MapAccess, SeqAccess, Visitor};
use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt;

/// Object positions whose keys a [`KeyResolver`] remembers; later positions use the map.
const MAX_PREDICTED_KEYS: usize = 256;
/// Longer keys are not remembered and always use the map. With `MAX_PREDICTED_KEYS`,
/// this bounds the remembered key text at 16 KiB per reader, whatever the input.
const PREDICTED_KEY_BYTES: usize = 64;

/// Resolves the root keys of successive objects from one input to field indexes.
///
/// Log records almost always repeat one key order. Each key is therefore compared with
/// the key at the same position in the previous object, and one byte-string comparison
/// confirms the field it had, or that it was not wanted. Only a different key is hashed,
/// with hashbrown's fast default hasher. A remembered key keeps the answer the map gave
/// for it, so a stale prediction costs a lookup, never a wrong field.
#[derive(Debug)]
pub(crate) struct KeyResolver {
    fields: hashbrown::HashMap<Box<[u8]>, usize>,
    /// The last key seen at each position, in slots of `PREDICTED_KEY_BYTES` bytes.
    keys: Vec<u8>,
    /// For each position, the remembered key's length (`usize::MAX` when the key was too
    /// long to remember), its field, and whether the key bytes are pure unescaped JSON ASCII
    /// (`0x20..0x80` excluding `"` and `\`), allowing direct raw-quote matching in the scanner.
    predictions: Vec<(usize, Option<usize>, bool)>,
    #[cfg(test)]
    misses: usize,
}

impl KeyResolver {
    /// Field `i` is `names[i]`; a repeated name keeps its first index.
    pub(crate) fn new<S: AsRef<str>>(names: &[S]) -> Self {
        let mut fields = hashbrown::HashMap::with_capacity(names.len());
        for (index, name) in names.iter().enumerate() {
            fields.entry(name.as_ref().as_bytes().into()).or_insert(index);
        }
        Self {
            fields,
            keys: Vec::new(),
            predictions: Vec::new(),
            #[cfg(test)]
            misses: 0,
        }
    }

    /// The field of `key`, the key at `position` (counting from zero) in its
    /// object. Keys are compared as the decoded key text's bytes, which is
    /// the string comparison it always was; the fast path hands pure-ASCII
    /// spans here without making a `&str` of them first.
    ///
    /// A resolver without fields (`count(*)`) still remembers its keys, as `None`: the window
    /// scanner confirms a remembered key against the raw input and so skips decoding it.
    #[inline]
    pub(crate) fn resolve(&mut self, position: usize, key: &[u8]) -> Option<usize> {
        if let Some(&(len, field, _)) = self.predictions.get(position) {
            let start = position * PREDICTED_KEY_BYTES;
            if len == key.len() && self.keys[start..start + len] == *key {
                return field;
            }
        }
        self.resolve_and_remember(position, key)
    }

    /// Fast raw-byte match for the predicted key at `position` directly from the JSON input
    /// starting at `pos` (opening `"`). Succeeds only when the remembered key is pure ASCII
    /// with no `"`, `\`, or control bytes and `bytes[pos..]` matches `"<key>"` verbatim,
    /// returning `(pos_after_closing_quote, resolved_field)` without calling `parse_string`
    /// or `validate_text`.
    #[inline]
    pub(crate) fn match_predicted_quoted(
        &self,
        position: usize,
        bytes: &[u8],
        pos: usize,
    ) -> Option<(usize, Option<usize>)> {
        let &(len, field, plain_ascii) = self.predictions.get(position)?;
        if !plain_ascii {
            return None;
        }
        let end = pos.checked_add(1)?.checked_add(len)?;
        if end >= bytes.len() {
            return None;
        }
        let start = position * PREDICTED_KEY_BYTES;
        if bytes[pos] == b'"' && bytes[end] == b'"' && bytes[pos + 1..end] == self.keys[start..start + len] {
            Some((end + 1, field))
        } else {
            None
        }
    }

    #[cold]
    #[inline(never)]
    fn resolve_and_remember(&mut self, position: usize, key: &[u8]) -> Option<usize> {
        #[cfg(test)]
        {
            self.misses += 1;
        }
        let field = self.fields.get(key).copied();
        // The object's earlier positions were resolved first, so at most this slot is new.
        if position < MAX_PREDICTED_KEYS && position <= self.predictions.len() {
            if position == self.predictions.len() {
                self.predictions.push((usize::MAX, None, false));
                self.keys.resize(self.keys.len() + PREDICTED_KEY_BYTES, 0);
            }
            let (len, plain_ascii) = if key.len() <= PREDICTED_KEY_BYTES {
                let start = position * PREDICTED_KEY_BYTES;
                self.keys[start..start + key.len()].copy_from_slice(key);
                let plain = key
                    .iter()
                    .all(|&b| (0x20..0x80).contains(&b) && b != b'"' && b != b'\\');
                (key.len(), plain)
            } else {
                (usize::MAX, false)
            };
            self.predictions[position] = (len, field, plain_ascii);
        }
        field
    }

    #[cfg(test)]
    fn remembered_bytes(&self) -> usize {
        self.keys.capacity() + self.predictions.capacity() * size_of::<(usize, Option<usize>, bool)>()
    }
}

/// Decodes the rows of one JSONL input for the row pipeline, retaining required paths.
#[derive(Debug)]
pub(crate) struct RecordDecoder {
    /// The root keys and the projection of each required root; `None` keeps every field.
    roots: Option<(KeyResolver, Vec<JsonFieldProjection>)>,
}

impl RecordDecoder {
    pub(crate) fn new(required_fields: Option<&JsonProjection>) -> Self {
        Self {
            roots: required_fields.map(|projection| {
                let names = projection.names();
                let fields = names.iter().map(|name| projection.fields()[name].clone()).collect();
                (KeyResolver::new(names), fields)
            }),
        }
    }

    pub(crate) fn decode(&mut self, line: &str) -> Result<Variables, serde_json::Error> {
        let fast = match &mut self.roots {
            None => crate::execution::json_tokenizer::decode_fast(line, None),
            Some((keys, fields)) => crate::execution::json_tokenizer::decode_fast(line, Some((keys, fields))),
        };
        let range_error = match fast {
            Ok(variables) => return Ok(variables),
            Err(crate::execution::json_tokenizer::FastError::NumberOutOfRange) => true,
            Err(crate::execution::json_tokenizer::FastError::Bail) => false,
        };
        let fields = match &mut self.roots {
            None => RecordFields::All,
            Some((keys, fields)) => RecordFields::Resolved(keys, fields),
        };
        let mut deserializer = serde_json::Deserializer::from_str(line);
        let variables = (&mut deserializer).deserialize_map(RecordVisitor(fields))?;
        deserializer.end()?;
        if range_error {
            return Err(serde::de::Error::custom("number out of range"));
        }
        Ok(variables)
    }
}

/// Decode one row without a previous row's key order.
#[cfg(test)]
pub(crate) fn parse_record(
    line: &str,
    required_fields: Option<&JsonProjection>,
) -> Result<Variables, serde_json::Error> {
    RecordDecoder::new(required_fields).decode(line)
}

/// Append one row directly to the requested columns without building a row map.
/// Required root names are decoded once; nested selected values remain dynamic.
#[cfg(test)]
pub(crate) fn parse_columns(
    line: &str,
    keys: &mut KeyResolver,
    columns: &mut [JsonColumnBuilder],
) -> Result<(), serde_json::Error> {
    parse_projected_columns(line, keys, columns, None)
}

/// `keys` resolves root keys to column indexes and carries the key order from row to row.
/// The scan operator now begins rows itself and parses through
/// [`parse_projected_columns_window`] and [`parse_projected_columns_framed`];
/// this line-at-a-time equivalent remains the oracle the tests pin them to.
#[cfg(test)]
pub(crate) fn parse_projected_columns(
    line: &str,
    keys: &mut KeyResolver,
    columns: &mut [JsonColumnBuilder],
    projection: Option<&[JsonFieldProjection]>,
) -> Result<(), serde_json::Error> {
    for column in columns.iter_mut() {
        column.begin_row();
    }
    parse_projected_columns_framed(line, keys, columns, projection)
}

/// Mutable per-scanner target tree pairing each flattened nested JSON object with its own
/// [`KeyResolver`] so key-order prediction (`match_predicted_quoted`) applies at every nesting
/// level.
#[derive(Debug)]
pub(crate) enum CompiledTarget {
    Direct {
        col_idx: usize,
        projection: JsonFieldProjection,
    },
    Nested {
        leaf_start: usize,
        leaf_end: usize,
        keys: KeyResolver,
        children: Vec<CompiledTarget>,
    },
}

impl CompiledTarget {
    pub(crate) fn from_target(target: &JsonTarget) -> Self {
        match target {
            JsonTarget::Direct { col_idx, projection } => Self::Direct {
                col_idx: *col_idx,
                projection: projection.clone(),
            },
            JsonTarget::Nested {
                leaf_start,
                leaf_end,
                children,
            } => {
                let child_names: Vec<&str> = children.iter().map(|(k, _)| k.as_str()).collect();
                let keys = KeyResolver::new(&child_names);
                let compiled_children = children.iter().map(|(_, t)| Self::from_target(t)).collect();
                Self::Nested {
                    leaf_start: *leaf_start,
                    leaf_end: *leaf_end,
                    keys,
                    children: compiled_children,
                }
            }
        }
    }
}

#[inline]
pub(crate) fn mark_seen_index(idx: usize, bits: &mut u64, extra: &mut Option<Vec<bool>>, total: usize) -> bool {
    if idx < 64 {
        let mask = 1u64 << idx;
        let was = (*bits & mask) != 0;
        *bits |= mask;
        was
    } else {
        let vec = extra.get_or_insert_with(|| vec![false; total]);
        let was = vec[idx];
        vec[idx] = true;
        was
    }
}

/// The batch scan's window fast path for compiled targets (flat roots and flattened nested leaves).
/// On `Bail`, resets the current row to `MISSING` across all columns so the subsequent framed
/// re-parse starts from a clean slate even when nested objects had duplicate keys.
pub(crate) fn parse_targeted_columns_window(
    window: &[u8],
    keys: &mut KeyResolver,
    targets: &mut [CompiledTarget],
    columns: &mut [JsonColumnBuilder],
) -> Result<usize, crate::execution::json_tokenizer::Bail> {
    for column in columns.iter_mut() {
        column.begin_row();
    }
    match crate::execution::json_tokenizer::parse_targets_fast_window(window, keys, targets, columns) {
        Ok(consumed) => Ok(consumed),
        Err(bail) => {
            for column in columns.iter_mut() {
                column.put_missing();
            }
            Err(bail)
        }
    }
}

/// One complete framed line parsed into compiled targets, falling back to `serde_json` on bail.
pub(crate) fn parse_targeted_columns_framed(
    line: &str,
    keys: &mut KeyResolver,
    targets: &mut [CompiledTarget],
    columns: &mut [JsonColumnBuilder],
) -> Result<(), serde_json::Error> {
    let range_error = match crate::execution::json_tokenizer::parse_targets_fast(line, keys, targets, columns) {
        Ok(()) => return Ok(()),
        Err(crate::execution::json_tokenizer::FastError::NumberOutOfRange) => true,
        Err(crate::execution::json_tokenizer::FastError::Bail) => false,
    };
    for column in columns.iter_mut() {
        column.put_missing();
    }
    let mut deserializer = serde_json::Deserializer::from_str(line);
    (&mut deserializer).deserialize_map(TargetedColumnsVisitor { keys, targets, columns })?;
    deserializer.end()?;
    if range_error {
        return Err(serde::de::Error::custom("number out of range"));
    }
    Ok(())
}

struct TargetedColumnsVisitor<'a> {
    keys: &'a mut KeyResolver,
    targets: &'a mut [CompiledTarget],
    columns: &'a mut [JsonColumnBuilder],
}

impl<'de> Visitor<'de> for TargetedColumnsVisitor<'_> {
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("a JSON object")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        let mut seen_bits = 0u64;
        let mut seen_extra: Option<Vec<bool>> = None;
        let total = self.targets.len();
        let mut position = 0;
        while let Some(index) = map.next_key_seed(ColumnKeySeed {
            keys: &mut *self.keys,
            position,
        })? {
            position += 1;
            if let Some(index) = index {
                let already_seen = mark_seen_index(index, &mut seen_bits, &mut seen_extra, total);
                match &mut self.targets[index] {
                    CompiledTarget::Direct { col_idx, projection } => {
                        map.next_value_seed(ColumnValueSeed(&mut self.columns[*col_idx], Some(projection)))?;
                    }
                    CompiledTarget::Nested {
                        leaf_start,
                        leaf_end,
                        keys,
                        children,
                    } => {
                        if already_seen {
                            for col in &mut self.columns[*leaf_start..*leaf_end] {
                                col.put_missing();
                            }
                        }
                        map.next_value_seed(NestedObjectSeed {
                            keys,
                            children,
                            columns: &mut *self.columns,
                        })?;
                    }
                }
            } else {
                map.next_value_seed(ValueSeed::<false>(None))?;
            }
        }
        Ok(())
    }
}

/// Deserializes a JSON value targeted by a flattened [`CompiledTarget::Nested`] node: objects
/// populate leaf columns directly, while non-object values (null, scalar, array) are validated
/// in full and leave all descendant leaf columns `MISSING`.
struct NestedObjectSeed<'a> {
    keys: &'a mut KeyResolver,
    children: &'a mut [CompiledTarget],
    columns: &'a mut [JsonColumnBuilder],
}

impl<'de> DeserializeSeed<'de> for NestedObjectSeed<'_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for NestedObjectSeed<'_> {
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("a JSON value")
    }

    fn visit_bool<E: serde::de::Error>(self, value: bool) -> Result<(), E> {
        ValueSeed::<false>(None).visit_bool(value).map(|_| ())
    }

    fn visit_i64<E: serde::de::Error>(self, value: i64) -> Result<(), E> {
        ValueSeed::<false>(None).visit_i64(value).map(|_| ())
    }

    fn visit_u64<E: serde::de::Error>(self, value: u64) -> Result<(), E> {
        ValueSeed::<false>(None).visit_u64(value).map(|_| ())
    }

    fn visit_f64<E: serde::de::Error>(self, value: f64) -> Result<(), E> {
        ValueSeed::<false>(None).visit_f64(value).map(|_| ())
    }

    fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<(), E> {
        ValueSeed::<false>(None).visit_str(value).map(|_| ())
    }

    fn visit_string<E: serde::de::Error>(self, value: String) -> Result<(), E> {
        ValueSeed::<false>(None).visit_string(value).map(|_| ())
    }

    fn visit_unit<E: serde::de::Error>(self) -> Result<(), E> {
        ValueSeed::<false>(None).visit_unit().map(|_| ())
    }

    fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> Result<(), A::Error> {
        ValueSeed::<false>(None).visit_seq(seq).map(|_| ())
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<(), A::Error> {
        TargetedColumnsVisitor {
            keys: self.keys,
            targets: self.children,
            columns: self.columns,
        }
        .visit_map(map)
    }
}

/// One complete line, framed as `read_line` frames it, parsed into the row
/// that [`parse_projected_columns`] began.
#[cfg(test)]
pub(crate) fn parse_projected_columns_framed(
    line: &str,
    keys: &mut KeyResolver,
    columns: &mut [JsonColumnBuilder],
    projection: Option<&[JsonFieldProjection]>,
) -> Result<(), serde_json::Error> {
    let range_error = match crate::execution::json_tokenizer::parse_columns_fast(line, keys, columns, projection) {
        Ok(()) => return Ok(()),
        Err(crate::execution::json_tokenizer::FastError::NumberOutOfRange) => true,
        Err(crate::execution::json_tokenizer::FastError::Bail) => false,
    };
    // The fast path did not accept the line: serde_json produces authoritative
    // syntax/position errors, and any out-of-range integer/float still errors.
    let mut deserializer = serde_json::Deserializer::from_str(line);
    (&mut deserializer).deserialize_map(ColumnsVisitor {
        keys,
        columns,
        projection,
    })?;
    deserializer.end()?;
    if range_error {
        return Err(serde::de::Error::custom("number out of range"));
    }
    Ok(())
}

#[cfg(test)]
struct ColumnsVisitor<'a> {
    keys: &'a mut KeyResolver,
    columns: &'a mut [JsonColumnBuilder],
    projection: Option<&'a [JsonFieldProjection]>,
}

#[cfg(test)]
impl<'de> Visitor<'de> for ColumnsVisitor<'_> {
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("a JSON object")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        let mut position = 0;
        while let Some(index) = map.next_key_seed(ColumnKeySeed {
            keys: &mut *self.keys,
            position,
        })? {
            position += 1;
            if let Some(index) = index {
                let projection = self.projection.and_then(|fields| fields.get(index));
                map.next_value_seed(ColumnValueSeed(&mut self.columns[index], projection))?;
            } else {
                map.next_value_seed(ValueSeed::<false>(None))?;
            }
        }
        Ok(())
    }
}

/// Scalars are written into their final column storage. Only nested selected
/// values require the dynamic visitor used by the row reader.
struct ColumnValueSeed<'a>(&'a mut JsonColumnBuilder, Option<&'a JsonFieldProjection>);

impl<'de> DeserializeSeed<'de> for ColumnValueSeed<'_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for ColumnValueSeed<'_> {
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("a JSON value")
    }

    fn visit_bool<E: serde::de::Error>(self, value: bool) -> Result<(), E> {
        self.0.put_bool(value);
        Ok(())
    }

    fn visit_i64<E: serde::de::Error>(self, value: i64) -> Result<(), E> {
        self.0.put_int(value);
        Ok(())
    }

    fn visit_u64<E: serde::de::Error>(self, value: u64) -> Result<(), E> {
        let value = i64::try_from(value).map_err(|_| E::custom("number out of range"))?;
        self.0.put_int(value);
        Ok(())
    }

    fn visit_f64<E: serde::de::Error>(self, value: f64) -> Result<(), E> {
        if !value.is_finite() {
            return Err(E::custom("number out of range"));
        }
        self.0.put_float(value);
        Ok(())
    }

    fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<(), E> {
        self.0.put_str(value);
        Ok(())
    }

    fn visit_string<E: serde::de::Error>(self, value: String) -> Result<(), E> {
        self.visit_str(&value)
    }

    fn visit_unit<E: serde::de::Error>(self) -> Result<(), E> {
        self.0.put_null();
        Ok(())
    }

    fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> Result<(), A::Error> {
        self.0.put_value(ValueSeed::<true>(None).visit_seq(seq)?.unwrap());
        Ok(())
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<(), A::Error> {
        self.0.put_value(ValueSeed::<true>(self.1).visit_map(map)?.unwrap());
        Ok(())
    }
}

/// Resolves one root key, the key at `position` in its object, to its column.
struct ColumnKeySeed<'a> {
    keys: &'a mut KeyResolver,
    position: usize,
}

impl<'de> DeserializeSeed<'de> for ColumnKeySeed<'_> {
    type Value = Option<usize>;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_str(self)
    }
}

impl<'de> Visitor<'de> for ColumnKeySeed<'_> {
    type Value = Option<usize>;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("a JSON object key")
    }

    fn visit_str<E: serde::de::Error>(self, key: &str) -> Result<Self::Value, E> {
        Ok(self.keys.resolve(self.position, key.as_bytes()))
    }
}

/// The keys of an object to retain, and the projection of each retained value.
enum RecordFields<'a> {
    /// Every key, with complete values.
    All,
    /// The keys of a nested object that the projection names.
    Named(&'a HashMap<String, JsonFieldProjection>),
    /// The root keys that the resolver finds, with the projection of that field.
    Resolved(&'a mut KeyResolver, &'a [JsonFieldProjection]),
}

struct RecordVisitor<'a>(RecordFields<'a>);

impl<'de> Visitor<'de> for RecordVisitor<'_> {
    type Value = Variables;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("a JSON object")
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Variables, A::Error> {
        match self.0 {
            RecordFields::All => visit_record(map, |_, _| Some(None)),
            RecordFields::Named(fields) => visit_record(map, |_, key| fields.get(key).map(Some)),
            RecordFields::Resolved(keys, fields) => visit_record(map, |position, key| {
                keys.resolve(position, key.as_bytes()).map(|field| Some(&fields[field]))
            }),
        }
    }
}

/// Decode an object's retained keys in input order. `retain` receives each key's position
/// and text, and returns `None` to discard the value or the projection to decode it with.
fn visit_record<'de, 'p, A: MapAccess<'de>>(
    mut map: A,
    mut retain: impl FnMut(usize, &str) -> Option<Option<&'p JsonFieldProjection>>,
) -> Result<Variables, A::Error> {
    let mut variables = Variables::new();
    let mut position = 0;
    while let Some(entry) = map.next_key_seed(KeySeed(|key: &str| retain(position, key)))? {
        position += 1;
        if let Some((key, projection)) = entry {
            let value = map.next_value_seed(ValueSeed::<true>(projection))?.unwrap();
            insert_preserving_order(&mut variables, key, value);
        } else {
            map.next_value_seed(ValueSeed::<false>(None))?;
        }
    }
    Ok(variables)
}

// serde_json's preserve_order map replaces duplicate values in place, whereas
// LinkedHashMap::insert moves a replaced key to the end. Update in place here.
pub(crate) fn insert_preserving_order(variables: &mut Variables, key: Cow<'_, str>, value: Value) {
    if let Some(existing) = variables.get_mut(key.as_ref()) {
        *existing = value;
    } else {
        variables.insert(key.into_owned(), value);
    }
}

/// Borrow unescaped keys and avoid allocating even escaped keys when discarded.
/// The function decides from the key whether to retain it, and with what.
struct KeySeed<F>(F);

impl<'de, T, F: FnOnce(&str) -> Option<T>> DeserializeSeed<'de> for KeySeed<F> {
    type Value = Option<(Cow<'de, str>, T)>;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_str(self)
    }
}

impl<'de, T, F: FnOnce(&str) -> Option<T>> Visitor<'de> for KeySeed<F> {
    type Value = Option<(Cow<'de, str>, T)>;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("a JSON object key")
    }

    fn visit_borrowed_str<E: serde::de::Error>(self, key: &'de str) -> Result<Self::Value, E> {
        Ok((self.0)(key).map(|retained| (Cow::Borrowed(key), retained)))
    }

    fn visit_str<E: serde::de::Error>(self, key: &str) -> Result<Self::Value, E> {
        Ok((self.0)(key).map(|retained| (Cow::Owned(key.to_owned()), retained)))
    }

    fn visit_string<E: serde::de::Error>(self, key: String) -> Result<Self::Value, E> {
        Ok((self.0)(&key).map(|retained| (Cow::Owned(key), retained)))
    }
}

#[derive(Clone, Copy)]
struct ValueSeed<'a, const MATERIALIZE: bool>(Option<&'a JsonFieldProjection>);

impl<'de, const MATERIALIZE: bool> DeserializeSeed<'de> for ValueSeed<'_, MATERIALIZE> {
    type Value = Option<Value>;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de, const MATERIALIZE: bool> Visitor<'de> for ValueSeed<'_, MATERIALIZE> {
    type Value = Option<Value>;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("a JSON value")
    }

    fn visit_bool<E: serde::de::Error>(self, value: bool) -> Result<Self::Value, E> {
        Ok(MATERIALIZE.then_some(Value::Boolean(value)))
    }

    fn visit_i64<E: serde::de::Error>(self, value: i64) -> Result<Self::Value, E> {
        Ok(MATERIALIZE.then_some(Value::Int(value)))
    }

    fn visit_u64<E: serde::de::Error>(self, value: u64) -> Result<Self::Value, E> {
        let value = i64::try_from(value).map_err(|_| E::custom("number out of range"))?;
        Ok(MATERIALIZE.then_some(Value::Int(value)))
    }

    fn visit_f64<E: serde::de::Error>(self, value: f64) -> Result<Self::Value, E> {
        if !value.is_finite() {
            return Err(E::custom("number out of range"));
        }
        Ok(MATERIALIZE.then_some(Value::Float(OrderedFloat(value))))
    }

    fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Self::Value, E> {
        Ok(MATERIALIZE.then(|| Value::String(value.into())))
    }

    fn visit_string<E: serde::de::Error>(self, value: String) -> Result<Self::Value, E> {
        Ok(MATERIALIZE.then(|| Value::String(value.into())))
    }

    fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
        Ok(MATERIALIZE.then_some(Value::Null))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        if MATERIALIZE {
            let mut values = Vec::new();
            while let Some(value) = seq.next_element_seed(ValueSeed::<true>(None))? {
                values.push(value.unwrap());
            }
            Ok(Some(Value::Array(values)))
        } else {
            while seq.next_element_seed(ValueSeed::<false>(None))?.is_some() {}
            Ok(None)
        }
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        if MATERIALIZE {
            let fields = match self.0.and_then(JsonFieldProjection::children) {
                None => RecordFields::All,
                Some(fields) => RecordFields::Named(fields),
            };
            let variables = RecordVisitor(fields).visit_map(map)?;
            Ok(Some(Value::Object(Box::new(variables))))
        } else {
            while map.next_key_seed(ValueSeed::<false>(None))?.is_some() {
                map.next_value_seed(ValueSeed::<false>(None))?;
            }
            Ok(None)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn projection(paths: &[&[&str]]) -> JsonProjection {
        use crate::common::types::DataSource;
        use crate::execution::field_analysis::extract_required_json_fields;
        use crate::execution::types::{Expression, Named, Node};
        use crate::syntax::ast::{PathExpr, PathSegment};
        let named = paths
            .iter()
            .map(|segments| {
                let path = PathExpr::new(
                    segments
                        .iter()
                        .map(|name| PathSegment::AttrName((*name).into()))
                        .collect(),
                );
                Named::Expression(Expression::Variable(path), None)
            })
            .collect();
        let plan = Node::Map(
            named,
            Box::new(Node::DataSource(DataSource::Stdin("jsonl".into(), "it".into()), vec![])),
        );
        extract_required_json_fields(&plan).unwrap()
    }

    #[test]
    fn nested_projection_discards_unselected_siblings() {
        let required = projection(&[&["nested", "metrics", "v"]]);
        let actual = parse_record(
            r#"{"nested":{"metrics":{"v":7,"payload":"unneeded"},"other":[1,2,3]},"ignored":true}"#,
            Some(&required),
        )
        .unwrap();
        let expected = parse_record(r#"{"nested":{"metrics":{"v":7}}}"#, None).unwrap();
        assert_eq!(actual, expected);
    }

    #[test]
    fn nested_projection_merges_paths_and_whole_value_dependencies_in_any_order() {
        let input = r#"{"n":{"a":{"x":1,"y":2},"b":3,"drop":4},"drop":5}"#;
        for paths in [
            vec![&["n", "a"][..], &["n", "a", "x"]],
            vec![&["n", "a", "x"][..], &["n", "a"]],
        ] {
            let actual = parse_record(input, Some(&projection(&paths))).unwrap();
            assert_eq!(actual, parse_record(r#"{"n":{"a":{"x":1,"y":2}}}"#, None).unwrap());
        }
        for paths in [vec![&["n"][..], &["n", "a", "x"]], vec![&["n", "a", "x"][..], &["n"]]] {
            let actual = parse_record(input, Some(&projection(&paths))).unwrap();
            assert_eq!(
                actual,
                parse_record(r#"{"n":{"a":{"x":1,"y":2},"b":3,"drop":4}}"#, None).unwrap()
            );
        }
        let actual = parse_record(input, Some(&projection(&[&["n", "a", "x"], &["n", "b"]]))).unwrap();
        assert_eq!(actual, parse_record(r#"{"n":{"a":{"x":1},"b":3}}"#, None).unwrap());
    }

    #[test]
    fn nested_projection_column_and_row_readers_preserve_duplicates_presence_and_drift() {
        use crate::execution::batch::BatchToRowAdapter;
        let projection = projection(&[&["n", "a", "x"]]);
        let mut indices = KeyResolver::new(&["n"]);
        let columns_projection = vec![projection.fields()["n"].clone()];
        for (input, expected) in [
            (r#"{"n":{"a":{"x":1,"y":2,"x":3}}}"#, r#"{"n":{"a":{"x":3}}}"#),
            (r#"{"n":{"a":{"x":1}},"n":{"a":{"y":2}}}"#, r#"{"n":{"a":{}}}"#),
            (r#"{"n":{"a":{"x":1},"a":null}}"#, r#"{"n":{"a":null}}"#),
            (
                r#"{"n":{"a":{"x":1},"\u0061":{"x":2,"other":3}}}"#,
                r#"{"n":{"a":{"x":2}}}"#,
            ),
            (r#"{"n":null}"#, r#"{"n":null}"#),
            (r#"{"n":true}"#, r#"{"n":true}"#),
            (r#"{"n":1.0}"#, r#"{"n":1.0}"#),
            (r#"{"n":[{"a":{"x":1,"y":2}}]}"#, r#"{"n":[{"a":{"x":1,"y":2}}]}"#),
            (r#"{"n":{"a":[{"x":1,"y":2}]}}"#, r#"{"n":{"a":[{"x":1,"y":2}]}}"#),
            (r#"{"other":1}"#, r#"{}"#),
        ] {
            let expected = parse_record(expected, None).unwrap();
            assert_eq!(parse_record(input, Some(&projection)).unwrap(), expected, "{input}");
            let mut columns = [JsonColumnBuilder::new()];
            parse_projected_columns(input, &mut indices, &mut columns, Some(&columns_projection)).unwrap();
            let [column] = columns;
            let actual = BatchToRowAdapter::extract_value(&column.finish(false), 0);
            assert_eq!(actual, expected.get("n").cloned().unwrap_or(Value::Missing), "{input}");
        }
    }

    /// Keys that differ in length, in their last byte, by a prefix, by Unicode normalization,
    /// or only at bytes beyond the remembered key length.
    fn key_pool() -> Vec<String> {
        let mut keys: Vec<String> = [
            "a",
            "b",
            "ab",
            "ba",
            "abc",
            "",
            "status",
            "status_code",
            "\u{e9}",
            "e\u{301}",
            "\u{0}",
            "a\"b",
        ]
        .into_iter()
        .map(str::to_owned)
        .collect();
        let long = "x".repeat(PREDICTED_KEY_BYTES - 1);
        keys.extend([
            long.clone(),
            long.clone() + "x",
            long.clone() + "xx",
            long.clone() + "xy",
            "y".repeat(200),
        ]);
        keys
    }

    const WANTED: [usize; 9] = [0, 2, 5, 6, 8, 13, 14, 15, 16];

    proptest::proptest! {
        /// The prediction is only a shortcut: every key resolves as a plain lookup would,
        /// whatever key orders the earlier objects had.
        #[test]
        fn key_resolver_matches_a_plain_lookup_for_any_key_sequence(
            rows in proptest::collection::vec(
                (0_u8..3, proptest::collection::vec(0..17_usize, 0..24)),
                1..40,
            ),
        ) {
            let pool = key_pool();
            let names: Vec<&str> = WANTED.iter().map(|&key| pool[key].as_str()).collect();
            let mut resolver = KeyResolver::new(&names);
            let mut previous: Vec<usize> = Vec::new();
            for (shape, keys) in rows {
                let keys = match shape {
                    // Repeat the previous order, or repeat it with one key moved to the end.
                    0 => previous.clone(),
                    1 if !previous.is_empty() => {
                        let mut keys = previous.clone();
                        let moved = keys.remove(keys.len() / 2);
                        keys.push(moved);
                        keys
                    }
                    _ => keys,
                };
                for (position, &key) in keys.iter().enumerate() {
                    let expected = names.iter().position(|name| *name == pool[key]);
                    proptest::prop_assert_eq!(resolver.resolve(position, pool[key].as_bytes()), expected);
                }
                previous = keys;
            }
        }
    }

    #[test]
    fn key_resolver_uses_the_map_only_when_the_key_order_changes() {
        let mut resolver = KeyResolver::new(&["status", "path"]);
        let resolve_row = |resolver: &mut KeyResolver, keys: &[&str]| {
            keys.iter()
                .enumerate()
                .map(|(position, key)| resolver.resolve(position, key.as_bytes()))
                .collect::<Vec<_>>()
        };
        let row = ["timestamp", "path", "status", "bytes"];
        assert_eq!(resolve_row(&mut resolver, &row), [None, Some(1), Some(0), None]);
        assert_eq!(resolver.misses, 4);
        for _ in 0..10 {
            assert_eq!(resolve_row(&mut resolver, &row), [None, Some(1), Some(0), None]);
        }
        assert_eq!(resolver.misses, 4, "a repeated key order must not consult the map");
        // A missing key shifts the later keys; each shifted position misses once.
        let shorter = ["timestamp", "status", "bytes"];
        assert_eq!(resolve_row(&mut resolver, &shorter), [None, Some(0), None]);
        assert_eq!(resolver.misses, 6);
        assert_eq!(resolve_row(&mut resolver, &shorter), [None, Some(0), None]);
        assert_eq!(resolver.misses, 6);
        // A key present only in some rows, after the common keys, stays predicted.
        let extra = ["timestamp", "status", "bytes", "error"];
        assert_eq!(resolve_row(&mut resolver, &extra), [None, Some(0), None, None]);
        assert_eq!(resolve_row(&mut resolver, &shorter), [None, Some(0), None]);
        assert_eq!(resolve_row(&mut resolver, &extra), [None, Some(0), None, None]);
        assert_eq!(resolver.misses, 7);
    }

    /// `count(*)` wants no fields, but its keys are still remembered: the window scanner
    /// confirms a remembered key against the raw input (`match_predicted_quoted`) instead of
    /// decoding and validating every key, which made `count(*)` 1.5× slower than a count that
    /// reads a field. Only the first row is looked up.
    #[test]
    fn key_resolver_without_fields_still_predicts_keys() {
        let mut resolver = KeyResolver::new::<&str>(&[]);
        let row = ["timestamp", "status", "a", ""];
        for _ in 0..3 {
            for (position, key) in row.into_iter().enumerate() {
                assert_eq!(resolver.resolve(position, key.as_bytes()), None);
            }
        }
        assert_eq!(resolver.misses, row.len());
        let line = br#"{"timestamp":1,"status":2}"#;
        assert_eq!(resolver.match_predicted_quoted(0, line, 1), Some((12, None)));
        assert_eq!(resolver.match_predicted_quoted(1, line, 15), Some((23, None)));
        assert_eq!(resolver.match_predicted_quoted(1, line, 1), None);
    }

    #[test]
    fn key_resolver_bounds_the_remembered_keys() {
        let long = "k".repeat(1000);
        let keys: Vec<String> = (0..MAX_PREDICTED_KEYS + 50)
            .map(|position| match position {
                10 => long.clone(),
                position if position == MAX_PREDICTED_KEYS + 20 => "late".to_owned(),
                position => format!("f{position}"),
            })
            .collect();
        let mut resolver = KeyResolver::new(&[long.as_str(), "late", "f3"]);
        for _ in 0..3 {
            for (position, key) in keys.iter().enumerate() {
                let expected = match position {
                    10 => Some(0),
                    position if position == MAX_PREDICTED_KEYS + 20 => Some(1),
                    3 => Some(2),
                    _ => None,
                };
                assert_eq!(
                    resolver.resolve(position, key.as_bytes()),
                    expected,
                    "position {position}"
                );
            }
        }
        assert!(resolver.remembered_bytes() <= 2 * MAX_PREDICTED_KEYS * (PREDICTED_KEY_BYTES + 32));
    }

    /// Hand-picked rows: repeated, reordered, missing, extra, duplicate, escaped, empty,
    /// long and very many keys, then blocks of rows whose shared key order changes.
    fn drifting_rows(long: &str) -> Vec<String> {
        let mut rows: Vec<String> = [
            r#"{"a":1,"b":2,"s":"x","n":{"x":1,"y":2},"drop":[1,2]}"#,
            r#"{"a":3,"b":4,"s":"y","n":{"x":5,"y":6},"drop":[3]}"#,
            r#"{"s":"y","drop":{"k":1},"n":{"y":3},"b":3,"a":4}"#,
            r#"{"a":5,"s":"x"}"#,
            r#"{"a":6,"extra1":1,"b":7,"extra2":"z","s":"y","drop":0,"n":null}"#,
            r#"{"a":8,"b":9,"a":10,"s":"x","s":"z","n":{"x":1},"n":{"x":2,"y":0}}"#,
            r#"{"a":11,"b":12,"s":"y","n":{"x":5,"y":1}}"#,
            r#"{"a":13,"drop":2,"ab":1,"ab":2,"ba":3,"é":4,"é":5}"#,
            r#"{"":14,"a":15,"b":null}"#,
            "{}",
            r#"{"b":16,"a":17,"b":18,"a":19}"#,
        ]
        .into_iter()
        .map(str::to_owned)
        .collect();
        rows.push(format!(r#"{{"{long}":20,"a":21}}"#));
        rows.push(format!(r#"{{"{long}":22,"a":23,"{long}x":24}}"#));
        let wide: Vec<String> = (0..MAX_PREDICTED_KEYS + 40)
            .map(|position| match position {
                7 => r#""s":"wide""#.to_owned(),
                position if position == MAX_PREDICTED_KEYS + 30 => r#""a":25"#.to_owned(),
                position => format!(r#""f{position}":{position}"#),
            })
            .collect();
        rows.push(format!("{{{}}}", wide.join(",")));
        rows.push(format!("{{{}}}", wide.join(",")));
        for block in 0..6 {
            for row in 0..20 {
                let value = block * 100 + row;
                rows.push(match block % 3 {
                    0 => format!(r#"{{"a":{value},"b":{row},"s":"p{block}","drop":true}}"#),
                    1 => format!(r#"{{"drop":false,"s":"q{block}","a":{value},"b":"{row}"}}"#),
                    _ => format!(r#"{{"b":{row},"a":{value},"n":{{"x":{row}}},"s":"r{block}"}}"#),
                });
            }
        }
        rows
    }

    /// The independent answer: serde_json's own object (duplicates replace values in place),
    /// pruned to the projection.
    fn full_parse(value: &serde_json::Value, projection: &JsonFieldProjection) -> Value {
        match (value, projection.children()) {
            (serde_json::Value::Object(object), Some(children)) => Value::Object(Box::new(
                object
                    .iter()
                    .filter_map(|(key, value)| children.get(key).map(|child| (key.clone(), full_parse(value, child))))
                    .collect(),
            )),
            _ => crate::execution::datasource::json_to_data_model(value),
        }
    }

    #[test]
    fn drifting_key_orders_decode_like_a_full_parse_on_column_and_row_readers() {
        use crate::execution::batch::{BatchStream, BatchToRowAdapter};
        use crate::execution::json_batch_scan::JsonBatchScanOperator;
        let long = "L".repeat(PREDICTED_KEY_BYTES + 16);
        let rows = drifting_rows(&long);
        let projection = projection(&[&["a"], &["b"], &["s"], &["n", "x"], &[""], &[&long], &["absent"]]);
        let expected: Vec<Variables> = rows
            .iter()
            .map(|row| {
                let serde_json::Value::Object(object) = serde_json::from_str(row).unwrap() else {
                    panic!("not an object: {row}");
                };
                object
                    .iter()
                    .filter_map(|(key, value)| {
                        let field = projection.fields().get(key)?;
                        Some((key.clone(), full_parse(value, field)))
                    })
                    .collect()
            })
            .collect();

        let mut decoder = RecordDecoder::new(Some(&projection));
        for (row, expected) in rows.iter().zip(&expected) {
            assert_eq!(&decoder.decode(row).unwrap(), expected, "row reader: {row}");
        }

        let input = rows.join("\n");
        for (label, proj) in [
            ("column reader (flattened)", projection.clone()),
            (
                "column reader (unflattened)",
                projection.clone().without_leaf_flattening(),
            ),
        ] {
            let mut scan = JsonBatchScanOperator::new_projected(Box::new(std::io::Cursor::new(input.clone())), proj);
            let batch = scan.next_batch().unwrap().unwrap();
            assert_eq!(batch.len, rows.len());
            for (index, (row, expected)) in rows.iter().zip(&expected).enumerate() {
                for (name, column) in batch.names.iter().zip(&batch.columns) {
                    let want = if let Some(mut segs) = crate::execution::field_analysis::parse_leaf_column_name(name) {
                        let mut cur = segs.next().and_then(|first| expected.get(first));
                        for seg in segs {
                            cur = match cur {
                                Some(Value::Object(map)) => map.get(seg),
                                _ => None,
                            };
                        }
                        cur.cloned().unwrap_or(Value::Missing)
                    } else {
                        expected.get(name).cloned().unwrap_or(Value::Missing)
                    };
                    assert_eq!(
                        BatchToRowAdapter::extract_value(column, index),
                        want,
                        "{label}, field {name:?}: {row}"
                    );
                }
            }
        }
    }

    /// Decodes every key and value in full with logq's Int64/Float64 range
    /// contract, independently of logq's production visitors.
    struct FullObject;
    struct StrictFullValue;

    impl<'de> serde::Deserialize<'de> for StrictFullValue {
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            deserializer.deserialize_any(StrictFullValue)
        }
    }

    impl<'de> Visitor<'de> for StrictFullValue {
        type Value = StrictFullValue;

        fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
            formatter.write_str("a JSON value")
        }

        fn visit_bool<E: serde::de::Error>(self, _: bool) -> Result<Self::Value, E> {
            Ok(StrictFullValue)
        }

        fn visit_i64<E: serde::de::Error>(self, _: i64) -> Result<Self::Value, E> {
            Ok(StrictFullValue)
        }

        fn visit_u64<E: serde::de::Error>(self, value: u64) -> Result<Self::Value, E> {
            i64::try_from(value).map_err(|_| E::custom("number out of range"))?;
            Ok(StrictFullValue)
        }

        fn visit_f64<E: serde::de::Error>(self, value: f64) -> Result<Self::Value, E> {
            if !value.is_finite() {
                return Err(E::custom("number out of range"));
            }
            Ok(StrictFullValue)
        }

        fn visit_str<E: serde::de::Error>(self, _: &str) -> Result<Self::Value, E> {
            Ok(StrictFullValue)
        }

        fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
            Ok(StrictFullValue)
        }

        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            while seq.next_element::<StrictFullValue>()?.is_some() {}
            Ok(StrictFullValue)
        }

        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
            while map.next_key::<String>()?.is_some() {
                map.next_value::<StrictFullValue>()?;
            }
            Ok(StrictFullValue)
        }
    }

    impl<'de> Visitor<'de> for FullObject {
        type Value = ();

        fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
            formatter.write_str("a JSON object")
        }

        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
            while map.next_key::<String>()?.is_some() {
                map.next_value::<StrictFullValue>()?;
            }
            Ok(())
        }
    }

    #[test]
    fn drifting_key_orders_keep_validation_and_errors() {
        let projection = projection(&[&["a"]]);
        let columns_projection = vec![projection.fields()["a"].clone()];
        let valid = r#"{"a":1,"drop":2}"#;
        let rows = [
            valid,
            r#"{"drop":2,"a":1}"#,
            r#"{"a":1,"drop":1e9999}"#,
            r#"{"a":{"a":{"a":9224000000000000000}},"a":[[1E310]]}"#,
            r#"{"drop":"\uD800","a":1}"#,
            r#"{"a":1,"\uD800":0}"#,
            r#"{"a":1,"drop":"\x"}"#,
            r#"{"a":1,"drop":[1,]}"#,
            r#"{"a":1,"drop":2,}"#,
            r#"{"a":1,"drop":2} {}"#,
            r#"{"a":1,"drop":2"#,
            r#"{"a":1 "drop":2}"#,
            r#"["a",1]"#,
            "null",
            "",
        ];
        let mut decoder = RecordDecoder::new(Some(&projection));
        let mut keys = KeyResolver::new(projection.names());
        // Interleave the valid row so that every row meets a warm prediction, and so that
        // a row is decoded correctly after an error.
        for row in rows.iter().flat_map(|row| [valid, row]) {
            let mut deserializer = serde_json::Deserializer::from_str(row);
            let expected = (&mut deserializer)
                .deserialize_map(FullObject)
                .and_then(|()| deserializer.end())
                .err()
                .map(|error| error.to_string());
            let decoded = decoder.decode(row);
            assert_eq!(
                decoded.as_ref().err().map(ToString::to_string),
                expected,
                "row reader: {row}"
            );
            if let Ok(variables) = decoded {
                assert_eq!(
                    variables,
                    parse_record(r#"{"a":1}"#, None).unwrap(),
                    "row reader: {row}"
                );
            }
            let mut columns = [JsonColumnBuilder::new()];
            let parsed = parse_projected_columns(row, &mut keys, &mut columns, Some(&columns_projection));
            assert_eq!(
                parsed.err().map(|error| error.to_string()),
                expected,
                "column reader: {row}"
            );
            if expected.is_none() {
                let [column] = columns;
                assert_eq!(
                    crate::execution::batch::BatchToRowAdapter::extract_value(&column.finish(false), 0),
                    Value::Int(1),
                    "column reader: {row}"
                );
            }
        }
    }

    /// serde_json's own verdict on a line: the exact error string of a full
    /// object parse, or the parsed value for success. Readers must match it.
    fn serde_outcome(line: &str) -> Result<serde_json::Value, String> {
        let mut deserializer = serde_json::Deserializer::from_str(line);
        match (&mut deserializer)
            .deserialize_map(FullObject)
            .and_then(|()| deserializer.end())
        {
            Err(error) => Err(error.to_string()),
            Ok(()) => Ok(serde_json::from_str(line).expect("a fully-validated object line reparses")),
        }
    }

    /// Equality that `assert_eq!` on `Value` would miss: `Int` vs `Float`
    /// variants must match, floats must match in bits (-0.0 is not 0.0), and
    /// object keys must match in order.
    fn assert_value_bits_eq(actual: &Value, expected: &Value, line: &str) {
        assert_eq!(
            std::mem::discriminant(actual),
            std::mem::discriminant(expected),
            "value variant {actual:?} vs {expected:?}: {line:?}"
        );
        match (actual, expected) {
            (Value::Float(actual), Value::Float(expected)) => {
                assert_eq!(
                    actual.0.to_bits(),
                    expected.0.to_bits(),
                    "float bits {} vs {}: {line:?}",
                    actual.0,
                    expected.0
                );
            }
            (Value::Object(actual), Value::Object(expected)) => {
                assert_variables_bits_eq(actual, expected, line);
            }
            (Value::Array(actual), Value::Array(expected)) => {
                assert_eq!(actual.len(), expected.len(), "array length: {line:?}");
                for (actual, expected) in actual.iter().zip(expected) {
                    assert_value_bits_eq(actual, expected, line);
                }
            }
            _ => assert_eq!(actual, expected, "{line:?}"),
        }
    }

    fn assert_variables_bits_eq(actual: &Variables, expected: &Variables, line: &str) {
        assert_eq!(actual.len(), expected.len(), "field count: {line:?}");
        for ((actual_key, actual_value), (expected_key, expected_value)) in actual.iter().zip(expected.iter()) {
            assert_eq!(actual_key, expected_key, "key order: {line:?}");
            assert_value_bits_eq(actual_value, expected_value, line);
        }
    }

    fn prune_value(value: &Value, projection: &JsonFieldProjection) -> Value {
        match (value, projection.children()) {
            (Value::Object(object), Some(children)) => Value::Object(Box::new(
                object
                    .iter()
                    .filter_map(|(key, value)| children.get(key).map(|child| (key.clone(), prune_value(value, child))))
                    .collect(),
            )),
            _ => value.clone(),
        }
    }

    fn prune_variables(variables: &Variables, projection: &JsonProjection) -> Variables {
        variables
            .iter()
            .filter_map(|(key, value)| {
                let field = projection.fields().get(key)?;
                Some((key.clone(), prune_value(value, field)))
            })
            .collect()
    }

    /// Runs `lines` in order through an unprojected row reader, a projected row
    /// reader, and a column reader that keep their state (key predictions, open
    /// batch) across lines, and checks every outcome against [`serde_outcome`]
    /// (for syntax/escape/depth errors) and against each other bit for bit.
    fn assert_readers_match_serde(lines: &[String], projection: &JsonProjection) {
        use crate::execution::batch::BatchToRowAdapter;
        let names = projection.names();
        let fields: Vec<JsonFieldProjection> = names.iter().map(|name| projection.fields()[name].clone()).collect();
        let mut full_decoder = RecordDecoder::new(None);
        let mut decoder = RecordDecoder::new(Some(projection));
        let mut keys = KeyResolver::new(names);
        let mut batch: Vec<JsonColumnBuilder> = names.iter().map(|_| JsonColumnBuilder::new()).collect();
        let mut expected_rows: Vec<Variables> = Vec::new();
        assert!(
            lines.len() <= crate::execution::batch::BATCH_SIZE,
            "one batch per helper call"
        );
        for line in lines {
            let serde_res = serde_outcome(line);
            let full_decoded = full_decoder.decode(line);
            let decoded = decoder.decode(line);
            match &serde_res {
                Err(message) => {
                    assert_eq!(
                        full_decoded.as_ref().err().map(ToString::to_string).as_ref(),
                        Some(message),
                        "full row reader error: {line:?}"
                    );
                    assert_eq!(
                        decoded.as_ref().err().map(ToString::to_string).as_ref(),
                        Some(message),
                        "row reader error: {line:?}"
                    );
                    let mut scratch: Vec<JsonColumnBuilder> = names.iter().map(|_| JsonColumnBuilder::new()).collect();
                    let parsed = parse_projected_columns(line, &mut keys, &mut scratch, Some(&fields));
                    assert_eq!(
                        parsed.err().map(|error| error.to_string()).as_ref(),
                        Some(message),
                        "column reader error: {line:?}"
                    );
                }
                Ok(_) => match full_decoded {
                    Err(err) => {
                        // Out-of-range integer or non-finite single-rounded float:
                        // every reader must reject consistently.
                        assert!(
                            err.to_string().contains("number out of range"),
                            "unexpected non-serde rejection {err} for {line:?}"
                        );
                        assert!(decoded.is_err(), "projected row reader must also reject {line:?}");
                        let mut scratch: Vec<JsonColumnBuilder> =
                            names.iter().map(|_| JsonColumnBuilder::new()).collect();
                        let parsed = parse_projected_columns(line, &mut keys, &mut scratch, Some(&fields));
                        assert!(parsed.is_err(), "column reader must also reject {line:?}");
                    }
                    Ok(full_vars) => {
                        let expected_variables = prune_variables(&full_vars, projection);
                        assert_variables_bits_eq(&decoded.expect("row reader must accept"), &expected_variables, line);
                        parse_projected_columns(line, &mut keys, &mut batch, Some(&fields))
                            .unwrap_or_else(|error| panic!("column reader must accept {line:?}: {error}"));
                        expected_rows.push(expected_variables);
                    }
                },
            }
        }
        let columns: Vec<_> = batch.into_iter().map(|column| column.finish(false)).collect();
        for (row, expected) in expected_rows.iter().enumerate() {
            for (name, column) in names.iter().zip(&columns) {
                let actual = BatchToRowAdapter::extract_value(column, row);
                let expected = expected.get(name).cloned().unwrap_or(Value::Missing);
                assert_value_bits_eq(&actual, &expected, &format!("column {name:?}, batch row {row}"));
            }
        }
    }

    /// Independent number oracle for the Int64 / Float64 JSON number contract.
    fn parse_json_number_oracle(text: &str) -> Result<Value, ()> {
        // First require RFC 8259 grammar via serde_json (note: serde_json rejects
        // 1e309 / 1e9999 too; for valid syntax we check our exact numeric bounds).
        if serde_json::from_str::<serde_json::Value>(text).is_err() {
            return Err(());
        }
        if !text.contains('.') && !text.contains('e') && !text.contains('E') {
            if text == "-0" {
                return Ok(Value::Float(OrderedFloat(-0.0)));
            }
            return text.parse::<i64>().map(Value::Int).map_err(|_| ());
        }
        let f: f64 = text.parse().map_err(|_| ())?;
        if !f.is_finite() {
            return Err(());
        }
        Ok(Value::Float(OrderedFloat(f)))
    }

    /// Every number conversion the readers perform, pinned against the exact
    /// Int64 / single-rounding Float64 contract and serde_json grammar errors —
    /// in wanted, ignored, array, and nested positions.
    #[test]
    fn number_conversions_and_errors_match_serde_exactly() {
        let numbers = [
            "0",
            "-0",
            "1",
            "-1",
            "7",
            "2147483647",
            "2147483648",
            "-2147483648",
            "-2147483649",
            "4294967295",
            "4294967296",
            "9223372036854775807",
            "9223372036854775808",
            "-9223372036854775808",
            "-9223372036854775809",
            "18446744073709551615",
            "18446744073709551616",
            "184467440737095516159999999",
            "0.0",
            "-0.0",
            "0.5",
            "3.2087",
            "0.1",
            "0.2",
            "0.3",
            "1.25",
            "16777215",
            "16777216",
            "16777217",
            "16777217.0",
            "-16777217",
            "9007199254740993",
            "9007199254740993.0",
            "1.0000000000000002",
            "1e0",
            "1E5",
            "1e+5",
            "1e-5",
            "-1.5e3",
            "1e38",
            "3.4028235e38",
            "3.4028236e38",
            "1.7976931348623157e308",
            "1e308",
            "1e309",
            "-1e309",
            "1e-308",
            "2.2250738585072014e-308",
            "5e-324",
            "4.9406564584124654e-324",
            "1e-324",
            "1e-400",
            "2.4703282292062327e-324",
            "2.4703282292062328e-324",
            "1e2147483647",
            "1e2147483648",
            "1e-2147483648",
            "1e-2147483649",
            "0e99999999999999999999",
            "1e99999999999999999999",
            "-1e99999999999999999999",
            "1e-99999999999999999999",
            "-0e-99999999999999999999",
            "0.00000000000000000000000000001",
            "1.8446744073709551615",
            "1.8446744073709551616",
            "0.18446744073709551616",
            "18446744073709551615.18446744073709551615",
            "123456789012345678901234567890.123456789e-25",
            "0.000123456789123456789123456789e10",
            "01",
            "-01",
            "1.",
            ".5",
            "-",
            "1e",
            "1e+",
            "1E-",
            "+1",
            "1..0",
            "1ee1",
            "0x10",
            "1.2.3",
        ];
        let proj = projection(&[&["a"], &["n", "x"]]);
        for number in numbers {
            let expected = parse_json_number_oracle(number);
            let direct = format!("{{\"a\":{number}}}");
            let ignored = format!("{{\"drop\":{number},\"a\":1}}");
            let array = format!("{{\"a\":[{number}]}}");
            let nested = format!("{{\"n\":{{\"x\":{number}}}}}");
            assert_readers_match_serde(&[direct.clone(), ignored.clone(), array.clone(), nested.clone()], &proj);
            let mut full = RecordDecoder::new(None);
            match expected {
                Ok(expected_val) => {
                    let vars = full.decode(&direct).unwrap();
                    assert_value_bits_eq(&vars["a"], &expected_val, &direct);
                    let arr_vars = full.decode(&array).unwrap();
                    assert_value_bits_eq(&arr_vars["a"], &Value::Array(vec![expected_val.clone()]), &array);
                    let nested_vars = full.decode(&nested).unwrap();
                    if let Value::Object(inner) = &nested_vars["n"] {
                        assert_value_bits_eq(&inner["x"], &expected_val, &nested);
                    } else {
                        panic!("expected object for {nested}");
                    }
                    assert!(full.decode(&ignored).is_ok(), "ignored valid number: {ignored}");
                }
                Err(()) => {
                    for line in [&direct, &ignored, &array, &nested] {
                        assert!(full.decode(line).is_err(), "must reject {line}");
                    }
                }
            }
        }
    }

    /// Every string rule, pinned against serde_json: the simple escapes, hex
    /// escapes, strict surrogate pairing, control-character rejection, and the
    /// unescaped fast span — in value, ignored, nested, and key positions.
    #[test]
    fn string_escapes_and_errors_match_serde_exactly() {
        let mut strings: Vec<String> = [
            "",
            "abc",
            "hello world",
            "héllo",
            "☃",
            "/slash",
            "\u{10348}",
            r"\n",
            r"\t",
            r"\b",
            r"\f",
            r"\r",
            r#"\""#,
            r"\\",
            r"\/",
            r"a\nb\tc",
            r"A",
            r"é",
            r"ࠀ",
            r"￿",
            r"�",
            r"\u0000",
            r"😀",
            r"􏿿",
            r"𐀀",
            r"\uD800",
            r"\uDC00",
            r"\uDFFF",
            r"\uD800\uD800",
            r"\uD800x",
            r"\uD800\n",
            r"\uD800A",
            r"\uZZZZ",
            r"\u12",
            r"\q",
            r"\x41",
            r"\",
            "\u{7f}",
            "\u{1}",
            "\u{1f}",
        ]
        .into_iter()
        .map(str::to_owned)
        .collect();
        for length in [7, 8, 9, 15, 16, 17, 63, 64, 65, 200] {
            strings.push("y".repeat(length));
            strings.push(format!("{}\\n", "y".repeat(length)));
            strings.push(format!("{}\u{1}", "y".repeat(length)));
            strings.push(format!("{}é", "y".repeat(length)));
        }
        for chunk in strings.chunks(36) {
            let mut lines = Vec::new();
            for string in chunk {
                lines.push(format!("{{\"a\":\"{string}\"}}"));
                lines.push(format!("{{\"drop\":\"{string}\",\"a\":1}}"));
                lines.push(format!("{{\"a\":[\"{string}\"]}}"));
                lines.push(format!("{{\"{string}\":1,\"a\":2}}"));
            }
            assert_readers_match_serde(&lines, &projection(&[&["a"]]));
        }
    }

    /// Structure, whitespace, and token-boundary behaviour, pinned against
    /// serde_json: inter-token whitespace, trailing input, truncation at every
    /// token, duplicate keys, empty objects, and non-object lines.
    #[test]
    fn whitespace_structure_and_errors_match_serde_exactly() {
        let lines: Vec<String> = [
            "{}",
            " { } ",
            "\t{\"a\" : 1 , \"b\":\t[ 1 ,\n2 ] }\r\n",
            "{\"a\":1}\n",
            "{\"a\":1}\r\n",
            "{\"a\":1}  ",
            "  {\"a\":1}",
            "{ \"a\":1,\"a\" : 2 }",
            "{\"a\": -1.5e2 }",
            "{\"a\"  :1}",
            "{\"a\":[ ]}",
            "{\"a\":{ }}",
            "{\"a\" :[1, {\"k\" : [true , null]} ] }",
            "{\"a\":true,\"b\":false,\"s\":null}",
            "{\"a\":1,}",
            "{,\"a\":1}",
            "{\"a\"}",
            "{\"a\":}",
            "{\"a\":1 \"b\":2}",
            "{\"a\":1,,\"b\":2}",
            "{\"a\";1}",
            "{a:1}",
            "{\"a\":1}{",
            "{\"a\":1} {\"a\":2}",
            "{\"a\":1}x",
            "{\"a\"",
            "{\"a\":",
            "{\"a\":\"",
            "{\"a\":\"x",
            "{\"a\":tru",
            "{\"a\":truex}",
            "{\"a\":nul}",
            "{\"a\":falsehood}",
            "{\"a\":+1}",
            "{",
            "}",
            "[]",
            "[\"a\",1]",
            "null",
            "true",
            "\"s\"",
            "",
            " ",
            "\n",
            "{\"x\":\"old long string that must not survive\",\"x\":7}",
            "{\"a\":\"x\",\"a\":7,\"a\":null,\"a\":1.5}",
            "{\"a\":{\"k\":1},\"a\":\"later\"}",
        ]
        .into_iter()
        .map(str::to_owned)
        .collect();
        assert_readers_match_serde(&lines, &projection(&[&["a"], &["b"], &["s"]]));
    }

    /// The recursion limit, pinned against serde_json for wanted and ignored
    /// fields across the accept/reject boundary.
    #[test]
    fn nesting_depth_matches_serde_for_wanted_and_ignored_fields() {
        for key in ["a", "drop"] {
            let lines: Vec<String> = [1usize, 2, 50, 100, 120, 125, 126, 127, 128, 129, 140, 200]
                .into_iter()
                .flat_map(|depth| {
                    [
                        format!("{{\"{key}\":{}0{}}}", "[".repeat(depth), "]".repeat(depth)),
                        format!("{{\"{key}\":{}\"v\"{}}}", "{\"k\":".repeat(depth), "}".repeat(depth)),
                    ]
                })
                .collect();
            assert_readers_match_serde(&lines, &projection(&[&["a"]]));
        }
    }

    /// Random JSON-ish lines: structured pieces with whitespace injection and
    /// occasional mutation, so valid and invalid inputs both appear.
    mod generated {
        use super::*;
        use proptest::prelude::*;

        fn whitespace() -> impl Strategy<Value = String> {
            prop_oneof![
                6 => Just(String::new()),
                1 => proptest::collection::vec(
                    prop_oneof![Just(" "), Just("\t"), Just("\n"), Just("\r")],
                    1..3,
                )
                .prop_map(|parts| parts.concat()),
            ]
        }

        fn number_text() -> impl Strategy<Value = String> {
            let integral = prop_oneof![
                4 => "[1-9][0-9]{0,20}",
                2 => Just("0".to_owned()),
                1 => "[0-9]{2,6}",
            ];
            (
                proptest::option::weighted(0.3, Just("-")),
                integral,
                proptest::option::weighted(0.4, "\\.[0-9]{1,21}"),
                proptest::option::weighted(0.35, "[eE][+-]?[0-9]{1,11}"),
                proptest::option::weighted(0.05, prop_oneof![Just("."), Just("e"), Just("e+"), Just("x")]),
            )
                .prop_map(|(sign, integral, fraction, exponent, junk)| {
                    format!(
                        "{}{integral}{}{}{}",
                        sign.unwrap_or_default(),
                        fraction.unwrap_or_default(),
                        exponent.unwrap_or_default(),
                        junk.unwrap_or_default(),
                    )
                })
        }

        fn string_text() -> impl Strategy<Value = String> {
            let piece = prop_oneof![
                6 => "[a-zA-Z0-9 /_.-]{0,8}",
                1 => Just("é☃\u{10348}".to_owned()),
                2 => prop_oneof![
                    Just(r#"\""#),
                    Just(r"\\"),
                    Just(r"\/"),
                    Just(r"\b"),
                    Just(r"\f"),
                    Just(r"\n"),
                    Just(r"\r"),
                    Just(r"\t"),
                ]
                .prop_map(str::to_owned),
                2 => "\\\\u[0-9a-fA-F]{4}",
                1 => prop_oneof![
                    Just(r"😀"),
                    Just(r"\uD800"),
                    Just(r"\uDC00"),
                    Just(r"\q"),
                    Just(r"\u12x4"),
                    Just("\u{7f}"),
                    Just("\u{1}"),
                ]
                .prop_map(str::to_owned),
            ];
            proptest::collection::vec(piece, 0..5).prop_map(|pieces| pieces.concat())
        }

        fn key_text() -> impl Strategy<Value = String> {
            prop_oneof![
                5 => prop_oneof![Just("a"), Just("b"), Just("s"), Just("n"), Just("drop"), Just("")]
                    .prop_map(str::to_owned),
                1 => Just(r"a".to_owned()),
                1 => Just("é".to_owned()),
                1 => "[a-c]{1,2}",
            ]
        }

        fn value_text() -> impl Strategy<Value = String> {
            let leaf = prop_oneof![
                3 => number_text(),
                3 => string_text().prop_map(|content| format!("\"{content}\"")),
                1 => Just("true".to_owned()),
                1 => Just("false".to_owned()),
                1 => Just("null".to_owned()),
            ];
            leaf.prop_recursive(3, 24, 4, |value| {
                prop_oneof![
                    proptest::collection::vec(value.clone(), 0..4).prop_map(|values| format!("[{}]", values.join(","))),
                    proptest::collection::vec((key_text(), value), 0..4).prop_map(|fields| {
                        let body: Vec<String> = fields
                            .into_iter()
                            .map(|(key, value)| format!("\"{key}\":{value}"))
                            .collect();
                        format!("{{{}}}", body.join(","))
                    }),
                ]
            })
        }

        fn line_text() -> impl Strategy<Value = String> {
            let field = (whitespace(), key_text(), whitespace(), whitespace(), value_text());
            (
                whitespace(),
                proptest::collection::vec(field, 0..6),
                whitespace(),
                proptest::option::weighted(0.08, prop_oneof![Just("x"), Just(" {}"), Just(",")]),
                any::<u16>(),
                proptest::bool::weighted(0.08),
            )
                .prop_map(|(lead, fields, trail, junk, cut, truncate)| {
                    let body: Vec<String> = fields
                        .into_iter()
                        .map(|(before, key, after_key, before_value, value)| {
                            format!("{before}\"{key}\"{after_key}:{before_value}{value}")
                        })
                        .collect();
                    let mut line = format!("{lead}{{{}}}{trail}{}", body.join(","), junk.unwrap_or_default());
                    if truncate {
                        let mut at = (cut as usize) % (line.len() + 1);
                        while !line.is_char_boundary(at) {
                            at -= 1;
                        }
                        line.truncate(at);
                    }
                    line
                })
        }

        proptest::proptest! {
            #![proptest_config(proptest::prelude::ProptestConfig {
                cases: 192,
                ..proptest::prelude::ProptestConfig::default()
            })]
            /// Sequences of random lines, decoded with carried state, must match
            /// serde_json's values bit for bit and its errors byte for byte.
            #[test]
            fn random_line_sequences_match_serde(
                lines in proptest::collection::vec(line_text(), 1..10),
            ) {
                let projection = projection(&[&["a"], &["b"], &["s"], &["n", "x"], &[""], &["é"]]);
                assert_readers_match_serde(&lines, &projection);
            }
        }
    }

    #[test]
    fn nested_projection_preserves_full_decoding_validation_errors() {
        let projection = projection(&[&["n", "x"]]);
        let mut indices = KeyResolver::new(&["n"]);
        let columns_projection = vec![projection.fields()["n"].clone()];
        let mut inputs = vec![
            r#"{"n":{"x":1,"drop":1e9999}}"#.to_owned(),
            r#"{"n":{"x":1,"drop":"\uD800"}}"#.to_owned(),
            r#"{"n":{"x":1,"drop":{"\uD800":0}}}"#.to_owned(),
            r#"{"n":{"x":1,"drop":[1,]}}"#.to_owned(),
            r#"{"n":{"x":1,"drop":1e100}}"#.to_owned(),
        ];
        for depth in [124, 125, 126, 127, 128, 160] {
            inputs.push(format!(
                "{{\"n\":{{\"x\":1,\"drop\":{}0{}}}}}",
                "[".repeat(depth),
                "]".repeat(depth)
            ));
        }
        for input in inputs {
            let expected = parse_record(&input, None).err().map(|error| error.to_string());
            let actual = parse_record(&input, Some(&projection))
                .err()
                .map(|error| error.to_string());
            assert_eq!(actual, expected, "row: {input}");
            let mut columns = [JsonColumnBuilder::new()];
            let actual = parse_projected_columns(&input, &mut indices, &mut columns, Some(&columns_projection))
                .err()
                .map(|error| error.to_string());
            assert_eq!(actual, expected, "column: {input}");
        }
    }
}
