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

pub(crate) const INVALID_JSON: &str = "invalid JSON input";

/// Why the decoders refused `line`: it is not JSON, or it is a JSON value other than the object
/// a record is. Only a failing or skipped line gets here.
#[cold]
pub(crate) fn line_error(line: &str) -> &'static str {
    if serde_json::from_str::<serde::de::IgnoredAny>(line).is_err() {
        return INVALID_JSON;
    }
    match line.trim_start().bytes().next() {
        Some(b'[') => "expected a JSON object, found an array",
        Some(b'"') => "expected a JSON object, found a string",
        Some(b't' | b'f') => "expected a JSON object, found a boolean",
        Some(b'n') => "expected a JSON object, found null",
        Some(b'-' | b'0'..=b'9') => "expected a JSON object, found a number",
        // An object with a value the engine does not take, such as an integer beyond 64 bits.
        _ => INVALID_JSON,
    }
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

/// Non-mutating check whether `line` decodes cleanly as a JSON object record (matching
/// [`RecordDecoder::decode`]), used by `Reader::has_buffered_input` under `--on-error skip`.
pub(crate) fn is_valid_record_line(line: &str) -> bool {
    match crate::execution::json_tokenizer::decode_fast(line, None) {
        Ok(_) => true,
        Err(crate::execution::json_tokenizer::FastError::NumberOutOfRange) => false,
        Err(crate::execution::json_tokenizer::FastError::Bail) => {
            let mut deserializer = serde_json::Deserializer::from_str(line);
            (&mut deserializer)
                .deserialize_map(RecordVisitor(RecordFields::All))
                .is_ok()
                && deserializer.end().is_ok()
        }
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
#[path = "json_reader_tests.rs"]
mod tests;
