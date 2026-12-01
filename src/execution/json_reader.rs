//! Decode JSON rows directly into logq values, retaining only required object paths.
//!
//! Discarded values still use `deserialize_any`, rather than `IgnoredAny`, so
//! numeric range checks, string decoding and nesting limits match full decoding.
//! Root keys find their fields through a [`KeyResolver`], which usually confirms the
//! previous row's key order instead of hashing every key.

use crate::common::types::{Value, Variables};
use crate::execution::field_analysis::{JsonFieldProjection, JsonProjection};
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
    fields: hashbrown::HashMap<Box<str>, usize>,
    /// The last key seen at each position, in slots of `PREDICTED_KEY_BYTES` bytes.
    keys: Vec<u8>,
    /// For each position, the remembered key's length (`usize::MAX` when the key was too
    /// long to remember) and its field.
    predictions: Vec<(usize, Option<usize>)>,
    #[cfg(test)]
    misses: usize,
}

impl KeyResolver {
    /// Field `i` is `names[i]`; a repeated name keeps its first index.
    pub(crate) fn new<S: AsRef<str>>(names: &[S]) -> Self {
        let mut fields = hashbrown::HashMap::with_capacity(names.len());
        for (index, name) in names.iter().enumerate() {
            fields.entry(name.as_ref().into()).or_insert(index);
        }
        Self {
            fields,
            keys: Vec::new(),
            predictions: Vec::new(),
            #[cfg(test)]
            misses: 0,
        }
    }

    /// The field of `key`, the key at `position` (counting from zero) in its object.
    #[inline]
    pub(crate) fn resolve(&mut self, position: usize, key: &str) -> Option<usize> {
        if self.fields.is_empty() {
            return None;
        }
        if let Some(&(len, field)) = self.predictions.get(position) {
            let start = position * PREDICTED_KEY_BYTES;
            if len == key.len() && self.keys[start..start + len] == *key.as_bytes() {
                return field;
            }
        }
        self.resolve_and_remember(position, key)
    }

    #[cold]
    #[inline(never)]
    fn resolve_and_remember(&mut self, position: usize, key: &str) -> Option<usize> {
        #[cfg(test)]
        {
            self.misses += 1;
        }
        let field = self.fields.get(key).copied();
        // The object's earlier positions were resolved first, so at most this slot is new.
        if position < MAX_PREDICTED_KEYS && position <= self.predictions.len() {
            if position == self.predictions.len() {
                self.predictions.push((usize::MAX, None));
                self.keys.resize(self.keys.len() + PREDICTED_KEY_BYTES, 0);
            }
            let len = if key.len() <= PREDICTED_KEY_BYTES {
                let start = position * PREDICTED_KEY_BYTES;
                self.keys[start..start + key.len()].copy_from_slice(key.as_bytes());
                key.len()
            } else {
                usize::MAX
            };
            self.predictions[position] = (len, field);
        }
        field
    }

    #[cfg(test)]
    fn remembered_bytes(&self) -> usize {
        self.keys.capacity() + self.predictions.capacity() * size_of::<(usize, Option<usize>)>()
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
        let fields = match &mut self.roots {
            None => RecordFields::All,
            Some((keys, fields)) => RecordFields::Resolved(keys, fields),
        };
        let mut deserializer = serde_json::Deserializer::from_str(line);
        let variables = (&mut deserializer).deserialize_map(RecordVisitor(fields))?;
        deserializer.end()?;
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
pub(crate) fn parse_projected_columns(
    line: &str,
    keys: &mut KeyResolver,
    columns: &mut [JsonColumnBuilder],
    projection: Option<&[JsonFieldProjection]>,
) -> Result<(), serde_json::Error> {
    for column in columns.iter_mut() {
        column.begin_row();
    }
    let mut deserializer = serde_json::Deserializer::from_str(line);
    (&mut deserializer).deserialize_map(ColumnsVisitor {
        keys,
        columns,
        projection,
    })?;
    deserializer.end()
}

struct ColumnsVisitor<'a> {
    keys: &'a mut KeyResolver,
    columns: &'a mut [JsonColumnBuilder],
    projection: Option<&'a [JsonFieldProjection]>,
}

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
        match i32::try_from(value) {
            Ok(value) => self.0.put_int(value),
            Err(_) => self.0.put_float(value as f64 as f32),
        }
        Ok(())
    }

    fn visit_u64<E: serde::de::Error>(self, value: u64) -> Result<(), E> {
        match i32::try_from(value) {
            Ok(value) => self.0.put_int(value),
            Err(_) => self.0.put_float(value as f64 as f32),
        }
        Ok(())
    }

    fn visit_f64<E: serde::de::Error>(self, value: f64) -> Result<(), E> {
        self.0.put_float(value as f32);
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
        Ok(self.keys.resolve(self.position, key))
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
                keys.resolve(position, key).map(|field| Some(&fields[field]))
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
fn insert_preserving_order(variables: &mut Variables, key: Cow<'_, str>, value: Value) {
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
        Ok(MATERIALIZE.then(|| match i32::try_from(value) {
            Ok(value) => Value::Int(value),
            Err(_) => Value::Float(OrderedFloat(value as f64 as f32)),
        }))
    }

    fn visit_u64<E: serde::de::Error>(self, value: u64) -> Result<Self::Value, E> {
        Ok(MATERIALIZE.then(|| match i32::try_from(value) {
            Ok(value) => Value::Int(value),
            Err(_) => Value::Float(OrderedFloat(value as f64 as f32)),
        }))
    }

    fn visit_f64<E: serde::de::Error>(self, value: f64) -> Result<Self::Value, E> {
        Ok(MATERIALIZE.then_some(Value::Float(OrderedFloat(value as f32))))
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
                    proptest::prop_assert_eq!(resolver.resolve(position, &pool[key]), expected);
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
                .map(|(position, key)| resolver.resolve(position, key))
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

    /// `count(*)` wants no fields: no key is compared, looked up or remembered.
    #[test]
    fn key_resolver_without_fields_does_no_work() {
        let mut resolver = KeyResolver::new::<&str>(&[]);
        for _ in 0..3 {
            for (position, key) in ["a", "b", "a", ""].into_iter().enumerate() {
                assert_eq!(resolver.resolve(position, key), None);
            }
        }
        assert_eq!(resolver.misses, 0);
        assert_eq!(resolver.remembered_bytes(), 0);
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
                assert_eq!(resolver.resolve(position, key), expected, "position {position}");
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
        let mut scan = JsonBatchScanOperator::new_projected(Box::new(std::io::Cursor::new(input)), projection.clone());
        let batch = scan.next_batch().unwrap().unwrap();
        assert_eq!(batch.len, rows.len());
        for (index, (row, expected)) in rows.iter().zip(&expected).enumerate() {
            for (name, column) in batch.names.iter().zip(&batch.columns) {
                assert_eq!(
                    BatchToRowAdapter::extract_value(column, index),
                    expected.get(name).cloned().unwrap_or(Value::Missing),
                    "column reader, field {name:?}: {row}"
                );
            }
        }
    }

    /// Decodes every key and value in full, independently of logq's visitors.
    struct FullObject;

    impl<'de> Visitor<'de> for FullObject {
        type Value = ();

        fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
            formatter.write_str("a JSON object")
        }

        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
            while map.next_key::<String>()?.is_some() {
                map.next_value::<serde_json::Value>()?;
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
