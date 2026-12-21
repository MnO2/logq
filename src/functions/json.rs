//! JSON functions: extracting values and scalars from JSON strings by path.

use crate::common::types::Value;
use crate::execution::types::ExpressionError;
use crate::functions::registry::{Arity, FunctionDef, FunctionRegistry, NullHandling, RegistryError};
use serde_json::Value as JsonValue;

fn parse_json(input: &str) -> Result<JsonValue, ExpressionError> {
    serde_json::from_str(input).map_err(|_| ExpressionError::InvalidArguments)
}

fn skip_json_ws(bytes: &[u8], i: &mut usize) {
    while let Some(&b) = bytes.get(*i) {
        if matches!(b, b' ' | b'\t' | b'\r' | b'\n') {
            *i += 1;
        } else {
            break;
        }
    }
}

fn skip_json_string(bytes: &[u8], i: &mut usize) {
    *i += 1; // opening '"'
    while let Some(&b) = bytes.get(*i) {
        *i += 1;
        if b == b'\\' {
            *i += 1;
        } else if b == b'"' {
            break;
        }
    }
}

fn skip_json_value(bytes: &[u8], i: &mut usize) {
    match bytes.get(*i).copied() {
        Some(b'"') => skip_json_string(bytes, i),
        Some(b'[' | b'{') => {
            let mut depth = 0usize;
            while let Some(&b) = bytes.get(*i) {
                match b {
                    b'"' => skip_json_string(bytes, i),
                    b'[' | b'{' => {
                        depth += 1;
                        *i += 1;
                    }
                    b']' | b'}' => {
                        *i += 1;
                        depth -= 1;
                        if depth == 0 {
                            break;
                        }
                    }
                    _ => *i += 1,
                }
            }
        }
        _ => {
            while let Some(&b) = bytes.get(*i) {
                if matches!(b, b' ' | b'\t' | b'\r' | b'\n' | b',' | b']' | b'}') {
                    break;
                }
                *i += 1;
            }
        }
    }
}

/// Extract the raw source slices for each top-level member of an already-validated JSON array.
/// Preserves exact integer tokens outside `i64`/`u64` that `serde_json::Value` rounds to `f64`.
fn top_level_array_raw_members(json: &str) -> Vec<&str> {
    let bytes = json.as_bytes();
    let mut i = 0;
    skip_json_ws(bytes, &mut i);
    if bytes.get(i) != Some(&b'[') {
        debug_assert_eq!(bytes.get(i), Some(&b'['));
        return Vec::new();
    }
    i += 1;
    skip_json_ws(bytes, &mut i);
    let mut members = Vec::new();
    if bytes.get(i) == Some(&b']') {
        return members;
    }
    while i < bytes.len() {
        let start = i;
        skip_json_value(bytes, &mut i);
        members.push(&json[start..i]);
        skip_json_ws(bytes, &mut i);
        if bytes.get(i) == Some(&b',') {
            i += 1;
            skip_json_ws(bytes, &mut i);
        } else {
            break;
        }
    }
    members
}

/// Matches `json_tokenizer`'s distinction: tokens without `.`, `e`, or `E` are exact integers;
/// tokens containing a decimal point or exponent are binary64 floats.
fn is_json_integer_token(raw: &str) -> bool {
    !raw.bytes().any(|b| matches!(b, b'.' | b'e' | b'E'))
}

fn json_number_matches_int(raw: &str, num: &serde_json::Number, target: i64) -> bool {
    if is_json_integer_token(raw) {
        // Valid JSON integers have no leading '+' or leading zeros (aside from "0" / "-0").
        // `str::parse::<i64>` maps "-0" to 0 and rejects every integer outside `i64::MIN..=i64::MAX`.
        raw.parse::<i64>() == Ok(target)
    } else {
        num.as_f64().and_then(crate::common::types::f64_to_exact_i64) == Some(target)
    }
}

fn json_number_matches_float(raw: &str, num: &serde_json::Number, target: ordered_float::OrderedFloat<f64>) -> bool {
    if is_json_integer_token(raw) {
        let fv = target.into_inner();
        if let Some(mi) = num.as_i64() {
            crate::common::types::f64_to_exact_i64(fv) == Some(mi)
        } else if let Some(mu) = num.as_u64() {
            fv.is_finite() && fv.trunc() == fv && (0.0..18_446_744_073_709_551_616.0).contains(&fv) && (fv as u64) == mu
        } else if !fv.is_finite() || fv.trunc() != fv {
            false
        } else {
            let canonical_raw = if raw == "-0" { "0" } else { raw };
            if fv == 0.0 {
                canonical_raw == "0"
            } else {
                // `format!("{fv:.0}")` renders the exact mathematical integer of a finite integral f64.
                canonical_raw == format!("{fv:.0}")
            }
        }
    } else {
        num.as_f64().is_some_and(|mf| ordered_float::OrderedFloat(mf) == target)
    }
}

enum PathSegment {
    Key(String),
    Index(usize),
}

fn parse_quoted_key(input: &str) -> Result<(String, &str), ExpressionError> {
    let bytes = input.as_bytes();
    let quote = *bytes.first().ok_or(ExpressionError::InvalidArguments)?;
    let mut i = 1usize;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\\' {
            i += 2;
            continue;
        }
        if b == quote {
            let raw = &input[..=i];
            let rest = &input[i + 1..];
            let decoded = if quote == b'"' {
                serde_json::from_str::<String>(raw).map_err(|_| ExpressionError::InvalidArguments)?
            } else {
                let mut out = String::with_capacity(i - 1);
                let mut chars = input[1..i].chars();
                while let Some(ch) = chars.next() {
                    if ch == '\\' {
                        match chars.next() {
                            Some('\\') => out.push('\\'),
                            Some('\'') => out.push('\''),
                            Some('"') => out.push('"'),
                            Some('n') => out.push('\n'),
                            Some('r') => out.push('\r'),
                            Some('t') => out.push('\t'),
                            _ => return Err(ExpressionError::InvalidArguments),
                        }
                    } else {
                        out.push(ch);
                    }
                }
                out
            };
            return Ok((decoded, rest));
        }
        i += 1;
    }
    Err(ExpressionError::InvalidArguments)
}

/// Parse a supported JSONPath expression into segments.
///
/// Supported syntax:
/// - `$` — root value
/// - `$.key`, `$."quoted.key"`, `$.'quoted.key'` — object member
/// - `$[0]` — non-negative integer array index
/// - `$["quoted-key"]`, `$['quoted-key']` — bracket-quoted object member
///
/// Returns [`ExpressionError::InvalidArguments`] for malformed or unsupported paths (such as
/// missing `$`, `$[*]`, `$.a[-1]`, `$.a[foo]`, or `$..a`).
fn parse_json_path(path: &str) -> Result<Vec<PathSegment>, ExpressionError> {
    let mut rest = path.trim().strip_prefix('$').ok_or(ExpressionError::InvalidArguments)?;
    let mut segments = Vec::new();
    while !rest.is_empty() {
        if let Some(after_dot) = rest.strip_prefix('.') {
            if after_dot.starts_with(['"', '\'']) {
                let (key, next) = parse_quoted_key(after_dot)?;
                segments.push(PathSegment::Key(key));
                rest = next;
            } else {
                let end = after_dot
                    .find(|c: char| matches!(c, '.' | '[' | ']' | '"' | '\'' | '*') || c.is_whitespace())
                    .unwrap_or(after_dot.len());
                if end == 0 {
                    return Err(ExpressionError::InvalidArguments);
                }
                segments.push(PathSegment::Key(after_dot[..end].to_string()));
                rest = &after_dot[end..];
            }
        } else if let Some(after_bracket) = rest.strip_prefix('[') {
            if after_bracket.starts_with(['"', '\'']) {
                let (key, next) = parse_quoted_key(after_bracket)?;
                rest = next.strip_prefix(']').ok_or(ExpressionError::InvalidArguments)?;
                segments.push(PathSegment::Key(key));
            } else {
                let (idx_str, next) = after_bracket.split_once(']').ok_or(ExpressionError::InvalidArguments)?;
                if idx_str.is_empty() || !idx_str.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(ExpressionError::InvalidArguments);
                }
                let idx = idx_str
                    .parse::<usize>()
                    .map_err(|_| ExpressionError::InvalidArguments)?;
                segments.push(PathSegment::Index(idx));
                rest = next;
            }
        } else {
            return Err(ExpressionError::InvalidArguments);
        }
    }
    Ok(segments)
}

/// Navigate an already-validated JSON document without rounding large numeric tokens.
/// Uses last-key-wins on duplicate object keys to match `serde_json::Value`.
fn json_navigate_raw<'a>(json: &'a str, segments: &[PathSegment]) -> Option<&'a str> {
    let bytes = json.as_bytes();
    let mut i = 0;
    skip_json_ws(bytes, &mut i);
    let start = i;
    skip_json_value(bytes, &mut i);
    let mut current = &json[start..i];
    for segment in segments {
        let b = current.as_bytes();
        match segment {
            PathSegment::Key(target) => {
                if b.first() != Some(&b'{') {
                    return None;
                }
                let mut pos = 1;
                skip_json_ws(b, &mut pos);
                let mut found = None;
                if b.get(pos) == Some(&b'}') {
                    return None;
                }
                while pos < b.len() {
                    let key_start = pos;
                    skip_json_string(b, &mut pos);
                    let raw_key = &current[key_start..pos];
                    skip_json_ws(b, &mut pos);
                    if b.get(pos) != Some(&b':') {
                        return None;
                    }
                    pos += 1;
                    skip_json_ws(b, &mut pos);
                    let val_start = pos;
                    skip_json_value(b, &mut pos);
                    let val_slice = &current[val_start..pos];
                    let key_inner = &raw_key[1..raw_key.len() - 1];
                    let matches_key = if key_inner.contains('\\') {
                        serde_json::from_str::<String>(raw_key)
                            .ok()
                            .is_some_and(|decoded| decoded == *target)
                    } else {
                        key_inner == target.as_str()
                    };
                    if matches_key {
                        found = Some(val_slice);
                    }
                    skip_json_ws(b, &mut pos);
                    if b.get(pos) == Some(&b',') {
                        pos += 1;
                        skip_json_ws(b, &mut pos);
                    } else {
                        break;
                    }
                }
                current = found?;
            }
            PathSegment::Index(target) => {
                if b.first() != Some(&b'[') {
                    return None;
                }
                let mut pos = 1;
                skip_json_ws(b, &mut pos);
                if b.get(pos) == Some(&b']') {
                    return None;
                }
                let mut idx = 0usize;
                let mut found = None;
                while pos < b.len() {
                    let val_start = pos;
                    skip_json_value(b, &mut pos);
                    if idx == *target {
                        found = Some(&current[val_start..pos]);
                        break;
                    }
                    idx += 1;
                    skip_json_ws(b, &mut pos);
                    if b.get(pos) == Some(&b',') {
                        pos += 1;
                        skip_json_ws(b, &mut pos);
                    } else {
                        break;
                    }
                }
                current = found?;
            }
        }
    }
    Some(current)
}

/// Remove JSON whitespace outside string literals while keeping every numeric token verbatim.
fn compact_json_raw(raw: &str) -> String {
    let bytes = raw.as_bytes();
    if !bytes.iter().any(|b| matches!(b, b' ' | b'\t' | b'\r' | b'\n')) {
        return raw.to_string();
    }
    let mut out = String::with_capacity(raw.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'"' => {
                let start = i;
                skip_json_string(bytes, &mut i);
                out.push_str(&raw[start..i]);
            }
            b' ' | b'\t' | b'\r' | b'\n' => i += 1,
            _ => {
                let start = i;
                i += 1;
                while i < bytes.len() && !matches!(bytes[i], b'"' | b' ' | b'\t' | b'\r' | b'\n') {
                    i += 1;
                }
                out.push_str(&raw[start..i]);
            }
        }
    }
    out
}

fn json_navigate<'a>(value: &'a JsonValue, segments: &[PathSegment]) -> Option<&'a JsonValue> {
    let mut current = value;
    for segment in segments {
        current = match segment {
            PathSegment::Key(key) => current.get(key)?,
            PathSegment::Index(idx) => current.get(*idx)?,
        };
    }
    Some(current)
}

pub fn register(registry: &mut FunctionRegistry) -> Result<(), RegistryError> {
    // json_extract: json_extract(json_string, json_path) -> String (JSON value) or Null
    registry.register(FunctionDef {
        name: "json_extract".to_string(),
        arity: Arity::Exact(2),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match (&args[0], &args[1]) {
            (Value::String(json_str), Value::String(path)) => {
                let segments = parse_json_path(path)?;
                let _ = parse_json(json_str)?;
                match json_navigate_raw(json_str, &segments) {
                    Some(raw) => Ok(Value::String(compact_json_raw(raw).into())),
                    None => Ok(Value::Null),
                }
            }
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // json_extract_scalar: json_extract_scalar(json_string, json_path) -> String or Null
    registry.register(FunctionDef {
        name: "json_extract_scalar".to_string(),
        arity: Arity::Exact(2),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match (&args[0], &args[1]) {
            (Value::String(json_str), Value::String(path)) => {
                let segments = parse_json_path(path)?;
                let _ = parse_json(json_str)?;
                match json_navigate_raw(json_str, &segments) {
                    Some(raw) => match raw.as_bytes().first().copied() {
                        Some(b'"') => {
                            let s =
                                serde_json::from_str::<String>(raw).map_err(|_| ExpressionError::InvalidArguments)?;
                            Ok(Value::String(s.into()))
                        }
                        Some(b't') => Ok(Value::String("true".into())),
                        Some(b'f') => Ok(Value::String("false".into())),
                        Some(b'n' | b'{' | b'[') | None => Ok(Value::Null),
                        _ => Ok(Value::String(raw.into())),
                    },
                    None => Ok(Value::Null),
                }
            }
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // json_array_length: json_array_length(json_string) -> Int or Null
    registry.register(FunctionDef {
        name: "json_array_length".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match &args[0] {
            Value::String(json_str) => match parse_json(json_str)? {
                JsonValue::Array(arr) => Ok(Value::Int(arr.len() as i64)),
                _ => Ok(Value::Null),
            },
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // json_array_contains: json_array_contains(json_string, value) -> Boolean
    registry.register(FunctionDef {
        name: "json_array_contains".to_string(),
        arity: Arity::Exact(2),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match &args[0] {
            Value::String(json_str) => {
                let JsonValue::Array(members) = parse_json(json_str)? else {
                    return Ok(Value::Boolean(false));
                };
                let found = match &args[1] {
                    Value::String(s) => members
                        .iter()
                        .any(|member| matches!(member, JsonValue::String(ms) if ms.as_str() == s.as_str())),
                    Value::Boolean(b) => members
                        .iter()
                        .any(|member| matches!(member, JsonValue::Bool(mb) if mb == b)),
                    Value::Int(i) => {
                        let raw_members = top_level_array_raw_members(json_str);
                        debug_assert_eq!(raw_members.len(), members.len());
                        members.iter().zip(raw_members).any(|(member, raw)| {
                            matches!(member, JsonValue::Number(num) if json_number_matches_int(raw, num, *i))
                        })
                    }
                    Value::Float(f) => {
                        let raw_members = top_level_array_raw_members(json_str);
                        debug_assert_eq!(raw_members.len(), members.len());
                        members.iter().zip(raw_members).any(|(member, raw)| {
                            matches!(member, JsonValue::Number(num) if json_number_matches_float(raw, num, *f))
                        })
                    }
                    _ => false,
                };
                Ok(Value::Boolean(found))
            }
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // json_size: json_size(json_string, json_path) -> Int or Null
    registry.register(FunctionDef {
        name: "json_size".to_string(),
        arity: Arity::Exact(2),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match (&args[0], &args[1]) {
            (Value::String(json_str), Value::String(path)) => {
                let segments = parse_json_path(path)?;
                let parsed = parse_json(json_str)?;
                match json_navigate(&parsed, &segments) {
                    Some(JsonValue::Array(arr)) => Ok(Value::Int(arr.len() as i64)),
                    Some(JsonValue::Object(obj)) => Ok(Value::Int(obj.len() as i64)),
                    Some(_) => Ok(Value::Int(0)),
                    None => Ok(Value::Null),
                }
            }
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // json_format: json_format(value) -> String (valid JSON encoding of any Value)
    registry.register(FunctionDef {
        name: "json_format".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| {
            let encoded = serde_json::to_string(&crate::app::JsonValue(&args[0]))
                .map_err(|_| ExpressionError::InvalidArguments)?;
            Ok(Value::String(encoded.into()))
        }),
    })?;

    // json_parse: json_parse(string) -> String
    registry.register(FunctionDef {
        name: "json_parse".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match &args[0] {
            Value::String(s) => {
                // Validate that the string is valid JSON
                parse_json(s)?;
                Ok(Value::String(s.clone()))
            }
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // is_json_scalar: is_json_scalar(json_string) -> Boolean
    registry.register(FunctionDef {
        name: "is_json_scalar".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match &args[0] {
            Value::String(json_str) => {
                let parsed = parse_json(json_str)?;
                let is_scalar = parsed.is_string() || parsed.is_number() || parsed.is_boolean() || parsed.is_null();
                Ok(Value::Boolean(is_scalar))
            }
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::types::Value;
    use crate::functions::registry::FunctionRegistry;

    fn make_registry() -> FunctionRegistry {
        let mut r = FunctionRegistry::new();
        register(&mut r).unwrap();
        r
    }

    #[test]
    fn test_json_extract() {
        let r = make_registry();
        let json = r#"{"name": "Alice", "age": 30}"#;
        assert_eq!(
            r.call(
                "json_extract",
                &[Value::String(json.into()), Value::String("$.name".into())]
            ),
            Ok(Value::String("\"Alice\"".into()))
        );
    }

    #[test]
    fn test_json_extract_scalar() {
        let r = make_registry();
        let json = r#"{"name": "Alice", "age": 30}"#;
        assert_eq!(
            r.call(
                "json_extract_scalar",
                &[Value::String(json.into()), Value::String("$.name".into())]
            ),
            Ok(Value::String("Alice".into()))
        );
        assert_eq!(
            r.call(
                "json_extract_scalar",
                &[Value::String(json.into()), Value::String("$.age".into())]
            ),
            Ok(Value::String("30".into()))
        );
    }

    #[test]
    fn test_json_extract_nested() {
        let r = make_registry();
        let json = r#"{"store": {"name": "Books R Us"}}"#;
        assert_eq!(
            r.call(
                "json_extract_scalar",
                &[Value::String(json.into()), Value::String("$.store.name".into())]
            ),
            Ok(Value::String("Books R Us".into()))
        );
    }

    #[test]
    fn test_json_extract_array_index() {
        let r = make_registry();
        let json = r#"{"items": [10, 20, 30]}"#;
        assert_eq!(
            r.call(
                "json_extract_scalar",
                &[Value::String(json.into()), Value::String("$.items[1]".into())]
            ),
            Ok(Value::String("20".into()))
        );
    }

    #[test]
    fn test_json_array_length() {
        let r = make_registry();
        assert_eq!(
            r.call("json_array_length", &[Value::String("[1, 2, 3]".into())]),
            Ok(Value::Int(3))
        );
    }

    #[test]
    fn test_json_array_length_not_array() {
        let r = make_registry();
        assert_eq!(
            r.call("json_array_length", &[Value::String(r#"{"a": 1}"#.into())]),
            Ok(Value::Null)
        );
    }

    #[test]
    fn test_json_array_contains() {
        let r = make_registry();
        assert_eq!(
            r.call(
                "json_array_contains",
                &[Value::String("[1, 2, 3]".into()), Value::Int(2)]
            ),
            Ok(Value::Boolean(true))
        );
        assert_eq!(
            r.call(
                "json_array_contains",
                &[Value::String("[1, 2, 3]".into()), Value::Int(5)]
            ),
            Ok(Value::Boolean(false))
        );
    }

    #[test]
    fn test_json_size_array() {
        let r = make_registry();
        assert_eq!(
            r.call(
                "json_size",
                &[Value::String("[1, 2, 3]".into()), Value::String("$".into())]
            ),
            Ok(Value::Int(3))
        );
    }

    #[test]
    fn test_json_size_object() {
        let r = make_registry();
        assert_eq!(
            r.call(
                "json_size",
                &[Value::String(r#"{"a": 1, "b": 2}"#.into()), Value::String("$".into())]
            ),
            Ok(Value::Int(2))
        );
    }

    #[test]
    fn test_json_parse_valid() {
        let r = make_registry();
        assert_eq!(
            r.call("json_parse", &[Value::String(r#"{"a": 1}"#.into())]),
            Ok(Value::String(r#"{"a": 1}"#.into()))
        );
    }

    #[test]
    fn test_json_parse_invalid() {
        let r = make_registry();
        assert!(r.call("json_parse", &[Value::String("not json".into())]).is_err());
    }

    #[test]
    fn test_is_json_scalar() {
        let r = make_registry();
        assert_eq!(
            r.call("is_json_scalar", &[Value::String("42".into())]),
            Ok(Value::Boolean(true))
        );
        assert_eq!(
            r.call("is_json_scalar", &[Value::String(r#""hello""#.into())]),
            Ok(Value::Boolean(true))
        );
        assert_eq!(
            r.call("is_json_scalar", &[Value::String("[1,2]".into())]),
            Ok(Value::Boolean(false))
        );
        assert_eq!(
            r.call("is_json_scalar", &[Value::String(r#"{"a":1}"#.into())]),
            Ok(Value::Boolean(false))
        );
    }

    #[test]
    fn test_json_null_propagation() {
        let r = make_registry();
        assert_eq!(r.call("json_array_length", &[Value::Null]), Ok(Value::Null));
        assert_eq!(r.call("json_array_length", &[Value::Missing]), Ok(Value::Missing));
    }

    #[test]
    fn test_json_array_contains_large_int_and_u64_exactness() {
        let r = make_registry();
        // 2^53 + 1 != 2^53 (must not lossily round JSON i64 via f64)
        assert_eq!(
            r.call(
                "json_array_contains",
                &[
                    Value::String("[9007199254740993]".into()),
                    Value::Int(9_007_199_254_740_992)
                ],
            ),
            Ok(Value::Boolean(false))
        );
        assert_eq!(
            r.call(
                "json_array_contains",
                &[
                    Value::String("[9007199254740993]".into()),
                    Value::Int(9_007_199_254_740_993)
                ],
            ),
            Ok(Value::Boolean(true))
        );
        // i64::MIN + 1 != i64::MIN
        assert_eq!(
            r.call(
                "json_array_contains",
                &[Value::String("[-9223372036854775807]".into()), Value::Int(i64::MIN)],
            ),
            Ok(Value::Boolean(false))
        );
        // JSON u64 > i64::MAX must never match i64 or lossily-rounded f64
        assert_eq!(
            r.call(
                "json_array_contains",
                &[
                    Value::String("[9223372036854775809]".into()),
                    Value::Float(ordered_float::OrderedFloat(9_223_372_036_854_775_808.0)),
                ],
            ),
            Ok(Value::Boolean(false))
        );
        assert_eq!(
            r.call(
                "json_array_contains",
                &[
                    Value::String("[9223372036854775808]".into()),
                    Value::Float(ordered_float::OrderedFloat(9_223_372_036_854_775_808.0)),
                ],
            ),
            Ok(Value::Boolean(true))
        );
        // Exact float-int equality (1 == 1.0, 2^53 == 2^53.0)
        assert_eq!(
            r.call("json_array_contains", &[Value::String("[1.0]".into()), Value::Int(1)],),
            Ok(Value::Boolean(true))
        );
    }

    #[test]
    fn test_json_array_contains_beyond_64bit_integers_and_raw_scan() {
        let r = make_registry();
        let f = |v: f64| Value::Float(ordered_float::OrderedFloat(v));
        let contains = |doc: &str, val: Value| r.call("json_array_contains", &[Value::String(doc.into()), val]);

        // Integers outside i64/u64 must not match via lossy f64 rounding.
        assert_eq!(
            contains("[-9223372036854775809]", Value::Int(i64::MIN)),
            Ok(Value::Boolean(false))
        );
        assert_eq!(
            contains("[-9223372036854775808]", Value::Int(i64::MIN)),
            Ok(Value::Boolean(true))
        );
        assert_eq!(
            contains("[-9223372036854775809]", f(-9_223_372_036_854_775_808.0)),
            Ok(Value::Boolean(false))
        );
        assert_eq!(
            contains("[-9223372036854775808]", f(-9_223_372_036_854_775_808.0)),
            Ok(Value::Boolean(true))
        );
        assert_eq!(
            contains("[18446744073709551617]", f(18_446_744_073_709_551_616.0)),
            Ok(Value::Boolean(false))
        );
        assert_eq!(
            contains("[18446744073709551616]", f(18_446_744_073_709_551_616.0)),
            Ok(Value::Boolean(true))
        );
        assert_eq!(
            contains("[18446744073709551616]", Value::Int(i64::MAX)),
            Ok(Value::Boolean(false))
        );

        // Exact formatting beyond u128 (2^128) and inexact decimal power of 10 (1e23).
        assert_eq!(
            contains(
                "[340282366920938463463374607431768211456]",
                f(340_282_366_920_938_463_463_374_607_431_768_211_456.0),
            ),
            Ok(Value::Boolean(true))
        );
        assert_eq!(
            contains(
                "[340282366920938463463374607431768211457]",
                f(340_282_366_920_938_463_463_374_607_431_768_211_456.0),
            ),
            Ok(Value::Boolean(false))
        );
        assert_eq!(
            contains("[100000000000000000000000]", f(1e23)),
            Ok(Value::Boolean(false))
        );
        assert_eq!(contains("[1e23]", f(1e23)), Ok(Value::Boolean(true)));

        // Signed zero, decimal/exponent tokens, NaN/Inf, strings, booleans, and non-arrays.
        assert_eq!(contains("[-0]", Value::Int(0)), Ok(Value::Boolean(true)));
        assert_eq!(contains("[-0]", f(0.0)), Ok(Value::Boolean(true)));
        assert_eq!(contains("[-0]", f(-0.0)), Ok(Value::Boolean(true)));
        assert_eq!(contains("[1e2]", Value::Int(100)), Ok(Value::Boolean(true)));
        assert_eq!(contains("[0.1]", f(0.1)), Ok(Value::Boolean(true)));
        assert_eq!(contains("[1]", f(f64::NAN)), Ok(Value::Boolean(false)));
        assert_eq!(contains("[1]", f(f64::INFINITY)), Ok(Value::Boolean(false)));
        assert_eq!(contains("[1]", f(f64::NEG_INFINITY)), Ok(Value::Boolean(false)));
        assert!(contains("[1e309]", f(1.0)).is_err());
        assert_eq!(contains("{}", Value::Int(1)), Ok(Value::Boolean(false)));
        assert_eq!(contains(" [ ] ", Value::Int(1)), Ok(Value::Boolean(false)));
        assert_eq!(
            contains(r#"["a", true]"#, Value::String("a".into())),
            Ok(Value::Boolean(true))
        );
        assert_eq!(
            contains(r#"["a", true]"#, Value::Boolean(true)),
            Ok(Value::Boolean(true))
        );

        // Raw-member scanner skips strings with escapes/brackets and nested containers.
        let nested_miss =
            r#" [ "[-9223372036854775808]", "a\"\\,]", {"k": [-9223372036854775808]}, [1, 2], -9223372036854775809 ] "#;
        assert_eq!(contains(nested_miss, Value::Int(i64::MIN)), Ok(Value::Boolean(false)));
        let nested_hit = r#" [ "[-9223372036854775808]", "a\"\\,]", {"k": 1}, [1, 2], -9223372036854775808 ] "#;
        assert_eq!(contains(nested_hit, Value::Int(i64::MIN)), Ok(Value::Boolean(true)));
    }
}
