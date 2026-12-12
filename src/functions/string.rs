//! String functions: concatenation, case, length in characters, substring, trim, padding, search and splitting.

use crate::common::types::Value;
use crate::execution::types::ExpressionError;
use crate::functions::registry::{Arity, BuiltinKernel, FunctionDef, FunctionRegistry, NullHandling, RegistryError};

/// The part of a string that `substring(s, start[, length])` returns, as the number of
/// characters to skip and then to take (all the rest without a length).
///
/// `start` counts characters from 1, or back from the end of the string when it is negative. The
/// window may open before the string, and only its part inside is returned: `('hello', 0, 2)` is
/// `h` and `('hello', -3, 2)` is `ll`, as in DuckDB. A length below 1 takes nothing. `count` gives
/// the string's length in characters and is called only when `start` needs it.
pub(crate) fn substring_window(
    start: i64,
    length: Option<i64>,
    count: impl FnOnce() -> usize,
) -> (usize, Option<usize>) {
    let characters = |n: i64| usize::try_from(n.max(0)).unwrap_or(usize::MAX);
    // The window's first position counted from 0, negative before the string.
    let first = if start < 0 {
        start.saturating_add(i64::try_from(count()).unwrap_or(i64::MAX))
    } else {
        start - 1
    };
    let skip = first.max(0);
    let take = length.map(|length| characters(first.saturating_add(length.max(0)).saturating_sub(skip)));
    (characters(skip), take)
}

pub fn register(registry: &mut FunctionRegistry) -> Result<(), RegistryError> {
    // Concat: binary string concatenation operator
    registry.register_builtin(
        BuiltinKernel::Concat,
        FunctionDef {
            name: "Concat".to_string(),
            arity: Arity::Exact(2),
            null_handling: NullHandling::Propagate,
            func: Box::new(|args| match (&args[0], &args[1]) {
                (Value::String(a), Value::String(b)) => {
                    let mut result = a.clone();
                    result.push_str(b);
                    Ok(Value::String(result))
                }
                _ => Err(ExpressionError::InvalidArguments),
            }),
        },
    )?;

    // upper: convert string to uppercase
    registry.register_builtin(
        BuiltinKernel::Upper,
        FunctionDef {
            name: "upper".to_string(),
            arity: Arity::Exact(1),
            null_handling: NullHandling::Propagate,
            func: Box::new(|args| match &args[0] {
                Value::String(s) => Ok(Value::String(s.to_uppercase())),
                _ => Err(ExpressionError::InvalidArguments),
            }),
        },
    )?;

    // lower: convert string to lowercase
    registry.register_builtin(
        BuiltinKernel::Lower,
        FunctionDef {
            name: "lower".to_string(),
            arity: Arity::Exact(1),
            null_handling: NullHandling::Propagate,
            func: Box::new(|args| match &args[0] {
                Value::String(s) => Ok(Value::String(s.to_lowercase())),
                _ => Err(ExpressionError::InvalidArguments),
            }),
        },
    )?;

    // char_length: return character length of string
    registry.register_builtin(
        BuiltinKernel::CharLength,
        FunctionDef {
            name: "char_length".to_string(),
            arity: Arity::Exact(1),
            null_handling: NullHandling::Propagate,
            func: Box::new(|args| match &args[0] {
                Value::String(s) => i64::try_from(s.chars().count())
                    .map(Value::Int)
                    .map_err(|_| ExpressionError::NumericOverflow),
                _ => Err(ExpressionError::InvalidArguments),
            }),
        },
    )?;

    // character_length: alias for char_length
    registry.register_builtin(
        BuiltinKernel::CharLength,
        FunctionDef {
            name: "character_length".to_string(),
            arity: Arity::Exact(1),
            null_handling: NullHandling::Propagate,
            func: Box::new(|args| match &args[0] {
                Value::String(s) => i64::try_from(s.chars().count())
                    .map(Value::Int)
                    .map_err(|_| ExpressionError::NumericOverflow),
                _ => Err(ExpressionError::InvalidArguments),
            }),
        },
    )?;

    // length: alias for char_length
    registry.register_builtin(
        BuiltinKernel::CharLength,
        FunctionDef {
            name: "length".to_string(),
            arity: Arity::Exact(1),
            null_handling: NullHandling::Propagate,
            func: Box::new(|args| match &args[0] {
                Value::String(s) => i64::try_from(s.chars().count())
                    .map(Value::Int)
                    .map_err(|_| ExpressionError::NumericOverflow),
                _ => Err(ExpressionError::InvalidArguments),
            }),
        },
    )?;

    // substring & substr: SUBSTRING(str, start) or SUBSTRING(str, start, length); see `substring_window`
    for name in ["substring", "substr"] {
        registry.register_builtin(
            BuiltinKernel::Substring,
            FunctionDef {
                name: name.to_string(),
                arity: Arity::Range(2, 3),
                null_handling: NullHandling::Propagate,
                func: Box::new(|args| match &args[0] {
                    Value::String(s) => {
                        let (start, length) = match args {
                            [_, Value::Int(start)] => (*start, None),
                            [_, Value::Int(start), Value::Int(length)] => (*start, Some(*length)),
                            _ => return Err(ExpressionError::InvalidArguments),
                        };
                        let (skip, take) = substring_window(start, length, || s.chars().count());
                        Ok(Value::String(
                            s.chars().skip(skip).take(take.unwrap_or(usize::MAX)).collect(),
                        ))
                    }
                    _ => Err(ExpressionError::InvalidArguments),
                }),
            },
        )?;
    }

    // trim: trim whitespace from both ends
    registry.register_builtin(
        BuiltinKernel::Trim,
        FunctionDef {
            name: "trim".to_string(),
            arity: Arity::Exact(1),
            null_handling: NullHandling::Propagate,
            func: Box::new(|args| match &args[0] {
                Value::String(s) => Ok(Value::String(s.trim().into())),
                _ => Err(ExpressionError::InvalidArguments),
            }),
        },
    )?;

    // replace: replace(string, search, replacement) → String
    registry.register_builtin(
        BuiltinKernel::Replace,
        FunctionDef {
            name: "replace".to_string(),
            arity: Arity::Exact(3),
            null_handling: NullHandling::Propagate,
            func: Box::new(|args| match (&args[0], &args[1], &args[2]) {
                (Value::String(s), Value::String(search), Value::String(replacement)) => {
                    Ok(Value::String(s.replace(search.as_str(), replacement.as_str()).into()))
                }
                _ => Err(ExpressionError::InvalidArguments),
            }),
        },
    )?;

    // reverse: reverse(string) → String, or reverse(array) → Array
    registry.register(FunctionDef {
        name: "reverse".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match &args[0] {
            Value::String(s) => Ok(Value::String(s.chars().rev().collect::<String>().into())),
            Value::Array(a) => {
                let mut reversed = a.clone();
                reversed.reverse();
                Ok(Value::Array(reversed))
            }
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // Upper bound on dynamically repeated/padded string output to prevent OOM panics from
    // queries such as `repeat('a', 9223372036854775807)`.
    const MAX_GENERATED_STRING_BYTES: usize = 16 * 1024 * 1024;

    // repeat: repeat(string, count) → String
    registry.register(FunctionDef {
        name: "repeat".to_string(),
        arity: Arity::Exact(2),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match (&args[0], &args[1]) {
            (Value::String(s), Value::Int(n)) => {
                if *n <= 0 || s.is_empty() {
                    return Ok(Value::String(Default::default()));
                }
                let Ok(count) = usize::try_from(*n) else {
                    return Err(ExpressionError::InvalidArguments);
                };
                if s.len()
                    .checked_mul(count)
                    .is_none_or(|total| total > MAX_GENERATED_STRING_BYTES)
                {
                    return Err(ExpressionError::InvalidArguments);
                }
                Ok(Value::String(s.repeat(count)))
            }
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // lpad: lpad(string, size [, pad_string]) → String
    registry.register(FunctionDef {
        name: "lpad".to_string(),
        arity: Arity::Range(2, 3),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match &args[0] {
            Value::String(s) => {
                let size = match &args[1] {
                    Value::Int(n) if *n <= 0 => 0usize,
                    Value::Int(n) => usize::try_from(*n).map_err(|_| ExpressionError::InvalidArguments)?,
                    _ => return Err(ExpressionError::InvalidArguments),
                };
                let pad = if args.len() == 3 {
                    match &args[2] {
                        Value::String(p) => p.to_string(),
                        _ => return Err(ExpressionError::InvalidArguments),
                    }
                } else {
                    " ".to_string()
                };
                let char_len = s.chars().count();
                if char_len >= size {
                    // Truncate to size
                    Ok(Value::String(s.chars().take(size).collect::<String>().into()))
                } else {
                    let needed = size - char_len;
                    let pad_chars: Vec<char> = pad.chars().collect();
                    if pad_chars.is_empty() {
                        return Ok(Value::String(s.clone()));
                    }
                    let max_pad_char_bytes = pad_chars.iter().map(|c| c.len_utf8()).max().unwrap_or(1);
                    if needed
                        .checked_mul(max_pad_char_bytes)
                        .and_then(|b| b.checked_add(s.len()))
                        .is_none_or(|total| total > MAX_GENERATED_STRING_BYTES)
                    {
                        return Err(ExpressionError::InvalidArguments);
                    }
                    let mut prefix = String::new();
                    for i in 0..needed {
                        prefix.push(pad_chars[i % pad_chars.len()]);
                    }
                    prefix.push_str(s);
                    Ok(Value::String(prefix.into()))
                }
            }
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // rpad: rpad(string, size [, pad_string]) → String
    registry.register(FunctionDef {
        name: "rpad".to_string(),
        arity: Arity::Range(2, 3),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match &args[0] {
            Value::String(s) => {
                let size = match &args[1] {
                    Value::Int(n) if *n <= 0 => 0usize,
                    Value::Int(n) => usize::try_from(*n).map_err(|_| ExpressionError::InvalidArguments)?,
                    _ => return Err(ExpressionError::InvalidArguments),
                };
                let pad = if args.len() == 3 {
                    match &args[2] {
                        Value::String(p) => p.to_string(),
                        _ => return Err(ExpressionError::InvalidArguments),
                    }
                } else {
                    " ".to_string()
                };
                let char_len = s.chars().count();
                if char_len >= size {
                    Ok(Value::String(s.chars().take(size).collect::<String>().into()))
                } else {
                    let needed = size - char_len;
                    let pad_chars: Vec<char> = pad.chars().collect();
                    if pad_chars.is_empty() {
                        return Ok(Value::String(s.clone()));
                    }
                    let max_pad_char_bytes = pad_chars.iter().map(|c| c.len_utf8()).max().unwrap_or(1);
                    if needed
                        .checked_mul(max_pad_char_bytes)
                        .and_then(|b| b.checked_add(s.len()))
                        .is_none_or(|total| total > MAX_GENERATED_STRING_BYTES)
                    {
                        return Err(ExpressionError::InvalidArguments);
                    }
                    let mut result = s.to_string();
                    for i in 0..needed {
                        result.push(pad_chars[i % pad_chars.len()]);
                    }
                    Ok(Value::String(result.into()))
                }
            }
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // ltrim: trim leading whitespace
    registry.register_builtin(
        BuiltinKernel::LTrim,
        FunctionDef {
            name: "ltrim".to_string(),
            arity: Arity::Exact(1),
            null_handling: NullHandling::Propagate,
            func: Box::new(|args| match &args[0] {
                Value::String(s) => Ok(Value::String(s.trim_start().into())),
                _ => Err(ExpressionError::InvalidArguments),
            }),
        },
    )?;

    // rtrim: trim trailing whitespace
    registry.register_builtin(
        BuiltinKernel::RTrim,
        FunctionDef {
            name: "rtrim".to_string(),
            arity: Arity::Exact(1),
            null_handling: NullHandling::Propagate,
            func: Box::new(|args| match &args[0] {
                Value::String(s) => Ok(Value::String(s.trim_end().into())),
                _ => Err(ExpressionError::InvalidArguments),
            }),
        },
    )?;

    // position / strpos: position(string, substring) → Int (1-based, 0 if not found)
    registry.register_builtin(
        BuiltinKernel::Position,
        FunctionDef {
            name: "position".to_string(),
            arity: Arity::Exact(2),
            null_handling: NullHandling::Propagate,
            func: Box::new(|args| match (&args[0], &args[1]) {
                (Value::String(s), Value::String(sub)) => {
                    match s.find(sub.as_str()) {
                        Some(byte_pos) => {
                            // Convert byte position to 1-based character position
                            let char_pos = s[..byte_pos].chars().count() + 1;
                            Ok(Value::Int(char_pos as i64))
                        }
                        None => Ok(Value::Int(0)),
                    }
                }
                _ => Err(ExpressionError::InvalidArguments),
            }),
        },
    )?;

    // strpos: alias for position (same arg order: string, substring)
    registry.register_builtin(
        BuiltinKernel::Position,
        FunctionDef {
            name: "strpos".to_string(),
            arity: Arity::Exact(2),
            null_handling: NullHandling::Propagate,
            func: Box::new(|args| match (&args[0], &args[1]) {
                (Value::String(s), Value::String(sub)) => match s.find(sub.as_str()) {
                    Some(byte_pos) => {
                        let char_pos = s[..byte_pos].chars().count() + 1;
                        Ok(Value::Int(char_pos as i64))
                    }
                    None => Ok(Value::Int(0)),
                },
                _ => Err(ExpressionError::InvalidArguments),
            }),
        },
    )?;

    // starts_with: starts_with(string, prefix) → Boolean
    registry.register_builtin(
        BuiltinKernel::StartsWith,
        FunctionDef {
            name: "starts_with".to_string(),
            arity: Arity::Exact(2),
            null_handling: NullHandling::Propagate,
            func: Box::new(|args| match (&args[0], &args[1]) {
                (Value::String(s), Value::String(prefix)) => Ok(Value::Boolean(s.starts_with(prefix.as_str()))),
                _ => Err(ExpressionError::InvalidArguments),
            }),
        },
    )?;

    // ends_with: ends_with(string, suffix) → Boolean
    registry.register_builtin(
        BuiltinKernel::EndsWith,
        FunctionDef {
            name: "ends_with".to_string(),
            arity: Arity::Exact(2),
            null_handling: NullHandling::Propagate,
            func: Box::new(|args| match (&args[0], &args[1]) {
                (Value::String(s), Value::String(suffix)) => Ok(Value::Boolean(s.ends_with(suffix.as_str()))),
                _ => Err(ExpressionError::InvalidArguments),
            }),
        },
    )?;

    // split: split(string, delimiter) → Array of Strings
    registry.register(FunctionDef {
        name: "split".to_string(),
        arity: Arity::Exact(2),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match (&args[0], &args[1]) {
            (Value::String(s), Value::String(delim)) => {
                let parts: Vec<Value> = s.split(delim.as_str()).map(|part| Value::String(part.into())).collect();
                Ok(Value::Array(parts))
            }
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // split_part: split_part(string, delimiter, index) → String (1-based)
    registry.register_builtin(
        BuiltinKernel::SplitPart,
        FunctionDef {
            name: "split_part".to_string(),
            arity: Arity::Exact(3),
            null_handling: NullHandling::Propagate,
            func: Box::new(|args| match (&args[0], &args[1], &args[2]) {
                (Value::String(s), Value::String(delim), Value::Int(idx)) => {
                    if *idx <= 0 {
                        return Ok(Value::String("".into()));
                    }
                    let part = s.split(delim.as_str()).nth((*idx - 1) as usize).unwrap_or("");
                    Ok(Value::String(part.into()))
                }
                _ => Err(ExpressionError::InvalidArguments),
            }),
        },
    )?;

    // concat_ws: concat_ws(separator, str1, str2, ...) → String
    // Uses Custom null handling to skip null values but propagate null separator
    registry.register(FunctionDef {
        name: "concat_ws".to_string(),
        arity: Arity::Variadic(2),
        null_handling: NullHandling::Custom,
        func: Box::new(|args| {
            // If separator is Missing, return Missing
            if matches!(&args[0], Value::Missing) {
                return Ok(Value::Missing);
            }
            // If separator is Null, return Null
            let sep = match &args[0] {
                Value::String(s) => s.clone(),
                Value::Null => return Ok(Value::Null),
                _ => return Err(ExpressionError::InvalidArguments),
            };
            let mut parts: Vec<&str> = Vec::new();
            for arg in &args[1..] {
                match arg {
                    Value::String(s) => parts.push(s),
                    Value::Null | Value::Missing => continue, // skip nulls/missing
                    _ => return Err(ExpressionError::InvalidArguments),
                }
            }
            Ok(Value::String(parts.join(&*sep).into()))
        }),
    })?;

    // chr: chr(code_point) → String
    registry.register(FunctionDef {
        name: "chr".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match &args[0] {
            Value::Int(cp) => match u32::try_from(*cp).ok().and_then(char::from_u32) {
                Some(c) => Ok(Value::String(c.to_string().into())),
                None => Err(ExpressionError::InvalidArguments),
            },
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // codepoint: codepoint(char) → Int
    registry.register(FunctionDef {
        name: "codepoint".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match &args[0] {
            Value::String(s) => {
                let chars: Vec<char> = s.chars().collect();
                if chars.len() != 1 {
                    return Err(ExpressionError::InvalidArguments);
                }
                Ok(Value::Int(i64::from(u32::from(chars[0]))))
            }
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // levenshtein_distance: levenshtein_distance(s1, s2) → Int
    registry.register(FunctionDef {
        name: "levenshtein_distance".to_string(),
        arity: Arity::Exact(2),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match (&args[0], &args[1]) {
            (Value::String(s1), Value::String(s2)) => {
                let len1 = s1.chars().count();
                let len2 = s2.chars().count();
                let (shorter, longer, width) = if len1 <= len2 { (s1, s2, len1) } else { (s2, s1, len2) };
                let chars: Vec<char> = shorter.chars().collect();
                // Each cell only depends on the previous row and its left
                // neighbor. Retain one row of the shorter input, not a matrix.
                let mut row: Vec<usize> = (0..=width).collect();
                for (i, left) in longer.chars().enumerate() {
                    let mut diagonal = row[0];
                    row[0] = i + 1;
                    for (j, right) in chars.iter().enumerate() {
                        let above = row[j + 1];
                        row[j + 1] = (above + 1).min(row[j] + 1).min(diagonal + usize::from(left != *right));
                        diagonal = above;
                    }
                }
                i64::try_from(row[width])
                    .map(Value::Int)
                    .map_err(|_| ExpressionError::NumericOverflow)
            }
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // hamming_distance: hamming_distance(s1, s2) → Int
    registry.register(FunctionDef {
        name: "hamming_distance".to_string(),
        arity: Arity::Exact(2),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match (&args[0], &args[1]) {
            (Value::String(s1), Value::String(s2)) => {
                let a: Vec<char> = s1.chars().collect();
                let b: Vec<char> = s2.chars().collect();
                if a.len() != b.len() {
                    return Err(ExpressionError::InvalidArguments);
                }
                let dist = a.iter().zip(b.iter()).filter(|(c1, c2)| c1 != c2).count();
                Ok(Value::Int(dist as i64))
            }
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    Ok(())
}

#[cfg(test)]
#[path = "string_tests.rs"]
mod tests;
