use super::*;
use crate::common::types::Value;
use crate::functions::registry::FunctionRegistry;

fn make_registry() -> FunctionRegistry {
    let mut r = FunctionRegistry::new();
    register(&mut r).unwrap();
    r
}

#[test]
fn test_upper() {
    let r = make_registry();
    assert_eq!(
        r.call("upper", &[Value::String("hello".to_string().into())]),
        Ok(Value::String("HELLO".to_string().into()))
    );
}

#[test]
fn test_lower() {
    let r = make_registry();
    assert_eq!(
        r.call("lower", &[Value::String("HELLO".to_string().into())]),
        Ok(Value::String("hello".to_string().into()))
    );
}

#[test]
fn test_char_length() {
    let r = make_registry();
    assert_eq!(
        r.call("char_length", &[Value::String("hello".to_string().into())]),
        Ok(Value::Int(5))
    );
}

#[test]
fn test_character_length_alias() {
    let r = make_registry();
    assert_eq!(
        r.call("character_length", &[Value::String("hello".to_string().into())]),
        Ok(Value::Int(5))
    );
}

#[test]
fn test_substring_two_args() {
    let r = make_registry();
    assert_eq!(
        r.call("substring", &[Value::String("hello".to_string().into()), Value::Int(2)]),
        Ok(Value::String("ello".to_string().into()))
    );
}

#[test]
fn test_substring_three_args() {
    let r = make_registry();
    assert_eq!(
        r.call(
            "substring",
            &[Value::String("hello".to_string().into()), Value::Int(2), Value::Int(3)]
        ),
        Ok(Value::String("ell".to_string().into()))
    );
}

/// `substring` with a start of zero or less, as DuckDB 2.0.1 answers it. The string's own
/// positions start at 1, so the window of `(s, 0, 2)` has one character in it; a negative start
/// counts from the end, and one before the string keeps only the part of the window inside.
#[test]
fn substring_windows_match_duckdb_for_every_start() {
    // start, no length, then lengths 0, 1, 2, 3, 5, 6, 9
    let expected: [(i64, [&str; 8]); 19] = [
        (-9, ["hello", "", "", "", "", "h", "he", "hello"]),
        (-8, ["hello", "", "", "", "", "he", "hel", "hello"]),
        (-7, ["hello", "", "", "", "h", "hel", "hell", "hello"]),
        (-6, ["hello", "", "", "h", "he", "hell", "hello", "hello"]),
        (-5, ["hello", "", "h", "he", "hel", "hello", "hello", "hello"]),
        (-4, ["ello", "", "e", "el", "ell", "ello", "ello", "ello"]),
        (-3, ["llo", "", "l", "ll", "llo", "llo", "llo", "llo"]),
        (-2, ["lo", "", "l", "lo", "lo", "lo", "lo", "lo"]),
        (-1, ["o", "", "o", "o", "o", "o", "o", "o"]),
        (0, ["hello", "", "", "h", "he", "hell", "hello", "hello"]),
        (1, ["hello", "", "h", "he", "hel", "hello", "hello", "hello"]),
        (2, ["ello", "", "e", "el", "ell", "ello", "ello", "ello"]),
        (3, ["llo", "", "l", "ll", "llo", "llo", "llo", "llo"]),
        (4, ["lo", "", "l", "lo", "lo", "lo", "lo", "lo"]),
        (5, ["o", "", "o", "o", "o", "o", "o", "o"]),
        (6, ["", "", "", "", "", "", "", ""]),
        (7, ["", "", "", "", "", "", "", ""]),
        (8, ["", "", "", "", "", "", "", ""]),
        (9, ["", "", "", "", "", "", "", ""]),
    ];
    let r = make_registry();
    // The same windows over characters of several bytes.
    let wide = |text: &str| -> String {
        text.chars()
            .map(|c| match c {
                'h' => '臺',
                'e' => 'é',
                'o' => '🦀',
                other => other,
            })
            .collect()
    };
    for (start, answers) in expected {
        for (length, answer) in [None, Some(0), Some(1), Some(2), Some(3), Some(5), Some(6), Some(9)]
            .into_iter()
            .zip(answers)
        {
            for (text, answer) in [("hello".to_string(), answer.to_string()), (wide("hello"), wide(answer))] {
                let mut args = vec![Value::String(text.as_str().into()), Value::Int(start)];
                args.extend(length.map(Value::Int));
                assert_eq!(
                    r.call("substring", &args),
                    Ok(Value::String(answer.into())),
                    "substring('{text}', {start}, {length:?})"
                );
            }
        }
    }
    let call = |start, length| {
        r.call(
            "substring",
            &[Value::String("hello".into()), Value::Int(start), Value::Int(length)],
        )
    };
    for (start, length, answer) in [
        // This window ends 4 characters into the string.
        (i64::MIN, i64::MAX, "hell"),
        (i64::MIN, 5, ""),
        (i64::MAX, i64::MAX, ""),
        (2, i64::MAX, "ello"),
        (0, i64::MAX, "hello"),
        (-3, i64::MAX, "llo"),
        (-3, -1, ""),
        (3, i64::MIN, ""),
    ] {
        assert_eq!(
            call(start, length),
            Ok(Value::String(answer.into())),
            "({start}, {length})"
        );
    }
}

#[test]
fn test_trim() {
    let r = make_registry();
    assert_eq!(
        r.call("trim", &[Value::String("  hello  ".to_string().into())]),
        Ok(Value::String("hello".to_string().into()))
    );
}

#[test]
fn test_concat_operator() {
    let r = make_registry();
    assert_eq!(
        r.call(
            "Concat",
            &[
                Value::String("hello".to_string().into()),
                Value::String(" world".to_string().into())
            ]
        ),
        Ok(Value::String("hello world".to_string().into()))
    );
}

#[test]
fn test_concat_null_propagation_behavioral_change() {
    let r = make_registry();
    // BEHAVIORAL CHANGE: Missing > Null precedence (previously Null > Missing for Concat)
    assert_eq!(
        r.call("Concat", &[Value::Missing, Value::String("x".to_string().into())]),
        Ok(Value::Missing)
    );
    assert_eq!(
        r.call("Concat", &[Value::Null, Value::String("x".to_string().into())]),
        Ok(Value::Null)
    );
    assert_eq!(r.call("Concat", &[Value::Null, Value::Missing]), Ok(Value::Missing));
}

#[test]
fn test_replace() {
    let r = make_registry();
    assert_eq!(
        r.call(
            "replace",
            &[
                Value::String("hello world".into()),
                Value::String("world".into()),
                Value::String("rust".into())
            ]
        ),
        Ok(Value::String("hello rust".into()))
    );
}

#[test]
fn test_reverse() {
    let r = make_registry();
    assert_eq!(
        r.call("reverse", &[Value::String("hello".into())]),
        Ok(Value::String("olleh".into()))
    );
}

#[test]
fn test_reverse_array() {
    let r = make_registry();
    assert_eq!(
        r.call(
            "reverse",
            &[Value::Array(vec![Value::Int(1), Value::Int(2), Value::Int(3)])]
        ),
        Ok(Value::Array(vec![Value::Int(3), Value::Int(2), Value::Int(1)]))
    );
}

#[test]
fn test_repeat() {
    let r = make_registry();
    assert_eq!(
        r.call("repeat", &[Value::String("ab".into()), Value::Int(3)]),
        Ok(Value::String("ababab".into()))
    );
}

#[test]
fn test_lpad() {
    let r = make_registry();
    assert_eq!(
        r.call("lpad", &[Value::String("hi".into()), Value::Int(5)]),
        Ok(Value::String("   hi".into()))
    );
    assert_eq!(
        r.call(
            "lpad",
            &[Value::String("hi".into()), Value::Int(5), Value::String("xy".into())]
        ),
        Ok(Value::String("xyxhi".into()))
    );
}

#[test]
fn test_lpad_truncate() {
    let r = make_registry();
    assert_eq!(
        r.call("lpad", &[Value::String("hello".into()), Value::Int(3)]),
        Ok(Value::String("hel".into()))
    );
}

#[test]
fn test_rpad() {
    let r = make_registry();
    assert_eq!(
        r.call("rpad", &[Value::String("hi".into()), Value::Int(5)]),
        Ok(Value::String("hi   ".into()))
    );
}

#[test]
fn test_rpad_truncate() {
    let r = make_registry();
    assert_eq!(
        r.call("rpad", &[Value::String("hello".into()), Value::Int(3)]),
        Ok(Value::String("hel".into()))
    );
    // Shared pad_string edge cases: custom pad, empty pad, non-positive size, multibyte pad.
    assert_eq!(
        r.call(
            "rpad",
            &[Value::String("hi".into()), Value::Int(5), Value::String("xy".into())]
        ),
        Ok(Value::String("hixyx".into()))
    );
    assert_eq!(
        r.call(
            "lpad",
            &[Value::String("hi".into()), Value::Int(5), Value::String("".into())]
        ),
        Ok(Value::String("hi".into()))
    );
    assert_eq!(
        r.call("rpad", &[Value::String("hi".into()), Value::Int(-3)]),
        Ok(Value::String("".into()))
    );
    assert_eq!(
        r.call(
            "lpad",
            &[Value::String("a".into()), Value::Int(3), Value::String("★".into())]
        ),
        Ok(Value::String("★★a".into()))
    );
}

#[test]
fn test_ltrim() {
    let r = make_registry();
    assert_eq!(
        r.call("ltrim", &[Value::String("  hello  ".into())]),
        Ok(Value::String("hello  ".into()))
    );
}

#[test]
fn test_rtrim() {
    let r = make_registry();
    assert_eq!(
        r.call("rtrim", &[Value::String("  hello  ".into())]),
        Ok(Value::String("  hello".into()))
    );
}

#[test]
fn test_position() {
    let r = make_registry();
    assert_eq!(
        r.call(
            "position",
            &[Value::String("hello world".into()), Value::String("world".into())]
        ),
        Ok(Value::Int(7))
    );
    assert_eq!(
        r.call(
            "position",
            &[Value::String("hello".into()), Value::String("xyz".into())]
        ),
        Ok(Value::Int(0))
    );
    // `position` takes `(haystack, needle)`, matching `strpos`.
    assert_eq!(
        r.call("position", &[Value::String("abc".into()), Value::String("b".into())]),
        Ok(Value::Int(2))
    );
    assert_eq!(
        r.call("position", &[Value::String("b".into()), Value::String("abc".into())]),
        Ok(Value::Int(0))
    );
}

#[test]
fn test_strpos() {
    let r = make_registry();
    assert_eq!(
        r.call(
            "strpos",
            &[Value::String("hello world".into()), Value::String("world".into())]
        ),
        Ok(Value::Int(7))
    );
}

#[test]
fn test_starts_with() {
    let r = make_registry();
    assert_eq!(
        r.call(
            "starts_with",
            &[Value::String("hello".into()), Value::String("hel".into())]
        ),
        Ok(Value::Boolean(true))
    );
    assert_eq!(
        r.call(
            "starts_with",
            &[Value::String("hello".into()), Value::String("xyz".into())]
        ),
        Ok(Value::Boolean(false))
    );
}

#[test]
fn test_ends_with() {
    let r = make_registry();
    assert_eq!(
        r.call(
            "ends_with",
            &[Value::String("hello".into()), Value::String("llo".into())]
        ),
        Ok(Value::Boolean(true))
    );
    assert_eq!(
        r.call(
            "ends_with",
            &[Value::String("hello".into()), Value::String("xyz".into())]
        ),
        Ok(Value::Boolean(false))
    );
}

#[test]
fn test_split() {
    let r = make_registry();
    assert_eq!(
        r.call("split", &[Value::String("a,b,c".into()), Value::String(",".into())]),
        Ok(Value::Array(vec![
            Value::String("a".into()),
            Value::String("b".into()),
            Value::String("c".into())
        ]))
    );
}

#[test]
fn test_split_part() {
    let r = make_registry();
    assert_eq!(
        r.call(
            "split_part",
            &[Value::String("a,b,c".into()), Value::String(",".into()), Value::Int(2)]
        ),
        Ok(Value::String("b".into()))
    );
}

#[test]
fn test_split_part_out_of_bounds() {
    let r = make_registry();
    assert_eq!(
        r.call(
            "split_part",
            &[Value::String("a,b,c".into()), Value::String(",".into()), Value::Int(10)]
        ),
        Ok(Value::String("".into()))
    );
}

#[test]
fn test_concat_ws() {
    let r = make_registry();
    assert_eq!(
        r.call(
            "concat_ws",
            &[
                Value::String(",".into()),
                Value::String("a".into()),
                Value::String("b".into()),
                Value::String("c".into())
            ]
        ),
        Ok(Value::String("a,b,c".into()))
    );
}

#[test]
fn test_concat_ws_skip_nulls() {
    let r = make_registry();
    assert_eq!(
        r.call(
            "concat_ws",
            &[
                Value::String(",".into()),
                Value::String("a".into()),
                Value::Null,
                Value::String("c".into())
            ]
        ),
        Ok(Value::String("a,c".into()))
    );
}

#[test]
fn test_concat_ws_null_separator() {
    let r = make_registry();
    assert_eq!(
        r.call(
            "concat_ws",
            &[Value::Null, Value::String("a".into()), Value::String("b".into())]
        ),
        Ok(Value::Null)
    );
}

#[test]
fn test_chr() {
    let r = make_registry();
    assert_eq!(r.call("chr", &[Value::Int(65)]), Ok(Value::String("A".into())));
}

#[test]
fn test_codepoint() {
    let r = make_registry();
    assert_eq!(r.call("codepoint", &[Value::String("A".into())]), Ok(Value::Int(65)));
}

#[test]
fn test_codepoint_error_multi_char() {
    let r = make_registry();
    assert!(r.call("codepoint", &[Value::String("AB".into())]).is_err());
}

#[test]
fn test_levenshtein_distance() {
    let r = make_registry();
    assert_eq!(
        r.call(
            "levenshtein_distance",
            &[Value::String("kitten".into()), Value::String("sitting".into())]
        ),
        Ok(Value::Int(3))
    );
}

#[test]
fn test_levenshtein_distance_same() {
    let r = make_registry();
    assert_eq!(
        r.call(
            "levenshtein_distance",
            &[Value::String("abc".into()), Value::String("abc".into())]
        ),
        Ok(Value::Int(0))
    );
}

#[test]
fn test_hamming_distance() {
    let r = make_registry();
    assert_eq!(
        r.call(
            "hamming_distance",
            &[Value::String("abc".into()), Value::String("axc".into())]
        ),
        Ok(Value::Int(1))
    );
}

#[test]
fn test_hamming_distance_different_lengths() {
    let r = make_registry();
    assert!(
        r.call(
            "hamming_distance",
            &[Value::String("abc".into()), Value::String("ab".into())]
        )
        .is_err()
    );
}

#[test]
fn test_repeat_lpad_rpad_reject_excessive_output_size() {
    let r = make_registry();
    assert_eq!(
        r.call("repeat", &[Value::String("a".into()), Value::Int(i64::MAX)]),
        Err(ExpressionError::InvalidArguments)
    );
    assert_eq!(
        r.call("repeat", &[Value::String("".into()), Value::Int(i64::MAX)]),
        Ok(Value::String("".into()))
    );
    assert_eq!(
        r.call("lpad", &[Value::String("a".into()), Value::Int(i64::MAX)]),
        Err(ExpressionError::InvalidArguments)
    );
    assert_eq!(
        r.call("rpad", &[Value::String("a".into()), Value::Int(i64::MAX)]),
        Err(ExpressionError::InvalidArguments)
    );
}
