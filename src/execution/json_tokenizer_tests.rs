use super::*;
use crate::execution::batch::BatchToRowAdapter;

/// The guard that the fast path actually engages: every correctness test
/// would still pass if everything bailed to serde_json, but typical log
/// lines must be handled here.
#[test]
fn fast_path_decodes_typical_log_lines_without_bailing() {
    let lines = [
        r#"{"timestamp":"2026-07-11T00:00:00.000Z","request_id":"req-000000000000","method":"DELETE","path":"/api/v1/resource/711","status_code":502,"latency":3.2087,"bytes":570537,"user_agent":"Mozilla/5.0 Firefox/126.0","region":"us-east-1"}"#,
        "{\"status_code\":200,\"latency\":0.5,\"path\":\"/\"}\n",
        r#"{"path":"with \"quotes\" and \u00e9scapes","status_code":-1,"latency":1e-3}"#,
        r#"{"status_code":null,"nested":{"deep":[1,2,{"k":"v"}]},"latency":3}"#,
        r#"{"path":{"deep":[1,"two"]},"latency":[0.5,null]}"#,
        "{}",
        " {\"status_code\":0} \r\n",
    ];
    let mut keys = KeyResolver::new(&["status_code", "latency", "path"]);
    for line in lines {
        let mut columns: Vec<_> = (0..3).map(|_| JsonColumnBuilder::new()).collect();
        for column in &mut columns {
            column.begin_row();
        }
        assert!(
            parse_columns_fast(line, &mut keys, &mut columns, None).is_ok(),
            "column fast path must handle: {line:?}"
        );
    }
    let mut keys = KeyResolver::new::<&str>(&[]);
    for line in lines {
        assert!(
            parse_columns_fast(line, &mut keys, &mut [], None).is_ok(),
            "zero-column fast path must handle: {line:?}"
        );
    }
}

#[test]
fn fast_path_bails_rather_than_deciding_hard_cases() {
    let deep = format!("{{\"a\":{}0{}}}", "[".repeat(128), "]".repeat(128));
    let lines = [
        "null",
        "[]",
        "",
        "{\"a\":1,}",
        "{\"a\":01}",
        "{\"a\":1e309}",
        "{\"a\":9223372036854775808}",
        "{\"a\":-9223372036854775809}",
        "{\"a\":\"\\uD800\"}",
        "{\"a\":\"\u{1}\"}",
        "{\"a\":1}x",
        "{\"a\":1}{}",
        "{\"a\":tru}",
        "{\"a\"=1}",
        "{\"a\":1",
        deep.as_str(),
    ];
    for line in lines {
        let mut keys = KeyResolver::new(&["a"]);
        let mut columns = [JsonColumnBuilder::new()];
        columns[0].begin_row();
        assert!(
            parse_columns_fast(line, &mut keys, &mut columns, None).is_err(),
            "column fast path must bail on: {line:?}"
        );
        let mut keys = KeyResolver::new(&["a"]);
        assert!(
            decode_fast(line, Some((&mut keys, &[JsonFieldProjection::All]))).is_err(),
            "row fast path must bail on: {line:?}"
        );
    }
}

/// The scan the ASCII shortcut trusts, pinned byte for byte against a
/// byte-at-a-time model: the first special byte's position, and a flag
/// that is false only when every byte the scan read — including the rest
/// of the stop byte's word — has its high bit clear. `trusted_span`'s
/// soundness rests on exactly this guarantee.
#[test]
fn find_special_position_and_ascii_flag_match_a_byte_model() {
    use rand::{Rng, SeedableRng};
    let mut rng = rand::rngs::StdRng::seed_from_u64(0x66696e64);
    let interesting: &[u8] = &[
        0x00, 0x01, 0x1f, b' ', b'"', b'\\', b'/', b'0', b'a', 0x7f, 0x80, 0xc3, 0xe9, 0xff,
    ];
    for _ in 0..20_000 {
        let len = rng.gen_range(0..64);
        let bytes: Vec<u8> = (0..len)
            .map(|_| {
                if rng.gen_bool(0.7) {
                    interesting[rng.gen_range(0..interesting.len())]
                } else {
                    rng.r#gen()
                }
            })
            .collect();
        for pos in 0..=len {
            let (special, high) = find_special(&bytes, pos);
            let expected = bytes[pos..]
                .iter()
                .position(|&byte| byte == b'"' || byte == b'\\' || byte < 0x20)
                .map(|offset| pos + offset);
            assert_eq!(special, expected, "position in {bytes:?} from {pos}");
            let span_end = special.unwrap_or(bytes.len());
            if !high {
                assert!(
                    bytes[pos..span_end].iter().all(|&byte| byte < 0x80),
                    "flag claimed ASCII for {bytes:?} in {pos}..{span_end}"
                );
            }
            if bytes[pos..span_end].iter().any(|&byte| byte >= 0x80) {
                assert!(high, "flag missed a high byte in {bytes:?} at {pos}..{span_end}");
            }
        }
    }
}

/// Window scans return one accepted line's extent, newline included, and
/// leave every later line in the window untouched.
#[test]
fn window_fast_path_consumes_one_line_with_its_newline() {
    for (window, line_len, expected) in [
        (&b"{\"a\":1}\n{\"a\":2}\n"[..], 8, Value::Int(1)),
        (&b"{\"a\":1}\r\n{\"a\":2}\n"[..], 9, Value::Int(1)),
        (&b"  {\"a\":1} \t\r\n{\"a\":2}\n"[..], 13, Value::Int(1)),
        (&b"{}\n{\"a\":2}\n"[..], 3, Value::Missing),
        (&b"{\"a\":1}\nnot json at all"[..], 8, Value::Int(1)),
        (&b"{\"a\":1}\n\xff\xff\xff"[..], 8, Value::Int(1)),
        ("{\"a\":1,\"k\":\"é\"}\n{\"a\":2}\n".as_bytes(), 17, Value::Int(1)),
    ] {
        let mut keys = KeyResolver::new(&["a"]);
        let mut columns = [JsonColumnBuilder::new()];
        columns[0].begin_row();
        let consumed = parse_columns_fast_window(window, &mut keys, &mut columns, None)
            .unwrap_or_else(|_| panic!("window must accept the first line of {window:?}"));
        assert_eq!(consumed, line_len, "consumed bytes of {window:?}");
        let [column] = columns;
        assert_eq!(
            BatchToRowAdapter::extract_value(&column.finish(false), 0),
            expected,
            "row of {window:?}"
        );
    }
}

/// A window scan never crosses a newline: a line read_line would split is
/// never merged with the next, and a line without its newline in the
/// window is never decided.
#[test]
fn window_fast_path_never_crosses_a_newline() {
    for window in [
        &b"{\"a\":\n1}\n"[..],      // newline splits the value
        &b"{\"a\":1\n}\n"[..],      // newline inside the object
        &b"\n{\"a\":1}\n"[..],      // empty first line
        &b" \t\n{\"a\":1}\n"[..],   // whitespace-only first line
        &b"{\"a\":\"x\ny\"}\n"[..], // raw newline inside a string
        &b"{\"a\":1}"[..],          // no newline in the window
        &b"{\"a\":1} "[..],         // trailing whitespace, still no newline
        &b"{\"a\":1}\r"[..],        // carriage return alone does not end a line
        &b"{\"a\":1} x\n"[..],      // trailing junk goes to serde with the framed line
        &b""[..],
    ] {
        let mut keys = KeyResolver::new(&["a"]);
        let mut columns = [JsonColumnBuilder::new()];
        columns[0].begin_row();
        assert!(
            parse_columns_fast_window(window, &mut keys, &mut columns, None).is_err(),
            "window must bail on {window:?}"
        );
    }
}

/// Window scans validate the line's UTF-8 exactly where `read_line` did:
/// everywhere. Invalid bytes bail wherever they sit, including inside
/// ignored values and ignored object keys; valid multi-byte text is
/// accepted everywhere.
#[test]
fn window_fast_path_validates_utf8_everywhere() {
    let invalid: Vec<Vec<u8>> = vec![
        b"{\"s\":\"\xff\"}\n".to_vec(),                           // wanted string
        b"{\"a\":1,\"ignored\":\"\xff\"}\n".to_vec(),             // ignored string
        b"{\"a\":1,\"ignored\":{\"\xff\":1}}\n".to_vec(),         // ignored object key
        b"{\"a\":1,\"ignored\":[\"\xff\"]}\n".to_vec(),           // ignored string in array
        b"{\"\xff\":1}\n".to_vec(),                               // root key
        b"{\"s\":\"\xc3\"}\n".to_vec(),                           // truncated two-byte sequence
        b"{\"s\":\"\xc0\xaf\"}\n".to_vec(),                       // overlong encoding
        b"{\"s\":\"\xed\xa0\x80\"}\n".to_vec(),                   // encoded surrogate
        b"{\"s\":\"\xf5\x80\x80\x80\"}\n".to_vec(),               // beyond U+10FFFF
        b"{\"s\":\"a\x80b\"}\n".to_vec(),                         // stray continuation byte
        b"{\"a\":{\"deep\":[\"\xff\"]},\"s\":\"ok\"}\n".to_vec(), // wanted nested value
        b"\xff{\"a\":1}\n".to_vec(),                              // before the value
        b"{\"a\":1}\xff\n".to_vec(),                              // after the value
    ];
    for window in &invalid {
        let mut keys = KeyResolver::new(&["a", "s"]);
        let mut columns = [JsonColumnBuilder::new(), JsonColumnBuilder::new()];
        for column in &mut columns {
            column.begin_row();
        }
        assert!(
            parse_columns_fast_window(window, &mut keys, &mut columns, None).is_err(),
            "window must bail on invalid UTF-8 in {window:?}"
        );
    }
    let valid = "{\"é\":1,\"s\":\"héllo\",\"ignored\":{\"中\":[\"文\"]},\"a\":\"日本語\"}\n".as_bytes();
    let mut keys = KeyResolver::new(&["a", "s"]);
    let mut columns = [JsonColumnBuilder::new(), JsonColumnBuilder::new()];
    for column in &mut columns {
        column.begin_row();
    }
    let consumed = parse_columns_fast_window(valid, &mut keys, &mut columns, None)
        .unwrap_or_else(|_| panic!("window must accept valid multi-byte text"));
    assert_eq!(consumed, valid.len());
    let [a, s] = columns;
    assert_eq!(
        BatchToRowAdapter::extract_value(&a.finish(false), 0),
        Value::String("日本語".into())
    );
    assert_eq!(
        BatchToRowAdapter::extract_value(&s.finish(false), 0),
        Value::String("héllo".into())
    );
}

/// For any line as `read_line` frames it (its only newline at the end),
/// the window scan over the line plus arbitrary following bytes agrees
/// with the line scan: same acceptance, same consumed extent, and the
/// same column writes.
#[test]
fn window_and_line_fast_paths_agree_on_framed_lines() {
    let lines = [
        "{\"a\":1,\"s\":\"text\"}",
        "{\"a\":3.2087,\"s\":\"q\"}",
        "  {\"a\":1} \t\r",
        "{}",
        "{\"s\":\"with \\\"escapes\\\" and \\u00e9\"}",
        "{\"a\":{\"deep\":[1,2]},\"ignored\":[true,null]}",
        "{\"a\":-0.0}",
        "{\"a\":18446744073709551615}",
        "{\"dup\":1,\"dup\":2,\"a\":7}",
        "{\"a\":1,}",
        "{\"a\":01}",
        "{\"a\":1} x",
        "{\"a\":tru",
        "[]",
        "",
        " \t",
        "{\"a\":\"\u{1}\"}",
        "{\"s\":\"中文 and ascii\"}",
    ];
    for line in lines {
        for suffix in [&b""[..], &b"{\"next\":2}\n"[..], &b"garbage \xff\xef\xbf\xbd"[..]] {
            let mut window_bytes = line.as_bytes().to_vec();
            window_bytes.push(b'\n');
            window_bytes.extend_from_slice(suffix);

            let mut line_keys = KeyResolver::new(&["a", "s"]);
            let mut line_columns = [JsonColumnBuilder::new(), JsonColumnBuilder::new()];
            for column in &mut line_columns {
                column.begin_row();
            }
            let line_outcome = parse_columns_fast(line, &mut line_keys, &mut line_columns, None);

            let mut window_keys = KeyResolver::new(&["a", "s"]);
            let mut window_columns = [JsonColumnBuilder::new(), JsonColumnBuilder::new()];
            for column in &mut window_columns {
                column.begin_row();
            }
            let window_outcome = parse_columns_fast_window(&window_bytes, &mut window_keys, &mut window_columns, None);

            match (line_outcome, window_outcome) {
                (Ok(()), Ok(consumed)) => {
                    assert_eq!(consumed, line.len() + 1, "consumed extent of {line:?}");
                    for (line_column, window_column) in line_columns.into_iter().zip(window_columns) {
                        let expected = BatchToRowAdapter::extract_value(&line_column.finish(false), 0);
                        let actual = BatchToRowAdapter::extract_value(&window_column.finish(false), 0);
                        assert_eq!(
                            std::mem::discriminant(&actual),
                            std::mem::discriminant(&expected),
                            "{line:?}"
                        );
                        match (&actual, &expected) {
                            (Value::Float(actual), Value::Float(expected)) => {
                                assert_eq!(actual.0.to_bits(), expected.0.to_bits(), "{line:?}");
                            }
                            _ => assert_eq!(actual, expected, "{line:?}"),
                        }
                    }
                }
                (Err(_), Err(Bail)) => {}
                (line_outcome, window_outcome) => panic!(
                    "paths disagree on {line:?} with suffix {suffix:?}: line {:?}, window {:?}",
                    line_outcome.is_ok(),
                    window_outcome.is_ok()
                ),
            }
        }
    }
}

#[test]
fn pow10_matches_exact_f64_literals() {
    assert_eq!(POW10.len(), 23);
    assert_eq!(POW10[0], 1e0);
    assert_eq!(POW10[22].to_bits(), 1e22_f64.to_bits());
}

/// Spot checks of the Int64 / Float64 JSON number contract.
#[test]
fn fast_number_conversions_match_the_documented_mapping() {
    let mut keys = KeyResolver::new(&["a"]);
    for (text, expected) in [
        ("0", Value::Int(0)),
        ("-0", Value::Float(OrderedFloat(-0.0))),
        ("2147483647", Value::Int(i64::from(i32::MAX))),
        ("2147483648", Value::Int(2_147_483_648)),
        ("-2147483648", Value::Int(i64::from(i32::MIN))),
        ("9223372036854775807", Value::Int(i64::MAX)),
        ("-9223372036854775808", Value::Int(i64::MIN)),
        ("9007199254740993", Value::Int(9_007_199_254_740_993)),
        ("3.2087", Value::Float(OrderedFloat(3.2087))),
        ("1.0", Value::Float(OrderedFloat(1.0))),
        ("1e-400", Value::Float(OrderedFloat(0.0))),
        ("-1e-400", Value::Float(OrderedFloat(-0.0))),
        ("5e-324", Value::Float(OrderedFloat(5e-324))),
    ] {
        let line = format!("{{\"a\":{text}}}");
        let mut columns = [JsonColumnBuilder::new()];
        columns[0].begin_row();
        assert!(
            parse_columns_fast(&line, &mut keys, &mut columns, None).is_ok(),
            "{text}"
        );
        let [column] = columns;
        let actual = BatchToRowAdapter::extract_value(&column.finish(false), 0);
        assert_eq!(
            std::mem::discriminant(&actual),
            std::mem::discriminant(&expected),
            "variant mismatch for {text}: actual={actual:?} expected={expected:?}"
        );
        match (&actual, &expected) {
            (Value::Float(actual), Value::Float(expected)) => {
                assert_eq!(actual.0.to_bits(), expected.0.to_bits(), "{text}");
            }
            _ => assert_eq!(actual, expected, "{text}"),
        }
    }
    for rejected in [
        "9223372036854775808",
        "-9223372036854775809",
        "18446744073709551615",
        "18446744073709551616",
        "1e309",
        "-1e309",
    ] {
        let line = format!("{{\"a\":{rejected}}}");
        let mut columns = [JsonColumnBuilder::new()];
        columns[0].begin_row();
        assert_eq!(
            parse_columns_fast(&line, &mut keys, &mut columns, None),
            Err(FastError::NumberOutOfRange),
            "must reject out-of-range {rejected}"
        );
    }
}

#[test]
fn skip_number_matches_parse_number_on_every_boundary_case() {
    let huge_ok = format!("{}.0", "1".repeat(308));
    let huge_overflow = format!("{}.0", "1".repeat(310));
    let cases = [
        "0",
        "-0",
        "1",
        "-1",
        "999999999999999999",
        "-999999999999999999",
        "9223372036854775807",
        "-9223372036854775808",
        "9223372036854775808",
        "-9223372036854775809",
        "18446744073709551615",
        "0.0",
        "-0.0",
        "0.008035",
        "1e20",
        "1e-400",
        "1e308",
        "1e309",
        "-1e309",
        "01",
        "-01",
        "1.",
        "1e",
        "1e+",
        "1e-",
        "-",
        ".5",
        huge_ok.as_str(),
        huge_overflow.as_str(),
    ];
    for text in cases {
        let input = format!("{text},");
        let mut s_parse = Scanner::<false>::new(input.as_bytes());
        let mut s_skip = Scanner::<false>::new(input.as_bytes());
        let r_parse = s_parse.parse_number().map(|_| ());
        let r_skip = s_skip.skip_number();
        assert_eq!(r_skip, r_parse, "result mismatch for `{text}`");
        if r_parse.is_ok() {
            assert_eq!(s_skip.pos, s_parse.pos, "position mismatch for `{text}`");
        }
    }
}

#[test]
fn find_special_simd_matches_swar_across_vector_boundaries() {
    for len in 0..=80usize {
        for special_pos in 0..=len {
            for special_byte in [b'"', b'\\', 0x00, 0x1f] {
                let mut buf = vec![b'a'; len];
                if special_pos < len {
                    buf[special_pos] = special_byte;
                }
                let (p_simd, h_simd) = find_special(&buf, 0);
                let (p_swar, _) = find_special_swar(&buf, 0);
                assert_eq!(
                    p_simd, p_swar,
                    "len={len} special_pos={special_pos} byte={special_byte:#x}"
                );
                assert!(!h_simd, "pure ASCII buffer reported high bit");
            }
        }
    }
}

#[test]
fn find_special_swar_matches_byte_model() {
    fn byte_model(bytes: &[u8], pos: usize) -> (Option<usize>, bool) {
        let mut high = false;
        for (offset, &b) in bytes[pos.min(bytes.len())..].iter().enumerate() {
            if b == b'"' || b == b'\\' || b < 0x20 {
                return (Some(pos + offset), high);
            }
            high |= b >= 0x80;
        }
        (None, high)
    }

    // Every byte value at every position in a 16-byte buffer (covers word + tail + borrows).
    // Under Miri, test the critical boundary bytes to keep interpreted runtime fast.
    #[cfg(not(miri))]
    let bytes_to_test: Vec<u8> = (0u8..=255u8).collect();
    #[cfg(miri)]
    let bytes_to_test: Vec<u8> = vec![
        0x00, 0x01, 0x1f, 0x20, 0x21, b'"', 0x23, 0x5b, b'\\', 0x5d, 0x7f, 0x80, 0xa2, 0xdc, 0xfe, 0xff,
    ];
    for byte in bytes_to_test {
        for idx in 0..16usize {
            let mut buf = [b'x'; 16];
            buf[idx] = byte;
            for start in [0usize, 1, 7, 8, 9, 15, 16] {
                let (p_ref, h_ref) = byte_model(&buf, start);
                let (p_swar, h_swar) = find_special_swar(&buf, start);
                let (p_simd, h_simd) = find_special(&buf, start);
                assert_eq!(
                    p_swar, p_ref,
                    "swar pos mismatch byte={byte:#x} idx={idx} start={start}"
                );
                assert_eq!(
                    p_simd, p_ref,
                    "simd pos mismatch byte={byte:#x} idx={idx} start={start}"
                );
                // High-bit flag is conservative: if true in ref, must be true in SWAR & SIMD.
                if h_ref {
                    assert!(h_swar, "swar missed high bit byte={byte:#x} idx={idx} start={start}");
                    assert!(h_simd, "simd missed high bit byte={byte:#x} idx={idx} start={start}");
                }
            }
        }
    }
}
