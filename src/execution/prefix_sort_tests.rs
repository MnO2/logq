use super::*;
use proptest::prelude::*;

// ---- encode_bool tests ----

#[test]
fn test_encode_bool() {
    let mut buf_f = [0u8; 1];
    let mut buf_t = [0u8; 1];
    encode_bool(false, &mut buf_f);
    encode_bool(true, &mut buf_t);
    assert!(buf_f < buf_t);
    assert_eq!(buf_f[0], 0x00);
    assert_eq!(buf_t[0], 0x01);
}

// ---- encode_datetime tests ----

#[test]
fn test_encode_datetime_ordering() {
    use chrono::{FixedOffset, TimeZone};

    let utc = FixedOffset::east_opt(0).unwrap();

    let t0 = utc.with_ymd_and_hms(1960, 1, 1, 0, 0, 0).unwrap();
    let t1 = utc.with_ymd_and_hms(2020, 1, 1, 0, 0, 0).unwrap();
    let t2 = utc.with_ymd_and_hms(2025, 6, 15, 12, 0, 0).unwrap();
    let t3 = utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();

    let mut buf0 = [0u8; 8];
    let mut buf1 = [0u8; 8];
    let mut buf2 = [0u8; 8];
    let mut buf3 = [0u8; 8];

    encode_datetime(&t0, &mut buf0);
    encode_datetime(&t1, &mut buf1);
    encode_datetime(&t2, &mut buf2);
    encode_datetime(&t3, &mut buf3);

    assert!(buf0 < buf1, "pre-epoch date should sort before post-epoch date");
    assert!(buf1 < buf2);
    assert!(buf2 < buf3);
}

// ---- encode_string_prefix tests ----

#[test]
fn test_encode_string_prefix_basic() {
    let mut buf = [0xFFu8; 16];
    encode_string_prefix("hello", &mut buf, 16);
    assert_eq!(&buf[..5], b"hello");
    assert_eq!(&buf[5..], &[0u8; 11]);
}

#[test]
fn test_encode_string_prefix_truncation() {
    let long = "abcdefghijklmnopqrstuvwxyz";
    let mut buf = [0u8; 16];
    encode_string_prefix(long, &mut buf, 16);
    assert_eq!(&buf, b"abcdefghijklmnop");
}

#[test]
fn test_encode_string_prefix_ordering() {
    let mut buf_a = [0u8; 16];
    let mut buf_b = [0u8; 16];
    encode_string_prefix("apple", &mut buf_a, 16);
    encode_string_prefix("banana", &mut buf_b, 16);
    assert!(buf_a < buf_b);
}

#[test]
fn test_encode_string_prefix_empty() {
    let mut buf = [0xFFu8; 16];
    encode_string_prefix("", &mut buf, 16);
    assert_eq!(&buf, &[0u8; 16]);
}

// ---- PrefixSortEncoder / encode_value tests ----

use crate::common::types::Value;
use crate::execution::stream::Record;
use crate::execution::types::Ordering;
use crate::syntax::ast::{PathExpr, PathSegment};
use ordered_float::OrderedFloat;

#[test]
fn sort_strategies_agree_on_mixed_numbers_nulls_and_stable_ties() {
    let values = vec![
        Value::Null,
        Value::Int(3),
        Value::Float(OrderedFloat(1.5)),
        Value::Missing,
        Value::Float(OrderedFloat(-0.0)),
        Value::Int(0),
        Value::Float(OrderedFloat(0.0)),
        Value::Int(16_777_217),
        Value::Float(OrderedFloat(16_777_216.0)),
        Value::Int(16_777_216),
    ];
    let records: Vec<_> = values
        .into_iter()
        .enumerate()
        .map(|(i, value)| Record::new(&["x".into(), "id".into()], vec![value, Value::Int(i as i64)]))
        .collect();
    let keys = vec![PathExpr::new(vec![PathSegment::AttrName("x".into())])];
    for (direction, expected) in [
        (Ordering::Asc, vec![4, 5, 6, 2, 1, 8, 9, 7, 0, 3]),
        (Ordering::Desc, vec![0, 3, 7, 8, 9, 1, 2, 4, 5, 6]),
    ] {
        for threshold in [0, usize::MAX] {
            let output = PrefixSortEncoder {
                threshold,
                ..Default::default()
            }
            .sort(records.clone(), &keys, &[direction]);
            let ids: Vec<_> = output
                .iter()
                .map(|row| row.get_field_value("id").unwrap().clone())
                .collect();
            assert_eq!(
                ids,
                expected.iter().copied().map(Value::Int).collect::<Vec<_>>(),
                "threshold {threshold}, direction {direction:?}"
            );
        }
        let mut top = BoundedTopN::new(8, keys.clone(), vec![direction]);
        for record in records.clone() {
            top.push(record);
        }
        let ids: Vec<_> = top
            .finish()
            .iter()
            .map(|row| row.get_field_value("id").unwrap().clone())
            .collect();
        assert_eq!(ids, expected[..8].iter().copied().map(Value::Int).collect::<Vec<_>>());
    }
}

#[test]
fn prefix_collisions_resolve_first_key_before_secondary_keys() {
    use chrono::{FixedOffset, TimeZone};
    let utc = FixedOffset::east_opt(0).unwrap();
    let cases = [
        (
            Value::String("same-prefix-b".into()),
            Value::String("same-prefix-a".into()),
        ),
        (
            Value::DateTime(utc.timestamp_opt(1, 2).unwrap()),
            Value::DateTime(utc.timestamp_opt(1, 1).unwrap()),
        ),
    ];
    let keys = vec![
        PathExpr::new(vec![PathSegment::AttrName("x".into())]),
        PathExpr::new(vec![PathSegment::AttrName("id".into())]),
    ];
    for (later, earlier) in cases {
        let records = vec![
            Record::new(&["x".into(), "id".into()], vec![later, Value::Int(0)]),
            Record::new(&["x".into(), "id".into()], vec![earlier, Value::Int(1)]),
        ];
        let output = PrefixSortEncoder {
            threshold: 0,
            string_prefix_len: 4,
        }
        .sort(records, &keys, &[Ordering::Asc, Ordering::Asc]);
        assert_eq!(output[0].get_field_value("id"), Some(&Value::Int(1)));
    }
}

#[test]
fn encoded_sort_keeps_input_order_for_equal_keys() {
    let records: Vec<_> = (0..256)
        .map(|i| Record::new(&["x".into(), "id".into()], vec![Value::Int(i % 3), Value::Int(i)]))
        .collect();
    let keys = vec![PathExpr::new(vec![PathSegment::AttrName("x".into())])];
    let output = PrefixSortEncoder::default().sort(records, &keys, &[Ordering::Asc]);
    for group in 0..3 {
        let ids: Vec<_> = output
            .iter()
            .filter(|row| row.get_field_value("x") == Some(&Value::Int(group)))
            .map(|row| row.get_field_value("id").unwrap().clone())
            .collect();
        assert_eq!(
            ids,
            (0..256).filter(|i| i % 3 == group).map(Value::Int).collect::<Vec<_>>()
        );
    }
}

#[test]
fn bounded_top_n_never_retains_more_than_its_limit() {
    let key = PathExpr::new(vec![PathSegment::AttrName("x".to_string())]);
    let mut top_n = BoundedTopN::new(3, vec![key], vec![Ordering::Asc]);
    for value in (1..=1_000).rev() {
        top_n.push(Record::new(&["x".to_string()], vec![Value::Int(value)]));
    }

    assert_eq!(top_n.peak_retained(), 3);
    let values: Vec<_> = top_n
        .finish()
        .into_iter()
        .map(|record| record.get_field_value("x").unwrap().clone())
        .collect();
    assert_eq!(values, vec![Value::Int(1), Value::Int(2), Value::Int(3)]);
}

#[test]
fn lazy_top_n_materializes_only_admitted_payloads_and_keeps_stable_ties() {
    let key = PathExpr::new(vec![PathSegment::AttrName("x".to_string())]);
    let mut top_n = BoundedTopN::new(2, vec![key], vec![Ordering::Asc]);
    let mut materialized = 0;
    for (value, label) in [(1, "first"), (1, "second"), (2, "worse"), (0, "best"), (1, "late tie")] {
        top_n
            .try_push_lazy(&[Value::Int(value)], || {
                materialized += 1;
                Record::new(
                    &["x".into(), "label".into()],
                    vec![Value::Int(value), Value::String(label.into())],
                )
            })
            .unwrap();
    }
    assert_eq!(materialized, 3);
    let records = top_n.finish();
    assert_eq!(records[0].get_field_value("label"), Some(&Value::String("best".into())));
    assert_eq!(
        records[1].get_field_value("label"),
        Some(&Value::String("first".into()))
    );
}

#[test]
fn zero_top_n_does_not_materialize_and_large_limits_do_not_preallocate() {
    let mut zero = BoundedTopN::new(0, vec![], vec![]);
    assert!(
        !zero
            .try_push_lazy(&[], || panic!("zero LIMIT evaluated payload"))
            .unwrap()
    );
    let large = BoundedTopN::new(usize::MAX, vec![], vec![]);
    assert!(large.finish().is_empty());
}

#[test]
fn bounded_top_n_matches_full_sort_for_multiple_keys_and_directions() {
    let fields = ["x".to_string(), "y".to_string()];
    let records: Vec<_> = (0..100)
        .map(|value| Record::new(&fields, vec![Value::Int(value % 7), Value::Int(100 - value)]))
        .collect();
    let keys = vec![
        PathExpr::new(vec![PathSegment::AttrName("x".to_string())]),
        PathExpr::new(vec![PathSegment::AttrName("y".to_string())]),
    ];

    for orderings in [vec![Ordering::Asc, Ordering::Desc], vec![Ordering::Desc, Ordering::Asc]] {
        let expected: Vec<_> = PrefixSortEncoder::default()
            .sort(records.clone(), &keys, &orderings)
            .into_iter()
            .take(11)
            .collect();
        let mut top_n = BoundedTopN::new(11, keys.clone(), orderings);
        for record in records.clone() {
            top_n.push(record);
        }
        assert_eq!(top_n.finish().into_iter().collect::<Vec<_>>(), expected);
    }
}

#[test]
fn test_encode_value_null_sorts_last() {
    let encoder = PrefixSortEncoder::default();
    let slot_width = encoder.slot_width();

    let mut null_slot = vec![0u8; slot_width];
    let mut int_slot = vec![0u8; slot_width];

    encoder.encode_value(&Value::Null, &mut null_slot, Ordering::Asc);
    encoder.encode_value(&Value::Int(42), &mut int_slot, Ordering::Asc);

    assert!(int_slot < null_slot, "Int should sort before Null in ASC");
}

#[test]
fn test_encode_value_desc_reverses() {
    let encoder = PrefixSortEncoder::default();
    let slot_width = encoder.slot_width();

    let mut asc_slot = vec![0u8; slot_width];
    let mut desc_slot = vec![0u8; slot_width];

    encoder.encode_value(&Value::Int(42), &mut asc_slot, Ordering::Asc);
    encoder.encode_value(&Value::Int(42), &mut desc_slot, Ordering::Desc);

    for i in 0..slot_width {
        assert_eq!(asc_slot[i], !desc_slot[i]);
    }
}

#[test]
fn test_encode_value_missing_equals_null() {
    let encoder = PrefixSortEncoder::default();
    let slot_width = encoder.slot_width();

    let mut null_slot = vec![0u8; slot_width];
    let mut missing_slot = vec![0u8; slot_width];

    encoder.encode_value(&Value::Null, &mut null_slot, Ordering::Asc);
    encoder.encode_value(&Value::Missing, &mut missing_slot, Ordering::Asc);

    assert_eq!(null_slot, missing_slot);
}

#[test]
fn test_encode_value_type_ordering() {
    let encoder = PrefixSortEncoder::default();
    let slot_width = encoder.slot_width();

    let values = [
        Value::Boolean(true),
        Value::Int(1),
        Value::Float(OrderedFloat::from(1.0f64)),
        Value::String("a".to_string().into()),
        Value::Null,
    ];

    let mut prev = vec![0u8; slot_width];
    encoder.encode_value(&values[0], &mut prev, Ordering::Asc);
    for val in &values[1..] {
        let mut curr = vec![0u8; slot_width];
        encoder.encode_value(val, &mut curr, Ordering::Asc);
        assert!(prev <= curr, "type ordering failed for {:?}", val);
        prev = curr;
    }
}

#[test]
fn test_encode_value_object_array_ordering() {
    let encoder = PrefixSortEncoder::default();
    let slot_width = encoder.slot_width();

    let mut string_slot = vec![0u8; slot_width];
    encoder.encode_value(
        &Value::String("zzz".to_string().into()),
        &mut string_slot,
        Ordering::Asc,
    );

    let mut null_slot = vec![0u8; slot_width];
    encoder.encode_value(&Value::Null, &mut null_slot, Ordering::Asc);

    let mut obj_slot = vec![0u8; slot_width];
    encoder.encode_value(&Value::Object(Default::default()), &mut obj_slot, Ordering::Asc);

    let mut arr_slot = vec![0u8; slot_width];
    encoder.encode_value(&Value::Array(vec![]), &mut arr_slot, Ordering::Asc);

    assert!(string_slot < null_slot, "typed values should sort before Null");
    assert!(obj_slot < null_slot, "Null should sort after Object");
    assert!(obj_slot < arr_slot, "Object should sort before Array");
    assert!(arr_slot < null_slot, "Null should sort after Array");
}

// ---- sort function tests ----

fn make_record(field_names: &[String], values: Vec<Value>) -> Record {
    Record::new(field_names, values)
}

fn path(name: &str) -> PathExpr {
    PathExpr::new(vec![PathSegment::AttrName(name.to_string())])
}

#[test]
fn test_prefix_sort_int_asc() {
    let fields = vec!["x".to_string()];
    let records = vec![
        make_record(&fields, vec![Value::Int(30)]),
        make_record(&fields, vec![Value::Int(10)]),
        make_record(&fields, vec![Value::Int(20)]),
    ];
    let keys = vec![path("x")];
    let orderings = vec![Ordering::Asc];

    let encoder = PrefixSortEncoder {
        threshold: 0,
        ..Default::default()
    };
    let result = encoder.sort(records, &keys, &orderings);

    let vals: Vec<Value> = result.iter().map(|r| r.get(&path("x"))).collect();
    assert_eq!(vals, vec![Value::Int(10), Value::Int(20), Value::Int(30)]);
}

#[test]
fn test_prefix_sort_int_desc() {
    let fields = vec!["x".to_string()];
    let records = vec![
        make_record(&fields, vec![Value::Int(10)]),
        make_record(&fields, vec![Value::Int(30)]),
        make_record(&fields, vec![Value::Int(20)]),
    ];
    let keys = vec![path("x")];
    let orderings = vec![Ordering::Desc];

    let encoder = PrefixSortEncoder {
        threshold: 0,
        ..Default::default()
    };
    let result = encoder.sort(records, &keys, &orderings);

    let vals: Vec<Value> = result.iter().map(|r| r.get(&path("x"))).collect();
    assert_eq!(vals, vec![Value::Int(30), Value::Int(20), Value::Int(10)]);
}

#[test]
fn test_prefix_sort_with_nulls() {
    let fields = vec!["x".to_string()];
    let records = vec![
        make_record(&fields, vec![Value::Null]),
        make_record(&fields, vec![Value::Int(1)]),
        make_record(&fields, vec![Value::Missing]),
        make_record(&fields, vec![Value::Int(2)]),
    ];
    let keys = vec![path("x")];
    let orderings = vec![Ordering::Asc];

    let encoder = PrefixSortEncoder {
        threshold: 0,
        ..Default::default()
    };
    let result = encoder.sort(records, &keys, &orderings);

    let vals: Vec<Value> = result.iter().map(|r| r.get(&path("x"))).collect();
    assert_eq!(vals[0], Value::Int(1));
    assert_eq!(vals[1], Value::Int(2));
    assert!(matches!(vals[2], Value::Null | Value::Missing));
    assert!(matches!(vals[3], Value::Null | Value::Missing));
}

#[test]
fn test_prefix_sort_string_with_prefix_collision() {
    let fields = vec!["x".to_string()];
    let records = vec![
        make_record(&fields, vec![Value::String("abcdefghijklmnopXYZ".to_string().into())]),
        make_record(&fields, vec![Value::String("abcdefghijklmnopABC".to_string().into())]),
    ];
    let keys = vec![path("x")];
    let orderings = vec![Ordering::Asc];

    let encoder = PrefixSortEncoder {
        threshold: 0,
        ..Default::default()
    };
    let result = encoder.sort(records, &keys, &orderings);

    let vals: Vec<Value> = result.iter().map(|r| r.get(&path("x"))).collect();
    assert_eq!(vals[0], Value::String("abcdefghijklmnopABC".to_string().into()));
    assert_eq!(vals[1], Value::String("abcdefghijklmnopXYZ".to_string().into()));
}

#[test]
fn test_prefix_sort_multi_key() {
    let fields = vec!["a".to_string(), "b".to_string()];
    let records = vec![
        make_record(&fields, vec![Value::Int(1), Value::Int(30)]),
        make_record(&fields, vec![Value::Int(2), Value::Int(10)]),
        make_record(&fields, vec![Value::Int(1), Value::Int(10)]),
    ];
    let keys = vec![path("a"), path("b")];
    let orderings = vec![Ordering::Asc, Ordering::Asc];

    let encoder = PrefixSortEncoder {
        threshold: 0,
        ..Default::default()
    };
    let result = encoder.sort(records, &keys, &orderings);

    let vals: Vec<(Value, Value)> = result.iter().map(|r| (r.get(&path("a")), r.get(&path("b")))).collect();
    assert_eq!(
        vals,
        vec![
            (Value::Int(1), Value::Int(10)),
            (Value::Int(1), Value::Int(30)),
            (Value::Int(2), Value::Int(10)),
        ]
    );
}

#[test]
fn test_prefix_sort_fallback_below_threshold() {
    let fields = vec!["x".to_string()];
    let records = vec![
        make_record(&fields, vec![Value::Int(3)]),
        make_record(&fields, vec![Value::Int(1)]),
        make_record(&fields, vec![Value::Int(2)]),
    ];
    let keys = vec![path("x")];
    let orderings = vec![Ordering::Asc];

    let encoder = PrefixSortEncoder::default();
    let result = encoder.sort(records, &keys, &orderings);

    let vals: Vec<Value> = result.iter().map(|r| r.get(&path("x"))).collect();
    assert_eq!(vals, vec![Value::Int(1), Value::Int(2), Value::Int(3)]);
}

#[test]
fn test_compare_values_basic() {
    assert_eq!(compare_values(&Value::Int(1), &Value::Int(2)), std::cmp::Ordering::Less);
    assert_eq!(
        compare_values(&Value::Int(2), &Value::Int(1)),
        std::cmp::Ordering::Greater
    );
    assert_eq!(
        compare_values(&Value::Int(1), &Value::Int(1)),
        std::cmp::Ordering::Equal
    );
    assert_eq!(
        compare_values(&Value::Null, &Value::Int(1)),
        std::cmp::Ordering::Greater
    );
    assert_eq!(compare_values(&Value::Int(1), &Value::Null), std::cmp::Ordering::Less);
    assert_eq!(compare_values(&Value::Null, &Value::Missing), std::cmp::Ordering::Equal);
}

proptest! {
    #[test]
    fn prop_nullish_values_sort_last_ascending_and_first_descending(value in -1_000_000i64..=1_000_000) {
        let value = Value::Int(value);
        for nullish in [Value::Null, Value::Missing] {
            prop_assert_eq!(compare_values(&value, &nullish), std::cmp::Ordering::Less);
            prop_assert_eq!(compare_values(&nullish, &value), std::cmp::Ordering::Greater);
            prop_assert_eq!(compare_values(&nullish, &value).reverse(), std::cmp::Ordering::Less);
        }
    }
}

#[test]
fn prefix_sort_resolves_i64_precision_boundaries_asc_and_desc() {
    let two_pow_53: i64 = 1i64 << 53;
    let values = vec![
        Value::Float(OrderedFloat(9_223_372_036_854_775_808.0)), // 2^63
        Value::Int(i64::MAX),
        Value::Int(two_pow_53 + 2),
        Value::Int(two_pow_53 + 1),
        Value::Float(OrderedFloat(two_pow_53 as f64)),
        Value::Int(two_pow_53),
        Value::Int(-two_pow_53),
        Value::Float(OrderedFloat(-(two_pow_53 as f64))),
        Value::Int(-two_pow_53 - 1),
        Value::Int(i64::MIN),
    ];
    let records: Vec<_> = values
        .into_iter()
        .enumerate()
        .map(|(i, value)| Record::new(&["x".into(), "id".into()], vec![value, Value::Int(i as i64)]))
        .collect();
    let keys = vec![PathExpr::new(vec![PathSegment::AttrName("x".into())])];
    for direction in [Ordering::Asc, Ordering::Desc] {
        let mut direct = records.clone();
        direct_sort(&mut direct, &keys, &[direction]);
        let direct_ids: Vec<_> = direct
            .iter()
            .map(|r| r.get_field_value("id").unwrap().clone())
            .collect();

        let prefix = PrefixSortEncoder {
            threshold: 0,
            ..Default::default()
        }
        .sort(records.clone(), &keys, &[direction]);
        let prefix_ids: Vec<_> = prefix
            .iter()
            .map(|r| r.get_field_value("id").unwrap().clone())
            .collect();

        assert_eq!(prefix_ids, direct_ids, "mismatch for direction={direction:?}");
        // Verify exact order of the critical boundary pairs in ASC:
        if direction == Ordering::Asc {
            // id 9 (i64::MIN) < 8 (-2^53-1) < 6/7 (-2^53 ties) < 4/5 (2^53 ties) < 3 (2^53+1) < 2 (2^53+2) < 1 (i64::MAX) < 0 (2^63)
            assert_eq!(
                prefix_ids,
                vec![9, 8, 6, 7, 4, 5, 3, 2, 1, 0]
                    .into_iter()
                    .map(Value::Int)
                    .collect::<Vec<_>>()
            );
        }
    }
}

#[test]
fn test_prefix_sort_matches_direct_sort_int() {
    use rand::prelude::*;
    let mut rng = StdRng::seed_from_u64(12345);

    let fields = vec!["x".to_string(), "y".to_string()];
    let records: Vec<Record> = (0..500)
        .map(|_| {
            make_record(
                &fields,
                vec![
                    Value::Int(rng.gen_range(-1000..1000)),
                    Value::String(format!("str_{}", rng.gen_range(0..50)).into()),
                ],
            )
        })
        .collect();

    let keys = vec![path("x"), path("y")];
    let orderings = vec![Ordering::Asc, Ordering::Desc];

    // Direct sort (control)
    let mut direct = records.clone();
    direct_sort(&mut direct, &keys, &orderings);
    let direct_vals: Vec<(Value, Value)> = direct.iter().map(|r| (r.get(&path("x")), r.get(&path("y")))).collect();

    // Prefix sort (treatment)
    let encoder = PrefixSortEncoder {
        threshold: 0,
        ..Default::default()
    };
    let prefix_result = encoder.sort(records, &keys, &orderings);
    let prefix_vals: Vec<(Value, Value)> = prefix_result
        .iter()
        .map(|r| (r.get(&path("x")), r.get(&path("y"))))
        .collect();

    assert_eq!(direct_vals, prefix_vals);
}

#[test]
fn test_prefix_sort_matches_direct_sort_with_nulls() {
    use rand::prelude::*;
    let mut rng = StdRng::seed_from_u64(99999);

    let fields = vec!["x".to_string()];
    let records: Vec<Record> = (0..200)
        .map(|_| {
            let val = if rng.gen_bool(0.2) {
                Value::Null
            } else {
                Value::Int(rng.gen_range(0..100))
            };
            make_record(&fields, vec![val])
        })
        .collect();

    let keys = vec![path("x")];
    let orderings = vec![Ordering::Asc];

    let mut direct = records.clone();
    direct_sort(&mut direct, &keys, &orderings);
    let direct_vals: Vec<Value> = direct.iter().map(|r| r.get(&path("x"))).collect();

    let encoder = PrefixSortEncoder {
        threshold: 0,
        ..Default::default()
    };
    let prefix_result = encoder.sort(records, &keys, &orderings);
    let prefix_vals: Vec<Value> = prefix_result.iter().map(|r| r.get(&path("x"))).collect();

    assert_eq!(direct_vals, prefix_vals);
}

#[test]
fn test_bounded_top_n_try_push_lazy_with_matches_eager() {
    let fields = vec!["k".to_string(), "s".to_string(), "id".to_string()];
    let rows: Vec<Vec<Value>> = vec![
        vec![Value::Int(2), Value::String("b".into()), Value::Int(0)],
        vec![
            Value::Float(ordered_float::OrderedFloat(2.0)),
            Value::String("a".into()),
            Value::Int(1),
        ],
        vec![Value::Int(5), Value::String("z".into()), Value::Int(2)],
        vec![Value::Null, Value::String("a".into()), Value::Int(3)],
        vec![Value::Missing, Value::String("a".into()), Value::Int(4)],
        vec![Value::Int(5), Value::String("a".into()), Value::Int(5)],
        vec![Value::Int(5), Value::String("a".into()), Value::Int(6)],
        vec![Value::Int(1), Value::String("c".into()), Value::Int(7)],
        vec![Value::Int(5), Value::String("b".into()), Value::Int(8)],
        vec![Value::Int(3), Value::String("a".into()), Value::Int(9)],
    ];
    let keys = vec![path("k"), path("s")];
    let orderings = vec![Ordering::Desc, Ordering::Asc];

    for capacity in [0usize, 1, 3, 5, 20] {
        let mut eager = BoundedTopN::new(capacity, keys.clone(), orderings.clone());
        let mut lazy = BoundedTopN::new(capacity, keys.clone(), orderings.clone());
        let mut materialized = 0usize;
        for row in &rows {
            eager.try_push(make_record(&fields, row.clone())).unwrap();
            lazy.try_push_lazy_with(
                |idx, other, ord| Ok(compare_values_ordered(&row[idx], other, ord)),
                || {
                    materialized += 1;
                    Ok(make_record(&fields, row.clone()))
                },
            )
            .unwrap();
        }
        let eager_out: Vec<Vec<Value>> = eager
            .finish()
            .into_iter()
            .map(|r| vec![r.get(&path("k")), r.get(&path("s")), r.get(&path("id"))])
            .collect();
        let lazy_out: Vec<Vec<Value>> = lazy
            .finish()
            .into_iter()
            .map(|r| vec![r.get(&path("k")), r.get(&path("s")), r.get(&path("id"))])
            .collect();
        assert_eq!(lazy_out, eager_out, "mismatch at capacity={capacity}");
        if capacity == 0 {
            assert_eq!(materialized, 0);
        } else if capacity == 3 {
            assert!(materialized < rows.len(), "lazy path should skip rejected rows");
        }
    }
}
