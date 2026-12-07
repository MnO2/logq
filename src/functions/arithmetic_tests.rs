use super::*;
use crate::common::types::Value;
use crate::functions::registry::FunctionRegistry;
use ordered_float::OrderedFloat;

fn make_registry() -> FunctionRegistry {
    let mut r = FunctionRegistry::new();
    register(&mut r).unwrap();
    r
}

// ── Existing operator tests ──

#[test]
fn test_plus_int() {
    let r = make_registry();
    assert_eq!(r.call("Plus", &[Value::Int(1), Value::Int(2)]), Ok(Value::Int(3)));
}

#[test]
fn test_plus_float() {
    let r = make_registry();
    let result = r.call(
        "Plus",
        &[Value::Float(OrderedFloat(1.5)), Value::Float(OrderedFloat(2.5))],
    );
    assert_eq!(result, Ok(Value::Float(OrderedFloat(4.0))));
}

#[test]
fn test_plus_int_float_coercion() {
    let r = make_registry();
    let result = r.call("Plus", &[Value::Int(1), Value::Float(OrderedFloat(2.5))]);
    assert_eq!(result, Ok(Value::Float(OrderedFloat(3.5))));
}

#[test]
fn test_plus_null_propagation() {
    let r = make_registry();
    assert_eq!(r.call("Plus", &[Value::Null, Value::Int(1)]), Ok(Value::Null));
    assert_eq!(r.call("Plus", &[Value::Missing, Value::Null]), Ok(Value::Missing));
}

#[test]
fn test_divide_by_zero() {
    let r = make_registry();
    assert_eq!(r.call("Divide", &[Value::Int(1), Value::Int(0)]), Ok(Value::Null));
}

#[test]
fn test_minus_int() {
    let r = make_registry();
    assert_eq!(r.call("Minus", &[Value::Int(5), Value::Int(3)]), Ok(Value::Int(2)));
}

#[test]
fn test_times_int() {
    let r = make_registry();
    assert_eq!(r.call("Times", &[Value::Int(3), Value::Int(4)]), Ok(Value::Int(12)));
}

// ── New arithmetic function tests ──

#[test]
fn test_abs_int() {
    let r = make_registry();
    assert_eq!(r.call("abs", &[Value::Int(-5)]), Ok(Value::Int(5)));
}

#[test]
fn test_abs_float() {
    let r = make_registry();
    assert_eq!(
        r.call("abs", &[Value::Float(OrderedFloat(-std::f64::consts::PI))]),
        Ok(Value::Float(OrderedFloat(std::f64::consts::PI)))
    );
}

#[test]
fn test_ceil() {
    let r = make_registry();
    assert_eq!(r.call("ceil", &[Value::Float(OrderedFloat(2.3))]), Ok(Value::Int(3)));
}

#[test]
fn test_ceiling_alias() {
    let r = make_registry();
    assert_eq!(r.call("ceiling", &[Value::Float(OrderedFloat(2.3))]), Ok(Value::Int(3)));
}

#[test]
fn test_ceil_int_passthrough() {
    let r = make_registry();
    assert_eq!(r.call("ceil", &[Value::Int(5)]), Ok(Value::Int(5)));
}

#[test]
fn test_floor() {
    let r = make_registry();
    assert_eq!(r.call("floor", &[Value::Float(OrderedFloat(2.7))]), Ok(Value::Int(2)));
}

#[test]
fn test_floor_int_passthrough() {
    let r = make_registry();
    assert_eq!(r.call("floor", &[Value::Int(5)]), Ok(Value::Int(5)));
}

#[test]
fn test_round() {
    let r = make_registry();
    assert_eq!(r.call("round", &[Value::Float(OrderedFloat(2.5))]), Ok(Value::Int(3)));
}

#[test]
fn test_round_down() {
    let r = make_registry();
    assert_eq!(r.call("round", &[Value::Float(OrderedFloat(2.3))]), Ok(Value::Int(2)));
}

#[test]
fn test_round_two_args() {
    let r = make_registry();
    assert_eq!(
        r.call(
            "round",
            &[Value::Float(OrderedFloat(std::f64::consts::PI)), Value::Int(2)],
        ),
        Ok(Value::Float(OrderedFloat(314.0 / 100.0)))
    );
    assert_eq!(
        r.call("round", &[Value::Float(OrderedFloat(1.5)), Value::Int(400)]),
        Ok(Value::Float(OrderedFloat(1.5)))
    );
    assert_eq!(
        r.call("round", &[Value::Float(OrderedFloat(1.5)), Value::Int(-400)]),
        Ok(Value::Float(OrderedFloat(0.0)))
    );
    match r.call("sign", &[Value::Float(OrderedFloat(f64::NAN))]) {
        Ok(Value::Float(v)) => assert!(v.into_inner().is_nan()),
        other => panic!("Expected Float(NaN), got {:?}", other),
    }
    assert_eq!(r.call("is_nan", &[Value::Int(42)]), Ok(Value::Boolean(false)));
    assert_eq!(r.call("is_finite", &[Value::Int(42)]), Ok(Value::Boolean(true)));
    assert_eq!(r.call("is_infinite", &[Value::Int(42)]), Ok(Value::Boolean(false)));
}

#[test]
fn test_round_int_passthrough() {
    let r = make_registry();
    assert_eq!(r.call("round", &[Value::Int(5)]), Ok(Value::Int(5)));
}

#[test]
fn test_power() {
    let r = make_registry();
    assert_eq!(
        r.call("power", &[Value::Int(2), Value::Int(3)]),
        Ok(Value::Float(OrderedFloat(8.0)))
    );
}

#[test]
fn test_pow_alias() {
    let r = make_registry();
    assert_eq!(
        r.call("pow", &[Value::Int(2), Value::Int(3)]),
        Ok(Value::Float(OrderedFloat(8.0)))
    );
}

#[test]
fn test_power_float() {
    let r = make_registry();
    assert_eq!(
        r.call(
            "power",
            &[Value::Float(OrderedFloat(2.0)), Value::Float(OrderedFloat(0.5))]
        ),
        Ok(Value::Float(OrderedFloat(2.0_f64.powf(0.5))))
    );
}

#[test]
fn test_mod_int() {
    let r = make_registry();
    assert_eq!(r.call("mod", &[Value::Int(10), Value::Int(3)]), Ok(Value::Int(1)));
}

#[test]
fn test_mod_by_zero() {
    let r = make_registry();
    assert_eq!(r.call("mod", &[Value::Int(10), Value::Int(0)]), Ok(Value::Null));
}

#[test]
fn test_modulus_alias() {
    let r = make_registry();
    assert_eq!(r.call("modulus", &[Value::Int(10), Value::Int(3)]), Ok(Value::Int(1)));
}

#[test]
fn test_sqrt() {
    let r = make_registry();
    assert_eq!(
        r.call("sqrt", &[Value::Float(OrderedFloat(9.0))]),
        Ok(Value::Float(OrderedFloat(3.0)))
    );
}

#[test]
fn test_sqrt_int() {
    let r = make_registry();
    assert_eq!(r.call("sqrt", &[Value::Int(16)]), Ok(Value::Float(OrderedFloat(4.0))));
}

#[test]
fn test_sign() {
    let r = make_registry();
    assert_eq!(r.call("sign", &[Value::Int(-5)]), Ok(Value::Int(-1)));
    assert_eq!(r.call("sign", &[Value::Int(0)]), Ok(Value::Int(0)));
    assert_eq!(r.call("sign", &[Value::Int(5)]), Ok(Value::Int(1)));
}

#[test]
fn test_sign_float() {
    let r = make_registry();
    assert_eq!(
        r.call("sign", &[Value::Float(OrderedFloat(-2.5))]),
        Ok(Value::Float(OrderedFloat(-1.0)))
    );
    assert_eq!(
        r.call("sign", &[Value::Float(OrderedFloat(0.0))]),
        Ok(Value::Float(OrderedFloat(0.0)))
    );
    assert_eq!(
        r.call("sign", &[Value::Float(OrderedFloat(2.5))]),
        Ok(Value::Float(OrderedFloat(1.0)))
    );
}

#[test]
fn test_truncate() {
    let r = make_registry();
    assert_eq!(
        r.call("truncate", &[Value::Float(OrderedFloat(2.9))]),
        Ok(Value::Int(2))
    );
    assert_eq!(
        r.call("truncate", &[Value::Float(OrderedFloat(-2.9))]),
        Ok(Value::Int(-2))
    );
}

#[test]
fn test_trunc_alias() {
    let r = make_registry();
    assert_eq!(r.call("trunc", &[Value::Float(OrderedFloat(2.9))]), Ok(Value::Int(2)));
}

#[test]
fn test_ln() {
    let r = make_registry();
    assert_eq!(
        r.call("ln", &[Value::Float(OrderedFloat(1.0))]),
        Ok(Value::Float(OrderedFloat(0.0)))
    );
}

#[test]
fn test_ln_e() {
    let r = make_registry();
    let result = r.call("ln", &[Value::Float(OrderedFloat(std::f64::consts::E))]);
    match result {
        Ok(Value::Float(v)) => {
            let diff = (v.into_inner() - 1.0).abs();
            assert!(diff < 1e-12, "ln(e) should be ~1.0, got {}", v.into_inner());
        }
        other => panic!("Expected Float, got {:?}", other),
    }
}

#[test]
fn test_log2() {
    let r = make_registry();
    assert_eq!(
        r.call("log2", &[Value::Float(OrderedFloat(8.0))]),
        Ok(Value::Float(OrderedFloat(3.0)))
    );
}

#[test]
fn test_log10() {
    let r = make_registry();
    assert_eq!(
        r.call("log10", &[Value::Float(OrderedFloat(100.0))]),
        Ok(Value::Float(OrderedFloat(2.0)))
    );
}

#[test]
fn test_exp() {
    let r = make_registry();
    assert_eq!(
        r.call("exp", &[Value::Float(OrderedFloat(0.0))]),
        Ok(Value::Float(OrderedFloat(1.0)))
    );
}

#[test]
fn test_exp_int() {
    let r = make_registry();
    assert_eq!(r.call("exp", &[Value::Int(0)]), Ok(Value::Float(OrderedFloat(1.0))));
}

#[test]
fn test_atan2() {
    let r = make_registry();
    assert_eq!(
        r.call(
            "atan2",
            &[Value::Float(OrderedFloat(1.0)), Value::Float(OrderedFloat(1.0))]
        ),
        Ok(Value::Float(OrderedFloat(1.0_f64.atan2(1.0))))
    );
}

#[test]
fn test_pi() {
    let r = make_registry();
    assert_eq!(r.call("pi", &[]), Ok(Value::Float(OrderedFloat(std::f64::consts::PI))));
}

#[test]
fn test_e_constant() {
    let r = make_registry();
    assert_eq!(r.call("e", &[]), Ok(Value::Float(OrderedFloat(std::f64::consts::E))));
}

#[test]
fn test_infinity() {
    let r = make_registry();
    assert_eq!(r.call("infinity", &[]), Ok(Value::Float(OrderedFloat(f64::INFINITY))));
}

#[test]
fn test_nan_constant() {
    let r = make_registry();
    let result = r.call("nan", &[]);
    match result {
        Ok(Value::Float(v)) => assert!(v.into_inner().is_nan()),
        other => panic!("Expected Float(NaN), got {:?}", other),
    }
}

#[test]
fn test_is_nan() {
    let r = make_registry();
    assert_eq!(
        r.call("is_nan", &[Value::Float(OrderedFloat(f64::NAN))]),
        Ok(Value::Boolean(true))
    );
    assert_eq!(
        r.call("is_nan", &[Value::Float(OrderedFloat(1.0))]),
        Ok(Value::Boolean(false))
    );
}

#[test]
fn test_is_finite() {
    let r = make_registry();
    assert_eq!(
        r.call("is_finite", &[Value::Float(OrderedFloat(1.0))]),
        Ok(Value::Boolean(true))
    );
    assert_eq!(
        r.call("is_finite", &[Value::Float(OrderedFloat(f64::INFINITY))]),
        Ok(Value::Boolean(false))
    );
}

#[test]
fn test_is_infinite() {
    let r = make_registry();
    assert_eq!(
        r.call("is_infinite", &[Value::Float(OrderedFloat(f64::INFINITY))]),
        Ok(Value::Boolean(true))
    );
    assert_eq!(
        r.call("is_infinite", &[Value::Float(OrderedFloat(f64::NEG_INFINITY))]),
        Ok(Value::Boolean(true))
    );
    assert_eq!(
        r.call("is_infinite", &[Value::Float(OrderedFloat(1.0))]),
        Ok(Value::Boolean(false))
    );
    assert_eq!(
        r.call("is_infinite", &[Value::Float(OrderedFloat(f64::NAN))]),
        Ok(Value::Boolean(false))
    );
}

#[test]
fn test_sin() {
    let r = make_registry();
    let result = r.call("sin", &[Value::Float(OrderedFloat(0.0))]);
    assert_eq!(result, Ok(Value::Float(OrderedFloat(0.0))));
}

#[test]
fn test_cos() {
    let r = make_registry();
    let result = r.call("cos", &[Value::Float(OrderedFloat(0.0))]);
    assert_eq!(result, Ok(Value::Float(OrderedFloat(1.0))));
}

#[test]
fn test_tan() {
    let r = make_registry();
    let result = r.call("tan", &[Value::Float(OrderedFloat(0.0))]);
    assert_eq!(result, Ok(Value::Float(OrderedFloat(0.0))));
}

#[test]
fn test_asin() {
    let r = make_registry();
    let result = r.call("asin", &[Value::Float(OrderedFloat(0.0))]);
    assert_eq!(result, Ok(Value::Float(OrderedFloat(0.0))));
}

#[test]
fn test_acos() {
    let r = make_registry();
    let result = r.call("acos", &[Value::Float(OrderedFloat(1.0))]);
    assert_eq!(result, Ok(Value::Float(OrderedFloat(0.0))));
}

#[test]
fn test_atan() {
    let r = make_registry();
    let result = r.call("atan", &[Value::Float(OrderedFloat(0.0))]);
    assert_eq!(result, Ok(Value::Float(OrderedFloat(0.0))));
}

#[test]
fn test_cosh() {
    let r = make_registry();
    let result = r.call("cosh", &[Value::Float(OrderedFloat(0.0))]);
    assert_eq!(result, Ok(Value::Float(OrderedFloat(1.0))));
}

#[test]
fn test_tanh() {
    let r = make_registry();
    let result = r.call("tanh", &[Value::Float(OrderedFloat(0.0))]);
    assert_eq!(result, Ok(Value::Float(OrderedFloat(0.0))));
}

#[test]
fn test_radians() {
    let r = make_registry();
    let result = r.call("radians", &[Value::Float(OrderedFloat(180.0))]);
    assert_eq!(result, Ok(Value::Float(OrderedFloat(std::f64::consts::PI))));
}

#[test]
fn test_degrees() {
    let r = make_registry();
    let result = r.call("degrees", &[Value::Float(OrderedFloat(std::f64::consts::PI))]);
    assert_eq!(result, Ok(Value::Float(OrderedFloat(180.0))));
}

#[test]
fn test_rand_returns_float() {
    let r = make_registry();
    let result = r.call("rand", &[]);
    match result {
        Ok(Value::Float(v)) => {
            let f = v.into_inner();
            assert!((0.0..1.0).contains(&f), "rand() should return [0.0, 1.0), got {}", f);
        }
        other => panic!("Expected Float, got {:?}", other),
    }
}

#[test]
fn test_random_alias() {
    let r = make_registry();
    let result = r.call("random", &[]);
    match result {
        Ok(Value::Float(v)) => {
            let f = v.into_inner();
            assert!((0.0..1.0).contains(&f), "random() should return [0.0, 1.0), got {}", f);
        }
        other => panic!("Expected Float, got {:?}", other),
    }
}

#[test]
fn test_trig_with_int() {
    let r = make_registry();
    assert_eq!(r.call("sin", &[Value::Int(0)]), Ok(Value::Float(OrderedFloat(0.0))));
    assert_eq!(r.call("cos", &[Value::Int(0)]), Ok(Value::Float(OrderedFloat(1.0))));
}
