//! Arithmetic and math functions. Integer `+ - * /` and `abs` are checked: a result outside
//! Int64 is an error; integer division by zero is NULL. Int/Float mixtures round the integer to
//! Float64 first.

use crate::common::types::{Value, f64_trunc_to_checked_i64};
use crate::execution::types::ExpressionError;
use crate::functions::registry::{Arity, BuiltinKernel, FunctionDef, FunctionRegistry, NullHandling, RegistryError};
use ordered_float::OrderedFloat;
use std::cell::Cell;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};

/// Round `val` to `decimals` decimal places using logq's `round(x, d)` overflow-safe formula.
#[inline]
pub(crate) fn round_f64_decimals(val: f64, decimals: i32) -> f64 {
    if !val.is_finite() || decimals >= 309 {
        return val;
    }
    if decimals <= -309 {
        return 0.0;
    }
    if decimals < 0 {
        let factor = 10.0_f64.powi(-decimals);
        if !factor.is_finite() || factor == 0.0 {
            return 0.0;
        }
        return (val / factor).round() * factor;
    }
    let factor = 10.0_f64.powi(decimals);
    let scaled = val * factor;
    if !factor.is_finite() || factor == 0.0 || !scaled.is_finite() {
        return if decimals > 0 { val } else { 0.0 };
    }
    scaled.round() / factor
}

/// Round an exact `i64` to `decimals` decimal places (half away from zero), preserving `i64`
/// precision without passing through binary64.
#[inline]
pub(crate) fn round_i64_decimals(val: i64, decimals: i32) -> Result<i64, ExpressionError> {
    if decimals >= 0 {
        return Ok(val);
    }
    if decimals <= -20 {
        return Ok(0);
    }
    let step = 10_i128.pow((-decimals) as u32);
    let v = i128::from(val);
    let rem = v % step;
    let half = step / 2;
    let rounded = if rem >= half {
        v - rem + step
    } else if rem <= -half {
        v - rem - step
    } else {
        v - rem
    };
    i64::try_from(rounded).map_err(|_| ExpressionError::NumericOverflow)
}

/// Thread-local SplitMix64 PRNG seeded without panicking even if the system clock precedes the
/// Unix epoch, giving each call an independent pseudo-random 64-bit word.
pub(super) fn next_rand_u64() -> u64 {
    static SEED_COUNTER: AtomicU64 = AtomicU64::new(0x9e37_79b9_7f4a_7c15);
    thread_local! {
        static STATE: Cell<u64> = Cell::new({
            let time_nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0u64, |d| d.as_nanos() as u64);
            let seq = SEED_COUNTER.fetch_add(0x9e37_79b9_7f4a_7c15, AtomicOrdering::Relaxed);
            time_nanos ^ seq
        });
    }
    STATE.with(|cell| {
        let mut z = cell.get().wrapping_add(0x9e37_79b9_7f4a_7c15);
        cell.set(z);
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    })
}

/// Uniform `[0.0, 1.0)` float with 53 bits of precision from [`next_rand_u64`].
fn next_rand_unit_f64() -> f64 {
    (next_rand_u64() >> 11) as f64 * (1.0 / ((1u64 << 53) as f64))
}

pub fn register(registry: &mut FunctionRegistry) -> Result<(), RegistryError> {
    // ── Existing operator-style functions ──

    registry.register_builtin(
        BuiltinKernel::Plus,
        FunctionDef {
            name: "Plus".to_string(),
            arity: Arity::Exact(2),
            null_handling: NullHandling::Propagate,
            func: Box::new(|args| match (&args[0], &args[1]) {
                (Value::Int(a), Value::Int(b)) => a
                    .checked_add(*b)
                    .map(Value::Int)
                    .ok_or(ExpressionError::NumericOverflow),
                (Value::Float(a), Value::Float(b)) => Ok(Value::Float(OrderedFloat(a.into_inner() + b.into_inner()))),
                (Value::Int(a), Value::Float(b)) => Ok(Value::Float(OrderedFloat(*a as f64 + b.into_inner()))),
                (Value::Float(a), Value::Int(b)) => Ok(Value::Float(OrderedFloat(a.into_inner() + *b as f64))),
                _ => Err(ExpressionError::InvalidArguments),
            }),
        },
    )?;

    registry.register_builtin(
        BuiltinKernel::Minus,
        FunctionDef {
            name: "Minus".to_string(),
            arity: Arity::Exact(2),
            null_handling: NullHandling::Propagate,
            func: Box::new(|args| match (&args[0], &args[1]) {
                (Value::Int(a), Value::Int(b)) => a
                    .checked_sub(*b)
                    .map(Value::Int)
                    .ok_or(ExpressionError::NumericOverflow),
                (Value::Float(a), Value::Float(b)) => Ok(Value::Float(OrderedFloat(a.into_inner() - b.into_inner()))),
                (Value::Int(a), Value::Float(b)) => Ok(Value::Float(OrderedFloat(*a as f64 - b.into_inner()))),
                (Value::Float(a), Value::Int(b)) => Ok(Value::Float(OrderedFloat(a.into_inner() - *b as f64))),
                _ => Err(ExpressionError::InvalidArguments),
            }),
        },
    )?;

    registry.register_builtin(
        BuiltinKernel::Times,
        FunctionDef {
            name: "Times".to_string(),
            arity: Arity::Exact(2),
            null_handling: NullHandling::Propagate,
            func: Box::new(|args| match (&args[0], &args[1]) {
                (Value::Int(a), Value::Int(b)) => a
                    .checked_mul(*b)
                    .map(Value::Int)
                    .ok_or(ExpressionError::NumericOverflow),
                (Value::Float(a), Value::Float(b)) => Ok(Value::Float(OrderedFloat(a.into_inner() * b.into_inner()))),
                (Value::Int(a), Value::Float(b)) => Ok(Value::Float(OrderedFloat(*a as f64 * b.into_inner()))),
                (Value::Float(a), Value::Int(b)) => Ok(Value::Float(OrderedFloat(a.into_inner() * *b as f64))),
                _ => Err(ExpressionError::InvalidArguments),
            }),
        },
    )?;

    registry.register_builtin(
        BuiltinKernel::Divide,
        FunctionDef {
            name: "Divide".to_string(),
            arity: Arity::Exact(2),
            null_handling: NullHandling::Propagate,
            func: Box::new(|args| match (&args[0], &args[1]) {
                (Value::Int(a), Value::Int(b)) => {
                    if *b == 0 {
                        Ok(Value::Null)
                    } else {
                        a.checked_div(*b)
                            .map(Value::Int)
                            .ok_or(ExpressionError::NumericOverflow)
                    }
                }
                (Value::Float(a), Value::Float(b)) => Ok(Value::Float(OrderedFloat(a.into_inner() / b.into_inner()))),
                (Value::Int(a), Value::Float(b)) => Ok(Value::Float(OrderedFloat(*a as f64 / b.into_inner()))),
                (Value::Float(a), Value::Int(b)) => Ok(Value::Float(OrderedFloat(a.into_inner() / *b as f64))),
                _ => Err(ExpressionError::InvalidArguments),
            }),
        },
    )?;

    registry.register_builtin(
        BuiltinKernel::Modulo,
        FunctionDef {
            name: "Modulo".to_string(),
            arity: Arity::Exact(2),
            null_handling: NullHandling::Propagate,
            func: Box::new(|args| match (&args[0], &args[1]) {
                (Value::Int(a), Value::Int(b)) => {
                    if *b == 0 {
                        Ok(Value::Null)
                    } else {
                        // MIN % -1 is mathematically zero, while native i64 remainder traps.
                        Ok(Value::Int(a.checked_rem(*b).unwrap_or(0)))
                    }
                }
                (Value::Float(a), Value::Float(b)) => Ok(Value::Float(OrderedFloat(a.into_inner() % b.into_inner()))),
                (Value::Int(a), Value::Float(b)) => Ok(Value::Float(OrderedFloat(*a as f64 % b.into_inner()))),
                (Value::Float(a), Value::Int(b)) => Ok(Value::Float(OrderedFloat(a.into_inner() % *b as f64))),
                _ => Err(ExpressionError::InvalidArguments),
            }),
        },
    )?;

    registry.register_builtin(
        BuiltinKernel::Negate,
        FunctionDef {
            name: "Negate".to_string(),
            arity: Arity::Exact(1),
            null_handling: NullHandling::Propagate,
            func: Box::new(|args| match &args[0] {
                Value::Int(v) => v.checked_neg().map(Value::Int).ok_or(ExpressionError::NumericOverflow),
                Value::Float(v) => Ok(Value::Float(OrderedFloat(-v.into_inner()))),
                _ => Err(ExpressionError::InvalidArguments),
            }),
        },
    )?;

    registry.register_builtin(
        BuiltinKernel::UnaryPlus,
        FunctionDef {
            name: "UnaryPlus".to_string(),
            arity: Arity::Exact(1),
            null_handling: NullHandling::Propagate,
            func: Box::new(|args| match &args[0] {
                Value::Int(v) => Ok(Value::Int(*v)),
                Value::Float(v) => Ok(Value::Float(*v)),
                _ => Err(ExpressionError::InvalidArguments),
            }),
        },
    )?;

    // ── Basic math (Arity::Exact(1)) ──

    // abs
    registry.register_builtin(
        BuiltinKernel::Abs,
        FunctionDef {
            name: "abs".to_string(),
            arity: Arity::Exact(1),
            null_handling: NullHandling::Propagate,
            func: Box::new(|args| match &args[0] {
                Value::Int(v) => v.checked_abs().map(Value::Int).ok_or(ExpressionError::NumericOverflow),
                Value::Float(v) => Ok(Value::Float(OrderedFloat(v.into_inner().abs()))),
                _ => Err(ExpressionError::InvalidArguments),
            }),
        },
    )?;

    // ceil
    registry.register_builtin(
        BuiltinKernel::Ceil,
        FunctionDef {
            name: "ceil".to_string(),
            arity: Arity::Exact(1),
            null_handling: NullHandling::Propagate,
            func: Box::new(|args| match &args[0] {
                Value::Float(v) => f64_trunc_to_checked_i64(v.into_inner().ceil())
                    .map(Value::Int)
                    .ok_or(ExpressionError::NumericOverflow),
                Value::Int(v) => Ok(Value::Int(*v)),
                _ => Err(ExpressionError::InvalidArguments),
            }),
        },
    )?;

    // ceiling (alias for ceil)
    registry.register_builtin(
        BuiltinKernel::Ceil,
        FunctionDef {
            name: "ceiling".to_string(),
            arity: Arity::Exact(1),
            null_handling: NullHandling::Propagate,
            func: Box::new(|args| match &args[0] {
                Value::Float(v) => f64_trunc_to_checked_i64(v.into_inner().ceil())
                    .map(Value::Int)
                    .ok_or(ExpressionError::NumericOverflow),
                Value::Int(v) => Ok(Value::Int(*v)),
                _ => Err(ExpressionError::InvalidArguments),
            }),
        },
    )?;

    // floor
    registry.register_builtin(
        BuiltinKernel::Floor,
        FunctionDef {
            name: "floor".to_string(),
            arity: Arity::Exact(1),
            null_handling: NullHandling::Propagate,
            func: Box::new(|args| match &args[0] {
                Value::Float(v) => f64_trunc_to_checked_i64(v.into_inner().floor())
                    .map(Value::Int)
                    .ok_or(ExpressionError::NumericOverflow),
                Value::Int(v) => Ok(Value::Int(*v)),
                _ => Err(ExpressionError::InvalidArguments),
            }),
        },
    )?;

    // round: 1 arg → round to integer, 2 args → round to N decimals → Float
    registry.register_builtin(
        BuiltinKernel::Round,
        FunctionDef {
            name: "round".to_string(),
            arity: Arity::Range(1, 2),
            null_handling: NullHandling::Propagate,
            func: Box::new(|args| {
                if args.len() == 1 {
                    match &args[0] {
                        Value::Float(v) => f64_trunc_to_checked_i64(v.into_inner().round())
                            .map(Value::Int)
                            .ok_or(ExpressionError::NumericOverflow),
                        Value::Int(v) => Ok(Value::Int(*v)),
                        _ => Err(ExpressionError::InvalidArguments),
                    }
                } else {
                    // 2-arg form: round(value, decimals) preserves Int precision for Int inputs.
                    let decimals = match &args[1] {
                        Value::Int(d) => *d,
                        _ => return Err(ExpressionError::InvalidArguments),
                    };
                    match &args[0] {
                        Value::Int(v) => {
                            let d = i32::try_from(decimals).map_err(|_| ExpressionError::InvalidArguments)?;
                            Ok(Value::Int(round_i64_decimals(*v, d)?))
                        }
                        Value::Float(v) => {
                            let d = i32::try_from(decimals).map_err(|_| ExpressionError::InvalidArguments)?;
                            Ok(Value::Float(OrderedFloat(round_f64_decimals(v.into_inner(), d))))
                        }
                        _ => Err(ExpressionError::InvalidArguments),
                    }
                }
            }),
        },
    )?;

    // sqrt
    registry.register(FunctionDef {
        name: "sqrt".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match &args[0] {
            Value::Float(v) => Ok(Value::Float(OrderedFloat(v.into_inner().sqrt()))),
            Value::Int(v) => Ok(Value::Float(OrderedFloat((*v as f64).sqrt()))),
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // sign
    registry.register(FunctionDef {
        name: "sign".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match &args[0] {
            Value::Int(v) => Ok(Value::Int(if *v > 0 {
                1
            } else if *v < 0 {
                -1
            } else {
                0
            })),
            Value::Float(v) => {
                let f = v.into_inner();
                Ok(Value::Float(OrderedFloat(if f.is_nan() {
                    f
                } else if f > 0.0 {
                    1.0
                } else if f < 0.0 {
                    -1.0
                } else {
                    0.0
                })))
            }
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // truncate
    registry.register(FunctionDef {
        name: "truncate".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match &args[0] {
            Value::Float(v) => f64_trunc_to_checked_i64(v.into_inner())
                .map(Value::Int)
                .ok_or(ExpressionError::NumericOverflow),
            Value::Int(v) => Ok(Value::Int(*v)),
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // trunc (alias for truncate)
    registry.register(FunctionDef {
        name: "trunc".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match &args[0] {
            Value::Float(v) => f64_trunc_to_checked_i64(v.into_inner())
                .map(Value::Int)
                .ok_or(ExpressionError::NumericOverflow),
            Value::Int(v) => Ok(Value::Int(*v)),
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // ln
    registry.register(FunctionDef {
        name: "ln".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match &args[0] {
            Value::Float(v) => Ok(Value::Float(OrderedFloat(v.into_inner().ln()))),
            Value::Int(v) => Ok(Value::Float(OrderedFloat((*v as f64).ln()))),
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // log2
    registry.register(FunctionDef {
        name: "log2".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match &args[0] {
            Value::Float(v) => Ok(Value::Float(OrderedFloat(v.into_inner().log2()))),
            Value::Int(v) => Ok(Value::Float(OrderedFloat((*v as f64).log2()))),
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // log10
    registry.register(FunctionDef {
        name: "log10".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match &args[0] {
            Value::Float(v) => Ok(Value::Float(OrderedFloat(v.into_inner().log10()))),
            Value::Int(v) => Ok(Value::Float(OrderedFloat((*v as f64).log10()))),
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // exp
    registry.register(FunctionDef {
        name: "exp".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match &args[0] {
            Value::Float(v) => Ok(Value::Float(OrderedFloat(v.into_inner().exp()))),
            Value::Int(v) => Ok(Value::Float(OrderedFloat((*v as f64).exp()))),
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // ── Two-arg math (Arity::Exact(2)) ──

    // power
    registry.register(FunctionDef {
        name: "power".to_string(),
        arity: Arity::Exact(2),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| {
            let base = match &args[0] {
                Value::Float(v) => v.into_inner(),
                Value::Int(v) => *v as f64,
                _ => return Err(ExpressionError::InvalidArguments),
            };
            let exp = match &args[1] {
                Value::Float(v) => v.into_inner(),
                Value::Int(v) => *v as f64,
                _ => return Err(ExpressionError::InvalidArguments),
            };
            Ok(Value::Float(OrderedFloat(base.powf(exp))))
        }),
    })?;

    // pow (alias for power)
    registry.register(FunctionDef {
        name: "pow".to_string(),
        arity: Arity::Exact(2),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| {
            let base = match &args[0] {
                Value::Float(v) => v.into_inner(),
                Value::Int(v) => *v as f64,
                _ => return Err(ExpressionError::InvalidArguments),
            };
            let exp = match &args[1] {
                Value::Float(v) => v.into_inner(),
                Value::Int(v) => *v as f64,
                _ => return Err(ExpressionError::InvalidArguments),
            };
            Ok(Value::Float(OrderedFloat(base.powf(exp))))
        }),
    })?;

    // mod
    registry.register_builtin(
        BuiltinKernel::Modulo,
        FunctionDef {
            name: "mod".to_string(),
            arity: Arity::Exact(2),
            null_handling: NullHandling::Propagate,
            func: Box::new(|args| match (&args[0], &args[1]) {
                (Value::Int(a), Value::Int(b)) => {
                    if *b == 0 {
                        Ok(Value::Null)
                    } else {
                        // MIN % -1 is mathematically zero, but the native i64
                        // remainder instruction overflows along with division.
                        Ok(Value::Int(a.checked_rem(*b).unwrap_or(0)))
                    }
                }
                (Value::Float(a), Value::Float(b)) => Ok(Value::Float(OrderedFloat(a.into_inner() % b.into_inner()))),
                (Value::Int(a), Value::Float(b)) => Ok(Value::Float(OrderedFloat(*a as f64 % b.into_inner()))),
                (Value::Float(a), Value::Int(b)) => Ok(Value::Float(OrderedFloat(a.into_inner() % *b as f64))),
                _ => Err(ExpressionError::InvalidArguments),
            }),
        },
    )?;

    // modulus (alias for mod)
    registry.register_builtin(
        BuiltinKernel::Modulo,
        FunctionDef {
            name: "modulus".to_string(),
            arity: Arity::Exact(2),
            null_handling: NullHandling::Propagate,
            func: Box::new(|args| match (&args[0], &args[1]) {
                (Value::Int(a), Value::Int(b)) => {
                    if *b == 0 {
                        Ok(Value::Null)
                    } else {
                        Ok(Value::Int(a.checked_rem(*b).unwrap_or(0)))
                    }
                }
                (Value::Float(a), Value::Float(b)) => Ok(Value::Float(OrderedFloat(a.into_inner() % b.into_inner()))),
                (Value::Int(a), Value::Float(b)) => Ok(Value::Float(OrderedFloat(*a as f64 % b.into_inner()))),
                (Value::Float(a), Value::Int(b)) => Ok(Value::Float(OrderedFloat(a.into_inner() % *b as f64))),
                _ => Err(ExpressionError::InvalidArguments),
            }),
        },
    )?;

    // atan2
    registry.register(FunctionDef {
        name: "atan2".to_string(),
        arity: Arity::Exact(2),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| {
            let y = match &args[0] {
                Value::Float(v) => v.into_inner(),
                Value::Int(v) => *v as f64,
                _ => return Err(ExpressionError::InvalidArguments),
            };
            let x = match &args[1] {
                Value::Float(v) => v.into_inner(),
                Value::Int(v) => *v as f64,
                _ => return Err(ExpressionError::InvalidArguments),
            };
            Ok(Value::Float(OrderedFloat(y.atan2(x))))
        }),
    })?;

    // ── Constants (Arity::Exact(0)) ──

    // pi
    registry.register(FunctionDef {
        name: "pi".to_string(),
        arity: Arity::Exact(0),
        null_handling: NullHandling::Propagate,
        func: Box::new(|_args| Ok(Value::Float(OrderedFloat(std::f64::consts::PI)))),
    })?;

    // e
    registry.register(FunctionDef {
        name: "e".to_string(),
        arity: Arity::Exact(0),
        null_handling: NullHandling::Propagate,
        func: Box::new(|_args| Ok(Value::Float(OrderedFloat(std::f64::consts::E)))),
    })?;

    // infinity
    registry.register(FunctionDef {
        name: "infinity".to_string(),
        arity: Arity::Exact(0),
        null_handling: NullHandling::Propagate,
        func: Box::new(|_args| Ok(Value::Float(OrderedFloat(f64::INFINITY)))),
    })?;

    // nan
    registry.register(FunctionDef {
        name: "nan".to_string(),
        arity: Arity::Exact(0),
        null_handling: NullHandling::Propagate,
        func: Box::new(|_args| Ok(Value::Float(OrderedFloat(f64::NAN)))),
    })?;

    // ── Predicates (Arity::Exact(1), return Boolean) ──

    // is_nan
    registry.register(FunctionDef {
        name: "is_nan".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match &args[0] {
            Value::Float(v) => Ok(Value::Boolean(v.into_inner().is_nan())),
            Value::Int(_) => Ok(Value::Boolean(false)),
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // is_finite
    registry.register(FunctionDef {
        name: "is_finite".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match &args[0] {
            Value::Float(v) => Ok(Value::Boolean(v.into_inner().is_finite())),
            Value::Int(_) => Ok(Value::Boolean(true)),
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // is_infinite
    registry.register(FunctionDef {
        name: "is_infinite".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match &args[0] {
            Value::Float(v) => {
                let f = v.into_inner();
                Ok(Value::Boolean(!f.is_finite() && !f.is_nan()))
            }
            Value::Int(_) => Ok(Value::Boolean(false)),
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // ── Trig (Arity::Exact(1), all work in radians) ──

    // radians: degrees → Float
    registry.register(FunctionDef {
        name: "radians".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match &args[0] {
            Value::Float(v) => Ok(Value::Float(OrderedFloat(
                v.into_inner() * std::f64::consts::PI / 180.0,
            ))),
            Value::Int(v) => Ok(Value::Float(OrderedFloat(*v as f64 * std::f64::consts::PI / 180.0))),
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // degrees: radians → Float
    registry.register(FunctionDef {
        name: "degrees".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match &args[0] {
            Value::Float(v) => Ok(Value::Float(OrderedFloat(
                v.into_inner() * 180.0 / std::f64::consts::PI,
            ))),
            Value::Int(v) => Ok(Value::Float(OrderedFloat(*v as f64 * 180.0 / std::f64::consts::PI))),
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // sin
    registry.register(FunctionDef {
        name: "sin".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match &args[0] {
            Value::Float(v) => Ok(Value::Float(OrderedFloat(v.into_inner().sin()))),
            Value::Int(v) => Ok(Value::Float(OrderedFloat((*v as f64).sin()))),
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // cos
    registry.register(FunctionDef {
        name: "cos".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match &args[0] {
            Value::Float(v) => Ok(Value::Float(OrderedFloat(v.into_inner().cos()))),
            Value::Int(v) => Ok(Value::Float(OrderedFloat((*v as f64).cos()))),
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // tan
    registry.register(FunctionDef {
        name: "tan".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match &args[0] {
            Value::Float(v) => Ok(Value::Float(OrderedFloat(v.into_inner().tan()))),
            Value::Int(v) => Ok(Value::Float(OrderedFloat((*v as f64).tan()))),
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // asin
    registry.register(FunctionDef {
        name: "asin".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match &args[0] {
            Value::Float(v) => Ok(Value::Float(OrderedFloat(v.into_inner().asin()))),
            Value::Int(v) => Ok(Value::Float(OrderedFloat((*v as f64).asin()))),
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // acos
    registry.register(FunctionDef {
        name: "acos".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match &args[0] {
            Value::Float(v) => Ok(Value::Float(OrderedFloat(v.into_inner().acos()))),
            Value::Int(v) => Ok(Value::Float(OrderedFloat((*v as f64).acos()))),
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // atan
    registry.register(FunctionDef {
        name: "atan".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match &args[0] {
            Value::Float(v) => Ok(Value::Float(OrderedFloat(v.into_inner().atan()))),
            Value::Int(v) => Ok(Value::Float(OrderedFloat((*v as f64).atan()))),
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // cosh
    registry.register(FunctionDef {
        name: "cosh".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match &args[0] {
            Value::Float(v) => Ok(Value::Float(OrderedFloat(v.into_inner().cosh()))),
            Value::Int(v) => Ok(Value::Float(OrderedFloat((*v as f64).cosh()))),
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // tanh
    registry.register(FunctionDef {
        name: "tanh".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match &args[0] {
            Value::Float(v) => Ok(Value::Float(OrderedFloat(v.into_inner().tanh()))),
            Value::Int(v) => Ok(Value::Float(OrderedFloat((*v as f64).tanh()))),
            _ => Err(ExpressionError::InvalidArguments),
        }),
    })?;

    // ── Random (Arity::Exact(0)) ──

    // rand
    registry.register_volatile(FunctionDef {
        name: "rand".to_string(),
        arity: Arity::Exact(0),
        null_handling: NullHandling::Propagate,
        func: Box::new(|_args| Ok(Value::Float(OrderedFloat(next_rand_unit_f64())))),
    })?;

    // random (alias for rand)
    registry.register_volatile(FunctionDef {
        name: "random".to_string(),
        arity: Arity::Exact(0),
        null_handling: NullHandling::Propagate,
        func: Box::new(|_args| Ok(Value::Float(OrderedFloat(next_rand_unit_f64())))),
    })?;

    Ok(())
}

#[cfg(test)]
#[path = "arithmetic_tests.rs"]
mod tests;
