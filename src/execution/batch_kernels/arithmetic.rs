//! Checked `Int64` and `Float64` arithmetic kernels (`+`, `-`, `*`, `/`).

use super::{Frontier, Operand, rows_before, set_rows};
use crate::common::types::Value;
use crate::execution::batch::TypedColumn;
use crate::execution::types::ExpressionError;
use crate::functions::registry::BuiltinKernel;
use crate::simd::bitmap::Bitmap;
use crate::simd::padded_vec::PaddedVec;

/// One operand of a binary kernel: a column's values, or the same value for every row.
#[derive(Clone, Copy)]
enum Side<'a, T> {
    Column(&'a [T]),
    Scalar(T),
}

impl<T: Copy> Side<'_, T> {
    #[inline]
    fn at(&self, row: usize) -> T {
        match self {
            Side::Column(values) => values[row],
            Side::Scalar(value) => *value,
        }
    }
}

/// A numeric operand, by the type that selects the arithmetic.
enum Numeric<'a> {
    Int(Side<'a, i64>),
    Float(Side<'a, f64>),
}

/// The numeric view of an operand with its NULL and MISSING bitmaps (none for a constant).
/// `None` for anything else, including a NULL or MISSING constant.
fn numeric<'a>(operand: &'a Operand<'_>) -> Option<(Numeric<'a>, Option<(&'a Bitmap, &'a Bitmap)>)> {
    match operand {
        Operand::Scalar(Value::Int(value)) => Some((Numeric::Int(Side::Scalar(*value)), None)),
        Operand::Scalar(Value::Float(value)) => Some((Numeric::Float(Side::Scalar(value.into_inner())), None)),
        Operand::Scalar(_) => None,
        Operand::Column(column) => match column.as_ref() {
            TypedColumn::Int64 { data, null, missing } => {
                Some((Numeric::Int(Side::Column(data)), Some((null, missing))))
            }
            TypedColumn::Float64 { data, null, missing } => {
                Some((Numeric::Float(Side::Column(data)), Some((null, missing))))
            }
            _ => None,
        },
    }
}

/// `f(left[row], right[row])` for every row, in one pass without per-row dispatch.
#[inline(always)]
fn zip_with<A: Copy, B: Copy, T>(
    left: Side<'_, A>,
    right: Side<'_, B>,
    len: usize,
    mut f: impl FnMut(A, B) -> T,
) -> Vec<T> {
    // Room for the padding `PaddedVec::from_vec` appends.
    let mut out = Vec::with_capacity(len + 32);
    match (left, right) {
        (Side::Column(left), Side::Column(right)) => {
            out.extend(left[..len].iter().zip(&right[..len]).map(|(&x, &y)| f(x, y)))
        }
        (Side::Column(left), Side::Scalar(y)) => out.extend(left[..len].iter().map(|&x| f(x, y))),
        (Side::Scalar(x), Side::Column(right)) => out.extend(right[..len].iter().map(|&y| f(x, y))),
        (Side::Scalar(x), Side::Scalar(y)) => out.extend((0..len).map(|_| f(x, y))),
    }
    out
}

/// The checked `i64` operation of `Plus`, `Minus`, `Times` and `Divide` (`intOp` in
/// `lean/Logq/Value.lean`); the divisor is not zero.
#[inline]
fn checked_int(kernel: BuiltinKernel, x: i64, y: i64) -> Option<i64> {
    match kernel {
        BuiltinKernel::Plus => x.checked_add(y),
        BuiltinKernel::Minus => x.checked_sub(y),
        BuiltinKernel::Times => x.checked_mul(y),
        _ => x.checked_div(y),
    }
}

/// `Plus`, `Minus`, `Times` and `Divide` over `Int64` and `Float64` operands, at least one of
/// them a column (`arith` in `lean/Logq/Value.lean`, `arithColumn_spec` in `Kernel.lean`).
///
/// A row is MISSING when either operand is, else NULL when either is, which is the AND of the
/// operands' bitmaps. Two integers give a checked integer: the loop computes wrapping results
/// and only records that some row overflowed, and a second pass over the evaluated rows then
/// finds the first one that really does — an overflow in a NULL, MISSING or inactive row's
/// stale data is not an error. An integer divided by zero is NULL. An integer and a float give
/// a float, the integer rounded to binary64 first; float arithmetic never fails.
pub(super) fn arithmetic(
    kernel: BuiltinKernel,
    left: &Operand<'_>,
    right: &Operand<'_>,
    len: usize,
    active: &Bitmap,
    frontier: &mut Frontier,
) -> Option<TypedColumn> {
    let (left, left_validity) = numeric(left)?;
    let (right, right_validity) = numeric(right)?;
    let (mut null, missing) = match (left_validity, right_validity) {
        (Some((left_null, left_missing)), Some((right_null, right_missing))) => {
            (left_null.and(right_null), left_missing.and(right_missing))
        }
        (Some((null, missing)), None) | (None, Some((null, missing))) => (null.clone(), missing.clone()),
        // A function of constants is called once by the caller.
        (None, None) => return None,
    };
    macro_rules! floats {
        (|$x:ident, $y:ident| $left:expr, $right:expr, $l:expr, $r:expr) => {
            match kernel {
                BuiltinKernel::Plus => zip_with($l, $r, len, |$x, $y| $left + $right),
                BuiltinKernel::Minus => zip_with($l, $r, len, |$x, $y| $left - $right),
                BuiltinKernel::Times => zip_with($l, $r, len, |$x, $y| $left * $right),
                BuiltinKernel::Modulo => zip_with($l, $r, len, |$x, $y| $left % $right),
                _ => zip_with($l, $r, len, |$x, $y| $left / $right),
            }
        };
    }
    let data = match (left, right) {
        (Numeric::Int(left), Numeric::Int(right)) => {
            let mut overflow = false;
            let data = match kernel {
                BuiltinKernel::Plus => zip_with(left, right, len, |x, y| {
                    let (value, overflowed) = x.overflowing_add(y);
                    overflow |= overflowed;
                    value
                }),
                BuiltinKernel::Minus => zip_with(left, right, len, |x, y| {
                    let (value, overflowed) = x.overflowing_sub(y);
                    overflow |= overflowed;
                    value
                }),
                BuiltinKernel::Times => zip_with(left, right, len, |x, y| {
                    let (value, overflowed) = x.overflowing_mul(y);
                    overflow |= overflowed;
                    value
                }),
                BuiltinKernel::Modulo => {
                    let mut by_zero = false;
                    let data = zip_with(left, right, len, |x, y| {
                        if y == 0 {
                            by_zero = true;
                            0
                        } else {
                            // MIN % -1 is mathematically zero, while hardware remainder traps.
                            x.checked_rem(y).unwrap_or(0)
                        }
                    });
                    if by_zero {
                        // Integer modulo by zero is NULL (where neither operand is MISSING).
                        for row in 0..len {
                            if right.at(row) == 0 {
                                null.unset(row);
                            }
                        }
                    }
                    data
                }
                _ => {
                    let mut by_zero = false;
                    let data = zip_with(left, right, len, |x, y| {
                        if y == 0 {
                            by_zero = true;
                            0
                        } else {
                            let (value, overflowed) = x.overflowing_div(y);
                            overflow |= overflowed;
                            value
                        }
                    });
                    if by_zero {
                        // Integer division by zero is NULL (where neither operand is MISSING).
                        for row in 0..len {
                            if right.at(row) == 0 {
                                null.unset(row);
                            }
                        }
                    }
                    data
                }
            };
            if overflow {
                let mut rows = null.and(&missing);
                rows.and_inplace(active);
                let rows = rows_before(&rows, frontier.limit());
                if let Some(row) =
                    set_rows(&rows).find(|&row| checked_int(kernel, left.at(row), right.at(row)).is_none())
                {
                    frontier.fail(row, ExpressionError::NumericOverflow);
                }
            }
            return Some(TypedColumn::Int64 {
                data: PaddedVec::from_vec(data),
                null,
                missing,
            });
        }
        (Numeric::Int(left), Numeric::Float(right)) => floats!(|x, y| x as f64, y, left, right),
        (Numeric::Float(left), Numeric::Int(right)) => floats!(|x, y| x, y as f64, left, right),
        (Numeric::Float(left), Numeric::Float(right)) => floats!(|x, y| x, y, left, right),
    };
    Some(TypedColumn::Float64 {
        data: PaddedVec::from_vec(data),
        null,
        missing,
    })
}

/// Checked unary `-` (`Negate`) and `+` (`UnaryPlus`) over `Int64` and `Float64` columns.
pub(super) fn unary_arithmetic(
    kernel: BuiltinKernel,
    operand: &Operand<'_>,
    len: usize,
    active: &Bitmap,
    frontier: &mut Frontier,
) -> Option<TypedColumn> {
    let Operand::Column(column) = operand else {
        return None;
    };
    match column.as_ref() {
        TypedColumn::Int64 { data, null, missing } => match kernel {
            BuiltinKernel::UnaryPlus => Some(TypedColumn::Int64 {
                data: PaddedVec::from_vec(data[..len].to_vec()),
                null: null.clone(),
                missing: missing.clone(),
            }),
            BuiltinKernel::Negate => {
                let mut overflow = false;
                let mut out = Vec::with_capacity(len + 32);
                out.extend(data[..len].iter().map(|&x| {
                    let (value, overflowed) = x.overflowing_neg();
                    overflow |= overflowed;
                    value
                }));
                if overflow {
                    let mut rows = null.and(missing);
                    rows.and_inplace(active);
                    let rows = rows_before(&rows, frontier.limit());
                    if let Some(row) = set_rows(&rows).find(|&row| data[row].checked_neg().is_none()) {
                        frontier.fail(row, ExpressionError::NumericOverflow);
                    }
                }
                Some(TypedColumn::Int64 {
                    data: PaddedVec::from_vec(out),
                    null: null.clone(),
                    missing: missing.clone(),
                })
            }
            _ => None,
        },
        TypedColumn::Float64 { data, null, missing } => match kernel {
            BuiltinKernel::UnaryPlus => Some(TypedColumn::Float64 {
                data: PaddedVec::from_vec(data[..len].to_vec()),
                null: null.clone(),
                missing: missing.clone(),
            }),
            BuiltinKernel::Negate => {
                let mut out = Vec::with_capacity(len + 32);
                out.extend(data[..len].iter().map(|&x| -x));
                Some(TypedColumn::Float64 {
                    data: PaddedVec::from_vec(out),
                    null: null.clone(),
                    missing: missing.clone(),
                })
            }
            _ => None,
        },
        _ => None,
    }
}

/// `abs`, `floor`, `ceil`/`ceiling`, and 1-arg `round` over `Int64` and `Float64` columns.
pub(super) fn math_unary(
    kernel: BuiltinKernel,
    operand: &Operand<'_>,
    len: usize,
    active: &Bitmap,
    frontier: &mut Frontier,
) -> Option<TypedColumn> {
    let Operand::Column(column) = operand else {
        return None;
    };
    match (kernel, column.as_ref()) {
        (BuiltinKernel::Abs, TypedColumn::Int64 { data, null, missing }) => {
            let mut overflow = false;
            let mut out = Vec::with_capacity(len + 32);
            out.extend(data[..len].iter().map(|&x| {
                let (value, overflowed) = x.overflowing_abs();
                overflow |= overflowed;
                value
            }));
            if overflow {
                let mut rows = null.and(missing);
                rows.and_inplace(active);
                let rows = rows_before(&rows, frontier.limit());
                if let Some(row) = set_rows(&rows).find(|&row| data[row].checked_abs().is_none()) {
                    frontier.fail(row, ExpressionError::NumericOverflow);
                }
            }
            Some(TypedColumn::Int64 {
                data: PaddedVec::from_vec(out),
                null: null.clone(),
                missing: missing.clone(),
            })
        }
        (BuiltinKernel::Abs, TypedColumn::Float64 { data, null, missing }) => {
            let mut out = Vec::with_capacity(len + 32);
            out.extend(data[..len].iter().map(|&x| x.abs()));
            Some(TypedColumn::Float64 {
                data: PaddedVec::from_vec(out),
                null: null.clone(),
                missing: missing.clone(),
            })
        }
        (
            BuiltinKernel::Floor | BuiltinKernel::Ceil | BuiltinKernel::Round,
            TypedColumn::Int64 { data, null, missing },
        ) => Some(TypedColumn::Int64 {
            data: PaddedVec::from_vec(data[..len].to_vec()),
            null: null.clone(),
            missing: missing.clone(),
        }),
        (
            BuiltinKernel::Floor | BuiltinKernel::Ceil | BuiltinKernel::Round,
            TypedColumn::Float64 { data, null, missing },
        ) => {
            let mut rows = null.and(missing);
            rows.and_inplace(active);
            let rows = rows_before(&rows, frontier.limit());
            let mut out = vec![0i64; len];
            for row in set_rows(&rows) {
                let rounded = match kernel {
                    BuiltinKernel::Floor => data[row].floor(),
                    BuiltinKernel::Ceil => data[row].ceil(),
                    _ => data[row].round(),
                };
                match crate::common::types::f64_trunc_to_checked_i64(rounded) {
                    Some(v) => out[row] = v,
                    None => {
                        frontier.fail(row, ExpressionError::NumericOverflow);
                        break;
                    }
                }
            }
            Some(TypedColumn::Int64 {
                data: PaddedVec::from_vec(out),
                null: null.clone(),
                missing: missing.clone(),
            })
        }
        _ => None,
    }
}

/// 2-arg `round(value_col, scalar_decimals)` over `Int64` -> `Int64` or `Float64` -> `Float64`.
pub(super) fn round_2arg(
    operand: &Operand<'_>,
    decimals_op: &Operand<'_>,
    len: usize,
    active: &Bitmap,
    frontier: &mut Frontier,
) -> Option<TypedColumn> {
    let (Operand::Column(column), Operand::Scalar(Value::Int(decimals_i64))) = (operand, decimals_op) else {
        return None;
    };
    let (is_int, null, missing) = match column.as_ref() {
        TypedColumn::Int64 { null, missing, .. } => (true, null, missing),
        TypedColumn::Float64 { null, missing, .. } => (false, null, missing),
        _ => return None,
    };
    let Ok(decimals) = i32::try_from(*decimals_i64) else {
        let mut rows = null.and(missing);
        rows.and_inplace(active);
        let rows = rows_before(&rows, frontier.limit());
        if let Some(row) = set_rows(&rows).next() {
            frontier.fail(row, ExpressionError::InvalidArguments);
        }
        return Some(if is_int {
            TypedColumn::Int64 {
                data: PaddedVec::from_vec(vec![0; len]),
                null: null.clone(),
                missing: missing.clone(),
            }
        } else {
            TypedColumn::Float64 {
                data: PaddedVec::from_vec(vec![0.0; len]),
                null: null.clone(),
                missing: missing.clone(),
            }
        });
    };
    match column.as_ref() {
        TypedColumn::Int64 { data, .. } => {
            if decimals >= 0 {
                return Some(TypedColumn::Int64 {
                    data: data.clone(),
                    null: null.clone(),
                    missing: missing.clone(),
                });
            }
            let mut out = vec![0i64; len];
            let mut rows = null.and(missing);
            rows.and_inplace(active);
            let rows = rows_before(&rows, frontier.limit());
            for row in set_rows(&rows) {
                match crate::functions::arithmetic::round_i64_decimals(data[row], decimals) {
                    Ok(v) => out[row] = v,
                    Err(err) => {
                        frontier.fail(row, err);
                        break;
                    }
                }
            }
            Some(TypedColumn::Int64 {
                data: PaddedVec::from_vec(out),
                null: null.clone(),
                missing: missing.clone(),
            })
        }
        TypedColumn::Float64 { data, .. } => {
            let mut out = Vec::with_capacity(len + 32);
            out.extend(
                data[..len]
                    .iter()
                    .map(|&v| crate::functions::arithmetic::round_f64_decimals(v, decimals)),
            );
            Some(TypedColumn::Float64 {
                data: PaddedVec::from_vec(out),
                null: null.clone(),
                missing: missing.clone(),
            })
        }
        _ => unreachable!(),
    }
}
