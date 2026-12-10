//! Typed datetime kernels (`date_part`, `time_bucket`) over `DateTime`, `Utf8`, and `DictUtf8`.

use super::{Frontier, Operand, evaluated_rows, first_set_below, rows_before, set_rows, validity};
use crate::common::types::Value;
use crate::execution::batch::TypedColumn;
use crate::execution::types::ExpressionError;
use crate::functions::registry::BuiltinKernel;
use crate::simd::bitmap::Bitmap;
use crate::simd::padded_vec::PaddedVec;

/// `date_part(unit, dt)` over `TypedColumn::DateTime`, `TypedColumn::Utf8`, or `TypedColumn::DictUtf8`.
pub(super) fn date_part_column(
    unit_str: &str,
    column: &TypedColumn,
    len: usize,
    active: &Bitmap,
    frontier: &mut Frontier,
) -> Option<TypedColumn> {
    use crate::common::types::{DatePartUnit, parse_date_part_unit};
    use crate::functions::datetime::{extract_date_part, extract_parsed_date_part, parse_rfc3339_bytes};

    let (null, missing) = match column {
        TypedColumn::DateTime { null, missing, .. }
        | TypedColumn::Utf8 { null, missing, .. }
        | TypedColumn::DictUtf8 { null, missing, .. } => (null, missing),
        _ => return None,
    };
    let rows = evaluated_rows(column, active, frontier);
    let unit = match parse_date_part_unit(unit_str) {
        Ok(unit) => unit,
        Err(error) => {
            if let Some(row) = first_set_below(&rows, frontier.limit()) {
                // For string columns, match row-evaluator precedence: timestamp parsing runs
                // before `parse_date_part_unit` (`extract_timestamp(&args[1])?` runs first).
                let row_error = match column {
                    TypedColumn::Utf8 { data, offsets, .. } => {
                        let bytes = &data[offsets[row] as usize..offsets[row + 1] as usize];
                        match parse_rfc3339_bytes(bytes) {
                            Ok(_) => error.into(),
                            Err(ts_err) => ts_err,
                        }
                    }
                    TypedColumn::DictUtf8 {
                        dict_data,
                        dict_offsets,
                        codes,
                        ..
                    } => {
                        let c = codes[row] as usize;
                        let bytes = &dict_data[dict_offsets[c] as usize..dict_offsets[c + 1] as usize];
                        match parse_rfc3339_bytes(bytes) {
                            Ok(_) => error.into(),
                            Err(ts_err) => ts_err,
                        }
                    }
                    _ => error.into(),
                };
                frontier.fail(row, row_error);
            }
            return Some(TypedColumn::Float64 {
                data: PaddedVec::from_vec(vec![0.0; len]),
                null: null.clone(),
                missing: missing.clone(),
            });
        }
    };
    let mut out = vec![0.0f64; len];
    match column {
        TypedColumn::DateTime { data, .. } => {
            for row in set_rows(&rows) {
                let micros = data[row];
                let secs = micros.div_euclid(1_000_000);
                let subsec_micros = micros.rem_euclid(1_000_000) as u32;
                out[row] = match unit {
                    DatePartUnit::Millisecond => (subsec_micros / 1_000) as f64,
                    DatePartUnit::Second => secs.rem_euclid(60) as f64,
                    DatePartUnit::Minute => (secs.rem_euclid(3600) / 60) as f64,
                    DatePartUnit::Hour => (secs.rem_euclid(86400) / 3600) as f64,
                    DatePartUnit::Epoch => secs as f64 + f64::from(subsec_micros * 1_000) / 1_000_000_000.0,
                    _ => {
                        let dt = chrono::DateTime::from_timestamp(secs, subsec_micros * 1_000)
                            .expect("valid timestamp")
                            .fixed_offset();
                        extract_date_part(unit, &dt)
                    }
                };
            }
        }
        TypedColumn::Utf8 { data, offsets, .. } => {
            for row in set_rows(&rows) {
                let bytes = &data[offsets[row] as usize..offsets[row + 1] as usize];
                match parse_rfc3339_bytes(bytes) {
                    Ok(p) => out[row] = extract_parsed_date_part(unit, p),
                    Err(error) => {
                        frontier.fail(row, error);
                        break;
                    }
                }
            }
        }
        TypedColumn::DictUtf8 {
            dict_data,
            dict_offsets,
            codes,
            ..
        } => {
            let dict_len = dict_offsets.len().saturating_sub(1);
            let mut cache: Vec<Option<f64>> = vec![None; dict_len];
            for row in set_rows(&rows) {
                let c = codes[row] as usize;
                let value = if let Some(v) = cache[c] {
                    v
                } else {
                    let bytes = &dict_data[dict_offsets[c] as usize..dict_offsets[c + 1] as usize];
                    match parse_rfc3339_bytes(bytes) {
                        Ok(p) => {
                            let v = extract_parsed_date_part(unit, p);
                            cache[c] = Some(v);
                            v
                        }
                        Err(error) => {
                            frontier.fail(row, error);
                            break;
                        }
                    }
                };
                out[row] = value;
            }
        }
        _ => unreachable!(),
    }
    Some(TypedColumn::Float64 {
        data: PaddedVec::from_vec(out),
        null: null.clone(),
        missing: missing.clone(),
    })
}

/// `time_bucket(interval, dt)` over `TypedColumn::DateTime`, `TypedColumn::Utf8`, or `TypedColumn::DictUtf8`.
pub(super) fn time_bucket_column(
    interval: &str,
    column: &TypedColumn,
    len: usize,
    active: &Bitmap,
    frontier: &mut Frontier,
) -> Option<TypedColumn> {
    use crate::functions::datetime::{CompiledTimeBucket, ParsedRfc3339, parse_rfc3339_bytes};

    let (null, missing) = match column {
        TypedColumn::DateTime { null, missing, .. }
        | TypedColumn::Utf8 { null, missing, .. }
        | TypedColumn::DictUtf8 { null, missing, .. } => (null, missing),
        _ => return None,
    };
    let rows = evaluated_rows(column, active, frontier);
    let compiled = match CompiledTimeBucket::parse(interval) {
        Ok(compiled) => compiled,
        Err(error) => {
            if let Some(row) = first_set_below(&rows, frontier.limit()) {
                // Match row-evaluator precedence: timestamp string parsing runs before interval parsing.
                let row_error = match column {
                    TypedColumn::Utf8 { data, offsets, .. } => {
                        let bytes = &data[offsets[row] as usize..offsets[row + 1] as usize];
                        match parse_rfc3339_bytes(bytes) {
                            Ok(_) => error,
                            Err(ts_err) => ts_err,
                        }
                    }
                    TypedColumn::DictUtf8 {
                        dict_data,
                        dict_offsets,
                        codes,
                        ..
                    } => {
                        let c = codes[row] as usize;
                        let bytes = &dict_data[dict_offsets[c] as usize..dict_offsets[c + 1] as usize];
                        match parse_rfc3339_bytes(bytes) {
                            Ok(_) => error,
                            Err(ts_err) => ts_err,
                        }
                    }
                    _ => error,
                };
                frontier.fail(row, row_error);
            }
            return Some(TypedColumn::DateTime {
                data: PaddedVec::from_vec(vec![0i64; len]),
                null: null.clone(),
                missing: missing.clone(),
            });
        }
    };
    let step_secs = match compiled {
        CompiledTimeBucket::Seconds(n) => Some(i64::from(n)),
        CompiledTimeBucket::Minutes(n) => Some(i64::from(n) * 60),
        CompiledTimeBucket::Hours(n) => Some(i64::from(n) * 3600),
        CompiledTimeBucket::Days(_) => None,
    };

    if let TypedColumn::DateTime { data, .. } = column {
        let mut out = vec![0i64; len];
        for row in set_rows(&rows) {
            let micros = data[row];
            let secs = micros.div_euclid(1_000_000);
            if let Some(step) = step_secs {
                if let Some(bucket_micros) = secs
                    .div_euclid(step)
                    .checked_mul(step)
                    .and_then(|s| s.checked_mul(1_000_000))
                {
                    out[row] = bucket_micros;
                    continue;
                }
            }
            let nanos = (micros.rem_euclid(1_000_000) * 1000) as u32;
            let dt = chrono::DateTime::from_timestamp(secs, nanos)
                .expect("valid timestamp")
                .fixed_offset();
            match compiled.apply(&dt) {
                Ok(bucketed) => out[row] = bucketed.timestamp_micros(),
                Err(error) => {
                    frontier.fail(row, error);
                    break;
                }
            }
        }
        return Some(TypedColumn::DateTime {
            data: PaddedVec::from_vec(out),
            null: null.clone(),
            missing: missing.clone(),
        });
    }

    // String timestamp path (`Utf8` / `DictUtf8`): emit compact UTC `TypedColumn::DateTime` when
    // every evaluated row is UTC (`offset_secs == 0`), lazily promoting to `TypedColumn::Mixed`
    // only if a non-UTC offset appears (so `FixedOffset` is preserved identically to rows).
    #[derive(Clone)]
    enum BucketCell {
        UtcMicros(i64),
        Fixed(chrono::DateTime<chrono::FixedOffset>),
    }
    let bucket_parsed = |p: ParsedRfc3339| -> Result<BucketCell, ExpressionError> {
        if p.offset_secs == 0 {
            if let Some(step) = step_secs {
                let secs = p.utc_secs();
                if let Some(bucket_micros) = secs
                    .div_euclid(step)
                    .checked_mul(step)
                    .and_then(|s| s.checked_mul(1_000_000))
                {
                    return Ok(BucketCell::UtcMicros(bucket_micros));
                }
            }
            let dt = p.to_datetime()?;
            let bucketed = compiled.apply(&dt)?;
            return Ok(BucketCell::UtcMicros(bucketed.timestamp_micros()));
        }
        let dt = p.to_datetime()?;
        compiled.apply(&dt).map(BucketCell::Fixed)
    };

    let promote_to_mixed = |out_micros: &[i64], upto_row: usize| -> Vec<Value> {
        let mut mixed = vec![Value::Missing; len];
        for r in 0..len {
            if !missing.is_set(r) {
                mixed[r] = Value::Missing;
            } else if !null.is_set(r) {
                mixed[r] = Value::Null;
            } else if r < upto_row && rows.is_set(r) {
                let m = out_micros[r];
                let secs = m.div_euclid(1_000_000);
                let nanos = (m.rem_euclid(1_000_000) * 1000) as u32;
                let dt = chrono::DateTime::from_timestamp(secs, nanos)
                    .expect("valid timestamp")
                    .fixed_offset();
                mixed[r] = Value::DateTime(dt);
            }
        }
        mixed
    };

    let mut out_micros = vec![0i64; len];
    let mut out_mixed: Option<Vec<Value>> = None;

    match column {
        TypedColumn::Utf8 { data, offsets, .. } => {
            for row in set_rows(&rows) {
                let bytes = &data[offsets[row] as usize..offsets[row + 1] as usize];
                let cell = match parse_rfc3339_bytes(bytes).and_then(&bucket_parsed) {
                    Ok(cell) => cell,
                    Err(error) => {
                        frontier.fail(row, error);
                        break;
                    }
                };
                match cell {
                    BucketCell::UtcMicros(m) => {
                        if let Some(mixed) = out_mixed.as_mut() {
                            let secs = m.div_euclid(1_000_000);
                            let nanos = (m.rem_euclid(1_000_000) * 1000) as u32;
                            let dt = chrono::DateTime::from_timestamp(secs, nanos)
                                .expect("valid timestamp")
                                .fixed_offset();
                            mixed[row] = Value::DateTime(dt);
                        } else {
                            out_micros[row] = m;
                        }
                    }
                    BucketCell::Fixed(dt) => {
                        let mixed = out_mixed.get_or_insert_with(|| promote_to_mixed(&out_micros, row));
                        mixed[row] = Value::DateTime(dt);
                    }
                }
            }
        }
        TypedColumn::DictUtf8 {
            dict_data,
            dict_offsets,
            codes,
            ..
        } => {
            let dict_len = dict_offsets.len().saturating_sub(1);
            let mut cache: Vec<Option<BucketCell>> = vec![None; dict_len];
            for row in set_rows(&rows) {
                let c = codes[row] as usize;
                let cell = if let Some(cached) = cache[c].clone() {
                    cached
                } else {
                    let bytes = &dict_data[dict_offsets[c] as usize..dict_offsets[c + 1] as usize];
                    match parse_rfc3339_bytes(bytes).and_then(&bucket_parsed) {
                        Ok(parsed) => {
                            cache[c] = Some(parsed.clone());
                            parsed
                        }
                        Err(error) => {
                            frontier.fail(row, error);
                            break;
                        }
                    }
                };
                match cell {
                    BucketCell::UtcMicros(m) => {
                        if let Some(mixed) = out_mixed.as_mut() {
                            let secs = m.div_euclid(1_000_000);
                            let nanos = (m.rem_euclid(1_000_000) * 1000) as u32;
                            let dt = chrono::DateTime::from_timestamp(secs, nanos)
                                .expect("valid timestamp")
                                .fixed_offset();
                            mixed[row] = Value::DateTime(dt);
                        } else {
                            out_micros[row] = m;
                        }
                    }
                    BucketCell::Fixed(dt) => {
                        let mixed = out_mixed.get_or_insert_with(|| promote_to_mixed(&out_micros, row));
                        mixed[row] = Value::DateTime(dt);
                    }
                }
            }
        }
        _ => unreachable!(),
    }

    match out_mixed {
        Some(data) => Some(TypedColumn::Mixed {
            data,
            null: null.clone(),
            missing: missing.clone(),
        }),
        None => Some(TypedColumn::DateTime {
            data: PaddedVec::from_vec(out_micros),
            null: null.clone(),
            missing: missing.clone(),
        }),
    }
}

#[inline]
fn micros_to_utc_datetime(micros: i64) -> chrono::DateTime<chrono::FixedOffset> {
    let secs = micros.div_euclid(1_000_000);
    let nanos = (micros.rem_euclid(1_000_000) * 1_000) as u32;
    chrono::DateTime::from_timestamp(secs, nanos)
        .expect("valid timestamp")
        .fixed_offset()
}

#[inline]
fn datetime_to_utc_micros(dt: &chrono::DateTime<chrono::FixedOffset>) -> Option<i64> {
    let nanos = dt.timestamp_subsec_nanos();
    if dt.offset().local_minus_utc() == 0 && nanos < 1_000_000_000 && nanos % 1_000 == 0 {
        dt.timestamp()
            .checked_mul(1_000_000)
            .and_then(|m| m.checked_add(i64::from(nanos / 1_000)))
    } else {
        None
    }
}

/// `year`/`month`/`day`/`hour`/`minute`/`second` over `DateTime`, `Utf8`, or `DictUtf8` -> `Int64`.
pub(super) fn date_component_column(
    kernel: BuiltinKernel,
    column: &TypedColumn,
    len: usize,
    active: &Bitmap,
    frontier: &mut Frontier,
) -> Option<TypedColumn> {
    use crate::functions::datetime::parse_rfc3339_bytes;
    use chrono::Datelike;

    let (null, missing) = match column {
        TypedColumn::DateTime { null, missing, .. }
        | TypedColumn::Utf8 { null, missing, .. }
        | TypedColumn::DictUtf8 { null, missing, .. } => (null, missing),
        _ => return None,
    };
    let rows = evaluated_rows(column, active, frontier);
    let mut out = vec![0i64; len];
    match column {
        TypedColumn::DateTime { data, .. } => {
            for row in set_rows(&rows) {
                let micros = data[row];
                let secs = micros.div_euclid(1_000_000);
                out[row] = match kernel {
                    BuiltinKernel::Second => secs.rem_euclid(60),
                    BuiltinKernel::Minute => secs.rem_euclid(3600) / 60,
                    BuiltinKernel::Hour => secs.rem_euclid(86400) / 3600,
                    BuiltinKernel::Year => i64::from(micros_to_utc_datetime(micros).year()),
                    BuiltinKernel::Month => i64::from(micros_to_utc_datetime(micros).month()),
                    BuiltinKernel::Day => i64::from(micros_to_utc_datetime(micros).day()),
                    _ => unreachable!(),
                };
            }
        }
        TypedColumn::Utf8 { data, offsets, .. } => {
            for row in set_rows(&rows) {
                let bytes = &data[offsets[row] as usize..offsets[row + 1] as usize];
                match parse_rfc3339_bytes(bytes) {
                    Ok(p) => {
                        out[row] = match kernel {
                            BuiltinKernel::Year => i64::from(p.year),
                            BuiltinKernel::Month => i64::from(p.month),
                            BuiltinKernel::Day => i64::from(p.day),
                            BuiltinKernel::Hour => i64::from(p.hour),
                            BuiltinKernel::Minute => i64::from(p.minute),
                            BuiltinKernel::Second => i64::from(p.second),
                            _ => unreachable!(),
                        };
                    }
                    Err(error) => {
                        frontier.fail(row, error);
                        break;
                    }
                }
            }
        }
        TypedColumn::DictUtf8 {
            dict_data,
            dict_offsets,
            codes,
            ..
        } => {
            let dict_len = dict_offsets.len().saturating_sub(1);
            let mut cache: Vec<Option<i64>> = vec![None; dict_len];
            for row in set_rows(&rows) {
                let c = codes[row] as usize;
                let value = if let Some(v) = cache[c] {
                    v
                } else {
                    let bytes = &dict_data[dict_offsets[c] as usize..dict_offsets[c + 1] as usize];
                    match parse_rfc3339_bytes(bytes) {
                        Ok(p) => {
                            let v = match kernel {
                                BuiltinKernel::Year => i64::from(p.year),
                                BuiltinKernel::Month => i64::from(p.month),
                                BuiltinKernel::Day => i64::from(p.day),
                                BuiltinKernel::Hour => i64::from(p.hour),
                                BuiltinKernel::Minute => i64::from(p.minute),
                                BuiltinKernel::Second => i64::from(p.second),
                                _ => unreachable!(),
                            };
                            cache[c] = Some(v);
                            v
                        }
                        Err(error) => {
                            frontier.fail(row, error);
                            break;
                        }
                    }
                };
                out[row] = value;
            }
        }
        _ => unreachable!(),
    }
    Some(TypedColumn::Int64 {
        data: PaddedVec::from_vec(out),
        null: null.clone(),
        missing: missing.clone(),
    })
}

fn check_string_ts_before_unit_err(column: &TypedColumn, row: usize, unit_err: ExpressionError) -> ExpressionError {
    use crate::functions::datetime::parse_rfc3339_bytes;
    match column {
        TypedColumn::Utf8 { data, offsets, .. } => {
            let bytes = &data[offsets[row] as usize..offsets[row + 1] as usize];
            match parse_rfc3339_bytes(bytes) {
                Ok(_) => unit_err,
                Err(ts_err) => ts_err,
            }
        }
        TypedColumn::DictUtf8 {
            dict_data,
            dict_offsets,
            codes,
            ..
        } => {
            let c = codes[row] as usize;
            let bytes = &dict_data[dict_offsets[c] as usize..dict_offsets[c + 1] as usize];
            match parse_rfc3339_bytes(bytes) {
                Ok(_) => unit_err,
                Err(ts_err) => ts_err,
            }
        }
        _ => unit_err,
    }
}

/// Shared timestamp column builder: stores UTC whole-microsecond outputs as `TypedColumn::DateTime`
/// and promotes lazily to `TypedColumn::Mixed` if any non-UTC offset or sub-microsecond value appears.
fn build_datetime_output(
    len: usize,
    null: &Bitmap,
    missing: &Bitmap,
    rows: &Bitmap,
    frontier: &mut Frontier,
    mut eval_row: impl FnMut(usize) -> Result<chrono::DateTime<chrono::FixedOffset>, ExpressionError>,
) -> TypedColumn {
    let mut out_micros = vec![0i64; len];
    let mut out_mixed: Option<Vec<Value>> = None;
    for row in set_rows(rows) {
        match eval_row(row) {
            Ok(dt) => {
                if let Some(mixed) = out_mixed.as_mut() {
                    mixed[row] = Value::DateTime(dt);
                } else if let Some(m) = datetime_to_utc_micros(&dt) {
                    out_micros[row] = m;
                } else {
                    let mut mixed = vec![Value::Null; len];
                    for prev in set_rows(rows) {
                        if prev >= row {
                            break;
                        }
                        mixed[prev] = Value::DateTime(micros_to_utc_datetime(out_micros[prev]));
                    }
                    mixed[row] = Value::DateTime(dt);
                    out_mixed = Some(mixed);
                }
            }
            Err(error) => {
                frontier.fail(row, error);
                break;
            }
        }
    }
    match out_mixed {
        Some(data) => TypedColumn::Mixed {
            data,
            null: null.clone(),
            missing: missing.clone(),
        },
        None => TypedColumn::DateTime {
            data: PaddedVec::from_vec(out_micros),
            null: null.clone(),
            missing: missing.clone(),
        },
    }
}

/// `date_trunc(unit, ts_col)` over `DateTime`, `Utf8`, or `DictUtf8`.
pub(super) fn date_trunc_column(
    unit_str: &str,
    column: &TypedColumn,
    len: usize,
    active: &Bitmap,
    frontier: &mut Frontier,
) -> Option<TypedColumn> {
    use crate::common::types::{DatePartUnit, parse_date_part_unit};
    use crate::functions::datetime::{apply_date_trunc, parse_rfc3339_bytes};

    let (null, missing) = match column {
        TypedColumn::DateTime { null, missing, .. }
        | TypedColumn::Utf8 { null, missing, .. }
        | TypedColumn::DictUtf8 { null, missing, .. } => (null, missing),
        _ => return None,
    };
    let rows = evaluated_rows(column, active, frontier);
    let unit = match parse_date_part_unit(unit_str) {
        Ok(u)
            if matches!(
                u,
                DatePartUnit::Second
                    | DatePartUnit::Minute
                    | DatePartUnit::Hour
                    | DatePartUnit::Day
                    | DatePartUnit::Week
                    | DatePartUnit::Month
                    | DatePartUnit::Quarter
                    | DatePartUnit::Year
            ) =>
        {
            u
        }
        _ => {
            if let Some(row) = first_set_below(&rows, frontier.limit()) {
                frontier.fail(
                    row,
                    check_string_ts_before_unit_err(column, row, ExpressionError::InvalidArguments),
                );
            }
            return Some(TypedColumn::DateTime {
                data: PaddedVec::from_vec(vec![0i64; len]),
                null: null.clone(),
                missing: missing.clone(),
            });
        }
    };

    // Hot UTC microsecond path for sub-week units.
    if let TypedColumn::DateTime { data, .. } = column {
        let step_us: Option<i64> = match unit {
            DatePartUnit::Second => Some(1_000_000),
            DatePartUnit::Minute => Some(60 * 1_000_000),
            DatePartUnit::Hour => Some(3600 * 1_000_000),
            DatePartUnit::Day => Some(86400 * 1_000_000),
            _ => None,
        };
        if let Some(step) = step_us {
            let mut out = vec![0i64; len];
            for row in set_rows(&rows) {
                let m = data[row];
                let q = m.div_euclid(step);
                if let Some(trunc) = q.checked_mul(step) {
                    out[row] = trunc;
                } else {
                    match apply_date_trunc(unit, micros_to_utc_datetime(m)) {
                        Ok(dt) => out[row] = dt.timestamp_micros(),
                        Err(err) => {
                            frontier.fail(row, err);
                            break;
                        }
                    }
                }
            }
            return Some(TypedColumn::DateTime {
                data: PaddedVec::from_vec(out),
                null: null.clone(),
                missing: missing.clone(),
            });
        }
        return Some(build_datetime_output(len, null, missing, &rows, frontier, |row| {
            apply_date_trunc(unit, micros_to_utc_datetime(data[row]))
        }));
    }

    Some(match column {
        TypedColumn::Utf8 { data, offsets, .. } => build_datetime_output(len, null, missing, &rows, frontier, |row| {
            let bytes = &data[offsets[row] as usize..offsets[row + 1] as usize];
            let dt = parse_rfc3339_bytes(bytes)?.to_datetime()?;
            apply_date_trunc(unit, dt)
        }),
        TypedColumn::DictUtf8 {
            dict_data,
            dict_offsets,
            codes,
            ..
        } => {
            let dict_len = dict_offsets.len().saturating_sub(1);
            let mut cache: Vec<Option<chrono::DateTime<chrono::FixedOffset>>> = vec![None; dict_len];
            build_datetime_output(len, null, missing, &rows, frontier, |row| {
                let c = codes[row] as usize;
                if let Some(dt) = cache[c] {
                    Ok(dt)
                } else {
                    let bytes = &dict_data[dict_offsets[c] as usize..dict_offsets[c + 1] as usize];
                    let dt = parse_rfc3339_bytes(bytes)?.to_datetime()?;
                    let out = apply_date_trunc(unit, dt)?;
                    cache[c] = Some(out);
                    Ok(out)
                }
            })
        }
        _ => unreachable!(),
    })
}

/// `date_add(unit, amount, ts_col)` over constant `unit`, constant `amount`, and `DateTime`/`Utf8`/`DictUtf8`.
pub(super) fn date_add_column(
    unit_str: &str,
    amount: i64,
    column: &TypedColumn,
    len: usize,
    active: &Bitmap,
    frontier: &mut Frontier,
) -> Option<TypedColumn> {
    use crate::common::types::{DatePartUnit, parse_date_part_unit};
    use crate::functions::datetime::{apply_date_add, parse_rfc3339_bytes};

    let (null, missing) = match column {
        TypedColumn::DateTime { null, missing, .. }
        | TypedColumn::Utf8 { null, missing, .. }
        | TypedColumn::DictUtf8 { null, missing, .. } => (null, missing),
        _ => return None,
    };
    let rows = evaluated_rows(column, active, frontier);
    let unit = match parse_date_part_unit(unit_str) {
        Ok(u)
            if matches!(
                u,
                DatePartUnit::Second
                    | DatePartUnit::Minute
                    | DatePartUnit::Hour
                    | DatePartUnit::Day
                    | DatePartUnit::Week
                    | DatePartUnit::Month
                    | DatePartUnit::Quarter
                    | DatePartUnit::Year
            ) =>
        {
            u
        }
        _ => {
            if let Some(row) = first_set_below(&rows, frontier.limit()) {
                frontier.fail(
                    row,
                    check_string_ts_before_unit_err(column, row, ExpressionError::InvalidArguments),
                );
            }
            return Some(TypedColumn::DateTime {
                data: PaddedVec::from_vec(vec![0i64; len]),
                null: null.clone(),
                missing: missing.clone(),
            });
        }
    };

    Some(match column {
        TypedColumn::DateTime { data, .. } => build_datetime_output(len, null, missing, &rows, frontier, |row| {
            apply_date_add(unit, amount, micros_to_utc_datetime(data[row]))
        }),
        TypedColumn::Utf8 { data, offsets, .. } => build_datetime_output(len, null, missing, &rows, frontier, |row| {
            let bytes = &data[offsets[row] as usize..offsets[row + 1] as usize];
            let dt = parse_rfc3339_bytes(bytes)?.to_datetime()?;
            apply_date_add(unit, amount, dt)
        }),
        TypedColumn::DictUtf8 {
            dict_data,
            dict_offsets,
            codes,
            ..
        } => {
            let dict_len = dict_offsets.len().saturating_sub(1);
            let mut cache: Vec<Option<chrono::DateTime<chrono::FixedOffset>>> = vec![None; dict_len];
            build_datetime_output(len, null, missing, &rows, frontier, |row| {
                let c = codes[row] as usize;
                if let Some(dt) = cache[c] {
                    Ok(dt)
                } else {
                    let bytes = &dict_data[dict_offsets[c] as usize..dict_offsets[c + 1] as usize];
                    let dt = parse_rfc3339_bytes(bytes)?.to_datetime()?;
                    let out = apply_date_add(unit, amount, dt)?;
                    cache[c] = Some(out);
                    Ok(out)
                }
            })
        }
        _ => unreachable!(),
    })
}

/// `date_diff(unit, start, end)` over `DateTime`/`Utf8`/`DictUtf8` columns or scalars -> `Int64`.
pub(super) fn date_diff_column(
    unit_str: &str,
    start_op: &Operand<'_>,
    end_op: &Operand<'_>,
    len: usize,
    active: &Bitmap,
    frontier: &mut Frontier,
) -> Option<TypedColumn> {
    use crate::common::types::{DatePartUnit, parse_date_part_unit};
    use crate::functions::datetime::{apply_date_diff, parse_rfc3339_bytes, parse_timestamp_str};

    let supports_ts = |op: &Operand<'_>| match op {
        Operand::Scalar(Value::DateTime(_) | Value::String(_)) => true,
        Operand::Column(c) => matches!(
            c.as_ref(),
            TypedColumn::DateTime { .. } | TypedColumn::Utf8 { .. } | TypedColumn::DictUtf8 { .. }
        ),
        _ => false,
    };
    if !supports_ts(start_op) || !supports_ts(end_op) {
        return None;
    }

    fn combine_valid<'a>(op: &'a Operand<'_>) -> Option<(&'a Bitmap, &'a Bitmap)> {
        match op {
            Operand::Scalar(_) => None,
            Operand::Column(c) => Some(validity(c)),
        }
    }
    let (null, missing) = match (combine_valid(start_op), combine_valid(end_op)) {
        (Some((ln, lm)), Some((rn, rm))) => (ln.and(rn), lm.and(rm)),
        (Some((n, m)), None) | (None, Some((n, m))) => (n.clone(), m.clone()),
        (None, None) => return None,
    };
    let mut rows = null.and(&missing);
    rows.and_inplace(active);
    let rows = rows_before(&rows, frontier.limit());

    let parsed_unit = parse_date_part_unit(unit_str).ok().filter(|u| {
        matches!(
            u,
            DatePartUnit::Second | DatePartUnit::Minute | DatePartUnit::Hour | DatePartUnit::Day | DatePartUnit::Week
        )
    });

    // Fast path: both sides are `TypedColumn::DateTime` or UTC `Value::DateTime` scalars and unit is valid.
    if let Some(unit) = parsed_unit {
        let div_us = match unit {
            DatePartUnit::Second => 1_000_000i128,
            DatePartUnit::Minute => 60 * 1_000_000i128,
            DatePartUnit::Hour => 3600 * 1_000_000i128,
            DatePartUnit::Day => 86400 * 1_000_000i128,
            DatePartUnit::Week => 7 * 86400 * 1_000_000i128,
            _ => unreachable!(),
        };
        if let (Operand::Column(sc), Operand::Column(ec)) = (start_op, end_op) {
            if let (TypedColumn::DateTime { data: sd, .. }, TypedColumn::DateTime { data: ed, .. }) =
                (sc.as_ref(), ec.as_ref())
            {
                let mut out = vec![0i64; len];
                for row in set_rows(&rows) {
                    let delta = i128::from(ed[row]) - i128::from(sd[row]);
                    out[row] = (delta / div_us) as i64;
                }
                return Some(TypedColumn::Int64 {
                    data: PaddedVec::from_vec(out),
                    null,
                    missing,
                });
            }
        }
    }

    let extract_row =
        |op: &Operand<'_>, row: usize| -> Result<chrono::DateTime<chrono::FixedOffset>, ExpressionError> {
            match op {
                Operand::Scalar(Value::DateTime(dt)) => Ok(*dt),
                Operand::Scalar(Value::String(s)) => parse_timestamp_str(s),
                Operand::Column(col) => match col.as_ref() {
                    TypedColumn::DateTime { data, .. } => Ok(micros_to_utc_datetime(data[row])),
                    TypedColumn::Utf8 { data, offsets, .. } => {
                        let bytes = &data[offsets[row] as usize..offsets[row + 1] as usize];
                        parse_rfc3339_bytes(bytes)?.to_datetime()
                    }
                    TypedColumn::DictUtf8 {
                        dict_data,
                        dict_offsets,
                        codes,
                        ..
                    } => {
                        let c = codes[row] as usize;
                        let bytes = &dict_data[dict_offsets[c] as usize..dict_offsets[c + 1] as usize];
                        parse_rfc3339_bytes(bytes)?.to_datetime()
                    }
                    _ => unreachable!(),
                },
                _ => unreachable!(),
            }
        };

    let mut out = vec![0i64; len];
    for row in set_rows(&rows) {
        let start = match extract_row(start_op, row) {
            Ok(dt) => dt,
            Err(err) => {
                frontier.fail(row, err);
                break;
            }
        };
        let end = match extract_row(end_op, row) {
            Ok(dt) => dt,
            Err(err) => {
                frontier.fail(row, err);
                break;
            }
        };
        let Some(unit) = parsed_unit else {
            frontier.fail(row, ExpressionError::InvalidArguments);
            break;
        };
        match apply_date_diff(unit, start, end) {
            Ok(v) => out[row] = v,
            Err(err) => {
                frontier.fail(row, err);
                break;
            }
        }
    }
    Some(TypedColumn::Int64 {
        data: PaddedVec::from_vec(out),
        null,
        missing,
    })
}
