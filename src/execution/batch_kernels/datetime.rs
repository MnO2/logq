//! Typed datetime kernels (`date_part`, `time_bucket`) over `DateTime`, `Utf8`, and `DictUtf8`.

use super::{Frontier, evaluated_rows, first_set_below, set_rows};
use crate::common::types::Value;
use crate::execution::batch::TypedColumn;
use crate::execution::types::ExpressionError;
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
    use crate::functions::datetime::{ParsedRfc3339, parse_rfc3339_bytes};
    use chrono::Datelike;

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
    let extract_part = |p: ParsedRfc3339| -> f64 {
        match unit {
            DatePartUnit::Millisecond => (p.nanos / 1_000_000) as f64,
            DatePartUnit::Second => p.second as f64,
            DatePartUnit::Minute => p.minute as f64,
            DatePartUnit::Hour => p.hour as f64,
            DatePartUnit::Day => p.day as f64,
            DatePartUnit::Week => chrono::NaiveDate::from_ymd_opt(p.year, p.month, p.day)
                .expect("validated date")
                .iso_week()
                .week() as f64,
            DatePartUnit::Month => p.month as f64,
            DatePartUnit::Quarter => ((p.month - 1) / 3 + 1) as f64,
            DatePartUnit::Year => p.year as f64,
            DatePartUnit::Dow => chrono::NaiveDate::from_ymd_opt(p.year, p.month, p.day)
                .expect("validated date")
                .weekday()
                .num_days_from_sunday() as f64,
            DatePartUnit::IsoDow => {
                (chrono::NaiveDate::from_ymd_opt(p.year, p.month, p.day)
                    .expect("validated date")
                    .weekday()
                    .num_days_from_monday()
                    + 1) as f64
            }
            DatePartUnit::Doy => chrono::NaiveDate::from_ymd_opt(p.year, p.month, p.day)
                .expect("validated date")
                .ordinal() as f64,
            DatePartUnit::Epoch => {
                (p.utc_secs() - i64::from(p.offset_secs)) as f64 + f64::from(p.nanos) / 1_000_000_000.0
            }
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
                    DatePartUnit::Day => chrono::DateTime::from_timestamp(secs, 0)
                        .expect("valid timestamp")
                        .day() as f64,
                    DatePartUnit::Week => chrono::DateTime::from_timestamp(secs, 0)
                        .expect("valid timestamp")
                        .iso_week()
                        .week() as f64,
                    DatePartUnit::Month => chrono::DateTime::from_timestamp(secs, 0)
                        .expect("valid timestamp")
                        .month() as f64,
                    DatePartUnit::Quarter => {
                        ((chrono::DateTime::from_timestamp(secs, 0)
                            .expect("valid timestamp")
                            .month()
                            - 1)
                            / 3
                            + 1) as f64
                    }
                    DatePartUnit::Year => chrono::DateTime::from_timestamp(secs, 0)
                        .expect("valid timestamp")
                        .year() as f64,
                    DatePartUnit::Dow => chrono::DateTime::from_timestamp(secs, 0)
                        .expect("valid timestamp")
                        .weekday()
                        .num_days_from_sunday() as f64,
                    DatePartUnit::IsoDow => {
                        (chrono::DateTime::from_timestamp(secs, 0)
                            .expect("valid timestamp")
                            .weekday()
                            .num_days_from_monday()
                            + 1) as f64
                    }
                    DatePartUnit::Doy => chrono::DateTime::from_timestamp(secs, 0)
                        .expect("valid timestamp")
                        .ordinal() as f64,
                    DatePartUnit::Epoch => secs as f64 + f64::from(subsec_micros * 1_000) / 1_000_000_000.0,
                };
            }
        }
        TypedColumn::Utf8 { data, offsets, .. } => {
            for row in set_rows(&rows) {
                let bytes = &data[offsets[row] as usize..offsets[row + 1] as usize];
                match parse_rfc3339_bytes(bytes) {
                    Ok(p) => out[row] = extract_part(p),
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
                            let v = extract_part(p);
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
