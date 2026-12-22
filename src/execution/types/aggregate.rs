//! Aggregate calls of a plan (`NamedAggregate`, `Aggregate`) and the row pipeline's
//! aggregate state.

#[cfg(test)]
use super::accumulator::{DEFAULT_COMPRESSION, FLUSH_THRESHOLD, TDigest};
use super::*;
use crate::common::position::Position;
#[cfg(test)]
use crate::common::types::Tuple;
use crate::common::types::Value;
#[cfg(test)]
use hashbrown::HashMap;
use ordered_float::OrderedFloat;
use std::result;

pub(crate) type AggregateResult<T> = result::Result<T, AggregateError>;

#[derive(thiserror::Error, PartialEq, Eq, Debug)]
pub enum AggregateError {
    #[error("Key Not Found")]
    KeyNotFound,
    #[error("Invalid Type")]
    InvalidType,
    #[error("aggregate cardinality exceeds the supported Int64 range (0..=9223372036854775807)")]
    CardinalityOverflow,
    #[error("Numeric result exceeds the 64-bit integer range")]
    NumericOverflow,
    #[error("percentile must be between 0 and 1")]
    InvalidPercentile,
    /// An error with the place in the query of the aggregate that raised it.
    #[error("{1}")]
    At(Position, Box<AggregateError>),
}

pub(crate) fn validate_percentile(percentile: f64) -> AggregateResult<()> {
    if !(0.0..=1.0).contains(&percentile) {
        return Err(AggregateError::InvalidPercentile);
    }
    Ok(())
}

pub(crate) fn discrete_percentile_index(len: usize, percentile: f64) -> usize {
    // Nearest rank is one-based; p=0 selects the first input, p=1 selects the last.
    if percentile <= 0.0 || len <= 1 {
        return 0;
    }
    if percentile >= 1.0 {
        return len - 1;
    }
    // Evaluate `ceil(len * percentile)` on `percentile`'s shortest decimal spelling so binary64
    // artifacts such as `25.0 * 0.28 = 7.000000000000001` never bump the rank by one.
    let text = percentile.to_string();
    let (mantissa, exp) = match text.split_once(['e', 'E']) {
        Some((m, e)) => (m, e.parse::<i32>().unwrap_or(0)),
        None => (text.as_str(), 0),
    };
    let (int_part, frac_part) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let mut digits = String::with_capacity(int_part.len() + frac_part.len());
    digits.push_str(int_part);
    digits.push_str(frac_part);
    let mut scale = frac_part.len() as i32 - exp;
    while digits.ends_with('0') && scale > 0 {
        digits.pop();
        scale -= 1;
    }
    let num = digits.parse::<u128>().unwrap_or(0);
    if num == 0 {
        return 0;
    }
    if scale <= 0 {
        return len - 1;
    }
    let scale = scale as u32;
    if scale > 38 {
        // `len <= u64::MAX < 10^20` and shortest f64 `num < 10^17`, so `0 < len * num / 10^scale < 1`.
        return 0;
    }
    let denom = 10_u128.pow(scale);
    let prod = (len as u128).saturating_mul(num);
    let rank = prod.saturating_add(denom - 1) / denom;
    (rank as usize).saturating_sub(1).min(len - 1)
}

pub(crate) fn cardinality_value(count: impl TryInto<i64>) -> AggregateResult<Value> {
    let count = count.try_into().map_err(|_| AggregateError::CardinalityOverflow)?;
    if count < 0 {
        return Err(AggregateError::CardinalityOverflow);
    }
    Ok(Value::Int(count))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NamedAggregate {
    pub(crate) aggregate: Aggregate,
    pub(crate) name_opt: Option<String>,
    pub(crate) position: Position,
}

impl NamedAggregate {
    pub(crate) fn new(aggregate: Aggregate, name_opt: Option<String>) -> Self {
        NamedAggregate {
            aggregate,
            name_opt,
            position: Position::UNKNOWN,
        }
    }

    /// This aggregate as the query writes it at `position`.
    pub(crate) fn at(self, position: Position) -> Self {
        NamedAggregate { position, ..self }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
// Public only so feature-gated external benchmarks can construct aggregates.
#[allow(private_interfaces)]
pub enum Aggregate {
    Avg(AvgAggregate, Named),
    Count(CountAggregate, Named),
    First(FirstAggregate, Named),
    Last(LastAggregate, Named),
    Max(MaxAggregate, Named),
    Min(MinAggregate, Named),
    Sum(SumAggregate, Named),
    CountDistinct(CountDistinctAggregate, Named),
    SumDistinct(SumDistinctAggregate, Named),
    AvgDistinct(AvgDistinctAggregate, Named),
    ApproxCountDistinct(ApproxCountDistinctAggregate, Named),
    PercentileDisc(PercentileDiscAggregate, String),
    ApproxPercentile(ApproxPercentileAggregate, String),
    GroupAs(GroupAsAggregate, Named),
}

impl Aggregate {
    #[cfg(test)]
    pub(crate) fn add_record(&mut self, key: &Option<Tuple>, value: &Value) -> AggregateResult<()> {
        match self {
            Aggregate::GroupAs(agg, _) => agg.add_record(key, value),
            Aggregate::Avg(agg, _) => agg.add_record(key, value),
            Aggregate::Count(agg, _) => agg.add_record(key, value),
            Aggregate::First(agg, _) => agg.add_record(key, value),
            Aggregate::Last(agg, _) => agg.add_record(key, value),
            Aggregate::Sum(agg, _) => agg.add_record(key, value),
            Aggregate::Max(agg, _) => agg.add_record(key, value),
            Aggregate::Min(agg, _) => agg.add_record(key, value),
            Aggregate::ApproxCountDistinct(agg, _) => agg.add_record(key, value),
            Aggregate::CountDistinct(..) | Aggregate::SumDistinct(..) | Aggregate::AvgDistinct(..) => Ok(()),
            Aggregate::PercentileDisc(agg, _) => agg.add_record(key, value),
            Aggregate::ApproxPercentile(agg, _) => agg.add_record(key, value),
        }
    }

    #[cfg(test)]
    pub(crate) fn get_aggregated(&mut self, key: &Option<Tuple>) -> AggregateResult<Value> {
        match self {
            Aggregate::GroupAs(agg, _) => agg.get_aggregated(key),
            Aggregate::Avg(agg, _) => agg.get_aggregated(key),
            Aggregate::Count(agg, _) => agg.get_aggregated(key),
            Aggregate::First(agg, _) => agg.get_aggregated(key),
            Aggregate::Last(agg, _) => agg.get_aggregated(key),
            Aggregate::Sum(agg, _) => agg.get_aggregated(key),
            Aggregate::Max(agg, _) => agg.get_aggregated(key),
            Aggregate::Min(agg, _) => agg.get_aggregated(key),
            Aggregate::ApproxCountDistinct(agg, _) => agg.get_aggregated(key),
            Aggregate::CountDistinct(..) | Aggregate::SumDistinct(..) | Aggregate::AvgDistinct(..) => {
                Err(AggregateError::KeyNotFound)
            }
            Aggregate::PercentileDisc(agg, _) => agg.get_aggregated(key),
            Aggregate::ApproxPercentile(agg, _) => agg.get_aggregated(key),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PercentileDiscAggregate {
    #[cfg(test)]
    pub(crate) partitions: HashMap<Option<Tuple>, Vec<Value>>,
    pub(crate) percentile: OrderedFloat<f64>,
    pub(crate) ordering: Ordering,
}

impl PercentileDiscAggregate {
    pub(crate) fn new(percentile: OrderedFloat<f64>, ordering: Ordering) -> Self {
        PercentileDiscAggregate {
            #[cfg(test)]
            partitions: HashMap::new(),
            percentile,
            ordering,
        }
    }

    #[cfg(test)]
    pub(crate) fn add_record(&mut self, key: &Option<Tuple>, value: &Value) -> AggregateResult<()> {
        let v = self.partitions.entry(key.clone()).or_default();
        v.push(value.clone());

        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn get_aggregated(&self, key: &Option<Tuple>) -> AggregateResult<Value> {
        let mut v = self.partitions.get(key).unwrap().clone();
        v.sort_by(|a, b| match (a, b) {
            (Value::Int(i1), Value::Int(i2)) => {
                if self.ordering.is_descending() {
                    i2.cmp(i1)
                } else {
                    i1.cmp(i2)
                }
            }
            (Value::Boolean(b1), Value::Boolean(b2)) => {
                if self.ordering.is_descending() {
                    b2.cmp(b1)
                } else {
                    b1.cmp(b2)
                }
            }
            (Value::Float(f1), Value::Float(f2)) => {
                if self.ordering.is_descending() {
                    f2.cmp(f1)
                } else {
                    f1.cmp(f2)
                }
            }
            (Value::DateTime(dt1), Value::DateTime(dt2)) => {
                if self.ordering.is_descending() {
                    dt2.cmp(dt1)
                } else {
                    dt1.cmp(dt2)
                }
            }
            (Value::String(s1), Value::String(s2)) => {
                if self.ordering.is_descending() {
                    s2.cmp(s1)
                } else {
                    s1.cmp(s2)
                }
            }
            (Value::Null, Value::Null) => std::cmp::Ordering::Equal,
            (Value::Host(h1), Value::Host(h2)) => {
                let s1 = h1.to_string();
                let s2 = h2.to_string();
                if self.ordering.is_descending() {
                    s2.cmp(&s1)
                } else {
                    s1.cmp(&s2)
                }
            }
            (Value::HttpRequest(h1), Value::HttpRequest(h2)) => {
                let s1 = h1.to_string();
                let s2 = h2.to_string();
                if self.ordering.is_descending() {
                    s2.cmp(&s1)
                } else {
                    s1.cmp(&s2)
                }
            }
            _ => {
                unreachable!();
            }
        });

        let f64_percentile: f64 = self.percentile.into();
        let idx: usize = ((v.len() as f64) * f64_percentile) as usize;
        let ans = v[idx].clone();
        Ok(ans)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ApproxPercentileAggregate {
    #[cfg(test)]
    pub(crate) partitions: HashMap<Option<Tuple>, TDigest>,
    #[cfg(test)]
    pub(crate) buffer: HashMap<Option<Tuple>, Vec<Value>>,
    pub(crate) percentile: OrderedFloat<f64>,
    pub(crate) ordering: Ordering,
}

impl ApproxPercentileAggregate {
    pub(crate) fn new(percentile: OrderedFloat<f64>, ordering: Ordering) -> Self {
        ApproxPercentileAggregate {
            #[cfg(test)]
            partitions: HashMap::new(),
            #[cfg(test)]
            buffer: HashMap::new(),
            percentile,
            ordering,
        }
    }

    #[cfg(test)]
    pub(crate) fn add_record(&mut self, key: &Option<Tuple>, value: &Value) -> AggregateResult<()> {
        let buf = self.buffer.entry(key.clone()).or_default();
        buf.push(value.clone());

        if buf.len() < FLUSH_THRESHOLD {
            Ok(())
        } else {
            let v = self
                .partitions
                .entry(key.clone())
                .or_insert_with(|| TDigest::new(DEFAULT_COMPRESSION));

            let mut fvec = Vec::with_capacity(buf.len());
            for val in buf.iter() {
                match val {
                    Value::Float(f) => fvec.push(f.into_inner()),
                    Value::Int(i) => fvec.push(*i as f64),
                    _ => return Err(AggregateError::InvalidType),
                }
            }

            v.merge_unsorted(&mut fvec);
            buf.clear();

            Ok(())
        }
    }

    #[cfg(test)]
    pub(crate) fn get_aggregated(&mut self, key: &Option<Tuple>) -> AggregateResult<Value> {
        let buf = self.buffer.entry(key.clone()).or_default();
        let mut t = self
            .partitions
            .entry(key.clone())
            .or_insert_with(|| TDigest::new(DEFAULT_COMPRESSION))
            .clone();
        if !buf.is_empty() {
            let mut fvec = Vec::with_capacity(buf.len());
            for val in buf.iter() {
                match val {
                    Value::Float(f) => fvec.push(f.into_inner()),
                    Value::Int(i) => fvec.push(*i as f64),
                    _ => return Err(AggregateError::InvalidType),
                }
            }
            t.merge_unsorted(&mut fvec);
        }

        let f64_percentile: f64 = self.percentile.into();
        let f64_ans = t.estimate_quantile(f64_percentile);
        let ans = Value::Float(OrderedFloat::from(f64_ans));
        Ok(ans)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AvgAggregate {
    #[cfg(test)]
    pub(crate) sums: HashMap<Option<Tuple>, OrderedFloat<f64>>,
    #[cfg(test)]
    pub(crate) counts: HashMap<Option<Tuple>, i64>,
}

impl AvgAggregate {
    pub(crate) fn new() -> Self {
        AvgAggregate {
            #[cfg(test)]
            sums: HashMap::new(),
            #[cfg(test)]
            counts: HashMap::new(),
        }
    }

    #[cfg(test)]
    pub(crate) fn add_record(&mut self, key: &Option<Tuple>, value: &Value) -> AggregateResult<()> {
        let new_value: f64 = match *value {
            Value::Int(i) => i as f64,
            Value::Float(f) => f.into_inner(),
            _ => {
                return Err(AggregateError::InvalidType);
            }
        };

        *self.sums.entry(key.clone()).or_insert(OrderedFloat(0.0)) += new_value;
        *self.counts.entry(key.clone()).or_insert(0) += 1;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn get_aggregated(&self, key: &Option<Tuple>) -> AggregateResult<Value> {
        if let (Some(&sum), Some(&count)) = (self.sums.get(key), self.counts.get(key)) {
            Ok(Value::Float(OrderedFloat::from(sum.into_inner() / count as f64)))
        } else {
            Err(AggregateError::KeyNotFound)
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SumAggregate {
    #[cfg(test)]
    pub(crate) sums: HashMap<Option<Tuple>, SumState>,
}

impl SumAggregate {
    pub(crate) fn new() -> Self {
        SumAggregate {
            #[cfg(test)]
            sums: HashMap::new(),
        }
    }

    #[cfg(test)]
    pub(crate) fn add_record(&mut self, key: &Option<Tuple>, value: &Value) -> AggregateResult<()> {
        let entry = self.sums.entry(key.clone()).or_insert(SumState::Empty);
        match *value {
            Value::Int(i) => entry.add_int(i)?,
            Value::Float(f) => entry.add_f64(f.into_inner()),
            _ => return Err(AggregateError::InvalidType),
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn get_aggregated(&self, key: &Option<Tuple>) -> AggregateResult<Value> {
        if let Some(state) = self.sums.get(key) {
            state.finalize()
        } else {
            Err(AggregateError::KeyNotFound)
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CountAggregate {
    #[cfg(test)]
    pub(crate) counts: HashMap<Option<Tuple>, i64>,
}

impl CountAggregate {
    pub(crate) fn new() -> Self {
        CountAggregate {
            #[cfg(test)]
            counts: HashMap::new(),
        }
    }

    #[cfg(test)]
    pub(crate) fn add_record(&mut self, key: &Option<Tuple>, value: &Value) -> AggregateResult<()> {
        if let &Value::Null = value {
            //Null value doesn't contribute to the total count
            return Ok(());
        };

        if let Some(count) = self.counts.get_mut(key) {
            *count += 1;
        } else {
            self.counts.insert(key.clone(), 1);
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn get_aggregated(&self, key: &Option<Tuple>) -> AggregateResult<Value> {
        if let Some(&counts) = self.counts.get(key) {
            cardinality_value(counts)
        } else {
            Err(AggregateError::KeyNotFound)
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct GroupAsAggregate {
    #[cfg(test)]
    pub(crate) tuples: HashMap<Option<Tuple>, Vec<Value>>,
}

impl GroupAsAggregate {
    pub(crate) fn new() -> Self {
        GroupAsAggregate {
            #[cfg(test)]
            tuples: HashMap::new(),
        }
    }

    #[cfg(test)]
    pub(crate) fn add_record(&mut self, key: &Option<Tuple>, value: &Value) -> AggregateResult<()> {
        if let Some(tuples) = self.tuples.get_mut(key) {
            tuples.push(value.clone());
        } else {
            self.tuples.insert(key.clone(), vec![value.clone()]);
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn get_aggregated(&self, key: &Option<Tuple>) -> AggregateResult<Value> {
        if let Some(tuples) = self.tuples.get(key) {
            Ok(Value::Array(tuples.clone()))
        } else {
            Err(AggregateError::KeyNotFound)
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MaxAggregate {
    #[cfg(test)]
    pub(crate) maxs: HashMap<Option<Tuple>, Value>,
}

impl MaxAggregate {
    pub(crate) fn new() -> Self {
        MaxAggregate {
            #[cfg(test)]
            maxs: HashMap::new(),
        }
    }

    #[cfg(test)]
    pub(crate) fn add_record(&mut self, key: &Option<Tuple>, value: &Value) -> AggregateResult<()> {
        match self.maxs.entry(key.clone()) {
            hashbrown::hash_map::Entry::Occupied(mut e) => {
                let less_than = match (e.get(), value) {
                    (&Value::Int(i1), &Value::Int(i2)) => i1 < i2,
                    (&Value::Float(f1), &Value::Float(f2)) => f1 < f2,
                    _ => {
                        return Err(AggregateError::InvalidType);
                    }
                };
                if less_than {
                    e.insert(value.clone());
                }
                Ok(())
            }
            hashbrown::hash_map::Entry::Vacant(e) => {
                e.insert(value.clone());
                Ok(())
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn get_aggregated(&self, key: &Option<Tuple>) -> AggregateResult<Value> {
        if let Some(first) = self.maxs.get(key) {
            Ok(first.clone())
        } else {
            Err(AggregateError::KeyNotFound)
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MinAggregate {
    #[cfg(test)]
    pub(crate) mins: HashMap<Option<Tuple>, Value>,
}

impl MinAggregate {
    pub(crate) fn new() -> Self {
        MinAggregate {
            #[cfg(test)]
            mins: HashMap::new(),
        }
    }

    #[cfg(test)]
    pub(crate) fn add_record(&mut self, key: &Option<Tuple>, value: &Value) -> AggregateResult<()> {
        match self.mins.entry(key.clone()) {
            hashbrown::hash_map::Entry::Occupied(mut e) => {
                let greater_than = match (e.get(), value) {
                    (&Value::Int(i1), &Value::Int(i2)) => i1 > i2,
                    (&Value::Float(f1), &Value::Float(f2)) => f1 > f2,
                    _ => {
                        return Err(AggregateError::InvalidType);
                    }
                };
                if greater_than {
                    e.insert(value.clone());
                }
                Ok(())
            }
            hashbrown::hash_map::Entry::Vacant(e) => {
                e.insert(value.clone());
                Ok(())
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn get_aggregated(&self, key: &Option<Tuple>) -> AggregateResult<Value> {
        if let Some(first) = self.mins.get(key) {
            Ok(first.clone())
        } else {
            Err(AggregateError::KeyNotFound)
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FirstAggregate {
    #[cfg(test)]
    pub(crate) firsts: HashMap<Option<Tuple>, Value>,
}

impl FirstAggregate {
    pub(crate) fn new() -> Self {
        FirstAggregate {
            #[cfg(test)]
            firsts: HashMap::new(),
        }
    }

    #[cfg(test)]
    pub(crate) fn add_record(&mut self, key: &Option<Tuple>, value: &Value) -> AggregateResult<()> {
        if !self.firsts.contains_key(key) {
            self.firsts.insert(key.clone(), value.clone());
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn get_aggregated(&self, key: &Option<Tuple>) -> AggregateResult<Value> {
        if let Some(first) = self.firsts.get(key) {
            Ok(first.clone())
        } else {
            Err(AggregateError::KeyNotFound)
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LastAggregate {
    #[cfg(test)]
    pub(crate) lasts: HashMap<Option<Tuple>, Value>,
}

impl LastAggregate {
    pub(crate) fn new() -> Self {
        LastAggregate {
            #[cfg(test)]
            lasts: HashMap::new(),
        }
    }

    #[cfg(test)]
    pub(crate) fn add_record(&mut self, key: &Option<Tuple>, value: &Value) -> AggregateResult<()> {
        self.lasts.insert(key.clone(), value.clone());
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn get_aggregated(&self, key: &Option<Tuple>) -> AggregateResult<Value> {
        if let Some(last) = self.lasts.get(key) {
            Ok(last.clone())
        } else {
            Err(AggregateError::KeyNotFound)
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ApproxCountDistinctAggregate {
    #[cfg(test)]
    pub(crate) counts: HashMap<Option<Tuple>, HllState>,
}

impl ApproxCountDistinctAggregate {
    pub(crate) fn new() -> Self {
        ApproxCountDistinctAggregate {
            #[cfg(test)]
            counts: HashMap::new(),
        }
    }

    #[cfg(test)]
    pub(crate) fn add_record(&mut self, key: &Option<Tuple>, value: &Value) -> AggregateResult<()> {
        if let &Value::Null = value {
            //Null value doesn't contribute to the total count
            return Ok(());
        };

        if let Some(hll) = self.counts.get_mut(key) {
            hll.add(value);
        } else {
            let mut hll = HllState::new();
            hll.add(value);
            self.counts.insert(key.clone(), hll);
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn get_aggregated(&self, key: &Option<Tuple>) -> AggregateResult<Value> {
        if let Some(hll) = self.counts.get(key) {
            cardinality_value(hll.count())
        } else {
            Err(AggregateError::KeyNotFound)
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CountDistinctAggregate;

impl CountDistinctAggregate {
    pub(crate) fn new() -> Self {
        Self
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SumDistinctAggregate;

impl SumDistinctAggregate {
    pub(crate) fn new() -> Self {
        Self
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AvgDistinctAggregate;

impl AvgDistinctAggregate {
    pub(crate) fn new() -> Self {
        Self
    }
}
