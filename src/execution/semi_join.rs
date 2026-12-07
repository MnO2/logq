//! Verified hash-set materialization for `WHERE expr [NOT] IN (SELECT ...)` and
//! `[NOT] EXISTS (SELECT ...)` subqueries.
//!
//! Corresponds to `SemiJoinSet`, `buildSemiJoinSet`, `probeSemiJoin`, `probeAntiJoin`, and
//! `exists_eq_limit_one` in `lean/Logq/Join.lean`:
//! - `SemiJoinSet::probe_value` implements exact SQL three-valued logic for both `IN`
//!   (`semiJoin_eq_inSubquery`) and `NOT IN` (`antiJoin_eq_notInSubquery`), tracking both
//!   `is_empty` and `has_absent` (whether the subquery emitted any `NULL` or `MISSING`).
//! - Homogeneous integer and string subquery outputs stay in specialized `DenseInt64` bitset,
//!   `HashSet<i64>`, or `HashSet<Box<str>>` representations; mixed/complex values promote
//!   transparently to `HashSet<Value>` (which already unifies `Int64`/`Float64` via
//!   `f64_to_exact_i64` and `canonical_f64_bits`).
//! - Built once per query into an immutable `Arc<SemiJoinSet>` so `BatchFilterOperator`,
//!   `BatchExpressionOperator`, and parallel morsel workers probe it lock-free.

use crate::common::types::{Value, Variables, f64_to_exact_i64};
use crate::execution::batch::{BatchToRowAdapter, ColumnBatch, TypedColumn};
use crate::execution::memory::{MemoryReservation, MemoryTracker, estimate_value};
use crate::execution::stream::Record;
use crate::execution::types::{
    CreateStreamError, CreateStreamResult, ExecutionStream, ExpressionError, Named, Node, StreamError, StreamResult,
};
use crate::functions::FunctionRegistry;
use hashbrown::HashSet;
use ordered_float::OrderedFloat;
use std::mem::size_of;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};

/// Tracks whether JSONL rows scanned during subquery evaluation actually contain top-level
/// fields whose names collide with an enclosing query's `FROM` alias.
///
/// If at least one JSONL row was scanned and none of them contained a suspected alias as a
/// top-level field, the reference was a correlated outer-table reference rather than a nested
/// JSON object field and evaluation raises [`ExpressionError::CorrelatedSubquery`].
#[derive(Debug)]
pub(crate) struct OuterAliasObserver {
    aliases: Vec<(String, String)>,
    saw_any_row: AtomicBool,
    saw_alias: Vec<AtomicBool>,
}

impl OuterAliasObserver {
    pub(crate) fn new(suspected: &[(String, String)]) -> Self {
        let saw_alias = suspected.iter().map(|_| AtomicBool::new(false)).collect();
        Self {
            aliases: suspected.to_vec(),
            saw_any_row: AtomicBool::new(false),
            saw_alias,
        }
    }

    pub(crate) fn aliases(&self) -> &[(String, String)] {
        &self.aliases
    }

    pub(crate) fn observe_batch(&self, batch: &ColumnBatch) {
        if batch.len == 0 {
            return;
        }
        self.saw_any_row.store(true, AtomicOrdering::Relaxed);
        for (idx, (alias, _)) in self.aliases.iter().enumerate() {
            if self.saw_alias[idx].load(AtomicOrdering::Relaxed) {
                continue;
            }
            for (col_idx, name) in batch.names.iter().enumerate() {
                let matches = name == alias
                    || name
                        .strip_prefix(crate::execution::field_analysis::LEAF_COLUMN_PREFIX)
                        .and_then(|rest| rest.split('\u{0}').next())
                        == Some(alias.as_str());
                if matches && batch.columns[col_idx].any_non_missing() {
                    self.saw_alias[idx].store(true, AtomicOrdering::Relaxed);
                    break;
                }
            }
        }
    }

    pub(crate) fn observe_record(&self, record: &Record) {
        self.saw_any_row.store(true, AtomicOrdering::Relaxed);
        let vars = record.to_variables();
        for (idx, (alias, _)) in self.aliases.iter().enumerate() {
            if !self.saw_alias[idx].load(AtomicOrdering::Relaxed) && vars.contains_key(alias) {
                self.saw_alias[idx].store(true, AtomicOrdering::Relaxed);
            }
        }
    }

    pub(crate) fn verify(&self) -> CreateStreamResult<()> {
        if !self.saw_any_row.load(AtomicOrdering::Relaxed) {
            return Ok(());
        }
        for (idx, (_, display_path)) in self.aliases.iter().enumerate() {
            if !self.saw_alias[idx].load(AtomicOrdering::Relaxed) {
                return Err(CreateStreamError::Stream(Box::new(StreamError::Expression(
                    ExpressionError::CorrelatedSubquery(display_path.clone()),
                ))));
            }
        }
        Ok(())
    }
}

/// Maximum `(max - min)` span compacted into an O(1) dense bitset (`65_536` bits = 8 KB).
const DENSE_INT_MAX_SPAN: u64 = 65_536;

#[derive(Debug, PartialEq, Eq)]
enum SemiJoinKeys {
    Empty,
    DenseInt64 { min: i64, max: i64, bits: Box<[u64]> },
    Int64(HashSet<i64>),
    Str(HashSet<Box<str>>),
    Generic(HashSet<Value>),
}

/// Immutable, `Send + Sync` membership set for `IN (SELECT ...)` and `NOT IN (SELECT ...)`.
#[derive(Debug)]
pub struct SemiJoinSet {
    keys: SemiJoinKeys,
    has_absent: bool,
    is_empty: bool,
    _reservation: MemoryReservation,
}

impl PartialEq for SemiJoinSet {
    fn eq(&self, other: &Self) -> bool {
        self.is_empty == other.is_empty && self.has_absent == other.has_absent && self.keys == other.keys
    }
}

impl Eq for SemiJoinSet {}

enum BuilderKeys {
    Empty,
    Int64 { set: HashSet<i64>, min: i64, max: i64 },
    Str(HashSet<Box<str>>),
    Generic(HashSet<Value>),
}

struct SemiJoinBuilder {
    keys: BuilderKeys,
    has_absent: bool,
    is_empty: bool,
    extra_bytes: usize,
    reservation: MemoryReservation,
}

impl SemiJoinBuilder {
    fn new(memory: &MemoryTracker) -> Self {
        Self {
            keys: BuilderKeys::Empty,
            has_absent: false,
            is_empty: true,
            extra_bytes: 0,
            reservation: MemoryReservation::new(memory.clone()),
        }
    }

    fn estimated_bytes(&self) -> usize {
        let table = match &self.keys {
            BuilderKeys::Empty => 0,
            BuilderKeys::Int64 { set, .. } => set.capacity() * (size_of::<i64>() + 1),
            BuilderKeys::Str(set) => set.capacity() * (size_of::<Box<str>>() + 1),
            BuilderKeys::Generic(set) => set.capacity() * (size_of::<Value>() + 1),
        };
        table + self.extra_bytes
    }

    fn charge(&mut self) -> StreamResult<()> {
        if self.reservation.is_enabled() {
            let bytes = self.estimated_bytes();
            self.reservation.resize(bytes)?;
        }
        Ok(())
    }

    fn promote_to_generic(&mut self) {
        let prev = std::mem::replace(&mut self.keys, BuilderKeys::Empty);
        let mut generic: HashSet<Value> = HashSet::new();
        self.extra_bytes = 0;
        match prev {
            BuilderKeys::Empty => {}
            BuilderKeys::Int64 { set, .. } => {
                generic.reserve(set.len());
                for i in set {
                    generic.insert(Value::Int(i));
                }
            }
            BuilderKeys::Str(set) => {
                generic.reserve(set.len());
                for s in set {
                    let val = Value::String(s.into_string().into());
                    self.extra_bytes = self.extra_bytes.saturating_add(estimate_value(&val));
                    generic.insert(val);
                }
            }
            BuilderKeys::Generic(set) => {
                for val in &set {
                    self.extra_bytes = self.extra_bytes.saturating_add(estimate_value(val));
                }
                generic = set;
            }
        }
        self.keys = BuilderKeys::Generic(generic);
    }

    #[inline]
    fn note_absent(&mut self) {
        self.is_empty = false;
        self.has_absent = true;
    }

    #[inline]
    fn insert_i64(&mut self, i: i64) {
        self.is_empty = false;
        match &mut self.keys {
            BuilderKeys::Empty => {
                let mut set = HashSet::new();
                set.insert(i);
                self.keys = BuilderKeys::Int64 { set, min: i, max: i };
            }
            BuilderKeys::Int64 { set, min, max } => {
                if set.insert(i) {
                    if i < *min {
                        *min = i;
                    }
                    if i > *max {
                        *max = i;
                    }
                }
            }
            BuilderKeys::Str(_) => {
                self.promote_to_generic();
                if let BuilderKeys::Generic(set) = &mut self.keys {
                    set.insert(Value::Int(i));
                }
            }
            BuilderKeys::Generic(set) => {
                set.insert(Value::Int(i));
            }
        }
    }

    #[inline]
    fn insert_f64(&mut self, f: f64) {
        if let Some(i) = f64_to_exact_i64(f) {
            self.insert_i64(i);
            return;
        }
        self.is_empty = false;
        if !matches!(self.keys, BuilderKeys::Generic(_)) {
            self.promote_to_generic();
        }
        if let BuilderKeys::Generic(set) = &mut self.keys {
            set.insert(Value::Float(OrderedFloat(f)));
        }
    }

    #[inline]
    fn insert_str(&mut self, s: &str) {
        self.is_empty = false;
        match &mut self.keys {
            BuilderKeys::Empty => {
                let mut set = HashSet::new();
                self.extra_bytes = self.extra_bytes.saturating_add(s.len());
                set.insert(Box::<str>::from(s));
                self.keys = BuilderKeys::Str(set);
            }
            BuilderKeys::Str(set) => {
                if !set.contains(s) {
                    self.extra_bytes = self.extra_bytes.saturating_add(s.len());
                    set.insert(Box::<str>::from(s));
                }
            }
            BuilderKeys::Int64 { .. } => {
                self.promote_to_generic();
                self.insert_generic(Value::String(s.to_owned().into()));
            }
            BuilderKeys::Generic(_) => {
                self.insert_generic(Value::String(s.to_owned().into()));
            }
        }
    }

    fn insert_generic(&mut self, val: Value) {
        self.is_empty = false;
        if !matches!(self.keys, BuilderKeys::Generic(_)) {
            self.promote_to_generic();
        }
        if let BuilderKeys::Generic(set) = &mut self.keys {
            if !set.contains(&val) {
                self.extra_bytes = self.extra_bytes.saturating_add(estimate_value(&val));
                set.insert(val);
            }
        }
    }

    fn insert_value(&mut self, val: Value) {
        match val {
            Value::Null | Value::Missing => self.note_absent(),
            Value::Int(i) => self.insert_i64(i),
            Value::Float(f) => self.insert_f64(f.into_inner()),
            Value::String(s) => self.insert_str(s.as_str()),
            other => self.insert_generic(other),
        }
    }

    fn finalize(mut self) -> StreamResult<SemiJoinSet> {
        let keys = match self.keys {
            BuilderKeys::Empty => SemiJoinKeys::Empty,
            BuilderKeys::Int64 { set, min, max } => {
                let span = (max as i128 - min as i128) as u64;
                if !set.is_empty() && span <= DENSE_INT_MAX_SPAN {
                    let words = (span as usize) / 64 + 1;
                    let mut bits = vec![0u64; words].into_boxed_slice();
                    for v in set {
                        let offset = (v as i128 - min as i128) as usize;
                        bits[offset >> 6] |= 1u64 << (offset & 63);
                    }
                    SemiJoinKeys::DenseInt64 { min, max, bits }
                } else {
                    SemiJoinKeys::Int64(set)
                }
            }
            BuilderKeys::Str(set) => SemiJoinKeys::Str(set),
            BuilderKeys::Generic(set) => SemiJoinKeys::Generic(set),
        };
        let final_bytes = match &keys {
            SemiJoinKeys::Empty => 0,
            SemiJoinKeys::DenseInt64 { bits, .. } => bits.len() * size_of::<u64>(),
            SemiJoinKeys::Int64(set) => set.capacity() * (size_of::<i64>() + 1),
            SemiJoinKeys::Str(set) => set.capacity() * (size_of::<Box<str>>() + 1) + self.extra_bytes,
            SemiJoinKeys::Generic(set) => set.capacity() * (size_of::<Value>() + 1) + self.extra_bytes,
        };
        self.reservation.resize(final_bytes)?;
        Ok(SemiJoinSet {
            keys,
            has_absent: self.has_absent,
            is_empty: self.is_empty,
            _reservation: self.reservation,
        })
    }
}

/// Static column arity when known without inspecting rows (rejects multi-column
/// subqueries even when the table is empty).
fn static_output_arity(node: &Node) -> Option<usize> {
    match node {
        Node::Map(named_list, _) => {
            if named_list
                .iter()
                .any(|n| matches!(n, Named::Star | Named::StarExcept(_)))
            {
                None
            } else {
                Some(named_list.len())
            }
        }
        Node::GroupBy(keys, aggregates, _) => Some(keys.len() + aggregates.len()),
        Node::Filter(source, _)
        | Node::Limit(_, source)
        | Node::Offset(_, source)
        | Node::OrderBy(_, _, source)
        | Node::Distinct(source) => static_output_arity(source),
        Node::Union(left, _) | Node::Intersect(left, _, _) | Node::Except(left, _, _) => static_output_arity(left),
        _ => None,
    }
}

fn invalid_subquery_arity() -> CreateStreamError {
    CreateStreamError::Stream(Box::new(StreamError::Expression(ExpressionError::InvalidArguments)))
}

#[inline]
fn for_each_active(selection: &crate::simd::selection::SelectionVector, len: usize, mut f: impl FnMut(usize)) {
    match selection {
        crate::simd::selection::SelectionVector::All => {
            for row in 0..len {
                f(row);
            }
        }
        crate::simd::selection::SelectionVector::Bitmap(bm) => {
            for (word_idx, &word) in bm.words.iter().enumerate() {
                let mut w = word;
                let base = word_idx * 64;
                while w != 0 {
                    let row = base + w.trailing_zeros() as usize;
                    f(row);
                    w &= w - 1;
                }
            }
        }
    }
}

impl SemiJoinSet {
    /// Materialize a single-column subquery into a shared [`SemiJoinSet`].
    pub(crate) fn build(
        subquery: &Node,
        variables: &Variables,
        registry: &Arc<FunctionRegistry>,
        threads: usize,
        memory: &MemoryTracker,
        suspected_outer_aliases: &[(String, String)],
    ) -> CreateStreamResult<Arc<Self>> {
        if let Some(arity) = static_output_arity(subquery) {
            if arity != 1 {
                return Err(invalid_subquery_arity());
            }
        }

        let observer =
            (!suspected_outer_aliases.is_empty()).then(|| Arc::new(OuterAliasObserver::new(suspected_outer_aliases)));
        let stream = subquery.get_execution_stream_with_observer(
            variables.clone(),
            registry.clone(),
            threads,
            memory.clone(),
            observer.as_ref(),
        )?;
        let mut builder = SemiJoinBuilder::new(memory);

        match stream {
            ExecutionStream::Batches(mut batch_stream) => {
                if batch_stream.schema().names.len() != 1 {
                    return Err(invalid_subquery_arity());
                }
                while let Some(batch) = batch_stream
                    .next_batch()
                    .map_err(|e| CreateStreamError::Stream(Box::new(e)))?
                {
                    if batch.len == 0 {
                        continue;
                    }
                    let col = &batch.columns[0];
                    match col {
                        TypedColumn::Int64 { data, null, missing } => {
                            for_each_active(&batch.selection, batch.len, |row| {
                                if !missing.is_set(row) || !null.is_set(row) {
                                    builder.note_absent();
                                } else {
                                    builder.insert_i64(data[row]);
                                }
                            });
                        }
                        TypedColumn::Float64 { data, null, missing } => {
                            for_each_active(&batch.selection, batch.len, |row| {
                                if !missing.is_set(row) || !null.is_set(row) {
                                    builder.note_absent();
                                } else {
                                    builder.insert_f64(data[row]);
                                }
                            });
                        }
                        TypedColumn::Utf8 {
                            data,
                            offsets,
                            null,
                            missing,
                        } => {
                            for_each_active(&batch.selection, batch.len, |row| {
                                if !missing.is_set(row) || !null.is_set(row) {
                                    builder.note_absent();
                                } else {
                                    let start = offsets[row] as usize;
                                    let end = offsets[row + 1] as usize;
                                    let s = String::from_utf8_lossy(&data[start..end]);
                                    builder.insert_str(s.as_ref());
                                }
                            });
                        }
                        TypedColumn::DictUtf8 {
                            dict_data,
                            dict_offsets,
                            codes,
                            null,
                            missing,
                        } => {
                            for_each_active(&batch.selection, batch.len, |row| {
                                if !missing.is_set(row) || !null.is_set(row) {
                                    builder.note_absent();
                                } else {
                                    let code = codes[row] as usize;
                                    let start = dict_offsets[code] as usize;
                                    let end = dict_offsets[code + 1] as usize;
                                    let s = String::from_utf8_lossy(&dict_data[start..end]);
                                    builder.insert_str(s.as_ref());
                                }
                            });
                        }
                        TypedColumn::Boolean { .. } | TypedColumn::DateTime { .. } | TypedColumn::Mixed { .. } => {
                            for_each_active(&batch.selection, batch.len, |row| {
                                let val = BatchToRowAdapter::extract_value(col, row);
                                builder.insert_value(val);
                            });
                        }
                    }
                    builder.charge().map_err(|e| CreateStreamError::Stream(Box::new(e)))?;
                }
            }
            other => {
                let mut rows = other.into_rows();
                let mut seen_rows: usize = 0;
                while let Some(record) = rows.next().map_err(|e| CreateStreamError::Stream(Box::new(e)))? {
                    let vars = record.to_variables();
                    if vars.len() != 1 {
                        return Err(invalid_subquery_arity());
                    }
                    let val = vars.values().next().cloned().unwrap_or(Value::Missing);
                    builder.insert_value(val);
                    seen_rows += 1;
                    if seen_rows & 255 == 0 {
                        builder.charge().map_err(|e| CreateStreamError::Stream(Box::new(e)))?;
                    }
                }
            }
        }

        if let Some(ref obs) = observer {
            obs.verify()?;
        }
        let set = builder.finalize().map_err(|e| CreateStreamError::Stream(Box::new(e)))?;
        Ok(Arc::new(set))
    }

    /// Evaluate `EXISTS (subquery)` using verified `LIMIT 1` short-circuiting
    /// (`Join.exists_eq_limit_one`).
    pub(crate) fn eval_exists(
        subquery: &Node,
        variables: &Variables,
        registry: &Arc<FunctionRegistry>,
        threads: usize,
        memory: &MemoryTracker,
        suspected_outer_aliases: &[(String, String)],
    ) -> CreateStreamResult<bool> {
        let observer =
            (!suspected_outer_aliases.is_empty()).then(|| Arc::new(OuterAliasObserver::new(suspected_outer_aliases)));
        let limited = Node::Limit(1, Box::new(subquery.clone()));
        let stream = limited.get_execution_stream_with_observer(
            variables.clone(),
            registry.clone(),
            threads,
            memory.clone(),
            observer.as_ref(),
        )?;
        let found = match stream {
            ExecutionStream::Batches(mut batch_stream) => {
                let mut found = false;
                while let Some(batch) = batch_stream
                    .next_batch()
                    .map_err(|e| CreateStreamError::Stream(Box::new(e)))?
                {
                    if batch.selection.count_active(batch.len) > 0 {
                        batch_stream.close();
                        found = true;
                        break;
                    }
                }
                found
            }
            other => {
                let mut rows = other.into_rows();
                rows.next()
                    .map_err(|e| CreateStreamError::Stream(Box::new(e)))?
                    .is_some()
            }
        };
        if let Some(ref obs) = observer {
            obs.verify()?;
        }
        Ok(found)
    }

    /// Evaluate a scalar subquery once, before the outer query runs: NULL when it yields no
    /// row, the single value of its one row otherwise. It is not correlated, so it runs with the
    /// query's variables, never an outer row's. A second row, a SELECT list of several
    /// expressions, or a `SELECT *` row with several fields is an error (SQL's cardinality
    /// rule); only two rows are read, so later rows are not evaluated.
    pub(crate) fn eval_scalar(
        subquery: &Node,
        variables: &Variables,
        registry: &Arc<FunctionRegistry>,
        threads: usize,
        memory: &MemoryTracker,
        suspected_outer_aliases: &[(String, String)],
    ) -> CreateStreamResult<Value> {
        let fail = |error: ExpressionError| CreateStreamError::Stream(Box::new(StreamError::Expression(error)));
        if static_output_arity(subquery).is_some_and(|arity| arity != 1) {
            return Err(fail(ExpressionError::SubqueryColumns));
        }
        let observer =
            (!suspected_outer_aliases.is_empty()).then(|| Arc::new(OuterAliasObserver::new(suspected_outer_aliases)));
        let limited = Node::Limit(2, Box::new(subquery.clone()));
        let mut rows = limited
            .get_execution_stream_with_observer(
                variables.clone(),
                registry.clone(),
                threads,
                memory.clone(),
                observer.as_ref(),
            )?
            .into_rows();
        let next = |rows: &mut Box<dyn crate::execution::stream::RecordStream>| {
            rows.next().map_err(|e| CreateStreamError::Stream(Box::new(e)))
        };
        let Some(first) = next(&mut rows)? else {
            if let Some(ref obs) = observer {
                obs.verify()?;
            }
            return Ok(Value::Null);
        };
        if next(&mut rows)?.is_some() {
            rows.close();
            if let Some(ref obs) = observer {
                obs.verify()?;
            }
            return Err(fail(ExpressionError::SubqueryMultipleRows));
        }
        if let Some(ref obs) = observer {
            obs.verify()?;
        }
        let fields = first.into_variables();
        if fields.len() > 1 {
            return Err(fail(ExpressionError::SubqueryColumns));
        }
        Ok(fields.into_iter().next().map_or(Value::Missing, |(_, value)| value))
    }

    /// Build a `SemiJoinSet` directly from values (for unit tests).
    #[cfg(test)]
    pub(crate) fn from_values(values: impl IntoIterator<Item = Value>) -> Self {
        let mut builder = SemiJoinBuilder::new(&MemoryTracker::default());
        for v in values {
            builder.insert_value(v);
        }
        builder.finalize().unwrap()
    }

    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.is_empty
    }

    #[inline]
    pub(crate) fn has_absent(&self) -> bool {
        self.has_absent
    }

    #[inline]
    pub(crate) fn contains_i64(&self, v: i64) -> bool {
        match &self.keys {
            SemiJoinKeys::Empty | SemiJoinKeys::Str(_) => false,
            SemiJoinKeys::DenseInt64 { min, max, bits } => {
                if v < *min || v > *max {
                    return false;
                }
                let offset = (v as i128 - *min as i128) as usize;
                ((bits[offset >> 6] >> (offset & 63)) & 1) != 0
            }
            SemiJoinKeys::Int64(set) => set.contains(&v),
            SemiJoinKeys::Generic(set) => set.contains(&Value::Int(v)),
        }
    }

    #[inline]
    pub(crate) fn contains_f64(&self, f: f64) -> bool {
        if let Some(i) = f64_to_exact_i64(f) {
            return self.contains_i64(i);
        }
        match &self.keys {
            SemiJoinKeys::Generic(set) => set.contains(&Value::Float(OrderedFloat(f))),
            _ => false,
        }
    }

    #[inline]
    pub(crate) fn contains_str(&self, s: &str) -> bool {
        match &self.keys {
            SemiJoinKeys::Empty | SemiJoinKeys::DenseInt64 { .. } | SemiJoinKeys::Int64(_) => false,
            SemiJoinKeys::Str(set) => set.contains(s),
            SemiJoinKeys::Generic(set) => set.contains(&Value::String(s.to_owned().into())),
        }
    }

    #[inline]
    pub(crate) fn contains_value(&self, val: &Value) -> bool {
        match val {
            Value::Null | Value::Missing => false,
            Value::Int(i) => self.contains_i64(*i),
            Value::Float(f) => self.contains_f64(f.into_inner()),
            Value::String(s) => self.contains_str(s.as_str()),
            other => match &self.keys {
                SemiJoinKeys::Generic(set) => set.contains(other),
                _ => false,
            },
        }
    }

    /// Exact SQL three-valued probe matching `probeSemiJoin` (`negated = false`) and
    /// `probeAntiJoin` (`negated = true`) in `lean/Logq/Join.lean`.
    #[inline]
    pub(crate) fn probe_value(&self, val: &Value, negated: bool) -> Option<bool> {
        if self.is_empty {
            return Some(negated);
        }
        if matches!(val, Value::Null | Value::Missing) {
            return None;
        }
        if self.contains_value(val) {
            Some(!negated)
        } else if self.has_absent {
            None
        } else {
            Some(negated)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_set_matches_sql_three_valued_logic() {
        let set = SemiJoinSet::from_values([]);
        assert!(set.is_empty());
        assert!(!set.has_absent());
        // NULL IN () = FALSE, NULL NOT IN () = TRUE
        assert_eq!(set.probe_value(&Value::Null, false), Some(false));
        assert_eq!(set.probe_value(&Value::Null, true), Some(true));
        assert_eq!(set.probe_value(&Value::Missing, false), Some(false));
        assert_eq!(set.probe_value(&Value::Missing, true), Some(true));
        assert_eq!(set.probe_value(&Value::Int(1), false), Some(false));
        assert_eq!(set.probe_value(&Value::Int(1), true), Some(true));
    }

    #[test]
    fn null_and_missing_in_subquery_match_anti_join_spec() {
        let set = SemiJoinSet::from_values([Value::Int(2), Value::Null]);
        assert!(!set.is_empty());
        assert!(set.has_absent());
        assert!(matches!(set.keys, SemiJoinKeys::DenseInt64 { .. }));

        // 2 IN (2, NULL) = TRUE; 2 NOT IN (2, NULL) = FALSE
        assert_eq!(set.probe_value(&Value::Int(2), false), Some(true));
        assert_eq!(set.probe_value(&Value::Int(2), true), Some(false));
        // 1 IN (2, NULL) = UNKNOWN; 1 NOT IN (2, NULL) = UNKNOWN
        assert_eq!(set.probe_value(&Value::Int(1), false), None);
        assert_eq!(set.probe_value(&Value::Int(1), true), None);
        // NULL IN (2, NULL) = UNKNOWN; NULL NOT IN (2, NULL) = UNKNOWN
        assert_eq!(set.probe_value(&Value::Null, false), None);
        assert_eq!(set.probe_value(&Value::Null, true), None);
    }

    #[test]
    fn only_null_subquery_returns_unknown_for_all_probes() {
        let set = SemiJoinSet::from_values([Value::Missing]);
        assert!(!set.is_empty());
        assert!(set.has_absent());
        assert_eq!(set.probe_value(&Value::Int(1), false), None);
        assert_eq!(set.probe_value(&Value::Int(1), true), None);
        assert_eq!(set.probe_value(&Value::Null, false), None);
        assert_eq!(set.probe_value(&Value::Null, true), None);
    }

    #[test]
    fn unified_int_float_and_dense_bitset_boundaries() {
        let set = SemiJoinSet::from_values([Value::Float(OrderedFloat(1.0)), Value::Float(OrderedFloat(-0.0))]);
        assert!(matches!(set.keys, SemiJoinKeys::DenseInt64 { min: 0, max: 1, .. }));
        assert_eq!(set.probe_value(&Value::Int(1), false), Some(true));
        assert_eq!(set.probe_value(&Value::Int(0), false), Some(true));
        assert_eq!(set.probe_value(&Value::Float(OrderedFloat(0.0)), false), Some(true));
        assert_eq!(set.probe_value(&Value::Float(OrderedFloat(1.5)), false), Some(false));

        // Large span stays in Int64 hash set (does not overflow i64 subtraction)
        let wide = SemiJoinSet::from_values([Value::Int(i64::MIN), Value::Int(i64::MAX)]);
        assert!(matches!(wide.keys, SemiJoinKeys::Int64(_)));
        assert_eq!(wide.probe_value(&Value::Int(i64::MIN), false), Some(true));
        assert_eq!(wide.probe_value(&Value::Int(i64::MAX), false), Some(true));
        assert_eq!(wide.probe_value(&Value::Int(0), false), Some(false));
    }

    #[test]
    fn string_and_mixed_promotion() {
        let strs = SemiJoinSet::from_values([Value::String("a".into()), Value::String("b".into())]);
        assert!(matches!(strs.keys, SemiJoinKeys::Str(_)));
        assert_eq!(strs.probe_value(&Value::String("a".into()), false), Some(true));
        assert_eq!(strs.probe_value(&Value::String("c".into()), false), Some(false));
        assert_eq!(strs.probe_value(&Value::Int(1), false), Some(false));

        let mixed = SemiJoinSet::from_values([
            Value::Int(1),
            Value::String("x".into()),
            Value::Float(OrderedFloat(1.5)),
        ]);
        assert!(matches!(mixed.keys, SemiJoinKeys::Generic(_)));
        assert_eq!(mixed.probe_value(&Value::Float(OrderedFloat(1.0)), false), Some(true));
        assert_eq!(mixed.probe_value(&Value::Float(OrderedFloat(1.5)), false), Some(true));
        assert_eq!(mixed.probe_value(&Value::String("x".into()), false), Some(true));
        assert_eq!(mixed.probe_value(&Value::Int(2), false), Some(false));
    }
}
