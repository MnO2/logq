//! Row execution: [`Record`] and the pull-based [`RecordStream`] operators (scan, filter,
//! map, limit, distinct, grouping, joins, set operations). Records preserve insertion order;
//! LIMIT stops pulling as soon as it has its rows.

use super::datasource::RecordRead;
use super::types::{
    AggregateDef, Expression, ExtractionStrategy, Formula, GroupState, LogicalJoinType, Named, NamedAggregate, Node,
    StreamResult,
};
use crate::common;
use crate::common::types::{Tuple, Value, VariableName, Variables};
use crate::functions::FunctionRegistry;
use crate::syntax::ast::{self, PathSegment};
use hashbrown::HashMap;
use linked_hash_map::LinkedHashMap;
use prettytable::Cell;
use smallvec::SmallVec;
use std::collections::VecDeque;
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, Clone)]
pub struct Record {
    variables: LinkedHashMap<String, Value>,
}

impl Record {
    pub fn new(field_names: &[VariableName], data: Vec<Value>) -> Self {
        let mut variables = LinkedHashMap::with_capacity(field_names.len());
        for (i, v) in data.into_iter().enumerate() {
            variables.insert(field_names[i].clone(), v);
        }

        Record { variables }
    }

    pub(crate) fn new_with_variables(variables: Variables) -> Self {
        Record { variables }
    }

    pub(crate) fn into_variables(self) -> Variables {
        self.variables
    }

    pub(crate) fn get(&self, field_name: &ast::PathExpr) -> Value {
        common::types::get_value_by_path_expr(field_name, 0, &self.variables)
    }

    /// Get a reference to a value for a single-segment path. Returns None for
    /// multi-segment paths or missing values (caller must fall back to get()).
    #[inline]
    pub(crate) fn get_ref(&self, field_name: &ast::PathExpr) -> Option<&Value> {
        if field_name.path_segments.len() == 1 {
            if let ast::PathSegment::AttrName(ref name) = field_name.path_segments[0] {
                return self.variables.get(name);
            }
        }
        None
    }

    /// Direct field access by bare name for focused record assertions.
    #[cfg(test)]
    #[inline]
    pub(crate) fn get_field_value(&self, field_name: &str) -> Option<&Value> {
        self.variables.get(field_name)
    }

    pub(crate) fn alias(&mut self, bindings: &[common::types::Binding]) {
        for binding in bindings.iter() {
            let val = if binding.path_expr.path_segments.is_empty() {
                Value::Object(Box::new(self.variables.clone()))
            } else {
                common::types::get_value_by_path_expr(&binding.path_expr, 0, &self.variables)
            };
            self.variables.insert(binding.name.clone(), val);
        }
    }

    pub(crate) fn project(&self, field_names: &[VariableName]) -> Record {
        let mut variables = Variables::with_capacity(field_names.len());
        for name in field_names {
            if let Some(v) = self.variables.get(name) {
                variables.insert(name.clone(), v.clone());
            }
        }
        Record::new_with_variables(variables)
    }

    pub(crate) fn get_many(&self, field_names: &[ast::PathExpr]) -> Vec<Value> {
        let mut ret = Vec::with_capacity(field_names.len());
        for name in field_names {
            let v = common::types::get_value_by_path_expr(name, 0, &self.variables);
            ret.push(v);
        }
        ret
    }

    pub fn to_variables(&self) -> &Variables {
        &self.variables as &Variables
    }

    pub fn to_tuples(&self) -> Vec<(VariableName, Value)> {
        self.variables.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
    }

    pub fn into_tuples(self) -> Vec<(VariableName, Value)> {
        self.variables.into_iter().collect()
    }

    pub(crate) fn to_row(&self) -> Vec<Cell> {
        self.variables
            .values()
            .map(|val| match val {
                Value::String(s) => Cell::new(s),
                Value::Int(i) => Cell::new(&i.to_string()),
                Value::Float(f) => Cell::new(&f.to_string()),
                Value::Boolean(b) => Cell::new(&b.to_string()),
                Value::Null => Cell::new("<null>"),
                Value::DateTime(dt) => Cell::new(&dt.to_string()),
                Value::HttpRequest(request) => Cell::new(&request.to_string()),
                Value::Host(host) => Cell::new(&host.to_string()),
                Value::Missing => Cell::new("<null>"),
                Value::Object(_) => Cell::new("{...}"),
                Value::Array(_) => Cell::new("[...]"),
            })
            .collect()
    }

    pub(crate) fn merge(&self, other: &Record) -> Record {
        let mut variables = self.variables.clone();
        for (k, v) in other.variables.iter() {
            variables.insert(k.clone(), v.clone());
        }
        Record { variables }
    }

    pub(crate) fn to_csv_record(&self) -> Vec<String> {
        self.variables
            .values()
            .map(|val| match val {
                Value::String(s) => s.to_string(),
                Value::Int(i) => i.to_string(),
                Value::Float(f) => f.to_string(),
                Value::Boolean(b) => b.to_string(),
                Value::Null => "<null>".to_string(),
                Value::DateTime(dt) => dt.to_string(),
                Value::HttpRequest(request) => request.to_string(),
                Value::Host(host) => host.to_string(),
                Value::Missing => "<null>".to_string(),
                Value::Object(_) => "{...}".to_string(),
                Value::Array(_) => "[...]".to_string(),
            })
            .collect()
    }
}

#[derive(Debug, Clone)]
pub(crate) enum JoinKey {
    /// Single string key: hash raw bytes.
    SingleString(String),
    /// Single exact integer key (Int64 or integral Float64 within i64 range): use i64 directly.
    SingleInt(i64),
    /// Multi-column or exotic types: fall back to Vec<Value>.
    Composite(Vec<Value>),
}

impl PartialEq for JoinKey {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (JoinKey::SingleString(a), JoinKey::SingleString(b)) => a == b,
            (JoinKey::SingleInt(a), JoinKey::SingleInt(b)) => a == b,
            (JoinKey::Composite(a), JoinKey::Composite(b)) => a == b,
            _ => false, // Different variants are never equal
        }
    }
}

impl Eq for JoinKey {}

impl std::hash::Hash for JoinKey {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        // Hash the discriminant first to prevent cross-variant collisions
        std::mem::discriminant(self).hash(state);
        match self {
            JoinKey::SingleString(s) => s.hash(state),
            JoinKey::SingleInt(i) => i.hash(state),
            JoinKey::Composite(vals) => vals.hash(state),
        }
    }
}

/// Extract a join key from a record using path expressions.
/// For single-column keys, specializes to SingleString or SingleInt (including
/// integral `Float64` values so `Int64(n)` joins with `Float64(n as f64)`).
/// NULL and Missing keys use Composite path (they won't match anything
/// since NULL != NULL in SQL semantics).
#[cfg(test)]
pub(crate) fn extract_key(record: &Record, key_fields: &[ast::PathExpr]) -> JoinKey {
    extract_key_with_aliases(record, key_fields, &[])
}

fn extract_key_with_aliases(record: &Record, key_fields: &[ast::PathExpr], known_aliases: &[String]) -> JoinKey {
    if key_fields.len() == 1 {
        match join_value(record, &key_fields[0], known_aliases) {
            Value::String(s) => JoinKey::SingleString(s.to_string()),
            Value::Int(i) => JoinKey::SingleInt(i),
            Value::Float(f) => match crate::common::types::f64_to_exact_i64(f.into_inner()) {
                Some(i) => JoinKey::SingleInt(i),
                None => JoinKey::Composite(vec![Value::Float(f)]),
            },
            other => JoinKey::Composite(vec![other]),
        }
    } else {
        JoinKey::Composite(
            key_fields
                .iter()
                .map(|field| join_value(record, field, known_aliases))
                .collect(),
        )
    }
}

pub trait RecordStream {
    fn next(&mut self) -> StreamResult<Option<Record>>;
    fn close(&self);
    /// The operator and the choices it was built with, for `explain --analyze`; by default
    /// its type name.
    fn describe(&self) -> String {
        crate::execution::plan_trace::short_type_name(std::any::type_name_of_val(self))
    }
    /// The streams this operator reads, for `explain --analyze`.
    fn plan_children(&self) -> Vec<crate::execution::plan_trace::PlanChild<'_>> {
        Vec::new()
    }
}

pub struct MapStream {
    pub(crate) named_list: Vec<Named>,
    pub(crate) column_names: Vec<Option<String>>,
    pub(crate) variables: Variables,
    pub(crate) source: Box<dyn RecordStream>,
    pub(crate) registry: Arc<FunctionRegistry>,
    simple_projection: bool,
    is_star_only: bool,
    /// Pre-computed (source_field, output_column) pairs for simple_projection fast path
    projection_map: Vec<(String, String)>,
}

impl MapStream {
    pub fn new(
        named_list: Vec<Named>,
        variables: Variables,
        source: Box<dyn RecordStream>,
        registry: Arc<FunctionRegistry>,
    ) -> Self {
        let column_names: Vec<Option<String>> = named_list
            .iter()
            .enumerate()
            .map(|(idx, named)| match named {
                Named::Expression(_, name_opt) => Some(name_opt.clone().unwrap_or_else(|| format!("_{}", idx))),
                Named::Star | Named::StarExcept(_) => None,
            })
            .collect();
        // Pre-compute: can we use the move-based fast path?
        // True when all entries are simple single-segment Variable references
        // and variables is empty (no merge needed).
        let simple_projection = variables.is_empty()
            && named_list.iter().all(|n| {
                matches!(n,
                    Named::Expression(Expression::Variable(pe), _)
                        if pe.path_segments.len() == 1 && matches!(&pe.path_segments[0], PathSegment::AttrName(_))
                )
            });
        // Also check for pure SELECT * (single Star, no extra variables)
        let is_star_only = variables.is_empty() && named_list.len() == 1 && matches!(&named_list[0], Named::Star);
        // Pre-compute (source_field, output_column) pairs for simple_projection
        let projection_map: Vec<(String, String)> = if simple_projection {
            named_list
                .iter()
                .enumerate()
                .filter_map(|(idx, named)| {
                    if let Named::Expression(Expression::Variable(pe), _) = named {
                        if let PathSegment::AttrName(ref field_name) = pe.path_segments[0] {
                            let out_name = column_names[idx].as_ref().unwrap().clone();
                            return Some((field_name.clone(), out_name));
                        }
                    }
                    None
                })
                .collect()
        } else {
            Vec::new()
        };
        MapStream {
            named_list,
            column_names,
            variables,
            source,
            registry,
            simple_projection,
            is_star_only,
            projection_map,
        }
    }
}

impl RecordStream for MapStream {
    fn plan_children(&self) -> Vec<crate::execution::plan_trace::PlanChild<'_>> {
        vec![crate::execution::plan_trace::PlanChild::Row(self.source.as_ref())]
    }

    fn close(&self) {
        self.source.close();
    }

    fn next(&mut self) -> StreamResult<Option<Record>> {
        if let Some(record) = self.source.next()? {
            // Fast path: SELECT * with no extra variables — pass through unchanged
            if self.is_star_only {
                return Ok(Some(record));
            }

            // Fast path: all expressions are simple variable projections, no merge needed.
            if self.simple_projection {
                // Move values out of the source in SELECT-list order.
                let mut source_vars = record.into_variables();
                let mut out = Variables::with_capacity(self.projection_map.len());
                for (index, (src_field, out_name)) in self.projection_map.iter().enumerate() {
                    let v = if self.projection_map[index + 1..]
                        .iter()
                        .any(|(source, _)| source == src_field)
                    {
                        source_vars.get(src_field).cloned().unwrap_or(Value::Missing)
                    } else {
                        source_vars.remove(src_field).unwrap_or(Value::Missing)
                    };
                    out.insert(out_name.clone(), v);
                }
                return Ok(Some(Record::new_with_variables(out)));
            }

            let record_vars = record.to_variables();
            let scope: Option<&Variables> = if self.variables.is_empty() {
                None
            } else {
                Some(&self.variables)
            };

            let mut out = Variables::with_capacity(self.named_list.len());
            for (idx, named) in self.named_list.iter().enumerate() {
                match named {
                    Named::Expression(expr, _) => {
                        let name = self.column_names[idx].as_ref().unwrap().clone();
                        let v = expr.expression_value_impl(record_vars, scope, &self.registry)?;
                        out.insert(name, v);
                    }
                    Named::Star => {
                        for (k, v) in record.to_variables().iter() {
                            out.insert(k.clone(), v.clone());
                        }
                    }
                    Named::StarExcept(excluded) => {
                        for (k, v) in record.to_variables().iter() {
                            if !excluded.iter().any(|name| name == k) {
                                out.insert(k.clone(), v.clone());
                            }
                        }
                    }
                }
            }

            Ok(Some(Record::new_with_variables(out)))
        } else {
            Ok(None)
        }
    }
}

pub struct LimitStream {
    curr: u32,
    row_count: u32,
    source: Box<dyn RecordStream>,
}

impl LimitStream {
    pub fn new(row_count: u32, source: Box<dyn RecordStream>) -> Self {
        LimitStream {
            curr: 0,
            row_count,
            source,
        }
    }
}

impl RecordStream for LimitStream {
    fn plan_children(&self) -> Vec<crate::execution::plan_trace::PlanChild<'_>> {
        vec![crate::execution::plan_trace::PlanChild::Row(self.source.as_ref())]
    }

    fn next(&mut self) -> StreamResult<Option<Record>> {
        if self.curr >= self.row_count {
            return Ok(None);
        }

        while let Some(record) = self.source.next()? {
            if self.curr < self.row_count {
                self.curr += 1;
                return Ok(Some(record));
            }
        }

        Ok(None)
    }

    fn close(&self) {
        self.source.close();
    }
}

/// Drops the first `remaining` records from `source`, propagating any error encountered while
/// skipping (`Logq.scanRows_offset_prefix`).
pub struct OffsetStream {
    remaining: u32,
    source: Box<dyn RecordStream>,
}

impl OffsetStream {
    pub fn new(offset: u32, source: Box<dyn RecordStream>) -> Self {
        OffsetStream {
            remaining: offset,
            source,
        }
    }
}

impl RecordStream for OffsetStream {
    fn plan_children(&self) -> Vec<crate::execution::plan_trace::PlanChild<'_>> {
        vec![crate::execution::plan_trace::PlanChild::Row(self.source.as_ref())]
    }

    fn next(&mut self) -> StreamResult<Option<Record>> {
        while self.remaining > 0 {
            match self.source.next()? {
                Some(_) => self.remaining -= 1,
                None => return Ok(None),
            }
        }
        self.source.next()
    }

    fn close(&self) {
        self.source.close();
    }
}

/// Row filter for WHERE and HAVING.
///
/// An AND tree is flattened into its conjuncts, which are evaluated in written order with
/// exactly the semantics of `Formula::And` (and of the batch evaluator in
/// `batch_predicate.rs`): a FALSE conjunct rejects the row and skips the rest, an UNKNOWN
/// conjunct rejects the row but the remaining conjuncts are still evaluated, so an error they
/// raise is reported; any error stops the query. The order is never changed at run time, so
/// whether a query fails does not depend on timing. The Lean model proves this loop equal to
/// evaluating the whole predicate (`Form.filterConj_flattenAnd` in `lean/Logq/Formula.lean`).
pub struct FilterStream {
    /// The conjuncts of an AND tree, left to right; empty for any other formula.
    conjuncts: Vec<Formula>,
    /// The formula when it is not an AND tree.
    formula: Option<Formula>,
    variables: Variables,
    has_scope: bool,
    source: Box<dyn RecordStream>,
    registry: Arc<FunctionRegistry>,
}

impl FilterStream {
    pub fn new(
        formula: Formula,
        variables: Variables,
        source: Box<dyn RecordStream>,
        registry: Arc<FunctionRegistry>,
    ) -> Self {
        // Fold constant sub-expressions before execution, as the batch filter does.
        let formula = formula.fold_constants();
        let has_scope = !variables.is_empty();
        let (conjuncts, formula) = if matches!(&formula, Formula::And(_, _)) {
            (formula.flatten_and(), None)
        } else {
            (Vec::new(), Some(formula))
        };
        FilterStream {
            conjuncts,
            formula,
            variables,
            has_scope,
            source,
            registry,
        }
    }
}

impl RecordStream for FilterStream {
    fn plan_children(&self) -> Vec<crate::execution::plan_trace::PlanChild<'_>> {
        vec![crate::execution::plan_trace::PlanChild::Row(self.source.as_ref())]
    }

    fn next(&mut self) -> StreamResult<Option<Record>> {
        while let Some(record) = self.source.next()? {
            let vars = record.to_variables();
            let scope = if self.has_scope { Some(&self.variables) } else { None };
            let passed = match &self.formula {
                Some(formula) => formula.evaluate_impl(vars, scope, &self.registry)? == Some(true),
                None => {
                    let mut passed = true;
                    for conjunct in &self.conjuncts {
                        match conjunct.evaluate_impl(vars, scope, &self.registry)? {
                            Some(true) => {}
                            Some(false) => {
                                passed = false;
                                break;
                            }
                            // UNKNOWN: the row is rejected, but `a AND b` still evaluates `b`.
                            None => passed = false,
                        }
                    }
                    passed
                }
            };
            if passed {
                return Ok(Some(record));
            }
        }

        Ok(None)
    }

    fn close(&self) {
        self.source.close();
    }
}

pub struct InMemoryStream {
    pub(crate) data: VecDeque<Record>,
}

impl InMemoryStream {
    pub fn new(data: VecDeque<Record>) -> InMemoryStream {
        InMemoryStream { data }
    }
}

impl RecordStream for InMemoryStream {
    fn next(&mut self) -> StreamResult<Option<Record>> {
        Ok(self.data.pop_front())
    }

    fn close(&self) {}
}

pub struct GroupByStream {
    keys: Vec<ast::PathExpr>,
    variables: Variables,
    aggregate_defs: Vec<AggregateDef>,
    source: Box<dyn RecordStream>,
    /// The finalized output records in order of first occurrence, as the batch and parallel
    /// pipelines emit them (finalizing all groups up front so an overflow in a later group
    /// raises its error before yielding earlier rows, matching `BatchGroupByOperator` and Lean).
    group_iterator: Option<std::vec::IntoIter<Record>>,
    registry: Arc<FunctionRegistry>,
    memory: crate::execution::memory::MemoryTracker,
}

impl GroupByStream {
    pub fn new(
        keys: Vec<ast::PathExpr>,
        variables: Variables,
        aggregates: Vec<NamedAggregate>,
        source: Box<dyn RecordStream>,
        registry: Arc<FunctionRegistry>,
        max_memory: Option<usize>,
    ) -> Self {
        Self::new_with_memory_tracker(
            keys,
            variables,
            aggregates,
            source,
            registry,
            crate::execution::memory::MemoryTracker::new(max_memory),
        )
    }

    pub(crate) fn new_with_memory_tracker(
        keys: Vec<ast::PathExpr>,
        variables: Variables,
        aggregates: Vec<NamedAggregate>,
        source: Box<dyn RecordStream>,
        registry: Arc<FunctionRegistry>,
        memory: crate::execution::memory::MemoryTracker,
    ) -> Self {
        let aggregate_defs: Vec<AggregateDef> = aggregates.iter().map(AggregateDef::from_named_aggregate).collect();
        GroupByStream {
            keys,
            variables,
            aggregate_defs,
            source,
            group_iterator: None,
            registry,
            memory,
        }
    }
}

impl RecordStream for GroupByStream {
    fn plan_children(&self) -> Vec<crate::execution::plan_trace::PlanChild<'_>> {
        vec![crate::execution::plan_trace::PlanChild::Row(self.source.as_ref())]
    }

    fn next(&mut self) -> StreamResult<Option<Record>> {
        if self.group_iterator.is_none() {
            // Each group with the position of its first occurrence.
            let mut groups: HashMap<Option<Tuple>, (usize, GroupState)> = HashMap::new();
            let has_scope = !self.variables.is_empty();
            while let Some(record) = self.source.next()? {
                let variables = record.to_variables();
                let scope: Option<&Variables> = if has_scope { Some(&self.variables) } else { None };

                let key = if self.keys.is_empty() {
                    None
                } else {
                    Some(record.get_many(&self.keys))
                };

                if !groups.contains_key(&key) {
                    let key_size = key
                        .as_deref()
                        .map(crate::execution::memory::estimate_values)
                        .unwrap_or(0);
                    self.memory.add(
                        128usize
                            .saturating_add(key_size)
                            .saturating_add(self.aggregate_defs.len().saturating_mul(64)),
                    )?;
                }

                let missing = Value::Missing;
                let position = groups.len();
                let (_, state) = groups
                    .entry(key)
                    .or_insert_with(|| (position, GroupState::new(&self.aggregate_defs)));
                let charge_enabled = self.memory.limit().is_some();
                for (i, def) in self.aggregate_defs.iter().enumerate() {
                    let before = if charge_enabled {
                        crate::execution::batch_groupby::estimate_accumulator(&state.accumulators[i])
                    } else {
                        0
                    };
                    match &def.extraction {
                        ExtractionStrategy::Expression(expr) => {
                            let val = expr.expression_value_impl(variables, scope, &self.registry)?;
                            state.accumulators[i].accumulate(&val)?;
                        }
                        ExtractionStrategy::ColumnLookup(col_name) => {
                            let val = common::types::scoped_get(variables, scope, col_name).unwrap_or(&missing);
                            state.accumulators[i].accumulate(val)?;
                        }
                        ExtractionStrategy::RecordCapture => {
                            let val = Value::Object(Box::new(record.to_variables().clone()));
                            state.accumulators[i].accumulate(&val)?;
                        }
                        ExtractionStrategy::None => {
                            state.accumulators[i].accumulate_row()?;
                        }
                    }
                    if charge_enabled {
                        let after = crate::execution::batch_groupby::estimate_accumulator(&state.accumulators[i]);
                        if after > before {
                            self.memory.add(after - before)?;
                        }
                    }
                }
            }

            // Empty-input global aggregate: emit one row with defaults
            if groups.is_empty() && self.keys.is_empty() {
                let state = GroupState::new(&self.aggregate_defs);
                groups.insert(None, (0, state));
            }

            // Hash order varies from run to run; emit groups in order of first occurrence.
            let mut ordered: Vec<_> = groups.into_iter().collect();
            ordered.sort_unstable_by_key(|(_, (position, _))| *position);

            let mut fields: Vec<VariableName> = Vec::with_capacity(self.keys.len() + self.aggregate_defs.len());
            if !self.keys.is_empty() {
                for (position_idx, k) in self.keys.iter().enumerate() {
                    match k.path_segments.last().unwrap() {
                        ast::PathSegment::AttrName(s) => fields.push(s.clone()),
                        ast::PathSegment::ArrayIndex(_, _)
                        | ast::PathSegment::Wildcard
                        | ast::PathSegment::WildcardAttr => fields.push(format!("_{}", position_idx + 1)),
                    }
                }
            }
            for def in &self.aggregate_defs {
                if let Some(ref field_name) = def.name {
                    fields.push(field_name.clone());
                } else {
                    let idx = fields.len() + 1;
                    fields.push(format!("_{}", idx));
                }
            }

            let mut records: Vec<Record> = Vec::with_capacity(ordered.len());
            for (key, (_, mut state)) in ordered {
                let mut values: Vec<Value> = Vec::with_capacity(fields.len());
                if let Some(values_in_key) = key {
                    values.extend(values_in_key);
                }
                for i in 0..self.aggregate_defs.len() {
                    values.push(state.accumulators[i].finalize()?);
                }
                records.push(Record::new(&fields, values));
            }
            self.group_iterator = Some(records.into_iter());
        }

        let iter = self.group_iterator.as_mut().unwrap();
        Ok(iter.next())
    }

    fn close(&self) {
        self.source.close();
    }
}

pub(crate) struct ProjectionStream {
    pub(crate) source: Box<dyn RecordStream>,
    pub(crate) bindings: Vec<common::types::Binding>,
    produced_records: Option<Vec<Record>>,
    idx: usize,
}

impl ProjectionStream {
    pub(crate) fn new(source: Box<dyn RecordStream>, bindings: Vec<common::types::Binding>) -> Self {
        ProjectionStream {
            source,
            bindings,
            produced_records: None,
            idx: 0,
        }
    }
}

impl RecordStream for ProjectionStream {
    fn plan_children(&self) -> Vec<crate::execution::plan_trace::PlanChild<'_>> {
        vec![crate::execution::plan_trace::PlanChild::Row(self.source.as_ref())]
    }

    fn next(&mut self) -> StreamResult<Option<Record>> {
        loop {
            if self.produced_records.is_none() {
                if let Some(mut record) = self.source.next()? {
                    record.alias(&self.bindings);
                    if self.bindings.iter().any(|binding| binding.preserve_source) {
                        return Ok(Some(record));
                    }
                    let binding_names: Vec<VariableName> = self.bindings.iter().map(|b| b.name.clone()).collect();
                    let projected_record = record.project(&binding_names);

                    let mut produced_records: Vec<Record> = vec![];
                    let mut results: Vec<Vec<Value>> = vec![];
                    let mut keys: Vec<String> = vec![];

                    let key_value_pairs: Vec<(String, Value)> = projected_record
                        .to_variables()
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect();

                    for (k, v) in key_value_pairs.iter() {
                        keys.push(k.clone());

                        let mut push_idx = false;
                        for binding in self.bindings.iter() {
                            if binding.name.eq(k) {
                                if let Some(idx_name) = binding.idx_name.as_ref() {
                                    keys.push(idx_name.clone());
                                    push_idx = true;
                                }
                            }
                        }

                        match v {
                            Value::Array(a) => {
                                let mut new_results = vec![];
                                for (i, e) in a.iter().enumerate() {
                                    let mut replica = results.clone();
                                    if replica.is_empty() {
                                        let mut v = vec![e.clone()];

                                        if push_idx {
                                            v.push(Value::Int(i as i64))
                                        }

                                        replica.push(v);
                                    } else {
                                        for row in replica.iter_mut() {
                                            row.push(e.clone());

                                            if push_idx {
                                                row.push(Value::Int(i as i64));
                                            }
                                        }
                                    }

                                    new_results.extend(replica);
                                }

                                results = new_results;
                            }
                            _ => {
                                if results.is_empty() {
                                    let mut x = vec![v.clone()];
                                    if push_idx {
                                        x.push(Value::Missing);
                                    }

                                    results.push(x);
                                } else {
                                    for row in results.iter_mut() {
                                        row.push(v.clone());

                                        if push_idx {
                                            row.push(Value::Missing);
                                        }
                                    }
                                }
                            }
                        }
                    }

                    for result in results.iter() {
                        let r = Record::new(&keys, result.clone());
                        produced_records.push(r);
                    }

                    if produced_records.is_empty() {
                        return Ok(None);
                    } else {
                        let r: Record = produced_records[0].clone();
                        self.produced_records = Some(produced_records);
                        self.idx = 1;

                        return Ok(Some(r));
                    }
                } else {
                    return Ok(None);
                }
            } else {
                let idx = self.idx;
                let records = self.produced_records.as_ref().unwrap();

                if idx < records.len() {
                    let record = records[idx].clone();
                    self.idx += 1;
                    return Ok(Some(record));
                } else {
                    self.produced_records = None;
                }
            }
        }
    }

    fn close(&self) {}
}

pub(crate) struct LogFileStream {
    pub(crate) reader: Box<dyn RecordRead>,
}

impl LogFileStream {
    pub(crate) fn new(reader: Box<dyn RecordRead>) -> Self {
        LogFileStream { reader }
    }
}

impl RecordStream for LogFileStream {
    fn next(&mut self) -> StreamResult<Option<Record>> {
        if let Some(record) = self.reader.read_record()? {
            Ok(Some(record))
        } else {
            Ok(None)
        }
    }

    fn close(&self) {}
}

pub(crate) struct CrossJoinStream {
    left: Box<dyn RecordStream>,
    right_node: Node,
    right_variables: Variables,
    current_left: Option<Record>,
    right_rows: Option<Vec<Record>>,
    right_index: usize,
    left_aliases: Vec<String>,
    registry: Arc<FunctionRegistry>,
    threads: usize,
    memory: crate::execution::memory::MemoryTracker,
}

impl CrossJoinStream {
    pub(crate) fn new_with_memory_tracker(
        left: Box<dyn RecordStream>,
        right_node: Node,
        right_variables: Variables,
        registry: Arc<FunctionRegistry>,
        threads: usize,
        memory: crate::execution::memory::MemoryTracker,
    ) -> Self {
        CrossJoinStream {
            left,
            right_node,
            right_variables,
            current_left: None,
            right_rows: None,
            right_index: 0,
            left_aliases: Vec::new(),
            registry,
            threads,
            memory,
        }
    }

    pub(crate) fn with_left_aliases(mut self, left_aliases: Vec<String>) -> Self {
        self.left_aliases = left_aliases;
        self
    }

    fn materialize_right(&mut self) -> StreamResult<()> {
        let mut right_stream = self
            .right_node
            .get_with_memory_tracker(
                self.right_variables.clone(),
                self.registry.clone(),
                self.threads,
                self.memory.clone(),
            )
            .map_err(super::types::StreamError::Get)?;
        let mut rows = Vec::new();
        while let Some(record) = right_stream.next()? {
            self.memory.add(crate::execution::memory::estimate_record(&record))?;
            rows.push(record);
        }
        self.right_rows = Some(rows);
        Ok(())
    }
}

impl RecordStream for CrossJoinStream {
    fn plan_children(&self) -> Vec<crate::execution::plan_trace::PlanChild<'_>> {
        vec![crate::execution::plan_trace::PlanChild::Row(self.left.as_ref())]
    }

    fn next(&mut self) -> StreamResult<Option<Record>> {
        // Materialize right side on first call
        if self.right_rows.is_none() {
            self.materialize_right()?;
        }

        let right_rows = self.right_rows.as_ref().unwrap();

        loop {
            // If we have a current left record, try to get next right record by index
            if let Some(left) = self.current_left.as_ref() {
                if self.right_index < right_rows.len() {
                    let right_record = &right_rows[self.right_index];
                    self.right_index += 1;
                    let mut variables = left.merge(right_record).into_variables();
                    restore_left_scopes(&mut variables, left, &[], &self.left_aliases);
                    return Ok(Some(Record::new_with_variables(variables)));
                }
            }

            // Get next left record and reset right index
            match self.left.next()? {
                Some(left_record) => {
                    self.current_left = Some(left_record);
                    self.right_index = 0;
                }
                None => return Ok(None),
            }
        }
    }

    fn close(&self) {
        self.left.close();
    }
}

pub(crate) struct LeftJoinStream {
    left: Box<dyn RecordStream>,
    right_node: Node,
    right_variables: Variables,
    condition: Formula,
    current_left: Option<Record>,
    right_rows: Option<Vec<Record>>,
    right_index: usize,
    matched: bool,
    right_field_names: Option<Vec<String>>,
    left_aliases: Vec<String>,
    registry: Arc<FunctionRegistry>,
    threads: usize,
    memory: crate::execution::memory::MemoryTracker,
}

impl LeftJoinStream {
    pub(crate) fn new_with_memory_tracker(
        left: Box<dyn RecordStream>,
        right_node: Node,
        right_variables: Variables,
        condition: Formula,
        registry: Arc<FunctionRegistry>,
        threads: usize,
        memory: crate::execution::memory::MemoryTracker,
    ) -> Self {
        LeftJoinStream {
            left,
            right_node,
            right_variables,
            condition,
            current_left: None,
            right_rows: None,
            right_index: 0,
            matched: false,
            right_field_names: None,
            left_aliases: Vec::new(),
            registry,
            threads,
            memory,
        }
    }

    pub(crate) fn with_left_aliases(mut self, left_aliases: Vec<String>) -> Self {
        self.left_aliases = left_aliases;
        self
    }

    fn materialize_right(&mut self) -> StreamResult<()> {
        let mut right_stream = self
            .right_node
            .get_with_memory_tracker(
                self.right_variables.clone(),
                self.registry.clone(),
                self.threads,
                self.memory.clone(),
            )
            .map_err(super::types::StreamError::Get)?;
        let mut rows = Vec::new();
        while let Some(record) = right_stream.next()? {
            self.memory.add(crate::execution::memory::estimate_record(&record))?;
            rows.push(record);
        }
        // Populate right_field_names from first record if available
        if !rows.is_empty() {
            self.right_field_names = Some(rows[0].to_variables().keys().cloned().collect());
        }
        self.right_rows = Some(rows);
        Ok(())
    }

    fn null_padded_right_record(&self) -> Record {
        let mut variables = common::types::Variables::default();
        if let Some(ref names) = self.right_field_names {
            for name in names {
                variables.insert(name.clone(), Value::Null);
            }
        }
        Record::new_with_variables(variables)
    }
}

impl RecordStream for LeftJoinStream {
    fn plan_children(&self) -> Vec<crate::execution::plan_trace::PlanChild<'_>> {
        vec![crate::execution::plan_trace::PlanChild::Row(self.left.as_ref())]
    }

    fn next(&mut self) -> StreamResult<Option<Record>> {
        // Materialize right side on first call
        if self.right_rows.is_none() {
            self.materialize_right()?;
        }

        let right_rows = self.right_rows.as_ref().unwrap();

        loop {
            // If we have a current left record, try to get next right record by index
            if let Some(left) = self.current_left.as_ref() {
                if self.right_index < right_rows.len() {
                    let right_record = &right_rows[self.right_index];
                    self.right_index += 1;
                    let mut variables = left.merge(right_record).into_variables();
                    restore_left_scopes(&mut variables, left, &[], &self.left_aliases);
                    let merged = Record::new_with_variables(variables);

                    // Evaluate ON condition
                    let merged_vars = common::types::merge(&self.right_variables, merged.to_variables());
                    let predicate = self.condition.evaluate(&merged_vars, &self.registry)?;

                    if predicate == Some(true) {
                        self.matched = true;
                        return Ok(Some(merged));
                    }
                    // Condition didn't match; continue to next right row
                    continue;
                }
            }

            // If we just finished scanning right for a left row and found no match,
            // emit left row with NULL padding for right columns
            if self.current_left.is_some() && !self.matched {
                let left = self.current_left.take().unwrap();
                let null_right = self.null_padded_right_record();
                let mut variables = left.merge(&null_right).into_variables();
                restore_left_scopes(&mut variables, &left, &[], &self.left_aliases);
                let merged = Record::new_with_variables(variables);
                // Now fall through to get next left row on next call
                // But first return this result
                return Ok(Some(merged));
            }

            // Get next left record and reset right index
            match self.left.next()? {
                Some(left_record) => {
                    self.current_left = Some(left_record);
                    self.matched = false;
                    self.right_index = 0;
                }
                None => return Ok(None),
            }
        }
    }

    fn close(&self) {
        self.left.close();
    }
}

pub(crate) struct HashJoinStream {
    left: Box<dyn RecordStream>,
    /// All build-side records stored contiguously. The hash table maps keys to
    /// index ranges into this vec, avoiding per-probe clones.
    build_records: Vec<Record>,
    hash_table: HashMap<JoinKey, SmallVec<[u32; 1]>>,
    join_type: LogicalJoinType,
    left_key_fields: Vec<ast::PathExpr>,
    right_key_fields: Vec<ast::PathExpr>,
    left_aliases: Vec<String>,
    right_aliases: Vec<String>,
    residual: Option<Formula>,
    registry: Arc<FunctionRegistry>,
    // Iteration state
    current_left: Option<Record>,
    /// Indices into build_records for the current probe's matches.
    current_match_indices: SmallVec<[u32; 1]>,
    match_index: usize,
    matched: bool,
    right_field_names: Vec<String>,
    built: bool,
    memory: crate::execution::memory::MemoryTracker,
    build_input: Option<Box<dyn RecordStream>>,
}

/// Join keys, optional residual predicate, and join type for [`HashJoinStream`].
pub(crate) struct RowHashJoinSpec {
    pub(crate) left_key_fields: Vec<ast::PathExpr>,
    pub(crate) right_key_fields: Vec<ast::PathExpr>,
    pub(crate) residual: Option<Formula>,
    pub(crate) join_type: LogicalJoinType,
}

impl HashJoinStream {
    #[cfg(test)]
    pub(crate) fn new(
        left: Box<dyn RecordStream>,
        right: Box<dyn RecordStream>,
        spec: RowHashJoinSpec,
        memory_limit: usize,
        registry: Arc<FunctionRegistry>,
    ) -> Self {
        Self::new_with_memory_tracker(
            left,
            right,
            spec,
            crate::execution::memory::MemoryTracker::new(Some(memory_limit)),
            registry,
        )
    }

    pub(crate) fn new_with_memory_tracker(
        left: Box<dyn RecordStream>,
        right: Box<dyn RecordStream>,
        spec: RowHashJoinSpec,
        memory: crate::execution::memory::MemoryTracker,
        registry: Arc<FunctionRegistry>,
    ) -> Self {
        HashJoinStream {
            left,
            build_records: Vec::new(),
            hash_table: HashMap::new(),
            join_type: spec.join_type,
            left_key_fields: spec.left_key_fields,
            right_key_fields: spec.right_key_fields,
            left_aliases: Vec::new(),
            right_aliases: Vec::new(),
            residual: spec.residual,
            registry,
            current_left: None,
            current_match_indices: SmallVec::new(),
            match_index: 0,
            matched: false,
            right_field_names: Vec::new(),
            built: false,
            memory,
            build_input: Some(right),
        }
    }

    pub(crate) fn with_left_aliases(mut self, left_aliases: Vec<String>) -> Self {
        self.left_aliases = left_aliases;
        self
    }

    pub(crate) fn with_right_aliases(mut self, right_aliases: Vec<String>) -> Self {
        self.right_aliases = right_aliases;
        self
    }

    pub(crate) fn build_eagerly(&mut self) -> StreamResult<()> {
        if !self.built {
            self.build()?;
        }
        Ok(())
    }

    fn build(&mut self) -> StreamResult<()> {
        let mut build_stream = self.build_input.take().unwrap();
        let mut first_record = true;

        while let Some(record) = build_stream.next()? {
            if first_record {
                self.right_field_names = record.to_variables().keys().cloned().collect();
                first_record = false;
            }

            // Check for NULL/Missing keys — skip them (NULL != NULL in SQL)
            let has_null_key = self.right_key_fields.iter().any(|field| {
                matches!(
                    join_value(&record, field, &self.right_aliases),
                    Value::Null | Value::Missing
                )
            });
            if has_null_key {
                continue;
            }

            // Approximate memory tracking: count field values
            let record_size: usize = record
                .to_variables()
                .iter()
                .map(|(k, v)| {
                    k.len()
                        + 24
                        + match v {
                            Value::String(s) => s.len() + 24,
                            Value::Int(_) => 8,
                            Value::Float(_) => 8,
                            Value::Boolean(_) => 1,
                            _ => 24,
                        }
                })
                .sum();
            // 80 bytes approximates LinkedHashMap/hash-index entry overhead.
            self.memory.add(record_size.saturating_add(80))?;

            let key = extract_key_with_aliases(&record, &self.right_key_fields, &self.right_aliases);
            let idx = self.build_records.len() as u32;
            self.build_records.push(record);
            self.hash_table.entry(key).or_default().push(idx);
        }

        self.built = true;
        Ok(())
    }

    fn null_padded_right_record(&self) -> Record {
        let mut variables = Variables::default();
        for name in &self.right_field_names {
            variables.insert(name.clone(), Value::Null);
        }
        Record::new_with_variables(variables)
    }

    fn merge_records(&self, left: &Record, right: &Record) -> Record {
        if self.join_type == LogicalJoinType::Right {
            let mut variables = right.merge(left).into_variables();
            restore_left_scopes(&mut variables, right, &self.right_key_fields, &self.right_aliases);
            Record::new_with_variables(variables)
        } else {
            let mut variables = left.merge(right).into_variables();
            restore_left_scopes(&mut variables, left, &self.left_key_fields, &self.left_aliases);
            Record::new_with_variables(variables)
        }
    }

    fn residual_variables(&self, left: &Record, right: &Record) -> Variables {
        let mut variables = if self.join_type == LogicalJoinType::Right {
            let mut v = right.merge(left).into_variables();
            restore_left_scopes(&mut v, right, &self.right_key_fields, &self.right_aliases);
            v
        } else {
            let mut v = left.merge(right).into_variables();
            restore_left_scopes(&mut v, left, &self.left_key_fields, &self.left_aliases);
            v
        };
        add_join_scopes(&mut variables, left, &self.left_key_fields, &self.left_aliases);
        add_join_scopes(&mut variables, right, &self.right_key_fields, &self.right_aliases);
        variables
    }
}

fn join_value(record: &Record, path: &ast::PathExpr, known_aliases: &[String]) -> Value {
    let value = record.get(path);
    if value == Value::Missing && path.path_segments.len() > 1 {
        if let Some(PathSegment::AttrName(scope)) = path.path_segments.first() {
            // A qualified table alias (`b.k`) must stay `Missing` when `b` is unmatched (`Null`),
            // came from an empty outer-join side, or simply lacks `k` — never strip `b.` to read
            // another table's bare `k` (`Join.scopedJoin_preserves_left_alias`).
            if known_aliases.iter().any(|a| a == scope) || record.to_variables().contains_key(scope) {
                return Value::Missing;
            }
        }
        record.get(&ast::PathExpr::new(path.path_segments[1..].to_vec()))
    } else {
        value
    }
}

/// Preserve every left-side table alias scope object (or unmatched outer-join `Null` marker) when
/// a right-side bare field (or NULL-padded unmatched record) happens to share the same name as a
/// left table's alias (including earlier tables in multi-way joins).
fn restore_left_scopes(
    variables: &mut Variables,
    left: &Record,
    key_fields: &[ast::PathExpr],
    left_aliases: &[String],
) {
    for scope in left_aliases {
        if let Some(val @ (Value::Object(_) | Value::Null)) = left.to_variables().get(scope) {
            variables.insert(scope.clone(), val.clone());
        }
    }
    for path in key_fields {
        let [PathSegment::AttrName(scope), ..] = path.path_segments.as_slice() else {
            continue;
        };
        if path.path_segments.len() > 1 {
            if let Some(val @ (Value::Object(_) | Value::Null)) = left.to_variables().get(scope) {
                variables.insert(scope.clone(), val.clone());
            }
        }
    }
}

fn add_join_scopes(variables: &mut Variables, record: &Record, key_fields: &[ast::PathExpr], known_aliases: &[String]) {
    for path in key_fields {
        let [PathSegment::AttrName(scope), ..] = path.path_segments.as_slice() else {
            continue;
        };
        if path.path_segments.len() > 1 && !variables.contains_key(scope) && !known_aliases.iter().any(|a| a == scope) {
            variables.insert(scope.clone(), Value::Object(Box::new(record.to_variables().clone())));
        }
    }
}

impl RecordStream for HashJoinStream {
    fn plan_children(&self) -> Vec<crate::execution::plan_trace::PlanChild<'_>> {
        vec![crate::execution::plan_trace::PlanChild::Row(self.left.as_ref())]
    }

    fn next(&mut self) -> StreamResult<Option<Record>> {
        if !self.built {
            self.build()?;
        }

        loop {
            // If we have pending matches from a previous probe, yield them
            if let Some(left) = self.current_left.as_ref() {
                if self.match_index < self.current_match_indices.len() {
                    let right_idx = self.current_match_indices[self.match_index] as usize;
                    self.match_index += 1;
                    let right = &self.build_records[right_idx];
                    let merged = self.merge_records(left, right);

                    // Apply residual filter if present
                    if let Some(ref residual) = self.residual {
                        let vars = self.residual_variables(left, right);
                        let predicate = residual.evaluate(&vars, &self.registry)?;
                        if predicate != Some(true) {
                            continue;
                        }
                    }

                    self.matched = true;
                    return Ok(Some(merged));
                }
            }

            // Finished scanning matches for current left row
            if self.current_left.is_some() && !self.matched {
                // LEFT / swapped RIGHT JOIN: emit NULL-padded right side for unmatched probe row
                if matches!(self.join_type, LogicalJoinType::Left | LogicalJoinType::Right) {
                    let left = self.current_left.take().unwrap();
                    let null_right = self.null_padded_right_record();
                    return Ok(Some(self.merge_records(&left, &null_right)));
                }
                // INNER JOIN: just move on to next left row
            }

            // Get next left row
            match self.left.next()? {
                Some(left_record) => {
                    // Check for NULL/Missing keys on probe side
                    let has_null_key = self.left_key_fields.iter().any(|field| {
                        matches!(
                            join_value(&left_record, field, &self.left_aliases),
                            Value::Null | Value::Missing
                        )
                    });

                    if has_null_key {
                        // NULL keys never match
                        if matches!(self.join_type, LogicalJoinType::Left | LogicalJoinType::Right) {
                            let null_right = self.null_padded_right_record();
                            return Ok(Some(self.merge_records(&left_record, &null_right)));
                        }
                        // INNER: skip this row entirely
                        continue;
                    }

                    let key = extract_key_with_aliases(&left_record, &self.left_key_fields, &self.left_aliases);
                    // Copy only the small index vec, not the full Records
                    self.current_match_indices = self.hash_table.get(&key).cloned().unwrap_or_else(SmallVec::new);
                    self.current_left = Some(left_record);
                    self.match_index = 0;
                    self.matched = false;
                }
                None => return Ok(None),
            }
        }
    }

    fn close(&self) {
        self.left.close();
    }
}

type RowRightStreamFactory = Box<dyn FnOnce() -> StreamResult<Box<dyn RecordStream>>>;

pub(crate) struct UnionStream {
    left: Box<dyn RecordStream>,
    right_factory: Option<RowRightStreamFactory>,
    right: Option<Box<dyn RecordStream>>,
    left_exhausted: bool,
}

impl UnionStream {
    pub(crate) fn new_lazy(left: Box<dyn RecordStream>, make_right: RowRightStreamFactory) -> Self {
        UnionStream {
            left,
            right_factory: Some(make_right),
            right: None,
            left_exhausted: false,
        }
    }
}

impl RecordStream for UnionStream {
    fn plan_children(&self) -> Vec<crate::execution::plan_trace::PlanChild<'_>> {
        std::iter::once(crate::execution::plan_trace::PlanChild::Row(self.left.as_ref()))
            .chain(self.right.as_deref().map(crate::execution::plan_trace::PlanChild::Row))
            .collect()
    }

    fn next(&mut self) -> StreamResult<Option<Record>> {
        if !self.left_exhausted {
            if let Some(record) = self.left.next()? {
                return Ok(Some(record));
            }
            self.left.close();
            self.left_exhausted = true;
        }
        if self.right.is_none() {
            if let Some(factory) = self.right_factory.take() {
                self.right = Some(factory()?);
            } else {
                return Ok(None);
            }
        }
        self.right.as_mut().expect("right stream initialized").next()
    }

    fn close(&self) {
        self.left.close();
        if let Some(right) = &self.right {
            right.close();
        }
    }
}

pub(crate) type SetOpRightBag = std::collections::HashMap<Vec<(VariableName, Value)>, usize>;

pub(crate) fn build_setop_right_set(
    mut right: Box<dyn RecordStream>,
    memory: &crate::execution::memory::MemoryTracker,
) -> StreamResult<SetOpRightBag> {
    let mut right_set = std::collections::HashMap::new();
    while let Some(record) = right.next()? {
        let key = record.to_tuples();
        if !right_set.contains_key(&key) {
            memory.add(crate::execution::memory::estimate_record(&record).saturating_add(32))?;
        }
        *right_set.entry(key).or_insert(0) += 1;
    }
    right.close();
    Ok(right_set)
}

pub(crate) struct IntersectStream {
    left: Box<dyn RecordStream>,
    right_set: SetOpRightBag,
    all: bool,
}

impl IntersectStream {
    pub(crate) fn from_right_set(left: Box<dyn RecordStream>, right_set: SetOpRightBag, all: bool) -> Self {
        IntersectStream { left, right_set, all }
    }
}

impl RecordStream for IntersectStream {
    fn plan_children(&self) -> Vec<crate::execution::plan_trace::PlanChild<'_>> {
        vec![crate::execution::plan_trace::PlanChild::Row(self.left.as_ref())]
    }

    fn next(&mut self) -> StreamResult<Option<Record>> {
        while let Some(record) = self.left.next()? {
            let key = record.to_tuples();
            if let Some(count) = self.right_set.get_mut(&key) {
                if *count > 0 {
                    if self.all {
                        *count -= 1;
                    } else {
                        self.right_set.remove(&key);
                    }
                    return Ok(Some(record));
                }
            }
        }
        Ok(None)
    }

    fn close(&self) {
        self.left.close();
    }
}

pub(crate) struct ExceptStream {
    left: Box<dyn RecordStream>,
    right_set: SetOpRightBag,
    all: bool,
}

impl ExceptStream {
    pub(crate) fn from_right_set(left: Box<dyn RecordStream>, right_set: SetOpRightBag, all: bool) -> Self {
        ExceptStream { left, right_set, all }
    }
}

impl RecordStream for ExceptStream {
    fn plan_children(&self) -> Vec<crate::execution::plan_trace::PlanChild<'_>> {
        vec![crate::execution::plan_trace::PlanChild::Row(self.left.as_ref())]
    }

    fn next(&mut self) -> StreamResult<Option<Record>> {
        while let Some(record) = self.left.next()? {
            let key = record.to_tuples();
            if self.all {
                if let Some(count) = self.right_set.get_mut(&key) {
                    if *count > 0 {
                        *count -= 1;
                        continue;
                    }
                }
                return Ok(Some(record));
            } else {
                if !self.right_set.contains_key(&key) {
                    return Ok(Some(record));
                }
            }
        }
        Ok(None)
    }

    fn close(&self) {
        self.left.close();
    }
}

pub(crate) struct DistinctStream {
    source: Box<dyn RecordStream>,
    seen: std::collections::HashSet<Vec<(VariableName, Value)>>,
    memory: crate::execution::memory::MemoryTracker,
}

impl DistinctStream {
    #[cfg(test)]
    pub(crate) fn new(source: Box<dyn RecordStream>, max_memory: Option<usize>) -> Self {
        Self::new_with_memory_tracker(source, crate::execution::memory::MemoryTracker::new(max_memory))
    }

    pub(crate) fn new_with_memory_tracker(
        source: Box<dyn RecordStream>,
        memory: crate::execution::memory::MemoryTracker,
    ) -> Self {
        DistinctStream {
            source,
            seen: std::collections::HashSet::new(),
            memory,
        }
    }
}

impl RecordStream for DistinctStream {
    fn plan_children(&self) -> Vec<crate::execution::plan_trace::PlanChild<'_>> {
        vec![crate::execution::plan_trace::PlanChild::Row(self.source.as_ref())]
    }

    fn next(&mut self) -> StreamResult<Option<Record>> {
        while let Some(record) = self.source.next()? {
            let key = record.to_tuples();
            if self.seen.insert(key) {
                self.memory
                    .add(crate::execution::memory::estimate_record(&record).saturating_add(32))?;
                return Ok(Some(record));
            }
        }
        Ok(None)
    }

    fn close(&self) {
        self.source.close();
    }
}

#[cfg(test)]
#[path = "stream_tests.rs"]
mod tests;
