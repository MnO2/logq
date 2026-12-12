//! Streaming row scan, filter, map, projection, limit, and offset operators.

use super::{Record, RecordStream};
use crate::common;
use crate::common::types::{Value, VariableName, Variables};
use crate::execution::types::{EvalEnv, Expression, Formula, Named, StreamResult};
use crate::functions::FunctionRegistry;
use crate::syntax::ast::PathSegment;
use std::sync::Arc;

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
                Named::Expression(_, name_opt) => Some(name_opt.clone().unwrap_or_else(|| common::unnamed_column(idx))),
                Named::Star | Named::StarExcept(_) | Named::QualifiedStar(_) => None,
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
            // Fast path: SELECT * with no extra variables — drop table-alias scopes and pass through
            if self.is_star_only {
                return Ok(Some(record.without_scopes()));
            }

            // Fast path: all expressions are simple variable projections, no merge needed.
            if self.simple_projection {
                // Move values out of the source in SELECT-list order, falling back to table-alias
                // scopes for whole-alias projections (e.g. `SELECT a FROM a JOIN b`).
                let (mut source_vars, mut source_scopes) = record.into_parts();
                let mut out = Variables::with_capacity(self.projection_map.len());
                for (index, (src_field, out_name)) in self.projection_map.iter().enumerate() {
                    let repeated = self.projection_map[index + 1..]
                        .iter()
                        .any(|(source, _)| source == src_field);
                    let v = if repeated {
                        source_vars
                            .get(src_field)
                            .or_else(|| source_scopes.as_deref().and_then(|s| s.get(src_field)))
                            .cloned()
                            .unwrap_or(Value::Missing)
                    } else {
                        source_vars
                            .remove(src_field)
                            .or_else(|| source_scopes.as_deref_mut().and_then(|s| s.remove(src_field)))
                            .unwrap_or(Value::Missing)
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
            let env = EvalEnv::new(record_vars, record.scopes(), scope);

            let mut out = Variables::with_capacity(self.named_list.len());
            let mut synthetic_star_idx = 0usize;
            for (idx, named) in self.named_list.iter().enumerate() {
                match named {
                    Named::Expression(expr, _) => {
                        let name = self.column_names[idx].as_ref().unwrap().clone();
                        let v = expr.expression_value_in_env(env, &self.registry)?;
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
                    Named::QualifiedStar(prefix) => {
                        let target = if let [PathSegment::AttrName(alias)] = prefix.path_segments.as_slice() {
                            if let Some(scoped_val) = record.scopes().and_then(|s| s.get(alias.as_str())) {
                                scoped_val.clone()
                            } else {
                                common::types::get_value_by_path_expr_env(
                                    prefix,
                                    0,
                                    record_vars,
                                    record.scopes(),
                                    scope,
                                )
                            }
                        } else {
                            common::types::get_value_by_path_expr_env(prefix, 0, record_vars, record.scopes(), scope)
                        };
                        match target {
                            Value::Object(fields) => {
                                for (k, v) in fields.iter() {
                                    out.insert(k.clone(), v.clone());
                                }
                            }
                            Value::Null | Value::Missing => {}
                            other => loop {
                                synthetic_star_idx += 1;
                                let candidate = format!("_{synthetic_star_idx}");
                                let collides_static = self
                                    .column_names
                                    .iter()
                                    .any(|name_opt| name_opt.as_deref() == Some(candidate.as_str()));
                                if !collides_static && !out.contains_key(&candidate) {
                                    out.insert(candidate, other);
                                    break;
                                }
                            },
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
            let env = EvalEnv::new(vars, record.scopes(), scope);
            let passed = match &self.formula {
                Some(formula) => formula.evaluate_in_env(env, &self.registry)? == Some(true),
                None => {
                    let mut passed = true;
                    for conjunct in &self.conjuncts {
                        match conjunct.evaluate_in_env(env, &self.registry)? {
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

                    let key_value_pairs: Vec<(String, Value)> = projected_record
                        .to_variables()
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect();

                    if key_value_pairs.is_empty() {
                        continue;
                    }

                    let mut produced_records: Vec<Record> = vec![];
                    let mut results: Vec<Vec<Value>> = vec![vec![]];
                    let mut keys: Vec<String> = vec![];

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
                                let mut new_results = Vec::with_capacity(results.len().saturating_mul(a.len()));
                                for (i, e) in a.iter().enumerate() {
                                    for row in results.iter() {
                                        let mut extended = row.clone();
                                        extended.push(e.clone());

                                        if push_idx {
                                            extended.push(Value::Int(i as i64));
                                        }

                                        new_results.push(extended);
                                    }
                                }

                                results = new_results;
                            }
                            _ => {
                                for row in results.iter_mut() {
                                    row.push(v.clone());

                                    if push_idx {
                                        row.push(Value::Missing);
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
                        continue;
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

    fn close(&self) {
        self.source.close();
    }
}

/// Lateral unnest stream (`FROM t AS x, x.arr AS a [AT idx]` / `LEFT/INNER JOIN x.arr AS a ON ...`).
///
/// For each incoming record from `source`, evaluates `path` against that record and emits one
/// augmented record per element of the array (or one singleton record for a non-null scalar/object,
/// matching PartiQL collection coercion). Empty arrays, `NULL`, and `MISSING` yield 0 rows for
/// inner/comma unnest and 1 `NULL`-padded row when `left_outer` is true (including when an `ON`
/// condition rejects every element).
pub(crate) struct UnnestStream {
    source: Box<dyn RecordStream>,
    path: crate::syntax::ast::PathExpr,
    alias: String,
    idx_name: Option<String>,
    left_outer: bool,
    condition: Option<Formula>,
    variables: Variables,
    registry: Arc<FunctionRegistry>,
    pending: std::collections::VecDeque<Record>,
}

impl UnnestStream {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        source: Box<dyn RecordStream>,
        path: crate::syntax::ast::PathExpr,
        alias: String,
        idx_name: Option<String>,
        left_outer: bool,
        condition: Option<Formula>,
        variables: Variables,
        registry: Arc<FunctionRegistry>,
    ) -> Self {
        Self {
            source,
            path,
            alias,
            idx_name,
            left_outer,
            condition: condition.map(|f| f.fold_constants()),
            variables,
            registry,
            pending: std::collections::VecDeque::new(),
        }
    }

    fn augment(&self, base: &Record, elem: Value, idx_val: Value) -> Record {
        let mut vars = base.to_variables().clone();
        vars.insert(self.alias.clone(), elem.clone());
        if let Some(ref idx_name) = self.idx_name {
            vars.insert(idx_name.clone(), idx_val);
        }
        let mut scopes = base.scopes().cloned().unwrap_or_default();
        scopes.insert(self.alias.clone(), elem);
        Record::new_with_variables_and_scopes(vars, Some(Box::new(scopes)))
    }
}

impl RecordStream for UnnestStream {
    fn plan_children(&self) -> Vec<crate::execution::plan_trace::PlanChild<'_>> {
        vec![crate::execution::plan_trace::PlanChild::Row(self.source.as_ref())]
    }

    fn next(&mut self) -> StreamResult<Option<Record>> {
        loop {
            if let Some(rec) = self.pending.pop_front() {
                return Ok(Some(rec));
            }
            let Some(record) = self.source.next()? else {
                return Ok(None);
            };
            let outer_scope = if self.variables.is_empty() {
                None
            } else {
                Some(&self.variables)
            };
            let val = common::types::get_value_by_path_expr_env(
                &self.path,
                0,
                record.to_variables(),
                record.scopes(),
                outer_scope,
            );
            let candidates: Vec<(Value, Value)> = match val {
                Value::Array(items) => items
                    .into_iter()
                    .enumerate()
                    .map(|(i, e)| (e, Value::Int(i as i64)))
                    .collect(),
                Value::Null | Value::Missing => Vec::new(),
                other => vec![(other, Value::Missing)],
            };
            let mut matched_any = false;
            for (elem, idx_val) in candidates {
                let candidate = self.augment(&record, elem, idx_val);
                let keep = if let Some(ref cond) = self.condition {
                    let env = EvalEnv::new(candidate.to_variables(), candidate.scopes(), outer_scope);
                    cond.evaluate_in_env(env, &self.registry)? == Some(true)
                } else {
                    true
                };
                if keep {
                    matched_any = true;
                    self.pending.push_back(candidate);
                }
            }
            if !matched_any && self.left_outer {
                self.pending.push_back(self.augment(&record, Value::Null, Value::Null));
            }
        }
    }

    fn close(&self) {
        self.source.close();
    }
}
