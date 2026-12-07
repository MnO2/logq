//! Row-oriented join operators (`CrossJoinStream`, `LeftJoinStream`, `HashJoinStream`).

use super::{Record, RecordStream};
use crate::common;
use crate::common::types::{Value, Variables};
use crate::execution::types::{Formula, LogicalJoinType, Node, StreamError, StreamResult};
use crate::functions::FunctionRegistry;
use crate::syntax::ast::{self, PathSegment};
use hashbrown::HashMap;
use smallvec::SmallVec;
use std::sync::Arc;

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
            .map_err(StreamError::Get)?;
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
            .map_err(StreamError::Get)?;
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
