//! Row execution: [`Record`] and the pull-based [`RecordStream`] operators (scan, filter,
//! map, limit, distinct, grouping, joins, set operations). Records preserve insertion order;
//! LIMIT stops pulling as soon as it has its rows.

mod group_by;
mod join;
mod scan;
mod setop;

pub use group_by::GroupByStream;
pub(crate) use join::{CrossJoinStream, HashJoinStream, LeftJoinStream, RowHashJoinSpec};
#[cfg(test)]
pub(crate) use join::{JoinKey, extract_key};
pub use scan::{FilterStream, LimitStream, MapStream, OffsetStream};
pub(crate) use scan::{ProjectionStream, UnnestStream};
pub(crate) use setop::{DistinctStream, ExceptStream, IntersectStream, UnionStream, build_setop_right_set};

use super::datasource::RecordRead;
use super::types::{EvalEnv, StreamResult};
use crate::common;
use crate::common::types::{SlotGroupId, Value, VariableName, Variables};
use crate::syntax::ast;
use linked_hash_map::LinkedHashMap;
use std::collections::VecDeque;

#[derive(Debug, PartialEq, Eq, Clone)]
pub struct Record {
    variables: LinkedHashMap<String, Value>,
    /// Table alias scopes (`FROM it AS x`, `FROM a JOIN b`) stored separately from
    /// row attributes so `SELECT *`, `DISTINCT`, set operations, and output writers
    /// never emit alias wrapper objects or overwrite real fields sharing an alias name.
    scopes: Option<Box<Variables>>,
    /// Whether bare identifiers may fall back to `scopes` when absent from `variables`.
    /// Canonicalized to `true` whenever `scopes` is `None`.
    allow_bare_scopes: bool,
    /// Out-of-band identity of planner-synthesized internal set-operation slots carried by this
    /// record (`None` for all user-data records and finalized outputs).
    slot_group: Option<SlotGroupId>,
    /// Out-of-band planner-synthesized hidden values (e.g. dynamic `ORDER BY` sort expressions)
    /// kept completely separate from user `variables` so arbitrary JSON keys (including `\u0000`)
    /// are never overwritten or stripped.
    hidden: Option<Box<Variables>>,
}

impl Record {
    pub fn new(field_names: &[VariableName], data: Vec<Value>) -> Self {
        let mut variables = LinkedHashMap::with_capacity(field_names.len());
        for (i, v) in data.into_iter().enumerate() {
            variables.insert(field_names[i].clone(), v);
        }

        Record {
            variables,
            scopes: None,
            allow_bare_scopes: true,
            slot_group: None,
            hidden: None,
        }
    }

    pub(crate) fn new_with_variables(variables: Variables) -> Self {
        Record {
            variables,
            scopes: None,
            allow_bare_scopes: true,
            slot_group: None,
            hidden: None,
        }
    }

    pub(crate) fn new_with_variables_and_scopes(variables: Variables, scopes: Option<Box<Variables>>) -> Self {
        Record {
            variables,
            scopes,
            allow_bare_scopes: true,
            slot_group: None,
            hidden: None,
        }
    }

    #[inline]
    pub(crate) fn slot_group(&self) -> Option<SlotGroupId> {
        self.slot_group
    }

    #[inline]
    pub(crate) fn with_slot_group(mut self, slot_group: Option<SlotGroupId>) -> Self {
        self.slot_group = slot_group;
        self
    }

    #[inline]
    pub(crate) fn hidden(&self) -> Option<&Variables> {
        self.hidden.as_deref()
    }

    #[inline]
    pub(crate) fn into_hidden(self) -> Option<Box<Variables>> {
        self.hidden
    }

    #[inline]
    pub(crate) fn with_hidden(mut self, hidden: Option<Box<Variables>>) -> Self {
        self.hidden = hidden.filter(|h| !h.is_empty());
        self
    }

    #[inline]
    pub(crate) fn drop_hidden(mut self, names: &[String]) -> Self {
        if let Some(ref mut h) = self.hidden {
            for name in names {
                h.remove(name);
            }
            if h.is_empty() {
                self.hidden = None;
            }
        }
        self
    }

    pub(crate) fn into_variables(self) -> Variables {
        self.variables
    }

    pub(crate) fn into_parts(self) -> (Variables, Option<Box<Variables>>) {
        (self.variables, self.scopes)
    }

    pub(crate) fn into_bare_parts(self) -> (Variables, Option<Box<Variables>>) {
        (self.variables, self.allow_bare_scopes.then_some(self.scopes).flatten())
    }

    #[inline]
    pub(crate) fn scopes(&self) -> Option<&Variables> {
        self.scopes.as_deref()
    }

    #[inline]
    pub(crate) fn allows_bare_scopes(&self) -> bool {
        self.allow_bare_scopes
    }

    #[inline]
    pub(crate) fn bare_scopes(&self) -> Option<&Variables> {
        if self.allow_bare_scopes {
            self.scopes.as_deref()
        } else {
            None
        }
    }

    #[inline]
    pub(crate) fn with_bare_scopes(mut self, allow: bool) -> Self {
        self.allow_bare_scopes = self.scopes.is_none() || allow;
        self
    }

    #[inline]
    pub(crate) fn without_scopes(mut self) -> Self {
        self.scopes = None;
        self.allow_bare_scopes = true;
        self
    }

    pub(crate) fn get(&self, field_name: &ast::PathExpr) -> Value {
        common::types::get_value_by_path_expr_full(
            field_name,
            0,
            &self.variables,
            self.scopes(),
            self.bare_scopes(),
            None,
            self.hidden(),
        )
    }

    /// Get a reference to a value for a single-segment path. Returns None for
    /// multi-segment paths or missing values (caller must fall back to get()).
    #[inline]
    pub(crate) fn get_ref(&self, field_name: &ast::PathExpr) -> Option<&Value> {
        if field_name.path_segments.len() == 1 {
            match &field_name.path_segments[0] {
                ast::PathSegment::AttrName(name) => {
                    return common::types::scoped_get_env(&self.variables, self.bare_scopes(), None, name);
                }
                ast::PathSegment::Hidden(name) => {
                    return self.hidden.as_deref().and_then(|h| h.get(name));
                }
                _ => {}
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
        let mut table_scopes: Option<Variables> = None;
        let mut allow_bare = false;
        for binding in bindings.iter() {
            if binding.path_expr.path_segments.is_empty() && binding.preserve_source {
                table_scopes
                    .get_or_insert_with(Variables::default)
                    .insert(binding.name.clone(), Value::Object(Box::new(self.variables.clone())));
                allow_bare |= binding.allow_bare_alias;
            } else {
                let val = if binding.path_expr.path_segments.is_empty() {
                    Value::Object(Box::new(self.variables.clone()))
                } else {
                    common::types::get_value_by_path_expr_full(
                        &binding.path_expr,
                        0,
                        &self.variables,
                        self.scopes(),
                        self.bare_scopes(),
                        None,
                        None,
                    )
                };
                self.variables.insert(binding.name.clone(), val);
            }
        }
        if let Some(scopes) = table_scopes {
            self.scopes = Some(Box::new(scopes));
            self.allow_bare_scopes = allow_bare;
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
            let v = self.get(name);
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

    pub(crate) fn merge(&self, other: &Record) -> Record {
        let mut variables = self.variables.clone();
        for (k, v) in other.variables.iter() {
            variables.insert(k.clone(), v.clone());
        }
        let scopes = Self::merge_scopes(&self.scopes, &other.scopes);
        let allow_bare_scopes = self.merges_bare_scopes(other);
        Record {
            variables,
            scopes,
            allow_bare_scopes,
            slot_group: None,
            hidden: None,
        }
    }

    /// Merge a preserved outer-join row (`self`) with a NULL-padded unmatched row (`null_other`):
    /// non-`Missing` fields already present in `self` are preserved instead of overwritten by
    /// synthetic `NULL` padding, while fields absent from `self` receive `null_other`'s `NULL`s.
    pub(crate) fn merge_unmatched(&self, null_other: &Record) -> Record {
        let mut variables = self.variables.clone();
        for (k, v) in null_other.variables.iter() {
            if matches!(variables.get(k), None | Some(Value::Missing)) {
                variables.insert(k.clone(), v.clone());
            }
        }
        let scopes = Self::merge_scopes(&self.scopes, &null_other.scopes);
        let allow_bare_scopes = self.merges_bare_scopes(null_other);
        Record {
            variables,
            scopes,
            allow_bare_scopes,
            slot_group: None,
            hidden: None,
        }
    }

    /// Whether this row merged with `other` lets a bare name mean a table.
    #[inline]
    fn merges_bare_scopes(&self, other: &Record) -> bool {
        (self.scopes.is_none() || self.allow_bare_scopes) && (other.scopes.is_none() || other.allow_bare_scopes)
    }

    /// What an expression over this row merged with `other` reads, without merging the two.
    #[inline]
    pub(crate) fn pair_env<'a>(&'a self, other: &'a Record, outer_scope: Option<&'a Variables>) -> EvalEnv<'a> {
        EvalEnv::of_pair(self, other, outer_scope).with_bare_scopes(self.merges_bare_scopes(other))
    }

    fn merge_scopes(left: &Option<Box<Variables>>, right: &Option<Box<Variables>>) -> Option<Box<Variables>> {
        match (left, right) {
            (None, None) => None,
            (Some(s), None) => Some(s.clone()),
            (None, Some(o)) => Some(o.clone()),
            (Some(s), Some(o)) => {
                let mut merged = (**s).clone();
                for (k, v) in o.iter() {
                    merged.insert(k.clone(), v.clone());
                }
                Some(Box::new(merged))
            }
        }
    }

    pub(crate) fn value_to_csv_field(val: &Value) -> String {
        match val {
            Value::String(s) => s.to_string(),
            Value::Int(i) => i.to_string(),
            Value::Float(f) => {
                let mut buf = String::new();
                crate::app::write_compact_float(f.into_inner(), &mut buf);
                buf
            }
            Value::Boolean(b) => b.to_string(),
            Value::Null | Value::Missing => String::new(),
            Value::DateTime(dt) => dt.to_string(),
            Value::HttpRequest(request) => request.to_string(),
            Value::Host(host) => host.to_string(),
            Value::Object(_) | Value::Array(_) => {
                serde_json::to_string(&crate::app::JsonValue(val)).unwrap_or_default()
            }
        }
    }

    pub(crate) fn to_csv_record(&self) -> Vec<String> {
        self.variables.values().map(Self::value_to_csv_field).collect()
    }

    pub(crate) fn to_csv_record_for_columns(&self, columns: &[String]) -> Vec<String> {
        columns
            .iter()
            .map(|col| match self.variables.get(col) {
                Some(val) => Self::value_to_csv_field(val),
                None => String::new(),
            })
            .collect()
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
    /// Returns `true` only when the next `next()` call can complete from already-buffered input
    /// without blocking on an external source (such as an open `stdin` pipe).
    fn has_buffered_input(&self) -> bool {
        false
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

pub(crate) struct LogFileStream {
    pub(crate) reader: Box<dyn RecordRead>,
}

impl LogFileStream {
    pub(crate) fn new(reader: Box<dyn RecordRead>) -> Self {
        LogFileStream { reader }
    }
}

impl RecordStream for LogFileStream {
    fn has_buffered_input(&self) -> bool {
        self.reader.has_buffered_input()
    }

    fn next(&mut self) -> StreamResult<Option<Record>> {
        if let Some(record) = self.reader.read_record()? {
            Ok(Some(record))
        } else {
            Ok(None)
        }
    }

    fn close(&self) {}
}

#[cfg(test)]
#[path = "../stream_tests.rs"]
mod tests;
