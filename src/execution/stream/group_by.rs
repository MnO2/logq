//! Row-oriented `GROUP BY` and global aggregate operator.

use super::{Record, RecordStream};
use crate::common;
use crate::common::types::{Tuple, Value, VariableName, Variables};
use crate::execution::types::{AggregateDef, EvalEnv, ExtractionStrategy, GroupState, NamedAggregate, StreamResult};
use crate::functions::FunctionRegistry;
use crate::syntax::ast;
use hashbrown::HashMap;
use std::sync::Arc;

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
    reservation: crate::execution::memory::MemoryReservation,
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
            reservation: crate::execution::memory::MemoryReservation::new(memory),
        }
    }
}

impl RecordStream for GroupByStream {
    fn plan_children(&self) -> Vec<crate::execution::plan_trace::PlanChild<'_>> {
        vec![crate::execution::plan_trace::PlanChild::Row(self.source.as_ref())]
    }

    fn next(&mut self) -> StreamResult<Option<Record>> {
        if self.group_iterator.is_none() {
            // Keyed by canonical `group_key::encode_value` bytes so PartiQL §11.1.1 grouping
            // equality (NULL/MISSING unified, Int/Float unified, nested objects/arrays) matches
            // `BatchGroupByOperator` and `Lean` exactly. Each entry stores `(first_pos, rep_key, state)`.
            let mut groups: HashMap<Vec<u8>, (usize, Option<Tuple>, GroupState)> = HashMap::new();
            let mut key_bytes = Vec::new();
            let has_scope = !self.variables.is_empty();
            while let Some(record) = self.source.next()? {
                let variables = record.to_variables();
                let scope: Option<&Variables> = if has_scope { Some(&self.variables) } else { None };
                let env = EvalEnv::new(variables, record.scopes(), scope).with_bare_scopes(record.allows_bare_scopes());

                key_bytes.clear();
                let key = if self.keys.is_empty() {
                    None
                } else {
                    let coerced: Tuple = record
                        .get_many(&self.keys)
                        .into_iter()
                        .map(crate::execution::group_key::coerce_missing_to_null)
                        .collect();
                    for val in &coerced {
                        crate::execution::group_key::encode_value(val, &mut key_bytes);
                    }
                    Some(coerced)
                };

                if !groups.contains_key(&key_bytes) {
                    let key_size = key
                        .as_deref()
                        .map(crate::execution::memory::estimate_values)
                        .unwrap_or(0);
                    self.reservation.add(
                        128usize
                            .saturating_add(key_size)
                            .saturating_add(self.aggregate_defs.len().saturating_mul(64)),
                    )?;
                }

                let missing = Value::Missing;
                let position = groups.len();
                let (_, _, state) = groups
                    .entry_ref(&key_bytes)
                    .or_insert_with(|| (position, key, GroupState::new(&self.aggregate_defs)));
                let charge_enabled = self.reservation.is_enabled();
                for (i, def) in self.aggregate_defs.iter().enumerate() {
                    let before = if charge_enabled {
                        crate::execution::batch_groupby::estimate_accumulator(&state.accumulators[i])
                    } else {
                        0
                    };
                    match &def.extraction {
                        ExtractionStrategy::Expression(expr) => {
                            let val = expr.expression_value_in_env(env, &self.registry)?;
                            state.accumulators[i].accumulate(&val)?;
                        }
                        ExtractionStrategy::ColumnLookup(col_name) => {
                            let val = common::types::scoped_get_env(variables, record.bare_scopes(), scope, col_name)
                                .unwrap_or(&missing);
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
                            self.reservation.add(after - before)?;
                        }
                    }
                }
            }

            // Empty-input global aggregate: emit one row with defaults
            if groups.is_empty() && self.keys.is_empty() {
                let state = GroupState::new(&self.aggregate_defs);
                groups.insert(Vec::new(), (0, None, state));
            }

            // Hash order varies from run to run; emit groups in order of first occurrence.
            let mut ordered: Vec<_> = groups.into_values().collect();
            ordered.sort_unstable_by_key(|(position, _, _)| *position);

            let mut fields: Vec<VariableName> = Vec::with_capacity(self.keys.len() + self.aggregate_defs.len());
            if !self.keys.is_empty() {
                for (position_idx, k) in self.keys.iter().enumerate() {
                    match k.path_segments.last().unwrap() {
                        ast::PathSegment::AttrName(s) => fields.push(s.clone()),
                        ast::PathSegment::ArrayIndex(_, _)
                        | ast::PathSegment::Wildcard
                        | ast::PathSegment::WildcardAttr
                        | ast::PathSegment::Hidden(_) => fields.push(common::unnamed_column(position_idx)),
                    }
                }
            }
            for def in &self.aggregate_defs {
                if let Some(ref field_name) = def.name {
                    fields.push(field_name.clone());
                } else {
                    fields.push(common::unnamed_column(fields.len()));
                }
            }

            let mut records: Vec<Record> = Vec::with_capacity(ordered.len());
            for (_, key, mut state) in ordered {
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

        let next = self.group_iterator.as_mut().unwrap().next();
        if next.is_none() {
            self.reservation.resize(0)?;
        }
        Ok(next)
    }

    fn close(&self) {
        self.source.close();
    }
}
