//! Row-oriented `GROUP BY` and global aggregate operator.

use super::{Record, RecordStream};
use crate::common;
use crate::common::types::{Tuple, Value, VariableName, Variables};
use crate::execution::batch::BatchToRowAdapter;
use crate::execution::batch_groupby::{GroupSpillPartitions, SpilledGroupOutputStream, UngroupedSpill};
use crate::execution::group_key::value_is_exact;
use crate::execution::spill::{
    SpillAdmission, SpillSegment, can_spill_hash, choose_hash_partitions, hash_index_soft_limit, spill_row_threshold,
    try_admit_spillable, would_breach_spill_headroom,
};
use crate::execution::types::{
    AggregateDef, EvalEnv, ExtractionStrategy, GroupState, NamedAggregate, StreamError, StreamResult,
};
use crate::functions::FunctionRegistry;
use crate::syntax::ast;
use hashbrown::HashMap;
use std::sync::Arc;

enum GroupByOutput {
    Pending,
    Rows(std::vec::IntoIter<Record>),
    Spilled(BatchToRowAdapter),
}

pub struct GroupByStream {
    keys: Vec<ast::PathExpr>,
    variables: Variables,
    aggregate_defs: Vec<AggregateDef>,
    source: Box<dyn RecordStream>,
    /// The finalized output records in order of first occurrence, as the batch and parallel
    /// pipelines emit them (finalizing all groups up front so an overflow in a later group
    /// raises its error before yielding earlier rows, matching `BatchGroupByOperator` and Lean).
    output: GroupByOutput,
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
            output: GroupByOutput::Pending,
            registry,
            reservation: crate::execution::memory::MemoryReservation::new(memory),
        }
    }

    fn output_fields(&self) -> Vec<VariableName> {
        let mut fields: Vec<VariableName> = Vec::with_capacity(self.keys.len() + self.aggregate_defs.len());
        if !self.keys.is_empty() {
            for (position_idx, k) in self.keys.iter().enumerate() {
                match k.path_segments.last().unwrap() {
                    // A key kept out of band (`GROUP AS`) is a column of the groups like any other.
                    ast::PathSegment::AttrName(s) | ast::PathSegment::Hidden(s) => fields.push(s.clone()),
                    ast::PathSegment::ArrayIndex(_, _)
                    | ast::PathSegment::Wildcard
                    | ast::PathSegment::WildcardAttr => fields.push(common::unnamed_column(position_idx)),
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
        fields
    }

    fn flush_groups(
        groups: &mut HashMap<Vec<u8>, (usize, Option<Tuple>, GroupState)>,
        spill_parts: &mut Option<GroupSpillPartitions>,
        reservation: &mut crate::execution::memory::MemoryReservation,
    ) -> StreamResult<()> {
        if groups.is_empty() {
            return Ok(());
        }
        if spill_parts.is_none() {
            let (num_parts, flush_bytes) = choose_hash_partitions(reservation.tracker_ref().limit());
            *spill_parts = Some(GroupSpillPartitions::new(
                reservation.tracker_ref(),
                num_parts,
                flush_bytes,
                0,
            )?);
        }
        let writer = spill_parts.as_mut().unwrap();
        let mut drained: Vec<_> = groups.drain().collect();
        drained.sort_unstable_by_key(|(_, (pos, _, _))| *pos);
        for (kb, (pos, rep_key, state)) in drained {
            let exact = rep_key
                .as_deref()
                .filter(|vals| vals.iter().any(|v| !value_is_exact(v, true)));
            writer.write_group_with_seq(pos as u64, &kb, exact, &state.accumulators)?;
        }
        reservation.resize(0)?;
        Ok(())
    }

    fn consume(&mut self) -> StreamResult<()> {
        // Keyed by canonical `group_key::encode_value` bytes so PartiQL §11.1.1 grouping
        // equality (NULL/MISSING unified, Int/Float unified, nested objects/arrays) matches
        // `BatchGroupByOperator` and `Lean` exactly. Each entry stores `(first_pos, rep_key, state)`.
        let mut groups: HashMap<Vec<u8>, (usize, Option<Tuple>, GroupState)> = HashMap::new();
        let mut key_bytes = Vec::new();
        let has_scope = !self.variables.is_empty();
        let spill_hook = spill_row_threshold("LOGQ_SPILL_GROUP_ROWS");
        let can_spill = can_spill_hash(self.reservation.tracker_ref(), spill_hook);
        let soft_limit = hash_index_soft_limit(self.reservation.tracker_ref());
        let is_grouped = !self.keys.is_empty();
        let ungrouped_can_spill = !is_grouped && can_spill && UngroupedSpill::applicable(&self.aggregate_defs);
        let mut spill_parts: Option<GroupSpillPartitions> = None;
        let mut ungrouped_spill: Option<UngroupedSpill> = None;
        let mut next_group_seq: usize = 0;

        while let Some(record) = self.source.next()? {
            let variables = record.to_variables();
            let scope: Option<&Variables> = if has_scope { Some(&self.variables) } else { None };
            let env = EvalEnv::new(variables, record.scopes(), scope)
                .with_bare_scopes(record.allows_bare_scopes())
                .with_hidden(record.hidden());

            key_bytes.clear();
            let key = if !is_grouped {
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

            let mut flush_after_row = false;
            if !groups.contains_key(&key_bytes) {
                let key_size = key
                    .as_deref()
                    .map(crate::execution::memory::estimate_values)
                    .unwrap_or(0);
                let entry_bytes = 128usize
                    .saturating_add(key_size)
                    .saturating_add(key_bytes.len())
                    .saturating_add(self.aggregate_defs.len().saturating_mul(64));
                if is_grouped && can_spill {
                    match try_admit_spillable(
                        &mut self.reservation,
                        entry_bytes,
                        groups.len(),
                        spill_hook,
                        true,
                        soft_limit,
                    )? {
                        SpillAdmission::Admitted => {}
                        SpillAdmission::Spill => {
                            if !groups.is_empty() {
                                Self::flush_groups(&mut groups, &mut spill_parts, &mut self.reservation)?;
                            }
                            if self.reservation.add(entry_bytes).is_err()
                                || would_breach_spill_headroom(self.reservation.tracker_ref(), 0)
                            {
                                flush_after_row = true;
                            }
                        }
                    }
                } else {
                    self.reservation.add(entry_bytes)?;
                }
            }

            let missing = Value::Missing;
            let (_, _, state) = groups.entry_ref(&key_bytes).or_insert_with(|| {
                let pos = next_group_seq;
                next_group_seq += 1;
                (pos, key, GroupState::new(&self.aggregate_defs))
            });
            let charge_enabled = self.reservation.is_enabled();
            let mut transition_ungrouped = false;
            for (i, def) in self.aggregate_defs.iter().enumerate() {
                let is_slot_spilled = ungrouped_spill.as_ref().is_some_and(|us| us.is_spilled_slot(i));
                let before = if charge_enabled && !is_slot_spilled {
                    crate::execution::batch_groupby::estimate_accumulator(&state.accumulators[i])
                } else {
                    0
                };
                let failed = |error: StreamError| def.failed(error);
                match &def.extraction {
                    ExtractionStrategy::Expression(expr) => {
                        let val = expr.expression_value_in_env(env, &self.registry)?;
                        if is_slot_spilled {
                            ungrouped_spill.as_mut().unwrap().push_value(i, &val).map_err(failed)?;
                        } else {
                            state.accumulators[i]
                                .accumulate(&val)
                                .map_err(|error| def.failed(error))?;
                        }
                    }
                    ExtractionStrategy::ColumnLookup(col_name) => {
                        let val = record
                            .hidden()
                            .and_then(|hidden| hidden.get(col_name))
                            .or_else(|| common::types::scoped_get_env(variables, record.bare_scopes(), scope, col_name))
                            .unwrap_or(&missing);
                        if is_slot_spilled {
                            ungrouped_spill.as_mut().unwrap().push_value(i, val).map_err(failed)?;
                        } else {
                            state.accumulators[i]
                                .accumulate(val)
                                .map_err(|error| def.failed(error))?;
                        }
                    }
                    ExtractionStrategy::RecordCapture => {
                        let mut captured = Variables::default();
                        for (k, v) in record.to_variables().iter() {
                            if !matches!(v, Value::Missing) {
                                captured.insert(k.clone(), v.clone());
                            }
                        }
                        state.accumulators[i].accumulate(&Value::Object(Box::new(captured)))?;
                    }
                    ExtractionStrategy::None => {
                        state.accumulators[i].accumulate_row()?;
                    }
                }
                if charge_enabled && !is_slot_spilled {
                    let after = crate::execution::batch_groupby::estimate_accumulator(&state.accumulators[i]);
                    if after > before {
                        let delta = after - before;
                        let over_soft = soft_limit.is_some_and(|s| self.reservation.bytes().saturating_add(delta) > s);
                        let headroom_hit = would_breach_spill_headroom(self.reservation.tracker_ref(), delta);
                        if is_grouped && can_spill {
                            if over_soft || headroom_hit || self.reservation.add(delta).is_err() {
                                flush_after_row = true;
                            }
                        } else if ungrouped_can_spill && ungrouped_spill.is_none() {
                            if over_soft || headroom_hit || self.reservation.add(delta).is_err() {
                                transition_ungrouped = true;
                            }
                        } else {
                            self.reservation.add(delta)?;
                        }
                    }
                }
            }
            if ungrouped_can_spill && ungrouped_spill.is_none() {
                if let Some(hook_n) = spill_hook {
                    let items: usize = state
                        .accumulators
                        .iter()
                        .map(crate::execution::batch_groupby::estimate_accumulator)
                        .sum();
                    if items > hook_n.saturating_mul(16) {
                        transition_ungrouped = true;
                    }
                }
            }
            if transition_ungrouped {
                let us =
                    UngroupedSpill::from_accumulators(&mut state.accumulators, self.reservation.tracker_ref().clone())?;
                let remaining: usize = 128usize
                    .saturating_add(self.aggregate_defs.len().saturating_mul(64))
                    .saturating_add(
                        state
                            .accumulators
                            .iter()
                            .map(crate::execution::batch_groupby::estimate_accumulator)
                            .sum::<usize>(),
                    );
                if let Err(StreamError::MemoryBudgetExceeded) = self.reservation.resize(remaining) {
                    self.reservation.resize(0)?;
                }
                ungrouped_spill = Some(us);
            } else if flush_after_row {
                Self::flush_groups(&mut groups, &mut spill_parts, &mut self.reservation)?;
            }
        }

        let fields = self.output_fields();
        if spill_parts.is_some() {
            Self::flush_groups(&mut groups, &mut spill_parts, &mut self.reservation)?;
            let finished = spill_parts.unwrap().finish()?;
            let partition_segments: Vec<Vec<(SpillSegment, u64)>> = finished
                .segments
                .into_iter()
                .map(|seg| seg.into_iter().map(|s| (s, 0)).collect())
                .collect();
            let stream = SpilledGroupOutputStream::from_partitions(
                partition_segments,
                fields,
                self.keys.len(),
                self.aggregate_defs.len(),
                self.reservation.tracker_ref().clone(),
            )?;
            self.output = GroupByOutput::Spilled(BatchToRowAdapter::new(Box::new(stream)));
            return Ok(());
        }

        // Empty-input global aggregate: emit one row with defaults
        if groups.is_empty() && !is_grouped {
            let state = GroupState::new(&self.aggregate_defs);
            groups.insert(Vec::new(), (0, None, state));
        }

        if let Some(us) = ungrouped_spill {
            let (_, _, mut state) = groups.into_values().next().expect("single ungrouped state");
            let values = us.finish_values(&mut state.accumulators)?;
            self.reservation.resize(0)?;
            self.output = GroupByOutput::Rows(vec![Record::new(&fields, values)].into_iter());
            return Ok(());
        }

        // Hash order varies from run to run; emit groups in order of first occurrence.
        let mut ordered: Vec<_> = groups.into_values().collect();
        ordered.sort_unstable_by_key(|(position, _, _)| *position);

        let mut records: Vec<Record> = Vec::with_capacity(ordered.len());
        for (_, key, mut state) in ordered {
            let mut values: Vec<Value> = Vec::with_capacity(fields.len());
            if let Some(values_in_key) = key {
                values.extend(values_in_key);
            }
            for acc in state.accumulators.iter_mut().take(self.aggregate_defs.len()) {
                values.push(acc.finalize()?);
            }
            records.push(Record::new(&fields, values));
        }
        self.output = GroupByOutput::Rows(records.into_iter());
        Ok(())
    }
}

impl RecordStream for GroupByStream {
    fn plan_children(&self) -> Vec<crate::execution::plan_trace::PlanChild<'_>> {
        vec![crate::execution::plan_trace::PlanChild::Row(self.source.as_ref())]
    }

    fn next(&mut self) -> StreamResult<Option<Record>> {
        if matches!(self.output, GroupByOutput::Pending) {
            self.consume()?;
        }
        let next = match &mut self.output {
            GroupByOutput::Pending => unreachable!(),
            GroupByOutput::Rows(iter) => iter.next(),
            GroupByOutput::Spilled(adapter) => adapter.next()?,
        };
        if next.is_none() {
            self.reservation.resize(0)?;
        }
        Ok(next)
    }

    fn close(&self) {
        self.source.close();
    }
}
