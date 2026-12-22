//! Row-oriented join operators (`CrossJoinStream`, `LeftJoinStream`, `HashJoinStream`).

use super::{Record, RecordStream};
use crate::common;
use crate::common::types::{Value, Variables};
use crate::execution::batch::value_type_mask::ValueSummary;
use crate::execution::grace_join::{
    GraceBackend, GraceDrain, GraceErrorState, RightRepartition, execute_grace_partitions,
};
use crate::execution::memory::{MemoryReservation, MemoryTracker, estimate_record};
use crate::execution::plan_trace::{CapturedPlan, PlanChild, join_plan_children};
use crate::execution::sort_spill::{SpillRow, SpilledRuns};
use crate::execution::spill::{
    MIN_HASH_SPILL_BUDGET, MIN_SPILL_HEADROOM, PartitionedSpillWriter, SpillBlockReader, SpillBlockWriter,
    SpillSegment, choose_hash_partitions, hash_index_soft_limit, partition_hash, put_bytes, spill_io_error,
    spill_row_threshold,
};
use crate::execution::types::{
    EvalEnv, Formula, LogicalJoinType, Node, Relation, StreamError, StreamResult, collect_formula_var_paths,
    formula_error_free_with_summaries, hash_join_needs_absent_key_check,
};
use crate::functions::FunctionRegistry;
use crate::syntax::ast::{self, PathSegment};
use hashbrown::HashMap;
use smallvec::SmallVec;
use std::collections::VecDeque;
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

/// The rows that a conjunct of a join's condition reads.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Reads {
    Probe,
    Build,
    Pair,
}

struct PairConjunct {
    formula: Formula,
    /// The tables whose columns it reads, if it reads nothing else and calls no volatile function.
    tables: Option<Vec<String>>,
    /// Whether every build row has all of these tables, and whether none has any.
    in_every_build_row: bool,
    in_no_build_row: bool,
    /// What it reads beside the current probe row, and its answers so far.
    reads: Reads,
    probe_answer: Option<Option<bool>>,
    /// A byte for each build row, which is charged with far more.
    build_answers: Vec<Option<Option<bool>>>,
}

/// What a [`PairFilter`] says about a pair of rows.
enum Verdict {
    Passes,
    Fails,
    /// The probe row fails beside every build row.
    ProbeRowFails,
}

/// The condition of a nested loop join: `ON`, or the `WHERE` above a cross join.
///
/// A pair is tested before its rows are merged: a merged row is a copy of both, and most pairs do
/// not match. A conjunct that reads one of the rows only has the same answer in each of its pairs,
/// so it is evaluated once for the row. The planner cannot filter the input with it if it can fail
/// (`a.v > 3`), but here nothing moves: every pair takes the conjuncts in written order, as
/// [`FilterStream`](super::FilterStream) does, with the same first error.
struct PairFilter {
    conjuncts: Vec<PairConjunct>,
    outer: Variables,
    registry: Arc<FunctionRegistry>,
    /// In `ON`, a bare name can mean a table whatever the rows allow.
    is_on: bool,
}

impl PairFilter {
    fn new(formula: Formula, outer: Variables, registry: Arc<FunctionRegistry>, is_on: bool) -> Self {
        let conjuncts = formula.flatten_and().into_iter().map(|formula| {
            let mut tables = Vec::new();
            let has_tables = formula.reads_columns_of(&registry, &mut tables);
            PairConjunct {
                formula,
                tables: has_tables.then_some(tables),
                in_every_build_row: false,
                in_no_build_row: false,
                reads: Reads::Pair,
                probe_answer: None,
                build_answers: Vec::new(),
            }
        });
        PairFilter {
            conjuncts: conjuncts.collect(),
            outer,
            registry,
            is_on,
        }
    }

    fn has_table(row: &Record, table: &String) -> bool {
        row.scopes().is_some_and(|scopes| scopes.contains_key(table))
    }

    fn start_build(&mut self, rows: &[Record]) {
        for conjunct in &mut self.conjuncts {
            let tables = conjunct.tables.as_deref().unwrap_or_default();
            let mut found = rows
                .iter()
                .flat_map(|row| tables.iter().map(|table| Self::has_table(row, table)));
            conjunct.in_every_build_row = found.clone().all(|has| has);
            conjunct.in_no_build_row = !found.any(|has| has);
            conjunct.build_answers = Vec::new();
        }
    }

    fn start_probe(&mut self, row: &Record) {
        for conjunct in &mut self.conjuncts {
            conjunct.probe_answer = None;
            // A table is looked up in both rows. One that a single row has is that row's.
            conjunct.reads = match conjunct.tables.as_deref() {
                Some(tables) if conjunct.in_no_build_row && tables.iter().all(|table| Self::has_table(row, table)) => {
                    Reads::Probe
                }
                Some(tables)
                    if conjunct.in_every_build_row && !tables.iter().any(|table| Self::has_table(row, table)) =>
                {
                    Reads::Build
                }
                _ => Reads::Pair,
            };
        }
    }

    /// Test the current probe row beside `build_rows[index]`. `below` and `above` are the two rows as
    /// they would be merged.
    fn test(&mut self, below: &Record, above: &Record, index: usize, build_rows: usize) -> StreamResult<Verdict> {
        let outer = (!self.outer.is_empty()).then_some(&self.outer);
        let mut env = None;
        let mut passes = true;
        let mut probe_only = true;
        for conjunct in &mut self.conjuncts {
            probe_only &= conjunct.reads == Reads::Probe;
            let answer = match conjunct.reads {
                Reads::Probe => Some(&mut conjunct.probe_answer),
                Reads::Build => {
                    conjunct.build_answers.resize(build_rows, None);
                    Some(&mut conjunct.build_answers[index])
                }
                Reads::Pair => None,
            };
            let known = answer.as_deref().copied().flatten();
            let value = match known {
                Some(value) => value,
                None => {
                    let env = *env.get_or_insert_with(|| {
                        if self.is_on {
                            EvalEnv::of_pair(below, above, outer)
                        } else {
                            below.pair_env(above, outer)
                        }
                    });
                    let value = conjunct.formula.evaluate_in_env(env, &self.registry)?;
                    if let Some(answer) = answer {
                        *answer = Some(value);
                    }
                    value
                }
            };
            match value {
                Some(true) => {}
                Some(false) if probe_only => return Ok(Verdict::ProbeRowFails),
                Some(false) => return Ok(Verdict::Fails),
                // UNKNOWN: the pair is rejected, but `a AND b` still evaluates `b`.
                None => passes = false,
            }
        }
        Ok(if passes { Verdict::Passes } else { Verdict::Fails })
    }
}

pub(crate) struct CrossJoinStream {
    left: Box<dyn RecordStream>,
    right_node: Node,
    right_variables: Variables,
    current_left: Option<Record>,
    right_rows: Option<Vec<Record>>,
    right_index: usize,
    filter: Option<PairFilter>,
    registry: Arc<FunctionRegistry>,
    threads: usize,
    memory: crate::execution::memory::MemoryTracker,
    error_tracker: crate::execution::datasource::ErrorTracker,
    right_reservation: MemoryReservation,
    right_plan: Option<CapturedPlan>,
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
        let right_reservation = MemoryReservation::new(memory.clone());
        CrossJoinStream {
            left,
            right_node,
            right_variables,
            current_left: None,
            right_rows: None,
            right_index: 0,
            filter: None,
            registry,
            threads,
            memory,
            error_tracker: crate::execution::datasource::ErrorTracker::default(),
            right_reservation,
            right_plan: None,
        }
    }

    pub(crate) fn with_error_tracker(mut self, error_tracker: crate::execution::datasource::ErrorTracker) -> Self {
        self.error_tracker = error_tracker;
        self
    }

    /// Return the pairs that pass `formula` only, the `WHERE` above the join.
    pub(crate) fn with_filter(mut self, formula: Formula) -> Self {
        // Fold constant sub-expressions before execution, as `FilterStream` does.
        let formula = formula.fold_constants();
        let filter = PairFilter::new(formula, self.right_variables.clone(), self.registry.clone(), false);
        self.filter = Some(filter);
        self
    }

    fn materialize_right(&mut self) -> StreamResult<()> {
        let mut right_stream = self
            .right_node
            .get_with_memory_and_error_tracker(
                self.right_variables.clone(),
                self.registry.clone(),
                self.threads,
                self.memory.clone(),
                self.error_tracker.clone(),
            )
            .map_err(StreamError::Get)?;
        let mut rows = Vec::new();
        while let Some(record) = right_stream.next()? {
            self.right_reservation
                .add(crate::execution::memory::estimate_record(&record))?;
            rows.push(record);
        }
        self.right_plan = Some(CapturedPlan::capture(PlanChild::Row(right_stream.as_ref())));
        right_stream.close();
        self.right_rows = Some(rows);
        Ok(())
    }
}

impl RecordStream for CrossJoinStream {
    fn describe(&self) -> String {
        match self.filter {
            Some(_) => "CrossJoinStream [filtered]".to_string(),
            None => "CrossJoinStream".to_string(),
        }
    }

    fn plan_children(&self) -> Vec<PlanChild<'_>> {
        join_plan_children(Some(PlanChild::Row(self.left.as_ref())), self.right_plan.as_ref())
    }

    fn next(&mut self) -> StreamResult<Option<Record>> {
        // Materialize right side on first call
        if self.right_rows.is_none() {
            self.materialize_right()?;
            if let (Some(filter), Some(rows)) = (&mut self.filter, &self.right_rows) {
                filter.start_build(rows);
            }
        }
        let right_rows = self.right_rows.as_deref().unwrap_or_default();

        loop {
            // If we have a current left record, try to get next right record by index
            if let Some(left) = &self.current_left {
                while let Some(right) = right_rows.get(self.right_index) {
                    let index = self.right_index;
                    self.right_index += 1;
                    let verdict = match &mut self.filter {
                        Some(filter) => filter.test(left, right, index, right_rows.len())?,
                        None => Verdict::Passes,
                    };
                    match verdict {
                        Verdict::Passes => return Ok(Some(left.merge(right))),
                        Verdict::Fails => {}
                        Verdict::ProbeRowFails => break,
                    }
                }
            }

            // Get next left record and reset right index
            match self.left.next()? {
                Some(left) => {
                    if let Some(filter) = &mut self.filter {
                        filter.start_probe(&left);
                    }
                    self.current_left = Some(left);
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

#[derive(Clone, Copy, PartialEq, Eq)]
enum NestedLoopJoinKind {
    Left,
    Right,
    Full,
}

pub(crate) struct LeftJoinStream {
    left: Box<dyn RecordStream>,
    right_node: Node,
    right_variables: Variables,
    condition: PairFilter,
    kind: NestedLoopJoinKind,
    current_left: Option<Record>,
    right_rows: Option<Vec<Record>>,
    right_matched: Vec<bool>,
    right_unmatched_cursor: usize,
    left_exhausted: bool,
    right_index: usize,
    matched: bool,
    left_field_names: Option<Vec<String>>,
    right_field_names: Option<Vec<String>>,
    left_aliases: Vec<String>,
    right_aliases: Vec<String>,
    registry: Arc<FunctionRegistry>,
    threads: usize,
    memory: crate::execution::memory::MemoryTracker,
    error_tracker: crate::execution::datasource::ErrorTracker,
    right_reservation: MemoryReservation,
    right_plan: Option<CapturedPlan>,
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
        Self::new_inner(
            left,
            right_node,
            right_variables,
            condition,
            NestedLoopJoinKind::Left,
            registry,
            threads,
            memory,
        )
    }

    pub(crate) fn new_right_with_memory_tracker(
        probe_right_stream: Box<dyn RecordStream>,
        build_left_node: Node,
        variables: Variables,
        condition: Formula,
        registry: Arc<FunctionRegistry>,
        threads: usize,
        memory: crate::execution::memory::MemoryTracker,
    ) -> Self {
        Self::new_inner(
            probe_right_stream,
            build_left_node,
            variables,
            condition,
            NestedLoopJoinKind::Right,
            registry,
            threads,
            memory,
        )
    }

    pub(crate) fn new_full_with_memory_tracker(
        left: Box<dyn RecordStream>,
        right_node: Node,
        right_variables: Variables,
        condition: Formula,
        registry: Arc<FunctionRegistry>,
        threads: usize,
        memory: crate::execution::memory::MemoryTracker,
    ) -> Self {
        Self::new_inner(
            left,
            right_node,
            right_variables,
            condition,
            NestedLoopJoinKind::Full,
            registry,
            threads,
            memory,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn new_inner(
        left: Box<dyn RecordStream>,
        right_node: Node,
        right_variables: Variables,
        condition: Formula,
        kind: NestedLoopJoinKind,
        registry: Arc<FunctionRegistry>,
        threads: usize,
        memory: crate::execution::memory::MemoryTracker,
    ) -> Self {
        let right_reservation = MemoryReservation::new(memory.clone());
        let condition = PairFilter::new(condition, right_variables.clone(), registry.clone(), true);
        LeftJoinStream {
            left,
            right_node,
            right_variables,
            condition,
            kind,
            current_left: None,
            right_rows: None,
            right_matched: Vec::new(),
            right_unmatched_cursor: 0,
            left_exhausted: false,
            right_index: 0,
            matched: false,
            left_field_names: None,
            right_field_names: None,
            left_aliases: Vec::new(),
            right_aliases: Vec::new(),
            registry,
            threads,
            memory,
            error_tracker: crate::execution::datasource::ErrorTracker::default(),
            right_reservation,
            right_plan: None,
        }
    }

    pub(crate) fn with_error_tracker(mut self, error_tracker: crate::execution::datasource::ErrorTracker) -> Self {
        self.error_tracker = error_tracker;
        self
    }

    pub(crate) fn with_left_aliases(mut self, left_aliases: Vec<String>) -> Self {
        self.left_aliases = left_aliases;
        self
    }

    pub(crate) fn with_right_aliases(mut self, right_aliases: Vec<String>) -> Self {
        self.right_aliases = right_aliases;
        self
    }

    fn materialize_right(&mut self) -> StreamResult<()> {
        let mut right_stream = self
            .right_node
            .get_with_memory_and_error_tracker(
                self.right_variables.clone(),
                self.registry.clone(),
                self.threads,
                self.memory.clone(),
                self.error_tracker.clone(),
            )
            .map_err(StreamError::Get)?;
        let mut rows = Vec::new();
        while let Some(record) = right_stream.next()? {
            self.right_reservation
                .add(crate::execution::memory::estimate_record(&record))?;
            rows.push(record);
        }
        // Populate right_field_names from first record if available
        if !rows.is_empty() {
            self.right_field_names = Some(rows[0].to_variables().keys().cloned().collect());
        }
        if self.kind == NestedLoopJoinKind::Full {
            self.right_matched = vec![false; rows.len()];
        }
        self.condition.start_build(&rows);
        self.right_plan = Some(CapturedPlan::capture(PlanChild::Row(right_stream.as_ref())));
        right_stream.close();
        self.right_rows = Some(rows);
        Ok(())
    }

    fn null_padded_left_record(&self) -> Record {
        let mut variables = common::types::Variables::default();
        if let Some(ref names) = self.left_field_names {
            for name in names {
                variables.insert(name.clone(), Value::Null);
            }
        }
        let scopes = (!self.left_aliases.is_empty()).then(|| {
            let mut s = Variables::default();
            for alias in &self.left_aliases {
                s.insert(alias.clone(), Value::Null);
            }
            Box::new(s)
        });
        Record::new_with_variables_and_scopes(variables, scopes)
    }

    fn null_padded_right_record(&self) -> Record {
        let mut variables = common::types::Variables::default();
        if let Some(ref names) = self.right_field_names {
            for name in names {
                variables.insert(name.clone(), Value::Null);
            }
        }
        let scopes = (!self.right_aliases.is_empty()).then(|| {
            let mut s = Variables::default();
            for alias in &self.right_aliases {
                s.insert(alias.clone(), Value::Null);
            }
            Box::new(s)
        });
        Record::new_with_variables_and_scopes(variables, scopes)
    }
}

impl RecordStream for LeftJoinStream {
    fn describe(&self) -> String {
        match self.kind {
            NestedLoopJoinKind::Left => "LeftJoinStream".to_string(),
            NestedLoopJoinKind::Right => "RightJoinStream".to_string(),
            NestedLoopJoinKind::Full => "FullJoinStream".to_string(),
        }
    }

    fn plan_children(&self) -> Vec<PlanChild<'_>> {
        join_plan_children(Some(PlanChild::Row(self.left.as_ref())), self.right_plan.as_ref())
    }

    fn next(&mut self) -> StreamResult<Option<Record>> {
        // Materialize right side on first call
        if self.right_rows.is_none() {
            self.materialize_right()?;
        }

        let right_rows = self.right_rows.as_ref().unwrap();
        let is_full = self.kind == NestedLoopJoinKind::Full;
        let is_right = self.kind == NestedLoopJoinKind::Right;

        if self.left_exhausted {
            while self.right_unmatched_cursor < right_rows.len() {
                let idx = self.right_unmatched_cursor;
                self.right_unmatched_cursor += 1;
                if !self.right_matched[idx] {
                    let null_left = self.null_padded_left_record();
                    return Ok(Some(null_left.merge(&right_rows[idx])));
                }
            }
            return Ok(None);
        }

        loop {
            // If we have a current left record, try to get next right record by index
            if let Some(left) = self.current_left.as_ref() {
                if self.right_index < right_rows.len() {
                    let right_idx = self.right_index;
                    let right_record = &right_rows[right_idx];
                    self.right_index += 1;
                    // For RIGHT JOIN, `left` is the preserved original-right probe row and
                    // `right_record` is the nullable original-left build row; merge as
                    // `original_left.merge(original_right)` to match SQL column order and shadowing.
                    let (below, above) = if is_right {
                        (right_record, left)
                    } else {
                        (left, right_record)
                    };
                    match self.condition.test(below, above, right_idx, right_rows.len())? {
                        Verdict::Passes => {
                            self.matched = true;
                            if is_full {
                                self.right_matched[right_idx] = true;
                            }
                            return Ok(Some(below.merge(above)));
                        }
                        Verdict::Fails => {}
                        Verdict::ProbeRowFails => self.right_index = right_rows.len(),
                    }
                    // Condition didn't match; continue to next right row
                    continue;
                }
            }

            // If we just finished scanning right for a left row and found no match,
            // emit probe row with NULL padding for the nullable side's columns.
            if self.current_left.is_some() && !self.matched {
                let left = self.current_left.take().unwrap();
                let null_right = self.null_padded_right_record();
                let merged = if is_right {
                    null_right.merge(&left)
                } else {
                    left.merge_unmatched(&null_right)
                };
                return Ok(Some(merged));
            }

            // Get next left record and reset right index
            match self.left.next()? {
                Some(left_record) => {
                    if is_full && self.left_field_names.is_none() {
                        self.left_field_names = Some(left_record.to_variables().keys().cloned().collect());
                    }
                    self.condition.start_probe(&left_record);
                    self.current_left = Some(left_record);
                    self.matched = false;
                    self.right_index = 0;
                }
                None => {
                    self.left_exhausted = true;
                    if is_full {
                        while self.right_unmatched_cursor < right_rows.len() {
                            let idx = self.right_unmatched_cursor;
                            self.right_unmatched_cursor += 1;
                            if !self.right_matched[idx] {
                                let null_left = self.null_padded_left_record();
                                return Ok(Some(null_left.merge(&right_rows[idx])));
                            }
                        }
                    }
                    return Ok(None);
                }
            }
        }
    }

    fn close(&self) {
        self.left.close();
    }
}

enum RowGraceJoinState {
    ReadyToProbe {
        right_parts: Vec<Option<SpillSegment>>,
        absent_right: Option<SpillSegment>,
        right_part_summaries: Vec<Vec<ValueSummary>>,
        absent_right_summaries: Vec<ValueSummary>,
        num_parts: usize,
    },
    /// Demand-driven probe over spilled right partitions (used under prefix `LIMIT` when the left
    /// input reads from `stdin` so an open pipe exits as soon as `LIMIT` is satisfied).
    StreamingSpilled {
        right_parts: Vec<Option<SpillSegment>>,
        absent_right: Option<SpillSegment>,
        right_part_summaries: Vec<Vec<ValueSummary>>,
        absent_right_summaries: Vec<ValueSummary>,
        num_parts: usize,
        pending: VecDeque<Record>,
        pending_error: Option<StreamError>,
        key_buf: Vec<u8>,
        cached_parts: VecDeque<(usize, LoadedRowPartition)>,
        oversized_parts: Vec<bool>,
        batch_cap: usize,
    },
    Draining(GraceDrain<Record>),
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
    /// When true, retain build rows with `NULL`/`MISSING` equi-keys and evaluate `residual` on
    /// `UNKNOWN` candidate pairs whose remaining equi-keys are not definitely `FALSE`.
    check_absent_key_errors: bool,
    /// Deduplicated variable paths referenced in `residual` when `check_absent_key_errors` is set.
    residual_paths: Vec<ast::PathExpr>,
    /// Static outer-variable summaries aligned with `residual_paths`.
    outer_summaries: Vec<ValueSummary>,
    /// Observed value summaries across all `build_records` (for absent-key left rows).
    right_all_summaries: Vec<ValueSummary>,
    /// Observed value summaries across `absent_build_indices` (for present-key left rows).
    right_absent_summaries: Vec<ValueSummary>,
    /// Reusable per-row scratch buffer for observing the current left row without allocation.
    left_probe_summaries: Vec<ValueSummary>,
    /// Whether the current present-key left row is provably error-free against `absent_build_indices`.
    current_left_skip_absent: bool,
    /// Ascending build-row indices with `NULL`/`MISSING` equi-keys (non-empty only when
    /// `check_absent_key_errors` is true and at least one absent right key was seen).
    absent_build_indices: Vec<u32>,
    absent_cursor: usize,
    current_left_absent: bool,
    variables: Variables,
    registry: Arc<FunctionRegistry>,
    // Iteration state
    current_left: Option<Record>,
    /// Indices into build_records for the current probe's matches.
    current_match_indices: SmallVec<[u32; 1]>,
    match_index: usize,
    matched: bool,
    /// Matched flags per right row (`0..build_records.len()`) for `FULL OUTER JOIN`.
    right_matched: Vec<bool>,
    right_unmatched_cursor: usize,
    left_exhausted: bool,
    left_saw_any_row: bool,
    left_field_names: Vec<String>,
    right_field_names: Vec<String>,
    built: bool,
    memory: crate::execution::memory::MemoryTracker,
    build_reservation: MemoryReservation,
    build_input: Option<Box<dyn RecordStream>>,
    right_plan: Option<CapturedPlan>,
    demand_driven: bool,
    spilled: Option<RowGraceJoinState>,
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
        let build_reservation = MemoryReservation::new(memory.clone());
        let key_pairs: Vec<_> = spec
            .left_key_fields
            .iter()
            .cloned()
            .zip(spec.right_key_fields.iter().cloned())
            .collect();
        let check_absent_key_errors = hash_join_needs_absent_key_check(&key_pairs, spec.residual.as_ref());
        let mut residual_paths = Vec::new();
        if check_absent_key_errors {
            if let Some(res) = spec.residual.as_ref() {
                collect_formula_var_paths(res, &mut residual_paths);
            }
        }
        let path_count = residual_paths.len();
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
            check_absent_key_errors,
            residual_paths,
            outer_summaries: Vec::new(),
            right_all_summaries: vec![ValueSummary::EMPTY; path_count],
            right_absent_summaries: vec![ValueSummary::EMPTY; path_count],
            left_probe_summaries: vec![ValueSummary::EMPTY; path_count],
            current_left_skip_absent: true,
            absent_build_indices: Vec::new(),
            absent_cursor: 0,
            current_left_absent: false,
            variables: Variables::default(),
            registry,
            current_left: None,
            current_match_indices: SmallVec::new(),
            match_index: 0,
            matched: false,
            right_matched: Vec::new(),
            right_unmatched_cursor: 0,
            left_exhausted: false,
            left_saw_any_row: false,
            left_field_names: Vec::new(),
            right_field_names: Vec::new(),
            built: false,
            memory,
            build_reservation,
            build_input: Some(right),
            right_plan: None,
            demand_driven: false,
            spilled: None,
        }
    }

    pub(crate) fn with_demand_driven(mut self, demand_driven: bool) -> Self {
        self.demand_driven = demand_driven;
        self
    }

    pub(crate) fn with_left_aliases(mut self, left_aliases: Vec<String>) -> Self {
        self.left_aliases = left_aliases;
        self
    }

    pub(crate) fn with_right_aliases(mut self, right_aliases: Vec<String>) -> Self {
        self.right_aliases = right_aliases;
        self
    }

    pub(crate) fn with_variables(mut self, variables: Variables) -> Self {
        if self.check_absent_key_errors && !variables.is_empty() && !self.residual_paths.is_empty() {
            self.outer_summaries = self
                .residual_paths
                .iter()
                .map(|path| {
                    let val = common::types::get_value_by_path_expr_full(path, 0, &variables, None, None, None, None);
                    ValueSummary::of_value(&val)
                })
                .collect();
        } else {
            self.outer_summaries.clear();
        }
        self.variables = variables;
        self
    }

    fn residual_error_free_for_summaries(&self, left: &[ValueSummary], right: &[ValueSummary]) -> bool {
        let Some(residual) = self.residual.as_ref() else {
            return true;
        };
        formula_error_free_with_summaries(residual, &self.registry, &|path| {
            let idx = self.residual_paths.iter().position(|p| p == path)?;
            let mut combined = left[idx].union(right[idx]);
            if let Some(&outer) = self.outer_summaries.get(idx) {
                combined = combined.union(outer);
            }
            Some(combined)
        })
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
        let row_threshold = spill_row_threshold("LOGQ_SPILL_JOIN_ROWS");
        let can_spill = self.memory.limit().is_some_and(|b| b >= MIN_HASH_SPILL_BUDGET) || row_threshold.is_some();

        let is_full = self.join_type == LogicalJoinType::Full;
        let retain_absent = is_full || self.check_absent_key_errors;
        while let Some(record) = build_stream.next()? {
            if first_record {
                self.right_field_names = record.to_variables().keys().cloned().collect();
                first_record = false;
            }

            // Check for NULL/Missing keys — skip indexing (NULL != NULL in SQL),
            // but retain the row in `build_records` for FULL OUTER JOIN unmatched emission
            // or `UNKNOWN AND err` residual error checking.
            let has_null_key = self.right_key_fields.iter().any(|field| {
                matches!(
                    join_value(&record, field, &self.right_aliases),
                    Value::Null | Value::Missing
                )
            });
            if has_null_key && !retain_absent {
                continue;
            }

            let record_bytes = estimate_record(&record).saturating_add(80);
            let hit_threshold = row_threshold.is_some_and(|t| self.build_records.len() >= t);
            let spill_now = if hit_threshold {
                true
            } else {
                match self.build_reservation.add(record_bytes) {
                    Ok(()) => false,
                    Err(StreamError::MemoryBudgetExceeded) if can_spill => true,
                    Err(err) => return Err(err),
                }
            };

            if spill_now {
                self.spill_build_side(record, build_stream)?;
                self.built = true;
                return Ok(());
            }

            let idx = self.build_records.len() as u32;
            if self.check_absent_key_errors && !self.residual_paths.is_empty() {
                observe_record_for_residual(
                    &record,
                    &self.right_key_fields,
                    &self.right_aliases,
                    &self.residual_paths,
                    &mut self.right_all_summaries,
                );
                if has_null_key {
                    observe_record_for_residual(
                        &record,
                        &self.right_key_fields,
                        &self.right_aliases,
                        &self.residual_paths,
                        &mut self.right_absent_summaries,
                    );
                }
            }
            if !has_null_key {
                let key = extract_key_with_aliases(&record, &self.right_key_fields, &self.right_aliases);
                self.hash_table.entry(key).or_default().push(idx);
            } else if self.check_absent_key_errors {
                self.absent_build_indices.push(idx);
            }
            self.build_records.push(record);
        }

        self.right_plan = Some(CapturedPlan::capture(PlanChild::Row(build_stream.as_ref())));
        build_stream.close();
        if is_full {
            self.right_matched = vec![false; self.build_records.len()];
        }
        self.built = true;
        Ok(())
    }

    /// Spill already-accumulated build records plus `overflow` and the remaining build stream
    /// into hash-partitioned spill segments for row-level Grace Hash Join.
    fn spill_build_side(&mut self, overflow: Record, mut build_stream: Box<dyn RecordStream>) -> StreamResult<()> {
        let (num_parts, flush_bytes) = choose_hash_partitions(self.memory.limit());
        let retain_absent = self.join_type == LogicalJoinType::Full || self.check_absent_key_errors;
        let mut writer = PartitionedSpillWriter::create(&self.memory, num_parts, flush_bytes)?;
        let mut absent_right_writer = if retain_absent {
            Some(SpillBlockWriter::create(&self.memory, flush_bytes)?)
        } else {
            None
        };
        let mut key_buf = Vec::new();
        let mut rec_buf = Vec::new();
        let mut right_seq = 0u32;
        let path_count = if self.check_absent_key_errors {
            self.residual_paths.len()
        } else {
            0
        };
        let mut right_part_summaries: Vec<Vec<ValueSummary>> =
            (0..num_parts).map(|_| vec![ValueSummary::EMPTY; path_count]).collect();
        let mut absent_right_summaries: Vec<ValueSummary> = vec![ValueSummary::EMPTY; path_count];
        let right_key_fields = &self.right_key_fields;
        let right_aliases = &self.right_aliases;
        let residual_paths = &self.residual_paths;
        let track_summaries = self.check_absent_key_errors && path_count > 0;

        let mut write_right = |record: &Record| -> StreamResult<()> {
            if !encode_record_join_key(record, right_key_fields, right_aliases, &mut key_buf) {
                if let Some(aw) = absent_right_writer.as_mut() {
                    if track_summaries {
                        observe_record_for_residual(
                            record,
                            right_key_fields,
                            right_aliases,
                            residual_paths,
                            &mut absent_right_summaries,
                        );
                    }
                    encode_right_spill_row(aw.buf(), right_seq, &[], record, &mut rec_buf);
                    right_seq = right_seq.wrapping_add(1);
                    aw.maybe_flush()?;
                }
                return Ok(());
            }
            let p = (partition_hash(&key_buf, 0) as usize) % num_parts;
            if track_summaries {
                observe_record_for_residual(
                    record,
                    right_key_fields,
                    right_aliases,
                    residual_paths,
                    &mut right_part_summaries[p],
                );
            }
            encode_right_spill_row(writer.buf(p), right_seq, &key_buf, record, &mut rec_buf);
            right_seq = right_seq.wrapping_add(1);
            writer.maybe_flush(p)
        };

        for prev in self.build_records.drain(..) {
            write_right(&prev)?;
        }
        self.hash_table.clear();
        self.hash_table.shrink_to_fit();
        self.absent_build_indices.clear();
        self.absent_build_indices.shrink_to_fit();
        self.build_records.shrink_to_fit();
        self.build_reservation.resize(0)?;

        write_right(&overflow)?;
        while let Some(record) = build_stream.next()? {
            write_right(&record)?;
        }
        self.right_plan = Some(CapturedPlan::capture(PlanChild::Row(build_stream.as_ref())));
        build_stream.close();

        let absent_right = match absent_right_writer {
            Some(aw) => aw.finish()?,
            None => None,
        };
        let right_parts = writer.finish()?;
        self.spilled = Some(RowGraceJoinState::ReadyToProbe {
            right_parts,
            absent_right,
            right_part_summaries,
            absent_right_summaries,
            num_parts,
        });
        Ok(())
    }

    /// Partition `self.left`, probe every Grace partition via the shared [`execute_grace_partitions`]
    /// engine (with recursive repartitioning and single-key skew detection), and open a [`GraceDrain`]
    /// yielding `Record`s in exact `(left_seq, match_idx)` order with identical cutoff semantics.
    fn execute_grace_probe(
        &mut self,
        right_parts: Vec<Option<SpillSegment>>,
        absent_right: Option<SpillSegment>,
        right_part_summaries: Vec<Vec<ValueSummary>>,
        absent_right_summaries: Vec<ValueSummary>,
        num_parts: usize,
    ) -> StreamResult<()> {
        let (_, flush_bytes) = choose_hash_partitions(self.memory.limit());
        let is_outer = matches!(
            self.join_type,
            LogicalJoinType::Left | LogicalJoinType::Right | LogicalJoinType::Full
        );
        let is_full = self.join_type == LogicalJoinType::Full;
        let mut left_writer = PartitionedSpillWriter::create(&self.memory, num_parts, flush_bytes)?;
        let mut absent_writer = if is_outer || self.check_absent_key_errors {
            Some(SpillBlockWriter::create(&self.memory, flush_bytes)?)
        } else {
            None
        };
        let path_count = if self.check_absent_key_errors {
            self.residual_paths.len()
        } else {
            0
        };
        let mut left_part_summaries: Vec<Vec<ValueSummary>> =
            (0..num_parts).map(|_| vec![ValueSummary::EMPTY; path_count]).collect();
        let mut absent_left_summaries: Vec<ValueSummary> = vec![ValueSummary::EMPTY; path_count];
        let mut key_buf = Vec::new();
        let mut left_seq = 0u64;
        let mut error_state = GraceErrorState::new();

        loop {
            match self.left.next() {
                Ok(Some(left_record)) => {
                    if !self.left_saw_any_row {
                        self.left_field_names = left_record.to_variables().keys().cloned().collect();
                        self.left_saw_any_row = true;
                    }
                    let seq = left_seq;
                    left_seq += 1;
                    if !encode_record_join_key(&left_record, &self.left_key_fields, &self.left_aliases, &mut key_buf) {
                        if let Some(aw) = absent_writer.as_mut() {
                            if self.check_absent_key_errors && path_count > 0 {
                                observe_record_for_residual(
                                    &left_record,
                                    &self.left_key_fields,
                                    &self.left_aliases,
                                    &self.residual_paths,
                                    &mut absent_left_summaries,
                                );
                            }
                            let buf = aw.buf();
                            buf.extend_from_slice(&seq.to_le_bytes());
                            put_bytes(buf, &[]);
                            left_record.encode(buf);
                            aw.maybe_flush()?;
                        }
                        continue;
                    }
                    let p = (partition_hash(&key_buf, 0) as usize) % num_parts;
                    if self.check_absent_key_errors && path_count > 0 {
                        observe_record_for_residual(
                            &left_record,
                            &self.left_key_fields,
                            &self.left_aliases,
                            &self.residual_paths,
                            &mut left_part_summaries[p],
                        );
                    }
                    let buf = left_writer.buf(p);
                    buf.extend_from_slice(&seq.to_le_bytes());
                    put_bytes(buf, &key_buf);
                    left_record.encode(buf);
                    left_writer.maybe_flush(p)?;
                }
                Ok(None) => break,
                Err(err) => {
                    error_state.record_upstream_left_error(left_seq, err)?;
                    break;
                }
            }
        }
        let absent_seg = match absent_writer {
            Some(aw) => aw.finish()?,
            None => None,
        };
        let left_parts = left_writer.finish()?;

        if self.check_absent_key_errors && (absent_seg.is_some() || absent_right.is_some()) {
            self.check_row_grace_absent_errors(
                &right_parts,
                &left_parts,
                absent_seg.as_ref(),
                absent_right.as_ref(),
                &right_part_summaries,
                &absent_right_summaries,
                &left_part_summaries,
                &absent_left_summaries,
                &mut error_state,
            )?;
        }

        let backend = RowGraceBackend {
            stream: self,
            null_right: is_outer.then(|| self.null_padded_right_record()),
            null_left: is_full.then(|| self.null_padded_left_record()),
        };
        let drain = execute_grace_partitions(&backend, right_parts, left_parts, absent_seg, absent_right, error_state)?;
        self.spilled = Some(RowGraceJoinState::Draining(drain));
        Ok(())
    }

    fn null_padded_left_record(&self) -> Record {
        let mut variables = Variables::default();
        for name in &self.left_field_names {
            variables.insert(name.clone(), Value::Null);
        }
        let scopes = (!self.left_aliases.is_empty()).then(|| {
            let mut s = Variables::default();
            for alias in &self.left_aliases {
                s.insert(alias.clone(), Value::Null);
            }
            Box::new(s)
        });
        Record::new_with_variables_and_scopes(variables, scopes)
    }

    fn null_padded_right_record(&self) -> Record {
        let mut variables = Variables::default();
        for name in &self.right_field_names {
            variables.insert(name.clone(), Value::Null);
        }
        let scopes = (!self.right_aliases.is_empty()).then(|| {
            let mut s = Variables::default();
            for alias in &self.right_aliases {
                s.insert(alias.clone(), Value::Null);
            }
            Box::new(s)
        });
        Record::new_with_variables_and_scopes(variables, scopes)
    }

    fn eval_residual_pair(&self, merged: &Record, left: &Record, right: &Record) -> StreamResult<Option<bool>> {
        let Some(ref residual) = self.residual else {
            return Ok(Some(true));
        };
        let extra_scopes = self.residual_scopes(merged, left, right);
        let scopes_ref = extra_scopes.as_ref().or_else(|| merged.scopes());
        let outer = (!self.variables.is_empty()).then_some(&self.variables);
        let env = EvalEnv::new(merged.to_variables(), scopes_ref, outer);
        Ok(residual.evaluate_in_env(env, &self.registry)?)
    }

    fn equi_keys_not_false(&self, left: &Record, right: &Record) -> bool {
        if self.left_key_fields.len() <= 1 {
            return true;
        }
        for (lf, rf) in self.left_key_fields.iter().zip(&self.right_key_fields) {
            let lv = join_value(left, lf, &self.left_aliases);
            if matches!(lv, Value::Null | Value::Missing) {
                continue;
            }
            let rv = join_value(right, rf, &self.right_aliases);
            if matches!(rv, Value::Null | Value::Missing) {
                continue;
            }
            if matches!(Relation::Equal.compare_ref(&lv, &rv), Ok(Some(false))) {
                return false;
            }
        }
        true
    }

    #[allow(clippy::too_many_arguments)]
    fn check_row_grace_absent_errors(
        &self,
        right_parts: &[Option<SpillSegment>],
        left_parts: &[Option<SpillSegment>],
        absent_left: Option<&SpillSegment>,
        absent_right: Option<&SpillSegment>,
        right_part_summaries: &[Vec<ValueSummary>],
        absent_right_summaries: &[ValueSummary],
        left_part_summaries: &[Vec<ValueSummary>],
        absent_left_summaries: &[ValueSummary],
        error_state: &mut GraceErrorState,
    ) -> StreamResult<()> {
        const LEFT_CHUNK_ROWS: usize = 256;
        const LEFT_CHUNK_BYTES: usize = 32 * 1024;
        if self.residual.is_none() {
            return Ok(());
        }
        let check_pair = |lseg: &SpillSegment,
                          lsum: &[ValueSummary],
                          rseg: &SpillSegment,
                          rsum: &[ValueSummary],
                          error_state: &mut GraceErrorState|
         -> StreamResult<()> {
            if self.residual_error_free_for_summaries(lsum, rsum) {
                return Ok(());
            }
            let mut l_reader = SpillBlockReader::open(lseg.clone());
            let mut left_chunk: Vec<(u64, Record)> = Vec::with_capacity(LEFT_CHUNK_ROWS);
            while !l_reader.is_exhausted() {
                left_chunk.clear();
                let mut chunk_bytes = 0usize;
                while !l_reader.is_exhausted()
                    && left_chunk.len() < LEFT_CHUNK_ROWS
                    && (left_chunk.is_empty() || chunk_bytes < LEFT_CHUNK_BYTES)
                {
                    let (left_seq, _, left_rec) = decode_left_spill_row(&mut l_reader).map_err(spill_io_error)?;
                    if error_state.exceeds_cutoff_at(left_seq, 0) {
                        break;
                    }
                    chunk_bytes = chunk_bytes.saturating_add(estimate_record(&left_rec));
                    left_chunk.push((left_seq, left_rec));
                }
                if left_chunk.is_empty() {
                    break;
                }
                let mut r_reader = SpillBlockReader::open(rseg.clone());
                while !r_reader.is_exhausted() && !left_chunk.is_empty() {
                    let (right_seq, _, right_rec) = decode_right_spill_row(&mut r_reader).map_err(spill_io_error)?;
                    if left_chunk
                        .iter()
                        .all(|(ls, _)| error_state.exceeds_cutoff_at(*ls, right_seq))
                    {
                        break;
                    }
                    let mut tightened = false;
                    for (left_seq, left_rec) in &left_chunk {
                        if error_state.exceeds_cutoff_at(*left_seq, right_seq) {
                            continue;
                        }
                        if !self.equi_keys_not_false(left_rec, &right_rec) {
                            continue;
                        }
                        let merged = self.merge_records(left_rec, &right_rec);
                        if let Err(err) = self.eval_residual_pair(&merged, left_rec, &right_rec) {
                            error_state.record_at(*left_seq, right_seq, err);
                            tightened = true;
                            break;
                        }
                    }
                    if tightened {
                        left_chunk.retain(|(ls, _)| !error_state.exceeds_cutoff_at(*ls, right_seq));
                    }
                }
            }
            Ok(())
        };
        if let Some(r_abs) = absent_right {
            for (p, lseg) in left_parts.iter().enumerate() {
                if let Some(lseg) = lseg {
                    check_pair(
                        lseg,
                        &left_part_summaries[p],
                        r_abs,
                        absent_right_summaries,
                        error_state,
                    )?;
                }
            }
        }
        if let Some(l_abs) = absent_left {
            for (p, rseg) in right_parts.iter().enumerate() {
                if let Some(rseg) = rseg {
                    check_pair(
                        l_abs,
                        absent_left_summaries,
                        rseg,
                        &right_part_summaries[p],
                        error_state,
                    )?;
                }
            }
            if let Some(r_abs) = absent_right {
                check_pair(l_abs, absent_left_summaries, r_abs, absent_right_summaries, error_state)?;
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn probe_batch_streaming_spilled(
        &self,
        batch: &[Record],
        right_parts: &[Option<SpillSegment>],
        absent_right: Option<&SpillSegment>,
        right_part_summaries: &[Vec<ValueSummary>],
        absent_right_summaries: &[ValueSummary],
        num_parts: usize,
        key_buf: &mut Vec<u8>,
        cached_parts: &mut VecDeque<(usize, LoadedRowPartition)>,
        oversized_parts: &mut [bool],
        pending: &mut VecDeque<Record>,
    ) -> StreamResult<Option<StreamError>> {
        let is_left_outer = matches!(
            self.join_type,
            LogicalJoinType::Left | LogicalJoinType::Right | LogicalJoinType::Full
        );
        let n = batch.len();
        let mut absent_indices: Vec<usize> = Vec::new();
        let mut present_indices: Vec<usize> = Vec::new();
        let mut part_buckets: Vec<Vec<(usize, Vec<u8>)>> = (0..num_parts).map(|_| Vec::new()).collect();
        for (idx, rec) in batch.iter().enumerate() {
            if !encode_record_join_key(rec, &self.left_key_fields, &self.left_aliases, key_buf) {
                absent_indices.push(idx);
            } else {
                let p = (partition_hash(key_buf, 0) as usize) % num_parts;
                present_indices.push(idx);
                part_buckets[p].push((idx, key_buf.clone()));
            }
        }

        let mut matches_by_row: Vec<Vec<(u32, Record)>> = (0..n).map(|_| Vec::new()).collect();
        let mut err_by_row: Vec<Option<(u32, StreamError)>> = (0..n).map(|_| None).collect();
        let mut global_err: Option<(usize, u32)> = None;

        let record_err = |err_by_row: &mut [Option<(u32, StreamError)>],
                          global_err: &mut Option<(usize, u32)>,
                          li: usize,
                          rseq: u32,
                          err: StreamError| {
            let replace = err_by_row[li].as_ref().is_none_or(|(prev, _)| rseq < *prev);
            if replace {
                err_by_row[li] = Some((rseq, err));
            }
            if global_err.is_none_or(|g| (li, rseq) < g) {
                *global_err = Some((li, rseq));
            }
        };

        if self.check_absent_key_errors && self.residual.is_some() {
            let path_count = self.residual_paths.len();
            let row_summary = |li: usize| -> Vec<ValueSummary> {
                let mut sum = vec![ValueSummary::EMPTY; path_count];
                if path_count > 0 {
                    observe_record_for_residual(
                        &batch[li],
                        &self.left_key_fields,
                        &self.left_aliases,
                        &self.residual_paths,
                        &mut sum,
                    );
                }
                sum
            };
            let scan_segment_for_indices = |rseg: &SpillSegment,
                                            indices: &[usize],
                                            err_by_row: &mut [Option<(u32, StreamError)>],
                                            global_err: &mut Option<(usize, u32)>|
             -> StreamResult<()> {
                if indices.is_empty() {
                    return Ok(());
                }
                let mut r_reader = SpillBlockReader::open(rseg.clone());
                while !r_reader.is_exhausted() {
                    let (rseq, _, right_rec) = decode_right_spill_row(&mut r_reader).map_err(spill_io_error)?;
                    if indices.iter().all(|&li| {
                        err_by_row[li].as_ref().is_some_and(|(prev, _)| rseq >= *prev)
                            || global_err.is_some_and(|g| (li, rseq) >= g)
                    }) {
                        break;
                    }
                    for &li in indices {
                        if global_err.is_some_and(|g| (li, rseq) >= g) {
                            break;
                        }
                        if err_by_row[li].as_ref().is_some_and(|(prev, _)| rseq >= *prev) {
                            continue;
                        }
                        if !self.equi_keys_not_false(&batch[li], &right_rec) {
                            continue;
                        }
                        let merged = self.merge_records(&batch[li], &right_rec);
                        if let Err(err) = self.eval_residual_pair(&merged, &batch[li], &right_rec) {
                            record_err(err_by_row, global_err, li, rseq, err);
                            break;
                        }
                    }
                }
                Ok(())
            };
            if !absent_indices.is_empty() {
                let absent_sums: Vec<Vec<ValueSummary>> = absent_indices.iter().map(|&li| row_summary(li)).collect();
                let mut need_indices: Vec<usize> = Vec::new();
                for (p, rseg_opt) in right_parts.iter().enumerate() {
                    let Some(rseg) = rseg_opt else { continue };
                    need_indices.clear();
                    for (&li, lsum) in absent_indices.iter().zip(&absent_sums) {
                        if !self.residual_error_free_for_summaries(lsum, &right_part_summaries[p]) {
                            need_indices.push(li);
                        }
                    }
                    scan_segment_for_indices(rseg, &need_indices, &mut err_by_row, &mut global_err)?;
                }
                if let Some(r_abs) = absent_right {
                    need_indices.clear();
                    for (&li, lsum) in absent_indices.iter().zip(&absent_sums) {
                        if !self.residual_error_free_for_summaries(lsum, absent_right_summaries) {
                            need_indices.push(li);
                        }
                    }
                    scan_segment_for_indices(r_abs, &need_indices, &mut err_by_row, &mut global_err)?;
                }
            }
            if let Some(r_abs) = absent_right {
                if !present_indices.is_empty() {
                    let need_present: Vec<usize> = present_indices
                        .iter()
                        .copied()
                        .filter(|&li| !self.residual_error_free_for_summaries(&row_summary(li), absent_right_summaries))
                        .collect();
                    scan_segment_for_indices(r_abs, &need_present, &mut err_by_row, &mut global_err)?;
                }
            }
        }

        let probe_one_right_row = |this: &Self,
                                   li: usize,
                                   rseq: u32,
                                   right_rec: &Record,
                                   matches_by_row: &mut [Vec<(u32, Record)>],
                                   err_by_row: &mut [Option<(u32, StreamError)>],
                                   global_err: &mut Option<(usize, u32)>| {
            if global_err.is_some_and(|g| (li, rseq) >= g)
                || err_by_row[li].as_ref().is_some_and(|(prev, _)| rseq >= *prev)
            {
                return;
            }
            let merged = this.merge_records(&batch[li], right_rec);
            match this.eval_residual_pair(&merged, &batch[li], right_rec) {
                Ok(Some(true)) => matches_by_row[li].push((rseq, merged)),
                Ok(_) => {}
                Err(err) => record_err(err_by_row, global_err, li, rseq, err),
            }
        };

        let soft_limit = hash_index_soft_limit(&self.memory);
        let mut rkey_buf = Vec::new();
        for (p, bucket) in part_buckets.into_iter().enumerate() {
            if bucket.is_empty() {
                continue;
            }
            let Some(ref rseg) = right_parts[p] else {
                continue;
            };
            if let Some(pos) = cached_parts.iter().position(|(cp, _)| *cp == p) {
                let entry = cached_parts.remove(pos).unwrap();
                {
                    let (records, table, _) = &entry.1;
                    for (li, k) in &bucket {
                        if let Some(hits) = table.get(k.as_slice()) {
                            for &ri in hits {
                                let (rseq, ref right_rec) = records[ri];
                                probe_one_right_row(
                                    self,
                                    *li,
                                    rseq,
                                    right_rec,
                                    &mut matches_by_row,
                                    &mut err_by_row,
                                    &mut global_err,
                                );
                            }
                        }
                    }
                }
                cached_parts.push_back(entry);
                continue;
            }

            let mut left_map: HashMap<&[u8], SmallVec<[usize; 1]>> = HashMap::with_capacity(bucket.len());
            for (li, k) in &bucket {
                if global_err.is_none_or(|g| *li <= g.0) {
                    left_map.entry(k.as_slice()).or_default().push(*li);
                }
            }
            if left_map.is_empty() {
                continue;
            }

            let mut r_reader = SpillBlockReader::open(rseg.clone());
            // For small (1-row) probes on an open pipe, try caching the right partition in our
            // bounded LRU so consecutive rows hitting the same partition avoid disk re-reads.
            let try_cache = n == 1 && !oversized_parts[p];
            if try_cache {
                let mut mem = MemoryReservation::new(self.memory.clone());
                let mut records: Vec<(u32, Record)> = Vec::new();
                let mut table: HashMap<Vec<u8>, SmallVec<[usize; 1]>> = HashMap::new();
                let mut fit = true;
                while !r_reader.is_exhausted() {
                    let (rseq, rkey, right_rec) = decode_right_spill_row(&mut r_reader).map_err(spill_io_error)?;
                    let bytes = estimate_record(&right_rec)
                        .saturating_add(rkey.len())
                        .saturating_add(80);
                    let mut admitted = false;
                    loop {
                        let over_soft = soft_limit.is_some_and(|s| mem.bytes().saturating_add(bytes) > s);
                        let low_headroom = self
                            .memory
                            .available()
                            .is_some_and(|avail| avail < bytes.saturating_add(MIN_SPILL_HEADROOM));
                        if !over_soft && !low_headroom && (!mem.is_enabled() || mem.add(bytes).is_ok()) {
                            admitted = true;
                            break;
                        }
                        if cached_parts.pop_front().is_none() {
                            break;
                        }
                    }
                    if !admitted {
                        if let Some(hits) = left_map.get(rkey.as_slice()) {
                            for &li in hits {
                                probe_one_right_row(
                                    self,
                                    li,
                                    rseq,
                                    &right_rec,
                                    &mut matches_by_row,
                                    &mut err_by_row,
                                    &mut global_err,
                                );
                            }
                        }
                        fit = false;
                        break;
                    }
                    let ri = records.len();
                    records.push((rseq, right_rec));
                    table.entry(rkey).or_default().push(ri);
                }
                if fit {
                    for b in table.values_mut() {
                        if b.len() > 1 {
                            b.sort_unstable_by_key(|&i| records[i].0);
                        }
                    }
                    for (li, k) in &bucket {
                        if let Some(hits) = table.get(k.as_slice()) {
                            for &ri in hits {
                                let (rseq, ref right_rec) = records[ri];
                                probe_one_right_row(
                                    self,
                                    *li,
                                    rseq,
                                    right_rec,
                                    &mut matches_by_row,
                                    &mut err_by_row,
                                    &mut global_err,
                                );
                            }
                        }
                    }
                    cached_parts.push_back((p, (records, table, mem)));
                    continue;
                }
                // Partition exceeded cache cap: probe already-buffered rows and continue scanning
                // the already-open reader without reopening the segment from byte 0.
                oversized_parts[p] = true;
                for (li, k) in &bucket {
                    if let Some(hits) = table.get(k.as_slice()) {
                        for &ri in hits {
                            let (rseq, ref right_rec) = records[ri];
                            probe_one_right_row(
                                self,
                                *li,
                                rseq,
                                right_rec,
                                &mut matches_by_row,
                                &mut err_by_row,
                                &mut global_err,
                            );
                        }
                    }
                }
                drop(records);
                drop(table);
                drop(mem);
            }

            while !r_reader.is_exhausted() {
                let rseq = u32::from_le_bytes(r_reader.fixed().map_err(spill_io_error)?);
                r_reader.read_bytes_into(&mut rkey_buf).map_err(spill_io_error)?;
                if let Some(hits) = left_map.get(rkey_buf.as_slice()) {
                    let any_active = hits.iter().any(|&li| {
                        global_err.is_none_or(|g| (li, rseq) < g)
                            && err_by_row[li].as_ref().is_none_or(|(prev, _)| rseq < *prev)
                    });
                    if any_active {
                        let _rec_len = r_reader.len().map_err(spill_io_error)?;
                        let right_rec = Record::decode(&mut r_reader).map_err(spill_io_error)?;
                        for &li in hits {
                            probe_one_right_row(
                                self,
                                li,
                                rseq,
                                &right_rec,
                                &mut matches_by_row,
                                &mut err_by_row,
                                &mut global_err,
                            );
                        }
                    } else {
                        r_reader.skip_bytes().map_err(spill_io_error)?;
                    }
                } else {
                    r_reader.skip_bytes().map_err(spill_io_error)?;
                }
            }
        }

        let mut null_right: Option<Record> = None;
        for li in 0..n {
            let mut row_matches = std::mem::take(&mut matches_by_row[li]);
            if row_matches.len() > 1 {
                row_matches.sort_unstable_by_key(|(rseq, _)| *rseq);
            }
            if let Some((err_rseq, err)) = err_by_row[li].take() {
                for (rseq, rec) in row_matches {
                    if rseq < err_rseq {
                        pending.push_back(rec);
                    }
                }
                return Ok(Some(err));
            }
            if row_matches.is_empty() && is_left_outer {
                let nr = null_right.get_or_insert_with(|| self.null_padded_right_record());
                pending.push_back(self.merge_unmatched_records(&batch[li], nr));
            } else {
                for (_, rec) in row_matches {
                    pending.push_back(rec);
                }
            }
        }
        Ok(None)
    }

    fn merge_records(&self, left: &Record, right: &Record) -> Record {
        if self.join_type == LogicalJoinType::Right {
            right.merge(left)
        } else {
            left.merge(right)
        }
    }

    fn merge_unmatched_records(&self, left: &Record, null_right: &Record) -> Record {
        if self.join_type == LogicalJoinType::Right {
            null_right.merge(left)
        } else {
            left.merge_unmatched(null_right)
        }
    }

    /// Ensure synthetic unit-test records without `ProjectionStream` bindings still expose
    /// key-path table aliases in `scopes` when evaluating residual predicates.
    fn residual_scopes(&self, merged: &Record, left: &Record, right: &Record) -> Option<Variables> {
        let needs_extra = |key_fields: &[ast::PathExpr], known_aliases: &[String]| {
            key_fields.iter().any(|path| {
                if let [PathSegment::AttrName(scope), _, ..] = path.path_segments.as_slice() {
                    !known_aliases.iter().any(|a| a == scope) && !merged.scopes().is_some_and(|s| s.contains_key(scope))
                } else {
                    false
                }
            })
        };
        if !needs_extra(&self.left_key_fields, &self.left_aliases)
            && !needs_extra(&self.right_key_fields, &self.right_aliases)
        {
            return None;
        }
        let mut scopes = merged.scopes().cloned().unwrap_or_default();
        add_join_scopes(&mut scopes, left, &self.left_key_fields, &self.left_aliases);
        add_join_scopes(&mut scopes, right, &self.right_key_fields, &self.right_aliases);
        Some(scopes)
    }
}

fn join_value(record: &Record, path: &ast::PathExpr, known_aliases: &[String]) -> Value {
    let value = record.get(path);
    if value == Value::Missing && path.path_segments.len() > 1 {
        if let Some(PathSegment::AttrName(scope)) = path.path_segments.first() {
            // A qualified table alias (`b.k`) must stay `Missing` when `b` is unmatched (`Null`),
            // came from an empty outer-join side, or simply lacks `k` — never strip `b.` to read
            // another table's bare `k` (`Join.scopedJoin_preserves_left_alias`).
            if known_aliases.iter().any(|a| a == scope)
                || record.scopes().is_some_and(|s| s.contains_key(scope))
                || record.to_variables().contains_key(scope)
            {
                return Value::Missing;
            }
        }
        record.get(&ast::PathExpr::new(path.path_segments[1..].to_vec()))
    } else {
        value
    }
}

fn encode_record_join_key(
    record: &Record,
    key_fields: &[ast::PathExpr],
    known_aliases: &[String],
    out: &mut Vec<u8>,
) -> bool {
    out.clear();
    for field in key_fields {
        let val = join_value(record, field, known_aliases);
        if matches!(val, Value::Null | Value::Missing) {
            return false;
        }
        crate::execution::group_key::encode_value(&val, out);
    }
    true
}

fn encode_right_spill_row(buf: &mut Vec<u8>, seq: u32, key: &[u8], rec: &Record, rec_buf: &mut Vec<u8>) {
    rec_buf.clear();
    rec.encode(rec_buf);
    buf.extend_from_slice(&seq.to_le_bytes());
    put_bytes(buf, key);
    put_bytes(buf, rec_buf);
}

fn decode_right_spill_row(reader: &mut SpillBlockReader) -> std::io::Result<(u32, Vec<u8>, Record)> {
    let seq = u32::from_le_bytes(reader.fixed()?);
    let key = reader.bytes()?;
    let _rec_len = reader.len()?;
    let rec = Record::decode(reader)?;
    Ok((seq, key, rec))
}

fn decode_left_spill_row(reader: &mut SpillBlockReader) -> std::io::Result<(u64, Vec<u8>, Record)> {
    let seq = u64::from_le_bytes(reader.fixed()?);
    let key = reader.bytes()?;
    let rec = Record::decode(reader)?;
    Ok((seq, key, rec))
}

type LoadedRowPartition = (
    Vec<(u32, Record)>,
    HashMap<Vec<u8>, SmallVec<[usize; 1]>>,
    MemoryReservation,
);

struct RowGraceBackend<'a> {
    stream: &'a HashJoinStream,
    null_right: Option<Record>,
    null_left: Option<Record>,
}

impl GraceBackend for RowGraceBackend<'_> {
    type OutputItem = Record;
    type PartitionTable = LoadedRowPartition;

    fn tracker(&self) -> &MemoryTracker {
        &self.stream.memory
    }

    fn is_outer(&self) -> bool {
        self.null_right.is_some()
    }

    fn is_right_outer(&self) -> bool {
        self.null_left.is_some()
    }

    fn try_load_right_partition(&self, right_seg: &SpillSegment) -> StreamResult<Option<Self::PartitionTable>> {
        let mut mem = MemoryReservation::new(self.stream.memory.clone());
        let mut records: Vec<(u32, Record)> = Vec::new();
        let mut table: HashMap<Vec<u8>, SmallVec<[usize; 1]>> = HashMap::new();
        let mut reader = SpillBlockReader::open(right_seg.clone());
        while !reader.is_exhausted() {
            let (right_seq, key, rec) = decode_right_spill_row(&mut reader).map_err(spill_io_error)?;
            let bytes = estimate_record(&rec).saturating_add(key.len()).saturating_add(80);
            if mem.is_enabled() && mem.add(bytes).is_err() {
                return Ok(None);
            }
            let idx = records.len();
            records.push((right_seq, rec));
            table.entry(key).or_default().push(idx);
        }
        for bucket in table.values_mut() {
            if bucket.len() > 1 {
                bucket.sort_unstable_by_key(|&i| records[i].0);
            }
        }
        Ok(Some((records, table, mem)))
    }

    fn repartition_right(
        &self,
        right_seg: SpillSegment,
        sub_parts: usize,
        sub_flush: usize,
        next_seed: u64,
    ) -> StreamResult<RightRepartition> {
        let mut sub_right = PartitionedSpillWriter::create(&self.stream.memory, sub_parts, sub_flush)?;
        let mut part_seen = vec![false; sub_parts];
        let mut non_empty_parts = 0usize;
        let mut first_key: Option<Vec<u8>> = None;
        let mut has_multiple_keys = false;
        let mut reader = SpillBlockReader::open(right_seg);
        let mut rec_buf = Vec::new();
        while !reader.is_exhausted() {
            let (right_seq, key, rec) = decode_right_spill_row(&mut reader).map_err(spill_io_error)?;
            if !has_multiple_keys {
                match &first_key {
                    None => first_key = Some(key.clone()),
                    Some(first) if first != &key => has_multiple_keys = true,
                    Some(_) => {}
                }
            }
            let p = (partition_hash(&key, next_seed) as usize) % sub_parts;
            if !part_seen[p] {
                part_seen[p] = true;
                non_empty_parts += 1;
            }
            encode_right_spill_row(sub_right.buf(p), right_seq, &key, &rec, &mut rec_buf);
            sub_right.maybe_flush(p)?;
        }
        Ok(RightRepartition {
            segments: sub_right.finish()?,
            non_empty_parts,
            has_multiple_keys,
        })
    }

    fn repartition_left(
        &self,
        left_seg: SpillSegment,
        sub_parts: usize,
        sub_flush: usize,
        next_seed: u64,
    ) -> StreamResult<Vec<Option<SpillSegment>>> {
        let mut sub_left = PartitionedSpillWriter::create(&self.stream.memory, sub_parts, sub_flush)?;
        let mut reader = SpillBlockReader::open(left_seg);
        while !reader.is_exhausted() {
            let (left_seq, key, rec) = decode_left_spill_row(&mut reader).map_err(spill_io_error)?;
            let p = (partition_hash(&key, next_seed) as usize) % sub_parts;
            let buf = sub_left.buf(p);
            buf.extend_from_slice(&left_seq.to_le_bytes());
            put_bytes(buf, &key);
            rec.encode(buf);
            sub_left.maybe_flush(p)?;
        }
        sub_left.finish()
    }

    fn probe_partition(
        &self,
        table: Option<Self::PartitionTable>,
        left_seg: SpillSegment,
        runs: &mut SpilledRuns,
        error_state: &mut GraceErrorState,
    ) -> StreamResult<()> {
        let (_, flush_bytes) = choose_hash_partitions(self.stream.memory.limit());
        let mut run_writer = runs.begin_run_with_flush(flush_bytes)?;
        let mut reader = SpillBlockReader::open(left_seg);
        let mut prev_seq: Option<u64> = None;
        let mut right_matched = match (&self.null_left, &table) {
            (Some(_), Some((right_records, _, _))) => vec![false; right_records.len()],
            _ => Vec::new(),
        };
        let mut any_cutoff_or_error = false;

        while !reader.is_exhausted() {
            let (left_seq, key, left_rec) = decode_left_spill_row(&mut reader).map_err(spill_io_error)?;
            debug_assert!(prev_seq.is_none_or(|p| p < left_seq));
            prev_seq = Some(left_seq);
            if error_state.exceeds_cutoff(left_seq) {
                any_cutoff_or_error = true;
                break;
            }
            let mut matched = false;
            let mut row_failed = false;
            if let Some((ref right_records, ref map, _)) = table {
                if let Some(indices) = map.get(&key) {
                    for &idx in indices {
                        let (right_seq, ref right_rec) = right_records[idx];
                        let merged = self.stream.merge_records(&left_rec, right_rec);
                        match self.stream.eval_residual_pair(&merged, &left_rec, right_rec) {
                            Ok(Some(true)) => {}
                            Ok(_) => continue,
                            Err(err) => {
                                error_state.record_at(left_seq, right_seq, err);
                                row_failed = true;
                                break;
                            }
                        }
                        matched = true;
                        if !right_matched.is_empty() {
                            right_matched[idx] = true;
                        }
                        (left_seq, right_seq, merged).encode(run_writer.row());
                        run_writer.end_row()?;
                    }
                }
            }
            if row_failed {
                // Any subsequent row in this partition has strictly larger `left_seq`.
                any_cutoff_or_error = true;
                break;
            }
            if !matched {
                if let Some(ref nr) = self.null_right {
                    let merged = self.stream.merge_unmatched_records(&left_rec, nr);
                    let unmatched_idx = if self.stream.check_absent_key_errors {
                        u32::MAX
                    } else {
                        0u32
                    };
                    (left_seq, unmatched_idx, merged).encode(run_writer.row());
                    run_writer.end_row()?;
                }
            }
        }
        if !any_cutoff_or_error && !error_state.exceeds_cutoff(u64::MAX) {
            if let (Some(nl), Some((right_records, _, _))) = (&self.null_left, &table) {
                for (idx, (right_seq, right_rec)) in right_records.iter().enumerate() {
                    if !right_matched[idx] {
                        let merged = nl.merge(right_rec);
                        (u64::MAX, *right_seq, merged).encode(run_writer.row());
                        run_writer.end_row()?;
                    }
                }
            }
        }
        run_writer.finish()?;
        Ok(())
    }

    fn emit_unmatched_right_segment(
        &self,
        right_seg: SpillSegment,
        runs: &mut SpilledRuns,
        error_state: &mut GraceErrorState,
    ) -> StreamResult<()> {
        let Some(nl) = &self.null_left else {
            return Ok(());
        };
        if error_state.exceeds_cutoff(u64::MAX) {
            return Ok(());
        }
        let (_, flush_bytes) = choose_hash_partitions(self.stream.memory.limit());
        let mut run_writer = runs.begin_run_with_flush(flush_bytes)?;
        let mut reader = SpillBlockReader::open(right_seg);
        while !reader.is_exhausted() {
            let (right_seq, _key, right_rec) = decode_right_spill_row(&mut reader).map_err(spill_io_error)?;
            let merged = nl.merge(&right_rec);
            (u64::MAX, right_seq, merged).encode(run_writer.row());
            run_writer.end_row()?;
        }
        run_writer.finish()?;
        Ok(())
    }
}

fn observe_record_for_residual(
    record: &Record,
    key_fields: &[ast::PathExpr],
    known_aliases: &[String],
    paths: &[ast::PathExpr],
    out: &mut [ValueSummary],
) {
    use crate::execution::batch::value_type_mask as vm;
    let vars = record.to_variables();
    let scopes = record.scopes();
    for (path, summary) in paths.iter().zip(out.iter_mut()) {
        let Some(first) = path.path_segments.first() else {
            continue;
        };
        match first {
            PathSegment::Hidden(_) => {}
            PathSegment::AttrName(root) => {
                if let Some(v) = vars.get(root) {
                    if path.path_segments.len() == 1 {
                        summary.observe(v);
                    } else {
                        let nested = common::types::apply_path_to_value(path, 1, v);
                        summary.observe(&nested);
                    }
                }
                if let Some(v) = scopes.and_then(|s| s.get(root)) {
                    if path.path_segments.len() == 1 {
                        summary.observe(v);
                    } else {
                        let nested = common::types::apply_path_to_value(path, 1, v);
                        summary.observe(&nested);
                    }
                } else if !known_aliases.iter().any(|a| a == root)
                    && key_fields.iter().any(|kf| {
                        kf.path_segments.len() > 1
                            && matches!(kf.path_segments.first(), Some(PathSegment::AttrName(s)) if s == root)
                    })
                {
                    if path.path_segments.len() == 1 {
                        summary.mask |= vm::OTHER;
                    } else {
                        let nested = common::types::get_value_by_path_expr_full(path, 1, vars, None, None, None, None);
                        summary.observe(&nested);
                    }
                }
            }
            PathSegment::ArrayIndex(root, idx) => {
                for container in [vars.get(root), scopes.and_then(|s| s.get(root))].into_iter().flatten() {
                    if let Value::Array(arr) = container {
                        if let Some(elem) = arr.get(*idx) {
                            if path.path_segments.len() == 1 {
                                summary.observe(elem);
                            } else {
                                let nested = common::types::apply_path_to_value(path, 1, elem);
                                summary.observe(&nested);
                            }
                        }
                    }
                }
            }
            PathSegment::Wildcard | PathSegment::WildcardAttr => {
                *summary = ValueSummary::ANY;
            }
        }
    }
}

fn add_join_scopes(scopes: &mut Variables, record: &Record, key_fields: &[ast::PathExpr], known_aliases: &[String]) {
    for path in key_fields {
        let [PathSegment::AttrName(scope), ..] = path.path_segments.as_slice() else {
            continue;
        };
        if path.path_segments.len() > 1 && !scopes.contains_key(scope) && !known_aliases.iter().any(|a| a == scope) {
            scopes.insert(scope.clone(), Value::Object(Box::new(record.to_variables().clone())));
        }
    }
}

impl RecordStream for HashJoinStream {
    fn plan_children(&self) -> Vec<PlanChild<'_>> {
        join_plan_children(Some(PlanChild::Row(self.left.as_ref())), self.right_plan.as_ref())
    }

    fn next(&mut self) -> StreamResult<Option<Record>> {
        if !self.built {
            self.build()?;
        }

        if self.spilled.is_some() {
            if matches!(self.spilled, Some(RowGraceJoinState::ReadyToProbe { .. })) {
                let Some(RowGraceJoinState::ReadyToProbe {
                    right_parts,
                    absent_right,
                    right_part_summaries,
                    absent_right_summaries,
                    num_parts,
                }) = self.spilled.take()
                else {
                    unreachable!()
                };
                if self.demand_driven && self.join_type != LogicalJoinType::Full {
                    self.spilled = Some(RowGraceJoinState::StreamingSpilled {
                        right_parts,
                        absent_right,
                        right_part_summaries,
                        absent_right_summaries,
                        num_parts,
                        pending: VecDeque::new(),
                        pending_error: None,
                        key_buf: Vec::new(),
                        cached_parts: VecDeque::new(),
                        oversized_parts: vec![false; num_parts],
                        batch_cap: 1,
                    });
                } else {
                    self.execute_grace_probe(
                        right_parts,
                        absent_right,
                        right_part_summaries,
                        absent_right_summaries,
                        num_parts,
                    )?;
                }
            }
            if matches!(self.spilled, Some(RowGraceJoinState::StreamingSpilled { .. })) {
                loop {
                    let Some(RowGraceJoinState::StreamingSpilled {
                        right_parts,
                        absent_right,
                        right_part_summaries,
                        absent_right_summaries,
                        num_parts,
                        mut pending,
                        mut pending_error,
                        mut key_buf,
                        mut cached_parts,
                        mut oversized_parts,
                        mut batch_cap,
                    }) = self.spilled.take()
                    else {
                        unreachable!()
                    };
                    if let Some(rec) = pending.pop_front() {
                        self.spilled = Some(RowGraceJoinState::StreamingSpilled {
                            right_parts,
                            absent_right,
                            right_part_summaries,
                            absent_right_summaries,
                            num_parts,
                            pending,
                            pending_error,
                            key_buf,
                            cached_parts,
                            oversized_parts,
                            batch_cap,
                        });
                        return Ok(Some(rec));
                    }
                    if let Some(err) = pending_error.take() {
                        return Err(err);
                    }
                    if self.left_exhausted {
                        return Ok(None);
                    }
                    let Some(first_record) = self.left.next()? else {
                        self.left_exhausted = true;
                        return Ok(None);
                    };
                    if !self.left_saw_any_row {
                        self.left_field_names = first_record.to_variables().keys().cloned().collect();
                        self.left_saw_any_row = true;
                    }
                    let mut batch = Vec::with_capacity(batch_cap.min(64));
                    let mut batch_bytes = estimate_record(&first_record);
                    batch.push(first_record);
                    let batch_budget = self
                        .memory
                        .limit()
                        .map(|limit| limit.saturating_sub(MIN_SPILL_HEADROOM).clamp(8 * 1024, 256 * 1024))
                        .unwrap_or(256 * 1024);
                    let mut left_err: Option<StreamError> = None;
                    while batch.len() < batch_cap && batch_bytes < batch_budget && self.left.has_buffered_input() {
                        match self.left.next() {
                            Ok(Some(rec)) => {
                                batch_bytes = batch_bytes.saturating_add(estimate_record(&rec));
                                batch.push(rec);
                            }
                            Ok(None) => {
                                self.left_exhausted = true;
                                break;
                            }
                            Err(err) => {
                                left_err = Some(err);
                                break;
                            }
                        }
                    }
                    if batch.len() > 1 {
                        while !cached_parts.is_empty()
                            && self
                                .memory
                                .available()
                                .is_some_and(|avail| avail < batch_bytes.saturating_add(MIN_SPILL_HEADROOM))
                        {
                            cached_parts.pop_front();
                        }
                    }
                    let join_err = self.probe_batch_streaming_spilled(
                        &batch,
                        &right_parts,
                        absent_right.as_ref(),
                        &right_part_summaries,
                        &absent_right_summaries,
                        num_parts,
                        &mut key_buf,
                        &mut cached_parts,
                        &mut oversized_parts,
                        &mut pending,
                    )?;
                    pending_error = join_err.or(left_err);
                    batch_cap = (batch_cap.saturating_mul(4)).min(4096);
                    self.spilled = Some(RowGraceJoinState::StreamingSpilled {
                        right_parts,
                        absent_right,
                        right_part_summaries,
                        absent_right_summaries,
                        num_parts,
                        pending,
                        pending_error,
                        key_buf,
                        cached_parts,
                        oversized_parts,
                        batch_cap,
                    });
                }
            }
            if let Some(RowGraceJoinState::Draining(drain)) = self.spilled.as_mut() {
                return drain.next_item();
            }
        }

        if self.left_exhausted {
            while self.right_unmatched_cursor < self.build_records.len() {
                let idx = self.right_unmatched_cursor;
                self.right_unmatched_cursor += 1;
                if !self.right_matched[idx] {
                    let null_left = self.null_padded_left_record();
                    return Ok(Some(null_left.merge(&self.build_records[idx])));
                }
            }
            return Ok(None);
        }

        let is_left_outer = matches!(
            self.join_type,
            LogicalJoinType::Left | LogicalJoinType::Right | LogicalJoinType::Full
        );
        let is_full = self.join_type == LogicalJoinType::Full;

        loop {
            // If we have pending matches from a previous probe, yield them (merging ascending
            // hash-matched and absent-key candidates when `check_absent_key_errors` is active).
            if let Some(left) = self.current_left.as_ref() {
                let next_cand: Option<(usize, bool)> = if self.current_left_absent {
                    (self.absent_cursor < self.build_records.len()).then(|| {
                        let idx = self.absent_cursor;
                        self.absent_cursor += 1;
                        (idx, true)
                    })
                } else if self.check_absent_key_errors && !self.current_left_skip_absent {
                    match (
                        self.current_match_indices.get(self.match_index).copied(),
                        self.absent_build_indices.get(self.absent_cursor).copied(),
                    ) {
                        (Some(b), Some(a)) if b < a => {
                            self.match_index += 1;
                            Some((b as usize, false))
                        }
                        (Some(_), Some(a)) => {
                            self.absent_cursor += 1;
                            Some((a as usize, true))
                        }
                        (Some(b), None) => {
                            self.match_index += 1;
                            Some((b as usize, false))
                        }
                        (None, Some(a)) => {
                            self.absent_cursor += 1;
                            Some((a as usize, true))
                        }
                        (None, None) => None,
                    }
                } else {
                    self.current_match_indices.get(self.match_index).map(|&b| {
                        self.match_index += 1;
                        (b as usize, false)
                    })
                };
                if let Some((right_idx, is_absent)) = next_cand {
                    let right = &self.build_records[right_idx];
                    if is_absent {
                        if self.equi_keys_not_false(left, right) {
                            let merged = self.merge_records(left, right);
                            let _ = self.eval_residual_pair(&merged, left, right)?;
                        }
                        continue;
                    }
                    let merged = self.merge_records(left, right);
                    if self.eval_residual_pair(&merged, left, right)? != Some(true) {
                        continue;
                    }

                    self.matched = true;
                    if is_full {
                        self.right_matched[right_idx] = true;
                    }
                    return Ok(Some(merged));
                }
            }

            // Finished scanning matches for current left row
            if self.current_left.is_some() && !self.matched {
                // LEFT / swapped RIGHT / FULL JOIN: emit NULL-padded right side for unmatched probe row
                if is_left_outer {
                    let left = self.current_left.take().unwrap();
                    let null_right = self.null_padded_right_record();
                    return Ok(Some(self.merge_unmatched_records(&left, &null_right)));
                }
                // INNER JOIN: just move on to next left row
            }

            // Get next left row
            match self.left.next()? {
                Some(left_record) => {
                    if !self.left_saw_any_row {
                        self.left_field_names = left_record.to_variables().keys().cloned().collect();
                        self.left_saw_any_row = true;
                    }
                    // Check for NULL/Missing keys on probe side
                    let has_null_key = self.left_key_fields.iter().any(|field| {
                        matches!(
                            join_value(&left_record, field, &self.left_aliases),
                            Value::Null | Value::Missing
                        )
                    });

                    if has_null_key {
                        let need_absent_scan = if self.check_absent_key_errors && !self.build_records.is_empty() {
                            self.left_probe_summaries.fill(ValueSummary::EMPTY);
                            if !self.residual_paths.is_empty() {
                                observe_record_for_residual(
                                    &left_record,
                                    &self.left_key_fields,
                                    &self.left_aliases,
                                    &self.residual_paths,
                                    &mut self.left_probe_summaries,
                                );
                            }
                            !self.residual_error_free_for_summaries(
                                &self.left_probe_summaries,
                                &self.right_all_summaries,
                            )
                        } else {
                            false
                        };
                        if need_absent_scan {
                            self.current_left = Some(left_record);
                            self.current_left_absent = true;
                            self.current_left_skip_absent = false;
                            self.current_match_indices.clear();
                            self.match_index = 0;
                            self.absent_cursor = 0;
                            self.matched = false;
                            continue;
                        }
                        // NULL keys never match
                        if is_left_outer {
                            let null_right = self.null_padded_right_record();
                            return Ok(Some(self.merge_unmatched_records(&left_record, &null_right)));
                        }
                        // INNER: skip this row entirely
                        continue;
                    }

                    let skip_absent = if self.check_absent_key_errors && !self.absent_build_indices.is_empty() {
                        self.left_probe_summaries.fill(ValueSummary::EMPTY);
                        if !self.residual_paths.is_empty() {
                            observe_record_for_residual(
                                &left_record,
                                &self.left_key_fields,
                                &self.left_aliases,
                                &self.residual_paths,
                                &mut self.left_probe_summaries,
                            );
                        }
                        self.residual_error_free_for_summaries(&self.left_probe_summaries, &self.right_absent_summaries)
                    } else {
                        true
                    };
                    let key = extract_key_with_aliases(&left_record, &self.left_key_fields, &self.left_aliases);
                    // Copy only the small index vec, not the full Records
                    self.current_match_indices = self.hash_table.get(&key).cloned().unwrap_or_else(SmallVec::new);
                    self.current_left = Some(left_record);
                    self.current_left_absent = false;
                    self.current_left_skip_absent = skip_absent;
                    self.match_index = 0;
                    self.absent_cursor = 0;
                    self.matched = false;
                }
                None => {
                    self.left_exhausted = true;
                    if is_full {
                        while self.right_unmatched_cursor < self.build_records.len() {
                            let idx = self.right_unmatched_cursor;
                            self.right_unmatched_cursor += 1;
                            if !self.right_matched[idx] {
                                let null_left = self.null_padded_left_record();
                                return Ok(Some(null_left.merge(&self.build_records[idx])));
                            }
                        }
                    }
                    return Ok(None);
                }
            }
        }
    }

    fn close(&self) {
        self.left.close();
    }
}
