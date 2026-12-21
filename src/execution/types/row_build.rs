//! Entry points that execute a plan, and the row pipeline for subtrees that cannot run
//! in batches.

use super::*;
use crate::common::row_count;
use crate::common::types::{DataSource, Variables};
use crate::execution::datasource::{ErrorTracker, ReaderBuilder};
use crate::execution::field_analysis::JsonProjection;
use crate::execution::stream::{
    CrossJoinStream, DistinctStream, ExceptStream, FilterStream, GroupByStream, HashJoinStream, InMemoryStream,
    IntersectStream, LeftJoinStream, LimitStream, LogFileStream, MapStream, OffsetStream, ProjectionStream,
    RecordStream, UnionStream, UnnestStream, build_setop_right_set,
};
use crate::functions::FunctionRegistry;
use crate::syntax::ast::PathExpr;
use std::cell::Cell;
use std::sync::Arc;

thread_local! {
    /// Active while constructing streams for a spooled multi-read `stdin` plan under
    /// `LOGQ_STDIN_ROW_READER=1` so rewriting `Stdin` to `File` preserves row-reader parity.
    static FORCE_ROW_PIPELINE: Cell<bool> = const { Cell::new(false) };
}

struct ForceRowGuard(bool);

impl ForceRowGuard {
    fn enter() -> Self {
        let prev = FORCE_ROW_PIPELINE.with(|c| c.replace(true));
        Self(prev)
    }
}

impl Drop for ForceRowGuard {
    fn drop(&mut self) {
        FORCE_ROW_PIPELINE.with(|c| c.set(self.0));
    }
}

/// Deterministic upper bound on worker parallelism to prevent overflow or runaway fan-out
/// from extreme `--threads` values (e.g. `usize::MAX`).
pub(crate) const MAX_THREADS: usize = 1024;

/// Normalize auto once at the query boundary; worker queues remain bounded.
pub(crate) fn resolve_threads(requested: usize) -> usize {
    if requested == 0 {
        std::thread::available_parallelism()
            .map_or(1, |n| n.get())
            .clamp(1, MAX_THREADS)
    } else {
        requested.min(MAX_THREADS)
    }
}

fn projected_reader(
    format: &str,
    bindings: &[crate::common::types::Binding],
    fields: Option<&JsonProjection>,
    scoped: Option<&crate::execution::field_analysis::ScopedProjections>,
    error_tracker: &ErrorTracker,
) -> ReaderBuilder {
    let builder = ReaderBuilder::new(format.to_string()).with_error_tracker(error_tracker.clone());
    if format == "jsonl" || crate::execution::datasource::is_delimited_format(format) {
        if let Some(fields) = fields {
            return builder.with_json_projection(fields.clone());
        }
        return builder;
    }
    if crate::execution::datasource::is_regex_format(format) {
        return builder;
    }
    // Fixed formats (`elb`, `alb`, `s3`, `squid`): prune unread fields on the row reader just
    // like `BatchScanOperator`, respecting single-table alias projections when present.
    match bindings {
        [] => match fields {
            Some(fields) => builder.with_json_projection(fields.clone()),
            None => builder,
        },
        [b] if b.path_expr.path_segments.is_empty() && b.idx_name.is_none() => {
            if let Some(alias_proj) = scoped.and_then(|sp| sp.by_alias.get(&b.name)) {
                return builder.with_json_projection(alias_proj.clone());
            }
            let Some(fields) = fields else {
                return builder;
            };
            use crate::execution::field_analysis::JsonFieldProjection;
            match fields.fields().get(&b.name) {
                Some(JsonFieldProjection::All) => builder,
                Some(JsonFieldProjection::Object(children)) => {
                    let mut names: Vec<String> = children.keys().cloned().collect();
                    if b.preserve_source {
                        names.extend(fields.names().iter().cloned());
                    }
                    builder.with_required_fields(names)
                }
                None if b.preserve_source => builder.with_required_fields(fields.names().to_vec()),
                None => builder.with_required_fields(Vec::new()),
            }
        }
        _ => builder,
    }
}

impl Node {
    /// A JSON prefix LIMIT must not parse or evaluate rows after the requested
    /// result, including plain column projections. Row Map/Filter/Distinct stages
    /// preserve that demand all the way to the reader, not merely an outer mask
    /// applied after a JSON batch has already been parsed.
    #[allow(clippy::too_many_arguments)]
    fn get_expression_prefix_rows(
        &self,
        variables: Variables,
        registry: Arc<FunctionRegistry>,
        threads: usize,
        memory: crate::execution::memory::MemoryTracker,
        error_tracker: &ErrorTracker,
        required_roots: Option<&JsonProjection>,
    ) -> CreateStreamResult<Box<dyn RecordStream>> {
        match self {
            Node::Map(named, source) => {
                let child = source.get_expression_prefix_rows(
                    variables.clone(),
                    registry.clone(),
                    threads,
                    memory,
                    error_tracker,
                    required_roots,
                )?;
                Ok(Box::new(MapStream::new(named.clone(), variables, child, registry)))
            }
            Node::Filter(source, formula) if !matches!(**source, Node::CrossJoin(..)) => {
                let child = source.get_expression_prefix_rows(
                    variables.clone(),
                    registry.clone(),
                    threads,
                    memory,
                    error_tracker,
                    required_roots,
                )?;
                Ok(Box::new(FilterStream::new(
                    *formula.clone(),
                    variables,
                    child,
                    registry,
                )))
            }
            Node::Distinct(source) => {
                let child = source.get_expression_prefix_rows(
                    variables,
                    registry,
                    threads,
                    memory.clone(),
                    error_tracker,
                    required_roots,
                )?;
                Ok(Box::new(DistinctStream::new_with_memory_tracker(child, memory)))
            }
            Node::Limit(count, source) => {
                if *count == 0 {
                    return Ok(Box::new(InMemoryStream::new(std::collections::VecDeque::new())));
                }
                let child = source.get_expression_prefix_rows(
                    variables,
                    registry,
                    threads,
                    memory,
                    error_tracker,
                    required_roots,
                )?;
                Ok(Box::new(LimitStream::new(*count, child)))
            }
            Node::Offset(count, source) => {
                let child = source.get_expression_prefix_rows(
                    variables,
                    registry,
                    threads,
                    memory,
                    error_tracker,
                    required_roots,
                )?;
                Ok(Box::new(OffsetStream::new(*count, child)))
            }
            Node::Alias(alias, preserve_bare, allow_bare_alias, source) => {
                let child_roots = source.required_json_projection(&variables);
                let child = source.get_expression_prefix_rows(
                    variables,
                    registry,
                    threads,
                    memory,
                    error_tracker,
                    child_roots.as_ref(),
                )?;
                let bindings = vec![crate::common::types::Binding {
                    path_expr: PathExpr::new(vec![]),
                    name: alias.clone(),
                    idx_name: None,
                    preserve_source: *preserve_bare,
                    allow_bare_alias: *allow_bare_alias,
                }];
                Ok(Box::new(ProjectionStream::new(child, bindings)))
            }
            Node::Filter(..)
            | Node::CrossJoin(..)
            | Node::LeftJoin(..)
            | Node::RightJoin(..)
            | Node::FullJoin(..)
            | Node::HashJoin { .. } => {
                let own_scoped = crate::execution::field_analysis::extract_scoped_projections(self);
                self.build_join_rows(
                    variables,
                    registry,
                    threads,
                    memory,
                    error_tracker,
                    required_roots,
                    own_scoped.as_ref(),
                    true,
                )
            }
            Node::Union(..) | Node::Intersect(..) | Node::Except(..) => {
                self.build_setop_rows(variables, registry, threads, memory, error_tracker, true)
            }
            _ => self.get_with_context(
                variables,
                registry,
                threads,
                memory,
                error_tracker,
                required_roots,
                None,
            ),
        }
    }

    pub fn get(
        &self,
        variables: Variables,
        registry: Arc<FunctionRegistry>,
        threads: usize,
    ) -> CreateStreamResult<Box<dyn RecordStream>> {
        self.get_with_memory_limit(variables, registry, threads, None)
    }

    pub fn get_with_memory_limit(
        &self,
        variables: Variables,
        registry: Arc<FunctionRegistry>,
        threads: usize,
        max_memory: Option<usize>,
    ) -> CreateStreamResult<Box<dyn RecordStream>> {
        self.get_with_memory_tracker(
            variables,
            registry,
            threads,
            crate::execution::memory::MemoryTracker::new(max_memory),
        )
    }

    pub(crate) fn required_json_projection(&self, _variables: &Variables) -> Option<JsonProjection> {
        crate::execution::field_analysis::extract_required_json_fields(self)
    }

    pub(crate) fn get_output_with_memory_limit(
        &self,
        variables: Variables,
        registry: Arc<FunctionRegistry>,
        threads: usize,
        max_memory: Option<usize>,
    ) -> CreateStreamResult<ExecutionStream> {
        self.get_output_with_options(variables, registry, threads, max_memory, ErrorTracker::default())
    }

    pub(crate) fn get_output_with_options(
        &self,
        variables: Variables,
        registry: Arc<FunctionRegistry>,
        threads: usize,
        max_memory: Option<usize>,
        error_tracker: ErrorTracker,
    ) -> CreateStreamResult<ExecutionStream> {
        self.get_execution_stream_with_memory_and_error_tracker(
            variables,
            registry,
            threads,
            crate::execution::memory::MemoryTracker::new(max_memory),
            error_tracker,
        )
    }

    pub(crate) fn get_execution_stream_with_memory_and_error_tracker(
        &self,
        variables: Variables,
        registry: Arc<FunctionRegistry>,
        threads: usize,
        memory: crate::execution::memory::MemoryTracker,
        error_tracker: ErrorTracker,
    ) -> CreateStreamResult<ExecutionStream> {
        let registry = registry.with_pinned_now(chrono::Utc::now().fixed_offset());
        let required_roots = self.required_json_projection(&variables);
        let scoped = crate::execution::field_analysis::extract_scoped_projections(self);
        self.get_execution_stream_with_context(
            variables,
            registry,
            resolve_threads(threads),
            memory,
            &error_tracker,
            required_roots.as_ref(),
            scoped.as_ref(),
        )
    }

    pub(crate) fn get_with_memory_tracker(
        &self,
        variables: Variables,
        registry: Arc<FunctionRegistry>,
        threads: usize,
        memory: crate::execution::memory::MemoryTracker,
    ) -> CreateStreamResult<Box<dyn RecordStream>> {
        self.get_with_memory_and_error_tracker(variables, registry, threads, memory, ErrorTracker::default())
    }

    pub(crate) fn get_with_memory_and_error_tracker(
        &self,
        variables: Variables,
        registry: Arc<FunctionRegistry>,
        threads: usize,
        memory: crate::execution::memory::MemoryTracker,
        error_tracker: ErrorTracker,
    ) -> CreateStreamResult<Box<dyn RecordStream>> {
        let registry = registry.with_pinned_now(chrono::Utc::now().fixed_offset());
        let required_roots = self.required_json_projection(&variables);
        let scoped = crate::execution::field_analysis::extract_scoped_projections(self);
        self.get_with_context(
            variables,
            registry,
            resolve_threads(threads),
            memory,
            &error_tracker,
            required_roots.as_ref(),
            scoped.as_ref(),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn get_with_context(
        &self,
        variables: Variables,
        registry: Arc<FunctionRegistry>,
        threads: usize,
        memory: crate::execution::memory::MemoryTracker,
        error_tracker: &ErrorTracker,
        required_roots: Option<&JsonProjection>,
        scoped: Option<&crate::execution::field_analysis::ScopedProjections>,
    ) -> CreateStreamResult<Box<dyn RecordStream>> {
        self.get_execution_stream_with_context(
            variables,
            registry,
            threads,
            memory,
            error_tracker,
            required_roots,
            scoped,
        )
        .map(ExecutionStream::into_rows)
    }

    #[allow(clippy::too_many_arguments)]
    fn get_execution_stream_with_context(
        &self,
        variables: Variables,
        registry: Arc<FunctionRegistry>,
        threads: usize,
        memory: crate::execution::memory::MemoryTracker,
        error_tracker: &ErrorTracker,
        required_roots: Option<&JsonProjection>,
        parent_scoped: Option<&crate::execution::field_analysis::ScopedProjections>,
    ) -> CreateStreamResult<ExecutionStream> {
        if let Node::Limit(count, _) = self {
            if *count == 0 {
                return Ok(ExecutionStream::Rows(Box::new(InMemoryStream::new(
                    std::collections::VecDeque::new(),
                ))));
            }
        }
        if self.stdin_reads() > 1 {
            let spool = stdin_spool::spool_stdin_to_tempfile()?;
            let spooled = self.with_stdin_rewritten_to_spool(&spool);
            let _force_row = (!crate::execution::datasource::stdin_reads_in_batches("")).then(ForceRowGuard::enter);
            return spooled.get_execution_stream_with_context(
                variables,
                registry,
                threads,
                memory,
                error_tracker,
                required_roots,
                parent_scoped,
            );
        }
        if self.has_subquery_formula() {
            let materialized = self.materialize_subqueries(&variables, &registry, threads, &memory, error_tracker)?;
            let mat_roots = materialized.required_json_projection(&variables);
            let mat_scoped = crate::execution::field_analysis::extract_scoped_projections(&materialized);
            return materialized.get_execution_stream_with_context(
                variables,
                registry,
                threads,
                memory,
                error_tracker,
                mat_roots.as_ref(),
                mat_scoped.as_ref(),
            );
        }
        if let Node::Limit(count, source) = self {
            if source.limit_requires_row_prefix(memory.limit()) {
                let child = source.get_expression_prefix_rows(
                    variables,
                    registry,
                    threads,
                    memory,
                    error_tracker,
                    required_roots,
                )?;
                return Ok(ExecutionStream::Rows(Box::new(LimitStream::new(*count, child))));
            }
        }
        let force_row = FORCE_ROW_PIPELINE.with(|c| c.get());
        // `SELECT *` over JSONL files: filter and sort on the columns those read, and decode
        // the full records only for the rows that are returned.
        if !force_row {
            if let Some(stream) = self.try_star_stream(&variables, &registry, threads, &memory, error_tracker) {
                return stream;
            }
        }
        // Try batch pipeline first for supported node patterns.
        // Skip for bare DataSource — the columnar round-trip (parse to columns →
        // BatchToRowAdapter back to rows) is slower than direct row-based parsing
        // when there's no downstream operator (Filter, GroupBy) that benefits.
        let own_scoped = crate::execution::field_analysis::extract_scoped_projections(self);
        let effective_scoped = parent_scoped.or(own_scoped.as_ref());
        if !force_row
            && !matches!(self, Node::DataSource(..))
            && self
                .batch_support_with_memory(
                    required_roots.is_some(),
                    own_scoped.as_ref(),
                    &variables,
                    memory.limit(),
                )
                .is_ok()
        {
            let required = self.compute_required_fields_for_batch();
            if let Some(batch_result) = self.try_get_batch(BatchPlanCtx {
                variables: &variables,
                registry: &registry,
                required_fields: required.as_deref(),
                options: BatchOptions {
                    threads,
                    json_fields: required_roots,
                    scoped_projections: own_scoped.as_ref(),
                    memory: &memory,
                    join_build: crate::execution::join_build::JoinBuild::Choose,
                    error_tracker,
                },
            }) {
                let batch_stream = batch_result?;
                return Ok(ExecutionStream::Batches(batch_stream));
            }
        }

        self.get_rows_with_context(
            variables,
            registry,
            threads,
            memory,
            error_tracker,
            required_roots,
            effective_scoped,
        )
        .map(ExecutionStream::Rows)
    }

    #[allow(clippy::too_many_arguments)]
    fn get_rows_with_context(
        &self,
        variables: Variables,
        registry: Arc<FunctionRegistry>,
        threads: usize,
        memory: crate::execution::memory::MemoryTracker,
        error_tracker: &ErrorTracker,
        required_roots: Option<&JsonProjection>,
        scoped: Option<&crate::execution::field_analysis::ScopedProjections>,
    ) -> CreateStreamResult<Box<dyn RecordStream>> {
        match self {
            Node::Filter(source, formula) if !matches!(**source, Node::CrossJoin(..)) => {
                let record_stream = source.get_with_context(
                    variables.clone(),
                    registry.clone(),
                    threads,
                    memory,
                    error_tracker,
                    required_roots,
                    scoped,
                )?;
                Ok(Box::new(FilterStream::new(
                    *formula.clone(),
                    variables,
                    record_stream,
                    registry,
                )))
            }
            Node::Map(named_list, source) => {
                let record_stream = source.get_with_context(
                    variables.clone(),
                    registry.clone(),
                    threads,
                    memory,
                    error_tracker,
                    required_roots,
                    scoped,
                )?;
                Ok(Box::new(MapStream::new(
                    named_list.clone(),
                    variables,
                    record_stream,
                    registry,
                )))
            }
            Node::DataSource(data_source, bindings) => {
                build_data_source_rows(data_source, bindings, required_roots, scoped, error_tracker)
            }
            Node::GroupBy(fields, named_aggregates, source) => {
                let record_stream = source.get_with_context(
                    variables.clone(),
                    registry.clone(),
                    threads,
                    memory.clone(),
                    error_tracker,
                    required_roots,
                    scoped,
                )?;
                Ok(Box::new(GroupByStream::new_with_memory_tracker(
                    fields.clone(),
                    variables.clone(),
                    Self::materialized_aggregate_inputs(named_aggregates, source, &variables),
                    record_stream,
                    registry,
                    memory,
                )))
            }
            Node::Limit(limit, source) => build_limit_rows(
                *limit,
                source,
                variables,
                registry,
                threads,
                memory,
                error_tracker,
                required_roots,
                scoped,
            ),
            Node::Offset(offset, source) => {
                let record_stream = source.get_with_context(
                    variables.clone(),
                    registry,
                    threads,
                    memory,
                    error_tracker,
                    required_roots,
                    scoped,
                )?;
                Ok(Box::new(OffsetStream::new(*offset, record_stream)))
            }
            Node::OrderBy(column_names, orderings, source) => {
                let record_stream = source.get_with_context(
                    variables.clone(),
                    registry,
                    threads,
                    memory.clone(),
                    error_tracker,
                    required_roots,
                    scoped,
                )?;
                Ok(crate::execution::sort_spill::sort_records(
                    record_stream,
                    column_names,
                    orderings,
                    &memory,
                    threads,
                )?)
            }
            Node::Distinct(source) => {
                let record_stream = source.get_with_context(
                    variables,
                    registry,
                    threads,
                    memory.clone(),
                    error_tracker,
                    required_roots,
                    scoped,
                )?;
                Ok(Box::new(DistinctStream::new_with_memory_tracker(record_stream, memory)))
            }
            Node::Filter(..)
            | Node::CrossJoin(..)
            | Node::LeftJoin(..)
            | Node::RightJoin(..)
            | Node::FullJoin(..)
            | Node::HashJoin { .. } => self.build_join_rows(
                variables,
                registry,
                threads,
                memory,
                error_tracker,
                required_roots,
                scoped,
                false,
            ),
            Node::Union(..) | Node::Intersect(..) | Node::Except(..) => {
                self.build_setop_rows(variables, registry, threads, memory, error_tracker, false)
            }
            Node::Alias(alias, preserve_bare, allow_bare_alias, child) => {
                let child_roots = child.required_json_projection(&variables);
                let child_stream = child.get_with_context(
                    variables,
                    registry,
                    threads,
                    memory,
                    error_tracker,
                    child_roots.as_ref(),
                    None,
                )?;
                let bindings = vec![crate::common::types::Binding {
                    path_expr: PathExpr::new(vec![]),
                    name: alias.clone(),
                    idx_name: None,
                    preserve_source: *preserve_bare,
                    allow_bare_alias: *allow_bare_alias,
                }];
                Ok(Box::new(ProjectionStream::new(child_stream, bindings)))
            }
            Node::Unnest {
                path,
                alias,
                idx_name,
                left_outer,
                condition,
                source,
            } => {
                let child_stream = source.get_with_context(
                    variables.clone(),
                    registry.clone(),
                    threads,
                    memory,
                    error_tracker,
                    None,
                    None,
                )?;
                Ok(Box::new(UnnestStream::new(
                    child_stream,
                    path.clone(),
                    alias.clone(),
                    idx_name.clone(),
                    *left_outer,
                    condition.as_deref().cloned(),
                    variables,
                    registry,
                )))
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn build_join_rows(
        &self,
        variables: Variables,
        registry: Arc<FunctionRegistry>,
        threads: usize,
        memory: crate::execution::memory::MemoryTracker,
        error_tracker: &ErrorTracker,
        required_roots: Option<&JsonProjection>,
        scoped: Option<&crate::execution::field_analysis::ScopedProjections>,
        prefix_demand: bool,
    ) -> CreateStreamResult<Box<dyn RecordStream>> {
        let open_probe_side = |probe: &Node| -> CreateStreamResult<Box<dyn RecordStream>> {
            if prefix_demand {
                let probe_roots = probe.required_json_projection(&variables);
                probe.get_expression_prefix_rows(
                    variables.clone(),
                    registry.clone(),
                    threads,
                    memory.clone(),
                    error_tracker,
                    probe_roots.as_ref(),
                )
            } else {
                probe.get_with_context(
                    variables.clone(),
                    registry.clone(),
                    threads,
                    memory.clone(),
                    error_tracker,
                    required_roots,
                    scoped,
                )
            }
        };
        // A cross join tests its pairs itself, before it merges them.
        let (join, filter) = match self {
            Node::Filter(join, formula) => (&**join, Some(formula)),
            join => (join, None),
        };
        match join {
            Node::CrossJoin(left, right) => {
                let left_stream = open_probe_side(left)?;
                let stream = CrossJoinStream::new_with_memory_tracker(
                    left_stream,
                    *right.clone(),
                    variables,
                    registry,
                    threads,
                    memory,
                )
                .with_error_tracker(error_tracker.clone());
                Ok(Box::new(match filter {
                    Some(formula) => stream.with_filter(*formula.clone()),
                    None => stream,
                }))
            }
            Node::RightJoin(left, right, condition) => {
                let mut orig_left_aliases = Vec::new();
                collect_table_aliases(left, &mut orig_left_aliases);
                let mut orig_right_aliases = Vec::new();
                collect_table_aliases(right, &mut orig_right_aliases);
                // Probe on original right (preserved) and materialize original left (nullable).
                let right_stream = open_probe_side(right)?;
                let stream = LeftJoinStream::new_right_with_memory_tracker(
                    right_stream,
                    *left.clone(),
                    variables,
                    *condition.clone(),
                    registry,
                    threads,
                    memory,
                )
                .with_error_tracker(error_tracker.clone());
                Ok(Box::new(
                    stream
                        .with_left_aliases(orig_right_aliases)
                        .with_right_aliases(orig_left_aliases),
                ))
            }
            Node::LeftJoin(left, right, condition) | Node::FullJoin(left, right, condition) => {
                let is_full = matches!(self, Node::FullJoin(..));
                let mut left_aliases = Vec::new();
                collect_table_aliases(left, &mut left_aliases);
                let mut right_aliases = Vec::new();
                collect_table_aliases(right, &mut right_aliases);
                let left_stream = open_probe_side(left)?;
                let stream = if is_full {
                    LeftJoinStream::new_full_with_memory_tracker(
                        left_stream,
                        *right.clone(),
                        variables,
                        *condition.clone(),
                        registry,
                        threads,
                        memory,
                    )
                } else {
                    LeftJoinStream::new_with_memory_tracker(
                        left_stream,
                        *right.clone(),
                        variables,
                        *condition.clone(),
                        registry,
                        threads,
                        memory,
                    )
                }
                .with_error_tracker(error_tracker.clone());
                Ok(Box::new(
                    stream.with_left_aliases(left_aliases).with_right_aliases(right_aliases),
                ))
            }
            Node::HashJoin {
                left,
                right,
                equi_keys,
                residual,
                join_type,
            } => {
                let mut left_aliases = Vec::new();
                collect_table_aliases(left, &mut left_aliases);
                let mut right_aliases = Vec::new();
                collect_table_aliases(right, &mut right_aliases);
                let left_is_stdin = left.stdin_reads() > 0;
                let left_stream = open_probe_side(left)?;
                let right_stream = right.get_with_context(
                    variables.clone(),
                    registry.clone(),
                    threads,
                    memory.clone(),
                    error_tracker,
                    required_roots,
                    scoped,
                )?;
                // Keep qualified keys so residual predicates can evaluate against
                // the same table scopes. HashJoinStream falls back to bare fields
                // only for unaliased source records.
                let left_key_fields: Vec<PathExpr> = equi_keys.iter().map(|(left, _)| left.clone()).collect();
                let right_key_fields: Vec<PathExpr> = equi_keys.iter().map(|(_, right)| right.clone()).collect();
                // Preserve the historical 512 MiB hash-build ceiling when no
                // query-wide limit was requested. Explicit limits share the
                // same tracker as every other materializing operator.
                let hash_memory = if memory.limit().is_some() {
                    memory
                } else {
                    crate::execution::memory::MemoryTracker::new(Some(512 * 1024 * 1024))
                };
                let mut stream = HashJoinStream::new_with_memory_tracker(
                    left_stream,
                    right_stream,
                    crate::execution::stream::RowHashJoinSpec {
                        left_key_fields,
                        right_key_fields,
                        residual: residual.as_ref().map(|r| *r.clone()),
                        join_type: *join_type,
                    },
                    hash_memory,
                    registry,
                )
                .with_left_aliases(left_aliases)
                .with_right_aliases(right_aliases)
                .with_variables(variables)
                .with_demand_driven(prefix_demand && left_is_stdin);
                // Build eagerly before streaming output starts, matching BatchHashJoinOperator,
                // IntersectStream, ExceptStream and OrderBy so failing build inputs do not emit
                // partial JSON (`[`).
                stream
                    .build_eagerly()
                    .map_err(|e| CreateStreamError::Stream(Box::new(e)))?;
                Ok(Box::new(stream))
            }
            _ => unreachable!("build_join_rows called on non-join node"),
        }
    }

    fn build_setop_rows(
        &self,
        variables: Variables,
        registry: Arc<FunctionRegistry>,
        threads: usize,
        memory: crate::execution::memory::MemoryTracker,
        error_tracker: &ErrorTracker,
        prefix_demand: bool,
    ) -> CreateStreamResult<Box<dyn RecordStream>> {
        match self {
            Node::Union(left, right, alignment) => {
                let left_roots = left.required_json_projection(&variables);
                let right_roots = right.required_json_projection(&variables);
                let left_stream = if prefix_demand && left.prefix_requires_row_scan() {
                    left.get_expression_prefix_rows(
                        variables.clone(),
                        registry.clone(),
                        threads,
                        memory.clone(),
                        error_tracker,
                        left_roots.as_ref(),
                    )?
                } else {
                    left.get_with_context(
                        variables.clone(),
                        registry.clone(),
                        threads,
                        memory.clone(),
                        error_tracker,
                        left_roots.as_ref(),
                        None,
                    )?
                };
                let right_node = (**right).clone();
                let right_prefix = prefix_demand && right_node.prefix_requires_row_scan();
                let right_error_tracker = error_tracker.clone();
                let union_memory = memory.clone();
                let make_right = Box::new(move || -> StreamResult<Box<dyn RecordStream>> {
                    let res = if right_prefix {
                        right_node.get_expression_prefix_rows(
                            variables,
                            registry,
                            threads,
                            memory,
                            &right_error_tracker,
                            right_roots.as_ref(),
                        )
                    } else {
                        right_node.get_with_context(
                            variables,
                            registry,
                            threads,
                            memory,
                            &right_error_tracker,
                            right_roots.as_ref(),
                            None,
                        )
                    };
                    res.map_err(StreamError::from)
                });
                Ok(Box::new(UnionStream::new_lazy(
                    left_stream,
                    make_right,
                    alignment.clone(),
                    union_memory,
                )))
            }
            Node::Intersect(left, right, all, alignment) => {
                let right_roots = right.required_json_projection(&variables);
                let left_roots = left.required_json_projection(&variables);
                let right_stream = right.get_with_context(
                    variables.clone(),
                    registry.clone(),
                    threads,
                    memory.clone(),
                    error_tracker,
                    right_roots.as_ref(),
                    None,
                )?;
                let right_set = build_setop_right_set(right_stream, &memory)?;
                let left_stream = if prefix_demand {
                    left.get_expression_prefix_rows(
                        variables,
                        registry,
                        threads,
                        memory.clone(),
                        error_tracker,
                        left_roots.as_ref(),
                    )?
                } else {
                    left.get_with_context(
                        variables,
                        registry,
                        threads,
                        memory.clone(),
                        error_tracker,
                        left_roots.as_ref(),
                        None,
                    )?
                };
                let demand_driven = prefix_demand && left.stdin_reads() > 0;
                Ok(Box::new(
                    IntersectStream::from_right_set(left_stream, right_set, *all, alignment.clone(), memory)
                        .with_demand_driven(demand_driven),
                ))
            }
            Node::Except(left, right, all, alignment) => {
                let right_roots = right.required_json_projection(&variables);
                let left_roots = left.required_json_projection(&variables);
                let right_stream = right.get_with_context(
                    variables.clone(),
                    registry.clone(),
                    threads,
                    memory.clone(),
                    error_tracker,
                    right_roots.as_ref(),
                    None,
                )?;
                let right_set = build_setop_right_set(right_stream, &memory)?;
                let left_stream = if prefix_demand {
                    left.get_expression_prefix_rows(
                        variables,
                        registry,
                        threads,
                        memory.clone(),
                        error_tracker,
                        left_roots.as_ref(),
                    )?
                } else {
                    left.get_with_context(
                        variables,
                        registry,
                        threads,
                        memory.clone(),
                        error_tracker,
                        left_roots.as_ref(),
                        None,
                    )?
                };
                let demand_driven = prefix_demand && left.stdin_reads() > 0;
                let except_stream: Box<dyn RecordStream> = Box::new(
                    ExceptStream::from_right_set(left_stream, right_set, *all, alignment.clone(), memory.clone())
                        .with_demand_driven(demand_driven),
                );
                if *all {
                    Ok(except_stream)
                } else {
                    Ok(Box::new(DistinctStream::new_with_memory_tracker(except_stream, memory)))
                }
            }
            _ => unreachable!("build_setop_rows called on non-setop node"),
        }
    }
}

fn build_data_source_rows(
    data_source: &DataSource,
    bindings: &[crate::common::types::Binding],
    required_roots: Option<&JsonProjection>,
    scoped: Option<&crate::execution::field_analysis::ScopedProjections>,
    error_tracker: &ErrorTracker,
) -> CreateStreamResult<Box<dyn RecordStream>> {
    let reader: Box<dyn crate::execution::datasource::RecordRead> = match data_source {
        DataSource::File(path, file_format, _table_name) => {
            Box::new(projected_reader(file_format, bindings, required_roots, scoped, error_tracker).with_path(path)?)
        }
        DataSource::Files(paths, file_format, _table_name) => {
            Box::new(projected_reader(file_format, bindings, required_roots, scoped, error_tracker).with_paths(paths))
        }
        DataSource::Stdin(file_format, _table_name) => {
            let stdin_reader = crate::execution::datasource::open_stdin()?;
            Box::new(
                projected_reader(file_format, bindings, required_roots, scoped, error_tracker)
                    .with_source_label("stdin")
                    .with_reader(stdin_reader)?,
            )
        }
        DataSource::SpooledStdin(spool, file_format, _table_name) => {
            let stdin_reader = crate::execution::datasource::open_spooled_stdin(spool)?;
            Box::new(
                projected_reader(file_format, bindings, required_roots, scoped, error_tracker)
                    .with_source_label("stdin")
                    .with_reader(stdin_reader)?,
            )
        }
    };
    let stream = LogFileStream::new(reader);
    if bindings.is_empty() {
        Ok(Box::new(stream))
    } else {
        Ok(Box::new(ProjectionStream::new(Box::new(stream), bindings.to_vec())))
    }
}

#[allow(clippy::too_many_arguments)]
fn build_limit_rows(
    limit: u64,
    source: &Node,
    variables: Variables,
    registry: Arc<FunctionRegistry>,
    threads: usize,
    memory: crate::execution::memory::MemoryTracker,
    error_tracker: &ErrorTracker,
    required_roots: Option<&JsonProjection>,
    scoped: Option<&crate::execution::field_analysis::ScopedProjections>,
) -> CreateStreamResult<Box<dyn RecordStream>> {
    if limit == 0 {
        // No row is needed, so none is read, built or evaluated (`Logq.runQuery_limit_zero`).
        return Ok(Box::new(InMemoryStream::new(std::collections::VecDeque::new())));
    }
    if let Node::OrderBy(column_names, orderings, order_source) = source {
        let record_stream = order_source.get_with_context(
            variables,
            registry,
            threads,
            memory.clone(),
            error_tracker,
            required_roots,
            scoped,
        )?;
        return Ok(crate::execution::sort_spill::top_n_records(
            record_stream,
            column_names,
            orderings,
            row_count(limit),
            0,
            &memory,
            threads,
        )?);
    }
    if let Node::Offset(offset, offset_source) = source {
        if let Node::OrderBy(column_names, orderings, order_source) = offset_source.as_ref() {
            let record_stream = order_source.get_with_context(
                variables,
                registry,
                threads,
                memory.clone(),
                error_tracker,
                required_roots,
                scoped,
            )?;
            return Ok(crate::execution::sort_spill::top_n_records(
                record_stream,
                column_names,
                orderings,
                row_count(limit),
                row_count(*offset),
                &memory,
                threads,
            )?);
        }
    }
    let record_stream = source.get_with_context(
        variables.clone(),
        registry,
        threads,
        memory,
        error_tracker,
        required_roots,
        scoped,
    )?;
    Ok(Box::new(LimitStream::new(limit, record_stream)))
}

/// Collect every table alias binding defined anywhere beneath `node` so multi-way row joins can
/// preserve all earlier left-side alias scope objects across colliding right-side fields.
fn collect_table_aliases(node: &Node, out: &mut Vec<String>) {
    match node {
        Node::DataSource(_, bindings) => {
            for binding in bindings {
                if !out.contains(&binding.name) {
                    out.push(binding.name.clone());
                }
            }
        }
        Node::Alias(alias, _, _, _) => {
            if !out.contains(alias) {
                out.push(alias.clone());
            }
        }
        Node::Unnest { alias, source, .. } => {
            collect_table_aliases(source, out);
            if !out.contains(alias) {
                out.push(alias.clone());
            }
        }
        Node::Filter(child, _)
        | Node::Map(_, child)
        | Node::GroupBy(_, _, child)
        | Node::Limit(_, child)
        | Node::Offset(_, child)
        | Node::OrderBy(_, _, child)
        | Node::Distinct(child) => collect_table_aliases(child, out),
        Node::CrossJoin(left, right)
        | Node::LeftJoin(left, right, _)
        | Node::RightJoin(left, right, _)
        | Node::FullJoin(left, right, _)
        | Node::HashJoin { left, right, .. }
        | Node::Union(left, right, _)
        | Node::Intersect(left, right, _, _)
        | Node::Except(left, right, _, _) => {
            collect_table_aliases(left, out);
            collect_table_aliases(right, out);
        }
    }
}
