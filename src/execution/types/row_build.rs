//! Entry points that execute a plan, and the row pipeline for subtrees that cannot run
//! in batches.

use super::*;
use crate::common::types::{DataSource, Variables};
use crate::execution::datasource::ReaderBuilder;
use crate::execution::field_analysis::JsonProjection;
use crate::execution::stream::{
    CrossJoinStream, DistinctStream, ExceptStream, FilterStream, GroupByStream, HashJoinStream, InMemoryStream,
    IntersectStream, LeftJoinStream, LimitStream, LogFileStream, MapStream, OffsetStream, ProjectionStream,
    RecordStream, UnionStream, build_setop_right_set,
};
use crate::functions::FunctionRegistry;
use crate::syntax::ast::PathExpr;
use std::sync::Arc;

/// Normalize auto once at the query boundary; worker queues remain bounded.
pub(crate) fn resolve_threads(requested: usize) -> usize {
    if requested == 0 {
        std::thread::available_parallelism().map_or(1, |n| n.get())
    } else {
        requested
    }
}

fn projected_reader(
    format: &str,
    bindings: &[crate::common::types::Binding],
    fields: Option<&JsonProjection>,
    scoped: Option<&crate::execution::field_analysis::ScopedProjections>,
    observer: Option<&Arc<crate::execution::semi_join::OuterAliasObserver>>,
) -> ReaderBuilder {
    let builder = ReaderBuilder::new(format.to_string()).with_outer_alias_observer(observer.cloned());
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
    fn get_expression_prefix_rows(
        &self,
        variables: Variables,
        registry: Arc<FunctionRegistry>,
        threads: usize,
        memory: crate::execution::memory::MemoryTracker,
        required_roots: Option<&JsonProjection>,
        observer: Option<&Arc<crate::execution::semi_join::OuterAliasObserver>>,
    ) -> CreateStreamResult<Box<dyn RecordStream>> {
        match self {
            Node::Map(named, source) => {
                let child = source.get_expression_prefix_rows(
                    variables.clone(),
                    registry.clone(),
                    threads,
                    memory,
                    required_roots,
                    observer,
                )?;
                Ok(Box::new(MapStream::new(named.clone(), variables, child, registry)))
            }
            Node::Filter(source, formula) => {
                let child = source.get_expression_prefix_rows(
                    variables.clone(),
                    registry.clone(),
                    threads,
                    memory,
                    required_roots,
                    observer,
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
                    required_roots,
                    observer,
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
                    required_roots,
                    observer,
                )?;
                Ok(Box::new(LimitStream::new(*count, child)))
            }
            Node::Offset(count, source) => {
                let child = source.get_expression_prefix_rows(
                    variables,
                    registry,
                    threads,
                    memory,
                    required_roots,
                    observer,
                )?;
                Ok(Box::new(OffsetStream::new(*count, child)))
            }
            Node::Alias(alias, preserve_bare, source) => {
                let mut child_roots = source.required_json_projection(&variables);
                if let Some(obs) = observer {
                    if let Some(ref mut proj) = child_roots {
                        for (alias, _) in obs.aliases() {
                            proj.include_root(alias);
                        }
                    }
                }
                let child = source.get_expression_prefix_rows(
                    variables,
                    registry,
                    threads,
                    memory,
                    child_roots.as_ref(),
                    observer,
                )?;
                let bindings = vec![crate::common::types::Binding {
                    path_expr: PathExpr::new(vec![]),
                    name: alias.clone(),
                    idx_name: None,
                    preserve_source: *preserve_bare,
                }];
                Ok(Box::new(ProjectionStream::new(child, bindings)))
            }
            _ => self.get_with_context(variables, registry, threads, memory, required_roots, None, observer),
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

    pub(crate) fn required_json_projection(&self, variables: &Variables) -> Option<JsonProjection> {
        crate::execution::field_analysis::extract_required_json_fields(self).map(|mut fields| {
            fields.retain_roots(|name| !variables.contains_key(name));
            fields
        })
    }

    pub(crate) fn get_output_with_memory_limit(
        &self,
        variables: Variables,
        registry: Arc<FunctionRegistry>,
        threads: usize,
        max_memory: Option<usize>,
    ) -> CreateStreamResult<ExecutionStream> {
        self.get_execution_stream_with_memory_tracker(
            variables,
            registry,
            threads,
            crate::execution::memory::MemoryTracker::new(max_memory),
        )
    }

    pub(crate) fn get_execution_stream_with_memory_tracker(
        &self,
        variables: Variables,
        registry: Arc<FunctionRegistry>,
        threads: usize,
        memory: crate::execution::memory::MemoryTracker,
    ) -> CreateStreamResult<ExecutionStream> {
        self.get_execution_stream_with_observer(variables, registry, threads, memory, None)
    }

    pub(crate) fn get_execution_stream_with_observer(
        &self,
        variables: Variables,
        registry: Arc<FunctionRegistry>,
        threads: usize,
        memory: crate::execution::memory::MemoryTracker,
        observer: Option<&Arc<crate::execution::semi_join::OuterAliasObserver>>,
    ) -> CreateStreamResult<ExecutionStream> {
        let mut required_roots = self.required_json_projection(&variables);
        let mut scoped = crate::execution::field_analysis::extract_scoped_projections(self);
        if let Some(obs) = observer {
            for (alias, _) in obs.aliases() {
                if let Some(ref mut proj) = required_roots {
                    proj.include_root(alias);
                }
                if let Some(ref mut sp) = scoped {
                    for proj in sp.by_alias.values_mut() {
                        proj.include_root(alias);
                    }
                }
            }
        }
        self.get_execution_stream_with_context(
            variables,
            registry,
            resolve_threads(threads),
            memory,
            required_roots.as_ref(),
            scoped.as_ref(),
            observer,
        )
    }

    pub(crate) fn get_with_memory_tracker(
        &self,
        variables: Variables,
        registry: Arc<FunctionRegistry>,
        threads: usize,
        memory: crate::execution::memory::MemoryTracker,
    ) -> CreateStreamResult<Box<dyn RecordStream>> {
        let required_roots = self.required_json_projection(&variables);
        let scoped = crate::execution::field_analysis::extract_scoped_projections(self);
        self.get_with_context(
            variables,
            registry,
            resolve_threads(threads),
            memory,
            required_roots.as_ref(),
            scoped.as_ref(),
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn get_with_context(
        &self,
        variables: Variables,
        registry: Arc<FunctionRegistry>,
        threads: usize,
        memory: crate::execution::memory::MemoryTracker,
        required_roots: Option<&JsonProjection>,
        scoped: Option<&crate::execution::field_analysis::ScopedProjections>,
        observer: Option<&Arc<crate::execution::semi_join::OuterAliasObserver>>,
    ) -> CreateStreamResult<Box<dyn RecordStream>> {
        self.get_execution_stream_with_context(variables, registry, threads, memory, required_roots, scoped, observer)
            .map(ExecutionStream::into_rows)
    }

    #[allow(clippy::too_many_arguments)]
    fn get_execution_stream_with_context(
        &self,
        variables: Variables,
        registry: Arc<FunctionRegistry>,
        threads: usize,
        memory: crate::execution::memory::MemoryTracker,
        required_roots: Option<&JsonProjection>,
        parent_scoped: Option<&crate::execution::field_analysis::ScopedProjections>,
        observer: Option<&Arc<crate::execution::semi_join::OuterAliasObserver>>,
    ) -> CreateStreamResult<ExecutionStream> {
        if let Node::Limit(count, _) = self {
            if *count == 0 {
                return Ok(ExecutionStream::Rows(Box::new(InMemoryStream::new(
                    std::collections::VecDeque::new(),
                ))));
            }
        }
        if self.has_subquery_formula() {
            let materialized = self.materialize_subqueries(&variables, &registry, threads, &memory)?;
            let mut mat_roots = materialized.required_json_projection(&variables);
            let mut mat_scoped = crate::execution::field_analysis::extract_scoped_projections(&materialized);
            if let Some(obs) = observer {
                for (alias, _) in obs.aliases() {
                    if let Some(ref mut proj) = mat_roots {
                        proj.include_root(alias);
                    }
                    if let Some(ref mut sp) = mat_scoped {
                        for proj in sp.by_alias.values_mut() {
                            proj.include_root(alias);
                        }
                    }
                }
            }
            return materialized.get_execution_stream_with_context(
                variables,
                registry,
                threads,
                memory,
                mat_roots.as_ref(),
                mat_scoped.as_ref(),
                observer,
            );
        }
        if let Node::Limit(count, source) = self {
            let join_may_spill = source.has_hash_join()
                && (memory
                    .limit()
                    .is_some_and(|b| b >= crate::execution::spill::MIN_HASH_SPILL_BUDGET)
                    || crate::execution::spill::spill_row_threshold("LOGQ_SPILL_JOIN_ROWS").is_some());
            if source.prefix_requires_row_scan() && !join_may_spill {
                let child = source.get_expression_prefix_rows(
                    variables,
                    registry,
                    threads,
                    memory,
                    required_roots,
                    observer,
                )?;
                return Ok(ExecutionStream::Rows(Box::new(LimitStream::new(*count, child))));
            }
        }
        // `SELECT *` over JSONL files: filter and sort on the columns those read, and decode
        // the full records only for the rows that are returned.
        if let Some(stream) = self.try_star_stream(&variables, &registry, threads, &memory, observer) {
            return stream;
        }
        // Try batch pipeline first for supported node patterns.
        // Skip for bare DataSource — the columnar round-trip (parse to columns →
        // BatchToRowAdapter back to rows) is slower than direct row-based parsing
        // when there's no downstream operator (Filter, GroupBy) that benefits.
        let mut own_scoped = crate::execution::field_analysis::extract_scoped_projections(self);
        if let Some(obs) = observer {
            if let Some(ref mut sp) = own_scoped {
                for (alias, _) in obs.aliases() {
                    for proj in sp.by_alias.values_mut() {
                        proj.include_root(alias);
                    }
                }
            }
        }
        let effective_scoped = parent_scoped.or(own_scoped.as_ref());
        if !matches!(self, Node::DataSource(..))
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
                required_fields: &required,
                options: BatchOptions {
                    threads,
                    json_fields: required_roots,
                    scoped_projections: own_scoped.as_ref(),
                    memory: &memory,
                    join_build: crate::execution::join_build::JoinBuild::Choose,
                    outer_alias_observer: observer,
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
            required_roots,
            effective_scoped,
            observer,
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
        required_roots: Option<&JsonProjection>,
        scoped: Option<&crate::execution::field_analysis::ScopedProjections>,
        observer: Option<&Arc<crate::execution::semi_join::OuterAliasObserver>>,
    ) -> CreateStreamResult<Box<dyn RecordStream>> {
        match self {
            Node::Filter(source, formula) => {
                let record_stream = source.get_with_context(
                    variables.clone(),
                    registry.clone(),
                    threads,
                    memory,
                    required_roots,
                    scoped,
                    observer,
                )?;
                let stream = FilterStream::new(*formula.clone(), variables, record_stream, registry);
                Ok(Box::new(stream))
            }
            Node::Map(named_list, source) => {
                let record_stream = source.get_with_context(
                    variables.clone(),
                    registry.clone(),
                    threads,
                    memory,
                    required_roots,
                    scoped,
                    observer,
                )?;

                let stream = MapStream::new(named_list.clone(), variables, record_stream, registry);

                Ok(Box::new(stream))
            }
            Node::DataSource(data_source, bindings) => match data_source {
                DataSource::File(path, file_format, _table_name) => {
                    let reader =
                        projected_reader(file_format, bindings, required_roots, scoped, observer).with_path(path)?;
                    let file_stream = LogFileStream::new(Box::new(reader));

                    if !bindings.is_empty() {
                        let stream = ProjectionStream::new(Box::new(file_stream), bindings.clone());

                        Ok(Box::new(stream))
                    } else {
                        Ok(Box::new(file_stream))
                    }
                }
                DataSource::Files(paths, file_format, _table_name) => {
                    let reader =
                        projected_reader(file_format, bindings, required_roots, scoped, observer).with_paths(paths);
                    let file_stream = LogFileStream::new(Box::new(reader));

                    if !bindings.is_empty() {
                        let stream = ProjectionStream::new(Box::new(file_stream), bindings.clone());
                        Ok(Box::new(stream))
                    } else {
                        Ok(Box::new(file_stream))
                    }
                }
                DataSource::Stdin(file_format, _table_name) => {
                    let stdin_reader = crate::execution::datasource::open_stdin()?;
                    let reader = projected_reader(file_format, bindings, required_roots, scoped, observer)
                        .with_source_label("stdin")
                        .with_reader(stdin_reader)?;
                    let stream = LogFileStream::new(Box::new(reader));
                    if bindings.is_empty() {
                        Ok(Box::new(stream))
                    } else {
                        Ok(Box::new(ProjectionStream::new(Box::new(stream), bindings.clone())))
                    }
                }
            },
            Node::GroupBy(fields, named_aggregates, source) => {
                let record_stream = source.get_with_context(
                    variables.clone(),
                    registry.clone(),
                    threads,
                    memory.clone(),
                    required_roots,
                    scoped,
                    observer,
                )?;
                let stream = GroupByStream::new_with_memory_tracker(
                    fields.clone(),
                    variables.clone(),
                    Self::materialized_aggregate_inputs(named_aggregates, source, &variables),
                    record_stream,
                    registry,
                    memory,
                );
                Ok(Box::new(stream))
            }
            Node::Limit(row_count, source) => {
                if *row_count == 0 {
                    // No row is needed, so none is read, built or evaluated (`Logq.runQuery_limit_zero`).
                    return Ok(Box::new(InMemoryStream::new(std::collections::VecDeque::new())));
                }
                if let Node::OrderBy(column_names, orderings, order_source) = source.as_ref() {
                    let mut record_stream = order_source.get_with_context(
                        variables,
                        registry,
                        threads,
                        memory.clone(),
                        required_roots,
                        scoped,
                        observer,
                    )?;
                    let mut top_n = crate::execution::prefix_sort::BoundedTopN::new_with_memory_tracker(
                        *row_count as usize,
                        column_names.clone(),
                        orderings.clone(),
                        memory,
                    );
                    while let Some(record) = record_stream.next()? {
                        top_n.try_push(record)?;
                    }
                    return Ok(Box::new(InMemoryStream::new(top_n.finish())));
                }
                if let Node::Offset(offset, offset_source) = source.as_ref() {
                    if let Node::OrderBy(column_names, orderings, order_source) = offset_source.as_ref() {
                        if let Some(bound) = (*offset as usize).checked_add(*row_count as usize) {
                            let mut record_stream = order_source.get_with_context(
                                variables,
                                registry,
                                threads,
                                memory.clone(),
                                required_roots,
                                scoped,
                                observer,
                            )?;
                            let mut top_n = crate::execution::prefix_sort::BoundedTopN::new_with_memory_tracker(
                                bound,
                                column_names.clone(),
                                orderings.clone(),
                                memory,
                            );
                            while let Some(record) = record_stream.next()? {
                                top_n.try_push(record)?;
                            }
                            let mut rows = top_n.finish();
                            let drop_count = (*offset as usize).min(rows.len());
                            rows.drain(..drop_count);
                            return Ok(Box::new(InMemoryStream::new(rows)));
                        }
                    }
                }
                let record_stream = source.get_with_context(
                    variables.clone(),
                    registry,
                    threads,
                    memory,
                    required_roots,
                    scoped,
                    observer,
                )?;
                let stream = LimitStream::new(*row_count, record_stream);
                Ok(Box::new(stream))
            }
            Node::Offset(offset, source) => {
                let record_stream = source.get_with_context(
                    variables.clone(),
                    registry,
                    threads,
                    memory,
                    required_roots,
                    scoped,
                    observer,
                )?;
                Ok(Box::new(OffsetStream::new(*offset, record_stream)))
            }
            Node::OrderBy(column_names, orderings, source) => {
                let record_stream = source.get_with_context(
                    variables.clone(),
                    registry,
                    threads,
                    memory.clone(),
                    required_roots,
                    scoped,
                    observer,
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
                    required_roots,
                    scoped,
                    observer,
                )?;
                Ok(Box::new(DistinctStream::new_with_memory_tracker(record_stream, memory)))
            }
            Node::CrossJoin(left, right) => {
                let mut left_aliases = Vec::new();
                collect_table_aliases(left, &mut left_aliases);
                let left_stream = left.get_with_context(
                    variables.clone(),
                    registry.clone(),
                    threads,
                    memory.clone(),
                    required_roots,
                    scoped,
                    observer,
                )?;
                let right_node = *right.clone();
                let right_variables = variables;
                Ok(Box::new(
                    CrossJoinStream::new_with_memory_tracker(
                        left_stream,
                        right_node,
                        right_variables,
                        registry,
                        threads,
                        memory,
                    )
                    .with_left_aliases(left_aliases),
                ))
            }
            Node::LeftJoin(left, right, condition) => {
                let mut left_aliases = Vec::new();
                collect_table_aliases(left, &mut left_aliases);
                let mut right_aliases = Vec::new();
                collect_table_aliases(right, &mut right_aliases);
                let left_stream = left.get_with_context(
                    variables.clone(),
                    registry.clone(),
                    threads,
                    memory.clone(),
                    required_roots,
                    scoped,
                    observer,
                )?;
                let right_node = *right.clone();
                let right_variables = variables;
                Ok(Box::new(
                    LeftJoinStream::new_with_memory_tracker(
                        left_stream,
                        right_node,
                        right_variables,
                        *condition.clone(),
                        registry,
                        threads,
                        memory,
                    )
                    .with_left_aliases(left_aliases)
                    .with_right_aliases(right_aliases),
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
                let left_stream = left.get_with_context(
                    variables.clone(),
                    registry.clone(),
                    threads,
                    memory.clone(),
                    required_roots,
                    scoped,
                    observer,
                )?;
                let right_stream = right.get_with_context(
                    variables.clone(),
                    registry.clone(),
                    threads,
                    memory.clone(),
                    required_roots,
                    scoped,
                    observer,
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
                .with_right_aliases(right_aliases);
                // Build eagerly before streaming output starts, matching BatchHashJoinOperator,
                // IntersectStream, ExceptStream and OrderBy so failing build inputs do not emit
                // partial JSON (`[`).
                stream
                    .build_eagerly()
                    .map_err(|e| CreateStreamError::Stream(Box::new(e)))?;
                Ok(Box::new(stream))
            }
            Node::Union(left, right) => {
                let mut left_roots = left.required_json_projection(&variables);
                let mut right_roots = right.required_json_projection(&variables);
                if let Some(obs) = observer {
                    for (alias, _) in obs.aliases() {
                        if let Some(ref mut proj) = left_roots {
                            proj.include_root(alias);
                        }
                        if let Some(ref mut proj) = right_roots {
                            proj.include_root(alias);
                        }
                    }
                }
                let left_stream = left.get_with_context(
                    variables.clone(),
                    registry.clone(),
                    threads,
                    memory.clone(),
                    left_roots.as_ref(),
                    None,
                    observer,
                )?;
                let right_node = (**right).clone();
                let right_observer = observer.cloned();
                let make_right = Box::new(move || -> StreamResult<Box<dyn RecordStream>> {
                    right_node
                        .get_with_context(
                            variables,
                            registry,
                            threads,
                            memory,
                            right_roots.as_ref(),
                            None,
                            right_observer.as_ref(),
                        )
                        .map_err(StreamError::from)
                });
                Ok(Box::new(UnionStream::new_lazy(left_stream, make_right)))
            }
            Node::Intersect(left, right, all) => {
                let mut right_roots = right.required_json_projection(&variables);
                let mut left_roots = left.required_json_projection(&variables);
                if let Some(obs) = observer {
                    for (alias, _) in obs.aliases() {
                        if let Some(ref mut proj) = right_roots {
                            proj.include_root(alias);
                        }
                        if let Some(ref mut proj) = left_roots {
                            proj.include_root(alias);
                        }
                    }
                }
                let right_stream = right.get_with_context(
                    variables.clone(),
                    registry.clone(),
                    threads,
                    memory.clone(),
                    right_roots.as_ref(),
                    None,
                    observer,
                )?;
                let right_set = build_setop_right_set(right_stream, &memory)?;
                let left_stream = left.get_with_context(
                    variables,
                    registry,
                    threads,
                    memory,
                    left_roots.as_ref(),
                    None,
                    observer,
                )?;
                Ok(Box::new(IntersectStream::from_right_set(left_stream, right_set, *all)))
            }
            Node::Except(left, right, all) => {
                let mut right_roots = right.required_json_projection(&variables);
                let mut left_roots = left.required_json_projection(&variables);
                if let Some(obs) = observer {
                    for (alias, _) in obs.aliases() {
                        if let Some(ref mut proj) = right_roots {
                            proj.include_root(alias);
                        }
                        if let Some(ref mut proj) = left_roots {
                            proj.include_root(alias);
                        }
                    }
                }
                let right_stream = right.get_with_context(
                    variables.clone(),
                    registry.clone(),
                    threads,
                    memory.clone(),
                    right_roots.as_ref(),
                    None,
                    observer,
                )?;
                let right_set = build_setop_right_set(right_stream, &memory)?;
                let left_stream = left.get_with_context(
                    variables,
                    registry,
                    threads,
                    memory.clone(),
                    left_roots.as_ref(),
                    None,
                    observer,
                )?;
                let except_stream: Box<dyn RecordStream> =
                    Box::new(ExceptStream::from_right_set(left_stream, right_set, *all));
                if *all {
                    Ok(except_stream)
                } else {
                    Ok(Box::new(DistinctStream::new_with_memory_tracker(except_stream, memory)))
                }
            }
            Node::Alias(alias, preserve_bare, child) => {
                let mut child_roots = child.required_json_projection(&variables);
                if let Some(obs) = observer {
                    if let Some(ref mut proj) = child_roots {
                        for (alias, _) in obs.aliases() {
                            proj.include_root(alias);
                        }
                    }
                }
                let child_stream = child.get_with_context(
                    variables,
                    registry,
                    threads,
                    memory,
                    child_roots.as_ref(),
                    None,
                    observer,
                )?;
                let bindings = vec![crate::common::types::Binding {
                    path_expr: PathExpr::new(vec![]),
                    name: alias.clone(),
                    idx_name: None,
                    preserve_source: *preserve_bare,
                }];
                Ok(Box::new(ProjectionStream::new(child_stream, bindings)))
            }
        }
    }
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
        Node::Alias(alias, _, _) => {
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
        | Node::HashJoin { left, right, .. }
        | Node::Union(left, right)
        | Node::Intersect(left, right, _)
        | Node::Except(left, right, _) => {
            collect_table_aliases(left, out);
            collect_table_aliases(right, out);
        }
    }
}
