//! Unified morsel-driven parallel pipeline planner.
//!
//! Decomposes composable subtrees (`DataSource -> [HashJoin | Filter | Map]*`) into a
//! [`PipelineSource`] and bottom-up [`WorkerOp`] chain, then attaches the requested
//! parallel sink (streaming, aggregation, distinct, or top-N).

use crate::common::types::{DataSource, Variables};
use crate::execution::batch::{BatchStream, ColumnScope};
use crate::execution::batch_expression::BoundFormula;
use crate::execution::batch_groupby::BatchGroupByOperator;
use crate::execution::batch_hash_join::HashJoinTable;
use crate::execution::batch_orderby::BatchOrderByOperator;
use crate::execution::batch_project::BatchExpressionOperator;
use crate::execution::batch_scan::FixedScanMode;
use crate::execution::field_analysis::ScopedProjections;
use crate::execution::log_schema::LogSchema;
use crate::execution::parallel::{self, TopNPruneSpec};
use crate::execution::pipeline::operators::{WorkerOp, chain_schema_and_scopes, wrap_chain};
use crate::execution::pipeline::sinks::{MorselAggregateStream, MorselStreamingStream};
use crate::execution::pipeline::source::{MorselSplit, PipelineSource};
use crate::execution::regex_batch_scan::RegexScan;
use crate::execution::types::{
    BatchOptions, CreateStreamError, CreateStreamResult, Expression, Formula, LogicalJoinType, Named, NamedAggregate,
    Node, Ordering, PARALLEL_TOP_N_MAX_LIMIT,
};
use crate::functions::FunctionRegistry;
use crate::syntax::ast::{PathExpr, PathSegment};
use std::sync::Arc;

enum RawStage<'a> {
    Filter(&'a Formula),
    Map(&'a [Named]),
    HashJoin {
        right: &'a Node,
        equi_keys: &'a [(PathExpr, PathExpr)],
        residual: Option<&'a Formula>,
        join_type: LogicalJoinType,
        /// The reader of the fixed-format sources below the join.
        fixed_scan: FixedScanMode,
    },
}

/// Whether `named_list` consists exclusively of direct column moves (`x`, `alias.x`, or `*`).
pub(crate) fn is_simple_projection(named_list: &[Named], scoped: Option<&ScopedProjections>) -> bool {
    named_list.iter().all(|named| match named {
        Named::Expression(Expression::Variable(path), _) => match path.path_segments.as_slice() {
            [PathSegment::AttrName(_)] => true,
            [PathSegment::AttrName(alias), PathSegment::AttrName(_)] => {
                scoped.is_some_and(|sp| sp.by_alias.contains_key(alias))
            }
            _ => false,
        },
        Named::Star => true,
        _ => false,
    })
}

/// Peel off composable `Map`, `Filter`, and `HashJoin` stages down to a parallelizable `DataSource`.
///
/// Validates leaf parallelizability BEFORE building any join right-hand hash tables so
/// small/sequential plans never execute build sides twice.
///
/// `options` are those of `node`'s parent (see `BatchOptions::below`).
#[allow(clippy::too_many_arguments)]
fn extract_pipeline(
    node: &Node,
    variables: &Variables,
    registry: &Arc<FunctionRegistry>,
    required_fields: &[usize],
    options: BatchOptions<'_>,
    allow_gzip: bool,
    allow_multi_files: bool,
    allow_star: bool,
) -> Option<CreateStreamResult<(PipelineSource, Vec<WorkerOp>)>> {
    let BatchOptions {
        threads,
        json_fields,
        scoped_projections,
        memory,
        fixed_scan,
    } = options;
    if threads <= 1 {
        return None;
    }

    // Walk downward collecting stages top-down.
    let mut stages_top_down: Vec<RawStage<'_>> = Vec::new();
    let mut current = node;
    let mut fixed_scan = fixed_scan;
    loop {
        fixed_scan = current.fixed_scan_below(fixed_scan, json_fields.is_some(), variables);
        match current {
            Node::Filter(child, formula) => {
                stages_top_down.push(RawStage::Filter(formula));
                current = child.as_ref();
            }
            Node::Map(named_list, child) => {
                let has_star = named_list.iter().any(|n| matches!(n, Named::Star));
                // Bare `SELECT *` over a raw DataSource avoids a column-to-row round trip,
                // and worker-local grouping/distinct/top-N require explicit column lists.
                if has_star && (!allow_star || matches!(child.as_ref(), Node::DataSource(..))) {
                    return None;
                }
                stages_top_down.push(RawStage::Map(named_list));
                current = child.as_ref();
            }
            Node::HashJoin {
                left,
                right,
                equi_keys,
                residual,
                join_type,
            } => {
                if equi_keys.is_empty() || scoped_projections.is_none() {
                    return None;
                }
                if residual.as_ref().is_some_and(|r| !BoundFormula::supports(r)) {
                    return None;
                }
                stages_top_down.push(RawStage::HashJoin {
                    right: right.as_ref(),
                    equi_keys,
                    residual: residual.as_deref(),
                    join_type: *join_type,
                    fixed_scan,
                });
                current = left.as_ref();
            }
            Node::DataSource(..) => break,
            _ => return None,
        }
    }

    let Node::DataSource(datasource, bindings) = current else {
        return None;
    };
    let single_alias: Option<(String, bool)> = match bindings.as_slice() {
        [] => None,
        [b] if b.path_expr.path_segments.is_empty() && b.idx_name.is_none() => {
            Some((b.name.clone(), b.preserve_source))
        }
        _ => return None,
    };

    // Reverse to bottom-up order (from leaf DataSource upward).
    stages_top_down.reverse();

    for stage in &stages_top_down {
        if let RawStage::Map(named_list) = stage {
            if !is_simple_projection(named_list, scoped_projections) && !BatchExpressionOperator::supports(named_list) {
                return None;
            }
        }
    }

    // Resolve JSON projection for the leaf source (scoped alias projection or unscoped query projection).
    let leaf_json_proj = match &single_alias {
        Some((alias, _)) => scoped_projections.and_then(|sp| sp.by_alias.get(alias)),
        None => json_fields,
    };

    // A regex-format scan reads the leaf's root names; an unaliased query that reads whole
    // records (`SELECT *` above a filter) has no projection and reads every capture.
    let regex_scan = |format: &str| -> Option<CreateStreamResult<RegexScan>> {
        let names = match &single_alias {
            Some(_) => Some(leaf_json_proj?.names()),
            None => leaf_json_proj.map(|projection| projection.names()),
        };
        // The row reader fails a definition file it cannot use with `Reader Error`.
        Some(RegexScan::new(format, names).map_err(|_| CreateStreamError::Reader))
    };

    // For fixed-format scans without an alias binding, a Filter directly above DataSource is
    // pushed into BatchScanOperator so rejected rows skip parsing non-filter columns.
    let mut pushed_fixed_filter: Option<&Formula> = None;
    let mut ops_start_idx = 0;

    let source = match datasource {
        DataSource::File(path, format, _) => {
            let is_json = format == "jsonl";
            if is_json
                && allow_gzip
                && memory.limit().is_none()
                && path.metadata().is_ok_and(|m| m.is_file())
                && crate::execution::datasource::path_is_gzip(path).unwrap_or(false)
            {
                PipelineSource::GzipJson {
                    path: path.clone(),
                    projection: leaf_json_proj?.clone(),
                }
            } else {
                let input = parallel::open_parallel_input(path)?;
                if is_json {
                    PipelineSource::FileJson {
                        input,
                        projection: leaf_json_proj?.clone(),
                    }
                } else if crate::execution::datasource::is_regex_format(format) {
                    match regex_scan(format)? {
                        Ok(scan) => PipelineSource::FileRegex { input, scan },
                        Err(error) => return Some(Err(error)),
                    }
                } else {
                    if crate::execution::datasource::is_dynamic_format(format) {
                        return None;
                    }
                    let schema = LogSchema::from_format(format);
                    if single_alias.is_none() {
                        if let Some(RawStage::Filter(formula)) = stages_top_down.first() {
                            pushed_fixed_filter = Some(formula);
                            ops_start_idx = 1;
                        }
                    }
                    let filter_fields = pushed_fixed_filter
                        .map(|formula| crate::execution::field_analysis::extract_fields_from_formula(formula, &schema))
                        .unwrap_or_default();
                    let mut all_fields = match &single_alias {
                        Some((alias, _)) => scoped_projections?.fixed_fields_for(alias, &schema),
                        None => required_fields.to_vec(),
                    };
                    for &fi in &filter_fields {
                        if !all_fields.contains(&fi) {
                            all_fields.push(fi);
                        }
                    }
                    all_fields.sort();
                    all_fields.dedup();
                    if all_fields.is_empty() && single_alias.is_none() {
                        all_fields = (0..schema.field_count()).collect();
                    }
                    let pushed_predicate =
                        pushed_fixed_filter.map(|formula| (formula.clone(), variables.clone(), registry.clone()));
                    PipelineSource::FileFixed {
                        input,
                        schema,
                        projected_fields: all_fields,
                        filter_fields,
                        pushed_predicate,
                        mode: fixed_scan,
                    }
                }
            }
        }
        DataSource::Files(paths, format, _) if format == "jsonl" => {
            if paths.is_empty()
                || !paths
                    .iter()
                    .all(|path| path.metadata().is_ok_and(|metadata| metadata.is_file()))
            {
                return None;
            }
            if paths.len() == 1 && !allow_gzip {
                PipelineSource::FileJson {
                    input: parallel::open_parallel_input(&paths[0])?,
                    projection: leaf_json_proj?.clone(),
                }
            } else if allow_multi_files {
                PipelineSource::JsonFiles {
                    paths: Arc::new(paths.clone()),
                    projection: leaf_json_proj?.clone(),
                }
            } else {
                return None;
            }
        }
        DataSource::Files(paths, format, _) if crate::execution::datasource::is_regex_format(format) => {
            if paths.is_empty()
                || !paths
                    .iter()
                    .all(|path| path.metadata().is_ok_and(|metadata| metadata.is_file()))
            {
                return None;
            }
            // One large plain file is split into ranges; otherwise each shard is one task.
            let input = match paths.as_slice() {
                [path] => parallel::open_parallel_input(path),
                _ => None,
            };
            if input.is_none() && !allow_multi_files {
                return None;
            }
            let scan = match regex_scan(format)? {
                Ok(scan) => scan,
                Err(error) => return Some(Err(error)),
            };
            match input {
                Some(input) => PipelineSource::FileRegex { input, scan },
                None => PipelineSource::RegexFiles {
                    paths: Arc::new(paths.clone()),
                    scan,
                },
            }
        }
        _ => return None,
    };

    // Compile bottom-up stages into WorkerOps, building any join hash tables now that the
    // parallel leaf source is confirmed eligible.
    let mut current_schema = source.schema();
    let mut current_scopes: Vec<ColumnScope> = Vec::new();
    let mut ops = Vec::with_capacity(stages_top_down.len() + usize::from(single_alias.is_some()));

    if let Some((alias, preserve_bare)) = single_alias {
        let op = WorkerOp::AttachScope { alias, preserve_bare };
        let (next_schema, next_scopes) = op.output_schema_and_scopes(&current_schema, &current_scopes);
        current_schema = next_schema;
        current_scopes = next_scopes;
        ops.push(op);
    }

    let shared_scoped: Option<Arc<ScopedProjections>> = scoped_projections.cloned().map(Arc::new);

    for stage in &stages_top_down[ops_start_idx..] {
        let op = match stage {
            RawStage::HashJoin {
                right,
                equi_keys,
                residual,
                join_type,
                fixed_scan,
            } => {
                let right_fields = right.compute_required_fields_for_batch();
                let join_options = BatchOptions {
                    fixed_scan: *fixed_scan,
                    ..options
                };
                let right_stream =
                    match right.try_get_batch_limited(variables, registry, &right_fields, None, join_options) {
                        Some(Ok(stream)) => stream,
                        Some(Err(err)) => return Some(Err(err)),
                        None => return None,
                    };
                let left_keys: Vec<PathExpr> = equi_keys.iter().map(|(l, _)| l.clone()).collect();
                let right_keys: Vec<PathExpr> = equi_keys.iter().map(|(_, r)| r.clone()).collect();
                let table = match HashJoinTable::build(right_stream, &right_keys, memory.clone()) {
                    Ok(t) => t,
                    Err(err) => return Some(Err(CreateStreamError::Stream(Box::new(err)))),
                };
                WorkerOp::HashJoinProbe {
                    table,
                    left_key_fields: left_keys,
                    residual: residual.cloned(),
                    join_type: *join_type,
                    projections: shared_scoped.clone(),
                    scope: variables.clone(),
                    registry: registry.clone(),
                }
            }
            RawStage::Filter(formula) => WorkerOp::Filter {
                formula: (*formula).clone(),
                scope: variables.clone(),
                registry: registry.clone(),
            },
            RawStage::Map(named_list) => {
                if is_simple_projection(named_list, scoped_projections) {
                    let mut projection = Vec::new();
                    for named in *named_list {
                        match named {
                            Named::Star => {
                                projection.extend(
                                    current_schema
                                        .names
                                        .iter()
                                        .map(|n| (PathExpr::new(vec![PathSegment::AttrName(n.clone())]), n.clone())),
                                );
                            }
                            Named::Expression(Expression::Variable(path), alias) => {
                                let default_name = match path.path_segments.last() {
                                    Some(PathSegment::AttrName(n)) => n.clone(),
                                    _ => unreachable!("simple projection path"),
                                };
                                projection.push((path.clone(), alias.clone().unwrap_or(default_name)));
                            }
                            _ => unreachable!("simple projection"),
                        }
                    }
                    WorkerOp::SimpleProject {
                        projection,
                        scope: variables.clone(),
                    }
                } else {
                    WorkerOp::ExpressionProject {
                        named_list: named_list.to_vec(),
                        scope: variables.clone(),
                        registry: registry.clone(),
                        memory: memory.clone(),
                    }
                }
            }
        };
        let (next_schema, next_scopes) = op.output_schema_and_scopes(&current_schema, &current_scopes);
        current_schema = next_schema;
        current_scopes = next_scopes;
        ops.push(op);
    }

    Some(Ok((source, ops)))
}

/// Build a dynamic work-stealing parallel streaming pipeline for `DataSource`, `HashJoin`,
/// `Filter`, or `Map` subtrees, pushing probing, filtering, and projection into workers.
pub(crate) fn try_build_parallel_streaming(
    node: &Node,
    variables: &Variables,
    registry: &Arc<FunctionRegistry>,
    required_fields: &[usize],
    row_limit: Option<usize>,
    options: BatchOptions<'_>,
) -> Option<CreateStreamResult<Box<dyn BatchStream>>> {
    let (source, ops) = match extract_pipeline(node, variables, registry, required_fields, options, false, false, true)?
    {
        Ok(pair) => pair,
        Err(err) => return Some(Err(err)),
    };
    // Preserve sequential prefix-LIMIT evaluation semantics above computed expressions.
    if row_limit.is_some() && ops.iter().any(|op| matches!(op, WorkerOp::ExpressionProject { .. })) {
        return None;
    }
    let stream = MorselStreamingStream::new(
        source,
        ops,
        options.threads,
        MorselSplit::DynamicStreaming,
        row_limit,
        options.memory.clone(),
    );
    Some(Ok(Box::new(stream) as Box<dyn BatchStream>))
}

/// Build worker-local partial aggregation (and optional parallel top-N pruning) directly
/// above a parallel pipeline source and its join/filter/projection operators.
#[allow(clippy::too_many_arguments)]
pub(crate) fn try_build_parallel_aggregation(
    keys: &[PathExpr],
    aggregates: &[NamedAggregate],
    source_node: &Node,
    variables: &Variables,
    registry: &Arc<FunctionRegistry>,
    required_fields: &[usize],
    options: BatchOptions<'_>,
    top_n_prune: Option<TopNPruneSpec>,
) -> Option<CreateStreamResult<Box<dyn BatchStream>>> {
    if options.threads <= 1 || !BatchGroupByOperator::supports_parallel(keys, aggregates) {
        return None;
    }
    // Grouping by a time bucket of a fixed-format timestamp has its own operator, which reads
    // the lenient scan and never evaluates the bucket's `Map`; it keeps that plan.
    if Node::is_time_bucket_groupby(keys, source_node, variables) {
        return None;
    }
    let (source, ops) = match extract_pipeline(
        source_node,
        variables,
        registry,
        required_fields,
        options,
        true,
        true,
        false,
    )? {
        Ok(pair) => pair,
        Err(err) => return Some(Err(err)),
    };
    let stream: Box<dyn BatchStream> = match source {
        PipelineSource::GzipJson { path, projection } => {
            let gzip_ops = ops;
            Box::new(
                parallel::gzip_probe::GzipAggregateStream::new(
                    path,
                    options.threads - 1,
                    projection,
                    keys.to_vec(),
                    aggregates.to_vec(),
                    variables.clone(),
                    registry.clone(),
                    options.memory.clone(),
                )
                .map_workers(move |child| wrap_chain(child, &gzip_ops)),
            )
        }
        other => Box::new(MorselAggregateStream::new(
            other,
            ops,
            keys.to_vec(),
            aggregates.to_vec(),
            variables.clone(),
            registry.clone(),
            options.memory.clone(),
            options.threads,
            top_n_prune,
        )),
    };
    Some(Ok(stream))
}

/// Build worker-local `SELECT DISTINCT` as grouping by all projected output columns with
/// empty aggregates (`dedup_chunks` in `lean/Logq/Distinct.lean`).
pub(crate) fn try_build_parallel_distinct(
    source_node: &Node,
    variables: &Variables,
    registry: &Arc<FunctionRegistry>,
    required_fields: &[usize],
    options: BatchOptions<'_>,
) -> Option<CreateStreamResult<Box<dyn BatchStream>>> {
    if options.threads <= 1 {
        return None;
    }
    let (source, ops) = match extract_pipeline(
        source_node,
        variables,
        registry,
        required_fields,
        options,
        true,
        true,
        false,
    )? {
        Ok(pair) => pair,
        Err(err) => return Some(Err(err)),
    };
    let (out_schema, _) = chain_schema_and_scopes(&source.schema(), &ops);
    // Without columns DISTINCT has no key; grouping by none would yield one row.
    if out_schema.names.is_empty() {
        return None;
    }
    let keys: Vec<PathExpr> = out_schema
        .names
        .iter()
        .map(|name| PathExpr::new(vec![PathSegment::AttrName(name.clone())]))
        .collect();
    let stream: Box<dyn BatchStream> = match source {
        PipelineSource::GzipJson { path, projection } => {
            let gzip_ops = ops;
            Box::new(
                parallel::gzip_probe::GzipAggregateStream::new(
                    path,
                    options.threads - 1,
                    projection,
                    keys,
                    Vec::new(),
                    variables.clone(),
                    registry.clone(),
                    options.memory.clone(),
                )
                .map_workers(move |child| wrap_chain(child, &gzip_ops)),
            )
        }
        other => Box::new(MorselAggregateStream::new(
            other,
            ops,
            keys,
            Vec::new(),
            variables.clone(),
            registry.clone(),
            options.memory.clone(),
            options.threads,
            None,
        )),
    };
    Some(Ok(stream))
}

/// Build parallel `ORDER BY ... LIMIT k`: either parallel top-N pruning over grouped output
/// or worker-local bounded heaps over contiguous ranges merged by a final consumer heap.
#[allow(clippy::too_many_arguments)]
pub(crate) fn try_build_parallel_top_n(
    sort_columns: &[PathExpr],
    orderings: &[Ordering],
    row_limit: Option<usize>,
    source_node: &Node,
    variables: &Variables,
    registry: &Arc<FunctionRegistry>,
    required_fields: &[usize],
    options: BatchOptions<'_>,
) -> Option<CreateStreamResult<Box<dyn BatchStream>>> {
    let limit = row_limit?;
    if options.threads <= 1 || limit == 0 || limit > PARALLEL_TOP_N_MAX_LIMIT {
        return None;
    }
    let candidates = match source_node {
        Node::GroupBy(keys, aggregates, group_source) if !keys.is_empty() => {
            let materialized = Node::materialized_aggregate_inputs(aggregates, group_source, variables);
            try_build_parallel_aggregation(
                keys,
                &materialized,
                group_source,
                variables,
                registry,
                required_fields,
                options.below(source_node, variables),
                Some(TopNPruneSpec {
                    sort_columns: sort_columns.to_vec(),
                    orderings: orderings.to_vec(),
                    limit,
                }),
            )
        }
        source => {
            let (pipeline_source, mut ops) = match extract_pipeline(
                source,
                variables,
                registry,
                required_fields,
                options,
                false,
                true,
                false,
            )? {
                Ok(pair) => pair,
                Err(err) => return Some(Err(err)),
            };
            ops.push(WorkerOp::TopN {
                sort_columns: sort_columns.to_vec(),
                orderings: orderings.to_vec(),
                limit,
                memory: options.memory.clone(),
            });
            let stream = MorselStreamingStream::new(
                pipeline_source,
                ops,
                options.threads,
                MorselSplit::WorkerRanges,
                None,
                options.memory.clone(),
            );
            Some(Ok(Box::new(stream) as Box<dyn BatchStream>))
        }
    }?;
    let candidates = match candidates {
        Ok(stream) => stream,
        Err(error) => return Some(Err(error)),
    };
    let consumer = BatchOrderByOperator::new_top_n(candidates, sort_columns.to_vec(), orderings.to_vec(), limit)
        .with_memory_tracker(options.memory.clone());
    Some(Ok(Box::new(consumer) as Box<dyn BatchStream>))
}
