//! Unified morsel-driven parallel pipeline planner.
//!
//! Decomposes composable subtrees (`DataSource -> [Filter | Map]*`) into a
//! [`PipelineSource`] and bottom-up [`WorkerOp`] chain, then attaches the requested
//! parallel sink (streaming, aggregation, distinct, or top-N).

use crate::common::types::{DataSource, Variables};
use crate::execution::batch::BatchStream;
use crate::execution::batch_groupby::BatchGroupByOperator;
use crate::execution::batch_orderby::BatchOrderByOperator;
use crate::execution::batch_project::BatchExpressionOperator;
use crate::execution::log_schema::LogSchema;
use crate::execution::parallel::{self, TopNPruneSpec};
use crate::execution::pipeline::operators::{WorkerOp, chain_schema, wrap_chain};
use crate::execution::pipeline::sinks::{MorselAggregateStream, MorselStreamingStream};
use crate::execution::pipeline::source::{MorselSplit, PipelineSource};
use crate::execution::types::{
    BatchOptions, CreateStreamResult, Expression, Formula, Named, NamedAggregate, Node, Ordering,
    PARALLEL_TOP_N_MAX_LIMIT,
};
use crate::functions::FunctionRegistry;
use crate::syntax::ast::{PathExpr, PathSegment};
use std::sync::Arc;

enum RawStage<'a> {
    Filter(&'a Formula),
    Map(&'a [Named]),
}

/// Peel off composable `Map` and `Filter` stages down to a parallelizable `DataSource`.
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
) -> Option<(PipelineSource, Vec<WorkerOp>)> {
    let BatchOptions {
        threads,
        json_fields,
        memory,
    } = options;
    if threads <= 1 {
        return None;
    }

    // Walk downward collecting stages top-down.
    let mut stages_top_down: Vec<RawStage<'_>> = Vec::new();
    let mut current = node;
    loop {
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
            Node::DataSource(..) => break,
            _ => return None,
        }
    }

    let Node::DataSource(datasource, bindings) = current else {
        return None;
    };
    if !bindings.is_empty() {
        return None;
    }

    // Reverse to bottom-up order (from leaf DataSource upward).
    stages_top_down.reverse();

    // Check whether any Map stage needs general expression evaluation (JSONL only).
    let mut has_complex_map = false;
    for stage in &stages_top_down {
        if let RawStage::Map(named_list) = stage {
            let is_simple = named_list.iter().all(|named| match named {
                Named::Expression(Expression::Variable(path), _) => {
                    path.path_segments.len() == 1 && matches!(path.path_segments[0], PathSegment::AttrName(_))
                }
                Named::Star => true,
                _ => false,
            });
            if !is_simple {
                if !BatchExpressionOperator::supports(named_list) {
                    return None;
                }
                has_complex_map = true;
            }
        }
    }

    // For fixed-format scans, a Filter directly above DataSource is pushed into BatchScanOperator
    // so rejected rows skip parsing non-filter columns.
    let mut pushed_fixed_filter: Option<&Formula> = None;
    let mut ops_start_idx = 0;

    let source = match datasource {
        DataSource::File(path, format, _) => {
            let is_json = format == "jsonl";
            if has_complex_map && !is_json {
                return None;
            }
            if is_json
                && allow_gzip
                && memory.limit().is_none()
                && path.metadata().is_ok_and(|m| m.is_file())
                && crate::execution::datasource::path_is_gzip(path).unwrap_or(false)
            {
                PipelineSource::GzipJson {
                    path: path.clone(),
                    projection: json_fields?.clone(),
                }
            } else {
                let parallel::ScanStrategy::Mmap(mmap) = parallel::choose_strategy(path) else {
                    return None;
                };
                if is_json {
                    PipelineSource::MmapJson {
                        mmap: Arc::new(mmap),
                        projection: json_fields?.clone(),
                    }
                } else {
                    if crate::execution::datasource::is_dynamic_format(format) {
                        return None;
                    }
                    let schema = LogSchema::from_format(format);
                    if let Some(RawStage::Filter(formula)) = stages_top_down.first() {
                        pushed_fixed_filter = Some(formula);
                        ops_start_idx = 1;
                    }
                    let filter_fields = pushed_fixed_filter
                        .map(|formula| crate::execution::field_analysis::extract_fields_from_formula(formula, &schema))
                        .unwrap_or_default();
                    let mut all_fields = required_fields.to_vec();
                    for &fi in &filter_fields {
                        if !all_fields.contains(&fi) {
                            all_fields.push(fi);
                        }
                    }
                    all_fields.sort();
                    all_fields.dedup();
                    if all_fields.is_empty() {
                        all_fields = (0..schema.field_count()).collect();
                    }
                    let pushed_predicate =
                        pushed_fixed_filter.map(|formula| (formula.clone(), variables.clone(), registry.clone()));
                    PipelineSource::MmapFixed {
                        mmap: Arc::new(mmap),
                        schema,
                        projected_fields: all_fields,
                        filter_fields,
                        pushed_predicate,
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
                let parallel::ScanStrategy::Mmap(mmap) = parallel::choose_strategy(&paths[0]) else {
                    return None;
                };
                PipelineSource::MmapJson {
                    mmap: Arc::new(mmap),
                    projection: json_fields?.clone(),
                }
            } else if allow_multi_files {
                PipelineSource::JsonFiles {
                    paths: Arc::new(paths.clone()),
                    projection: json_fields?.clone(),
                }
            } else {
                return None;
            }
        }
        _ => return None,
    };

    // Compile remaining bottom-up stages into WorkerOps, tracking schema for Named::Star expansion.
    let mut current_schema = source.schema();
    let mut ops = Vec::with_capacity(stages_top_down.len().saturating_sub(ops_start_idx));
    for stage in &stages_top_down[ops_start_idx..] {
        let op = match stage {
            RawStage::Filter(formula) => WorkerOp::Filter {
                formula: (*formula).clone(),
                scope: variables.clone(),
                registry: registry.clone(),
            },
            RawStage::Map(named_list) => {
                let is_simple = named_list.iter().all(|named| match named {
                    Named::Expression(Expression::Variable(path), _) => {
                        path.path_segments.len() == 1 && matches!(path.path_segments[0], PathSegment::AttrName(_))
                    }
                    Named::Star => true,
                    _ => false,
                });
                if is_simple {
                    let mut projection = Vec::new();
                    for named in *named_list {
                        match named {
                            Named::Star => {
                                projection.extend(current_schema.names.iter().map(|n| (n.clone(), n.clone())));
                            }
                            Named::Expression(Expression::Variable(path), alias) => {
                                if let PathSegment::AttrName(name) = &path.path_segments[0] {
                                    projection.push((name.clone(), alias.clone().unwrap_or_else(|| name.clone())));
                                }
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
        current_schema = op.output_schema(&current_schema);
        ops.push(op);
    }

    Some((source, ops))
}

/// Build a dynamic work-stealing parallel streaming pipeline for `DataSource`, `Filter`, or `Map`
/// subtrees, pushing JSONL filtering and projection directly into worker threads.
pub(crate) fn try_build_parallel_streaming(
    node: &Node,
    variables: &Variables,
    registry: &Arc<FunctionRegistry>,
    required_fields: &[usize],
    row_limit: Option<usize>,
    options: BatchOptions<'_>,
) -> Option<CreateStreamResult<Box<dyn BatchStream>>> {
    let (source, ops) = extract_pipeline(node, variables, registry, required_fields, options, false, false, true)?;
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
/// above a parallel pipeline source and its filter/projection operators.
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
    // Preserve existing planner requirement that GROUP BY sits over a Map (or pipeline).
    let (source, ops) = extract_pipeline(
        source_node,
        variables,
        registry,
        required_fields,
        options,
        true,
        true,
        false,
    )?;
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
    let (source, ops) = extract_pipeline(
        source_node,
        variables,
        registry,
        required_fields,
        options,
        true,
        true,
        false,
    )?;
    let out_schema = chain_schema(&source.schema(), &ops);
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
                options,
                Some(TopNPruneSpec {
                    sort_columns: sort_columns.to_vec(),
                    orderings: orderings.to_vec(),
                    limit,
                }),
            )
        }
        source => {
            let (pipeline_source, mut ops) = extract_pipeline(
                source,
                variables,
                registry,
                required_fields,
                options,
                false,
                true,
                false,
            )?;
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
