//! Unified morsel-driven parallel pipeline planner.
//!
//! Decomposes composable subtrees (`DataSource -> [HashJoin | Filter | Map]*`) into a
//! [`PipelineSource`] and bottom-up [`WorkerOp`] chain, then attaches the requested
//! parallel sink (streaming, aggregation, distinct, or top-N).

use crate::common::types::{DataSource, Variables};
use crate::execution::batch::{BatchSchema, BatchStream, ColumnScope};
use crate::execution::batch_expression::BoundFormula;
use crate::execution::batch_groupby::{BatchGroupByOperator, TopNPruneSpec};
use crate::execution::batch_hash_join::HashJoinTable;
use crate::execution::batch_orderby::BatchOrderByOperator;
use crate::execution::batch_project::BatchExpressionOperator;
use crate::execution::field_analysis::ScopedProjections;
use crate::execution::join_build::{BuildSide, JoinBuild, planned_build_side};
use crate::execution::log_schema::LogSchema;
use crate::execution::parallel;
use crate::execution::pipeline::aggregate_sink::{AggregateSpec, DistinctCountSpec};
use crate::execution::pipeline::chunked::{
    ChunkFormat, ChunkInput, ChunkedStreamSource, MIN_CHUNKED_STREAM_BUDGET, csv_parallel_threshold,
};
use crate::execution::pipeline::operators::{WorkerOp, chain_schema_and_scopes};
use crate::execution::pipeline::sinks::{MorselAggregateStream, MorselStreamingStream, MorselTopNStream};
use crate::execution::pipeline::source::{MorselSplit, PipelineSource};
use crate::execution::regex_batch_scan::RegexScan;
use crate::execution::types::{
    Aggregate, BatchOptions, BatchPlanCtx, CreateStreamError, CreateStreamResult, Expression, Formula, LogicalJoinType,
    Named, NamedAggregate, Node, Ordering, PARALLEL_TOP_N_MAX_LIMIT,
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

/// Whether `named_list` can be executed by a zero-copy `BatchProjectOperator` against the concrete
/// input `schema` and `scopes`, including flattened static nested JSON leaf columns.
pub(crate) fn is_simple_projection_for_schema(
    named_list: &[Named],
    schema: &BatchSchema,
    scopes: &[ColumnScope],
) -> bool {
    use crate::execution::batch::resolve_column_path;
    named_list.iter().all(|named| match named {
        Named::Star => true,
        Named::Expression(Expression::Variable(path), alias) => match path.path_segments.as_slice() {
            [PathSegment::AttrName(_)] => true,
            [PathSegment::AttrName(a), PathSegment::AttrName(_)] if scopes.iter().any(|s| s.matches_alias(a)) => true,
            _ => {
                alias.is_some()
                    && resolve_column_path(&schema.names, scopes, path)
                        .is_some_and(|(_, next)| next >= path.path_segments.len())
            }
        },
        _ => false,
    })
}

/// A pipeline's leaf: its source, the alias to attach to its columns (with whether bare names
/// stay visible), and the number of leading stages the source takes over.
type TableLeaf = (PipelineSource, Option<(String, bool)>, usize);

struct FixedScanPlan {
    schema: LogSchema,
    projected_fields: Vec<usize>,
    filter_fields: Vec<usize>,
    pushed_predicate: Option<(Formula, Variables, Arc<FunctionRegistry>)>,
    ops_start_idx: usize,
}

/// Build fixed-format scan fields and optional pushed filter for `FileFixed` or `ChunkFormat::Fixed`.
fn build_fixed_scan_plan(
    format: &str,
    single_alias: Option<&(String, bool)>,
    stages_top_down: &[RawStage<'_>],
    ctx: BatchPlanCtx<'_>,
) -> Option<FixedScanPlan> {
    let schema = LogSchema::from_format(format);
    let mut pushed_fixed_filter: Option<&Formula> = None;
    let mut ops_start_idx = 0;
    if single_alias.is_none() {
        if let Some(RawStage::Filter(formula)) = stages_top_down.first() {
            pushed_fixed_filter = Some(formula);
            ops_start_idx = 1;
        }
    }
    let filter_fields = pushed_fixed_filter
        .map(|formula| crate::execution::field_analysis::extract_fields_from_formula(formula, &schema))
        .unwrap_or_default();
    let mut projected_fields = match single_alias {
        Some((alias, _)) => ctx.options.scoped_projections?.fixed_fields_for(alias, &schema),
        None => match ctx.required_fields {
            Some(fields) => fields.to_vec(),
            None => (0..schema.field_count()).collect(),
        },
    };
    for &fi in &filter_fields {
        if !projected_fields.contains(&fi) {
            projected_fields.push(fi);
        }
    }
    projected_fields.sort();
    projected_fields.dedup();
    let pushed_predicate =
        pushed_fixed_filter.map(|formula| (formula.clone(), ctx.variables.clone(), ctx.registry.clone()));
    Some(FixedScanPlan {
        schema,
        projected_fields,
        filter_fields,
        pushed_predicate,
        ops_start_idx,
    })
}

/// The scan of a table as a pipeline source, with the table's alias (attached by the first
/// worker op) and the number of leading stages the scan takes over: a fixed-format scan
/// without an alias evaluates the filter directly above it. `None` when the table is not a
/// parallel input; `Some(Err(_))` when its scan cannot be set up (a regex format's).
fn table_source(
    datasource: &DataSource,
    bindings: &[crate::common::types::Binding],
    stages_top_down: &[RawStage<'_>],
    ctx: BatchPlanCtx<'_>,
    allow_multi_files: bool,
) -> Option<CreateStreamResult<TableLeaf>> {
    let BatchPlanCtx { variables, options, .. } = ctx;
    let BatchOptions {
        json_fields,
        scoped_projections,
        memory,
        error_tracker,
        ..
    } = options;
    let single_alias: Option<(String, bool)> = match bindings {
        [] => None,
        [b] if b.path_expr.path_segments.is_empty() && b.idx_name.is_none() => {
            Some((b.name.clone(), b.preserve_source))
        }
        _ => return None,
    };

    // Resolve projection for dynamic leaf sources (scoped alias projection or unscoped query projection).
    let leaf_json_proj = match &single_alias {
        Some((alias, _)) => scoped_projections.and_then(|sp| sp.by_alias.get(alias)),
        None => json_fields,
    };

    let regex_scan = |format: &str| -> Option<CreateStreamResult<(RegexScan, usize)>> {
        let scan = match RegexScan::for_source(format, single_alias.is_some(), leaf_json_proj)? {
            Ok(scan) => scan.with_error_tracker(error_tracker.clone()),
            Err(error) => return Some(Err(error)),
        };
        if let Some(RawStage::Filter(formula)) = stages_top_down.first() {
            let (scan, covers_all) = scan.with_pushed_filter(formula, variables, single_alias.as_ref());
            Some(Ok((scan, usize::from(covers_all))))
        } else {
            Some(Ok((scan, 0)))
        }
    };
    let chunked_budget_ok = memory.limit().is_none_or(|b| b >= MIN_CHUNKED_STREAM_BUDGET);

    let build_chunked_source =
        |input: ChunkInput, format: &str| -> Option<CreateStreamResult<(PipelineSource, usize)>> {
            let (chunk_format, ops_start) = if format == "jsonl" {
                (
                    ChunkFormat::Json {
                        projection: leaf_json_proj?.clone(),
                        error_tracker: error_tracker.clone(),
                    },
                    0,
                )
            } else if let Some(delimiter) = crate::execution::datasource::delimited_separator(format) {
                (
                    ChunkFormat::Delimited {
                        delimiter,
                        projection: leaf_json_proj?.clone(),
                        error_tracker: error_tracker.clone(),
                    },
                    0,
                )
            } else if crate::execution::datasource::is_regex_format(format) {
                let (scan, start) = match regex_scan(format)? {
                    Ok(pair) => pair,
                    Err(error) => return Some(Err(error)),
                };
                (ChunkFormat::Regex { scan }, start)
            } else {
                if crate::execution::datasource::is_dynamic_format(format) {
                    return None;
                }
                let plan = build_fixed_scan_plan(format, single_alias.as_ref(), stages_top_down, ctx)?;
                (
                    ChunkFormat::Fixed {
                        schema: plan.schema,
                        projected_fields: plan.projected_fields,
                        filter_fields: plan.filter_fields,
                        pushed_predicate: plan.pushed_predicate,
                        error_tracker: error_tracker.clone(),
                    },
                    plan.ops_start_idx,
                )
            };
            Some(Ok((
                PipelineSource::ChunkedStream(ChunkedStreamSource {
                    input,
                    format: chunk_format,
                }),
                ops_start,
            )))
        };

    let mut ops_start_idx = 0;

    let source = match datasource {
        DataSource::File(_, format, _) | DataSource::SpooledStdin(_, format, _) => {
            let (is_compressed, plain_len, chunk_input) = match datasource {
                DataSource::File(path, ..) => {
                    let metadata = path.metadata().ok().filter(|m| m.is_file());
                    let compressed =
                        metadata.is_some() && crate::execution::datasource::path_is_compressed(path).unwrap_or(false);
                    (compressed, metadata.map(|m| m.len()), ChunkInput::Path(path.clone()))
                }
                DataSource::SpooledStdin(spool, ..) => (
                    spool.is_compressed(),
                    Some(spool.len()),
                    ChunkInput::SpooledStdin(spool.clone()),
                ),
                _ => unreachable!(),
            };
            let is_large_plain_delimited = plain_len.is_some_and(|len| {
                !is_compressed
                    && crate::execution::datasource::is_delimited_format(format)
                    && len >= csv_parallel_threshold()
            });
            if chunked_budget_ok && (is_compressed || is_large_plain_delimited) {
                match build_chunked_source(chunk_input, format)? {
                    Ok((src, start)) => {
                        ops_start_idx = start;
                        src
                    }
                    Err(error) => return Some(Err(error)),
                }
            } else {
                let input = match datasource {
                    DataSource::File(path, ..) => parallel::open_parallel_input(path)?,
                    DataSource::SpooledStdin(spool, ..) => parallel::open_parallel_spooled_input(spool)?,
                    _ => unreachable!(),
                };
                if format == "jsonl" {
                    PipelineSource::FileJson {
                        input,
                        projection: leaf_json_proj?.clone(),
                        error_tracker: error_tracker.clone(),
                    }
                } else if crate::execution::datasource::is_regex_format(format) {
                    match regex_scan(format)? {
                        Ok((scan, start)) => {
                            ops_start_idx = start;
                            PipelineSource::FileRegex { input, scan }
                        }
                        Err(error) => return Some(Err(error)),
                    }
                } else {
                    if crate::execution::datasource::is_dynamic_format(format) {
                        return None;
                    }
                    let plan = build_fixed_scan_plan(format, single_alias.as_ref(), stages_top_down, ctx)?;
                    ops_start_idx = plan.ops_start_idx;
                    PipelineSource::FileFixed {
                        input,
                        schema: plan.schema,
                        projected_fields: plan.projected_fields,
                        filter_fields: plan.filter_fields,
                        pushed_predicate: plan.pushed_predicate,
                        error_tracker: error_tracker.clone(),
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
            if let [single] = paths.as_slice() {
                if chunked_budget_ok && crate::execution::datasource::path_is_compressed(single).unwrap_or(false) {
                    match build_chunked_source(ChunkInput::Path(single.clone()), format)? {
                        Ok((src, start)) => {
                            ops_start_idx = start;
                            src
                        }
                        Err(error) => return Some(Err(error)),
                    }
                } else if let Some(input) = parallel::open_parallel_input(single) {
                    PipelineSource::FileJson {
                        input,
                        projection: leaf_json_proj?.clone(),
                        error_tracker: error_tracker.clone(),
                    }
                } else if allow_multi_files {
                    PipelineSource::JsonFiles {
                        paths: Arc::new(paths.clone()),
                        projection: leaf_json_proj?.clone(),
                        error_tracker: error_tracker.clone(),
                    }
                } else {
                    return None;
                }
            } else if allow_multi_files {
                PipelineSource::JsonFiles {
                    paths: Arc::new(paths.clone()),
                    projection: leaf_json_proj?.clone(),
                    error_tracker: error_tracker.clone(),
                }
            } else {
                return None;
            }
        }
        DataSource::Files(paths, format, _) if crate::execution::datasource::is_delimited_format(format) => {
            if paths.is_empty()
                || !paths
                    .iter()
                    .all(|path| path.metadata().is_ok_and(|metadata| metadata.is_file()))
            {
                return None;
            }
            if let [single] = paths.as_slice() {
                let is_compressed = crate::execution::datasource::path_is_compressed(single).unwrap_or(false);
                let is_large_plain =
                    !is_compressed && single.metadata().is_ok_and(|m| m.len() >= csv_parallel_threshold());
                if chunked_budget_ok && (is_compressed || is_large_plain) {
                    match build_chunked_source(ChunkInput::Path(single.clone()), format)? {
                        Ok((src, start)) => {
                            ops_start_idx = start;
                            src
                        }
                        Err(error) => return Some(Err(error)),
                    }
                } else if allow_multi_files {
                    PipelineSource::CsvFiles {
                        paths: Arc::new(paths.clone()),
                        delimiter: crate::execution::datasource::delimited_separator(format)?,
                        projection: leaf_json_proj?.clone(),
                        error_tracker: error_tracker.clone(),
                    }
                } else {
                    return None;
                }
            } else if allow_multi_files {
                PipelineSource::CsvFiles {
                    paths: Arc::new(paths.clone()),
                    delimiter: crate::execution::datasource::delimited_separator(format)?,
                    projection: leaf_json_proj?.clone(),
                    error_tracker: error_tracker.clone(),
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
            if let [single] = paths.as_slice() {
                if chunked_budget_ok && crate::execution::datasource::path_is_compressed(single).unwrap_or(false) {
                    match build_chunked_source(ChunkInput::Path(single.clone()), format)? {
                        Ok((src, start)) => {
                            ops_start_idx = start;
                            src
                        }
                        Err(error) => return Some(Err(error)),
                    }
                } else if let Some(input) = parallel::open_parallel_input(single) {
                    let (scan, start) = match regex_scan(format)? {
                        Ok(pair) => pair,
                        Err(error) => return Some(Err(error)),
                    };
                    ops_start_idx = start;
                    PipelineSource::FileRegex { input, scan }
                } else if allow_multi_files {
                    let (scan, start) = match regex_scan(format)? {
                        Ok(pair) => pair,
                        Err(error) => return Some(Err(error)),
                    };
                    ops_start_idx = start;
                    PipelineSource::RegexFiles {
                        paths: Arc::new(paths.clone()),
                        scan,
                    }
                } else {
                    return None;
                }
            } else if allow_multi_files {
                let (scan, start) = match regex_scan(format)? {
                    Ok(pair) => pair,
                    Err(error) => return Some(Err(error)),
                };
                ops_start_idx = start;
                PipelineSource::RegexFiles {
                    paths: Arc::new(paths.clone()),
                    scan,
                }
            } else {
                return None;
            }
        }
        DataSource::Files(paths, format, _) if !crate::execution::datasource::is_dynamic_format(format) => {
            if paths.is_empty()
                || !paths
                    .iter()
                    .all(|path| path.metadata().is_ok_and(|metadata| metadata.is_file()))
            {
                return None;
            }
            if let [single] = paths.as_slice() {
                if chunked_budget_ok && crate::execution::datasource::path_is_compressed(single).unwrap_or(false) {
                    match build_chunked_source(ChunkInput::Path(single.clone()), format)? {
                        Ok((src, start)) => {
                            ops_start_idx = start;
                            src
                        }
                        Err(error) => return Some(Err(error)),
                    }
                } else if let Some(input) = parallel::open_parallel_input(single) {
                    let plan = build_fixed_scan_plan(format, single_alias.as_ref(), stages_top_down, ctx)?;
                    ops_start_idx = plan.ops_start_idx;
                    PipelineSource::FileFixed {
                        input,
                        schema: plan.schema,
                        projected_fields: plan.projected_fields,
                        filter_fields: plan.filter_fields,
                        pushed_predicate: plan.pushed_predicate,
                        error_tracker: error_tracker.clone(),
                    }
                } else if allow_multi_files {
                    let plan = build_fixed_scan_plan(format, single_alias.as_ref(), stages_top_down, ctx)?;
                    ops_start_idx = plan.ops_start_idx;
                    PipelineSource::FixedFiles {
                        paths: Arc::new(paths.clone()),
                        schema: plan.schema,
                        projected_fields: plan.projected_fields,
                        filter_fields: plan.filter_fields,
                        pushed_predicate: plan.pushed_predicate,
                        error_tracker: error_tracker.clone(),
                    }
                } else {
                    return None;
                }
            } else if allow_multi_files {
                let plan = build_fixed_scan_plan(format, single_alias.as_ref(), stages_top_down, ctx)?;
                ops_start_idx = plan.ops_start_idx;
                PipelineSource::FixedFiles {
                    paths: Arc::new(paths.clone()),
                    schema: plan.schema,
                    projected_fields: plan.projected_fields,
                    filter_fields: plan.filter_fields,
                    pushed_predicate: plan.pushed_predicate,
                    error_tracker: error_tracker.clone(),
                }
            } else {
                return None;
            }
        }
        // Standard input is read once, in order, by the stream source's framer thread
        // (auto-decompressing gzip and zstd streams by magic bytes).
        DataSource::Stdin(format, _)
            if chunked_budget_ok && crate::execution::datasource::stdin_reads_in_batches(format) =>
        {
            match build_chunked_source(ChunkInput::Stdin, format)? {
                Ok((src, start)) => {
                    ops_start_idx = start;
                    src
                }
                Err(error) => return Some(Err(error)),
            }
        }
        _ => return None,
    };

    Some(Ok((source, single_alias, ops_start_idx)))
}

/// Peel off composable `Map`, `Filter`, and `HashJoin` stages down to a parallelizable
/// `DataSource`, or to a join that is built on its left input, which is then the source
/// itself.
///
/// Validates leaf parallelizability BEFORE building any join right-hand hash tables so
/// small/sequential plans never execute build sides twice.
///
/// `ctx.options` are those of `node`'s parent (see `BatchOptions::below`).
fn extract_pipeline(
    node: &Node,
    ctx: BatchPlanCtx<'_>,
    allow_multi_files: bool,
    allow_star: bool,
    allow_expr_project: bool,
) -> Option<CreateStreamResult<(PipelineSource, Vec<WorkerOp>)>> {
    let BatchPlanCtx {
        variables,
        registry,
        options,
        ..
    } = ctx;
    let BatchOptions {
        threads,
        scoped_projections,
        memory,
        join_build,
        ..
    } = options;
    if threads <= 1 {
        return None;
    }

    // Walk downward collecting stages top-down.
    let mut stages_top_down: Vec<RawStage<'_>> = Vec::new();
    let mut full_join_count = 0usize;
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
            Node::HashJoin {
                left,
                right,
                equi_keys,
                residual,
                join_type,
            } => {
                // Support up to one morsel-parallel FULL OUTER JOIN per pipeline (its unmatched
                // right rows drain in build-table order after all probe morsels finish cleanly).
                if *join_type == crate::execution::types::LogicalJoinType::Full {
                    full_join_count += 1;
                    if full_join_count > 1 {
                        return None;
                    }
                }
                if equi_keys.is_empty() || scoped_projections.is_none() {
                    return None;
                }
                if residual.as_ref().is_some_and(|r| !BoundFormula::supports(r)) {
                    return None;
                }
                // A join built on its left input is not a stage over its left leaf: both of
                // its inputs are read to build its tables, and the join is the pipeline's
                // source, emitted in ranges of left rows (`join_build.rs`).
                if join_build == JoinBuild::Choose
                    && !crate::execution::types::hash_join_needs_absent_key_check(equi_keys, residual.as_deref())
                    && crate::execution::spill::spill_row_threshold("LOGQ_SPILL_JOIN_ROWS").is_none()
                    && planned_build_side(left, right, *join_type) == BuildSide::Left
                {
                    break;
                }
                stages_top_down.push(RawStage::HashJoin {
                    right: right.as_ref(),
                    equi_keys,
                    residual: residual.as_deref(),
                    join_type: *join_type,
                });
                current = left.as_ref();
            }
            Node::DataSource(..) => break,
            _ => return None,
        }
    }

    // Reverse to bottom-up order (from the leaf upward).
    stages_top_down.reverse();

    for stage in &stages_top_down {
        if let RawStage::Map(named_list) = stage {
            let is_simple = is_simple_projection(named_list, scoped_projections);
            if !is_simple && (!allow_expr_project || !BatchExpressionOperator::supports(named_list)) {
                return None;
            }
            // Workers bind their projections; a subquery is bound only once
            // `Node::materialize_subqueries` has replaced it by its value.
            if named_list.iter().any(Named::has_subquery_formula) {
                return None;
            }
        }
    }

    // Never speculatively consume an unspooled `stdin` join build side when a later fallback
    // (Grace spill under `--max-memory`, or another join stage) could discard this pipeline and
    // re-open `io::stdin()` mid-stream.
    let has_stdin_join = stages_top_down
        .iter()
        .any(|s| matches!(s, RawStage::HashJoin { right, .. } if right.stdin_reads() > 0));
    if has_stdin_join {
        // Keep stdin-built joins off the speculative parallel build path so a right side that
        // exceeds the budget (or the 512 MiB default ceiling) spills without reopening stdin.
        return None;
    }

    // Stage skipped-row counts across speculative eager join builds so any fallback (`None`
    // return to `batch_build.rs` or `RightOnly` retry) never double-counts skipped input lines.
    let staged_errors = crate::execution::datasource::ErrorTracker::new(options.error_tracker.mode());
    let staged_options = BatchOptions {
        error_tracker: &staged_errors,
        ..options
    };
    let (source, single_alias, ops_start_idx) = match current {
        Node::HashJoin {
            left,
            right,
            equi_keys,
            residual,
            join_type,
        } => {
            match crate::execution::join_build::bucket_join_source(
                crate::execution::join_build::BucketJoinSpec {
                    left,
                    right,
                    equi_keys,
                    residual: residual.as_deref(),
                    join_type: *join_type,
                },
                variables,
                registry,
                staged_options,
            ) {
                Ok(join) => (PipelineSource::BucketJoin(Arc::new(join)), None, 0),
                Err(Some(error)) => return Some(Err(error)),
                // The left-side build did not complete: the same subtree with every join
                // built on its right input, which reproduces the join's rows and error.
                Err(None) => {
                    return extract_pipeline(
                        node,
                        ctx.with_options(BatchOptions {
                            join_build: JoinBuild::RightOnly,
                            ..options
                        }),
                        allow_multi_files,
                        allow_star,
                        allow_expr_project,
                    );
                }
            }
        }
        Node::DataSource(datasource, bindings) => {
            match table_source(datasource, bindings, &stages_top_down, ctx, allow_multi_files)? {
                Ok(leaf) => leaf,
                Err(error) => return Some(Err(error)),
            }
        }
        _ => return None,
    };

    // Compile bottom-up stages into WorkerOps, building any join hash tables now that the
    // parallel leaf source is confirmed eligible.
    let mut current_schema = source.schema();
    let mut current_scopes: Vec<ColumnScope> = source.scopes();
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
            } => {
                if crate::execution::spill::spill_row_threshold("LOGQ_SPILL_JOIN_ROWS").is_some() {
                    return None;
                }
                let right_fields = right.compute_required_fields_for_batch();
                let right_stream = match right.try_get_batch_limited(
                    variables,
                    registry,
                    right_fields.as_deref(),
                    None,
                    staged_options,
                ) {
                    Some(Ok(stream)) => stream,
                    Some(Err(err)) => return Some(Err(err)),
                    None => return None,
                };
                let left_keys: Vec<PathExpr> = equi_keys.iter().map(|(l, _)| l.clone()).collect();
                let right_keys: Vec<PathExpr> = equi_keys.iter().map(|(_, r)| r.clone()).collect();
                let is_full = *join_type == crate::execution::types::LogicalJoinType::Full;
                let check_absent = crate::execution::types::hash_join_needs_absent_key_check(equi_keys, *residual);
                let retain_absent = is_full || check_absent;
                // Reserve spill headroom while building in-memory so a join table that nearly fills
                // `--max-memory` falls back to `batch_build.rs` Grace spill instead of starving
                // downstream operators.
                let mut build_headroom = crate::execution::memory::MemoryReservation::new(memory.clone());
                if memory
                    .limit()
                    .is_some_and(|b| b >= crate::execution::spill::MIN_HASH_SPILL_BUDGET)
                    && build_headroom.add(crate::execution::spill::MIN_SPILL_HEADROOM).is_err()
                {
                    return None;
                }
                let table = match HashJoinTable::build_with_options(
                    right_stream,
                    &right_keys,
                    memory.clone(),
                    retain_absent,
                    threads,
                ) {
                    Ok(t) => t,
                    Err(crate::execution::types::StreamError::MemoryBudgetExceeded)
                        if memory
                            .limit()
                            .is_none_or(|b| b >= crate::execution::spill::MIN_HASH_SPILL_BUDGET) =>
                    {
                        // Let `batch_build.rs` handle external Grace Hash Join spill cleanly.
                        return None;
                    }
                    Err(err) => return Some(Err(CreateStreamError::from(err))),
                };
                drop(build_headroom);
                let full_state =
                    is_full.then(|| Arc::new(crate::execution::batch_hash_join::FullJoinProbeState::new(table.rows)));
                WorkerOp::HashJoinProbe {
                    table,
                    left_key_fields: left_keys,
                    absent_key_right_fields: check_absent.then_some(right_keys),
                    residual: residual.cloned(),
                    join_type: *join_type,
                    projections: shared_scoped.clone(),
                    scope: variables.clone(),
                    registry: registry.clone(),
                    full_state,
                }
            }
            RawStage::Filter(formula) => WorkerOp::Filter {
                formula: (*formula).clone(),
                scope: variables.clone(),
                registry: registry.clone(),
            },
            RawStage::Map(named_list) => {
                if is_simple_projection_for_schema(named_list, &current_schema, &current_scopes) {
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
                    }
                }
            }
        };
        let (next_schema, next_scopes) = op.output_schema_and_scopes(&current_schema, &current_scopes);
        current_schema = next_schema;
        current_scopes = next_scopes;
        ops.push(op);
    }

    options.error_tracker.record_skipped_n(staged_errors.skipped_count());
    Some(Ok((source, ops)))
}

/// Whether a stage of the pipeline rooted at `node` is a projection that computes values
/// (the stages `extract_pipeline` compiles to [`WorkerOp::ExpressionProject`]).
fn has_computed_projection(node: &Node, scoped: Option<&ScopedProjections>) -> bool {
    match node {
        Node::Map(named_list, child) => {
            !is_simple_projection(named_list, scoped) || has_computed_projection(child, scoped)
        }
        Node::Filter(child, _) => has_computed_projection(child, scoped),
        Node::HashJoin { left, .. } => has_computed_projection(left, scoped),
        _ => false,
    }
}

/// Build a dynamic work-stealing parallel streaming pipeline for `DataSource`, `HashJoin`,
/// `Filter`, or `Map` subtrees, pushing probing, filtering, and projection into workers.
pub(crate) fn try_build_parallel_streaming(
    node: &Node,
    row_limit: Option<usize>,
    ctx: BatchPlanCtx<'_>,
) -> Option<CreateStreamResult<Box<dyn BatchStream>>> {
    let workers = crate::execution::memory::budgeted_workers(
        ctx.options.threads,
        ctx.options.memory,
        crate::execution::memory::STREAMING_WORKER_BUDGET,
    );
    if workers <= 1 {
        return None;
    }
    // Preserve sequential prefix-LIMIT evaluation semantics above computed expressions. The
    // plan says so before anything is built: a join that is the pipeline's source has read
    // both of its inputs by the time the operators exist.
    if row_limit.is_some() && has_computed_projection(node, ctx.options.scoped_projections) {
        return None;
    }
    let ctx = ctx.with_options(BatchOptions {
        threads: workers,
        ..ctx.options
    });
    let (source, ops) = match extract_pipeline(node, ctx, false, true, row_limit.is_none())? {
        Ok(pair) => pair,
        Err(err) => return Some(Err(err)),
    };
    let stream = MorselStreamingStream::new(
        source,
        ops,
        workers,
        MorselSplit::DynamicStreaming,
        row_limit,
        ctx.options.memory.clone(),
    );
    Some(Ok(Box::new(stream) as Box<dyn BatchStream>))
}

/// The right input of a join built on its left input, read by the morsel workers: `node`'s own
/// pipeline with [`WorkerOp::JoinKeyTag`] on top, its batches in input order. `None` when
/// `node` is not such a pipeline (the caller then tags a sequential stream).
///
/// `ctx.options` are those of `node`'s parent, the join.
pub(crate) fn try_build_parallel_tagged(
    node: &Node,
    table: Arc<HashJoinTable>,
    key_fields: Vec<PathExpr>,
    report_first_active: bool,
    ctx: BatchPlanCtx<'_>,
) -> Option<CreateStreamResult<Box<dyn BatchStream>>> {
    let workers = crate::execution::memory::budgeted_workers(
        ctx.options.threads,
        ctx.options.memory,
        crate::execution::memory::STREAMING_WORKER_BUDGET,
    );
    if workers <= 1 {
        return None;
    }
    let ctx = ctx.with_options(BatchOptions {
        threads: workers,
        ..ctx.options
    });
    let (source, mut ops) = match extract_pipeline(node, ctx, false, false, true)? {
        Ok(pair) => pair,
        Err(err) => return Some(Err(err)),
    };
    ops.push(WorkerOp::JoinKeyTag {
        table,
        key_fields,
        report_first_active,
    });
    let stream = MorselStreamingStream::new(
        source,
        ops,
        workers,
        MorselSplit::DynamicStreaming,
        None,
        ctx.options.memory.clone(),
    );
    Some(Ok(Box::new(stream) as Box<dyn BatchStream>))
}

/// Build worker-local partial aggregation (and optional parallel top-N pruning) directly
/// above a parallel pipeline source and its join/filter/projection operators.
pub(crate) fn try_build_parallel_aggregation(
    keys: &[PathExpr],
    aggregates: &[NamedAggregate],
    source_node: &Node,
    ctx: BatchPlanCtx<'_>,
    top_n_prune: Option<TopNPruneSpec>,
) -> Option<CreateStreamResult<Box<dyn BatchStream>>> {
    let stream = parallel_aggregation_stream(keys, aggregates, source_node, ctx, top_n_prune)?;
    Some(stream.map(|stream| Box::new(stream) as Box<dyn BatchStream>))
}

fn parallel_aggregation_stream(
    keys: &[PathExpr],
    aggregates: &[NamedAggregate],
    source_node: &Node,
    ctx: BatchPlanCtx<'_>,
    top_n_prune: Option<TopNPruneSpec>,
) -> Option<CreateStreamResult<MorselAggregateStream>> {
    let workers = crate::execution::memory::budgeted_workers(
        ctx.options.threads,
        ctx.options.memory,
        crate::execution::memory::AGGREGATE_WORKER_BUDGET,
    );
    if workers <= 1 || !BatchGroupByOperator::supports_parallel(keys, aggregates) {
        return None;
    }
    // Budgeted ungrouped queries containing unbounded distinct/percentile accumulators route to
    // single-operator `BatchGroupByOperator`, which spills those accumulators cleanly to disk.
    if keys.is_empty()
        && ctx.options.memory.limit().is_some()
        && aggregates.iter().any(|a| {
            matches!(
                a.aggregate,
                Aggregate::CountDistinct(..)
                    | Aggregate::SumDistinct(..)
                    | Aggregate::AvgDistinct(..)
                    | Aggregate::PercentileDisc(..)
            )
        })
    {
        return None;
    }
    let ctx = ctx.with_options(BatchOptions {
        threads: workers,
        ..ctx.options
    });
    // Grouping by a time bucket of a fixed-format timestamp has its own operator, which reads
    // the fixed-format scan directly and never evaluates the bucket's `Map`; it keeps that plan.
    if Node::is_time_bucket_groupby(keys, source_node, ctx.variables) {
        return None;
    }
    let (source, ops) = match extract_pipeline(source_node, ctx, true, false, true)? {
        Ok(pair) => pair,
        Err(err) => return Some(Err(err)),
    };
    Some(Ok(MorselAggregateStream::new(
        source,
        ops,
        AggregateSpec {
            keys: keys.to_vec(),
            aggregates: aggregates.to_vec(),
            variables: ctx.variables.clone(),
            registry: ctx.registry.clone(),
            preserve_missing_keys: false,
        },
        ctx.options.memory.clone(),
        workers,
        top_n_prune,
    )))
}

/// `COUNT(x)` per `keys` over a grouping on `keys ++ [x]` with no aggregate — the plan of
/// `COUNT(DISTINCT x)` (`rewrite_count_distinct`) — run as that grouping in parallel, counting
/// its distinct `(keys, x)` pairs where it merges its states (`finish_distinct_counts`), so
/// the pairs are never emitted and grouped again on one thread. `None` for any other plan, or
/// when the inner grouping does not run in parallel.
pub(crate) fn try_build_parallel_distinct_counts(
    keys: &[PathExpr],
    aggregates: &[NamedAggregate],
    source_node: &Node,
    ctx: BatchPlanCtx<'_>,
) -> Option<CreateStreamResult<Box<dyn BatchStream>>> {
    let Node::GroupBy(pair_keys, inner_aggregates, inner_source) = source_node else {
        return None;
    };
    let (outer, [x]) = pair_keys.split_at_checked(keys.len())? else {
        return None;
    };
    let counts_x = |named: &NamedAggregate| matches!(&named.aggregate, Aggregate::Count(_, Named::Expression(Expression::Variable(path), _)) if path == x);
    if !inner_aggregates.is_empty() || outer != keys || aggregates.is_empty() || !aggregates.iter().all(counts_x) {
        return None;
    }
    let stream = match parallel_aggregation_stream(pair_keys, inner_aggregates, inner_source, ctx, None)? {
        Ok(stream) => stream,
        Err(error) => return Some(Err(error)),
    };
    let spec = DistinctCountSpec {
        keys: keys.to_vec(),
        counts: aggregates.to_vec(),
    };
    Some(Ok(Box::new(stream.with_distinct_counts(spec)) as Box<dyn BatchStream>))
}

/// Build worker-local `SELECT DISTINCT` as grouping by all projected output columns with
/// empty aggregates (`dedup_chunks` in `lean/Logq/Distinct.lean`).
pub(crate) fn try_build_parallel_distinct(
    source_node: &Node,
    ctx: BatchPlanCtx<'_>,
) -> Option<CreateStreamResult<Box<dyn BatchStream>>> {
    if ctx.options.threads <= 1 {
        return None;
    }
    let (source, ops) = match extract_pipeline(source_node, ctx, true, false, true)? {
        Ok(pair) => pair,
        Err(err) => return Some(Err(err)),
    };
    let (out_schema, _) = chain_schema_and_scopes(&source, &ops);
    // Without columns DISTINCT has no key; grouping by none would yield one row.
    if out_schema.names.is_empty() {
        return None;
    }
    let keys: Vec<PathExpr> = out_schema
        .names
        .iter()
        .map(|name| PathExpr::new(vec![PathSegment::AttrName(name.clone())]))
        .collect();
    let stream: Box<dyn BatchStream> = Box::new(
        MorselAggregateStream::new(
            source,
            ops,
            AggregateSpec {
                keys,
                aggregates: Vec::new(),
                variables: ctx.variables.clone(),
                registry: ctx.registry.clone(),
                preserve_missing_keys: true,
            },
            ctx.options.memory.clone(),
            ctx.options.threads,
            None,
        )
        .with_preserve_prefix_on_error(true),
    );
    Some(Ok(stream))
}

/// Build parallel `ORDER BY ... LIMIT k`: either parallel top-N pruning over grouped output
/// or worker-local bounded heaps over contiguous ranges merged by a final consumer heap.
pub(crate) fn try_build_parallel_top_n(
    sort_columns: &[PathExpr],
    orderings: &[Ordering],
    row_limit: Option<usize>,
    source_node: &Node,
    ctx: BatchPlanCtx<'_>,
) -> Option<CreateStreamResult<Box<dyn BatchStream>>> {
    let limit = row_limit?;
    let workers = crate::execution::memory::budgeted_workers(
        ctx.options.threads,
        ctx.options.memory,
        crate::execution::memory::TOP_N_WORKER_BUDGET,
    );
    if workers <= 1 || limit == 0 || limit > PARALLEL_TOP_N_MAX_LIMIT {
        return None;
    }
    let ctx = ctx.with_options(BatchOptions {
        threads: workers,
        ..ctx.options
    });
    let candidates = match source_node {
        Node::GroupBy(keys, aggregates, group_source) if !keys.is_empty() => {
            let materialized = Node::materialized_aggregate_inputs(aggregates, group_source, ctx.variables);
            try_build_parallel_aggregation(
                keys,
                &materialized,
                group_source,
                ctx,
                Some(TopNPruneSpec {
                    sort_columns: sort_columns.to_vec(),
                    orderings: orderings.to_vec(),
                    limit,
                }),
            )
        }
        source => {
            let (pipeline_source, mut ops) = match extract_pipeline(source, ctx, true, false, true)? {
                Ok(pair) => pair,
                Err(err) => return Some(Err(err)),
            };
            // Single-name keys: one heap per worker across all of its morsels, merged by
            // `(keys, position)` into the final rows (`MorselTopNStream`).
            if MorselTopNStream::supports_keys(sort_columns) {
                let stream = MorselTopNStream::new(
                    pipeline_source,
                    ops,
                    sort_columns,
                    orderings,
                    limit,
                    ctx.options.threads,
                    ctx.options.memory.clone(),
                );
                return Some(Ok(Box::new(stream) as Box<dyn BatchStream>));
            }
            ops.push(WorkerOp::TopN {
                sort_columns: sort_columns.to_vec(),
                orderings: orderings.to_vec(),
                limit,
                memory: ctx.options.memory.clone(),
            });
            let stream = MorselStreamingStream::new(
                pipeline_source,
                ops,
                ctx.options.threads,
                MorselSplit::WorkerRanges,
                None,
                ctx.options.memory.clone(),
            );
            Some(Ok(Box::new(stream) as Box<dyn BatchStream>))
        }
    }?;
    let candidates = match candidates {
        Ok(stream) => stream,
        Err(error) => return Some(Err(error)),
    };
    let consumer = BatchOrderByOperator::new_top_n(candidates, sort_columns.to_vec(), orderings.to_vec(), limit)
        .with_memory_tracker(ctx.options.memory.clone());
    Some(Ok(Box::new(consumer) as Box<dyn BatchStream>))
}
