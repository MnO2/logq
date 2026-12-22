//! The batch builder: one batch stream for a plan subtree, or `None` where the subtree
//! must run on rows.

use super::*;
use crate::common::row_count;
use crate::common::types::{DataSource, Variables};
use crate::execution::batch::{BatchSchema, BatchStream, ColumnType};
use crate::execution::batch_filter::BatchFilterOperator;
use crate::execution::batch_limit::{BatchLimitOperator, BatchOffsetOperator};
use crate::execution::batch_project::{BatchExpressionOperator, BatchProjectOperator};
use crate::execution::batch_scan::BatchScanOperator;
use crate::execution::log_schema::LogSchema;
use crate::execution::parallel;
use crate::functions::FunctionRegistry;
use crate::syntax::ast::{PathExpr, PathSegment};
use std::sync::Arc;

impl Node {
    /// Try to build a batch pipeline for this node subtree.
    /// Returns None if this node pattern isn't supported for batch execution.
    pub(super) fn try_get_batch(&self, ctx: BatchPlanCtx<'_>) -> Option<CreateStreamResult<Box<dyn BatchStream>>> {
        self.try_get_batch_limited(ctx.variables, ctx.registry, ctx.required_fields, None, ctx.options)
    }

    /// Like `try_get_batch` but with an optional row limit hint.
    /// When a LIMIT is known, it's propagated to parallel scan operators
    /// so they can stop scanning early once enough rows have been found.
    pub(crate) fn try_get_batch_limited(
        &self,
        variables: &Variables,
        registry: &Arc<FunctionRegistry>,
        required_fields: Option<&[usize]>,
        row_limit: Option<usize>,
        options: BatchOptions<'_>,
    ) -> Option<CreateStreamResult<Box<dyn BatchStream>>> {
        let ctx = BatchPlanCtx {
            variables,
            registry,
            required_fields,
            options,
        };
        match self {
            Node::DataSource(data_source, bindings) => {
                self.build_datasource_batch(data_source, bindings, row_limit, ctx)
            }
            Node::Filter(source, formula) => self.build_filter_batch(source, formula, row_limit, ctx),
            Node::Limit(count, source) => self.build_limit_batch(*count, source, row_limit, ctx),
            Node::Offset(offset, source) => self.build_offset_batch(*offset, source, row_limit, ctx),
            Node::Map(named_list, source) => self.build_map_batch(named_list, source, row_limit, ctx),
            Node::GroupBy(keys, aggregates, source) => self.build_groupby_batch(keys, aggregates, source, ctx),
            Node::OrderBy(sort_columns, orderings, source) => {
                self.build_orderby_batch(sort_columns, orderings, source, row_limit, ctx)
            }
            Node::Distinct(source) => self.build_distinct_batch(source, row_limit, ctx),
            Node::HashJoin {
                left,
                right,
                equi_keys,
                residual,
                join_type,
            } => self.build_hash_join_batch(left, right, equi_keys, residual.as_deref(), *join_type, row_limit, ctx),
            Node::Union(left, right, alignment) => self.build_union_batch(left, right, alignment, row_limit, ctx),
            Node::Intersect(left, right, all, alignment) => {
                self.build_set_filter_batch(left, right, true, *all, alignment, ctx)
            }
            Node::Except(left, right, all, alignment) => {
                self.build_set_filter_batch(left, right, false, *all, alignment, ctx)
            }
            Node::Alias(alias, preserve_bare, _, child) => {
                self.build_alias_batch(alias, *preserve_bare, child, row_limit, ctx)
            }
            _ => None,
        }
    }

    fn build_datasource_batch(
        &self,
        data_source: &DataSource,
        bindings: &[crate::common::types::Binding],
        row_limit: Option<usize>,
        ctx: BatchPlanCtx<'_>,
    ) -> Option<CreateStreamResult<Box<dyn BatchStream>>> {
        let BatchOptions {
            threads,
            json_fields,
            scoped_projections,
            memory,
            join_build,
            error_tracker,
        } = ctx.options;
        let single_alias: Option<(String, bool)> = match bindings {
            [] => None,
            [b] if b.path_expr.path_segments.is_empty() && b.idx_name.is_none() => {
                Some((b.name.clone(), b.preserve_source))
            }
            _ => return None, // complex bindings need row-based ProjectionStream
        };
        if let Some(stream) = crate::execution::pipeline::planner::try_build_parallel_streaming(self, row_limit, ctx) {
            return Some(stream);
        }
        let effective_json = match &single_alias {
            Some((alias, _)) => scoped_projections.and_then(|sp| sp.by_alias.get(alias)),
            None => json_fields,
        };
        let regex_scan = |file_format: &str| {
            crate::execution::regex_batch_scan::RegexScan::for_source(
                file_format,
                single_alias.is_some(),
                effective_json,
            )
            .map(|res| res.map(|scan| scan.with_error_tracker(error_tracker.clone())))
        };
        let wrap_scope = |stream: Box<dyn BatchStream>| -> Box<dyn BatchStream> {
            match &single_alias {
                Some((alias, preserve_bare)) => Box::new(crate::execution::batch::ScopedBatchStream::new(
                    stream,
                    alias.clone(),
                    *preserve_bare,
                )),
                None => stream,
            }
        };
        // Standard input is read once (`StdinReadMoreThanOnce`), with transparent gzip
        // and zstd magic-byte auto-decompression.
        let open = |data_source: &DataSource| -> crate::execution::datasource::ReaderResult<Box<dyn std::io::Read>> {
            match data_source {
                DataSource::Stdin(..) => crate::execution::datasource::open_stdin(),
                DataSource::SpooledStdin(spool, ..) => crate::execution::datasource::open_spooled_stdin(spool),
                DataSource::File(path, ..) => crate::execution::datasource::open_path(path),
                DataSource::Files(..) => unreachable!("a single source"),
            }
        };
        let origin_for = |data_source: &DataSource| -> Option<crate::execution::datasource::InputOrigin> {
            match data_source {
                DataSource::Stdin(..) | DataSource::SpooledStdin(..) => {
                    Some(crate::execution::datasource::InputOrigin::known("stdin", 1))
                }
                DataSource::File(path, ..) => Some(crate::execution::datasource::InputOrigin::known(
                    path.display().to_string(),
                    1,
                )),
                DataSource::Files(..) => None,
            }
        };
        match data_source {
            DataSource::Stdin(file_format, _) if !crate::execution::datasource::stdin_reads_in_batches(file_format) => {
                None
            }
            DataSource::File(_, file_format, _)
            | DataSource::Stdin(file_format, _)
            | DataSource::SpooledStdin(_, file_format, _) => {
                let origin = origin_for(data_source);
                if file_format == "jsonl" {
                    let fields = effective_json?.clone();
                    return Some(
                        open(data_source)
                            .map(|reader| {
                                let scan = crate::execution::json_batch_scan::JsonBatchScanOperator::new_projected(
                                    Box::new(std::io::BufReader::with_capacity(64 * 1024, reader)),
                                    fields,
                                )
                                .with_origin(origin)
                                .with_error_tracker(error_tracker.clone());
                                wrap_scope(Box::new(scan))
                            })
                            .map_err(CreateStreamError::from),
                    );
                }
                if let Some(delim) = crate::execution::datasource::delimited_separator(file_format) {
                    let fields = effective_json?.clone();
                    return Some(
                        open(data_source)
                            .map(|reader| {
                                let scan = crate::execution::csv_batch_scan::CsvBatchScanOperator::new_projected(
                                    Box::new(std::io::BufReader::with_capacity(64 * 1024, reader)),
                                    delim,
                                    fields,
                                )
                                .with_origin(origin)
                                .with_error_tracker(error_tracker.clone());
                                wrap_scope(Box::new(scan))
                            })
                            .map_err(CreateStreamError::from),
                    );
                }
                if crate::execution::datasource::is_regex_format(file_format) {
                    let scan = match regex_scan(file_format)? {
                        Ok(scan) => scan,
                        Err(error) => return Some(Err(error)),
                    };
                    return Some(
                        open(data_source)
                            .map(|reader| {
                                let reader = std::io::BufReader::with_capacity(64 * 1024, reader);
                                wrap_scope(Box::new(scan.open(Box::new(reader)).with_origin(origin)))
                            })
                            .map_err(CreateStreamError::from),
                    );
                }
                if crate::execution::datasource::is_dynamic_format(file_format) {
                    return None;
                }
                let schema = LogSchema::from_format(file_format);
                let fields = match &single_alias {
                    Some((alias, _)) => scoped_projections?.fixed_fields_for(alias, &schema),
                    None => match ctx.required_fields {
                        Some(fields) => fields.to_vec(),
                        None => (0..schema.field_count()).collect(),
                    },
                };
                match open(data_source) {
                    Ok(file) => {
                        let reader: Box<dyn std::io::BufRead> = Box::new(std::io::BufReader::new(file));
                        let scan = BatchScanOperator::new(reader, schema, fields, vec![], None)
                            .with_origin(origin)
                            .with_error_tracker(error_tracker.clone());
                        Some(Ok(wrap_scope(Box::new(scan))))
                    }
                    Err(err) => Some(Err(CreateStreamError::from(err))),
                }
            }
            DataSource::Files(paths, file_format, _) if crate::execution::datasource::is_regex_format(file_format) => {
                if paths.is_empty() {
                    return None;
                }
                // The definition is compiled once for all shards. Each is opened when
                // the one before it ends, and a large plain shard is scanned in
                // parallel morsels.
                let scan = match regex_scan(file_format)? {
                    Ok(scan) => scan,
                    Err(error) => return Some(Err(error)),
                };
                let mut paths = paths.clone().into_iter();
                let memory = memory.clone();
                let stream = crate::execution::batch::LazyConcatBatchStream::new(scan.schema(), move || {
                    let Some(path) = paths.next() else {
                        return Ok(None);
                    };
                    let parallel_input = if threads > 1 {
                        parallel::open_parallel_input(&path)
                    } else {
                        None
                    };
                    let shard: Box<dyn BatchStream> = match parallel_input {
                        Some(input) => Box::new(crate::execution::pipeline::sinks::MorselStreamingStream::new(
                            crate::execution::pipeline::source::PipelineSource::FileRegex {
                                input,
                                scan: scan.clone(),
                            },
                            Vec::new(),
                            threads,
                            crate::execution::pipeline::source::MorselSplit::DynamicStreaming,
                            row_limit,
                            memory.clone(),
                        )),
                        None => {
                            let reader = crate::execution::datasource::open_path(&path)
                                .map_err(|err| StreamError::Get(CreateStreamError::from(err)))?;
                            let origin = Some(crate::execution::datasource::InputOrigin::known(
                                path.display().to_string(),
                                1,
                            ));
                            Box::new(
                                scan.open(Box::new(std::io::BufReader::with_capacity(64 * 1024, reader)))
                                    .with_origin(origin),
                            )
                        }
                    };
                    Ok(Some(shard))
                });
                Some(Ok(wrap_scope(Box::new(stream))))
            }
            DataSource::Files(paths, file_format, table_name) => {
                let is_projected_dynamic =
                    file_format == "jsonl" || crate::execution::datasource::is_delimited_format(file_format);
                if paths.is_empty()
                    || (crate::execution::datasource::is_dynamic_format(file_format)
                        && !(is_projected_dynamic && effective_json.is_some()))
                {
                    return None;
                }
                // Derive the schema without opening any file. The
                // factory retains one owned query context, not one per path.
                let batch_schema = if is_projected_dynamic {
                    let names = if file_format == "jsonl" {
                        effective_json?.json_column_names()
                    } else {
                        effective_json?.names().to_vec()
                    };
                    BatchSchema {
                        types: vec![ColumnType::Mixed; names.len()],
                        names,
                    }
                } else {
                    let schema = LogSchema::from_format(file_format);
                    let fields: Vec<_> = match &single_alias {
                        Some((alias, _)) => scoped_projections?.fixed_fields_for(alias, &schema),
                        None => match ctx.required_fields {
                            Some(fields) => fields.to_vec(),
                            None => (0..schema.field_count()).collect(),
                        },
                    };
                    BatchSchema {
                        names: fields.iter().map(|&i| schema.field_name(i).to_string()).collect(),
                        types: fields
                            .iter()
                            .map(|&i| crate::execution::batch_scan::datatype_to_column_type(&schema.field_type(i)))
                            .collect(),
                    }
                };
                let mut paths = paths.clone().into_iter();
                let file_format = file_format.clone();
                let table_name = table_name.clone();
                let variables = ctx.variables.clone();
                let registry = ctx.registry.clone();
                let required_fields = if let Some((alias, _)) = &single_alias {
                    if file_format != "jsonl" && !crate::execution::datasource::is_dynamic_format(&file_format) {
                        let schema = LogSchema::from_format(&file_format);
                        Some(scoped_projections?.fixed_fields_for(alias, &schema))
                    } else {
                        None
                    }
                } else {
                    ctx.required_fields.map(|fields| fields.to_vec())
                };
                let shard_json = effective_json.cloned();
                let memory = memory.clone();
                let error_tracker = error_tracker.clone();
                let stream = crate::execution::batch::LazyConcatBatchStream::new(batch_schema, move || {
                    let Some(path) = paths.next() else {
                        return Ok(None);
                    };
                    let node =
                        Node::DataSource(DataSource::File(path, file_format.clone(), table_name.clone()), vec![]);
                    node.try_get_batch_limited(
                        &variables,
                        &registry,
                        required_fields.as_deref(),
                        row_limit,
                        BatchOptions {
                            threads,
                            json_fields: shard_json.as_ref(),
                            scoped_projections: None,
                            memory: &memory,
                            join_build,
                            error_tracker: &error_tracker,
                        },
                    )
                    .unwrap_or_else(|| {
                        Err(CreateStreamError::Stream(Box::new(StreamError::General(
                            "a JSON shard cannot be read by the batch scanner".into(),
                        ))))
                    })
                    .map(Some)
                    .map_err(StreamError::from)
                });
                Some(Ok(wrap_scope(Box::new(stream))))
            }
        }
    }

    fn build_filter_batch(
        &self,
        source: &Node,
        formula: &Formula,
        row_limit: Option<usize>,
        ctx: BatchPlanCtx<'_>,
    ) -> Option<CreateStreamResult<Box<dyn BatchStream>>> {
        if let Some(stream) = crate::execution::pipeline::planner::try_build_parallel_streaming(self, row_limit, ctx) {
            return Some(stream);
        }
        // Try sequential predicate pushdown into regex-format or fixed-format DataSource
        if let Node::DataSource(ds, bindings) = source {
            if bindings.is_empty() {
                if let DataSource::File(path, file_format, _) = ds {
                    if crate::execution::datasource::is_regex_format(file_format) {
                        if let Some(scan_res) = crate::execution::regex_batch_scan::RegexScan::for_source(
                            file_format,
                            false,
                            ctx.options.json_fields,
                        ) {
                            let scan = match scan_res {
                                Ok(scan) => scan.with_error_tracker(ctx.options.error_tracker.clone()),
                                Err(error) => return Some(Err(error)),
                            };
                            let (scan, covers_all) = scan.with_pushed_filter(formula, ctx.variables, None);
                            return Some(
                                crate::execution::datasource::open_path(path)
                                    .map(|file| {
                                        let reader: Box<dyn std::io::BufRead> =
                                            Box::new(std::io::BufReader::with_capacity(64 * 1024, file));
                                        let origin = Some(crate::execution::datasource::InputOrigin::known(
                                            path.display().to_string(),
                                            1,
                                        ));
                                        let stream: Box<dyn BatchStream> =
                                            Box::new(scan.open(reader).with_origin(origin));
                                        if covers_all {
                                            stream
                                        } else {
                                            Box::new(BatchFilterOperator::new(
                                                stream,
                                                formula.clone(),
                                                ctx.variables.clone(),
                                                ctx.registry.clone(),
                                            ))
                                        }
                                    })
                                    .map_err(CreateStreamError::from),
                            );
                        }
                    } else if !crate::execution::datasource::is_dynamic_format(file_format) {
                        let schema = LogSchema::from_format(file_format);
                        let filter_fields =
                            crate::execution::field_analysis::extract_fields_from_formula(formula, &schema);
                        let mut all_fields = match ctx.required_fields {
                            Some(fields) => fields.to_vec(),
                            None => (0..schema.field_count()).collect(),
                        };
                        for &fi in &filter_fields {
                            if !all_fields.contains(&fi) {
                                all_fields.push(fi);
                            }
                        }
                        all_fields.sort();
                        all_fields.dedup();

                        match crate::execution::datasource::open_path(path) {
                            Ok(file) => {
                                let reader: Box<dyn std::io::BufRead> = Box::new(std::io::BufReader::new(file));
                                let scan = BatchScanOperator::new(
                                    reader,
                                    schema,
                                    all_fields,
                                    filter_fields,
                                    Some((formula.clone(), ctx.variables.clone(), ctx.registry.clone())),
                                )
                                .with_origin(Some(crate::execution::datasource::InputOrigin::known(
                                    path.display().to_string(),
                                    1,
                                )))
                                .with_error_tracker(ctx.options.error_tracker.clone());
                                return Some(Ok(Box::new(scan) as Box<dyn BatchStream>));
                            }
                            Err(err) => return Some(Err(CreateStreamError::from(err))),
                        }
                    }
                }
            }
        }
        // Fallback: wrap with BatchFilterOperator for non-DataSource children
        match source.try_get_batch_limited(ctx.variables, ctx.registry, ctx.required_fields, None, ctx.options) {
            Some(Ok(batch_stream)) => {
                let filter = BatchFilterOperator::new(
                    batch_stream,
                    formula.clone(),
                    ctx.variables.clone(),
                    ctx.registry.clone(),
                );
                Some(Ok(Box::new(filter) as Box<dyn BatchStream>))
            }
            Some(Err(e)) => Some(Err(e)),
            None => None,
        }
    }

    fn build_limit_batch(
        &self,
        count: u64,
        source: &Node,
        row_limit: Option<usize>,
        ctx: BatchPlanCtx<'_>,
    ) -> Option<CreateStreamResult<Box<dyn BatchStream>>> {
        if count == 0 {
            // LIMIT 0 yields no rows and must not eagerly build blocking children
            // (joins, set operations, sorts) (`Logq.runQuery_limit_zero`), while keeping a
            // statically known output schema so `UNION ALL` and `FULL JOIN` do not see 0 columns.
            let names = match source.batch_schema_shape() {
                super::pipeline_choice::BatchSchemaShape::Fixed(names) => names,
                super::pipeline_choice::BatchSchemaShape::UniformOpaque
                | super::pipeline_choice::BatchSchemaShape::Varying => vec![],
            };
            let types = vec![ColumnType::Mixed; names.len()];
            let empty = crate::execution::batch::PrecomputedBatchStream::new(vec![], BatchSchema { names, types });
            return Some(Ok(Box::new(empty) as Box<dyn BatchStream>));
        }
        let count = row_count(count);
        let child_limit = Some(count);
        let effective_limit = match (row_limit, child_limit) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        match source.try_get_batch_limited(
            ctx.variables,
            ctx.registry,
            ctx.required_fields,
            effective_limit,
            ctx.options,
        ) {
            Some(Ok(batch_stream)) => {
                let limit = BatchLimitOperator::new(batch_stream, count);
                Some(Ok(Box::new(limit) as Box<dyn BatchStream>))
            }
            Some(Err(e)) => Some(Err(e)),
            None => None,
        }
    }

    fn build_offset_batch(
        &self,
        offset: u64,
        source: &Node,
        row_limit: Option<usize>,
        ctx: BatchPlanCtx<'_>,
    ) -> Option<CreateStreamResult<Box<dyn BatchStream>>> {
        // Propagate `offset + limit` down so `ORDER BY ... LIMIT k OFFSET m` can
        // run bounded top-N of size `m + k` and drop the first `m` (`Sort.topN_offset_eq`).
        let offset = row_count(offset);
        let child_limit = row_limit.map(|k| k.saturating_add(offset));
        match source.try_get_batch_limited(
            ctx.variables,
            ctx.registry,
            ctx.required_fields,
            child_limit,
            ctx.options,
        ) {
            Some(Ok(batch_stream)) => {
                if offset == 0 {
                    Some(Ok(batch_stream))
                } else {
                    let op = BatchOffsetOperator::new(batch_stream, offset);
                    Some(Ok(Box::new(op) as Box<dyn BatchStream>))
                }
            }
            Some(Err(e)) => Some(Err(e)),
            None => None,
        }
    }

    fn build_map_batch(
        &self,
        named_list: &[Named],
        source: &Node,
        row_limit: Option<usize>,
        ctx: BatchPlanCtx<'_>,
    ) -> Option<CreateStreamResult<Box<dyn BatchStream>>> {
        let is_simple =
            crate::execution::pipeline::planner::is_simple_projection(named_list, ctx.options.scoped_projections);
        if !is_simple && !BatchExpressionOperator::supports(named_list) {
            return None;
        }
        // SELECT * over a bare DataSource gains nothing from batch —
        // columnar parse + BatchToRowAdapter is pure overhead.
        if named_list.iter().any(Named::is_non_expression) && matches!(source, Node::DataSource(..)) {
            return None;
        }
        // Wildcard projection (`*`) over a UNION whose branch schemas are not statically identical
        // cannot freeze output columns to the left branch's `BatchSchema`; fall back to row Map.
        if named_list.iter().any(Named::is_non_expression) && source.has_varying_batch_schema() {
            return None;
        }
        if let Some(stream) = crate::execution::pipeline::planner::try_build_parallel_streaming(self, row_limit, ctx) {
            return Some(stream);
        }
        match source.try_get_batch_limited(ctx.variables, ctx.registry, ctx.required_fields, row_limit, ctx.options) {
            Some(Ok(batch_stream)) => {
                let is_simple_for_stream = is_simple
                    || (!source.has_varying_batch_schema()
                        && crate::execution::pipeline::planner::is_simple_projection_for_schema(
                            named_list,
                            batch_stream.schema(),
                            batch_stream.scopes(),
                        ));
                if !is_simple_for_stream {
                    // A row Map below LIMIT is evaluated only for the
                    // requested active rows. Scan limits are hints and
                    // sequential scans can return a larger batch.
                    let batch_stream: Box<dyn BatchStream> = match row_limit {
                        Some(limit) => Box::new(BatchLimitOperator::new(batch_stream, limit)),
                        None => batch_stream,
                    };
                    return Some(Ok(Box::new(
                        BatchExpressionOperator::new(
                            batch_stream,
                            named_list,
                            ctx.variables.clone(),
                            ctx.registry.clone(),
                        )
                        .with_memory_tracker(ctx.options.memory.clone()),
                    )));
                }
                let mut projection = Vec::new();
                for (position, named) in named_list.iter().enumerate() {
                    match named {
                        Named::Star => projection.extend(
                            batch_stream
                                .schema()
                                .names
                                .iter()
                                .map(|n| (PathExpr::new(vec![PathSegment::AttrName(n.clone())]), n.clone())),
                        ),
                        Named::Expression(Expression::Variable(path), alias) => {
                            let default_name = match path.path_segments.last() {
                                Some(PathSegment::AttrName(n)) => n.clone(),
                                _ => unreachable!("simple projection {position}"),
                            };
                            projection.push((path.clone(), alias.clone().unwrap_or(default_name)));
                        }
                        _ => unreachable!("simple projection {position}"),
                    }
                }
                let project = BatchProjectOperator::with_path_projection(batch_stream, projection)
                    .with_scope(ctx.variables.clone());
                Some(Ok(Box::new(project) as Box<dyn BatchStream>))
            }
            Some(Err(e)) => Some(Err(e)),
            None => None,
        }
    }

    fn build_groupby_batch(
        &self,
        keys: &[PathExpr],
        aggregates: &[NamedAggregate],
        source: &Node,
        ctx: BatchPlanCtx<'_>,
    ) -> Option<CreateStreamResult<Box<dyn BatchStream>>> {
        let materialized = Self::materialized_aggregate_inputs(aggregates, source, ctx.variables);
        let aggregates = &materialized;
        // Scan-time aggregation pushdown: for ungrouped single-aggregate queries (e.g.
        // `SELECT COUNT(*) FROM t WHERE ...`), push the aggregation into the scan operator
        // to avoid constructing columns.
        let computed = matches!(source, Node::Map(named_list, _)
            if !crate::execution::pipeline::planner::is_simple_projection(named_list, ctx.options.scoped_projections));
        if keys.is_empty() && aggregates.len() == 1 && !computed {
            if let Some(scan_agg) = Self::detect_scan_aggregation(&aggregates[0]) {
                let names = crate::execution::batch_groupby::output_names(keys, aggregates);
                if let Some(scan_result) = Self::try_build_scan_with_aggregation(
                    source,
                    &scan_agg,
                    &names[0],
                    ctx.variables,
                    ctx.registry,
                    ctx.options.threads,
                    ctx.options.memory,
                    ctx.options.error_tracker,
                ) {
                    return Some(scan_result);
                }
            }
        }

        if let Some(result) = Self::try_build_parallel_distinct_counts(keys, aggregates, source, ctx) {
            return Some(result);
        }
        if let Some(result) = Self::try_build_parallel_aggregation(keys, aggregates, source, ctx) {
            return Some(result);
        }

        // Compute constant time buckets in batches, then aggregate without assuming input order.
        if let Some(params) = Self::detect_time_bucket_groupby(keys, source, ctx.variables) {
            let required = self.compute_required_fields_for_batch();
            match params.map_source.try_get_batch_limited(
                ctx.variables,
                ctx.registry,
                required.as_deref(),
                None,
                ctx.options,
            ) {
                Some(Ok(batch_stream)) => {
                    let op = crate::execution::batch_streaming_groupby::BatchStreamingGroupByOperator::new(
                        batch_stream,
                        params.timestamp_column,
                        params.bucket_interval,
                        params.bucket_alias,
                        params.position,
                        aggregates.clone(),
                        ctx.variables.clone(),
                        ctx.registry.clone(),
                    )
                    .with_memory_tracker(ctx.options.memory.clone());
                    return Some(Ok(Box::new(op) as Box<dyn BatchStream>));
                }
                Some(Err(e)) => return Some(Err(e)),
                None => {} // Fall through to hash-based path
            }
        }
        // Hash-based fallback
        match source.try_get_batch_limited(ctx.variables, ctx.registry, ctx.required_fields, None, ctx.options) {
            Some(Ok(batch_stream)) => {
                let groupby = crate::execution::batch_groupby::BatchGroupByOperator::new(
                    batch_stream,
                    keys.to_vec(),
                    aggregates.clone(),
                    ctx.variables.clone(),
                    ctx.registry.clone(),
                )
                .with_memory_tracker(ctx.options.memory.clone());
                Some(Ok(Box::new(groupby) as Box<dyn BatchStream>))
            }
            Some(Err(e)) => Some(Err(e)),
            None => None,
        }
    }

    fn build_orderby_batch(
        &self,
        sort_columns: &[PathExpr],
        orderings: &[Ordering],
        source: &Node,
        row_limit: Option<usize>,
        ctx: BatchPlanCtx<'_>,
    ) -> Option<CreateStreamResult<Box<dyn BatchStream>>> {
        if source.has_varying_batch_schema() {
            return None;
        }
        if let Some(result) = Self::try_build_parallel_top_n(sort_columns, orderings, row_limit, source, ctx) {
            return Some(result);
        }
        match source.try_get_batch_limited(ctx.variables, ctx.registry, ctx.required_fields, None, ctx.options) {
            Some(Ok(batch_stream)) => {
                let op = if let Some(limit) = row_limit {
                    crate::execution::batch_orderby::BatchOrderByOperator::new_top_n(
                        batch_stream,
                        sort_columns.to_vec(),
                        orderings.to_vec(),
                        limit,
                    )
                } else {
                    crate::execution::batch_orderby::BatchOrderByOperator::new(
                        batch_stream,
                        sort_columns.to_vec(),
                        orderings.to_vec(),
                    )
                }
                .with_memory_tracker(ctx.options.memory.clone())
                .with_threads(ctx.options.threads);
                Some(Ok(Box::new(op) as Box<dyn BatchStream>))
            }
            Some(Err(e)) => Some(Err(e)),
            None => None,
        }
    }

    fn build_distinct_batch(
        &self,
        source: &Node,
        row_limit: Option<usize>,
        ctx: BatchPlanCtx<'_>,
    ) -> Option<CreateStreamResult<Box<dyn BatchStream>>> {
        // DISTINCT reads its whole input unless a LIMIT above it stops early, so the
        // scan workers can group the rows and the consumer merges their states (preserving
        // any valid prefix strictly before a stream error via `preserve_prefix_on_error`).
        // Under a LIMIT the streaming operator stays, so later input and its errors stay unread.
        // A budgeted query keeps it too: each worker would retain its own copy of a key
        // that occurs in several chunks, so acceptance would depend on the thread count.
        if row_limit.is_none() && ctx.options.memory.limit().is_none() {
            if let Some(result) = Self::try_build_parallel_distinct(source, ctx) {
                return Some(result);
            }
        }
        match source.try_get_batch_limited(ctx.variables, ctx.registry, ctx.required_fields, None, ctx.options) {
            Some(Ok(batch_stream)) => {
                let op = crate::execution::batch_distinct::BatchDistinctOperator::new(batch_stream)
                    .with_memory_tracker(ctx.options.memory.clone());
                Some(Ok(Box::new(op) as Box<dyn BatchStream>))
            }
            Some(Err(e)) => Some(Err(e)),
            None => None,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn build_hash_join_batch(
        &self,
        left: &Node,
        right: &Node,
        equi_keys: &[(PathExpr, PathExpr)],
        residual: Option<&Formula>,
        join_type: LogicalJoinType,
        row_limit: Option<usize>,
        ctx: BatchPlanCtx<'_>,
    ) -> Option<CreateStreamResult<Box<dyn BatchStream>>> {
        let BatchOptions {
            threads,
            scoped_projections,
            memory,
            join_build,
            ..
        } = ctx.options;
        if equi_keys.is_empty()
            || scoped_projections.is_none()
            || left.has_varying_batch_schema()
            || right.has_varying_batch_schema()
        {
            return None;
        }
        if residual.is_some_and(|r| !crate::execution::batch_expression::BoundFormula::supports(r)) {
            return None;
        }
        // The smaller input is built on (`join_build.rs`). With several threads the join
        // is then the source of a morsel pipeline (`extract_pipeline`, reached through
        // the builder below); on one thread it is emitted here. A left-side build that
        // does not complete, because an input fails or the tables do not fit, is
        // discarded, and this join and those below it run as they are written, which
        // reads the inputs again and reproduces the rows and the error of the
        // right-side build.
        let check_absent = crate::execution::types::hash_join_needs_absent_key_check(equi_keys, residual);
        if threads <= 1
            && !check_absent
            && join_build == crate::execution::join_build::JoinBuild::Choose
            && crate::execution::spill::spill_row_threshold("LOGQ_SPILL_JOIN_ROWS").is_none()
            && crate::execution::join_build::planned_build_side(left, right, join_type)
                == crate::execution::join_build::BuildSide::Left
        {
            return match crate::execution::join_build::bucket_join_source(
                crate::execution::join_build::BucketJoinSpec {
                    left,
                    right,
                    equi_keys,
                    residual,
                    join_type,
                },
                ctx.variables,
                ctx.registry,
                ctx.options,
            ) {
                Ok(join) => Some(Ok(join.open())),
                Err(Some(error)) => Some(Err(error)),
                Err(None) => self.try_get_batch_limited(
                    ctx.variables,
                    ctx.registry,
                    ctx.required_fields,
                    row_limit,
                    BatchOptions {
                        join_build: crate::execution::join_build::JoinBuild::RightOnly,
                        ..ctx.options
                    },
                ),
            };
        }
        if let Some(stream) = crate::execution::pipeline::planner::try_build_parallel_streaming(self, row_limit, ctx) {
            return Some(stream);
        }
        // Build right hash table first (closing right before opening left to avoid
        // overlapping thread pools). When a tight `--max-memory` budget (`>= 128 KiB`)
        // already fell back from the parallel pipeline above, stream inputs on 1 thread
        // so `MorselStreamingStream`'s reorder buffer does not consume the Grace spill
        // budget.
        let spill_single_thread = threads > 1
            && memory
                .limit()
                .is_some_and(|b| b >= crate::execution::spill::MIN_HASH_SPILL_BUDGET);
        let join_side_options = if spill_single_thread {
            BatchOptions {
                threads: 1,
                ..ctx.options
            }
        } else {
            ctx.options
        };
        // Stage skipped-row counts while eagerly building `right` so a fallback to row execution
        // (when `left` returns `None`) never double-counts skipped rows on re-scan.
        let right_staged_errors = crate::execution::datasource::ErrorTracker::new(ctx.options.error_tracker.mode());
        let right_options = BatchOptions {
            error_tracker: &right_staged_errors,
            ..join_side_options
        };
        let right_fields = right.compute_required_fields_for_batch();
        let right_stream = match right.try_get_batch_limited(
            ctx.variables,
            ctx.registry,
            right_fields.as_deref(),
            None,
            right_options,
        ) {
            Some(Ok(stream)) => stream,
            Some(Err(e)) => return Some(Err(e)),
            None => return None,
        };
        let left_keys: Vec<PathExpr> = equi_keys.iter().map(|(l, _)| l.clone()).collect();
        let right_keys: Vec<PathExpr> = equi_keys.iter().map(|(_, r)| r.clone()).collect();
        let (built, right_plan) = match crate::execution::batch_hash_join::HashJoinTable::build_or_spill_with_options(
            right_stream,
            &right_keys,
            memory.clone(),
            join_side_options.threads,
            join_type == LogicalJoinType::Full || check_absent,
        ) {
            Ok(t) => t,
            Err(e) => return Some(Err(CreateStreamError::from(e))),
        };
        let left_fields = left.compute_required_fields_for_batch();
        let left_stream = match left.try_get_batch_limited(
            ctx.variables,
            ctx.registry,
            left_fields.as_deref(),
            None,
            join_side_options,
        ) {
            Some(Ok(stream)) => stream,
            Some(Err(e)) => return Some(Err(e)),
            None => return None,
        };
        ctx.options
            .error_tracker
            .record_skipped_n(right_staged_errors.skipped_count());
        let probe_spec = crate::execution::batch_hash_join::JoinProbeSpec {
            left_key_fields: left_keys,
            residual: residual.cloned(),
            join_type,
            projections: scoped_projections,
            variables: ctx.variables.clone(),
            registry: ctx.registry.clone(),
        };
        match built {
            crate::execution::batch_hash_join::JoinBuildResult::InMemory(table) => {
                let mut op =
                    crate::execution::batch_hash_join::BatchHashJoinOperator::new(left_stream, table, probe_spec)
                        .with_right_plan(right_plan);
                if check_absent {
                    op = op.with_absent_key_check(right_keys);
                }
                Some(Ok(Box::new(op) as Box<dyn BatchStream>))
            }
            crate::execution::batch_hash_join::JoinBuildResult::Spilled(spilled_right) => {
                let mut op = crate::execution::batch_hash_join::GraceHashJoinOperator::new(
                    left_stream,
                    spilled_right,
                    probe_spec,
                )
                .with_right_plan(right_plan);
                if check_absent {
                    op = op.with_absent_key_check(true);
                }
                Some(Ok(Box::new(op) as Box<dyn BatchStream>))
            }
        }
    }

    fn build_union_batch(
        &self,
        left: &Node,
        right: &Node,
        alignment: &crate::common::types::SetOpAlignment,
        row_limit: Option<usize>,
        ctx: BatchPlanCtx<'_>,
    ) -> Option<CreateStreamResult<Box<dyn BatchStream>>> {
        let BatchOptions {
            threads,
            memory,
            join_build,
            error_tracker,
            ..
        } = ctx.options;
        let left_json = left.required_json_projection(ctx.variables);
        let left_scoped = crate::execution::field_analysis::extract_scoped_projections(left);
        let right_json = right.required_json_projection(ctx.variables);
        let right_scoped = crate::execution::field_analysis::extract_scoped_projections(right);
        if left
            .batch_support_with_memory(left_json.is_some(), left_scoped.as_ref(), ctx.variables, memory.limit())
            .is_err()
            || right
                .batch_support_with_memory(
                    right_json.is_some(),
                    right_scoped.as_ref(),
                    ctx.variables,
                    memory.limit(),
                )
                .is_err()
        {
            return None;
        }
        let left_fields = left.compute_required_fields_for_batch();
        let left_stream = match left.try_get_batch_limited(
            ctx.variables,
            ctx.registry,
            left_fields.as_deref(),
            row_limit,
            BatchOptions {
                threads,
                json_fields: left_json.as_ref(),
                scoped_projections: left_scoped.as_ref(),
                memory,
                join_build,
                error_tracker,
            },
        ) {
            Some(Ok(stream)) => stream,
            Some(Err(e)) => return Some(Err(e)),
            None => return None,
        };
        let right_node = right.clone();
        let right_vars = ctx.variables.clone();
        let right_registry = ctx.registry.clone();
        let right_memory = memory.clone();
        let right_error_tracker = error_tracker.clone();
        let right_fields = right.compute_required_fields_for_batch();
        // Do not push an outer `row_limit` into a dynamic `DynamicPositional` right branch:
        // `BatchUniformProbe` must inspect the full right stream (until EOF or a disagreeing
        // schema) before deciding whether positional renaming applies.
        let right_limit = if alignment.allows_right_limit_pushdown() {
            row_limit
        } else {
            None
        };
        let make_right = Box::new(move || -> StreamResult<Box<dyn BatchStream>> {
            right_node
                .try_get_batch_limited(
                    &right_vars,
                    &right_registry,
                    right_fields.as_deref(),
                    right_limit,
                    BatchOptions {
                        threads,
                        json_fields: right_json.as_ref(),
                        scoped_projections: right_scoped.as_ref(),
                        memory: &right_memory,
                        join_build,
                        error_tracker: &right_error_tracker,
                    },
                )
                .unwrap_or_else(|| {
                    Err(CreateStreamError::Stream(Box::new(StreamError::General(
                        "right branch of UNION cannot be executed in batch mode".into(),
                    ))))
                })
                .map_err(StreamError::from)
        });
        let op = crate::execution::batch_setop::BatchUnionOperator::new_lazy(
            left_stream,
            make_right,
            alignment.clone(),
            memory.clone(),
        );
        Some(Ok(Box::new(op) as Box<dyn BatchStream>))
    }

    fn build_set_filter_batch(
        &self,
        left: &Node,
        right: &Node,
        intersect: bool,
        all: bool,
        alignment: &crate::common::types::SetOpAlignment,
        ctx: BatchPlanCtx<'_>,
    ) -> Option<CreateStreamResult<Box<dyn BatchStream>>> {
        let BatchOptions {
            threads,
            memory,
            join_build,
            error_tracker,
            ..
        } = ctx.options;
        let left_json = left.required_json_projection(ctx.variables);
        let left_scoped = crate::execution::field_analysis::extract_scoped_projections(left);
        let right_json = right.required_json_projection(ctx.variables);
        let right_scoped = crate::execution::field_analysis::extract_scoped_projections(right);
        if left
            .batch_support_with_memory(left_json.is_some(), left_scoped.as_ref(), ctx.variables, memory.limit())
            .is_err()
            || right
                .batch_support_with_memory(
                    right_json.is_some(),
                    right_scoped.as_ref(),
                    ctx.variables,
                    memory.limit(),
                )
                .is_err()
        {
            return None;
        }
        let right_fields = right.compute_required_fields_for_batch();
        let right_stream = match right.try_get_batch_limited(
            ctx.variables,
            ctx.registry,
            right_fields.as_deref(),
            None,
            BatchOptions {
                threads,
                json_fields: right_json.as_ref(),
                scoped_projections: right_scoped.as_ref(),
                memory,
                join_build,
                error_tracker,
            },
        ) {
            Some(Ok(stream)) => stream,
            Some(Err(e)) => return Some(Err(e)),
            None => return None,
        };
        let (bag, right_plan) =
            match crate::execution::batch_setop::RightRowBag::build_or_spill(right_stream, memory.clone()) {
                Ok(built) => built,
                Err(e) => return Some(Err(CreateStreamError::from(e))),
            };
        let left_fields = left.compute_required_fields_for_batch();
        let left_stream = match left.try_get_batch_limited(
            ctx.variables,
            ctx.registry,
            left_fields.as_deref(),
            None,
            BatchOptions {
                threads,
                json_fields: left_json.as_ref(),
                scoped_projections: left_scoped.as_ref(),
                memory,
                join_build,
                error_tracker,
            },
        ) {
            Some(Ok(stream)) => stream,
            Some(Err(e)) => return Some(Err(e)),
            None => return None,
        };
        let op = if intersect {
            crate::execution::batch_setop::BatchSetFilterOperator::new_intersect(
                left_stream,
                bag,
                all,
                alignment.clone(),
                memory.clone(),
            )
        } else {
            crate::execution::batch_setop::BatchSetFilterOperator::new_except(
                left_stream,
                bag,
                all,
                alignment.clone(),
                memory.clone(),
            )
        }
        .with_right_plan(right_plan);
        let stream: Box<dyn BatchStream> = Box::new(op);
        if !intersect && !all {
            let distinct = crate::execution::batch_distinct::BatchDistinctOperator::new(stream)
                .with_memory_tracker(memory.clone());
            return Some(Ok(Box::new(distinct) as Box<dyn BatchStream>));
        }
        Some(Ok(stream))
    }

    fn build_alias_batch(
        &self,
        alias: &str,
        preserve_bare: bool,
        child: &Node,
        row_limit: Option<usize>,
        ctx: BatchPlanCtx<'_>,
    ) -> Option<CreateStreamResult<Box<dyn BatchStream>>> {
        let BatchOptions {
            threads,
            memory,
            join_build,
            error_tracker,
            ..
        } = ctx.options;
        let child_json = child.required_json_projection(ctx.variables);
        let child_scoped = crate::execution::field_analysis::extract_scoped_projections(child);
        if child.has_varying_batch_schema()
            || child
                .batch_support_with_memory(
                    child_json.is_some(),
                    child_scoped.as_ref(),
                    ctx.variables,
                    memory.limit(),
                )
                .is_err()
        {
            return None;
        }
        let child_fields = child.compute_required_fields_for_batch();
        let child_stream = match child.try_get_batch_limited(
            ctx.variables,
            ctx.registry,
            child_fields.as_deref(),
            row_limit,
            BatchOptions {
                threads,
                json_fields: child_json.as_ref(),
                scoped_projections: child_scoped.as_ref(),
                memory,
                join_build,
                error_tracker,
            },
        ) {
            Some(Ok(stream)) => stream,
            Some(Err(e)) => return Some(Err(e)),
            None => return None,
        };
        Some(Ok(Box::new(crate::execution::batch::ScopedBatchStream::new(
            child_stream,
            alias.to_string(),
            preserve_bare,
        )) as Box<dyn BatchStream>))
    }
}
