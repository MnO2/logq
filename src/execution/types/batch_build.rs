//! The batch builder: one batch stream for a plan subtree, or `None` where the subtree
//! must run on rows.

use super::*;
use crate::common::types::{DataSource, Variables};
use crate::execution::batch::{BatchSchema, BatchStream, ColumnType};
use crate::execution::batch_filter::BatchFilterOperator;
use crate::execution::batch_limit::{BatchLimitOperator, BatchOffsetOperator};
use crate::execution::batch_project::{BatchExpressionOperator, BatchProjectOperator};
use crate::execution::batch_scan::BatchScanOperator;
use crate::execution::field_analysis::JsonProjection;
use crate::execution::log_schema::LogSchema;
use crate::execution::parallel;
use crate::functions::FunctionRegistry;
use crate::syntax::ast::{PathExpr, PathSegment};
use std::sync::Arc;

impl Node {
    /// Try to build a batch pipeline for this node subtree.
    /// Returns None if this node pattern isn't supported for batch execution.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn try_get_batch(
        &self,
        variables: &Variables,
        registry: &Arc<FunctionRegistry>,
        required_fields: &[usize],
        threads: usize,
        json_fields: Option<&JsonProjection>,
        scoped_projections: Option<&crate::execution::field_analysis::ScopedProjections>,
        memory: &crate::execution::memory::MemoryTracker,
    ) -> Option<CreateStreamResult<Box<dyn BatchStream>>> {
        self.try_get_batch_limited(
            variables,
            registry,
            required_fields,
            None,
            BatchOptions {
                threads,
                json_fields,
                scoped_projections,
                memory,
                // Above the root nothing ran in batches.
                fixed_scan: crate::execution::batch_scan::FixedScanMode::RowCompatible,
                join_build: crate::execution::join_build::JoinBuild::Choose,
            },
        )
    }

    /// Like `try_get_batch` but with an optional row limit hint.
    /// When a LIMIT is known, it's propagated to parallel scan operators
    /// so they can stop scanning early once enough rows have been found.
    ///
    /// `options` are those of this node's parent (see [`BatchOptions::below`]).
    pub(crate) fn try_get_batch_limited(
        &self,
        variables: &Variables,
        registry: &Arc<FunctionRegistry>,
        required_fields: &[usize],
        row_limit: Option<usize>,
        options: BatchOptions<'_>,
    ) -> Option<CreateStreamResult<Box<dyn BatchStream>>> {
        let BatchOptions {
            threads,
            json_fields,
            scoped_projections,
            memory,
            join_build,
            ..
        } = options;
        // Builders that take this node itself get the parent's options; its children get its own.
        let parent_options = options;
        let options = options.below(self, variables);
        let fixed_scan = options.fixed_scan;
        match self {
            Node::DataSource(data_source, bindings) => {
                let single_alias: Option<(String, bool)> = match bindings.as_slice() {
                    [] => None,
                    [b] if b.path_expr.path_segments.is_empty() && b.idx_name.is_none() => {
                        Some((b.name.clone(), b.preserve_source))
                    }
                    _ => return None, // complex bindings need row-based ProjectionStream
                };
                if let Some(stream) = crate::execution::pipeline::planner::try_build_parallel_streaming(
                    self,
                    variables,
                    registry,
                    required_fields,
                    row_limit,
                    parent_options,
                ) {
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
                // Standard input is read once (`StdinReadMoreThanOnce`), as the row reader
                // reads it: no decompression. Fixed formats keep the row reader on stdin.
                let open =
                    |data_source: &DataSource| -> crate::execution::datasource::ReaderResult<Box<dyn std::io::Read>> {
                        match data_source {
                            DataSource::Stdin(..) => Ok(Box::new(std::io::stdin())),
                            DataSource::File(path, ..) => crate::execution::datasource::open_path(path),
                            DataSource::Files(..) => unreachable!("a single source"),
                        }
                    };
                match data_source {
                    DataSource::Stdin(file_format, _)
                        if !crate::execution::datasource::stdin_reads_in_batches(file_format) =>
                    {
                        None
                    }
                    DataSource::File(_, file_format, _) | DataSource::Stdin(file_format, _) => {
                        if file_format == "jsonl" {
                            let fields = effective_json?.clone();
                            return Some(
                                open(data_source)
                                    .map(|reader| {
                                        let scan =
                                            crate::execution::json_batch_scan::JsonBatchScanOperator::new_projected(
                                                Box::new(std::io::BufReader::with_capacity(64 * 1024, reader)),
                                                fields,
                                            );
                                        wrap_scope(Box::new(scan))
                                    })
                                    .map_err(|_| CreateStreamError::Io),
                            );
                        }
                        if let Some(delim) = crate::execution::datasource::delimited_separator(file_format) {
                            let fields = effective_json?.clone();
                            return Some(
                                open(data_source)
                                    .map(|reader| {
                                        let scan =
                                            crate::execution::csv_batch_scan::CsvBatchScanOperator::new_projected(
                                                Box::new(std::io::BufReader::with_capacity(64 * 1024, reader)),
                                                delim,
                                                fields,
                                            );
                                        wrap_scope(Box::new(scan))
                                    })
                                    .map_err(|_| CreateStreamError::Io),
                            );
                        }
                        if crate::execution::datasource::is_regex_format(file_format) {
                            let scan = match regex_scan(file_format)? {
                                Ok(scan) => scan,
                                Err(error) => return Some(Err(error)),
                            };
                            // The row reader fails a file it cannot open with `Reader Error`.
                            return Some(
                                open(data_source)
                                    .map(|reader| {
                                        let reader = std::io::BufReader::with_capacity(64 * 1024, reader);
                                        wrap_scope(Box::new(scan.open(Box::new(reader))))
                                    })
                                    .map_err(|_| CreateStreamError::Reader),
                            );
                        }
                        if crate::execution::datasource::is_dynamic_format(file_format) {
                            return None;
                        }
                        let schema = LogSchema::from_format(file_format);
                        let fields = match &single_alias {
                            Some((alias, _)) => scoped_projections?.fixed_fields_for(alias, &schema),
                            None => {
                                if required_fields.is_empty() {
                                    (0..schema.field_count()).collect()
                                } else {
                                    required_fields.to_vec()
                                }
                            }
                        };
                        match open(data_source) {
                            Ok(file) => {
                                let reader: Box<dyn std::io::BufRead> = Box::new(std::io::BufReader::new(file));
                                let scan =
                                    BatchScanOperator::new(reader, schema, fields, vec![], None).with_mode(fixed_scan);
                                Some(Ok(wrap_scope(Box::new(scan))))
                            }
                            Err(_) => Some(Err(CreateStreamError::Io)),
                        }
                    }
                    DataSource::Files(paths, file_format, _)
                        if crate::execution::datasource::is_regex_format(file_format) =>
                    {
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
                                        .map_err(|_| StreamError::Get(CreateStreamError::Reader))?;
                                    Box::new(scan.open(Box::new(std::io::BufReader::with_capacity(64 * 1024, reader))))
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
                                None => {
                                    if required_fields.is_empty() {
                                        (0..schema.field_count()).collect()
                                    } else {
                                        required_fields.to_vec()
                                    }
                                }
                            };
                            BatchSchema {
                                names: fields.iter().map(|&i| schema.field_name(i).to_string()).collect(),
                                types: fields
                                    .iter()
                                    .map(|&i| {
                                        crate::execution::batch_scan::datatype_to_column_type(&schema.field_type(i))
                                    })
                                    .collect(),
                            }
                        };
                        let mut paths = paths.clone().into_iter();
                        let file_format = file_format.clone();
                        let table_name = table_name.clone();
                        let variables = variables.clone();
                        let registry = registry.clone();
                        let required_fields = if let Some((alias, _)) = &single_alias {
                            if file_format != "jsonl" && !crate::execution::datasource::is_dynamic_format(&file_format)
                            {
                                let schema = LogSchema::from_format(&file_format);
                                scoped_projections?.fixed_fields_for(alias, &schema)
                            } else {
                                Vec::new()
                            }
                        } else {
                            required_fields.to_vec()
                        };
                        let shard_json = effective_json.cloned();
                        let memory = memory.clone();
                        let stream = crate::execution::batch::LazyConcatBatchStream::new(batch_schema, move || {
                            let Some(path) = paths.next() else {
                                return Ok(None);
                            };
                            let node = Node::DataSource(
                                DataSource::File(path, file_format.clone(), table_name.clone()),
                                vec![],
                            );
                            node.try_get_batch_limited(
                                &variables,
                                &registry,
                                &required_fields,
                                row_limit,
                                BatchOptions {
                                    threads,
                                    json_fields: shard_json.as_ref(),
                                    scoped_projections: None,
                                    memory: &memory,
                                    fixed_scan,
                                    join_build,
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
            Node::Filter(source, formula) => {
                if let Some(stream) = crate::execution::pipeline::planner::try_build_parallel_streaming(
                    self,
                    variables,
                    registry,
                    required_fields,
                    row_limit,
                    parent_options,
                ) {
                    return Some(stream);
                }
                // Try sequential predicate pushdown into regex-format or fixed-format DataSource
                if let Node::DataSource(ds, bindings) = &**source {
                    if bindings.is_empty() {
                        if let DataSource::File(path, file_format, _) = ds {
                            if crate::execution::datasource::is_regex_format(file_format) {
                                if let Some(scan_res) = crate::execution::regex_batch_scan::RegexScan::for_source(
                                    file_format,
                                    false,
                                    json_fields,
                                ) {
                                    let scan = match scan_res {
                                        Ok(scan) => scan,
                                        Err(error) => return Some(Err(error)),
                                    };
                                    let (scan, covers_all) = scan.with_pushed_filter(formula, variables, None);
                                    return Some(
                                        crate::execution::datasource::open_path(path)
                                            .map(|file| {
                                                let reader: Box<dyn std::io::BufRead> =
                                                    Box::new(std::io::BufReader::with_capacity(64 * 1024, file));
                                                let stream: Box<dyn BatchStream> = Box::new(scan.open(reader));
                                                if covers_all {
                                                    stream
                                                } else {
                                                    Box::new(BatchFilterOperator::new(
                                                        stream,
                                                        *formula.clone(),
                                                        variables.clone(),
                                                        registry.clone(),
                                                    ))
                                                }
                                            })
                                            .map_err(|_| CreateStreamError::Io),
                                    );
                                }
                            } else if !crate::execution::datasource::is_dynamic_format(file_format) {
                                let schema = LogSchema::from_format(file_format);
                                let filter_fields =
                                    crate::execution::field_analysis::extract_fields_from_formula(formula, &schema);
                                // Union filter fields with required_fields from parent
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

                                match crate::execution::datasource::open_path(path) {
                                    Ok(file) => {
                                        let reader: Box<dyn std::io::BufRead> = Box::new(std::io::BufReader::new(file));
                                        let scan = BatchScanOperator::new(
                                            reader,
                                            schema,
                                            all_fields,
                                            filter_fields,
                                            Some((*formula.clone(), variables.clone(), registry.clone())),
                                        )
                                        .with_mode(fixed_scan);
                                        return Some(Ok(Box::new(scan) as Box<dyn BatchStream>));
                                    }
                                    Err(_) => return Some(Err(CreateStreamError::Io)),
                                }
                            }
                        }
                    }
                }
                // Fallback: wrap with BatchFilterOperator for non-DataSource children
                match source.try_get_batch_limited(variables, registry, required_fields, None, options) {
                    Some(Ok(batch_stream)) => {
                        let filter = BatchFilterOperator::new(
                            batch_stream,
                            *formula.clone(),
                            variables.clone(),
                            registry.clone(),
                        );
                        Some(Ok(Box::new(filter) as Box<dyn BatchStream>))
                    }
                    Some(Err(e)) => Some(Err(e)),
                    None => None,
                }
            }
            Node::Limit(count, source) => {
                if *count == 0 {
                    // LIMIT 0 yields no rows and must not eagerly build blocking children
                    // (joins, set operations, sorts) (`Logq.runQuery_limit_zero`).
                    let empty = crate::execution::batch::PrecomputedBatchStream::new(
                        vec![],
                        BatchSchema {
                            names: vec![],
                            types: vec![],
                        },
                    );
                    return Some(Ok(Box::new(empty) as Box<dyn BatchStream>));
                }
                let child_limit = Some(*count as usize);
                // Merge: use the tighter of the two limits
                let effective_limit = match (row_limit, child_limit) {
                    (Some(a), Some(b)) => Some(a.min(b)),
                    (a, b) => a.or(b),
                };
                match source.try_get_batch_limited(variables, registry, required_fields, effective_limit, options) {
                    Some(Ok(batch_stream)) => {
                        let limit = BatchLimitOperator::new(batch_stream, *count as usize);
                        Some(Ok(Box::new(limit) as Box<dyn BatchStream>))
                    }
                    Some(Err(e)) => Some(Err(e)),
                    None => None,
                }
            }
            Node::Offset(offset, source) => {
                // Propagate `offset + limit` down so `ORDER BY ... LIMIT k OFFSET m` can
                // run bounded top-N of size `m + k` and drop the first `m` (`Sort.topN_offset_eq`).
                let child_limit = row_limit.map(|k| k.saturating_add(*offset as usize));
                match source.try_get_batch_limited(variables, registry, required_fields, child_limit, options) {
                    Some(Ok(batch_stream)) => {
                        if *offset == 0 {
                            Some(Ok(batch_stream))
                        } else {
                            let op = BatchOffsetOperator::new(batch_stream, *offset);
                            Some(Ok(Box::new(op) as Box<dyn BatchStream>))
                        }
                    }
                    Some(Err(e)) => Some(Err(e)),
                    None => None,
                }
            }
            Node::Map(named_list, source) => {
                let is_simple =
                    crate::execution::pipeline::planner::is_simple_projection(named_list, scoped_projections);
                if !is_simple && !BatchExpressionOperator::supports(named_list) {
                    return None;
                }

                // SELECT * over a bare DataSource gains nothing from batch —
                // columnar parse + BatchToRowAdapter is pure overhead.
                if named_list.iter().any(|n| matches!(n, Named::Star)) && matches!(**source, Node::DataSource(..)) {
                    return None;
                }
                if let Some(stream) = crate::execution::pipeline::planner::try_build_parallel_streaming(
                    self,
                    variables,
                    registry,
                    required_fields,
                    row_limit,
                    parent_options,
                ) {
                    return Some(stream);
                }
                match source.try_get_batch_limited(variables, registry, required_fields, row_limit, options) {
                    Some(Ok(batch_stream)) => {
                        let is_simple_for_stream = is_simple
                            || crate::execution::pipeline::planner::is_simple_projection_for_schema(
                                named_list,
                                batch_stream.schema(),
                                batch_stream.scopes(),
                            );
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
                                    variables.clone(),
                                    registry.clone(),
                                )
                                .with_memory_tracker(memory.clone()),
                            )));
                        }
                        let mut projection = Vec::new();
                        for (position, named) in named_list.iter().enumerate() {
                            match named {
                                Named::Star => {
                                    projection.extend(
                                        batch_stream.schema().names.iter().map(|n| {
                                            (PathExpr::new(vec![PathSegment::AttrName(n.clone())]), n.clone())
                                        }),
                                    )
                                }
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
                            .with_scope(variables.clone());
                        Some(Ok(Box::new(project) as Box<dyn BatchStream>))
                    }
                    Some(Err(e)) => Some(Err(e)),
                    None => None,
                }
            }
            Node::GroupBy(keys, aggregates, source) => {
                let materialized = Self::materialized_aggregate_inputs(aggregates, source, variables);
                let aggregates = &materialized;
                // Scan-time aggregation pushdown: for ungrouped single-aggregate
                // queries (e.g. SELECT COUNT(*) FROM t WHERE ...), push the
                // aggregation into the scan operator to avoid constructing columns.
                // The counting scan evaluates no projection and checks no field: it stays with
                // plans whose projection is a plain column list, the ones it had.
                let computed = matches!(&**source, Node::Map(named_list, _)
                    if !crate::execution::pipeline::planner::is_simple_projection(named_list, scoped_projections));
                if keys.is_empty() && aggregates.len() == 1 && !computed {
                    if let Some(scan_agg) = Self::detect_scan_aggregation(&aggregates[0]) {
                        if let Some(scan_result) = Self::try_build_scan_with_aggregation(
                            source,
                            &scan_agg,
                            aggregates[0].name_opt.as_deref().unwrap_or("_1"),
                            variables,
                            registry,
                            threads,
                            memory,
                        ) {
                            return Some(scan_result);
                        }
                    }
                }

                if let Some(result) = Self::try_build_parallel_distinct_counts(
                    keys,
                    aggregates,
                    source,
                    variables,
                    registry,
                    required_fields,
                    options,
                ) {
                    return Some(result);
                }
                if let Some(result) = Self::try_build_parallel_aggregation(
                    keys,
                    aggregates,
                    source,
                    variables,
                    registry,
                    required_fields,
                    options,
                ) {
                    return Some(result);
                }

                // Compute constant time buckets in batches, then aggregate without assuming input order.
                if let Some(params) = Self::detect_time_bucket_groupby(keys, source, variables) {
                    // Bypass the Map node: get batch stream from the Map's child
                    let required = self.compute_required_fields_for_batch();
                    match params
                        .map_source
                        .try_get_batch_limited(variables, registry, &required, None, options)
                    {
                        Some(Ok(batch_stream)) => {
                            let op = crate::execution::batch_streaming_groupby::BatchStreamingGroupByOperator::new(
                                batch_stream,
                                params.timestamp_column,
                                params.bucket_interval,
                                params.bucket_alias,
                                aggregates.clone(),
                                variables.clone(),
                                registry.clone(),
                            )
                            .with_memory_tracker(memory.clone());
                            return Some(Ok(Box::new(op) as Box<dyn BatchStream>));
                        }
                        Some(Err(e)) => return Some(Err(e)),
                        None => {} // Fall through to hash-based path
                    }
                }
                // Hash-based fallback
                match source.try_get_batch_limited(variables, registry, required_fields, None, options) {
                    Some(Ok(batch_stream)) => {
                        let groupby = crate::execution::batch_groupby::BatchGroupByOperator::new(
                            batch_stream,
                            keys.clone(),
                            aggregates.clone(),
                            variables.clone(),
                            registry.clone(),
                        )
                        .with_memory_tracker(memory.clone());
                        Some(Ok(Box::new(groupby) as Box<dyn BatchStream>))
                    }
                    Some(Err(e)) => Some(Err(e)),
                    None => None,
                }
            }
            Node::OrderBy(sort_columns, orderings, source) => {
                if let Some(result) = Self::try_build_parallel_top_n(
                    sort_columns,
                    orderings,
                    row_limit,
                    source,
                    variables,
                    registry,
                    required_fields,
                    options,
                ) {
                    return Some(result);
                }
                match source.try_get_batch_limited(variables, registry, required_fields, None, options) {
                    Some(Ok(batch_stream)) => {
                        let op = if let Some(limit) = row_limit {
                            crate::execution::batch_orderby::BatchOrderByOperator::new_top_n(
                                batch_stream,
                                sort_columns.clone(),
                                orderings.clone(),
                                limit,
                            )
                        } else {
                            crate::execution::batch_orderby::BatchOrderByOperator::new(
                                batch_stream,
                                sort_columns.clone(),
                                orderings.clone(),
                            )
                        }
                        .with_memory_tracker(memory.clone())
                        .with_threads(options.threads);
                        Some(Ok(Box::new(op) as Box<dyn BatchStream>))
                    }
                    Some(Err(e)) => Some(Err(e)),
                    None => None,
                }
            }
            Node::Distinct(source) => {
                // DISTINCT reads its whole input unless a LIMIT above it stops early, so the
                // scan workers can group the rows and the consumer merges their states. Under a
                // LIMIT the streaming operator stays, so later input and its errors stay unread.
                // A budgeted query keeps it too: each worker would retain its own copy of a key
                // that occurs in several chunks, so acceptance would depend on the thread count.
                if row_limit.is_none() && memory.limit().is_none() {
                    if let Some(result) =
                        Self::try_build_parallel_distinct(source, variables, registry, required_fields, options)
                    {
                        return Some(result);
                    }
                }
                match source.try_get_batch_limited(variables, registry, required_fields, None, options) {
                    Some(Ok(batch_stream)) => {
                        let op = crate::execution::batch_distinct::BatchDistinctOperator::new(batch_stream)
                            .with_memory_tracker(memory.clone());
                        Some(Ok(Box::new(op) as Box<dyn BatchStream>))
                    }
                    Some(Err(e)) => Some(Err(e)),
                    None => None,
                }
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
                if residual
                    .as_ref()
                    .is_some_and(|r| !crate::execution::batch_expression::BoundFormula::supports(r))
                {
                    return None;
                }
                // The smaller input is built on (`join_build.rs`). With several threads the join
                // is then the source of a morsel pipeline (`extract_pipeline`, reached through
                // the builder below); on one thread it is emitted here. A left-side build that
                // does not complete, because an input fails or the tables do not fit, is
                // discarded, and this join and those below it run as they are written, which
                // reads the inputs again and reproduces the rows and the error of the
                // right-side build.
                if threads <= 1
                    && join_build == crate::execution::join_build::JoinBuild::Choose
                    && crate::execution::spill::spill_row_threshold("LOGQ_SPILL_JOIN_ROWS").is_none()
                    && crate::execution::join_build::planned_build_side(left, right, *join_type)
                        == crate::execution::join_build::BuildSide::Left
                {
                    return match crate::execution::join_build::bucket_join_source(
                        left,
                        right,
                        equi_keys,
                        residual.as_deref(),
                        *join_type,
                        variables,
                        registry,
                        options,
                    ) {
                        Ok(join) => Some(Ok(join.open())),
                        Err(Some(error)) => Some(Err(error)),
                        Err(None) => self.try_get_batch_limited(
                            variables,
                            registry,
                            required_fields,
                            row_limit,
                            BatchOptions {
                                join_build: crate::execution::join_build::JoinBuild::RightOnly,
                                ..parent_options
                            },
                        ),
                    };
                }
                if let Some(stream) = crate::execution::pipeline::planner::try_build_parallel_streaming(
                    self,
                    variables,
                    registry,
                    required_fields,
                    row_limit,
                    parent_options,
                ) {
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
                    BatchOptions { threads: 1, ..options }
                } else {
                    options
                };
                let right_fields = right.compute_required_fields_for_batch();
                let right_stream =
                    match right.try_get_batch_limited(variables, registry, &right_fields, None, join_side_options) {
                        Some(Ok(stream)) => stream,
                        Some(Err(e)) => return Some(Err(e)),
                        None => return None,
                    };
                let left_keys: Vec<PathExpr> = equi_keys.iter().map(|(l, _)| l.clone()).collect();
                let right_keys: Vec<PathExpr> = equi_keys.iter().map(|(_, r)| r.clone()).collect();
                let built = match crate::execution::batch_hash_join::HashJoinTable::build_or_spill_with_threads(
                    right_stream,
                    &right_keys,
                    memory.clone(),
                    join_side_options.threads,
                ) {
                    Ok(t) => t,
                    Err(e) => return Some(Err(CreateStreamError::Stream(Box::new(e)))),
                };
                let left_fields = left.compute_required_fields_for_batch();
                let left_stream =
                    match left.try_get_batch_limited(variables, registry, &left_fields, None, join_side_options) {
                        Some(Ok(stream)) => stream,
                        Some(Err(e)) => return Some(Err(e)),
                        None => return None,
                    };
                match built {
                    crate::execution::batch_hash_join::JoinBuildResult::InMemory(table) => {
                        let op = crate::execution::batch_hash_join::BatchHashJoinOperator::new(
                            left_stream,
                            table,
                            left_keys,
                            residual.as_deref().cloned(),
                            *join_type,
                            scoped_projections,
                            variables.clone(),
                            registry.clone(),
                        );
                        Some(Ok(Box::new(op) as Box<dyn BatchStream>))
                    }
                    crate::execution::batch_hash_join::JoinBuildResult::Spilled(spilled_right) => {
                        let op = crate::execution::batch_hash_join::GraceHashJoinOperator::new(
                            left_stream,
                            spilled_right,
                            left_keys,
                            residual.as_deref().cloned(),
                            *join_type,
                            scoped_projections,
                            variables.clone(),
                            registry.clone(),
                        );
                        Some(Ok(Box::new(op) as Box<dyn BatchStream>))
                    }
                }
            }
            Node::Union(left, right) => {
                let left_json = left.required_json_projection(variables);
                let left_scoped = crate::execution::field_analysis::extract_scoped_projections(left);
                let right_json = right.required_json_projection(variables);
                let right_scoped = crate::execution::field_analysis::extract_scoped_projections(right);
                if left
                    .batch_support(left_json.is_some(), left_scoped.as_ref(), variables)
                    .is_err()
                    || right
                        .batch_support(right_json.is_some(), right_scoped.as_ref(), variables)
                        .is_err()
                {
                    return None;
                }
                let left_fields = left.compute_required_fields_for_batch();
                let left_stream = match left.try_get_batch_limited(
                    variables,
                    registry,
                    &left_fields,
                    row_limit,
                    BatchOptions {
                        threads,
                        json_fields: left_json.as_ref(),
                        scoped_projections: left_scoped.as_ref(),
                        memory,
                        fixed_scan,
                        join_build,
                    },
                ) {
                    Some(Ok(stream)) => stream,
                    Some(Err(e)) => return Some(Err(e)),
                    None => return None,
                };
                let right_node = (**right).clone();
                let right_vars = variables.clone();
                let right_registry = registry.clone();
                let right_memory = memory.clone();
                let right_fields = right.compute_required_fields_for_batch();
                let make_right = Box::new(move || -> StreamResult<Box<dyn BatchStream>> {
                    right_node
                        .try_get_batch_limited(
                            &right_vars,
                            &right_registry,
                            &right_fields,
                            row_limit,
                            BatchOptions {
                                threads,
                                json_fields: right_json.as_ref(),
                                scoped_projections: right_scoped.as_ref(),
                                memory: &right_memory,
                                fixed_scan,
                                join_build,
                            },
                        )
                        .unwrap_or_else(|| {
                            Err(CreateStreamError::Stream(Box::new(StreamError::General(
                                "right branch of UNION cannot be executed in batch mode".into(),
                            ))))
                        })
                        .map_err(StreamError::from)
                });
                let op = crate::execution::batch_setop::BatchUnionOperator::new_lazy(left_stream, make_right);
                Some(Ok(Box::new(op) as Box<dyn BatchStream>))
            }
            Node::Intersect(left, right, all) => {
                let left_json = left.required_json_projection(variables);
                let left_scoped = crate::execution::field_analysis::extract_scoped_projections(left);
                let right_json = right.required_json_projection(variables);
                let right_scoped = crate::execution::field_analysis::extract_scoped_projections(right);
                if left
                    .batch_support(left_json.is_some(), left_scoped.as_ref(), variables)
                    .is_err()
                    || right
                        .batch_support(right_json.is_some(), right_scoped.as_ref(), variables)
                        .is_err()
                {
                    return None;
                }
                let right_fields = right.compute_required_fields_for_batch();
                let right_stream = match right.try_get_batch_limited(
                    variables,
                    registry,
                    &right_fields,
                    None,
                    BatchOptions {
                        threads,
                        json_fields: right_json.as_ref(),
                        scoped_projections: right_scoped.as_ref(),
                        memory,
                        fixed_scan,
                        join_build,
                    },
                ) {
                    Some(Ok(stream)) => stream,
                    Some(Err(e)) => return Some(Err(e)),
                    None => return None,
                };
                let bag = match crate::execution::batch_setop::RightRowBag::build_or_spill(right_stream, memory.clone())
                {
                    Ok(bag) => bag,
                    Err(e) => return Some(Err(CreateStreamError::Stream(Box::new(e)))),
                };
                let left_fields = left.compute_required_fields_for_batch();
                let left_stream = match left.try_get_batch_limited(
                    variables,
                    registry,
                    &left_fields,
                    None,
                    BatchOptions {
                        threads,
                        json_fields: left_json.as_ref(),
                        scoped_projections: left_scoped.as_ref(),
                        memory,
                        fixed_scan,
                        join_build,
                    },
                ) {
                    Some(Ok(stream)) => stream,
                    Some(Err(e)) => return Some(Err(e)),
                    None => return None,
                };
                let op = crate::execution::batch_setop::BatchSetFilterOperator::new_intersect(left_stream, bag, *all);
                Some(Ok(Box::new(op) as Box<dyn BatchStream>))
            }
            Node::Except(left, right, all) => {
                let left_json = left.required_json_projection(variables);
                let left_scoped = crate::execution::field_analysis::extract_scoped_projections(left);
                let right_json = right.required_json_projection(variables);
                let right_scoped = crate::execution::field_analysis::extract_scoped_projections(right);
                if left
                    .batch_support(left_json.is_some(), left_scoped.as_ref(), variables)
                    .is_err()
                    || right
                        .batch_support(right_json.is_some(), right_scoped.as_ref(), variables)
                        .is_err()
                {
                    return None;
                }
                let right_fields = right.compute_required_fields_for_batch();
                let right_stream = match right.try_get_batch_limited(
                    variables,
                    registry,
                    &right_fields,
                    None,
                    BatchOptions {
                        threads,
                        json_fields: right_json.as_ref(),
                        scoped_projections: right_scoped.as_ref(),
                        memory,
                        fixed_scan,
                        join_build,
                    },
                ) {
                    Some(Ok(stream)) => stream,
                    Some(Err(e)) => return Some(Err(e)),
                    None => return None,
                };
                let bag = match crate::execution::batch_setop::RightRowBag::build_or_spill(right_stream, memory.clone())
                {
                    Ok(bag) => bag,
                    Err(e) => return Some(Err(CreateStreamError::Stream(Box::new(e)))),
                };
                let left_fields = left.compute_required_fields_for_batch();
                let left_stream = match left.try_get_batch_limited(
                    variables,
                    registry,
                    &left_fields,
                    None,
                    BatchOptions {
                        threads,
                        json_fields: left_json.as_ref(),
                        scoped_projections: left_scoped.as_ref(),
                        memory,
                        fixed_scan,
                        join_build,
                    },
                ) {
                    Some(Ok(stream)) => stream,
                    Some(Err(e)) => return Some(Err(e)),
                    None => return None,
                };
                let op = crate::execution::batch_setop::BatchSetFilterOperator::new_except(left_stream, bag, *all);
                Some(Ok(Box::new(op) as Box<dyn BatchStream>))
            }
            Node::Alias(alias, preserve_bare, child) => {
                let child_json = child.required_json_projection(variables);
                let child_scoped = crate::execution::field_analysis::extract_scoped_projections(child);
                if child
                    .batch_support(child_json.is_some(), child_scoped.as_ref(), variables)
                    .is_err()
                {
                    return None;
                }
                let child_fields = child.compute_required_fields_for_batch();
                let child_stream = match child.try_get_batch_limited(
                    variables,
                    registry,
                    &child_fields,
                    row_limit,
                    BatchOptions {
                        threads,
                        json_fields: child_json.as_ref(),
                        scoped_projections: child_scoped.as_ref(),
                        memory,
                        fixed_scan,
                        join_build,
                    },
                ) {
                    Some(Ok(stream)) => stream,
                    Some(Err(e)) => return Some(Err(e)),
                    None => return None,
                };
                Some(Ok(Box::new(crate::execution::batch::ScopedBatchStream::new(
                    child_stream,
                    alias.clone(),
                    *preserve_bare,
                )) as Box<dyn BatchStream>))
            }
            _ => None,
        }
    }
}
