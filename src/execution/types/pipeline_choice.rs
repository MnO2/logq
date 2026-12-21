//! Which pipeline runs a plan: batch support and its fallback reasons, and the `SELECT *`
//! late-materialization plan.

use super::*;
use crate::common::types::{DataSource, Variables};
use crate::common::{dedup_last_occurrence, row_count, unnamed_column};
use crate::execution::batch::BatchStream;
use crate::execution::batch_project::BatchExpressionOperator;
use crate::execution::field_analysis::JsonProjection;
use crate::functions::FunctionRegistry;
use crate::syntax::ast::{PathExpr, PathSegment};
use std::sync::Arc;

/// A `SELECT *` the batch pipeline can run with late materialization (`star_scan`).
struct StarPlan<'a> {
    /// The scan below the projection: the data source, or a filter over it.
    source: &'a Node,
    filter: Option<&'a Formula>,
    order: Option<(&'a [PathExpr], &'a [Ordering])>,
    limit: Option<usize>,
    offset: Option<usize>,
}

/// Static uniformity of the column-name sequence emitted by a batch-executed [`Node`] across
/// successive [`ColumnBatch`]es.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum BatchSchemaShape {
    /// Every emitted batch carries these exact column names in this exact order.
    Fixed(Vec<String>),
    /// Every emitted batch from one execution carries the same column names (e.g. a single scan
    /// or a join over uniform inputs), though the exact projected list is not tracked here.
    UniformOpaque,
    /// Successive batches may carry differing column names or widths (e.g. a heterogeneous
    /// `UNION ALL` or runtime `DynamicPositional` union). Operators that freeze `schema()` or
    /// `scopes()` at construction (`ScopedBatchStream`, `BatchHashJoinOperator`,
    /// `BatchOrderByOperator`, wildcard `Map`, and streaming CSV) must fall back to row execution.
    Varying,
}

impl Node {
    /// `SELECT * FROM <JSONL files> [WHERE p] [ORDER BY k, …] [LIMIT n] [OFFSET m]`, where the
    /// sort keys are fields of the records. A LIMIT without ORDER BY is excluded (it must stay
    /// demand-driven on the row reader), and so is LIMIT 0, which reads nothing.
    fn star_plan(&self) -> Option<StarPlan<'_>> {
        let (order, limit, offset, map) = match self {
            Node::Limit(count, inner) => match inner.as_ref() {
                Node::OrderBy(keys, orderings, map) if *count > 0 => (
                    Some((keys.as_slice(), orderings.as_slice())),
                    Some(row_count(*count)),
                    None,
                    map.as_ref(),
                ),
                Node::Offset(off, inner2) if *count > 0 => match inner2.as_ref() {
                    Node::OrderBy(keys, orderings, map) => (
                        Some((keys.as_slice(), orderings.as_slice())),
                        Some(row_count(*count)),
                        Some(row_count(*off)),
                        map.as_ref(),
                    ),
                    _ => return None,
                },
                _ => return None,
            },
            Node::Offset(off, inner) => match inner.as_ref() {
                Node::OrderBy(keys, orderings, map) => (
                    Some((keys.as_slice(), orderings.as_slice())),
                    None,
                    Some(row_count(*off)),
                    map.as_ref(),
                ),
                map @ Node::Map(..) => (None, None, Some(row_count(*off)), map),
                _ => return None,
            },
            Node::OrderBy(keys, orderings, map) => {
                (Some((keys.as_slice(), orderings.as_slice())), None, None, map.as_ref())
            }
            map @ Node::Map(..) => (None, None, None, map),
            _ => return None,
        };
        let Node::Map(named, source) = map else {
            return None;
        };
        if !matches!(named.as_slice(), [Named::Star]) {
            return None;
        }
        let (filter, scan) = match source.as_ref() {
            Node::Filter(scan, formula) => (Some(formula.as_ref()), scan.as_ref()),
            scan => (None, scan),
        };
        let Node::DataSource(
            DataSource::File(_, format, _) | DataSource::Files(_, format, _) | DataSource::SpooledStdin(_, format, _),
            bindings,
        ) = scan
        else {
            return None;
        };
        if format != "jsonl" || !bindings.is_empty() {
            return None;
        }
        if let Some((keys, _)) = order {
            let single_name = |path: &PathExpr| matches!(path.path_segments.as_slice(), [PathSegment::AttrName(_)]);
            if !keys.iter().all(single_name) {
                return None;
            }
        }
        Some(StarPlan {
            source: source.as_ref(),
            filter,
            order,
            limit,
            offset,
        })
    }

    /// The scan of a star plan as an ordinary batch plan — the sort keys and the line column
    /// projected from the filtered source — with the JSON projection it reads. `None` when the
    /// batch pipeline does not support the filter.
    fn star_scan(plan: &StarPlan<'_>, variables: &Variables) -> Option<(Node, JsonProjection)> {
        use crate::execution::field_analysis::{LINE_COLUMN, star_scan_projection};
        // Dynamic JSON rows can have a field present on some rows (shadowing outer `variables`)
        // and absent on others (falling back to outer `variables`), so stay on the row reader
        // when outer variables are supplied.
        if !variables.is_empty() {
            return None;
        }
        let keys = plan.order.map_or(&[][..], |(keys, _)| keys);
        let projection = star_scan_projection(plan.filter, keys, variables)?;
        let mut columns: Vec<&PathExpr> = Vec::new();
        for key in keys {
            let is_field = matches!(key.path_segments.as_slice(), [PathSegment::AttrName(_)]);
            if is_field && !columns.contains(&key) {
                columns.push(key);
            }
        }
        let line = PathExpr::new(vec![PathSegment::AttrName(LINE_COLUMN.to_string())]);
        columns.push(&line);
        let named = columns
            .into_iter()
            .map(|path| Named::Expression(Expression::Variable(path.clone()), None))
            .collect();
        let scan = Node::Map(named, Box::new(plan.source.clone()));
        scan.batch_support(true, None, variables).ok()?;
        Some((scan, projection))
    }

    /// Runs a star plan: scan, filter and sort in batches, records decoded at the output.
    pub(super) fn try_star_stream(
        &self,
        variables: &Variables,
        registry: &Arc<FunctionRegistry>,
        threads: usize,
        memory: &crate::execution::memory::MemoryTracker,
        error_tracker: &crate::execution::datasource::ErrorTracker,
    ) -> Option<CreateStreamResult<ExecutionStream>> {
        let plan = self.star_plan()?;
        let (scan, projection) = Self::star_scan(&plan, variables)?;
        let stream = match scan.try_get_batch(BatchPlanCtx {
            variables,
            registry,
            required_fields: None,
            options: BatchOptions {
                threads,
                json_fields: Some(&projection),
                scoped_projections: None,
                memory,
                join_build: crate::execution::join_build::JoinBuild::Choose,
                error_tracker,
            },
        })? {
            Ok(stream) => stream,
            Err(error) => return Some(Err(error)),
        };
        let top_n = plan.limit.map(|k| k.saturating_add(plan.offset.unwrap_or(0)));
        let stream: Box<dyn BatchStream> = match (plan.order, top_n) {
            (Some((keys, orderings)), Some(limit)) => Box::new(
                crate::execution::batch_orderby::BatchOrderByOperator::new_top_n(
                    stream,
                    keys.to_vec(),
                    orderings.to_vec(),
                    limit,
                )
                .with_memory_tracker(memory.clone())
                .with_threads(threads),
            ),
            (Some((keys, orderings)), None) => Box::new(
                crate::execution::batch_orderby::BatchOrderByOperator::new(stream, keys.to_vec(), orderings.to_vec())
                    .with_memory_tracker(memory.clone())
                    .with_threads(threads),
            ),
            (None, _) => stream,
        };
        let stream: Box<dyn BatchStream> = match plan.offset {
            Some(off) if off > 0 => Box::new(crate::execution::batch_limit::BatchOffsetOperator::new(stream, off)),
            _ => stream,
        };
        let stream: Box<dyn BatchStream> = match plan.limit {
            Some(limit) => Box::new(crate::execution::batch_limit::BatchLimitOperator::new(stream, limit)),
            None => stream,
        };
        Some(Ok(ExecutionStream::StarLines(stream)))
    }

    pub fn execution_pipeline_with_variables_and_memory(
        &self,
        variables: &Variables,
        max_memory: Option<usize>,
    ) -> ExecutionPipeline {
        if self
            .star_plan()
            .is_some_and(|plan| Self::star_scan(&plan, variables).is_some())
        {
            return ExecutionPipeline::Batch;
        }
        if matches!(self, Node::DataSource(..)) {
            return ExecutionPipeline::Row(BatchFallback {
                node: "DataSource",
                reason: "bare scans use the row reader".to_string(),
            });
        }

        let scoped = crate::execution::field_analysis::extract_scoped_projections(self);
        match self.batch_support_with_memory(
            crate::execution::field_analysis::extract_required_root_names(self).is_some(),
            scoped.as_ref(),
            variables,
            max_memory,
        ) {
            Ok(()) => ExecutionPipeline::Batch,
            Err(fallback) => ExecutionPipeline::Row(fallback),
        }
    }

    pub(super) fn batch_support(
        &self,
        projected_json: bool,
        scoped: Option<&crate::execution::field_analysis::ScopedProjections>,
        variables: &Variables,
    ) -> Result<(), BatchFallback> {
        self.batch_support_with_memory(projected_json, scoped, variables, None)
    }

    pub(super) fn batch_support_with_memory(
        &self,
        projected_json: bool,
        scoped: Option<&crate::execution::field_analysis::ScopedProjections>,
        variables: &Variables,
        max_memory: Option<usize>,
    ) -> Result<(), BatchFallback> {
        match self {
            Node::DataSource(data_source, bindings) => {
                let has_json_proj = match bindings.as_slice() {
                    [] => projected_json,
                    [b] if b.path_expr.path_segments.is_empty() && b.idx_name.is_none() => {
                        let Some(sp) = scoped else {
                            return Err(BatchFallback {
                                node: "DataSource",
                                reason: "table bindings require row projection".to_string(),
                            });
                        };
                        sp.by_alias.contains_key(&b.name)
                    }
                    _ => {
                        return Err(BatchFallback {
                            node: "DataSource",
                            reason: "table bindings require row projection".to_string(),
                        });
                    }
                };
                let format = match data_source {
                    DataSource::File(_, format, _)
                    | DataSource::Files(_, format, _)
                    | DataSource::SpooledStdin(_, format, _) => format,
                    DataSource::Stdin(format, _) if crate::execution::datasource::stdin_reads_in_batches(format) => {
                        format
                    }
                    DataSource::Stdin(_, _) => {
                        return Err(BatchFallback {
                            node: "DataSource",
                            reason: "stdin uses the row reader".to_string(),
                        });
                    }
                };
                if crate::execution::datasource::is_regex_format(format) {
                    // A regex format's scan reads the captures the query names, or all of them
                    // when it reads whole records; an aliased table needs its own projection.
                    if !bindings.is_empty() && !has_json_proj {
                        return Err(BatchFallback {
                            node: "DataSource",
                            reason: "table bindings require row projection".to_string(),
                        });
                    }
                } else if crate::execution::datasource::is_dynamic_format(format) {
                    if !variables.is_empty() {
                        return Err(BatchFallback {
                            node: "DataSource",
                            reason: "dynamic format with outer variables uses the row reader".to_string(),
                        });
                    }
                    if !has_json_proj {
                        return Err(BatchFallback {
                            node: "DataSource",
                            reason: format!("dynamic format `{format}`"),
                        });
                    }
                }
                if matches!(data_source, DataSource::Files(paths, _, _) if paths.is_empty()) {
                    return Err(BatchFallback {
                        node: "DataSource",
                        reason: "empty file list".to_string(),
                    });
                }
                Ok(())
            }
            Node::Filter(source, _) | Node::Distinct(source) | Node::Offset(_, source) => {
                source.batch_support_with_memory(projected_json, scoped, variables, max_memory)
            }
            Node::Limit(_, source) => {
                if source.limit_requires_row_prefix(max_memory) {
                    return Err(BatchFallback {
                        node: "Limit",
                        reason: "prefix LIMIT keeps expression evaluation and JSON parsing demand-driven".into(),
                    });
                }
                source.batch_support_with_memory(projected_json, scoped, variables, max_memory)
            }
            Node::OrderBy(keys, _, source) => {
                if keys.iter().any(|path| {
                    path.path_segments.len() != 1 || !matches!(path.path_segments[0], PathSegment::AttrName(_))
                }) {
                    return Err(BatchFallback {
                        node: "OrderBy",
                        reason: "nested sort keys require row path evaluation".into(),
                    });
                }
                if source.has_varying_batch_schema() {
                    return Err(BatchFallback {
                        node: "OrderBy",
                        reason: "UNION with dynamic or differing branch schemas requires row sort".into(),
                    });
                }
                source.batch_support_with_memory(projected_json, scoped, variables, max_memory)
            }
            Node::Map(named_list, source) => {
                let is_simple = crate::execution::pipeline::planner::is_simple_projection(named_list, scoped);
                if !is_simple && !BatchExpressionOperator::supports(named_list) {
                    return Err(BatchFallback {
                        node: "Map",
                        reason: "unsupported projection expression (subquery or wildcard scope)".to_string(),
                    });
                }
                if named_list.iter().any(Named::is_non_expression) && matches!(source.as_ref(), Node::DataSource(..)) {
                    return Err(BatchFallback {
                        node: "Map",
                        reason: "bare SELECT * avoids a column-to-row round trip".to_string(),
                    });
                }
                if named_list.iter().any(Named::is_non_expression) && source.has_varying_batch_schema() {
                    return Err(BatchFallback {
                        node: "Map",
                        reason: "wildcard projection over dynamic or differing UNION schemas requires row execution"
                            .to_string(),
                    });
                }
                source.batch_support_with_memory(projected_json, scoped, variables, max_memory)
            }
            Node::GroupBy(keys, _, source) => {
                if let Some(params) = Self::detect_time_bucket_groupby(keys, source, variables) {
                    params
                        .map_source
                        .batch_support_with_memory(projected_json, scoped, variables, max_memory)
                } else {
                    source.batch_support_with_memory(projected_json, scoped, variables, max_memory)
                }
            }
            Node::CrossJoin(..) => Err(BatchFallback {
                node: "CrossJoin",
                reason: "join execution is row-based".to_string(),
            }),
            Node::LeftJoin(..) => Err(BatchFallback {
                node: "LeftJoin",
                reason: "join execution is row-based".to_string(),
            }),
            Node::RightJoin(..) => Err(BatchFallback {
                node: "RightJoin",
                reason: "non-equi RIGHT JOIN execution is row-based".to_string(),
            }),
            Node::FullJoin(..) => Err(BatchFallback {
                node: "FullJoin",
                reason: "non-equi FULL OUTER JOIN execution is row-based".to_string(),
            }),
            Node::HashJoin {
                left,
                right,
                equi_keys,
                residual,
                ..
            } => {
                if equi_keys.is_empty() || scoped.is_none() {
                    return Err(BatchFallback {
                        node: "HashJoin",
                        reason: "join requires explicit per-table projections".to_string(),
                    });
                }
                if residual
                    .as_ref()
                    .is_some_and(|r| !crate::execution::batch_expression::BoundFormula::supports(r))
                {
                    return Err(BatchFallback {
                        node: "HashJoin",
                        reason: "unsupported join residual predicate".to_string(),
                    });
                }
                if left.has_varying_batch_schema() || right.has_varying_batch_schema() {
                    return Err(BatchFallback {
                        node: "HashJoin",
                        reason: "join input with varying batch schema requires row execution".to_string(),
                    });
                }
                left.batch_support_with_memory(projected_json, scoped, variables, max_memory)?;
                right.batch_support_with_memory(projected_json, scoped, variables, max_memory)
            }
            Node::Union(left, right, _) | Node::Intersect(left, right, _, _) | Node::Except(left, right, _, _) => {
                // Each branch of a set operation is an independent query with its own
                // required JSON / scoped projections.
                let left_proj = left.required_json_projection(variables);
                let left_scoped = crate::execution::field_analysis::extract_scoped_projections(left);
                left.batch_support_with_memory(left_proj.is_some(), left_scoped.as_ref(), variables, max_memory)?;
                let right_proj = right.required_json_projection(variables);
                let right_scoped = crate::execution::field_analysis::extract_scoped_projections(right);
                right.batch_support_with_memory(right_proj.is_some(), right_scoped.as_ref(), variables, max_memory)
            }
            Node::Alias(alias, _, _, child) => {
                if !scoped.is_some_and(|sp| sp.by_alias.contains_key(alias)) {
                    return Err(BatchFallback {
                        node: "Alias",
                        reason: "aliased CTE or subquery requires explicit column projection".to_string(),
                    });
                }
                if child.has_varying_batch_schema() {
                    return Err(BatchFallback {
                        node: "Alias",
                        reason: "aliased input with varying batch schema requires row execution".to_string(),
                    });
                }
                let child_proj = child.required_json_projection(variables);
                let child_scoped = crate::execution::field_analysis::extract_scoped_projections(child);
                child.batch_support_with_memory(child_proj.is_some(), child_scoped.as_ref(), variables, max_memory)
            }
            Node::Unnest { .. } => Err(BatchFallback {
                node: "Unnest",
                reason: "lateral unnest execution is row-based".to_string(),
            }),
        }
    }

    /// Walk down the plan tree to find the datasource format and path.
    pub(crate) fn find_datasource_format(&self) -> Option<String> {
        match self {
            Node::DataSource(DataSource::File(_, format, _), _)
            | Node::DataSource(DataSource::Stdin(format, _), _)
            | Node::DataSource(DataSource::SpooledStdin(_, format, _), _) => Some(format.clone()),
            Node::DataSource(DataSource::Files(paths, format, _), _) => (!paths.is_empty()).then(|| format.clone()),
            Node::Filter(source, _)
            | Node::Map(_, source)
            | Node::Limit(_, source)
            | Node::Offset(_, source)
            | Node::Distinct(source)
            | Node::OrderBy(_, _, source)
            | Node::Alias(_, _, _, source)
            | Node::Unnest { source, .. } => source.find_datasource_format(),
            Node::GroupBy(_, _, source) => source.find_datasource_format(),
            _ => None,
        }
    }

    pub(super) fn has_hash_join(&self) -> bool {
        match self {
            Node::HashJoin { .. } => true,
            Node::Map(_, source)
            | Node::Filter(source, _)
            | Node::Distinct(source)
            | Node::Limit(_, source)
            | Node::Offset(_, source)
            | Node::OrderBy(_, _, source)
            | Node::GroupBy(_, _, source)
            | Node::Alias(_, _, _, source)
            | Node::Unnest { source, .. } => source.has_hash_join(),
            _ => false,
        }
    }

    pub(super) fn prefix_requires_row_scan(&self) -> bool {
        match self {
            // Standard input under prefix LIMIT stays on the line-by-line row reader so
            // streaming pipes (e.g. `tail -f access.log | logq '... limit 10'`) exit as soon
            // as the requested rows arrive instead of blocking to fill a chunk/batch.
            Node::DataSource(DataSource::Stdin(..), _) => true,
            Node::DataSource(
                DataSource::File(_, format, _)
                | DataSource::Files(_, format, _)
                | DataSource::SpooledStdin(_, format, _),
                _,
            ) => format == "jsonl" || crate::execution::datasource::is_delimited_format(format),
            Node::Map(_, source)
            | Node::Filter(source, _)
            | Node::Distinct(source)
            | Node::Limit(_, source)
            | Node::Offset(_, source)
            | Node::Alias(_, _, _, source)
            | Node::Unnest { source, .. } => source.prefix_requires_row_scan(),
            Node::HashJoin { left, .. }
            | Node::CrossJoin(left, _)
            | Node::LeftJoin(left, _, _)
            | Node::FullJoin(left, _, _) => left.prefix_requires_row_scan(),
            Node::RightJoin(_, right, _) => right.prefix_requires_row_scan(),
            // These operators must consume all input before LIMIT can emit.
            Node::OrderBy(..) | Node::GroupBy(..) => false,
            // UNION ALL streams left then right lazily; preserve demand-driven prefix LIMIT.
            Node::Union(left, right, _) => left.prefix_requires_row_scan() || right.prefix_requires_row_scan(),
            // INTERSECT / EXCEPT materialize right first, then stream left on demand (matching HashJoin).
            Node::Intersect(left, _, _, _) | Node::Except(left, _, _, _) => left.prefix_requires_row_scan(),
        }
    }

    /// Whether `Node::Limit(_, self)` must run on the demand-driven row reader instead of entering
    /// the batch pipeline. Shared between `EXPLAIN` (`batch_support_with_memory`) and execution
    /// (`row_build`) so both make the exact same decision: file-backed `HashJoin`s under a
    /// spill-eligible budget stay on batch Grace Hash Join, while open-`stdin` joins stay on the
    /// row reader so prefix `LIMIT` exits as soon as satisfied without waiting for EOF.
    pub(super) fn limit_requires_row_prefix(&self, max_memory: Option<usize>) -> bool {
        let join_may_spill = self.has_hash_join()
            && self.stdin_reads() == 0
            && (max_memory.is_some_and(|b| b >= crate::execution::spill::MIN_HASH_SPILL_BUDGET)
                || crate::execution::spill::spill_row_threshold("LOGQ_SPILL_JOIN_ROWS").is_some());
        self.prefix_requires_row_scan() && !join_may_spill
    }

    pub(super) fn has_varying_batch_schema(&self) -> bool {
        matches!(self.batch_schema_shape(), BatchSchemaShape::Varying)
    }

    pub(crate) fn batch_schema_shape(&self) -> BatchSchemaShape {
        fn expr_col_name(item: &Named, idx: usize) -> String {
            match item {
                Named::Expression(_, Some(alias)) => alias.clone(),
                Named::Expression(Expression::Variable(path), None) => match path.path_segments.last() {
                    Some(PathSegment::AttrName(name)) => name.clone(),
                    _ => unnamed_column(idx),
                },
                Named::Expression(_, None) => unnamed_column(idx),
                _ => unreachable!("caller verified Named::Expression"),
            }
        }
        match self {
            Node::Map(named_list, source) => {
                if named_list.is_empty() {
                    return BatchSchemaShape::Varying;
                }
                if named_list.iter().all(|n| matches!(n, Named::Expression(..))) {
                    let names = named_list
                        .iter()
                        .enumerate()
                        .map(|(idx, item)| expr_col_name(item, idx))
                        .collect();
                    return BatchSchemaShape::Fixed(dedup_last_occurrence(names));
                }
                if named_list
                    .iter()
                    .all(|n| matches!(n, Named::Star | Named::Expression(..)))
                {
                    return match source.batch_schema_shape() {
                        BatchSchemaShape::Fixed(src_names) => {
                            let mut names = Vec::new();
                            for (idx, item) in named_list.iter().enumerate() {
                                match item {
                                    Named::Star => names.extend(src_names.iter().cloned()),
                                    Named::Expression(..) => names.push(expr_col_name(item, idx)),
                                    _ => unreachable!(),
                                }
                            }
                            BatchSchemaShape::Fixed(dedup_last_occurrence(names))
                        }
                        other => other,
                    };
                }
                BatchSchemaShape::Varying
            }
            Node::GroupBy(fields, aggregates, _) => {
                let mut names: Vec<String> = fields
                    .iter()
                    .map(|path| match path.path_segments.last() {
                        Some(PathSegment::AttrName(name)) => name.clone(),
                        _ => String::new(),
                    })
                    .collect();
                for (idx, agg) in aggregates.iter().enumerate() {
                    names.push(
                        agg.name_opt
                            .clone()
                            .unwrap_or_else(|| unnamed_column(fields.len() + idx)),
                    );
                }
                BatchSchemaShape::Fixed(dedup_last_occurrence(names))
            }
            Node::Filter(child, _)
            | Node::Limit(_, child)
            | Node::Offset(_, child)
            | Node::OrderBy(_, _, child)
            | Node::Distinct(child)
            | Node::Alias(_, _, _, child)
            | Node::Intersect(child, _, _, _)
            | Node::Except(child, _, _, _) => child.batch_schema_shape(),
            Node::Union(left, right, alignment) => match (left.batch_schema_shape(), right.batch_schema_shape()) {
                (BatchSchemaShape::Fixed(ln), BatchSchemaShape::Fixed(rn)) if ln == rn => match alignment {
                    crate::common::types::SetOpAlignment::ExactNames => BatchSchemaShape::Fixed(ln),
                    crate::common::types::SetOpAlignment::DynamicPositional {
                        static_left_targets, ..
                    } if static_left_targets.as_ref().is_none_or(|t| t == &ln) => BatchSchemaShape::Fixed(ln),
                    _ => BatchSchemaShape::Varying,
                },
                _ => BatchSchemaShape::Varying,
            },
            Node::DataSource(..)
            | Node::CrossJoin(..)
            | Node::LeftJoin(..)
            | Node::RightJoin(..)
            | Node::FullJoin(..)
            | Node::HashJoin { .. } => BatchSchemaShape::UniformOpaque,
            Node::Unnest { .. } => BatchSchemaShape::Varying,
        }
    }
}
