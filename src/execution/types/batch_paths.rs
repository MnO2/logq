//! Specialized batch plans tried before the general builder: scan-time `COUNT(*)`, the
//! morsel pipeline's parallel aggregation, Top-N and DISTINCT, and time-bucket GROUP BY.

use super::*;
use crate::common::position::Position;
use crate::common::types::{DataSource, Value, Variables};
use crate::common::unnamed_column;
use crate::execution::batch::{BatchSchema, BatchStream, ColumnType};
use crate::execution::batch_scan::BatchScanOperator;
use crate::execution::log_schema::LogSchema;
use crate::execution::parallel;
use crate::functions::FunctionRegistry;
use crate::syntax::ast::{PathExpr, PathSegment};
use std::sync::Arc;

/// A WHERE pushed into a scan, with the variables and functions it is evaluated with.
type PushedPredicate = Option<(Formula, Variables, Arc<FunctionRegistry>)>;

/// Parameters extracted when a streaming GroupBy pattern is detected.
pub(super) struct TimeBucketGroupByParams<'a> {
    pub(super) timestamp_column: String,
    pub(super) bucket_interval: String,
    pub(super) bucket_alias: String,
    pub(super) position: Position,
    pub(super) map_source: &'a Node,
}

impl Node {
    /// Compute the set of field indices needed by this plan tree for fixed formats.
    /// Returns `Some(vec![])` when a fixed-format query references zero fields (e.g., `COUNT(*)`),
    /// and `None` for dynamic formats, unknown formats, or plans without a closed output projection.
    pub(crate) fn compute_required_fields_for_batch(&self) -> Option<Vec<usize>> {
        let format = self.find_datasource_format()?;
        if crate::execution::datasource::is_dynamic_format(&format) {
            return None;
        }
        if !crate::execution::field_analysis::has_output_projection(self) {
            return None;
        }
        let schema = LogSchema::from_format(&format);
        Some(crate::execution::field_analysis::extract_required_fields(self, &schema))
    }

    /// Detect if a single aggregate can be pushed into the scan operator.
    pub(super) fn detect_scan_aggregation(
        agg: &NamedAggregate,
    ) -> Option<crate::execution::batch_scan::ScanAggregation> {
        use crate::execution::batch_scan::ScanAggregation;
        match &agg.aggregate {
            Aggregate::Count(_, Named::Star) => Some(ScanAggregation::CountStar),
            // Column aggregates need validity checks. Leave them to the typed
            // aggregate operator rather than substituting a row count.
            _ => None,
        }
    }

    /// Aggregates read their already-computed projection, rather than evaluating
    /// the input expression a second time against a row that no longer contains
    /// its source fields. SQL literals are direct constants; resolving external
    /// scope bindings also supports plans constructed through the library API.
    pub(crate) fn materialized_aggregate_inputs(
        aggregates: &[NamedAggregate],
        source: &Node,
        variables: &Variables,
    ) -> Vec<NamedAggregate> {
        use crate::execution::batch_expression::resolve_literal_names;
        let mut resolved = aggregates.to_vec();
        let Node::Map(projections, _) = source else {
            return resolved;
        };
        let outputs: Vec<_> = projections
            .iter()
            .enumerate()
            .map(|(index, projection)| match projection {
                Named::Expression(_, alias) => Some(alias.clone().unwrap_or_else(|| unnamed_column(index))),
                Named::Star
                | Named::Hidden(_, _)
                | Named::DropHidden(_)
                | Named::QualifiedStar(_)
                | Named::TagSlotGroup(_)
                | Named::CollapseSlots(_) => None,
            })
            .collect();
        // Equal-looking occurrences can call volatile functions. Each aggregate
        // consumes its own projected occurrence, not another occurrence's value.
        let mut assigned = vec![false; projections.len()];
        for aggregate in &mut resolved {
            let named = match &mut aggregate.aggregate {
                Aggregate::Avg(_, named)
                | Aggregate::Count(_, named)
                | Aggregate::Sum(_, named)
                | Aggregate::Min(_, named)
                | Aggregate::Max(_, named)
                | Aggregate::First(_, named)
                | Aggregate::Last(_, named)
                | Aggregate::CountDistinct(_, named)
                | Aggregate::SumDistinct(_, named)
                | Aggregate::AvgDistinct(_, named)
                | Aggregate::ApproxCountDistinct(_, named) => named,
                _ => continue,
            };
            let Named::Expression(expression, _) = named else {
                continue;
            };
            if matches!(expression, Expression::Variable(_)) {
                continue;
            }
            let target = resolve_literal_names(expression, variables);
            for (index, projection) in projections.iter().enumerate() {
                if assigned[index] {
                    continue;
                }
                let Named::Expression(projected, _) = projection else {
                    continue;
                };
                let output = outputs[index].as_ref().unwrap();
                // An overwritten alias no longer denotes this expression. A
                // later star can also overwrite it; keep such shapes unchanged.
                if outputs[index + 1..]
                    .iter()
                    .any(|later| later.as_ref().is_none_or(|later| later == output))
                {
                    continue;
                }
                if resolve_literal_names(projected, variables) == target {
                    assigned[index] = true;
                    *expression = Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(output.clone())]));
                    break;
                }
            }
        }
        resolved
    }

    /// Try to build a scan operator with aggregation pushed down.
    /// Returns None if the source doesn't resolve to a simple DataSource or Filter(DataSource).
    #[allow(clippy::too_many_arguments)]
    pub(super) fn try_build_scan_with_aggregation(
        source: &Node,
        _scan_agg_hint: &crate::execution::batch_scan::ScanAggregation,
        output_name: &str,
        variables: &Variables,
        registry: &Arc<FunctionRegistry>,
        threads: usize,
        memory: &crate::execution::memory::MemoryTracker,
        error_tracker: &crate::execution::datasource::ErrorTracker,
    ) -> Option<CreateStreamResult<Box<dyn BatchStream>>> {
        use crate::execution::batch_scan::ScanAggregation;

        // Walk through Map nodes to get to the actual data source
        let (inner_source, formula_opt) = match source {
            Node::Map(_, child) => match child.as_ref() {
                Node::Filter(ds, formula) => (ds.as_ref(), Some(formula.as_ref())),
                Node::DataSource(..) => (child.as_ref(), None),
                _ => return None,
            },
            Node::Filter(ds, formula) => (ds.as_ref(), Some(formula.as_ref())),
            Node::DataSource(..) => (source, None),
            _ => return None,
        };

        let (path, _file_format, schema) = match inner_source {
            Node::DataSource(DataSource::File(path, file_format, _), bindings) => {
                if !bindings.is_empty() || crate::execution::datasource::is_dynamic_format(file_format) {
                    return None;
                }
                (path, file_format, LogSchema::from_format(file_format))
            }
            _ => return None,
        };

        let scan_agg = ScanAggregation::CountStar;

        // Determine filter fields if there's a predicate
        let (filter_fields, pushed_pred): (Vec<usize>, PushedPredicate) = if let Some(formula) = formula_opt {
            let ff = crate::execution::field_analysis::extract_fields_from_formula(formula, &schema);
            (ff, Some((formula.clone(), variables.clone(), registry.clone())))
        } else {
            (vec![], None)
        };

        // For COUNT(*), we don't need any projected fields — use a minimal schema
        let agg_name = output_name.to_string();
        let batch_schema = BatchSchema {
            names: vec![agg_name.clone()],
            types: vec![ColumnType::Int64],
        };

        if threads > 1 {
            if let Some(input) = parallel::open_parallel_input(path) {
                return Some(Ok(Box::new(
                    parallel::ParallelCountStream::new(
                        input,
                        threads,
                        schema,
                        filter_fields,
                        pushed_pred,
                        agg_name,
                        memory.clone(),
                    )
                    .with_error_tracker(error_tracker.clone()),
                )));
            }
        }
        match crate::execution::datasource::open_path(path) {
            Ok(file) => {
                let reader: Box<dyn std::io::BufRead> = Box::new(std::io::BufReader::new(file));
                // Use filter_fields as both projected and filter fields
                // (we only need them for predicate evaluation; COUNT(*) with no WHERE needs 0 fields).
                let projected = filter_fields.clone();
                let scan = BatchScanOperator::new(reader, schema, projected, filter_fields, pushed_pred)
                    .with_origin(Some(crate::execution::datasource::InputOrigin::known(
                        path.display().to_string(),
                        1,
                    )))
                    .with_error_tracker(error_tracker.clone())
                    .with_scan_aggregation(scan_agg, batch_schema);
                Some(Ok(Box::new(scan) as Box<dyn BatchStream>))
            }
            Err(err) => Some(Err(CreateStreamError::from(err))),
        }
    }

    /// Build worker-local associative states directly above each scan, then
    /// merge the states in input order without moving input batches to the parent.
    pub(super) fn try_build_parallel_aggregation(
        keys: &[PathExpr],
        aggregates: &[NamedAggregate],
        source: &Node,
        ctx: BatchPlanCtx<'_>,
    ) -> Option<CreateStreamResult<Box<dyn BatchStream>>> {
        crate::execution::pipeline::planner::try_build_parallel_aggregation(keys, aggregates, source, ctx, None)
    }

    /// `COUNT(x)` per `keys` over a grouping on `keys ++ [x]` (the plan of `COUNT(DISTINCT x)`):
    /// counted where the parallel grouping merges its states.
    pub(super) fn try_build_parallel_distinct_counts(
        keys: &[PathExpr],
        aggregates: &[NamedAggregate],
        source: &Node,
        ctx: BatchPlanCtx<'_>,
    ) -> Option<CreateStreamResult<Box<dyn BatchStream>>> {
        crate::execution::pipeline::planner::try_build_parallel_distinct_counts(keys, aggregates, source, ctx)
    }

    /// `ORDER BY … LIMIT k`: keep a bounded heap of `k` candidates per parallel task instead
    /// of sending every row to the consumer.
    pub(super) fn try_build_parallel_top_n(
        sort_columns: &[PathExpr],
        orderings: &[Ordering],
        row_limit: Option<usize>,
        source: &Node,
        ctx: BatchPlanCtx<'_>,
    ) -> Option<CreateStreamResult<Box<dyn BatchStream>>> {
        crate::execution::pipeline::planner::try_build_parallel_top_n(sort_columns, orderings, row_limit, source, ctx)
    }

    /// `SELECT DISTINCT` as grouping by every projected column, with no aggregates.
    pub(super) fn try_build_parallel_distinct(
        source: &Node,
        ctx: BatchPlanCtx<'_>,
    ) -> Option<CreateStreamResult<Box<dyn BatchStream>>> {
        crate::execution::pipeline::planner::try_build_parallel_distinct(source, ctx)
    }

    /// Detect a constant time-bucket projection that can use typed batches.
    ///
    /// Requirements:
    /// 1. Exactly one GROUP BY key
    /// 2. Child is a Map node containing a time_bucket() function call
    ///    that aliases to the group key name
    /// 3. Underlying data source has typed timestamps (ELB or ALB).
    pub(super) fn detect_time_bucket_groupby<'a>(
        keys: &[PathExpr],
        source: &'a Node,
        variables: &Variables,
    ) -> Option<TimeBucketGroupByParams<'a>> {
        // Must have exactly one GROUP BY key
        if keys.len() != 1 {
            return None;
        }
        let key_name = match keys[0].path_segments.first()? {
            PathSegment::AttrName(name) => name.clone(),
            _ => return None,
        };

        // Child must be a Map node
        let (named_list, map_source) = match source {
            Node::Map(named_list, map_source) => (named_list, map_source.as_ref()),
            _ => return None,
        };

        // Find the time_bucket() call in the Map's named list that aliases to key_name
        for named in named_list {
            if let Named::Expression(Expression::Function(func_name, args, position), Some(alias)) = named {
                if func_name == "time_bucket" && alias == &key_name && args.len() == 2 {
                    // Extract interval string from first argument
                    let interval = match &args[0] {
                        Named::Expression(Expression::Constant(Value::String(s)), _) => s.to_string(),
                        Named::Expression(Expression::Variable(path), _) if path.path_segments.len() == 1 => {
                            let PathSegment::AttrName(name) = &path.path_segments[0] else {
                                return None;
                            };
                            let Some(Value::String(value)) = variables.get(name) else {
                                return None;
                            };
                            value.to_string()
                        }
                        _ => return None,
                    };
                    // Extract timestamp column name from second argument
                    let ts_col = match &args[1] {
                        Named::Expression(Expression::Variable(path), _) if path.path_segments.len() == 1 => {
                            match path.path_segments.last()? {
                                PathSegment::AttrName(name) => name.clone(),
                                _ => return None,
                            }
                        }
                        _ => return None,
                    };
                    // Bypassing Map is safe only for identity projections besides
                    // this bucket. Other aliases/expressions retain ordinary execution.
                    if named_list.iter().any(|other| {
                        if other == named { return false; }
                        !matches!(other, Named::Expression(Expression::Variable(path), alias)
                            if path.path_segments.len() == 1 && matches!(&path.path_segments[0], PathSegment::AttrName(name) if alias.as_ref().is_none_or(|alias| alias == name)))
                    }) { return None; }
                    // Fixed formats provide typed timestamps; grouping itself
                    // makes no assumption about the actual input order.
                    if !Self::supports_time_bucket_source(map_source) {
                        return None;
                    }
                    return Some(TimeBucketGroupByParams {
                        timestamp_column: ts_col,
                        bucket_interval: interval,
                        bucket_alias: key_name,
                        position: *position,
                        map_source,
                    });
                }
            }
        }
        None
    }

    /// Whether grouping `source` by `keys` is the time-bucket grouping of a fixed-format
    /// timestamp, which `BatchStreamingGroupByOperator` computes directly over the fixed-format scan.
    pub(crate) fn is_time_bucket_groupby(keys: &[PathExpr], source: &Node, variables: &Variables) -> bool {
        Self::detect_time_bucket_groupby(keys, source, variables).is_some()
    }

    /// Check if the source exposes a known timestamp type for bucket projection.
    fn supports_time_bucket_source(node: &Node) -> bool {
        match node {
            Node::DataSource(DataSource::File(_, format, _) | DataSource::SpooledStdin(_, format, _), _) => {
                crate::execution::datasource::is_time_ordered(format).is_some()
            }
            Node::DataSource(DataSource::Files(_, _, _), _) => false,
            Node::Filter(child, _) => Self::supports_time_bucket_source(child),
            _ => false,
        }
    }
}
