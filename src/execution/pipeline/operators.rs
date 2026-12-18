//! Composable worker-local pipeline operators executed on each morsel inside worker threads.

use crate::common::types::Variables;
use crate::common::unnamed_column;
use crate::execution::batch::{
    BatchSchema, BatchStream, ColumnScope, ColumnType, ScopedBatchStream, resolve_column_path,
};
use crate::execution::batch_filter::BatchFilterOperator;
use crate::execution::batch_hash_join::{
    BatchHashJoinOperator, FullJoinProbeState, FullJoinUnmatchedRightStream, HashJoinTable, JoinKeyTagOperator,
};
use crate::execution::batch_orderby::BatchOrderByOperator;
use crate::execution::batch_project::{BatchExpressionOperator, BatchProjectOperator};
use crate::execution::field_analysis::ScopedProjections;
use crate::execution::memory::MemoryTracker;
use crate::execution::pipeline::source::PipelineSource;
use crate::execution::types::{Formula, LogicalJoinType, Named, Ordering};
use crate::functions::FunctionRegistry;
use crate::syntax::ast::PathExpr;
use std::sync::Arc;

/// A single worker-local batch operator in a morsel pipeline.
#[derive(Clone)]
pub(crate) enum WorkerOp {
    /// Attach table-alias scope metadata to a leaf scan stream (zero per-row cost).
    AttachScope { alias: String, preserve_bare: bool },
    /// Vectorized probe against an immutable shared `Arc<HashJoinTable>`.
    HashJoinProbe {
        table: Arc<HashJoinTable>,
        left_key_fields: Vec<PathExpr>,
        absent_key_right_fields: Option<Vec<PathExpr>>,
        residual: Option<Formula>,
        join_type: LogicalJoinType,
        projections: Option<Arc<ScopedProjections>>,
        scope: Variables,
        registry: Arc<FunctionRegistry>,
        full_state: Option<Arc<FullJoinProbeState>>,
    },
    /// Keep the rows whose key the shared left-side table has, tagged with its bucket, for a
    /// join built on its left input (`join_build.rs`).
    JoinKeyTag {
        table: Arc<HashJoinTable>,
        key_fields: Vec<PathExpr>,
        report_first_active: bool,
    },
    Filter {
        formula: Formula,
        scope: Variables,
        registry: Arc<FunctionRegistry>,
    },
    SimpleProject {
        /// `(source_path, output_name)` pairs; overwritten output names move to last position.
        projection: Vec<(PathExpr, String)>,
        scope: Variables,
    },
    /// Computed columns. The batch they make is in flight, not retained, and the workers run
    /// this stage side by side, so it charges nothing against `--max-memory`: the sinks account
    /// for the batches they queue or hold, waiting or spilling when those do not fit. A charge
    /// here could only fail, and did, on budgets that one thread manages.
    ExpressionProject {
        named_list: Vec<Named>,
        scope: Variables,
        registry: Arc<FunctionRegistry>,
    },
    TopN {
        sort_columns: Vec<PathExpr>,
        orderings: Vec<Ordering>,
        limit: usize,
        memory: MemoryTracker,
    },
}

impl WorkerOp {
    /// The stage's name, for `explain --analyze`.
    pub(crate) fn name(&self) -> String {
        match self {
            WorkerOp::AttachScope { alias, .. } => format!("AttachScope({alias})"),
            WorkerOp::HashJoinProbe { .. } => "HashJoinProbe".into(),
            WorkerOp::JoinKeyTag { .. } => "JoinKeyTag".into(),
            WorkerOp::Filter { .. } => "Filter".into(),
            WorkerOp::SimpleProject { .. } => "SimpleProject".into(),
            WorkerOp::ExpressionProject { .. } => "ExpressionProject".into(),
            WorkerOp::TopN { limit, .. } => format!("TopN({limit})"),
        }
    }

    /// Compute the output `(BatchSchema, Vec<ColumnScope>)` produced by applying this operator.
    pub(crate) fn output_schema_and_scopes(
        &self,
        input: &BatchSchema,
        input_scopes: &[ColumnScope],
    ) -> (BatchSchema, Vec<ColumnScope>) {
        match self {
            WorkerOp::AttachScope { alias, preserve_bare } => {
                let scope = if *preserve_bare {
                    ColumnScope::Both {
                        alias: alias.clone(),
                        preserve_bare: true,
                    }
                } else {
                    ColumnScope::QualifiedOnly { alias: alias.clone() }
                };
                (input.clone(), vec![scope; input.names.len()])
            }
            WorkerOp::HashJoinProbe {
                table,
                join_type,
                projections,
                ..
            } => {
                let plan = table.output_plan(input, input_scopes, *join_type, projections.as_deref());
                (plan.schema, plan.scopes)
            }
            WorkerOp::JoinKeyTag { .. } => JoinKeyTagOperator::output_schema_and_scopes(input, input_scopes),
            WorkerOp::Filter { .. } | WorkerOp::TopN { .. } => (input.clone(), input_scopes.to_vec()),
            WorkerOp::SimpleProject { projection, .. } => {
                let mut unique: Vec<(&PathExpr, &str)> = Vec::new();
                for (source, output) in projection {
                    if let Some(pos) = unique.iter().position(|(_, name)| *name == output.as_str()) {
                        unique.remove(pos);
                    }
                    unique.push((source, output.as_str()));
                }
                let schema = BatchSchema {
                    names: unique.iter().map(|(_, out)| (*out).to_string()).collect(),
                    types: unique
                        .iter()
                        .map(|(src, _)| {
                            resolve_column_path(&input.names, input_scopes, src)
                                .filter(|&(_, next)| next >= src.path_segments.len())
                                .map(|(i, _)| input.types[i].clone())
                                .unwrap_or(ColumnType::Mixed)
                        })
                        .collect(),
                };
                (schema, Vec::new())
            }
            WorkerOp::ExpressionProject { named_list, .. } => {
                let mut names = Vec::new();
                for (position, named) in named_list.iter().enumerate() {
                    let Named::Expression(_, alias) = named else {
                        unreachable!("supported expression map");
                    };
                    let output = alias.clone().unwrap_or_else(|| unnamed_column(position));
                    if let Some(pos) = names.iter().position(|existing| existing == &output) {
                        names.remove(pos);
                    }
                    names.push(output);
                }
                let schema = BatchSchema {
                    types: vec![ColumnType::Mixed; names.len()],
                    names,
                };
                (schema, Vec::new())
            }
        }
    }

    /// Wrap a worker-local `BatchStream` with this operator for `morsel_id`.
    pub(crate) fn wrap_for_morsel(&self, child: Box<dyn BatchStream>, morsel_id: usize) -> Box<dyn BatchStream> {
        match self {
            WorkerOp::AttachScope { alias, preserve_bare } => {
                Box::new(ScopedBatchStream::new(child, alias.clone(), *preserve_bare))
            }
            WorkerOp::HashJoinProbe {
                table,
                left_key_fields,
                absent_key_right_fields,
                residual,
                join_type,
                projections,
                scope,
                registry,
                full_state,
            } => {
                let mut op = BatchHashJoinOperator::new(
                    child,
                    table.clone(),
                    crate::execution::batch_hash_join::JoinProbeSpec {
                        left_key_fields: left_key_fields.clone(),
                        residual: residual.clone(),
                        join_type: *join_type,
                        projections: projections.as_deref(),
                        variables: scope.clone(),
                        registry: registry.clone(),
                    },
                );
                if let Some(right_keys) = absent_key_right_fields {
                    op = op.with_absent_key_check(right_keys.clone());
                }
                match full_state {
                    Some(state) => Box::new(op.with_parallel_full(state.clone(), morsel_id)),
                    None => Box::new(op),
                }
            }
            WorkerOp::JoinKeyTag {
                table,
                key_fields,
                report_first_active,
            } => Box::new(JoinKeyTagOperator::new_with_first_row(
                child,
                table.clone(),
                key_fields.clone(),
                *report_first_active,
            )),
            WorkerOp::Filter {
                formula,
                scope,
                registry,
            } => Box::new(BatchFilterOperator::new(
                child,
                formula.clone(),
                scope.clone(),
                registry.clone(),
            )),
            WorkerOp::SimpleProject { projection, scope } => Box::new(
                BatchProjectOperator::with_path_projection(child, projection.clone()).with_scope(scope.clone()),
            ),
            WorkerOp::ExpressionProject {
                named_list,
                scope,
                registry,
            } => Box::new(BatchExpressionOperator::new(
                child,
                named_list,
                scope.clone(),
                registry.clone(),
            )),
            WorkerOp::TopN {
                sort_columns,
                orderings,
                limit,
                memory,
            } => Box::new(
                BatchOrderByOperator::new_top_n(child, sort_columns.clone(), orderings.clone(), *limit)
                    .with_memory_tracker(memory.clone()),
            ),
        }
    }
}

/// Compute the final output `(BatchSchema, Vec<ColumnScope>)` after applying a bottom-up chain
/// to a source.
pub(crate) fn chain_schema_and_scopes(source: &PipelineSource, ops: &[WorkerOp]) -> (BatchSchema, Vec<ColumnScope>) {
    let mut schema = source.schema();
    let mut scopes = source.scopes();
    for op in ops {
        let (next_schema, next_scopes) = op.output_schema_and_scopes(&schema, &scopes);
        schema = next_schema;
        scopes = next_scopes;
    }
    (schema, scopes)
}

/// Wrap a leaf `BatchStream` with a bottom-up chain of `WorkerOp`s.
pub(crate) fn wrap_chain(stream: Box<dyn BatchStream>, ops: &[WorkerOp]) -> Box<dyn BatchStream> {
    wrap_chain_for_morsel(stream, ops, 0)
}

/// Wrap a leaf `BatchStream` with a bottom-up chain of `WorkerOp`s for `morsel_id`.
pub(crate) fn wrap_chain_for_morsel(
    mut stream: Box<dyn BatchStream>,
    ops: &[WorkerOp],
    morsel_id: usize,
) -> Box<dyn BatchStream> {
    for op in ops {
        stream = op.wrap_for_morsel(stream, morsel_id);
    }
    stream
}

/// Whether `ops` contains a morsel-parallel `FULL OUTER JOIN` probe whose unmatched right rows
/// must be drained after all probe morsels finish without error.
pub(crate) fn has_parallel_full_join(ops: &[WorkerOp]) -> bool {
    ops.iter().any(|op| {
        matches!(
            op,
            WorkerOp::HashJoinProbe {
                full_state: Some(_),
                ..
            }
        )
    })
}

/// Build the post-EOF stream emitting unmatched right rows of a morsel-parallel `FULL OUTER JOIN`
/// through all downstream `ops[full_join_idx + 1..]`.
pub(crate) fn build_full_join_post_eof_stream(
    ops: &[WorkerOp],
    leaf_schema: &BatchSchema,
    leaf_scopes: &[ColumnScope],
) -> Option<Box<dyn BatchStream>> {
    let mut schema = leaf_schema.clone();
    let mut scopes = leaf_scopes.to_vec();
    for (idx, op) in ops.iter().enumerate() {
        if let WorkerOp::HashJoinProbe {
            table,
            join_type: LogicalJoinType::Full,
            projections,
            full_state: Some(state),
            ..
        } = op
        {
            let plan = table.output_plan(&schema, &scopes, LogicalJoinType::Full, projections.as_deref());
            let unmatched: Box<dyn BatchStream> =
                Box::new(FullJoinUnmatchedRightStream::new(table.clone(), plan, state.clone()));
            return Some(wrap_chain(unmatched, &ops[idx + 1..]));
        }
        let (next_schema, next_scopes) = op.output_schema_and_scopes(&schema, &scopes);
        schema = next_schema;
        scopes = next_scopes;
    }
    None
}
