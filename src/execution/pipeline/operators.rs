//! Composable worker-local pipeline operators executed on each morsel inside worker threads.

use crate::common::types::Variables;
use crate::execution::batch::{
    BatchSchema, BatchStream, ColumnScope, ColumnType, ScopedBatchStream, resolve_column_path,
};
use crate::execution::batch_filter::BatchFilterOperator;
use crate::execution::batch_hash_join::{BatchHashJoinOperator, HashJoinTable, JoinKeyTagOperator};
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
        residual: Option<Formula>,
        join_type: LogicalJoinType,
        projections: Option<Arc<ScopedProjections>>,
        scope: Variables,
        registry: Arc<FunctionRegistry>,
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
    ExpressionProject {
        named_list: Vec<Named>,
        scope: Variables,
        registry: Arc<FunctionRegistry>,
        memory: MemoryTracker,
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
                    let output = alias.clone().unwrap_or_else(|| format!("_{position}"));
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

    /// Wrap a worker-local `BatchStream` with this operator.
    pub(crate) fn wrap(&self, child: Box<dyn BatchStream>) -> Box<dyn BatchStream> {
        match self {
            WorkerOp::AttachScope { alias, preserve_bare } => {
                Box::new(ScopedBatchStream::new(child, alias.clone(), *preserve_bare))
            }
            WorkerOp::HashJoinProbe {
                table,
                left_key_fields,
                residual,
                join_type,
                projections,
                scope,
                registry,
            } => Box::new(BatchHashJoinOperator::new(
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
            )),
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
                memory,
            } => Box::new(
                BatchExpressionOperator::new(child, named_list, scope.clone(), registry.clone())
                    .with_memory_tracker(memory.clone()),
            ),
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
pub(crate) fn wrap_chain(mut stream: Box<dyn BatchStream>, ops: &[WorkerOp]) -> Box<dyn BatchStream> {
    for op in ops {
        stream = op.wrap(stream);
    }
    stream
}
