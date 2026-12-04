//! Composable worker-local pipeline operators executed on each morsel inside worker threads.

use crate::common::types::Variables;
use crate::execution::batch::{BatchSchema, BatchStream, ColumnType};
use crate::execution::batch_filter::BatchFilterOperator;
use crate::execution::batch_orderby::BatchOrderByOperator;
use crate::execution::batch_project::{BatchExpressionOperator, BatchProjectOperator};
use crate::execution::memory::MemoryTracker;
use crate::execution::types::{Formula, Named, Ordering};
use crate::functions::FunctionRegistry;
use crate::syntax::ast::PathExpr;
use std::sync::Arc;

/// A single worker-local batch operator in a morsel pipeline.
#[derive(Clone)]
pub(crate) enum WorkerOp {
    Filter {
        formula: Formula,
        scope: Variables,
        registry: Arc<FunctionRegistry>,
    },
    SimpleProject {
        /// `(source_column, output_name)` pairs; overwritten output names move to last position.
        projection: Vec<(String, String)>,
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
    /// Compute the output schema produced by applying this operator to `input`.
    pub(crate) fn output_schema(&self, input: &BatchSchema) -> BatchSchema {
        match self {
            WorkerOp::Filter { .. } | WorkerOp::TopN { .. } => input.clone(),
            WorkerOp::SimpleProject { projection, .. } => {
                let mut unique: Vec<(&str, &str)> = Vec::new();
                for (source, output) in projection {
                    if let Some(pos) = unique.iter().position(|(_, name)| *name == output.as_str()) {
                        unique.remove(pos);
                    }
                    unique.push((source.as_str(), output.as_str()));
                }
                BatchSchema {
                    names: unique.iter().map(|(_, out)| (*out).to_string()).collect(),
                    types: unique
                        .iter()
                        .map(|(src, _)| {
                            input
                                .names
                                .iter()
                                .rposition(|n| n == src)
                                .map(|i| input.types[i].clone())
                                .unwrap_or(ColumnType::Mixed)
                        })
                        .collect(),
                }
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
                BatchSchema {
                    types: vec![ColumnType::Mixed; names.len()],
                    names,
                }
            }
        }
    }

    /// Wrap a worker-local `BatchStream` with this operator.
    pub(crate) fn wrap(&self, child: Box<dyn BatchStream>) -> Box<dyn BatchStream> {
        match self {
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
            WorkerOp::SimpleProject { projection, scope } => {
                Box::new(BatchProjectOperator::with_projection(child, projection.clone()).with_scope(scope.clone()))
            }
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

/// Compute the final output schema after applying a bottom-up chain of `WorkerOp`s.
pub(crate) fn chain_schema(input: &BatchSchema, ops: &[WorkerOp]) -> BatchSchema {
    let mut schema = input.clone();
    for op in ops {
        schema = op.output_schema(&schema);
    }
    schema
}

/// Wrap a leaf `BatchStream` with a bottom-up chain of `WorkerOp`s.
pub(crate) fn wrap_chain(mut stream: Box<dyn BatchStream>, ops: &[WorkerOp]) -> Box<dyn BatchStream> {
    for op in ops {
        stream = op.wrap(stream);
    }
    stream
}
