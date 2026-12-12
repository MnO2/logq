//! Batch projection: moves whole columns for plain column maps, and evaluates computed
//! projections over the active rows — with typed column kernels (`batch_kernels`) where an
//! expression has one, row by row in SELECT-list order otherwise. Either way, when a row fails,
//! the rows before it are passed on and then the error of that row's first failing expression
//! is raised.

use crate::common::types::{Value, Variables, get_value_by_path_expr_scoped};
use crate::common::unnamed_column;
use crate::execution::batch::*;
use crate::execution::batch_expression::BoundExpression;
use crate::execution::batch_kernels::{Frontier, KernelInput};
use crate::execution::memory::{MemoryReservation, MemoryTracker, estimate_batch};
use crate::execution::spill::MIN_HASH_SPILL_BUDGET;
use crate::execution::types::{Expression, ExpressionError, Named, StreamError, StreamResult};
use crate::functions::FunctionRegistry;
use crate::syntax::ast::PathExpr;
#[cfg(test)]
use crate::syntax::ast::PathSegment;
use std::sync::Arc;

/// General projections retain batches while executing bound scalar kernels.
/// The existing move-only column projection remains the path for simple maps.
pub(crate) struct BatchExpressionOperator {
    child: Box<dyn BatchStream>,
    expressions: Vec<Expression>,
    bound: Vec<BoundExpression>,
    output_positions: Vec<usize>,
    input_schema: BatchSchema,
    input_scopes: Vec<ColumnScope>,
    schema: BatchSchema,
    scope: Variables,
    registry: Arc<FunctionRegistry>,
    output_memory: MemoryReservation,
    failed: DeferredError,
}

impl BatchExpressionOperator {
    pub(crate) fn supports(named: &[Named]) -> bool {
        named.iter().all(|named| {
            matches!(named,
                Named::Expression(expression, _) if BoundExpression::supports(expression)
            )
        })
    }

    pub(crate) fn new(
        child: Box<dyn BatchStream>,
        named: &[Named],
        scope: Variables,
        registry: Arc<FunctionRegistry>,
    ) -> Self {
        let mut names = Vec::new();
        let mut original_names = Vec::with_capacity(named.len());
        let mut expressions = Vec::with_capacity(named.len());
        for (position, named) in named.iter().enumerate() {
            let Named::Expression(expression, alias) = named else {
                unreachable!("supported expression map");
            };
            let output = alias.clone().unwrap_or_else(|| unnamed_column(position));
            if let Some(position) = names.iter().position(|name| name == &output) {
                names.remove(position);
            }
            names.push(output.clone());
            original_names.push(output);
            expressions.push(expression.clone());
        }
        let output_positions = original_names
            .iter()
            .map(|name| names.iter().position(|output| name == output).unwrap())
            .collect();
        let input_schema = child.schema().clone();
        let input_scopes = child.scopes().to_vec();
        let bound = expressions
            .iter()
            .map(|expression| BoundExpression::bind_scoped(expression, &input_schema, &input_scopes, &scope, &registry))
            .collect();
        Self {
            child,
            expressions,
            bound,
            output_positions,
            input_schema,
            input_scopes,
            schema: BatchSchema {
                types: vec![ColumnType::Mixed; names.len()],
                names,
            },
            scope,
            registry,
            output_memory: MemoryReservation::default(),
            failed: DeferredError::default(),
        }
    }

    pub(crate) fn with_memory_tracker(mut self, memory: MemoryTracker) -> Self {
        self.output_memory = MemoryReservation::new(memory);
        self
    }

    /// Charge the output batch until the next call. It is in flight, not retained: where the
    /// operators above can spill what they keep, a batch that does not fit beside their state
    /// passes uncharged, as a scanned batch does, instead of failing the query.
    fn charge_output(&mut self, bytes: usize) -> StreamResult<()> {
        let can_spill = self
            .output_memory
            .tracker()
            .limit()
            .is_some_and(|budget| budget >= MIN_HASH_SPILL_BUDGET);
        match self.output_memory.resize(bytes) {
            Err(StreamError::MemoryBudgetExceeded) if can_spill => Ok(()),
            charged => charged,
        }
    }
}

impl BatchStream for BatchExpressionOperator {
    fn plan_children(&self) -> Vec<crate::execution::plan_trace::PlanChild<'_>> {
        vec![crate::execution::plan_trace::PlanChild::Batch(self.child.as_ref())]
    }

    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        self.output_memory.resize(0)?;
        self.failed.raise()?;
        let Some(batch) = self.child.next_batch()? else {
            return Ok(None);
        };
        if batch.names != self.input_schema.names {
            self.input_schema.names = batch.names.clone();
            self.bound = self
                .expressions
                .iter()
                .map(|expression| {
                    BoundExpression::bind_scoped(
                        expression,
                        &self.input_schema,
                        &self.input_scopes,
                        &self.scope,
                        &self.registry,
                    )
                })
                .collect();
        }
        let mut passthrough = vec![None; self.schema.names.len()];
        let mut typed: Vec<Option<TypedColumn>> = (0..self.schema.names.len()).map(|_| None).collect();
        // Expressions already evaluated for the whole batch; the row loop skips them.
        let mut evaluated = vec![false; self.bound.len()];
        // The first failure in row order, then SELECT-list order: (row, position, error).
        let mut failure: Option<(usize, usize, ExpressionError)> = None;
        // Under `--max-memory` on a sparse selection, moving an uncompacted input arena
        // (`passthrough` or a borrowed column returned directly by an identity kernel)
        // would retain inactive rows' payload bytes. Keep vectorized kernels enabled for
        // budgeted queries while only moving uncompacted input arenas when all rows are active
        // (or no budget is set).
        let allow_uncompacted_move =
            !self.output_memory.is_enabled() || matches!(batch.selection, crate::simd::selection::SelectionVector::All);
        {
            // The expression whose value each output column holds: its last occurrence.
            let mut final_expressions = vec![None; self.schema.names.len()];
            for (position, output) in self.output_positions.iter().enumerate() {
                final_expressions[*output] = Some(position);
            }
            let mut used = vec![false; batch.columns.len()];
            for (output, position) in final_expressions.iter().enumerate().rev() {
                let Some(position) = *position else { continue };
                let expression = &self.bound[position];
                if let Some(source) = expression.direct_column() {
                    if allow_uncompacted_move && !used[source] {
                        passthrough[output] = Some(source);
                        used[source] = true;
                    }
                } else if let Some(column) = expression.float_arithmetic_column(&batch) {
                    // Only this final, pure and non-throwing occurrence is
                    // precomputed. Overwritten expressions still execute below.
                    typed[output] = Some(column);
                    evaluated[position] = true;
                }
            }
            // Column kernels, in SELECT-list order. Each sees the rows before the first
            // failure found so far: an earlier expression fails first on that row itself.
            let active = batch.selection.to_bitmap(batch.len);
            let input = KernelInput {
                batch: &batch,
                scopes: &self.input_scopes,
                variables: &self.scope,
                registry: &self.registry,
            };
            for (position, expression) in self.bound.iter_mut().enumerate() {
                let output = self.output_positions[position];
                let is_final = final_expressions[output] == Some(position);
                if evaluated[position] {
                    continue;
                }
                if expression.direct_column().is_some() && (!is_final || passthrough[output].is_some()) {
                    // A plain column read cannot fail, and its value is moved or not kept.
                    continue;
                }
                if !allow_uncompacted_move && expression.direct_column().is_some() {
                    // Sparse budgeted batch: materialize only active rows in the row loop.
                    continue;
                }
                if !expression.has_kernel_shape() {
                    continue;
                }
                let mut frontier = Frontier::new(failure.as_ref().map_or(batch.len, |(row, ..)| *row));
                let Some(operand) = expression.evaluate_column(&input, &active, &mut frontier) else {
                    continue;
                };
                // On a sparse budgeted batch, decline an identity kernel that borrowed an
                // uncompacted input column directly so inactive rows are dropped.
                if !allow_uncompacted_move
                    && is_final
                    && matches!(
                        &operand,
                        crate::execution::batch_kernels::Operand::Column(std::borrow::Cow::Borrowed(_))
                    )
                {
                    continue;
                }
                evaluated[position] = true;
                if let Some((row, error)) = frontier.into_failure() {
                    failure = Some((row, position, error));
                }
                // An overwritten expression was evaluated for its errors only.
                if is_final {
                    typed[output] = Some(operand.into_output(batch.len, &active));
                }
            }
        }
        let mut columns: Vec<Option<Vec<Value>>> = passthrough
            .iter()
            .zip(&typed)
            .map(|(source, typed)| (source.is_none() && typed.is_none()).then(|| vec![Value::Missing; batch.len]))
            .collect();
        // What is left is evaluated row by row, up to the failure the kernels found: on
        // that row only the expressions before the failing one are still reached.
        let reached = failure.as_ref().map(|(row, position, _)| (*row, *position));
        let by_rows: Vec<usize> = (0..self.bound.len())
            .filter(|&position| {
                !evaluated[position]
                    && (columns[self.output_positions[position]].is_some()
                        || self.bound[position].direct_column().is_none())
            })
            .collect();
        if !by_rows.is_empty() {
            'rows: for row in (0..batch.len).filter(|&row| batch.selection.is_active(row, batch.len)) {
                // Keep row/SELECT-list evaluation order, including overwritten
                // aliases whose expressions can still report an error.
                for &position in &by_rows {
                    if reached.is_some_and(|reached| (row, position) > reached) {
                        break 'rows;
                    }
                    let value = match self.bound[position].evaluate(&batch, row) {
                        Ok(value) => value,
                        Err(error) => {
                            failure = Some((row, position, error));
                            break 'rows;
                        }
                    };
                    if let Some(column) = &mut columns[self.output_positions[position]] {
                        column[row] = value;
                    }
                }
            }
        }
        let selection = match &failure {
            Some((row, ..)) => batch.selection.before(*row, batch.len),
            None => batch.selection,
        };
        let mut input: Vec<_> = batch.columns.into_iter().map(Some).collect();
        let output = ColumnBatch {
            columns: columns
                .into_iter()
                .zip(passthrough)
                .zip(typed)
                .map(|((values, source), typed)| match (source, typed) {
                    (Some(source), _) => input[source].take().expect("each passthrough moves its source once"),
                    (_, Some(column)) => column,
                    (None, None) => {
                        crate::execution::json_batch_scan::typed_column(values.expect("computed output storage"))
                    }
                })
                .collect(),
            names: self.schema.names.clone(),
            selection,
            len: batch.len,
        };
        if self.output_memory.is_enabled() {
            self.charge_output(estimate_batch(&output))?;
        }
        match failure {
            Some((_, _, error)) => self.failed.defer(output, error.into()),
            None => Ok(Some(output)),
        }
    }

    fn schema(&self) -> &BatchSchema {
        &self.schema
    }
    fn close(&self) {
        self.child.close();
    }
}

/// Projects (selects) a subset of columns from a ColumnBatch.
pub(crate) struct BatchProjectOperator {
    child: Box<dyn BatchStream>,
    projection: Vec<(PathExpr, String)>,
    input_scopes: Vec<ColumnScope>,
    schema: BatchSchema,
    scope: crate::common::types::Variables,
    cached_input_names: Vec<String>,
    /// Precomputed `(source_col_index, is_last_use)` aligned with `projection`.
    cached_plan: Vec<(Option<usize>, bool)>,
    /// True when the projection is an exact identity over the input columns and names.
    cached_identity: bool,
    cache_valid: bool,
}

impl BatchProjectOperator {
    #[cfg(test)]
    pub fn new(child: Box<dyn BatchStream>, output_columns: Vec<String>) -> Self {
        Self::with_projection(
            child,
            output_columns.into_iter().map(|name| (name.clone(), name)).collect(),
        )
    }

    #[cfg(test)]
    pub fn with_projection(child: Box<dyn BatchStream>, projection: Vec<(String, String)>) -> Self {
        let path_projection = projection
            .into_iter()
            .map(|(source, output)| (PathExpr::new(vec![PathSegment::AttrName(source)]), output))
            .collect();
        Self::with_path_projection(child, path_projection)
    }

    pub(crate) fn with_path_projection(child: Box<dyn BatchStream>, projection: Vec<(PathExpr, String)>) -> Self {
        // LinkedHashMap moves overwritten output names to their last position.
        let mut unique: Vec<(PathExpr, String)> = Vec::new();
        for (source, output) in projection {
            if let Some(index) = unique.iter().position(|(_, name)| name == &output) {
                unique.remove(index);
            }
            unique.push((source, output));
        }
        let input_scopes = child.scopes().to_vec();
        let schema = BatchSchema {
            names: unique.iter().map(|(_, output)| output.clone()).collect(),
            types: unique
                .iter()
                .map(|(source, _)| {
                    resolve_column_path(&child.schema().names, &input_scopes, source)
                        .filter(|&(_, next)| next >= source.path_segments.len())
                        .map(|(i, _)| child.schema().types[i].clone())
                        .unwrap_or(ColumnType::Mixed)
                })
                .collect(),
        };
        Self {
            child,
            projection: unique,
            input_scopes,
            schema,
            scope: crate::common::types::Variables::new(),
            cached_input_names: Vec::new(),
            cached_plan: Vec::new(),
            cached_identity: false,
            cache_valid: false,
        }
    }

    pub(crate) fn with_scope(mut self, scope: crate::common::types::Variables) -> Self {
        self.scope = scope;
        self
    }

    fn refresh_plan(&mut self, names: &[String]) {
        let resolved: Vec<Option<usize>> = self
            .projection
            .iter()
            .map(|(source, _)| {
                resolve_column_path(names, &self.input_scopes, source)
                    .filter(|&(_, next)| next >= source.path_segments.len())
                    .map(|(i, _)| i)
            })
            .collect();
        self.cached_identity = resolved.len() == names.len()
            && resolved.iter().enumerate().all(|(idx, &r)| r == Some(idx))
            && names == self.schema.names.as_slice();
        self.cached_plan = resolved
            .iter()
            .enumerate()
            .map(|(index, &pos)| {
                let is_last = pos.is_none_or(|p| !resolved[index + 1..].contains(&Some(p)));
                (pos, is_last)
            })
            .collect();
        self.cached_input_names.clear();
        self.cached_input_names.extend_from_slice(names);
        self.cache_valid = true;
    }
}

impl BatchStream for BatchProjectOperator {
    fn plan_children(&self) -> Vec<crate::execution::plan_trace::PlanChild<'_>> {
        vec![crate::execution::plan_trace::PlanChild::Batch(self.child.as_ref())]
    }

    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        match self.child.next_batch()? {
            Some(batch) => {
                if !self.cache_valid || batch.names != self.cached_input_names {
                    self.refresh_plan(&batch.names);
                }
                if self.cached_identity {
                    return Ok(Some(batch));
                }
                let ColumnBatch {
                    columns,
                    selection,
                    len,
                    ..
                } = batch;
                let mut columns: Vec<Option<TypedColumn>> = columns.into_iter().map(Some).collect();
                let mut new_columns = Vec::with_capacity(self.projection.len());
                for ((source, _), &(pos, is_last)) in self.projection.iter().zip(&self.cached_plan) {
                    let column = if let Some(pos) = pos {
                        if is_last {
                            columns[pos].take().expect("last column use")
                        } else {
                            columns[pos].as_ref().expect("column still needed").clone()
                        }
                    } else {
                        let value = get_value_by_path_expr_scoped(source, 0, &self.scope, None);
                        TypedColumn::Mixed {
                            null: if matches!(value, crate::common::types::Value::Null) {
                                crate::simd::bitmap::Bitmap::all_unset(len)
                            } else {
                                crate::simd::bitmap::Bitmap::all_set(len)
                            },
                            missing: if matches!(value, crate::common::types::Value::Missing) {
                                crate::simd::bitmap::Bitmap::all_unset(len)
                            } else {
                                crate::simd::bitmap::Bitmap::all_set(len)
                            },
                            data: vec![value; len],
                        }
                    };
                    new_columns.push(column);
                }

                Ok(Some(ColumnBatch {
                    columns: new_columns,
                    names: self.schema.names.clone(),
                    selection,
                    len,
                }))
            }
            None => Ok(None),
        }
    }

    fn schema(&self) -> &BatchSchema {
        &self.schema
    }

    fn close(&self) {
        self.child.close();
    }
}

#[cfg(test)]
#[path = "batch_project_tests.rs"]
mod tests;
