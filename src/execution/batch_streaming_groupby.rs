//! GROUP BY over `time_bucket` keys for the fixed log formats: buckets are computed once per
//! row and grouped with the shared hash aggregator, without assuming sorted timestamps.

// Raw log formats do not establish an ordering contract for a query. Compute
// time buckets once per row, then use the shared hash aggregator so repeated,
// unsorted, and NULL/MISSING-separated buckets remain one logical group.
use crate::common::position::Position;
use std::sync::Arc;

use crate::common::types::{Value, Variables};
use crate::execution::batch::{
    BatchSchema, BatchStream, BatchToRowAdapter, ColumnBatch, ColumnType, DeferredError, TypedColumn,
};
use crate::execution::batch_groupby::BatchGroupByOperator;
use crate::execution::memory::MemoryTracker;
use crate::execution::types::{ExpressionError, ExpressionResult, NamedAggregate, StreamError, StreamResult};
use crate::functions::FunctionRegistry;
use crate::functions::datetime::{CompiledTimeBucket, parse_timestamp_str};
use crate::simd::bitmap::Bitmap;
use crate::syntax::ast::{PathExpr, PathSegment};

pub(crate) struct BatchStreamingGroupByOperator {
    grouped: BatchGroupByOperator,
}

impl BatchStreamingGroupByOperator {
    /// The query writes the `time_bucket` call at `position`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        input: Box<dyn BatchStream>,
        timestamp_column: String,
        bucket_interval: String,
        bucket_alias: String,
        position: Position,
        aggregates: Vec<NamedAggregate>,
        variables: Variables,
        registry: Arc<FunctionRegistry>,
    ) -> Self {
        let mut schema = input.schema().clone();
        schema.names.push(bucket_alias.clone());
        schema.types.push(ColumnType::Mixed);
        let projection = TimeBucketProjection {
            input,
            timestamp_column,
            interval: bucket_interval,
            alias: bucket_alias.clone(),
            position,
            compiled: None,
            schema,
            variables: variables.clone(),
            failed: DeferredError::default(),
        };
        Self {
            grouped: BatchGroupByOperator::new(
                Box::new(projection),
                vec![PathExpr::new(vec![PathSegment::AttrName(bucket_alias)])],
                aggregates,
                variables,
                registry,
            ),
        }
    }

    pub(crate) fn with_memory_tracker(mut self, memory: MemoryTracker) -> Self {
        self.grouped = self.grouped.with_memory_tracker(memory);
        self
    }

    #[cfg(test)]
    pub(crate) fn compute_bucket(
        timestamp: &Value,
        interval: &str,
        registry: &Arc<FunctionRegistry>,
    ) -> StreamResult<Value> {
        registry
            .call("time_bucket", &[Value::String(interval.into()), timestamp.clone()])
            .map_err(StreamError::Expression)
    }
}

impl BatchStream for BatchStreamingGroupByOperator {
    fn plan_children(&self) -> Vec<crate::execution::plan_trace::PlanChild<'_>> {
        vec![crate::execution::plan_trace::PlanChild::Batch(&self.grouped)]
    }

    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        self.grouped.next_batch()
    }
    fn schema(&self) -> &BatchSchema {
        self.grouped.schema()
    }
    fn close(&self) {
        self.grouped.close();
    }
}

/// Preserve the source columns for aggregate extraction, appending the computed
/// bucket as the last column so an alias shadows an existing source name just
/// as the row projection's map insertion does. A row whose bucket fails ends the
/// batch: the rows before it are grouped first, then its error is raised.
struct TimeBucketProjection {
    input: Box<dyn BatchStream>,
    timestamp_column: String,
    interval: String,
    alias: String,
    position: Position,
    compiled: Option<CompiledTimeBucket>,
    schema: BatchSchema,
    variables: Variables,
    failed: DeferredError,
}

impl TimeBucketProjection {
    fn bucket(&mut self, timestamp: &Value) -> StreamResult<Value> {
        self.evaluate_bucket(timestamp).map_err(|error| {
            let interval = Value::String(self.interval.as_str().into());
            let error = error.in_call("time_bucket", &[interval, timestamp.clone()]);
            StreamError::Expression(error.at(self.position))
        })
    }

    fn evaluate_bucket(&mut self, timestamp: &Value) -> ExpressionResult<Value> {
        // A timestamp, or timestamp text (ALB's `request_creation_time`), read as the
        // `time_bucket` function reads it: text first, then the interval.
        let timestamp = match timestamp {
            Value::Null => return Ok(Value::Null),
            Value::Missing => return Ok(Value::Missing),
            Value::DateTime(timestamp) => *timestamp,
            Value::String(text) => parse_timestamp_str(text)?,
            _ => return Err(ExpressionError::InvalidArguments),
        };
        // Scalar null propagation never evaluates an invalid interval
        // for NULL/MISSING timestamps, or on an empty input stream.
        if self.compiled.is_none() {
            self.compiled = Some(CompiledTimeBucket::parse(&self.interval)?);
        }
        Ok(Value::DateTime(self.compiled.as_ref().unwrap().apply(&timestamp)?))
    }
}

impl BatchStream for TimeBucketProjection {
    fn plan_children(&self) -> Vec<crate::execution::plan_trace::PlanChild<'_>> {
        vec![crate::execution::plan_trace::PlanChild::Batch(self.input.as_ref())]
    }

    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        self.failed.raise()?;
        let Some(mut batch) = self.input.next_batch()? else {
            return Ok(None);
        };
        let timestamp_index = batch.names.iter().rposition(|name| name == &self.timestamp_column);
        let mut data = Vec::with_capacity(batch.len);
        let mut null = Bitmap::all_set(batch.len);
        let mut missing = Bitmap::all_set(batch.len);
        let mut failure = None;
        for row in 0..batch.len {
            if failure.is_some() || !batch.selection.is_active(row, batch.len) {
                data.push(Value::Missing);
                missing.unset(row);
                continue;
            }
            let value = match timestamp_index {
                Some(index) => BatchToRowAdapter::extract_value(&batch.columns[index], row),
                None => self
                    .variables
                    .get(&self.timestamp_column)
                    .cloned()
                    .unwrap_or(Value::Missing),
            };
            let bucket = match self.bucket(&value) {
                Ok(bucket) => bucket,
                Err(error) => {
                    failure = Some((row, error));
                    data.push(Value::Missing);
                    missing.unset(row);
                    continue;
                }
            };
            match bucket {
                Value::Null => null.unset(row),
                Value::Missing => missing.unset(row),
                _ => {}
            }
            data.push(bucket);
        }
        batch.columns.push(TypedColumn::Mixed { data, null, missing });
        batch.names.push(self.alias.clone());
        match failure {
            Some((row, error)) => {
                batch.selection = batch.selection.before(row, batch.len);
                self.failed.defer(batch, error)
            }
            None => Ok(Some(batch)),
        }
    }
    fn schema(&self) -> &BatchSchema {
        &self.schema
    }
    fn close(&self) {
        self.input.close();
    }
}

#[cfg(test)]
#[path = "batch_streaming_groupby_tests.rs"]
mod tests;
