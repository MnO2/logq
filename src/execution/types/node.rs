//! Physical plan nodes and the options that are threaded through stream construction.

use super::*;
use crate::common;
use crate::common::types::{DataSource, Variables};
use crate::execution::batch::{BatchStream, BatchToRowAdapter};
use crate::execution::field_analysis::JsonProjection;
use crate::execution::stream::RecordStream;
use crate::syntax::ast::PathExpr;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogicalJoinType {
    Inner,
    Left,
    Right,
    Full,
}

#[derive(Debug, Clone, PartialEq, Eq)]
// Public only so feature-gated external benchmarks can construct plans.
#[allow(private_interfaces)]
pub enum Node {
    DataSource(DataSource, Vec<common::types::Binding>),
    Filter(Box<Node>, Box<Formula>),
    Map(Vec<Named>, Box<Node>),
    GroupBy(Vec<PathExpr>, Vec<NamedAggregate>, Box<Node>),
    Limit(u64, Box<Node>),
    Offset(u64, Box<Node>),
    OrderBy(Vec<PathExpr>, Vec<Ordering>, Box<Node>),
    Distinct(Box<Node>),
    CrossJoin(Box<Node>, Box<Node>),
    LeftJoin(Box<Node>, Box<Node>, Box<Formula>),
    RightJoin(Box<Node>, Box<Node>, Box<Formula>),
    FullJoin(Box<Node>, Box<Node>, Box<Formula>),
    HashJoin {
        left: Box<Node>,
        right: Box<Node>,
        equi_keys: Vec<(PathExpr, PathExpr)>,
        residual: Option<Box<Formula>>,
        join_type: LogicalJoinType,
    },
    Union(Box<Node>, Box<Node>, common::types::SetOpAlignment),
    Intersect(Box<Node>, Box<Node>, bool, common::types::SetOpAlignment),
    Except(Box<Node>, Box<Node>, bool, common::types::SetOpAlignment),
    Alias(String, bool, bool, Box<Node>),
    Unnest {
        path: PathExpr,
        alias: String,
        idx_name: Option<String>,
        left_outer: bool,
        condition: Option<Box<Formula>>,
        source: Box<Node>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchFallback {
    pub node: &'static str,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExecutionPipeline {
    Batch,
    Row(BatchFallback),
}

/// Preserve the selected execution representation until the output boundary.
pub(crate) enum ExecutionStream {
    Rows(Box<dyn RecordStream>),
    Batches(Box<dyn BatchStream>),
    /// The rows of a `SELECT *` as batches whose last column is each row's line; the record
    /// is decoded from it where the row is written (`star_scan`).
    StarLines(Box<dyn BatchStream>),
}

impl ExecutionStream {
    pub(crate) fn into_rows(self) -> Box<dyn RecordStream> {
        match self {
            Self::Rows(rows) => rows,
            Self::Batches(batches) => Box::new(BatchToRowAdapter::new(batches)),
            Self::StarLines(batches) => Box::new(crate::execution::star_scan::StarRecordStream::new(batches)),
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) struct BatchOptions<'a> {
    pub(crate) threads: usize,
    pub(crate) json_fields: Option<&'a JsonProjection>,
    pub(crate) scoped_projections: Option<&'a crate::execution::field_analysis::ScopedProjections>,
    pub(crate) memory: &'a crate::execution::memory::MemoryTracker,
    /// Whether the hash joins at and below the node may build on their left input.
    pub(crate) join_build: crate::execution::join_build::JoinBuild,
    pub(crate) error_tracker: &'a crate::execution::datasource::ErrorTracker,
}

/// Shared planning context passed through parallel pipeline planning and batch stream builders.
#[derive(Clone, Copy)]
pub(crate) struct BatchPlanCtx<'a> {
    pub(crate) variables: &'a Variables,
    pub(crate) registry: &'a std::sync::Arc<crate::functions::FunctionRegistry>,
    /// Required fixed-format field indices. `Some(&[])` means zero fields are needed
    /// (e.g., `COUNT(*)`); `None` means dynamic format or unspecified (read all fields).
    pub(crate) required_fields: Option<&'a [usize]>,
    pub(crate) options: BatchOptions<'a>,
}

impl<'a> BatchPlanCtx<'a> {
    pub(crate) fn with_options(self, options: BatchOptions<'a>) -> Self {
        Self { options, ..self }
    }
}

/// `ORDER BY … LIMIT k` runs per-task bounded heaps only up to this `k`. Each in-flight task
/// retains up to `k` rows (plus the queued candidate batches), so a huge LIMIT would multiply
/// retained rows by the worker count where the single consumer heap retains `k` in all; above
/// the cap the consumer-side heap alone runs, as before.
pub(crate) const PARALLEL_TOP_N_MAX_LIMIT: usize = 16_384;
