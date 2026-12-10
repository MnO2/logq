//! Unified morsel-driven parallel push pipeline engine (`Source -> [WorkerOp]* -> Sink`).
//!
//! Replaces ad-hoc per-operator parallel builders with composable dynamic work-stealing
//! streaming, worker-local aggregation/distinct, and worker-local bounded top-N pipelines.

pub(crate) mod aggregate_sink;
mod cardinality_tail;
pub(crate) mod chunked;
pub(crate) mod operators;
pub(crate) mod planner;
pub(crate) mod sinks;
pub(crate) mod source;
pub(crate) mod streaming_sink;
pub(crate) mod top_n_sink;
