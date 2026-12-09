//! Physical plan nodes, expression and predicate evaluation, and aggregate state.
//!
//! The module is split by concern; every item keeps its path `crate::execution::types::…`.
//!
//! * `expression`: `Expression::expression_value_impl` and `Formula::evaluate_impl` are the
//!   reference scalar semantics (`Form.eval` in `lean/Logq/Formula.lean`);
//!   `Relation::compare_ref` compares values, Int and Float exactly.
//! * `node`: the plan `Node` and the options of stream construction.
//! * `pipeline_choice`, `batch_paths`, `batch_build`, `row_build`: the `impl Node`
//!   that chooses the batch or row pipeline for each subtree and builds the executable
//!   stream (`Node::get_with_memory_limit`).
//! * `aggregate`, `accumulator`: aggregate calls and their state;
//!   `AccumulatorState` holds COUNT/SUM/AVG/MIN/MAX/… state.

mod accumulator;
mod aggregate;
mod batch_build;
mod batch_paths;
mod error;
mod expression;
mod node;
mod pipeline_choice;
mod row_build;
mod stdin_spool;

pub(crate) use accumulator::*;
pub use aggregate::*;
pub use error::*;
pub(crate) use expression::EvalEnv;
pub use expression::*;
pub use node::*;
pub(crate) use row_build::*;

#[cfg(test)]
mod accumulator_tests;
#[cfg(test)]
mod tests;
