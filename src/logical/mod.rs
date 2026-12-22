//! Logical planning: from the AST to a plan tree, and from the plan to executable nodes.

mod aggregate_input;
mod binding;
mod expr_match;
mod optimizer;
pub mod parser;
pub(crate) mod pushdowns;
pub mod types;
