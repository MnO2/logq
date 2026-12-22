//! Plans one query with chosen pushdown rules and runs it as the program does. For the differential
//! tests of `scripts/optimizer_error_fuzz.py`, through `examples/optimizer_rules.rs`.

use super::{AppResult, OnError, OutputMode, RunOptions, parse_query_input, plan_query_with, print_plan, write_result};
use crate::common::types::{DataSourceRegistry, empty_variables};
use crate::execution::{self, plan_trace::render_physical_plan};
use crate::functions::{self, FunctionRegistry};
use crate::logical::pushdowns::Pushdowns;
pub use crate::logical::pushdowns::{Outcome, Rule, RuleEvent, RuleMask};
use std::sync::Arc;

/// A query planned with the rules of a mask, and what these rules did.
pub struct Planned {
    query: String,
    registry: Arc<FunctionRegistry>,
    #[cfg(test)]
    logical: crate::logical::types::Node,
    physical: Box<execution::types::Node>,
    pub events: Vec<RuleEvent>,
}

impl Planned {
    pub fn new(query: &str, sources: DataSourceRegistry, mask: RuleMask) -> AppResult<Self> {
        let syntax = parse_query_input(query)?;
        let registry = Arc::new(functions::register_all()?);
        let pushdowns = Pushdowns::with_mask(mask);
        let logical = plan_query_with(query, syntax, sources, registry.clone(), &pushdowns)?;
        Ok(Planned {
            query: query.to_owned(),
            registry,
            #[cfg(test)]
            logical: logical.clone(),
            physical: logical.physical(),
            events: pushdowns.events(),
        })
    }

    /// The tree that `logq explain` prints.
    pub fn plan(&self) -> Vec<String> {
        render_physical_plan(&self.physical, &empty_variables())
    }

    /// What `logq explain` prints.
    pub fn explain(&self, threads: usize) -> AppResult<()> {
        print_plan(&self.physical, threads, None)
    }

    /// What `logq query --output ndjson` prints.
    pub fn run(self, threads: usize) -> AppResult<()> {
        let options = RunOptions {
            output_mode: OutputMode::Ndjson,
            threads,
            max_memory: None,
            csv_header: false,
            on_error: OnError::Fail,
        };
        write_result(&self.query, &self.physical, self.registry, options).map(|_| ())
    }
}

#[cfg(test)]
#[path = "optimizer_probe_tests.rs"]
mod tests;
