//! Names the function that asked for memory.
//!
//! What a refusal leads to is decided where memory is asked for: one function spills, another one
//! waits, a third one gives up. So the tests hold a list of these functions with what each has to do.
//! A line number would be wrong with the next edit, so the function is looked up in the source that
//! this very build was made from.

use serde::{Serialize, Serializer};
use std::collections::HashMap;
use std::panic::Location;
use std::sync::LazyLock;

/// A place in the source that asked for memory.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct Site(pub(crate) &'static Location<'static>);

macro_rules! sources {
    ($($path:literal)*) => {
        [$(($path, include_str!(concat!("../", $path)))),*]
    };
}

/// The files below `src/execution` that charge `--max-memory`.
static SOURCES: &[(&str, &str)] = &sources! {
    "batch_distinct.rs"
    "batch_groupby/distinct_counts.rs"
    "batch_groupby/merge.rs"
    "batch_groupby/mod.rs"
    "batch_groupby/spill.rs"
    "batch_groupby/state.rs"
    "batch_groupby/top_n.rs"
    "batch_groupby/ungrouped_spill.rs"
    "batch_hash_join/grace_spill.rs"
    "batch_hash_join/index.rs"
    "batch_hash_join/left_build.rs"
    "batch_hash_join/table.rs"
    "batch_orderby.rs"
    "batch_project.rs"
    "columnar_top_n.rs"
    "join_build.rs"
    "parallel.rs"
    "pipeline/aggregate_sink.rs"
    "pipeline/chunked.rs"
    "pipeline/planner.rs"
    "pipeline/streaming_sink.rs"
    "pipeline/top_n_sink.rs"
    "prefix_sort.rs"
    "semi_join.rs"
    "setop_schema.rs"
    "setop_spill.rs"
    "sort_spill.rs"
    "stream/group_by.rs"
    "stream/join.rs"
    "stream/setop.rs"
};

/// Where each function of a file begins.
static FUNCTIONS: LazyLock<HashMap<&str, Vec<(u32, &str)>>> = LazyLock::new(|| {
    let functions = SOURCES.iter().map(|(path, text)| {
        let begins = (1..).zip(text.lines()).filter_map(|(line, text)| {
            let (before, after) = text.split_once("fn ")?;
            let is_item = before
                .split_whitespace()
                .all(|word| word.starts_with("pub") || word == "const");
            let name = after
                .split(|letter: char| !letter.is_alphanumeric() && letter != '_')
                .next()?;
            (is_item && !name.is_empty()).then_some((line, name))
        });
        (*path, begins.collect())
    });
    functions.collect()
});

impl Site {
    /// `file::function`, or the line if the file is not in the list.
    pub(crate) fn name(&self) -> String {
        let file = self.0.file().replace('\\', "/");
        let path = file.split_once("execution/").map_or(file.as_str(), |(_, path)| path);
        let function = FUNCTIONS
            .get(path)
            .and_then(|begins| begins.iter().rev().find(|(line, _)| *line <= self.0.line()));
        match function {
            Some((_, name)) => format!("{}::{name}", path.trim_end_matches(".rs")),
            None => format!("{path}:{}", self.0.line()),
        }
    }
}

impl Serialize for Site {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.name())
    }
}
