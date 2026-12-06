//! `explain --analyze`: the tree of operators a query actually ran.
//!
//! Every [`BatchStream`] and [`RecordStream`] describes itself ([`BatchStream::describe`],
//! by default its type name) and lists the streams it reads ([`BatchStream::plan_children`]).
//! The tree is read from the streams the query was executed with, after execution, so it
//! cannot disagree with what ran — unlike the plain `explain`, which predicts the pipeline
//! without reading input.

use crate::execution::batch::BatchStream;
use crate::execution::stream::RecordStream;

/// A stream an operator reads: a batch stream or a row stream.
pub enum PlanChild<'a> {
    Batch(&'a dyn BatchStream),
    Row(&'a dyn RecordStream),
}

/// The type name without module paths or generic arguments
/// (`logq::execution::batch_filter::BatchFilterOperator` → `BatchFilterOperator`).
pub(crate) fn short_type_name(full: &str) -> String {
    let base = full.split('<').next().unwrap_or(full);
    base.rsplit("::").next().unwrap_or(base).to_string()
}

/// One line per operator, children indented under their parent, each line prefixed with the
/// pipeline it runs on (`batch` or `row`).
pub(crate) fn render(root: PlanChild<'_>) -> Vec<String> {
    let mut lines = Vec::new();
    walk(root, "", "", &mut lines);
    lines
}

fn walk(node: PlanChild<'_>, first: &str, rest: &str, lines: &mut Vec<String>) {
    let (kind, text, children) = match node {
        PlanChild::Batch(stream) => ("batch", stream.describe(), stream.plan_children()),
        PlanChild::Row(stream) => ("row", stream.describe(), stream.plan_children()),
    };
    lines.push(format!("{first}{kind} {text}"));
    let count = children.len();
    for (index, child) in children.into_iter().enumerate() {
        let last = index + 1 == count;
        let (branch, indent) = if last { ("└─ ", "   ") } else { ("├─ ", "│  ") };
        walk(child, &format!("{rest}{branch}"), &format!("{rest}{indent}"), lines);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn short_type_names_drop_paths_and_generics() {
        assert_eq!(
            short_type_name("logq::execution::batch_filter::BatchFilterOperator"),
            "BatchFilterOperator"
        );
        assert_eq!(short_type_name("a::b::Wrapper<c::d::Inner>"), "Wrapper");
        assert_eq!(short_type_name("Plain"), "Plain");
    }
}
