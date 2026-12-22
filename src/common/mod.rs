//! Types shared by every layer of the engine.

pub mod position;
pub mod types;

/// The name of an output column that the query does not name: `_N`, its position counted from 1
/// (the SELECT list gets these names in `logical/parser/select_names.rs`).
pub(crate) fn unnamed_column(position: usize) -> String {
    format!("_{}", position + 1)
}

/// A LIMIT or OFFSET as a number of rows in memory. One that does not fit exceeds any input.
pub(crate) fn row_count(count: u64) -> usize {
    usize::try_from(count).unwrap_or(usize::MAX)
}

/// Return the indices of the last occurrence of each distinct key in `items`, preserving the
/// relative order of those last occurrences in $O(N)$ time (matching `Record` / `LinkedHashMap`
/// duplicate-column overwrite semantics).
pub(crate) fn last_occurrence_indices<'a, T>(items: &'a [T], key: impl Fn(&'a T) -> &'a str) -> Vec<usize> {
    let mut seen = hashbrown::HashSet::with_capacity(items.len());
    let mut indices: Vec<usize> = (0..items.len())
        .rev()
        .filter(|&idx| seen.insert(key(&items[idx])))
        .collect();
    indices.reverse();
    indices
}

/// Deduplicate column names in last-occurrence order, matching `LinkedHashMap::insert` and
/// `Record` duplicate-column overwrite semantics.
pub(crate) fn dedup_last_occurrence(cols: Vec<String>) -> Vec<String> {
    let mut seen = hashbrown::HashSet::with_capacity(cols.len());
    let mut kept: Vec<String> = cols.into_iter().rev().filter(|c| seen.insert(c.clone())).collect();
    kept.reverse();
    kept
}

/// Combine the statically known single-column arities of a `UNION` node's two branches: any branch
/// known to differ from 1 surfaces its violating width, two 1-column branches yield `Some(1)`, and
/// otherwise arity remains runtime-checked (`None`).
pub(crate) fn union_single_column_arity(left: Option<usize>, right: Option<usize>) -> Option<usize> {
    match (left, right) {
        (Some(l), _) if l != 1 => Some(l),
        (_, Some(r)) if r != 1 => Some(r),
        (Some(1), Some(1)) => Some(1),
        _ => None,
    }
}
