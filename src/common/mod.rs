//! Types shared by every layer of the engine.

pub mod types;

/// The name of an output column that the query does not name: `_N`, its position counted from 1
/// (the SELECT list gets these names in `logical/parser/select_names.rs`).
pub(crate) fn unnamed_column(position: usize) -> String {
    format!("_{}", position + 1)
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
