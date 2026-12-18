//! Resolve ORDER BY keys against the output of a query block.
//!
//! `OrderBy` sorts the rows its child produces, which are the projected (or grouped) output
//! rows. SQL also lets a key name an input column that the SELECT list does not produce under
//! that name (`SELECT id FROM t ORDER BY v`, `SELECT v AS w … ORDER BY v`, `ORDER BY n.x`). Such
//! a key is projected as a hidden column next to the SELECT list, the sort uses the hidden
//! column, and a final projection keeps the visible columns (`Logq.runQuery_orderInput`).
//!
//! The scoping follows SQL (DuckDB and PostgreSQL agree): a single name is an output column when
//! the query has one by that name, and any other key is an input expression. Two kinds of input
//! keys are read from the output instead, which gives the same value and also works for
//! `SELECT DISTINCT` and grouped queries: a key equal to a selected path (or GROUP BY key), and
//! a path that starts with a column selected under its own name (`SELECT n … ORDER BY n.x`).
//! Expressions that GROUP BY names read their keys already (`having::rewrite_order_group_keys`).

use super::types::{Expression, Named};
use crate::syntax::ast::{PathExpr, PathSegment};

/// One output column of a query block, in output order.
pub(super) struct OutputColumn {
    pub(super) name: String,
    /// The input path the column passes through unchanged, if it is a bare path.
    pub(super) path: Option<PathExpr>,
    /// The full logical expression that produces this output column (when non-aggregate).
    pub(super) expr: Option<Expression>,
}

impl OutputColumn {
    pub(super) fn new(name: String, expression: &Expression) -> Self {
        let path = match expression {
            Expression::Variable(path) => Some(path.clone()),
            _ => None,
        };
        OutputColumn {
            name,
            path,
            expr: Some(expression.clone()),
        }
    }
}

/// Where an ORDER BY key is evaluated.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum OrderKey {
    /// On the output row, by this path.
    Output(PathExpr),
    /// On the input row: the key is no output column.
    Input,
}

/// The output column that a row holds under `name`: a repeated name keeps its last column.
fn column<'a>(columns: &'a [OutputColumn], name: &str) -> Option<&'a OutputColumn> {
    columns.iter().rev().find(|column| column.name == name)
}

/// The name that a path is, if it is one name.
pub(super) fn single_name(path: &PathExpr) -> Option<&str> {
    match path.path_segments.as_slice() {
        [PathSegment::AttrName(name)] => Some(name),
        _ => None,
    }
}

fn output_path(name: &str) -> PathExpr {
    PathExpr::new(vec![PathSegment::AttrName(name.to_string())])
}

pub(super) fn resolve_with_aliases(
    columns: &[OutputColumn],
    key: &PathExpr,
    table_aliases: &hashbrown::HashSet<String>,
    bare_table: Option<&str>,
) -> OrderKey {
    resolve_with_slots(columns, key, table_aliases, bare_table, None)
}

/// Resolve an `ORDER BY` path against `columns`, mapping output references to pairwise-distinct
/// physical `slot_names` (1-to-1 with `columns`) when a set-operation branch preserves duplicate
/// aliases across `DISTINCT` / `ORDER BY` / `LIMIT`.
/// Precomputed `name -> last_position` index over an `OutputColumn` slice, avoiding repeated
/// $O(N)$ `rposition` scans when resolving `ORDER BY` keys over wide `SELECT` lists.
pub(super) struct ColumnIndex<'a> {
    last_pos: hashbrown::HashMap<&'a str, usize>,
}

impl<'a> ColumnIndex<'a> {
    pub(super) fn new(columns: &'a [OutputColumn]) -> Self {
        let mut last_pos = hashbrown::HashMap::with_capacity(columns.len());
        for (idx, col) in columns.iter().enumerate() {
            last_pos.insert(col.name.as_str(), idx);
        }
        Self { last_pos }
    }

    #[inline]
    pub(super) fn last(&self, name: &str) -> Option<usize> {
        self.last_pos.get(name).copied()
    }
}

pub(super) fn resolve_with_slots(
    columns: &[OutputColumn],
    key: &PathExpr,
    table_aliases: &hashbrown::HashSet<String>,
    bare_table: Option<&str>,
    slot_names: Option<&[String]>,
) -> OrderKey {
    let index = ColumnIndex::new(columns);
    resolve_with_index(columns, &index, key, table_aliases, bare_table, slot_names)
}

pub(super) fn resolve_with_index(
    columns: &[OutputColumn],
    index: &ColumnIndex<'_>,
    key: &PathExpr,
    table_aliases: &hashbrown::HashSet<String>,
    bare_table: Option<&str>,
    slot_names: Option<&[String]>,
) -> OrderKey {
    let slots = slot_names.filter(|s| s.len() == columns.len());
    let slot_name = |idx: usize| -> &str { slots.map_or(columns[idx].name.as_str(), |s| s[idx].as_str()) };

    if let Some(name) = single_name(key) {
        if let Some(idx) = index.last(name) {
            return OrderKey::Output(output_path(slot_name(idx)));
        }
    }
    let key_stripped = super::expr_match::strip_bare_table(key, bare_table);
    let selected = columns.iter().enumerate().rev().find(|(position, candidate)| {
        candidate
            .path
            .as_ref()
            .is_some_and(|path| super::expr_match::strip_bare_table(path, bare_table) == key_stripped)
            && (slots.is_some() || index.last(&candidate.name) == Some(*position))
    });
    if let Some((position, _)) = selected {
        return OrderKey::Output(output_path(slot_name(position)));
    }
    let nested = columns.iter().enumerate().rev().find_map(|(position, candidate)| {
        if slots.is_none() && index.last(&candidate.name) != Some(position) {
            return None;
        }
        let held = candidate.path.as_ref()?;
        super::expr_match::read_from_scoped(slot_name(position), held, key, bare_table)
    });
    if let Some(rewritten) = nested {
        return OrderKey::Output(rewritten);
    }
    if let Some(PathSegment::AttrName(first) | PathSegment::ArrayIndex(first, _)) = key.path_segments.first() {
        if let Some(idx) = index.last(first) {
            let col = &columns[idx];
            let is_table_qualifier = key.path_segments.len() > 1
                && matches!(key.path_segments.first(), Some(PathSegment::AttrName(_)))
                && table_aliases.contains(first);
            if !is_table_qualifier && (col.path.as_ref().and_then(single_name) == Some(first) || col.path.is_none()) {
                let rewritten = match slots {
                    Some(slots) => super::expr_match::with_root(key, &slots[idx]),
                    None => key.clone(),
                };
                return OrderKey::Output(rewritten);
            }
        }
    }
    OrderKey::Input
}

#[cfg(test)]
pub(super) fn resolve(columns: &[OutputColumn], key: &PathExpr) -> OrderKey {
    resolve_with_aliases(columns, key, &hashbrown::HashSet::new(), None)
}

/// Find an output column whose defining expression equals `expr`. When `slot_names` is `Some`,
/// earlier columns overwritten by duplicate logical names remain reachable via their distinct slot.
pub(super) fn resolve_expression_with_index(
    columns: &[OutputColumn],
    index: &ColumnIndex<'_>,
    expr: &Expression,
    slot_names: Option<&[String]>,
) -> Option<PathExpr> {
    let slots = slot_names.filter(|s| s.len() == columns.len());
    columns
        .iter()
        .enumerate()
        .rev()
        .find(|(position, candidate)| {
            candidate.expr.as_ref() == Some(expr) && (slots.is_some() || index.last(&candidate.name) == Some(*position))
        })
        .map(|(position, selected)| {
            let name = slots.map_or(selected.name.as_str(), |s| s[position].as_str());
            output_path(name)
        })
}

/// The name of the `index`-th hidden sort column, distinct from every output name and `extra`.
pub(super) fn hidden_name_with_prefix(
    columns: &[OutputColumn],
    extra: &[String],
    prefix: &str,
    index: usize,
) -> String {
    let mut name = format!("{prefix}{index}");
    while column(columns, &name).is_some() || extra.iter().any(|e| e == &name) {
        name.insert(0, '_');
    }
    name
}

/// The name of the `index`-th hidden sort column, distinct from every output name.
#[cfg(test)]
pub(super) fn hidden_name(columns: &[OutputColumn], index: usize) -> String {
    hidden_name_with_prefix(columns, &[], "__order_", index)
}

/// The projection that keeps the output columns of a row that also holds hidden sort columns:
/// each name once, at the position of its last column, as the SELECT list writes it.
pub(super) fn visible(columns: &[OutputColumn]) -> Vec<Named> {
    crate::common::last_occurrence_indices(columns, |c| c.name.as_str())
        .into_iter()
        .map(|idx| {
            let name = &columns[idx].name;
            Named::Expression(Expression::Variable(output_path(name)), Some(name.clone()))
        })
        .collect()
}

/// A key as the query wrote it, for error messages.
pub(super) fn display(path: &PathExpr) -> String {
    let mut text = String::new();
    for (position, segment) in path.path_segments.iter().enumerate() {
        match segment {
            PathSegment::AttrName(name) | PathSegment::ArrayIndex(name, _) => {
                if position > 0 && !name.is_empty() {
                    text.push('.');
                }
                text.push_str(name);
                if let PathSegment::ArrayIndex(_, index) = segment {
                    text.push_str(&format!("[{index}]"));
                }
            }
            PathSegment::Wildcard => text.push_str("[*]"),
            PathSegment::WildcardAttr => text.push_str(".*"),
            PathSegment::Hidden(name) => text.push_str(&format!("hidden({name})")),
        }
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    fn path(text: &str) -> PathExpr {
        PathExpr::new(
            text.split('.')
                .map(|name| PathSegment::AttrName(name.to_string()))
                .collect(),
        )
    }

    fn columns(list: &[(&str, Option<&str>)]) -> Vec<OutputColumn> {
        list.iter()
            .map(|(name, source)| OutputColumn {
                name: name.to_string(),
                path: source.map(path),
                expr: source.map(|s| Expression::Variable(path(s))),
            })
            .collect()
    }

    #[test]
    fn single_names_are_output_columns_first() {
        // SELECT v AS id, id AS v … ORDER BY v
        let columns = columns(&[("id", Some("v")), ("v", Some("id"))]);
        assert_eq!(resolve(&columns, &path("v")), OrderKey::Output(path("v")));
    }

    #[test]
    fn selected_paths_are_read_from_their_output_column() {
        // SELECT id, n.x … ORDER BY n.x; SELECT k AS kk … GROUP BY k ORDER BY k
        let selected = columns(&[("id", Some("id")), ("x", Some("n.x"))]);
        assert_eq!(resolve(&selected, &path("n.x")), OrderKey::Output(path("x")));
        let renamed = columns(&[("kk", Some("k")), ("c", None)]);
        assert_eq!(resolve(&renamed, &path("k")), OrderKey::Output(path("kk")));
        // SELECT v AS x, id AS x … ORDER BY v: the row's `x` is `id`.
        let repeated = columns(&[("x", Some("v")), ("x", Some("id"))]);
        assert_eq!(resolve(&repeated, &path("v")), OrderKey::Input);
    }

    #[test]
    fn paths_into_a_column_selected_under_its_name_are_read_from_the_output() {
        let columns = columns(&[("n", Some("n")), ("w", Some("m"))]);
        assert_eq!(resolve(&columns, &path("n.x")), OrderKey::Output(path("n.x")));
        // `w` is not the input's `w`.
        assert_eq!(resolve(&columns, &path("w.x")), OrderKey::Input);
    }

    #[test]
    fn other_keys_are_input_expressions() {
        // SELECT id, m AS n … ORDER BY n.x sorts by the input's `n.x`.
        let columns = columns(&[("id", Some("id")), ("n", Some("m"))]);
        assert_eq!(resolve(&columns, &path("n.x")), OrderKey::Input);
        assert_eq!(resolve(&columns, &path("v")), OrderKey::Input);
    }

    #[test]
    fn hidden_names_avoid_output_names() {
        let columns = columns(&[("__order_0", None), ("___order_0", None)]);
        assert_eq!(hidden_name(&columns, 0), "____order_0");
        assert_eq!(hidden_name(&columns, 1), "__order_1");
    }

    #[test]
    fn the_visible_projection_keeps_each_name_at_its_last_position() {
        let columns = columns(&[("x", Some("id")), ("k", Some("k")), ("x", Some("v"))]);
        let names: Vec<_> = visible(&columns)
            .into_iter()
            .map(|named| match named {
                Named::Expression(_, Some(name)) => name,
                _ => unreachable!(),
            })
            .collect();
        assert_eq!(names, ["k", "x"]);
    }

    #[test]
    fn keys_display_as_written() {
        let key = PathExpr::new(vec![
            PathSegment::AttrName("a".into()),
            PathSegment::ArrayIndex("b".into(), 2),
            PathSegment::AttrName("c".into()),
        ]);
        assert_eq!(display(&key), "a.b[2].c");
    }

    #[test]
    fn resolve_with_slots_distinguishes_duplicate_aliases_and_preserves_last_name() {
        let cols = columns(&[("a", Some("o")), ("a", Some("y"))]);
        let slots = vec!["__logq_setop_slot_0".to_string(), "__logq_setop_slot_1".to_string()];
        let empty = hashbrown::HashSet::new();
        // Bare duplicate alias resolves to the last column's slot.
        assert_eq!(
            resolve_with_slots(&cols, &path("a"), &empty, None, Some(&slots)),
            OrderKey::Output(path("__logq_setop_slot_1"))
        );
        // Input path of the overwritten earlier column resolves to its preserved slot.
        assert_eq!(
            resolve_with_slots(&cols, &path("o"), &empty, None, Some(&slots)),
            OrderKey::Output(path("__logq_setop_slot_0"))
        );
        // Nested path into the overwritten earlier column also resolves through its slot.
        assert_eq!(
            resolve_with_slots(&cols, &path("o.p"), &empty, None, Some(&slots)),
            OrderKey::Output(path("__logq_setop_slot_0.p"))
        );
    }
}
