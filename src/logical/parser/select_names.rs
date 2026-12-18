//! Output names of the SELECT items a query does not name.

use super::qualified_star_prefix;
use crate::common::unnamed_column;
use crate::logical::expr_match::{TableScope, same_expression};
use crate::syntax::ast::{Expression, PathSegment, SelectClause, SelectExpression, SelectStatement};
use hashbrown::HashSet;

/// The name an expression gives itself: a path ending in an attribute is called like it.
pub(in crate::logical) fn path_name(expression: &Expression) -> Option<&str> {
    match expression {
        Expression::Column(path) => match path.path_segments.last() {
            Some(PathSegment::AttrName(name)) => Some(name),
            _ => None,
        },
        _ => None,
    }
}

fn allocate_unnamed(position: usize, taken: &mut HashSet<String>) -> String {
    let mut name = unnamed_column(position);
    while !taken.insert(name.clone()) {
        name.insert(0, '_');
    }
    name
}

/// Assign collision-free output names to `SELECT VALUE [...]` elements.
///
/// Elements ending in an attribute name keep that name (preserving explicit duplicate-name
/// last-occurrence-wins semantics such as `SELECT VALUE [x, x]`), while unnamed expressions take
/// 1-based `_N` prefixed with extra `_` whenever already taken by an explicit path name or an
/// earlier unnamed element (e.g. `SELECT VALUE [id + 1, _1]` -> `["__1", "_1"]`).
pub(in crate::logical) fn array_constructor_names(values: &[Expression]) -> Vec<String> {
    let mut taken: HashSet<String> = values.iter().filter_map(path_name).map(str::to_string).collect();
    values
        .iter()
        .enumerate()
        .map(|(position, expr)| match path_name(expr) {
            Some(name) => name.to_string(),
            None => allocate_unnamed(position, &mut taken),
        })
        .collect()
}

/// Name every SELECT item that has no name of its own by its position in the list, counted
/// from 1: `SELECT id + 1, count(*)` returns `_1` and `_2`.
///
/// This runs before any clause is planned, so GROUP BY, HAVING, ORDER BY and every pipeline see
/// one name per item, whatever computes it, and no two unnamed items share one. A name the query
/// writes is never taken: beside `AS _2`, an unnamed second item is `__2`. Left alone are stars,
/// paths that end in an attribute, and the first item that selects an expression GROUP BY names
/// (`GROUP BY e AS k`), which is called like the key.
pub(super) fn name_select_items(query: &mut SelectStatement, scope: &TableScope) {
    let SelectClause::SelectExpressions(items) = &mut query.select_clause else {
        return;
    };
    let group_by = query.group_by_exprs_opt.as_ref();
    let keys = group_by.map_or(&[][..], |group_by| group_by.exprs.as_slice());
    let mut selected: HashSet<String> = items
        .iter()
        .filter_map(|item| match item {
            SelectExpression::Expression(expression, alias) => alias.as_deref().or_else(|| path_name(expression)),
            SelectExpression::Star => None,
        })
        .map(str::to_string)
        .collect();
    let mut taken = selected.clone();
    taken.extend(keys.iter().filter_map(|key| key.as_clause.clone()));
    taken.extend(group_by.and_then(|group_by| group_by.group_as_clause.clone()));
    for (position, item) in items.iter_mut().enumerate() {
        if qualified_star_prefix(item).is_some() {
            continue;
        }
        let SelectExpression::Expression(expression, alias @ None) = item else {
            continue;
        };
        let key_name = keys
            .iter()
            .filter(|key| same_expression(&key.column_expr, expression, scope))
            .find_map(|key| key.as_clause.as_ref());
        if path_name(expression).is_some() || key_name.is_some_and(|name| selected.insert(name.clone())) {
            continue;
        }
        *alias = Some(allocate_unnamed(position, &mut taken));
    }
}
