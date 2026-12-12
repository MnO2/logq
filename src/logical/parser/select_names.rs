//! Output names of the SELECT items a query does not name.

use super::qualified_star_prefix;
use crate::common::unnamed_column;
use crate::syntax::ast::{Expression, PathSegment, SelectClause, SelectExpression, SelectStatement};
use hashbrown::HashSet;

/// The name an expression gives itself: a path ending in an attribute is called like it.
fn path_name(expression: &Expression) -> Option<&str> {
    match expression {
        Expression::Column(path) => match path.path_segments.last() {
            Some(PathSegment::AttrName(name)) => Some(name),
            _ => None,
        },
        _ => None,
    }
}

/// Name every SELECT item that has no name of its own by its position in the list, counted
/// from 1: `SELECT id + 1, count(*)` returns `_1` and `_2`.
///
/// This runs before any clause is planned, so GROUP BY, HAVING, ORDER BY and every pipeline see
/// one name per item, whatever computes it, and no two unnamed items share one. A name the query
/// writes is never taken: beside `AS _2`, an unnamed second item is `__2`. Left alone are stars,
/// paths that end in an attribute, and an expression that GROUP BY names (`GROUP BY e AS k`).
pub(super) fn name_select_items(query: &mut SelectStatement) {
    let SelectClause::SelectExpressions(items) = &mut query.select_clause else {
        return;
    };
    let group_by = query.group_by_exprs_opt.as_ref();
    let keys = group_by.map_or(&[][..], |group_by| group_by.exprs.as_slice());
    let mut taken: HashSet<String> = keys.iter().filter_map(|key| key.as_clause.clone()).collect();
    taken.extend(group_by.and_then(|group_by| group_by.group_as_clause.clone()));
    for item in items.iter() {
        if let SelectExpression::Expression(expression, alias) = item {
            taken.extend(alias.as_deref().or_else(|| path_name(expression)).map(str::to_string));
        }
    }
    for (position, item) in items.iter_mut().enumerate() {
        if qualified_star_prefix(item).is_some() {
            continue;
        }
        let SelectExpression::Expression(expression, alias @ None) = item else {
            continue;
        };
        let named_by_key = keys
            .iter()
            .any(|key| key.as_clause.is_some() && key.column_expr == **expression);
        if path_name(expression).is_some() || named_by_key {
            continue;
        }
        let mut name = unnamed_column(position);
        while !taken.insert(name.clone()) {
            name.insert(0, '_');
        }
        *alias = Some(name);
    }
}
