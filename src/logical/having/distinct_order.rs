//! Rewrite `ORDER BY` expressions under `SELECT DISTINCT` and `GROUP BY` so sort keys read from
//! returned columns or hidden projections rather than shadowed or unavailable inputs.

use super::compound::CompoundSelectRewrite;
use super::{aggregate_call_parts, column, has_aggregate, item_name, reserved_names, visit};
use crate::common::last_occurrence_indices;
use crate::functions::FunctionRegistry;
use crate::logical::expr_match::{
    GroupKeyInfo, TableScope, expr_is_deterministic, find_group_key, root, same_expression, with_prefix_path, with_root,
};
use crate::logical::order_by::{self, single_name};
use crate::logical::parser::{ParseError, ParseResult, array_constructor_names, path_name, qualified_star_prefix};
use crate::syntax::ast::{self, Expression, PathExpr, PathSegment, SelectExpression};
use hashbrown::{HashMap, HashSet};

fn expr_references_column_outside_agg(expr: &Expression, target: &str) -> bool {
    if aggregate_call_parts(expr).is_some() {
        return false;
    }
    if let Expression::Column(path) = expr {
        if matches!(
            path.path_segments.first(),
            Some(PathSegment::AttrName(name) | PathSegment::ArrayIndex(name, _)) if name == target
        ) {
            return true;
        }
    }
    let mut found = false;
    expr.for_each_child(|child| {
        if !found && expr_references_column_outside_agg(child, target) {
            found = true;
        }
    });
    found
}

/// Whether an ORDER BY term is the name of one of the output columns, which SQL looks at before the
/// input's columns.
fn is_output_name<'a>(term: &Expression, mut names: impl Iterator<Item = &'a str>) -> bool {
    match term {
        Expression::Column(path) => single_name(path).is_some_and(|term| names.any(|name| name == term)),
        _ => false,
    }
}

/// The output columns guaranteed to hold the expression written for them, together with the
/// logical output names visible to bare `ORDER BY <name>` terms.
///
/// When `preserved_slots` is `Some` (a set-operation right branch with duplicate aliases preserved
/// in distinct physical slots), every positional column is kept under its physical slot name.
/// Otherwise, columns before the last `*` / `t.*` are skipped and duplicate names keep their last
/// column.
fn written_columns<'a>(
    select: &'a ast::SelectClause,
    preserved_slots: Option<&[String]>,
) -> (Vec<(String, &'a Expression)>, Vec<String>) {
    let columns: Vec<(String, &'a Expression)> = match select {
        ast::SelectClause::SelectExpressions(items) => {
            let after_star = items
                .iter()
                .rposition(|item| matches!(item, SelectExpression::Star) || qualified_star_prefix(item).is_some())
                .map_or(0, |star| star + 1);
            items[after_star..]
                .iter()
                .filter_map(|item| match item {
                    SelectExpression::Expression(expr, _) => Some((item_name(item)?.to_string(), expr.as_ref())),
                    SelectExpression::Star => None,
                })
                .collect()
        }
        ast::SelectClause::ValueConstructor(ast::ValueConstructor::Expression(expr)) => {
            vec![(path_name(expr).unwrap_or("_value").to_string(), expr)]
        }
        ast::SelectClause::ValueConstructor(ast::ValueConstructor::TupleConstructor(tuple)) => tuple
            .key_values
            .iter()
            .map(|(name, expr)| (name.clone(), expr))
            .collect(),
        ast::SelectClause::ValueConstructor(ast::ValueConstructor::ArrayConstructor(array)) => {
            array_constructor_names(&array.values)
                .into_iter()
                .zip(&array.values)
                .collect()
        }
    };
    if let Some(slots) = preserved_slots {
        if slots.len() == columns.len() {
            let logical = columns.iter().map(|(name, _)| name.clone()).collect();
            let bound = slots
                .iter()
                .zip(columns)
                .map(|(slot, (_, expr))| (slot.clone(), expr))
                .collect();
            return (bound, logical);
        }
    }
    let last = last_occurrence_indices(&columns, |(name, _)| name);
    let kept: Vec<(String, &'a Expression)> = last.into_iter().map(|index| columns[index].clone()).collect();
    let logical = kept.iter().map(|(name, _)| name.clone()).collect();
    (kept, logical)
}

/// Points the sort keys of SELECT DISTINCT at the columns that it returns.
struct DistinctBinder<'a> {
    /// The output columns, each with the physical slot/column name that holds it and the
    /// expression written for it.
    columns: Vec<(String, &'a Expression)>,
    scope: &'a TableScope,
    registry: &'a FunctionRegistry,
    /// The grouping below, if there is one.
    compound: Option<&'a CompoundSelectRewrite>,
    /// Distinct physical slot names when a set-operation right branch preserves duplicate aliases.
    preserved_slots: Option<&'a [String]>,
}

impl DistinctBinder<'_> {
    fn bind(&self, expr: Expression) -> ParseResult<Expression> {
        if matches!(expr, Expression::Value(_)) {
            return Ok(expr);
        }
        if expr_is_deterministic(&expr, self.registry) {
            if let Some((name, _)) = self
                .columns
                .iter()
                .find(|(_, selected)| same_expression(&expr, selected, self.scope))
            {
                return Ok(column(name));
            }
        }
        if let Some(compound) = self.compound {
            if aggregate_call_parts(&expr).is_some() {
                return Err(ParseError::OrderByNotInDistinct(describe(&expr)));
            }
            if let Some((key, path)) = find_group_key(&expr, &compound.keys, self.scope) {
                return match compound.column_of_preserving(key, self.preserved_slots) {
                    Some((_, slot_name)) if single_name(&path).is_some() => Ok(column(slot_name)),
                    // `order_by.rs` resolves a path into a key that is returned.
                    Some((_, slot_name)) => {
                        if let Expression::Column(held) = &key.effective_expr {
                            if let Some(rewritten) = with_prefix_path(&path, held) {
                                return Ok(Expression::Column(rewritten));
                            }
                        }
                        Ok(Expression::Column(with_root(&path, slot_name)))
                    }
                    None => Err(ParseError::OrderByKeyNotInDistinct(describe(&expr))),
                };
            }
        }
        expr.try_map_children(|child| self.bind(child))
    }
}

/// What an error calls `expr`: an aggregate by its call, anything else by its first column.
fn describe(expr: &Expression) -> String {
    if let Some((name, args)) = aggregate_call_parts(expr) {
        let argument = match args {
            [SelectExpression::Star] => "*".to_string(),
            [SelectExpression::Expression(argument, _)] => match argument.as_ref() {
                Expression::Column(path) => order_by::display(path),
                _ => "...".to_string(),
            },
            _ => "...".to_string(),
        };
        let distinct = if matches!(expr, Expression::DistinctFuncCall(..)) {
            "distinct "
        } else {
            ""
        };
        return format!("{name}({distinct}{argument})");
    }
    let mut first = None;
    visit(expr, &mut |expr| {
        if let Expression::Column(path) = expr {
            first.get_or_insert_with(|| order_by::display(path));
        }
    });
    first.unwrap_or_default()
}

/// Rewrite the expressions of the SELECT DISTINCT list in ORDER BY, alone or inside larger ones, into
/// the columns that return them. Only the returned rows are left after DISTINCT, and one row can stand
/// for many groups, so a key or an aggregate that is not returned is an error. `order_by.rs` resolves
/// the columns that are left.
///
/// Rows that hold every GROUP BY key are distinct already (`dedup_groups_of_returned_keys`). There
/// DISTINCT is dropped, and ORDER BY can use whatever a group has.
pub(in crate::logical) fn rewrite_distinct_order(
    query: &mut ast::SelectStatement,
    compound: Option<&CompoundSelectRewrite>,
    scope: &TableScope,
    registry: &FunctionRegistry,
    preserved_slots: Option<&[String]>,
) -> ParseResult<()> {
    let returns_every_key = match (compound, &query.select_clause) {
        (Some(compound), _) => compound
            .keys
            .iter()
            .all(|key| compound.column_of_preserving(key, preserved_slots).is_some()),
        // Without a projection above it, a grouping returns its keys.
        (None, ast::SelectClause::SelectExpressions(items)) => {
            let is_aggregate =
                |item: &SelectExpression| matches!(item, SelectExpression::Expression(expr, _) if has_aggregate(expr));
            query.group_by_exprs_opt.is_some() || items.iter().any(is_aggregate)
        }
        (None, ast::SelectClause::ValueConstructor(_)) => false,
    };
    if returns_every_key {
        query.distinct = false;
        return Ok(());
    }
    let Some(order) = &query.order_by_expr_opt else {
        return Ok(());
    };
    let (columns, logical_names): (Vec<(String, &Expression)>, Vec<String>) = match compound {
        Some(compound) => match preserved_slots {
            Some(slots) if slots.len() == compound.items.len() => (
                slots
                    .iter()
                    .zip(compound.items.iter())
                    .map(|(slot, item)| (slot.clone(), &item.source))
                    .collect(),
                compound.items.iter().map(|item| item.name.clone()).collect(),
            ),
            _ => {
                let cols: Vec<(String, &Expression)> = compound
                    .columns()
                    .map(|item| (item.name.clone(), &item.source))
                    .collect();
                let logical = cols.iter().map(|(name, _)| name.clone()).collect();
                (cols, logical)
            }
        },
        None => written_columns(&query.select_clause, preserved_slots),
    };
    if columns.is_empty() && compound.is_none() {
        return Ok(());
    }
    let binder = DistinctBinder {
        columns,
        scope,
        registry,
        compound,
        preserved_slots,
    };
    let mut order = order.clone();
    for term in &mut order.ordering_terms {
        if !is_output_name(&term.expr, logical_names.iter().map(String::as_str)) {
            let expr = std::mem::replace(&mut term.expr, Expression::Value(ast::Value::Null));
            term.expr = binder.bind(expr)?;
        }
    }
    query.order_by_expr_opt = Some(order);
    Ok(())
}

/// What ORDER BY reads while an output column has its name: a GROUP BY key, or a column of the SELECT
/// list that a later one replaces. The projection above the grouping computes it as `name`.
pub(in crate::logical) struct HiddenOrderColumn {
    pub expr: Expression,
    pub name: String,
}

/// Rewrite every expression in ORDER BY that GROUP BY names, alone or inside a larger one, into the
/// column that holds the key: under `SELECT upper(s) AS u ... GROUP BY upper(s)`, `upper(s) || 'x'`
/// becomes `u || 'x'`. Above the grouping the columns inside such an expression are gone, and an
/// output column can have the name of one. A position becomes the column that stands there if a later
/// one takes its name. Returns the columns that ORDER BY reads under names of their own.
///
/// Must run before [`super::rewrite`] replaces aggregates by their output names, because such a name can
/// be a key's column too: `SELECT k AS x, sum(v) AS k ... GROUP BY k ORDER BY sum(v) + length(k)`.
///
/// `order_by.rs` resolves what is left: the names of output columns and paths into a key. Under
/// SELECT DISTINCT nothing is left to do: [`rewrite_distinct_order`] has bound the keys.
pub(in crate::logical) fn rewrite_order_group_keys(
    query: &mut ast::SelectStatement,
    compound: Option<&CompoundSelectRewrite>,
    natural_keys: &[GroupKeyInfo],
    scope: &TableScope,
) -> Vec<HiddenOrderColumn> {
    /// `find` returns the column that ORDER BY reads a GROUP BY expression from.
    fn bind(expr: Expression, find: &mut impl FnMut(&Expression) -> Option<Expression>) -> Expression {
        // The arguments of an aggregate are evaluated on input rows, not on groups.
        if matches!(expr, Expression::Value(_)) || aggregate_call_parts(&expr).is_some() {
            return expr;
        }
        find(&expr).unwrap_or_else(|| expr.map_children(|child| bind(child, find)))
    }

    let (Some(_), Some(order), ast::SelectClause::SelectExpressions(selected), false) = (
        &query.group_by_exprs_opt,
        &query.order_by_expr_opt,
        &query.select_clause,
        query.distinct,
    ) else {
        return Vec::new();
    };
    let mut order = order.clone();
    let group_keys = compound.map_or(natural_keys, |compound| compound.keys.as_slice());

    // The output columns, each with the key that it returns unchanged. A repeated name is its last
    // column.
    let columns: Vec<(&str, Option<&str>)> = match compound {
        Some(compound) => compound
            .columns()
            .map(|item| (item.name.as_str(), item.passthrough_key.as_deref()))
            .collect(),
        // The grouping returns its keys, then what else is selected.
        None => {
            let keys = group_keys.iter().map(|key| key.key_name.as_str());
            let names = selected.iter().filter_map(item_name);
            keys.map(|name| (name, Some(name)))
                .chain(names.map(|name| (name, None)))
                .collect()
        }
    };

    // Where ORDER BY reads each key: `Some(name)` when already available on the row, or allocated
    // on demand as a hidden column otherwise.
    let mut reserved = reserved_names(query);
    reserved.extend(columns.iter().map(|(name, _)| name.to_string()));
    let mut hidden: Vec<HiddenOrderColumn> = Vec::new();
    let mut hidden_keys: HashMap<String, String> = HashMap::new();
    let mut visible_keys: HashMap<&str, String> = HashMap::new();
    for key in group_keys {
        let key_name = key.key_name.as_str();
        if let Some((name, _)) = columns.iter().find(|(_, returned)| *returned == Some(key_name)) {
            visible_keys.insert(key_name, name.to_string());
        } else if compound.is_none() && columns.iter().all(|(name, _)| *name != key_name) {
            visible_keys.insert(key_name, key_name.to_string());
        }
    }
    let alloc_hidden =
        |expr: Expression, reserved: &mut HashSet<String>, hidden: &mut Vec<HiddenOrderColumn>| -> String {
            let mut numbered = (1..).map(|index| format!("__logq_order_key_{index}"));
            let name = numbered
                .find(|name| reserved.insert(name.clone()))
                .expect("an unused name");
            hidden.push(HiddenOrderColumn {
                expr,
                name: name.clone(),
            });
            name
        };

    for term in &mut order.ordering_terms {
        if let Some(replaced) = compound.and_then(|compound| compound.replaced_column_at(&term.expr)) {
            term.expr = column(&alloc_hidden(replaced.expr.clone(), &mut reserved, &mut hidden));
        } else if !is_output_name(&term.expr, columns.iter().map(|(name, _)| *name)) {
            let expr = std::mem::replace(&mut term.expr, Expression::Value(ast::Value::Null));
            let mut find = |expr: &Expression| {
                let rewrite_key_path = |key: &GroupKeyInfo,
                                        path: &PathExpr,
                                        reserved: &mut HashSet<String>,
                                        hidden: &mut Vec<HiddenOrderColumn>,
                                        hidden_keys: &mut HashMap<String, String>|
                 -> Option<Expression> {
                    if let Some(read_as) = visible_keys.get(key.key_name.as_str()) {
                        if single_name(path).is_some() {
                            return Some(Expression::Column(with_root(path, read_as)));
                        }
                        // Keep a nested path into a returned column-path key in terms of the key's
                        // column path so `order_by::resolve_with_aliases` resolves `o.p` -> `z.p`
                        // while still rejecting user-written `z.p` when `z` aliases `o`.
                        if let Expression::Column(held) = &key.effective_expr {
                            if let Some(rewritten) = with_prefix_path(path, held) {
                                return Some(Expression::Column(rewritten));
                            }
                        }
                        return Some(Expression::Column(with_root(path, read_as)));
                    }
                    let hidden_name = hidden_keys
                        .entry(key.key_name.clone())
                        .or_insert_with(|| alloc_hidden(column(&key.key_name), reserved, hidden));
                    Some(Expression::Column(with_root(path, hidden_name)))
                };
                if let Some((key, path)) = find_group_key(expr, group_keys, scope) {
                    return rewrite_key_path(key, &path, &mut reserved, &mut hidden, &mut hidden_keys);
                }
                // `GROUP BY o.p` calls its key `p` when unambiguous and not shadowed by an output column.
                let Expression::Column(path) = expr else {
                    return None;
                };
                let name = root(path, &scope.tables)?;
                if columns.iter().any(|(col, _)| *col == name) {
                    return None;
                }
                let mut raw_matches = group_keys.iter().filter(|key| key.raw_name.as_deref() == Some(name));
                let key = raw_matches.next()?;
                raw_matches
                    .next()
                    .is_none()
                    .then(|| rewrite_key_path(key, path, &mut reserved, &mut hidden, &mut hidden_keys))?
            };
            term.expr = bind(expr, &mut find);
        }
    }
    hidden.retain(|column| {
        let mut terms = order.ordering_terms.iter();
        terms.any(|term| expr_references_column_outside_agg(&term.expr, &column.name))
    });
    query.order_by_expr_opt = Some(order);
    hidden
}

#[cfg(test)]
mod tests {
    use super::super::compound::rewrite_compound_select;
    use super::*;
    use crate::logical::expr_match::resolve_ast_group_keys;

    fn select(query: &str) -> ast::SelectStatement {
        let (rest, query) = crate::syntax::parser::query(query).unwrap();
        assert!(rest.trim().is_empty());
        let ast::Query::Select(query) = crate::syntax::desugar::desugar_query(query) else {
            unreachable!()
        };
        *query
    }

    /// The output column `id` is not the key `id`: ORDER BY reads the key by the name it is returned
    /// under, or else by a private one, which DISTINCT leaves no room for. It reads a column by such a
    /// name too if a later column takes its own.
    #[test]
    fn order_by_reads_what_another_column_takes_the_name_of() {
        for (selected, order, expected, hidden) in [
            (
                "id + 1 as id, count(*) as n",
                "0 - id",
                "0 - __logq_order_key_1",
                &["id"][..],
            ),
            ("id + 1 as id, count(*) as n, id as x", "0 - id", "0 - x", &[]),
            ("id as x, count(*) as id", "0 - id", "0 - x", &[]),
            ("id + 1 as id, count(*) as n", "id, n * 2", "id, n * 2", &[]),
            ("distinct id + 1 as id, count(*) as n", "0 - id", "0 - id", &[]),
            // The rows hold only the second column `n`.
            (
                "count(*) as n, max(v) as n",
                "1, 2",
                "__logq_order_key_1, 2",
                &["__logq_agg_1"],
            ),
        ] {
            let mut query = select(&format!("select {selected} from it group by id order by {order}"));
            let scope = TableScope::from_query(&query);
            let keys = resolve_ast_group_keys(&query, &scope, None, has_aggregate);
            let registry = crate::functions::register_all().unwrap();
            let compound = rewrite_compound_select(&mut query, &keys, &scope, &registry).unwrap();
            let columns = rewrite_order_group_keys(&mut query, compound.as_ref(), &keys, &scope);
            let expected = select(&format!("select n from it order by {expected}"));
            assert_eq!(
                query.order_by_expr_opt, expected.order_by_expr_opt,
                "{selected}: {order}"
            );
            let columns: Vec<_> = columns.into_iter().map(|column| column.expr).collect();
            let hidden: Vec<_> = hidden.iter().map(|name| column(name)).collect();
            assert_eq!(columns, hidden, "{selected}: {order}");
        }
    }
}
