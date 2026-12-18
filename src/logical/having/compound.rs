//! Rewrite grouped/aggregate `SELECT` lists whose output shape does not match the natural
//! `GroupBy` layout into an inner `GroupBy` plus a post-`HAVING` projection `Map`.

use super::{
    aggregate_call_parts, canonical_aggregate, check_no_nested_aggregates, column, has_aggregate, item_name,
    reserved_names,
};
use crate::common::{last_occurrence_indices, unnamed_column};
use crate::functions::FunctionRegistry;
use crate::logical::expr_match::{GroupKeyInfo, TableScope, expr_is_deterministic, find_group_key, root, with_root};
use crate::logical::order_by::single_name;
use crate::logical::parser::{ParseError, ParseResult, path_name};
use crate::syntax::ast::{self, Expression, PathExpr, PathSegment, SelectExpression};
use hashbrown::{HashMap, HashSet};

/// One output expression to evaluate in a post-`GroupBy`/`HAVING` `Map` when `SELECT`
/// contains compound aggregate expressions (e.g. `round(avg(lat), 2)`, `sum(err) * 100.0 / count(*)`).
pub(in crate::logical) struct PostSelectItem {
    pub expr: Expression,
    pub name: String,
    /// The expression as the query writes it.
    pub(super) source: Expression,
    /// When the user wrote a bare pass-through `GROUP BY` key column, retain its name path
    /// so `ORDER BY` resolves it identically to a bare grouped query.
    pub passthrough_key: Option<String>,
}

pub(in crate::logical) struct CompoundSelectRewrite {
    /// The GROUP BY keys, with the names that their columns have in the inner `GroupBy`.
    pub(super) keys: Vec<GroupKeyInfo>,
    pub items: Vec<PostSelectItem>,
    /// Output column names produced by the inner `GroupBy` (keys + aggregates + `group_as`).
    pub inner_names: Vec<String>,
}

impl CompoundSelectRewrite {
    /// The columns that a row holds: a repeated name is its last column.
    pub(super) fn columns(&self) -> impl Iterator<Item = &PostSelectItem> {
        let indices = last_occurrence_indices(&self.items, |item| &item.name);
        indices.into_iter().map(|index| &self.items[index])
    }

    /// The column at `position` if a later one takes its name, so that the rows do not hold it.
    pub(super) fn replaced_column_at(&self, position: &Expression) -> Option<&PostSelectItem> {
        let Expression::Value(ast::Value::Integral(position)) = position else {
            return None;
        };
        let index = usize::try_from(*position).ok()?.checked_sub(1)?;
        let (item, later) = self.items.get(index..)?.split_first()?;
        later.iter().any(|later| later.name == item.name).then_some(item)
    }

    /// The column that returns `key` unchanged, together with the column name holding it.
    /// When `preserved_slots` is `Some`, every positional `SELECT` item survives in its own slot
    /// instead of earlier duplicate names being overwritten.
    pub(super) fn column_of_preserving<'a>(
        &'a self,
        key: &GroupKeyInfo,
        preserved_slots: Option<&'a [String]>,
    ) -> Option<(&'a PostSelectItem, &'a str)> {
        if let Some(slots) = preserved_slots {
            return self
                .items
                .iter()
                .zip(slots.iter())
                .find(|(item, _)| item.passthrough_key.as_ref() == Some(&key.key_name))
                .map(|(item, slot)| (item, slot.as_str()));
        }
        self.columns()
            .find(|item| item.passthrough_key.as_ref() == Some(&key.key_name))
            .map(|item| (item, item.name.as_str()))
    }

    /// The column that returns `key` unchanged.
    #[cfg(test)]
    #[allow(dead_code)]
    pub(super) fn column_of(&self, key: &GroupKeyInfo) -> Option<&PostSelectItem> {
        self.column_of_preserving(key, None).map(|(item, _)| item)
    }
}

struct CompoundBinder<'a> {
    keys: &'a [GroupKeyInfo],
    scope: &'a TableScope,
    registry: &'a FunctionRegistry,
    group_as: Option<&'a str>,
    group_as_added: bool,
    agg_bindings: Vec<(Expression, String)>,
    preferred_agg_aliases: HashMap<String, Option<String>>,
    reserved: HashSet<String>,
    inner_select: Vec<SelectExpression>,
}

impl CompoundBinder<'_> {
    /// Where the grouping holds `expr`. A key also goes by its `SELECT` alias or unambiguous
    /// PartiQL path name, as `u` does in `SELECT upper(s) AS u, u || '!' ... GROUP BY upper(s)`.
    fn find_key(&self, expr: &Expression) -> Option<PathExpr> {
        if let Some((_, path)) = find_group_key(expr, self.keys, self.scope) {
            return Some(path);
        }
        let Expression::Column(path) = expr else {
            return None;
        };
        let name = root(path, &self.scope.tables)?;
        if let Some(key) = self.keys.iter().find(|key| key.select_alias.as_deref() == Some(name)) {
            return Some(with_root(path, &key.key_name));
        }
        let mut raw_matches = self.keys.iter().filter(|key| key.raw_name.as_deref() == Some(name));
        let key = raw_matches.next()?;
        raw_matches.next().is_none().then(|| with_root(path, &key.key_name))
    }

    fn alloc_agg_name(&mut self, preferred: Option<&str>) -> String {
        if let Some(alias) = preferred {
            if !self.reserved.contains(alias) {
                self.reserved.insert(alias.to_string());
                return alias.to_string();
            }
        }
        let mut idx = self.agg_bindings.len() + 1;
        loop {
            let candidate = format!("__logq_agg_{idx}");
            if self.reserved.insert(candidate.clone()) {
                return candidate;
            }
            idx += 1;
        }
    }

    fn rewrite_expr(&mut self, expr: Expression, top_alias: Option<&str>) -> ParseResult<Expression> {
        if aggregate_call_parts(&expr).is_some() {
            check_no_nested_aggregates(&expr)?;
            let canonical = canonical_aggregate(&expr);
            let existing = expr_is_deterministic(&expr, self.registry)
                .then(|| self.agg_bindings.iter().find(|(c, _)| c == &canonical))
                .flatten();
            let name = if let Some((_, existing)) = existing {
                existing.clone()
            } else {
                let preferred = top_alias.and_then(|a| self.preferred_agg_aliases.get(a).and_then(|v| v.clone()));
                let name = self.alloc_agg_name(preferred.as_deref());
                self.agg_bindings.push((canonical, name.clone()));
                self.inner_select
                    .push(SelectExpression::Expression(Box::new(expr), Some(name.clone())));
                name
            };
            return Ok(column(&name));
        }

        if let Some(key) = self.find_key(&expr) {
            return Ok(Expression::Column(key));
        }

        if let Some(ga) = self.group_as {
            if let Expression::Column(ref path) = expr {
                let matches_ga = matches!(
                    path.path_segments.first(),
                    Some(PathSegment::AttrName(v) | PathSegment::ArrayIndex(v, _)) if v == ga
                );
                if matches_ga {
                    if !self.group_as_added {
                        self.group_as_added = true;
                        self.inner_select
                            .push(SelectExpression::Expression(Box::new(column(ga)), Some(ga.to_string())));
                    }
                    return Ok(expr);
                }
            }
        }

        match expr {
            Expression::Column(_) => Err(ParseError::GroupByFieldsMismatch),
            other => other.try_map_children(|child| self.rewrite_expr(child, None)),
        }
    }
}

/// Detect and rewrite grouped/aggregate `SELECT` lists whose output shape does not match the
/// natural `GroupBy` layout (compound expressions like `round(avg(lat), 2)`, aggregates before
/// group keys like `SELECT count(*) AS c, k ... GROUP BY k`, repeated group keys like
/// `SELECT k AS k0, k AS k1 ... GROUP BY k`, omitted group keys, or two columns with one name) into
/// an inner `GroupBy` plus a post-`HAVING` `Map` in exact `SELECT` column order.
///
/// Returns `Ok(None)` when the `SELECT` list already matches the natural `GroupBy` output
/// (`group_keys[0..K]` in order with matching names, followed only by bare aggregates / `GROUP AS`),
/// leaving zero-overhead plans unchanged.
pub(in crate::logical) fn rewrite_compound_select(
    query: &mut ast::SelectStatement,
    natural_keys: &[GroupKeyInfo],
    scope: &TableScope,
    registry: &FunctionRegistry,
) -> ParseResult<Option<CompoundSelectRewrite>> {
    let ast::SelectClause::SelectExpressions(ref select_exprs) = query.select_clause else {
        return Ok(None);
    };
    let has_group_by = query.group_by_exprs_opt.is_some();
    let any_agg = select_exprs
        .iter()
        .any(|se| matches!(se, SelectExpression::Expression(e, _) if has_aggregate(e)));
    if !has_group_by && !any_agg {
        return Ok(None);
    }

    let mut group_keys = natural_keys.to_vec();
    let group_as = query
        .group_by_exprs_opt
        .as_ref()
        .and_then(|gb| gb.group_as_clause.as_deref());
    let ast::SelectClause::SelectExpressions(ref select_exprs) = query.select_clause else {
        unreachable!()
    };

    let has_star = select_exprs.iter().any(|se| matches!(se, SelectExpression::Star));
    if has_star {
        return Ok(None);
    }
    let matches_natural_groupby = if select_exprs.len() < group_keys.len() {
        false
    } else {
        // HAVING and ORDER BY read the columns of the grouping by name, and DISTINCT compares them.
        let key_names = group_keys.iter().map(|key| key.key_name.as_str());
        let other_names = select_exprs[group_keys.len()..].iter().filter_map(item_name);
        let mut seen: HashSet<&str> = HashSet::new();
        let names_unique = key_names.chain(other_names).all(|name| seen.insert(name));
        let prefix_matches = group_keys.iter().zip(select_exprs.iter()).all(|(key, se)| {
            let SelectExpression::Expression(expr, _) = se else {
                return false;
            };
            if aggregate_call_parts(expr).is_some() || has_aggregate(expr) {
                return false;
            }
            // Only explicit `GROUP BY ... AS` aliases and unambiguous non-multi-table raw paths
            // may be written as bare column names; in a multi-table JOIN, bare `x` must not match
            // `GROUP BY t.x` via `key.key_name`.
            let bare_matches_key = key
                .as_name
                .as_deref()
                .or(key.raw_name.as_deref())
                .is_some_and(|name| **expr == column(name));
            (**expr == key.effective_expr || bare_matches_key)
                && item_name(se).unwrap_or(key.key_name.as_str()) == key.key_name
        });
        let suffix_matches = select_exprs[group_keys.len()..].iter().all(|se| {
            let SelectExpression::Expression(expr, _) = se else {
                return false;
            };
            if aggregate_call_parts(expr).is_some() {
                return true;
            }
            if let Some(ga) = group_as {
                if matches!(
                    expr.as_ref(),
                    Expression::Column(path)
                        if matches!(path.path_segments.as_slice(), [PathSegment::AttrName(v)] if v == ga)
                ) {
                    return true;
                }
            }
            false
        });
        names_unique && prefix_matches && suffix_matches
    };

    if matches_natural_groupby {
        return Ok(None);
    }

    // Prefer the raw column name on the inner `GroupBy` when unaliased in `GROUP BY`.
    for key in &mut group_keys {
        if let Some(ref raw) = key.raw_name {
            key.key_name = raw.clone();
        }
    }

    let mut reserved = reserved_names(query);
    // Ensure distinct internal key names if two GROUP BY keys collide in name.
    let mut seen_key_names: HashSet<String> = HashSet::new();
    for key in &mut group_keys {
        if !seen_key_names.insert(key.key_name.clone()) {
            let mut idx = 1usize;
            let unique = loop {
                let candidate = format!("__logq_gk_{idx}");
                if reserved.insert(candidate.clone()) && seen_key_names.insert(candidate.clone()) {
                    break candidate;
                }
                idx += 1;
            };
            key.key_name = unique;
        } else {
            reserved.insert(key.key_name.clone());
        }
    }
    if let Some(ga) = group_as {
        reserved.insert(ga.to_string());
    }

    // An aggregate keeps its alias in the grouping if nothing else has that name, so that ORDER BY
    // finds it among the output columns.
    let mut name_counts: HashMap<String, usize> = HashMap::new();
    let key_names = group_keys.iter().map(|key| key.key_name.as_str());
    let item_names = select_exprs.iter().filter_map(item_name);
    for name in key_names.chain(group_as).chain(item_names) {
        *name_counts.entry(name.to_string()).or_default() += 1;
    }
    let mut preferred_agg_aliases: HashMap<String, Option<String>> = HashMap::new();
    for se in select_exprs {
        if let SelectExpression::Expression(expr, Some(alias)) = se {
            if aggregate_call_parts(expr).is_some() && name_counts.get(alias) == Some(&1) {
                // Allow reusing this user alias as the inner aggregate output name.
                reserved.remove(alias);
                preferred_agg_aliases.insert(alias.clone(), Some(alias.clone()));
            }
        }
    }

    let mut inner_select: Vec<SelectExpression> = group_keys
        .iter()
        .map(|key| SelectExpression::Expression(Box::new(key.effective_expr.clone()), Some(key.key_name.clone())))
        .collect();

    let group_as_owned = group_as.map(str::to_string);
    let orig_select = select_exprs.clone();

    // Freeze the resolved GROUP BY expressions + names onto `query.group_by_exprs_opt` so
    // `resolve_group_by_keys` sees the exact same keys and names.
    if let Some(gb) = query.group_by_exprs_opt.as_mut() {
        for (r, key) in gb.exprs.iter_mut().zip(group_keys.iter()) {
            r.column_expr = key.effective_expr.clone();
            r.as_clause = Some(key.key_name.clone());
        }
    }

    let mut binder = CompoundBinder {
        keys: &group_keys,
        scope,
        registry,
        group_as: group_as_owned.as_deref(),
        group_as_added: false,
        agg_bindings: Vec::new(),
        preferred_agg_aliases,
        reserved,
        inner_select: std::mem::take(&mut inner_select),
    };

    let mut items = Vec::with_capacity(orig_select.len());
    for (pos, se) in orig_select.into_iter().enumerate() {
        let SelectExpression::Expression(expr, alias_opt) = se else {
            unreachable!("checked no Star above");
        };
        let key = binder.find_key(&expr);
        let passthrough_key = key.as_ref().and_then(single_name).map(str::to_string);
        let mut keys = group_keys.iter();
        let key = keys.find(|key| Some(&key.key_name) == passthrough_key.as_ref());
        // Never the name of the key's column in the grouping, because that one can be private.
        let final_name = alias_opt
            .clone()
            .or_else(|| key.and_then(|key| key.as_name.clone()))
            .or_else(|| path_name(&expr).map(str::to_string))
            .unwrap_or_else(|| unnamed_column(pos));
        let source = (*expr).clone();
        let post_expr = binder.rewrite_expr(*expr, alias_opt.as_deref())?;
        items.push(PostSelectItem {
            expr: post_expr,
            name: final_name,
            source,
            passthrough_key,
        });
    }

    let inner_names: Vec<String> = binder
        .inner_select
        .iter()
        .filter_map(|se| match se {
            SelectExpression::Expression(_, Some(name)) => Some(name.clone()),
            _ => None,
        })
        .collect();

    query.select_clause = ast::SelectClause::SelectExpressions(binder.inner_select);

    Ok(Some(CompoundSelectRewrite {
        keys: group_keys,
        items,
        inner_names,
    }))
}
