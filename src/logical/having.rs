//! Bind the aggregates and GROUP BY expressions of HAVING and ORDER BY to GroupBy outputs before
//! ordinary expression planning.

use super::order_by::single_name;
use super::parser::{ParseError, ParseResult, is_aggregate_name};
use super::types;
use crate::common::{last_occurrence_indices, unnamed_column};
use crate::syntax::ast::{self, Expression, PathExpr, PathSegment, SelectExpression};
use hashbrown::{HashMap, HashSet};

fn visit(expression: &Expression, visitor: &mut impl FnMut(&Expression)) {
    visitor(expression);
    expression.for_each_child(|child| visit(child, visitor));
}

fn reserve_path(path: &PathExpr, reserved: &mut HashSet<String>) {
    for segment in &path.path_segments {
        if let PathSegment::AttrName(name) | PathSegment::ArrayIndex(name, _) = segment {
            reserved.insert(name.clone());
        }
    }
}

fn reserve_expression(expression: &Expression, reserved: &mut HashSet<String>) {
    visit(expression, &mut |expression| match expression {
        Expression::Column(path) => reserve_path(path, reserved),
        Expression::FuncCall(_, args, within) => {
            for arg in args {
                if let SelectExpression::Expression(_, Some(alias)) = arg {
                    reserved.insert(alias.clone());
                }
            }
            if let Some(within) = within {
                reserve_expression(&within.ordering_term.expr, reserved);
            }
        }
        Expression::DistinctFuncCall(_, args) => {
            for arg in args {
                if let SelectExpression::Expression(_, Some(alias)) = arg {
                    reserved.insert(alias.clone());
                }
            }
        }
        _ => {}
    });
}

pub(super) fn reserved_names(query: &ast::SelectStatement) -> HashSet<String> {
    let mut reserved = HashSet::new();
    if let ast::SelectClause::SelectExpressions(selected) = &query.select_clause {
        for selected in selected {
            if let SelectExpression::Expression(expression, alias) = selected {
                reserve_expression(expression, &mut reserved);
                if let Some(alias) = alias {
                    reserved.insert(alias.clone());
                }
            }
        }
    }
    if let Some(group) = &query.group_by_exprs_opt {
        for reference in &group.exprs {
            reserve_expression(&reference.column_expr, &mut reserved);
            if let Some(alias) = &reference.as_clause {
                reserved.insert(alias.clone());
            }
        }
        if let Some(alias) = &group.group_as_clause {
            reserved.insert(alias.clone());
        }
    }
    for filter in [&query.where_expr_opt, &query.having_expr_opt].into_iter().flatten() {
        reserve_expression(&filter.expr, &mut reserved);
    }
    if let Some(order) = &query.order_by_expr_opt {
        for term in &order.ordering_terms {
            reserve_expression(&term.expr, &mut reserved);
        }
    }
    for reference in query.from_clause.collect_table_references() {
        if let ast::TableSource::Path(ref path_expr) = reference.source {
            reserve_path(path_expr, &mut reserved);
        }
        for alias in [&reference.as_clause, &reference.at_clause].into_iter().flatten() {
            reserved.insert(alias.clone());
        }
    }
    fn reserve_join_conditions(from: &ast::FromClause, reserved: &mut HashSet<String>) {
        if let ast::FromClause::Join { left, condition, .. } = from {
            reserve_join_conditions(left, reserved);
            if let Some(condition) = condition {
                reserve_expression(condition, reserved);
            }
        }
    }
    reserve_join_conditions(&query.from_clause, &mut reserved);
    reserved
}

fn canonical_aggregate(expression: &Expression) -> Expression {
    let mut expression = expression.clone();
    match &mut expression {
        Expression::FuncCall(name, _, _) | Expression::DistinctFuncCall(name, _) => {
            name.make_ascii_lowercase();
        }
        _ => {}
    }
    expression
}

fn aggregate_call_parts(expression: &Expression) -> Option<(&str, &[SelectExpression])> {
    match expression {
        Expression::FuncCall(name, args, _) | Expression::DistinctFuncCall(name, args) if is_aggregate_name(name) => {
            Some((name.as_str(), args.as_slice()))
        }
        _ => None,
    }
}

/// The name a SELECT item has: its alias, or the attribute that its path ends in.
fn item_name(item: &SelectExpression) -> Option<&str> {
    match item {
        SelectExpression::Expression(_, Some(alias)) => Some(alias),
        SelectExpression::Expression(expression, None) => match expression.as_ref() {
            Expression::Column(path) => match path.path_segments.last() {
                Some(PathSegment::AttrName(name)) => Some(name),
                _ => None,
            },
            _ => None,
        },
        SelectExpression::Star => None,
    }
}

pub(super) fn has_aggregate(expression: &Expression) -> bool {
    let mut found = false;
    visit(expression, &mut |child| {
        if aggregate_call_parts(child).is_some() {
            found = true;
        }
    });
    found
}

struct Binder {
    bindings: Vec<(Expression, String)>,
    reserved: HashSet<String>,
    hidden: Vec<String>,
    added: Vec<SelectExpression>,
    referenced: HashSet<String>,
}

impl Binder {
    fn bind(&mut self, expression: &mut Expression, bound_out: Option<&mut HashSet<String>>) -> ParseResult<()> {
        if aggregate_call_parts(expression).is_some() {
            check_no_nested_aggregates(expression)?;
            let canonical = canonical_aggregate(expression);
            let name = if let Some((_, name)) = self.bindings.iter().find(|(bound, _)| bound == &canonical) {
                name.clone()
            } else {
                // All user paths and aliases are reserved; physical literals
                // are constants and introduce no competing variable names.
                let mut index = self.hidden.len() + 1;
                let name = loop {
                    let candidate = format!("__logq_having_{index}");
                    if self.reserved.insert(candidate.clone()) {
                        break candidate;
                    }
                    index += 1;
                };
                self.bindings.push((canonical, name.clone()));
                self.hidden.push(name.clone());
                self.added.push(SelectExpression::Expression(
                    Box::new(expression.clone()),
                    Some(name.clone()),
                ));
                name
            };
            self.referenced.insert(name.clone());
            if let Some(out) = bound_out {
                out.insert(name.clone());
            }
            *expression = Expression::Column(PathExpr::new(vec![PathSegment::AttrName(name)]));
            return Ok(());
        }
        let mut bound_out = bound_out;
        expression.try_for_each_child_mut(|child| self.bind(child, bound_out.as_deref_mut()))
    }
}

#[derive(Default)]
pub(super) struct HavingRewrite {
    /// Hidden aggregates only needed by HAVING (stripped right after HAVING).
    pub hidden: Vec<String>,
    /// Hidden aggregates needed by ORDER BY (kept through ORDER BY / LIMIT, then stripped).
    pub order_hidden: Vec<String>,
    /// Every aggregate binding name referenced by ORDER BY (both newly added and reused).
    pub order_referenced: HashSet<String>,
    pub referenced: HashSet<String>,
}

/// One output expression to evaluate in a post-`GroupBy`/`HAVING` `Map` when `SELECT`
/// contains compound aggregate expressions (e.g. `round(avg(lat), 2)`, `sum(err) * 100.0 / count(*)`).
pub(super) struct PostSelectItem {
    pub expr: Expression,
    pub name: String,
    /// When the user wrote a bare pass-through `GROUP BY` key column, retain its name path
    /// so `ORDER BY` resolves it identically to a bare grouped query.
    pub passthrough_key: Option<String>,
}

pub(super) struct CompoundSelectRewrite {
    pub items: Vec<PostSelectItem>,
    /// Output column names produced by the inner `GroupBy` (keys + aggregates + `group_as`).
    pub inner_names: Vec<String>,
}

fn check_no_nested_aggregates(expression: &Expression) -> ParseResult<()> {
    let check = |inner: &Expression| -> ParseResult<()> {
        if has_aggregate(inner) {
            Err(ParseError::InvalidArguments(
                "nested aggregate functions are not supported".into(),
            ))
        } else {
            Ok(())
        }
    };
    match expression {
        Expression::FuncCall(_, args, within) => {
            for arg in args {
                if let SelectExpression::Expression(inner, _) = arg {
                    check(inner)?;
                }
            }
            if let Some(within) = within {
                check(&within.ordering_term.expr)?;
            }
        }
        Expression::DistinctFuncCall(_, args) => {
            for arg in args {
                if let SelectExpression::Expression(inner, _) = arg {
                    check(inner)?;
                }
            }
        }
        _ => {}
    }
    Ok(())
}

struct GroupKeyInfo {
    effective_expr: Expression,
    key_name: String,
    /// Raw column attribute name when the `GROUP BY` item was an unaliased column reference
    /// (not substituted from a `SELECT` alias). On the compound-rewrite path, keeping this
    /// raw name on the inner `GroupBy` lets both `HAVING k ...` and `HAVING k0 ...` resolve.
    raw_name: Option<String>,
}

fn match_group_key_exact(expr: &Expression, keys: &[GroupKeyInfo], local_aliases: &HashSet<String>) -> Option<String> {
    for key in keys {
        if expr == &key.effective_expr {
            return Some(key.key_name.clone());
        }
        if let Expression::Column(path) = expr {
            if let [PathSegment::AttrName(name)] = path.path_segments.as_slice() {
                if name == &key.key_name {
                    return Some(key.key_name.clone());
                }
            }
            if let Expression::Column(key_path) = &key.effective_expr {
                match (path.path_segments.as_slice(), key_path.path_segments.as_slice()) {
                    ([PathSegment::AttrName(alias), PathSegment::AttrName(col)], [PathSegment::AttrName(kcol)])
                        if local_aliases.contains(alias) && col == kcol =>
                    {
                        return Some(key.key_name.clone());
                    }
                    ([PathSegment::AttrName(col)], [PathSegment::AttrName(alias), PathSegment::AttrName(kcol)])
                        if local_aliases.contains(alias) && col == kcol =>
                    {
                        return Some(key.key_name.clone());
                    }
                    _ => {}
                }
            }
        }
    }
    None
}

fn match_group_key_prefix(path: &PathExpr, keys: &[GroupKeyInfo], local_aliases: &HashSet<String>) -> Option<PathExpr> {
    let segs = path.path_segments.as_slice();
    for key in keys {
        // Direct prefix by key name (e.g. `k.sub` or `k[0]`)
        match segs.first() {
            Some(PathSegment::AttrName(first)) if first == &key.key_name => {
                return Some(path.clone());
            }
            Some(PathSegment::ArrayIndex(first, _)) if first == &key.key_name => {
                return Some(path.clone());
            }
            _ => {}
        }
        // Prefix by key's source column path (e.g. `GROUP BY t.obj`, `SELECT t.obj.a`)
        if let Expression::Column(key_path) = &key.effective_expr {
            let ksegs = key_path.path_segments.as_slice();
            if segs.len() > ksegs.len() && &segs[..ksegs.len()] == ksegs {
                let mut rebuilt = Vec::with_capacity(1 + segs.len() - ksegs.len());
                rebuilt.push(PathSegment::AttrName(key.key_name.clone()));
                rebuilt.extend_from_slice(&segs[ksegs.len()..]);
                return Some(PathExpr::new(rebuilt));
            }
            // Strip leading table alias when GROUP BY used bare column (e.g. `GROUP BY obj`, `SELECT t.obj.a`)
            if let (Some(PathSegment::AttrName(alias)), [PathSegment::AttrName(kcol)]) = (segs.first(), ksegs) {
                if local_aliases.contains(alias) && segs.len() >= 2 {
                    match &segs[1] {
                        PathSegment::AttrName(c) if c == kcol => {
                            let mut rebuilt = Vec::with_capacity(segs.len() - 1);
                            rebuilt.push(PathSegment::AttrName(key.key_name.clone()));
                            rebuilt.extend_from_slice(&segs[2..]);
                            return Some(PathExpr::new(rebuilt));
                        }
                        PathSegment::ArrayIndex(c, idx) if c == kcol => {
                            let mut rebuilt = Vec::with_capacity(segs.len() - 1);
                            rebuilt.push(PathSegment::ArrayIndex(key.key_name.clone(), *idx));
                            rebuilt.extend_from_slice(&segs[2..]);
                            return Some(PathExpr::new(rebuilt));
                        }
                        _ => {}
                    }
                }
            }
        }
    }
    None
}

struct CompoundBinder<'a> {
    keys: &'a [GroupKeyInfo],
    local_aliases: &'a HashSet<String>,
    group_as: Option<&'a str>,
    group_as_added: bool,
    agg_bindings: Vec<(Expression, String)>,
    preferred_agg_aliases: HashMap<String, Option<String>>,
    reserved: HashSet<String>,
    inner_select: Vec<SelectExpression>,
}

impl CompoundBinder<'_> {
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
            let name = if let Some((_, existing)) = self.agg_bindings.iter().find(|(c, _)| c == &canonical) {
                existing.clone()
            } else {
                let preferred = top_alias.and_then(|a| self.preferred_agg_aliases.get(a).and_then(|v| v.clone()));
                let name = self.alloc_agg_name(preferred.as_deref());
                self.agg_bindings.push((canonical, name.clone()));
                self.inner_select
                    .push(SelectExpression::Expression(Box::new(expr), Some(name.clone())));
                name
            };
            return Ok(Expression::Column(PathExpr::new(vec![PathSegment::AttrName(name)])));
        }

        if let Some(key_name) = match_group_key_exact(&expr, self.keys, self.local_aliases) {
            return Ok(Expression::Column(PathExpr::new(vec![PathSegment::AttrName(key_name)])));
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
                        self.inner_select.push(SelectExpression::Expression(
                            Box::new(Expression::Column(PathExpr::new(vec![PathSegment::AttrName(
                                ga.to_string(),
                            )]))),
                            Some(ga.to_string()),
                        ));
                    }
                    return Ok(expr);
                }
            }
        }

        match expr {
            Expression::Column(path) => {
                if let Some(rebuilt) = match_group_key_prefix(&path, self.keys, self.local_aliases) {
                    Ok(Expression::Column(rebuilt))
                } else {
                    Err(ParseError::GroupByFieldsMismatch)
                }
            }
            other => other.try_map_children(|child| self.rewrite_expr(child, None)),
        }
    }
}

fn expr_references_bare_outside_agg(expr: &Expression, target: &str) -> bool {
    if aggregate_call_parts(expr).is_some() {
        return false;
    }
    if let Expression::Column(path) = expr {
        if matches!(path.path_segments.as_slice(), [PathSegment::AttrName(name)] if name == target) {
            return true;
        }
    }
    let mut found = false;
    expr.for_each_child(|child| {
        if !found && expr_references_bare_outside_agg(child, target) {
            found = true;
        }
    });
    found
}

/// Detect and rewrite grouped/aggregate `SELECT` lists whose output shape does not match the
/// natural `GroupBy` layout (compound expressions like `round(avg(lat), 2)`, aggregates before
/// group keys like `SELECT count(*) AS c, k ... GROUP BY k`, repeated group keys like
/// `SELECT k AS k0, k AS k1 ... GROUP BY k`, omitted group keys, or `HAVING` referencing an
/// unaliased raw group key renamed in `SELECT`) into an inner `GroupBy` plus a post-`HAVING`
/// `Map` in exact `SELECT` column order.
///
/// Returns `Ok(None)` when the `SELECT` list already matches the natural `GroupBy` output
/// (`group_keys[0..K]` in order with matching names, followed only by bare aggregates / `GROUP AS`),
/// leaving zero-overhead plans unchanged.
/// Resolve `GROUP BY` expressions, canonical output key names, and local `FROM` aliases once,
/// shared by `rewrite_compound_select` and `having::rewrite`.
fn resolve_ast_group_keys(
    query: &ast::SelectStatement,
    fixed_schema: Option<&crate::execution::log_schema::LogSchema>,
) -> (Vec<GroupKeyInfo>, HashSet<String>) {
    let local_aliases: HashSet<String> = query
        .from_clause
        .collect_table_references()
        .into_iter()
        .filter_map(|tr| {
            tr.as_clause.clone().or_else(|| match &tr.source {
                ast::TableSource::Path(path_expr) => Some(path_expr.unwrap_last()),
                ast::TableSource::Subquery(_) => None,
            })
        })
        .collect();
    let referenced_input_columns = super::parser::binder::collect_referenced_input_columns(query, &local_aliases);

    let mut select_alias_to_expr: HashMap<String, Expression> = HashMap::new();
    let mut select_expr_to_alias: Vec<(&Expression, &str)> = Vec::new();
    if let ast::SelectClause::SelectExpressions(ref select_exprs) = query.select_clause {
        for item in select_exprs {
            if let SelectExpression::Expression(expr, Some(alias)) = item {
                if !has_aggregate(expr) {
                    select_alias_to_expr
                        .entry(alias.clone())
                        .or_insert_with(|| (**expr).clone());
                    select_expr_to_alias.push((expr.as_ref(), alias.as_str()));
                }
            }
        }
    }

    let mut group_keys: Vec<GroupKeyInfo> = Vec::new();
    if let Some(gb) = &query.group_by_exprs_opt {
        for (pos, r) in gb.exprs.iter().enumerate() {
            let mut effective_expr = r.column_expr.clone();
            let mut substituted_alias: Option<String> = None;
            if r.as_clause.is_none() {
                if let Expression::Column(path) = &effective_expr {
                    if let [PathSegment::AttrName(name)] = path.path_segments.as_slice() {
                        // Input columns take precedence over self-shadowing SELECT aliases
                        // (e.g. `SELECT k + 1 AS k ... GROUP BY k` groups by input `k`, matching SQL/DuckDB).
                        let is_input_col = referenced_input_columns.contains(name)
                            || fixed_schema.is_some_and(|s| s.field_index(name).is_some());
                        if !is_input_col {
                            if let Some(aliased) = select_alias_to_expr.get(name) {
                                substituted_alias = Some(name.clone());
                                effective_expr = aliased.clone();
                            }
                        }
                    }
                }
            }
            let raw_name = if r.as_clause.is_none() && substituted_alias.is_none() {
                match &effective_expr {
                    Expression::Column(path) if matches!(path.path_segments.last(), Some(PathSegment::AttrName(_))) => {
                        Some(path.unwrap_last())
                    }
                    _ => None,
                }
            } else {
                None
            };
            let key_name = substituted_alias
                .or_else(|| r.as_clause.clone())
                .or_else(|| {
                    select_expr_to_alias
                        .iter()
                        .find(|(se, _)| *se == &effective_expr)
                        .map(|(_, alias)| (*alias).to_string())
                })
                .or_else(|| raw_name.clone())
                // Selected expressions have names by now (`select_names.rs`): this key is not
                // selected, so its name must not be one that a selected column can have.
                .unwrap_or_else(|| format!("__logq_gk_{}", pos + 1));
            group_keys.push(GroupKeyInfo {
                effective_expr,
                key_name,
                raw_name,
            });
        }
    }
    (group_keys, local_aliases)
}

/// Rewrite post-`GroupBy` `HAVING` references to table-qualified (`t.k`), nested (`n.x`),
/// expression (`k + 1`), or renamed `GROUP AS` keys into the output column names emitted by
/// `GroupBy`, without descending into nested subqueries or aggregate call arguments.
fn rewrite_having_group_keys(
    expr: &mut Expression,
    keys: &[GroupKeyInfo],
    local_aliases: &HashSet<String>,
    group_as_var: Option<&str>,
    group_as_output: Option<&str>,
    referenced: &mut HashSet<String>,
) {
    if aggregate_call_parts(expr).is_some() {
        return;
    }
    if let Some(key_name) = match_group_key_exact(expr, keys, local_aliases) {
        referenced.insert(key_name.clone());
        *expr = Expression::Column(PathExpr::new(vec![PathSegment::AttrName(key_name)]));
        return;
    }
    if let Expression::Column(path) = expr {
        if let (Some(ga), Some(out)) = (group_as_var, group_as_output) {
            if let Some(first) = path.path_segments.first_mut() {
                match first {
                    PathSegment::AttrName(v) if v == ga => {
                        if out != ga {
                            *v = out.to_string();
                        }
                        referenced.insert(out.to_string());
                        return;
                    }
                    PathSegment::ArrayIndex(v, _) if v == ga => {
                        if out != ga {
                            *v = out.to_string();
                        }
                        referenced.insert(out.to_string());
                        return;
                    }
                    _ => {}
                }
            }
        }
        if let Some(rebuilt) = match_group_key_prefix(path, keys, local_aliases) {
            if let Some(PathSegment::AttrName(root) | PathSegment::ArrayIndex(root, _)) = rebuilt.path_segments.first()
            {
                referenced.insert(root.clone());
            }
            *expr = Expression::Column(rebuilt);
            return;
        }
        return;
    }
    match expr {
        Expression::Subquery(_) | Expression::Exists(_) => {}
        Expression::InSubquery(lhs, _) | Expression::NotInSubquery(lhs, _) => {
            rewrite_having_group_keys(lhs, keys, local_aliases, group_as_var, group_as_output, referenced);
        }
        other => {
            let taken = std::mem::replace(other, Expression::Value(ast::Value::Null));
            *other = taken.map_children(|mut child| {
                rewrite_having_group_keys(
                    &mut child,
                    keys,
                    local_aliases,
                    group_as_var,
                    group_as_output,
                    referenced,
                );
                child
            });
        }
    }
}

/// A GROUP BY key that ORDER BY reads while an output column has its name: the projection above the
/// grouping passes the grouping's column `key` on as `name`.
pub(super) struct RenamedGroupKey {
    pub key: String,
    pub name: String,
}

/// Rewrite every expression in ORDER BY that GROUP BY names, alone or inside a larger one, into the
/// column that holds the key: under `SELECT upper(s) AS u ... GROUP BY upper(s)`, `upper(s) || 'x'`
/// becomes `u || 'x'`. Above the grouping the columns inside such an expression are gone, and an
/// output column can have the name of one.
///
/// Must run before [`rewrite`] replaces aggregates by their output names, because such a name can
/// be a key's column too: `SELECT k AS x, sum(v) AS k ... GROUP BY k ORDER BY sum(v) + length(k)`.
///
/// `order_by.rs` resolves what is left: a term that is a single name, which SQL looks up among the
/// output columns first, and a key that cannot be read, because a later column has taken its output
/// name or SELECT DISTINCT does not return it.
pub(super) fn rewrite_order_group_keys(
    query: &mut ast::SelectStatement,
    compound: Option<&CompoundSelectRewrite>,
    fixed_schema: Option<&crate::execution::log_schema::LogSchema>,
) -> Vec<RenamedGroupKey> {
    fn bind(expr: Expression, keys: &[(Expression, String)]) -> Expression {
        // The arguments of an aggregate are evaluated on input rows, not on groups.
        if matches!(expr, Expression::Value(_)) || aggregate_call_parts(&expr).is_some() {
            return expr;
        }
        match keys.iter().find(|(key, _)| key == &expr) {
            Some((_, column)) => Expression::Column(PathExpr::new(vec![PathSegment::AttrName(column.clone())])),
            None => expr.map_children(|child| bind(child, keys)),
        }
    }

    let (Some(_), Some(order), ast::SelectClause::SelectExpressions(selected)) = (
        &query.group_by_exprs_opt,
        &query.order_by_expr_opt,
        &query.select_clause,
    ) else {
        return Vec::new();
    };
    let mut order = order.clone();
    let (group_keys, _) = resolve_ast_group_keys(query, fixed_schema);

    // The output columns, each with the key that it returns unchanged.
    let columns: Vec<(&str, Option<&str>)> = match compound {
        Some(compound) => compound
            .items
            .iter()
            .map(|item| (item.name.as_str(), item.passthrough_key.as_deref()))
            .collect(),
        // The grouping's own output: its keys, then its aggregates.
        None => {
            let names = group_keys.iter().map(|key| key.key_name.as_str());
            let aggregates = selected.iter().skip(group_keys.len()).filter_map(item_name);
            names
                .map(|name| (name, Some(name)))
                .chain(aggregates.map(|name| (name, None)))
                .collect()
        }
    };
    // A repeated name is its last column.
    let columns: Vec<(&str, Option<&str>)> = last_occurrence_indices(&columns, |(name, _)| name)
        .into_iter()
        .map(|index| columns[index])
        .collect();

    // Where ORDER BY reads each key.
    let mut reserved = reserved_names(query);
    reserved.extend(columns.iter().map(|(name, _)| name.to_string()));
    let mut renamed: Vec<RenamedGroupKey> = Vec::new();
    let mut keys = Vec::with_capacity(group_keys.len());
    for key in &group_keys {
        let key_name = key.key_name.as_str();
        let column = if let Some((name, _)) = columns.iter().find(|(_, returned)| *returned == Some(key_name)) {
            name.to_string()
        } else if compound.is_none() || query.distinct {
            // Nothing above the grouping can pass the key on, or DISTINCT would compare it.
            continue;
        } else if columns.iter().all(|(name, _)| *name != key_name) {
            key_name.to_string()
        } else {
            let mut numbered = (1..).map(|index| format!("__logq_order_key_{index}"));
            let name = numbered
                .find(|name| reserved.insert(name.clone()))
                .expect("an unused name");
            renamed.push(RenamedGroupKey {
                key: key_name.to_string(),
                name: name.clone(),
            });
            name
        };
        keys.push((key.effective_expr.clone(), column));
    }

    for term in &mut order.ordering_terms {
        let is_name = matches!(&term.expr, Expression::Column(path) if single_name(path).is_some());
        if !is_name {
            let expr = std::mem::replace(&mut term.expr, Expression::Value(ast::Value::Null));
            term.expr = bind(expr, &keys);
        }
    }
    renamed.retain(|key| {
        let mut terms = order.ordering_terms.iter();
        terms.any(|term| expr_references_bare_outside_agg(&term.expr, &key.name))
    });
    query.order_by_expr_opt = Some(order);
    renamed
}

pub(super) fn rewrite_compound_select(
    query: &mut ast::SelectStatement,
    fixed_schema: Option<&crate::execution::log_schema::LogSchema>,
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

    let (mut group_keys, local_aliases) = resolve_ast_group_keys(query, fixed_schema);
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
        let mut seen_natural_keys: HashSet<&str> = HashSet::new();
        let keys_unique = group_keys.iter().all(|k| seen_natural_keys.insert(k.key_name.as_str()));
        let having_uses_renamed_raw = query.having_expr_opt.as_ref().is_some_and(|h| {
            group_keys.iter().any(|k| {
                k.raw_name
                    .as_deref()
                    .is_some_and(|raw| raw != k.key_name && expr_references_bare_outside_agg(&h.expr, raw))
            })
        });
        let prefix_matches = group_keys.iter().zip(select_exprs.iter()).all(|(key, se)| {
            let SelectExpression::Expression(expr, _) = se else {
                return false;
            };
            if aggregate_call_parts(expr).is_some() || has_aggregate(expr) {
                return false;
            }
            if match_group_key_exact(expr, std::slice::from_ref(key), &local_aliases).is_none() {
                return false;
            }
            item_name(se).unwrap_or(key.key_name.as_str()) == key.key_name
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
        keys_unique && !having_uses_renamed_raw && prefix_matches && suffix_matches
    };

    if matches_natural_groupby {
        return Ok(None);
    }

    // Prefer the raw column name on the inner `GroupBy` when unaliased in `GROUP BY` so
    // `HAVING k ...` resolves directly while `HAVING <alias> ...` substitutes via `post_alias_exprs`.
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

    // Track bare-aggregate aliases that are unique across keys and SELECT outputs so
    // `HAVING <alias>` continues to resolve when the same query also has compound aggregates.
    let mut alias_counts: HashMap<String, usize> = HashMap::new();
    for key in &group_keys {
        *alias_counts.entry(key.key_name.clone()).or_default() += 1;
    }
    if let Some(ga) = group_as {
        *alias_counts.entry(ga.to_string()).or_default() += 1;
    }
    for se in select_exprs {
        if let SelectExpression::Expression(_, Some(alias)) = se {
            *alias_counts.entry(alias.clone()).or_default() += 1;
        }
    }
    let mut preferred_agg_aliases: HashMap<String, Option<String>> = HashMap::new();
    for se in select_exprs {
        if let SelectExpression::Expression(expr, Some(alias)) = se {
            if aggregate_call_parts(expr).is_some() && alias_counts.get(alias) == Some(&1) {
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
    // `having::rewrite` and `resolve_group_by_keys` see the exact same keys and names.
    if let Some(gb) = query.group_by_exprs_opt.as_mut() {
        for (r, key) in gb.exprs.iter_mut().zip(group_keys.iter()) {
            r.column_expr = key.effective_expr.clone();
            r.as_clause = Some(key.key_name.clone());
        }
    }

    let mut binder = CompoundBinder {
        keys: &group_keys,
        local_aliases: &local_aliases,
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
        let passthrough_key = match_group_key_exact(&expr, &group_keys, &local_aliases);
        let final_name = alias_opt
            .clone()
            .or_else(|| passthrough_key.clone())
            .or_else(|| match expr.as_ref() {
                Expression::Column(path) if matches!(path.path_segments.last(), Some(PathSegment::AttrName(_))) => {
                    Some(path.unwrap_last())
                }
                _ => None,
            })
            .unwrap_or_else(|| unnamed_column(pos));
        let post_expr = binder.rewrite_expr(*expr, alias_opt.as_deref())?;
        items.push(PostSelectItem {
            expr: post_expr,
            name: final_name,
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

    // Substitute compound / post-SELECT aliases referenced in `HAVING` with their
    // inner-`GroupBy`-scoped expressions so `Filter(HAVING)` remains strictly below
    // the post-`GroupBy` `Map` (preserving SQL evaluation order: `HAVING` filters out
    // groups before `SELECT` expressions run, while `HAVING r > 24` resolves `r`).
    if let Some(having) = query.having_expr_opt.as_mut() {
        let inner_name_set: HashSet<&str> = inner_names.iter().map(String::as_str).collect();
        let mut post_alias_exprs: HashMap<String, Expression> = HashMap::new();
        for item in &items {
            if !inner_name_set.contains(item.name.as_str()) && alias_counts.get(&item.name) == Some(&1) {
                post_alias_exprs.insert(item.name.clone(), item.expr.clone());
            }
        }
        if !post_alias_exprs.is_empty() {
            having.expr = substitute_having_post_aliases(&having.expr, &post_alias_exprs);
        }
    }

    query.select_clause = ast::SelectClause::SelectExpressions(binder.inner_select);

    Ok(Some(CompoundSelectRewrite { items, inner_names }))
}

fn substitute_having_post_aliases(expr: &Expression, aliases: &HashMap<String, Expression>) -> Expression {
    // Aggregate call arguments evaluate on pre-group input rows, never post-group SELECT aliases.
    if aggregate_call_parts(expr).is_some() {
        return expr.clone();
    }
    match expr {
        Expression::Column(path) => {
            if let [PathSegment::AttrName(name)] = path.path_segments.as_slice() {
                if let Some(replacement) = aliases.get(name) {
                    return replacement.clone();
                }
            }
            expr.clone()
        }
        other => other
            .clone()
            .map_children(|child| substitute_having_post_aliases(&child, aliases)),
    }
}

pub(super) fn rewrite(
    query: &mut ast::SelectStatement,
    fixed_schema: Option<&crate::execution::log_schema::LogSchema>,
) -> ParseResult<HavingRewrite> {
    let order_has_agg = query
        .order_by_expr_opt
        .as_ref()
        .is_some_and(|order| order.ordering_terms.iter().any(|t| has_aggregate(&t.expr)));
    if query.having_expr_opt.is_none() && !order_has_agg {
        return Ok(HavingRewrite::default());
    }
    if !matches!(query.select_clause, ast::SelectClause::SelectExpressions(_)) {
        if order_has_agg {
            return Err(ParseError::InvalidOrderBy(
                "ORDER BY aggregates require an explicit GROUP BY or an aggregate in SELECT".into(),
            ));
        }
        if query.having_expr_opt.as_ref().is_some_and(|h| has_aggregate(&h.expr)) {
            return Err(ParseError::InvalidHaving(
                "HAVING aggregates are not supported with SELECT VALUE".into(),
            ));
        }
        return Ok(HavingRewrite::default());
    }
    let (group_keys, local_aliases) = resolve_ast_group_keys(query, fixed_schema);
    let mut reserved = reserved_names(query);
    let mut output_counts: HashMap<String, usize> = HashMap::new();
    let mut bindings = Vec::new();
    let group_count = group_keys.len();
    let group_as_var = query
        .group_by_exprs_opt
        .as_ref()
        .and_then(|group| group.group_as_clause.clone());
    for key in &group_keys {
        reserved.insert(key.key_name.clone());
        *output_counts.entry(key.key_name.clone()).or_default() += 1;
    }
    if let Some(ref name) = group_as_var {
        reserved.insert(name.clone());
    }
    let ast::SelectClause::SelectExpressions(selected) = &query.select_clause else {
        unreachable!()
    };
    let mut group_as_output: Option<String> = None;
    let mut agg_slot_count = 0usize;
    for selected in selected {
        if let SelectExpression::Expression(expression, alias) = selected {
            if aggregate_call_parts(expression).is_some() {
                let name = alias
                    .clone()
                    .unwrap_or_else(|| unnamed_column(group_count + agg_slot_count));
                agg_slot_count += 1;
                *output_counts.entry(name.clone()).or_default() += 1;
                bindings.push((canonical_aggregate(expression), name));
            } else if let Some(ref group_as) = group_as_var {
                if matches!(
                    expression.as_ref(),
                    Expression::Column(path)
                        if matches!(path.path_segments.as_slice(), [PathSegment::AttrName(v)] if v == group_as)
                ) {
                    let name = alias.clone().unwrap_or_else(|| group_as.clone());
                    group_as_output.get_or_insert_with(|| name.clone());
                    agg_slot_count += 1;
                    *output_counts.entry(name).or_default() += 1;
                }
            }
        }
    }
    // A duplicate output alias may hold a different aggregate or a group key.
    // Reusing it would bind HAVING/ORDER BY to the value that happens to overwrite it.
    let has_selected_aggregate = !bindings.is_empty();
    bindings.retain(|(_, name)| output_counts.get(name) == Some(&1));
    reserved.extend(output_counts.into_keys());
    let mut binder = Binder {
        bindings,
        reserved,
        hidden: vec![],
        added: vec![],
        referenced: HashSet::new(),
    };
    if let Some(having) = query.having_expr_opt.as_mut() {
        binder.bind(&mut having.expr, None)?;
        if !binder.hidden.is_empty() && query.group_by_exprs_opt.is_none() && !has_selected_aggregate {
            return Err(ParseError::InvalidHaving(
                "HAVING aggregates require an explicit GROUP BY or an aggregate in SELECT".into(),
            ));
        }
        if query.group_by_exprs_opt.is_some() {
            rewrite_having_group_keys(
                &mut having.expr,
                &group_keys,
                &local_aliases,
                group_as_var.as_deref(),
                group_as_output.as_deref(),
                &mut binder.referenced,
            );
        }
    }
    let mut order_bound = HashSet::new();
    if order_has_agg {
        let hidden_before = binder.hidden.len();
        if let Some(order) = query.order_by_expr_opt.as_mut() {
            for term in &mut order.ordering_terms {
                binder.bind(&mut term.expr, Some(&mut order_bound))?;
            }
        }
        if binder.hidden.len() > hidden_before && query.group_by_exprs_opt.is_none() && !has_selected_aggregate {
            return Err(ParseError::InvalidOrderBy(
                "ORDER BY aggregates require an explicit GROUP BY or an aggregate in SELECT".into(),
            ));
        }
    }
    let ast::SelectClause::SelectExpressions(selected) = &mut query.select_clause else {
        unreachable!()
    };
    selected.extend(binder.added);
    let (order_hidden, hidden): (Vec<String>, Vec<String>) =
        binder.hidden.into_iter().partition(|name| order_bound.contains(name));
    Ok(HavingRewrite {
        hidden,
        order_hidden,
        order_referenced: order_bound,
        referenced: binder.referenced,
    })
}

pub(super) fn visible_output(group: &types::Node, hidden: &[String]) -> Vec<types::Named> {
    let types::Node::GroupBy(fields, aggregates, _) = group else {
        unreachable!("expected grouped HAVING input")
    };
    let names = fields
        .iter()
        .map(PathExpr::unwrap_last)
        .chain(aggregates.iter().enumerate().map(|(index, aggregate)| {
            aggregate
                .name_opt
                .clone()
                .unwrap_or_else(|| unnamed_column(fields.len() + index))
        }));
    names
        .filter(|name| !hidden.contains(name))
        .map(|name| {
            types::Named::Expression(
                types::Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(name.clone())])),
                Some(name),
            )
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn select(query: &str) -> ast::SelectStatement {
        let (rest, query) = crate::syntax::parser::query(query).unwrap();
        assert!(rest.trim().is_empty());
        let ast::Query::Select(query) = crate::syntax::desugar::desugar_query(query) else {
            unreachable!()
        };
        *query
    }

    #[test]
    fn repeated_and_selected_having_aggregates_share_one_state() {
        let mut query =
            select("select k, sum(x) as total from it group by k having SUM(x) > 0 and count(*) > 1 and count(*) < 4");
        let rewritten = rewrite(&mut query, None).unwrap();
        assert_eq!(rewritten.hidden, ["__logq_having_1"]);
        assert!(rewritten.referenced.contains("total"));
        let ast::SelectClause::SelectExpressions(selected) = query.select_clause else {
            unreachable!()
        };
        assert_eq!(
            selected.len(),
            3,
            "selected SUM and repeated COUNT must not add duplicate states"
        );
    }

    /// The output column `id` is not the key `id`: ORDER BY reads the key by the name it is returned
    /// under, or else by a private one, which DISTINCT leaves no room for.
    #[test]
    fn order_by_reads_a_key_whose_name_is_taken_from_another_column() {
        for (selected, order, expected, renamed) in [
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
        ] {
            let mut query = select(&format!("select {selected} from it group by id order by {order}"));
            let compound = rewrite_compound_select(&mut query, None).unwrap();
            let keys = rewrite_order_group_keys(&mut query, compound.as_ref(), None);
            let expected = select(&format!("select n from it order by {expected}"));
            assert_eq!(
                query.order_by_expr_opt, expected.order_by_expr_opt,
                "{selected}: {order}"
            );
            let keys: Vec<_> = keys.iter().map(|renamed| renamed.key.as_str()).collect();
            assert_eq!(keys, renamed, "{selected}: {order}");
        }
    }

    #[test]
    fn inner_subquery_aggregates_remain_in_their_own_scope() {
        let mut query = select("select count(*) as n from it having count(*) > (select count(*) from it)");
        let original = query.having_expr_opt.as_ref().unwrap().expr.clone();
        let rewritten = rewrite(&mut query, None).unwrap();
        assert!(rewritten.hidden.is_empty());
        let Expression::BinaryOperator(_, _, original_right) = original else {
            unreachable!()
        };
        let Expression::BinaryOperator(_, _, right) = &query.having_expr_opt.unwrap().expr else {
            unreachable!()
        };
        assert_eq!(right, &original_right);
    }
}
