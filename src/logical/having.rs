//! Bind the aggregates and GROUP BY expressions of HAVING and ORDER BY to GroupBy outputs, and the
//! sort keys of SELECT DISTINCT to the columns that it returns, before ordinary expression planning.

use super::order_by::{self, single_name};
use super::parser::{ParseError, ParseResult, is_aggregate_name, path_name, qualified_star_prefix};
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
        SelectExpression::Expression(expression, alias) => alias.as_deref().or_else(|| path_name(expression)),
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
    /// What the grouping computes next to its keys, with the column that holds it: aggregates and
    /// the GROUP AS variable.
    bindings: Vec<(Expression, String)>,
    reserved: HashSet<String>,
    hidden: Vec<String>,
    added: Vec<SelectExpression>,
    referenced: HashSet<String>,
}

impl Binder {
    /// The column that holds `computed`, which is added to the grouping if no selected one does.
    fn column_of(&mut self, computed: &Expression) -> String {
        let canonical = canonical_aggregate(computed);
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
                Box::new(computed.clone()),
                Some(name.clone()),
            ));
            name
        };
        self.referenced.insert(name.clone());
        name
    }

    fn bind(&mut self, expression: &mut Expression, bound_out: Option<&mut HashSet<String>>) -> ParseResult<()> {
        if aggregate_call_parts(expression).is_some() {
            check_no_nested_aggregates(expression)?;
            let name = self.column_of(expression);
            *expression = column(&name);
            if let Some(out) = bound_out {
                out.insert(name);
            }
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
    /// A column in HAVING, as the query writes it, that a group does not have.
    pub ungrouped: Option<String>,
}

/// One output expression to evaluate in a post-`GroupBy`/`HAVING` `Map` when `SELECT`
/// contains compound aggregate expressions (e.g. `round(avg(lat), 2)`, `sum(err) * 100.0 / count(*)`).
pub(super) struct PostSelectItem {
    pub expr: Expression,
    pub name: String,
    /// The expression as the query writes it.
    source: Expression,
    /// When the user wrote a bare pass-through `GROUP BY` key column, retain its name path
    /// so `ORDER BY` resolves it identically to a bare grouped query.
    pub passthrough_key: Option<String>,
}

pub(super) struct CompoundSelectRewrite {
    /// The GROUP BY keys, with the names that their columns have in the inner `GroupBy`.
    keys: Vec<GroupKeyInfo>,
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
    /// The name of the key's column in the grouping.
    key_name: String,
    /// The name that GROUP BY gives the key: `u` in `GROUP BY upper(s) AS u`.
    as_name: Option<String>,
    /// The attribute that the key's path ends in, when the query gives the key no name before
    /// grouping: `p` in `GROUP BY o.p`. The compound rewrite names the key's column after it.
    raw_name: Option<String>,
}

fn column(name: &str) -> Expression {
    Expression::Column(PathExpr::new(vec![PathSegment::AttrName(name.to_string())]))
}

/// The name that `path` starts with, unless that is the table of the column that follows.
fn root<'a>(path: &'a PathExpr, tables: &HashSet<String>) -> Option<&'a str> {
    match path.path_segments.as_slice() {
        [PathSegment::AttrName(table), _, ..] if tables.contains(table) => None,
        [PathSegment::AttrName(name) | PathSegment::ArrayIndex(name, _), ..] => Some(name),
        _ => None,
    }
}

/// `path` with another name at its start.
fn with_root(path: &PathExpr, name: &str) -> PathExpr {
    let mut path = path.clone();
    if let Some(PathSegment::AttrName(root) | PathSegment::ArrayIndex(root, _)) = path.path_segments.first_mut() {
        *root = name.to_string();
    }
    path
}

/// `left` and `right` without the tables that they start with, unless these are two tables: `t.k`
/// can be written `k`, but `a.k` and `b.k` are different columns.
fn without_table<'a>(
    left: &'a PathExpr,
    right: &'a PathExpr,
    tables: &HashSet<String>,
) -> Option<(&'a [PathSegment], &'a [PathSegment])> {
    let split = |path: &'a PathExpr| match path.path_segments.as_slice() {
        [PathSegment::AttrName(table), path @ ..] if !path.is_empty() && tables.contains(table) => (Some(table), path),
        path => (None, path),
    };
    let ((left_table, left), (right_table, right)) = (split(left), split(right));
    let one_table = left_table.is_none() || right_table.is_none() || left_table == right_table;
    one_table.then_some((left, right))
}

/// Whether two expressions are the same one. They need not be written alike: function names ignore
/// case, and a column can come with its table or without (`upper(s)` and `UPPER(t.s)`).
fn same_expression(left: &Expression, right: &Expression, tables: &HashSet<String>) -> bool {
    use Expression::*;
    let same_node = match (left, right) {
        (Column(left), Column(right)) => {
            return without_table(left, right, tables).is_some_and(|(left, right)| left == right);
        }
        (FuncCall(left, _, None), FuncCall(right, _, None))
        | (DistinctFuncCall(left, _), DistinctFuncCall(right, _)) => left.eq_ignore_ascii_case(right),
        (BinaryOperator(left, ..), BinaryOperator(right, ..)) => left == right,
        (UnaryOperator(left, _), UnaryOperator(right, _)) => left == right,
        (Cast(_, left), Cast(_, right)) => left == right,
        (CaseWhenExpression(left), CaseWhenExpression(right)) => {
            left.operand.is_some() == right.operand.is_some() && left.branches.len() == right.branches.len()
        }
        (IsNull(_), IsNull(_))
        | (IsNotNull(_), IsNotNull(_))
        | (IsMissing(_), IsMissing(_))
        | (IsNotMissing(_), IsNotMissing(_))
        | (Like(..), Like(..))
        | (NotLike(..), NotLike(..))
        | (ILike(..), ILike(..))
        | (NotILike(..), NotILike(..))
        | (In(..), In(..))
        | (NotIn(..), NotIn(..))
        | (Between(..), Between(..))
        | (NotBetween(..), NotBetween(..)) => true,
        _ => return left == right,
    };
    let children = |expression| {
        let mut children = Vec::new();
        Expression::for_each_child(expression, |child| children.push(child));
        children
    };
    let (left, right) = (children(left), children(right));
    let mut pairs = left.iter().zip(&right);
    same_node && left.len() == right.len() && pairs.all(|(left, right)| same_expression(left, right, tables))
}

/// `path` as it is read from the column `name`, which holds `held`, if it leads into `held`.
fn read_from(name: &str, held: &[PathSegment], path: &[PathSegment]) -> Option<PathExpr> {
    let (last, parents) = held.split_last()?;
    let (first, rest) = path.strip_prefix(parents)?.split_first()?;
    let start = match (last, first) {
        _ if last == first => PathSegment::AttrName(name.to_string()),
        // `items[0]`, which leads into `items`, is one segment.
        (PathSegment::AttrName(items), PathSegment::ArrayIndex(array, index)) if items == array => {
            PathSegment::ArrayIndex(name.to_string(), *index)
        }
        _ => return None,
    };
    let path_segments = std::iter::once(start).chain(rest.iter().cloned()).collect();
    Some(PathExpr::new(path_segments))
}

/// The GROUP BY key that `expr` is or leads into, and where the grouping holds `expr`: the key's
/// column, or a path into it.
fn find_group_key<'a>(
    expr: &Expression,
    keys: &'a [GroupKeyInfo],
    tables: &HashSet<String>,
) -> Option<(&'a GroupKeyInfo, PathExpr)> {
    if let Expression::Column(path) = expr {
        // After `GROUP BY k + 1 AS v`, `v` is no longer the input's `v`.
        let named = |name| keys.iter().find(|key| key.as_name.as_deref() == Some(name));
        if let Some(key) = root(path, tables).and_then(named) {
            return Some((key, with_root(path, &key.key_name)));
        }
    }
    if let Some(key) = keys
        .iter()
        .find(|key| same_expression(expr, &key.effective_expr, tables))
    {
        return Some((key, PathExpr::new(vec![PathSegment::AttrName(key.key_name.clone())])));
    }
    keys.iter().find_map(|key| match (expr, &key.effective_expr) {
        (Expression::Column(path), Expression::Column(held)) => {
            let (path, held) = without_table(path, held, tables)?;
            Some((key, read_from(&key.key_name, held, path)?))
        }
        _ => None,
    })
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

impl CompoundSelectRewrite {
    /// The columns that a row holds: a repeated name is its last column.
    fn columns(&self) -> impl Iterator<Item = &PostSelectItem> {
        let indices = last_occurrence_indices(&self.items, |item| &item.name);
        indices.into_iter().map(|index| &self.items[index])
    }

    /// The column at `position` if a later one takes its name, so that the rows do not hold it.
    fn replaced_column_at(&self, position: &Expression) -> Option<&PostSelectItem> {
        let Expression::Value(ast::Value::Integral(position)) = position else {
            return None;
        };
        let index = usize::try_from(*position).ok()?.checked_sub(1)?;
        let (item, later) = self.items.get(index..)?.split_first()?;
        later.iter().any(|later| later.name == item.name).then_some(item)
    }

    /// The column that returns `key` unchanged.
    fn column_of(&self, key: &GroupKeyInfo) -> Option<&PostSelectItem> {
        self.columns()
            .find(|item| item.passthrough_key.as_ref() == Some(&key.key_name))
    }
}

impl CompoundBinder<'_> {
    /// Where the grouping holds `expr`. A key also goes by the name of its column, as `u` does in
    /// `SELECT upper(s) AS u, u || '!' ... GROUP BY upper(s)`.
    fn find_key(&self, expr: &Expression) -> Option<PathExpr> {
        if let Some((_, path)) = find_group_key(expr, self.keys, self.local_aliases) {
            return Some(path);
        }
        match expr {
            Expression::Column(path) => {
                let name = root(path, self.local_aliases)?;
                self.keys.iter().any(|key| key.key_name == name).then(|| path.clone())
            }
            _ => None,
        }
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
                as_name: r.as_clause.clone(),
                raw_name,
            });
        }
    }
    (group_keys, local_aliases)
}

/// Points the names in HAVING at the columns of the grouping.
struct HavingBinder<'a> {
    keys: &'a [GroupKeyInfo],
    tables: &'a HashSet<String>,
    group_as: Option<&'a str>,
    /// The output columns, as expressions over the columns of the grouping.
    outputs: Vec<(String, Expression)>,
    computed: &'a mut Binder,
    /// The first column, as the query writes it, that the grouping does not have.
    ungrouped: Option<String>,
}

impl HavingBinder<'_> {
    /// Looks up each part of HAVING once, as the query writes it. The column that takes its place
    /// can have the name of something else: under `SELECT id AS x, count(*) AS id ... GROUP BY id`,
    /// `id` becomes `x`, and `count(*)` becomes `id`.
    fn bind(&mut self, expr: &mut Expression) -> ParseResult<()> {
        if aggregate_call_parts(expr).is_some() {
            return self.computed.bind(expr, None);
        }
        if let Some(found) = self.find(expr) {
            *expr = found;
        } else if let Expression::Column(path) = expr {
            self.ungrouped.get_or_insert_with(|| order_by::display(path));
        } else {
            expr.try_for_each_child_mut(|child| self.bind(child))?;
        }
        Ok(())
    }

    /// What `expr` is in a group: a GROUP BY key, the GROUP AS variable or an output column.
    fn find(&mut self, expr: &Expression) -> Option<Expression> {
        if let Some((_, path)) = find_group_key(expr, self.keys, self.tables) {
            return Some(Expression::Column(path));
        }
        let Expression::Column(path) = expr else {
            return None;
        };
        let name = root(path, self.tables)?;
        if self.group_as == Some(name) {
            let held = self.computed.column_of(&column(name));
            return Some(Expression::Column(with_root(path, &held)));
        }
        // A repeated name is its last column.
        if let Some((_, output)) = self.outputs.iter().rev().find(|(output, _)| output == name) {
            return match output {
                _ if single_name(path).is_some() => Some(output.clone()),
                Expression::Column(held) => Some(Expression::Column(with_root(path, single_name(held)?))),
                _ => None,
            };
        }
        // `GROUP BY o.p` calls its key `p`, unless an output column has that name.
        let key = self.keys.iter().find(|key| key.raw_name.as_deref() == Some(name))?;
        Some(Expression::Column(with_root(path, &key.key_name)))
    }
}

/// Whether an ORDER BY term is the name of one of the output columns, which SQL looks at before the
/// input's columns.
fn is_output_name<'a>(term: &Expression, mut names: impl Iterator<Item = &'a str>) -> bool {
    match term {
        Expression::Column(path) => single_name(path).is_some_and(|term| names.any(|name| name == term)),
        _ => false,
    }
}

/// The output columns, each with the expression that the query writes for it, if no `*` returns
/// others. A repeated name is its last column.
fn written_columns(select: &ast::SelectClause) -> Option<Vec<(String, &Expression)>> {
    let columns: Vec<(String, &Expression)> = match select {
        ast::SelectClause::SelectExpressions(items) => items
            .iter()
            .map(|item| match item {
                SelectExpression::Expression(expr, _) if qualified_star_prefix(item).is_none() => {
                    Some((item_name(item)?.to_string(), expr.as_ref()))
                }
                _ => None,
            })
            .collect::<Option<_>>()?,
        ast::SelectClause::ValueConstructor(ast::ValueConstructor::Expression(expr)) => {
            vec![(path_name(expr).unwrap_or("_value").to_string(), expr)]
        }
        ast::SelectClause::ValueConstructor(ast::ValueConstructor::TupleConstructor(tuple)) => tuple
            .key_values
            .iter()
            .map(|(name, expr)| (name.clone(), expr))
            .collect(),
        ast::SelectClause::ValueConstructor(ast::ValueConstructor::ArrayConstructor(array)) => {
            let names = array.values.iter().map(path_name).enumerate();
            let names = names.map(|(index, name)| name.map_or_else(|| unnamed_column(index), str::to_string));
            names.zip(&array.values).collect()
        }
    };
    let last = last_occurrence_indices(&columns, |(name, _)| name);
    Some(last.into_iter().map(|index| columns[index].clone()).collect())
}

/// Points the sort keys of SELECT DISTINCT at the columns that it returns.
struct DistinctBinder<'a> {
    /// The output columns, each with the expression that the query writes for it.
    columns: Vec<(String, &'a Expression)>,
    tables: &'a HashSet<String>,
    /// The grouping below, if there is one.
    compound: Option<&'a CompoundSelectRewrite>,
}

impl DistinctBinder<'_> {
    fn bind(&self, expr: Expression) -> ParseResult<Expression> {
        if matches!(expr, Expression::Value(_)) {
            return Ok(expr);
        }
        let mut columns = self.columns.iter();
        if let Some((name, _)) = columns.find(|(_, selected)| same_expression(&expr, selected, self.tables)) {
            return Ok(column(name));
        }
        if let Some(compound) = self.compound {
            if aggregate_call_parts(&expr).is_some() {
                return Err(ParseError::OrderByNotInDistinct(describe(&expr)));
            }
            if let Some((key, path)) = find_group_key(&expr, &compound.keys, self.tables) {
                return match compound.column_of(key) {
                    Some(item) if single_name(&path).is_some() => Ok(column(&item.name)),
                    // `order_by.rs` resolves a path into a key that is returned.
                    Some(_) => Ok(expr),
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
pub(super) fn rewrite_distinct_order(
    query: &mut ast::SelectStatement,
    compound: Option<&CompoundSelectRewrite>,
    fixed_schema: Option<&crate::execution::log_schema::LogSchema>,
) -> ParseResult<()> {
    let returns_every_key = match (compound, &query.select_clause) {
        (Some(compound), _) => compound.keys.iter().all(|key| compound.column_of(key).is_some()),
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
    let columns = match compound {
        Some(compound) => {
            let columns = compound.columns();
            Some(columns.map(|item| (item.name.clone(), &item.source)).collect())
        }
        None => written_columns(&query.select_clause),
    };
    let (Some(order), Some(columns)) = (&query.order_by_expr_opt, columns) else {
        return Ok(());
    };
    let (_, tables) = resolve_ast_group_keys(query, fixed_schema);
    let binder = DistinctBinder {
        columns,
        tables: &tables,
        compound,
    };
    let mut order = order.clone();
    for term in &mut order.ordering_terms {
        if !is_output_name(&term.expr, binder.columns.iter().map(|(name, _)| name.as_str())) {
            let expr = std::mem::replace(&mut term.expr, Expression::Value(ast::Value::Null));
            term.expr = binder.bind(expr)?;
        }
    }
    query.order_by_expr_opt = Some(order);
    Ok(())
}

/// What ORDER BY reads while an output column has its name: a GROUP BY key, or a column of the SELECT
/// list that a later one replaces. The projection above the grouping computes it as `name`.
pub(super) struct HiddenOrderColumn {
    pub expr: Expression,
    pub name: String,
}

/// Rewrite every expression in ORDER BY that GROUP BY names, alone or inside a larger one, into the
/// column that holds the key: under `SELECT upper(s) AS u ... GROUP BY upper(s)`, `upper(s) || 'x'`
/// becomes `u || 'x'`. Above the grouping the columns inside such an expression are gone, and an
/// output column can have the name of one. A position becomes the column that stands there if a later
/// one takes its name. Returns the columns that ORDER BY reads under names of their own.
///
/// Must run before [`rewrite`] replaces aggregates by their output names, because such a name can
/// be a key's column too: `SELECT k AS x, sum(v) AS k ... GROUP BY k ORDER BY sum(v) + length(k)`.
///
/// `order_by.rs` resolves what is left: the names of output columns and paths into a key. Under
/// SELECT DISTINCT nothing is left to do: [`rewrite_distinct_order`] has bound the keys.
pub(super) fn rewrite_order_group_keys(
    query: &mut ast::SelectStatement,
    compound: Option<&CompoundSelectRewrite>,
    fixed_schema: Option<&crate::execution::log_schema::LogSchema>,
) -> Vec<HiddenOrderColumn> {
    /// `find` returns the column that ORDER BY reads a GROUP BY expression from.
    fn bind(expr: Expression, find: &impl Fn(&Expression) -> Option<Expression>) -> Expression {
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
    let (natural_keys, tables) = resolve_ast_group_keys(query, fixed_schema);
    let group_keys = compound.map_or(&natural_keys, |compound| &compound.keys);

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

    // Where ORDER BY reads each key.
    let mut reserved = reserved_names(query);
    reserved.extend(columns.iter().map(|(name, _)| name.to_string()));
    let mut hidden: Vec<HiddenOrderColumn> = Vec::new();
    let mut hide = |expr: Expression| {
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
    let mut key_columns: HashMap<&str, Expression> = HashMap::new();
    for key in group_keys {
        let key_name = key.key_name.as_str();
        let read_as = if let Some((name, _)) = columns.iter().find(|(_, returned)| *returned == Some(key_name)) {
            name.to_string()
        } else if columns.iter().all(|(name, _)| *name != key_name) {
            key_name.to_string()
        } else {
            hide(column(key_name))
        };
        key_columns.insert(key_name, column(&read_as));
    }
    let find = |expr: &Expression| {
        let (_, path) = find_group_key(expr, group_keys, &tables)?;
        key_columns.get(single_name(&path)?).cloned()
    };

    for term in &mut order.ordering_terms {
        if let Some(replaced) = compound.and_then(|compound| compound.replaced_column_at(&term.expr)) {
            term.expr = column(&hide(replaced.expr.clone()));
        } else if !is_output_name(&term.expr, columns.iter().map(|(name, _)| *name)) {
            let expr = std::mem::replace(&mut term.expr, Expression::Value(ast::Value::Null));
            term.expr = bind(expr, &find);
        }
    }
    hidden.retain(|column| {
        let mut terms = order.ordering_terms.iter();
        terms.any(|term| expr_references_bare_outside_agg(&term.expr, &column.name))
    });
    query.order_by_expr_opt = Some(order);
    hidden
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
            // `bind_select_clause` compares the two as they are written.
            (**expr == key.effective_expr || **expr == column(&key.key_name))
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

/// Bind HAVING and the aggregates of ORDER BY to the columns of the grouping.
pub(super) fn rewrite(
    query: &mut ast::SelectStatement,
    compound: Option<&CompoundSelectRewrite>,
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
    let (natural_keys, tables) = resolve_ast_group_keys(query, fixed_schema);
    let group_keys = compound.map_or(&natural_keys, |compound| &compound.keys);
    let mut reserved = reserved_names(query);
    let mut bindings = Vec::new();
    let group_as = query
        .group_by_exprs_opt
        .as_ref()
        .and_then(|group| group.group_as_clause.clone());
    reserved.extend(group_as.clone());
    let ast::SelectClause::SelectExpressions(selected) = &query.select_clause else {
        unreachable!()
    };
    let mut has_selected_aggregate = false;
    for item in selected {
        let SelectExpression::Expression(expression, _) = item else {
            continue;
        };
        let is_aggregate = aggregate_call_parts(expression).is_some();
        if is_aggregate || group_as.as_ref().is_some_and(|name| **expression == column(name)) {
            has_selected_aggregate |= is_aggregate;
            let position = group_keys.len() + bindings.len();
            let name = item_name(item).map_or_else(|| unnamed_column(position), str::to_string);
            bindings.push((canonical_aggregate(expression), name));
        }
    }
    let computed = bindings.iter().map(|(_, name)| name.clone());
    let names: Vec<String> = group_keys
        .iter()
        .map(|key| key.key_name.clone())
        .chain(computed)
        .collect();
    reserved.extend(names.iter().cloned());
    let mut binder = Binder {
        bindings,
        reserved,
        hidden: vec![],
        added: vec![],
        referenced: HashSet::new(),
    };
    let mut ungrouped = None;
    if let Some(having) = query.having_expr_opt.as_mut() {
        let outputs = match compound {
            Some(compound) => compound
                .items
                .iter()
                .map(|item| (item.name.clone(), item.expr.clone()))
                .collect(),
            None => names.iter().map(|name| (name.clone(), column(name))).collect(),
        };
        let mut having_binder = HavingBinder {
            keys: group_keys,
            tables: &tables,
            group_as: group_as.as_deref(),
            outputs,
            computed: &mut binder,
            ungrouped: None,
        };
        having_binder.bind(&mut having.expr)?;
        ungrouped = having_binder.ungrouped;
        if !binder.hidden.is_empty() && query.group_by_exprs_opt.is_none() && !has_selected_aggregate {
            return Err(ParseError::InvalidHaving(
                "HAVING aggregates require an explicit GROUP BY or an aggregate in SELECT".into(),
            ));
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
        ungrouped,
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
        let rewritten = rewrite(&mut query, None, None).unwrap();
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

    #[test]
    fn expressions_are_the_same_up_to_the_case_of_functions_and_the_table_of_columns() {
        let tables = HashSet::from(["a", "b"].map(str::to_string));
        let parse = |text: &str| {
            let query = select(&format!("select n from a group by {text}"));
            query.group_by_exprs_opt.unwrap().exprs.remove(0).column_expr
        };
        let same = |left: &str, right: &str| same_expression(&parse(left), &parse(right), &tables);
        for (left, right) in [
            ("upper(s)", "UPPER(a.s)"),
            ("a.o.p + 1", "o.p + 1"),
            ("a.items[0]", "items[0]"),
            ("coalesce(a.s, trim(b.s))", "COALESCE(a.s, Trim(s))"),
            ("cast(v as varchar)", "CAST(a.v AS VARCHAR)"),
            (
                "case when v > 1 then 'x' else s end",
                "case when a.v > 1 then 'x' else a.s end",
            ),
            ("upper(s) not in ('A', 'B')", "Upper(a.s) not in ('A', 'B')"),
            ("length(s) between 1 and 3", "LENGTH(s) between 1 and 3"),
            ("not (s is null)", "not (a.s is null)"),
        ] {
            assert!(same(left, right) && same(right, left), "{left} = {right}");
        }
        for (left, right) in [
            ("a.s", "b.s"),
            ("upper(a.s)", "upper(b.s)"),
            ("c.s", "s"),
            ("s", "S"),
            ("s", "s.t"),
            ("items[0]", "items[1]"),
            ("upper(s)", "lower(s)"),
            ("upper(s)", "s"),
            ("v + 1", "v - 1"),
            ("v + 1", "1 + v"),
            ("v + 1", "v + 1.0"),
            ("-v", "+v"),
            ("s = 'b'", "s = 'B'"),
            ("concat(s, 'x')", "concat(s, 'x', 'x')"),
            ("cast(v as varchar)", "cast(v as float)"),
            ("case when v > 1 then s end", "case when v > 1 then s else s end"),
            ("v in (1, 2)", "v not in (1, 2)"),
            ("v in (1, 2)", "v in (1, 2, 3)"),
            ("s is null", "s is missing"),
            ("s like 'b'", "s ilike 'b'"),
            ("v in (select v from b)", "v in (select w from b)"),
        ] {
            assert!(!same(left, right) && !same(right, left), "{left} != {right}");
        }
        // The two have the same parts in the same order.
        let when = |operand: Option<&str>, branches: &[(&str, &str)], else_expr: Option<&str>| {
            Expression::CaseWhenExpression(ast::CaseWhenExpression {
                operand: operand.map(|text| Box::new(parse(text))),
                branches: branches.iter().map(|(when, then)| (parse(when), parse(then))).collect(),
                else_expr: else_expr.map(|text| Box::new(parse(text))),
            })
        };
        let (simple, searched) = (
            when(Some("a"), &[("b", "c")], None),
            when(None, &[("a", "b")], Some("c")),
        );
        assert!(!same_expression(&simple, &searched, &tables));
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
            let compound = rewrite_compound_select(&mut query, None).unwrap();
            let columns = rewrite_order_group_keys(&mut query, compound.as_ref(), None);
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

    #[test]
    fn inner_subquery_aggregates_remain_in_their_own_scope() {
        let mut query = select("select count(*) as n from it having count(*) > (select count(*) from it)");
        let original = query.having_expr_opt.as_ref().unwrap().expr.clone();
        let rewritten = rewrite(&mut query, None, None).unwrap();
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
