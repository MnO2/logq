//! Unified AST expression equivalence, table-qualifier scoping, and `GROUP BY` key resolution.
//!
//! Shared across `SELECT` output naming (`select_names.rs`), `GROUP BY` / `HAVING` / `DISTINCT`
//! rewriting (`having/`), and `ORDER BY` output-path resolution (`order_by.rs`) so every planner
//! phase agrees on when two expressions or column paths refer to the same value.

use super::parser::binder::collect_referenced_input_columns;
use super::parser::from::get_alias_for_ref;
use super::parser::{is_aggregate_name, is_special_form_func};
use crate::execution::log_schema::LogSchema;
use crate::functions::FunctionRegistry;
use crate::syntax::ast::{self, Expression, PathExpr, PathSegment, SelectExpression};
use hashbrown::{HashMap, HashSet};

/// Table aliases visible in a single `SELECT` block, together with whether bare columns can be
/// equated with a single table-qualified column.
#[derive(Debug, Clone, Default)]
pub(in crate::logical) struct TableScope {
    /// Every `FROM` table, unnest, and `AT` index alias in this `SELECT` block.
    pub(in crate::logical) tables: HashSet<String>,
    /// The sole table alias when `FROM` is a single simple table (no `JOIN`, no comma-join,
    /// no path unnest, and no `AT` index alias). Only in this case is `t.col` guaranteed to read
    /// the same value as bare `col`.
    pub(in crate::logical) bare_table: Option<String>,
}

impl TableScope {
    pub(in crate::logical) fn from_from_clause(from_clause: &ast::FromClause) -> Self {
        let mut tables = HashSet::new();
        for table_ref in from_clause.collect_table_references() {
            if let Some(alias) = get_alias_for_ref(table_ref) {
                tables.insert(alias);
            }
            if let Some(idx_name) = &table_ref.at_clause {
                tables.insert(idx_name.clone());
            }
        }
        let bare_table = match from_clause {
            ast::FromClause::Tables(refs) if refs.len() == 1 => {
                let tr = &refs[0];
                if tr.at_clause.is_some() {
                    None
                } else {
                    match &tr.source {
                        // `FROM it.arr AS x` binds `x` to array elements rather than the whole row.
                        ast::TableSource::Path(path) if path.path_segments.len() > 1 => None,
                        _ => get_alias_for_ref(tr),
                    }
                }
            }
            _ => None,
        };
        Self { tables, bare_table }
    }

    pub(in crate::logical) fn from_query(query: &ast::SelectStatement) -> Self {
        Self::from_from_clause(&query.from_clause)
    }

    #[inline]
    pub(in crate::logical) fn bare_table(&self) -> Option<&str> {
        self.bare_table.as_deref()
    }
}

/// Resolved metadata for one `GROUP BY` key in a `SELECT` block.
#[derive(Clone)]
pub(in crate::logical) struct GroupKeyInfo {
    pub(in crate::logical) effective_expr: Expression,
    /// The name of the key's column in the grouping.
    pub(in crate::logical) key_name: String,
    /// The name that `GROUP BY` gives the key: `u` in `GROUP BY upper(s) AS u`.
    pub(in crate::logical) as_name: Option<String>,
    /// The first `SELECT` alias written for this key expression, if any (e.g. `u` in
    /// `SELECT upper(s) AS u, u || '!' ... GROUP BY upper(s)`).
    pub(in crate::logical) select_alias: Option<String>,
    /// The attribute that the key's path ends in when the query gives the key no explicit name
    /// before grouping (`p` in `GROUP BY o.p`). Not set for table-qualified columns in multi-table
    /// queries (`t.id` in `FROM it AS t JOIN r AS u`), where bare `id` is a distinct expression.
    pub(in crate::logical) raw_name: Option<String>,
}

/// The name that `path` starts with, unless that is a table alias of the column that follows.
pub(in crate::logical) fn root<'a>(path: &'a PathExpr, tables: &HashSet<String>) -> Option<&'a str> {
    match path.path_segments.as_slice() {
        [PathSegment::AttrName(table), _, ..] if tables.contains(table) => None,
        [PathSegment::AttrName(name) | PathSegment::ArrayIndex(name, _), ..] => Some(name),
        _ => None,
    }
}

/// `path` with another name at its start.
pub(in crate::logical) fn with_root(path: &PathExpr, name: &str) -> PathExpr {
    let mut path = path.clone();
    if let Some(PathSegment::AttrName(root) | PathSegment::ArrayIndex(root, _)) = path.path_segments.first_mut() {
        *root = name.to_string();
    }
    path
}

/// Replace the leading root segment of `path` with the prefix path `prefix` (preserving any array
/// index on the root segment and all trailing segments).
pub(in crate::logical) fn with_prefix_path(path: &PathExpr, prefix: &PathExpr) -> Option<PathExpr> {
    let (first, rest) = path.path_segments.split_first()?;
    let (prefix_last, prefix_parents) = prefix.path_segments.split_last()?;
    let joined_last = match (prefix_last, first) {
        (_, PathSegment::AttrName(_)) => prefix_last.clone(),
        (PathSegment::AttrName(name), PathSegment::ArrayIndex(_, idx)) => PathSegment::ArrayIndex(name.clone(), *idx),
        _ => return None,
    };
    let segments = prefix_parents
        .iter()
        .cloned()
        .chain(std::iter::once(joined_last))
        .chain(rest.iter().cloned())
        .collect();
    Some(PathExpr::new(segments))
}

/// Whether `path` starts with `bare_table` as a qualifier immediately followed by an attribute or
/// indexed field also named `bare_table` (`t.t`, `t.t.x`, `t.t[0]`). Stripping the qualifier from
/// such a path would conflate attribute `t` with bare `t` (which can refer to the whole-row alias).
pub(in crate::logical) fn is_self_named_qualified(path: &PathExpr, bare_table: Option<&str>) -> bool {
    match (bare_table, path.path_segments.as_slice()) {
        (
            Some(table),
            [
                PathSegment::AttrName(first),
                PathSegment::AttrName(second) | PathSegment::ArrayIndex(second, _),
                ..,
            ],
        ) => first == table && second == table,
        _ => false,
    }
}

/// Strip the sole table qualifier of a single-table query (`t.col` -> `col`), except when the
/// qualified field itself shares the table alias name (`t.t`, `t.t.x`, `t.t[0]`) so bare whole-row
/// alias `t` and column `t.t` remain distinct. In a multi-table query (`bare_table` is `None`),
/// table-qualified and bare paths are distinct expressions and are returned unchanged.
pub(in crate::logical) fn strip_bare_table<'a>(path: &'a PathExpr, bare_table: Option<&str>) -> &'a [PathSegment] {
    match (bare_table, path.path_segments.as_slice()) {
        (Some(table), [PathSegment::AttrName(first), rest @ ..])
            if !rest.is_empty() && first == table && !is_self_named_qualified(path, bare_table) =>
        {
            rest
        }
        (_, segments) => segments,
    }
}

/// Whether evaluating `expr` twice with the same inputs is guaranteed to yield the same value.
/// Built-in aggregates and SQL special forms (`COALESCE`, 2-arg `NULLIF`) are treated as
/// deterministic given deterministic arguments; scalar calls defer to
/// [`FunctionRegistry::is_deterministic`] (so unknown functions, volatile built-ins, and
/// default-registered custom UDFs return `false`). Subqueries return `false` conservatively.
pub(in crate::logical) fn expr_is_deterministic(expr: &Expression, registry: &FunctionRegistry) -> bool {
    match expr {
        Expression::FuncCall(name, args, within) => {
            let is_pure_call = is_aggregate_name(name)
                || (within.is_none() && is_special_form_func(name, args))
                || registry.is_deterministic(name);
            if !is_pure_call {
                return false;
            }
            let args_ok = args.iter().all(|arg| match arg {
                SelectExpression::Star => true,
                SelectExpression::Expression(inner, _) => expr_is_deterministic(inner, registry),
            });
            args_ok
                && within
                    .as_ref()
                    .is_none_or(|w| expr_is_deterministic(&w.ordering_term.expr, registry))
        }
        Expression::DistinctFuncCall(name, args) => {
            if !is_aggregate_name(name) && !registry.is_deterministic(name) {
                return false;
            }
            args.iter().all(|arg| match arg {
                SelectExpression::Star => true,
                SelectExpression::Expression(inner, _) => expr_is_deterministic(inner, registry),
            })
        }
        Expression::Subquery(_)
        | Expression::Exists(_)
        | Expression::InSubquery(_, _)
        | Expression::NotInSubquery(_, _) => false,
        other => {
            let mut deterministic = true;
            other.for_each_child(|child| {
                if deterministic && !expr_is_deterministic(child, registry) {
                    deterministic = false;
                }
            });
            deterministic
        }
    }
}

fn same_select_args(left: &[SelectExpression], right: &[SelectExpression], scope: &TableScope) -> bool {
    left.len() == right.len()
        && left.iter().zip(right).all(|pair| match pair {
            (SelectExpression::Star, SelectExpression::Star) => true,
            (
                SelectExpression::Expression(left_expr, left_alias),
                SelectExpression::Expression(right_expr, right_alias),
            ) => left_alias == right_alias && same_expression(left_expr, right_expr, scope),
            _ => false,
        })
}

/// Whether two expressions are equivalent within `scope`. Function names ignore ASCII case; a
/// column may omit or include its table qualifier only when `scope.bare_table` names the sole
/// table in `FROM` (`upper(s)` and `UPPER(t.s)` in a single-table query, never `t.id` and `id`
/// in a `JOIN`).
pub(in crate::logical) fn same_expression(left: &Expression, right: &Expression, scope: &TableScope) -> bool {
    use Expression::*;
    let same_node = match (left, right) {
        (Column(left), Column(right)) => {
            return strip_bare_table(left, scope.bare_table()) == strip_bare_table(right, scope.bare_table());
        }
        (FuncCall(left, left_args, None), FuncCall(right, right_args, None))
        | (DistinctFuncCall(left, left_args), DistinctFuncCall(right, right_args)) => {
            return left.eq_ignore_ascii_case(right) && same_select_args(left_args, right_args, scope);
        }
        (BinaryOperator(left, ..), BinaryOperator(right, ..)) => left == right,
        (UnaryOperator(left, _), UnaryOperator(right, _)) => left == right,
        (Cast(_, left), Cast(_, right)) => left == right,
        (CaseWhenExpression(left), CaseWhenExpression(right)) => {
            left.operand.is_some() == right.operand.is_some()
                && left.branches.len() == right.branches.len()
                && left.else_expr.is_some() == right.else_expr.is_some()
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
    same_node && left.len() == right.len() && pairs.all(|(left, right)| same_expression(left, right, scope))
}

/// `path` as it is read from the column `name`, which holds `held`, if `path` equals or leads
/// into `held`.
pub(in crate::logical) fn read_from(name: &str, held: &[PathSegment], path: &[PathSegment]) -> Option<PathExpr> {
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

/// Scoped variant of [`read_from`] that strips the sole table qualifier on single-table queries
/// while keeping multi-table qualified and bare paths distinct.
pub(in crate::logical) fn read_from_scoped(
    name: &str,
    held: &PathExpr,
    path: &PathExpr,
    bare_table: Option<&str>,
) -> Option<PathExpr> {
    // Do not rewrite a multi-segment `t.*` path (e.g. `t.t`) as indexing into bare `t`: when a row
    // contains a field named `t`, bare `t` holds that field rather than the enclosing row.
    if let (Some(table), [PathSegment::AttrName(held_name)]) = (bare_table, held.path_segments.as_slice()) {
        if held_name == table && path.path_segments.len() > 1 {
            return None;
        }
    }
    read_from(
        name,
        strip_bare_table(held, bare_table),
        strip_bare_table(path, bare_table),
    )
}

/// The `GROUP BY` key that `expr` is or leads into, and where the grouping holds `expr`: the
/// key's column, or a path into it.
pub(in crate::logical) fn find_group_key<'a>(
    expr: &Expression,
    keys: &'a [GroupKeyInfo],
    scope: &TableScope,
) -> Option<(&'a GroupKeyInfo, PathExpr)> {
    if let Expression::Column(path) = expr {
        // After `GROUP BY k + 1 AS v`, `v` is no longer the input's `v`.
        let named = |name| keys.iter().find(|key| key.as_name.as_deref() == Some(name));
        if let Some(key) = root(path, &scope.tables).and_then(named) {
            return Some((key, with_root(path, &key.key_name)));
        }
    }
    if let Some(key) = keys
        .iter()
        .find(|key| same_expression(expr, &key.effective_expr, scope))
    {
        return Some((key, PathExpr::new(vec![PathSegment::AttrName(key.key_name.clone())])));
    }
    keys.iter().find_map(|key| match (expr, &key.effective_expr) {
        (Expression::Column(path), Expression::Column(held)) => {
            Some((key, read_from_scoped(&key.key_name, held, path, scope.bare_table())?))
        }
        _ => None,
    })
}

/// Resolve `GROUP BY` expressions and canonical key metadata for a `SELECT` block.
pub(in crate::logical) fn resolve_ast_group_keys(
    query: &ast::SelectStatement,
    scope: &TableScope,
    fixed_schema: Option<&LogSchema>,
    has_aggregate: fn(&Expression) -> bool,
) -> Vec<GroupKeyInfo> {
    let referenced_input_columns = collect_referenced_input_columns(query, &scope.tables);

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
            let select_alias = substituted_alias.clone().or_else(|| {
                select_expr_to_alias
                    .iter()
                    .find(|(se, _)| same_expression(se, &effective_expr, scope))
                    .map(|(_, alias)| (*alias).to_string())
            });
            let is_distinct_qualified = matches!(
                &effective_expr,
                Expression::Column(path)
                    if is_self_named_qualified(path, scope.bare_table())
                        || (scope.bare_table.is_none()
                            && path.path_segments.len() >= 2
                            && matches!(
                                path.path_segments.first(),
                                Some(PathSegment::AttrName(first)) if scope.tables.contains(first)
                            ))
            );
            let path_attr = if r.as_clause.is_none() && substituted_alias.is_none() {
                match &effective_expr {
                    Expression::Column(path) if matches!(path.path_segments.last(), Some(PathSegment::AttrName(_))) => {
                        Some(path.unwrap_last())
                    }
                    _ => None,
                }
            } else {
                None
            };
            let raw_name = (!is_distinct_qualified).then_some(()).and(path_attr.clone());
            let key_name = substituted_alias
                .or_else(|| r.as_clause.clone())
                .or_else(|| select_alias.clone())
                .or(path_attr)
                // Selected expressions have names by now (`select_names.rs`): this key is not
                // selected, so its name must not be one that a selected column can have.
                .unwrap_or_else(|| format!("__logq_gk_{}", pos + 1));
            group_keys.push(GroupKeyInfo {
                effective_expr,
                key_name,
                as_name: r.as_clause.clone(),
                select_alias,
                raw_name,
            });
        }
    }
    group_keys
}

fn collect_path_identifiers(path: &PathExpr, out: &mut HashSet<String>) {
    for seg in &path.path_segments {
        if let PathSegment::AttrName(name) | PathSegment::ArrayIndex(name, _) = seg {
            out.insert(name.clone());
        }
    }
}

fn collect_expr_identifiers(expr: &Expression, recurse_subqueries: bool, out: &mut HashSet<String>) {
    match expr {
        Expression::Column(path) => collect_path_identifiers(path, out),
        Expression::FuncCall(_, args, within) => {
            for arg in args {
                if let SelectExpression::Expression(inner, alias) = arg {
                    collect_expr_identifiers(inner, recurse_subqueries, out);
                    if let Some(alias) = alias {
                        out.insert(alias.clone());
                    }
                }
            }
            if let Some(within) = within {
                collect_expr_identifiers(&within.ordering_term.expr, recurse_subqueries, out);
            }
        }
        Expression::DistinctFuncCall(_, args) => {
            for arg in args {
                if let SelectExpression::Expression(inner, alias) = arg {
                    collect_expr_identifiers(inner, recurse_subqueries, out);
                    if let Some(alias) = alias {
                        out.insert(alias.clone());
                    }
                }
            }
        }
        Expression::Subquery(q) | Expression::Exists(q) => {
            if recurse_subqueries {
                collect_query_identifiers(q, out);
            }
        }
        Expression::InSubquery(inner, q) | Expression::NotInSubquery(inner, q) => {
            collect_expr_identifiers(inner, recurse_subqueries, out);
            if recurse_subqueries {
                collect_query_identifiers(q, out);
            }
        }
        other => other.for_each_child(|child| collect_expr_identifiers(child, recurse_subqueries, out)),
    }
}

fn collect_table_ref_identifiers(r: &ast::TableReference, recurse_subqueries: bool, out: &mut HashSet<String>) {
    if let Some(alias) = &r.as_clause {
        out.insert(alias.clone());
    }
    if let Some(at) = &r.at_clause {
        out.insert(at.clone());
    }
    match &r.source {
        ast::TableSource::Path(path) => collect_path_identifiers(path, out),
        ast::TableSource::Subquery(q) => {
            if recurse_subqueries {
                collect_query_identifiers(q, out);
            }
        }
    }
}

fn collect_from_identifiers(from: &ast::FromClause, recurse_subqueries: bool, out: &mut HashSet<String>) {
    match from {
        ast::FromClause::Tables(refs) => {
            for r in refs {
                collect_table_ref_identifiers(r, recurse_subqueries, out);
            }
        }
        ast::FromClause::Join {
            left,
            right,
            condition,
            using_columns,
            ..
        } => {
            collect_from_identifiers(left, recurse_subqueries, out);
            collect_table_ref_identifiers(right, recurse_subqueries, out);
            if let Some(cond) = condition {
                collect_expr_identifiers(cond, recurse_subqueries, out);
            }
            for col in using_columns {
                out.insert(col.clone());
            }
        }
    }
}

/// Collect every column segment, alias, `GROUP AS`, `AT`, and `USING` identifier in a
/// [`ast::SelectStatement`]. Callers choose whether to stay within the single block
/// (`recurse_subqueries = false`, used by `having::reserved_names`) or descend into nested
/// subqueries (`recurse_subqueries = true`, used by `SlotAllocator`).
pub(in crate::logical) fn collect_select_identifiers(
    stmt: &ast::SelectStatement,
    recurse_subqueries: bool,
    out: &mut HashSet<String>,
) {
    match &stmt.select_clause {
        ast::SelectClause::SelectExpressions(items) => {
            for item in items {
                if let SelectExpression::Expression(expr, alias) = item {
                    collect_expr_identifiers(expr, recurse_subqueries, out);
                    if let Some(alias) = alias {
                        out.insert(alias.clone());
                    }
                }
            }
        }
        ast::SelectClause::ValueConstructor(vc) => match vc {
            ast::ValueConstructor::Expression(expr) => collect_expr_identifiers(expr, recurse_subqueries, out),
            ast::ValueConstructor::TupleConstructor(tc) => {
                for (k, expr) in &tc.key_values {
                    out.insert(k.clone());
                    collect_expr_identifiers(expr, recurse_subqueries, out);
                }
            }
            ast::ValueConstructor::ArrayConstructor(ac) => {
                for expr in &ac.values {
                    collect_expr_identifiers(expr, recurse_subqueries, out);
                }
            }
        },
    }
    collect_from_identifiers(&stmt.from_clause, recurse_subqueries, out);
    for filter in [&stmt.where_expr_opt, &stmt.having_expr_opt].into_iter().flatten() {
        collect_expr_identifiers(&filter.expr, recurse_subqueries, out);
    }
    if let Some(group) = &stmt.group_by_exprs_opt {
        for r in &group.exprs {
            collect_expr_identifiers(&r.column_expr, recurse_subqueries, out);
            if let Some(alias) = &r.as_clause {
                out.insert(alias.clone());
            }
        }
        if let Some(alias) = &group.group_as_clause {
            out.insert(alias.clone());
        }
    }
    if let Some(order_by) = &stmt.order_by_expr_opt {
        for term in &order_by.ordering_terms {
            collect_expr_identifiers(&term.expr, recurse_subqueries, out);
        }
    }
}

/// Collect every identifier and alias appearing anywhere in an [`ast::Query`] (including CTEs,
/// set-operation branches, `ORDER BY`, derived tables, and subqueries).
pub(in crate::logical) fn collect_query_identifiers(query: &ast::Query, out: &mut HashSet<String>) {
    match query {
        ast::Query::Select(stmt) => collect_select_identifiers(stmt, true, out),
        ast::Query::SetOp { left, right, .. } => {
            collect_query_identifiers(left, out);
            collect_query_identifiers(right, out);
        }
        ast::Query::Ordered { query, order_by, .. } => {
            collect_query_identifiers(query, out);
            if let Some(order_by) = order_by {
                for term in &order_by.ordering_terms {
                    collect_expr_identifiers(&term.expr, true, out);
                }
            }
        }
        ast::Query::With { ctes, body } => {
            for cte in ctes {
                out.insert(cte.name.clone());
                collect_query_identifiers(&cte.query, out);
            }
            collect_query_identifiers(body, out);
        }
    }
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

    fn parse_expr(text: &str) -> Expression {
        let query = select(&format!("select n from a group by {text}"));
        query.group_by_exprs_opt.unwrap().exprs.remove(0).column_expr
    }

    #[test]
    fn single_table_expressions_ignore_function_case_and_sole_table_qualifier() {
        let scope = TableScope::from_query(&select("select 1 from a"));
        assert_eq!(scope.bare_table(), Some("a"));
        let same = |left: &str, right: &str| same_expression(&parse_expr(left), &parse_expr(right), &scope);
        for (left, right) in [
            ("upper(s)", "UPPER(a.s)"),
            ("a.o.p + 1", "o.p + 1"),
            ("a.items[0]", "items[0]"),
            ("coalesce(a.s, trim(a.s))", "COALESCE(a.s, Trim(s))"),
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
                operand: operand.map(|text| Box::new(parse_expr(text))),
                branches: branches
                    .iter()
                    .map(|(when, then)| (parse_expr(when), parse_expr(then)))
                    .collect(),
                else_expr: else_expr.map(|text| Box::new(parse_expr(text))),
            })
        };
        let (simple, searched) = (
            when(Some("a"), &[("b", "c")], None),
            when(None, &[("a", "b")], Some("c")),
        );
        assert!(!same_expression(&simple, &searched, &scope));
    }

    #[test]
    fn multi_table_expressions_keep_qualified_and_bare_columns_distinct() {
        let scope = TableScope::from_query(&select("select 1 from a join b on a.id = b.id"));
        assert_eq!(scope.bare_table(), None);
        let same = |left: &str, right: &str| same_expression(&parse_expr(left), &parse_expr(right), &scope);

        // Same qualifier with different function case still matches.
        assert!(same("upper(a.s)", "UPPER(a.s)"));
        assert!(same("upper(s)", "UPPER(s)"));
        // Qualified vs bare and cross-table qualifiers are distinct (and equivalence is transitive).
        for (left, right) in [
            ("a.id", "id"),
            ("b.id", "id"),
            ("a.id", "b.id"),
            ("upper(a.s)", "upper(s)"),
            ("coalesce(a.s, trim(b.s))", "COALESCE(a.s, Trim(s))"),
        ] {
            assert!(!same(left, right) && !same(right, left), "{left} != {right}");
        }
    }

    #[test]
    fn func_call_star_arity_and_aliases_stay_distinct() {
        let scope = TableScope::from_query(&select("select 1 from a"));
        let same = |left: &str, right: &str| same_expression(&parse_expr(left), &parse_expr(right), &scope);
        assert!(same("count(*)", "COUNT(*)"));
        assert!(same("count(distinct x)", "COUNT(DISTINCT a.x)"));
        for (left, right) in [
            ("count(*)", "count()"),
            ("count(*)", "count(*, *)"),
            ("count(distinct x)", "count(x)"),
            ("upper('a')", "upper('a', *)"),
            ("upper(*, 'a')", "upper('a', *)"),
        ] {
            assert!(!same(left, right) && !same(right, left), "{left} != {right}");
        }
        let call_with_args = |args| Expression::FuncCall("f".into(), args, None);
        let x = || Box::new(parse_expr("x"));
        assert!(!same_expression(
            &call_with_args(vec![SelectExpression::Expression(x(), Some("a".into()))]),
            &call_with_args(vec![SelectExpression::Expression(x(), Some("b".into()))]),
            &scope,
        ));
        assert!(!same_expression(
            &Expression::DistinctFuncCall("count".into(), vec![SelectExpression::Expression(x(), None)]),
            &Expression::DistinctFuncCall(
                "count".into(),
                vec![SelectExpression::Expression(x(), None), SelectExpression::Star],
            ),
            &scope,
        ));
    }

    #[test]
    fn expr_is_deterministic_respects_registry_volatility() {
        use crate::common::types::Value;
        use crate::functions::{Arity, FunctionDef, NullHandling, Volatility};

        let mut registry = crate::functions::register_all().unwrap();
        registry
            .register(FunctionDef {
                name: "opaque_udf".into(),
                arity: Arity::Exact(0),
                null_handling: NullHandling::Propagate,
                func: Box::new(|_| Ok(Value::Int(1))),
            })
            .unwrap();
        registry
            .register_with_volatility(
                FunctionDef {
                    name: "pure_udf".into(),
                    arity: Arity::Exact(0),
                    null_handling: NullHandling::Propagate,
                    func: Box::new(|_| Ok(Value::Int(1))),
                },
                Volatility::Immutable,
            )
            .unwrap();

        for text in [
            "x",
            "1 + 2",
            "upper(a.s)",
            "coalesce(a.x, 0)",
            "nullif(a.x, 0)",
            "sum(coalesce(x, 0))",
            "count(*)",
            "sum(x)",
            "pure_udf()",
        ] {
            assert!(expr_is_deterministic(&parse_expr(text), &registry), "{text}");
        }
        for text in [
            "random()",
            "rand()",
            "shuffle(arr)",
            "now()",
            "coalesce(random(), 0)",
            "nullif(random(), 0)",
            "coalesce(x, *)",
            "nullif(x)",
            "sum(random())",
            "count(distinct random())",
            "1 + random()",
            "opaque_udf()",
            "sum(opaque_udf())",
            "unknown_fn(x)",
            "v in (select v from b)",
        ] {
            assert!(!expr_is_deterministic(&parse_expr(text), &registry), "{text}");
        }
    }
}
