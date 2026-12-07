//! Bind HAVING aggregates to GroupBy outputs before ordinary expression planning.

use super::parser::{ParseError, ParseResult, is_aggregate_name};
use super::types;
use crate::syntax::ast::{self, Expression, PathExpr, PathSegment, SelectExpression};
use hashbrown::{HashMap, HashSet};

fn visit(expression: &Expression, visitor: &mut impl FnMut(&Expression)) {
    visitor(expression);
    match expression {
        Expression::BinaryOperator(_, left, right)
        | Expression::Like(left, right)
        | Expression::NotLike(left, right)
        | Expression::ILike(left, right)
        | Expression::NotILike(left, right) => {
            visit(left, visitor);
            visit(right, visitor);
        }
        Expression::UnaryOperator(_, inner)
        | Expression::IsNull(inner)
        | Expression::IsNotNull(inner)
        | Expression::IsMissing(inner)
        | Expression::IsNotMissing(inner)
        | Expression::Cast(inner, _) => visit(inner, visitor),
        Expression::In(inner, values) | Expression::NotIn(inner, values) => {
            visit(inner, visitor);
            for value in values {
                visit(value, visitor);
            }
        }
        Expression::InSubquery(inner, _) | Expression::NotInSubquery(inner, _) => {
            visit(inner, visitor);
        }
        Expression::Exists(_) => {}
        Expression::Between(value, lower, upper) | Expression::NotBetween(value, lower, upper) => {
            for child in [value, lower, upper] {
                visit(child, visitor);
            }
        }
        Expression::FuncCall(_, args, within) => {
            for argument in args {
                if let SelectExpression::Expression(inner, _) = argument {
                    visit(inner, visitor);
                }
            }
            if let Some(within) = within {
                visit(&within.ordering_term.expr, visitor);
            }
        }
        Expression::DistinctFuncCall(_, args) => {
            for argument in args {
                if let SelectExpression::Expression(inner, _) = argument {
                    visit(inner, visitor);
                }
            }
        }
        Expression::CaseWhenExpression(case) => {
            for (condition, value) in &case.branches {
                visit(condition, visitor);
                visit(value, visitor);
            }
            if let Some(value) = &case.else_expr {
                visit(value, visitor);
            }
        }
        // A subquery has its own grouping scope and is planned independently.
        Expression::Subquery(_) | Expression::Column(_) | Expression::Value(_) => {}
    }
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
        reserve_path(&reference.path_expr, &mut reserved);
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
        match expression {
            Expression::BinaryOperator(_, left, right)
            | Expression::Like(left, right)
            | Expression::NotLike(left, right)
            | Expression::ILike(left, right)
            | Expression::NotILike(left, right) => {
                self.bind(left, bound_out.as_deref_mut())?;
                self.bind(right, bound_out)?;
            }
            Expression::UnaryOperator(_, inner)
            | Expression::IsNull(inner)
            | Expression::IsNotNull(inner)
            | Expression::IsMissing(inner)
            | Expression::IsNotMissing(inner)
            | Expression::Cast(inner, _) => self.bind(inner, bound_out)?,
            Expression::In(inner, values) | Expression::NotIn(inner, values) => {
                self.bind(inner, bound_out.as_deref_mut())?;
                for value in values {
                    self.bind(value, bound_out.as_deref_mut())?;
                }
            }
            Expression::InSubquery(inner, _) | Expression::NotInSubquery(inner, _) => {
                self.bind(inner, bound_out)?;
            }
            Expression::Exists(_) => {}
            Expression::Between(value, lower, upper) | Expression::NotBetween(value, lower, upper) => {
                self.bind(value, bound_out.as_deref_mut())?;
                self.bind(lower, bound_out.as_deref_mut())?;
                self.bind(upper, bound_out)?;
            }
            Expression::FuncCall(_, args, _) | Expression::DistinctFuncCall(_, args) => {
                for argument in args {
                    if let SelectExpression::Expression(inner, _) = argument {
                        self.bind(inner, bound_out.as_deref_mut())?;
                    }
                }
            }
            Expression::CaseWhenExpression(case) => {
                for (condition, value) in &mut case.branches {
                    self.bind(condition, bound_out.as_deref_mut())?;
                    self.bind(value, bound_out.as_deref_mut())?;
                }
                if let Some(value) = &mut case.else_expr {
                    self.bind(value, bound_out)?;
                }
            }
            Expression::Subquery(_) | Expression::Column(_) | Expression::Value(_) => {}
        }
        Ok(())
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

    fn rewrite_expr(&mut self, expr: &Expression, top_alias: Option<&str>) -> ParseResult<Expression> {
        if aggregate_call_parts(expr).is_some() {
            check_no_nested_aggregates(expr)?;
            let canonical = canonical_aggregate(expr);
            let name = if let Some((_, existing)) = self.agg_bindings.iter().find(|(c, _)| c == &canonical) {
                existing.clone()
            } else {
                let preferred = top_alias.and_then(|a| self.preferred_agg_aliases.get(a).and_then(|v| v.clone()));
                let name = self.alloc_agg_name(preferred.as_deref());
                self.agg_bindings.push((canonical, name.clone()));
                self.inner_select
                    .push(SelectExpression::Expression(Box::new(expr.clone()), Some(name.clone())));
                name
            };
            return Ok(Expression::Column(PathExpr::new(vec![PathSegment::AttrName(name)])));
        }

        if let Some(key_name) = match_group_key_exact(expr, self.keys, self.local_aliases) {
            return Ok(Expression::Column(PathExpr::new(vec![PathSegment::AttrName(key_name)])));
        }

        if let Some(ga) = self.group_as {
            if let Expression::Column(path) = expr {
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
                    return Ok(expr.clone());
                }
            }
        }

        Ok(match expr {
            Expression::Column(path) => {
                if let Some(rebuilt) = match_group_key_prefix(path, self.keys, self.local_aliases) {
                    Expression::Column(rebuilt)
                } else {
                    return Err(ParseError::GroupByFieldsMismatch);
                }
            }
            Expression::Value(_) | Expression::Subquery(_) | Expression::Exists(_) => expr.clone(),
            Expression::BinaryOperator(op, l, r) => Expression::BinaryOperator(
                op.clone(),
                Box::new(self.rewrite_expr(l, None)?),
                Box::new(self.rewrite_expr(r, None)?),
            ),
            Expression::UnaryOperator(op, inner) => {
                Expression::UnaryOperator(op.clone(), Box::new(self.rewrite_expr(inner, None)?))
            }
            Expression::FuncCall(name, args, within) => {
                let new_args = args
                    .iter()
                    .map(|arg| match arg {
                        SelectExpression::Star => Ok(SelectExpression::Star),
                        SelectExpression::Expression(inner, alias) => Ok(SelectExpression::Expression(
                            Box::new(self.rewrite_expr(inner, None)?),
                            alias.clone(),
                        )),
                    })
                    .collect::<ParseResult<Vec<_>>>()?;
                Expression::FuncCall(name.clone(), new_args, within.clone())
            }
            Expression::DistinctFuncCall(name, args) => {
                let new_args = args
                    .iter()
                    .map(|arg| match arg {
                        SelectExpression::Star => Ok(SelectExpression::Star),
                        SelectExpression::Expression(inner, alias) => Ok(SelectExpression::Expression(
                            Box::new(self.rewrite_expr(inner, None)?),
                            alias.clone(),
                        )),
                    })
                    .collect::<ParseResult<Vec<_>>>()?;
                Expression::DistinctFuncCall(name.clone(), new_args)
            }
            Expression::CaseWhenExpression(cwe) => {
                let branches = cwe
                    .branches
                    .iter()
                    .map(|(c, t)| Ok((self.rewrite_expr(c, None)?, self.rewrite_expr(t, None)?)))
                    .collect::<ParseResult<Vec<_>>>()?;
                let else_expr = cwe
                    .else_expr
                    .as_ref()
                    .map(|e| self.rewrite_expr(e, None).map(Box::new))
                    .transpose()?;
                Expression::CaseWhenExpression(ast::CaseWhenExpression { branches, else_expr })
            }
            Expression::IsNull(inner) => Expression::IsNull(Box::new(self.rewrite_expr(inner, None)?)),
            Expression::IsNotNull(inner) => Expression::IsNotNull(Box::new(self.rewrite_expr(inner, None)?)),
            Expression::IsMissing(inner) => Expression::IsMissing(Box::new(self.rewrite_expr(inner, None)?)),
            Expression::IsNotMissing(inner) => Expression::IsNotMissing(Box::new(self.rewrite_expr(inner, None)?)),
            Expression::Like(l, r) => Expression::Like(
                Box::new(self.rewrite_expr(l, None)?),
                Box::new(self.rewrite_expr(r, None)?),
            ),
            Expression::NotLike(l, r) => Expression::NotLike(
                Box::new(self.rewrite_expr(l, None)?),
                Box::new(self.rewrite_expr(r, None)?),
            ),
            Expression::ILike(l, r) => Expression::ILike(
                Box::new(self.rewrite_expr(l, None)?),
                Box::new(self.rewrite_expr(r, None)?),
            ),
            Expression::NotILike(l, r) => Expression::NotILike(
                Box::new(self.rewrite_expr(l, None)?),
                Box::new(self.rewrite_expr(r, None)?),
            ),
            Expression::In(inner, vals) => Expression::In(
                Box::new(self.rewrite_expr(inner, None)?),
                vals.iter()
                    .map(|v| self.rewrite_expr(v, None))
                    .collect::<ParseResult<Vec<_>>>()?,
            ),
            Expression::NotIn(inner, vals) => Expression::NotIn(
                Box::new(self.rewrite_expr(inner, None)?),
                vals.iter()
                    .map(|v| self.rewrite_expr(v, None))
                    .collect::<ParseResult<Vec<_>>>()?,
            ),
            Expression::InSubquery(inner, sub) => {
                Expression::InSubquery(Box::new(self.rewrite_expr(inner, None)?), sub.clone())
            }
            Expression::NotInSubquery(inner, sub) => {
                Expression::NotInSubquery(Box::new(self.rewrite_expr(inner, None)?), sub.clone())
            }
            Expression::Between(v, lo, hi) => Expression::Between(
                Box::new(self.rewrite_expr(v, None)?),
                Box::new(self.rewrite_expr(lo, None)?),
                Box::new(self.rewrite_expr(hi, None)?),
            ),
            Expression::NotBetween(v, lo, hi) => Expression::NotBetween(
                Box::new(self.rewrite_expr(v, None)?),
                Box::new(self.rewrite_expr(lo, None)?),
                Box::new(self.rewrite_expr(hi, None)?),
            ),
            Expression::Cast(inner, ty) => Expression::Cast(Box::new(self.rewrite_expr(inner, None)?), ty.clone()),
        })
    }
}

/// Detect and rewrite `SELECT` lists containing compound aggregate expressions (e.g.,
/// `round(avg(lat), 2)`, `sum(err) * 100.0 / count(*)`, `upper(k)`) into an inner `GroupBy`
/// over bare keys and bare aggregates plus a post-`GroupBy`/`HAVING` `Map`.
///
/// Returns `Ok(None)` when every `SELECT` item is already a bare aggregate, bare group key,
/// or `GROUP AS` reference, leaving all existing plans unchanged.
pub(super) fn rewrite_compound_select(query: &mut ast::SelectStatement) -> ParseResult<Option<CompoundSelectRewrite>> {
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

    let local_aliases: HashSet<String> = query
        .from_clause
        .collect_table_references()
        .into_iter()
        .map(|tr| tr.as_clause.clone().unwrap_or_else(|| tr.path_expr.unwrap_last()))
        .collect();
    let group_as = query
        .group_by_exprs_opt
        .as_ref()
        .and_then(|gb| gb.group_as_clause.as_deref());

    let mut select_alias_to_expr: HashMap<String, Expression> = HashMap::new();
    let mut select_expr_to_alias: Vec<(&Expression, &str)> = Vec::new();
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

    let mut group_keys: Vec<GroupKeyInfo> = Vec::new();
    if let Some(gb) = &query.group_by_exprs_opt {
        for (pos, r) in gb.exprs.iter().enumerate() {
            let mut effective_expr = r.column_expr.clone();
            let mut substituted_alias: Option<String> = None;
            if r.as_clause.is_none() {
                if let Expression::Column(path) = &effective_expr {
                    if let [PathSegment::AttrName(name)] = path.path_segments.as_slice() {
                        if let Some(aliased) = select_alias_to_expr.get(name) {
                            substituted_alias = Some(name.clone());
                            effective_expr = aliased.clone();
                        }
                    }
                }
            }
            let key_name = substituted_alias
                .or_else(|| r.as_clause.clone())
                .or_else(|| {
                    select_expr_to_alias
                        .iter()
                        .find(|(se, _)| *se == &effective_expr)
                        .map(|(_, alias)| (*alias).to_string())
                })
                .unwrap_or_else(|| match &effective_expr {
                    Expression::Column(path) if matches!(path.path_segments.last(), Some(PathSegment::AttrName(_))) => {
                        path.unwrap_last()
                    }
                    _ => format!("_{}", pos + 1),
                });
            group_keys.push(GroupKeyInfo {
                effective_expr,
                key_name,
            });
        }
    }

    let needs_rewrite = select_exprs.iter().any(|se| match se {
        SelectExpression::Star => false,
        SelectExpression::Expression(expr, _) => {
            if aggregate_call_parts(expr).is_some() {
                return false;
            }
            if has_aggregate(expr) {
                return true;
            }
            if let Some(ga) = group_as {
                if matches!(
                    expr.as_ref(),
                    Expression::Column(path)
                        if matches!(path.path_segments.as_slice(), [PathSegment::AttrName(v)] if v == ga)
                ) {
                    return false;
                }
            }
            if match_group_key_exact(expr, &group_keys, &local_aliases).is_some() {
                return false;
            }
            // Compound non-aggregate expression alongside GROUP BY or an aggregate
            // (e.g. `SELECT upper(k), count(*) ... GROUP BY k` or `SELECT 1, count(*) ...`).
            // Bare non-key columns fall through to the existing `GroupByFieldsMismatch` check.
            !matches!(expr.as_ref(), Expression::Column(_))
        }
    });

    if !needs_rewrite {
        return Ok(None);
    }

    if select_exprs.iter().any(|se| matches!(se, SelectExpression::Star)) {
        return Err(ParseError::StarGroupByUnsupported);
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
    for (pos, se) in orig_select.iter().enumerate() {
        let SelectExpression::Expression(expr, alias_opt) = se else {
            unreachable!("checked no Star above");
        };
        let passthrough_key = match_group_key_exact(expr, &group_keys, &local_aliases);
        let final_name = alias_opt
            .clone()
            .or_else(|| passthrough_key.clone())
            .or_else(|| match expr.as_ref() {
                Expression::Column(path) if matches!(path.path_segments.last(), Some(PathSegment::AttrName(_))) => {
                    Some(path.unwrap_last())
                }
                _ => None,
            })
            .unwrap_or_else(|| format!("_{}", pos + 1));
        let post_expr = binder.rewrite_expr(expr, alias_opt.as_deref())?;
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
    query.select_clause = ast::SelectClause::SelectExpressions(binder.inner_select);

    Ok(Some(CompoundSelectRewrite { items, inner_names }))
}

pub(super) fn rewrite(query: &mut ast::SelectStatement) -> ParseResult<HavingRewrite> {
    let order_has_agg = query
        .order_by_expr_opt
        .as_ref()
        .is_some_and(|order| order.ordering_terms.iter().any(|t| has_aggregate(&t.expr)));
    if query.having_expr_opt.is_none() && !order_has_agg {
        return Ok(HavingRewrite::default());
    }
    let ast::SelectClause::SelectExpressions(selected) = &query.select_clause else {
        if order_has_agg {
            return Err(ParseError::InvalidArguments(
                "ORDER BY aggregates require an explicit GROUP BY or an aggregate in SELECT".into(),
            ));
        }
        if query.having_expr_opt.as_ref().is_some_and(|h| has_aggregate(&h.expr)) {
            return Err(ParseError::InvalidArguments(
                "HAVING aggregates are not supported with SELECT VALUE".into(),
            ));
        }
        return Ok(HavingRewrite::default());
    };
    let mut reserved = reserved_names(query);
    let mut output_counts: HashMap<String, usize> = HashMap::new();
    let mut bindings = Vec::new();
    let group_count = query.group_by_exprs_opt.as_ref().map_or(0, |group| group.exprs.len());
    let group_as_var = query
        .group_by_exprs_opt
        .as_ref()
        .and_then(|group| group.group_as_clause.as_deref());
    // Mirror `resolve_group_by_keys`: a non-aggregate aliased SELECT expression supplies the
    // output name for a matching unaliased GROUP BY expression.
    let mut select_expr_to_alias: Vec<(&Expression, &str)> = Vec::new();
    for item in selected {
        if let SelectExpression::Expression(expr, Some(alias)) = item {
            if aggregate_call_parts(expr).is_none() {
                select_expr_to_alias.push((expr.as_ref(), alias.as_str()));
            }
        }
    }
    if let Some(group) = &query.group_by_exprs_opt {
        for (position, reference) in group.exprs.iter().enumerate() {
            reserve_expression(&reference.column_expr, &mut reserved);
            let name = reference
                .as_clause
                .clone()
                .or_else(|| {
                    select_expr_to_alias
                        .iter()
                        .find(|(se, _)| *se == &reference.column_expr)
                        .map(|(_, alias)| (*alias).to_string())
                })
                .unwrap_or_else(|| match &reference.column_expr {
                    Expression::Column(path) if matches!(path.path_segments.last(), Some(PathSegment::AttrName(_))) => {
                        path.unwrap_last()
                    }
                    _ => format!("_{}", position + 1),
                });
            reserved.insert(name.clone());
            *output_counts.entry(name).or_default() += 1;
        }
        if let Some(name) = &group.group_as_clause {
            reserved.insert(name.clone());
        }
    }
    let mut agg_slot_count = 0usize;
    for selected in selected {
        if let SelectExpression::Expression(expression, alias) = selected {
            reserve_expression(expression, &mut reserved);
            if let Some(alias) = alias {
                reserved.insert(alias.clone());
            }
            if aggregate_call_parts(expression).is_some() {
                let name = alias
                    .clone()
                    .unwrap_or_else(|| format!("_{}", group_count + agg_slot_count + 1));
                agg_slot_count += 1;
                *output_counts.entry(name.clone()).or_default() += 1;
                bindings.push((canonical_aggregate(expression), name));
            } else if let Some(group_as) = group_as_var {
                if matches!(
                    expression.as_ref(),
                    Expression::Column(path)
                        if matches!(path.path_segments.as_slice(), [PathSegment::AttrName(v)] if v == group_as)
                ) {
                    let name = alias.clone().unwrap_or_else(|| group_as.to_string());
                    agg_slot_count += 1;
                    *output_counts.entry(name).or_default() += 1;
                }
            }
        }
    }
    if let Some(having) = &query.having_expr_opt {
        reserve_expression(&having.expr, &mut reserved);
    }
    if let Some(filter) = &query.where_expr_opt {
        reserve_expression(&filter.expr, &mut reserved);
    }
    if let Some(order) = &query.order_by_expr_opt {
        for term in &order.ordering_terms {
            reserve_expression(&term.expr, &mut reserved);
        }
    }
    for reference in query.from_clause.collect_table_references() {
        reserve_path(&reference.path_expr, &mut reserved);
        for alias in [&reference.as_clause, &reference.at_clause].into_iter().flatten() {
            reserved.insert(alias.clone());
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
            return Err(ParseError::InvalidArguments(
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
            return Err(ParseError::InvalidArguments(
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
                .unwrap_or_else(|| format!("_{}", fields.len() + index + 1))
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
        let rewritten = rewrite(&mut query).unwrap();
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
    fn inner_subquery_aggregates_remain_in_their_own_scope() {
        let mut query = select("select count(*) as n from it having count(*) > (select count(*) from it)");
        let original = query.having_expr_opt.as_ref().unwrap().expr.clone();
        let rewritten = rewrite(&mut query).unwrap();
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
