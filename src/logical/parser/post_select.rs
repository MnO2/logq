//! Post-SELECT clauses (`DISTINCT`, `ORDER BY`, `OFFSET`, `LIMIT`) and output-column tracking.

use super::PlanCtx;
use super::binder::{
    check_not_correlated, derive_plan_ctx, fixed_schema_for_ctx, input_first_path_fallback, map_order_expr_columns,
    parsing_with_aliases, push_hidden_expr, rewrite_scan_order_expr_for_post, scan_order_expr_needs_post,
    validate_input_column,
};
use super::error::{ParseError, ParseResult};
use super::expr::{parse_ordering, parse_value_expression_ctx};
use super::group_by::SelectPlanState;
use crate::common::types::SlotCollapseRule;
use crate::common::unnamed_column;
use crate::execution::log_schema::LogSchema;
use crate::logical::{order_by, types};
use crate::syntax::ast::{self, PathExpr, PathSegment};
use hashbrown::HashSet;

pub(super) struct PostSelectClauses<'a> {
    pub(super) order_by: Option<ast::OrderByExpression>,
    pub(super) offset: Option<ast::OffsetExpression>,
    pub(super) limit: Option<ast::LimitExpression>,
    pub(super) distinct: bool,
    pub(super) aggregate: bool,
    /// True for `Query::Ordered` (set operations / parenthesized queries) where `ORDER BY`
    /// evaluates strictly on the child query's output rows rather than raw table inputs.
    pub(super) post_only_scope: bool,
    /// Pending internal slot-group collapse rules for an enclosing set operation's dynamic
    /// `Query::Ordered` child, rewritten using `Formula::SlotGroupIs` so sorting resolves tagged
    /// rows by provenance without touching untagged user columns.
    pub(super) pending_collapse_rules: &'a [SlotCollapseRule],
    /// Hidden aggregate or unselected `GROUP BY` columns kept alive through `HAVING` for
    /// `ORDER BY` expressions.
    pub(super) order_agg_hidden: Vec<String>,
    /// Output column names in `SELECT` clause order for aggregate queries, so positional
    /// `ORDER BY 1, 2` follows `SELECT` order even when aggregates precede `GROUP BY` keys.
    pub(super) positional_names: Option<Vec<String>>,
    /// Distinct internal slot names 1-to-1 with `output_columns` when a set-operation branch has
    /// duplicate aliases and must preserve every positional column through `DISTINCT` / `ORDER BY`
    /// / `LIMIT` before outer alignment.
    pub(super) slot_names: Option<&'a [String]>,
    /// Local `FROM` table aliases of this query block (disambiguates `table_alias.col` vs
    /// `computed_alias.sub` in `ORDER BY`).
    pub(super) table_aliases: &'a HashSet<String>,
    /// Sole table alias when `FROM` is a single simple table, allowing `t.col` == `col`.
    pub(super) bare_table: Option<&'a str>,
}

/// The number of columns a plan returns when its SELECT list fixes it (no `*`), as
/// `semi_join::static_output_arity` computes it for the physical plan.
pub(super) fn output_arity(node: &types::Node) -> Option<usize> {
    match node {
        types::Node::Map(named_list, _) => {
            (!named_list.iter().any(types::Named::is_non_expression)).then_some(named_list.len())
        }
        types::Node::GroupBy(keys, aggregates, _) => Some(keys.len() + aggregates.len()),
        types::Node::Filter(_, child)
        | types::Node::Limit(_, child)
        | types::Node::Offset(_, child)
        | types::Node::OrderBy(_, _, child)
        | types::Node::Distinct(child) => output_arity(child),
        types::Node::Union(left, right, _) => {
            crate::common::union_single_column_arity(output_arity(left), output_arity(right))
        }
        types::Node::Intersect(left, _, _, _) | types::Node::Except(left, _, _, _) => output_arity(left),
        _ => None,
    }
}

pub(super) fn build_output_columns(
    select_columns: bool,
    aggregate: bool,
    state: &SelectPlanState,
    having_hidden: &[String],
    order_agg_hidden: &[String],
) -> Option<Vec<order_by::OutputColumn>> {
    select_columns.then(|| {
        if aggregate {
            let keys = state
                .resolved_group_by
                .iter()
                .map(|key| order_by::OutputColumn::new(key.name.clone(), &key.expr));
            let aggregates =
                state
                    .named_aggregates
                    .iter()
                    .enumerate()
                    .map(|(index, aggregate)| order_by::OutputColumn {
                        name: aggregate
                            .name_opt
                            .clone()
                            .unwrap_or_else(|| unnamed_column(state.resolved_group_by.len() + index)),
                        path: None,
                        expr: None,
                    });
            keys.chain(aggregates)
                .filter(|column| !having_hidden.contains(&column.name) && !order_agg_hidden.contains(&column.name))
                .collect()
        } else {
            state
                .named_list
                .iter()
                .enumerate()
                .map(|(position, named)| match named {
                    types::Named::Expression(expression, name) => order_by::OutputColumn::new(
                        name.clone().unwrap_or_else(|| unnamed_column(position)),
                        expression,
                    ),
                    types::Named::Star
                    | types::Named::Hidden(_, _)
                    | types::Named::DropHidden(_)
                    | types::Named::QualifiedStar(_)
                    | types::Named::TagSlotGroup(_)
                    | types::Named::CollapseSlots(_) => {
                        unreachable!("a SELECT list without `*`")
                    }
                })
                .collect()
        }
    })
}

/// Classification of dynamic (`output_columns.is_none()`) `SELECT` `Map` shapes for `ORDER BY`
/// scoping, replacing multiple interacting booleans.
enum DynamicStarScope {
    /// Static `output_columns` or non-`Map` input (e.g. heterogeneous set operation).
    None,
    /// Single `SELECT *` with no extra projections.
    PureStar,
    /// `SELECT *, <extra>` (contains `*` plus additional expressions or `QualifiedStar`).
    StarWithExtras,
    /// `SELECT x.* [, <extra>]` without bare `*`: tracks which table aliases were expanded
    /// plus any explicit `SELECT` expressions so unexpanded table aliases are rejected under
    /// `DISTINCT` and projected from input before `Map` strips table scopes.
    QualifiedStarOnly {
        expanded_aliases: HashSet<String>,
        explicit_outputs: Vec<order_by::OutputColumn>,
    },
}

impl DynamicStarScope {
    fn from_root(root: &types::Node, table_aliases: &HashSet<String>) -> Self {
        let map_node = match root {
            types::Node::Distinct(inner) => inner.as_ref(),
            other => other,
        };
        let types::Node::Map(items, _) = map_node else {
            return Self::None;
        };
        let has_star = items.iter().any(|n| matches!(n, types::Named::Star));
        let has_qstar = items.iter().any(|n| matches!(n, types::Named::QualifiedStar(_)));
        if has_star {
            if items.len() == 1 {
                Self::PureStar
            } else {
                Self::StarWithExtras
            }
        } else if has_qstar {
            let mut expanded_aliases = HashSet::new();
            let mut explicit_outputs = Vec::new();
            for (pos, item) in items.iter().enumerate() {
                match item {
                    types::Named::QualifiedStar(prefix) => {
                        if let [PathSegment::AttrName(alias)] = prefix.path_segments.as_slice() {
                            if table_aliases.contains(alias) {
                                expanded_aliases.insert(alias.clone());
                            }
                        }
                    }
                    types::Named::Expression(expr, name_opt) => {
                        let name = name_opt.clone().unwrap_or_else(|| unnamed_column(pos));
                        explicit_outputs.push(order_by::OutputColumn::new(name, expr));
                    }
                    types::Named::Star
                    | types::Named::Hidden(_, _)
                    | types::Named::DropHidden(_)
                    | types::Named::TagSlotGroup(_)
                    | types::Named::CollapseSlots(_) => {}
                }
            }
            Self::QualifiedStarOnly {
                expanded_aliases,
                explicit_outputs,
            }
        } else {
            Self::None
        }
    }

    fn is_pure_star(&self) -> bool {
        matches!(self, Self::PureStar)
    }

    fn is_qualified_star_only(&self) -> bool {
        matches!(self, Self::QualifiedStarOnly { .. })
    }
}

/// Mutable state used while binding `ORDER BY` terms and injecting hidden sort columns.
struct OrderByBinder<'a> {
    plan_ctx: &'a PlanCtx<'a>,
    output_columns: Option<&'a [order_by::OutputColumn]>,
    column_index: Option<order_by::ColumnIndex<'a>>,
    positional_names: &'a Option<Vec<String>>,
    slot_names: Option<&'a [String]>,
    order_agg_hidden: &'a [String],
    table_aliases: &'a HashSet<String>,
    bare_table: Option<&'a str>,
    fixed_schema: Option<LogSchema>,
    distinct: bool,
    aggregate: bool,
    post_scope_only: bool,
    pending_collapse_rewriter: super::setop::PendingCollapseRewriter,
    star_scope: DynamicStarScope,
    /// Input expressions projected as hidden columns inside the SELECT `Map`.
    select_hidden: Vec<(types::Expression, String)>,
    /// Post-output expressions projected as hidden columns in a `Map` above `GroupBy`/`Distinct`/`Map`.
    post_hidden: Vec<(types::Expression, String)>,
    /// Augmented aliases visible when parsing post-output expressions.
    post_aliases: std::collections::HashSet<String>,
    /// Out-of-band hidden key names to remove via `Named::DropHidden` when output schema is dynamic.
    dynamic_hidden_names: Vec<String>,
}

impl<'a> OrderByBinder<'a> {
    fn map_output_path(&self, path: PathExpr) -> PathExpr {
        let (Some(slots), Some(columns)) = (self.slot_names, self.output_columns) else {
            return path;
        };
        let first = match path.path_segments.first() {
            Some(PathSegment::AttrName(name) | PathSegment::ArrayIndex(name, _)) => name.as_str(),
            _ => return path,
        };
        let idx = self
            .column_index
            .as_ref()
            .and_then(|ci| ci.last(first))
            .or_else(|| columns.iter().rposition(|c| c.name == first));
        match idx {
            Some(idx) => super::super::expr_match::with_root(&path, &slots[idx]),
            None => path,
        }
    }

    /// Under `DISTINCT` / `GROUP BY` / `Query::Ordered`, raw input columns are no longer in scope.
    /// An array-indexed alias path (`SELECT v AS z ... ORDER BY z[0]`) cannot name a table
    /// qualifier, so resolve it against the matching output column (matching DuckDB and computed
    /// aliases like `split(s, ',') AS z`), while keeping dotted `m AS n ... ORDER BY n.x` rejected.
    fn resolve_post_scope_array_alias(&self, key: &PathExpr) -> Option<PathExpr> {
        let PathSegment::ArrayIndex(first, _) = key.path_segments.first()? else {
            return None;
        };
        let columns = self.output_columns?;
        let idx = self.column_index.as_ref()?.last(first)?;
        let target = self
            .slot_names
            .filter(|s| s.len() == columns.len())
            .map_or(columns[idx].name.as_str(), |s| s[idx].as_str());
        Some(super::super::expr_match::with_root(key, target))
    }

    fn resolve_positional_term(&mut self, pos: i64) -> ParseResult<PathExpr> {
        if let Some(slots) = self.slot_names {
            if pos < 1 || (pos as usize) > slots.len() {
                return Err(ParseError::InvalidOrderBy(format!(
                    "ORDER BY position {pos} is out of range (1..={})",
                    slots.len()
                )));
            }
            return Ok(PathExpr::new(vec![PathSegment::AttrName(
                slots[(pos as usize) - 1].clone(),
            )]));
        }
        if let Some(names) = self.positional_names {
            if pos < 1 || (pos as usize) > names.len() {
                return Err(ParseError::InvalidOrderBy(format!(
                    "ORDER BY position {pos} is out of range (1..={})",
                    names.len()
                )));
            }
            return Ok(PathExpr::new(vec![PathSegment::AttrName(
                names[(pos as usize) - 1].clone(),
            )]));
        }
        let Some(columns) = self.output_columns.filter(|cols| !cols.is_empty()) else {
            return Err(ParseError::InvalidOrderBy(
                "ORDER BY position cannot be used with SELECT * or heterogeneous set operations".into(),
            ));
        };
        if pos < 1 || (pos as usize) > columns.len() {
            return Err(ParseError::InvalidOrderBy(format!(
                "ORDER BY position {pos} is out of range (1..={})",
                columns.len()
            )));
        }
        let idx = (pos as usize) - 1;
        let target = &columns[idx];
        let is_effective = columns.iter().rposition(|c| c.name == target.name) == Some(idx);
        if is_effective || self.post_scope_only {
            Ok(PathExpr::new(vec![PathSegment::AttrName(target.name.clone())]))
        } else if let Some(ref expr) = target.expr {
            let deduplicate = expr.is_deterministic(&self.plan_ctx.parsing.registry);
            Ok(push_hidden_expr(
                &mut self.select_hidden,
                expr.clone(),
                columns,
                self.order_agg_hidden,
                "__order_",
                deduplicate,
            ))
        } else {
            Ok(PathExpr::new(vec![PathSegment::AttrName(target.name.clone())]))
        }
    }

    /// Store a hidden sort expression in `Record::hidden` (out-of-band from user `variables`) and
    /// return a [`PathSegment::Hidden`] path targeting it so arbitrary JSON keys (including
    /// `\u0000`) are never overwritten or deleted.
    fn push_dynamic_hidden(&mut self, in_select: bool, expr: types::Expression, prefix: &str) -> PathExpr {
        let target = if in_select {
            &mut self.select_hidden
        } else {
            &mut self.post_hidden
        };
        let deduplicate = expr.is_deterministic(&self.plan_ctx.parsing.registry);
        let path = push_hidden_expr(target, expr, &[], &self.dynamic_hidden_names, prefix, deduplicate);
        let name = path.unwrap_last();
        if !self.dynamic_hidden_names.contains(&name) {
            self.dynamic_hidden_names.push(name.clone());
        }
        PathExpr::new(vec![PathSegment::Hidden(name)])
    }

    fn project_star_input(&mut self, path: &PathExpr) -> PathExpr {
        self.push_dynamic_hidden(true, types::Expression::Variable(path.clone()), "__order_in_")
    }

    fn rewrite_qualified_star_order_expr(
        &mut self,
        expr: &ast::Expression,
        output_first_bare: bool,
    ) -> ParseResult<ast::Expression> {
        match expr {
            ast::Expression::Column(path) => {
                check_not_correlated(self.plan_ctx, path)?;
                let is_table_qualified = path.path_segments.len() >= 2
                    && matches!(
                        path.path_segments.first(),
                        Some(PathSegment::AttrName(alias)) if self.table_aliases.contains(alias)
                    );
                if is_table_qualified {
                    let hidden = self.project_star_input(path);
                    return Ok(ast::Expression::Column(hidden));
                }
                validate_input_column(self.plan_ctx, path)?;
                if output_first_bare {
                    if let [PathSegment::AttrName(name)] = path.path_segments.as_slice() {
                        let output_only = matches!(
                            &self.star_scope,
                            DynamicStarScope::QualifiedStarOnly {
                                expanded_aliases,
                                explicit_outputs,
                            } if (self.table_aliases.len() > 1
                                && !expanded_aliases.is_empty()
                                && expanded_aliases.len() < self.table_aliases.len())
                                || explicit_outputs.iter().any(|o| o.name == *name)
                        );
                        if output_only {
                            return Ok(ast::Expression::Column(path.clone()));
                        }
                        let hidden = self.project_star_input(path);
                        Ok(ast::Expression::CaseWhenExpression(ast::CaseWhenExpression {
                            operand: None,
                            branches: vec![(
                                ast::Expression::IsNotMissing(Box::new(ast::Expression::Column(path.clone()))),
                                ast::Expression::Column(path.clone()),
                            )],
                            else_expr: Some(Box::new(ast::Expression::Column(hidden))),
                        }))
                    } else {
                        Ok(input_first_path_fallback(path, &mut |p| self.project_star_input(p)))
                    }
                } else {
                    Ok(input_first_path_fallback(path, &mut |p| self.project_star_input(p)))
                }
            }
            other => other
                .clone()
                .try_map_children(|child| self.rewrite_qualified_star_order_expr(&child, false)),
        }
    }

    fn push_star_post_expr(&mut self, rewritten: &ast::Expression) -> ParseResult<PathExpr> {
        let post_parsing = parsing_with_aliases(self.plan_ctx, self.post_aliases.clone());
        let post_ctx = derive_plan_ctx(self.plan_ctx, &post_parsing);
        let logical_expr = self
            .pending_collapse_rewriter
            .rewrite_expr(*parse_value_expression_ctx(&post_ctx, rewritten)?);
        Ok(self.push_dynamic_hidden(false, logical_expr, "__order_post_"))
    }

    fn resolve_distinct_star_path(&self, path: &PathExpr) -> ParseResult<PathExpr> {
        check_not_correlated(self.plan_ctx, path)?;
        if path.path_segments.len() >= 2 {
            if let Some(PathSegment::AttrName(alias)) = path.path_segments.first() {
                if self.table_aliases.contains(alias) {
                    return match &self.star_scope {
                        DynamicStarScope::PureStar | DynamicStarScope::StarWithExtras => {
                            Ok(PathExpr::new(path.path_segments[1..].to_vec()))
                        }
                        DynamicStarScope::QualifiedStarOnly {
                            expanded_aliases,
                            explicit_outputs,
                        } => {
                            if expanded_aliases.contains(alias) {
                                Ok(PathExpr::new(path.path_segments[1..].to_vec()))
                            } else if let order_by::OrderKey::Output(resolved) = order_by::resolve_with_aliases(
                                explicit_outputs,
                                path,
                                self.table_aliases,
                                self.bare_table,
                            ) {
                                Ok(resolved)
                            } else {
                                Err(ParseError::OrderByNotInDistinct(order_by::display(path)))
                            }
                        }
                        DynamicStarScope::None => Err(ParseError::OrderByNotInDistinct(order_by::display(path))),
                    };
                }
            }
        }
        validate_input_column(self.plan_ctx, path)?;
        Ok(path.clone())
    }

    fn is_hidden_order_path(&self, path: &PathExpr) -> bool {
        let Some(PathSegment::AttrName(name) | PathSegment::ArrayIndex(name, _)) = path.path_segments.first() else {
            return false;
        };
        if self.order_agg_hidden.iter().any(|h| h == name) {
            return true;
        }
        if let (Some(slots), Some(columns)) = (self.slot_names, self.output_columns) {
            return slots
                .iter()
                .zip(columns.iter())
                .any(|(slot, col)| slot != &col.name && slot == name);
        }
        false
    }

    fn resolve_column_term(&mut self, key: PathExpr) -> ParseResult<PathExpr> {
        if self.is_hidden_order_path(&key) {
            return Ok(key);
        }
        let Some(columns) = self.output_columns else {
            if self.distinct {
                return self.resolve_distinct_star_path(&key);
            }
            if self.star_scope.is_qualified_star_only()
                || (matches!(self.star_scope, DynamicStarScope::StarWithExtras)
                    && !matches!(key.path_segments.as_slice(), [PathSegment::AttrName(_)]))
            {
                let is_table_qualified = key.path_segments.len() >= 2
                    && matches!(
                        key.path_segments.first(),
                        Some(PathSegment::AttrName(alias)) if self.table_aliases.contains(alias)
                    );
                if self.star_scope.is_qualified_star_only() {
                    check_not_correlated(self.plan_ctx, &key)?;
                    if is_table_qualified {
                        return Ok(self.project_star_input(&key));
                    }
                    let rewritten = self.rewrite_qualified_star_order_expr(&ast::Expression::Column(key), true)?;
                    return self.push_star_post_expr(&rewritten);
                }
                if !is_table_qualified {
                    let rewritten = self.rewrite_qualified_star_order_expr(&ast::Expression::Column(key), true)?;
                    return self.push_star_post_expr(&rewritten);
                }
            }
            validate_input_column(self.plan_ctx, &key)?;
            if self.pending_collapse_rewriter.matches_path(&key) {
                let logical_expr = self
                    .pending_collapse_rewriter
                    .rewrite_expr(types::Expression::Variable(key));
                return Ok(self.push_dynamic_hidden(false, logical_expr, "__order_post_"));
            }
            return Ok(key);
        };
        let index = self
            .column_index
            .as_ref()
            .expect("column_index built whenever output_columns is Some");
        match order_by::resolve_with_index(
            columns,
            index,
            &key,
            self.table_aliases,
            self.bare_table,
            self.slot_names,
        ) {
            order_by::OrderKey::Output(path) => Ok(path),
            order_by::OrderKey::Input if self.post_scope_only => {
                if let Some(resolved) = self.resolve_post_scope_array_alias(&key) {
                    return Ok(resolved);
                }
                if self.aggregate {
                    Err(ParseError::OrderByNotGrouped(order_by::display(&key)))
                } else if self.distinct {
                    Err(ParseError::OrderByNotInDistinct(order_by::display(&key)))
                } else {
                    check_not_correlated(self.plan_ctx, &key)?;
                    Err(ParseError::OrderByNotInOutput(order_by::display(&key)))
                }
            }
            order_by::OrderKey::Input => self.resolve_scan_expr(ast::Expression::Column(key)),
        }
    }

    fn resolve_post_scope_expr(&mut self, expr: ast::Expression) -> ParseResult<PathExpr> {
        let rewritten = map_order_expr_columns(&expr, &mut |path| {
            if self.is_hidden_order_path(path) {
                return Ok(path.clone());
            }
            match self.output_columns {
                Some(columns) => {
                    let index = self
                        .column_index
                        .as_ref()
                        .expect("column_index built whenever output_columns is Some");
                    match order_by::resolve_with_index(
                        columns,
                        index,
                        path,
                        self.table_aliases,
                        self.bare_table,
                        self.slot_names,
                    ) {
                        order_by::OrderKey::Output(resolved) => Ok(resolved),
                        order_by::OrderKey::Input => {
                            if let Some(resolved) = self.resolve_post_scope_array_alias(path) {
                                return Ok(resolved);
                            }
                            if self.aggregate {
                                Err(ParseError::OrderByNotGrouped(order_by::display(path)))
                            } else if self.distinct {
                                Err(ParseError::OrderByNotInDistinct(order_by::display(path)))
                            } else {
                                check_not_correlated(self.plan_ctx, path)?;
                                Err(ParseError::OrderByNotInOutput(order_by::display(path)))
                            }
                        }
                    }
                }
                None => {
                    if self.distinct {
                        self.resolve_distinct_star_path(path)
                    } else {
                        check_not_correlated(self.plan_ctx, path)?;
                        Ok(path.clone())
                    }
                }
            }
        })?;
        let post_parsing = parsing_with_aliases(self.plan_ctx, self.post_aliases.clone());
        let post_ctx = derive_plan_ctx(self.plan_ctx, &post_parsing);
        let logical_expr = self
            .pending_collapse_rewriter
            .rewrite_expr(*parse_value_expression_ctx(&post_ctx, &rewritten)?);
        if let Some(cols) = self.output_columns {
            let deduplicate = logical_expr.is_deterministic(&self.plan_ctx.parsing.registry);
            Ok(push_hidden_expr(
                &mut self.post_hidden,
                logical_expr,
                cols,
                self.order_agg_hidden,
                "__order_post_",
                deduplicate,
            ))
        } else {
            Ok(self.push_dynamic_hidden(false, logical_expr, "__order_post_"))
        }
    }

    fn resolve_scan_expr(&mut self, expr: ast::Expression) -> ParseResult<PathExpr> {
        // DuckDB/SQL scoping for non-aggregate, non-DISTINCT ORDER BY expressions:
        // resolve identifiers against FROM input columns first, then fall back to
        // SELECT aliases, rejecting unknown bare columns on fixed schemas.
        let Some(columns) = self.output_columns else {
            if matches!(
                self.star_scope,
                DynamicStarScope::StarWithExtras | DynamicStarScope::QualifiedStarOnly { .. }
            ) {
                let rewritten = self.rewrite_qualified_star_order_expr(&expr, false)?;
                return self.push_star_post_expr(&rewritten);
            }
            let input_parsing = parsing_with_aliases(self.plan_ctx, std::collections::HashSet::new());
            let input_ctx = derive_plan_ctx(self.plan_ctx, &input_parsing);
            let logical_expr = self
                .pending_collapse_rewriter
                .rewrite_expr(*parse_value_expression_ctx(&input_ctx, &expr)?);
            return Ok(self.push_dynamic_hidden(self.star_scope.is_pure_star(), logical_expr, "__order_post_"));
        };

        let mut needs_post = false;
        scan_order_expr_needs_post(
            &expr,
            self.plan_ctx,
            self.fixed_schema.as_ref(),
            columns,
            self.table_aliases,
            &mut needs_post,
        )?;
        if needs_post {
            let rewritten = rewrite_scan_order_expr_for_post(
                &expr,
                self.fixed_schema.as_ref(),
                columns,
                self.table_aliases,
                self.order_agg_hidden,
                &mut self.select_hidden,
                &mut self.post_aliases,
            )?;
            let rewritten = if self.slot_names.is_some() {
                map_order_expr_columns(&rewritten, &mut |path| Ok(self.map_output_path(path.clone())))?
            } else {
                rewritten
            };
            let post_parsing = parsing_with_aliases(self.plan_ctx, self.post_aliases.clone());
            let post_ctx = derive_plan_ctx(self.plan_ctx, &post_parsing);
            let logical_expr = *parse_value_expression_ctx(&post_ctx, &rewritten)?;
            let deduplicate = logical_expr.is_deterministic(&self.plan_ctx.parsing.registry);
            Ok(push_hidden_expr(
                &mut self.post_hidden,
                logical_expr,
                columns,
                self.order_agg_hidden,
                "__order_post_",
                deduplicate,
            ))
        } else {
            let input_parsing = parsing_with_aliases(self.plan_ctx, std::collections::HashSet::new());
            let input_ctx = derive_plan_ctx(self.plan_ctx, &input_parsing);
            let logical_expr = *parse_value_expression_ctx(&input_ctx, &expr)?;
            let index = self
                .column_index
                .as_ref()
                .expect("column_index built whenever output_columns is Some");
            let deterministic = logical_expr.is_deterministic(&self.plan_ctx.parsing.registry);
            if deterministic {
                if let Some(existing) =
                    order_by::resolve_expression_with_index(columns, index, &logical_expr, self.slot_names)
                {
                    return Ok(existing);
                }
            }
            Ok(push_hidden_expr(
                &mut self.select_hidden,
                logical_expr,
                columns,
                self.order_agg_hidden,
                "__order_",
                deterministic,
            ))
        }
    }

    /// Flatten multi-segment / indexed sort keys (`obj.b`, `arr[0]`) into a hidden single-segment
    /// column so `BatchOrderByOperator`, `MorselTopNStream`, and external sort spill handle them
    /// natively.
    fn flatten_sort_path(&mut self, sort_path: PathExpr) -> PathExpr {
        if matches!(
            sort_path.path_segments.as_slice(),
            [PathSegment::AttrName(_) | PathSegment::Hidden(_)]
        ) {
            return sort_path;
        }
        let is_table_qualified = matches!(
            sort_path.path_segments.first(),
            Some(PathSegment::AttrName(alias)) if self.table_aliases.contains(alias)
        );
        let in_select = (!self.post_scope_only && self.star_scope.is_pure_star())
            || (!self.post_scope_only && self.output_columns.is_none() && is_table_qualified);
        if let Some(cols) = self.output_columns {
            let target = if in_select {
                &mut self.select_hidden
            } else {
                &mut self.post_hidden
            };
            push_hidden_expr(
                target,
                types::Expression::Variable(sort_path),
                cols,
                self.order_agg_hidden,
                "__order_path_",
                true,
            )
        } else {
            self.push_dynamic_hidden(in_select, types::Expression::Variable(sort_path), "__order_path_")
        }
    }

    fn resolve_term(&mut self, expr: ast::Expression) -> ParseResult<PathExpr> {
        let sort_path = match expr {
            ast::Expression::Value(ast::Value::Integral(pos)) => self.resolve_positional_term(pos)?,
            ast::Expression::Value(ast::Value::Float(f)) => {
                return Err(ParseError::InvalidOrderBy(format!(
                    "ORDER BY position must be an integer, got {f}"
                )));
            }
            ast::Expression::Column(key) => self.resolve_column_term(key)?,
            other if self.post_scope_only => self.resolve_post_scope_expr(other)?,
            other => self.resolve_scan_expr(other)?,
        };
        Ok(self.flatten_sort_path(sort_path))
    }

    fn attach_hidden_projections(
        self,
        mut root: types::Node,
        column_names: &[PathExpr],
        need_strip_visible: &mut bool,
    ) -> (types::Node, Vec<String>) {
        let is_dynamic_output = self.output_columns.is_none();
        let select_hidden_names: Vec<String> = self.select_hidden.iter().map(|(_, n)| n.clone()).collect();
        if !self.select_hidden.is_empty() {
            let types::Node::Map(named_list, _) = &mut root else {
                unreachable!("a SELECT list without aggregates or DISTINCT is the plan's top Map");
            };
            named_list.extend(self.select_hidden.into_iter().map(|(expr, name)| {
                if is_dynamic_output {
                    types::Named::Hidden(expr, name)
                } else {
                    types::Named::Expression(expr, Some(name))
                }
            }));
            *need_strip_visible = true;
        }
        if !self.post_hidden.is_empty() {
            let mut map_items = match visible_projection(self.slot_names, self.output_columns) {
                Some(mut items) => {
                    for name in self.order_agg_hidden.iter().chain(select_hidden_names.iter()) {
                        let path = PathExpr::new(vec![PathSegment::AttrName(name.clone())]);
                        if column_names.contains(&path) {
                            items.push(types::Named::Expression(
                                types::Expression::Variable(path),
                                Some(name.clone()),
                            ));
                        }
                    }
                    items
                }
                None => vec![types::Named::Star],
            };
            map_items.extend(self.post_hidden.into_iter().map(|(expr, name)| {
                if is_dynamic_output {
                    types::Named::Hidden(expr, name)
                } else {
                    types::Named::Expression(expr, Some(name))
                }
            }));
            root = types::Node::Map(map_items, Box::new(root));
            *need_strip_visible = true;
        }
        (root, self.dynamic_hidden_names)
    }
}

/// Build the projection preserving visible output columns (either distinct set-op physical slots
/// or deduplicated `order_by::visible` columns), returning `None` for dynamic (`*`) schemas.
fn visible_projection(
    slot_names: Option<&[String]>,
    output_columns: Option<&[order_by::OutputColumn]>,
) -> Option<Vec<types::Named>> {
    if let Some(slots) = slot_names {
        Some(
            slots
                .iter()
                .map(|name| {
                    types::Named::Expression(
                        types::Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(name.clone())])),
                        Some(name.clone()),
                    )
                })
                .collect(),
        )
    } else {
        output_columns.map(order_by::visible)
    }
}

pub(super) fn apply_order_offset_limit(
    plan_ctx: &PlanCtx<'_>,
    mut root: types::Node,
    output_columns: Option<&[order_by::OutputColumn]>,
    clauses: PostSelectClauses<'_>,
) -> ParseResult<types::Node> {
    if clauses.distinct {
        root = types::Node::Distinct(Box::new(root));
    }

    let mut need_strip_visible = !clauses.order_agg_hidden.is_empty();
    let mut dynamic_hidden_names: Vec<String> = Vec::new();

    if let Some(order_by_expr) = clauses.order_by {
        let mut post_aliases = plan_ctx.parsing.query_aliases.clone();
        for col in output_columns.unwrap_or(&[]) {
            post_aliases.insert(col.name.clone());
        }
        for name in clauses.slot_names.unwrap_or(&[]) {
            post_aliases.insert(name.clone());
        }
        for name in &clauses.order_agg_hidden {
            post_aliases.insert(name.clone());
        }
        let post_scope_only = clauses.aggregate || clauses.distinct || clauses.post_only_scope;
        let star_scope = if output_columns.is_none() && !clauses.aggregate && !clauses.post_only_scope {
            DynamicStarScope::from_root(&root, clauses.table_aliases)
        } else {
            DynamicStarScope::None
        };

        let mut binder = OrderByBinder {
            plan_ctx,
            output_columns,
            column_index: output_columns.map(order_by::ColumnIndex::new),
            positional_names: &clauses.positional_names,
            slot_names: clauses.slot_names,
            order_agg_hidden: &clauses.order_agg_hidden,
            table_aliases: clauses.table_aliases,
            bare_table: clauses.bare_table,
            fixed_schema: fixed_schema_for_ctx(plan_ctx),
            distinct: clauses.distinct,
            aggregate: clauses.aggregate,
            post_scope_only,
            pending_collapse_rewriter: super::setop::PendingCollapseRewriter::from_rules(
                clauses.pending_collapse_rules,
            ),
            star_scope,
            select_hidden: Vec::new(),
            post_hidden: Vec::new(),
            post_aliases,
            dynamic_hidden_names,
        };

        let mut column_names = Vec::with_capacity(order_by_expr.ordering_terms.len());
        let mut orderings = Vec::with_capacity(order_by_expr.ordering_terms.len());
        for ordering_term in order_by_expr.ordering_terms {
            orderings.push(parse_ordering(ordering_term.ordering)?);
            column_names.push(binder.resolve_term(ordering_term.expr)?);
        }

        let (next_root, updated_hidden) =
            binder.attach_hidden_projections(root, &column_names, &mut need_strip_visible);
        dynamic_hidden_names = updated_hidden;
        root = types::Node::OrderBy(column_names, orderings, Box::new(next_root));
    }

    if let Some(offset_expr) = clauses.offset {
        if offset_expr.row_count > 0 {
            root = types::Node::Offset(offset_expr.row_count, Box::new(root));
        }
    }

    if let Some(limit_expr) = clauses.limit {
        root = types::Node::Limit(limit_expr.row_count, Box::new(root));
    }

    // Above LIMIT, so `LIMIT` over `ORDER BY` stays one top-N operator.
    if need_strip_visible {
        if let Some(visible_items) = visible_projection(clauses.slot_names, output_columns) {
            root = types::Node::Map(visible_items, Box::new(root));
        } else if !dynamic_hidden_names.is_empty() {
            root = types::Node::Map(vec![types::Named::DropHidden(dynamic_hidden_names)], Box::new(root));
        }
    }
    Ok(root)
}
