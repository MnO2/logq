//! Unified name resolution and lexical scoping for logical query planning.
//!
//! Centralizes the scope rules shared across `FROM`, `WHERE`, `SELECT`, `GROUP BY`, `HAVING`,
//! `ORDER BY`, set operations, and non-correlated subqueries:
//! - static correlated-subquery rejection (`check_not_correlated`),
//! - fixed-format schema column validation (`fixed_schema_for_ctx`, `validate_fixed_schema_column`),
//! - per-block scope construction (`QueryScope`),
//! - positional column-name alignment for set operations (`align_setop_right_columns`), and
//! - input-first / SELECT-alias-second resolution for `ORDER BY` expressions
//!   (`scan_order_expr_needs_post`, `rewrite_scan_order_expr_for_post`).

use super::PlanCtx;
use super::error::{ParseError, ParseResult};
use super::from::get_alias_for_ref;
use crate::common::types as common;
use crate::execution;
use crate::logical::{order_by, types};
use crate::syntax::ast::{self, PathExpr, PathSegment};
use hashbrown::{HashMap, HashSet};

/// Lexical scope of one `SELECT` block, computed once before lowering `FROM`/`WHERE`/`SELECT`/`ORDER BY`.
pub(super) struct QueryScope {
    pub(super) uses_cte_source: bool,
    pub(super) query_aliases: std::collections::HashSet<String>,
    pub(super) local_aliases: HashSet<String>,
    pub(super) local_alias_counts: HashMap<String, usize>,
    pub(super) referenced_input_columns: HashSet<String>,
    pub(super) forbidden_outer_aliases: HashSet<String>,
    pub(super) enclosing_aliases: HashSet<String>,
}

impl QueryScope {
    /// Build the lexical scope for a `SELECT` query block.
    pub(super) fn for_select(
        query: &ast::SelectStatement,
        ctes: &HashMap<String, types::Node>,
        outer_aliases: &HashSet<String>,
        having_referenced: impl IntoIterator<Item = String>,
    ) -> Self {
        let table_refs = query.from_clause.collect_table_references();
        let uses_cte_source = table_refs.iter().any(|table_ref| match &table_ref.source {
            ast::TableSource::Subquery(_) => true,
            ast::TableSource::Path(path_expr) => matches!(
                path_expr.path_segments.first(),
                Some(PathSegment::AttrName(name)) if ctes.contains_key(name)
            ),
        });
        let mut local_aliases = HashSet::new();
        let mut local_alias_counts: HashMap<String, usize> = HashMap::new();
        for table_ref in table_refs {
            if let Some(alias) = get_alias_for_ref(table_ref) {
                *local_alias_counts.entry(alias.clone()).or_default() += 1;
                local_aliases.insert(alias);
            }
            if let Some(idx_name) = &table_ref.at_clause {
                local_aliases.insert(idx_name.clone());
            }
        }
        let query_aliases = collect_query_aliases(query, having_referenced);
        let referenced_input_columns = collect_referenced_input_columns(query, &local_aliases);
        let forbidden_outer_aliases: HashSet<String> = outer_aliases
            .iter()
            .filter(|alias| !local_aliases.contains(*alias))
            .cloned()
            .collect();
        let enclosing_aliases: HashSet<String> = outer_aliases.union(&local_aliases).cloned().collect();
        Self {
            uses_cte_source,
            query_aliases,
            local_aliases,
            local_alias_counts,
            referenced_input_columns,
            forbidden_outer_aliases,
            enclosing_aliases,
        }
    }

    /// Build the post-projection scope for a `Query::Ordered` block (set operation or
    /// parenthesized query), where only the child's output columns are visible.
    pub(super) fn for_ordered(
        output_columns: Option<&[order_by::OutputColumn]>,
        outer_aliases: &HashSet<String>,
    ) -> Self {
        let mut query_aliases = std::collections::HashSet::new();
        if let Some(cols) = output_columns {
            for col in cols {
                query_aliases.insert(col.name.clone());
            }
        }
        let forbidden_outer_aliases: HashSet<String> = outer_aliases
            .iter()
            .filter(|alias| !query_aliases.contains(alias.as_str()))
            .cloned()
            .collect();
        Self {
            uses_cte_source: true,
            query_aliases,
            local_aliases: HashSet::new(),
            local_alias_counts: HashMap::new(),
            referenced_input_columns: HashSet::new(),
            forbidden_outer_aliases,
            enclosing_aliases: outer_aliases.clone(),
        }
    }
}

/// Clone `plan_ctx`'s `ParsingContext` with an explicit `query_aliases` set (for example,
/// empty aliases when binding strictly against input columns, or augmented aliases when
/// binding post-aggregation / post-projection `ORDER BY` expressions).
pub(super) fn parsing_with_aliases(
    plan_ctx: &PlanCtx<'_>,
    query_aliases: std::collections::HashSet<String>,
) -> common::ParsingContext {
    common::ParsingContext {
        data_sources: plan_ctx.parsing.data_sources.clone(),
        registry: plan_ctx.parsing.registry.clone(),
        query_aliases,
    }
}

/// Construct a derived [`PlanCtx`] backed by `parsing`, inheriting CTEs and correlation scopes.
pub(super) fn derive_plan_ctx<'a>(base: &PlanCtx<'a>, parsing: &'a common::ParsingContext) -> PlanCtx<'a> {
    PlanCtx {
        parsing,
        ctes: base.ctes,
        uses_cte_source: base.uses_cte_source,
        outer_aliases: base.outer_aliases,
        forbidden_outer_aliases: base.forbidden_outer_aliases,
        enclosing_aliases: base.enclosing_aliases,
        local_alias_counts: base.local_alias_counts,
    }
}

/// Statically reject qualified column paths (`outer_alias.field`) inside a subquery whose
/// first segment matches an enclosing query's `FROM` alias not rebound inside the subquery.
/// To access an inner nested JSON object sharing the outer alias's name, qualify it with an
/// explicit inner table alias (e.g. `FROM r AS r ... r.n.x`) or rename the outer alias.
pub(super) fn check_not_correlated(ctx: &PlanCtx<'_>, path_expr: &PathExpr) -> ParseResult<()> {
    if path_expr.path_segments.len() >= 2 {
        if let Some(PathSegment::AttrName(alias)) = path_expr.path_segments.first() {
            if ctx.forbidden_outer_aliases.contains(alias) {
                return Err(ParseError::CorrelatedSubquery(order_by::display(path_expr)));
            }
        }
    }
    Ok(())
}

/// Return the static fixed-format schema (`elb`, `alb`, `s3`, `squid`) when `data_sources`
/// contains a single non-CTE fixed-format data source.
pub(super) fn fixed_schema_for_sources(
    data_sources: &common::DataSourceRegistry,
    uses_cte_source: bool,
) -> Option<execution::log_schema::LogSchema> {
    if uses_cte_source {
        return None;
    }
    let data_source = (data_sources.len() == 1)
        .then(|| data_sources.values().next())
        .flatten()?;
    let format = match data_source {
        common::DataSource::File(_, format, _)
        | common::DataSource::Files(_, format, _)
        | common::DataSource::Stdin(format, _) => format,
    };
    if execution::datasource::is_dynamic_format(format) {
        // JSONL, CSV/TSV, and user regex formats do not expose a static planner schema.
        return None;
    }
    Some(execution::log_schema::LogSchema::from_format(format))
}

/// Return the static fixed-format schema (`elb`, `alb`, `s3`, `squid`) when the current block
/// queries a single non-CTE fixed-format data source.
pub(super) fn fixed_schema_for_ctx(ctx: &PlanCtx<'_>) -> Option<execution::log_schema::LogSchema> {
    fixed_schema_for_sources(&ctx.parsing.data_sources, ctx.uses_cte_source)
}

/// Validate a bare column identifier against a single-table fixed-format schema, skipping
/// known query aliases (SELECT / GROUP BY / HAVING / post-projection aliases).
pub(super) fn validate_fixed_schema_column(ctx: &PlanCtx<'_>, path_expr: &PathExpr) -> ParseResult<()> {
    let [PathSegment::AttrName(column)] = path_expr.path_segments.as_slice() else {
        // Qualified and nested paths can involve FROM aliases, so validate only
        // unambiguous bare columns here.
        return Ok(());
    };
    if ctx.parsing.query_aliases.contains(column) {
        return Ok(());
    }
    let Some(schema) = fixed_schema_for_ctx(ctx) else {
        return Ok(());
    };
    if schema.field_index(column).is_none() {
        return Err(ParseError::UnknownColumn(
            column.clone(),
            schema.field_names().collect::<Vec<_>>().join(", "),
        ));
    }
    Ok(())
}

/// Validate an input column reference for both non-correlation and fixed-schema existence.
pub(super) fn validate_input_column(ctx: &PlanCtx<'_>, path_expr: &PathExpr) -> ParseResult<()> {
    check_not_correlated(ctx, path_expr)?;
    validate_fixed_schema_column(ctx, path_expr)
}

/// Collect aliases declared by SELECT items, GROUP BY `AS` / `GROUP AS`, and HAVING references.
pub(super) fn collect_query_aliases(
    query: &ast::SelectStatement,
    having_referenced: impl IntoIterator<Item = String>,
) -> std::collections::HashSet<String> {
    let mut query_aliases: std::collections::HashSet<_> = having_referenced.into_iter().collect();
    if let ast::SelectClause::SelectExpressions(expressions) = &query.select_clause {
        for expression in expressions {
            if let ast::SelectExpression::Expression(_, Some(alias)) = expression {
                query_aliases.insert(alias.clone());
            }
        }
    }
    if let Some(group_by) = &query.group_by_exprs_opt {
        for reference in &group_by.exprs {
            if let Some(alias) = &reference.as_clause {
                query_aliases.insert(alias.clone());
            }
        }
        if let Some(alias) = &group_by.group_as_clause {
            query_aliases.insert(alias.clone());
        }
    }
    for reference in query.from_clause.collect_table_references() {
        if let Some(alias) = &reference.as_clause {
            query_aliases.insert(alias.clone());
        }
        if let Some(at_alias) = &reference.at_clause {
            query_aliases.insert(at_alias.clone());
        }
    }
    query_aliases
}

/// Collect bare input column names referenced in `JOIN ON`, `WHERE`, or `SELECT` expressions so
/// dynamic-schema `ORDER BY` expressions can distinguish known input columns from newly
/// introduced `SELECT` aliases.
pub(in crate::logical) fn collect_referenced_input_columns(
    query: &ast::SelectStatement,
    local_aliases: &HashSet<String>,
) -> HashSet<String> {
    let mut out = HashSet::new();
    collect_from_input_columns(&query.from_clause, local_aliases, &mut out);
    if let Some(where_expr) = &query.where_expr_opt {
        collect_expr_input_columns(&where_expr.expr, local_aliases, &mut out);
    }
    match &query.select_clause {
        ast::SelectClause::SelectExpressions(items) => {
            for item in items {
                if let ast::SelectExpression::Expression(expr, _) = item {
                    collect_expr_input_columns(expr, local_aliases, &mut out);
                }
            }
        }
        ast::SelectClause::ValueConstructor(vc) => match vc {
            ast::ValueConstructor::Expression(expr) => collect_expr_input_columns(expr, local_aliases, &mut out),
            ast::ValueConstructor::TupleConstructor(tc) => {
                for (_, expr) in &tc.key_values {
                    collect_expr_input_columns(expr, local_aliases, &mut out);
                }
            }
            ast::ValueConstructor::ArrayConstructor(ac) => {
                for expr in &ac.values {
                    collect_expr_input_columns(expr, local_aliases, &mut out);
                }
            }
        },
    }
    out
}

fn collect_expr_input_columns(expr: &ast::Expression, local_aliases: &HashSet<String>, out: &mut HashSet<String>) {
    match expr {
        ast::Expression::Column(path) => match path.path_segments.as_slice() {
            [PathSegment::AttrName(name)] => {
                out.insert(name.clone());
            }
            [PathSegment::AttrName(first), PathSegment::AttrName(second), ..] if local_aliases.contains(first) => {
                out.insert(second.clone());
            }
            [PathSegment::AttrName(first), PathSegment::ArrayIndex(second, _), ..] if local_aliases.contains(first) => {
                out.insert(second.clone());
            }
            [PathSegment::AttrName(first), ..] | [PathSegment::ArrayIndex(first, _), ..] => {
                out.insert(first.clone());
            }
            _ => {}
        },
        other => {
            other.for_each_child(|child| {
                collect_expr_input_columns(child, local_aliases, out);
            });
        }
    }
}

fn collect_from_input_columns(
    from_clause: &ast::FromClause,
    local_aliases: &HashSet<String>,
    out: &mut HashSet<String>,
) {
    if let ast::FromClause::Join { left, condition, .. } = from_clause {
        collect_from_input_columns(left, local_aliases, out);
        if let Some(cond) = condition {
            collect_expr_input_columns(cond, local_aliases, out);
        }
    }
}

/// Align `right_node`'s output column names positionally to `left_cols` (SQL/DuckDB semantics
/// for `UNION`, `INTERSECT`, and `EXCEPT`).
pub(super) fn align_setop_right_columns(
    right_node: types::Node,
    left_cols: &[order_by::OutputColumn],
    right_cols: &[order_by::OutputColumn],
) -> types::Node {
    fn try_rename_in_place(node: types::Node, target_names: &[&str]) -> Result<types::Node, types::Node> {
        match node {
            types::Node::Map(mut named_list, child)
                if named_list.len() == target_names.len() && !named_list.iter().any(types::Named::is_wildcard) =>
            {
                for (named, &target) in named_list.iter_mut().zip(target_names.iter()) {
                    if let types::Named::Expression(_, name_opt) = named {
                        *name_opt = Some(target.to_string());
                    }
                }
                Ok(types::Node::Map(named_list, child))
            }
            types::Node::Limit(n, inner) => match try_rename_in_place(*inner, target_names) {
                Ok(renamed) => Ok(types::Node::Limit(n, Box::new(renamed))),
                Err(orig) => Err(types::Node::Limit(n, Box::new(orig))),
            },
            types::Node::Offset(n, inner) => match try_rename_in_place(*inner, target_names) {
                Ok(renamed) => Ok(types::Node::Offset(n, Box::new(renamed))),
                Err(orig) => Err(types::Node::Offset(n, Box::new(orig))),
            },
            other => Err(other),
        }
    }

    let target_names: Vec<&str> = left_cols.iter().map(|c| c.name.as_str()).collect();
    match try_rename_in_place(right_node, &target_names) {
        Ok(renamed) => renamed,
        Err(orig) => {
            let rename_items: Vec<types::Named> = right_cols
                .iter()
                .zip(left_cols.iter())
                .map(|(r, l)| {
                    types::Named::Expression(
                        types::Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(r.name.clone())])),
                        Some(l.name.clone()),
                    )
                })
                .collect();
            types::Node::Map(rename_items, Box::new(orig))
        }
    }
}

/// Apply `f` to every `ast::Expression::Column` leaf inside `expr`.
pub(super) fn map_order_expr_columns(
    expr: &ast::Expression,
    f: &mut impl FnMut(&PathExpr) -> ParseResult<PathExpr>,
) -> ParseResult<ast::Expression> {
    fn walk(
        expr: ast::Expression,
        f: &mut impl FnMut(&PathExpr) -> ParseResult<PathExpr>,
    ) -> ParseResult<ast::Expression> {
        match expr {
            ast::Expression::Column(path) => Ok(ast::Expression::Column(f(&path)?)),
            other => other.try_map_children(|child| walk(child, f)),
        }
    }
    walk(expr.clone(), f)
}

/// Allocate or deduplicate a hidden projection column inside `list` and return its single-segment path.
pub(super) fn push_hidden_expr(
    list: &mut Vec<(types::Expression, String)>,
    expr: types::Expression,
    columns: &[order_by::OutputColumn],
    extra_reserved: &[String],
    prefix: &str,
) -> PathExpr {
    let name = match list.iter().find(|(existing, _)| existing == &expr) {
        Some((_, name)) => name.clone(),
        None => {
            let name = order_by::hidden_name_with_prefix(columns, extra_reserved, prefix, list.len());
            list.push((expr, name.clone()));
            name
        }
    };
    PathExpr::new(vec![PathSegment::AttrName(name)])
}

fn is_direct_passthrough(columns: &[order_by::OutputColumn], name: &str) -> bool {
    columns.iter().rev().find(|c| c.name == name).is_some_and(|col| {
        col.path
            .as_ref()
            .is_some_and(|p| matches!(p.path_segments.as_slice(), [PathSegment::AttrName(src)] if src == name))
    })
}

fn has_output_alias(columns: &[order_by::OutputColumn], name: &str) -> bool {
    columns.iter().any(|c| c.name == name)
}

/// Decide whether a non-aggregate, non-`DISTINCT` `ORDER BY` expression references any `SELECT`
/// alias (requiring post-SELECT evaluation rather than pure pre-projection evaluation) while
/// validating non-correlation and fixed-format column existence.
pub(super) fn scan_order_expr_needs_post(
    expr: &ast::Expression,
    plan_ctx: &PlanCtx<'_>,
    fixed_schema: Option<&execution::log_schema::LogSchema>,
    columns: &[order_by::OutputColumn],
    table_aliases: &HashSet<String>,
    referenced_input_columns: &HashSet<String>,
    needs_post: &mut bool,
) -> ParseResult<()> {
    match expr {
        ast::Expression::Column(path) => {
            check_not_correlated(plan_ctx, path)?;
            if let Some(schema) = fixed_schema {
                if let [PathSegment::AttrName(name)] = path.path_segments.as_slice() {
                    if schema.field_index(name).is_none() {
                        if has_output_alias(columns, name) {
                            *needs_post = true;
                        } else {
                            return Err(ParseError::UnknownColumn(
                                name.clone(),
                                schema.field_names().collect::<Vec<_>>().join(", "),
                            ));
                        }
                    }
                }
            } else {
                match path.path_segments.as_slice() {
                    [PathSegment::AttrName(name)] => {
                        if has_output_alias(columns, name)
                            && !is_direct_passthrough(columns, name)
                            && !referenced_input_columns.contains(name)
                        {
                            *needs_post = true;
                        }
                    }
                    [PathSegment::AttrName(first), ..]
                        if !table_aliases.contains(first)
                            && has_output_alias(columns, first)
                            && !is_direct_passthrough(columns, first)
                            && !referenced_input_columns.contains(first) =>
                    {
                        *needs_post = true;
                    }
                    _ => {}
                }
            }
            Ok(())
        }
        other => other.try_for_each_child(|child| {
            scan_order_expr_needs_post(
                child,
                plan_ctx,
                fixed_schema,
                columns,
                table_aliases,
                referenced_input_columns,
                needs_post,
            )
        }),
    }
}

/// Rewrite a non-aggregate, non-`DISTINCT` `ORDER BY` expression that references at least one
/// `SELECT` alias so it evaluates above `SELECT`: raw input columns are projected as hidden
/// pass-throughs (`__order_in_*`), and ambiguous dynamic-schema identifiers prefer raw input
/// (`CASE WHEN __order_in_k IS NOT MISSING THEN __order_in_k ELSE k END`).
#[allow(clippy::too_many_arguments)]
pub(super) fn rewrite_scan_order_expr_for_post(
    expr: &ast::Expression,
    fixed_schema: Option<&execution::log_schema::LogSchema>,
    columns: &[order_by::OutputColumn],
    table_aliases: &HashSet<String>,
    referenced_input_columns: &HashSet<String>,
    order_agg_hidden: &[String],
    select_hidden: &mut Vec<(types::Expression, String)>,
    post_aliases: &mut std::collections::HashSet<String>,
) -> ParseResult<ast::Expression> {
    let mut project_input = |path: &PathExpr| -> PathExpr {
        let hidden = push_hidden_expr(
            select_hidden,
            types::Expression::Variable(path.clone()),
            columns,
            order_agg_hidden,
            "__order_in_",
        );
        post_aliases.insert(hidden.unwrap_last());
        hidden
    };
    rewrite_scan_order_expr_for_post_inner(
        expr.clone(),
        fixed_schema,
        columns,
        table_aliases,
        referenced_input_columns,
        &mut project_input,
    )
}

fn rewrite_scan_order_expr_for_post_inner(
    expr: ast::Expression,
    fixed_schema: Option<&execution::log_schema::LogSchema>,
    columns: &[order_by::OutputColumn],
    table_aliases: &HashSet<String>,
    referenced_input_columns: &HashSet<String>,
    project_input: &mut impl FnMut(&PathExpr) -> PathExpr,
) -> ParseResult<ast::Expression> {
    match expr {
        ast::Expression::Column(path) => {
            if let Some(schema) = fixed_schema {
                if let [PathSegment::AttrName(name)] = path.path_segments.as_slice() {
                    if schema.field_index(name).is_some() {
                        if is_direct_passthrough(columns, name) {
                            return Ok(ast::Expression::Column(path));
                        }
                        let hidden = project_input(&path);
                        return Ok(ast::Expression::Column(hidden));
                    }
                    // Validated as a SELECT alias in `scan_order_expr_needs_post`.
                    return Ok(ast::Expression::Column(path));
                }
                let hidden = project_input(&path);
                return Ok(ast::Expression::Column(hidden));
            }
            match path.path_segments.as_slice() {
                [PathSegment::AttrName(name)] => {
                    if is_direct_passthrough(columns, name) {
                        Ok(ast::Expression::Column(path))
                    } else if has_output_alias(columns, name) && !referenced_input_columns.contains(name) {
                        // Input-first, SELECT-alias-second on dynamic schemas: read raw input
                        // when present on the row, otherwise fall back to the computed alias.
                        let hidden = project_input(&path);
                        Ok(ast::Expression::CaseWhenExpression(ast::CaseWhenExpression {
                            operand: None,
                            branches: vec![(
                                ast::Expression::IsNotMissing(Box::new(ast::Expression::Column(hidden.clone()))),
                                ast::Expression::Column(hidden),
                            )],
                            else_expr: Some(Box::new(ast::Expression::Column(path))),
                        }))
                    } else {
                        let hidden = project_input(&path);
                        Ok(ast::Expression::Column(hidden))
                    }
                }
                [PathSegment::AttrName(first), ..]
                    if !table_aliases.contains(first)
                        && has_output_alias(columns, first)
                        && !is_direct_passthrough(columns, first)
                        && !referenced_input_columns.contains(first) =>
                {
                    let root_path = PathExpr::new(vec![PathSegment::AttrName(first.clone())]);
                    let hidden_root = project_input(&root_path);
                    let hidden_full = project_input(&path);
                    Ok(ast::Expression::CaseWhenExpression(ast::CaseWhenExpression {
                        operand: None,
                        branches: vec![(
                            ast::Expression::IsNotMissing(Box::new(ast::Expression::Column(hidden_root))),
                            ast::Expression::Column(hidden_full),
                        )],
                        else_expr: Some(Box::new(ast::Expression::Column(path))),
                    }))
                }
                _ => {
                    let hidden = project_input(&path);
                    Ok(ast::Expression::Column(hidden))
                }
            }
        }
        other => other.try_map_children(|child| {
            rewrite_scan_order_expr_for_post_inner(
                child,
                fixed_schema,
                columns,
                table_aliases,
                referenced_input_columns,
                project_input,
            )
        }),
    }
}
