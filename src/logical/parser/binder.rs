//! Unified name resolution and lexical scoping for logical query planning.
//!
//! Centralizes the scope rules shared across `FROM`, `WHERE`, `SELECT`, `GROUP BY`, `HAVING`,
//! `ORDER BY`, set operations, and non-correlated subqueries:
//! - static correlated-subquery rejection (`check_not_correlated`),
//! - fixed-format schema column validation (`fixed_schema_for_ctx`, `validate_fixed_schema_column`),
//! - per-block scope construction (`QueryScope`), and
//! - input-first / SELECT-alias-second resolution for `ORDER BY` expressions (`SortSource`).
//!
//! What a name means above a grouping, and which column an output name is, is decided in
//! `logical/binding/`.

use super::error::{ParseError, ParseResult};
use super::from::get_alias_for_ref;
use super::{CteBinding, PlanCtx};
use crate::common::types as common;
use crate::execution;
use crate::execution::log_schema::LogSchema;
use crate::logical::binding::projection::first_name;
use crate::logical::binding::{Projection, SelectList, display, name_path, single_name};
use crate::logical::expr_match::TableScope;
use crate::syntax::ast::{self, PathExpr, PathSegment};
use hashbrown::{HashMap, HashSet};

/// What the columns of an expression that is lowered can be.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum NameScope {
    /// Columns of the input, or names that the query introduces.
    Query,
    /// Columns of the input only.
    Input,
    /// Physical columns that the planner has chosen (`binding::Bound`).
    Bound,
}

impl PlanCtx<'_> {
    pub(super) fn over(&self, names: NameScope) -> Self {
        PlanCtx { names, ..*self }
    }
}

/// Lexical scope of one query block, computed once before lowering any clause.
pub(super) struct QueryScope {
    /// The tables of this block's own `FROM` clause.
    pub(super) tables: TableScope,
    /// The names that the query itself introduces, which a fixed-format schema does not list.
    pub(super) query_aliases: std::collections::HashSet<String>,
    pub(super) local_alias_counts: HashMap<String, usize>,
    pub(super) forbidden_outer_aliases: HashSet<String>,
    pub(super) enclosing_aliases: HashSet<String>,
}

impl QueryScope {
    /// Build the lexical scope for a `SELECT` query block.
    pub(super) fn for_select(
        query: &ast::SelectStatement,
        tables: TableScope,
        outer_aliases: &HashSet<String>,
    ) -> Self {
        let mut local_alias_counts: HashMap<String, usize> = HashMap::new();
        for table_ref in query.from_clause.collect_table_references() {
            if let Some(alias) = get_alias_for_ref(table_ref) {
                *local_alias_counts.entry(alias).or_default() += 1;
            }
        }
        let forbidden_outer_aliases = outer_aliases.difference(&tables.tables).cloned().collect();
        let enclosing_aliases = outer_aliases.union(&tables.tables).cloned().collect();
        Self {
            tables,
            query_aliases: collect_query_aliases(query),
            local_alias_counts,
            forbidden_outer_aliases,
            enclosing_aliases,
        }
    }

    /// Build the scope for a `Query::Ordered` block (set operation or parenthesized query), where
    /// only the child's output columns are visible.
    pub(super) fn for_ordered(list: &SelectList, outer_aliases: &HashSet<String>) -> Self {
        let columns = list.projection().map_or(&[][..], Projection::columns);
        let query_aliases: std::collections::HashSet<String> =
            columns.iter().map(|column| column.name.clone()).collect();
        let is_visible = |alias: &&String| !query_aliases.contains(alias.as_str());
        let forbidden_outer_aliases = outer_aliases.iter().filter(is_visible).cloned().collect();
        Self {
            tables: TableScope::default(),
            query_aliases,
            local_alias_counts: HashMap::new(),
            forbidden_outer_aliases,
            enclosing_aliases: outer_aliases.clone(),
        }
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
                return Err(ParseError::CorrelatedSubquery(display(path_expr)));
            }
        }
    }
    Ok(())
}

fn fixed_format_of_source(data_source: &common::DataSource) -> Option<&str> {
    let format = match data_source {
        common::DataSource::File(_, format, _)
        | common::DataSource::Files(_, format, _)
        | common::DataSource::Stdin(format, _)
        | common::DataSource::SpooledStdin(_, format, _) => format.as_str(),
    };
    // JSONL, CSV/TSV, and user regex formats do not expose a static planner schema.
    (!execution::datasource::is_dynamic_format(format)).then_some(format)
}

/// Return the shared static fixed-format name (`elb`, `alb`, `s3`, `squid`) when every table
/// referenced by `from_clause` is a non-CTE, non-subquery, non-unnest source of that single fixed
/// format. Unreferenced tables registered in `data_sources` do not disable validation.
pub(super) fn fixed_format_for_from<'a>(
    from_clause: &ast::FromClause,
    data_sources: &'a common::DataSourceRegistry,
    ctes: &HashMap<String, CteBinding>,
) -> Option<&'a str> {
    let table_refs = from_clause.collect_table_references();
    if table_refs.is_empty() {
        return None;
    }
    let mut format_opt: Option<&'a str> = None;
    for table_ref in table_refs {
        if table_ref.at_clause.is_some() {
            return None;
        }
        let ast::TableSource::Path(path_expr) = &table_ref.source else {
            return None;
        };
        let [PathSegment::AttrName(name)] = path_expr.path_segments.as_slice() else {
            return None;
        };
        if ctes.contains_key(name) {
            return None;
        }
        let format = fixed_format_of_source(data_sources.get(name)?)?;
        match format_opt {
            None => format_opt = Some(format),
            Some(prev) if prev != format => return None,
            Some(_) => {}
        }
    }
    format_opt
}

#[cfg(test)]
pub(super) fn single_source_fixed_format(data_sources: &common::DataSourceRegistry) -> Option<&str> {
    let data_source = (data_sources.len() == 1)
        .then(|| data_sources.values().next())
        .flatten()?;
    fixed_format_of_source(data_source)
}

/// Return the static fixed-format schema (`elb`, `alb`, `s3`, `squid`) for the current block's
/// referenced `FROM` sources.
pub(super) fn fixed_schema_for_ctx(ctx: &PlanCtx<'_>) -> Option<LogSchema> {
    ctx.fixed_format.map(LogSchema::from_format)
}

/// Validate a bare column identifier against a single-table fixed-format schema, skipping
/// known query aliases (SELECT / GROUP BY / HAVING / post-projection aliases).
pub(super) fn validate_fixed_schema_column(ctx: &PlanCtx<'_>, path_expr: &PathExpr) -> ParseResult<()> {
    let [PathSegment::AttrName(column)] = path_expr.path_segments.as_slice() else {
        // Qualified and nested paths can involve FROM aliases, so validate only
        // unambiguous bare columns here.
        return Ok(());
    };
    if ctx.names == NameScope::Query && ctx.parsing.query_aliases.contains(column) {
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

/// Validate an input column reference for both non-correlation and fixed-schema existence. Bound
/// columns are the planner's own choice: their names say nothing about tables or schemas.
pub(super) fn validate_input_column(ctx: &PlanCtx<'_>, path_expr: &PathExpr) -> ParseResult<()> {
    if ctx.names == NameScope::Bound {
        return Ok(());
    }
    check_not_correlated(ctx, path_expr)?;
    validate_fixed_schema_column(ctx, path_expr)
}

/// Collect aliases declared by SELECT items, `GROUP BY ... AS`, `GROUP AS` and FROM.
fn collect_query_aliases(query: &ast::SelectStatement) -> std::collections::HashSet<String> {
    let mut query_aliases = std::collections::HashSet::new();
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

/// Collect the input columns that `JOIN ON`, `WHERE` and `SELECT` expressions read, so that
/// `GROUP BY <name>` can tell one of them from an alias that `SELECT` introduces.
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

/// Replace every column in `expr` by what `f` makes of it.
pub(super) fn map_columns(
    expr: ast::Expression,
    f: &mut impl FnMut(PathExpr) -> ParseResult<ast::Expression>,
) -> ParseResult<ast::Expression> {
    match expr {
        ast::Expression::Column(path) => f(path),
        other => other.try_map_children(|child| map_columns(child, f)),
    }
}

/// Build `CASE WHEN <input_root> IS NOT MISSING THEN <input_path> ELSE <output> END` so dynamic-schema
/// `ORDER BY` expressions read raw input whenever the root attribute exists on the row (including
/// `NULL`, `[]`, and `{}`), falling back to the `SELECT` output alias only when the root attribute
/// itself is `MISSING`.
pub(super) fn input_first(
    path: &PathExpr,
    output: PathExpr,
    project_input: &mut impl FnMut(&PathExpr) -> PathExpr,
) -> ast::Expression {
    let (root, input) = match first_name(path) {
        Some(first) if single_name(path).is_none() => (project_input(&name_path(first)), project_input(path)),
        _ => {
            let input = project_input(path);
            (input.clone(), input)
        }
    };
    ast::Expression::CaseWhenExpression(ast::CaseWhenExpression {
        operand: None,
        branches: vec![(
            ast::Expression::IsNotMissing(Box::new(ast::Expression::Column(root))),
            ast::Expression::Column(input),
        )],
        else_expr: Some(Box::new(ast::Expression::Column(output))),
    })
}

/// Where a column of an `ORDER BY` expression is read, beside a `SELECT` list that groups nothing.
/// SQL looks such a column up in the input first and among the output columns second.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SortSource {
    /// The input row.
    Input,
    /// The input column that the `SELECT` list returns under its own name, so either row.
    Unchanged,
    /// The projected row.
    Output,
    /// The input row if it has the field, else the projected row: only rows know the fields of
    /// a format without a schema.
    InputIfPresent,
}

impl SortSource {
    pub(super) fn of(
        path: &PathExpr,
        plan_ctx: &PlanCtx<'_>,
        fixed_schema: Option<&LogSchema>,
        projection: &Projection,
        tables: &TableScope,
    ) -> ParseResult<Self> {
        check_not_correlated(plan_ctx, path)?;
        let Some(root) = tables.unqualified_root(path) else {
            return Ok(SortSource::Input);
        };
        let is_name = single_name(path).is_some();
        let output = projection.named(root).map(|id| projection.column(id));
        let is_unchanged = output.is_some_and(|column| column.input_path().and_then(single_name) == Some(root));
        let is_input = fixed_schema.map(|schema| schema.field_index(root).is_some());
        Ok(match (is_input, output) {
            // One name whose value the projected row has as well.
            (Some(true) | None, Some(_)) if is_name && is_unchanged => SortSource::Unchanged,
            (None, Some(_)) if !is_unchanged => SortSource::InputIfPresent,
            (Some(false), Some(_)) => SortSource::Output,
            (Some(false), None) if is_name => {
                validate_fixed_schema_column(&plan_ctx.over(NameScope::Input), path)?;
                SortSource::Input
            }
            _ => SortSource::Input,
        })
    }
}
