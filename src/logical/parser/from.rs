//! `FROM` clause resolution, table/CTE binding, equi-join extraction, and stdin read checks.

use super::binder::fixed_format_of_source;
use super::error::{ParseError, ParseResult};
use super::expr::parse_logic_ctx;
use super::setop::DerivedSchema;
use super::status_code::StatusColumns;
use super::{CteBinding, PlanCtx};
use crate::common::position::Position;
use crate::common::types as common;
use crate::execution::log_schema::LogSchema;
use crate::logical::types;
use crate::syntax::ast::{self, FromClause, JoinType, PathExpr, PathSegment, TableReference};
use hashbrown::{HashMap, HashSet};

fn lateral_path_head(table_ref: &TableReference) -> Option<(&PathExpr, &str)> {
    let ast::TableSource::Path(path_expr) = &table_ref.source else {
        return None;
    };
    match path_expr.path_segments.first()? {
        PathSegment::AttrName(head) if path_expr.path_segments.len() >= 2 => Some((path_expr, head.as_str())),
        PathSegment::ArrayIndex(head, _) if !head.is_empty() => Some((path_expr, head.as_str())),
        _ => None,
    }
}

fn format_path_tail(path_expr: &PathExpr) -> String {
    let mut out = String::new();
    for (idx, seg) in path_expr.path_segments.iter().enumerate() {
        match seg {
            PathSegment::AttrName(name) => {
                if idx == 0 {
                    continue;
                }
                if !out.is_empty() {
                    out.push('.');
                }
                out.push_str(name);
            }
            PathSegment::ArrayIndex(name, i) => {
                if idx == 0 {
                    out.push_str(&format!("[{i}]"));
                } else {
                    if !out.is_empty() && !name.is_empty() {
                        out.push('.');
                    }
                    out.push_str(name);
                    out.push_str(&format!("[{i}]"));
                }
            }
            PathSegment::Wildcard => out.push_str("[*]"),
            PathSegment::WildcardAttr => out.push_str(".*"),
            PathSegment::Hidden(name) => out.push_str(name),
        }
    }
    out
}

fn record_ref_scope(
    table_ref: &TableReference,
    preceding_aliases: &mut HashSet<String>,
    aliased_away: &mut HashMap<String, String>,
) -> ParseResult<()> {
    if let Some(alias) = get_alias_for_ref(table_ref) {
        if let ast::TableSource::Path(path_expr) = &table_ref.source {
            if path_expr.path_segments.len() == 1 {
                if let PathSegment::AttrName(base) = &path_expr.path_segments[0] {
                    if table_ref.as_clause.is_some() && base != &alias {
                        aliased_away.insert(base.clone(), alias.clone());
                    }
                }
            }
        }
        if !preceding_aliases.insert(alias.clone()) {
            return Err(ParseError::InvalidArguments(format!(
                "table name or alias `{alias}` is specified more than once; assign distinct aliases to each table"
            )));
        }
    }
    if let Some(idx_name) = &table_ref.at_clause {
        if !preceding_aliases.insert(idx_name.clone()) {
            return Err(ParseError::InvalidArguments(format!(
                "table name or alias `{idx_name}` is specified more than once; assign distinct aliases to each table"
            )));
        }
    }
    Ok(())
}

fn check_env_ref(
    data_sources: &common::DataSourceRegistry,
    ctes: &HashMap<String, CteBinding>,
    table_reference: &TableReference,
    preceding_aliases: &HashSet<String>,
    aliased_away: &HashMap<String, String>,
) -> ParseResult<bool> {
    let ast::TableSource::Path(path_expr) = &table_reference.source else {
        // Derived table subqueries validate their own FROM clauses when lowered.
        return Ok(false);
    };
    if path_expr.path_segments.is_empty() {
        return Err(ParseError::FromClausePathInvalidTableReference);
    }

    if let Some((path, head)) = lateral_path_head(table_reference) {
        if preceding_aliases.contains(head) {
            if table_reference.as_clause.is_none() {
                return Err(ParseError::FromClauseMissingAsForPathExpr);
            }
            return Ok(true);
        }
        if let Some(alias) = aliased_away.get(head) {
            let tail = format_path_tail(path);
            let sep = if tail.starts_with('[') { "" } else { "." };
            return Err(ParseError::InvalidFromPath(format!(
                "table '{head}' is aliased as '{alias}'; use '{alias}{sep}{tail}' for lateral unnest"
            )));
        }
    }

    match &path_expr.path_segments[0] {
        PathSegment::AttrName(s) => {
            if ctes.contains_key(s) {
                if path_expr.path_segments.len() > 1 {
                    return Err(ParseError::FromClausePathInvalidTableReference);
                }
                return Ok(false);
            }
            if !data_sources.contains_key(s) {
                let mut available: Vec<_> = data_sources.keys().chain(ctes.keys()).cloned().collect();
                available.sort();
                available.dedup();
                return Err(ParseError::UnknownTable(s.clone(), available.join(", ")));
            }
        }
        _ => return Err(ParseError::FromClausePathInvalidTableReference),
    }

    if path_expr.path_segments.len() > 1 && table_reference.as_clause.is_none() {
        return Err(ParseError::FromClauseMissingAsForPathExpr);
    }
    Ok(false)
}

fn check_env_clause(
    data_sources: &common::DataSourceRegistry,
    ctes: &HashMap<String, CteBinding>,
    from_clause: &FromClause,
    preceding_aliases: &mut HashSet<String>,
    aliased_away: &mut HashMap<String, String>,
) -> ParseResult<()> {
    match from_clause {
        FromClause::Tables(refs) => {
            for table_reference in refs {
                check_env_ref(data_sources, ctes, table_reference, preceding_aliases, aliased_away)?;
                record_ref_scope(table_reference, preceding_aliases, aliased_away)?;
            }
            Ok(())
        }
        FromClause::Comma(operands) => {
            for operand in operands {
                check_env_clause(data_sources, ctes, operand, preceding_aliases, aliased_away)?;
            }
            Ok(())
        }
        FromClause::Join {
            left,
            right,
            join_type,
            using_columns,
            ..
        } => {
            check_env_clause(data_sources, ctes, left, preceding_aliases, aliased_away)?;
            let is_lateral = check_env_ref(data_sources, ctes, right, preceding_aliases, aliased_away)?;
            if is_lateral {
                if matches!(join_type, JoinType::Right | JoinType::Full) {
                    return Err(ParseError::UnsupportedJoinType(
                        "lateral unnest is not supported on the right side of RIGHT or FULL JOIN".to_string(),
                    ));
                }
                if !using_columns.is_empty() {
                    return Err(ParseError::InvalidArguments(
                        "JOIN ... USING is not supported with lateral unnest".to_string(),
                    ));
                }
            }
            record_ref_scope(right, preceding_aliases, aliased_away)?;
            Ok(())
        }
    }
}

pub(super) fn check_env(
    data_sources: &common::DataSourceRegistry,
    ctes: &HashMap<String, CteBinding>,
    from_clause: &FromClause,
) -> ParseResult<()> {
    let mut preceding_aliases = HashSet::new();
    let mut aliased_away = HashMap::new();
    check_env_clause(
        data_sources,
        ctes,
        from_clause,
        &mut preceding_aliases,
        &mut aliased_away,
    )
}

/// How a `FROM` table reference binds its table name / alias scope.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TableScopeMode {
    /// Do not bind a table-alias scope (unqualified single-table query).
    None,
    /// Bind the unaliased table name only for qualified paths (`it.col`, `it.*`); bare `it`
    /// remains a plain column lookup so adding or removing `it.col` never changes bare `it`.
    QualifierOnly,
    /// Bind the alias for both qualified paths and bare whole-row fallback (`FROM it AS x`, joins).
    Full,
}

fn to_bindings_for_ref(
    data_sources: &common::DataSourceRegistry,
    table_reference: &TableReference,
    path_expr: &PathExpr,
    scope_mode: TableScopeMode,
) -> Vec<common::Binding> {
    let path_expr = match &path_expr.path_segments[0] {
        PathSegment::AttrName(s) => {
            if data_sources.contains_key(s) {
                PathExpr::new(path_expr.path_segments.iter().skip(1).cloned().collect())
            } else {
                path_expr.clone()
            }
        }
        _ => path_expr.clone(),
    };

    let preserve_source = path_expr.path_segments.is_empty();
    let include_base_name = scope_mode != TableScopeMode::None;
    let needs_binding = !preserve_source || table_reference.at_clause.is_some() || include_base_name;
    let name = needs_binding
        .then(|| {
            table_reference
                .as_clause
                .clone()
                .or_else(|| get_alias_for_ref(table_reference))
        })
        .flatten();
    if let Some(name) = name {
        vec![common::Binding {
            path_expr,
            name,
            idx_name: table_reference.at_clause.clone(),
            preserve_source,
            allow_bare_alias: !preserve_source || scope_mode == TableScopeMode::Full,
        }]
    } else {
        vec![]
    }
}

fn lookup_data_source(
    data_sources: &common::DataSourceRegistry,
    path_expr: &PathExpr,
) -> ParseResult<common::DataSource> {
    match &path_expr.path_segments[0] {
        PathSegment::AttrName(name) => data_sources.get(name).cloned().ok_or_else(|| {
            let mut available: Vec<_> = data_sources.keys().cloned().collect();
            available.sort();
            ParseError::UnknownTable(name.clone(), available.join(", "))
        }),
        _ => Err(ParseError::FromClausePathInvalidTableReference),
    }
}

fn extract_base_name(table_ref: &TableReference) -> ParseResult<Option<String>> {
    match &table_ref.source {
        ast::TableSource::Subquery(_) => Ok(None),
        ast::TableSource::Path(path_expr) => match &path_expr.path_segments[0] {
            PathSegment::AttrName(s) => Ok(Some(s.clone())),
            _ => Err(ParseError::FromClausePathInvalidTableReference),
        },
    }
}

pub(in crate::logical) fn get_alias_for_ref(table_ref: &ast::TableReference) -> Option<String> {
    table_ref.as_clause.clone().or_else(|| match &table_ref.source {
        ast::TableSource::Path(path_expr) => match path_expr.path_segments.first() {
            Some(ast::PathSegment::AttrName(s)) => Some(s.clone()),
            _ => None,
        },
        ast::TableSource::Subquery(_) => None,
    })
}

/// Extract equi-join predicates from an AST expression.
/// Returns (equi_key_pairs, residual_expression).
///
/// An equi-predicate is `left_alias.field = right_alias.field` where
/// the first path segment matches a known left or right alias.
///
/// When aliases are absent (bare field names), returns empty equi_keys
/// and the original expression as residual (falls back to nested-loop).
/// Whether an AST predicate is statically guaranteed never to raise a runtime evaluation error
/// (mirroring `optimizer::is_error_free_formula`), so equi-predicates after it can safely be
/// extracted into `HashJoin.equi_keys` without reordering past a failing left operand.
fn is_ast_error_free_operand(expr: &ast::Expression) -> bool {
    matches!(expr, ast::Expression::Value(_) | ast::Expression::Column(_))
}

fn is_ast_error_free_conjunct(expr: &ast::Expression) -> bool {
    match expr {
        ast::Expression::Value(ast::Value::Boolean(_) | ast::Value::Null | ast::Value::Missing) => true,
        ast::Expression::IsNull(e)
        | ast::Expression::IsNotNull(e)
        | ast::Expression::IsMissing(e)
        | ast::Expression::IsNotMissing(e) => is_ast_error_free_operand(e),
        ast::Expression::BinaryOperator(ast::BinaryOperator::Equal | ast::BinaryOperator::NotEqual, l, r, _) => {
            is_ast_error_free_operand(l) && is_ast_error_free_operand(r)
        }
        ast::Expression::In(e, list) | ast::Expression::NotIn(e, list) => {
            is_ast_error_free_operand(e) && list.iter().all(is_ast_error_free_operand)
        }
        ast::Expression::UnaryOperator(ast::UnaryOperator::Not, inner, _) => is_ast_error_free_conjunct(inner),
        ast::Expression::BinaryOperator(ast::BinaryOperator::And | ast::BinaryOperator::Or, l, r, _) => {
            is_ast_error_free_conjunct(l) && is_ast_error_free_conjunct(r)
        }
        _ => false,
    }
}

/// Return the left-to-right `FROM`-clause aliases merged on `col` for `JOIN ... USING (col)`.
///
/// A single table yields its alias; a join chain yields all merged aliases in syntactic `FROM`
/// order only when every intermediate join merged `col` via `USING`. Returns `None` when `clause`
/// leaves multiple tables unmerged on `col` (so the caller rejects the ambiguous `USING` rather
/// than picking an alias alphabetically).
fn resolve_using_left_aliases(clause: &FromClause, col: &str) -> Option<Vec<String>> {
    match clause {
        FromClause::Tables(refs) => {
            if refs.len() != 1 {
                return None;
            }
            get_alias_for_ref(&refs[0]).map(|alias| vec![alias])
        }
        // Never the left side of a `JOIN`, which binds tighter than a comma.
        FromClause::Comma(_) => None,
        FromClause::Join {
            left,
            right,
            using_columns,
            ..
        } => {
            if !using_columns.iter().any(|c| c == col) {
                return None;
            }
            let mut aliases = resolve_using_left_aliases(left, col)?;
            let ra = get_alias_for_ref(right)?;
            if !aliases.contains(&ra) {
                aliases.push(ra);
            }
            Some(aliases)
        }
    }
}

/// Extract leading error-free equi-join predicates from `expr`, returning
/// `(equi_keys, residual, needs_absent_key_check)`.
///
/// When `allow_absent_key_check` is `true` (explicit `JOIN ... ON`, or the final table of a comma
/// join whose residual stays attached to the `HashJoin`), equi-keys ahead of a fallible conjunct
/// are still extracted into `HashJoin` and `needs_absent_key_check` reports whether any extracted
/// key lacks `IS NOT NULL` guards on both sides before that fallible conjunct — allowing
/// `HashJoin` / Grace spill to run at full speed when no `NULL`/`MISSING` keys occur while checking
/// `UNKNOWN AND err` whenever absent keys do appear.
///
/// When `allow_absent_key_check` is `false` (intermediate comma-join tables whose fallible tail
/// remains in an outer `WHERE` above the join), unguarded equi-keys ahead of a fallible conjunct
/// are not extracted.
pub(super) fn extract_equi_predicates_from_ast(
    expr: &ast::Expression,
    left_aliases: &HashSet<String>,
    right_alias: &str,
    allow_absent_key_check: bool,
) -> (Vec<(ast::PathExpr, ast::PathExpr)>, Option<ast::Expression>, bool) {
    // Duplicate alias on both sides (`FROM t AS a JOIN u AS a ON a.id = a.id`) overwrites
    // scope `a` with the right side under nested-loop evaluation; do not rewrite to HashJoin.
    if left_aliases.contains(right_alias) {
        return (Vec::new(), Some(expr.clone()), false);
    }
    let conjuncts = flatten_and_conjuncts(expr);
    let first_fallible = conjuncts.iter().position(|c| !is_ast_error_free_conjunct(c));
    let safe_prefix_len = first_fallible.unwrap_or(conjuncts.len());
    let has_fallible_tail = first_fallible.is_some();

    let mut non_null_paths: Vec<&ast::PathExpr> = Vec::new();
    if has_fallible_tail {
        for conjunct in &conjuncts[..safe_prefix_len] {
            if let ast::Expression::IsNotNull(inner) = conjunct {
                if let ast::Expression::Column(path) = inner.as_ref() {
                    non_null_paths.push(path);
                }
            }
        }
    }

    let mut equi_keys = Vec::new();
    let mut residual_conjuncts = Vec::new();
    let mut needs_absent_key_check = false;

    for (idx, conjunct) in conjuncts.into_iter().enumerate() {
        if idx < safe_prefix_len {
            if let Some((left_path, right_path)) = try_extract_equi_pair(conjunct, left_aliases, right_alias) {
                let both_guarded = non_null_paths.contains(&&left_path) && non_null_paths.contains(&&right_path);
                if !has_fallible_tail || both_guarded {
                    equi_keys.push((left_path, right_path));
                    continue;
                }
                if allow_absent_key_check {
                    equi_keys.push((left_path, right_path));
                    needs_absent_key_check = true;
                    continue;
                }
            }
        }
        residual_conjuncts.push(conjunct.clone());
    }

    let residual = rebuild_and_tree(residual_conjuncts);
    (equi_keys, residual, needs_absent_key_check)
}

fn flatten_and_conjuncts(expr: &ast::Expression) -> Vec<&ast::Expression> {
    match expr {
        ast::Expression::BinaryOperator(ast::BinaryOperator::And, left, right, _) => {
            let mut result = flatten_and_conjuncts(left);
            result.extend(flatten_and_conjuncts(right));
            result
        }
        other => vec![other],
    }
}

fn try_extract_equi_pair(
    expr: &ast::Expression,
    left_aliases: &HashSet<String>,
    right_alias: &str,
) -> Option<(ast::PathExpr, ast::PathExpr)> {
    if let ast::Expression::BinaryOperator(ast::BinaryOperator::Equal, left, right, _) = expr {
        if let (ast::Expression::Column(left_path), ast::Expression::Column(right_path)) =
            (left.as_ref(), right.as_ref())
        {
            if left_path.path_segments.len() >= 2 && right_path.path_segments.len() >= 2 {
                let left_first = match &left_path.path_segments[0] {
                    ast::PathSegment::AttrName(s) => s.as_str(),
                    _ => return None,
                };
                let right_first = match &right_path.path_segments[0] {
                    ast::PathSegment::AttrName(s) => s.as_str(),
                    _ => return None,
                };

                if left_aliases.contains(left_first) && right_first == right_alias {
                    return Some((left_path.clone(), right_path.clone()));
                }
                if left_aliases.contains(right_first) && left_first == right_alias {
                    return Some((right_path.clone(), left_path.clone()));
                }
            }
        }
    }
    None
}

fn fold_balanced_and(mut conjuncts: Vec<ast::Expression>) -> ast::Expression {
    let len = conjuncts.len();
    debug_assert!(len >= 1);
    if len == 1 {
        return conjuncts.pop().unwrap();
    }
    let right_vec = conjuncts.split_off(len / 2);
    let left = fold_balanced_and(conjuncts);
    let right = fold_balanced_and(right_vec);
    ast::Expression::BinaryOperator(
        ast::BinaryOperator::And,
        Box::new(left),
        Box::new(right),
        Position::UNKNOWN,
    )
}

fn rebuild_and_tree(conjuncts: Vec<ast::Expression>) -> Option<ast::Expression> {
    if conjuncts.is_empty() {
        None
    } else {
        Some(fold_balanced_and(conjuncts))
    }
}

/// The rows of a `FROM`, or of one table in it.
pub(super) struct Source {
    pub(super) node: types::Node,
    pub(super) schema: DerivedSchema,
    pub(super) status_codes: StatusColumns,
}

fn build_table_ref_node(
    ctx: &PlanCtx<'_>,
    table_ref: TableReference,
    scope_mode: TableScopeMode,
) -> ParseResult<Source> {
    let table = get_alias_for_ref(&table_ref);
    let of_table = |names| StatusColumns::of_table(table.as_deref(), names);
    match table_ref.source {
        ast::TableSource::Subquery(sub_query) => {
            if table_ref.at_clause.is_some() {
                return Err(ParseError::FromClausePathInvalidTableReference);
            }
            // Non-LATERAL derived tables cannot reference enclosing queries' tables or sibling
            // FROM aliases, while their own alias is outside the subquery's scope (unless a
            // sibling table or enclosing query also binds the same alias).
            let mut sub_outer_aliases = ctx.enclosing_aliases.clone();
            if let Some(ref own_alias) = table_ref.as_clause {
                let sibling_shares_alias = ctx.local_alias_counts.get(own_alias).copied().unwrap_or(0) > 1;
                if !ctx.outer_aliases.contains(own_alias) && !sibling_shares_alias {
                    sub_outer_aliases.remove(own_alias);
                }
            }
            let plan = super::parse_query_top_with_ctes(*sub_query, ctx.env(), ctx.ctes, &sub_outer_aliases)?;
            let node = if scope_mode != TableScopeMode::None {
                if let Some(alias) = table_ref.as_clause {
                    types::Node::Alias(alias, true, scope_mode == TableScopeMode::Full, Box::new(plan.node))
                } else {
                    plan.node
                }
            } else {
                plan.node
            };
            Ok(Source {
                node,
                schema: plan.derived_schema,
                status_codes: of_table(plan.status_codes),
            })
        }
        ast::TableSource::Path(ref path_expr) => {
            if let Some((_, head)) = lateral_path_head(&table_ref) {
                if ctx.unseen_tables.is_some_and(|unseen| unseen.contains(head)) {
                    return Err(ParseError::UnsupportedJoinType(format!(
                        "lateral unnest of `{head}` is not supported in a RIGHT or FULL JOIN after a comma, which joins `{head}` last; write CROSS JOIN instead of the comma to join it first"
                    )));
                }
            }
            if let PathSegment::AttrName(name) = &path_expr.path_segments[0] {
                if let Some(cte) = ctx.ctes.get(name) {
                    if path_expr.path_segments.len() > 1 {
                        return Err(ParseError::FromClausePathInvalidTableReference);
                    }
                    if cte.depth >= super::MAX_PLAN_DEPTH {
                        return Err(ParseError::PlanSizeLimitExceeded);
                    }
                    let derived_schema = if table_ref.at_clause.is_none() {
                        cte.derived_schema.clone()
                    } else {
                        DerivedSchema::Dynamic
                    };
                    let node = if scope_mode != TableScopeMode::None {
                        if let Some(alias) = get_alias_for_ref(&table_ref) {
                            types::Node::Alias(
                                alias,
                                true,
                                scope_mode == TableScopeMode::Full,
                                Box::new(cte.node.clone()),
                            )
                        } else {
                            cte.node.clone()
                        }
                    } else {
                        cte.node.clone()
                    };
                    return Ok(Source {
                        node,
                        schema: derived_schema,
                        status_codes: of_table(cte.status_codes.clone()),
                    });
                }
            }
            let ds = lookup_data_source(&ctx.parsing.data_sources, path_expr)?;
            let bindings = to_bindings_for_ref(&ctx.parsing.data_sources, &table_ref, path_expr, scope_mode);
            let whole_rows = (path_expr.path_segments.len() == 1).then_some(&ds);
            let schema = whole_rows.and_then(fixed_format_of_source).map(LogSchema::from_format);
            let status_codes = schema.iter().flat_map(LogSchema::status_codes).map(str::to_string);
            Ok(Source {
                status_codes: of_table(status_codes.collect()),
                node: types::Node::DataSource(ds, bindings),
                schema: DerivedSchema::Dynamic,
            })
        }
    }
}

pub(super) fn build_from_node(
    ctx: &PlanCtx<'_>,
    from_clause: FromClause,
    scope_mode: TableScopeMode,
) -> ParseResult<Source> {
    match from_clause {
        FromClause::Tables(mut table_references) if table_references.len() == 1 => {
            let ref0 = table_references.pop().unwrap();
            build_table_ref_node(ctx, ref0, scope_mode)
        }
        from_clause => {
            let joined = join_tables(ctx, None, from_clause)?;
            Ok(Source {
                node: joined.node,
                schema: DerivedSchema::Dynamic,
                status_codes: joined.status_codes,
            })
        }
    }
}

/// The names that a table brings into the `FROM`: its alias, and that of its positions (`AT`).
fn names_of_ref(table_ref: &TableReference) -> impl Iterator<Item = String> + use<> {
    [get_alias_for_ref(table_ref), table_ref.at_clause.clone()]
        .into_iter()
        .flatten()
}

/// The tables of a `FROM` that are joined so far, and the names that they brought.
struct Joined {
    node: types::Node,
    aliases: HashSet<String>,
    status_codes: StatusColumns,
}

/// Join the tables of `from_clause`, after those `before` the comma in front of it.
///
/// `a, b JOIN c ON p` means `a, (b JOIN c ON p)`. For an inner, a left or a cross join that is the
/// same rows in the same order as `(a, b) JOIN c ON p` (`Join.joinSpec_cross_assoc` in
/// `lean/Logq/Join.lean`), so the tables are joined from left to right; an `ON` and a lateral unnest
/// can then read `a`. A `RIGHT` or `FULL JOIN` returns the rows of `c` without a match for every row
/// of `a`, not once (`Join.rightJoin_cross_assoc_unsound`, `Join.fullJoin_cross_assoc_unsound`): it is
/// planned without sight of `a` ([`PlanCtx::unseen_tables`]), and `a` is joined to its result.
fn join_tables(ctx: &PlanCtx<'_>, before: Option<Joined>, from_clause: FromClause) -> ParseResult<Joined> {
    match (before, from_clause) {
        (before, FromClause::Tables(table_references)) => {
            let mut table_references = table_references.into_iter();
            let mut joined = match before {
                Some(joined) => joined,
                None => {
                    let first = table_references
                        .next()
                        .ok_or(ParseError::FromClausePathInvalidTableReference)?;
                    let aliases = names_of_ref(&first).collect();
                    let source = build_table_ref_node(ctx, first, TableScopeMode::Full)?;
                    Joined {
                        node: source.node,
                        aliases,
                        status_codes: source.status_codes,
                    }
                }
            };
            for table_ref in table_references {
                let is_lateral = lateral_path_head(&table_ref).is_some_and(|(_, head)| joined.aliases.contains(head));
                joined.aliases.extend(names_of_ref(&table_ref));
                if is_lateral {
                    let ast::TableSource::Path(path) = table_ref.source else {
                        unreachable!("lateral_path_head requires TableSource::Path");
                    };
                    let alias = table_ref.as_clause.ok_or(ParseError::FromClauseMissingAsForPathExpr)?;
                    joined.node = types::Node::Unnest {
                        path,
                        alias,
                        idx_name: table_ref.at_clause,
                        left_outer: false,
                        condition: None,
                        source: Box::new(joined.node),
                    };
                } else {
                    let right = build_table_ref_node(ctx, table_ref, TableScopeMode::Full)?;
                    joined.node = types::Node::CrossJoin(Box::new(joined.node), Box::new(right.node));
                    joined.status_codes.extend(&right.status_codes);
                }
            }
            Ok(joined)
        }
        (mut joined, FromClause::Comma(operands)) => {
            for operand in operands {
                joined = Some(join_tables(ctx, joined, operand)?);
            }
            joined.ok_or(ParseError::FromClausePathInvalidTableReference)
        }
        (
            Some(Joined {
                node,
                mut aliases,
                mut status_codes,
            }),
            own @ FromClause::Join {
                join_type: JoinType::Right | JoinType::Full,
                ..
            },
        ) => {
            let own_ctx = PlanCtx {
                unseen_tables: Some(&aliases),
                ..*ctx
            };
            let own = join_tables(&own_ctx, None, own)?;
            aliases.extend(own.aliases);
            status_codes.extend(&own.status_codes);
            Ok(Joined {
                node: types::Node::CrossJoin(Box::new(node), Box::new(own.node)),
                aliases,
                status_codes,
            })
        }
        (
            before,
            FromClause::Join {
                left,
                right,
                join_type,
                condition,
                using_columns,
            },
        ) => {
            let left_table_count = left.collect_table_references().len();
            let resolved_using_left: Vec<(String, Vec<String>)> = using_columns
                .iter()
                .map(|col| {
                    let aliases = resolve_using_left_aliases(&left, col).unwrap_or_default();
                    (col.clone(), aliases)
                })
                .collect();
            let Joined {
                node: left_node,
                aliases: left_aliases,
                mut status_codes,
            } = join_tables(ctx, before, *left)?;
            let mut aliases = left_aliases.clone();
            aliases.extend(names_of_ref(&right));
            let is_lateral = lateral_path_head(&right).is_some_and(|(_, head)| left_aliases.contains(head));
            if is_lateral {
                let ast::TableSource::Path(path) = right.source else {
                    unreachable!("lateral_path_head requires TableSource::Path");
                };
                let alias = right.as_clause.ok_or(ParseError::FromClauseMissingAsForPathExpr)?;
                let left_outer = match join_type {
                    JoinType::Cross | JoinType::Inner => false,
                    JoinType::Left => true,
                    JoinType::Right | JoinType::Full => {
                        return Err(ParseError::UnsupportedJoinType(
                            "lateral unnest is not supported on the right side of RIGHT or FULL JOIN".to_string(),
                        ));
                    }
                };
                let cond_formula = match join_type {
                    JoinType::Cross => None,
                    JoinType::Inner | JoinType::Left => {
                        let on_expr = condition.as_ref().expect("JOIN requires ON condition");
                        let on_ctx = PlanCtx {
                            status_codes: &status_codes,
                            ..*ctx
                        };
                        Some(parse_logic_ctx(&on_ctx, on_expr)?)
                    }
                    JoinType::Right | JoinType::Full => unreachable!(),
                };
                let node = types::Node::Unnest {
                    path,
                    alias,
                    idx_name: right.at_clause,
                    left_outer,
                    condition: cond_formula,
                    source: Box::new(left_node),
                };
                return Ok(Joined {
                    node,
                    aliases,
                    status_codes,
                });
            }
            let right_alias = get_alias_for_ref(&right);
            let right = build_table_ref_node(ctx, right, TableScopeMode::Full)?;
            let right_node = right.node;
            status_codes.extend(&right.status_codes);
            let on_ctx = PlanCtx {
                status_codes: &status_codes,
                ..*ctx
            };
            let join_node = match join_type {
                JoinType::Cross => types::Node::CrossJoin(Box::new(left_node), Box::new(right_node)),
                JoinType::Left | JoinType::Inner | JoinType::Right | JoinType::Full => {
                    let synthesized_using;
                    let on_expr = if !using_columns.is_empty() {
                        let Some(ra) = right_alias.as_deref() else {
                            return Err(ParseError::InvalidArguments(
                                "JOIN ... USING requires named or aliased tables on both sides".to_string(),
                            ));
                        };
                        if left_aliases.is_empty() {
                            return Err(ParseError::InvalidArguments(
                                "JOIN ... USING requires named or aliased tables on both sides".to_string(),
                            ));
                        }
                        if left_aliases.contains(ra) {
                            return Err(ParseError::InvalidArguments(format!(
                                "JOIN ... USING table name or alias `{ra}` is specified more than once; assign distinct aliases to each side"
                            )));
                        }
                        let mut eqs = Vec::with_capacity(resolved_using_left.len());
                        for (col, merged_left) in &resolved_using_left {
                            if merged_left.is_empty() {
                                return Err(if left_table_count > 1 {
                                    ParseError::InvalidArguments(format!(
                                        "JOIN ... USING (`{col}`) is ambiguous across multiple left tables; use an explicit ON clause"
                                    ))
                                } else {
                                    ParseError::InvalidArguments(
                                        "JOIN ... USING requires named or aliased tables on both sides".to_string(),
                                    )
                                });
                            }
                            let left_expr = if let [la] = merged_left.as_slice() {
                                ast::Expression::Column(PathExpr::new(vec![
                                    PathSegment::AttrName(la.clone()),
                                    PathSegment::AttrName(col.clone()),
                                ]))
                            } else {
                                let args = merged_left
                                    .iter()
                                    .map(|alias| {
                                        ast::SelectExpression::Expression(
                                            Box::new(ast::Expression::Column(PathExpr::new(vec![
                                                PathSegment::AttrName(alias.clone()),
                                                PathSegment::AttrName(col.clone()),
                                            ]))),
                                            None,
                                        )
                                    })
                                    .collect();
                                ast::Expression::FuncCall("coalesce".to_string(), args, None, Position::UNKNOWN)
                            };
                            let right_expr = ast::Expression::Column(PathExpr::new(vec![
                                PathSegment::AttrName(ra.to_string()),
                                PathSegment::AttrName(col.clone()),
                            ]));
                            eqs.push(ast::Expression::BinaryOperator(
                                ast::BinaryOperator::Equal,
                                Box::new(left_expr),
                                Box::new(right_expr),
                                Position::UNKNOWN,
                            ));
                        }
                        synthesized_using = fold_balanced_and(eqs);
                        &synthesized_using
                    } else {
                        condition.as_ref().expect("JOIN requires ON or USING condition")
                    };
                    let (equi_keys, residual, _) = match right_alias.as_deref() {
                        Some(ra) => extract_equi_predicates_from_ast(on_expr, &left_aliases, ra, true),
                        None => (Vec::new(), Some(on_expr.clone()), false),
                    };

                    let logical_join_type = match join_type {
                        JoinType::Inner => types::LogicalJoinType::Inner,
                        JoinType::Left => types::LogicalJoinType::Left,
                        JoinType::Right => types::LogicalJoinType::Right,
                        JoinType::Full => types::LogicalJoinType::Full,
                        JoinType::Cross => unreachable!(),
                    };

                    if equi_keys.is_empty() {
                        let formula = parse_logic_ctx(&on_ctx, on_expr)?;
                        match logical_join_type {
                            types::LogicalJoinType::Left => {
                                types::Node::LeftJoin(Box::new(left_node), Box::new(right_node), formula)
                            }
                            types::LogicalJoinType::Right => {
                                types::Node::RightJoin(Box::new(left_node), Box::new(right_node), formula)
                            }
                            types::LogicalJoinType::Full => {
                                types::Node::FullJoin(Box::new(left_node), Box::new(right_node), formula)
                            }
                            types::LogicalJoinType::Inner => {
                                let cross = types::Node::CrossJoin(Box::new(left_node), Box::new(right_node));
                                types::Node::Filter(formula, Box::new(cross))
                            }
                        }
                    } else {
                        let residual_formula = residual.map(|r| parse_logic_ctx(&on_ctx, &r)).transpose()?;

                        // RIGHT JOIN: swap left/right so the preserved original-right table is the
                        // probe side (`left`) and the nullable original-left table is the build
                        // side (`right`), while preserving `LogicalJoinType::Right` so bare-column
                        // shadowing and `SELECT *` column order follow `a RIGHT JOIN b`.
                        if logical_join_type == types::LogicalJoinType::Right {
                            let swapped_keys: Vec<(PathExpr, PathExpr)> =
                                equi_keys.into_iter().map(|(l, r)| (r, l)).collect();
                            let node = types::Node::HashJoin {
                                left: Box::new(right_node),
                                right: Box::new(left_node),
                                equi_keys: swapped_keys,
                                residual: residual_formula,
                                join_type: types::LogicalJoinType::Right,
                            };
                            return Ok(Joined {
                                node,
                                aliases,
                                status_codes,
                            });
                        }

                        types::Node::HashJoin {
                            left: Box::new(left_node),
                            right: Box::new(right_node),
                            equi_keys,
                            residual: residual_formula,
                            join_type: logical_join_type,
                        }
                    }
                }
            };
            Ok(Joined {
                node: join_node,
                aliases,
                status_codes,
            })
        }
    }
}

pub(super) fn primary_file_format(
    from_clause: &FromClause,
    data_sources: &common::DataSourceRegistry,
    ctes: &HashMap<String, CteBinding>,
) -> ParseResult<String> {
    fn leftmost_name(fc: &FromClause) -> ParseResult<Option<String>> {
        match fc {
            FromClause::Tables(refs) => {
                let first = refs.first().ok_or(ParseError::FromClausePathInvalidTableReference)?;
                extract_base_name(first)
            }
            FromClause::Comma(operands) => {
                let first = operands
                    .first()
                    .ok_or(ParseError::FromClausePathInvalidTableReference)?;
                leftmost_name(first)
            }
            FromClause::Join { left, .. } => leftmost_name(left),
        }
    }
    let Some(primary_table_name) = leftmost_name(from_clause)? else {
        return Ok("jsonl".to_string());
    };
    if ctes.contains_key(&primary_table_name) {
        Ok("jsonl".to_string())
    } else {
        let primary_ds = data_sources.get(&primary_table_name).unwrap();
        Ok(match primary_ds {
            common::DataSource::File(_, fmt, _)
            | common::DataSource::Files(_, fmt, _)
            | common::DataSource::Stdin(fmt, _)
            | common::DataSource::SpooledStdin(_, fmt, _) => fmt.clone(),
        })
    }
}
