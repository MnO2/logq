//! `FROM` clause resolution, table/CTE binding, equi-join extraction, and stdin read checks.

use super::PlanCtx;
use super::error::{ParseError, ParseResult};
use super::expr::parse_logic_ctx;
use crate::common::types as common;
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
        }
    }
    out
}

fn record_ref_scope(
    table_ref: &TableReference,
    preceding_aliases: &mut HashSet<String>,
    aliased_away: &mut HashMap<String, String>,
) {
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
        preceding_aliases.insert(alias);
    }
    if let Some(idx_name) = &table_ref.at_clause {
        preceding_aliases.insert(idx_name.clone());
    }
}

fn check_env_ref(
    data_sources: &common::DataSourceRegistry,
    ctes: &HashMap<String, types::Node>,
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
    ctes: &HashMap<String, types::Node>,
    from_clause: &FromClause,
    preceding_aliases: &mut HashSet<String>,
    aliased_away: &mut HashMap<String, String>,
) -> ParseResult<()> {
    match from_clause {
        FromClause::Tables(refs) => {
            for table_reference in refs {
                check_env_ref(data_sources, ctes, table_reference, preceding_aliases, aliased_away)?;
                record_ref_scope(table_reference, preceding_aliases, aliased_away);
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
            record_ref_scope(right, preceding_aliases, aliased_away);
            Ok(())
        }
    }
}

pub(super) fn check_env(
    data_sources: &common::DataSourceRegistry,
    ctes: &HashMap<String, types::Node>,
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

fn to_bindings_for_ref(
    data_sources: &common::DataSourceRegistry,
    table_reference: &TableReference,
    path_expr: &PathExpr,
    include_base_name: bool,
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

/// Collect table aliases (or base names) from a FromClause subtree.
fn collect_aliases_from_clause(from_clause: &ast::FromClause) -> HashSet<String> {
    from_clause
        .collect_table_references()
        .into_iter()
        .filter_map(get_alias_for_ref)
        .collect()
}

pub(super) fn get_alias_for_ref(table_ref: &ast::TableReference) -> Option<String> {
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
        ast::Expression::Value(ast::Value::Boolean(_)) => true,
        ast::Expression::IsNull(e)
        | ast::Expression::IsNotNull(e)
        | ast::Expression::IsMissing(e)
        | ast::Expression::IsNotMissing(e) => is_ast_error_free_operand(e),
        ast::Expression::BinaryOperator(ast::BinaryOperator::Equal | ast::BinaryOperator::NotEqual, l, r) => {
            is_ast_error_free_operand(l) && is_ast_error_free_operand(r)
        }
        ast::Expression::In(e, list) | ast::Expression::NotIn(e, list) => {
            is_ast_error_free_operand(e) && list.iter().all(is_ast_error_free_operand)
        }
        ast::Expression::UnaryOperator(ast::UnaryOperator::Not, inner) => is_ast_error_free_conjunct(inner),
        ast::Expression::BinaryOperator(ast::BinaryOperator::And | ast::BinaryOperator::Or, l, r) => {
            is_ast_error_free_conjunct(l) && is_ast_error_free_conjunct(r)
        }
        _ => false,
    }
}

pub(super) fn extract_equi_predicates_from_ast(
    expr: &ast::Expression,
    left_aliases: &HashSet<String>,
    right_alias: &str,
) -> (Vec<(ast::PathExpr, ast::PathExpr)>, Option<ast::Expression>) {
    // Duplicate alias on both sides (`FROM t AS a JOIN u AS a ON a.id = a.id`) overwrites
    // scope `a` with the right side under nested-loop evaluation; do not rewrite to HashJoin.
    if left_aliases.contains(right_alias) {
        return (Vec::new(), Some(expr.clone()));
    }
    let conjuncts = flatten_and_conjuncts(expr);

    let mut equi_keys = Vec::new();
    let mut residual_conjuncts = Vec::new();
    let mut seen_fallible = false;

    for conjunct in conjuncts {
        if !seen_fallible {
            if let Some((left_path, right_path)) = try_extract_equi_pair(conjunct, left_aliases, right_alias) {
                equi_keys.push((left_path, right_path));
                continue;
            }
            if !is_ast_error_free_conjunct(conjunct) {
                seen_fallible = true;
            }
        }
        residual_conjuncts.push(conjunct.clone());
    }

    let residual = rebuild_and_tree(residual_conjuncts);
    (equi_keys, residual)
}

fn flatten_and_conjuncts(expr: &ast::Expression) -> Vec<&ast::Expression> {
    match expr {
        ast::Expression::BinaryOperator(ast::BinaryOperator::And, left, right) => {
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
    if let ast::Expression::BinaryOperator(ast::BinaryOperator::Equal, left, right) = expr {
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
    ast::Expression::BinaryOperator(ast::BinaryOperator::And, Box::new(left), Box::new(right))
}

fn rebuild_and_tree(conjuncts: Vec<ast::Expression>) -> Option<ast::Expression> {
    if conjuncts.is_empty() {
        None
    } else {
        Some(fold_balanced_and(conjuncts))
    }
}

fn build_table_ref_node(
    ctx: &PlanCtx<'_>,
    table_ref: TableReference,
    include_table_scopes: bool,
) -> ParseResult<types::Node> {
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
            let sub_node = super::parse_query_top_with_ctes(
                *sub_query,
                ctx.parsing.data_sources.clone(),
                ctx.parsing.registry.clone(),
                ctx.ctes,
                &sub_outer_aliases,
            )?;
            if include_table_scopes {
                if let Some(alias) = table_ref.as_clause {
                    return Ok(types::Node::Alias(alias, true, Box::new(sub_node)));
                }
            }
            Ok(sub_node)
        }
        ast::TableSource::Path(ref path_expr) => {
            if let PathSegment::AttrName(name) = &path_expr.path_segments[0] {
                if let Some(cte_node) = ctx.ctes.get(name) {
                    if path_expr.path_segments.len() > 1 {
                        return Err(ParseError::FromClausePathInvalidTableReference);
                    }
                    if include_table_scopes {
                        if let Some(alias) = get_alias_for_ref(&table_ref) {
                            return Ok(types::Node::Alias(alias, true, Box::new(cte_node.clone())));
                        }
                    }
                    return Ok(cte_node.clone());
                }
            }
            let ds = lookup_data_source(&ctx.parsing.data_sources, path_expr)?;
            let bindings = to_bindings_for_ref(&ctx.parsing.data_sources, &table_ref, path_expr, include_table_scopes);
            Ok(types::Node::DataSource(ds, bindings))
        }
    }
}

pub(super) fn build_from_node(
    ctx: &PlanCtx<'_>,
    from_clause: FromClause,
    include_table_scopes: bool,
) -> ParseResult<types::Node> {
    match from_clause {
        FromClause::Tables(mut table_references) => {
            if table_references.len() == 1 {
                let ref0 = table_references.pop().unwrap();
                build_table_ref_node(ctx, ref0, include_table_scopes)
            } else {
                let mut iter = table_references.into_iter();
                let ref0 = iter.next().ok_or(ParseError::FromClausePathInvalidTableReference)?;
                let mut preceding_aliases = HashSet::new();
                let mut aliased_away = HashMap::new();
                record_ref_scope(&ref0, &mut preceding_aliases, &mut aliased_away);
                let mut node = build_table_ref_node(ctx, ref0, true)?;
                for table_ref in iter {
                    let is_lateral =
                        lateral_path_head(&table_ref).is_some_and(|(_, head)| preceding_aliases.contains(head));
                    record_ref_scope(&table_ref, &mut preceding_aliases, &mut aliased_away);
                    if is_lateral {
                        let ast::TableSource::Path(path) = table_ref.source else {
                            unreachable!("lateral_path_head requires TableSource::Path");
                        };
                        let alias = table_ref.as_clause.ok_or(ParseError::FromClauseMissingAsForPathExpr)?;
                        node = types::Node::Unnest {
                            path,
                            alias,
                            idx_name: table_ref.at_clause,
                            left_outer: false,
                            condition: None,
                            source: Box::new(node),
                        };
                    } else {
                        let right = build_table_ref_node(ctx, table_ref, true)?;
                        node = types::Node::CrossJoin(Box::new(node), Box::new(right));
                    }
                }
                Ok(node)
            }
        }
        FromClause::Join {
            left,
            right,
            join_type,
            condition,
            using_columns,
        } => {
            let left_aliases = collect_aliases_from_clause(&left);
            let is_lateral = lateral_path_head(&right).is_some_and(|(_, head)| left_aliases.contains(head));
            let left_node = build_from_node(ctx, *left, true)?;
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
                        Some(parse_logic_ctx(ctx, on_expr)?)
                    }
                    JoinType::Right | JoinType::Full => unreachable!(),
                };
                return Ok(types::Node::Unnest {
                    path,
                    alias,
                    idx_name: right.at_clause,
                    left_outer,
                    condition: cond_formula,
                    source: Box::new(left_node),
                });
            }
            let right_alias = get_alias_for_ref(&right);
            let right_node = build_table_ref_node(ctx, right, true)?;
            match join_type {
                JoinType::Cross => Ok(types::Node::CrossJoin(Box::new(left_node), Box::new(right_node))),
                JoinType::Left | JoinType::Inner | JoinType::Right | JoinType::Full => {
                    let synthesized_using;
                    let on_expr = if !using_columns.is_empty() {
                        let Some(ra) = right_alias.as_deref() else {
                            return Err(ParseError::InvalidArguments(
                                "JOIN ... USING requires named or aliased tables on both sides".to_string(),
                            ));
                        };
                        let mut sorted_left: Vec<&String> = left_aliases.iter().collect();
                        sorted_left.sort();
                        let Some(&la) = sorted_left.first() else {
                            return Err(ParseError::InvalidArguments(
                                "JOIN ... USING requires named or aliased tables on both sides".to_string(),
                            ));
                        };
                        let mut eqs = Vec::with_capacity(using_columns.len());
                        for col in &using_columns {
                            let left_expr = if sorted_left.len() == 1 {
                                ast::Expression::Column(PathExpr::new(vec![
                                    PathSegment::AttrName(la.clone()),
                                    PathSegment::AttrName(col.clone()),
                                ]))
                            } else {
                                let args = sorted_left
                                    .iter()
                                    .map(|alias| {
                                        ast::SelectExpression::Expression(
                                            Box::new(ast::Expression::Column(PathExpr::new(vec![
                                                PathSegment::AttrName((*alias).clone()),
                                                PathSegment::AttrName(col.clone()),
                                            ]))),
                                            None,
                                        )
                                    })
                                    .collect();
                                ast::Expression::FuncCall("coalesce".to_string(), args, None)
                            };
                            let right_expr = ast::Expression::Column(PathExpr::new(vec![
                                PathSegment::AttrName(ra.to_string()),
                                PathSegment::AttrName(col.clone()),
                            ]));
                            eqs.push(ast::Expression::BinaryOperator(
                                ast::BinaryOperator::Equal,
                                Box::new(left_expr),
                                Box::new(right_expr),
                            ));
                        }
                        synthesized_using = fold_balanced_and(eqs);
                        &synthesized_using
                    } else {
                        condition.as_ref().expect("JOIN requires ON or USING condition")
                    };
                    let (equi_keys, residual) = match right_alias.as_deref() {
                        Some(ra) => extract_equi_predicates_from_ast(on_expr, &left_aliases, ra),
                        None => (Vec::new(), Some(on_expr.clone())),
                    };

                    let logical_join_type = match join_type {
                        JoinType::Inner => types::LogicalJoinType::Inner,
                        JoinType::Left => types::LogicalJoinType::Left,
                        JoinType::Right => types::LogicalJoinType::Right,
                        JoinType::Full => types::LogicalJoinType::Full,
                        JoinType::Cross => unreachable!(),
                    };

                    if equi_keys.is_empty() {
                        let formula = parse_logic_ctx(ctx, on_expr)?;
                        match logical_join_type {
                            types::LogicalJoinType::Left => Ok(types::Node::LeftJoin(
                                Box::new(left_node),
                                Box::new(right_node),
                                formula,
                            )),
                            types::LogicalJoinType::Right => Ok(types::Node::RightJoin(
                                Box::new(left_node),
                                Box::new(right_node),
                                formula,
                            )),
                            types::LogicalJoinType::Full => Ok(types::Node::FullJoin(
                                Box::new(left_node),
                                Box::new(right_node),
                                formula,
                            )),
                            types::LogicalJoinType::Inner => {
                                let cross = types::Node::CrossJoin(Box::new(left_node), Box::new(right_node));
                                Ok(types::Node::Filter(formula, Box::new(cross)))
                            }
                        }
                    } else {
                        let residual_formula = residual.map(|r| parse_logic_ctx(ctx, &r)).transpose()?;

                        // RIGHT JOIN: swap left/right so the preserved original-right table is the
                        // probe side (`left`) and the nullable original-left table is the build
                        // side (`right`), while preserving `LogicalJoinType::Right` so bare-column
                        // shadowing and `SELECT *` column order follow `a RIGHT JOIN b`.
                        if logical_join_type == types::LogicalJoinType::Right {
                            let swapped_keys: Vec<(PathExpr, PathExpr)> =
                                equi_keys.into_iter().map(|(l, r)| (r, l)).collect();
                            return Ok(types::Node::HashJoin {
                                left: Box::new(right_node),
                                right: Box::new(left_node),
                                equi_keys: swapped_keys,
                                residual: residual_formula,
                                join_type: types::LogicalJoinType::Right,
                            });
                        }

                        Ok(types::Node::HashJoin {
                            left: Box::new(left_node),
                            right: Box::new(right_node),
                            equi_keys,
                            residual: residual_formula,
                            join_type: logical_join_type,
                        })
                    }
                }
            }
        }
    }
}

pub(super) fn primary_file_format(
    from_clause: &FromClause,
    data_sources: &common::DataSourceRegistry,
    ctes: &HashMap<String, types::Node>,
) -> ParseResult<String> {
    fn leftmost_name(fc: &FromClause) -> ParseResult<Option<String>> {
        match fc {
            FromClause::Tables(refs) => {
                let first = refs.first().ok_or(ParseError::FromClausePathInvalidTableReference)?;
                extract_base_name(first)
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
            | common::DataSource::Stdin(fmt, _) => fmt.clone(),
        })
    }
}
