//! `FROM` clause resolution, table/CTE binding, equi-join extraction, and stdin read checks.

use super::PlanCtx;
use super::error::{ParseError, ParseResult};
use super::expr::parse_logic_ctx;
use crate::common::types as common;
use crate::logical::types;
use crate::syntax::ast::{self, FromClause, JoinType, PathExpr, PathSegment, TableReference};
use hashbrown::{HashMap, HashSet};

fn check_env_ref(
    data_sources: &common::DataSourceRegistry,
    ctes: &HashMap<String, types::Node>,
    table_reference: &TableReference,
) -> ParseResult<()> {
    let ast::TableSource::Path(path_expr) = &table_reference.source else {
        // Derived table subqueries validate their own FROM clauses when lowered.
        return Ok(());
    };
    if path_expr.path_segments.is_empty() {
        return Err(ParseError::FromClausePathInvalidTableReference);
    }

    match &path_expr.path_segments[0] {
        PathSegment::AttrName(s) => {
            if ctes.contains_key(s) {
                if path_expr.path_segments.len() > 1 {
                    return Err(ParseError::FromClausePathInvalidTableReference);
                }
                return Ok(());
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
    Ok(())
}

pub(super) fn check_env(
    data_sources: &common::DataSourceRegistry,
    ctes: &HashMap<String, types::Node>,
    from_clause: &FromClause,
) -> ParseResult<()> {
    let refs = from_clause.collect_table_references();
    for table_reference in refs {
        check_env_ref(data_sources, ctes, table_reference)?;
    }
    Ok(())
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
pub(super) fn extract_equi_predicates_from_ast(
    expr: &ast::Expression,
    left_aliases: &HashSet<String>,
    right_alias: &str,
) -> (Vec<(ast::PathExpr, ast::PathExpr)>, Option<ast::Expression>) {
    let conjuncts = flatten_and_conjuncts(expr);

    let mut equi_keys = Vec::new();
    let mut residual_conjuncts = Vec::new();

    for conjunct in conjuncts {
        if let Some((left_path, right_path)) = try_extract_equi_pair(conjunct, left_aliases, right_alias) {
            equi_keys.push((left_path, right_path));
        } else {
            residual_conjuncts.push(conjunct.clone());
        }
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

fn rebuild_and_tree(conjuncts: Vec<ast::Expression>) -> Option<ast::Expression> {
    if conjuncts.is_empty() {
        None
    } else {
        let mut iter = conjuncts.into_iter();
        let first = iter.next().unwrap();
        Some(iter.fold(first, |acc, next| {
            ast::Expression::BinaryOperator(ast::BinaryOperator::And, Box::new(acc), Box::new(next))
        }))
    }
}

/// How many times the plan reads standard input: every stdin scan, including those of
/// subqueries, set-operation branches and each use of a CTE.
pub(super) fn stdin_reads(node: &types::Node) -> usize {
    fn named(named: &types::Named) -> usize {
        match named {
            types::Named::Expression(e, _) => expression(e),
            types::Named::Star | types::Named::StarExcept(_) | types::Named::QualifiedStar(_) => 0,
        }
    }
    fn expression(e: &types::Expression) -> usize {
        match e {
            types::Expression::Constant(_) | types::Expression::Variable(_) => 0,
            types::Expression::Logic(f) => formula(f),
            types::Expression::Function(_, args) => args.iter().map(named).sum(),
            types::Expression::Branch(branches, otherwise) => {
                branches.iter().map(|(f, e)| formula(f) + expression(e)).sum::<usize>()
                    + otherwise.as_deref().map_or(0, expression)
            }
            types::Expression::Cast(inner, _) => expression(inner),
            types::Expression::Subquery(node) => stdin_reads(node),
            types::Expression::Coalesce(exprs) => exprs.iter().map(expression).sum(),
            types::Expression::NullIf(l, r) => expression(l) + expression(r),
        }
    }
    fn formula(f: &types::Formula) -> usize {
        match f {
            types::Formula::InfixOperator(_, l, r) => formula(l) + formula(r),
            types::Formula::PrefixOperator(_, inner) => formula(inner),
            types::Formula::Constant(_) => 0,
            types::Formula::Predicate(_, l, r)
            | types::Formula::Like(l, r)
            | types::Formula::NotLike(l, r)
            | types::Formula::ILike(l, r)
            | types::Formula::NotILike(l, r) => expression(l) + expression(r),
            types::Formula::IsNull(e)
            | types::Formula::IsNotNull(e)
            | types::Formula::IsMissing(e)
            | types::Formula::IsNotMissing(e)
            | types::Formula::ExpressionPredicate(e) => expression(e),
            types::Formula::In(e, list) | types::Formula::NotIn(e, list) => {
                expression(e) + list.iter().map(expression).sum::<usize>()
            }
            types::Formula::InSubquery(e, node) | types::Formula::NotInSubquery(e, node) => {
                expression(e) + stdin_reads(node)
            }
            types::Formula::Exists(node) => stdin_reads(node),
            types::Formula::Between { expr, lower, upper, .. } => {
                expression(expr) + expression(lower) + expression(upper)
            }
        }
    }
    fn aggregate(a: &types::NamedAggregate) -> usize {
        match &a.aggregate {
            types::Aggregate::Avg(n)
            | types::Aggregate::Count(n)
            | types::Aggregate::First(n)
            | types::Aggregate::Last(n)
            | types::Aggregate::Max(n)
            | types::Aggregate::Min(n)
            | types::Aggregate::Sum(n)
            | types::Aggregate::CountDistinct(n)
            | types::Aggregate::SumDistinct(n)
            | types::Aggregate::AvgDistinct(n)
            | types::Aggregate::ApproxCountDistinct(n)
            | types::Aggregate::GroupAs(n) => named(n),
            types::Aggregate::PercentileDisc(..) | types::Aggregate::ApproxPercentile(..) => 0,
        }
    }
    match node {
        types::Node::DataSource(ds, _) => usize::from(matches!(ds, common::DataSource::Stdin(..))),
        types::Node::Filter(f, child) => formula(f) + stdin_reads(child),
        types::Node::Map(list, child) => list.iter().map(named).sum::<usize>() + stdin_reads(child),
        types::Node::GroupBy(_, aggregates, child) => {
            aggregates.iter().map(aggregate).sum::<usize>() + stdin_reads(child)
        }
        types::Node::Limit(_, child)
        | types::Node::Offset(_, child)
        | types::Node::OrderBy(_, _, child)
        | types::Node::Distinct(child)
        | types::Node::Alias(_, _, child) => stdin_reads(child),
        types::Node::CrossJoin(l, r)
        | types::Node::Union(l, r)
        | types::Node::Intersect(l, r, _)
        | types::Node::Except(l, r, _) => stdin_reads(l) + stdin_reads(r),
        types::Node::LeftJoin(l, r, on) => stdin_reads(l) + stdin_reads(r) + formula(on),
        types::Node::HashJoin {
            left, right, residual, ..
        } => stdin_reads(left) + stdin_reads(right) + residual.as_deref().map_or(0, formula),
    }
}

fn node_reads_stdin(node: &types::Node) -> bool {
    match node {
        types::Node::DataSource(ds, _) => matches!(ds, common::DataSource::Stdin(..)),
        types::Node::Filter(_, child)
        | types::Node::Map(_, child)
        | types::Node::GroupBy(_, _, child)
        | types::Node::Limit(_, child)
        | types::Node::Offset(_, child)
        | types::Node::OrderBy(_, _, child)
        | types::Node::Distinct(child)
        | types::Node::Alias(_, _, child) => node_reads_stdin(child),
        types::Node::CrossJoin(l, r)
        | types::Node::LeftJoin(l, r, _)
        | types::Node::HashJoin { left: l, right: r, .. }
        | types::Node::Union(l, r)
        | types::Node::Intersect(l, r, _)
        | types::Node::Except(l, r, _) => node_reads_stdin(l) || node_reads_stdin(r),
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
                let mut node = build_table_ref_node(ctx, ref0, true)?;
                for table_ref in iter {
                    let right = build_table_ref_node(ctx, table_ref, true)?;
                    if node_reads_stdin(&right) {
                        return Err(ParseError::StdinInJoinRightSide);
                    }
                    node = types::Node::CrossJoin(Box::new(node), Box::new(right));
                }
                Ok(node)
            }
        }
        FromClause::Join {
            left,
            right,
            join_type,
            condition,
        } => {
            let left_aliases = collect_aliases_from_clause(&left);
            let right_alias = get_alias_for_ref(&right);
            let left_node = build_from_node(ctx, *left, true)?;
            let right_node = build_table_ref_node(ctx, right, true)?;
            if node_reads_stdin(&right_node) {
                return Err(ParseError::StdinInJoinRightSide);
            }
            match join_type {
                JoinType::Cross => Ok(types::Node::CrossJoin(Box::new(left_node), Box::new(right_node))),
                JoinType::Full => Err(ParseError::UnsupportedJoinType(
                    "FULL OUTER JOIN is not supported".to_string(),
                )),
                JoinType::Left | JoinType::Inner | JoinType::Right => {
                    let on_expr = condition.as_ref().expect("JOIN requires ON condition");
                    let (equi_keys, residual) = match right_alias.as_deref() {
                        Some(ra) => extract_equi_predicates_from_ast(on_expr, &left_aliases, ra),
                        None => (Vec::new(), Some(on_expr.clone())),
                    };

                    let logical_join_type = match join_type {
                        JoinType::Inner => types::LogicalJoinType::Inner,
                        JoinType::Left => types::LogicalJoinType::Left,
                        JoinType::Right => types::LogicalJoinType::Right,
                        JoinType::Full | JoinType::Cross => unreachable!(),
                    };

                    if equi_keys.is_empty() {
                        let formula = parse_logic_ctx(ctx, on_expr)?;
                        match logical_join_type {
                            types::LogicalJoinType::Left => Ok(types::Node::LeftJoin(
                                Box::new(left_node),
                                Box::new(right_node),
                                formula,
                            )),
                            types::LogicalJoinType::Inner => {
                                let cross = types::Node::CrossJoin(Box::new(left_node), Box::new(right_node));
                                Ok(types::Node::Filter(formula, Box::new(cross)))
                            }
                            types::LogicalJoinType::Right => Err(ParseError::UnsupportedJoinType(
                                "RIGHT JOIN requires an equality condition (e.g., ON a.id = b.id)".to_string(),
                            )),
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
