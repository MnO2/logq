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
    let path_expr = &table_reference.path_expr;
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
    include_base_name: bool,
) -> Vec<common::Binding> {
    let path_expr = match &table_reference.path_expr.path_segments[0] {
        PathSegment::AttrName(s) => {
            if data_sources.contains_key(s) {
                PathExpr::new(
                    table_reference
                        .path_expr
                        .path_segments
                        .iter()
                        .skip(1)
                        .cloned()
                        .collect(),
                )
            } else {
                table_reference.path_expr.clone()
            }
        }
        _ => table_reference.path_expr.clone(),
    };

    let name = table_reference
        .as_clause
        .clone()
        .or_else(|| include_base_name.then(|| get_alias_for_ref(table_reference)));
    if let Some(name) = name {
        let preserve_source = path_expr.path_segments.is_empty();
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
    table_ref: &TableReference,
) -> ParseResult<common::DataSource> {
    match &table_ref.path_expr.path_segments[0] {
        PathSegment::AttrName(name) => data_sources.get(name).cloned().ok_or_else(|| {
            let mut available: Vec<_> = data_sources.keys().cloned().collect();
            available.sort();
            ParseError::UnknownTable(name.clone(), available.join(", "))
        }),
        _ => Err(ParseError::FromClausePathInvalidTableReference),
    }
}

fn extract_base_name(table_ref: &TableReference) -> ParseResult<String> {
    match &table_ref.path_expr.path_segments[0] {
        PathSegment::AttrName(s) => Ok(s.clone()),
        _ => Err(ParseError::FromClausePathInvalidTableReference),
    }
}

/// Collect table aliases (or base names) from a FromClause subtree.
fn collect_aliases_from_clause(from_clause: &ast::FromClause) -> HashSet<String> {
    let refs = from_clause.collect_table_references();
    refs.into_iter().map(get_alias_for_ref).collect()
}

pub(super) fn get_alias_for_ref(table_ref: &ast::TableReference) -> String {
    table_ref
        .as_clause
        .clone()
        .unwrap_or_else(|| match &table_ref.path_expr.path_segments[0] {
            ast::PathSegment::AttrName(s) => s.clone(),
            _ => String::new(),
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
            types::Named::Star | types::Named::StarExcept(_) => 0,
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
            types::Expression::Subquery(node, _) => stdin_reads(node),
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
            types::Formula::InSubquery(e, node, _) | types::Formula::NotInSubquery(e, node, _) => {
                expression(e) + stdin_reads(node)
            }
            types::Formula::Exists(node, _) => stdin_reads(node),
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
    table_ref: &TableReference,
    include_table_scopes: bool,
) -> ParseResult<types::Node> {
    if let PathSegment::AttrName(name) = &table_ref.path_expr.path_segments[0] {
        if let Some(cte_node) = ctx.ctes.get(name) {
            if table_ref.path_expr.path_segments.len() > 1 {
                return Err(ParseError::FromClausePathInvalidTableReference);
            }
            if include_table_scopes || table_ref.as_clause.is_some() {
                let alias = get_alias_for_ref(table_ref);
                return Ok(types::Node::Alias(alias, true, Box::new(cte_node.clone())));
            }
            return Ok(cte_node.clone());
        }
    }
    let ds = lookup_data_source(&ctx.parsing.data_sources, table_ref)?;
    let bindings = to_bindings_for_ref(&ctx.parsing.data_sources, table_ref, include_table_scopes);
    Ok(types::Node::DataSource(ds, bindings))
}

pub(super) fn build_from_node(
    ctx: &PlanCtx<'_>,
    from_clause: &FromClause,
    include_table_scopes: bool,
) -> ParseResult<types::Node> {
    match from_clause {
        FromClause::Tables(table_references) => {
            if table_references.len() == 1 {
                let ref0 = &table_references[0];
                build_table_ref_node(ctx, ref0, include_table_scopes)
            } else {
                let ref0 = &table_references[0];
                let mut node = build_table_ref_node(ctx, ref0, true)?;
                for table_ref in table_references.iter().skip(1) {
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
            let left_node = build_from_node(ctx, left, true)?;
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
                    let left_aliases = collect_aliases_from_clause(left);
                    let right_alias = get_alias_for_ref(right);

                    let (equi_keys, residual) = extract_equi_predicates_from_ast(on_expr, &left_aliases, &right_alias);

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
    fn leftmost_name(fc: &FromClause) -> ParseResult<String> {
        match fc {
            FromClause::Tables(refs) => {
                let first = refs.first().ok_or(ParseError::FromClausePathInvalidTableReference)?;
                extract_base_name(first)
            }
            FromClause::Join { left, .. } => leftmost_name(left),
        }
    }
    let primary_table_name = leftmost_name(from_clause)?;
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

fn node_reads_jsonl(node: &types::Node) -> bool {
    match node {
        types::Node::DataSource(ds, _) => matches!(
            ds,
            common::DataSource::File(_, fmt, _)
                | common::DataSource::Files(_, fmt, _)
                | common::DataSource::Stdin(fmt, _)
                if fmt == "jsonl"
        ),
        types::Node::Filter(_, child)
        | types::Node::Map(_, child)
        | types::Node::GroupBy(_, _, child)
        | types::Node::Limit(_, child)
        | types::Node::Offset(_, child)
        | types::Node::OrderBy(_, _, child)
        | types::Node::Distinct(child)
        | types::Node::Alias(_, _, child) => node_reads_jsonl(child),
        types::Node::CrossJoin(l, r)
        | types::Node::LeftJoin(l, r, _)
        | types::Node::HashJoin { left: l, right: r, .. }
        | types::Node::Union(l, r)
        | types::Node::Intersect(l, r, _)
        | types::Node::Except(l, r, _) => node_reads_jsonl(l) || node_reads_jsonl(r),
    }
}

/// Returns true when any table reference in `from_clause` reads JSONL data (directly or via a CTE),
/// so a qualified path like `n.x` may refer to a nested JSON object field `"n"` rather than an
/// enclosing query's table alias `n`.
pub(super) fn from_clause_has_jsonl(
    from_clause: &FromClause,
    data_sources: &common::DataSourceRegistry,
    ctes: &HashMap<String, types::Node>,
) -> bool {
    from_clause.collect_table_references().into_iter().any(|table_ref| {
        let Some(PathSegment::AttrName(name)) = table_ref.path_expr.path_segments.first() else {
            return false;
        };
        if let Some(cte_node) = ctes.get(name) {
            return node_reads_jsonl(cte_node);
        }
        matches!(
            data_sources.get(name),
            Some(
                common::DataSource::File(_, fmt, _)
                    | common::DataSource::Files(_, fmt, _)
                    | common::DataSource::Stdin(fmt, _)
            ) if fmt == "jsonl"
        )
    })
}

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
    query_aliases
}
