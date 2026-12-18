//! Bind the aggregates and GROUP BY expressions of HAVING and ORDER BY to GroupBy outputs,
//! rewrite compound grouped SELECT lists, and bind the sort keys of SELECT DISTINCT to the
//! columns that it returns, before ordinary expression planning.

mod compound;
mod distinct_order;

pub(in crate::logical) use compound::{CompoundSelectRewrite, rewrite_compound_select};
pub(in crate::logical) use distinct_order::{rewrite_distinct_order, rewrite_order_group_keys};

use super::expr_match::{
    GroupKeyInfo, TableScope, collect_select_identifiers, expr_is_deterministic, find_group_key, root, with_root,
};
use super::order_by::{self, single_name};
use super::parser::{ParseError, ParseResult, is_aggregate_name, path_name};
use super::types;
use crate::common::unnamed_column;
use crate::functions::FunctionRegistry;
use crate::syntax::ast::{self, Expression, PathExpr, PathSegment, SelectExpression};
use hashbrown::HashSet;

fn visit(expression: &Expression, visitor: &mut impl FnMut(&Expression)) {
    visitor(expression);
    expression.for_each_child(|child| visit(child, visitor));
}

pub(in crate::logical) fn reserved_names(query: &ast::SelectStatement) -> HashSet<String> {
    let mut reserved = HashSet::new();
    collect_select_identifiers(query, false, &mut reserved);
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

pub(in crate::logical) fn has_aggregate(expression: &Expression) -> bool {
    let mut found = false;
    visit(expression, &mut |child| {
        if aggregate_call_parts(child).is_some() {
            found = true;
        }
    });
    found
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

fn column(name: &str) -> Expression {
    Expression::Column(PathExpr::new(vec![PathSegment::AttrName(name.to_string())]))
}

struct Binder<'a> {
    /// What the grouping computes next to its keys, with the column that holds it: aggregates and
    /// the GROUP AS variable.
    bindings: Vec<(Expression, String)>,
    registry: &'a FunctionRegistry,
    reserved: HashSet<String>,
    hidden: Vec<String>,
    added: Vec<SelectExpression>,
    referenced: HashSet<String>,
}

impl Binder<'_> {
    /// The column that holds `computed`, which is added to the grouping if no selected one does.
    /// Volatile expressions are never deduplicated so each call stays independent.
    fn column_of(&mut self, computed: &Expression) -> String {
        let canonical = canonical_aggregate(computed);
        let existing = expr_is_deterministic(computed, self.registry)
            .then(|| self.bindings.iter().find(|(bound, _)| bound == &canonical))
            .flatten();
        let name = if let Some((_, name)) = existing {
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
pub(in crate::logical) struct HavingRewrite {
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

/// Points the names in HAVING at the columns of the grouping.
struct HavingBinder<'a, 'b> {
    keys: &'a [GroupKeyInfo],
    scope: &'a TableScope,
    group_as: Option<&'a str>,
    /// The output columns, as expressions over the columns of the grouping.
    outputs: Vec<(String, Expression)>,
    computed: &'a mut Binder<'b>,
    /// The first column, as the query writes it, that the grouping does not have.
    ungrouped: Option<String>,
}

impl HavingBinder<'_, '_> {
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
        if let Some((_, path)) = find_group_key(expr, self.keys, self.scope) {
            return Some(Expression::Column(path));
        }
        let Expression::Column(path) = expr else {
            return None;
        };
        let name = root(path, &self.scope.tables)?;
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
        // `GROUP BY o.p` calls its key `p`, unless an output column has that name or multiple keys collide.
        let mut raw_matches = self.keys.iter().filter(|key| key.raw_name.as_deref() == Some(name));
        let key = raw_matches.next()?;
        raw_matches
            .next()
            .is_none()
            .then(|| Expression::Column(with_root(path, &key.key_name)))
    }
}

/// Bind HAVING and the aggregates of ORDER BY to the columns of the grouping.
pub(in crate::logical) fn rewrite(
    query: &mut ast::SelectStatement,
    compound: Option<&CompoundSelectRewrite>,
    natural_keys: &[GroupKeyInfo],
    scope: &TableScope,
    registry: &FunctionRegistry,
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
    let group_keys = compound.map_or(natural_keys, |compound| compound.keys.as_slice());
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
        registry,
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
            scope,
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

pub(in crate::logical) fn visible_output(group: &types::Node, hidden: &[String]) -> Vec<types::Named> {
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
    use super::super::expr_match::resolve_ast_group_keys;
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
        let scope = TableScope::from_query(&query);
        let keys = resolve_ast_group_keys(&query, &scope, None, has_aggregate);
        let registry = crate::functions::register_all().unwrap();
        let rewritten = rewrite(&mut query, None, &keys, &scope, &registry).unwrap();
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
        let scope = TableScope::from_query(&query);
        let keys = resolve_ast_group_keys(&query, &scope, None, has_aggregate);
        let registry = crate::functions::register_all().unwrap();
        let rewritten = rewrite(&mut query, None, &keys, &scope, &registry).unwrap();
        assert!(rewritten.hidden.is_empty());
        let Expression::BinaryOperator(_, _, original_right) = original else {
            unreachable!()
        };
        let Expression::BinaryOperator(_, _, right) = &query.having_expr_opt.unwrap().expr else {
            unreachable!()
        };
        assert_eq!(right, &original_right);
    }

    #[test]
    fn volatile_aggregates_are_not_deduplicated_in_compound_or_having() {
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

        let count_inner_aggs = |sql: &str| {
            let mut query = select(sql);
            let scope = TableScope::from_query(&query);
            let keys = resolve_ast_group_keys(&query, &scope, None, has_aggregate);
            let compound = rewrite_compound_select(&mut query, &keys, &scope, &registry)
                .unwrap()
                .expect("expected compound rewrite");
            assert_eq!(compound.items.len(), 2);
            let ast::SelectClause::SelectExpressions(inner) = query.select_clause else {
                unreachable!()
            };
            inner.len()
        };
        assert_eq!(
            count_inner_aggs("select sum(random()) + 0 as a, sum(random()) + 0 as b from it"),
            2
        );
        assert_eq!(
            count_inner_aggs("select sum(opaque_udf()) + 0 as a, sum(opaque_udf()) + 0 as b from it"),
            2
        );
        assert_eq!(count_inner_aggs("select sum(x) + 0 as a, sum(x) + 1 as b from it"), 1);
        assert_eq!(
            count_inner_aggs("select sum(pure_udf()) + 0 as a, sum(pure_udf()) + 0 as b from it"),
            1
        );

        let mut query = select(
            "select k, sum(random()) as total from it group by k having sum(random()) > 0 and sum(random()) < 5",
        );
        let scope = TableScope::from_query(&query);
        let keys = resolve_ast_group_keys(&query, &scope, None, has_aggregate);
        let rewritten = rewrite(&mut query, None, &keys, &scope, &registry).unwrap();
        assert_eq!(rewritten.hidden.len(), 2);
        let ast::SelectClause::SelectExpressions(selected) = query.select_clause else {
            unreachable!()
        };
        assert_eq!(selected.len(), 4);
    }
}
