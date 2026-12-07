//! Rewrites syntactic sugar into core expressions before planning: `BETWEEN` and
//! `NOT BETWEEN` into comparisons, `COALESCE` into nested CASE, `NULLIF` into CASE. The
//! rewrites preserve three-valued logic and evaluation order.

use super::ast::*;

/// Desugar a top-level Query (which may be a set operation or a single SELECT).
pub(crate) fn desugar_query(q: Query) -> Query {
    match q {
        Query::Select(stmt) => Query::Select(Box::new(desugar_statement(*stmt))),
        Query::SetOp { op, all, left, right } => Query::SetOp {
            op,
            all,
            left: Box::new(desugar_query(*left)),
            right: Box::new(desugar_query(*right)),
        },
        Query::Ordered {
            query,
            order_by,
            limit,
            offset,
        } => Query::Ordered {
            query: Box::new(desugar_query(*query)),
            order_by: order_by.map(desugar_order_by),
            limit,
            offset,
        },
        Query::With { ctes, body } => Query::With {
            ctes: ctes
                .into_iter()
                .map(|cte| Cte {
                    name: cte.name,
                    query: Box::new(desugar_query(*cte.query)),
                })
                .collect(),
            body: Box::new(desugar_query(*body)),
        },
    }
}

/// Post-parse AST transformation pass.
/// Rewrites syntactic sugar nodes into core AST nodes:
/// - BETWEEN(x, lo, hi) → x >= lo AND x <= hi
/// - COALESCE(a, b, ...) → nested CASE WHEN IS NOT NULL/MISSING
/// - NULLIF(a, b) → CASE WHEN a = b THEN NULL ELSE a END
pub(crate) fn desugar_statement(stmt: SelectStatement) -> SelectStatement {
    SelectStatement {
        distinct: stmt.distinct,
        select_clause: desugar_select_clause(stmt.select_clause),
        from_clause: desugar_from_clause(stmt.from_clause),
        where_expr_opt: stmt.where_expr_opt.map(|w| WhereExpression::new(desugar_expr(w.expr))),
        group_by_exprs_opt: stmt.group_by_exprs_opt.map(|gb| {
            GroupByExpression::new(
                gb.exprs
                    .into_iter()
                    .map(|r| GroupByReference::new(desugar_expr(r.column_expr), r.as_clause))
                    .collect(),
                gb.group_as_clause,
            )
        }),
        having_expr_opt: stmt.having_expr_opt.map(|h| WhereExpression::new(desugar_expr(h.expr))),
        order_by_expr_opt: stmt.order_by_expr_opt.map(desugar_order_by),
        limit_expr_opt: stmt.limit_expr_opt,
        offset_expr_opt: stmt.offset_expr_opt,
    }
}

fn desugar_order_by(order_by: OrderByExpression) -> OrderByExpression {
    OrderByExpression::new(
        order_by
            .ordering_terms
            .into_iter()
            .map(|term| OrderingTerm {
                expr: desugar_expr(term.expr),
                ordering: term.ordering,
            })
            .collect(),
    )
}

fn desugar_from_clause(from: FromClause) -> FromClause {
    match from {
        FromClause::Tables(_) => from,
        FromClause::Join {
            left,
            right,
            join_type,
            condition,
        } => FromClause::Join {
            left: Box::new(desugar_from_clause(*left)),
            right,
            join_type,
            condition: condition.map(desugar_expr),
        },
    }
}

fn desugar_select_clause(clause: SelectClause) -> SelectClause {
    match clause {
        SelectClause::SelectExpressions(exprs) => {
            SelectClause::SelectExpressions(exprs.into_iter().map(desugar_select_expr).collect())
        }
        SelectClause::ValueConstructor(vc) => SelectClause::ValueConstructor(match vc {
            ValueConstructor::Expression(expr) => ValueConstructor::Expression(desugar_expr(expr)),
            ValueConstructor::TupleConstructor(tc) => ValueConstructor::TupleConstructor(TupleConstructor {
                key_values: tc.key_values.into_iter().map(|(k, v)| (k, desugar_expr(v))).collect(),
            }),
            ValueConstructor::ArrayConstructor(ac) => ValueConstructor::ArrayConstructor(ArrayConstructor {
                values: ac.values.into_iter().map(desugar_expr).collect(),
            }),
        }),
    }
}

fn desugar_select_expr(se: SelectExpression) -> SelectExpression {
    match se {
        SelectExpression::Expression(expr, alias) => SelectExpression::Expression(Box::new(desugar_expr(*expr)), alias),
        SelectExpression::Star => SelectExpression::Star,
    }
}

/// Whether duplicating `expr` during desugaring would re-run a subquery (breaking single-pass
/// `stdin` reads and wasting work) or call a non-deterministic function multiple times per row.
fn should_not_duplicate(expr: &Expression) -> bool {
    match expr {
        Expression::Subquery(_)
        | Expression::InSubquery(_, _)
        | Expression::NotInSubquery(_, _)
        | Expression::Exists(_) => true,
        Expression::FuncCall(name, args, within) => {
            if matches!(
                name.to_ascii_lowercase().as_str(),
                "rand" | "random" | "shuffle" | "now"
            ) {
                return true;
            }
            args.iter().any(|arg| match arg {
                SelectExpression::Expression(inner, _) => should_not_duplicate(inner),
                SelectExpression::Star => false,
            }) || within
                .as_ref()
                .is_some_and(|w| should_not_duplicate(&w.ordering_term.expr))
        }
        Expression::DistinctFuncCall(_, args) => args.iter().any(|arg| match arg {
            SelectExpression::Expression(inner, _) => should_not_duplicate(inner),
            SelectExpression::Star => false,
        }),
        Expression::BinaryOperator(_, l, r)
        | Expression::Like(l, r)
        | Expression::NotLike(l, r)
        | Expression::ILike(l, r)
        | Expression::NotILike(l, r) => should_not_duplicate(l) || should_not_duplicate(r),
        Expression::UnaryOperator(_, inner)
        | Expression::IsNull(inner)
        | Expression::IsNotNull(inner)
        | Expression::IsMissing(inner)
        | Expression::IsNotMissing(inner)
        | Expression::Cast(inner, _) => should_not_duplicate(inner),
        Expression::In(inner, list) | Expression::NotIn(inner, list) => {
            should_not_duplicate(inner) || list.iter().any(should_not_duplicate)
        }
        Expression::Between(v, lo, hi) | Expression::NotBetween(v, lo, hi) => {
            should_not_duplicate(v) || should_not_duplicate(lo) || should_not_duplicate(hi)
        }
        Expression::CaseWhenExpression(cwe) => {
            cwe.branches
                .iter()
                .any(|(c, t)| should_not_duplicate(c) || should_not_duplicate(t))
                || cwe.else_expr.as_deref().is_some_and(should_not_duplicate)
        }
        Expression::Column(_) | Expression::Value(_) => false,
    }
}

/// Recursively walk an expression, rewriting sugar nodes.
/// Rewrites BETWEEN (Step 17), COALESCE/NULLIF (Step 21).
pub(crate) fn desugar_expr(expr: Expression) -> Expression {
    match expr {
        Expression::BinaryOperator(op, l, r) => {
            Expression::BinaryOperator(op, Box::new(desugar_expr(*l)), Box::new(desugar_expr(*r)))
        }
        Expression::UnaryOperator(op, inner) => Expression::UnaryOperator(op, Box::new(desugar_expr(*inner))),
        Expression::CaseWhenExpression(cwe) => {
            let branches = cwe
                .branches
                .into_iter()
                .map(|(cond, then_e)| (desugar_expr(cond), desugar_expr(then_e)))
                .collect();
            let else_expr = cwe.else_expr.map(|e| Box::new(desugar_expr(*e)));
            Expression::CaseWhenExpression(CaseWhenExpression { branches, else_expr })
        }
        Expression::FuncCall(ref name, ref args, None) if name.eq_ignore_ascii_case("coalesce") => {
            desugar_coalesce(name, args)
        }
        Expression::FuncCall(ref name, ref args, None) if name.eq_ignore_ascii_case("nullif") => {
            desugar_nullif(name, args)
        }
        Expression::FuncCall(name, args, within) => {
            let args = args.into_iter().map(desugar_select_expr).collect();
            let within = within.map(|w| {
                WithinGroupClause::new(OrderByExpression::new(vec![OrderingTerm {
                    expr: desugar_expr(w.ordering_term.expr),
                    ordering: w.ordering_term.ordering,
                }]))
            });
            Expression::FuncCall(name, args, within)
        }
        Expression::DistinctFuncCall(name, args) => {
            let args = args.into_iter().map(desugar_select_expr).collect();
            Expression::DistinctFuncCall(name, args)
        }
        Expression::IsNull(inner) => Expression::IsNull(Box::new(desugar_expr(*inner))),
        Expression::IsNotNull(inner) => Expression::IsNotNull(Box::new(desugar_expr(*inner))),
        Expression::IsMissing(inner) => Expression::IsMissing(Box::new(desugar_expr(*inner))),
        Expression::IsNotMissing(inner) => Expression::IsNotMissing(Box::new(desugar_expr(*inner))),
        Expression::Like(l, r) => Expression::Like(Box::new(desugar_expr(*l)), Box::new(desugar_expr(*r))),
        Expression::NotLike(l, r) => Expression::NotLike(Box::new(desugar_expr(*l)), Box::new(desugar_expr(*r))),
        Expression::ILike(l, r) => Expression::ILike(Box::new(desugar_expr(*l)), Box::new(desugar_expr(*r))),
        Expression::NotILike(l, r) => Expression::NotILike(Box::new(desugar_expr(*l)), Box::new(desugar_expr(*r))),
        Expression::In(expr, list) => Expression::In(
            Box::new(desugar_expr(*expr)),
            list.into_iter().map(desugar_expr).collect(),
        ),
        Expression::NotIn(expr, list) => Expression::NotIn(
            Box::new(desugar_expr(*expr)),
            list.into_iter().map(desugar_expr).collect(),
        ),
        Expression::InSubquery(expr, q) => {
            Expression::InSubquery(Box::new(desugar_expr(*expr)), Box::new(desugar_query(*q)))
        }
        Expression::NotInSubquery(expr, q) => {
            Expression::NotInSubquery(Box::new(desugar_expr(*expr)), Box::new(desugar_query(*q)))
        }
        Expression::Exists(q) => Expression::Exists(Box::new(desugar_query(*q))),
        Expression::Between(expr, lo, hi) => {
            // BETWEEN(x, lo, hi) → x >= lo AND x <= hi when `x` is safe to evaluate twice;
            // keep native `Between` when `x` contains a subquery or non-deterministic call.
            let x = desugar_expr(*expr);
            let lo = desugar_expr(*lo);
            let hi = desugar_expr(*hi);
            if should_not_duplicate(&x) {
                return Expression::Between(Box::new(x), Box::new(lo), Box::new(hi));
            }
            Expression::BinaryOperator(
                BinaryOperator::And,
                Box::new(Expression::BinaryOperator(
                    BinaryOperator::GreaterEqual,
                    Box::new(x.clone()),
                    Box::new(lo),
                )),
                Box::new(Expression::BinaryOperator(
                    BinaryOperator::LessEqual,
                    Box::new(x),
                    Box::new(hi),
                )),
            )
        }
        Expression::NotBetween(expr, lo, hi) => {
            // NOT BETWEEN(x, lo, hi) → x < lo OR x > hi when `x` is safe to evaluate twice;
            // keep native `NotBetween` when `x` contains a subquery or non-deterministic call.
            let x = desugar_expr(*expr);
            let lo = desugar_expr(*lo);
            let hi = desugar_expr(*hi);
            if should_not_duplicate(&x) {
                return Expression::NotBetween(Box::new(x), Box::new(lo), Box::new(hi));
            }
            Expression::BinaryOperator(
                BinaryOperator::Or,
                Box::new(Expression::BinaryOperator(
                    BinaryOperator::LessThan,
                    Box::new(x.clone()),
                    Box::new(lo),
                )),
                Box::new(Expression::BinaryOperator(
                    BinaryOperator::MoreThan,
                    Box::new(x),
                    Box::new(hi),
                )),
            )
        }
        Expression::Cast(inner, cast_type) => Expression::Cast(Box::new(desugar_expr(*inner)), cast_type),
        Expression::Subquery(stmt) => Expression::Subquery(Box::new(desugar_statement(*stmt))),
        // Leaf nodes — no children to recurse into
        Expression::Column(_) | Expression::Value(_) => expr,
    }
}

/// COALESCE(a, b, c, ...) →
///   CASE WHEN a IS NOT NULL AND a IS NOT MISSING THEN a
///        ELSE COALESCE(b, c, ...) END
/// Base cases: COALESCE() → NULL, COALESCE(a) → a
fn desugar_coalesce(name: &str, args: &[SelectExpression]) -> Expression {
    if args.iter().any(|se| matches!(se, SelectExpression::Star)) {
        return Expression::FuncCall(
            name.to_string(),
            args.iter().cloned().map(desugar_select_expr).collect(),
            None,
        );
    }
    let exprs: Vec<Expression> = args
        .iter()
        .map(|se| match se {
            SelectExpression::Expression(e, _) => (**e).clone(),
            SelectExpression::Star => unreachable!(),
        })
        .collect();

    if exprs.is_empty() {
        return Expression::Value(Value::Null);
    }

    if exprs.len() == 1 {
        return desugar_expr(exprs.into_iter().next().unwrap());
    }

    if exprs[..exprs.len() - 1].iter().any(should_not_duplicate) {
        return Expression::FuncCall(
            name.to_string(),
            exprs
                .into_iter()
                .map(|e| SelectExpression::Expression(Box::new(desugar_expr(e)), None))
                .collect(),
            None,
        );
    }

    let first = desugar_expr(exprs[0].clone());
    let rest_args: Vec<SelectExpression> = exprs[1..]
        .iter()
        .map(|e| SelectExpression::Expression(Box::new(e.clone()), None))
        .collect();
    let rest = desugar_coalesce(name, &rest_args);

    Expression::CaseWhenExpression(CaseWhenExpression {
        branches: vec![(
            Expression::BinaryOperator(
                BinaryOperator::And,
                Box::new(Expression::IsNotNull(Box::new(first.clone()))),
                Box::new(Expression::IsNotMissing(Box::new(first.clone()))),
            ),
            first,
        )],
        else_expr: Some(Box::new(rest)),
    })
}

/// NULLIF(a, b) → CASE WHEN a = b THEN NULL ELSE a END
fn desugar_nullif(name: &str, args: &[SelectExpression]) -> Expression {
    if args.len() != 2 || args.iter().any(|se| matches!(se, SelectExpression::Star)) {
        // Invalid NULLIF — preserve arguments so planner rejects it cleanly
        return Expression::FuncCall(
            name.to_string(),
            args.iter().cloned().map(desugar_select_expr).collect(),
            None,
        );
    }
    let exprs: Vec<Expression> = args
        .iter()
        .map(|se| match se {
            SelectExpression::Expression(e, _) => (**e).clone(),
            SelectExpression::Star => unreachable!(),
        })
        .collect();

    let a = desugar_expr(exprs[0].clone());
    let b = desugar_expr(exprs[1].clone());

    if should_not_duplicate(&a) {
        return Expression::FuncCall(
            name.to_string(),
            vec![
                SelectExpression::Expression(Box::new(a), None),
                SelectExpression::Expression(Box::new(b), None),
            ],
            None,
        );
    }

    Expression::CaseWhenExpression(CaseWhenExpression {
        branches: vec![(
            Expression::BinaryOperator(BinaryOperator::Equal, Box::new(a.clone()), Box::new(b)),
            Expression::Value(Value::Null),
        )],
        else_expr: Some(Box::new(a)),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_desugar_identity() {
        // Desugaring a simple expression should return it unchanged
        let expr = Expression::Value(Value::Integral(42));
        let result = desugar_expr(expr.clone());
        assert_eq!(result, expr);
    }

    #[test]
    fn test_desugar_nested_expression() {
        let expr = Expression::BinaryOperator(
            BinaryOperator::Plus,
            Box::new(Expression::Value(Value::Integral(1))),
            Box::new(Expression::Value(Value::Integral(2))),
        );
        let result = desugar_expr(expr.clone());
        assert_eq!(result, expr);
    }

    #[test]
    fn test_desugar_between() {
        // x BETWEEN 1 AND 10 → x >= 1 AND x <= 10
        let x = Expression::Column(PathExpr::new(vec![PathSegment::AttrName("x".to_string())]));
        let lo = Expression::Value(Value::Integral(1));
        let hi = Expression::Value(Value::Integral(10));
        let between = Expression::Between(Box::new(x.clone()), Box::new(lo.clone()), Box::new(hi.clone()));
        let result = desugar_expr(between);
        let expected = Expression::BinaryOperator(
            BinaryOperator::And,
            Box::new(Expression::BinaryOperator(
                BinaryOperator::GreaterEqual,
                Box::new(x.clone()),
                Box::new(lo),
            )),
            Box::new(Expression::BinaryOperator(
                BinaryOperator::LessEqual,
                Box::new(x),
                Box::new(hi),
            )),
        );
        assert_eq!(result, expected);
    }

    #[test]
    fn test_desugar_not_between() {
        // x NOT BETWEEN 1 AND 10 → x < 1 OR x > 10
        let x = Expression::Column(PathExpr::new(vec![PathSegment::AttrName("x".to_string())]));
        let lo = Expression::Value(Value::Integral(1));
        let hi = Expression::Value(Value::Integral(10));
        let not_between = Expression::NotBetween(Box::new(x.clone()), Box::new(lo.clone()), Box::new(hi.clone()));
        let result = desugar_expr(not_between);
        let expected = Expression::BinaryOperator(
            BinaryOperator::Or,
            Box::new(Expression::BinaryOperator(
                BinaryOperator::LessThan,
                Box::new(x.clone()),
                Box::new(lo),
            )),
            Box::new(Expression::BinaryOperator(
                BinaryOperator::MoreThan,
                Box::new(x),
                Box::new(hi),
            )),
        );
        assert_eq!(result, expected);
    }

    #[test]
    fn test_desugar_coalesce_two_args() {
        // COALESCE(a, b) → CASE WHEN a IS NOT NULL AND a IS NOT MISSING THEN a ELSE b END
        let a = Expression::Column(PathExpr::new(vec![PathSegment::AttrName("a".to_string())]));
        let b = Expression::Column(PathExpr::new(vec![PathSegment::AttrName("b".to_string())]));
        let coalesce = Expression::FuncCall(
            "coalesce".to_string(),
            vec![
                SelectExpression::Expression(Box::new(a.clone()), None),
                SelectExpression::Expression(Box::new(b.clone()), None),
            ],
            None,
        );
        let result = desugar_expr(coalesce);
        let expected = Expression::CaseWhenExpression(CaseWhenExpression {
            branches: vec![(
                Expression::BinaryOperator(
                    BinaryOperator::And,
                    Box::new(Expression::IsNotNull(Box::new(a.clone()))),
                    Box::new(Expression::IsNotMissing(Box::new(a.clone()))),
                ),
                a,
            )],
            else_expr: Some(Box::new(b)),
        });
        assert_eq!(result, expected);
    }

    #[test]
    fn test_desugar_coalesce_three_args() {
        // COALESCE(a, b, c) → nested CASE WHEN
        let a = Expression::Column(PathExpr::new(vec![PathSegment::AttrName("a".to_string())]));
        let b = Expression::Column(PathExpr::new(vec![PathSegment::AttrName("b".to_string())]));
        let c = Expression::Column(PathExpr::new(vec![PathSegment::AttrName("c".to_string())]));
        let coalesce = Expression::FuncCall(
            "coalesce".to_string(),
            vec![
                SelectExpression::Expression(Box::new(a.clone()), None),
                SelectExpression::Expression(Box::new(b.clone()), None),
                SelectExpression::Expression(Box::new(c.clone()), None),
            ],
            None,
        );
        let result = desugar_expr(coalesce);

        // Should be CASE WHEN a IS NOT NULL AND a IS NOT MISSING THEN a
        //   ELSE CASE WHEN b IS NOT NULL AND b IS NOT MISSING THEN b ELSE c END END
        let inner = Expression::CaseWhenExpression(CaseWhenExpression {
            branches: vec![(
                Expression::BinaryOperator(
                    BinaryOperator::And,
                    Box::new(Expression::IsNotNull(Box::new(b.clone()))),
                    Box::new(Expression::IsNotMissing(Box::new(b.clone()))),
                ),
                b,
            )],
            else_expr: Some(Box::new(c)),
        });
        let expected = Expression::CaseWhenExpression(CaseWhenExpression {
            branches: vec![(
                Expression::BinaryOperator(
                    BinaryOperator::And,
                    Box::new(Expression::IsNotNull(Box::new(a.clone()))),
                    Box::new(Expression::IsNotMissing(Box::new(a.clone()))),
                ),
                a,
            )],
            else_expr: Some(Box::new(inner)),
        });
        assert_eq!(result, expected);
    }

    #[test]
    fn test_desugar_coalesce_single_arg() {
        // COALESCE(a) → a
        let a = Expression::Column(PathExpr::new(vec![PathSegment::AttrName("a".to_string())]));
        let coalesce = Expression::FuncCall(
            "coalesce".to_string(),
            vec![SelectExpression::Expression(Box::new(a.clone()), None)],
            None,
        );
        let result = desugar_expr(coalesce);
        assert_eq!(result, a);
    }

    #[test]
    fn test_desugar_coalesce_no_args() {
        // COALESCE() → NULL
        let coalesce = Expression::FuncCall("coalesce".to_string(), vec![], None);
        let result = desugar_expr(coalesce);
        assert_eq!(result, Expression::Value(Value::Null));
    }

    #[test]
    fn test_desugar_coalesce_case_insensitive() {
        // COALESCE should be recognized case-insensitively
        let a = Expression::Column(PathExpr::new(vec![PathSegment::AttrName("a".to_string())]));
        let b = Expression::Column(PathExpr::new(vec![PathSegment::AttrName("b".to_string())]));
        let coalesce = Expression::FuncCall(
            "COALESCE".to_string(),
            vec![
                SelectExpression::Expression(Box::new(a.clone()), None),
                SelectExpression::Expression(Box::new(b.clone()), None),
            ],
            None,
        );
        let result = desugar_expr(coalesce);
        match result {
            Expression::CaseWhenExpression(_) => {} // desugared correctly
            other => panic!("Expected CaseWhenExpression, got {:?}", other),
        }
    }

    #[test]
    fn test_desugar_nullif() {
        // NULLIF(a, b) → CASE WHEN a = b THEN NULL ELSE a END
        let a = Expression::Column(PathExpr::new(vec![PathSegment::AttrName("a".to_string())]));
        let b = Expression::Column(PathExpr::new(vec![PathSegment::AttrName("b".to_string())]));
        let nullif = Expression::FuncCall(
            "nullif".to_string(),
            vec![
                SelectExpression::Expression(Box::new(a.clone()), None),
                SelectExpression::Expression(Box::new(b.clone()), None),
            ],
            None,
        );
        let result = desugar_expr(nullif);
        let expected = Expression::CaseWhenExpression(CaseWhenExpression {
            branches: vec![(
                Expression::BinaryOperator(BinaryOperator::Equal, Box::new(a.clone()), Box::new(b)),
                Expression::Value(Value::Null),
            )],
            else_expr: Some(Box::new(a)),
        });
        assert_eq!(result, expected);
    }

    #[test]
    fn test_desugar_nullif_case_insensitive() {
        // NULLIF should be recognized case-insensitively
        let a = Expression::Column(PathExpr::new(vec![PathSegment::AttrName("a".to_string())]));
        let b = Expression::Column(PathExpr::new(vec![PathSegment::AttrName("b".to_string())]));
        let nullif = Expression::FuncCall(
            "NULLIF".to_string(),
            vec![
                SelectExpression::Expression(Box::new(a.clone()), None),
                SelectExpression::Expression(Box::new(b.clone()), None),
            ],
            None,
        );
        let result = desugar_expr(nullif);
        match result {
            Expression::CaseWhenExpression(_) => {} // desugared correctly
            other => panic!("Expected CaseWhenExpression, got {:?}", other),
        }
    }

    #[test]
    fn test_desugar_nullif_wrong_arg_count() {
        // NULLIF with wrong number of args should remain as FuncCall
        let a = Expression::Column(PathExpr::new(vec![PathSegment::AttrName("a".to_string())]));
        let nullif = Expression::FuncCall(
            "nullif".to_string(),
            vec![SelectExpression::Expression(Box::new(a.clone()), None)],
            None,
        );
        let result = desugar_expr(nullif);
        match result {
            Expression::FuncCall(name, _, _) => assert_eq!(name, "nullif"),
            other => panic!("Expected FuncCall, got {:?}", other),
        }
    }
}
