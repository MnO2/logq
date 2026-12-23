//! Rewrites simple leaf `BETWEEN`/`NOT BETWEEN` into range comparisons before planning,
//! simplifies trivial 0-/1-arg `COALESCE`, and keeps multi-arg `COALESCE`, `NULLIF`, and
//! non-leaf `BETWEEN` native so expressions are evaluated once without exponential AST growth.

use super::ast::*;
use crate::common::position::Position;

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
/// Rewrites leaf `BETWEEN`/`NOT BETWEEN` into comparisons for range predicate pushdown, and
/// simplifies 0-/1-argument `COALESCE`. Multi-argument `COALESCE`, `NULLIF`, and non-leaf
/// `BETWEEN` stay native so the planner lowers them to `Expression::Coalesce`,
/// `Expression::NullIf`, and `Formula::Between` in linear AST size with single evaluation.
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

fn desugar_table_ref(mut table_ref: TableReference) -> TableReference {
    if let TableSource::Subquery(sub) = table_ref.source {
        table_ref.source = TableSource::Subquery(Box::new(desugar_query(*sub)));
    }
    table_ref
}

fn desugar_from_clause(from: FromClause) -> FromClause {
    match from {
        FromClause::Tables(refs) => FromClause::Tables(refs.into_iter().map(desugar_table_ref).collect()),
        FromClause::Comma(operands) => FromClause::Comma(operands.into_iter().map(desugar_from_clause).collect()),
        FromClause::Join {
            left,
            right,
            join_type,
            condition,
            using_columns,
        } => FromClause::Join {
            left: Box::new(desugar_from_clause(*left)),
            right: desugar_table_ref(right),
            join_type,
            condition: condition.map(desugar_expr),
            using_columns,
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

/// Only leaf expressions (`Column` or literal `Value`) may be duplicated by `BETWEEN` desugaring:
/// duplicating compound expressions risks exponential AST blowup ($2^k$) and re-evaluates
/// expensive, fallible, non-deterministic, or subquery expressions twice per row.
fn is_leaf_expr(expr: &Expression) -> bool {
    matches!(expr, Expression::Column(_) | Expression::Value(_))
}

/// Recursively walk an expression, rewriting leaf `BETWEEN` and trivial `COALESCE` forms.
pub(crate) fn desugar_expr(expr: Expression) -> Expression {
    match expr {
        Expression::FuncCall(ref name, ref args, None, position) if name.eq_ignore_ascii_case("coalesce") => {
            desugar_coalesce(name, args, position)
        }
        // `NULLIF(a, b)` intentionally stays as a `FuncCall` so the logical planner lowers it
        // directly to native `Expression::NullIf` without duplicating `a` into a `CASE` tree.
        Expression::InSubquery(expr, q, position) => {
            Expression::InSubquery(Box::new(desugar_expr(*expr)), Box::new(desugar_query(*q)), position)
        }
        Expression::NotInSubquery(expr, q, position) => {
            Expression::NotInSubquery(Box::new(desugar_expr(*expr)), Box::new(desugar_query(*q)), position)
        }
        Expression::Exists(q) => Expression::Exists(Box::new(desugar_query(*q))),
        Expression::Subquery(q, position) => Expression::Subquery(Box::new(desugar_query(*q)), position),
        Expression::CaseWhenExpression(cwe) => {
            let operand = cwe.operand.map(|op| desugar_expr(*op));
            // Keep non-leaf simple `CASE expr WHEN ...` native when there are 2+ branches (matching
            // `BETWEEN` and `NULLIF`) so nested `CASE` avoids exponential AST blowup and evaluates
            // volatile/expensive operands once per row.
            let inline_operand = operand
                .as_ref()
                .is_some_and(|op| cwe.branches.len() <= 1 || is_leaf_expr(op));
            let branches = cwe
                .branches
                .into_iter()
                .map(|(cond, then_expr)| {
                    let cond = desugar_expr(cond);
                    let then_expr = desugar_expr(then_expr);
                    let rewritten_cond = if inline_operand {
                        let op = operand.as_ref().unwrap();
                        Expression::BinaryOperator(
                            BinaryOperator::Equal,
                            Box::new(op.clone()),
                            Box::new(cond),
                            Position::UNKNOWN,
                        )
                    } else {
                        cond
                    };
                    (rewritten_cond, then_expr)
                })
                .collect();
            let else_expr = cwe.else_expr.map(|e| Box::new(desugar_expr(*e)));
            Expression::CaseWhenExpression(CaseWhenExpression {
                operand: if inline_operand { None } else { operand.map(Box::new) },
                branches,
                else_expr,
            })
        }
        Expression::Between(expr, lo, hi, position) => {
            // BETWEEN(x, lo, hi) → x >= lo AND x <= hi only when `x` is a leaf column/literal
            // (enabling SIMD range kernels and scan pushdown without AST blowup or re-evaluation).
            let x = desugar_expr(*expr);
            let lo = desugar_expr(*lo);
            let hi = desugar_expr(*hi);
            if !is_leaf_expr(&x) {
                return Expression::Between(Box::new(x), Box::new(lo), Box::new(hi), position);
            }
            Expression::BinaryOperator(
                BinaryOperator::And,
                Box::new(Expression::BinaryOperator(
                    BinaryOperator::GreaterEqual,
                    Box::new(x.clone()),
                    Box::new(lo),
                    position,
                )),
                Box::new(Expression::BinaryOperator(
                    BinaryOperator::LessEqual,
                    Box::new(x),
                    Box::new(hi),
                    position,
                )),
                Position::UNKNOWN,
            )
        }
        Expression::NotBetween(expr, lo, hi, position) => {
            // NOT BETWEEN(x, lo, hi) → x < lo OR x > hi only when `x` is a leaf column/literal.
            let x = desugar_expr(*expr);
            let lo = desugar_expr(*lo);
            let hi = desugar_expr(*hi);
            if !is_leaf_expr(&x) {
                return Expression::NotBetween(Box::new(x), Box::new(lo), Box::new(hi), position);
            }
            Expression::BinaryOperator(
                BinaryOperator::Or,
                Box::new(Expression::BinaryOperator(
                    BinaryOperator::LessThan,
                    Box::new(x.clone()),
                    Box::new(lo),
                    position,
                )),
                Box::new(Expression::BinaryOperator(
                    BinaryOperator::MoreThan,
                    Box::new(x),
                    Box::new(hi),
                    position,
                )),
                Position::UNKNOWN,
            )
        }
        other => other.map_children(desugar_expr),
    }
}

/// Simplify `COALESCE()` → `NULL` and `COALESCE(a)` → `a`; preserve 2+ argument `COALESCE`
/// so the logical planner lowers it directly to native `Expression::Coalesce` without
/// triplicating arguments into nested `CASE` expressions.
fn desugar_coalesce(name: &str, args: &[SelectExpression], position: Position) -> Expression {
    if args.iter().any(|se| matches!(se, SelectExpression::Star)) {
        return Expression::FuncCall(
            name.to_string(),
            args.iter().cloned().map(desugar_select_expr).collect(),
            None,
            position,
        );
    }
    match args {
        [] => Expression::Value(Value::Null),
        [SelectExpression::Expression(e, _)] => desugar_expr((**e).clone()),
        _ => Expression::FuncCall(
            name.to_string(),
            args.iter().cloned().map(desugar_select_expr).collect(),
            None,
            position,
        ),
    }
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
            Position::UNKNOWN,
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
        let between = Expression::Between(
            Box::new(x.clone()),
            Box::new(lo.clone()),
            Box::new(hi.clone()),
            Position::UNKNOWN,
        );
        let result = desugar_expr(between);
        let expected = Expression::BinaryOperator(
            BinaryOperator::And,
            Box::new(Expression::BinaryOperator(
                BinaryOperator::GreaterEqual,
                Box::new(x.clone()),
                Box::new(lo),
                Position::UNKNOWN,
            )),
            Box::new(Expression::BinaryOperator(
                BinaryOperator::LessEqual,
                Box::new(x),
                Box::new(hi),
                Position::UNKNOWN,
            )),
            Position::UNKNOWN,
        );
        assert_eq!(result, expected);
    }

    #[test]
    fn test_desugar_not_between() {
        // x NOT BETWEEN 1 AND 10 → x < 1 OR x > 10
        let x = Expression::Column(PathExpr::new(vec![PathSegment::AttrName("x".to_string())]));
        let lo = Expression::Value(Value::Integral(1));
        let hi = Expression::Value(Value::Integral(10));
        let not_between = Expression::NotBetween(
            Box::new(x.clone()),
            Box::new(lo.clone()),
            Box::new(hi.clone()),
            Position::UNKNOWN,
        );
        let result = desugar_expr(not_between);
        let expected = Expression::BinaryOperator(
            BinaryOperator::Or,
            Box::new(Expression::BinaryOperator(
                BinaryOperator::LessThan,
                Box::new(x.clone()),
                Box::new(lo),
                Position::UNKNOWN,
            )),
            Box::new(Expression::BinaryOperator(
                BinaryOperator::MoreThan,
                Box::new(x),
                Box::new(hi),
                Position::UNKNOWN,
            )),
            Position::UNKNOWN,
        );
        assert_eq!(result, expected);
    }

    #[test]
    fn test_desugar_between_non_leaf_stays_native() {
        // Compound LHS stays native `Between` to avoid exponential AST growth and re-evaluation.
        let x = Expression::BinaryOperator(
            BinaryOperator::Plus,
            Box::new(Expression::Column(PathExpr::new(vec![PathSegment::AttrName(
                "x".to_string(),
            )]))),
            Box::new(Expression::Value(Value::Integral(1))),
            Position::UNKNOWN,
        );
        let lo = Expression::Value(Value::Integral(1));
        let hi = Expression::Value(Value::Integral(10));
        let between = Expression::Between(
            Box::new(x.clone()),
            Box::new(lo.clone()),
            Box::new(hi.clone()),
            Position::UNKNOWN,
        );
        assert_eq!(desugar_expr(between.clone()), between);

        let not_between = Expression::NotBetween(Box::new(x), Box::new(lo), Box::new(hi), Position::UNKNOWN);
        assert_eq!(desugar_expr(not_between.clone()), not_between);
    }

    #[test]
    fn test_desugar_coalesce_preserves_multi_arg_native() {
        // Multi-arg COALESCE stays a FuncCall so the planner lowers it to native `Expression::Coalesce`
        // without triplicating arguments into nested CASE expressions.
        let a = Expression::Column(PathExpr::new(vec![PathSegment::AttrName("a".to_string())]));
        let b = Expression::Column(PathExpr::new(vec![PathSegment::AttrName("b".to_string())]));
        let coalesce = Expression::FuncCall(
            "coalesce".to_string(),
            vec![
                SelectExpression::Expression(Box::new(a.clone()), None),
                SelectExpression::Expression(Box::new(b.clone()), None),
            ],
            None,
            Position::UNKNOWN,
        );
        let result = desugar_expr(coalesce.clone());
        assert_eq!(result, coalesce);

        // Nested arguments inside COALESCE are still desugared (e.g. COALESCE(a) -> a).
        let nested = Expression::FuncCall(
            "COALESCE".to_string(),
            vec![
                SelectExpression::Expression(
                    Box::new(Expression::FuncCall(
                        "coalesce".to_string(),
                        vec![SelectExpression::Expression(Box::new(a.clone()), None)],
                        None,
                        Position::UNKNOWN,
                    )),
                    None,
                ),
                SelectExpression::Expression(Box::new(b), None),
            ],
            None,
            Position::UNKNOWN,
        );
        match desugar_expr(nested) {
            Expression::FuncCall(name, args, None, _) => {
                assert!(name.eq_ignore_ascii_case("coalesce"));
                assert_eq!(args.len(), 2);
                assert!(matches!(&args[0], SelectExpression::Expression(e, None) if **e == a));
            }
            other => panic!("Expected FuncCall, got {:?}", other),
        }
    }

    #[test]
    fn test_desugar_coalesce_single_arg() {
        // COALESCE(a) → a
        let a = Expression::Column(PathExpr::new(vec![PathSegment::AttrName("a".to_string())]));
        let coalesce = Expression::FuncCall(
            "coalesce".to_string(),
            vec![SelectExpression::Expression(Box::new(a.clone()), None)],
            None,
            Position::UNKNOWN,
        );
        let result = desugar_expr(coalesce);
        assert_eq!(result, a);
    }

    #[test]
    fn test_desugar_coalesce_no_args() {
        // COALESCE() → NULL
        let coalesce = Expression::FuncCall("coalesce".to_string(), vec![], None, Position::UNKNOWN);
        let result = desugar_expr(coalesce);
        assert_eq!(result, Expression::Value(Value::Null));
    }

    #[test]
    fn test_desugar_nullif_stays_native() {
        // NULLIF(a, b) stays a FuncCall so the planner lowers it to native `Expression::NullIf`
        // without duplicating `a` into a CASE expression.
        let a = Expression::Column(PathExpr::new(vec![PathSegment::AttrName("a".to_string())]));
        let b = Expression::Column(PathExpr::new(vec![PathSegment::AttrName("b".to_string())]));
        for name in ["nullif", "NULLIF"] {
            let nullif = Expression::FuncCall(
                name.to_string(),
                vec![
                    SelectExpression::Expression(Box::new(a.clone()), None),
                    SelectExpression::Expression(Box::new(b.clone()), None),
                ],
                None,
                Position::UNKNOWN,
            );
            assert_eq!(desugar_expr(nullif.clone()), nullif);
        }
    }

    #[test]
    fn test_desugar_deeply_nested_coalesce_nullif_between_linear() {
        // Depth-50 nesting would produce 3^50 / 2^50 nodes under AST-duplicating desugaring.
        let mut expr = Expression::Column(PathExpr::new(vec![PathSegment::AttrName("a".to_string())]));
        for _ in 0..50 {
            expr = Expression::FuncCall(
                "coalesce".to_string(),
                vec![
                    SelectExpression::Expression(Box::new(expr), None),
                    SelectExpression::Expression(Box::new(Expression::Value(Value::Integral(1))), None),
                ],
                None,
                Position::UNKNOWN,
            );
        }
        let desugared = desugar_expr(expr.clone());
        assert_eq!(desugared, expr);

        let mut nullif_expr = Expression::Column(PathExpr::new(vec![PathSegment::AttrName("a".to_string())]));
        for _ in 0..50 {
            nullif_expr = Expression::FuncCall(
                "nullif".to_string(),
                vec![
                    SelectExpression::Expression(Box::new(nullif_expr), None),
                    SelectExpression::Expression(Box::new(Expression::Value(Value::Integral(0))), None),
                ],
                None,
                Position::UNKNOWN,
            );
        }
        assert_eq!(desugar_expr(nullif_expr.clone()), nullif_expr);

        let mut between_expr = Expression::Column(PathExpr::new(vec![PathSegment::AttrName("a".to_string())]));
        for _ in 0..50 {
            between_expr = Expression::Between(
                Box::new(between_expr),
                Box::new(Expression::Value(Value::Integral(0))),
                Box::new(Expression::Value(Value::Integral(1))),
                Position::UNKNOWN,
            );
        }
        // Only the innermost leaf `a BETWEEN 0 AND 1` expands; all 49 outer levels stay native.
        let _ = desugar_expr(between_expr);

        // Wide flat COALESCE (2000 args) stays flat with no O(N^2) blowup.
        let wide_args: Vec<SelectExpression> = (0..2000)
            .map(|i| SelectExpression::Expression(Box::new(Expression::Value(Value::Integral(i))), None))
            .collect();
        let wide = Expression::FuncCall("coalesce".to_string(), wide_args, None, Position::UNKNOWN);
        assert_eq!(desugar_expr(wide.clone()), wide);
    }

    #[test]
    fn test_desugar_nullif_wrong_arg_count() {
        // NULLIF with wrong number of args should remain as FuncCall
        let a = Expression::Column(PathExpr::new(vec![PathSegment::AttrName("a".to_string())]));
        let nullif = Expression::FuncCall(
            "nullif".to_string(),
            vec![SelectExpression::Expression(Box::new(a.clone()), None)],
            None,
            Position::UNKNOWN,
        );
        let result = desugar_expr(nullif);
        match result {
            Expression::FuncCall(name, _, _, _) => assert_eq!(name, "nullif"),
            other => panic!("Expected FuncCall, got {:?}", other),
        }
    }
}
