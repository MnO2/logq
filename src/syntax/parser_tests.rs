use super::*;
use crate::common::position::Position;

#[track_caller]
fn assert_full_parse<T: std::fmt::Debug>(result: nom::IResult<&str, T>, context: &str) -> T {
    let (remaining, value) = result.unwrap_or_else(|e| panic!("{context} should parse, got: {e:?}"));
    assert_eq!(remaining, "", "{context} left unconsumed input: {remaining:?}");
    value
}

#[test]
fn test_identifier() {
    assert_eq!(
        identifier::<nom::error::Error<&str>>("true"),
        Err(nom::Err::Failure(nom::error::Error::new(
            "",
            nom::error::ErrorKind::Alpha
        )))
    );
    assert_eq!(
        identifier::<nom::error::Error<&str>>("false"),
        Err(nom::Err::Failure(nom::error::Error::new(
            "",
            nom::error::ErrorKind::Alpha
        )))
    );
    assert_eq!(
        identifier::<nom::error::Error<&str>>("select"),
        Err(nom::Err::Failure(nom::error::Error::new(
            "",
            nom::error::ErrorKind::Alpha
        )))
    );
    assert_eq!(
        identifier::<nom::error::Error<&str>>("order"),
        Err(nom::Err::Failure(nom::error::Error::new(
            "",
            nom::error::ErrorKind::Alpha
        )))
    );
    assert_eq!(
        identifier::<nom::error::Error<&str>>("____"),
        Err(nom::Err::Failure(nom::error::Error::new(
            "",
            nom::error::ErrorKind::Alpha
        )))
    );
    assert_eq!(
        identifier::<nom::error::Error<&str>>("123abc"),
        Err(nom::Err::Failure(nom::error::Error::new(
            "",
            nom::error::ErrorKind::Alpha
        )))
    );
    assert_eq!(identifier::<nom::error::Error<&str>>("abc_fef"), Ok(("", "abc_fef")));
}

#[test]
fn test_boolean() {
    assert_eq!(boolean("true"), Ok(("", ast::Value::Boolean(true))));
    assert_eq!(boolean("false"), Ok(("", ast::Value::Boolean(false))));
}

#[test]
fn test_string_literal() {
    assert_eq!(
        double_quote_string_literal("\"abc\""),
        Ok(("", ast::Value::StringLiteral("abc".to_string())))
    );
    assert_eq!(
        double_quote_string_literal("\"def\""),
        Ok(("", ast::Value::StringLiteral("def".to_string())))
    );
    assert_eq!(
        double_quote_string_literal("\"10.0.2.143:80\""),
        Ok(("", ast::Value::StringLiteral("10.0.2.143:80".to_string())))
    );
    assert_eq!(
        double_quote_string_literal("\"10.0\n5,3|\""),
        Ok(("", ast::Value::StringLiteral("10.0\n5,3|".to_string())))
    );
}

#[test]
fn test_integral() {
    assert_eq!(integral("123"), Ok(("", ast::Value::Integral(123))));
    assert_eq!(integral("-123"), Ok(("", ast::Value::Integral(-123))));
    assert_eq!(
        integral("-9223372036854775808"),
        Ok(("", ast::Value::Integral(i64::MIN)))
    );
    assert_eq!(
        integral("9223372036854775807"),
        Ok(("", ast::Value::Integral(i64::MAX)))
    );
    assert!(integral("9223372036854775808").is_err());
    assert!(integral("-9223372036854775809").is_err());
    assert!(value("9223372036854775808").is_err());
    assert!(value("-9223372036854775809").is_err());
}

#[test]
fn test_float() {
    assert_eq!(float("123.0"), Ok(("", ast::Value::Float(OrderedFloat::from(123.0)))));
    assert_eq!(
        float("-123.123"),
        Ok(("", ast::Value::Float(OrderedFloat::from(-123.123))))
    );
    assert_eq!(float("0.9"), Ok(("", ast::Value::Float(OrderedFloat::from(0.9)))));
    assert_eq!(float("1e308"), Ok(("", ast::Value::Float(OrderedFloat::from(1e308)))));
    assert!(float("1e309").is_err());
    assert!(float("-1e309").is_err());
    assert!(float("inf").is_err());
    assert!(float("nan").is_err());
    assert!(float("42").is_err());
}

#[test]
fn test_case_when_expression() {
    let ans = ast::CaseWhenExpression {
        operand: None,
        branches: vec![(
            ast::Expression::Value(ast::Value::Boolean(true)),
            ast::Expression::Value(ast::Value::Integral(1)),
        )],
        else_expr: Some(Box::new(ast::Expression::Value(ast::Value::Integral(2)))),
    };

    assert_eq!(case_when_expression("case when true then 1 else 2 end"), Ok(("", ans)));
}

#[test]
fn test_multi_branch_case_when() {
    let cwe = assert_full_parse(
        case_when_expression("case when true then 1 when false then 2 else 3 end"),
        "case_when_expression('case when true then 1 when false then 2 else 3 end')",
    );
    assert_eq!(cwe.branches.len(), 2);
}

#[test]
fn test_case_when_no_else() {
    let cwe = assert_full_parse(
        case_when_expression("case when true then 1 when false then 2 end"),
        "case_when_expression('case when true then 1 when false then 2 end')",
    );
    assert_eq!(cwe.branches.len(), 2);
    assert!(cwe.else_expr.is_none());
}

#[test]
fn test_condition_expression() {
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let path_expr_b = PathExpr::new(vec![PathSegment::AttrName("b".to_string())]);

    let ans = ast::Expression::BinaryOperator(
        ast::BinaryOperator::Equal,
        Box::new(ast::Expression::BinaryOperator(
            ast::BinaryOperator::Plus,
            Box::new(ast::Expression::Column(path_expr_a.clone())),
            Box::new(ast::Expression::Column(path_expr_b.clone())),
            Position::UNKNOWN,
        )),
        Box::new(ast::Expression::Value(ast::Value::Integral(3))),
        Position::UNKNOWN,
    );

    assert_eq!(expression("a+b = 3"), Ok(("", ans)));

    let ans = ast::Expression::BinaryOperator(
        ast::BinaryOperator::MoreThan,
        Box::new(ast::Expression::BinaryOperator(
            ast::BinaryOperator::Plus,
            Box::new(ast::Expression::Value(ast::Value::Integral(1))),
            Box::new(ast::Expression::Value(ast::Value::Integral(3))),
            Position::UNKNOWN,
        )),
        Box::new(ast::Expression::Value(ast::Value::Integral(3))),
        Position::UNKNOWN,
    );

    assert_eq!(expression("1 + 3 > 3"), Ok(("", ans)));

    let ans = ast::Expression::BinaryOperator(
        ast::BinaryOperator::NotEqual,
        Box::new(ast::Expression::BinaryOperator(
            ast::BinaryOperator::Minus,
            Box::new(ast::Expression::Value(ast::Value::Integral(1))),
            Box::new(ast::Expression::Value(ast::Value::Integral(4))),
            Position::UNKNOWN,
        )),
        Box::new(ast::Expression::Value(ast::Value::Integral(3))),
        Position::UNKNOWN,
    );

    assert_eq!(expression("1-4 !=3"), Ok(("", ans)));
}

#[test]
fn test_value_expression() {
    let ans = ast::Expression::BinaryOperator(
        ast::BinaryOperator::Plus,
        Box::new(ast::Expression::BinaryOperator(
            ast::BinaryOperator::Plus,
            Box::new(ast::Expression::Value(ast::Value::Integral(1))),
            Box::new(ast::Expression::Value(ast::Value::Integral(2))),
            Position::UNKNOWN,
        )),
        Box::new(ast::Expression::Value(ast::Value::Integral(3))),
        Position::UNKNOWN,
    );
    assert_eq!(expression("1 + 2 + 3"), Ok(("", ans)));

    let ans = ast::Expression::BinaryOperator(
        ast::BinaryOperator::Minus,
        Box::new(ast::Expression::BinaryOperator(
            ast::BinaryOperator::Plus,
            Box::new(ast::Expression::BinaryOperator(
                ast::BinaryOperator::Times,
                Box::new(ast::Expression::Value(ast::Value::Integral(3))),
                Box::new(ast::Expression::Value(ast::Value::Integral(1))),
                Position::UNKNOWN,
            )),
            Box::new(ast::Expression::BinaryOperator(
                ast::BinaryOperator::Divide,
                Box::new(ast::Expression::Value(ast::Value::Integral(3))),
                Box::new(ast::Expression::Value(ast::Value::Integral(1))),
                Position::UNKNOWN,
            )),
            Position::UNKNOWN,
        )),
        Box::new(ast::Expression::Value(ast::Value::Integral(5))),
        Position::UNKNOWN,
    );

    assert_eq!(expression("3*1 + 3/1 - (5)"), Ok(("", ans)));
}

#[test]
fn test_expression_term() {
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let path_expr_b = PathExpr::new(vec![PathSegment::AttrName("b".to_string())]);

    let ans = ast::Expression::BinaryOperator(
        ast::BinaryOperator::And,
        Box::new(ast::Expression::Value(ast::Value::Boolean(true))),
        Box::new(ast::Expression::UnaryOperator(
            ast::UnaryOperator::Not,
            Box::new(ast::Expression::Value(ast::Value::Boolean(true))),
            Position::UNKNOWN,
        )),
        Position::UNKNOWN,
    );
    assert_eq!(expression("true and not true"), Ok(("", ans)));

    let ans = ast::Expression::BinaryOperator(
        ast::BinaryOperator::And,
        Box::new(ast::Expression::BinaryOperator(
            ast::BinaryOperator::Equal,
            Box::new(ast::Expression::Column(path_expr_a.clone())),
            Box::new(ast::Expression::Value(ast::Value::Integral(1))),
            Position::UNKNOWN,
        )),
        Box::new(ast::Expression::BinaryOperator(
            ast::BinaryOperator::Equal,
            Box::new(ast::Expression::Column(path_expr_b.clone())),
            Box::new(ast::Expression::Value(ast::Value::Integral(2))),
            Position::UNKNOWN,
        )),
        Position::UNKNOWN,
    );
    assert_eq!(expression("a = 1 and b = 2"), Ok(("", ans)));
}

#[test]
fn test_select_expression_list() {
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let path_expr_b = PathExpr::new(vec![PathSegment::AttrName("b".to_string())]);
    let path_expr_c = PathExpr::new(vec![PathSegment::AttrName("c".to_string())]);

    let ans = vec![
        ast::SelectExpression::Star,
        ast::SelectExpression::Star,
        ast::SelectExpression::Star,
    ];
    assert_eq!(select_expression_list("*, *, *"), Ok(("", ans)));

    let ans = vec![
        ast::SelectExpression::Expression(Box::new(ast::Expression::Value(ast::Value::Integral(1))), None),
        ast::SelectExpression::Expression(Box::new(ast::Expression::Value(ast::Value::Integral(2))), None),
        ast::SelectExpression::Expression(Box::new(ast::Expression::Value(ast::Value::Integral(3))), None),
    ];
    assert_eq!(select_expression_list("1, 2, 3"), Ok(("", ans)));

    let ans = vec![
        ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_a.clone())), None),
        ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_b.clone())), None),
        ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_c.clone())), None),
    ];
    assert_eq!(select_expression_list("a, b, c"), Ok(("", ans)));
}

#[test]
fn test_select_value_statement() {
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);

    let select_expr = ast::Expression::Column(path_expr_a.clone());
    let where_expr = ast::WhereExpression::new(ast::Expression::BinaryOperator(
        ast::BinaryOperator::Equal,
        Box::new(ast::Expression::Column(path_expr_a.clone())),
        Box::new(ast::Expression::Value(ast::Value::Integral(1))),
        Position::UNKNOWN,
    ));
    let path_expr = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
    let table_reference = ast::TableReference::new(path_expr, None, None);
    let ans = ast::SelectStatement::new(
        false,
        SelectClause::ValueConstructor(ast::ValueConstructor::Expression(select_expr)),
        FromClause::Tables(vec![table_reference]),
        Some(where_expr),
        None,
        None,
        None,
        None,
    );

    assert_eq!(select_query("select value a from it where a = 1"), Ok(("", ans)));
}

#[test]
fn test_select_statement() {
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let path_expr_b = PathExpr::new(vec![PathSegment::AttrName("b".to_string())]);
    let path_expr_c = PathExpr::new(vec![PathSegment::AttrName("c".to_string())]);

    let select_exprs = vec![
        ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_a.clone())), None),
        ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_b.clone())), None),
        ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_c.clone())), None),
    ];

    let where_expr = ast::WhereExpression::new(ast::Expression::BinaryOperator(
        ast::BinaryOperator::Equal,
        Box::new(ast::Expression::Column(path_expr_a.clone())),
        Box::new(ast::Expression::Value(ast::Value::Integral(1))),
        Position::UNKNOWN,
    ));
    let path_expr = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
    let table_reference = ast::TableReference::new(path_expr, None, None);
    let ans = ast::SelectStatement::new(
        false,
        SelectClause::SelectExpressions(select_exprs),
        FromClause::Tables(vec![table_reference]),
        Some(where_expr),
        None,
        None,
        None,
        None,
    );

    assert_eq!(select_query("select a, b, c from it where a = 1"), Ok(("", ans)));
    let select_exprs = vec![
        ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_a.clone())), None),
        ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_b.clone())), None),
        ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_c.clone())), None),
    ];

    let where_expr = ast::WhereExpression::new(ast::Expression::BinaryOperator(
        ast::BinaryOperator::Equal,
        Box::new(ast::Expression::Column(path_expr_a.clone())),
        Box::new(ast::Expression::Value(ast::Value::Integral(1))),
        Position::UNKNOWN,
    ));

    let group_by_ref_a = ast::GroupByReference::new(ast::Expression::Column(path_expr_a.clone()), None);
    let group_by_ref_b = ast::GroupByReference::new(ast::Expression::Column(path_expr_b.clone()), None);
    let group_by_expr = ast::GroupByExpression::new(vec![group_by_ref_a, group_by_ref_b], None);
    let having_expr = ast::WhereExpression::new(ast::Expression::BinaryOperator(
        ast::BinaryOperator::MoreThan,
        Box::new(ast::Expression::Column(path_expr_c.clone())),
        Box::new(ast::Expression::Value(ast::Value::Integral(1))),
        Position::UNKNOWN,
    ));

    let path_expr = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
    let table_reference = ast::TableReference::new(path_expr, None, None);
    let ans = ast::SelectStatement::new(
        false,
        SelectClause::SelectExpressions(select_exprs),
        FromClause::Tables(vec![table_reference]),
        Some(where_expr),
        Some(group_by_expr),
        Some(having_expr),
        None,
        None,
    );

    assert_eq!(
        select_query("select a, b, c from it where a = 1 group by a, b having c > 1"),
        Ok(("", ans))
    );
}

#[test]
fn test_func_call() {
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let path_expr_c = PathExpr::new(vec![PathSegment::AttrName("c".to_string())]);

    let ans = ast::Expression::FuncCall(
        "foo".to_string(),
        vec![
            ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_a.clone())), None),
            ast::SelectExpression::Expression(Box::new(ast::Expression::Value(ast::Value::Integral(1))), None),
            ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_c.clone())), None),
        ],
        None,
        Position::UNKNOWN,
    );

    assert_eq!(func_call("foo(a, 1, c)"), Ok(("", ans)));

    let ans = ast::Expression::FuncCall(
        "foo".to_string(),
        vec![
            ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_a.clone())), None),
            ast::SelectExpression::Expression(
                Box::new(ast::Expression::FuncCall(
                    "bar".to_string(),
                    vec![ast::SelectExpression::Expression(
                        Box::new(ast::Expression::Value(ast::Value::Integral(1))),
                        None,
                    )],
                    None,
                    Position::UNKNOWN,
                )),
                None,
            ),
            ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_c.clone())), None),
        ],
        None,
        Position::UNKNOWN,
    );

    assert_eq!(func_call("foo(a, bar(1), c)"), Ok(("", ans)));

    let ans = ast::Expression::FuncCall(
        "percentile_disc".to_string(),
        vec![ast::SelectExpression::Expression(
            Box::new(ast::Expression::Value(ast::Value::Float(OrderedFloat::from(1.0)))),
            None,
        )],
        None,
        Position::UNKNOWN,
    );

    assert_eq!(func_call("percentile_disc(1.0)"), Ok(("", ans)));
}

#[test]
fn test_select_statement_with_func_call() {
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let path_expr_b = PathExpr::new(vec![PathSegment::AttrName("b".to_string())]);
    let path_expr_c = PathExpr::new(vec![PathSegment::AttrName("c".to_string())]);

    let select_exprs = vec![
        ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_a.clone())), None),
        ast::SelectExpression::Expression(
            Box::new(ast::Expression::FuncCall(
                "avg".to_string(),
                vec![ast::SelectExpression::Expression(
                    Box::new(ast::Expression::Column(path_expr_b.clone())),
                    None,
                )],
                None,
                Position::UNKNOWN,
            )),
            None,
        ),
        ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_c.clone())), None),
    ];

    let where_expr = ast::WhereExpression::new(ast::Expression::BinaryOperator(
        ast::BinaryOperator::Equal,
        Box::new(ast::Expression::Column(path_expr_a.clone())),
        Box::new(ast::Expression::Value(ast::Value::Integral(1))),
        Position::UNKNOWN,
    ));
    let path_expr = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
    let table_reference = ast::TableReference::new(path_expr, None, None);
    let ans = ast::SelectStatement::new(
        false,
        SelectClause::SelectExpressions(select_exprs),
        FromClause::Tables(vec![table_reference]),
        Some(where_expr),
        None,
        None,
        None,
        None,
    );

    assert_eq!(
        select_query("select a, avg(b)   , c from it where a = 1"),
        Ok(("", ans))
    );
}

#[test]
fn test_select_statement_with_limit() {
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let path_expr_b = PathExpr::new(vec![PathSegment::AttrName("b".to_string())]);
    let path_expr_c = PathExpr::new(vec![PathSegment::AttrName("c".to_string())]);

    let select_exprs = vec![
        ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_a.clone())), None),
        ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_b.clone())), None),
        ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_c.clone())), None),
    ];

    let limit_expr = ast::LimitExpression::new(1);
    let path_expr = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
    let table_reference = ast::TableReference::new(path_expr, None, None);
    let ans = ast::SelectStatement::new(
        false,
        SelectClause::SelectExpressions(select_exprs),
        FromClause::Tables(vec![table_reference]),
        None,
        None,
        None,
        None,
        Some(limit_expr),
    );

    assert_eq!(select_query("select a, b, c from it limit 1"), Ok(("", ans)));
}

#[test]
fn test_limit_overflow_is_a_parse_error() {
    assert_full_parse(limit_expression("limit 4294967296"), "limit u32::MAX + 1");
    assert_full_parse(limit_expression("limit 18446744073709551615"), "limit u64::MAX");
    assert_full_parse(offset_expression("offset 18446744073709551615"), "offset u64::MAX");
    assert!(limit_expression("limit 18446744073709551616").is_err());
    assert!(offset_expression("offset 18446744073709551616").is_err());
    assert!(limit_expression("limit 166666666666666666666666666666666666666").is_err());
}

#[test]
fn test_ordering_term() {
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let expected = ast::OrderingTerm::new(path_expr_a.clone(), "asc");

    assert_eq!(ordering_term("a asc"), Ok(("", expected)));
}

#[test]
fn test_order_by_clause() {
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let expected = ast::OrderByExpression::new(vec![ast::OrderingTerm::new(path_expr_a.clone(), "asc")]);

    assert_eq!(order_by_clause("order by a asc"), Ok(("", expected)));
}

#[test]
fn test_group_by_expression() {
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);

    let func_call_expr = ast::Expression::FuncCall(
        "time_bucket".to_string(),
        vec![
            ast::SelectExpression::Expression(
                Box::new(ast::Expression::Value(ast::Value::StringLiteral(
                    "5 seconds".to_string(),
                ))),
                None,
            ),
            ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_a.clone())), None),
        ],
        None,
        Position::UNKNOWN,
    );

    let group_by_ref_a = ast::GroupByReference::new(func_call_expr, Some("t".to_string()));
    let expected = ast::GroupByExpression::new(vec![group_by_ref_a], None);

    assert_eq!(
        group_by_expression("group by time_bucket(\"5 seconds\", a) as t "),
        Ok(("", expected))
    );
}

#[test]
fn test_select_statement_with_order() {
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let path_expr_b = PathExpr::new(vec![PathSegment::AttrName("b".to_string())]);
    let path_expr_c = PathExpr::new(vec![PathSegment::AttrName("c".to_string())]);

    let select_exprs = vec![
        ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_a.clone())), None),
        ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_b.clone())), None),
        ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_c.clone())), None),
    ];

    let order_by_clause = ast::OrderByExpression::new(vec![ast::OrderingTerm::new(path_expr_a.clone(), "asc")]);
    let path_expr = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
    let table_reference = ast::TableReference::new(path_expr, None, None);
    let ans = ast::SelectStatement::new(
        false,
        SelectClause::SelectExpressions(select_exprs),
        FromClause::Tables(vec![table_reference]),
        None,
        None,
        None,
        Some(order_by_clause),
        None,
    );

    assert_eq!(select_query("select a, b, c from it order by a asc"), Ok(("", ans)));
}

#[test]
fn test_select_statement_with_within_group() {
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let path_expr_b = PathExpr::new(vec![PathSegment::AttrName("b".to_string())]);
    let path_expr_c = PathExpr::new(vec![PathSegment::AttrName("c".to_string())]);

    let select_exprs = vec![
        ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_a.clone())), None),
        ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_c.clone())), None),
        ast::SelectExpression::Expression(
            Box::new(ast::Expression::FuncCall(
                "percentile_disc".to_string(),
                vec![ast::SelectExpression::Expression(
                    Box::new(ast::Expression::Value(ast::Value::Float(OrderedFloat::from(0.9)))),
                    None,
                )],
                Some(ast::WithinGroupClause::new(ast::OrderByExpression::new(vec![
                    ast::OrderingTerm::new(path_expr_b.clone(), "asc"),
                ]))),
                Position::UNKNOWN,
            )),
            None,
        ),
    ];

    let group_by_ref_a = ast::GroupByReference::new(ast::Expression::Column(path_expr_a.clone()), None);
    let group_by_ref_c = ast::GroupByReference::new(ast::Expression::Column(path_expr_c.clone()), None);
    let group_by_expr = ast::GroupByExpression::new(vec![group_by_ref_a, group_by_ref_c], None);

    let path_expr = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
    let table_reference = ast::TableReference::new(path_expr, None, None);
    let ans = ast::SelectStatement::new(
        false,
        SelectClause::SelectExpressions(select_exprs),
        FromClause::Tables(vec![table_reference]),
        None,
        Some(group_by_expr),
        None,
        None,
        None,
    );

    assert_eq!(
        select_query("select a, c, percentile_disc(0.9) within group (order by b asc) from it group by a, c "),
        Ok(("", ans))
    );
}

#[test]
fn test_select_statement_with_as() {
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let path_expr_b = PathExpr::new(vec![PathSegment::AttrName("b".to_string())]);

    let select_exprs = vec![
        ast::SelectExpression::Expression(
            Box::new(ast::Expression::Column(path_expr_a.clone())),
            Some("aa".to_string()),
        ),
        ast::SelectExpression::Expression(
            Box::new(ast::Expression::FuncCall(
                "foo".to_string(),
                vec![ast::SelectExpression::Expression(
                    Box::new(ast::Expression::Column(path_expr_b.clone())),
                    None,
                )],
                None,
                Position::UNKNOWN,
            )),
            Some("bb".to_string()),
        ),
        ast::SelectExpression::Expression(
            Box::new(ast::Expression::BinaryOperator(
                ast::BinaryOperator::Plus,
                Box::new(ast::Expression::Value(ast::Value::Integral(1))),
                Box::new(ast::Expression::Value(ast::Value::Integral(1))),
                Position::UNKNOWN,
            )),
            Some("cc".to_string()),
        ),
    ];

    let path_expr = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
    let table_reference = ast::TableReference::new(path_expr, None, None);
    let ans = ast::SelectStatement::new(
        false,
        SelectClause::SelectExpressions(select_exprs),
        FromClause::Tables(vec![table_reference]),
        None,
        None,
        None,
        None,
        None,
    );
    assert_eq!(
        select_query("select a as aa, foo( b ) as bb, 1+1 as cc from it"),
        Ok(("", ans))
    );
}

#[test]
fn test_select_stmt_error() {
    assert_eq!(
        select_query("select select from it"),
        Err(nom::Err::Failure(nom::error::Error::new(
            " from it",
            nom::error::ErrorKind::Alpha
        )))
    );

    assert_eq!(
        select_query("select * from it where limit 1"),
        Err(nom::Err::Failure(nom::error::Error::new(
            " 1",
            nom::error::ErrorKind::Alpha
        )))
    );
}

#[test]
fn test_select_distinct_parsing() {
    let stmt = assert_full_parse(
        select_query("select distinct a from it"),
        "select_query('select distinct a from it')",
    );
    assert!(stmt.distinct);
}

#[test]
fn test_select_without_distinct() {
    let stmt = assert_full_parse(select_query("select a from it"), "select_query('select a from it')");
    assert!(!stmt.distinct);
}

#[test]
fn test_parse_expression_atom() {
    let (_, ans) = parse_expression_atom("1").unwrap();
    let expected = ast::Expression::Value(ast::Value::Integral(1));

    assert_eq!(expected, ans);
}

#[test]
fn test_parse_expression_op() {
    let (_, ans) = parse_expression_op("+").unwrap();
    let expected = "+";
    assert_eq!(expected, ans);

    let (_, ans) = parse_expression_op("*").unwrap();
    let expected = "*";
    assert_eq!(expected, ans);
}

#[test]
fn test_parse_expression_at_precedence() {
    let (_, ans) = parse_expression_at_precedence(" 1 +1*2- 3", 1, &PRECEDENCE_TABLE).unwrap();
    let expected = ast::Expression::BinaryOperator(
        ast::BinaryOperator::Minus,
        Box::new(ast::Expression::BinaryOperator(
            ast::BinaryOperator::Plus,
            Box::new(ast::Expression::Value(ast::Value::Integral(1))),
            Box::new(ast::Expression::BinaryOperator(
                ast::BinaryOperator::Times,
                Box::new(ast::Expression::Value(ast::Value::Integral(1))),
                Box::new(ast::Expression::Value(ast::Value::Integral(2))),
                Position::UNKNOWN,
            )),
            Position::UNKNOWN,
        )),
        Box::new(ast::Expression::Value(ast::Value::Integral(3))),
        Position::UNKNOWN,
    );

    assert_eq!(expected, ans);
}

/// Arithmetic binds tighter than IS, LIKE, IN and BETWEEN, which bind tighter than `<`,
/// `<=`, `>`, `>=`, which bind tighter than `=` and `!=`; every level is left-associative.
/// A prefix NOT takes a whole comparison and binds tighter than AND.
#[test]
fn operator_precedence_levels() {
    use ast::BinaryOperator as Op;
    use ast::Expression as E;
    let col = |name: &str| E::Column(PathExpr::new(vec![PathSegment::AttrName(name.to_string())]));
    let int = |i: i64| E::Value(ast::Value::Integral(i));
    let string = |s: &str| E::Value(ast::Value::StringLiteral(s.to_string()));
    let bin = |op: Op, l: E, r: E| E::BinaryOperator(op, Box::new(l), Box::new(r), Position::UNKNOWN);
    let negate = |e: E| E::UnaryOperator(ast::UnaryOperator::Not, Box::new(e), Position::UNKNOWN);
    let parse = |text: &str| {
        let (rest, e) = expression(text).unwrap();
        assert_eq!(rest, "", "`{text}`: unconsumed input");
        e
    };

    // Arithmetic binds tighter than the predicates.
    assert_eq!(
        parse("a + b is null"),
        E::IsNull(Box::new(bin(Op::Plus, col("a"), col("b"))))
    );
    assert_eq!(
        parse("a * 2 not in (4, 5)"),
        E::NotIn(Box::new(bin(Op::Times, col("a"), int(2))), vec![int(4), int(5)])
    );
    assert_eq!(
        parse("s || 'z' like 'x%'"),
        E::Like(
            Box::new(bin(Op::Concat, col("s"), string("z"))),
            Box::new(string("x%")),
            Position::UNKNOWN
        )
    );
    // The pattern and the bounds are arithmetic expressions; the AND of BETWEEN is not the
    // connective.
    assert_eq!(
        parse("s not like 'x' || '%'"),
        E::NotLike(
            Box::new(col("s")),
            Box::new(bin(Op::Concat, string("x"), string("%"))),
            Position::UNKNOWN
        )
    );
    assert_eq!(
        parse("a between b - 1 and b + 1 and c"),
        bin(
            Op::And,
            E::Between(
                Box::new(col("a")),
                Box::new(bin(Op::Minus, col("b"), int(1))),
                Box::new(bin(Op::Plus, col("b"), int(1))),
                Position::UNKNOWN
            ),
            col("c")
        )
    );
    // `=` and `!=` bind looser than `<`, `<=`, `>`, `>=`.
    assert_eq!(
        parse("a = b < c"),
        bin(Op::Equal, col("a"), bin(Op::LessThan, col("b"), col("c")))
    );
    assert_eq!(
        parse("a < b = c"),
        bin(Op::Equal, bin(Op::LessThan, col("a"), col("b")), col("c"))
    );
    assert_eq!(
        parse("a >= b != c <= d"),
        bin(
            Op::NotEqual,
            bin(Op::GreaterEqual, col("a"), col("b")),
            bin(Op::LessEqual, col("c"), col("d"))
        )
    );
    assert_eq!(
        parse("a < b < c"),
        bin(Op::LessThan, bin(Op::LessThan, col("a"), col("b")), col("c"))
    );
    // The predicates bind tighter than every comparison.
    assert_eq!(
        parse("flag = x in (1, 2)"),
        bin(Op::Equal, col("flag"), E::In(Box::new(col("x")), vec![int(1), int(2)]))
    );
    assert_eq!(
        parse("a = b is not null"),
        bin(Op::Equal, col("a"), E::IsNotNull(Box::new(col("b"))))
    );
    assert_eq!(
        parse("a < b like c"),
        bin(
            Op::LessThan,
            col("a"),
            E::Like(Box::new(col("b")), Box::new(col("c")), Position::UNKNOWN)
        )
    );
    assert_eq!(
        parse("a like b = c"),
        bin(
            Op::Equal,
            E::Like(Box::new(col("a")), Box::new(col("b")), Position::UNKNOWN),
            col("c")
        )
    );
    assert_eq!(
        parse("a is null is missing"),
        E::IsMissing(Box::new(E::IsNull(Box::new(col("a")))))
    );
    // A prefix NOT takes a whole predicate and binds tighter than AND.
    assert_eq!(
        parse("not a + 1 between 2 and 3"),
        negate(E::Between(
            Box::new(bin(Op::Plus, col("a"), int(1))),
            Box::new(int(2)),
            Box::new(int(3)),
            Position::UNKNOWN
        ))
    );
    assert_eq!(
        parse("not a < b = c and d"),
        bin(
            Op::And,
            negate(bin(Op::Equal, bin(Op::LessThan, col("a"), col("b")), col("c"))),
            col("d")
        )
    );
}

#[test]
fn test_path_expr() {
    let (_, ans) = path_expr("a.b.c[0].d").unwrap();
    let path_segments = vec![
        ast::PathSegment::AttrName("a".to_string()),
        ast::PathSegment::AttrName("b".to_string()),
        ast::PathSegment::ArrayIndex("c".to_string(), 0),
        ast::PathSegment::AttrName("d".to_string()),
    ];
    let expected = ast::PathExpr::new(path_segments);
    assert_eq!(expected, ans);
}

#[test]
fn test_wildcard_array_path() {
    let pe = assert_full_parse(path_expr("a[*]"), "path_expr('a[*]')");
    assert_eq!(pe.path_segments.len(), 2);
    assert_eq!(pe.path_segments[0], ast::PathSegment::AttrName("a".to_string()));
    assert_eq!(pe.path_segments[1], ast::PathSegment::Wildcard);
}

#[test]
fn test_wildcard_attr_path() {
    let pe = assert_full_parse(path_expr("a.*"), "path_expr('a.*')");
    assert_eq!(pe.path_segments.len(), 2);
    assert_eq!(pe.path_segments[0], ast::PathSegment::AttrName("a".to_string()));
    assert_eq!(pe.path_segments[1], ast::PathSegment::WildcardAttr);
}

#[test]
fn test_wildcard_array_path_nested() {
    let pe = assert_full_parse(path_expr("a.b[*].c"), "path_expr('a.b[*].c')");
    assert_eq!(pe.path_segments.len(), 4);
    assert_eq!(pe.path_segments[0], ast::PathSegment::AttrName("a".to_string()));
    assert_eq!(pe.path_segments[1], ast::PathSegment::AttrName("b".to_string()));
    assert_eq!(pe.path_segments[2], ast::PathSegment::Wildcard);
    assert_eq!(pe.path_segments[3], ast::PathSegment::AttrName("c".to_string()));
}

#[test]
fn test_wildcard_attr_path_nested() {
    let pe = assert_full_parse(path_expr("a.b.*"), "path_expr('a.b.*')");
    assert_eq!(pe.path_segments.len(), 3);
    assert_eq!(pe.path_segments[0], ast::PathSegment::AttrName("a".to_string()));
    assert_eq!(pe.path_segments[1], ast::PathSegment::AttrName("b".to_string()));
    assert_eq!(pe.path_segments[2], ast::PathSegment::WildcardAttr);
}

#[test]
fn test_single_quote_literal_string() {
    let (_, ans) = single_quote_string_literal("'a'").unwrap();
    let expected = "a".to_string();
    assert_eq!(expected, ans);
}

/// SQL string literals: the quote character is written twice inside a literal, and a
/// backslash is an ordinary character.
#[test]
fn doubled_quotes_in_string_literals() {
    let single = single_quote_string_literal;
    assert_eq!(single("'it''s' rest"), Ok((" rest", "it's".to_string())));
    assert_eq!(single("''''"), Ok(("", "'".to_string())));
    assert_eq!(single("'' and x"), Ok((" and x", String::new())));
    assert_eq!(single("'a\\d+'"), Ok(("", "a\\d+".to_string())));
    assert_eq!(single("'say \"hi\"'"), Ok(("", "say \"hi\"".to_string())));
    assert!(single("'it''s").is_err(), "unterminated");

    let double = double_quote_string_literal;
    let string = |s: &str| ast::Value::StringLiteral(s.to_string());
    assert_eq!(double("\"say \"\"hi\"\"\""), Ok(("", string("say \"hi\""))));
    assert_eq!(double("\"\"\"\""), Ok(("", string("\""))));
    assert_eq!(double("\"\""), Ok(("", string(""))));
    assert_eq!(double("\"it's\""), Ok(("", string("it's"))));
    // A backslash does not escape the quote after it.
    assert_eq!(double("\"a\\\"b\""), Ok(("b\"", string("a\\"))));
}

#[test]
fn test_tuple_constructor() {
    let (_, ans) = tuple_constructor("{'a':a, 'b':b}").unwrap();
    let key_values = vec![
        (
            "a".to_string(),
            ast::Expression::Column(ast::PathExpr::new(vec![ast::PathSegment::AttrName("a".to_string())])),
        ),
        (
            "b".to_string(),
            ast::Expression::Column(ast::PathExpr::new(vec![ast::PathSegment::AttrName("b".to_string())])),
        ),
    ];

    let expected = ast::TupleConstructor { key_values };
    assert_eq!(expected, ans);
}

#[test]
fn test_array_constructor() {
    let (_, ans) = array_constructor("[a, b]").unwrap();
    let values = vec![
        ast::Expression::Column(ast::PathExpr::new(vec![ast::PathSegment::AttrName("a".to_string())])),
        ast::Expression::Column(ast::PathExpr::new(vec![ast::PathSegment::AttrName("b".to_string())])),
    ];

    let expected = ast::ArrayConstructor { values };
    assert_eq!(expected, ans);
}

#[test]
fn test_value_constructor() {
    let (_, ans) = value_constructor(" value [a, b]").unwrap();
    let values = vec![
        ast::Expression::Column(ast::PathExpr::new(vec![ast::PathSegment::AttrName("a".to_string())])),
        ast::Expression::Column(ast::PathExpr::new(vec![ast::PathSegment::AttrName("b".to_string())])),
    ];

    let expected =
        ast::SelectClause::ValueConstructor(ast::ValueConstructor::ArrayConstructor(ast::ArrayConstructor {
            values,
        }));
    assert_eq!(expected, ans);

    let (_, ans) = value_constructor(" value a").unwrap();
    let expr = ast::Expression::Column(ast::PathExpr::new(vec![ast::PathSegment::AttrName("a".to_string())]));
    let expected = ast::SelectClause::ValueConstructor(ast::ValueConstructor::Expression(expr));
    assert_eq!(expected, ans);
}

#[test]
fn test_mixed_case_query() {
    assert_full_parse(
        select_query("SELECT a FROM it WHERE a = 1"),
        "select_query('SELECT a FROM it WHERE a = 1')",
    );
}

#[test]
fn test_string_literal_case_preserved() {
    let result = select_query("select a from it where a = \"Alice\"");
    match result {
        Ok((_, stmt)) => {
            if let Some(where_expr) = stmt.where_expr_opt {
                match where_expr.expr {
                    ast::Expression::BinaryOperator(_, _, right, _) => match *right {
                        ast::Expression::Value(ast::Value::StringLiteral(s)) => {
                            assert_eq!(s, "Alice");
                        }
                        _ => panic!("Expected string literal"),
                    },
                    _ => panic!("Expected binary operator"),
                }
            }
        }
        Err(e) => panic!("Parse failed: {:?}", e),
    }
}

#[test]
fn test_keyword_as_identifier_rejected_case_insensitive() {
    assert!(identifier::<nom::error::Error<&str>>("SELECT").is_err());
    assert!(identifier::<nom::error::Error<&str>>("From").is_err());
    assert!(identifier::<nom::error::Error<&str>>("WHERE").is_err());
    assert!(identifier::<nom::error::Error<&str>>("having").is_err());
}

#[test]
fn test_uppercase_logical_operators() {
    assert_full_parse(select_query("SELECT a FROM it WHERE a = 1 AND b = 2"), "Uppercase AND");
    assert_full_parse(select_query("SELECT a FROM it WHERE a = 1 OR b = 2"), "Uppercase OR");
}

#[test]
fn test_null_literal() {
    let expr = assert_full_parse(expression("null"), "null literal");
    assert_eq!(expr, ast::Expression::Value(ast::Value::Null));
}

#[test]
fn test_null_literal_uppercase() {
    let expr = assert_full_parse(expression("NULL"), "NULL literal");
    assert_eq!(expr, ast::Expression::Value(ast::Value::Null));
}

#[test]
fn test_missing_literal() {
    let expr = assert_full_parse(expression("missing"), "missing literal");
    assert_eq!(expr, ast::Expression::Value(ast::Value::Missing));
}

#[test]
fn test_is_null_parsing() {
    assert_full_parse(select_query("select a from it where a is null"), "IS NULL");

    assert_full_parse(select_query("select a from it where a IS NULL"), "IS NULL uppercase");
}

#[test]
fn postfix_and_cast_expressions_leave_following_clauses_parseable() {
    for sql in [
        "select x from it where x in (1,2) order by x asc",
        "select x from it where x not in (1,2) limit 1",
        "select x from it where x is not null order by x desc limit 2",
        "select x from it where cast(x as boolean) order by x asc",
        "select count(*) as n from it where x in (1,2) group by x having n > 0 order by x asc",
        "select x from it where x in (1,2)\norder by x asc",
    ] {
        let (remaining, _) = query(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
        assert!(remaining.trim().is_empty(), "{sql}: unconsumed {remaining:?}");
    }
}

#[test]
fn test_is_not_null_parsing() {
    assert_full_parse(select_query("select a from it where a is not null"), "IS NOT NULL");
}

#[test]
fn test_is_missing_parsing() {
    assert_full_parse(select_query("select a from it where a is missing"), "IS MISSING");
}

#[test]
fn test_is_not_missing_parsing() {
    assert_full_parse(
        select_query("select a from it where a is not missing"),
        "IS NOT MISSING",
    );
}

#[test]
fn test_is_null_expression_structure() {
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let expected = ast::Expression::IsNull(Box::new(ast::Expression::Column(path_expr_a)));
    let expr = assert_full_parse(expression("a is null"), "a is null");
    assert_eq!(expr, expected);
}

#[test]
fn test_is_not_null_expression_structure() {
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let expected = ast::Expression::IsNotNull(Box::new(ast::Expression::Column(path_expr_a)));
    let expr = assert_full_parse(expression("a is not null"), "a is not null");
    assert_eq!(expr, expected);
}

#[test]
fn test_is_missing_expression_structure() {
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let expected = ast::Expression::IsMissing(Box::new(ast::Expression::Column(path_expr_a)));
    let expr = assert_full_parse(expression("a is missing"), "a is missing");
    assert_eq!(expr, expected);
}

#[test]
fn test_is_not_missing_expression_structure() {
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let expected = ast::Expression::IsNotMissing(Box::new(ast::Expression::Column(path_expr_a)));
    let expr = assert_full_parse(expression("a is not missing"), "a is not missing");
    assert_eq!(expr, expected);
}

#[test]
fn test_string_concat_parsing() {
    let expr = assert_full_parse(expression("a || b"), "||");
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let path_expr_b = PathExpr::new(vec![PathSegment::AttrName("b".to_string())]);
    let expected = ast::Expression::BinaryOperator(
        ast::BinaryOperator::Concat,
        Box::new(ast::Expression::Column(path_expr_a)),
        Box::new(ast::Expression::Column(path_expr_b)),
        Position::UNKNOWN,
    );
    assert_eq!(expr, expected);
}

#[test]
fn test_string_concat_chained() {
    let expr = assert_full_parse(expression("a || b || c"), "chained ||");
    // Left-associative: (a || b) || c
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let path_expr_b = PathExpr::new(vec![PathSegment::AttrName("b".to_string())]);
    let path_expr_c = PathExpr::new(vec![PathSegment::AttrName("c".to_string())]);
    let expected = ast::Expression::BinaryOperator(
        ast::BinaryOperator::Concat,
        Box::new(ast::Expression::BinaryOperator(
            ast::BinaryOperator::Concat,
            Box::new(ast::Expression::Column(path_expr_a)),
            Box::new(ast::Expression::Column(path_expr_b)),
            Position::UNKNOWN,
        )),
        Box::new(ast::Expression::Column(path_expr_c)),
        Position::UNKNOWN,
    );
    assert_eq!(expr, expected);
}

#[test]
fn test_like_parsing() {
    assert_full_parse(select_query("select a from it where a like \"%foo%\""), "LIKE");
}

#[test]
fn test_not_like_parsing() {
    assert_full_parse(select_query("select a from it where a not like \"%foo%\""), "NOT LIKE");
}

#[test]
fn test_like_expression_structure() {
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let expected = ast::Expression::Like(
        Box::new(ast::Expression::Column(path_expr_a)),
        Box::new(ast::Expression::Value(ast::Value::StringLiteral("%foo%".to_string()))),
        Position::UNKNOWN,
    );
    let expr = assert_full_parse(expression("a like \"%foo%\""), "a like");
    assert_eq!(expr, expected);
}

#[test]
fn test_not_like_expression_structure() {
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let expected = ast::Expression::NotLike(
        Box::new(ast::Expression::Column(path_expr_a)),
        Box::new(ast::Expression::Value(ast::Value::StringLiteral("%foo%".to_string()))),
        Position::UNKNOWN,
    );
    let expr = assert_full_parse(expression("a not like \"%foo%\""), "a not like");
    assert_eq!(expr, expected);
}

#[test]
fn test_like_case_insensitive_keyword() {
    assert_full_parse(
        select_query("select a from it where a LIKE \"%foo%\""),
        "LIKE uppercase",
    );
    assert_full_parse(
        select_query("select a from it where a NOT LIKE \"%foo%\""),
        "NOT LIKE uppercase",
    );
}

#[test]
fn test_like_with_and() {
    // LIKE should work with AND/OR
    assert_full_parse(
        select_query("select a from it where a like \"%foo%\" and b = 1"),
        "LIKE with AND",
    );
}

#[test]
fn test_comparison_operators_prefer_longest_token() {
    for query in ["select a from it where a >= 1", "select a from it where a <= 1"] {
        let (remaining, _) = select_query(query).unwrap();
        assert_eq!(remaining, "", "query was only partially parsed: {query}");
    }
}

#[test]
fn test_logical_operator_does_not_consume_order_keyword_prefix() {
    let query = "select a from it where a > 0 order by a asc";
    let (remaining, _) = select_query(query).unwrap();
    assert_eq!(remaining, "");
}

#[test]
fn test_between_parsing() {
    assert_full_parse(select_query("select a from it where a between 1 and 10"), "BETWEEN");
}

#[test]
fn test_not_between_parsing() {
    assert_full_parse(
        select_query("select a from it where a not between 1 and 10"),
        "NOT BETWEEN",
    );
}

#[test]
fn test_between_case_insensitive() {
    assert_full_parse(
        select_query("SELECT a FROM it WHERE a BETWEEN 1 AND 10"),
        "BETWEEN uppercase",
    );
}

#[test]
fn test_between_expression_structure() {
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let expected = ast::Expression::Between(
        Box::new(ast::Expression::Column(path_expr_a)),
        Box::new(ast::Expression::Value(ast::Value::Integral(1))),
        Box::new(ast::Expression::Value(ast::Value::Integral(10))),
        Position::UNKNOWN,
    );
    let expr = assert_full_parse(expression("a between 1 and 10"), "a between 1 and 10");
    assert_eq!(expr, expected);
}

#[test]
fn test_not_between_expression_structure() {
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let expected = ast::Expression::NotBetween(
        Box::new(ast::Expression::Column(path_expr_a)),
        Box::new(ast::Expression::Value(ast::Value::Integral(1))),
        Box::new(ast::Expression::Value(ast::Value::Integral(10))),
        Position::UNKNOWN,
    );
    let expr = assert_full_parse(expression("a not between 1 and 10"), "a not between 1 and 10");
    assert_eq!(expr, expected);
}

#[test]
fn test_between_with_logical_and() {
    // The AND inside BETWEEN should not be consumed as a logical AND
    assert_full_parse(
        select_query("select a from it where a between 1 and 10 and b = 1"),
        "BETWEEN with trailing AND",
    );
}

#[test]
fn test_in_parsing() {
    assert_full_parse(select_query("select a from it where a in (1, 2, 3)"), "IN");
}

#[test]
fn test_not_in_parsing() {
    assert_full_parse(select_query("select a from it where a not in (1, 2, 3)"), "NOT IN");
}

#[test]
fn test_in_expression_structure() {
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let expected = ast::Expression::In(
        Box::new(ast::Expression::Column(path_expr_a)),
        vec![
            ast::Expression::Value(ast::Value::Integral(1)),
            ast::Expression::Value(ast::Value::Integral(2)),
            ast::Expression::Value(ast::Value::Integral(3)),
        ],
    );
    let expr = assert_full_parse(expression("a in (1, 2, 3)"), "a in (1, 2, 3)");
    assert_eq!(expr, expected);
}

#[test]
fn test_not_in_expression_structure() {
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let expected = ast::Expression::NotIn(
        Box::new(ast::Expression::Column(path_expr_a)),
        vec![
            ast::Expression::Value(ast::Value::Integral(1)),
            ast::Expression::Value(ast::Value::Integral(2)),
            ast::Expression::Value(ast::Value::Integral(3)),
        ],
    );
    let expr = assert_full_parse(expression("a not in (1, 2, 3)"), "a not in (1, 2, 3)");
    assert_eq!(expr, expected);
}

#[test]
fn test_in_case_insensitive() {
    assert_full_parse(select_query("select a from it where a IN (1, 2)"), "IN uppercase");
    assert_full_parse(
        select_query("select a from it where a NOT IN (1, 2)"),
        "NOT IN uppercase",
    );
}

#[test]
fn test_in_with_and() {
    assert_full_parse(
        select_query("select a from it where a in (1, 2, 3) and b = 1"),
        "IN with AND",
    );
}

#[test]
fn test_coalesce_parsing() {
    // coalesce parses as a FuncCall through the existing func_call parser
    let expr = assert_full_parse(expression("coalesce(a, b)"), "coalesce(a, b)");
    match expr {
        ast::Expression::FuncCall(name, args, _, _) => {
            assert_eq!(name, "coalesce");
            assert_eq!(args.len(), 2);
        }
        other => panic!("Expected FuncCall, got {:?}", other),
    }
}

#[test]
fn test_coalesce_three_args_parsing() {
    let expr = assert_full_parse(expression("coalesce(a, b, c)"), "coalesce(a, b, c)");
    match expr {
        ast::Expression::FuncCall(name, args, _, _) => {
            assert_eq!(name, "coalesce");
            assert_eq!(args.len(), 3);
        }
        other => panic!("Expected FuncCall, got {:?}", other),
    }
}

#[test]
fn test_nullif_parsing() {
    let expr = assert_full_parse(expression("nullif(a, b)"), "nullif(a, b)");
    match expr {
        ast::Expression::FuncCall(name, args, _, _) => {
            assert_eq!(name, "nullif");
            assert_eq!(args.len(), 2);
        }
        other => panic!("Expected FuncCall, got {:?}", other),
    }
}

#[test]
fn test_coalesce_in_select() {
    assert_full_parse(select_query("select coalesce(a, b) from it"), "COALESCE in SELECT");
}

#[test]
fn test_nullif_in_select() {
    assert_full_parse(select_query("select nullif(a, b) from it"), "NULLIF in SELECT");
}

#[test]
fn test_coalesce_in_where() {
    assert_full_parse(
        select_query("select a from it where coalesce(a, 0) > 1"),
        "COALESCE in WHERE",
    );
}

#[test]
fn test_nullif_in_where() {
    assert_full_parse(
        select_query("select a from it where nullif(a, 0) > 1"),
        "NULLIF in WHERE",
    );
}

#[test]
fn test_cast_parsing() {
    let expr = assert_full_parse(expression("cast(a as int)"), "cast(a as int)");
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let expected = ast::Expression::Cast(
        Box::new(ast::Expression::Column(path_expr_a)),
        ast::CastType::Int,
        Position::UNKNOWN,
    );
    assert_eq!(expr, expected);
}

#[test]
fn test_cast_parsing_uppercase() {
    let expr = assert_full_parse(expression("CAST(a AS VARCHAR)"), "CAST(a AS VARCHAR)");
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let expected = ast::Expression::Cast(
        Box::new(ast::Expression::Column(path_expr_a)),
        ast::CastType::Varchar,
        Position::UNKNOWN,
    );
    assert_eq!(expr, expected);
}

#[test]
fn test_cast_float_type() {
    let expr = assert_full_parse(expression("cast(a as float)"), "cast(a as float)");
    match expr {
        ast::Expression::Cast(_, ast::CastType::Float, _) => {}
        other => panic!("Expected Cast with Float, got {:?}", other),
    }
}

#[test]
fn test_cast_boolean_type() {
    let expr = assert_full_parse(expression("cast(a as boolean)"), "cast(a as boolean)");
    match expr {
        ast::Expression::Cast(_, ast::CastType::Boolean, _) => {}
        other => panic!("Expected Cast with Boolean, got {:?}", other),
    }
}

#[test]
fn test_cast_bool_alias() {
    let expr = assert_full_parse(expression("cast(a as bool)"), "cast(a as bool)");
    match expr {
        ast::Expression::Cast(_, ast::CastType::Boolean, _) => {}
        other => panic!("Expected Cast with Boolean, got {:?}", other),
    }
}

#[test]
fn test_cast_integer_alias() {
    let expr = assert_full_parse(expression("cast(a as integer)"), "cast(a as integer)");
    match expr {
        ast::Expression::Cast(_, ast::CastType::Int, _) => {}
        other => panic!("Expected Cast with Int, got {:?}", other),
    }
}

#[test]
fn test_cast_string_alias() {
    let expr = assert_full_parse(expression("cast(a as string)"), "cast(a as string)");
    match expr {
        ast::Expression::Cast(_, ast::CastType::Varchar, _) => {}
        other => panic!("Expected Cast with Varchar, got {:?}", other),
    }
}

#[test]
fn cast_to_timestamp_and_its_datetime_alias_parse() {
    let column = |name: &str| {
        Box::new(ast::Expression::Column(PathExpr::new(vec![PathSegment::AttrName(
            name.to_string(),
        )])))
    };
    for (sql, inner) in [
        ("cast(ts as timestamp)", "ts"),
        ("CAST(ts AS TIMESTAMP)", "ts"),
        ("cast(ts as DateTime)", "ts"),
        // `timestamp` is also an ordinary column name: the type comes after `AS`.
        ("cast(timestamp as timestamp)", "timestamp"),
    ] {
        let (rest, expr) = expression(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
        assert!(rest.trim().is_empty(), "{sql}: unconsumed {rest:?}");
        assert_eq!(
            expr,
            ast::Expression::Cast(column(inner), ast::CastType::Timestamp, Position::UNKNOWN),
            "{sql}"
        );
    }
    for sql in [
        "select time_bucket('5m', cast(ts as timestamp)) as t, count(*) as n from it group by t",
        "select x from it where cast(ts as timestamp) > cast('2026-07-11' as timestamp) order by x asc",
    ] {
        let (rest, _) = query(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
        assert!(rest.trim().is_empty(), "{sql}: unconsumed {rest:?}");
    }
    let (rest, _) = expression("cast(ts as timestamptz)").map_or(("error", ()), |(rest, _)| (rest, ()));
    assert!(!rest.trim().is_empty(), "timestamptz is not a cast type");
}

#[test]
fn test_cast_in_select() {
    assert_full_parse(select_query("select cast(a as int) from it"), "CAST in SELECT");
}

#[test]
fn test_cast_in_where() {
    assert_full_parse(
        select_query("select a from it where cast(a as int) > 1"),
        "CAST in WHERE",
    );
}

#[test]
fn test_cast_with_expression() {
    assert_full_parse(expression("cast(a + b as varchar)"), "cast(a + b as varchar)");
}

#[test]
fn test_cross_join_parsing() {
    let stmt = assert_full_parse(
        select_query("select a.x, b.y from it as a cross join it as b"),
        "CROSS JOIN",
    );
    match &stmt.from_clause {
        FromClause::Tables(refs) => {
            assert_eq!(refs.len(), 2);
            assert_eq!(refs[0].as_clause, Some("a".to_string()));
            assert_eq!(refs[1].as_clause, Some("b".to_string()));
        }
        other => panic!("Expected FromClause::Tables, got: {:?}", other),
    }
}

#[test]
fn test_cross_join_case_insensitive() {
    let stmt = assert_full_parse(
        select_query("select a.x from it as a CROSS JOIN it as b"),
        "CROSS JOIN (uppercase)",
    );
    match &stmt.from_clause {
        FromClause::Tables(refs) => assert_eq!(refs.len(), 2),
        other => panic!("Expected FromClause::Tables, got: {:?}", other),
    }
}

#[test]
fn test_cross_join_and_comma_both_work() {
    // Comma-separated FROM items (implicit cross join)
    let stmt1 = assert_full_parse(select_query("select a.x from it as a, it as b"), "Comma-separated FROM");
    match &stmt1.from_clause {
        FromClause::Tables(refs) => assert_eq!(refs.len(), 2),
        other => panic!("Expected FromClause::Tables, got: {:?}", other),
    }

    // Explicit CROSS JOIN
    let stmt2 = assert_full_parse(select_query("select a.x from it as a cross join it as b"), "CROSS JOIN");
    match &stmt2.from_clause {
        FromClause::Tables(refs) => assert_eq!(refs.len(), 2),
        other => panic!("Expected FromClause::Tables, got: {:?}", other),
    }
}

#[test]
fn test_cross_join_with_where() {
    assert_full_parse(
        select_query("select a.x, b.y from it as a cross join it as b where a.x = b.y"),
        "CROSS JOIN with WHERE",
    );
}

#[test]
fn test_cross_join_three_way() {
    let stmt = assert_full_parse(
        select_query("select * from it as a cross join it as b cross join it as c"),
        "Three-way CROSS JOIN",
    );
    match &stmt.from_clause {
        FromClause::Tables(refs) => assert_eq!(refs.len(), 3),
        other => panic!("Expected FromClause::Tables, got: {:?}", other),
    }
}

/// A `JOIN` binds tighter than a comma, and as tightly as `CROSS JOIN`.
#[test]
fn test_comma_separates_joins() {
    /// The tables of a `FROM`, with brackets around what a `JOIN` or a comma holds together.
    fn shape(from: &FromClause) -> String {
        let name = |table: &ast::TableReference| table.as_clause.clone().unwrap();
        match from {
            FromClause::Tables(tables) => tables.iter().map(name).collect::<Vec<_>>().join(" "),
            FromClause::Comma(operands) => operands.iter().map(shape).collect::<Vec<_>>().join(", "),
            FromClause::Join {
                left, right, join_type, ..
            } => format!("({} {join_type:?} {})", shape(left), name(right)),
        }
    }
    for (from, expected) in [
        ("it a, it b join it c on true", "a, (b Inner c)"),
        ("it a , it b right join it c using (x)", "a, (b Right c)"),
        ("it a cross join it b right join it c on true", "(a b Right c)"),
        ("it a, it b cross join it c full join it d on true", "a, (b c Full d)"),
        ("it a, it b, it c left join it d on true", "a b, (c Left d)"),
        (
            "it a join it b on true cross join it c, it d",
            "((a Inner b) Cross c), d",
        ),
        (
            "it a join it b on true, it c, it d join it e on true",
            "(a Inner b), c, (d Inner e)",
        ),
        ("it a, it b cross join it c, it d", "a b c d"),
    ] {
        let sql = format!("select * from {from} where true");
        let stmt = assert_full_parse(select_query(&sql), &sql);
        assert_eq!(shape(&stmt.from_clause), expected, "{from}");
    }
}

#[test]
fn test_left_join_parsing() {
    let stmt = assert_full_parse(
        select_query("select a.x, b.x from it as a left join it as b on a.x = b.x"),
        "LEFT JOIN",
    );
    match &stmt.from_clause {
        FromClause::Join {
            join_type, condition, ..
        } => {
            assert_eq!(*join_type, JoinType::Left);
            assert!(condition.is_some());
        }
        other => panic!("Expected FromClause::Join, got: {:?}", other),
    }
}

#[test]
fn test_left_outer_join_parsing() {
    let stmt = assert_full_parse(
        select_query("select a.x, b.x from it as a left outer join it as b on a.x = b.x"),
        "LEFT OUTER JOIN",
    );
    match &stmt.from_clause {
        FromClause::Join {
            join_type, condition, ..
        } => {
            assert_eq!(*join_type, JoinType::Left);
            assert!(condition.is_some());
        }
        other => panic!("Expected FromClause::Join, got: {:?}", other),
    }
}

#[test]
fn test_subquery_in_where() {
    assert_full_parse(
        select_query("select a from it where a = (select max(a) from it)"),
        "Subquery in WHERE",
    );
}

#[test]
fn test_subquery_in_select() {
    assert_full_parse(
        select_query("select a, (select count(*) from it) as total from it"),
        "Subquery in SELECT",
    );
}

#[test]
fn test_union_parsing() {
    assert_full_parse(query("select a from it union select b from it"), "UNION");
}

#[test]
fn test_union_all_parsing() {
    assert_full_parse(query("select a from it union all select b from it"), "UNION ALL");
}

#[test]
fn test_intersect_parsing() {
    assert_full_parse(query("select a from it intersect select b from it"), "INTERSECT");
}

#[test]
fn test_except_parsing() {
    assert_full_parse(query("select a from it except select b from it"), "EXCEPT");
}

#[test]
fn test_parse_inner_join() {
    let input = "SELECT a.x, b.y FROM a INNER JOIN b ON a.id = b.id";
    assert_full_parse(query(input), "INNER JOIN");
}

#[test]
fn test_parse_bare_join() {
    let input = "SELECT a.x, b.y FROM a JOIN b ON a.id = b.id";
    assert_full_parse(query(input), "Bare JOIN");
}

#[test]
fn test_parse_right_join() {
    let input = "SELECT a.x, b.y FROM a RIGHT JOIN b ON a.id = b.id";
    assert_full_parse(query(input), "RIGHT JOIN");
}

#[test]
fn test_parse_right_outer_join() {
    let input = "SELECT a.x, b.y FROM a RIGHT OUTER JOIN b ON a.id = b.id";
    assert_full_parse(query(input), "RIGHT OUTER JOIN");
}

#[test]
fn test_parse_not_equal_diamond_operator() {
    let parsed = select_query("select a from it where a <> 1 and b <> 'x'").unwrap();
    assert_eq!(parsed.0, "");
    let expected = select_query("select a from it where a != 1 and b != 'x'").unwrap();
    assert_eq!(parsed.1, expected.1);
}

#[test]
fn test_parse_order_by_optional_asc_default() {
    let parsed = select_query("select a, b from it order by a, b desc, c").unwrap();
    assert_eq!(parsed.0, "");
    let expected = select_query("select a, b from it order by a asc, b desc, c asc").unwrap();
    assert_eq!(parsed.1, expected.1);

    let wg_default = select_query("select percentile_disc(0.5) within group (order by a) from it").unwrap();
    let wg_asc = select_query("select percentile_disc(0.5) within group (order by a asc) from it").unwrap();
    assert_eq!(wg_default.1, wg_asc.1);
}

#[test]
fn test_parse_limit_and_offset_variants() {
    let lim_off = select_query("select a from it limit 10 offset 5").unwrap();
    assert_eq!(lim_off.0, "");
    let off_lim = select_query("select a from it offset 5 limit 10").unwrap();
    assert_eq!(off_lim.0, "");
    assert_eq!(lim_off.1, off_lim.1);
    assert_eq!(lim_off.1.limit_expr_opt, Some(ast::LimitExpression::new(10)));
    assert_eq!(lim_off.1.offset_expr_opt, Some(ast::OffsetExpression::new(5)));

    let standalone = select_query("select a from it offset 7").unwrap();
    assert_eq!(standalone.0, "");
    assert_eq!(standalone.1.limit_expr_opt, None);
    assert_eq!(standalone.1.offset_expr_opt, Some(ast::OffsetExpression::new(7)));

    // Column literally named `offset` remains parseable alongside an OFFSET clause.
    let col_named_offset = select_query("select offset from it order by offset limit 3 offset 1").unwrap();
    assert_eq!(col_named_offset.0, "");
    assert_eq!(col_named_offset.1.limit_expr_opt, Some(ast::LimitExpression::new(3)));
    assert_eq!(col_named_offset.1.offset_expr_opt, Some(ast::OffsetExpression::new(1)));
}

#[test]
fn test_parse_with_ctes_single_chained_and_setop() {
    let single = query("WITH active AS (SELECT k, x FROM it WHERE x > 0) SELECT k FROM active").unwrap();
    assert_eq!(single.0, "");
    match single.1 {
        ast::Query::With { ctes, .. } => {
            assert_eq!(ctes.len(), 1);
            assert_eq!(ctes[0].name, "active");
        }
        other => panic!("expected Query::With, got {:?}", other),
    }

    let chained =
        query("WITH a AS (SELECT k, x FROM it), b AS (SELECT k FROM a UNION ALL SELECT k FROM other) SELECT k FROM b")
            .unwrap();
    assert_eq!(chained.0, "");
    match chained.1 {
        ast::Query::With { ctes, .. } => {
            assert_eq!(ctes.len(), 2);
            assert_eq!(ctes[0].name, "a");
            assert_eq!(ctes[1].name, "b");
        }
        other => panic!("expected Query::With, got {:?}", other),
    }
}

#[test]
fn test_parse_in_subquery_and_exists() {
    let in_sub = query("SELECT k FROM a WHERE k IN (SELECT k FROM b WHERE x > 1)").unwrap();
    assert_eq!(in_sub.0, "");
    if let ast::Query::Select(stmt) = in_sub.1 {
        assert!(matches!(
            stmt.where_expr_opt.unwrap().expr,
            ast::Expression::InSubquery(_, _, _)
        ));
    } else {
        panic!("expected Select");
    }

    let not_in_sub = query("SELECT k FROM a WHERE k NOT IN (SELECT k FROM b UNION SELECT k FROM c)").unwrap();
    assert_eq!(not_in_sub.0, "");
    if let ast::Query::Select(stmt) = not_in_sub.1 {
        assert!(matches!(
            stmt.where_expr_opt.unwrap().expr,
            ast::Expression::NotInSubquery(_, _, _)
        ));
    } else {
        panic!("expected Select");
    }

    let exists = query("SELECT k FROM a WHERE EXISTS (SELECT 1 FROM b) AND NOT EXISTS (SELECT k FROM c)").unwrap();
    assert_eq!(exists.0, "");
    if let ast::Query::Select(stmt) = exists.1 {
        match stmt.where_expr_opt.unwrap().expr {
            ast::Expression::BinaryOperator(ast::BinaryOperator::And, l, r, _) => {
                assert!(matches!(*l, ast::Expression::Exists(_)));
                assert!(matches!(
                    *r,
                    ast::Expression::UnaryOperator(ast::UnaryOperator::Not, inner, _)
                        if matches!(*inner, ast::Expression::Exists(_))
                ));
            }
            other => panic!("expected Exists AND NOT Exists, got {:?}", other),
        }
    } else {
        panic!("expected Select");
    }
}

#[test]
fn test_multiline_queries_comments_semicolon_and_empty_clauses() {
    // Multiline WITH query (README shape), including newlines inside SELECT, FROM, WHERE,
    // GROUP BY, HAVING, CASE WHEN, ORDER BY, LIMIT, plus `--` and `/* */` comments and trailing `;`.
    let multiline = "
        -- leading line comment
        WITH
            active /* inline block comment */ AS (
                SELECT
                    a,
                    CASE
                        WHEN b > 0
                        THEN b
                        ELSE 0
                    END AS v
                FROM
                    it
                WHERE
                    a IS NOT NULL -- filter nulls
            )
        SELECT
            a,
            count(*) AS n
        FROM
            active
        GROUP BY
            a
        HAVING
            n > 0
        ORDER BY
            a DESC
        LIMIT
            10; -- trailing comment without newline";
    let (rest, parsed) = query(multiline).expect("multiline query with comments and semicolon should parse");
    assert_eq!(rest, "");
    assert!(matches!(parsed, ast::Query::With { .. }));

    // Trailing semicolon without trailing whitespace also works; double semicolon leaves `;`.
    let (rest_semi, _) = query("SELECT a FROM it;").unwrap();
    assert_eq!(rest_semi, "");
    let (rest_double, _) = query("SELECT a FROM it;;").unwrap();
    assert_eq!(rest_double, ";");

    // Semicolon inside a CTE or subquery is rejected.
    assert!(query("WITH c AS (SELECT a FROM it;) SELECT a FROM c").is_err());
    assert!(query("SELECT a FROM it WHERE a IN (SELECT a FROM it;)").is_err());

    // Unterminated block comment fails cleanly instead of silently matching partial input.
    let unterminated = query("SELECT a FROM it /* unterminated comment");
    assert!(unterminated.is_err());

    // Empty ORDER BY (even with trailing space or followed by LIMIT) is NOT silently accepted.
    let (rem_empty_order, _) = query("SELECT a FROM it ORDER BY ").unwrap();
    assert!(rem_empty_order.trim_start().to_ascii_lowercase().starts_with("order"));
    assert!(query("SELECT a FROM it ORDER BY LIMIT 1").is_err());

    // Empty GROUP BY is also rejected.
    let (rem_empty_group, _) = query("SELECT a FROM it GROUP BY ").unwrap();
    assert!(rem_empty_group.trim_start().to_ascii_lowercase().starts_with("group"));
}

#[test]
fn test_deeply_nested_expressions_hit_depth_limit_instead_of_stack_overflow() {
    let deep_parens = format!("SELECT {}1{} FROM it", "(".repeat(5_000), ")".repeat(5_000));
    match query(&deep_parens) {
        Err(nom::Err::Failure(e)) => assert_eq!(e.code, nom::error::ErrorKind::TooLarge),
        other => panic!("expected TooLarge depth limit error, got {other:?}"),
    }

    let deep_not = format!("SELECT {}true FROM it", "NOT ".repeat(5_000));
    match query(&deep_not) {
        Err(nom::Err::Failure(e)) => assert_eq!(e.code, nom::error::ErrorKind::TooLarge),
        other => panic!("expected TooLarge depth limit error for deep NOT, got {other:?}"),
    }

    let deep_setop = format!("{}SELECT 1 FROM it{}", "(".repeat(2_000), ")".repeat(2_000));
    match query(&deep_setop) {
        Err(nom::Err::Failure(e)) => assert_eq!(e.code, nom::error::ErrorKind::TooLarge),
        other => panic!("expected TooLarge depth limit error for deep setop parens, got {other:?}"),
    }

    let deep_derived = format!(
        "{}SELECT 1 FROM it{}",
        "SELECT * FROM (".repeat(200),
        ") AS s".repeat(200)
    );
    match query(&deep_derived) {
        Err(nom::Err::Failure(e)) => assert_eq!(e.code, nom::error::ErrorKind::TooLarge),
        other => panic!("expected TooLarge depth limit error for deep derived tables, got {other:?}"),
    }
}

#[test]
fn test_derived_table_in_from_and_join() {
    for sql in [
        "SELECT * FROM (SELECT a FROM it) AS sub",
        "SELECT * FROM (SELECT a FROM it) sub",
        "SELECT * FROM(SELECT a FROM it)",
        "SELECT * FROM a JOIN(SELECT b FROM t) b ON(a.id = b.b)",
        "SELECT * FROM (SELECT a FROM t1 UNION ALL SELECT a FROM t2 ORDER BY a LIMIT 5) AS u",
        "SELECT * FROM (SELECT a FROM t1) AS l, (SELECT b FROM t2) AS r",
    ] {
        assert_full_parse(query(sql), sql);
    }

    // Semicolon inside a derived table is rejected.
    assert!(query("SELECT * FROM (SELECT a FROM it;) AS sub").is_err());
}

#[test]
fn test_keyword_boundaries_and_comma_join_chain_limit() {
    for sql in [
        "SELECT a FROM t WHERE a LIKE'foo%'",
        "SELECT a FROM t WHERE a LIKE('foo%')",
        "SELECT a FROM t WHERE a ILIKE'foo%'",
        "SELECT a FROM t WHERE a NOT LIKE'foo%'",
        "SELECT a FROM t WHERE a BETWEEN(1) AND (10)",
        "SELECT a FROM t WHERE a BETWEEN'a' AND 'z'",
        "SELECT a FROM t WHERE a NOT BETWEEN(1) AND (10)",
        "SELECT CASE WHEN(a = 1) THEN(2) ELSE(3) END FROM t",
        "SELECT VALUE{'a': 1} FROM t",
        "SELECT VALUE[1, 2] FROM t",
        "SELECT(a) FROM t GROUP BY(a) ORDER BY(a)",
    ] {
        assert_full_parse(query(sql), sql);
    }

    // Missing boundary between LIMIT/OFFSET digits and following keyword must not fully parse.
    for bad in ["SELECT a FROM t LIMIT 10OFFSET 5", "SELECT a FROM t OFFSET 5LIMIT 10"] {
        let fully_parsed = matches!(query(bad), Ok((rest, _)) if rest.trim().is_empty());
        assert!(!fully_parsed, "`{bad}` should not fully parse");
    }

    // Unbounded comma-join / CROSS JOIN chains must fail cleanly with TooLarge.
    let comma_chain = format!("SELECT 1 FROM {}", vec!["t"; 1_000].join(", "));
    match query(&comma_chain) {
        Err(nom::Err::Failure(e)) => assert_eq!(e.code, nom::error::ErrorKind::TooLarge),
        other => panic!("expected TooLarge for 1000 comma-joins, got {other:?}"),
    }
}

#[test]
fn fuzz_crash_regressions_do_not_panic() {
    // Representative historical fuzz inputs (deeply nested parentheses, out-of-range integer
    // literals / LIMIT / array indices, NUL bytes and control characters).
    let deep_parens = format!("select a{}", "(".repeat(2_048));
    let cases: [&str; 8] = [
        &deep_parens,
        "SELECT a, count(b) FROM ta ORDER BY a DESC LIMIT 10188888888888888888888888888888888888888888888888888888880v\0\0\0",
        "select time_b-cket(\"5 seconds\", timestamp) as t from it limit 16666666666666666666666666666666666666666666666666666666666",
        "SELECT -6666666666666,666666666666,",
        "SELECT a, un(b) FROM tEREC LIMIT 055055005505500 10 1J6(\0\0\0\x1e\x1e\x1e\x1eJ\x1e",
        "select -8888888888=8888<8888>8888m\0ha, uid in (1. )t",
        "select ax, 6666466666666--6666666666666a",
        "SELECT VA33333333333333333333333333333333[-333333333333\0\0\0\x11:?}",
    ];
    for input in cases {
        let _ = query(input);
    }
}

#[test]
fn test_select_omit_as_aliases_and_keyword_guards() {
    let q = assert_full_parse(
        select_query(
            "SELECT count(*) c, k kk, a + 1 x, CAST(b AS INT) bi, CASE WHEN flag THEN 1 ELSE 0 END s, a as_col FROM it ORDER BY x DESC",
        ),
        "omit-AS aliases",
    );
    let ast::SelectClause::SelectExpressions(exprs) = q.select_clause else {
        panic!("expected SelectExpressions");
    };
    let aliases: Vec<Option<&str>> = exprs
        .iter()
        .map(|e| match e {
            ast::SelectExpression::Expression(_, a) => a.as_deref(),
            ast::SelectExpression::Star => None,
        })
        .collect();
    assert_eq!(
        aliases,
        vec![Some("c"), Some("kk"), Some("x"), Some("bi"), Some("s"), Some("as_col")]
    );

    // SQL clause keywords must never be consumed as bare aliases.
    for sql in [
        "SELECT a FROM it",
        "SELECT a FROM it WHERE b = 1",
        "SELECT a FROM it GROUP BY a",
        "SELECT a FROM it ORDER BY a",
        "SELECT a FROM it LIMIT 1",
        "SELECT a FROM it OFFSET 1",
        "SELECT a FROM it UNION SELECT b FROM it",
        "SELECT a FROM it INTERSECT SELECT b FROM it",
        "SELECT a FROM it EXCEPT SELECT b FROM it",
    ] {
        let parsed = assert_full_parse(query(sql), sql);
        let ast::Query::Select(stmt) = parsed else {
            continue;
        };
        let ast::SelectClause::SelectExpressions(exprs) = stmt.select_clause else {
            panic!("{sql}");
        };
        assert!(
            matches!(exprs.as_slice(), [ast::SelectExpression::Expression(_, None)]),
            "unexpected alias in {sql}: {exprs:?}"
        );
    }

    // Glued tokens, reserved AS target, and bare aliases inside function calls remain errors.
    for bad in [
        "SELECT 1abc FROM it",
        "SELECT a AS from FROM it",
        "SELECT upper(a b) FROM it",
        "SELECT * it",
    ] {
        let parsed = query(bad);
        assert!(
            parsed.is_err() || !parsed.unwrap().0.trim().is_empty(),
            "expected parse error for `{bad}`"
        );
    }
}
