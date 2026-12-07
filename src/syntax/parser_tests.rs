use super::*;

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
    let result = case_when_expression("case when true then 1 when false then 2 else 3 end");
    assert!(result.is_ok());
    let (_, cwe) = result.unwrap();
    assert_eq!(cwe.branches.len(), 2);
}

#[test]
fn test_case_when_no_else() {
    let result = case_when_expression("case when true then 1 when false then 2 end");
    assert!(result.is_ok());
    let (_, cwe) = result.unwrap();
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
        )),
        Box::new(ast::Expression::Value(ast::Value::Integral(3))),
    );

    assert_eq!(expression("a+b = 3"), Ok(("", ans)));

    let ans = ast::Expression::BinaryOperator(
        ast::BinaryOperator::MoreThan,
        Box::new(ast::Expression::BinaryOperator(
            ast::BinaryOperator::Plus,
            Box::new(ast::Expression::Value(ast::Value::Integral(1))),
            Box::new(ast::Expression::Value(ast::Value::Integral(3))),
        )),
        Box::new(ast::Expression::Value(ast::Value::Integral(3))),
    );

    assert_eq!(expression("1 + 3 > 3"), Ok(("", ans)));

    let ans = ast::Expression::BinaryOperator(
        ast::BinaryOperator::NotEqual,
        Box::new(ast::Expression::BinaryOperator(
            ast::BinaryOperator::Minus,
            Box::new(ast::Expression::Value(ast::Value::Integral(1))),
            Box::new(ast::Expression::Value(ast::Value::Integral(4))),
        )),
        Box::new(ast::Expression::Value(ast::Value::Integral(3))),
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
        )),
        Box::new(ast::Expression::Value(ast::Value::Integral(3))),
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
            )),
            Box::new(ast::Expression::BinaryOperator(
                ast::BinaryOperator::Divide,
                Box::new(ast::Expression::Value(ast::Value::Integral(3))),
                Box::new(ast::Expression::Value(ast::Value::Integral(1))),
            )),
        )),
        Box::new(ast::Expression::Value(ast::Value::Integral(5))),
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
        )),
    );
    assert_eq!(expression("true and not true"), Ok(("", ans)));

    let ans = ast::Expression::BinaryOperator(
        ast::BinaryOperator::And,
        Box::new(ast::Expression::BinaryOperator(
            ast::BinaryOperator::Equal,
            Box::new(ast::Expression::Column(path_expr_a.clone())),
            Box::new(ast::Expression::Value(ast::Value::Integral(1))),
        )),
        Box::new(ast::Expression::BinaryOperator(
            ast::BinaryOperator::Equal,
            Box::new(ast::Expression::Column(path_expr_b.clone())),
            Box::new(ast::Expression::Value(ast::Value::Integral(2))),
        )),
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
    ));

    let group_by_ref_a = ast::GroupByReference::new(ast::Expression::Column(path_expr_a.clone()), None);
    let group_by_ref_b = ast::GroupByReference::new(ast::Expression::Column(path_expr_b.clone()), None);
    let group_by_expr = ast::GroupByExpression::new(vec![group_by_ref_a, group_by_ref_b], None);
    let having_expr = ast::WhereExpression::new(ast::Expression::BinaryOperator(
        ast::BinaryOperator::MoreThan,
        Box::new(ast::Expression::Column(path_expr_c.clone())),
        Box::new(ast::Expression::Value(ast::Value::Integral(1))),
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
                )),
                None,
            ),
            ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_c.clone())), None),
        ],
        None,
    );

    assert_eq!(func_call("foo(a, bar(1), c)"), Ok(("", ans)));

    let ans = ast::Expression::FuncCall(
        "percentile_disc".to_string(),
        vec![ast::SelectExpression::Expression(
            Box::new(ast::Expression::Value(ast::Value::Float(OrderedFloat::from(1.0)))),
            None,
        )],
        None,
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
            )),
            None,
        ),
        ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_c.clone())), None),
    ];

    let where_expr = ast::WhereExpression::new(ast::Expression::BinaryOperator(
        ast::BinaryOperator::Equal,
        Box::new(ast::Expression::Column(path_expr_a.clone())),
        Box::new(ast::Expression::Value(ast::Value::Integral(1))),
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
    assert!(limit_expression("limit 4294967295").is_ok());
    assert!(limit_expression("limit 4294967296").is_err());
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
            )),
            Some("bb".to_string()),
        ),
        ast::SelectExpression::Expression(
            Box::new(ast::Expression::BinaryOperator(
                ast::BinaryOperator::Plus,
                Box::new(ast::Expression::Value(ast::Value::Integral(1))),
                Box::new(ast::Expression::Value(ast::Value::Integral(1))),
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
    let result = select_query("select distinct a from it");
    assert!(result.is_ok());
    let (_, stmt) = result.unwrap();
    assert!(stmt.distinct);
}

#[test]
fn test_select_without_distinct() {
    let result = select_query("select a from it");
    assert!(result.is_ok());
    let (_, stmt) = result.unwrap();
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
            )),
        )),
        Box::new(ast::Expression::Value(ast::Value::Integral(3))),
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
    let bin = |op: Op, l: E, r: E| E::BinaryOperator(op, Box::new(l), Box::new(r));
    let negate = |e: E| E::UnaryOperator(ast::UnaryOperator::Not, Box::new(e));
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
        E::Like(Box::new(bin(Op::Concat, col("s"), string("z"))), Box::new(string("x%")))
    );
    // The pattern and the bounds are arithmetic expressions; the AND of BETWEEN is not the
    // connective.
    assert_eq!(
        parse("s not like 'x' || '%'"),
        E::NotLike(Box::new(col("s")), Box::new(bin(Op::Concat, string("x"), string("%"))))
    );
    assert_eq!(
        parse("a between b - 1 and b + 1 and c"),
        bin(
            Op::And,
            E::Between(
                Box::new(col("a")),
                Box::new(bin(Op::Minus, col("b"), int(1))),
                Box::new(bin(Op::Plus, col("b"), int(1)))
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
        bin(Op::LessThan, col("a"), E::Like(Box::new(col("b")), Box::new(col("c"))))
    );
    assert_eq!(
        parse("a like b = c"),
        bin(Op::Equal, E::Like(Box::new(col("a")), Box::new(col("b"))), col("c"))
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
            Box::new(int(3))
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
    let result = path_expr("a[*]");
    assert!(result.is_ok());
    let (_, pe) = result.unwrap();
    assert_eq!(pe.path_segments.len(), 2);
    assert_eq!(pe.path_segments[0], ast::PathSegment::AttrName("a".to_string()));
    assert_eq!(pe.path_segments[1], ast::PathSegment::Wildcard);
}

#[test]
fn test_wildcard_attr_path() {
    let result = path_expr("a.*");
    assert!(result.is_ok());
    let (_, pe) = result.unwrap();
    assert_eq!(pe.path_segments.len(), 2);
    assert_eq!(pe.path_segments[0], ast::PathSegment::AttrName("a".to_string()));
    assert_eq!(pe.path_segments[1], ast::PathSegment::WildcardAttr);
}

#[test]
fn test_wildcard_array_path_nested() {
    let result = path_expr("a.b[*].c");
    assert!(result.is_ok());
    let (_, pe) = result.unwrap();
    assert_eq!(pe.path_segments.len(), 4);
    assert_eq!(pe.path_segments[0], ast::PathSegment::AttrName("a".to_string()));
    assert_eq!(pe.path_segments[1], ast::PathSegment::AttrName("b".to_string()));
    assert_eq!(pe.path_segments[2], ast::PathSegment::Wildcard);
    assert_eq!(pe.path_segments[3], ast::PathSegment::AttrName("c".to_string()));
}

#[test]
fn test_wildcard_attr_path_nested() {
    let result = path_expr("a.b.*");
    assert!(result.is_ok());
    let (_, pe) = result.unwrap();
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
    let result = select_query("SELECT a FROM it WHERE a = 1");
    assert!(result.is_ok());
}

#[test]
fn test_string_literal_case_preserved() {
    let result = select_query("select a from it where a = \"Alice\"");
    match result {
        Ok((_, stmt)) => {
            if let Some(where_expr) = stmt.where_expr_opt {
                match where_expr.expr {
                    ast::Expression::BinaryOperator(_, _, right) => match *right {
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
    let result = select_query("SELECT a FROM it WHERE a = 1 AND b = 2");
    assert!(
        result.is_ok(),
        "Uppercase AND should parse successfully, got: {:?}",
        result
    );
    let result = select_query("SELECT a FROM it WHERE a = 1 OR b = 2");
    assert!(
        result.is_ok(),
        "Uppercase OR should parse successfully, got: {:?}",
        result
    );
}

#[test]
fn test_null_literal() {
    let result = expression("null");
    assert!(result.is_ok(), "null literal should parse, got: {:?}", result);
    let (_, expr) = result.unwrap();
    assert_eq!(expr, ast::Expression::Value(ast::Value::Null));
}

#[test]
fn test_null_literal_uppercase() {
    let result = expression("NULL");
    assert!(result.is_ok(), "NULL literal should parse, got: {:?}", result);
    let (_, expr) = result.unwrap();
    assert_eq!(expr, ast::Expression::Value(ast::Value::Null));
}

#[test]
fn test_missing_literal() {
    let result = expression("missing");
    assert!(result.is_ok(), "missing literal should parse, got: {:?}", result);
    let (_, expr) = result.unwrap();
    assert_eq!(expr, ast::Expression::Value(ast::Value::Missing));
}

#[test]
fn test_is_null_parsing() {
    let result = select_query("select a from it where a is null");
    assert!(result.is_ok(), "IS NULL should parse, got: {:?}", result);

    let result = select_query("select a from it where a IS NULL");
    assert!(result.is_ok(), "IS NULL uppercase should parse, got: {:?}", result);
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
    let result = select_query("select a from it where a is not null");
    assert!(result.is_ok(), "IS NOT NULL should parse, got: {:?}", result);
}

#[test]
fn test_is_missing_parsing() {
    let result = select_query("select a from it where a is missing");
    assert!(result.is_ok(), "IS MISSING should parse, got: {:?}", result);
}

#[test]
fn test_is_not_missing_parsing() {
    let result = select_query("select a from it where a is not missing");
    assert!(result.is_ok(), "IS NOT MISSING should parse, got: {:?}", result);
}

#[test]
fn test_is_null_expression_structure() {
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let expected = ast::Expression::IsNull(Box::new(ast::Expression::Column(path_expr_a)));
    let result = expression("a is null");
    assert!(result.is_ok(), "a is null should parse, got: {:?}", result);
    let (_, expr) = result.unwrap();
    assert_eq!(expr, expected);
}

#[test]
fn test_is_not_null_expression_structure() {
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let expected = ast::Expression::IsNotNull(Box::new(ast::Expression::Column(path_expr_a)));
    let result = expression("a is not null");
    assert!(result.is_ok(), "a is not null should parse, got: {:?}", result);
    let (_, expr) = result.unwrap();
    assert_eq!(expr, expected);
}

#[test]
fn test_is_missing_expression_structure() {
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let expected = ast::Expression::IsMissing(Box::new(ast::Expression::Column(path_expr_a)));
    let result = expression("a is missing");
    assert!(result.is_ok(), "a is missing should parse, got: {:?}", result);
    let (_, expr) = result.unwrap();
    assert_eq!(expr, expected);
}

#[test]
fn test_is_not_missing_expression_structure() {
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let expected = ast::Expression::IsNotMissing(Box::new(ast::Expression::Column(path_expr_a)));
    let result = expression("a is not missing");
    assert!(result.is_ok(), "a is not missing should parse, got: {:?}", result);
    let (_, expr) = result.unwrap();
    assert_eq!(expr, expected);
}

#[test]
fn test_string_concat_parsing() {
    let result = expression("a || b");
    assert!(result.is_ok(), "|| should parse, got: {:?}", result);
    let (_, expr) = result.unwrap();
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let path_expr_b = PathExpr::new(vec![PathSegment::AttrName("b".to_string())]);
    let expected = ast::Expression::BinaryOperator(
        ast::BinaryOperator::Concat,
        Box::new(ast::Expression::Column(path_expr_a)),
        Box::new(ast::Expression::Column(path_expr_b)),
    );
    assert_eq!(expr, expected);
}

#[test]
fn test_string_concat_chained() {
    let result = expression("a || b || c");
    assert!(result.is_ok(), "chained || should parse, got: {:?}", result);
    let (_, expr) = result.unwrap();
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
        )),
        Box::new(ast::Expression::Column(path_expr_c)),
    );
    assert_eq!(expr, expected);
}

#[test]
fn test_like_parsing() {
    let result = select_query("select a from it where a like \"%foo%\"");
    assert!(result.is_ok(), "LIKE should parse, got: {:?}", result);
}

#[test]
fn test_not_like_parsing() {
    let result = select_query("select a from it where a not like \"%foo%\"");
    assert!(result.is_ok(), "NOT LIKE should parse, got: {:?}", result);
}

#[test]
fn test_like_expression_structure() {
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let expected = ast::Expression::Like(
        Box::new(ast::Expression::Column(path_expr_a)),
        Box::new(ast::Expression::Value(ast::Value::StringLiteral("%foo%".to_string()))),
    );
    let result = expression("a like \"%foo%\"");
    assert!(result.is_ok(), "a like should parse, got: {:?}", result);
    let (_, expr) = result.unwrap();
    assert_eq!(expr, expected);
}

#[test]
fn test_not_like_expression_structure() {
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let expected = ast::Expression::NotLike(
        Box::new(ast::Expression::Column(path_expr_a)),
        Box::new(ast::Expression::Value(ast::Value::StringLiteral("%foo%".to_string()))),
    );
    let result = expression("a not like \"%foo%\"");
    assert!(result.is_ok(), "a not like should parse, got: {:?}", result);
    let (_, expr) = result.unwrap();
    assert_eq!(expr, expected);
}

#[test]
fn test_like_case_insensitive_keyword() {
    let result = select_query("select a from it where a LIKE \"%foo%\"");
    assert!(result.is_ok(), "LIKE uppercase should parse, got: {:?}", result);
    let result = select_query("select a from it where a NOT LIKE \"%foo%\"");
    assert!(result.is_ok(), "NOT LIKE uppercase should parse, got: {:?}", result);
}

#[test]
fn test_like_with_and() {
    // LIKE should work with AND/OR
    let result = select_query("select a from it where a like \"%foo%\" and b = 1");
    assert!(result.is_ok(), "LIKE with AND should parse, got: {:?}", result);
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
    let result = select_query("select a from it where a between 1 and 10");
    assert!(result.is_ok(), "BETWEEN should parse, got: {:?}", result);
}

#[test]
fn test_not_between_parsing() {
    let result = select_query("select a from it where a not between 1 and 10");
    assert!(result.is_ok(), "NOT BETWEEN should parse, got: {:?}", result);
}

#[test]
fn test_between_case_insensitive() {
    let result = select_query("SELECT a FROM it WHERE a BETWEEN 1 AND 10");
    assert!(result.is_ok(), "BETWEEN uppercase should parse, got: {:?}", result);
}

#[test]
fn test_between_expression_structure() {
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let expected = ast::Expression::Between(
        Box::new(ast::Expression::Column(path_expr_a)),
        Box::new(ast::Expression::Value(ast::Value::Integral(1))),
        Box::new(ast::Expression::Value(ast::Value::Integral(10))),
    );
    let result = expression("a between 1 and 10");
    assert!(result.is_ok(), "a between 1 and 10 should parse, got: {:?}", result);
    let (_, expr) = result.unwrap();
    assert_eq!(expr, expected);
}

#[test]
fn test_not_between_expression_structure() {
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let expected = ast::Expression::NotBetween(
        Box::new(ast::Expression::Column(path_expr_a)),
        Box::new(ast::Expression::Value(ast::Value::Integral(1))),
        Box::new(ast::Expression::Value(ast::Value::Integral(10))),
    );
    let result = expression("a not between 1 and 10");
    assert!(result.is_ok(), "a not between 1 and 10 should parse, got: {:?}", result);
    let (_, expr) = result.unwrap();
    assert_eq!(expr, expected);
}

#[test]
fn test_between_with_logical_and() {
    // The AND inside BETWEEN should not be consumed as a logical AND
    let result = select_query("select a from it where a between 1 and 10 and b = 1");
    assert!(
        result.is_ok(),
        "BETWEEN with trailing AND should parse, got: {:?}",
        result
    );
}

#[test]
fn test_in_parsing() {
    let result = select_query("select a from it where a in (1, 2, 3)");
    assert!(result.is_ok(), "IN should parse, got: {:?}", result);
}

#[test]
fn test_not_in_parsing() {
    let result = select_query("select a from it where a not in (1, 2, 3)");
    assert!(result.is_ok(), "NOT IN should parse, got: {:?}", result);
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
    let result = expression("a in (1, 2, 3)");
    assert!(result.is_ok(), "a in (1, 2, 3) should parse, got: {:?}", result);
    let (_, expr) = result.unwrap();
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
    let result = expression("a not in (1, 2, 3)");
    assert!(result.is_ok(), "a not in (1, 2, 3) should parse, got: {:?}", result);
    let (_, expr) = result.unwrap();
    assert_eq!(expr, expected);
}

#[test]
fn test_in_case_insensitive() {
    let result = select_query("select a from it where a IN (1, 2)");
    assert!(result.is_ok(), "IN uppercase should parse, got: {:?}", result);
    let result = select_query("select a from it where a NOT IN (1, 2)");
    assert!(result.is_ok(), "NOT IN uppercase should parse, got: {:?}", result);
}

#[test]
fn test_in_with_and() {
    let result = select_query("select a from it where a in (1, 2, 3) and b = 1");
    assert!(result.is_ok(), "IN with AND should parse, got: {:?}", result);
}

#[test]
fn test_coalesce_parsing() {
    // coalesce parses as a FuncCall through the existing func_call parser
    let result = expression("coalesce(a, b)");
    assert!(result.is_ok(), "coalesce(a, b) should parse, got: {:?}", result);
    let (_, expr) = result.unwrap();
    match expr {
        ast::Expression::FuncCall(name, args, _) => {
            assert_eq!(name, "coalesce");
            assert_eq!(args.len(), 2);
        }
        other => panic!("Expected FuncCall, got {:?}", other),
    }
}

#[test]
fn test_coalesce_three_args_parsing() {
    let result = expression("coalesce(a, b, c)");
    assert!(result.is_ok(), "coalesce(a, b, c) should parse, got: {:?}", result);
    let (_, expr) = result.unwrap();
    match expr {
        ast::Expression::FuncCall(name, args, _) => {
            assert_eq!(name, "coalesce");
            assert_eq!(args.len(), 3);
        }
        other => panic!("Expected FuncCall, got {:?}", other),
    }
}

#[test]
fn test_nullif_parsing() {
    let result = expression("nullif(a, b)");
    assert!(result.is_ok(), "nullif(a, b) should parse, got: {:?}", result);
    let (_, expr) = result.unwrap();
    match expr {
        ast::Expression::FuncCall(name, args, _) => {
            assert_eq!(name, "nullif");
            assert_eq!(args.len(), 2);
        }
        other => panic!("Expected FuncCall, got {:?}", other),
    }
}

#[test]
fn test_coalesce_in_select() {
    let result = select_query("select coalesce(a, b) from it");
    assert!(result.is_ok(), "COALESCE in SELECT should parse, got: {:?}", result);
}

#[test]
fn test_nullif_in_select() {
    let result = select_query("select nullif(a, b) from it");
    assert!(result.is_ok(), "NULLIF in SELECT should parse, got: {:?}", result);
}

#[test]
fn test_coalesce_in_where() {
    let result = select_query("select a from it where coalesce(a, 0) > 1");
    assert!(result.is_ok(), "COALESCE in WHERE should parse, got: {:?}", result);
}

#[test]
fn test_nullif_in_where() {
    let result = select_query("select a from it where nullif(a, 0) > 1");
    assert!(result.is_ok(), "NULLIF in WHERE should parse, got: {:?}", result);
}

#[test]
fn test_cast_parsing() {
    let result = expression("cast(a as int)");
    assert!(result.is_ok(), "cast(a as int) should parse, got: {:?}", result);
    let (_, expr) = result.unwrap();
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let expected = ast::Expression::Cast(Box::new(ast::Expression::Column(path_expr_a)), ast::CastType::Int);
    assert_eq!(expr, expected);
}

#[test]
fn test_cast_parsing_uppercase() {
    let result = expression("CAST(a AS VARCHAR)");
    assert!(result.is_ok(), "CAST(a AS VARCHAR) should parse, got: {:?}", result);
    let (_, expr) = result.unwrap();
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let expected = ast::Expression::Cast(Box::new(ast::Expression::Column(path_expr_a)), ast::CastType::Varchar);
    assert_eq!(expr, expected);
}

#[test]
fn test_cast_float_type() {
    let result = expression("cast(a as float)");
    assert!(result.is_ok(), "cast(a as float) should parse, got: {:?}", result);
    let (_, expr) = result.unwrap();
    match expr {
        ast::Expression::Cast(_, ast::CastType::Float) => {}
        other => panic!("Expected Cast with Float, got {:?}", other),
    }
}

#[test]
fn test_cast_boolean_type() {
    let result = expression("cast(a as boolean)");
    assert!(result.is_ok(), "cast(a as boolean) should parse, got: {:?}", result);
    let (_, expr) = result.unwrap();
    match expr {
        ast::Expression::Cast(_, ast::CastType::Boolean) => {}
        other => panic!("Expected Cast with Boolean, got {:?}", other),
    }
}

#[test]
fn test_cast_bool_alias() {
    let result = expression("cast(a as bool)");
    assert!(result.is_ok(), "cast(a as bool) should parse, got: {:?}", result);
    let (_, expr) = result.unwrap();
    match expr {
        ast::Expression::Cast(_, ast::CastType::Boolean) => {}
        other => panic!("Expected Cast with Boolean, got {:?}", other),
    }
}

#[test]
fn test_cast_integer_alias() {
    let result = expression("cast(a as integer)");
    assert!(result.is_ok(), "cast(a as integer) should parse, got: {:?}", result);
    let (_, expr) = result.unwrap();
    match expr {
        ast::Expression::Cast(_, ast::CastType::Int) => {}
        other => panic!("Expected Cast with Int, got {:?}", other),
    }
}

#[test]
fn test_cast_string_alias() {
    let result = expression("cast(a as string)");
    assert!(result.is_ok(), "cast(a as string) should parse, got: {:?}", result);
    let (_, expr) = result.unwrap();
    match expr {
        ast::Expression::Cast(_, ast::CastType::Varchar) => {}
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
            ast::Expression::Cast(column(inner), ast::CastType::Timestamp),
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
    let result = select_query("select cast(a as int) from it");
    assert!(result.is_ok(), "CAST in SELECT should parse, got: {:?}", result);
}

#[test]
fn test_cast_in_where() {
    let result = select_query("select a from it where cast(a as int) > 1");
    assert!(result.is_ok(), "CAST in WHERE should parse, got: {:?}", result);
}

#[test]
fn test_cast_with_expression() {
    let result = expression("cast(a + b as varchar)");
    assert!(result.is_ok(), "cast(a + b as varchar) should parse, got: {:?}", result);
}

#[test]
fn test_cross_join_parsing() {
    let result = select_query("select a.x, b.y from it as a cross join it as b");
    assert!(result.is_ok(), "CROSS JOIN should parse, got: {:?}", result);
    let (_, stmt) = result.unwrap();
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
    let result = select_query("select a.x from it as a CROSS JOIN it as b");
    assert!(result.is_ok(), "CROSS JOIN (uppercase) should parse, got: {:?}", result);
    let (_, stmt) = result.unwrap();
    match &stmt.from_clause {
        FromClause::Tables(refs) => assert_eq!(refs.len(), 2),
        other => panic!("Expected FromClause::Tables, got: {:?}", other),
    }
}

#[test]
fn test_cross_join_and_comma_both_work() {
    // Comma-separated FROM items (implicit cross join)
    let result1 = select_query("select a.x from it as a, it as b");
    assert!(result1.is_ok(), "Comma-separated FROM should parse, got: {:?}", result1);
    let (_, stmt1) = result1.unwrap();
    match &stmt1.from_clause {
        FromClause::Tables(refs) => assert_eq!(refs.len(), 2),
        other => panic!("Expected FromClause::Tables, got: {:?}", other),
    }

    // Explicit CROSS JOIN
    let result2 = select_query("select a.x from it as a cross join it as b");
    assert!(result2.is_ok(), "CROSS JOIN should parse, got: {:?}", result2);
    let (_, stmt2) = result2.unwrap();
    match &stmt2.from_clause {
        FromClause::Tables(refs) => assert_eq!(refs.len(), 2),
        other => panic!("Expected FromClause::Tables, got: {:?}", other),
    }
}

#[test]
fn test_cross_join_with_where() {
    let result = select_query("select a.x, b.y from it as a cross join it as b where a.x = b.y");
    assert!(result.is_ok(), "CROSS JOIN with WHERE should parse, got: {:?}", result);
}

#[test]
fn test_cross_join_three_way() {
    let result = select_query("select * from it as a cross join it as b cross join it as c");
    assert!(result.is_ok(), "Three-way CROSS JOIN should parse, got: {:?}", result);
    let (_, stmt) = result.unwrap();
    match &stmt.from_clause {
        FromClause::Tables(refs) => assert_eq!(refs.len(), 3),
        other => panic!("Expected FromClause::Tables, got: {:?}", other),
    }
}

#[test]
fn test_left_join_parsing() {
    let result = select_query("select a.x, b.x from it as a left join it as b on a.x = b.x");
    assert!(result.is_ok(), "LEFT JOIN should parse, got: {:?}", result);
    let (_, stmt) = result.unwrap();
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
    let result = select_query("select a.x, b.x from it as a left outer join it as b on a.x = b.x");
    assert!(result.is_ok(), "LEFT OUTER JOIN should parse, got: {:?}", result);
    let (_, stmt) = result.unwrap();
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
    let result = select_query("select a from it where a = (select max(a) from it)");
    assert!(result.is_ok(), "Subquery in WHERE should parse, got: {:?}", result);
}

#[test]
fn test_subquery_in_select() {
    let result = select_query("select a, (select count(*) from it) as total from it");
    assert!(result.is_ok(), "Subquery in SELECT should parse, got: {:?}", result);
}

#[test]
fn test_union_parsing() {
    let result = query("select a from it union select b from it");
    assert!(result.is_ok(), "UNION should parse, got: {:?}", result);
}

#[test]
fn test_union_all_parsing() {
    let result = query("select a from it union all select b from it");
    assert!(result.is_ok(), "UNION ALL should parse, got: {:?}", result);
}

#[test]
fn test_intersect_parsing() {
    let result = query("select a from it intersect select b from it");
    assert!(result.is_ok(), "INTERSECT should parse, got: {:?}", result);
}

#[test]
fn test_except_parsing() {
    let result = query("select a from it except select b from it");
    assert!(result.is_ok(), "EXCEPT should parse, got: {:?}", result);
}

#[test]
fn test_parse_inner_join() {
    let input = "SELECT a.x, b.y FROM a INNER JOIN b ON a.id = b.id";
    let result = query(input);
    assert!(result.is_ok(), "INNER JOIN should parse, got: {:?}", result);
}

#[test]
fn test_parse_bare_join() {
    let input = "SELECT a.x, b.y FROM a JOIN b ON a.id = b.id";
    let result = query(input);
    assert!(result.is_ok(), "Bare JOIN should parse, got: {:?}", result);
}

#[test]
fn test_parse_right_join() {
    let input = "SELECT a.x, b.y FROM a RIGHT JOIN b ON a.id = b.id";
    let result = query(input);
    assert!(result.is_ok(), "RIGHT JOIN should parse, got: {:?}", result);
}

#[test]
fn test_parse_right_outer_join() {
    let input = "SELECT a.x, b.y FROM a RIGHT OUTER JOIN b ON a.id = b.id";
    let result = query(input);
    assert!(result.is_ok(), "RIGHT OUTER JOIN should parse, got: {:?}", result);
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
            ast::Expression::InSubquery(_, _)
        ));
    } else {
        panic!("expected Select");
    }

    let not_in_sub = query("SELECT k FROM a WHERE k NOT IN (SELECT k FROM b UNION SELECT k FROM c)").unwrap();
    assert_eq!(not_in_sub.0, "");
    if let ast::Query::Select(stmt) = not_in_sub.1 {
        assert!(matches!(
            stmt.where_expr_opt.unwrap().expr,
            ast::Expression::NotInSubquery(_, _)
        ));
    } else {
        panic!("expected Select");
    }

    let exists = query("SELECT k FROM a WHERE EXISTS (SELECT 1 FROM b) AND NOT EXISTS (SELECT k FROM c)").unwrap();
    assert_eq!(exists.0, "");
    if let ast::Query::Select(stmt) = exists.1 {
        match stmt.where_expr_opt.unwrap().expr {
            ast::Expression::BinaryOperator(ast::BinaryOperator::And, l, r) => {
                assert!(matches!(*l, ast::Expression::Exists(_)));
                assert!(matches!(
                    *r,
                    ast::Expression::UnaryOperator(ast::UnaryOperator::Not, inner)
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
}
