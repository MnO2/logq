use super::*;
use crate::common::position::Position;
use crate::syntax::ast::{FromClause, PathSegment, SelectClause};
use std::sync::Arc;

#[test]
fn test_parse_logic_expression() {
    let before = ast::Expression::BinaryOperator(
        ast::BinaryOperator::And,
        Box::new(ast::Expression::Value(ast::Value::Boolean(true))),
        Box::new(ast::Expression::Value(ast::Value::Boolean(false))),
        Position::UNKNOWN,
    );

    let parsing_context = ParsingContext {
        data_sources: vec![(
            "a".to_string(),
            common::DataSource::Stdin("jsonl".to_string(), "a".to_string()),
        )]
        .into_iter()
        .collect(),
        registry: Arc::new(crate::functions::register_all().unwrap()),
        query_aliases: Default::default(),
    };
    let expected = Box::new(types::Expression::Logic(Box::new(types::Formula::InfixOperator(
        types::LogicInfixOp::And,
        Box::new(types::Formula::Constant(true)),
        Box::new(types::Formula::Constant(false)),
    ))));

    let ans = parse_logic_expression(&parsing_context, &before).unwrap();
    assert_eq!(expected, ans);

    let before = ast::Expression::UnaryOperator(
        ast::UnaryOperator::Not,
        Box::new(ast::Expression::Value(ast::Value::Boolean(false))),
        Position::UNKNOWN,
    );

    let expected = Box::new(types::Expression::Logic(Box::new(types::Formula::PrefixOperator(
        types::LogicPrefixOp::Not,
        Box::new(types::Formula::Constant(false)),
    ))));

    let parsing_context = ParsingContext {
        data_sources: vec![(
            "a".to_string(),
            common::DataSource::Stdin("jsonl".to_string(), "a".to_string()),
        )]
        .into_iter()
        .collect(),
        registry: Arc::new(crate::functions::register_all().unwrap()),
        query_aliases: Default::default(),
    };
    let ans = parse_logic_expression(&parsing_context, &before).unwrap();
    assert_eq!(expected, ans);
}

#[test]
fn test_parse_value_expression() {
    let before = ast::Expression::BinaryOperator(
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

    let expected = Box::new(types::Expression::Function(
        "Plus".to_string(),
        vec![
            types::Named::Expression(
                types::Expression::Function(
                    "Plus".to_string(),
                    vec![
                        types::Named::Expression(types::Expression::Constant(common::Value::Int(1)), None),
                        types::Named::Expression(types::Expression::Constant(common::Value::Int(2)), None),
                    ],
                    Position::UNKNOWN,
                ),
                None,
            ),
            types::Named::Expression(types::Expression::Constant(common::Value::Int(3)), None),
        ],
        Position::UNKNOWN,
    ));

    let parsing_context = ParsingContext {
        data_sources: vec![(
            "a".to_string(),
            common::DataSource::Stdin("jsonl".to_string(), "a".to_string()),
        )]
        .into_iter()
        .collect(),
        registry: Arc::new(crate::functions::register_all().unwrap()),
        query_aliases: Default::default(),
    };
    let ans = parse_value_expression(&parsing_context, &before).unwrap();
    assert_eq!(expected, ans);
}

#[test]
fn test_parse_aggregate() {
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);

    let before = ast::SelectExpression::Expression(
        Box::new(ast::Expression::FuncCall(
            "avg".to_string(),
            vec![ast::SelectExpression::Expression(
                Box::new(ast::Expression::Column(path_expr_a.clone())),
                None,
            )],
            None,
            Position::UNKNOWN,
        )),
        None,
    );

    let named = types::Named::Expression(types::Expression::Variable(path_expr_a.clone()), Some("a".to_string()));
    let expected = types::NamedAggregate::new(types::Aggregate::Avg(named), None);

    let parsing_context = ParsingContext {
        data_sources: vec![(
            "a".to_string(),
            common::DataSource::Stdin("jsonl".to_string(), "a".to_string()),
        )]
        .into_iter()
        .collect(),
        registry: Arc::new(crate::functions::register_all().unwrap()),
        query_aliases: Default::default(),
    };
    let ans = parse_aggregate(&parsing_context, &before).unwrap();
    assert_eq!(expected, ans);
}

#[test]
fn test_parse_condition() {
    let path_expr = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let before = ast::Expression::BinaryOperator(
        ast::BinaryOperator::Equal,
        Box::new(ast::Expression::Column(path_expr.clone())),
        Box::new(ast::Expression::Value(ast::Value::Integral(1))),
        Position::UNKNOWN,
    );

    let expected = Box::new(types::Formula::Predicate(
        types::Relation::Equal,
        Box::new(types::Expression::Variable(path_expr.clone())),
        Box::new(types::Expression::Constant(common::Value::Int(1))),
        Position::UNKNOWN,
    ));

    let parsing_context = ParsingContext {
        data_sources: vec![(
            "a".to_string(),
            common::DataSource::Stdin("jsonl".to_string(), "a".to_string()),
        )]
        .into_iter()
        .collect(),
        registry: Arc::new(crate::functions::register_all().unwrap()),
        query_aliases: Default::default(),
    };
    let ans = parse_condition(&parsing_context, &before).unwrap();
    assert_eq!(expected, ans);
}

#[test]
fn test_parse_query_with_simple_select_where_with_bindings() {
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let path_expr_b = PathExpr::new(vec![PathSegment::AttrName("b".to_string())]);

    let select_exprs = vec![
        ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_a.clone())), None),
        ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_b.clone())), None),
    ];

    let where_expr = ast::WhereExpression::new(ast::Expression::BinaryOperator(
        ast::BinaryOperator::Equal,
        Box::new(ast::Expression::Column(path_expr_a.clone())),
        Box::new(ast::Expression::Value(ast::Value::Integral(1))),
        Position::UNKNOWN,
    ));

    let path_expr = PathExpr::new(vec![
        PathSegment::AttrName("it".to_string()),
        PathSegment::AttrName("a".to_string()),
    ]);

    let table_reference = ast::TableReference::new(path_expr, Some("e".to_string()), None);
    let before = ast::SelectStatement::new(
        false,
        SelectClause::SelectExpressions(select_exprs),
        FromClause::Tables(vec![table_reference]),
        Some(where_expr),
        None,
        None,
        None,
        None,
    );

    let filtered_formula = Box::new(types::Formula::Predicate(
        types::Relation::Equal,
        Box::new(types::Expression::Variable(path_expr_a.clone())),
        Box::new(types::Expression::Constant(common::Value::Int(1))),
        Position::UNKNOWN,
    ));

    let path_expr = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);

    let bindings = vec![common::Binding {
        path_expr,
        name: "e".to_string(),
        idx_name: None,
        preserve_source: false,
        allow_bare_alias: true,
    }];

    let expected = types::Node::Map(
        vec![
            types::Named::Expression(types::Expression::Variable(path_expr_a.clone()), Some("a".to_string())),
            types::Named::Expression(types::Expression::Variable(path_expr_b.clone()), Some("b".to_string())),
        ],
        Box::new(types::Node::Filter(
            filtered_formula,
            Box::new(types::Node::DataSource(
                common::DataSource::Stdin("jsonl".to_string(), "it".to_string()),
                bindings,
            )),
        )),
    );

    let registry = Arc::new(crate::functions::register_all().unwrap());
    let data_sources: common::DataSourceRegistry = vec![(
        "it".to_string(),
        common::DataSource::Stdin("jsonl".to_string(), "it".to_string()),
    )]
    .into_iter()
    .collect();
    let ans = parse_query(before, data_sources, registry).unwrap();
    assert_eq!(expected, ans);
}

#[test]
fn test_parse_query_with_simple_select_where_no_from_clause_bindings() {
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let path_expr_b = PathExpr::new(vec![PathSegment::AttrName("b".to_string())]);

    let select_exprs = vec![
        ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_a.clone())), None),
        ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_b.clone())), None),
    ];

    let where_expr = ast::WhereExpression::new(ast::Expression::BinaryOperator(
        ast::BinaryOperator::Equal,
        Box::new(ast::Expression::Column(path_expr_a.clone())),
        Box::new(ast::Expression::Value(ast::Value::Integral(1))),
        Position::UNKNOWN,
    ));

    let path_expr = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
    let table_reference = ast::TableReference::new(path_expr, None, None);
    let before = ast::SelectStatement::new(
        false,
        SelectClause::SelectExpressions(select_exprs),
        FromClause::Tables(vec![table_reference]),
        Some(where_expr),
        None,
        None,
        None,
        None,
    );
    let filtered_formula = Box::new(types::Formula::Predicate(
        types::Relation::Equal,
        Box::new(types::Expression::Variable(path_expr_a.clone())),
        Box::new(types::Expression::Constant(common::Value::Int(1))),
        Position::UNKNOWN,
    ));

    let expected = types::Node::Map(
        vec![
            types::Named::Expression(types::Expression::Variable(path_expr_a.clone()), Some("a".to_string())),
            types::Named::Expression(types::Expression::Variable(path_expr_b.clone()), Some("b".to_string())),
        ],
        Box::new(types::Node::Filter(
            filtered_formula,
            Box::new(types::Node::DataSource(
                common::DataSource::Stdin("jsonl".to_string(), "it".to_string()),
                vec![],
            )),
        )),
    );

    let registry = Arc::new(crate::functions::register_all().unwrap());
    let data_sources: common::DataSourceRegistry = vec![(
        "it".to_string(),
        common::DataSource::Stdin("jsonl".to_string(), "it".to_string()),
    )]
    .into_iter()
    .collect();
    let ans = parse_query(before, data_sources, registry).unwrap();
    assert_eq!(expected, ans);
}

#[test]
fn test_parse_query_with_group_by() {
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let path_expr_b = PathExpr::new(vec![PathSegment::AttrName("b".to_string())]);
    let select_exprs = vec![
        ast::SelectExpression::Expression(
            Box::new(ast::Expression::FuncCall(
                "avg".to_string(),
                vec![ast::SelectExpression::Expression(
                    Box::new(ast::Expression::Column(path_expr_a.clone())),
                    None,
                )],
                None,
                Position::UNKNOWN,
            )),
            None,
        ),
        ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_b.clone())), None),
    ];

    let where_expr = ast::WhereExpression::new(ast::Expression::BinaryOperator(
        ast::BinaryOperator::Equal,
        Box::new(ast::Expression::Column(path_expr_a.clone())),
        Box::new(ast::Expression::Value(ast::Value::Integral(1))),
        Position::UNKNOWN,
    ));
    let group_by_ref = ast::GroupByReference::new(ast::Expression::Column(path_expr_b.clone()), None);
    let group_by_expr = ast::GroupByExpression::new(vec![group_by_ref], None);
    let path_expr = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
    let table_reference = ast::TableReference::new(path_expr, None, None);
    let before = ast::SelectStatement::new(
        false,
        SelectClause::SelectExpressions(select_exprs),
        FromClause::Tables(vec![table_reference]),
        Some(where_expr),
        Some(group_by_expr),
        None,
        None,
        None,
    );
    let filtered_formula = Box::new(types::Formula::Predicate(
        types::Relation::Equal,
        Box::new(types::Expression::Variable(path_expr_a.clone())),
        Box::new(types::Expression::Constant(common::Value::Int(1))),
        Position::UNKNOWN,
    ));

    let path_expr = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
    let _binding = common::Binding {
        path_expr,
        name: "e".to_string(),
        idx_name: None,
        preserve_source: false,
        allow_bare_alias: true,
    };

    let filter = types::Node::Map(
        vec![
            types::Named::Expression(types::Expression::Variable(path_expr_b.clone()), Some("b".to_string())),
            types::Named::Expression(types::Expression::Variable(path_expr_a.clone()), Some("a".to_string())),
        ],
        Box::new(types::Node::Filter(
            filtered_formula,
            Box::new(types::Node::DataSource(
                common::DataSource::Stdin("jsonl".to_string(), "it".to_string()),
                vec![],
            )),
        )),
    );

    let named_aggregates = vec![types::NamedAggregate::new(
        types::Aggregate::Avg(types::Named::Expression(
            types::Expression::Variable(path_expr_a),
            Some("a".to_string()),
        )),
        Some("_1".to_string()),
    )];

    let fields = vec![path_expr_b.clone()];
    let group_by = types::Node::GroupBy(fields, named_aggregates, Box::new(filter));
    let expected = types::Node::Map(
        vec![
            types::Named::Expression(
                types::Expression::Variable(PathExpr::new(vec![PathSegment::AttrName("_1".to_string())])),
                Some("_1".to_string()),
            ),
            types::Named::Expression(types::Expression::Variable(path_expr_b), Some("b".to_string())),
        ],
        Box::new(group_by),
    );

    let registry = Arc::new(crate::functions::register_all().unwrap());
    let data_sources: common::DataSourceRegistry = vec![(
        "it".to_string(),
        common::DataSource::Stdin("jsonl".to_string(), "it".to_string()),
    )]
    .into_iter()
    .collect();
    let ans = parse_query(before, data_sources, registry).unwrap();
    assert_eq!(expected, ans);
}

#[test]
fn test_parse_query_group_by_without_aggregate() {
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let path_expr_b = PathExpr::new(vec![PathSegment::AttrName("b".to_string())]);

    let select_exprs = vec![
        ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_a.clone())), None),
        ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_b.clone())), None),
    ];

    let where_expr = ast::WhereExpression::new(ast::Expression::BinaryOperator(
        ast::BinaryOperator::Equal,
        Box::new(ast::Expression::Column(path_expr_a.clone())),
        Box::new(ast::Expression::Value(ast::Value::Integral(1))),
        Position::UNKNOWN,
    ));

    let group_by_ref = ast::GroupByReference::new(ast::Expression::Column(path_expr_b.clone()), None);
    let group_by_expr = ast::GroupByExpression::new(vec![group_by_ref], None);
    let path_expr = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
    let table_reference = ast::TableReference::new(path_expr, None, None);
    let before = ast::SelectStatement::new(
        false,
        SelectClause::SelectExpressions(select_exprs),
        FromClause::Tables(vec![table_reference]),
        Some(where_expr),
        Some(group_by_expr),
        None,
        None,
        None,
    );
    let data_sources: common::DataSourceRegistry = vec![(
        "it".to_string(),
        common::DataSource::Stdin("jsonl".to_string(), "it".to_string()),
    )]
    .into_iter()
    .collect();
    let registry = Arc::new(crate::functions::register_all().unwrap());
    let ans = parse_query(before, data_sources, registry);
    let expected = Err(ParseError::GroupByFieldsMismatch);
    assert_eq!(expected, ans);
}

#[test]
fn test_parse_query_group_by_mismatch_fields() {
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let path_expr_b = PathExpr::new(vec![PathSegment::AttrName("b".to_string())]);
    let path_expr_c = PathExpr::new(vec![PathSegment::AttrName("c".to_string())]);

    let select_exprs = vec![
        ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_a.clone())), None),
        ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_b.clone())), None),
        ast::SelectExpression::Expression(
            Box::new(ast::Expression::FuncCall(
                "count".to_string(),
                vec![ast::SelectExpression::Expression(
                    Box::new(ast::Expression::Column(path_expr_c.clone())),
                    None,
                )],
                None,
                Position::UNKNOWN,
            )),
            None,
        ),
    ];

    let group_by_ref = ast::GroupByReference::new(ast::Expression::Column(path_expr_b.clone()), None);
    let group_by_expr = ast::GroupByExpression::new(vec![group_by_ref], None);
    let path_expr = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
    let table_reference = ast::TableReference::new(path_expr, None, None);
    let before = ast::SelectStatement::new(
        false,
        SelectClause::SelectExpressions(select_exprs),
        FromClause::Tables(vec![table_reference]),
        None,
        Some(group_by_expr),
        None,
        None,
        None,
    );
    let data_sources: common::DataSourceRegistry = vec![(
        "it".to_string(),
        common::DataSource::Stdin("jsonl".to_string(), "it".to_string()),
    )]
    .into_iter()
    .collect();
    let registry = Arc::new(crate::functions::register_all().unwrap());
    let ans = parse_query(before, data_sources, registry);
    let expected = Err(ParseError::GroupByFieldsMismatch);
    assert_eq!(expected, ans);
}

#[test]
fn test_parse_logic_func_call_in_boolean_context() {
    // WHERE upper(a) — a FuncCall used directly as the WHERE predicate
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let func_call = ast::Expression::FuncCall(
        "upper".to_string(),
        vec![ast::SelectExpression::Expression(
            Box::new(ast::Expression::Column(path_expr_a.clone())),
            None,
        )],
        None,
        Position::UNKNOWN,
    );

    let parsing_context = ParsingContext {
        data_sources: vec![(
            "it".to_string(),
            common::DataSource::Stdin("jsonl".to_string(), "it".to_string()),
        )]
        .into_iter()
        .collect(),
        registry: Arc::new(crate::functions::register_all().unwrap()),
        query_aliases: Default::default(),
    };
    let result = parse_logic(&parsing_context, &func_call);
    assert!(result.is_ok());

    let formula = result.unwrap();
    match *formula {
        types::Formula::ExpressionPredicate(ref expr) => match &**expr {
            types::Expression::Function(name, _, _) => {
                assert_eq!(name, "upper");
            }
            _ => panic!("Expected Function expression"),
        },
        _ => panic!("Expected ExpressionPredicate formula"),
    }
}

#[test]
fn test_parse_logic_column_in_boolean_context() {
    // WHERE active — a column reference used directly as boolean
    let path_expr = PathExpr::new(vec![PathSegment::AttrName("active".to_string())]);
    let column_expr = ast::Expression::Column(path_expr.clone());

    let parsing_context = ParsingContext {
        data_sources: vec![(
            "it".to_string(),
            common::DataSource::Stdin("jsonl".to_string(), "it".to_string()),
        )]
        .into_iter()
        .collect(),
        registry: Arc::new(crate::functions::register_all().unwrap()),
        query_aliases: Default::default(),
    };
    let result = parse_logic(&parsing_context, &column_expr);
    assert!(result.is_ok());

    let formula = result.unwrap();
    match *formula {
        types::Formula::ExpressionPredicate(ref expr) => match &**expr {
            types::Expression::Variable(p) => {
                assert_eq!(p, &path_expr);
            }
            _ => panic!("Expected Variable expression"),
        },
        _ => panic!("Expected ExpressionPredicate formula"),
    }
}

#[test]
fn test_parse_logic_case_when_in_boolean_context() {
    // WHERE CASE WHEN a = 1 THEN true ELSE false END
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let case_when = ast::Expression::CaseWhenExpression(ast::CaseWhenExpression {
        operand: None,
        branches: vec![(
            ast::Expression::BinaryOperator(
                ast::BinaryOperator::Equal,
                Box::new(ast::Expression::Column(path_expr_a.clone())),
                Box::new(ast::Expression::Value(ast::Value::Integral(1))),
                Position::UNKNOWN,
            ),
            ast::Expression::Value(ast::Value::Boolean(true)),
        )],
        else_expr: Some(Box::new(ast::Expression::Value(ast::Value::Boolean(false)))),
    });

    let parsing_context = ParsingContext {
        data_sources: vec![(
            "it".to_string(),
            common::DataSource::Stdin("jsonl".to_string(), "it".to_string()),
        )]
        .into_iter()
        .collect(),
        registry: Arc::new(crate::functions::register_all().unwrap()),
        query_aliases: Default::default(),
    };
    let result = parse_logic(&parsing_context, &case_when);
    assert!(result.is_ok());

    let formula = result.unwrap();
    match *formula {
        types::Formula::ExpressionPredicate(ref expr) => {
            match &**expr {
                types::Expression::Branch(_, _) => {
                    // Successfully parsed as Branch expression
                }
                _ => panic!("Expected Branch expression"),
            }
        }
        _ => panic!("Expected ExpressionPredicate formula"),
    }
}

#[test]
fn test_parse_condition_non_binary_expression() {
    // parse_condition with a non-BinaryOperator expression should produce ExpressionPredicate
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);
    let column_expr = ast::Expression::Column(path_expr_a.clone());

    let parsing_context = ParsingContext {
        data_sources: vec![(
            "it".to_string(),
            common::DataSource::Stdin("jsonl".to_string(), "it".to_string()),
        )]
        .into_iter()
        .collect(),
        registry: Arc::new(crate::functions::register_all().unwrap()),
        query_aliases: Default::default(),
    };
    let result = parse_condition(&parsing_context, &column_expr);
    assert!(result.is_ok());

    let formula = result.unwrap();
    match *formula {
        types::Formula::ExpressionPredicate(ref expr) => match &**expr {
            types::Expression::Variable(p) => {
                assert_eq!(p, &path_expr_a);
            }
            _ => panic!("Expected Variable expression"),
        },
        _ => panic!("Expected ExpressionPredicate formula"),
    }
}

#[test]
fn test_parse_query_select_value_expression() {
    // SELECT VALUE a FROM it WHERE a = 1
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);

    let where_expr = ast::WhereExpression::new(ast::Expression::BinaryOperator(
        ast::BinaryOperator::Equal,
        Box::new(ast::Expression::Column(path_expr_a.clone())),
        Box::new(ast::Expression::Value(ast::Value::Integral(1))),
        Position::UNKNOWN,
    ));

    let path_expr = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
    let table_reference = ast::TableReference::new(path_expr, None, None);
    let before = ast::SelectStatement::new(
        false,
        SelectClause::ValueConstructor(ast::ValueConstructor::Expression(ast::Expression::Column(
            path_expr_a.clone(),
        ))),
        FromClause::Tables(vec![table_reference]),
        Some(where_expr),
        None,
        None,
        None,
        None,
    );

    let filtered_formula = Box::new(types::Formula::Predicate(
        types::Relation::Equal,
        Box::new(types::Expression::Variable(path_expr_a.clone())),
        Box::new(types::Expression::Constant(common::Value::Int(1))),
        Position::UNKNOWN,
    ));

    // SELECT VALUE a should produce Map(Filter(DataSource))
    let expected = types::Node::Map(
        vec![types::Named::Expression(
            types::Expression::Variable(path_expr_a.clone()),
            Some("a".to_string()),
        )],
        Box::new(types::Node::Filter(
            filtered_formula,
            Box::new(types::Node::DataSource(
                common::DataSource::Stdin("jsonl".to_string(), "it".to_string()),
                vec![],
            )),
        )),
    );

    let registry = Arc::new(crate::functions::register_all().unwrap());
    let data_sources: common::DataSourceRegistry = vec![(
        "it".to_string(),
        common::DataSource::Stdin("jsonl".to_string(), "it".to_string()),
    )]
    .into_iter()
    .collect();
    let ans = parse_query(before, data_sources, registry).unwrap();
    assert_eq!(expected, ans);
}

#[test]
fn test_parse_query_select_value_literal() {
    // SELECT VALUE 42 FROM it
    let path_expr = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
    let table_reference = ast::TableReference::new(path_expr, None, None);
    let before = ast::SelectStatement::new(
        false,
        SelectClause::ValueConstructor(ast::ValueConstructor::Expression(ast::Expression::Value(
            ast::Value::Integral(42),
        ))),
        FromClause::Tables(vec![table_reference]),
        None,
        None,
        None,
        None,
        None,
    );
    // Literal expression should get _value as the name
    let expected = types::Node::Map(
        vec![types::Named::Expression(
            types::Expression::Constant(common::Value::Int(42)),
            Some("_value".to_string()),
        )],
        Box::new(types::Node::DataSource(
            common::DataSource::Stdin("jsonl".to_string(), "it".to_string()),
            vec![],
        )),
    );

    let registry = Arc::new(crate::functions::register_all().unwrap());
    let data_sources: common::DataSourceRegistry = vec![(
        "it".to_string(),
        common::DataSource::Stdin("jsonl".to_string(), "it".to_string()),
    )]
    .into_iter()
    .collect();
    let ans = parse_query(before, data_sources, registry).unwrap();
    assert_eq!(expected, ans);
}

#[test]
fn test_parse_query_cross_join_produces_cross_join_node() {
    let path_expr_ax = PathExpr::new(vec![
        PathSegment::AttrName("a".to_string()),
        PathSegment::AttrName("x".to_string()),
    ]);

    let select_exprs = vec![ast::SelectExpression::Expression(
        Box::new(ast::Expression::Column(path_expr_ax.clone())),
        None,
    )];

    let path_expr_it = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
    let table_ref_a = ast::TableReference::new(path_expr_it.clone(), Some("a".to_string()), None);
    let table_ref_b = ast::TableReference::new(path_expr_it.clone(), Some("b".to_string()), None);

    let stmt = ast::SelectStatement::new(
        false,
        SelectClause::SelectExpressions(select_exprs),
        FromClause::Tables(vec![table_ref_a, table_ref_b]),
        None,
        None,
        None,
        None,
        None,
    );
    let data_source = common::DataSource::File(
        std::path::PathBuf::from("/tmp/test.jsonl"),
        "jsonl".to_string(),
        "it".to_string(),
    );
    let data_sources: common::DataSourceRegistry = vec![("it".to_string(), data_source.clone())].into_iter().collect();
    let registry = Arc::new(crate::functions::register_all().unwrap());

    let result = parse_query(stmt, data_sources, registry);
    assert!(result.is_ok(), "Cross join query should parse: {:?}", result);

    let node = result.unwrap();
    // The root should be Map -> CrossJoin(DataSource, DataSource)
    match node {
        types::Node::Map(_, source) => match *source {
            types::Node::CrossJoin(left, right) => {
                match *left {
                    types::Node::DataSource(ds, bindings) => {
                        assert_eq!(ds, data_source);
                        assert_eq!(bindings.len(), 1);
                        assert_eq!(bindings[0].name, "a");
                    }
                    other => panic!("Expected DataSource for left, got: {:?}", other),
                }
                match *right {
                    types::Node::DataSource(ds, bindings) => {
                        assert_eq!(ds, data_source);
                        assert_eq!(bindings.len(), 1);
                        assert_eq!(bindings[0].name, "b");
                    }
                    other => panic!("Expected DataSource for right, got: {:?}", other),
                }
            }
            other => panic!("Expected CrossJoin node, got: {:?}", other),
        },
        other => panic!("Expected Map node at root, got: {:?}", other),
    }
}

#[test]
fn test_parse_query_single_from_no_cross_join() {
    // A single table reference should NOT produce a CrossJoin node
    let path_expr_a = PathExpr::new(vec![PathSegment::AttrName("a".to_string())]);

    let select_exprs = vec![ast::SelectExpression::Expression(
        Box::new(ast::Expression::Column(path_expr_a.clone())),
        None,
    )];

    let path_expr_it = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
    let table_ref = ast::TableReference::new(path_expr_it, None, None);

    let stmt = ast::SelectStatement::new(
        false,
        SelectClause::SelectExpressions(select_exprs),
        FromClause::Tables(vec![table_ref]),
        None,
        None,
        None,
        None,
        None,
    );
    let data_sources: common::DataSourceRegistry = vec![(
        "it".to_string(),
        common::DataSource::Stdin("jsonl".to_string(), "it".to_string()),
    )]
    .into_iter()
    .collect();
    let registry = Arc::new(crate::functions::register_all().unwrap());

    let result = parse_query(stmt, data_sources, registry);
    assert!(result.is_ok());

    let node = result.unwrap();
    match node {
        types::Node::Map(_, source) => match *source {
            types::Node::DataSource(_, _) => {
                // Good - single table reference goes straight to DataSource
            }
            other => panic!("Expected DataSource node for single FROM, got: {:?}", other),
        },
        other => panic!("Expected Map node at root, got: {:?}", other),
    }
}

#[test]
fn test_parse_query_left_join_with_equi_predicate_produces_hash_join() {
    let path_expr_ax = PathExpr::new(vec![
        PathSegment::AttrName("a".to_string()),
        PathSegment::AttrName("x".to_string()),
    ]);
    let path_expr_bx = PathExpr::new(vec![
        PathSegment::AttrName("b".to_string()),
        PathSegment::AttrName("x".to_string()),
    ]);

    let select_exprs = vec![
        ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_ax.clone())), None),
        ast::SelectExpression::Expression(Box::new(ast::Expression::Column(path_expr_bx.clone())), None),
    ];

    let path_expr_it = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
    let table_ref_a = ast::TableReference::new(path_expr_it.clone(), Some("a".to_string()), None);
    let table_ref_b = ast::TableReference::new(path_expr_it.clone(), Some("b".to_string()), None);

    let on_condition = ast::Expression::BinaryOperator(
        ast::BinaryOperator::Equal,
        Box::new(ast::Expression::Column(path_expr_ax.clone())),
        Box::new(ast::Expression::Column(path_expr_bx.clone())),
        Position::UNKNOWN,
    );

    let from_clause = FromClause::Join {
        left: Box::new(FromClause::Tables(vec![table_ref_a])),
        right: table_ref_b,
        join_type: ast::JoinType::Left,
        condition: Some(on_condition),
        using_columns: Vec::new(),
    };

    let stmt = ast::SelectStatement::new(
        false,
        SelectClause::SelectExpressions(select_exprs),
        from_clause,
        None,
        None,
        None,
        None,
        None,
    );
    let data_source = common::DataSource::File(
        std::path::PathBuf::from("/tmp/test.jsonl"),
        "jsonl".to_string(),
        "it".to_string(),
    );
    let data_sources: common::DataSourceRegistry = vec![("it".to_string(), data_source.clone())].into_iter().collect();
    let registry = Arc::new(crate::functions::register_all().unwrap());

    let result = parse_query(stmt, data_sources, registry);
    assert!(result.is_ok(), "Left join query should parse: {:?}", result);

    let node = result.unwrap();
    // The root should be Map -> HashJoin(DataSource, DataSource, equi_keys, Left)
    match node {
        types::Node::Map(_, source) => match *source {
            types::Node::HashJoin {
                left,
                right,
                equi_keys,
                residual,
                join_type,
            } => {
                assert_eq!(join_type, types::LogicalJoinType::Left);
                assert_eq!(equi_keys.len(), 1);
                assert_eq!(equi_keys[0].0, path_expr_ax);
                assert_eq!(equi_keys[0].1, path_expr_bx);
                assert!(residual.is_none());
                match *left {
                    types::Node::DataSource(ds, bindings) => {
                        assert_eq!(ds, data_source);
                        assert_eq!(bindings.len(), 1);
                        assert_eq!(bindings[0].name, "a");
                    }
                    other => panic!("Expected DataSource for left, got: {:?}", other),
                }
                match *right {
                    types::Node::DataSource(ds, bindings) => {
                        assert_eq!(ds, data_source);
                        assert_eq!(bindings.len(), 1);
                        assert_eq!(bindings[0].name, "b");
                    }
                    other => panic!("Expected DataSource for right, got: {:?}", other),
                }
            }
            other => panic!("Expected HashJoin node, got: {:?}", other),
        },
        other => panic!("Expected Map node at root, got: {:?}", other),
    }
}

#[test]
fn test_parse_query_left_join_non_equi_falls_back_to_left_join() {
    // A LEFT JOIN with a non-equi condition (e.g., a.x > b.x) should fall back to LeftJoin
    let path_expr_ax = PathExpr::new(vec![
        PathSegment::AttrName("a".to_string()),
        PathSegment::AttrName("x".to_string()),
    ]);
    let path_expr_bx = PathExpr::new(vec![
        PathSegment::AttrName("b".to_string()),
        PathSegment::AttrName("x".to_string()),
    ]);

    let select_exprs = vec![ast::SelectExpression::Expression(
        Box::new(ast::Expression::Column(path_expr_ax.clone())),
        None,
    )];

    let path_expr_it = PathExpr::new(vec![PathSegment::AttrName("it".to_string())]);
    let table_ref_a = ast::TableReference::new(path_expr_it.clone(), Some("a".to_string()), None);
    let table_ref_b = ast::TableReference::new(path_expr_it.clone(), Some("b".to_string()), None);

    let on_condition = ast::Expression::BinaryOperator(
        ast::BinaryOperator::MoreThan,
        Box::new(ast::Expression::Column(path_expr_ax.clone())),
        Box::new(ast::Expression::Column(path_expr_bx.clone())),
        Position::UNKNOWN,
    );

    let from_clause = FromClause::Join {
        left: Box::new(FromClause::Tables(vec![table_ref_a])),
        right: table_ref_b,
        join_type: ast::JoinType::Left,
        condition: Some(on_condition),
        using_columns: Vec::new(),
    };

    let stmt = ast::SelectStatement::new(
        false,
        SelectClause::SelectExpressions(select_exprs),
        from_clause,
        None,
        None,
        None,
        None,
        None,
    );
    let data_source = common::DataSource::File(
        std::path::PathBuf::from("/tmp/test.jsonl"),
        "jsonl".to_string(),
        "it".to_string(),
    );
    let data_sources: common::DataSourceRegistry = vec![("it".to_string(), data_source.clone())].into_iter().collect();
    let registry = Arc::new(crate::functions::register_all().unwrap());

    let result = parse_query(stmt, data_sources, registry);
    assert!(result.is_ok());

    let node = result.unwrap();
    match node {
        types::Node::Map(_, source) => match *source {
            types::Node::LeftJoin(_, _, _) => {
                // Good - non-equi predicate falls back to LeftJoin
            }
            other => panic!("Expected LeftJoin node for non-equi predicate, got: {:?}", other),
        },
        other => panic!("Expected Map node at root, got: {:?}", other),
    }
}

#[test]
fn test_equi_predicate_extraction_simple() {
    let expr = ast::Expression::BinaryOperator(
        ast::BinaryOperator::Equal,
        Box::new(ast::Expression::Column(ast::PathExpr::new(vec![
            ast::PathSegment::AttrName("a".to_string()),
            ast::PathSegment::AttrName("id".to_string()),
        ]))),
        Box::new(ast::Expression::Column(ast::PathExpr::new(vec![
            ast::PathSegment::AttrName("b".to_string()),
            ast::PathSegment::AttrName("id".to_string()),
        ]))),
        Position::UNKNOWN,
    );
    let left_aliases: HashSet<String> = vec!["a".to_string()].into_iter().collect();
    let (equi_keys, residual, needs_absent) = extract_equi_predicates_from_ast(&expr, &left_aliases, "b", true);
    assert_eq!(equi_keys.len(), 1);
    assert!(residual.is_none());
    assert!(!needs_absent);
}

#[test]
fn test_equi_predicate_extraction_with_residual() {
    let equi = ast::Expression::BinaryOperator(
        ast::BinaryOperator::Equal,
        Box::new(ast::Expression::Column(ast::PathExpr::new(vec![
            ast::PathSegment::AttrName("a".to_string()),
            ast::PathSegment::AttrName("id".to_string()),
        ]))),
        Box::new(ast::Expression::Column(ast::PathExpr::new(vec![
            ast::PathSegment::AttrName("b".to_string()),
            ast::PathSegment::AttrName("id".to_string()),
        ]))),
        Position::UNKNOWN,
    );
    let non_equi = ast::Expression::BinaryOperator(
        ast::BinaryOperator::NotEqual,
        Box::new(ast::Expression::Column(ast::PathExpr::new(vec![
            ast::PathSegment::AttrName("a".to_string()),
            ast::PathSegment::AttrName("x".to_string()),
        ]))),
        Box::new(ast::Expression::Value(ast::Value::Integral(10))),
        Position::UNKNOWN,
    );
    let expr = ast::Expression::BinaryOperator(
        ast::BinaryOperator::And,
        Box::new(equi),
        Box::new(non_equi),
        Position::UNKNOWN,
    );
    let left_aliases: HashSet<String> = vec!["a".to_string()].into_iter().collect();
    let (equi_keys, residual, needs_absent) = extract_equi_predicates_from_ast(&expr, &left_aliases, "b", true);
    assert_eq!(equi_keys.len(), 1);
    assert!(residual.is_some());
    assert!(!needs_absent);
}

#[test]
fn test_equi_predicate_extraction_guards_fallible_trailing_residual() {
    let a_id = ast::PathExpr::new(vec![
        ast::PathSegment::AttrName("a".to_string()),
        ast::PathSegment::AttrName("id".to_string()),
    ]);
    let b_id = ast::PathExpr::new(vec![
        ast::PathSegment::AttrName("b".to_string()),
        ast::PathSegment::AttrName("id".to_string()),
    ]);
    let equi = ast::Expression::BinaryOperator(
        ast::BinaryOperator::Equal,
        Box::new(ast::Expression::Column(a_id.clone())),
        Box::new(ast::Expression::Column(b_id.clone())),
        Position::UNKNOWN,
    );
    let fallible_gt = ast::Expression::BinaryOperator(
        ast::BinaryOperator::MoreThan,
        Box::new(ast::Expression::Column(ast::PathExpr::new(vec![
            ast::PathSegment::AttrName("a".to_string()),
            ast::PathSegment::AttrName("x".to_string()),
        ]))),
        Box::new(ast::Expression::Value(ast::Value::Integral(10))),
        Position::UNKNOWN,
    );
    let left_aliases: HashSet<String> = vec!["a".to_string()].into_iter().collect();

    // Without `IS NOT NULL` on both join keys, `UNKNOWN AND (a.x > 10)` must still evaluate `a.x > 10`.
    // When `allow_absent_key_check` is false (intermediate comma join), do not extract; when true
    // (`JOIN ... ON` or final comma join), extract and mark `needs_absent = true`.
    let unguarded = ast::Expression::BinaryOperator(
        ast::BinaryOperator::And,
        Box::new(equi.clone()),
        Box::new(fallible_gt.clone()),
        Position::UNKNOWN,
    );
    let (keys, residual, needs_absent) = extract_equi_predicates_from_ast(&unguarded, &left_aliases, "b", false);
    assert!(keys.is_empty());
    assert!(residual.is_some());
    assert!(!needs_absent);
    let (keys, residual, needs_absent) = extract_equi_predicates_from_ast(&unguarded, &left_aliases, "b", true);
    assert_eq!(keys.len(), 1);
    assert!(residual.is_some());
    assert!(needs_absent);

    // Guarding both keys with `IS NOT NULL` in the error-free prefix turns `NULL`/`MISSING` into `FALSE`,
    // making HashJoin equi-key extraction sound.
    let guarded = ast::Expression::BinaryOperator(
        ast::BinaryOperator::And,
        Box::new(equi),
        Box::new(ast::Expression::BinaryOperator(
            ast::BinaryOperator::And,
            Box::new(ast::Expression::IsNotNull(Box::new(ast::Expression::Column(a_id)))),
            Box::new(ast::Expression::BinaryOperator(
                ast::BinaryOperator::And,
                Box::new(ast::Expression::IsNotNull(Box::new(ast::Expression::Column(b_id)))),
                Box::new(fallible_gt),
                Position::UNKNOWN,
            )),
            Position::UNKNOWN,
        )),
        Position::UNKNOWN,
    );
    let (keys, residual, needs_absent) = extract_equi_predicates_from_ast(&guarded, &left_aliases, "b", false);
    assert_eq!(keys.len(), 1);
    assert!(residual.is_some());
    assert!(!needs_absent);
}

#[test]
fn test_equi_predicate_no_alias_fallback() {
    // Bare field names without aliases -> empty equi-keys
    let expr = ast::Expression::BinaryOperator(
        ast::BinaryOperator::Equal,
        Box::new(ast::Expression::Column(ast::PathExpr::new(vec![
            ast::PathSegment::AttrName("x".to_string()),
        ]))),
        Box::new(ast::Expression::Column(ast::PathExpr::new(vec![
            ast::PathSegment::AttrName("y".to_string()),
        ]))),
        Position::UNKNOWN,
    );
    let left_aliases: HashSet<String> = vec!["a".to_string()].into_iter().collect();
    let (equi_keys, _, _) = extract_equi_predicates_from_ast(&expr, &left_aliases, "b", true);
    assert_eq!(equi_keys.len(), 0);
}

#[test]
fn test_equi_predicate_swapped_sides() {
    // b.id = a.id (right side written first) -> still extracted correctly
    let expr = ast::Expression::BinaryOperator(
        ast::BinaryOperator::Equal,
        Box::new(ast::Expression::Column(ast::PathExpr::new(vec![
            ast::PathSegment::AttrName("b".to_string()),
            ast::PathSegment::AttrName("id".to_string()),
        ]))),
        Box::new(ast::Expression::Column(ast::PathExpr::new(vec![
            ast::PathSegment::AttrName("a".to_string()),
            ast::PathSegment::AttrName("id".to_string()),
        ]))),
        Position::UNKNOWN,
    );
    let left_aliases: HashSet<String> = vec!["a".to_string()].into_iter().collect();
    let (equi_keys, residual, needs_absent) = extract_equi_predicates_from_ast(&expr, &left_aliases, "b", true);
    assert_eq!(equi_keys.len(), 1);
    assert!(residual.is_none());
    assert!(!needs_absent);
    // Verify that the left path is the one with alias "a"
    assert_eq!(
        equi_keys[0].0.path_segments[0],
        ast::PathSegment::AttrName("a".to_string())
    );
}
