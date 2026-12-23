//! The abstract syntax tree produced by the parser: queries and set operations, SELECT
//! statements, FROM clauses with joins, expressions, paths and literals.

use crate::common::position::Position;
use crate::common::types::VariableName;
use ordered_float::OrderedFloat;
use std::fmt;
use std::result;
use std::str::FromStr;

#[derive(Debug, PartialEq, Eq, Clone)]
pub(crate) enum SetOperator {
    Union,
    Intersect,
    Except,
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub(crate) struct Cte {
    pub(crate) name: String,
    pub(crate) query: Box<Query>,
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub(crate) enum Query {
    Select(Box<SelectStatement>),
    SetOp {
        op: SetOperator,
        all: bool,
        left: Box<Query>,
        right: Box<Query>,
    },
    /// Trailing `ORDER BY` / `LIMIT` / `OFFSET` applied to a set-operation or parenthesized query.
    Ordered {
        query: Box<Query>,
        order_by: Option<OrderByExpression>,
        limit: Option<LimitExpression>,
        offset: Option<OffsetExpression>,
    },
    With {
        ctes: Vec<Cte>,
        body: Box<Query>,
    },
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub(crate) enum JoinType {
    Left,
    Inner,
    Right,
    Full,
    Cross,
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub(crate) enum FromClause {
    /// Tables without a condition between them: one, or several separated by `,` or `CROSS JOIN`
    Tables(Vec<TableReference>),
    /// What the commas separate, when a `JOIN` with a condition is part of it. A `JOIN` binds tighter
    /// than a comma: `a, b JOIN c ON p` is `a, (b JOIN c ON p)`.
    Comma(Vec<FromClause>),
    /// JOIN: left source, right table, join type, ON condition or USING column list
    Join {
        left: Box<FromClause>,
        right: TableReference,
        join_type: JoinType,
        condition: Option<Expression>, // None for CROSS JOIN or USING, Some for ON
        using_columns: Vec<String>,    // Non-empty for JOIN ... USING (col, ...)
    },
}

impl FromClause {
    /// Collect all table references from the FromClause tree (for env checking).
    pub(crate) fn collect_table_references(&self) -> Vec<&TableReference> {
        match self {
            FromClause::Tables(refs) => refs.iter().collect(),
            FromClause::Comma(operands) => operands.iter().flat_map(FromClause::collect_table_references).collect(),
            FromClause::Join { left, right, .. } => {
                let mut refs = left.collect_table_references();
                refs.push(right);
                refs
            }
        }
    }
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub(crate) struct SelectStatement {
    pub(crate) distinct: bool,
    pub(crate) select_clause: SelectClause,
    pub(crate) from_clause: FromClause,
    pub(crate) where_expr_opt: Option<WhereExpression>,
    pub(crate) group_by_exprs_opt: Option<GroupByExpression>,
    pub(crate) having_expr_opt: Option<WhereExpression>,
    pub(crate) order_by_expr_opt: Option<OrderByExpression>,
    pub(crate) limit_expr_opt: Option<LimitExpression>,
    pub(crate) offset_expr_opt: Option<OffsetExpression>,
}

impl SelectStatement {
    // AST construction naturally supplies each optional SQL clause separately.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        distinct: bool,
        select_clause: SelectClause,
        from_clause: FromClause,
        where_expr_opt: Option<WhereExpression>,
        group_by_exprs_opt: Option<GroupByExpression>,
        having_expr_opt: Option<WhereExpression>,
        order_by_expr_opt: Option<OrderByExpression>,
        limit_expr_opt: Option<LimitExpression>,
    ) -> Self {
        SelectStatement {
            distinct,
            select_clause,
            from_clause,
            where_expr_opt,
            group_by_exprs_opt,
            having_expr_opt,
            order_by_expr_opt,
            limit_expr_opt,
            offset_expr_opt: None,
        }
    }
}

impl fmt::Display for SelectStatement {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match &self.select_clause {
            SelectClause::SelectExpressions(select_exprs) => {
                let select_exprs_str: Vec<String> = select_exprs
                    .iter()
                    .map(|field| match field {
                        SelectExpression::Star => "<star>".to_string(),
                        SelectExpression::Expression(e, name_opt) => format!("{:?} as {:?}", e, name_opt),
                    })
                    .collect();
                write!(f, "{:?}", select_exprs_str)
            }
            SelectClause::ValueConstructor(vc) => {
                write!(f, "SELECT VALUE {:?}", vc)
            }
        }
    }
}

#[derive(Debug, PartialEq, Eq, Clone, Hash, PartialOrd, Ord)]
pub enum PathSegment {
    AttrName(String),
    ArrayIndex(String, usize),
    Wildcard,     // [*] — iterate all array elements
    WildcardAttr, // .* — iterate all tuple values
    /// Planner-synthesized out-of-band hidden key (e.g. dynamic `ORDER BY` sort key) resolved
    /// strictly against `Record::hidden`, never colliding with any user JSON attribute name.
    Hidden(String),
}

#[derive(Debug, PartialEq, Eq, Clone, Hash, PartialOrd, Ord)]
pub struct PathExpr {
    pub path_segments: Vec<PathSegment>,
}

impl PathExpr {
    pub fn new(path_segments: Vec<PathSegment>) -> Self {
        PathExpr { path_segments }
    }

    pub fn unwrap_last(&self) -> VariableName {
        match &self.path_segments.last().unwrap() {
            PathSegment::AttrName(s) => s.clone(),
            PathSegment::ArrayIndex(s, _idx) => s.clone(),
            PathSegment::Wildcard => "[*]".to_string(),
            PathSegment::WildcardAttr => ".*".to_string(),
            PathSegment::Hidden(s) => s.clone(),
        }
    }
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub(crate) enum TableSource {
    Path(PathExpr),
    Subquery(Box<Query>),
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub(crate) struct TableReference {
    pub(crate) source: TableSource,
    pub(crate) as_clause: Option<String>,
    pub(crate) at_clause: Option<String>,
}

impl TableReference {
    pub fn new(path_expr: PathExpr, as_clause: Option<String>, at_clause: Option<String>) -> Self {
        TableReference {
            source: TableSource::Path(path_expr),
            as_clause,
            at_clause,
        }
    }

    pub(crate) fn new_subquery(query: Query, as_clause: Option<String>) -> Self {
        TableReference {
            source: TableSource::Subquery(Box::new(query)),
            as_clause,
            at_clause: None,
        }
    }
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub(crate) struct TupleConstructor {
    pub(crate) key_values: Vec<(String, Expression)>,
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub(crate) struct ArrayConstructor {
    pub(crate) values: Vec<Expression>,
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub(crate) enum SelectClause {
    ValueConstructor(ValueConstructor),
    SelectExpressions(Vec<SelectExpression>),
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub(crate) enum ValueConstructor {
    Expression(Expression),
    TupleConstructor(TupleConstructor),
    ArrayConstructor(ArrayConstructor),
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub(crate) enum SelectExpression {
    Star,
    Expression(Box<Expression>, Option<String>),
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub(crate) struct CaseWhenExpression {
    pub(crate) operand: Option<Box<Expression>>,
    pub(crate) branches: Vec<(Expression, Expression)>,
    pub(crate) else_expr: Option<Box<Expression>>,
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub(crate) enum Expression {
    Column(PathExpr),
    Value(Value),
    BinaryOperator(BinaryOperator, Box<Expression>, Box<Expression>, Position),
    UnaryOperator(UnaryOperator, Box<Expression>, Position),
    FuncCall(FuncName, Vec<SelectExpression>, Option<WithinGroupClause>, Position),
    DistinctFuncCall(FuncName, Vec<SelectExpression>, Position),
    CaseWhenExpression(CaseWhenExpression),
    IsNull(Box<Expression>),
    IsNotNull(Box<Expression>),
    IsMissing(Box<Expression>),
    IsNotMissing(Box<Expression>),
    Like(Box<Expression>, Box<Expression>, Position),
    NotLike(Box<Expression>, Box<Expression>, Position),
    ILike(Box<Expression>, Box<Expression>, Position),
    NotILike(Box<Expression>, Box<Expression>, Position),
    In(Box<Expression>, Vec<Expression>),
    NotIn(Box<Expression>, Vec<Expression>),
    InSubquery(Box<Expression>, Box<Query>, Position),
    NotInSubquery(Box<Expression>, Box<Query>, Position),
    Exists(Box<Query>),
    Between(Box<Expression>, Box<Expression>, Box<Expression>, Position), // expr BETWEEN lo AND hi
    NotBetween(Box<Expression>, Box<Expression>, Box<Expression>, Position), // expr NOT BETWEEN lo AND hi
    Cast(Box<Expression>, CastType, Position),
    Subquery(Box<Query>, Position), // A parenthesized Query used as a scalar expression
}

impl Expression {
    /// Invoke `f` on every direct child [`Expression`] in evaluation order (not descending into
    /// inner subqueries, which own their own scopes).
    ///
    /// Note: this omits non-expression syntax such as `SelectExpression::Star` and argument aliases;
    /// callers checking structural equivalence must inspect AST variants directly (see
    /// `logical::expr_match::same_expression`).
    pub(crate) fn for_each_child<'a>(&'a self, mut f: impl FnMut(&'a Expression)) {
        match self {
            Expression::Column(_) | Expression::Value(_) | Expression::Subquery(_, _) | Expression::Exists(_) => {}
            Expression::BinaryOperator(_, l, r, _)
            | Expression::Like(l, r, _)
            | Expression::NotLike(l, r, _)
            | Expression::ILike(l, r, _)
            | Expression::NotILike(l, r, _) => {
                f(l);
                f(r);
            }
            Expression::UnaryOperator(_, inner, _)
            | Expression::IsNull(inner)
            | Expression::IsNotNull(inner)
            | Expression::IsMissing(inner)
            | Expression::IsNotMissing(inner)
            | Expression::Cast(inner, _, _)
            | Expression::InSubquery(inner, _, _)
            | Expression::NotInSubquery(inner, _, _) => f(inner),
            Expression::In(inner, list) | Expression::NotIn(inner, list) => {
                f(inner);
                for item in list {
                    f(item);
                }
            }
            Expression::Between(v, lo, hi, _) | Expression::NotBetween(v, lo, hi, _) => {
                f(v);
                f(lo);
                f(hi);
            }
            Expression::FuncCall(_, args, within, _) => {
                for arg in args {
                    if let SelectExpression::Expression(inner, _) = arg {
                        f(inner);
                    }
                }
                if let Some(within) = within {
                    f(&within.ordering_term.expr);
                }
            }
            Expression::DistinctFuncCall(_, args, _) => {
                for arg in args {
                    if let SelectExpression::Expression(inner, _) = arg {
                        f(inner);
                    }
                }
            }
            Expression::CaseWhenExpression(cwe) => {
                if let Some(op) = &cwe.operand {
                    f(op);
                }
                for (cond, then_expr) in &cwe.branches {
                    f(cond);
                    f(then_expr);
                }
                if let Some(else_expr) = &cwe.else_expr {
                    f(else_expr);
                }
            }
        }
    }

    /// Fallibly visit every direct child [`Expression`] by shared reference (not descending into subqueries).
    pub(crate) fn try_for_each_child<E>(&self, mut f: impl FnMut(&Expression) -> Result<(), E>) -> Result<(), E> {
        match self {
            Expression::Column(_) | Expression::Value(_) | Expression::Subquery(_, _) | Expression::Exists(_) => {}
            Expression::BinaryOperator(_, l, r, _)
            | Expression::Like(l, r, _)
            | Expression::NotLike(l, r, _)
            | Expression::ILike(l, r, _)
            | Expression::NotILike(l, r, _) => {
                f(l)?;
                f(r)?;
            }
            Expression::UnaryOperator(_, inner, _)
            | Expression::IsNull(inner)
            | Expression::IsNotNull(inner)
            | Expression::IsMissing(inner)
            | Expression::IsNotMissing(inner)
            | Expression::Cast(inner, _, _)
            | Expression::InSubquery(inner, _, _)
            | Expression::NotInSubquery(inner, _, _) => f(inner)?,
            Expression::In(inner, list) | Expression::NotIn(inner, list) => {
                f(inner)?;
                for item in list {
                    f(item)?;
                }
            }
            Expression::Between(v, lo, hi, _) | Expression::NotBetween(v, lo, hi, _) => {
                f(v)?;
                f(lo)?;
                f(hi)?;
            }
            Expression::FuncCall(_, args, within, _) => {
                for arg in args {
                    if let SelectExpression::Expression(inner, _) = arg {
                        f(inner)?;
                    }
                }
                if let Some(within) = within {
                    f(&within.ordering_term.expr)?;
                }
            }
            Expression::DistinctFuncCall(_, args, _) => {
                for arg in args {
                    if let SelectExpression::Expression(inner, _) = arg {
                        f(inner)?;
                    }
                }
            }
            Expression::CaseWhenExpression(cwe) => {
                if let Some(op) = &cwe.operand {
                    f(op)?;
                }
                for (cond, then_expr) in &cwe.branches {
                    f(cond)?;
                    f(then_expr)?;
                }
                if let Some(else_expr) = &cwe.else_expr {
                    f(else_expr)?;
                }
            }
        }
        Ok(())
    }

    /// Fallibly visit every direct child [`Expression`] mutably (not descending into subqueries).
    pub(crate) fn try_for_each_child_mut<E>(
        &mut self,
        mut f: impl FnMut(&mut Expression) -> Result<(), E>,
    ) -> Result<(), E> {
        match self {
            Expression::Column(_) | Expression::Value(_) | Expression::Subquery(_, _) | Expression::Exists(_) => {}
            Expression::BinaryOperator(_, l, r, _)
            | Expression::Like(l, r, _)
            | Expression::NotLike(l, r, _)
            | Expression::ILike(l, r, _)
            | Expression::NotILike(l, r, _) => {
                f(l)?;
                f(r)?;
            }
            Expression::UnaryOperator(_, inner, _)
            | Expression::IsNull(inner)
            | Expression::IsNotNull(inner)
            | Expression::IsMissing(inner)
            | Expression::IsNotMissing(inner)
            | Expression::Cast(inner, _, _)
            | Expression::InSubquery(inner, _, _)
            | Expression::NotInSubquery(inner, _, _) => f(inner)?,
            Expression::In(inner, list) | Expression::NotIn(inner, list) => {
                f(inner)?;
                for item in list {
                    f(item)?;
                }
            }
            Expression::Between(v, lo, hi, _) | Expression::NotBetween(v, lo, hi, _) => {
                f(v)?;
                f(lo)?;
                f(hi)?;
            }
            Expression::FuncCall(_, args, within, _) => {
                for arg in args {
                    if let SelectExpression::Expression(inner, _) = arg {
                        f(inner)?;
                    }
                }
                if let Some(within) = within {
                    f(&mut within.ordering_term.expr)?;
                }
            }
            Expression::DistinctFuncCall(_, args, _) => {
                for arg in args {
                    if let SelectExpression::Expression(inner, _) = arg {
                        f(inner)?;
                    }
                }
            }
            Expression::CaseWhenExpression(cwe) => {
                if let Some(op) = &mut cwe.operand {
                    f(op)?;
                }
                for (cond, then_expr) in &mut cwe.branches {
                    f(cond)?;
                    f(then_expr)?;
                }
                if let Some(else_expr) = &mut cwe.else_expr {
                    f(else_expr)?;
                }
            }
        }
        Ok(())
    }

    /// Fallibly transform every direct child [`Expression`] (not descending into subqueries).
    pub(crate) fn try_map_children<E>(
        self,
        mut f: impl FnMut(Expression) -> Result<Expression, E>,
    ) -> Result<Expression, E> {
        let map_se = |se: SelectExpression, f: &mut dyn FnMut(Expression) -> Result<Expression, E>| match se {
            SelectExpression::Star => Ok(SelectExpression::Star),
            SelectExpression::Expression(inner, alias) => Ok(SelectExpression::Expression(Box::new(f(*inner)?), alias)),
        };
        Ok(match self {
            leaf @ (Expression::Column(_)
            | Expression::Value(_)
            | Expression::Subquery(_, _)
            | Expression::Exists(_)) => leaf,
            Expression::BinaryOperator(op, l, r, position) => {
                Expression::BinaryOperator(op, Box::new(f(*l)?), Box::new(f(*r)?), position)
            }
            Expression::UnaryOperator(op, inner, position) => {
                Expression::UnaryOperator(op, Box::new(f(*inner)?), position)
            }
            Expression::Like(l, r, position) => Expression::Like(Box::new(f(*l)?), Box::new(f(*r)?), position),
            Expression::NotLike(l, r, position) => Expression::NotLike(Box::new(f(*l)?), Box::new(f(*r)?), position),
            Expression::ILike(l, r, position) => Expression::ILike(Box::new(f(*l)?), Box::new(f(*r)?), position),
            Expression::NotILike(l, r, position) => Expression::NotILike(Box::new(f(*l)?), Box::new(f(*r)?), position),
            Expression::IsNull(inner) => Expression::IsNull(Box::new(f(*inner)?)),
            Expression::IsNotNull(inner) => Expression::IsNotNull(Box::new(f(*inner)?)),
            Expression::IsMissing(inner) => Expression::IsMissing(Box::new(f(*inner)?)),
            Expression::IsNotMissing(inner) => Expression::IsNotMissing(Box::new(f(*inner)?)),
            Expression::Cast(inner, ty, position) => Expression::Cast(Box::new(f(*inner)?), ty, position),
            Expression::InSubquery(inner, q, position) => Expression::InSubquery(Box::new(f(*inner)?), q, position),
            Expression::NotInSubquery(inner, q, position) => {
                Expression::NotInSubquery(Box::new(f(*inner)?), q, position)
            }
            Expression::In(inner, list) => Expression::In(
                Box::new(f(*inner)?),
                list.into_iter().map(&mut f).collect::<Result<Vec<_>, _>>()?,
            ),
            Expression::NotIn(inner, list) => Expression::NotIn(
                Box::new(f(*inner)?),
                list.into_iter().map(&mut f).collect::<Result<Vec<_>, _>>()?,
            ),
            Expression::Between(v, lo, hi, position) => {
                Expression::Between(Box::new(f(*v)?), Box::new(f(*lo)?), Box::new(f(*hi)?), position)
            }
            Expression::NotBetween(v, lo, hi, position) => {
                Expression::NotBetween(Box::new(f(*v)?), Box::new(f(*lo)?), Box::new(f(*hi)?), position)
            }
            Expression::FuncCall(name, args, within, position) => {
                let mut mapped_args = Vec::with_capacity(args.len());
                for arg in args {
                    mapped_args.push(map_se(arg, &mut f)?);
                }
                let mapped_within = match within {
                    Some(w) => Some(WithinGroupClause::new(OrderByExpression::new(vec![OrderingTerm {
                        expr: f(w.ordering_term.expr)?,
                        ordering: w.ordering_term.ordering,
                    }]))),
                    None => None,
                };
                Expression::FuncCall(name, mapped_args, mapped_within, position)
            }
            Expression::DistinctFuncCall(name, args, position) => {
                let mut mapped_args = Vec::with_capacity(args.len());
                for arg in args {
                    mapped_args.push(map_se(arg, &mut f)?);
                }
                Expression::DistinctFuncCall(name, mapped_args, position)
            }
            Expression::CaseWhenExpression(cwe) => {
                let operand = cwe.operand.map(|e| f(*e).map(Box::new)).transpose()?;
                let mut branches = Vec::with_capacity(cwe.branches.len());
                for (cond, then_expr) in cwe.branches {
                    branches.push((f(cond)?, f(then_expr)?));
                }
                let else_expr = cwe.else_expr.map(|e| f(*e).map(Box::new)).transpose()?;
                Expression::CaseWhenExpression(CaseWhenExpression {
                    operand,
                    branches,
                    else_expr,
                })
            }
        })
    }

    /// Infallibly transform every direct child [`Expression`] (not descending into subqueries).
    pub(crate) fn map_children(self, mut f: impl FnMut(Expression) -> Expression) -> Expression {
        match self.try_map_children::<std::convert::Infallible>(|e| Ok(f(e))) {
            Ok(mapped) => mapped,
            Err(never) => match never {},
        }
    }
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub(crate) enum CastType {
    Int,
    Float,
    Varchar,
    Boolean,
    /// A date-time (`Value::DateTime`) read from timestamp text (`datetime::parse_rfc3339_bytes`).
    Timestamp,
}

pub(crate) type FuncName = String;

#[derive(Debug, PartialEq, Eq, Clone)]
pub(crate) enum BinaryOperator {
    Plus,
    Minus,
    Times,
    Divide,
    Modulo,
    Equal,
    NotEqual,
    MoreThan,
    LessThan,
    GreaterEqual,
    LessEqual,
    And,
    Or,
    Concat,
}

impl FromStr for BinaryOperator {
    type Err = String;

    fn from_str(s: &str) -> result::Result<Self, Self::Err> {
        let lower = s.to_ascii_lowercase();
        match lower.as_str() {
            "+" => Ok(BinaryOperator::Plus),
            "-" => Ok(BinaryOperator::Minus),
            "*" => Ok(BinaryOperator::Times),
            "/" => Ok(BinaryOperator::Divide),
            "%" => Ok(BinaryOperator::Modulo),
            "=" => Ok(BinaryOperator::Equal),
            "!=" | "<>" => Ok(BinaryOperator::NotEqual),
            ">" => Ok(BinaryOperator::MoreThan),
            "<" => Ok(BinaryOperator::LessThan),
            ">=" => Ok(BinaryOperator::GreaterEqual),
            "<=" => Ok(BinaryOperator::LessEqual),
            "and" => Ok(BinaryOperator::And),
            "or" => Ok(BinaryOperator::Or),
            "||" => Ok(BinaryOperator::Concat),
            _ => Err("unknown binary operator".to_string()),
        }
    }
}

impl fmt::Display for BinaryOperator {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{:?}", self)
    }
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub(crate) enum UnaryOperator {
    Not,
    Negate,
    Plus,
}

impl fmt::Display for UnaryOperator {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{:?}", self)
    }
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub enum Value {
    Integral(i64),
    Float(OrderedFloat<f64>),
    StringLiteral(String),
    Boolean(bool),
    Null,
    Missing,
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub(crate) struct WhereExpression {
    pub(crate) expr: Expression,
}

impl WhereExpression {
    pub(crate) fn new(expr: Expression) -> Self {
        WhereExpression { expr }
    }
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub(crate) struct GroupByReference {
    pub(crate) column_expr: Expression,
    pub(crate) as_clause: Option<String>,
    /// Whether `column_expr` is the `SELECT` item that `GROUP BY 2` stands for. Its columns are the
    /// input's, and no name in it is looked up in the `SELECT` list again.
    pub(crate) is_item: bool,
}

impl GroupByReference {
    pub fn new(column_expr: Expression, as_clause: Option<String>) -> Self {
        GroupByReference {
            column_expr,
            as_clause,
            is_item: false,
        }
    }
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub(crate) struct GroupByExpression {
    pub(crate) exprs: Vec<GroupByReference>,
    pub(crate) group_as_clause: Option<String>,
}

impl GroupByExpression {
    pub(crate) fn new(exprs: Vec<GroupByReference>, group_as_clause: Option<String>) -> Self {
        GroupByExpression { exprs, group_as_clause }
    }
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub(crate) struct LimitExpression {
    pub(crate) row_count: u64,
}

impl LimitExpression {
    pub(crate) fn new(row_count: u64) -> Self {
        LimitExpression { row_count }
    }
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub(crate) struct OffsetExpression {
    pub(crate) row_count: u64,
}

impl OffsetExpression {
    pub(crate) fn new(row_count: u64) -> Self {
        OffsetExpression { row_count }
    }
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub(crate) enum Ordering {
    /// Ascending, NULL/MISSING last (`ASC`, `ASC NULLS LAST`, `NULLS LAST`).
    Asc,
    /// Descending, NULL/MISSING first (`DESC`, `DESC NULLS FIRST`).
    Desc,
    /// Ascending, NULL/MISSING first (`ASC NULLS FIRST`, `NULLS FIRST`).
    AscNullsFirst,
    /// Descending, NULL/MISSING last (`DESC NULLS LAST`).
    DescNullsLast,
}

impl FromStr for Ordering {
    type Err = String;

    fn from_str(s: &str) -> result::Result<Self, Self::Err> {
        let lower = s.to_ascii_lowercase();
        match lower.as_str() {
            "asc" => Ok(Ordering::Asc),
            "desc" => Ok(Ordering::Desc),
            _ => Err("unknown ordering".to_string()),
        }
    }
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub(crate) struct OrderingTerm {
    pub(crate) expr: Expression,
    pub(crate) ordering: Ordering,
}

impl OrderingTerm {
    #[cfg(test)]
    pub(crate) fn new(column_name: PathExpr, ordering: &str) -> Self {
        OrderingTerm {
            expr: Expression::Column(column_name),
            ordering: Ordering::from_str(ordering).unwrap(),
        }
    }
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub(crate) struct OrderByExpression {
    pub(crate) ordering_terms: Vec<OrderingTerm>,
}

impl OrderByExpression {
    pub(crate) fn new(ordering_terms: Vec<OrderingTerm>) -> Self {
        OrderByExpression { ordering_terms }
    }
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub(crate) struct WithinGroupClause {
    pub(crate) ordering_term: Box<OrderingTerm>,
}

impl WithinGroupClause {
    pub(crate) fn new(order_by_expr: OrderByExpression) -> Self {
        WithinGroupClause {
            ordering_term: Box::new(order_by_expr.ordering_terms[0].clone()),
        }
    }
}
