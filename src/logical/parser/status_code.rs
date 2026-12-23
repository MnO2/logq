//! Comparisons of a status code with a number.
//!
//! The status codes of ELB and ALB logs are text, because `-` stands where there was no response
//! (`LogSchema::status_codes`). Text and a number are never equal, so `elb_status_code = 200` would
//! be no row, without a word. Beside a number that the query writes, such a column is read as a
//! number, and `-` as `NULL`:
//!
//! | Written | Lowered |
//! | --- | --- |
//! | `c = 200`, `c <> 200` | `NULLIF(c, '-') IN (200, '200')`, `NOT IN` |
//! | `c IN (200, 302)` | `NULLIF(c, '-') IN (200, '200', 302, '302')` |
//! | `c >= 500`, `c BETWEEN 500 AND 599` | `CAST(NULLIF(c, '-') AS FLOAT) >= 500`, `... BETWEEN ...` |
//!
//! Each is as fallible as what the query wrote: the planner moves an equality as something that
//! cannot fail, and a cast could. Each is also right for a number in the column. So
//! [`StatusColumns`] can hold a column that has status codes in some rows only, such as a name that
//! two tables of a join have.
//!
//! This happens where an expression is lowered. Names are bound by then, and `GROUP BY` and `ORDER BY`
//! compare expressions as the query writes them.

use super::PlanCtx;
use super::error::ParseResult;
use super::expr::{is_special_form_func, parse_value_expression_ctx};
use crate::common::position::Position;
use crate::common::types::Value;
use crate::logical::binding::{GroupedBlock, Projection, SelectList};
use crate::logical::expr_match::expr_is_deterministic;
use crate::logical::types::{Expression, Formula, LogicInfixOp, Relation};
use crate::syntax::ast::{self, PathExpr, PathSegment};
use hashbrown::HashSet;

/// The columns of some rows that can hold status codes as text.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct StatusColumns {
    names: HashSet<String>,
    /// The same columns as `table.column`.
    qualified: HashSet<(String, String)>,
}

impl StatusColumns {
    /// Rows whose columns have no table.
    pub(super) fn of_rows(names: impl IntoIterator<Item = String>) -> Self {
        StatusColumns {
            names: names.into_iter().collect(),
            qualified: HashSet::new(),
        }
    }

    /// The rows of one table of a `FROM`.
    pub(super) fn of_table(table: Option<&str>, names: HashSet<String>) -> Self {
        let qualified = table
            .into_iter()
            .flat_map(|table| names.iter().map(|name| (table.to_string(), name.clone())))
            .collect();
        StatusColumns { names, qualified }
    }

    pub(super) fn extend(&mut self, other: &StatusColumns) {
        self.names.extend(other.names.iter().cloned());
        self.qualified.extend(other.qualified.iter().cloned());
    }

    pub(super) fn has(&self, path: &PathExpr) -> bool {
        match path.path_segments.as_slice() {
            [PathSegment::AttrName(name) | PathSegment::Hidden(name)] => self.names.contains(name),
            [PathSegment::AttrName(table), PathSegment::AttrName(name)] => {
                !self.qualified.is_empty() && self.qualified.contains(&(table.clone(), name.clone()))
            }
            _ => false,
        }
    }

    /// Add a column that the planner puts beside those of the rows.
    pub(super) fn insert(&mut self, path: &PathExpr) {
        if let [PathSegment::AttrName(name) | PathSegment::Hidden(name)] = path.path_segments.as_slice() {
            self.names.insert(name.clone());
        }
    }

    /// Whether `expr` can be a status code: a column of them, or what returns one unchanged.
    fn can_be(&self, expr: &ast::Expression) -> bool {
        if self.names.is_empty() {
            return false;
        }
        match expr {
            ast::Expression::Column(path) => self.has(path),
            ast::Expression::CaseWhenExpression(case) => {
                let results = case.branches.iter().map(|(_, then)| then);
                results.chain(case.else_expr.as_deref()).any(|then| self.can_be(then))
            }
            ast::Expression::FuncCall(name, args, None, _) if is_special_form_func(name, args) => {
                let returned = if name.eq_ignore_ascii_case("nullif") {
                    1
                } else {
                    args.len()
                };
                args[..returned].iter().any(|arg| self.is_item(arg))
            }
            _ => false,
        }
    }

    fn is_item(&self, item: &ast::SelectExpression) -> bool {
        matches!(item, ast::SelectExpression::Expression(expr, _) if self.can_be(expr))
    }

    /// Those of the rows that a grouping of these rows returns.
    pub(super) fn grouped(&self, block: &GroupedBlock) -> Self {
        let keys = block.keys.iter().filter(|key| self.can_be(&key.expr));
        let returns_a_value = |call: &ast::Expression| match call {
            ast::Expression::FuncCall(name, args, None, _) | ast::Expression::DistinctFuncCall(name, args, _) => {
                let picks = ["min", "max", "first", "last"];
                picks.iter().any(|pick| name.eq_ignore_ascii_case(pick)) && args.iter().any(|arg| self.is_item(arg))
            }
            _ => false,
        };
        let computed = block.computed.iter().filter(|computed| returns_a_value(&computed.call));
        Self::of_rows(
            keys.map(|key| key.column.clone())
                .chain(computed.map(|computed| computed.column.clone())),
        )
    }

    /// Those of the projected rows, where `items` are the columns of `projection` over these rows.
    fn of_items<'a>(&self, projection: &Projection, items: impl Iterator<Item = &'a ast::Expression>) -> Projected {
        let mut projected = Projected::default();
        for (column, item) in projection.columns().iter().zip(items) {
            if self.can_be(item) {
                projected.rows.names.insert(column.slot.clone());
                projected.output.insert(column.name.clone());
            }
        }
        projected
    }

    /// Those that the `SELECT` list of a grouped block returns, from the rows of the grouping.
    pub(super) fn projected_groups(&self, block: &GroupedBlock) -> Projected {
        let mut projected = self.of_items(&block.projection, block.items.iter().map(|item| &item.0));
        let carried = block.carried.iter().filter(|carried| self.can_be(&carried.expr.0));
        projected
            .rows
            .names
            .extend(carried.map(|carried| carried.column.clone()));
        projected
    }

    /// Those that a `SELECT` list without a grouping returns.
    pub(super) fn projected(&self, list: &SelectList) -> Projected {
        let stars = match list {
            SelectList::Static(projection) => {
                return self.of_items(projection, projection.columns().iter().map(|column| &column.source));
            }
            SelectList::Dynamic(stars) => stars,
            SelectList::Unknown => return Projected::same_names(self.names.clone()),
        };
        let mut names = if stars.star { self.names.clone() } else { HashSet::new() };
        let expanded = self
            .qualified
            .iter()
            .filter(|(table, _)| stars.expanded.contains(table));
        names.extend(expanded.map(|(_, name)| name.clone()));
        let written = stars
            .written
            .columns()
            .iter()
            .filter(|column| self.can_be(&column.source));
        names.extend(written.map(|column| column.name.clone()));
        Projected::same_names(names)
    }
}

/// The status codes that a `SELECT` list returns.
#[derive(Debug, Clone, Default)]
pub(super) struct Projected {
    /// As the projected rows call them.
    pub(super) rows: StatusColumns,
    /// As the query around the block calls them.
    pub(super) output: HashSet<String>,
}

impl Projected {
    fn same_names(names: HashSet<String>) -> Self {
        Projected {
            rows: StatusColumns::of_rows(names.iter().cloned()),
            output: names,
        }
    }
}

/// A number that the query writes.
fn number(expr: &ast::Expression) -> Option<Value> {
    match expr {
        ast::Expression::Value(ast::Value::Integral(n)) => Some(Value::Int(*n)),
        ast::Expression::Value(ast::Value::Float(x)) => Some(Value::Float(*x)),
        ast::Expression::UnaryOperator(ast::UnaryOperator::Plus, inner, _) => number(inner),
        ast::Expression::UnaryOperator(ast::UnaryOperator::Negate, inner, _) => match number(inner)? {
            Value::Int(n) => n.checked_neg().map(Value::Int),
            Value::Float(x) => Some(Value::Float(-x)),
            _ => None,
        },
        _ => None,
    }
}

/// `number` as a log writes a status code. That of a fraction is no status code.
fn text(number: &Value) -> Expression {
    let text = match number {
        Value::Float(x) if x.fract() == 0.0 => format!("{:.0}", x.into_inner()),
        Value::Float(x) => x.to_string(),
        Value::Int(n) => n.to_string(),
        _ => unreachable!("a number"),
    };
    Expression::Constant(Value::String(text.into()))
}

/// `code`, or `NULL` where there is none.
fn or_null(code: Expression) -> Expression {
    let none = Expression::Constant(Value::String("-".into()));
    Expression::NullIf(Box::new(code), Box::new(none))
}

fn as_number(code: Expression, position: Position) -> Box<Expression> {
    Box::new(Expression::Cast(
        Box::new(or_null(code)),
        ast::CastType::Float,
        position,
    ))
}

/// `left = right`, or `left <> right` if `negated`, if one is a status code and the other a number.
fn equality(
    ctx: &PlanCtx<'_>,
    left: &ast::Expression,
    right: &ast::Expression,
    negated: bool,
) -> ParseResult<Option<Formula>> {
    let (code, number) = match (number(left), number(right)) {
        (None, Some(number)) if ctx.status_codes.can_be(left) => (left, number),
        (Some(number), None) if ctx.status_codes.can_be(right) => (right, number),
        _ => return Ok(None),
    };
    let code = Box::new(or_null(*parse_value_expression_ctx(ctx, code)?));
    let list = vec![Expression::Constant(number.clone()), text(&number)];
    Ok(Some(membership(code, list, negated)))
}

fn membership(value: Box<Expression>, list: Vec<Expression>, negated: bool) -> Formula {
    if negated {
        Formula::NotIn(value, list)
    } else {
        Formula::In(value, list)
    }
}

/// A comparison of a status code with a number, or `None` if it is another.
pub(super) fn lower_comparison(
    ctx: &PlanCtx<'_>,
    op: &Relation,
    left: &ast::Expression,
    right: &ast::Expression,
    position: Position,
) -> ParseResult<Option<Formula>> {
    if matches!(op, Relation::Equal | Relation::NotEqual) {
        return equality(ctx, left, right, *op == Relation::NotEqual);
    }
    let is_left = number(right).is_some() && ctx.status_codes.can_be(left);
    if !is_left && !(number(left).is_some() && ctx.status_codes.can_be(right)) {
        return Ok(None);
    }
    let mut left = parse_value_expression_ctx(ctx, left)?;
    let mut right = parse_value_expression_ctx(ctx, right)?;
    let code = if is_left { &mut left } else { &mut right };
    *code = as_number(std::mem::replace(code, Expression::Constant(Value::Null)), position);
    Ok(Some(Formula::Predicate(op.clone(), left, right, position)))
}

/// The value of a `BETWEEN` with a number for a bound.
pub(super) fn lower_between_value(
    ctx: &PlanCtx<'_>,
    value: &ast::Expression,
    bounds: [&ast::Expression; 2],
    position: Position,
) -> ParseResult<Box<Expression>> {
    let lowered = parse_value_expression_ctx(ctx, value)?;
    if ctx.status_codes.can_be(value) && bounds.into_iter().any(|bound| number(bound).is_some()) {
        return Ok(as_number(*lowered, position));
    }
    Ok(lowered)
}

/// `value [NOT] IN (list)` where status codes stand beside numbers, or `None` if there are none.
pub(super) fn lower_in(
    ctx: &PlanCtx<'_>,
    value: &ast::Expression,
    list: &[ast::Expression],
    negated: bool,
) -> ParseResult<Option<Formula>> {
    let lower = |expr: &ast::Expression| parse_value_expression_ctx(ctx, expr).map(|expr| *expr);
    if let Some(number) = number(value) {
        let is_code = |item: &ast::Expression| ctx.status_codes.can_be(item);
        if !list.iter().any(is_code) {
            return Ok(None);
        }
        // Text is equal to the codes only, and the number to whatever else the list has.
        let mut codes = Vec::new();
        let mut items = Vec::with_capacity(list.len());
        for item in list {
            let mut lowered = lower(item)?;
            if is_code(item) {
                lowered = or_null(lowered);
                codes.push(lowered.clone());
            }
            items.push(lowered);
        }
        let as_text = Box::new(membership(Box::new(text(&number)), codes, negated));
        let as_number = Box::new(membership(Box::new(Expression::Constant(number)), items, negated));
        let op = if negated { LogicInfixOp::And } else { LogicInfixOp::Or };
        return Ok(Some(Formula::InfixOperator(op, as_number, as_text)));
    }
    if !ctx.status_codes.can_be(value) || !list.iter().any(|item| number(item).is_some()) {
        return Ok(None);
    }
    let mut code = lower(value)?;
    // `IN ('-', 500)` asks for `-` itself.
    let is_null =
        |item: &ast::Expression| matches!(item, ast::Expression::Value(ast::Value::Null | ast::Value::Missing));
    if list.iter().all(|item| number(item).is_some() || is_null(item)) {
        code = or_null(code);
    }
    let mut items = Vec::with_capacity(2 * list.len());
    for item in list {
        items.push(lower(item)?);
        items.extend(number(item).as_ref().map(text));
    }
    Ok(Some(membership(Box::new(code), items, negated)))
}

/// `CASE operand WHEN ... END` with the comparisons that it stands for, if a status code is compared
/// with a number in one of them. The operand is then evaluated for each.
pub(super) fn lower_case_conditions(
    ctx: &PlanCtx<'_>,
    operand: &ast::Expression,
    branches: &[(ast::Expression, ast::Expression)],
) -> ParseResult<Option<Vec<Formula>>> {
    let is_code = |expr: &ast::Expression| ctx.status_codes.can_be(expr);
    let is_needed = branches
        .iter()
        .any(|(when, _)| (is_code(operand) && number(when).is_some()) || (number(operand).is_some() && is_code(when)));
    if !is_needed || !expr_is_deterministic(operand, &ctx.parsing.registry) {
        return Ok(None);
    }
    let mut conditions = Vec::with_capacity(branches.len());
    for (when, _) in branches {
        conditions.push(match equality(ctx, operand, when, false)? {
            Some(formula) => formula,
            None => Formula::Predicate(
                Relation::Equal,
                parse_value_expression_ctx(ctx, operand)?,
                parse_value_expression_ctx(ctx, when)?,
                Position::UNKNOWN,
            ),
        });
    }
    Ok(Some(conditions))
}
