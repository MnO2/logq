//! The rows that a grouping reads: a projection of its keys and of the arguments of its aggregates.

use super::binding::{PrivateColumn, PrivateNames, name_path, single_name};
use super::expr_match::TableScope;
use super::parser::{ParseError, ParseResult};
use super::types::{Aggregate, Expression, Named};
use crate::common::unnamed_column;
use crate::syntax::ast::{PathExpr, PathSegment};

/// The projection below a grouping, while its keys and aggregates are bound to it.
pub(super) struct GroupInput<'a> {
    columns: Vec<Named>,
    /// The rows of `GROUP AS` are the input's, so everything the planner adds is kept out of band
    /// (`Record::hidden`), where it cannot replace a field of the row or become one.
    keeps_rows: bool,
    scope: &'a TableScope,
    names: &'a mut PrivateNames,
}

enum Argument<'a> {
    None,
    Named(&'a mut Named),
    Expression(&'a mut Expression),
}

fn argument(aggregate: &mut Aggregate) -> Argument<'_> {
    match aggregate {
        Aggregate::Avg(named)
        | Aggregate::Count(named)
        | Aggregate::Sum(named)
        | Aggregate::Min(named)
        | Aggregate::Max(named)
        | Aggregate::First(named)
        | Aggregate::Last(named)
        | Aggregate::ApproxCountDistinct(named)
        | Aggregate::CountDistinct(named)
        | Aggregate::SumDistinct(named)
        | Aggregate::AvgDistinct(named) => Argument::Named(named),
        Aggregate::PercentileDisc(_, expr, _) | Aggregate::ApproxPercentile(_, expr, _) => Argument::Expression(expr),
        Aggregate::GroupAs(_) => Argument::None,
    }
}

/// What the error of `sum(*)` calls the aggregate.
fn star_label(aggregate: &Aggregate) -> &'static str {
    match aggregate {
        Aggregate::Avg(_) => "avg",
        Aggregate::First(_) => "first",
        Aggregate::Last(_) => "last",
        Aggregate::Max(_) => "max",
        Aggregate::Min(_) => "min",
        Aggregate::Sum(_) => "sum",
        Aggregate::ApproxCountDistinct(_) => "approx_count_distinct",
        _ => "distinct aggregate",
    }
}

impl<'a> GroupInput<'a> {
    pub(super) fn new(keeps_rows: bool, scope: &'a TableScope, names: &'a mut PrivateNames) -> Self {
        GroupInput {
            columns: if keeps_rows { vec![Named::Star] } else { Vec::new() },
            keeps_rows,
            scope,
            names,
        }
    }

    /// Project a key as `column`, and return the path that the grouping reads.
    pub(super) fn add_key(&mut self, expr: Expression, column: &str) -> PathExpr {
        if self.keeps_rows {
            if self.is_field(&expr) && matches!(&expr, Expression::Variable(path) if single_name(path) == Some(column))
            {
                return name_path(column);
            }
            return self.hide(expr, column.to_string());
        }
        self.columns.push(Named::Expression(expr, Some(column.to_string())));
        name_path(column)
    }

    /// Project the argument of `aggregate`, and make the aggregate read it where it is.
    pub(super) fn add_aggregate(&mut self, aggregate: &mut Aggregate) -> ParseResult<()> {
        // COUNT(*) depends on the number of rows, not on every input column as SELECT * does.
        if matches!(aggregate, Aggregate::Count(Named::Star)) {
            return Ok(());
        }
        let label = star_label(aggregate);
        let (expr, alias, is_named) = match argument(aggregate) {
            Argument::None => return Ok(()),
            Argument::Named(Named::Expression(expr, alias)) => (expr.clone(), alias.clone(), true),
            Argument::Named(_) => return Err(ParseError::InvalidArguments(label.to_string())),
            Argument::Expression(expr) => {
                let alias = match expr {
                    Expression::Variable(path) => Some(path.unwrap_last()),
                    _ => None,
                };
                (expr.clone(), alias, false)
            }
        };
        let read = if self.keeps_rows {
            if self.is_field(&expr) {
                return Ok(());
            }
            let name = self.names.fresh(PrivateColumn::AggregateInput);
            self.hide(expr, name)
        } else {
            match self.project(expr, alias, is_named) {
                Some(column) => name_path(&column),
                None => return Ok(()),
            }
        };
        match argument(aggregate) {
            Argument::None => unreachable!("an aggregate with an argument"),
            Argument::Named(named) => {
                let name = read.unwrap_last();
                *named = Named::Expression(Expression::Variable(read), Some(name));
            }
            Argument::Expression(expr) => *expr = Expression::Variable(read),
        }
        Ok(())
    }

    /// Add `expr` to the projection under `alias`, or under a private name if another input has it.
    /// Returns the column if the aggregate has to read it by a new name.
    fn project(&mut self, expr: Expression, alias: Option<String>, is_named: bool) -> Option<String> {
        let output = alias.clone().unwrap_or_else(|| unnamed_column(self.columns.len()));
        let is_variable = matches!(expr, Expression::Variable(_));
        let collides = self.columns.iter().enumerate().any(|(index, previous)| {
            let Named::Expression(previous, alias) = previous else {
                return false;
            };
            let has_name = match alias {
                Some(alias) => *alias == output,
                None => unnamed_column(index) == output,
            };
            has_name && (previous != &expr || !is_variable)
        });
        let is_read_by_name = match &expr {
            Expression::Variable(path) => single_name(path) == Some(&output),
            // An expression that is projected without a name is found by what it is.
            _ => is_named,
        };
        if is_read_by_name && !collides {
            self.columns.push(Named::Expression(expr, alias));
            return None;
        }
        let column = if collides || !is_variable {
            self.names.fresh(PrivateColumn::AggregateInput)
        } else {
            output
        };
        self.columns.push(Named::Expression(expr, Some(column.clone())));
        Some(column)
    }

    /// Whether `expr` is a field that the input row has under that name.
    fn is_field(&self, expr: &Expression) -> bool {
        matches!(expr, Expression::Variable(path)
            if single_name(path).is_some_and(|name| !self.scope.tables.contains(name)))
    }

    fn hide(&mut self, expr: Expression, name: String) -> PathExpr {
        self.columns.push(Named::Hidden(expr, name.clone()));
        PathExpr::new(vec![PathSegment::Hidden(name)])
    }

    pub(super) fn into_projection(self) -> Vec<Named> {
        self.columns
    }
}
