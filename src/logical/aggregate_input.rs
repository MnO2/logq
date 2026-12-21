//! Bind aggregates to their projected arguments without overwriting grouping keys.

use super::types::{Aggregate, Expression, Named};
use crate::common::unnamed_column;
use crate::syntax::ast::{PathExpr, PathSegment, SelectStatement};
use hashbrown::HashSet;

pub(super) struct InputSlots {
    reserved: HashSet<String>,
    next: usize,
}

impl InputSlots {
    pub(super) fn new(query: &SelectStatement) -> Self {
        Self {
            reserved: super::having::reserved_names(query),
            next: 1,
        }
    }

    /// Nested/aliased arguments must read their materialized output column.
    /// Private names also protect earlier, different inputs from alias collisions.
    /// The caller inserts the projection at its original SELECT-list position.
    pub(super) fn bind_projection(&mut self, aggregate: &mut Aggregate, projections: &[Named]) -> Option<Named> {
        let (expression, alias, is_percentile) = match aggregate {
            Aggregate::Avg(Named::Expression(expression, alias))
            | Aggregate::Count(Named::Expression(expression, alias))
            | Aggregate::Sum(Named::Expression(expression, alias))
            | Aggregate::Min(Named::Expression(expression, alias))
            | Aggregate::Max(Named::Expression(expression, alias))
            | Aggregate::First(Named::Expression(expression, alias))
            | Aggregate::Last(Named::Expression(expression, alias))
            | Aggregate::ApproxCountDistinct(Named::Expression(expression, alias))
            | Aggregate::CountDistinct(Named::Expression(expression, alias))
            | Aggregate::SumDistinct(Named::Expression(expression, alias))
            | Aggregate::AvgDistinct(Named::Expression(expression, alias)) => {
                (expression.clone(), alias.clone(), false)
            }
            Aggregate::PercentileDisc(_, expr, _) | Aggregate::ApproxPercentile(_, expr, _) => {
                let alias = match expr {
                    Expression::Variable(path) => Some(path.unwrap_last()),
                    _ => None,
                };
                (expr.clone(), alias, true)
            }
            _ => return None,
        };
        let output = alias.unwrap_or_else(|| unnamed_column(projections.len()));
        let collision = projections.iter().enumerate().any(|(index, previous)| {
            let Named::Expression(previous, alias) = previous else {
                return false;
            };
            let previous_output = alias.clone().unwrap_or_else(|| unnamed_column(index));
            previous_output == output && (previous != &expression || !matches!(expression, Expression::Variable(_)))
        });
        let needs_variable_binding = match &expression {
            Expression::Variable(path) => {
                !matches!(path.path_segments.as_slice(), [PathSegment::AttrName(name)] if name == &output)
            }
            _ => is_percentile,
        };
        if !collision && !needs_variable_binding {
            return None;
        }

        let force_private = collision || (is_percentile && !matches!(&expression, Expression::Variable(_)));
        let bound_output = if force_private {
            loop {
                let candidate = format!("__logq_aggregate_input_{}", self.next);
                self.next += 1;
                if self.reserved.insert(candidate.clone()) {
                    break candidate;
                }
            }
        } else {
            output
        };
        let path = PathExpr::new(vec![PathSegment::AttrName(bound_output.clone())]);
        match aggregate {
            Aggregate::Avg(input)
            | Aggregate::Count(input)
            | Aggregate::Sum(input)
            | Aggregate::Min(input)
            | Aggregate::Max(input)
            | Aggregate::First(input)
            | Aggregate::Last(input)
            | Aggregate::ApproxCountDistinct(input)
            | Aggregate::CountDistinct(input)
            | Aggregate::SumDistinct(input)
            | Aggregate::AvgDistinct(input) => {
                *input = Named::Expression(Expression::Variable(path), Some(bound_output.clone()));
            }
            Aggregate::PercentileDisc(_, input, _) | Aggregate::ApproxPercentile(_, input, _) => {
                *input = Expression::Variable(path);
            }
            _ => unreachable!("only supported aggregate arguments can collide"),
        }
        Some(Named::Expression(expression, Some(bound_output)))
    }
}
