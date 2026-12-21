//! Binding: from the names a query block writes to the columns they mean.
//!
//! A `SELECT` block works on up to three kinds of rows, and a name means something else on each:
//!
//! | Rows | Columns | Read by |
//! | --- | --- | --- |
//! | input | what `FROM` and `WHERE` leave | `GROUP BY`, aggregate arguments, `SELECT` without a grouping |
//! | group | the keys and what the grouping computes ([`grouping`]) | `HAVING`, `SELECT` above a grouping |
//! | projected | the `SELECT` list ([`projection`]) | `DISTINCT`, `ORDER BY`, the result |
//!
//! Every name is looked up once, as the query writes it, and becomes an identity: a [`grouping::KeyId`], a
//! [`projection::ProjectionId`] or a computed column of the grouping. What the plan reads afterwards is a
//! [`Bound`] expression, whose columns are physical columns of the rows it is evaluated on.
//! Nothing looks a bound column up again, so its name can be anything that is unique on those rows:
//! `SELECT id AS x, count(*) AS id ... GROUP BY id` has a key called `x` and a count called `id`,
//! and no clause can take one for the other.
//!
//! Who decides what:
//! - which output column a name or a position means, and which columns the rows still hold when
//!   names repeat: [`Projection`];
//! - what a key is, what it is called and where each clause looks a name up: [`grouping`]
//!   (`Clause::tiers` is the one table of the clauses' rules);
//! - `ORDER BY` beside a `SELECT` list without a grouping, which can read input rows and projected
//!   ones: `parser/post_select.rs`;
//! - names that no query can write or see: [`PrivateNames`], [`Bound`].

pub(in crate::logical) mod grouping;
pub(in crate::logical) mod projection;

pub(in crate::logical) use grouping::{
    GroupedBlock, GroupedSelect, check_no_aggregates_without_grouping, has_aggregate, is_grouped,
};
pub(in crate::logical) use projection::{ProjectedColumn, Projection, SelectList, StarList};

use super::expr_match::collect_select_identifiers;
use crate::syntax::ast::{self, Expression, PathExpr, PathSegment};
use hashbrown::{HashMap, HashSet};

/// An expression whose columns are physical columns of the rows it is evaluated on. Lower it with
/// `parser::bound_ctx`, which reads them as they are.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::logical) struct Bound(pub(in crate::logical) Expression);

/// A sort key of a block whose `ORDER BY` can read projected rows only.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::logical) enum SortKey {
    /// A column of the projected rows, or a path into one.
    Column(PathExpr),
    /// An expression over columns of the projected rows.
    Expression(Bound),
}

/// What the planner adds a column to the rows of a block for. `explain` shows it in the name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(in crate::logical) enum PrivateColumn {
    /// A `GROUP BY` key that has no name of its own in the group rows.
    Key,
    /// An aggregate, or the `GROUP AS` variable, that no output column returns as it is.
    Computed,
    /// The argument of an aggregate.
    AggregateInput,
    /// A sort key that no output column holds.
    Sort,
}

impl PrivateColumn {
    /// The prefix of the names and the first number.
    const fn label(self) -> (&'static str, usize) {
        match self {
            PrivateColumn::Key => ("__logq_gk_", 1),
            PrivateColumn::Computed => ("__logq_agg_", 1),
            PrivateColumn::AggregateInput => ("__logq_aggregate_input_", 1),
            PrivateColumn::Sort => ("__order_", 0),
        }
    }
}

/// Names for the columns that the planner adds to the rows of one block. No identifier of the
/// block is ever handed out, and no name twice.
#[derive(Debug, Default)]
pub(in crate::logical) struct PrivateNames {
    taken: HashSet<String>,
    next: HashMap<PrivateColumn, usize>,
}

impl PrivateNames {
    /// Call after the `SELECT` items have their names.
    pub(in crate::logical) fn for_select(query: &ast::SelectStatement) -> Self {
        let mut names = Self::default();
        collect_select_identifiers(query, false, &mut names.taken);
        names
    }

    pub(in crate::logical) fn reserve<'a>(&mut self, names: impl IntoIterator<Item = &'a str>) {
        self.taken.extend(names.into_iter().map(str::to_string));
    }

    pub(in crate::logical) fn fresh(&mut self, column: PrivateColumn) -> String {
        let (prefix, first) = column.label();
        let next = self.next.entry(column).or_insert(first);
        loop {
            let name = format!("{prefix}{next}");
            *next += 1;
            if self.taken.insert(name.clone()) {
                return name;
            }
        }
    }
}

/// The path that is one name.
pub(in crate::logical) fn name_path(name: &str) -> PathExpr {
    PathExpr::new(vec![PathSegment::AttrName(name.to_string())])
}

/// The name that a path is, if it is one name.
pub(in crate::logical) fn single_name(path: &PathExpr) -> Option<&str> {
    match path.path_segments.as_slice() {
        [PathSegment::AttrName(name)] => Some(name),
        _ => None,
    }
}

pub(in crate::logical) fn column(name: &str) -> Expression {
    Expression::Column(name_path(name))
}

/// A path as the query writes it, for error messages.
pub(in crate::logical) fn display(path: &PathExpr) -> String {
    let mut text = String::new();
    for (position, segment) in path.path_segments.iter().enumerate() {
        match segment {
            PathSegment::AttrName(name) | PathSegment::ArrayIndex(name, _) => {
                if position > 0 && !name.is_empty() {
                    text.push('.');
                }
                text.push_str(name);
                if let PathSegment::ArrayIndex(_, index) = segment {
                    text.push_str(&format!("[{index}]"));
                }
            }
            PathSegment::Wildcard => text.push_str("[*]"),
            PathSegment::WildcardAttr => text.push_str(".*"),
            PathSegment::Hidden(name) => text.push_str(&format!("hidden({name})")),
        }
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn private_names_avoid_what_the_block_writes_and_each_other() {
        let mut names = PrivateNames::default();
        names.reserve(["__order_0", "__order_2"]);
        assert_eq!(names.fresh(PrivateColumn::Sort), "__order_1");
        assert_eq!(names.fresh(PrivateColumn::Sort), "__order_3");
        assert_eq!(names.fresh(PrivateColumn::Computed), "__logq_agg_1");
        assert_eq!(names.fresh(PrivateColumn::Computed), "__logq_agg_2");
    }

    #[test]
    fn paths_display_as_written() {
        let key = PathExpr::new(vec![
            PathSegment::AttrName("a".into()),
            PathSegment::ArrayIndex("b".into(), 2),
            PathSegment::AttrName("c".into()),
        ]);
        assert_eq!(display(&key), "a.b[2].c");
    }
}
