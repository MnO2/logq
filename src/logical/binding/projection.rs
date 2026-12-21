//! The columns of a `SELECT` list, identified by position.
//!
//! Names do not identify them: `SELECT id AS x, v AS x` has two columns called `x`. A row keeps one
//! value per slot, so the second takes the place of the first unless an enclosing set operation
//! gave each a slot of its own. [`Projection`] is the only place that knows which column a name
//! means and which columns the rows still hold.

use super::grouping::KeyId;
use super::{column, name_path, single_name};
use crate::common::unnamed_column;
use crate::logical::expr_match::{TableScope, read_from_scoped, same_expression, strip_bare_table, with_root};
use crate::logical::parser::{ParseError, ParseResult, array_constructor_names, path_name, qualified_star_prefix};
use crate::logical::types::{self, Named};
use crate::syntax::ast::{self, Expression, PathExpr, PathSegment, SelectExpression};
use hashbrown::{HashMap, HashSet};

/// A column of a `SELECT` list: its position there, which no alias changes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(in crate::logical) struct ProjectionId(usize);

impl ProjectionId {
    /// The index of the column in every list that has one entry per column.
    pub(in crate::logical) fn index(self) -> usize {
        self.0
    }
}

/// Where the value of an output column comes from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::logical) enum ColumnOrigin {
    /// The item, evaluated on a row of the rows below the `SELECT` list.
    Input,
    /// A `GROUP BY` key that the item returns unchanged, with what `GROUP BY` evaluates for it.
    Key(KeyId, Expression),
    /// Computed above a grouping, or by it.
    Grouping,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::logical) struct ProjectedColumn {
    /// What the query calls the column.
    pub(in crate::logical) name: String,
    /// The column of the projected rows that holds it: `name`, or a private one.
    pub(in crate::logical) slot: String,
    /// The item as the query writes it.
    pub(in crate::logical) source: Expression,
    pub(in crate::logical) origin: ColumnOrigin,
}

impl ProjectedColumn {
    pub(in crate::logical) fn new(name: String, source: Expression, origin: ColumnOrigin) -> Self {
        ProjectedColumn {
            slot: name.clone(),
            name,
            source,
            origin,
        }
    }

    /// The expression over input rows that the column equals, if there is one.
    fn input(&self) -> Option<&Expression> {
        match &self.origin {
            ColumnOrigin::Input => Some(&self.source),
            ColumnOrigin::Key(_, key) => Some(key),
            ColumnOrigin::Grouping => None,
        }
    }

    /// The input path that the column passes through unchanged, if it is one.
    pub(in crate::logical) fn input_path(&self) -> Option<&PathExpr> {
        match self.input() {
            Some(Expression::Column(path)) => Some(path),
            _ => None,
        }
    }
}

/// A `SELECT` list whose columns are all known.
#[derive(Debug, Clone, Default)]
pub(in crate::logical) struct Projection {
    columns: Vec<ProjectedColumn>,
    /// The last column of each name, which is the one that the name means.
    by_name: HashMap<String, usize>,
    /// The last column of each slot, which is the one that the rows hold.
    by_slot: HashMap<String, usize>,
}

impl Projection {
    pub(in crate::logical) fn new(columns: Vec<ProjectedColumn>) -> Self {
        let by_name = columns.iter().enumerate().map(|(at, c)| (c.name.clone(), at)).collect();
        let by_slot = columns.iter().enumerate().map(|(at, c)| (c.slot.clone(), at)).collect();
        Projection {
            columns,
            by_name,
            by_slot,
        }
    }

    /// The columns of a query below, which an enclosing `ORDER BY` reads as `(name, slot)`.
    pub(in crate::logical) fn of_output<'a>(columns: impl Iterator<Item = (&'a str, &'a str)>) -> Self {
        Self::new(
            columns
                .map(|(name, slot)| ProjectedColumn {
                    name: name.to_string(),
                    slot: slot.to_string(),
                    source: column(name),
                    origin: ColumnOrigin::Input,
                })
                .collect(),
        )
    }

    /// Give each column the slot at its position.
    pub(in crate::logical) fn set_slots(&mut self, slots: &[String]) {
        assert_eq!(slots.len(), self.columns.len(), "one slot per column");
        for (column, slot) in self.columns.iter_mut().zip(slots) {
            column.slot.clone_from(slot);
        }
        *self = Self::new(std::mem::take(&mut self.columns));
    }

    pub(in crate::logical) fn columns(&self) -> &[ProjectedColumn] {
        &self.columns
    }

    pub(in crate::logical) fn column(&self, id: ProjectionId) -> &ProjectedColumn {
        &self.columns[id.0]
    }

    pub(in crate::logical) fn slot(&self, id: ProjectionId) -> &str {
        &self.columns[id.0].slot
    }

    /// The column that `name` means: the last one of that name.
    pub(in crate::logical) fn named(&self, name: &str) -> Option<ProjectionId> {
        self.by_name.get(name).copied().map(ProjectionId)
    }

    /// The column that `ORDER BY <position>` means.
    pub(in crate::logical) fn at(&self, position: i64) -> ParseResult<ProjectionId> {
        let count = self.columns.len();
        match usize::try_from(position) {
            Ok(position) if (1..=count).contains(&position) => Ok(ProjectionId(position - 1)),
            _ => Err(ParseError::InvalidOrderBy(format!(
                "ORDER BY position {position} is out of range (1..={count})"
            ))),
        }
    }

    /// Whether the rows hold the column. A later one with the same slot takes its place.
    pub(in crate::logical) fn is_held(&self, id: ProjectionId) -> bool {
        self.by_slot[self.slot(id)] == id.0
    }

    /// The columns that a query around this one can name, in their order.
    pub(in crate::logical) fn meant_by_name(&self) -> impl Iterator<Item = &ProjectedColumn> {
        let columns = self.columns.iter().enumerate();
        columns.filter_map(|(index, column)| (self.by_name[&column.name] == index).then_some(column))
    }

    /// The columns that the rows hold, in their order.
    pub(in crate::logical) fn held(&self) -> impl DoubleEndedIterator<Item = ProjectionId> + '_ {
        (0..self.columns.len()).map(ProjectionId).filter(|&id| self.is_held(id))
    }

    /// The first column of the rows whose item is `expr`. Only for deterministic expressions:
    /// evaluated again, another one has another value.
    pub(in crate::logical) fn holding(&self, expr: &Expression, scope: &TableScope) -> Option<ProjectionId> {
        self.held()
            .find(|&id| same_expression(expr, &self.column(id).source, scope))
    }

    /// Where the projected rows hold what `path` means to `ORDER BY`, if they do.
    ///
    /// SQL looks a single name up among the output columns first, and any other path among the
    /// input's (DuckDB and PostgreSQL agree). Two kinds of input paths can be read from the output,
    /// which gives the same value and works where the input is gone: a path that is selected or
    /// leads into a selected one, and a path that starts with a column selected under its own name
    /// (`SELECT n ... ORDER BY n.x`) or computed under it.
    pub(in crate::logical) fn read(&self, path: &PathExpr, scope: &TableScope) -> Option<PathExpr> {
        if let Some(id) = single_name(path).and_then(|name| self.named(name)) {
            return Some(name_path(self.slot(id)));
        }
        let bare_table = scope.bare_table();
        let wanted = strip_bare_table(path, bare_table);
        let selected = |id: &ProjectionId| {
            let held = self.column(*id).input_path();
            held.is_some_and(|held| strip_bare_table(held, bare_table) == wanted)
        };
        if let Some(id) = self.held().rev().find(selected) {
            return Some(name_path(self.slot(id)));
        }
        let leads_into = |id: ProjectionId| {
            let held = self.column(id).input_path()?;
            read_from_scoped(self.slot(id), held, path, bare_table)
        };
        if let Some(path) = self.held().rev().find_map(leads_into) {
            return Some(path);
        }
        let first = first_name(path)?;
        let id = self.named(first)?;
        let holds_its_name = match self.column(id).input_path() {
            Some(held) => single_name(held) == Some(first),
            None => true,
        };
        (holds_its_name && !scope.is_qualified(path)).then(|| with_root(path, self.slot(id)))
    }

    /// [`Self::read`] where only the projected rows are in scope: `z[0]` cannot start with a table
    /// name, so it is the output column `z` there, as in DuckDB. `z.x` stays unknown if `z` is
    /// another column of the input.
    pub(in crate::logical) fn read_projected(&self, path: &PathExpr, scope: &TableScope) -> Option<PathExpr> {
        self.read(path, scope).or_else(|| {
            let Some(PathSegment::ArrayIndex(first, _)) = path.path_segments.first() else {
                return None;
            };
            Some(with_root(path, self.slot(self.named(first)?)))
        })
    }

    /// The projection that keeps the columns of the `SELECT` list and drops what the planner added.
    pub(in crate::logical) fn visible(&self) -> Vec<Named> {
        self.held().map(|id| pass_through(self.slot(id))).collect()
    }
}

/// `name` as it is.
pub(in crate::logical) fn pass_through(name: &str) -> Named {
    Named::Expression(types::Expression::Variable(name_path(name)), Some(name.to_string()))
}

/// The name that a path starts with.
pub(in crate::logical) fn first_name(path: &PathExpr) -> Option<&str> {
    match path.path_segments.first() {
        Some(PathSegment::AttrName(name) | PathSegment::ArrayIndex(name, _)) => Some(name),
        _ => None,
    }
}

/// A `SELECT` list with `*` or `t.*`, whose columns only the rows know.
#[derive(Debug, Default)]
pub(in crate::logical) struct StarList {
    /// Whether the list is `*` alone.
    pub(in crate::logical) pure: bool,
    /// Whether the list has an unqualified `*`.
    pub(in crate::logical) star: bool,
    /// The tables that `t.*` returns.
    pub(in crate::logical) expanded: HashSet<String>,
    /// The items that are not stars.
    pub(in crate::logical) written: Projection,
    /// Those after the last star, which no column of a star can replace.
    pub(in crate::logical) after_star: Projection,
}

/// The output columns of a block, as far as the query fixes them.
#[derive(Debug)]
pub(in crate::logical) enum SelectList {
    Static(Projection),
    Dynamic(StarList),
    /// The rows of a set operation whose branches have different or unknown columns.
    Unknown,
}

impl SelectList {
    /// The list of a block without a grouping. Call after the items have their names.
    pub(in crate::logical) fn of_scan(select: &ast::SelectClause, scope: &TableScope) -> Self {
        let input = |name: String, expr: &Expression| ProjectedColumn::new(name, expr.clone(), ColumnOrigin::Input);
        let items = match select {
            ast::SelectClause::SelectExpressions(items) => items,
            ast::SelectClause::ValueConstructor(value) => {
                let columns = match value {
                    ast::ValueConstructor::Expression(expr) => {
                        vec![input(path_name(expr).unwrap_or("_value").to_string(), expr)]
                    }
                    ast::ValueConstructor::TupleConstructor(tuple) => {
                        let fields = tuple.key_values.iter();
                        fields.map(|(name, expr)| input(name.clone(), expr)).collect()
                    }
                    ast::ValueConstructor::ArrayConstructor(array) => array_constructor_names(&array.values)
                        .into_iter()
                        .zip(&array.values)
                        .map(|(name, expr)| input(name, expr))
                        .collect(),
                };
                return SelectList::Static(Projection::new(columns));
            }
        };
        let mut list = StarList {
            pure: matches!(items.as_slice(), [SelectExpression::Star]),
            ..StarList::default()
        };
        let mut has_star = false;
        let mut written = Vec::new();
        let mut before_star = 0;
        for (position, item) in items.iter().enumerate() {
            if let Some(prefix) = qualified_star_prefix(item) {
                has_star = true;
                before_star = written.len();
                list.expanded.extend(
                    single_name(&prefix)
                        .filter(|name| scope.tables.contains(*name))
                        .map(str::to_string),
                );
                continue;
            }
            match item {
                SelectExpression::Star => {
                    has_star = true;
                    list.star = true;
                    before_star = written.len();
                }
                SelectExpression::Expression(expr, _) => written.push(input(item_name(item, position), expr)),
            }
        }
        if !has_star {
            return SelectList::Static(Projection::new(written));
        }
        list.after_star = Projection::new(written[before_star..].to_vec());
        list.written = Projection::new(written);
        SelectList::Dynamic(list)
    }

    pub(in crate::logical) fn projection(&self) -> Option<&Projection> {
        match self {
            SelectList::Static(projection) => Some(projection),
            SelectList::Dynamic(_) | SelectList::Unknown => None,
        }
    }
}

/// What the result calls a `SELECT` item: its alias, the attribute that its path ends in, or its
/// position.
pub(in crate::logical) fn item_name(item: &SelectExpression, position: usize) -> String {
    let own = match item {
        SelectExpression::Expression(expr, alias) => alias.as_deref().or_else(|| path_name(expr)),
        SelectExpression::Star => None,
    };
    own.map_or_else(|| unnamed_column(position), str::to_string)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn path(text: &str) -> PathExpr {
        let segment = |name: &str| match name.split_once('[') {
            Some((name, index)) => {
                PathSegment::ArrayIndex(name.to_string(), index.trim_end_matches(']').parse().unwrap())
            }
            None => PathSegment::AttrName(name.to_string()),
        };
        PathExpr::new(text.split('.').map(segment).collect())
    }

    /// Columns `(name, source path)`; without a path, one that a grouping computes.
    fn projection(list: &[(&str, Option<&str>)]) -> Projection {
        let column = |(name, source): &(&str, Option<&str>)| {
            let (source, origin) = match source {
                Some(source) => (Expression::Column(path(source)), ColumnOrigin::Input),
                None => (Expression::Value(ast::Value::Null), ColumnOrigin::Grouping),
            };
            ProjectedColumn::new(name.to_string(), source, origin)
        };
        Projection::new(list.iter().map(column).collect())
    }

    fn read(projection: &Projection, text: &str) -> Option<PathExpr> {
        projection.read(&path(text), &TableScope::default())
    }

    #[test]
    fn a_name_is_its_last_column_and_a_position_is_the_one_that_stands_there() {
        let list = projection(&[("x", Some("id")), ("k", Some("k")), ("x", Some("v"))]);
        let first = list.at(1).unwrap();
        let last = list.named("x").unwrap();
        assert_ne!(first, last);
        assert_eq!(list.at(3).unwrap(), last);
        assert!(!list.is_held(first) && list.is_held(last));
        let held: Vec<_> = list.held().map(|id| list.slot(id)).collect();
        assert_eq!(held, ["k", "x"]);
        for position in [i64::MIN, -1, 0, 4, i64::MAX] {
            assert!(
                matches!(list.at(position), Err(ParseError::InvalidOrderBy(_))),
                "{position}"
            );
        }
    }

    #[test]
    fn columns_with_slots_of_their_own_are_all_held() {
        let mut list = projection(&[("a", Some("o")), ("a", Some("y"))]);
        list.set_slots(&["s0".into(), "s1".into()]);
        assert_eq!(list.held().count(), 2);
        // The name is still the last column. The path of the first one leads to its slot.
        assert_eq!(read(&list, "a"), Some(path("s1")));
        assert_eq!(read(&list, "o"), Some(path("s0")));
        assert_eq!(read(&list, "o.p"), Some(path("s0.p")));
        assert_eq!(list.visible(), [pass_through("s0"), pass_through("s1")]);
        let named: Vec<_> = list.meant_by_name().map(|column| column.slot.as_str()).collect();
        assert_eq!(named, ["s1"], "a query around it can name the last one only");
    }

    #[test]
    fn single_names_are_output_columns_first() {
        // SELECT v AS id, id AS v ... ORDER BY v
        let list = projection(&[("id", Some("v")), ("v", Some("id"))]);
        assert_eq!(read(&list, "v"), Some(path("v")));
    }

    #[test]
    fn selected_paths_are_read_from_their_output_column() {
        // SELECT id, n.x ... ORDER BY n.x; SELECT k AS kk ... GROUP BY k ORDER BY k
        let selected = projection(&[("id", Some("id")), ("x", Some("n.x"))]);
        assert_eq!(read(&selected, "n.x"), Some(path("x")));
        let renamed = projection(&[("kk", Some("k")), ("c", None)]);
        assert_eq!(read(&renamed, "k"), Some(path("kk")));
        // SELECT v AS x, id AS x ... ORDER BY v: the row's `x` is `id`.
        let repeated = projection(&[("x", Some("v")), ("x", Some("id"))]);
        assert_eq!(read(&repeated, "v"), None);
    }

    #[test]
    fn paths_into_a_column_need_it_under_its_own_name() {
        let list = projection(&[("n", Some("n")), ("w", Some("m")), ("f", None)]);
        assert_eq!(read(&list, "n.x"), Some(path("n.x")));
        assert_eq!(read(&list, "f.x"), Some(path("f.x")));
        assert_eq!(read(&list, "m.x"), Some(path("w.x")));
        // `w` is not the input's `w`; with an index it can be nothing else above a DISTINCT.
        assert_eq!(read(&list, "w.x"), None);
        assert_eq!(read(&list, "w[0]"), None);
        let scope = TableScope::default();
        assert_eq!(list.read_projected(&path("w.x"), &scope), None);
        assert_eq!(list.read_projected(&path("w[0]"), &scope), Some(path("w[0]")));
        assert_eq!(read(&list, "v"), None);
    }

    #[test]
    fn only_the_items_after_the_last_star_are_certain() {
        let list = |text: &str| {
            let text = format!("select {text} from it as t");
            let (rest, query) = crate::syntax::parser::query(&text).unwrap();
            assert!(rest.trim().is_empty());
            let ast::Query::Select(query) = query else {
                unreachable!()
            };
            SelectList::of_scan(&query.select_clause, &TableScope::from_query(&query))
        };
        let names = |projection: &Projection| -> Vec<String> {
            projection.columns().iter().map(|column| column.name.clone()).collect()
        };
        let SelectList::Dynamic(stars) = list("id as a, *, v as b, t.*, s as c") else {
            panic!("a list with a star")
        };
        assert_eq!(names(&stars.written), ["a", "b", "c"]);
        assert_eq!(names(&stars.after_star), ["c"]);
        assert!(stars.star && stars.expanded.contains("t") && !stars.pure);
        assert!(matches!(list("*"), SelectList::Dynamic(stars) if stars.pure));
        assert!(matches!(list("t.*"), SelectList::Dynamic(stars) if !stars.pure));
        // `n.* AS values` is an array, and no star.
        assert!(
            matches!(list("n.* as values, id"), SelectList::Static(columns) if names(&columns) == ["values", "id"])
        );
    }
}
