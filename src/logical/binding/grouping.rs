//! Blocks that group rows: what a group has, and what a name in each clause above it means.
//!
//! Every grouped block is planned the same way: a grouping that computes the keys and each
//! different aggregate once, `HAVING` on its rows, and a projection to the `SELECT` list. The
//! projection is left out where the grouping returns just that list
//! ([`GroupedBlock::is_grouping_itself`]), so `SELECT k, count(*) ... GROUP BY k` costs no step.

use super::projection::{ColumnOrigin, ProjectedColumn, Projection, ProjectionId, first_name, item_name};
use super::{Bound, PrivateColumn, PrivateNames, SortKey, column, display, name_path, single_name};
use crate::execution::log_schema::LogSchema;
use crate::functions::FunctionRegistry;
use crate::logical::expr_match::{
    TableScope, expr_is_deterministic, is_self_named_qualified, read_from_scoped, same_expression, with_root,
};
use crate::logical::parser::{ParseError, ParseResult, is_aggregate_name, path_name, qualified_star_prefix};
use crate::syntax::ast::{self, Expression, PathExpr, SelectExpression};
use hashbrown::{HashMap, HashSet};

/// A `GROUP BY` key: its position there.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(in crate::logical) struct KeyId(usize);

#[derive(Debug, Clone)]
pub(in crate::logical) struct GroupKey {
    /// What `GROUP BY` evaluates on a row of the input.
    pub(in crate::logical) expr: Expression,
    /// The column of the group rows that holds the key.
    pub(in crate::logical) column: String,
    /// The name that `GROUP BY` gives the key: `u` in `GROUP BY upper(s) AS u`.
    as_name: Option<String>,
    /// The attribute that the key's path ends in: `p` in `GROUP BY o.p`. Not set where `p` is a
    /// column of its own beside it (`t.p` in a join), or where the query names the key.
    implied_name: Option<String>,
}

/// The names that `SELECT` gives the keys: `a` and `z` in `SELECT id AS a, id AS z ... GROUP BY id`.
///
/// A key has as many of them as there are items that return it, wherever these stand, so the names
/// are kept here and not with the key: a key that kept one of them lost the others, and which one
/// it kept depended on the order of the items. An item gives its alias to the key that the item
/// itself is to `SELECT` ([`key_itself`]), so an alias never means anything but what its item returns.
#[derive(Debug, Default)]
struct KeyAliases(HashMap<String, KeyId>);

impl KeyAliases {
    fn of(items: &[SelectExpression], keys: &[GroupKey], scope: &TableScope) -> Self {
        let mut aliases: HashMap<String, KeyId> = HashMap::new();
        for item in items {
            let SelectExpression::Expression(expr, Some(alias)) = item else {
                continue;
            };
            let Some(key) = key_itself(find_key(expr, keys, scope)) else {
                continue;
            };
            // Two items can give one alias to two keys. It then means the first of them in
            // GROUP BY, whichever item stands first.
            let held = aliases.entry_ref(alias.as_str()).or_insert(key);
            *held = key.min(*held);
        }
        KeyAliases(aliases)
    }

    /// The key that `SELECT` calls `name`.
    fn named(&self, name: &str) -> Option<KeyId> {
        self.0.get(name).copied()
    }
}

/// Something that the grouping computes beside its keys.
#[derive(Debug, Clone)]
pub(in crate::logical) struct Computed {
    /// An aggregate call, or the `GROUP AS` variable.
    pub(in crate::logical) call: Expression,
    /// The column of the group rows that holds it.
    pub(in crate::logical) column: String,
    canonical: Expression,
}

/// A clause that reads group rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Clause {
    Select,
    Having,
    OrderBy,
    DistinctOrderBy,
}

/// A place where a clause looks for what a name or an expression means.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Tier {
    /// A `GROUP BY` expression, a path into one, or the name that `GROUP BY ... AS` gives it.
    Key,
    /// An alias that `SELECT` gives a key ([`KeyAliases`]).
    KeyAlias,
    /// The last attribute of a key's path, if only one key ends in it.
    ImpliedKeyName,
    /// The `GROUP AS` variable.
    GroupAs,
    /// An output column. A name that is one is looked up no further.
    Output,
}

impl Clause {
    /// Where the clause looks, in this order. The clauses differ on purpose:
    /// - `SELECT` cannot see its own columns, but a key goes by each of its aliases there;
    /// - a name that `GROUP BY` or `GROUP AS` gives comes before one that is only implied;
    /// - `HAVING` finds the key `id` before the output column `id`, as SQL does;
    /// - so does an expression in `ORDER BY`. A name that is the whole sort key is the output
    ///   column first ([`GroupedSelect::bind_order_by`]);
    /// - above `DISTINCT` the groups are gone, so a key counts only if it is returned.
    const fn tiers(self) -> &'static [Tier] {
        match self {
            Clause::Select => &[Tier::Key, Tier::GroupAs, Tier::KeyAlias, Tier::ImpliedKeyName],
            Clause::Having => &[Tier::Key, Tier::GroupAs, Tier::Output, Tier::ImpliedKeyName],
            Clause::OrderBy => &[Tier::Key, Tier::Output, Tier::ImpliedKeyName],
            Clause::DistinctOrderBy => &[Tier::Key, Tier::Output],
        }
    }
}

/// What an expression above a grouping means. The path starts at the thing it names.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Meaning {
    Key(KeyId, PathExpr),
    GroupAs(PathExpr),
    Output(ProjectionId, PathExpr),
}

/// A column that `ORDER BY` reads and `SELECT` does not return. The projection computes it beside
/// the `SELECT` list, and the block drops it at the end.
#[derive(Debug, Clone)]
pub(in crate::logical) struct Carried {
    pub(in crate::logical) expr: Bound,
    pub(in crate::logical) column: String,
}

/// A sort key with its direction. An error waits until `ORDER BY` is planned, so that it does not
/// hide one of a clause that SQL evaluates before.
pub(in crate::logical) type SortTerm = (ParseResult<SortKey>, ast::Ordering);

/// A `SELECT` block that groups rows, with every name bound.
#[derive(Debug)]
pub(in crate::logical) struct GroupedBlock {
    pub(in crate::logical) keys: Vec<GroupKey>,
    pub(in crate::logical) group_as: Option<String>,
    pub(in crate::logical) computed: Vec<Computed>,
    pub(in crate::logical) projection: Projection,
    /// The columns of `projection`, as expressions over group rows.
    pub(in crate::logical) items: Vec<Bound>,
    pub(in crate::logical) distinct: bool,
    pub(in crate::logical) having: Option<Bound>,
    /// The first name in `HAVING` that a group does not have.
    pub(in crate::logical) unknown_in_having: Option<PathExpr>,
    pub(in crate::logical) order_by: Option<Vec<SortTerm>>,
    pub(in crate::logical) carried: Vec<Carried>,
}

/// Binds the names of a [`GroupedBlock`].
pub(in crate::logical) struct GroupedSelect<'a> {
    scope: &'a TableScope,
    registry: &'a FunctionRegistry,
    names: &'a mut PrivateNames,
    key_aliases: KeyAliases,
    block: GroupedBlock,
}

fn visit(expression: &Expression, visitor: &mut impl FnMut(&Expression)) {
    visitor(expression);
    expression.for_each_child(|child| visit(child, visitor));
}

/// The name and arguments of an aggregate call.
fn aggregate_call_parts(expression: &Expression) -> Option<(&str, &[SelectExpression])> {
    match expression {
        Expression::FuncCall(name, args, _, _) | Expression::DistinctFuncCall(name, args, _)
            if is_aggregate_name(name) =>
        {
            Some((name.as_str(), args.as_slice()))
        }
        _ => None,
    }
}

pub(in crate::logical) fn has_aggregate(expression: &Expression) -> bool {
    let mut found = false;
    visit(expression, &mut |child| found |= aggregate_call_parts(child).is_some());
    found
}

/// Whether `expression` reads the input's column `name`, with or without the table before it.
fn reads_column(expression: &Expression, name: &str, scope: &TableScope) -> bool {
    let mut found = false;
    visit(expression, &mut |child| {
        found |= matches!(child, Expression::Column(path) if scope.column_name(path) == Some(name));
    });
    found
}

/// Whether `expression` reads the `GROUP AS` variable.
fn reads_group(expression: &Expression, group_as: Option<&str>, scope: &TableScope) -> bool {
    let mut found = false;
    visit(expression, &mut |child| {
        found |= matches!(child, Expression::Column(path)
            if group_as.is_some() && scope.unqualified_root(path) == group_as);
    });
    found
}

/// Whether the block groups rows: with `GROUP BY`, or all of them for an aggregate in `SELECT`.
pub(in crate::logical) fn is_grouped(query: &ast::SelectStatement) -> bool {
    let ast::SelectClause::SelectExpressions(items) = &query.select_clause else {
        return false;
    };
    let is_aggregate = |item: &SelectExpression| matches!(item, SelectExpression::Expression(e, _) if has_aggregate(e));
    query.group_by_exprs_opt.is_some() || items.iter().any(is_aggregate)
}

fn check_no_nested_aggregates(expression: &Expression) -> ParseResult<()> {
    let (arguments, within) = match expression {
        Expression::FuncCall(_, arguments, within, _) => (arguments, within.as_ref()),
        Expression::DistinctFuncCall(_, arguments, _) => (arguments, None),
        _ => return Ok(()),
    };
    let arguments = arguments.iter().filter_map(|argument| match argument {
        SelectExpression::Expression(inner, _) => Some(&**inner),
        SelectExpression::Star => None,
    });
    let mut inner = arguments.chain(within.map(|within| &within.ordering_term.expr));
    if inner.any(has_aggregate) {
        return Err(ParseError::InvalidArguments(
            "nested aggregate functions are not supported".into(),
        ));
    }
    Ok(())
}

/// The errors of a block that groups nothing: aggregates in `HAVING` and `ORDER BY`, and a `GROUP BY`
/// that `SELECT VALUE` has no use for.
pub(in crate::logical) fn check_no_aggregates_without_grouping(query: &ast::SelectStatement) -> ParseResult<()> {
    fn check(expr: &Expression, error: &impl Fn() -> ParseError) -> ParseResult<()> {
        if aggregate_call_parts(expr).is_some() {
            check_no_nested_aggregates(expr)?;
            return Err(error());
        }
        expr.try_for_each_child(|child| check(child, error))
    }
    let is_value = matches!(query.select_clause, ast::SelectClause::ValueConstructor(_));
    if let Some(having) = &query.having_expr_opt {
        check(&having.expr, &|| {
            ParseError::InvalidHaving(
                if is_value {
                    "HAVING aggregates are not supported with SELECT VALUE"
                } else {
                    "HAVING aggregates require an explicit GROUP BY or an aggregate in SELECT"
                }
                .into(),
            )
        })?;
    }
    for term in query.order_by_expr_opt.iter().flat_map(|order| &order.ordering_terms) {
        check(&term.expr, &|| {
            ParseError::InvalidOrderBy(
                "ORDER BY aggregates require an explicit GROUP BY or an aggregate in SELECT".into(),
            )
        })?;
    }
    if query.group_by_exprs_opt.is_some() {
        return Err(ParseError::InvalidSelectValue(
            "GROUP BY is not supported with SELECT VALUE".into(),
        ));
    }
    Ok(())
}

/// Function names ignore case, so two spellings of one aggregate share a column.
fn canonical_aggregate(expression: &Expression) -> Expression {
    let mut expression = expression.clone();
    if let Expression::FuncCall(name, _, _, _) | Expression::DistinctFuncCall(name, _, _) = &mut expression {
        name.make_ascii_lowercase();
    }
    expression
}

/// The `SELECT` list of a block that groups rows.
fn select_items(query: &ast::SelectStatement) -> &[SelectExpression] {
    match &query.select_clause {
        ast::SelectClause::SelectExpressions(items) => items,
        ast::SelectClause::ValueConstructor(_) => unreachable!("SELECT VALUE groups nothing"),
    }
}

/// The item that `GROUP BY name` means, or `None` if it means a column of the input.
///
/// It is the item with that alias, if a grouping can have it as a key: not an aggregate, and not
/// something of the `GROUP AS` variable. But `SELECT k + 1 AS k ... GROUP BY k` groups by the
/// input's `k`, as in SQL: an item that the result calls `name` reads that column itself. A format
/// that has the column settles it too. Nothing else in the query does. Rows without a schema do not
/// tell which fields they have, and a condition in `WHERE` that reads one of them must not change
/// what the groups are.
fn item_of_alias<'q>(
    name: &str,
    query: &'q ast::SelectStatement,
    scope: &TableScope,
    fixed_schema: Option<&LogSchema>,
) -> Option<&'q Expression> {
    if fixed_schema.is_some_and(|schema| schema.field_index(name).is_some()) {
        return None;
    }
    let group_as = query.group_by_exprs_opt.as_ref()?.group_as_clause.as_deref();
    let mut meant = None;
    for item in select_items(query) {
        let SelectExpression::Expression(expr, alias) = item else {
            continue;
        };
        if alias.as_deref().or_else(|| path_name(expr)) != Some(name) {
            continue;
        }
        if reads_column(expr, name, scope) {
            return None;
        }
        if meant.is_none() && alias.is_some() && !has_aggregate(expr) && !reads_group(expr, group_as, scope) {
            meant = Some(&**expr);
        }
    }
    meant
}

/// The keys of `GROUP BY`. Their columns get names later ([`name_key_columns`]), and what `SELECT`
/// calls them is no part of them ([`KeyAliases`]).
fn resolve_keys(query: &ast::SelectStatement, scope: &TableScope, fixed_schema: Option<&LogSchema>) -> Vec<GroupKey> {
    let Some(group_by) = &query.group_by_exprs_opt else {
        return Vec::new();
    };
    let resolve = |reference: &ast::GroupByReference| {
        let item = match &reference.column_expr {
            Expression::Column(path) if reference.as_clause.is_none() && !reference.is_item => {
                single_name(path).and_then(|name| item_of_alias(name, query, scope, fixed_schema))
            }
            _ => None,
        };
        let expr = item.unwrap_or(&reference.column_expr).clone();
        // In a join, `t.p` and `p` are different expressions, and so are `t.t` and `t`.
        let is_qualified = matches!(&expr, Expression::Column(path)
            if is_self_named_qualified(path, scope.bare_table())
                || (scope.bare_table().is_none() && scope.is_qualified(path)));
        let implied_name = (reference.as_clause.is_none() && item.is_none() && !is_qualified)
            .then(|| path_name(&expr).map(str::to_string))
            .flatten();
        GroupKey {
            expr,
            column: String::new(),
            as_name: reference.as_clause.clone(),
            implied_name,
        }
    };
    group_by.exprs.iter().map(resolve).collect()
}

/// The `GROUP BY` key that `expr` is or leads into, with the path from the key.
fn find_key(expr: &Expression, keys: &[GroupKey], scope: &TableScope) -> Option<(KeyId, PathExpr)> {
    if let Expression::Column(path) = expr {
        // After `GROUP BY k + 1 AS v`, `v` is no longer the input's `v`.
        let named = |name| keys.iter().position(|key| key.as_name.as_deref() == Some(name));
        if let Some(key) = scope.unqualified_root(path).and_then(named) {
            return Some((KeyId(key), path.clone()));
        }
    }
    if let Some(key) = keys.iter().position(|key| same_expression(expr, &key.expr, scope)) {
        return Some((KeyId(key), name_path("")));
    }
    let Expression::Column(path) = expr else {
        return None;
    };
    keys.iter().enumerate().find_map(|(key, held)| match &held.expr {
        Expression::Column(held) => Some((KeyId(key), read_from_scoped("", held, path, scope.bare_table())?)),
        _ => None,
    })
}

/// The key that an expression is as a whole, of what [`find_key`] says about it.
fn key_itself(found: Option<(KeyId, PathExpr)>) -> Option<KeyId> {
    found.and_then(|(key, path)| single_name(&path).map(|_| key))
}

/// Name the key columns. A key is called like the output column that returns it, if only that one
/// has the name, so that a grouping that returns the `SELECT` list needs no projection. Another
/// key is called like its path, or gets a private name. The names are seen by `explain` only.
fn name_key_columns(
    keys: &mut [GroupKey],
    columns: &[ProjectedColumn],
    name_counts: &HashMap<String, usize>,
    names: &mut PrivateNames,
) {
    let mut taken: HashSet<String> = columns.iter().map(|column| column.name.clone()).collect();
    for (index, key) in keys.iter_mut().enumerate() {
        let returned = columns
            .iter()
            .find(|column| matches!(&column.origin, ColumnOrigin::Key(id, _) if id.0 == index))
            .map(|column| column.name.as_str())
            .filter(|name| name_counts[*name] == 1);
        key.column = match (returned, path_name(&key.expr)) {
            (Some(name), _) => name.to_string(),
            (None, Some(name)) if taken.insert(name.to_string()) => name.to_string(),
            (None, _) => names.fresh(PrivateColumn::Key),
        };
    }
}

impl GroupedBlock {
    /// The columns of the group rows, in the order in which a `GroupBy` node returns them.
    fn group_columns(&self) -> impl Iterator<Item = &str> {
        let keys = self.keys.iter().map(|key| key.column.as_str());
        keys.chain(self.computed.iter().map(|computed| computed.column.as_str()))
    }

    /// Whether the group rows are the projected rows: the same columns, in the same order, under
    /// the same names.
    pub(in crate::logical) fn is_grouping_itself(&self) -> bool {
        let items = self
            .projection
            .columns()
            .iter()
            .map(|column| column.slot.as_str())
            .zip(&self.items);
        let carried = self
            .carried
            .iter()
            .map(|carried| (carried.column.as_str(), &carried.expr));
        let mut projected = items.chain(carried).map(|(name, expr)| match &expr.0 {
            Expression::Column(path) if single_name(path) == Some(name) => Some(name),
            _ => None,
        });
        let mut group = self.group_columns();
        loop {
            match (group.next(), projected.next()) {
                (None, None) => return true,
                (Some(column), Some(Some(name))) if column == name => {}
                _ => return false,
            }
        }
    }
}

impl<'a> GroupedSelect<'a> {
    /// Bind `GROUP BY` and `SELECT`. The caller can give the columns of the projection slots of their
    /// own before [`Self::bind_clauses`]. Call after the items have their names.
    pub(in crate::logical) fn bind_select(
        query: &ast::SelectStatement,
        scope: &'a TableScope,
        fixed_schema: Option<&LogSchema>,
        registry: &'a FunctionRegistry,
        names: &'a mut PrivateNames,
    ) -> ParseResult<Self> {
        let mut binder = Self::of_keys(query, scope, fixed_schema, registry, names);
        binder.bind_list(select_items(query))?;
        Ok(binder)
    }

    /// The binder of a block whose keys are resolved and have their aliases.
    fn of_keys(
        query: &ast::SelectStatement,
        scope: &'a TableScope,
        fixed_schema: Option<&LogSchema>,
        registry: &'a FunctionRegistry,
        names: &'a mut PrivateNames,
    ) -> Self {
        let items = select_items(query);
        let group_by = query.group_by_exprs_opt.as_ref();
        let block = GroupedBlock {
            keys: resolve_keys(query, scope, fixed_schema),
            group_as: group_by.and_then(|group_by| group_by.group_as_clause.clone()),
            computed: Vec::new(),
            projection: Projection::default(),
            items: Vec::with_capacity(items.len()),
            distinct: query.distinct,
            having: None,
            unknown_in_having: None,
            order_by: None,
            carried: Vec::new(),
        };
        GroupedSelect {
            scope,
            registry,
            names,
            key_aliases: KeyAliases::of(items, &block.keys, scope),
            block,
        }
    }

    /// Bind the `SELECT` list: which column each item is, and what it reads from a group row.
    fn bind_list(&mut self, items: &[SelectExpression]) -> ParseResult<()> {
        let mut columns = Vec::with_capacity(items.len());
        for (position, item) in items.iter().enumerate() {
            // No star is a key: it would need a known list of columns.
            let expr = match item {
                SelectExpression::Expression(expr, _) if qualified_star_prefix(item).is_none() => &**expr,
                _ => return Err(ParseError::GroupByFieldsMismatch),
            };
            let key = match self.look_up(Clause::Select, expr) {
                Some(Meaning::Key(id, path)) => key_itself(Some((id, path))),
                _ => None,
            };
            let alias = match (item, key) {
                (SelectExpression::Expression(_, None), Some(KeyId(key))) => self.block.keys[key].as_name.clone(),
                _ => None,
            };
            let name = alias.unwrap_or_else(|| item_name(item, position));
            let origin = match key {
                Some(id) => ColumnOrigin::Key(id, self.block.keys[id.0].expr.clone()),
                None => ColumnOrigin::Grouping,
            };
            columns.push(ProjectedColumn::new(name, expr.clone(), origin));
        }
        let mut name_counts: HashMap<String, usize> = HashMap::with_capacity(columns.len());
        for column in &columns {
            *name_counts.entry_ref(column.name.as_str()).or_default() += 1;
        }
        name_key_columns(&mut self.block.keys, &columns, &name_counts, self.names);
        self.block.projection = Projection::new(columns);
        for index in 0..self.block.projection.columns().len() {
            let item = &self.block.projection.columns()[index];
            // The grouping calls an aggregate like the column that returns it, as it does a key.
            let own_name = (name_counts[&item.name] == 1).then(|| item.name.clone());
            let bound = self.bind_item(item.source.clone(), own_name.as_deref())?;
            self.block.items.push(Bound(bound));
        }
        Ok(())
    }

    pub(in crate::logical) fn projection_mut(&mut self) -> &mut Projection {
        &mut self.block.projection
    }

    /// Bind `HAVING`, `DISTINCT` and `ORDER BY`.
    pub(in crate::logical) fn bind_clauses(mut self, query: &ast::SelectStatement) -> ParseResult<GroupedBlock> {
        // Rows that hold every key are distinct already (`dedup_groups_of_returned_keys` in
        // `lean/Logq/Distinct.lean`), and ORDER BY can then use whatever a group has.
        if self.block.distinct {
            self.block.distinct = !(0..self.block.keys.len()).all(|key| self.returning(KeyId(key)).is_some());
        }
        if let Some(having) = &query.having_expr_opt {
            let mut expr = having.expr.clone();
            self.bind_having(&mut expr)?;
            self.block.having = Some(Bound(expr));
        }
        if let Some(order) = &query.order_by_expr_opt {
            let mut terms = Vec::with_capacity(order.ordering_terms.len());
            for term in &order.ordering_terms {
                terms.push((self.bind_order_by(&term.expr), term.ordering));
            }
            self.block.order_by = Some(terms);
        }
        Ok(self.block)
    }

    /// The first place among the clause's tiers that knows `expr`. A path is what the name that it
    /// starts with is.
    fn look_up(&self, clause: Clause, expr: &Expression) -> Option<Meaning> {
        let path = match expr {
            Expression::Column(path) => Some(path),
            _ => None,
        };
        let root = path.and_then(|path| self.scope.unqualified_root(path));
        clause.tiers().iter().find_map(|tier| match tier {
            Tier::Key => find_key(expr, &self.block.keys, self.scope).map(|(key, path)| Meaning::Key(key, path)),
            Tier::KeyAlias => {
                let key = self.key_aliases.named(root?)?;
                Some(Meaning::Key(key, path?.clone()))
            }
            Tier::ImpliedKeyName => {
                let is_implied = |key: &GroupKey| root.is_some() && key.implied_name.as_deref() == root;
                let key = self.block.keys.iter().position(is_implied)?;
                let is_only_one = !self.block.keys[key + 1..].iter().any(is_implied);
                is_only_one.then(|| Some(Meaning::Key(KeyId(key), path?.clone())))?
            }
            Tier::GroupAs => {
                // `g.x` is the variable's too, whatever the tables are called.
                let first = path.and_then(first_name).filter(|_| self.block.group_as.is_some());
                (first.is_some() && first == self.block.group_as.as_deref())
                    .then(|| Some(Meaning::GroupAs(path?.clone())))?
            }
            Tier::Output => {
                let id = self.block.projection.named(root?)?;
                Some(Meaning::Output(id, path?.clone()))
            }
        })
    }

    /// The column of the group rows that holds `call`, which the grouping computes if it does not
    /// yet. A volatile one is computed for every place that writes it. `own_name` is the output
    /// column that returns it, if there is one.
    fn compute(&mut self, call: &Expression, own_name: Option<&str>) -> String {
        let canonical = canonical_aggregate(call);
        if expr_is_deterministic(call, self.registry) {
            if let Some(computed) = self
                .block
                .computed
                .iter()
                .find(|computed| computed.canonical == canonical)
            {
                return computed.column.clone();
            }
        }
        let column = own_name.map_or_else(|| self.names.fresh(PrivateColumn::Computed), str::to_string);
        self.block.computed.push(Computed {
            call: call.clone(),
            column: column.clone(),
            canonical,
        });
        column
    }

    /// `path` of the `GROUP AS` variable, on group rows.
    fn read_group_as(&mut self, path: &PathExpr, own_name: Option<&str>) -> Expression {
        let variable = column(self.block.group_as.as_deref().expect("a GROUP AS variable"));
        let held = self.compute(&variable, own_name);
        Expression::Column(with_root(path, &held))
    }

    fn read_key(&self, key: KeyId, path: &PathExpr) -> Expression {
        Expression::Column(with_root(path, &self.block.keys[key.0].column))
    }

    /// A `SELECT` item over group rows.
    fn bind_item(&mut self, expr: Expression, own_name: Option<&str>) -> ParseResult<Expression> {
        if aggregate_call_parts(&expr).is_some() {
            check_no_nested_aggregates(&expr)?;
            return Ok(column(&self.compute(&expr, own_name)));
        }
        match self.look_up(Clause::Select, &expr) {
            Some(Meaning::Key(key, path)) => Ok(self.read_key(key, &path)),
            Some(Meaning::GroupAs(path)) => {
                let own_name = own_name.filter(|_| single_name(&path).is_some());
                Ok(self.read_group_as(&path, own_name))
            }
            Some(Meaning::Output(..)) => unreachable!("SELECT does not see its own columns"),
            None if matches!(expr, Expression::Column(_)) => Err(ParseError::GroupByFieldsMismatch),
            None => expr.try_map_children(|child| self.bind_item(child, None)),
        }
    }

    /// Look up each part of `HAVING` once, as the query writes it. What takes its place can have
    /// the name of something else: under `SELECT id AS x, count(*) AS id ... GROUP BY id`, `id`
    /// becomes `x`, and `count(*)` becomes `id`.
    fn bind_having(&mut self, expr: &mut Expression) -> ParseResult<()> {
        if aggregate_call_parts(expr).is_some() {
            check_no_nested_aggregates(expr)?;
            *expr = column(&self.compute(expr, None));
            return Ok(());
        }
        let bound = match self.look_up(Clause::Having, expr) {
            Some(Meaning::Key(key, path)) => Some(self.read_key(key, &path)),
            Some(Meaning::GroupAs(path)) => Some(self.read_group_as(&path, None)),
            Some(Meaning::Output(id, path)) => match &self.block.items[id.index()].0 {
                item if single_name(&path).is_some() => Some(item.clone()),
                // A path leads into a column that is one of the group rows as it is.
                Expression::Column(held) => single_name(held).map(|held| Expression::Column(with_root(&path, held))),
                _ => None,
            },
            None => None,
        };
        match (bound, &mut *expr) {
            (Some(bound), _) => *expr = bound,
            (None, Expression::Column(path)) => {
                self.block.unknown_in_having.get_or_insert_with(|| path.clone());
            }
            (None, _) => expr.try_for_each_child_mut(|child| self.bind_having(child))?,
        }
        Ok(())
    }

    /// The output column that returns a key, if the rows hold one.
    fn returning(&self, key: KeyId) -> Option<ProjectionId> {
        let returns = |id: &ProjectionId| matches!(&self.block.projection.column(*id).origin, ColumnOrigin::Key(held, _) if *held == key);
        self.block.projection.held().find(returns)
    }

    /// The column of the projected rows that holds `expr`, an expression over group rows. If
    /// `SELECT` does not return it, the projection carries it under `name`.
    fn projected(&mut self, expr: &Expression, name: impl FnOnce(&mut PrivateNames) -> String) -> String {
        if expr_is_deterministic(expr, self.registry) {
            let is_expr = |id: &ProjectionId| self.block.items[id.index()].0 == *expr;
            if let Some(id) = self.block.projection.held().find(is_expr) {
                return self.block.projection.slot(id).to_string();
            }
            if let Some(carried) = self.block.carried.iter().find(|carried| carried.expr.0 == *expr) {
                return carried.column.clone();
            }
        }
        let column = name(self.names);
        self.block.carried.push(Carried {
            expr: Bound(expr.clone()),
            column: column.clone(),
        });
        column
    }

    /// [`Self::projected`] for a column of the group rows. No output column has the name of one
    /// that it does not return, so it keeps its name.
    fn projected_column(&mut self, group_column: &str) -> String {
        self.projected(&column(group_column), |_| group_column.to_string())
    }

    /// Bind a sort key to the projected rows.
    fn bind_order_by(&mut self, expr: &Expression) -> ParseResult<SortKey> {
        let whole_name = match expr {
            Expression::Value(ast::Value::Integral(position)) => {
                let id = self.block.projection.at(*position)?;
                return Ok(SortKey::Column(self.read_position(id)));
            }
            Expression::Value(ast::Value::Float(position)) => return Err(ParseError::float_order_position(position)),
            Expression::Column(path) => single_name(path).and_then(|name| self.block.projection.named(name)),
            _ => None,
        };
        if let Some(id) = whole_name {
            return Ok(SortKey::Column(name_path(self.block.projection.slot(id))));
        }
        Ok(match self.bind_sort_expr(expr.clone())? {
            Expression::Column(path) => SortKey::Column(path),
            bound => SortKey::Expression(Bound(bound)),
        })
    }

    /// `ORDER BY 1` is the column that stands there, also if a later one takes its place in the
    /// rows. Above DISTINCT only the later one is left.
    fn read_position(&mut self, id: ProjectionId) -> PathExpr {
        if self.block.distinct || self.block.projection.is_held(id) {
            return name_path(self.block.projection.slot(id));
        }
        let expr = self.block.items[id.index()].0.clone();
        name_path(&self.projected(&expr, |names| names.fresh(PrivateColumn::Sort)))
    }

    fn bind_sort_expr(&mut self, expr: Expression) -> ParseResult<Expression> {
        if matches!(expr, Expression::Value(_)) {
            return Ok(expr);
        }
        if self.block.distinct && expr_is_deterministic(&expr, self.registry) {
            if let Some(id) = self.block.projection.holding(&expr, self.scope) {
                return Ok(column(self.block.projection.slot(id)));
            }
        }
        if aggregate_call_parts(&expr).is_some() {
            if self.block.distinct {
                return Err(ParseError::OrderByNotInDistinct(describe(&expr)));
            }
            check_no_nested_aggregates(&expr)?;
            let held = self.compute(&expr, None);
            return Ok(column(&self.projected_column(&held)));
        }
        let clause = if self.block.distinct {
            Clause::DistinctOrderBy
        } else {
            Clause::OrderBy
        };
        let bound = match self.look_up(clause, &expr) {
            Some(Meaning::Key(key, path)) => {
                let held = match self.returning(key) {
                    Some(id) => self.block.projection.slot(id).to_string(),
                    None if self.block.distinct => return Err(ParseError::OrderByKeyNotInDistinct(describe(&expr))),
                    None => {
                        let key_column = self.block.keys[key.0].column.clone();
                        self.projected_column(&key_column)
                    }
                };
                Some(with_root(&path, &held))
            }
            Some(Meaning::Output(_, path)) => self.block.projection.read_projected(&path, self.scope),
            Some(Meaning::GroupAs(_)) => unreachable!("ORDER BY reads the GROUP AS variable from the output"),
            None => None,
        };
        match (bound, expr) {
            (Some(path), _) => Ok(Expression::Column(path)),
            (None, Expression::Column(path)) => Err(ParseError::OrderByNotGrouped(display(&path))),
            (None, expr) => expr.try_map_children(|child| self.bind_sort_expr(child)),
        }
    }
}

/// What an error calls `expr`: an aggregate by its call, anything else by its first column.
fn describe(expr: &Expression) -> String {
    if let Some((name, args)) = aggregate_call_parts(expr) {
        let argument = match args {
            [SelectExpression::Star] => "*".to_string(),
            [SelectExpression::Expression(argument, _)] => match argument.as_ref() {
                Expression::Column(path) => display(path),
                _ => "...".to_string(),
            },
            _ => "...".to_string(),
        };
        let is_distinct = matches!(expr, Expression::DistinctFuncCall(..));
        return format!("{name}({}{argument})", if is_distinct { "distinct " } else { "" });
    }
    let mut first = None;
    visit(expr, &mut |expr| {
        if let Expression::Column(path) = expr {
            first.get_or_insert_with(|| display(path));
        }
    });
    first.unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn select(query: &str) -> ast::SelectStatement {
        let (rest, query) = crate::syntax::parser::query(query).unwrap();
        assert!(rest.trim().is_empty());
        let ast::Query::Select(query) = crate::syntax::desugar::desugar_query(query) else {
            unreachable!()
        };
        *query
    }

    fn registry() -> FunctionRegistry {
        use crate::common::types::Value;
        use crate::functions::{Arity, FunctionDef, NullHandling, Volatility};
        let mut registry = crate::functions::register_all().unwrap();
        let udf = |name: &str| FunctionDef {
            name: name.into(),
            arity: Arity::Exact(0),
            null_handling: NullHandling::Propagate,
            func: Box::new(|_| Ok(Value::Int(1))),
        };
        registry.register(udf("opaque_udf")).unwrap();
        registry
            .register_with_volatility(udf("pure_udf"), Volatility::Immutable)
            .unwrap();
        registry
    }

    /// The block of a query, with a slot of its own per column if `slots` is given.
    fn bind_with_slots(text: &str, slots: Option<&[&str]>) -> ParseResult<GroupedBlock> {
        let query = select(text);
        let scope = TableScope::from_query(&query);
        let mut names = PrivateNames::for_select(&query);
        let registry = registry();
        let mut binder = GroupedSelect::bind_select(&query, &scope, None, &registry, &mut names)?;
        if let Some(slots) = slots {
            let slots: Vec<String> = slots.iter().map(|slot| slot.to_string()).collect();
            binder.projection_mut().set_slots(&slots);
        }
        binder.bind_clauses(&query)
    }

    fn bind(text: &str) -> GroupedBlock {
        bind_with_slots(text, None).unwrap_or_else(|error| panic!("{text}: {error}"))
    }

    fn expression(text: &str) -> Expression {
        let having = select(&format!("select a from it group by a having {text}")).having_expr_opt;
        having.unwrap().expr
    }

    /// The columns of the group rows, keys before `|`.
    fn group_rows(block: &GroupedBlock) -> String {
        let keys: Vec<_> = block.keys.iter().map(|key| key.column.as_str()).collect();
        let computed: Vec<_> = block.computed.iter().map(|computed| computed.column.as_str()).collect();
        format!("{}|{}", keys.join(","), computed.join(","))
    }

    fn sort_keys(block: &GroupedBlock) -> Vec<Expression> {
        let terms = block.order_by.as_deref().unwrap_or_default().iter();
        terms
            .map(|(key, _)| match key.as_ref().unwrap() {
                SortKey::Column(path) => Expression::Column(path.clone()),
                SortKey::Expression(Bound(expr)) => expr.clone(),
            })
            .collect()
    }

    /// Two items that are the same expression are the same column of the group rows, whatever
    /// they are called. `GROUP BY o` means the item called `o` here, and that item used to return
    /// this second key, the input's `x`, instead of the `x` that SELECT sees.
    #[test]
    fn an_alias_that_group_by_names_does_not_change_what_its_item_is() {
        let block = bind("select x, x as o from it group by k + 1 as x, o");
        let [first, second] = block.keys.as_slice() else {
            panic!("{:?}", block.keys)
        };
        assert_eq!(second.expr, column("x"));
        assert_ne!(first.column, second.column);
        assert_eq!(
            block.items,
            [Bound(column(&first.column)), Bound(column(&first.column))]
        );
    }

    /// The aliases that SELECT gives the keys of a query, as `alias=position of the key`, sorted.
    fn key_aliases(text: &str) -> String {
        let query = select(text);
        let scope = TableScope::from_query(&query);
        let keys = resolve_keys(&query, &scope, None);
        let aliases = KeyAliases::of(select_items(&query), &keys, &scope);
        let mut aliases: Vec<_> = aliases
            .0
            .iter()
            .map(|(alias, key)| format!("{alias}={}", key.0))
            .collect();
        aliases.sort();
        aliases.join(" ")
    }

    /// What the items of a query read from a group row. `lost` is an alias that the binder is
    /// made to forget before, which is how the planner used to lose all but one alias of a key.
    fn items_without(text: &str, lost: Option<&str>) -> ParseResult<Vec<Expression>> {
        let query = select(text);
        let scope = TableScope::from_query(&query);
        let mut names = PrivateNames::for_select(&query);
        let registry = registry();
        let mut binder = GroupedSelect::of_keys(&query, &scope, None, &registry, &mut names);
        if let Some(lost) = lost {
            binder.key_aliases.0.remove(lost).expect("an alias of a key");
        }
        binder.bind_list(select_items(&query))?;
        Ok(binder.block.items.into_iter().map(|item| item.0).collect())
    }

    /// Every item that is a key gives the key its alias, wherever it stands and however it spells
    /// the key. Nothing else does: an expression over a key, an aggregate, an alias of an alias.
    #[test]
    fn a_key_has_every_alias_that_select_gives_it() {
        for (query, aliases) in [
            (
                "select id as a, count(*) as n, it.id as b, upper(s) as u, id + 1 as d, UPPER(it.s) as v, o.p as e, \
                 v as w, id as c, p as f from it group by id, upper(s), o.p",
                "a=0 b=0 c=0 e=2 u=1 v=1",
            ),
            (
                "select id as a, id as p, p + 1 as r from it group by id, o.p",
                "a=0 p=0",
            ),
            (
                "select id as p, id as a, p + 1 as r from it group by id, o.p",
                "a=0 p=0",
            ),
            // GROUP BY names the first item, and the second one is the same key.
            ("select id + 1 as a, id + 1 as z from it group by a", "a=0 z=0"),
            // An item that returns a key by the name that GROUP BY gives it.
            ("select v as a, k + 1 as z from it group by k + 1 as v", "a=0 z=0"),
            // After `GROUP BY u AS w, w AS u` the item `u` is the second key.
            ("select u as m, w as n from it group by u as w, w as u", "m=1 n=0"),
            // Function names ignore case, and a volatile key is the expression that GROUP BY writes.
            (
                "select random() as a, RANDOM() as b from it group by random()",
                "a=0 b=0",
            ),
            (
                "select a.id as x, b.id as y, id as z from a join b on a.k = b.k group by a.id, b.id",
                "x=0 y=1",
            ),
            // GROUP BY means the item, whatever else reads a column of that name.
            ("select id as z, z + 1 as r from it group by z", "z=0"),
            ("select id as z, max(z) as r from it where z > 1 group by z", "z=0"),
            ("select a.v as k from a join b on a.k = b.k group by k", "k=0"),
            // An item that reads the input's `z` is not that column, which GROUP BY means here.
            ("select z + 1 as z from it group by z", ""),
            ("select it.z + 1 as z from it group by z", ""),
            // It is enough that one of the items of the name does, in both orders.
            ("select z + 1 as z, id as z from it group by z", ""),
            ("select id as z, z + 1 as z from it group by z", ""),
            // `p` of `o` is no column of the input.
            ("select o.p as p from it group by p", "p=0"),
        ] {
            assert_eq!(key_aliases(query), aliases, "{query}");
        }
    }

    /// One alias for two keys means the first of them in GROUP BY, in every order of the items.
    #[test]
    fn an_alias_of_two_keys_is_the_first_of_them_in_group_by() {
        for (query, aliases) in [
            ("select id as x, o.p as x, id as b from it group by id, o.p", "b=0 x=0"),
            ("select o.p as x, id as b, id as x from it group by id, o.p", "b=0 x=0"),
            ("select id as b, id as x, o.p as x from it group by o.p, id", "b=1 x=0"),
            ("select o.p as x, id as x, id as b from it group by o.p, id", "b=1 x=0"),
        ] {
            assert_eq!(key_aliases(query), aliases, "{query}");
        }
    }

    /// The control of the tests of aliases: a binder that forgets any one alias of a key, as the
    /// planner did, binds another block or none. `p` is then the name that the other key's path
    /// ends in, and the query has other values without an error.
    #[test]
    fn a_lost_alias_of_a_key_changes_what_the_items_read() {
        let key = |block: &str| bind(block).keys[0].column.clone();
        for (query, items, lost) in [
            (
                "select id as a, id as p, p + a as r from it group by id, o.p",
                "#, #, # + #",
                &[("p", true), ("a", false)][..],
            ),
            (
                "select id as p, p + a as r, id as a from it group by id, o.p",
                "#, # + #, #",
                &[("p", true), ("a", false)],
            ),
            (
                "select o as a, a.p + z.q + b.p as r, o as z, it.o as b from it group by o",
                "#, #.p + #.q + #.p, #, #",
                &[("a", false), ("z", false), ("b", false)],
            ),
        ] {
            let read = |items: &str| -> Vec<Expression> {
                let list = items.replace('#', &key(query));
                let ast::SelectClause::SelectExpressions(items) =
                    select(&format!("select {list} from it")).select_clause
                else {
                    unreachable!()
                };
                let exprs = items.into_iter().map(|item| match item {
                    SelectExpression::Expression(expr, _) => *expr,
                    SelectExpression::Star => unreachable!(),
                });
                exprs.collect()
            };
            assert_eq!(items_without(query, None), Ok(read(items)), "{query}");
            for (alias, is_silent) in lost {
                // Without an error the items read the other key.
                match items_without(query, Some(alias)) {
                    Ok(bound) => assert!(*is_silent && bound != read(items), "{query} without {alias}"),
                    Err(error) => assert!(
                        !is_silent && error == ParseError::GroupByFieldsMismatch,
                        "{query} without {alias}"
                    ),
                }
            }
        }
    }

    /// One name, three meanings: a key in HAVING and inside an ORDER BY expression, the output
    /// column where it is the whole sort key.
    #[test]
    fn a_name_means_what_its_clause_says() {
        let block = bind(
            "select id as x, count(*) as id from it group by id having id >= 3 and count(*) > 1 order by id, 0 - id, count(*)",
        );
        assert_eq!(group_rows(&block), "x|id");
        assert_eq!(block.having, Some(Bound(expression("x >= 3 and id > 1"))));
        let keys = [column("id"), expression("0 - x > 0"), column("id")];
        let Expression::BinaryOperator(_, minus, _, _) = &keys[1] else {
            unreachable!()
        };
        assert_eq!(sort_keys(&block), [column("id"), (**minus).clone(), column("id")]);
        assert!(block.carried.is_empty() && block.is_grouping_itself());
    }

    /// Where each clause looks a name up. Every row has one name with several meanings.
    #[test]
    fn clauses_look_names_up_in_their_own_order() {
        for (query, having, sort) in [
            // The key `v` comes before the output column `v`, except as the whole sort key.
            (
                "select id + 1 as v, v as w, count(*) as n from it group by id + 1, it.v having v > 0 order by v, v + 0",
                "w > 0",
                ["v", "w + 0"],
            ),
            // An output column comes before the last name of a key's path.
            (
                "select o.p as q, count(*) as p from it group by o.p having p > 0 order by p, p + 0",
                "p > 0",
                ["p", "p + 0"],
            ),
            // With no such column the path's last name is the key.
            (
                "select o.p as q, count(*) as n from it group by o.p having p > 0 order by p, p + 0",
                "q > 0",
                ["q", "q + 0"],
            ),
            // GROUP BY ... AS hides the input's name.
            (
                "select v, w, count(*) as n from it group by v as w, id as v having v > 0 order by v, v + 0",
                "v > 0",
                ["v", "v + 0"],
            ),
        ] {
            let block = bind(query);
            assert_eq!(block.having, Some(Bound(expression(having))), "{query}");
            let expected = sort.map(|text| match expression(&format!("{text} > 0")) {
                Expression::BinaryOperator(_, left, _, _) => *left,
                _ => unreachable!(),
            });
            assert_eq!(sort_keys(&block), expected, "{query}");
        }
    }

    /// In `GROUP AS g`, `g` is the group in every clause, also if a key is selected as `g` or its path
    /// ends in `g`. SELECT and HAVING used to disagree, and SELECT with itself when it was reordered.
    #[test]
    fn the_group_as_variable_comes_before_names_that_are_implied() {
        for (query, items) in [
            (
                "select id as g, g as id from it group by id group as g having g is not null",
                ["g", "id"],
            ),
            (
                "select g as id, id as g from it group by id group as g having g is not null",
                ["id", "g"],
            ),
            (
                "select g as x, o.g as y from it group by o.g group as g having g is not null",
                ["x", "y"],
            ),
        ] {
            let block = bind(query);
            let [group] = block.computed.as_slice() else {
                panic!("{query}: {:?}", block.computed)
            };
            assert_eq!(group.call, column("g"), "{query}");
            let held: Vec<_> = block.items.iter().map(|item| item.0.clone()).collect();
            assert_eq!(held, items.map(column), "{query}");
            let is_group = Expression::IsNotNull(Box::new(column(&group.column)));
            assert_eq!(block.having, Some(Bound(is_group)), "{query}");
        }
    }

    /// ORDER BY reads what the rows do not hold from a column that the projection carries: a key
    /// that is not returned, or an item whose name a later one takes.
    #[test]
    fn order_by_carries_what_the_rows_do_not_hold() {
        for (selected, order, expected, carried) in [
            (
                "id + 1 as id, count(*) as n",
                "0 - id",
                "0 - __logq_gk_1",
                &["__logq_gk_1"][..],
            ),
            ("id + 1 as id, count(*) as n, id as x", "0 - id", "0 - x", &[]),
            ("id as x, count(*) as id", "0 - id", "0 - x", &[]),
            ("id + 1 as id, count(*) as n", "n * 2", "n * 2", &[]),
            ("count(*) as n, max(v) as n", "1", "__order_0", &["__logq_agg_1"]),
            ("count(*) as n, max(v) as n", "2", "n", &[]),
            ("count(*) as n", "max(v)", "__logq_agg_1", &["__logq_agg_1"]),
            ("distinct id + 1 as id, id as k, count(*) as n", "id + 0", "k + 0", &[]),
        ] {
            let query = format!("select {selected} from it group by id order by {order}");
            let block = bind(&query);
            let expected = match expression(&format!("{expected} > 0")) {
                Expression::BinaryOperator(_, left, _, _) => *left,
                _ => unreachable!(),
            };
            assert_eq!(sort_keys(&block), [expected], "{query}");
            let exprs: Vec<_> = block.carried.iter().map(|carried| carried.expr.0.clone()).collect();
            let carried: Vec<_> = carried.iter().map(|name| column(name)).collect();
            assert_eq!(exprs, carried, "{query}");
        }
    }

    /// Below a set operation every column has a slot, so nothing is replaced and nothing carried.
    #[test]
    fn columns_with_slots_of_their_own_are_read_from_them() {
        let query = "select id as x, count(*) as x from it group by id order by 1, 2, x, id + 0, count(*)";
        let block = bind_with_slots(query, Some(&["s0", "s1"])).unwrap();
        let Expression::BinaryOperator(_, plus, _, _) = expression("s0 + 0 > 0") else {
            unreachable!()
        };
        assert_eq!(
            sort_keys(&block),
            [column("s0"), column("s1"), column("s1"), *plus, column("s1")]
        );
        assert!(block.carried.is_empty() && !block.is_grouping_itself());
    }

    /// The names inside a grouping are its own: they repeat for no two things, whatever the query
    /// calls them, and the result never shows one that the query did not write.
    #[test]
    fn group_columns_are_distinct_and_results_keep_the_written_names() {
        for (query, names) in [
            (
                "select a.id, b.id, count(*) as id from a join b on a.k = b.k group by a.id, b.id",
                "id,id,id",
            ),
            (
                "select b.id, count(*) as n from a join b on a.k = b.k group by a.id, b.id",
                "id,n",
            ),
            ("select count(*) as k, sum(v) as k, k from it group by k", "k,k,k"),
            ("select sum(v) as p, o.p from it group by o.p order by sum(v)", "p,p"),
            (
                "select g, count(*) as g from it group by k group as g having cardinality(g) > 1",
                "g,g",
            ),
            (
                "select count(*) as __logq_agg_1, sum(v) + 1 as y from it",
                "__logq_agg_1,y",
            ),
        ] {
            let block = bind(query);
            let columns: Vec<_> = block.group_columns().collect();
            let distinct: HashSet<_> = columns.iter().collect();
            assert_eq!(distinct.len(), columns.len(), "{query}: {columns:?}");
            let written: Vec<_> = block.projection.columns().iter().map(|c| c.name.as_str()).collect();
            assert_eq!(written.join(","), names, "{query}");
        }
    }

    #[test]
    fn only_a_grouping_that_returns_the_select_list_needs_no_projection() {
        for (query, is_itself) in [
            ("select k, count(*) as n from it group by k", true),
            (
                "select k as a, sum(v) as n, g from it group by k group as g order by n, a",
                true,
            ),
            (
                "select upper(s) as u, count(*) from it group by upper(s) having count(*) > 1",
                true,
            ),
            // A key that ORDER BY alone reads is carried under its own name.
            ("select k, count(*) as n from it group by k order by max(v)", true),
            ("select count(*) as n, k from it group by k", false),
            ("select k, count(*) as n from it group by k having max(v) > 1", false),
            ("select k, k as l from it group by k", false),
            ("select count(*) as n from it group by k", false),
            ("select k, count(*) as n, COUNT(*) as m from it group by k", false),
            ("select k, count(*) + 1 as n from it group by k", false),
        ] {
            assert_eq!(bind(query).is_grouping_itself(), is_itself, "{query}");
        }
    }

    #[test]
    fn an_aggregate_is_computed_once_unless_it_is_volatile() {
        for (query, computed) in [
            (
                "select k, sum(x) as total from it group by k having SUM(x) > 0 and count(*) > 1 and count(*) < 4 order by count(*)",
                2,
            ),
            ("select sum(random()) + 0 as a, sum(random()) + 0 as b from it", 2),
            (
                "select sum(opaque_udf()) + 0 as a, sum(opaque_udf()) + 0 as b from it",
                2,
            ),
            ("select sum(x) + 0 as a, sum(x) + 1 as b from it", 1),
            ("select sum(pure_udf()) + 0 as a, sum(pure_udf()) + 0 as b from it", 1),
            (
                "select k, sum(random()) as t from it group by k having sum(random()) > 0 and sum(random()) < 5",
                3,
            ),
            // The aggregate of a subquery is its own.
            (
                "select count(*) as n from it having count(*) > (select count(*) from it)",
                1,
            ),
        ] {
            assert_eq!(bind(query).computed.len(), computed, "{query}");
        }
    }

    #[test]
    fn names_that_a_group_does_not_have_are_errors_in_every_clause() {
        let fails = |query: &str| match bind_with_slots(query, None) {
            Ok(block) => block.order_by?.into_iter().find_map(|(key, _)| key.err()),
            Err(error) => Some(error),
        };
        assert_eq!(
            fails("select v, count(*) as n from it group by k"),
            Some(ParseError::GroupByFieldsMismatch)
        );
        assert_eq!(
            fails("select *, count(*) as n from it"),
            Some(ParseError::GroupByFieldsMismatch)
        );
        let having = bind("select k, count(*) as n from it group by k having v > 1 and w > 1");
        assert_eq!(having.unknown_in_having, Some(name_path("v")));
        let order = bind("select k, count(*) as n from it group by k order by n, w + v, 7");
        let errors: Vec<_> = order.order_by.unwrap().into_iter().map(|(key, _)| key.err()).collect();
        assert_eq!(errors[0], None);
        assert_eq!(errors[1], Some(ParseError::OrderByNotGrouped("w".into())));
        assert!(matches!(errors[2], Some(ParseError::InvalidOrderBy(_))));
        // One row of DISTINCT stands for many groups, so what differs among them is gone.
        assert_eq!(
            fails("select distinct k % 2 as m from it group by k order by k"),
            Some(ParseError::OrderByKeyNotInDistinct("k".into()))
        );
        assert_eq!(
            fails("select distinct k % 2 as m from it group by k order by sum(distinct v)"),
            Some(ParseError::OrderByNotInDistinct("sum(distinct v)".into()))
        );
    }
}
