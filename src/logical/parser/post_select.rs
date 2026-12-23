//! Post-SELECT clauses: `DISTINCT`, `ORDER BY`, `OFFSET` and `LIMIT`.
//!
//! The sort keys of a grouped block arrive bound (`logical/binding/grouping.rs`). This module binds
//! the others, which can read input rows beside projected ones, and projects every key that is no
//! column of the projected rows into a hidden one that the block drops at the end.

use super::PlanCtx;
use super::binder::{
    NameScope, SortSource, check_not_correlated, fixed_schema_for_ctx, input_first, map_columns, validate_input_column,
};
use super::error::{ParseError, ParseResult};
use super::expr::{parse_ordering, parse_value_expression_ctx};
use super::setop::PendingCollapseRewriter;
use super::status_code::StatusColumns;
use crate::common::types::SlotCollapseRule;
use crate::execution::log_schema::LogSchema;
use crate::logical::binding::projection::pass_through;
use crate::logical::binding::{
    Bound, PrivateColumn, PrivateNames, Projection, SelectList, SortKey, StarList, column, display, grouping::SortTerm,
    name_path, single_name,
};
use crate::logical::expr_match::{TableScope, expr_is_deterministic, with_root};
use crate::logical::types::{self, Named};
use crate::syntax::ast::{self, PathExpr, PathSegment};

/// The rows that `ORDER BY` can read, which decide what a name in it means.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SortScope {
    /// Those of a `SELECT` without a grouping: input rows, and what is projected from them.
    Input,
    /// Those that `SELECT DISTINCT` returns.
    Distinct,
    /// The output of a set operation or parenthesized query.
    Output,
}

pub(super) enum OrderBy {
    /// The keys of a grouped block, with the columns that its projection carries for them.
    Bound {
        terms: Vec<SortTerm>,
        carried: Vec<String>,
    },
    Unbound(ast::OrderByExpression, SortScope),
}

pub(super) struct PostSelectClauses<'a> {
    pub(super) order_by: Option<OrderBy>,
    pub(super) offset: Option<ast::OffsetExpression>,
    pub(super) limit: Option<ast::LimitExpression>,
    pub(super) distinct: bool,
    /// Pending internal slot-group collapse rules for an enclosing set operation's dynamic
    /// `Query::Ordered` child, rewritten using `Formula::SlotGroupIs` so sorting resolves tagged
    /// rows by provenance without touching untagged user columns.
    pub(super) pending_collapse_rules: &'a [SlotCollapseRule],
    /// The `FROM` clause of this block.
    pub(super) tables: &'a TableScope,
    /// The status codes among the columns of the projected rows.
    pub(super) status_codes: StatusColumns,
}

/// The number of columns a plan returns when its SELECT list fixes it (no `*`), as
/// `semi_join::static_output_arity` computes it for the physical plan.
pub(super) fn output_arity(node: &types::Node) -> Option<usize> {
    match node {
        types::Node::Map(named_list, _) => {
            (!named_list.iter().any(Named::is_non_expression)).then_some(named_list.len())
        }
        types::Node::GroupBy(keys, aggregates, _) => Some(keys.len() + aggregates.len()),
        types::Node::Filter(_, child)
        | types::Node::Limit(_, child)
        | types::Node::Offset(_, child)
        | types::Node::OrderBy(_, _, child)
        | types::Node::Distinct(child) => output_arity(child),
        types::Node::Union(left, right, _) => {
            crate::common::union_single_column_arity(output_arity(left), output_arity(right))
        }
        types::Node::Intersect(left, _, _, _) | types::Node::Except(left, _, _, _) => output_arity(left),
        _ => None,
    }
}

/// Columns that a projection computes beside the `SELECT` list.
#[derive(Default)]
struct HiddenColumns(Vec<(types::Expression, String)>);

impl HiddenColumns {
    /// The column of `expr`, which is computed once unless it is volatile.
    fn column_of(&mut self, expr: types::Expression, plan_ctx: &PlanCtx<'_>, names: &mut PrivateNames) -> String {
        if expr.is_deterministic(&plan_ctx.parsing.registry) {
            if let Some((_, name)) = self.0.iter().find(|(existing, _)| *existing == expr) {
                return name.clone();
            }
        }
        let name = names.fresh(PrivateColumn::Sort);
        self.0.push((expr, name.clone()));
        name
    }
}

/// Where a hidden column is computed.
#[derive(Clone, Copy)]
enum Stage {
    /// In the `SELECT` list, on input rows.
    Select,
    /// Above it, on projected rows.
    Projected,
}

/// Binds sort keys, and collects the hidden columns that they need.
struct SortBinder<'a> {
    plan_ctx: &'a PlanCtx<'a>,
    list: &'a SelectList,
    tables: &'a TableScope,
    fixed_schema: Option<LogSchema>,
    names: &'a mut PrivateNames,
    pending_collapses: PendingCollapseRewriter,
    select_hidden: HiddenColumns,
    projected_hidden: HiddenColumns,
    /// The status codes among the columns of the projected rows, hidden ones included.
    status_codes: StatusColumns,
}

impl<'a> SortBinder<'a> {
    /// The sort column of an expression that a hidden column computes. Where only the rows know
    /// the projected columns, the hidden one is kept out of band (`Record::hidden`), so that no
    /// field of a row can be taken for it.
    fn hide(&mut self, stage: Stage, expr: types::Expression) -> PathExpr {
        let hidden = match stage {
            Stage::Select => &mut self.select_hidden,
            Stage::Projected => &mut self.projected_hidden,
        };
        let name = hidden.column_of(expr, self.plan_ctx, self.names);
        match self.list {
            SelectList::Static(_) => name_path(&name),
            SelectList::Dynamic(_) | SelectList::Unknown => PathExpr::new(vec![PathSegment::Hidden(name)]),
        }
    }

    fn hide_input(&mut self, path: &PathExpr) -> PathExpr {
        let hidden = self.hide(Stage::Select, types::Expression::Variable(path.clone()));
        if self.plan_ctx.status_codes.has(path) {
            self.status_codes.insert(&hidden);
        }
        hidden
    }

    /// The sort column of an expression over projected rows.
    fn hide_bound(&mut self, expr: &ast::Expression) -> ParseResult<PathExpr> {
        let expr = *parse_value_expression_ctx(&self.plan_ctx.over_bound(&self.status_codes), expr)?;
        let expr = self.pending_collapses.rewrite_expr(expr);
        Ok(self.hide(Stage::Projected, expr))
    }

    /// The sort column of a bound key.
    fn sort_column(&mut self, key: SortKey) -> ParseResult<PathExpr> {
        match key {
            SortKey::Column(path) => Ok(self.flatten(path)),
            SortKey::Expression(Bound(expr)) => self.hide_bound(&expr),
        }
    }

    /// Paths and array elements (`obj.b`, `arr[0]`) become a hidden column, because the columnar
    /// sort, the parallel top-N and the sort spill read whole columns.
    fn flatten(&mut self, path: PathExpr) -> PathExpr {
        if matches!(
            path.path_segments.as_slice(),
            [PathSegment::AttrName(_) | PathSegment::Hidden(_)]
        ) {
            return path;
        }
        self.hide(Stage::Projected, types::Expression::Variable(path))
    }

    fn bind(&mut self, expr: ast::Expression, scope: SortScope) -> ParseResult<PathExpr> {
        match expr {
            ast::Expression::Value(ast::Value::Integral(position)) => self.bind_position(position, scope),
            ast::Expression::Value(ast::Value::Float(position)) => Err(ParseError::float_order_position(position)),
            expr => match scope {
                SortScope::Input => self.bind_beside_input(expr),
                SortScope::Distinct | SortScope::Output => {
                    let key = match self.bind_projected(expr, scope, true)? {
                        ast::Expression::Column(path) => SortKey::Column(path),
                        expr => SortKey::Expression(Bound(expr)),
                    };
                    self.sort_column(key)
                }
            },
        }
    }

    fn bind_position(&mut self, position: i64, scope: SortScope) -> ParseResult<PathExpr> {
        let projection = match self.list {
            SelectList::Static(projection) if !projection.columns().is_empty() => projection,
            _ => {
                return Err(ParseError::InvalidOrderBy(
                    "ORDER BY position cannot be used with SELECT * or heterogeneous set operations".into(),
                ));
            }
        };
        let id = projection.at(position)?;
        if projection.is_held(id) || scope != SortScope::Input {
            return Ok(name_path(projection.slot(id)));
        }
        // A later column of the same name has taken its place in the rows.
        let source = parse_value_expression_ctx(self.plan_ctx, &projection.column(id).source)?;
        Ok(self.hide(Stage::Select, *source))
    }

    /// `expr` over projected rows, where they are all that is left. `is_whole` says that `expr` is
    /// the whole sort key: such a name is an output column before it is anything else.
    fn bind_projected(
        &mut self,
        expr: ast::Expression,
        scope: SortScope,
        is_whole: bool,
    ) -> ParseResult<ast::Expression> {
        if matches!(expr, ast::Expression::Value(_)) {
            return Ok(expr);
        }
        if scope == SortScope::Distinct && !(is_whole && self.is_output_name(&expr)) {
            // An item can be sorted by even if its columns are not returned.
            let returned = match self.list {
                SelectList::Static(projection) => Some(projection),
                SelectList::Dynamic(stars) => Some(&stars.after_star),
                SelectList::Unknown => None,
            };
            if let Some(returned) = returned.filter(|_| expr_is_deterministic(&expr, &self.plan_ctx.parsing.registry)) {
                if let Some(id) = returned.holding(&expr, self.tables) {
                    return Ok(column(returned.slot(id)));
                }
            }
        }
        let path = match expr {
            ast::Expression::Column(path) => path,
            expr => return expr.try_map_children(|child| self.bind_projected(child, scope, false)),
        };
        let bound = match self.list {
            SelectList::Static(projection) => match projection.read_projected(&path, self.tables) {
                Some(bound) => bound,
                None if scope == SortScope::Distinct => return Err(ParseError::OrderByNotInDistinct(display(&path))),
                None => {
                    check_not_correlated(self.plan_ctx, &path)?;
                    return Err(ParseError::OrderByNotInOutput(display(&path)));
                }
            },
            SelectList::Dynamic(stars) => self.read_distinct_star(stars, path)?,
            SelectList::Unknown => {
                check_not_correlated(self.plan_ctx, &path)?;
                if is_whole && self.pending_collapses.matches_path(&path) {
                    let expr = self.pending_collapses.rewrite_expr(types::Expression::Variable(path));
                    self.hide(Stage::Projected, expr)
                } else {
                    path
                }
            }
        };
        Ok(ast::Expression::Column(bound))
    }

    fn is_output_name(&self, expr: &ast::Expression) -> bool {
        let projection = match self.list {
            SelectList::Static(projection) => projection,
            SelectList::Dynamic(stars) => &stars.after_star,
            SelectList::Unknown => return false,
        };
        matches!(expr, ast::Expression::Column(path)
            if single_name(path).is_some_and(|name| projection.named(name).is_some()))
    }

    /// `path` on the rows that `SELECT DISTINCT *` or `SELECT DISTINCT t.*` returns.
    fn read_distinct_star(&self, stars: &StarList, path: PathExpr) -> ParseResult<PathExpr> {
        check_not_correlated(self.plan_ctx, &path)?;
        if !self.tables.is_qualified(&path) {
            validate_input_column(self.plan_ctx, &path)?;
            return Ok(path);
        }
        let is_expanded =
            matches!(path.path_segments.first(), Some(PathSegment::AttrName(table)) if stars.expanded.contains(table));
        if stars.star || is_expanded {
            return Ok(PathExpr::new(path.path_segments[1..].to_vec()));
        }
        let written = stars.written.read(&path, self.tables);
        written.ok_or_else(|| ParseError::OrderByNotInDistinct(display(&path)))
    }

    /// `expr` where both input rows and projected rows are in scope.
    fn bind_beside_input(&mut self, expr: ast::Expression) -> ParseResult<PathExpr> {
        match self.list {
            SelectList::Static(projection) => self.bind_beside_projection(projection, expr),
            SelectList::Dynamic(stars) => self.bind_beside_stars(stars, expr),
            SelectList::Unknown => unreachable!("a SELECT list is written"),
        }
    }

    fn bind_beside_projection(&mut self, projection: &Projection, expr: ast::Expression) -> ParseResult<PathExpr> {
        if let ast::Expression::Column(path) = &expr {
            if let Some(path) = projection.read(path, self.tables) {
                return Ok(self.flatten(path));
            }
        }
        let mut sources = Vec::new();
        map_columns(expr.clone(), &mut |path| {
            let schema = self.fixed_schema.as_ref();
            sources.push(SortSource::of(&path, self.plan_ctx, schema, projection, self.tables)?);
            Ok(ast::Expression::Column(path))
        })?;
        let needs_output = |source: &SortSource| matches!(source, SortSource::Output | SortSource::InputIfPresent);
        if !sources.iter().any(needs_output) {
            // The key can be computed beside the SELECT list, unless it is an item already.
            let lowered = *parse_value_expression_ctx(&self.plan_ctx.over(NameScope::Input), &expr)?;
            if expr_is_deterministic(&expr, &self.plan_ctx.parsing.registry) {
                if let Some(id) = projection.holding(&expr, self.tables) {
                    return Ok(name_path(projection.slot(id)));
                }
            }
            return Ok(self.hide(Stage::Select, lowered));
        }
        let mut sources = sources.into_iter();
        let bound = map_columns(expr, &mut |path| {
            let output = |path: &PathExpr| {
                let root = self
                    .tables
                    .unqualified_root(path)
                    .and_then(|root| projection.named(root));
                with_root(path, projection.slot(root.expect("an output column")))
            };
            Ok(match sources.next().expect("one source per column") {
                SortSource::Input => ast::Expression::Column(self.hide_input(&path)),
                SortSource::Unchanged | SortSource::Output => ast::Expression::Column(output(&path)),
                SortSource::InputIfPresent => {
                    let output = output(&path);
                    input_first(&path, output, &mut |path| self.hide_input(path))
                }
            })
        })?;
        self.hide_bound(&bound)
    }

    fn bind_beside_stars(&mut self, stars: &StarList, expr: ast::Expression) -> ParseResult<PathExpr> {
        let path = match expr {
            ast::Expression::Column(path) => path,
            expr if stars.pure => {
                // Every column of the rows is one of the input.
                let expr = *parse_value_expression_ctx(&self.plan_ctx.over(NameScope::Input), &expr)?;
                return Ok(self.hide(Stage::Select, expr));
            }
            expr => {
                let expr = self.bind_star_columns(stars, expr, false)?;
                return self.hide_bound(&expr);
            }
        };
        let is_qualified = self.tables.is_qualified(&path);
        if !stars.star {
            check_not_correlated(self.plan_ctx, &path)?;
            if is_qualified {
                return Ok(self.hide_input(&path));
            }
        }
        let reads_rows = if stars.star {
            stars.pure || is_qualified || single_name(&path).is_some()
        } else {
            false
        };
        if !reads_rows {
            let expr = self.bind_star_columns(stars, ast::Expression::Column(path), true)?;
            return self.hide_bound(&expr);
        }
        validate_input_column(self.plan_ctx, &path)?;
        if single_name(&path).is_some() {
            return Ok(path);
        }
        // `*` returns the input's fields, so the path means the same on either row. A table's
        // name is gone above the projection.
        let stage = if stars.pure || is_qualified {
            Stage::Select
        } else {
            Stage::Projected
        };
        Ok(self.hide(stage, types::Expression::Variable(path)))
    }

    /// Bind the columns of `expr` above a `SELECT` list with a star: input first, output second.
    /// `is_whole` says that `expr` is the whole sort key, whose name is an output column first.
    fn bind_star_columns(
        &mut self,
        stars: &StarList,
        expr: ast::Expression,
        is_whole: bool,
    ) -> ParseResult<ast::Expression> {
        map_columns(expr, &mut |path| {
            check_not_correlated(self.plan_ctx, &path)?;
            if self.tables.is_qualified(&path) {
                return Ok(ast::Expression::Column(self.hide_input(&path)));
            }
            validate_input_column(self.plan_ctx, &path)?;
            let Some(name) = single_name(&path).filter(|_| is_whole) else {
                return Ok(input_first(&path, path.clone(), &mut |path| self.hide_input(path)));
            };
            // Some tables are returned and others are not, so a name that no output column has
            // can only be ambiguous. Or the list writes the column itself.
            let is_output =
                (!stars.star && !stars.expanded.is_empty() && stars.expanded.len() < self.tables.tables.len())
                    || stars.written.named(name).is_some();
            if is_output {
                return Ok(ast::Expression::Column(path));
            }
            let input = self.hide_input(&path);
            Ok(ast::Expression::CaseWhenExpression(ast::CaseWhenExpression {
                operand: None,
                branches: vec![(
                    ast::Expression::IsNotMissing(Box::new(ast::Expression::Column(path.clone()))),
                    ast::Expression::Column(path),
                )],
                else_expr: Some(Box::new(ast::Expression::Column(input))),
            }))
        })
    }
}

pub(super) fn apply_order_offset_limit(
    plan_ctx: &PlanCtx<'_>,
    mut root: types::Node,
    list: &SelectList,
    clauses: PostSelectClauses<'_>,
    names: &mut PrivateNames,
) -> ParseResult<types::Node> {
    if clauses.distinct {
        root = types::Node::Distinct(Box::new(root));
    }

    // The columns to drop at the end.
    let mut hidden: Vec<String> = Vec::new();
    if let Some(order_by) = clauses.order_by {
        let mut binder = SortBinder {
            plan_ctx,
            list,
            tables: clauses.tables,
            fixed_schema: fixed_schema_for_ctx(plan_ctx),
            names,
            pending_collapses: PendingCollapseRewriter::from_rules(clauses.pending_collapse_rules),
            select_hidden: HiddenColumns::default(),
            projected_hidden: HiddenColumns::default(),
            status_codes: clauses.status_codes,
        };
        let mut columns = Vec::new();
        let mut orderings = Vec::new();
        match order_by {
            OrderBy::Bound { terms, carried } => {
                hidden = carried;
                for (key, ordering) in terms {
                    orderings.push(parse_ordering(ordering)?);
                    columns.push(binder.sort_column(key?)?);
                }
            }
            OrderBy::Unbound(order_by, scope) => {
                for term in order_by.ordering_terms {
                    orderings.push(parse_ordering(term.ordering)?);
                    columns.push(binder.bind(term.expr, scope)?);
                }
            }
        }
        let (select_hidden, projected_hidden) = (binder.select_hidden.0, binder.projected_hidden.0);
        root = add_hidden_columns(root, list, &columns, &mut hidden, select_hidden, projected_hidden);
        root = types::Node::OrderBy(columns, orderings, Box::new(root));
    }

    if let Some(offset) = clauses.offset.filter(|offset| offset.row_count > 0) {
        root = types::Node::Offset(offset.row_count, Box::new(root));
    }
    if let Some(limit) = clauses.limit {
        root = types::Node::Limit(limit.row_count, Box::new(root));
    }

    // Above LIMIT, so `LIMIT` over `ORDER BY` stays one top-N operator.
    if !hidden.is_empty() {
        let visible = match list {
            SelectList::Static(projection) => projection.visible(),
            SelectList::Dynamic(_) | SelectList::Unknown => vec![Named::DropHidden(hidden)],
        };
        root = types::Node::Map(visible, Box::new(root));
    }
    Ok(root)
}

/// Compute the hidden columns: those over input rows in the `SELECT` list, and the others in a
/// projection above it. Adds their names to `hidden`, which has those that `root` carries already.
fn add_hidden_columns(
    mut root: types::Node,
    list: &SelectList,
    sort_columns: &[PathExpr],
    hidden: &mut Vec<String>,
    in_select: Vec<(types::Expression, String)>,
    above: Vec<(types::Expression, String)>,
) -> types::Node {
    let named = |(expr, name): (types::Expression, String)| match list {
        SelectList::Static(_) => Named::Expression(expr, Some(name)),
        SelectList::Dynamic(_) | SelectList::Unknown => Named::Hidden(expr, name),
    };
    if !in_select.is_empty() {
        hidden.extend(in_select.iter().map(|(_, name)| name.clone()));
        let types::Node::Map(items, _) = &mut root else {
            unreachable!("a SELECT list without a grouping or DISTINCT is the plan's top Map");
        };
        items.extend(in_select.into_iter().map(named));
    }
    if !above.is_empty() {
        let mut items = match list {
            SelectList::Static(projection) => {
                // What `above` alone reads ends here.
                let is_sorted = |name: &&String| sort_columns.contains(&name_path(name));
                let mut items = projection.visible();
                items.extend(hidden.iter().filter(is_sorted).map(|name| pass_through(name)));
                items
            }
            SelectList::Dynamic(_) | SelectList::Unknown => vec![Named::Star],
        };
        hidden.extend(above.iter().map(|(_, name)| name.clone()));
        items.extend(above.into_iter().map(named));
        root = types::Node::Map(items, Box::new(root));
    }
    root
}
