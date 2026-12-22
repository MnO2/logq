//! Required-field analysis: which source fields (and which nested JSON paths) a plan reads,
//! so scans can skip parsing or retaining the others. Whole-value, array and wildcard uses keep
//! the complete root.

use hashbrown::HashSet;

use crate::common::types::Variables;
use crate::execution::log_schema::LogSchema;
use crate::execution::types::{Aggregate, Expression, Formula, Named, NamedAggregate, Node};
use crate::syntax::ast::{PathExpr, PathSegment};
use std::collections::HashMap;

/// A required value either escapes as a whole or is only traversed through
/// named object attributes. Arrays and wildcard paths retain complete roots.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum JsonFieldProjection {
    All,
    Object(HashMap<String, JsonFieldProjection>),
}

impl JsonFieldProjection {
    fn insert(&mut self, path: &[PathSegment]) {
        if path.is_empty() {
            *self = Self::All;
        } else if let Self::Object(fields) = self {
            let PathSegment::AttrName(name) = &path[0] else {
                *self = Self::All;
                return;
            };
            fields
                .entry(name.clone())
                .or_insert_with(|| Self::Object(HashMap::new()))
                .insert(&path[1..]);
        }
    }

    pub(crate) fn children(&self) -> Option<&HashMap<String, Self>> {
        match self {
            Self::All => None,
            Self::Object(fields) => Some(fields),
        }
    }
}

/// The name of the column that holds each row's line (see [`JsonProjection::with_line`]). It
/// begins with NUL, which no identifier in a query can contain, and it is never looked up among
/// the JSON keys of a row.
pub(crate) const LINE_COLUMN: &str = "\u{0}line";

/// Internal prefix for flattened static nested JSON leaf columns (`\0leaf\0root\0child...`).
/// Any JSON root or nested key containing a NUL byte stays unflattened so this encoding is
/// strictly injective and never collides with [`LINE_COLUMN`] or user field names.
pub(crate) const LEAF_COLUMN_PREFIX: &str = "\u{0}leaf\u{0}";

/// Canonical internal batch column name for a flattened static nested JSON leaf path (`>= 2` segments).
pub(crate) fn leaf_column_name(segments: &[&str]) -> String {
    debug_assert!(segments.len() >= 2);
    let cap = LEAF_COLUMN_PREFIX.len() + segments.iter().map(|s| s.len() + 1).sum::<usize>();
    let mut out = String::with_capacity(cap);
    out.push_str(LEAF_COLUMN_PREFIX);
    for (i, seg) in segments.iter().enumerate() {
        if i > 0 {
            out.push('\u{0}');
        }
        out.push_str(seg);
    }
    out
}

/// Split a flattened leaf column name back into its attribute path segments, if it is one.
pub(crate) fn parse_leaf_column_name(name: &str) -> Option<std::str::Split<'_, char>> {
    name.strip_prefix(LEAF_COLUMN_PREFIX).map(|rest| rest.split('\u{0}'))
}

/// Insert a non-missing flattened leaf value back into nested `Value::Object` maps inside a
/// fallback row `Variables` map (used only on rare non-vectorized row fallbacks).
pub(crate) fn insert_nested_row_var<'a>(
    vars: &mut Variables,
    mut segments: std::str::Split<'a, char>,
    value: crate::common::types::Value,
) {
    use crate::common::types::Value;
    let Some(first) = segments.next() else { return };
    let rest: Vec<&str> = segments.collect();
    if rest.is_empty() {
        vars.insert(first.to_string(), value);
        return;
    }
    let entry = vars
        .entry(first.to_string())
        .or_insert_with(|| Value::Object(Box::new(Variables::new())));
    let mut current = entry;
    for &seg in &rest[..rest.len() - 1] {
        let Value::Object(map) = current else { return };
        current = map
            .entry(seg.to_string())
            .or_insert_with(|| Value::Object(Box::new(Variables::new())));
    }
    if let Value::Object(map) = current {
        map.insert(rest[rest.len() - 1].to_string(), value);
    }
}

/// Precompiled per-field extraction target for [`crate::execution::json_batch_scan::JsonBatchScanOperator`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum JsonTarget {
    /// Write the field's value directly into `columns[col_idx]`.
    Direct {
        col_idx: usize,
        projection: JsonFieldProjection,
    },
    /// Traverse a static nested JSON object directly into leaf columns `leaf_start..leaf_end`
    /// without building intermediate `Value::Object` / `LinkedHashMap` containers.
    Nested {
        leaf_start: usize,
        leaf_end: usize,
        /// Sorted `(child_key, target)` entries for deterministic column layout.
        children: Vec<(String, JsonTarget)>,
    },
}

/// Compiled JSONL batch scan plan derived from a [`JsonProjection`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct JsonScanPlan {
    /// Deduplicated root JSON field names in scan order.
    pub(crate) root_names: Vec<String>,
    /// One extraction target per root in `root_names`.
    pub(crate) root_targets: Vec<JsonTarget>,
    /// Output batch column names (flattened leaf names + unflattened root names), excluding [`LINE_COLUMN`].
    pub(crate) column_names: Vec<String>,
}

impl JsonFieldProjection {
    fn can_flatten_subtree(&self) -> bool {
        match self {
            Self::All => true,
            Self::Object(children) => {
                !children.is_empty()
                    && children
                        .iter()
                        .all(|(k, child)| !k.contains('\u{0}') && child.can_flatten_subtree())
            }
        }
    }

    fn compile_target(&self, path: &mut Vec<String>, column_names: &mut Vec<String>) -> JsonTarget {
        match self {
            Self::All => {
                let col_idx = column_names.len();
                let name = if path.len() == 1 {
                    path[0].clone()
                } else {
                    let refs: Vec<&str> = path.iter().map(String::as_str).collect();
                    leaf_column_name(&refs)
                };
                column_names.push(name);
                JsonTarget::Direct {
                    col_idx,
                    projection: Self::All,
                }
            }
            Self::Object(children) => {
                let leaf_start = column_names.len();
                let mut keys: Vec<&String> = children.keys().collect();
                keys.sort();
                let mut compiled_children = Vec::with_capacity(keys.len());
                for key in keys {
                    path.push(key.clone());
                    let child_target = children[key].compile_target(path, column_names);
                    path.pop();
                    compiled_children.push((key.clone(), child_target));
                }
                let leaf_end = column_names.len();
                JsonTarget::Nested {
                    leaf_start,
                    leaf_end,
                    children: compiled_children,
                }
            }
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct JsonProjection {
    names: Vec<String>,
    fields: HashMap<String, JsonFieldProjection>,
    all: bool,
    line: bool,
    /// Set on the nullable side of an outer join so unmatched rows NULL-pad the root object
    /// (`b.req = NULL` -> `b.req.status = MISSING`) rather than NULL-padding a flattened leaf.
    disable_leaf_flattening: bool,
    /// Specific root fields whose nested paths must stay unflattened (for example bare nested
    /// paths across multiple `preserve_bare` join inputs, so root-level shadowing and outer-join
    /// padding match `Record::merge` without disabling flattening on unrelated qualified paths).
    unflattened_roots: HashSet<String>,
}

impl JsonProjection {
    pub(crate) fn from_roots(roots: Vec<String>) -> Self {
        let mut projection = Self::default();
        for root in roots {
            projection.root(&root);
        }
        projection
    }

    /// The JSON root fields a scan decodes, in column order.
    pub(crate) fn names(&self) -> &[String] {
        &self.names
    }

    /// A scan with this projection also keeps every row's line, exactly as `read_line` frames
    /// it, in a last column named [`LINE_COLUMN`] — so a `SELECT *` can filter and sort on the
    /// decoded columns and rebuild the full record only for the rows it returns.
    pub(crate) fn with_line(mut self) -> Self {
        self.line = true;
        self
    }

    pub(crate) fn keeps_line(&self) -> bool {
        self.line
    }

    #[cfg(test)]
    pub(crate) fn without_leaf_flattening(mut self) -> Self {
        self.disable_leaf_flattening = true;
        self
    }

    /// The columns of a scan's batches: the decoded fields, then the line if it is kept.
    pub(crate) fn column_names(&self) -> Vec<String> {
        let mut names = self.names.clone();
        if self.line {
            names.push(LINE_COLUMN.to_string());
        }
        names
    }

    /// Compile this projection into a JSONL batch scan plan that flattens pure static nested
    /// `AttrName` leaf paths into direct typed columns whenever sound.
    pub(crate) fn json_scan_plan(&self) -> JsonScanPlan {
        let mut seen = hashbrown::HashSet::with_capacity(self.names.len());
        let mut root_names = Vec::with_capacity(self.names.len());
        let mut root_targets = Vec::with_capacity(self.names.len());
        let mut column_names = Vec::with_capacity(self.names.len());
        let mut path_buf = Vec::new();
        for field in &self.names {
            if !seen.insert(field.as_str()) {
                continue;
            }
            let proj = &self.fields[field];
            root_names.push(field.clone());
            let can_flatten = !self.disable_leaf_flattening
                && !self.unflattened_roots.contains(field)
                && !field.contains('\u{0}')
                && matches!(proj, JsonFieldProjection::Object(_))
                && proj.can_flatten_subtree();
            if can_flatten {
                path_buf.clear();
                path_buf.push(field.clone());
                root_targets.push(proj.compile_target(&mut path_buf, &mut column_names));
            } else {
                let col_idx = column_names.len();
                column_names.push(field.clone());
                root_targets.push(JsonTarget::Direct {
                    col_idx,
                    projection: proj.clone(),
                });
            }
        }
        JsonScanPlan {
            root_names,
            root_targets,
            column_names,
        }
    }

    /// The columns emitted by [`crate::execution::json_batch_scan::JsonBatchScanOperator`]:
    /// flattened static nested leaf columns plus unflattened roots, then [`LINE_COLUMN`] if kept.
    pub(crate) fn json_column_names(&self) -> Vec<String> {
        let mut names = self.json_scan_plan().column_names;
        if self.line {
            names.push(LINE_COLUMN.to_string());
        }
        names
    }

    pub(crate) fn fields(&self) -> &HashMap<String, JsonFieldProjection> {
        &self.fields
    }
}

/// Reuse the same plan walk for fixed-schema roots and JSON object paths.
trait FieldCollector {
    fn path(&mut self, path: &PathExpr);
    fn root(&mut self, name: &str);
    fn all(&mut self);
    fn star(&mut self) {
        self.all();
    }
}

impl FieldCollector for HashSet<String> {
    fn path(&mut self, path: &PathExpr) {
        if let Some(PathSegment::AttrName(name) | PathSegment::ArrayIndex(name, _)) = path.path_segments.first() {
            self.root(name);
        }
        if path
            .path_segments
            .iter()
            .any(|segment| matches!(segment, PathSegment::Wildcard | PathSegment::WildcardAttr))
        {
            self.all();
        }
    }

    fn root(&mut self, name: &str) {
        self.insert(name.to_owned());
    }

    fn all(&mut self) {
        self.root("*");
    }
}

impl FieldCollector for JsonProjection {
    fn path(&mut self, path: &PathExpr) {
        if path
            .path_segments
            .iter()
            .any(|segment| matches!(segment, PathSegment::Wildcard | PathSegment::WildcardAttr))
        {
            self.all();
            return;
        }
        let Some(PathSegment::AttrName(name) | PathSegment::ArrayIndex(name, _)) = path.path_segments.first() else {
            self.all();
            return;
        };
        // Indexed access has separate runtime semantics; keep its entire root.
        if path
            .path_segments
            .iter()
            .any(|segment| matches!(segment, PathSegment::ArrayIndex(..)))
        {
            self.root(name);
            return;
        }
        if !self.fields.contains_key(name) {
            self.names.push(name.clone());
        }
        self.fields
            .entry(name.clone())
            .or_insert_with(|| JsonFieldProjection::Object(HashMap::new()))
            .insert(&path.path_segments[1..]);
    }

    fn root(&mut self, name: &str) {
        if self.fields.insert(name.to_owned(), JsonFieldProjection::All).is_none() {
            self.names.push(name.to_owned());
        }
    }

    fn all(&mut self) {
        self.all = true;
    }
}

/// Walk an Expression, collecting all field names it references.
fn collect_expr_fields(expr: &Expression, out: &mut impl FieldCollector) {
    match expr {
        Expression::Variable(path_expr) => {
            out.path(path_expr);
        }
        Expression::Constant(_) => {}
        Expression::Function(_, args, _) => {
            for arg in args {
                collect_named_fields(arg, out);
            }
        }
        Expression::Branch(branches, else_expr) => {
            for (formula, then_expr) in branches {
                collect_formula_fields(formula, out);
                collect_expr_fields(then_expr, out);
            }
            if let Some(expr) = else_expr {
                collect_expr_fields(expr, out);
            }
        }
        Expression::Cast(inner, _, _) => {
            collect_expr_fields(inner, out);
        }
        Expression::Logic(formula) => {
            collect_formula_fields(formula, out);
        }
        Expression::Subquery(_, _) => {
            // A subquery is not correlated (it is evaluated once, before the outer query, over
            // its own FROM), so it reads no field of the outer row.
        }
        Expression::Coalesce(exprs) => {
            for e in exprs {
                collect_expr_fields(e, out);
            }
        }
        Expression::NullIf(left, right) => {
            collect_expr_fields(left, out);
            collect_expr_fields(right, out);
        }
        Expression::SimpleCase {
            operand,
            branches,
            else_expr,
        } => {
            collect_expr_fields(operand, out);
            for (when_expr, then_expr) in branches {
                collect_expr_fields(when_expr, out);
                collect_expr_fields(then_expr, out);
            }
            if let Some(expr) = else_expr {
                collect_expr_fields(expr, out);
            }
        }
    }
}

/// Walk a Formula, collecting all field names it references.
fn collect_formula_fields(formula: &Formula, out: &mut impl FieldCollector) {
    match formula {
        Formula::Constant(_) => {}
        Formula::Predicate(_, left, right, _) => {
            collect_expr_fields(left, out);
            collect_expr_fields(right, out);
        }
        Formula::And(left, right) | Formula::Or(left, right) => {
            collect_formula_fields(left, out);
            collect_formula_fields(right, out);
        }
        Formula::Not(inner) => {
            collect_formula_fields(inner, out);
        }
        Formula::IsNull(e)
        | Formula::IsNotNull(e)
        | Formula::IsMissing(e)
        | Formula::IsNotMissing(e)
        | Formula::ExpressionPredicate(e) => {
            collect_expr_fields(e, out);
        }
        Formula::Like(left, right, _)
        | Formula::NotLike(left, right, _)
        | Formula::ILike(left, right, _)
        | Formula::NotILike(left, right, _) => {
            collect_expr_fields(left, out);
            collect_expr_fields(right, out);
        }
        Formula::In(expr, list) | Formula::NotIn(expr, list) => {
            collect_expr_fields(expr, out);
            for item in list {
                collect_expr_fields(item, out);
            }
        }
        Formula::InSubquery(expr, _, _) | Formula::NotInSubquery(expr, _, _) | Formula::InSet { expr, .. } => {
            // Subqueries have their own independent projections; only the outer probe expression
            // reads fields from the outer table.
            collect_expr_fields(expr, out);
        }
        Formula::Exists(_) | Formula::SlotGroupIs(_) => {}
        Formula::Between { expr, lower, upper, .. } => {
            collect_expr_fields(expr, out);
            collect_expr_fields(lower, out);
            collect_expr_fields(upper, out);
        }
    }
}

/// Handle Named::Expression and Named::Star.
fn collect_named_fields(named: &Named, out: &mut impl FieldCollector) {
    match named {
        Named::Expression(expr, _) | Named::Hidden(expr, _) => {
            collect_expr_fields(expr, out);
        }
        Named::Star | Named::DropHidden(_) | Named::TagSlotGroup(_) | Named::CollapseSlots(_) => {
            out.star();
        }
        Named::QualifiedStar(_) => {
            out.all();
        }
    }
}

/// Whether `node` contains a closed projection boundary (`Map` without `Named::Star`,
/// or `GroupBy`) above its leaf data source(s), meaning operators above `node` refer
/// only to `node`'s output columns rather than raw leaf columns.
fn has_closed_projection(node: &Node) -> bool {
    match node {
        Node::Map(named_list, source) => {
            !named_list.iter().any(Named::is_non_expression) || has_closed_projection(source)
        }
        Node::GroupBy(..) => true,
        Node::Filter(source, _)
        | Node::Limit(_, source)
        | Node::Offset(_, source)
        | Node::OrderBy(_, _, source)
        | Node::Distinct(source) => has_closed_projection(source),
        _ => false,
    }
}

/// Walk a plan tree Node, collecting all leaf-table field names referenced.
fn collect_node_fields(node: &Node, out: &mut impl FieldCollector) {
    match node {
        Node::Map(named_list, source) => {
            if has_closed_projection(source) {
                collect_node_fields(source, out);
            } else {
                for named in named_list {
                    collect_named_fields(named, out);
                }
                collect_node_fields(source, out);
            }
        }
        Node::Filter(source, formula) => {
            if !has_closed_projection(source) {
                collect_formula_fields(formula, out);
            }
            collect_node_fields(source, out);
        }
        Node::GroupBy(keys, aggregates, source) => {
            if aggregates
                .iter()
                .any(|na| matches!(na.aggregate, Aggregate::GroupAs(_, Named::Star)))
            {
                out.all();
            }
            if !has_closed_projection(source) {
                // Collect key path names
                for key_path in keys {
                    out.path(key_path);
                }
                // Collect aggregate field references
                collect_aggregate_fields(aggregates, out);
            }
            collect_node_fields(source, out);
        }
        Node::Limit(_, source) | Node::Offset(_, source) | Node::Distinct(source) => {
            collect_node_fields(source, out);
        }
        Node::OrderBy(columns, _, source) => {
            if !has_closed_projection(source) {
                for col_path in columns {
                    out.path(col_path);
                }
            }
            collect_node_fields(source, out);
        }
        Node::DataSource(_, _) | Node::Alias(_, _, _, _) => {
            // Base / scope boundary — `Alias` computes its own independent projection for its child.
        }
        Node::Unnest {
            path,
            condition,
            source,
            ..
        } => {
            out.path(path);
            if let Some(cond) = condition {
                collect_formula_fields(cond, out);
            }
            collect_node_fields(source, out);
        }
        Node::CrossJoin(left, right) | Node::Union(left, right, _) => {
            collect_node_fields(left, out);
            collect_node_fields(right, out);
        }
        Node::LeftJoin(left, right, condition)
        | Node::RightJoin(left, right, condition)
        | Node::FullJoin(left, right, condition) => {
            collect_node_fields(left, out);
            collect_node_fields(right, out);
            collect_formula_fields(condition, out);
        }
        Node::Intersect(left, right, _, _) | Node::Except(left, right, _, _) => {
            collect_node_fields(left, out);
            collect_node_fields(right, out);
        }
        Node::HashJoin {
            left,
            right,
            equi_keys,
            residual,
            ..
        } => {
            collect_node_fields(left, out);
            collect_node_fields(right, out);
            for (lk, rk) in equi_keys {
                out.path(lk);
                out.path(rk);
            }
            if let Some(r) = residual {
                collect_formula_fields(r, out);
            }
        }
    }
}

/// Collect field names from aggregates in a GroupBy node.
fn collect_aggregate_fields(aggregates: &[NamedAggregate], out: &mut impl FieldCollector) {
    for na in aggregates {
        match &na.aggregate {
            Aggregate::Count(_, Named::Star) => {}
            Aggregate::Avg(_, named)
            | Aggregate::Count(_, named)
            | Aggregate::First(_, named)
            | Aggregate::Last(_, named)
            | Aggregate::Max(_, named)
            | Aggregate::Min(_, named)
            | Aggregate::Sum(_, named)
            | Aggregate::CountDistinct(_, named)
            | Aggregate::SumDistinct(_, named)
            | Aggregate::AvgDistinct(_, named)
            | Aggregate::ApproxCountDistinct(_, named)
            | Aggregate::GroupAs(_, named) => {
                collect_named_fields(named, out);
            }
            Aggregate::PercentileDisc(_, col_name) | Aggregate::ApproxPercentile(_, col_name) => {
                out.root(col_name);
            }
        }
    }
}

/// Convert a set of field names to sorted, deduplicated schema indices.
/// If `"*"` is present, returns all field indices.
fn resolve_field_names(names: &HashSet<String>, schema: &LogSchema) -> Vec<usize> {
    if names.contains("*") {
        return (0..schema.field_count()).collect();
    }
    let mut indices: Vec<usize> = names.iter().filter_map(|name| schema.field_index(name)).collect();
    indices.sort_unstable();
    indices.dedup();
    indices
}

/// Extract field indices referenced by a Formula (for filter pushdown).
pub(crate) fn extract_fields_from_formula(formula: &Formula, schema: &LogSchema) -> Vec<usize> {
    let mut names = HashSet::new();
    collect_formula_fields(formula, &mut names);
    resolve_field_names(&names, schema)
}

/// Extract all field indices referenced anywhere in a plan tree.
/// Main entry point for field dependency analysis.
pub(crate) fn extract_required_fields(node: &Node, schema: &LogSchema) -> Vec<usize> {
    let mut names = HashSet::new();
    collect_node_fields(node, &mut names);
    resolve_field_names(&names, schema)
}

/// Whether `node` has a projection or aggregation above its leaf data source(s), so
/// field analysis knows the exact set of required columns rather than needing all columns.
pub(crate) fn has_output_projection(node: &Node) -> bool {
    match node {
        Node::Map(..) | Node::GroupBy(..) => true,
        Node::Filter(source, _)
        | Node::Limit(_, source)
        | Node::Offset(_, source)
        | Node::OrderBy(_, _, source)
        | Node::Distinct(source) => has_output_projection(source),
        _ => false,
    }
}

/// Required JSON root fields. None preserves complete objects for wildcard,
/// bound-table, join and subquery shapes; Some(empty) is a validation-only scan.
pub(crate) fn extract_required_json_fields(node: &Node) -> Option<JsonProjection> {
    if !has_output_projection(node) {
        return None;
    }

    fn has_scoped_source(node: &Node) -> bool {
        match node {
            Node::DataSource(_, bindings) => !bindings.is_empty(),
            Node::Map(_, source)
            | Node::Filter(source, _)
            | Node::GroupBy(_, _, source)
            | Node::Limit(_, source)
            | Node::Offset(_, source)
            | Node::OrderBy(_, _, source)
            | Node::Distinct(source) => has_scoped_source(source),
            _ => true,
        }
    }
    if has_scoped_source(node) {
        return None;
    }
    let mut fields = JsonProjection::default();
    collect_node_fields(node, &mut fields);
    if fields.all {
        return None;
    }
    fields.names.sort();
    Some(fields)
}

/// The scan projection of a `SELECT *`: the fields its WHERE and its sort keys read, and each
/// row's line. `None` when the predicate may read any field (a wildcard path or a subquery).
pub(crate) fn star_scan_projection(
    filter: Option<&Formula>,
    sort_keys: &[PathExpr],
    _variables: &Variables,
) -> Option<JsonProjection> {
    let mut fields = JsonProjection::default();
    if let Some(formula) = filter {
        collect_formula_fields(formula, &mut fields);
    }
    for key in sort_keys {
        // A sort key is compared as the whole value of its root field.
        if let Some(PathSegment::AttrName(name)) = key.path_segments.first() {
            fields.root(name);
        }
    }
    if fields.all || fields.names.iter().any(|name| name.contains('\u{0}')) {
        return None;
    }
    fields.names.sort();
    Some(fields.with_line())
}

/// Root-only view for pipeline eligibility and fixed-schema diagnostics.
pub(crate) fn extract_required_root_names(node: &Node) -> Option<Vec<String>> {
    extract_required_json_fields(node).map(|fields| fields.names)
}

/// Per-table projections extracted for a query whose leaf `DataSource`s carry table-alias
/// bindings (e.g., `HashJoin` trees or aliased single-table queries).
#[derive(Clone, Debug, Default)]
pub(crate) struct ScopedProjections {
    /// Required JSON (or fixed-schema root) fields per table alias, with the table alias stripped.
    pub(crate) by_alias: HashMap<String, JsonProjection>,
    /// Per table alias, root columns referenced via qualified `alias.col` paths.
    pub(crate) qualified_cols: HashMap<String, HashSet<String>>,
    /// Root columns referenced via bare (unqualified) paths.
    pub(crate) bare_cols: HashSet<String>,
}

impl ScopedProjections {
    /// Fixed-format field indices required for a given table `alias` against `schema`.
    pub(crate) fn fixed_fields_for(&self, alias: &str, schema: &LogSchema) -> Vec<usize> {
        let Some(proj) = self.by_alias.get(alias) else {
            return Vec::new();
        };
        let names: HashSet<String> = proj.names().iter().cloned().collect();
        resolve_field_names(&names, schema)
    }

    pub(crate) fn is_qualified(&self, alias: &str, col: &str) -> bool {
        let root = parse_leaf_column_name(col).and_then(|mut s| s.next()).unwrap_or(col);
        self.qualified_cols.get(alias).is_some_and(|set| set.contains(root))
    }

    pub(crate) fn is_bare(&self, col: &str) -> bool {
        let root = parse_leaf_column_name(col).and_then(|mut s| s.next()).unwrap_or(col);
        self.bare_cols.contains(root)
    }
}

struct ScopedCollector<'a> {
    /// `(alias, preserve_bare, allow_bare_alias)` for every leaf table in the scoped subtree.
    aliases: &'a [(String, bool, bool)],
    /// `true` when every scoped leaf is a `Node::Alias` (CTE or derived table with its own closed
    /// projection) rather than a dynamic `DataSource`, so outer `SELECT *` can still run in batch.
    allow_star: bool,
    projections: ScopedProjections,
    unsupported: bool,
}

impl FieldCollector for ScopedCollector<'_> {
    fn path(&mut self, path: &PathExpr) {
        if self.unsupported {
            return;
        }
        if path
            .path_segments
            .iter()
            .any(|seg| matches!(seg, PathSegment::Wildcard | PathSegment::WildcardAttr))
        {
            self.unsupported = true;
            return;
        }
        let Some(first) = path.path_segments.first() else {
            self.unsupported = true;
            return;
        };
        // Qualified path: `alias.field...` (or bare whole-alias reference when `allow_bare_alias`).
        if let PathSegment::AttrName(alias) = first {
            if let Some((_, _, allow_bare_alias)) = self.aliases.iter().find(|(a, _, _)| a == alias) {
                if path.path_segments.len() >= 2 {
                    let stripped = PathExpr::new(path.path_segments[1..].to_vec());
                    let Some(PathSegment::AttrName(root) | PathSegment::ArrayIndex(root, _)) =
                        stripped.path_segments.first()
                    else {
                        self.unsupported = true;
                        return;
                    };
                    self.projections
                        .qualified_cols
                        .entry(alias.clone())
                        .or_default()
                        .insert(root.clone());
                    let proj = self.projections.by_alias.entry(alias.clone()).or_default();
                    proj.path(&stripped);
                    if proj.all {
                        self.unsupported = true;
                    }
                    return;
                }
                if *allow_bare_alias {
                    // Whole-alias reference (e.g. `SELECT a FROM a JOIN b`) requires row Object.
                    self.unsupported = true;
                    return;
                }
                // Qualifier-only scope (unaliased single-table `FROM it`): bare `it` resolves as
                // an ordinary row attribute rather than a whole-row Object; fall through below.
            }
        }
        // Bare path: could come from any leaf table with `preserve_bare == true`.
        let (PathSegment::AttrName(root) | PathSegment::ArrayIndex(root, _)) = first else {
            self.unsupported = true;
            return;
        };
        self.projections.bare_cols.insert(root.clone());
        for (alias, preserve_bare, _) in self.aliases {
            if *preserve_bare {
                let proj = self.projections.by_alias.entry(alias.clone()).or_default();
                proj.path(path);
                if proj.all {
                    self.unsupported = true;
                    return;
                }
            }
        }
    }

    fn root(&mut self, name: &str) {
        self.path(&PathExpr::new(vec![PathSegment::AttrName(name.to_owned())]));
    }

    fn all(&mut self) {
        self.unsupported = true;
    }

    fn star(&mut self) {
        if !self.allow_star {
            self.unsupported = true;
        }
    }
}

/// Extract per-table projections for a query containing aliased `DataSource`s (such as
/// `HashJoin` trees). Returns `None` for unaliased single-table queries, `SELECT *`,
/// whole-alias references, duplicate aliases, subqueries, or unsupported join types.
pub(crate) fn extract_scoped_projections(node: &Node) -> Option<ScopedProjections> {
    if !has_output_projection(node) {
        return None;
    }

    // Walk down to the innermost scope boundary (the `Map` directly above the join/source,
    // or a `GroupBy` if no `Map` sits below it).
    fn find_scoped_root(node: &Node) -> Option<&Node> {
        match node {
            Node::Map(_, source) => {
                if let Some(deeper) = find_scoped_root(source) {
                    Some(deeper)
                } else {
                    Some(node)
                }
            }
            Node::GroupBy(_, _, source) => {
                if let Some(deeper) = find_scoped_root(source) {
                    Some(deeper)
                } else {
                    Some(node)
                }
            }
            Node::Filter(source, _)
            | Node::Limit(_, source)
            | Node::Offset(_, source)
            | Node::OrderBy(_, _, source)
            | Node::Distinct(source) => find_scoped_root(source),
            _ => None,
        }
    }

    // Collect `(alias, preserve_bare, allow_bare_alias)` for all leaf `DataSource`s under the scoped root,
    // tracking aliases that can be NULL-padded by an enclosing outer join and whether any
    // leaf is a direct `DataSource` (which cannot run `SELECT *` in batch without column pruning).
    fn collect_aliases(
        node: &Node,
        nullable: bool,
        out: &mut Vec<(String, bool, bool)>,
        nullable_aliases: &mut HashSet<String>,
        has_datasource_leaf: &mut bool,
    ) -> bool {
        match node {
            Node::DataSource(_, bindings) => {
                if bindings.len() != 1 {
                    return false;
                }
                let b = &bindings[0];
                if !b.path_expr.path_segments.is_empty() || b.idx_name.is_some() {
                    return false;
                }
                if out.iter().any(|(a, _, _)| a == &b.name) {
                    // Duplicate aliases in the same join tree stay on row fallback.
                    return false;
                }
                if nullable {
                    nullable_aliases.insert(b.name.clone());
                }
                *has_datasource_leaf = true;
                out.push((b.name.clone(), b.preserve_source, b.allow_bare_alias));
                true
            }
            Node::Alias(alias, preserve_bare, allow_bare_alias, _) => {
                if out.iter().any(|(a, _, _)| a == alias) {
                    return false;
                }
                if nullable {
                    nullable_aliases.insert(alias.clone());
                }
                out.push((alias.clone(), *preserve_bare, *allow_bare_alias));
                true
            }
            Node::Filter(source, _)
            | Node::Map(_, source)
            | Node::GroupBy(_, _, source)
            | Node::Limit(_, source)
            | Node::Offset(_, source)
            | Node::OrderBy(_, _, source)
            | Node::Distinct(source) => collect_aliases(source, nullable, out, nullable_aliases, has_datasource_leaf),
            Node::HashJoin {
                left, right, join_type, ..
            } => {
                use crate::execution::types::LogicalJoinType;
                // Both `Left` and swapped `Right` keep the preserved probe side in `left`
                // and the nullable build side in `right`; `Full` makes both sides nullable.
                let left_null = nullable || *join_type == LogicalJoinType::Full;
                let right_null = nullable
                    || matches!(
                        join_type,
                        LogicalJoinType::Left | LogicalJoinType::Right | LogicalJoinType::Full
                    );
                collect_aliases(left, left_null, out, nullable_aliases, has_datasource_leaf)
                    && collect_aliases(right, right_null, out, nullable_aliases, has_datasource_leaf)
            }
            Node::CrossJoin(..)
            | Node::Unnest { .. }
            | Node::LeftJoin(..)
            | Node::RightJoin(..)
            | Node::FullJoin(..)
            | Node::Union(..)
            | Node::Intersect(..)
            | Node::Except(..) => false,
        }
    }

    let scoped_root = find_scoped_root(node)?;
    let mut aliases = Vec::new();
    let mut nullable_aliases = HashSet::new();
    let mut has_datasource_leaf = false;
    if !collect_aliases(
        scoped_root,
        false,
        &mut aliases,
        &mut nullable_aliases,
        &mut has_datasource_leaf,
    ) || aliases.is_empty()
    {
        return None;
    }

    let mut collector = ScopedCollector {
        aliases: &aliases,
        allow_star: !has_datasource_leaf && aliases.len() == 1,
        projections: ScopedProjections::default(),
        unsupported: false,
    };
    for (alias, _, _) in &aliases {
        collector.projections.by_alias.entry(alias.clone()).or_default();
    }
    collect_node_fields(scoped_root, &mut collector);
    if collector.unsupported {
        return None;
    }
    let preserve_bare_count = aliases.iter().filter(|(_, pb, _)| *pb).count();
    for (alias, proj) in &mut collector.projections.by_alias {
        proj.names.sort();
        if nullable_aliases.contains(alias) {
            proj.disable_leaf_flattening = true;
        }
        if preserve_bare_count > 1 && aliases.iter().any(|(a, pb, _)| a == alias && *pb) {
            for root in &collector.projections.bare_cols {
                if matches!(proj.fields.get(root), Some(JsonFieldProjection::Object(_))) {
                    proj.unflattened_roots.insert(root.clone());
                }
            }
        }
    }
    Some(collector.projections)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::position::Position;
    use crate::common::types::{DataSource, Value};
    use crate::execution::types::{Expression, Formula, Named, Node, Relation};
    use crate::syntax::ast::{PathExpr, PathSegment};
    use std::path::PathBuf;

    /// Helper: build a Variable expression for a single field name.
    fn var(name: &str) -> Expression {
        Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(name.to_string())]))
    }

    /// Helper: build a string constant.
    fn str_const(s: &str) -> Expression {
        Expression::Constant(Value::String(s.to_string().into()))
    }

    fn elb_schema() -> LogSchema {
        LogSchema::from_format("elb")
    }

    #[test]
    fn bare_json_source_requires_complete_records() {
        let source = Node::DataSource(
            DataSource::File(PathBuf::from("input.jsonl"), "jsonl".into(), "it".into()),
            vec![],
        );
        assert_eq!(extract_required_root_names(&source), None);
    }

    #[test]
    fn test_simple_filter_extracts_one_field() {
        let formula = Formula::Predicate(
            Relation::Equal,
            Box::new(var("elb_status_code")),
            Box::new(str_const("200")),
            Position::UNKNOWN,
        );
        let schema = elb_schema();
        let fields = extract_fields_from_formula(&formula, &schema);
        assert_eq!(fields.len(), 1);
        assert_eq!(fields[0], schema.field_index("elb_status_code").unwrap());
    }

    #[test]
    fn test_and_filter_extracts_both_fields() {
        let formula = Formula::And(
            Box::new(Formula::Predicate(
                Relation::Equal,
                Box::new(var("elb_status_code")),
                Box::new(str_const("200")),
                Position::UNKNOWN,
            )),
            Box::new(Formula::Predicate(
                Relation::MoreThan,
                Box::new(var("request_processing_time")),
                Box::new(str_const("0.5")),
                Position::UNKNOWN,
            )),
        );
        let schema = elb_schema();
        let fields = extract_fields_from_formula(&formula, &schema);
        assert_eq!(fields.len(), 2);
        assert!(fields.contains(&schema.field_index("elb_status_code").unwrap()));
        assert!(fields.contains(&schema.field_index("request_processing_time").unwrap()));
    }

    #[test]
    fn test_node_star_returns_all_fields() {
        let schema = elb_schema();
        let node = Node::Map(
            vec![Named::Star],
            Box::new(Node::DataSource(
                DataSource::File(PathBuf::from("/dev/null"), "elb".to_string(), "log".to_string()),
                vec![],
            )),
        );
        let fields = extract_required_fields(&node, &schema);
        assert_eq!(fields.len(), schema.field_count());
    }

    #[test]
    fn test_node_select_specific_fields() {
        let schema = elb_schema();
        let node = Node::Map(
            vec![Named::Expression(var("elb_status_code"), None)],
            Box::new(Node::DataSource(
                DataSource::File(PathBuf::from("/dev/null"), "elb".to_string(), "log".to_string()),
                vec![],
            )),
        );
        let fields = extract_required_fields(&node, &schema);
        assert_eq!(fields.len(), 1);
        assert_eq!(fields[0], schema.field_index("elb_status_code").unwrap());
    }

    #[test]
    fn test_filter_plus_projection() {
        let schema = elb_schema();
        let node = Node::Map(
            vec![Named::Expression(var("timestamp"), None)],
            Box::new(Node::Filter(
                Box::new(Node::DataSource(
                    DataSource::File(PathBuf::from("/dev/null"), "elb".to_string(), "log".to_string()),
                    vec![],
                )),
                Box::new(Formula::Predicate(
                    Relation::Equal,
                    Box::new(var("elb_status_code")),
                    Box::new(str_const("200")),
                    Position::UNKNOWN,
                )),
            )),
        );
        let fields = extract_required_fields(&node, &schema);
        assert_eq!(fields.len(), 2);
        assert!(fields.contains(&schema.field_index("timestamp").unwrap()));
        assert!(fields.contains(&schema.field_index("elb_status_code").unwrap()));
    }

    #[test]
    fn test_expression_predicate_recurses() {
        let formula = Formula::ExpressionPredicate(Box::new(var("elb_status_code")));
        let schema = elb_schema();
        let fields = extract_fields_from_formula(&formula, &schema);
        assert_eq!(fields.len(), 1);
        assert_eq!(fields[0], schema.field_index("elb_status_code").unwrap());
    }

    #[test]
    fn test_like_extracts_field() {
        let formula = Formula::Like(
            Box::new(var("request")),
            Box::new(str_const("%GET%")),
            Position::UNKNOWN,
        );
        let schema = elb_schema();
        let fields = extract_fields_from_formula(&formula, &schema);
        assert_eq!(fields.len(), 1);
        assert_eq!(fields[0], schema.field_index("request").unwrap());
    }

    #[test]
    fn test_unknown_field_ignored() {
        let formula = Formula::Predicate(
            Relation::Equal,
            Box::new(var("nonexistent_field")),
            Box::new(str_const("200")),
            Position::UNKNOWN,
        );
        let schema = elb_schema();
        let fields = extract_fields_from_formula(&formula, &schema);
        assert_eq!(fields.len(), 0);
    }

    #[test]
    fn json_projection_array_paths_retain_complete_roots_and_wildcards_disable_pruning() {
        let source = || Box::new(Node::DataSource(DataSource::Stdin("jsonl".into(), "it".into()), vec![]));
        for segments in [
            vec![
                PathSegment::ArrayIndex("items".into(), 0),
                PathSegment::AttrName("v".into()),
            ],
            vec![
                PathSegment::AttrName("items".into()),
                PathSegment::ArrayIndex("nested".into(), 0),
                PathSegment::AttrName("v".into()),
            ],
        ] {
            let node = Node::Map(
                vec![Named::Expression(Expression::Variable(PathExpr::new(segments)), None)],
                source(),
            );
            let fields = extract_required_json_fields(&node).unwrap();
            assert_eq!(fields.fields().get("items"), Some(&JsonFieldProjection::All));
        }
        for segment in [PathSegment::Wildcard, PathSegment::WildcardAttr] {
            let node = Node::Map(
                vec![Named::Expression(
                    Expression::Variable(PathExpr::new(vec![PathSegment::AttrName("items".into()), segment])),
                    None,
                )],
                source(),
            );
            assert!(extract_required_json_fields(&node).is_none());
        }
    }
}
