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

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct JsonProjection {
    names: Vec<String>,
    fields: HashMap<String, JsonFieldProjection>,
    all: bool,
    line: bool,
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

    /// The columns of a scan's batches: the decoded fields, then the line if it is kept.
    pub(crate) fn column_names(&self) -> Vec<String> {
        let mut names = self.names.clone();
        if self.line {
            names.push(LINE_COLUMN.to_string());
        }
        names
    }

    pub(crate) fn fields(&self) -> &HashMap<String, JsonFieldProjection> {
        &self.fields
    }

    pub(crate) fn retain_roots(&mut self, mut retain: impl FnMut(&str) -> bool) {
        self.fields.retain(|name, _| retain(name));
        self.names.retain(|name| self.fields.contains_key(name));
    }
}

/// Reuse the same plan walk for fixed-schema roots and JSON object paths.
trait FieldCollector {
    fn path(&mut self, path: &PathExpr);
    fn root(&mut self, name: &str);
    fn all(&mut self);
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
        Expression::Function(_, args) => {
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
        Expression::Cast(inner, _) => {
            collect_expr_fields(inner, out);
        }
        Expression::Logic(formula) => {
            collect_formula_fields(formula, out);
        }
        Expression::Subquery(_) => {
            // A subquery is not correlated (it is evaluated once, before the outer query, over
            // its own FROM), so it reads no field of the outer row.
        }
    }
}

/// Walk a Formula, collecting all field names it references.
fn collect_formula_fields(formula: &Formula, out: &mut impl FieldCollector) {
    match formula {
        Formula::Constant(_) => {}
        Formula::Predicate(_, left, right) => {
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
        Formula::Like(left, right) | Formula::NotLike(left, right) => {
            collect_expr_fields(left, out);
            collect_expr_fields(right, out);
        }
        Formula::In(expr, list) | Formula::NotIn(expr, list) => {
            collect_expr_fields(expr, out);
            for item in list {
                collect_expr_fields(item, out);
            }
        }
        Formula::InSubquery(expr, _) | Formula::NotInSubquery(expr, _) | Formula::InSet { expr, .. } => {
            // Subqueries have their own independent projections; only the outer probe expression
            // reads fields from the outer table.
            collect_expr_fields(expr, out);
        }
        Formula::Exists(_) => {}
    }
}

/// Handle Named::Expression and Named::Star.
fn collect_named_fields(named: &Named, out: &mut impl FieldCollector) {
    match named {
        Named::Expression(expr, _) => {
            collect_expr_fields(expr, out);
        }
        Named::Star => {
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
            !named_list.iter().any(|n| matches!(n, Named::Star)) || has_closed_projection(source)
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
        Node::DataSource(_, _) | Node::Alias(_, _, _) => {
            // Base / scope boundary — `Alias` computes its own independent projection for its child.
        }
        Node::CrossJoin(left, right) | Node::Union(left, right) => {
            collect_node_fields(left, out);
            collect_node_fields(right, out);
        }
        Node::LeftJoin(left, right, condition) => {
            collect_node_fields(left, out);
            collect_node_fields(right, out);
            collect_formula_fields(condition, out);
        }
        Node::Intersect(left, right, _) | Node::Except(left, right, _) => {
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

/// Required JSON root fields. None preserves complete objects for wildcard,
/// bound-table, join and subquery shapes; Some(empty) is a validation-only scan.
pub(crate) fn extract_required_json_fields(node: &Node) -> Option<JsonProjection> {
    fn has_output_projection(node: &Node) -> bool {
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
    variables: &Variables,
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
    if fields.all {
        return None;
    }
    fields.retain_roots(|name| !variables.contains_key(name));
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
        self.qualified_cols.get(alias).is_some_and(|set| set.contains(col))
    }

    pub(crate) fn is_bare(&self, col: &str) -> bool {
        self.bare_cols.contains(col)
    }
}

struct ScopedCollector<'a> {
    /// `(alias, preserve_bare)` for every leaf table in the scoped subtree.
    aliases: &'a [(String, bool)],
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
        // Qualified path: `alias.field...`
        if let PathSegment::AttrName(alias) = first {
            if self.aliases.iter().any(|(a, _)| a == alias) {
                if path.path_segments.len() < 2 {
                    // Whole-alias reference (e.g. `SELECT a FROM a JOIN b`) requires row Object.
                    self.unsupported = true;
                    return;
                }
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
        }
        // Bare path: could come from any leaf table with `preserve_bare == true`.
        let (PathSegment::AttrName(root) | PathSegment::ArrayIndex(root, _)) = first else {
            self.unsupported = true;
            return;
        };
        self.projections.bare_cols.insert(root.clone());
        for (alias, preserve_bare) in self.aliases {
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
}

/// Extract per-table projections for a query containing aliased `DataSource`s (such as
/// `HashJoin` trees). Returns `None` for unaliased single-table queries, `SELECT *`,
/// whole-alias references, duplicate aliases, subqueries, or unsupported join types.
pub(crate) fn extract_scoped_projections(node: &Node) -> Option<ScopedProjections> {
    fn has_output_projection(node: &Node) -> bool {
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

    // Collect `(alias, preserve_bare)` for all leaf `DataSource`s under the scoped root.
    fn collect_aliases(node: &Node, out: &mut Vec<(String, bool)>) -> bool {
        match node {
            Node::DataSource(_, bindings) => {
                if bindings.len() != 1 {
                    return false;
                }
                let b = &bindings[0];
                if !b.path_expr.path_segments.is_empty() || b.idx_name.is_some() {
                    return false;
                }
                if out.iter().any(|(a, _)| a == &b.name) {
                    // Duplicate aliases in the same join tree stay on row fallback.
                    return false;
                }
                out.push((b.name.clone(), b.preserve_source));
                true
            }
            Node::Alias(alias, preserve_bare, _) => {
                if out.iter().any(|(a, _)| a == alias) {
                    return false;
                }
                out.push((alias.clone(), *preserve_bare));
                true
            }
            Node::Filter(source, _)
            | Node::Map(_, source)
            | Node::GroupBy(_, _, source)
            | Node::Limit(_, source)
            | Node::Offset(_, source)
            | Node::OrderBy(_, _, source)
            | Node::Distinct(source) => collect_aliases(source, out),
            Node::HashJoin { left, right, .. } => collect_aliases(left, out) && collect_aliases(right, out),
            Node::CrossJoin(..) | Node::LeftJoin(..) | Node::Union(..) | Node::Intersect(..) | Node::Except(..) => {
                false
            }
        }
    }

    let scoped_root = find_scoped_root(node)?;
    let mut aliases = Vec::new();
    if !collect_aliases(scoped_root, &mut aliases) || aliases.is_empty() {
        return None;
    }

    let mut collector = ScopedCollector {
        aliases: &aliases,
        projections: ScopedProjections::default(),
        unsupported: false,
    };
    for (alias, _) in &aliases {
        collector.projections.by_alias.entry(alias.clone()).or_default();
    }
    collect_node_fields(scoped_root, &mut collector);
    if collector.unsupported {
        return None;
    }
    for proj in collector.projections.by_alias.values_mut() {
        proj.names.sort();
    }
    Some(collector.projections)
}

#[cfg(test)]
mod tests {
    use super::*;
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
            )),
            Box::new(Formula::Predicate(
                Relation::MoreThan,
                Box::new(var("request_processing_time")),
                Box::new(str_const("0.5")),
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
        let formula = Formula::Like(Box::new(var("request")), Box::new(str_const("%GET%")));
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
