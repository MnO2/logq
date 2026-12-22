//! `explain --analyze`: the tree of operators a query actually ran.
//!
//! Every [`BatchStream`] and [`RecordStream`] describes itself ([`BatchStream::describe`],
//! by default its type name) and lists the streams it reads ([`BatchStream::plan_children`]).
//! The tree is read from the streams the query was executed with, after execution, so it
//! cannot disagree with what ran — unlike the plain `explain`, which predicts the pipeline
//! without reading input.

use crate::common::types::{DataSource, Value, Variables};
use crate::execution::batch::BatchStream;
use crate::execution::stream::RecordStream;
use crate::execution::types::{
    Aggregate, Expression, Formula, LogicalJoinType, Named, NamedAggregate, Node, Ordering, Relation,
};
use crate::syntax::ast::{PathExpr, PathSegment};

/// A pre-captured operator subtree for a stream that is consumed and dropped during execution
/// (for example a spilled probe stream or a pre-built hash-join / set-operation right input).
#[derive(Debug, Clone)]
pub struct CapturedPlan {
    kind: &'static str,
    text: String,
    children: Vec<CapturedPlan>,
}

impl CapturedPlan {
    pub fn capture(node: PlanChild<'_>) -> Self {
        let (kind, text, children) = match node {
            PlanChild::Batch(stream) => ("batch", stream.describe(), stream.plan_children()),
            PlanChild::Row(stream) => ("row", stream.describe(), stream.plan_children()),
            PlanChild::Captured(captured) => return captured.clone(),
        };
        Self {
            kind,
            text,
            children: children.into_iter().map(Self::capture).collect(),
        }
    }
}

/// Build the `plan_children` list for a binary join operator whose left input is live (or
/// captured) and whose right input was captured once actually materialized/drained.
pub(crate) fn join_plan_children<'a>(
    left: Option<PlanChild<'a>>,
    right_plan: Option<&'a CapturedPlan>,
) -> Vec<PlanChild<'a>> {
    let mut children = Vec::with_capacity(usize::from(left.is_some()) + usize::from(right_plan.is_some()));
    if let Some(left) = left {
        children.push(left);
    }
    if let Some(right) = right_plan {
        children.push(PlanChild::Captured(right));
    }
    children
}

/// A stream an operator reads: a batch stream, a row stream, or a captured subtree.
pub enum PlanChild<'a> {
    Batch(&'a dyn BatchStream),
    Row(&'a dyn RecordStream),
    Captured(&'a CapturedPlan),
}

/// The type name without module paths or generic arguments
/// (`logq::execution::batch_filter::BatchFilterOperator` → `BatchFilterOperator`).
pub(crate) fn short_type_name(full: &str) -> String {
    let base = full.split('<').next().unwrap_or(full);
    base.rsplit("::").next().unwrap_or(base).to_string()
}

/// One line per operator, children indented under their parent, each line prefixed with the
/// pipeline it runs on (`batch` or `row`).
pub(crate) fn render(root: PlanChild<'_>) -> Vec<String> {
    let mut lines = Vec::new();
    walk(root, "", "", &mut lines);
    lines
}

fn walk(node: PlanChild<'_>, first: &str, rest: &str, lines: &mut Vec<String>) {
    let (kind, text, children): (&str, String, Vec<PlanChild<'_>>) = match node {
        PlanChild::Batch(stream) => ("batch", stream.describe(), stream.plan_children()),
        PlanChild::Row(stream) => ("row", stream.describe(), stream.plan_children()),
        PlanChild::Captured(captured) => (
            captured.kind,
            captured.text.clone(),
            captured.children.iter().map(PlanChild::Captured).collect(),
        ),
    };
    lines.push(format!("{first}{kind} {text}"));
    let count = children.len();
    for (index, child) in children.into_iter().enumerate() {
        let last = index + 1 == count;
        let (branch, indent) = if last { ("└─ ", "   ") } else { ("├─ ", "│  ") };
        walk(child, &format!("{rest}{branch}"), &format!("{rest}{indent}"), lines);
    }
}

/// Human-readable indented tree rendering of a physical query plan (`logq explain`).
pub(crate) fn render_physical_plan(root: &Node, variables: &Variables) -> Vec<String> {
    let mut lines = Vec::new();
    walk_plan(root, variables, "", "", &mut lines);
    lines
}

fn format_path(path: &PathExpr) -> String {
    let mut out = String::new();
    for (i, seg) in path.path_segments.iter().enumerate() {
        match seg {
            PathSegment::AttrName(name) => {
                if i > 0 {
                    out.push('.');
                }
                out.push_str(name);
            }
            PathSegment::ArrayIndex(name, idx) => {
                if i > 0 && !name.is_empty() {
                    out.push('.');
                }
                out.push_str(name);
                out.push_str(&format!("[{idx}]"));
            }
            PathSegment::Wildcard => out.push_str("[*]"),
            PathSegment::WildcardAttr => out.push_str(".*"),
            PathSegment::Hidden(name) => {
                if i > 0 {
                    out.push('.');
                }
                out.push_str(&format!("hidden({name})"));
            }
        }
    }
    out
}

fn format_value(v: &Value) -> String {
    match v {
        Value::Int(i) => i.to_string(),
        Value::Float(f) => f.0.to_string(),
        Value::Boolean(b) => b.to_string(),
        Value::String(s) => format!("{s:?}"),
        Value::Null => "NULL".to_string(),
        Value::Missing => "MISSING".to_string(),
        Value::DateTime(dt) => format!("TIMESTAMP '{}'", dt.to_rfc3339()),
        Value::HttpRequest(req) => format!("{:?}", req.to_string()),
        Value::Host(host) => format!("{:?}", host.to_string()),
        Value::Array(items) => format!("[{}]", items.iter().map(format_value).collect::<Vec<_>>().join(", ")),
        Value::Object(map) => format!(
            "{{{}}}",
            map.iter()
                .map(|(k, v)| format!("{k}: {}", format_value(v)))
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

fn format_relation(rel: &Relation) -> &'static str {
    match rel {
        Relation::Equal => "=",
        Relation::NotEqual => "!=",
        Relation::MoreThan => ">",
        Relation::LessThan => "<",
        Relation::GreaterEqual => ">=",
        Relation::LessEqual => "<=",
    }
}

fn format_expr(expr: &Expression, vars: &Variables) -> String {
    match expr {
        Expression::Constant(v) => format_value(v),
        Expression::Variable(path) => {
            if let [PathSegment::AttrName(name)] = path.path_segments.as_slice() {
                if let Some(val) = vars.get(name) {
                    return format_value(val);
                }
            }
            format_path(path)
        }
        Expression::Logic(formula) => format_formula(formula, vars),
        Expression::Function(name, args, _) => {
            let formatted: Vec<String> = args.iter().map(|a| format_named(a, vars)).collect();
            match (name.as_str(), formatted.as_slice()) {
                ("Plus", [l, r]) => format!("({l} + {r})"),
                ("Minus", [l, r]) => format!("({l} - {r})"),
                ("Times", [l, r]) => format!("({l} * {r})"),
                ("Divide", [l, r]) => format!("({l} / {r})"),
                ("Modulo", [l, r]) => format!("({l} % {r})"),
                ("Concat", [l, r]) => format!("({l} || {r})"),
                _ => format!("{name}({})", formatted.join(", ")),
            }
        }
        Expression::Branch(branches, else_expr) => {
            let mut s = String::from("CASE");
            for (cond, then_e) in branches {
                s.push_str(&format!(
                    " WHEN {} THEN {}",
                    format_formula(cond, vars),
                    format_expr(then_e, vars)
                ));
            }
            if let Some(e) = else_expr {
                s.push_str(&format!(" ELSE {}", format_expr(e, vars)));
            }
            s.push_str(" END");
            s
        }
        Expression::Cast(inner, ty, _) => format!("CAST({} AS {ty:?})", format_expr(inner, vars)),
        Expression::Subquery(_, _) => "(SUBQUERY)".to_string(),
        Expression::Coalesce(exprs) => format!(
            "COALESCE({})",
            exprs
                .iter()
                .map(|e| format_expr(e, vars))
                .collect::<Vec<_>>()
                .join(", ")
        ),
        Expression::NullIf(l, r) => format!("NULLIF({}, {})", format_expr(l, vars), format_expr(r, vars)),
        Expression::SimpleCase {
            operand,
            branches,
            else_expr,
        } => {
            let mut s = format!("CASE {}", format_expr(operand, vars));
            for (when_e, then_e) in branches {
                s.push_str(&format!(
                    " WHEN {} THEN {}",
                    format_expr(when_e, vars),
                    format_expr(then_e, vars)
                ));
            }
            if let Some(e) = else_expr {
                s.push_str(&format!(" ELSE {}", format_expr(e, vars)));
            }
            s.push_str(" END");
            s
        }
    }
}

fn format_formula(formula: &Formula, vars: &Variables) -> String {
    match formula {
        Formula::And(l, r) => format!("({} AND {})", format_formula(l, vars), format_formula(r, vars)),
        Formula::Or(l, r) => format!("({} OR {})", format_formula(l, vars), format_formula(r, vars)),
        Formula::Not(inner) => format!("NOT ({})", format_formula(inner, vars)),
        Formula::Predicate(rel, l, r, _) => format!(
            "{} {} {}",
            format_expr(l, vars),
            format_relation(rel),
            format_expr(r, vars)
        ),
        Formula::Constant(b) => b.to_string(),
        Formula::IsNull(e) => format!("{} IS NULL", format_expr(e, vars)),
        Formula::IsNotNull(e) => format!("{} IS NOT NULL", format_expr(e, vars)),
        Formula::IsMissing(e) => format!("{} IS MISSING", format_expr(e, vars)),
        Formula::IsNotMissing(e) => format!("{} IS NOT MISSING", format_expr(e, vars)),
        Formula::SlotGroupIs(gid) => format!("slot_group = g{}", gid.get()),
        Formula::ExpressionPredicate(e) => format_expr(e, vars),
        Formula::Like(e, p, _) => format!("{} LIKE {}", format_expr(e, vars), format_expr(p, vars)),
        Formula::NotLike(e, p, _) => format!("{} NOT LIKE {}", format_expr(e, vars), format_expr(p, vars)),
        Formula::ILike(e, p, _) => format!("{} ILIKE {}", format_expr(e, vars), format_expr(p, vars)),
        Formula::NotILike(e, p, _) => format!("{} NOT ILIKE {}", format_expr(e, vars), format_expr(p, vars)),
        Formula::In(e, list) => format!(
            "{} IN ({})",
            format_expr(e, vars),
            list.iter().map(|v| format_expr(v, vars)).collect::<Vec<_>>().join(", ")
        ),
        Formula::NotIn(e, list) => format!(
            "{} NOT IN ({})",
            format_expr(e, vars),
            list.iter().map(|v| format_expr(v, vars)).collect::<Vec<_>>().join(", ")
        ),
        Formula::InSubquery(e, _, _) => format!("{} IN (SUBQUERY)", format_expr(e, vars)),
        Formula::NotInSubquery(e, _, _) => format!("{} NOT IN (SUBQUERY)", format_expr(e, vars)),
        Formula::Exists(_) => "EXISTS (SUBQUERY)".to_string(),
        Formula::InSet { expr, negated, .. } => format!(
            "{} {} (<materialized set>)",
            format_expr(expr, vars),
            if *negated { "NOT IN" } else { "IN" }
        ),
        Formula::Between {
            expr,
            lower,
            upper,
            negated,
            position: _,
        } => format!(
            "{} {}BETWEEN {} AND {}",
            format_expr(expr, vars),
            if *negated { "NOT " } else { "" },
            format_expr(lower, vars),
            format_expr(upper, vars),
        ),
    }
}

fn format_named(named: &Named, vars: &Variables) -> String {
    match named {
        Named::Star => "*".to_string(),
        Named::QualifiedStar(path) => format!("{}.*", format_path(path)),
        Named::Hidden(expr, name) => format!("hidden({} AS {name})", format_expr(expr, vars)),
        Named::DropHidden(names) => format!("drop_hidden({})", names.join(", ")),
        Named::TagSlotGroup(group_id) => format!("tag_slots(g{})", group_id.get()),
        Named::CollapseSlots(rules) => format!(
            "collapse_slots({})",
            rules
                .iter()
                .map(|rule| format!("g{}:[{}]", rule.group_id.get(), rule.logical_names.join(", ")))
                .collect::<Vec<_>>()
                .join("; ")
        ),
        Named::Expression(expr, Some(alias)) => {
            let rendered = format_expr(expr, vars);
            if rendered == *alias {
                rendered
            } else {
                format!("{rendered} AS {alias}")
            }
        }
        Named::Expression(expr, None) => format_expr(expr, vars),
    }
}

fn format_aggregate(agg: &NamedAggregate, vars: &Variables) -> String {
    let body = match &agg.aggregate {
        Aggregate::Avg(_, n) => format!("avg({})", format_named(n, vars)),
        Aggregate::Count(_, n) => format!("count({})", format_named(n, vars)),
        Aggregate::Sum(_, n) => format!("sum({})", format_named(n, vars)),
        Aggregate::First(_, n) => format!("first({})", format_named(n, vars)),
        Aggregate::Last(_, n) => format!("last({})", format_named(n, vars)),
        Aggregate::Min(_, n) => format!("min({})", format_named(n, vars)),
        Aggregate::Max(_, n) => format!("max({})", format_named(n, vars)),
        Aggregate::GroupAs(_, n) => format!("group_as({})", format_named(n, vars)),
        Aggregate::ApproxCountDistinct(_, n) => format!("approx_count_distinct({})", format_named(n, vars)),
        Aggregate::CountDistinct(_, n) => format!("count(distinct {})", format_named(n, vars)),
        Aggregate::SumDistinct(_, n) => format!("sum(distinct {})", format_named(n, vars)),
        Aggregate::AvgDistinct(_, n) => format!("avg(distinct {})", format_named(n, vars)),
        Aggregate::PercentileDisc(p, col) => format!(
            "percentile_disc({}) WITHIN GROUP (ORDER BY {col} {:?})",
            p.percentile.0, p.ordering
        ),
        Aggregate::ApproxPercentile(p, col) => format!(
            "approx_percentile({}) WITHIN GROUP (ORDER BY {col} {:?})",
            p.percentile.0, p.ordering
        ),
    };
    match &agg.name_opt {
        Some(alias) => format!("{body} AS {alias}"),
        None => body,
    }
}

fn format_datasource(ds: &DataSource) -> String {
    match ds {
        DataSource::File(path, fmt, table) => format!("{table}:{fmt}={}", path.display()),
        DataSource::Files(paths, fmt, table) => format!("{table}:{fmt}=<{} files>", paths.len()),
        DataSource::Stdin(fmt, table) | DataSource::SpooledStdin(_, fmt, table) => format!("{table}:{fmt}=stdin"),
    }
}

fn walk_plan(node: &Node, vars: &Variables, first: &str, rest: &str, lines: &mut Vec<String>) {
    let (label, children): (String, Vec<&Node>) = match node {
        Node::DataSource(ds, bindings) => {
            let bind_str = if bindings.is_empty() {
                String::new()
            } else {
                let parts: Vec<String> = bindings
                    .iter()
                    .map(|b| {
                        let idx = b.idx_name.as_deref().map_or(String::new(), |i| format!(" AT {i}"));
                        if b.path_expr.path_segments.is_empty() {
                            format!("{}{idx}", b.name)
                        } else {
                            format!("{} AS {}{idx}", format_path(&b.path_expr), b.name)
                        }
                    })
                    .collect();
                format!(" AS [{}]", parts.join(", "))
            };
            (format!("DataSource({}{bind_str})", format_datasource(ds)), vec![])
        }
        Node::Filter(child, formula) => (
            format!("Filter({})", format_formula(formula, vars)),
            vec![child.as_ref()],
        ),
        Node::Map(named_list, child) => {
            let items: Vec<String> = named_list.iter().map(|n| format_named(n, vars)).collect();
            (format!("Map([{}])", items.join(", ")), vec![child.as_ref()])
        }
        Node::GroupBy(keys, aggs, child) => {
            let key_str: Vec<String> = keys.iter().map(format_path).collect();
            let agg_str: Vec<String> = aggs.iter().map(|a| format_aggregate(a, vars)).collect();
            (
                format!("GroupBy(keys=[{}], aggs=[{}])", key_str.join(", "), agg_str.join(", ")),
                vec![child.as_ref()],
            )
        }
        Node::Limit(n, child) => (format!("Limit({n})"), vec![child.as_ref()]),
        Node::Offset(n, child) => (format!("Offset({n})"), vec![child.as_ref()]),
        Node::OrderBy(cols, orders, child) => {
            let terms: Vec<String> = cols
                .iter()
                .zip(orders.iter())
                .map(|(col, ord)| {
                    let dir = match ord {
                        Ordering::Asc => "ASC",
                        Ordering::Desc => "DESC",
                        Ordering::AscNullsFirst => "ASC NULLS FIRST",
                        Ordering::DescNullsLast => "DESC NULLS LAST",
                    };
                    format!("{} {dir}", format_path(col))
                })
                .collect();
            (format!("OrderBy({})", terms.join(", ")), vec![child.as_ref()])
        }
        Node::Distinct(child) => ("Distinct".to_string(), vec![child.as_ref()]),
        Node::CrossJoin(l, r) => ("CrossJoin".to_string(), vec![l.as_ref(), r.as_ref()]),
        Node::LeftJoin(l, r, cond) => (
            format!("LeftJoin(ON {})", format_formula(cond, vars)),
            vec![l.as_ref(), r.as_ref()],
        ),
        Node::RightJoin(l, r, cond) => (
            format!("RightJoin(ON {})", format_formula(cond, vars)),
            vec![l.as_ref(), r.as_ref()],
        ),
        Node::FullJoin(l, r, cond) => (
            format!("FullJoin(ON {})", format_formula(cond, vars)),
            vec![l.as_ref(), r.as_ref()],
        ),
        Node::HashJoin {
            left,
            right,
            equi_keys,
            residual,
            join_type,
        } => {
            let jt = match join_type {
                LogicalJoinType::Inner => "INNER",
                LogicalJoinType::Left => "LEFT",
                LogicalJoinType::Right => "RIGHT",
                LogicalJoinType::Full => "FULL",
            };
            let keys: Vec<String> = equi_keys
                .iter()
                .map(|(l, r)| format!("{} = {}", format_path(l), format_path(r)))
                .collect();
            let res = match residual {
                Some(f) => format!(", residual={}", format_formula(f, vars)),
                None => String::new(),
            };
            (
                format!("HashJoin({jt}, ON {}{res})", keys.join(" AND ")),
                vec![left.as_ref(), right.as_ref()],
            )
        }
        Node::Union(l, r, _) => ("Union".to_string(), vec![l.as_ref(), r.as_ref()]),
        Node::Intersect(l, r, all, _) => (
            if *all { "IntersectAll" } else { "Intersect" }.to_string(),
            vec![l.as_ref(), r.as_ref()],
        ),
        Node::Except(l, r, all, _) => (
            if *all { "ExceptAll" } else { "Except" }.to_string(),
            vec![l.as_ref(), r.as_ref()],
        ),
        Node::Alias(name, preserve_bare, allow_bare, child) => (
            format!(
                "Alias({name}{}{})",
                if *preserve_bare { ", bare" } else { "" },
                if *allow_bare { "" } else { ", qualifier_only" }
            ),
            vec![child.as_ref()],
        ),
        Node::Unnest {
            path,
            alias,
            idx_name,
            left_outer,
            condition,
            source,
        } => {
            let idx = idx_name.as_deref().map_or(String::new(), |i| format!(" AT {i}"));
            let outer = if *left_outer { ", LEFT" } else { "" };
            let cond = condition
                .as_deref()
                .map_or(String::new(), |f| format!(", ON {}", format_formula(f, vars)));
            (
                format!("Unnest({} AS {alias}{idx}{outer}{cond})", format_path(path)),
                vec![source.as_ref()],
            )
        }
    };
    lines.push(format!("{first}{label}"));
    let count = children.len();
    for (index, child) in children.into_iter().enumerate() {
        let last = index + 1 == count;
        let (branch, indent) = if last { ("└─ ", "   ") } else { ("├─ ", "│  ") };
        walk_plan(
            child,
            vars,
            &format!("{rest}{branch}"),
            &format!("{rest}{indent}"),
            lines,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn short_type_names_drop_paths_and_generics() {
        assert_eq!(
            short_type_name("logq::execution::batch_filter::BatchFilterOperator"),
            "BatchFilterOperator"
        );
        assert_eq!(short_type_name("a::b::Wrapper<c::d::Inner>"), "Wrapper");
        assert_eq!(short_type_name("Plain"), "Plain");
    }
}
