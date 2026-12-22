//! Temporary-file spooling for queries that read standard input more than once (set operations,
//! repeated CTEs, self-joins, or subqueries reading the same `stdin` stream).
//!
//! Single-read `stdin` queries bypass this module completely so they stay streaming and keep
//! demand-driven `LIMIT` / early-stop behavior intact.

use super::*;
use crate::common::types::{DataSource, StdinSpool};
use std::io::{Read, Write};
use std::sync::Arc;

impl Node {
    /// Count how many `DataSource::Stdin` scans appear anywhere in this physical plan, including
    /// nested subqueries (`Expression::Subquery`, `Formula::InSubquery`, `NotInSubquery`,
    /// `Exists`), set-operation branches, and expanded CTEs.
    pub(crate) fn stdin_reads(&self) -> usize {
        fn named(n: &Named) -> usize {
            match n {
                Named::Expression(e, _) | Named::Hidden(e, _) => expression(e),
                Named::Star
                | Named::DropHidden(_)
                | Named::QualifiedStar(_)
                | Named::TagSlotGroup(_)
                | Named::CollapseSlots(_) => 0,
            }
        }
        fn expression(e: &Expression) -> usize {
            match e {
                Expression::Constant(_) | Expression::Variable(_) => 0,
                Expression::Logic(f) => formula(f),
                Expression::Function(_, args, _) => args.iter().map(named).sum(),
                Expression::Branch(branches, otherwise) => {
                    branches.iter().map(|(f, e)| formula(f) + expression(e)).sum::<usize>()
                        + otherwise.as_deref().map_or(0, expression)
                }
                Expression::Cast(inner, _, _) => expression(inner),
                Expression::Subquery(sub, _) => sub.stdin_reads(),
                Expression::Coalesce(exprs) => exprs.iter().map(expression).sum(),
                Expression::NullIf(l, r) => expression(l) + expression(r),
                Expression::SimpleCase {
                    operand,
                    branches,
                    else_expr,
                } => {
                    expression(operand)
                        + branches
                            .iter()
                            .map(|(w, t)| expression(w) + expression(t))
                            .sum::<usize>()
                        + else_expr.as_deref().map_or(0, expression)
                }
            }
        }
        fn formula(f: &Formula) -> usize {
            match f {
                Formula::Constant(_) | Formula::SlotGroupIs(_) => 0,
                Formula::And(l, r) | Formula::Or(l, r) => formula(l) + formula(r),
                Formula::Not(inner) => formula(inner),
                Formula::Predicate(_, l, r, _)
                | Formula::Like(l, r, _)
                | Formula::NotLike(l, r, _)
                | Formula::ILike(l, r, _)
                | Formula::NotILike(l, r, _) => expression(l) + expression(r),
                Formula::IsNull(e)
                | Formula::IsNotNull(e)
                | Formula::IsMissing(e)
                | Formula::IsNotMissing(e)
                | Formula::ExpressionPredicate(e) => expression(e),
                Formula::In(e, list) | Formula::NotIn(e, list) => {
                    expression(e) + list.iter().map(expression).sum::<usize>()
                }
                Formula::InSubquery(e, sub, _) | Formula::NotInSubquery(e, sub, _) => expression(e) + sub.stdin_reads(),
                Formula::Exists(sub) => sub.stdin_reads(),
                Formula::InSet { expr, .. } => expression(expr),
                Formula::Between { expr, lower, upper, .. } => expression(expr) + expression(lower) + expression(upper),
            }
        }
        fn aggregate(a: &NamedAggregate) -> usize {
            match &a.aggregate {
                Aggregate::Avg(_, n)
                | Aggregate::Count(_, n)
                | Aggregate::First(_, n)
                | Aggregate::Last(_, n)
                | Aggregate::Max(_, n)
                | Aggregate::Min(_, n)
                | Aggregate::Sum(_, n)
                | Aggregate::CountDistinct(_, n)
                | Aggregate::SumDistinct(_, n)
                | Aggregate::AvgDistinct(_, n)
                | Aggregate::ApproxCountDistinct(_, n)
                | Aggregate::GroupAs(_, n) => named(n),
                Aggregate::PercentileDisc(..) | Aggregate::ApproxPercentile(..) => 0,
            }
        }

        match self {
            Node::DataSource(ds, _) => usize::from(matches!(ds, DataSource::Stdin(..))),
            Node::Filter(child, f) => child.stdin_reads() + formula(f),
            Node::Map(list, child) => list.iter().map(named).sum::<usize>() + child.stdin_reads(),
            Node::GroupBy(_, aggs, child) => aggs.iter().map(aggregate).sum::<usize>() + child.stdin_reads(),
            Node::Limit(0, _) => 0,
            Node::Limit(_, child)
            | Node::Offset(_, child)
            | Node::OrderBy(_, _, child)
            | Node::Distinct(child)
            | Node::Alias(_, _, _, child) => child.stdin_reads(),
            Node::CrossJoin(l, r) | Node::Union(l, r, _) | Node::Intersect(l, r, _, _) | Node::Except(l, r, _, _) => {
                l.stdin_reads() + r.stdin_reads()
            }
            Node::LeftJoin(l, r, on) | Node::RightJoin(l, r, on) | Node::FullJoin(l, r, on) => {
                l.stdin_reads() + r.stdin_reads() + formula(on)
            }
            Node::HashJoin {
                left, right, residual, ..
            } => left.stdin_reads() + right.stdin_reads() + residual.as_deref().map_or(0, formula),
            Node::Unnest { condition, source, .. } => source.stdin_reads() + condition.as_deref().map_or(0, formula),
        }
    }

    /// Return a clone of this physical plan with every `DataSource::Stdin(format, table)` leaf
    /// rewritten to `DataSource::File(path, format, table)`.
    pub(super) fn with_stdin_rewritten_to_spool(&self, path: &StdinSpool) -> Node {
        fn rewrite_named(n: &Named, path: &StdinSpool) -> Named {
            match n {
                Named::Expression(e, name) => Named::Expression(rewrite_expr(e, path), name.clone()),
                Named::Hidden(e, name) => Named::Hidden(rewrite_expr(e, path), name.clone()),
                Named::Star
                | Named::DropHidden(_)
                | Named::QualifiedStar(_)
                | Named::TagSlotGroup(_)
                | Named::CollapseSlots(_) => n.clone(),
            }
        }
        fn rewrite_expr(e: &Expression, path: &StdinSpool) -> Expression {
            match e {
                Expression::Constant(_) | Expression::Variable(_) => e.clone(),
                Expression::Logic(f) => Expression::Logic(Box::new(rewrite_formula(f, path))),
                Expression::Function(name, args, position) => Expression::Function(
                    name.clone(),
                    args.iter().map(|a| rewrite_named(a, path)).collect(),
                    *position,
                ),
                Expression::Branch(branches, otherwise) => Expression::Branch(
                    branches
                        .iter()
                        .map(|(f, expr)| (Box::new(rewrite_formula(f, path)), Box::new(rewrite_expr(expr, path))))
                        .collect(),
                    otherwise.as_deref().map(|o| Box::new(rewrite_expr(o, path))),
                ),
                Expression::Cast(inner, ty, position) => {
                    Expression::Cast(Box::new(rewrite_expr(inner, path)), ty.clone(), *position)
                }
                Expression::Subquery(sub, position) => {
                    Expression::Subquery(Box::new(sub.with_stdin_rewritten_to_spool(path)), *position)
                }
                Expression::Coalesce(exprs) => {
                    Expression::Coalesce(exprs.iter().map(|x| rewrite_expr(x, path)).collect())
                }
                Expression::NullIf(l, r) => {
                    Expression::NullIf(Box::new(rewrite_expr(l, path)), Box::new(rewrite_expr(r, path)))
                }
                Expression::SimpleCase {
                    operand,
                    branches,
                    else_expr,
                } => Expression::SimpleCase {
                    operand: Box::new(rewrite_expr(operand, path)),
                    branches: branches
                        .iter()
                        .map(|(w, t)| (rewrite_expr(w, path), rewrite_expr(t, path)))
                        .collect(),
                    else_expr: else_expr.as_deref().map(|o| Box::new(rewrite_expr(o, path))),
                },
            }
        }
        fn rewrite_formula(f: &Formula, path: &StdinSpool) -> Formula {
            match f {
                Formula::Constant(b) => Formula::Constant(*b),
                Formula::SlotGroupIs(gid) => Formula::SlotGroupIs(*gid),
                Formula::And(l, r) => {
                    Formula::And(Box::new(rewrite_formula(l, path)), Box::new(rewrite_formula(r, path)))
                }
                Formula::Or(l, r) => {
                    Formula::Or(Box::new(rewrite_formula(l, path)), Box::new(rewrite_formula(r, path)))
                }
                Formula::Not(inner) => Formula::Not(Box::new(rewrite_formula(inner, path))),
                Formula::Predicate(rel, l, r, position) => Formula::Predicate(
                    rel.clone(),
                    Box::new(rewrite_expr(l, path)),
                    Box::new(rewrite_expr(r, path)),
                    *position,
                ),
                Formula::IsNull(e) => Formula::IsNull(Box::new(rewrite_expr(e, path))),
                Formula::IsNotNull(e) => Formula::IsNotNull(Box::new(rewrite_expr(e, path))),
                Formula::IsMissing(e) => Formula::IsMissing(Box::new(rewrite_expr(e, path))),
                Formula::IsNotMissing(e) => Formula::IsNotMissing(Box::new(rewrite_expr(e, path))),
                Formula::ExpressionPredicate(e) => Formula::ExpressionPredicate(Box::new(rewrite_expr(e, path))),
                Formula::Like(l, r, position) => Formula::Like(
                    Box::new(rewrite_expr(l, path)),
                    Box::new(rewrite_expr(r, path)),
                    *position,
                ),
                Formula::NotLike(l, r, position) => Formula::NotLike(
                    Box::new(rewrite_expr(l, path)),
                    Box::new(rewrite_expr(r, path)),
                    *position,
                ),
                Formula::ILike(l, r, position) => Formula::ILike(
                    Box::new(rewrite_expr(l, path)),
                    Box::new(rewrite_expr(r, path)),
                    *position,
                ),
                Formula::NotILike(l, r, position) => Formula::NotILike(
                    Box::new(rewrite_expr(l, path)),
                    Box::new(rewrite_expr(r, path)),
                    *position,
                ),
                Formula::In(e, list) => Formula::In(
                    Box::new(rewrite_expr(e, path)),
                    list.iter().map(|x| rewrite_expr(x, path)).collect(),
                ),
                Formula::NotIn(e, list) => Formula::NotIn(
                    Box::new(rewrite_expr(e, path)),
                    list.iter().map(|x| rewrite_expr(x, path)).collect(),
                ),
                Formula::InSubquery(e, sub, position) => Formula::InSubquery(
                    Box::new(rewrite_expr(e, path)),
                    Box::new(sub.with_stdin_rewritten_to_spool(path)),
                    *position,
                ),
                Formula::NotInSubquery(e, sub, position) => Formula::NotInSubquery(
                    Box::new(rewrite_expr(e, path)),
                    Box::new(sub.with_stdin_rewritten_to_spool(path)),
                    *position,
                ),
                Formula::Exists(sub) => Formula::Exists(Box::new(sub.with_stdin_rewritten_to_spool(path))),
                Formula::InSet { expr, set, negated } => Formula::InSet {
                    expr: Box::new(rewrite_expr(expr, path)),
                    set: set.clone(),
                    negated: *negated,
                },
                Formula::Between {
                    expr,
                    lower,
                    upper,
                    negated,
                    position,
                } => Formula::Between {
                    expr: Box::new(rewrite_expr(expr, path)),
                    lower: Box::new(rewrite_expr(lower, path)),
                    upper: Box::new(rewrite_expr(upper, path)),
                    negated: *negated,
                    position: *position,
                },
            }
        }
        fn rewrite_agg(a: &NamedAggregate, path: &StdinSpool) -> NamedAggregate {
            let aggregate = match &a.aggregate {
                Aggregate::Avg(st, n) => Aggregate::Avg(st.clone(), rewrite_named(n, path)),
                Aggregate::Count(st, n) => Aggregate::Count(st.clone(), rewrite_named(n, path)),
                Aggregate::First(st, n) => Aggregate::First(st.clone(), rewrite_named(n, path)),
                Aggregate::Last(st, n) => Aggregate::Last(st.clone(), rewrite_named(n, path)),
                Aggregate::Max(st, n) => Aggregate::Max(st.clone(), rewrite_named(n, path)),
                Aggregate::Min(st, n) => Aggregate::Min(st.clone(), rewrite_named(n, path)),
                Aggregate::Sum(st, n) => Aggregate::Sum(st.clone(), rewrite_named(n, path)),
                Aggregate::CountDistinct(st, n) => Aggregate::CountDistinct(st.clone(), rewrite_named(n, path)),
                Aggregate::SumDistinct(st, n) => Aggregate::SumDistinct(st.clone(), rewrite_named(n, path)),
                Aggregate::AvgDistinct(st, n) => Aggregate::AvgDistinct(st.clone(), rewrite_named(n, path)),
                Aggregate::ApproxCountDistinct(st, n) => {
                    Aggregate::ApproxCountDistinct(st.clone(), rewrite_named(n, path))
                }
                Aggregate::GroupAs(st, n) => Aggregate::GroupAs(st.clone(), rewrite_named(n, path)),
                Aggregate::PercentileDisc(st, col) => Aggregate::PercentileDisc(st.clone(), col.clone()),
                Aggregate::ApproxPercentile(st, col) => Aggregate::ApproxPercentile(st.clone(), col.clone()),
            };
            NamedAggregate {
                aggregate,
                name_opt: a.name_opt.clone(),
                position: a.position,
            }
        }

        match self {
            Node::DataSource(DataSource::Stdin(format, table), bindings) => Node::DataSource(
                DataSource::SpooledStdin(path.clone(), format.clone(), table.clone()),
                bindings.clone(),
            ),
            Node::DataSource(ds, bindings) => Node::DataSource(ds.clone(), bindings.clone()),
            Node::Filter(child, f) => Node::Filter(
                Box::new(child.with_stdin_rewritten_to_spool(path)),
                Box::new(rewrite_formula(f, path)),
            ),
            Node::Map(list, child) => Node::Map(
                list.iter().map(|n| rewrite_named(n, path)).collect(),
                Box::new(child.with_stdin_rewritten_to_spool(path)),
            ),
            Node::GroupBy(fields, aggs, child) => Node::GroupBy(
                fields.clone(),
                aggs.iter().map(|a| rewrite_agg(a, path)).collect(),
                Box::new(child.with_stdin_rewritten_to_spool(path)),
            ),
            Node::Limit(n, child) => Node::Limit(*n, Box::new(child.with_stdin_rewritten_to_spool(path))),
            Node::Offset(n, child) => Node::Offset(*n, Box::new(child.with_stdin_rewritten_to_spool(path))),
            Node::OrderBy(cols, ords, child) => Node::OrderBy(
                cols.clone(),
                ords.clone(),
                Box::new(child.with_stdin_rewritten_to_spool(path)),
            ),
            Node::Distinct(child) => Node::Distinct(Box::new(child.with_stdin_rewritten_to_spool(path))),
            Node::Alias(alias, preserve, allow_bare, child) => Node::Alias(
                alias.clone(),
                *preserve,
                *allow_bare,
                Box::new(child.with_stdin_rewritten_to_spool(path)),
            ),
            Node::Unnest {
                path: unnest_path,
                alias,
                idx_name,
                left_outer,
                condition,
                source,
            } => Node::Unnest {
                path: unnest_path.clone(),
                alias: alias.clone(),
                idx_name: idx_name.clone(),
                left_outer: *left_outer,
                condition: condition.as_deref().map(|c| Box::new(rewrite_formula(c, path))),
                source: Box::new(source.with_stdin_rewritten_to_spool(path)),
            },
            Node::CrossJoin(l, r) => Node::CrossJoin(
                Box::new(l.with_stdin_rewritten_to_spool(path)),
                Box::new(r.with_stdin_rewritten_to_spool(path)),
            ),
            Node::LeftJoin(l, r, on) => Node::LeftJoin(
                Box::new(l.with_stdin_rewritten_to_spool(path)),
                Box::new(r.with_stdin_rewritten_to_spool(path)),
                Box::new(rewrite_formula(on, path)),
            ),
            Node::RightJoin(l, r, on) => Node::RightJoin(
                Box::new(l.with_stdin_rewritten_to_spool(path)),
                Box::new(r.with_stdin_rewritten_to_spool(path)),
                Box::new(rewrite_formula(on, path)),
            ),
            Node::FullJoin(l, r, on) => Node::FullJoin(
                Box::new(l.with_stdin_rewritten_to_spool(path)),
                Box::new(r.with_stdin_rewritten_to_spool(path)),
                Box::new(rewrite_formula(on, path)),
            ),
            Node::HashJoin {
                left,
                right,
                equi_keys,
                residual,
                join_type,
            } => Node::HashJoin {
                left: Box::new(left.with_stdin_rewritten_to_spool(path)),
                right: Box::new(right.with_stdin_rewritten_to_spool(path)),
                equi_keys: equi_keys.clone(),
                residual: residual.as_deref().map(|f| Box::new(rewrite_formula(f, path))),
                join_type: *join_type,
            },
            Node::Union(l, r, align) => Node::Union(
                Box::new(l.with_stdin_rewritten_to_spool(path)),
                Box::new(r.with_stdin_rewritten_to_spool(path)),
                align.clone(),
            ),
            Node::Intersect(l, r, all, align) => Node::Intersect(
                Box::new(l.with_stdin_rewritten_to_spool(path)),
                Box::new(r.with_stdin_rewritten_to_spool(path)),
                *all,
                align.clone(),
            ),
            Node::Except(l, r, all, align) => Node::Except(
                Box::new(l.with_stdin_rewritten_to_spool(path)),
                Box::new(r.with_stdin_rewritten_to_spool(path)),
                *all,
                align.clone(),
            ),
        }
    }
}

/// Drain standard input verbatim (preserving gzip/zstd bytes so readers auto-decompress by magic
/// bytes) into an anonymous temporary file (unlinked on Unix, `FILE_FLAG_DELETE_ON_CLOSE` on
/// Windows). The OS reclaims the file automatically even if the process is terminated by a signal.
pub(super) fn spool_stdin_to_tempfile() -> CreateStreamResult<StdinSpool> {
    let io_err = |e: std::io::Error| CreateStreamError::Io(format!("failed to spool stdin: {e}"));
    let temp = tempfile::tempfile().map_err(io_err)?;
    let mut prefix = [0u8; 4];
    let mut prefix_len = 0usize;
    let mut total_len = 0u64;
    let mut buf = vec![0u8; 64 * 1024];
    {
        let stdin = std::io::stdin();
        let mut reader = stdin.lock();
        let mut writer = std::io::BufWriter::with_capacity(64 * 1024, &temp);
        loop {
            let n = match reader.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => n,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(io_err(e)),
            };
            if prefix_len < prefix.len() {
                let take = (prefix.len() - prefix_len).min(n);
                prefix[prefix_len..prefix_len + take].copy_from_slice(&buf[..take]);
                prefix_len += take;
            }
            writer.write_all(&buf[..n]).map_err(io_err)?;
            total_len = total_len.saturating_add(n as u64);
        }
        writer.flush().map_err(io_err)?;
    }
    let compressed = crate::execution::datasource::is_compressed_magic(&prefix[..prefix_len]);
    Ok(StdinSpool::new(Arc::new(temp), total_len, compressed))
}
