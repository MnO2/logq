//! Temporary-file spooling for queries that read standard input more than once (set operations,
//! repeated CTEs, self-joins, or subqueries reading the same `stdin` stream).
//!
//! Single-read `stdin` queries bypass this module completely so they stay streaming and keep
//! demand-driven `LIMIT` / early-stop behavior intact.

use super::*;
use crate::common::types::DataSource;
use crate::execution::batch::{BatchSchema, BatchStream, ColumnBatch, ColumnScope};
use crate::execution::plan_trace::PlanChild;
use crate::execution::stream::{Record, RecordStream};
use std::io::Write;
use std::path::Path;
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
                Expression::Function(_, args) => args.iter().map(named).sum(),
                Expression::Branch(branches, otherwise) => {
                    branches.iter().map(|(f, e)| formula(f) + expression(e)).sum::<usize>()
                        + otherwise.as_deref().map_or(0, expression)
                }
                Expression::Cast(inner, _) => expression(inner),
                Expression::Subquery(sub) => sub.stdin_reads(),
                Expression::Coalesce(exprs) => exprs.iter().map(expression).sum(),
                Expression::NullIf(l, r) => expression(l) + expression(r),
            }
        }
        fn formula(f: &Formula) -> usize {
            match f {
                Formula::Constant(_) | Formula::SlotGroupIs(_) => 0,
                Formula::And(l, r) | Formula::Or(l, r) => formula(l) + formula(r),
                Formula::Not(inner) => formula(inner),
                Formula::Predicate(_, l, r)
                | Formula::Like(l, r)
                | Formula::NotLike(l, r)
                | Formula::ILike(l, r)
                | Formula::NotILike(l, r) => expression(l) + expression(r),
                Formula::IsNull(e)
                | Formula::IsNotNull(e)
                | Formula::IsMissing(e)
                | Formula::IsNotMissing(e)
                | Formula::ExpressionPredicate(e) => expression(e),
                Formula::In(e, list) | Formula::NotIn(e, list) => {
                    expression(e) + list.iter().map(expression).sum::<usize>()
                }
                Formula::InSubquery(e, sub) | Formula::NotInSubquery(e, sub) => expression(e) + sub.stdin_reads(),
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
    pub(super) fn with_stdin_rewritten_to_file(&self, path: &Path) -> Node {
        fn rewrite_named(n: &Named, path: &Path) -> Named {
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
        fn rewrite_expr(e: &Expression, path: &Path) -> Expression {
            match e {
                Expression::Constant(_) | Expression::Variable(_) => e.clone(),
                Expression::Logic(f) => Expression::Logic(Box::new(rewrite_formula(f, path))),
                Expression::Function(name, args) => {
                    Expression::Function(name.clone(), args.iter().map(|a| rewrite_named(a, path)).collect())
                }
                Expression::Branch(branches, otherwise) => Expression::Branch(
                    branches
                        .iter()
                        .map(|(f, expr)| (Box::new(rewrite_formula(f, path)), Box::new(rewrite_expr(expr, path))))
                        .collect(),
                    otherwise.as_deref().map(|o| Box::new(rewrite_expr(o, path))),
                ),
                Expression::Cast(inner, ty) => Expression::Cast(Box::new(rewrite_expr(inner, path)), ty.clone()),
                Expression::Subquery(sub) => Expression::Subquery(Box::new(sub.with_stdin_rewritten_to_file(path))),
                Expression::Coalesce(exprs) => {
                    Expression::Coalesce(exprs.iter().map(|x| rewrite_expr(x, path)).collect())
                }
                Expression::NullIf(l, r) => {
                    Expression::NullIf(Box::new(rewrite_expr(l, path)), Box::new(rewrite_expr(r, path)))
                }
            }
        }
        fn rewrite_formula(f: &Formula, path: &Path) -> Formula {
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
                Formula::Predicate(rel, l, r) => Formula::Predicate(
                    rel.clone(),
                    Box::new(rewrite_expr(l, path)),
                    Box::new(rewrite_expr(r, path)),
                ),
                Formula::IsNull(e) => Formula::IsNull(Box::new(rewrite_expr(e, path))),
                Formula::IsNotNull(e) => Formula::IsNotNull(Box::new(rewrite_expr(e, path))),
                Formula::IsMissing(e) => Formula::IsMissing(Box::new(rewrite_expr(e, path))),
                Formula::IsNotMissing(e) => Formula::IsNotMissing(Box::new(rewrite_expr(e, path))),
                Formula::ExpressionPredicate(e) => Formula::ExpressionPredicate(Box::new(rewrite_expr(e, path))),
                Formula::Like(l, r) => Formula::Like(Box::new(rewrite_expr(l, path)), Box::new(rewrite_expr(r, path))),
                Formula::NotLike(l, r) => {
                    Formula::NotLike(Box::new(rewrite_expr(l, path)), Box::new(rewrite_expr(r, path)))
                }
                Formula::ILike(l, r) => {
                    Formula::ILike(Box::new(rewrite_expr(l, path)), Box::new(rewrite_expr(r, path)))
                }
                Formula::NotILike(l, r) => {
                    Formula::NotILike(Box::new(rewrite_expr(l, path)), Box::new(rewrite_expr(r, path)))
                }
                Formula::In(e, list) => Formula::In(
                    Box::new(rewrite_expr(e, path)),
                    list.iter().map(|x| rewrite_expr(x, path)).collect(),
                ),
                Formula::NotIn(e, list) => Formula::NotIn(
                    Box::new(rewrite_expr(e, path)),
                    list.iter().map(|x| rewrite_expr(x, path)).collect(),
                ),
                Formula::InSubquery(e, sub) => Formula::InSubquery(
                    Box::new(rewrite_expr(e, path)),
                    Box::new(sub.with_stdin_rewritten_to_file(path)),
                ),
                Formula::NotInSubquery(e, sub) => Formula::NotInSubquery(
                    Box::new(rewrite_expr(e, path)),
                    Box::new(sub.with_stdin_rewritten_to_file(path)),
                ),
                Formula::Exists(sub) => Formula::Exists(Box::new(sub.with_stdin_rewritten_to_file(path))),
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
                } => Formula::Between {
                    expr: Box::new(rewrite_expr(expr, path)),
                    lower: Box::new(rewrite_expr(lower, path)),
                    upper: Box::new(rewrite_expr(upper, path)),
                    negated: *negated,
                },
            }
        }
        fn rewrite_agg(a: &NamedAggregate, path: &Path) -> NamedAggregate {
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
            }
        }

        match self {
            Node::DataSource(DataSource::Stdin(format, table), bindings) => Node::DataSource(
                DataSource::File(path.to_path_buf(), format.clone(), table.clone()),
                bindings.clone(),
            ),
            Node::DataSource(ds, bindings) => Node::DataSource(ds.clone(), bindings.clone()),
            Node::Filter(child, f) => Node::Filter(
                Box::new(child.with_stdin_rewritten_to_file(path)),
                Box::new(rewrite_formula(f, path)),
            ),
            Node::Map(list, child) => Node::Map(
                list.iter().map(|n| rewrite_named(n, path)).collect(),
                Box::new(child.with_stdin_rewritten_to_file(path)),
            ),
            Node::GroupBy(fields, aggs, child) => Node::GroupBy(
                fields.clone(),
                aggs.iter().map(|a| rewrite_agg(a, path)).collect(),
                Box::new(child.with_stdin_rewritten_to_file(path)),
            ),
            Node::Limit(n, child) => Node::Limit(*n, Box::new(child.with_stdin_rewritten_to_file(path))),
            Node::Offset(n, child) => Node::Offset(*n, Box::new(child.with_stdin_rewritten_to_file(path))),
            Node::OrderBy(cols, ords, child) => Node::OrderBy(
                cols.clone(),
                ords.clone(),
                Box::new(child.with_stdin_rewritten_to_file(path)),
            ),
            Node::Distinct(child) => Node::Distinct(Box::new(child.with_stdin_rewritten_to_file(path))),
            Node::Alias(alias, preserve, allow_bare, child) => Node::Alias(
                alias.clone(),
                *preserve,
                *allow_bare,
                Box::new(child.with_stdin_rewritten_to_file(path)),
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
                source: Box::new(source.with_stdin_rewritten_to_file(path)),
            },
            Node::CrossJoin(l, r) => Node::CrossJoin(
                Box::new(l.with_stdin_rewritten_to_file(path)),
                Box::new(r.with_stdin_rewritten_to_file(path)),
            ),
            Node::LeftJoin(l, r, on) => Node::LeftJoin(
                Box::new(l.with_stdin_rewritten_to_file(path)),
                Box::new(r.with_stdin_rewritten_to_file(path)),
                Box::new(rewrite_formula(on, path)),
            ),
            Node::RightJoin(l, r, on) => Node::RightJoin(
                Box::new(l.with_stdin_rewritten_to_file(path)),
                Box::new(r.with_stdin_rewritten_to_file(path)),
                Box::new(rewrite_formula(on, path)),
            ),
            Node::FullJoin(l, r, on) => Node::FullJoin(
                Box::new(l.with_stdin_rewritten_to_file(path)),
                Box::new(r.with_stdin_rewritten_to_file(path)),
                Box::new(rewrite_formula(on, path)),
            ),
            Node::HashJoin {
                left,
                right,
                equi_keys,
                residual,
                join_type,
            } => Node::HashJoin {
                left: Box::new(left.with_stdin_rewritten_to_file(path)),
                right: Box::new(right.with_stdin_rewritten_to_file(path)),
                equi_keys: equi_keys.clone(),
                residual: residual.as_deref().map(|f| Box::new(rewrite_formula(f, path))),
                join_type: *join_type,
            },
            Node::Union(l, r, align) => Node::Union(
                Box::new(l.with_stdin_rewritten_to_file(path)),
                Box::new(r.with_stdin_rewritten_to_file(path)),
                align.clone(),
            ),
            Node::Intersect(l, r, all, align) => Node::Intersect(
                Box::new(l.with_stdin_rewritten_to_file(path)),
                Box::new(r.with_stdin_rewritten_to_file(path)),
                *all,
                align.clone(),
            ),
            Node::Except(l, r, all, align) => Node::Except(
                Box::new(l.with_stdin_rewritten_to_file(path)),
                Box::new(r.with_stdin_rewritten_to_file(path)),
                *all,
                align.clone(),
            ),
        }
    }
}

/// Drain standard input verbatim (preserving gzip/zstd bytes so readers auto-decompress by magic
/// bytes) into a `NamedTempFile` in `TMPDIR`. The file is unlinked automatically when the returned
/// handle is dropped.
pub(super) fn spool_stdin_to_tempfile() -> CreateStreamResult<tempfile::NamedTempFile> {
    let io_err = |e: std::io::Error| CreateStreamError::Io(format!("failed to spool stdin: {e}"));
    let mut temp = tempfile::Builder::new()
        .prefix("logq-stdin-")
        .tempfile()
        .map_err(io_err)?;
    {
        let stdin = std::io::stdin();
        let mut reader = stdin.lock();
        let mut writer = std::io::BufWriter::with_capacity(64 * 1024, temp.as_file_mut());
        std::io::copy(&mut reader, &mut writer).map_err(io_err)?;
        writer.flush().map_err(io_err)?;
    }
    Ok(temp)
}

/// Replace the internal temporary spool path with `"stdin"` in reader/IO errors so user-facing
/// diagnostics still attribute errors to `stdin:<line>`.
pub(super) fn sanitize_create_error(err: CreateStreamError, spool_path: &Path) -> CreateStreamError {
    let needle = spool_path.display().to_string();
    match err {
        CreateStreamError::Io(msg) => CreateStreamError::Io(msg.replace(&needle, "stdin")),
        CreateStreamError::Reader(msg) => CreateStreamError::Reader(msg.replace(&needle, "stdin")),
        CreateStreamError::Stream(inner) => {
            CreateStreamError::Stream(Box::new(sanitize_stream_error(*inner, spool_path)))
        }
        CreateStreamError::MemoryBudgetExceeded => CreateStreamError::MemoryBudgetExceeded,
    }
}

pub(super) fn sanitize_stream_error(err: StreamError, spool_path: &Path) -> StreamError {
    let needle = spool_path.display().to_string();
    match err {
        StreamError::Reader(msg) => StreamError::Reader(msg.replace(&needle, "stdin")),
        StreamError::Get(inner) => StreamError::Get(sanitize_create_error(inner, spool_path)),
        StreamError::General(msg) => StreamError::General(msg.replace(&needle, "stdin")),
        other => other,
    }
}

/// Transparent guard keeping the spooled `stdin` temp file alive until the inner `RecordStream`
/// is dropped (`inner` is declared first so readers close before the file is unlinked).
struct TempStdinRecordStream {
    inner: Box<dyn RecordStream>,
    spool: Arc<tempfile::NamedTempFile>,
}

impl RecordStream for TempStdinRecordStream {
    fn next(&mut self) -> StreamResult<Option<Record>> {
        self.inner
            .next()
            .map_err(|e| sanitize_stream_error(e, self.spool.path()))
    }

    fn close(&self) {
        self.inner.close();
    }

    fn describe(&self) -> String {
        self.inner.describe()
    }

    fn plan_children(&self) -> Vec<PlanChild<'_>> {
        self.inner.plan_children()
    }
}

/// Transparent guard keeping the spooled `stdin` temp file alive until the inner `BatchStream`
/// is dropped (`inner` is declared first so readers/workers close before the file is unlinked).
struct TempStdinBatchStream {
    inner: Box<dyn BatchStream>,
    spool: Arc<tempfile::NamedTempFile>,
}

impl BatchStream for TempStdinBatchStream {
    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        self.inner
            .next_batch()
            .map_err(|e| sanitize_stream_error(e, self.spool.path()))
    }

    fn schema(&self) -> &BatchSchema {
        self.inner.schema()
    }

    fn scopes(&self) -> &[ColumnScope] {
        self.inner.scopes()
    }

    fn close(&self) {
        self.inner.close();
    }

    fn describe(&self) -> String {
        self.inner.describe()
    }

    fn plan_children(&self) -> Vec<PlanChild<'_>> {
        self.inner.plan_children()
    }
}

impl ExecutionStream {
    pub(super) fn with_stdin_spool(self, spool: Arc<tempfile::NamedTempFile>) -> Self {
        match self {
            ExecutionStream::Rows(inner) => ExecutionStream::Rows(Box::new(TempStdinRecordStream { inner, spool })),
            ExecutionStream::Batches(inner) => {
                ExecutionStream::Batches(Box::new(TempStdinBatchStream { inner, spool }))
            }
            ExecutionStream::StarLines(inner) => {
                ExecutionStream::StarLines(Box::new(TempStdinBatchStream { inner, spool }))
            }
        }
    }
}
