//! The side an `INNER` equi-join builds its hash table on.
//!
//! A join's output follows its left input: left rows in order, each with its matches in the
//! right input's order. Building the table on the right input and probing with the left one
//! gives that order directly, but when the left input is the small one it means hashing the
//! large input on one thread and probing with a handful of rows. So when the left input's
//! files are at most a [`BUILD_LEFT_SIZE_RATIO`]-th of the right input's, the table is built
//! on the left input instead, and the order is restored by bucketing: the right input is read
//! once (in the morsel workers where it qualifies) keeping the rows whose key some left row
//! has, each tagged with that key's bucket; the kept rows are chained per bucket in arrival
//! order; and the left rows are replayed in order through the usual probe.
//!
//! `lean/Logq/Join.lean` proves that this join returns exactly the rows, order and first error
//! of the right-side build (`bucketJoin_eq_joinSpec`, `tagRows_chunks`), and that the cheaper
//! alternative of swapping the inputs does not (`swap_changes_order`, `swap_changes_first`):
//! a swap returns the same rows only as a multiset (`joinSpec_swap_perm`), and nearly every
//! consumer reads the order (`tests/join_build_side.rs`).
//!
//! The choice uses the sizes of the plan's files and nothing else, so it costs two `stat`s
//! and is the same on every run. Both tables are charged to the query's memory tracker (or to
//! the default build ceiling); when the left-side build does not complete, because an input
//! fails or the tables do not fit, it is discarded and the join runs with the right-side
//! build, which reproduces the outcome the join had before the choice existed.

use crate::common::types::{DataSource, Variables};
use crate::execution::batch_hash_join::{BucketJoinSource, HashJoinTable, JoinKeyTagOperator};
use crate::execution::types::{BatchOptions, CreateStreamError, Formula, LogicalJoinType, Node, StreamError};
use crate::functions::FunctionRegistry;
use crate::syntax::ast::PathExpr;
use std::sync::Arc;

/// The left input is built on when its files hold at most one part in this many of the right
/// input's bytes. At equal sizes the left-side build reads no less and adds the bucketing, so
/// the right side stays; from half the size down, hashing the smaller input wins.
pub(crate) const BUILD_LEFT_SIZE_RATIO: u64 = 2;

/// The input a hash join's table is built on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BuildSide {
    Left,
    Right,
}

/// Whether the joins below a node may choose their build side ([`BatchOptions::join_build`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum JoinBuild {
    /// Each join is planned by [`planned_build_side`].
    #[default]
    Choose,
    /// Every join builds on its right input: the plan of a join whose left-side build did not
    /// complete, and of everything below it.
    RightOnly,
}

/// Test hook: `LOGQ_JOIN_BUILD=left` builds every `INNER` hash join of the batch pipeline on
/// its left input whatever the sizes, and `LOGQ_JOIN_BUILD=right` none, so tests can compare
/// the two builds on the same inputs. `LOGQ_JOIN_BUILD=require-left` is `left` without the
/// fallback: a left-side build that does not complete fails the query, so a test can tell that
/// its rows came from that build. Not a tuning interface.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Hook {
    Left,
    RequireLeft,
    Right,
}

fn hook() -> Option<Hook> {
    static HOOK: std::sync::OnceLock<Option<Hook>> = std::sync::OnceLock::new();
    *HOOK.get_or_init(|| match std::env::var("LOGQ_JOIN_BUILD").ok()?.as_str() {
        "left" => Some(Hook::Left),
        "require-left" => Some(Hook::RequireLeft),
        "right" => Some(Hook::Right),
        _ => None,
    })
}

/// The bytes of the plain files a join input reads, when that is all it reads: a table (one
/// file or several), possibly under filters and projections. Standard input, gzip files
/// (whose size says little about their rows) and joins have no known size.
fn input_bytes(node: &Node) -> Option<u64> {
    let plain_len = |path: &std::path::PathBuf| {
        let metadata = path.metadata().ok().filter(|metadata| metadata.is_file())?;
        match crate::execution::datasource::path_is_compressed(path) {
            Ok(false) => Some(metadata.len()),
            _ => None,
        }
    };
    match node {
        Node::DataSource(DataSource::File(path, _, _), _) => plain_len(path),
        Node::DataSource(DataSource::SpooledStdin(spool, _, _), _) => (!spool.is_compressed()).then(|| spool.len()),
        Node::DataSource(DataSource::Files(paths, _, _), _) => paths
            .iter()
            .try_fold(0u64, |sum, path| Some(sum.saturating_add(plain_len(path)?))),
        Node::Filter(source, _) | Node::Map(_, source) => input_bytes(source),
        _ => None,
    }
}

/// The side the batch pipeline builds a hash join's table on, and the sizes it compared.
pub(crate) fn planned_build(left: &Node, right: &Node, join_type: LogicalJoinType) -> (BuildSide, Option<(u64, u64)>) {
    let hook_val = hook();
    // Never choose a speculative left-side build over unspooled `stdin` unless `require-left`
    // explicitly forbids fallback, because falling back to right-build would re-open `stdin`.
    if hook_val != Some(Hook::RequireLeft) && (left.stdin_reads() > 0 || right.stdin_reads() > 0) {
        return (BuildSide::Right, None);
    }
    let sizes = input_bytes(left).zip(input_bytes(right));
    (choose(hook_val, join_type, sizes), sizes)
}

/// The build side for a join of `join_type` over inputs of `sizes` bytes (left, right).
fn choose(hook: Option<Hook>, join_type: LogicalJoinType, sizes: Option<(u64, u64)>) -> BuildSide {
    // FULL OUTER JOIN must retain unmatched right rows, so it always builds on the right input.
    if join_type == LogicalJoinType::Full {
        return BuildSide::Right;
    }
    // INNER, LEFT, and swapped RIGHT equi-joins all keep the probe side in `left` and the
    // build side in `right`, so all three support left-side bucketed build
    // (`bucketJoin_eq_joinSpec` in `lean/Logq/Join.lean`).
    match (hook, sizes) {
        (Some(Hook::Left | Hook::RequireLeft), _) => BuildSide::Left,
        (Some(Hook::Right), _) => BuildSide::Right,
        (None, Some((left_bytes, right_bytes)))
            if right_bytes > 0 && left_bytes <= right_bytes / BUILD_LEFT_SIZE_RATIO =>
        {
            BuildSide::Left
        }
        (None, _) => BuildSide::Right,
    }
}

/// [`planned_build`] without the sizes.
pub(crate) fn planned_build_side(left: &Node, right: &Node, join_type: LogicalJoinType) -> BuildSide {
    planned_build(left, right, join_type).0
}

/// One line per hash join of `plan`, outermost first, for `logq explain`. `batch` is whether
/// the query runs on the batch pipeline; the row operators always build on the right input.
pub(crate) fn explain_lines(plan: &Node, batch: bool) -> Vec<String> {
    fn walk(node: &Node, batch: bool, lines: &mut Vec<String>) {
        match node {
            Node::HashJoin {
                left, right, join_type, ..
            } => {
                let (side, sizes) = if batch {
                    planned_build(left, right, *join_type)
                } else {
                    (BuildSide::Right, None)
                };
                let side = match side {
                    BuildSide::Left => "left",
                    BuildSide::Right => "right",
                };
                lines.push(match sizes {
                    Some((left_bytes, right_bytes)) => format!(
                        "Hash join build side: {side} (left input {left_bytes} bytes, right input {right_bytes} bytes)"
                    ),
                    None => format!("Hash join build side: {side}"),
                });
                walk(left, batch, lines);
                walk(right, batch, lines);
            }
            Node::DataSource(..) => {}
            Node::Filter(source, _)
            | Node::Map(_, source)
            | Node::GroupBy(_, _, source)
            | Node::Limit(_, source)
            | Node::Offset(_, source)
            | Node::OrderBy(_, _, source)
            | Node::Distinct(source)
            | Node::Alias(_, _, _, source)
            | Node::Unnest { source, .. } => walk(source, batch, lines),
            Node::CrossJoin(left, right)
            | Node::LeftJoin(left, right, _)
            | Node::RightJoin(left, right, _)
            | Node::FullJoin(left, right, _)
            | Node::Union(left, right, _)
            | Node::Intersect(left, right, _, _)
            | Node::Except(left, right, _, _) => {
                walk(left, batch, lines);
                walk(right, batch, lines);
            }
        }
    }
    let mut lines = Vec::new();
    walk(plan, batch, &mut lines);
    lines
}

/// Logical join inputs and predicate parameters for [`bucket_join_source`].
pub(crate) struct BucketJoinSpec<'a> {
    pub(crate) left: &'a Node,
    pub(crate) right: &'a Node,
    pub(crate) equi_keys: &'a [(PathExpr, PathExpr)],
    pub(crate) residual: Option<&'a Formula>,
    pub(crate) join_type: LogicalJoinType,
}

/// The join of `spec.left` and `spec.right` with its tables built on `left`, ready to be emitted,
/// or `Err` when that build did not complete: an input could not be read as batches or failed,
/// or the tables exceeded the memory they may retain. Nothing of a failed attempt is kept
/// (its reservations are released with it), and the caller then builds the join on the right
/// input, which reads the inputs again and reproduces the join's rows and error; `Err(None)`
/// says so. `Err(Some(_))` is the error to report instead, under `LOGQ_JOIN_BUILD=require-left`.
///
/// `options` are the join's own (those its children are built with).
pub(crate) fn bucket_join_source(
    spec: BucketJoinSpec<'_>,
    variables: &Variables,
    registry: &Arc<FunctionRegistry>,
    options: BatchOptions<'_>,
) -> Result<BucketJoinSource, Option<CreateStreamError>> {
    let left_keys: Vec<PathExpr> = spec.equi_keys.iter().map(|(l, _)| l.clone()).collect();
    let right_keys: Vec<PathExpr> = spec.equi_keys.iter().map(|(_, r)| r.clone()).collect();
    let staged_errors = crate::execution::datasource::ErrorTracker::new(options.error_tracker.mode());
    let ctx = crate::execution::types::BatchPlanCtx {
        variables,
        registry,
        required_fields: None,
        options: BatchOptions {
            error_tracker: &staged_errors,
            ..options
        },
    };
    match build_tables(spec.left, spec.right, &left_keys, right_keys, spec.join_type, ctx) {
        Some((left_table, right_table, left_plan, right_plan)) => {
            options.error_tracker.record_skipped_n(staged_errors.skipped_count());
            Ok(BucketJoinSource::new(
                left_table,
                right_table,
                crate::execution::batch_hash_join::JoinProbeSpec {
                    left_key_fields: left_keys,
                    residual: spec.residual.cloned(),
                    join_type: spec.join_type,
                    projections: options.scoped_projections,
                    variables: variables.clone(),
                    registry: registry.clone(),
                },
            )
            .with_plans(left_plan, right_plan))
        }
        None if hook() == Some(Hook::RequireLeft) => Err(Some(CreateStreamError::Stream(Box::new(
            StreamError::General("LOGQ_JOIN_BUILD=require-left: the left-side build did not complete".into()),
        )))),
        None => Err(None),
    }
}

/// The left input's table and the table of the right rows that match it.
fn build_tables(
    left: &Node,
    right: &Node,
    left_keys: &[PathExpr],
    right_keys: Vec<PathExpr>,
    join_type: LogicalJoinType,
    ctx: crate::execution::types::BatchPlanCtx<'_>,
) -> Option<(
    Arc<HashJoinTable>,
    Arc<HashJoinTable>,
    crate::execution::plan_trace::CapturedPlan,
    crate::execution::plan_trace::CapturedPlan,
)> {
    let tracker = HashJoinTable::build_tracker(ctx.options.memory.clone());
    // Reserve headroom while building the left and matching-right tables so pinning both in memory
    // cannot starve downstream spillable operators (e.g. `ORDER BY`, `GROUP BY`, `DISTINCT`) in a
    // narrow `--max-memory` band. Matches right-build's `limit / 3` soft cap unless `require-left`
    // is explicitly requested.
    let mut headroom = crate::execution::memory::MemoryReservation::new(tracker.clone());
    if let Some(limit) = ctx.options.memory.limit() {
        if limit >= crate::execution::spill::MIN_HASH_SPILL_BUDGET {
            let reserve = if hook() == Some(Hook::RequireLeft) {
                crate::execution::spill::MIN_SPILL_HEADROOM
            } else {
                (limit - limit / 3).max(crate::execution::spill::MIN_SPILL_HEADROOM)
            };
            headroom.add(reserve.min(limit)).ok()?;
        }
    }
    let is_left_outer = matches!(join_type, LogicalJoinType::Left | LogicalJoinType::Right);

    // The left input is read to its end and closed before the right one is opened.
    let left_fields = left.compute_required_fields_for_batch();
    let left_stream = left
        .try_get_batch_limited(ctx.variables, ctx.registry, left_fields.as_deref(), None, ctx.options)?
        .ok()?;
    let (left_table, left_plan) = HashJoinTable::build_in_with_plan(
        left_stream,
        left_keys,
        tracker.clone(),
        is_left_outer,
        ctx.options.threads,
    )
    .ok()?;

    let right_fields = right.compute_required_fields_for_batch();
    let right_ctx = crate::execution::types::BatchPlanCtx {
        required_fields: right_fields.as_deref(),
        ..ctx
    };
    let tagged = match crate::execution::pipeline::planner::try_build_parallel_tagged(
        right,
        left_table.clone(),
        right_keys.clone(),
        is_left_outer,
        right_ctx,
    ) {
        Some(stream) => stream.ok()?,
        None => {
            let right_stream = right
                .try_get_batch_limited(ctx.variables, ctx.registry, right_fields.as_deref(), None, ctx.options)?
                .ok()?;
            Box::new(JoinKeyTagOperator::new_with_first_row(
                right_stream,
                left_table.clone(),
                right_keys,
                is_left_outer,
            ))
        }
    };
    let (right_table, right_plan) = HashJoinTable::build_bucketed_with_plan(tagged, &left_table, tracker).ok()?;
    Some((left_table, right_table, left_plan, right_plan))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::types::Binding;
    use crate::execution::types::Formula;
    use std::path::Path;

    fn table(path: &Path) -> Node {
        Node::DataSource(
            DataSource::File(path.to_path_buf(), "jsonl".to_string(), "t".to_string()),
            Vec::<Binding>::new(),
        )
    }

    /// The left input is built on from half the size of the right one down; the hook overrides
    /// the sizes; outer joins and inputs of unknown size keep the right side.
    #[test]
    fn the_smaller_input_is_built_on_from_half_the_size_down() {
        use BuildSide::{Left, Right};
        use LogicalJoinType::Inner;
        for (sizes, side) in [
            (Some((50, 100)), Left),
            (Some((0, 1)), Left),
            (Some((4_800_000, 1_073_741_862)), Left),
            (Some((51, 100)), Right),
            (Some((100, 100)), Right),
            (Some((100, 50)), Right),
            (Some((0, 0)), Right),
            (Some((u64::MAX, u64::MAX)), Right),
            (None, Right),
        ] {
            assert_eq!(choose(None, Inner, sizes), side, "{sizes:?}");
            assert_eq!(choose(None, LogicalJoinType::Left, sizes), side, "LEFT JOIN {sizes:?}");
            assert_eq!(
                choose(None, LogicalJoinType::Right, sizes),
                side,
                "RIGHT JOIN {sizes:?}"
            );
            assert_eq!(choose(Some(Hook::Left), Inner, sizes), Left, "hook left {sizes:?}");
            assert_eq!(
                choose(Some(Hook::RequireLeft), Inner, sizes),
                Left,
                "hook require-left {sizes:?}"
            );
            assert_eq!(choose(Some(Hook::Right), Inner, sizes), Right, "hook right {sizes:?}");
            assert_eq!(
                choose(Some(Hook::Left), LogicalJoinType::Left, sizes),
                Left,
                "hook, LEFT JOIN"
            );
            assert_eq!(
                choose(Some(Hook::Left), LogicalJoinType::Right, sizes),
                Left,
                "hook, RIGHT JOIN"
            );
        }
    }

    /// Sizes come from the plain files a table reads, through filters and projections; standard
    /// input, gzip files, missing files and joins have none.
    #[test]
    fn input_sizes_are_those_of_plain_files() {
        let dir = tempfile::tempdir().unwrap();
        let (a, b, gz) = (
            dir.path().join("a.jsonl"),
            dir.path().join("b.jsonl"),
            dir.path().join("c.jsonl.gz"),
        );
        std::fs::write(&a, "{\"k\": 1}\n").unwrap();
        std::fs::write(&b, "{\"k\": 1}\n{\"k\": 2}\n").unwrap();
        // A gzip member header is enough for the magic-number check.
        std::fs::write(&gz, [0x1f, 0x8b, 0x08, 0, 0, 0, 0, 0, 0, 0x03]).unwrap();

        assert_eq!(input_bytes(&table(&a)), Some(9));
        let shards = Node::DataSource(
            DataSource::Files(vec![a.clone(), b.clone()], "jsonl".to_string(), "t".to_string()),
            Vec::new(),
        );
        assert_eq!(input_bytes(&shards), Some(27));
        let filtered = Node::Filter(
            Box::new(Node::Map(Vec::new(), Box::new(table(&b)))),
            Box::new(Formula::Constant(true)),
        );
        assert_eq!(input_bytes(&filtered), Some(18));

        assert_eq!(input_bytes(&table(&gz)), None);
        assert_eq!(input_bytes(&table(&dir.path().join("absent.jsonl"))), None);
        assert_eq!(input_bytes(&table(dir.path())), None);
        let with_gzip = Node::DataSource(
            DataSource::Files(vec![a.clone(), gz], "jsonl".to_string(), "t".to_string()),
            Vec::new(),
        );
        assert_eq!(input_bytes(&with_gzip), None);
        let stdin = Node::DataSource(DataSource::Stdin("jsonl".to_string(), "t".to_string()), Vec::new());
        assert_eq!(input_bytes(&stdin), None);
        let join = Node::HashJoin {
            left: Box::new(table(&a)),
            right: Box::new(table(&b)),
            equi_keys: Vec::new(),
            residual: None,
            join_type: LogicalJoinType::Inner,
        };
        assert_eq!(input_bytes(&join), None);
        assert_eq!(input_bytes(&Node::Distinct(Box::new(table(&a)))), None);

        // The sizes `explain` reports are the ones the choice used.
        if hook().is_none() {
            assert_eq!(
                planned_build(&table(&a), &table(&b), LogicalJoinType::Inner),
                (BuildSide::Left, Some((9, 18)))
            );
            assert_eq!(
                planned_build(&table(&b), &table(&a), LogicalJoinType::Inner),
                (BuildSide::Right, Some((18, 9)))
            );
            assert_eq!(
                planned_build(&table(&a), &join, LogicalJoinType::Inner),
                (BuildSide::Right, None)
            );
        }
    }
}
