//! Positional column layout tracking and alignment for SQL set operations (`UNION`, `INTERSECT`,
//! `EXCEPT`).
//!
//! Each query block tracks four orthogonal properties without letting outer aliases leak downward:
//! 1. **Logical column name** (`OutputSlot::logical_name`): what SQL sees inside this block.
//! 2. **Physical slot identity** (`OutputSlot::physical_name`, `OutputLayout::slot_group`):
//!    query-wide [`SlotGroupId`] (interned per duplicate-alias logical schema) + pairwise-distinct
//!    physical slot names disjoint from every identifier written anywhere in the query, so
//!    duplicate aliases (`SELECT x AS a, y AS a` or `SELECT src.id, dst.id`) survive `DISTINCT`,
//!    `ORDER BY`, `LIMIT`, `UNION`, `INTERSECT`, and `EXCEPT` intact before finalization
//!    (`finalize_slots`), matched strictly by out-of-band `Record::slot_group()` provenance.
//! 3. **Schema certainty** (`SchemaCertainty::{Static, Inferred, Dynamic}` + [`ArityConstraint`]):
//!    distinguishes explicit `SELECT` lists, `SELECT *` over a statically-typed derived table or
//!    CTE, and runtime-dynamic (`SELECT *` over raw tables or heterogeneous `UNION`) outputs.
//! 4. **3-step set-operation planning**:
//!    - [`plan_setop_alignment`]: pure bottom-up decision function taking `(op, &left.layout,
//!      &right.layout)` and returning a [`SetOpPlanDecision`] (independently unit-testable).
//!    - [`combine_setop`]: applies the decision (including out-of-band `TagSlotGroup` provenance
//!      stamping when private slots enter `DynamicPositional` or mixed-width `Union`) to build the
//!      logical plan. Every statically uniform (`Static` / `Inferred`) block emits
//!      `Record::slot_group() == None` at its output boundary, while `Dynamic` blocks preserve
//!      `Some(gid)` on tagged rows for downstream `CollapseSlots` or dynamic comparisons.
//!    - [`finalize_slots`]: collapses any remaining planner-synthesized internal slots to user-
//!      visible logical names at query, CTE, and derived-table boundaries.

use super::error::{ParseError, ParseResult};
use super::{array_constructor_names, path_name, qualified_star_prefix};
use crate::common::types::{SetOpAlignment, SlotCollapseRule, SlotGroupId, Value};
use crate::common::{last_occurrence_indices, unnamed_column};
#[cfg(test)]
use crate::logical::expr_match::collect_select_identifiers;
use crate::logical::expr_match::{GroupKeyInfo, collect_query_identifiers, with_root};
use crate::logical::having::CompoundSelectRewrite;
use crate::logical::types;
use crate::syntax::ast::{self, PathExpr, PathSegment, SelectExpression};
use hashbrown::{HashMap, HashSet};

const SETOP_SLOT_PREFIX: &str = "__logq_setop_slot_g";

/// Query-wide allocator for [`SlotGroupId`]s. Pre-collects all identifiers appearing anywhere in
/// the query so physical slot names are disjoint from every query identifier regardless of which
/// branch mentions a reserved column, ensuring branches with identical duplicate-alias logical
/// schemas always share one interned `(SlotGroupId, Vec<OutputSlot>)`.
#[derive(Debug, Default)]
pub(super) struct SlotAllocator {
    next_id: u32,
    reserved: HashSet<String>,
    interned: HashMap<Vec<String>, (SlotGroupId, Vec<OutputSlot>)>,
}

impl SlotAllocator {
    pub(super) fn for_query(query: &ast::Query) -> Self {
        let mut reserved = HashSet::new();
        collect_query_identifiers(query, &mut reserved);
        Self {
            next_id: 0,
            reserved,
            interned: HashMap::new(),
        }
    }

    #[cfg(test)]
    pub(super) fn for_select(stmt: &ast::SelectStatement) -> Self {
        let mut reserved = HashSet::new();
        collect_select_identifiers(stmt, true, &mut reserved);
        Self {
            next_id: 0,
            reserved,
            interned: HashMap::new(),
        }
    }

    pub(super) fn next_group(&mut self) -> SlotGroupId {
        self.next_id = self.next_id.checked_add(1).expect("slot group id counter overflow");
        SlotGroupId::new(self.next_id).expect("non-zero slot group id")
    }
}

/// Column schema metadata propagated across CTE and derived-table boundaries by `finalize_slots`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) enum DerivedSchema {
    /// Statically guaranteed uniform visible columns (`Static` or `Inferred` query block):
    /// `SELECT *` over this CTE/derived table becomes `SchemaCertainty::Inferred`.
    Uniform(Vec<String>),
    /// Runtime-dynamic query block (`Static UNION ALL Dynamic`) whose left branch established
    /// fallback target column names when empty (`WHERE false`), without guaranteeing runtime
    /// uniformity across non-empty heterogeneous rows.
    DynamicWithTargets(Vec<String>),
    /// Fully schemaless dynamic output.
    #[default]
    Dynamic,
}

/// One positional column in a statically typed, inferred, or aligned query block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct OutputSlot {
    /// Column name as written in the query block (used by enclosing `Query::Ordered` and when
    /// exposing logical output names).
    pub(super) logical_name: String,
    /// Actual column name carried in `AlignedPlan::node`'s emitted rows.
    /// Pairwise distinct across all slots whenever `SetOpContext::preserve_positions` is true.
    pub(super) physical_name: String,
}

impl OutputSlot {
    pub(super) fn identity(name: String) -> Self {
        Self {
            logical_name: name.clone(),
            physical_name: name,
        }
    }

    #[cfg(test)]
    pub(super) fn is_internal(&self) -> bool {
        self.physical_name != self.logical_name
    }
}

fn slot_physical_names(slots: &[OutputSlot]) -> Vec<String> {
    slots.iter().map(|slot| slot.physical_name.clone()).collect()
}

fn slot_logical_names(slots: &[OutputSlot]) -> Vec<String> {
    slots.iter().map(|slot| slot.logical_name.clone()).collect()
}

fn push_unique_rule(rules: &mut Vec<SlotCollapseRule>, rule: SlotCollapseRule) {
    if !rules.iter().any(|existing| existing.group_id == rule.group_id) {
        rules.push(rule);
    }
}

/// How certain the planner is about the column list emitted by a query block.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SchemaCertainty {
    /// Explicit `SELECT` list: guaranteed uniform schema across every row and enforces strict
    /// SQL arity checks against other `ArityConstraint::Strict` siblings.
    Static,
    /// Pure `SELECT *` / `t.*` over a single derived table or CTE with known uniform columns:
    /// guaranteed uniform across every row (enabling compile-time alignment even when empty, e.g.
    /// `WHERE false`) while permitting mixed-width PartiQL `UNION ALL` without an arity error.
    Inferred,
    /// Runtime-dynamic (`SELECT *` over a raw table or a `UNION` involving a dynamic/mixed-width
    /// branch): not guaranteed uniform across all rows at plan time, though `slots` may still
    /// record the target schema of a static/inferred branch for arity validation and runtime
    /// positional alignment when both sides prove uniform.
    Dynamic,
}

/// Strictness of SQL column-count checking contributed by a query block's output.
///
/// Kept orthogonal to [`OutputLayout::slots`] (column-name target for positional alignment) and
/// [`SchemaCertainty`] (runtime row-uniformity guarantee) so `UNION` arity propagation does not
/// depend on whether `slots` was inherited from the left branch or on parenthesization:
/// - `Unconstrained` is the identity element (e.g. raw `SELECT *` with no known schema).
/// - `Strict(n)` enforces an explicit `n`-column SQL `SELECT` list; two distinct `Strict(m)` and
///   `Strict(n)` fail [`check_arity`], while `Strict(n)` paired with `Unconstrained` stays
///   `Strict(n)`.
/// - `Flexible` is the absorbing element (e.g. `SELECT *` over a derived table/CTE or a
///   mixed-width PartiQL union): permits mixed-width PartiQL composition without an arity error,
///   even after combining with `Unconstrained` or `Strict(n)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ArityConstraint {
    Unconstrained,
    Strict(usize),
    Flexible,
}

impl ArityConstraint {
    fn check_compatible(self, other: Self) -> ParseResult<()> {
        if let (Self::Strict(l), Self::Strict(r)) = (self, other) {
            check_arity(l, r)?;
        }
        Ok(())
    }

    fn combine_union(self, other: Self) -> Self {
        match (self, other) {
            (Self::Flexible, _) | (_, Self::Flexible) => Self::Flexible,
            (Self::Strict(n), Self::Strict(_))
            | (Self::Strict(n), Self::Unconstrained)
            | (Self::Unconstrained, Self::Strict(n)) => Self::Strict(n),
            (Self::Unconstrained, Self::Unconstrained) => Self::Unconstrained,
        }
    }
}

/// Output column layout of a lowered query block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct OutputLayout {
    pub(super) certainty: SchemaCertainty,
    /// Known positional slots (always `Some` for `Static`/`Inferred`; optional for `Dynamic`).
    pub(super) slots: Option<Vec<OutputSlot>>,
    /// Out-of-band [`SlotGroupId`] when `slots` carry planner-synthesized internal physical names.
    pub(super) slot_group: Option<SlotGroupId>,
    /// Independent SQL arity constraint contributed by this layout's output branches.
    pub(super) arity: ArityConstraint,
    /// `(min, max)` statically known pre-collapse positional column counts across all branches
    /// that can emit output rows (`UNION` merges both sides; `INTERSECT`/`EXCEPT` keep `left`),
    /// preserved even when `arity` becomes `Flexible` (mixed-width `Inferred` PartiQL unions) so
    /// scalar and `IN` subqueries reject any branch with positional arity != 1 before collapse.
    pub(super) output_arity_range: Option<(usize, usize)>,
    /// Planner-synthesized collapse rules from dynamic sub-branches that may still exist in
    /// emitted rows and must be collapsed by `CollapseSlots` (matched strictly by `SlotGroupId`)
    /// if not aligned away by an enclosing set operation.
    pub(super) pending_collapses: Vec<SlotCollapseRule>,
}

impl OutputLayout {
    pub(super) fn static_slots(slots: Vec<OutputSlot>, slot_group: Option<SlotGroupId>) -> Self {
        let arity = slots.len();
        Self {
            certainty: SchemaCertainty::Static,
            slots: Some(slots),
            slot_group,
            arity: ArityConstraint::Strict(arity),
            output_arity_range: Some((arity, arity)),
            pending_collapses: Vec::new(),
        }
    }

    pub(super) fn inferred_slots(slots: Vec<OutputSlot>) -> Self {
        let arity = slots.len();
        Self {
            certainty: SchemaCertainty::Inferred,
            slots: Some(slots),
            slot_group: None,
            arity: ArityConstraint::Flexible,
            output_arity_range: Some((arity, arity)),
            pending_collapses: Vec::new(),
        }
    }

    pub(super) fn dynamic_with_target_slots(slots: Vec<OutputSlot>) -> Self {
        let arity = slots.len();
        Self {
            certainty: SchemaCertainty::Dynamic,
            slots: Some(slots),
            slot_group: None,
            arity: ArityConstraint::Flexible,
            output_arity_range: Some((arity, arity)),
            pending_collapses: Vec::new(),
        }
    }

    pub(super) fn dynamic() -> Self {
        Self {
            certainty: SchemaCertainty::Dynamic,
            slots: None,
            slot_group: None,
            arity: ArityConstraint::Unconstrained,
            output_arity_range: None,
            pending_collapses: Vec::new(),
        }
    }

    pub(super) fn is_guaranteed_uniform(&self) -> bool {
        matches!(self.certainty, SchemaCertainty::Static | SchemaCertainty::Inferred)
    }

    pub(super) fn slots(&self) -> Option<&[OutputSlot]> {
        self.slots.as_deref()
    }

    /// Pre-finalization positional column count when statically known (either from known positional
    /// `slots` before duplicate-alias collapse or from `ArityConstraint::Strict(n)`).
    pub(super) fn positional_arity(&self) -> Option<usize> {
        self.slots.as_deref().map(<[_]>::len).or(match self.arity {
            ArityConstraint::Strict(n) => Some(n),
            ArityConstraint::Unconstrained | ArityConstraint::Flexible => None,
        })
    }

    /// Return a statically known offending pre-collapse positional arity (`!= 1`) across any
    /// output-contributing branch, or `None` when every known branch has width 1 (or is dynamic).
    pub(super) fn single_column_violation(&self) -> Option<usize> {
        if let Some((min, max)) = self.output_arity_range {
            if max != 1 {
                return Some(max);
            }
            if min != 1 {
                return Some(min);
            }
        }
        self.positional_arity().filter(|&n| n != 1)
    }

    pub(super) fn has_private_slots(&self) -> bool {
        self.slot_group.is_some() || !self.pending_collapses.is_empty()
    }

    /// Pairwise-distinct physical slot names when this layout's `slots` carry planner-synthesized
    /// internal slots.
    pub(super) fn distinct_slot_names(&self) -> Option<Vec<String>> {
        self.slot_group?;
        self.slots.as_deref().map(slot_physical_names)
    }

    /// Deduplicated user-visible logical column names (last-occurrence wins for duplicate aliases)
    /// propagated across CTE and derived-table boundaries.
    pub(super) fn derived_schema(&self) -> DerivedSchema {
        let Some(slots) = self.slots.as_deref() else {
            return DerivedSchema::Dynamic;
        };
        let kept = last_occurrence_indices(slots, |slot| slot.logical_name.as_str());
        let cols: Vec<String> = kept.into_iter().map(|idx| slots[idx].logical_name.clone()).collect();
        if self.is_guaranteed_uniform() {
            DerivedSchema::Uniform(cols)
        } else {
            DerivedSchema::DynamicWithTargets(cols)
        }
    }

    pub(super) fn collect_collapse_rules(&self) -> Vec<SlotCollapseRule> {
        let mut rules = Vec::new();
        if let (Some(group_id), Some(slots)) = (self.slot_group, self.slots.as_deref()) {
            push_unique_rule(
                &mut rules,
                SlotCollapseRule {
                    group_id,
                    physical_names: slot_physical_names(slots),
                    logical_names: slot_logical_names(slots),
                },
            );
        }
        for rule in &self.pending_collapses {
            push_unique_rule(&mut rules, rule.clone());
        }
        rules
    }
}

/// A lowered logical plan together with its positional column layout.
pub(super) struct AlignedPlan {
    pub(super) node: types::Node,
    pub(super) layout: OutputLayout,
}

/// Context propagated from an enclosing set operation into its child query blocks.
///
/// Only positional-slot preservation flows top-down (`preserve_positions`): duplicate output
/// aliases in child `SELECT` blocks must remain in pairwise-distinct physical slots until aligned
/// or finalized. Strict SQL arity is checked strictly *bottom-up* in [`plan_setop_alignment`] from
/// each completed child's [`OutputLayout::arity`], avoiding top-down/bottom-up asymmetry on
/// mixed-width `Inferred` PartiQL unions and dynamic wildcards.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(super) struct SetOpContext {
    pub(super) preserve_positions: bool,
}

impl SetOpContext {
    pub(super) const NONE: Self = Self {
        preserve_positions: false,
    };

    pub(super) const PRESERVE: Self = Self {
        preserve_positions: true,
    };
}

/// Unified slot and layout plan computed once per `SELECT` block (right after `name_select_items`
/// and `rewrite_compound_select`) and shared across `rewrite_distinct_order`, `build_output_columns`,
/// `Node::Map` slot renaming, `apply_order_offset_limit`, and the returned [`OutputLayout`].
pub(super) struct SelectSlotPlan {
    layout: OutputLayout,
    renamed_physical: Option<Vec<String>>,
}

impl SelectSlotPlan {
    pub(super) fn for_select(
        query: &ast::SelectStatement,
        compound: Option<&CompoundSelectRewrite>,
        natural_keys: &[GroupKeyInfo],
        setop_ctx: SetOpContext,
        allocator: &mut SlotAllocator,
    ) -> Self {
        let Some(logical_names) = static_select_logical_names(query, compound, natural_keys) else {
            return Self {
                layout: OutputLayout::dynamic(),
                renamed_physical: None,
            };
        };
        if setop_ctx.preserve_positions {
            let (slots, slot_group) = allocate_slots(logical_names, allocator);
            let renamed_physical = slot_group.map(|_| slot_physical_names(&slots));
            Self {
                layout: OutputLayout::static_slots(slots, slot_group),
                renamed_physical,
            }
        } else {
            let slots = logical_names.into_iter().map(OutputSlot::identity).collect();
            Self {
                layout: OutputLayout::static_slots(slots, None),
                renamed_physical: None,
            }
        }
    }

    pub(super) fn is_static(&self) -> bool {
        self.layout.certainty == SchemaCertainty::Static
    }

    pub(super) fn renamed_physical(&self) -> Option<&[String]> {
        self.renamed_physical.as_deref()
    }

    /// Rename the first `k` visible projection items of `root`'s `Node::Map` to their distinct
    /// physical slot names when this `SELECT` block carries private slots.
    pub(super) fn apply_to_map(&self, root: &mut types::Node) -> Option<&[String]> {
        let physical = self.renamed_physical.as_deref()?;
        let k = physical.len();
        let types::Node::Map(items, _) = root else {
            debug_assert!(false, "renamed setop slots require a leading Map node");
            return None;
        };
        debug_assert!(
            items.len() >= k && !items[..k].iter().any(types::Named::is_non_expression),
            "renamed setop slots must match leading non-wildcard Map items"
        );
        if items.len() < k || items[..k].iter().any(types::Named::is_non_expression) {
            return None;
        }
        for (named, slot) in items[..k].iter_mut().zip(physical.iter()) {
            if let types::Named::Expression(_, name_opt) = named {
                *name_opt = Some(slot.clone());
            }
        }
        Some(physical)
    }

    pub(super) fn into_layout(self) -> OutputLayout {
        self.layout
    }
}

/// Logical output names of a `SelectStatement` when its column list is statically known (no `*`
/// or `x.*`), computed right after `name_select_items` and `rewrite_compound_select`.
fn static_select_logical_names(
    query: &ast::SelectStatement,
    compound: Option<&CompoundSelectRewrite>,
    natural_keys: &[GroupKeyInfo],
) -> Option<Vec<String>> {
    if let Some(compound) = compound {
        return Some(compound.items.iter().map(|item| item.name.clone()).collect());
    }
    match &query.select_clause {
        ast::SelectClause::SelectExpressions(items) => {
            if items.is_empty()
                || items
                    .iter()
                    .any(|item| matches!(item, SelectExpression::Star) || qualified_star_prefix(item).is_some())
            {
                return None;
            }
            let mut names = Vec::with_capacity(items.len());
            for (pos, item) in items.iter().enumerate() {
                if pos < natural_keys.len() {
                    names.push(natural_keys[pos].key_name.clone());
                    continue;
                }
                let SelectExpression::Expression(expr, alias) = item else {
                    return None;
                };
                let name = alias
                    .clone()
                    .or_else(|| path_name(expr).map(str::to_string))
                    .unwrap_or_else(|| unnamed_column(pos));
                names.push(name);
            }
            Some(names)
        }
        ast::SelectClause::ValueConstructor(vc) => match vc {
            ast::ValueConstructor::Expression(expr) => Some(vec![path_name(expr).unwrap_or("_value").to_string()]),
            ast::ValueConstructor::TupleConstructor(tc) => Some(tc.key_values.iter().map(|(k, _)| k.clone()).collect()),
            ast::ValueConstructor::ArrayConstructor(ac) => Some(array_constructor_names(&ac.values)),
        },
    }
}

/// Assign pairwise-distinct physical slot names and a query-wide [`SlotGroupId`] when
/// `logical_names` contains duplicates. Returns `(slots, Some(group_id))` when disambiguated,
/// or `(identity_slots, None)` when all logical names are already unique.
pub(super) fn allocate_slots(
    logical_names: Vec<String>,
    allocator: &mut SlotAllocator,
) -> (Vec<OutputSlot>, Option<SlotGroupId>) {
    let mut name_counts: HashMap<&str, usize> = HashMap::new();
    for name in &logical_names {
        *name_counts.entry(name.as_str()).or_default() += 1;
    }
    if name_counts.values().all(|&count| count == 1) {
        drop(name_counts);
        let slots = logical_names.into_iter().map(OutputSlot::identity).collect();
        return (slots, None);
    }
    if let Some((group_id, cached_slots)) = allocator.interned.get(&logical_names) {
        return (cached_slots.clone(), Some(*group_id));
    }
    let group_id = allocator.next_group();
    let group_num = group_id.get();
    let mut slots = Vec::with_capacity(logical_names.len());
    for (pos, logical_name) in logical_names.iter().enumerate() {
        let physical_name = if name_counts.get(logical_name.as_str()) == Some(&1) {
            logical_name.clone()
        } else {
            let mut idx = pos;
            loop {
                let candidate = format!("{SETOP_SLOT_PREFIX}{group_num}_{idx}");
                if !name_counts.contains_key(candidate.as_str()) && allocator.reserved.insert(candidate.clone()) {
                    break candidate;
                }
                idx += 1;
            }
        };
        slots.push(OutputSlot {
            logical_name: logical_name.clone(),
            physical_name,
        });
    }
    drop(name_counts);
    allocator.interned.insert(logical_names, (group_id, slots.clone()));
    (slots, Some(group_id))
}

pub(super) fn make_setop_node(
    op: ast::SetOperator,
    all: bool,
    left: types::Node,
    right: types::Node,
    alignment: SetOpAlignment,
) -> types::Node {
    match op {
        ast::SetOperator::Union => {
            let union_node = types::Node::Union(Box::new(left), Box::new(right), alignment);
            if all {
                union_node
            } else {
                types::Node::Distinct(Box::new(union_node))
            }
        }
        ast::SetOperator::Intersect => types::Node::Intersect(Box::new(left), Box::new(right), all, alignment),
        ast::SetOperator::Except => types::Node::Except(Box::new(left), Box::new(right), all, alignment),
    }
}

/// Rename `node`'s output columns positionally from `sources` to `targets`, editing a leading
/// `Map` (through `Limit`/`Offset`) in place when possible or wrapping in a renaming `Map`.
fn align_columns(node: types::Node, targets: &[String], sources: &[String]) -> types::Node {
    fn try_rename_in_place(node: types::Node, target_names: &[String]) -> Result<types::Node, types::Node> {
        match node {
            types::Node::Map(mut named_list, child)
                if named_list.len() == target_names.len()
                    && !named_list.iter().any(types::Named::is_non_expression) =>
            {
                for (named, target) in named_list.iter_mut().zip(target_names.iter()) {
                    if let types::Named::Expression(_, name_opt) = named {
                        *name_opt = Some(target.clone());
                    }
                }
                Ok(types::Node::Map(named_list, child))
            }
            types::Node::Limit(n, inner) => match try_rename_in_place(*inner, target_names) {
                Ok(renamed) => Ok(types::Node::Limit(n, Box::new(renamed))),
                Err(orig) => Err(types::Node::Limit(n, Box::new(orig))),
            },
            types::Node::Offset(n, inner) => match try_rename_in_place(*inner, target_names) {
                Ok(renamed) => Ok(types::Node::Offset(n, Box::new(renamed))),
                Err(orig) => Err(types::Node::Offset(n, Box::new(orig))),
            },
            other => Err(other),
        }
    }

    if targets == sources {
        return node;
    }
    match try_rename_in_place(node, targets) {
        Ok(renamed) => renamed,
        Err(orig) => {
            let rename_items: Vec<types::Named> = sources
                .iter()
                .zip(targets.iter())
                .map(|(src, dst)| {
                    types::Named::Expression(
                        types::Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(src.clone())])),
                        Some(dst.clone()),
                    )
                })
                .collect();
            types::Node::Map(rename_items, Box::new(orig))
        }
    }
}

/// Validate that `right_len` matches `left_len` for positional set-operation alignment.
fn check_arity(left_len: usize, right_len: usize) -> ParseResult<()> {
    if left_len != right_len {
        return Err(ParseError::InvalidSetOperation(format!(
            "set operation branches must have the same number of columns (left has {left_len}, right has {right_len})"
        )));
    }
    Ok(())
}

pub(super) fn wrap_tag_slot_group(node: types::Node, group_id: SlotGroupId) -> types::Node {
    types::Node::Map(vec![types::Named::TagSlotGroup(group_id)], Box::new(node))
}

pub(super) fn wrap_collapse_slots(node: types::Node, rules: Vec<SlotCollapseRule>) -> types::Node {
    if rules.is_empty() {
        node
    } else {
        types::Node::Map(vec![types::Named::CollapseSlots(rules)], Box::new(node))
    }
}

/// Pre-computed rewriter for nested `ORDER BY` expressions over uncollapsed `pending_collapses`
/// inside an enclosing set operation:
/// 1. References to a logical duplicate alias resolve via `SlotGroupIs(gid)` to that group's
///    last-occurrence physical slot (falling back to `<orig_path>` on untagged user rows).
/// 2. Direct references to a physical-only internal slot name evaluate to `Value::Missing` on
///    records belonging to that slot group so tagged rows expose strictly their logical schema.
#[derive(Debug, Default)]
pub(super) struct PendingCollapseRewriter {
    logical_to_slots: HashMap<String, Vec<(SlotGroupId, String)>>,
    physical_only_groups: HashMap<String, Vec<SlotGroupId>>,
}

impl PendingCollapseRewriter {
    pub(super) fn from_rules(rules: &[SlotCollapseRule]) -> Self {
        let mut logical_to_slots: HashMap<String, Vec<(SlotGroupId, String)>> = HashMap::new();
        let mut physical_only_groups: HashMap<String, Vec<SlotGroupId>> = HashMap::new();
        for rule in rules {
            if rule.physical_names.len() != rule.logical_names.len() {
                continue;
            }
            let kept = last_occurrence_indices(&rule.logical_names, String::as_str);
            for idx in kept {
                let logical = &rule.logical_names[idx];
                let physical = &rule.physical_names[idx];
                if physical != logical {
                    let entry = logical_to_slots.entry(logical.clone()).or_default();
                    if !entry.iter().any(|(gid, _)| *gid == rule.group_id) {
                        entry.push((rule.group_id, physical.clone()));
                    }
                }
            }
            for (physical, logical) in rule.physical_names.iter().zip(rule.logical_names.iter()) {
                if physical != logical && !rule.logical_names.iter().any(|l| l == physical) {
                    let groups = physical_only_groups.entry(physical.clone()).or_default();
                    if !groups.contains(&rule.group_id) {
                        groups.push(rule.group_id);
                    }
                }
            }
        }
        Self {
            logical_to_slots,
            physical_only_groups,
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.logical_to_slots.is_empty() && self.physical_only_groups.is_empty()
    }

    pub(super) fn matches_path(&self, path: &PathExpr) -> bool {
        let Some(PathSegment::AttrName(root) | PathSegment::ArrayIndex(root, _)) = path.path_segments.first() else {
            return false;
        };
        self.logical_to_slots.contains_key(root) || self.physical_only_groups.contains_key(root)
    }

    pub(super) fn rewrite_expr(&self, expr: types::Expression) -> types::Expression {
        if self.is_empty() {
            return expr;
        }
        match expr {
            types::Expression::Variable(path) => self.rewrite_variable(path),
            other => other.map_children(&mut |child| self.rewrite_expr(child)),
        }
    }

    fn rewrite_variable(&self, path: PathExpr) -> types::Expression {
        let root_name = match path.path_segments.first() {
            Some(PathSegment::AttrName(name) | PathSegment::ArrayIndex(name, _)) => name.as_str(),
            _ => return types::Expression::Variable(path),
        };
        let mut branches: Vec<(Box<types::Formula>, Box<types::Expression>)> = Vec::new();
        if let Some(slots) = self.logical_to_slots.get(root_name) {
            for (gid, slot) in slots {
                branches.push((
                    Box::new(types::Formula::SlotGroupIs(*gid)),
                    Box::new(types::Expression::Variable(with_root(&path, slot))),
                ));
            }
        }
        if let Some(groups) = self.physical_only_groups.get(root_name) {
            for gid in groups {
                branches.push((
                    Box::new(types::Formula::SlotGroupIs(*gid)),
                    Box::new(types::Expression::Constant(Value::Missing)),
                ));
            }
        }
        if branches.is_empty() {
            types::Expression::Variable(path)
        } else {
            types::Expression::Branch(branches, Some(Box::new(types::Expression::Variable(path))))
        }
    }
}

/// Collapse any remaining planner-synthesized internal slots to user-visible logical column names
/// (applying logq's last-occurrence-wins rule for duplicate output aliases) at a query, CTE, or
/// derived-table boundary, returning `(finalized_node, derived_schema)`.
pub(super) fn finalize_slots(plan: AlignedPlan) -> (types::Node, DerivedSchema) {
    let schema = plan.layout.derived_schema();
    if !plan.layout.has_private_slots() {
        return (plan.node, schema);
    }
    if plan.layout.is_guaranteed_uniform() {
        let slots = plan.layout.slots.as_deref().expect("uniform layout has slots");
        let kept = last_occurrence_indices(slots, |slot| slot.logical_name.as_str());
        let items: Vec<types::Named> = kept
            .into_iter()
            .map(|idx| {
                let slot = &slots[idx];
                types::Named::Expression(
                    types::Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(slot.physical_name.clone())])),
                    Some(slot.logical_name.clone()),
                )
            })
            .collect();
        (types::Node::Map(items, Box::new(plan.node)), schema)
    } else {
        let rules = plan.layout.collect_collapse_rules();
        (wrap_collapse_slots(plan.node, rules), schema)
    }
}

/// Transform applied to the left branch node before building the set-operation IR node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum LeftTransform {
    None,
    TagSlotGroup(SlotGroupId),
}

/// Transform applied to the right branch node before building the set-operation IR node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum RightTransform {
    None,
    RenameColumns { targets: Vec<String>, sources: Vec<String> },
    TagSlotGroup(SlotGroupId),
}

/// Pure planning decision produced by [`plan_setop_alignment`] and executed by [`combine_setop`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct SetOpPlanDecision {
    pub(super) left_transform: LeftTransform,
    pub(super) right_transform: RightTransform,
    pub(super) alignment: SetOpAlignment,
    pub(super) output_layout: OutputLayout,
}

/// Pure Step 2 decision: validate arity, select the runtime alignment policy, and compute the
/// output [`OutputLayout`] — keeping all alignment policy in one small, independently testable
/// function with just two uniform rules:
/// 1. Both sides statically guaranteed uniform (`Static`/`Inferred`) -> compile-time rename on
///    matching arity (`SetOpAlignment::ExactNames`), or mixed-width PartiQL (`ExactNames`).
/// 2. Any `Dynamic` branch -> `SetOpAlignment::DynamicPositional` (runtime positional alignment
///    fires **only** when BOTH branches prove globally uniform of matching arity, never rewriting
///    heterogeneous PartiQL records and staying symmetric across branch swaps and empty branches).
pub(super) fn plan_setop_alignment(
    op: &ast::SetOperator,
    left: &OutputLayout,
    right: &OutputLayout,
) -> ParseResult<SetOpPlanDecision> {
    // 1. Bottom-up strict arity check on completed child layouts (independent of `slots`).
    //    `INTERSECT`/`EXCEPT` right branches only filter `left` rows, so they never propagate
    //    `right.arity` upward in Steps 2–3, while still checking strict-to-strict pairs here.
    left.arity.check_compatible(right.arity)?;

    // 2. Both branches statically guaranteed uniform (`Static` / `Inferred`): compile-time align
    //    when arities match; otherwise preserve mixed-width PartiQL (`Inferred` involved) with
    //    exact-name matching, keeping full positional slots intact on BOTH branches until final
    //    output collapse (never prematurely finalizing the right branch).
    if left.is_guaranteed_uniform() && right.is_guaranteed_uniform() {
        let l_slots = left.slots().expect("uniform left has slots");
        let r_slots = right.slots().expect("uniform right has slots");
        if l_slots.len() == r_slots.len() {
            let mut output_layout = left.clone();
            if matches!(op, ast::SetOperator::Union) {
                output_layout.arity = left.arity.combine_union(right.arity);
                output_layout.output_arity_range =
                    merge_arity_ranges(left.output_arity_range, right.output_arity_range);
            }
            return Ok(SetOpPlanDecision {
                left_transform: LeftTransform::None,
                right_transform: RightTransform::RenameColumns {
                    targets: slot_physical_names(l_slots),
                    sources: slot_physical_names(r_slots),
                },
                alignment: SetOpAlignment::ExactNames,
                output_layout,
            });
        }
        let left_transform = match (op, left.slot_group) {
            (ast::SetOperator::Union, Some(gid)) => LeftTransform::TagSlotGroup(gid),
            _ => LeftTransform::None,
        };
        let right_transform = match (op, right.slot_group) {
            (ast::SetOperator::Union, Some(gid)) => RightTransform::TagSlotGroup(gid),
            _ => RightTransform::None,
        };
        let output_layout = match op {
            ast::SetOperator::Union => {
                let mut pending_collapses = left.collect_collapse_rules();
                for rule in right.collect_collapse_rules() {
                    push_unique_rule(&mut pending_collapses, rule);
                }
                OutputLayout {
                    certainty: SchemaCertainty::Dynamic,
                    slots: None,
                    slot_group: None,
                    arity: left.arity.combine_union(right.arity),
                    output_arity_range: merge_arity_ranges(left.output_arity_range, right.output_arity_range),
                    pending_collapses,
                }
            }
            ast::SetOperator::Intersect | ast::SetOperator::Except => left.clone(),
        };
        return Ok(SetOpPlanDecision {
            left_transform,
            right_transform,
            alignment: SetOpAlignment::ExactNames,
            output_layout,
        });
    }

    // 3. At least one branch is `Dynamic`: runtime positional alignment triggers ONLY when BOTH
    //    branches emit a single uniform schema of matching arity across their entire stream.
    //    Any statically uniform branch carrying private internal slots is stamped with its unique
    //    `SlotGroupId` so `CollapseSlots` matches strictly by provenance and never touches user
    //    rows or collides across sibling branches.
    let left_transform = match (left.is_guaranteed_uniform(), left.slot_group) {
        (true, Some(gid)) => LeftTransform::TagSlotGroup(gid),
        _ => LeftTransform::None,
    };
    let right_transform = match (right.is_guaranteed_uniform(), right.slot_group) {
        (true, Some(gid)) => RightTransform::TagSlotGroup(gid),
        _ => RightTransform::None,
    };
    let static_left_targets = left.slots().map(slot_physical_names);
    let alignment = SetOpAlignment::DynamicPositional {
        left_uniform: left.is_guaranteed_uniform(),
        right_uniform: right.is_guaranteed_uniform(),
        static_left_targets,
        static_left_slot_group: left.slot_group,
    };

    let output_layout = match op {
        ast::SetOperator::Intersect | ast::SetOperator::Except => left.clone(),
        ast::SetOperator::Union => {
            let mut pending_collapses = left.pending_collapses.clone();
            for rule in right.collect_collapse_rules() {
                if left.slot_group != Some(rule.group_id) {
                    push_unique_rule(&mut pending_collapses, rule);
                }
            }
            // Combine `ArityConstraint` orthogonally to `slots` so parenthesization (e.g.
            // `((SELECT * UNION ALL Inferred) UNION ALL Static(1))` vs
            // `(SELECT * UNION ALL (Inferred UNION ALL Static(1)))`) cannot lose `Flexible`.
            OutputLayout {
                certainty: SchemaCertainty::Dynamic,
                slots: left.slots.clone(),
                slot_group: left.slot_group,
                arity: left.arity.combine_union(right.arity),
                output_arity_range: merge_arity_ranges(left.output_arity_range, right.output_arity_range),
                pending_collapses,
            }
        }
    };
    Ok(SetOpPlanDecision {
        left_transform,
        right_transform,
        alignment,
        output_layout,
    })
}

fn merge_arity_ranges(left: Option<(usize, usize)>, right: Option<(usize, usize)>) -> Option<(usize, usize)> {
    match (left, right) {
        (Some((l0, l1)), Some((r0, r1))) => Some((l0.min(r0), l1.max(r1))),
        (a, b) => a.or(b),
    }
}

/// Combine two lowered set-operation branches locally — never pushing outer aliases down into
/// inner `UNION`, `INTERSECT`, `EXCEPT`, `ORDER BY`, or `LIMIT` scopes.
pub(super) fn combine_setop(
    op: ast::SetOperator,
    all: bool,
    left: AlignedPlan,
    right: AlignedPlan,
) -> ParseResult<AlignedPlan> {
    let decision = plan_setop_alignment(&op, &left.layout, &right.layout)?;
    let left_node = match decision.left_transform {
        LeftTransform::None => left.node,
        LeftTransform::TagSlotGroup(gid) => wrap_tag_slot_group(left.node, gid),
    };
    let right_node = match decision.right_transform {
        RightTransform::None => right.node,
        RightTransform::RenameColumns { targets, sources } => align_columns(right.node, &targets, &sources),
        RightTransform::TagSlotGroup(gid) => wrap_tag_slot_group(right.node, gid),
    };
    let node = make_setop_node(op, all, left_node, right_node, decision.alignment);
    Ok(AlignedPlan {
        node,
        layout: decision.output_layout,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dummy_leaf() -> types::Node {
        types::Node::DataSource(
            crate::common::types::DataSource::Stdin("jsonl".into(), "it".into()),
            Vec::new(),
        )
    }

    fn dummy_map(names: &[&str]) -> types::Node {
        let items = names
            .iter()
            .map(|name| {
                types::Named::Expression(
                    types::Expression::Variable(PathExpr::new(vec![PathSegment::AttrName((*name).to_string())])),
                    Some((*name).to_string()),
                )
            })
            .collect();
        types::Node::Map(items, Box::new(dummy_leaf()))
    }

    fn id_slots(names: &[&str]) -> Vec<OutputSlot> {
        names.iter().map(|n| OutputSlot::identity((*n).to_string())).collect()
    }

    #[test]
    fn allocate_slots_keeps_unique_names_and_disambiguates_duplicates_with_unique_groups() {
        let mut alloc = SlotAllocator::default();
        let (unique, gid) = allocate_slots(vec!["x".into(), "y".into()], &mut alloc);
        assert_eq!(gid, None);
        assert_eq!(unique, id_slots(&["x", "y"]));
        assert!(!OutputLayout::static_slots(unique, gid).has_private_slots());

        let (user_prefixed, gid) = allocate_slots(vec!["__logq_setop_slot_0".into()], &mut alloc);
        assert_eq!(gid, None);
        assert!(!user_prefixed[0].is_internal());
        assert!(!OutputLayout::static_slots(user_prefixed, gid).has_private_slots());

        // Two distinct duplicate-alias blocks get distinct group IDs and distinct physical names,
        // while another block with the exact same duplicate-alias schema reuses its interned group.
        let (dups1, gid1) = allocate_slots(vec!["x".into(), "x".into()], &mut alloc);
        let (dups2, gid2) = allocate_slots(vec!["z".into(), "z".into()], &mut alloc);
        let (dups1_again, gid1_again) = allocate_slots(vec!["x".into(), "x".into()], &mut alloc);
        assert_ne!(gid1, gid2);
        assert_eq!(gid1, SlotGroupId::new(1));
        assert_eq!(gid2, SlotGroupId::new(2));
        assert_eq!(gid1_again, gid1);
        assert_eq!(dups1_again, dups1);
        assert_eq!(dups1[0].physical_name, "__logq_setop_slot_g1_0");
        assert_eq!(dups1[1].physical_name, "__logq_setop_slot_g1_1");
        assert_eq!(dups2[0].physical_name, "__logq_setop_slot_g2_0");
        assert_eq!(dups2[1].physical_name, "__logq_setop_slot_g2_1");
        assert!(dups1[0].is_internal() && dups2[0].is_internal());
        assert!(OutputLayout::static_slots(dups1, gid1).has_private_slots());

        // Pre-reserved query identifiers are avoided uniformly across all branches.
        let mut alloc_res = SlotAllocator::default();
        alloc_res.reserved.insert("__logq_setop_slot_g1_0".into());
        let (r1, rg1) = allocate_slots(vec!["a".into(), "a".into()], &mut alloc_res);
        let (r2, rg2) = allocate_slots(vec!["a".into(), "a".into()], &mut alloc_res);
        assert_eq!(rg1, rg2);
        assert_eq!(r1, r2);
        assert!(r1.iter().all(|s| s.physical_name != "__logq_setop_slot_g1_0"));
    }

    #[test]
    fn plan_setop_alignment_is_symmetric_and_handles_empty_wildcard_branch() {
        let star = OutputLayout::dynamic();
        let fixed = OutputLayout::static_slots(id_slots(&["p", "q"]), None);

        // `fixed UNION ALL star` produces Dynamic layout that retains `slots: Some([p, q])`.
        let inner_decision = plan_setop_alignment(&ast::SetOperator::Union, &fixed, &star).unwrap();
        assert_eq!(
            inner_decision.alignment,
            SetOpAlignment::DynamicPositional {
                left_uniform: true,
                right_uniform: false,
                static_left_targets: Some(vec!["p".into(), "q".into()]),
                static_left_slot_group: None,
            }
        );
        assert_eq!(inner_decision.output_layout.certainty, SchemaCertainty::Dynamic);
        assert_eq!(
            inner_decision.output_layout.slots(),
            Some(id_slots(&["p", "q"]).as_slice())
        );

        // `star <op> (fixed UNION ALL star)` uses `DynamicPositional`, symmetric with the reverse.
        for op in [
            ast::SetOperator::Union,
            ast::SetOperator::Intersect,
            ast::SetOperator::Except,
        ] {
            let right_nested = plan_setop_alignment(&op, &star, &inner_decision.output_layout).unwrap();
            assert_eq!(
                right_nested.alignment,
                SetOpAlignment::DynamicPositional {
                    left_uniform: false,
                    right_uniform: false,
                    static_left_targets: None,
                    static_left_slot_group: None,
                }
            );
            let left_nested = plan_setop_alignment(&op, &inner_decision.output_layout, &star).unwrap();
            assert_eq!(
                left_nested.alignment,
                SetOpAlignment::DynamicPositional {
                    left_uniform: false,
                    right_uniform: false,
                    static_left_targets: Some(vec!["p".into(), "q".into()]),
                    static_left_slot_group: None,
                }
            );
        }

        let dyn_dyn = plan_setop_alignment(&ast::SetOperator::Intersect, &star, &star).unwrap();
        assert_eq!(
            dyn_dyn.alignment,
            SetOpAlignment::DynamicPositional {
                left_uniform: false,
                right_uniform: false,
                static_left_targets: None,
                static_left_slot_group: None,
            }
        );
    }

    #[test]
    fn plan_setop_alignment_tracks_distinct_slot_groups_across_chained_branches() {
        let mut alloc = SlotAllocator::default();
        let (x_slots, x_gid) = allocate_slots(vec!["x".into(), "x".into()], &mut alloc);
        let (z_slots, z_gid) = allocate_slots(vec!["z".into(), "z".into()], &mut alloc);

        let first = plan_setop_alignment(
            &ast::SetOperator::Union,
            &OutputLayout::dynamic(),
            &OutputLayout::static_slots(x_slots, x_gid),
        )
        .unwrap();
        assert_eq!(first.right_transform, RightTransform::TagSlotGroup(x_gid.unwrap()));
        assert_eq!(first.output_layout.pending_collapses.len(), 1);
        assert_eq!(first.output_layout.pending_collapses[0].group_id, x_gid.unwrap());

        let second = plan_setop_alignment(
            &ast::SetOperator::Union,
            &first.output_layout,
            &OutputLayout::static_slots(z_slots, z_gid),
        )
        .unwrap();
        assert_eq!(second.right_transform, RightTransform::TagSlotGroup(z_gid.unwrap()));
        assert_eq!(second.output_layout.pending_collapses.len(), 2);
        assert_eq!(second.output_layout.pending_collapses[0].group_id, x_gid.unwrap());
        assert_eq!(second.output_layout.pending_collapses[1].group_id, z_gid.unwrap());
    }

    #[test]
    fn combine_setop_inferred_aligns_matching_arity_and_allows_mixed_width_union() {
        let inferred_left = AlignedPlan {
            node: dummy_leaf(),
            layout: OutputLayout::inferred_slots(id_slots(&["x", "y"])),
        };
        let static_match = AlignedPlan {
            node: dummy_map(&["p", "q"]),
            layout: OutputLayout::static_slots(id_slots(&["p", "q"]), None),
        };
        let matched = combine_setop(ast::SetOperator::Union, true, inferred_left, static_match).unwrap();
        assert_eq!(matched.layout.certainty, SchemaCertainty::Inferred);
        assert_eq!(matched.layout.slots().map(<[_]>::len), Some(2));

        let inferred_left = AlignedPlan {
            node: dummy_leaf(),
            layout: OutputLayout::inferred_slots(id_slots(&["x", "y"])),
        };
        let static_narrow = AlignedPlan {
            node: dummy_map(&["p"]),
            layout: OutputLayout::static_slots(id_slots(&["p"]), None),
        };
        let mixed = combine_setop(ast::SetOperator::Union, true, inferred_left, static_narrow).unwrap();
        assert_eq!(
            mixed.layout,
            OutputLayout {
                arity: ArityConstraint::Flexible,
                output_arity_range: Some((1, 2)),
                ..OutputLayout::dynamic()
            }
        );

        // Mixed-width `Inferred(1) <op> Static(2, dup aliases)` must never finalize right early.
        let mut alloc = SlotAllocator::default();
        let (dup_slots, dup_gid) = allocate_slots(vec!["id".into(), "id".into()], &mut alloc);
        let inferred_one = OutputLayout::inferred_slots(id_slots(&["id"]));
        let static_dup_two = OutputLayout::static_slots(dup_slots, dup_gid);
        let isect = plan_setop_alignment(&ast::SetOperator::Intersect, &inferred_one, &static_dup_two).unwrap();
        assert_eq!(isect.right_transform, RightTransform::None);
        let union = plan_setop_alignment(&ast::SetOperator::Union, &inferred_one, &static_dup_two).unwrap();
        assert_eq!(union.right_transform, RightTransform::TagSlotGroup(dup_gid.unwrap()));
        assert_eq!(union.output_layout.pending_collapses.len(), 1);
    }

    #[test]
    fn bottom_up_strict_arity_is_symmetric_and_isolates_filter_branches() {
        let dynamic = OutputLayout::dynamic();
        let inferred_one = OutputLayout::inferred_slots(id_slots(&["x"]));
        let inferred_two = OutputLayout::inferred_slots(id_slots(&["x", "y"]));
        let strict_two = OutputLayout::static_slots(id_slots(&["x", "y"]), None);
        let strict_one = OutputLayout::static_slots(id_slots(&["x"]), None);
        let strict_three = OutputLayout::static_slots(id_slots(&["a", "b", "c"]), None);

        // Local strict-to-strict mismatch fails regardless of operator.
        for op in [
            ast::SetOperator::Union,
            ast::SetOperator::Intersect,
            ast::SetOperator::Except,
        ] {
            assert!(plan_setop_alignment(&op, &strict_two, &strict_one).is_err());
        }

        // Dynamic `UNION` propagates `right.arity` without setting `slots`, so outer
        // mismatched strict branches are rejected symmetrically on either side.
        let dyn_union_one = plan_setop_alignment(&ast::SetOperator::Union, &dynamic, &strict_one)
            .unwrap()
            .output_layout;
        assert_eq!(dyn_union_one.slots, None);
        assert_eq!(dyn_union_one.arity, ArityConstraint::Strict(1));
        for op in [
            ast::SetOperator::Union,
            ast::SetOperator::Intersect,
            ast::SetOperator::Except,
        ] {
            assert!(plan_setop_alignment(&op, &dyn_union_one, &strict_two).is_err());
            assert!(plan_setop_alignment(&op, &strict_two, &dyn_union_one).is_err());
            assert!(plan_setop_alignment(&op, &dyn_union_one, &strict_one).is_ok());
            assert!(plan_setop_alignment(&op, &strict_one, &dyn_union_one).is_ok());
        }

        // Dynamic `INTERSECT`/`EXCEPT` right branch is filter-only: never leaks `Strict` or `Flexible`.
        for op in [ast::SetOperator::Intersect, ast::SetOperator::Except] {
            let filtered = plan_setop_alignment(&op, &dynamic, &strict_one).unwrap().output_layout;
            assert_eq!(filtered.arity, ArityConstraint::Unconstrained);
            assert!(plan_setop_alignment(&ast::SetOperator::Union, &strict_two, &filtered).is_ok());
            assert!(plan_setop_alignment(&ast::SetOperator::Union, &filtered, &strict_two).is_ok());

            let filtered_flex = plan_setop_alignment(&op, &dynamic, &inferred_one)
                .unwrap()
                .output_layout;
            assert_eq!(filtered_flex.arity, ArityConstraint::Unconstrained);
            let with_one = plan_setop_alignment(&ast::SetOperator::Union, &filtered_flex, &strict_one)
                .unwrap()
                .output_layout;
            assert_eq!(with_one.arity, ArityConstraint::Strict(1));
            assert!(plan_setop_alignment(&ast::SetOperator::Union, &with_one, &strict_two).is_err());
        }

        // Mixed-width and same-width `Inferred` unions yield `Flexible` symmetrically,
        // so `Static(2) <op> (Static(1) UNION ALL Inferred(2))` matches its reversed form.
        for (l, r) in [
            (&strict_one, &inferred_two),
            (&inferred_two, &strict_one),
            (&strict_one, &inferred_one),
            (&inferred_one, &strict_one),
            (&dyn_union_one, &inferred_two),
            (&inferred_two, &dyn_union_one),
        ] {
            let layout = plan_setop_alignment(&ast::SetOperator::Union, l, r)
                .unwrap()
                .output_layout;
            assert_eq!(layout.arity, ArityConstraint::Flexible);
            assert!(plan_setop_alignment(&ast::SetOperator::Intersect, &strict_two, &layout).is_ok());
            assert!(plan_setop_alignment(&ast::SetOperator::Intersect, &layout, &strict_two).is_ok());
        }

        // Dynamic `UNION` arity is independent of parenthesization even when `slots` stays `None`
        // (e.g. `((SELECT * UNION ALL Inferred(1)) UNION ALL Static(1))` vs right-grouped, and
        // `((Inferred(2) UNION ALL Static(1)) UNION ALL Static(1))` vs right-grouped).
        for (a, b, c) in [
            (&dynamic, &inferred_one, &strict_one),
            (&dynamic, &strict_one, &inferred_one),
            (&inferred_one, &dynamic, &strict_one),
            (&inferred_two, &strict_one, &strict_one),
            (&strict_one, &inferred_two, &strict_one),
            (&strict_one, &strict_one, &inferred_two),
        ] {
            let ab = plan_setop_alignment(&ast::SetOperator::Union, a, b)
                .unwrap()
                .output_layout;
            let ab_c = plan_setop_alignment(&ast::SetOperator::Union, &ab, c)
                .unwrap()
                .output_layout;
            let bc = plan_setop_alignment(&ast::SetOperator::Union, b, c)
                .unwrap()
                .output_layout;
            let a_bc = plan_setop_alignment(&ast::SetOperator::Union, a, &bc)
                .unwrap()
                .output_layout;
            assert_eq!(ab_c.arity, ArityConstraint::Flexible);
            assert_eq!(a_bc.arity, ArityConstraint::Flexible);
            assert!(plan_setop_alignment(&ast::SetOperator::Union, &ab_c, &strict_two).is_ok());
            assert!(plan_setop_alignment(&ast::SetOperator::Union, &a_bc, &strict_two).is_ok());
        }

        // Exhaustive semilattice laws over `{Unconstrained, Strict(1), Strict(2), Flexible}`.
        let domain = [
            ArityConstraint::Unconstrained,
            ArityConstraint::Strict(1),
            ArityConstraint::Strict(2),
            ArityConstraint::Flexible,
        ];
        for &x in &domain {
            assert!(x.check_compatible(x).is_ok());
            assert_eq!(x.combine_union(x), x);
            assert_eq!(ArityConstraint::Unconstrained.combine_union(x), x);
            assert_eq!(ArityConstraint::Flexible.combine_union(x), ArityConstraint::Flexible);
            for &y in &domain {
                assert_eq!(x.check_compatible(y).is_ok(), y.check_compatible(x).is_ok());
                if x.check_compatible(y).is_ok() {
                    assert_eq!(x.combine_union(y), y.combine_union(x));
                }
                for &z in &domain {
                    let left_ok = x.check_compatible(y).is_ok() && x.combine_union(y).check_compatible(z).is_ok();
                    let right_ok = y.check_compatible(z).is_ok() && x.check_compatible(y.combine_union(z)).is_ok();
                    if left_ok && right_ok {
                        assert_eq!(x.combine_union(y).combine_union(z), x.combine_union(y.combine_union(z)));
                    }
                }
            }
        }

        // Dynamic UNION Static(3) rejected against Static(2) in either order.
        let dyn_union_three = plan_setop_alignment(&ast::SetOperator::Union, &dynamic, &strict_three)
            .unwrap()
            .output_layout;
        assert!(plan_setop_alignment(&ast::SetOperator::Union, &strict_two, &dyn_union_three).is_err());
        assert!(plan_setop_alignment(&ast::SetOperator::Union, &dyn_union_three, &strict_two).is_err());
    }

    #[test]
    fn combine_setop_rejects_arity_mismatch_even_with_dynamic_sibling() {
        let make_inner = || {
            let left = AlignedPlan {
                node: dummy_leaf(),
                layout: OutputLayout::dynamic(),
            };
            let right = AlignedPlan {
                node: dummy_map(&["a", "b", "c"]),
                layout: OutputLayout::static_slots(id_slots(&["a", "b", "c"]), None),
            };
            combine_setop(ast::SetOperator::Union, true, left, right).unwrap()
        };
        let make_two = || AlignedPlan {
            node: dummy_map(&["x", "y"]),
            layout: OutputLayout::static_slots(id_slots(&["x", "y"]), None),
        };
        for (l, r) in [(make_two(), make_inner()), (make_inner(), make_two())] {
            let err = combine_setop(ast::SetOperator::Union, true, l, r)
                .err()
                .expect("expected arity mismatch error");
            assert!(err.to_string().contains("same number of columns"));
        }
    }

    #[test]
    fn finalize_slots_collapses_duplicate_internal_slots_to_last_occurrence() {
        let mut alloc = SlotAllocator::default();
        let (slots, gid) = allocate_slots(vec!["a".into(), "a".into(), "b".into()], &mut alloc);
        let p0 = slots[0].physical_name.clone();
        let p1 = slots[1].physical_name.clone();
        let (node, schema) = finalize_slots(AlignedPlan {
            node: dummy_map(&[&p0, &p1, "b"]),
            layout: OutputLayout::static_slots(slots, gid),
        });
        assert_eq!(schema, DerivedSchema::Uniform(vec!["a".into(), "b".into()]));
        let types::Node::Map(items, _) = node else {
            panic!("expected finalizing Map");
        };
        assert_eq!(items.len(), 2);
        assert!(matches!(
            &items[0],
            types::Named::Expression(types::Expression::Variable(p), Some(alias))
                if alias == "a" && p.path_segments == [PathSegment::AttrName(p1)]
        ));
        assert!(matches!(
            &items[1],
            types::Named::Expression(types::Expression::Variable(p), Some(alias))
                if alias == "b" && p.path_segments == [PathSegment::AttrName("b".into())]
        ));
    }

    #[test]
    fn pending_collapse_rewriter_resolves_logical_aliases_and_masks_physical_slots() {
        let mut alloc = SlotAllocator::default();
        let (slots, gid) = allocate_slots(vec!["a".into(), "a".into(), "b".into()], &mut alloc);
        let gid = gid.unwrap();
        let p0 = slots[0].physical_name.clone();
        let p1 = slots[1].physical_name.clone();
        let rule = SlotCollapseRule {
            group_id: gid,
            physical_names: slots.iter().map(|s| s.physical_name.clone()).collect(),
            logical_names: slots.iter().map(|s| s.logical_name.clone()).collect(),
        };
        let rewriter = PendingCollapseRewriter::from_rules(&[rule]);

        let a_path = PathExpr::new(vec![PathSegment::AttrName("a".into())]);
        let p0_path = PathExpr::new(vec![PathSegment::AttrName(p0.clone())]);
        let b_path = PathExpr::new(vec![PathSegment::AttrName("b".into())]);
        assert!(rewriter.matches_path(&a_path));
        assert!(rewriter.matches_path(&p0_path));
        assert!(!rewriter.matches_path(&b_path));

        // Logical alias `a` resolves to last-occurrence physical slot `p1` under `SlotGroupIs(gid)`.
        let rewritten_a = rewriter.rewrite_expr(types::Expression::Variable(a_path.clone()));
        assert_eq!(
            rewritten_a,
            types::Expression::Branch(
                vec![(
                    Box::new(types::Formula::SlotGroupIs(gid)),
                    Box::new(types::Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(
                        p1
                    )]))),
                )],
                Some(Box::new(types::Expression::Variable(a_path))),
            )
        );

        // Physical-only slot name `p0` is masked to `Missing` under `SlotGroupIs(gid)` even inside
        // compound expressions (`p0 + 0`), while untagged rows still read user column `p0`.
        let add_expr = types::Expression::Function(
            "plus".into(),
            vec![
                types::Named::Expression(types::Expression::Variable(p0_path.clone()), None),
                types::Named::Expression(types::Expression::Constant(Value::Int(0)), None),
            ],
        );
        let rewritten_p0 = rewriter.rewrite_expr(add_expr);
        assert_eq!(
            rewritten_p0,
            types::Expression::Function(
                "plus".into(),
                vec![
                    types::Named::Expression(
                        types::Expression::Branch(
                            vec![(
                                Box::new(types::Formula::SlotGroupIs(gid)),
                                Box::new(types::Expression::Constant(Value::Missing)),
                            )],
                            Some(Box::new(types::Expression::Variable(p0_path))),
                        ),
                        None,
                    ),
                    types::Named::Expression(types::Expression::Constant(Value::Int(0)), None),
                ],
            )
        );
    }
}
