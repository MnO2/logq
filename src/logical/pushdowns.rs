//! The rules that move a limit or a condition below another operator, as one query runs them.
//!
//! One [`Pushdowns`] plans a whole query: it is passed down to every block, subquery and branch of a
//! set operation, and nothing about it is global, so queries that run side by side cannot change each
//! other's. The shipped program runs every rule and has no way to turn one off. Tests and
//! `examples/optimizer_rules.rs` (feature `bench-internals`) choose the rules with a [`RuleMask`] and
//! read what each of them did.

use super::optimizer::{push_filters_below_joins, push_having_below_groupby, push_limit_into_union_all};
use super::types::Node;
#[cfg(any(test, feature = "bench-internals"))]
pub use control::{Outcome, RuleEvent, RuleMask};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(
    feature = "bench-internals",
    derive(serde::Serialize),
    serde(rename_all = "lowercase")
)]
pub enum Rule {
    /// [`push_limit_into_union_all`]
    Limit,
    /// [`push_having_below_groupby`]
    Having,
    /// [`push_filters_below_joins`]
    Filters,
}

impl Rule {
    #[cfg(any(test, feature = "bench-internals"))]
    const COUNT: usize = 3;

    fn rewrite(self, node: Node) -> Node {
        match self {
            Rule::Limit => push_limit_into_union_all(node),
            Rule::Having => push_having_below_groupby(node),
            Rule::Filters => push_filters_below_joins(node),
        }
    }
}

/// How one query runs the rules.
pub(crate) struct Pushdowns {
    #[cfg(any(test, feature = "bench-internals"))]
    control: Option<control::Control>,
}

impl Pushdowns {
    /// What every query of the program is planned with.
    pub(crate) const ALL_ON: Pushdowns = Pushdowns {
        #[cfg(any(test, feature = "bench-internals"))]
        control: None,
    };

    pub(crate) fn apply(&self, rule: Rule, node: Node) -> Node {
        #[cfg(any(test, feature = "bench-internals"))]
        if let Some(control) = &self.control {
            return control.apply(rule, node);
        }
        rule.rewrite(node)
    }
}

#[cfg(any(test, feature = "bench-internals"))]
mod control {
    use super::{Node, Pushdowns, Rule};
    use crate::logical::optimizer::{extract_conjuncts, rebuild_conjunction};
    use std::cell::RefCell;

    /// Which rules are on, written as three digits: limit, having, filters. `111` is what the program
    /// does, `000` turns off these three and nothing else.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub struct RuleMask([bool; 3]);

    impl RuleMask {
        pub fn all() -> impl Iterator<Item = RuleMask> {
            (0..8).map(|bits| RuleMask([bits & 4 != 0, bits & 2 != 0, bits & 1 != 0]))
        }

        pub fn has(self, rule: Rule) -> bool {
            self.0[rule as usize]
        }
    }

    impl std::str::FromStr for RuleMask {
        type Err = String;

        fn from_str(text: &str) -> Result<Self, String> {
            RuleMask::all()
                .find(|mask| mask.to_string() == text)
                .ok_or_else(|| format!("`{text}` is no rule mask: expected three digits, 0 or 1"))
        }
    }

    impl std::fmt::Display for RuleMask {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            self.0
                .iter()
                .try_for_each(|&on| f.write_str(if on { "1" } else { "0" }))
        }
    }

    /// What one call of a rule did with the plan it was given.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    #[cfg_attr(
        feature = "bench-internals",
        derive(serde::Serialize),
        serde(rename_all = "lowercase")
    )]
    pub enum Outcome {
        /// The mask turns the rule off: it was not called.
        Off,
        /// The plan has no place that the rule looks at.
        Idle,
        /// The plan has such a place, and the rule left the plan as it was.
        Refused,
        Rewrote,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    #[cfg_attr(feature = "bench-internals", derive(serde::Serialize))]
    pub struct RuleEvent {
        /// Which `optimize_plan` of the query, counted from 0. A block is optimized more than once.
        pub pass: usize,
        pub rule: Rule,
        pub outcome: Outcome,
    }

    pub(super) struct Control {
        mask: RuleMask,
        events: RefCell<Vec<RuleEvent>>,
    }

    impl Control {
        pub(super) fn apply(&self, rule: Rule, node: Node) -> Node {
            let (node, outcome) = if self.mask.has(rule) {
                let before = with_plain_conjunctions(node.clone());
                let has_place = has_place(rule, &before);
                let after = rule.rewrite(node);
                let outcome = if with_plain_conjunctions(after.clone()) != before {
                    Outcome::Rewrote
                } else if has_place {
                    Outcome::Refused
                } else {
                    Outcome::Idle
                };
                (after, outcome)
            } else {
                (node, Outcome::Off)
            };
            let mut events = self.events.borrow_mut();
            let pass = events.len() / Rule::COUNT;
            events.push(RuleEvent { pass, rule, outcome });
            node
        }
    }

    /// `node` with the conditions of each filter joined in one way. A rule that looks at a filter and
    /// leaves it joins them anew, which is no rewrite.
    fn with_plain_conjunctions(node: Node) -> Node {
        let node = match node {
            Node::Filter(formula, source) => {
                Node::Filter(Box::new(rebuild_conjunction(extract_conjuncts(*formula))), source)
            }
            other => other,
        };
        node.map_children(with_plain_conjunctions)
    }

    /// Whether the plan has a place that the rule looks at, though it may have to leave it alone: a
    /// limit on a `UNION`, a condition on groups, a condition on joined rows.
    fn has_place(rule: Rule, node: &Node) -> bool {
        let mut found = match (rule, node) {
            (Rule::Limit, Node::Limit(_, source)) => returns_rows_of_union(source),
            (Rule::Having, Node::Filter(_, source)) => matches!(**source, Node::GroupBy(..)),
            (Rule::Filters, Node::Filter(_, source)) => matches!(
                **source,
                Node::HashJoin { .. }
                    | Node::CrossJoin(..)
                    | Node::LeftJoin(..)
                    | Node::RightJoin(..)
                    | Node::FullJoin(..)
            ),
            _ => false,
        };
        node.clone().map_children(|child| {
            found = found || has_place(rule, &child);
            child
        });
        found
    }

    fn returns_rows_of_union(node: &Node) -> bool {
        match node {
            Node::Union(..) => true,
            Node::Offset(_, source)
            | Node::Map(_, source)
            | Node::Alias(_, _, _, source)
            | Node::Filter(_, source)
            | Node::OrderBy(_, _, source)
            | Node::Distinct(source) => returns_rows_of_union(source),
            _ => false,
        }
    }

    impl Pushdowns {
        pub(crate) fn with_mask(mask: RuleMask) -> Self {
            let events = RefCell::default();
            Pushdowns {
                control: Some(Control { mask, events }),
            }
        }

        /// What the rules did, in the order in which they were called.
        pub(crate) fn events(self) -> Vec<RuleEvent> {
            self.control.map_or(Vec::new(), |control| control.events.into_inner())
        }
    }
}
