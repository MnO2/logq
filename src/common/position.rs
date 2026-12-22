//! Where the operations of a query are written.

/// Where the query writes an operation: a call, an operator, a comparison or a subquery. The
/// planner hands it on with the operation, and an error of the operation says it, so that the
/// diagnostic marks what failed and not something like it elsewhere in the query.
///
/// It is no part of what an expression means. All positions are equal, so that `CAST(a AS INT)`
/// in SELECT and in GROUP BY is one expression.
#[derive(Clone, Copy, Debug, Default)]
pub struct Position {
    /// The bytes from the operation to the end of the query, which are what a parser is left
    /// with, or zero if the query does not write the operation.
    to_end: u32,
}

impl Position {
    /// The place of an operation that the query does not write.
    pub(crate) const UNKNOWN: Position = Position { to_end: 0 };

    /// The place where `rest`, the end of a query, starts.
    pub(crate) fn of(rest: &str) -> Position {
        Position {
            to_end: u32::try_from(rest.len()).unwrap_or(0),
        }
    }

    pub(crate) fn is_known(self) -> bool {
        self.to_end != 0
    }

    /// The offset in `query`, the text that was parsed.
    pub(crate) fn offset_in(self, query: &str) -> Option<usize> {
        self.is_known()
            .then(|| query.len().checked_sub(self.to_end as usize))
            .flatten()
    }
}

impl PartialEq for Position {
    fn eq(&self, _: &Position) -> bool {
        true
    }
}

impl Eq for Position {}

#[cfg(test)]
mod tests {
    use super::Position;

    #[test]
    fn a_position_is_an_offset_in_its_query() {
        let query = "select abs(ä)";
        for at in [0, 7, query.len() - 1] {
            assert_eq!(Position::of(&query[at..]).offset_in(query), Some(at));
        }
        assert_eq!(Position::UNKNOWN.offset_in(query), None);
        assert_eq!(Position::of("").offset_in(query), None);
        assert_eq!(Position::of("a longer text").offset_in("short"), None);
    }

    /// Expressions are compared to find a selected column among the grouping keys.
    #[test]
    fn positions_do_not_tell_two_expressions_apart() {
        assert_eq!(Position::of("abs(a), abs(a)"), Position::of("abs(a)"));
        assert_eq!(Position::UNKNOWN, Position::of("abs(a)"));
    }
}
