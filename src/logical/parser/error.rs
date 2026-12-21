//! Logical planning error type and `Result` alias.

use crate::functions::registry::RegistryError;

#[derive(thiserror::Error, Debug, Clone, PartialEq, Eq)]
pub enum ParseError {
    #[error("Type Mismatch")]
    TypeMismatch,
    #[error("Not Aggregate Function")]
    NotAggregateFunction,
    #[error("Group By statement but no aggregate function provided")]
    GroupByWithoutAggregateFunction,
    #[error("Group By statement mismatch with the non-aggregate fields")]
    GroupByFieldsMismatch,
    #[error("Invalid Arguments: {0}")]
    InvalidArguments(String),
    #[error("Invalid Arguments: {0}")]
    InvalidHaving(String),
    #[error("Invalid Arguments: {details}")]
    InvalidPercentile { func: String, details: String },
    #[error("Invalid Arguments: duplicate CTE name '{0}'")]
    DuplicateCte(String),
    #[error("Invalid Arguments: query plan size limit exceeded (possible exponential CTE expansion)")]
    PlanSizeLimitExceeded,
    #[error("Invalid Arguments: {0}")]
    InvalidSelectValue(String),
    #[error("Invalid Arguments: {0}")]
    InvalidOrderBy(String),
    #[error("Invalid Arguments: {0}")]
    InvalidGroupBy(String),
    #[error("Invalid Arguments: {0}")]
    InvalidSetOperation(String),
    #[error("Unknown function '{0}'")]
    UnknownFunction(String),
    #[error("Having clause but no Group By clause provided")]
    HavingClauseWithoutGroupBy,
    #[error("Invalid table reference in From Clause")]
    FromClausePathInvalidTableReference,
    #[error("Invalid path in FROM clause: {0}")]
    InvalidFromPath(String),
    #[error("Using 'as' to define an alias is required in From Clause for nested path expr")]
    FromClauseMissingAsForPathExpr,
    #[error("Unknown table '{0}'. Available tables: {1}")]
    UnknownTable(String, String),
    #[error("unknown column `{0}`. Available columns: {1}")]
    UnknownColumn(String, String),
    #[error("SELECT * with GROUP BY is not supported for jsonl or multi-table queries (no fixed schema to expand)")]
    StarGroupByUnsupported,
    #[error("{0}")]
    UnsupportedJoinType(String),
    #[error("scalar subquery must return exactly one column, but its SELECT list has {0}")]
    ScalarSubqueryColumns(usize),
    #[error("ORDER BY `{0}` must name a column of the SELECT DISTINCT list")]
    OrderByNotInDistinct(String),
    #[error("ORDER BY `{0}` needs a GROUP BY key that the SELECT DISTINCT list does not return")]
    OrderByKeyNotInDistinct(String),
    #[error("ORDER BY `{0}` must name an output column or a GROUP BY key of the aggregate query")]
    OrderByNotGrouped(String),
    #[error("HAVING `{0}` must name an output column or a GROUP BY key, or be inside an aggregate")]
    HavingNotGrouped(String),
    #[error("ORDER BY `{0}` must name an output column of the query")]
    OrderByNotInOutput(String),
    #[error("correlated subquery reference `{0}` is not supported")]
    CorrelatedSubquery(String),
}

impl ParseError {
    pub(in crate::logical) fn float_order_position(position: impl std::fmt::Display) -> Self {
        ParseError::InvalidOrderBy(format!("ORDER BY position must be an integer, got {position}"))
    }
}

impl From<RegistryError> for ParseError {
    fn from(e: RegistryError) -> Self {
        match e {
            RegistryError::UnknownFunction(name) => ParseError::UnknownFunction(name),
            RegistryError::ArityMismatch { name, expected, actual } => {
                ParseError::InvalidArguments(format!("{} expects {} argument(s), got {}", name, expected, actual))
            }
            RegistryError::DuplicateFunction(name) => {
                ParseError::InvalidArguments(format!("Duplicate function: {}", name))
            }
        }
    }
}

pub type ParseResult<T> = Result<T, ParseError>;
