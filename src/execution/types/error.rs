//! The errors of plan construction, streams, scalar evaluation and evaluation entry points.

use super::*;
use crate::common;
use crate::execution::datasource::ReaderError;
use std::{io, result};

pub type EvaluateResult<T> = result::Result<T, EvaluateError>;

#[derive(thiserror::Error, PartialEq, Eq, Debug)]
pub enum EvaluateError {
    #[error("{0}")]
    Expression(#[from] ExpressionError),
}

pub(crate) type CreateStreamResult<T> = result::Result<T, CreateStreamError>;

#[derive(thiserror::Error, PartialEq, Eq, Debug)]
pub enum CreateStreamError {
    #[error("Io Error: {0}")]
    Io(String),
    #[error("Reader Error: {0}")]
    Reader(String),
    /// A row error raised while a blocking operator (sort, top-N, grouping) consumed its input
    /// during stream construction; it keeps the original error for the diagnostic.
    #[error("{0}")]
    Stream(Box<StreamError>),
    #[error("query exceeded memory budget (--max-memory)")]
    MemoryBudgetExceeded,
}

impl From<io::Error> for CreateStreamError {
    fn from(error: io::Error) -> CreateStreamError {
        CreateStreamError::Io(error.to_string())
    }
}

impl From<ReaderError> for CreateStreamError {
    fn from(error: ReaderError) -> CreateStreamError {
        match error {
            ReaderError::IoPath(path, err) => CreateStreamError::Io(format!("{}: {err}", path.display())),
            ReaderError::Io(err) => CreateStreamError::Io(err.to_string()),
            other => CreateStreamError::Reader(other.detail()),
        }
    }
}

impl From<StreamError> for CreateStreamError {
    fn from(error: StreamError) -> CreateStreamError {
        match error {
            StreamError::MemoryBudgetExceeded => CreateStreamError::MemoryBudgetExceeded,
            error => CreateStreamError::Stream(Box::new(error)),
        }
    }
}

pub type StreamResult<T> = result::Result<T, StreamError>;

#[derive(thiserror::Error, PartialEq, Eq, Debug)]
pub enum StreamError {
    #[error("{0}")]
    Get(#[from] CreateStreamError),
    #[error("{0}")]
    Evaluate(#[from] EvaluateError),
    #[error("{0}")]
    Expression(#[from] ExpressionError),
    #[error("Reader Error: {0}")]
    Reader(String),
    /// An aggregate's own error, with its kind and message (`Acc.step` in
    /// `lean/Logq/Aggregate.lean` for `InvalidType`).
    #[error("{0}")]
    Aggregate(#[from] AggregateError),
    #[error("query exceeded memory budget (--max-memory)")]
    MemoryBudgetExceeded,
    #[error("{0}")]
    General(String),
}

impl From<ReaderError> for StreamError {
    fn from(error: ReaderError) -> StreamError {
        match error {
            ReaderError::IoPath(path, err) => {
                StreamError::Get(CreateStreamError::Io(format!("{}: {err}", path.display())))
            }
            other => StreamError::Reader(other.detail()),
        }
    }
}

pub type ExpressionResult<T> = result::Result<T, ExpressionError>;

#[derive(thiserror::Error, PartialEq, Eq, Debug)]
pub enum ExpressionError {
    #[error("Key Not Found")]
    KeyNotFound,
    #[error("Invalid Arguments")]
    InvalidArguments,
    #[error("Numeric result exceeds the 64-bit integer range")]
    NumericOverflow,
    #[error("Unknown Function")]
    UnknownFunction,
    #[error("Invalid Star")]
    InvalidStar,
    #[error("Missing Else")]
    MissingElse,
    #[error("Type Mismatch")]
    TypeMismatch,
    #[error("{0}")]
    ParseTimeInterval(#[from] common::types::ParseTimeIntervalError),
    #[error("TimeInterval Not Supported Yet")]
    TimeIntervalNotSupported,
    #[error("Zero TimeInterval")]
    TimeIntervalZero,
    #[error("DatePartUnit Not Supported Yet")]
    DatePartUnitNotSupported,
    #[error("{0}")]
    ParseDatePart(#[from] common::types::ParseDatePartError),
    /// A scalar subquery produced a second row (SQL requires at most one).
    #[error("scalar subquery returned more than one row")]
    SubqueryMultipleRows,
    /// A scalar subquery row (`SELECT *`) had several fields (SQL requires exactly one column).
    #[error("scalar subquery must return exactly one column")]
    SubqueryColumns,
    /// A subquery referenced an enclosing query's alias (`outer.field`) that does not exist
    /// as a field in the subquery's JSONL input.
    #[error("correlated subquery reference `{0}` is not supported")]
    CorrelatedSubquery(String),
}

/// A predicate evaluated as a value (`Expression::Logic`, a CASE condition) keeps its error, as
/// `evalExpr` and `evalBranches` do in `lean/Logq/Query.lean`.
impl From<EvaluateError> for ExpressionError {
    fn from(error: EvaluateError) -> ExpressionError {
        match error {
            EvaluateError::Expression(error) => error,
        }
    }
}
