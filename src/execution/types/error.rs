//! The errors of plan construction, streams, scalar evaluation and evaluation entry points.

use super::*;
use crate::common;
use crate::common::position::Position;
use crate::execution::datasource::ReaderError;
use std::{fmt, io, result};

pub type EvaluateResult<T> = result::Result<T, EvaluateError>;

#[derive(thiserror::Error, PartialEq, Eq, Debug)]
pub enum EvaluateError {
    #[error("{0}")]
    Expression(#[from] ExpressionError),
}

impl EvaluateError {
    /// [`ExpressionError::at`]
    #[cold]
    pub(crate) fn at(self, position: Position) -> Self {
        let EvaluateError::Expression(error) = self;
        EvaluateError::Expression(error.at(position))
    }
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
    #[error("Type Mismatch")]
    TypeMismatch,
    #[error("{0}")]
    ParseTimeInterval(#[from] common::types::ParseTimeIntervalError),
    #[error("TimeInterval Not Supported Yet")]
    TimeIntervalNotSupported,
    #[error("Zero TimeInterval")]
    TimeIntervalZero,
    #[error("{0}")]
    ParseDatePart(#[from] common::types::ParseDatePartError),
    /// A scalar subquery produced a second row (SQL requires at most one).
    #[error("scalar subquery returned more than one row")]
    SubqueryMultipleRows,
    /// A scalar subquery row (`SELECT *`) had several fields (SQL requires exactly one column).
    #[error("scalar subquery must return exactly one column")]
    SubqueryColumns,
    /// What a function or operator raised, with the call that raised it.
    #[error("{0}")]
    Call(Box<CallError>),
    /// An error with the place in the query of the operation that raised it.
    #[error("{1}")]
    At(Position, Box<ExpressionError>),
}

/// An error of one function or operator call.
#[derive(PartialEq, Eq, Debug)]
pub struct CallError {
    /// The function's registered name, `Plus` for `+` ([`Self::operator`]).
    pub function: String,
    /// The arguments it was called with, written as SQL literals ([`describe_argument`]).
    pub arguments: Vec<String>,
    pub cause: ExpressionError,
}

impl CallError {
    /// How a query writes this call, when it is an operator's.
    pub(crate) fn operator(&self) -> Option<&'static str> {
        Some(match self.function.as_str() {
            "Plus" | "UnaryPlus" => "+",
            "Minus" | "Negate" => "-",
            "Times" => "*",
            "Divide" => "/",
            "Modulo" => "%",
            "Concat" => "||",
            _ => return None,
        })
    }
}

/// An argument as the error shows it: a literal, so that its type can be read off it, and cut
/// short when it is long. The text is the same for a row read by any pipeline.
fn describe_argument(value: &common::types::Value) -> String {
    use common::types::Value;
    const MAX_CHARS: usize = 60;
    let quoted = |text: &str| {
        let mut shown: String = text.chars().take(MAX_CHARS).collect();
        if shown.len() < text.len() {
            shown.push('…');
        }
        format!("'{}'", shown.replace('\'', "''"))
    };
    match value {
        Value::Int(number) => number.to_string(),
        Value::Float(number) => number.to_string(),
        Value::Boolean(value) => value.to_string(),
        Value::String(text) => quoted(text),
        Value::DateTime(instant) => format!("timestamp '{}'", instant.to_utc().to_rfc3339()),
        Value::Host(host) => format!("host {}", quoted(&host.to_string())),
        Value::HttpRequest(request) => format!("http_request {}", quoted(&request.to_string())),
        Value::Null | Value::Missing | Value::Object(_) | Value::Array(_) => value.type_name().to_string(),
    }
}

/// Rejected arguments are shown in their call (`Invalid Arguments: abs('x')`); any other cause
/// says what is wrong by itself.
impl fmt::Display for CallError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.cause != ExpressionError::InvalidArguments {
            return self.cause.fmt(f);
        }
        write!(f, "{}: ", self.cause)?;
        match (self.operator(), self.arguments.as_slice()) {
            (Some(operator), [operand]) => write!(f, "{operator}{operand}"),
            (Some(operator), [left, right]) => write!(f, "{left} {operator} {right}"),
            _ => write!(f, "{}({})", self.function, self.arguments.join(", ")),
        }
    }
}

impl ExpressionError {
    /// This error as raised by a call of `function` with `arguments`. Only a failing query builds it.
    #[cold]
    pub(crate) fn in_call(self, function: &str, arguments: &[common::types::Value]) -> Self {
        ExpressionError::Call(Box::new(CallError {
            function: function.to_string(),
            arguments: arguments.iter().map(describe_argument).collect(),
            cause: self,
        }))
    }

    /// This error as raised by the operation at `position`. The innermost operation raised it:
    /// an error that has a place keeps it.
    #[cold]
    pub(crate) fn at(self, position: Position) -> Self {
        if !position.is_known() || matches!(self, ExpressionError::At(..)) {
            return self;
        }
        ExpressionError::At(position, Box::new(self))
    }

    /// The place of the operation that failed, if the query writes one.
    pub(crate) fn position(&self) -> Position {
        match self {
            ExpressionError::At(position, _) => *position,
            _ => Position::UNKNOWN,
        }
    }

    /// What went wrong, whichever call it happened in.
    pub fn cause(&self) -> &ExpressionError {
        match self {
            ExpressionError::At(_, error) => error.cause(),
            ExpressionError::Call(call) => &call.cause,
            error => error,
        }
    }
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
