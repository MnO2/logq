//! The scalar function registry: definitions with arity, NULL handling, and volatility,
//! case-insensitive lookup, and resolved handles for repeated calls. With `NullHandling::Propagate`,
//! any MISSING argument gives MISSING, otherwise any NULL gives NULL. Public registrations default
//! to [`Volatility::Volatile`] so custom UDFs are never silently deduplicated.

use crate::common::types::Value;
use crate::execution::types::{ExpressionError, ExpressionResult};
use std::collections::HashMap;
use std::sync::Arc;

pub type ScalarFunction = dyn Fn(&[Value]) -> ExpressionResult<Value> + Send + Sync;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NullHandling {
    Propagate,
    Custom,
}

/// Whether repeated calls with identical arguments are guaranteed to return the same value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Volatility {
    /// Pure function whose output depends solely on its arguments; safe for the planner to reuse
    /// across identical calls.
    Immutable,
    /// May return different values across calls even with identical arguments (for example
    /// `random()`, `rand()`, `shuffle()`, `now()`, or opaque custom UDFs); never deduplicated.
    #[default]
    Volatile,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Arity {
    Exact(usize),
    Range(usize, usize),
    Variadic(usize),
}

impl Arity {
    fn accepts(&self, count: usize) -> bool {
        match self {
            Self::Exact(n) => count == *n,
            Self::Range(min, max) => count >= *min && count <= *max,
            Self::Variadic(min) => count >= *min,
        }
    }
}

pub struct FunctionDef {
    pub name: String,
    pub arity: Arity,
    pub null_handling: NullHandling,
    pub func: Box<ScalarFunction>,
}

impl FunctionDef {
    /// Apply the NULL policy, then the function.
    fn call(&self, args: &[Value]) -> ExpressionResult<Value> {
        if self.null_handling == NullHandling::Propagate {
            let mut has_null = false;
            for arg in args {
                match arg {
                    Value::Missing => return Ok(Value::Missing),
                    Value::Null => has_null = true,
                    _ => {}
                }
            }
            if has_null {
                return Ok(Value::Null);
            }
        }
        (self.func)(args)
    }

    /// [`Self::call`] as part of a query's expression: its error shows this call.
    fn evaluate(&self, args: &[Value]) -> ExpressionResult<Value> {
        self.call(args).map_err(|error| error.in_call(&self.name, args))
    }
}

/// Own the definition selected from one registry, including its null policy and volatility.
/// No name lookup or registry identity check is needed at execution time.
struct RegisteredFunction {
    definition: FunctionDef,
    kernel: Option<BuiltinKernel>,
    volatility: Volatility,
}

/// A built-in function that has a typed column kernel (`execution::batch_kernels`). The tag is
/// set by the function library's own registration only, never by name, so a function a caller
/// registers as `plus` or `lower` is always called row by row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BuiltinKernel {
    Plus,
    Minus,
    Times,
    Divide,
    Modulo,
    Negate,
    UnaryPlus,
    Lower,
    Upper,
    SplitPart,
    Concat,
    Trim,
    LTrim,
    RTrim,
    Substring,
    CharLength,
    StartsWith,
    EndsWith,
    Position,
    Replace,
    RegexpLike,
    Abs,
    Floor,
    Ceil,
    Round,
    DatePart,
    TimeBucket,
    DateTrunc,
    DateAdd,
    DateDiff,
    Year,
    Month,
    Day,
    Hour,
    Minute,
    Second,
}

pub(crate) struct ResolvedFunction(Arc<RegisteredFunction>);

impl ResolvedFunction {
    /// Evaluate a call of a query's expression; an error shows the call ([`ExpressionError::Call`]).
    pub(crate) fn evaluate(&self, args: &[Value]) -> ExpressionResult<Value> {
        self.0.definition.evaluate(args)
    }

    pub(crate) fn is_builtin_plus(&self) -> bool {
        self.0.kernel == Some(BuiltinKernel::Plus)
    }

    pub(crate) fn is_builtin_times(&self) -> bool {
        self.0.kernel == Some(BuiltinKernel::Times)
    }

    /// The column kernel of this function, when it is the built-in one.
    pub(crate) fn kernel(&self) -> Option<BuiltinKernel> {
        self.0.kernel
    }
}

// Manual Debug impl because closures don't implement Debug
impl std::fmt::Debug for FunctionDef {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FunctionDef")
            .field("name", &self.name)
            .field("arity", &self.arity)
            .field("null_handling", &self.null_handling)
            .field("func", &"<closure>")
            .finish()
    }
}

#[derive(thiserror::Error, Debug, Clone, PartialEq, Eq)]
pub enum RegistryError {
    #[error("Unknown function: {0}")]
    UnknownFunction(String),
    #[error("Function {name} expects {expected} argument(s), got {actual}")]
    ArityMismatch {
        name: String,
        expected: String,
        actual: usize,
    },
    #[error("Duplicate function registration: {0}")]
    DuplicateFunction(String),
}

pub struct FunctionRegistry {
    functions: HashMap<String, Arc<RegisteredFunction>>,
    default_volatility: Volatility,
    has_builtin_now: bool,
}

// Manual Debug impl because FunctionDef contains closures
impl std::fmt::Debug for FunctionRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FunctionRegistry")
            .field("functions", &format!("<{} functions>", self.functions.len()))
            .finish()
    }
}

impl Default for FunctionRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl FunctionRegistry {
    pub fn new() -> Self {
        FunctionRegistry {
            functions: HashMap::with_capacity(150),
            default_volatility: Volatility::Volatile,
            has_builtin_now: false,
        }
    }

    /// Register a scalar function using the registry's default volatility ([`Volatility::Volatile`]
    /// for public callers, so custom UDFs are not deduplicated by the planner). Use
    /// [`Self::register_with_volatility`] to mark a pure custom UDF as [`Volatility::Immutable`].
    pub fn register(&mut self, def: FunctionDef) -> Result<(), RegistryError> {
        self.register_entry(def, None, self.default_volatility)
    }

    /// Register a scalar function with an explicit [`Volatility`].
    pub fn register_with_volatility(&mut self, def: FunctionDef, volatility: Volatility) -> Result<(), RegistryError> {
        self.register_entry(def, None, volatility)
    }

    // Explicitly mark volatile built-in functions inside `register_all()`.
    pub(super) fn register_volatile(&mut self, def: FunctionDef) -> Result<(), RegistryError> {
        self.register_entry(def, None, Volatility::Volatile)
    }

    pub(super) fn register_builtin_now(&mut self, def: FunctionDef) -> Result<(), RegistryError> {
        self.register_volatile(def)?;
        self.has_builtin_now = true;
        Ok(())
    }

    /// Return a registry sharing every entry except the built-in `now()`, which is pinned to `now`
    /// for the duration of one query (while preserving its [`Volatility::Volatile`] classification).
    /// Nested subqueries inherit the pinned clone without re-pinning.
    pub(crate) fn with_pinned_now(self: &Arc<Self>, now: chrono::DateTime<chrono::FixedOffset>) -> Arc<Self> {
        if !self.has_builtin_now {
            return Arc::clone(self);
        }
        let mut functions = self.functions.clone();
        functions.insert(
            "now".to_string(),
            Arc::new(RegisteredFunction {
                definition: FunctionDef {
                    name: "now".to_string(),
                    arity: Arity::Exact(0),
                    null_handling: NullHandling::Propagate,
                    func: Box::new(move |_args| Ok(Value::DateTime(now))),
                },
                kernel: None,
                volatility: Volatility::Volatile,
            }),
        );
        Arc::new(FunctionRegistry {
            functions,
            default_volatility: self.default_volatility,
            has_builtin_now: false,
        })
    }

    // Only the function library's own registration supplies this trusted implementation tag.
    // Every `BuiltinKernel` is pure; volatile built-ins must use `register_volatile`.
    // Public registration is always opaque, including functions named Plus or lower.
    pub(super) fn register_builtin(&mut self, kernel: BuiltinKernel, def: FunctionDef) -> Result<(), RegistryError> {
        self.register_entry(def, Some(kernel), Volatility::Immutable)
    }

    // Temporarily override the default volatility while `register_all()` registers pure built-ins,
    // restoring the previous default (`Volatile`) before returning.
    pub(super) fn with_default_volatility<T>(&mut self, volatility: Volatility, f: impl FnOnce(&mut Self) -> T) -> T {
        let previous = self.default_volatility;
        self.default_volatility = volatility;
        let result = f(self);
        self.default_volatility = previous;
        result
    }

    fn register_entry(
        &mut self,
        def: FunctionDef,
        kernel: Option<BuiltinKernel>,
        volatility: Volatility,
    ) -> Result<(), RegistryError> {
        let key = def.name.to_ascii_lowercase();
        if self.functions.contains_key(&key) {
            return Err(RegistryError::DuplicateFunction(def.name.clone()));
        }
        self.functions.insert(
            key,
            Arc::new(RegisteredFunction {
                definition: def,
                kernel,
                volatility,
            }),
        );
        Ok(())
    }

    /// Return the registered [`Volatility`] of `name`, if known.
    pub fn volatility(&self, name: &str) -> Option<Volatility> {
        self.lookup(name).map(|entry| entry.volatility)
    }

    /// Return the trusted [`BuiltinKernel`] of `name`, if registered as a built-in.
    pub(crate) fn builtin_kernel(&self, name: &str) -> Option<BuiltinKernel> {
        self.lookup(name).and_then(|entry| entry.kernel)
    }

    /// Return `true` iff `name` is registered and marked [`Volatility::Immutable`].
    /// Unknown functions and default-registered custom UDFs return `false`.
    pub fn is_deterministic(&self, name: &str) -> bool {
        self.volatility(name) == Some(Volatility::Immutable)
    }

    pub(crate) fn function_names(&self) -> impl Iterator<Item = &str> {
        self.functions.keys().map(String::as_str)
    }

    pub fn validate(&self, name: &str, arg_count: usize) -> Result<(), RegistryError> {
        let key = name.to_ascii_lowercase();
        let def = self
            .functions
            .get(&key)
            .ok_or_else(|| RegistryError::UnknownFunction(name.to_string()))?;
        let def = &def.definition;

        if !def.arity.accepts(arg_count) {
            let expected = match &def.arity {
                Arity::Exact(n) => n.to_string(),
                Arity::Range(min, max) => format!("{}-{}", min, max),
                Arity::Variadic(min) => format!("at least {}", min),
            };
            return Err(RegistryError::ArityMismatch {
                name: name.to_string(),
                expected,
                actual: arg_count,
            });
        }

        Ok(())
    }

    pub fn call(&self, name: &str, args: &[Value]) -> ExpressionResult<Value> {
        let definition = &self.lookup(name).ok_or(ExpressionError::UnknownFunction)?.definition;
        if !definition.arity.accepts(args.len()) {
            return Err(ExpressionError::InvalidArguments);
        }
        definition.call(args)
    }

    /// [`Self::call`] for a query's expression; an error shows the call ([`ExpressionError::Call`]).
    pub(crate) fn evaluate(&self, name: &str, args: &[Value]) -> ExpressionResult<Value> {
        let definition = &self.lookup(name).ok_or(ExpressionError::UnknownFunction)?.definition;
        if !definition.arity.accepts(args.len()) {
            return Err(ExpressionError::InvalidArguments.in_call(&definition.name, args));
        }
        definition.evaluate(args)
    }

    pub(crate) fn resolve(&self, name: &str) -> Option<ResolvedFunction> {
        self.lookup(name).cloned().map(ResolvedFunction)
    }

    fn lookup(&self, name: &str) -> Option<&Arc<RegisteredFunction>> {
        // Try direct lookup first (name is usually pre-lowercased at plan creation time)
        if let Some(d) = self.functions.get(name) {
            Some(d)
        } else {
            // Fallback to lowercase for backwards compatibility (tests, etc.)
            let key = name.to_ascii_lowercase();
            self.functions.get(&key)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::position::Position;
    use crate::common::types::Value;

    #[test]
    fn resolved_handles_keep_registry_identity_and_null_policy() {
        let registry = |value, null_handling| {
            let mut registry = FunctionRegistry::new();
            registry
                .register(FunctionDef {
                    name: "ADD".into(),
                    arity: Arity::Exact(2),
                    null_handling,
                    func: Box::new(move |_| Ok(Value::Int(value))),
                })
                .unwrap();
            registry
        };
        let first = registry(11, NullHandling::Custom);
        let second = registry(22, NullHandling::Propagate);
        let first_handle = first.resolve("aDd").unwrap();
        let second_handle = second.resolve("ADD").unwrap();
        assert!(first.resolve("unknown").is_none());
        drop(first);
        drop(second);
        assert_eq!(
            first_handle.evaluate(&[Value::Null, Value::Missing]),
            Ok(Value::Int(11))
        );
        assert_eq!(
            second_handle.evaluate(&[Value::Null, Value::Missing]),
            Ok(Value::Missing)
        );
        assert_eq!(second_handle.evaluate(&[Value::Null, Value::Int(1)]), Ok(Value::Null));
        assert_eq!(
            second_handle.evaluate(&[Value::Int(1), Value::Int(2)]),
            Ok(Value::Int(22))
        );
    }
    #[test]
    fn test_register_and_call() {
        let mut registry = FunctionRegistry::new();
        registry
            .register(FunctionDef {
                name: "test_add".to_string(),
                arity: Arity::Exact(2),
                null_handling: NullHandling::Propagate,
                func: Box::new(|args| match (&args[0], &args[1]) {
                    (Value::Int(a), Value::Int(b)) => Ok(Value::Int(a + b)),
                    _ => Err(ExpressionError::InvalidArguments),
                }),
            })
            .unwrap();

        let result = registry.call("test_add", &[Value::Int(1), Value::Int(2)]);
        assert_eq!(result, Ok(Value::Int(3)));
    }

    #[test]
    fn test_case_insensitive_lookup() {
        let mut registry = FunctionRegistry::new();
        registry
            .register(FunctionDef {
                name: "MyFunc".to_string(),
                arity: Arity::Exact(1),
                null_handling: NullHandling::Propagate,
                func: Box::new(|args| Ok(args[0].clone())),
            })
            .unwrap();

        let result = registry.call("MYFUNC", &[Value::Int(1)]);
        assert_eq!(result, Ok(Value::Int(1)));
    }

    #[test]
    fn test_null_propagation_missing_precedence() {
        let mut registry = FunctionRegistry::new();
        registry
            .register(FunctionDef {
                name: "f".to_string(),
                arity: Arity::Exact(2),
                null_handling: NullHandling::Propagate,
                func: Box::new(|_| Ok(Value::Int(99))),
            })
            .unwrap();

        // Missing takes precedence over Null
        assert_eq!(registry.call("f", &[Value::Missing, Value::Null]), Ok(Value::Missing));
        assert_eq!(registry.call("f", &[Value::Null, Value::Missing]), Ok(Value::Missing));
        // Null alone returns Null
        assert_eq!(registry.call("f", &[Value::Null, Value::Int(1)]), Ok(Value::Null));
        // No null/missing -> calls function
        assert_eq!(registry.call("f", &[Value::Int(1), Value::Int(2)]), Ok(Value::Int(99)));
    }

    #[test]
    fn test_custom_null_handling() {
        let mut registry = FunctionRegistry::new();
        registry
            .register(FunctionDef {
                name: "custom".to_string(),
                arity: Arity::Exact(1),
                null_handling: NullHandling::Custom,
                func: Box::new(|args| match &args[0] {
                    Value::Null => Ok(Value::String("was_null".to_string().into())),
                    other => Ok(other.clone()),
                }),
            })
            .unwrap();

        assert_eq!(
            registry.call("custom", &[Value::Null]),
            Ok(Value::String("was_null".to_string().into()))
        );
    }

    #[test]
    fn test_validate_unknown_function() {
        let registry = FunctionRegistry::new();
        assert!(registry.validate("nonexistent", 1).is_err());
    }

    #[test]
    fn test_validate_arity_mismatch() {
        let mut registry = FunctionRegistry::new();
        registry
            .register(FunctionDef {
                name: "f".to_string(),
                arity: Arity::Exact(2),
                null_handling: NullHandling::Propagate,
                func: Box::new(|_| Ok(Value::Null)),
            })
            .unwrap();

        assert!(registry.validate("f", 2).is_ok());
        assert!(registry.validate("f", 3).is_err());
    }

    #[test]
    fn test_validate_variadic_arity() {
        let mut registry = FunctionRegistry::new();
        registry
            .register(FunctionDef {
                name: "f".to_string(),
                arity: Arity::Variadic(1),
                null_handling: NullHandling::Propagate,
                func: Box::new(|_| Ok(Value::Null)),
            })
            .unwrap();

        assert!(registry.validate("f", 0).is_err());
        assert!(registry.validate("f", 1).is_ok());
        assert!(registry.validate("f", 5).is_ok());
    }

    #[test]
    fn test_validate_range_arity() {
        let mut registry = FunctionRegistry::new();
        registry
            .register(FunctionDef {
                name: "f".to_string(),
                arity: Arity::Range(2, 3),
                null_handling: NullHandling::Propagate,
                func: Box::new(|_| Ok(Value::Null)),
            })
            .unwrap();

        assert!(registry.validate("f", 1).is_err());
        assert!(registry.validate("f", 2).is_ok());
        assert!(registry.validate("f", 3).is_ok());
        assert!(registry.validate("f", 4).is_err());
    }

    #[test]
    fn test_duplicate_registration_error() {
        let mut registry = FunctionRegistry::new();
        registry
            .register(FunctionDef {
                name: "f".to_string(),
                arity: Arity::Exact(1),
                null_handling: NullHandling::Propagate,
                func: Box::new(|_| Ok(Value::Null)),
            })
            .unwrap();

        let result = registry.register(FunctionDef {
            name: "f".to_string(),
            arity: Arity::Exact(1),
            null_handling: NullHandling::Propagate,
            func: Box::new(|_| Ok(Value::Null)),
        });
        assert!(result.is_err());
    }

    #[test]
    fn all_registered_functions_are_documented() {
        const INTERNAL_OPERATORS: &[&str] = &[
            "plus",
            "minus",
            "times",
            "divide",
            "modulo",
            "negate",
            "unaryplus",
            "concat",
        ];
        let registry = crate::functions::register_all().expect("register_all");
        let docs_path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("docs/functions.md");
        let Ok(raw_docs) = std::fs::read_to_string(&docs_path) else {
            // Packaged crates exclude `/docs/**`; skip only when running from an unpacked tarball.
            return;
        };
        let docs = raw_docs.to_ascii_lowercase();
        let mut missing: Vec<String> = registry
            .function_names()
            .filter(|name| !INTERNAL_OPERATORS.contains(name))
            .filter(|name| !docs.contains(&format!("`{name}(")))
            .map(ToOwned::to_owned)
            .collect();
        missing.sort();
        assert!(
            missing.is_empty(),
            "registered scalar functions missing from docs/functions.md: {missing:?}"
        );
    }

    #[test]
    fn volatility_defaults_and_builtin_classification() {
        let mut empty = FunctionRegistry::new();
        assert_eq!(empty.volatility("missing"), None);
        assert!(!empty.is_deterministic("missing"));
        empty
            .register(FunctionDef {
                name: "custom_default".into(),
                arity: Arity::Exact(0),
                null_handling: NullHandling::Propagate,
                func: Box::new(|_| Ok(Value::Int(1))),
            })
            .unwrap();
        assert_eq!(empty.volatility("custom_default"), Some(Volatility::Volatile));
        assert!(!empty.is_deterministic("custom_default"));

        let mut registry = crate::functions::register_all().unwrap();
        for name in ["rand", "random", "RANDOM", "shuffle", "now"] {
            assert_eq!(registry.volatility(name), Some(Volatility::Volatile), "{name}");
            assert!(!registry.is_deterministic(name), "{name}");
        }
        for name in ["plus", "abs", "upper", "position", "split_part", "json_array_contains"] {
            assert_eq!(registry.volatility(name), Some(Volatility::Immutable), "{name}");
            assert!(registry.is_deterministic(name), "{name}");
        }
        // `register_all` must restore the default volatility back to `Volatile`.
        registry
            .register(FunctionDef {
                name: "user_opaque".into(),
                arity: Arity::Exact(0),
                null_handling: NullHandling::Propagate,
                func: Box::new(|_| Ok(Value::Int(2))),
            })
            .unwrap();
        registry
            .register_with_volatility(
                FunctionDef {
                    name: "user_pure".into(),
                    arity: Arity::Exact(0),
                    null_handling: NullHandling::Propagate,
                    func: Box::new(|_| Ok(Value::Int(3))),
                },
                Volatility::Immutable,
            )
            .unwrap();
        assert_eq!(registry.volatility("user_opaque"), Some(Volatility::Volatile));
        assert_eq!(registry.volatility("user_pure"), Some(Volatility::Immutable));
    }

    #[test]
    fn with_pinned_now_keeps_timestamp_and_volatility_across_clones() {
        let mut reg = FunctionRegistry::new();
        crate::functions::datetime::register(&mut reg).unwrap();
        let shared = Arc::new(reg);
        let t1 = chrono::DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z").unwrap();
        let t2 = chrono::DateTime::parse_from_rfc3339("2027-01-01T00:00:00Z").unwrap();
        let pinned = shared.with_pinned_now(t1);
        assert_eq!(pinned.volatility("now"), Some(Volatility::Volatile));
        assert_eq!(pinned.call("now", &[]), Ok(Value::DateTime(t1)));
        let repinned = pinned.with_pinned_now(t2);
        assert!(Arc::ptr_eq(&pinned, &repinned));
        assert_eq!(repinned.call("now", &[]), Ok(Value::DateTime(t1)));
        assert_ne!(shared.call("now", &[]), Ok(Value::DateTime(t1)));
    }

    #[test]
    fn simple_case_evaluates_volatile_operand_once() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_clone = Arc::clone(&calls);
        let mut reg = FunctionRegistry::new();
        reg.register(FunctionDef {
            name: "tick".into(),
            arity: Arity::Exact(0),
            null_handling: NullHandling::Propagate,
            func: Box::new(move |_| Ok(Value::Int(calls_clone.fetch_add(1, Ordering::SeqCst) as i64))),
        })
        .unwrap();
        let reg = Arc::new(reg);
        let expr = crate::execution::types::Expression::SimpleCase {
            operand: Box::new(crate::execution::types::Expression::Function(
                "tick".into(),
                vec![],
                Position::UNKNOWN,
            )),
            branches: vec![
                (
                    crate::execution::types::Expression::Constant(Value::Int(10)),
                    crate::execution::types::Expression::Constant(Value::Int(1)),
                ),
                (
                    crate::execution::types::Expression::Constant(Value::Int(0)),
                    crate::execution::types::Expression::Constant(Value::Int(42)),
                ),
            ],
            else_expr: Some(Box::new(crate::execution::types::Expression::Constant(Value::Int(99)))),
        };
        let vars = crate::common::types::Variables::default();
        assert_eq!(expr.expression_value(&vars, &reg), Ok(Value::Int(42)));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}
