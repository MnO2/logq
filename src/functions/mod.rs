//! The scalar function library and its registry.

pub mod arithmetic;
pub mod array;
pub mod bitwise;
pub mod datetime;
pub mod host;
pub mod json;
pub mod map;
pub mod regexp;
pub mod registry;
pub mod string;
pub mod type_conversion;
pub mod url;

pub use registry::{Arity, FunctionDef, FunctionRegistry, NullHandling, RegistryError, Volatility};

pub fn register_all() -> Result<FunctionRegistry, RegistryError> {
    let mut registry = FunctionRegistry::new();
    registry.with_default_volatility(Volatility::Immutable, |registry| {
        arithmetic::register(registry)?;
        array::register(registry)?;
        bitwise::register(registry)?;
        string::register(registry)?;
        url::register(registry)?;
        host::register(registry)?;
        datetime::register(registry)?;
        regexp::register(registry)?;
        json::register(registry)?;
        map::register(registry)?;
        type_conversion::register(registry)?;
        Ok(())
    })?;
    Ok(registry)
}

#[cfg(test)]
mod timestamp_text_tests;
