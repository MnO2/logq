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

pub use registry::{Arity, FunctionDef, FunctionRegistry, NullHandling, RegistryError};

pub fn register_all() -> Result<FunctionRegistry, RegistryError> {
    let mut registry = FunctionRegistry::new();
    arithmetic::register(&mut registry)?;
    array::register(&mut registry)?;
    bitwise::register(&mut registry)?;
    string::register(&mut registry)?;
    url::register(&mut registry)?;
    host::register(&mut registry)?;
    datetime::register(&mut registry)?;
    regexp::register(&mut registry)?;
    json::register(&mut registry)?;
    map::register(&mut registry)?;
    type_conversion::register(&mut registry)?;
    Ok(registry)
}

#[cfg(test)]
mod timestamp_text_tests;
