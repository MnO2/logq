//! URL functions over HTTP request fields and URL strings: host, port, path, query,
//! query parameter extraction, fragment, segments and path bucketing.

use crate::common::types::Value;
use crate::execution::types::ExpressionError;
use crate::functions::registry::{Arity, FunctionDef, FunctionRegistry, NullHandling, RegistryError};

/// Parse a URL from either an `HttpRequest` or a `String` (full URL or leading-`/` relative path).
/// Returns `(parsed_url, has_explicit_origin)` so relative paths return `NULL` for `url_host`/`url_port`.
fn parse_url_arg(val: &Value) -> Result<(url::Url, bool), ExpressionError> {
    let raw = match val {
        Value::HttpRequest(r) => r.url_raw.as_str(),
        Value::String(s) => s.as_str(),
        _ => return Err(ExpressionError::InvalidArguments),
    };
    if let Ok(parsed) = url::Url::parse(raw) {
        return Ok((parsed, true));
    }
    if raw.starts_with('/') {
        let base = url::Url::parse("http://logq.invalid").map_err(|_| ExpressionError::InvalidArguments)?;
        let parsed = base.join(raw).map_err(|_| ExpressionError::InvalidArguments)?;
        return Ok((parsed, false));
    }
    Err(ExpressionError::InvalidArguments)
}

pub fn register(registry: &mut FunctionRegistry) -> Result<(), RegistryError> {
    // url_host: extract hostname from HttpRequest or URL String
    registry.register(FunctionDef {
        name: "url_host".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| {
            let (url, has_origin) = parse_url_arg(&args[0])?;
            if has_origin {
                if let Some(host) = url.host_str() {
                    return Ok(Value::String(host.into()));
                }
            }
            Ok(Value::Null)
        }),
    })?;

    // url_port: extract port from HttpRequest or URL String
    registry.register(FunctionDef {
        name: "url_port".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| {
            let (url, has_origin) = parse_url_arg(&args[0])?;
            if has_origin {
                if let Some(port) = url.port() {
                    return Ok(Value::Int(i64::from(port)));
                }
            }
            Ok(Value::Null)
        }),
    })?;

    // url_path: extract URL path from HttpRequest or URL String
    registry.register(FunctionDef {
        name: "url_path".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| {
            let (url, _) = parse_url_arg(&args[0])?;
            Ok(Value::String(url.path().into()))
        }),
    })?;

    // url_fragment: extract fragment from HttpRequest or URL String
    registry.register(FunctionDef {
        name: "url_fragment".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| {
            let (url, _) = parse_url_arg(&args[0])?;
            if let Some(url_fragment) = url.fragment() {
                Ok(Value::String(url_fragment.into()))
            } else {
                Ok(Value::Null)
            }
        }),
    })?;

    // url_query: extract query string from HttpRequest or URL String
    registry.register(FunctionDef {
        name: "url_query".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| {
            let (url, _) = parse_url_arg(&args[0])?;
            if let Some(url_query) = url.query() {
                Ok(Value::String(url_query.into()))
            } else {
                Ok(Value::Null)
            }
        }),
    })?;

    // url_extract_parameter: extract first percent-decoded query parameter value by name
    registry.register(FunctionDef {
        name: "url_extract_parameter".to_string(),
        arity: Arity::Exact(2),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| {
            let (url, _) = parse_url_arg(&args[0])?;
            let Value::String(param) = &args[1] else {
                return Err(ExpressionError::InvalidArguments);
            };
            for (k, v) in url.query_pairs() {
                if k == param.as_str() {
                    return Ok(Value::String(v.as_ref().into()));
                }
            }
            Ok(Value::Null)
        }),
    })?;

    // url_path_segments: extract path segment at index from HttpRequest or URL String
    registry.register(FunctionDef {
        name: "url_path_segments".to_string(),
        arity: Arity::Exact(2),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| {
            let (url, _) = parse_url_arg(&args[0])?;
            let Value::Int(idx) = &args[1] else {
                return Err(ExpressionError::InvalidArguments);
            };
            let Ok(idx) = usize::try_from(*idx) else {
                return Ok(Value::Null);
            };
            if let Some(url_path_segments) = url.path_segments() {
                for (i, segment) in url_path_segments.enumerate() {
                    if i == idx {
                        return Ok(Value::String(segment.into()));
                    }
                }
                Ok(Value::Null)
            } else {
                Ok(Value::Null)
            }
        }),
    })?;

    // url_path_bucket: replace path segment at index with target string
    registry.register(FunctionDef {
        name: "url_path_bucket".to_string(),
        arity: Arity::Exact(3),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| {
            let (url, _) = parse_url_arg(&args[0])?;
            let (Value::Int(idx), Value::String(target)) = (&args[1], &args[2]) else {
                return Err(ExpressionError::InvalidArguments);
            };
            let idx_opt = usize::try_from(*idx).ok();
            if let Some(url_path_segments) = url.path_segments() {
                let mut res = String::new();
                for (i, segment) in url_path_segments.enumerate() {
                    if idx_opt == Some(i) {
                        res.push('/');
                        res.push_str(target);
                    } else {
                        res.push('/');
                        res.push_str(segment);
                    }
                }
                Ok(Value::String(res.into()))
            } else {
                Ok(Value::Null)
            }
        }),
    })?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::types::{HttpRequest, Value};

    fn make_registry() -> FunctionRegistry {
        let mut r = FunctionRegistry::new();
        register(&mut r).unwrap();
        r
    }

    fn make_request(url_str: &str) -> Value {
        Value::HttpRequest(Box::new(HttpRequest {
            http_method: "GET",
            url_raw: url_str.to_string(),
            http_version: "HTTP/1.1",
        }))
    }

    #[test]
    fn test_url_host() {
        let r = make_registry();
        let req = make_request("http://example.com/path");
        assert_eq!(
            r.call("url_host", &[req]),
            Ok(Value::String("example.com".to_string().into()))
        );
    }

    #[test]
    fn test_url_host_null_missing() {
        let r = make_registry();
        assert_eq!(r.call("url_host", &[Value::Null]), Ok(Value::Null));
        assert_eq!(r.call("url_host", &[Value::Missing]), Ok(Value::Missing));
    }

    #[test]
    fn test_url_port() {
        let r = make_registry();
        let req = make_request("http://example.com:8080/path");
        assert_eq!(r.call("url_port", &[req]), Ok(Value::Int(8080)));
    }

    #[test]
    fn test_url_port_none() {
        let r = make_registry();
        let req = make_request("http://example.com/path");
        assert_eq!(r.call("url_port", &[req]), Ok(Value::Null));
    }

    #[test]
    fn test_url_path() {
        let r = make_registry();
        let req = make_request("http://example.com/foo/bar");
        assert_eq!(
            r.call("url_path", &[req]),
            Ok(Value::String("/foo/bar".to_string().into()))
        );
    }

    #[test]
    fn test_url_fragment() {
        let r = make_registry();
        let req = make_request("http://example.com/path#section1");
        assert_eq!(
            r.call("url_fragment", &[req]),
            Ok(Value::String("section1".to_string().into()))
        );
    }

    #[test]
    fn test_url_fragment_none() {
        let r = make_registry();
        let req = make_request("http://example.com/path");
        assert_eq!(r.call("url_fragment", &[req]), Ok(Value::Null));
    }

    #[test]
    fn test_url_query() {
        let r = make_registry();
        let req = make_request("http://example.com/path?key=value&a=b");
        assert_eq!(
            r.call("url_query", &[req]),
            Ok(Value::String("key=value&a=b".to_string().into()))
        );
    }

    #[test]
    fn test_url_query_none() {
        let r = make_registry();
        let req = make_request("http://example.com/path");
        assert_eq!(r.call("url_query", &[req]), Ok(Value::Null));
    }

    #[test]
    fn test_url_path_segments() {
        let r = make_registry();
        let req = make_request("http://example.com/foo/bar/baz");
        assert_eq!(
            r.call("url_path_segments", &[req.clone(), Value::Int(0)]),
            Ok(Value::String("foo".to_string().into()))
        );
        assert_eq!(
            r.call("url_path_segments", &[req.clone(), Value::Int(1)]),
            Ok(Value::String("bar".to_string().into()))
        );
        assert_eq!(
            r.call("url_path_segments", &[req.clone(), Value::Int(2)]),
            Ok(Value::String("baz".to_string().into()))
        );
        assert_eq!(r.call("url_path_segments", &[req, Value::Int(5)]), Ok(Value::Null));
    }

    #[test]
    fn test_url_path_segments_null_missing() {
        let r = make_registry();
        assert_eq!(
            r.call("url_path_segments", &[Value::Null, Value::Int(0)]),
            Ok(Value::Null)
        );
        assert_eq!(
            r.call("url_path_segments", &[Value::Missing, Value::Int(0)]),
            Ok(Value::Missing)
        );
    }

    #[test]
    fn test_url_path_bucket() {
        let r = make_registry();
        let req = make_request("http://example.com/foo/bar/baz");
        assert_eq!(
            r.call(
                "url_path_bucket",
                &[req, Value::Int(1), Value::String("*".to_string().into())]
            ),
            Ok(Value::String("/foo/*/baz".to_string().into()))
        );
    }

    #[test]
    fn test_url_path_bucket_null_missing() {
        let r = make_registry();
        assert_eq!(
            r.call(
                "url_path_bucket",
                &[Value::Null, Value::Int(0), Value::String("*".to_string().into())]
            ),
            Ok(Value::Null)
        );
        assert_eq!(
            r.call(
                "url_path_bucket",
                &[Value::Missing, Value::Int(0), Value::String("*".to_string().into())]
            ),
            Ok(Value::Missing)
        );
    }

    #[test]
    fn test_url_functions_accept_full_and_relative_strings() {
        let r = make_registry();
        let full = Value::String("https://api.example.com:8443/v1/users/42?page=2&tag=hello%20world#top".into());
        assert_eq!(
            r.call("url_host", std::slice::from_ref(&full)),
            Ok(Value::String("api.example.com".into()))
        );
        assert_eq!(r.call("url_port", std::slice::from_ref(&full)), Ok(Value::Int(8443)));
        assert_eq!(
            r.call("url_path", std::slice::from_ref(&full)),
            Ok(Value::String("/v1/users/42".into()))
        );
        assert_eq!(
            r.call("url_query", std::slice::from_ref(&full)),
            Ok(Value::String("page=2&tag=hello%20world".into()))
        );
        assert_eq!(
            r.call("url_fragment", std::slice::from_ref(&full)),
            Ok(Value::String("top".into()))
        );
        assert_eq!(
            r.call("url_path_segments", &[full.clone(), Value::Int(1)]),
            Ok(Value::String("users".into()))
        );
        assert_eq!(
            r.call(
                "url_path_bucket",
                &[full.clone(), Value::Int(2), Value::String(":id".into())]
            ),
            Ok(Value::String("/v1/users/:id".into()))
        );
        assert_eq!(
            r.call("url_extract_parameter", &[full.clone(), Value::String("page".into())]),
            Ok(Value::String("2".into()))
        );
        assert_eq!(
            r.call("url_extract_parameter", &[full.clone(), Value::String("tag".into())]),
            Ok(Value::String("hello world".into()))
        );
        assert_eq!(
            r.call("url_extract_parameter", &[full, Value::String("missing".into())]),
            Ok(Value::Null)
        );

        let rel = Value::String("/api/v2/orders?limit=50&limit=100#frag".into());
        assert_eq!(r.call("url_host", std::slice::from_ref(&rel)), Ok(Value::Null));
        assert_eq!(r.call("url_port", std::slice::from_ref(&rel)), Ok(Value::Null));
        assert_eq!(
            r.call("url_path", std::slice::from_ref(&rel)),
            Ok(Value::String("/api/v2/orders".into()))
        );
        assert_eq!(
            r.call("url_extract_parameter", &[rel.clone(), Value::String("limit".into())]),
            Ok(Value::String("50".into()))
        );
        assert_eq!(r.call("url_fragment", &[rel]), Ok(Value::String("frag".into())));

        assert_eq!(
            r.call("url_host", &[Value::String("not a url".into())]),
            Err(ExpressionError::InvalidArguments)
        );
    }
}
