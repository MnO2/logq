//! URL functions over HTTP request fields and URL strings: host, port, path, query,
//! query parameter extraction, fragment, segments and path bucketing.

use crate::common::types::{Value, url_of_request_line};
use crate::execution::types::ExpressionError;
use crate::functions::registry::{Arity, FunctionDef, FunctionRegistry, NullHandling, RegistryError};

enum ParsedUrl<'a> {
    Absolute {
        url: url::Url,
        raw: &'a str,
    },
    Relative {
        path: &'a str,
        query: Option<&'a str>,
        fragment: Option<&'a str>,
    },
}

/// Extract an explicit `:port` from the authority of a raw absolute URL string, preserving
/// explicit default ports such as `:80` and `:443` that `url::Url::port()` suppresses.
fn explicit_authority_port(raw: &str) -> Option<u16> {
    let (_, after_scheme) = raw.trim().split_once("://")?;
    let authority_end = after_scheme.find(['/', '?', '#']).unwrap_or(after_scheme.len());
    let authority = &after_scheme[..authority_end];
    let hostport = authority.rsplit_once('@').map_or(authority, |(_, hp)| hp);
    let port_str = if let Some(rest) = hostport.strip_prefix('[') {
        rest.split_once(']')?.1.strip_prefix(':')?
    } else {
        hostport.rsplit_once(':')?.1
    };
    if port_str.is_empty() || !port_str.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    port_str.parse::<u16>().ok()
}

/// Slice the verbatim path of an absolute hierarchical URL without normalizing dot-segments.
fn raw_absolute_path<'a>(url: &'a url::Url, raw: &'a str) -> &'a str {
    if url.cannot_be_a_base() {
        return url.path();
    }
    let Some((_, after_scheme)) = raw.trim().split_once("://") else {
        return url.path();
    };
    let Some(idx) = after_scheme.find(['/', '?', '#']) else {
        return url.path();
    };
    let rest = &after_scheme[idx..];
    let end = rest.find(['?', '#']).unwrap_or(rest.len());
    let raw_path = &rest[..end];
    if raw_path.is_empty() { url.path() } else { raw_path }
}

impl<'a> ParsedUrl<'a> {
    fn path(&self) -> &str {
        match self {
            Self::Absolute { url, raw } => raw_absolute_path(url, raw),
            Self::Relative { path, .. } => path,
        }
    }

    fn query(&self) -> Option<&str> {
        match self {
            Self::Absolute { url, .. } => url.query(),
            Self::Relative { query, .. } => *query,
        }
    }

    fn fragment(&self) -> Option<&str> {
        match self {
            Self::Absolute { url, .. } => url.fragment(),
            Self::Relative { fragment, .. } => *fragment,
        }
    }

    fn path_segments(&self) -> Option<std::str::Split<'_, char>> {
        match self {
            Self::Absolute { url, .. } if url.cannot_be_a_base() => None,
            _ => {
                let path = self.path();
                Some(path.strip_prefix('/').unwrap_or(path).split('/'))
            }
        }
    }
}

/// Parse a full URL or a leading-`/` relative path, or `None` if `raw` is neither. Relative paths are kept verbatim without calling `Url::join` so leading slashes (`//wp-login.php`,
/// `///etc/passwd`) and dot-segments (`/static/../../etc/passwd`) are preserved unchanged.
fn parse_url(raw: &str) -> Option<ParsedUrl<'_>> {
    if raw.starts_with('/') {
        let (before_frag, fragment) = match raw.split_once('#') {
            Some((p, f)) => (p, Some(f)),
            None => (raw, None),
        };
        let (path, query) = match before_frag.split_once('?') {
            Some((p, q)) => (p, Some(q)),
            None => (before_frag, None),
        };
        return Some(ParsedUrl::Relative { path, query, fragment });
    }
    let url = url::Url::parse(raw).ok()?;
    Some(ParsedUrl::Absolute { url, raw })
}

/// The URL of an `HttpRequest` or of text: a URL, or a request line (`request_uri` of S3 logs). It is
/// `None`, and the functions are `NULL`, if there is none in it: what a client sent is no mistake of
/// the query.
fn parse_url_arg(val: &Value) -> Result<Option<ParsedUrl<'_>>, ExpressionError> {
    match val {
        Value::HttpRequest(request) => Ok(parse_url(&request.url_raw)),
        Value::String(text) => Ok(parse_url(text).or_else(|| parse_url(url_of_request_line(text)?))),
        _ => Err(ExpressionError::InvalidArguments),
    }
}

pub fn register(registry: &mut FunctionRegistry) -> Result<(), RegistryError> {
    // url_host: extract hostname from HttpRequest or URL String (stripping IPv6 brackets)
    registry.register(FunctionDef {
        name: "url_host".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match parse_url_arg(&args[0])? {
            Some(ParsedUrl::Absolute { url, .. }) => {
                if let Some(host) = url.host_str() {
                    let unbracketed = host.strip_prefix('[').and_then(|s| s.strip_suffix(']')).unwrap_or(host);
                    Ok(Value::String(unbracketed.into()))
                } else {
                    Ok(Value::Null)
                }
            }
            _ => Ok(Value::Null),
        }),
    })?;

    // url_port: extract explicit port from HttpRequest or URL String (including explicit default ports)
    registry.register(FunctionDef {
        name: "url_port".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| match parse_url_arg(&args[0])? {
            Some(ParsedUrl::Absolute { url, raw }) => match url.port().or_else(|| explicit_authority_port(raw)) {
                Some(port) => Ok(Value::Int(i64::from(port))),
                None => Ok(Value::Null),
            },
            _ => Ok(Value::Null),
        }),
    })?;

    // url_path: extract verbatim URL path from HttpRequest or URL String
    registry.register(FunctionDef {
        name: "url_path".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| {
            let parsed = parse_url_arg(&args[0])?;
            Ok(parsed.map_or(Value::Null, |url| Value::String(url.path().into())))
        }),
    })?;

    // url_fragment: extract fragment from HttpRequest or URL String
    registry.register(FunctionDef {
        name: "url_fragment".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| {
            let parsed = parse_url_arg(&args[0])?;
            match parsed.as_ref().and_then(ParsedUrl::fragment) {
                Some(url_fragment) => Ok(Value::String(url_fragment.into())),
                None => Ok(Value::Null),
            }
        }),
    })?;

    // url_query: extract query string from HttpRequest or URL String
    registry.register(FunctionDef {
        name: "url_query".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| {
            let parsed = parse_url_arg(&args[0])?;
            match parsed.as_ref().and_then(ParsedUrl::query) {
                Some(url_query) => Ok(Value::String(url_query.into())),
                None => Ok(Value::Null),
            }
        }),
    })?;

    // url_extract_parameter: extract first percent-decoded query parameter value by name
    registry.register(FunctionDef {
        name: "url_extract_parameter".to_string(),
        arity: Arity::Exact(2),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| {
            let parsed = parse_url_arg(&args[0])?;
            let Value::String(param) = &args[1] else {
                return Err(ExpressionError::InvalidArguments);
            };
            if let Some(q) = parsed.as_ref().and_then(ParsedUrl::query) {
                for (k, v) in url::form_urlencoded::parse(q.as_bytes()) {
                    if k == param.as_str() {
                        return Ok(Value::String(v.as_ref().into()));
                    }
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
            let parsed = parse_url_arg(&args[0])?;
            let Value::Int(idx) = &args[1] else {
                return Err(ExpressionError::InvalidArguments);
            };
            let Ok(idx) = usize::try_from(*idx) else {
                return Ok(Value::Null);
            };
            if let Some(url_path_segments) = parsed.as_ref().and_then(ParsedUrl::path_segments) {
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
            let parsed = parse_url_arg(&args[0])?;
            let (Value::Int(idx), Value::String(target)) = (&args[1], &args[2]) else {
                return Err(ExpressionError::InvalidArguments);
            };
            let idx_opt = usize::try_from(*idx).ok();
            if let Some(url_path_segments) = parsed.as_ref().and_then(ParsedUrl::path_segments) {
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
            http_method: "GET".into(),
            url_raw: url_str.to_string(),
            http_version: "HTTP/1.1".into(),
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
            r.call("url_host", &[Value::Int(1)]),
            Err(ExpressionError::InvalidArguments)
        );
    }

    #[test]
    fn a_request_line_that_is_text_has_a_url() {
        let r = make_registry();
        let path = |text: &str| r.call("url_path", &[Value::String(text.into())]).unwrap();
        for line in ["GET /a/b?c HTTP/1.1", "GET https://e.com/a/b?c HTTP/2.0"] {
            assert_eq!(path(line), Value::String("/a/b".into()), "{line}");
        }
        for text in ["not a url", "GET /a/b", "GET a/b HTTP/1.1", "say /a/b twice", "-", ""] {
            assert_eq!(path(text), Value::Null, "{text}");
        }
    }
}
