//! Host and IP network functions: `host_name`, `host_port`, `cidr_match`, and `is_private_ip`.

use crate::common::types::Value;
use crate::execution::types::ExpressionError;
use crate::functions::registry::{Arity, FunctionDef, FunctionRegistry, NullHandling, RegistryError};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

fn strip_ipv6_brackets(s: &str) -> &str {
    s.strip_prefix('[').and_then(|rest| rest.strip_suffix(']')).unwrap_or(s)
}

/// Split `host`, `host:port`, `[ipv6]`, `[ipv6]:port`, or a bare `ipv6`, or `None` if `s` is none of
/// them.
fn split_host(s: &str) -> Option<(&str, Option<u16>)> {
    if let Some(rest) = s.strip_prefix('[') {
        let (addr, tail) = rest.split_once(']').filter(|(addr, _)| !addr.is_empty())?;
        if tail.is_empty() {
            return Some((addr, None));
        }
        return Some((addr, Some(tail.strip_prefix(':')?.parse().ok()?)));
    }
    if s.parse::<Ipv6Addr>().is_ok() {
        return Some((s, None));
    }
    match s.rsplit_once(':') {
        Some((host, _)) if host.is_empty() || host.contains(':') => None,
        Some((host, port)) => Some((host, Some(port.parse().ok()?))),
        None => (!s.is_empty()).then_some((s, None)),
    }
}

/// The host and the port of a `Host` or of text, or `None` if the text has none. The functions are
/// `NULL` then: what a log holds is no mistake of the query.
fn parse_host_arg(val: &Value) -> Result<Option<(&str, Option<u16>)>, ExpressionError> {
    match val {
        Value::Host(h) => Ok(Some((strip_ipv6_brackets(h.hostname.as_str()), Some(h.port)))),
        Value::String(s) => Ok(split_host(s)),
        _ => Err(ExpressionError::InvalidArguments),
    }
}

/// The address of a `Host` or of text, with or without a port, or `None` as in [`parse_host_arg`].
fn parse_ip_arg(val: &Value) -> Result<Option<IpAddr>, ExpressionError> {
    if let Value::String(s) = val {
        if let Ok(ip) = s.parse() {
            return Ok(Some(ip));
        }
    }
    Ok(parse_host_arg(val)?.and_then(|(host, _)| host.parse().ok()))
}

fn ipv4_is_private(v4: Ipv4Addr) -> bool {
    let octets = v4.octets();
    let is_cgnat = octets[0] == 100 && (octets[1] & 0b1100_0000) == 64; // 100.64.0.0/10 (RFC 6598)
    v4.is_private() || v4.is_loopback() || v4.is_link_local() || is_cgnat
}

fn ip_is_private(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => ipv4_is_private(v4),
        IpAddr::V6(v6) => {
            if let Some(mapped) = v6.to_ipv4_mapped() {
                return ipv4_is_private(mapped);
            }
            let segs = v6.segments();
            let is_ula = (segs[0] & 0xfe00) == 0xfc00; // fc00::/7
            let is_link_local = (segs[0] & 0xffc0) == 0xfe80; // fe80::/10
            v6.is_loopback() || is_ula || is_link_local
        }
    }
}

fn parse_cidr(cidr: &str) -> Result<(IpAddr, u32), ExpressionError> {
    let (net, prefix) = cidr.split_once('/').ok_or(ExpressionError::InvalidArguments)?;
    let net: IpAddr = net.parse().map_err(|_| ExpressionError::InvalidArguments)?;
    let prefix: u32 = prefix.parse().map_err(|_| ExpressionError::InvalidArguments)?;
    if prefix > if net.is_ipv4() { 32 } else { 128 } {
        return Err(ExpressionError::InvalidArguments);
    }
    Ok((net, prefix))
}

/// Whether `ip` is in the block of `net` with `prefix` bits, as [`parse_cidr`] returns them.
fn cidr_contains(ip: IpAddr, (net, prefix): (IpAddr, u32)) -> bool {
    // A shift by all the bits, for a prefix of 0, leaves nothing to compare.
    match (ip, net) {
        (IpAddr::V4(ip), IpAddr::V4(net)) => {
            (u32::from(ip) ^ u32::from(net)).checked_shr(32 - prefix).unwrap_or(0) == 0
        }
        (IpAddr::V6(ip), IpAddr::V6(net)) => {
            (u128::from(ip) ^ u128::from(net))
                .checked_shr(128 - prefix)
                .unwrap_or(0)
                == 0
        }
        _ => false,
    }
}

pub fn register(registry: &mut FunctionRegistry) -> Result<(), RegistryError> {
    // host_name: extract hostname from Host or String
    registry.register(FunctionDef {
        name: "host_name".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| {
            let host = parse_host_arg(&args[0])?;
            Ok(host.map_or(Value::Null, |(name, _)| Value::String(name.into())))
        }),
    })?;

    // host_port: extract port from Host or String
    registry.register(FunctionDef {
        name: "host_port".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| {
            let port = parse_host_arg(&args[0])?.and_then(|(_, port)| port);
            Ok(port.map_or(Value::Null, |p| Value::Int(i64::from(p))))
        }),
    })?;

    // cidr_match: test whether an IP address (or Host) belongs to an IPv4/IPv6 CIDR block
    registry.register(FunctionDef {
        name: "cidr_match".to_string(),
        arity: Arity::Exact(2),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| {
            let ip = parse_ip_arg(&args[0])?;
            let Value::String(cidr) = &args[1] else {
                return Err(ExpressionError::InvalidArguments);
            };
            // The block is what the query asks for: a bad one is an error, whatever the address is.
            let block = parse_cidr(cidr)?;
            Ok(ip.map_or(Value::Null, |ip| Value::Boolean(cidr_contains(ip, block))))
        }),
    })?;

    // is_private_ip: test whether an IP address (or Host) is private, loopback, link-local, CGNAT, or ULA
    registry.register(FunctionDef {
        name: "is_private_ip".to_string(),
        arity: Arity::Exact(1),
        null_handling: NullHandling::Propagate,
        func: Box::new(|args| {
            let ip = parse_ip_arg(&args[0])?;
            Ok(ip.map_or(Value::Null, |ip| Value::Boolean(ip_is_private(ip))))
        }),
    })?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::types::{Host, Value};

    fn make_registry() -> FunctionRegistry {
        let mut r = FunctionRegistry::new();
        register(&mut r).unwrap();
        r
    }

    fn make_host(hostname: &str, port: u16) -> Value {
        Value::Host(Box::new(Host {
            hostname: hostname.to_string(),
            port,
        }))
    }

    #[test]
    fn test_host_name() {
        let r = make_registry();
        let host = make_host("example.com", 8080);
        assert_eq!(
            r.call("host_name", &[host]),
            Ok(Value::String("example.com".to_string().into()))
        );
    }

    #[test]
    fn test_host_name_null_missing() {
        let r = make_registry();
        assert_eq!(r.call("host_name", &[Value::Null]), Ok(Value::Null));
        assert_eq!(r.call("host_name", &[Value::Missing]), Ok(Value::Missing));
    }

    #[test]
    fn test_host_port() {
        let r = make_registry();
        let host = make_host("example.com", 8080);
        assert_eq!(r.call("host_port", &[host]), Ok(Value::Int(8080)));
    }

    #[test]
    fn test_host_port_null_missing() {
        let r = make_registry();
        assert_eq!(r.call("host_port", &[Value::Null]), Ok(Value::Null));
        assert_eq!(r.call("host_port", &[Value::Missing]), Ok(Value::Missing));
    }

    #[test]
    fn test_host_port_zero() {
        let r = make_registry();
        let host = make_host("localhost", 0);
        assert_eq!(r.call("host_port", &[host]), Ok(Value::Int(0)));
    }

    #[test]
    fn test_host_name_invalid_type() {
        let r = make_registry();
        assert_eq!(
            r.call("host_name", &[Value::Int(42)]),
            Err(ExpressionError::InvalidArguments)
        );
    }

    #[test]
    fn test_host_functions_accept_strings_and_ipv6() {
        let r = make_registry();
        assert_eq!(
            r.call("host_name", &[Value::String("api.example.com:8443".into())]),
            Ok(Value::String("api.example.com".into()))
        );
        assert_eq!(
            r.call("host_port", &[Value::String("api.example.com:8443".into())]),
            Ok(Value::Int(8443))
        );
        assert_eq!(
            r.call("host_name", &[Value::String("api.example.com".into())]),
            Ok(Value::String("api.example.com".into()))
        );
        assert_eq!(
            r.call("host_port", &[Value::String("api.example.com".into())]),
            Ok(Value::Null)
        );
        assert_eq!(
            r.call("host_name", &[Value::String("[2001:db8::1]:443".into())]),
            Ok(Value::String("2001:db8::1".into()))
        );
        assert_eq!(
            r.call("host_port", &[Value::String("[2001:db8::1]:443".into())]),
            Ok(Value::Int(443))
        );
        assert_eq!(
            r.call("host_name", &[Value::String("2001:db8::1".into())]),
            Ok(Value::String("2001:db8::1".into()))
        );
        assert_eq!(
            r.call("host_port", &[Value::String("2001:db8::1".into())]),
            Ok(Value::Null)
        );
        assert_eq!(
            r.call("host_port", &[Value::String("bad:99999".into())]),
            Ok(Value::Null)
        );
    }

    #[test]
    fn test_cidr_match_and_is_private_ip() {
        let r = make_registry();
        assert_eq!(
            r.call(
                "cidr_match",
                &[Value::String("10.1.2.3".into()), Value::String("10.0.0.0/8".into())]
            ),
            Ok(Value::Boolean(true))
        );
        assert_eq!(
            r.call(
                "cidr_match",
                &[Value::String("11.1.2.3".into()), Value::String("10.0.0.0/8".into())]
            ),
            Ok(Value::Boolean(false))
        );
        assert_eq!(
            r.call(
                "cidr_match",
                &[make_host("192.168.1.42", 54321), Value::String("192.168.1.0/24".into())]
            ),
            Ok(Value::Boolean(true))
        );
        assert_eq!(
            r.call(
                "cidr_match",
                &[Value::String("8.8.8.8".into()), Value::String("0.0.0.0/0".into())]
            ),
            Ok(Value::Boolean(true))
        );
        assert_eq!(
            r.call(
                "cidr_match",
                &[
                    Value::String("2001:db8::42".into()),
                    Value::String("2001:db8::/32".into())
                ]
            ),
            Ok(Value::Boolean(true))
        );
        assert_eq!(
            r.call(
                "cidr_match",
                &[Value::String("10.0.0.1".into()), Value::String("2001:db8::/32".into())]
            ),
            Ok(Value::Boolean(false))
        );
        assert_eq!(
            r.call(
                "cidr_match",
                &[Value::String("10.0.0.1".into()), Value::String("10.0.0.0/33".into())]
            ),
            Err(ExpressionError::InvalidArguments)
        );

        for priv_ip in [
            "10.0.0.1",
            "172.16.5.4",
            "192.168.0.1",
            "127.0.0.1",
            "169.254.1.1",
            "100.64.0.1",
            "::1",
            "fc00::1",
            "fe80::1",
            "::ffff:10.0.0.1",
        ] {
            assert_eq!(
                r.call("is_private_ip", &[Value::String(priv_ip.into())]),
                Ok(Value::Boolean(true)),
                "expected {priv_ip} to be private"
            );
        }
        for pub_ip in ["8.8.8.8", "1.1.1.1", "100.128.0.1", "2606:4700:4700::1111"] {
            assert_eq!(
                r.call("is_private_ip", &[Value::String(pub_ip.into())]),
                Ok(Value::Boolean(false)),
                "expected {pub_ip} to be public"
            );
        }
        assert_eq!(
            r.call("is_private_ip", &[make_host("10.2.3.4", 80)]),
            Ok(Value::Boolean(true))
        );
        assert_eq!(r.call("is_private_ip", &[Value::Null]), Ok(Value::Null));
        assert_eq!(r.call("is_private_ip", &[Value::Missing]), Ok(Value::Missing));
    }
}
