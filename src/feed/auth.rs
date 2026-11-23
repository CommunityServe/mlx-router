//! Constant-time feed auth and `metrics_for_caller` stripping.

use std::net::{IpAddr, SocketAddr};

use http::HeaderMap;
use serde_json::Value;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

/// Return `true` if `addr` represents a loopback address (`127/8`, `::1`, `::ffff:127/8`),
/// stripping optional brackets, zone identifiers, and ports.
pub fn is_loopback_ip(addr: &str) -> bool {
    let mut s = addr.trim();
    if s.is_empty() {
        return false;
    }
    if let Some(rest) = s.strip_prefix('[') {
        if let Some(end) = rest.find(']') {
            s = &rest[..end];
        }
    }
    if let Some((before_zone, _)) = s.split_once('%') {
        s = before_zone;
    }
    let ip: IpAddr = if let Ok(ip) = s.parse::<IpAddr>() {
        ip
    } else if let Ok(sa) = s.parse::<SocketAddr>() {
        sa.ip()
    } else {
        return false;
    };
    match ip {
        IpAddr::V4(v4) => v4.is_loopback(),
        IpAddr::V6(v6) => {
            v6.is_loopback() || v6.to_ipv4_mapped().is_some_and(|v4| v4.is_loopback())
        }
    }
}

/// Constant-time API key check using `subtle::ConstantTimeEq` over SHA-256 digests
/// so mismatched lengths do not early-exit; returns `false` when either value is `None` or empty.
pub fn check_api_key(offered: Option<&str>, expected: Option<&str>) -> bool {
    let (Some(o), Some(e)) = (offered, expected) else {
        return false;
    };
    if o.is_empty() || e.is_empty() {
        return false;
    }
    let ho = Sha256::digest(o.as_bytes());
    let he = Sha256::digest(e.as_bytes());
    bool::from(ho.ct_eq(&he))
}

/// Admit loopback callers, or remote callers presenting `api_key` via `Authorization: Bearer` or `x-api-key`.
/// When no `api_key` is configured, only loopback callers are admitted.
pub fn feed_allowed(client_addr: &str, headers: &HeaderMap, api_key: Option<&str>) -> bool {
    if is_loopback_ip(client_addr) {
        return true;
    }
    let Some(expected) = api_key.filter(|k| !k.is_empty()) else {
        return false;
    };
    let bearer = headers
        .get(http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| {
            let prefix = s.get(..7)?;
            if prefix.eq_ignore_ascii_case("bearer ") {
                Some(s[7..].trim())
            } else {
                None
            }
        });
    let x_api_key = headers
        .get("x-api-key")
        .and_then(|v| v.to_str().ok())
        .map(str::trim);
    check_api_key(bearer, Some(expected)) || check_api_key(x_api_key, Some(expected))
}

/// Strip `recent_requests` from relayed `/metrics.json` payloads when `!allowed`, preserving everything else.
pub fn metrics_for_caller(data: &[u8], allowed: bool) -> Vec<u8> {
    if allowed {
        return data.to_vec();
    }
    let Ok(Value::Object(mut map)) = serde_json::from_slice::<Value>(data) else {
        return data.to_vec();
    };
    if map.remove("recent_requests").is_none() {
        return data.to_vec();
    }
    serde_json::to_vec(&Value::Object(map)).unwrap_or_else(|_| data.to_vec())
}

#[cfg(test)]
mod tests {
    use http::header::{HeaderName, HeaderValue};
    use serde_json::json;

    use super::*;

    fn hdrs(pairs: &[(&str, &str)]) -> HeaderMap {
        let mut map = HeaderMap::new();
        for (k, v) in pairs {
            map.insert(
                HeaderName::from_bytes(k.as_bytes()).unwrap(),
                HeaderValue::from_str(v).unwrap(),
            );
        }
        map
    }

    #[test]
    fn check_api_key_cases() {
        assert!(check_api_key(Some("secret"), Some("secret")));
        assert!(!check_api_key(Some("secret"), Some("wrong")));
        assert!(!check_api_key(Some("secret"), Some("secre")));
        assert!(!check_api_key(Some("secret"), Some("secrets")));
        assert!(!check_api_key(Some(""), Some("secret")));
        assert!(!check_api_key(Some("secret"), Some("")));
        assert!(!check_api_key(None, Some("secret")));
        assert!(!check_api_key(Some("secret"), None));
        assert!(!check_api_key(None, None));
    }

    #[test]
    fn case_10_feed_allowed() {
        let empty = HeaderMap::new();
        assert!(feed_allowed("127.0.0.1", &empty, Some("k3y")));
        assert!(feed_allowed("127.0.1.5", &empty, Some("k3y")));
        assert!(feed_allowed("127.0.0.1:54321", &empty, Some("k3y")));
        assert!(feed_allowed("::1", &empty, Some("k3y")));
        assert!(feed_allowed("[::1]", &empty, Some("k3y")));
        assert!(feed_allowed("[::1]:54321", &empty, Some("k3y")));
        assert!(feed_allowed("::1%lo0", &empty, Some("k3y")));
        assert!(feed_allowed("::ffff:127.0.0.1", &empty, Some("k3y")));
        assert!(feed_allowed("::ffff:127.1.2.3", &empty, Some("k3y")));
        assert!(feed_allowed("127.0.0.1", &empty, Some("")));
        assert!(feed_allowed("127.0.0.1", &empty, None));

        assert!(!feed_allowed("10.0.0.5", &empty, Some("")));
        assert!(!feed_allowed("10.0.0.5", &empty, None));
        assert!(!feed_allowed(
            "10.0.0.5",
            &hdrs(&[("Authorization", "Bearer anything")]),
            Some("")
        ));
        assert!(!feed_allowed(
            "10.0.0.5",
            &hdrs(&[("x-api-key", "anything")]),
            None
        ));
        assert!(!feed_allowed("10.0.0.5", &empty, Some("k3y")));
        assert!(!feed_allowed(
            "10.0.0.5",
            &hdrs(&[("Authorization", "Bearer nope")]),
            Some("k3y")
        ));
        assert!(!feed_allowed(
            "10.0.0.5",
            &hdrs(&[("Authorization", "Basic k3y")]),
            Some("k3y")
        ));
        assert!(!feed_allowed(
            "10.0.0.5",
            &hdrs(&[("x-api-key", "nope")]),
            Some("k3y")
        ));

        assert!(feed_allowed(
            "10.0.0.5",
            &hdrs(&[("Authorization", "Bearer k3y")]),
            Some("k3y")
        ));
        assert!(feed_allowed(
            "10.0.0.5",
            &hdrs(&[("authorization", "bearer k3y")]),
            Some("k3y")
        ));
        assert!(feed_allowed(
            "10.0.0.5",
            &hdrs(&[("x-api-key", "k3y")]),
            Some("k3y")
        ));
        assert!(feed_allowed(
            "10.0.0.5",
            &hdrs(&[("X-Api-Key", "k3y")]),
            Some("k3y")
        ));
    }

    #[test]
    fn case_15_metrics_for_caller() {
        let ring = json!({"counters": {"a": 1}, "recent_requests": [{"prompt_tail": "secret"}]})
            .to_string()
            .into_bytes();
        assert_eq!(metrics_for_caller(&ring, true), ring);
        let stripped = metrics_for_caller(&ring, false);
        let parsed: Value = serde_json::from_slice(&stripped).unwrap();
        assert_eq!(parsed, json!({"counters": {"a": 1}}));
        assert!(!String::from_utf8_lossy(&stripped).contains("secret"));

        assert_eq!(metrics_for_caller(b"not json", false), b"not json");
        assert_eq!(metrics_for_caller(b"[1,2,3]", false), b"[1,2,3]");
        let no_ring = json!({"counters": {"a": 1}}).to_string().into_bytes();
        assert_eq!(metrics_for_caller(&no_ring, false), no_ring);
    }
}
