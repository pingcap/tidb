// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Go `pkg/objstore/endpoint`: matches cloud storage endpoints for IMPORT
//! INTO and LOAD DATA.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use std::net::IpAddr;

/// Go `s3CompatibleHost`: "S3 clients need explicit endpoints for GCS and OSS.
/// Match the service label at a DNS boundary, including bucket-prefixed hosts.
/// OSS uses `oss-<region>.aliyuncs.com` and `<region>.oss.aliyuncs.com` (dual
/// stack)."
fn is_s3_compatible_host(host: &str) -> bool {
    if host == "storage.googleapis.com" || host.ends_with(".storage.googleapis.com") {
        return true;
    }
    let Some(rest) = host.strip_suffix(".aliyuncs.com") else { return false };
    let label = rest.rsplit('.').next().unwrap_or(rest);
    label == "oss" || label.strip_prefix("oss-").is_some_and(|region| !region.is_empty())
}

/// Go `domainLabel`.
fn is_domain_label(label: &str) -> bool {
    let bytes = label.as_bytes();
    (1..=63).contains(&bytes.len())
        && bytes.iter().all(|byte| byte.is_ascii_alphanumeric() || *byte == b'-')
        && bytes[0] != b'-'
        && bytes[bytes.len() - 1] != b'-'
}

/// Go `validHostname`.
fn valid_hostname(domain: &str) -> bool {
    domain.len() <= 253
        && domain.split('.').all(is_domain_label)
        // The final label cannot be all numeric (in particular, reject IPv4).
        && domain.rsplit('.').next().is_some_and(|last| !last.bytes().all(|byte| byte.is_ascii_digit()))
}

/// Go `Normalize`: "validates every entry, even when `*` already matches all
/// hosts. An empty list adds no hosts to the S3 interoperability exceptions."
/// `None` when an entry is invalid.
#[must_use]
pub fn normalize(value: &str) -> Option<String> {
    if value.is_empty() {
        return Some(String::new());
    }
    let mut patterns = Vec::new();
    for pattern in value.split(',') {
        let pattern = pattern.trim();
        if pattern == "*" {
            patterns.push(pattern.to_owned());
        } else if let Ok(ip) = pattern.parse::<IpAddr>() {
            patterns.push(ip.to_string());
        } else {
            // Exact hosts can be single-label service names. Wildcards need a
            // dotted suffix.
            let (domain, wildcard) = match pattern.strip_prefix("*.") {
                Some(domain) => (domain, true),
                None => (pattern, false),
            };
            if wildcard && !domain.contains('.') || !valid_hostname(domain) {
                return None;
            }
            patterns.push(pattern.to_ascii_lowercase());
        }
    }
    Some(patterns.join(","))
}

/// Go `IsAllowed`: checks an explicit endpoint against the normalized global
/// setting. Only S3 clients can also use GCS and OSS storage hosts by default.
/// `*` matches all valid hosts; `*.example.com` excludes the apex.
#[must_use]
pub fn is_allowed(raw: &[u8], additional: &str, s3_api: bool) -> bool {
    let Ok(url) = tidb_go_url::parse(raw) else { return false };
    if !matches!(url.scheme.as_slice(), b"https" | b"http") || url.user.is_some() {
        return false;
    }
    let Ok(host) = std::str::from_utf8(url.hostname()) else { return false };
    let bracketed = url.host.starts_with(b"[");
    let host = if let Ok(ip) = host.parse::<IpAddr>() {
        if ip.is_ipv6() != bracketed {
            return false;
        }
        ip.to_string()
    } else {
        if bracketed || !valid_hostname(host) {
            return false;
        }
        let host = host.to_ascii_lowercase();
        if s3_api && is_s3_compatible_host(&host) {
            return true;
        }
        host
    };
    additional.split(',').any(|pattern| {
        pattern == "*" || host == pattern || pattern.starts_with("*.") && host.ends_with(&pattern[1..])
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Go `TestCloudStorageAllowedEndpoints`'s values.
    #[test]
    fn normalize_validates_every_entry() {
        for (value, want) in [
            ("", ""),
            ("*", "*"),
            (" DB-TC ", "db-tc"),
            ("db-tc, *.Svc.Cluster.Local", "db-tc,*.svc.cluster.local"),
            ("example.com, * ,foo.example", "example.com,*,foo.example"),
            (
                "Storage.Example.COM, *.Private.Example,127.0.0.1,::1",
                "storage.example.com,*.private.example,127.0.0.1,::1",
            ),
        ] {
            assert_eq!(normalize(value).as_deref(), Some(want), "{value}");
        }
        for value in [
            "**", "*.com", "*.local", "*.db-tc", "*.*.example.com", "*.bad..com", "*.127.0.0.1", "*.example.com:443",
            "-db", "db-", "db_tc", "123", "db-tc:9000", "*.example.com/path", "example.com,", ",example.com",
            "*,bad..example", "https://user:secret-value@example.com", "fe80::1%en0",
        ] {
            assert_eq!(normalize(value), None, "{value}");
        }
    }

    /// Go `IsAllowed`'s conditions on the endpoint itself: `*` allows every
    /// valid host, and nothing else.
    #[test]
    fn a_wildcard_allows_only_valid_hosts() {
        for raw in ["https://a.b", "http://db-tc:9000", "https://127.0.0.1", "https://[::1]:9000/x"] {
            assert!(is_allowed(raw.as_bytes(), "*", false), "{raw}");
            assert!(!is_allowed(raw.as_bytes(), "", true), "{raw}");
        }
        for raw in [
            "file://a.b", "a.b", "", "https://", "https://user@a.b", "https://a_b.c", "https://[fe80::1%25en0]",
            "https://1.2.3", "https://%zz",
        ] {
            assert!(!is_allowed(raw.as_bytes(), "*", true), "{raw}");
        }
        assert!(is_allowed(b"https://X.Example.com", "*.example.com", false));
        assert!(!is_allowed(b"https://example.com", "*.example.com", false));
        assert!(!is_allowed(b"https://notexample.com", "*.example.com", false));
    }
}
