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

//! Environment proxy selection shared by S3 and cluster HTTP clients.

#[cfg(test)]
use tidb_jemalloc as _;

use reqwest::{Proxy, Url};
use std::net::IpAddr;
use url::Host;

/// Go `http.ProxyFromEnvironment` for clients built with system proxies disabled.
/// Match exclusions inside the callback: reqwest's custom proxy does not apply
/// its separate no_proxy list, and its built-in matcher sees no destination port.
pub fn from_environment(
    getenv: impl Fn(&str) -> Option<String>,
) -> Result<Option<Proxy>, &'static str> {
    let Some(selector) = Selector::from_environment(getenv)? else {
        return Ok(None);
    };
    Ok(Some(Proxy::custom(move |url| selector.proxy_for(url).cloned())))
}

/// A client over Go's `http.DefaultTransport`: its dialer timeout and
/// `ProxyFromEnvironment`: `HTTP_PROXY` / `HTTPS_PROXY` (upper case first)
/// minus `NO_PROXY`, never for a loopback host -- and never the operating
/// system's proxy settings, which reqwest would otherwise read. Go's default
/// client has no whole-request timeout.
pub fn default_transport_client_builder() -> Result<reqwest::blocking::ClientBuilder, String> {
    let builder = reqwest::blocking::Client::builder()
        .no_proxy()
        .timeout(None)
        .connect_timeout(std::time::Duration::from_secs(30));
    Ok(match from_environment(|key| std::env::var(key).ok()).map_err(str::to_owned)? {
        Some(proxy) => builder.proxy(proxy),
        None => builder,
    })
}

/// Go `http.ProxyFromEnvironment` as a function of the request URL: the
/// proxy for it, or `None` to dial it directly.
pub struct Selector {
    http: Option<Url>,
    https: Option<Url>,
    exclusions: Exclusions,
}

impl Selector {
    /// The environment's proxies (`HTTP_PROXY` / `HTTPS_PROXY`, upper case
    /// first, minus `NO_PROXY`), or `None` when neither is set.
    pub fn from_environment(getenv: impl Fn(&str) -> Option<String>) -> Result<Option<Self>, &'static str> {
        let env = |upper: &str, lower: &str| {
            getenv(upper)
                .filter(|v| !v.is_empty())
                .or_else(|| getenv(lower).filter(|v| !v.is_empty()))
        };
        let http = env("HTTP_PROXY", "http_proxy").map(parse_proxy).transpose()?;
        let https = env("HTTPS_PROXY", "https_proxy").map(parse_proxy).transpose()?;
        if http.is_none() && https.is_none() {
            return Ok(None);
        }
        let exclusions = Exclusions::new(&env("NO_PROXY", "no_proxy").unwrap_or_default());
        Ok(Some(Self { http, https, exclusions }))
    }

    /// The proxy a request to `url` goes through, if any.
    pub fn proxy_for(&self, url: &Url) -> Option<&Url> {
        let proxy = match url.scheme() {
            "http" => self.http.as_ref()?,
            "https" => self.https.as_ref()?,
            _ => return None,
        };
        (!self.exclusions.matches(url)).then_some(proxy)
    }
}

fn parse_proxy(raw: String) -> Result<Url, &'static str> {
    let parsed = if raw.contains("://") {
        Url::parse(&raw)
    } else {
        Url::parse(&format!("http://{raw}"))
    };
    parsed
        .ok()
        .filter(|url| url.has_host() && matches!(url.scheme(), "http" | "https"))
        .ok_or("invalid proxy URL")
}

struct Exclusions(Vec<Rule>);

enum Rule {
    All,
    Network(ipnet::IpNet),
    Address(IpAddr, Option<u16>),
    Domain {
        suffix: String,
        match_root: bool,
        port: Option<u16>,
    },
}

impl Exclusions {
    fn new(list: &str) -> Self {
        Self(
            list.split(',')
                .filter_map(|entry| {
                    let entry = entry.trim();
                    if entry == "*" {
                        return Some(Rule::All);
                    }
                    if let Ok(network) = entry.parse() {
                        return Some(Rule::Network(network));
                    }
                    let (host, port) = match tidb_go_net::split_host_port(entry) {
                        Some((host, port)) if !port.is_empty() => (host, Some(port.parse().ok()?)),
                        Some((host, _)) => (host, None),
                        None => (entry, None),
                    };
                    if let Ok(ip) = host.parse::<IpAddr>() {
                        return Some(Rule::Address(ip.to_canonical(), port));
                    }
                    // A leading dot (or *.) excludes subdomains only. A bare name
                    // also excludes the domain itself, as in Go's domainMatch.
                    let suffix = host.strip_prefix("*.").or_else(|| host.strip_prefix('.'));
                    let Host::Domain(name) = Host::parse(suffix.unwrap_or(host)).ok()? else {
                        return None;
                    };
                    Some(Rule::Domain {
                        suffix: name,
                        match_root: suffix.is_none(),
                        port,
                    })
                })
                .collect(),
        )
    }

    fn matches(&self, url: &Url) -> bool {
        let ip = match url.host() {
            Some(Host::Ipv4(ip)) => Some(IpAddr::V4(ip)),
            Some(Host::Ipv6(ip)) => Some(IpAddr::V6(ip).to_canonical()),
            Some(Host::Domain("localhost")) | None => return true,
            Some(Host::Domain(_)) => None,
        };
        if ip.is_some_and(|addr| addr.is_loopback()) {
            return true;
        }
        let port_matches =
            |port: &Option<u16>| port.is_none() || *port == url.port_or_known_default();
        self.0.iter().any(|rule| match rule {
            Rule::All => true,
            Rule::Network(net) => ip.is_some_and(|addr| net.contains(&addr)),
            Rule::Address(addr, port) => ip == Some(*addr) && port_matches(port),
            Rule::Domain {
                suffix,
                match_root,
                port,
            } => {
                port_matches(port)
                    && url.domain().is_some_and(|host| {
                        (*match_root && host == suffix)
                            || host
                                .strip_suffix(suffix.as_str())
                                .is_some_and(|prefix| prefix.ends_with('.'))
                    })
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_proxy_matches_hosts_and_effective_ports() {
        for (list, url, expected) in [
            ("*", "http://10.0.0.1:2379/", true),
            ("other, *", "https://[2001:db8::1]/", true),
            ("PD.internal:2379", "http://pd.internal:2379/", true),
            ("pd.internal:2379", "http://pd.internal:2380/", false),
            ("pd.internal:443", "https://a.pd.internal/", true),
            ("pd.internal:443", "https://notpd.internal/", false),
            (".internal", "https://internal/", false),
            ("*.internal", "https://pd.internal/", true),
            ("10.0.0.1:80", "http://10.0.0.1/", true),
            ("10.0.0.1:80", "https://10.0.0.1/", false),
            ("[2001:db8::1]:443", "https://[2001:db8::1]/", true),
            ("10.0.0.0/8", "http://10.1.2.3/", true),
            ("2001:db8::/32", "http://[2001:db8::2]/", true),
            ("", "http://127.0.0.2/", true),
            ("", "http://[::1]/", true),
            ("", "http://localhost/", true),
            ("", "http://other.localhost/", false),
        ] {
            assert_eq!(
                Exclusions::new(list).matches(&Url::parse(url).unwrap()),
                expected,
                "{list} {url}"
            );
        }
    }
}
