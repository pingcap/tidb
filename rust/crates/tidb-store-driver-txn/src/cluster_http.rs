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

//! Go `util.InternalHTTPClient()`: the process's one HTTP client for TiDB's
//! internal requests -- status ports of TiDB, TiKV and TiFlash -- with the
//! cluster TLS settings. PD's HTTP API goes through the store's PD HTTP
//! client instead (Go `store.GetPDHTTPClient()`), driven by
//! [`block_on_pd_http`].

use std::collections::HashMap;
use std::sync::OnceLock;
use tidb_goruntime::sync::Mutex;

/// Go `util.InternalHTTPClient()`: built once (`internalClientInit`) and
/// shared. Go builds it from the global config's cluster security; a process
/// here can hold more than one security configuration (tests), so the one
/// client is kept per configuration.
pub fn internal_http_client(
    security: &tidb_pd_client::ClusterSecurity,
) -> Result<tidb_go_http::Client, String> {
    static CLIENTS: OnceLock<Mutex<HashMap<(String, String, String), tidb_go_http::Client>>> =
        OnceLock::new();
    let key = (
        security.ca_path().to_owned(),
        security.cert_path().to_owned(),
        security.key_path().to_owned(),
    );
    let clients = CLIENTS.get_or_init(Default::default);
    let mut clients = clients
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(client) = clients.get(&key) {
        return Ok(client.clone());
    }
    let client = init_internal_client(security)?;
    clients.insert(key, client.clone());
    Ok(client)
}

/// Go `util.InternalHTTPSchema()`: the scheme [`internal_http_client`]'s
/// requests use.
#[must_use]
pub fn internal_http_schema(security: &tidb_pd_client::ClusterSecurity) -> &'static str {
    if security.is_tls_enabled() {
        "https"
    } else {
        "http"
    }
}

/// Go `config.GetGlobalConfig().Security.ClusterSecurity()`.
#[must_use]
pub fn global_cluster_security() -> tidb_pd_client::ClusterSecurity {
    let config = tidb_config::config_tree::config::get_global_config();
    let security = &config.security;
    tidb_pd_client::ClusterSecurity::new(
        security.cluster_ssl_ca.clone(),
        security.cluster_ssl_cert.clone(),
        security.cluster_ssl_key.clone(),
        security.cluster_verify_cn.clone(),
    )
}

/// A client over Go's `http.DefaultTransport`, whose `Proxy` is
/// `ProxyFromEnvironment`: `HTTP_PROXY` / `HTTPS_PROXY` (upper case first)
/// minus `NO_PROXY`, never for a loopback host -- and never the operating
/// system's proxy settings, which reqwest's `system-proxy` feature (enabled
/// in this build through other crates) would otherwise read.
pub fn default_transport_client_builder() -> Result<reqwest::blocking::ClientBuilder, String> {
    proxy_from_environment(|key| std::env::var(key).ok())
}

/// [`default_transport_client_builder`] over the environment `getenv` reads.
fn proxy_from_environment(
    getenv: impl Fn(&str) -> Option<String>,
) -> Result<reqwest::blocking::ClientBuilder, String> {
    let mut builder = reqwest::blocking::Client::builder().no_proxy();
    if let Some(proxy) = tidb_go_httpproxy::from_environment(getenv).map_err(str::to_owned)? {
        builder = builder.proxy(proxy);
    }
    Ok(builder)
}

/// Go `initInternalClient`: `http.DefaultTransport` without cluster TLS, a
/// bare `http.Transport` (no proxy at all) with it. It is a goroutine
/// client ([`tidb_go_http`]): no tokio runtime of its own.
fn init_internal_client(
    security: &tidb_pd_client::ClusterSecurity,
) -> Result<tidb_go_http::Client, String> {
    internal_client_from(security, |key| std::env::var(key).ok())
}

/// [`init_internal_client`] over the environment `getenv` reads.
fn internal_client_from(
    security: &tidb_pd_client::ClusterSecurity,
    getenv: impl Fn(&str) -> Option<String>,
) -> Result<tidb_go_http::Client, String> {
    let builder = tidb_go_http::ClientBuilder::new().timeout(std::time::Duration::from_secs(5 * 60));
    let builder = if security.is_tls_enabled() {
        with_cluster_tls_go(builder, security)?
    } else {
        builder.proxy_from(getenv)?
    };
    builder.build()
}

/// [`with_cluster_tls`] for a goroutine client ([`tidb_go_http`]).
///
/// # Errors
///
/// A configured file could not be read.
pub fn with_cluster_tls_go(
    builder: tidb_go_http::ClientBuilder,
    security: &tidb_pd_client::ClusterSecurity,
) -> Result<tidb_go_http::ClientBuilder, String> {
    if !security.is_tls_enabled() {
        return Ok(builder);
    }
    let ca = std::fs::read(security.ca_path()).map_err(|error| error.to_string())?;
    let identity = if !security.cert_path().is_empty() && !security.key_path().is_empty() {
        Some((
            std::fs::read(security.cert_path()).map_err(|error| error.to_string())?,
            std::fs::read(security.key_path()).map_err(|error| error.to_string())?,
        ))
    } else {
        None
    };
    Ok(builder.cluster_tls(ca, identity))
}

/// Go `Security.ToTLSConfig` on an HTTP client: the cluster CA as its only
/// roots and, when both are set, the certificate and key as its identity.
/// The builder is unchanged without a cluster CA.
///
/// # Errors
///
/// A file could not be read, or the CA holds no certificate.
pub fn with_cluster_tls(
    mut builder: reqwest::blocking::ClientBuilder,
    security: &tidb_pd_client::ClusterSecurity,
) -> Result<reqwest::blocking::ClientBuilder, String> {
    if security.is_tls_enabled() {
        let ca = std::fs::read(security.ca_path()).map_err(|error| error.to_string())?;
        let roots =
            reqwest::Certificate::from_pem_bundle(&ca).map_err(|error| error.to_string())?;
        if roots.is_empty() {
            return Err("cluster CA contains no certificates".to_owned());
        }
        builder = builder.tls_certs_only(roots);
        if !security.cert_path().is_empty() && !security.key_path().is_empty() {
            let mut identity =
                std::fs::read(security.cert_path()).map_err(|error| error.to_string())?;
            identity.push(b'\n');
            identity.extend(std::fs::read(security.key_path()).map_err(|error| error.to_string())?);
            builder = builder.identity(
                reqwest::Identity::from_pem(&identity).map_err(|error| error.to_string())?,
            );
        }
    }
    Ok(builder)
}

/// Runs one request of the node's PD HTTP client (Go `pdhttp.Client`, which
/// `KVStore.GetPDHTTPClient` hands out) from synchronous code, on the store
/// runtime its connections live on.
pub fn block_on_pd_http<T, F>(request: F) -> Result<T, String>
where
    F: std::future::Future<Output = tikv_client::Result<T>> + Send,
    T: Send,
{
    tidb_kv::driver::tikv_store::block_on_store_runtime(request)?
        .map_err(|error| error.to_string())
}

#[cfg(test)]
mod tests {
    /// Go `ProxyFromEnvironment` never proxies a loopback host, and a
    /// non-loopback request goes to `HTTP_PROXY` (here a listener answering
    /// as the proxy), not to the operating system's proxy.
    #[test]
    fn the_internal_client_proxies_from_the_environment_only() {
        use std::io::{Read, Write};
        let serve = |answer: &'static str| {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let port = listener.local_addr().unwrap().port();
            std::thread::spawn(move || {
                let (mut stream, _) = listener.accept().unwrap();
                let mut request = [0u8; 4096];
                let read = stream.read(&mut request).unwrap();
                let first = String::from_utf8_lossy(&request[..read]).lines().next().unwrap().to_owned();
                let body = format!("{answer} {first}");
                write!(stream, "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len()).unwrap();
            });
            port
        };
        let proxy = serve("proxy");
        let target = serve("direct");
        let proxy_url = format!("http://127.0.0.1:{proxy}");
        let client = super::internal_client_from(&tidb_pd_client::ClusterSecurity::plaintext(), |key| {
            (key == "HTTP_PROXY").then(|| proxy_url.clone())
        })
        .unwrap();
        let direct = client.get(format!("http://127.0.0.1:{target}/status")).send().unwrap().text().unwrap();
        assert_eq!(direct, "direct GET /status HTTP/1.1");
        let proxied = client.get("http://10.255.255.1:20180/config").send().unwrap().text().unwrap();
        assert_eq!(proxied, "proxy GET http://10.255.255.1:20180/config HTTP/1.1");
    }

    #[test]
    fn the_internal_client_honors_no_proxy() {
        use std::io::{Read, Write};
        use std::sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        };
        let proxy_hit = Arc::new(AtomicBool::new(false));
        let hit_clone = Arc::clone(&proxy_hit);
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let proxy_port = listener.local_addr().unwrap().port();
        std::thread::spawn(move || {
            while let Ok((mut stream, _)) = listener.accept() {
                hit_clone.store(true, Ordering::SeqCst);
                let mut buf = [0u8; 4096];
                let _ = stream.read(&mut buf);
                let _ = write!(stream, "HTTP/1.1 200 OK\r\ncontent-length: 5\r\nconnection: close\r\n\r\nproxy");
            }
        });
        let proxy_url = format!("http://127.0.0.1:{proxy_port}");
        let client = super::internal_client_from(&tidb_pd_client::ClusterSecurity::plaintext(), |key| match key {
            "HTTP_PROXY" => Some(proxy_url.clone()),
            "NO_PROXY" => Some(".internal.invalid,pd.example.invalid:2379".to_owned()),
            _ => None,
        })
        .unwrap();
        let _ = client.get("http://pd.example.invalid:2379/status").send();
        assert!(!proxy_hit.load(Ordering::SeqCst), "matching port must bypass HTTP_PROXY");
        let res = client.get("http://pd.internal.invalid:2379/status").send();
        assert!(
            !proxy_hit.load(Ordering::SeqCst),
            "NO_PROXY host unexpectedly routed through HTTP_PROXY (response: {res:?})"
        );
    }
}
