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

//! Go's `net/http` client on the goroutine runtime.
//!
//! TiDB's internal HTTP calls (PD's HTTP API, TiFlash and TiKV status ports,
//! Prometheus) go through Go's `http.Client`: HTTP/1.1 connections kept
//! alive per host (`http.Transport`), redirects followed (`http.Client`),
//! the environment's proxy (`ProxyFromEnvironment`), the cluster's TLS. This
//! is that client with the runtime's own sockets ([`proc::TcpStream`]),
//! goroutine timers and a goroutine per connection: no tokio runtime. A call
//! from a goroutine suspends the goroutine; from a plain thread it parks the
//! thread ([`proc::block_on`]).

#[cfg(test)]
use tidb_jemalloc as _;

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http::header::{HeaderMap, HeaderName, HeaderValue};
use http_body_util::{BodyExt, Full};
use hyper::client::conn::http1::SendRequest;
use hyper_util::rt::TokioIo;
use rustls::pki_types::ServerName;
use tidb_go_httpproxy::Selector;
use tidb_goruntime::go_syscall::errno_text;
use tidb_goruntime::proc::{self, TcpStream, WorkerSleep};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio_rustls::TlsConnector;
use url::Url;

pub use http::{header, Method, StatusCode};

/// Go `http.Client`'s redirect limit.
const MAX_REDIRECTS: usize = 10;
/// Go `DefaultTransport.MaxIdleConnsPerHost` (`DefaultMaxIdleConnsPerHost`).
const MAX_IDLE_PER_HOST: usize = 2;
/// Go `DefaultTransport.IdleConnTimeout`.
const IDLE_TIMEOUT: Duration = Duration::from_secs(90);
/// Go `DefaultTransport`'s dialer timeout.
const DIAL_TIMEOUT: Duration = Duration::from_secs(30);
/// Go's default `User-Agent`.
const USER_AGENT: &str = "Go-http-client/1.1";

/// A request failure, rendered as Go's `*url.Error`
/// (`Get "http://host/path": dial tcp host:port: connect: connection refused`).
#[derive(Clone, Debug)]
pub struct Error(String);

impl Error {
    fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }

    fn url(method: &Method, url: &str, cause: impl fmt::Display) -> Self {
        Self(format!("{} \"{}\": {cause}", go_method(method), strip_password(url)))
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Error {}

/// Go `urlErrorOp`: the method in title case.
fn go_method(method: &Method) -> String {
    let name = method.as_str();
    let mut out = String::with_capacity(name.len());
    for (i, c) in name.chars().enumerate() {
        out.push(if i == 0 { c } else { c.to_ascii_lowercase() });
    }
    out
}

/// Go `stripPassword`: the URL with its password shown as `***`.
fn strip_password(url: &str) -> std::borrow::Cow<'_, str> {
    match Url::parse(url) {
        Ok(mut parsed) if parsed.password().is_some() => {
            let _ = parsed.set_password(Some("***"));
            parsed.to_string().into()
        }
        _ => url.into(),
    }
}

/// How a [`Client`] is configured before [`ClientBuilder::build`].
#[derive(Default)]
pub struct ClientBuilder {
    timeout: Option<Duration>,
    no_redirects: bool,
    proxy: Option<Selector>,
    roots: Option<Vec<u8>>,
    identity: Option<(Vec<u8>, Vec<u8>)>,
}

impl ClientBuilder {
    /// A client with no proxy, no timeout and the platform's trust roots.
    pub fn new() -> Self {
        Self::default()
    }

    /// Go `http.Client.Timeout`: the whole call, redirects and body included.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Go `CheckRedirect` returning `ErrUseLastResponse`: a redirect is the
    /// answer, not followed.
    pub fn no_redirects(mut self) -> Self {
        self.no_redirects = true;
        self
    }

    /// Go `DefaultTransport.Proxy` (`ProxyFromEnvironment`), read now.
    pub fn proxy_from_environment(self) -> Result<Self, String> {
        self.proxy_from(|key| std::env::var(key).ok())
    }

    /// [`Self::proxy_from_environment`] over the environment `getenv` reads.
    pub fn proxy_from(mut self, getenv: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        self.proxy = Selector::from_environment(getenv).map_err(str::to_owned)?;
        Ok(self)
    }

    /// Go `Security.ToTLSConfig` on a transport: `ca` (PEM) as the only
    /// roots, and `identity` (certificate and key PEM) as the client's.
    pub fn cluster_tls(mut self, ca: Vec<u8>, identity: Option<(Vec<u8>, Vec<u8>)>) -> Self {
        self.roots = Some(ca);
        self.identity = identity;
        self
    }

    /// [`Self::cluster_tls`] with the PEM files a cluster's security settings
    /// name; without a CA the builder is unchanged (Go's nil `tls.Config`).
    pub fn cluster_tls_files(self, ca: &str, cert: &str, key: &str) -> Result<Self, String> {
        if ca.is_empty() {
            return Ok(self);
        }
        let read = |path: &str| std::fs::read(path).map_err(|error| error.to_string());
        let identity = if cert.is_empty() || key.is_empty() { None } else { Some((read(cert)?, read(key)?)) };
        Ok(self.cluster_tls(read(ca)?, identity))
    }

    /// The client.
    pub fn build(self) -> Result<Client, String> {
        let provider = rustls::crypto::CryptoProvider::get_default()
            .cloned()
            .unwrap_or_else(|| Arc::new(rustls::crypto::ring::default_provider()));
        let builder = rustls::ClientConfig::builder_with_provider(Arc::clone(&provider))
            .with_safe_default_protocol_versions()
            .map_err(|error| error.to_string())?;
        let builder = match &self.roots {
            Some(ca) => {
                let mut roots = rustls::RootCertStore::empty();
                let certs = rustls_pemfile::certs(&mut ca.as_slice())
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|error| error.to_string())?;
                if roots.add_parsable_certificates(certs).0 == 0 {
                    return Err("cluster CA contains no certificates".to_owned());
                }
                builder.with_root_certificates(roots)
            }
            None => {
                let verifier = rustls_platform_verifier::Verifier::new(provider).map_err(|error| error.to_string())?;
                builder.dangerous().with_custom_certificate_verifier(Arc::new(verifier))
            }
        };
        let mut config = match self.identity {
            Some((cert, key)) => {
                let cert = rustls_pemfile::certs(&mut cert.as_slice())
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|error| error.to_string())?;
                let key = rustls_pemfile::private_key(&mut key.as_slice())
                    .map_err(|error| error.to_string())?
                    .ok_or("missing client key")?;
                builder.with_client_auth_cert(cert, key).map_err(|error| error.to_string())?
            }
            None => builder.with_no_client_auth(),
        };
        config.alpn_protocols = vec![b"http/1.1".to_vec()];
        Ok(Client(Arc::new(Inner {
            tls: TlsConnector::from(Arc::new(config)),
            proxy: self.proxy,
            timeout: self.timeout,
            no_redirects: self.no_redirects,
            idle: Mutex::new(HashMap::new()),
        })))
    }
}

/// Go `*http.Client` over its own `http.Transport`. Clones share the
/// connection pool.
#[derive(Clone)]
pub struct Client(Arc<Inner>);

impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Client").finish_non_exhaustive()
    }
}

struct Inner {
    tls: TlsConnector,
    proxy: Option<Selector>,
    timeout: Option<Duration>,
    no_redirects: bool,
    idle: Mutex<HashMap<String, Vec<(SendRequest<Full<Bytes>>, Instant)>>>,
}

impl Client {
    /// Go `http.NewRequest(method, url, nil)`.
    pub fn request(&self, method: Method, url: impl AsRef<str>) -> RequestBuilder {
        RequestBuilder {
            client: self.clone(),
            method,
            url: url.as_ref().to_owned(),
            headers: HeaderMap::new(),
            body: Bytes::new(),
            timeout: None,
            error: None,
        }
    }

    /// Go `http.Get`.
    pub fn get(&self, url: impl AsRef<str>) -> RequestBuilder {
        self.request(Method::GET, url)
    }

    /// A `POST`.
    pub fn post(&self, url: impl AsRef<str>) -> RequestBuilder {
        self.request(Method::POST, url)
    }

    /// A `PUT`.
    pub fn put(&self, url: impl AsRef<str>) -> RequestBuilder {
        self.request(Method::PUT, url)
    }

    /// A `DELETE`.
    pub fn delete(&self, url: impl AsRef<str>) -> RequestBuilder {
        self.request(Method::DELETE, url)
    }

    /// Go `Client.Do`: the response with its whole body, after redirects,
    /// within the request's (else the client's) timeout.
    pub async fn execute(
        &self,
        method: Method,
        url: &str,
        headers: HeaderMap,
        body: Bytes,
        timeout: Option<Duration>,
    ) -> Result<Response, Error> {
        let call = self.follow(method.clone(), url, headers, body);
        match timeout.or(self.0.timeout) {
            None => call.await,
            Some(timeout) => tokio::select! {
                biased;
                result = call => result,
                () = WorkerSleep::new(timeout) => Err(Error::url(
                    &method,
                    url,
                    "context deadline exceeded (Client.Timeout exceeded while awaiting headers)",
                )),
            },
        }
    }

    /// Go `Client.do`'s redirect loop.
    async fn follow(&self, method: Method, url: &str, mut headers: HeaderMap, body: Bytes) -> Result<Response, Error> {
        let mut url = Url::parse(url).map_err(|error| Error::url(&method, url, error))?;
        let (mut method, mut body) = (method, body);
        for _ in 0..=MAX_REDIRECTS {
            let response = self.round_trip(&method, &url, &headers, &body).await?;
            if self.0.no_redirects {
                return Ok(response);
            }
            let status = response.status.as_u16();
            let location = response.headers.get(http::header::LOCATION).and_then(|value| value.to_str().ok());
            let (redirect, location) = match (status, location) {
                (301 | 302 | 303 | 307 | 308, Some(location)) => (status, location.to_owned()),
                _ => return Ok(response),
            };
            let next = url.join(&location).map_err(|error| Error::url(&method, url.as_str(), error))?;
            // Go `redirectBehavior`: 301/302/303 turn a non-GET/HEAD into a
            // bodiless GET; 307/308 keep the method and the body.
            if matches!(redirect, 301..=303) && method != Method::GET && method != Method::HEAD {
                method = Method::GET;
                body = Bytes::new();
                headers.remove(http::header::CONTENT_TYPE);
            }
            // Go `shouldCopyHeaderOnRedirect`: credentials stay with their host.
            if next.host_str() != url.host_str() {
                for name in ["authorization", "www-authenticate", "cookie", "cookie2"] {
                    headers.remove(name);
                }
            }
            url = next;
        }
        Err(Error::url(&method, url.as_str(), "stopped after 10 redirects"))
    }

    /// Go `Transport.RoundTrip`: one request on a pooled or new connection.
    async fn round_trip(&self, method: &Method, url: &Url, headers: &HeaderMap, body: &Bytes) -> Result<Response, Error> {
        let fail = |cause: &dyn fmt::Display| Error::url(method, url.as_str(), cause);
        let host = url.host_str().ok_or_else(|| fail(&"missing host"))?.to_owned();
        let port = url.port_or_known_default().ok_or_else(|| fail(&"missing port"))?;
        let https = match url.scheme() {
            "http" => false,
            "https" => true,
            scheme => return Err(fail(&format!("unsupported protocol scheme \"{scheme}\""))),
        };
        let proxy = self.0.proxy.as_ref().and_then(|selector| selector.proxy_for(url)).cloned();
        let key = format!("{}://{host}:{port}|{}", url.scheme(), proxy.as_ref().map_or("", Url::as_str));
        let build = || -> Result<http::Request<Full<Bytes>>, Error> {
            let request = http::Request::builder().method(method.clone());
            // An HTTP request through a proxy names the whole URL (absolute form).
            let request = if proxy.is_some() && !https {
                let mut target = url.clone();
                let _ = target.set_username("").and_then(|()| target.set_password(None));
                request.uri(target.as_str())
            } else {
                let mut target = url.path().to_owned();
                if let Some(query) = url.query() {
                    target.push('?');
                    target.push_str(query);
                }
                request.uri(target)
            };
            let mut request = request.body(Full::new(body.clone())).map_err(|error| fail(&error))?;
            *request.headers_mut() = headers.clone();
            let authority = match url.port() {
                Some(port) => format!("{host}:{port}"),
                None => host.clone(),
            };
            let request_headers = request.headers_mut();
            request_headers.insert(http::header::HOST, HeaderValue::from_str(&authority).map_err(|error| fail(&error))?);
            if !request_headers.contains_key(http::header::USER_AGENT) {
                request_headers.insert(http::header::USER_AGENT, HeaderValue::from_static(USER_AGENT));
            }
            // Go `send`: the URL's user info unless the caller authorizes.
            if !request_headers.contains_key(http::header::AUTHORIZATION) {
                if let Some(authorization) = basic_authorization(url) {
                    request_headers.insert(http::header::AUTHORIZATION, authorization);
                }
            }
            if let (Some(proxy), false) = (&proxy, https) {
                if let Some(authorization) = basic_authorization(proxy) {
                    request_headers.insert("proxy-authorization", authorization);
                }
            }
            Ok(request)
        };
        let request = build()?;
        // Go `Transport.getConn` takes a kept-alive connection the previous
        // response gave back, waiting for it if its connection goroutine has
        // not yet marked it ready (`queueForIdleConn`); one that closed
        // instead is replaced by a dial.
        let mut idle = self.idle(&key);
        if let Some(sender) = &mut idle {
            if sender.ready().await.is_err() {
                idle = None;
            }
        }
        let response = match idle {
            Some(mut sender) => {
                match sender.send_request(request).await {
                    Ok(response) => (sender, response),
                    // Go `persistConn.shouldRetryRequest`: a kept-alive
                    // connection the server closed while it sat idle gets the
                    // request again on a new one when nothing was sent, or
                    // when the request is replayable and the connection
                    // failed under it (`errServerClosedIdle`, or
                    // `transportReadFromServerError`: a reset the closed
                    // socket answers the write with included).
                    Err(error)
                        if error.is_canceled()
                            || (idempotent(method)
                                && (error.is_closed() || error.is_incomplete_message() || failed_on_the_connection(&error))) =>
                    {
                        let mut sender = self.dial(&host, port, https, proxy.as_ref()).await.map_err(|cause| fail(&cause))?;
                        let response = sender.send_request(build()?).await.map_err(|error| fail(&error))?;
                        (sender, response)
                    }
                    Err(error) => return Err(fail(&error)),
                }
            }
            None => {
                let mut sender = self.dial(&host, port, https, proxy.as_ref()).await.map_err(|cause| fail(&cause))?;
                let response = sender.send_request(request).await.map_err(|error| fail(&error))?;
                (sender, response)
            }
        };
        let (sender, response) = response;
        let (parts, body) = response.into_parts();
        let body = body.collect().await.map_err(|error| fail(&error))?.to_bytes();
        let reusable = !parts
            .headers
            .get(http::header::CONNECTION)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value.eq_ignore_ascii_case("close"));
        if reusable {
            self.put_idle(key, sender);
        }
        Ok(Response {
            url: url.clone(),
            status: parts.status,
            headers: parts.headers,
            body,
        })
    }

    /// A kept-alive connection to `key`, if one is still open and ready.
    fn idle(&self, key: &str) -> Option<SendRequest<Full<Bytes>>> {
        let mut idle = self.0.idle.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let senders = idle.get_mut(key)?;
        while let Some((sender, since)) = senders.pop() {
            // Not yet ready is fine: the previous response's end may still
            // be on its way through the connection's task, which the caller
            // waits for.
            if since.elapsed() < IDLE_TIMEOUT && !sender.is_closed() {
                return Some(sender);
            }
        }
        None
    }

    fn put_idle(&self, key: String, sender: SendRequest<Full<Bytes>>) {
        let mut idle = self.0.idle.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let senders = idle.entry(key).or_default();
        senders.retain(|(sender, since)| since.elapsed() < IDLE_TIMEOUT && !sender.is_closed());
        if senders.len() < MAX_IDLE_PER_HOST {
            senders.push((sender, Instant::now()));
        }
    }

    /// Go `Transport.dialConn`: the TCP connection (to the proxy when there
    /// is one, tunnelled with `CONNECT` for HTTPS), TLS for HTTPS, and the
    /// connection's goroutine.
    async fn dial(&self, host: &str, port: u16, https: bool, proxy: Option<&Url>) -> Result<SendRequest<Full<Bytes>>, String> {
        let (dial_host, dial_port) = match proxy {
            Some(proxy) => (
                proxy.host_str().ok_or("proxy has no host")?.to_owned(),
                proxy.port_or_known_default().ok_or("proxy has no port")?,
            ),
            None => (host.to_owned(), port),
        };
        let mut socket = tokio::select! {
            biased;
            socket = connect(&dial_host, dial_port) => socket?,
            () = WorkerSleep::new(DIAL_TIMEOUT) => return Err(format!("dial tcp {dial_host}:{dial_port}: i/o timeout")),
        };
        if let (Some(proxy), true) = (proxy, https) {
            tunnel(&mut socket, host, port, proxy).await?;
        }
        let stream: Box<dyn Stream> = if https {
            let name = ServerName::try_from(host.trim_matches(['[', ']']).to_owned()).map_err(|error| error.to_string())?;
            Box::new(self.0.tls.connect(name, socket).await.map_err(|error| errno_text(&error))?)
        } else {
            Box::new(socket)
        };
        let (sender, connection) =
            hyper::client::conn::http1::handshake(TokioIo::new(stream)).await.map_err(|error| error.to_string())?;
        proc::spawn_io(async move {
            let _ = connection.await;
        });
        Ok(sender)
    }
}

/// Go `Request.isReplayable`'s idempotent methods.
fn idempotent(method: &Method) -> bool {
    matches!(*method, Method::GET | Method::HEAD | Method::OPTIONS | Method::TRACE)
}

/// The connection's I/O failed under the request (a reset or a broken pipe
/// from a socket the server closed): Go's `transportReadFromServerError`.
fn failed_on_the_connection(error: &hyper::Error) -> bool {
    let mut source = std::error::Error::source(error);
    while let Some(cause) = source {
        if cause.is::<std::io::Error>() {
            return true;
        }
        source = cause.source();
    }
    false
}

/// A connection's byte stream: plain or TLS.
trait Stream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Stream for T {}

/// Go `net.Dial("tcp", host:port)`: each resolved address in turn.
async fn connect(host: &str, port: u16) -> Result<TcpStream, String> {
    let address = format!("{host}:{port}");
    let addrs = proc::lookup_host(host, port)
        .await
        .map_err(|error| format!("dial tcp: lookup {host}: {}", errno_text(&error)))?;
    let mut last = format!("dial tcp {address}: no addresses");
    for addr in addrs {
        match TcpStream::connect(addr).await {
            Ok(socket) => return Ok(socket),
            Err(error) => last = format!("dial tcp {addr}: connect: {}", errno_text(&error)),
        }
    }
    Err(last)
}

/// Go `Transport.dialConn`'s `CONNECT` through an HTTP proxy.
async fn tunnel(socket: &mut TcpStream, host: &str, port: u16, proxy: &Url) -> Result<(), String> {
    let target = format!("{host}:{port}");
    let mut request = format!("CONNECT {target} HTTP/1.1\r\nHost: {target}\r\n");
    if let Some(authorization) = basic_authorization(proxy) {
        request.push_str("Proxy-Authorization: ");
        request.push_str(authorization.to_str().unwrap_or_default());
        request.push_str("\r\n");
    }
    request.push_str("\r\n");
    socket.write_all(request.as_bytes()).await.map_err(|error| errno_text(&error))?;
    let mut head = Vec::new();
    let mut byte = [0u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        if socket.read(&mut byte).await.map_err(|error| errno_text(&error))? == 0 {
            return Err("proxy closed the CONNECT".to_owned());
        }
        head.push(byte[0]);
        if head.len() > 16 << 10 {
            return Err("proxy CONNECT response too long".to_owned());
        }
    }
    let status = String::from_utf8_lossy(&head);
    let line = status.lines().next().unwrap_or_default();
    match line.split_whitespace().nth(1) {
        Some("200") => Ok(()),
        _ => Err(line.split_once(' ').map_or(line, |(_, rest)| rest).to_owned()),
    }
}

/// The `Authorization` (Go `send`) or `Proxy-Authorization` (Go
/// `Transport`) of a URL's user info.
fn basic_authorization(url: &Url) -> Option<HeaderValue> {
    if url.username().is_empty() && url.password().is_none() {
        return None;
    }
    let decoded = |text: &str| percent_encoding::percent_decode_str(text).collect::<Vec<u8>>();
    let credentials = [decoded(url.username()), decoded(url.password().unwrap_or_default())].join(&b':');
    let encoded = tidb_goruntime::go_base64::encode_to_string(&credentials);
    HeaderValue::from_str(&format!("Basic {encoded}")).ok()
}

/// A request being built (Go `http.NewRequest` and its header and body).
pub struct RequestBuilder {
    client: Client,
    method: Method,
    url: String,
    headers: HeaderMap,
    body: Bytes,
    timeout: Option<Duration>,
    error: Option<String>,
}

impl RequestBuilder {
    /// Go `Header.Set`.
    pub fn header<K, V>(mut self, name: K, value: V) -> Self
    where
        K: TryInto<HeaderName>,
        K::Error: fmt::Display,
        V: TryInto<HeaderValue>,
        V::Error: fmt::Display,
    {
        match (name.try_into(), value.try_into()) {
            (Ok(name), Ok(value)) => {
                self.headers.insert(name, value);
            }
            (Err(error), _) => self.error = Some(error.to_string()),
            (_, Err(error)) => self.error = Some(error.to_string()),
        }
        self
    }

    /// Every header in `headers`, set.
    pub fn headers(mut self, headers: HeaderMap) -> Self {
        for (name, value) in &headers {
            self.headers.insert(name.clone(), value.clone());
        }
        self
    }

    /// The request body.
    pub fn body(mut self, body: impl Into<Bytes>) -> Self {
        self.body = body.into();
        self
    }

    /// A JSON body (`Content-Type: application/json`).
    pub fn json<T: serde::Serialize + ?Sized>(mut self, value: &T) -> Self {
        match serde_json::to_vec(value) {
            Ok(body) => {
                self.body = body.into();
                self.headers.insert(http::header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
            }
            Err(error) => self.error = Some(error.to_string()),
        }
        self
    }

    /// This request's own timeout (Go's `context.WithTimeout` on it).
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Sends the request and reads the whole response.
    pub async fn send_async(self) -> Result<Response, Error> {
        if let Some(error) = self.error {
            return Err(Error::url(&self.method, &self.url, error));
        }
        self.client.execute(self.method, &self.url, self.headers, self.body, self.timeout).await
    }

    /// [`Self::send_async`] for a synchronous caller: a goroutine is
    /// suspended, a thread parked.
    pub fn send(self) -> Result<Response, Error> {
        proc::block_on(self.send_async())
    }
}

/// Go `*http.Response` with its body read.
#[derive(Debug)]
pub struct Response {
    url: Url,
    status: StatusCode,
    headers: HeaderMap,
    body: Bytes,
}

impl Response {
    /// The status code.
    pub fn status(&self) -> StatusCode {
        self.status
    }

    /// The response headers.
    pub fn headers(&self) -> &HeaderMap {
        &self.headers
    }

    /// The URL that answered (after redirects).
    pub fn url(&self) -> &Url {
        &self.url
    }

    /// The body.
    pub fn bytes(self) -> Result<Bytes, Error> {
        Ok(self.body)
    }

    /// The body as text (invalid UTF-8 replaced).
    pub fn text(self) -> Result<String, Error> {
        Ok(String::from_utf8_lossy(&self.body).into_owned())
    }

    /// The body decoded as JSON.
    pub fn json<T: serde::de::DeserializeOwned>(self) -> Result<T, Error> {
        serde_json::from_slice(&self.body).map_err(|error| Error::new(error.to_string()))
    }
}

pub mod rt;

#[cfg(test)]
mod tests;
