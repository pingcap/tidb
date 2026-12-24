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

//! The server's gRPC client connections (grpc-go's `ClientConn`), driven
//! with `h2` directly on the goroutine runtime: one goroutine per connection
//! reads it and keeps it alive (grpc-go's reader and keepalive goroutines),
//! and callers write their own streams (grpc-go's writer takes their frames).
//! Tonic's generated stubs call through a Service over gRPC bodies;
//! BatchCommands writes and reads its raw stream itself
//! ([`tikv_client::go::grpc_stream`]). TiKV, PD and etcd connections all go
//! through it, so none needs a tokio runtime.


use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use hyper::{header, Request, Response, Uri};
use rustls::pki_types::ServerName;
use tidb_goruntime::proc::{self, TcpStream, WorkerSleep};
use tikv_client::go::grpc_stream::RawStream;
use tikv_client::go::transport::{self, Channel, Settings, Tls, Transport};
use tokio::sync::watch;
use tokio_rustls::TlsConnector;
use tonic::{body::Body, Status};

/// Installs this transport as the TiKV client's: once per process, before
/// the first connection; later calls do nothing.
pub fn install() {
    transport::install(Transport {
        connect: |settings| Box::pin(connect(settings)),
        connect_lazy,
        spawn: proc::spawn_io,
        sleep: proc::sleep_on_worker,
    });
}

/// Connects to `host:port`, trying each address it resolves to
/// ([`proc::lookup_host`]).
async fn open_socket(host: &str, port: u16) -> std::io::Result<TcpStream> {
    let addrs = proc::lookup_host(host, port).await?;
    let mut result = Err(std::io::Error::new(std::io::ErrorKind::NotFound, "no addresses for host"));
    for addr in addrs {
        result = TcpStream::connect(addr).await;
        if result.is_ok() {
            break;
        }
    }
    result
}

fn unavailable(err: impl std::fmt::Display) -> Status {
    Status::unavailable(err.to_string())
}

fn tls_connector(tls: Tls) -> Result<TlsConnector, Status> {
    let mut roots = rustls::RootCertStore::empty();
    let ca = rustls_pemfile::certs(&mut tls.ca.as_slice())
        .collect::<Result<Vec<_>, _>>()
        .map_err(unavailable)?;
    if roots.add_parsable_certificates(ca).0 == 0 {
        return Err(Status::unavailable("no valid CA certificates"));
    }
    let provider = rustls::crypto::CryptoProvider::get_default()
        .cloned()
        .unwrap_or_else(|| Arc::new(rustls::crypto::ring::default_provider()));
    let builder = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(unavailable)?
        .with_root_certificates(roots);
    let mut config = match tls.identity {
        Some((cert, key)) => {
            let cert = rustls_pemfile::certs(&mut cert.as_slice())
                .collect::<Result<Vec<_>, _>>()
                .map_err(unavailable)?;
            let key = rustls_pemfile::private_key(&mut key.as_slice())
                .map_err(unavailable)?
                .ok_or_else(|| Status::unavailable("missing client key"))?;
            builder
                .with_client_auth_cert(cert, key)
                .map_err(unavailable)?
        }
        None => builder.with_no_client_auth(),
    };
    config.alpn_protocols.push(b"h2".to_vec());
    Ok(TlsConnector::from(Arc::new(config)))
}

/// A pool slot owns exactly one connection. Redial only when the previous
/// connection has ended, never replay an RPC that might have reached the store.
struct Dialer {
    origin: Uri,
    tls: Option<TlsConnector>,
    stream_window: Option<u32>,
    connection_window: Option<u32>,
    keepalive: Duration,
    keepalive_timeout: Duration,
    timeout: Duration,
}

/// One HTTP/2 connection: its request half, and whether it has ended.
#[derive(Clone)]
struct Connection {
    sender: h2::client::SendRequest<Bytes>,
    ended: Arc<AtomicBool>,
}

impl Dialer {
    async fn dial(&self) -> Result<Connection, Status> {
        tokio::select! {
            biased;
            result = self.handshake() => result,
            () = WorkerSleep::new(self.timeout) => Err(Status::deadline_exceeded("dial timed out")),
        }
    }

    async fn handshake(&self) -> Result<Connection, Status> {
        let host = self
            .origin
            .host()
            .ok_or_else(|| Status::invalid_argument("missing host"))?
            .trim_matches(['[', ']']);
        let port = self
            .origin
            .port_u16()
            .unwrap_or(if self.tls.is_some() { 443 } else { 80 });
        let socket = open_socket(host, port).await.map_err(unavailable)?;
        if let Some(tls) = &self.tls {
            let name = ServerName::try_from(host.to_owned()).map_err(unavailable)?;
            let stream = tls.connect(name, socket).await.map_err(unavailable)?;
            if stream.get_ref().1.alpn_protocol() != Some(b"h2") {
                return Err(Status::unavailable("peer did not negotiate h2"));
            }
            self.start(stream).await
        } else {
            self.start(socket).await
        }
    }

    /// The HTTP/2 handshake (grpc-go's `http2Client`: server push off, the
    /// configured stream and connection windows) and one task that drives
    /// the connection and its keepalive (grpc-go's reader and keepalive
    /// goroutines; its writer is the callers' own sends).
    async fn start<I: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static>(
        &self,
        io: I,
    ) -> Result<Connection, Status> {
        let mut builder = h2::client::Builder::new();
        builder.enable_push(false);
        if let Some(window) = self.stream_window {
            builder.initial_window_size(window);
        }
        if let Some(window) = self.connection_window {
            builder.initial_connection_window_size(window);
        }
        let (sender, mut connection) = builder.handshake::<_, Bytes>(io).await.map_err(unavailable)?;
        let ping_pong = connection.ping_pong();
        let ended = Arc::new(AtomicBool::new(false));
        let ended_by_task = Arc::clone(&ended);
        let (keepalive, keepalive_timeout) = (self.keepalive, self.keepalive_timeout);
        proc::spawn_io(async move {
            // Driver errors reach the open streams through their halves.
            tokio::select! {
                _ = connection => {}
                () = keep_alive(ping_pong, keepalive, keepalive_timeout) => {}
            }
            ended_by_task.store(true, Ordering::Release);
        });
        Ok(Connection { sender, ended })
    }
}

/// grpc-go's client keepalive (and hyper's `keep_alive_interval` /
/// `keep_alive_timeout`): a PING every `interval`; one unanswered for
/// `timeout` ends the connection. Returns when it should end.
async fn keep_alive(ping_pong: Option<h2::PingPong>, interval: Duration, timeout: Duration) {
    let Some(mut ping_pong) = ping_pong else {
        return std::future::pending().await;
    };
    if interval.is_zero() {
        return std::future::pending().await;
    }
    loop {
        WorkerSleep::new(interval).await;
        let answered = tokio::select! {
            biased;
            pong = ping_pong.ping(h2::Ping::opaque()) => pong.is_ok(),
            () = WorkerSleep::new(timeout) => false,
        };
        if !answered {
            return;
        }
    }
}

/// A response body read from its HTTP/2 stream, releasing flow-control
/// capacity as it is read, then its trailers.
struct H2Body {
    recv: h2::RecvStream,
    data_done: bool,
}

impl tonic::codegen::Body for H2Body {
    type Data = Bytes;
    type Error = h2::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Bytes>, h2::Error>>> {
        if !self.data_done {
            match self.recv.poll_data(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Some(Ok(data))) => {
                    let _ = self.recv.flow_control().release_capacity(data.len());
                    return Poll::Ready(Some(Ok(http_body::Frame::data(data))));
                }
                Poll::Ready(Some(Err(error))) => return Poll::Ready(Some(Err(error))),
                Poll::Ready(None) => self.data_done = true,
            }
        }
        match self.recv.poll_trailers(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Ok(Some(trailers))) => Poll::Ready(Some(Ok(http_body::Frame::trailers(trailers)))),
            Poll::Ready(Ok(None)) => Poll::Ready(None),
            Poll::Ready(Err(error)) => Poll::Ready(Some(Err(error))),
        }
    }

    fn is_end_stream(&self) -> bool {
        self.recv.is_end_stream()
    }
}

/// Writes a request body to its stream: data as it comes, then trailers or
/// the end of the stream.
async fn send_body(mut body: Body, mut send: h2::SendStream<Bytes>) -> Result<(), Status> {
    use tonic::codegen::Body as _;
    // grpc-go writes a unary request with Last set. Tonic reports the end
    // on the next poll. Put END_STREAM on the data itself when possible:
    // a fast peer can already have closed the stream by a second write.
    let mut data = Bytes::new();
    std::future::poll_fn(|cx| loop {
        let next = Pin::new(&mut body).poll_frame(cx);
        let end = matches!(next, Poll::Ready(None));
        // Flush even on Pending: a streaming caller may need a response
        // before it can produce its next message.
        if end || !data.is_empty() {
            send.send_data(std::mem::take(&mut data), end).map_err(unavailable)?;
        }
        match std::task::ready!(next) {
            Some(Ok(frame)) => match frame.into_data() {
                Ok(chunk) => data = chunk,
                Err(frame) => {
                    if let Ok(trailers) = frame.into_trailers() {
                        return Poll::Ready(send.send_trailers(trailers).map_err(unavailable));
                    }
                }
            },
            Some(Err(error)) => {
                send.send_reset(h2::Reason::CANCEL);
                return Poll::Ready(Err(Status::from_error(error.into())));
            }
            None => return Poll::Ready(Ok(())),
        }
    })
    .await
}

/// A dial's outcome, `None` while it runs.
type Dialed = Option<Result<Connection, Status>>;

struct Slot {
    dialer: Arc<Dialer>,
    /// The last dial, `None` until a lazy slot's first call.
    dial: Mutex<Option<watch::Receiver<Dialed>>>,
}

impl Slot {
    /// The open connection's request half, dialing when there is none yet or
    /// the last one has ended.
    async fn sender(&self) -> Result<h2::client::SendRequest<Bytes>, Status> {
        let sender = match self.connection() {
            Ok(open) => open.sender,
            Err(mut dialing) => match &*dialing.wait_for(Option::is_some).await.map_err(unavailable)? {
                Some(Ok(open)) => open.sender.clone(),
                Some(Err(status)) => return Err(status.clone()),
                None => unreachable!("wait_for answered an unfinished dial"),
            },
        };
        sender.ready().await.map_err(unavailable)
    }

    /// The open connection, or the dial to wait for: grpc-go's `addrConn`
    /// dials in a goroutine of its own, and every call blocked on it goes on
    /// when it is done. No call waits for another one to run.
    fn connection(&self) -> Result<Connection, watch::Receiver<Dialed>> {
        let mut dial = self.dial.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(last) = &*dial {
            match &*last.borrow() {
                Some(Ok(open)) if !open.ended.load(Ordering::Acquire) => return Ok(open.clone()),
                None if last.has_changed().is_ok() => return Err(last.clone()),
                _ => {}
            }
        }
        let (done, dialing) = watch::channel(None);
        let dialer = Arc::clone(&self.dialer);
        proc::spawn_io(async move {
            let _ = done.send(Some(dialer.dial().await));
        });
        *dial = Some(dialing.clone());
        Err(dialing)
    }

    /// The request as sent: the connection's scheme and authority, tonic's
    /// user agent.
    fn address<B>(&self, req: &mut Request<B>) -> Result<(), Status> {
        let mut uri = req.uri().clone().into_parts();
        uri.scheme = self.dialer.origin.scheme().cloned();
        uri.authority = self.dialer.origin.authority().cloned();
        *req.uri_mut() = Uri::from_parts(uri).map_err(unavailable)?;
        req.headers_mut()
            .entry(header::USER_AGENT)
            .or_insert(header::HeaderValue::from_static("tonic/0.14.6"));
        Ok(())
    }

    /// A call: its headers, then its body written while the response is
    /// awaited. A unary body is written at once, in this future; a body that
    /// still streams once the response has begun goes on in its own task.
    async fn send(&self, mut req: Request<Body>) -> Result<Response<Body>, Status> {
        self.address(&mut req)?;
        let mut sender = self.sender().await?;
        let (parts, body) = req.into_parts();
        let (response, send) = sender
            .send_request(Request::from_parts(parts, ()), false)
            .map_err(unavailable)?;
        let mut writing = Box::pin(send_body(body, send));
        let mut written = false;
        let mut response = response;
        let response = loop {
            tokio::select! {
                biased;
                result = &mut writing, if !written => {
                    written = true;
                    result?;
                }
                response = &mut response => break response,
            }
        };
        if !written {
            proc::spawn_io(async move {
                let _ = writing.await;
            });
        }
        let response = response.map_err(|error| Status::from_error(error.into()))?;
        Ok(response.map(|recv| Body::new(H2Body { recv, data_done: false })))
    }

    /// A raw stream: its headers sent, its halves for the client
    /// ([`tikv_client::go::grpc_stream`]).
    async fn open(&self, mut req: Request<()>) -> Result<RawStream, Status> {
        self.address(&mut req)?;
        let mut sender = self.sender().await?;
        let (response, send) = sender.send_request(req, false).map_err(unavailable)?;
        Ok(RawStream { send, response })
    }
}

/// Tonic encodes per-RPC deadlines in the gRPC timeout header. Enforce
/// the same response-header deadline locally even if the peer is silent.
fn grpc_timeout(req: &Request<Body>) -> Option<Duration> {
    let value = req.headers().get("grpc-timeout")?.to_str().ok()?;
    if !(2..=9).contains(&value.len()) {
        return None;
    }
    let (digits, unit) = value.split_at(value.len() - 1);
    let n = digits.parse::<u64>().ok()?;
    Some(match unit {
        "H" => Duration::from_secs(n * 3600),
        "M" => Duration::from_secs(n * 60),
        "S" => Duration::from_secs(n),
        "m" => Duration::from_millis(n),
        "u" => Duration::from_micros(n),
        "n" => Duration::from_nanos(n),
        _ => return None,
    })
}

/// A connection dialed now: TiKV's (client-go `NewRPCClient`).
pub async fn connect(settings: Settings) -> tikv_client::Result<Channel> {
    let dialer = dialer(settings)?;
    let (_, dialed) = watch::channel(Some(Ok(dialer.dial().await?)));
    Ok(channel(Slot { dialer: Arc::new(dialer), dial: Mutex::new(Some(dialed)) }))
}

/// A connection its first call dials (grpc-go's non-blocking dial): the PD
/// client's. Bad TLS material fails each call, as a dial would.
pub fn connect_lazy(settings: Settings) -> Channel {
    match dialer(settings) {
        Ok(dialer) => channel(Slot { dialer: Arc::new(dialer), dial: Mutex::new(None) }),
        Err(error) => {
            let status = Status::unavailable(error.to_string());
            Channel::Shared(Arc::new(move |_| {
                let status = status.clone();
                Box::pin(async move { Err(status.into()) })
            }))
        }
    }
}

fn dialer(settings: Settings) -> Result<Dialer, Status> {
    Ok(Dialer {
        origin: settings.origin,
        tls: settings.tls.map(tls_connector).transpose()?,
        stream_window: settings.stream_window,
        connection_window: settings.connection_window,
        keepalive: settings.keepalive,
        keepalive_timeout: settings.keepalive_timeout,
        timeout: settings.dial_timeout,
    })
}

fn channel(slot: Slot) -> Channel {
    let slot = Arc::new(slot);
    let calls = Arc::clone(&slot);
    Channel::Streams {
        call: Arc::new(move |req| {
            let slot = Arc::clone(&calls);
            Box::pin(async move {
                let response = match grpc_timeout(&req) {
                    None => slot.send(req).await,
                    Some(timeout) => tokio::select! {
                        biased;
                        result = slot.send(req) => result,
                        () = WorkerSleep::new(timeout) => Err(Status::deadline_exceeded("RPC timed out")),
                    },
                };
                response.map_err(Into::into)
            })
        }),
        open: Arc::new(move |req| {
            let slot = Arc::clone(&slot);
            Box::pin(async move { slot.open(req).await })
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Tonic's client encoder returns the end on the poll after the data.
    // An open request stream can instead return Pending between messages.
    struct Frames(tokio::sync::mpsc::UnboundedReceiver<http_body::Frame<Bytes>>);

    impl http_body::Body for Frames {
        type Data = Bytes;
        type Error = Status;

        fn poll_frame(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<Option<Result<http_body::Frame<Bytes>, Status>>> {
            self.0.poll_recv(cx).map(|frame| frame.map(Ok))
        }
    }

    async fn stream() -> (h2::SendStream<Bytes>, h2::RecvStream, h2::client::ResponseFuture) {
        let (client, server) = tokio::io::duplex(65536);
        let (mut client, driver) = h2::client::handshake(client).await.unwrap();
        tokio::spawn(driver);
        let mut peer = h2::server::handshake(server).await.unwrap();
        let request = Request::post("http://localhost/test").body(()).unwrap();
        let (response, send) = client.send_request(request, false).unwrap();
        let (request, respond) = peer.accept().await.unwrap().unwrap();
        tokio::spawn(async move {
            let _respond = respond;
            while peer.accept().await.is_some() {}
        });
        (send, request.into_body(), response)
    }

    #[tokio::test]
    async fn unary_data_ends_the_request_without_a_second_frame() {
        let (send, mut recv, _response) = stream().await;
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        tx.send(http_body::Frame::data(Bytes::from_static(b"query"))).unwrap();
        drop(tx);
        send_body(Body::new(Frames(rx)), send).await.unwrap();
        assert_eq!(recv.data().await.unwrap().unwrap(), "query");
        assert!(recv.data().await.is_none(), "extra DATA after the unary message");
    }

    #[tokio::test]
    async fn streaming_data_reaches_the_peer_before_the_next_message() {
        let (send, mut recv, _response) = stream().await;
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let writer = tokio::spawn(send_body(Body::new(Frames(rx)), send));
        tx.send(http_body::Frame::data(Bytes::from_static(b"first"))).unwrap();
        let first = tokio::time::timeout(Duration::from_secs(5), recv.data()).await.unwrap();
        assert_eq!(first.unwrap().unwrap(), "first");
        assert!(!recv.is_end_stream());
        tx.send(http_body::Frame::data(Bytes::from_static(b"second"))).unwrap();
        let mut trailers = hyper::HeaderMap::new();
        trailers.insert("x-test", header::HeaderValue::from_static("end"));
        tx.send(http_body::Frame::trailers(trailers.clone())).unwrap();
        writer.await.unwrap().unwrap();
        assert_eq!(recv.data().await.unwrap().unwrap(), "second");
        assert!(recv.data().await.is_none());
        assert_eq!(recv.trailers().await.unwrap().unwrap(), trailers);
    }
}
