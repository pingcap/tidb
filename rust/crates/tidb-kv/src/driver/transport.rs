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

//! TiKV store HTTP/2 connections, driven with `h2` directly: one task per
//! connection reads it and keeps it alive (grpc-go's reader and keepalive
//! goroutines), and callers write their own streams (grpc-go's writer
//! takes their frames). Tonic's generated stubs call through a Service over
//! gRPC bodies; BatchCommands writes and reads its raw stream itself
//! ([`tikv_client::go::grpc_stream`]).

use std::net::{IpAddr, SocketAddr, ToSocketAddrs};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use hyper::{header, Request, Response, Uri};
use rustls::pki_types::ServerName;
use tidb_goruntime::proc::{self, TcpStream, WorkerSleep};
use tikv_client::go::grpc_stream::RawStream;
use tikv_client::go::transport::{self, Channel, Settings, Tls, Transport};
use tokio::sync::Mutex;
use tokio_rustls::TlsConnector;
use tonic::{body::Body, Status};

pub(super) fn install() {
    transport::install(Transport {
        connect: |settings| Box::pin(connect(settings)),
        connect_lazy,
        spawn: proc::spawn_io,
        background: || {
            proc::background_runtime()
                .map(|runtime| runtime.handle().clone())
                .map_err(|err| tikv_client::Error::StringError(err.to_string()))
        },
        sleep: proc::sleep_on_worker,
    });
}

/// Connects to `host:port`; only name resolution uses the background
/// blocking pool.
async fn open_socket(host: &str, port: u16) -> std::io::Result<TcpStream> {
    if let Ok(ip) = host.parse::<IpAddr>() {
        return TcpStream::connect(SocketAddr::new(ip, port)).await;
    }
    let name = host.to_owned();
    let addrs = proc::background_runtime()?
        .spawn_blocking(move || (name, port).to_socket_addrs())
        .await
        .map_err(std::io::Error::other)??;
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
    loop {
        match std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await {
            None => return send.send_data(Bytes::new(), true).map_err(unavailable),
            Some(Err(error)) => {
                send.send_reset(h2::Reason::CANCEL);
                return Err(Status::from_error(error.into()));
            }
            Some(Ok(frame)) => match frame.into_data() {
                Ok(data) => {
                    if !data.is_empty() {
                        send.send_data(data, false).map_err(unavailable)?;
                    }
                }
                Err(frame) => {
                    if let Ok(trailers) = frame.into_trailers() {
                        return send.send_trailers(trailers).map_err(unavailable);
                    }
                }
            },
        }
    }
}

struct Slot {
    dialer: Dialer,
    /// None until a lazy slot's first call dials it.
    connection: Mutex<Option<Connection>>,
}

impl Slot {
    /// The open connection's request half, dialing when there is none yet or
    /// the last one has ended.
    async fn sender(&self) -> Result<h2::client::SendRequest<Bytes>, Status> {
        let sender = {
            let mut connection = self.connection.lock().await;
            let connection = match &mut *connection {
                Some(open) if !open.ended.load(Ordering::Acquire) => open,
                slot => slot.insert(self.dialer.dial().await?),
            };
            connection.sender.clone()
        };
        sender.ready().await.map_err(unavailable)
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
async fn connect(settings: Settings) -> tikv_client::Result<Channel> {
    let dialer = dialer(settings)?;
    let connection = Mutex::new(Some(dialer.dial().await?));
    Ok(channel(Slot { dialer, connection }))
}

/// A connection its first call dials (grpc-go's non-blocking dial): the PD
/// client's. Bad TLS material fails each call, as a dial would.
fn connect_lazy(settings: Settings) -> Channel {
    match dialer(settings) {
        Ok(dialer) => channel(Slot { dialer, connection: Mutex::new(None) }),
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
    use hyper_util::rt::TokioIo;
    use std::time::Instant;
    use futures::StreamExt;
    use tikv_client::proto::kvrpcpb::{GetRequest, GetResponse};
    use tikv_client::proto::tikvpb::{
        batch_commands_request::request::Cmd, batch_commands_response as response,
        tikv_client::TikvClient, BatchCommandsRequest, BatchCommandsResponse,
    };
    use tonic::codegen::BoxFuture;
    use tonic::server::Grpc;
    use tonic_prost::ProstCodec;

    struct Echo;

    impl tonic::server::UnaryService<GetRequest> for Echo {
        type Response = GetResponse;
        type Future = BoxFuture<tonic::Response<GetResponse>, Status>;

        fn call(&mut self, request: tonic::Request<GetRequest>) -> Self::Future {
            Box::pin(async move {
                let key = request.into_inner().key;
                if key.is_empty() {
                    std::future::pending::<()>().await;
                }
                Ok(tonic::Response::new(GetResponse {
                    value: key,
                    ..Default::default()
                }))
            })
        }
    }

    impl tonic::server::StreamingService<BatchCommandsRequest> for Echo {
        type Response = BatchCommandsResponse;
        type ResponseStream =
            futures::stream::BoxStream<'static, Result<BatchCommandsResponse, Status>>;
        type Future = BoxFuture<tonic::Response<Self::ResponseStream>, Status>;

        fn call(
            &mut self,
            request: tonic::Request<tonic::Streaming<BatchCommandsRequest>>,
        ) -> Self::Future {
            Box::pin(async move {
                Ok(tonic::Response::new(
                    request
                        .into_inner()
                        .map(|batch| {
                            let batch = batch?;
                            let responses = batch
                                .requests
                                .into_iter()
                                .map(|req| {
                                    let Some(Cmd::Get(get)) = req.cmd else {
                                        panic!("expected Get")
                                    };
                                    response::Response {
                                        cmd: Some(response::response::Cmd::Get(GetResponse {
                                            value: get.key,
                                            ..Default::default()
                                        })),
                                    }
                                })
                                .collect();
                            Ok(BatchCommandsResponse {
                                request_ids: batch.request_ids,
                                responses,
                                ..Default::default()
                            })
                        })
                        .boxed(),
                ))
            })
        }
    }

    fn settings(addr: SocketAddr) -> Settings {
        Settings {
            origin: format!("http://{addr}").parse().unwrap(),
            tls: None,
            keepalive: Duration::from_millis(100),
            keepalive_timeout: Duration::from_secs(1),
            stream_window: Some(65535),
            connection_window: Some(65535),
            dial_timeout: Duration::from_secs(2),
        }
    }

    async fn serve(
        socket: impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
        batch_only: bool,
    ) {
        let service =
            hyper::service::service_fn(move |req: Request<hyper::body::Incoming>| async move {
                let res = match req.uri().path() {
                    "/tikvpb.Tikv/KvGet" if !batch_only => {
                        Grpc::new(ProstCodec::default()).unary(Echo, req).await
                    }
                    "/tikvpb.Tikv/BatchCommands" => {
                        Grpc::new(ProstCodec::default()).streaming(Echo, req).await
                    }
                    "/grpc.health.v1.Health/Check" => {
                        Status::unimplemented("no health service").into_http()
                    }
                    path => panic!("unexpected RPC {path}"),
                };
                Ok::<_, std::convert::Infallible>(res)
            });
        let connection =
            hyper::server::conn::http2::Builder::new(hyper_util::rt::TokioExecutor::new())
                .serve_connection(TokioIo::new(socket), service);
        if let Err(err) = tokio::time::timeout(Duration::from_secs(10), connection)
            .await
            .expect("peer did not close")
        {
            // Closing the pool cancels its still-open BatchCommands stream.
            // A final write from the test peer can race the TCP close. The
            // caller checks every RPC response before closing the client.
            use std::error::Error;
            use std::io::ErrorKind::{BrokenPipe, ConnectionReset};
            let kind = err
                .source()
                .and_then(|source| source.downcast_ref::<std::io::Error>())
                .map(std::io::Error::kind);
            assert!(
                matches!(kind, Some(BrokenPipe | ConnectionReset)),
                "peer: {err:?}"
            );
        }
    }

    fn peer(tls: Option<tokio_rustls::TlsAcceptor>) -> (SocketAddr, std::thread::JoinHandle<()>) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let peer = std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async {
                    let (socket, _) = listener.accept().unwrap();
                    socket.set_nonblocking(true).unwrap();
                    let socket = tokio::net::TcpStream::from_std(socket).unwrap();
                    match tls {
                        Some(acceptor) => serve(acceptor.accept(socket).await.unwrap(), true).await,
                        None => serve(socket, false).await,
                    }
                });
        });
        (addr, peer)
    }

    /// A lazy channel (the PD client's) dials nothing until its first call,
    /// and the first call after the server drops the connection dials again.
    #[test]
    fn a_lazy_channel_dials_on_its_first_call_and_again_after_a_drop() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = listener.local_addr().unwrap();
        let channel = connect_lazy(settings(addr));
        std::thread::sleep(Duration::from_millis(100));
        assert_eq!(
            listener.accept().map(|_| ()).unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock,
            "a lazy channel dialed before its first call"
        );
        let peer = std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async {
                    let listener = tokio::net::TcpListener::from_std(listener).unwrap();
                    for lifetime in [Duration::from_millis(300), Duration::from_secs(5)] {
                        let (socket, _) = listener.accept().await.unwrap();
                        let _ = tokio::time::timeout(lifetime, serve(socket, false)).await;
                    }
                });
        });
        proc::block_on_until(
            async {
                let mut client = TikvClient::new(channel);
                let get = |key: &[u8]| GetRequest { key: key.to_vec(), ..Default::default() };
                assert_eq!(client.kv_get(get(b"first")).await.unwrap().into_inner().value, b"first");
                WorkerSleep::new(Duration::from_millis(600)).await;
                assert_eq!(client.kv_get(get(b"again")).await.unwrap().into_inner().value, b"again");
            },
            Instant::now() + Duration::from_secs(8),
        )
        .expect("the lazy channel stalled");
        drop(peer);
    }

    /// The client's own connections besides TiKV's (the safe-point etcd
    /// client's, the store health probes', and PD's through the same
    /// settings) carry gRPC keepalive. Opened and used on a goroutine with no
    /// tokio runtime entered, they run on this transport: tonic's channels
    /// time keepalive with tokio's timer and panicked there ("there is no
    /// reactor running", the g28 startup panic).
    #[test]
    fn client_connections_with_keepalive_run_on_a_goroutine_without_tokio() {
        install();
        let (addr, peer) = peer(None);
        assert!(tokio::runtime::Handle::try_current().is_err());
        proc::block_on_until(
            async {
                let security = tikv_client::SecurityManager::default();
                let channel = security.connect(&addr.to_string(), |channel| channel).await.unwrap();
                let mut client = TikvClient::new(channel);
                for key in [b"one".as_slice(), b"two"] {
                    let get = GetRequest { key: key.to_vec(), ..Default::default() };
                    assert_eq!(client.kv_get(get).await.unwrap().into_inner().value, key);
                }
            },
            Instant::now() + Duration::from_secs(8),
        )
        .expect("the client connection stalled");
        drop(peer);
    }

    #[test]
    fn tikv_rpc_stream_and_deadline_from_a_thread_without_tokio() {
        // Only the peer runs on Tokio. The caller has no entered runtime,
        // including while dialing, opening the stream and timing out a Get.
        let (addr, peer) = peer(None);
        assert!(tokio::runtime::Handle::try_current().is_err());
        proc::block_on_until(
            async {
                let channel = connect(settings(addr)).await.unwrap();
                let mut client = TikvClient::new(channel);
                let (mut tx, rx) = futures::channel::mpsc::channel(2);
                tx.try_send(BatchCommandsRequest {
                    request_ids: vec![12],
                    ..Default::default()
                })
                .unwrap();
                let mut stream = client.batch_commands(rx).await.unwrap().into_inner();
                assert_eq!(stream.message().await.unwrap().unwrap().request_ids, [12]);

                let mut stalled = tonic::Request::new(GetRequest::default());
                stalled.set_timeout(Duration::from_millis(25));
                let error = client.kv_get(stalled).await.unwrap_err();
                assert_eq!(error.code(), tonic::Code::DeadlineExceeded);

                // The cancelled stream must not poison other streams. A payload
                // larger than the window also exercises HTTP/2 flow control.
                let key = vec![42; 150_000];
                let reply = client
                    .kv_get(GetRequest {
                        key: key.clone(),
                        ..Default::default()
                    })
                    .await
                    .unwrap();
                assert_eq!(reply.into_inner().value, key);
                tx.try_send(BatchCommandsRequest {
                    request_ids: vec![13, 14],
                    ..Default::default()
                })
                .unwrap();
                assert_eq!(
                    stream.message().await.unwrap().unwrap().request_ids,
                    [13, 14]
                );
            },
            Instant::now() + Duration::from_secs(8),
        )
        .expect("transport stalled");
        peer.join().unwrap();
    }

    #[test]
    fn a_worker_reuses_its_batch_connection_without_a_local_reactor() {
        use tikv_client::tikv::{Client as _, KvConnect as _, TikvConnect};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, mut stopped) = tokio::sync::oneshot::channel();
        let peer = std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async {
                    let listener = tokio::net::TcpListener::from_std(listener).unwrap();
                    let mut count = 0;
                    loop {
                        tokio::select! {
                            accepted = listener.accept() => {
                                count += 1;
                                tokio::spawn(serve(accepted.unwrap().0, true));
                            }
                            _ = &mut stopped => break count,
                        }
                    }
                })
        });

        super::super::tikv_store::store_runtime().unwrap();
        proc::spawn(4 << 20, move || {
            let mut config = tikv_client::Config::default();
            config.tikv_client.grpc_connection_count = 1;
            let connector = TikvConnect::from_config(Arc::default(), &config);
            assert!(tokio::runtime::Handle::try_current().is_err());
            proc::block_on_until(
                async {
                    // The store cache assigns the identity used to look up worker pools.
                    let address = addr.to_string();
                    let client = connector
                        .connect(&address)
                        .await
                        .unwrap()
                        .with_connection_info(address, 1);
                    for key in [1, 2] {
                        let get = GetRequest {
                            key: vec![key],
                            ..Default::default()
                        };
                        let reply = client
                            .dispatch(&get)
                            .await
                            .unwrap()
                            .downcast::<GetResponse>()
                            .unwrap();
                        assert_eq!(reply.value, get.key);
                    }
                    client.close();
                },
                Instant::now() + Duration::from_secs(8),
            )
            .expect("worker batch stalled");
        })
        .unwrap()
        .join()
        .unwrap();
        stop.send(()).unwrap();
        // One store connection plus one worker connection for both Gets.
        assert_eq!(peer.join().unwrap(), 2);
        // The worker's pool writes its batch stream on the connection
        // itself (a raw stream), not through tonic's.
        assert_eq!(tikv_client::raw_batch_streams_opened(), 1);
    }

    #[test]
    fn embedded_store_batches_gets_over_mutual_tls() {
        use tikv_client::tikv::{Client as _, KvConnect as _, TikvConnect};
        let dir =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../tidb-pd-client/testdata/tls");
        let certs = |name| {
            let bytes = std::fs::read(dir.join(name)).unwrap();
            rustls_pemfile::certs(&mut bytes.as_slice())
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
        };
        let key = std::fs::read(dir.join("server.key")).unwrap();
        let key = rustls_pemfile::private_key(&mut key.as_slice())
            .unwrap()
            .unwrap();
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let mut roots = rustls::RootCertStore::empty();
        assert_eq!(roots.add_parsable_certificates(certs("ca.crt")).0, 1);
        let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
            Arc::new(roots),
            provider.clone(),
        )
        .build()
        .unwrap();
        let mut server = rustls::ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_client_cert_verifier(verifier)
            .with_single_cert(certs("server.crt"), key)
            .unwrap();
        server.alpn_protocols.push(b"h2".to_vec());
        let (addr, peer) = peer(Some(tokio_rustls::TlsAcceptor::from(Arc::new(server))));
        let security = tikv_client::SecurityManager::load(
            dir.join("ca.crt"),
            dir.join("client.crt"),
            dir.join("client.key"),
        )
        .unwrap();
        let mut config = tikv_client::Config::default();
        config.tikv_client.grpc_connection_count = 1;
        let connector = TikvConnect::from_config(Arc::new(security), &config);
        super::super::tikv_store::store_runtime().unwrap();
        assert!(tokio::runtime::Handle::try_current().is_err());
        proc::block_on_until(
            async {
                let client = connector.connect(&addr.to_string()).await.unwrap();
                for key in [b"first".to_vec(), b"second".to_vec()] {
                    let get = GetRequest {
                        key: key.clone(),
                        ..Default::default()
                    };
                    let reply = client
                        .dispatch(&get)
                        .await
                        .unwrap()
                        .downcast::<GetResponse>()
                        .unwrap();
                    assert_eq!(reply.value, key);
                }
                client.close();
            },
            Instant::now() + Duration::from_secs(8),
        )
        .expect("batch driver stalled");
        peer.join().unwrap();
    }

    /// A batch request and its answer each larger than the stream's window
    /// (300 KB over 64 KB): the writer waits for the window to open, and the
    /// reader releases what it read so the server can send the rest.
    #[test]
    fn a_batch_larger_than_the_stream_window_goes_through() {
        use tikv_client::tikv::{Client as _, KvConnect as _, TikvConnect};
        let (addr, peer) = peer(None);
        let mut config = tikv_client::Config::default();
        config.tikv_client.grpc_connection_count = 1;
        config.tikv_client.grpc_initial_window_size = 65535;
        config.tikv_client.grpc_initial_conn_window_size = 65535;
        let connector = TikvConnect::from_config(Arc::new(tikv_client::SecurityManager::default()), &config);
        super::super::tikv_store::store_runtime().unwrap();
        proc::block_on_until(
            async {
                let client = connector.connect(&addr.to_string()).await.unwrap();
                for len in [300 * 1024, 7, 200 * 1024] {
                    let key: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
                    let get = GetRequest { key: key.clone(), ..Default::default() };
                    let reply = client.dispatch(&get).await.unwrap().downcast::<GetResponse>().unwrap();
                    assert_eq!(reply.value, key);
                }
                client.close();
            },
            Instant::now() + Duration::from_secs(8),
        )
        .expect("a large batch stalled");
        peer.join().unwrap();
    }

    /// A connection the server drops ends the slot's connection; the next
    /// call dials again instead of failing on the dead one.
    #[test]
    fn a_call_after_the_server_drops_the_connection_redials() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let peer = std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async {
                    for lifetime in [Duration::from_millis(300), Duration::from_secs(5)] {
                        let (socket, _) = listener.accept().unwrap();
                        socket.set_nonblocking(true).unwrap();
                        let socket = tokio::net::TcpStream::from_std(socket).unwrap();
                        // The first connection is served briefly, then dropped.
                        let _ = tokio::time::timeout(lifetime, serve(socket, false)).await;
                    }
                });
        });
        proc::block_on_until(
            async {
                let channel = connect(settings(addr)).await.unwrap();
                let mut client = TikvClient::new(channel);
                let get = |key: &[u8]| GetRequest { key: key.to_vec(), ..Default::default() };
                assert_eq!(client.kv_get(get(b"before")).await.unwrap().into_inner().value, b"before");
                WorkerSleep::new(Duration::from_millis(600)).await;
                assert_eq!(client.kv_get(get(b"after")).await.unwrap().into_inner().value, b"after");
            },
            Instant::now() + Duration::from_secs(8),
        )
        .expect("the redial stalled");
        drop(peer);
    }

    /// A connection whose peer stops answering PINGs ends after the
    /// keepalive timeout (grpc-go's keepalive), and the next call dials
    /// again instead of waiting on it forever.
    #[test]
    fn a_connection_whose_peer_stops_answering_pings_is_redialed() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let peer = std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async {
                    let accept = || {
                        let (socket, _) = listener.accept().unwrap();
                        socket.set_nonblocking(true).unwrap();
                        tokio::net::TcpStream::from_std(socket).unwrap()
                    };
                    // The first peer completes the handshake, then goes silent.
                    let silent = h2::server::handshake(accept()).await.unwrap();
                    let served = tokio::time::timeout(Duration::from_secs(5), serve(accept(), false)).await;
                    drop(silent);
                    drop(served);
                });
        });
        proc::block_on_until(
            async {
                // Keepalive every 100 ms, a second to answer (`settings`).
                let channel = connect(settings(addr)).await.unwrap();
                let mut client = TikvClient::new(channel);
                WorkerSleep::new(Duration::from_millis(1500)).await;
                let get = GetRequest { key: b"alive".to_vec(), ..Default::default() };
                assert_eq!(client.kv_get(get).await.unwrap().into_inner().value, b"alive");
            },
            Instant::now() + Duration::from_secs(8),
        )
        .expect("a call waited on a silent connection");
        drop(peer);
    }

    /// The batch stream recovers when the server drops its connection: the
    /// receive loop fails, the connection is dialed again, a new raw stream
    /// opens on it, and the next batched Get is answered there.
    #[test]
    fn a_batch_stream_recovers_after_the_server_drops_the_connection() {
        use tikv_client::tikv::{Client as _, KvConnect as _, TikvConnect};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let peer = std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async {
                    for lifetime in [Duration::from_millis(300), Duration::from_secs(5)] {
                        let (socket, _) = listener.accept().unwrap();
                        socket.set_nonblocking(true).unwrap();
                        let socket = tokio::net::TcpStream::from_std(socket).unwrap();
                        let _ = tokio::time::timeout(lifetime, serve(socket, false)).await;
                    }
                });
        });
        let mut config = tikv_client::Config::default();
        config.tikv_client.grpc_connection_count = 1;
        let connector = TikvConnect::from_config(Arc::new(tikv_client::SecurityManager::default()), &config);
        super::super::tikv_store::store_runtime().unwrap();
        proc::block_on_until(
            async {
                let client = connector.connect(&addr.to_string()).await.unwrap();
                let get = |key: &[u8]| GetRequest { key: key.to_vec(), ..Default::default() };
                let value = |reply: Box<dyn std::any::Any>| reply.downcast::<GetResponse>().unwrap().value;
                assert_eq!(value(client.dispatch(&get(b"before")).await.unwrap()), b"before");
                WorkerSleep::new(Duration::from_millis(600)).await;
                // The stream may still be reopening: retry as a caller would.
                let mut answer = None;
                for _ in 0..50 {
                    if let Ok(reply) = client.dispatch(&get(b"after")).await {
                        answer = Some(value(reply));
                        break;
                    }
                    WorkerSleep::new(Duration::from_millis(100)).await;
                }
                assert_eq!(answer.as_deref(), Some(&b"after"[..]));
                client.close();
            },
            Instant::now() + Duration::from_secs(10),
        )
        .expect("the batch stream did not recover");
        drop(peer);
    }

    #[test]
    fn refused_connect_reports_an_error() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        assert!(
            matches!(proc::block_on(connect(settings(addr))), Err(tikv_client::Error::GrpcAPI(e)) if e.code() == tonic::Code::Unavailable)
        );
    }
}
