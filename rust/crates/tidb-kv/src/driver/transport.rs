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

//! TiKV store HTTP/2 connections. The generated Tonic stubs accept a
//! Service over gRPC bodies. Building Hyper directly here lets the Go
//! scheduler drive the socket, HTTP/2 tasks and keepalive clock together.

use std::future::Future;
use std::net::{IpAddr, SocketAddr, ToSocketAddrs};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use hyper::client::conn::http2::{Builder, SendRequest};
use hyper::rt::{Executor, Sleep, Timer};
use hyper::{header, Request, Response, Uri};
use hyper_util::rt::TokioIo;
use rustls::pki_types::ServerName;
use tidb_goruntime::proc::{self, TcpStream, WorkerSleep};
use tikv_client::go::transport::{self, Channel, Settings, Tls, Transport};
use tokio::sync::Mutex;
use tokio_rustls::TlsConnector;
use tonic::{body::Body, Status};

pub(super) fn install() {
    transport::install(Transport {
        connect: |settings| Box::pin(connect(settings)),
        spawn: proc::spawn_io,
        background: || {
            proc::background_runtime()
                .map(|runtime| runtime.handle().clone())
                .map_err(|err| tikv_client::Error::StringError(err.to_string()))
        },
        sleep: proc::sleep_on_worker,
    });
}

/// Hyper drives the connection and its request bodies as separate tasks.
/// Poll them together so the h2 stream lock stays local even if an idle
/// worker steals the connection. Other connections can run in parallel.
#[derive(Clone)]
struct Scheduler(futures::channel::mpsc::UnboundedSender<tikv_client::go::Job>);

impl Scheduler {
    fn new() -> Self {
        use futures::StreamExt;
        let (tx, rx) = futures::channel::mpsc::unbounded::<tikv_client::go::Job>();
        proc::spawn_io(rx.for_each_concurrent(None, |task| task));
        Self(tx)
    }
}

impl<F> Executor<F> for Scheduler
where
    F: Future<Output = ()> + Send + 'static,
{
    fn execute(&self, future: F) {
        // The receiver lives until all executor handles and tasks are gone.
        self.0
            .unbounded_send(Box::pin(future))
            .expect("live HTTP/2 connection executor");
    }
}

struct Alarm(WorkerSleep);

impl Future for Alarm {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        Pin::new(&mut self.0).poll(cx)
    }
}

impl Sleep for Alarm {}

impl Timer for Scheduler {
    fn sleep(&self, wait: Duration) -> Pin<Box<dyn Sleep>> {
        Box::pin(Alarm(WorkerSleep::new(wait)))
    }

    fn sleep_until(&self, deadline: Instant) -> Pin<Box<dyn Sleep>> {
        self.sleep(deadline.saturating_duration_since(Instant::now()))
    }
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
        return Err(Status::unavailable("no valid TiKV CA certificates"));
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
                .ok_or_else(|| Status::unavailable("missing TiKV client key"))?;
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
/// sender is closed, never replay an RPC that might have reached the store.
struct Dialer {
    origin: Uri,
    tls: Option<TlsConnector>,
    builder: Builder<Scheduler>,
    timeout: Duration,
}

impl Dialer {
    async fn dial(&self) -> Result<SendRequest<Body>, Status> {
        tokio::select! {
            biased;
            result = self.handshake() => result,
            () = WorkerSleep::new(self.timeout) => Err(Status::deadline_exceeded("TiKV dial timed out")),
        }
    }

    async fn handshake(&self) -> Result<SendRequest<Body>, Status> {
        let host = self
            .origin
            .host()
            .ok_or_else(|| Status::invalid_argument("missing TiKV host"))?
            .trim_matches(['[', ']']);
        let port = self
            .origin
            .port_u16()
            .unwrap_or(if self.tls.is_some() { 443 } else { 80 });
        let socket = match host.parse::<IpAddr>() {
            Ok(ip) => TcpStream::connect(SocketAddr::new(ip, port))
                .await
                .map_err(unavailable)?,
            Err(_) => {
                // Only name resolution uses the background blocking pool.
                let name = host.to_owned();
                let addrs = proc::background_runtime()
                    .map_err(unavailable)?
                    .spawn_blocking(move || (name, port).to_socket_addrs())
                    .await
                    .map_err(unavailable)?
                    .map_err(unavailable)?;
                let mut result = Err(Status::unavailable("no addresses for TiKV host"));
                for addr in addrs {
                    result = TcpStream::connect(addr).await.map_err(unavailable);
                    if result.is_ok() {
                        break;
                    }
                }
                result?
            }
        };
        if let Some(tls) = &self.tls {
            let name = ServerName::try_from(host.to_owned()).map_err(unavailable)?;
            let stream = tls.connect(name, socket).await.map_err(unavailable)?;
            if stream.get_ref().1.alpn_protocol() != Some(b"h2") {
                return Err(Status::unavailable("TiKV did not negotiate h2"));
            }
            self.start(stream).await
        } else {
            self.start(socket).await
        }
    }

    async fn start<I: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static>(
        &self,
        io: I,
    ) -> Result<SendRequest<Body>, Status> {
        // TokioIo only adapts the I/O traits. TcpStream is registered in
        // tidb-goruntime and the HTTP/2 driver is an ordinary Send future.
        let (sender, connection) = self
            .builder
            .handshake(TokioIo::new(io))
            .await
            .map_err(unavailable)?;
        proc::spawn_io(async move {
            // Driver errors reach the in-flight requests via their senders.
            let _ = connection.await;
        });
        Ok(sender)
    }
}

struct Slot {
    dialer: Dialer,
    sender: Mutex<SendRequest<Body>>,
}

impl Slot {
    async fn send(&self, mut req: Request<Body>) -> Result<Response<Body>, Status> {
        let mut uri = req.uri().clone().into_parts();
        uri.scheme = self.dialer.origin.scheme().cloned();
        uri.authority = self.dialer.origin.authority().cloned();
        *req.uri_mut() = Uri::from_parts(uri).map_err(unavailable)?;
        req.headers_mut()
            .entry(header::USER_AGENT)
            .or_insert(header::HeaderValue::from_static("tonic/0.14.6"));
        let mut sender = {
            let mut sender = self.sender.lock().await;
            if sender.is_closed() {
                *sender = self.dialer.dial().await?;
            }
            sender.clone()
        };
        sender.ready().await.map_err(unavailable)?;
        sender
            .send_request(req)
            .await
            .map(|res| res.map(Body::new))
            .map_err(unavailable)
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

async fn connect(settings: Settings) -> tikv_client::Result<Channel> {
    let scheduler = Scheduler::new();
    let mut builder = Builder::new(scheduler.clone());
    builder
        .timer(scheduler)
        .initial_stream_window_size(settings.stream_window)
        .initial_connection_window_size(settings.connection_window)
        .keep_alive_interval(settings.keepalive)
        .keep_alive_timeout(settings.keepalive_timeout);
    let dialer = Dialer {
        origin: settings.origin,
        tls: settings.tls.map(tls_connector).transpose()?,
        builder,
        timeout: settings.dial_timeout,
    };
    let sender = Mutex::new(dialer.dial().await?);
    let slot = Arc::new(Slot { dialer, sender });
    Ok(Channel::Shared(Arc::new(move |req| {
        let slot = Arc::clone(&slot);
        Box::pin(async move {
            let response = match grpc_timeout(&req) {
                None => slot.send(req).await,
                Some(timeout) => tokio::select! {
                    biased;
                    result = slot.send(req) => result,
                    () = WorkerSleep::new(timeout) => Err(Status::deadline_exceeded("TiKV RPC timed out")),
                },
            };
            response.map_err(Into::into)
        })
    })))
}

#[cfg(test)]
mod tests {
    use super::*;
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
