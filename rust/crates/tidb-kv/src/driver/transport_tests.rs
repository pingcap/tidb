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

//! The goroutine HTTP/2 transport (`tidb-grpc-transport`) as the store wires
//! it: TiKV calls, raw batch streams, TLS, redials and keepalive.
use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use hyper::Request;
use tidb_goruntime::proc::{self, WorkerSleep};
use tidb_grpc_transport::{connect, connect_lazy, install};
use tikv_client::go::transport::Settings;
use tonic::Status;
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

/// Callers that wait for one dial go on together once it is done (grpc-go's
/// picker wakes every blocked RPC): one whose goroutine has not run yet
/// holds nobody up. The connection used to be handed from caller to caller,
/// so with 256 sessions asking PD for a region at a server's start the last
/// one waited for the scheduling of the 255 before it (up to 45 ms).
#[test]
fn callers_waiting_for_a_dial_do_not_wait_for_each_other() {
    let (addr, peer) = peer(None);
    let channel = connect_lazy(settings(addr));
    proc::block_on_until(
        async {
            let call = |key: &'static [u8]| {
                let mut client = TikvClient::new(channel.clone());
                Box::pin(async move {
                    client.kv_get(GetRequest { key: key.to_vec(), ..Default::default() }).await.unwrap().into_inner().value
                })
            };
            let (mut first, mut unscheduled, mut last) = (call(b"first"), call(b"unscheduled"), call(b"last"));
            // All three ask, in this order, before the dial is done.
            std::future::poll_fn(|cx| {
                assert!(first.as_mut().poll(cx).is_pending());
                assert!(unscheduled.as_mut().poll(cx).is_pending());
                assert!(last.as_mut().poll(cx).is_pending());
                std::task::Poll::Ready(())
            })
            .await;
            assert_eq!(first.await, b"first");
            assert_eq!(last.await, b"last");
            assert_eq!(unscheduled.await, b"unscheduled");
        },
        Instant::now() + Duration::from_secs(5),
    )
    .expect("a caller waited for another caller");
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

    super::tikv_store::store_runtime().unwrap();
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
                let get = async |key| {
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
                };
                // The first Get starts the dial of the worker's pool and is
                // served on the store's own connection meanwhile.
                get(1).await;
                assert_eq!(tikv_client::raw_batch_streams_opened(), 1);
                while tikv_client::raw_batch_streams_opened() == 1 {
                    get(2).await;
                }
                for key in [3, 4] {
                    get(key).await;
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
    // One store connection plus one worker connection, kept for every Get
    // after its dial.
    assert_eq!(peer.join().unwrap(), 2);
    // Each writes its batch stream on the connection itself (a raw stream),
    // not through tonic's.
    assert_eq!(tikv_client::raw_batch_streams_opened(), 2);
}

fn tls_dir() -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../tidb-pd-client/testdata/tls")
}

/// A server that requires a client certificate of the test CA.
fn mutual_tls_acceptor() -> tokio_rustls::TlsAcceptor {
    let dir = tls_dir();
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
    tokio_rustls::TlsAcceptor::from(Arc::new(server))
}

#[test]
fn embedded_store_batches_gets_over_mutual_tls() {
    use tikv_client::tikv::{Client as _, KvConnect as _, TikvConnect};
    let dir = tls_dir();
    let (addr, peer) = peer(Some(mutual_tls_acceptor()));
    let security = tikv_client::SecurityManager::load(
        dir.join("ca.crt"),
        dir.join("client.crt"),
        dir.join("client.key"),
    )
    .unwrap();
    let mut config = tikv_client::Config::default();
    config.tikv_client.grpc_connection_count = 1;
    let connector = TikvConnect::from_config(Arc::new(security), &config);
    super::tikv_store::store_runtime().unwrap();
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

/// Go `Security.ToTLSConfig`'s `GetClientCertificate` loads the key pair for
/// every handshake: a connection dialed after the files changed presents the
/// new certificate.
#[test]
fn a_redial_presents_the_renewed_client_certificate() {
    use tikv_client::tikv::{Client as _, KvConnect as _, TikvConnect};
    let files = tempfile::tempdir().unwrap();
    let install = |name: &str| {
        for ext in ["crt", "key"] {
            std::fs::copy(tls_dir().join(format!("{name}.{ext}")), files.path().join(ext)).unwrap();
        }
    };
    let leaf = |name: &str| {
        let pem = std::fs::read(tls_dir().join(name)).unwrap();
        let certificate = rustls_pemfile::certs(&mut pem.as_slice()).next().unwrap().unwrap();
        certificate
    };
    install("client");
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let peer = std::thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
            let mut presented = Vec::new();
            for lifetime in [Duration::from_millis(300), Duration::from_secs(2)] {
                let (socket, _) = listener.accept().unwrap();
                socket.set_nonblocking(true).unwrap();
                let socket = tokio::net::TcpStream::from_std(socket).unwrap();
                let socket = mutual_tls_acceptor().accept(socket).await.unwrap();
                presented.push(socket.get_ref().1.peer_certificates().unwrap()[0].clone().into_owned());
                let _ = tokio::time::timeout(lifetime, serve(socket, true)).await;
            }
            presented
        })
    });
    let security =
        tikv_client::SecurityManager::load(tls_dir().join("ca.crt"), files.path().join("crt"), files.path().join("key"))
            .unwrap();
    let mut config = tikv_client::Config::default();
    config.tikv_client.grpc_connection_count = 1;
    let connector = TikvConnect::from_config(Arc::new(security), &config);
    super::tikv_store::store_runtime().unwrap();
    proc::block_on_until(
        async {
            let client = connector.connect(&addr.to_string()).await.unwrap();
            let get = GetRequest { key: b"key".to_vec(), ..Default::default() };
            client.dispatch(&get).await.unwrap();
            install("server");
            WorkerSleep::new(Duration::from_millis(600)).await;
            client.dispatch(&get).await.unwrap();
            client.close();
        },
        Instant::now() + Duration::from_secs(8),
    )
    .expect("the redial stalled");
    assert_eq!(peer.join().unwrap(), [leaf("client.crt"), leaf("server.crt")]);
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
    super::tikv_store::store_runtime().unwrap();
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
    super::tikv_store::store_runtime().unwrap();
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
