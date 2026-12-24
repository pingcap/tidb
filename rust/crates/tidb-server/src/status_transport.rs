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

//! Owned HTTP/gRPC transport and Go status-listener cluster TLS policy.
use rustls::{
    pki_types::{CertificateDer, UnixTime},
    server::danger::{ClientCertVerified, ClientCertVerifier},
    DigitallySignedStruct, DistinguishedName, SignatureScheme,
};
use std::{
    io,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

trait Socket: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Socket for T {}
pub(crate) struct Connection(Box<dyn Socket>, crate::user_admin_handler::StatusPeer);
impl AsyncRead for Connection {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.0).poll_read(cx, buf)
    }
}
impl AsyncWrite for Connection {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut *self.0).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.0).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.0).poll_shutdown(cx)
    }
}

/// Go `http.Server.Serve` and `grpc.Server.Serve` on one listener: an accept
/// goroutine, and a goroutine per connection (its TLS handshake, then HTTP/1
/// or HTTP/2 with hyper; HTTP/2 streams are goroutines too). Runs on the
/// calling goroutine until `stop` turns true; `interrupt` wakes the accept
/// wait for it. Stopping ends every connection and incomplete handshake.
pub(crate) fn serve(
    listener: std::net::TcpListener,
    tls: Option<tokio_rustls::TlsAcceptor>,
    router: axum::Router,
    config: tidb_config::config_tree::big_sections::Status,
    stop: tokio::sync::watch::Receiver<bool>,
    interrupt: &tidb_goruntime::notify::Notify,
) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    let mut builder = hyper_util::server::conn::auto::Builder::new(tidb_go_http::rt::GoExecutor);
    // net/http serves a complete request even if its client closes the write half.
    builder.http1().half_close(true).max_buf_size(1 << 20);
    builder
        .http2()
        .timer(tidb_go_http::rt::GoTimer)
        .keep_alive_interval(std::time::Duration::from_secs(
            config.grpc_keep_alive_time as u64,
        ))
        .keep_alive_timeout(std::time::Duration::from_secs(
            config.grpc_keep_alive_timeout as u64,
        ))
        .max_concurrent_streams(config.grpc_concurrent_streams as u32)
        .initial_stream_window_size(config.grpc_initial_window_size as u32);
    listener.set_nonblocking(true)?;
    let fd = tidb_goruntime::proc::Fd::new(listener.as_raw_fd());
    loop {
        if *stop.borrow() {
            return Ok(());
        }
        let (socket, addr) = match fd.wait_io(tidb_goruntime::proc::Interest::Read, None, Some(interrupt), || listener.accept()) {
            Ok(accepted) => accepted,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        };
        let (builder, router, tls, mut stop) = (builder.clone(), router.clone(), tls.clone(), stop.clone());
        let started = tidb_goruntime::proc::go(CONNECTION_STACK, move || {
            tidb_goruntime::proc::block_on(async move {
                tokio::select! {
                    biased;
                    _ = stop.wait_for(|stopped| *stopped) => {}
                    () = serve_connection(socket, addr, tls, builder, router) => {}
                }
            });
        });
        if let Err(error) = started {
            eprintln!("status listener cannot start a connection goroutine: {error}");
        }
    }
}

/// One accepted connection: Go `req.RemoteAddr`, `StatusConnContext`'s TLS
/// state, then the connection served until it ends.
async fn serve_connection(
    socket: std::net::TcpStream,
    addr: std::net::SocketAddr,
    tls: Option<tokio_rustls::TlsAcceptor>,
    builder: hyper_util::server::conn::auto::Builder<tidb_go_http::rt::GoExecutor>,
    router: axum::Router,
) {
    let Ok(socket) = tidb_goruntime::proc::TcpStream::from_std(socket) else {
        return;
    };
    let mut peer = crate::user_admin_handler::StatusPeer { remote_addr: addr.to_string(), ..Default::default() };
    let connection = match tls {
        // A bad TLS client ends only its own connection.
        Some(tls) => match tls.accept(socket).await {
            Ok(socket) => {
                peer.tls = true;
                peer.client_common_name = client_cert_common_name(socket.get_ref().1.peer_certificates());
                Connection(Box::new(socket), peer)
            }
            Err(_) => return,
        },
        None => Connection(Box::new(socket), peer),
    };
    let service = hyper_util::service::TowerToHyperService::new(
        router.layer(axum::Extension(connection.1.clone())),
    );
    let _ = builder.serve_connection(hyper_util::rt::TokioIo::new(connection), service).await;
}

/// A connection goroutine's stack (reserved, committed as touched): the
/// HTTP handlers run on it.
const CONNECTION_STACK: usize = 8 << 20;

/// Go `clientCertCommonName`: the verified leaf certificate's subject CN.
fn client_cert_common_name(certificates: Option<&[CertificateDer<'_>]>) -> String {
    certificates
        .and_then(|certificates| certificates.first())
        .and_then(|leaf| x509_parser::parse_x509_certificate(leaf.as_ref()).ok())
        .and_then(|(_, cert)| cert.subject().iter_common_name().next().and_then(|cn| cn.as_str().ok().map(str::to_owned)))
        .unwrap_or_default()
}

pub(crate) fn tls_acceptor(
    security: &tidb_pd_client::ClusterSecurity,
) -> io::Result<Option<tokio_rustls::TlsAcceptor>> {
    Ok(server_tls_config(security)?.map(tokio_rustls::TlsAcceptor::from))
}

/// Go `Security.ToTLSConfig` as a server reads it: `None` without a cluster
/// CA.
pub(crate) fn server_tls_config(
    security: &tidb_pd_client::ClusterSecurity,
) -> io::Result<Option<Arc<rustls::ServerConfig>>> {
    if !security.is_tls_enabled() {
        return Ok(None);
    }
    let certs = |path: &str| -> io::Result<Vec<CertificateDer<'static>>> {
        rustls_pemfile::certs(&mut io::BufReader::new(std::fs::File::open(path)?)).collect()
    };
    let mut roots = rustls::RootCertStore::empty();
    for cert in certs(security.ca_path())? {
        roots.add(cert).map_err(io::Error::other)?;
    }
    if roots.is_empty() {
        return Err(io::Error::other("empty cluster CA certificates"));
    }
    let builder = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(io::Error::other)?;
    // Go ToTLSConfig has NoClientCert unless SetCNChecker installs an allowlist.
    let builder = if security.verify_cn().is_empty() {
        builder.with_no_client_auth()
    } else {
        let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
            Arc::new(roots),
            Arc::new(rustls::crypto::ring::default_provider()),
        )
        .build()
        .map_err(io::Error::other)?;
        builder.with_client_cert_verifier(Arc::new(CommonNames {
            verifier,
            names: security
                .verify_cn()
                .iter()
                .map(|s| s.trim().to_owned())
                .collect(),
        }))
    };
    let key = rustls_pemfile::private_key(&mut io::BufReader::new(std::fs::File::open(
        security.key_path(),
    )?))?
    .ok_or_else(|| io::Error::other("missing cluster private key"))?;
    let mut config = builder
        .with_single_cert(certs(security.cert_path())?, key)
        .map_err(io::Error::other)?;
    config.alpn_protocols = vec![b"http/1.1".to_vec(), b"h2".to_vec()];
    Ok(Some(Arc::new(config)))
}

#[derive(Debug)]
struct CommonNames {
    verifier: Arc<dyn ClientCertVerifier>,
    names: Vec<String>,
}
impl ClientCertVerifier for CommonNames {
    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        self.verifier.root_hint_subjects()
    }
    fn verify_client_cert(
        &self,
        end: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        now: UnixTime,
    ) -> Result<ClientCertVerified, rustls::Error> {
        let verified = self.verifier.verify_client_cert(end, intermediates, now)?;
        let (_, cert) = x509_parser::parse_x509_certificate(end.as_ref())
            .map_err(|_| rustls::Error::General("invalid client certificate".into()))?;
        if cert
            .subject()
            .iter_common_name()
            .filter_map(|cn| cn.as_str().ok())
            .any(|cn| self.names.iter().any(|allowed| allowed == cn))
        {
            Ok(verified)
        } else {
            Err(rustls::Error::General(
                "client certificate common name is not in cluster-verify-cn".into(),
            ))
        }
    }
    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        self.verifier
            .verify_tls12_signature(message, cert, signature)
    }
    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        self.verifier
            .verify_tls13_signature(message, cert, signature)
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.verifier.supported_verify_schemes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        io::{Read, Write},
        net::TcpStream,
        path::Path,
        time::Duration,
    };
    use tidb_pd_client::ClusterSecurity;

    /// Go `TestStatusServerClose`: shutdown closes a status connection that
    /// has not finished its protocol prefix (silent TCP, a partial HTTP
    /// request, a silent TLS handshake) rather than leaving it open.
    #[test]
    fn test_status_server_close() {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../tidb-pd-client/testdata/tls");
        for (name, tls, prefix) in [
            ("silent TCP", false, &b""[..]),
            ("partial HTTP", false, &b"GET"[..]),
            ("silent TLS", true, &b""[..]),
        ] {
            let security = if tls {
                ClusterSecurity::new(
                    dir.join("ca.crt").display().to_string(),
                    dir.join("server.crt").display().to_string(),
                    dir.join("server.key").display().to_string(),
                    vec![],
                )
            } else {
                ClusterSecurity::default()
            };
            let server = crate::http_status::start_status_listener_with_routes(
                "127.0.0.1",
                0,
                Arc::new(crate::sql_node::ConnectionTracker::default()),
                "test".into(),
                "test".into(),
                crate::http_status::StatusRoutes { security, ..Default::default() },
            )
            .unwrap();
            let mut conn = TcpStream::connect(server.local_addr()).unwrap();
            conn.write_all(prefix).unwrap();
            // Let the server accept the connection and start reading it.
            tidb_goruntime::proc::sleep(Duration::from_millis(200));
            let (closed_tx, closed_rx) = tidb_goruntime::chan::unbounded();
            std::thread::spawn(move || {
                drop(server);
                let _ = closed_tx.send(());
            });
            closed_rx
                .recv_timeout(Duration::from_secs(5))
                .unwrap_or_else(|_| panic!("{name}: status shutdown did not finish"));
            conn.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
            match conn.read(&mut [0_u8; 1]) {
                Ok(0) => {}
                Ok(n) => panic!("{name}: read {n} bytes from a closed status server"),
                Err(error) => assert!(
                    !matches!(error.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut),
                    "{name}: shutdown left the status connection open"
                ),
            }
        }
    }

    #[test]
    fn peer_host_batch_cluster_tls_http_grpc_cn_and_shutdown() {
        crate::standby_node::SERVER_HEALTH.store(true, std::sync::atomic::Ordering::Release);
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../tidb-pd-client/testdata/tls");
        let pem = |name: &str| std::fs::read(dir.join(name)).unwrap();
        let certs = |name: &str| {
            rustls_pemfile::certs(&mut pem(name).as_slice())
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
        };
        let key = |name: &str| {
            rustls_pemfile::private_key(&mut pem(name).as_slice())
                .unwrap()
                .unwrap()
        };
        let store = tidb_session::Session::new();
        let mut roots = rustls::RootCertStore::empty();
        for cert in certs("ca.crt") {
            roots.add(cert).unwrap();
        }
        for (names, client_identity, allowed) in [
            (vec![], false, true),
            (vec![" tidb-test-client ".to_owned()], true, true),
            (vec!["tidb-test-client".to_owned()], false, false),
            (vec!["other-client".to_owned()], true, false),
        ] {
            let security = ClusterSecurity::new(
                dir.join("ca.crt").display().to_string(),
                dir.join("server.crt").display().to_string(),
                dir.join("server.key").display().to_string(),
                names,
            );
            let server = crate::http_status::start_status_listener_with_routes(
                "127.0.0.1",
                0,
                Arc::new(crate::sql_node::ConnectionTracker::default()),
                "test".into(),
                "test".into(),
                crate::http_status::StatusRoutes {
                    security,
                    peer: Some(crate::peer_rpc::PeerService::new(
                        crate::peer_rpc::store_sessions(&store),
                        Default::default(),
                        Default::default(),
                        None,
                    )),
                    ..Default::default()
                },
            )
            .unwrap();
            let builder = rustls::ClientConfig::builder_with_provider(Arc::new(
                rustls::crypto::ring::default_provider(),
            ))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots.clone());
            let mut config = if client_identity {
                builder
                    .with_client_auth_cert(certs("client.crt"), key("client.key"))
                    .unwrap()
            } else {
                builder.with_no_client_auth()
            };
            config.alpn_protocols = vec![b"http/1.1".to_vec()];
            let conn =
                rustls::ClientConnection::new(Arc::new(config), "localhost".try_into().unwrap())
                    .unwrap();
            let socket = TcpStream::connect(server.local_addr()).unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            socket
                .set_write_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            let mut stream = rustls::StreamOwned::new(conn, socket);
            let response = (|| -> io::Result<String> {
                stream.write_all(
                    b"GET /status HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
                )?;
                let mut response = String::new();
                // Rustls may report missing close_notify after the complete HTTP response.
                let result = stream.read_to_string(&mut response);
                if !response.starts_with("HTTP/1.1 200") {
                    result?;
                }
                Ok(response)
            })();
            assert_eq!(
                response.is_ok_and(|r| r.starts_with("HTTP/1.1 200")),
                allowed
            );
            if allowed {
                let runtime = tokio::runtime::Runtime::new().unwrap();
                runtime.block_on(async {
                    let mut tls = tonic::transport::ClientTlsConfig::new()
                        .ca_certificate(tonic::transport::Certificate::from_pem(pem("ca.crt")))
                        .domain_name("localhost");
                    if client_identity {
                        tls = tls.identity(tonic::transport::Identity::from_pem(
                            pem("client.crt"),
                            pem("client.key"),
                        ));
                    }
                    let channel = tonic::transport::Endpoint::from_shared(format!(
                        "https://{}",
                        server.local_addr()
                    ))
                    .unwrap()
                    .tls_config(tls)
                    .unwrap()
                    .connect()
                    .await
                    .unwrap();
                    let response = tidb_proto::tikvpb::tikv_client::TikvClient::new(channel)
                        .coprocessor(tidb_proto::coprocessor::Request::default())
                        .await
                        .unwrap()
                        .into_inner();
                    assert!(response.other_error.contains("unsupported request type"));
                });
            }
            let address = server.local_addr();
            // An unfinished handshake is owned by the listener and must not stall drop.
            let _unfinished = TcpStream::connect(address).unwrap();
            drop(stream);
            drop(server);
            assert!(std::net::TcpListener::bind(address).is_ok());
        }
    }
}
