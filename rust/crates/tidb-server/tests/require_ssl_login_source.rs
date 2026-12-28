// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

//! The two TLS admission rules, over a real socket with real TLS.
//!
//! Go applies them in two different places and this pins both:
//!
//! * `require_secure_transport` (`server/conn.go` line 669) is process-wide
//!   and fires BEFORE the account is looked up, with errno 3159.
//! * an account's own `REQUIRE SSL` (`privileges.go`'s `checkSSL`, line 795)
//!   is per-account, fires inside `ConnectionVerification` before the
//!   password comparison, and reports the SAME generic 1045 a wrong password
//!   does -- so a client learns nothing about why.
//!
//! Measured against a real TiDB in this checkout:
//!
//! ```text
//! CREATE USER 'ssl'@'%' REQUIRE SSL   mysql.global_priv.PRIV {"ssl_type":1}
//! CREATE USER 'plain'@'%'             {}
//! ALTER USER 'plain'@'%' REQUIRE SSL  {"ssl_type":1}
//! ALTER USER 'plain'@'%' REQUIRE NONE {}
//! SHOW CREATE USER 'ssl'@'%'          ... REQUIRE SSL ...
//! ```
//!
//! Every certificate here is generated into the test's own temporary
//! directory and removed with it.

#![allow(missing_docs)]

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use sha1::{Digest, Sha1};
use tidb_mysql::consts::{
    ClientConnectWithDB, ClientDeprecateEOF, ClientPluginAuth, ClientProtocol41, ClientSSL,
    ClientSecureConnection,
};
use tidb_protocol::PacketReader;
use tidb_protocol::PacketWriter;
use tidb_mysql::consts::ComQuit;
use tidb_protocol::DEFAULT_MAX_ALLOWED_PACKET;
use tidb_server::{serve_mysql_connection_with_tls, ConfiguredUserStore, ConnectionCancellation, ConnectionExit, ConnectionTracker, MysqlServerTls, QueryResult, QuerySession, QuerySessionFactory, SessionContext};
use tidb_terror::MysqlError;
use tidb_privilege::encode_password;
use tidb_privilege::loaded::LoadedUser;
use tidb_domain::global_sysvars::GlobalSysvars;

const NATIVE: &str = "mysql_native_password";

/// A fixture session; `SELECT SLEEP(n)` stands for a statement that polls
/// its SQL killer, as an executor does, for `n` seconds.
struct Session {
    killer: Arc<tidb_sqlkiller::SqlKiller>,
    interrupted: Arc<std::sync::atomic::AtomicBool>,
}

impl QuerySession for Session {
    fn sql_killer(&self) -> Option<Arc<tidb_sqlkiller::SqlKiller>> {
        Some(Arc::clone(&self.killer))
    }

    fn parse_statement(&mut self, sql: &str) -> Result<tidb_ast::Stmt, MysqlError> {
        // A fixture session takes any command text; one that is not SQL
        // stands as a plain statement.
        Ok(tidb_parser::parse(sql)
            .unwrap_or_else(|_| tidb_parser::parse("SELECT 1").expect("a statement")))
    }

    fn execute_stmt<'a>(
        &'a mut self,
        sql: &str,
        _stmt: &tidb_ast::Stmt,
    ) -> Result<Option<QueryResult<'a>>, MysqlError> {
        if sql.starts_with("use ") {
            return Err(MysqlError::new(1049, *b"42000", "Unknown database"));
        }
        let seconds: u64 = sql
            .to_ascii_uppercase()
            .strip_prefix("SELECT SLEEP(")
            .and_then(|rest| rest.strip_suffix(')'))
            .and_then(|seconds| seconds.parse().ok())
            .unwrap_or_else(|| panic!("{sql}"));
        let started = std::time::Instant::now();
        while started.elapsed() < std::time::Duration::from_secs(seconds) {
            if let Some(error) = self.killer.handle_signal() {
                self.interrupted.store(true, std::sync::atomic::Ordering::SeqCst);
                return Err(tidb_terror::MysqlError::from_terror(&error));
            }
            tidb_goruntime::proc::sleep(std::time::Duration::from_millis(5));
        }
        Ok(None)
    }
}

#[derive(Default)]
struct Factory {
    interrupted: Arc<std::sync::atomic::AtomicBool>,
}

impl QuerySessionFactory for Factory {
    type Session = Session;

    fn open_session(&self, _context: SessionContext) -> Result<Self::Session, MysqlError> {
        Ok(Session {
            killer: Arc::default(),
            interrupted: Arc::clone(&self.interrupted),
        })
    }
}

/// Two accounts on one registry: one that requires TLS and one that does
/// not, so every assertion below has its own control on the same server.
fn store(global_vars: GlobalSysvars) -> ConfiguredUserStore {
    // `CREATE USER secure ... REQUIRE SSL` writes `mysql.global_priv`'s
    // `{"ssl_type":1}` (Go `SslTypeAny`).
    let rows = tidb_privilege::loaded::ClusterPrivileges {
        users: vec![
            LoadedUser::new("secure", "%", "mysql_native_password", &encode_password("pw")),
            LoadedUser::new("open", "%", "mysql_native_password", &encode_password("pw")),
        ],
        global_priv: vec![tidb_privilege::loaded::LoadedGlobalPriv {
            host: "%".to_owned(),
            user: "secure".to_owned(),
            priv_json: r#"{"ssl_type":1}"#.to_owned(),
        }],
        ..Default::default()
    };
    ConfiguredUserStore::from_accounts(tidb_privilege::load::registry_from_cluster(&rows).registry)
        .with_global_vars(global_vars)
}

fn native_response(password: &[u8], salt: &[u8]) -> [u8; 20] {
    let stage_one = Sha1::digest(password);
    let stage_two = Sha1::digest(stage_one);
    let mut challenge = Sha1::new();
    challenge.update(salt);
    challenge.update(stage_two);
    let challenge = challenge.finalize();
    let mut response = [0; 20];
    for index in 0..response.len() {
        response[index] = stage_one[index] ^ challenge[index];
    }
    response
}

fn handshake_salt(initial: &[u8]) -> [u8; 20] {
    let version_end = initial[1..]
        .iter()
        .position(|byte| *byte == 0)
        .map(|offset| offset + 1)
        .unwrap();
    let first = version_end + 1 + 4;
    let second = first + 8 + 1 + 2 + 1 + 2 + 2 + 1 + 10;
    let mut salt = [0; 20];
    salt[..8].copy_from_slice(&initial[first..first + 8]);
    salt[8..].copy_from_slice(&initial[second..second + 12]);
    salt
}

fn base_capabilities(with_ssl: bool) -> u32 {
    let base = ClientProtocol41
        | ClientSecureConnection
        | ClientPluginAuth
        | ClientDeprecateEOF;
    if with_ssl {
        base | ClientSSL
    } else {
        base
    }
}

/// `user` may name an initial database after a `/`.
fn handshake_response(user: &str, auth: &[u8], with_ssl: bool) -> Vec<u8> {
    let (user, database) = user.split_once('/').map_or((user, None), |(user, database)| (user, Some(database)));
    let mut capabilities = base_capabilities(with_ssl);
    if database.is_some() {
        capabilities |= ClientConnectWithDB;
    }
    let mut response = Vec::new();
    response.extend_from_slice(&capabilities.to_le_bytes());
    response.extend_from_slice(&(DEFAULT_MAX_ALLOWED_PACKET as u32).to_le_bytes());
    response.push(46);
    response.extend_from_slice(&[0; 23]);
    response.extend_from_slice(user.as_bytes());
    response.push(0);
    response.push(u8::try_from(auth.len()).unwrap());
    response.extend_from_slice(auth);
    if let Some(database) = database {
        response.extend_from_slice(database.as_bytes());
        response.push(0);
    }
    response.extend_from_slice(NATIVE.as_bytes());
    response.push(0);
    response
}

/// The truncated `SSLRequest` a client sends to ask for the upgrade: the
/// handshake-response header and nothing after it.
fn ssl_request() -> Vec<u8> {
    let mut request = Vec::new();
    request.extend_from_slice(&base_capabilities(true).to_le_bytes());
    request.extend_from_slice(&(DEFAULT_MAX_ALLOWED_PACKET as u32).to_le_bytes());
    request.push(46);
    request.extend_from_slice(&[0; 23]);
    request
}

struct Server {
    address: SocketAddr,
    directory: PathBuf,
    worker: std::thread::JoinHandle<tidb_server::ConnectionReport>,
    cert_path: PathBuf,
    interrupted: Arc<std::sync::atomic::AtomicBool>,
}

fn serve(label: &str, users: ConfiguredUserStore) -> Server {
    let directory = temporary_directory(label);
    let (cert_path, key_path) = write_self_signed_pem(&directory);
    let tls = MysqlServerTls::from_pem_files(&cert_path, &key_path).expect("load material");
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let factory = Factory::default();
    let interrupted = Arc::clone(&factory.interrupted);
    let worker = std::thread::spawn(move || {
        let (stream, peer_addr) = listener.accept().unwrap();
        serve_mysql_connection_with_tls(
            stream,
            peer_addr,
            ConnectionCancellation::default(),
            &factory,
            &users,
            &Arc::new(ConnectionTracker::default()),
            DEFAULT_MAX_ALLOWED_PACKET,
            Some(&tls),
        )
        .unwrap()
    });
    Server {
        address,
        directory,
        worker,
        cert_path,
        interrupted,
    }
}

/// Runs a plaintext login and returns the server's reply packet verbatim.
fn login_plaintext(address: SocketAddr, user: &str, password: &[u8]) -> Vec<u8> {
    let mut client = TcpStream::connect(address).unwrap();
    let mut reader = PacketReader::new(client.try_clone().unwrap());
    reader.set_sequence(0);
    let salt = handshake_salt(&reader.read_packet().unwrap());
    let mut writer = PacketWriter::with_sequence(&mut client, 1);
    writer
        .write_packet(&handshake_response(
            user,
            &native_response(password, &salt),
            false,
        ))
        .unwrap();
    writer.flush().unwrap();
    reader.set_sequence(2);
    reader.read_packet().unwrap()
}

/// Runs the real TLS upgrade and then the login over the encrypted stream,
/// returning the server's reply packet.
fn login_over_tls(address: SocketAddr, cert_path: &Path, user: &str, password: &[u8]) -> Vec<u8> {
    let (mut connection, mut socket, payload) = open_tls_session(address, cert_path, user, password);
    if payload[0] == 0 {
        // A successful login: close politely so the server reports Quit.
        let mut stream = rustls::Stream::new(&mut connection, &mut socket);
        let mut framed = Vec::new();
        let mut writer = PacketWriter::with_sequence(&mut framed, 0);
        writer.write_packet(&[ComQuit]).unwrap();
        writer.flush().unwrap();
        let _ = stream.write_all(&framed);
        let _ = stream.flush();
    }
    payload
}

/// The TLS login of [`login_over_tls`], leaving the session open: the
/// client's TLS state, its socket and the server's reply packet.
fn open_tls_session(
    address: SocketAddr,
    cert_path: &Path,
    user: &str,
    password: &[u8],
) -> (rustls::ClientConnection, TcpStream, Vec<u8>) {
    let mut socket = TcpStream::connect(address).unwrap();
    let mut plain_reader = PacketReader::new(socket.try_clone().unwrap());
    plain_reader.set_sequence(0);
    let salt = handshake_salt(&plain_reader.read_packet().unwrap());
    // The SSLRequest goes out in the clear; everything after it is encrypted.
    let mut writer = PacketWriter::with_sequence(&mut socket, 1);
    writer.write_packet(&ssl_request()).unwrap();
    writer.flush().unwrap();

    let mut connection = client_session(cert_path);
    let mut stream = rustls::Stream::new(&mut connection, &mut socket);
    // The full HandshakeResponse41 is repeated over TLS, and the sequence
    // continues across the upgrade -- which is why the reply is sequence 3.
    let mut framed = Vec::new();
    {
        let mut writer = PacketWriter::with_sequence(&mut framed, 2);
        writer
            .write_packet(&handshake_response(
                user,
                &native_response(password, &salt),
                true,
            ))
            .unwrap();
        writer.flush().unwrap();
    }
    stream.write_all(&framed).unwrap();
    stream.flush().unwrap();

    let mut header = [0_u8; 4];
    stream.read_exact(&mut header).unwrap();
    let length = u32::from_le_bytes([header[0], header[1], header[2], 0]) as usize;
    let mut payload = vec![0_u8; length];
    stream.read_exact(&mut payload).unwrap();
    (connection, socket, payload)
}

/// Go `TestPacketIOReadLoopTLSCommands`: over TLS, statements are answered
/// while the connection's reader waits on the client -- a waiting reader
/// must not hold the TLS session the response is written through.
#[test]
fn statements_over_tls_are_answered_while_the_reader_waits() {
    let server = serve("tls-statements", store(GlobalSysvars::default()));
    let (mut connection, mut socket, ok) = open_tls_session(server.address, &server.cert_path, "open", b"pw");
    assert_eq!(ok[0], 0, "{ok:?}");
    let mut stream = rustls::Stream::new(&mut connection, &mut socket);
    for _ in 0..8 {
        let mut framed = Vec::new();
        let mut writer = PacketWriter::with_sequence(&mut framed, 0);
        let mut query = vec![tidb_mysql::consts::ComQuery];
        query.extend_from_slice(b"SELECT SLEEP(0)");
        writer.write_packet(&query).unwrap();
        writer.flush().unwrap();
        stream.write_all(&framed).unwrap();
        stream.flush().unwrap();
        let mut header = [0_u8; 4];
        stream.read_exact(&mut header).unwrap();
        let length = u32::from_le_bytes([header[0], header[1], header[2], 0]) as usize;
        let mut payload = vec![0_u8; length];
        stream.read_exact(&mut payload).unwrap();
        assert_eq!(payload[0], 0, "an OK packet: {payload:?}");
    }
    let mut framed = Vec::new();
    let mut writer = PacketWriter::with_sequence(&mut framed, 0);
    writer.write_packet(&[ComQuit]).unwrap();
    writer.flush().unwrap();
    stream.write_all(&framed).unwrap();
    stream.flush().unwrap();
    assert_eq!(server.worker.join().unwrap().exit, ConnectionExit::Quit);
    std::fs::remove_dir_all(&server.directory).ok();
}

/// Go f611a281c40 (the packet reader's prefetch,
/// `TestPacketIOReadLoopTLSCloseAfterReadDeadline`): a TLS client that sends
/// `close_notify` and closes its write side while its statement runs is
/// gone, and the statement's SQL killer interrupts it. A raw-socket peek
/// cannot tell: the alert record sits unread in front of the FIN. The
/// liveness probe reads it through the TLS session.
#[test]
fn a_tls_client_that_closes_mid_statement_interrupts_it() {
    let server = serve("tls-close-mid-statement", store(GlobalSysvars::default()));
    let (mut connection, mut socket, ok) = open_tls_session(server.address, &server.cert_path, "open", b"pw");
    assert_eq!(ok[0], 0, "{ok:?}");
    let mut framed = Vec::new();
    {
        let mut writer = PacketWriter::with_sequence(&mut framed, 0);
        let mut query = vec![tidb_mysql::consts::ComQuery];
        query.extend_from_slice(b"SELECT SLEEP(5)");
        writer.write_packet(&query).unwrap();
        writer.flush().unwrap();
    }
    {
        let mut stream = rustls::Stream::new(&mut connection, &mut socket);
        stream.write_all(&framed).unwrap();
        stream.flush().unwrap();
    }
    // Let the statement start before the client goes away.
    tidb_goruntime::proc::sleep(std::time::Duration::from_millis(200));
    let closed_at = std::time::Instant::now();
    connection.send_close_notify();
    while connection.wants_write() {
        connection.write_tls(&mut socket).unwrap();
    }
    socket.shutdown(std::net::Shutdown::Write).unwrap();
    server.worker.join().unwrap();
    assert!(
        server.interrupted.load(std::sync::atomic::Ordering::SeqCst),
        "the statement ran out its five seconds after the client left",
    );
    assert!(closed_at.elapsed() < std::time::Duration::from_secs(4), "{:?}", closed_at.elapsed());
    std::fs::remove_dir_all(&server.directory).ok();
}

/// Logs `user` in over plaintext and leaves the session open: the client's
/// socket and the server's reply packet.
fn open_plaintext_session(address: SocketAddr, user: &str, password: &[u8]) -> (TcpStream, Vec<u8>) {
    let mut client = TcpStream::connect(address).unwrap();
    let mut reader = PacketReader::new(client.try_clone().unwrap());
    reader.set_sequence(0);
    let salt = handshake_salt(&reader.read_packet().unwrap());
    let mut writer = PacketWriter::with_sequence(&mut client, 1);
    writer
        .write_packet(&handshake_response(user, &native_response(password, &salt), false))
        .unwrap();
    writer.flush().unwrap();
    reader.set_sequence(2);
    let reply = reader.read_packet().unwrap();
    (client, reply)
}

fn query_packet(sql: &[u8]) -> Vec<u8> {
    let mut framed = Vec::new();
    let mut writer = PacketWriter::with_sequence(&mut framed, 0);
    let mut query = vec![tidb_mysql::consts::ComQuery];
    query.extend_from_slice(sql);
    writer.write_packet(&query).unwrap();
    writer.flush().unwrap();
    framed
}

/// Go `clientConn.isConnectionAlive` over a plain socket: a client that
/// closes its write side while its statement runs is gone, and the
/// statement's SQL killer interrupts it. With `pending`, the client sends
/// its next command first (a pipelining client): the liveness probe reads
/// ahead past those bytes to the end of stream behind them, where a
/// raw-socket peek sees only pending input.
fn a_plaintext_client_that_closes_mid_statement(label: &str, pending: bool) {
    let server = serve(label, store(GlobalSysvars::default()));
    let (mut client, ok) = open_plaintext_session(server.address, "open", b"pw");
    assert_eq!(ok[0], 0, "{ok:?}");
    client.write_all(&query_packet(b"SELECT SLEEP(5)")).unwrap();
    // Let the statement start before the client goes away.
    std::thread::sleep(std::time::Duration::from_millis(200));
    let closed_at = std::time::Instant::now();
    if pending {
        client.write_all(&query_packet(b"SELECT SLEEP(0)")).unwrap();
    }
    client.shutdown(std::net::Shutdown::Write).unwrap();
    server.worker.join().unwrap();
    assert!(
        server.interrupted.load(std::sync::atomic::Ordering::SeqCst),
        "the statement ran out its five seconds after the client left",
    );
    assert!(closed_at.elapsed() < std::time::Duration::from_secs(4), "{:?}", closed_at.elapsed());
    std::fs::remove_dir_all(&server.directory).ok();
}

#[test]
fn a_plaintext_client_that_closes_mid_statement_interrupts_it() {
    a_plaintext_client_that_closes_mid_statement("plain-close-mid-statement", false);
}

#[test]
fn a_plaintext_client_that_closes_behind_a_pending_command_interrupts_its_statement() {
    a_plaintext_client_that_closes_mid_statement("plain-close-behind-command", true);
}

/// An account with `REQUIRE SSL` is refused over plaintext and admitted over
/// TLS, with the same password both times -- which is what makes this a test
/// of the transport rule and not of the password.
/// Restores the process-wide `require_secure_transport` policy when the test
/// ends. The policy lives in one process atomic
/// (`tidb_tls::REQUIRE_SECURE_TRANSPORT`) that
/// `ConfiguredUserStore::authenticate` reads for EVERY login in this test
/// binary, so a test that enables it must undo its own enable -- otherwise
/// every later plaintext-login test in the shared process sees errno 3159.
struct RestoreRequireSecureTransport(bool);

impl RestoreRequireSecureTransport {
    fn snapshot() -> Self {
        Self(tidb_tls::REQUIRE_SECURE_TRANSPORT.load(
            std::sync::atomic::Ordering::SeqCst,
        ))
    }
}

impl Drop for RestoreRequireSecureTransport {
    fn drop(&mut self) {
        tidb_tls::REQUIRE_SECURE_TRANSPORT
            .store(self.0, std::sync::atomic::Ordering::SeqCst);
    }
}

#[test]
fn a_require_ssl_account_is_refused_in_the_clear_and_admitted_over_tls() {
    let server = serve("require-ssl", store(GlobalSysvars::default()));

    let refused = login_plaintext(server.address, "secure", b"pw");
    assert_eq!(refused[0], 0xff, "an error packet: {refused:?}");
    assert_eq!(
        u16::from_le_bytes([refused[1], refused[2]]),
        1045,
        "Go's checkSSL failure reports the GENERIC access-denied, not its own errno",
    );
    assert_eq!(server.worker.join().unwrap().exit, ConnectionExit::AuthenticationRejected);

    // The same account, the same password, over TLS.
    let server = serve("require-ssl-tls", store(GlobalSysvars::default()));
    let ok = login_over_tls(server.address, &server.cert_path, "secure", b"pw");
    assert_eq!(ok[0], 0, "TLS satisfies REQUIRE SSL: {ok:?}");
    assert_eq!(server.worker.join().unwrap().exit, ConnectionExit::Quit);
    std::fs::remove_dir_all(&server.directory).ok();
}

/// Go `clientConn.addConnMetrics` runs once the client is logged in, so a
/// connection whose session is refused counts in neither TLS metric.
#[test]
fn only_a_logged_in_tls_connection_is_counted() {
    // The TLS counters start at zero only in a fresh process. Other tests
    // in this binary also log in over TLS.
    if tidb_test_isolation::isolate_process_globals() {
        return;
    }
    let counted = || {
        prometheus::gather()
            .iter()
            .filter(|family| family.name().starts_with("tidb_server_tls_"))
            .map(|family| family.get_metric().iter().map(|metric| metric.get_counter().get_value()).sum::<f64>())
            .collect::<Vec<_>>()
    };
    let server = serve("tls-refused", store(GlobalSysvars::default()));
    let refused = login_over_tls(server.address, &server.cert_path, "open/no_such_db", b"pw");
    assert_eq!(u16::from_le_bytes([refused[1], refused[2]]), 1049, "{refused:?}");
    assert_eq!(server.worker.join().unwrap().exit, ConnectionExit::SessionRejected);
    std::fs::remove_dir_all(&server.directory).ok();
    assert!(counted().iter().all(|count| *count == 0.0), "{:?}", counted());

    let server = serve("tls-counted", store(GlobalSysvars::default()));
    let ok = login_over_tls(server.address, &server.cert_path, "open", b"pw");
    assert_eq!(ok[0], 0, "{ok:?}");
    assert_eq!(server.worker.join().unwrap().exit, ConnectionExit::Quit);
    std::fs::remove_dir_all(&server.directory).ok();
    assert_eq!(counted(), [1.0, 1.0]);
}

/// The control: an account WITHOUT `REQUIRE SSL` still logs in over
/// plaintext, so the gate above is the account's requirement and not a
/// server-wide refusal that happened to fire.
#[test]
fn an_ordinary_account_still_logs_in_over_plaintext() {
    let server = serve("require-ssl-control", store(GlobalSysvars::default()));
    let ok = login_plaintext(server.address, "open", b"pw");
    assert_eq!(ok[0], 0, "no REQUIRE clause, no TLS needed: {ok:?}");
    std::fs::remove_dir_all(&server.directory).ok();
    // The connection is left open; the worker ends when the client drops.
    drop(server.worker);
}

/// `require_secure_transport = ON` refuses EVERY plaintext connection, with
/// Go's own errno 3159 -- and, unlike the per-account rule, before the
/// account is looked up at all.
#[test]
fn require_secure_transport_refuses_every_plaintext_login() {
    let global_vars = GlobalSysvars::default();
    let _restore_transport = RestoreRequireSecureTransport::snapshot();
    global_vars
        .set("require_secure_transport", "ON".to_owned())
        .expect("the sysvar exists and takes ON");
    let server = serve("secure-transport", store(global_vars.clone()));

    // `open` has no REQUIRE clause at all, so only the process-wide policy
    // can refuse it.
    let refused = login_plaintext(server.address, "open", b"pw");
    assert_eq!(refused[0], 0xff, "an error packet: {refused:?}");
    assert_eq!(u16::from_le_bytes([refused[1], refused[2]]), 3159);
    assert!(
        String::from_utf8_lossy(&refused[9..]).contains("--require_secure_transport=ON"),
        "Go's own message: {:?}",
        String::from_utf8_lossy(&refused[9..]),
    );
    assert_eq!(server.worker.join().unwrap().exit, ConnectionExit::AuthenticationRejected);
    std::fs::remove_dir_all(&server.directory).ok();

    // Over TLS the same account is admitted, which is what makes this a
    // TRANSPORT policy and not a shutdown.
    let server = serve("secure-transport-tls", store(global_vars));
    let ok = login_over_tls(server.address, &server.cert_path, "open", b"pw");
    assert_eq!(ok[0], 0, "TLS satisfies require_secure_transport: {ok:?}");
    assert_eq!(server.worker.join().unwrap().exit, ConnectionExit::Quit);
    std::fs::remove_dir_all(&server.directory).ok();
}

/// A client that trusts exactly the certificate the server was given, so the
/// handshake proves the server's material rather than a disabled verifier.
fn client_session(cert_path: &Path) -> rustls::ClientConnection {
    let mut roots = rustls::RootCertStore::empty();
    let file = std::fs::File::open(cert_path).expect("open certificate");
    for certificate in rustls_pemfile::certs(&mut std::io::BufReader::new(file)) {
        roots
            .add(certificate.expect("PEM certificate"))
            .expect("trust the server certificate");
    }
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .expect("protocol versions")
        .with_root_certificates(roots)
        .with_no_client_auth();
    rustls::ClientConnection::new(
        Arc::new(config),
        "localhost".try_into().expect("server name"),
    )
    .expect("client session")
}

fn write_self_signed_pem(directory: &Path) -> (PathBuf, PathBuf) {
    let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()])
        .expect("generate certificate");
    let cert_path = directory.join("cert.pem");
    let key_path = directory.join("key.pem");
    std::fs::write(&cert_path, certified.cert.pem()).expect("write certificate");
    std::fs::write(&key_path, certified.signing_key.serialize_pem()).expect("write key");
    (cert_path, key_path)
}

fn temporary_directory(label: &str) -> PathBuf {
    let directory = std::env::temp_dir().join(format!(
        "tidb-{label}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos()
    ));
    std::fs::create_dir_all(&directory).expect("create temporary directory");
    directory
}
