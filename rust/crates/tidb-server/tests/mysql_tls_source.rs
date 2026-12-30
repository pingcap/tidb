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

//! Server TLS material policy, and the in-place upgrade of a live socket.
//!
//! The MySQL-level sequence (advertise `CLIENT_SSL`, read an `SSLRequest`,
//! upgrade, read the real `HandshakeResponse41` off the encrypted stream) is
//! proven end to end by `scripts/run-sysbench-ladder.sh` against the stock
//! MySQL client and sysbench. What is proven here is the mechanism underneath
//! it: the same socket carries plaintext and then TLS, and both handles on the
//! connection see the swap.

use std::io::{IoSlice, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use tidb_server::{load_tls_certificates, ClientStream, MysqlServerTls};

fn tls_config(cert: Option<&Path>, key: Option<&Path>, auto_tls: bool) -> tidb_server::NodeConfig {
    let mut config =
        tidb_server::parse_node_config(["tidb-server", "--store", "unistore"])
            .unwrap();
    config.ssl_cert = cert.map(Path::to_owned);
    config.ssl_key = key.map(Path::to_owned);
    config.auto_tls = auto_tls;
    config.spill_storage.path = temporary_directory("generated-tls");
    config
}

/// `pkg/server/server.go` advertises `CLIENT_SSL` only when
/// `LoadTLSCertificates` returned a config; the resolution below is what
/// decides that, so each branch is named.
#[test]
fn no_material_and_no_auto_tls_leaves_the_port_plaintext() {
    let resolved =
        load_tls_certificates(&tls_config(None, None, false)).expect("plaintext is a valid outcome");
    assert!(
        resolved.is_none(),
        "without material and without auto-tls the port must not offer TLS"
    );
}

#[test]
fn auto_tls_generates_material_when_none_is_configured() {
    let config = tls_config(None, None, true);
    let resolved = load_tls_certificates(&config).expect("self-signed generation");
    assert!(resolved.is_some(), "auto-tls must produce material");
    assert!(config.spill_storage.path.join("cert.pem").exists());
}

#[test]
fn a_half_configured_pair_follows_go_auto_tls_fallback() {
    let cert = PathBuf::from("/nonexistent/cert.pem");
    let key = PathBuf::from("/nonexistent/key.pem");
    assert!(load_tls_certificates(&tls_config(Some(&cert), None, true))
        .unwrap()
        .is_some());
    assert!(load_tls_certificates(&tls_config(None, Some(&key), false))
        .unwrap()
        .is_none());
}

#[test]
fn configured_pem_material_is_loaded_and_wins_over_auto_tls() {
    let directory = temporary_directory("tls-material");
    let (cert_path, key_path) = write_self_signed_pem(&directory);
    let config = tls_config(Some(&cert_path), Some(&key_path), true);
    let resolved = load_tls_certificates(&config).expect("configured PEM material loads");
    assert!(resolved.is_some(), "configured material is always TLS");
    assert!(!config.spill_storage.path.join("cert.pem").exists(), "nothing is generated");
    std::fs::remove_dir_all(&directory).expect("remove temporary directory");
}

#[test]
fn a_missing_certificate_file_is_reported_rather_than_ignored() {
    let directory = temporary_directory("tls-missing");
    let (_cert_path, key_path) = write_self_signed_pem(&directory);
    let missing = directory.join("absent.pem");
    let error = load_tls_certificates(&tls_config(Some(&missing), Some(&key_path), true))
        .expect_err("a configured certificate that does not exist is a startup failure");
    assert!(
        error.to_string().contains("absent.pem"),
        "the failure must name the file: {error}"
    );
    std::fs::remove_dir_all(&directory).expect("remove temporary directory");
}

/// The mechanism Go's `upgradeToTLS` needs: the socket that carried the
/// initial handshake in the clear keeps carrying the session once TLS is
/// established, and the reader's handle sees it as much as the writer's does.
#[test]
fn the_same_socket_carries_plaintext_and_then_tls() {
    let directory = temporary_directory("tls-upgrade");
    let (cert_path, key_path) = write_self_signed_pem(&directory);
    let tls = MysqlServerTls::from_pem_files(&cert_path, &key_path).expect("load material");

    let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback");
    let address = listener.local_addr().expect("listener address");
    let server = std::thread::spawn(move || {
        let (socket, _peer) = listener.accept().expect("accept");
        let stream = ClientStream::plain(socket);
        // Two handles, as the connection path has: one writes, one reads.
        let mut writer = stream.clone();
        let mut reader = stream.clone();
        assert_eq!(
            writer
                .write_vectored(&[IoSlice::new(b"plaintext-"), IoSlice::new(b"greeting")])
                .expect("plaintext vectored greeting"),
            18
        );
        writer.flush().expect("flush greeting");
        assert!(!stream.is_tls(), "the greeting is sent in the clear");
        stream.upgrade_to_tls(&tls).expect("upgrade");
        assert!(stream.is_tls(), "the upgrade is visible on every handle");
        let mut received = [0_u8; 9];
        reader.read_exact(&mut received).expect("encrypted read");
        assert_eq!(&received, b"encrypted");
        assert_eq!(
            writer
                .write_vectored(&[IoSlice::new(b"server-"), IoSlice::new(b"after-tls")])
                .expect("encrypted vectored write"),
            16,
            "TLS must forward every slice through one write operation"
        );
        writer.flush().expect("flush");
        // Exceed Rustls's ordinary plaintext buffer so frame writing must
        // also handle partial acceptance across its header/body slices.
        let mut packets =
            tidb_protocol::PacketIoWriter::new(writer, tidb_protocol::CompressionAlgorithm::None)
                .unwrap();
        packets
            .write_packet(&vec![b'x'; 128 * 1024])
            .expect("large TLS packet");
        packets.flush().expect("flush large TLS packet");
    });

    let mut socket = TcpStream::connect(address).expect("connect");
    let mut greeting = [0_u8; 18];
    socket
        .read_exact(&mut greeting)
        .expect("plaintext greeting");
    assert_eq!(&greeting, b"plaintext-greeting");

    let mut client = client_session(&cert_path);
    let mut client_stream = rustls::Stream::new(&mut client, &mut socket);
    client_stream.write_all(b"encrypted").expect("client write");
    client_stream.flush().expect("client flush");
    let mut answer = [0_u8; 16];
    client_stream.read_exact(&mut answer).expect("client read");
    assert_eq!(&answer, b"server-after-tls");
    let mut packets = tidb_protocol::PacketReader::new(&mut client_stream);
    assert_eq!(
        packets.read_packet().expect("large TLS packet"),
        vec![b'x'; 128 * 1024]
    );

    server.join().expect("server thread");
    std::fs::remove_dir_all(&directory).expect("remove temporary directory");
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

/// Go util.LoadTLSCertificates.GetCertificate reloads files per handshake,
/// and TestReloadTLS requires an invalid replacement to retain usable material.
#[test]
fn tls_owner_file_replacement_reloads_and_invalid_material_retains_previous_pair() {
    let directory = temporary_directory("tls-file-reload");
    let (cert, key) = write_self_signed_pem(&directory);
    let tls = MysqlServerTls::from_pem_files(&cert, &key).unwrap();
    let original = std::fs::read(&cert).unwrap();
    write_self_signed_pem(&directory);
    assert_ne!(std::fs::read(&cert).unwrap(), original);
    // The new client trusts only the replacement. A static resolver fails.
    for corrupt in [false, true] {
        let mut client = client_session(&cert);
        let replacement = std::fs::read(&cert).unwrap();
        if corrupt {
            std::fs::write(&cert, "invalid replacement").unwrap();
        }
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let material = tls.clone();
        let server = std::thread::spawn(move || {
            let (socket, _) = listener.accept().unwrap();
            socket
                .set_read_timeout(Some(std::time::Duration::from_secs(3)))
                .unwrap();
            let mut stream = ClientStream::plain(socket);
            stream.upgrade_to_tls(&material).unwrap();
            stream.write_all(&[42]).unwrap();
            stream.flush().unwrap();
        });
        let mut socket = TcpStream::connect(address).unwrap();
        socket
            .set_read_timeout(Some(std::time::Duration::from_secs(3)))
            .unwrap();
        let mut stream = rustls::Stream::new(&mut client, &mut socket);
        let mut byte = [0];
        stream.read_exact(&mut byte).unwrap();
        assert_eq!(byte, [42]);
        server.join().unwrap();
        std::fs::write(&cert, replacement).unwrap();
    }
    std::fs::remove_dir_all(directory).unwrap();
}
