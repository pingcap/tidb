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

//! Server-side TLS material for the MySQL port, and the client socket that can
//! be upgraded in place.
//!
//! Go builds this in `pkg/server/server.go`: `util.LoadTLSCertificates(
//! Security.SSLCA, SSLKey, SSLCert, Security.AutoTLS, RSAKeySize)` returns a
//! `*tls.Config` or nil, `s.capability |= mysql.ClientSSL` happens *only* when
//! that config is non-nil, and `clientConn.upgradeToTLS` wraps the same
//! connection with `tls.Server(...)` after the client's SSLRequest. Two
//! consequences are load-bearing and are preserved here:
//!
//! * `CLIENT_SSL` is advertised only when material exists. Advertising the bit
//!   without being able to complete a handshake hangs every client that asks.
//! * The upgrade happens on the *same* socket, mid-handshake, and the client
//!   then repeats a full `HandshakeResponse41` over the encrypted stream.
//!
//! Go's `LoadTLSCertificates` auto-generates a self-signed cert into the temp
//! storage path when no `ssl-cert`/`ssl-key` is configured and `auto-tls` is
//! on. `security.auto-tls` defaults to false, as in Go's shared configuration.
//! A deployment that wants generated certificates enables it explicitly.

use std::fs;
use std::io::{self, BufReader, IoSlice, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::{ServerConfig, ServerConnection, StreamOwned};

use crate::client_socket::ClientSocket;

/// Why the MySQL port could not obtain server TLS material.
#[derive(Debug)]
pub enum MysqlTlsError {
    /// A configured certificate or key file could not be read or parsed.
    Material(String),
    /// Self-signed generation failed.
    Generation(String),
}

impl std::fmt::Display for MysqlTlsError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Material(detail) => write!(formatter, "TLS certificate material: {detail}"),
            Self::Generation(detail) => {
                write!(formatter, "self-signed certificate generation: {detail}")
            }
        }
    }
}

impl std::error::Error for MysqlTlsError {}

/// Accepted server TLS material for the MySQL port.
///
/// Holding one of these is what entitles the connection path to advertise
/// `CLIENT_SSL`; there is deliberately no way to advertise the bit without it.
#[derive(Clone)]
pub struct MysqlServerTls {
    config: Arc<ServerConfig>,
    certificates: Vec<CertificateDer<'static>>,
    key: Arc<PrivateKeyDer<'static>>,
    /// How the material was obtained, for the startup line.
    origin: &'static str,
    verifies_client_certificates: bool,
}

impl std::fmt::Debug for MysqlServerTls {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("MysqlServerTls")
            .field("origin", &self.origin)
            .finish()
    }
}

impl MysqlServerTls {
    /// The leaf certificate's `(NotBefore, NotAfter)` in Unix seconds, which
    /// Go's `Server.Stats` reads through `x509.ParseCertificate`.
    pub(crate) fn certificate_validity(&self) -> Result<(i64, i64), String> {
        let leaf = self
            .certificates
            .first()
            .ok_or_else(|| "no certificate".to_owned())?;
        let (_, certificate) =
            x509_parser::parse_x509_certificate(leaf.as_ref()).map_err(|error| error.to_string())?;
        let validity = certificate.validity();
        Ok((
            validity.not_before.timestamp(),
            validity.not_after.timestamp(),
        ))
    }

    /// Loads a PEM certificate chain and private key, as Go's
    /// `tls.LoadX509KeyPair(cert, key)` does.
    pub fn from_pem_files(cert: &Path, key: &Path) -> Result<Self, MysqlTlsError> {
        let paths = (cert.to_owned(), key.to_owned());
        let certs = read_certificates(cert)?;
        let key = read_private_key(key)?;
        let mut tls = Self::from_material(certs, key, "configured ssl-cert/ssl-key")?;
        tls.watch_certificate_files(paths)?;
        Ok(tls)
    }

    fn from_material(
        certs: Vec<CertificateDer<'static>>,
        key: PrivateKeyDer<'static>,
        origin: &'static str,
    ) -> Result<Self, MysqlTlsError> {
        Self::from_material_with_policy(certs, key, origin, None, "")
    }

    fn from_material_with_policy(
        certs: Vec<CertificateDer<'static>>,
        key: PrivateKeyDer<'static>,
        origin: &'static str,
        ca: Option<&Path>,
        min_version: &str,
    ) -> Result<Self, MysqlTlsError> {
        if !matches!(min_version, "" | "TLSv1.2" | "TLSv1.3") {
            tidb_logutil::bg_logger().warn(
                "Invalid TLS version, using default instead",
                &[tidb_log::Field::new(
                    "tls-version",
                    tidb_log::Value::Str(min_version.to_owned()),
                )],
            );
        }
        let versions: &[&'static rustls::SupportedProtocolVersion] = if min_version == "TLSv1.3" {
            &[&rustls::version::TLS13]
        } else {
            &[&rustls::version::TLS13, &rustls::version::TLS12]
        };
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let builder = ServerConfig::builder_with_provider(Arc::clone(&provider))
            .with_protocol_versions(versions)
            .map_err(|error| MysqlTlsError::Material(error.to_string()))?;
        // Go `LoadTLSCertificates`: `NoClientCert`, or `VerifyClientCertIfGiven`
        // once the CA file yields a certificate; `require_secure_transport` does
        // not make a client certificate mandatory (Go master #69951).
        let mut verifies_client_certificates = false;
        let builder = if let Some(ca) = ca {
            let file = fs::File::open(ca)
                .map_err(|error| MysqlTlsError::Material(format!("{}: {error}", ca.display())))?;
            let mut roots = rustls::RootCertStore::empty();
            // Go AppendCertsFromPEM keeps valid certificates and ignores invalid
            // blocks; an empty pool keeps `NoClientCert`.
            for cert in rustls_pemfile::certs(&mut BufReader::new(file)).flatten() {
                let _ = roots.add(cert);
            }
            if roots.is_empty() {
                builder.with_no_client_auth()
            } else {
                verifies_client_certificates = true;
                let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
                    Arc::new(roots),
                    provider,
                );
                builder.with_client_cert_verifier(
                    verifier
                        .allow_unauthenticated()
                        .build()
                        .map_err(|error| MysqlTlsError::Material(error.to_string()))?,
                )
            }
        } else {
            builder.with_no_client_auth()
        };
        let config = builder
            .with_single_cert(certs.clone(), key.clone_key())
            .map_err(|error| MysqlTlsError::Material(error.to_string()))?;
        Ok(Self {
            config: Arc::new(config),
            certificates: certs,
            key: Arc::new(key),
            origin,
            verifies_client_certificates,
        })
    }

    fn watch_certificate_files(&mut self, paths: (PathBuf, PathBuf)) -> Result<(), MysqlTlsError> {
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let key = rustls::sign::CertifiedKey::from_der(
            self.certificates.clone(),
            self.key.clone_key(),
            &provider,
        )
        .map_err(|error| MysqlTlsError::Material(error.to_string()))?;
        Arc::make_mut(&mut self.config).cert_resolver = Arc::new(PemResolver {
            paths,
            provider,
            current: Mutex::new(Arc::new(key)),
        });
        Ok(())
    }

    /// Names how the material was obtained, for the node's startup line.
    #[must_use]
    pub const fn origin(&self) -> &'static str {
        self.origin
    }

    fn accept(
        &self,
        stream: ClientSocket,
    ) -> io::Result<StreamOwned<ServerConnection, ClientSocket>> {
        let connection = ServerConnection::new(Arc::clone(&self.config))
            .map_err(|error| io::Error::other(error.to_string()))?;
        let mut stream = StreamOwned::new(connection, stream);
        // Drive the handshake to completion here so a TLS failure is reported
        // as a connection error rather than surfacing later as a malformed
        // MySQL packet.
        while stream.conn.is_handshaking() {
            stream.conn.complete_io(&mut stream.sock)?;
        }
        Ok(stream)
    }
}

/// Resolve all inbound TLS settings from the same canonical startup configuration.
pub fn resolve_server_tls(
    config: &crate::NodeConfig,
) -> Result<Option<MysqlServerTls>, MysqlTlsError> {
    let generated;
    let (cert, key, origin) = match (config.ssl_cert.as_deref(), config.ssl_key.as_deref()) {
        (Some(cert), Some(key)) => (cert, key, "configured ssl-cert/ssl-key"),
        _ if config.auto_tls => {
            generated = (
                config.spill_storage.path.join("cert.pem"),
                config.spill_storage.path.join("key.pem"),
            );
            create_certificates(
                &generated.0,
                &generated.1,
                config.global_config.security.rsa_key_size,
            )?;
            (
                generated.0.as_path(),
                generated.1.as_path(),
                "auto-generated self-signed",
            )
        }
        _ => return Ok(None),
    };
    let mut tls = MysqlServerTls::from_material_with_policy(
        read_certificates(cert)?,
        read_private_key(key)?,
        origin,
        config.ssl_ca.as_deref(),
        &config.min_tls_version,
    )?;
    tls.watch_certificate_files((cert.to_owned(), key.to_owned()))?;
    Ok(Some(tls))
}

/// Go util.CreateCertificates: RSA, serial 1, the OS hostname and a 90-day lifetime.
/// The process spill owner creates the directory before opening the TLS listener.
fn create_certificates(cert: &Path, key: &Path, rsa_bits: i64) -> Result<(), MysqlTlsError> {
    let generation = |error: &dyn std::fmt::Display| MysqlTlsError::Generation(error.to_string());
    // Go crypto/rsa rejects keys below 1024 bits. Rustls' supported signing
    // algorithms additionally validate the generated key when it is loaded.
    let rsa_bits = u32::try_from(rsa_bits)
        .ok()
        .filter(|bits| *bits >= 1024)
        .ok_or_else(|| {
            MysqlTlsError::Generation("RSA key size must be at least 1024 bits".into())
        })?;
    let rsa = openssl::rsa::Rsa::generate(rsa_bits).map_err(|e| generation(&e))?;
    let private = openssl::pkey::PKey::from_rsa(rsa)
        .map_err(|e| generation(&e))?
        .private_key_to_pkcs8()
        .map_err(|e| generation(&e))?;
    let pair = rcgen::KeyPair::from_pkcs8_der_and_sign_algo(
        &rustls::pki_types::PrivatePkcs8KeyDer::from(private),
        &rcgen::PKCS_RSA_SHA256,
    )
    .map_err(|e| generation(&e))?;
    let hostname = tidb_sem::operating_system_hostname()
        .ok_or_else(|| MysqlTlsError::Generation("could not read the OS hostname".into()))?;
    let mut params = rcgen::CertificateParams::new(vec![hostname]).map_err(|e| generation(&e))?;
    params.distinguished_name = rcgen::DistinguishedName::new();
    params.distinguished_name.push(
        rcgen::DnType::CommonName,
        "TiDB_Server_Auto_Generated_Server_Certificate",
    );
    params.serial_number = Some(1_u64.into());
    let now = std::time::SystemTime::now();
    params.not_before = now.into();
    params.not_after = (now + Duration::from_secs(90 * 24 * 60 * 60)).into();
    let certificate = params.self_signed(&pair).map_err(|e| generation(&e))?;
    fs::write(cert, certificate.pem()).map_err(|e| generation(&e))?;
    let mut options = fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(key).map_err(|e| generation(&e))?;
    file.write_all(pair.serialize_pem().as_bytes())
        .map_err(|e| generation(&e))?;
    Ok(())
}

/// Go GetCertificate reloads a key pair per handshake and retains the last
/// valid pair when files disappear, mismatch or are temporarily malformed.
#[derive(Debug)]
struct PemResolver {
    paths: (PathBuf, PathBuf),
    provider: Arc<rustls::crypto::CryptoProvider>,
    current: Mutex<Arc<rustls::sign::CertifiedKey>>,
}

impl rustls::server::ResolvesServerCert for PemResolver {
    fn resolve(
        &self,
        _: rustls::server::ClientHello<'_>,
    ) -> Option<Arc<rustls::sign::CertifiedKey>> {
        let load = || {
            rustls::sign::CertifiedKey::from_der(
                read_certificates(&self.paths.0)?,
                read_private_key(&self.paths.1)?,
                &self.provider,
            )
            .map_err(|error| MysqlTlsError::Material(error.to_string()))
        };
        let next = load();
        let mut current = self
            .current
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match next {
            Ok(key) => *current = Arc::new(key),
            Err(error) => tidb_logutil::bg_logger().warn(
                "could not load server certificate, using the old one",
                &[crate::zap_error(error)],
            ),
        }
        Some(Arc::clone(&current))
    }
}

/// One process configuration, shared by SQL reload and each new connection.
pub(crate) struct MysqlTlsManager {
    config: crate::NodeConfig,
    current: std::sync::RwLock<Option<MysqlServerTls>>,
}

impl MysqlTlsManager {
    pub(crate) fn new(config: &crate::NodeConfig) -> Result<Arc<Self>, MysqlTlsError> {
        Ok(Arc::new(Self {
            config: config.clone(),
            current: std::sync::RwLock::new(resolve_server_tls(config)?),
        }))
    }

    pub(crate) fn current(&self) -> Option<MysqlServerTls> {
        self.current
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub(crate) fn variables(&self) -> Vec<(&'static str, String)> {
        if self.current().is_none() {
            return Vec::new();
        }
        vec![
            (
                "ssl_ca",
                self.config
                    .ssl_ca
                    .as_ref()
                    .map_or_else(String::new, |p| p.display().to_string()),
            ),
            (
                "ssl_cert",
                self.config
                    .ssl_cert
                    .as_ref()
                    .map_or_else(String::new, |p| p.display().to_string()),
            ),
            (
                "ssl_key",
                self.config
                    .ssl_key
                    .as_ref()
                    .map_or_else(String::new, |p| p.display().to_string()),
            ),
            ("have_ssl", "YES".into()),
            ("have_openssl", "YES".into()),
        ]
    }

    fn load(&self) -> Result<Option<MysqlServerTls>, MysqlTlsError> {
        resolve_server_tls(&self.config)
    }

    pub(crate) fn automatic(&self) -> bool {
        self.config.auto_tls && (self.config.ssl_cert.is_none() || self.config.ssl_key.is_none())
    }

    fn rotate(&self) {
        // Go's automatic rotation stores the loader result, including nil on
        // failure. SQL reload has its separate rollback policy below.
        let next = self.load().unwrap_or_else(|error| {
            tidb_logutil::bg_logger().warn(
                "TLS Certificate rotation failed",
                &[crate::zap_error(error)],
            );
            None
        });
        *self
            .current
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = next;
    }
}

impl tidb_sessmgr::TlsManager for MysqlTlsManager {
    fn reload_tls(&self, no_rollback_on_error: bool) -> Result<(), String> {
        let next = match self.load() {
            Ok(next) => next,
            Err(error)
                if !no_rollback_on_error
                    || tidb_tls::REQUIRE_SECURE_TRANSPORT
                        .load(std::sync::atomic::Ordering::SeqCst) =>
            {
                return Err(error.to_string());
            }
            Err(_) => {
                tidb_logutil::bg_logger().warn(
                    "reload TLS fail but keep working without TLS due to 'no rollback on error'",
                    &[],
                );
                None
            }
        };
        *self
            .current
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = next;
        Ok(())
    }
}

/// Go renews auto-generated material every 30 days. The Rust process owner
/// interrupts the wait and joins the worker on every shutdown/drop path.
pub(crate) struct TlsRotation {
    exit: std::sync::mpsc::Sender<()>,
    worker: Option<std::thread::JoinHandle<()>>,
}

impl TlsRotation {
    pub(crate) fn start(manager: Arc<MysqlTlsManager>) -> Option<Self> {
        manager
            .automatic()
            .then(|| Self::with_interval(manager, Duration::from_secs(30 * 24 * 60 * 60)))
    }

    fn with_interval(manager: Arc<MysqlTlsManager>, interval: Duration) -> Self {
        let (exit, receive) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            while matches!(
                receive.recv_timeout(interval),
                Err(std::sync::mpsc::RecvTimeoutError::Timeout)
            ) {
                manager.rotate();
            }
        });
        Self {
            exit,
            worker: Some(worker),
        }
    }
}

impl Drop for TlsRotation {
    fn drop(&mut self) {
        let _ = self.exit.send(());
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

fn read_certificates(path: &Path) -> Result<Vec<CertificateDer<'static>>, MysqlTlsError> {
    let file = fs::File::open(path)
        .map_err(|error| MysqlTlsError::Material(format!("{}: {error}", path.display())))?;
    let certs = rustls_pemfile::certs(&mut BufReader::new(file))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| MysqlTlsError::Material(format!("{}: {error}", path.display())))?;
    if certs.is_empty() {
        return Err(MysqlTlsError::Material(format!(
            "{}: no PEM certificate found",
            path.display()
        )));
    }
    Ok(certs)
}

fn read_private_key(path: &Path) -> Result<PrivateKeyDer<'static>, MysqlTlsError> {
    let file = fs::File::open(path)
        .map_err(|error| MysqlTlsError::Material(format!("{}: {error}", path.display())))?;
    rustls_pemfile::private_key(&mut BufReader::new(file))
        .map_err(|error| MysqlTlsError::Material(format!("{}: {error}", path.display())))?
        .ok_or_else(|| MysqlTlsError::Material(format!("{}: no private key found", path.display())))
}

/// The client socket, before or after the in-place TLS upgrade.
///
/// The MySQL handshake reads and writes the *same* connection on both sides of
/// the upgrade, so the reader and the writer must share one object once TLS is
/// established -- a `TcpStream::try_clone` pair cannot carry a TLS session.
/// `ClientStream` is therefore a cheap handle: clones share the connection, and
/// [`ClientStream::upgrade_to_tls`] swaps what is underneath for every handle
/// at once.
#[derive(Clone)]
pub struct ClientStream {
    inner: Arc<Mutex<ClientStreamInner>>,
}

enum ClientStreamInner {
    Plain(ClientSocket),
    Tls(Box<StreamOwned<ServerConnection, ClientSocket>>, bool),
    /// Momentary state while the socket is moved out for the upgrade.
    Upgrading,
}

// Go crypto/x509 accepts Latin-1 T61 and UCS-2 BMP names as well as UTF-8.
fn x509_name_value(attr: &x509_parser::x509::AttributeTypeAndValue<'_>) -> Option<String> {
    let value = attr.as_slice();
    match attr.attr_value().tag().0 {
        20 => Some(value.iter().map(|b| char::from(*b)).collect()),
        30 => {
            if value.len() % 2 != 0 {
                return None;
            }
            let value = value.strip_suffix(&[0, 0]).unwrap_or(value);
            let mut result = String::new();
            for pair in value.chunks_exact(2) {
                let point = u16::from_be_bytes([pair[0], pair[1]]);
                if matches!(point, 0xfffe | 0xffff | 0xfdd0..=0xfdef | 0xd800..=0xdfff) {
                    return None;
                }
                result.push(char::from_u32(u32::from(point))?);
            }
            Some(result)
        }
        _ => attr.as_str().ok().map(str::to_owned),
    }
}

impl ClientStream {
    /// Wraps an accepted plaintext socket.
    #[must_use]
    pub fn plain(stream: impl Into<ClientSocket>) -> Self {
        Self {
            inner: Arc::new(Mutex::new(ClientStreamInner::Plain(stream.into()))),
        }
    }

    /// Whether TLS has been established on this connection.
    #[must_use]
    pub fn is_tls(&self) -> bool {
        matches!(
            &*self.inner.lock().expect("client stream lock"),
            ClientStreamInner::Tls(..)
        )
    }

    /// Only a configured CA verifier establishes trusted chain evidence.
    pub fn has_verified_client_certificate(&self) -> bool {
        match &*self.inner.lock().expect("client stream lock") {
            ClientStreamInner::Tls(stream, true) => {
                !stream.conn.is_handshaking()
                    && stream
                        .conn
                        .peer_certificates()
                        .is_some_and(|chain| !chain.is_empty())
            }
            _ => false,
        }
    }

    /// Leaf properties are usable only after the configured verifier accepted
    /// the handshake. Certificate parsing never substitutes for chain verification.
    pub(crate) fn verified_tls_peer(&self) -> Option<tidb_privilege::TlsPeerIdentity> {
        use x509_parser::extensions::GeneralName;
        let guard = self.inner.lock().expect("client stream lock");
        let ClientStreamInner::Tls(stream, true) = &*guard else {
            return None;
        };
        if stream.conn.is_handshaking() {
            return None;
        }
        let cert = stream.conn.peer_certificates()?.first()?;
        let (_, cert) = x509_parser::parse_x509_certificate(cert.as_ref()).ok()?;
        // Go `util.X509NameOnline(cert.Issuer)` / `(cert.Subject)`.
        let name = |name: &x509_parser::x509::X509Name<'_>| {
            let attributes = name
                .iter_attributes()
                .map(|attr| Some((attr.attr_type().to_id_string(), x509_name_value(attr)?)))
                .collect::<Option<Vec<_>>>()?;
            Some(tidb_privilege::x509_name_online(
                attributes.iter().map(|(oid, value)| (oid.as_str(), value.as_str())),
            ))
        };
        let mut sans = std::collections::BTreeMap::<String, Vec<String>>::new();
        if let Some(extension) = cert.subject_alternative_name().ok()? {
            for value in &extension.value.general_names {
                let (kind, value) = match value {
                    GeneralName::URI(value) => {
                        ("URI", tidb_privilege::certificate_uri(value)?)
                    }
                    GeneralName::DNSName(value) => ("DNS", (*value).to_owned()),
                    GeneralName::IPAddress(value) if value.len() == 4 => (
                        "IP",
                        std::net::Ipv4Addr::from(<[u8; 4]>::try_from(*value).ok()?).to_string(),
                    ),
                    GeneralName::IPAddress(value) if value.len() == 16 => ("IP", {
                        let address = std::net::Ipv6Addr::from(<[u8; 16]>::try_from(*value).ok()?);
                        address
                            .to_ipv4_mapped()
                            .map_or_else(|| address.to_string(), |ip| ip.to_string())
                    }),
                    _ => continue,
                };
                sans.entry(kind.into()).or_default().push(value);
            }
        }
        Some(tidb_privilege::TlsPeerIdentity {
            cipher: tidb_tls::cipher_suite_name(u16::from(
                stream.conn.negotiated_cipher_suite()?.suite(),
            ))
            .into(),
            issuer: name(cert.issuer())?,
            subject: name(cert.subject())?,
            sans,
        })
    }

    /// Performs Go's `upgradeToTLS`: the same socket becomes a TLS server
    /// connection, and every later read and write goes through it.
    pub fn upgrade_to_tls(&self, tls: &MysqlServerTls) -> io::Result<()> {
        let mut guard = self.inner.lock().expect("client stream lock");
        let socket = match std::mem::replace(&mut *guard, ClientStreamInner::Upgrading) {
            ClientStreamInner::Plain(socket) => socket,
            other => {
                *guard = other;
                return Err(io::Error::other("TLS is already established"));
            }
        };
        let stream = tls.accept(socket)?;
        *guard = ClientStreamInner::Tls(Box::new(stream), tls.verifies_client_certificates);
        Ok(())
    }

    /// The negotiated `(cipher_suite, protocol_version)` wire identifiers of
    /// this connection's TLS session, `None` before an upgrade. Go reads the
    /// same pair off `tls.ConnectionState` for the `Ssl_cipher` and
    /// `Ssl_version` status variables (`server.go:1329`).
    pub fn negotiated_tls(&self) -> Option<(u16, u16)> {
        match &*self.inner.lock().expect("client stream lock") {
            ClientStreamInner::Tls(stream, _) => {
                let cipher = stream
                    .conn
                    .negotiated_cipher_suite()
                    .map(|suite| u16::from(suite.suite()))?;
                let version = stream.conn.protocol_version().map(u16::from)?;
                Some((cipher, version))
            }
            _ => None,
        }
    }

    /// Go `clientConn.getTLSState`: snapshot the negotiated state and peer certificates.
    pub fn tls_connection_state(&self) -> Option<tidb_variable::vars::TlsConnectionState> {
        let guard = self.inner.lock().expect("client stream lock");
        let ClientStreamInner::Tls(stream, _) = &*guard else {
            return None;
        };
        Some(tidb_variable::vars::TlsConnectionState {
            version: stream.conn.protocol_version().map(u16::from)?,
            cipher_suite: u16::from(stream.conn.negotiated_cipher_suite()?.suite()),
            peer_certificates: stream
                .conn
                .peer_certificates()
                .unwrap_or_default()
                .iter()
                .map(|cert| cert.as_ref().to_vec())
                .collect(),
        })
    }

    /// Applies the session's command read timeout to the underlying socket.
    ///
    /// TLS changes the byte codec, not the socket authority. Updating the
    /// socket inside `StreamOwned` keeps `SET wait_timeout` effective on
    /// the next command in both transport modes.
    pub fn set_read_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        match &*self.inner.lock().expect("client stream lock") {
            ClientStreamInner::Plain(stream) => stream.set_read_timeout(timeout),
            ClientStreamInner::Tls(stream, _) => stream.sock.set_read_timeout(timeout),
            ClientStreamInner::Upgrading => Err(io::Error::other("connection is mid-upgrade")),
        }
    }
}

impl ClientStream {
    /// Another handle on the connection's socket, for waiting on it.
    pub(crate) fn socket_handle(&self) -> io::Result<ClientSocket> {
        match &*self.inner.lock().expect("client stream lock") {
            ClientStreamInner::Plain(socket) => socket.try_clone(),
            ClientStreamInner::Tls(stream, _) => stream.sock.try_clone(),
            ClientStreamInner::Upgrading => Err(io::Error::other("connection is mid-upgrade")),
        }
    }

    /// One read that never waits on the client: the bytes already received
    /// (decrypted, for TLS), `WouldBlock` when none are, `Ok(0)` at the end
    /// of the stream. The stream is held only while it processes what the
    /// socket already holds, so writes never queue behind a waiting reader.
    pub(crate) fn read_nonblocking(&self, buffer: &mut [u8]) -> io::Result<usize> {
        self.inner.lock().expect("client stream lock").read_nonblocking(buffer)
    }

    /// [`Self::read_nonblocking`] for the liveness probe, which must never
    /// wait: `None` when another handle holds the stream -- a writer blocked
    /// on a client that stopped reading holds it until the client reads or
    /// the write times out. Go's `IsAlive` reads the socket beside a writer
    /// (`net.Conn` reads and writes do not share a lock); here the stream
    /// is shared for TLS, so a busy stream is "alive, not checked", as a
    /// busy decoder already is.
    pub(crate) fn try_read_nonblocking(&self, buffer: &mut [u8]) -> Option<io::Result<usize>> {
        match self.inner.try_lock() {
            Ok(mut inner) => Some(inner.read_nonblocking(buffer)),
            Err(std::sync::TryLockError::Poisoned(poisoned)) => Some(poisoned.into_inner().read_nonblocking(buffer)),
            Err(std::sync::TryLockError::WouldBlock) => None,
        }
    }
}

impl ClientStreamInner {
    fn read_nonblocking(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        match self {
            ClientStreamInner::Plain(socket) => socket.recv_nonblocking(buffer),
            ClientStreamInner::Tls(stream, _) => {
                let stream = stream.as_mut();
                loop {
                    match stream.conn.reader().read(buffer) {
                        Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                        // Plaintext, `Ok(0)` after the client's close_notify,
                        // or `UnexpectedEof` for a stream cut without one.
                        result => return result,
                    }
                    let received = stream.conn.read_tls(&mut NonblockingSocket(&stream.sock))?;
                    stream
                        .conn
                        .process_new_packets()
                        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
                    if received == 0 {
                        // The socket ended: what the session decrypted is all
                        // there is.
                        return match stream.conn.reader().read(buffer) {
                            Err(error) if error.kind() == io::ErrorKind::WouldBlock => Ok(0),
                            result => result,
                        };
                    }
                }
            }
            ClientStreamInner::Upgrading => Err(io::Error::other("connection is mid-upgrade")),
        }
    }
}

/// The TLS session's record source in [`ClientStream::read_nonblocking`].
struct NonblockingSocket<'a>(&'a ClientSocket);

impl Read for NonblockingSocket<'_> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.0.recv_nonblocking(buffer)
    }
}

impl Read for ClientStream {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        match &mut *self.inner.lock().expect("client stream lock") {
            ClientStreamInner::Plain(stream) => stream.read(buffer),
            ClientStreamInner::Tls(stream, _) => stream.read(buffer),
            ClientStreamInner::Upgrading => Err(io::Error::other("connection is mid-upgrade")),
        }
    }
}

impl Write for ClientStream {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        match &mut *self.inner.lock().expect("client stream lock") {
            ClientStreamInner::Plain(stream) => stream.write(buffer),
            ClientStreamInner::Tls(stream, _) => stream.write(buffer),
            ClientStreamInner::Upgrading => Err(io::Error::other("connection is mid-upgrade")),
        }
    }

    fn write_vectored(&mut self, buffers: &[IoSlice<'_>]) -> io::Result<usize> {
        match &mut *self.inner.lock().expect("client stream lock") {
            ClientStreamInner::Plain(stream) => stream.write_vectored(buffers),
            ClientStreamInner::Tls(stream, _) => {
                // StreamOwned does not forward vectored writes. Borrow its
                // existing connection/socket so TLS accepts both frame parts
                // before completing I/O, without introducing another owner.
                let stream = stream.as_mut();
                rustls::Stream::new(&mut stream.conn, &mut stream.sock).write_vectored(buffers)
            }
            ClientStreamInner::Upgrading => Err(io::Error::other("connection is mid-upgrade")),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match &mut *self.inner.lock().expect("client stream lock") {
            ClientStreamInner::Plain(stream) => stream.flush(),
            ClientStreamInner::Tls(stream, _) => stream.flush(),
            ClientStreamInner::Upgrading => Err(io::Error::other("connection is mid-upgrade")),
        }
    }
}

#[cfg(test)]
mod tiflash_cluster_http_tests {
    use super::*;
    use std::io::BufRead;
    use std::net::TcpListener;
    use std::sync::mpsc;
    use tidb_ddl::tiflash_replica_manager::{TiFlashReplicaControl, TiFlashReplicaManager};

    struct Owner;
    impl TiFlashReplicaControl for Owner {
        fn is_owner(&self) -> bool {
            true
        }
        fn update_replica_status(&self, _: i64, _: bool) -> Result<(), (u16, String)> {
            Ok(())
        }
        fn reset_tiflash_replica(&self, _: &str, _: &str, _: u64, _: Vec<String>) -> Result<(), (u16, String)> {
            Ok(())
        }
    }

    fn exercise_tls_discovery(trust_server: bool) {
        let certificate = rcgen::generate_simple_self_signed(vec![
            "localhost".to_owned(),
            "127.0.0.1".to_owned(),
        ])
        .unwrap();
        let wrong = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
        let ca_path = std::env::temp_dir().join(format!(
            "tidb-tiflash-ca-{}-{}-{}.pem",
            std::process::id(),
            trust_server,
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::write(
            &ca_path,
            if trust_server {
                certificate.cert.pem()
            } else {
                wrong.cert.pem()
            },
        )
        .unwrap();
        let key = PrivateKeyDer::try_from(certificate.signing_key.serialize_der()).unwrap();
        let tls = MysqlServerTls::from_material(
            vec![certificate.cert.der().clone()],
            key,
            "test cluster server",
        )
        .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let (sent, received) = mpsc::channel();
        let worker = std::thread::spawn(move || {
            let (socket, _) = listener.accept().unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            match tls.accept(socket.into()) {
                Ok(mut stream) => {
                    let mut request = String::new();
                    let mut reader = BufReader::new(&mut stream);
                    reader.read_line(&mut request).unwrap();
                    loop {
                        let mut line = String::new();
                        if reader.read_line(&mut line).unwrap() == 0 || line == "\r\n" {
                            break;
                        }
                    }
                    let body = "{\"stores\":[]}";
                    write!(
                        stream,
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    )
                    .unwrap();
                    stream.flush().unwrap();
                    sent.send(Some(request)).unwrap();
                }
                Err(_) => {
                    sent.send(None).unwrap();
                }
            }
        });
        let security = tidb_pd_client::ClusterSecurity::new(
            ca_path.to_string_lossy().into_owned(),
            String::new(),
            String::new(),
            vec![],
        );
        let catalog = Arc::new(tidb_infoschema_issyncer::catalog_watch::InfoCache::new(
            tidb_infoschema::SessionExtendedInfoSchema::init_with_db_infos(
                vec![],
                Vec::new(),
                Vec::new(),
                1,
            ),
        ));
        // The store's PD HTTP client trusts the cluster CA, as
        // `TikvStore::connect` builds it (Go `pdhttp.WithTLSConfig`).
        let pd_http_client =
            tidb_kv::driver::tikv_store::new_pd_http_client_with_mock_service_discovery(
                "test",
                &[format!("https://{address}")],
                vec![tikv_client::pd_http::with_tls_config(Arc::new(
                    tikv_client::SecurityManager::load_ca(&ca_path).unwrap(),
                ))],
            )
            .unwrap();
        // Go `initTiFlashReplicaManager` over the store's PD HTTP client.
        tidb_domain_infosync::info_syncer::init_tiflash_replica_manager(Some(Arc::new(
            tidb_domain_infosync::tiflash_manager::TiFlashReplicaManagerCtx::new(&pd_http_client, &security),
        )));
        let manager = TiFlashReplicaManager::new(catalog, Arc::new(Owner));
        let mut poller = manager.spawn();
        let request = received
            .recv_timeout(Duration::from_secs(10))
            .expect("discovery reaches the TLS peer");
        poller.shutdown();
        worker.join().unwrap();
        fs::remove_file(ca_path).unwrap();
        if trust_server {
            // Go `PollTiFlashRoutine`'s first PD request is
            // `SetTiFlashGroupConfig`'s rule group read; any request
            // reaching the peer shows the CA and https were used.
            assert!(request.unwrap().starts_with("GET /pd/api/v1/"));
        } else {
            assert!(
                request.is_none(),
                "untrusted certificates must never receive an HTTP request"
            );
        }
    }

    #[test]
    fn tiflash_batch_cluster_http_uses_configured_ca_and_https() {
        if crate::isolate_process_globals() {
            return;
        }
        exercise_tls_discovery(true);
    }

    #[test]
    fn tiflash_batch_cluster_http_rejects_an_untrusted_peer() {
        if crate::isolate_process_globals() {
            return;
        }
        exercise_tls_discovery(false);
    }
}

#[cfg(test)]
mod account_tls_batch_tests {
    use super::*;

    fn generated_config() -> crate::NodeConfig {
        let mut config =
            crate::parse_node_config(["tidb-server", "--store", "unistore"])
                .unwrap();
        config.auto_tls = true;
        config.global_config.security.rsa_key_size = 2048;
        config.spill_storage.path = std::env::temp_dir().join(format!(
            "tidb-generated-tls-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        fs::create_dir_all(&config.spill_storage.path).unwrap();
        config
    }

    #[test]
    fn generated_tls_uses_go_identity_size_and_private_file_policy() {
        let config = generated_config();
        let manager = MysqlTlsManager::new(&config).unwrap();
        let path = &config.spill_storage.path;
        let certificate =
            openssl::x509::X509::from_pem(&fs::read(path.join("cert.pem")).unwrap()).unwrap();
        assert_eq!(
            certificate.public_key().unwrap().rsa().unwrap().size() * 8,
            2048
        );
        assert_eq!(
            certificate
                .serial_number()
                .to_bn()
                .unwrap()
                .to_dec_str()
                .unwrap()
                .to_string(),
            "1"
        );
        let cn = certificate
            .subject_name()
            .entries_by_nid(openssl::nid::Nid::COMMONNAME)
            .next()
            .unwrap();
        assert_eq!(
            cn.data().as_slice(),
            b"TiDB_Server_Auto_Generated_Server_Certificate"
        );
        let names = certificate.subject_alt_names().unwrap();
        assert_eq!(names.len(), 1);
        assert_eq!(
            names[0].dnsname(),
            tidb_sem::operating_system_hostname().as_deref()
        );
        let key = fs::read_to_string(path.join("key.pem")).unwrap();
        assert!(key.starts_with("-----BEGIN PRIVATE KEY-----"));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(path.join("key.pem"))
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o600
            );
        }
        assert_eq!(
            manager
                .variables()
                .into_iter()
                .find(|(name, _)| *name == "ssl_cert")
                .unwrap()
                .1,
            ""
        );
        let mut config = config.clone();
        config.global_config.security.rsa_key_size = -1;
        assert!(resolve_server_tls(&config).is_err());
        config.global_config.security.rsa_key_size = 2048;
        config.spill_storage.path = path.join("missing");
        assert!(resolve_server_tls(&config).is_err());
        fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn tls_owner_sql_reload_uses_shared_process_and_preserves_failed_configuration() {
        let ca = std::env::temp_dir().join(format!(
            "tidb-reload-ca-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        fs::write(&ca, "").unwrap();
        let mut config = generated_config();
        config.ssl_ca = Some(ca.clone());
        let manager = MysqlTlsManager::new(&config).unwrap();
        let processes = tidb_sessmgr::ProcessRegistry::default();
        processes.set_tls_manager(manager.clone());
        let mut session = tidb_session::Session::new();
        session.attach_process(
            1,
            processes.register(1, "root".into(), "localhost".into(), String::new(), None),
        );
        let original = manager.current().unwrap().certificates[0].clone();
        session.run("ALTER INSTANCE RELOAD TLS").unwrap();
        let reloaded = manager.current().unwrap().certificates[0].clone();
        assert_ne!(original, reloaded);
        fs::remove_file(&ca).unwrap();
        assert!(session.run("ALTER INSTANCE RELOAD TLS").is_err());
        assert_eq!(manager.current().unwrap().certificates[0], reloaded);
        session.attach_privileges(tidb_privilege::PrivilegeRegistry::default());
        session.set_user("limited@%".into(), "limited@localhost".into());
        let error = session
            .run("ALTER INSTANCE RELOAD TLS")
            .unwrap_err()
            .to_mysql_error();
        assert_eq!(error.code, 1227);
        assert!(error.message.contains("SUPER"));
    }

    #[test]
    fn tls_owner_automatic_certificates_renew_and_worker_retires() {
        let config = generated_config();
        let manager = MysqlTlsManager::new(&config).unwrap();
        let initial = manager.current().unwrap();
        let (_, cert) =
            x509_parser::parse_x509_certificate(initial.certificates[0].as_ref()).unwrap();
        assert_eq!(
            cert.validity().not_after.timestamp() - cert.validity().not_before.timestamp(),
            90 * 24 * 60 * 60
        );
        let old = initial.certificates[0].clone();
        let runner = TlsRotation::with_interval(manager.clone(), Duration::from_millis(10));
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while manager.current().unwrap().certificates[0] == old {
            assert!(
                std::time::Instant::now() < deadline,
                "automatic renewal did not publish"
            );
            std::thread::sleep(Duration::from_millis(2));
        }
        drop(runner);
        let retired = manager.current().unwrap().certificates[0].clone();
        std::thread::sleep(Duration::from_millis(25));
        assert_eq!(manager.current().unwrap().certificates[0], retired);
    }

    #[test]
    fn account_tls_batch_partial_pair_uses_go_auto_tls_fallback() {
        let mut config = generated_config();
        config.ssl_cert = Some(PathBuf::from("unused.pem"));
        config.auto_tls = false;
        assert!(resolve_server_tls(&config).unwrap().is_none());
        config.auto_tls = true;
        assert!(resolve_server_tls(&config).unwrap().is_some());
        fs::remove_dir_all(&config.spill_storage.path).unwrap();
    }

    #[test]
    fn account_tls_batch_configured_ca_is_loaded_before_serving() {
        let mut config = generated_config();
        config.ssl_ca = Some(PathBuf::from("/nonexistent-tidb-ca.pem"));
        config.min_tls_version = "TLSv1.3".into();
        let result = resolve_server_tls(&config);
        fs::remove_dir_all(&config.spill_storage.path).unwrap();
        assert!(
            result.is_err(),
            "CA read failure must prevent configured TLS startup"
        );
    }
}

#[cfg(test)]
mod account_tls_batch_handshake_tests {
    use super::*;
    use crate::configured_user_store::ConfiguredUserStore;
    use crate::secure_transport::TransportKind;
    use std::net::TcpListener;
    use tidb_privilege::{PrivilegeRegistry, SslType};

    // Real TLS plus the exact transport-to-account handoff used by wire auth.
    fn handshake(client_kind: u8, tls12_only: bool, minimum: &str) -> (bool, bool, bool) {
        handshake_policy(client_kind, tls12_only, minimum, None)
    }

    fn handshake_policy(
        client_kind: u8,
        tls12_only: bool,
        minimum: &str,
        policy: Option<&str>,
    ) -> (bool, bool, bool) {
        handshake_client_policy(client_kind, tls12_only, minimum, policy, true)
    }

    fn handshake_client_policy(
        client_kind: u8,
        tls12_only: bool,
        minimum: &str,
        policy: Option<&str>,
        trust_clients: bool,
    ) -> (bool, bool, bool) {
        let policy = policy.map(str::to_owned);
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../tidb-pd-client/testdata/tls");
        let ca = dir.join("ca.crt");
        let tls = MysqlServerTls::from_material_with_policy(
            read_certificates(&dir.join("server.crt")).unwrap(),
            read_private_key(&dir.join("server.key")).unwrap(),
            "test",
            trust_clients.then_some(ca.as_path()),
            minimum,
        )
        .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let worker = std::thread::spawn(move || {
            let (socket, _) = listener.accept().unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            socket
                .set_write_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            let mut stream = ClientStream::plain(socket);
            if stream.upgrade_to_tls(&tls).is_err() {
                return (false, false, false);
            }
            if !trust_clients {
                // Go `NoClientCert`: without a CA the server asks for no certificate.
                let guard = stream.inner.lock().unwrap();
                let ClientStreamInner::Tls(peer, _) = &*guard else {
                    unreachable!()
                };
                assert!(
                    peer.conn.peer_certificates().is_none_or(|certs| certs.is_empty()),
                    "NoClientCert must not request the peer certificate"
                );
                drop(guard);
                assert!(stream.verified_tls_peer().is_none());
            }
            // Go AuthenticateRequest.ConnState.PeerCertificates (x01_extension Go probe).
            let state = stream.tls_connection_state().unwrap();
            assert_eq!(state.peer_certificates.is_empty(), !trust_clients || client_kind == 0);
            for cert in &state.peer_certificates {
                assert!(x509_parser::parse_x509_certificate(cert).is_ok());
            }
            let verified = stream.has_verified_client_certificate();
            let registry = PrivilegeRegistry::default();
            // `mysql.global_priv`'s row for root: `REQUIRE X509` (Go
            // `SslTypeX509`, 2) unless the case gives its own policy.
            registry.load_global_priv(vec![
                tidb_privilege::cluster_privilege_load::LoadedGlobalPriv {
                    user: "root".into(),
                    host: "%".into(),
                    priv_json: policy.unwrap_or_else(|| r#"{"ssl_type":2}"#.to_owned()),
                },
            ]);
            let users = ConfiguredUserStore::from_accounts(registry);
            let admission = users
                .admit_transport(TransportKind::DirectTls)
                .unwrap()
                .with_verified_client_certificate(verified)
                .with_tls_peer(stream.verified_tls_peer());
            let authenticated = users
                .authenticate_admitted(
                    "root",
                    "127.0.0.1",
                    &[0; 20],
                    &[],
                    tidb_mysql::consts::AuthNativePassword,
                    admission,
                )
                .is_ok();
            stream.write_all(&[42]).unwrap();
            stream.flush().unwrap();
            (true, verified, authenticated)
        });
        let mut roots = rustls::RootCertStore::empty();
        for cert in read_certificates(&dir.join("ca.crt")).unwrap() {
            roots.add(cert).unwrap();
        }
        let versions: &[&'static rustls::SupportedProtocolVersion] = if tls12_only {
            &[&rustls::version::TLS12]
        } else {
            &[&rustls::version::TLS13, &rustls::version::TLS12]
        };
        let builder = rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_protocol_versions(versions)
        .unwrap()
        .with_root_certificates(roots);
        let config = match client_kind {
            0 => builder.with_no_client_auth(),
            1 => builder
                .with_client_auth_cert(
                    read_certificates(&dir.join("client.crt")).unwrap(),
                    read_private_key(&dir.join("client.key")).unwrap(),
                )
                .unwrap(),
            3 => builder
                .with_client_auth_cert(
                    read_certificates(
                        &Path::new(env!("CARGO_MANIFEST_DIR"))
                            .join("testdata/tls/admission-client-san.crt"),
                    )
                    .unwrap(),
                    read_private_key(&dir.join("client.key")).unwrap(),
                )
                .unwrap(),
            _ => {
                let wrong =
                    rcgen::generate_simple_self_signed(vec!["wrong-client".into()]).unwrap();
                builder
                    .with_client_auth_cert(
                        vec![wrong.cert.der().clone()],
                        PrivateKeyDer::try_from(wrong.signing_key.serialize_der()).unwrap(),
                    )
                    .unwrap()
            }
        };
        let connection = rustls::ClientConnection::new(
            Arc::new(config),
            rustls::pki_types::ServerName::try_from("localhost").unwrap(),
        )
        .unwrap();
        let socket = std::net::TcpStream::connect(address).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        socket
            .set_write_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let mut client = StreamOwned::new(connection, socket);
        let mut byte = [0];
        let received = client.read_exact(&mut byte).is_ok();
        let result = worker.join().unwrap();
        assert_eq!(received, result.0);
        result
    }

    /// Go `TestTLSVerify` (issue 69870, master #69951): with a CA configured,
    /// a TLS client without a certificate still connects after
    /// `require_secure_transport` is turned on and the TLS config is rebuilt.
    #[test]
    fn require_secure_transport_keeps_client_certificates_optional() {
        let previous = tidb_tls::REQUIRE_SECURE_TRANSPORT.swap(true, std::sync::atomic::Ordering::SeqCst);
        let outcome = handshake_client_policy(0, false, "", Some("{}"), true);
        tidb_tls::REQUIRE_SECURE_TRANSPORT.store(previous, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(outcome, (true, false, true));
    }

    #[test]
    fn tls_owner_request_without_ca_never_creates_verified_account_evidence() {
        // Go util.LoadTLSCertificates NoClientCert; privileges checks
        // VerifiedChains, not merely PeerCertificates (TLS1.2 and TLS1.3).
        for tls12 in [true, false] {
            for client in [0, 1, 2] {
                assert_eq!(
                    handshake_client_policy(client, tls12, "", None, false),
                    (true, false, false)
                );
            }
        }
    }

    #[test]
    fn admission_policy_batch_san_alternatives_types_and_verified_origin() {
        let matching = r#"{"ssl_type":3,"san":"DNS:wrong,DNS:client.example,IP:127.0.0.1,URI:spiffe://domain/ns/*/sa/client"}"#;
        assert_eq!(
            handshake_policy(3, false, "TLSv1.3", Some(matching)),
            (true, true, true)
        );
        for policy in [
            r#"{"ssl_type":3,"san":"DNS:CLIENT.EXAMPLE"}"#,
            r#"{"ssl_type":3,"san":"IP:192.0.2.2"}"#,
            r#"{"ssl_type":3,"san":"URI:spiffe://domain/ns/def*/sa/client"}"#,
            r#"{"ssl_type":3,"san":"URI:spiffe://*/ns/default/sa/client"}"#,
            r#"{"ssl_type":3,"san":"DNS:client.example,IP:192.0.2.2"}"#,
        ] {
            assert_eq!(
                handshake_policy(3, false, "TLSv1.3", Some(policy)),
                (true, true, false),
                "{policy}"
            );
        }
        assert_eq!(
            handshake_policy(
                3,
                false,
                "TLSv1.3",
                Some(r#"{"ssl_type":3,"san":"IP:192.0.2.1"}"#)
            ),
            (true, true, true)
        );
        assert_eq!(
            handshake_policy(1, false, "TLSv1.3", Some(matching)),
            (true, true, false)
        );
        assert_eq!(
            handshake_policy(0, false, "TLSv1.3", Some(matching)),
            (true, false, false)
        );
        assert_eq!(
            handshake_policy(2, false, "TLSv1.3", Some(matching)),
            (false, false, false)
        );
    }

    #[test]
    fn admission_policy_batch_specified_mismatches_and_cipher_requires_certificate() {
        for policy in [
            r#"{"ssl_type":3,"x509_issuer":"/CN=wrong"}"#,
            r#"{"ssl_type":3,"x509_subject":"/CN=wrong"}"#,
            r#"{"ssl_type":3,"ssl_cipher":"TLS_AES_128_GCM_SHA256"}"#,
        ] {
            assert_eq!(
                handshake_policy(1, false, "TLSv1.3", Some(policy)),
                (true, true, false)
            );
        }
        let cipher = r#"{"ssl_type":3,"ssl_cipher":"TLS_AES_256_GCM_SHA384"}"#;
        assert_eq!(
            handshake_policy(0, false, "TLSv1.3", Some(cipher)),
            (true, false, false)
        );
        assert_eq!(
            handshake_policy(1, false, "TLSv1.3", Some(r#"{"ssl_type":3}"#)),
            (true, true, true)
        );
        assert_eq!(
            handshake_policy(0, false, "TLSv1.3", Some(r#"{"ssl_type":3}"#)),
            (true, false, false)
        );
    }

    #[test]
    fn admission_policy_batch_matching_issuer_succeeds() {
        assert_eq!(
            handshake_policy(
                1,
                false,
                "TLSv1.3",
                Some(r#"{"ssl_type":3,"x509_issuer":"/CN=tidb-test-ca"}"#)
            ),
            (true, true, true)
        );
    }

    #[test]
    fn admission_policy_batch_matching_subject_succeeds() {
        assert_eq!(
            handshake_policy(
                1,
                false,
                "TLSv1.3",
                Some(r#"{"ssl_type":3,"x509_subject":"/CN=tidb-test-client"}"#)
            ),
            (true, true, true)
        );
    }

    #[test]
    fn admission_policy_batch_matching_cipher_succeeds() {
        assert_eq!(
            handshake_policy(
                1,
                false,
                "TLSv1.3",
                Some(r#"{"ssl_type":3,"ssl_cipher":"TLS_AES_256_GCM_SHA384"}"#)
            ),
            (true, true, true)
        );
    }

    #[test]
    fn account_tls_batch_verified_client_satisfies_x509_authentication() {
        assert_eq!(handshake(1, false, "TLSv1.3"), (true, true, true));
    }

    #[test]
    fn account_tls_batch_optional_certificate_tls_does_not_satisfy_x509() {
        assert_eq!(handshake(0, false, ""), (true, false, false));
    }

    #[test]
    fn account_tls_batch_untrusted_client_is_rejected_by_transport() {
        assert_eq!(handshake(2, false, ""), (false, false, false));
    }

    #[test]
    fn account_tls_batch_minimum_tls13_rejects_tls12_only_peer() {
        assert_eq!(handshake(0, true, "TLSv1.3"), (false, false, false));
        assert_eq!(
            handshake(0, true, "invalid-defaults-to-tls12"),
            (true, false, false)
        );
    }
}

#[cfg(test)]
mod certificate_validity_tests {
    use super::*;

    /// Go `Server.Stats` reads `Ssl_server_not_before` / `not_after` off the
    /// leaf certificate (`x509.ParseCertificate(...).NotBefore`).
    #[test]
    fn the_validity_is_the_leaf_certificate_s() {
        let mut params = rcgen::CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
        params.not_before = rcgen::date_time_ymd(2026, 1, 2);
        params.not_after = rcgen::date_time_ymd(2027, 11, 12);
        let key = rcgen::KeyPair::generate().unwrap();
        let certificate = params.self_signed(&key).unwrap();
        let tls = MysqlServerTls::from_material(
            vec![certificate.der().clone()],
            PrivateKeyDer::try_from(key.serialize_der()).unwrap(),
            "test",
        )
        .unwrap();
        assert_eq!(
            tls.certificate_validity(),
            Ok((1_767_312_000, 1_825_977_600))
        );
    }
}
