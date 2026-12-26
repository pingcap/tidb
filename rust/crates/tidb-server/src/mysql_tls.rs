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
use std::io::{self, IoSlice, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tidb_goruntime::sync::Mutex;
use std::time::Duration;

use openssl::pkey::{PKey, Private};
use openssl::ssl::{Ssl, SslContext, SslMethod, SslOptions, SslVerifyMode, SslVersion};
use openssl::x509::X509;

use crate::client_socket::ClientSocket;
use crate::tls_conn::TlsConn;

/// Why the MySQL port could not obtain server TLS material, as Go's
/// `LoadTLSCertificates` words it.
#[derive(Debug)]
pub struct MysqlTlsError(String);

impl std::fmt::Display for MysqlTlsError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for MysqlTlsError {}

impl From<openssl::error::ErrorStack> for MysqlTlsError {
    fn from(error: openssl::error::ErrorStack) -> Self {
        Self(error.to_string())
    }
}

/// Go `os.PathError`.
fn path_error(op: &str, path: &Path, error: &io::Error) -> MysqlTlsError {
    MysqlTlsError(format!("{op} {}: {}", path.display(), tidb_goruntime::go_syscall::errno_text(error)))
}

/// Go `tls.CipherSuites()` in the order its server prefers them; the TLS 1.3
/// ones, then TLS 1.2's.
const CIPHER_SUITES_TLS13: &str = "TLS_AES_128_GCM_SHA256:TLS_AES_256_GCM_SHA384:TLS_CHACHA20_POLY1305_SHA256";
const CIPHER_SUITES_TLS12: &str = "ECDHE-ECDSA-AES128-GCM-SHA256:ECDHE-RSA-AES128-GCM-SHA256:\
    ECDHE-ECDSA-AES256-GCM-SHA384:ECDHE-RSA-AES256-GCM-SHA384:\
    ECDHE-ECDSA-CHACHA20-POLY1305:ECDHE-RSA-CHACHA20-POLY1305:\
    ECDHE-ECDSA-AES128-SHA:ECDHE-RSA-AES128-SHA:ECDHE-ECDSA-AES256-SHA:ECDHE-RSA-AES256-SHA";

/// Go `tls.Certificate`: a certificate chain, its leaf first, and its key.
struct KeyPair {
    chain: Vec<X509>,
    key: PKey<Private>,
}

impl KeyPair {
    /// Go `tls.LoadX509KeyPair`.
    fn load(cert: &Path, key: &Path) -> Result<Self, MysqlTlsError> {
        let read = |path: &Path| fs::read(path).map_err(|error| path_error("open", path, &error));
        Self::from_pem(&read(cert)?, &read(key)?)
    }

    /// Go `tls.X509KeyPair`.
    fn from_pem(cert: &[u8], key: &[u8]) -> Result<Self, MysqlTlsError> {
        let chain = pem_certificates(cert).collect::<Result<Vec<_>, _>>()?;
        if chain.is_empty() {
            return Err(MysqlTlsError(
                "tls: failed to find any PEM data in certificate input".to_owned(),
            ));
        }
        let key = rustls_pemfile::private_key(&mut &*key)
            .ok()
            .flatten()
            .ok_or_else(|| MysqlTlsError("tls: failed to find any PEM data in key input".to_owned()))?;
        Self::new(chain, PKey::private_key_from_der(key.secret_der())?)
    }

    fn new(chain: Vec<X509>, key: PKey<Private>) -> Result<Self, MysqlTlsError> {
        let public = chain[0].public_key()?;
        if public.id() != key.id() {
            return Err(MysqlTlsError(
                "tls: private key type does not match public key type".to_owned(),
            ));
        }
        if !key.public_eq(&public) {
            return Err(MysqlTlsError("tls: private key does not match public key".to_owned()));
        }
        Ok(Self { chain, key })
    }

    fn use_in(&self, ssl: &mut Ssl) -> Result<(), openssl::error::ErrorStack> {
        ssl.set_certificate(&self.chain[0])?;
        ssl.set_private_key(&self.key)?;
        self.chain[1..].iter().try_for_each(|certificate| ssl.add_chain_cert(certificate.clone()))
    }
}

/// The `CERTIFICATE` blocks of a PEM file, each parsed.
fn pem_certificates(mut pem: &[u8]) -> impl Iterator<Item = Result<X509, MysqlTlsError>> + '_ {
    std::iter::from_fn(move || rustls_pemfile::certs(&mut pem).next()).map(|der| {
        let der = der.map_err(|error| MysqlTlsError(error.to_string()))?;
        Ok(X509::from_der(&der)?)
    })
}

/// Accepted server TLS material for the MySQL port: Go's `*tls.Config`.
///
/// Holding one of these is what entitles the connection path to advertise
/// `CLIENT_SSL`; there is deliberately no way to advertise the bit without it.
#[derive(Clone)]
pub struct MysqlServerTls {
    context: SslContext,
    certificate: Arc<ServerCertificate>,
    verifies_client_certificates: bool,
}

/// Go `tlsConfig.GetCertificate`: the files are read again for every
/// handshake, and the last valid pair serves while they are missing, do not
/// match or are half written.
struct ServerCertificate {
    paths: Option<(PathBuf, PathBuf)>,
    current: Mutex<Arc<KeyPair>>,
}

impl ServerCertificate {
    fn get(&self) -> Arc<KeyPair> {
        let next = self.paths.as_ref().map(|(cert, key)| KeyPair::load(cert, key));
        let mut current = self.current.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let failure = match next {
            Some(Ok(pair)) => {
                *current = Arc::new(pair);
                None
            }
            Some(Err(error)) => Some(error),
            None => None,
        };
        let pair = Arc::clone(&current);
        drop(current);
        if let Some(error) = failure {
            tidb_logutil::bg_logger().warn(
                "could not load server certificate, using the old one",
                &[crate::zap_error(error)],
            );
        }
        pair
    }
}

impl std::fmt::Debug for MysqlServerTls {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("MysqlServerTls")
            .field("verifies_client_certificates", &self.verifies_client_certificates)
            .finish_non_exhaustive()
    }
}

impl MysqlServerTls {
    /// The `(NotBefore, NotAfter)` in Unix seconds of the certificate a
    /// handshake serves now, which Go's `Server.Stats` reads through
    /// `GetCertificate` and `x509.ParseCertificate`.
    pub(crate) fn certificate_validity(&self) -> Result<(i64, i64), String> {
        let leaf = self.certificate.get().chain[0].to_der().map_err(|error| error.to_string())?;
        let (_, certificate) =
            x509_parser::parse_x509_certificate(&leaf).map_err(|error| error.to_string())?;
        let validity = certificate.validity();
        Ok((
            validity.not_before.timestamp(),
            validity.not_after.timestamp(),
        ))
    }

    /// Loads a PEM certificate chain and private key, as Go's
    /// `tls.LoadX509KeyPair(cert, key)` does.
    pub fn from_pem_files(cert: &Path, key: &Path) -> Result<Self, MysqlTlsError> {
        Self::new(KeyPair::load(cert, key)?, Some((cert.to_owned(), key.to_owned())), None, "")
    }

    /// The `tls.Config` part of Go `LoadTLSCertificates`.
    fn new(
        pair: KeyPair,
        paths: Option<(PathBuf, PathBuf)>,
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
        let mut context = SslContext::builder(SslMethod::tls_server())?;
        // Every setting Go decides is set here, whatever the machine's OpenSSL
        // configuration says. Level 1 is Go's floor too: RSA keys of 1024 bits,
        // no SHA-1 signatures.
        context.set_security_level(1);
        context.set_min_proto_version(Some(if min_version == "TLSv1.3" {
            SslVersion::TLS1_3
        } else {
            SslVersion::TLS1_2
        }))?;
        context.set_max_proto_version(Some(SslVersion::TLS1_3))?;
        context.set_ciphersuites(CIPHER_SUITES_TLS13)?;
        context.set_cipher_list(CIPHER_SUITES_TLS12)?;
        // Go's server picks by its own order, ChaCha20 first for a client that
        // prefers it to AES-GCM, and refuses a client's renegotiation.
        context.set_options(
            SslOptions::CIPHER_SERVER_PREFERENCE
                | SslOptions::PRIORITIZE_CHACHA
                | SslOptions::NO_RENEGOTIATION
                | SslOptions::NO_COMPRESSION,
        );
        // A ticket is only good for the configuration that issued it.
        context.set_session_id_context(b"tidb")?;
        // `NoClientCert`, or `VerifyClientCertIfGiven` once the CA file yields a
        // certificate; `require_secure_transport` does not make a client
        // certificate mandatory (Go master #69951).
        context.set_verify(SslVerifyMode::NONE);
        let mut verifies_client_certificates = false;
        if let Some(ca) = ca {
            let pem = fs::read(ca).map_err(|error| {
                let error = path_error("open", ca, &error);
                tidb_logutil::bg_logger().warn("read file failed", &[crate::zap_error(&error)]);
                error
            })?;
            let mut subjects = openssl::stack::Stack::new()?;
            // Go `AppendCertsFromPEM` ignores the certificates it cannot parse.
            for certificate in pem_certificates(&pem).flatten() {
                subjects.push(certificate.subject_name().to_owned()?)?;
                context.cert_store_mut().add_cert(certificate)?;
                verifies_client_certificates = true;
            }
            if verifies_client_certificates {
                context.set_client_ca_list(subjects);
                context.set_verify(SslVerifyMode::PEER);
                // Go trusts every certificate of the pool, self-signed or not.
                context
                    .verify_param_mut()
                    .set_flags(openssl::x509::verify::X509VerifyFlags::PARTIAL_CHAIN)?;
            }
        }
        let context = context.build();
        pair.use_in(&mut Ssl::new(&context)?)?;
        Ok(Self {
            context,
            certificate: Arc::new(ServerCertificate { paths, current: Mutex::new(Arc::new(pair)) }),
            verifies_client_certificates,
        })
    }

    fn accept(&self, stream: ClientSocket) -> io::Result<TlsConn> {
        let mut ssl = Ssl::new(&self.context)?;
        self.certificate.get().use_in(&mut ssl)?;
        TlsConn::accept(ssl, stream)
    }
}

/// Go `util.LoadTLSCertificates`: all inbound TLS settings from the startup
/// configuration.
pub fn resolve_server_tls(
    config: &crate::NodeConfig,
) -> Result<Option<MysqlServerTls>, MysqlTlsError> {
    let logger = tidb_logutil::bg_logger();
    let generated;
    let (cert, key) = match (config.ssl_cert.as_deref(), config.ssl_key.as_deref()) {
        (Some(cert), Some(key)) => (cert, key),
        _ if config.auto_tls => {
            generated = (
                config.spill_storage.path.join("cert.pem"),
                config.spill_storage.path.join("key.pem"),
            );
            create_certificates(
                &generated.0,
                &generated.1,
                config.global_config.security.rsa_key_size,
            )
            .inspect_err(|error| logger.warn("TLS Certificate creation failed", &[crate::zap_error(error)]))?;
            (generated.0.as_path(), generated.1.as_path())
        }
        _ => {
            logger.warn("Automatic TLS Certificate creation is disabled", &[]);
            return Ok(None);
        }
    };
    let pair = KeyPair::load(cert, key)
        .inspect_err(|error| logger.warn("load x509 failed", &[crate::zap_error(error)]))?;
    let tls = MysqlServerTls::new(
        pair,
        Some((cert.to_owned(), key.to_owned())),
        config.ssl_ca.as_deref(),
        &config.min_tls_version,
    )?;
    logger.info(
        "Enabled ciphersuites",
        &[tidb_log::Field::new(
            "cipherNames",
            tidb_log::Value::Array(
                ENABLED_CIPHER_SUITES.iter().map(|name| tidb_log::Value::Str((*name).to_owned())).collect(),
            ),
        )],
    );
    Ok(Some(tls))
}

/// Go `tls.CipherSuites()`, in its order.
const ENABLED_CIPHER_SUITES: [&str; 13] = [
    "TLS_AES_128_GCM_SHA256",
    "TLS_AES_256_GCM_SHA384",
    "TLS_CHACHA20_POLY1305_SHA256",
    "TLS_ECDHE_ECDSA_WITH_AES_128_CBC_SHA",
    "TLS_ECDHE_ECDSA_WITH_AES_256_CBC_SHA",
    "TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA",
    "TLS_ECDHE_RSA_WITH_AES_256_CBC_SHA",
    "TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256",
    "TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384",
    "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256",
    "TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384",
    "TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256",
    "TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256",
];

/// Go `util.CreateCertificates`: RSA, serial 1, the OS hostname and a 90-day
/// lifetime. The process spill owner creates the directory before opening the
/// TLS listener.
fn create_certificates(cert: &Path, key: &Path, rsa_bits: i64) -> Result<(), MysqlTlsError> {
    use openssl::{asn1::Asn1Time, bn::BigNum, hash::MessageDigest, x509::X509Builder};
    const VALIDITY: Duration = Duration::from_secs(90 * 24 * 60 * 60);
    let hostname = tidb_sem::operating_system_hostname()
        .ok_or_else(|| MysqlTlsError("could not read the OS hostname".to_owned()))?;
    let bits = u32::try_from(rsa_bits).ok().filter(|bits| *bits >= 1024).ok_or_else(|| {
        MysqlTlsError(format!("crypto/rsa: {rsa_bits}-bit keys are insecure (see https://go.dev/pkg/crypto/rsa#hdr-Minimum_key_size)"))
    })?;
    let private = PKey::from_rsa(openssl::rsa::Rsa::generate(bits)?)?;
    let mut name = openssl::x509::X509Name::builder()?;
    name.append_entry_by_nid(
        openssl::nid::Nid::COMMONNAME,
        "TiDB_Server_Auto_Generated_Server_Certificate",
    )?;
    let name = name.build();
    let mut builder = X509Builder::new()?;
    builder.set_version(2)?;
    builder.set_serial_number(&*BigNum::from_u32(1)?.to_asn1_integer()?)?;
    builder.set_subject_name(&name)?;
    builder.set_issuer_name(&name)?;
    let now = i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|error| MysqlTlsError(error.to_string()))?
            .as_secs(),
    )
    .unwrap_or(i64::MAX);
    builder.set_not_before(&*Asn1Time::from_unix(now)?)?;
    builder.set_not_after(&*Asn1Time::from_unix(now + VALIDITY.as_secs() as i64)?)?;
    builder.set_pubkey(&private)?;
    let names = openssl::x509::extension::SubjectAlternativeName::new()
        .dns(&hostname)
        .build(&builder.x509v3_context(None, None))?;
    builder.append_extension(names)?;
    builder.sign(&private, MessageDigest::sha256())?;
    fs::write(cert, builder.build().to_pem()?).map_err(|error| path_error("open", cert, &error))?;
    let mut options = fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options
        .open(key)
        .map_err(|error| path_error("open", key, &error))?
        .write_all(&private.private_key_to_pem_pkcs8()?)
        .map_err(|error| path_error("write", key, &error))?;
    let path_field = |name: &'static str, path: &Path| {
        tidb_log::Field::new(name, tidb_log::Value::Str(path.display().to_string()))
    };
    tidb_logutil::bg_logger().info(
        "TLS Certificates created",
        &[
            path_field("cert", cert),
            path_field("key", key),
            tidb_log::Field::new("validity", tidb_log::Value::Duration(VALIDITY.as_nanos() as i64)),
            tidb_log::Field::new("rsaKeySize", tidb_log::Value::I64(rsa_bits)),
        ],
    );
    Ok(())
}

/// One process configuration, shared by SQL reload and each new connection.
pub(crate) struct MysqlTlsManager {
    config: crate::NodeConfig,
    current: tidb_goruntime::sync::RwLock<Option<MysqlServerTls>>,
}

impl MysqlTlsManager {
    pub(crate) fn new(config: &crate::NodeConfig) -> Result<Arc<Self>, MysqlTlsError> {
        Ok(Arc::new(Self {
            config: config.clone(),
            current: tidb_goruntime::sync::RwLock::new(resolve_server_tls(config)?),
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
        tidb_logutil::bg_logger().info("Rotating automatically created TLS Certificates", &[]);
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
    exit: tidb_goruntime::chan::Sender<()>,
    worker: Option<tidb_goruntime::proc::JoinHandle<()>>,
}

impl TlsRotation {
    pub(crate) fn start(manager: Arc<MysqlTlsManager>) -> Option<Self> {
        manager
            .automatic()
            .then(|| Self::with_interval(manager, Duration::from_secs(30 * 24 * 60 * 60)))
    }

    fn with_interval(manager: Arc<MysqlTlsManager>, interval: Duration) -> Self {
        let (exit, receive) = tidb_goruntime::chan::unbounded();
        let worker = tidb_goruntime::go::spawn_os_thread(move || {
            while matches!(
                receive.recv_timeout(interval),
                Err(tidb_goruntime::chan::RecvTimeoutError::Timeout)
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
    Tls(Box<TlsConn>, bool),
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
            ClientStreamInner::Tls(stream, true) => stream.ssl().peer_certificate().is_some(),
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
        let cert = stream.ssl().peer_certificate()?.to_der().ok()?;
        let (_, cert) = x509_parser::parse_x509_certificate(&cert).ok()?;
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
            cipher: tidb_tls::cipher_suite_name(stream.cipher_suite()?).into(),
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
            ClientStreamInner::Tls(stream, _) => Some((stream.cipher_suite()?, stream.version()?)),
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
            version: stream.version()?,
            cipher_suite: stream.cipher_suite()?,
            peer_certificates: stream.peer_certificates(),
        })
    }

    /// Applies the session's command read timeout to the underlying socket.
    ///
    /// TLS changes the byte codec, not the socket authority. Updating the
    /// socket under the session keeps `SET wait_timeout` effective on
    /// the next command in both transport modes.
    pub fn set_read_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        match &*self.inner.lock().expect("client stream lock") {
            ClientStreamInner::Plain(stream) => stream.set_read_timeout(timeout),
            ClientStreamInner::Tls(stream, _) => stream.socket().set_read_timeout(timeout),
            ClientStreamInner::Upgrading => Err(io::Error::other("connection is mid-upgrade")),
        }
    }
}

impl ClientStream {
    /// Another handle on the connection's socket, for waiting on it.
    pub(crate) fn socket_handle(&self) -> io::Result<ClientSocket> {
        match &*self.inner.lock().expect("client stream lock") {
            ClientStreamInner::Plain(socket) => socket.try_clone(),
            ClientStreamInner::Tls(stream, _) => stream.socket().try_clone(),
            ClientStreamInner::Upgrading => Err(io::Error::other("connection is mid-upgrade")),
        }
    }

    /// One read that never waits on the client: the bytes already received
    /// (decrypted, for TLS), `WouldBlock` when none are, `Ok(0)` at the end
    /// of the stream. The stream is held only while it processes what the
    /// socket already holds, so writes never queue behind a waiting reader.
    pub(crate) fn read_nonblocking(&self, buffer: &mut [u8]) -> io::Result<usize> {
        Self::read_available(&mut self.inner.lock().expect("client stream lock"), buffer)
    }

    /// A liveness check must not wait for a writer stalled on the same client.
    pub(crate) fn probe_read(&self, buffer: &mut [u8]) -> io::Result<usize> {
        let mut stream = match self.inner.try_lock() {
            Ok(stream) => stream,
            Err(std::sync::TryLockError::WouldBlock) => return Err(io::ErrorKind::WouldBlock.into()),
            Err(std::sync::TryLockError::Poisoned(_)) => return Err(io::Error::other("client stream lock poisoned")),
        };
        Self::read_available(&mut stream, buffer)
    }

    fn read_available(stream: &mut ClientStreamInner, buffer: &mut [u8]) -> io::Result<usize> {
        match stream {
            ClientStreamInner::Plain(socket) => socket.recv_nonblocking(buffer),
            ClientStreamInner::Tls(stream, _) => stream.read_nonblocking(buffer),
            ClientStreamInner::Upgrading => Err(io::Error::other("connection is mid-upgrade")),
        }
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
            ClientStreamInner::Tls(stream, _) => stream.write_vectored(buffers),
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
    use std::io::{BufRead, BufReader};
    use std::net::TcpListener;
    use tidb_goruntime::chan as mpsc;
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
        let pair = KeyPair::from_pem(
            certificate.cert.pem().as_bytes(),
            certificate.signing_key.serialize_pem().as_bytes(),
        )
        .unwrap();
        let tls = MysqlServerTls::new(pair, None, None, "").unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let (sent, received) = mpsc::unbounded();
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

    fn leaf(tls: &MysqlServerTls) -> Vec<u8> {
        tls.certificate.get().chain[0].to_der().unwrap()
    }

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
        let original = leaf(&manager.current().unwrap());
        session.run("ALTER INSTANCE RELOAD TLS").unwrap();
        let reloaded = manager.current().unwrap();
        assert_ne!(original, leaf(&reloaded));
        fs::remove_file(&ca).unwrap();
        assert!(session.run("ALTER INSTANCE RELOAD TLS").is_err());
        assert!(Arc::ptr_eq(&manager.current().unwrap().certificate, &reloaded.certificate));
        session.attach_privileges(tidb_privilege::PrivilegeRegistry::default());
        session.set_user(tidb_parser::auth::UserIdentity::authenticated("limited", "localhost", "limited", "%"));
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
        let der = leaf(&initial);
        let (_, cert) =
            x509_parser::parse_x509_certificate(&der).unwrap();
        assert_eq!(
            cert.validity().not_after.timestamp() - cert.validity().not_before.timestamp(),
            90 * 24 * 60 * 60
        );
        let old = leaf(&initial);
        let runner = TlsRotation::with_interval(manager.clone(), Duration::from_millis(10));
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while leaf(&manager.current().unwrap()) == old {
            assert!(
                std::time::Instant::now() < deadline,
                "automatic renewal did not publish"
            );
            tidb_goruntime::proc::sleep(Duration::from_millis(2));
        }
        drop(runner);
        let retired = leaf(&manager.current().unwrap());
        tidb_goruntime::proc::sleep(Duration::from_millis(25));
        assert_eq!(leaf(&manager.current().unwrap()), retired);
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
    use std::io::BufReader;
    use rustls::pki_types::{CertificateDer, PrivateKeyDer};
    use rustls::StreamOwned;

    fn read_certificates(path: &Path) -> io::Result<Vec<CertificateDer<'static>>> {
        rustls_pemfile::certs(&mut BufReader::new(fs::File::open(path)?)).collect()
    }

    fn read_private_key(path: &Path) -> io::Result<PrivateKeyDer<'static>> {
        rustls_pemfile::private_key(&mut BufReader::new(fs::File::open(path)?)).map(Option::unwrap)
    }
    use crate::configured_user_store::ConfiguredUserStore;
    use crate::secure_transport::TransportKind;
    use std::net::TcpListener;
    use tidb_privilege::PrivilegeRegistry;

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
        let tls = MysqlServerTls::new(
            KeyPair::load(&dir.join("server.crt"), &dir.join("server.key")).unwrap(),
            None,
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
                    peer.peer_certificates().is_empty(),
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
            r#"{"ssl_type":3,"ssl_cipher":"TLS_AES_256_GCM_SHA384"}"#,
        ] {
            assert_eq!(
                handshake_policy(1, false, "TLSv1.3", Some(policy)),
                (true, true, false)
            );
        }
        let cipher = r#"{"ssl_type":3,"ssl_cipher":"TLS_AES_128_GCM_SHA256"}"#;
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
                Some(r#"{"ssl_type":3,"ssl_cipher":"TLS_AES_128_GCM_SHA256"}"#)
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
        let pair =
            KeyPair::from_pem(certificate.pem().as_bytes(), key.serialize_pem().as_bytes()).unwrap();
        let tls = MysqlServerTls::new(pair, None, None, "").unwrap();
        assert_eq!(
            tls.certificate_validity(),
            Ok((1_767_312_000, 1_825_977_600))
        );
    }
}

/// Material and clients Go's `crypto/tls` serves: certificates written by
/// `openssl x509 -req` without an extensions file (X.509 v1), RSA keys of
/// 1024 bits and clients that only know the CBC suites.
#[cfg(test)]
mod go_accepted_material_tests {
    use super::*;
    use openssl::asn1::Asn1Time;
    use openssl::hash::MessageDigest;
    use openssl::ssl::SslStream;
    use openssl::x509::{X509Builder, X509Name};
    use std::net::{TcpListener, TcpStream};

    /// A certificate for `name`, signed by `issuer` or by itself. `version` is
    /// the X.509 version less one, as in the certificate.
    fn certificate(name: &str, version: i32, bits: u32, issuer: Option<&KeyPair>) -> KeyPair {
        let key = PKey::from_rsa(openssl::rsa::Rsa::generate(bits).unwrap()).unwrap();
        let mut subject = X509Name::builder().unwrap();
        subject.append_entry_by_text("CN", name).unwrap();
        let subject = subject.build();
        let mut builder = X509Builder::new().unwrap();
        builder.set_version(version).unwrap();
        let serial = openssl::bn::BigNum::from_u32(7).unwrap().to_asn1_integer().unwrap();
        builder.set_serial_number(&serial).unwrap();
        builder.set_subject_name(&subject).unwrap();
        builder.set_issuer_name(issuer.map_or(&*subject, |issuer| issuer.chain[0].subject_name())).unwrap();
        builder.set_not_before(&Asn1Time::days_from_now(0).unwrap()).unwrap();
        builder.set_not_after(&Asn1Time::days_from_now(7).unwrap()).unwrap();
        builder.set_pubkey(&key).unwrap();
        // Go and OpenSSL both take a v3 issuer only with this extension.
        if version == 2 && issuer.is_none() {
            let ca = openssl::x509::extension::BasicConstraints::new().critical().ca().build().unwrap();
            builder.append_extension(ca).unwrap();
        }
        builder.sign(issuer.map_or(&key, |issuer| &issuer.key), MessageDigest::sha256()).unwrap();
        KeyPair::new(vec![builder.build()], key).unwrap()
    }

    struct Files(PathBuf);

    impl Files {
        fn new(test: &str) -> Self {
            let dir = std::env::temp_dir().join(format!("tidb-tls-{test}-{}", std::process::id()));
            fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }

        fn write(&self, name: &str, pair: &KeyPair) -> (PathBuf, PathBuf) {
            let paths = (self.0.join(format!("{name}.crt")), self.0.join(format!("{name}.key")));
            fs::write(&paths.0, pair.chain[0].to_pem().unwrap()).unwrap();
            fs::write(&paths.1, pair.key.private_key_to_pem_pkcs8().unwrap()).unwrap();
            paths
        }
    }

    impl Drop for Files {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    /// The node's own path from the configuration to the TLS material.
    fn configured(files: &Files, server: &KeyPair, ca: Option<&KeyPair>) -> MysqlServerTls {
        let mut config = crate::parse_node_config(["tidb-server", "--store", "unistore"]).unwrap();
        let (cert, key) = files.write("server", server);
        (config.ssl_cert, config.ssl_key) = (Some(cert), Some(key));
        config.ssl_ca = ca.map(|ca| files.write("ca", ca).0);
        resolve_server_tls(&config).unwrap().unwrap()
    }

    /// Go `Server.Stats` reads the certificate `GetCertificate` answers with,
    /// so replaced files show at once.
    #[test]
    fn the_validity_follows_replaced_files() {
        let files = Files::new("validity");
        let tls = configured(&files, &certificate("a", 2, 2048, None), None);
        let before = tls.certificate_validity().unwrap();
        let mut params = rcgen::CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
        params.not_before = rcgen::date_time_ymd(2026, 1, 2);
        params.not_after = rcgen::date_time_ymd(2027, 11, 12);
        let key = rcgen::KeyPair::generate().unwrap();
        let certificate = params.self_signed(&key).unwrap();
        let replaced =
            KeyPair::from_pem(certificate.pem().as_bytes(), key.serialize_pem().as_bytes()).unwrap();
        files.write("server", &replaced);
        assert_ne!(before, (1_767_312_000, 1_825_977_600));
        assert_eq!(tls.certificate_validity(), Ok((1_767_312_000, 1_825_977_600)));
    }

    struct Client {
        context: openssl::ssl::SslContextBuilder,
    }

    impl Client {
        fn new() -> Self {
            let mut context = SslContext::builder(SslMethod::tls_client()).unwrap();
            context.set_security_level(1);
            context.set_verify(SslVerifyMode::NONE);
            Self { context }
        }

        fn certificate(mut self, pair: &KeyPair) -> Self {
            self.context.set_certificate(&pair.chain[0]).unwrap();
            self.context.set_private_key(&pair.key).unwrap();
            self
        }

        /// The server's view of this client's connection, over which each side
        /// sent the other `size` bytes.
        fn connect(self, tls: &MysqlServerTls, size: usize) -> io::Result<ClientStream> {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let address = listener.local_addr().unwrap();
            let tls = tls.clone();
            let server = std::thread::spawn(move || {
                let socket = listener.accept().unwrap().0;
                socket.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
                let mut stream = ClientStream::plain(socket);
                stream.upgrade_to_tls(&tls)?;
                let mut received = vec![0; size];
                stream.read_exact(&mut received)?;
                let (head, tail) = received.split_at(size / 3);
                assert_eq!(stream.write_vectored(&[IoSlice::new(head), IoSlice::new(tail)])?, size);
                stream.flush()?;
                assert_eq!(stream.read(&mut [0; 8])?, 0, "the client's close_notify ends the stream");
                io::Result::Ok(stream)
            });
            let ssl = Ssl::new(&self.context.build()).unwrap();
            let socket = TcpStream::connect(address).unwrap();
            socket.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
            let mut client = SslStream::new(ssl, socket).unwrap();
            let sent: Vec<u8> = (0..size).map(|index| (index % 251) as u8).collect();
            // A TLS 1.3 client learns only from its first read that the server
            // refused its certificate.
            let mut received = vec![0; size];
            let answered = client.connect().is_ok()
                && client.write_all(&sent).is_ok()
                && client.read_exact(&mut received).is_ok();
            if answered {
                assert!(sent == received, "the bytes changed on the way");
                client.shutdown().unwrap();
            }
            let served = server.join().unwrap();
            assert_eq!(answered, served.is_ok());
            served
        }
    }

    fn cipher(stream: &ClientStream) -> (&'static str, &'static str) {
        let (cipher, version) = stream.negotiated_tls().unwrap();
        (tidb_tls::cipher_suite_name(cipher), if version == 0x0303 { "1.2" } else { "1.3" })
    }

    #[test]
    fn v1_certificates_and_short_rsa_keys_are_served() {
        let files = Files::new("v1");
        for (ca_version, version) in
            [(0, SslVersion::TLS1_2), (2, SslVersion::TLS1_2), (0, SslVersion::TLS1_3), (2, SslVersion::TLS1_3)]
        {
            let ca = certificate("ca", ca_version, 2048, None);
            let server = certificate("server", 0, 1024, Some(&ca));
            let user = certificate("user", 0, 1024, Some(&ca));
            let tls = configured(&files, &server, Some(&ca));
            let mut client = Client::new().certificate(&user);
            client.context.set_max_proto_version(Some(version)).unwrap();
            let stream = client.connect(&tls, 100_000).unwrap();
            assert!(stream.has_verified_client_certificate());
            let peer = stream.verified_tls_peer().unwrap();
            assert_eq!((peer.subject.as_str(), peer.issuer.as_str()), ("/CN=user", "/CN=ca"));
            assert_eq!(
                stream.tls_connection_state().unwrap().peer_certificates[0],
                user.chain[0].to_der().unwrap()
            );
        }
    }

    #[test]
    fn a_v1_client_certificate_of_another_ca_is_refused() {
        let files = Files::new("v1-refused");
        let ca = certificate("ca", 2, 2048, None);
        let other = certificate("ca", 2, 2048, None);
        let tls = configured(&files, &certificate("server", 0, 2048, Some(&ca)), Some(&ca));
        let user = certificate("user", 0, 2048, Some(&other));
        assert!(Client::new().certificate(&user).connect(&tls, 10).is_err());
    }

    /// Go's server chooses by its own preference: AES-128-GCM first, ChaCha20
    /// for a client that puts it before AES-GCM, CBC when nothing else is left.
    #[test]
    fn the_cipher_suite_is_the_one_gos_server_picks() {
        let files = Files::new("ciphers");
        let tls = configured(&files, &certificate("server", 2, 2048, None), None);
        let pick = |tls13: Option<&str>, tls12: &str| {
            let mut client = Client::new();
            match tls13 {
                Some(suites) => client.context.set_ciphersuites(suites).unwrap(),
                None => client.context.set_max_proto_version(Some(SslVersion::TLS1_2)).unwrap(),
            }
            client.context.set_cipher_list(tls12).unwrap();
            cipher(&client.connect(&tls, 40_000).unwrap())
        };
        let any = "ECDHE-RSA-AES256-GCM-SHA384:ECDHE-RSA-AES128-GCM-SHA256";
        for (tls13, tls12, expected) in [
            (Some("TLS_AES_256_GCM_SHA384:TLS_CHACHA20_POLY1305_SHA256:TLS_AES_128_GCM_SHA256"), any,
                ("TLS_AES_128_GCM_SHA256", "1.3")),
            (Some("TLS_CHACHA20_POLY1305_SHA256:TLS_AES_128_GCM_SHA256"), any,
                ("TLS_CHACHA20_POLY1305_SHA256", "1.3")),
            (None, any, ("ECDHE-RSA-AES128-GCM-SHA256", "1.2")),
            (None, "ECDHE-RSA-CHACHA20-POLY1305:ECDHE-RSA-AES128-GCM-SHA256",
                ("ECDHE-RSA-CHACHA20-POLY1305", "1.2")),
            (None, "ECDHE-RSA-AES256-SHA", ("ECDHE-RSA-AES256-SHA", "1.2")),
        ] {
            assert_eq!(pick(tls13, tls12), expected);
        }
    }

    /// A resumed session keeps the certificate its first handshake verified
    /// (Go's session ticket carries the verified chains).
    #[test]
    fn a_resumed_session_keeps_its_verified_certificate() {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../tidb-pd-client/testdata/tls");
        let read = |name: &str| fs::read(dir.join(name)).unwrap();
        let pair = KeyPair::load(&dir.join("server.crt"), &dir.join("server.key")).unwrap();
        let tls = MysqlServerTls::new(pair, None, Some(&dir.join("ca.crt")), "").unwrap();
        let mut roots = rustls::RootCertStore::empty();
        for ca in rustls_pemfile::certs(&mut &*read("ca.crt")) {
            roots.add(ca.unwrap()).unwrap();
        }
        let config = Arc::new(
            rustls::ClientConfig::builder_with_provider(Arc::new(
                rustls::crypto::ring::default_provider(),
            ))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_client_auth_cert(
                rustls_pemfile::certs(&mut &*read("client.crt")).map(Result::unwrap).collect(),
                rustls_pemfile::private_key(&mut &*read("client.key")).unwrap().unwrap(),
            )
            .unwrap(),
        );
        for kind in [rustls::HandshakeKind::Full, rustls::HandshakeKind::Resumed] {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let address = listener.local_addr().unwrap();
            let tls = tls.clone();
            let server = std::thread::spawn(move || {
                let mut stream = ClientStream::plain(listener.accept().unwrap().0);
                stream.upgrade_to_tls(&tls).unwrap();
                stream.write_all(&[42]).unwrap();
                stream.verified_tls_peer().unwrap().subject
            });
            let client =
                rustls::ClientConnection::new(Arc::clone(&config), "localhost".try_into().unwrap()).unwrap();
            let mut client = rustls::StreamOwned::new(client, TcpStream::connect(address).unwrap());
            client.read_exact(&mut [0]).unwrap();
            assert_eq!(client.conn.handshake_kind(), Some(kind));
            assert_eq!(server.join().unwrap(), "/CN=tidb-test-client");
        }
    }

    /// A 1024-bit `rsa-key-size` makes a certificate the server can use, and
    /// each failure to load one is worded as Go's.
    #[test]
    fn generated_and_broken_material() {
        let files = Files::new("material");
        let mut config = crate::parse_node_config(["tidb-server", "--store", "unistore"]).unwrap();
        config.auto_tls = true;
        config.global_config.security.rsa_key_size = 1024;
        config.spill_storage.path = files.0.clone();
        let tls = resolve_server_tls(&config).unwrap().unwrap();
        assert_eq!(cipher(&Client::new().connect(&tls, 10).unwrap()).1, "1.3");

        let first = files.write("first", &certificate("first", 0, 1024, None));
        let second = files.write("second", &certificate("second", 0, 1024, None));
        let mut load = |cert: &Path, key: &Path| {
            (config.ssl_cert, config.ssl_key) = (Some(cert.to_owned()), Some(key.to_owned()));
            resolve_server_tls(&config).unwrap_err().to_string()
        };
        assert_eq!(load(&first.0, &second.1), "tls: private key does not match public key");
        let missing = files.0.join("missing.pem");
        assert_eq!(
            load(&missing, &first.1),
            format!("open {}: no such file or directory", missing.display())
        );
    }
}
