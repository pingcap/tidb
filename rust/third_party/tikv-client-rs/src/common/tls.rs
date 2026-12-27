// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! client-go `Security.ToTLSConfig`: the cluster's certificate authority and
//! key pair as a TLS configuration.

use std::io::Cursor;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use rustls::client::ResolvesClientCert;
use rustls::crypto::CryptoProvider;
use rustls::server::{ClientHello, ResolvesServerCert};
use rustls::sign::CertifiedKey;
use rustls::{ClientConfig, RootCertStore, SignatureScheme};

/// The process's crypto provider; `ring` when none is installed.
fn provider() -> Arc<CryptoProvider> {
    CryptoProvider::get_default()
        .cloned()
        .unwrap_or_else(|| Arc::new(rustls::crypto::ring::default_provider()))
}

/// The files of a certificate chain and its key. Every handshake reads them
/// again (Go's `GetCertificate` and `GetClientCertificate`), so a renewed
/// certificate is used without a restart.
#[derive(Debug)]
pub struct KeyPairFiles {
    cert: PathBuf,
    key: PathBuf,
}

impl KeyPairFiles {
    /// The pair in `cert` and `key`, loaded once to test it.
    pub fn new(cert: &Path, key: &Path) -> Result<Self, String> {
        let pair = Self {
            cert: cert.to_owned(),
            key: key.to_owned(),
        };
        pair.load()?;
        Ok(pair)
    }

    /// Go `tls.LoadX509KeyPair`.
    fn load(&self) -> Result<CertifiedKey, String> {
        let load = || -> Result<CertifiedKey, String> {
            let read = |path: &Path| {
                std::fs::read(path).map_err(|error| format!("open {}: {error}", path.display()))
            };
            let chain = rustls_pemfile::certs(&mut Cursor::new(read(&self.cert)?))
                .collect::<Result<Vec<_>, _>>()
                .map_err(|error| error.to_string())?;
            if chain.is_empty() {
                return Err("no certificate found".to_owned());
            }
            let key = rustls_pemfile::private_key(&mut Cursor::new(read(&self.key)?))
                .map_err(|error| error.to_string())?
                .ok_or("no private key found")?;
            CertifiedKey::from_der(chain, key, &provider()).map_err(|error| error.to_string())
        };
        load().map_err(|error| format!("could not load client key pair: {error}"))
    }

    fn resolve(&self) -> Option<Arc<CertifiedKey>> {
        self.load()
            .map(Arc::new)
            .inspect_err(|error| log::warn!("{error}"))
            .ok()
    }
}

impl ResolvesClientCert for KeyPairFiles {
    fn resolve(&self, _: &[&[u8]], _: &[SignatureScheme]) -> Option<Arc<CertifiedKey>> {
        self.resolve()
    }

    fn has_certs(&self) -> bool {
        true
    }
}

impl ResolvesServerCert for KeyPairFiles {
    fn resolve(&self, _: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        self.resolve()
    }
}

/// The certificates of the PEM file `ca`, as the only trusted roots.
pub fn cert_pool(ca: &Path) -> Result<RootCertStore, String> {
    let ca =
        std::fs::read(ca).map_err(|error| format!("could not read ca certificate: {error}"))?;
    let failed = || "failed to append ca certs".to_owned();
    let certs = rustls_pemfile::certs(&mut ca.as_slice())
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| failed())?;
    let mut roots = RootCertStore::empty();
    if roots.add_parsable_certificates(certs).0 == 0 {
        return Err(failed());
    }
    Ok(roots)
}

/// A client's TLS configuration: `ca` as its only roots and, when both files
/// are given, `key_pair` (certificate, key) as its identity.
pub fn to_tls_config(ca: &Path, key_pair: Option<(&Path, &Path)>) -> Result<ClientConfig, String> {
    let builder = ClientConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .map_err(|error| error.to_string())?
        .with_root_certificates(cert_pool(ca)?);
    Ok(match key_pair {
        Some((cert, key)) => {
            builder.with_client_cert_resolver(Arc::new(KeyPairFiles::new(cert, key)?))
        }
        None => builder.with_no_client_auth(),
    })
}
