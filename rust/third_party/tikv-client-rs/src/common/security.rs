// Copyright 2018 TiKV Project Authors. Licensed under Apache-2.0.

use std::fs::File;
use std::io::Read;
use std::path::Path;
use std::path::PathBuf;
use std::time::Duration;

use regex::Regex;
use tonic::transport::Channel as TonicChannel;
use tonic::transport::ClientTlsConfig;
use tonic::transport::Identity;
use tonic::transport::{Certificate, Endpoint};

use crate::go::transport::Channel;
use crate::internal_err;
use crate::Result;

/// grpc-go's `minConnectTimeout`: how long one dial may take when the caller
/// sets no deadline of its own.
pub(crate) const GRPC_MIN_CONNECT_TIMEOUT: Duration = Duration::from_secs(20);

lazy_static::lazy_static! {
    static ref SCHEME_REG: Regex = Regex::new(r"^\s*(https?://)").unwrap();
}

fn check_pem_file(tag: &str, path: &Path) -> Result<File> {
    File::open(path)
        .map_err(|e| internal_err!("failed to open {} to load {}: {:?}", path.display(), tag, e))
}

fn load_pem_file(tag: &str, path: &Path) -> Result<Vec<u8>> {
    let mut file = check_pem_file(tag, path)?;
    let mut key = vec![];
    file.read_to_end(&mut key)
        .map_err(|e| {
            internal_err!(
                "failed to load {} from path {}: {:?}",
                tag,
                path.display(),
                e
            )
        })
        .map(|_| key)
}

/// Manages the TLS protocol
#[derive(Debug, Default)]
pub struct SecurityManager {
    /// The path to the PEM encoding of the server’s CA certificates.
    ca_path: Option<PathBuf>,
    /// The path to the PEM encoding of the server’s certificate chain.
    cert_path: Option<PathBuf>,
    /// The path to the file that contains the PEM encoding of the server’s private key.
    key_path: Option<PathBuf>,
}

impl SecurityManager {
    /// Load a CA-only TLS configuration from a file.
    pub fn load_ca(ca_path: impl AsRef<Path>) -> Result<SecurityManager> {
        let ca_path = ca_path.as_ref().to_path_buf();
        check_pem_file("ca", &ca_path)?;
        Ok(SecurityManager {
            ca_path: Some(ca_path),
            cert_path: None,
            key_path: None,
        })
    }

    /// Load TLS configuration from files.
    pub fn load(
        ca_path: impl AsRef<Path>,
        cert_path: impl AsRef<Path>,
        key_path: impl Into<PathBuf>,
    ) -> Result<SecurityManager> {
        let ca_path = ca_path.as_ref().to_path_buf();
        let cert_path = cert_path.as_ref().to_path_buf();
        let key_path = key_path.into();
        check_pem_file("ca", &ca_path)?;
        check_pem_file("certificate", &cert_path)?;
        check_pem_file("private key", &key_path)?;
        Ok(SecurityManager {
            ca_path: Some(ca_path),
            cert_path: Some(cert_path),
            key_path: Some(key_path),
        })
    }

    pub fn tls_configured(&self) -> bool {
        self.ca_path.is_some()
    }

    /// The CA, certificate and private-key PEM paths, for HTTP clients that
    /// build their own TLS connector from the same configuration.
    pub fn tls_paths(&self) -> (Option<&Path>, Option<&Path>, Option<&Path>) {
        (
            self.ca_path.as_deref(),
            self.cert_path.as_deref(),
            self.key_path.as_deref(),
        )
    }

    pub(crate) async fn store_origin(
        &self,
        address: &str,
    ) -> Result<(tonic::codegen::http::Uri, Option<crate::go::transport::Tls>)> {
        let address = SCHEME_REG.replace(address, "");
        if self.tls_configured() {
            let (ca, identity) = self.load_tls_materials().await?;
            Ok((
                format!("https://{address}").parse()?,
                Some(crate::go::transport::Tls { ca, identity }),
            ))
        } else {
            Ok((format!("http://{address}").parse()?, None))
        }
    }

    /// Connect to gRPC server using TLS connection. If TLS is not configured, use normal connection.
    pub async fn connect<Factory, Client>(
        &self,
        // env: Arc<Environment>,
        addr: &str,
        factory: Factory,
    ) -> Result<Client>
    where
        Factory: FnOnce(Channel) -> Client,
    {
        self.connect_with_keepalive(
            addr,
            Duration::from_secs(10),
            Duration::from_secs(3),
            factory,
        )
        .await
    }

    /// Connect using explicit gRPC TCP keepalive settings.
    pub async fn connect_with_keepalive<Factory, Client>(
        &self,
        addr: &str,
        keepalive_time: Duration,
        keepalive_timeout: Duration,
        factory: Factory,
    ) -> Result<Client>
    where
        Factory: FnOnce(Channel) -> Client,
    {
        self.connect_with_http2_settings(
            addr,
            keepalive_time,
            keepalive_timeout,
            None,
            None,
            factory,
        )
        .await
    }

    /// Connect using explicit HTTP/2 keepalive and flow-control settings.
    pub async fn connect_with_http2_settings<Factory, Client>(
        &self,
        addr: &str,
        keepalive_time: Duration,
        keepalive_timeout: Duration,
        initial_stream_window_size: Option<u32>,
        initial_connection_window_size: Option<u32>,
        factory: Factory,
    ) -> Result<Client>
    where
        Factory: FnOnce(Channel) -> Client,
    {
        self.connect_with_http2_settings_and_timeout(
            addr,
            keepalive_time,
            keepalive_timeout,
            initial_stream_window_size,
            initial_connection_window_size,
            None,
            factory,
        )
        .await
    }

    /// Connect using explicit HTTP/2 settings and an optional transport dial
    /// deadline. The deadline is separate from per-request RPC deadlines.
    #[allow(clippy::too_many_arguments)]
    pub async fn connect_with_http2_settings_and_timeout<Factory, Client>(
        &self,
        addr: &str,
        keepalive_time: Duration,
        keepalive_timeout: Duration,
        initial_stream_window_size: Option<u32>,
        initial_connection_window_size: Option<u32>,
        connect_timeout: Option<Duration>,
        factory: Factory,
    ) -> Result<Client>
    where
        Factory: FnOnce(Channel) -> Client,
    {
        if let Some(transport) = crate::go::transport::shared() {
            let settings = self
                .transport_settings(
                    addr,
                    keepalive_time,
                    keepalive_timeout,
                    initial_stream_window_size,
                    initial_connection_window_size,
                    connect_timeout.unwrap_or(GRPC_MIN_CONNECT_TIMEOUT),
                )
                .await?;
            return Ok(factory((transport.connect)(settings).await?));
        }
        let mut channel = self
            .channel_endpoint(
                addr,
                keepalive_time,
                keepalive_timeout,
                initial_stream_window_size,
                initial_connection_window_size,
            )
            .await?;
        if let Some(connect_timeout) = connect_timeout {
            channel = channel.connect_timeout(connect_timeout);
        }
        let channel = channel.executor(crate::go::LocalExecutor).connect().await?;
        Ok(factory(channel.into()))
    }

    /// [`Self::connect_with_http2_settings_and_timeout`] without the dial: the
    /// first call on the channel dials, and so does the first one after the
    /// connection ends (grpc-go's non-blocking `DialContext`).
    pub(crate) async fn lazy_channel(
        &self,
        addr: &str,
        keepalive_time: Duration,
        keepalive_timeout: Duration,
        initial_stream_window_size: Option<u32>,
        initial_connection_window_size: Option<u32>,
        dial_timeout: Duration,
    ) -> Result<Channel> {
        if let Some(transport) = crate::go::transport::shared() {
            let settings = self
                .transport_settings(
                    addr,
                    keepalive_time,
                    keepalive_timeout,
                    initial_stream_window_size,
                    initial_connection_window_size,
                    dial_timeout,
                )
                .await?;
            return Ok((transport.connect_lazy)(settings));
        }
        let endpoint = self
            .channel_endpoint(
                addr,
                keepalive_time,
                keepalive_timeout,
                initial_stream_window_size,
                initial_connection_window_size,
            )
            .await?;
        Ok(endpoint.connect_timeout(dial_timeout).executor(crate::go::LocalExecutor).connect_lazy().into())
    }

    /// The embedder's settings for a connection to `addr`: its origin and
    /// TLS material, keepalive, flow-control windows and dial deadline.
    pub(crate) async fn transport_settings(
        &self,
        addr: &str,
        keepalive_time: Duration,
        keepalive_timeout: Duration,
        initial_stream_window_size: Option<u32>,
        initial_connection_window_size: Option<u32>,
        dial_timeout: Duration,
    ) -> Result<crate::go::transport::Settings> {
        let (origin, tls) = self.store_origin(addr).await?;
        Ok(crate::go::transport::Settings {
            origin,
            tls,
            keepalive: keepalive_time,
            keepalive_timeout,
            stream_window: initial_stream_window_size,
            connection_window: initial_connection_window_size,
            dial_timeout,
        })
    }

    /// Build the same verified transport settings without initiating I/O.
    /// PD discovery retains lazy channels; ordinary KV callers dial eagerly.
    pub(crate) async fn channel_endpoint(
        &self,
        addr: &str,
        keepalive_time: Duration,
        keepalive_timeout: Duration,
        initial_stream_window_size: Option<u32>,
        initial_connection_window_size: Option<u32>,
    ) -> Result<Endpoint> {
        if self.tls_configured() {
            self.tls_channel(
                addr,
                keepalive_time,
                keepalive_timeout,
                initial_stream_window_size,
                initial_connection_window_size,
            )
            .await
        } else {
            self.default_channel(
                addr,
                keepalive_time,
                keepalive_timeout,
                initial_stream_window_size,
                initial_connection_window_size,
            )
            .await
        }
    }

    async fn tls_channel(
        &self,
        addr: &str,
        keepalive_time: Duration,
        keepalive_timeout: Duration,
        initial_stream_window_size: Option<u32>,
        initial_connection_window_size: Option<u32>,
    ) -> Result<Endpoint> {
        let (ca, identity) = self.load_tls_materials().await?;
        let addr = "https://".to_string() + &SCHEME_REG.replace(addr, "");
        let builder = self.endpoint(
            addr.to_string(),
            keepalive_time,
            keepalive_timeout,
            initial_stream_window_size,
            initial_connection_window_size,
        )?;
        // rustls needs a process crypto provider; this crate builds rustls
        // with `ring` only, so that is the one installed when none is.
        if rustls::crypto::CryptoProvider::get_default().is_none() {
            let _ = rustls::crypto::ring::default_provider().install_default();
        }
        let mut tls = ClientTlsConfig::new().ca_certificate(Certificate::from_pem(ca));
        if let Some((cert, key)) = identity {
            tls = tls.identity(Identity::from_pem(cert, key));
        }
        let builder = builder.tls_config(tls)?;
        Ok(builder)
    }

    async fn load_tls_materials(&self) -> Result<(Vec<u8>, Option<(Vec<u8>, Vec<u8>)>)> {
        let ca_path = self
            .ca_path
            .clone()
            .ok_or_else(|| internal_err!("TLS is not configured"))?;
        let cert_path = self.cert_path.clone();
        let key_path = self.key_path.clone();

        let read = move || -> Result<_> {
            let identity = match (cert_path, key_path) {
                (Some(cert), Some(key)) => Some((
                    load_pem_file("certificate", &cert)?,
                    load_pem_file("private key", &key)?,
                )),
                _ => None,
            };
            Ok((load_pem_file("ca", &ca_path)?, identity))
        };
        // An embedder's goroutine reads the files in place, as Go's
        // `ToTLSConfig` does; the standalone client keeps them off its
        // runtime's workers.
        if crate::go::transport::shared().is_some() {
            return read();
        }
        tokio::runtime::Handle::current().spawn_blocking(read).await?
    }

    async fn default_channel(
        &self,
        addr: &str,
        keepalive_time: Duration,
        keepalive_timeout: Duration,
        initial_stream_window_size: Option<u32>,
        initial_connection_window_size: Option<u32>,
    ) -> Result<Endpoint> {
        let addr = "http://".to_string() + &SCHEME_REG.replace(addr, "");
        self.endpoint(
            addr,
            keepalive_time,
            keepalive_timeout,
            initial_stream_window_size,
            initial_connection_window_size,
        )
    }

    fn endpoint(
        &self,
        addr: String,
        keepalive_time: Duration,
        keepalive_timeout: Duration,
        initial_stream_window_size: Option<u32>,
        initial_connection_window_size: Option<u32>,
    ) -> Result<Endpoint> {
        let endpoint = TonicChannel::from_shared(addr)?
            .tcp_nodelay(true)
            .http2_keep_alive_interval(keepalive_time)
            .keep_alive_timeout(keepalive_timeout)
            .initial_stream_window_size(initial_stream_window_size)
            .initial_connection_window_size(initial_connection_window_size);
        Ok(endpoint)
    }
}

#[cfg(test)]
mod tests {
    use std::fs::File;
    use std::io::Write;
    use std::path::PathBuf;

    use tempfile;

    use super::*;

    #[tokio::test]
    async fn test_security() {
        let temp = tempfile::tempdir().unwrap();
        let example_ca = temp.path().join("ca");
        let example_cert = temp.path().join("cert");
        let example_pem = temp.path().join("key");
        for (id, f) in [&example_ca, &example_cert, &example_pem]
            .iter()
            .enumerate()
        {
            File::create(f).unwrap().write_all(&[id as u8]).unwrap();
        }
        let cert_path: PathBuf = format!("{}", example_cert.display()).into();
        let key_path: PathBuf = format!("{}", example_pem.display()).into();
        let ca_path: PathBuf = format!("{}", example_ca.display()).into();
        let mgr = SecurityManager::load(ca_path, cert_path, &key_path).unwrap();
        assert!(mgr.tls_configured());
        let (ca, identity) = mgr.load_tls_materials().await.unwrap();
        let (cert, key) = identity.unwrap();
        assert_eq!(ca, vec![0]);
        assert_eq!(cert, vec![1]);
        assert_eq!(key, vec![2]);
    }

    #[tokio::test]
    async fn test_security_reload() {
        let temp = tempfile::tempdir().unwrap();
        let example_ca = temp.path().join("ca");
        let example_cert = temp.path().join("cert");
        let example_pem = temp.path().join("key");
        for (id, f) in [&example_ca, &example_cert, &example_pem]
            .iter()
            .enumerate()
        {
            File::create(f).unwrap().write_all(&[id as u8]).unwrap();
        }

        let mgr = SecurityManager::load(&example_ca, &example_cert, &example_pem).unwrap();
        let first = mgr.load_tls_materials().await.unwrap();

        File::create(&example_ca)
            .unwrap()
            .write_all(&[9, 9])
            .unwrap();
        File::create(&example_cert)
            .unwrap()
            .write_all(&[8, 8, 8])
            .unwrap();
        File::create(&example_pem)
            .unwrap()
            .write_all(&[7, 7, 7, 7])
            .unwrap();

        let second = mgr.load_tls_materials().await.unwrap();
        assert_ne!(first, second);
        assert_eq!(second.0, vec![9, 9]);
        assert_eq!(second.1.as_ref().unwrap().0, vec![8, 8, 8]);
        assert_eq!(second.1.as_ref().unwrap().1, vec![7, 7, 7, 7]);
    }
}
