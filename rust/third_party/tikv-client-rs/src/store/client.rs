// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.

use std::any::Any;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use async_trait::async_trait;
use futures::Stream;
use tokio::sync::Notify;
use tonic::codec::CompressionEncoding;
use tonic::codegen::http;
use tonic::metadata::MetadataValue;
use crate::go::transport::Channel;
use tonic::IntoRequest;
use tonic::Request as TonicRequest;

use super::batch::{
    BatchCommandEntry, BatchCommandSubmission, BatchCommandsDispatcher, BatchCommandsWorker,
    BatchRequestStageMetrics,
};
use super::Request;
use super::ResourceControlPatch;
use crate::proto::debugpb::debug_client::DebugClient;
use crate::proto::kvrpcpb;
use crate::proto::tikvpb::tikv_client::TikvClient;
use crate::SecurityManager;
use crate::{Error, Result};

pub mod connection_thread;

const READ_TIMEOUT_SHORT: Duration = Duration::from_secs(30);

#[derive(Clone, Copy)]
#[repr(u8)]
enum GrpcConnectionState {
    Idle,
    Connecting,
    Ready,
    TransientFailure,
}

impl GrpcConnectionState {
    fn name(self) -> &'static str {
        match self {
            Self::Idle => "IDLE",
            Self::Connecting => "CONNECTING",
            Self::Ready => "READY",
            Self::TransientFailure => "TRANSIENT_FAILURE",
        }
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct ResolveLockCollapseKey {
    region_id: u64,
    start_version: u64,
    is_async: bool,
}

#[derive(Clone)]
enum CollapsedResolveLockError {
    GrpcApi(tonic::Status),
    Connection {
        source: Box<CollapsedResolveLockError>,
        address: String,
        version: u64,
    },
    Message(String),
}

impl CollapsedResolveLockError {
    fn from_error(error: crate::Error) -> Self {
        match error {
            crate::Error::GrpcAPI(status) => Self::GrpcApi(status),
            crate::Error::Connection {
                source,
                address,
                version,
            } => Self::Connection {
                source: Box::new(Self::from_error(*source)),
                address,
                version,
            },
            error => Self::Message(error.to_string()),
        }
    }

    fn to_error(&self) -> crate::Error {
        match self {
            Self::GrpcApi(status) => crate::Error::GrpcAPI(status.clone()),
            Self::Connection {
                source,
                address,
                version,
            } => crate::Error::Connection {
                source: Box::new(source.to_error()),
                address: address.clone(),
                version: *version,
            },
            Self::Message(message) => crate::Error::StringError(message.clone()),
        }
    }
}

type CollapsedResolveLockResult =
    std::result::Result<kvrpcpb::ResolveLockResponse, CollapsedResolveLockError>;

#[derive(Default)]
struct ResolveLockFlight {
    result: Mutex<Option<CollapsedResolveLockResult>>,
    ready: Notify,
}

impl ResolveLockFlight {
    fn complete(&self, result: CollapsedResolveLockResult) {
        *self.result.lock().unwrap() = Some(result);
        self.ready.notify_waiters();
    }

    async fn wait(&self) -> CollapsedResolveLockResult {
        loop {
            let notified = self.ready.notified();
            if let Some(result) = self.result.lock().unwrap().clone() {
                return result;
            }
            notified.await;
        }
    }
}

#[derive(Clone, Default)]
struct ResolveLockCollapser {
    flights: Arc<Mutex<HashMap<ResolveLockCollapseKey, Arc<ResolveLockFlight>>>>,
}

lazy_static::lazy_static! {
    // client-go deliberately owns one process-wide `resolveRegionSf` group,
    // rather than one group per RPC client or address.
    static ref RESOLVE_LOCK_COLLAPSER: ResolveLockCollapser = ResolveLockCollapser::default();
}

/// Client-go's fixed `internal/client.dialTimeout`. This transport-lifecycle
/// deadline is intentionally independent of the caller's RPC timeout.
pub(crate) const TIKV_DIAL_TIMEOUT: Duration = Duration::from_secs(5);

/// A trait for connecting to TiKV stores.
#[async_trait]
pub trait KvConnect: Sized + Send + Sync + 'static {
    type KvClient: KvClient + Clone + Send + Sync + 'static;

    async fn connect(&self, address: &str) -> Result<Self::KvClient>;

    /// client-go `Client.SendRequest`'s connection for a request whose
    /// `StoreTp` is `store_type`. client-go's RPC client dials every store
    /// type alike; a wrapper such as TiDB's mock-store `clientRedirector`
    /// routes TiDB requests by it.
    async fn connect_with_store_type(
        &self,
        address: &str,
        _store_type: super::EndpointType,
    ) -> Result<Self::KvClient> {
        self.connect(address).await
    }

    /// client-go `NewRPCClient(WithCodec(codec))`, for a codec of keyspace
    /// `keyspace_id`: a connector to TiKV names it on every connection.
    fn with_keyspace_id(self, _keyspace_id: u32) -> Self {
        self
    }
}

/// client-go `keyspaceIdMetadataKey`.
const KEYSPACE_ID_METADATA_KEY: http::HeaderName = http::HeaderName::from_static("tikv-keyspace-id");

#[derive(Clone)]
pub struct TikvConnect {
    security_mgr: Arc<SecurityManager>,
    timeout: Duration,
    dial_timeout: Duration,
    grpc_max_decoding_message_size: usize,
    send_gzip_requests: bool,
    grpc_keepalive_time: Duration,
    grpc_keepalive_timeout: Duration,
    grpc_initial_stream_window_size: Option<u32>,
    grpc_initial_connection_window_size: Option<u32>,
    grpc_connection_count: usize,
    batch_config: crate::config::TiKvClient,
    open_tracing_enable: bool,
    /// client-go `option.codec.GetKeyspaceID()`; `None` for `NullspaceID`.
    keyspace_id: Option<u32>,
}

impl TikvConnect {
    /// client-go `newConnPool`: it dials nothing, so a store that cannot be
    /// reached fails the request that is sent to it, like one that went away.
    async fn connect_channels(&self, address: &str) -> Result<KvRpcClient> {
        self.connect_channels_with_count(address, self.grpc_connection_count, false)
            .await
    }

    /// A pool of `connection_count` connections, dialed now if `dial`.
    pub(super) async fn connect_channels_with_count(
        &self,
        address: &str,
        connection_count: usize,
        dial: bool,
    ) -> Result<KvRpcClient> {
        let connection_count = connection_count.max(1);
        let mut clients = Vec::with_capacity(connection_count);
        let mut debug_clients = Vec::with_capacity(connection_count);
        let mut channels = Vec::with_capacity(connection_count);
        for _ in 0..connection_count {
            let channel = if dial {
                self.security_mgr
                    .connect_with_http2_settings_and_timeout(
                        address,
                        self.grpc_keepalive_time,
                        self.grpc_keepalive_timeout,
                        self.grpc_initial_stream_window_size,
                        self.grpc_initial_connection_window_size,
                        Some(self.dial_timeout),
                        |channel| channel,
                    )
                    .await?
            } else {
                self.security_mgr
                    .lazy_channel(
                        address,
                        self.grpc_keepalive_time,
                        self.grpc_keepalive_timeout,
                        self.grpc_initial_stream_window_size,
                        self.grpc_initial_connection_window_size,
                        self.dial_timeout,
                    )
                    .await?
            };
            let debug_client = DebugClient::new(channel.clone())
                .max_decoding_message_size(self.grpc_max_decoding_message_size)
                .accept_compressed(CompressionEncoding::Gzip);
            let debug_client = if self.send_gzip_requests {
                debug_client.send_compressed(CompressionEncoding::Gzip)
            } else {
                debug_client
            };
            // The keyspace, so TiKV can identify the tenant before decoding
            // the message. Debug requests go without.
            let channel = match self.keyspace_id {
                Some(id) => channel.with_header(KEYSPACE_ID_METADATA_KEY, id.into()),
                None => channel,
            };
            let client = TikvClient::new(channel.clone())
                .max_decoding_message_size(self.grpc_max_decoding_message_size)
                .accept_compressed(CompressionEncoding::Gzip);
            let client = if self.send_gzip_requests {
                client.send_compressed(CompressionEncoding::Gzip)
            } else {
                client
            };
            clients.push(client);
            debug_clients.push(debug_client);
            channels.push(channel);
        }
        let mut client = KvRpcClient::new_with_debug_clients(clients, debug_clients, self.timeout)
            .with_channels(channels)
            .with_open_tracing(self.open_tracing_enable);
        client.stream_settings = Some(StreamSettings {
            max_decoding_message_size: self.grpc_max_decoding_message_size,
            send_gzip: self.send_gzip_requests,
        });
        Ok(client)
    }

    /// client-go `NewRPCClient` with the options `config` carries: timeouts,
    /// message size, compression, keepalive, window sizes, connection count,
    /// batching and tracing.
    pub fn from_config(security_mgr: Arc<SecurityManager>, config: &crate::Config) -> Self {
        Self::new_with_grpc_compression(
            security_mgr,
            config.timeout,
            config.grpc_max_decoding_message_size,
            &config.tikv_client.grpc_compression_type,
            Duration::from_secs(config.tikv_client.grpc_keep_alive_time),
            Duration::from_secs_f64(config.tikv_client.grpc_keep_alive_timeout),
            u32::try_from(config.tikv_client.grpc_initial_window_size)
                .ok()
                .filter(|size| *size > 0),
            u32::try_from(config.tikv_client.grpc_initial_conn_window_size)
                .ok()
                .filter(|size| *size > 0),
            config.tikv_client.grpc_connection_count as usize,
        )
        .with_open_tracing(config.open_tracing_enable)
        .with_tikv_client_config(config.tikv_client.clone())
    }

    /// client-go `NewRPCClient(WithSecurity(config.Security.ClusterSecurity()))`:
    /// [`Self::from_config`] with the TLS settings `config` names.
    pub fn new_rpc_client(config: &crate::Config) -> Result<Self> {
        let security_mgr = config
            .security_manager()
            .map_err(|error| Error::StringError(error.to_string()))?;
        Ok(Self::from_config(Arc::new(security_mgr), config))
    }

    /// Construct a connector using client-go's default `none` request
    /// compression setting.
    pub fn new(
        security_mgr: Arc<SecurityManager>,
        timeout: Duration,
        grpc_max_decoding_message_size: usize,
    ) -> Self {
        Self::new_with_grpc_compression(
            security_mgr,
            timeout,
            grpc_max_decoding_message_size,
            "none",
            Duration::from_secs(10),
            Duration::from_secs(3),
            Some(1 << 27),
            Some(1 << 27),
            4,
        )
    }

    /// Construct a connector from client-go's validated
    /// `grpc-compression-type` setting (`none` or `gzip`).
    pub fn new_with_grpc_compression(
        security_mgr: Arc<SecurityManager>,
        timeout: Duration,
        grpc_max_decoding_message_size: usize,
        grpc_compression_type: &str,
        grpc_keepalive_time: Duration,
        grpc_keepalive_timeout: Duration,
        grpc_initial_stream_window_size: Option<u32>,
        grpc_initial_connection_window_size: Option<u32>,
        grpc_connection_count: usize,
    ) -> Self {
        Self {
            security_mgr,
            timeout,
            dial_timeout: TIKV_DIAL_TIMEOUT,
            grpc_max_decoding_message_size,
            send_gzip_requests: grpc_compression_type == "gzip",
            grpc_keepalive_time,
            grpc_keepalive_timeout,
            grpc_initial_stream_window_size,
            grpc_initial_connection_window_size,
            grpc_connection_count,
            batch_config: crate::config::TiKvClient::default(),
            open_tracing_enable: false,
            keyspace_id: None,
        }
    }

    /// Retains the complete TiKV-client subsection for the per-store
    /// BatchCommands worker. The connection settings above are extracted for
    /// Tonic construction; batching must keep the source configuration as a
    /// whole because its collection policy has several coupled fields.
    pub fn with_tikv_client_config(mut self, config: crate::config::TiKvClient) -> Self {
        self.batch_config = config;
        self
    }

    /// Enables source-compatible process-wide gRPC trace-carrier injection.
    pub fn with_open_tracing(mut self, enabled: bool) -> Self {
        self.open_tracing_enable = enabled;
        self
    }
}

#[async_trait]
impl KvConnect for TikvConnect {
    type KvClient = KvRpcClient;

    fn with_keyspace_id(mut self, keyspace_id: u32) -> Self {
        self.keyspace_id = Some(keyspace_id);
        self
    }

    async fn connect(&self, address: &str) -> Result<KvRpcClient> {
        self.connect_with_store_type(address, super::EndpointType::TiKv)
            .await
    }

    async fn connect_with_store_type(
        &self,
        address: &str,
        store_type: super::EndpointType,
    ) -> Result<KvRpcClient> {
        let mut client = self.connect_channels(address).await?;
        // client-go `enableBatch := req.StoreTp == tikvrpc.TiKV`: TiFlash and
        // TiDB pools never batch. The worker owns only batchable physical
        // requests; unsupported requests retain the unary path below.
        Ok(if store_type == super::EndpointType::TiKv {
            client.read_connector = Some(Arc::new(self.clone()));
            client.with_batch_worker(&self.batch_config)
        } else {
            client
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tonic::transport::Channel;

    async fn test_client(uri: String) -> TikvClient<crate::go::transport::Channel> {
        TikvClient::new(Channel::from_shared(uri).unwrap().connect().await.unwrap().into())
    }
    use serial_test::serial;
    use std::convert::Infallible;
    use std::sync::atomic::AtomicUsize;
    use std::task::{Context, Poll};
    use tokio_stream::wrappers::TcpListenerStream;
    use tonic::codegen::{http, Body, BoxFuture, Service, StdError};

    #[derive(Clone)]
    struct LargeDebugServer {
        payload_len: usize,
    }

    impl tonic::server::NamedService for LargeDebugServer {
        const NAME: &'static str = "debugpb.Debug";
    }

    impl<B> Service<http::Request<B>> for LargeDebugServer
    where
        B: Body + Send + 'static,
        B::Error: Into<StdError> + Send + 'static,
    {
        type Response = http::Response<tonic::body::Body>;
        type Error = Infallible;
        type Future = BoxFuture<Self::Response, Self::Error>;

        fn poll_ready(
            &mut self,
            _: &mut Context<'_>,
        ) -> Poll<std::result::Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, request: http::Request<B>) -> Self::Future {
            if request.uri().path() == "/debugpb.Debug/GetRegionProperties" {
                let service = LargeRegionProperties {
                    payload_len: self.payload_len,
                };
                return Box::pin(async move {
                    Ok(
                        tonic::server::Grpc::new(tonic_prost::ProstCodec::default())
                            .unary(service, request)
                            .await,
                    )
                });
            }
            Box::pin(async move {
                Ok(http::Response::builder()
                    .status(200)
                    .header("grpc-status", "12")
                    .header("content-type", "application/grpc")
                    .body(tonic::body::Body::empty())
                    .unwrap())
            })
        }
    }

    #[derive(Clone)]
    struct LargeRegionProperties {
        payload_len: usize,
    }

    impl tonic::server::UnaryService<crate::proto::debugpb::GetRegionPropertiesRequest>
        for LargeRegionProperties
    {
        type Response = crate::proto::debugpb::GetRegionPropertiesResponse;
        type Future = BoxFuture<tonic::Response<Self::Response>, tonic::Status>;

        fn call(
            &mut self,
            _: tonic::Request<crate::proto::debugpb::GetRegionPropertiesRequest>,
        ) -> Self::Future {
            let payload_len = self.payload_len;
            Box::pin(async move {
                Ok(tonic::Response::new(
                    crate::proto::debugpb::GetRegionPropertiesResponse {
                        props: vec![crate::proto::debugpb::Property {
                            name: "large".to_owned(),
                            value: "x".repeat(payload_len),
                        }],
                    },
                ))
            })
        }
    }

    #[test]
    fn source_grpc_compression_selection_is_preserved() {
        let security = Arc::new(SecurityManager::default());
        let none = TikvConnect::new_with_grpc_compression(
            security.clone(),
            Duration::from_secs(2),
            4 * 1024 * 1024,
            "none",
            Duration::from_secs(10),
            Duration::from_secs(3),
            Some(1 << 27),
            Some(1 << 27),
            4,
        );
        let gzip = TikvConnect::new_with_grpc_compression(
            security,
            Duration::from_secs(2),
            4 * 1024 * 1024,
            "gzip",
            Duration::from_secs(17),
            Duration::from_millis(1250),
            Some(1 << 26),
            Some(1 << 25),
            4,
        );
        assert!(!none.send_gzip_requests);
        assert!(gzip.send_gzip_requests);
        assert_eq!(none.grpc_keepalive_time, Duration::from_secs(10));
        assert_eq!(none.grpc_keepalive_timeout, Duration::from_secs(3));
        assert_eq!(none.dial_timeout, Duration::from_secs(5));
        assert_eq!(gzip.grpc_keepalive_time, Duration::from_secs(17));
        assert_eq!(gzip.grpc_keepalive_timeout, Duration::from_millis(1250));
        assert_eq!(gzip.grpc_initial_stream_window_size, Some(1 << 26));
        assert_eq!(gzip.grpc_initial_connection_window_size, Some(1 << 25));

        let defaults = TikvConnect::new_with_grpc_compression(
            Arc::new(SecurityManager::default()),
            Duration::from_secs(2),
            4 * 1024 * 1024,
            "none",
            Duration::from_secs(10),
            Duration::from_secs(3),
            None,
            None,
            4,
        );
        assert_eq!(defaults.grpc_initial_stream_window_size, None);
        assert_eq!(defaults.grpc_initial_connection_window_size, None);
        assert!(!defaults.open_tracing_enable);
        assert!(defaults.with_open_tracing(true).open_tracing_enable);
    }

    /// client-go `connPool.getStoreMetrics`: a store's observers are resolved
    /// once, shared by every clone of the pool, and replaced when a request
    /// names another store.
    #[tokio::test]
    async fn a_pool_resolves_a_stores_metrics_once() {
        let client = KvRpcClient::new(
            vec![TikvClient::new(
                Channel::from_static("http://127.0.0.1:1").connect_lazy().into(),
            )],
            Duration::from_secs(1),
        );
        let request = |store_id| kvrpcpb::GetRequest {
            context: Some(kvrpcpb::Context {
                peer: Some(crate::proto::metapb::Peer {
                    store_id,
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        let first = client.store_metrics(&request(7));
        assert!(matches!(first, StoreMetricsRef::Pinned(_)));
        assert!(std::ptr::eq(&*first, &*client.store_metrics(&request(7))));
        let cloned = client.clone();
        assert!(std::ptr::eq(&*first, &*cloned.store_metrics(&request(7))));
        let other = client.store_metrics(&request(8));
        assert!(!std::ptr::eq(&*first, &*other));
        assert_eq!(other.rpc.store_id(), 8);
        // client-go's cache of the last other store, replaced when a request
        // names yet another one; the first store stays pinned.
        let StoreMetricsRef::Shared(other) = other else {
            panic!("a second store's observers are not the pinned ones");
        };
        let StoreMetricsRef::Shared(again) = client.store_metrics(&request(8)) else {
            panic!("a second store's observers are not the pinned ones");
        };
        assert!(Arc::ptr_eq(&other, &again));
        assert!(std::ptr::eq(&*first, &*client.store_metrics(&request(7))));
    }

    #[tokio::test]
    #[serial]
    async fn source_open_tracing_config_injects_unary_and_stream_grpc_metadata() {
        crate::trace::set_grpc_trace_metadata_injector(Some(Arc::new(|metadata| {
            metadata.insert("x-source-trace", MetadataValue::from_static("active"));
        })));
        let (mut server, _) = crate::store::mockserver::start_mock_tikv_service()
            .await
            .unwrap();
        let address = server.addr().unwrap();
        server.set_metadata_checker(Some(Arc::new(|metadata| {
            (metadata.get("x-source-trace") == Some(&MetadataValue::from_static("active")))
                .then_some(())
                .ok_or_else(|| tonic::Status::permission_denied("missing trace carrier"))
        })));
        let channel = Channel::from_shared(format!("http://{address}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let client = KvRpcClient::new(vec![TikvClient::new(channel.into())], Duration::from_secs(1))
            .with_open_tracing(true);

        client
            .dispatch(&crate::proto::kvrpcpb::PrewriteRequest::default())
            .await
            .unwrap();
        let stream = client
            .open_batch_commands(
                "",
                futures::stream::pending::<crate::proto::tikvpb::BatchCommandsRequest>(),
            )
            .await
            .unwrap();
        drop(stream);

        client.close();
        server.stop().await.unwrap();
        crate::trace::set_grpc_trace_metadata_injector(None);
    }

    #[tokio::test]
    async fn source_connector_keeps_the_callers_batch_configuration() {
        let (mut server, _) = crate::store::mockserver::start_mock_tikv_service()
            .await
            .unwrap();
        let address = server.addr().unwrap();
        let mut config = crate::config::TiKvClient::default();
        config.max_batch_size = 0;
        let connector = TikvConnect::new(
            Arc::new(SecurityManager::default()),
            Duration::from_secs(1),
            4 * 1024 * 1024,
        )
        .with_tikv_client_config(config);
        let client = connector.connect(&address).await.unwrap();
        assert!(client.batch_worker.is_none());
        drop(client);
        server.stop().await.unwrap();
    }

    #[tokio::test]
    async fn source_connector_batches_only_tikv_typed_pools() {
        let (mut server, _) = crate::store::mockserver::start_mock_tikv_service()
            .await
            .unwrap();
        let address = server.addr().unwrap();
        let mut config = crate::config::TiKvClient::default();
        config.max_batch_size = 8;
        let connector = TikvConnect::new(
            Arc::new(SecurityManager::default()),
            Duration::from_secs(1),
            4 * 1024 * 1024,
        )
        .with_tikv_client_config(config);
        let tikv = connector
            .connect_with_store_type(&address, crate::store::EndpointType::TiKv)
            .await
            .unwrap();
        let tidb = connector
            .connect_with_store_type(&address, crate::store::EndpointType::TiDb)
            .await
            .unwrap();
        let tiflash = connector
            .connect_with_store_type(&address, crate::store::EndpointType::TiFlash)
            .await
            .unwrap();
        assert!(tikv.batch_worker.is_some());
        assert!(tidb.batch_worker.is_none());
        assert!(tiflash.batch_worker.is_none());
        tikv.close();
        drop((tikv, tidb, tiflash));
        server.stop().await.unwrap();
    }

    #[tokio::test]
    async fn source_receive_limit_applies_to_debug_service_responses() {
        const PAYLOAD_LEN: usize = 5 * 1024 * 1024;
        const RECEIVE_LIMIT: usize = 6 * 1024 * 1024;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (shutdown, shutdown_requested) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(LargeDebugServer {
                    payload_len: PAYLOAD_LEN,
                })
                .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async move {
                    let _ = shutdown_requested.await;
                }),
        );
        let client = TikvConnect::new_with_grpc_compression(
            Arc::new(SecurityManager::default()),
            Duration::from_secs(1),
            RECEIVE_LIMIT,
            "none",
            Duration::from_secs(10),
            Duration::from_secs(3),
            Some(1 << 27),
            Some(1 << 27),
            1,
        )
        .connect(&address.to_string())
        .await
        .unwrap();
        let response = KvClient::dispatch(
            &client,
            &crate::proto::debugpb::GetRegionPropertiesRequest::default(),
        )
        .await
        .unwrap()
        .downcast::<crate::proto::debugpb::GetRegionPropertiesResponse>()
        .unwrap();
        assert_eq!(response.props[0].value.len(), PAYLOAD_LEN);

        client.close();
        let _ = shutdown.send(());
        server.await.unwrap().unwrap();
    }

    fn single_connection_connector(max_batch_size: u64) -> TikvConnect {
        let mut connector = TikvConnect::new_with_grpc_compression(
            Arc::new(SecurityManager::default()),
            Duration::from_secs(5),
            4 * 1024 * 1024,
            "none",
            Duration::from_secs(10),
            Duration::from_secs(3),
            Some(1 << 27),
            Some(1 << 27),
            1,
        );
        connector.batch_config.max_batch_size = max_batch_size;
        connector
    }

    /// client-go `TestKeyspaceMetadata`: every unary call, stream and batch
    /// stream names the keyspace of the client's codec, forwarded or not.
    #[tokio::test]
    async fn source_test_keyspace_metadata() {
        for (keyspace_id, want) in [(None, None), (Some(42), Some("42")), (Some(0), Some("0"))] {
            for transport in ["unary", "stream", "batch"] {
                let (mut server, _) = crate::store::mockserver::start_mock_tikv_service()
                    .await
                    .unwrap();
                let (received, mut calls) = tokio::sync::mpsc::unbounded_channel();
                server.set_metadata_checker(Some(Arc::new(move |metadata| {
                    let text = |name: &str| {
                        metadata.get(name).map(|value| value.to_str().unwrap().to_owned())
                    };
                    received
                        .send((text("tikv-keyspace-id"), text("tikv-forwarded-host")))
                        .unwrap();
                    Ok(())
                })));
                let mut connector = single_connection_connector(if transport == "batch" { 128 } else { 0 });
                if let Some(keyspace_id) = keyspace_id {
                    connector = KvConnect::with_keyspace_id(connector, keyspace_id);
                }
                let address = server.addr().unwrap().to_string();
                for _pool in 0..2 {
                    let client = connector.connect(&address).await.unwrap();
                    for host in ["", "127.0.0.1:6666"] {
                        for _ in 0..2 {
                            if transport == "stream" {
                                let request = crate::store::CoprocessorStreamRequest::new(
                                    crate::proto::coprocessor::Request::default(),
                                );
                                client.dispatch_with_forwarded_host(&request, host).await
                            } else {
                                let request = kvrpcpb::PrewriteRequest::default();
                                client.dispatch_with_forwarded_host(&request, host).await
                            }
                            .unwrap();
                        }
                        // BatchCommands sends headers once per stream.
                        for _ in 0..if transport == "batch" { 1 } else { 2 } {
                            assert_eq!(
                                calls.try_recv().unwrap(),
                                (
                                    want.map(str::to_owned),
                                    (!host.is_empty()).then(|| host.to_owned())
                                ),
                                "{keyspace_id:?} {transport} {host}"
                            );
                        }
                        assert!(calls.try_recv().is_err(), "{keyspace_id:?} {transport} {host}");
                    }
                    client.close();
                }
                server.stop().await.unwrap();
            }
        }
    }

    /// client-go `newConnPool` dials nothing: a store that cannot be reached
    /// has a client, and the request sent to it fails.
    #[tokio::test]
    async fn an_unreachable_store_fails_its_request_not_its_client() {
        let unused = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = unused.local_addr().unwrap().to_string();
        drop(unused);
        for max_batch_size in [0, 128] {
            let client = single_connection_connector(max_batch_size)
                .connect(&address)
                .await
                .expect("a connection dials on its first request");
            let error = client
                .dispatch_with_timeout_and_forwarded_host(
                    &kvrpcpb::PrewriteRequest::default(),
                    Some(Duration::from_secs(1)),
                    "",
                )
                .await
                .unwrap_err();
            assert!(matches!(error, Error::Connection { .. } | Error::GrpcAPI(_)), "{error:?}");
            client.close();
        }
    }

    #[tokio::test]
    async fn source_test_forward_metadata_by_unary_call() {
        let (mut server, _) = crate::store::mockserver::start_mock_tikv_service()
            .await
            .unwrap();
        let address = server.addr().unwrap();
        let checks = Arc::new(AtomicUsize::new(0));
        let forwarded_checks = checks.clone();
        server.set_metadata_checker(Some(Arc::new(move |metadata| {
            (metadata.get("tikv-forwarded-host") == Some(&"store-2".parse().unwrap()))
                .then_some(())
                .ok_or_else(|| tonic::Status::permission_denied("missing forwarding metadata"))?;
            forwarded_checks.fetch_add(1, Ordering::Relaxed);
            Ok(())
        })));
        let rpc = KvRpcClient::new(
            vec![test_client(format!("http://{address}")).await],
            Duration::from_secs(1),
        );
        rpc.dispatch_with_forwarded_host(
            &crate::proto::kvrpcpb::PrewriteRequest::default(),
            "store-2",
        )
        .await
        .unwrap();
        assert_eq!(checks.load(Ordering::Relaxed), 1);

        server.set_metadata_checker(Some(Arc::new(|metadata| {
            metadata
                .get("tikv-forwarded-host")
                .is_none()
                .then_some(())
                .ok_or_else(|| tonic::Status::permission_denied("unexpected forwarding metadata"))
        })));
        KvClient::dispatch(&rpc, &crate::proto::kvrpcpb::PrewriteRequest::default())
            .await
            .unwrap();
        drop(rpc);
        server.stop().await.unwrap();
    }

    #[tokio::test]
    async fn source_test_stream_first_recv_error_closes_lease() {
        let (mut server, _) = crate::store::mockserver::start_mock_tikv_service()
            .await
            .unwrap();
        let address = server.addr().unwrap();
        server.set_metadata_checker(Some(Arc::new(|metadata| {
            (metadata.get("tikv-forwarded-host") == Some(&"store-2".parse().unwrap()))
                .then_some(())
                .ok_or_else(|| tonic::Status::permission_denied("missing forwarding metadata"))
        })));
        let client = KvClient::with_connection_info(
            KvRpcClient::new(
                vec![test_client(format!("http://{address}")).await],
                Duration::from_secs(1),
            ),
            "store-stream".to_owned(),
            1,
        );
        let source = "internal_cop_stream_transport_unique";
        let request =
            crate::store::CoprocessorStreamRequest::new(crate::proto::coprocessor::Request {
                context: Some(crate::proto::kvrpcpb::Context {
                    peer: Some(crate::proto::metapb::Peer {
                        store_id: 765_432,
                        ..Default::default()
                    }),
                    request_source: source.to_owned(),
                    ..Default::default()
                }),
                ..Default::default()
            });
        let metrics_before =
            crate::stats::tikv_store_rpc_samples("CopStream", "765432", "false", "true", source);
        let response = client
            .dispatch_with_forwarded_host(&request, "store-2")
            .await
            .unwrap();
        let mut response = response
            .downcast::<crate::store::CoprocessorStreamResponse>()
            .unwrap();
        assert_eq!(
            response.first.take(),
            Some(crate::proto::coprocessor::Response::default())
        );
        assert_eq!(response.message().await.unwrap(), None);
        response.close();
        let metrics_after =
            crate::stats::tikv_store_rpc_samples("CopStream", "765432", "false", "true", source);
        assert_eq!(metrics_after.0, metrics_before.0 + 1);
        assert_eq!(metrics_after.1, metrics_before.1 + 1);
        assert_eq!(metrics_after.2, metrics_before.2);
        assert_eq!(
            crate::stats::grpc_connection_state("store-stream-0", "store-stream", "READY"),
            1.0
        );

        let error = client
            .dispatch_with_forwarded_host(
                &crate::store::CoprocessorStreamRequest::new(
                    crate::proto::coprocessor::Request::default(),
                )
                .with_api_v2_codec(
                    crate::request::ApiV2Codec::new(crate::request::KeyMode::Txn, 7).unwrap(),
                ),
                "store-2",
            )
            .await
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "streaming coprocessor is not supported yet"
        );
        assert_eq!(
            crate::stats::grpc_connection_state("store-stream-0", "store-stream", "READY"),
            1.0
        );

        client.close();
        server.stop().await.unwrap();
    }

    #[tokio::test]
    async fn source_test_err_conn() {
        let (mut server, _) = crate::store::mockserver::start_mock_tikv_service()
            .await
            .unwrap();
        let address = server.addr().unwrap();
        server.set_metadata_checker(Some(Arc::new(|_| {
            Err(tonic::Status::unavailable("transport failed"))
        })));
        let rpc = KvClient::with_connection_info(
            KvRpcClient::new(
                vec![test_client(format!("http://{address}")).await],
                Duration::from_secs(1),
            ),
            "store-a".to_owned(),
            7,
        );
        assert_eq!(
            crate::stats::grpc_connection_state("store-a-0", "store-a", "IDLE"),
            1.0
        );

        let request = crate::proto::kvrpcpb::PrewriteRequest {
            context: Some(kvrpcpb::Context {
                peer: Some(crate::proto::metapb::Peer {
                    store_id: 42,
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        let error = KvClient::dispatch(&rpc, &request).await.unwrap_err();
        assert!(matches!(
            error,
            crate::Error::Connection {
                address,
                version: 7,
                source,
            } if address == "store-a" && matches!(*source, crate::Error::GrpcAPI(_))
        ));
        assert_eq!(
            crate::stats::grpc_connection_state("store-a-0", "store-a", "TRANSIENT_FAILURE"),
            1.0
        );
        let transient_failures = crate::stats::grpc_connection_transient_failures("store-a", 42);
        let _ = KvClient::dispatch(&rpc, &request).await.unwrap_err();
        assert_eq!(
            crate::stats::grpc_connection_transient_failures("store-a", 42),
            transient_failures + 1
        );
        rpc.close();
        assert_eq!(
            crate::stats::grpc_connection_state("store-a-0", "store-a", "SHUTDOWN"),
            0.0
        );
        assert_eq!(
            crate::stats::grpc_connection_state("store-a-0", "store-a", "TRANSIENT_FAILURE"),
            0.0
        );
        server.stop().await.unwrap();
    }

    #[tokio::test]
    async fn source_worker_clones_share_connection_identity_assigned_after_creation() {
        let client = KvRpcClient::new(
            vec![TikvClient::new(
                Channel::from_static("http://127.0.0.1:1").connect_lazy().into(),
            )],
            Duration::from_secs(1),
        );
        let mut config = crate::config::TiKvClient::default();
        config.max_batch_size = 2;
        let client = client.with_batch_worker(&config);
        let worker = client.batch_worker.as_ref().unwrap().clone();
        let client = KvClient::with_connection_info(client, "store-a".to_owned(), 7);

        worker.close();
        let error = KvClient::dispatch(&client, &crate::proto::kvrpcpb::GetRequest::default())
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            crate::Error::Connection {
                address,
                version: 7,
                ..
            } if address == "store-a"
        ));
    }

    #[tokio::test]
    async fn source_rpc_honors_cancelled_operation_before_dispatch() {
        for batch in [false, true] {
            let client = KvRpcClient::new(
                vec![TikvClient::new(
                    Channel::from_static("http://127.0.0.1:1").connect_lazy().into(),
                )],
                Duration::from_secs(1),
            );
            let client = if batch {
                client.with_batch_worker(&crate::config::TiKvClient::default())
            } else {
                client
            };
            let owner = crate::async_util::Cancellation::default();
            owner.cancel();
            let result = crate::async_util::with_background_rpc_context(
                owner,
                client.dispatch(&kvrpcpb::GetRequest::default()),
            )
            .await;
            client.close();
            assert!(
                matches!(result, Err(Error::ContextCanceled)),
                "cancelled operation reached the transport: {result:?}"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn source_rpc_cancels_inflight_operation_without_stopping_the_client() {
        let (mut server, _) = crate::store::mockserver::start_mock_tikv_service()
            .await
            .unwrap();
        let started = Arc::new(Notify::new());
        let started_by_server = started.clone();
        let release = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
        let release_by_server = release.clone();
        server.set_batch_commands_handler(Some(Arc::new(move |request| {
            started_by_server.notify_one();
            let (lock, condition) = &*release_by_server;
            let _ = condition
                .wait_timeout_while(lock.lock().unwrap(), Duration::from_secs(2), |released| {
                    !*released
                })
                .unwrap();
            Ok(crate::proto::tikvpb::BatchCommandsResponse {
                request_ids: request.request_ids,
                responses: request
                    .requests
                    .iter()
                    .map(
                        |_| crate::proto::tikvpb::batch_commands_response::Response {
                            cmd: Some(
                                crate::proto::tikvpb::batch_commands_response::response::Cmd::Get(
                                    kvrpcpb::GetResponse::default(),
                                ),
                            ),
                        },
                    )
                    .collect(),
                ..Default::default()
            })
        })));
        let client = KvRpcClient::new(
            vec![
                test_client(format!("http://{}", server.addr().unwrap())).await,
            ],
            Duration::from_secs(5),
        )
        .with_batch_worker(&crate::config::TiKvClient::default());
        let owner = crate::async_util::Cancellation::default();
        let request = kvrpcpb::GetRequest::default();
        let call = crate::async_util::with_background_rpc_context(
            owner.clone(),
            client.dispatch(&request),
        );
        tokio::pin!(call);
        tokio::select! {
            _ = started.notified() => {},
            result = &mut call => panic!("request completed before cancellation: {result:?}"),
        }
        owner.cancel();
        let result = tokio::time::timeout(Duration::from_secs(1), &mut call).await;
        *release.0.lock().unwrap() = true;
        release.1.notify_all();
        // A cancelled submission must not close the shared stream/client.
        let subsequent = client.dispatch(&request).await;
        client.close();
        server.stop().await.unwrap();
        assert!(matches!(result, Ok(Err(Error::ContextCanceled))));
        assert!(subsequent.is_ok());
    }

    #[tokio::test]
    async fn source_test_conn() {
        let clients = (0..3)
            .map(|_| TikvClient::new(Channel::from_static("http://127.0.0.1:1").connect_lazy().into()))
            .collect();
        let client = KvRpcClient::new(clients, Duration::from_secs(2));
        assert_eq!(
            (0..7)
                .map(|_| client.next_client_index())
                .collect::<Vec<_>>(),
            [1, 2, 0, 1, 2, 0, 1]
        );
    }

    #[tokio::test]
    #[serial]
    async fn source_test_collapse_resolve_lock() {
        use crate::proto::tikvpb;
        use tikvpb::batch_commands_response::response::Cmd;

        let (mut server, _) = crate::store::mockserver::start_mock_tikv_service()
            .await
            .unwrap();
        let request_count = Arc::new(AtomicUsize::new(0));
        let counted = request_count.clone();
        server.set_batch_commands_handler(Some(Arc::new(move |request| {
            counted.fetch_add(request.requests.len(), Ordering::Relaxed);
            // Keep the first physical request in flight long enough for all
            // logical callers to join its source singleflight group.
            std::thread::sleep(Duration::from_millis(30));
            Ok(tikvpb::BatchCommandsResponse {
                responses: request
                    .requests
                    .iter()
                    .map(|_| tikvpb::batch_commands_response::Response {
                        cmd: Some(Cmd::ResolveLock(kvrpcpb::ResolveLockResponse::default())),
                    })
                    .collect(),
                request_ids: request.request_ids,
                ..Default::default()
            })
        })));
        let address = server.addr().unwrap();
        let mut config = crate::config::TiKvClient::default();
        config.max_batch_size = 8;
        let client = KvRpcClient::new(
            vec![test_client(format!("http://{address}")).await],
            Duration::from_secs(1),
        )
        .with_batch_worker(&config);
        let other_client = KvRpcClient::new(
            vec![test_client(format!("http://{address}")).await],
            Duration::from_secs(1),
        )
        .with_batch_worker(&config);

        let request = kvrpcpb::ResolveLockRequest {
            context: Some(kvrpcpb::Context {
                region_id: 7,
                ..Default::default()
            }),
            start_version: 11,
            ..Default::default()
        };
        let (first, second) = tokio::join!(
            other_client.dispatch_with_timeout_and_forwarded_host(
                &request,
                Some(Duration::from_secs(1)),
                ""
            ),
            client.dispatch_with_timeout_and_forwarded_host(
                &request,
                Some(Duration::from_secs(1)),
                ""
            )
        );
        first
            .unwrap()
            .downcast::<kvrpcpb::ResolveLockResponse>()
            .unwrap();
        second
            .unwrap()
            .downcast::<kvrpcpb::ResolveLockResponse>()
            .unwrap();
        assert_eq!(request_count.load(Ordering::Relaxed), 1);

        let independently_timed = kvrpcpb::ResolveLockRequest {
            start_version: 12,
            ..request.clone()
        };
        let (short, long) = tokio::join!(
            client.dispatch_with_timeout_and_forwarded_host(
                &independently_timed,
                Some(Duration::from_millis(1)),
                ""
            ),
            client.dispatch_with_timeout_and_forwarded_host(
                &independently_timed,
                Some(Duration::from_secs(1)),
                ""
            )
        );
        assert!(
            matches!(short, Err(crate::Error::GrpcAPI(status)) if status.code() == tonic::Code::DeadlineExceeded)
        );
        assert!(long.is_ok());
        assert_eq!(request_count.load(Ordering::Relaxed), 2);

        let async_request = kvrpcpb::ResolveLockRequest {
            is_async: true,
            ..request.clone()
        };
        let lite_request = kvrpcpb::ResolveLockRequest {
            keys: vec![b"key".to_vec()],
            ..request.clone()
        };
        let batch_request = kvrpcpb::ResolveLockRequest {
            txn_infos: vec![kvrpcpb::TxnInfo::default()],
            ..request.clone()
        };
        let (sync, asynchronous, lite, batch) = tokio::join!(
            client.dispatch_with_timeout_and_forwarded_host(
                &request,
                Some(Duration::from_secs(1)),
                ""
            ),
            client.dispatch_with_timeout_and_forwarded_host(
                &async_request,
                Some(Duration::from_secs(1)),
                ""
            ),
            client.dispatch_with_timeout_and_forwarded_host(
                &lite_request,
                Some(Duration::from_secs(1)),
                ""
            ),
            client.dispatch_with_timeout_and_forwarded_host(
                &batch_request,
                Some(Duration::from_secs(1)),
                ""
            )
        );
        assert!(sync.is_ok());
        assert!(asynchronous.is_ok());
        assert!(lite.is_ok());
        assert!(batch.is_ok());
        assert_eq!(request_count.load(Ordering::Relaxed), 6);

        client.close();
        other_client.close();
        server.stop().await.unwrap();
    }

    #[tokio::test]
    async fn source_test_trace_exec_details() {
        use crate::proto::tikvpb;
        use tikvpb::batch_commands_response::response::Cmd;

        let (mut server, _) = crate::store::mockserver::start_mock_tikv_service()
            .await
            .unwrap();
        server.set_batch_commands_handler(Some(Arc::new(|request| {
            Ok(tikvpb::BatchCommandsResponse {
                responses: request
                    .requests
                    .iter()
                    .map(|_| tikvpb::batch_commands_response::Response {
                        cmd: Some(Cmd::Get(kvrpcpb::GetResponse {
                            exec_details_v2: Some(Box::new(kvrpcpb::ExecDetailsV2 {
                                time_detail_v2: Some(kvrpcpb::TimeDetailV2 {
                                    total_rpc_wall_time_ns: 1_000_000,
                                    wait_wall_time_ns: 100_000,
                                    ..Default::default()
                                }),
                                ..Default::default()
                            })),
                            ..Default::default()
                        })),
                    })
                    .collect(),
                request_ids: request.request_ids,
                ..Default::default()
            })
        })));
        let address = server.addr().unwrap();
        let client = KvRpcClient::new(
            vec![test_client(format!("http://{address}")).await],
            Duration::from_secs(1),
        )
        .with_batch_worker(&crate::config::TiKvClient::default());
        let traces = Arc::new(Mutex::new(Vec::new()));
        let observed = traces.clone();

        crate::trace::with_trace_exec_details(
            Arc::new(move |_, span| observed.lock().unwrap().push(span.to_string())),
            async {
                client
                    .dispatch(&kvrpcpb::GetRequest::default())
                    .await
                    .unwrap();
            },
        )
        .await;
        assert_eq!(
            *traces.lock().unwrap(),
            vec!["tikv.RPC[1ms]{ tikv.Wait[100µs] tikv.Process tikv.Suspend }"]
        );

        client
            .dispatch(&kvrpcpb::GetRequest::default())
            .await
            .unwrap();
        assert_eq!(traces.lock().unwrap().len(), 1);
        client.close();
        server.stop().await.unwrap();
    }

    #[tokio::test]
    async fn rpc_spans_carry_the_batch_receive_log_and_execution_details() {
        use crate::proto::tikvpb;
        use tikvpb::batch_commands_response::response::Cmd;

        let (mut server, _) = crate::store::mockserver::start_mock_tikv_service()
            .await
            .unwrap();
        server.set_batch_commands_handler(Some(Arc::new(|request| {
            Ok(tikvpb::BatchCommandsResponse {
                responses: request
                    .requests
                    .iter()
                    .map(|_| tikvpb::batch_commands_response::Response {
                        cmd: Some(Cmd::Get(kvrpcpb::GetResponse {
                            exec_details_v2: Some(Box::new(kvrpcpb::ExecDetailsV2 {
                                time_detail_v2: Some(kvrpcpb::TimeDetailV2 {
                                    total_rpc_wall_time_ns: 1_000_000,
                                    wait_wall_time_ns: 100_000,
                                    ..Default::default()
                                }),
                                ..Default::default()
                            })),
                            ..Default::default()
                        })),
                    })
                    .collect(),
                request_ids: request.request_ids,
                ..Default::default()
            })
        })));
        let address = server.addr().unwrap();
        let client = KvRpcClient::new(
            vec![test_client(format!("http://{address}")).await],
            Duration::from_secs(1),
        )
        .with_batch_worker(&crate::config::TiKvClient::default());
        let request = kvrpcpb::GetRequest {
            context: Some(kvrpcpb::Context {
                region_id: 3,
                ..Default::default()
            }),
            ..Default::default()
        };
        let (handler, recorded) = crate::trace::client_span_testing::recorder();
        crate::trace::with_client_spans(
            handler,
            crate::trace::client_span("regionRequest.SendReqCtx", async {
                client.dispatch(&request).await.unwrap();
            }),
        )
        .await;
        let lines = crate::trace::client_span_testing::render(&recorded);
        assert_eq!(lines.len(), 3, "{lines:?}");
        assert_eq!(
            lines[..2],
            [
                "regionRequest.SendReqCtx",
                "  rpcClient.SendRequest, region ID: 3, type: Get"
            ]
        );
        assert!(
            lines[2].starts_with(
                "    - receive *tikvpb.BatchCommandsResponse_Response_Get response with other 1 batched requests from "
            ),
            "{lines:?}"
        );

        // With execution details enabled, client-go adds TiKV's reconstructed
        // spans under the RPC span, at their historical offsets.
        let (handler, recorded) = crate::trace::client_span_testing::recorder();
        crate::trace::with_client_spans(
            handler,
            crate::trace::with_trace_exec_details(Arc::new(|_, _| {}), async {
                client.dispatch(&request).await.unwrap();
            }),
        )
        .await;
        let lines = crate::trace::client_span_testing::render(&recorded);
        assert_eq!(lines.len(), 4, "{lines:?}");
        assert_eq!(lines[0], "rpcClient.SendRequest, region ID: 3, type: Get");
        assert_eq!(lines[2..], ["  tikv.RPC", "    tikv.Wait"]);
        let events = recorded.lock().unwrap().clone();
        let starts = events
            .iter()
            .filter_map(|event| match event {
                crate::trace::ClientSpanEvent::Start { name, at, .. } => Some((name.clone(), *at)),
                _ => None,
            })
            .collect::<HashMap<_, _>>();
        let finish_of = |wanted: &str| {
            let id = events
                .iter()
                .find_map(|event| match event {
                    crate::trace::ClientSpanEvent::Start { id, name, .. } if name == wanted => {
                        Some(*id)
                    }
                    _ => None,
                })
                .unwrap();
            events
                .iter()
                .find_map(|event| match event {
                    crate::trace::ClientSpanEvent::Finish { id: finished, at }
                        if *finished == id =>
                    {
                        Some(*at)
                    }
                    _ => None,
                })
                .unwrap()
        };
        // client-go's callback BatchGet sends its first attempt through
        // `RPCClient.SendRequestAsync`.
        let (handler, recorded) = crate::trace::client_span_testing::recorder();
        crate::trace::with_client_spans(
            handler,
            crate::trace::with_rpc_send_async(true, async {
                client.dispatch(&request).await.unwrap();
            }),
        )
        .await;
        assert_eq!(
            crate::trace::client_span_testing::render(&recorded)[0],
            "rpcClient.SendRequestAsync, region ID: 3, type: Get"
        );
        assert_eq!(
            finish_of("tikv.RPC") - starts["tikv.RPC"],
            Duration::from_millis(1)
        );
        assert_eq!(
            finish_of("tikv.Wait") - starts["tikv.Wait"],
            Duration::from_micros(100)
        );
        assert_eq!(starts["tikv.Wait"], starts["tikv.RPC"]);
        client.close();
        server.stop().await.unwrap();
    }

    #[tokio::test]
    async fn source_test_send_request_async_basic() {
        let (mut server, _) = crate::store::mockserver::start_mock_tikv_service()
            .await
            .unwrap();
        let address = server.addr().unwrap();
        let channel = Channel::from_shared(format!("http://{address}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let client = KvRpcClient::new_with_debug_clients(
            vec![TikvClient::new(channel.clone().into())],
            vec![DebugClient::new(channel.into())],
            Duration::from_secs(1),
        );

        // Debug requests use debugpb on the selected channel and deliberately
        // ignore TiKV forwarding metadata. The source-shaped mock has no Debug
        // service, so reaching that route produces gRPC Unimplemented rather
        // than failing to encode the deliberately invalid forwarding value.
        let error = client
            .dispatch_with_forwarded_host(
                &crate::proto::debugpb::GetRegionPropertiesRequest::default(),
                "invalid\nmetadata",
            )
            .await
            .unwrap_err();
        assert!(
            matches!(error, Error::GrpcAPI(status) if status.code() == tonic::Code::Unimplemented)
        );

        let response = client
            .dispatch(&crate::proto::tikvpb::BatchCommandsEmptyRequest::default())
            .await
            .unwrap();
        response
            .downcast::<crate::proto::tikvpb::BatchCommandsEmptyResponse>()
            .unwrap();
        client.close();
        server.stop().await.unwrap();
    }

    #[test]
    fn source_test_forward_metadata_by_batch_commands() {
        let forwarded =
            KvRpcClient::batch_commands_request((), "store-2", 3).expect("valid source metadata");
        assert_eq!(
            forwarded
                .metadata()
                .get("tikv-forwarded-host")
                .expect("forward header"),
            "store-2"
        );
        assert_eq!(
            forwarded
                .metadata()
                .get("tikv-batch-conn-index")
                .expect("connection header"),
            "3"
        );

        let direct =
            KvRpcClient::batch_commands_request((), "", 1).expect("valid direct stream metadata");
        assert!(direct.metadata().get("tikv-forwarded-host").is_none());
        assert_eq!(
            direct
                .metadata()
                .get("tikv-batch-conn-index")
                .expect("connection header"),
            "1"
        );
    }

    #[test]
    fn source_test_fast_fail_request() {
        let connector = TikvConnect::new(
            Arc::new(SecurityManager::default()),
            Duration::from_secs(20),
            4 * 1024 * 1024,
        );
        assert_eq!(connector.timeout, Duration::from_secs(20));
        assert_eq!(connector.dial_timeout, TIKV_DIAL_TIMEOUT);
        assert_eq!(connector.dial_timeout, Duration::from_secs(5));
    }
}

#[async_trait]
pub trait KvClient {
    async fn dispatch(&self, req: &dyn Request) -> Result<Box<dyn Any>>;

    /// Dispatch with an optional caller-specific deadline. Generic clients
    /// retain their existing behavior; concrete RPC clients apply it to both
    /// unary and batch transports.
    async fn dispatch_with_timeout(
        &self,
        req: &dyn Request,
        _timeout: Option<Duration>,
    ) -> Result<Box<dyn Any>> {
        self.dispatch(req).await
    }

    /// Dispatches through a physical store while asking it to forward to the
    /// logical target. Generic clients retain direct dispatch by default.
    async fn dispatch_with_forwarded_host(
        &self,
        req: &dyn Request,
        _forwarded_host: &str,
    ) -> Result<Box<dyn Any>> {
        self.dispatch(req).await
    }

    /// Forwarding variant of [`Self::dispatch_with_timeout`].
    async fn dispatch_with_timeout_and_forwarded_host(
        &self,
        req: &dyn Request,
        timeout: Option<Duration>,
        forwarded_host: &str,
    ) -> Result<Box<dyn Any>> {
        match timeout {
            Some(_) => self.dispatch_with_timeout(req, timeout).await,
            None => self.dispatch_with_forwarded_host(req, forwarded_host).await,
        }
    }

    /// [`Self::dispatch_with_timeout_and_forwarded_host`] of `req` with the
    /// resource-control interceptor's `patch` applied to what is sent. A
    /// client that sends its own copy applies it there; this default copies
    /// the request once.
    async fn dispatch_patched(
        &self,
        req: &dyn Request,
        patch: Option<&ResourceControlPatch>,
        timeout: Option<Duration>,
        forwarded_host: &str,
    ) -> Result<Box<dyn Any>> {
        let patched = patch.and_then(|patch| {
            let mut owned = req.clone_request()?;
            owned.apply_resource_control_patch(patch);
            Some(owned)
        });
        match patched {
            Some(owned) => {
                self.dispatch_with_timeout_and_forwarded_host(&*owned, timeout, forwarded_host)
                    .await
            }
            None => self.dispatch_with_timeout_and_forwarded_host(req, timeout, forwarded_host).await,
        }
    }

    /// client-go `Client.SendRequest` on the caller's goroutine (Part F of
    /// the go-shaped hot path plan). The default waits for
    /// [`Self::dispatch_patched`] under `ctx`; the TiKV transport queues a
    /// batched request and parks on its reply.
    fn send_request_blocking(
        &self,
        ctx: &crate::context::Context,
        req: &dyn Request,
        patch: Option<&ResourceControlPatch>,
        timeout: Option<Duration>,
        forwarded_host: &str,
    ) -> Result<Box<dyn Any>>
    where
        Self: Sync,
    {
        wait_for(ctx, ctx.scope(self.dispatch_patched(req, patch, timeout, forwarded_host)))
    }

    /// Installs the source `ClientEventListener` for this concrete transport.
    /// Test/custom clients may retain the default no-op behavior.
    fn set_event_listener(&self, _listener: Arc<dyn ClientEventListener>) {}

    /// Associates a concrete cached client with its source-compatible pool
    /// identity. Generic test and custom clients do not need to model it.
    fn with_connection_info(self, _address: String, _version: u64) -> Self
    where
        Self: Sized,
    {
        self
    }

    /// Retires this concrete pool. Existing callers may still hold a clone,
    /// so implementations must make subsequent use fail deterministically.
    fn close(&self) {}

    /// Whether this concrete pool (or its shared parent pool) has been closed,
    /// so a cached lookup must recycle it rather than hand it out.
    fn is_closed(&self) -> bool {
        false
    }

    /// client-go `connPool.isIdle`: whether the pool retired itself after its
    /// batch loop idled, so a cached lookup must recycle it rather than use
    /// it. Clients without a batch loop are never idle.
    fn is_idle(&self) -> bool {
        false
    }

    /// Neither [`Self::is_idle`] nor [`Self::is_closed`]; a client may answer
    /// from one read of its connection.
    fn is_live(&self) -> bool {
        !self.is_idle() && !self.is_closed()
    }
}

/// Receives store health information attached to BatchCommands responses.
/// Replacing a listener has the same last-registration-wins contract as
/// client-go's `Client.SetEventListener`.
pub trait ClientEventListener: Send + Sync {
    fn on_health_feedback(&self, feedback: &kvrpcpb::HealthFeedback);
}

/// This client handles requests for a single TiKV node. It converts the data
/// types and abstractions of the client program into the grpc data types.
/// BatchCommands streams opened on the embedder's connections directly
/// ([`KvRpcClient::open_raw_batch_commands_on`]).
static RAW_BATCH_STREAMS: AtomicUsize = AtomicUsize::new(0);

/// How many BatchCommands streams this process opened as raw streams on the
/// embedder's connections, for an embedder's tests: the other kind goes
/// through tonic's body and codec.
#[doc(hidden)]
#[must_use]
pub fn raw_batch_streams_opened() -> usize {
    RAW_BATCH_STREAMS.load(Ordering::Relaxed)
}

/// What [`KvRpcClient::stream_settings`] keeps.
#[derive(Clone, Copy, Debug)]
struct StreamSettings {
    max_decoding_message_size: usize,
    send_gzip: bool,
}

#[derive(Clone)]
pub struct KvRpcClient {
    read_connector: Option<Arc<TikvConnect>>,
    rpc_clients: Arc<[TikvClient<Channel>]>,
    /// The pool's channels, for client-go's `waitConnReady`; absent for a
    /// pool built from clients alone.
    channels: Option<Arc<[Channel]>>,
    /// The message limit and compression its generated clients were built
    /// with, which a BatchCommands stream opened on a channel takes too;
    /// absent for a pool built from clients alone.
    stream_settings: Option<StreamSettings>,
    debug_clients: Option<Arc<[DebugClient<Channel>]>>,
    connection_states: Arc<[AtomicU8]>,
    next_client: Arc<AtomicUsize>,
    timeout: Duration,
    batch_worker: Option<Arc<BatchCommandsWorker>>,
    event_listener: Arc<RwLock<Option<Arc<dyn ClientEventListener>>>>,
    connection: Arc<arc_swap::ArcSwapOption<ConnectionInfo>>,
    open_tracing_enable: bool,
    /// client-go `connPool.metrics`, a cache of the observers of the store
    /// a request names. The first store named keeps its observers here for
    /// the pool's life, so a request to it borrows them (Go loads a pointer;
    /// a shared `Arc` would be a reference count every sender writes).
    pinned_store_metrics: Arc<std::sync::OnceLock<StoreMetrics>>,
    /// The observers of the store the last request named when it is not the
    /// pinned one, replaced when a request names yet another store.
    store_metrics: Arc<arc_swap::ArcSwapOption<StoreMetrics>>,
}

/// The observers [`KvRpcClient::store_metrics`] found for a request.
enum StoreMetricsRef<'a> {
    Pinned(&'a StoreMetrics),
    Shared(Arc<StoreMetrics>),
}

impl std::ops::Deref for StoreMetricsRef<'_> {
    type Target = StoreMetrics;

    fn deref(&self) -> &StoreMetrics {
        match self {
            StoreMetricsRef::Pinned(metrics) => metrics,
            StoreMetricsRef::Shared(metrics) => metrics,
        }
    }
}

/// client-go `storeMetrics`: one store's send-request and BatchCommands
/// request-stage observers, resolved once for the store.
struct StoreMetrics {
    rpc: crate::stats::StoreRpcMetrics,
    batch_stage: &'static BatchRequestStageMetrics,
}

impl StoreMetrics {
    fn new(store_id: u64) -> Self {
        Self {
            rpc: crate::stats::StoreRpcMetrics::new(store_id),
            // Resolved once per store and kept for the process (client-go keeps
            // its store metrics for the store's life): a request takes a
            // reference, no count every session's requests write.
            batch_stage: BatchRequestStageMetrics::of_store(store_id),
        }
    }
}

struct ConnectionInfo {
    address: String,
    version: u64,
    closed: Arc<AtomicBool>,
    /// Shared parent pool's closed flag for homed pools: invalidating the
    /// parent closes every homed pool derived from it, while retiring an idle
    /// homed pool sets only its own `closed` and `idle` flags.
    parent_closed: Option<Arc<AtomicBool>>,
    /// client-go `connPool.isIdle`: the batch loop found no request for its
    /// idle timeout and retired the pool; the next lookup recycles it.
    idle: AtomicBool,
}

impl ConnectionInfo {
    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
            || self
                .parent_closed
                .as_ref()
                .is_some_and(|parent| parent.load(Ordering::Acquire))
    }
}

fn resolve_lock_collapse_request(
    request: &dyn Request,
) -> Option<(ResolveLockCollapseKey, kvrpcpb::ResolveLockRequest)> {
    let request = request
        .as_any()
        .downcast_ref::<kvrpcpb::ResolveLockRequest>()?;
    if !request.keys.is_empty() || !request.txn_infos.is_empty() {
        return None;
    }
    Some((
        ResolveLockCollapseKey {
            region_id: request
                .context
                .as_ref()
                .map_or(0, |context| context.region_id),
            start_version: request.start_version,
            // `is_txn_file` is implied by `start_version` in client-go and is
            // deliberately absent from this key.
            is_async: request.is_async,
        },
        request.clone(),
    ))
}

impl KvRpcClient {
    /// client-go's batch loop marking its pool idle (`connPool.idle`).
    pub(crate) fn mark_idle(&self) {
        if let Some(connection) = self.connection.load().as_deref() {
            connection.idle.store(true, Ordering::Release);
        }
    }
}

impl KvRpcClient {
    #[cfg(test)]
    pub(crate) fn new(rpc_clients: Vec<TikvClient<Channel>>, timeout: Duration) -> Self {
        Self::new_inner(rpc_clients, None, timeout)
    }

    fn new_with_debug_clients(
        rpc_clients: Vec<TikvClient<Channel>>,
        debug_clients: Vec<DebugClient<Channel>>,
        timeout: Duration,
    ) -> Self {
        assert_eq!(
            rpc_clients.len(),
            debug_clients.len(),
            "TiKV and debug service pools must share each channel slot"
        );
        Self::new_inner(rpc_clients, Some(debug_clients.into()), timeout)
    }

    fn new_inner(
        rpc_clients: Vec<TikvClient<Channel>>,
        debug_clients: Option<Arc<[DebugClient<Channel>]>>,
        timeout: Duration,
    ) -> Self {
        assert!(
            !rpc_clients.is_empty(),
            "TiKV connection pool must not be empty"
        );
        let connection_states = (0..rpc_clients.len())
            .map(|_| AtomicU8::new(GrpcConnectionState::Idle as u8))
            .collect::<Vec<_>>()
            .into();
        Self {
            read_connector: None,
            rpc_clients: rpc_clients.into(),
            channels: None,
            stream_settings: None,
            debug_clients,
            connection_states,
            next_client: Arc::new(AtomicUsize::new(0)),
            timeout,
            batch_worker: None,
            event_listener: Arc::new(RwLock::new(None)),
            connection: Arc::new(arc_swap::ArcSwapOption::empty()),
            pinned_store_metrics: Arc::new(std::sync::OnceLock::new()),
            store_metrics: Arc::new(arc_swap::ArcSwapOption::empty()),
            open_tracing_enable: false,
        }
    }

    /// The pool's channels, slot for slot.
    pub(crate) fn with_channels(mut self, channels: Vec<Channel>) -> Self {
        assert_eq!(
            channels.len(),
            self.rpc_clients.len(),
            "every pooled client has its channel"
        );
        self.channels = Some(channels.into());
        self
    }

    /// client-go `batchCommandsClient.waitConnReady`: wait, up to the dial
    /// timeout, until the pooled connection is ready. A tonic channel reports
    /// ready before connecting, so readiness is one round trip on it, the
    /// gRPC health check every TiKV serves: any answer means the connection
    /// is up. A pool without channels is taken as ready.
    pub(crate) async fn wait_conn_ready(
        &self,
        connection_index: usize,
        dial_timeout: Duration,
    ) -> Result<()> {
        let Some(channel) = self
            .channels
            .as_ref()
            .and_then(|channels| channels.get(connection_index))
            .cloned()
        else {
            return Ok(());
        };
        match crate::pd::service_discovery::health_check(channel, dial_timeout).await {
            Ok(_) => Ok(()),
            Err(status)
                if matches!(
                    status.code(),
                    tonic::Code::Unavailable
                        | tonic::Code::DeadlineExceeded
                        | tonic::Code::Cancelled
                ) =>
            {
                // Go returns `dialCtx.Err()`.
                Err(crate::Error::GrpcAPI(status))
            }
            Err(_) => Ok(()),
        }
    }

    pub fn set_event_listener(&self, listener: Arc<dyn ClientEventListener>) {
        *self.event_listener.write().unwrap() = Some(listener);
    }

    pub(crate) fn event_listener(&self) -> Arc<RwLock<Option<Arc<dyn ClientEventListener>>>> {
        self.event_listener.clone()
    }

    /// Source BatchCommands metrics label streams by the cached TiKV target.
    /// Construction can precede cache identity assignment, so read the shared
    /// identity at stream creation time rather than storing a stale copy.
    /// client-go `connPool.getStoreMetrics`: the observers of the store
    /// `request` names. The pool is selected by address, so a request may
    /// name another store than the last one; its observers then replace the
    /// cached ones.
    fn store_metrics(&self, request: &dyn Request) -> StoreMetricsRef<'_> {
        let store_id = request
            .tikv_context()
            .and_then(|context| context.peer.as_ref())
            .map_or(0, |peer| peer.store_id);
        let pinned = self
            .pinned_store_metrics
            .get_or_init(|| StoreMetrics::new(store_id));
        if pinned.rpc.store_id() == store_id {
            return StoreMetricsRef::Pinned(pinned);
        }
        self.other_store_metrics(store_id)
    }

    #[cold]
    #[inline(never)]
    fn other_store_metrics(&self, store_id: u64) -> StoreMetricsRef<'_> {
        if let Some(metrics) = self.store_metrics.load_full() {
            if metrics.rpc.store_id() == store_id {
                return StoreMetricsRef::Shared(metrics);
            }
        }
        let metrics = Arc::new(StoreMetrics::new(store_id));
        self.store_metrics.store(Some(Arc::clone(&metrics)));
        StoreMetricsRef::Shared(metrics)
    }

    pub(crate) fn batch_metric_target(&self) -> String {
        self.connection
            .load()
            .as_deref()
            .map(|connection| connection.address.clone())
            .unwrap_or_default()
    }

    pub(crate) fn batch_metric_target_eq(&self, expected: &str) -> bool {
        self.connection
            .load()
            .as_deref()
            .map_or("", |connection| connection.address.as_str())
            == expected
    }

    pub(crate) fn with_batch_worker(mut self, config: &crate::config::TiKvClient) -> Self {
        if let Some(dispatcher) = BatchCommandsDispatcher::from_config(self.clone(), config) {
            let dispatcher = Arc::new(dispatcher);
            self.batch_worker = Some(Arc::new(dispatcher.spawn_worker(config)));
        }
        self
    }

    /// [`Self::with_batch_worker`] whose send loop is a goroutine on the
    /// caller's thread ([`BatchCommandsDispatcher::spawn_local_worker`]),
    /// taking from `queue` (a store's queue its homes share) or its own.
    pub(crate) fn with_local_batch_worker(
        mut self,
        config: &crate::config::TiKvClient,
        queue: Option<crate::store::batch::BatchQueue>,
    ) -> Self {
        if let Some(dispatcher) = BatchCommandsDispatcher::from_config(self.clone(), config) {
            let dispatcher = Arc::new(dispatcher);
            self.batch_worker = Some(Arc::new(dispatcher.spawn_local_worker(config, queue)));
        }
        self
    }

    fn with_open_tracing(mut self, enabled: bool) -> Self {
        self.open_tracing_enable = enabled;
        self
    }

    fn next_client_index(&self) -> usize {
        (self.next_client.fetch_add(1, Ordering::Relaxed) + 1) % self.rpc_clients.len()
    }

    /// Selects the one source `batchCommandsClient` equivalent for an entire
    /// built batch. Direct and forwarded groups from that batch must share the
    /// returned pool slot; only their stream metadata differs.
    pub(crate) fn next_batch_connection_index(&self) -> usize {
        self.next_client_index()
    }

    pub(crate) fn batch_connection_count(&self) -> usize {
        self.rpc_clients.len()
    }

    fn batch_commands_request<S>(
        requests: S,
        forwarded_host: &str,
        connection_index: usize,
    ) -> Result<TonicRequest<S>> {
        const FORWARD_METADATA_KEY: &str = "tikv-forwarded-host";
        const BATCH_CONNECTION_INDEX_METADATA_KEY: &str = "tikv-batch-conn-index";

        let mut request = TonicRequest::new(requests);
        if !forwarded_host.is_empty() {
            let forwarded_host = MetadataValue::try_from(forwarded_host).map_err(|error| {
                crate::Error::StringError(format!(
                    "invalid BatchCommands forwarding host metadata: {error}"
                ))
            })?;
            request
                .metadata_mut()
                .insert(FORWARD_METADATA_KEY, forwarded_host);
        }
        // Every pooled Rust channel corresponds to client-go's `batchConn`,
        // so carry its source connection index on every batch stream.
        let connection_index = connection_index.to_string();
        request.metadata_mut().insert(
            BATCH_CONNECTION_INDEX_METADATA_KEY,
            MetadataValue::try_from(connection_index.as_str())
                .expect("decimal index is valid metadata"),
        );
        Ok(request)
    }

    /// Open a source `BatchCommands` stream on the next pooled TiKV channel.
    ///
    /// Request-ID assignment and response multiplexing belong to the higher
    /// level internal-client batch loop; this method only owns the pooled
    /// bidirectional transport boundary.
    #[allow(dead_code)]
    pub(crate) async fn open_batch_commands<S>(
        &self,
        forwarded_host: &str,
        requests: S,
    ) -> Result<tonic::codec::Streaming<crate::proto::tikvpb::BatchCommandsResponse>>
    where
        S: Stream<Item = crate::proto::tikvpb::BatchCommandsRequest> + Send + 'static,
    {
        let connection_index = self.next_client_index();
        self.open_batch_commands_on(connection_index, forwarded_host, requests)
            .await
    }

    /// Opens a batch stream on an already selected pool slot. This preserves
    /// client-go's rule that all direct/forwarded groups from one builder pass
    /// are sent by the same `batchCommandsClient`.
    pub(crate) async fn open_batch_commands_on<S>(
        &self,
        connection_index: usize,
        forwarded_host: &str,
        requests: S,
    ) -> Result<tonic::codec::Streaming<crate::proto::tikvpb::BatchCommandsResponse>>
    where
        S: Stream<Item = crate::proto::tikvpb::BatchCommandsRequest> + Send + 'static,
    {
        assert!(
            connection_index < self.rpc_clients.len(),
            "batch connection index must belong to this pool"
        );
        self.set_connection_state(connection_index, GrpcConnectionState::Connecting);
        let mut request = Self::batch_commands_request(requests, forwarded_host, connection_index)?;
        crate::trace::inject_grpc_trace_metadata(request.metadata_mut(), self.open_tracing_enable);
        let result = self.rpc_clients[connection_index]
            .clone()
            .batch_commands(request)
            .await
            .map(|response| response.into_inner())
            .map_err(crate::Error::from);
        self.set_connection_state(
            connection_index,
            if result.is_ok() {
                GrpcConnectionState::Ready
            } else {
                GrpcConnectionState::TransientFailure
            },
        );
        result
    }

    /// [`Self::open_batch_commands_on`] for frames the batch loop has already
    /// encoded ([`super::batch::EncodedBatchCommandsRequest`], whose bytes are
    /// the generated message's): tonic writes them as they are, through a
    /// codec over the encoded type, so a frame is encoded once, at submit. On
    /// a pool built from clients alone (a test's) each frame is decoded into
    /// the generated message for the generated client.
    pub(crate) async fn open_encoded_batch_commands_on<S>(
        &self,
        connection_index: usize,
        forwarded_host: &str,
        requests: S,
    ) -> Result<tonic::codec::Streaming<crate::proto::tikvpb::BatchCommandsResponse>>
    where
        S: Stream<Item = super::batch::EncodedBatchCommandsRequest> + Send + 'static,
    {
        let channel = self.channels.as_ref().and_then(|channels| channels.get(connection_index).cloned());
        let (Some(channel), Some(settings)) = (channel, self.stream_settings) else {
            return self
                .open_batch_commands_on(connection_index, forwarded_host, futures::StreamExt::map(requests, |request| request.decode_typed()))
                .await;
        };
        assert!(
            connection_index < self.rpc_clients.len(),
            "batch connection index must belong to this pool"
        );
        self.set_connection_state(connection_index, GrpcConnectionState::Connecting);
        let result = async {
            // The settings `TikvConnect` gives the generated client of this
            // connection.
            let mut grpc = tonic::client::Grpc::new(channel)
                .max_decoding_message_size(settings.max_decoding_message_size)
                .accept_compressed(CompressionEncoding::Gzip);
            if settings.send_gzip {
                grpc = grpc.send_compressed(CompressionEncoding::Gzip);
            }
            let mut request = Self::batch_commands_request(requests, forwarded_host, connection_index)?;
            crate::trace::inject_grpc_trace_metadata(request.metadata_mut(), self.open_tracing_enable);
            request
                .extensions_mut()
                .insert(tonic::GrpcMethod::new("tikvpb.Tikv", "BatchCommands"));
            grpc.ready()
                .await
                .map_err(|error| {
                    let error: tonic::codegen::StdError = error.into();
                    tonic::Status::unknown(format!("Service was not ready: {error}"))
                })?;
            let codec = tonic_prost::ProstCodec::<
                super::batch::EncodedBatchCommandsRequest,
                crate::proto::tikvpb::BatchCommandsResponse,
            >::default();
            let path = tonic::codegen::http::uri::PathAndQuery::from_static("/tikvpb.Tikv/BatchCommands");
            grpc.streaming(request, path, codec)
                .await
                .map(|response| response.into_inner())
                .map_err(crate::Error::from)
        }
        .await;
        self.set_connection_state(
            connection_index,
            if result.is_ok() {
                GrpcConnectionState::Ready
            } else {
                GrpcConnectionState::TransientFailure
            },
        );
        result
    }

    /// [`Self::open_batch_commands_on`] on a raw stream of the embedder's own
    /// HTTP/2 connection ([`crate::go::grpc_stream`]), when the pooled
    /// channel opens them and requests go uncompressed: the batch loop then
    /// writes and reads the stream itself. `None` keeps tonic's stream.
    pub(crate) fn open_raw_batch_commands_on(
        &self,
        connection_index: usize,
        forwarded_host: &str,
    ) -> Option<
        impl std::future::Future<
                Output = Result<(
                    crate::go::grpc_stream::GrpcWriter,
                    crate::go::grpc_stream::GrpcReader<crate::proto::tikvpb::BatchCommandsResponse>,
                )>,
            > + Send
            + 'static,
    > {
        // The pool's own settings: a per-worker pool has no connector of its
        // own, and those pools carry the requests of a server that is not
        // saturated.
        let settings = self.stream_settings?;
        if settings.send_gzip {
            return None;
        }
        let open = Arc::clone(self.channels.as_ref()?.get(connection_index)?.raw_streams()?);
        RAW_BATCH_STREAMS.fetch_add(1, Ordering::Relaxed);
        let max_message_size = settings.max_decoding_message_size;
        let request = Self::batch_commands_request((), forwarded_host, connection_index);
        let client = self.clone();
        Some(async move {
            let mut request = request?;
            crate::trace::inject_grpc_trace_metadata(request.metadata_mut(), client.open_tracing_enable);
            let mut headers = request.into_parts().0.into_headers();
            crate::go::grpc_stream::grpc_request_headers(&mut headers);
            let mut http_request = tonic::codegen::http::Request::post("/tikvpb.Tikv/BatchCommands")
                .body(())
                .expect("a static path is a valid request");
            *http_request.headers_mut() = headers;
            client.set_connection_state(connection_index, GrpcConnectionState::Connecting);
            let opened = open(http_request).await;
            client.set_connection_state(
                connection_index,
                if opened.is_ok() {
                    GrpcConnectionState::Ready
                } else {
                    GrpcConnectionState::TransientFailure
                },
            );
            let raw = opened.map_err(crate::Error::from)?;
            Ok((
                crate::go::grpc_stream::GrpcWriter::new(raw.send),
                crate::go::grpc_stream::GrpcReader::new(raw.response, max_message_size),
            ))
        })
    }

    /// Dispatches a source request through a forwarding store. This is the
    /// transport counterpart to client-go's `Request.ForwardedHost`; callers
    /// that own a request wrapper can select a forwarded target without
    /// mutating the generated protobuf payload.
    pub(crate) async fn dispatch_with_forwarded_host(
        &self,
        request: &dyn Request,
        forwarded_host: &str,
    ) -> Result<Box<dyn Any>> {
        self.dispatch_with_timeout_and_forwarded_host(request, None, forwarded_host)
            .await
    }

    pub(crate) async fn dispatch_with_timeout_and_forwarded_host(
        &self,
        request: &dyn Request,
        timeout: Option<Duration>,
        forwarded_host: &str,
    ) -> Result<Box<dyn Any>> {
        self.dispatch_patched_inner(request, None, timeout, forwarded_host).await
    }

    /// The dispatch chain with the resource-control `patch` carried to the
    /// copy each transport makes of the request (one copy per send).
    pub(crate) async fn dispatch_patched_inner(
        &self,
        request: &dyn Request,
        patch: Option<&ResourceControlPatch>,
        timeout: Option<Duration>,
        forwarded_host: &str,
    ) -> Result<Box<dyn Any>> {
        // client-go `sendBatchRequest` selects on the store ctx's `Done()`
        // beside the response, without allocating: the dispatch is built
        // once and awaited alone or against the owner's cancellation.
        let owner = crate::async_util::background_rpc_cancellation();
        if owner.as_ref().is_some_and(crate::async_util::Cancellation::is_cancelled) {
            return Err(Error::ContextCanceled);
        }
        let dispatch = self.dispatch_without_bg_cancel(request, patch, timeout, forwarded_host);
        let Some(owner) = owner else {
            return dispatch.await;
        };
        tokio::select! {
            _ = owner.cancelled() => Err(Error::ContextCanceled),
            result = dispatch => result,
        }
    }

    async fn dispatch_without_bg_cancel(
        &self,
        request: &dyn Request,
        patch: Option<&ResourceControlPatch>,
        timeout: Option<Duration>,
        forwarded_host: &str,
    ) -> Result<Box<dyn Any>> {
        // Only a ResolveLock request can collapse; its copy and its future
        // stay out of every other request's frame.
        if request.as_any().is::<kvrpcpb::ResolveLockRequest>() {
            if let Some(collapsed) = self.collapsed_resolve_lock(request, patch, timeout, forwarded_host) {
                return collapsed.await;
            }
        }
        connection_thread::homed_pool(self, request)
            .as_deref()
            .unwrap_or(self)
            .dispatch_uncollapsed(request, patch, timeout, forwarded_host)
            .await
    }

    /// client-go `reqCollapse.tryCollapseRequest`: the shared flight of a
    /// collapsible ResolveLock request, `None` for any other.
    #[inline(never)]
    fn collapsed_resolve_lock<'a>(
        &'a self,
        request: &dyn Request,
        patch: Option<&ResourceControlPatch>,
        timeout: Option<Duration>,
        forwarded_host: &'a str,
    ) -> Option<futures::future::BoxFuture<'a, Result<Box<dyn Any>>>> {
        let (key, mut request) = resolve_lock_collapse_request(request)?;
        if let Some(patch) = patch {
            request.apply_resource_control_patch(patch);
        }
        Some(Box::pin(self.dispatch_collapsed_resolve_lock(
            key,
            request,
            timeout.unwrap_or(self.timeout),
            forwarded_host,
        )))
    }

    async fn dispatch_collapsed_resolve_lock(
        &self,
        key: ResolveLockCollapseKey,
        request: kvrpcpb::ResolveLockRequest,
        caller_timeout: Duration,
        forwarded_host: &str,
    ) -> Result<Box<dyn Any>> {
        let (flight, created) = {
            let mut flights = RESOLVE_LOCK_COLLAPSER.flights.lock().unwrap();
            match flights.get(&key) {
                Some(flight) => (flight.clone(), false),
                None => {
                    let flight = Arc::new(ResolveLockFlight::default());
                    flights.insert(key.clone(), flight.clone());
                    (flight, true)
                }
            }
        };

        if created {
            let client = self.clone();
            let forwarded_host = forwarded_host.to_owned();
            let collapser = RESOLVE_LOCK_COLLAPSER.clone();
            let spawned_flight = flight.clone();
            crate::go::transport::spawn(async move {
                let result = client
                    .dispatch_uncollapsed(&request, None, Some(READ_TIMEOUT_SHORT), &forwarded_host)
                    .await
                    .and_then(|response| {
                        response
                            .downcast::<kvrpcpb::ResolveLockResponse>()
                            .map(|response| *response)
                            .map_err(|_| {
                                crate::Error::StringError(
                                    "ResolveLock RPC returned an unexpected response type"
                                        .to_owned(),
                                )
                            })
                    })
                    .map_err(CollapsedResolveLockError::from_error);
                spawned_flight.complete(result);
                let mut flights = collapser.flights.lock().unwrap();
                if flights
                    .get(&key)
                    .is_some_and(|current| Arc::ptr_eq(current, &spawned_flight))
                {
                    flights.remove(&key);
                }
            });
        }

        let result = crate::go::transport::timeout(caller_timeout, flight.wait())
            .await
            .map_err(|_| {
                crate::Error::GrpcAPI(tonic::Status::deadline_exceeded(
                    "collapsed ResolveLock request deadline exceeded",
                ))
            })?;
        match result {
            Ok(response) => Ok(Box::new(response)),
            Err(error) => Err(error.to_error()),
        }
    }

    pub(super) async fn dispatch_uncollapsed(
        &self,
        request: &dyn Request,
        patch: Option<&ResourceControlPatch>,
        timeout: Option<Duration>,
        forwarded_host: &str,
    ) -> Result<Box<dyn Any>> {
        // client-go `RPCClient.sendRequest` opens this span under the ctx span;
        // the batch receive log and the TiKV execution-detail spans hang under it.
        crate::trace::client_span_named(
            || {
                let region_id = request
                    .tikv_context()
                    .map_or(0, |context| context.region_id);
                let command = request.command()
                    .map_or("Unknown", crate::store::CommandType::name);
                // client-go's callback path goes through `SendRequestAsync`.
                let method = if crate::trace::rpc_send_async() {
                    "SendRequestAsync"
                } else {
                    "SendRequest"
                };
                format!("rpcClient.{method}, region ID: {region_id}, type: {command}").into()
            },
            self.send_request(request, patch, timeout, forwarded_host),
        )
        .await
    }

    #[inline(never)]
    async fn send_debug_region_properties(
        &self,
        request: &crate::proto::debugpb::GetRegionPropertiesRequest,
        timeout: Option<Duration>,
        store_metrics: &StoreMetrics,
        started_at: crate::util::monotonic::Instant,
    ) -> Result<Box<dyn Any>> {
        let index = self.next_client_index();
        self.observe_transient_failure_before_send(index, request);
        let Some(debug_clients) = self.debug_clients.as_ref() else {
            let result = crate::trace::with_grpc_open_tracing(
                self.open_tracing_enable,
                request.dispatch(&self.rpc_clients[index], timeout.unwrap_or(self.timeout)),
            )
            .await;
            store_metrics.rpc.observe(
                request,
                result.as_ref().ok().map(|response| response.as_ref()),
                started_at.elapsed(),
            );
            return result;
        };
        self.set_connection_state(index, GrpcConnectionState::Connecting);
        let mut wire_request = request.clone().into_request();
        wire_request.set_timeout(timeout.unwrap_or(self.timeout));
        crate::trace::inject_grpc_trace_metadata(
            wire_request.metadata_mut(),
            self.open_tracing_enable,
        );
        let result = debug_clients[index]
            .clone()
            .get_region_properties(wire_request)
            .await
            .map(|response| Box::new(response.into_inner()) as Box<dyn Any>)
            .map_err(Error::from)
            .map_err(|error| self.wrap_connection_error(error));
        self.set_connection_state(
            index,
            if result.is_ok() {
                GrpcConnectionState::Ready
            } else {
                GrpcConnectionState::TransientFailure
            },
        );
        store_metrics.rpc.observe(
            request,
            result.as_ref().ok().map(|response| response.as_ref()),
            started_at.elapsed(),
        );
        result
    }

    #[inline(never)]
    async fn send_unary_request(
        &self,
        request: &dyn Request,
        timeout: Option<Duration>,
        forwarded_host: &str,
        store_metrics: &StoreMetrics,
        started_at: crate::util::monotonic::Instant,
    ) -> Result<Box<dyn Any>> {
        let index = self.next_client_index();
        let timeout = timeout.unwrap_or(self.timeout);
        self.observe_transient_failure_before_send(index, request);
        self.set_connection_state(index, GrpcConnectionState::Connecting);
        let mut result = crate::trace::with_grpc_open_tracing(
            self.open_tracing_enable,
            request.dispatch_with_forwarded_host(&self.rpc_clients[index], timeout, forwarded_host),
        )
        .await
        .map_err(|error| self.wrap_connection_error(error));
        let transport_succeeded = result.is_ok();
        store_metrics.rpc.observe(
            request,
            result.as_ref().ok().map(|response| response.as_ref()),
            started_at.elapsed(),
        );
        if let Ok(response) = &mut result {
            crate::trace::trace_exec_details_response(started_at, response.as_ref());
            if let Err(error) = request.decode_transport_response(response.as_mut()) {
                result = Err(error);
            }
        }
        self.set_connection_state(
            index,
            if transport_succeeded {
                GrpcConnectionState::Ready
            } else {
                GrpcConnectionState::TransientFailure
            },
        );
        result
    }

    // The hot path of every batched request: submit, wait for the reply,
    // account. Everything else (a closed pool, a full queue, a timeout, a
    // stopped worker, the unary transport) lives in functions of its own:
    // inlined here, each such branch kept its temporaries (128-byte errors,
    // 700-byte batch entries, whole inner futures) as separate slots of this
    // poll function's stack frame, 22 KB that every KV request walked.
    async fn send_request(
        &self,
        request: &dyn Request,
        patch: Option<&ResourceControlPatch>,
        timeout: Option<Duration>,
        forwarded_host: &str,
    ) -> Result<Box<dyn Any>> {
        if self.connection_pool_is_closed() {
            return Err(self.connection_pool_closed_error());
        }
        let store_metrics = self.store_metrics(request);
        let started_at = crate::util::monotonic::Instant::now();
        if request.as_any().is::<crate::proto::debugpb::GetRegionPropertiesRequest>() {
            return Box::pin(self.send_debug_region_properties_request(
                request,
                timeout,
                &store_metrics,
                started_at,
            ))
            .await;
        }
        // Submit synchronously before any `.await` so the encoded request is
        // never captured inside `send_request`'s async Future state machine.
        let Some(submit_result) = self.submit_batch(request, patch, forwarded_host, &store_metrics) else {
            return Box::pin(self.send_unpatched_unary_request(
                request,
                patch,
                timeout,
                forwarded_host,
                &store_metrics,
                started_at,
            ))
            .await;
        };
        let timeout = timeout.unwrap_or(self.timeout);
        // client-go `sendBatchRequest`'s `time.NewTimer(timeout)`: a Go
        // timer, not the runtime's wheel (see `go::timer`).
        let deadline = started_at + timeout;
        let mut submission = match submit_result {
            Ok(submission) => submission,
            Err(waiting) => {
                match Box::pin(self.submit_batch_when_room(waiting, deadline)).await {
                    Ok(submission) => submission,
                    Err(error) => return Err(self.batch_submit_failed(request, &store_metrics, started_at, error)),
                }
            }
        };
        let response = crate::go::timer::timeout_at(deadline, submission.recv()).await;
        self.finish_batch_response(request, response, &mut submission, &store_metrics, started_at, timeout)
    }

    /// client-go `RPCClient.SendRequest` on the caller's goroutine (Part F1
    /// of the go-shaped hot path plan): a batched request is queued and the
    /// goroutine parks on its reply until the timeout or `ctx` ends, as
    /// client-go's `sendBatchRequest` selects on the entry's response, its
    /// timer and `ctx.Done()`. A collapsible ResolveLock, a request under a
    /// client span, a pool still dialling, the unary and debug transports and
    /// a full queue take the async path, waited for the same way.
    pub(crate) fn send_request_blocking(
        &self,
        ctx: &crate::context::Context,
        request: &dyn Request,
        patch: Option<&ResourceControlPatch>,
        timeout: Option<Duration>,
        forwarded_host: &str,
    ) -> Result<Box<dyn Any>> {
        if let Some(error) = ctx.err() {
            return Err(error);
        }
        if request.as_any().is::<kvrpcpb::ResolveLockRequest>()
            || crate::trace::current_client_span_context().is_some()
        {
            return self.send_request_bridged(ctx, request, patch, timeout, forwarded_host);
        }
        connection_thread::homed_pool(self, request)
            .as_deref()
            .unwrap_or(self)
            .send_batch_blocking(ctx, request, patch, timeout, forwarded_host)
    }

    /// [`Self::send_request_blocking`]'s batch hot path.
    fn send_batch_blocking(
        &self,
        ctx: &crate::context::Context,
        request: &dyn Request,
        patch: Option<&ResourceControlPatch>,
        timeout: Option<Duration>,
        forwarded_host: &str,
    ) -> Result<Box<dyn Any>> {
        if self.connection_pool_is_closed() {
            return Err(self.connection_pool_closed_error());
        }
        if request.as_any().is::<crate::proto::debugpb::GetRegionPropertiesRequest>() {
            return self.send_request_bridged(ctx, request, patch, timeout, forwarded_host);
        }
        let store_metrics = self.store_metrics(request);
        let started_at = crate::util::monotonic::Instant::now();
        let Some(submit_result) = self.submit_batch(request, patch, forwarded_host, &store_metrics) else {
            return wait_for(
                ctx,
                self.send_unpatched_unary_request(request, patch, timeout, forwarded_host, &store_metrics, started_at),
            );
        };
        let timeout = timeout.unwrap_or(self.timeout);
        let deadline = started_at + timeout;
        let mut submission = match submit_result {
            Ok(submission) => submission,
            Err(waiting) => match wait_for(ctx, async {
                Ok(self.submit_batch_when_room(waiting, deadline).await)
            })? {
                Ok(submission) => submission,
                Err(error) => return Err(self.batch_submit_failed(request, &store_metrics, started_at, error)),
            },
        };
        let rpc_deadline = crate::go::rpc_deadline();
        let response = crate::go::block_on(async {
            let scoped_deadline = async {
                match rpc_deadline {
                    Some(at) => crate::go::transport::sleep_until(tokio::time::Instant::from_std(at)).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                biased;
                response = crate::go::timer::timeout_at(deadline, submission.recv()) => Some(response),
                () = ctx.done() => None,
                () = scoped_deadline => None,
            }
        });
        let Some(response) = response else {
            // client-go `sendBatchRequest` on `ctx.Done()`: the entry is
            // canceled and the context's error returned.
            submission.cancellation.cancel();
            let error = ctx.err().unwrap_or(if rpc_deadline.is_some() {
                crate::Error::ContextDeadlineExceeded
            } else {
                crate::Error::ContextCanceled
            });
            submission.complete_with_error(&error);
            store_metrics.rpc.observe(request, None, started_at.elapsed());
            return Err(error);
        };
        self.finish_batch_response(request, response, &mut submission, &store_metrics, started_at, timeout)
    }

    /// The async dispatch of `request`, waited for on the caller's goroutine
    /// under `ctx`'s scopes.
    #[cold]
    #[inline(never)]
    fn send_request_bridged(
        &self,
        ctx: &crate::context::Context,
        request: &dyn Request,
        patch: Option<&ResourceControlPatch>,
        timeout: Option<Duration>,
        forwarded_host: &str,
    ) -> Result<Box<dyn Any>> {
        wait_for(ctx, ctx.scope(self.dispatch_patched_inner(request, patch, timeout, forwarded_host)))
    }

    fn connection_pool_is_closed(&self) -> bool {
        self.connection.load().as_deref().is_some_and(ConnectionInfo::is_closed)
    }

    #[cold]
    #[inline(never)]
    fn connection_pool_closed_error(&self) -> crate::Error {
        self.wrap_connection_error(crate::Error::GrpcAPI(tonic::Status::unavailable(
            "TiKV connection pool is closed",
        )))
    }

    #[inline(never)]
    async fn send_debug_region_properties_request(
        &self,
        request: &dyn Request,
        timeout: Option<Duration>,
        store_metrics: &StoreMetrics,
        started_at: crate::util::monotonic::Instant,
    ) -> Result<Box<dyn Any>> {
        let debug_req = request
            .as_any()
            .downcast_ref::<crate::proto::debugpb::GetRegionPropertiesRequest>()
            .expect("the caller checked the request's type");
        self.send_debug_region_properties(debug_req, timeout, store_metrics, started_at).await
    }

    /// client-go `sendBatchRequest`'s non-blocking send into `batchCommandsCh`:
    /// the request's batch copy queued, when it is a batch command and the
    /// store has a batch worker. `Err` carries the entry a full queue did not
    /// take.
    #[inline(never)]
    fn submit_batch(
        &self,
        request: &dyn Request,
        patch: Option<&ResourceControlPatch>,
        forwarded_host: &str,
        store_metrics: &StoreMetrics,
    ) -> Option<std::result::Result<BatchCommandSubmission, BatchSubmitWaiting>> {
        let worker = self.batch_worker.as_ref()?;
        let batch_request = super::command::EncodedBatchCommand::from_store_request(request, patch)?;
        Some(worker.try_submit_with_stage_metrics(
            batch_request,
            request.batch_priority(),
            forwarded_host,
            store_metrics.batch_stage,
        ))
    }

    /// The queue was full: wait for room until the request's deadline.
    #[inline(never)]
    async fn submit_batch_when_room(
        &self,
        (entry, submission): BatchSubmitWaiting,
        deadline: crate::util::monotonic::Instant,
    ) -> Result<BatchCommandSubmission> {
        let worker = self.batch_worker.as_ref().expect("the entry came from this client's batch worker");
        let wait_until = tokio::time::Instant::now()
            + deadline.saturating_duration_since(crate::util::monotonic::Instant::now());
        worker.submit_entry_until(entry, submission, wait_until).await
    }

    #[cold]
    #[inline(never)]
    fn batch_submit_failed(
        &self,
        request: &dyn Request,
        store_metrics: &StoreMetrics,
        started_at: crate::util::monotonic::Instant,
        error: crate::Error,
    ) -> crate::Error {
        store_metrics.rpc.observe(request, None, started_at.elapsed());
        self.wrap_connection_error(error)
    }

    /// What the wait for a batched request's reply ended with: its metrics,
    /// its execution-detail trace and its decoded response, or the timeout
    /// or stopped-worker error.
    #[inline(never)]
    fn finish_batch_response(
        &self,
        request: &dyn Request,
        response: Option<std::result::Result<Result<super::command::BatchResponsePayload>, BatchReplyDropped>>,
        submission: &mut BatchCommandSubmission,
        store_metrics: &StoreMetrics,
        started_at: crate::util::monotonic::Instant,
        timeout: Duration,
    ) -> Result<Box<dyn Any>> {
        match response {
            Some(Ok(Ok(mut response))) => {
                store_metrics.rpc.observe(request, Some(response.as_ref()), started_at.elapsed());
                crate::trace::trace_exec_details_response(started_at, response.as_ref());
                request.decode_transport_response(response.as_mut())?;
                Ok(response)
            }
            failed => Err(self.batch_response_failed(request, failed, submission, store_metrics, started_at, timeout)),
        }
    }

    #[cold]
    #[inline(never)]
    fn batch_response_failed(
        &self,
        request: &dyn Request,
        response: Option<std::result::Result<Result<super::command::BatchResponsePayload>, BatchReplyDropped>>,
        submission: &mut BatchCommandSubmission,
        store_metrics: &StoreMetrics,
        started_at: crate::util::monotonic::Instant,
        timeout: Duration,
    ) -> crate::Error {
        let error = match response {
            None => {
                submission.cancellation.cancel();
                let error = crate::Error::GrpcAPI(tonic::Status::deadline_exceeded(
                    submission.timeout_reason(timeout, crate::util::monotonic::Instant::now()),
                ));
                submission.complete_with_error(&error);
                error
            }
            Some(Err(_)) => {
                submission.cancellation.cancel();
                let error = crate::Error::StringError(
                    "BatchCommands worker stopped before responding".to_owned(),
                );
                submission.complete_with_error(&error);
                error
            }
            Some(Ok(Err(error))) => error,
            Some(Ok(Ok(_))) => unreachable!("a response is not a failure"),
        };
        let error = self.wrap_connection_error(error);
        store_metrics.rpc.observe(request, None, started_at.elapsed());
        error
    }

    /// The unary transport sends the request as given: its patched copy.
    #[inline(never)]
    async fn send_unpatched_unary_request(
        &self,
        request: &dyn Request,
        patch: Option<&ResourceControlPatch>,
        timeout: Option<Duration>,
        forwarded_host: &str,
        store_metrics: &StoreMetrics,
        started_at: crate::util::monotonic::Instant,
    ) -> Result<Box<dyn Any>> {
        let patched = patch.and_then(|patch| {
            let mut owned = request.clone_request()?;
            owned.apply_resource_control_patch(patch);
            Some(owned)
        });
        let request = patched.as_deref().unwrap_or(request);
        self.send_unary_request(request, timeout, forwarded_host, store_metrics, started_at).await
    }

    fn set_connection_state(&self, index: usize, state: GrpcConnectionState) {
        self.connection_states[index].store(state as u8, Ordering::Release);
        let Some(connection) = self.connection.load_full() else {
            return;
        };
        crate::stats::set_grpc_connection_state(
            &format!("{}-{index}", connection.address),
            &connection.address,
            state.name(),
        );
    }

    pub(crate) fn mark_connection_transient_failure(&self, index: usize) {
        self.set_connection_state(index, GrpcConnectionState::TransientFailure);
    }

    fn observe_transient_failure_before_send(&self, index: usize, request: &dyn Request) {
        if self.connection_states[index].load(Ordering::Acquire)
            != GrpcConnectionState::TransientFailure as u8
        {
            return;
        }
        let Some(connection) = self.connection.load_full() else {
            return;
        };
        let store_id = request
            .tikv_context()
            .and_then(|context| context.peer.as_ref())
            .map_or(0, |peer| peer.store_id);
        crate::stats::increment_grpc_connection_transient_failure(&connection.address, store_id);
    }

    fn wrap_connection_error(&self, error: crate::Error) -> crate::Error {
        match self.connection.load_full() {
            Some(_) if error.connection_info().is_some() => error,
            Some(connection) => crate::Error::Connection {
                source: Box::new(error),
                address: connection.address.clone(),
                version: connection.version,
            },
            None => error,
        }
    }
}

/// A batch entry a full queue did not take, with its submission.
type BatchSubmitWaiting = (Box<BatchCommandEntry>, BatchCommandSubmission);
/// The batch worker dropped the reply's sender.
type BatchReplyDropped = tokio::sync::oneshot::error::RecvError;

#[async_trait]
impl KvClient for KvRpcClient {
    async fn dispatch(&self, request: &dyn Request) -> Result<Box<dyn Any>> {
        self.dispatch_with_forwarded_host(request, "").await
    }

    async fn dispatch_with_forwarded_host(
        &self,
        request: &dyn Request,
        forwarded_host: &str,
    ) -> Result<Box<dyn Any>> {
        KvRpcClient::dispatch_with_forwarded_host(self, request, forwarded_host).await
    }

    async fn dispatch_with_timeout(
        &self,
        request: &dyn Request,
        timeout: Option<Duration>,
    ) -> Result<Box<dyn Any>> {
        KvRpcClient::dispatch_with_timeout_and_forwarded_host(self, request, timeout, "").await
    }

    async fn dispatch_with_timeout_and_forwarded_host(
        &self,
        request: &dyn Request,
        timeout: Option<Duration>,
        forwarded_host: &str,
    ) -> Result<Box<dyn Any>> {
        KvRpcClient::dispatch_with_timeout_and_forwarded_host(
            self,
            request,
            timeout,
            forwarded_host,
        )
        .await
    }

    async fn dispatch_patched(
        &self,
        request: &dyn Request,
        patch: Option<&ResourceControlPatch>,
        timeout: Option<Duration>,
        forwarded_host: &str,
    ) -> Result<Box<dyn Any>> {
        self.dispatch_patched_inner(request, patch, timeout, forwarded_host).await
    }

    fn send_request_blocking(
        &self,
        ctx: &crate::context::Context,
        request: &dyn Request,
        patch: Option<&ResourceControlPatch>,
        timeout: Option<Duration>,
        forwarded_host: &str,
    ) -> Result<Box<dyn Any>> {
        KvRpcClient::send_request_blocking(self, ctx, request, patch, timeout, forwarded_host)
    }

    fn set_event_listener(&self, listener: Arc<dyn ClientEventListener>) {
        KvRpcClient::set_event_listener(self, listener);
    }

    fn with_connection_info(self, address: String, version: u64) -> Self {
        self.connection.store(Some(Arc::new(ConnectionInfo {
            address,
            version,
            closed: Arc::new(AtomicBool::new(false)),
            parent_closed: None,
            idle: AtomicBool::new(false),
        })));
        for index in 0..self.rpc_clients.len() {
            self.set_connection_state(index, GrpcConnectionState::Idle);
        }
        self
    }

    fn is_closed(&self) -> bool {
        self.connection
            .load()
            .as_deref()
            .is_some_and(ConnectionInfo::is_closed)
    }

    fn is_idle(&self) -> bool {
        self.connection
            .load()
            .as_deref()
            .is_some_and(|connection| connection.idle.load(Ordering::Acquire))
    }

    /// Neither idle nor closed, from one load of the connection (every
    /// request's homed-client and cached-client checks ask both).
    fn is_live(&self) -> bool {
        self.connection
            .load()
            .as_deref()
            .is_none_or(|connection| !connection.idle.load(Ordering::Acquire) && !connection.is_closed())
    }

    fn close(&self) {
        let connection = self.connection.load_full();
        if let Some(connection) = connection.as_ref() {
            connection.closed.store(true, Ordering::Release);
        }
        if let Some(worker) = &self.batch_worker {
            worker.close();
        }
        for index in 0..self.rpc_clients.len() {
            let Some(connection) = connection.as_ref() else {
                continue;
            };
            crate::stats::clear_grpc_connection_state(
                &format!("{}-{index}", connection.address),
                &connection.address,
            );
        }
    }
}

/// Waits on the caller's goroutine for `send` or the end of `ctx`
/// (`ContextCanceled` / `ContextDeadlineExceeded`).
#[inline(never)]
fn wait_for<T>(
    ctx: &crate::context::Context,
    send: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    crate::go::block_on_within_deadline(async {
        tokio::select! {
            biased;
            result = send => result,
            () = ctx.done() => Err(ctx.err().unwrap_or(crate::Error::ContextCanceled)),
        }
    })
}
